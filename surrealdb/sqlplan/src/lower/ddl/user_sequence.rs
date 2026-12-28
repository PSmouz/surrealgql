//! `CREATE SEQUENCE`, `ALTER SEQUENCE`, and `DROP SEQUENCE` of PostgreSQL, lowered onto the
//! engine's `DEFINE SEQUENCE`, `ALTER SEQUENCE`, `REMOVE SEQUENCE`, `sequence::setval`, and
//! `__sql_metadata` `Row::SequenceMeta`.
//!
//! The engine's sequence is a counter that counts up by the size of the `INCREMENT`. An ascending
//! sequence's values are the counter's, from `START`. A descending sequence's are the bitwise
//! complement of the counter (`-1 - counter`), which starts at the complement of `START`: the
//! complement reverses the order of every `i64` and maps none outside it, so the counter counts up
//! while the values count down, and the engine's windows, which only count up, never issue a value
//! twice in either direction. `MINVALUE`, `MAXVALUE`, the bounds of `AS`, `CYCLE` and the
//! direction are kept in the metadata row and followed by `nextval`, `currval` and `setval`, which
//! read them when they are lowered (`lower::expr`), so `ALTER SEQUENCE` changes them for the
//! statements after it.

use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::statements::alter::{AlterSequenceStatement, AlterStatement};
use surrealdb_expr::expr::statements::define::{
	DefineKind, DefineSequenceStatement, DefineStatement,
};
use surrealdb_expr::expr::statements::remove::{RemoveSequenceStatement, RemoveStatement};
use surrealdb_expr::expr::statements::{IfelseStatement, InfoStatement, OutputStatement};
use surrealdb_expr::expr::{
	Block, Expr, Function, FunctionCall, Idiom, Kind, Literal, Part, PrefixOperator,
};
use surrealdb_pgsql::ast::stmt::{AlterSequenceStmt, CreateSequenceStmt};
use surrealdb_strand::Strand;

use crate::catalog::{BinderCatalog, metadata};
use crate::error::PlanError;

/// Canonical PostgreSQL sequence data type and its `(min, max)` integer bounds.
fn sequence_type_bounds(as_type: Option<&str>) -> Result<(&'static str, i64, i64), PlanError> {
	match as_type.map(str::to_ascii_lowercase).as_deref() {
		None | Some("bigint" | "int8") => Ok(("bigint", i64::MIN, i64::MAX)),
		Some("integer" | "int" | "int4") => {
			Ok(("integer", i64::from(i32::MIN), i64::from(i32::MAX)))
		}
		Some("smallint" | "int2") => Ok(("smallint", i64::from(i16::MIN), i64::from(i16::MAX))),
		Some(other) => Err(PlanError::InvalidParameterValue(format!(
			"sequence type must be smallint, integer, or bigint (got \"{other}\")"
		))),
	}
}

/// Resolved `(schema, unqualified_name, engine_name)` for a PostgreSQL sequence name.
fn resolve_sequence_name(
	parts: &[String],
	catalog: &dyn BinderCatalog,
) -> Result<(String, String, String), PlanError> {
	let (schema, engine_name) = crate::namespace::resolve_pgsql_table_name(parts, Some(catalog))?;
	let schema_name = schema.unwrap_or_else(|| "public".to_owned());
	let unqualified =
		engine_name.split_once('.').map_or(engine_name.as_str(), |(_, rest)| rest).to_owned();
	Ok((schema_name, unqualified, engine_name))
}

/// Resolved PostgreSQL sequence parameters validated against PG bounds.
struct ResolvedSeq {
	data_type: String,
	start: i64,
	increment: i64,
	min_value: i64,
	max_value: i64,
	cache: i64,
	cycle: bool,
}

/// Refuse an `INCREMENT` of zero, which PostgreSQL refuses, and of `i64::MIN`, whose size the
/// engine's counter cannot step by.
fn check_increment(increment: i64) -> Result<i64, PlanError> {
	match increment {
		0 => Err(PlanError::InvalidParameterValue("INCREMENT must not be zero".into())),
		i64::MIN => Err(PlanError::InvalidParameterValue(format!(
			"INCREMENT ({increment}) is out of range"
		))),
		_ => Ok(increment),
	}
}

/// The engine counter that stands for the sequence value `value` of a sequence stepping by
/// `increment`: the value itself counting up, its bitwise complement counting down.
fn engine_position(value: i64, increment: i64) -> i64 {
	if increment < 0 {
		!value
	} else {
		value
	}
}

/// The step of the engine counter of a sequence stepping by `increment`: its size.
fn engine_step(increment: i64) -> i64 {
	increment.checked_abs().unwrap_or(i64::MAX).max(1)
}

fn resolve_create_options(create: &CreateSequenceStmt) -> Result<ResolvedSeq, PlanError> {
	let (data_type, type_min, type_max) = sequence_type_bounds(create.as_type.as_deref())?;
	let increment = check_increment(create.increment.unwrap_or(1))?;
	let ascending = increment > 0;
	let min_value = match create.min_value {
		Some(Some(m)) => {
			if m < type_min || m > type_max {
				return Err(PlanError::InvalidParameterValue(format!(
					"MINVALUE ({m}) is out of range for sequence data type {data_type}"
				)));
			}
			m
		}
		_ if ascending => 1,
		_ => type_min,
	};
	let max_value = match create.max_value {
		Some(Some(m)) => {
			if m < type_min || m > type_max {
				return Err(PlanError::InvalidParameterValue(format!(
					"MAXVALUE ({m}) is out of range for sequence data type {data_type}"
				)));
			}
			m
		}
		_ if ascending => type_max,
		_ => -1,
	};
	if min_value >= max_value {
		return Err(PlanError::InvalidParameterValue(format!(
			"MINVALUE ({min_value}) must be less than MAXVALUE ({max_value})"
		)));
	}
	let start = create.start.unwrap_or(if ascending {
		min_value
	} else {
		max_value
	});
	if start < min_value {
		return Err(PlanError::InvalidParameterValue(format!(
			"START value ({start}) cannot be less than MINVALUE ({min_value})"
		)));
	}
	if start > max_value {
		return Err(PlanError::InvalidParameterValue(format!(
			"START value ({start}) cannot be greater than MAXVALUE ({max_value})"
		)));
	}
	let cache = match create.cache {
		Some(c) if c < 1 => {
			return Err(PlanError::InvalidParameterValue(format!(
				"CACHE ({c}) must be greater than zero"
			)));
		}
		Some(c) => c,
		None => 1,
	};
	let cycle = create.cycle.unwrap_or(false);
	Ok(ResolvedSeq {
		data_type: data_type.to_owned(),
		start,
		increment,
		min_value,
		max_value,
		cache,
		cycle,
	})
}

/// Refuses a sequence whose engine name is that of the sequence that numbers a serial or identity
/// column. A column's sequence is named `<table>.<column>` and a sequence in a schema other than
/// `public` is named `<schema>.<name>`, so the two can coincide, and a sequence that took the
/// column's name would share its count.
fn refuse_name_of_a_column_sequence(
	eng_name: &str,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	let taken = catalog
		.constraint_tables()
		.iter()
		.any(|table| table.columns.iter().any(|col| col.sequence.as_deref() == Some(eng_name)));
	if taken {
		return Err(PlanError::DuplicateTable(eng_name.to_owned()));
	}
	Ok(())
}

/// Whether the engine holds a sequence named `eng_name` as the statement runs.
fn sequence_exists(eng_name: &str) -> Expr {
	Expr::Binary {
		left: Box::new(Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Info(Box::new(InfoStatement::Db(false, None)))),
			Part::Field(Strand::from("sequences")),
			Part::Value(Expr::Literal(Literal::String(Strand::from(eng_name)))),
		]))),
		op: BinaryOperator::NotEqual,
		right: Box::new(Expr::Literal(Literal::None)),
	}
}

/// The field `field` of the engine's structured description of the sequence `eng_name`, as the
/// statement runs: `NONE` when there is no such sequence.
fn described(eng_name: &str, field: &str) -> Expr {
	Expr::Idiom(Idiom(vec![
		Part::Start(Expr::Info(Box::new(InfoStatement::Db(true, None)))),
		Part::Field(Strand::from("sequences")),
		Part::Where(Expr::Binary {
			left: Box::new(Expr::Idiom(Idiom::field(Strand::from("name")))),
			op: BinaryOperator::Equal,
			right: Box::new(Expr::Literal(Literal::String(Strand::from(eng_name)))),
		}),
		Part::First,
		Part::Field(Strand::from(field)),
	]))
}

/// `CREATE SEQUENCE [IF NOT EXISTS] name [options...]`: defines the engine sequence and records
/// its PostgreSQL sequence attributes in `__sql_metadata`.
pub(super) fn lower_create_sequence(
	create: &CreateSequenceStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (schema, _unqualified, eng_name) = resolve_sequence_name(&create.name.parts, catalog)?;
	refuse_name_of_a_column_sequence(&eng_name, catalog)?;
	let resolved = resolve_create_options(create)?;
	// A sequence that exists keeps its counter and its attributes: `IF NOT EXISTS` skips the
	// statement, and without it the definition below is refused.
	if create.if_not_exists && catalog.user_sequences().iter().any(|s| s.name == eng_name) {
		return Ok(Vec::new());
	}
	let engine_start = engine_position(resolved.start, resolved.increment);
	let kind = if create.if_not_exists {
		DefineKind::IfNotExists
	} else {
		DefineKind::Default
	};
	let name_lit = Expr::Literal(Literal::String(Strand::from(eng_name.as_str())));
	let define_seq = Expr::Define(Box::new(DefineStatement::Sequence(DefineSequenceStatement {
		kind,
		name: name_lit,
		batch: Expr::Literal(Literal::Integer(resolved.cache)),
		start: Expr::Literal(Literal::Integer(engine_start)),
		increment: Expr::Literal(Literal::Integer(engine_step(resolved.increment))),
		..Default::default()
	})));
	let mut body = vec![
		define_seq,
		metadata::put(
			&metadata::Key::sequence(&eng_name),
			&metadata::Row::SequenceMeta {
				schema,
				data_type: resolved.data_type,
				start: resolved.start,
				increment: resolved.increment,
				min_value: resolved.min_value,
				max_value: resolved.max_value,
				cache: resolved.cache,
				cycle: resolved.cycle,
			},
		),
	];
	// A sequence the catalog holds no row of may still exist in the engine, defined outside SQL
	// DDL. `IF NOT EXISTS` leaves it as it is and records nothing for it: the block returns before
	// the definition and the row when the sequence is there as it runs. The definition and the row
	// stay direct statements of the block, so later statements of the same query see them.
	if create.if_not_exists {
		body.insert(
			0,
			Expr::IfElse(Box::new(IfelseStatement {
				exprs: vec![(
					sequence_exists(&eng_name),
					Expr::Return(Box::new(OutputStatement {
						what: Expr::Literal(Literal::None),
						fetch: None,
					})),
				)],
				close: None,
			})),
		);
	}
	// One block, so a refused definition writes no row.
	Ok(vec![Expr::Block(Box::new(Block(body)))])
}

/// `ALTER SEQUENCE [IF EXISTS] name [RENAME TO new | SET SCHEMA s | options...]`.
pub(super) fn lower_alter_sequence(
	alter: &AlterSequenceStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (schema, unqualified, resolved_name) = resolve_sequence_name(&alter.name.parts, catalog)?;
	let constraint_tables = catalog.constraint_tables();
	let owned_engine =
		crate::catalog::relations::visible_to_engine_sequence_names(&constraint_tables)
			.into_iter()
			.find(|(vis, _)| *vis == resolved_name || *vis == unqualified)
			.map(|(_, eng)| eng);
	let existing_meta = catalog
		.user_sequences()
		.into_iter()
		.find(|s| s.name == resolved_name || (s.schema == schema && s.name == unqualified));

	// `ALTER SEQUENCE name RENAME TO new_name` or `SET SCHEMA new_schema`: the sequence is defined
	// under its new name, continues from the position the old one reached, and the old one is
	// removed. The statements run as one block, so a refusal of any of them leaves both names as
	// they were.
	if alter.rename_to.is_some() || alter.set_schema.is_some() {
		let new_schema = alter.set_schema.clone().unwrap_or_else(|| schema.clone());
		let new_unqualified = alter.rename_to.clone().unwrap_or_else(|| unqualified.clone());
		let new_eng_name = if new_schema == "public" {
			new_unqualified
		} else {
			format!("{new_schema}.{new_unqualified}")
		};
		let source_known = existing_meta.is_some() || owned_engine.is_some();
		let old_eng_name = owned_engine.unwrap_or_else(|| resolved_name.clone());
		if old_eng_name == new_eng_name {
			return Ok(Vec::new());
		}
		refuse_name_of_a_column_sequence(&new_eng_name, catalog)?;
		if catalog.user_sequences().iter().any(|s| s.name == new_eng_name) {
			return Err(PlanError::DuplicateTable(new_eng_name));
		}
		let new_name = Expr::Literal(Literal::String(Strand::from(new_eng_name.as_str())));
		let old_name = Expr::Literal(Literal::String(Strand::from(old_eng_name.as_str())));
		// The definition is refused when a sequence of the new name exists that the catalog does
		// not hold, such as one defined outside SQL DDL.
		let mut define = DefineSequenceStatement {
			kind: DefineKind::Default,
			name: new_name.clone(),
			batch: Expr::Literal(Literal::Integer(1)),
			start: Expr::Literal(Literal::Integer(1)),
			..Default::default()
		};
		if let Some(meta) = &existing_meta {
			define.batch = Expr::Literal(Literal::Integer(meta.cache));
			define.start =
				Expr::Literal(Literal::Integer(engine_position(meta.start, meta.increment)));
			define.increment = Expr::Literal(Literal::Integer(engine_step(meta.increment)));
		} else {
			// The engine's definition holds the step of a sequence no row describes.
			define.increment = Expr::Binary {
				left: Box::new(described(&old_eng_name, "increment")),
				op: BinaryOperator::NullCoalescing,
				right: Box::new(Expr::Literal(Literal::Integer(1))),
			};
		}
		// The new sequence issues next the lowest counter no node has issued from the old one, read
		// without drawing from it. Both are engine counters, so a descending sequence carries over
		// as it is.
		let position = Expr::Prefix {
			op: PrefixOperator::Cast(Kind::Int),
			expr: Box::new(described(&old_eng_name, "resume")),
		};
		let mut body = vec![
			Expr::Define(Box::new(DefineStatement::Sequence(define))),
			Expr::FunctionCall(Box::new(FunctionCall {
				receiver: Function::Normal("sequence::setval".to_string()),
				arguments: vec![new_name.clone(), position, Expr::Literal(Literal::Bool(false))],
			})),
		];
		if let Some(meta) = existing_meta {
			body.push(metadata::put(
				&metadata::Key::sequence(&new_eng_name),
				&metadata::Row::SequenceMeta {
					schema: new_schema,
					data_type: meta.data_type,
					start: meta.start,
					increment: meta.increment,
					min_value: meta.min_value,
					max_value: meta.max_value,
					cache: meta.cache,
					cycle: meta.cycle,
				},
			));
			body.push(metadata::remove(&metadata::Key::sequence(&old_eng_name)));
		} else {
			// Owned column sequence (serial/identity) or sequence created outside SQL DDL.
			// Rebind any table column whose DEFAULT draws from the old sequence so catalog
			// views (`information_schema.sequences`, `pg_attrdef`) reflect the renamed sequence.
			let visible_tables =
				crate::catalog::relations::with_visible_sequence_names(&constraint_tables);
			for (raw_table, vis_table) in constraint_tables.iter().zip(visible_tables.iter()) {
				for (raw_col, vis_col) in raw_table.columns.iter().zip(vis_table.columns.iter()) {
					let matches_raw = raw_col.sequence.as_deref() == Some(old_eng_name.as_str())
						|| raw_col.sequence.as_deref() == Some(resolved_name.as_str())
						|| raw_col.sequence.as_deref() == Some(unqualified.as_str());
					let matches_vis = vis_col.sequence.as_deref() == Some(resolved_name.as_str())
						|| vis_col.sequence.as_deref() == Some(unqualified.as_str());
					if matches_raw || matches_vis {
						let rid = raw_table.record_id_column.as_deref();
						let stored_col = super::stored_field_name(&raw_col.name, rid);
						let mut alter_f =
							crate::lower::foreign_key::alter_column(&raw_table.name, stored_col);
						let nextval = Expr::FunctionCall(Box::new(FunctionCall {
							receiver: Function::Normal("sequence::nextval".to_string()),
							arguments: vec![new_name.clone()],
						}));
						alter_f.default =
							surrealdb_expr::expr::statements::alter::AlterDefault::Set(nextval);
						body.push(crate::lower::foreign_key::alter(alter_f));
					}
				}
			}
		}
		let remove_old = |if_exists| {
			Expr::Remove(Box::new(RemoveStatement::Sequence(RemoveSequenceStatement {
				name: old_name.clone(),
				if_exists,
			})))
		};
		body.push(remove_old(true));
		let block = Expr::Block(Box::new(Block(body)));
		if source_known {
			return Ok(vec![block]);
		}
		// A source the catalog holds no row of is either a sequence defined outside SQL DDL or no
		// sequence at all, which is known only as the statement runs. The block runs when it
		// exists. Otherwise `IF EXISTS` does nothing, and without it the removal of the missing
		// sequence refuses the statement.
		return Ok(vec![Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(sequence_exists(&old_eng_name), block)],
			close: (!alter.if_exists).then(|| remove_old(false)),
		}))]);
	}

	let eng_name = owned_engine.clone().unwrap_or_else(|| resolved_name.clone());
	let name_expr = Expr::Literal(Literal::String(Strand::from(eng_name.as_str())));

	// Merge altered options with existing metadata (or PG defaults).
	let base_type =
		alter.as_type.as_deref().or_else(|| existing_meta.as_ref().map(|m| m.data_type.as_str()));
	let (data_type, type_min, type_max) = sequence_type_bounds(base_type)?;
	let old_increment = existing_meta.as_ref().map_or(1, |m| m.increment);
	let increment = check_increment(alter.increment.unwrap_or(old_increment))?;
	let ascending = increment > 0;
	// The engine's counter of a descending sequence is the complement of its values, so turning a
	// sequence round needs a position the statement gives: its `RESTART`.
	if (increment > 0) != (old_increment > 0) && alter.restart.is_none() {
		return Err(PlanError::UnsupportedStatement(
			"ALTER SEQUENCE reversing the direction of a sequence without RESTART".to_owned(),
		));
	}
	// The sequence of a serial or identity column is drawn by the column's default, which reads
	// no bound and counts up: a bound, `CYCLE` or a descending `INCREMENT` set on it would be
	// recorded and not followed.
	if existing_meta.is_none()
		&& owned_engine.is_some()
		&& (alter.min_value.is_some_and(|m| m.is_some())
			|| alter.max_value.is_some_and(|m| m.is_some())
			|| alter.cycle == Some(true)
			|| alter.as_type.is_some()
			|| !ascending)
	{
		return Err(PlanError::UnsupportedStatement(
			"ALTER SEQUENCE of the sequence of a serial or identity column with MINVALUE, \
			 MAXVALUE, CYCLE, AS or a negative INCREMENT"
				.to_owned(),
		));
	}
	// A bound at the limit of the old type moves to the limit of the new one, as PostgreSQL moves
	// it when `AS` changes the type.
	let old_bounds = existing_meta
		.as_ref()
		.map(|m| sequence_type_bounds(Some(m.data_type.as_str())))
		.transpose()?
		.map(|(_, min, max)| (min, max));
	let min_value = match alter.min_value {
		Some(Some(m)) => m,
		Some(None) if ascending => 1,
		Some(None) => type_min,
		None => existing_meta
			.as_ref()
			.map(|m| m.min_value)
			.filter(|min| old_bounds.is_none_or(|(old_min, _)| *min != old_min))
			.unwrap_or(if ascending {
				1
			} else {
				type_min
			}),
	};
	let max_value = match alter.max_value {
		Some(Some(m)) => m,
		Some(None) if ascending => type_max,
		Some(None) => -1,
		None => existing_meta
			.as_ref()
			.map(|m| m.max_value)
			.filter(|max| old_bounds.is_none_or(|(_, old_max)| *max != old_max))
			.unwrap_or(type_max),
	};
	if min_value < type_min || max_value > type_max {
		return Err(PlanError::InvalidParameterValue(format!(
			"MINVALUE ({min_value}) and MAXVALUE ({max_value}) must be within the range of \
			 sequence data type {data_type}"
		)));
	}
	if min_value >= max_value {
		return Err(PlanError::InvalidParameterValue(format!(
			"MINVALUE ({min_value}) must be less than MAXVALUE ({max_value})"
		)));
	}
	let start =
		alter.start.or_else(|| existing_meta.as_ref().map(|m| m.start)).unwrap_or(if ascending {
			min_value
		} else {
			max_value
		});
	if start < min_value {
		return Err(PlanError::InvalidParameterValue(format!(
			"START value ({start}) cannot be less than MINVALUE ({min_value})"
		)));
	}
	if start > max_value {
		return Err(PlanError::InvalidParameterValue(format!(
			"START value ({start}) cannot be greater than MAXVALUE ({max_value})"
		)));
	}
	let cache = match alter.cache {
		Some(c) if c < 1 => {
			return Err(PlanError::InvalidParameterValue(format!(
				"CACHE ({c}) must be greater than zero"
			)));
		}
		Some(c) => c,
		None => existing_meta.as_ref().map(|m| m.cache).unwrap_or(1),
	};
	// The engine's sequence claims its windows in the batch it was defined with, which its `ALTER
	// SEQUENCE` cannot change: a `CACHE` other than the one the catalog reports is refused rather
	// than recorded and not followed.
	if alter.cache.is_some_and(|c| c != existing_meta.as_ref().map_or(1, |m| m.cache)) {
		return Err(PlanError::UnsupportedStatement(
			"ALTER SEQUENCE changing the CACHE of a sequence".to_owned(),
		));
	}
	let cycle = alter.cycle.or_else(|| existing_meta.as_ref().map(|m| m.cycle)).unwrap_or(false);
	// A column default draws the engine's counter with no bound, counting up, so a sequence a
	// default draws takes no MINVALUE, MAXVALUE, CYCLE or descending INCREMENT, which statements
	// would follow and the default not.
	let bounded = min_value != 1 || max_value != type_max || cycle || !ascending;
	if bounded
		&& constraint_tables
			.iter()
			.flat_map(|table| &table.columns)
			.any(|column| column.sequence.as_deref() == Some(eng_name.as_str()))
	{
		return Err(PlanError::UnsupportedStatement(format!(
			"ALTER SEQUENCE {eng_name} with MINVALUE, MAXVALUE, CYCLE or a negative INCREMENT: a \
			 column DEFAULT draws it"
		)));
	}

	let mut exprs = Vec::new();
	// The definition's step changes in place, leaving the position where it is: the sequence
	// continues from the position it reached under the old step, the value after the last it
	// issued, and steps by the new one from there. A window a peer claimed under the old step is
	// served out first, as a cached PostgreSQL sequence serves its cache.
	if alter.increment.is_some() || alter.restart.is_none() {
		exprs.push(Expr::Alter(Box::new(AlterStatement::Sequence(AlterSequenceStatement {
			name: name_expr.clone(),
			if_exists: alter.if_exists,
			increment: alter
				.increment
				.map(|_| Expr::Literal(Literal::Integer(engine_step(increment)))),
			timeout: None,
		}))));
	}
	if let Some(restart) = alter.restart {
		// `RESTART` with no value restarts at `START`, which the metadata row holds as `ALTER
		// SEQUENCE` last set it; a sequence with no row restarts at its definition's `START`.
		let restart_at = restart.or(alter.start).or_else(|| existing_meta.as_ref().map(|_| start));
		let val_expr = if let Some(val) = restart_at {
			if val < min_value {
				return Err(PlanError::InvalidParameterValue(format!(
					"RESTART value ({val}) cannot be less than MINVALUE ({min_value})"
				)));
			}
			if val > max_value {
				return Err(PlanError::InvalidParameterValue(format!(
					"RESTART value ({val}) cannot be greater than MAXVALUE ({max_value})"
				)));
			}
			Expr::Literal(Literal::Integer(engine_position(val, increment)))
		} else {
			Expr::Literal(Literal::None)
		};
		let setval = Expr::FunctionCall(Box::new(FunctionCall {
			receiver: Function::Normal("sequence::setval".to_string()),
			arguments: vec![name_expr, val_expr, Expr::Literal(Literal::Bool(false))],
		}));
		if alter.if_exists {
			exprs.push(Expr::IfElse(Box::new(IfelseStatement {
				exprs: vec![(
					sequence_exists(&eng_name),
					Expr::Block(Box::new(Block(vec![setval]))),
				)],
				close: None,
			})));
		} else {
			exprs.push(setval);
		}
	}
	if existing_meta.is_some()
		|| alter.increment.is_some()
		|| alter.min_value.is_some()
		|| alter.max_value.is_some()
		|| alter.start.is_some()
		|| alter.cache.is_some()
		|| alter.cycle.is_some()
		|| alter.as_type.is_some()
	{
		let source_known = existing_meta.is_some() || owned_engine.is_some();
		let row = metadata::put(
			&metadata::Key::sequence(&eng_name),
			&metadata::Row::SequenceMeta {
				schema: existing_meta.map_or(schema, |m| m.schema),
				data_type: data_type.to_owned(),
				start,
				increment,
				min_value,
				max_value,
				cache,
				cycle,
			},
		);
		// A sequence the catalog holds no row of is described only when it exists as the statement
		// runs, so `IF EXISTS` over a missing name records nothing.
		exprs.push(if source_known {
			row
		} else {
			Expr::IfElse(Box::new(IfelseStatement {
				exprs: vec![(sequence_exists(&eng_name), row)],
				close: None,
			}))
		});
	}
	Ok(exprs)
}

/// `DROP SEQUENCE [IF EXISTS] name`: removes the engine sequence and its metadata row.
///
/// Resolves both user-defined sequences (`CREATE SEQUENCE`) and column-owned serial/identity
/// sequences whose PostgreSQL name is `{table}_{column}_seq` (stored in the engine under
/// `{table}.{column}`).
pub(super) fn lower_drop_sequence(
	parts: &[String],
	if_exists: bool,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, _, eng_name) = resolve_sequence_name(parts, catalog)?;
	let user_sequences = catalog.user_sequences();
	let is_user_seq = user_sequences.iter().any(|s| s.name == eng_name);
	let tables = catalog.constraint_tables();
	let target_name = if is_user_seq {
		eng_name.clone()
	} else if let Some(col_seq) = tables.iter().find_map(|table| {
		table.columns.iter().find_map(|col| {
			let pg_name = format!("{}_{}_seq", table.name, col.name);
			(pg_name == eng_name).then(|| super::sequence_name(&table.name, &col.name))
		})
	}) {
		col_seq
	} else {
		eng_name.clone()
	};
	let mut exprs =
		vec![Expr::Remove(Box::new(RemoveStatement::Sequence(RemoveSequenceStatement {
			name: Expr::Literal(Literal::String(Strand::from(target_name.as_str()))),
			if_exists,
		})))];
	if is_user_seq {
		exprs.push(metadata::remove(&metadata::Key::sequence(&eng_name)));
	}
	Ok(exprs)
}
