//! PostgreSQL `UPDATE ... FROM` and `DELETE ... USING`: a write whose rows are chosen by a join.
//!
//! The statement lowers to a plan of five steps that run in one transaction:
//!
//! 1. A `SELECT` over the target table and the `FROM` or `USING` relations, planned as any other
//!    select is, with the statement's `WHERE`. It yields one row for each matching combination of
//!    rows. A row holds the key of the target row, the value of each `SET` expression, and each
//!    column of another relation that a `RETURNING` item reads, every one read where the whole
//!    combination is visible. The select evaluates no `RETURNING` item.
//! 2. The first row of each target record, in the order of step 1. A record that several
//!    combinations match is written once, by the first of them, as PostgreSQL writes a row once by
//!    one of them. Records are told apart by the record the key names, so keys of different kinds
//!    that spell alike are different records.
//! 3. One `UPDATE` or `DELETE` of those records. Each record takes its values from the row of step
//!    2 that names it, so the write never reads another relation and never writes one. A record the
//!    session may not write is left as it is, and the write does not return it. The write returns
//!    the key of each record it wrote and each column of the target that a `RETURNING` item reads:
//!    as the record is left, for an `UPDATE` (what the table stores once its field clauses and
//!    declared types have run), and as it was, for a `DELETE`.
//! 4. One row for each record the write returned, shaped as a row of the join that the `RETURNING`
//!    items are planned over: the target's columns are those the write returned, and a column of
//!    another relation that an item reads is that column of the row of step 2 that names the
//!    record.
//! 5. The `RETURNING` items, planned as the items of a `SELECT` over that join and evaluated over
//!    the rows of step 4. Each is evaluated once for each record the write returned and for no
//!    other, so an item that fails for, or has an effect on, a record the session may not write is
//!    never evaluated for it. The result is one row for each record the write returned, so a record
//!    that was not written is not counted and not returned.
//!
//! The `SET` expressions are evaluated once, by the select of step 1, for each combination it
//! matches, so a volatile expression such as `random()` is stored as it is returned and is read
//! back as stored by an item that reads the column; it is evaluated for the combinations of records
//! the session may not write as well. The rows the select reads are those the session may select,
//! as in PostgreSQL, where a statement that reads a column of its target is subject to the select
//! policy of the target. An item that holds a subquery is refused, as the columns it reads from
//! the other relations are not all known to the plan, and so is one that holds a window function or
//! an aggregate, as PostgreSQL refuses it in a `RETURNING` list.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use surrealdb_expr::expr::data::Assignment;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::logical::{LogicalOp, LogicalSource, RelationAlias, SourceRef};
use surrealdb_expr::expr::statements::{
	DeleteStatement, IfelseStatement, OutputStatement, SetStatement, UpdateStatement,
};
use surrealdb_expr::expr::{
	AssignOperator, BinaryOperator, Block, ClosureExpr, Data, Expr, Field, Fields, Idiom, Kind,
	Literal, ObjectEntry, Output, Param, Part, PrefixOperator,
};
use surrealdb_pgsql::Span;
use surrealdb_pgsql::ast::expr::{ColumnRef, Expr as PgExpr, QualifiedName};
use surrealdb_pgsql::ast::stmt::{
	DeleteStmt, ResTarget, SelectStmt, SetClause, Statement, TableAlias, TableRef, UpdateStmt,
	WithClause,
};
use surrealdb_strand::Strand;

use super::{
	IdScope, assigned_pgsql_value, call, is_wildcard_target, pgsql_scope, relation_star_qualifier,
};
use crate::catalog::BinderCatalog;
use crate::descriptor::pgsql::{is_default_keyword, physical_name};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundColumnRef, BoundExpr, BoundTarget, KeyRead};

/// The alias of the column of the select that holds the key of the target row. The field of a
/// matching row that holds it is named by the keys the select gives its columns, which equal the
/// alias.
const KEY: &str = "__sql_write_key";
/// The prefix of the alias of the column that holds the value of the `SET` expression at a
/// position.
const VALUE: &str = "__sql_write_value_";
/// The prefix of the alias of the column that holds a column of another relation that a `RETURNING`
/// item reads, by the position of the column among those.
const SOURCE: &str = "__sql_write_source_";
/// The variable the matching rows are held in.
const MATCHED: &str = "sql_write_matched";
/// The variable the first matching row of each target row is held in.
const ONCE: &str = "sql_write_once";
/// The variable that holds, for the key of each target row, the position of its first row.
const FIRST: &str = "sql_write_first";
/// The variable the rows the write returned are held in.
const DONE: &str = "sql_write_done";
/// The variable the rows the `RETURNING` items are evaluated over are held in.
const CARRY: &str = "sql_write_carry";
/// The variable the rows of the result are held in.
const ANSWERED: &str = "sql_write_answered";

/// `scope`, the scope of the target of a write, for a target that `alias` names, if it has one.
/// A table with an alias is named by the alias alone, so the name of the table no longer names its
/// columns.
pub(super) fn named_by_alias<'a>(mut scope: IdScope<'a>, alias: Option<&str>) -> IdScope<'a> {
	if let Some(alias) = alias {
		scope.qualifiers = vec![alias.to_string()];
	}
	scope
}

/// What the parser makes of `SELECT 1`, parsed on first use. No input reaches it, so an error can
/// only be the parser's own.
static BLANK_SELECT: LazyLock<Result<SelectStmt, String>> =
	LazyLock::new(|| match surrealdb_pgsql::parse_statement("SELECT 1") {
		Ok(Statement::Select(select)) => Ok(*select),
		Ok(_) => Err("`SELECT 1` parsed as something other than a SELECT".to_owned()),
		Err(error) => Err(error.to_string()),
	});

/// A `SELECT` with no clause, which the `SELECT` of a joined write starts from. It has the clauses
/// the parser gives `SELECT 1` and none of its own, whatever clauses the AST of a `SELECT` has.
pub(crate) fn blank_select() -> Result<SelectStmt, PlanError> {
	BLANK_SELECT.as_ref().map(SelectStmt::clone).map_err(|error| PlanError::Custom(error.clone()))
}

/// The parts of an `UPDATE` or a `DELETE` that the lowering reads.
struct JoinedWrite<'a> {
	with: Option<&'a WithClause>,
	relation: &'a QualifiedName,
	alias: Option<&'a str>,
	/// The `SET` assignments of an `UPDATE`; empty for a `DELETE`.
	assignments: &'a [SetClause],
	sources: &'a [TableRef],
	predicate: Option<&'a PgExpr>,
	returning: Option<&'a [ResTarget]>,
	span: Span,
}

/// Lower a PostgreSQL `UPDATE ... FROM` to a plan.
///
/// `catalog` is asked about every relation of the statement, as a `SELECT` over them would.
pub fn lower_pgsql_update_from(
	update: &UpdateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<LogicalOp, PlanError> {
	lower_pgsql_update_from_with_rls(update, catalog, None)
}

/// Lower a PostgreSQL `UPDATE ... FROM` to a plan, optionally splicing an atomic row-level
/// security `WITH CHECK` validation step over complete post-update rows (`RETURN AFTER`) before
/// emitting the caller-visible `RETURNING` or empty count rows.
pub fn lower_pgsql_update_from_with_rls(
	update: &UpdateStmt,
	catalog: &dyn BinderCatalog,
	rls: Option<super::RlsPlanCheck>,
) -> Result<LogicalOp, PlanError> {
	lower_joined_write(
		&JoinedWrite {
			with: update.with.as_ref(),
			relation: &update.relation,
			alias: update.alias.as_deref(),
			assignments: &update.assignments,
			sources: update.from.as_deref().unwrap_or_default(),
			predicate: update.where_clause.as_ref(),
			returning: update.returning.as_deref(),
			span: update.span,
		},
		catalog,
		rls,
	)
}

/// Lower a PostgreSQL `DELETE ... USING` to a plan; see [`lower_pgsql_update_from`].
pub fn lower_pgsql_delete_using(
	delete: &DeleteStmt,
	catalog: &dyn BinderCatalog,
) -> Result<LogicalOp, PlanError> {
	lower_joined_write(
		&JoinedWrite {
			with: delete.with.as_ref(),
			relation: &delete.relation,
			alias: delete.alias.as_deref(),
			assignments: &[],
			sources: delete.using.as_deref().unwrap_or_default(),
			predicate: delete.where_clause.as_ref(),
			returning: delete.returning.as_deref(),
			span: delete.span,
		},
		catalog,
		None,
	)
}

fn lower_joined_write(
	write: &JoinedWrite<'_>,
	catalog: &dyn BinderCatalog,
	rls: Option<super::RlsPlanCheck>,
) -> Result<LogicalOp, PlanError> {
	// The column a `DEFAULT` stands for is the default of the table, which the select that picks
	// the rows cannot read as a value.
	if write.assignments.iter().any(|set| is_default_keyword(&set.value)) {
		return Err(PlanError::UnsupportedExpression(
			"DEFAULT in the SET list of a statement that reads another relation; assign the \
			 value itself"
				.into(),
		));
	}
	let (schema, table) =
		crate::namespace::resolve_pgsql_table_name(&write.relation.parts, Some(catalog))?;
	let scope = named_by_alias(pgsql_scope(write.relation, schema, &table, catalog), write.alias);
	let qualifier = match write.alias {
		Some(alias) => alias.to_string(),
		None => write.relation.parts.last().cloned().unwrap_or_default(),
	};
	let policy = DialectPolicy::postgres();
	let span = write.span;

	// The relations of the statement are told apart by name, so a name stands for one of them.
	let mut exposed = vec![qualifier.clone()];
	for source in write.sources {
		exposed_names(source, &mut exposed);
	}
	for (position, name) in exposed.iter().enumerate() {
		let folded = policy.fold_identifier(name);
		if exposed[..position].iter().any(|other| policy.fold_identifier(other) == folded) {
			return Err(PlanError::Custom(format!(
				"table name \"{name}\" specified more than once"
			)));
		}
	}

	let target = TableRef::Table {
		name: physical_name(write.relation, write.with.is_some()),
		alias: write.alias.map(|name| TableAlias {
			name: name.to_string(),
			columns: Vec::new(),
			span,
		}),
		span,
	};
	// A join expression is planned as the left input of the join it is in, never as the right
	// input of a comma-separated list. It is therefore listed first, followed by the other
	// relations and the target, and a second join expression has no position it can be planned
	// in. The relations of a comma-separated list combine as a cross join, so their order does
	// not change which rows match.
	let (joins, others): (Vec<TableRef>, Vec<TableRef>) =
		write.sources.iter().cloned().partition(|source| matches!(source, TableRef::Join { .. }));
	if joins.len() > 1 {
		return Err(PlanError::UnsupportedExpression(
			"more than one join expression in the list of relations of a write; join the relations \
			 in a single expression"
				.into(),
		));
	}
	let from: Vec<TableRef> = if joins.is_empty() {
		std::iter::once(target).chain(others).collect()
	} else {
		joins.into_iter().chain(others).chain(std::iter::once(target)).collect()
	};

	let items = match write.returning {
		// The columns a `*` stands for are those of every relation of the join, which are not
		// known before the rows come back, and the rows of a join hold more than those columns.
		Some(items)
			if items.iter().any(|item| {
				is_wildcard_target(item) || relation_star_qualifier(item).is_some()
			}) =>
		{
			return Err(PlanError::UnsupportedExpression(
				"RETURNING * of a statement that reads another relation; list the columns".into(),
			));
		}
		Some(items) => items,
		None => &[],
	};

	// The select that picks the rows lists the key of the target row and the value of each `SET`
	// expression, under aliases of its own.
	let key_field = if scope.is_detached_id() {
		"id".to_string()
	} else {
		scope.key_column_name()
	};
	let mut targets = vec![ResTarget {
		expr: PgExpr::ColumnRef(ColumnRef {
			fields: vec![qualifier, key_field],
			span,
		}),
		alias: Some(KEY.to_string()),
		span,
	}];
	for (position, set) in write.assignments.iter().enumerate() {
		targets.push(ResTarget {
			expr: set.value.clone(),
			alias: Some(format!("{VALUE}{position}")),
			span,
		});
	}
	let mut select = blank_select()?;
	select.with = write.with.cloned();
	select.targets = targets;
	select.from.clone_from(&from);
	select.where_clause = write.predicate.cloned();
	select.span = span;
	let mut matching = crate::binder::pgsql::bind_select(&select, catalog, &policy, None)?;
	// On a table with a detached SQL `id` column (`__sql_id`), the synthetic target key column
	// must still read SurrealDB's native record `id` so the UPDATE/DELETE targets the stored rows.
	let target_index = {
		let Some(BoundExpr::Column(key_column)) =
			matching.targets.first_mut().map(|target| &mut target.expr)
		else {
			return Err(PlanError::Custom("the key of a joined write is not a column".into()));
		};
		if scope.is_detached_id() {
			key_column.detached_id = false;
			key_column.id_table = Some(table.clone());
			key_column.key_read = KeyRead::None;
		}
		key_column.relation_index
	};
	crate::semantics::fold_select(&mut matching, &policy)?;

	// The `RETURNING` items, planned as the items of a select over the same relations, which the
	// plan evaluates over the rows the write returned. The columns of the other relations that they
	// read are carried by the select that picks the rows.
	let mut carried: Vec<(usize, String)> = Vec::new();
	let mut target_columns: Vec<String> = Vec::new();
	let mut answered = None;
	if !items.is_empty() {
		let mut select = blank_select()?;
		select.with = write.with.cloned();
		select.targets = items.to_vec();
		select.from.clone_from(&from);
		select.span = span;
		let mut bound = crate::binder::pgsql::bind_select(&select, catalog, &policy, None)?;
		crate::semantics::fold_select(&mut bound, &policy)?;
		if crate::output_keys::output_keys(&bound.targets).is_none() {
			return Err(PlanError::Custom(
				"the columns of a joined write are not all listed".into(),
			));
		}
		let mut columns = Vec::new();
		for target in &bound.targets {
			if crate::lower::expr::bound_expr_contains_aggregate(&target.expr) {
				return Err(PlanError::UnsupportedExpression(
					"an aggregate function in the RETURNING list of a statement that reads another \
					 relation"
						.into(),
				));
			}
			read_columns(&target.expr, &mut columns)?;
		}
		// A column the schema left open is read from the first of several relations that holds one,
		// so each of them is read: the target by the write, any other by the select.
		for column in &columns {
			let stored_name = if column.id_table.is_some() && !column.aggregate_output {
				"id"
			} else if column.detached_id && !column.aggregate_output {
				crate::catalog::DETACHED_ID_FIELD
			} else {
				column.column.as_str()
			};
			let relations =
				std::iter::once(column.relation_index).chain(column.also_in.iter().copied());
			for relation in relations {
				if relation == target_index {
					if !target_columns.contains(&column.column) {
						target_columns.push(column.column.clone());
					}
				} else if !carried
					.iter()
					.any(|(held, name)| *held == relation && name == stored_name)
				{
					carried.push((relation, stored_name.to_string()));
				}
			}
		}
		answered = Some(bound);
	}
	for (position, (relation, column)) in carried.iter().enumerate() {
		matching.targets.push(BoundTarget {
			expr: BoundExpr::Column(stored_column(*relation, column)),
			alias: Some(format!("{SOURCE}{position}")),
			is_wildcard: false,
			table_wildcard: None,
		});
	}
	let Some(keys) = crate::output_keys::output_keys(&matching.targets) else {
		return Err(PlanError::Custom("the columns of a joined write are not all listed".into()));
	};
	let matching = crate::lower_bound_select(&matching, &policy)?;
	let key = keys[0].clone();
	let value_end = 1 + write.assignments.len();
	let value_keys = &keys[1..value_end];
	let source_keys = &keys[value_end..];

	// The row of the combination that names the record being written, which the values assigned
	// and the columns of other relations are read through.
	let own_row = |field: &str| {
		first_row_of(record_text_of(Expr::Idiom(Idiom::field("id".to_string()))), field)
	};
	let records =
		call("array::map", vec![param(ONCE), closure(&["r"], record_of(&table, "r", &key))]);
	// The write returns the key of each record it wrote and the columns of the record that the
	// `RETURNING` items read: as the record is left, for an `UPDATE`, and as it was, for a
	// `DELETE`, which reads them from the row it removed.
	let stored_target_columns: Vec<String> =
		target_columns.iter().map(|name| scope.stored_column(name)).collect();
	let returned_columns = |before: bool| {
		let named = std::iter::once("id")
			.chain(stored_target_columns.iter().map(String::as_str).filter(|name| *name != "id"));
		Output::Fields(Fields::Select(
			named
				.map(|name| {
					Field::Single(Selector {
						expr: if before {
							super::deleted_field(name)
						} else {
							Expr::Idiom(Idiom::field(name.to_string()))
						},
						alias: before.then(|| Idiom::field(name.to_string())),
					})
				})
				.collect(),
		))
	};
	let statement = if write.assignments.is_empty() {
		Expr::Delete(Box::new(DeleteStatement {
			what: vec![records],
			output: Some(returned_columns(true)),
			..Default::default()
		}))
	} else {
		let mut assignments = Vec::with_capacity(write.assignments.len());
		for (position, set) in write.assignments.iter().enumerate() {
			let value = own_row(&value_keys[position]);
			assignments.push(Assignment {
				place: Idiom::field(scope.stored_column(&set.column)),
				operator: AssignOperator::Assign,
				value: assigned_pgsql_value(&scope, &set.column, value)?,
			});
		}
		Expr::Update(Box::new(UpdateStatement {
			what: vec![records],
			data: Some(Data::SetExpression(assignments)),
			output: Some(if rls.is_some() {
				Output::After
			} else {
				returned_columns(false)
			}),
			..Default::default()
		}))
	};
	let bind = |name: &str, what: Expr| {
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(name),
			what,
			kind: None,
		}))
	};
	let mut statements = vec![
		// The value is replaced by the matching rows once the program is lowered.
		bind(MATCHED, Expr::Literal(Literal::None)),
		bind(FIRST, first_positions(&table, &key)),
		bind(ONCE, first_rows(&table, &key)),
		bind(DONE, statement),
	];
	if let Some(rls_check) = rls {
		statements.push(bind("__rls_rows", param(DONE)));
		statements.push(rls_check.check_stmt);
	}
	if answered.is_some() {
		let written = "w";
		let row = carried_row(written, target_index, &carried, source_keys);
		statements
			.push(bind(CARRY, call("array::map", vec![param(DONE), closure(&[written], row)])));
		// The value is replaced by the items evaluated over those rows once the program is lowered.
		statements.push(bind(ANSWERED, Expr::Literal(Literal::None)));
		statements.push(Expr::Return(Box::new(OutputStatement {
			what: param(ANSWERED),
			fetch: None,
		})));
	} else {
		// One empty row for each record the write returned.
		let row = Expr::Literal(Literal::Object(Vec::new()));
		statements.push(Expr::Return(Box::new(OutputStatement {
			what: call("array::map", vec![param(DONE), closure(&["w"], row)]),
			fetch: None,
		})));
	}
	let answer = match answered {
		Some(mut bound) => {
			// The items read the columns they name from the rows they are evaluated over, so the
			// select has no relation of its own to read.
			bound.from = None;
			bound.with = None;
			bound.where_clause = None;
			let mut answer = crate::lower_bound_select(&bound, &policy)?;
			read_carried_rows(&mut answer)?;
			Some(answer)
		}
		None => None,
	};
	let mut plan = surrealdb_expr::expr::logical::lower(Expr::Block(Box::new(Block(statements))))
		.map_err(|error| PlanError::Custom(error.to_string()))?;
	let LogicalOp::Sequence(sequence) = &mut plan else {
		return Err(PlanError::Custom("a block lowered to something other than a sequence".into()));
	};
	let (mut matching, mut answer) = (Some(matching), answer);
	for statement in &mut sequence.stmts {
		let LogicalOp::Let(binding) = statement else {
			continue;
		};
		let value = match binding.name.as_str() {
			MATCHED => matching.take(),
			ANSWERED => answer.take(),
			_ => None,
		};
		if let Some(value) = value {
			*binding.value = value;
		}
	}
	if matching.is_some() || answer.is_some() {
		return Err(PlanError::Custom("the program of a joined write has no binding".into()));
	}
	Ok(plan)
}

/// The column `column` of the relation at `relation`, as the table stores it: not read as the key
/// of a record id or of a link, so that it is the value a later read of the same column over a row
/// that holds it reads.
fn stored_column(relation: usize, column: &str) -> BoundColumnRef {
	BoundColumnRef {
		relation_index: relation,
		relation_name: String::new(),
		column: column.to_string(),
		declared_type: crate::SqlType::Unknown,
		correlation_depth: 0,
		id_table: None,
		link_table: None,
		enum_column: None,
		composite: None,
		declared_sql: None,
		collation: None,
		detached_id: false,
		aggregate_output: false,
		key_read: KeyRead::None,
		also_in: Vec::new(),
		carried_as: None,
	}
}

/// The columns `expr` reads, pushed onto `columns`.
///
/// A subquery, a window function and the other forms whose columns the plan cannot see are
/// refused.
fn read_columns(expr: &BoundExpr, columns: &mut Vec<BoundColumnRef>) -> Result<(), PlanError> {
	match expr {
		BoundExpr::Literal(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => {}
		BoundExpr::Column(column) => columns.push(column.clone()),
		BoundExpr::Access {
			base: operand,
			..
		}
		| BoundExpr::Unary {
			expr: operand,
			..
		}
		| BoundExpr::IsNull {
			expr: operand,
			..
		}
		| BoundExpr::Cast {
			expr: operand,
			..
		}
		| BoundExpr::Collate {
			expr: operand,
			..
		} => read_columns(operand, columns)?,
		BoundExpr::Binary {
			left,
			right,
			..
		} => {
			read_columns(left, columns)?;
			read_columns(right, columns)?;
		}
		BoundExpr::FunctionCall {
			args,
			..
		} => {
			for arg in args {
				read_columns(arg, columns)?;
			}
		}
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			if let Some(operand) = operand {
				read_columns(operand, columns)?;
			}
			for (when, then) in branches {
				read_columns(when, columns)?;
				read_columns(then, columns)?;
			}
			if let Some(else_expr) = else_expr {
				read_columns(else_expr, columns)?;
			}
		}
		BoundExpr::Between {
			expr: operand,
			low,
			high,
			..
		} => {
			read_columns(operand, columns)?;
			read_columns(low, columns)?;
			read_columns(high, columns)?;
		}
		BoundExpr::InList {
			expr: operand,
			list,
			..
		} => {
			read_columns(operand, columns)?;
			for item in list {
				read_columns(item, columns)?;
			}
		}
		BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		} => {
			return Err(PlanError::UnsupportedExpression(
				"a subquery or a window function in the RETURNING list of a statement that reads \
				 another relation"
					.into(),
			));
		}
	}
	Ok(())
}

/// The row the `RETURNING` items of a joined write are evaluated over, for the row of the write's
/// result that the variable `written` holds: a row of the join the items are planned over, in which
/// the target, at the position `target`, is the row the write returned and each column of another
/// relation that the items read is that column of the first matching row of the record the row
/// written names. The column at a position of `carried` is held by the matching row under the key
/// at the same position of `source_keys`.
///
/// A row of a join holds the columns of its first relation as its own fields and those of each
/// other relation under the alias the join gives it.
fn carried_row(
	written: &str,
	target: usize,
	carried: &[(usize, String)],
	source_keys: &[String],
) -> Expr {
	let mut relations: BTreeMap<usize, Vec<ObjectEntry>> = BTreeMap::new();
	for ((relation, column), key) in carried.iter().zip(source_keys) {
		relations.entry(*relation).or_default().push(ObjectEntry {
			key: Strand::from(column.as_str()),
			value: first_row_of(record_text_of(field_of(written, "id")), key),
		});
	}
	let object = |entries: Vec<ObjectEntry>| Expr::Literal(Literal::Object(entries));
	let alias = |relation: usize| RelationAlias::new(relation - 1).name().clone();
	let row = param(written);
	let mut entries = Vec::new();
	if target > 0 {
		// The first relation is not the target: its columns are fields of the row.
		entries.extend(relations.remove(&0).unwrap_or_default());
		entries.push(ObjectEntry {
			key: alias(target),
			value: row.clone(),
		});
	}
	for (relation, columns) in relations {
		entries.push(ObjectEntry {
			key: alias(relation),
			value: object(columns),
		});
	}
	if target > 0 {
		object(entries)
	} else if entries.is_empty() {
		row
	} else {
		call("object::extend", vec![row, object(entries)])
	}
}

/// Make the rows of `answer`, a projection of one empty row, those of the variable that holds the
/// rows the items are evaluated over.
fn read_carried_rows(answer: &mut LogicalOp) -> Result<(), PlanError> {
	if let LogicalOp::Project(project) = answer {
		return read_carried_rows(&mut project.input);
	}
	if matches!(answer, LogicalOp::Values(_)) {
		*answer = LogicalOp::Source(LogicalSource {
			source: SourceRef::Param(Param::from(CARRY.to_string())),
			schema: None,
			with: None,
			for_update: false,
		});
		return Ok(());
	}
	Err(PlanError::Custom("the items of a joined write did not lower to a projection".into()))
}

fn param(name: &str) -> Expr {
	Expr::Param(Param::from(name.to_string()))
}

/// The field `field` of the value the variable `variable` holds.
fn field_of(variable: &str, field: &str) -> Expr {
	Expr::Idiom(Idiom(vec![Part::Start(param(variable)), Part::Field(Strand::from(field))]))
}

fn closure(arguments: &[&str], body: Expr) -> Expr {
	Expr::Closure(Box::new(ClosureExpr {
		args: arguments.iter().map(|name| (Param::from((*name).to_string()), Kind::Any)).collect(),
		returns: None,
		body,
	}))
}

/// The record of the table `table` that the key of the matching row `variable` holds, in its field
/// `key`, names.
fn record_of(table: &str, variable: &str, key: &str) -> Expr {
	call(
		"type::record",
		vec![Expr::Literal(Literal::String(Strand::from(table))), field_of(variable, key)],
	)
}

/// The record a matching row names as text, which tells keys of different kinds apart where their
/// text is the same (the integer `1` and the string `'1'`), and is the same for the rows that
/// name one record.
fn record_text(table: &str, variable: &str, key: &str) -> Expr {
	Expr::Prefix {
		op: PrefixOperator::Cast(Kind::String),
		expr: Box::new(record_of(table, variable, key)),
	}
}

/// `{ <record>: <position of the first row that names it> }` over the matching rows, for the
/// records of the table `table`, whose keys the rows hold in their field `key`.
fn first_positions(table: &str, key: &str) -> Expr {
	let entries = call(
		"array::map",
		vec![
			param(MATCHED),
			closure(
				&["r", "i"],
				Expr::Literal(Literal::Array(vec![record_text(table, "r", key), param("i")])),
			),
		],
	);
	// The last entry of a key is the one kept, so the entries are listed last first.
	call("object::from_entries", vec![call("array::reverse", vec![entries])])
}

/// The record `id` names as text, as [`record_text`] spells the record a matching row names.
fn record_text_of(id: Expr) -> Expr {
	Expr::Prefix {
		op: PrefixOperator::Cast(Kind::String),
		expr: Box::new(id),
	}
}

/// The field `field` of the first matching row of the record that `text` spells.
fn first_row_of(text: Expr, field: &str) -> Expr {
	Expr::Idiom(Idiom(vec![
		Part::Start(param(MATCHED)),
		Part::Value(Expr::Idiom(Idiom(vec![Part::Start(param(FIRST)), Part::Value(text)]))),
		Part::Field(Strand::from(field)),
	]))
}

/// The matching rows that are the first to name their record, in their order.
fn first_rows(table: &str, key: &str) -> Expr {
	let is_first = Expr::Binary {
		left: Box::new(Expr::Idiom(Idiom(vec![
			Part::Start(param(FIRST)),
			Part::Value(record_text(table, "r", key)),
		]))),
		op: BinaryOperator::Equal,
		right: Box::new(param("i")),
	};
	let kept = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(is_first, param("r"))],
		close: Some(Expr::Literal(Literal::None)),
	}));
	let present = Expr::Binary {
		left: Box::new(param("x")),
		op: BinaryOperator::NotEqual,
		right: Box::new(Expr::Literal(Literal::None)),
	};
	call(
		"array::filter",
		vec![
			call("array::map", vec![param(MATCHED), closure(&["r", "i"], kept)]),
			closure(&["x"], present),
		],
	)
}

/// The names the relations of `source` are referred to by in the statement, added to `names`: the
/// alias of each, and the name of a table that has none.
fn exposed_names(source: &TableRef, names: &mut Vec<String>) {
	match source {
		TableRef::Table {
			name,
			alias,
			..
		} => match alias {
			Some(alias) => names.push(alias.name.clone()),
			None => names.extend(name.parts.last().cloned()),
		},
		TableRef::Function {
			alias,
			..
		}
		| TableRef::GraphTable {
			alias,
			..
		} => names.extend(alias.as_ref().map(|alias| alias.name.clone())),
		TableRef::JsonTable(table) => {
			names.extend(table.alias.as_ref().map(|alias| alias.name.clone()));
		}
		TableRef::Subquery {
			alias,
			..
		} => names.push(alias.name.clone()),
		TableRef::Join {
			left,
			right,
			..
		} => {
			exposed_names(left, names);
			exposed_names(right, names);
		}
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::logical::LogicalOp;
	use surrealdb_types::ToSql;

	use super::*;
	use crate::catalog::EmptyCatalog;

	fn update(sql: &str) -> UpdateStmt {
		let Statement::Update(update) = surrealdb_pgsql::parse_statement(sql).unwrap() else {
			panic!("expected an UPDATE: {sql}");
		};
		*update
	}

	fn delete(sql: &str) -> DeleteStmt {
		let Statement::Delete(delete) = surrealdb_pgsql::parse_statement(sql).unwrap() else {
			panic!("expected a DELETE: {sql}");
		};
		*delete
	}

	/// The `WHERE` of `sql`, an `UPDATE` or a `DELETE` of one table, lowered as one statement.
	fn lowered_condition(sql: &str) -> String {
		let statement = surrealdb_pgsql::parse_statement(sql).unwrap();
		let condition = if let Statement::Update(update) = &statement {
			let Ok(Expr::Update(lowered)) = crate::lower_pgsql_update(update, &EmptyCatalog) else {
				panic!("expected an UPDATE: {sql}");
			};
			lowered.cond
		} else if let Statement::Delete(delete) = &statement {
			let Ok(Expr::Delete(lowered)) = crate::lower_pgsql_delete(delete, &EmptyCatalog) else {
				panic!("expected a DELETE: {sql}");
			};
			lowered.cond
		} else {
			panic!("expected an UPDATE or a DELETE: {sql}");
		};
		condition.expect("the statement has a WHERE").0.to_sql()
	}

	#[test]
	fn the_alias_of_the_target_of_a_write_names_its_key() {
		assert_eq!(lowered_condition("UPDATE emp e SET name = 'z' WHERE e.id = 3"), "id = (emp:3)");
		assert_eq!(
			lowered_condition("UPDATE emp AS e SET name = 'z' WHERE e.name = 'a'"),
			"name = 'a'"
		);
		assert_eq!(lowered_condition("DELETE FROM emp e WHERE e.id = 3"), "id = (emp:3)");
	}

	#[test]
	fn two_join_expressions_in_the_list_of_relations_are_refused() {
		let update = update(
			"UPDATE t SET n = d.w FROM a JOIN b ON b.a_id = a.id, c JOIN d ON d.c_id = c.id \
			 WHERE c.b_id = b.id",
		);
		let error = lower_pgsql_update_from(&update, &EmptyCatalog).unwrap_err();
		assert!(matches!(error, PlanError::UnsupportedExpression(_)), "{error:?}");
	}

	/// A catalog that lists the columns of a target `t` and of a source `s`, which share `n` and
	/// `x`.
	fn shared_columns() -> crate::catalog::MemoryCatalog {
		let mut catalog = crate::catalog::MemoryCatalog::new();
		catalog.define_table(None, "t", &["id", "n", "x", "name"]);
		catalog.define_table(None, "s", &["id", "n", "x", "label"]);
		catalog
	}

	/// The plan of `sql` over [`shared_columns`], printed.
	fn planned(sql: &str) -> Result<String, PlanError> {
		lower_pgsql_update_from(&update(sql), &shared_columns()).map(|plan| format!("{plan:?}"))
	}

	#[test]
	fn a_column_both_the_target_and_a_source_have_is_ambiguous_without_its_relation() {
		let error =
			planned("UPDATE t SET x = s.x FROM s WHERE s.id = t.id RETURNING x + 1").unwrap_err();
		assert_eq!(error, PlanError::AmbiguousColumn("x".into()));
		let error =
			planned("UPDATE t SET x = s.x FROM s WHERE s.id = t.id RETURNING x").unwrap_err();
		assert_eq!(error, PlanError::AmbiguousColumn("x".into()));
		// Named by its relation, the column is the target's or the source's.
		assert!(planned("UPDATE t SET x = s.x FROM s WHERE s.id = t.id RETURNING t.x + 1").is_ok());
		assert!(planned("UPDATE t SET x = s.x FROM s WHERE s.id = t.id RETURNING s.x + 1").is_ok());
	}

	#[test]
	fn a_name_the_statement_gives_two_relations_is_refused() {
		for sql in [
			"UPDATE t SET n = 1 FROM t WHERE t.id = 1",
			"UPDATE t SET n = 1 FROM s AS t WHERE t.id = 1",
			"UPDATE t AS s SET n = 1 FROM s WHERE s.id = 1",
			"UPDATE t SET n = 1 FROM s, s WHERE s.id = 1",
			"UPDATE t SET n = 1 FROM s JOIN s AS u ON u.id = s.id, s AS u WHERE s.id = 1",
		] {
			let error = lower_pgsql_update_from(&update(sql), &EmptyCatalog).unwrap_err();
			assert!(
				matches!(&error, PlanError::Custom(message) if message.ends_with("specified more than once")),
				"{sql}: {error:?}"
			);
		}
		let Statement::Delete(delete) =
			surrealdb_pgsql::parse_statement("DELETE FROM t USING t WHERE t.id = 99").unwrap()
		else {
			panic!("expected a DELETE");
		};
		let error = lower_pgsql_delete_using(&delete, &EmptyCatalog).unwrap_err();
		assert_eq!(error, PlanError::Custom("table name \"t\" specified more than once".into()));
		// Aliased apart, the same table is two relations.
		assert!(
			lower_pgsql_update_from(
				&update("UPDATE t SET n = x.n FROM t AS x WHERE x.id = t.id"),
				&EmptyCatalog
			)
			.is_ok()
		);
	}

	#[test]
	fn a_common_table_expression_named_like_the_target_is_not_the_target() {
		// The target is the table `t`; only `FROM t` would read the common table expression.
		let LogicalOp::Sequence(sequence) = lower_pgsql_update_from(
			&update(
				"WITH t AS (SELECT 2 AS id) UPDATE t SET n = s.n FROM s \
				 WHERE s.id = t.id RETURNING t.n",
			),
			&EmptyCatalog,
		)
		.unwrap() else {
			panic!("expected a sequence");
		};
		let Some(LogicalOp::Let(matching)) = sequence.stmts.first() else {
			panic!("expected the matching rows first");
		};
		let matching = format!("{:?}", matching.value);
		assert!(matching.contains("Table(TableName(\"t\"))"), "{matching}");
		assert!(matching.contains("Table(TableName(\"s\"))"), "{matching}");
		// A name of the `FROM` list is the common table expression.
		let LogicalOp::Sequence(sequence) = lower_pgsql_update_from(
			&update(
				"WITH t AS (SELECT 2 AS id) UPDATE t SET n = c.id FROM t AS c \
				 WHERE c.id = t.id",
			),
			&EmptyCatalog,
		)
		.unwrap() else {
			panic!("expected a sequence");
		};
		let Some(LogicalOp::Let(matching)) = sequence.stmts.first() else {
			panic!("expected the matching rows first");
		};
		let matching = format!("{:?}", matching.value);
		assert_eq!(matching.matches("Table(TableName(\"t\"))").count(), 1, "{matching}");
	}

	#[test]
	fn a_default_in_the_assignments_is_refused() {
		let update = update("UPDATE t SET name = DEFAULT FROM s WHERE s.id = t.id");
		let error = lower_pgsql_update_from(&update, &EmptyCatalog).unwrap_err();
		assert!(matches!(error, PlanError::UnsupportedExpression(_)), "{error:?}");
	}

	#[test]
	fn a_returned_wildcard_is_refused() {
		let update = update("UPDATE users SET name = c.name FROM cities c RETURNING *");
		let error = lower_pgsql_update_from(&update, &EmptyCatalog).unwrap_err();
		assert!(matches!(error, PlanError::UnsupportedExpression(_)), "{error:?}");
		let Statement::Delete(delete) =
			surrealdb_pgsql::parse_statement("DELETE FROM users USING cities c RETURNING *")
				.unwrap()
		else {
			panic!("expected a DELETE");
		};
		let error = lower_pgsql_delete_using(&delete, &EmptyCatalog).unwrap_err();
		assert!(matches!(error, PlanError::UnsupportedExpression(_)), "{error:?}");
	}

	/// The value the variable `name` is bound to in `plan`, printed.
	fn bound(plan: &LogicalOp, name: &str) -> String {
		let LogicalOp::Sequence(sequence) = plan else {
			panic!("expected a sequence: {plan:?}");
		};
		sequence
			.stmts
			.iter()
			.find_map(|statement| {
				let LogicalOp::Let(binding) = statement else {
					return None;
				};
				(binding.name.as_str() == name).then(|| format!("{:?}", binding.value))
			})
			.unwrap_or_else(|| panic!("no variable {name}: {plan:?}"))
	}

	fn names_of(plan: &LogicalOp) -> Vec<String> {
		let LogicalOp::Sequence(sequence) = plan else {
			panic!("expected a sequence: {plan:?}");
		};
		sequence
			.stmts
			.iter()
			.map(|statement| {
				if let LogicalOp::Let(binding) = statement {
					String::from(binding.name.as_str())
				} else {
					assert!(matches!(statement, LogicalOp::Return(_)), "{statement:?}");
					"return".to_string()
				}
			})
			.collect()
	}

	/// The plan of `sql`, an `UPDATE ... FROM`, over tables that list no columns.
	fn open_plan(sql: &str) -> LogicalOp {
		lower_pgsql_update_from(&update(sql), &EmptyCatalog).unwrap()
	}

	#[test]
	fn an_update_from_is_a_plan_that_matches_writes_and_then_evaluates_its_items() {
		let plan = open_plan(
			"UPDATE users u SET city_id = c.id FROM cities c \
			 WHERE c.name = 'Seattle' AND u.name = 'John' RETURNING u.name, c.name",
		);
		assert_eq!(
			names_of(&plan),
			[MATCHED, FIRST, ONCE, DONE, CARRY, ANSWERED, "return"].map(String::from)
		);
		let LogicalOp::Sequence(sequence) = &plan else {
			panic!("expected a sequence");
		};
		let [
			LogicalOp::Let(matching),
			_,
			_,
			LogicalOp::Let(done),
			_,
			LogicalOp::Let(answered),
			LogicalOp::Return(_),
		] = sequence.stmts.as_slice()
		else {
			panic!("unexpected statements: {:?}", sequence.stmts);
		};
		assert!(
			matches!(*matching.value, LogicalOp::Project(_)),
			"the matching rows are those of a select: {:?}",
			matching.value
		);
		assert!(
			matches!(*done.value, LogicalOp::Write(_)),
			"the rows written are those one write returns: {:?}",
			done.value
		);
		assert!(
			matches!(*answered.value, LogicalOp::Project(_)),
			"the items are the projection of a select: {:?}",
			answered.value
		);
		// The items are evaluated over the rows the write returned, which a variable holds.
		let answered = format!("{:?}", answered.value);
		assert!(answered.contains(CARRY), "{answered}");
		assert!(!answered.contains("Table("), "the items read no table: {answered}");
	}

	#[test]
	fn a_statement_with_no_returning_list_counts_the_rows_it_wrote() {
		let plan =
			open_plan("UPDATE users SET city_id = c.id FROM cities c WHERE c.id = users.city_id");
		assert_eq!(names_of(&plan), [MATCHED, FIRST, ONCE, DONE, "return"].map(String::from));
	}

	#[test]
	fn a_delete_using_is_a_plan_that_matches_writes_and_then_evaluates_its_items() {
		let LogicalOp::Sequence(sequence) = lower_pgsql_delete_using(
			&delete(
				"DELETE FROM users u USING cities c WHERE u.city_id = c.id RETURNING u.id, c.name",
			),
			&EmptyCatalog,
		)
		.unwrap() else {
			panic!("expected a sequence");
		};
		let [
			LogicalOp::Let(matching),
			LogicalOp::Let(_),
			LogicalOp::Let(_),
			LogicalOp::Let(done),
			LogicalOp::Let(carry),
			LogicalOp::Let(answered),
			LogicalOp::Return(_),
		] = sequence.stmts.as_slice()
		else {
			panic!("unexpected statements: {:?}", sequence.stmts);
		};
		assert_eq!((matching.name.as_str(), carry.name.as_str()), (MATCHED, CARRY));
		assert_eq!((done.name.as_str(), answered.name.as_str()), (DONE, ANSWERED));
		assert!(matches!(*done.value, LogicalOp::Write(_)), "{:?}", done.value);
		assert!(matches!(*answered.value, LogicalOp::Project(_)), "{:?}", answered.value);
	}

	#[test]
	fn the_select_that_picks_the_rows_evaluates_no_returning_item() {
		let plan = open_plan(
			"UPDATE t SET n = s.n FROM s WHERE s.id = t.id \
			 RETURNING t.n / (t.id - 2) AS quotient, random() AS dice, s.label || '!' AS shout",
		);
		let matching = bound(&plan, MATCHED);
		let answered = bound(&plan, ANSWERED);
		// The names the items are returned under are those of the select that evaluates them.
		for alias in ["quotient", "dice", "shout"] {
			assert!(!matching.contains(alias), "{alias} is in the matching select: {matching}");
			assert!(answered.contains(alias), "{alias} is not in the answer: {answered}");
		}
		// `random()` is called where the items are evaluated and nowhere else.
		assert_eq!(matching.matches("rand::float").count(), 0, "{matching}");
		assert_eq!(answered.matches("rand::float").count(), 1, "{answered}");
		// The select holds the column of the other relation the items read.
		assert!(matching.contains(&format!("{SOURCE}0")), "{matching}");
		let write = format!("{plan:?}");
		assert_eq!(write.matches("rand::float").count(), 1, "{write}");
	}

	#[test]
	fn the_select_that_picks_the_rows_of_a_delete_evaluates_no_returning_item() {
		let plan = lower_pgsql_delete_using(
			&delete("DELETE FROM t USING s WHERE s.id = t.id RETURNING random() AS dice, s.x"),
			&EmptyCatalog,
		)
		.unwrap();
		assert_eq!(bound(&plan, MATCHED).matches("rand::float").count(), 0);
		assert_eq!(bound(&plan, ANSWERED).matches("rand::float").count(), 1);
	}

	#[test]
	fn the_items_are_evaluated_over_a_row_of_the_join_they_are_planned_over() {
		// The target is the first relation: the row written, with each other relation that an item
		// reads under its alias.
		let carry = bound(
			&open_plan("UPDATE t SET n = s.n FROM s WHERE s.id = t.id RETURNING t.n, s.x"),
			CARRY,
		);
		assert!(carry.contains("object::extend"), "{carry}");
		assert!(carry.contains("_join0"), "{carry}");
		assert!(carry.contains(&format!("{SOURCE}0")), "{carry}");
		// No other relation is read: the row written is the row.
		let carry =
			bound(&open_plan("UPDATE t SET n = s.n FROM s WHERE s.id = t.id RETURNING t.n"), CARRY);
		assert!(!carry.contains("object::extend"), "{carry}");
		assert!(!carry.contains("_join"), "{carry}");
		// A join expression comes before the target in the `FROM` list the select reads, so the
		// first relation is a source, whose columns are fields of the row, and the target is under
		// the alias of the last join.
		let carry = bound(
			&open_plan(
				"UPDATE t SET n = 1 FROM a JOIN b ON b.id = a.id WHERE a.id = t.id \
				 RETURNING a.x + t.n, b.y",
			),
			CARRY,
		);
		assert!(!carry.contains("object::extend"), "{carry}");
		assert!(carry.contains("_join0") && carry.contains("_join1"), "{carry}");
		assert!(
			carry.contains(&format!("{SOURCE}0")) && carry.contains(&format!("{SOURCE}1")),
			"{carry}"
		);
	}

	#[test]
	fn a_column_of_another_relation_is_carried_once_as_the_table_stores_it() {
		let matching = |returning: &str| {
			bound(
				&open_plan(&format!(
					"UPDATE t SET n = 1 FROM s WHERE s.id = t.id RETURNING {returning}"
				)),
				MATCHED,
			)
		};
		let matching_two = matching("s.x + t.n, s.x * 2");
		assert!(matching_two.contains(&format!("{SOURCE}0")), "{matching_two}");
		assert!(!matching_two.contains(&format!("{SOURCE}1")), "{matching_two}");
		// The key of `s` is carried as the record id the table stores, not extracted from it, so
		// that the items read it as they read the table's own: the select extracts one key, the
		// target's.
		assert_eq!(
			matching("s.id").matches("record::id").count(),
			matching("t.n").matches("record::id").count()
		);
	}

	#[test]
	fn an_item_whose_columns_the_plan_cannot_see_is_refused() {
		for returning in [
			"(SELECT max(x) FROM s) AS top",
			"EXISTS (SELECT 1 FROM s WHERE s.id = t.id) AS found",
			"t.n IN (SELECT n FROM s) AS member",
			"max(s.x) AS most",
			"row_number() OVER () AS position",
		] {
			let error = lower_pgsql_update_from(
				&update(&format!(
					"UPDATE t SET n = 1 FROM s WHERE s.id = t.id RETURNING {returning}"
				)),
				&EmptyCatalog,
			)
			.unwrap_err();
			assert!(matches!(error, PlanError::UnsupportedExpression(_)), "{returning}: {error:?}");
		}
	}

	#[test]
	fn an_item_that_reads_an_assigned_column_is_planned_as_any_other() {
		// Its columns are those of the row the write returned, whatever the statement assigns, and
		// no form the select plans is refused for it.
		assert!(
			planned(
				"UPDATE t SET name = s.label FROM s WHERE s.id = t.id RETURNING t.name || '!' AS shout"
			)
			.is_ok()
		);
		assert!(
			planned(
				"UPDATE t SET name = s.label FROM s WHERE s.id = t.id RETURNING t.name LIKE 'g%' AS g"
			)
			.is_ok()
		);
		assert!(
			planned(
				"UPDATE t SET name = s.label FROM s WHERE s.id = t.id \
				 RETURNING t.name IS DISTINCT FROM s.label AS changed"
			)
			.is_ok()
		);
	}

	#[test]
	fn an_assigned_value_that_an_item_reads_is_evaluated_once() {
		// `random()` lowers to one call; a plan that holds two evaluates it twice for a row.
		let calls = |sql: &str| format!("{:?}", open_plan(sql)).matches("rand::float").count();
		assert_eq!(
			calls("UPDATE t SET v = random() FROM s WHERE s.id = t.id RETURNING v, v + 1 AS w"),
			1
		);
		assert_eq!(calls("UPDATE t SET v = random() FROM s WHERE s.id = t.id RETURNING s.id"), 1);
		assert_eq!(calls("UPDATE t SET v = random() FROM s WHERE s.id = t.id"), 1);
	}
}
