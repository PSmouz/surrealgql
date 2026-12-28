//! `TRUNCATE`: remove every row of a table and, where the dialect does so, start the numbering of
//! its generated columns over.
//!
//! MySQL restarts the `AUTO_INCREMENT` counter on every `TRUNCATE`. PostgreSQL keeps the sequences
//! of a `SERIAL` or identity column running unless the statement says `RESTART IDENTITY`.

use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::statements::define::{DefineKind, DefineStatement};
use surrealdb_expr::expr::statements::{ForeachStatement, IfelseStatement, InfoStatement};
use surrealdb_expr::expr::{Block, Expr, Idiom, Literal, Param, Part};
use surrealdb_mysql::ast::stmt::TruncateStmt as MyTruncateStmt;
use surrealdb_pgsql::ast::stmt::TruncateStmt as PgTruncateStmt;
use surrealdb_strand::{Strand, TableName};

use super::ddl::define_sequence;
use crate::catalog::{BinderCatalog, EmptyCatalog};
use crate::error::PlanError;
use crate::namespace::{resolve_mysql_table_name, resolve_pgsql_table_name};

/// Lower a MySQL `TRUNCATE` into the one expression that answers it: the removal of every row
/// ([`write::lower_mysql_truncate`](super::write::lower_mysql_truncate)), then the restart of the
/// numbering of every generated column of the table, as one block, so that a failure of either
/// leaves the rows and every counter as they were. The answer is the empty array of a statement
/// that removes rows and returns none.
pub fn lower_mysql_truncate(truncate: &MyTruncateStmt) -> Result<Expr, PlanError> {
	lower_mysql_truncate_with(truncate, &EmptyCatalog)
}

/// Lower a MySQL `TRUNCATE` against `catalog`; see [`lower_mysql_truncate`].
pub fn lower_mysql_truncate_with(
	truncate: &MyTruncateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	let delete = super::write::lower_mysql_truncate_with(truncate, catalog)?;
	let (_, table) = resolve_mysql_table_name(&truncate.table.parts, Some(catalog))?;
	Ok(restarting(delete, &table))
}

/// Lower a PostgreSQL `TRUNCATE` into the one expression that answers it: the removal of every
/// row ([`write::lower_pgsql_truncate`](super::write::lower_pgsql_truncate)) and, for `RESTART
/// IDENTITY`, the restart of the numbering of every generated column of each table, as one block as
/// for MySQL. `CONTINUE IDENTITY`, the default, leaves the numbering alone, and the expression is
/// the removal of the rows.
pub fn lower_pgsql_truncate(truncate: &PgTruncateStmt) -> Result<Expr, PlanError> {
	lower_pgsql_truncate_with(truncate, &EmptyCatalog)
}

/// Lower a PostgreSQL `TRUNCATE` against `catalog`; see [`lower_pgsql_truncate`].
pub fn lower_pgsql_truncate_with(
	truncate: &PgTruncateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	if truncate.cascade {
		let mut initial = Vec::with_capacity(truncate.tables.len());
		for table in &truncate.tables {
			let (_, table_name) = resolve_pgsql_table_name(&table.parts, Some(catalog))?;
			if !initial.contains(&table_name) {
				initial.push(table_name);
			}
		}
		let listed = catalog.constraint_tables();
		let ordered = cascade_truncate_order(&initial, &listed);
		if ordered.len() > 1 {
			let mut exprs = Vec::new();
			for tbl in &ordered {
				exprs.push(Expr::Delete(Box::new(
					surrealdb_expr::expr::statements::DeleteStatement {
						what: vec![Expr::Table(TableName::from(tbl.as_str()))],
						cond: None,
						output: None,
						..Default::default()
					},
				)));
			}
			if truncate.restart_identity {
				for tbl in &ordered {
					exprs.push(restart_generated_keys(tbl));
				}
			}
			exprs.push(Expr::Literal(Literal::Array(Vec::new())));
			return Ok(Expr::Block(Box::new(Block(exprs))));
		}
	}
	let delete = super::write::lower_pgsql_truncate_with(truncate, catalog)?;
	if !truncate.restart_identity {
		return Ok(delete);
	}
	let mut exprs = vec![delete];
	for table in &truncate.tables {
		let (_, table) = resolve_pgsql_table_name(&table.parts, Some(catalog))?;
		exprs.push(restart_generated_keys(&table));
	}
	exprs.push(Expr::Literal(Literal::Array(Vec::new())));
	Ok(Expr::Block(Box::new(Block(exprs))))
}

/// Compute the transitive foreign-key dependent closure of `initial` tables in `listed`, ordered
/// with referencing child tables before the parent tables they reference so `REFERENCE ON DELETE
/// REJECT` links are cleared before parent rows are removed.
fn cascade_truncate_order(
	initial: &[String],
	listed: &[crate::catalog::TableSchema],
) -> Vec<String> {
	use std::collections::{BTreeMap, BTreeSet, VecDeque};

	let mut closure: BTreeSet<String> = initial.iter().cloned().collect();
	let mut queue: VecDeque<String> = initial.iter().cloned().collect();
	while let Some(target) = queue.pop_front() {
		for tbl in listed {
			if !closure.contains(&tbl.name)
				&& tbl.foreign_keys.iter().any(|fk| fk.target_table == target)
			{
				closure.insert(tbl.name.clone());
				queue.push_back(tbl.name.clone());
			}
		}
	}

	// Edge child -> parent means child must be deleted before parent.
	// in_degree[parent] = number of distinct other tables in `closure` that reference `parent`.
	let mut in_degree: BTreeMap<String, usize> =
		closure.iter().map(|name| (name.clone(), 0usize)).collect();
	let mut parents_of: BTreeMap<String, Vec<String>> = BTreeMap::new();
	for tbl in listed {
		if !closure.contains(&tbl.name) {
			continue;
		}
		let mut seen_targets = BTreeSet::new();
		for fk in &tbl.foreign_keys {
			if fk.target_table != tbl.name
				&& closure.contains(&fk.target_table)
				&& seen_targets.insert(fk.target_table.clone())
			{
				parents_of.entry(tbl.name.clone()).or_default().push(fk.target_table.clone());
				*in_degree.entry(fk.target_table.clone()).or_insert(0) += 1;
			}
		}
	}

	let mut ready: VecDeque<String> =
		in_degree.iter().filter(|&(_, &deg)| deg == 0).map(|(name, _)| name.clone()).collect();
	let mut ordered = Vec::with_capacity(closure.len());
	while let Some(name) = ready.pop_front() {
		ordered.push(name.clone());
		if let Some(parents) = parents_of.get(&name) {
			for parent in parents {
				if let Some(deg) = in_degree.get_mut(parent) {
					*deg = deg.saturating_sub(1);
					if *deg == 0 {
						ready.push_back(parent.clone());
					}
				}
			}
		}
	}
	// Any tables left in a mutual FK cycle follow in deterministic order.
	for name in closure {
		if !ordered.contains(&name) {
			ordered.push(name);
		}
	}
	ordered
}

/// The block that removes the rows, restarts the numbering, and answers the empty array.
fn restarting(delete: Expr, table: &str) -> Expr {
	Expr::Block(Box::new(Block(vec![
		delete,
		restart_generated_keys(table),
		Expr::Literal(Literal::Array(Vec::new())),
	])))
}

/// The expression that starts the numbering of every generated column of `table` over: for each
/// field of the table whose `DEFAULT` draws a sequence value (`sequence::nextval`) and for which a
/// sequence named by [`sequence_name`](super::ddl::sequence_name) exists, that sequence is defined
/// again (`OVERWRITE`), so its next value is 1. It keeps the `INCREMENT` it has, which `INFO FOR
/// DB STRUCTURE` reports for a sequence that steps by more than 1.
///
/// ```text
/// FOR $column IN (INFO FOR TABLE t STRUCTURE).fields {
///     IF $column.default CONTAINS '::nextval('
///         AND (INFO FOR DB).sequences['t.' + $column.name] != NONE {
///         DEFINE SEQUENCE OVERWRITE ('t.' + $column.name) BATCH 1000 START 1
///             INCREMENT (INFO FOR DB STRUCTURE).sequences[WHERE name = 't.' + $column.name][0]
///                 .increment ?? 1
///     }
/// }
/// ```
///
/// The statement does not name the columns, so they are read when the expression runs, from the
/// field definitions the transaction sees: the answer is that of the table as it is at that moment,
/// including a table created earlier in the same request or transaction. A table with no generated
/// column costs one read of its definition. A field's name is the one `INFO` reports, which is what
/// [`sequence_name`](super::ddl::sequence_name) spells.
///
/// The expression must run after the expression that removes the table's rows, in the same
/// block ([`restarting`]), which is all or nothing: a statement that fails to remove the rows, or
/// to restart a sequence, then leaves both the rows and every counter as they were, and a counter
/// is never restarted while rows numbered from it remain. Redefining a sequence needs the right to
/// define one, so a session that may delete rows but not define a sequence is refused the whole
/// statement.
fn restart_generated_keys(table: &str) -> Expr {
	let column = |field: &str| {
		Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Param(Param::from("column".to_string()))),
			Part::Field(Strand::from(field)),
		]))
	};
	// `(INFO ...).field`, or `(INFO ...).field[key]` when a key is given.
	let info = |statement: InfoStatement, field: &str, key: Option<Expr>| {
		let mut parts =
			vec![Part::Start(Expr::Info(Box::new(statement))), Part::Field(Strand::from(field))];
		parts.extend(key.map(Part::Value));
		Expr::Idiom(Idiom(parts))
	};
	let name = Expr::Binary {
		left: Box::new(Expr::Literal(Literal::String(Strand::from(format!("{table}.").as_str())))),
		op: BinaryOperator::Add,
		right: Box::new(column("name")),
	};
	let fields =
		info(InfoStatement::Tb(Expr::Table(TableName::from(table)), true, None), "fields", None);
	let sequence = info(InfoStatement::Db(false, None), "sequences", Some(name.clone()));

	let draws_a_sequence = Expr::Binary {
		left: Box::new(column("default")),
		op: BinaryOperator::Contain,
		right: Box::new(Expr::Literal(Literal::String(Strand::from("::nextval(")))),
	};
	let sequence_exists = Expr::Binary {
		left: Box::new(sequence),
		op: BinaryOperator::NotEqual,
		right: Box::new(Expr::Literal(Literal::None)),
	};
	// The step the sequence has, which a redefinition keeps.
	let increment = Expr::Binary {
		left: Box::new(Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Info(Box::new(InfoStatement::Db(true, None)))),
			Part::Field(Strand::from("sequences")),
			Part::Where(Expr::Binary {
				left: Box::new(Expr::Idiom(Idiom::field(Strand::from("name")))),
				op: BinaryOperator::Equal,
				right: Box::new(name.clone()),
			}),
			Part::First,
			Part::Field(Strand::from("increment")),
		]))),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(Expr::Literal(Literal::Integer(1))),
	};
	let mut restart = define_sequence(DefineKind::Overwrite, name);
	if let Expr::Define(define) = &mut restart
		&& let DefineStatement::Sequence(sequence) = define.as_mut()
	{
		sequence.increment = increment;
	}
	let restart = Expr::Block(Box::new(Block(vec![restart])));
	let when_generated = IfelseStatement {
		exprs: vec![(
			Expr::Binary {
				left: Box::new(draws_a_sequence),
				op: BinaryOperator::And,
				right: Box::new(sequence_exists),
			},
			restart,
		)],
		close: None,
	};
	Expr::Foreach(Box::new(ForeachStatement {
		param: Param::from("column".to_string()),
		range: fields,
		block: Block(vec![Expr::IfElse(Box::new(when_generated))]),
	}))
}
