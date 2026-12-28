//! A `SELECT` whose `WITH` clause holds data-modifying statements.
//!
//! The queries of such a clause run once each, in the order they are written, before the query
//! does, in the transaction the statement runs in:
//!
//! * A `SELECT` query binds the rows it yields to the variable
//!   [`cte_variable`](crate::binder::cte_write::cte_variable) names.
//! * An `INSERT`, `UPDATE` or `DELETE` binds the rows it wrote, as they are stored, to the variable
//!   [`wrote_variable`](crate::binder::cte_write::wrote_variable) names: the rows of an `INSERT` or
//!   an `UPDATE` as they are after it, and the rows of a `DELETE` as they were before it. Its
//!   `RETURNING` list is a projection over those rows, so the rows it yields are bound to its
//!   `cte_variable` as a query's are. A statement runs whether or not anything reads it.
//!
//! Every reference to a query of the clause, in the query or in a later query of the clause, reads
//! the rows from the variable, so a query is evaluated once however often it is read.
//!
//! PostgreSQL gives every part of the statement the snapshot of the tables taken before any of
//! them ran, and the parts here run one after the other, so a part that reads a table an earlier
//! data-modifying query wrote would see rows PostgreSQL does not show it. Such a statement is
//! refused. A part that reads the rows of an earlier query reads them from a variable and is not
//! affected.

use surrealdb_expr::expr::logical::{LogicalEval, LogicalExpr, LogicalOp};
use surrealdb_expr::expr::{Expr, Output};
use surrealdb_pgsql::ast::stmt::{SelectStmt, Statement};

use crate::binder::cte_write::{CTE_VARIABLE, cte_variable, is_data_modifying, wrote_variable};
use crate::binder::pgsql::{bind_select, bind_top_select};
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;
use crate::lower::plan::{lower_bound_derived, lower_bound_select};
use crate::lower::write::{WriteBinding, plan_pgsql_cte_write};
use crate::read_tables::{TableKey, select_tables};
use crate::semantics::fold_select;

/// A `SELECT` planned together with the statements its `WITH` clause holds.
///
/// A run executes `steps` in order, then runs `plan`, which reads the variables the steps bound.
#[derive(Debug, Clone)]
pub struct PlannedQuery {
	/// What runs before the query. Empty when the `WITH` clause holds no data-modifying
	/// statement: the query then reads the common table expressions itself.
	pub steps: Vec<QueryStep>,
	/// The query.
	pub plan: LogicalOp,
}

/// A step that runs before the query of a [`PlannedQuery`].
#[derive(Debug, Clone)]
pub enum QueryStep {
	/// Bind a variable to the value of a plan.
	Bind(Box<WriteBinding>),
	/// Run a data-modifying statement and bind the rows it wrote, as they are stored, to a
	/// variable.
	Write {
		/// The variable the rows are bound to, without its `$`.
		variable: String,
		/// The statement, which outputs the rows it wrote.
		statement: Expr,
	},
}

/// Plan `select`, a PostgreSQL `SELECT`, together with the data-modifying statements of its `WITH`
/// clause.
pub fn plan_pgsql_select(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedQuery, PlanError> {
	let policy = DialectPolicy::postgres();
	let Some(with) = select
		.with
		.as_ref()
		.filter(|with| with.ctes.iter().any(|cte| is_data_modifying(&cte.query)))
	else {
		return Ok(PlannedQuery {
			steps: Vec::new(),
			plan: crate::bind_and_lower_pgsql(select, catalog, &policy)?,
		});
	};
	let mut bound = bind_top_select(select, catalog, &policy)?;
	fold_select(&mut bound, &policy)?;
	let Some(bound_with) = &bound.with else {
		return Err(PlanError::Custom("the WITH clause of a SELECT was not bound".into()));
	};

	let mut steps = Vec::new();
	// The tables the data-modifying statements before the part being planned wrote.
	let mut written: Vec<TableKey> = Vec::new();
	for (index, (cte, bound_cte)) in with.ctes.iter().zip(&bound_with.ctes).enumerate() {
		let part = format!("the WITH query \"{}\"", cte.name);
		if matches!(cte.query.as_ref(), Statement::Select(_)) {
			unchanged(&reads_of(&bound_cte.query), &written, &part)?;
			steps.push(rows_of(index, &bound_cte.query, &policy)?);
			continue;
		}
		let planned = plan_pgsql_cte_write(&cte.query, with, index, catalog)?;
		let (target, reads_target) = target_of(&cte.query, catalog)?;
		let mut reads = planned.reads;
		if reads_target {
			reads.push(target.clone());
		}
		unchanged(&reads, &written, &part)?;
		// The queries a statement reads were bound where they stand in the clause.
		steps.extend(
			planned
				.bindings
				.into_iter()
				.filter(|binding| !binding.name.starts_with(CTE_VARIABLE))
				.map(|binding| QueryStep::Bind(Box::new(binding))),
		);
		let returns_rows = !bound_cte.query.targets.is_empty();
		steps.push(QueryStep::Write {
			variable: wrote_variable(index),
			statement: rows_written(planned.statement, returns_rows)?,
		});
		written.push(target);
		if returns_rows {
			// The `RETURNING` list is evaluated after the statement ran.
			unchanged(&reads_of(&bound_cte.query), &written, &part)?;
			steps.push(rows_of(index, &bound_cte.query, &policy)?);
		}
	}
	unchanged(&reads_of(&bound), &written, "the query")?;
	let plan = lower_bound_select(&bound, &policy)?;
	Ok(PlannedQuery {
		steps,
		plan,
	})
}

/// The tables `select` reads from storage.
fn reads_of(select: &BoundSelect) -> Vec<TableKey> {
	let mut reads = Vec::new();
	select_tables(select, &mut reads);
	reads
}

/// The step that binds the rows `query` yields to the variable of the query at `index`.
fn rows_of(
	index: usize,
	query: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<QueryStep, PlanError> {
	let rows = LogicalExpr::Subquery(Box::new(lower_bound_derived(query, policy)?));
	Ok(QueryStep::Bind(Box::new(WriteBinding {
		name: cte_variable(index),
		plan: LogicalOp::Eval(LogicalEval {
			expr: rows,
		}),
	})))
}

/// The table `statement`, an `INSERT`, `UPDATE` or `DELETE`, writes, and whether it reads the rows
/// the table holds: an `UPDATE` and a `DELETE` choose the rows they write among them, and an
/// `INSERT` with an `ON CONFLICT` clause looks for the row that conflicts.
fn target_of(
	statement: &Statement,
	catalog: &dyn BinderCatalog,
) -> Result<(TableKey, bool), PlanError> {
	let (relation, reads) = if let Statement::Insert(insert) = statement {
		(&insert.relation, insert.on_conflict.is_some())
	} else if let Statement::Update(update) = statement {
		(&update.relation, true)
	} else if let Statement::Delete(delete) = statement {
		(&delete.relation, true)
	} else {
		return Err(PlanError::UnsupportedStatement(
			"Only SELECT, INSERT, UPDATE and DELETE statements are supported inside CTE \
			 definitions"
				.into(),
		));
	};
	let table = crate::namespace::resolve_pgsql_table_name(&relation.parts, Some(catalog))?;
	Ok((table, reads))
}

/// Refuse `part`, which reads `reads`, when it reads a table of `written`.
fn unchanged(reads: &[TableKey], written: &[TableKey], part: &str) -> Result<(), PlanError> {
	for (_, table) in reads {
		if written.iter().any(|(_, written)| written == table) {
			return Err(PlanError::UnsupportedStatement(format!(
				"{part} reads the table \"{table}\" after a data-modifying WITH query wrote it, \
				 where PostgreSQL reads the table as it was before the statement"
			)));
		}
	}
	Ok(())
}

/// `statement` with the rows it wrote as its output, or no output when nothing reads them.
fn rows_written(mut statement: Expr, returns_rows: bool) -> Result<Expr, PlanError> {
	let output = |after: bool| {
		if !returns_rows {
			Output::None
		} else if after {
			Output::After
		} else {
			Output::Before
		}
	};
	if let Expr::Insert(insert) = &mut statement {
		insert.output = Some(output(true));
	} else if let Expr::Update(update) = &mut statement {
		update.output = Some(output(true));
	} else if let Expr::Delete(delete) = &mut statement {
		delete.output = Some(output(false));
	} else {
		return Err(PlanError::UnsupportedStatement(
			"a data-modifying statement in a WITH clause that is not one INSERT, UPDATE or DELETE"
				.into(),
		));
	}
	Ok(statement)
}

/// The tables the source query of an `INSERT ... SELECT` reads from storage, so that the part is
/// checked against the tables written before it.
pub(super) fn source_reads(
	query: &SelectStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<TableKey>, PlanError> {
	let bound = bind_select(query, catalog, &DialectPolicy::postgres(), None)?;
	Ok(reads_of(&bound))
}
