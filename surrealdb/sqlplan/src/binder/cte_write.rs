//! Binding of the data-modifying statements in the `WITH` clause of a `SELECT`.
//!
//! A statement whose `WITH` clause holds an `INSERT`, `UPDATE` or `DELETE` runs each query of the
//! clause once, in the order they are written, before the statement's own query. A `SELECT` query
//! binds the rows it yields to the variable [`cte_variable`] names; a data-modifying statement
//! binds the rows it wrote, as they are stored, to [`wrote_variable`], and its `RETURNING` list is
//! a `SELECT` over those rows, which yields the rows the query reads through
//! [`cte_variable`] as any other query of the clause does.

use surrealdb_pgsql::ast::expr::QualifiedName;
use surrealdb_pgsql::ast::stmt::{ResTarget, Statement, TableAlias, TableRef};
use surrealdb_pgsql::span::Span;

use super::pgsql::bind_select;
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundSelect, BoundTableSource};
use crate::scope::QueryScope;

/// How the queries of a `WITH` clause are bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CteMode {
	/// Each query is evaluated where a reference reads it, as a derived table is. A
	/// data-modifying statement is refused: it is allowed only where the statement it belongs to
	/// runs it before it reads what it wrote.
	Inline,
	/// The statement evaluates each query once, before it runs, and binds its rows to the
	/// variable [`cte_variable`] names, which a reference reads. A data-modifying statement is
	/// refused.
	Held,
	/// As [`CteMode::Held`], and a data-modifying statement is bound: the clause belongs to the
	/// `SELECT` at the top of a statement, or to a statement that runs the clause's queries in
	/// order before it runs.
	HeldWithWrites,
}

impl CteMode {
	/// Whether each query's rows are held by a variable.
	pub(crate) fn holds_rows(self) -> bool {
		!matches!(self, Self::Inline)
	}
}

/// The prefix of the variable that holds the rows the query at a position of a `WITH` clause
/// yields.
pub(crate) const CTE_VARIABLE: &str = "_sql_cte_";

/// The prefix of the variable that holds the rows the data-modifying statement at a position of a
/// `WITH` clause wrote, as they are stored: one row for each row it returned.
const WROTE_VARIABLE: &str = "_sql_wrote_";

/// The variable that holds the rows the query at position `index` of a `WITH` clause yields.
pub(crate) fn cte_variable(index: usize) -> String {
	format!("{CTE_VARIABLE}{index}")
}

/// The variable that holds the rows the data-modifying statement at position `index` of a `WITH`
/// clause wrote.
pub(crate) fn wrote_variable(index: usize) -> String {
	format!("{WROTE_VARIABLE}{index}")
}

/// Whether `statement` is an `INSERT`, `UPDATE` or `DELETE`.
pub fn is_data_modifying(statement: &Statement) -> bool {
	matches!(statement, Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_))
}

/// The refusal of a data-modifying statement in a `WITH` clause that is not the clause of the
/// `SELECT` at the top of a statement.
pub(crate) fn not_at_top_level() -> PlanError {
	PlanError::UnsupportedStatement(
		"WITH clause containing a data-modifying statement must be at the top level".into(),
	)
}

/// The refusal of a data-modifying statement in the `WITH` clause of a statement that does not run
/// the clause's queries in order before it runs.
pub(crate) fn not_run_before() -> PlanError {
	PlanError::UnsupportedStatement(
		"a data-modifying statement in a WITH clause is supported only in a SELECT that is run, \
		 not in this statement"
			.into(),
	)
}

/// The parts of an `INSERT`, `UPDATE` or `DELETE` that decide what the rows it wrote look like.
#[derive(Clone, Copy)]
pub(super) struct WriteTarget<'a> {
	relation: &'a QualifiedName,
	alias: Option<&'a str>,
	returning: &'a [ResTarget],
	span: Span,
}

/// The [`WriteTarget`] of `statement`, or `None` when it is not an `INSERT`, `UPDATE` or `DELETE`.
pub(super) fn write_target(statement: &Statement) -> Option<WriteTarget<'_>> {
	if let Statement::Insert(insert) = statement {
		return Some(WriteTarget {
			relation: &insert.relation,
			alias: insert.alias.as_deref(),
			returning: insert.returning.as_deref().unwrap_or_default(),
			span: insert.span,
		});
	}
	if let Statement::Update(update) = statement {
		return Some(WriteTarget {
			relation: &update.relation,
			alias: update.alias.as_deref(),
			returning: update.returning.as_deref().unwrap_or_default(),
			span: update.span,
		});
	}
	if let Statement::Delete(delete) = statement {
		return Some(WriteTarget {
			relation: &delete.relation,
			alias: delete.alias.as_deref(),
			returning: delete.returning.as_deref().unwrap_or_default(),
			span: delete.span,
		});
	}
	None
}

/// Bind the data-modifying statement `write`, at position `index` of a `WITH` clause, as the query
/// that reads its `RETURNING` list from the rows it wrote: the list over the table the statement
/// writes, which is where its columns and their types come from, with the rows read from the
/// variable [`wrote_variable`] names rather than from the table.
///
/// A statement with no `RETURNING` list yields no columns, and a reference to it is refused.
pub(super) fn bind_write_cte(
	write: WriteTarget<'_>,
	index: usize,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundSelect, PlanError> {
	let WriteTarget {
		relation,
		alias,
		returning,
		span,
	} = write;
	// The statement writes the table the name stands for, whatever the queries of the clause are
	// called: a bare name in a `FROM` clause reads a query of that name first.
	let relation = &crate::descriptor::pgsql::physical_name(relation, true);
	let mut reads = crate::lower::write::join::blank_select()?;
	reads.targets = returning.to_vec();
	reads.from = vec![TableRef::Table {
		name: relation.clone(),
		alias: alias.map(|alias| TableAlias {
			name: alias.to_owned(),
			columns: Vec::new(),
			span: relation.span,
		}),
		span: relation.span,
	}];
	reads.span = span;
	let mut bound = bind_select(&reads, catalog, policy, Some(std::sync::Arc::new(scope.clone())))?;
	if bound.targets.iter().any(|target| target.expr.contains_aggregate())
		|| bound.targets.iter().any(|target| target.expr.contains_window())
	{
		return Err(PlanError::UnsupportedExpression(
			"an aggregate or a window function in a RETURNING list".into(),
		));
	}
	let Some(BoundTableSource::Table {
		rows_from,
		..
	}) = &mut bound.from
	else {
		return Err(PlanError::Custom(
			"the rows a WITH query wrote were not bound to the table it writes".into(),
		));
	};
	*rows_from = Some(wrote_variable(index));
	// The columns of the rows of a write are named as its `RETURNING` list names them. A `*` is
	// expanded to as many targets as the table has columns, which are named as the table names
	// them.
	if bound.targets.len() == returning.len() {
		let mut names = std::collections::HashSet::new();
		for (target, item) in bound.targets.iter_mut().zip(returning) {
			if !target.is_wildcard && target.table_wildcard.is_none() {
				let name = target
					.alias
					.clone()
					.unwrap_or_else(|| crate::descriptor::pgsql::returning_name(item));
				if !names.insert(name.clone()) {
					return Err(PlanError::UnsupportedExpression(
						"duplicate RETURNING column names; use distinct aliases".into(),
					));
				}
				target.alias = Some(name);
			}
		}
	}
	Ok(bound)
}

/// The `WITH` clause of the queries of `with` at the positions before `index`: the queries that a
/// query at `index` can read.
pub(crate) fn queries_before(
	with: &surrealdb_pgsql::ast::stmt::WithClause,
	index: usize,
) -> surrealdb_pgsql::ast::stmt::WithClause {
	surrealdb_pgsql::ast::stmt::WithClause {
		recursive: with.recursive,
		ctes: with.ctes[..index].to_vec(),
		span: with.span,
	}
}
