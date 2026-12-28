//! The `ORDER BY`, `LIMIT` and `OFFSET` after a parenthesised query are clauses of that query, as
//! PostgreSQL reads them, so a statement that has them there is planned as the one that has them
//! all inside.

use surrealdb_expr::expr::logical::LogicalOp;

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;
use crate::{bind_and_lower_pgsql, binder};

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t1", &["a"]);
	catalog.define_table(None, "t2", &["b"]);
	catalog
}

fn parse(sql: &str) -> surrealdb_pgsql::ast::stmt::SelectStmt {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	(**select).clone()
}

fn lower(sql: &str) -> Result<LogicalOp, PlanError> {
	bind_and_lower_pgsql(&parse(sql), &catalog(), &DialectPolicy::postgres())
}

fn bind(sql: &str) -> BoundSelect {
	binder::pgsql::bind_select(&parse(sql), &catalog(), &DialectPolicy::postgres(), None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

#[test]
fn clauses_after_a_parenthesised_query_plan_as_clauses_of_the_query() {
	for (parenthesised, inside) in [
		(
			"(SELECT a FROM t1 UNION ALL SELECT b FROM t2 LIMIT 3) OFFSET 1",
			"SELECT a FROM t1 UNION ALL SELECT b FROM t2 OFFSET 1 LIMIT 3",
		),
		(
			"(SELECT a FROM t1 UNION SELECT b FROM t2 LIMIT 3) ORDER BY a",
			"SELECT a FROM t1 UNION SELECT b FROM t2 ORDER BY a LIMIT 3",
		),
		(
			"(SELECT a FROM t1 INTERSECT SELECT b FROM t2 ORDER BY a) LIMIT 2 OFFSET 1",
			"SELECT a FROM t1 INTERSECT SELECT b FROM t2 ORDER BY a LIMIT 2 OFFSET 1",
		),
		(
			"((SELECT a FROM t1 UNION ALL SELECT b FROM t2 LIMIT 4) OFFSET 1) ORDER BY a DESC",
			"SELECT a FROM t1 UNION ALL SELECT b FROM t2 ORDER BY a DESC OFFSET 1 LIMIT 4",
		),
		("(SELECT a FROM t1 LIMIT 4) ORDER BY a", "SELECT a FROM t1 ORDER BY a LIMIT 4"),
		(
			"(SELECT a FROM t1 ORDER BY a DESC) LIMIT 2 OFFSET 1",
			"SELECT a FROM t1 ORDER BY a DESC LIMIT 2 OFFSET 1",
		),
		(
			"((SELECT a FROM t1 LIMIT 1) UNION ALL (SELECT b FROM t2 LIMIT 1) ORDER BY a) LIMIT 1",
			"(SELECT a FROM t1 LIMIT 1) UNION ALL (SELECT b FROM t2 LIMIT 1) ORDER BY a LIMIT 1",
		),
	] {
		let planned = lower(parenthesised).unwrap_or_else(|e| panic!("{parenthesised}: {e:?}"));
		let expected = lower(inside).unwrap_or_else(|e| panic!("{inside}: {e:?}"));
		assert_eq!(planned, expected, "{parenthesised} as {inside}");
	}
}

#[test]
fn an_offset_after_a_limit_skips_rows_before_it_takes_them() {
	let LogicalOp::Limit(limit) =
		lower("(SELECT a FROM t1 UNION SELECT b FROM t2 LIMIT 1) OFFSET 1").expect("lower")
	else {
		panic!("expected a Limit");
	};
	assert!(limit.start.is_some() && limit.limit.is_some(), "{limit:?}");
	// The limit is applied once, over the rows the union answers: nothing limits them first.
	assert!(!matches!(*limit.input, LogicalOp::Limit(_)), "{:?}", limit.input);
}

#[test]
fn the_binder_gives_the_select_the_clauses_of_both_places() {
	let bound = bind("(SELECT a FROM t1 UNION SELECT b FROM t2 LIMIT 1) ORDER BY a OFFSET 1");
	assert!(bound.group.is_none());
	assert!(bound.set_op.is_some());
	assert_eq!(bound.order_by.len(), 1);
	assert!(bound.limit.is_some() && bound.offset.is_some());

	let bound = bind("(SELECT a FROM t1 ORDER BY a LIMIT 1) OFFSET 1");
	assert!(bound.group.is_none());
	assert_eq!(bound.order_by.len(), 1);
	assert!(bound.limit.is_some() && bound.offset.is_some());
}
