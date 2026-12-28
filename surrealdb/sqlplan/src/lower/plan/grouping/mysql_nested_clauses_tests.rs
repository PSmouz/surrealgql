//! The `ORDER BY` and `LIMIT` after a parenthesised set operation that has some of its own, as
//! MySQL documents nested parenthesised queries: both levels apply, the inner one first, so the
//! outer clauses order and limit the rows the inner query answers. A clause that only adds to
//! the ones inside is one level, as before.
//!
//! These plans follow the MySQL 8.4 manual; they were not compared with a MySQL server.
//!
//! A plan is read as a tree of `union`, `distinct`, `sort` and `limit` around the projections of
//! the queries, each named by the first integer it selects, so `SELECT 1` is `project[1]`.

use surrealdb_expr::expr::logical::LogicalOp;

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundExpr, BoundSelect};
use crate::{bind_and_lower_mysql, binder};

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t1", &["a"]);
	catalog.define_table(None, "t2", &["b"]);
	catalog
}

fn parse(sql: &str) -> surrealdb_mysql::ast::stmt::SelectStmt {
	let stmts = surrealdb_mysql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	(**select).clone()
}

fn lower(sql: &str) -> Result<LogicalOp, PlanError> {
	bind_and_lower_mysql(&parse(sql), &catalog(), &DialectPolicy::mysql())
}

fn bind(sql: &str) -> Result<BoundSelect, PlanError> {
	binder::mysql::bind_select(&parse(sql), &catalog(), &DialectPolicy::mysql(), None)
}

fn first_integer(fields: &impl std::fmt::Debug) -> String {
	let text = format!("{fields:?}");
	let Some(start) = text.find("Integer(") else {
		return "?".to_owned();
	};
	text[start + "Integer(".len()..].chars().take_while(char::is_ascii_digit).collect()
}

fn wrap(name: &str, inner: &str) -> String {
	if inner.is_empty() {
		name.to_owned()
	} else {
		format!("{name}({inner})")
	}
}

fn shape(op: &LogicalOp) -> String {
	if let LogicalOp::UnionAll(union) = op {
		let inputs: Vec<String> = union.inputs.iter().map(shape).collect();
		format!("union({})", inputs.join(", "))
	} else if let LogicalOp::Distinct(distinct) = op {
		wrap("distinct", &shape(&distinct.input))
	} else if let LogicalOp::Sort(sort) = op {
		wrap("sort", &shape(&sort.input))
	} else if let LogicalOp::Limit(limit) = op {
		wrap("limit", &shape(&limit.input))
	} else if let LogicalOp::Project(project) = op {
		wrap(&format!("project[{}]", first_integer(&project.fields)), &shape(&project.input))
	} else if let LogicalOp::Values(_) = op {
		String::new()
	} else {
		"?".to_owned()
	}
}

fn check(sql: &str, expected: &str) {
	let op = lower(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
	assert_eq!(shape(&op), expected, "{sql}");
}

#[test]
fn an_outer_limit_after_an_inner_one_limits_the_rows_the_inner_one_answers() {
	check(
		"(SELECT 1 AS n UNION SELECT 2 LIMIT 2) LIMIT 3",
		"limit(limit(distinct(union(project[1], project[2]))))",
	);
	check(
		"(SELECT 1 AS n UNION SELECT 2 ORDER BY 1 LIMIT 2) LIMIT 1, 5",
		"limit(limit(sort(distinct(union(project[1], project[2])))))",
	);
}

#[test]
fn an_outer_order_by_after_an_inner_limit_orders_the_rows_the_inner_one_answers() {
	check(
		"(SELECT 1 AS n UNION SELECT 2 LIMIT 2) ORDER BY 1",
		"sort(limit(distinct(union(project[1], project[2]))))",
	);
	check(
		"(SELECT 1 AS n UNION SELECT 2 ORDER BY 1 LIMIT 2) ORDER BY 1 DESC LIMIT 1",
		"limit(sort(limit(sort(distinct(union(project[1], project[2]))))))",
	);
}

#[test]
fn an_outer_order_by_after_an_inner_one_orders_the_rows_the_inner_one_answers() {
	check(
		"(SELECT 1 AS n UNION SELECT 2 ORDER BY 1) ORDER BY 1 DESC",
		"sort(sort(distinct(union(project[1], project[2]))))",
	);
}

#[test]
fn clauses_that_only_add_to_the_inner_ones_are_one_level() {
	check(
		"(SELECT 1 AS n UNION SELECT 2 ORDER BY 1) LIMIT 1",
		"limit(sort(distinct(union(project[1], project[2]))))",
	);
	check(
		"(SELECT 1 AS n UNION SELECT 2) ORDER BY 1 LIMIT 1",
		"limit(sort(distinct(union(project[1], project[2]))))",
	);
	check(
		"(SELECT 1 AS n UNION SELECT 2 LIMIT 1) ORDER BY 1",
		"sort(limit(distinct(union(project[1], project[2]))))",
	);
}

#[test]
fn levels_nested_further_apply_from_the_inside_out() {
	check(
		"((SELECT 1 AS n UNION SELECT 2 LIMIT 2) LIMIT 3) ORDER BY 1 DESC",
		"sort(limit(limit(distinct(union(project[1], project[2])))))",
	);
	check(
		"(((SELECT 1 AS n UNION SELECT 2 LIMIT 2) LIMIT 3) ORDER BY 1 DESC) LIMIT 1",
		"limit(sort(limit(limit(distinct(union(project[1], project[2]))))))",
	);
}

#[test]
fn the_outer_clauses_read_the_columns_the_inner_query_answers() {
	let bound =
		bind("(SELECT a AS n FROM t1 UNION SELECT b FROM t2 LIMIT 2) ORDER BY n DESC LIMIT 1")
			.expect("bind");
	let group = bound.group.as_ref().expect("the inner query is a group");
	assert!(group.set_op.is_some() && group.limit.is_some());
	assert_eq!(bound.targets, group.targets);
	assert!(bound.limit.is_some());
	let BoundExpr::Column(order) = &bound.order_by[0].expr else {
		panic!("expected a column, got {:?}", bound.order_by[0].expr);
	};
	assert_eq!((order.relation_name.as_str(), order.column.as_str()), ("", "n"));

	for sql in [
		"(SELECT a AS n FROM t1 UNION SELECT b FROM t2 LIMIT 2) ORDER BY a",
		"(SELECT a AS n FROM t1 UNION SELECT b FROM t2 LIMIT 2) ORDER BY 2",
	] {
		assert!(bind(sql).is_err(), "{sql}");
	}
}

#[test]
fn a_level_with_clauses_of_its_own_is_one_operand_of_a_chain() {
	check(
		"SELECT 0 AS n UNION ALL ((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3)",
		"union(project[0], limit(limit(distinct(union(project[1], project[2])))))",
	);
	check(
		"((SELECT 1 AS n UNION SELECT 2 LIMIT 2) ORDER BY 1 DESC) UNION ALL SELECT 0 ORDER BY 1",
		"sort(union(sort(limit(distinct(union(project[1], project[2])))), project[0]))",
	);
}
