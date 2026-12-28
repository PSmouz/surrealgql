//! The plan a set operation lowers to: the operations applied from left to right, a parenthesised
//! query answering its own rows, and the clauses that belong to one query or to the whole.
//!
//! A plan is read as a tree of `union`, `distinct`, `sort`, `limit` and `join` around the
//! projections of the queries, each named by the first integer it selects, so `SELECT 1` is
//! `project[1]`.

use surrealdb_expr::expr::logical::LogicalOp;

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundExpr, BoundSelect};
use crate::lower::plan::lower_bound_subquery;
use crate::{bind_and_lower_mysql, bind_and_lower_pgsql, binder};

#[derive(Clone, Copy, Debug)]
enum Dialect {
	Postgres,
	MySql,
}

const DIALECTS: [Dialect; 2] = [Dialect::Postgres, Dialect::MySql];

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t1", &["a"]);
	catalog.define_table(None, "t2", &["b"]);
	catalog
}

fn lower(dialect: Dialect, sql: &str) -> Result<LogicalOp, PlanError> {
	let catalog = catalog();
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_pgsql(select, &catalog, &DialectPolicy::postgres())
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_mysql(select, &catalog, &DialectPolicy::mysql())
		}
	}
}

fn bind(dialect: Dialect, sql: &str) -> Result<BoundSelect, PlanError> {
	let catalog = catalog();
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			binder::mysql::bind_select(select, &catalog, &DialectPolicy::mysql(), None)
		}
	}
}

/// `name`, applied to `inner` unless it is empty.
fn wrap(name: &str, inner: &str) -> String {
	if inner.is_empty() {
		name.to_owned()
	} else {
		format!("{name}({inner})")
	}
}

/// The first integer in the debug text of `fields`.
fn first_integer(fields: &impl std::fmt::Debug) -> String {
	let text = format!("{fields:?}");
	let Some(start) = text.find("Integer(") else {
		return "?".to_owned();
	};
	text[start + "Integer(".len()..].chars().take_while(char::is_ascii_digit).collect()
}

fn shape(op: &LogicalOp) -> String {
	if let LogicalOp::UnionAll(union) = op {
		let inputs: Vec<String> = union.inputs.iter().map(shape).collect();
		format!("union({})", inputs.join(", "))
	} else if let LogicalOp::Join(join) = op {
		format!("join({}, {})", shape(&join.inputs[0]), shape(&join.inputs[1]))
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
	for dialect in DIALECTS {
		let op = lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"));
		assert_eq!(shape(&op), expected, "{dialect:?}: {sql}");
	}
}

#[test]
fn a_chain_applies_its_operations_from_left_to_right() {
	check(
		"SELECT 1 AS n UNION ALL SELECT 2 UNION SELECT 3",
		"distinct(union(project[1], project[2], project[3]))",
	);
	check(
		"SELECT 1 AS n UNION SELECT 2 UNION ALL SELECT 3",
		"union(distinct(union(project[1], project[2])), project[3])",
	);
	check(
		"SELECT 1 AS n UNION ALL SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION ALL SELECT 5",
		"union(distinct(union(project[1], project[2], project[3], project[4])), project[5])",
	);
}

#[test]
fn a_chain_of_one_kind_is_one_union() {
	check(
		"SELECT 1 AS n UNION SELECT 2 UNION SELECT 3",
		"distinct(union(project[1], project[2], project[3]))",
	);
	check(
		"SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3",
		"union(project[1], project[2], project[3])",
	);
}

#[test]
fn a_parenthesised_set_operation_is_one_operand() {
	check(
		"SELECT 1 AS n UNION ALL (SELECT 2 UNION SELECT 3)",
		"union(project[1], distinct(union(project[2], project[3])))",
	);
	check(
		"(SELECT 1 AS n UNION SELECT 2) UNION ALL SELECT 3",
		"union(distinct(union(project[1], project[2])), project[3])",
	);
	check(
		"(SELECT 1 AS n UNION ALL SELECT 2) UNION SELECT 3",
		"distinct(union(project[1], project[2], project[3]))",
	);
	check(
		"SELECT 1 AS n UNION (SELECT 2 UNION ALL (SELECT 3 UNION SELECT 4))",
		"distinct(union(project[1], project[2], distinct(union(project[3], project[4]))))",
	);
	check(
		"SELECT 1 AS n UNION ALL (SELECT 2 UNION ALL (SELECT 3 UNION ALL (SELECT 4)))",
		"union(project[1], project[2], project[3], project[4])",
	);
}

#[test]
fn a_parenthesised_query_keeps_the_clauses_it_has() {
	check(
		"(SELECT 1 AS n ORDER BY n LIMIT 1) UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1)",
		"union(project[1](limit(sort)), project[2](limit(sort)))",
	);
	check("SELECT 1 AS n UNION ALL (SELECT 2 LIMIT 1)", "union(project[1], project[2](limit))");
	check(
		"SELECT 1 AS n UNION ALL (SELECT 2 UNION SELECT 3 ORDER BY 1 LIMIT 1) UNION ALL SELECT 4",
		"union(project[1], limit(sort(distinct(union(project[2], project[3])))), project[4])",
	);
}

#[test]
fn the_clauses_after_a_chain_order_and_limit_all_of_it() {
	check(
		"SELECT 1 AS n UNION ALL SELECT 2 ORDER BY n LIMIT 1",
		"limit(sort(union(project[1], project[2])))",
	);
	check(
		"(SELECT 1 AS n UNION SELECT 2 LIMIT 1) UNION ALL SELECT 3 ORDER BY n DESC LIMIT 2",
		"limit(sort(union(limit(distinct(union(project[1], project[2]))), project[3])))",
	);
	check(
		"(SELECT 1 AS n UNION ALL SELECT 2) UNION SELECT 3 ORDER BY 1 LIMIT 5 OFFSET 1",
		"limit(sort(distinct(union(project[1], project[2], project[3]))))",
	);
}

/// The number of joins in `op`, which an INTERSECT or an EXCEPT lowers to.
fn joins(op: &LogicalOp) -> usize {
	format!("{op:?}").matches("Join(").count()
}

/// The queries `op` unions, which it holds as the inputs of a union under at most a `distinct`.
fn union_inputs(op: LogicalOp) -> Vec<LogicalOp> {
	let union = if let LogicalOp::Distinct(distinct) = op {
		*distinct.input
	} else {
		op
	};
	let LogicalOp::UnionAll(union) = union else {
		panic!("expected a union, got {union:?}");
	};
	union.inputs
}

/// An INTERSECT binds tighter than the operation before it, so what it joins is one operand of
/// that operation; at the start of a chain it is applied first, from left to right.
#[test]
fn intersect_binds_tighter_than_union() {
	for dialect in DIALECTS {
		let sql = "SELECT 1 AS n UNION SELECT 2 INTERSECT SELECT 3";
		let inputs = union_inputs(lower(dialect, sql).expect("lower"));
		assert_eq!(inputs.len(), 2, "{dialect:?}");
		assert_eq!(joins(&inputs[0]), 0, "{dialect:?}");
		assert_eq!(joins(&inputs[1]), 1, "{dialect:?}");

		let sql = "SELECT 1 AS n INTERSECT SELECT 2 UNION SELECT 3";
		let inputs = union_inputs(lower(dialect, sql).expect("lower"));
		assert_eq!(inputs.len(), 2, "{dialect:?}");
		assert_eq!(joins(&inputs[0]), 1, "{dialect:?}");
		assert_eq!(joins(&inputs[1]), 0, "{dialect:?}");

		let sql = "SELECT 1 AS n UNION ALL SELECT 2 INTERSECT SELECT 3 INTERSECT SELECT 4";
		let inputs = union_inputs(lower(dialect, sql).expect("lower"));
		assert_eq!(inputs.len(), 2, "{dialect:?}");
		assert_eq!(joins(&inputs[0]), 0, "{dialect:?}");
		assert_eq!(joins(&inputs[1]), 2, "{dialect:?}");
	}
}

#[test]
fn the_clauses_after_a_group_read_the_columns_it_answers() {
	for dialect in DIALECTS {
		let sql = "(SELECT a AS n FROM t1 UNION SELECT b FROM t2 LIMIT 1) UNION ALL SELECT 3 \
		           ORDER BY n";
		let bound = bind(dialect, sql).expect("bind");
		let group = bound.group.as_ref().expect("a group");
		assert!(group.set_op.is_some() && group.limit.is_some(), "{dialect:?}");
		assert_eq!(bound.targets, group.targets, "{dialect:?}");
		let BoundExpr::Column(order) = &bound.order_by[0].expr else {
			panic!("{dialect:?}: expected a column, got {:?}", bound.order_by[0].expr);
		};
		assert_eq!((order.relation_name.as_str(), order.column.as_str()), ("", "n"), "{dialect:?}");

		let sql = "(SELECT 7 AS n UNION SELECT 8 LIMIT 1) UNION ALL SELECT 3 ORDER BY 1";
		let bound = bind(dialect, sql).expect("bind");
		let BoundExpr::Column(order) = &bound.order_by[0].expr else {
			panic!("{dialect:?}: expected a column, got {:?}", bound.order_by[0].expr);
		};
		assert_eq!(
			(order.relation_name.as_str(), order.column.as_str()),
			("", "n"),
			"{dialect:?}: a position names the column of the group"
		);
	}
}

#[test]
fn a_query_without_clauses_of_its_own_is_not_a_group() {
	for dialect in DIALECTS {
		let sql = "SELECT 1 AS n UNION ALL (SELECT 2) UNION ALL ((SELECT 3))";
		let bound = bind(dialect, sql).expect("bind");
		assert!(bound.group.is_none(), "{dialect:?}");
		let mut link = bound.set_op.as_ref();
		while let Some(operation) = link {
			assert!(operation.right.group.is_none(), "{dialect:?}");
			link = operation.right.set_op.as_ref();
		}
	}
}

#[test]
fn a_clause_after_a_group_cannot_read_a_column_it_does_not_answer() {
	for dialect in DIALECTS {
		for sql in [
			"(SELECT a AS n FROM t1 LIMIT 1) UNION ALL SELECT 3 ORDER BY a",
			"(SELECT a AS n FROM t1 LIMIT 1) UNION ALL SELECT 3 ORDER BY zz",
			"(SELECT a AS n FROM t1 LIMIT 1) UNION ALL SELECT 3 ORDER BY 2",
		] {
			assert!(bind(dialect, sql).is_err(), "{dialect:?}: {sql}");
		}
	}
}

#[test]
fn a_group_inside_a_value_subquery_is_lowered_as_a_query() {
	for dialect in DIALECTS {
		let sql = "(SELECT a FROM t1 LIMIT 1) UNION ALL SELECT b FROM t2";
		let bound = bind(dialect, sql).expect("bind");
		let policy = match dialect {
			Dialect::Postgres => DialectPolicy::postgres(),
			Dialect::MySql => DialectPolicy::mysql(),
		};
		let op = lower_bound_subquery(&bound, &policy).expect("lower");
		assert_eq!(shape(&op), "union(project[?](limit(?)), project[?](?))", "{dialect:?}");
	}
}

/// A bound `LIMIT` or `OFFSET` is a row count: a parameter that holds text is read as the integer
/// it spells, as a client that sends every parameter as text needs, after a set operation as after
/// any other query.
#[test]
fn a_limit_after_a_set_operation_is_read_as_a_row_count_as_it_is_after_a_select() {
	let reads_text_as_a_count =
		|plan: &LogicalOp| format!("{plan:?}").matches("sql_untyped_params").count() == 2;
	for (dialect, first, second) in [(Dialect::Postgres, "$1", "$2"), (Dialect::MySql, "?", "?")] {
		let clauses = format!("LIMIT {first} OFFSET {second}");
		let plain = lower(dialect, &format!("SELECT 1 AS n {clauses}")).expect("lower");
		assert!(reads_text_as_a_count(&plain), "{dialect:?}: {plain:?}");
		for sql in [
			format!("(SELECT 1 AS n UNION SELECT 2) UNION ALL SELECT 3 {clauses}"),
			format!("SELECT 1 AS n UNION SELECT 2 UNION ALL SELECT 3 {clauses}"),
		] {
			let plan = lower(dialect, &sql).expect("lower");
			assert!(reads_text_as_a_count(&plan), "{dialect:?}: {sql}: {plan:?}");
		}
	}
}
