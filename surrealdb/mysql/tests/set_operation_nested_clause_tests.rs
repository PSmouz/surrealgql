//! The `ORDER BY` and `LIMIT` after a parenthesised set operation that has some of its own, as
//! MySQL documents nested parenthesised queries: both levels apply, the inner one first, and an
//! outer `LIMIT` cannot give back rows an inner one cut. The inner query stays a group that the
//! outer clauses order and limit. Clauses that only add to the inner ones are one level.
//!
//! These readings follow the MySQL 8.4 manual; they were not compared with a MySQL server.

use surrealdb_mysql::ast::stmt::{SelectItem, SelectStmt, SetOpKind, Statement};
use surrealdb_mysql::{
	ErrorKind, ParserSettings, ToMySql, parse_statement, parse_statement_with_settings,
};

fn select(sql: &str) -> SelectStmt {
	match parse_statement(sql) {
		Ok(Statement::Select(select)) => *select,
		other => panic!("expected a SELECT for {sql}, got {other:?}"),
	}
}

/// The operand a statement starts with: its first item if it is a plain query, or the group it
/// stands for in braces.
fn operand_name(query: &SelectStmt) -> String {
	match &query.group {
		Some(group) => format!("{{{}}}", shape(group)),
		None => match &query.projection[0] {
			SelectItem::Expr {
				expr,
				..
			} => expr.to_mysql_string(),
			other @ (SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)) => {
				panic!("expected an expression, got {other:?}")
			}
		},
	}
}

/// The clauses a statement has, as ` /order,limit`.
fn clauses(query: &SelectStmt) -> String {
	let mut parts = Vec::new();
	if !query.order_by.is_empty() {
		parts.push("order");
	}
	if query.limit.is_some() {
		parts.push("limit");
	}
	if parts.is_empty() {
		String::new()
	} else {
		format!(" /{}", parts.join(","))
	}
}

/// The statement as its operands in order, a group in braces, and the clauses of the whole.
fn shape(query: &SelectStmt) -> String {
	let mut text = operand_name(query);
	let mut link = query.set_op.as_ref();
	while let Some(operation) = link {
		let operator = match operation.op {
			SetOpKind::Union => "UNION",
			SetOpKind::Intersect => "INTERSECT",
			SetOpKind::Except => "EXCEPT",
		};
		let all = if operation.all {
			" ALL"
		} else {
			""
		};
		let right = &operation.right;
		assert!(!right.has_row_clauses(), "an operand has no clauses; a group has them");
		text.push_str(&format!(" {operator}{all} {}", operand_name(right)));
		link = right.set_op.as_ref();
	}
	text.push_str(&clauses(query));
	text
}

fn check(sql: &str, expected: &str) {
	assert_eq!(shape(&select(sql)), expected, "{sql}");
}

#[test]
fn an_outer_limit_after_an_inner_one_is_a_level_of_its_own() {
	check("(SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3", "{1 UNION 2 /limit} /limit");
	check("(SELECT 1 UNION SELECT 2 LIMIT 3) LIMIT 2", "{1 UNION 2 /limit} /limit");
	check("(SELECT 1 UNION SELECT 2 LIMIT 2, 3) LIMIT 1, 5", "{1 UNION 2 /limit} /limit");
	check(
		"(SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 2) LIMIT 3",
		"{1 UNION 2 /order,limit} /limit",
	);
}

#[test]
fn an_outer_order_by_after_a_limit_or_an_order_by_is_a_level_of_its_own() {
	check("(SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1", "{1 UNION 2 /limit} /order");
	check("(SELECT 1 UNION SELECT 2 ORDER BY 1) ORDER BY 1 DESC", "{1 UNION 2 /order} /order");
	check(
		"(SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 2) ORDER BY 1 DESC LIMIT 1",
		"{1 UNION 2 /order,limit} /order,limit",
	);
	check(
		"(SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1 DESC LIMIT 1",
		"{1 UNION 2 /limit} /order,limit",
	);
}

#[test]
fn clauses_that_only_add_to_the_inner_ones_stay_one_level() {
	check("(SELECT 1 UNION SELECT 2) ORDER BY 1 LIMIT 3", "1 UNION 2 /order,limit");
	check("(SELECT 1 UNION SELECT 2 ORDER BY 1) LIMIT 3", "1 UNION 2 /order,limit");
	check("(SELECT 1 UNION SELECT 2 LIMIT 2)", "1 UNION 2 /limit");
	check("(SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 2)", "1 UNION 2 /order,limit");
}

#[test]
fn parentheses_nested_further_group_one_level_per_conflict() {
	check(
		"((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3) ORDER BY 1 DESC",
		"{{1 UNION 2 /limit} /limit} /order",
	);
	check(
		"((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3) LIMIT 4",
		"{{1 UNION 2 /limit} /limit} /limit",
	);
	// A clause that adds to the level just written joins it.
	check(
		"(((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3) ORDER BY 1 DESC) LIMIT 1",
		"{{1 UNION 2 /limit} /limit} /order,limit",
	);
	check(
		"((SELECT 1 UNION SELECT 2 ORDER BY 1) ORDER BY 1 DESC) LIMIT 2",
		"{1 UNION 2 /order} /order,limit",
	);
	// No level is added around a query that is not in conflict with what follows.
	check("((SELECT 1 UNION SELECT 2)) LIMIT 3", "1 UNION 2 /limit");
}

#[test]
fn a_level_with_clauses_of_its_own_is_one_operand_of_a_chain() {
	check(
		"SELECT 0 UNION ALL ((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3)",
		"0 UNION ALL {{1 UNION 2 /limit} /limit}",
	);
	check(
		"((SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1 DESC) UNION ALL SELECT 0 ORDER BY 1",
		"{{1 UNION 2 /limit} /order} UNION ALL 0 /order",
	);
}

#[test]
fn printed_levels_keep_their_parentheses_and_read_back_as_the_same_statement() {
	let printed = |sql: &str| parse_statement(sql).expect(sql).to_mysql_string();
	assert_eq!(
		printed("(SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3"),
		"(SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3"
	);
	assert_eq!(
		printed("(SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1"),
		"(SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1 ASC"
	);
	for sql in [
		"(SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3",
		"(SELECT 1 UNION SELECT 2 LIMIT 2, 3) LIMIT 1, 5",
		"(SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1 DESC LIMIT 1",
		"(SELECT 1 UNION SELECT 2 ORDER BY 1) ORDER BY 1 DESC",
		"(SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 2) ORDER BY 1 DESC LIMIT 1",
		"((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3) ORDER BY 1 DESC",
		"((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3) LIMIT 4",
		"(((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3) ORDER BY 1 DESC) LIMIT 1",
		"SELECT 0 UNION ALL ((SELECT 1 UNION SELECT 2 LIMIT 2) LIMIT 3)",
		"((SELECT 1 UNION SELECT 2 LIMIT 2) ORDER BY 1 DESC) UNION ALL SELECT 0 ORDER BY 1",
	] {
		let mut first = parse_statement(sql).expect(sql);
		let text = first.to_mysql_string();
		let mut second = parse_statement(&text)
			.unwrap_or_else(|e| panic!("{text} (printed from {sql}) does not parse: {e}"));
		assert_eq!(text, second.to_mysql_string(), "{sql}");
		first.normalize_spans();
		second.normalize_spans();
		assert_eq!(first, second, "{sql} printed as {text}");
	}
}

/// How many statements a statement holds one inside the other.
fn depth(query: &SelectStmt) -> usize {
	let mut deepest = 1;
	if let Some(group) = &query.group {
		deepest = deepest.max(1 + depth(group));
	}
	let mut level = 1;
	let mut link = query.set_op.as_ref();
	while let Some(operation) = link {
		level += 1;
		deepest = deepest.max(level + depth(&operation.right) - 1);
		link = operation.right.set_op.as_ref();
	}
	deepest
}

#[test]
fn levels_nested_by_clauses_are_held_to_the_recursion_limit() {
	let settings = ParserSettings {
		max_recursion_depth: 20,
		..ParserSettings::default()
	};
	let nested = |levels: usize| {
		let mut sql = String::from("SELECT 1 UNION SELECT 2 LIMIT 1");
		for _ in 0..levels {
			sql = format!("({sql}) LIMIT 1");
		}
		sql
	};
	let accepted = parse_statement_with_settings(&nested(8), settings).expect("within the limit");
	let Statement::Select(select) = accepted else {
		panic!("expected a SELECT");
	};
	assert!(depth(&select) <= 20, "depth {}", depth(&select));
	let error = parse_statement_with_settings(&nested(40), settings).expect_err("past the limit");
	assert_eq!(error.kind, ErrorKind::RecursionLimitExceeded);
}
