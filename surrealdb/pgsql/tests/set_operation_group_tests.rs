//! Grouping of the operands of a set operation: operator precedence, parenthesised operands, and
//! the `ORDER BY`, `LIMIT` and `OFFSET` that belong to one query or to a whole set operation.

use surrealdb_pgsql::ast::stmt::{SelectStmt, SetOpKind, Statement};
use surrealdb_pgsql::error::ErrorKind;
use surrealdb_pgsql::{ParserSettings, ToPgSql, parse_statement, parse_statement_with_settings};

fn select(sql: &str) -> SelectStmt {
	match parse_statement(sql) {
		Ok(Statement::Select(select)) => *select,
		other => panic!("expected a SELECT for {sql}, got {other:?}"),
	}
}

/// The operand a statement starts with: its first target if it is a plain query, or the group it
/// stands for in braces.
fn operand_name(query: &SelectStmt) -> String {
	match &query.group {
		Some(group) => format!("{{{}}}", shape(group)),
		None => query.targets[0].expr.to_pgsql_string(),
	}
}

/// The clauses a statement has, as ` /order,limit,offset`.
fn clauses(query: &SelectStmt) -> String {
	let mut parts = Vec::new();
	if !query.order_by.is_empty() {
		parts.push("order");
	}
	if query.limit.is_some() {
		parts.push("limit");
	}
	if query.offset.is_some() {
		parts.push("offset");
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
fn intersect_binds_tighter_than_union_and_except() {
	check("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3", "1 UNION {2 INTERSECT 3}");
	check("SELECT 1 EXCEPT SELECT 2 INTERSECT SELECT 3", "1 EXCEPT {2 INTERSECT 3}");
	check("SELECT 1 UNION ALL SELECT 2 INTERSECT ALL SELECT 3", "1 UNION ALL {2 INTERSECT ALL 3}");
	check(
		"SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 INTERSECT SELECT 4 UNION SELECT 5",
		"1 UNION {2 INTERSECT 3 INTERSECT 4} UNION 5",
	);
	check(
		"SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 EXCEPT SELECT 4 INTERSECT SELECT 5",
		"1 UNION {2 INTERSECT 3} EXCEPT {4 INTERSECT 5}",
	);
}

#[test]
fn an_intersect_run_that_starts_the_chain_reads_from_left_to_right() {
	check("SELECT 1 INTERSECT SELECT 2 UNION SELECT 3", "1 INTERSECT 2 UNION 3");
	check(
		"SELECT 1 INTERSECT SELECT 2 INTERSECT SELECT 3 EXCEPT SELECT 4",
		"1 INTERSECT 2 INTERSECT 3 EXCEPT 4",
	);
}

#[test]
fn union_and_except_apply_from_left_to_right() {
	check("SELECT 1 UNION SELECT 2 EXCEPT SELECT 3", "1 UNION 2 EXCEPT 3");
	check(
		"SELECT 1 EXCEPT SELECT 2 UNION ALL SELECT 3 UNION SELECT 4",
		"1 EXCEPT 2 UNION ALL 3 UNION 4",
	);
}

#[test]
fn a_parenthesised_set_operation_is_a_group_wherever_it_stands() {
	check("(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3", "{1 UNION 2} INTERSECT 3");
	check("SELECT 1 UNION ALL (SELECT 2 UNION SELECT 3)", "1 UNION ALL {2 UNION 3}");
	check(
		"SELECT 1 UNION ((SELECT 2 UNION SELECT 3) INTERSECT SELECT 4)",
		"1 UNION {{2 UNION 3} INTERSECT 4}",
	);
	check(
		"(SELECT 1 UNION SELECT 2) UNION ALL (SELECT 3 EXCEPT SELECT 4)",
		"{1 UNION 2} UNION ALL {3 EXCEPT 4}",
	);
	check(
		"SELECT 1 EXCEPT (SELECT 2 UNION SELECT 3) UNION SELECT 4",
		"1 EXCEPT {2 UNION 3} UNION 4",
	);
}

#[test]
fn parentheses_around_a_plain_query_group_nothing() {
	check("(SELECT 1) UNION (SELECT 2)", "1 UNION 2");
	check("((SELECT 1)) UNION ALL ((SELECT 2)) UNION (SELECT 3)", "1 UNION ALL 2 UNION 3");
	check("(SELECT 1 UNION SELECT 2)", "1 UNION 2");
	check("((SELECT 1 UNION SELECT 2))", "1 UNION 2");
}

#[test]
fn a_parenthesised_query_keeps_the_clauses_it_has() {
	check(
		"(SELECT 1 ORDER BY 1 LIMIT 1) UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1)",
		"{1 /order,limit} UNION ALL {2 /order,limit}",
	);
	check("SELECT 1 UNION ALL (SELECT 2 LIMIT 1)", "1 UNION ALL {2 /limit}");
	check(
		"SELECT 1 UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1 OFFSET 1) UNION ALL SELECT 3",
		"1 UNION ALL {2 /order,limit,offset} UNION ALL 3",
	);
	check("(SELECT 1 OFFSET 1) EXCEPT SELECT 2", "{1 /offset} EXCEPT 2");
	check(
		"(SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 1) UNION ALL SELECT 3",
		"{1 UNION 2 /order,limit} UNION ALL 3",
	);
}

#[test]
fn the_clauses_after_a_set_operation_belong_to_all_of_it() {
	check("SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 5", "1 UNION 2 /order,limit");
	check("SELECT 1 UNION SELECT 2 LIMIT 5 OFFSET 2", "1 UNION 2 /limit,offset");
	check(
		"SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 ORDER BY 1 LIMIT 5",
		"1 UNION {2 INTERSECT 3} /order,limit",
	);
	check(
		"(SELECT 1 ORDER BY 1) UNION (SELECT 2) ORDER BY 1 LIMIT 3 OFFSET 1",
		"{1 /order} UNION 2 /order,limit,offset",
	);
	check(
		"SELECT 1 UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1) ORDER BY 1 DESC",
		"1 UNION ALL {2 /order,limit} /order",
	);
	check("SELECT 1 UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1)", "1 UNION ALL {2 /order,limit}");
}

#[test]
fn a_values_list_of_several_rows_is_one_operand() {
	check("VALUES (1), (2) UNION SELECT 3", "{1 UNION ALL 2} UNION 3");
	check("SELECT 3 UNION VALUES (1), (2)", "3 UNION {1 UNION ALL 2}");
	check("VALUES (1), (2) ORDER BY 1", "1 UNION ALL 2 /order");
}

#[test]
fn clauses_after_a_set_operation_in_parentheses_add_to_its_own() {
	check("(SELECT 1 UNION SELECT 2) ORDER BY 1 LIMIT 1", "1 UNION 2 /order,limit");
	check("(SELECT 1 UNION SELECT 2 ORDER BY 1) LIMIT 1", "1 UNION 2 /order,limit");
	check("(SELECT 1 UNION SELECT 2 ORDER BY 1) LIMIT 1 OFFSET 1", "1 UNION 2 /order,limit,offset");
	check("(SELECT 1 UNION SELECT 2 OFFSET 1) LIMIT 1", "1 UNION 2 /limit,offset");
	for sql in [
		"(SELECT 1 UNION SELECT 2 ORDER BY 1) ORDER BY 1",
		"(SELECT 1 UNION SELECT 2 LIMIT 1) LIMIT 1",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn clauses_before_a_set_operator_need_parentheses() {
	for sql in [
		"SELECT 1 ORDER BY 1 UNION SELECT 2",
		"SELECT 1 LIMIT 1 UNION SELECT 2",
		"SELECT 1 OFFSET 1 INTERSECT SELECT 2",
		"SELECT 1 UNION SELECT 2 ORDER BY 1 UNION SELECT 3",
		"SELECT 1 UNION SELECT 2 LIMIT 1 EXCEPT SELECT 3",
	] {
		let error = parse_statement(sql).expect_err(sql);
		assert!(matches!(error.kind, ErrorKind::InvalidStatement(_)), "{sql}: {:?}", error.kind);
	}
}

#[test]
fn printed_statements_read_back_as_the_same_statement() {
	for sql in [
		"SELECT 1 UNION SELECT 2 INTERSECT SELECT 3",
		"SELECT 1 INTERSECT SELECT 2 UNION SELECT 3",
		"SELECT 1 UNION SELECT 2 EXCEPT SELECT 3 INTERSECT SELECT 4 INTERSECT SELECT 5",
		"(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3",
		"SELECT 1 UNION ALL (SELECT 2 UNION SELECT 3)",
		"(SELECT 1 ORDER BY 1 LIMIT 1) UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1) ORDER BY 1",
		"SELECT 1 UNION ALL (SELECT 2 ORDER BY 1 LIMIT 1 OFFSET 1) UNION ALL SELECT 3",
		"SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 5 OFFSET 1",
		"VALUES (1), (2) UNION SELECT 3",
		"(SELECT 1 UNION SELECT 2 ORDER BY 1) LIMIT 1",
	] {
		let mut first = parse_statement(sql).expect(sql);
		let printed = first.to_pgsql_string();
		let mut second = parse_statement(&printed)
			.unwrap_or_else(|e| panic!("{printed} (printed from {sql}) does not parse: {e}"));
		assert_eq!(printed, second.to_pgsql_string(), "{sql}");
		first.normalize_spans();
		second.normalize_spans();
		assert_eq!(first, second, "{sql} printed as {printed}");
	}
}

#[test]
fn printed_groups_keep_their_parentheses() {
	let printed = |sql: &str| parse_statement(sql).expect(sql).to_pgsql_string();
	assert_eq!(
		printed("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3"),
		"SELECT 1 UNION (SELECT 2 INTERSECT SELECT 3)"
	);
	assert_eq!(
		printed("(SELECT 1 ORDER BY 1 LIMIT 1) UNION ALL SELECT 2 ORDER BY 1"),
		"(SELECT 1 ORDER BY 1 LIMIT 1) UNION ALL SELECT 2 ORDER BY 1"
	);
	assert_eq!(
		printed("(SELECT 1) UNION (SELECT 2)"),
		"SELECT 1 UNION SELECT 2",
		"parentheses around a plain query group nothing"
	);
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
fn nested_groups_are_held_to_the_recursion_limit() {
	let settings = ParserSettings {
		max_recursion_depth: 20,
		..ParserSettings::default()
	};
	let nested = |levels: usize| {
		let mut sql = String::from("SELECT 0");
		for level in 1..=levels {
			sql = format!("SELECT {level} UNION ({sql})");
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

#[test]
fn a_chain_of_groups_is_held_to_the_recursion_limit() {
	let settings = ParserSettings {
		max_recursion_depth: 20,
		..ParserSettings::default()
	};
	// Alternating operators group every second operand.
	let alternating = |operands: usize| {
		let mut sql = String::from("SELECT 0");
		for i in 1..operands {
			sql.push_str(if i % 2 == 0 {
				" UNION "
			} else {
				" INTERSECT "
			});
			sql.push_str(&format!("SELECT {i}"));
		}
		sql
	};
	let accepted =
		parse_statement_with_settings(&alternating(15), settings).expect("within the limit");
	let Statement::Select(select) = accepted else {
		panic!("expected a SELECT");
	};
	assert!(depth(&select) <= 20, "depth {}", depth(&select));
	let error =
		parse_statement_with_settings(&alternating(40), settings).expect_err("past the limit");
	assert_eq!(error.kind, ErrorKind::RecursionLimitExceeded);
}
