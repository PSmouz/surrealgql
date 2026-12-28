//! A `VALUES` list takes the `ORDER BY`, `LIMIT` and `OFFSET` that follow it, as a query in
//! parentheses does: at the end of a set operation they order and limit the whole of it, and on
//! a list of their own they order and limit the list. A list of one row and a list of several
//! read alike.

use surrealdb_pgsql::ast::stmt::{SelectStmt, SetOpKind, Statement};
use surrealdb_pgsql::{ToPgSql, parse_statement};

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

/// The statement as its operands in order, a group in braces, and the clauses of the whole. The
/// rows of a `VALUES` list are `UNION ALL` operands of one another.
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

/// `sql` printed and read again has to be the same statement.
fn round_trips(sql: &str) {
	let mut first = parse_statement(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let printed = first.to_pgsql_string();
	let mut again = parse_statement(&printed).unwrap_or_else(|e| panic!("{sql} as {printed}: {e}"));
	first.normalize_spans();
	again.normalize_spans();
	assert_eq!(first, again, "{sql} printed as {printed}");
}

#[test]
fn clauses_after_a_values_list_that_ends_a_chain_belong_to_the_whole_chain() {
	// One row: the list is a plain query to the eye, but it does not read the clauses itself.
	check("SELECT 2 UNION VALUES (1) ORDER BY 1", "2 UNION 1 /order");
	check("SELECT 2 UNION VALUES (1) ORDER BY 1 LIMIT 1", "2 UNION 1 /order,limit");
	check("SELECT 2 UNION VALUES (1) ORDER BY 1 LIMIT 1 OFFSET 1", "2 UNION 1 /order,limit,offset");
	check("SELECT 2 UNION VALUES (1) LIMIT 1", "2 UNION 1 /limit");
	check("SELECT 2 UNION VALUES (1) OFFSET 1", "2 UNION 1 /offset");
	check("SELECT 2 EXCEPT VALUES (1) ORDER BY 1", "2 EXCEPT 1 /order");
	check("SELECT 2 INTERSECT VALUES (2) ORDER BY 1", "2 INTERSECT 2 /order");
	check("SELECT 2 UNION ALL VALUES (1) ORDER BY 1 LIMIT 1", "2 UNION ALL 1 /order,limit");
	// Several rows.
	check("SELECT 3 UNION VALUES (1), (2) ORDER BY 1", "3 UNION {1 UNION ALL 2} /order");
	check(
		"SELECT 3 UNION VALUES (1), (2) ORDER BY 1 DESC LIMIT 2",
		"3 UNION {1 UNION ALL 2} /order,limit",
	);
}

#[test]
fn clauses_after_a_values_list_that_starts_the_statement_belong_to_the_whole_statement() {
	check("VALUES (1) ORDER BY 1", "1 /order");
	check("VALUES (1) LIMIT 1", "1 /limit");
	check("VALUES (1) OFFSET 1", "1 /offset");
	check("VALUES (1) ORDER BY 1 LIMIT 1 OFFSET 1", "1 /order,limit,offset");
	check("VALUES (2), (1) ORDER BY 1", "2 UNION ALL 1 /order");
	check("VALUES (2), (1) ORDER BY 1 LIMIT 1", "2 UNION ALL 1 /order,limit");
	check(
		"VALUES (1), (2) UNION SELECT 3 ORDER BY 1 LIMIT 1",
		"{1 UNION ALL 2} UNION 3 /order,limit",
	);
	check("VALUES (3) UNION SELECT 2 ORDER BY 1", "3 UNION 2 /order");
	check("VALUES (3) UNION VALUES (1) ORDER BY 1 DESC", "3 UNION 1 /order");
	check("VALUES (1) UNION VALUES (1) ORDER BY 1", "1 UNION 1 /order");
}

#[test]
fn clauses_after_a_values_list_in_the_middle_of_a_chain_belong_to_the_whole_chain() {
	check(
		"SELECT 1 UNION VALUES (2) UNION SELECT 3 ORDER BY 1 DESC LIMIT 2",
		"1 UNION 2 UNION 3 /order,limit",
	);
	check(
		"SELECT 1 UNION ALL VALUES (2), (3) UNION ALL SELECT 4 ORDER BY 1 DESC LIMIT 3",
		"1 UNION ALL {2 UNION ALL 3} UNION ALL 4 /order,limit",
	);
	check(
		"SELECT 1 UNION VALUES (2) UNION VALUES (3) ORDER BY 1 DESC LIMIT 2",
		"1 UNION 2 UNION 3 /order,limit",
	);
}

#[test]
fn a_values_list_in_parentheses_still_takes_the_clauses_after_it_as_its_own() {
	check("SELECT 1 UNION (VALUES (2)) ORDER BY 1 DESC", "1 UNION 2 /order");
	check("(VALUES (2)) ORDER BY 1", "2 /order");
	check("(VALUES (2), (1) ORDER BY 1) LIMIT 1", "2 UNION ALL 1 /order,limit");
}

#[test]
fn clauses_before_a_set_operator_after_a_values_list_are_a_syntax_error() {
	for sql in [
		"SELECT 1 UNION VALUES (2) ORDER BY 1 UNION SELECT 3",
		"VALUES (1) ORDER BY 1 UNION SELECT 3",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn statements_with_clauses_after_a_values_list_print_and_read_back_the_same() {
	for sql in [
		"SELECT 2 UNION VALUES (1) ORDER BY 1 LIMIT 1 OFFSET 1",
		"SELECT 2 EXCEPT VALUES (1) ORDER BY 1",
		"SELECT 3 UNION VALUES (1), (2) ORDER BY 1 DESC LIMIT 2",
		"VALUES (1) ORDER BY 1 LIMIT 1",
		"VALUES (2), (1) ORDER BY 1 LIMIT 1",
		"VALUES (3) UNION VALUES (1) ORDER BY 1 DESC",
		"VALUES (1), (2) UNION SELECT 3 ORDER BY 1 LIMIT 1",
		"SELECT 1 UNION ALL VALUES (2), (3) UNION ALL SELECT 4 ORDER BY 1 DESC LIMIT 3",
	] {
		round_trips(sql);
	}
}
