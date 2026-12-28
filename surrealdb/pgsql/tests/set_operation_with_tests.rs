//! The `WITH` clause in front of a statement with set operations belongs to the whole statement:
//! every operand of the chain reads its common table expressions, whether the first operand is a
//! plain query, a `VALUES` list or a parenthesised query that the chain keeps whole. A `WITH`
//! written inside parentheses belongs to the query in them alone.

use surrealdb_pgsql::ast::stmt::{SelectStmt, Statement};
use surrealdb_pgsql::error::ErrorKind;
use surrealdb_pgsql::{ToPgSql, parse_statement};

fn select(sql: &str) -> SelectStmt {
	match parse_statement(sql) {
		Ok(Statement::Select(select)) => *select,
		other => panic!("expected a SELECT for {sql}, got {other:?}"),
	}
}

/// `sql` printed and read again has to be the same statement, and the printed text has to be the
/// same once more.
fn round_trips(sql: &str) -> String {
	let mut first = parse_statement(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let printed = first.to_pgsql_string();
	let mut again =
		parse_statement(&printed).unwrap_or_else(|e| panic!("{sql} printed as {printed}: {e}"));
	assert_eq!(printed, again.to_pgsql_string(), "{sql}");
	first.normalize_spans();
	again.normalize_spans();
	assert_eq!(first, again, "{sql} printed as {printed}");
	printed
}

#[test]
fn a_with_clause_before_a_group_belongs_to_the_statement_that_holds_the_group() {
	for sql in [
		"WITH t AS (SELECT 1 AS n) (SELECT n FROM t UNION SELECT 5) UNION SELECT 2 ORDER BY 1",
		"WITH t AS (SELECT 1 AS n) (SELECT n FROM t ORDER BY 1 LIMIT 1) UNION SELECT 2 ORDER BY 1",
		"WITH t AS (SELECT 1 AS n) (SELECT n FROM t UNION ALL SELECT n FROM t LIMIT 1) UNION \
		 SELECT 2",
		"WITH t AS (SELECT 1 AS n) ((SELECT n FROM t UNION ALL SELECT n FROM t LIMIT 1) OFFSET 0) \
		 UNION SELECT 2",
	] {
		let query = select(sql);
		assert!(query.with.is_some(), "the statement has the clause: {sql}");
		let group = query.group.as_ref().expect("the first operand is a group");
		assert!(group.with.is_none(), "the group has none of its own: {sql}");
		let printed = round_trips(sql);
		assert!(printed.starts_with("WITH t AS ("), "{printed}");
	}
}

#[test]
fn a_with_clause_before_a_parenthesised_query_without_a_set_operation_stays_on_the_query() {
	for sql in [
		"WITH t AS (SELECT 1 AS n) (SELECT n FROM t)",
		"WITH t AS (SELECT 1 AS n) (SELECT n FROM t) ORDER BY 1",
		"WITH t AS (SELECT 1 AS n) (SELECT n FROM t ORDER BY 1 LIMIT 1) OFFSET 0",
	] {
		let query = select(sql);
		assert!(query.with.is_some(), "{sql}");
		assert!(query.group.is_none(), "{sql}");
		round_trips(sql);
	}
}

#[test]
fn a_with_clause_before_a_values_list_belongs_to_the_statement() {
	for sql in [
		"WITH t AS (SELECT 1 AS n) VALUES (3) UNION SELECT n FROM t ORDER BY 1",
		"WITH t AS (SELECT 1 AS n) VALUES (3), (2) UNION SELECT n FROM t ORDER BY 1 LIMIT 2",
		"WITH t AS (SELECT 1 AS n) VALUES (2) ORDER BY 1",
	] {
		let query = select(sql);
		assert!(query.with.is_some(), "{sql}");
		round_trips(sql);
	}
}

#[test]
fn a_with_clause_before_a_chain_belongs_to_the_chain_when_a_later_operand_is_a_group() {
	for sql in [
		"WITH t AS (SELECT 1 AS n) SELECT 2 UNION ALL (SELECT n FROM t UNION SELECT 5)",
		"WITH t AS (SELECT 1 AS n) SELECT 2 UNION ALL (SELECT n FROM t LIMIT 1) UNION SELECT n \
		 FROM t",
		"WITH t AS (SELECT 1 AS n) SELECT n FROM t INTERSECT SELECT n FROM t UNION SELECT 2",
	] {
		let query = select(sql);
		assert!(query.with.is_some(), "{sql}");
		let mut operation = query.set_op.as_ref();
		while let Some(link) = operation {
			assert!(link.right.with.is_none(), "{sql}");
			operation = link.right.set_op.as_ref();
		}
		round_trips(sql);
	}
}

#[test]
fn a_with_clause_in_parentheses_belongs_to_the_query_in_them() {
	let sql = "(WITH t AS (SELECT 1 AS n) SELECT n FROM t) UNION SELECT 2";
	let query = select(sql);
	assert!(query.with.is_none(), "the statement has no clause");
	let group = query.group.as_ref().expect("the first operand is a group");
	assert!(group.with.is_some(), "the clause is in the group");
	assert_eq!(round_trips(sql), "(WITH t AS (SELECT 1 AS n) SELECT n FROM t) UNION SELECT 2");

	let sql = "SELECT 2 UNION (WITH t AS (SELECT 1 AS n) SELECT n FROM t)";
	let query = select(sql);
	assert!(query.with.is_none());
	let right = &query.set_op.as_ref().expect("a set operation").right;
	assert!(right.group.as_ref().is_some_and(|group| group.with.is_some()));
	assert_eq!(round_trips(sql), "SELECT 2 UNION (WITH t AS (SELECT 1 AS n) SELECT n FROM t)");
}

#[test]
fn a_with_clause_in_parentheses_stays_apart_from_the_one_before_the_statement() {
	let sql = "WITH a AS (SELECT 1 AS n) (WITH b AS (SELECT 2 AS n) SELECT n FROM b) UNION SELECT \
	           n FROM a";
	let query = select(sql);
	let outer = query.with.as_ref().expect("the statement has a clause");
	assert_eq!(outer.ctes[0].name, "a");
	let group = query.group.as_ref().expect("the first operand is a group");
	assert_eq!(group.with.as_ref().expect("the group has a clause").ctes[0].name, "b");
	round_trips(sql);
}

#[test]
fn a_kind_of_clause_written_twice_is_still_refused_after_a_with_clause() {
	let error = parse_statement(
		"WITH t AS (SELECT 1 AS n) ((SELECT n FROM t UNION ALL SELECT n FROM t LIMIT 1) LIMIT 1) \
		 UNION SELECT 2",
	)
	.expect_err("two LIMIT clauses");
	assert_eq!(
		error.kind,
		ErrorKind::InvalidStatement("multiple LIMIT clauses not allowed"),
		"{error}"
	);
}
