//! The `ORDER BY`, `LIMIT` and `OFFSET` after a parenthesised query are clauses of that query, as
//! PostgreSQL reads them: `(a UNION b LIMIT 1) OFFSET 1` is `a UNION b LIMIT 1 OFFSET 1`. A clause
//! of each kind may be written once, in either place; a kind written in both is refused.

use surrealdb_pgsql::ast::stmt::Statement;
use surrealdb_pgsql::error::ErrorKind;
use surrealdb_pgsql::{ToPgSql, parse_statement};

const SET_OPERATION: &str = "SELECT id FROM a UNION ALL SELECT id + 10 FROM a";
const PLAIN: &str = "SELECT id FROM a";

/// The kinds of clause a query can carry, by the bit that stands for each in a mask: its name, as
/// written inside the parentheses, and as written after them.
const KINDS: [(&str, &str, &str); 3] = [
	("ORDER BY", "ORDER BY id DESC", "ORDER BY id"),
	("OFFSET", "OFFSET 2", "OFFSET 1"),
	("LIMIT", "LIMIT 4", "LIMIT 2"),
];

/// The bits in the order a query is usually written: `ORDER BY`, `LIMIT`, `OFFSET`.
const WRITTEN: [usize; 3] = [0, 2, 1];

/// The clauses of the kinds in `mask`, spelled as `spelling` says for each kind.
fn written(mask: usize, spelling: impl Fn(usize) -> &'static str) -> String {
	WRITTEN
		.into_iter()
		.filter(|bit| (mask >> bit) & 1 == 1)
		.map(spelling)
		.collect::<Vec<_>>()
		.join(" ")
}

fn parsed(sql: &str) -> Statement {
	let mut statement = parse_statement(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	statement.normalize_spans();
	statement
}

/// `sql` has to read as `flat`, the same query with every clause written once and unparenthesised.
fn reads_as(sql: &str, flat: &str) {
	assert_eq!(parsed(sql), parsed(flat), "{sql} as {flat}");
	assert_eq!(
		parse_statement(sql).expect(sql).to_pgsql_string(),
		parse_statement(flat).expect(flat).to_pgsql_string(),
		"{sql} as {flat}"
	);
}

/// The message `sql` is refused with.
fn refusal(sql: &str) -> &'static str {
	let error = parse_statement(sql).expect_err(sql);
	let ErrorKind::InvalidStatement(message) = error.kind else {
		panic!("{sql}: expected an invalid statement, got {:?}", error.kind);
	};
	message
}

/// Every pair of an inner and an outer set of clauses, over a query in parentheses.
fn every_pair(query: &str) {
	for inner in 1..8 {
		for outer in 1..8 {
			let sql = format!(
				"({query} {}) {}",
				written(inner, |bit| KINDS[bit].1),
				written(outer, |bit| KINDS[bit].2)
			);
			// PostgreSQL names the first kind both have, in the order ORDER BY, OFFSET, LIMIT.
			if let Some(bit) = (0..3).find(|bit| ((inner & outer) >> bit) & 1 == 1) {
				assert_eq!(
					refusal(&sql),
					format!("multiple {} clauses not allowed", KINDS[bit].0),
					"{sql}"
				);
			} else {
				let clauses = written(inner | outer, |bit| {
					if (inner >> bit) & 1 == 1 {
						KINDS[bit].1
					} else {
						KINDS[bit].2
					}
				});
				reads_as(&sql, &format!("{query} {clauses}"));
			}
		}
	}
}

#[test]
fn clauses_after_a_parenthesised_set_operation_join_its_own_unless_the_kind_is_taken() {
	every_pair(SET_OPERATION);
}

#[test]
fn clauses_after_a_parenthesised_plain_query_join_its_own_unless_the_kind_is_taken() {
	every_pair(PLAIN);
}

#[test]
fn a_clause_after_a_limit_or_an_offset_is_read_with_it_not_applied_to_its_rows() {
	// `LIMIT 1 OFFSET 1` skips one row and takes one, not take one and skip one.
	reads_as(
		"(SELECT 1 UNION SELECT 2 LIMIT 1) OFFSET 1",
		"SELECT 1 UNION SELECT 2 LIMIT 1 OFFSET 1",
	);
	reads_as(
		"(SELECT 1 UNION SELECT 2 LIMIT 1) ORDER BY 1",
		"SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 1",
	);
	reads_as(
		"(SELECT 1 UNION SELECT 2 OFFSET 1) ORDER BY 1 LIMIT 1",
		"SELECT 1 UNION SELECT 2 ORDER BY 1 OFFSET 1 LIMIT 1",
	);
}

#[test]
fn a_kind_written_in_both_places_is_refused_with_the_first_kind_in_the_order_they_apply() {
	for (sql, message) in [
		("(SELECT 1 UNION SELECT 2 LIMIT 1) LIMIT 1", "multiple LIMIT clauses not allowed"),
		(
			"(SELECT 1 UNION SELECT 2 ORDER BY 1) ORDER BY 1",
			"multiple ORDER BY clauses not allowed",
		),
		("(SELECT 1 UNION SELECT 2 OFFSET 1) OFFSET 1", "multiple OFFSET clauses not allowed"),
		("(SELECT 1 LIMIT 1) LIMIT 1", "multiple LIMIT clauses not allowed"),
		(
			"(SELECT 1 UNION SELECT 2 LIMIT 1 OFFSET 1) LIMIT 1 OFFSET 1",
			"multiple OFFSET clauses not allowed",
		),
		(
			"(SELECT 1 UNION SELECT 2 ORDER BY 1 LIMIT 1) ORDER BY 1 OFFSET 1",
			"multiple ORDER BY clauses not allowed",
		),
	] {
		assert_eq!(refusal(sql), message, "{sql}");
	}
}

#[test]
fn parentheses_nested_twice_add_their_clauses_one_after_the_other() {
	let inner = SET_OPERATION;
	reads_as(
		&format!("(({inner} LIMIT 4) OFFSET 1) ORDER BY id DESC"),
		&format!("{inner} ORDER BY id DESC OFFSET 1 LIMIT 4"),
	);
	reads_as(
		&format!("((({inner}) ORDER BY id DESC) LIMIT 4) OFFSET 1"),
		&format!("{inner} ORDER BY id DESC OFFSET 1 LIMIT 4"),
	);
	reads_as(
		&format!("((({inner} LIMIT 6) ORDER BY id DESC) OFFSET 1)"),
		&format!("{inner} ORDER BY id DESC OFFSET 1 LIMIT 6"),
	);
	reads_as(
		&format!("(({inner} ORDER BY id DESC) OFFSET 1) LIMIT 2"),
		&format!("{inner} ORDER BY id DESC OFFSET 1 LIMIT 2"),
	);
	reads_as(
		"((SELECT id FROM a LIMIT 4) OFFSET 1) ORDER BY id DESC",
		"SELECT id FROM a ORDER BY id DESC OFFSET 1 LIMIT 4",
	);
	for sql in [
		format!("(({inner} LIMIT 4) OFFSET 1) LIMIT 2"),
		format!("((({inner} OFFSET 1) ORDER BY id DESC) LIMIT 4) OFFSET 1"),
		"((SELECT id FROM a LIMIT 4) OFFSET 1) LIMIT 2".to_owned(),
	] {
		let message = refusal(&sql);
		assert!(message.starts_with("multiple ") && message.ends_with(" clauses not allowed"));
	}
}

#[test]
fn clauses_after_a_parenthesised_chain_join_the_clauses_of_the_chain() {
	reads_as(
		"((SELECT id FROM a WHERE id < 3) UNION ALL (SELECT id FROM a WHERE id > 4) LIMIT 3) \
		 OFFSET 1",
		"(SELECT id FROM a WHERE id < 3) UNION ALL (SELECT id FROM a WHERE id > 4) OFFSET 1 \
		 LIMIT 3",
	);
	reads_as(
		"((SELECT id FROM a WHERE id < 3 LIMIT 1) UNION ALL (SELECT id FROM a WHERE id > 4 LIMIT 1) \
		 ORDER BY id DESC) LIMIT 1",
		"(SELECT id FROM a WHERE id < 3 LIMIT 1) UNION ALL (SELECT id FROM a WHERE id > 4 LIMIT 1) \
		 ORDER BY id DESC LIMIT 1",
	);
}

#[test]
fn clauses_after_a_parenthesised_query_leave_the_queries_inside_a_chain_alone() {
	// A query in parentheses inside a chain keeps its clauses; only a lone one takes more.
	let kept = parsed("(SELECT id FROM a LIMIT 1) UNION ALL (SELECT id FROM a LIMIT 1) LIMIT 5");
	let Statement::Select(select) = kept else {
		panic!("expected a SELECT");
	};
	assert!(select.limit.is_some());
	assert!(select.group.as_ref().is_some_and(|group| group.limit.is_some()));
}

#[test]
fn merged_statements_print_and_read_back_as_the_same_statement() {
	for sql in [
		"(SELECT 1 UNION SELECT 2 LIMIT 1) OFFSET 1",
		"(SELECT 1 UNION SELECT 2 LIMIT 1) ORDER BY 1",
		"(SELECT 1 UNION SELECT 2 ORDER BY 1 OFFSET 1) LIMIT 1",
		"(SELECT id FROM a ORDER BY id DESC) LIMIT 2 OFFSET 1",
		"((SELECT id FROM a LIMIT 4) OFFSET 1) ORDER BY id DESC",
	] {
		let first = parse_statement(sql).expect(sql);
		let printed = first.to_pgsql_string();
		let second = parse_statement(&printed)
			.unwrap_or_else(|e| panic!("{printed} (printed from {sql}) does not parse: {e}"));
		assert_eq!(printed, second.to_pgsql_string(), "{sql}");
		assert_eq!(parsed(sql), parsed(&printed), "{sql} printed as {printed}");
	}
}
