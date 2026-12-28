//! `LEFT JOIN LATERAL` and `CROSS JOIN LATERAL` over a MySQL derived table, the form of the
//! statements of drizzle's relational queries.

use surrealdb_mysql::ToMySql;

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::{binder, lower_bound_select};

fn lower(sql: &str) -> Result<(), PlanError> {
	let policy = DialectPolicy::mysql();
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parses");
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let catalog = MemoryCatalog::new();
	let bound = binder::mysql::bind_select(select, &catalog, &policy, None)?;
	lower_bound_select(&bound, &policy).map(|_| ())
}

#[test]
fn a_lateral_derived_table_over_the_row_to_its_left_lowers() {
	for sql in [
		"SELECT u.id, p.data FROM users u LEFT JOIN LATERAL (SELECT COALESCE(JSON_ARRAYAGG(JSON_ARRAY(x.id, x.content)), JSON_ARRAY()) AS data FROM posts x WHERE x.owner_id = u.id) p ON TRUE",
		"SELECT u.id, p.n FROM users u CROSS JOIN LATERAL (SELECT count(*) AS n FROM posts x WHERE x.owner_id = u.id) p",
		"SELECT u.id, p.n FROM users u, LATERAL (SELECT count(*) AS n FROM posts x WHERE x.owner_id = u.id) p",
		"SELECT u.id, p.data FROM users u LEFT JOIN LATERAL (SELECT JSON_ARRAYAGG(JSON_ARRAY(q.id)) AS data FROM (SELECT * FROM posts x WHERE x.owner_id = u.id LIMIT 1) q) p ON TRUE",
	] {
		lower(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
}

#[test]
fn a_lateral_keyword_that_no_subquery_follows_is_a_parse_error() {
	for sql in ["SELECT 1 FROM t LEFT JOIN LATERAL u ON TRUE", "SELECT 1 FROM t, LATERAL"] {
		assert!(surrealdb_mysql::parse_statements(sql).is_err(), "{sql}");
	}
}

#[test]
fn a_lateral_derived_table_is_printed_and_parsed_back() {
	let sql = "SELECT u.id FROM users AS u LEFT JOIN LATERAL (SELECT 1 AS n) AS p ON TRUE";
	let first = surrealdb_mysql::parse_statements(sql).expect("parses");
	let printed = first[0].to_mysql_string();
	assert!(printed.contains("LATERAL ("), "{printed}");
	let again = surrealdb_mysql::parse_statements(&printed).expect("the printed text parses");
	assert_eq!(first[0].to_mysql_string(), again[0].to_mysql_string());
}
