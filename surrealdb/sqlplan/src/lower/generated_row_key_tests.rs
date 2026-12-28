//! A row written to a table that defines no `id` is given one that increases as rows are written,
//! so that a read of the table returns the rows in the order they were inserted.

use surrealdb_expr::expr::Expr;
use surrealdb_types::ToSql;

use crate::catalog::MemoryCatalog;
use crate::lower::write::*;
use crate::{lower_pgsql_insert_select, pgsql_insert_needs_plan};

/// A catalog that says the table `keyless` defines no `id`, and describes `keyed` as a table that
/// does.
fn catalog() -> MemoryCatalog {
	MemoryCatalog::new().with_null_columns("keyed", &["n"]).with_generated_key("keyless")
}

fn lowered(sql: &str, catalog: &MemoryCatalog) -> Expr {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Insert(insert) = &stmts[0] else {
		panic!("expected an INSERT");
	};
	lower_pgsql_insert(insert, catalog).unwrap()
}

fn pg(sql: &str, catalog: &MemoryCatalog) -> String {
	lowered(sql, catalog).to_sql()
}

const KEY: &str = "<string> `rand`::uuid::v7()";

#[test]
fn every_row_of_an_insert_into_a_table_without_a_key_is_given_one() {
	let one = pg("INSERT INTO keyless (n) VALUES (1)", &catalog());
	assert_eq!(one.matches(KEY).count(), 1, "{one}");
	let many = pg("INSERT INTO keyless (n) VALUES (1), (2), (3)", &catalog());
	assert_eq!(many.matches(KEY).count(), 3, "{many}");
	let returning = pg("INSERT INTO keyless (n) VALUES (1), (2) RETURNING n", &catalog());
	assert_eq!(returning.matches(KEY).count(), 2, "{returning}");
}

#[test]
fn a_row_with_no_value_is_given_a_key_too() {
	let sql = pg("INSERT INTO keyless DEFAULT VALUES", &catalog());
	assert_eq!(sql.matches(KEY).count(), 1, "{sql}");
}

#[test]
fn a_row_written_with_a_key_keeps_it() {
	let sql = pg("INSERT INTO keyless (id, n) VALUES ('a', 1)", &catalog());
	assert!(!sql.contains("uuid::v7"), "{sql}");
}

#[test]
fn a_row_that_may_conflict_with_a_stored_one_is_written_without_a_key_of_its_own() {
	for sql in [
		"INSERT INTO keyless (n) VALUES (1) ON CONFLICT DO NOTHING",
		"INSERT INTO keyless (n) VALUES (1) ON CONFLICT (n) DO NOTHING",
		"INSERT INTO keyless (n) VALUES (1) ON CONFLICT (n) DO UPDATE SET n = 2",
	] {
		let lowered = pg(sql, &catalog());
		assert!(!lowered.contains("uuid::v7"), "{lowered}");
	}
}

#[test]
fn a_table_the_catalog_does_not_say_defines_no_id_is_written_as_listed() {
	let sql = pg("INSERT INTO keyed (n) VALUES (1), (2)", &catalog());
	assert!(!sql.contains("uuid::v7"), "{sql}");
	let sql = pg("INSERT INTO other (n) VALUES (1)", &catalog());
	assert!(!sql.contains("uuid::v7"), "{sql}");
	let sql = pg("INSERT INTO keyless (n) VALUES (1)", &MemoryCatalog::new());
	assert!(!sql.contains("uuid::v7"), "{sql}");
}

#[test]
fn a_table_named_with_its_schema_is_given_the_key_too() {
	let sql = pg("INSERT INTO public.keyless (n) VALUES (1)", &catalog());
	assert_eq!(sql.matches(KEY).count(), 1, "{sql}");
}

#[test]
fn a_mysql_insert_into_a_table_without_a_key_is_given_one() {
	let lower = |sql: &str| {
		let stmts = surrealdb_mysql::parse_statements(sql).unwrap();
		let surrealdb_mysql::ast::stmt::Statement::Insert(insert) = &stmts[0] else {
			panic!("expected an INSERT");
		};
		lower_mysql_insert(insert, &catalog()).unwrap().to_sql()
	};
	let plain = lower("INSERT INTO keyless (n) VALUES (1)");
	assert_eq!(plain.matches(KEY).count(), 1, "{plain}");
	for conflicting in [
		"INSERT IGNORE INTO keyless (n) VALUES (1)",
		"INSERT INTO keyless (n) VALUES (1) ON DUPLICATE KEY UPDATE n = 2",
	] {
		let sql = lower(conflicting);
		assert!(!sql.contains("uuid::v7"), "{conflicting}: {sql}");
	}
}

/// The entry that gives a row of a plan its key, as the debug form of the plan shows it.
const ROW_KEY: &str = "ObjectEntry { key: \"id\"";

/// The plan of the `INSERT ... SELECT` in `sql`, in the text of its debug form, in which the key
/// of a row is the entry `id` of the object the plan writes.
fn planned(sql: &str, catalog: &MemoryCatalog) -> String {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Insert(insert) = &stmts[0] else {
		panic!("expected an INSERT");
	};
	assert!(pgsql_insert_needs_plan(insert, catalog), "{sql}");
	format!("{:?}", lower_pgsql_insert_select(insert, catalog).unwrap())
}

#[test]
fn every_row_a_select_reads_is_given_a_key_when_the_table_has_none() {
	let plain = pg("INSERT INTO keyless (n) SELECT a FROM src", &catalog());
	assert_eq!(plain.matches(KEY).count(), 1, "{plain}");
	assert!(plain.contains(&format!("{KEY} AS id")), "{plain}");
	let filtered =
		pg("INSERT INTO keyless (n) SELECT a FROM src WHERE a > 1 RETURNING n", &catalog());
	assert_eq!(filtered.matches(KEY).count(), 1, "{filtered}");
	let star = pg("INSERT INTO keyless SELECT * FROM src", &catalog());
	assert_eq!(star.matches(KEY).count(), 1, "{star}");
	assert!(
		star.find('*').unwrap() < star.find("uuid::v7").unwrap(),
		"the key follows the `*`, so that it is the key of the row: {star}"
	);
}

#[test]
fn every_row_a_planned_select_reads_is_given_a_key_when_the_table_has_none() {
	for sql in [
		"INSERT INTO keyless (n) SELECT a FROM src ORDER BY a",
		"INSERT INTO keyless (n) SELECT a FROM src LIMIT 3",
		"INSERT INTO keyless (n) SELECT DISTINCT a FROM src",
		"INSERT INTO keyless (n) SELECT a FROM src UNION ALL SELECT a FROM other",
		"INSERT INTO keyless (n) SELECT 1",
	] {
		let plan = planned(sql, &catalog());
		assert_eq!(plan.matches(ROW_KEY).count(), 1, "{sql}: {plan}");
		assert!(plan.contains("rand::uuid::v7"), "{sql}: {plan}");
	}
	let plan =
		planned("INSERT INTO keyless (n) SELECT a FROM src ORDER BY a RETURNING n", &catalog());
	assert_eq!(plan.matches(ROW_KEY).count(), 1, "{plan}");
}

#[test]
fn a_row_a_select_reads_is_written_as_the_statement_says_when_it_has_a_key_of_its_own() {
	for sql in [
		"INSERT INTO keyless (id, n) SELECT a, b FROM src",
		"INSERT INTO keyless (n) SELECT a FROM src ON CONFLICT DO NOTHING",
		"INSERT INTO keyless (n) SELECT a FROM src ON CONFLICT (n) DO UPDATE SET n = 2",
		"INSERT INTO keyed (n) SELECT a FROM src",
		"INSERT INTO other (n) SELECT a FROM src",
	] {
		let lowered = pg(sql, &catalog());
		assert!(!lowered.contains("uuid::v7"), "{sql}: {lowered}");
	}
	for sql in [
		"INSERT INTO keyless (id, n) SELECT a, b FROM src ORDER BY a",
		"INSERT INTO keyless (n) SELECT a FROM src ORDER BY a ON CONFLICT DO NOTHING",
		"INSERT INTO keyless (n) SELECT a FROM src ORDER BY a ON CONFLICT (n) DO UPDATE SET n = 2",
		"INSERT INTO keyed (n) SELECT a FROM src ORDER BY a",
		"INSERT INTO other (n) SELECT a FROM src ORDER BY a",
	] {
		let plan = planned(sql, &catalog());
		assert!(!plan.contains("v7"), "{sql}: {plan}");
	}
}
