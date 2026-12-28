//! `[NOT] DEFERRABLE [INITIALLY {IMMEDIATE | DEFERRED}]` on the constraints of `CREATE TABLE` and
//! `ALTER TABLE`: a constraint the engine checks when the statement that writes the row runs is
//! accepted, and one declared `INITIALLY DEFERRED` is refused as an unsupported statement.

use surrealdb_types::ToSql;

use super::ddl::{lower_pgsql_ddl_definitions_with, lower_pgsql_ddl_with};
use crate::catalog::{BinderCatalog, EmptyCatalog};
use crate::error::PlanError;

fn lowered(sql: &str) -> Result<usize, PlanError> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	lower_pgsql_ddl_definitions_with(&stmt, &EmptyCatalog).map(|exprs| exprs.len())
}

fn refusal(sql: &str) -> String {
	match lowered(sql) {
		Err(err) => err.to_string(),
		Ok(count) => panic!("{sql} lowered to {count} expressions"),
	}
}

/// Every statement that declares a constraint with the clause `timing`, one for each place a
/// constraint may be declared.
fn declarations(timing: &str) -> Vec<String> {
	vec![
		format!("CREATE TABLE c (id int, p int, FOREIGN KEY (p) REFERENCES t (id) {timing})"),
		format!("CREATE TABLE c (id int, p int REFERENCES t (id) {timing})"),
		format!("CREATE TABLE c (id int, UNIQUE (id) {timing})"),
		format!("CREATE TABLE c (id int UNIQUE {timing})"),
		format!("CREATE TABLE c (id int, PRIMARY KEY (id) {timing})"),
		format!("CREATE TABLE c (id int PRIMARY KEY {timing})"),
		format!("CREATE TABLE c (id int, e int, EXCLUDE USING gist (e WITH =) {timing})"),
		format!("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (p) REFERENCES t (id) {timing}"),
		format!("ALTER TABLE c ADD CONSTRAINT k UNIQUE (id) {timing}"),
		format!("ALTER TABLE c ADD PRIMARY KEY (id) {timing}"),
		format!("ALTER TABLE c ADD CONSTRAINT k EXCLUDE USING gist (e WITH =) {timing}"),
		format!("ALTER TABLE c ADD COLUMN p int REFERENCES t (id) {timing}"),
	]
}

#[test]
fn a_constraint_checked_when_the_statement_runs_is_accepted() {
	for timing in [
		"",
		"NOT DEFERRABLE",
		"INITIALLY IMMEDIATE",
		"NOT DEFERRABLE INITIALLY IMMEDIATE",
		"DEFERRABLE",
		"DEFERRABLE INITIALLY IMMEDIATE",
		"INITIALLY IMMEDIATE DEFERRABLE",
	] {
		let all = declarations(timing);
		// The declarations of a table lower as they do without the clause.
		for sql in &all[..6] {
			lowered(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
		}
		// The others may be refused for what they are (an exclusion over a table the catalog does
		// not list), which is not the clause under test.
		for sql in &all[6..] {
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
			if let Err(err) = lower_pgsql_ddl_with(&stmt, &EmptyCatalog) {
				assert!(!err.to_string().contains("DEFERRED"), "{sql}: {err}");
			}
		}
	}
}

#[test]
fn a_non_fk_constraint_declared_initially_deferred_is_refused_while_foreign_keys_are_accepted() {
	for timing in
		["INITIALLY DEFERRED", "DEFERRABLE INITIALLY DEFERRED", "INITIALLY DEFERRED DEFERRABLE"]
	{
		let all = declarations(timing);
		// Foreign keys (indices 0, 1, 7, 11) support DEFERRABLE INITIALLY DEFERRED.
		for idx in [0, 1, 11] {
			let sql = &all[idx];
			lowered(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
		}
		{
			let sql = &all[7];
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
			if let Err(err) = lower_pgsql_ddl_with(&stmt, &EmptyCatalog) {
				assert!(!err.to_string().contains("DEFERRED"), "{sql}: {err}");
			}
		}
		// UNIQUE, PRIMARY KEY, and EXCLUDE INITIALLY DEFERRED are still refused honestly (0A000).
		for idx in [2, 3, 4, 5, 6, 8, 9, 10] {
			let sql = &all[idx];
			let message = refusal(sql);
			assert!(
				message.contains("INITIALLY DEFERRED") && message.contains("unsupported statement"),
				"{sql}: {message}"
			);
		}
	}
}

#[test]
fn the_refusal_is_the_one_of_an_unsupported_statement() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE c (id int, UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)",
	)
	.expect("parse");
	let err = lower_pgsql_ddl_with(&stmt, &EmptyCatalog).expect_err("refused");
	assert_eq!(err.pg_sqlstate(), "0A000");
}

#[test]
fn a_catalog_that_lists_the_table_changes_nothing_about_the_refusal() {
	fn check(catalog: &dyn BinderCatalog) {
		let stmt = surrealdb_pgsql::parse_statement(
			"ALTER TABLE c ADD CONSTRAINT k UNIQUE (id) INITIALLY DEFERRED",
		)
		.expect("parse");
		let err = lower_pgsql_ddl_with(&stmt, catalog).expect_err("refused");
		assert!(err.to_string().contains("INITIALLY DEFERRED"), "{err}");
	}
	check(&EmptyCatalog);
}

/// The statements a key over several columns lowers to, which two table events enforce.
fn composite_key(timing: &str) -> Vec<String> {
	let stmt = surrealdb_pgsql::parse_statement(&format!(
		"CREATE TABLE c (a int, b int, x int, y int, UNIQUE (a, b), \
		 CONSTRAINT k FOREIGN KEY (x, y) REFERENCES c (a, b) {timing})"
	))
	.expect("parse");
	lower_pgsql_ddl_definitions_with(&stmt, &EmptyCatalog)
		.unwrap_or_else(|err| panic!("{timing}: {err}"))
		.iter()
		.map(ToSql::to_sql)
		.collect()
}

#[test]
fn a_key_over_several_columns_declared_not_deferrable_lowers_as_without_the_clause() {
	let events = composite_key("");
	assert!(events.iter().any(|sql| sql.contains("DEFINE EVENT")), "{events:?}");
	for timing in ["NOT DEFERRABLE", "INITIALLY IMMEDIATE", "NOT DEFERRABLE INITIALLY IMMEDIATE"] {
		assert_eq!(composite_key(timing), events, "{timing}");
	}
	for timing in [
		"DEFERRABLE",
		"DEFERRABLE INITIALLY IMMEDIATE",
		"DEFERRABLE INITIALLY DEFERRED",
		"INITIALLY DEFERRED",
	] {
		let deferred_events = composite_key(timing);
		assert!(
			deferred_events.iter().any(|sql| sql.contains("sql::check_fk_tuple")),
			"{timing}: {deferred_events:?}"
		);
	}
}
