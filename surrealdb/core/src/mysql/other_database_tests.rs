use surrealdb_sqlplan::MemoryCatalog;

use super::{lower_statements, parse};
use crate::dbs::Capabilities;
use crate::syn::ParserConfig;

fn lower(sql: &str, catalog: &MemoryCatalog) -> anyhow::Result<usize> {
	let stmts = parse(sql)?;
	let lowered = lower_statements(
		&stmts,
		catalog,
		&Capabilities::default(),
		&ParserConfig::default(),
		true,
		None,
		None,
		false,
	)?;
	Ok(lowered.len())
}

/// Each statement names a table or view of the database `other`.
const OTHER_DATABASE: &[&str] = &[
	"ALTER TABLE other.t ADD COLUMN c INT",
	"CREATE INDEX i ON other.t (c)",
	"DROP INDEX i ON other.t",
	"CREATE VIEW other.v AS SELECT c FROM t",
	"CREATE VIEW v AS SELECT c FROM other.t",
	"DROP VIEW other.v",
];

#[test]
fn a_table_of_another_database_is_refused() {
	let catalog = MemoryCatalog::new().with_database("app");
	for sql in OTHER_DATABASE {
		let err = lower(sql, &catalog).expect_err(sql);
		assert!(
			err.to_string().contains("cross-database queries not supported: other."),
			"{sql}: {err}"
		);
	}
}

#[test]
fn a_table_of_the_current_database_is_accepted() {
	let catalog = MemoryCatalog::new().with_database("app");
	for sql in OTHER_DATABASE {
		let sql = sql.replace("other.", "app.");
		assert_eq!(lower(&sql, &catalog).expect(&sql), 1, "{sql}");
	}
	assert_eq!(lower("ALTER TABLE t ADD COLUMN c INT", &catalog).expect("unqualified"), 1);
}

#[test]
fn every_name_is_accepted_when_the_catalog_has_no_current_database() {
	let catalog = MemoryCatalog::new();
	for sql in OTHER_DATABASE {
		assert_eq!(lower(sql, &catalog).expect(sql), 1, "{sql}");
	}
}

fn other_database(
	sql: &str,
	current: Option<&str>,
) -> anyhow::Result<Option<super::OtherDatabase>> {
	super::other_database_of(&parse(sql)?, current)
}

fn named(name: &str, drop_if_exists: bool, dropped: Option<&str>) -> Option<super::OtherDatabase> {
	Some(super::OtherDatabase {
		name: name.to_owned(),
		drop_if_exists,
		dropped: dropped.map(str::to_owned),
		rows_of: None,
		tables: Vec::new(),
		truncates: false,
	})
}

fn rows(name: &str, first: &str, tables: &[&str]) -> Option<super::OtherDatabase> {
	Some(super::OtherDatabase {
		name: name.to_owned(),
		drop_if_exists: false,
		dropped: None,
		rows_of: Some(first.to_owned()),
		tables: tables.iter().map(|table| (*table).to_owned()).collect(),
		truncates: false,
	})
}

fn truncation(name: &str, table: &str) -> Option<super::OtherDatabase> {
	rows(name, table, &["t"]).map(|rows| super::OtherDatabase {
		truncates: true,
		..rows
	})
}

#[test]
fn a_create_or_drop_table_of_another_database_runs_in_it() {
	let cases = [
		("CREATE TABLE other.t (a INT)", named("other", false, None)),
		("CREATE TABLE `other`.`t` (a INT)", named("other", false, None)),
		("DROP TABLE other.t", named("other", false, Some("other.t"))),
		("DROP TABLE IF EXISTS other.t", named("other", true, Some("other.t"))),
		("DROP TABLE other.a, other.b", named("other", false, Some("other.a,other.b"))),
	];
	for (sql, expected) in cases {
		assert_eq!(other_database(sql, Some("app")).expect(sql), expected, "{sql}");
	}
}

#[test]
fn a_table_of_the_current_database_stays_in_it() {
	for sql in [
		"CREATE TABLE t (a INT)",
		"CREATE TABLE app.t (a INT)",
		"CREATE TABLE APP.t (a INT)",
		"DROP TABLE IF EXISTS app.t, t",
		"SELECT 1",
	] {
		assert_eq!(other_database(sql, Some("app")).expect(sql), None, "{sql}");
	}
	// With no database selected there is none to tell the others from.
	assert_eq!(other_database("CREATE TABLE other.t (a INT)", None).expect("no database"), None);
}

#[test]
fn tables_of_several_databases_are_refused() {
	for sql in [
		"DROP TABLE other.a, third.b",
		"DROP TABLE other.a, b",
		"DROP TABLE a, other.b",
		"DROP TABLE IF EXISTS other.a, app.b",
	] {
		let err = other_database(sql, Some("app")).expect_err(sql);
		assert!(err.to_string().contains("tables in several databases"), "{sql}: {err}");
	}
}

#[test]
fn a_table_of_another_database_is_the_only_statement_of_its_request() {
	for sql in [
		"CREATE TABLE other.t (a INT); SELECT 1",
		"SELECT 1; DROP TABLE other.t",
		"DROP TABLE other.a; DROP TABLE other.b",
	] {
		let err = other_database(sql, Some("app")).expect_err(sql);
		assert!(err.to_string().contains("a request of several statements"), "{sql}: {err}");
	}
}

#[test]
fn a_statement_over_rows_of_another_database_runs_in_it() {
	let cases = [
		("SELECT * FROM other.t", rows("other", "other.t", &["t"])),
		(
			"SELECT a FROM other.t AS x JOIN other.u ON x.a = u.a",
			rows("other", "other.t", &["t", "u"]),
		),
		("SELECT 1 FROM t JOIN other.u ON 1 = 1", rows("other", "other.u", &["u"])),
		("INSERT INTO other.t (a) VALUES (1)", rows("other", "other.t", &["t"])),
		("UPDATE other.t SET a = 1", rows("other", "other.t", &["t"])),
		("DELETE FROM `other`.`t` WHERE a = 1", rows("other", "other.t", &["t"])),
		("TRUNCATE TABLE other.t", truncation("other", "other.t")),
	];
	for (sql, expected) in cases {
		assert_eq!(other_database(sql, Some("app")).expect(sql), expected, "{sql}");
	}
}

#[test]
fn a_statement_over_rows_of_the_current_database_stays_in_it() {
	for sql in [
		"SELECT * FROM t",
		"SELECT * FROM app.t",
		"SELECT * FROM APP.t JOIN u ON 1 = 1",
		// The connection's own catalogs are no database.
		"SELECT * FROM information_schema.tables",
		"SELECT * FROM INFORMATION_SCHEMA.COLUMNS WHERE table_name = 't'",
		"SELECT * FROM information_schema.files",
		"SELECT * FROM performance_schema.threads",
		"SELECT (SELECT max(a) FROM other.t)",
		"INSERT INTO app.t (a) VALUES (1)",
		"UPDATE t SET a = 1",
		"DELETE FROM t",
		"TRUNCATE TABLE t",
		"REPLACE INTO other.t (a) VALUES (1)",
	] {
		assert_eq!(other_database(sql, Some("app")).expect(sql), None, "{sql}");
	}
	assert_eq!(other_database("SELECT * FROM other.t", None).expect("no database"), None);
}

#[test]
fn a_statement_over_rows_of_another_database_is_the_only_statement_of_its_request() {
	for sql in ["SELECT * FROM other.t; SELECT 1", "SELECT 1; DELETE FROM other.t"] {
		let err = other_database(sql, Some("app")).expect_err(sql);
		assert!(err.to_string().contains("a request of several statements"), "{sql}: {err}");
	}
}

fn lower_in_other(sql: &str) -> anyhow::Result<usize> {
	let catalog = MemoryCatalog::new().with_database("other");
	let stmts = parse(sql)?;
	let lowered = lower_statements(
		&stmts,
		&catalog,
		&Capabilities::default(),
		&ParserConfig::default(),
		true,
		None,
		None,
		true,
	)?;
	Ok(lowered.len())
}

#[test]
fn a_statement_in_another_database_names_every_table_with_it() {
	for sql in [
		"SELECT * FROM other.t",
		"SELECT * FROM other.t JOIN other.u ON t.a = u.a",
		"SELECT * FROM other.t WHERE a IN (SELECT a FROM other.u)",
		"SELECT * FROM (SELECT a FROM other.t) AS d",
		"INSERT INTO other.t (a) VALUES (1)",
		"INSERT INTO other.t (a) SELECT a FROM other.u",
		"UPDATE other.t SET a = 1 WHERE a = 2",
		"DELETE FROM other.t WHERE a = 1",
		"TRUNCATE TABLE other.t",
	] {
		assert_eq!(lower_in_other(sql).expect(sql), 1, "{sql}");
	}
}

#[test]
fn a_table_named_without_its_database_is_refused_in_another_database() {
	for sql in [
		"SELECT * FROM t",
		"SELECT * FROM other.t JOIN u ON t.a = u.a",
		"SELECT * FROM other.t WHERE a IN (SELECT a FROM u)",
		"SELECT * FROM (SELECT a FROM u) AS d JOIN other.t ON 1 = 1",
		"INSERT INTO other.t (a) SELECT a FROM u",
		"INSERT INTO t (a) VALUES (1)",
		"TRUNCATE TABLE t",
	] {
		let err = lower_in_other(sql).expect_err(sql);
		assert!(err.to_string().contains("names every table with its database"), "{sql}: {err}");
	}
}

#[test]
fn a_table_of_a_third_database_and_the_catalogs_are_refused_in_another_database() {
	for sql in [
		"SELECT * FROM other.t JOIN third.u ON t.a = u.a",
		"SELECT * FROM information_schema.tables",
		"SELECT * FROM other.t JOIN information_schema.columns ON 1 = 1",
	] {
		let err = lower_in_other(sql).expect_err(sql);
		assert!(err.to_string().contains("cross-database queries not supported"), "{sql}: {err}");
	}
	for sql in ["SELECT DATABASE() FROM other.t", "SELECT * FROM other.t WHERE SCHEMA() = 'x'"] {
		let err = lower_in_other(sql).expect_err(sql);
		assert!(err.to_string().contains("other than the connection's"), "{sql}: {err}");
	}
}
