//! `CREATE DATABASE` and `DROP DATABASE`: the statements PostgreSQL's CreatedbStmt and DropdbStmt
//! accept, the ones it rejects, and the printing of both.

use surrealdb_pgsql::ast::stmt::{CreateDatabaseStmt, DropDatabaseStmt, Statement};
use surrealdb_pgsql::{ToPgSql, parse_statement};

fn create_db(sql: &str) -> CreateDatabaseStmt {
	let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	if let Statement::CreateDatabase(create) = stmt {
		create
	} else {
		panic!("'{sql}' is not a CREATE DATABASE")
	}
}

fn drop_db(sql: &str) -> DropDatabaseStmt {
	let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	if let Statement::DropDatabase(drop) = stmt {
		drop
	} else {
		panic!("'{sql}' is not a DROP DATABASE")
	}
}

fn options(create: &CreateDatabaseStmt) -> Vec<(&str, Option<&str>)> {
	create.options.iter().map(|o| (o.name.as_str(), o.value.as_deref())).collect()
}

/// A statement prints as text that parses back to the same statement, and printing that is
/// stable.
fn assert_roundtrip(sql: &str) {
	let mut first = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	let printed = first.to_pgsql_string();
	let mut second = parse_statement(&printed)
		.unwrap_or_else(|e| panic!("failed to reparse '{printed}' (from '{sql}'): {e}"));
	assert_eq!(printed, second.to_pgsql_string(), "printing is not stable for '{sql}'");
	first.normalize_spans();
	second.normalize_spans();
	assert_eq!(first, second, "'{sql}' does not print as itself: '{printed}'");
}

#[test]
fn create_database_names_one_database() {
	let stmt = create_db("CREATE DATABASE tests");
	assert_eq!(stmt.name, "tests");
	assert!(stmt.options.is_empty());

	// An unquoted name folds to lower case, a quoted one is kept as written.
	assert_eq!(create_db("CREATE DATABASE Tests").name, "tests");
	assert_eq!(
		create_db(r#"CREATE DATABASE "tests-migrate-db-pull-postgresql-shadowdb""#).name,
		"tests-migrate-db-pull-postgresql-shadowdb"
	);
	assert_eq!(create_db(r#"CREATE DATABASE "Mixed Case""#).name, "Mixed Case");
	assert_eq!(create_db("CREATE DATABASE tests;").name, "tests");
	assert_roundtrip("CREATE DATABASE tests");
	assert_roundtrip(r#"CREATE DATABASE "tests-migrate-db-pull-postgresql-shadowdb""#);
	assert_roundtrip(r#"CREATE DATABASE "say ""hi""""#);
}

#[test]
fn create_database_reads_its_options_in_order() {
	let stmt = create_db(
		"CREATE DATABASE d WITH OWNER = alice ENCODING 'UTF8' CONNECTION LIMIT 5 TEMPLATE DEFAULT",
	);
	assert_eq!(
		options(&stmt),
		vec![
			("owner", Some("alice")),
			("encoding", Some("UTF8")),
			("connection limit", Some("5")),
			("template", None),
		]
	);

	// WITH is optional, and so is the equals sign.
	assert_eq!(
		options(&create_db("CREATE DATABASE d ENCODING = 'LATIN1'")),
		[("encoding", Some("LATIN1"))]
	);
	assert_eq!(
		options(&create_db("CREATE DATABASE d WITH is_template true")),
		[("is_template", Some("true"))]
	);
	assert_roundtrip("CREATE DATABASE d WITH OWNER = alice ENCODING 'UTF8' CONNECTION LIMIT 5");
	assert_roundtrip("CREATE DATABASE d TEMPLATE DEFAULT");
}

#[test]
fn drop_database_names_one_database() {
	let stmt = drop_db("DROP DATABASE tests");
	assert_eq!(stmt.name, "tests");
	assert!(!stmt.if_exists);
	assert!(!stmt.force);

	let stmt = drop_db(r#"DROP DATABASE IF EXISTS "tests-migrate-shadowdb";"#);
	assert_eq!(stmt.name, "tests-migrate-shadowdb");
	assert!(stmt.if_exists);
	assert!(!stmt.force);

	for sql in [
		"DROP DATABASE tests WITH (FORCE)",
		"DROP DATABASE tests (FORCE)",
		"DROP DATABASE IF EXISTS tests WITH (FORCE)",
		"DROP DATABASE tests WITH (FORCE, FORCE)",
	] {
		assert!(drop_db(sql).force, "{sql}");
	}
	assert_roundtrip("DROP DATABASE tests");
	assert_roundtrip(r#"DROP DATABASE IF EXISTS "tests-migrate-shadowdb""#);
	assert_roundtrip("DROP DATABASE IF EXISTS tests WITH (FORCE)");
}

#[test]
fn the_database_statements_print_in_the_form_postgresql_reads() {
	let print = |sql: &str| parse_statement(sql).expect("parse").to_pgsql_string();
	assert_eq!(print("create database Tests"), "CREATE DATABASE tests");
	assert_eq!(print("CREATE DATABASE \"A-b\""), "CREATE DATABASE \"A-b\"");
	assert_eq!(
		print("CREATE DATABASE d WITH ENCODING 'UTF8' TEMPLATE DEFAULT"),
		"CREATE DATABASE d WITH ENCODING 'UTF8' TEMPLATE DEFAULT"
	);
	assert_eq!(print("drop database if exists d"), "DROP DATABASE IF EXISTS d");
	assert_eq!(print("DROP DATABASE d (FORCE)"), "DROP DATABASE d WITH (FORCE)");
}

#[test]
fn what_postgresql_rejects_is_rejected() {
	for sql in [
		// There is no IF NOT EXISTS on a database.
		"CREATE DATABASE IF NOT EXISTS d",
		// A database is neither temporary nor replaced.
		"CREATE TEMP DATABASE d",
		"CREATE TEMPORARY DATABASE d",
		"CREATE OR REPLACE DATABASE d",
		"CREATE DATABASE",
		"CREATE DATABASE a.b",
		"CREATE DATABASE d ENCODING",
		"CREATE DATABASE d ENCODING ()",
		"CREATE DATABASE d,",
		"DROP DATABASE",
		"DROP DATABASE IF d",
		"DROP DATABASE IF EXISTS",
		"DROP DATABASE a, b",
		"DROP DATABASE a.b",
		"DROP DATABASE d CASCADE",
		"DROP DATABASE d RESTRICT",
		"DROP DATABASE d WITH",
		"DROP DATABASE d WITH ()",
		"DROP DATABASE d WITH (FORCE",
		"DROP DATABASE d WITH (FORCE,)",
		"DROP DATABASE d WITH (OTHER)",
	] {
		assert!(parse_statement(sql).is_err(), "'{sql}' should not parse");
	}
}
