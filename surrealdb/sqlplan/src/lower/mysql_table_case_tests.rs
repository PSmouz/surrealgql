//! The spelling of the table a MySQL query names.

use crate::catalog::{BinderCatalog, MemoryCatalog};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;

fn plan(sql: &str, catalog: &dyn BinderCatalog) -> Result<String, PlanError> {
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::bind_and_lower_mysql(select, catalog, &DialectPolicy::mysql())
		.map(|plan| format!("{plan:?}"))
}

#[test]
fn a_table_is_read_as_it_is_written() {
	let catalog = MemoryCatalog::new().with_database("app");
	for sql in [
		"SELECT id FROM Usr",
		"SELECT id FROM `Usr`",
		"SELECT Usr.id FROM Usr",
		"SELECT u.id FROM Usr AS u",
		"SELECT id FROM app.Usr",
		"SELECT id FROM APP.Usr",
		"SELECT a.id FROM Usr a JOIN Usr b ON a.id = b.id",
	] {
		let plan = plan(sql, &catalog).expect(sql);
		assert!(plan.contains("\"Usr\""), "{sql}: {plan}");
		assert!(!plan.contains("\"usr\""), "{sql}: {plan}");
	}
}

#[test]
fn a_table_written_in_another_case_is_another_table() {
	let catalog = MemoryCatalog::new();
	let one = plan("SELECT id FROM usr", &catalog).expect("lowers");
	let other = plan("SELECT id FROM USR", &catalog).expect("lowers");
	assert!(one.contains("\"usr\"") && !one.contains("\"USR\""), "{one}");
	assert!(other.contains("\"USR\"") && !other.contains("\"usr\""), "{other}");
}

#[test]
fn the_catalog_of_information_schema_is_read_in_any_case() {
	let catalog = MemoryCatalog::new().with_database("app");
	for sql in [
		"SELECT table_name FROM information_schema.tables",
		"SELECT table_name FROM INFORMATION_SCHEMA.TABLES",
		"SELECT table_name FROM Information_Schema.Tables",
	] {
		plan(sql, &catalog).expect(sql);
	}
}
