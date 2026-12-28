//! A value written to a column by a MySQL statement is read as the type of the column, as MySQL
//! reads what it assigns.

use surrealdb_types::ToSql;

use crate::SqlType;
use crate::catalog::{BinderCatalog, MemoryCatalog};
use crate::lower::write::*;

fn catalog(ty: SqlType) -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.add_write_type("t", "c", ty);
	catalog
}

fn insert(sql: &str, catalog: &dyn BinderCatalog) -> String {
	let stmts = surrealdb_mysql::parse_statements(sql).unwrap();
	let surrealdb_mysql::ast::stmt::Statement::Insert(insert) = &stmts[0] else {
		panic!("expected INSERT: {sql}");
	};
	lower_mysql_insert(insert, catalog).unwrap().to_sql()
}

fn update(sql: &str, catalog: &dyn BinderCatalog) -> String {
	let stmts = surrealdb_mysql::parse_statements(sql).unwrap();
	let surrealdb_mysql::ast::stmt::Statement::Update(update) = &stmts[0] else {
		panic!("expected UPDATE: {sql}");
	};
	lower_mysql_update(update, catalog).unwrap().to_sql()
}

#[test]
fn a_parameter_is_read_as_the_column_type_without_a_flag_of_untyped_parameters() {
	for (ty, cast) in [
		(SqlType::Int8, "<int> $_1"),
		(SqlType::UInt8, "<u64> $_1"),
		(SqlType::Numeric, "<decimal> $_1"),
		(SqlType::Float8, "<float> $_1"),
	] {
		let sql = insert("INSERT INTO t (id, c) VALUES (1, ?)", &catalog(ty));
		assert!(sql.contains(cast), "{ty:?}: {sql}");
		assert!(sql.contains("type::is_string($_1)"), "{ty:?}: {sql}");
		assert!(!sql.contains("sql_untyped_params"), "{ty:?}: {sql}");
	}
}

#[test]
fn the_numbers_zero_and_one_are_the_values_of_a_boolean_column() {
	let boolean = catalog(SqlType::Bool);
	for (value, expected) in [("1", "true"), ("0", "false"), ("'1'", "true"), ("'0'", "false")] {
		let sql = insert(&format!("INSERT INTO t (id, c) VALUES (1, {value})"), &boolean);
		assert!(sql.contains(&format!("VALUES (1, {expected})")), "{value}: {sql}");
	}
	let sql = insert("INSERT INTO t (id, c) VALUES (1, 2)", &boolean);
	assert!(
		sql.contains("VALUES (1, 2)"),
		"a number that is neither is left for the column to refuse: {sql}"
	);
	let sql = update("UPDATE t SET c = 1 WHERE id = 1", &boolean);
	assert!(sql.contains("c = true"), "{sql}");
}

#[test]
fn a_parameter_written_to_a_boolean_column_is_read_as_a_number_or_as_text() {
	let sql = insert("INSERT INTO t (id, c) VALUES (1, ?)", &catalog(SqlType::Bool));
	assert!(sql.contains("$_1 = 1"), "{sql}");
	assert!(sql.contains("$_1 = '1'"), "{sql}");
	assert!(sql.contains("$_1 = 0"), "{sql}");
	assert!(sql.contains("<bool> $_1"), "{sql}");
}

#[test]
fn a_text_literal_written_to_a_datetime_column_is_read_as_the_instant_it_spells() {
	for (ty, cast) in [(SqlType::Timestamp, "<timestamp>"), (SqlType::TimestampTz, "<datetime>")] {
		let sql =
			insert("INSERT INTO t (id, c) VALUES (1, '2025-01-01 10:20:30.123')", &catalog(ty));
		assert!(sql.contains(&format!("{cast} '2025-01-01T10:20:30.123Z'")), "{ty:?}: {sql}");
		let sql = insert("INSERT INTO t (id, c) VALUES (1, '2025-01-01')", &catalog(ty));
		assert!(sql.contains(&format!("{cast} '2025-01-01T00:00:00Z'")), "{ty:?}: {sql}");
	}
}

#[test]
fn a_text_literal_written_to_a_date_column_is_read_as_the_date_it_spells() {
	let sql = insert("INSERT INTO t (id, c) VALUES (1, '2025-01-01')", &catalog(SqlType::Date));
	assert!(sql.contains("<date> '2025-01-01'"), "{sql}");
}

#[test]
fn a_parameter_written_to_a_datetime_column_is_normalised_when_it_is_text() {
	let sql = insert("INSERT INTO t (id, c) VALUES (1, ?)", &catalog(SqlType::Timestamp));
	assert!(sql.contains("type::is_string($_1)"), "{sql}");
	assert!(sql.contains("string::replace($_1, ' ', 'T')"), "{sql}");
	assert!(sql.contains("<timestamp>"), "{sql}");
	let sql = insert("INSERT INTO t (id, c) VALUES (1, ?)", &catalog(SqlType::Date));
	assert!(sql.contains("<date> (IF string::matches($_1"), "{sql}");
	assert!(!sql.contains("string::replace"), "{sql}");
}

#[test]
fn a_value_that_is_neither_text_nor_a_parameter_is_written_as_it_is() {
	for ty in [SqlType::Bool, SqlType::Timestamp, SqlType::Date, SqlType::Numeric] {
		let sql = insert("INSERT INTO t (id, c) VALUES (1, NULL)", &catalog(ty));
		assert!(!sql.contains("type::is_string"), "{ty:?}: {sql}");
		let sql = insert("INSERT INTO t (id, c) VALUES (1, NOW())", &catalog(ty));
		assert!(!sql.contains("type::is_string($_1)"), "{ty:?}: {sql}");
	}
}

#[test]
fn a_datetime_written_to_a_date_column_is_written_as_its_date() {
	let date = catalog(SqlType::Date);
	for text in ["2025-01-01 10:20:30", "2025-01-01T10:20:30.5"] {
		let sql = insert(&format!("INSERT INTO t (id, c) VALUES (1, '{text}')"), &date);
		assert!(sql.contains("<date> '2025-01-01'"), "{text}: {sql}");
	}
	let sql = insert("INSERT INTO t (id, c) VALUES (1, ?)", &date);
	assert!(sql.contains("string::slice($_1, 0, 10)"), "{sql}");
}

#[test]
fn a_boolean_literal_written_to_an_integer_column_is_the_integer() {
	for ty in [SqlType::Int2, SqlType::Int4, SqlType::Int8] {
		let sql = insert("INSERT INTO t (id, c) VALUES (1, TRUE)", &catalog(ty));
		assert!(sql.contains("VALUES (1, 1)"), "{ty:?}: {sql}");
		let sql = insert("INSERT INTO t (id, c) VALUES (1, FALSE)", &catalog(ty));
		assert!(sql.contains("VALUES (1, 0)"), "{ty:?}: {sql}");
	}
}

#[test]
fn a_text_literal_written_to_a_time_column_is_read_as_the_interval_it_spells() {
	let time = catalog(SqlType::Interval);
	for text in ["14:37:36", "-838:59:59", "1 02:03:04", "2:3"] {
		let sql = insert(&format!("INSERT INTO t (id, c) VALUES (1, '{text}')"), &time);
		assert!(sql.contains(&format!("<interval> '{text}'")), "{text}: {sql}");
	}
	let sql = update("UPDATE t SET c = '01:02:03' WHERE id = 1", &time);
	assert!(sql.contains("c = <interval> '01:02:03'"), "{sql}");
}

#[test]
fn a_number_written_to_a_time_column_is_the_time_its_digits_spell() {
	let time = catalog(SqlType::Interval);
	for (number, text) in [("123456", "12:34:56"), ("5", "0:00:05"), ("8385959", "838:59:59")] {
		let sql = insert(&format!("INSERT INTO t (id, c) VALUES (1, {number})"), &time);
		assert!(sql.contains(&format!("<interval> '{text}'")), "{number}: {sql}");
	}
	// Digits that are no time, and a negative number, are left for the column to refuse.
	for number in ["123465", "126000", "8390000", "-123456"] {
		let sql = insert(&format!("INSERT INTO t (id, c) VALUES (1, {number})"), &time);
		assert!(sql.contains(&format!("VALUES (1, {number})")), "{number}: {sql}");
	}
}

#[test]
fn a_parameter_written_to_a_time_column_is_read_when_it_is_text() {
	let sql = insert("INSERT INTO t (id, c) VALUES (1, ?)", &catalog(SqlType::Interval));
	assert!(sql.contains("type::is_string($_1)"), "{sql}");
	assert!(sql.contains("<interval> $_1"), "{sql}");
}
