//! `||` with an array operand: the array function PostgreSQL resolves it to, in a read and in a
//! write.

use surrealdb_types::ToSql;

use crate::catalog::{BinderCatalog, MemoryCatalog};
use crate::dialect::DialectPolicy;
use crate::ir::{BoundBinaryOp, BoundExpr};
use crate::lower::write::lower_pgsql_update;
use crate::{PlanError, SqlType, binder};

const TEXTS: SqlType = SqlType::Array(&SqlType::Text);
const INTS: SqlType = SqlType::Array(&SqlType::Int4);
const JSONS: SqlType = SqlType::Array(&SqlType::Json);

/// A table `t` with a column of each type under test.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &["id", "tags", "nums", "docs", "name"]);
	catalog.add_column_type("t", "tags", TEXTS);
	catalog.add_column_type("t", "nums", INTS);
	catalog.add_column_type("t", "docs", JSONS);
	catalog.add_column_type("t", "name", SqlType::Text);
	catalog
}

/// The first projected expression of `sql`, bound.
fn bound_target(sql: &str, catalog: &dyn BinderCatalog) -> Result<BoundExpr, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	binder::pgsql::bind_select(select, catalog, &DialectPolicy::postgres(), None)
		.map(|bound| bound.targets[0].expr.clone())
}

/// The name of the function the projected `||` of `sql` is bound to, `None` when it stays the
/// concatenation of text.
fn function_of(sql: &str, catalog: &dyn BinderCatalog) -> Option<String> {
	let target = bound_target(sql, catalog).unwrap();
	if let BoundExpr::FunctionCall {
		name,
		..
	} = &target
	{
		return Some(name.clone());
	}
	assert!(
		matches!(
			target,
			BoundExpr::Binary {
				op: BoundBinaryOp::Concat,
				..
			}
		),
		"{sql}: {target:?}"
	);
	None
}

fn pg_update(sql: &str, catalog: &dyn BinderCatalog) -> Result<String, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Update(update) = &stmts[0] else {
		panic!("expected UPDATE");
	};
	lower_pgsql_update(update, catalog).map(|statement| statement.to_sql())
}

#[test]
fn two_arrays_are_joined_with_array_cat() {
	let catalog = catalog();
	for sql in [
		"SELECT tags || tags FROM t",
		"SELECT t.tags || t.tags FROM t",
		"SELECT docs || docs FROM t",
		"SELECT nums || $1::int[] FROM t",
		"SELECT $1::int[] || nums FROM t",
		"SELECT tags || (SELECT tags FROM t LIMIT 1) FROM t",
	] {
		assert_eq!(function_of(sql, &catalog).as_deref(), Some("array_cat"), "{sql}");
	}
}

#[test]
fn an_element_is_appended_or_prepended() {
	let catalog = catalog();
	for (sql, function) in [
		("SELECT tags || $1::text FROM t", "array_append"),
		("SELECT nums || 4 FROM t", "array_append"),
		("SELECT $1::text || tags FROM t", "array_prepend"),
		("SELECT 0 || nums FROM t", "array_prepend"),
	] {
		assert_eq!(function_of(sql, &catalog).as_deref(), Some(function), "{sql}");
	}
}

#[test]
fn a_parameter_the_client_left_open_beside_an_array_is_an_array() {
	let catalog = catalog();
	for sql in
		["SELECT tags || $1 FROM t", "SELECT $1 || tags FROM t", "SELECT tags || NULL FROM t"]
	{
		assert_eq!(function_of(sql, &catalog).as_deref(), Some("array_cat"), "{sql}");
	}
}

#[test]
fn the_parameter_of_an_array_concatenation_is_the_array_of_the_column() {
	let catalog = catalog();
	for (sql, expected) in [
		("SELECT tags || $1 FROM t", TEXTS),
		("SELECT $1 || nums FROM t", INTS),
		("SELECT docs || $1 FROM t", JSONS),
		("SELECT array_cat(tags, $1) FROM t", TEXTS),
	] {
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		let bound =
			binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None).unwrap();
		assert_eq!(bound.describe_parameters(&catalog).param_types, vec![expected], "{sql}");
	}
}

#[test]
fn the_concatenation_of_text_stays_the_concatenation_of_text() {
	let catalog = catalog();
	for sql in [
		"SELECT name || name FROM t",
		"SELECT name || 'x' FROM t",
		"SELECT 'x' || name FROM t",
		"SELECT $1 || $2 FROM t",
		"SELECT name || id FROM t",
	] {
		assert_eq!(function_of(sql, &catalog), None, "{sql}");
	}
}

#[test]
fn operands_no_operator_takes_are_refused() {
	let catalog = catalog();
	for (sql, message) in [
		("SELECT tags || 1 FROM t", "text[] || integer"),
		("SELECT 1 || tags FROM t", "integer || text[]"),
		("SELECT tags || nums FROM t", "text[] || integer[]"),
		("SELECT nums || $1::text FROM t", "integer[] || text"),
	] {
		assert_eq!(
			bound_target(sql, &catalog).unwrap_err(),
			PlanError::UndefinedOperator(message.to_owned()),
			"{sql}"
		);
	}
}

#[test]
fn a_text_literal_beside_an_array_is_refused() {
	let catalog = catalog();
	for sql in ["SELECT tags || '{x}' FROM t", "SELECT '{x}' || tags FROM t"] {
		assert!(
			matches!(bound_target(sql, &catalog), Err(PlanError::UnsupportedExpression(_))),
			"{sql}"
		);
	}
}

#[test]
fn an_update_joins_the_arrays_it_reads() {
	let catalog = catalog();
	for (sql, function) in [
		("UPDATE t SET tags = tags || $1 WHERE id = 1", "array::concat"),
		("UPDATE t SET tags = t.tags || $1 WHERE id = 1", "array::concat"),
		("UPDATE t SET tags = public.t.tags || $1 WHERE id = 1", "array::concat"),
		("UPDATE t SET docs = docs || $1 WHERE id = 1", "array::concat"),
		("UPDATE t SET tags = $1 || tags WHERE id = 1", "array::concat"),
		("UPDATE t SET tags = tags || tags WHERE id = 1", "array::concat"),
		("UPDATE t SET tags = tags || $1::text WHERE id = 1", "array::push"),
		("UPDATE t SET nums = nums || 4 WHERE id = 1", "array::push"),
		("UPDATE t SET tags = $1::text || tags WHERE id = 1", "array::prepend"),
	] {
		let lowered = pg_update(sql, &catalog).unwrap();
		assert!(lowered.contains(function), "{sql}: {lowered}");
		assert!(!lowered.contains("string::concat"), "{sql}: {lowered}");
	}
}

#[test]
fn an_update_refuses_what_a_read_refuses_and_the_concatenation_of_text() {
	let catalog = catalog();
	for (sql, expected) in [
		(
			"UPDATE t SET tags = tags || '{x}' WHERE id = 1",
			PlanError::UnsupportedExpression(
				"the || operator over a text literal beside an array: pass the array as a parameter"
					.to_owned(),
			),
		),
		(
			"UPDATE t SET tags = tags || 1 WHERE id = 1",
			PlanError::UndefinedOperator("text[] || integer".to_owned()),
		),
	] {
		assert_eq!(pg_update(sql, &catalog).unwrap_err(), expected, "{sql}");
	}
	let text_concat = pg_update("UPDATE t SET name = name || 'x' WHERE id = 1", &catalog).unwrap();
	assert!(text_concat.contains("string::concat"), "{text_concat}");
}

const INT4_OID: i32 = 23;
const INT8_OID: i32 = 20;
const TEXT_OID: i32 = 25;
const NUMERIC_OID: i32 = 1700;
const INT4_ARRAY_OID: i32 = 1007;
const TEXT_ARRAY_OID: i32 = 1009;

/// The function a read and a write call for the same `||`, each lowered with the types the client
/// declared for its parameters.
fn read_and_write_functions(
	column: &str,
	left_is_column: bool,
	oids: &[i32],
) -> (Option<String>, String) {
	let catalog = catalog().with_parameter_types(oids);
	let (select, update) = if left_is_column {
		(
			format!("SELECT {column} || $1 FROM t"),
			format!("UPDATE t SET {column} = {column} || $1 WHERE id = 1"),
		)
	} else {
		(
			format!("SELECT $1 || {column} FROM t"),
			format!("UPDATE t SET {column} = $1 || {column} WHERE id = 1"),
		)
	};
	(function_of(&select, &catalog), pg_update(&update, &catalog).unwrap())
}

#[test]
fn a_declared_parameter_chooses_the_function_of_a_write_as_it_does_of_a_read() {
	// (column, declared parameter type, `column || $1`, `$1 || column`)
	for (column, oid, appended, prepended) in [
		("nums", INT4_OID, "array_append", "array_prepend"),
		("nums", INT8_OID, "array_append", "array_prepend"),
		("nums", NUMERIC_OID, "array_append", "array_prepend"),
		("tags", TEXT_OID, "array_append", "array_prepend"),
		("nums", INT4_ARRAY_OID, "array_cat", "array_cat"),
		("tags", TEXT_ARRAY_OID, "array_cat", "array_cat"),
		// A parameter the client left to the server takes the type of the array opposite it.
		("nums", 0, "array_cat", "array_cat"),
		("tags", 0, "array_cat", "array_cat"),
	] {
		for (left_is_column, expected) in [(true, appended), (false, prepended)] {
			let (read, write) = read_and_write_functions(column, left_is_column, &[oid]);
			assert_eq!(read.as_deref(), Some(expected), "{column} {oid} {left_is_column}");
			let in_write = match expected {
				"array_append" => "array::push",
				"array_prepend" => "array::prepend",
				_ => "array::concat",
			};
			assert!(write.contains(in_write), "{column} {oid} {left_is_column}: {write}");
		}
	}
}

#[test]
fn an_update_with_a_declared_parameter_no_operator_takes_is_refused_as_a_read_is() {
	for (sql, oids, message) in [
		("UPDATE t SET nums = nums || $1 WHERE id = 1", [TEXT_OID], "integer[] || text"),
		("UPDATE t SET tags = tags || $1 WHERE id = 1", [INT4_OID], "text[] || integer"),
		("UPDATE t SET nums = $1 || nums WHERE id = 1", [TEXT_ARRAY_OID], "text[] || integer[]"),
	] {
		let catalog = catalog().with_parameter_types(&oids);
		assert_eq!(
			pg_update(sql, &catalog).unwrap_err(),
			PlanError::UndefinedOperator(message.to_owned()),
			"{sql}"
		);
		let select = sql
			.replace("UPDATE t SET nums = ", "SELECT ")
			.replace("UPDATE t SET tags = ", "SELECT ")
			.replace(" WHERE id = 1", " FROM t");
		assert_eq!(
			bound_target(&select, &catalog).unwrap_err(),
			PlanError::UndefinedOperator(message.to_owned()),
			"{select}"
		);
	}
}

#[test]
fn a_catalog_that_declares_no_parameter_reads_a_parameter_as_open_in_a_write() {
	// Nothing is said of the parameters, as when a statement is lowered to run with no type
	// declared: the parameter takes the type of the array opposite it.
	let catalog = catalog();
	for sql in [
		"UPDATE t SET nums = nums || $1 WHERE id = 1",
		"UPDATE t SET nums = $1 || nums WHERE id = 1",
	] {
		assert!(pg_update(sql, &catalog).unwrap().contains("array::concat"), "{sql}");
	}
}

#[test]
fn a_staged_catalog_answers_for_the_parameters_of_the_catalog_it_wraps() {
	use crate::{ParameterType, StagedCatalog};

	let declared = catalog().with_parameter_types(&[INT4_OID]);
	let staged = StagedCatalog::new(&declared);
	assert_eq!(staged.parameter_type(1), Some(ParameterType::Declared(INT4_OID)));
	assert_eq!(staged.parameter_type(2), Some(ParameterType::Unspecified));
	let silent = catalog();
	assert_eq!(StagedCatalog::new(&silent).parameter_type(1), None);
	let lowered = pg_update("UPDATE t SET nums = nums || $1 WHERE id = 1", &staged).unwrap();
	assert!(lowered.contains("array::push"), "{lowered}");
}
