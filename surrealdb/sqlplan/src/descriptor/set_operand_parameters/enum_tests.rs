//! A parameter of any query of a set operation that is compared with a column holding the labels
//! of a named enum is described as that enum, as it is in a query without a set operation: the
//! enum identity of the parameters of the operands is the descriptor's, with their scalar types.

use crate::binder;
use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::SqlType;
use crate::dialect::DialectPolicy;

const MOOD: u32 = 7;

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_enums(vec![EnumType::declared(
		"mood",
		MOOD,
		&["sad".to_owned(), "ok".to_owned(), "happy".to_owned()],
	)]);
	catalog.add_table(
		TableSchema::new(
			"t",
			vec![ColumnInfo::new("id", 0).with_type("int8"), ColumnInfo::new("mood", 1)],
		)
		.with_schema("public"),
	);
	catalog.with_enum_column(
		"t",
		"mood",
		EnumColumn {
			reference: EnumRef::Named("mood".to_owned()),
			shape: EnumShape::Scalar,
		},
	)
}

/// The enum of each parameter of `sql`, as the descriptor reports them.
fn enum_params(sql: &str) -> Vec<Option<u32>> {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let bound = binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
	bound.describe_parameters(&catalog).enum_params
}

#[test]
fn a_query_without_a_set_operation_describes_its_enum_parameter() {
	assert_eq!(enum_params("SELECT mood FROM t WHERE mood = $1"), [Some(MOOD)]);
}

#[test]
fn the_parameter_of_an_operand_is_described_as_the_enum() {
	for sql in [
		"SELECT mood FROM t UNION SELECT mood FROM t WHERE mood = $1",
		"SELECT mood FROM t WHERE mood = $1 UNION SELECT mood FROM t",
		"SELECT mood FROM t UNION ALL SELECT mood FROM t UNION ALL SELECT mood FROM t WHERE mood = $1",
		"SELECT mood FROM t INTERSECT SELECT mood FROM t WHERE mood <> $1",
		"SELECT mood FROM t EXCEPT SELECT mood FROM t WHERE mood IS NOT NULL AND mood = $1",
	] {
		assert_eq!(enum_params(sql), [Some(MOOD)], "{sql}");
	}
}

#[test]
fn the_parameter_of_a_group_is_described_as_the_enum() {
	for sql in [
		"(SELECT mood FROM t) UNION ALL (SELECT mood FROM t WHERE mood = $1)",
		"((SELECT mood FROM t WHERE mood = $1) UNION ALL (SELECT mood FROM t)) ORDER BY 1",
		"(SELECT mood FROM t UNION SELECT mood FROM t WHERE mood = $1 LIMIT 5) UNION SELECT mood \
		 FROM t",
		"((SELECT mood FROM t) UNION ALL ((SELECT mood FROM t WHERE mood = $1) UNION ALL SELECT \
		 mood FROM t)) UNION SELECT mood FROM t",
	] {
		assert_eq!(enum_params(sql), [Some(MOOD)], "{sql}");
	}
}

#[test]
fn every_parameter_of_a_list_or_a_range_in_an_operand_is_described_as_the_enum() {
	for sql in [
		"SELECT mood FROM t UNION SELECT mood FROM t WHERE mood IN ($1, $2)",
		"SELECT mood FROM t UNION SELECT mood FROM t WHERE mood BETWEEN $1 AND $2",
	] {
		assert_eq!(enum_params(sql), [Some(MOOD), Some(MOOD)], "{sql}");
	}
}

#[test]
fn the_parameters_of_different_operands_keep_their_own_types() {
	assert_eq!(
		enum_params("SELECT mood FROM t WHERE id = $1 UNION SELECT mood FROM t WHERE mood = $2"),
		[None, Some(MOOD)]
	);
	assert_eq!(
		enum_params("SELECT id FROM t WHERE mood = $1 UNION SELECT id FROM t WHERE id = $2"),
		[Some(MOOD), None]
	);
}

#[test]
fn a_query_that_has_no_enum_parameter_describes_none() {
	assert!(enum_params("SELECT id FROM t UNION SELECT id FROM t WHERE id = $1").is_empty());
	assert!(
		enum_params("(SELECT mood FROM t) UNION ALL (SELECT mood FROM t WHERE mood IS NULL)")
			.is_empty()
	);
}

#[test]
fn the_scalar_types_are_described_as_before() {
	let catalog = catalog();
	let sql = "SELECT mood FROM t WHERE id = $1 UNION SELECT mood FROM t WHERE mood = $2";
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let bound =
		binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None).unwrap();
	let described = bound.describe_parameters(&catalog);
	assert_eq!(described.param_types.len(), 2);
	assert_eq!(described.param_types[0], SqlType::Int8);
}
