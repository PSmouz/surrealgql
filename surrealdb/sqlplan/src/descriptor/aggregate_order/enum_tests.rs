//! A parameter in the sort key of an aggregate that is compared with a column holding the labels
//! of a named enum is described as that enum, as it is in any clause of the select: in the keys
//! of the select, of its common table expressions and of its derived tables.

use crate::binder;
use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::SqlType;
use crate::dialect::DialectPolicy;

const MOOD: u32 = 7;

/// `t(id int8, name text, mood mood)`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_enums(vec![EnumType::declared(
		"mood",
		MOOD,
		&["sad".to_owned(), "ok".to_owned(), "happy".to_owned()],
	)]);
	catalog.add_table(
		TableSchema::new(
			"t",
			vec![
				ColumnInfo::new("id", 0).with_type("int8"),
				ColumnInfo::new("name", 1).with_type("text"),
				ColumnInfo::new("mood", 2),
			],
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

fn described(sql: &str) -> crate::descriptor::ParameterDescriptor {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters(&catalog)
}

/// The enum of each parameter of `sql`, as the descriptor reports them.
fn enum_params(sql: &str) -> Vec<Option<u32>> {
	described(sql).enum_params
}

#[test]
fn a_parameter_in_the_sort_key_of_an_aggregate_is_described_as_the_enum() {
	for sql in [
		"SELECT array_agg(name ORDER BY mood = $1) FROM t",
		"SELECT array_agg(name ORDER BY $1 = mood DESC) FROM t",
		"SELECT array_agg(name ORDER BY mood <> $1 NULLS FIRST) FROM t",
		"SELECT string_agg(name, ',' ORDER BY mood = $1) FROM t",
		"SELECT json_agg(name ORDER BY id, mood = $1) FROM t",
		"SELECT id, array_agg(name ORDER BY mood = $1) FROM t GROUP BY id",
		"SELECT id FROM t GROUP BY id HAVING array_agg(name ORDER BY mood = $1) IS NOT NULL",
		"SELECT id FROM t GROUP BY id ORDER BY array_agg(name ORDER BY mood = $1)",
	] {
		assert_eq!(enum_params(sql), [Some(MOOD)], "{sql}");
	}
}

#[test]
fn every_parameter_of_a_list_or_a_range_in_a_sort_key_is_described_as_the_enum() {
	assert_eq!(
		enum_params("SELECT array_agg(name ORDER BY mood IN ($1, $2)) FROM t"),
		[Some(MOOD), Some(MOOD)]
	);
	assert_eq!(
		enum_params("SELECT array_agg(name ORDER BY mood BETWEEN $1 AND $2) FROM t"),
		[Some(MOOD), Some(MOOD)]
	);
}

#[test]
fn a_parameter_in_the_sort_key_of_an_aggregate_of_a_common_table_expression_is_described() {
	for sql in [
		"WITH c AS (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) SELECT a FROM c",
		"WITH c AS (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t), d AS (SELECT a FROM c) \
		 SELECT a FROM d",
		"WITH c AS (SELECT id FROM t), d AS (SELECT array_agg(name ORDER BY mood = $1) AS a FROM \
		 t) SELECT a FROM d",
		"WITH c AS (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) SELECT array_agg(name \
		 ORDER BY id) FROM t, c",
	] {
		assert_eq!(enum_params(sql), [Some(MOOD)], "{sql}");
	}
}

#[test]
fn a_parameter_in_the_sort_key_of_an_aggregate_of_a_derived_table_is_described() {
	for sql in [
		"SELECT a FROM (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) AS s",
		"SELECT a FROM (SELECT a FROM (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) AS \
		 s1) AS s2",
		"SELECT s.a FROM (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) AS s JOIN t ON \
		 true",
		"SELECT s.a FROM t JOIN (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) AS s ON \
		 true",
		"WITH c AS (SELECT a FROM (SELECT array_agg(name ORDER BY mood = $1) AS a FROM t) AS s) \
		 SELECT a FROM c",
	] {
		assert_eq!(enum_params(sql), [Some(MOOD)], "{sql}");
	}
}

#[test]
fn the_parameters_of_the_keys_and_of_the_clauses_each_keep_their_own_enum() {
	assert_eq!(
		enum_params("SELECT array_agg(name ORDER BY mood = $2) FROM t WHERE mood = $1"),
		[Some(MOOD), Some(MOOD)]
	);
	assert_eq!(
		enum_params("SELECT array_agg(name ORDER BY mood = $1) FROM t WHERE id = $2"),
		[Some(MOOD), None]
	);
	assert_eq!(
		enum_params("SELECT array_agg(name ORDER BY id + $1) FROM t WHERE mood = $2"),
		[None, Some(MOOD)]
	);
}

#[test]
fn a_parameter_in_a_sort_key_that_is_not_compared_with_an_enum_is_not_described_as_one() {
	assert!(enum_params("SELECT array_agg(name ORDER BY id + $1) FROM t").is_empty());
	assert!(enum_params("SELECT array_agg(name ORDER BY mood IS NULL) FROM t").is_empty());
	assert!(
		enum_params("SELECT a FROM (SELECT array_agg(name ORDER BY id = $1) AS a FROM t) AS s")
			.is_empty()
	);
	assert!(
		enum_params(
			"WITH c AS (SELECT array_agg(name ORDER BY id = $1) AS a FROM t) SELECT a FROM c"
		)
		.is_empty()
	);
}

#[test]
fn the_scalar_types_of_the_parameters_are_described_as_before() {
	let described = described("SELECT array_agg(name ORDER BY id + $1, mood = $2) FROM t");
	assert_eq!(described.param_types.len(), 2);
	assert_eq!(described.param_types[0], SqlType::Int8);
	assert_eq!(described.enum_params, [None, Some(MOOD)]);
}
