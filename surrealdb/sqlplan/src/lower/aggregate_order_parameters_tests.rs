//! The parameters in the sort keys of the aggregates that have an `ORDER BY` inside the call are
//! typed by how the keys use them, as the parameters of any other clause are.

use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
use crate::descriptor::SqlType;
use crate::dialect::DialectPolicy;
use crate::ir::BoundSelect;

/// `t(id integer, name text, rank integer)`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.add_table(
		TableSchema::new(
			"t",
			vec![
				ColumnInfo::new("id", 0).with_type("int4"),
				ColumnInfo::new("name", 1).with_type("text"),
				ColumnInfo::new("rank", 2).with_type("int4"),
			],
		)
		.with_schema("public"),
	);
	catalog
}

fn bind(sql: &str, catalog: &MemoryCatalog) -> BoundSelect {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn described(sql: &str) -> Vec<SqlType> {
	let catalog = catalog();
	bind(sql, &catalog).describe_parameters(&catalog).param_types
}

#[test]
fn a_parameter_in_a_sort_key_of_an_aggregate_is_typed_by_its_use() {
	for sql in [
		"SELECT array_agg(name ORDER BY rank + $1) FROM t",
		"SELECT array_agg(name ORDER BY rank * $1 DESC) FROM t",
		"SELECT array_agg(name ORDER BY $1 + rank) FROM t",
		"SELECT string_agg(name, ',' ORDER BY rank - $1 NULLS FIRST) FROM t",
		"SELECT json_agg(name ORDER BY abs(rank + $1)) FROM t",
		"SELECT name, array_agg(id ORDER BY rank + $1) FROM t GROUP BY name",
		"SELECT name FROM t GROUP BY name HAVING array_agg(id ORDER BY rank + $1) IS NOT NULL",
		"SELECT sum(rank ORDER BY rank + $1) FROM t",
	] {
		assert_eq!(described(sql), [SqlType::Int4], "{sql}");
	}
}

#[test]
fn a_parameter_in_a_sort_key_is_typed_as_one_in_the_order_by_of_the_query_is() {
	assert_eq!(described("SELECT name FROM t ORDER BY rank + $1"), [SqlType::Int4]);
	assert_eq!(described("SELECT array_agg(name ORDER BY rank + $1) FROM t"), [SqlType::Int4]);
}

#[test]
fn the_parameters_of_the_keys_and_of_the_rest_of_the_select_are_all_described() {
	assert_eq!(
		described("SELECT array_agg(name ORDER BY rank + $2) FROM t WHERE id > $1"),
		[SqlType::Int4, SqlType::Int4]
	);
	assert_eq!(
		described("SELECT array_agg(name ORDER BY rank + $1, name || $3) FROM t WHERE id = $2"),
		[SqlType::Int4, SqlType::Int4, SqlType::Text]
	);
	assert_eq!(
		described(
			"SELECT sum(rank ORDER BY rank + $1) FILTER (WHERE rank > $2) FROM t WHERE id > $3"
		),
		[SqlType::Int4, SqlType::Int4, SqlType::Int4]
	);
}

#[test]
fn a_parameter_in_a_sort_key_of_a_derived_table_or_a_common_table_expression_is_typed() {
	for sql in [
		"SELECT * FROM (SELECT array_agg(name ORDER BY rank + $1) AS a FROM t) AS s",
		"WITH c AS (SELECT array_agg(name ORDER BY rank + $1) AS a FROM t) SELECT a FROM c",
		"WITH c AS (WITH d AS (SELECT array_agg(name ORDER BY rank + $1) AS a FROM t) SELECT a FROM d) SELECT a FROM c",
	] {
		assert_eq!(described(sql), [SqlType::Int4], "{sql}");
	}
}

#[test]
fn a_sort_key_that_holds_a_parameter_is_a_select_with_parameters() {
	let catalog = catalog();
	assert!(bind("SELECT array_agg(name ORDER BY rank + $1) FROM t", &catalog).has_params());
	assert!(
		bind("SELECT sum(rank ORDER BY rank + $1) FILTER (WHERE rank > 0) FROM t", &catalog)
			.has_params()
	);
	assert!(!bind("SELECT array_agg(name ORDER BY rank + 1) FROM t", &catalog).has_params());
	assert!(!bind("SELECT array_agg(name ORDER BY rank) FROM t", &catalog).has_params());
}
