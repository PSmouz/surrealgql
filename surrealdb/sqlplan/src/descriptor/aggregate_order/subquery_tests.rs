//! A parameter in the sort key of an aggregate that sits in a subquery is described by the way the
//! key uses it, as it is where the aggregate is in the query itself: the type of the column the
//! key combines it with. The OIDs are those PostgreSQL 18.4 announces for the same statements.

use crate::binder;
use crate::catalog::MemoryCatalog;
use crate::descriptor::SqlType;
use crate::dialect::DialectPolicy;

/// `t`, `t8`, `tn`, `tt` and `tf`, each `(id integer, name text, rank)` with `rank` an integer, a
/// bigint, a numeric, a text and a double precision, and `ou(id integer, k integer, kk bigint)`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	for (table, rank) in [
		("t", SqlType::Int4),
		("t8", SqlType::Int8),
		("tn", SqlType::Numeric),
		("tt", SqlType::Text),
		("tf", SqlType::Float8),
	] {
		catalog = catalog
			.with_column_type(table, "id", SqlType::Int4)
			.with_column_type(table, "name", SqlType::Text)
			.with_column_type(table, "rank", rank);
	}
	catalog
		.with_column_type("ou", "id", SqlType::Int4)
		.with_column_type("ou", "k", SqlType::Int4)
		.with_column_type("ou", "kk", SqlType::Int8)
}

/// The OID of each parameter of `sql`, as the descriptor announces them.
fn announced(sql: &str) -> Vec<i32> {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters(&catalog)
		.param_types
		.iter()
		.map(|ty| ty.to_pg_oid())
		.collect()
}

/// The sort key adds to, subtracts from, multiplies or concatenates a column of an integer, a
/// bigint, a numeric, a double precision or a text type, and the parameters of the subquery are
/// numbered as the statement numbers them.
#[test]
fn a_parameter_in_the_sort_key_of_an_aggregate_in_a_subquery_has_the_type_of_the_column_it_is_combined_with()
 {
	for (sql, expected) in [
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t)", vec![23]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8)", vec![20]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM tn)", vec![1700]),
		("SELECT (SELECT array_agg(name ORDER BY rank || $1) FROM tt)", vec![25]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM tf)", vec![701]),
		("SELECT (SELECT array_agg(name ORDER BY $1 * rank DESC) FROM t)", vec![23]),
		("SELECT (SELECT string_agg(name, ',' ORDER BY rank - $1 NULLS FIRST) FROM t8)", vec![20]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1, id + $2) FROM t)", vec![23, 23]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $2) FROM t WHERE id > $1)", vec![23, 23]),
	] {
		assert_eq!(announced(sql), expected, "{sql}");
	}
}

/// A subquery inside a subquery, and a subquery that reads a column of the query around it: the
/// type of the sum is the wider of the two column types.
#[test]
fn a_parameter_in_the_sort_key_of_an_aggregate_in_a_subquery_of_a_subquery_or_a_correlated_one_has_the_type_of_the_column()
 {
	for (sql, expected) in [
		("SELECT (SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8))", vec![20]),
		("SELECT (SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM tn))", vec![1700]),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank + $1) FROM t WHERE t.id = ou.k) FROM ou",
			vec![23],
		),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank + ou.kk + $1) FROM t WHERE t.id = ou.k) FROM ou",
			vec![20],
		),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank + ou.kk + $1) FROM t8 WHERE t8.id = ou.k) FROM ou",
			vec![20],
		),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank * $1) FROM tn WHERE tn.id = ou.k) FROM ou",
			vec![1700],
		),
	] {
		assert_eq!(announced(sql), expected, "{sql}");
	}
}

/// The subquery is in a condition, a `HAVING`, a `LATERAL` item, a derived table or a common table
/// expression.
#[test]
fn a_parameter_in_the_sort_key_of_an_aggregate_in_a_subquery_in_any_clause_has_the_type_of_the_column()
 {
	for (sql, expected) in [
		(
			"SELECT k FROM ou WHERE (SELECT array_agg(name ORDER BY rank + $1) FROM t8) IS NOT NULL",
			vec![20],
		),
		(
			"SELECT k FROM ou WHERE EXISTS (SELECT 1 FROM t GROUP BY name HAVING array_agg(name ORDER BY rank + $1) IS NOT NULL)",
			vec![23],
		),
		(
			"SELECT k, x.a FROM ou, LATERAL (SELECT array_agg(name ORDER BY rank + ou.kk + $1) AS a FROM t) x",
			vec![20],
		),
		(
			"SELECT (SELECT x.a FROM (SELECT array_agg(name ORDER BY rank + $1) AS a FROM t8) x)",
			vec![20],
		),
		(
			"WITH c AS (SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8) AS a) SELECT a FROM c",
			vec![20],
		),
	] {
		assert_eq!(announced(sql), expected, "{sql}");
	}
}

/// A parameter that two subqueries use is described by the first use, as PostgreSQL describes it,
/// and the operands of a set operation hold their own subqueries.
#[test]
fn a_parameter_two_subqueries_use_has_the_type_of_the_first_use() {
	for (sql, expected) in [
		(
			"SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t), (SELECT array_agg(name ORDER BY rank + $1) FROM t8)",
			vec![23],
		),
		(
			"SELECT (SELECT count(*) FROM t8 WHERE rank > $1), (SELECT array_agg(name ORDER BY rank + $1) FROM t)",
			vec![20],
		),
		(
			"SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t UNION ALL SELECT array_agg(name ORDER BY rank + $1) FROM t)",
			vec![23],
		),
	] {
		assert_eq!(announced(sql), expected, "{sql}");
	}
}
