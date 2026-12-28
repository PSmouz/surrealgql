//! A parameter that a query of a `WITH` clause uses is typed by that query before the select that
//! holds the clause, as PostgreSQL 18 announces it (`pg_prepared_statements.parameter_types` of
//! the same statement): it analyses each query of a `WITH` clause in full, in the order they are
//! written, before any other clause of the select or write the clause belongs to.

use crate::binder;
use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
use crate::descriptor::SqlType;
use crate::descriptor::pgsql::PgWriteAnalysis;
use crate::dialect::DialectPolicy;

/// `t(id int4, x int4, i2 int2, i8 int8, s text)`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.add_table(
		TableSchema::new(
			"t",
			vec![
				ColumnInfo::new("id", 0).with_type("int4"),
				ColumnInfo::new("x", 1).with_type("int4"),
				ColumnInfo::new("i2", 2).with_type("int2"),
				ColumnInfo::new("i8", 3).with_type("int8"),
				ColumnInfo::new("s", 4).with_type("text"),
			],
		)
		.with_schema("public"),
	);
	catalog
}

fn described_select(sql: &str) -> Vec<SqlType> {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("{sql}: expected SELECT");
	};
	binder::pgsql::bind_top_select(select, &catalog, &DialectPolicy::postgres())
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters(&catalog)
		.param_types
}

fn described_write(sql: &str) -> Vec<SqlType> {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	PgWriteAnalysis::new(&stmts[0])
		.unwrap_or_else(|| panic!("{sql}: not a write"))
		.describe(&catalog, &[])
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.parameters
		.param_types
}

fn described_my(sql: &str) -> Vec<SqlType> {
	let catalog = catalog();
	let policy = DialectPolicy::mysql();
	let stmts = surrealdb_mysql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("{sql}: expected SELECT");
	};
	binder::mysql::bind_select(select, &catalog, &policy, None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters_with(&catalog, &policy)
		.param_types
}

/// The statements whose description differs from `expected`, as
/// `(statement, described, expected)`.
fn wrong(
	cases: Vec<(&'static str, Vec<SqlType>)>,
	describe: fn(&str) -> Vec<SqlType>,
) -> Vec<(&'static str, Vec<SqlType>, Vec<SqlType>)> {
	cases
		.into_iter()
		.map(|(sql, expected)| (sql, describe(sql), expected))
		.filter(|(_, described, expected)| described != expected)
		.collect()
}

#[test]
fn a_parameter_of_a_with_query_is_typed_by_that_query_before_the_select() {
	use SqlType::{Int2, Int4, Int8};
	let cases = vec![
		// The frame of a query of the clause types the parameter before the outer select uses it.
		(
			"WITH c AS (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t) \
			 SELECT * FROM c, t WHERE t.x = $1",
			vec![Int8],
		),
		(
			"WITH c AS (SELECT id, sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) AS w FROM t) \
			 SELECT id + $1 FROM c",
			vec![Int8],
		),
		(
			"WITH c AS (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t) \
			 SELECT x FROM t WHERE x = $1",
			vec![Int8],
		),
		(
			"WITH c AS (SELECT id, sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) AS w FROM t \
			 WHERE x = $2) SELECT id FROM c WHERE id = $2 AND w = $1",
			vec![Int8, Int4],
		),
		// Any clause of the query types it, not only its frames.
		("WITH c AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM c WHERE x = $1", vec![Int2]),
		("WITH c AS (SELECT x FROM t WHERE i2 = $1) SELECT x + $1 FROM c", vec![Int2]),
		("WITH c AS (SELECT x FROM t LIMIT $1) SELECT x FROM c WHERE x = $1", vec![Int8]),
		// A query nothing refers to is typed as well.
		("WITH c AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM t WHERE x = $1", vec![Int2]),
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) \
			 SELECT (SELECT count(*) FROM c) FROM t WHERE x = $1",
			vec![Int2],
		),
		(
			"WITH RECURSIVE c AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM t WHERE x = $1",
			vec![Int2],
		),
		// The queries are typed in the order they are written, each before the next.
		(
			"WITH a AS (SELECT x FROM t WHERE i2 = $1), b AS (SELECT x FROM a WHERE x = $2) \
			 SELECT b.x FROM b, t WHERE t.id = $1 AND t.i8 = $2",
			vec![Int2, Int4],
		),
		(
			"WITH a AS (SELECT x FROM t WHERE i2 = $1), b AS (SELECT x FROM a WHERE x = $1) \
			 SELECT 1",
			vec![Int2],
		),
		(
			"WITH a AS (SELECT x FROM t WHERE i8 = $2), \
			 b AS (SELECT a.x FROM a, t WHERE a.x = $1 AND t.i2 = $2) SELECT x FROM b",
			vec![Int4, Int8],
		),
		(
			"WITH a AS (SELECT x FROM t WHERE x = $1), b AS (SELECT x FROM t WHERE i2 = $1) \
			 SELECT x FROM b",
			vec![Int4],
		),
		(
			"WITH RECURSIVE a AS (SELECT x FROM t WHERE x = $1), \
			 b AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM b",
			vec![Int4],
		),
		// A query of the clause of a query of the clause is typed before that query.
		(
			"WITH c AS (WITH d AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM d WHERE x = $2) \
			 SELECT c.x FROM c, t WHERE t.i8 = $2 AND t.id = $1",
			vec![Int2, Int4],
		),
		(
			"WITH c AS (WITH d AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM d) \
			 SELECT x FROM c WHERE x = $1",
			vec![Int2],
		),
		(
			"WITH c AS (WITH d AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM t WHERE i8 = $1) \
			 SELECT x FROM c",
			vec![Int2],
		),
		// A set operation types each query in full before the next, the clause of a query with
		// the query.
		(
			"SELECT x FROM t WHERE x = $1 UNION ALL \
			 (WITH c AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM c)",
			vec![Int4],
		),
		(
			"(WITH c AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM c) UNION ALL \
			 SELECT x FROM t WHERE x = $1",
			vec![Int2],
		),
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) SELECT x FROM t WHERE x = $1 UNION ALL \
			 SELECT x FROM c",
			vec![Int2],
		),
		// A parameter the outer select alone uses is typed by it.
		("WITH c AS (SELECT x FROM t) SELECT x FROM c WHERE x = $1", vec![Int4]),
		(
			"WITH c AS (SELECT x, i2 FROM t) SELECT x FROM c WHERE i2 = $1 AND x = $2",
			vec![Int2, Int4],
		),
	];
	let wrong = wrong(cases, described_select);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

#[test]
fn a_parameter_of_the_with_query_of_a_write_is_typed_by_that_query_before_the_write() {
	use SqlType::{Int2, Int4};
	let cases = vec![
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) INSERT INTO t (x) SELECT x FROM c \
			 WHERE x = $1",
			vec![Int2],
		),
		("WITH c AS (SELECT x FROM t WHERE i2 = $1) INSERT INTO t (i8) VALUES ($1)", vec![Int2]),
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) INSERT INTO t (x, i8) VALUES ($2, $1) \
			 RETURNING id + $2",
			vec![Int2, Int4],
		),
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) UPDATE t SET i8 = $1 \
			 WHERE x IN (SELECT x FROM c)",
			vec![Int2],
		),
		// The condition of an update types a parameter before the values it assigns.
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) UPDATE t SET i8 = $2 \
			 WHERE x = $1 AND id = $2",
			vec![Int2, Int4],
		),
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) UPDATE t SET i8 = 1 FROM c WHERE t.x = $1",
			vec![Int2],
		),
		("WITH c AS (SELECT x FROM t WHERE i2 = $1) DELETE FROM t WHERE x = $1", vec![Int2]),
		(
			"WITH c AS (SELECT x FROM t WHERE i2 = $1) DELETE FROM t USING c WHERE t.x = $1 \
			 RETURNING t.i8 + $1",
			vec![Int2],
		),
	];
	let wrong = wrong(cases, described_write);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

/// A MySQL placeholder stands for one parameter of its own each time it is written, so no two
/// clauses type the same parameter and the order the queries are typed in gives each the type
/// of its one use.
#[test]
fn a_mysql_parameter_of_a_with_query_is_typed_by_its_use() {
	use SqlType::{Int2, Int4, Int8};
	let cases = vec![
		("WITH c AS (SELECT x FROM t WHERE i2 = ?) SELECT x FROM c WHERE x = ?", vec![Int2, Int4]),
		("WITH c AS (SELECT x FROM t WHERE i2 = ?) SELECT x FROM t WHERE i8 = ?", vec![Int2, Int8]),
		(
			"WITH a AS (SELECT x FROM t WHERE i2 = ?), b AS (SELECT x FROM a WHERE x = ?) \
			 SELECT x FROM b WHERE x = ?",
			vec![Int2, Int4, Int4],
		),
	];
	let wrong = wrong(cases, described_my);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}
