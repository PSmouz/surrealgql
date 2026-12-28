//! A parameter that is the whole offset of a window frame bound is described with the type
//! PostgreSQL 18 announces for it (`pg_prepared_statements.parameter_types` of the same
//! statement): `bigint` under `ROWS` and `GROUPS`, the type of the sort key under `RANGE`, and the
//! type any other use in the select gives it before that.

use crate::binder;
use crate::catalog::MemoryCatalog;
use crate::descriptor::SqlType;
use crate::dialect::DialectPolicy;

const COLUMNS: [(&str, SqlType); 15] = [
	("id", SqlType::Int4),
	("x", SqlType::Int4),
	("i2", SqlType::Int2),
	("i8", SqlType::Int8),
	("n", SqlType::Numeric),
	("f4", SqlType::Float4),
	("f8", SqlType::Float8),
	("d", SqlType::Date),
	("ts", SqlType::Timestamp),
	("tstz", SqlType::TimestampTz),
	("tm", SqlType::Time),
	("tmtz", SqlType::Timetz),
	("iv", SqlType::Interval),
	("s", SqlType::Text),
	("u", SqlType::Unknown),
];

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &COLUMNS.map(|(name, _)| name));
	for (name, ty) in COLUMNS {
		if ty != SqlType::Unknown {
			catalog.add_column_type("t", name, ty);
		}
	}
	catalog
}

fn described_pg(sql: &str) -> Vec<SqlType> {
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

#[test]
fn a_frame_offset_parameter_takes_the_type_of_its_frame_units() {
	use SqlType::{Int4, Int8};
	for (sql, expected) in [
		(
			"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t",
			Int8,
		),
		(
			"SELECT id, sum(x) OVER (ORDER BY id GROUPS BETWEEN $1 PRECEDING AND CURRENT ROW) \
			 FROM t",
			Int8,
		),
		(
			"SELECT id, sum(x) OVER (ORDER BY id RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t",
			Int4,
		),
		(
			"SELECT id, sum(x) OVER w FROM t \
			 WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW)",
			Int8,
		),
		(
			"SELECT id, sum(x) OVER w FROM t \
			 WINDOW w AS (ORDER BY id GROUPS BETWEEN $1 PRECEDING AND CURRENT ROW)",
			Int8,
		),
		(
			"SELECT id, sum(x) OVER w FROM t \
			 WINDOW w AS (ORDER BY id RANGE BETWEEN $1 PRECEDING AND CURRENT ROW)",
			Int4,
		),
		(
			"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW)",
			Int8,
		),
		(
			"SELECT id FROM t \
			 WINDOW w AS (ORDER BY id GROUPS BETWEEN $1 PRECEDING AND CURRENT ROW)",
			Int8,
		),
		(
			"SELECT id FROM t WINDOW w AS (ORDER BY id RANGE BETWEEN $1 PRECEDING AND CURRENT ROW)",
			Int4,
		),
		(
			"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND $1 FOLLOWING)",
			Int8,
		),
		("SELECT id FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)", Int8),
		("SELECT id, sum(x) OVER (ROWS $1 PRECEDING) FROM t", Int8),
		("SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) + 1 FROM t", Int8),
		("SELECT id FROM t ORDER BY sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)", Int8),
	] {
		assert_eq!(described_pg(sql), [expected], "{sql}");
	}
	assert_eq!(
		described_pg(
			"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING)"
		),
		[Int8, Int8]
	);
}

#[test]
fn a_range_frame_offset_parameter_takes_the_type_postgresql_derives_from_the_sort_key() {
	use SqlType::{Float8, Int2, Int4, Int8, Interval, Numeric, Unknown};
	for (key, expected) in [
		("i2", Int2),
		("i8", Int8),
		("n", Numeric),
		("f4", Float8),
		("f8", Float8),
		("d", Interval),
		("ts", Interval),
		("tstz", Interval),
		("tm", Interval),
		("tmtz", Interval),
		("iv", Interval),
		("id DESC", Int4),
		("id + 1", Int4),
		("id::int8", Int8),
		// PostgreSQL refuses a text key; a key of no known type is not guessed at.
		("s", Unknown),
		("u", Unknown),
		// PostgreSQL refuses an order of other than one key.
		("id, x", Unknown),
	] {
		let sql = format!("SELECT id FROM t WINDOW w AS (ORDER BY {key} RANGE $1 PRECEDING)");
		assert_eq!(described_pg(&sql), [expected], "{sql}");
	}
	for (sql, expected) in [
		("SELECT id FROM t WINDOW w AS (RANGE $1 PRECEDING)", vec![Unknown]),
		(
			"SELECT id, sum(x) OVER (w RANGE $1 PRECEDING) FROM t WINDOW w AS (ORDER BY ts)",
			vec![Interval],
		),
		(
			"SELECT id FROM t WINDOW w AS (ORDER BY n RANGE BETWEEN $1 PRECEDING AND $2 FOLLOWING)",
			vec![Numeric, Numeric],
		),
	] {
		assert_eq!(described_pg(sql), expected, "{sql}");
	}
}

#[test]
fn a_frame_offset_parameter_used_elsewhere_keeps_the_type_that_use_gives_it() {
	use SqlType::{Int2, Int4, Int8};
	for (sql, expected) in [
		("SELECT id FROM t WHERE x = $1 WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)", vec![Int4]),
		("SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), $1 + x FROM t", vec![Int4]),
		("SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t ORDER BY x + $1", vec![Int4]),
		("SELECT id FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING) LIMIT $1", vec![Int8]),
		(
			"SELECT id FROM t WHERE i2 = $2 WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)",
			vec![Int8, Int2],
		),
		// An offset that is an expression over a parameter leaves the parameter to the expression.
		("SELECT id FROM t WINDOW w AS (ORDER BY id ROWS $1 + 1 PRECEDING)", vec![Int4]),
		(
			"SELECT (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t LIMIT 1), $1 + x \
			 FROM t",
			vec![Int8],
		),
		(
			"WITH c AS (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) AS s FROM t) \
			 SELECT s FROM c",
			vec![Int8],
		),
		(
			"WITH c AS (SELECT id FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)) \
			 SELECT id FROM c",
			vec![Int8],
		),
	] {
		assert_eq!(described_pg(sql), expected, "{sql}");
	}
}

/// Each query of a set operation is typed in full, its frames last, before the query that follows
/// it, so the first query that uses a parameter gives it its type, as PostgreSQL 18 announces
/// (`pg_prepared_statements.parameter_types`).
#[test]
fn a_frame_offset_parameter_is_typed_by_its_operand_before_the_next_operand() {
	use SqlType::{Int2, Int4, Int8};
	let cases = [
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 UNION ALL SELECT x FROM t WHERE x = $1",
			Int8,
		),
		(
			"SELECT x FROM t WHERE i2 = $1 \
			 UNION ALL SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t",
			Int2,
		),
		(
			"SELECT x FROM t UNION ALL SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 UNION ALL SELECT x FROM t WHERE i2 = $1",
			Int8,
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 UNION ALL SELECT x FROM t WHERE i2 = $1 UNION ALL SELECT x FROM t WHERE x = $1",
			Int8,
		),
		(
			"SELECT sum(x) OVER (ORDER BY i2 RANGE $1 PRECEDING) FROM t \
			 UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t WHERE x = $1",
			Int2,
		),
		(
			"(SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t LIMIT 5) \
			 UNION ALL SELECT x FROM t WHERE x = $1",
			Int8,
		),
		// Within the parenthesised query, its WHERE clause types the parameter before its frame.
		(
			"(SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t WHERE x = $1 LIMIT 5) \
			 UNION ALL SELECT x FROM t WHERE i2 = $1",
			Int4,
		),
		(
			"(SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t UNION ALL SELECT x FROM t) \
			 UNION ALL SELECT x FROM t WHERE x = $1",
			Int8,
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 UNION ALL (SELECT x FROM t WHERE x = $1 LIMIT 3)",
			Int8,
		),
		(
			"(SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t) \
			 UNION ALL (SELECT x FROM t WHERE x = $1)",
			Int8,
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 INTERSECT SELECT x FROM t WHERE x = $1",
			Int8,
		),
		(
			"SELECT sum(x) OVER (ORDER BY id GROUPS $1 PRECEDING) FROM t \
			 EXCEPT SELECT x FROM t WHERE i2 = $1",
			Int8,
		),
		(
			"SELECT x FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING) \
			 UNION ALL SELECT x FROM t WHERE x = $1",
			Int8,
		),
		(
			"WITH c AS (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) AS s FROM t) \
			 SELECT s FROM c UNION ALL SELECT x FROM t WHERE x = $1",
			Int8,
		),
		(
			"SELECT x FROM t WHERE x = $1 UNION ALL \
			 (WITH c AS (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) AS s FROM t) \
			 SELECT s FROM c)",
			Int4,
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t WHERE x = $1 \
			 UNION ALL SELECT x FROM t WHERE i2 = $1",
			Int4,
		),
		// The derived tables of a query's FROM clause type a parameter before its frames do, and
		// before the next query.
		(
			"SELECT s.x FROM (SELECT x FROM t WHERE i2 = $1) s \
			 UNION ALL SELECT x FROM t WHERE x = $1",
			Int2,
		),
		(
			"SELECT s.x FROM (SELECT x FROM t WHERE i2 = $1) s \
			 WINDOW w AS (ORDER BY s.x ROWS $1 PRECEDING) UNION ALL SELECT x FROM t WHERE x = $1",
			Int2,
		),
	];
	let wrong: Vec<_> = cases
		.into_iter()
		.map(|(sql, expected)| (sql, described_pg(sql), vec![expected]))
		.filter(|(_, described, expected)| described != expected)
		.collect();
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

/// The `RANGE` frame of a lateral select list of no `FROM` clause, ordered by a column of the row
/// it extends, types its offset from that column, before the outer `WHERE` clause.
#[test]
fn a_lateral_range_frame_offset_takes_the_type_of_the_outer_sort_key() {
	use SqlType::{Int2, Interval};
	for (sql, expected) in [
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.i2 RANGE $1 PRECEDING)) s \
			 WHERE t.x = $1",
			vec![Int2],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.ts RANGE $1 PRECEDING)) s",
			vec![Interval],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.i2 RANGE BETWEEN $1 \
			 PRECEDING AND $2 FOLLOWING)) s WHERE t.x = $2 AND t.i8 = $1",
			vec![Int2, Int2],
		),
	] {
		assert_eq!(described_pg(sql), expected, "{sql}");
	}
}

/// The MySQL dialect describes a frame offset as it describes a parameter of no context.
#[test]
fn a_mysql_frame_offset_parameter_is_described_without_a_type() {
	for sql in [
		"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN ? PRECEDING AND CURRENT ROW) FROM t",
		"SELECT id, sum(x) OVER w FROM t \
		 WINDOW w AS (ORDER BY id ROWS BETWEEN ? PRECEDING AND CURRENT ROW)",
		"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN ? PRECEDING AND CURRENT ROW)",
		"SELECT id FROM t WINDOW w AS (ORDER BY id RANGE BETWEEN ? PRECEDING AND CURRENT ROW)",
	] {
		assert_eq!(described_my(sql), [SqlType::Unknown], "{sql}");
	}
}
