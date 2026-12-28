//! A parameter that is the whole offset of a frame bound is typed with the window that holds it,
//! wherever PostgreSQL accepts that window function: the select list, `ORDER BY` and
//! `DISTINCT ON`, at any depth of the expression. PostgreSQL analyses the windows of a select one
//! after the other, each in full with its frame offsets last, the windows of the `WINDOW` clause
//! first and then those written inline in the order the select list,
//! `ORDER BY` and `DISTINCT ON` are analysed, so the frame of one window types a parameter before
//! the keys of the windows that follow it. Each expected type is the one PostgreSQL 18 announces
//! for the same statement (`pg_prepared_statements.parameter_types`).

use crate::binder;
use crate::catalog::MemoryCatalog;
use crate::descriptor::SqlType;
use crate::dialect::DialectPolicy;

const COLUMNS: [(&str, SqlType); 5] = [
	("id", SqlType::Int4),
	("x", SqlType::Int4),
	("ts", SqlType::Timestamp),
	("f8", SqlType::Float8),
	("s", SqlType::Text),
];

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &COLUMNS.map(|(name, _)| name));
	for (name, ty) in COLUMNS {
		catalog.add_column_type("t", name, ty);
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

fn check(cases: &[(&str, &[SqlType])]) {
	let wrong: Vec<String> = cases
		.iter()
		.filter_map(|(sql, expected)| {
			let described = described_pg(sql);
			(described != *expected)
				.then(|| format!("{sql}\n  described {described:?}, expected {expected:?}"))
		})
		.collect();
	assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_frame_offset_of_a_window_function_in_distinct_on_is_typed() {
	use SqlType::{Float8, Int4, Int8, Interval, Text};
	check(&[
		("SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id FROM t", &[Int8]),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id GROUPS BETWEEN CURRENT ROW AND \
			 $1 FOLLOWING)) id FROM t",
			&[Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS BETWEEN $1 PRECEDING AND \
			 $2 FOLLOWING)) id FROM t",
			&[Int8, Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY ts RANGE $1 PRECEDING)) id FROM t",
			&[Interval],
		),
		("SELECT DISTINCT ON (sum(x) OVER (ORDER BY f8 RANGE $1 PRECEDING)) id FROM t", &[Float8]),
		(
			"SELECT DISTINCT ON (coalesce(sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), 0)) id \
			 FROM t",
			&[Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id FROM t \
			 ORDER BY sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), id",
			&[Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $2 PRECEDING)) id FROM t LIMIT $1",
			&[Int8, Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id FROM t \
			 WHERE s = $2",
			&[Int8, Text],
		),
		// The condition is analysed before the windows.
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id FROM t \
			 WHERE id = $1",
			&[Int4],
		),
		// A query described in full where it stands: a common table expression, a derived table
		// and the first operand of a set operation.
		(
			"WITH c AS (SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id \
			 FROM t) SELECT id FROM c WHERE id = $1",
			&[Int8],
		),
		(
			"SELECT id FROM (SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id \
			 FROM t) d WHERE d.id = $1",
			&[Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id FROM t \
			 UNION ALL SELECT id FROM t WHERE id = $1",
			&[Int8],
		),
	]);
}

#[test]
fn a_frame_offset_of_a_window_function_nested_in_an_expression_is_typed() {
	use SqlType::Int8;
	check(&[
		(
			"SELECT CASE WHEN id > 0 THEN sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) END FROM t",
			&[Int8],
		),
		("SELECT DISTINCT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t", &[Int8]),
		("SELECT id FROM t ORDER BY sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)", &[Int8]),
		// The window function of a subquery is typed when the subquery is described.
		(
			"SELECT (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t LIMIT 1) FROM t",
			&[Int8],
		),
		(
			"SELECT DISTINCT ON ((SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 LIMIT 1)) id FROM t",
			&[Int8],
		),
		(
			"SELECT id FROM t WHERE id = (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) \
			 FROM t LIMIT 1)",
			&[Int8],
		),
		(
			"SELECT id FROM t WHERE EXISTS (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t)",
			&[Int8],
		),
	]);
}

#[test]
fn the_frame_of_a_window_types_a_parameter_before_the_windows_that_follow_it() {
	use SqlType::{Int4, Int8, Interval};
	check(&[
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), sum(x) OVER (PARTITION BY $1 + x) \
			 FROM t",
			&[Int8],
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), sum(x) OVER (ORDER BY $1 + x) \
			 FROM t",
			&[Int8],
		),
		(
			"SELECT sum(x) OVER (PARTITION BY $1 + x), sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) \
			 FROM t",
			&[Int4],
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), \
			 sum(x) OVER (PARTITION BY $1 + x ORDER BY ts RANGE $2 PRECEDING) FROM t",
			&[Int8, Interval],
		),
		// An offset that is an expression is typed by the expression, where its window stands.
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 + 1 PRECEDING), \
			 sum(x) OVER (ORDER BY ts RANGE $2 PRECEDING) FROM t",
			&[Int4, Interval],
		),
		// The windows of the WINDOW clause come before those written inline.
		(
			"SELECT sum(x) OVER (PARTITION BY $1 + x) FROM t \
			 WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)",
			&[Int8],
		),
		(
			"SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t \
			 WINDOW w AS (PARTITION BY $1 + x)",
			&[Int4],
		),
		// The windows of the select list come before those of DISTINCT ON.
		(
			"SELECT DISTINCT ON (sum(x) OVER (PARTITION BY $1 + x)) \
			 sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t",
			&[Int8],
		),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) \
			 sum(x) OVER (PARTITION BY $1 + x) FROM t",
			&[Int4],
		),
		// The windows of ORDER BY come before those of DISTINCT ON.
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING), \
			 sum(x) OVER (PARTITION BY $1 + x)) id FROM t \
			 ORDER BY sum(x) OVER (PARTITION BY $1 + x), sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)",
			&[Int4],
		),
		// A lateral select list of no FROM clause is a query of its own, typed where it stands.
		(
			"SELECT * FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING), \
			 sum(t.x) OVER (PARTITION BY $1 + t.x)) s",
			&[Int8],
		),
		(
			"SELECT * FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s \
			 WHERE t.id = $1",
			&[Int8],
		),
	]);
}
