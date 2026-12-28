//! A parameter that several clauses of a select use is typed by the clause PostgreSQL analyses
//! first, as PostgreSQL 18 announces it (`pg_prepared_statements.parameter_types` of the same
//! statement): the `FROM` clause (its derived tables and join conditions, in the order they are
//! written, a join's condition after both of its sides), then the select list, `WHERE`, `HAVING`,
//! `ORDER BY`, `GROUP BY`, `DISTINCT ON`, `OFFSET`, `LIMIT` and the `WINDOW` clause. An `UPDATE`
//! or a `DELETE` reads its `FROM` or `USING` clause, then its condition, then its `RETURNING`
//! list, then the values an `UPDATE` assigns.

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
fn a_derived_table_types_a_parameter_before_the_select_that_reads_it() {
	use SqlType::{Int2, Int4, Int8};
	let cases = vec![
		// The frame of a derived table is typed with the derived table, before the outer select.
		(
			"SELECT s.v FROM (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) v FROM t) s, t \
			 WHERE t.x = $1",
			vec![Int8],
		),
		("SELECT s.x FROM (SELECT x FROM t WHERE i2 = $1) s WHERE s.x = $1", vec![Int2]),
		("SELECT s.x + $1 FROM (SELECT x FROM t WHERE i2 = $1) s", vec![Int2]),
		// A derived table of a derived table is typed before the derived table that reads it.
		(
			"SELECT 1 FROM (SELECT x FROM (SELECT x FROM t WHERE i2 = $1) a WHERE a.x = $1) b",
			vec![Int2],
		),
		("SELECT 1 FROM (SELECT i2 + $1 AS y FROM t WHERE x = $1) b", vec![Int2]),
		// A lateral derived table is a derived table of the clause.
		(
			"SELECT 1 FROM t, LATERAL (SELECT u.x FROM t u WHERE u.i2 = $1) s WHERE t.x = $1",
			vec![Int2],
		),
		(
			"SELECT t.x + $1 FROM t, LATERAL (SELECT u.x FROM t u WHERE u.i2 = $1 AND u.id = t.id) s",
			vec![Int2],
		),
		// A lateral select list of no FROM clause is typed where it stands: its expressions,
		// then the windows of its window functions, each with its frame.
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (PARTITION BY t.i2 = $1) v) s",
			vec![Int2],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (PARTITION BY t.i2 = $1) v, t.x = $1 w) s",
			vec![Int4],
		),
		// A parenthesised query types its derived tables before its select list.
		("(SELECT s.x + $1 FROM (SELECT x FROM t WHERE i2 = $1) s) UNION ALL SELECT 1", vec![Int2]),
		("(SELECT i2 = $1 FROM t WHERE x = $1) UNION ALL SELECT true", vec![Int2]),
		// A subquery of an expression is typed where the expression is.
		(
			"SELECT 1 FROM t WHERE x = $1 AND EXISTS (SELECT 1 FROM (SELECT x FROM t WHERE i2 = $1) s)",
			vec![Int4],
		),
		// Each query of a set operation is typed in full before the next.
		(
			"SELECT x FROM t WHERE x = $1 UNION ALL SELECT s.x FROM (SELECT x FROM t WHERE i2 = $1) s",
			vec![Int4],
		),
		// A parameter only the outer select uses is typed by it.
		("SELECT s.x FROM (SELECT x FROM t) s WHERE s.x = $1", vec![Int4]),
		("SELECT x FROM t WHERE i2 = $1", vec![Int2]),
		("SELECT s.x FROM (SELECT x, i2 FROM t) s WHERE s.i2 = $1 AND s.x = $2", vec![Int2, Int4]),
	];
	let wrong = wrong(cases, described_select);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

#[test]
fn the_from_clause_is_typed_in_the_order_it_is_written_with_a_join_condition_after_its_sides() {
	use SqlType::{Int2, Int4};
	let cases = vec![
		("SELECT 1 FROM t a JOIN t b ON b.i2 = $1 WHERE a.x = $1", vec![Int2]),
		("SELECT a.x + $1 FROM t a JOIN t b ON b.i2 = $1", vec![Int2]),
		("SELECT 1 FROM t a JOIN (SELECT x FROM t WHERE i2 = $1) s ON a.x = $1", vec![Int2]),
		("SELECT 1 FROM (SELECT x FROM t WHERE i2 = $1) s JOIN t a ON a.x = $1", vec![Int2]),
		(
			"SELECT 1 FROM t a JOIN t b ON b.i2 = $1 JOIN (SELECT x FROM t WHERE x = $1) s ON true",
			vec![Int2],
		),
		("SELECT 1 FROM t a JOIN t b ON b.i2 = $1, (SELECT x FROM t WHERE x = $1) s", vec![Int2]),
		("SELECT 1 FROM (SELECT x FROM t WHERE x = $1) s, t a JOIN t b ON b.i2 = $1", vec![Int4]),
		("SELECT 1 FROM t a JOIN t b ON a.x = $1 JOIN t c ON c.i2 = $1", vec![Int4]),
		("SELECT 1 FROM t a JOIN (t b JOIN t c ON c.i2 = $1) ON a.x = $1", vec![Int2]),
	];
	let wrong = wrong(cases, described_select);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

#[test]
fn the_clauses_of_a_select_are_typed_in_the_order_postgresql_analyses_them() {
	use SqlType::{Int2, Int4, Int8};
	let cases = vec![
		// The select list, an aggregate's sort key among it, before WHERE.
		("SELECT i2 + $1 FROM t WHERE x = $1", vec![Int2]),
		("SELECT i2 = $1 FROM t WHERE x = $1", vec![Int2]),
		("SELECT array_agg(x ORDER BY i2 = $1) FROM t WHERE x = $1", vec![Int2]),
		// WHERE before HAVING, and the select list before HAVING.
		("SELECT i2 FROM t WHERE x = $1 GROUP BY i2 HAVING i2 = $1", vec![Int4]),
		("SELECT i2 = $1 FROM t GROUP BY i2, x HAVING x = $1", vec![Int2]),
		// HAVING before ORDER BY, ORDER BY before GROUP BY, GROUP BY before DISTINCT ON.
		("SELECT i2 FROM t GROUP BY i2, x HAVING i2 = $1 ORDER BY x = $1", vec![Int2]),
		("SELECT i2, x FROM t GROUP BY i2 = $1, i2, x ORDER BY x = $1", vec![Int4]),
		("SELECT DISTINCT ON (x = $1) x FROM t GROUP BY i2 = $1, x", vec![Int2]),
		// Every other clause before OFFSET, OFFSET before LIMIT, and LIMIT before the windows of
		// the WINDOW clause.
		("SELECT x FROM t GROUP BY x HAVING x = $1 LIMIT $1", vec![Int4]),
		("SELECT DISTINCT ON (i2 = $1) i2 FROM t LIMIT $1", vec![Int2]),
		("SELECT i2 FROM t ORDER BY i2 = $1 LIMIT $1", vec![Int2]),
		("SELECT 1 FROM t LIMIT 1 + $1 OFFSET $1", vec![Int8]),
		(
			"SELECT row_number() OVER w FROM t WINDOW w AS (PARTITION BY i2 = $1) LIMIT $1",
			vec![Int8],
		),
		// The window written in the OVER of a window function is read with the windows, after
		// the rest of the select list.
		("SELECT row_number() OVER (PARTITION BY i2 = $1), x = $1 FROM t", vec![Int4]),
		("SELECT row_number() OVER (ORDER BY i2 = $1) FROM t ORDER BY x = $1", vec![Int4]),
		("SELECT sum(i2 + $1) OVER (PARTITION BY x = $1) FROM t", vec![Int2]),
		// A parenthesised query reads its windows after its own clauses, and before the query
		// that follows it in a set operation.
		(
			"(SELECT row_number() OVER (PARTITION BY i2 = $1) FROM t WHERE x = $1) UNION ALL \
			 SELECT 1",
			vec![Int4],
		),
		(
			"(SELECT row_number() OVER (PARTITION BY i2 = $1) FROM t WHERE x = $1 LIMIT 3)",
			vec![Int4],
		),
		(
			"(SELECT row_number() OVER (PARTITION BY i2 = $1) FROM t) UNION ALL \
			 SELECT x FROM t WHERE x = $1",
			vec![Int2],
		),
		(
			"SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY i2 = $1 ORDER BY id ROWS $1 \
			 PRECEDING)",
			vec![Int2],
		),
	];
	let wrong = wrong(cases, described_select);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

#[test]
fn a_write_types_its_from_clause_then_its_condition_then_its_returning_list() {
	use SqlType::{Int2, Int4, Int8};
	let cases = vec![
		("UPDATE t SET i8 = 1 FROM (SELECT x FROM t WHERE i2 = $1) s WHERE t.x = $1", vec![Int2]),
		("DELETE FROM t USING (SELECT x FROM t WHERE i2 = $1) s WHERE t.x = $1", vec![Int2]),
		("UPDATE t SET x = $1 FROM (SELECT x FROM t WHERE i2 = $1) s", vec![Int2]),
		(
			"UPDATE t SET i8 = 1 FROM (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) v FROM t) \
			 s WHERE t.x = $1",
			vec![Int8],
		),
		(
			"DELETE FROM t USING (SELECT sum(x) OVER (ORDER BY id ROWS $1 PRECEDING) v FROM t) s \
			 WHERE t.x = $1",
			vec![Int8],
		),
		(
			"UPDATE t SET i8 = 1 FROM (SELECT x FROM t WHERE i2 = $1) s WHERE t.x = $1 \
			 RETURNING t.i8 + $1",
			vec![Int2],
		),
		("UPDATE t SET i8 = 1 FROM t u JOIN t w ON w.i2 = $1 WHERE t.x = $1", vec![Int2]),
		// The condition before the RETURNING list, and both before the values assigned.
		("DELETE FROM t WHERE x = $1 RETURNING i2 + $1", vec![Int4]),
		("UPDATE t SET i8 = 1 WHERE x = $1 RETURNING i2 + $1", vec![Int4]),
		("UPDATE t SET i2 = $1 WHERE x = $1", vec![Int4]),
		("UPDATE t SET i8 = $1 FROM t u RETURNING u.i2 + $1", vec![Int2]),
	];
	let wrong = wrong(cases, described_write);
	assert!(wrong.is_empty(), "(statement, described, expected): {wrong:#?}");
}

/// A lateral select list of no `FROM` clause is a query of its own, typed in full where it stands
/// in the `FROM` clause: its frame offsets are typed after the items written before it, and before
/// the join conditions that follow it, the outer select list, `WHERE` and `ORDER BY`.
#[test]
fn a_lateral_select_list_types_its_frame_offsets_where_it_stands() {
	use SqlType::{Int2, Int8};
	let cases = vec![
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s \
			 WHERE t.x = $1",
			vec![Int8],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id GROUPS $1 PRECEDING)) s \
			 WHERE t.x = $1",
			vec![Int8],
		),
		// A parameter the frame alone uses.
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s",
			vec![Int8],
		),
		// A lateral subquery with a FROM clause of its own.
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(u.x) OVER (ORDER BY u.id ROWS $1 PRECEDING) \
			 FROM t u) s WHERE t.x = $1",
			vec![Int8],
		),
		(
			"SELECT 1 FROM t JOIN LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING) \
			 v) s ON t.x = $1",
			vec![Int8],
		),
		(
			"SELECT t.x + $1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 \
			 PRECEDING)) s",
			vec![Int8],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s \
			 ORDER BY t.x = $1",
			vec![Int8],
		),
		// The items written before it type the parameter first, and within it the frame comes
		// after the rest of its select list and the window's own keys.
		(
			"SELECT 1 FROM (SELECT x FROM t WHERE i2 = $1) a, t, LATERAL (SELECT sum(t.x) OVER \
			 (ORDER BY t.id ROWS $1 PRECEDING)) s",
			vec![Int2],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT t.i2 = $1) r, LATERAL (SELECT sum(t.x) OVER \
			 (ORDER BY t.id ROWS $1 PRECEDING)) s",
			vec![Int2],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s, \
			 LATERAL (SELECT t.i2 = $1) r",
			vec![Int8],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING), \
			 t.i2 = $1) s",
			vec![Int2],
		),
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (PARTITION BY t.i2 = $1 ORDER BY t.id \
			 ROWS $1 PRECEDING)) s",
			vec![Int2],
		),
		// Inside a common table expression.
		(
			"WITH c AS (SELECT 1 AS one FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS \
			 $1 PRECEDING)) s) SELECT 1 FROM c, t WHERE t.x = $1",
			vec![Int8],
		),
		(
			"WITH c AS (SELECT 1 AS one FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS \
			 $1 PRECEDING)) s WHERE t.x = $1) SELECT one FROM c",
			vec![Int8],
		),
		// Inside a query of a set operation.
		(
			"SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s \
			 WHERE t.x = $1 UNION ALL SELECT 1",
			vec![Int8],
		),
		(
			"SELECT 1 UNION ALL SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS \
			 $1 PRECEDING)) s WHERE t.x = $1",
			vec![Int8],
		),
		(
			"SELECT 1 FROM t WHERE i2 = $1 UNION ALL SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER \
			 (ORDER BY t.id ROWS $1 PRECEDING)) s",
			vec![Int2],
		),
		(
			"(SELECT 1 FROM t, LATERAL (SELECT sum(t.x) OVER (ORDER BY t.id ROWS $1 PRECEDING)) s \
			 WHERE t.x = $1) UNION ALL SELECT 1",
			vec![Int8],
		),
	];
	let wrong_selects = wrong(cases, described_select);
	let writes = vec![
		(
			"UPDATE t SET i8 = 1 FROM t u, LATERAL (SELECT sum(u.x) OVER (ORDER BY u.id ROWS $1 \
			 PRECEDING)) s WHERE t.x = $1",
			vec![Int8],
		),
		(
			"DELETE FROM t USING t u, LATERAL (SELECT sum(u.x) OVER (ORDER BY u.id ROWS $1 \
			 PRECEDING)) s WHERE t.x = $1",
			vec![Int8],
		),
	];
	let wrong_writes = wrong(writes, described_write);
	assert!(
		wrong_selects.is_empty() && wrong_writes.is_empty(),
		"(statement, described, expected): {wrong_selects:#?} {wrong_writes:#?}"
	);
}
