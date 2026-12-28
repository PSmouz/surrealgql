//! The `FILTER` of an aggregate that has an `ORDER BY` inside its call is evaluated for the sort
//! key and again for the aggregate's argument, so a condition that may answer differently each
//! time it is evaluated is refused.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;

/// The result of binding `sql`, a PostgreSQL SELECT over `t(g, x, y)`.
fn bind(sql: &str) -> Result<BoundSelect, PlanError> {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &["g", "x", "y"]);
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
}

fn refused() -> PlanError {
	PlanError::UnsupportedExpression(
		"FILTER with a volatile condition or a subquery on an aggregate with ORDER BY in its call"
			.to_string(),
	)
}

#[test]
fn a_volatile_filter_on_an_aggregate_with_an_order_by_in_its_call_is_refused() {
	for condition in [
		"random() < 0.5",
		"y > random()",
		"NOT (random() < 0.5)",
		"y <> 0 AND random() < 0.5",
		"random() < 0.5 OR y <> 0",
		"CASE WHEN random() < 0.5 THEN true ELSE false END",
		"CASE WHEN y > 0 THEN random() < 0.5 END",
		"coalesce(random() < 0.5, false)",
		"abs(y) > random() * 10",
		"(random() < 0.5) IS NOT NULL",
		"y BETWEEN 0 AND random() * 10",
		"y IN (1, 2, random())",
		"gen_random_uuid() IS NOT NULL",
		"uuid_generate_v4() IS NOT NULL",
		"clock_timestamp() > now()",
		"pg_try_advisory_lock(1)",
		"pg_advisory_unlock(1)",
		"set_config('a', 'b', false) = 'b'",
	] {
		let sql = format!("SELECT sum(x ORDER BY 1 / y) FILTER (WHERE {condition}) FROM t");
		assert_eq!(bind(&sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn a_subquery_in_the_filter_of_an_aggregate_with_an_order_by_in_its_call_is_refused() {
	for condition in [
		"EXISTS (SELECT 1 FROM t)",
		"y > (SELECT max(y) FROM t)",
		"y IN (SELECT y FROM t)",
		"y <> 0 AND EXISTS (SELECT 1 FROM t)",
	] {
		let sql = format!("SELECT sum(x ORDER BY 1 / y) FILTER (WHERE {condition}) FROM t");
		assert_eq!(bind(&sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn every_aggregate_that_takes_a_filter_and_an_order_by_refuses_a_volatile_filter() {
	for aggregate in [
		"count(x ORDER BY y)",
		"sum(x ORDER BY y)",
		"avg(x ORDER BY y)",
		"min(x ORDER BY y)",
		"max(x ORDER BY y)",
		"stddev(x ORDER BY y)",
		"variance(x ORDER BY y)",
		"bool_and(x > 0 ORDER BY y)",
		"bool_or(x > 0 ORDER BY y)",
	] {
		let sql = format!("SELECT {aggregate} FILTER (WHERE random() < 0.5) FROM t");
		assert_eq!(bind(&sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn a_volatile_filter_is_refused_wherever_the_ordered_aggregate_is_read() {
	for sql in [
		"SELECT g, sum(x ORDER BY y) FILTER (WHERE random() < 0.5) FROM t GROUP BY g",
		"SELECT g FROM t GROUP BY g HAVING sum(x ORDER BY y) FILTER (WHERE random() < 0.5) > 5",
		"SELECT g FROM t GROUP BY g ORDER BY sum(x ORDER BY y) FILTER (WHERE random() < 0.5)",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y <> 0), \
		 max(x ORDER BY y) FILTER (WHERE random() < 0.5) FROM t",
		"SELECT sum(x ORDER BY y), max(x ORDER BY y) FILTER (WHERE random() < 0.5) FROM t",
		"SELECT * FROM (SELECT sum(x ORDER BY y) FILTER (WHERE random() < 0.5) AS s FROM t) AS u",
		"WITH c AS (SELECT sum(x ORDER BY y) FILTER (WHERE random() < 0.5) AS s FROM t) \
		 SELECT s FROM c",
	] {
		assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn a_volatile_filter_on_an_aggregate_without_an_order_by_in_its_call_is_not_refused() {
	for sql in [
		"SELECT sum(x) FILTER (WHERE random() < 0.5) FROM t",
		"SELECT count(*) FILTER (WHERE random() < 0.5) FROM t",
		"SELECT max(x) FILTER (WHERE y > (SELECT min(y) FROM t)) FROM t",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn a_volatile_sort_key_or_argument_is_not_refused_when_the_filter_is_not_volatile() {
	for sql in [
		"SELECT sum(x ORDER BY random()) FROM t",
		"SELECT sum(x ORDER BY random()) FILTER (WHERE y <> 0) FROM t",
		"SELECT sum(x + random()) FILTER (WHERE y <> 0) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y <> 0), random() FROM t",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn a_filter_that_answers_the_same_each_time_is_not_refused() {
	for condition in [
		"y <> 0",
		"y > 0 AND x < 100",
		"y IS NOT NULL",
		"coalesce(y, 0) <> 0",
		"abs(y) > 1",
		"lower(g) = 'a'",
		"g IN ('a', 'b')",
		"y BETWEEN 1 AND 10",
		"now() IS NOT NULL",
		"CASE WHEN y > 0 THEN true ELSE false END",
		"y <> $1",
	] {
		let sql = format!("SELECT sum(x ORDER BY 1 / y) FILTER (WHERE {condition}) FROM t");
		bind(&sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn the_refusal_is_feature_not_supported() {
	let err = bind("SELECT sum(x ORDER BY 1 / y) FILTER (WHERE random() < 0.5) FROM t")
		.expect_err("refused");
	assert_eq!(err.pg_sqlstate(), "0A000");
	assert_eq!(
		err.to_string(),
		"unsupported expression: FILTER with a volatile condition or a subquery on an aggregate \
		 with ORDER BY in its call"
	);
}
