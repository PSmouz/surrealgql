//! A query sorts its rows once, for its ordered aggregates, and every aggregate evaluates its
//! arguments for the rows in that order. PostgreSQL sorts the rows below the aggregation when it
//! can, and then every aggregate sees them in that order; when none of the ordered aggregates can
//! be given sorted rows each sorts for itself and the others see the rows in the order they were
//! read. An argument that may answer differently each time it is evaluated, or holds a subquery,
//! is refused for an aggregate without an `ORDER BY` in a query where that is so.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;
use crate::{SqlType, lower_bound_select};

fn bind_in(sql: &str, catalog: &MemoryCatalog) -> Result<BoundSelect, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, catalog, &DialectPolicy::postgres(), None)
}

/// The result of binding `sql`, a PostgreSQL SELECT over `t(g, x, y)`.
fn bind(sql: &str) -> Result<BoundSelect, PlanError> {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &["g", "x", "y"]);
	bind_in(sql, &catalog)
}

fn refused() -> PlanError {
	PlanError::UnsupportedExpression(
		"a volatile argument or a subquery in an aggregate without ORDER BY beside an aggregate \
		 with ORDER BY and a FILTER over an argument or sort key that is not a column, or a \
		 volatile ORDER BY"
			.to_string(),
	)
}

fn assert_refused(sql: &str) {
	assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
}

fn assert_accepted(sql: &str) {
	let select = bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	lower_bound_select(&select, &DialectPolicy::postgres())
		.unwrap_or_else(|err| panic!("{sql}: {err}"));
}

#[test]
fn a_volatile_argument_beside_an_aggregate_that_sorts_for_itself_is_refused() {
	for sql in [
		// A FILTER over an argument that is not a column.
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(abs(x) ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(x::bigint ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
		// A FILTER over a sort key that is not a column.
		"SELECT sum(x ORDER BY y + 0) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY abs(y)) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY y, y + 0) FILTER (WHERE y > 0), max(x + random()) FROM t",
		// A sort key that may answer differently each time.
		"SELECT sum(x ORDER BY random()), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY gen_random_uuid()), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY y + random()), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY (SELECT max(y) FROM t)), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY random()) FILTER (WHERE y > 0), max(x + random()) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn whichever_of_the_aggregates_is_bound_first() {
	for sql in [
		"SELECT max(x + random()), sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT max(x + random()), count(*), sum(x ORDER BY random()) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn a_volatile_condition_or_subquery_in_the_other_aggregate_is_refused_as_an_argument_is() {
	for sql in [
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x) FILTER (WHERE random() < 0.5) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max((SELECT max(y) FROM t)) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), sum(DISTINCT x + random()) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), \
		 max(CASE WHEN random() < 0.5 THEN x END) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(set_config('a', g, false)) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn the_other_aggregate_is_refused_wherever_it_is_read() {
	for sql in [
		"SELECT g, sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) FROM t GROUP BY g \
		 HAVING max(x + random()) > 0",
		"SELECT g, sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) FROM t GROUP BY g \
		 ORDER BY max(x + random())",
		"SELECT * FROM (SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) AS s, \
		 max(x + random()) AS m FROM t) AS u",
		"WITH c AS (SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) AS s, \
		 max(x + random()) AS m FROM t) SELECT s FROM c",
		"SELECT (SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) + max(x + random()) FROM t)",
	] {
		assert_refused(sql);
	}
}

#[test]
fn a_volatile_argument_beside_an_aggregate_that_is_given_sorted_rows_is_accepted() {
	for sql in [
		"SELECT sum(x ORDER BY y), max(x + random()) FROM t",
		"SELECT sum(x + 1 ORDER BY y + 0), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY y DESC NULLS LAST), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY abs(y)), max(x + random()) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY x + 1), max(x + random()) FROM t",
		"SELECT max(x + random()), array_agg(x ORDER BY y) FROM t",
		"SELECT sum(x ORDER BY y), max(x) FILTER (WHERE random() < 0.5) FROM t",
		"SELECT g, sum(x ORDER BY y), max(x + random()) FROM t GROUP BY g",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn a_filter_over_columns_alone_is_given_sorted_rows() {
	let mut catalog = MemoryCatalog::new().with_column_type("t", "x", SqlType::Int4);
	catalog.define_table(None, "t", &["g", "x", "y"]);
	for sql in [
		"SELECT sum(x ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY y, g) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(t.x ORDER BY t.y DESC NULLS LAST) FILTER (WHERE x > 0), max(x + random()) FROM t",
		"SELECT sum(x::integer ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE abs(y) > 0 AND x > 1), max(x + random()) FROM t",
	] {
		let select = bind_in(sql, &catalog).unwrap_or_else(|err| panic!("{sql}: {err}"));
		lower_bound_select(&select, &DialectPolicy::postgres())
			.unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn one_aggregate_that_is_given_sorted_rows_is_enough() {
	for sql in [
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x ORDER BY y), max(x + random()) FROM t",
		"SELECT max(x + random()), max(x ORDER BY y), sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT max(x ORDER BY y), sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn without_a_volatile_argument_or_an_aggregate_that_sorts_for_itself_nothing_is_refused() {
	for sql in [
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x), count(*) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x) FILTER (WHERE y > 0) FROM t",
		"SELECT max(x + random()), count(*), sum(x) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(x + 1 ORDER BY y), max(x + random()) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(x ORDER BY random()), max(x) FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn the_aggregates_of_another_query_are_not_read_with_these() {
	for sql in [
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), (SELECT max(x + random()) FROM t) FROM t",
		"SELECT (SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) FROM t), max(x + random()) FROM t",
		"SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0) FROM t \
		 UNION ALL SELECT max(x + random()) FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn the_other_refusals_are_given_before_this_one() {
	let volatile_argument = PlanError::UnsupportedExpression(
		"a volatile argument or a subquery in an aggregate with ORDER BY and FILTER or DISTINCT \
		 in its call"
			.to_string(),
	);
	assert_eq!(
		bind("SELECT sum(x + random() ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t")
			.err(),
		Some(volatile_argument)
	);
	let shared = PlanError::UnsupportedExpression(
		"more than one aggregate with a volatile ORDER BY (a volatile function or a subquery) in \
		 one query"
			.to_string(),
	);
	assert_eq!(
		bind("SELECT sum(x ORDER BY random()), max(x ORDER BY random()), max(x + random()) FROM t")
			.err(),
		Some(shared)
	);
}

#[test]
fn the_refusal_is_feature_not_supported() {
	let err = bind("SELECT sum(x + 1 ORDER BY y) FILTER (WHERE y > 0), max(x + random()) FROM t")
		.expect_err("refused");
	assert_eq!(err.pg_sqlstate(), "0A000");
}
