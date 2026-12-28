//! The arguments of the aggregates of a query are evaluated for the rows in the order of the
//! query's one sort. PostgreSQL evaluates them in that order for an aggregate with an `ORDER BY`
//! in its call, except for one with a `FILTER` or `DISTINCT`, which sorts the arguments it has
//! evaluated for the rows in the order they were read. An argument that may answer differently
//! each time it is evaluated, or holds a subquery, is refused for those.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;
use crate::lower_bound_select;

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
		"a volatile argument or a subquery in an aggregate with ORDER BY and FILTER or DISTINCT \
		 in its call"
			.to_string(),
	)
}

fn assert_accepted(sql: &str) {
	let select = bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	lower_bound_select(&select, &DialectPolicy::postgres())
		.unwrap_or_else(|err| panic!("{sql}: {err}"));
}

/// The aggregates that take a `FILTER`, each over a volatile argument.
const FILTERED: &[&str] = &[
	"count(y + random() ORDER BY x)",
	"sum(x + random() ORDER BY y)",
	"avg(x + random() ORDER BY y)",
	"min(x + random() ORDER BY y)",
	"max(x + random() ORDER BY y)",
	"stddev(x + random() ORDER BY y)",
	"variance(x + random() ORDER BY y)",
	"bool_and(random() < 0.5 ORDER BY y)",
	"bool_or(random() < 0.5 ORDER BY y)",
];

#[test]
fn every_aggregate_with_a_filter_and_an_order_by_refuses_a_volatile_argument() {
	for aggregate in FILTERED {
		let (call, order) = aggregate.rsplit_once(" ORDER BY ").expect("an ORDER BY");
		let sql = format!("SELECT {call} ORDER BY {order} FILTER (WHERE y > 0) FROM t");
		assert_eq!(bind(&sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn every_aggregate_with_distinct_and_an_order_by_refuses_a_volatile_argument() {
	for sql in [
		"SELECT count(DISTINCT y + random() ORDER BY y + random()) FROM t",
		"SELECT sum(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT avg(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT min(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT max(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT stddev(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT variance(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT bool_and(DISTINCT random() < 0.5 ORDER BY random() < 0.5) FROM t",
		"SELECT array_agg(DISTINCT random() ORDER BY random()) FROM t",
		"SELECT json_agg(DISTINCT random() ORDER BY random()) FROM t",
		"SELECT jsonb_agg(DISTINCT random() ORDER BY random()) FROM t",
		"SELECT string_agg(DISTINCT g || random()::text, ',' ORDER BY g || random()::text) FROM t",
		"SELECT sum(DISTINCT random() ORDER BY random()) FROM t",
		"SELECT sum(DISTINCT x + random() ORDER BY x + random()) FILTER (WHERE y > 0) FROM t",
	] {
		assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn an_aggregate_that_cannot_take_a_filter_is_refused_for_the_filter_first() {
	for aggregate in ["array_agg", "json_agg", "jsonb_agg"] {
		let sql = format!("SELECT {aggregate}(random() ORDER BY y) FILTER (WHERE y > 0) FROM t");
		assert_eq!(
			bind(&sql).err(),
			Some(PlanError::UnsupportedExpression(format!(
				"FILTER (WHERE ...) on {}",
				aggregate.to_uppercase()
			))),
			"{sql}"
		);
	}
}

#[test]
fn a_volatile_argument_is_refused_however_the_volatile_function_is_reached() {
	for argument in [
		"random()",
		"gen_random_uuid()",
		"uuid_generate_v4()",
		"clock_timestamp()",
		"set_config('a', g, false)",
		"pg_try_advisory_lock(x)",
		"abs(random())",
		"x * random()",
		"-random()",
		"random()::integer",
		"coalesce(x, random())",
		"CASE WHEN x > 0 THEN random() ELSE 0 END",
		"CASE WHEN random() < 0.5 THEN x ELSE y END",
		"x + (y * random())",
		"CASE g WHEN 'a' THEN random() END",
		"(random() < 0.5)::integer",
		"nullif(x, random())",
		"greatest(x, random())",
	] {
		for sql in [
			format!("SELECT sum({argument} ORDER BY y) FILTER (WHERE y > 0) FROM t"),
			format!("SELECT sum(DISTINCT {argument} ORDER BY {argument}) FROM t"),
		] {
			assert_eq!(bind(&sql).err(), Some(refused()), "{sql}");
		}
	}
}

#[test]
fn a_subquery_in_the_argument_is_refused_as_it_may_answer_differently_each_time() {
	for argument in [
		"(SELECT max(y) FROM t)",
		"x + (SELECT min(y) FROM t)",
		"CASE WHEN EXISTS (SELECT 1 FROM t) THEN x END",
		"CASE WHEN x IN (SELECT y FROM t) THEN x END",
		"(SELECT max(u.y) FROM t u WHERE u.x = t.x)",
	] {
		for sql in [
			format!("SELECT sum({argument} ORDER BY y) FILTER (WHERE y > 0) FROM t"),
			format!("SELECT sum(DISTINCT {argument} ORDER BY {argument}) FROM t"),
			format!(
				"SELECT count(DISTINCT {argument} ORDER BY {argument}) FILTER (WHERE y > 0) FROM t"
			),
		] {
			assert_eq!(bind(&sql).err(), Some(refused()), "{sql}");
		}
	}
}

#[test]
fn a_volatile_argument_is_refused_wherever_the_aggregate_is_read() {
	for sql in [
		"SELECT g, sum(x + random() ORDER BY y) FILTER (WHERE y > 0) FROM t GROUP BY g",
		"SELECT g FROM t GROUP BY g HAVING sum(x + random() ORDER BY y) FILTER (WHERE y > 0) > 5",
		"SELECT g FROM t GROUP BY g ORDER BY sum(DISTINCT x + random() ORDER BY x + random())",
		"SELECT g, sum(x) AS s FROM t GROUP BY g \
		 ORDER BY sum(x + random() ORDER BY y) FILTER (WHERE y > 0) DESC",
		"SELECT sum(x ORDER BY y), max(x + random() ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT max(DISTINCT x + random() ORDER BY x + random()), sum(x ORDER BY y) FROM t",
		"SELECT * FROM (SELECT sum(x + random() ORDER BY y) FILTER (WHERE y > 0) AS s FROM t) AS u",
		"WITH c AS (SELECT sum(DISTINCT x + random() ORDER BY x + random()) AS s FROM t) SELECT s FROM c",
		"SELECT (SELECT sum(x + random() ORDER BY y) FILTER (WHERE y > 0) FROM t)",
		"SELECT sum(x ORDER BY y) + (SELECT max(DISTINCT x + random() ORDER BY x + random()) FROM t) FROM t",
		"SELECT DISTINCT sum(x + random() ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(x + random() ORDER BY y) FILTER (WHERE y > 0) AS s FROM t ORDER BY s",
	] {
		assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn the_other_refusals_of_an_ordered_aggregate_are_given_before_the_argument() {
	let filter = PlanError::UnsupportedExpression(
		"FILTER with a volatile condition or a subquery on an aggregate with ORDER BY in its call"
			.to_string(),
	);
	assert_eq!(
		bind("SELECT sum(x + random() ORDER BY y) FILTER (WHERE random() < 0.5) FROM t").err(),
		Some(filter)
	);
	let shared = PlanError::UnsupportedExpression(
		"more than one aggregate with a volatile ORDER BY (a volatile function or a subquery) in \
		 one query"
			.to_string(),
	);
	assert_eq!(
		bind(
			"SELECT sum(x ORDER BY random()), \
			 max(DISTINCT x + random() ORDER BY random()) FROM t"
		)
		.err(),
		Some(shared)
	);
	let different = PlanError::UnsupportedExpression(
		"aggregates with different ORDER BY clauses in one query".to_string(),
	);
	assert_eq!(
		bind("SELECT sum(x ORDER BY y), max(DISTINCT x + random() ORDER BY x) FROM t").err(),
		Some(different)
	);
}

#[test]
fn a_plain_ordered_aggregate_with_a_volatile_argument_is_accepted() {
	for sql in [
		"SELECT count(y + random() ORDER BY x) FROM t",
		"SELECT sum(x + random() ORDER BY y) FROM t",
		"SELECT avg(x + random() ORDER BY y) FROM t",
		"SELECT min(x + random() ORDER BY y), max(x + random() ORDER BY y) FROM t",
		"SELECT stddev(x + random() ORDER BY y), variance(x + random() ORDER BY y) FROM t",
		"SELECT bool_and(random() < 0.5 ORDER BY y), bool_or(random() < 0.5 ORDER BY y) FROM t",
		"SELECT array_agg(random() ORDER BY y) FROM t",
		"SELECT json_agg(random() ORDER BY y) FROM t",
		"SELECT jsonb_agg(gen_random_uuid() ORDER BY y) FROM t",
		"SELECT string_agg(g || random()::text, ',' ORDER BY y) FROM t",
		"SELECT string_agg(g, random()::text ORDER BY y) FROM t",
		"SELECT array_agg(set_config('a', g, false) ORDER BY y) FROM t",
		"SELECT array_agg(clock_timestamp() ORDER BY y), json_agg(random() ORDER BY y) FROM t",
		"SELECT g, sum(x + random() ORDER BY y) FROM t GROUP BY g HAVING max(y + random()) > 0",
		"SELECT * FROM (SELECT sum(x + random() ORDER BY y) AS s FROM t) AS u",
		"SELECT sum(x + random() ORDER BY y) AS s FROM t ORDER BY s",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn a_plain_ordered_aggregate_with_a_subquery_argument_is_accepted() {
	for sql in [
		"SELECT sum((SELECT max(y) FROM t) ORDER BY y) FROM t",
		"SELECT json_agg((SELECT max(u.y) FROM t u WHERE u.x = t.x) ORDER BY x) FROM t",
		"SELECT g, json_agg((SELECT max(u.y) FROM t u WHERE u.g = t.g) ORDER BY x) \
		 FROM t GROUP BY g",
		"SELECT array_agg(CASE WHEN EXISTS (SELECT 1 FROM t u WHERE u.y > t.y) THEN x END \
		 ORDER BY y) FROM t",
		"SELECT string_agg(g || (SELECT max(y) FROM t)::text, ',' ORDER BY x) FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn an_argument_of_an_aggregate_without_an_order_by_in_its_call_is_never_refused() {
	for sql in [
		"SELECT sum(x + random()) FROM t",
		"SELECT sum(x + random()) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(DISTINCT x + random()) FROM t",
		"SELECT count(DISTINCT random() < 0.5) FILTER (WHERE y > 0) FROM t",
		"SELECT max(DISTINCT x + random()) FROM t",
		"SELECT sum(x + (SELECT max(y) FROM t)) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(DISTINCT x + (SELECT max(y) FROM t)) FROM t",
		"SELECT g, sum(x + random()) FILTER (WHERE y > 0) FROM t GROUP BY g",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn a_volatile_argument_beside_an_ordered_aggregate_is_accepted_when_its_own_call_has_no_order_by() {
	for sql in [
		"SELECT sum(x ORDER BY y), sum(x + random()) FILTER (WHERE y > 0) FROM t",
		"SELECT array_agg(x ORDER BY y), sum(DISTINCT x + random()), count(*) FROM t",
		"SELECT sum(x + random()) FILTER (WHERE y > 0), max(x ORDER BY y DESC) FILTER (WHERE y > 0) \
		 FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn a_volatile_sort_key_alone_leaves_the_arguments_to_be_checked_as_they_are() {
	for sql in [
		"SELECT sum(x ORDER BY random()) FROM t",
		"SELECT sum(x ORDER BY random()) FILTER (WHERE y > 0) FROM t",
		"SELECT array_agg(x ORDER BY gen_random_uuid()) FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn an_argument_that_answers_the_same_each_time_is_accepted_with_a_filter_or_distinct() {
	for argument in ["x", "x + y", "abs(y)", "lower(g)", "coalesce(x, 0)", "now()", "x + $1", "-x"]
	{
		for sql in [
			format!("SELECT sum({argument} ORDER BY y) FILTER (WHERE y > 0) FROM t"),
			format!("SELECT count(DISTINCT {argument} ORDER BY {argument}) FROM t"),
			format!("SELECT max({argument} ORDER BY y) FILTER (WHERE y > 0) FROM t"),
		] {
			assert_accepted(&sql);
		}
	}
}

#[test]
fn the_refusal_is_feature_not_supported() {
	let err = bind("SELECT sum(x + random() ORDER BY y) FILTER (WHERE y > 0) FROM t")
		.expect_err("refused");
	assert_eq!(err.pg_sqlstate(), "0A000");
	assert_eq!(
		err.to_string(),
		"unsupported expression: a volatile argument or a subquery in an aggregate with ORDER BY \
		 and FILTER or DISTINCT in its call"
	);
}
