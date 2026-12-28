//! A query sorts its rows once for all of its ordered aggregates, while each aggregate evaluates
//! its sort keys for itself. Where the key may answer differently each time it is evaluated, more
//! than one ordered aggregate in a query would share one evaluation, so that is refused.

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
		"more than one aggregate with a volatile ORDER BY (a volatile function or a subquery) in \
		 one query"
			.to_string(),
	)
}

fn assert_accepted(sql: &str) {
	let select = bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	lower_bound_select(&select, &DialectPolicy::postgres())
		.unwrap_or_else(|err| panic!("{sql}: {err}"));
}

#[test]
fn two_ordered_aggregates_that_share_a_volatile_key_are_refused() {
	for sql in [
		"SELECT array_agg(x ORDER BY random()), json_agg(x ORDER BY random()) FROM t",
		"SELECT array_agg(x ORDER BY random()), array_agg(y ORDER BY random()) FROM t",
		"SELECT sum(x ORDER BY random()), max(x ORDER BY random()) FROM t",
		"SELECT array_agg(x ORDER BY random() DESC NULLS LAST), \
		 json_agg(x ORDER BY random() DESC NULLS LAST) FROM t",
		"SELECT array_agg(x ORDER BY y, random()), array_agg(y ORDER BY y, random()) FROM t",
		"SELECT array_agg(x ORDER BY abs(y) + random()), sum(x ORDER BY abs(y) + random()) FROM t",
		"SELECT array_agg(x ORDER BY gen_random_uuid()), sum(x ORDER BY gen_random_uuid()) FROM t",
		"SELECT array_agg(x ORDER BY clock_timestamp()), sum(x ORDER BY clock_timestamp()) FROM t",
		"SELECT array_agg(x ORDER BY random()), array_agg(x ORDER BY random()), count(*) FROM t",
		"SELECT sum(x ORDER BY random()), count(*), max(x ORDER BY random()) FROM t",
	] {
		assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn two_ordered_aggregates_that_share_a_key_with_a_subquery_are_refused() {
	for sql in [
		"SELECT sum(x ORDER BY (SELECT max(y) FROM t)), max(x ORDER BY (SELECT max(y) FROM t)) \
		 FROM t",
		"SELECT sum(x ORDER BY y + (SELECT min(y) FROM t)), \
		 max(x ORDER BY y + (SELECT min(y) FROM t)) FROM t",
	] {
		assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn the_ordered_aggregates_are_refused_wherever_the_query_reads_them() {
	for sql in [
		"SELECT g, array_agg(x ORDER BY random()), json_agg(x ORDER BY random()) FROM t GROUP BY g",
		"SELECT g FROM t GROUP BY g HAVING sum(x ORDER BY random()) > 5 \
		 AND max(x ORDER BY random()) > 5",
		"SELECT g, sum(x ORDER BY random()) FROM t GROUP BY g \
		 HAVING max(x ORDER BY random()) > 5",
		"SELECT g FROM t GROUP BY g ORDER BY sum(x ORDER BY random()), max(x ORDER BY random())",
		"SELECT g, sum(x ORDER BY random()) AS s FROM t GROUP BY g \
		 ORDER BY max(x ORDER BY random())",
		"SELECT sum(x ORDER BY random()) FILTER (WHERE y > 0), \
		 max(x ORDER BY random()) FILTER (WHERE y > 1) FROM t",
		"SELECT sum(x ORDER BY random()) FILTER (WHERE y > 0), max(x ORDER BY random()) FROM t",
		"SELECT * FROM (SELECT array_agg(x ORDER BY random()) AS a, \
		 json_agg(x ORDER BY random()) AS b FROM t) AS u",
		"WITH c AS (SELECT array_agg(x ORDER BY random()) AS a, \
		 json_agg(x ORDER BY random()) AS b FROM t) SELECT a, b FROM c",
		"SELECT (SELECT array_agg(x ORDER BY random()) || json_agg(x ORDER BY random()) FROM t)",
	] {
		assert_eq!(bind(sql).err(), Some(refused()), "{sql}");
	}
}

#[test]
fn a_volatile_key_beside_another_ordering_is_refused_as_two_orderings_are() {
	let different = PlanError::UnsupportedExpression(
		"aggregates with different ORDER BY clauses in one query".to_string(),
	);
	for sql in [
		"SELECT array_agg(x ORDER BY random()), array_agg(x ORDER BY y) FROM t",
		"SELECT array_agg(x ORDER BY y), array_agg(x ORDER BY random()) FROM t",
		"SELECT array_agg(x ORDER BY random()), array_agg(x ORDER BY random() + 1) FROM t",
	] {
		assert_eq!(bind(sql).err(), Some(different.clone()), "{sql}");
	}
}

#[test]
fn one_ordered_aggregate_with_a_volatile_key_is_accepted_wherever_it_stands() {
	for sql in [
		"SELECT array_agg(x ORDER BY random()) FROM t",
		"SELECT array_agg(x ORDER BY gen_random_uuid()) AS a FROM t ORDER BY a",
		"SELECT g, array_agg(x ORDER BY random()) FROM t GROUP BY g",
		"SELECT g, sum(x) FROM t GROUP BY g HAVING sum(x ORDER BY random()) > 5",
		"SELECT g, sum(x) AS s FROM t GROUP BY g ORDER BY sum(x ORDER BY random())",
		"SELECT g, sum(x ORDER BY random()) AS s FROM t GROUP BY g ORDER BY 2",
		"SELECT g, sum(x ORDER BY random()) AS s FROM t GROUP BY g ORDER BY s DESC",
		"SELECT sum(x ORDER BY random()) AS s, g FROM t GROUP BY 2 ORDER BY 1",
		"SELECT sum(x ORDER BY random()) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(x ORDER BY (SELECT max(y) FROM t)) FROM t",
		"SELECT DISTINCT sum(x ORDER BY random()) FROM t",
		"SELECT * FROM (SELECT array_agg(x ORDER BY random()) AS a FROM t) AS u",
		"WITH c AS (SELECT array_agg(x ORDER BY random()) AS a FROM t) SELECT a FROM c",
		"SELECT array_agg(x ORDER BY y, random()) FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn a_volatile_key_in_one_ordered_aggregate_beside_unordered_aggregates_is_accepted() {
	for sql in [
		"SELECT array_agg(x ORDER BY random()), count(*), sum(x), max(y) FROM t",
		"SELECT sum(x ORDER BY random()), count(*) FILTER (WHERE y > 0), array_agg(y) FROM t",
		"SELECT g, sum(x ORDER BY random()), count(*) FROM t GROUP BY g HAVING max(y) > 0",
		"SELECT array_agg(x ORDER BY random()), array_agg(y), string_agg(g, ',') FROM t",
		"SELECT sum(x ORDER BY random()), random() FROM t",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn ordered_aggregates_that_share_a_key_that_answers_the_same_each_time_are_accepted() {
	for sql in [
		"SELECT array_agg(x ORDER BY y), json_agg(x ORDER BY y) FROM t",
		"SELECT array_agg(x ORDER BY y DESC, g), sum(x ORDER BY y DESC, g), max(x ORDER BY y DESC, g) \
		 FROM t",
		"SELECT array_agg(x ORDER BY abs(y)), sum(x ORDER BY abs(y)) FROM t",
		"SELECT array_agg(x ORDER BY now()), sum(x ORDER BY now()) FROM t",
		"SELECT array_agg(x ORDER BY y), sum(x ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT g, array_agg(x ORDER BY y), json_agg(x ORDER BY y) FROM t GROUP BY g",
	] {
		assert_accepted(sql);
	}
}

#[test]
fn each_query_level_sorts_for_its_own_ordered_aggregates() {
	for sql in [
		"SELECT (SELECT array_agg(x ORDER BY random()) FROM t), \
		 (SELECT json_agg(x ORDER BY random()) FROM t)",
		"SELECT array_agg(x ORDER BY random()), \
		 (SELECT json_agg(x ORDER BY random()) FROM t) FROM t",
		"SELECT * FROM (SELECT array_agg(x ORDER BY random()) AS a FROM t) AS u, \
		 (SELECT json_agg(x ORDER BY random()) AS b FROM t) AS v",
		"WITH c AS (SELECT array_agg(x ORDER BY random()) AS a FROM t), \
		 d AS (SELECT json_agg(x ORDER BY random()) AS b FROM t) \
		 SELECT a, b FROM c, d",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn the_refusal_is_feature_not_supported() {
	let err = bind("SELECT array_agg(x ORDER BY random()), json_agg(x ORDER BY random()) FROM t")
		.expect_err("refused");
	assert_eq!(err.pg_sqlstate(), "0A000");
	assert_eq!(
		err.to_string(),
		"unsupported expression: more than one aggregate with a volatile ORDER BY (a volatile \
		 function or a subquery) in one query"
	);
}
