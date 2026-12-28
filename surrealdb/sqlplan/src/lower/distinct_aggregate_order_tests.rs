//! An aggregate with `DISTINCT` keeps one row for each distinct argument value, so its `ORDER BY`
//! may only name expressions that are also arguments: no other expression has a single value for
//! the row a distinct value stands for. The expressions are compared as the query writes them, not
//! by what they are worth, and the others are refused with SQLSTATE 42P10, before the arguments
//! are looked at for anything else.

use crate::catalog::MemoryCatalog;
use crate::declared_type::DeclaredSqlType;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;
use crate::{SqlType, SqlTypeDialect, lower_bound_select};

/// The result of binding `sql`, a PostgreSQL SELECT, against `catalog`.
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

fn assert_refused(sql: &str) {
	assert_eq!(bind(sql).err(), Some(PlanError::DistinctAggregateOrderByNotArgument), "{sql}");
}

fn assert_bound(sql: &str) {
	bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
}

fn assert_lowered(sql: &str) {
	let select = bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	lower_bound_select(&select, &DialectPolicy::postgres())
		.unwrap_or_else(|err| panic!("{sql}: {err}"));
}

#[test]
fn an_order_by_expression_that_is_not_an_argument_is_refused() {
	for sql in [
		"SELECT count(DISTINCT x ORDER BY y) FROM t",
		"SELECT max(DISTINCT x ORDER BY y) FROM t",
		"SELECT sum(DISTINCT x ORDER BY y DESC NULLS LAST) FROM t",
		"SELECT avg(DISTINCT x ORDER BY y) FROM t",
		"SELECT min(DISTINCT x ORDER BY y) FROM t",
		"SELECT array_agg(DISTINCT x ORDER BY y) FROM t",
		"SELECT json_agg(DISTINCT x ORDER BY y) FROM t",
		"SELECT string_agg(DISTINCT g, ',' ORDER BY y) FROM t",
		"SELECT g, array_agg(DISTINCT x ORDER BY y) FROM t GROUP BY g",
		"SELECT sum(DISTINCT x ORDER BY 1) FROM t",
		"SELECT sum(DISTINCT x ORDER BY (SELECT 1)) FROM t",
		"SELECT sum(DISTINCT x ORDER BY random()) FROM t",
		"SELECT sum(DISTINCT x ORDER BY CASE WHEN x > 0 THEN x END) FROM t",
		"SELECT array_agg(DISTINCT g ORDER BY lower(g)) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn the_expressions_are_compared_as_written_not_by_what_they_are_worth() {
	for sql in [
		"SELECT sum(DISTINCT x + 1 ORDER BY 1 + x) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x + 1) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x + 0) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x * 1) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x::bigint) FROM t",
		"SELECT sum(DISTINCT x::bigint ORDER BY x) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn an_order_by_expression_that_is_an_argument_is_accepted_however_it_is_written() {
	for sql in [
		"SELECT count(DISTINCT x ORDER BY x) FROM t",
		"SELECT array_agg(DISTINCT x ORDER BY x) FROM t",
		"SELECT json_agg(DISTINCT x ORDER BY x) FROM t",
		"SELECT string_agg(DISTINCT g, ',' ORDER BY g) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x DESC) FROM t",
		"SELECT avg(DISTINCT x ORDER BY x NULLS FIRST) FROM t",
		"SELECT min(DISTINCT x ORDER BY x) FROM t",
		"SELECT max(DISTINCT x ORDER BY x DESC NULLS LAST) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY x + 1) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY (x + 1)) FROM t",
		"SELECT sum(DISTINCT (x + 1) ORDER BY x + 1) FROM t",
		"SELECT sum(DISTINCT x ORDER BY t.x) FROM t",
		"SELECT sum(DISTINCT t.x ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY X) FROM t",
		"SELECT sum(DISTINCT x ORDER BY \"x\") FROM t",
		"SELECT sum(DISTINCT (x) ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x, x) FROM t",
		"SELECT sum(DISTINCT 1 ORDER BY 1) FROM t",
		"SELECT sum(DISTINCT x::bigint ORDER BY x::bigint) FROM t",
		"SELECT sum(DISTINCT CAST(x AS bigint) ORDER BY x::bigint) FROM t",
		"SELECT sum(DISTINCT x::bigint ORDER BY CAST(x AS bigint)) FROM t",
		"SELECT sum(DISTINCT CASE WHEN x > 0 THEN x END ORDER BY CASE WHEN x > 0 THEN x END) FROM t",
		"SELECT array_agg(DISTINCT lower(g) ORDER BY lower(g)) FROM t",
		"SELECT array_agg(DISTINCT lower(g) ORDER BY LOWER(g)) FROM t",
		"SELECT array_agg(DISTINCT lower(g) ORDER BY pg_catalog.lower(g)) FROM t",
		"SELECT g, sum(DISTINCT x ORDER BY x) FROM t GROUP BY g",
	] {
		assert_bound(sql);
	}
}

#[test]
fn a_cast_to_a_type_is_the_same_cast_whichever_name_the_type_is_given() {
	for sql in [
		"SELECT sum(DISTINCT x::int ORDER BY x::integer) FROM t",
		"SELECT sum(DISTINCT x::int4 ORDER BY x::integer) FROM t",
		"SELECT sum(DISTINCT x::INTEGER ORDER BY x::integer) FROM t",
		"SELECT sum(DISTINCT x::pg_catalog.int4 ORDER BY x::int) FROM t",
		"SELECT sum(DISTINCT x::int8 ORDER BY x::bigint) FROM t",
		"SELECT sum(DISTINCT x::bigint ORDER BY CAST(x AS int8)) FROM t",
		"SELECT sum(DISTINCT x::int2 ORDER BY x::smallint) FROM t",
		"SELECT count(DISTINCT g::varchar ORDER BY g::character varying) FROM t",
		"SELECT count(DISTINCT x::float8 ORDER BY x::double precision) FROM t",
		"SELECT count(DISTINCT x::float4 ORDER BY x::real) FROM t",
		"SELECT count(DISTINCT x::bool ORDER BY x::boolean) FROM t",
		"SELECT count(DISTINCT x::numeric ORDER BY x::decimal) FROM t",
		"SELECT sum(DISTINCT x::int + 1 ORDER BY x::integer + 1) FROM t",
		"SELECT sum(DISTINCT -x::int ORDER BY -x::integer) FROM t",
		"SELECT array_agg(DISTINCT lower(g::varchar) ORDER BY lower(g::character varying)) FROM t",
		"SELECT sum(DISTINCT CASE WHEN x::int > 0 THEN x END \
		 ORDER BY CASE WHEN x::integer > 0 THEN x END) FROM t",
	] {
		assert_bound(sql);
	}
}

#[test]
fn a_cast_to_another_type_is_another_cast() {
	for sql in [
		"SELECT sum(DISTINCT x::int ORDER BY x::bigint) FROM t",
		"SELECT sum(DISTINCT x::int ORDER BY x::int2) FROM t",
		"SELECT count(DISTINCT x::float4 ORDER BY x::float8) FROM t",
		"SELECT count(DISTINCT x::numeric ORDER BY x::float8) FROM t",
		"SELECT count(DISTINCT x::numeric(10,2) ORDER BY x::numeric) FROM t",
		"SELECT count(DISTINCT g::varchar ORDER BY g::text) FROM t",
		"SELECT count(DISTINCT x::json ORDER BY x::jsonb) FROM t",
		"SELECT sum(DISTINCT x::int + 1 ORDER BY x::bigint + 1) FROM t",
		"SELECT sum(DISTINCT x::int ORDER BY x::int + 0) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn a_cast_of_a_column_to_its_own_declared_type_is_not_a_cast() {
	let mut catalog = MemoryCatalog::new()
		.with_column_type("t", "x", SqlType::Int4)
		.with_column_type("t", "g", SqlType::Text);
	catalog.define_table(None, "t", &["g", "x", "y"]);
	for sql in [
		"SELECT sum(DISTINCT x::integer ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x::int) FROM t",
		"SELECT sum(DISTINCT x::int4 ORDER BY x::integer) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY x::integer + 1) FROM t",
		"SELECT count(DISTINCT g::text ORDER BY g) FROM t",
	] {
		bind_in(sql, &catalog).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
	for sql in [
		"SELECT sum(DISTINCT x::bigint ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x::text) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x::integer + 0) FROM t",
		"SELECT count(DISTINCT g::text ORDER BY g::varchar) FROM t",
	] {
		assert_eq!(
			bind_in(sql, &catalog).err(),
			Some(PlanError::DistinctAggregateOrderByNotArgument),
			"{sql}"
		);
	}
}

#[test]
fn a_cast_of_a_column_to_the_sql_type_it_is_declared_with_is_not_a_cast() {
	let declare = |text: &str| {
		DeclaredSqlType::parse(SqlTypeDialect::PostgreSql, text).expect("a declared type")
	};
	// The engine holds an integer column as an `int8`, and the declared type is the one PostgreSQL
	// knows the column by.
	let mut catalog = MemoryCatalog::new()
		.with_column_type("t", "x", SqlType::Int8)
		.with_sql_type("t", "x", declare("integer"))
		.with_column_type("t", "g", SqlType::Text)
		.with_sql_type("t", "g", declare("varchar(5)"));
	catalog.define_table(None, "t", &["g", "x", "y"]);
	for sql in [
		"SELECT sum(DISTINCT x::integer ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x::int4) FROM t",
		"SELECT sum(DISTINCT x::int ORDER BY x::integer) FROM t",
	] {
		bind_in(sql, &catalog).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
	for sql in [
		"SELECT sum(DISTINCT x::bigint ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x::bigint) FROM t",
		"SELECT count(DISTINCT g::varchar ORDER BY g) FROM t",
		"SELECT count(DISTINCT g::text ORDER BY g) FROM t",
	] {
		assert_eq!(
			bind_in(sql, &catalog).err(),
			Some(PlanError::DistinctAggregateOrderByNotArgument),
			"{sql}"
		);
	}
}

#[test]
fn a_column_of_tables_without_a_schema_is_the_same_column_qualified_or_not() {
	let catalog = MemoryCatalog::new();
	for sql in [
		"SELECT sum(DISTINCT v ORDER BY ja.v) FROM ja JOIN jb ON ja.k = jb.k",
		"SELECT sum(DISTINCT ja.v ORDER BY v) FROM ja JOIN jb ON ja.k = jb.k",
		"SELECT sum(DISTINCT jb.v ORDER BY v) FROM ja JOIN jb ON ja.k = jb.k",
		"SELECT sum(DISTINCT v ORDER BY v) FROM ja JOIN jb ON ja.k = jb.k",
		"SELECT sum(DISTINCT ja.v + 1 ORDER BY v + 1) FROM ja JOIN jb ON ja.k = jb.k",
	] {
		bind_in(sql, &catalog).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
	for sql in [
		"SELECT sum(DISTINCT ja.v ORDER BY jb.v) FROM ja JOIN jb ON ja.k = jb.k",
		"SELECT sum(DISTINCT v ORDER BY w) FROM ja JOIN jb ON ja.k = jb.k",
	] {
		assert_eq!(
			bind_in(sql, &catalog).err(),
			Some(PlanError::DistinctAggregateOrderByNotArgument),
			"{sql}"
		);
	}
}

#[test]
fn the_aggregates_that_lower_with_distinct_lower_when_ordered_by_an_argument() {
	for sql in [
		"SELECT count(DISTINCT x ORDER BY x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x DESC) FROM t",
		"SELECT avg(DISTINCT x + 1 ORDER BY (x + 1)) FROM t",
		"SELECT min(DISTINCT x ORDER BY x) FROM t",
		"SELECT max(DISTINCT x ORDER BY x) FROM t",
		"SELECT g, count(DISTINCT x / 20 ORDER BY x / 20) FROM t GROUP BY g",
	] {
		assert_lowered(sql);
	}
}

#[test]
fn every_order_by_expression_must_be_an_argument_not_only_the_first() {
	for sql in [
		"SELECT sum(DISTINCT x ORDER BY x, y) FROM t",
		"SELECT sum(DISTINCT x ORDER BY y, x) FROM t",
		"SELECT sum(DISTINCT x ORDER BY x, x, y) FROM t",
		"SELECT string_agg(DISTINCT g, ',' ORDER BY g, y) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn an_aggregate_with_several_arguments_may_be_ordered_by_any_of_them() {
	for sql in [
		"SELECT string_agg(DISTINCT g, ',' ORDER BY g) FROM t",
		"SELECT string_agg(DISTINCT g, g ORDER BY g) FROM t",
		"SELECT string_agg(DISTINCT g, g ORDER BY g, g) FROM t",
	] {
		assert_bound(sql);
	}
}

#[test]
fn a_filter_is_not_part_of_the_argument_the_order_by_is_held_against() {
	for sql in [
		"SELECT sum(DISTINCT x ORDER BY x) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY (x + 1)) FILTER (WHERE y > 0) FROM t",
		"SELECT count(DISTINCT x ORDER BY x) FILTER (WHERE y > 0) FROM t",
		"SELECT g, sum(DISTINCT x ORDER BY x) FILTER (WHERE y > 0) FROM t GROUP BY g",
	] {
		assert_bound(sql);
	}
	for sql in [
		"SELECT sum(DISTINCT x ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(DISTINCT x ORDER BY y) FILTER (WHERE x > 0) FROM t",
		"SELECT sum(DISTINCT x + 1 ORDER BY 1 + x) FILTER (WHERE y > 0) FROM t",
		"SELECT count(DISTINCT x ORDER BY x, y) FILTER (WHERE y > 0) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn without_distinct_the_order_by_may_name_any_expression() {
	for sql in [
		"SELECT sum(x ORDER BY y) FROM t",
		"SELECT array_agg(x ORDER BY y DESC) FROM t",
		"SELECT string_agg(g, ',' ORDER BY y) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y > 0) FROM t",
	] {
		assert_bound(sql);
	}
}

#[test]
fn without_an_order_by_distinct_has_nothing_to_hold_against_the_arguments() {
	for sql in [
		"SELECT count(DISTINCT x) FROM t",
		"SELECT sum(DISTINCT x + 1) FROM t",
		"SELECT sum(DISTINCT x) FILTER (WHERE y > 0) FROM t",
	] {
		assert_lowered(sql);
	}
}

#[test]
fn the_other_aggregates_of_the_query_do_not_decide_the_ones_that_are_refused() {
	assert_refused("SELECT sum(DISTINCT x ORDER BY y), count(DISTINCT x ORDER BY y) FROM t");
	assert_refused("SELECT sum(x ORDER BY y), count(DISTINCT x ORDER BY y) FROM t");
	assert_refused("SELECT count(DISTINCT x ORDER BY y), sum(x ORDER BY y) FROM t");
	assert_bound("SELECT count(DISTINCT x ORDER BY x), sum(DISTINCT x ORDER BY x) FROM t");
	assert_bound("SELECT sum(x ORDER BY x), count(DISTINCT x ORDER BY x) FROM t");
}

#[test]
fn aggregates_that_the_query_cannot_sort_alike_are_refused_for_that_first() {
	assert_eq!(
		bind("SELECT count(DISTINCT x ORDER BY x), sum(DISTINCT x ORDER BY y) FROM t").err(),
		Some(PlanError::UnsupportedExpression(
			"aggregates with different ORDER BY clauses in one query".to_string()
		))
	);
}

#[test]
fn an_order_by_that_is_not_an_argument_is_refused_for_that_before_the_volatile_argument() {
	for sql in [
		"SELECT sum(DISTINCT x + random() ORDER BY y) FROM t",
		"SELECT sum(DISTINCT x + random() ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT count(DISTINCT random() ORDER BY y) FROM t",
		"SELECT sum(DISTINCT x ORDER BY y + random()) FROM t",
		"SELECT sum(DISTINCT (SELECT max(y) FROM t) ORDER BY y) FROM t",
	] {
		assert_refused(sql);
	}
}

#[test]
fn a_volatile_order_by_that_is_written_as_the_argument_goes_on_to_the_volatile_refusal() {
	for sql in [
		"SELECT sum(DISTINCT x + random() ORDER BY x + random()) FROM t",
		"SELECT sum(DISTINCT random() ORDER BY random()) FROM t",
	] {
		assert_eq!(
			bind(sql).err(),
			Some(PlanError::UnsupportedExpression(
				"a volatile argument or a subquery in an aggregate with ORDER BY and FILTER or \
				 DISTINCT in its call"
					.to_string()
			)),
			"{sql}"
		);
	}
}

#[test]
fn the_refusal_has_the_message_and_sqlstate_postgresql_gives() {
	let error = PlanError::DistinctAggregateOrderByNotArgument;
	assert_eq!(
		error.to_string(),
		"in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list"
	);
	assert_eq!(error.pg_sqlstate(), "42P10");
}

#[test]
fn the_parameters_of_the_query_are_compared_by_position() {
	assert_bound("SELECT sum(DISTINCT x + $1 ORDER BY x + $1) FROM t");
	assert_bound("SELECT sum(DISTINCT $1::integer ORDER BY $1::integer) FROM t");
	assert_refused("SELECT sum(DISTINCT x + $1 ORDER BY x + $2) FROM t");
	assert_refused("SELECT sum(DISTINCT x + $1 ORDER BY x) FROM t");
}
