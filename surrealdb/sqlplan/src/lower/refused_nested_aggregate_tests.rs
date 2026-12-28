//! An aggregate call inside the call of another aggregate, in its arguments, its ORDER BY or its
//! FILTER, is refused when the statement is bound.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;

/// The result of binding `sql`, a PostgreSQL SELECT over `users(id, name)`.
fn bind(sql: &str) -> Result<BoundSelect, PlanError> {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "users", &["id", "name"]);
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
}

#[test]
fn an_aggregate_in_the_order_by_of_an_aggregate_call_is_a_nested_aggregate() {
	for sql in [
		"SELECT array_agg(id ORDER BY sum(id)) FROM users",
		"SELECT array_agg(id ORDER BY count(*) DESC) FROM users",
		"SELECT array_agg(id ORDER BY id, max(id)) FROM users",
		"SELECT string_agg(name, ',' ORDER BY max(id)) FROM users",
		"SELECT name, array_agg(id ORDER BY sum(id)) FROM users GROUP BY name",
		"SELECT array_agg(id ORDER BY sum(id) + 1) FROM users",
		"SELECT array_agg(id ORDER BY abs(sum(id))) FROM users",
		"SELECT array_agg(id ORDER BY CASE WHEN sum(id) > 1 THEN 1 ELSE 0 END) FROM users",
		"SELECT array_agg(id ORDER BY sum(id)::int) FROM users",
		"SELECT array_agg(id ORDER BY sum(id) BETWEEN 1 AND 2) FROM users",
		"SELECT array_agg(id ORDER BY sum(id) IS NULL) FROM users",
		"SELECT array_agg(id ORDER BY id IN (1, sum(id))) FROM users",
		"SELECT array_agg(id ORDER BY NOT (sum(id) > 1)) FROM users",
	] {
		let err = bind(sql).expect_err(sql);
		assert_eq!(err, PlanError::NestedAggregate, "{sql}");
		assert_eq!(err.pg_sqlstate(), "42803", "{sql}");
		assert_eq!(err.to_string(), "aggregate function calls cannot be nested", "{sql}");
	}
}

#[test]
fn an_aggregate_in_the_arguments_of_an_aggregate_call_is_a_nested_aggregate() {
	for sql in [
		"SELECT sum(count(id)) FROM users",
		"SELECT sum(max(id)) AS s FROM users GROUP BY sum(max(id))",
		"SELECT array_agg(sum(id)) FROM users",
		"SELECT sum(id + count(id)) FROM users",
		"SELECT max(abs(sum(id))) FROM users",
		"SELECT string_agg(name, max(name)) FROM users",
		"SELECT name FROM users GROUP BY name HAVING sum(count(id)) > 1",
		"SELECT sum(sum(id) FILTER (WHERE id > 1)) FROM users",
	] {
		let err = bind(sql).expect_err(sql);
		assert_eq!(err, PlanError::NestedAggregate, "{sql}");
		assert_eq!(err.pg_sqlstate(), "42803", "{sql}");
	}
}

#[test]
fn an_aggregate_in_the_filter_of_an_aggregate_call_is_not_allowed_there() {
	for sql in [
		"SELECT sum(id) FILTER (WHERE sum(id) > 1) FROM users",
		"SELECT count(*) FILTER (WHERE count(*) > 1) FROM users",
		"SELECT sum(id) FILTER (WHERE abs(max(id)) > 1) FROM users",
	] {
		let err = bind(sql).expect_err(sql);
		assert_eq!(err, PlanError::AggregateNotAllowed("FILTER".to_string()), "{sql}");
		assert_eq!(err.pg_sqlstate(), "42803", "{sql}");
		assert_eq!(err.to_string(), "aggregate functions are not allowed in FILTER", "{sql}");
	}
}

#[test]
fn a_window_function_in_the_order_by_of_an_aggregate_call_keeps_its_own_refusal() {
	for sql in [
		"SELECT array_agg(id ORDER BY row_number() OVER ()) FROM users",
		"SELECT array_agg(id ORDER BY sum(id) OVER ()) FROM users",
		"SELECT array_agg(id ORDER BY sum(id) OVER () + sum(id)) FROM users",
	] {
		let err = bind(sql).expect_err(sql);
		assert_eq!(err, PlanError::WindowNotAllowed("aggregate ORDER BY".to_string()), "{sql}");
		assert_eq!(err.pg_sqlstate(), "42P20", "{sql}");
	}
}

#[test]
fn an_aggregate_with_an_order_by_called_as_a_window_function_keeps_its_own_refusal() {
	let err = bind("SELECT array_agg(id ORDER BY sum(id)) OVER () FROM users")
		.expect_err("an aggregate ORDER BY under OVER");
	assert_eq!(
		err,
		PlanError::UnsupportedExpression(
			"aggregate ORDER BY is not implemented for window functions".to_string()
		)
	);
}

#[test]
fn an_aggregate_that_is_not_inside_the_call_of_an_aggregate_is_bound() {
	for sql in [
		"SELECT array_agg(id ORDER BY id) FROM users",
		"SELECT array_agg(id ORDER BY abs(id) DESC, name) FROM users",
		"SELECT sum(id) FILTER (WHERE id > 1) FROM users",
		"SELECT abs(sum(id)), count(*) + max(id) FROM users",
		"SELECT name FROM users GROUP BY name ORDER BY sum(id)",
		"SELECT name FROM users GROUP BY name HAVING sum(id) > 1 AND count(*) > 1",
		// The aggregate of a subquery folds the rows of the subquery.
		"SELECT array_agg(id ORDER BY (SELECT sum(id) FROM users)) FROM users",
		"SELECT sum((SELECT max(id) FROM users)) FROM users",
		"SELECT sum(id) FILTER (WHERE id > (SELECT max(id) FROM users)) FROM users",
		// An aggregate under a window function is an aggregate of the query that the window
		// function reads.
		"SELECT sum(count(id)) OVER () FROM users",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}
