//! An aggregate call in a clause of a query that holds no groups of rows to fold (`WHERE`, a join
//! condition, `GROUP BY`, `LIMIT`, `OFFSET`, a function in `FROM`) is refused when the statement
//! is bound, with or without an `ORDER BY` in the call, and none of its sort keys is recorded for
//! the query.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;

/// The result of binding `sql`, a PostgreSQL SELECT over `t(g, x, y)` and `u(g, x, y)`.
fn bind(sql: &str) -> Result<BoundSelect, PlanError> {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &["g", "x", "y"]);
	catalog.define_table(None, "u", &["g", "x", "y"]);
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
}

fn refused_in(place: &str, queries: &[&str]) {
	for sql in queries {
		let err = bind(sql).expect_err(sql);
		assert_eq!(err, PlanError::AggregateNotAllowed(place.to_string()), "{sql}");
		assert_eq!(err.pg_sqlstate(), "42803", "{sql}");
		assert_eq!(err.to_string(), format!("aggregate functions are not allowed in {place}"));
	}
}

#[test]
fn an_aggregate_in_the_where_clause_is_not_allowed_there() {
	refused_in(
		"WHERE",
		&[
			"SELECT x FROM t WHERE sum(x) > 0",
			"SELECT x FROM t WHERE sum(x ORDER BY y) > 0",
			"SELECT x FROM t WHERE count(*) > 0",
			"SELECT x FROM t WHERE x > 0 OR sum(x) > 0",
			"SELECT x FROM t WHERE sum(x ORDER BY y) > 0 AND x > 1",
			"SELECT x FROM t WHERE x = ANY (SELECT x FROM u WHERE sum(x ORDER BY y) > 0)",
			"SELECT x FROM t WHERE abs(max(x ORDER BY y)) > 0",
			"SELECT x FROM t WHERE sum(x ORDER BY y) FILTER (WHERE y > 0) > 0",
			"SELECT x FROM t WHERE array_agg(x ORDER BY y) IS NOT NULL",
			"SELECT g, sum(x) FROM t WHERE sum(x ORDER BY y) > 0 GROUP BY g",
			"SELECT x FROM t WHERE x IN (SELECT x FROM u) AND sum(x ORDER BY y) > 0",
		],
	);
}

#[test]
fn an_aggregate_in_a_join_condition_is_not_allowed_there() {
	refused_in(
		"JOIN conditions",
		&[
			"SELECT t.x FROM t JOIN u ON sum(t.x) > 0",
			"SELECT t.x FROM t JOIN u ON sum(t.x ORDER BY t.y) > 0",
			"SELECT t.x FROM t LEFT JOIN u ON t.x = u.x AND count(*) > 0",
			"SELECT t.x FROM t RIGHT JOIN u ON max(t.x ORDER BY t.y) > 0",
			"SELECT t.x FROM t FULL JOIN u ON max(t.x ORDER BY t.y) > 0",
			"SELECT t.x FROM t JOIN u ON t.g = u.g JOIN t t2 ON sum(t2.x ORDER BY t2.y) > 0",
			"SELECT t.x FROM t t1 JOIN t ON t1.g = t.g AND sum(t1.x) > 0 WHERE t1.x > 0",
		],
	);
}

#[test]
fn an_aggregate_in_group_by_limit_offset_or_a_from_function_is_not_allowed_there() {
	refused_in(
		"GROUP BY",
		&["SELECT x FROM t GROUP BY sum(x)", "SELECT x FROM t GROUP BY sum(x ORDER BY y)"],
	);
	refused_in(
		"LIMIT",
		&["SELECT x FROM t LIMIT sum(x)", "SELECT x FROM t LIMIT sum(x ORDER BY y)"],
	);
	refused_in(
		"OFFSET",
		&["SELECT x FROM t OFFSET sum(x)", "SELECT x FROM t OFFSET sum(x ORDER BY y)"],
	);
	refused_in(
		"functions in FROM",
		&[
			"SELECT x FROM generate_series(1, sum(1)) AS x",
			"SELECT x FROM generate_series(1, sum(1 ORDER BY 1)) AS x",
		],
	);
}

#[test]
fn an_aggregate_in_the_filter_of_an_aggregate_is_not_allowed_there() {
	refused_in(
		"FILTER",
		&[
			"SELECT count(*) FILTER (WHERE sum(x) > 0) FROM t",
			"SELECT sum(x ORDER BY y) FILTER (WHERE sum(x ORDER BY y) > 0) FROM t",
		],
	);
}

#[test]
fn a_refused_call_records_no_sort_key_for_the_query() {
	// The select list is bound before the WHERE clause, so a key the refused call had recorded
	// would make the query one with two orderings.
	refused_in(
		"WHERE",
		&[
			"SELECT sum(x ORDER BY y) FROM t WHERE sum(x ORDER BY x) > 0",
			"SELECT sum(x ORDER BY y), max(x ORDER BY y) FROM t WHERE sum(x ORDER BY g) > 0",
			"SELECT sum(x ORDER BY y) FROM t WHERE sum(random() ORDER BY x) > 0",
			"SELECT sum(x) FROM t WHERE sum(x ORDER BY y) > 0",
			"SELECT sum(x ORDER BY y) FROM t WHERE sum(random()) > 0",
		],
	);
	// The join conditions are bound before the select list.
	refused_in(
		"JOIN conditions",
		&[
			"SELECT sum(t.x ORDER BY t.x) FROM t JOIN u ON sum(t.x ORDER BY t.y) > 0",
			"SELECT sum(t.x) FROM t JOIN u ON sum(t.x ORDER BY t.y) > 0",
			"SELECT sum(t.x ORDER BY t.y) FROM t JOIN u ON sum(random()) > 0",
		],
	);
	refused_in("LIMIT", &["SELECT sum(x ORDER BY y) FROM t LIMIT sum(x ORDER BY x)"]);
}

#[test]
fn a_window_function_in_the_where_clause_keeps_its_own_refusal() {
	for sql in [
		"SELECT x FROM t WHERE sum(x) OVER () > 0",
		"SELECT x FROM t WHERE row_number() OVER () > 0",
	] {
		let err = bind(sql).expect_err(sql);
		assert_eq!(err, PlanError::WindowNotAllowed("WHERE clause".to_string()), "{sql}");
		assert_eq!(err.pg_sqlstate(), "42P20", "{sql}");
	}
}

#[test]
fn an_aggregate_of_a_clause_that_allows_it_is_bound() {
	for sql in [
		"SELECT sum(x ORDER BY y) FROM t",
		"SELECT sum(x ORDER BY y) FROM t WHERE x > 0",
		"SELECT g, sum(x ORDER BY y) FROM t WHERE x > 0 GROUP BY g HAVING sum(x ORDER BY y) > 0",
		"SELECT g FROM t GROUP BY g HAVING sum(x ORDER BY y) > 0 ORDER BY sum(x ORDER BY y)",
		"SELECT g FROM t WHERE x > 0 GROUP BY g HAVING count(*) > 1 ORDER BY max(y) LIMIT 5",
		"SELECT count(*) FROM t WHERE x > 0 HAVING count(*) > 1",
		"SELECT sum(x) FILTER (WHERE y > 0), max(y) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y > 0), sum(y ORDER BY y) FROM t",
		"SELECT t.x FROM t JOIN u ON t.g = u.g WHERE t.x > 0 ORDER BY t.x LIMIT 3 OFFSET 1",
		"SELECT sum(t.x ORDER BY t.y) FROM t JOIN u ON t.g = u.g",
		"SELECT sum(x) OVER () FROM t",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn an_aggregate_of_a_subquery_in_a_refused_clause_folds_the_rows_of_the_subquery() {
	for sql in [
		"SELECT x FROM t WHERE x > (SELECT sum(x ORDER BY y) FROM u)",
		"SELECT x FROM t WHERE x IN (SELECT sum(x ORDER BY y) FROM u GROUP BY g)",
		"SELECT x FROM t WHERE EXISTS (SELECT 1 FROM u GROUP BY g HAVING sum(x ORDER BY y) > 0)",
		"SELECT sum(x ORDER BY y) FROM t WHERE x IN (SELECT sum(x ORDER BY g) FROM u)",
		"SELECT t.x FROM t JOIN u ON t.x > (SELECT max(x ORDER BY y) FROM u)",
		"SELECT x FROM t LIMIT (SELECT count(*) FROM u)",
		"SELECT x FROM t OFFSET (SELECT sum(x ORDER BY y) FROM u)",
		"SELECT x FROM t GROUP BY (SELECT sum(x ORDER BY y) FROM u), x",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn an_aggregate_of_a_derived_table_or_a_common_table_expression_is_bound() {
	for sql in [
		"SELECT s FROM (SELECT sum(x ORDER BY y) AS s FROM t) AS d WHERE s > 0",
		"SELECT d.s FROM t JOIN (SELECT sum(x ORDER BY y) AS s FROM t) AS d ON d.s > t.x",
		"WITH c AS (SELECT sum(x ORDER BY y) AS s FROM t) SELECT s FROM c WHERE s > 0",
		"WITH c AS (SELECT g, sum(x ORDER BY y) AS s FROM t GROUP BY g) SELECT t.x FROM t JOIN c ON \
		 c.s > t.x",
	] {
		bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}
