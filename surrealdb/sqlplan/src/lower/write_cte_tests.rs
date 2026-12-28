// A catch-all arm in these tests reports the value a lowering produced instead of the one
// expected; naming every other variant would add nothing to that report.
#![allow(clippy::wildcard_enum_match_arm)]

//! The data-modifying statements in the `WITH` clause of a `SELECT` are planned apart from the
//! query that reads the rows they wrote, and run before it.

use surrealdb_expr::expr::{Expr, Output};
use surrealdb_pgsql::ast::stmt::Statement;
use surrealdb_types::ToSql;

use crate::PlanError;
use crate::catalog::EmptyCatalog;
use crate::dialect::DialectPolicy;
use crate::lower::write_cte::{PlannedQuery, QueryStep, plan_pgsql_select};

fn plan(sql: &str) -> Result<PlannedQuery, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	match &stmts[0] {
		Statement::Select(select) => plan_pgsql_select(select, &EmptyCatalog),
		other => panic!("a select was expected, not {other:?}"),
	}
}

fn refusal(sql: &str) -> String {
	plan(sql).expect_err(sql).to_string()
}

/// What each step binds, in order: a `$` for a variable bound to a plan, and `$` + `!` for a
/// variable bound to the rows a statement wrote.
fn steps(planned: &PlannedQuery) -> Vec<String> {
	planned
		.steps
		.iter()
		.map(|step| match step {
			QueryStep::Bind(binding) => format!("${}", binding.name),
			QueryStep::Write {
				variable,
				..
			} => format!("!{variable}"),
		})
		.collect()
}

/// The statement of the write step that binds `variable`.
fn statement<'a>(planned: &'a PlannedQuery, variable: &str) -> &'a Expr {
	planned
		.steps
		.iter()
		.find_map(|step| match step {
			QueryStep::Write {
				variable: name,
				statement,
			} if name == variable => Some(statement),
			_ => None,
		})
		.unwrap_or_else(|| panic!("no step binds {variable}: {:?}", steps(planned)))
}

#[test]
fn a_select_with_no_data_modifying_statement_plans_no_step() {
	for sql in
		["SELECT 1", "SELECT id FROM users", "WITH sq AS (SELECT id FROM users) SELECT id FROM sq"]
	{
		assert!(plan(sql).unwrap().steps.is_empty(), "{sql}");
	}
}

#[test]
fn an_insert_of_the_with_clause_outputs_the_rows_it_wrote() {
	let planned = plan(
		"WITH sq AS (INSERT INTO users (id, name) VALUES (DEFAULT, $1) RETURNING id, name) SELECT \
		 id, name FROM sq",
	)
	.unwrap();
	assert_eq!(steps(&planned), ["!_sql_wrote_0", "$_sql_cte_0"]);
	let Expr::Insert(insert) = statement(&planned, "_sql_wrote_0") else {
		panic!("an insert was expected");
	};
	assert!(matches!(insert.output, Some(Output::After)), "{:?}", insert.output);
	let plan = format!("{:?}", planned.plan);
	assert!(plan.contains("_sql_cte_0"), "{plan}");
	assert!(!plan.contains("_sql_wrote_0"), "the query reads the rows the clause yields: {plan}");
}

#[test]
fn an_update_of_the_with_clause_outputs_the_rows_as_they_are_after_it() {
	let planned = plan(
		"WITH sq AS (UPDATE users SET age = $1 WHERE users.name = $2 RETURNING id, name, age) \
		 SELECT id, name, age FROM sq",
	)
	.unwrap();
	let Expr::Update(update) = statement(&planned, "_sql_wrote_0") else {
		panic!("an update was expected");
	};
	assert!(matches!(update.output, Some(Output::After)), "{:?}", update.output);
}

#[test]
fn a_delete_of_the_with_clause_outputs_the_rows_as_they_were_before_it() {
	let planned = plan(
		"WITH sq AS (DELETE FROM users WHERE users.name = $1 RETURNING id, name) SELECT id, name \
		 FROM sq",
	)
	.unwrap();
	let Expr::Delete(delete) = statement(&planned, "_sql_wrote_0") else {
		panic!("a delete was expected");
	};
	assert!(matches!(delete.output, Some(Output::Before)), "{:?}", delete.output);
}

#[test]
fn every_query_of_the_clause_is_bound_in_the_order_it_is_written() {
	let planned = plan(
		"WITH a AS (SELECT 1 AS one), b AS (DELETE FROM t RETURNING id), c AS (INSERT INTO u (id) \
		 VALUES (1) RETURNING id) SELECT * FROM a, b, c",
	)
	.unwrap();
	assert_eq!(
		steps(&planned),
		["$_sql_cte_0", "!_sql_wrote_1", "$_sql_cte_1", "!_sql_wrote_2", "$_sql_cte_2"]
	);
}

#[test]
fn a_statement_the_query_does_not_read_is_still_planned() {
	let planned =
		plan("WITH sq AS (DELETE FROM users RETURNING id) SELECT count(*) FROM orders").unwrap();
	assert!(steps(&planned).contains(&"!_sql_wrote_0".to_owned()), "{:?}", steps(&planned));
}

#[test]
fn the_subqueries_of_a_write_of_the_with_clause_are_bound_before_it() {
	let planned = plan(
		"WITH sq AS (UPDATE t SET a = 1 WHERE b < (SELECT avg(b) FROM u) RETURNING a) SELECT a \
		 FROM sq",
	)
	.unwrap();
	assert_eq!(
		steps(&planned),
		["$_sql_subquery_0", "!_sql_wrote_0", "$_sql_cte_0"],
		"the subquery is bound before the write that reads it"
	);
	assert!(statement(&planned, "_sql_wrote_0").to_sql().contains("$_sql_subquery_0"));
}

#[test]
fn a_statement_without_a_returning_list_cannot_be_read() {
	let err = refusal("WITH sq AS (INSERT INTO t (a) VALUES (1)) SELECT * FROM sq");
	assert!(err.contains("does not have a RETURNING clause"), "{err}");
}

#[test]
fn a_statement_without_a_returning_list_is_planned_when_the_query_does_not_read_it() {
	let planned = plan("WITH sq AS (INSERT INTO t (a) VALUES (1)) SELECT 1").unwrap();
	assert_eq!(steps(&planned), ["!_sql_wrote_0"]);
	let Expr::Insert(insert) = statement(&planned, "_sql_wrote_0") else {
		panic!("an insert was expected");
	};
	assert!(matches!(insert.output, Some(Output::None)), "no row is read: {:?}", insert.output);
}

#[test]
fn a_data_modifying_statement_is_refused_below_the_top_of_the_statement() {
	for sql in [
		"SELECT 1 WHERE EXISTS (WITH sq AS (DELETE FROM t RETURNING a) SELECT a FROM sq)",
		"SELECT 1 UNION ALL (WITH sq AS (DELETE FROM t RETURNING a) SELECT a FROM sq)",
		"SELECT (WITH sq AS (DELETE FROM t RETURNING a) SELECT count(*) FROM sq)",
		"WITH outer_cte AS (WITH sq AS (DELETE FROM t RETURNING a) SELECT a FROM sq) SELECT * FROM \
		 outer_cte",
	] {
		let err = refusal(sql);
		assert!(
			err.contains(
				"WITH clause containing a data-modifying statement must be at the top level"
			),
			"{sql}: {err}"
		);
	}
}

#[test]
fn a_statement_that_does_not_lower_to_one_write_is_refused() {
	for (sql, what) in [
		(
			"WITH sq AS (INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = \
			 EXCLUDED.a WHERE t.a < 5 RETURNING id) SELECT id FROM sq",
			"INSERT ... ON CONFLICT DO UPDATE ... WHERE",
		),
		(
			"WITH sq AS (UPDATE t SET a = u.a FROM u WHERE t.id = u.id RETURNING t.id) SELECT id \
			 FROM sq",
			"UPDATE ... FROM",
		),
		(
			"WITH sq AS (DELETE FROM t USING u WHERE t.id = u.id RETURNING t.id) SELECT id FROM sq",
			"DELETE ... USING",
		),
		(
			"WITH sq AS (INSERT INTO t (id) SELECT id FROM u ORDER BY id LIMIT 1 RETURNING id) \
			 SELECT id FROM sq",
			"INSERT ... SELECT",
		),
	] {
		let err = refusal(sql);
		assert!(err.contains(what) && err.contains("in a WITH clause"), "{sql}: {err}");
	}
}

#[test]
fn a_plan_that_has_nowhere_to_run_the_statements_is_refused() {
	let stmts = surrealdb_pgsql::parse_statements(
		"WITH sq AS (DELETE FROM t RETURNING a) SELECT a FROM sq",
	)
	.unwrap();
	let Statement::Select(select) = &stmts[0] else {
		panic!("a select was expected");
	};
	let err =
		crate::bind_and_lower_pgsql(select, &EmptyCatalog, &DialectPolicy::postgres()).unwrap_err();
	assert!(err.to_string().contains("supported only in a SELECT that is run"), "{err}");
}

#[test]
fn a_statement_reads_the_queries_before_it_from_their_variables() {
	let planned = plan(
		"WITH p AS (SELECT id FROM t), a AS (DELETE FROM t WHERE id IN (SELECT id FROM p) \
		 RETURNING id) SELECT id FROM a",
	)
	.unwrap();
	assert_eq!(
		steps(&planned),
		["$_sql_cte_0", "$_sql_subquery_0", "!_sql_wrote_1", "$_sql_cte_1"],
		"the rows of `p` are bound once, where `p` stands in the clause"
	);
}

#[test]
fn a_statement_reads_the_rows_an_earlier_statement_wrote() {
	let planned = plan(
		"WITH a AS (DELETE FROM t RETURNING id), b AS (UPDATE u SET n = 1 WHERE id IN (SELECT id \
		 FROM a) RETURNING id) SELECT id FROM b",
	)
	.unwrap();
	assert_eq!(
		steps(&planned),
		["!_sql_wrote_0", "$_sql_cte_0", "$_sql_subquery_0", "!_sql_wrote_1", "$_sql_cte_1"]
	);
}

#[test]
fn a_statement_writes_the_table_even_when_a_query_of_the_clause_has_its_name() {
	let planned =
		plan("WITH t AS (SELECT 1 AS id), d AS (DELETE FROM t RETURNING id) SELECT id FROM d")
			.unwrap();
	let Expr::Delete(delete) = statement(&planned, "_sql_wrote_1") else {
		panic!("a delete was expected");
	};
	assert_eq!(delete.what.len(), 1);
	assert_eq!(delete.what[0].to_sql(), "t");
}

#[test]
fn a_statement_reads_the_tables_as_they_were_before_the_statement() {
	// What the clause wrote is read only through the rows its statements return: a part that
	// reads the table would see rows PostgreSQL does not show it.
	for sql in [
		"WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) SELECT count(*) FROM t",
		"WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) SELECT id FROM d WHERE id IN (SELECT \
		 id FROM t)",
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id), c AS (SELECT count(*) AS n FROM \
		 t) SELECT n FROM c",
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id), u AS (UPDATE t SET a = 1 \
		 RETURNING id) SELECT * FROM i, u",
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id), d AS (DELETE FROM t WHERE id = 3 \
		 RETURNING id) SELECT * FROM i, d",
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id), j AS (UPDATE u SET a = 1 WHERE \
		 id IN (SELECT id FROM t) RETURNING id) SELECT * FROM i, j",
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id), j AS (INSERT INTO t (id) VALUES \
		 (3) ON CONFLICT (id) DO NOTHING RETURNING id) SELECT * FROM i, j",
	] {
		let err = refusal(sql);
		assert!(
			err.contains("after a data-modifying WITH query wrote it")
				&& err.contains("PostgreSQL reads the table as it was before the statement"),
			"{sql}: {err}"
		);
	}
}

#[test]
fn a_table_the_clause_wrote_is_refused_whichever_way_the_query_spells_its_schema() {
	// The `public` schema is the one a name without a schema stands for.
	for sql in [
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id) SELECT * FROM public.t",
		"WITH i AS (INSERT INTO public.t (id) VALUES (3) RETURNING id) SELECT * FROM t",
		"WITH i AS (INSERT INTO public.t (id) VALUES (3) RETURNING id) SELECT * FROM public.t",
		"WITH i AS (INSERT INTO s1.t (id) VALUES (3) RETURNING id) SELECT * FROM s1.t",
	] {
		let err = refusal(sql);
		assert!(err.contains("after a data-modifying WITH query wrote it"), "{sql}: {err}");
	}
}

#[test]
fn a_table_of_another_schema_is_another_table() {
	for sql in [
		"WITH i AS (INSERT INTO s1.t (id) VALUES (3) RETURNING id) SELECT * FROM s2.t",
		"WITH i AS (INSERT INTO s1.t (id) VALUES (3) RETURNING id) SELECT * FROM t",
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id) SELECT * FROM s1.t",
	] {
		plan(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn a_with_query_nested_in_the_query_reads_the_tables_where_it_is_referenced() {
	let clause = "WITH d AS (DELETE FROM t RETURNING id) ";
	for body in [
		"SELECT (WITH x AS (SELECT * FROM t) SELECT count(*) FROM x)",
		"SELECT 1 WHERE EXISTS (WITH x AS (SELECT * FROM t) SELECT 1 FROM x)",
		"SELECT id FROM d UNION ALL (WITH x AS (SELECT id FROM t) SELECT id FROM x)",
		"(WITH x AS (SELECT id FROM t) SELECT id FROM x)",
	] {
		let sql = format!("{clause}{body}");
		let err = refusal(&sql);
		assert!(err.contains("after a data-modifying WITH query wrote it"), "{sql}: {err}");
	}
	// A query nothing references reads nothing, as in PostgreSQL, which does not run it.
	for body in [
		"SELECT (WITH x AS (SELECT * FROM t) SELECT 1)",
		"SELECT 1 WHERE EXISTS (WITH x AS (SELECT * FROM t) SELECT 1)",
		"(WITH x AS (SELECT id FROM t) SELECT 1 AS id)",
	] {
		let sql = format!("{clause}{body}");
		plan(&sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn a_part_that_reads_what_the_statements_do_not_write_or_reads_it_first_is_planned() {
	for sql in [
		// Another table.
		"WITH d AS (DELETE FROM t RETURNING id) SELECT count(*) FROM u",
		// The query reads the rows of the statement, which a variable holds.
		"WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d",
		// A query before the statement reads the table before the statement writes it.
		"WITH c AS (SELECT count(*) AS n FROM t), d AS (DELETE FROM t RETURNING id) SELECT n FROM \
		 c, d",
		"WITH p AS (SELECT id FROM t), d AS (DELETE FROM t WHERE id IN (SELECT id FROM p) \
		 RETURNING id) SELECT d.id FROM d, p",
		// A statement that does not read the rows of the table: an insert adds a row.
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id), j AS (INSERT INTO t (id) VALUES \
		 (4) RETURNING id) SELECT * FROM i, j",
		// A write before the statement is of another table.
		"WITH i AS (INSERT INTO u (id) VALUES (3) RETURNING id), d AS (DELETE FROM t RETURNING id) \
		 SELECT * FROM i, d",
	] {
		plan(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

#[test]
fn the_returning_list_of_a_statement_does_not_read_what_the_statement_wrote() {
	let err = refusal(
		"WITH i AS (INSERT INTO t (id) VALUES (3) RETURNING id, (SELECT count(*) FROM t) AS n) \
		 SELECT * FROM i",
	);
	assert!(err.contains("after a data-modifying WITH query wrote it"), "{err}");
}

#[test]
fn a_query_that_reads_another_is_bound_after_it_and_not_evaluated_per_reference() {
	let planned = plan(
		"WITH a AS (INSERT INTO t (id) VALUES (1) RETURNING id), b AS (SELECT id FROM a) SELECT x.id \
		 FROM b x, b y",
	)
	.unwrap();
	assert_eq!(steps(&planned), ["!_sql_wrote_0", "$_sql_cte_0", "$_sql_cte_1"]);
}

#[test]
fn a_name_the_clause_gives_to_two_queries_is_refused() {
	for sql in [
		"WITH a AS (INSERT INTO t (id) VALUES (1) RETURNING id), a AS (SELECT 2 AS id) SELECT id FROM a",
		"WITH a AS (SELECT 1 AS id), a AS (DELETE FROM t RETURNING id) SELECT id FROM a",
		"WITH a AS (DELETE FROM t RETURNING id), a AS (DELETE FROM u RETURNING id) SELECT id FROM a",
	] {
		let err = plan(sql).expect_err(sql);
		assert_eq!(err, PlanError::DuplicateWithQuery("a".into()), "{sql}");
		assert_eq!(err.pg_sqlstate(), "42712", "{sql}");
		assert_eq!(err.to_string(), "WITH query name \"a\" specified more than once", "{sql}");
	}
}

#[test]
fn an_aggregate_or_a_window_function_in_a_returning_list_is_refused() {
	for sql in [
		"WITH d AS (DELETE FROM t RETURNING count(*)) SELECT * FROM d",
		"WITH d AS (DELETE FROM t RETURNING row_number() OVER ()) SELECT * FROM d",
	] {
		let err = refusal(sql);
		assert!(
			err.contains("an aggregate or a window function in a RETURNING list"),
			"{sql}: {err}"
		);
	}
}

#[test]
fn a_with_clause_inside_a_statement_of_the_clause_is_refused() {
	for sql in [
		"WITH d AS (WITH p AS (SELECT 1 AS x) DELETE FROM t WHERE id IN (SELECT x FROM p) \
		 RETURNING id) SELECT * FROM d",
		"WITH i AS (WITH p AS (SELECT 7 AS x) INSERT INTO t (id) SELECT x FROM p RETURNING id) \
		 SELECT * FROM i",
	] {
		let err = refusal(sql);
		assert!(
			err.contains("a WITH clause inside a data-modifying statement of a WITH clause"),
			"{sql}: {err}"
		);
	}
}
