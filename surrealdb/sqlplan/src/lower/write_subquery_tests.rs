// A catch-all arm in these tests reports the value a lowering produced instead of the one
// expected; naming every other variant would add nothing to that report.
#![allow(clippy::wildcard_enum_match_arm)]

//! The subqueries of the expressions of a write, and the `WITH` clause in front of it, are planned
//! as reads and bound before the write runs.

use std::ops::ControlFlow;

use surrealdb_expr::expr::logical::{LogicalExpr, LogicalOp};
use surrealdb_pgsql::ast::stmt::Statement;
use surrealdb_types::ToSql;

use crate::PlanError;
use crate::catalog::EmptyCatalog;
use crate::lower::write::{
	PlannedWrite, lower_pgsql_update, plan_pgsql_delete, plan_pgsql_insert, plan_pgsql_update,
};

fn plan(sql: &str) -> Result<PlannedWrite, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	match &stmts[0] {
		Statement::Insert(s) => plan_pgsql_insert(s, &EmptyCatalog),
		Statement::Update(s) => plan_pgsql_update(s, &EmptyCatalog),
		Statement::Delete(s) => plan_pgsql_delete(s, &EmptyCatalog),
		other => panic!("a write was expected, not {other:?}"),
	}
}

/// The variables the plan of a binding reads, whatever plan nested in it reads them.
fn variables_read(plan: &LogicalOp) -> Vec<String> {
	let mut names = Vec::new();
	let _: Result<(), ()> = plan.visit_scalars_deep(&mut |scalar| {
		let _: ControlFlow<()> = scalar.visit_deep(&mut |expr| {
			if let LogicalExpr::Param(param) = expr {
				names.push(param.as_str().to_owned());
			}
			ControlFlow::Continue(())
		});
		Ok(())
	});
	names
}

fn names(write: &PlannedWrite) -> Vec<&str> {
	write.bindings.iter().map(|binding| binding.name.as_str()).collect()
}

const AVERAGE: &str = "WITH average_price AS (SELECT avg(price) AS value FROM products) UPDATE products SET cheap = \
	 true WHERE price < (SELECT * FROM average_price)";

#[test]
fn a_write_with_no_subquery_binds_nothing() {
	for sql in [
		"UPDATE products SET cheap = true WHERE price < 10",
		"DELETE FROM products WHERE price < 10",
		"INSERT INTO products (price) VALUES (10)",
		"WITH unused AS (SELECT 1 AS one) UPDATE products SET cheap = true",
	] {
		let write = plan(sql).unwrap();
		assert!(write.bindings.is_empty(), "{sql}");
	}
}

#[test]
fn a_subquery_of_an_update_is_bound_to_a_variable_the_write_reads() {
	let write =
		plan("UPDATE products SET cheap = true WHERE price < (SELECT avg(price) FROM products)")
			.unwrap();
	assert_eq!(write.bindings.len(), 1);
	assert_eq!(write.bindings[0].name, "_sql_subquery_0");
	assert!(matches!(write.bindings[0].plan, LogicalOp::Eval(_)), "{:?}", write.bindings[0].plan);
	let text = write.statement.to_sql();
	assert!(text.contains("$_sql_subquery_0"), "{text}");
	assert!(!text.contains("SELECT"), "{text}");
}

#[test]
fn a_common_table_expression_is_read_by_the_subqueries_of_the_write() {
	let write = plan(AVERAGE).unwrap();
	// The rows of the common table expression are bound in front of the subquery that reads them.
	assert_eq!(names(&write), ["_sql_cte_0", "_sql_subquery_0"]);
	assert!(write.statement.to_sql().contains("$_sql_subquery_0"));
	assert_eq!(variables_read(&write.bindings[1].plan), ["_sql_cte_0"]);
	assert_eq!(variables_read(&write.bindings[0].plan), Vec::<String>::new());
}

#[test]
fn each_subquery_of_a_write_is_bound_in_the_order_it_is_met() {
	let write = plan(
		"WITH n AS (SELECT count(*) AS value FROM products) DELETE FROM products WHERE price > \
		 (SELECT avg(price) FROM products) OR price = (SELECT * FROM n)",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_subquery_0", "_sql_cte_0", "_sql_subquery_1"]);
}

#[test]
fn the_values_and_the_returning_list_of_an_insert_read_subqueries() {
	let write = plan(
		"WITH n AS (SELECT count(*) AS value FROM users) INSERT INTO users (username, admin) \
		 VALUES ('a', ((SELECT * FROM n) = 0)) RETURNING admin, (SELECT * FROM n) AS seen",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_cte_0", "_sql_subquery_0", "_sql_subquery_1"]);
}

#[test]
fn a_common_table_expression_that_several_subqueries_read_is_bound_once() {
	// A volatile expression of the common table expression is evaluated once, so every reference
	// sees the same row, as in PostgreSQL.
	for sql in [
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c), b = (SELECT v FROM c)",
		"WITH c AS MATERIALIZED (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c), b = \
		 (SELECT v FROM c)",
		"WITH c AS NOT MATERIALIZED (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c) \
		 WHERE (SELECT v FROM c) > 0",
		"WITH c AS (SELECT random() AS v) DELETE FROM t WHERE a = (SELECT v FROM c) OR b IN \
		 (SELECT v FROM c)",
		"WITH c AS (SELECT random() AS v) INSERT INTO t (a, b) VALUES ((SELECT v FROM c), (SELECT v \
		 FROM c)) RETURNING (SELECT v FROM c)",
	] {
		let write = plan(sql).unwrap();
		let cte: Vec<_> =
			write.bindings.iter().filter(|binding| binding.name.starts_with("_sql_cte_")).collect();
		assert_eq!(cte.len(), 1, "{sql}");
		assert_eq!(write.bindings[0].name, "_sql_cte_0", "{sql}");
		let subqueries = &write.bindings[1..];
		assert!(subqueries.len() >= 2, "{sql}");
		for binding in subqueries {
			assert_eq!(variables_read(&binding.plan), ["_sql_cte_0"], "{sql}");
		}
	}
}

#[test]
fn a_common_table_expression_that_another_reads_is_bound_before_it_and_once() {
	let write = plan(
		"WITH a AS (SELECT random() AS v), b AS (SELECT v + 1 AS w FROM a) UPDATE t SET x = (SELECT \
		 w FROM b), y = (SELECT v FROM a)",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_cte_0", "_sql_cte_1", "_sql_subquery_0", "_sql_subquery_1"]);
	assert_eq!(variables_read(&write.bindings[1].plan), ["_sql_cte_0"]);
	assert_eq!(variables_read(&write.bindings[2].plan), ["_sql_cte_1"]);
	assert_eq!(variables_read(&write.bindings[3].plan), ["_sql_cte_0"]);
}

#[test]
fn a_common_table_expression_that_no_subquery_reads_is_not_evaluated() {
	let write = plan(
		"WITH unread AS (SELECT 1 / 0 AS v), read AS (SELECT 2 AS v) UPDATE t SET a = (SELECT v \
		 FROM read)",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_cte_1", "_sql_subquery_0"]);
}

#[test]
fn a_reference_that_names_the_columns_of_a_common_table_expression_reads_the_rows_it_holds() {
	// Whatever way a reference names the common table expression, its rows are bound once, and
	// every reference reads them.
	for sql in [
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT x FROM c AS d(x)), b = (SELECT x \
		 FROM c AS d(x))",
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c AS d), b = (SELECT v FROM \
		 c AS d)",
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT x FROM c AS d(x)), b = (SELECT v \
		 FROM c)",
		"WITH c AS (SELECT random() AS v, 1 AS w) UPDATE t SET a = (SELECT x FROM c AS d(x)), b = \
		 (SELECT w FROM c AS d(x))",
		"WITH c(p, q) AS (SELECT random(), 1) UPDATE t SET a = (SELECT x FROM c AS d(x)), b = \
		 (SELECT q FROM c AS d(x))",
		"WITH c AS (SELECT random() AS v) DELETE FROM t WHERE a = (SELECT x FROM c AS d(x)) OR b IN \
		 (SELECT x FROM c AS d(x))",
		"WITH c AS (SELECT random() AS v) INSERT INTO t (a, b) VALUES ((SELECT x FROM c AS d(x)), \
		 (SELECT x FROM c AS d(x)))",
	] {
		let write = plan(sql).unwrap();
		let cte: Vec<_> =
			write.bindings.iter().filter(|binding| binding.name.starts_with("_sql_cte_")).collect();
		assert_eq!(cte.len(), 1, "{sql}");
		assert_eq!(write.bindings[0].name, "_sql_cte_0", "{sql}");
		let subqueries = &write.bindings[1..];
		assert!(subqueries.len() >= 2, "{sql}");
		for binding in subqueries {
			assert_eq!(variables_read(&binding.plan), ["_sql_cte_0"], "{sql}");
		}
	}
}

#[test]
fn a_reference_that_renames_the_columns_reads_them_under_its_names() {
	const RENAMED: &str =
		"Subquery(LogicalSubquery { input: Project(LogicalProject { input: Values(";
	let plan_of = |sql: &str| format!("{:?}", plan(sql).unwrap().bindings[1].plan);
	// The column the list names is read from the row under the name the query gives it, and
	// answers under the name of the list.
	let text =
		plan_of("WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT x FROM c AS d(x))");
	assert!(text.contains(RENAMED), "{text}");
	assert!(
		text.contains("Field(\"v\"), alias: Some(OutputPath { parts: [Field(\"x\")]"),
		"{text}"
	);
	// A column the list does not reach keeps its name.
	let text = plan_of(
		"WITH c AS (SELECT random() AS v, 1 AS w) UPDATE t SET a = (SELECT w FROM c AS d(x))",
	);
	assert!(
		text.contains("Field(\"w\"), alias: Some(OutputPath { parts: [Field(\"w\")]"),
		"{text}"
	);
	// Names that trade places are each read from the column they come from.
	let text =
		plan_of("WITH c AS (SELECT 1 AS a, 2 AS b) UPDATE t SET a = (SELECT a FROM c AS d(b, a))");
	assert!(
		text.contains("Field(\"a\"), alias: Some(OutputPath { parts: [Field(\"b\")]"),
		"{text}"
	);
	assert!(
		text.contains("Field(\"b\"), alias: Some(OutputPath { parts: [Field(\"a\")]"),
		"{text}"
	);
	// A list that renames nothing, and a reference that gives no list, read the rows as they are.
	for sql in [
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c AS d(v))",
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c AS d)",
		"WITH c AS (SELECT random() AS v) UPDATE t SET a = (SELECT v FROM c)",
	] {
		let text = plan_of(sql);
		assert!(!text.contains(RENAMED), "{sql}: {text}");
		assert!(text.contains("Values("), "{sql}: {text}");
	}
}

#[test]
fn a_scalar_subquery_binds_its_rows_and_the_write_checks_their_number_where_it_reads_them() {
	let write = plan("UPDATE t SET a = (SELECT b FROM u)").unwrap();
	assert_eq!(names(&write), ["_sql_subquery_0"]);
	let text = write.statement.to_sql();
	assert!(text.contains("array::len($_sql_subquery_0) > 1"), "{text}");
	assert!(text.contains("THROW"), "{text}");
	assert!(
		text.contains("more than one row returned by a subquery used as an expression"),
		"{text}"
	);
	// The binding holds the rows, and raises nothing itself.
	let binding = format!("{:?}", write.bindings[0].plan);
	assert!(!binding.contains("more than one row"), "{binding}");
	assert!(!binding.contains("Throw"), "{binding}");
	// The other kinds of subquery are the variable, read as it is.
	for sql in [
		"UPDATE t SET a = ARRAY(SELECT b FROM u)",
		"UPDATE t SET a = 1 WHERE EXISTS (SELECT b FROM u)",
		"UPDATE t SET a = 1 WHERE c IN (SELECT b FROM u)",
	] {
		let text = plan(sql).unwrap().statement.to_sql();
		assert!(!text.contains("THROW"), "{sql}: {text}");
	}
}

#[test]
fn exists_in_and_array_subqueries_are_bound_too() {
	for sql in [
		"UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM u)",
		"UPDATE t SET a = 1 WHERE b IN (SELECT b FROM u)",
		"UPDATE t SET a = 1 WHERE b NOT IN (SELECT b FROM u)",
		"UPDATE t SET a = ARRAY(SELECT b FROM u)",
	] {
		assert_eq!(plan(sql).unwrap().bindings.len(), 1, "{sql}");
	}
}

/// PostgreSQL 18.4 refuses each of these as a syntax error (42601), with these words.
#[test]
fn a_subquery_that_selects_the_wrong_number_of_columns_is_refused_as_postgresql_refuses_it() {
	for (sql, message) in [
		("UPDATE t SET a = 1 WHERE b IN (SELECT b, c FROM u)", "subquery has too many columns"),
		(
			"UPDATE t SET a = 1 WHERE b NOT IN (SELECT b, c, d FROM u)",
			"subquery has too many columns",
		),
		("DELETE FROM t WHERE b IN (SELECT b, c FROM u)", "subquery has too many columns"),
		("UPDATE t SET a = 1 WHERE b IN (SELECT FROM u)", "subquery has too few columns"),
		("UPDATE t SET a = 1 WHERE b NOT IN (SELECT FROM u)", "subquery has too few columns"),
		("UPDATE t SET a = (SELECT b, c FROM u)", "subquery must return only one column"),
		("UPDATE t SET a = (SELECT FROM u)", "subquery must return only one column"),
		(
			"UPDATE t SET a = 1 WHERE b = (SELECT b, c FROM u)",
			"subquery must return only one column",
		),
		("UPDATE t SET a = ARRAY(SELECT b, c FROM u)", "subquery must return only one column"),
		("UPDATE t SET a = ARRAY(SELECT FROM u)", "subquery must return only one column"),
		("INSERT INTO t (a) VALUES ((SELECT b, c FROM u))", "subquery must return only one column"),
	] {
		let err = plan(sql).expect_err(sql);
		assert_eq!(err.to_string(), message, "{sql}");
		assert_eq!(err.pg_sqlstate(), "42601", "{sql}");
	}
}

#[test]
fn exists_takes_a_subquery_of_any_number_of_columns() {
	for sql in [
		"DELETE FROM t WHERE EXISTS (SELECT FROM u)",
		"DELETE FROM t WHERE EXISTS (SELECT b FROM u)",
		"DELETE FROM t WHERE EXISTS (SELECT b, c FROM u)",
		"DELETE FROM t WHERE NOT EXISTS (SELECT b, c, d FROM u)",
	] {
		assert_eq!(plan(sql).expect(sql).bindings.len(), 1, "{sql}");
	}
}

#[test]
fn a_subquery_that_reads_the_row_of_the_write_is_refused() {
	for sql in [
		"UPDATE t SET a = (SELECT max(x) FROM u WHERE u.k = t.k)",
		"DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
	] {
		assert!(plan(sql).is_err(), "{sql}");
	}
}

/// A subquery nested in the subquery of a write that reads a column of the row the write is at is
/// refused with the same message as one a level up: the write is lowered with no row for the
/// subqueries to read, so the column of the table of the write is not found, at any depth.
#[test]
fn a_subquery_nested_two_levels_that_reads_the_row_of_the_write_is_refused() {
	for sql in [
		"UPDATE t SET a = (SELECT (SELECT o.w FROM o WHERE o.k = t.k) FROM p LIMIT 1)",
		"UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM o WHERE o.w > (SELECT max(i.w) FROM i WHERE i.k = t.k))",
		"DELETE FROM t WHERE EXISTS (SELECT 1 FROM o WHERE o.w > (SELECT max(i.w) FROM i WHERE i.k = t.k))",
	] {
		let error = plan(sql).expect_err(sql);
		assert!(
			matches!(
				&error,
				PlanError::UnsupportedStatement(message)
					if message.contains("reads the row of the write it is in (table \"t\")")
			),
			"{sql}: {error:?}"
		);
	}
}

/// A column of a table that the subquery of a write reads, read from a subquery two levels below
/// the one that holds the table, is carried through a parameter that the query between them binds
/// when it is entered, as it is in a read. The write is the query above the subquery, so the
/// level in the name of the parameter is 1.
#[test]
fn a_subquery_nested_two_levels_reads_a_column_of_the_table_of_the_subquery_above_it() {
	let write = plan(
		"UPDATE t SET v = (SELECT (SELECT count(*) FROM i WHERE i.w > (SELECT o.w)) FROM o WHERE o.k = 2) \
		 WHERE id IN (SELECT o.k FROM o WHERE o.w < (SELECT max(i.w) FROM i WHERE i.k > (SELECT o.k)))",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_subquery_0", "_sql_subquery_1"]);
	for binding in &write.bindings {
		let text = binding.plan.to_string();
		assert!(text.contains("Let[$__sql_outer_1_0]"), "{}: {text}", binding.name);
		assert!(variables_read(&binding.plan).iter().any(|name| name == "__sql_outer_1_0"));
	}
}

#[test]
fn the_values_of_a_conditional_upsert_read_subqueries() {
	let write = plan(
		"INSERT INTO t (k, v) VALUES (1, (SELECT max(n) FROM src)) ON CONFLICT (k) DO UPDATE SET v = \
		 excluded.v WHERE t.v < 100",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_subquery_0"]);
	assert!(write.statement.to_sql().contains("$_sql_subquery_0"), "{}", write.statement.to_sql());

	let write = plan(
		"WITH m AS (SELECT max(n) AS x FROM src) INSERT INTO t (k, v) VALUES (1, (SELECT x FROM m)) \
		 ON CONFLICT (k) DO UPDATE SET v = (SELECT x FROM m) + 1 WHERE t.v < 100",
	)
	.unwrap();
	assert_eq!(names(&write), ["_sql_cte_0", "_sql_subquery_0", "_sql_subquery_1"]);
}

#[test]
fn a_data_modifying_common_table_expression_is_refused() {
	let err = plan("WITH ins AS (INSERT INTO t (a) VALUES (1) RETURNING a) UPDATE u SET b = 1")
		.unwrap_err();
	assert!(err.to_string().contains("data-modifying statement in a WITH clause"), "{err}");
}

#[test]
fn an_insert_select_that_reads_a_common_table_expression_is_refused() {
	// The source of an `INSERT ... SELECT` reads one plain table, so a name that a common table
	// expression of the statement bears would be read as the table of that name.
	for sql in [
		"WITH c AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM c",
		"WITH c AS (SELECT 1 AS id) INSERT INTO t (id) SELECT d.id FROM c AS d WHERE d.id > 0",
		"WITH a AS (SELECT 1 AS id), c(id) AS (SELECT 2) INSERT INTO t (id) SELECT id FROM c",
		"WITH c AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM c ON CONFLICT (id) DO NOTHING",
	] {
		let err = plan(sql).expect_err(sql);
		assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err}");
		assert_eq!(
			err.to_string(),
			"unsupported statement: an INSERT ... SELECT that reads the common table expression \
			 \"c\"",
			"{sql}"
		);
	}
	// A common table expression the source does not read, and a table the statement names with a
	// schema, are not the expression.
	for sql in [
		"WITH c AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM u",
		"WITH c AS (SELECT 1 AS id) INSERT INTO t (id) SELECT id FROM public.c",
		"INSERT INTO t (id) SELECT id FROM c",
	] {
		plan(sql).expect(sql);
	}
}

#[test]
fn a_subquery_in_the_select_of_an_insert_select_is_refused_in_so_many_words() {
	for sql in [
		"INSERT INTO t (a) SELECT (SELECT max(b) FROM v) FROM u",
		"INSERT INTO t (a) SELECT a FROM u WHERE b = (SELECT max(b) FROM v)",
		"INSERT INTO t (a) SELECT a FROM u WHERE b IN (SELECT b FROM v)",
		"INSERT INTO t (a) SELECT a FROM u WHERE EXISTS (SELECT 1 FROM v)",
		"INSERT INTO t (a) SELECT ARRAY(SELECT b FROM v) FROM u",
	] {
		let err = plan(sql).expect_err(sql);
		assert_eq!(
			err.to_string(),
			"unsupported statement: an INSERT ... SELECT whose SELECT holds a subquery",
			"{sql}"
		);
	}
}

#[test]
fn a_write_lowered_alone_has_nowhere_to_bind_a_subquery() {
	let update = |sql: &str| {
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
		let Statement::Update(update) = &stmts[0] else {
			panic!("an update was expected");
		};
		lower_pgsql_update(update, &EmptyCatalog)
	};
	assert!(update("UPDATE t SET a = 1 WHERE b < (SELECT 1)").is_err());
	assert!(update("UPDATE t SET a = 1 WHERE b < 1").is_ok());
}
