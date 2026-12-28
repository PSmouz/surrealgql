//! The `ORDER BY` after a parenthesised first operand reads the columns the group answers, and a
//! column it names that the group does not answer is an error wherever every column of the group
//! has a name its rows hold it under: an alias, or the column, function, aggregate or variable it
//! reads. A group with a column that has no such name, an operator or a literal, leaves the
//! clause free to name any column.
//!
//! The error is the one PostgreSQL 18.4 gives. For MySQL these follow the manual, which names an
//! unaliased output by its expression and reports an unknown column; they were not compared with
//! a MySQL server.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::{bind_and_lower_mysql, bind_and_lower_pgsql};

#[derive(Clone, Copy, Debug)]
enum Dialect {
	Postgres,
	MySql,
}

const DIALECTS: [Dialect; 2] = [Dialect::Postgres, Dialect::MySql];

fn lower(dialect: Dialect, sql: &str) -> Result<String, PlanError> {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t1", &["a"]);
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_pgsql(select, &catalog, &DialectPolicy::postgres())
				.map(|plan| format!("{plan:?}"))
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_mysql(select, &catalog, &DialectPolicy::mysql())
				.map(|plan| format!("{plan:?}"))
		}
	}
}

fn refused(dialect: Dialect, sql: &str) {
	match lower(dialect, sql) {
		Ok(_) => panic!("{dialect:?}: {sql}: planned"),
		Err(e) => assert!(
			e.to_string().contains("typo"),
			"{dialect:?}: {sql}: names the column in its error: {e}"
		),
	}
}

#[test]
fn a_name_the_group_does_not_answer_is_an_error_for_an_alias_a_column_and_a_function() {
	for dialect in DIALECTS {
		for sql in [
			"(SELECT 1 AS k UNION ALL SELECT 3) UNION ALL SELECT 4 ORDER BY typo",
			"(SELECT a FROM t1 UNION ALL SELECT 3) UNION ALL SELECT 4 ORDER BY typo",
			"(SELECT lower('B') UNION ALL SELECT 'a') UNION ALL SELECT 'c' ORDER BY typo",
			"(SELECT lower('B') AS l, upper('c') UNION ALL SELECT 'a', 'b') UNION ALL SELECT 'c', 'd' \
			 ORDER BY typo",
			"(SELECT count(*) FROM t1 UNION ALL SELECT 3) UNION ALL SELECT 4 ORDER BY typo",
			"(SELECT lower('B') UNION ALL SELECT 'a' LIMIT 2) UNION ALL SELECT 'c' ORDER BY typo",
			"((SELECT lower('B') UNION ALL SELECT 'a') ORDER BY 1 LIMIT 2) UNION ALL SELECT 'c' ORDER \
			 BY typo",
		] {
			refused(dialect, sql);
		}
	}
}

#[test]
fn a_function_is_named_by_the_function() {
	for dialect in DIALECTS {
		for (sql, name) in [
			(
				"(SELECT lower('B') UNION ALL SELECT 'a') UNION ALL SELECT 'c' ORDER BY lower DESC",
				"lower",
			),
			(
				"(SELECT count(*) FROM t1 UNION ALL SELECT 3) UNION ALL SELECT 4 ORDER BY count",
				"count",
			),
			(
				"(SELECT 1 AS k, upper('c') UNION ALL SELECT 3, 'b') UNION ALL SELECT 4, 'd' ORDER BY \
				 upper, k",
				"upper",
			),
		] {
			let plan = lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let ordering = &plan[plan.find("ordering: ").expect("the plan sorts")..];
			let ordering = &ordering[..ordering.find("tempfiles").expect("a sort ends")];
			assert!(
				ordering.contains(&format!("Field(\"{name}\")")),
				"{dialect:?}: {sql}: sorts on {name}: {ordering}"
			);
		}
	}
}

#[test]
fn a_position_reads_a_column_whatever_it_is_named() {
	for dialect in DIALECTS {
		for sql in [
			"(SELECT lower('B') UNION ALL SELECT 'a') UNION ALL SELECT 'c' ORDER BY 1",
			"(SELECT 1 + 1 UNION ALL SELECT 3) UNION ALL SELECT 4 ORDER BY 1",
		] {
			lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
		}
	}
}

#[test]
fn a_group_with_a_column_that_has_no_name_leaves_the_clause_free_to_name_any() {
	for dialect in DIALECTS {
		for sql in [
			"(SELECT 1 + 1 UNION ALL SELECT 3) UNION ALL SELECT 4 ORDER BY typo",
			"(SELECT 1 AS k, 'a' UNION ALL SELECT 3, 'b') UNION ALL SELECT 4, 'c' ORDER BY typo",
			"(SELECT lower('B'), 'a' UNION ALL SELECT 'a', 'b') UNION ALL SELECT 'c', 'd' ORDER BY typo",
		] {
			lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
		}
	}
}

#[test]
fn a_variable_is_named_by_the_variable_on_the_mysql_wire() {
	refused(Dialect::MySql, "(SELECT @v UNION ALL SELECT 1) UNION ALL SELECT 2 ORDER BY typo");
}
