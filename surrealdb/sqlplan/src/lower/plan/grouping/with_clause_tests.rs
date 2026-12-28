//! The common table expressions of a `WITH` clause in front of a statement with set operations
//! are visible to every operand of the chain, including the operands that are groups and a first
//! operand that is a group. A `WITH` written inside parentheses is visible to the query in them
//! alone, and the operands read no relation or column of the queries before them.

use surrealdb_expr::expr::logical::LogicalOp;

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundSelect, BoundTableSource};
use crate::{bind_and_lower_mysql, bind_and_lower_pgsql, binder};

#[derive(Clone, Copy, Debug)]
enum Dialect {
	Postgres,
	MySql,
}

const DIALECTS: [Dialect; 2] = [Dialect::Postgres, Dialect::MySql];

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t1", &["a"]);
	catalog.define_table(None, "t2", &["b"]);
	catalog
}

fn lower(dialect: Dialect, sql: &str) -> Result<LogicalOp, PlanError> {
	let catalog = catalog();
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_pgsql(select, &catalog, &DialectPolicy::postgres())
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_mysql(select, &catalog, &DialectPolicy::mysql())
		}
	}
}

fn bind(dialect: Dialect, sql: &str) -> Result<BoundSelect, PlanError> {
	let catalog = catalog();
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			binder::mysql::bind_select(select, &catalog, &DialectPolicy::mysql(), None)
		}
	}
}

/// The table `select` reads rows from, through the common table expressions it names.
fn table_of(select: &BoundSelect) -> String {
	if let Some(group) = &select.group {
		return table_of(group);
	}
	let source = select.from.as_ref().expect("a FROM clause");
	if let BoundTableSource::Table {
		name,
		..
	} = source
	{
		name.clone()
	} else if let BoundTableSource::Subquery {
		query,
		..
	} = source
	{
		table_of(query)
	} else {
		panic!("unexpected source {source:?}")
	}
}

/// The tables the queries of `select` read rows from, in the order the operations apply them, a
/// group read as the queries inside it: the first operand, then each operand that follows.
fn operand_tables(select: &BoundSelect) -> Vec<String> {
	let head = |query: &BoundSelect| match &query.group {
		Some(group) => operand_tables(group),
		None => vec![table_of(query)],
	};
	let mut tables = head(select);
	let mut link = select.set_op.as_ref();
	while let Some(operation) = link {
		tables.extend(head(&operation.right));
		link = operation.right.set_op.as_ref();
	}
	tables
}

/// `sql`, whose every query reads `c`, has to read `t1` through it in all of its `operands`.
fn reads_the_clause_in_every_operand(dialect: Dialect, sql: &str, operands: usize) {
	let bound = bind(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"));
	assert_eq!(operand_tables(&bound), vec!["t1"; operands], "{dialect:?}: {sql}");
	lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"));
}

#[test]
fn every_operand_of_a_chain_reads_the_common_table_expressions() {
	for dialect in DIALECTS {
		for (sql, operands) in [
			("WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION ALL SELECT a FROM c", 2),
			(
				"WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION ALL SELECT a FROM c UNION \
				 SELECT a FROM c",
				3,
			),
			("WITH c AS (SELECT a FROM t1) SELECT a FROM c INTERSECT SELECT a FROM c", 2),
			(
				"WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION SELECT a FROM c INTERSECT \
				 SELECT a FROM c",
				3,
			),
			("WITH c AS (SELECT a FROM t1) SELECT a FROM c EXCEPT SELECT a FROM c ORDER BY 1", 2),
		] {
			reads_the_clause_in_every_operand(dialect, sql, operands);
		}
	}
}

#[test]
fn every_operand_of_a_chain_with_a_group_reads_the_common_table_expressions() {
	for dialect in DIALECTS {
		for (sql, operands) in [
			(
				"WITH c AS (SELECT a FROM t1) (SELECT a FROM c UNION SELECT a FROM c) UNION ALL \
				 SELECT a FROM c",
				3,
			),
			("WITH c AS (SELECT a FROM t1) (SELECT a FROM c LIMIT 1) UNION ALL SELECT a FROM c", 2),
			(
				"WITH c AS (SELECT a FROM t1) (SELECT a FROM c ORDER BY 1 LIMIT 1) UNION ALL \
				 (SELECT a FROM c LIMIT 1) ORDER BY 1",
				2,
			),
			(
				"WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION ALL (SELECT a FROM c UNION \
				 SELECT a FROM c LIMIT 1)",
				3,
			),
			(
				"WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION (SELECT a FROM c INTERSECT \
				 SELECT a FROM c) UNION ALL SELECT a FROM c",
				4,
			),
		] {
			reads_the_clause_in_every_operand(dialect, sql, operands);
		}
	}
}

#[test]
fn a_level_nested_by_clauses_on_the_mysql_wire_reads_the_common_table_expressions() {
	let sql = "WITH c AS (SELECT a FROM t1) ((SELECT a FROM c UNION ALL SELECT a FROM c LIMIT 1) \
	           LIMIT 1) UNION SELECT a FROM c";
	let bound = bind(Dialect::MySql, sql).expect("bind");
	let with = bound.with.as_ref().expect("the statement binds the clause");
	assert_eq!(with.ctes.len(), 1);
	assert!(bound.group.as_ref().is_some_and(|group| group.with.is_none()));
	reads_the_clause_in_every_operand(Dialect::MySql, sql, 3);
}

#[test]
fn a_group_that_stands_for_the_whole_statement_binds_the_clause_it_has() {
	for dialect in DIALECTS {
		let sql = "WITH c AS (SELECT a FROM t1) (SELECT a FROM c UNION SELECT a FROM c) UNION ALL \
		           SELECT b FROM t2";
		let bound = bind(dialect, sql).expect("bind");
		assert_eq!(bound.with.as_ref().expect("the clause").ctes.len(), 1, "{dialect:?}");
		assert!(bound.group.as_ref().is_some_and(|group| group.with.is_none()), "{dialect:?}");
		assert_eq!(operand_tables(&bound), ["t1", "t1", "t2"], "{dialect:?}");
	}
}

#[test]
fn a_clause_in_parentheses_is_visible_to_its_query_alone() {
	for dialect in DIALECTS {
		// A name no clause defines is a table, which the catalog of a session does not have.
		let bound = bind(
			dialect,
			"(WITH c AS (SELECT a FROM t1) SELECT a FROM c LIMIT 1) UNION ALL SELECT a FROM c",
		)
		.expect("bind");
		assert_eq!(table_of(&bound), "t1", "{dialect:?}: the query in parentheses reads it");
		let right = &bound.set_op.as_ref().expect("a set operation").right;
		assert_eq!(table_of(right), "c", "{dialect:?}: the other operand does not");

		let bound = bind(
			dialect,
			"SELECT b FROM t2 UNION ALL (WITH c AS (SELECT a FROM t1) SELECT a FROM c LIMIT 1) \
			 UNION ALL SELECT a FROM c",
		)
		.expect("bind");
		let second = &bound.set_op.as_ref().expect("a set operation").right;
		assert_eq!(table_of(second), "t1", "{dialect:?}");
		let third = &second.set_op.as_ref().expect("a second set operation").right;
		assert_eq!(table_of(third), "c", "{dialect:?}");
	}
}

#[test]
fn the_operands_read_no_relation_of_the_queries_before_them() {
	for dialect in DIALECTS {
		for sql in [
			"WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION ALL SELECT c.a",
			"SELECT a FROM t1 UNION ALL SELECT t1.a",
		] {
			assert!(lower(dialect, sql).is_err(), "{dialect:?}: {sql}");
		}
	}
}

#[test]
fn a_clause_of_an_operand_hides_one_of_the_same_name_before_the_statement() {
	for dialect in DIALECTS {
		let sql = "WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION ALL (WITH c AS (SELECT b AS a \
		           FROM t2) SELECT a FROM c LIMIT 1) UNION ALL SELECT a FROM c";
		let bound = bind(dialect, sql).expect("bind");
		assert_eq!(table_of(&bound), "t1", "{dialect:?}");
		let second = &bound.set_op.as_ref().expect("a set operation").right;
		assert_eq!(table_of(second), "t2", "{dialect:?}");
		let third = &second.set_op.as_ref().expect("a second set operation").right;
		assert_eq!(table_of(third), "t1", "{dialect:?}");
	}
}

#[test]
fn a_group_with_a_clause_in_a_subquery_reads_the_outer_query_one_level_out() {
	// The statement of the subquery stands for a group and has a clause of its own, so the group
	// is bound in a scope that holds the clause; that scope must not be a level of its own.
	let sql = "SELECT a FROM t1 WHERE EXISTS (WITH c AS (SELECT b FROM t2) (SELECT b FROM c WHERE b = \
	           t1.a LIMIT 1) UNION ALL SELECT b FROM t2)";
	let text = format!("{:?}", lower(Dialect::MySql, sql).expect("lower"));
	assert!(text.contains("Param(Param(\"parent\"))"), "a read of the outer row: {text}");
	assert!(
		!text.contains("field: \"parent\""),
		"the outer row is one level out, as from a query without a clause: {text}"
	);
}
