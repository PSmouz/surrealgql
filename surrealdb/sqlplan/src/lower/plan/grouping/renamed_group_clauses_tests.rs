//! A parenthesised query that is a later operand of a set operation answers its rows under the
//! names of the first query, and the `ORDER BY` it has of its own, however deep, sorts them under
//! those names: a sort reads a field its rows hold.
//!
//! A plan is read for the fields each sort reads and for the fields the rows it sorts are
//! projected under.

use surrealdb_expr::expr::logical::LogicalOp;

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

fn lower(dialect: Dialect, sql: &str) -> Result<LogicalOp, PlanError> {
	let catalog = MemoryCatalog::new();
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

/// The names that follow each occurrence of `marker` in `text`, up to the closing quote.
fn quoted_after(text: &str, marker: &str) -> Vec<String> {
	text.match_indices(marker)
		.map(|(at, _)| text[at + marker.len()..].chars().take_while(|c| *c != '"').collect())
		.collect()
}

/// The fields the rows of `op` hold: those the projection at the head of its first query answers.
pub(super) fn held(op: &LogicalOp) -> Vec<String> {
	if let LogicalOp::Project(project) = op {
		quoted_after(&format!("{:?}", project.fields), "parts: [Field(\"")
	} else if let LogicalOp::UnionAll(union) = op {
		union.inputs.first().map(held).unwrap_or_default()
	} else if let LogicalOp::Sort(sort) = op {
		held(&sort.input)
	} else if let LogicalOp::Limit(limit) = op {
		held(&limit.input)
	} else if let LogicalOp::Distinct(distinct) = op {
		held(&distinct.input)
	} else {
		Vec::new()
	}
}

/// For each sort of the plan, the fields its keys read and the fields its rows hold.
pub(super) fn sorts(op: &LogicalOp, into: &mut Vec<(Vec<String>, Vec<String>)>) {
	if let LogicalOp::Sort(sort) = op {
		let mut read = quoted_after(&format!("{:?}", sort.ordering), "Field(\"");
		read.sort();
		read.dedup();
		let mut held = held(&sort.input);
		held.sort();
		held.dedup();
		into.push((read, held));
	}
	for child in op.children() {
		sorts(child, into);
	}
}

/// Check that every sort of `sql` reads fields its rows hold, and that together the sorts read
/// exactly the fields `expected`.
fn check(dialect: Dialect, sql: &str, expected: &[&str]) {
	let plan = lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"));
	let mut found = Vec::new();
	sorts(&plan, &mut found);
	assert!(!found.is_empty(), "{dialect:?}: {sql}: the plan sorts");
	let mut all = Vec::new();
	for (read, held) in &found {
		for name in read {
			assert!(held.contains(name), "{dialect:?}: {sql}: sorts on {name}, rows hold {held:?}");
		}
		all.extend(read.iter().cloned());
	}
	all.sort();
	all.dedup();
	assert_eq!(all, expected, "{dialect:?}: {sql}");
}

#[test]
fn a_group_that_is_a_later_operand_sorts_under_the_names_of_the_first_query() {
	for dialect in DIALECTS {
		for sql in [
			"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1)",
			"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y DESC LIMIT 1)",
			"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY 1 LIMIT 1)",
			"SELECT 0 AS x UNION ((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1)",
			"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION SELECT 1) ORDER BY y LIMIT 1 OFFSET 1)",
		] {
			check(dialect, sql, &["x"]);
		}
	}
}

#[test]
fn a_group_in_a_group_sorts_under_the_names_of_the_first_query() {
	for dialect in DIALECTS {
		for sql in [
			"SELECT 0 AS x UNION ALL (((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1))",
			"SELECT 0 AS x UNION ALL (((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y DESC LIMIT 1) \
			 UNION ALL SELECT 5 AS z)",
			"SELECT 0 AS x UNION ALL (((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1) \
			 UNION ALL SELECT 5 AS z ORDER BY 1 LIMIT 2)",
		] {
			check(dialect, sql, &["x"]);
		}
	}
}

#[test]
fn a_group_between_other_operands_sorts_under_the_names_of_the_first_query() {
	for dialect in DIALECTS {
		check(
			dialect,
			"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1) UNION \
			 ALL SELECT 5 AS z",
			&["x"],
		);
	}
}

#[test]
fn columns_renamed_to_each_other_are_read_under_their_new_names() {
	for dialect in DIALECTS {
		check(
			dialect,
			"SELECT 1 AS p, 2 AS q UNION ALL ((SELECT 3 AS q, 4 AS p UNION ALL SELECT 5, 6) ORDER BY \
			 q LIMIT 1)",
			&["p"],
		);
		check(
			dialect,
			"SELECT 1 AS p, 2 AS q UNION ALL ((SELECT 3 AS q, 4 AS p UNION ALL SELECT 5, 6) ORDER BY \
			 p, q LIMIT 1)",
			&["p", "q"],
		);
	}
}

#[test]
fn a_group_that_is_the_first_operand_keeps_the_names_it_has() {
	for dialect in DIALECTS {
		check(
			dialect,
			"((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1) UNION ALL SELECT 0 AS x",
			&["y"],
		);
	}
}

#[test]
fn the_levels_of_a_group_on_the_mysql_wire_sort_under_the_names_of_the_first_query() {
	for sql in [
		"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1 LIMIT 2) ORDER BY y LIMIT 1)",
		"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1 LIMIT 2) ORDER BY 1 DESC LIMIT 1)",
		"SELECT 0 AS x UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1 LIMIT 2) ORDER BY y + 1 LIMIT 1)",
		"SELECT 0 AS x UNION ALL (((SELECT 1 AS y UNION ALL SELECT 2 UNION ALL SELECT 3 LIMIT 3) \
		 ORDER BY y DESC LIMIT 2) ORDER BY y LIMIT 1)",
		"SELECT 0 AS x UNION ALL (((SELECT 2 AS y UNION ALL SELECT 1 LIMIT 2) ORDER BY y LIMIT 1) \
		 UNION ALL SELECT 5 AS z)",
	] {
		check(Dialect::MySql, sql, &["x"]);
	}
}

#[test]
fn a_column_that_is_not_renamed_is_read_as_before() {
	for dialect in DIALECTS {
		check(
			dialect,
			"SELECT 0 AS y UNION ALL ((SELECT 2 AS y UNION ALL SELECT 1) ORDER BY y LIMIT 1)",
			&["y"],
		);
	}
}
