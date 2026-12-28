//! The group keys of an aggregation that groups by what a selected expression is built from.

// The catch-all arm of `aggregate` reports the operator a lowering produced instead of the one
// expected; naming every other variant would add nothing to that report.
#![allow(clippy::wildcard_enum_match_arm)]

use surrealdb_expr::expr::logical::{LogicalAggregate, LogicalField, LogicalFields, LogicalOp};

use crate::catalog::EmptyCatalog;
use crate::dialect::DialectPolicy;

/// The aggregation of the first select, found under the clauses above it.
fn aggregate(op: LogicalOp) -> LogicalAggregate {
	let mut op = op;
	loop {
		op = match op {
			LogicalOp::Aggregate(aggregate) => return aggregate,
			LogicalOp::Project(project) => *project.input,
			LogicalOp::Sort(sort) => *sort.input,
			LogicalOp::Filter(filter) => *filter.input,
			LogicalOp::Limit(limit) => *limit.input,
			other => panic!("no aggregation under {other:?}"),
		};
	}
}

fn pg_group(sql: &str) -> Vec<String> {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let op = crate::bind_and_lower_pgsql(select, &EmptyCatalog, &DialectPolicy::postgres())
		.expect("lower");
	aggregate(op).group.iter().map(ToString::to_string).collect()
}

fn my_group(sql: &str) -> Vec<String> {
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let op =
		crate::bind_and_lower_mysql(select, &EmptyCatalog, &DialectPolicy::mysql()).expect("lower");
	aggregate(op).group.iter().map(ToString::to_string).collect()
}

/// The expression of each field of the aggregation of `sql`.
fn pg_fields(sql: &str) -> Vec<String> {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let op = crate::bind_and_lower_pgsql(select, &EmptyCatalog, &DialectPolicy::postgres())
		.expect("lower");
	let LogicalFields::Select(fields) = aggregate(op).fields else {
		panic!("expected Select fields");
	};
	fields
		.iter()
		.map(|field| match field {
			LogicalField::All => "*".to_string(),
			LogicalField::Single {
				expr,
				..
			} => expr.to_string(),
		})
		.collect()
}

#[test]
fn a_column_of_the_table_whose_id_is_grouped_by_is_grouped_by_as_selected() {
	let group = pg_group("SELECT id, name, count(*) AS c FROM person GROUP BY id");
	assert_eq!(group, ["id", "name"]);
}

#[test]
fn an_expression_over_a_grouped_column_is_grouped_by_as_the_field_it_is() {
	let sql = "SELECT upper(name) AS u, count(*) AS c FROM person GROUP BY name";
	let group = pg_group(sql);
	assert_eq!(group.len(), 2, "{group:?}");
	assert_eq!(group[0], "name");
	assert_eq!(group[1], pg_fields(sql)[0], "the key is the field, so that it is read as a key");
}

#[test]
fn an_expression_over_a_grouped_expression_is_grouped_by() {
	let group = pg_group("SELECT lower(upper(name)) AS l FROM person GROUP BY upper(name)");
	assert_eq!(group.len(), 2, "{group:?}");
}

#[test]
fn an_expression_over_the_id_and_the_columns_of_its_table_is_grouped_by_once() {
	let group = pg_group(
		"SELECT id + 1 AS next, upper(name) AS a, upper(name) AS b, count(*) AS c \
		 FROM person GROUP BY id",
	);
	assert_eq!(group.len(), 3, "{group:?}");
}

#[test]
fn a_selected_key_and_an_expression_no_key_fixes_are_left_to_the_engine() {
	for (sql, keys) in [
		// The key itself.
		("SELECT name, count(*) AS c FROM person GROUP BY name", 1),
		// A column the key does not fix.
		("SELECT name, count(*) AS c FROM person GROUP BY age", 1),
		("SELECT upper(name) AS u, count(*) AS c FROM person GROUP BY age", 1),
		// A column of another table than the one whose id is grouped by.
		(
			"SELECT c.id, u.name, count(*) AS n FROM cities c JOIN users u ON u.city = c.id \
			 GROUP BY c.id",
			1,
		),
		// An aggregate, a constant and a volatile expression have no value to group by.
		("SELECT id, count(*) + id AS m FROM person GROUP BY id", 1),
		("SELECT id, 1 AS one, count(*) AS c FROM person GROUP BY id", 1),
		("SELECT id, random() AS r, count(*) AS c FROM person GROUP BY id", 1),
		("SELECT id, (SELECT max(age) FROM person) AS m, count(*) AS c FROM person GROUP BY id", 1),
	] {
		assert_eq!(pg_group(sql).len(), keys, "{sql}");
	}
}

#[test]
fn an_expression_over_a_column_a_grouped_open_column_may_read_is_left_to_the_engine() {
	// In a join of tables that list no columns an unqualified `v` is the `v` of the first table
	// that holds one, so neither `ja.v` nor `jb.v` is the same for every row of a group of `v`.
	for (sql, keys) in [
		("SELECT upper(ja.v) AS u, count(*) AS c FROM ja JOIN jb ON ja.k = jb.k GROUP BY v", 1),
		("SELECT upper(jb.v) AS u, count(*) AS c FROM ja JOIN jb ON ja.k = jb.k GROUP BY v", 1),
		// Only the expression over the key as it is written is grouped by.
		(
			"SELECT upper(v) AS u, upper(jb.v) AS w, count(*) AS c FROM ja JOIN jb \
			 ON ja.k = jb.k GROUP BY v",
			2,
		),
	] {
		assert_eq!(pg_group(sql).len(), keys, "{sql}");
	}
	// The key written as it is read, and a qualified key, fix what is built from them.
	for (sql, keys) in [
		("SELECT upper(v) AS u, count(*) AS c FROM ja JOIN jb ON ja.k = jb.k GROUP BY v", 2),
		("SELECT upper(ja.v) AS u, count(*) AS c FROM ja JOIN jb ON ja.k = jb.k GROUP BY ja.v", 2),
		("SELECT upper(jb.v) AS u, count(*) AS c FROM ja JOIN jb ON ja.k = jb.k GROUP BY jb.v", 2),
	] {
		assert_eq!(pg_group(sql).len(), keys, "{sql}");
	}
}

#[test]
fn a_selected_expression_is_grouped_by_in_mysql_as_in_postgresql() {
	let group = my_group("SELECT id, upper(name) AS u, count(*) AS c FROM person GROUP BY id");
	assert_eq!(group.len(), 2, "{group:?}");
	assert_eq!(group[0], "id");
}
