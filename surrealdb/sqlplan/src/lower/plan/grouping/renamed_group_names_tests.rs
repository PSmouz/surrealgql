//! A parenthesised query that is a later operand of a set operation answers its rows under the
//! names of the first query, and the `ORDER BY` it has of its own, however deep, sorts them
//! under those names whatever the names its columns had: the alias, the column, the function,
//! the window function, the variable or the field of a composite value it read.
//!
//! The same plan is read as in `renamed_group_clauses_tests`: each sort reads fields its rows
//! hold.

use surrealdb_expr::expr::Kind;

use super::renamed_group_clauses_tests::{held, sorts};
use crate::catalog::{CompositeType, MemoryCatalog, TableSchema};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::{bind_and_lower_mysql, bind_and_lower_pgsql};

/// The table `people`, with a column `home` of the composite type `address`, which holds a text
/// `street` and an int4 `zip`.
fn catalog() -> MemoryCatalog {
	let people = TableSchema::new(
		"people",
		vec![
			crate::ColumnInfo::new("id", 0),
			crate::ColumnInfo::new("home", 1).with_type("jsonb").with_composite("address"),
		],
	)
	.with_schema("public");
	let mut catalog = MemoryCatalog::new().with_composites(vec![CompositeType {
		name: "address".to_owned(),
		id: 2,
		fields: vec![("street".to_owned(), Kind::String), ("zip".to_owned(), Kind::I32)],
		declared: Vec::new(),
	}]);
	catalog.add_table(people);
	catalog
}

/// Check that every sort of `sql` reads fields its rows hold, and that together the sorts read
/// exactly the fields `expected`.
fn check(mysql: bool, sql: &str, expected: &[&str]) {
	let catalog = catalog();
	let dialect = if mysql {
		"MySQL"
	} else {
		"PostgreSQL"
	};
	let plan: Result<_, PlanError> = if mysql {
		let stmts = surrealdb_mysql::parse_statements(sql)
			.unwrap_or_else(|e| panic!("{dialect}: {sql}: {e}"));
		let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		bind_and_lower_mysql(select, &catalog, &DialectPolicy::mysql())
	} else {
		let stmts = surrealdb_pgsql::parse_statements(sql)
			.unwrap_or_else(|e| panic!("{dialect}: {sql}: {e}"));
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		bind_and_lower_pgsql(select, &catalog, &DialectPolicy::postgres())
	};
	let plan = plan.unwrap_or_else(|e| panic!("{dialect}: {sql}: {e:?}"));
	let mut found = Vec::new();
	sorts(&plan, &mut found);
	assert!(!found.is_empty(), "{dialect}: {sql}: the plan sorts");
	let mut all = Vec::new();
	for (read, held) in &found {
		for name in read {
			assert!(held.contains(name), "{dialect}: {sql}: sorts on {name}, rows hold {held:?}");
		}
		all.extend(read.iter().cloned());
	}
	all.sort();
	all.dedup();
	assert_eq!(all, expected, "{dialect}: {sql}");
}

#[test]
fn a_column_named_by_a_window_function_is_sorted_under_the_new_name() {
	for sql in [
		"SELECT 0 AS x UNION ALL ((SELECT row_number() OVER () UNION ALL SELECT 2) UNION ALL \
		 SELECT 3 ORDER BY row_number DESC LIMIT 1)",
		"SELECT 0 AS x UNION ALL ((SELECT rank() OVER (ORDER BY 1) UNION ALL SELECT 2) UNION ALL \
		 SELECT 3 ORDER BY rank DESC LIMIT 1)",
		"SELECT 0 AS x UNION ALL ((SELECT sum(1) OVER () UNION ALL SELECT 2) UNION ALL SELECT 3 \
		 ORDER BY sum DESC LIMIT 1)",
		"SELECT 0 AS x UNION ALL (((SELECT row_number() OVER () UNION ALL SELECT 2) UNION ALL \
		 SELECT 3 ORDER BY row_number DESC LIMIT 2) UNION ALL SELECT 4 ORDER BY row_number LIMIT 1)",
	] {
		check(false, sql, &["x"]);
	}
}

#[test]
fn a_column_named_by_a_window_function_is_sorted_by_position_under_the_new_name() {
	check(
		false,
		"SELECT 0 AS x UNION ALL ((SELECT row_number() OVER () UNION ALL SELECT 2) UNION ALL SELECT \
		 3 ORDER BY 1 DESC LIMIT 1)",
		&["x"],
	);
}

#[test]
fn a_column_sorted_by_position_is_read_under_the_name_its_rows_hold() {
	for (mysql, sql, expected) in [
		(
			false,
			"(SELECT (home).zip FROM people UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY 1 DESC \
			 LIMIT 1",
			"zip",
		),
		(
			false,
			"SELECT 0 AS x UNION ALL ((SELECT (home).zip FROM people UNION ALL SELECT 2) UNION ALL \
			 SELECT 3 ORDER BY 1 DESC LIMIT 1)",
			"x",
		),
		(true, "(SELECT @a UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY 1 DESC LIMIT 1", "@a"),
		(
			true,
			"SELECT 0 AS x UNION ALL ((SELECT @a UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY 1 \
			 DESC LIMIT 1)",
			"x",
		),
	] {
		check(mysql, sql, &[expected]);
	}
}

#[test]
fn a_column_named_by_a_function_is_sorted_under_the_new_name() {
	check(
		false,
		"SELECT 0 AS x UNION ALL ((SELECT abs(-5) UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY abs \
		 DESC LIMIT 1)",
		&["x"],
	);
}

#[test]
fn a_column_named_by_the_field_of_a_composite_value_is_sorted_under_the_new_name() {
	check(
		false,
		"SELECT 0 AS x UNION ALL ((SELECT (home).zip FROM people UNION ALL SELECT 2) UNION ALL \
		 SELECT 3 ORDER BY zip DESC LIMIT 1)",
		&["x"],
	);
}

#[test]
fn each_column_of_a_group_is_sorted_under_the_name_of_its_own_position() {
	check(
		false,
		"SELECT 7 AS x, 70 AS q UNION ALL ((SELECT row_number() OVER (), sum(1) OVER () UNION ALL \
		 SELECT 2, 20) UNION ALL SELECT 3, 30 ORDER BY sum, row_number DESC LIMIT 1)",
		&["q", "x"],
	);
}

#[test]
fn a_column_named_by_a_variable_is_sorted_under_the_new_name_on_the_mysql_wire() {
	for sql in [
		"SELECT 0 AS x UNION ALL ((SELECT @a UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY `@a` \
		 DESC LIMIT 1)",
		"SELECT 0 AS x UNION ALL ((SELECT @@sql_mode UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER \
		 BY `@@sql_mode` DESC LIMIT 1)",
		"SELECT 0 AS x UNION ALL ((SELECT @@global.sql_mode UNION ALL SELECT 2) UNION ALL SELECT \
		 3 ORDER BY `@@global.sql_mode` DESC LIMIT 1)",
	] {
		check(true, sql, &["x"]);
	}
}

#[test]
fn a_column_named_by_a_function_is_sorted_under_the_new_name_on_the_mysql_wire() {
	check(
		true,
		"SELECT 0 AS x UNION ALL ((SELECT abs(-5) UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY \
		 `abs` DESC LIMIT 1)",
		&["x"],
	);
}

#[test]
fn a_column_that_is_not_renamed_is_sorted_under_the_name_it_has() {
	check(
		false,
		"SELECT 0 AS row_number UNION ALL ((SELECT row_number() OVER () UNION ALL SELECT 2) UNION \
		 ALL SELECT 3 ORDER BY row_number DESC LIMIT 1)",
		&["row_number"],
	);
	check(
		false,
		"(SELECT row_number() OVER () UNION ALL SELECT 2) UNION ALL SELECT 3 ORDER BY row_number \
		 DESC LIMIT 1",
		&["row_number"],
	);
}

#[test]
fn the_rows_of_a_sorted_group_are_held_under_the_name_of_the_first_query() {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(
		"SELECT 0 AS x UNION ALL ((SELECT row_number() OVER () UNION ALL SELECT 2) UNION ALL \
		 SELECT 3 ORDER BY row_number DESC LIMIT 1)",
	)
	.unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let plan = bind_and_lower_pgsql(select, &catalog, &DialectPolicy::postgres()).unwrap();
	assert_eq!(held(&plan), ["x"]);
}
