//! A parameter that two parts of a statement set beside two different enums, or beside lists of
//! the labels of two different enums, is described by the part PostgreSQL analyses first, the
//! order the types of the parameters are taken in (see `BoundSelect::describe_parameters_within`):
//! the queries of `WITH`, the `FROM` clause, the select list (the sort keys of its aggregates
//! among it) and `WHERE` (`WHERE` first for the `RETURNING` list of an `UPDATE` or a `DELETE`),
//! `HAVING`, `ORDER BY`, `GROUP BY`, `DISTINCT ON`, `OFFSET`, `LIMIT`, the windows, and last the
//! queries combined with the select in a set operation, each in full and in the order they are
//! written.
//!
//! PostgreSQL 18 refuses each of these statements: the second use compares the parameter, already
//! of the first enum, with the other (`operator does not exist: level = mood`). The enum of the
//! first use is the type it had given the parameter there.

use crate::binder;
use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::ParameterDescriptor;
use crate::descriptor::pgsql::PgWriteAnalysis;
use crate::dialect::DialectPolicy;

/// The enum of a parameter, and the enum of the list of labels it stands for.
type Shape = (Option<u32>, Option<u32>);

const MOOD: u32 = 7;
const LEVEL: u32 = 9;

/// `m(id int8, feel mood, moods mood[], name text, lvl level, lvls level[])`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_enums(vec![
		EnumType::declared("mood", MOOD, &["sad".to_owned(), "ok".to_owned()]),
		EnumType::declared("level", LEVEL, &["low".to_owned(), "high".to_owned()]),
	]);
	catalog.add_table(
		TableSchema::new(
			"m",
			vec![
				ColumnInfo::new("id", 0).with_type("int8"),
				ColumnInfo::new("feel", 1),
				ColumnInfo::new("moods", 2),
				ColumnInfo::new("name", 3).with_type("text"),
				ColumnInfo::new("lvl", 4),
				ColumnInfo::new("lvls", 5),
			],
		)
		.with_schema("public"),
	);
	let column = |name: &str, shape| EnumColumn {
		reference: EnumRef::Named(name.to_owned()),
		shape,
	};
	catalog
		.with_enum_column("m", "feel", column("mood", EnumShape::Scalar))
		.with_enum_column("m", "moods", column("mood", EnumShape::Array))
		.with_enum_column("m", "lvl", column("level", EnumShape::Scalar))
		.with_enum_column("m", "lvls", column("level", EnumShape::Array))
}

fn described(sql: &str) -> ParameterDescriptor {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let statement = &stmts[0];
	if let surrealdb_pgsql::ast::stmt::Statement::Select(select) = statement {
		binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
			.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
			.describe_parameters(&catalog)
	} else {
		PgWriteAnalysis::new(statement)
			.unwrap_or_else(|| panic!("{sql}: not a write"))
			.describe(&catalog, &[])
			.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
			.parameters
	}
}

/// The enum, and the enum of a list of labels, of the first parameter of `sql`.
fn first(sql: &str) -> Shape {
	let described = described(sql);
	(
		described.enum_params.first().copied().flatten(),
		described.enum_array_params.first().copied().flatten(),
	)
}

const MOOD_LABEL: Shape = (Some(MOOD), None);
const LEVEL_LABEL: Shape = (Some(LEVEL), None);
const MOOD_LIST: Shape = (None, Some(MOOD));
const LEVEL_LIST: Shape = (None, Some(LEVEL));

fn check(cases: &[(&str, Shape)]) {
	let failed: Vec<String> = cases
		.iter()
		.filter_map(|(sql, expected)| {
			let found = first(sql);
			(found != *expected).then(|| format!("{sql}: expected {expected:?}, found {found:?}"))
		})
		.collect();
	assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}

#[test]
fn a_select_is_read_before_the_queries_combined_with_it() {
	check(&[
		("SELECT feel = $1 FROM m UNION ALL SELECT lvl = $1 FROM m", MOOD_LABEL),
		("SELECT lvl = $1 FROM m UNION ALL SELECT feel = $1 FROM m", LEVEL_LABEL),
		("SELECT id FROM m WHERE feel = $1 UNION ALL SELECT id FROM m WHERE lvl = $1", MOOD_LABEL),
		("SELECT id FROM m WHERE lvl = $1 UNION ALL SELECT id FROM m WHERE feel = $1", LEVEL_LABEL),
		(
			"SELECT id FROM m WHERE feel = $1 UNION ALL (SELECT id FROM m WHERE lvl = $1)",
			MOOD_LABEL,
		),
		(
			"SELECT feel = $1 FROM m UNION ALL SELECT lvl = $1 FROM m UNION ALL \
			 SELECT name = $1 FROM m",
			MOOD_LABEL,
		),
		("SELECT moods = $1 FROM m UNION ALL SELECT lvls = $1 FROM m", MOOD_LIST),
		("SELECT lvls = $1 FROM m UNION ALL SELECT moods = $1 FROM m", LEVEL_LIST),
	]);
}

#[test]
fn the_select_list_of_a_select_is_read_before_its_where_clause() {
	check(&[
		("SELECT feel = $1 FROM m WHERE lvl = $1", MOOD_LABEL),
		("SELECT lvl = $1 FROM m WHERE feel = $1", LEVEL_LABEL),
		("SELECT feel = $1, lvl = $1 FROM m", MOOD_LABEL),
		("SELECT array_agg(id ORDER BY lvl = $1) FROM m WHERE feel = $1", LEVEL_LABEL),
		("SELECT moods = $1 FROM m WHERE lvls = $1", MOOD_LIST),
		("SELECT lvls = $1 FROM m WHERE moods = $1", LEVEL_LIST),
		("SELECT moods = $1, lvls = $1 FROM m", MOOD_LIST),
	]);
}

#[test]
fn the_where_clause_of_a_write_is_read_before_its_returning_list() {
	check(&[
		("DELETE FROM m WHERE feel = $1 RETURNING lvl = $1", MOOD_LABEL),
		("DELETE FROM m WHERE lvl = $1 RETURNING feel = $1", LEVEL_LABEL),
		("UPDATE m SET id = 1 WHERE feel = $1 RETURNING lvl = $1", MOOD_LABEL),
		("UPDATE m SET id = 1 WHERE lvl = $1 RETURNING feel = $1", LEVEL_LABEL),
		("DELETE FROM m WHERE moods = $1 RETURNING lvls = $1", MOOD_LIST),
		("DELETE FROM m WHERE lvls = $1 RETURNING moods = $1", LEVEL_LIST),
	]);
}

#[test]
fn the_with_and_from_clauses_are_read_before_the_select_list() {
	check(&[
		("WITH c AS (SELECT id FROM m WHERE lvl = $1) SELECT feel = $1 FROM m", LEVEL_LABEL),
		("WITH c AS (SELECT id FROM m WHERE lvl = $1) SELECT feel = $1 FROM c, m", LEVEL_LABEL),
		(
			"WITH a AS (SELECT id FROM m WHERE feel = $1), b AS (SELECT id FROM m WHERE lvl = $1) \
			 SELECT 1 FROM b, a",
			MOOD_LABEL,
		),
		("SELECT feel = $1 FROM (SELECT id FROM m WHERE lvl = $1) d, m", LEVEL_LABEL),
		(
			"SELECT 1 FROM (SELECT id FROM m WHERE feel = $1) a, \
			 (SELECT id FROM m WHERE lvl = $1) b",
			MOOD_LABEL,
		),
		("SELECT d.x FROM m JOIN (SELECT lvl = $1 AS x FROM m) d ON m.feel = $1", LEVEL_LABEL),
	]);
}

#[test]
fn the_clauses_after_where_are_read_in_the_order_postgresql_analyses_them() {
	check(&[
		("SELECT id FROM m WHERE lvl = $1 GROUP BY id HAVING bool_or(feel = $1)", LEVEL_LABEL),
		(
			"SELECT id FROM m GROUP BY id, feel, lvl HAVING feel = $1 ORDER BY bool_or(lvl = $1)",
			MOOD_LABEL,
		),
		(
			"SELECT id FROM m GROUP BY id, feel, lvl HAVING lvl = $1 ORDER BY bool_or(feel = $1)",
			LEVEL_LABEL,
		),
		("SELECT 1 FROM m GROUP BY feel = $1 ORDER BY bool_or(lvl = $1)", LEVEL_LABEL),
		("SELECT DISTINCT ON (feel = $1) 1 FROM m GROUP BY feel, lvl = $1", LEVEL_LABEL),
		(
			"SELECT DISTINCT ON (feel = $1) feel FROM m ORDER BY feel = $1 \
			 LIMIT (SELECT count(*) FROM m WHERE lvl = $1)",
			MOOD_LABEL,
		),
		(
			"SELECT id FROM m OFFSET (SELECT count(*) FROM m WHERE lvl = $1) \
			 LIMIT (SELECT count(*) FROM m WHERE feel = $1)",
			LEVEL_LABEL,
		),
	]);
}

#[test]
fn the_windows_of_a_select_are_read_after_its_other_clauses() {
	check(&[
		("SELECT row_number() OVER (ORDER BY feel = $1) FROM m WHERE lvl = $1", LEVEL_LABEL),
		("SELECT row_number() OVER (ORDER BY lvl = $1) FROM m ORDER BY feel = $1", MOOD_LABEL),
		(
			"SELECT row_number() OVER (ORDER BY lvl = $1) FROM m GROUP BY id, lvl, feel \
			 HAVING feel = $1",
			MOOD_LABEL,
		),
		(
			"SELECT row_number() OVER (ORDER BY lvl = $1) FROM m WINDOW w AS (ORDER BY feel = $1)",
			MOOD_LABEL,
		),
		("SELECT row_number() OVER (ORDER BY moods = $1) FROM m WHERE lvls = $1", LEVEL_LIST),
	]);
}

/// PostgreSQL 18 accepts these: a window that alone compares the parameter describes it.
#[test]
fn a_parameter_only_a_window_compares_takes_its_enum() {
	check(&[
		("SELECT row_number() OVER (ORDER BY feel = $1) FROM m", MOOD_LABEL),
		("SELECT row_number() OVER (ORDER BY moods = $1) FROM m", MOOD_LIST),
		("SELECT 1 FROM m ORDER BY row_number() OVER (ORDER BY feel = $1)", MOOD_LABEL),
		("SELECT row_number() OVER w FROM m WINDOW w AS (PARTITION BY feel = $1)", MOOD_LABEL),
	]);
}

#[test]
fn a_parenthesised_query_is_read_in_the_order_of_its_own_clauses() {
	check(&[
		("(SELECT lvl = $1 FROM m WHERE feel = $1) UNION ALL SELECT true FROM m", LEVEL_LABEL),
		("SELECT true FROM m UNION ALL (SELECT lvl = $1 FROM m WHERE feel = $1)", LEVEL_LABEL),
		(
			"(WITH c AS (SELECT id FROM m WHERE lvl = $1) SELECT feel = $1 FROM m) UNION ALL \
			 SELECT true FROM m",
			LEVEL_LABEL,
		),
	]);
}

#[test]
fn a_subquery_is_read_where_it_stands_and_in_the_order_of_its_own_clauses() {
	check(&[
		("SELECT (SELECT lvl = $1 FROM m LIMIT 1), feel = $1 FROM m", LEVEL_LABEL),
		("SELECT feel = $1, (SELECT lvl = $1 FROM m LIMIT 1) FROM m", MOOD_LABEL),
		("SELECT 1 FROM m WHERE EXISTS (SELECT feel = $1 FROM m WHERE lvl = $1)", MOOD_LABEL),
		(
			"SELECT 1 FROM m WHERE EXISTS (SELECT 1 FROM m WHERE lvl = $1 UNION ALL \
			 SELECT 1 FROM m WHERE feel = $1)",
			LEVEL_LABEL,
		),
	]);
}
