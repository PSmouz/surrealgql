//! A parameter that a write compares with a column of a named enum, or of a list of its labels,
//! in its `WITH`, `FROM`/`USING`, `WHERE` and `RETURNING` clauses or in the condition of
//! `ON CONFLICT DO UPDATE`, is described as that enum or that list, as one the write assigns to
//! such a column is.

use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::ParameterDescriptor;
use crate::descriptor::pgsql::PgWriteAnalysis;

const MOOD: u32 = 7;
const LEVEL: u32 = 9;

/// `m(id int4, feel mood, moods mood[], name text, lvl level)` and `dst(id int4)`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_enums(vec![
		EnumType::declared("mood", MOOD, &["sad".to_owned(), "ok".to_owned()]),
		EnumType::declared("level", LEVEL, &["low".to_owned(), "high".to_owned()]),
	]);
	catalog.add_table(
		TableSchema::new(
			"m",
			vec![
				ColumnInfo::new("id", 0).with_type("int4"),
				ColumnInfo::new("feel", 1),
				ColumnInfo::new("moods", 2),
				ColumnInfo::new("name", 3).with_type("text"),
				ColumnInfo::new("lvl", 4),
			],
		)
		.with_schema("public"),
	);
	catalog.add_table(
		TableSchema::new("dst", vec![ColumnInfo::new("id", 0).with_type("int4")])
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
}

fn described(sql: &str) -> ParameterDescriptor {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	PgWriteAnalysis::new(&stmts[0])
		.unwrap_or_else(|| panic!("{sql}: not a write"))
		.describe(&catalog, &[])
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.parameters
}

/// The enum of the first parameter, and the enum of the list of labels of it.
fn first(sql: &str) -> (Option<u32>, Option<u32>) {
	let described = described(sql);
	(
		described.enum_params.first().copied().flatten(),
		described.enum_array_params.first().copied().flatten(),
	)
}

#[test]
fn a_parameter_compared_with_a_list_of_labels_by_a_write_is_described_as_the_list() {
	for sql in [
		"DELETE FROM m WHERE moods = $1",
		"UPDATE m SET id = 10 WHERE moods = $1",
		"UPDATE m SET name = 'x' WHERE $1 = moods RETURNING id",
		"DELETE FROM m WHERE id = 1 RETURNING (moods = $1)",
		"INSERT INTO m (id, feel) VALUES (1, 'sad') RETURNING (moods = $1)",
		"INSERT INTO m (id, feel) VALUES (1, 'sad') ON CONFLICT (id) DO UPDATE SET feel = 'ok' \
		 WHERE m.moods = $1",
		"UPDATE dst SET id = 10 FROM m WHERE m.id = dst.id AND m.moods = $1",
		"DELETE FROM dst USING m WHERE m.id = dst.id AND m.moods = $1",
	] {
		assert_eq!(first(sql), (None, Some(MOOD)), "{sql}");
	}
}

#[test]
fn a_parameter_compared_with_a_label_by_a_write_is_described_as_the_enum() {
	for sql in [
		"DELETE FROM m WHERE feel = $1",
		"UPDATE m SET id = 10 WHERE feel = $1",
		"DELETE FROM m WHERE id = 1 RETURNING (feel = $1)",
		"INSERT INTO m (id, feel) VALUES (1, 'sad') RETURNING (feel = $1)",
		"INSERT INTO m (id, feel) VALUES (1, 'sad') ON CONFLICT (id) DO UPDATE SET feel = 'ok' \
		 WHERE m.feel = $1",
		"UPDATE dst SET id = 10 FROM m WHERE m.id = dst.id AND m.feel = $1",
		"DELETE FROM dst USING m WHERE m.id = dst.id AND m.feel = $1",
		"INSERT INTO dst (id) SELECT id + 10 FROM m WHERE feel = $1",
		"WITH c AS (SELECT id FROM m WHERE feel = $1) DELETE FROM dst USING c WHERE dst.id = c.id",
		"WITH c AS (SELECT id FROM m WHERE feel = $1) UPDATE dst SET id = 1 FROM c \
		 WHERE dst.id = c.id",
	] {
		assert_eq!(first(sql), (Some(MOOD), None), "{sql}");
	}
}

#[test]
fn the_parameters_of_every_clause_of_a_write_are_described_together() {
	let described = described(
		"UPDATE m SET moods = $1, id = $2 WHERE feel = $3 AND moods = $4 RETURNING lvl = $5",
	);
	assert_eq!(described.enum_params, [None, None, Some(MOOD), None, Some(LEVEL)]);
	assert_eq!(described.enum_array_params, [Some(MOOD), None, None, Some(MOOD), None]);
}

#[test]
fn a_parameter_both_assigned_and_compared_has_one_enum() {
	// A column of text assigned the parameter says nothing of an enum: the comparison does, as
	// PostgreSQL types the parameter by the comparison and stores the label as text.
	assert_eq!(first("UPDATE m SET name = $1 WHERE feel = $1"), (Some(MOOD), None));
	// Where the column assigned and the comparison name different types, which PostgreSQL
	// refuses, the parameter is described as one type only: the one the clauses of the analysis
	// query (`WHERE`, `RETURNING`) give it, which give it its type as well, and then the one
	// the values written give it, before the condition of `ON CONFLICT DO UPDATE`.
	for (sql, expected) in [
		("UPDATE m SET feel = $1 WHERE moods = $1", (None, Some(MOOD))),
		("UPDATE m SET moods = $1 WHERE feel = $1", (Some(MOOD), None)),
		("UPDATE m SET lvl = $1 WHERE feel = $1", (Some(MOOD), None)),
		("INSERT INTO m (id, feel) VALUES (1, $1) RETURNING moods = $1", (None, Some(MOOD))),
		(
			"INSERT INTO m (id, moods) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET name = 'x' \
			 WHERE m.feel = $1",
			(None, Some(MOOD)),
		),
		(
			"INSERT INTO m (id, feel) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET name = 'x' \
			 WHERE m.moods = $1",
			(Some(MOOD), None),
		),
	] {
		assert_eq!(first(sql), expected, "{sql}");
	}
}

#[test]
fn a_parameter_of_another_column_is_described_by_no_enum() {
	for sql in [
		"DELETE FROM m WHERE id = $1",
		"UPDATE m SET name = $1 WHERE id = 1",
		"DELETE FROM m WHERE name = $1 RETURNING feel",
		"INSERT INTO m (id, feel) VALUES (1, 'sad') ON CONFLICT (id) DO UPDATE SET feel = 'ok' \
		 WHERE m.id = $1",
	] {
		assert_eq!(first(sql), (None, None), "{sql}");
	}
}

/// No parameter is both a label and a list of labels.
fn assert_one_shape(sql: &str, described: &ParameterDescriptor) {
	for (index, (label, list)) in
		described.enum_params.iter().zip(&described.enum_array_params).enumerate()
	{
		assert!(label.is_none() || list.is_none(), "{sql}: ${} is a label and a list", index + 1);
	}
}

#[test]
fn the_query_of_an_insert_select_gives_a_parameter_a_list_of_labels() {
	for sql in [
		"INSERT INTO dst (id) SELECT id + 10 FROM m WHERE moods = $1",
		"INSERT INTO dst (id) SELECT id FROM (SELECT id FROM m WHERE moods = $1) s",
		"INSERT INTO dst (id) SELECT id FROM m WHERE id = 1 UNION SELECT id FROM m \
		 WHERE moods = $1",
	] {
		assert_eq!(first(sql), (None, Some(MOOD)), "{sql}");
	}
}

/// A parameter a write gives both a label and a list of labels, which PostgreSQL refuses, is
/// described as one of them: the one the first value written gives it, and the label where one
/// value gives it both.
#[test]
fn a_parameter_written_as_a_label_and_as_a_list_is_described_as_one() {
	for (sql, expected) in [
		("UPDATE m SET feel = $1, moods = $1", (Some(MOOD), None)),
		("UPDATE m SET moods = $1, feel = $1", (None, Some(MOOD))),
		("INSERT INTO m (id, feel, moods) VALUES (1, $1, $1)", (Some(MOOD), None)),
		("INSERT INTO m (id, moods, feel) VALUES (1, $1, $1)", (None, Some(MOOD))),
		("UPDATE m SET feel = $1, moods = $1 FROM dst WHERE dst.id = m.id", (Some(MOOD), None)),
		("UPDATE m SET moods = $1, feel = $1 FROM dst WHERE dst.id = m.id", (None, Some(MOOD))),
		("UPDATE m SET moods = CASE WHEN feel = $1 THEN moods ELSE $1 END", (Some(MOOD), None)),
		("INSERT INTO dst (id) SELECT id FROM m WHERE moods = $1 OR feel = $1", (Some(MOOD), None)),
	] {
		assert_eq!(first(sql), expected, "{sql}");
		assert_one_shape(sql, &described(sql));
	}
}

#[test]
fn the_writes_of_a_with_clause_give_a_parameter_one_shape() {
	let catalog = catalog();
	for (sql, expected) in [
		(
			"WITH a AS (UPDATE m SET feel = $1 RETURNING id), \
			 b AS (UPDATE m SET moods = $1 RETURNING id) SELECT 1",
			(Some(MOOD), None),
		),
		(
			"WITH a AS (UPDATE m SET moods = $1 RETURNING id), \
			 b AS (UPDATE m SET feel = $1 RETURNING id) SELECT 1",
			(None, Some(MOOD)),
		),
	] {
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("{sql}: not a select");
		};
		let described = crate::descriptor::pgsql::describe_write_ctes(select, &catalog, &[]);
		assert_one_shape(sql, &described);
		assert_eq!(
			(
				described.enum_params.first().copied().flatten(),
				described.enum_array_params.first().copied().flatten(),
			),
			expected,
			"{sql}"
		);
	}
}
