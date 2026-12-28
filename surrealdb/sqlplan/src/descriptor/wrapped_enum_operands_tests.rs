//! A parameter that an `IN` list, a comparison quantified over an array (`= ANY`, `<> ALL`), a
//! `COALESCE`, `NULLIF`, `GREATEST` or `LEAST`, or a `CASE` sets beside a column of a named enum,
//! or of a list of its labels, is described as that enum or that list, as PostgreSQL resolves the
//! operands of these expressions to one type.

use crate::binder;
use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::pgsql::PgWriteAnalysis;
use crate::descriptor::{ParameterDescriptor, SqlType};
use crate::dialect::DialectPolicy;

const MOOD: u32 = 7;
const LEVEL: u32 = 9;

/// `m(id int8, feel mood, moods mood[], name text, lvl level)`.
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

/// The enum and the enum of a list of labels of each of the first `count` parameters of `sql`.
fn enums(sql: &str, count: usize) -> Vec<(Option<u32>, Option<u32>)> {
	let described = described(sql);
	(0..count)
		.map(|index| {
			(
				described.enum_params.get(index).copied().flatten(),
				described.enum_array_params.get(index).copied().flatten(),
			)
		})
		.collect()
}

const LABEL: (Option<u32>, Option<u32>) = (Some(MOOD), None);
const LIST: (Option<u32>, Option<u32>) = (None, Some(MOOD));
const NEITHER: (Option<u32>, Option<u32>) = (None, None);

#[test]
fn the_items_of_an_in_list_of_a_list_of_labels_are_lists() {
	for sql in [
		"SELECT id FROM m WHERE moods IN ($1, $2)",
		"SELECT id FROM m WHERE moods NOT IN ($1, $2)",
		"SELECT moods IN ($1, $2) FROM m",
		"DELETE FROM m WHERE moods IN ($1, $2)",
		"UPDATE m SET name = 'x' WHERE moods IN ($1, $2)",
	] {
		assert_eq!(enums(sql, 2), [LIST, LIST], "{sql}");
	}
	assert_eq!(enums("SELECT id FROM m WHERE feel IN ($1, $2)", 2), [LABEL, LABEL]);
}

#[test]
fn a_comparison_quantified_over_an_array_relates_a_label_and_a_list() {
	for sql in [
		"SELECT id FROM m WHERE feel = ANY($1)",
		"SELECT id FROM m WHERE feel <> ALL($1)",
		"DELETE FROM m WHERE feel = ANY($1)",
		"UPDATE m SET name = 'x' WHERE feel <> ALL($1)",
	] {
		assert_eq!(enums(sql, 1), [LIST], "{sql}");
	}
	for sql in [
		"SELECT id FROM m WHERE $1 = ANY(moods)",
		"SELECT id FROM m WHERE $1 <> ALL(moods)",
		"DELETE FROM m WHERE $1 = ANY(moods)",
	] {
		assert_eq!(enums(sql, 1), [LABEL], "{sql}");
	}
}

#[test]
fn a_comparison_quantified_over_an_array_of_another_column_is_described_as_before() {
	for (sql, ty) in [
		("SELECT id FROM m WHERE name = ANY($1)", SqlType::Array(&SqlType::Text)),
		("SELECT id FROM m WHERE id = ANY($1)", SqlType::Array(&SqlType::Int8)),
		("SELECT id FROM m WHERE id <> ALL($1)", SqlType::Array(&SqlType::Int8)),
	] {
		let described = described(sql);
		assert_eq!(described.param_types, [ty], "{sql}");
		assert!(described.enum_params.iter().all(Option::is_none), "{sql}");
		assert!(described.enum_array_params.iter().all(Option::is_none), "{sql}");
	}
	// The type of the array of an operand the catalog cannot state is not changed by the enum.
	let described = described("SELECT id FROM m WHERE feel = ANY($1)");
	assert_eq!(described.param_types, [SqlType::Array(&SqlType::Text)]);
}

#[test]
fn the_arguments_of_coalesce_and_nullif_take_the_enum_of_their_peers() {
	for sql in [
		"SELECT COALESCE(moods, $1) FROM m",
		"SELECT NULLIF(moods, $1) FROM m",
		"SELECT id FROM m WHERE COALESCE($1, moods) = moods",
		"UPDATE m SET moods = COALESCE(moods, $1)",
		"DELETE FROM m WHERE NULLIF(moods, $1) IS NULL",
	] {
		assert_eq!(enums(sql, 1), [LIST], "{sql}");
	}
	for sql in [
		"SELECT COALESCE(feel, $1) FROM m",
		"SELECT NULLIF(feel, $1) FROM m",
		"SELECT GREATEST(feel, $1) FROM m",
		"UPDATE m SET feel = COALESCE(feel, $1)",
		"DELETE FROM m WHERE COALESCE(feel, $1) = 'sad'",
	] {
		assert_eq!(enums(sql, 1), [LABEL], "{sql}");
	}
	assert_eq!(enums("SELECT COALESCE(name, $1) FROM m", 1), [NEITHER]);
}

#[test]
fn a_result_of_a_case_or_a_value_compared_with_its_operand_takes_an_enum() {
	for (sql, expected) in [
		("SELECT CASE WHEN id = 1 THEN moods ELSE $1 END FROM m", LIST),
		("SELECT CASE WHEN id = 1 THEN $1 ELSE feel END FROM m", LABEL),
		("SELECT CASE feel WHEN $1 THEN 1 ELSE 0 END FROM m", LABEL),
		("SELECT CASE moods WHEN $1 THEN 1 ELSE 0 END FROM m", LIST),
		("UPDATE m SET moods = CASE WHEN id = 1 THEN $1 ELSE moods END", LIST),
		("DELETE FROM m WHERE CASE WHEN id = 1 THEN feel ELSE $1 END = 'sad'", LABEL),
		("SELECT CASE WHEN feel = 'sad' THEN $1 ELSE name END FROM m", NEITHER),
	] {
		assert_eq!(enums(sql, 1), [expected], "{sql}");
	}
}

/// PostgreSQL compares the operand of a simple `CASE` with the value of each branch, one at a
/// time, and no two values with each other, so a parameter takes the enum of the operand it is
/// compared with, on either side. An operand of no type of its own (a string literal, a
/// parameter) PostgreSQL 18 resolves to `text` first, and refuses the comparison with an enum
/// (`operator does not exist: text = mood`): a value is not typed by another value, and a
/// parameter operand compared with a column of an enum is described by it, as one side of a
/// comparison is by the other.
#[test]
fn the_values_of_a_simple_case_are_each_compared_with_its_operand() {
	for (sql, expected) in [
		("SELECT CASE feel WHEN $1 THEN 1 ELSE 0 END FROM m", LABEL),
		("SELECT CASE feel WHEN 'ok' THEN 1 WHEN $1 THEN 2 END FROM m", LABEL),
		("SELECT CASE moods WHEN $1 THEN 1 ELSE 0 END FROM m", LIST),
		("SELECT CASE $1 WHEN feel THEN 1 ELSE 0 END FROM m", LABEL),
		("SELECT CASE $1 WHEN moods THEN 1 ELSE 0 END FROM m", LIST),
		("SELECT CASE 'ok' WHEN feel THEN 1 WHEN $1 THEN 2 END FROM m", NEITHER),
		("SELECT CASE 'ok' WHEN $1 THEN 1 WHEN feel THEN 2 END FROM m", NEITHER),
		("SELECT CASE '{ok}' WHEN moods THEN 1 WHEN $1 THEN 2 END FROM m", NEITHER),
		("SELECT CASE '{ok}' WHEN $1 THEN 1 WHEN moods THEN 2 END FROM m", NEITHER),
		("DELETE FROM m WHERE CASE 'ok' WHEN feel THEN true WHEN $1 THEN false END", NEITHER),
		// A searched `CASE` compares nothing itself; its conditions are read as any expression.
		("SELECT CASE WHEN feel = $1 THEN 1 ELSE 0 END FROM m", LABEL),
		("SELECT CASE WHEN true THEN 1 WHEN moods = $1 THEN 2 END FROM m", LIST),
		// The results of a `CASE`, the `ELSE` among them, are resolved to one type.
		("SELECT CASE id WHEN 1 THEN feel WHEN 2 THEN $1 END FROM m", LABEL),
		("SELECT CASE id WHEN 1 THEN feel ELSE $1 END FROM m", LABEL),
		("SELECT CASE id WHEN 1 THEN moods ELSE $1 END FROM m", LIST),
		("SELECT CASE name WHEN 'x' THEN $1 ELSE feel END FROM m", LABEL),
	] {
		assert_eq!(enums(sql, 1), [expected], "{sql}");
	}
	assert_eq!(
		enums("SELECT CASE feel WHEN $1 THEN 1 WHEN $2 THEN 2 END FROM m", 2),
		[LABEL, LABEL]
	);
	assert_eq!(
		enums("SELECT CASE name WHEN $1 THEN 1 WHEN $2 THEN 2 END FROM m", 2),
		[NEITHER, NEITHER]
	);
}

/// A parameter a query sets beside both a label and a list of labels, which PostgreSQL refuses,
/// is described as one of them: the label.
#[test]
fn a_parameter_beside_a_label_and_a_list_is_described_as_the_label() {
	for sql in [
		"SELECT id FROM m WHERE feel = $1 OR moods = $1",
		"SELECT id FROM m WHERE moods = $1 OR feel = $1",
		"SELECT feel = $1 FROM m WHERE moods = $1",
		"SELECT id FROM m WHERE feel IN ($1) OR moods IN ($1)",
	] {
		assert_eq!(enums(sql, 1), [LABEL], "{sql}");
	}
}

#[test]
fn an_operand_beside_an_expression_of_an_enum_takes_its_enum() {
	for (sql, expected) in [
		("SELECT COALESCE(COALESCE(feel, NULL), $1) FROM m", vec![LABEL]),
		("SELECT COALESCE(COALESCE(moods, NULL), $1) FROM m", vec![LIST]),
		("SELECT COALESCE($1, COALESCE(feel, NULL)) FROM m", vec![LABEL]),
		("SELECT id FROM m WHERE COALESCE(feel, 'ok') = $1", vec![LABEL]),
		("SELECT id FROM m WHERE $1 = COALESCE(feel, 'ok')", vec![LABEL]),
		("SELECT id FROM m WHERE COALESCE(moods, NULL) = $1", vec![LIST]),
		("SELECT id FROM m WHERE CASE WHEN id = 1 THEN feel ELSE 'ok' END = $1", vec![LABEL]),
		("SELECT id FROM m WHERE CASE feel WHEN 'ok' THEN moods END = $1", vec![LIST]),
		("SELECT id FROM m WHERE NULLIF(feel, 'ok') = $1", vec![LABEL]),
		("SELECT id FROM m WHERE GREATEST(moods, NULL) = $1", vec![LIST]),
		("SELECT id FROM m WHERE COALESCE(feel, $2) = $1", vec![LABEL, LABEL]),
		("SELECT id FROM m WHERE COALESCE(feel, 'ok') IN ($1)", vec![LABEL]),
		("SELECT id FROM m WHERE COALESCE(moods, NULL) IN ($1, $2)", vec![LIST, LIST]),
		("SELECT id FROM m WHERE COALESCE(feel, 'ok') BETWEEN $1 AND 'sad'", vec![LABEL]),
		("SELECT id FROM m WHERE COALESCE(feel, 'ok') = ANY($1)", vec![LIST]),
		("SELECT id FROM m WHERE $1 = ANY(COALESCE(moods, NULL))", vec![LABEL]),
		("SELECT CASE COALESCE(feel, NULL) WHEN $1 THEN 1 END FROM m", vec![LABEL]),
		("DELETE FROM m WHERE COALESCE(feel, 'ok') = $1", vec![LABEL]),
		("UPDATE m SET name = 'x' WHERE COALESCE(moods, NULL) = $1", vec![LIST]),
	] {
		assert_eq!(enums(sql, expected.len()), expected, "{sql}");
	}
}

/// PostgreSQL resolves `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` and `CASE` from their own
/// operands, to `text` where they are all parameters or literals, before the comparison or the
/// assignment they sit in is read: it refuses these statements, and they say nothing of an enum.
#[test]
fn an_operand_whose_peers_are_all_untyped_takes_no_enum() {
	for sql in [
		"UPDATE m SET moods = COALESCE($1, NULL)",
		"UPDATE m SET feel = COALESCE($1, 'ok')",
		"UPDATE m SET moods = CASE WHEN id = 1 THEN $1 ELSE NULL END",
		"INSERT INTO m (id, feel) VALUES (1, COALESCE($1, 'ok'))",
		"SELECT id FROM m WHERE moods = COALESCE($1, NULL)",
		"SELECT id FROM m WHERE feel = COALESCE($1, NULL)",
		"SELECT id FROM m WHERE feel = CASE WHEN id = 1 THEN $1 ELSE 'ok' END",
	] {
		assert_eq!(enums(sql, 1), [NEITHER], "{sql}");
	}
}

/// A parameter beside an expression of a type other than an enum is described by that type where
/// the analysis gives it one, and left to the client (`Unknown`, announced as `text`) otherwise.
#[test]
fn an_operand_beside_an_expression_of_another_type_is_described_as_before() {
	for (sql, ty) in [
		("SELECT id FROM m WHERE name = COALESCE($1, 'x')", SqlType::Unknown),
		("SELECT id FROM m WHERE COALESCE(name, NULL) = $1", SqlType::Text),
		("UPDATE m SET name = COALESCE($1, 'x')", SqlType::Unknown),
		("SELECT id FROM m WHERE id = ANY($1)", SqlType::Array(&SqlType::Int8)),
		("SELECT id FROM m WHERE COALESCE(id, 0) = $1", SqlType::Int8),
	] {
		let described = described(sql);
		assert_eq!(described.param_types, [ty], "{sql}");
		assert!(described.enum_params.iter().all(Option::is_none), "{sql}");
		assert!(described.enum_array_params.iter().all(Option::is_none), "{sql}");
	}
}

/// PostgreSQL compares the subject of an `IN` list with each item, and the subject of a
/// `BETWEEN` with each bound, so a parameter takes the enum of the operand it is compared with,
/// on either side.
#[test]
fn the_subject_of_an_in_list_or_a_between_and_each_operand_type_each_other() {
	for (sql, expected) in [
		("SELECT id FROM m WHERE $1 IN (feel)", vec![LABEL]),
		("SELECT id FROM m WHERE $1 IN (feel, feel)", vec![LABEL]),
		("SELECT id FROM m WHERE $1 IN (moods)", vec![LIST]),
		("SELECT id FROM m WHERE $1 NOT IN (moods, moods)", vec![LIST]),
		("SELECT id FROM m WHERE $1 IN (COALESCE(feel, 'ok'))", vec![LABEL]),
		("SELECT id FROM m WHERE feel IN ($1, 'ok')", vec![LABEL]),
		("SELECT id FROM m WHERE $1 BETWEEN feel AND 'ok'", vec![LABEL]),
		("SELECT id FROM m WHERE $1 BETWEEN moods AND moods", vec![LIST]),
		("SELECT id FROM m WHERE feel BETWEEN $1 AND $2", vec![LABEL, LABEL]),
		("SELECT id FROM m WHERE feel NOT BETWEEN $1 AND 'ok'", vec![LABEL]),
		("SELECT id FROM m WHERE feel BETWEEN SYMMETRIC $1 AND $2", vec![LABEL, LABEL]),
		("SELECT id FROM m WHERE moods BETWEEN $1 AND $2", vec![LIST, LIST]),
		("SELECT id FROM m WHERE moods BETWEEN $1 AND moods", vec![LIST]),
		("DELETE FROM m WHERE $1 IN (moods)", vec![LIST]),
		("UPDATE m SET name = 'x' WHERE moods BETWEEN $1 AND $2", vec![LIST, LIST]),
	] {
		assert_eq!(enums(sql, expected.len()), expected, "{sql}");
	}
	// Two items, or two bounds, are not compared with each other: PostgreSQL types the parameter
	// by the literal subject it is compared with.
	for sql in [
		"SELECT id FROM m WHERE 'ok' IN (feel, $1)",
		"SELECT id FROM m WHERE 'ok' BETWEEN $1 AND feel",
	] {
		assert_eq!(enums(sql, 1), [NEITHER], "{sql}");
	}
}

/// A parameter set beside two enums, which PostgreSQL refuses, is described by the first.
#[test]
fn a_parameter_set_beside_two_enums_takes_the_first() {
	const MOOD_LABEL: (Option<u32>, Option<u32>) = (Some(MOOD), None);
	const LEVEL_LABEL: (Option<u32>, Option<u32>) = (Some(LEVEL), None);
	for (sql, expected) in [
		("SELECT id FROM m WHERE feel = $1 OR lvl = $1", MOOD_LABEL),
		("SELECT id FROM m WHERE lvl = $1 OR feel = $1", LEVEL_LABEL),
		("SELECT id FROM m WHERE feel IN ($1) OR lvl IN ($1)", MOOD_LABEL),
		("SELECT id FROM m WHERE lvl IN ($1) OR feel IN ($1)", LEVEL_LABEL),
		("SELECT id FROM m WHERE $1 BETWEEN feel AND lvl", MOOD_LABEL),
		("SELECT id FROM m WHERE $1 BETWEEN lvl AND feel", LEVEL_LABEL),
		("SELECT id FROM m WHERE lvl = $1 AND COALESCE(feel, $1) = 'ok'", LEVEL_LABEL),
		("DELETE FROM m WHERE feel = $1 OR lvl = $1", MOOD_LABEL),
	] {
		assert_eq!(enums(sql, 1), [expected], "{sql}");
	}
}
