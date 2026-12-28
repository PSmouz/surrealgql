//! A parameter beside an expression of a named enum, or of a list of its labels, is described as
//! that enum or that list only where the operator between them resolves both operands to one
//! type, as PostgreSQL 18 announces it (`pg_prepared_statements.parameter_types` of the same
//! statement): a comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`), the
//! array operators `@>`, `<@` and `&&`, and `||` beside a list. `||` beside one label reads the
//! parameter as `text`.

use crate::binder;
use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::ParameterDescriptor;
use crate::descriptor::pgsql::PgWriteAnalysis;
use crate::dialect::DialectPolicy;

const MOOD: u32 = 7;

/// `m(id int8, feel mood, moods mood[], name text)`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_enums(vec![EnumType::declared(
		"mood",
		MOOD,
		&["sad".to_owned(), "ok".to_owned()],
	)]);
	catalog.add_table(
		TableSchema::new(
			"m",
			vec![
				ColumnInfo::new("id", 0).with_type("int8"),
				ColumnInfo::new("feel", 1),
				ColumnInfo::new("moods", 2),
				ColumnInfo::new("name", 3).with_type("text"),
			],
		)
		.with_schema("public"),
	);
	let column = |shape| EnumColumn {
		reference: EnumRef::Named("mood".to_owned()),
		shape,
	};
	catalog.with_enum_column("m", "feel", column(EnumShape::Scalar)).with_enum_column(
		"m",
		"moods",
		column(EnumShape::Array),
	)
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

/// The enum and the enum of a list of labels of the first parameter of `sql`.
fn enum_of_first(sql: &str) -> (Option<u32>, Option<u32>) {
	let described = described(sql);
	(
		described.enum_params.first().copied().flatten(),
		described.enum_array_params.first().copied().flatten(),
	)
}

const LABEL: (Option<u32>, Option<u32>) = (Some(MOOD), None);
const LIST: (Option<u32>, Option<u32>) = (None, Some(MOOD));
const NEITHER: (Option<u32>, Option<u32>) = (None, None);

#[test]
fn a_parameter_concatenated_with_a_label_is_text() {
	for sql in [
		"SELECT COALESCE(feel, NULL) || $1 FROM m",
		"SELECT feel || $1 FROM m",
		"SELECT $1 || feel FROM m",
		"SELECT 'sad'::mood || $1",
		"SELECT 1 FROM m WHERE (feel || $1) = 'x'",
		"SELECT 1 FROM m WHERE CASE WHEN true THEN feel END || $1 = 'x'",
		"UPDATE m SET name = feel || $1",
	] {
		assert_eq!(enum_of_first(sql), NEITHER, "{sql}");
	}
}

#[test]
fn a_parameter_concatenated_with_a_list_of_labels_is_that_list() {
	for sql in [
		"SELECT moods || $1 FROM m",
		"SELECT $1 || moods FROM m",
		"SELECT COALESCE(moods, NULL) || $1 FROM m",
		"SELECT NULL::mood[] || $1",
	] {
		assert_eq!(enum_of_first(sql), LIST, "{sql}");
	}
}

#[test]
fn a_parameter_compared_with_a_label_is_that_enum() {
	for sql in [
		"SELECT 1 FROM m WHERE feel = $1",
		"SELECT 1 FROM m WHERE feel <> $1",
		"SELECT 1 FROM m WHERE feel < $1",
		"SELECT 1 FROM m WHERE feel <= $1",
		"SELECT 1 FROM m WHERE feel > $1",
		"SELECT 1 FROM m WHERE feel >= $1",
		"SELECT 1 FROM m WHERE feel IS DISTINCT FROM $1",
		"SELECT 1 FROM m WHERE feel IS NOT DISTINCT FROM $1",
		"SELECT 1 FROM m WHERE COALESCE(feel, NULL) = $1",
		"SELECT 1 FROM m WHERE $1 >= COALESCE(NULL, feel)",
	] {
		assert_eq!(enum_of_first(sql), LABEL, "{sql}");
	}
}

#[test]
fn a_parameter_compared_with_a_list_of_labels_is_that_list() {
	for sql in [
		"SELECT 1 FROM m WHERE moods = $1",
		"SELECT 1 FROM m WHERE moods < $1",
		"SELECT 1 FROM m WHERE moods IS DISTINCT FROM $1",
		"SELECT 1 FROM m WHERE moods @> $1",
		"SELECT 1 FROM m WHERE moods <@ $1",
		"SELECT 1 FROM m WHERE moods && $1",
		"SELECT 1 FROM m WHERE COALESCE(moods, NULL) @> $1",
	] {
		assert_eq!(enum_of_first(sql), LIST, "{sql}");
	}
}
