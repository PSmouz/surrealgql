//! A parameter that a statement assigns to, or compares with, a column holding a list of the
//! labels of a named enum (`mood[]`) is described as the array of that enum, so that a client that
//! leaves the parameter's type open is told to send the text of an array of labels.

use crate::binder;
use crate::catalog::{
	ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::SqlType;
use crate::descriptor::pgsql::PgWriteAnalysis;
use crate::dialect::DialectPolicy;

const MOOD: u32 = 7;

/// `t(id int8, name text, mood mood, moods mood[], tags text[])`.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_enums(vec![EnumType::declared(
		"mood",
		MOOD,
		&["sad".to_owned(), "ok".to_owned(), "happy".to_owned()],
	)]);
	catalog.add_table(
		TableSchema::new(
			"t",
			vec![
				ColumnInfo::new("id", 0).with_type("int8"),
				ColumnInfo::new("name", 1).with_type("text"),
				ColumnInfo::new("mood", 2),
				ColumnInfo::new("moods", 3),
				ColumnInfo::new("tags", 4),
			],
		)
		.with_schema("public"),
	);
	let catalog = catalog.with_enum_column(
		"t",
		"mood",
		EnumColumn {
			reference: EnumRef::Named("mood".to_owned()),
			shape: EnumShape::Scalar,
		},
	);
	catalog.with_enum_column(
		"t",
		"moods",
		EnumColumn {
			reference: EnumRef::Named("mood".to_owned()),
			shape: EnumShape::Array,
		},
	)
}

/// The array enums and the scalar enums of the parameters of the write `sql`.
fn described_write(sql: &str) -> (Vec<Option<u32>>, Vec<Option<u32>>) {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let metadata = PgWriteAnalysis::new(&stmts[0])
		.unwrap_or_else(|| panic!("{sql}: not a write"))
		.describe(&catalog, &[])
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
	(metadata.parameters.enum_array_params, metadata.parameters.enum_params)
}

/// The array enums of the parameters of the select `sql`.
fn described_select(sql: &str) -> Vec<Option<u32>> {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters(&catalog)
		.enum_array_params
}

#[test]
fn a_parameter_inserted_into_a_column_of_an_enum_list_is_described_as_the_list() {
	let (arrays, scalars) =
		described_write("INSERT INTO t (name, mood, moods, tags) VALUES ($1, $2, $3, $4)");
	assert_eq!(arrays, [None, None, Some(MOOD), None]);
	assert_eq!(scalars, [None, Some(MOOD), None, None]);
}

#[test]
fn every_row_of_a_multi_row_insert_is_described() {
	let (arrays, _) = described_write("INSERT INTO t (moods) VALUES ($1), ($2)");
	assert_eq!(arrays, [Some(MOOD), Some(MOOD)]);
}

#[test]
fn a_parameter_assigned_by_an_update_or_a_conflict_is_described_as_the_list() {
	for sql in [
		"UPDATE t SET moods = $1 WHERE id = $2",
		"INSERT INTO t (id, moods) VALUES ($2, $1) ON CONFLICT (id) DO UPDATE SET moods = $1",
	] {
		let (arrays, _) = described_write(sql);
		assert_eq!(arrays[0], Some(MOOD), "{sql}");
	}
}

#[test]
fn a_parameter_compared_with_a_column_of_an_enum_list_is_described_as_the_list() {
	for sql in [
		"SELECT id FROM t WHERE moods = $1",
		"SELECT id FROM t WHERE $1 = moods",
		"SELECT id FROM t WHERE moods @> $1",
		"SELECT id FROM t WHERE moods && $1 AND id = $2",
	] {
		assert_eq!(described_select(sql)[0], Some(MOOD), "{sql}");
	}
}

#[test]
fn a_parameter_that_is_not_the_whole_list_is_not_described_as_one() {
	// The parameter of a column of text, of one label, and of a cast: nothing is said of them.
	for slots in [
		described_write("INSERT INTO t (tags) VALUES ($1)").0,
		described_write("INSERT INTO t (mood) VALUES ($1)").0,
		described_write("INSERT INTO t (moods) VALUES ($1::text[])").0,
		described_select("SELECT id FROM t WHERE id = $1"),
		described_select("SELECT id FROM t WHERE tags && $1"),
	] {
		assert!(slots.iter().all(Option::is_none), "{slots:?}");
	}
}

#[test]
fn the_other_parameter_types_are_unchanged() {
	let catalog = catalog();
	let stmts =
		surrealdb_pgsql::parse_statements("INSERT INTO t (id, moods) VALUES ($1, $2)").unwrap();
	let metadata = PgWriteAnalysis::new(&stmts[0]).unwrap().describe(&catalog, &[]).unwrap();
	assert_eq!(metadata.parameters.param_types[0], SqlType::Int8);
}
