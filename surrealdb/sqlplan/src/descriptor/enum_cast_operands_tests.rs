//! An explicit cast to a named enum (`'sad'::mood`, `NULL::mood[]`) is an expression of that
//! enum, or of a list of its labels, as a column of it is: a parameter compared with it, or set
//! beside it in a `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` or `CASE`, takes its type, and a
//! parameter cast to an enum (`$1::mood`) is of that type itself. A cast to any other type, a
//! domain among them, gives no parameter an enum.

use surrealdb_expr::expr::Kind;

use crate::binder;
use crate::catalog::{
	ColumnInfo, DomainType, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
};
use crate::descriptor::pgsql::PgWriteAnalysis;
use crate::descriptor::{ParameterDescriptor, SqlType};
use crate::dialect::DialectPolicy;

const MOOD: u32 = 7;
const LEVEL: u32 = 9;

/// `m(id int8, feel mood, moods mood[], name text, lvl level)`, with the domains `moodd` over
/// `mood` and `posint` over `int8`.
fn catalog() -> MemoryCatalog {
	let domain = |name: &str, id, base, base_type: &str| DomainType {
		name: name.to_owned(),
		id,
		base,
		base_type: base_type.to_owned(),
		not_null: false,
		default: None,
		checks: Vec::new(),
	};
	let mut catalog = MemoryCatalog::new()
		.with_enums(vec![
			EnumType::declared("mood", MOOD, &["sad".to_owned(), "ok".to_owned()]),
			EnumType::declared("level", LEVEL, &["low".to_owned(), "high".to_owned()]),
		])
		.with_domains(vec![
			domain("moodd", 11, Kind::Named("mood".to_owned()), "mood"),
			domain("posint", 12, Kind::Int, "int8"),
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

/// The id of the enum a parameter is described as, and the id of the enum whose list of labels it
/// is described as.
type Enums = (Option<u32>, Option<u32>);

/// The enum and the enum of a list of labels of the first parameter of `sql`.
fn enum_of_first(sql: &str) -> Enums {
	let described = described(sql);
	(
		described.enum_params.first().copied().flatten(),
		described.enum_array_params.first().copied().flatten(),
	)
}

/// Refuses the statements whose first parameter is not given the enum, or the list of labels,
/// paired with them, naming them all.
fn check(cases: &[(&str, Enums)]) {
	let failures: Vec<String> = cases
		.iter()
		.filter_map(|(sql, expected)| {
			let found = enum_of_first(sql);
			(found != *expected).then(|| format!("{sql}: {found:?}, not {expected:?}"))
		})
		.collect();
	assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

const LABEL: Enums = (Some(MOOD), None);
const LIST: Enums = (None, Some(MOOD));
const LEVEL_LABEL: Enums = (Some(LEVEL), None);

/// The statements are grouped under the type PostgreSQL gives their `$1`.
#[test]
fn a_peer_cast_to_an_enum_gives_the_parameter_its_enum() {
	check(&[
		// mood
		("SELECT id FROM m WHERE feel = COALESCE(NULL::mood, $1)", LABEL),
		("SELECT COALESCE(NULL::mood, $1) FROM m", LABEL),
		("SELECT COALESCE($1, NULL::mood) FROM m", LABEL),
		("SELECT COALESCE(NULL::public.mood, $1) FROM m", LABEL),
		("SELECT NULLIF($1, 'sad'::mood) FROM m", LABEL),
		("SELECT GREATEST($1, 'sad'::mood) FROM m", LABEL),
		("SELECT CASE WHEN id = 1 THEN 'ok'::mood ELSE $1 END FROM m", LABEL),
		("UPDATE m SET name = 'x' WHERE COALESCE(NULL::mood, $1) = 'sad'", LABEL),
		// mood[]
		("SELECT id FROM m WHERE moods = COALESCE(NULL::mood[], $1)", LIST),
		("SELECT COALESCE(NULL::mood[], $1) FROM m", LIST),
		("SELECT COALESCE(NULL::mood[][], $1) FROM m", LIST),
		// level
		("SELECT COALESCE(NULL::level, $1) FROM m", LEVEL_LABEL),
	]);
}

/// The statements are grouped under the type PostgreSQL gives their `$1`.
#[test]
fn a_parameter_compared_with_a_cast_to_an_enum_takes_its_enum() {
	check(&[
		// mood
		("SELECT id FROM m WHERE $1 = 'sad'::mood", LABEL),
		("SELECT id FROM m WHERE 'sad'::mood = $1", LABEL),
		("SELECT id FROM m WHERE $1 IN ('sad'::mood)", LABEL),
		("SELECT id FROM m WHERE $1 IN ('sad'::mood, 'ok'::mood)", LABEL),
		("SELECT id FROM m WHERE $1 BETWEEN 'sad'::mood AND 'ok'::mood", LABEL),
		("SELECT id FROM m WHERE $1 = ANY('{sad}'::mood[])", LABEL),
		("DELETE FROM m WHERE $1 = 'sad'::mood", LABEL),
		// mood[]
		("SELECT id FROM m WHERE 'sad'::mood = ANY($1)", LIST),
	]);
}

/// The statements are grouped under the type PostgreSQL gives their `$1`: a parameter cast to
/// an enum is of that enum wherever the cast sits, and a cast applied after it does not change it.
#[test]
fn a_parameter_cast_to_an_enum_is_of_that_enum() {
	check(&[
		// mood
		("SELECT id FROM m WHERE feel = $1::mood", LABEL),
		("SELECT $1::mood FROM m", LABEL),
		("SELECT id FROM m WHERE name = $1::mood::text", LABEL),
		("SELECT id FROM m WHERE feel = COALESCE($1::mood, 'ok')", LABEL),
		("INSERT INTO m (id, feel) VALUES (1, $1::mood)", LABEL),
		("UPDATE m SET name = 'x' WHERE feel = $1::mood", LABEL),
		// mood[]
		("SELECT $1::mood[] FROM m", LIST),
		// level
		("SELECT COALESCE(NULL::mood, $1::level::text::mood) FROM m", LEVEL_LABEL),
	]);
}

/// A cast to a type other than an enum, a domain among them, gives the parameter no enum, and the
/// type it is described by is the one the analysis gives it without the enums.
#[test]
fn a_cast_to_another_type_gives_no_enum() {
	for (sql, ty) in [
		("SELECT COALESCE(NULL::int8, $1) FROM m", SqlType::Int8),
		("SELECT COALESCE(NULL::text, $1) FROM m", SqlType::Text),
		("SELECT id FROM m WHERE $1 = 'x'::text", SqlType::Text),
		("SELECT $1::int8 FROM m", SqlType::Int8),
		("SELECT $1::text[] FROM m", SqlType::Array(&SqlType::Text)),
		("SELECT COALESCE(NULL::posint, $1) FROM m", SqlType::Unknown),
		("SELECT $1::posint FROM m", SqlType::Unknown),
		("SELECT COALESCE(NULL::moodd, $1) FROM m", SqlType::Unknown),
		("SELECT $1::moodd FROM m", SqlType::Unknown),
	] {
		let described = described(sql);
		assert_eq!(described.param_types, [ty], "{sql}");
		assert!(described.enum_params.iter().all(Option::is_none), "{sql}");
		assert!(described.enum_array_params.iter().all(Option::is_none), "{sql}");
	}
}
