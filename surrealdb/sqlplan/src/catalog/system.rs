//! PostgreSQL and standard SQL system catalog schemas and synthetic views (P-05).
//!
//! Provides static table schemas and synthetic rows for PostgreSQL system catalogs
//! (`pg_type`, `pg_class`, `pg_namespace`, `pg_attribute`, `pg_am`, `pg_database`,
//! `pg_proc`, `pg_index`, `pg_settings`, `pg_roles`, `pg_user`, `pg_range`, `pg_enum`,
//! `pg_description`, `pg_constraint`, `pg_foreign_data_wrapper`, `pg_foreign_server`,
//! `pg_collation`) and ANSI/ISO `information_schema` views (`tables`, `columns`,
//! `schemata`, `views`).
//!
//! These synthetic tables are essential for database GUI tools (DBeaver, DataGrip,
//! pgAdmin, Metabase) and ORMs (Prisma, Hasura, SQLAlchemy, Hibernate) to discover
//! schemas, tables, columns, indexes, types, and server configuration.

use surrealdb_expr::expr::logical::{LogicalExpr, LogicalLiteral};
use surrealdb_expr::expr::{BinaryOperator, Param};
use surrealdb_strand::Strand;

use super::relations::{
	IndexEntry, default_opclass, object_comments, oid_of_table, user_constraints, user_indexes,
	visible_serial_columns, with_visible_sequence_names,
};
use super::{ColumnInfo, TableSchema, UserTypes, kind_type_name};
use crate::catalog::{CompositeType, DomainType};
use crate::descriptor::{composite_relation_oid, composite_type_oid, domain_type_oid};
use crate::dialect::SqlDialect;
use crate::reported_type::{mysql_reported_type, pg_reported_type};
use crate::session_vars;

mod table_listing;

// --- Helper constructors for LogicalExpr rows ---

#[inline]
fn str_val(s: impl AsRef<str>) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::String(Strand::from(s.as_ref())))
}

#[inline]
fn int_val(i: i64) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Integer(i))
}

#[inline]
fn bool_val(b: bool) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Bool(b))
}

#[inline]
fn float_val(f: f64) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Float(f))
}

#[inline]
fn null_val() -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Null)
}

fn int_array(values: &[i64]) -> LogicalExpr {
	LogicalExpr::Array(values.iter().map(|v| int_val(*v)).collect())
}

#[inline]
fn str_array(values: &[String]) -> LogicalExpr {
	LogicalExpr::Array(values.iter().map(str_val).collect())
}

#[inline]
fn row(fields: Vec<(&'static str, LogicalExpr)>) -> LogicalExpr {
	LogicalExpr::Object(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

/// Normalizes a table name and optional schema to canonical (schema, table) parts.
fn normalize_table_name<'a>(schema: Option<&'a str>, name: &'a str) -> (Option<&'a str>, &'a str) {
	if let Some(rest) = name.strip_prefix("pg_catalog.") {
		(Some("pg_catalog"), rest)
	} else if let Some(rest) = name.strip_prefix("information_schema.") {
		(Some("information_schema"), rest)
	} else {
		(schema, name)
	}
}

/// Returns true if the relation refers to a known system catalog or information_schema table.
pub fn is_system_catalog_table(schema: Option<&str>, name: &str) -> bool {
	if schema == Some(super::mysql_info::SCHEMA) {
		return super::mysql_info::is_relation(name);
	}
	if schema == Some(super::mysql_info::PERF_SCHEMA) {
		return super::mysql_info::is_perf_relation(name);
	}
	let (norm_schema, norm_name) = normalize_table_name(schema, name);
	match norm_schema {
		Some("pg_catalog") => {
			matches!(
				norm_name,
				"pg_type"
					| "pg_class" | "pg_namespace"
					| "pg_attribute"
					| "pg_am" | "pg_database"
					| "pg_proc" | "pg_index"
					| "pg_settings" | "pg_roles"
					| "pg_user" | "pg_range"
					| "pg_enum" | "pg_description"
					| "pg_constraint"
					| "pg_sequences"
					| "pg_sequence" | "pg_depend"
					| "pg_tablespace"
					| "pg_stat_activity"
					| "pg_prepared_statements"
					| "pg_trigger" | "pg_auth_members"
					| "pg_cast" | "pg_operator"
					| "pg_attrdef" | "pg_opclass"
					| "pg_policies" | "pg_policy"
					| "pg_statistic_ext"
					| "pg_inherits" | "pg_publication"
					| "pg_publication_rel"
					| "pg_publication_namespace"
					| "pg_stat_user_indexes"
					| "pg_views" | "pg_matviews"
					| "pg_tables" | "pg_indexes"
					| "pg_language" | "pg_extension"
					| "pg_foreign_data_wrapper"
					| "pg_foreign_server"
					| "pg_collation"
			)
		}
		Some("information_schema") => {
			matches!(
				norm_name,
				"tables"
					| "columns" | "schemata"
					| "domains" | "views"
					| "sequences" | "table_constraints"
					| "constraint_column_usage"
					| "key_column_usage"
					| "referential_constraints"
					| "check_constraints"
					| "column_statistics"
			)
		}
		None => {
			matches!(
				norm_name,
				"pg_type"
					| "pg_class" | "pg_namespace"
					| "pg_attribute"
					| "pg_am" | "pg_database"
					| "pg_proc" | "pg_index"
					| "pg_settings" | "pg_roles"
					| "pg_user" | "pg_range"
					| "pg_enum" | "pg_description"
					| "pg_constraint"
					| "pg_sequences"
					| "pg_sequence" | "pg_depend"
					| "pg_tablespace"
					| "pg_stat_activity"
					| "pg_prepared_statements"
					| "pg_trigger" | "pg_auth_members"
					| "pg_cast" | "pg_operator"
					| "pg_attrdef" | "pg_opclass"
					| "pg_policies" | "pg_policy"
					| "pg_statistic_ext"
					| "pg_inherits" | "pg_publication"
					| "pg_publication_rel"
					| "pg_publication_namespace"
					| "pg_stat_user_indexes"
					| "pg_views" | "pg_matviews"
					| "pg_tables" | "pg_indexes"
					| "pg_language" | "pg_extension"
					| "pg_foreign_data_wrapper"
					| "pg_foreign_server"
					| "pg_collation"
			)
		}
		_ => false,
	}
}

const ATTRDEF_OID_BASE: i64 = 3_000_000;

/// The oid of `pg_class`, the catalog that `pg_description` names for the comment of a table or
/// of a column.
const PG_CLASS_OID: i64 = 1259;

/// The oid of the first sequence relation `pg_class` lists, in a range of its own beside those
/// of the indexes, constraints, defaults and row types.
pub(crate) const SEQUENCE_OID_BASE: i64 = 5_000_000;

/// The end of the oids the user enum types and their array types take.
const ENUM_OID_RANGE_END: i64 =
	(crate::descriptor::ENUM_TYPE_OID_BASE + 2 * crate::descriptor::ENUM_ARRAY_OID_OFFSET) as i64;

/// The oid of the first table row type: the oid of the composite row type of the table at
/// `position` among the user tables is this plus `position`, in its `pg_class` row's `reltype` and
/// its `pg_type` row's `oid`. Row types share `pg_type` with the user enum types and their arrays,
/// so the range starts where theirs ends.
const TABLE_TYPE_OID_BASE: i64 = ENUM_OID_RANGE_END;

// The table row types, which start past the enum types and their arrays, end below the sequences.
const _: () = assert!(TABLE_TYPE_OID_BASE < SEQUENCE_OID_BASE);

/// The sort-key stride `EnumDefinition` leaves between labels declared together, so that
/// `enumsortorder` of such labels counts 1, 2, 3, and a label inserted between two takes a
/// fraction.
const ENUM_SORT_ORDER_UNIT: u64 = 1 << 32;

/// The element type oid of an enum array type oid.
fn array_elem(array_oid: i64) -> u32 {
	(array_oid as u32).wrapping_sub(crate::descriptor::ENUM_ARRAY_OID_OFFSET)
}

/// The default expression of a column numbered by `sequence` in `schema`, as `pg_get_expr` reads
/// it back.
fn nextval_default(schema: &str, sequence: &str) -> String {
	let qualified = match sequence.split_once('.') {
		Some((s, n)) if !s.is_empty() && !n.is_empty() => {
			format!("{}.{}", super::relations::quote_ident(s), super::relations::quote_ident(n))
		}
		_ if schema != "public" => format!(
			"{}.{}",
			super::relations::quote_ident(schema),
			super::relations::quote_ident(sequence)
		),
		_ => super::relations::quote_ident(sequence),
	};
	format!("nextval('{qualified}'::regclass)")
}

/// The type that a default of `column` is printed for, or `None` for a column whose defaults are
/// not printed: an array, a document, a time of day, a composite type, a domain, or an enum
/// that is a set, an array or not one the database defines.
///
/// The type is the one `information_schema.columns` reports for the column, so that a string is
/// followed by the name of the type the column lists.
fn default_type(
	column: &ColumnInfo,
	user_enums: &[crate::catalog::EnumType],
) -> Option<crate::column_default::DefaultType> {
	use crate::column_default::DefaultType;

	if column.composite.is_some() || column.domain.is_some() {
		return None;
	}
	if let Some(held) = &column.enum_held {
		let crate::catalog::EnumRef::Named(name) = &held.reference else {
			return None;
		};
		if !user_enums.iter().any(|ty| ty.name == *name) {
			return None;
		}
		let pg_name = crate::type_name::pg_type_name(name).into_owned();
		return match held.shape {
			crate::catalog::EnumShape::Scalar => Some(DefaultType::Enum(pg_name)),
			crate::catalog::EnumShape::Array => Some(DefaultType::Array {
				element_pg_type: crate::catalog::relations::quote_ident(&pg_name),
				element_type: Box::new(DefaultType::Enum(pg_name)),
			}),
			crate::catalog::EnumShape::Set => None,
		};
	}
	let name = DeclaredColumnFacts::of(column, SqlDialect::Postgres)
		.map(|facts| facts.data_type)
		.or_else(|| column.data_type.clone())
		.unwrap_or_else(|| "text".to_owned());
	let sql_type = crate::SqlType::from_name(&name);
	if let crate::SqlType::Array(inner) = sql_type {
		let elem = scalar_default_type(*inner, name.strip_suffix("[]").unwrap_or(&name))?;
		let elem_pg = pg_array_element_cast_name(*inner, &name);
		return Some(DefaultType::Array {
			element_pg_type: elem_pg,
			element_type: Box::new(elem),
		});
	}
	scalar_default_type(sql_type, &name)
}

fn scalar_default_type(
	sql_type: crate::SqlType,
	declared_name: &str,
) -> Option<crate::column_default::DefaultType> {
	use crate::SqlType;
	use crate::column_default::DefaultType;
	if matches!(sql_type, SqlType::Text) {
		Some(DefaultType::Text)
	} else if matches!(sql_type, SqlType::Varchar) {
		Some(DefaultType::Varchar)
	} else if matches!(sql_type, SqlType::Bpchar) {
		Some(DefaultType::Bpchar)
	} else if matches!(sql_type, SqlType::Uuid) {
		Some(DefaultType::Uuid)
	} else if matches!(sql_type, SqlType::Date) {
		Some(DefaultType::Date)
	} else if matches!(sql_type, SqlType::Timestamp) {
		Some(DefaultType::Timestamp)
	} else if matches!(sql_type, SqlType::TimestampTz) {
		Some(DefaultType::TimestampTz)
	} else if matches!(sql_type, SqlType::Time) {
		Some(DefaultType::Time)
	} else if matches!(sql_type, SqlType::Timetz) {
		Some(DefaultType::TimeTz)
	} else if matches!(sql_type, SqlType::Interval) {
		Some(DefaultType::Interval)
	} else if matches!(sql_type, SqlType::Bytea) {
		Some(DefaultType::Bytea)
	} else if matches!(sql_type, SqlType::Json) {
		if declared_name.to_ascii_lowercase().starts_with("jsonb") {
			Some(DefaultType::Jsonb)
		} else {
			Some(DefaultType::Json)
		}
	} else if matches!(sql_type, SqlType::Inet) {
		Some(DefaultType::NamedScalar("inet".to_owned()))
	} else if matches!(sql_type, SqlType::Cidr) {
		Some(DefaultType::NamedScalar("cidr".to_owned()))
	} else if matches!(sql_type, SqlType::MacAddr) {
		Some(DefaultType::NamedScalar("macaddr".to_owned()))
	} else if matches!(sql_type, SqlType::MacAddr8) {
		Some(DefaultType::NamedScalar("macaddr8".to_owned()))
	} else if matches!(
		sql_type,
		SqlType::Bool
			| SqlType::Int2
			| SqlType::Int4
			| SqlType::Int8
			| SqlType::Float4
			| SqlType::Float8
			| SqlType::Numeric
	) {
		Some(DefaultType::Plain)
	} else {
		None
	}
}

fn pg_array_element_cast_name(inner: crate::SqlType, declared_name: &str) -> String {
	use crate::SqlType;
	if matches!(inner, SqlType::Bool) {
		"boolean".to_owned()
	} else if matches!(inner, SqlType::Int2) {
		"smallint".to_owned()
	} else if matches!(inner, SqlType::Int4) {
		"integer".to_owned()
	} else if matches!(inner, SqlType::Int8) {
		"bigint".to_owned()
	} else if matches!(inner, SqlType::Float4) {
		"real".to_owned()
	} else if matches!(inner, SqlType::Float8) {
		"double precision".to_owned()
	} else if matches!(inner, SqlType::Numeric) {
		"numeric".to_owned()
	} else if matches!(inner, SqlType::Text) {
		"text".to_owned()
	} else if matches!(inner, SqlType::Varchar) {
		"character varying".to_owned()
	} else if matches!(inner, SqlType::Bpchar) {
		"bpchar".to_owned()
	} else if matches!(inner, SqlType::Uuid) {
		"uuid".to_owned()
	} else if matches!(inner, SqlType::Date) {
		"date".to_owned()
	} else if matches!(inner, SqlType::Timestamp) {
		"timestamp without time zone".to_owned()
	} else if matches!(inner, SqlType::TimestampTz) {
		"timestamp with time zone".to_owned()
	} else if matches!(inner, SqlType::Time) {
		"time without time zone".to_owned()
	} else if matches!(inner, SqlType::Timetz) {
		"time with time zone".to_owned()
	} else if matches!(inner, SqlType::Interval) {
		"interval".to_owned()
	} else if matches!(inner, SqlType::Bytea) {
		"bytea".to_owned()
	} else if matches!(inner, SqlType::Json) {
		if declared_name.to_ascii_lowercase().starts_with("jsonb") {
			"jsonb".to_owned()
		} else {
			"json".to_owned()
		}
	} else if matches!(inner, SqlType::Inet) {
		"inet".to_owned()
	} else if matches!(inner, SqlType::Cidr) {
		"cidr".to_owned()
	} else if matches!(inner, SqlType::MacAddr) {
		"macaddr".to_owned()
	} else if matches!(inner, SqlType::MacAddr8) {
		"macaddr8".to_owned()
	} else {
		declared_name.trim_end_matches("[]").to_owned()
	}
}

/// The default of `column` as `pg_get_expr` and `information_schema.columns` print it for a
/// PostgreSQL statement: the draw from its sequence (for serial columns, never identity columns),
/// or else the default it declares when that is one that
/// [`ColumnDefault`](crate::column_default::ColumnDefault) prints for the type of the column.
fn column_default_text(
	schema: &str,
	column: &ColumnInfo,
	user_enums: &[crate::catalog::EnumType],
) -> Option<String> {
	if column.generated.as_ref().is_some_and(|g| g.mode.is_identity()) {
		return None;
	}
	if let Some(sequence) = &column.sequence {
		return Some(nextval_default(schema, sequence));
	}
	column.default.as_ref()?.print(&default_type(column, user_enums)?)
}

/// Resolved PostgreSQL sequence parameters for an identity or serial column.
struct ResolvedSequenceParams {
	data_type: &'static str,
	typid: i64,
	precision: i64,
	start: i64,
	increment: i64,
	min_value: i64,
	max_value: i64,
	cache: i64,
	cycle: bool,
}

/// [`resolved_sequence_params`] of the sequence of `col`, with the start, increment and cache an
/// `ALTER SEQUENCE` of it recorded in `column_sequence_meta`.
fn column_sequence_params(
	col: &ColumnInfo,
	column_sequence_meta: &[(String, crate::catalog::SequenceInfo)],
) -> ResolvedSequenceParams {
	let mut params = resolved_sequence_params(col);
	if let Some((_, meta)) =
		column_sequence_meta.iter().find(|(name, _)| col.sequence.as_deref() == Some(name.as_str()))
	{
		params.start = meta.start;
		params.increment = meta.increment;
		params.cache = meta.cache;
	}
	params
}

fn resolved_sequence_params(col: &ColumnInfo) -> ResolvedSequenceParams {
	let sql_type = DeclaredColumnFacts::of(col, SqlDialect::Postgres)
		.map(|facts| crate::SqlType::from_name(&facts.data_type))
		.unwrap_or_else(|| {
			col.data_type.as_deref().map(crate::SqlType::from_name).unwrap_or(crate::SqlType::Int8)
		});
	let (data_type, typid, precision, type_min, type_max) =
		if matches!(sql_type, crate::SqlType::Int2) {
			("smallint", 21, 16, i64::from(i16::MIN), i64::from(i16::MAX))
		} else if matches!(sql_type, crate::SqlType::Int4) {
			("integer", 23, 32, i64::from(i32::MIN), i64::from(i32::MAX))
		} else {
			("bigint", 20, 64, i64::MIN, i64::MAX)
		};
	let meta = col.generated.as_ref().and_then(|g| g.identity.as_ref());
	let increment = meta.and_then(|m| m.increment).unwrap_or(1);
	let (min_value, max_value, start) = if increment >= 0 {
		let min = meta.and_then(|m| m.min_value).unwrap_or(1);
		let max = meta.and_then(|m| m.max_value).unwrap_or(type_max);
		let start = meta.and_then(|m| m.start).unwrap_or(min);
		(min, max, start)
	} else {
		let min = meta.and_then(|m| m.min_value).unwrap_or(type_min);
		let max = meta.and_then(|m| m.max_value).unwrap_or(-1);
		let start = meta.and_then(|m| m.start).unwrap_or(max);
		(min, max, start)
	};
	let cache = meta.and_then(|m| m.cache).unwrap_or(1);
	let cycle = meta.and_then(|m| m.cycle).unwrap_or(false);
	ResolvedSequenceParams {
		data_type,
		typid,
		precision,
		start,
		increment,
		min_value,
		max_value,
		cache,
		cycle,
	}
}

/// Built-in PostgreSQL operator classes `(oid, opcmethod, opcname, opcintype, opcdefault)`.
const PG_OPCLASSES: &[(i64, i64, &str, i64, bool)] = &[
	// btree (403)
	(3124, 403, "int8_ops", 20, true),
	(1978, 403, "int4_ops", 23, true),
	(1979, 403, "int2_ops", 21, true),
	(424, 403, "bool_ops", 16, true),
	(3122, 403, "float8_ops", 701, true),
	(3121, 403, "float4_ops", 700, true),
	(1988, 403, "numeric_ops", 1700, true),
	(3126, 403, "text_ops", 25, true),
	(3125, 403, "text_pattern_ops", 25, false),
	(3127, 403, "varchar_ops", 1043, true),
	(3128, 403, "varchar_pattern_ops", 1043, false),
	(426, 403, "bpchar_ops", 1042, true),
	(3119, 403, "bpchar_pattern_ops", 1042, false),
	(3120, 403, "bytea_ops", 17, true),
	(3123, 403, "date_ops", 1082, true),
	(3129, 403, "timestamp_ops", 1114, true),
	(3130, 403, "timestamptz_ops", 1184, true),
	(3131, 403, "time_ops", 1083, true),
	(3132, 403, "timetz_ops", 1266, true),
	(3133, 403, "interval_ops", 1186, true),
	(2968, 403, "uuid_ops", 2950, true),
	(4033, 403, "jsonb_ops", 3802, true),
	(397, 403, "array_ops", 2277, true),
	(1981, 403, "oid_ops", 26, true),
	(1974, 403, "inet_ops", 869, true),
	// hash (405)
	(1977, 405, "int4_ops", 23, true),
	(1975, 405, "int8_ops", 20, true),
	(1976, 405, "int2_ops", 21, true),
	(431, 405, "text_ops", 25, true),
	(432, 405, "varchar_ops", 1043, true),
	(2969, 405, "uuid_ops", 2950, true),
	(4035, 405, "jsonb_ops", 3802, true),
	// gin (2742)
	(4036, 2742, "jsonb_ops", 3802, true),
	(4037, 2742, "jsonb_path_ops", 3802, false),
	(2745, 2742, "array_ops", 2277, true),
	(3659, 2742, "tsvector_ops", 3614, true),
	// gist (783)
	(2593, 783, "box_ops", 603, true),
	(1029, 783, "point_ops", 600, true),
	(3655, 783, "tsvector_ops", 3614, true),
	(3901, 783, "range_ops", 3831, true),
	(3550, 783, "inet_ops", 869, true),
	// brin (3580)
	(3581, 3580, "int4_minmax_ops", 23, true),
	(3582, 3580, "int8_minmax_ops", 20, true),
	(3583, 3580, "text_minmax_ops", 25, true),
	(3584, 3580, "timestamp_minmax_ops", 1114, true),
	(3585, 3580, "timestamptz_minmax_ops", 1184, true),
	(3586, 3580, "date_minmax_ops", 1082, true),
	(3587, 3580, "uuid_minmax_ops", 2950, true),
	(3588, 3580, "numeric_minmax_ops", 1700, true),
];

const CUSTOM_OPCLASS_OID_BASE: i64 = 50_000;

/// Maps a PostgreSQL index access method name to its `pg_am.oid`.
fn access_method_oid(method: &str) -> i64 {
	match method {
		"hash" => 405,
		"gist" => 783,
		"gin" => 2742,
		"spgist" => 4000,
		"brin" => 3580,
		_ => 403,
	}
}

/// Resolves the `pg_am.oid` for `index`, preferring persisted `Row::IndexMeta` over exclusion
/// metadata and defaulting to `btree` (403).
fn index_relam(tables: &[TableSchema], index: &IndexEntry) -> i64 {
	let meta_method = usize::try_from(index.table_oid - oid_of_table(0))
		.ok()
		.and_then(|pos| tables.get(pos))
		.and_then(|t| t.index_meta.get(&index.name))
		.map(|m| m.method.as_str());
	match meta_method {
		Some(method) => access_method_oid(method),
		None => super::exclusions::index_access_method(tables, index),
	}
}

/// Collects non-built-in operator classes named in `user_tables`'s `index_meta`, sorted and
/// deduplicated as `(am_oid, opclass_name)`.
fn custom_opclasses(tables: &[TableSchema]) -> Vec<(i64, String)> {
	let mut seen = Vec::new();
	for table in tables {
		for meta in table.index_meta.values() {
			let am_oid = access_method_oid(&meta.method);
			for name in &meta.opclasses {
				if name.is_empty() {
					continue;
				}
				let in_builtin = PG_OPCLASSES
					.iter()
					.any(|(_, m, n, _, _)| *m == am_oid && n.eq_ignore_ascii_case(name));
				if !in_builtin {
					let entry = (am_oid, name.to_ascii_lowercase());
					if !seen.contains(&entry) {
						seen.push(entry);
					}
				}
			}
		}
	}
	seen.sort();
	seen.dedup();
	seen
}

/// The operator class of each column of `index`, honouring explicit `IndexMeta.opclasses` first
/// and falling back to the column's default B-tree operator class.
fn index_opclasses(
	tables: &[TableSchema],
	index: &IndexEntry,
	extra_opclasses: &[(i64, String)],
) -> Vec<i64> {
	let table = usize::try_from(index.table_oid - oid_of_table(0))
		.ok()
		.and_then(|position| tables.get(position));
	let meta = table.and_then(|t| t.index_meta.get(&index.name));
	let am_oid = index_relam(tables, index);
	index
		.attnums
		.iter()
		.enumerate()
		.map(|(i, attnum)| {
			if let Some(op_name) = meta.and_then(|m| m.opclasses.get(i)).filter(|s| !s.is_empty()) {
				if let Some((oid, ..)) = PG_OPCLASSES
					.iter()
					.find(|(_, m, n, _, _)| *m == am_oid && n.eq_ignore_ascii_case(op_name))
				{
					return *oid;
				}
				if let Some(pos) = extra_opclasses
					.iter()
					.position(|(m, n)| *m == am_oid && n.eq_ignore_ascii_case(op_name))
				{
					return CUSTOM_OPCLASS_OID_BASE + pos as i64;
				}
				if let Some((oid, ..)) =
					PG_OPCLASSES.iter().find(|(_, _, n, _, _)| n.eq_ignore_ascii_case(op_name))
				{
					return *oid;
				}
			}
			let column =
				table.and_then(|table| table.columns.get(usize::try_from(*attnum - 1).ok()?));
			default_opclass(column.and_then(|column| column.data_type.as_deref())).0
		})
		.collect()
}

/// The columns of the system relations that hold a boolean, which a client reads as one rather
/// than as text.
const BOOLEAN_COLUMNS: &[&str] = &[
	"admin_option",
	"attbyval",
	"atthasdef",
	"atthasmissing",
	"attisdropped",
	"attislocal",
	"attnotnull",
	"collisdeterministic",
	"condeferrable",
	"condeferred",
	"conislocal",
	"connoinherit",
	"convalidated",
	"cycle",
	"datallowconn",
	"datistemplate",
	"from_sql",
	"hasindexes",
	"hasrules",
	"hastriggers",
	"indcheckxmin",
	"indimmediate",
	"indisclustered",
	"indisexclusion",
	"indislive",
	"indisprimary",
	"indisready",
	"indisreplident",
	"indisunique",
	"indisvalid",
	"inherit_option",
	"ispopulated",
	"lanispl",
	"lanpltrusted",
	"extrelocatable",
	"opcdefault",
	"oprcanhash",
	"oprcanmerge",
	"pending_restart",
	"proisstrict",
	"proleakproof",
	"proretset",
	"prosecdef",
	"relforcerowsecurity",
	"relhasindex",
	"relhasrules",
	"relhassubclass",
	"relhastriggers",
	"relispartition",
	"relispartitioned",
	"relispopulated",
	"relisshared",
	"relrowsecurity",
	"rolbypassrls",
	"rolcanlogin",
	"rolcreatedb",
	"rolcreaterole",
	"rolinherit",
	"rolreplication",
	"rolsuper",
	"rowsecurity",
	"seqcycle",
	"set_option",
	"tgdeferrable",
	"tginitdeferred",
	"tgisinternal",
	"typbyval",
	"typisdefined",
	"typispreferred",
	"typnotnull",
	"usebypassrls",
	"usecreatedb",
	"userepl",
	"usesuper",
];

/// The declared type of the system relations' columns that are not text, as PostgreSQL declares
/// them, by column name; a column not listed is text. A client that reads a column as a number or
/// a one-character code relies on the type the wire reports.
fn system_column_type(column: &str) -> Option<&'static str> {
	Some(match column {
		"oid" | "relnamespace" | "reltype" | "reloftype" | "relowner" | "relam" | "relfilenode"
		| "reltablespace" | "reltoastrelid" | "relrewrite" | "attrelid" | "atttypid"
		| "typnamespace" | "typowner" | "typrelid" | "typelem" | "typarray" | "typbasetype"
		| "typcollation" | "connamespace" | "conrelid" | "contypid" | "conindid" | "confrelid"
		| "indexrelid" | "indrelid" | "adrelid" | "nspowner" | "enumtypid" | "objoid"
		| "classoid" | "classid" | "objid" | "refclassid" | "refobjid" | "seqrelid"
		| "seqtypid" | "spcowner" | "datid" | "usesysid" | "roleid" | "member" | "grantor"
		| "castsource" | "casttarget" | "castfunc" | "oprnamespace" | "oprowner" | "oprleft"
		| "oprright" | "oprresult" | "oprcom" | "oprnegate" | "oprcode" | "oprrest" | "oprjoin"
		| "tgrelid" | "tgparentid" | "tgfoid" | "tgconstrrelid" | "tgconstrindid"
		| "tgconstraint" | "opcmethod" | "opcnamespace" | "opcowner" | "opcfamily"
		| "opcintype" | "opckeytype" | "extowner" | "extnamespace" | "lanowner"
		| "lanplcallfoid" | "laninline" | "lanvalidator" | "rngtypid" | "rngsubtype"
		| "pronamespace" | "proowner" | "prolang" | "prorettype" | "datdba" | "dattablespace"
		| "collnamespace" | "collowner" | "attcollation" => "oid",
		"attnum" | "attlen" | "relnatts" | "relchecks" | "typlen" | "adnum" | "indnatts"
		| "indnkeyatts" | "pronargs" | "pronargdefaults" | "attndims" | "objsubid"
		| "refobjsubid" | "tgnargs" | "tgtype" => "int2",
		"atttypmod"
		| "typtypmod"
		| "typndims"
		| "attinhcount"
		| "attstattarget"
		| "encoding"
		| "datconnlimit"
		| "rolconnlimit"
		| "pid"
		| "leader_pid"
		| "client_port"
		| "ordinal_position"
		| "position_in_unique_constraint"
		| "numeric_precision"
		| "numeric_scale"
		| "numeric_precision_radix"
		| "datetime_precision"
		| "character_maximum_length"
		| "character_octet_length" => "int4",
		"seqstart" | "seqincrement" | "seqmax" | "seqmin" | "seqcache" | "generic_plans"
		| "custom_plans" => "int8",
		"relkind" | "relpersistence" | "relreplident" | "typtype" | "typcategory" | "typdelim"
		| "typalign" | "typstorage" | "contype" | "confupdtype" | "confdeltype"
		| "confmatchtype" | "attstorage" | "attidentity" | "attgenerated" | "attalign"
		| "amtype" | "prokind" | "provolatile" | "proparallel" | "deptype" | "castcontext"
		| "castmethod" | "oprkind" | "tgenabled" => "\"char\"",
		"conkey" | "confkey" => "int2[]",
		"reloptions" | "rolconfig" | "useconfig" => "text[]",
		"rolvaliduntil" | "valuntil" => "timestamptz",
		"indkey" | "indoption" => "int2vector",
		"indclass" => "oidvector",
		"data_type" | "is_nullable" | "is_identity" => "varchar",
		_ => return None,
	})
}

/// How the system views name a column that holds the labels of an enum: its `data_type` and its
/// MySQL-style `column_type` (`enum('a','b')`, `set('a','b')`), with `udt` set to the name of a
/// named enum's type. Both are `None` for a column that holds none.
fn enum_column_names(
	held: Option<&crate::catalog::EnumColumn>,
	user_enums: &[crate::catalog::EnumType],
	udt: &mut String,
) -> (Option<&'static str>, Option<String>) {
	use crate::catalog::EnumShape;
	let Some(held) = held else {
		return (None, None);
	};
	let labels: Vec<String> = match &held.reference {
		crate::catalog::EnumRef::Named(name) => {
			match user_enums.iter().find(|ty| ty.name == *name) {
				Some(ty) => {
					let pg_name = crate::type_name::pg_type_name(&ty.name);
					let (_, local) = object_schema_and_name(&pg_name);
					*udt = match held.shape {
						EnumShape::Scalar | EnumShape::Set => local.to_owned(),
						EnumShape::Array => format!("_{local}"),
					};
					ty.labels.iter().map(|l| l.label.clone()).collect()
				}
				None => Vec::new(),
			}
		}
		crate::catalog::EnumRef::Inline(labels) => labels.clone(),
	};
	let list = labels
		.iter()
		.map(|label| format!("'{}'", label.replace('\'', "''")))
		.collect::<Vec<_>>()
		.join(",");
	let named = matches!(held.reference, crate::catalog::EnumRef::Named(_));
	match (held.shape, named) {
		(EnumShape::Scalar, true) => (Some("USER-DEFINED"), Some(format!("enum({list})"))),
		(EnumShape::Scalar, false) => (Some("enum"), Some(format!("enum({list})"))),
		(EnumShape::Set, _) => (Some("set"), Some(format!("set({list})"))),
		(EnumShape::Array, _) => (Some("ARRAY"), Some(format!("enum({list})[]"))),
	}
}

/// What `information_schema.columns` lists for a column declared with a SQL type, in the
/// dialect of the statement that reads it.
struct DeclaredColumnFacts {
	data_type: String,
	column_type: String,
	/// `udt_name`, which only PostgreSQL names.
	udt_name: Option<String>,
	character_maximum_length: Option<i64>,
	character_octet_length: Option<i64>,
	numeric_precision: Option<i64>,
	numeric_precision_radix: Option<i64>,
	numeric_scale: Option<i64>,
	datetime_precision: Option<i64>,
}

impl DeclaredColumnFacts {
	/// The facts of `column` for a statement of `dialect`, or `None` when the column has no
	/// declared SQL type that dialect reports, or holds an enum or a composite, which the views
	/// name by their own types.
	fn of(column: &ColumnInfo, dialect: SqlDialect) -> Option<Self> {
		if column.enum_held.is_some() || column.composite.is_some() || column.domain.is_some() {
			return None;
		}
		let declared = column.declared.as_ref()?;
		match dialect {
			SqlDialect::Postgres => {
				let reported = pg_reported_type(declared)?;
				Some(Self {
					data_type: reported.data_type,
					column_type: reported.format,
					udt_name: Some(reported.udt_name),
					character_maximum_length: reported.character_maximum_length,
					character_octet_length: reported.character_octet_length,
					numeric_precision: reported.numeric_precision,
					numeric_precision_radix: reported.numeric_precision_radix,
					numeric_scale: reported.numeric_scale,
					datetime_precision: reported.datetime_precision,
				})
			}
			SqlDialect::MySql => {
				let reported = mysql_reported_type(declared)?;
				Some(Self {
					data_type: reported.data_type,
					column_type: reported.column_type,
					udt_name: None,
					character_maximum_length: reported.character_maximum_length,
					character_octet_length: reported.character_octet_length,
					numeric_precision: reported.numeric_precision,
					numeric_precision_radix: None,
					numeric_scale: reported.numeric_scale,
					datetime_precision: reported.datetime_precision,
				})
			}
		}
	}
}

/// The base type of a domain as PostgreSQL reports it: `pg_type.typbasetype` and the
/// `information_schema.domains` columns that describe it.
struct DomainBase {
	/// The `pg_type` OID of the base type: the array type's for an array base.
	oid: i64,
	/// `information_schema.domains.data_type`: the type's name, `ARRAY`, or `USER-DEFINED` for a
	/// user-defined base.
	data_type: String,
	/// `information_schema.domains.udt_name`: the `pg_type.typname` of the base.
	udt_name: String,
	/// The full report of a base that is a built-in type, which carries its length, precision
	/// and scale.
	reported: Option<crate::reported_type::PgReportedType>,
}

impl DomainBase {
	/// The base type of `domain`. A base naming a user-defined enum, domain or composite type is
	/// that type. A built-in base is reported as a column declared with the same type is. A base
	/// the declared text does not name is reported by the kind its values have, and as `text` when
	/// that names none.
	fn of(
		domain: &DomainType,
		user_enums: &[crate::catalog::EnumType],
		domains: &[DomainType],
		composites: &[CompositeType],
	) -> Self {
		if let surrealdb_expr::expr::Kind::Named(name) = &domain.base
			&& let Some(oid) = named_enum_oid(Some(name.as_str()), user_enums)
				.or_else(|| domain_attribute_oid(Some(name.as_str()), domains))
				.or_else(|| composite_attribute_oid(Some(name.as_str()), composites))
		{
			return Self {
				oid,
				data_type: "USER-DEFINED".to_owned(),
				udt_name: crate::type_name::pg_type_name(name).into_owned(),
				reported: None,
			};
		}
		if let Ok(declared) = crate::declared_type::DeclaredSqlType::parse(
			crate::SqlTypeDialect::PostgreSql,
			&domain.base_type,
		) && let Some(reported) = pg_reported_type(&declared)
		{
			return Self {
				oid: i64::from(reported.oid),
				data_type: reported.data_type.clone(),
				udt_name: reported.udt_name.clone(),
				reported: Some(reported),
			};
		}
		let name = kind_type_name(&domain.base).unwrap_or_else(|| "text".to_owned());
		Self {
			oid: attribute_type_oid(&name),
			udt_name: crate::SqlType::from_name(&name)
				.udt_name()
				.unwrap_or_else(|| "text".to_owned()),
			data_type: name,
			reported: None,
		}
	}
}

/// The type a composite attribute of `kind` names, alone or with `none` and `null`: an attribute
/// is stored as a nullable kind.
fn attribute_named_type(kind: &surrealdb_expr::expr::Kind) -> Option<&str> {
	use surrealdb_expr::expr::Kind;
	if let Kind::Named(name) = kind {
		return Some(name.as_str());
	}
	let Kind::Either(kinds) = kind else {
		return None;
	};
	let mut rest = kinds.iter().filter(|kind| !matches!(kind, Kind::None | Kind::Null));
	if let (Some(Kind::Named(name)), None) = (rest.next(), rest.next()) {
		Some(name.as_str())
	} else {
		None
	}
}

/// The `pg_attribute.attlen` of a type with OID `oid`: its fixed width, or -1 when it is variable.
fn attribute_len(oid: i64) -> i64 {
	match oid {
		16 => 1,
		21 => 2,
		23 | 700 => 4,
		20 | 701 => 8,
		2950 => 16,
		_ => -1,
	}
}

/// The `pg_type.typcategory` of a base type with OID `oid`, as PostgreSQL categorises it.
fn type_category(oid: i64) -> char {
	match oid {
		16 => 'B',
		18 | 19 | 25 | 1042 | 1043 => 'S',
		20 | 21 | 23 | 26 | 700 | 701 | 1700 => 'N',
		1082 | 1083 | 1114 | 1184 | 1266 => 'D',
		1186 => 'T',
		_ => 'U',
	}
}

/// The `atttypid` of a column declared with the user-defined domain `name`: the OID of the domain.
fn domain_attribute_oid(name: Option<&str>, domains: &[DomainType]) -> Option<i64> {
	let name = name?;
	let domain = domains.iter().find(|domain| domain.name == name)?;
	Some(i64::from(domain_type_oid(domain.id)))
}

/// The `atttypid` of a column declared with the user-defined composite type `name`: the OID of the
/// composite type.
fn composite_attribute_oid(name: Option<&str>, composites: &[CompositeType]) -> Option<i64> {
	let name = name?;
	let composite = composites.iter().find(|composite| composite.name == name)?;
	Some(i64::from(composite_type_oid(composite.id)))
}

/// The `atttypid` of a composite attribute of the user-defined enum `name`: the OID of its type.
fn named_enum_oid(name: Option<&str>, user_enums: &[crate::catalog::EnumType]) -> Option<i64> {
	let name = name?;
	let ty = user_enums.iter().find(|ty| ty.name == name)?;
	Some(i64::from(crate::descriptor::enum_type_oid(ty.id)))
}

/// The `atttypid` of a column that holds the labels of a named enum: the OID of its type, or of the
/// array of it.
fn enum_attribute_oid(
	held: Option<&crate::catalog::EnumColumn>,
	user_enums: &[crate::catalog::EnumType],
) -> Option<i64> {
	use crate::catalog::EnumShape;
	let held = held?;
	let crate::catalog::EnumRef::Named(name) = &held.reference else {
		return None;
	};
	let ty = user_enums.iter().find(|ty| ty.name == *name)?;
	Some(i64::from(match held.shape {
		EnumShape::Scalar | EnumShape::Set => crate::descriptor::enum_type_oid(ty.id),
		EnumShape::Array => crate::descriptor::enum_array_type_oid(ty.id),
	}))
}

/// Helper to build a `TableSchema` with column names and ordinal indices.
fn make_schema(schema_name: Option<&str>, table_name: &str, cols: &[&'static str]) -> TableSchema {
	let mut s = TableSchema::new(
		table_name,
		cols.iter()
			.enumerate()
			.map(|(i, &c)| {
				let column = ColumnInfo::new(c, i);
				if BOOLEAN_COLUMNS.contains(&c) {
					column.with_type("boolean")
				} else if let Some(ty) = system_column_type(c) {
					column.with_type(ty)
				} else {
					column
				}
			})
			.collect(),
	);
	if let Some(sn) = schema_name {
		s = s.with_schema(sn);
	}
	s
}

/// Look up schema definition for system catalog or information_schema tables.
pub fn get_system_table_schema(schema: Option<&str>, name: &str) -> Option<TableSchema> {
	if schema == Some(super::mysql_info::SCHEMA) {
		return super::mysql_info::schema(name);
	}
	if schema == Some(super::mysql_info::PERF_SCHEMA) {
		return super::mysql_info::perf_schema(name);
	}
	let (norm_schema, norm_name) = normalize_table_name(schema, name);
	match (norm_schema, norm_name) {
		(Some("pg_catalog") | None, "pg_type") => Some(make_schema(
			Some("pg_catalog"),
			"pg_type",
			&[
				"oid",
				"typname",
				"typnamespace",
				"typowner",
				"typlen",
				"typbyval",
				"typtype",
				"typcategory",
				"typispreferred",
				"typisdefined",
				"typdelim",
				"typrelid",
				"typelem",
				"typarray",
				"typinput",
				"typoutput",
				"typreceive",
				"typsend",
				"typalign",
				"typstorage",
				"typnotnull",
				"typbasetype",
				"typtypmod",
				"typndims",
				"typcollation",
				"typdefaultbin",
				"typdefault",
				"typacl",
			],
		)),
		(Some("pg_catalog") | None, "pg_class") => Some(make_schema(
			Some("pg_catalog"),
			"pg_class",
			&[
				"oid",
				"relname",
				"relnamespace",
				"reltype",
				"reloftype",
				"relowner",
				"relam",
				"relfilenode",
				"reltablespace",
				"relpages",
				"reltuples",
				"relallvisible",
				"reltoastrelid",
				"relhasindex",
				"relisshared",
				"relpersistence",
				"relkind",
				"relnatts",
				"relchecks",
				"relhasrules",
				"relhastriggers",
				"relhassubclass",
				"relrowsecurity",
				"relforcerowsecurity",
				"relispopulated",
				"relreplident",
				"relispartitioned",
				"relispartition",
				"relrewrite",
				"relfrozenxid",
				"relminmxid",
				"relacl",
				"reloptions",
				"relpartbound",
			],
		)),
		(Some("pg_catalog") | None, "pg_namespace") => Some(make_schema(
			Some("pg_catalog"),
			"pg_namespace",
			&["oid", "nspname", "nspowner", "nspacl"],
		)),
		(Some("pg_catalog") | None, "pg_attribute") => Some(make_schema(
			Some("pg_catalog"),
			"pg_attribute",
			&[
				"attrelid",
				"attname",
				"atttypid",
				"attstattarget",
				"attlen",
				"attnum",
				"attndims",
				"attcacheoff",
				"atttypmod",
				"attbyval",
				"attstorage",
				"attalign",
				"attnotnull",
				"atthasdef",
				"atthasmissing",
				"attidentity",
				"attgenerated",
				"attisdropped",
				"attislocal",
				"attinhcount",
				"attcollation",
				"attacl",
				"attoptions",
				"attfdwoptions",
				"attmissingval",
			],
		)),
		(Some("pg_catalog") | None, "pg_am") => Some(make_schema(
			Some("pg_catalog"),
			"pg_am",
			&["oid", "amname", "amhandler", "amtype"],
		)),
		(Some("pg_catalog") | None, "pg_database") => Some(make_schema(
			Some("pg_catalog"),
			"pg_database",
			&[
				"oid",
				"datname",
				"datdba",
				"encoding",
				"datcollate",
				"datctype",
				"datistemplate",
				"datallowconn",
				"datconnlimit",
				"datlastsysoid",
				"datfrozenxid",
				"datminmxid",
				"dattablespace",
				"datacl",
			],
		)),
		(Some("pg_catalog") | None, "pg_proc") => Some(make_schema(
			Some("pg_catalog"),
			"pg_proc",
			&[
				"oid",
				"proname",
				"pronamespace",
				"proowner",
				"prolang",
				"procost",
				"prorows",
				"provariadic",
				"prosupport",
				"prokind",
				"prosecdef",
				"proleakproof",
				"proisstrict",
				"proretset",
				"provolatile",
				"proparallel",
				"pronargs",
				"pronargdefaults",
				"prorettype",
				"proargtypes",
				"proallargtypes",
				"proargmodes",
				"proargnames",
				"proargdefaults",
				"protrftypes",
				"prosrc",
				"probin",
				"prosqlbody",
				"proconfig",
				"proacl",
			],
		)),
		(Some("pg_catalog") | None, "pg_index") => Some(make_schema(
			Some("pg_catalog"),
			"pg_index",
			&[
				"indexrelid",
				"indrelid",
				"indnatts",
				"indnkeyatts",
				"indisunique",
				"indisprimary",
				"indisexclusion",
				"indimmediate",
				"indisclustered",
				"indisvalid",
				"indcheckxmin",
				"indisready",
				"indislive",
				"indisreplident",
				"indkey",
				"indcollation",
				"indclass",
				"indoption",
				"indexprs",
				"indpred",
			],
		)),
		(Some("pg_catalog") | None, "pg_settings") => Some(make_schema(
			Some("pg_catalog"),
			"pg_settings",
			&[
				"name",
				"setting",
				"unit",
				"category",
				"short_desc",
				"extra_desc",
				"context",
				"vartype",
				"source",
				"min_val",
				"max_val",
				"enumvals",
				"boot_val",
				"reset_val",
				"sourcefile",
				"sourceline",
				"pending_restart",
			],
		)),
		(Some("pg_catalog") | None, "pg_roles") => Some(make_schema(
			Some("pg_catalog"),
			"pg_roles",
			&[
				"oid",
				"rolname",
				"rolsuper",
				"rolinherit",
				"rolcreaterole",
				"rolcreatedb",
				"rolcanlogin",
				"rolreplication",
				"rolconnlimit",
				"rolpassword",
				"rolvaliduntil",
				"rolbypassrls",
				"rolconfig",
			],
		)),
		(Some("pg_catalog") | None, "pg_user") => Some(make_schema(
			Some("pg_catalog"),
			"pg_user",
			&[
				"usename",
				"usesysid",
				"usecreatedb",
				"usesuper",
				"userepl",
				"usebypassrls",
				"passwd",
				"valuntil",
				"useconfig",
			],
		)),
		(Some("pg_catalog") | None, "pg_range") => Some(make_schema(
			Some("pg_catalog"),
			"pg_range",
			&[
				"rngtypid",
				"rngsubtype",
				"rngmultitypid",
				"rngcollation",
				"rngsubopc",
				"rngcanonical",
				"rngsubdiff",
			],
		)),
		(Some("pg_catalog") | None, "pg_sequences") => Some(make_schema(
			Some("pg_catalog"),
			"pg_sequences",
			&[
				"schemaname",
				"sequencename",
				"sequenceowner",
				"data_type",
				"start_value",
				"min_value",
				"max_value",
				"increment_by",
				"cycle",
				"cache_size",
				"last_value",
			],
		)),
		(Some("pg_catalog") | None, "pg_attrdef") => Some(make_schema(
			Some("pg_catalog"),
			"pg_attrdef",
			&["oid", "adrelid", "adnum", "adbin"],
		)),
		(Some("pg_catalog") | None, "pg_opclass") => Some(make_schema(
			Some("pg_catalog"),
			"pg_opclass",
			&[
				"oid",
				"opcmethod",
				"opcname",
				"opcnamespace",
				"opcowner",
				"opcfamily",
				"opcintype",
				"opcdefault",
				"opckeytype",
			],
		)),
		(Some("pg_catalog") | None, "pg_policies") => Some(make_schema(
			Some("pg_catalog"),
			"pg_policies",
			&[
				"schemaname",
				"tablename",
				"policyname",
				"permissive",
				"roles",
				"cmd",
				"qual",
				"with_check",
			],
		)),
		(Some("pg_catalog") | None, "pg_statistic_ext") => Some(make_schema(
			Some("pg_catalog"),
			"pg_statistic_ext",
			&[
				"oid",
				"stxrelid",
				"stxname",
				"stxnamespace",
				"stxowner",
				"stxstattarget",
				"stxkeys",
				"stxkind",
				"stxexprs",
			],
		)),
		(Some("pg_catalog") | None, "pg_inherits") => Some(make_schema(
			Some("pg_catalog"),
			"pg_inherits",
			&["inhrelid", "inhparent", "inhseqno", "inhdetachpending"],
		)),
		(Some("pg_catalog") | None, "pg_publication") => Some(make_schema(
			Some("pg_catalog"),
			"pg_publication",
			&[
				"oid",
				"pubname",
				"pubowner",
				"puballtables",
				"pubinsert",
				"pubupdate",
				"pubdelete",
				"pubtruncate",
				"pubviaroot",
			],
		)),
		(Some("pg_catalog") | None, "pg_publication_rel") => Some(make_schema(
			Some("pg_catalog"),
			"pg_publication_rel",
			&["oid", "prpubid", "prrelid", "prqual", "prattrs"],
		)),
		(Some("pg_catalog") | None, "pg_publication_namespace") => Some(make_schema(
			Some("pg_catalog"),
			"pg_publication_namespace",
			&["oid", "pnpubid", "pnnspid"],
		)),
		(Some("pg_catalog") | None, "pg_policy") => Some(make_schema(
			Some("pg_catalog"),
			"pg_policy",
			&[
				"oid",
				"polname",
				"polrelid",
				"polcmd",
				"polpermissive",
				"polroles",
				"polqual",
				"polwithcheck",
			],
		)),
		(Some("pg_catalog") | None, "pg_stat_user_indexes") => Some(make_schema(
			Some("pg_catalog"),
			"pg_stat_user_indexes",
			&[
				"relid",
				"indexrelid",
				"schemaname",
				"relname",
				"indexrelname",
				"idx_scan",
				"last_idx_scan",
				"idx_tup_read",
				"idx_tup_fetch",
			],
		)),
		(Some("information_schema"), "table_constraints") => Some(make_schema(
			Some("information_schema"),
			"table_constraints",
			&[
				"constraint_catalog",
				"constraint_schema",
				"constraint_name",
				"table_catalog",
				"table_schema",
				"table_name",
				"constraint_type",
				"is_deferrable",
				"initially_deferred",
				"enforced",
				"nulls_distinct",
			],
		)),
		(Some("information_schema"), "constraint_column_usage") => Some(make_schema(
			Some("information_schema"),
			"constraint_column_usage",
			&[
				"table_catalog",
				"table_schema",
				"table_name",
				"column_name",
				"constraint_catalog",
				"constraint_schema",
				"constraint_name",
			],
		)),
		(Some("information_schema"), "key_column_usage") => Some(make_schema(
			Some("information_schema"),
			"key_column_usage",
			&[
				"constraint_catalog",
				"constraint_schema",
				"constraint_name",
				"table_catalog",
				"table_schema",
				"table_name",
				"column_name",
				"ordinal_position",
				"position_in_unique_constraint",
			],
		)),
		(Some("information_schema"), "referential_constraints") => Some(make_schema(
			Some("information_schema"),
			"referential_constraints",
			&[
				"constraint_catalog",
				"constraint_schema",
				"constraint_name",
				"unique_constraint_catalog",
				"unique_constraint_schema",
				"unique_constraint_name",
				"match_option",
				"update_rule",
				"delete_rule",
			],
		)),
		(Some("information_schema"), "check_constraints") => Some(make_schema(
			Some("information_schema"),
			"check_constraints",
			&["constraint_catalog", "constraint_schema", "constraint_name", "check_clause"],
		)),
		(Some("pg_catalog") | None, "pg_depend") => Some(make_schema(
			Some("pg_catalog"),
			"pg_depend",
			&["classid", "objid", "objsubid", "refclassid", "refobjid", "refobjsubid", "deptype"],
		)),
		(Some("pg_catalog") | None, "pg_sequence") => Some(make_schema(
			Some("pg_catalog"),
			"pg_sequence",
			&[
				"seqrelid",
				"seqtypid",
				"seqstart",
				"seqincrement",
				"seqmax",
				"seqmin",
				"seqcache",
				"seqcycle",
			],
		)),
		(Some("pg_catalog") | None, "pg_tablespace") => Some(make_schema(
			Some("pg_catalog"),
			"pg_tablespace",
			&["oid", "spcname", "spcowner", "spcacl", "spcoptions"],
		)),
		(Some("pg_catalog") | None, "pg_stat_activity") => Some(make_schema(
			Some("pg_catalog"),
			"pg_stat_activity",
			&[
				"datid",
				"datname",
				"pid",
				"leader_pid",
				"usesysid",
				"usename",
				"application_name",
				"client_addr",
				"client_hostname",
				"client_port",
				"backend_start",
				"xact_start",
				"query_start",
				"state_change",
				"wait_event_type",
				"wait_event",
				"state",
				"backend_xid",
				"backend_xmin",
				"query_id",
				"query",
				"backend_type",
			],
		)),
		(Some("pg_catalog") | None, "pg_prepared_statements") => Some(make_schema(
			Some("pg_catalog"),
			"pg_prepared_statements",
			&[
				"name",
				"statement",
				"prepare_time",
				"parameter_types",
				"result_types",
				"from_sql",
				"generic_plans",
				"custom_plans",
			],
		)),
		(Some("pg_catalog") | None, "pg_trigger") => Some(make_schema(
			Some("pg_catalog"),
			"pg_trigger",
			&[
				"oid",
				"tgrelid",
				"tgparentid",
				"tgname",
				"tgfoid",
				"tgtype",
				"tgenabled",
				"tgisinternal",
				"tgconstrrelid",
				"tgconstrindid",
				"tgconstraint",
				"tgdeferrable",
				"tginitdeferred",
				"tgnargs",
				"tgattr",
				"tgargs",
				"tgqual",
				"tgoldtable",
				"tgnewtable",
			],
		)),
		(Some("pg_catalog") | None, "pg_auth_members") => Some(make_schema(
			Some("pg_catalog"),
			"pg_auth_members",
			&["oid", "roleid", "member", "grantor", "admin_option", "inherit_option", "set_option"],
		)),
		(Some("pg_catalog") | None, "pg_cast") => Some(make_schema(
			Some("pg_catalog"),
			"pg_cast",
			&["oid", "castsource", "casttarget", "castfunc", "castcontext", "castmethod"],
		)),
		(Some("pg_catalog") | None, "pg_operator") => Some(make_schema(
			Some("pg_catalog"),
			"pg_operator",
			&[
				"oid",
				"oprname",
				"oprnamespace",
				"oprowner",
				"oprkind",
				"oprcanmerge",
				"oprcanhash",
				"oprleft",
				"oprright",
				"oprresult",
				"oprcom",
				"oprnegate",
				"oprcode",
				"oprrest",
				"oprjoin",
			],
		)),
		(Some("pg_catalog") | None, "pg_language") => Some(make_schema(
			Some("pg_catalog"),
			"pg_language",
			&[
				"oid",
				"lanname",
				"lanowner",
				"lanispl",
				"lanpltrusted",
				"lanplcallfoid",
				"laninline",
				"lanvalidator",
				"lanacl",
			],
		)),
		(Some("pg_catalog") | None, "pg_extension") => Some(make_schema(
			Some("pg_catalog"),
			"pg_extension",
			&[
				"oid",
				"extname",
				"extowner",
				"extnamespace",
				"extrelocatable",
				"extversion",
				"extconfig",
				"extcondition",
			],
		)),
		(Some("pg_catalog") | None, "pg_views") => Some(make_schema(
			Some("pg_catalog"),
			"pg_views",
			&["schemaname", "viewname", "viewowner", "definition"],
		)),
		(Some("pg_catalog") | None, "pg_tables") => {
			Some(make_schema(Some("pg_catalog"), "pg_tables", table_listing::TABLES_COLUMNS))
		}
		(Some("pg_catalog") | None, "pg_indexes") => {
			Some(make_schema(Some("pg_catalog"), "pg_indexes", table_listing::INDEXES_COLUMNS))
		}
		(Some("pg_catalog") | None, "pg_matviews") => Some(make_schema(
			Some("pg_catalog"),
			"pg_matviews",
			&[
				"schemaname",
				"matviewname",
				"matviewowner",
				"tablespace",
				"hasindexes",
				"ispopulated",
				"definition",
			],
		)),
		(Some("pg_catalog") | None, "pg_enum") => Some(make_schema(
			Some("pg_catalog"),
			"pg_enum",
			&["oid", "enumtypid", "enumsortorder", "enumlabel"],
		)),
		(Some("pg_catalog") | None, "pg_description") => Some(make_schema(
			Some("pg_catalog"),
			"pg_description",
			&["objoid", "classoid", "objsubid", "description"],
		)),
		(Some("pg_catalog") | None, "pg_constraint") => Some(make_schema(
			Some("pg_catalog"),
			"pg_constraint",
			&[
				"oid",
				"conname",
				"connamespace",
				"contype",
				"condeferrable",
				"condeferred",
				"convalidated",
				"conrelid",
				"contypid",
				"conindid",
				"conparentid",
				"confrelid",
				"confupdtype",
				"confdeltype",
				"confmatchtype",
				"conislocal",
				"coninhcount",
				"connoinherit",
				"conkey",
				"confkey",
				"conpfeqop",
				"conppeqop",
				"conffeqop",
				"conexclop",
				"conbin",
			],
		)),
		(Some("pg_catalog") | None, "pg_foreign_data_wrapper") => Some(make_schema(
			Some("pg_catalog"),
			"pg_foreign_data_wrapper",
			&["oid", "fdwname", "fdwowner", "fdwhandler", "fdwvalidator", "fdwacl", "fdwoptions"],
		)),
		(Some("pg_catalog") | None, "pg_foreign_server") => Some(make_schema(
			Some("pg_catalog"),
			"pg_foreign_server",
			&[
				"oid",
				"srvname",
				"srvowner",
				"srvfdw",
				"srvtype",
				"srvversion",
				"srvacl",
				"srvoptions",
			],
		)),
		(Some("pg_catalog") | None, "pg_collation") => Some(make_schema(
			Some("pg_catalog"),
			"pg_collation",
			&[
				"oid",
				"collname",
				"collnamespace",
				"collowner",
				"collprovider",
				"collisdeterministic",
				"collencoding",
				"collcollate",
				"collctype",
				"colliculocale",
				"collversion",
			],
		)),
		(Some("information_schema"), "tables") => Some(make_schema(
			Some("information_schema"),
			"tables",
			&[
				"table_catalog",
				"table_schema",
				"table_name",
				"table_type",
				"self_referencing_column_name",
				"reference_generation",
				"user_defined_type_catalog",
				"user_defined_type_schema",
				"user_defined_type_name",
				"is_insertable_into",
				"is_typed",
				"commit_action",
			],
		)),
		(Some("information_schema"), "domains") => Some(make_schema(
			Some("information_schema"),
			"domains",
			&[
				"domain_catalog",
				"domain_schema",
				"domain_name",
				"data_type",
				"character_maximum_length",
				"character_octet_length",
				"character_set_catalog",
				"character_set_schema",
				"character_set_name",
				"collation_catalog",
				"collation_schema",
				"collation_name",
				"numeric_precision",
				"numeric_precision_radix",
				"numeric_scale",
				"datetime_precision",
				"interval_type",
				"interval_precision",
				"domain_default",
				"udt_catalog",
				"udt_schema",
				"udt_name",
				"scope_catalog",
				"scope_schema",
				"scope_name",
				"maximum_cardinality",
				"dtd_identifier",
			],
		)),
		(Some("information_schema"), "columns") => Some(make_schema(
			Some("information_schema"),
			"columns",
			&[
				"table_catalog",
				"table_schema",
				"table_name",
				"column_name",
				"ordinal_position",
				"column_default",
				"is_nullable",
				"data_type",
				"character_maximum_length",
				"character_octet_length",
				"numeric_precision",
				"numeric_precision_radix",
				"numeric_scale",
				"datetime_precision",
				"interval_type",
				"interval_precision",
				"character_set_catalog",
				"character_set_schema",
				"character_set_name",
				"collation_catalog",
				"collation_schema",
				"collation_name",
				"domain_catalog",
				"domain_schema",
				"domain_name",
				"udt_catalog",
				"udt_schema",
				"udt_name",
				"scope_catalog",
				"scope_schema",
				"scope_name",
				"maximum_cardinality",
				"dtd_identifier",
				"is_self_referencing",
				"is_identity",
				"identity_generation",
				"identity_start",
				"identity_increment",
				"identity_maximum",
				"identity_minimum",
				"identity_cycle",
				"is_generated",
				"generation_expression",
				"is_updatable",
				"column_type",
			],
		)),
		(Some("information_schema"), "column_statistics") => Some(make_schema(
			Some("information_schema"),
			"column_statistics",
			&["schema_name", "table_name", "column_name", "histogram"],
		)),
		(Some("information_schema"), "schemata") => Some(make_schema(
			Some("information_schema"),
			"schemata",
			&[
				"catalog_name",
				"schema_name",
				"schema_owner",
				"default_character_set_catalog",
				"default_character_set_schema",
				"default_character_set_name",
				"sql_path",
			],
		)),
		(Some("information_schema"), "sequences") => Some(make_schema(
			Some("information_schema"),
			"sequences",
			&[
				"sequence_catalog",
				"sequence_schema",
				"sequence_name",
				"data_type",
				"numeric_precision",
				"numeric_precision_radix",
				"numeric_scale",
				"start_value",
				"minimum_value",
				"maximum_value",
				"increment",
				"cycle_option",
			],
		)),
		(Some("information_schema"), "views") => Some(make_schema(
			Some("information_schema"),
			"views",
			&[
				"table_catalog",
				"table_schema",
				"table_name",
				"view_definition",
				"check_option",
				"is_updatable",
				"is_insertable_into",
				"is_trigger_updatable",
				"is_trigger_deletable",
				"is_trigger_insertable_into",
			],
		)),
		_ => None,
	}
}

/// The sequences the columns of `user_tables` draw from, each once with its owning column and the
/// schema of the first table that draws from it, in the order they first appear.
fn drawn_sequence_columns(user_tables: &[TableSchema]) -> Vec<(&str, &str, &ColumnInfo)> {
	let mut seen = std::collections::HashSet::new();
	let mut sequences = Vec::new();
	for table in user_tables {
		let table_schema = table.schema.as_deref().unwrap_or("public");
		for column in &table.columns {
			let Some(raw_seq) = column.sequence.as_deref() else {
				continue;
			};
			let (schema, sequence) = match raw_seq.split_once('.') {
				Some((s, n)) if !s.is_empty() && !n.is_empty() => (s, n),
				_ => (table_schema, raw_seq),
			};
			if seen.insert((schema, sequence)) {
				sequences.push((schema, sequence, column));
			}
		}
	}
	sequences
}

/// The sequences the columns of `user_tables` draw from, each once and with the schema of the
/// first table that draws from it, in the order they first appear: a sequence that several columns
/// draw from is one sequence.
pub(crate) fn drawn_sequences(user_tables: &[TableSchema]) -> Vec<(&str, &str)> {
	drawn_sequence_columns(user_tables)
		.into_iter()
		.map(|(schema, sequence, _)| (schema, sequence))
		.collect()
}

/// Built-in `pg_catalog` and `information_schema` relations and their `pg_class.oid`, shared
/// between `pg_class` and `to_regclass`.
pub(crate) const BUILTIN_RELATION_OIDS: &[(&str, &str, i64)] = &[
	("pg_catalog", "pg_type", 1247),
	("pg_catalog", "pg_class", 1259),
	("pg_catalog", "pg_namespace", 2615),
	("pg_catalog", "pg_attribute", 1249),
	("pg_catalog", "pg_am", 2601),
	("pg_catalog", "pg_database", 1262),
	("pg_catalog", "pg_proc", 1255),
	("pg_catalog", "pg_index", 2610),
	("pg_catalog", "pg_settings", 2616),
	("pg_catalog", "pg_roles", 2842),
	("pg_catalog", "pg_user", 2843),
	("pg_catalog", "pg_range", 3541),
	("pg_catalog", "pg_enum", 3501),
	("pg_catalog", "pg_description", 2609),
	("pg_catalog", "pg_constraint", 2606),
	("pg_catalog", "pg_foreign_data_wrapper", 2328),
	("pg_catalog", "pg_foreign_server", 1417),
	("pg_catalog", "pg_collation", 3456),
	("pg_catalog", "pg_depend", 2608),
	("pg_catalog", "pg_sequence", 2224),
	("pg_catalog", "pg_tablespace", 1213),
	("pg_catalog", "pg_trigger", 2620),
	("pg_catalog", "pg_auth_members", 1261),
	("pg_catalog", "pg_cast", 2605),
	("pg_catalog", "pg_operator", 2617),
	("pg_catalog", "pg_sequences", 11101),
	("pg_catalog", "pg_attrdef", 11102),
	("pg_catalog", "pg_opclass", 11103),
	("pg_catalog", "pg_policies", 11104),
	("pg_catalog", "pg_stat_user_indexes", 11105),
	("pg_catalog", "pg_views", 11106),
	("pg_catalog", "pg_extension", 11107),
	("pg_catalog", "pg_language", 11108),
	("pg_catalog", "pg_matviews", 11109),
	("pg_catalog", "pg_tables", 11110),
	("pg_catalog", "pg_indexes", 11111),
	("pg_catalog", "pg_stat_activity", 11112),
	("pg_catalog", "pg_prepared_statements", 11113),
	("information_schema", "tables", 11001),
	("information_schema", "columns", 11002),
	("information_schema", "schemata", 11003),
	("information_schema", "views", 11004),
	("information_schema", "sequences", 11005),
	("information_schema", "table_constraints", 11006),
	("information_schema", "constraint_column_usage", 11007),
	("information_schema", "key_column_usage", 11008),
	("information_schema", "referential_constraints", 11009),
	("information_schema", "check_constraints", 11010),
];

/// Returns `(schema, relname, oid)` for every built-in relation listed in `pg_class`.
pub(crate) fn builtin_relation_oids() -> &'static [(&'static str, &'static str, i64)] {
	BUILTIN_RELATION_OIDS
}

/// Whether the rows of this system relation list the user's tables, which
/// [`get_system_table_rows`] takes as its `user_tables`: `information_schema.tables` and
/// `columns`, `sequences`, `pg_class`, `pg_type`, `pg_attribute`, `pg_index`, `pg_constraint`,
/// `pg_sequences`, `pg_sequence`, `pg_depend`, `pg_attrdef`, `pg_stat_user_indexes`,
/// `pg_matviews`, `pg_tables`, `pg_indexes`, `information_schema.table_constraints`,
/// `information_schema.constraint_column_usage`, `information_schema.key_column_usage`,
/// `information_schema.referential_constraints` and `information_schema.check_constraints`.
/// `pg_views` takes them too, and lists the plain views among them.
pub fn lists_user_tables(schema: Option<&str>, name: &str) -> bool {
	if schema == Some(super::mysql_info::SCHEMA) {
		return super::mysql_info::lists_user_tables(name);
	}
	if schema == Some(super::mysql_info::PERF_SCHEMA) {
		return false;
	}
	matches!(
		normalize_table_name(schema, name),
		(
			Some("pg_catalog") | None,
			"pg_class"
				| "pg_type" | "pg_attribute"
				| "pg_index" | "pg_constraint"
				| "pg_sequences"
				| "pg_sequence"
				| "pg_depend"
				| "pg_views" | "pg_attrdef"
				| "pg_stat_user_indexes"
				| "pg_matviews"
				| "pg_tables"
				| "pg_indexes"
				| "pg_policies",
		) | (
			Some("information_schema"),
			"tables"
				| "columns" | "views"
				| "sequences"
				| "table_constraints"
				| "constraint_column_usage"
				| "key_column_usage"
				| "referential_constraints"
				| "check_constraints",
		)
	)
}

/// Generates synthetic rows for the requested system catalog or information_schema table, which
/// name `database` as their catalog.
pub fn get_system_table_rows(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	database: &str,
) -> Option<Vec<LogicalExpr>> {
	get_system_table_rows_with_enums(schema, name, user_tables, &[], database)
}

/// [`get_system_table_rows`], where `pg_type` and `pg_enum` also hold the user-defined enum types
/// `user_enums`.
pub fn get_system_table_rows_with_enums(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	user_enums: &[crate::catalog::EnumType],
	database: &str,
) -> Option<Vec<LogicalExpr>> {
	let types = UserTypes {
		enums: user_enums.to_vec(),
		..UserTypes::default()
	};
	get_system_table_rows_with_types(schema, name, user_tables, &types, database)
}

/// [`get_system_table_rows`], where the catalog views also hold the user-defined types `types`:
/// `pg_type` lists its enums, domains and composite types, `pg_class` and `pg_attribute` the
/// relations of its composite types, and `information_schema.domains` its domains.
pub fn get_system_table_rows_with_types(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	types: &UserTypes,
	database: &str,
) -> Option<Vec<LogicalExpr>> {
	get_system_table_rows_in(schema, name, user_tables, types, database, SqlDialect::Postgres)
}

/// Base OID for user-defined PostgreSQL schemas in `pg_namespace`.
const USER_SCHEMA_OID_BASE: i64 = 50_000;

/// Returns `(schema_name, local_relation_name)` for a user table.
///
/// Tables outside `public` are stored under dotted engine table names `schema.table`; system views
/// display them under their PostgreSQL schema and unqualified relation name.
pub(crate) fn relation_display(table: &TableSchema) -> (&str, &str) {
	let schema = table.schema.as_deref().unwrap_or("public");
	if schema != "public"
		&& let Some(rest) = table.name.strip_prefix(schema)
		&& let Some(local) = rest.strip_prefix('.')
	{
		return (schema, local);
	}
	(schema, table.name.as_str())
}

/// Split an optionally schema-qualified SQL type or object name (`"schema.name"` -> `("schema",
/// "name")`, bare `"name"` -> `("public", "name")`).
fn object_schema_and_name(name: &str) -> (&str, &str) {
	if let Some((schema, local)) = name.split_once('.')
		&& !schema.is_empty()
		&& !local.is_empty()
	{
		(schema, local)
	} else {
		("public", name)
	}
}

/// Collects every non-built-in schema name present in `declared_schemas`, `user_tables`,
/// `user_sequences`, or user-defined types, sorted and deduplicated.
fn all_user_schemas(
	user_tables: &[TableSchema],
	types: &UserTypes,
	declared_schemas: &[String],
	user_sequences: &[crate::catalog::SequenceInfo],
) -> Vec<String> {
	let is_builtin = |s: &str| {
		matches!(
			s,
			"public"
				| "pg_catalog"
				| "information_schema"
				| "pg_toast" | crate::lower::ddl::PUBLIC_DROPPED_MARKER
		)
	};
	let mut names: Vec<String> =
		declared_schemas.iter().filter(|s| !is_builtin(s.as_str())).cloned().collect();
	for table in user_tables {
		let (schema, _) = relation_display(table);
		if !is_builtin(schema) {
			names.push(schema.to_owned());
		}
	}
	for seq in user_sequences {
		if !is_builtin(&seq.schema) {
			names.push(seq.schema.clone());
		}
	}
	for type_name in types
		.enums
		.iter()
		.map(|e| crate::type_name::pg_type_name(&e.name))
		.chain(types.domains.iter().map(|d| crate::type_name::pg_type_name(&d.name)))
		.chain(types.composites.iter().map(|c| crate::type_name::pg_type_name(&c.name)))
	{
		let (schema, _) = object_schema_and_name(&type_name);
		if !is_builtin(schema) {
			names.push(schema.to_owned());
		}
	}
	names.sort();
	names.dedup();
	names
}

/// Maps a PostgreSQL schema name to its `pg_namespace.oid`.
fn schema_oid(schema: &str, user_schemas: &[String]) -> i64 {
	match schema {
		"pg_catalog" => 11,
		"pg_toast" => 99,
		"public" => 2200,
		"information_schema" => 11000,
		other => user_schemas
			.binary_search_by(|s| s.as_str().cmp(other))
			.map(|idx| USER_SCHEMA_OID_BASE + idx as i64)
			.unwrap_or(2200),
	}
}

/// All `(nspname, oid)` entries matching `pg_namespace`, used to resolve `::regnamespace` casts.
pub(crate) fn namespace_oid_entries(
	user_tables: &[TableSchema],
	types: &UserTypes,
	declared_schemas: &[String],
	user_sequences: &[crate::catalog::SequenceInfo],
) -> Vec<(String, i64)> {
	let user_schemas = all_user_schemas(user_tables, types, declared_schemas, user_sequences);
	let public_visible =
		!declared_schemas.iter().any(|s| s == crate::lower::ddl::PUBLIC_DROPPED_MARKER)
			|| user_tables.iter().any(|t| relation_display(t).0 == "public");
	let mut out = vec![("pg_catalog".to_owned(), 11)];
	if public_visible {
		out.push(("public".to_owned(), 2200));
	}
	out.push(("information_schema".to_owned(), 11000));
	out.push(("pg_toast".to_owned(), 99));
	for (idx, nsp) in user_schemas.into_iter().enumerate() {
		out.push((nsp, USER_SCHEMA_OID_BASE + idx as i64));
	}
	out
}

/// [`get_system_table_rows_with_types`] for a statement of `dialect`: a column declared with a
/// SQL type is listed by `information_schema.columns` as that type, or as the nearest type of
/// `dialect` when it is declared in the other one.
pub fn get_system_table_rows_in(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	types: &UserTypes,
	database: &str,
	dialect: SqlDialect,
) -> Option<Vec<LogicalExpr>> {
	get_system_table_rows_with_schemas(schema, name, user_tables, types, &[], database, dialect)
}

/// [`get_system_table_rows_in`], additionally exposing `declared_schemas` in `pg_namespace`,
/// `information_schema.schemata`, and the namespace OIDs of schema-qualified user relations.
pub fn get_system_table_rows_with_schemas(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	types: &UserTypes,
	declared_schemas: &[String],
	database: &str,
	dialect: SqlDialect,
) -> Option<Vec<LogicalExpr>> {
	get_system_table_rows_with_schemas_and_roles(
		schema,
		name,
		user_tables,
		types,
		declared_schemas,
		&[],
		database,
		dialect,
	)
}

/// [`get_system_table_rows_with_schemas`], additionally exposing `user_roles` in `pg_roles`, and
/// those that can log in in `pg_user`.
#[allow(clippy::too_many_arguments)]
pub fn get_system_table_rows_with_schemas_and_roles(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	types: &UserTypes,
	declared_schemas: &[String],
	user_roles: &[crate::catalog::RoleInfo],
	database: &str,
	dialect: SqlDialect,
) -> Option<Vec<LogicalExpr>> {
	get_system_table_rows_full(
		schema,
		name,
		user_tables,
		types,
		declared_schemas,
		user_roles,
		&[],
		database,
		dialect,
	)
}

/// [`get_system_table_rows_with_schemas_and_roles`], additionally exposing standalone
/// `user_sequences` in `pg_sequences`, `pg_class`, and `information_schema.sequences`.
#[allow(clippy::too_many_arguments)]
pub fn get_system_table_rows_full(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	types: &UserTypes,
	declared_schemas: &[String],
	user_roles: &[crate::catalog::RoleInfo],
	user_sequences: &[crate::catalog::SequenceInfo],
	database: &str,
	dialect: SqlDialect,
) -> Option<Vec<LogicalExpr>> {
	get_system_table_rows_with_other_databases(
		schema,
		name,
		user_tables,
		types,
		declared_schemas,
		user_roles,
		user_sequences,
		&[],
		database,
		dialect,
	)
}

/// Like [`get_system_table_rows_full`], additionally exposing accessible sibling databases in the
/// same namespace in `pg_database` (PostgreSQL) and `information_schema.*` (MySQL).
#[allow(clippy::too_many_arguments)]
pub fn get_system_table_rows_with_other_databases(
	schema: Option<&str>,
	name: &str,
	user_tables: &[TableSchema],
	types: &UserTypes,
	declared_schemas: &[String],
	user_roles: &[crate::catalog::RoleInfo],
	user_sequences: &[crate::catalog::SequenceInfo],
	other_databases: &[(String, Vec<TableSchema>)],
	database: &str,
	dialect: SqlDialect,
) -> Option<Vec<LogicalExpr>> {
	if schema == Some(super::mysql_info::SCHEMA) {
		return super::mysql_info::rows_with_other_databases(
			name,
			user_tables,
			other_databases,
			database,
		);
	}
	if schema == Some(super::mysql_info::PERF_SCHEMA) {
		return super::mysql_info::perf_rows(name, database);
	}
	let user_enums = types.enums.as_slice();
	let domains = types.domains.as_slice();
	let composites = types.composites.as_slice();
	let visible_tables = with_visible_sequence_names(user_tables);
	// The metadata row `ALTER SEQUENCE` keeps for the sequence of a serial or identity column
	// describes that column's sequence, under the name a client sees, and is no sequence of its
	// own.
	let mut column_sequence_meta = Vec::new();
	let mut standalone_sequences = Vec::with_capacity(user_sequences.len());
	for seq in user_sequences {
		let visible = user_tables.iter().zip(visible_tables.iter()).find_map(|(raw, vis)| {
			raw.columns.iter().zip(vis.columns.iter()).find_map(|(raw_col, vis_col)| {
				(raw_col.sequence.as_deref() == Some(seq.name.as_str()))
					.then(|| vis_col.sequence.clone())
					.flatten()
			})
		});
		match visible {
			Some(visible) => column_sequence_meta.push((visible, seq.clone())),
			None => standalone_sequences.push(seq.clone()),
		}
	}
	let user_sequences = standalone_sequences.as_slice();
	let user_tables = &*visible_tables;
	let user_schemas = all_user_schemas(user_tables, types, declared_schemas, user_sequences);
	let ctx = SystemRowsCtx {
		user_tables,
		declared_schemas,
		user_roles,
		user_sequences,
		column_sequence_meta: &column_sequence_meta,
		other_databases,
		database,
		dialect,
		user_enums,
		domains,
		composites,
		user_schemas: &user_schemas,
	};
	let (norm_schema, norm_name) = normalize_table_name(schema, name);
	match (norm_schema, norm_name) {
		(Some("pg_catalog") | None, "pg_namespace") => pg_namespace_rows(&ctx),
		(Some("pg_catalog") | None, "pg_database") => pg_database_rows(&ctx),
		(Some("pg_catalog") | None, "pg_roles") => pg_roles_rows(&ctx),
		(Some("pg_catalog") | None, "pg_user") => pg_user_rows(&ctx),
		(Some("pg_catalog") | None, "pg_am") => pg_am_rows(&ctx),
		(Some("pg_catalog") | None, "pg_type") => pg_type_rows(&ctx),
		(Some("pg_catalog") | None, "pg_class") => pg_class_rows(&ctx),
		(Some("pg_catalog") | None, "pg_attribute") => pg_attribute_rows(&ctx),
		(Some("pg_catalog") | None, "pg_settings") => pg_settings_rows(&ctx),
		(Some("pg_catalog") | None, "pg_proc") => pg_proc_rows(&ctx),
		(Some("pg_catalog") | None, "pg_range") => pg_range_rows(&ctx),
		(Some("pg_catalog") | None, "pg_collation") => pg_collation_rows(&ctx),
		(Some("pg_catalog") | None, "pg_index") => pg_index_rows(&ctx),
		(Some("pg_catalog") | None, "pg_constraint") => pg_constraint_rows(&ctx),
		(Some("pg_catalog") | None, "pg_sequences") => pg_sequences_rows(&ctx),
		(Some("information_schema"), "sequences") => information_schema_sequences_rows(&ctx),
		(Some("pg_catalog") | None, "pg_attrdef") => pg_attrdef_rows(&ctx),
		(Some("pg_catalog") | None, "pg_opclass") => pg_opclass_rows(&ctx),
		(Some("pg_catalog") | None, "pg_policies") => pg_policies_rows(&ctx),
		// Extended statistics, table inheritance, publications, triggers, role memberships,
		// custom casts, custom operators and catalog-listed prepared statements are empty with
		// valid PostgreSQL schemas.
		(
			Some("pg_catalog") | None,
			"pg_policy"
			| "pg_statistic_ext"
			| "pg_inherits"
			| "pg_publication"
			| "pg_publication_rel"
			| "pg_publication_namespace"
			| "pg_prepared_statements"
			| "pg_trigger"
			| "pg_auth_members"
			| "pg_cast"
			| "pg_operator",
		) => Some(Vec::new()),
		(Some("pg_catalog") | None, "pg_depend") => pg_depend_rows(&ctx),
		(Some("pg_catalog") | None, "pg_sequence") => pg_sequence_rows(&ctx),
		(Some("pg_catalog") | None, "pg_tablespace") => pg_tablespace_rows(&ctx),
		(Some("pg_catalog") | None, "pg_stat_activity") => pg_stat_activity_rows(&ctx),
		(Some("pg_catalog") | None, "pg_language") => pg_language_rows(&ctx),
		// No extension can be installed.
		(Some("pg_catalog") | None, "pg_extension") => Some(Vec::new()),
		(Some("pg_catalog") | None, "pg_views") => pg_views_rows(&ctx),
		(Some("pg_catalog") | None, "pg_matviews") => pg_matviews_rows(&ctx),
		(Some("pg_catalog") | None, "pg_tables") => Some(table_listing::tables_rows(user_tables)),
		(Some("pg_catalog") | None, "pg_indexes") => Some(table_listing::indexes_rows(user_tables)),
		(Some("pg_catalog") | None, "pg_stat_user_indexes") => pg_stat_user_indexes_rows(&ctx),
		(Some("information_schema"), "table_constraints") => {
			information_schema_table_constraints_rows(&ctx)
		}
		(Some("information_schema"), "constraint_column_usage") => {
			information_schema_constraint_column_usage_rows(&ctx)
		}
		(Some("information_schema"), "key_column_usage") => {
			information_schema_key_column_usage_rows(&ctx)
		}
		(Some("information_schema"), "referential_constraints") => {
			information_schema_referential_constraints_rows(&ctx)
		}
		(Some("information_schema"), "check_constraints") => {
			information_schema_check_constraints_rows(&ctx)
		}
		(Some("pg_catalog") | None, "pg_enum") => pg_enum_rows(&ctx),
		(Some("pg_catalog") | None, "pg_description") => pg_description_rows(&ctx),
		// Empty standard tables returning 0 rows but valid schema
		(Some("pg_catalog") | None, "pg_foreign_data_wrapper" | "pg_foreign_server") => {
			Some(Vec::new())
		}
		(Some("information_schema"), "tables") => information_schema_tables_rows(&ctx),
		(Some("information_schema"), "domains") => information_schema_domains_rows(&ctx),
		(Some("information_schema"), "columns") => information_schema_columns_rows(&ctx),
		(Some("information_schema"), "schemata") => information_schema_schemata_rows(&ctx),
		// No column has a histogram.
		(Some("information_schema"), "column_statistics") => Some(Vec::new()),
		(Some("information_schema"), "views") => information_schema_views_rows(&ctx),
		_ => None,
	}
}

struct SystemRowsCtx<'a> {
	user_tables: &'a [TableSchema],
	declared_schemas: &'a [String],
	user_roles: &'a [crate::catalog::RoleInfo],
	user_sequences: &'a [crate::catalog::SequenceInfo],
	/// The metadata rows of the sequences of serial and identity columns, by the sequence name a
	/// client sees.
	column_sequence_meta: &'a [(String, crate::catalog::SequenceInfo)],
	other_databases: &'a [(String, Vec<TableSchema>)],
	database: &'a str,
	dialect: SqlDialect,
	user_enums: &'a [crate::catalog::EnumType],
	domains: &'a [DomainType],
	composites: &'a [CompositeType],
	user_schemas: &'a [String],
}

#[inline(never)]
fn pg_namespace_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		declared_schemas,
		user_schemas,
		..
	} = *ctx;
	let public_visible =
		!declared_schemas.iter().any(|s| s == crate::lower::ddl::PUBLIC_DROPPED_MARKER)
			|| user_tables.iter().any(|t| relation_display(t).0 == "public");
	let mut rows = vec![row(vec![
		("oid", int_val(11)),
		("nspname", str_val("pg_catalog")),
		("nspowner", int_val(10)),
		("nspacl", null_val()),
	])];
	if public_visible {
		rows.push(row(vec![
			("oid", int_val(2200)),
			("nspname", str_val("public")),
			("nspowner", int_val(10)),
			("nspacl", null_val()),
		]));
	}
	rows.push(row(vec![
		("oid", int_val(11000)),
		("nspname", str_val("information_schema")),
		("nspowner", int_val(10)),
		("nspacl", null_val()),
	]));
	rows.push(row(vec![
		("oid", int_val(99)),
		("nspname", str_val("pg_toast")),
		("nspowner", int_val(10)),
		("nspacl", null_val()),
	]));
	for (idx, nsp) in user_schemas.iter().enumerate() {
		rows.push(row(vec![
			("oid", int_val(USER_SCHEMA_OID_BASE + idx as i64)),
			("nspname", str_val(nsp)),
			("nspowner", int_val(10)),
			("nspacl", null_val()),
		]));
	}
	Some(rows)
}

#[inline(never)]
fn pg_database_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		other_databases,
		database,
		..
	} = *ctx;
	let mut rows = vec![row(vec![
		("oid", int_val(13757)),
		("datname", str_val(database)),
		("datdba", int_val(10)),
		("encoding", int_val(6)),
		("datcollate", str_val("en_US.UTF-8")),
		("datctype", str_val("en_US.UTF-8")),
		("datistemplate", bool_val(false)),
		("datallowconn", bool_val(true)),
		("datconnlimit", int_val(-1)),
		("datlastsysoid", int_val(0)),
		("datfrozenxid", int_val(0)),
		("datminmxid", int_val(0)),
		("dattablespace", int_val(1663)),
		("datacl", null_val()),
	])];
	// The database the statement runs in is the first row; the compatibility row is
	// omitted when it would repeat that name.
	if database != "postgres" {
		rows.push(row(vec![
			("oid", int_val(1)),
			("datname", str_val("postgres")),
			("datdba", int_val(10)),
			("encoding", int_val(6)),
			("datcollate", str_val("en_US.UTF-8")),
			("datctype", str_val("en_US.UTF-8")),
			("datistemplate", bool_val(false)),
			("datallowconn", bool_val(true)),
			("datconnlimit", int_val(-1)),
			("datlastsysoid", int_val(0)),
			("datfrozenxid", int_val(0)),
			("datminmxid", int_val(0)),
			("dattablespace", int_val(1663)),
			("datacl", null_val()),
		]));
	}
	for (pos, (other_db, _)) in other_databases.iter().enumerate() {
		if other_db == database || other_db == "postgres" {
			continue;
		}
		rows.push(row(vec![
			("oid", int_val(13758 + i64::try_from(pos).unwrap_or(0))),
			("datname", str_val(other_db)),
			("datdba", int_val(10)),
			("encoding", int_val(6)),
			("datcollate", str_val("en_US.UTF-8")),
			("datctype", str_val("en_US.UTF-8")),
			("datistemplate", bool_val(false)),
			("datallowconn", bool_val(true)),
			("datconnlimit", int_val(-1)),
			("datlastsysoid", int_val(0)),
			("datfrozenxid", int_val(0)),
			("datminmxid", int_val(0)),
			("dattablespace", int_val(1663)),
			("datacl", null_val()),
		]));
	}
	Some(rows)
}

/// The roles every database lists: the bootstrap superusers `root` and `postgres`.
const BUILTIN_ROLES: [(i64, &str); 2] = [(10, "root"), (11, "postgres")];

/// The roles `pg_roles` and `pg_user` list, with their OIDs: the built-in superusers, then each
/// role created with `CREATE ROLE` that does not share a built-in name.
fn listed_roles(user_roles: &[crate::catalog::RoleInfo]) -> Vec<(i64, crate::catalog::RoleInfo)> {
	let mut roles: Vec<_> = BUILTIN_ROLES
		.iter()
		.map(|(oid, name)| {
			(
				*oid,
				crate::catalog::RoleInfo {
					name: (*name).to_string(),
					superuser: true,
					inherit: true,
					create_role: true,
					create_db: true,
					can_login: true,
					replication: true,
					bypass_rls: true,
					conn_limit: -1,
				},
			)
		})
		.collect();
	for (idx, role) in user_roles.iter().enumerate() {
		if BUILTIN_ROLES.iter().any(|(_, name)| role.name == *name) {
			continue;
		}
		roles.push((60_000 + idx as i64, role.clone()));
	}
	roles
}

#[inline(never)]
fn pg_roles_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_roles,
		..
	} = *ctx;
	let rows = listed_roles(user_roles)
		.into_iter()
		.map(|(oid, role)| {
			row(vec![
				("oid", int_val(oid)),
				("rolname", str_val(&role.name)),
				("rolsuper", bool_val(role.superuser)),
				("rolinherit", bool_val(role.inherit)),
				("rolcreaterole", bool_val(role.create_role)),
				("rolcreatedb", bool_val(role.create_db)),
				("rolcanlogin", bool_val(role.can_login)),
				("rolreplication", bool_val(role.replication)),
				("rolconnlimit", int_val(role.conn_limit)),
				("rolpassword", str_val("********")),
				("rolvaliduntil", null_val()),
				("rolbypassrls", bool_val(role.bypass_rls)),
				("rolconfig", null_val()),
			])
		})
		.collect();
	Some(rows)
}

/// `pg_user` lists the roles that can log in. As in PostgreSQL, `passwd` is always masked: no
/// password or hash leaves the server.
#[inline(never)]
fn pg_user_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_roles,
		..
	} = *ctx;
	let rows = listed_roles(user_roles)
		.into_iter()
		.filter(|(_, role)| role.can_login)
		.map(|(oid, role)| {
			row(vec![
				("usename", str_val(&role.name)),
				("usesysid", int_val(oid)),
				("usecreatedb", bool_val(role.create_db)),
				("usesuper", bool_val(role.superuser)),
				("userepl", bool_val(role.replication)),
				("usebypassrls", bool_val(role.bypass_rls)),
				("passwd", str_val("********")),
				("valuntil", null_val()),
				("useconfig", null_val()),
			])
		})
		.collect();
	Some(rows)
}

#[inline(never)]
fn pg_am_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	Some(vec![
		row(vec![
			("oid", int_val(403)),
			("amname", str_val("btree")),
			("amhandler", int_val(334)),
			("amtype", str_val("i")),
		]),
		row(vec![
			("oid", int_val(405)),
			("amname", str_val("hash")),
			("amhandler", int_val(335)),
			("amtype", str_val("i")),
		]),
		row(vec![
			("oid", int_val(783)),
			("amname", str_val("gist")),
			("amhandler", int_val(784)),
			("amtype", str_val("i")),
		]),
		row(vec![
			("oid", int_val(2742)),
			("amname", str_val("gin")),
			("amhandler", int_val(2743)),
			("amtype", str_val("i")),
		]),
		row(vec![
			("oid", int_val(4000)),
			("amname", str_val("spgist")),
			("amhandler", int_val(4001)),
			("amtype", str_val("i")),
		]),
		row(vec![
			("oid", int_val(3580)),
			("amname", str_val("brin")),
			("amhandler", int_val(3581)),
			("amtype", str_val("i")),
		]),
	])
}

#[inline(never)]
fn pg_type_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		user_enums,
		domains,
		composites,
		user_schemas,
		..
	} = *ctx;
	let vector_oid = i64::from(crate::descriptor::VECTOR_OID);
	let vector_array_oid = i64::from(crate::descriptor::VECTOR_ARRAY_OID);
	let types = [
		(16, "bool", 1, true, 'b', 'B', 0, 1000),
		(17, "bytea", -1, false, 'b', 'U', 0, 1001),
		(18, "char", 1, true, 'b', 'S', 0, 1002),
		(19, "name", 64, false, 'b', 'S', 0, 1003),
		(20, "int8", 8, true, 'b', 'N', 0, 1016),
		(21, "int2", 2, true, 'b', 'N', 0, 1005),
		(23, "int4", 4, true, 'b', 'N', 0, 1007),
		(24, "regproc", 4, true, 'b', 'N', 0, 1008),
		(25, "text", -1, false, 'b', 'S', 0, 1009),
		(26, "oid", 4, true, 'b', 'N', 0, 1028),
		(27, "tid", 6, false, 'b', 'U', 0, 1010),
		(28, "xid", 4, true, 'b', 'U', 0, 1011),
		(29, "cid", 4, true, 'b', 'U', 0, 1012),
		(114, "json", -1, false, 'b', 'U', 0, 199),
		(650, "cidr", -1, false, 'b', 'I', 0, 651),
		(700, "float4", 4, true, 'b', 'N', 0, 1021),
		(701, "float8", 8, true, 'b', 'N', 0, 1022),
		(705, "unknown", -2, false, 'p', 'X', 0, 0),
		(829, "macaddr", 6, false, 'b', 'U', 0, 1040),
		(869, "inet", -1, false, 'b', 'I', 0, 1041),
		(1042, "bpchar", -1, false, 'b', 'S', 0, 1014),
		(1043, "varchar", -1, false, 'b', 'S', 0, 1015),
		(1082, "date", 4, true, 'b', 'D', 0, 1182),
		(1083, "time", 8, true, 'b', 'D', 0, 1183),
		(1114, "timestamp", 8, true, 'b', 'D', 0, 1115),
		(1184, "timestamptz", 8, true, 'b', 'D', 0, 1185),
		(1186, "interval", 16, false, 'b', 'T', 0, 1187),
		(1266, "timetz", 12, false, 'b', 'D', 0, 1270),
		(1700, "numeric", -1, false, 'b', 'N', 0, 1231),
		(2205, "regclass", 4, true, 'b', 'N', 0, 2210),
		(2249, "record", -1, false, 'p', 'P', 0, 2287),
		(2278, "void", 4, true, 'p', 'P', 0, 0),
		(2950, "uuid", 16, false, 'b', 'U', 0, 2951),
		(3802, "jsonb", -1, false, 'b', 'U', 0, 3807),
		(3904, "int4range", -1, false, 'r', 'R', 23, 3905),
		(3906, "numrange", -1, false, 'r', 'R', 1700, 3907),
		(3908, "tsrange", -1, false, 'r', 'R', 1114, 3909),
		(3910, "tstzrange", -1, false, 'r', 'R', 1184, 3911),
		(3912, "daterange", -1, false, 'r', 'R', 1082, 3913),
		(3926, "int8range", -1, false, 'r', 'R', 20, 3927),
		// The `vector` type of the pgvector extension, which clients find by its name.
		(vector_oid, "vector", -1, false, 'b', 'U', 0, vector_array_oid),
		// The types the wire layer names with an OID of their own, each with the array
		// type of it.
		(790, "money", 8, true, 'b', 'N', 0, 791),
		(1560, "bit", -1, false, 'b', 'V', 0, 1561),
		(1562, "varbit", -1, false, 'b', 'V', 0, 1563),
		(142, "xml", -1, false, 'b', 'U', 0, 143),
		(3614, "tsvector", -1, false, 'b', 'U', 0, 3643),
		(3615, "tsquery", -1, false, 'b', 'U', 0, 3645),
		(4072, "jsonpath", -1, false, 'b', 'U', 0, 4073),
		(774, "macaddr8", 8, false, 'b', 'U', 0, 775),
		(2202, "regprocedure", 4, true, 'b', 'N', 0, 2207),
		(2203, "regoper", 4, true, 'b', 'N', 0, 2208),
		(2204, "regoperator", 4, true, 'b', 'N', 0, 2209),
		(2206, "regtype", 4, true, 'b', 'N', 0, 2211),
		(4089, "regnamespace", 4, true, 'b', 'N', 0, 4090),
		(4096, "regrole", 4, true, 'b', 'N', 0, 4097),
		(3734, "regconfig", 4, true, 'b', 'N', 0, 3735),
		(3769, "regdictionary", 4, true, 'b', 'N', 0, 3770),
		(4191, "regcollation", 4, true, 'b', 'N', 0, 4192),
		(5069, "xid8", 8, true, 'b', 'U', 0, 271),
		(3220, "pg_lsn", 8, true, 'b', 'U', 0, 3221),
		(5038, "pg_snapshot", -1, false, 'b', 'U', 0, 5039),
		(2970, "txid_snapshot", -1, false, 'b', 'U', 0, 2949),
		(600, "point", 16, false, 'b', 'G', 0, 1017),
		(601, "lseg", 32, false, 'b', 'G', 0, 1018),
		(602, "path", -1, false, 'b', 'G', 0, 1019),
		(603, "box", 32, false, 'b', 'G', 0, 1020),
		(604, "polygon", -1, false, 'b', 'G', 0, 1027),
		(628, "line", 24, false, 'b', 'G', 0, 629),
		(718, "circle", 24, false, 'b', 'G', 0, 719),
		(4451, "int4multirange", -1, false, 'm', 'R', 0, 6150),
		(4532, "nummultirange", -1, false, 'm', 'R', 0, 6151),
		(4533, "tsmultirange", -1, false, 'm', 'R', 0, 6152),
		(4534, "tstzmultirange", -1, false, 'm', 'R', 0, 6153),
		(4535, "datemultirange", -1, false, 'm', 'R', 0, 6155),
		(4536, "int8multirange", -1, false, 'm', 'R', 0, 6157),
		// Array types
		(1000, "_bool", -1, false, 'b', 'A', 16, 0),
		(1001, "_bytea", -1, false, 'b', 'A', 17, 0),
		(1002, "_char", -1, false, 'b', 'A', 18, 0),
		(1003, "_name", -1, false, 'b', 'A', 19, 0),
		(1005, "_int2", -1, false, 'b', 'A', 21, 0),
		(1007, "_int4", -1, false, 'b', 'A', 23, 0),
		(1008, "_regproc", -1, false, 'b', 'A', 24, 0),
		(1009, "_text", -1, false, 'b', 'A', 25, 0),
		(1014, "_bpchar", -1, false, 'b', 'A', 1042, 0),
		(1015, "_varchar", -1, false, 'b', 'A', 1043, 0),
		(1016, "_int8", -1, false, 'b', 'A', 20, 0),
		(1021, "_float4", -1, false, 'b', 'A', 700, 0),
		(1022, "_float8", -1, false, 'b', 'A', 701, 0),
		(1028, "_oid", -1, false, 'b', 'A', 26, 0),
		(1182, "_date", -1, false, 'b', 'A', 1082, 0),
		(1183, "_time", -1, false, 'b', 'A', 1083, 0),
		(1115, "_timestamp", -1, false, 'b', 'A', 1114, 0),
		(1185, "_timestamptz", -1, false, 'b', 'A', 1184, 0),
		(1231, "_numeric", -1, false, 'b', 'A', 1700, 0),
		(2951, "_uuid", -1, false, 'b', 'A', 2950, 0),
		(3807, "_jsonb", -1, false, 'b', 'A', 3802, 0),
		(vector_array_oid, "_vector", -1, false, 'b', 'A', vector_oid, 0),
		(1010, "_tid", -1, false, 'b', 'A', 27, 0),
		(1011, "_xid", -1, false, 'b', 'A', 28, 0),
		(1012, "_cid", -1, false, 'b', 'A', 29, 0),
		(199, "_json", -1, false, 'b', 'A', 114, 0),
		(651, "_cidr", -1, false, 'b', 'A', 650, 0),
		(1040, "_macaddr", -1, false, 'b', 'A', 829, 0),
		(1041, "_inet", -1, false, 'b', 'A', 869, 0),
		(1187, "_interval", -1, false, 'b', 'A', 1186, 0),
		(1270, "_timetz", -1, false, 'b', 'A', 1266, 0),
		(2210, "_regclass", -1, false, 'b', 'A', 2205, 0),
		(2287, "_record", -1, false, 'p', 'P', 2249, 0),
		(3905, "_int4range", -1, false, 'b', 'A', 3904, 0),
		(3907, "_numrange", -1, false, 'b', 'A', 3906, 0),
		(3909, "_tsrange", -1, false, 'b', 'A', 3908, 0),
		(3911, "_tstzrange", -1, false, 'b', 'A', 3910, 0),
		(3913, "_daterange", -1, false, 'b', 'A', 3912, 0),
		(3927, "_int8range", -1, false, 'b', 'A', 3926, 0),
		(791, "_money", -1, false, 'b', 'A', 790, 0),
		(1561, "_bit", -1, false, 'b', 'A', 1560, 0),
		(1563, "_varbit", -1, false, 'b', 'A', 1562, 0),
		(143, "_xml", -1, false, 'b', 'A', 142, 0),
		(3643, "_tsvector", -1, false, 'b', 'A', 3614, 0),
		(3645, "_tsquery", -1, false, 'b', 'A', 3615, 0),
		(4073, "_jsonpath", -1, false, 'b', 'A', 4072, 0),
		(775, "_macaddr8", -1, false, 'b', 'A', 774, 0),
		(2207, "_regprocedure", -1, false, 'b', 'A', 2202, 0),
		(2208, "_regoper", -1, false, 'b', 'A', 2203, 0),
		(2209, "_regoperator", -1, false, 'b', 'A', 2204, 0),
		(2211, "_regtype", -1, false, 'b', 'A', 2206, 0),
		(4090, "_regnamespace", -1, false, 'b', 'A', 4089, 0),
		(4097, "_regrole", -1, false, 'b', 'A', 4096, 0),
		(3735, "_regconfig", -1, false, 'b', 'A', 3734, 0),
		(3770, "_regdictionary", -1, false, 'b', 'A', 3769, 0),
		(4192, "_regcollation", -1, false, 'b', 'A', 4191, 0),
		(271, "_xid8", -1, false, 'b', 'A', 5069, 0),
		(3221, "_pg_lsn", -1, false, 'b', 'A', 3220, 0),
		(5039, "_pg_snapshot", -1, false, 'b', 'A', 5038, 0),
		(2949, "_txid_snapshot", -1, false, 'b', 'A', 2970, 0),
		(1017, "_point", -1, false, 'b', 'A', 600, 0),
		(1018, "_lseg", -1, false, 'b', 'A', 601, 0),
		(1019, "_path", -1, false, 'b', 'A', 602, 0),
		(1020, "_box", -1, false, 'b', 'A', 603, 0),
		(1027, "_polygon", -1, false, 'b', 'A', 604, 0),
		(629, "_line", -1, false, 'b', 'A', 628, 0),
		(719, "_circle", -1, false, 'b', 'A', 718, 0),
		(6150, "_int4multirange", -1, false, 'b', 'A', 4451, 0),
		(6151, "_nummultirange", -1, false, 'b', 'A', 4532, 0),
		(6152, "_tsmultirange", -1, false, 'b', 'A', 4533, 0),
		(6153, "_tstzmultirange", -1, false, 'b', 'A', 4534, 0),
		(6155, "_datemultirange", -1, false, 'b', 'A', 4535, 0),
		(6157, "_int8multirange", -1, false, 'b', 'A', 4536, 0),
	];

	let rows = types
		.iter()
		.map(|&(oid, name, len, byval, typtype, cat, elem, arr)| {
			row(vec![
				("oid", int_val(oid)),
				("typname", str_val(name)),
				(
					"typnamespace",
					// The vector type is installed in the `public` schema.
					int_val(if oid == vector_oid || oid == vector_array_oid {
						2200
					} else {
						11
					}),
				),
				("typowner", int_val(10)),
				("typlen", int_val(len)),
				("typbyval", bool_val(byval)),
				("typtype", str_val(typtype.to_string())),
				("typcategory", str_val(cat.to_string())),
				("typispreferred", bool_val(oid == 23 || oid == 701 || oid == 25)),
				("typisdefined", bool_val(true)),
				("typdelim", str_val(",")),
				("typrelid", int_val(0)),
				("typelem", int_val(elem)),
				("typarray", int_val(arr)),
				("typinput", str_val(format!("{name}in"))),
				("typoutput", str_val(format!("{name}out"))),
				("typreceive", str_val(format!("{name}recv"))),
				("typsend", str_val(format!("{name}send"))),
				("typalign", str_val("i")),
				("typstorage", str_val("p")),
				("typnotnull", bool_val(false)),
				("typbasetype", int_val(0)),
				("typtypmod", int_val(-1)),
				("typndims", int_val(0)),
				("typcollation", int_val(0)),
				("typdefaultbin", null_val()),
				("typdefault", null_val()),
				("typacl", null_val()),
			])
		})
		.chain(user_enums.iter().flat_map(|en| {
			let oid = i64::from(crate::descriptor::enum_type_oid(en.id));
			let array_oid = i64::from(crate::descriptor::enum_array_type_oid(en.id));
			let pg_name = crate::type_name::pg_type_name(&en.name);
			let (en_schema, en_local) = object_schema_and_name(&pg_name);
			let en_nsp = schema_oid(en_schema, user_schemas);
			let enum_row = |oid: i64, name: String, array: bool| {
				row(vec![
					("oid", int_val(oid)),
					("typname", str_val(&name)),
					("typnamespace", int_val(en_nsp)),
					("typowner", int_val(10)),
					(
						"typlen",
						int_val(if array {
							-1
						} else {
							4
						}),
					),
					("typbyval", bool_val(!array)),
					(
						"typtype",
						str_val(if array {
							"b"
						} else {
							"e"
						}),
					),
					(
						"typcategory",
						str_val(if array {
							"A"
						} else {
							"E"
						}),
					),
					("typispreferred", bool_val(false)),
					("typisdefined", bool_val(true)),
					("typdelim", str_val(",")),
					("typrelid", int_val(0)),
					(
						"typelem",
						int_val(if array {
							i64::from(array_elem(oid))
						} else {
							0
						}),
					),
					(
						"typarray",
						int_val(if array {
							0
						} else {
							array_oid
						}),
					),
					(
						"typinput",
						str_val(if array {
							"array_in"
						} else {
							"enum_in"
						}),
					),
					(
						"typoutput",
						str_val(if array {
							"array_out"
						} else {
							"enum_out"
						}),
					),
					(
						"typreceive",
						str_val(if array {
							"array_recv"
						} else {
							"enum_recv"
						}),
					),
					(
						"typsend",
						str_val(if array {
							"array_send"
						} else {
							"enum_send"
						}),
					),
					("typalign", str_val("i")),
					("typstorage", str_val("p")),
					("typnotnull", bool_val(false)),
					("typbasetype", int_val(0)),
					("typtypmod", int_val(-1)),
					("typndims", int_val(0)),
					("typcollation", int_val(0)),
					("typdefaultbin", null_val()),
					("typdefault", null_val()),
					("typacl", null_val()),
				])
			};
			[
				enum_row(oid, en_local.to_owned(), false),
				enum_row(array_oid, format!("_{en_local}"), true),
			]
		}))
		.chain(user_tables.iter().enumerate().map(|(position, table)| {
			let (tbl_schema, tbl_local) = relation_display(table);
			row(vec![
				("oid", int_val(TABLE_TYPE_OID_BASE + position as i64)),
				("typname", str_val(tbl_local)),
				("typnamespace", int_val(schema_oid(tbl_schema, user_schemas))),
				("typowner", int_val(10)),
				("typlen", int_val(-1)),
				("typbyval", bool_val(false)),
				("typtype", str_val("c")),
				("typcategory", str_val("C")),
				("typispreferred", bool_val(false)),
				("typisdefined", bool_val(true)),
				("typdelim", str_val(",")),
				("typrelid", int_val(16384 + position as i64)),
				("typelem", int_val(0)),
				("typarray", int_val(0)),
				("typinput", str_val("record_in")),
				("typoutput", str_val("record_out")),
				("typreceive", str_val("record_recv")),
				("typsend", str_val("record_send")),
				("typalign", str_val("d")),
				("typstorage", str_val("x")),
				("typnotnull", bool_val(false)),
				("typbasetype", int_val(0)),
				("typtypmod", int_val(-1)),
				("typndims", int_val(0)),
				("typcollation", int_val(0)),
				("typdefaultbin", null_val()),
				("typdefault", null_val()),
				("typacl", null_val()),
			])
		}))
		.chain(domains.iter().map(|domain| {
			let domain_base = DomainBase::of(domain, user_enums, domains, composites);
			let base = domain_base.oid;
			let base_typmod =
				domain_base.reported.as_ref().map_or(-1, |reported| i64::from(reported.typmod));
			let base_len = attribute_len(base);
			let pg_name = crate::type_name::pg_type_name(&domain.name);
			let (dom_schema, dom_local) = object_schema_and_name(&pg_name);
			row(vec![
				("oid", int_val(i64::from(domain_type_oid(domain.id)))),
				("typname", str_val(dom_local)),
				("typnamespace", int_val(schema_oid(dom_schema, user_schemas))),
				("typowner", int_val(10)),
				("typlen", int_val(base_len)),
				("typbyval", bool_val(matches!(base_len, 1 | 2 | 4 | 8))),
				("typtype", str_val("d")),
				("typcategory", str_val(type_category(base).to_string())),
				("typispreferred", bool_val(false)),
				("typisdefined", bool_val(true)),
				("typdelim", str_val(",")),
				("typrelid", int_val(0)),
				("typelem", int_val(0)),
				("typarray", int_val(0)),
				("typinput", str_val("domain_in")),
				("typoutput", str_val("domain_out")),
				("typreceive", str_val("domain_recv")),
				("typsend", str_val("domain_send")),
				("typalign", str_val("i")),
				("typstorage", str_val("p")),
				("typnotnull", bool_val(domain.not_null)),
				("typbasetype", int_val(base)),
				("typtypmod", int_val(base_typmod)),
				("typndims", int_val(0)),
				("typcollation", int_val(0)),
				("typdefaultbin", null_val()),
				("typdefault", null_val()),
				("typacl", null_val()),
			])
		}))
		.chain(composites.iter().map(|composite| {
			let pg_name = crate::type_name::pg_type_name(&composite.name);
			let (comp_schema, comp_local) = object_schema_and_name(&pg_name);
			row(vec![
				("oid", int_val(i64::from(composite_type_oid(composite.id)))),
				("typname", str_val(comp_local)),
				("typnamespace", int_val(schema_oid(comp_schema, user_schemas))),
				("typowner", int_val(10)),
				("typlen", int_val(-1)),
				("typbyval", bool_val(false)),
				("typtype", str_val("c")),
				("typcategory", str_val("C")),
				("typispreferred", bool_val(false)),
				("typisdefined", bool_val(true)),
				("typdelim", str_val(",")),
				("typrelid", int_val(i64::from(composite_relation_oid(composite.id)))),
				("typelem", int_val(0)),
				("typarray", int_val(0)),
				("typinput", str_val("record_in")),
				("typoutput", str_val("record_out")),
				("typreceive", str_val("record_recv")),
				("typsend", str_val("record_send")),
				("typalign", str_val("d")),
				("typstorage", str_val("x")),
				("typnotnull", bool_val(false)),
				("typbasetype", int_val(0)),
				("typtypmod", int_val(-1)),
				("typndims", int_val(0)),
				("typcollation", int_val(0)),
				("typdefaultbin", null_val()),
				("typdefault", null_val()),
				("typacl", null_val()),
			])
		}))
		.collect();
	Some(rows)
}

#[inline(never)]
fn pg_class_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		user_sequences,
		composites,
		user_schemas,
		..
	} = *ctx;
	let mut rows = Vec::new();

	// Built-in pg_catalog relations
	let pg_catalog_tables = [
		(1247, "pg_type", 11, 'r', 28),
		(1259, "pg_class", 11, 'r', 33),
		(2615, "pg_namespace", 11, 'r', 4),
		(1249, "pg_attribute", 11, 'r', 25),
		(2601, "pg_am", 11, 'r', 4),
		(1262, "pg_database", 11, 'r', 14),
		(1255, "pg_proc", 11, 'r', 30),
		(2610, "pg_index", 11, 'r', 20),
		(2616, "pg_settings", 11, 'r', 17),
		(2842, "pg_roles", 11, 'r', 13),
		(2843, "pg_user", 11, 'r', 9),
		(3541, "pg_range", 11, 'r', 7),
		(3501, "pg_enum", 11, 'r', 4),
		(2609, "pg_description", 11, 'r', 4),
		(2606, "pg_constraint", 11, 'r', 25),
		(2328, "pg_foreign_data_wrapper", 11, 'r', 7),
		(1417, "pg_foreign_server", 11, 'r', 8),
		(3456, "pg_collation", 11, 'r', 11),
		(2608, "pg_depend", 11, 'r', 7),
		(2224, "pg_sequence", 11, 'r', 8),
		(1213, "pg_tablespace", 11, 'r', 5),
		(2620, "pg_trigger", 11, 'r', 19),
		(1261, "pg_auth_members", 11, 'r', 7),
		(2605, "pg_cast", 11, 'r', 6),
		(2617, "pg_operator", 11, 'r', 15),
	];
	// The relations the catalog serves besides, numbered after the information-schema
	// views.
	let served = [
		(11101, "pg_sequences", 'v'),
		(11102, "pg_attrdef", 'r'),
		(11103, "pg_opclass", 'r'),
		(11104, "pg_policies", 'v'),
		(11105, "pg_stat_user_indexes", 'v'),
		(11106, "pg_views", 'v'),
		(11107, "pg_extension", 'r'),
		(11108, "pg_language", 'r'),
		(11109, "pg_matviews", 'v'),
		(11110, "pg_tables", 'v'),
		(11111, "pg_indexes", 'v'),
		(11112, "pg_stat_activity", 'v'),
		(11113, "pg_prepared_statements", 'v'),
	]
	.map(|(oid, name, kind)| {
		let natts = get_system_table_schema(Some("pg_catalog"), name)
			.map_or(0, |table| table.columns.len() as i64);
		(oid, name, 11, kind, natts)
	});
	let pg_catalog_tables = pg_catalog_tables.into_iter().chain(served);

	for (oid, tname, nsp, kind, natts) in pg_catalog_tables {
		rows.push(row(vec![
			("oid", int_val(oid)),
			("relname", str_val(tname)),
			("relnamespace", int_val(nsp)),
			("reltype", int_val(0)),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(0)),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(false)),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			("relkind", str_val(kind.to_string())),
			("relnatts", int_val(natts)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(false)),
			("relforcerowsecurity", bool_val(false)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("d")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", null_val()),
			("reloptions", null_val()),
			("relpartbound", null_val()),
		]));
	}

	// Built-in information_schema views
	let attribute_count = |name: &str| {
		get_system_table_schema(Some("information_schema"), name)
			.map_or(0, |table| table.columns.len() as i64)
	};
	let info_schema_views = [
		(11001, "tables", 11000, 'v', 12),
		(11002, "columns", 11000, 'v', 44),
		(11003, "schemata", 11000, 'v', 7),
		(11004, "views", 11000, 'v', 10),
		(11005, "sequences", 11000, 'v', attribute_count("sequences")),
		(11006, "table_constraints", 11000, 'v', attribute_count("table_constraints")),
		(11007, "constraint_column_usage", 11000, 'v', attribute_count("constraint_column_usage")),
		(11008, "key_column_usage", 11000, 'v', attribute_count("key_column_usage")),
		(11009, "referential_constraints", 11000, 'v', attribute_count("referential_constraints")),
		(11010, "check_constraints", 11000, 'v', attribute_count("check_constraints")),
	];

	for (oid, tname, nsp, kind, natts) in info_schema_views {
		rows.push(row(vec![
			("oid", int_val(oid)),
			("relname", str_val(tname)),
			("relnamespace", int_val(nsp)),
			("reltype", int_val(0)),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(0)),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(false)),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			("relkind", str_val(kind.to_string())),
			("relnatts", int_val(natts)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(false)),
			("relforcerowsecurity", bool_val(false)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("d")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", null_val()),
			("reloptions", null_val()),
			("relpartbound", null_val()),
		]));
	}

	let indexes = user_indexes(user_tables);

	// Dynamic user tables
	for (idx, ut) in user_tables.iter().enumerate() {
		let oid = 16384 + idx as i64;
		let (rel_schema, rel_name) = relation_display(ut);
		rows.push(row(vec![
			("oid", int_val(oid)),
			("relname", str_val(rel_name)),
			("relnamespace", int_val(schema_oid(rel_schema, user_schemas))),
			("reltype", int_val(TABLE_TYPE_OID_BASE + idx as i64)),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(0)),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(indexes.iter().any(|index| index.table_oid == oid))),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			(
				"relkind",
				str_val(match ut.kind() {
					super::RelationKind::MaterializedView => "m",
					super::RelationKind::View => "v",
					super::RelationKind::Table => "r",
				}),
			),
			("relnatts", int_val(ut.columns.len() as i64)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(ut.security.rls_enabled)),
			("relforcerowsecurity", bool_val(ut.security.rls_forced)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("d")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", ut.security.format_pg_acl().map_or_else(null_val, str_val)),
			("reloptions", null_val()),
			("relpartbound", null_val()),
		]));
	}

	// The relation of each composite type, which its `pg_type.typrelid` names.
	for composite in composites {
		rows.push(row(vec![
			("oid", int_val(i64::from(composite_relation_oid(composite.id)))),
			("relname", str_val(crate::type_name::pg_type_name(&composite.name))),
			("relnamespace", int_val(2200)),
			("reltype", int_val(i64::from(composite_type_oid(composite.id)))),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(0)),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(false)),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			("relkind", str_val("c")),
			("relnatts", int_val(composite.fields.len() as i64)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(false)),
			("relforcerowsecurity", bool_val(false)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("n")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", null_val()),
			("reloptions", null_val()),
			("relpartbound", null_val()),
		]));
	}

	// Index relations of the user tables
	for index in &indexes {
		let owner_table = usize::try_from(index.table_oid - oid_of_table(0))
			.ok()
			.and_then(|pos| user_tables.get(pos));
		let nsp_oid =
			owner_table.map(|ut| schema_oid(relation_display(ut).0, user_schemas)).unwrap_or(2200);
		let reloptions = owner_table
			.and_then(|ut| ut.index_meta.get(&index.name))
			.filter(|m| !m.options.is_empty())
			.map_or_else(null_val, |m| str_array(&m.options));
		rows.push(row(vec![
			("oid", int_val(index.oid)),
			("relname", str_val(&index.name)),
			("relnamespace", int_val(nsp_oid)),
			("reltype", int_val(0)),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(index_relam(user_tables, index))),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(false)),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			("relkind", str_val("i")),
			("relnatts", int_val(index.attnums.len() as i64)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(false)),
			("relforcerowsecurity", bool_val(false)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("n")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", null_val()),
			("reloptions", reloptions),
			("relpartbound", null_val()),
		]));
	}

	// The sequence relations of the serial columns and standalone user sequences.
	let col_seqs = drawn_sequences(user_tables);
	let col_seq_count = col_seqs.len();
	for (position, (seq_schema, sequence)) in col_seqs.into_iter().enumerate() {
		rows.push(row(vec![
			("oid", int_val(SEQUENCE_OID_BASE + position as i64)),
			("relname", str_val(sequence)),
			("relnamespace", int_val(schema_oid(seq_schema, user_schemas))),
			("reltype", int_val(0)),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(0)),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(false)),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			("relkind", str_val("S")),
			("relnatts", int_val(3)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(false)),
			("relforcerowsecurity", bool_val(false)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("n")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", null_val()),
			("reloptions", null_val()),
			("relpartbound", null_val()),
		]));
	}
	for (position, seq) in user_sequences.iter().enumerate() {
		let local = seq.name.split_once('.').map_or(seq.name.as_str(), |(_, r)| r);
		rows.push(row(vec![
			("oid", int_val(SEQUENCE_OID_BASE + (col_seq_count + position) as i64)),
			("relname", str_val(local)),
			("relnamespace", int_val(schema_oid(&seq.schema, user_schemas))),
			("reltype", int_val(0)),
			("reloftype", int_val(0)),
			("relowner", int_val(10)),
			("relam", int_val(0)),
			("relfilenode", int_val(0)),
			("reltablespace", int_val(0)),
			("relpages", int_val(0)),
			("reltuples", float_val(0.0)),
			("relallvisible", int_val(0)),
			("reltoastrelid", int_val(0)),
			("relhasindex", bool_val(false)),
			("relisshared", bool_val(false)),
			("relpersistence", str_val("p")),
			("relkind", str_val("S")),
			("relnatts", int_val(3)),
			("relchecks", int_val(0)),
			("relhasrules", bool_val(false)),
			("relhastriggers", bool_val(false)),
			("relhassubclass", bool_val(false)),
			("relrowsecurity", bool_val(false)),
			("relforcerowsecurity", bool_val(false)),
			("relispopulated", bool_val(true)),
			("relreplident", str_val("n")),
			("relispartitioned", bool_val(false)),
			("relispartition", bool_val(false)),
			("relrewrite", int_val(0)),
			("relfrozenxid", int_val(0)),
			("relminmxid", int_val(0)),
			("relacl", null_val()),
			("reloptions", null_val()),
			("relpartbound", null_val()),
		]));
	}

	Some(rows)
}

#[inline(never)]
fn pg_attribute_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		user_enums,
		domains,
		composites,
		..
	} = *ctx;
	let mut rows = Vec::new();

	// Populate attributes for dynamic user tables
	for (t_idx, ut) in user_tables.iter().enumerate() {
		let relid = 16384 + t_idx as i64;
		let (table_schema, _) = relation_display(ut);
		for (col_idx, col) in ut.columns.iter().enumerate() {
			// A column declared with a SQL type has that type and its modifier.
			let reported = col.declared.as_ref().and_then(pg_reported_type);
			// A domain column reports the domain's OID here, and its base type's length.
			let base_oid = match &reported {
				Some(reported) => i64::from(reported.oid),
				None => attribute_type_oid(col.data_type.as_deref().unwrap_or("text")),
			};
			let atttypid = enum_attribute_oid(col.enum_held.as_ref(), user_enums)
				.or_else(|| domain_attribute_oid(col.domain.as_deref(), domains))
				.or_else(|| composite_attribute_oid(col.composite.as_deref(), composites))
				.unwrap_or(base_oid);
			let atttypmod = match &reported {
				Some(reported) if atttypid == base_oid => i64::from(reported.typmod),
				Some(_) | None => -1,
			};
			let attlen = attribute_len(base_oid);
			// PostgreSQL records the declared dimensions of an array column, which Drizzle
			// reads to tell `text[]` from `text` and `my_enum[]` from `my_enum`.
			let attndims = if let Some(declared) = &col.declared
				&& !declared.array_dimensions().is_empty()
			{
				i64::try_from(declared.array_dimensions().len()).unwrap_or(1)
			} else if matches!(
				col.enum_held.as_ref().map(|e| e.shape),
				Some(crate::catalog::EnumShape::Array)
			) {
				1
			} else {
				i64::from(matches!(
					crate::SqlType::from_name(col.data_type.as_deref().unwrap_or("text")),
					crate::SqlType::Array(_)
				))
			};
			rows.push(row(vec![
				("attrelid", int_val(relid)),
				("attname", str_val(&col.name)),
				("atttypid", int_val(atttypid)),
				("attstattarget", int_val(-1)),
				("attlen", int_val(attlen)),
				("attnum", int_val((col_idx + 1) as i64)),
				("attndims", int_val(attndims)),
				("attcacheoff", int_val(-1)),
				("atttypmod", int_val(atttypmod)),
				("attbyval", bool_val(attlen > 0)),
				("attstorage", str_val("p")),
				("attalign", str_val("i")),
				("attnotnull", bool_val(!col.is_nullable)),
				(
					"atthasdef",
					bool_val(
						column_default_text(table_schema, col, user_enums).is_some()
							|| col
								.generated
								.as_ref()
								.is_some_and(|g| g.mode.is_generated() && g.expression.is_some()),
					),
				),
				("atthasmissing", bool_val(false)),
				(
					"attidentity",
					str_val(col.generated.as_ref().map_or("", |g| g.mode.pg_attidentity())),
				),
				(
					"attgenerated",
					str_val(col.generated.as_ref().map_or("", |g| g.mode.pg_attgenerated())),
				),
				("attisdropped", bool_val(false)),
				("attislocal", bool_val(true)),
				("attinhcount", int_val(0)),
				(
					"attcollation",
					int_val(
						col.collation
							.as_deref()
							.and_then(crate::collation::pg_collation_oid)
							.unwrap_or(0),
					),
				),
				("attacl", null_val()),
				("attoptions", null_val()),
				("attfdwoptions", null_val()),
				("attmissingval", null_val()),
			]));
		}
	}

	// The fields of each composite type, as the attributes of its relation.
	for composite in composites {
		let relid = i64::from(composite_relation_oid(composite.id));
		for (index, (field, kind)) in composite.fields.iter().enumerate() {
			// An attribute declared with a SQL type has that type and its modifier; an
			// attribute of an enum, a domain or a composite type has the OID of that type.
			let reported = composite.declared_type(field).and_then(pg_reported_type);
			let base_oid = match &reported {
				Some(reported) => i64::from(reported.oid),
				None => attribute_type_oid(kind_type_name(kind).as_deref().unwrap_or("text")),
			};
			let named = attribute_named_type(kind);
			let atttypid = named_enum_oid(named, user_enums)
				.or_else(|| domain_attribute_oid(named, domains))
				.or_else(|| composite_attribute_oid(named, composites))
				.unwrap_or(base_oid);
			let atttypmod = match &reported {
				Some(reported) if atttypid == base_oid => i64::from(reported.typmod),
				Some(_) | None => -1,
			};
			let attlen = attribute_len(base_oid);
			rows.push(row(vec![
				("attrelid", int_val(relid)),
				("attname", str_val(field)),
				("atttypid", int_val(atttypid)),
				("attstattarget", int_val(-1)),
				("attlen", int_val(attlen)),
				("attnum", int_val((index + 1) as i64)),
				("attndims", int_val(0)),
				("attcacheoff", int_val(-1)),
				("atttypmod", int_val(atttypmod)),
				("attbyval", bool_val(attlen > 0)),
				("attstorage", str_val("p")),
				("attalign", str_val("i")),
				("attnotnull", bool_val(false)),
				("atthasdef", bool_val(false)),
				("atthasmissing", bool_val(false)),
				("attidentity", str_val("")),
				("attgenerated", str_val("")),
				("attisdropped", bool_val(false)),
				("attislocal", bool_val(true)),
				("attinhcount", int_val(0)),
				("attcollation", int_val(0)),
				("attacl", null_val()),
				("attoptions", null_val()),
				("attfdwoptions", null_val()),
				("attmissingval", null_val()),
			]));
		}
	}

	Some(rows)
}

// Each setting is listed at the value a connection starts with: a statement is planned
// without the session's settings, so what a session changed is read with `SHOW`. A
// transaction runs as a snapshot unless it asks for `serializable`, and PostgreSQL names
// a snapshot `repeatable read`.
#[inline(never)]
fn pg_settings_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let settings = [
		("server_version", "16.0", "Preset", "PostgreSQL version"),
		("server_encoding", "UTF8", "Preset", "Server character set"),
		("client_encoding", "UTF8", "Client", "Client character set"),
		("application_name", "", "Client", "Client application name"),
		("TimeZone", "UTC", "Client", "Session timezone"),
		("DateStyle", "ISO, MDY", "Client", "Date display style"),
		("standard_conforming_strings", "on", "Client", "Literal backslash interpretation"),
		("integer_datetimes", "on", "Preset", "64-bit integer datetimes"),
		("extra_float_digits", "1", "Client", "Extra precision for floating point numbers"),
		("bytea_output", "hex", "Client", "Bytea output format"),
		("search_path", "\"$user\", public", "Client", "Schema search path"),
		("default_transaction_read_only", "off", "Client", "Read-only transaction mode"),
		(
			"default_transaction_isolation",
			"repeatable read",
			"Client",
			"Default isolation level of a transaction",
		),
		("transaction_read_only", "off", "Client", "Read-only mode of the transaction"),
		(
			"default_transaction_deferrable",
			"off",
			"Client",
			"Default deferrable mode of a transaction",
		),
		("transaction_deferrable", "off", "Client", "Deferrable mode of the transaction"),
		("transaction_isolation", "repeatable read", "Client", "Transaction isolation level"),
		("max_connections", "100", "Preset", "Maximum client connections"),
		("block_size", "8192", "Preset", "Disk block size in bytes"),
		("segment_size", "131072", "Preset", "Disk segment size in blocks"),
		("wal_block_size", "8192", "Preset", "WAL disk block size in bytes"),
		("session_replication_role", "origin", "Client", "Replication trigger role"),
		("check_function_bodies", "on", "Client", "Function body validation"),
		("default_tablespace", "", "Client", "Default tablespace"),
	];

	let rows = settings
		.iter()
		.map(|&(name, val, cat, desc)| {
			row(vec![
				("name", str_val(name)),
				("setting", str_val(val)),
				("unit", null_val()),
				("category", str_val(cat)),
				("short_desc", str_val(desc)),
				("extra_desc", null_val()),
				("context", str_val("user")),
				("vartype", str_val("string")),
				("source", str_val("default")),
				("min_val", null_val()),
				("max_val", null_val()),
				("enumvals", null_val()),
				("boot_val", str_val(val)),
				("reset_val", str_val(val)),
				("sourcefile", null_val()),
				("sourceline", null_val()),
				("pending_restart", bool_val(false)),
			])
		})
		.collect();
	Some(rows)
}

#[inline(never)]
fn pg_proc_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let procs = [
		(10001, "version", 25, 0),
		(10002, "current_schema", 25, 0),
		(10003, "current_schemas", 1009, 1),
		(10004, "current_database", 25, 0),
		(10005, "current_setting", 25, 1),
		(10006, "current_user", 25, 0),
		(10007, "session_user", 25, 0),
		(10008, "user", 25, 0),
		(10009, "pg_backend_pid", 23, 0),
		(10010, "pg_is_in_recovery", 16, 0),
		(10011, "pg_typeof", 25, 1),
		(10012, "pg_get_userbyid", 25, 1),
		(10013, "format_type", 25, 2),
		(10014, "pg_table_is_visible", 16, 1),
		(10015, "pg_type_is_visible", 16, 1),
		(10016, "pg_function_is_visible", 16, 1),
		(10017, "obj_description", 25, 2),
		(10018, "col_description", 25, 2),
		(10019, "shobj_description", 25, 2),
		(10020, "pg_get_expr", 25, 2),
		(10021, "pg_relation_size", 20, 1),
		(10022, "pg_total_relation_size", 20, 1),
		(10023, "has_schema_privilege", 16, 2),
		(10024, "pg_tablespace_location", 25, 1),
		(10024, "has_table_privilege", 16, 2),
		(10025, "has_database_privilege", 16, 2),
		(10026, "has_column_privilege", 16, 3),
		(2288, "pg_size_pretty", 25, 1),
		(3494, "to_regclass", 2205, 1),
		(3495, "to_regtype", 2206, 1),
		(1641, "pg_get_viewdef", 25, 1),
		(2162, "pg_get_function_arguments", 25, 1),
		(2165, "pg_get_function_result", 25, 1),
		(2171, "pg_cancel_backend", 16, 1),
		(2096, "pg_terminate_backend", 16, 1),
		(2147, "count", 20, 1),
		(2108, "sum", 1700, 1),
		(2101, "avg", 1700, 1),
		(2132, "min", 2283, 1),
		(2116, "max", 2283, 1),
		(870, "lower", 25, 1),
		(871, "upper", 25, 1),
		(1381, "length", 23, 1),
		(3058, "concat", 25, 1),
		(2111, "coalesce", 2283, 2),
		(1299, "now", 1184, 0),
	];

	let rows = procs
		.iter()
		.map(|&(oid, name, rettype, nargs)| {
			row(vec![
				("oid", int_val(oid)),
				("proname", str_val(name)),
				("pronamespace", int_val(11)),
				("proowner", int_val(10)),
				("prolang", int_val(12)),
				("procost", float_val(1.0)),
				("prorows", float_val(0.0)),
				("provariadic", int_val(0)),
				("prosupport", int_val(0)),
				("prokind", str_val("f")),
				("prosecdef", bool_val(false)),
				("proleakproof", bool_val(false)),
				("proisstrict", bool_val(false)),
				("proretset", bool_val(false)),
				("provolatile", str_val("s")),
				("proparallel", str_val("s")),
				("pronargs", int_val(nargs)),
				("pronargdefaults", int_val(0)),
				("prorettype", int_val(rettype)),
				("proargtypes", str_val("")),
				("proallargtypes", null_val()),
				("proargmodes", null_val()),
				("proargnames", null_val()),
				("proargdefaults", null_val()),
				("protrftypes", null_val()),
				("prosrc", str_val(name)),
				("probin", null_val()),
				("prosqlbody", null_val()),
				("proconfig", null_val()),
				("proacl", null_val()),
			])
		})
		.collect();
	Some(rows)
}

#[inline(never)]
fn pg_range_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	Some(vec![
		row(vec![
			("rngtypid", int_val(3904)),
			("rngsubtype", int_val(23)),
			("rngmultitypid", int_val(0)),
			("rngcollation", int_val(0)),
			("rngsubopc", int_val(0)),
			("rngcanonical", int_val(0)),
			("rngsubdiff", int_val(0)),
		]),
		row(vec![
			("rngtypid", int_val(3906)),
			("rngsubtype", int_val(1700)),
			("rngmultitypid", int_val(0)),
			("rngcollation", int_val(0)),
			("rngsubopc", int_val(0)),
			("rngcanonical", int_val(0)),
			("rngsubdiff", int_val(0)),
		]),
		row(vec![
			("rngtypid", int_val(3908)),
			("rngsubtype", int_val(1114)),
			("rngmultitypid", int_val(0)),
			("rngcollation", int_val(0)),
			("rngsubopc", int_val(0)),
			("rngcanonical", int_val(0)),
			("rngsubdiff", int_val(0)),
		]),
		row(vec![
			("rngtypid", int_val(3910)),
			("rngsubtype", int_val(1184)),
			("rngmultitypid", int_val(0)),
			("rngcollation", int_val(0)),
			("rngsubopc", int_val(0)),
			("rngcanonical", int_val(0)),
			("rngsubdiff", int_val(0)),
		]),
		row(vec![
			("rngtypid", int_val(3912)),
			("rngsubtype", int_val(1082)),
			("rngmultitypid", int_val(0)),
			("rngcollation", int_val(0)),
			("rngsubopc", int_val(0)),
			("rngcanonical", int_val(0)),
			("rngsubdiff", int_val(0)),
		]),
		row(vec![
			("rngtypid", int_val(3926)),
			("rngsubtype", int_val(20)),
			("rngmultitypid", int_val(0)),
			("rngcollation", int_val(0)),
			("rngsubopc", int_val(0)),
			("rngcanonical", int_val(0)),
			("rngsubdiff", int_val(0)),
		]),
	])
}

#[inline(never)]
fn pg_collation_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	Some(vec![
		row(vec![
			("oid", int_val(100)),
			("collname", str_val("default")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("c")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(-1)),
			("collcollate", str_val("default")),
			("collctype", str_val("default")),
			("colliculocale", null_val()),
			("collversion", null_val()),
		]),
		row(vec![
			("oid", int_val(950)),
			("collname", str_val("C")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("c")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(-1)),
			("collcollate", str_val("C")),
			("collctype", str_val("C")),
			("colliculocale", null_val()),
			("collversion", null_val()),
		]),
		row(vec![
			("oid", int_val(951)),
			("collname", str_val("POSIX")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("c")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(-1)),
			("collcollate", str_val("POSIX")),
			("collctype", str_val("POSIX")),
			("colliculocale", null_val()),
			("collversion", null_val()),
		]),
		row(vec![
			("oid", int_val(952)),
			("collname", str_val("ucs_basic")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("c")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(6)),
			("collcollate", str_val("C")),
			("collctype", str_val("C")),
			("colliculocale", null_val()),
			("collversion", null_val()),
		]),
		row(vec![
			("oid", int_val(962)),
			("collname", str_val("C.UTF-8")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("c")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(6)),
			("collcollate", str_val("C.UTF-8")),
			("collctype", str_val("C.UTF-8")),
			("colliculocale", null_val()),
			("collversion", null_val()),
		]),
		row(vec![
			("oid", int_val(963)),
			("collname", str_val("und-x-icu")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("i")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(-1)),
			("collcollate", null_val()),
			("collctype", null_val()),
			("colliculocale", str_val("und")),
			("collversion", str_val("1")),
		]),
		row(vec![
			("oid", int_val(964)),
			("collname", str_val("en-US-x-icu")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("i")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(-1)),
			("collcollate", null_val()),
			("collctype", null_val()),
			("colliculocale", str_val("en-US")),
			("collversion", str_val("1")),
		]),
		row(vec![
			("oid", int_val(965)),
			("collname", str_val("en_US.UTF-8")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("i")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(6)),
			("collcollate", str_val("en_US.UTF-8")),
			("collctype", str_val("en_US.UTF-8")),
			("colliculocale", str_val("en-US")),
			("collversion", str_val("1")),
		]),
		row(vec![
			("oid", int_val(968)),
			("collname", str_val("en_US")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("i")),
			("collisdeterministic", bool_val(true)),
			("collencoding", int_val(6)),
			("collcollate", str_val("en_US")),
			("collctype", str_val("en_US")),
			("colliculocale", str_val("en-US")),
			("collversion", str_val("1")),
		]),
		row(vec![
			("oid", int_val(966)),
			("collname", str_val("und-u-ks-level1")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("i")),
			("collisdeterministic", bool_val(false)),
			("collencoding", int_val(-1)),
			("collcollate", null_val()),
			("collctype", null_val()),
			("colliculocale", str_val("und-u-ks-level1")),
			("collversion", str_val("1")),
		]),
		row(vec![
			("oid", int_val(967)),
			("collname", str_val("und-u-ks-level2")),
			("collnamespace", int_val(11)),
			("collowner", int_val(10)),
			("collprovider", str_val("i")),
			("collisdeterministic", bool_val(false)),
			("collencoding", int_val(-1)),
			("collcollate", null_val()),
			("collctype", null_val()),
			("colliculocale", str_val("und-u-ks-level2")),
			("collversion", str_val("1")),
		]),
	])
}

#[inline(never)]
fn pg_index_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	let extra_opclasses = custom_opclasses(user_tables);
	Some(
		user_indexes(user_tables)
			.into_iter()
			.map(|index| {
				let natts = index.attnums.len() as i64;
				let meta = usize::try_from(index.table_oid - oid_of_table(0))
					.ok()
					.and_then(|pos| user_tables.get(pos))
					.and_then(|t| t.index_meta.get(&index.name));
				let indoption: Vec<i64> = match meta {
					Some(m) if m.column_options.len() == index.attnums.len() => {
						m.column_options.clone()
					}
					_ => vec![0; index.attnums.len()],
				};
				let indexprs_val = if let Some(m) = meta
					&& m.key_sql.iter().any(|s| !s.is_empty())
				{
					let rendered: Vec<&str> =
						m.key_sql.iter().filter(|s| !s.is_empty()).map(String::as_str).collect();
					str_val(rendered.join(", "))
				} else if index.key_exprs.iter().any(Option::is_some) {
					let rendered: Vec<&str> =
						index.key_exprs.iter().filter_map(|e| e.as_deref()).collect();
					str_val(rendered.join(", "))
				} else {
					null_val()
				};
				let indpred_val = meta
					.and_then(|m| m.where_sql.as_deref())
					.or(index.predicate.as_deref())
					.map_or_else(null_val, str_val);
				row(vec![
					("indexrelid", int_val(index.oid)),
					("indrelid", int_val(index.table_oid)),
					("indnatts", int_val(natts)),
					("indnkeyatts", int_val(natts)),
					("indisunique", bool_val(index.unique)),
					("indisprimary", bool_val(index.primary)),
					("indisexclusion", bool_val(false)),
					("indimmediate", bool_val(true)),
					("indisclustered", bool_val(false)),
					("indisvalid", bool_val(true)),
					("indcheckxmin", bool_val(false)),
					("indisready", bool_val(true)),
					("indislive", bool_val(true)),
					("indisreplident", bool_val(false)),
					("indkey", int_array(&index.attnums)),
					("indcollation", null_val()),
					(
						"indclass",
						int_array(&index_opclasses(user_tables, &index, &extra_opclasses)),
					),
					("indoption", int_array(&indoption)),
					("indexprs", indexprs_val),
					("indpred", indpred_val),
				])
			})
			.collect(),
	)
}

#[inline(never)]
fn pg_constraint_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		user_schemas,
		..
	} = *ctx;
	Some(
		user_constraints(user_tables)
			.into_iter()
			.map(|constraint| {
				let foreign = constraint.kind == 'f';
				let nsp_oid = usize::try_from(constraint.table_oid - oid_of_table(0))
					.ok()
					.and_then(|pos| user_tables.get(pos))
					.map(|ut| schema_oid(relation_display(ut).0, user_schemas))
					.unwrap_or(2200);
				row(vec![
					("oid", int_val(constraint.oid)),
					("conname", str_val(&constraint.name)),
					("connamespace", int_val(nsp_oid)),
					("contype", str_val(constraint.kind.to_string())),
					("condeferrable", bool_val(constraint.deferrable)),
					("condeferred", bool_val(constraint.initially_deferred)),
					("convalidated", bool_val(true)),
					("conrelid", int_val(constraint.table_oid)),
					("contypid", int_val(0)),
					("conindid", int_val(constraint.index_oid)),
					("conparentid", int_val(0)),
					("confrelid", int_val(constraint.referenced_table_oid)),
					(
						"confupdtype",
						str_val(if foreign {
							constraint.on_update.pg_code().to_string()
						} else {
							" ".to_owned()
						}),
					),
					(
						"confdeltype",
						str_val(if foreign {
							constraint.on_delete.pg_code().to_string()
						} else {
							" ".to_owned()
						}),
					),
					(
						"confmatchtype",
						str_val(if foreign {
							"s"
						} else {
							" "
						}),
					),
					("conislocal", bool_val(true)),
					("coninhcount", int_val(0)),
					("connoinherit", bool_val(true)),
					("conkey", int_array(&constraint.attnums)),
					(
						"confkey",
						if foreign {
							int_array(&constraint.referenced_attnums)
						} else {
							null_val()
						},
					),
					("conpfeqop", null_val()),
					("conppeqop", null_val()),
					("conffeqop", null_val()),
					("conexclop", null_val()),
					("conbin", null_val()),
				])
			})
			.collect(),
	)
}

// One sequence per serial, identity, or auto-increment column plus standalone user
// sequences.
#[inline(never)]
fn pg_sequences_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		column_sequence_meta,
		user_sequences,
		..
	} = *ctx;
	let mut out: Vec<LogicalExpr> = drawn_sequence_columns(user_tables)
		.into_iter()
		.map(|(schema, sequence, col)| {
			let p = column_sequence_params(col, column_sequence_meta);
			row(vec![
				("schemaname", str_val(schema)),
				("sequencename", str_val(sequence)),
				("sequenceowner", str_val("root")),
				("data_type", str_val(p.data_type)),
				("start_value", int_val(p.start)),
				("min_value", int_val(p.min_value)),
				("max_value", int_val(p.max_value)),
				("increment_by", int_val(p.increment)),
				("cycle", bool_val(p.cycle)),
				("cache_size", int_val(p.cache)),
				("last_value", null_val()),
			])
		})
		.collect();
	for seq in user_sequences {
		let local = seq.name.split_once('.').map_or(seq.name.as_str(), |(_, r)| r);
		out.push(row(vec![
			("schemaname", str_val(&seq.schema)),
			("sequencename", str_val(local)),
			("sequenceowner", str_val("root")),
			("data_type", str_val(&seq.data_type)),
			("start_value", int_val(seq.start)),
			("min_value", int_val(seq.min_value)),
			("max_value", int_val(seq.max_value)),
			("increment_by", int_val(seq.increment)),
			("cycle", bool_val(seq.cycle)),
			("cache_size", int_val(seq.cache)),
			("last_value", null_val()),
		]));
	}
	Some(out)
}

#[inline(never)]
fn information_schema_sequences_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		column_sequence_meta,
		user_sequences,
		database,
		..
	} = *ctx;
	let mut out: Vec<LogicalExpr> = drawn_sequence_columns(user_tables)
		.into_iter()
		.map(|(schema, sequence, col)| {
			let p = column_sequence_params(col, column_sequence_meta);
			row(vec![
				("sequence_catalog", str_val(database)),
				("sequence_schema", str_val(schema)),
				("sequence_name", str_val(sequence)),
				("data_type", str_val(p.data_type)),
				("numeric_precision", int_val(p.precision)),
				("numeric_precision_radix", int_val(2)),
				("numeric_scale", int_val(0)),
				("start_value", str_val(p.start.to_string())),
				("minimum_value", str_val(p.min_value.to_string())),
				("maximum_value", str_val(p.max_value.to_string())),
				("increment", str_val(p.increment.to_string())),
				(
					"cycle_option",
					str_val(if p.cycle {
						"YES"
					} else {
						"NO"
					}),
				),
			])
		})
		.collect();
	for seq in user_sequences {
		let local = seq.name.split_once('.').map_or(seq.name.as_str(), |(_, r)| r);
		let precision = match seq.data_type.as_str() {
			"smallint" => 16,
			"integer" => 32,
			_ => 64,
		};
		out.push(row(vec![
			("sequence_catalog", str_val(database)),
			("sequence_schema", str_val(&seq.schema)),
			("sequence_name", str_val(local)),
			("data_type", str_val(&seq.data_type)),
			("numeric_precision", int_val(precision)),
			("numeric_precision_radix", int_val(2)),
			("numeric_scale", int_val(0)),
			("start_value", str_val(seq.start.to_string())),
			("minimum_value", str_val(seq.min_value.to_string())),
			("maximum_value", str_val(seq.max_value.to_string())),
			("increment", str_val(seq.increment.to_string())),
			(
				"cycle_option",
				str_val(if seq.cycle {
					"YES"
				} else {
					"NO"
				}),
			),
		]));
	}
	Some(out)
}

// A default for each serial column and for each column that declares a default that is
// printed (see `column_default_text`); identity columns and all other columns have none.
#[inline(never)]
fn pg_attrdef_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		user_enums,
		..
	} = *ctx;
	let declared = user_tables.iter().enumerate().flat_map(|(position, table)| {
		let (table_schema, _) = relation_display(table);
		table.columns.iter().enumerate().filter_map(move |(index, column)| {
			if column.sequence.is_some() {
				return None;
			}
			if let Some(expr) = column
				.generated
				.as_ref()
				.filter(|g| g.mode.is_generated())
				.and_then(|g| g.expression.as_deref())
			{
				return Some((oid_of_table(position), index as i64 + 1, expr.to_owned()));
			}
			let text = column_default_text(table_schema, column, user_enums)?;
			Some((oid_of_table(position), index as i64 + 1, text))
		})
	});
	Some(
		visible_serial_columns(user_tables)
			.into_iter()
			.filter(|column| !column.is_identity)
			.map(|column| {
				(column.table_oid, column.attnum, nextval_default(&column.schema, &column.sequence))
			})
			.chain(declared)
			.enumerate()
			.map(|(i, (table_oid, attnum, text))| {
				row(vec![
					("oid", int_val(ATTRDEF_OID_BASE + i as i64)),
					("adrelid", int_val(table_oid)),
					("adnum", int_val(attnum)),
					("adbin", str_val(text)),
				])
			})
			.collect(),
	)
}

// Built-in operator classes plus any custom opclasses referenced by user indexes.
#[inline(never)]
fn pg_opclass_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	let mut rows: Vec<LogicalExpr> = PG_OPCLASSES
		.iter()
		.map(|&(oid, opcmethod, name, intype, is_default)| {
			row(vec![
				("oid", int_val(oid)),
				("opcmethod", int_val(opcmethod)),
				("opcname", str_val(name)),
				("opcnamespace", int_val(11)),
				("opcowner", int_val(10)),
				("opcfamily", int_val(0)),
				("opcintype", int_val(intype)),
				("opcdefault", bool_val(is_default)),
				("opckeytype", int_val(0)),
			])
		})
		.collect();
	for (pos, (am_oid, name)) in custom_opclasses(user_tables).into_iter().enumerate() {
		rows.push(row(vec![
			("oid", int_val(CUSTOM_OPCLASS_OID_BASE + pos as i64)),
			("opcmethod", int_val(am_oid)),
			("opcname", str_val(name)),
			("opcnamespace", int_val(11)),
			("opcowner", int_val(10)),
			("opcfamily", int_val(0)),
			("opcintype", int_val(25)),
			("opcdefault", bool_val(false)),
			("opckeytype", int_val(0)),
		]));
	}
	Some(rows)
}

// PostgreSQL `pg_policies` view backed by persisted `__sql_metadata` `RlsPolicy` rows.
#[inline(never)]
fn pg_policies_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	let mut rows = Vec::new();
	for ut in user_tables {
		let (rel_schema, rel_name) = relation_display(ut);
		for pol in &ut.security.policies {
			let roles_text = format!(
				"{{{}}}",
				pol.roles
					.iter()
					.map(|r| {
						if r.eq_ignore_ascii_case("PUBLIC") {
							"public".to_owned()
						} else {
							r.clone()
						}
					})
					.collect::<Vec<_>>()
					.join(",")
			);
			rows.push(row(vec![
				("schemaname", str_val(rel_schema)),
				("tablename", str_val(rel_name)),
				("policyname", str_val(&pol.name)),
				(
					"permissive",
					str_val(if pol.permissive {
						"PERMISSIVE"
					} else {
						"RESTRICTIVE"
					}),
				),
				("roles", str_val(roles_text)),
				("cmd", str_val(&pol.command)),
				("qual", pol.using_expr.as_deref().map_or_else(null_val, str_val)),
				("with_check", pol.check_expr.as_deref().map_or_else(null_val, str_val)),
			]));
		}
	}
	Some(rows)
}

// Serial (`deptype = 'a'`) and identity (`deptype = 'i'`) sequence ownership dependencies:
// links each sequence relation in `pg_class` to the owning table column.
#[inline(never)]
fn pg_depend_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	let seqs = drawn_sequences(user_tables);
	let rows = visible_serial_columns(user_tables)
		.into_iter()
		.filter_map(|col| {
			let (seq_schema, seq_name) = match col.sequence.split_once('.') {
				Some((s, n)) if !s.is_empty() && !n.is_empty() => (s, n),
				_ => (col.schema.as_str(), col.sequence.as_str()),
			};
			let seq_pos =
				seqs.iter().position(|(s, name)| *s == seq_schema && *name == seq_name)?;
			Some(row(vec![
				("classid", int_val(PG_CLASS_OID)),
				("objid", int_val(SEQUENCE_OID_BASE + seq_pos as i64)),
				("objsubid", int_val(0)),
				("refclassid", int_val(PG_CLASS_OID)),
				("refobjid", int_val(col.table_oid)),
				("refobjsubid", int_val(col.attnum)),
				(
					"deptype",
					str_val(if col.is_identity {
						"i"
					} else {
						"a"
					}),
				),
			]))
		})
		.collect();
	Some(rows)
}

// One `pg_sequence` row per sequence relation in `pg_class`.
#[inline(never)]
fn pg_sequence_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		column_sequence_meta,
		user_sequences,
		..
	} = *ctx;
	let mut out: Vec<LogicalExpr> = drawn_sequence_columns(user_tables)
		.into_iter()
		.enumerate()
		.map(|(pos, (_, _, col))| {
			let p = column_sequence_params(col, column_sequence_meta);
			row(vec![
				("seqrelid", int_val(SEQUENCE_OID_BASE + pos as i64)),
				("seqtypid", int_val(p.typid)),
				("seqstart", int_val(p.start)),
				("seqincrement", int_val(p.increment)),
				("seqmax", int_val(p.max_value)),
				("seqmin", int_val(p.min_value)),
				("seqcache", int_val(p.cache)),
				("seqcycle", bool_val(p.cycle)),
			])
		})
		.collect();
	// The standalone sequences follow the column sequences, with the oids `pg_class` gives them.
	let col_seq_count = out.len();
	for (position, seq) in user_sequences.iter().enumerate() {
		let typid = match seq.data_type.as_str() {
			"smallint" => 21,
			"integer" => 23,
			_ => 20,
		};
		out.push(row(vec![
			("seqrelid", int_val(SEQUENCE_OID_BASE + (col_seq_count + position) as i64)),
			("seqtypid", int_val(typid)),
			("seqstart", int_val(seq.start)),
			("seqincrement", int_val(seq.increment)),
			("seqmax", int_val(seq.max_value)),
			("seqmin", int_val(seq.min_value)),
			("seqcache", int_val(seq.cache)),
			("seqcycle", bool_val(seq.cycle)),
		]));
	}
	Some(out)
}

// Standard default and global tablespaces.
#[inline(never)]
fn pg_tablespace_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	Some(vec![
		row(vec![
			("oid", int_val(1663)),
			("spcname", str_val("pg_default")),
			("spcowner", int_val(10)),
			("spcacl", null_val()),
			("spcoptions", null_val()),
		]),
		row(vec![
			("oid", int_val(1664)),
			("spcname", str_val("pg_global")),
			("spcowner", int_val(10)),
			("spcacl", null_val()),
			("spcoptions", null_val()),
		]),
	])
}

// Single active backend row for the current connection.
#[inline(never)]
fn pg_stat_activity_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		database,
		..
	} = *ctx;
	let pid = LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Param(Param::from(session_vars::PG_BACKEND_PID.to_owned()))),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(int_val(std::process::id() as i64)),
	};
	let usename = LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Param(Param::from(session_vars::PG_CURRENT_USER.to_owned()))),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(str_val("root")),
	};
	Some(vec![row(vec![
		("datid", int_val(13757)),
		("datname", str_val(database)),
		("pid", pid),
		("leader_pid", null_val()),
		("usesysid", int_val(10)),
		("usename", usename),
		("application_name", str_val("")),
		("client_addr", null_val()),
		("client_hostname", null_val()),
		("client_port", null_val()),
		("backend_start", null_val()),
		("xact_start", null_val()),
		("query_start", null_val()),
		("state_change", null_val()),
		("wait_event_type", null_val()),
		("wait_event", null_val()),
		("state", str_val("active")),
		("backend_xid", null_val()),
		("backend_xmin", null_val()),
		("query_id", null_val()),
		("query", str_val("")),
		("backend_type", str_val("client backend")),
	])])
}

// The languages a function of the catalog is written in: its own (`internal`), C and SQL.
#[inline(never)]
fn pg_language_rows(_ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	Some(
		[(12, "internal", false, false), (13, "c", false, false), (14, "sql", false, true)]
			.into_iter()
			.map(|(oid, name, ispl, trusted)| {
				row(vec![
					("oid", int_val(oid)),
					("lanname", str_val(name)),
					("lanowner", int_val(10)),
					("lanispl", bool_val(ispl)),
					("lanpltrusted", bool_val(trusted)),
					("lanplcallfoid", int_val(0)),
					("laninline", int_val(0)),
					(
						"lanvalidator",
						int_val(if oid == 12 {
							2246
						} else {
							0
						}),
					),
					("lanacl", null_val()),
				])
			})
			.collect(),
	)
}

// A view is a table a `CREATE VIEW` defined, and a materialized view is a view of its own
// kind that `pg_matviews` lists, so the rows are the plain views.
#[inline(never)]
fn pg_views_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	Some(
		user_tables
			.iter()
			.filter(|table| table.kind() == super::RelationKind::View)
			.map(|table| {
				let (schemaname, viewname) = relation_display(table);
				let def = pg_view_definition(table);
				row(vec![
					("schemaname", str_val(schemaname)),
					("viewname", str_val(viewname)),
					("viewowner", str_val("root")),
					("definition", def.map_or_else(null_val, str_val)),
				])
			})
			.collect(),
	)
}

// A materialized view is a view a `CREATE MATERIALIZED VIEW` defined. The engine keeps it
// up to date, so it is always populated, and the query it was defined by is not kept.
#[inline(never)]
fn pg_matviews_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	Some(
		user_tables
			.iter()
			.filter(|table| table.materialized)
			.map(|table| {
				let (schemaname, matviewname) = relation_display(table);
				row(vec![
					("schemaname", str_val(schemaname)),
					("matviewname", str_val(matviewname)),
					("matviewowner", str_val("root")),
					("tablespace", null_val()),
					("hasindexes", bool_val(!table.indexes.is_empty())),
					("ispopulated", bool_val(true)),
					("definition", null_val()),
				])
			})
			.collect(),
	)
}

#[inline(never)]
fn pg_stat_user_indexes_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	Some(
		user_indexes(user_tables)
			.into_iter()
			.filter_map(|index| {
				let position = usize::try_from(index.table_oid - oid_of_table(0)).ok()?;
				let table = user_tables.get(position)?;
				let (schemaname, relname) = relation_display(table);
				Some(row(vec![
					("relid", int_val(index.table_oid)),
					("indexrelid", int_val(index.oid)),
					("schemaname", str_val(schemaname)),
					("relname", str_val(relname)),
					("indexrelname", str_val(&index.name)),
					("idx_scan", int_val(0)),
					("last_idx_scan", null_val()),
					("idx_tup_read", int_val(0)),
					("idx_tup_fetch", int_val(0)),
				]))
			})
			.collect(),
	)
}

#[inline(never)]
fn information_schema_table_constraints_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		..
	} = *ctx;
	Some(
		user_constraints(user_tables)
			.into_iter()
			.filter_map(|constraint| {
				let position = usize::try_from(constraint.table_oid - oid_of_table(0)).ok()?;
				let table = user_tables.get(position)?;
				let (schema, table_name) = relation_display(table);
				let kind = match constraint.kind {
					'p' => "PRIMARY KEY",
					'u' => "UNIQUE",
					'f' => "FOREIGN KEY",
					// The view lists no exclusion constraint.
					'x' => return None,
					_ => "CHECK",
				};
				Some(row(vec![
					("constraint_catalog", str_val(database)),
					("constraint_schema", str_val(schema)),
					("constraint_name", str_val(&constraint.name)),
					("table_catalog", str_val(database)),
					("table_schema", str_val(schema)),
					("table_name", str_val(table_name)),
					("constraint_type", str_val(kind)),
					(
						"is_deferrable",
						str_val(if constraint.deferrable {
							"YES"
						} else {
							"NO"
						}),
					),
					(
						"initially_deferred",
						str_val(if constraint.initially_deferred {
							"YES"
						} else {
							"NO"
						}),
					),
					("enforced", str_val("YES")),
					("nulls_distinct", null_val()),
				]))
			})
			.collect(),
	)
}

// The columns a constraint constrains; for a foreign key, the columns it references.
#[inline(never)]
fn information_schema_constraint_column_usage_rows(
	ctx: &SystemRowsCtx<'_>,
) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		..
	} = *ctx;
	Some(
		user_constraints(user_tables)
			.into_iter()
			.filter(|constraint| constraint.kind != 'x')
			.flat_map(|constraint| {
				let (table_oid, attnums) = if constraint.kind == 'f' {
					(constraint.referenced_table_oid, constraint.referenced_attnums.clone())
				} else {
					(constraint.table_oid, constraint.attnums.clone())
				};
				let name = constraint.name;
				let position = usize::try_from(table_oid - oid_of_table(0)).ok();
				let table = position.and_then(|position| user_tables.get(position));
				attnums.into_iter().filter_map(move |attnum| {
					let table = table?;
					let column = table.columns.get(usize::try_from(attnum - 1).ok()?)?;
					let (schema, table_name) = relation_display(table);
					Some(row(vec![
						("table_catalog", str_val(database)),
						("table_schema", str_val(schema)),
						("table_name", str_val(table_name)),
						("column_name", str_val(&column.name)),
						("constraint_catalog", str_val(database)),
						("constraint_schema", str_val(schema)),
						("constraint_name", str_val(&name)),
					]))
				})
			})
			.collect(),
	)
}

// One row per constrained column of every primary key, unique constraint, and foreign key.
#[inline(never)]
fn information_schema_key_column_usage_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		..
	} = *ctx;
	Some(
		user_constraints(user_tables)
			.into_iter()
			.filter(|constraint| matches!(constraint.kind, 'p' | 'u' | 'f'))
			.flat_map(|constraint| {
				let is_fk = constraint.kind == 'f';
				let name = constraint.name;
				let position = usize::try_from(constraint.table_oid - oid_of_table(0)).ok();
				let table = position.and_then(|pos| user_tables.get(pos));
				constraint.attnums.into_iter().enumerate().filter_map(move |(idx, attnum)| {
					let table = table?;
					let column = table.columns.get(usize::try_from(attnum - 1).ok()?)?;
					let (schema, table_name) = relation_display(table);
					let ordinal = (idx + 1) as i64;
					Some(row(vec![
						("constraint_catalog", str_val(database)),
						("constraint_schema", str_val(schema)),
						("constraint_name", str_val(&name)),
						("table_catalog", str_val(database)),
						("table_schema", str_val(schema)),
						("table_name", str_val(table_name)),
						("column_name", str_val(&column.name)),
						("ordinal_position", int_val(ordinal)),
						(
							"position_in_unique_constraint",
							if is_fk {
								int_val(ordinal)
							} else {
								null_val()
							},
						),
					]))
				})
			})
			.collect(),
	)
}

// One row per foreign key constraint, linking it to the referenced unique/primary key.
#[inline(never)]
fn information_schema_referential_constraints_rows(
	ctx: &SystemRowsCtx<'_>,
) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		..
	} = *ctx;
	let constraints = user_constraints(user_tables);
	let rows = constraints
		.iter()
		.filter(|constraint| constraint.kind == 'f')
		.filter_map(|constraint| {
			let pos = usize::try_from(constraint.table_oid - oid_of_table(0)).ok()?;
			let table = user_tables.get(pos)?;
			let (schema, _) = relation_display(table);
			let ref_pos =
				usize::try_from(constraint.referenced_table_oid - oid_of_table(0)).ok()?;
			let ref_table = user_tables.get(ref_pos)?;
			let (ref_schema, _) = relation_display(ref_table);
			let unique_name = constraints
				.iter()
				.find(|other| {
					matches!(other.kind, 'p' | 'u')
						&& other.table_oid == constraint.referenced_table_oid
						&& ((constraint.index_oid != 0 && other.index_oid == constraint.index_oid)
							|| (constraint.index_oid == 0 && other.kind == 'p'))
				})
				.map(|other| other.name.as_str())
				.unwrap_or("PRIMARY");
			Some(row(vec![
				("constraint_catalog", str_val(database)),
				("constraint_schema", str_val(schema)),
				("constraint_name", str_val(&constraint.name)),
				("unique_constraint_catalog", str_val(database)),
				("unique_constraint_schema", str_val(ref_schema)),
				("unique_constraint_name", str_val(unique_name)),
				("match_option", str_val("NONE")),
				("update_rule", str_val(constraint.on_update.sql())),
				("delete_rule", str_val(constraint.on_delete.sql())),
			]))
		})
		.collect();
	Some(rows)
}

// One row per CHECK constraint.
#[inline(never)]
fn information_schema_check_constraints_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		..
	} = *ctx;
	Some(
		user_constraints(user_tables)
			.into_iter()
			.filter(|constraint| constraint.kind == 'c')
			.filter_map(|constraint| {
				let pos = usize::try_from(constraint.table_oid - oid_of_table(0)).ok()?;
				let table = user_tables.get(pos)?;
				let (schema, _) = relation_display(table);
				let clause = constraint
					.definition
					.strip_prefix("CHECK ")
					.or_else(|| constraint.definition.strip_prefix("check "))
					.unwrap_or(&constraint.definition);
				Some(row(vec![
					("constraint_catalog", str_val(database)),
					("constraint_schema", str_val(schema)),
					("constraint_name", str_val(&constraint.name)),
					("check_clause", str_val(clause)),
				]))
			})
			.collect(),
	)
}

#[inline(never)]
fn pg_enum_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_enums,
		..
	} = *ctx;
	Some(
		user_enums
			.iter()
			.flat_map(|en| {
				en.labels.iter().map(move |label| {
					row(vec![
						(
							"oid",
							int_val(i64::from(crate::descriptor::enum_label_oid(
								en.id,
								label.ident,
							))),
						),
						("enumtypid", int_val(i64::from(crate::descriptor::enum_type_oid(en.id)))),
						(
							"enumsortorder",
							float_val(label.order as f64 / ENUM_SORT_ORDER_UNIT as f64),
						),
						("enumlabel", str_val(&label.label)),
					])
				})
			})
			.collect(),
	)
}

// A row for each comment of a table or of a column; `objsubid` is `0` for a table and the
// position of the column otherwise.
#[inline(never)]
fn pg_description_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		..
	} = *ctx;
	Some(
		object_comments(user_tables)
			.into_iter()
			.map(|comment| {
				row(vec![
					("objoid", int_val(comment.table_oid)),
					("classoid", int_val(PG_CLASS_OID)),
					("objsubid", int_val(comment.subid)),
					("description", str_val(comment.text)),
				])
			})
			.collect(),
	)
}

// information_schema.tables
#[inline(never)]
fn information_schema_tables_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		dialect,
		..
	} = *ctx;
	let in_information_schema =
		|table: &&TableSchema| dialect == SqlDialect::MySql || !table.materialized;
	let mut rows = Vec::new();

	// Built-in pg_catalog relations
	let pg_catalog_names = [
		"pg_type",
		"pg_class",
		"pg_namespace",
		"pg_attribute",
		"pg_am",
		"pg_database",
		"pg_proc",
		"pg_index",
		"pg_settings",
		"pg_roles",
		"pg_user",
		"pg_range",
		"pg_enum",
		"pg_description",
		"pg_constraint",
		"pg_foreign_data_wrapper",
		"pg_foreign_server",
		"pg_collation",
		"pg_depend",
		"pg_sequence",
		"pg_tablespace",
		"pg_stat_activity",
		"pg_prepared_statements",
		"pg_trigger",
		"pg_auth_members",
		"pg_cast",
		"pg_operator",
		"pg_attrdef",
		"pg_extension",
		"pg_language",
		"pg_opclass",
		"pg_policies",
		"pg_sequences",
		"pg_stat_user_indexes",
		"pg_views",
		"pg_matviews",
		"pg_tables",
		"pg_indexes",
	];
	for tname in pg_catalog_names {
		rows.push(row(vec![
			("table_catalog", str_val(database)),
			("table_schema", str_val("pg_catalog")),
			("table_name", str_val(tname)),
			("table_type", str_val("BASE TABLE")),
			("self_referencing_column_name", null_val()),
			("reference_generation", null_val()),
			("user_defined_type_catalog", null_val()),
			("user_defined_type_schema", null_val()),
			("user_defined_type_name", null_val()),
			("is_insertable_into", str_val("NO")),
			("is_typed", str_val("NO")),
			("commit_action", null_val()),
		]));
	}

	// Built-in information_schema views
	for vname in &[
		"tables",
		"columns",
		"schemata",
		"views",
		"sequences",
		"table_constraints",
		"constraint_column_usage",
		"key_column_usage",
		"referential_constraints",
		"check_constraints",
	] {
		rows.push(row(vec![
			("table_catalog", str_val(database)),
			("table_schema", str_val("information_schema")),
			("table_name", str_val(*vname)),
			("table_type", str_val("VIEW")),
			("self_referencing_column_name", null_val()),
			("reference_generation", null_val()),
			("user_defined_type_catalog", null_val()),
			("user_defined_type_schema", null_val()),
			("user_defined_type_name", null_val()),
			("is_insertable_into", str_val("NO")),
			("is_typed", str_val("NO")),
			("commit_action", null_val()),
		]));
	}

	// Dynamic user tables.
	for ut in user_tables.iter().filter(in_information_schema) {
		let (schema_name, table_name) = relation_display(ut);
		rows.push(row(vec![
			("table_catalog", str_val(database)),
			("table_schema", str_val(schema_name)),
			("table_name", str_val(table_name)),
			("table_type", str_val("BASE TABLE")),
			("self_referencing_column_name", null_val()),
			("reference_generation", null_val()),
			("user_defined_type_catalog", null_val()),
			("user_defined_type_schema", null_val()),
			("user_defined_type_name", null_val()),
			("is_insertable_into", str_val("YES")),
			("is_typed", str_val("NO")),
			("commit_action", null_val()),
		]));
	}

	Some(rows)
}

// information_schema.columns
#[inline(never)]
fn information_schema_domains_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		database,
		user_enums,
		domains,
		composites,
		..
	} = *ctx;
	Some(
		domains
			.iter()
			.map(|domain| {
				let base = DomainBase::of(domain, user_enums, domains, composites);
				let reported = base.reported.as_ref();
				let fact = |f: fn(&crate::reported_type::PgReportedType) -> Option<i64>| {
					reported.and_then(f).map_or_else(null_val, int_val)
				};
				row(vec![
					("domain_catalog", str_val(database)),
					("domain_schema", str_val("public")),
					("domain_name", str_val(crate::type_name::pg_type_name(&domain.name))),
					("data_type", str_val(&base.data_type)),
					("character_maximum_length", fact(|r| r.character_maximum_length)),
					("character_octet_length", fact(|r| r.character_octet_length)),
					("character_set_catalog", null_val()),
					("character_set_schema", null_val()),
					("character_set_name", null_val()),
					("collation_catalog", null_val()),
					("collation_schema", null_val()),
					("collation_name", null_val()),
					("numeric_precision", fact(|r| r.numeric_precision)),
					("numeric_precision_radix", fact(|r| r.numeric_precision_radix)),
					("numeric_scale", fact(|r| r.numeric_scale)),
					("datetime_precision", fact(|r| r.datetime_precision)),
					("interval_type", null_val()),
					("interval_precision", null_val()),
					("domain_default", null_val()),
					("udt_catalog", str_val(database)),
					(
						"udt_schema",
						str_val(if base.data_type == "USER-DEFINED" {
							"public"
						} else {
							"pg_catalog"
						}),
					),
					("udt_name", str_val(&base.udt_name)),
					("scope_catalog", null_val()),
					("scope_schema", null_val()),
					("scope_name", null_val()),
					("maximum_cardinality", null_val()),
					("dtd_identifier", str_val("1")),
				])
			})
			.collect(),
	)
}

#[inline(never)]
fn information_schema_columns_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		dialect,
		user_enums,
		..
	} = *ctx;
	let in_information_schema =
		|table: &&TableSchema| dialect == SqlDialect::MySql || !table.materialized;
	let mut rows = Vec::new();

	for ut in user_tables.iter().filter(in_information_schema) {
		let (schema_name, table_name) = relation_display(ut);
		for (col_idx, col) in ut.columns.iter().enumerate() {
			let dt = col.data_type.as_deref().unwrap_or("text");
			let sql_type = crate::SqlType::from_name(dt);
			let mut udt = sql_type.udt_name().unwrap_or_else(|| "text".to_string());
			let (enum_data_type, enum_column_type) =
				enum_column_names(col.enum_held.as_ref(), user_enums, &mut udt);
			if let Some(composite) = &col.composite {
				udt.clone_from(composite);
			}
			// PostgreSQL reports every array column as `ARRAY`; the element is only
			// visible through `udt_name` (`_text`) and `format_type` (`text[]`).
			let dt = if matches!(sql_type, crate::SqlType::Array(_)) {
				"ARRAY"
			} else if col.composite.is_some() {
				"USER-DEFINED"
			} else {
				enum_data_type.unwrap_or(dt)
			};
			let column_type = enum_column_type.unwrap_or_else(|| dt.to_owned());
			let (precision, radix, scale) = match udt.as_str() {
				"int2" => (int_val(16), int_val(2), int_val(0)),
				"int4" => (int_val(32), int_val(2), int_val(0)),
				"int8" => (int_val(64), int_val(2), int_val(0)),
				"float4" => (int_val(24), int_val(2), null_val()),
				"float8" => (int_val(53), int_val(2), null_val()),
				_ => (null_val(), null_val(), null_val()),
			};
			let declared = DeclaredColumnFacts::of(col, dialect);
			let (dt, column_type, udt) = match &declared {
				Some(facts) => (
					facts.data_type.as_str(),
					facts.column_type.clone(),
					facts.udt_name.clone().unwrap_or(udt),
				),
				None => (dt, column_type, udt),
			};
			let fact = |pick: fn(&DeclaredColumnFacts) -> Option<i64>| {
				declared.as_ref().and_then(pick).map_or_else(null_val, int_val)
			};
			let (precision, radix, scale) = match &declared {
				Some(_) => (
					fact(|facts| facts.numeric_precision),
					fact(|facts| facts.numeric_precision_radix),
					fact(|facts| facts.numeric_scale),
				),
				None => (precision, radix, scale),
			};
			rows.push(row(vec![
				("table_catalog", str_val(database)),
				("table_schema", str_val(schema_name)),
				("table_name", str_val(table_name)),
				("column_name", str_val(&col.name)),
				("ordinal_position", int_val((col_idx + 1) as i64)),
				(
					"column_default",
					match dialect {
						SqlDialect::Postgres => column_default_text(schema_name, col, user_enums),
						SqlDialect::MySql => {
							col.sequence.as_deref().map(|seq| nextval_default(schema_name, seq))
						}
					}
					.map_or_else(null_val, str_val),
				),
				(
					"is_nullable",
					str_val(if col.is_nullable {
						"YES"
					} else {
						"NO"
					}),
				),
				("data_type", str_val(dt)),
				("character_maximum_length", fact(|facts| facts.character_maximum_length)),
				("character_octet_length", fact(|facts| facts.character_octet_length)),
				("numeric_precision", precision),
				("numeric_precision_radix", radix),
				("numeric_scale", scale),
				("datetime_precision", fact(|facts| facts.datetime_precision)),
				("interval_type", null_val()),
				("interval_precision", null_val()),
				("character_set_catalog", null_val()),
				("character_set_schema", null_val()),
				("character_set_name", null_val()),
				(
					"collation_catalog",
					col.collation.as_deref().map_or_else(null_val, |_| str_val(database)),
				),
				(
					"collation_schema",
					col.collation.as_deref().map_or_else(null_val, |_| str_val("pg_catalog")),
				),
				("collation_name", col.collation.as_deref().map_or_else(null_val, str_val)),
				(
					"domain_catalog",
					col.domain.as_ref().map_or_else(null_val, |_| str_val(database)),
				),
				("domain_schema", col.domain.as_ref().map_or_else(null_val, |_| str_val("public"))),
				("domain_name", col.domain.as_ref().map_or_else(null_val, str_val)),
				("udt_catalog", str_val(database)),
				(
					"udt_schema",
					str_val(
						col.enum_held
							.as_ref()
							.and_then(|held| match &held.reference {
								crate::catalog::EnumRef::Named(name) => {
									user_enums.iter().find(|ty| ty.name == *name).map(|ty| {
										let pg_name = crate::type_name::pg_type_name(&ty.name);
										object_schema_and_name(&pg_name).0.to_owned()
									})
								}
								crate::catalog::EnumRef::Inline(_) => None,
							})
							.unwrap_or_else(|| "pg_catalog".to_owned()),
					),
				),
				("udt_name", str_val(udt)),
				("scope_catalog", null_val()),
				("scope_schema", null_val()),
				("scope_name", null_val()),
				("maximum_cardinality", null_val()),
				("dtd_identifier", str_val((col_idx + 1).to_string())),
				("is_self_referencing", str_val("NO")),
				(
					"is_identity",
					str_val(if col.generated.as_ref().is_some_and(|g| g.mode.is_identity()) {
						"YES"
					} else {
						"NO"
					}),
				),
				(
					"identity_generation",
					match col.generated.as_ref().map(|g| g.mode) {
						Some(crate::catalog::metadata::GeneratedColumnMode::IdentityAlways) => {
							str_val("ALWAYS")
						}
						Some(crate::catalog::metadata::GeneratedColumnMode::IdentityByDefault) => {
							str_val("BY DEFAULT")
						}
						Some(
							crate::catalog::metadata::GeneratedColumnMode::Stored
							| crate::catalog::metadata::GeneratedColumnMode::Virtual,
						)
						| None => null_val(),
					},
				),
				(
					"identity_start",
					if col.generated.as_ref().is_some_and(|g| g.mode.is_identity()) {
						str_val(resolved_sequence_params(col).start.to_string())
					} else {
						null_val()
					},
				),
				(
					"identity_increment",
					if col.generated.as_ref().is_some_and(|g| g.mode.is_identity()) {
						str_val(resolved_sequence_params(col).increment.to_string())
					} else {
						null_val()
					},
				),
				(
					"identity_maximum",
					if col.generated.as_ref().is_some_and(|g| g.mode.is_identity()) {
						str_val(resolved_sequence_params(col).max_value.to_string())
					} else {
						null_val()
					},
				),
				(
					"identity_minimum",
					if col.generated.as_ref().is_some_and(|g| g.mode.is_identity()) {
						str_val(resolved_sequence_params(col).min_value.to_string())
					} else {
						null_val()
					},
				),
				(
					"identity_cycle",
					str_val(
						if col.generated.as_ref().is_some_and(|g| g.mode.is_identity())
							&& resolved_sequence_params(col).cycle
						{
							"YES"
						} else {
							"NO"
						},
					),
				),
				(
					"is_generated",
					str_val(if col.generated.as_ref().is_some_and(|g| g.mode.is_generated()) {
						"ALWAYS"
					} else {
						"NEVER"
					}),
				),
				(
					"generation_expression",
					col.generated
						.as_ref()
						.filter(|g| g.mode.is_generated())
						.and_then(|g| g.expression.as_deref())
						.map_or_else(null_val, str_val),
				),
				(
					"is_updatable",
					str_val(if col.generated.as_ref().is_some_and(|g| g.mode.is_generated()) {
						"NO"
					} else {
						"YES"
					}),
				),
				("column_type", str_val(column_type)),
			]));
		}
	}

	Some(rows)
}

// information_schema.schemata
#[inline(never)]
fn information_schema_schemata_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		declared_schemas,
		database,
		user_schemas,
		..
	} = *ctx;
	let public_visible =
		!declared_schemas.iter().any(|s| s == crate::lower::ddl::PUBLIC_DROPPED_MARKER)
			|| user_tables.iter().any(|t| relation_display(t).0 == "public");
	let mut rows = vec![row(vec![
		("catalog_name", str_val(database)),
		("schema_name", str_val("pg_catalog")),
		("schema_owner", str_val("root")),
		("default_character_set_catalog", null_val()),
		("default_character_set_schema", null_val()),
		("default_character_set_name", null_val()),
		("sql_path", null_val()),
	])];
	if public_visible {
		rows.push(row(vec![
			("catalog_name", str_val(database)),
			("schema_name", str_val("public")),
			("schema_owner", str_val("root")),
			("default_character_set_catalog", null_val()),
			("default_character_set_schema", null_val()),
			("default_character_set_name", null_val()),
			("sql_path", null_val()),
		]));
	}
	rows.push(row(vec![
		("catalog_name", str_val(database)),
		("schema_name", str_val("information_schema")),
		("schema_owner", str_val("root")),
		("default_character_set_catalog", null_val()),
		("default_character_set_schema", null_val()),
		("default_character_set_name", null_val()),
		("sql_path", null_val()),
	]));
	rows.push(row(vec![
		("catalog_name", str_val(database)),
		("schema_name", str_val("pg_toast")),
		("schema_owner", str_val("root")),
		("default_character_set_catalog", null_val()),
		("default_character_set_schema", null_val()),
		("default_character_set_name", null_val()),
		("sql_path", null_val()),
	]));
	for nsp in user_schemas {
		rows.push(row(vec![
			("catalog_name", str_val(database)),
			("schema_name", str_val(nsp)),
			("schema_owner", str_val("root")),
			("default_character_set_catalog", null_val()),
			("default_character_set_schema", null_val()),
			("default_character_set_name", null_val()),
			("sql_path", null_val()),
		]));
	}
	Some(rows)
}

// information_schema.views
#[inline(never)]
fn information_schema_views_rows(ctx: &SystemRowsCtx<'_>) -> Option<Vec<LogicalExpr>> {
	let SystemRowsCtx {
		user_tables,
		database,
		..
	} = *ctx;
	let mut rows: Vec<LogicalExpr> = [
		"tables",
		"columns",
		"schemata",
		"views",
		"sequences",
		"table_constraints",
		"constraint_column_usage",
		"key_column_usage",
		"referential_constraints",
		"check_constraints",
	]
	.iter()
	.map(|&vname| {
		row(vec![
			("table_catalog", str_val(database)),
			("table_schema", str_val("information_schema")),
			("table_name", str_val(vname)),
			("view_definition", str_val(format!("SELECT * FROM {vname}"))),
			("check_option", str_val("NONE")),
			("is_updatable", str_val("NO")),
			("is_insertable_into", str_val("NO")),
			("is_trigger_updatable", str_val("NO")),
			("is_trigger_deletable", str_val("NO")),
			("is_trigger_insertable_into", str_val("NO")),
		])
	})
	.collect();
	for table in user_tables.iter().filter(|t| t.kind() == super::RelationKind::View) {
		let (schema, view_name) = relation_display(table);
		let def = pg_view_definition(table);
		rows.push(row(vec![
			("table_catalog", str_val(database)),
			("table_schema", str_val(schema)),
			("table_name", str_val(view_name)),
			("view_definition", def.map_or_else(null_val, str_val)),
			("check_option", str_val("NONE")),
			("is_updatable", str_val("NO")),
			("is_insertable_into", str_val("NO")),
			("is_trigger_updatable", str_val("NO")),
			("is_trigger_deletable", str_val("NO")),
			("is_trigger_insertable_into", str_val("NO")),
		]));
	}
	Some(rows)
}

/// Synthesise or return the SQL definition of a PostgreSQL view for `pg_views.definition` and
/// `information_schema.views.view_definition`.
fn pg_view_definition(table: &TableSchema) -> Option<String> {
	if let Some(sv) = &table.sql_view {
		return Some(sv.sql.clone());
	}
	if table.view_over.is_empty() {
		return None;
	}
	let cols = if table.columns.is_empty() {
		"*".to_owned()
	} else {
		table
			.columns
			.iter()
			.map(|c| super::relations::quote_ident(&c.name))
			.collect::<Vec<_>>()
			.join(", ")
	};
	let from = table
		.view_over
		.iter()
		.map(|s| super::relations::quote_ident(s))
		.collect::<Vec<_>>()
		.join(", ");
	Some(format!("SELECT {cols} FROM {from}"))
}

/// The `pg_type` OID of a column whose `information_schema.columns.data_type` is `data_type`.
/// `jsonb` has its own OID (the engine's JSON type is otherwise reported as `json`); a type with
/// no PostgreSQL counterpart is `text`.
fn attribute_type_oid(data_type: &str) -> i64 {
	match data_type {
		"jsonb" => 3802,
		"jsonb[]" => 3807,
		_ => match crate::SqlType::from_name(data_type).to_pg_oid() {
			0 => 25,
			oid => oid as i64,
		},
	}
}

/// The names `to_regtype` resolves, and the OIDs of the types they spell.
pub(crate) const REGTYPE_NAMES: &[(&str, i32)] = &[
	("bool", 16),
	("boolean", 16),
	("bytea", 17),
	("int8", 20),
	("bigint", 20),
	("int2", 21),
	("smallint", 21),
	("int4", 23),
	("integer", 23),
	("int", 23),
	("text", 25),
	("oid", 26),
	("json", 114),
	("float4", 700),
	("real", 700),
	("float8", 701),
	("double precision", 701),
	("varchar", 1043),
	("character varying", 1043),
	("date", 1082),
	("timestamp", 1114),
	("timestamptz", 1184),
	("numeric", 1700),
	("uuid", 2950),
	("jsonb", 3802),
	("vector", crate::descriptor::VECTOR_OID),
	("_vector", crate::descriptor::VECTOR_ARRAY_OID),
	("public.vector", crate::descriptor::VECTOR_OID),
	("public._vector", crate::descriptor::VECTOR_ARRAY_OID),
];

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn exactly_the_relations_that_list_user_tables_say_so() {
		let table = [
			TableSchema::new(
				"emp",
				vec![
					crate::ColumnInfo::new("id", 0).with_sequence("emp_id_seq"),
					crate::ColumnInfo::new("dept", 1),
				],
			)
			.with_foreign_keys(vec![crate::ForeignKeyInfo::link(
				None,
				"dept".to_owned(),
				"dept".to_owned(),
				crate::ReferentialAction::NoAction,
			)])
			.with_checks(vec![crate::CheckInfo {
				name: "emp_id_pos".to_owned(),
				definition: "CHECK (id > 0)".to_owned(),
				columns: vec!["id".to_owned()],
			}])
			.with_security(crate::TableSecurityInfo {
				rls_enabled: true,
				rls_forced: false,
				acl_enforced: false,
				grants: Vec::new(),
				policies: vec![crate::RlsPolicyInfo {
					name: "emp_all".to_owned(),
					permissive: true,
					command: "ALL".to_owned(),
					roles: vec!["PUBLIC".to_owned()],
					using_expr: Some("true".to_owned()),
					check_expr: None,
				}],
			}),
			TableSchema::new("dept", vec![crate::ColumnInfo::new("id", 0)]),
			TableSchema::new("emp_view", vec![crate::ColumnInfo::new("id", 0)])
				.with_view_over(vec!["emp".to_owned()])
				.as_materialized(),
			TableSchema::new("emp_plain", vec![crate::ColumnInfo::new("id", 0)])
				.with_view_over(vec!["emp".to_owned()]),
		];
		let names = [
			(None, "pg_sequences"),
			(None, "pg_sequence"),
			(None, "pg_depend"),
			(None, "pg_tablespace"),
			(None, "pg_stat_activity"),
			(None, "pg_prepared_statements"),
			(None, "pg_trigger"),
			(None, "pg_auth_members"),
			(None, "pg_cast"),
			(None, "pg_operator"),
			(None, "pg_views"),
			(None, "pg_attrdef"),
			(None, "pg_stat_user_indexes"),
			(None, "pg_opclass"),
			(None, "pg_policies"),
			(None, "pg_matviews"),
			(None, "pg_tables"),
			(None, "pg_indexes"),
			(Some("information_schema"), "table_constraints"),
			(Some("information_schema"), "constraint_column_usage"),
			(Some("information_schema"), "key_column_usage"),
			(Some("information_schema"), "referential_constraints"),
			(Some("information_schema"), "check_constraints"),
			(None, "pg_index"),
			(None, "pg_constraint"),
			(None, "pg_class"),
			(Some("pg_catalog"), "pg_attribute"),
			(None, "pg_catalog.pg_class"),
			(Some("information_schema"), "tables"),
			(None, "information_schema.columns"),
			(None, "pg_type"),
			(None, "pg_settings"),
			(Some("information_schema"), "schemata"),
			(Some("information_schema"), "views"),
			(None, "pg_namespace"),
			(None, "emp"),
		];
		for (schema, name) in names {
			let with = get_system_table_rows(schema, name, &table, "test");
			let without = get_system_table_rows(schema, name, &[], "test");
			let differs = with.as_ref().map(Vec::len) != without.as_ref().map(Vec::len);
			assert_eq!(lists_user_tables(schema, name), differs, "{schema:?} {name}");
		}
	}
	fn sequence_table() -> [TableSchema; 1] {
		[TableSchema::new(
			"Item",
			vec![
				crate::ColumnInfo::new("id", 0).with_sequence("Item_id_seq"),
				crate::ColumnInfo::new("label", 1),
			],
		)
		.with_schema("public")]
	}

	fn field<'a>(row: &'a LogicalExpr, name: &str) -> &'a LogicalExpr {
		let LogicalExpr::Object(fields) = row else {
			panic!("a row is an object");
		};
		&fields.iter().find(|(key, _)| key == name).expect("the row has the field").1
	}

	/// A table whose `column` is numbered by `sequence`.
	fn numbered(table: &str, column: &str, sequence: &str) -> TableSchema {
		TableSchema::new(
			table,
			vec![
				crate::ColumnInfo::new("id", 0),
				crate::ColumnInfo::new(column, 1).with_sequence(sequence),
			],
		)
		.with_schema("public")
	}

	fn sequence_names(tables: &[TableSchema]) -> Vec<String> {
		let rows = get_system_table_rows(None, "pg_sequences", tables, "test").unwrap();
		rows.iter()
			.map(|row| {
				let LogicalExpr::Literal(LogicalLiteral::String(name)) = field(row, "sequencename")
				else {
					panic!("a sequence is named by a string");
				};
				name.to_string()
			})
			.collect()
	}

	#[test]
	fn the_sequence_the_ddl_defines_for_a_column_is_listed_as_postgresql_names_it() {
		let tables = [
			numbered("Counter", "id", "Counter.id"),
			numbered("s.t", "n", "s.t.n"),
			numbered("t", "a b", "t.`a b`"),
		];
		assert_eq!(sequence_names(&tables), ["Counter_id_seq", "s_t_n_seq", "t_a b_seq"]);

		let serial = crate::catalog::relations::serial_columns(&tables);
		let names: Vec<_> = serial.iter().map(|c| c.sequence.as_str()).collect();
		assert_eq!(names, ["Counter_id_seq", "s_t_n_seq", "t_a b_seq"]);
	}

	#[test]
	fn a_sequence_the_ddl_did_not_define_for_the_column_keeps_its_name() {
		// `draws` is named in a `DEFAULT`; the column of `t` takes the conventional name, which
		// the other sequence does not hold.
		let tables = [numbered("t", "id", "draws"), numbered("t2", "id", "t2.id")];
		assert_eq!(sequence_names(&tables), ["draws", "t2_id_seq"]);

		// One that holds the conventional name keeps it, and the column the DDL numbered takes the
		// next free one.
		let tables = [numbered("t", "id", "t.id"), numbered("u", "id", "t_id_seq")];
		assert_eq!(sequence_names(&tables), ["t_id_seq1", "t_id_seq"]);
	}

	#[test]
	fn columns_whose_conventional_names_collide_get_distinct_names() {
		// `a_b` with `c` and `a` with `b_c` both run together as `a_b_c_seq`. The names depend on
		// the tables alone, not on the order they are listed in.
		let one = [numbered("a_b", "c", "a_b.c"), numbered("a", "b_c", "a.b_c")];
		let other = [numbered("a", "b_c", "a.b_c"), numbered("a_b", "c", "a_b.c")];
		assert_eq!(sequence_names(&one), ["a_b_c_seq1", "a_b_c_seq"]);
		assert_eq!(sequence_names(&other), ["a_b_c_seq", "a_b_c_seq1"]);

		let serial = crate::catalog::relations::serial_columns(&one);
		let names: Vec<_> =
			serial.iter().map(|c| (c.table.as_str(), c.sequence.as_str())).collect();
		assert_eq!(names, [("a_b", "a_b_c_seq1"), ("a", "a_b_c_seq")]);

		// Naming the names again changes nothing.
		let named = crate::catalog::relations::with_visible_sequence_names(&one).into_owned();
		assert_eq!(
			crate::catalog::relations::with_visible_sequence_names(&named).as_ref(),
			named.as_slice()
		);
	}

	#[test]
	fn pg_sequences_lists_the_sequence_of_each_serial_column() {
		let rows = get_system_table_rows(None, "pg_sequences", &sequence_table(), "test").unwrap();
		assert_eq!(rows.len(), 1);
		assert_eq!(field(&rows[0], "schemaname"), &str_val("public"));
		assert_eq!(field(&rows[0], "sequencename"), &str_val("Item_id_seq"));
		assert_eq!(field(&rows[0], "start_value"), &int_val(1));
		assert_eq!(field(&rows[0], "increment_by"), &int_val(1));
		assert_eq!(field(&rows[0], "cycle"), &bool_val(false));
		assert!(get_system_table_rows(None, "pg_sequences", &[], "test").unwrap().is_empty());
	}

	#[test]
	fn a_sequence_that_several_columns_draw_from_is_listed_once() {
		let tables = [
			TableSchema::new(
				"a",
				vec![ColumnInfo::new("id", 0), ColumnInfo::new("n", 1).with_sequence("shared")],
			),
			TableSchema::new("b", vec![ColumnInfo::new("m", 0).with_sequence("shared")]),
		];
		for view in ["pg_sequences", "pg_class"] {
			let rows = get_system_table_rows(None, view, &tables, "test").unwrap();
			let named = |row: &LogicalExpr| {
				field(
					row,
					if view == "pg_class" {
						"relname"
					} else {
						"sequencename"
					},
				) == &str_val("shared")
			};
			assert_eq!(rows.iter().filter(|row| named(row)).count(), 1, "{view}");
		}
		let rows = get_system_table_rows(Some("information_schema"), "sequences", &tables, "test")
			.unwrap();
		assert_eq!(rows.len(), 1);
	}

	#[test]
	fn a_serial_column_has_a_default_and_pg_class_lists_the_information_schema_views() {
		let attributes =
			get_system_table_rows(None, "pg_attribute", &sequence_table(), "test").unwrap();
		let serial = attributes
			.iter()
			.find(|row| field(row, "attname") == &str_val("id"))
			.expect("the serial column");
		assert_eq!(field(serial, "atthasdef"), &bool_val(true));
		let plain = attributes
			.iter()
			.find(|row| field(row, "attname") == &str_val("label"))
			.expect("the plain column");
		assert_eq!(field(plain, "atthasdef"), &bool_val(false));
		let classes = get_system_table_rows(None, "pg_class", &[], "test").unwrap();
		for view in ["sequences", "table_constraints", "constraint_column_usage"] {
			assert!(classes.iter().any(|row| field(row, "relname") == &str_val(view)), "{view}");
		}
	}

	#[test]
	fn pg_database_lists_each_name_once_and_pg_class_lists_the_served_relations() {
		for (database, expected) in [("postgres", 1), ("shop", 2)] {
			let rows = get_system_table_rows(None, "pg_database", &[], database).unwrap();
			assert_eq!(rows.len(), expected, "{database}");
			assert!(rows.iter().any(|row| field(row, "datname") == &str_val(database)));
		}
		let classes = get_system_table_rows(None, "pg_class", &[], "test").unwrap();
		for relation in
			["pg_sequences", "pg_attrdef", "pg_opclass", "pg_views", "pg_matviews", "pg_language"]
		{
			assert!(
				classes.iter().any(|row| field(row, "relname") == &str_val(relation)),
				"{relation}"
			);
		}
	}

	#[test]
	fn pg_matviews_has_the_columns_of_postgres() {
		let expected = [
			("schemaname", None),
			("matviewname", None),
			("matviewowner", None),
			("tablespace", None),
			("hasindexes", Some("boolean")),
			("ispopulated", Some("boolean")),
			("definition", None),
		];
		for schema in [None, Some("pg_catalog")] {
			assert!(is_system_catalog_table(schema, "pg_matviews"), "{schema:?}");
			let table = get_system_table_schema(schema, "pg_matviews").expect("a schema");
			assert_eq!(table.schema.as_deref(), Some("pg_catalog"));
			assert_eq!(table.columns.len(), expected.len());
			for (position, (name, data_type)) in expected.iter().enumerate() {
				let column = &table.columns[position];
				assert_eq!(column.name, *name);
				assert_eq!(column.data_type.as_deref(), *data_type, "{name}");
			}
		}
	}

	#[test]
	fn pg_matviews_lists_the_materialized_views_and_nothing_else() {
		let tables = [
			TableSchema::new("emp", vec![crate::ColumnInfo::new("id", 0)]).with_schema("public"),
			TableSchema::new("emp_view", vec![crate::ColumnInfo::new("id", 0)])
				.with_schema("public")
				.with_view_over(vec!["emp".to_owned()]),
		];
		let materialized = TableSchema::new("emp_mv", vec![crate::ColumnInfo::new("id", 0)])
			.with_schema("public")
			.with_view_over(vec!["emp".to_owned()])
			.with_indexes(vec![crate::IndexInfo {
				name: "emp_mv_id".to_owned(),
				columns: vec!["id".to_owned()],
				unique: true,
				..Default::default()
			}])
			.as_materialized();
		for schema in [None, Some("pg_catalog")] {
			assert_eq!(
				get_system_table_rows(schema, "pg_matviews", &tables, "test"),
				Some(Vec::new()),
				"a table and a plain view are no materialized view: {schema:?}"
			);
			let all = [tables[0].clone(), tables[1].clone(), materialized.clone()];
			let rows = get_system_table_rows(schema, "pg_matviews", &all, "test").expect("rows");
			assert_eq!(rows.len(), 1, "{schema:?}");
			assert_eq!(field(&rows[0], "schemaname"), &str_val("public"));
			assert_eq!(field(&rows[0], "matviewname"), &str_val("emp_mv"));
			assert_eq!(field(&rows[0], "tablespace"), &null_val());
			assert_eq!(field(&rows[0], "hasindexes"), &bool_val(true));
			assert_eq!(field(&rows[0], "ispopulated"), &bool_val(true));
		}
		let all = [materialized.clone().with_indexes(Vec::new())];
		let rows = get_system_table_rows(None, "pg_matviews", &all, "test").expect("rows");
		assert_eq!(field(&rows[0], "hasindexes"), &bool_val(false));
		assert_eq!(
			get_system_table_rows(None, "pg_catalog.pg_matviews", &[materialized], "test")
				.map(|rows| rows.len()),
			Some(1)
		);
	}

	#[test]
	fn pg_views_lists_the_plain_views_and_nothing_else() {
		let table =
			TableSchema::new("emp", vec![crate::ColumnInfo::new("id", 0)]).with_schema("public");
		let view = |name: &str| {
			TableSchema::new(name, vec![crate::ColumnInfo::new("id", 0)])
				.with_view_over(vec!["emp".to_owned()])
		};
		let materialized = view("emp_mv").with_schema("public").as_materialized();
		for schema in [None, Some("pg_catalog")] {
			assert!(lists_user_tables(schema, "pg_views"), "{schema:?}");
			assert_eq!(
				get_system_table_rows(
					schema,
					"pg_views",
					&[table.clone(), materialized.clone()],
					"test"
				),
				Some(Vec::new()),
				"a table and a materialized view are no plain view: {schema:?}"
			);
			let all = [
				table.clone(),
				view("emp_view").with_schema("public"),
				materialized.clone(),
				view("report").with_schema("reports"),
				view("unplaced"),
			];
			let rows = get_system_table_rows(schema, "pg_views", &all, "test").expect("rows");
			let listed: Vec<(&LogicalExpr, &LogicalExpr)> =
				rows.iter().map(|row| (field(row, "schemaname"), field(row, "viewname"))).collect();
			assert_eq!(
				listed,
				[
					(&str_val("public"), &str_val("emp_view")),
					(&str_val("reports"), &str_val("report")),
					(&str_val("public"), &str_val("unplaced")),
				],
				"{schema:?}"
			);
			for row in &rows {
				assert_eq!(field(row, "viewowner"), &str_val("root"));
				assert_eq!(field(row, "definition"), &str_val("SELECT id FROM emp"));
			}
		}
		assert_eq!(
			get_system_table_rows(None, "pg_catalog.pg_views", &[view("emp_view")], "test")
				.map(|rows| rows.len()),
			Some(1)
		);
	}

	#[test]
	fn a_plain_view_and_a_materialized_view_are_listed_apart() {
		let table =
			TableSchema::new("emp", vec![crate::ColumnInfo::new("id", 0)]).with_schema("public");
		let view = TableSchema::new("emp_view", vec![crate::ColumnInfo::new("id", 0)])
			.with_schema("public")
			.with_view_over(vec!["emp".to_owned()]);
		let materialized = TableSchema::new("emp_mv", vec![crate::ColumnInfo::new("id", 0)])
			.with_schema("public")
			.with_view_over(vec!["emp".to_owned()])
			.as_materialized();
		let all = [table, view, materialized];
		let names = |relation: &str, column: &str| -> Vec<LogicalExpr> {
			get_system_table_rows(None, relation, &all, "test")
				.expect("rows")
				.iter()
				.map(|row| field(row, column).clone())
				.collect()
		};
		assert_eq!(names("pg_views", "viewname"), [str_val("emp_view")]);
		assert_eq!(names("pg_matviews", "matviewname"), [str_val("emp_mv")]);
	}

	#[test]
	fn a_materialized_view_is_a_relation_of_kind_m_and_no_table_of_the_information_schema() {
		let tables = [
			TableSchema::new("emp", vec![crate::ColumnInfo::new("id", 0)]).with_schema("public"),
			TableSchema::new("emp_mv", vec![crate::ColumnInfo::new("id", 0)])
				.with_schema("public")
				.with_view_over(vec!["emp".to_owned()])
				.as_materialized(),
		];
		let classes = get_system_table_rows(None, "pg_class", &tables, "test").unwrap();
		let kind = |name: &str| {
			classes
				.iter()
				.find(|row| field(row, "relname") == &str_val(name))
				.map(|row| field(row, "relkind").clone())
		};
		assert_eq!(kind("emp"), Some(str_val("r")));
		assert_eq!(kind("emp_mv"), Some(str_val("m")));
		let attributes = get_system_table_rows(None, "pg_attribute", &tables, "test").unwrap();
		assert!(attributes.iter().any(|row| field(row, "attrelid") == &int_val(oid_of_table(1))));
		let listed = |name: &str, column: &str| {
			get_system_table_rows(Some("information_schema"), name, &tables, "test")
				.unwrap()
				.iter()
				.filter(|row| field(row, column) == &str_val("emp_mv"))
				.count()
		};
		assert_eq!(listed("tables", "table_name"), 0);
		assert_eq!(listed("columns", "table_name"), 0);
		let listed_tables =
			get_system_table_rows(Some("information_schema"), "tables", &tables, "test")
				.unwrap()
				.iter()
				.filter(|row| field(row, "table_name") == &str_val("emp"))
				.count();
		assert_eq!(listed_tables, 1);

		let mysql = |name: &str| {
			get_system_table_rows_in(
				Some("information_schema"),
				name,
				&tables,
				&UserTypes::default(),
				"test",
				SqlDialect::MySql,
			)
			.unwrap()
			.iter()
			.filter(|row| field(row, "table_name") == &str_val("emp_mv"))
			.count()
		};
		assert_eq!(mysql("tables"), 1, "MySQL has no materialized view: it is one of its tables");
		assert!(mysql("columns") > 0);
	}

	#[test]
	fn pg_matviews_is_listed_among_the_relations_of_the_catalog() {
		let classes = get_system_table_rows(None, "pg_class", &[], "test").unwrap();
		let class = classes
			.iter()
			.find(|row| field(row, "relname") == &str_val("pg_matviews"))
			.expect("a pg_class row");
		assert_eq!(field(class, "relnatts"), &int_val(7));
		assert_eq!(field(class, "relkind"), &str_val("v"));
		let oids: Vec<_> = classes.iter().map(|row| field(row, "oid").clone()).collect();
		let distinct: std::collections::HashSet<_> =
			oids.iter().map(|oid| format!("{oid:?}")).collect();
		assert_eq!(oids.len(), distinct.len(), "every pg_class oid is unique");
		let tables =
			get_system_table_rows(Some("information_schema"), "tables", &[], "test").unwrap();
		assert!(tables.iter().any(|row| {
			field(row, "table_schema") == &str_val("pg_catalog")
				&& field(row, "table_name") == &str_val("pg_matviews")
		}));
	}

	#[test]
	fn the_sequences_and_views_of_the_catalog_are_listed_where_clients_look() {
		let classes = get_system_table_rows(None, "pg_class", &sequence_table(), "test").unwrap();
		let sequence = classes
			.iter()
			.find(|row| field(row, "relname") == &str_val("Item_id_seq"))
			.expect("a pg_class row for the sequence");
		assert_eq!(field(sequence, "relkind"), &str_val("S"));
		let views =
			get_system_table_rows(Some("information_schema"), "views", &[], "test").unwrap();
		for view in ["sequences", "table_constraints", "constraint_column_usage"] {
			assert!(views.iter().any(|row| field(row, "table_name") == &str_val(view)), "{view}");
		}
	}

	#[test]
	fn pg_attrdef_defaults_a_serial_column_to_the_next_value_of_its_sequence() {
		let rows = get_system_table_rows(None, "pg_attrdef", &sequence_table(), "test").unwrap();
		assert_eq!(rows.len(), 1);
		assert_eq!(field(&rows[0], "adrelid"), &int_val(oid_of_table(0)));
		assert_eq!(field(&rows[0], "adnum"), &int_val(1));
		assert_eq!(field(&rows[0], "adbin"), &str_val("nextval('\"Item_id_seq\"'::regclass)"));
	}

	fn information_rows(name: &str, tables: &[TableSchema], types: &UserTypes) -> Vec<LogicalExpr> {
		get_system_table_rows_with_types(Some("information_schema"), name, tables, types, "test")
			.unwrap()
	}

	/// A table `emp` whose columns declare a SQL type and a default, and the enum `Mood` that one
	/// of them holds. The columns that print a default are named in [`printed_defaults`].
	fn defaulted_table() -> ([TableSchema; 1], UserTypes) {
		use crate::catalog::{EnumColumn, EnumRef, EnumShape, EnumType};
		use crate::column_default::ColumnDefault as D;

		let column = |name: &str, ordinal, base: &str, sql_type: &str, default: Option<D>| {
			let declared = crate::declared_type::DeclaredSqlType::parse(
				crate::SqlTypeDialect::PostgreSql,
				sql_type,
			)
			.expect("the type parses");
			let info =
				crate::ColumnInfo::new(name, ordinal).with_type(base).with_declared(declared);
			match default {
				Some(default) => info.with_default(default),
				None => info,
			}
		};
		let text = |value: &str| Some(D::String(value.to_owned()));
		let mood = crate::ColumnInfo::new("e", 5)
			.with_type("text")
			.with_enum(EnumColumn {
				reference: EnumRef::Named("Mood".to_owned()),
				shape: EnumShape::Scalar,
			})
			.with_default(D::String("ok".to_owned()));
		let table = TableSchema::new(
			"emp",
			vec![
				crate::ColumnInfo::new("id", 0).with_type("bigint").with_sequence("emp_id_seq"),
				column("v", 1, "text", "varchar", text("x")),
				column("v30", 2, "text", "varchar(30)", text("it's")),
				column("t", 3, "text", "text", text("a b")),
				column("c", 4, "text", "char(3)", text("ab")),
				mood,
				column("n", 6, "integer", "integer", Some(D::Integer(-1))),
				column("ts", 7, "timestamptz", "timestamptz", Some(D::Now)),
				column("arr", 8, "text", "text[]", text("{}")),
				column("j", 9, "any", "jsonb", text("{}")),
				column("plain", 10, "text", "text", None),
			],
		)
		.with_schema("public");
		let types = UserTypes {
			enums: vec![EnumType::declared("Mood", 1, &["sad".to_owned(), "ok".to_owned()])],
			..UserTypes::default()
		};
		([table], types)
	}

	/// What PostgreSQL lists as the default of each column of [`defaulted_table`] that has one.
	fn printed_defaults() -> [(&'static str, &'static str); 9] {
		[
			("id", "nextval('emp_id_seq'::regclass)"),
			("v", "'x'::character varying"),
			("v30", "'it''s'::character varying"),
			("t", "'a b'::text"),
			("c", "'ab'::bpchar"),
			("e", "'ok'::\"Mood\""),
			("n", "'-1'::integer"),
			("ts", "now()"),
			("j", "'{}'::jsonb"),
		]
	}

	#[test]
	fn a_column_default_is_listed_as_postgresql_prints_it() {
		let (tables, types) = defaulted_table();
		let columns = information_rows("columns", &tables, &types);
		for column in ["id", "v", "v30", "t", "c", "e", "n", "ts", "arr", "j", "plain"] {
			let listed = row_where(&columns, "column_name", &str_val(column));
			let expected = printed_defaults()
				.iter()
				.find(|(name, _)| *name == column)
				.map_or_else(null_val, |(_, text)| str_val(text));
			assert_eq!(field(listed, "column_default"), &expected, "{column}");
		}
	}

	#[test]
	fn atthasdef_and_pg_attrdef_hold_the_columns_that_print_a_default() {
		let (tables, types) = defaulted_table();
		let attributes = typed_rows("pg_attribute", &tables, &types);
		let has_default = |column: &str| {
			let listed = row_where(&attributes, "attname", &str_val(column));
			field(listed, "atthasdef").clone()
		};
		for column in ["id", "v", "v30", "t", "c", "e", "n", "ts", "j"] {
			assert_eq!(has_default(column), bool_val(true), "{column}");
		}
		for column in ["arr", "plain"] {
			assert_eq!(has_default(column), bool_val(false), "{column}");
		}

		let defaults = typed_rows("pg_attrdef", &tables, &types);
		assert_eq!(defaults.len(), printed_defaults().len());
		let mut oids = std::collections::HashSet::new();
		for (adnum, text) in [
			(1, "nextval('emp_id_seq'::regclass)"),
			(2, "'x'::character varying"),
			(3, "'it''s'::character varying"),
			(4, "'a b'::text"),
			(5, "'ab'::bpchar"),
			(6, "'ok'::\"Mood\""),
			(7, "'-1'::integer"),
			(8, "now()"),
			(10, "'{}'::jsonb"),
		] {
			let listed = row_where(&defaults, "adnum", &int_val(adnum));
			assert_eq!(field(listed, "adrelid"), &int_val(oid_of_table(0)));
			assert_eq!(field(listed, "adbin"), &str_val(text), "adnum {adnum}");
			assert!(oids.insert(format!("{:?}", field(listed, "oid"))), "an oid of its own");
		}
	}

	#[test]
	fn a_string_default_names_the_type_that_information_schema_reports_for_the_column() {
		let (tables, types) = defaulted_table();
		let columns = information_rows("columns", &tables, &types);
		for column in ["v", "v30", "t", "c", "e"] {
			let listed = row_where(&columns, "column_name", &str_val(column));
			let LogicalExpr::Literal(LogicalLiteral::String(data_type)) =
				field(listed, "data_type")
			else {
				panic!("a data type");
			};
			let LogicalExpr::Literal(LogicalLiteral::String(udt)) = field(listed, "udt_name")
			else {
				panic!("a udt name");
			};
			let cast = match data_type.as_str() {
				"USER-DEFINED" => crate::catalog::relations::quote_ident(udt.as_str()),
				"character" => udt.as_str().to_owned(),
				other => other.to_owned(),
			};
			let LogicalExpr::Literal(LogicalLiteral::String(printed)) =
				field(listed, "column_default")
			else {
				panic!("a default for {column}");
			};
			assert!(
				printed.as_str().ends_with(&format!("'::{cast}")),
				"{column}: {printed} should end with a cast to {cast}"
			);
		}
	}

	#[test]
	fn a_mysql_statement_lists_no_default_but_the_draw_from_a_sequence() {
		let (tables, types) = defaulted_table();
		let columns = get_system_table_rows_in(
			Some("information_schema"),
			"columns",
			&tables,
			&types,
			"test",
			SqlDialect::MySql,
		)
		.unwrap();
		for column in ["v", "n", "ts"] {
			let listed = row_where(&columns, "column_name", &str_val(column));
			assert_eq!(field(listed, "column_default"), &null_val(), "{column}");
		}
		let listed = row_where(&columns, "column_name", &str_val("id"));
		assert_eq!(field(listed, "column_default"), &str_val("nextval('emp_id_seq'::regclass)"));
	}

	#[test]
	fn pg_description_has_a_row_for_each_comment_of_a_table_and_of_a_column() {
		let tables = [
			TableSchema::new("plain", vec![crate::ColumnInfo::new("id", 0)]),
			TableSchema::new(
				"note",
				vec![
					crate::ColumnInfo::new("id", 0),
					crate::ColumnInfo::new("body", 1).with_comment("the body"),
					crate::ColumnInfo::new("tag", 2),
					crate::ColumnInfo::new("kind", 3).with_comment("the kind"),
				],
			)
			.with_comment("the notes"),
		];
		let rows = get_system_table_rows(None, "pg_description", &tables, "test").unwrap();
		let listed: Vec<_> = rows
			.iter()
			.map(|row| {
				(
					field(row, "objoid").clone(),
					field(row, "classoid").clone(),
					field(row, "objsubid").clone(),
					field(row, "description").clone(),
				)
			})
			.collect();
		let note = oid_of_table(1);
		assert_eq!(
			listed,
			[
				(int_val(note), int_val(1259), int_val(0), str_val("the notes")),
				(int_val(note), int_val(1259), int_val(2), str_val("the body")),
				(int_val(note), int_val(1259), int_val(4), str_val("the kind")),
			]
		);
		let none = get_system_table_rows(None, "pg_description", &tables[..1], "test").unwrap();
		assert!(none.is_empty());
	}

	#[test]
	fn table_constraints_name_the_kind_of_each_constraint() {
		let tables = [
			TableSchema::new("a", vec![crate::ColumnInfo::new("id", 0)]),
			TableSchema::new(
				"b",
				vec![crate::ColumnInfo::new("id", 0), crate::ColumnInfo::new("a_id", 1)],
			)
			.with_foreign_keys(vec![crate::ForeignKeyInfo::link(
				None,
				"a_id".to_owned(),
				"a".to_owned(),
				crate::ReferentialAction::Cascade,
			)]),
		];
		let rows =
			get_system_table_rows(Some("information_schema"), "table_constraints", &tables, "test")
				.unwrap();
		let kinds: Vec<_> = rows.iter().map(|row| field(row, "constraint_type").clone()).collect();
		assert_eq!(kinds, [str_val("PRIMARY KEY"), str_val("PRIMARY KEY"), str_val("FOREIGN KEY")]);
		let usage = get_system_table_rows(
			Some("information_schema"),
			"constraint_column_usage",
			&tables,
			"test",
		)
		.unwrap();
		let foreign = usage
			.iter()
			.find(|row| field(row, "constraint_name") == &str_val("b_a_id_fkey"))
			.expect("the foreign key uses a column");
		assert_eq!(field(foreign, "table_name"), &str_val("a"));
		assert_eq!(field(foreign, "column_name"), &str_val("id"));
	}

	#[test]
	fn the_catalog_views_name_the_database_the_statement_runs_in() {
		let tables = [TableSchema::new("t", vec![crate::ColumnInfo::new("a", 0)])];
		for name in ["tables", "columns"] {
			let rows =
				get_system_table_rows(Some("information_schema"), name, &tables, "shop").unwrap();
			assert!(!rows.is_empty(), "{name}");
			for row in rows {
				assert_eq!(field(&row, "table_catalog"), &str_val("shop"), "{name}");
			}
		}
	}

	#[test]
	fn array_columns_are_reported_as_array_with_the_element_in_udt_name() {
		let column = |name: &str, ty: &str, ordinal| {
			let mut column = crate::ColumnInfo::new(name, ordinal);
			column.data_type = Some(ty.to_owned());
			column
		};
		let tables = [TableSchema::new(
			"t",
			vec![
				column("tags", "text[]", 0),
				column("scores", "bigint[]", 1),
				column("n", "bigint", 2),
			],
		)];
		let rows =
			get_system_table_rows(Some("information_schema"), "columns", &tables, "test").unwrap();
		let of = |name: &str| {
			let row = rows
				.iter()
				.find(|row| field(row, "column_name") == &str_val(name))
				.expect("a row for the column");
			(
				field(row, "data_type").clone(),
				field(row, "udt_name").clone(),
				field(row, "udt_schema").clone(),
			)
		};
		assert_eq!(of("tags"), (str_val("ARRAY"), str_val("_text"), str_val("pg_catalog")));
		assert_eq!(of("scores"), (str_val("ARRAY"), str_val("_int8"), str_val("pg_catalog")));
		assert_eq!(of("n"), (str_val("bigint"), str_val("int8"), str_val("pg_catalog")));
	}

	#[test]
	fn boolean_catalog_columns_are_typed_as_boolean() {
		let index = get_system_table_schema(None, "pg_index").unwrap();
		assert_eq!(
			index.find_column("indisunique", false).and_then(|c| c.data_type.as_deref()),
			Some("boolean")
		);
		assert_eq!(
			index.find_column("indrelid", false).and_then(|c| c.data_type.as_deref()),
			Some("oid")
		);
	}

	/// A table `people` with a domain column `rank` over `integer`, and a composite column `home`,
	/// with the domain `posint` (id 3) and the composite `address` (id 2) that they name.
	fn user_types_fixture() -> (Vec<TableSchema>, UserTypes) {
		let people = TableSchema::new(
			"people",
			vec![
				crate::ColumnInfo::new("id", 0),
				crate::ColumnInfo::new("rank", 1).with_type("integer").with_domain("posint"),
				crate::ColumnInfo::new("home", 2).with_type("jsonb").with_composite("address"),
			],
		)
		.with_schema("public");
		let types = UserTypes {
			enums: Vec::new(),
			domains: vec![DomainType {
				name: "posint".to_owned(),
				id: 3,
				base: surrealdb_expr::expr::Kind::I32,
				base_type: "int4".to_owned(),
				not_null: true,
				default: None,
				checks: Vec::new(),
			}],
			composites: vec![CompositeType {
				name: "address".to_owned(),
				id: 2,
				fields: vec![
					("street".to_owned(), surrealdb_expr::expr::Kind::String),
					("zip".to_owned(), surrealdb_expr::expr::Kind::I32),
				],
				declared: vec![(
					"street".to_owned(),
					crate::declared_type::DeclaredSqlType::parse(
						crate::SqlTypeDialect::PostgreSql,
						"varchar(40)",
					)
					.expect("varchar parses"),
				)],
			}],
		};
		(vec![people], types)
	}

	/// The row of `rows` whose `column` holds `value`.
	fn row_where<'a>(
		rows: &'a [LogicalExpr],
		column: &str,
		value: &LogicalExpr,
	) -> &'a LogicalExpr {
		rows.iter()
			.find(|row| field(row, column) == value)
			.unwrap_or_else(|| panic!("no row with {column} = {value:?}"))
	}

	fn typed_rows(name: &str, tables: &[TableSchema], types: &UserTypes) -> Vec<LogicalExpr> {
		get_system_table_rows_with_types(None, name, tables, types, "test").unwrap()
	}

	#[test]
	fn a_domain_is_a_pg_type_over_its_base_type() {
		let (tables, types) = user_types_fixture();
		let rows = typed_rows("pg_type", &tables, &types);
		let domain = row_where(&rows, "typname", &str_val("posint"));
		let oid = i64::from(crate::descriptor::domain_type_oid(3));
		assert_eq!(field(domain, "oid"), &int_val(oid));
		assert_eq!(field(domain, "typtype"), &str_val("d"));
		assert_eq!(field(domain, "typbasetype"), &int_val(23));
		assert_eq!(field(domain, "typnotnull"), &bool_val(true));
		assert_eq!(field(domain, "typlen"), &int_val(4));
		assert_eq!(field(domain, "typarray"), &int_val(0));
	}

	#[test]
	fn a_composite_is_a_pg_type_whose_relation_holds_its_fields() {
		let (tables, types) = user_types_fixture();
		let rows = typed_rows("pg_type", &tables, &types);
		let composite = row_where(&rows, "typname", &str_val("address"));
		let relation = i64::from(crate::descriptor::composite_relation_oid(2));
		assert_eq!(
			field(composite, "oid"),
			&int_val(i64::from(crate::descriptor::composite_type_oid(2)))
		);
		assert_eq!(field(composite, "typtype"), &str_val("c"));
		assert_eq!(field(composite, "typrelid"), &int_val(relation));

		let classes = typed_rows("pg_class", &tables, &types);
		let class = row_where(&classes, "relname", &str_val("address"));
		assert_eq!(field(class, "oid"), &int_val(relation));
		assert_eq!(field(class, "relkind"), &str_val("c"));
		assert_eq!(field(class, "relnatts"), &int_val(2));
		assert_eq!(
			field(class, "reltype"),
			&int_val(i64::from(crate::descriptor::composite_type_oid(2)))
		);

		let attributes = typed_rows("pg_attribute", &tables, &types);
		let fields: Vec<_> =
			attributes.iter().filter(|row| field(row, "attrelid") == &int_val(relation)).collect();
		let names: Vec<_> = fields.iter().map(|row| field(row, "attname").clone()).collect();
		assert_eq!(names, vec![str_val("street"), str_val("zip")]);
		// An attribute declared with a SQL type has that type and its modifier.
		assert_eq!(field(fields[0], "atttypid"), &int_val(1043));
		assert_eq!(field(fields[0], "atttypmod"), &int_val(44));
		assert_eq!(field(fields[1], "atttypid"), &int_val(23));
		assert_eq!(field(fields[1], "atttypmod"), &int_val(-1));
		assert_eq!(field(fields[1], "attnum"), &int_val(2));
	}

	#[test]
	fn a_domain_column_is_attributed_to_the_domain_and_a_composite_column_to_the_composite() {
		let (tables, types) = user_types_fixture();
		let attributes = typed_rows("pg_attribute", &tables, &types);
		let rank = attributes
			.iter()
			.find(|row| field(row, "attname") == &str_val("rank"))
			.expect("the rank attribute");
		assert_eq!(
			field(rank, "atttypid"),
			&int_val(i64::from(crate::descriptor::domain_type_oid(3)))
		);
		assert_eq!(field(rank, "attlen"), &int_val(4));
		let home = attributes
			.iter()
			.find(|row| field(row, "attname") == &str_val("home"))
			.expect("the home attribute");
		assert_eq!(
			field(home, "atttypid"),
			&int_val(i64::from(crate::descriptor::composite_type_oid(2)))
		);
		assert_eq!(field(home, "attlen"), &int_val(-1));
	}

	#[test]
	fn information_schema_names_the_domain_of_a_column_and_lists_the_domains() {
		let (tables, types) = user_types_fixture();
		let columns = typed_rows_of_schema("columns", &tables, &types);
		let rank = row_where(&columns, "column_name", &str_val("rank"));
		assert_eq!(field(rank, "domain_name"), &str_val("posint"));
		assert_eq!(field(rank, "domain_schema"), &str_val("public"));
		assert_eq!(field(rank, "data_type"), &str_val("integer"));
		let id = row_where(&columns, "column_name", &str_val("id"));
		assert_eq!(field(id, "domain_name"), &null_val());
		let home = row_where(&columns, "column_name", &str_val("home"));
		assert_eq!(field(home, "data_type"), &str_val("USER-DEFINED"));
		assert_eq!(field(home, "udt_name"), &str_val("address"));
		assert_eq!(field(home, "domain_name"), &null_val());

		let domains = typed_rows_of_schema("domains", &tables, &types);
		assert_eq!(domains.len(), 1);
		let posint = &domains[0];
		assert_eq!(field(posint, "domain_name"), &str_val("posint"));
		assert_eq!(field(posint, "data_type"), &str_val("integer"));
		assert_eq!(field(posint, "udt_name"), &str_val("int4"));
	}

	fn typed_rows_of_schema(
		name: &str,
		tables: &[TableSchema],
		types: &UserTypes,
	) -> Vec<LogicalExpr> {
		get_system_table_rows_with_types(Some("information_schema"), name, tables, types, "test")
			.unwrap()
	}

	#[test]
	fn user_type_oids_are_disjoint_from_the_other_ranges_and_fit_a_signed_word() {
		use crate::descriptor::{
			COMPOSITE_RELATION_OID_BASE, COMPOSITE_TYPE_OID_BASE, DOMAIN_TYPE_OID_BASE,
			ENUM_ARRAY_OID_OFFSET, ENUM_LABEL_OID_STRIDE, ENUM_TYPE_OID_BASE, USER_TYPE_ID_LIMIT,
			composite_relation_oid, composite_type_oid, domain_type_oid, enum_label_oid,
		};
		let last = USER_TYPE_ID_LIMIT - 1;
		// The domain range ends where the composite type range begins, and so on up the space.
		assert!(domain_type_oid(last) < COMPOSITE_TYPE_OID_BASE);
		assert!(composite_type_oid(last) < COMPOSITE_RELATION_OID_BASE);
		assert!(composite_relation_oid(last) < 1 << 31, "a relation oid must be a positive i32");
		// Clear of the enum types and their arrays, the table row types and the sequences.
		let enums_end = ENUM_TYPE_OID_BASE + 2 * ENUM_ARRAY_OID_OFFSET;
		assert!(DOMAIN_TYPE_OID_BASE >= enums_end);
		let table_and_sequence_oids_end = 6_000_000;
		assert!(DOMAIN_TYPE_OID_BASE >= table_and_sequence_oids_end);
		// The table row types are `pg_type` rows too, so they start past the last enum array.
		let last_enum_array = crate::descriptor::enum_array_type_oid(ENUM_ARRAY_OID_OFFSET - 1);
		assert!(TABLE_TYPE_OID_BASE > i64::from(last_enum_array));
		assert!(
			TABLE_TYPE_OID_BASE + i64::from(USER_TYPE_ID_LIMIT) < i64::from(DOMAIN_TYPE_OID_BASE)
		);
		// Below the enum label oids, which start at 3e9 and take one block per enum.
		assert!(composite_relation_oid(last) < enum_label_oid(0, 0));
		let last_enum = ENUM_ARRAY_OID_OFFSET - 1;
		assert_eq!(enum_label_oid(0, ENUM_LABEL_OID_STRIDE - 1) + 1, enum_label_oid(1, 0));
		assert!(enum_label_oid(last_enum, ENUM_LABEL_OID_STRIDE - 1) < u32::MAX);
		assert_ne!(domain_type_oid(0), composite_type_oid(0));
	}
}
