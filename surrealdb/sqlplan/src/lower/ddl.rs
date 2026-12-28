//! Typed DDL lowering from PostgreSQL and MySQL AST to SurrealDB Expr.
//!
//! Converts SQL DDL (`CREATE TABLE`, `CREATE INDEX`, `CREATE VIEW`, `ALTER TABLE`, `DROP`)
//! directly into SurrealDB `Expr::Define`, `Expr::Remove`, etc., without text serialization.

mod check;
mod check_type;
mod constraint_names;

use std::collections::{BTreeSet, HashMap};

use surrealdb_expr::expr::data::Assignment;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::filter::Filter;
use surrealdb_expr::expr::index::FullTextParams;
use surrealdb_expr::expr::index_kind::Index;
use surrealdb_expr::expr::kind::GeometryKind;
use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::scoring::Scoring;
use surrealdb_expr::expr::statements::alter::{
	AlterDefault, AlterFieldStatement, AlterKind, AlterTableStatement,
};
use surrealdb_expr::expr::statements::define::{
	DefineAnalyzerStatement, DefineDatabaseStatement, DefineDefault, DefineFieldStatement,
	DefineIndexStatement, DefineKind, DefineSequenceStatement, DefineStatement,
	DefineTableStatement, MigrateClause, SqlType, SqlTypeDialect,
};
use surrealdb_expr::expr::statements::remove::{
	RemoveDatabaseStatement, RemoveFieldStatement, RemoveIndexStatement, RemoveSequenceStatement,
	RemoveStatement, RemoveTableStatement, SqlTypeObject,
};
use surrealdb_expr::expr::statements::{
	AlterStatement, IfelseStatement, InfoStatement, UpdateStatement,
};
use surrealdb_expr::expr::table_type::TableType;
use surrealdb_expr::expr::tokenizer::Tokenizer;
use surrealdb_expr::expr::visit::{MutVisitor, VisitMut};
use surrealdb_expr::expr::{
	AssignOperator, Block, Cond, Data, Expr, Field, Fields, Function, FunctionCall, Idiom, Kind,
	Literal, Output, Param, Part, RecordIdKeyLit, RecordIdLit, View,
};
use surrealdb_expr::val::Uuid;
use surrealdb_mysql::ast::expr::Expr as MyExpr;
use surrealdb_mysql::ast::literal::Literal as MyLiteral;
use surrealdb_mysql::ast::stmt::{
	AlterTableAction as MyAlterTableAction, AlterTableStmt as MyAlterTableStmt,
	ColumnDef as MyColumnDef, CreateDatabaseStmt as MyCreateDatabaseStmt,
	CreateIndexStmt as MyCreateIndexStmt, CreateTableStmt as MyCreateTableStmt,
	CreateViewStmt as MyCreateViewStmt, DropDatabaseStmt as MyDropDatabaseStmt,
	DropIndexStmt as MyDropIndexStmt, DropTableStmt as MyDropTableStmt,
	DropViewStmt as MyDropViewStmt, GeneratedStorage as MyGeneratedStorage,
	IndexKind as MyIndexKind, SelectItem as MySelectItem, Statement as MyStatement,
	TableConstraint as MyTableConstraint, TableIndex as MyTableIndex, TableRef as MyTableRef,
};
use surrealdb_mysql::index_names::{
	GivenIndexNameError, check_given_index_name, generated_index_name, primary_key_index_name,
	unique_index_name,
};
use surrealdb_pgsql::ToPgSql;
use surrealdb_pgsql::ast::expr::{Expr as PgExpr, TypeName};
use surrealdb_pgsql::ast::literal::Literal as PgLiteral;
use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, AlterTableStmt, ColumnConstraint, ColumnDef as PgColumnDef, ConstraintTiming,
	CreateIndexStmt, CreateTableAsStmt, CreateTableStmt as PgCreateTableStmt, CreateViewStmt,
	DropObjectType, DropStmt as PgDropStmt, GeneratedStorage as PgGeneratedStorage,
	IdentityGeneration, IdentityOptions, ReferentialAction as PgReferentialAction,
	RefreshMaterializedViewStmt, Statement as PgStatement, TableConstraint as PgTableConstraint,
};
use surrealdb_strand::{Strand, TableName};
use surrealdb_types::Decimal;

use super::default_text;
use super::foreign_key::{
	KeyColumn, alter as alter_field, alter_column, atomically, check_create_targets,
	check_target_exists, column_foreign_key, constraint_name, deferrable_delete_event, drop_key,
	engine_column_shape, existence_assertion_mysql, existence_assertion_with_timing,
	field_reference, field_reference_with_timing, key_name, link_kind, lower_add_foreign_key,
	null_rows_guard, pg_emulated_keys, release_targets, restate_set_default, table_foreign_keys,
};
use super::foreign_key_emulated::{
	ColumnChange, Dialect, check_index_kept, family_of, lookup_index, lower_column_change,
};
use super::foreign_key_mysql::{
	check_mysql_create_targets, lower_mysql_add_foreign_key, lower_mysql_drop_constraint,
	lower_mysql_drop_foreign_key, mysql_table_foreign_keys,
};
use super::write::{
	link_assignment, lower_mysql_expr, lower_mysql_view_expr, lower_pgsql_expr,
	lower_pgsql_view_query,
};
use crate::catalog::relations::{ConstraintTarget, constraint_target};
use crate::catalog::staged::StagedCatalog;
use crate::catalog::{
	BinderCatalog, ColumnAssert, DomainType, EmptyCatalog, ForeignKeyInfo, Relation, RelationKind,
	TableSchema, UserTypes, kind_admits_none, metadata,
};
use crate::declared_type::DeclaredSqlType;
use crate::dialect::SqlDialect;
use crate::error::PlanError;
use crate::functions::FunctionRegistry;
use crate::type_name::engine_type_name;

mod comment_on;
mod materialized;
mod rename_column;
mod rename_table;
mod security;

/// Whether the modifiers of a `float(p)` column request at most the 24 bits of mantissa that
/// PostgreSQL stores as `float4`. A `float` with no precision is `float8`.
fn has_single_precision(modifiers: &[String]) -> bool {
	modifiers.first().and_then(|p| p.trim().parse::<u32>().ok()).is_some_and(|p| p <= 24)
}

/// The most digits a `decimal` holds; a `numeric` of more is a `bigdecimal` (ADR 0014 D2).
const DECIMAL_DIGITS: u32 = 28;

/// The kind of a `numeric` or `decimal` column of `precision`: `decimal` up to 28 digits and
/// `bigdecimal` above, or with no precision, which in PostgreSQL is a `numeric` of any size.
pub(crate) fn decimal_kind(precision: Option<&str>) -> Kind {
	match precision.map(|p| p.trim().parse::<u32>()) {
		Some(Ok(p)) if p <= DECIMAL_DIGITS => Kind::Decimal,
		Some(Ok(_)) | Some(Err(_)) | None => Kind::BigDecimal,
	}
}

/// Expand PostgreSQL internal array type aliases (`_bool` -> `bool`, `_int4` -> `int4`, etc.).
fn strip_pg_underscore_array(name: &str) -> Option<&'static str> {
	match name {
		"_bool" => Some("bool"),
		"_int2" => Some("int2"),
		"_int4" => Some("int4"),
		"_int8" => Some("int8"),
		"_float4" => Some("float4"),
		"_float8" => Some("float8"),
		"_numeric" => Some("numeric"),
		"_money" => Some("money"),
		"_text" => Some("text"),
		"_varchar" => Some("varchar"),
		"_bpchar" => Some("bpchar"),
		"_char" => Some("char"),
		"_name" => Some("name"),
		"_citext" => Some("citext"),
		"_bytea" => Some("bytea"),
		"_uuid" => Some("uuid"),
		"_date" => Some("date"),
		"_time" => Some("time"),
		"_timetz" => Some("timetz"),
		"_timestamp" => Some("timestamp"),
		"_timestamptz" => Some("timestamptz"),
		"_interval" => Some("interval"),
		"_json" => Some("json"),
		"_jsonb" => Some("jsonb"),
		"_inet" => Some("inet"),
		"_cidr" => Some("cidr"),
		"_macaddr" => Some("macaddr"),
		"_macaddr8" => Some("macaddr8"),
		"_bit" => Some("bit"),
		"_varbit" => Some("varbit"),
		"_xml" => Some("xml"),
		"_oid" => Some("oid"),
		"_point" => Some("point"),
		"_lseg" => Some("lseg"),
		"_path" => Some("path"),
		"_polygon" => Some("polygon"),
		"_box" => Some("box"),
		"_line" => Some("line"),
		"_circle" => Some("circle"),
		_ => None,
	}
}

/// The declared SQL type of a PostgreSQL column: its type name, modifiers, and array dimensions,
/// in the canonical form [`DeclaredSqlType`] reads. A type the declaration cannot spell is refused.
pub(crate) fn pgsql_declared_type(
	type_name: &surrealdb_pgsql::ast::expr::TypeName,
) -> Result<SqlType, PlanError> {
	let name = type_name.name.parts.last().map_or("", String::as_str);
	let raw_base = name.trim_end_matches("[]");
	let lower_base = raw_base.to_ascii_lowercase();
	let (base, extra_dim) = match strip_pg_underscore_array(&lower_base) {
		Some(elem) => (elem, 1usize),
		None => (raw_base, 0usize),
	};
	let dimensions = type_name.array_bounds.len().max(name.matches("[]").count()) + extra_dim;
	let mut text = base.to_string();
	if !type_name.modifiers.is_empty() {
		text.push_str(&format!("({})", type_name.modifiers.join(",")));
	}
	for dimension in 0..dimensions {
		match type_name.array_bounds.get(dimension) {
			Some(Some(bound)) => text.push_str(&format!("[{bound}]")),
			Some(None) | None => text.push_str("[]"),
		}
	}
	declared_sql_type(SqlTypeDialect::PostgreSql, &text)
}

/// The declared SQL type of a PostgreSQL column of `type_name`: the base type of a domain, whose
/// values the column holds and whose text form, length and range the column checks, and otherwise
/// the type as written. The field's kind names the domain itself.
pub(crate) fn pgsql_column_declared_type(
	type_name: &surrealdb_pgsql::ast::expr::TypeName,
	catalog: &dyn BinderCatalog,
) -> Result<SqlType, PlanError> {
	match domain_of(type_name, catalog)? {
		Some(domain) => declared_sql_type(SqlTypeDialect::PostgreSql, &domain.base_type),
		None => pgsql_declared_type(type_name),
	}
}

/// The declared SQL type of a MySQL column, from the type as the column definition wrote it.
pub(crate) fn mysql_declared_type(type_str: &str) -> Result<SqlType, PlanError> {
	declared_sql_type(SqlTypeDialect::MySql, type_str)
}

/// Read `text` as a type of `dialect` and return its canonical form as the field's `SQL TYPE`.
fn declared_sql_type(dialect: SqlTypeDialect, text: &str) -> Result<SqlType, PlanError> {
	let declared = DeclaredSqlType::parse(dialect, text)
		.map_err(|err| PlanError::UnsupportedStatement(err.to_string()))?;
	Ok(SqlType {
		dialect,
		text: declared.canonical_text(),
	})
}

/// Map PostgreSQL TypeName to SurrealDB Kind. Integer and float widths follow PostgreSQL's
/// (`int2`/`int4`/`int8`, `float4`/`float8`) so a wire client sees the type it declared.
pub fn map_pgsql_type(type_name: &surrealdb_pgsql::ast::expr::TypeName) -> Kind {
	if super::vector_ddl::is_vector(type_name) {
		return super::vector_ddl::kind(type_name);
	}
	let raw_name = match type_name.name.parts.last() {
		Some(s) => s.to_ascii_lowercase(),
		None => return Kind::Any,
	};

	// Each dimension is one array level: `int[][]` is an array of arrays of `int`, and PostgreSQL
	// internal underscore names like `_bool` denote single-dimension arrays (`bool[]`).
	let raw_base = raw_name.trim_end_matches("[]");
	let (base_name, extra_dim) = match strip_pg_underscore_array(raw_base) {
		Some(elem) => (elem, 1usize),
		None => (raw_base, 0usize),
	};
	let dimensions = type_name.array_bounds.len().max(raw_name.matches("[]").count()) + extra_dim;

	let inner_kind = match base_name {
		"int2" | "smallint" | "smallserial" | "serial2" => Kind::I16,
		"int" | "integer" | "int4" | "serial" | "serial4" => Kind::I32,
		"int8" | "bigint" | "bigserial" | "serial8" => Kind::Int,
		"float4" | "real" => Kind::F32,
		"float" if has_single_precision(&type_name.modifiers) => Kind::F32,
		"float" | "float8" | "double precision" | "double" => Kind::Float,
		"numeric" | "decimal" | "dec" => {
			decimal_kind(type_name.modifiers.first().map(String::as_str))
		}
		// `money` is a decimal with two fractional digits; the declared type carries the scale.
		"money" => Kind::Decimal,
		// The object identifier types and the transaction id of 32 bits.
		"oid" | "regclass" | "regproc" | "regprocedure" | "regoper" | "regoperator" | "regtype"
		| "regnamespace" | "regrole" | "regconfig" | "regdictionary" | "regcollation" | "xid"
		| "cid" => Kind::U32,
		// The 64-bit transaction id and the write-ahead log position.
		"xid8" | "pg_lsn" => Kind::U64,
		"text" | "varchar" | "char" | "character" | "character varying" | "bpchar" | "string"
		| "name" | "citext" | "inet" | "cidr" | "macaddr" | "macaddr8" | "bit" | "bit varying"
		| "varbit" | "xml" | "tsvector" | "tsquery" | "jsonpath" | "tid" | "pg_snapshot"
		| "txid_snapshot" => Kind::String,
		"bool" | "boolean" => Kind::Bool,
		"date" => Kind::Date,
		"time" | "timetz" | "time with time zone" | "time without time zone" => Kind::Time,
		"timestamp" | "timestamp without time zone" => Kind::Timestamp,
		"timestamptz" | "timestamp with time zone" => Kind::Datetime,
		// An interval with a field qualifier, such as `interval day to second`, is an interval;
		// its declared SQL type truncates a written value to the qualifier's fields.
		"interval" => Kind::Interval,
		name if name.strip_prefix("interval ").is_some_and(|fields| {
			surrealdb_pgsql::ast::expr::INTERVAL_FIELD_QUALIFIERS.contains(&fields)
		}) =>
		{
			Kind::Interval
		}
		"uuid" => Kind::Uuid,
		// A JSON document is any JSON value; its declared SQL type restricts a write to the
		// values JSON can carry.
		"json" | "jsonb" => Kind::Any,
		"bytea" => Kind::Bytes,
		// Geometric types (ADR 0014 D6). An open or closed `path` is a line or a polygon ring, so
		// its kind admits both; `line` and `circle` are objects of a fixed shape.
		"point" => Kind::Geometry(vec![GeometryKind::Point]),
		"lseg" => Kind::Geometry(vec![GeometryKind::Line]),
		"path" => Kind::Geometry(vec![GeometryKind::Line, GeometryKind::Polygon]),
		"polygon" | "box" => Kind::Geometry(vec![GeometryKind::Polygon]),
		"line" | "circle" => Kind::Object,
		// A range's element kind is in its declared SQL type (ADR 0014 D1, D7), so every range
		// shares one kind, and a multirange is an array of them.
		"int4range" | "int8range" | "numrange" | "tsrange" | "tstzrange" | "daterange" => {
			Kind::Range
		}
		"int4multirange" | "int8multirange" | "nummultirange" | "tsmultirange"
		| "tstzmultirange" | "datemultirange" => Kind::Array(Box::new(Kind::Range), None),
		_ => Kind::Any,
	};

	(0..dimensions).fold(inner_kind, |kind, _| Kind::Array(Box::new(kind), None))
}

/// [`map_pgsql_type`], where a type name the mapping does not know is looked up as a user-defined
/// type in `catalog` (an enum, a domain or a composite type), and a column declared with one has
/// the kind that names it.
pub fn map_pgsql_type_in(
	type_name: &surrealdb_pgsql::ast::expr::TypeName,
	catalog: &dyn BinderCatalog,
) -> Kind {
	let kind = map_pgsql_type(type_name);
	// The innermost element, under every array dimension.
	let mut element = &kind;
	while let Kind::Array(inner, _) = element {
		element = inner;
	}
	if !matches!(element, Kind::Any) {
		return kind;
	}
	let Some(raw_name) = type_name.name.parts.last() else {
		return kind;
	};
	// The catalog holds a type under the engine's name for it; schema-qualified user types
	// outside `public`/`pg_catalog` are stored as `<schema>.<name>`.
	let name = engine_type_name(raw_name.trim_end_matches("[]"));
	let lowered = name.to_lowercase();
	let qualified = match type_name.name.parts.as_slice() {
		[schema, _]
			if !schema.eq_ignore_ascii_case("public")
				&& !schema.eq_ignore_ascii_case("pg_catalog") =>
		{
			Some((format!("{schema}.{name}"), format!("{}.{lowered}", schema.to_lowercase())))
		}
		_ => None,
	};
	if let Some(found) = qualified
		.as_ref()
		.and_then(|(q, ql)| catalog.enum_type(q).or_else(|| catalog.enum_type(ql)))
		.or_else(|| catalog.enum_type(&name))
		.or_else(|| catalog.enum_type(&lowered))
	{
		return with_element(&kind, Kind::Named(found.name));
	}
	if let Some(composite) = qualified
		.as_ref()
		.and_then(|(q, ql)| catalog.composite_type(q).or_else(|| catalog.composite_type(ql)))
		.or_else(|| catalog.composite_type(&name))
		.or_else(|| catalog.composite_type(&lowered))
	{
		return with_element(&kind, Kind::Named(composite.name));
	}
	if let Some(domain) = qualified
		.as_ref()
		.and_then(|(q, ql)| catalog.domain_type(q).or_else(|| catalog.domain_type(ql)))
		.or_else(|| catalog.domain_type(&name))
		.or_else(|| catalog.domain_type(&lowered))
	{
		return with_element(&kind, Kind::Named(domain.name));
	}
	kind
}

/// `shape` with its innermost element replaced by `element`, keeping each array level and bound.
fn with_element(shape: &Kind, element: Kind) -> Kind {
	if let Kind::Array(inner, len) = shape {
		Kind::Array(Box::new(with_element(inner, element)), *len)
	} else {
		element
	}
}

/// The user-defined domain a column of `type_name` is declared with, if it is one. An array of a
/// domain is refused.
pub(crate) fn domain_of(
	type_name: &surrealdb_pgsql::ast::expr::TypeName,
	catalog: &dyn BinderCatalog,
) -> Result<Option<DomainType>, PlanError> {
	let mut element = map_pgsql_type(type_name);
	while let Kind::Array(inner, _) = element {
		element = *inner;
	}
	if !matches!(element, Kind::Any) {
		return Ok(None);
	}
	let Some(raw_name) = type_name.name.parts.last() else {
		return Ok(None);
	};
	let name = engine_type_name(raw_name.trim_end_matches("[]"));
	let lowered = name.to_lowercase();
	let Some(domain) = catalog.domain_type(&name).or_else(|| catalog.domain_type(&lowered)) else {
		return Ok(None);
	};
	if !type_name.array_bounds.is_empty() || raw_name.ends_with("[]") {
		return Err(PlanError::unsupported(format!("an array of the domain \"{}\"", domain.name)));
	}
	Ok(Some(domain))
}

/// Lower the value a domain `CHECK` tests, which names the value under test as `VALUE`, to the
/// SurrealQL expression over `$value` that a column's `ASSERT` evaluates.
pub fn lower_pgsql_domain_check(
	check: &surrealdb_pgsql::ast::expr::Expr,
) -> Result<Expr, PlanError> {
	let mut lowered = lower_pgsql_expr(check)?;
	match lowered.visit_mut(&mut BindValue) {
		Ok(()) => Ok(lowered),
		Err(never) => match never {},
	}
}

/// Replaces each reference to the bare name `value` with the parameter `$value`.
struct BindValue;

impl MutVisitor for BindValue {
	type Error = std::convert::Infallible;

	fn visit_mut_expr(&mut self, expr: &mut Expr) -> Result<(), Self::Error> {
		if let Expr::Idiom(Idiom(parts)) = expr
			&& let [Part::Field(name)] = parts.as_slice()
			&& name.as_str().eq_ignore_ascii_case("value")
		{
			*expr = Expr::Param(Param::from("value".to_string()));
			return Ok(());
		}
		expr.visit_mut(self)
	}
}

/// Whether a MySQL `FLOAT(p)` column is stored in double precision: MySQL takes a lone precision
/// of 25 to 53 bits as `DOUBLE`. A `FLOAT` with no precision, a precision of at most 24, or the
/// `FLOAT(M,D)` form is single precision.
fn mysql_float_is_double(type_str: &str) -> bool {
	let Some((_, rest)) = type_str.split_once('(') else {
		return false;
	};
	let args = rest.split(')').next().unwrap_or("");
	!args.contains(',') && args.trim().parse::<u32>().is_ok_and(|p| p > 24)
}

/// The members of an `ENUM('a', 'b')` or `SET('a', 'b')` type text, in declaration order, with
/// a doubled quote read as one. `None` when the text holds no well-formed member list.
pub(crate) fn mysql_members(type_str: &str) -> Option<Vec<String>> {
	let open = type_str.find('(')?;
	let close = type_str.rfind(')')?;
	let mut chars = type_str.get(open + 1..close)?.chars().peekable();
	let mut members = Vec::new();
	loop {
		while chars.peek().is_some_and(|c| c.is_whitespace()) {
			chars.next();
		}
		if chars.next()? != '\'' {
			return None;
		}
		let mut member = String::new();
		loop {
			match chars.next()? {
				'\'' if chars.peek() == Some(&'\'') => {
					chars.next();
					member.push('\'');
				}
				'\'' => break,
				c => member.push(c),
			}
		}
		members.push(member);
		while chars.peek().is_some_and(|c| c.is_whitespace()) {
			chars.next();
		}
		match chars.next() {
			None => return Some(members),
			Some(',') => {}
			Some(_) => return None,
		}
	}
}

/// The most members a MySQL `SET` holds.
pub(crate) const MYSQL_SET_MEMBER_LIMIT: usize = 64;

/// Refuses a MySQL `SET` column of more than [`MYSQL_SET_MEMBER_LIMIT`] members.
pub(crate) fn check_mysql_set_limit(type_str: &str) -> Result<(), PlanError> {
	let lower = type_str.trim_start().to_ascii_lowercase();
	if lower.starts_with("set")
		&& !lower.starts_with("set_")
		&& let Some(members) = mysql_members(type_str)
		&& members.len() > MYSQL_SET_MEMBER_LIMIT
	{
		return Err(PlanError::unsupported(format!(
			"a SET column holds at most {MYSQL_SET_MEMBER_LIMIT} members, not {}",
			members.len()
		)));
	}
	Ok(())
}

/// Map MySQL data_type string to SurrealDB Kind. Integer widths follow MySQL's (`tinyint` 8 bits,
/// `smallint` 16, `mediumint` and `int` 32, `bigint` 64) and a trailing `UNSIGNED` or `ZEROFILL`
/// selects the unsigned kind of the same width. `BIGINT UNSIGNED` and `SERIAL` are `u64`, which
/// holds every value of the column they declare; the aliases name the same kinds as the types they
/// abbreviate.
pub fn map_mysql_type(type_str: &str) -> Kind {
	let lower = type_str.to_ascii_lowercase();
	let without_paren = lower.split('(').next().unwrap_or(&lower).trim();
	let first_word = without_paren.split_whitespace().next().unwrap_or("").trim();

	// A name of several words is not known by its first word alone.
	match without_paren {
		"double precision" => return Kind::Float,
		"national char"
		| "national character"
		| "national varchar"
		| "national char varying"
		| "national character varying"
		| "character varying"
		| "long"
		| "long varchar" => return Kind::String,
		"long varbinary" => return Kind::Bytes,
		_ => {}
	}

	// `ZEROFILL` implies `UNSIGNED`.
	let unsigned = lower.split_whitespace().any(|w| w == "unsigned" || w == "zerofill");

	match first_word {
		"tinyint" | "int1" if unsigned => Kind::U8,
		"tinyint" | "int1" => Kind::I8,
		"smallint" | "int2" if unsigned => Kind::U16,
		"smallint" | "int2" => Kind::I16,
		"mediumint" | "middleint" | "int3" | "int" | "integer" | "int4" if unsigned => Kind::U32,
		"mediumint" | "middleint" | "int3" | "int" | "integer" | "int4" => Kind::I32,
		"bigint" | "int8" if unsigned => Kind::U64,
		"bigint" | "int8" => Kind::Int,
		"serial" => Kind::U64,
		"float4" => Kind::F32,
		"float8" => Kind::Float,
		"float" if mysql_float_is_double(&lower) => Kind::Float,
		"float" => Kind::F32,
		"double" | "real" => Kind::Float,
		"decimal" | "dec" | "numeric" | "fixed" => {
			// MySQL `DECIMAL` without a precision is `DECIMAL(10,0)`.
			let precision = lower
				.split_once('(')
				.map(|(_, rest)| rest.split([',', ')']).next().unwrap_or("").trim());
			decimal_kind(Some(precision.unwrap_or("10")))
		}
		"enum" => match mysql_members(type_str) {
			Some(members) if !members.is_empty() => Kind::Enum(members),
			Some(_) | None => Kind::String,
		},
		"set" => match mysql_members(type_str) {
			Some(members) if !members.is_empty() => Kind::Set(Box::new(Kind::Enum(members)), None),
			Some(_) | None => Kind::String,
		},
		"char" | "nchar" | "varchar" | "nvarchar" | "tinytext" | "text" | "mediumtext"
		| "longtext" => Kind::String,
		"bool" | "boolean" => Kind::Bool,
		"date" => Kind::Date,
		// A MySQL `TIME` is a signed duration of up to 838:59:59, not a time of day.
		"time" => Kind::Interval,
		"datetime" => Kind::Timestamp,
		"timestamp" => Kind::Datetime,
		// A `YEAR` also takes text, which it reads differently from a number ('0' is 2000); the
		// declared type's validation stores either as the year it names.
		"year" => Kind::Either(vec![Kind::U16, Kind::String]),
		// A JSON document is any JSON value; its declared SQL type restricts a write to the
		// values JSON can carry.
		"json" => Kind::Any,
		"binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => Kind::Bytes,
		// `BIT(n)` for n in 1 to 64 is the unsigned integer of its bits.
		"bit" => Kind::U64,
		"vector" => super::vector_ddl::mysql_kind(&lower),
		// Spatial types (ADR 0014 D6). `GEOMETRY` admits every geometry kind.
		"geometry" => Kind::Geometry(Vec::new()),
		"point" => Kind::Geometry(vec![GeometryKind::Point]),
		"linestring" => Kind::Geometry(vec![GeometryKind::Line]),
		"polygon" => Kind::Geometry(vec![GeometryKind::Polygon]),
		"multipoint" => Kind::Geometry(vec![GeometryKind::MultiPoint]),
		"multilinestring" => Kind::Geometry(vec![GeometryKind::MultiLine]),
		"multipolygon" => Kind::Geometry(vec![GeometryKind::MultiPolygon]),
		"geometrycollection" | "geomcollection" => Kind::Geometry(vec![GeometryKind::Collection]),
		_ => Kind::Any,
	}
}

/// The text of the string literal that `default` is, and the type it is cast to when it is written
/// as `'text'::type`, looking through any depth of parentheses.
fn string_default(default: &PgExpr) -> Option<(&str, Option<&TypeName>)> {
	if let PgExpr::Grouping {
		expr,
		..
	} = default
	{
		return string_default(expr);
	}
	if let PgExpr::Literal {
		lit: PgLiteral::String(text),
		..
	} = default
	{
		return Some((text, None));
	}
	if let PgExpr::TypeCast {
		expr,
		data_type,
		..
	} = default
		&& let (text, None) = string_default(expr)?
	{
		return Some((text, Some(data_type)));
	}
	None
}

/// The type that the string literal of a default is read as for a column of `data_type`: the type
/// itself, or the base type of the domain the column is of, whose values the column holds.
fn default_column_type(
	data_type: &TypeName,
	domain: Option<&DomainType>,
) -> Result<TypeName, PlanError> {
	let Some(domain) = domain else {
		return Ok(data_type.clone());
	};
	surrealdb_pgsql::Parser::new(&domain.base_type)
		.and_then(|mut parser| parser.parse_type_name())
		.map_err(|error| {
			PlanError::Custom(format!(
				"the base type \"{}\" of the domain \"{}\" is not read: {error}",
				domain.base_type, domain.name
			))
		})
}

/// Refuse a column `DEFAULT` that draws a sequence with a `MINVALUE`, a `MAXVALUE`, `CYCLE` or a
/// negative `INCREMENT`: a default is stored as the engine's `sequence::nextval`, which reads no
/// bound and counts up, while `nextval` in a statement reads the bounds and the direction when the
/// statement is lowered (`lower::expr`), so the default would draw past them, or count the wrong
/// way. A sequence bounded only by its `AS` type, as `pg_dump` declares the
/// sequence of a serial column, is drawn by a default up to the range of `bigint`.
///
/// The sequence a `nextval` names is read as `nextval` reads it
/// ([`crate::lower::expr::normalize_pg_sequence_literal`]), schema and quotes aside, and compared
/// with each sequence whatever the case. A `nextval` whose name is no literal could draw any
/// sequence, so it is refused while any sequence has bounds of its own.
fn refuse_bounded_sequence_default(
	default: &PgExpr,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	let mut drawn = Vec::new();
	default_sequence_draws(default, &mut drawn);
	if drawn.is_empty() {
		return Ok(());
	}
	let unqualified =
		|name: &str| name.rsplit('.').next().unwrap_or(name).trim_matches('"').to_ascii_lowercase();
	for seq in catalog.user_sequences() {
		if !seq.has_explicit_bounds() {
			continue;
		}
		let draws = drawn.iter().any(|name| match name {
			Some(name) => {
				name.eq_ignore_ascii_case(&seq.name) || unqualified(name) == unqualified(&seq.name)
			}
			None => true,
		});
		if draws {
			return Err(unsupported_ddl(format!(
				"a column DEFAULT that draws the sequence {} with MINVALUE, MAXVALUE, CYCLE or a \
				 negative INCREMENT",
				seq.name
			)));
		}
	}
	Ok(())
}

/// The sequences the `nextval` calls in `expr` draw, each as
/// [`crate::lower::expr::normalize_pg_sequence_literal`] reads a name written as text, alone or
/// cast. `None` stands for a call whose name is no literal, and for a call inside an expression
/// this walk does not enter, so that every call is accounted for.
fn default_sequence_draws(expr: &PgExpr, drawn: &mut Vec<Option<String>>) {
	if matches!(expr, PgExpr::Literal { .. } | PgExpr::ColumnRef(_) | PgExpr::Param { .. }) {
		return;
	}
	if let PgExpr::FunctionCall {
		name,
		args,
		filter,
		..
	} = expr
	{
		if name.parts.last().is_some_and(|part| part.eq_ignore_ascii_case("nextval")) {
			let mut first = args.first();
			while let Some(
				PgExpr::TypeCast {
					expr,
					..
				}
				| PgExpr::Grouping {
					expr,
					..
				},
			) = first
			{
				first = Some(expr.as_ref());
			}
			drawn.push(
				if let Some(PgExpr::Literal {
					lit: PgLiteral::String(name),
					..
				}) = first
				{
					Some(crate::lower::expr::normalize_pg_sequence_literal(name))
				} else {
					None
				},
			);
		}
		for arg in args {
			default_sequence_draws(arg, drawn);
		}
		if let Some(filter) = filter {
			default_sequence_draws(filter, drawn);
		}
	} else if let PgExpr::TypeCast {
		expr,
		..
	}
	| PgExpr::Grouping {
		expr,
		..
	}
	| PgExpr::UnaryOp {
		expr,
		..
	}
	| PgExpr::Collate {
		expr,
		..
	} = expr
	{
		default_sequence_draws(expr, drawn);
	} else if let PgExpr::BinaryOp {
		left,
		right,
		..
	} = expr
	{
		default_sequence_draws(left, drawn);
		default_sequence_draws(right, drawn);
	} else if let PgExpr::Case {
		operand,
		branches,
		else_expr,
		..
	} = expr
	{
		for expr in operand.iter().chain(else_expr.iter()) {
			default_sequence_draws(expr, drawn);
		}
		for branch in branches {
			default_sequence_draws(&branch.when, drawn);
			default_sequence_draws(&branch.then, drawn);
		}
	} else if expr.to_pgsql_string().to_ascii_lowercase().contains("nextval") {
		drawn.push(None);
	}
}

/// The default `default` of a PostgreSQL column of `data_type`, lowered. PostgreSQL reads an
/// untyped string literal as a value of the column's type, so `numeric DEFAULT '100'` is the
/// number 100 and `boolean DEFAULT 'yes'` is true; the field definition takes the value as it is,
/// so the text is read as the input function of the type reads it (see [`default_text::read`]),
/// whether it is parenthesised or cast to a type, and the value is then assigned to the column as
/// PostgreSQL assigns it: `numeric(5,2) DEFAULT '1.999'::numeric` is 2.00 and
/// `timestamp(0) DEFAULT '2020-01-02 03:04:05.9'` is `2020-01-02 03:04:06`. A column of a domain
/// reads the text as its base type does (`domain`). A text column, a column of a type that is not
/// mapped to a kind (an enum), and an array or JSON column, whose literal is the text of a
/// document that no cast reads, keep the literal, and so does any default that is not a string
/// literal, alone or cast once.
fn lower_pgsql_default(
	default: &PgExpr,
	data_type: &TypeName,
	domain: Option<&DomainType>,
) -> Result<Expr, PlanError> {
	if let Some((text, cast)) = string_default(default) {
		let column_type = default_column_type(data_type, domain)?;
		if let Some(value) = default_text::read(&column_type, cast, text)? {
			return Ok(value);
		}
	}
	lower_pgsql_default_expr(default)
}

/// A default that is no string literal, lowered. The `uuid-ossp` function `uuid_generate_v4()`
/// draws what `gen_random_uuid()` does and lowers to the same call; the definition holds it as
/// [`crate::column_default::ossp_uuid_v4_default`], so that the catalog lists the default under the
/// name the client wrote.
fn lower_pgsql_default_expr(default: &PgExpr) -> Result<Expr, PlanError> {
	let mut call = default;
	while let PgExpr::Grouping {
		expr,
		..
	} = call
	{
		call = expr;
	}
	if let PgExpr::FunctionCall {
		name,
		args,
		distinct: false,
		order_by,
		filter: None,
		over: None,
		..
	} = call
		&& args.is_empty()
		&& order_by.is_empty()
		&& name.parts.last().is_some_and(|part| part == "uuid_generate_v4")
		&& name.parts.len() <= 2
	{
		lower_pgsql_expr(default)?;
		return Ok(crate::column_default::ossp_uuid_v4_default());
	}
	if let PgExpr::TypeCast {
		expr,
		data_type,
		..
	} = call
		&& data_type.array_bounds.is_empty()
		&& let Some((text, Some(inner_cast))) = string_default(expr)
		&& text.eq_ignore_ascii_case("now")
		&& inner_cast.array_bounds.is_empty()
		&& inner_cast.name.parts.last().is_some_and(|p| {
			p.eq_ignore_ascii_case("text")
				|| p.eq_ignore_ascii_case("varchar")
				|| p.eq_ignore_ascii_case("character varying")
		}) && let Some(target) = data_type.name.parts.last()
	{
		let lower = target.to_ascii_lowercase();
		let kind = match lower.as_str() {
			"date" => Some(crate::column_default::PgNowKind::Date),
			"time" | "time without time zone" => Some(crate::column_default::PgNowKind::Time),
			"timetz" | "time with time zone" => Some(crate::column_default::PgNowKind::TimeTz),
			"timestamp" | "timestamp without time zone" => {
				Some(crate::column_default::PgNowKind::Timestamp)
			}
			"timestamptz" | "timestamp with time zone" => {
				Some(crate::column_default::PgNowKind::TimestampTz)
			}
			_ => None,
		};
		if let Some(kind) = kind {
			let precision = if kind == crate::column_default::PgNowKind::Date {
				None
			} else {
				data_type
					.modifiers
					.first()
					.and_then(|m| m.trim().parse::<u8>().ok())
					.map(|p| p.min(6))
			};
			return Ok(crate::column_default::pg_now_text_default(kind, precision));
		}
	}
	lower_pgsql_expr(default)
}

/// The kind a string literal used as the `DEFAULT` of a MySQL column of `data_type` is cast to, if
/// it is cast at all: the kind the column is declared as ([`map_mysql_type`]), so `TINYINT
/// DEFAULT '1'` is a number of the width of the column and `DECIMAL(10,2) DEFAULT '100'` is the
/// number 100. Only the kinds that a text reads as are cast: the numbers, `BOOL`, the dates and
/// timestamps and the binary types. The literal of a column of any other kind (text, `TIME`,
/// `YEAR`, `ENUM`, `SET`, `JSON`) is kept as it is, for the column's declared type to read.
fn mysql_default_cast_kind(data_type: &str) -> Option<Kind> {
	let kind = map_mysql_type(data_type);
	matches!(
		kind,
		Kind::Bool
			| Kind::I8
			| Kind::U8
			| Kind::I16
			| Kind::U16
			| Kind::I32
			| Kind::U32
			| Kind::U64
			| Kind::Int
			| Kind::F32
			| Kind::Float
			| Kind::Decimal
			| Kind::BigDecimal
			| Kind::Date
			| Kind::Timestamp
			| Kind::Datetime
			| Kind::Interval
			| Kind::Bytes
	)
	.then_some(kind)
}

/// The characters that MySQL skips around a number it reads from a string.
fn is_mysql_space(c: char) -> bool {
	matches!(c, ' ' | '\t' | '\n' | '\x0B' | '\x0C' | '\r')
}

/// The refusal of the default `text` of the MySQL column `column`, which MySQL answers with error
/// 1067 (`Invalid default value`): the table is not created, or the column not added or changed,
/// and no other value is stored in its place.
fn mysql_invalid_default(column: &str, text: &str, why: &str) -> PlanError {
	PlanError::Custom(format!("Invalid default value for '{column}': '{text}' {why}"))
}

/// The integer that `text` is for MySQL, as whether it has a minus sign and its digits without the
/// leading zeros (none for zero): digits with an optional sign and whitespace around them, nothing
/// else. `None` for any other text, a decimal or an exponent form included.
fn mysql_integer_text(text: &str) -> Option<(bool, &str)> {
	let number = text.trim_matches(is_mysql_space);
	let negative = number.starts_with('-');
	let digits = number.strip_prefix(['+', '-']).unwrap_or(number);
	(!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
		.then(|| (negative, digits.trim_start_matches('0')))
}

/// Whether the `digits` of an integer, without leading zeros, are a number no larger than
/// `largest`, written in the same way.
fn digits_at_most(digits: &str, largest: &str) -> bool {
	digits.len() < largest.len() || (digits.len() == largest.len() && digits <= largest)
}

/// Whether `text`, the default of a `BOOL` or `BOOLEAN` column, is true. MySQL holds such a column
/// as the signed `TINYINT(1)` and reads the text as it reads a number for an integer column, so an
/// integer from -128 to 127, signed or not and surrounded by whitespace or not, is true unless it
/// is zero. Any other text is refused with the reason: a decimal or an exponent form is not read
/// as a number here, and an integer beyond the range of `TINYINT` is out of range.
fn mysql_boolean_default(text: &str) -> Result<bool, &'static str> {
	let Some((negative, magnitude)) = mysql_integer_text(text) else {
		return Err("is not an integer");
	};
	if !digits_at_most(
		magnitude,
		if negative {
			"128"
		} else {
			"127"
		},
	) {
		return Err("is out of range for BOOLEAN, a TINYINT(1) of -128 to 127");
	}
	Ok(!magnitude.is_empty())
}

/// The precision and the scale that a MySQL `DECIMAL`, `DEC`, `NUMERIC` or `FIXED` column of
/// `data_type` declares: `(M, D)` as written, `(M, 0)` for `(M)` and `(10, 0)` for neither. `None`
/// when what is written is not a precision from 1 to 65 and a scale from 0 to 30 that is no larger
/// than the precision.
fn mysql_decimal_typmod(data_type: &str) -> Option<(i64, i64)> {
	let Some((_, rest)) = data_type.split_once('(') else {
		return Some((10, 0));
	};
	let mut parts = rest.split(')').next().unwrap_or("").split(',').map(|part| part.trim().parse());
	let precision: i64 = parts.next()?.ok()?;
	let scale: i64 = parts.next().unwrap_or(Ok(0)).ok()?;
	(parts.next().is_none()
		&& (1..=65).contains(&precision)
		&& (0..=30).contains(&scale)
		&& scale <= precision)
		.then_some((precision, scale))
}

/// The number that `text`, the default of the MySQL `DECIMAL` column `column` of `data_type`, is
/// as plain decimal text. MySQL converts the number to the declared scale `D` when it assigns it
/// to the column: it rounds to `D` digits after the point, half away from zero, and refuses a
/// number that then has more than `M - D` digits before it (see [`mysql_decimal_typmod`]). A
/// number that rounds to zero is zero. The text is plain decimal digits with an optional sign and
/// point and whitespace around it.
///
/// Anything else is refused rather than stored as a different value: text that is not written so
/// (an exponent included), a negative number for an `UNSIGNED` column, and a precision or scale
/// that MySQL does not accept. A column of up to 28 digits is a `decimal` and a wider one a
/// `bigdecimal`, which holds every number a `DECIMAL(65,30)` does.
fn mysql_decimal_default(text: &str, column: &str, data_type: &str) -> Result<String, PlanError> {
	let refuse = |why: &str| mysql_invalid_default(column, text, why);
	let Some((precision, scale)) = mysql_decimal_typmod(data_type) else {
		return Err(refuse(
			"is not covered: the precision and scale of the column are not ones MySQL accepts",
		));
	};
	let number = text.trim_matches(is_mysql_space);
	let negative = number.starts_with('-');
	let digits = number.strip_prefix(['+', '-']).unwrap_or(number);
	let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
	if (whole.is_empty() && fraction.is_empty())
		|| !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit())
	{
		return Err(refuse("is not a number written as digits with an optional sign and point"));
	}
	if negative && data_type.to_ascii_lowercase().split_whitespace().any(|word| word == "unsigned")
	{
		return Err(refuse("is negative, which an UNSIGNED column does not take"));
	}
	let sign = if negative {
		"-"
	} else {
		""
	};
	let held = default_text::Held::of(&map_mysql_type(data_type));
	default_text::read_numeric(&format!("{sign}{digits}"), &[(precision, scale)], held).map_err(
		|rejection| match rejection {
			default_text::Rejection::Range => {
				refuse(&format!("is out of range for DECIMAL({precision},{scale})"))
			}
			default_text::Rejection::Unsupported(why) => refuse(&format!("is not covered: {why}")),
			default_text::Rejection::Syntax | default_text::Rejection::Hex(_) => {
				refuse("is not a number written as digits with an optional sign and point")
			}
		},
	)
}

/// The lower-case name of the MySQL type `data_type` (`int` for `INT(11) UNSIGNED`) and whether it
/// is `UNSIGNED`.
fn mysql_type_name(data_type: &str) -> (String, bool) {
	let lower = data_type.to_ascii_lowercase();
	let name = lower.split('(').next().unwrap_or("").split_whitespace().next().unwrap_or("");
	// `ZEROFILL` implies `UNSIGNED`.
	let unsigned = lower.split_whitespace().any(|word| word == "unsigned" || word == "zerofill");
	(name.to_owned(), unsigned)
}

/// The largest magnitudes, as digits, of the negative and of the positive values of the MySQL
/// integer type `name`: `0` and the largest value for an `UNSIGNED` one.
fn mysql_integer_limits(name: &str, unsigned: bool) -> Option<(&'static str, &'static str)> {
	Some(match (name, unsigned) {
		("tinyint" | "int1", false) => ("128", "127"),
		("tinyint" | "int1", true) => ("0", "255"),
		("smallint" | "int2", false) => ("32768", "32767"),
		("smallint" | "int2", true) => ("0", "65535"),
		("mediumint" | "middleint" | "int3", false) => ("8388608", "8388607"),
		("mediumint" | "middleint" | "int3", true) => ("0", "16777215"),
		("int" | "integer" | "int4", false) => ("2147483648", "2147483647"),
		("int" | "integer" | "int4", true) => ("0", "4294967295"),
		("bigint" | "int8", false) => ("9223372036854775808", "9223372036854775807"),
		("bigint" | "int8", true) => ("0", "18446744073709551615"),
		_ => return None,
	})
}

/// The integer that `text`, the default of the MySQL integer column `column` of `data_type`, is,
/// as the canonical text of a number the column holds: digits with an optional sign and whitespace
/// around them, without the leading zeros and the plus sign. The text is refused, rather than
/// stored as a different number, when it is not written so (a decimal, an exponent and a
/// trailing text included), when it is outside the range of the type (`TINYINT` to `BIGINT`,
/// signed or `UNSIGNED`, `MEDIUMINT` included), and when it has a minus sign for an `UNSIGNED`
/// column.
fn mysql_integer_default(text: &str, column: &str, data_type: &str) -> Result<String, PlanError> {
	let refuse = |why: &str| mysql_invalid_default(column, text, why);
	let Some((negative, magnitude)) = mysql_integer_text(text) else {
		return Err(refuse("is not an integer"));
	};
	let (name, unsigned) = mysql_type_name(data_type);
	let Some((smallest, largest)) = mysql_integer_limits(&name, unsigned) else {
		return Err(refuse("is not covered: the type of the column is not a MySQL integer type"));
	};
	if unsigned && negative {
		return Err(refuse("is negative, which an UNSIGNED column does not take"));
	}
	if !digits_at_most(
		magnitude,
		if negative {
			smallest
		} else {
			largest
		},
	) {
		let label = name.to_ascii_uppercase();
		let label = if unsigned {
			format!("{label} UNSIGNED")
		} else {
			label
		};
		return Err(refuse(&format!("is out of range for {label}")));
	}
	Ok(if magnitude.is_empty() {
		"0".to_owned()
	} else if negative {
		format!("-{magnitude}")
	} else {
		magnitude.to_owned()
	})
}

/// The number that `text`, the default of the MySQL `FLOAT`, `DOUBLE` or `REAL` column `column` of
/// `data_type` held as `kind`, is, as the canonical text of the number the column holds: digits
/// with an optional point, exponent and sign, and whitespace around them, as a numeric literal of
/// MySQL is written. The text is refused, rather than stored as a different number, when it is
/// not written so (`inf` and `nan` included), when it overflows the type or is a number other than
/// zero that the type holds as zero, when it has a minus sign for an `UNSIGNED` column, and, for
/// the non-standard `FLOAT(M,D)` form, when it has more than `M - D` digits before the point or
/// more than `D` after it. MySQL rounds to `D` digits, and the manual leaves the rounding of an
/// approximate value to the C library, so a number that would be rounded is not covered.
fn mysql_float_default(
	text: &str,
	column: &str,
	data_type: &str,
	kind: &Kind,
) -> Result<String, PlanError> {
	let refuse = |why: &str| mysql_invalid_default(column, text, why);
	let not_a_number =
		"is not a number written as digits with an optional sign, point and exponent";
	let number = text.trim_matches(is_mysql_space);
	let negative = number.starts_with('-');
	let unsigned_text = number.strip_prefix(['+', '-']).unwrap_or(number);
	let (mantissa, exponent) = match unsigned_text.split_once(['e', 'E']) {
		Some((mantissa, exponent)) => (mantissa, Some(exponent)),
		None => (unsigned_text, None),
	};
	let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
	let all_digits = |digits: &str| digits.bytes().all(|b| b.is_ascii_digit());
	if (whole.is_empty() && fraction.is_empty())
		|| !all_digits(whole)
		|| !all_digits(fraction)
		|| exponent.is_some_and(|exponent| {
			let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
			digits.is_empty() || !all_digits(digits)
		}) {
		return Err(refuse(not_a_number));
	}
	let (name, unsigned) = mysql_type_name(data_type);
	if negative && unsigned {
		return Err(refuse("is negative, which an UNSIGNED column does not take"));
	}
	let canonical = format!(
		"{}{unsigned_text}",
		if negative {
			"-"
		} else {
			""
		}
	);
	let (finite, zero) = if matches!(kind, Kind::F32) {
		let value: f32 = canonical.parse().map_err(|_| refuse(not_a_number))?;
		(value.is_finite(), value == 0.0)
	} else {
		let value: f64 = canonical.parse().map_err(|_| refuse(not_a_number))?;
		(value.is_finite(), value == 0.0)
	};
	if !finite {
		return Err(refuse(&format!("is out of range for {}", name.to_ascii_uppercase())));
	}
	if zero && whole.bytes().chain(fraction.bytes()).any(|b| b != b'0') {
		return Err(refuse("is not covered: the column holds it as zero"));
	}
	if let Some((_, rest)) = data_type.split_once('(')
		&& rest.contains(',')
	{
		let invalid =
			"is not covered: the precision and scale of the column are not ones MySQL accepts";
		let mut parts =
			rest.split(')').next().unwrap_or("").split(',').map(|part| part.trim().parse());
		let (Some(Ok(precision)), Some(Ok(scale)), None) =
			(parts.next(), parts.next(), parts.next())
		else {
			return Err(refuse(invalid));
		};
		let (precision, scale): (i64, i64) = (precision, scale);
		if !(1..=255).contains(&precision) || !(0..=30).contains(&scale) || scale > precision {
			return Err(refuse(invalid));
		}
		let label = format!("{}({precision},{scale})", name.to_ascii_uppercase());
		let read = |typmods: &[(i64, i64)]| {
			default_text::read_numeric(&canonical, typmods, default_text::Held::BigDecimal).map_err(
				|rejection| match rejection {
					default_text::Rejection::Range => {
						refuse(&format!("is out of range for {label}"))
					}
					default_text::Rejection::Unsupported(why) => {
						refuse(&format!("is not covered: {why}"))
					}
					default_text::Rejection::Syntax | default_text::Rejection::Hex(_) => {
						refuse(not_a_number)
					}
				},
			)
		};
		// The same number with the scale of the column is the same number with its zeros.
		let without_zeros = |text: String| {
			if text.contains('.') {
				text.trim_end_matches('0').trim_end_matches('.').to_owned()
			} else {
				text
			}
		};
		if without_zeros(read(&[])?) != without_zeros(read(&[(precision, scale)])?) {
			return Err(refuse(&format!(
				"is not covered: it has more than {scale} digits after the point, which {label} rounds"
			)));
		}
	}
	Ok(canonical)
}

/// Why the string default of a MySQL column of `data_type` is not read, for the types that are held
/// as the integer kind of an integer type and are not one: a `BIT(n)` is held as a `u64` and
/// `SERIAL` as the `BIGINT UNSIGNED` it abbreviates. The manual gives the bits of a `BIT` column as
/// a bit-value literal and does not say how a string is assigned to it, and it does not say what
/// the default of an `AUTO_INCREMENT` column is, so neither is read as a number: the default is
/// refused rather than stored as a number MySQL may read differently.
fn mysql_string_default_not_covered(data_type: &str) -> Option<&'static str> {
	match mysql_type_name(data_type).0.as_str() {
		"bit" => Some(
			"is not covered: the manual does not say how a string is assigned to a BIT column; \
			 write the default as a number",
		),
		"serial" => Some(
			"is not covered: SERIAL is an alias for BIGINT UNSIGNED NOT NULL AUTO_INCREMENT UNIQUE, \
			 and the manual does not say what the default of an AUTO_INCREMENT column is",
		),
		_ => None,
	}
}

/// The default `default` of the MySQL column `column` of `data_type`, lowered: a string literal is
/// cast to the type of the column (see [`mysql_default_cast_kind`]). For a `BOOL` or `BOOLEAN`
/// column it is read as a number and refused when it is not an integer of a `TINYINT` (see
/// [`mysql_boolean_default`]). For any other number type it is read as MySQL reads a number from a
/// string and the canonical text is what is cast: an integer column refuses what is not an
/// integer of its range (see [`mysql_integer_default`]), a float column what is not a number it
/// holds (see [`mysql_float_default`]), and a `DECIMAL` column converts the number to the declared
/// precision and scale and refuses one that does not fit (see [`mysql_decimal_default`]). A `BIT`
/// or `SERIAL` column refuses a string (see [`mysql_string_default_not_covered`]).
fn lower_mysql_default(
	default: &MyExpr,
	default_parenthesized: bool,
	column: &str,
	data_type: &str,
) -> Result<Expr, PlanError> {
	if default_parenthesized
		&& matches!(
			default,
			MyExpr::FunctionCall { name, args, .. }
				if name.eq_ignore_ascii_case("now") && args.is_empty()
		) {
		return Ok(crate::column_default::mysql_now_expr_default());
	}
	let lowered = lower_mysql_expr(default)?;
	if let MyExpr::Literal(MyLiteral::String(text), _) = default
		&& let Some(why) = mysql_string_default_not_covered(data_type)
	{
		return Err(mysql_invalid_default(column, text, why));
	}
	if let MyExpr::Literal(MyLiteral::String(text), _) = default
		&& let Some(kind) = mysql_default_cast_kind(data_type)
	{
		if matches!(kind, Kind::Bool) {
			let value = mysql_boolean_default(text)
				.map_err(|why| mysql_invalid_default(column, text, why))?;
			return Ok(Expr::Literal(Literal::Bool(value)));
		}
		let number = if matches!(kind, Kind::Decimal | Kind::BigDecimal) {
			Some(mysql_decimal_default(text, column, data_type)?)
		} else if matches!(
			kind,
			Kind::I8
				| Kind::U8 | Kind::I16
				| Kind::U16 | Kind::I32
				| Kind::U32 | Kind::U64
				| Kind::Int
		) {
			Some(mysql_integer_default(text, column, data_type)?)
		} else if matches!(kind, Kind::F32 | Kind::Float) {
			Some(mysql_float_default(text, column, data_type, &kind)?)
		} else {
			None
		};
		let value = match number {
			Some(number) => Expr::Literal(Literal::String(Strand::from(number))),
			None => lowered,
		};
		return Ok(super::write::cast_to_kind(kind, value));
	}
	Ok(lowered)
}

/// Whether a column of `kind` can hold `NONE`, where a domain admits it exactly when it is not
/// declared `NOT NULL`.
fn column_admits_none(kind: &Kind, catalog: &dyn BinderCatalog) -> bool {
	if let Kind::Either(kinds) = kind {
		kinds.iter().any(|kind| column_admits_none(kind, catalog))
	} else if let Kind::Named(name) = kind
		&& let Some(domain) = catalog.domain_type(name)
	{
		!domain.not_null
	} else {
		kind_admits_none(kind)
	}
}

/// Whether `kind` is a user-defined domain.
fn names_domain(kind: &Kind, catalog: &dyn BinderCatalog) -> bool {
	matches!(kind, Kind::Named(name) if catalog.domain_type(name).is_some())
}

/// The type of a column that may hold NULL unless a constraint forbids it, so
/// a column added to a table with rows accepts the rows that have no value.
pub(crate) fn column_kind(
	data_type: &surrealdb_pgsql::ast::expr::TypeName,
	not_null: bool,
	catalog: &dyn BinderCatalog,
) -> Kind {
	let base_kind = map_pgsql_type_in(data_type, catalog);
	// A domain says itself whether its column admits NULL.
	if not_null || names_domain(&base_kind, catalog) || matches!(base_kind, Kind::Any) {
		base_kind
	} else {
		Kind::either(vec![Kind::None, Kind::Null, base_kind])
	}
}

/// Whether a column of `kind` holds an object (`line`, `circle`, an array of them, or one that may
/// be NULL). Its field is `FLEXIBLE`, so an object keeps the keys it is written with in the
/// SCHEMAFULL table `CREATE TABLE` defines. A `json` or `jsonb` column, or an array of them, is not
/// `FLEXIBLE`, which only a kind holding an object may be: its kind holds `any` where a document
/// is, and the write path admits whatever a value of `any` holds.
fn holds_object(kind: &Kind) -> bool {
	match kind {
		Kind::Object => true,
		Kind::Array(elem, _) => holds_object(elem),
		Kind::Either(kinds) => kinds.iter().any(holds_object),
		Kind::Any
		| Kind::Named(_)
		| Kind::None
		| Kind::Null
		| Kind::Bool
		| Kind::Bytes
		| Kind::Datetime
		| Kind::Date
		| Kind::Time
		| Kind::Timestamp
		| Kind::Interval
		| Kind::Decimal
		| Kind::BigDecimal
		| Kind::Duration
		| Kind::Float
		| Kind::Int
		| Kind::I8
		| Kind::U8
		| Kind::I16
		| Kind::U16
		| Kind::I32
		| Kind::U32
		| Kind::U64
		| Kind::F16
		| Kind::F32
		| Kind::Number
		| Kind::String
		| Kind::Uuid
		| Kind::Regex
		| Kind::Table(_)
		| Kind::Record(_)
		| Kind::Geometry(_)
		| Kind::Set(..)
		| Kind::Function(..)
		| Kind::Range
		| Kind::Literal(_)
		| Kind::File(_)
		| Kind::Enum(_) => false,
	}
}

/// The kind of the MySQL column `name` mapped to `kind`. The `id` column is the record id key,
/// whose integers are signed 64-bit, so a `BIGINT UNSIGNED` or `SERIAL` key is an `int`; the
/// column's declared SQL type still names the unsigned type. Every other column keeps `kind`.
fn key_column_kind(name: &str, kind: Kind) -> Kind {
	if name == "id" && matches!(kind, Kind::U64) {
		Kind::Int
	} else {
		kind
	}
}

/// The refusal of a statement, or a clause of one, that PostgreSQL accepts and the wire does not
/// carry out (SQLSTATE `0A000`).
fn unsupported_feature(feature: &str) -> PlanError {
	PlanError::UnsupportedStatement(feature.to_owned())
}

/// The feature of the first clause of `column` that the wire does not carry out, such as
/// `GENERATED ... AS IDENTITY`.
fn unsupported_column_clause(column: &PgColumnDef) -> Option<&'static str> {
	column.constraints.iter().find_map(|constraint| match constraint {
		ColumnConstraint::Unsupported {
			feature,
		} => Some(*feature),
		ColumnConstraint::PrimaryKey {
			..
		}
		| ColumnConstraint::NotNull
		| ColumnConstraint::Null
		| ColumnConstraint::Default(_)
		| ColumnConstraint::Unique {
			..
		}
		| ColumnConstraint::References {
			..
		}
		| ColumnConstraint::Check {
			..
		}
		| ColumnConstraint::Identity {
			..
		}
		| ColumnConstraint::Generated {
			..
		}
		| ColumnConstraint::Collate(_) => None,
	})
}

/// The timing of each constraint that `create` declares, of a column and of the table.
fn create_timings(create: &PgCreateTableStmt) -> impl Iterator<Item = ConstraintTiming> + '_ {
	let of_column = create.columns.iter().flat_map(column_timings);
	let of_table = create.constraints.iter().filter_map(table_constraint_timing);
	of_column.chain(of_table)
}

/// The timing of each non-foreign-key constraint on `column` that cannot be deferred (`PRIMARY KEY`
/// and `UNIQUE`). Foreign keys (`REFERENCES`) support `DEFERRABLE INITIALLY DEFERRED`.
fn column_timings(column: &PgColumnDef) -> impl Iterator<Item = ConstraintTiming> + '_ {
	column.constraints.iter().filter_map(|constraint| match constraint {
		ColumnConstraint::PrimaryKey {
			timing,
			..
		}
		| ColumnConstraint::Unique {
			timing,
			..
		} => Some(*timing),
		ColumnConstraint::References {
			..
		}
		| ColumnConstraint::NotNull
		| ColumnConstraint::Null
		| ColumnConstraint::Default(_)
		| ColumnConstraint::Check {
			..
		}
		| ColumnConstraint::Identity {
			..
		}
		| ColumnConstraint::Generated {
			..
		}
		| ColumnConstraint::Unsupported {
			..
		}
		| ColumnConstraint::Collate(_) => None,
	})
}

/// The timing of a non-foreign-key table constraint that cannot be deferred (`PRIMARY KEY`,
/// `UNIQUE`, `EXCLUDE`). Foreign keys support `DEFERRABLE INITIALLY DEFERRED`, and `CHECK` is
/// always immediate.
fn table_constraint_timing(constraint: &PgTableConstraint) -> Option<ConstraintTiming> {
	match constraint {
		PgTableConstraint::PrimaryKey {
			timing,
			..
		}
		| PgTableConstraint::Unique {
			timing,
			..
		}
		| PgTableConstraint::Exclude {
			timing,
			..
		} => Some(*timing),
		PgTableConstraint::ForeignKey {
			..
		}
		| PgTableConstraint::Check {
			..
		} => None,
	}
}

/// The timing of each constraint that the actions of `alter` add: those of the columns it adds and
/// the constraints it names.
fn alter_timings(alter: &AlterTableStmt) -> impl Iterator<Item = ConstraintTiming> + '_ {
	alter.actions.iter().flat_map(|action| {
		let of_column = if let AlterTableAction::AddColumn {
			column,
			..
		} = action
		{
			Some(column)
		} else {
			None
		};
		let of_constraint = if let AlterTableAction::AddConstraint(constraint) = action {
			table_constraint_timing(constraint)
		} else {
			None
		};
		of_column.into_iter().flat_map(column_timings).chain(of_constraint)
	})
}

/// Refuse a constraint declared `INITIALLY DEFERRED` (`0A000`). The engine checks a constraint when
/// the statement that writes the row runs, which is what `NOT DEFERRABLE` and `DEFERRABLE
/// INITIALLY IMMEDIATE` ask for; a check postponed to the end of the transaction cannot be carried
/// out, and accepting the declaration would answer a write that PostgreSQL accepts with an error
/// or, for a transaction that fixes the violation before it commits, refuse one that it would
/// accept. Every statement that declares a constraint refuses it here.
fn refuse_initially_deferred(
	mut timings: impl Iterator<Item = ConstraintTiming>,
) -> Result<(), PlanError> {
	if timings.any(|timing| timing.initially_deferred) {
		return Err(PlanError::UnsupportedStatement(
			"a constraint declared INITIALLY DEFERRED: a constraint is checked when the statement \
			 that writes the row runs and cannot be postponed to the end of the transaction"
				.into(),
		));
	}
	Ok(())
}

/// Whether a PostgreSQL column of `type_name` is a serial column, numbered by a sequence of its
/// own.
fn is_serial(type_name: &surrealdb_pgsql::ast::expr::TypeName) -> bool {
	type_name.array_bounds.is_empty()
		&& type_name.name.parts.last().is_some_and(|name| {
			matches!(
				name.to_ascii_lowercase().as_str(),
				"serial" | "serial4" | "bigserial" | "serial8" | "smallserial" | "serial2"
			)
		})
}

/// The name of the sequence that numbers the generated `column` of `table`: the table's name and
/// the column's name as SurrealQL spells a field (bare when it parses bare, quoted otherwise),
/// joined by a dot.
///
/// No two generated columns share a sequence: a quoted column name is escaped, so a dot or a
/// backtick inside it cannot read as the end of the table's name. Starting the sequence of a new
/// table over therefore never resets the numbering of another table's column. The column's part is
/// also how `INFO FOR TABLE` names the field, which is how a `TRUNCATE` finds the sequences of a
/// table again (`lower::ddl_truncate`).
pub(crate) fn sequence_name(table: &str, column: &str) -> String {
	format!("{table}.{}", surrealdb_types::ToSql::to_sql(&Idiom::field(column)))
}

/// `DEFINE SEQUENCE` of the generated-key sequence `name`, counting from `start` by `increment`, at
/// least 1, in batches of 1000.
pub(super) fn define_sequence_with_start(
	kind: DefineKind,
	name: Expr,
	(start, increment): (i64, i64),
) -> Expr {
	Expr::Define(Box::new(DefineStatement::Sequence(DefineSequenceStatement {
		kind,
		name,
		batch: Expr::Literal(Literal::Integer(1000)),
		start: Expr::Literal(Literal::Integer(start)),
		increment: Expr::Literal(Literal::Integer(increment.max(1))),
		..Default::default()
	})))
}

/// `DEFINE SEQUENCE` of the generated-key sequence `name`, counting from 1 by 1 in batches of 1000.
pub(super) fn define_sequence(kind: DefineKind, name: Expr) -> Expr {
	define_sequence_with_start(kind, name, (1, 1))
}

fn column_sequence_named(
	name: &str,
	if_not_exists: bool,
	start: (i64, i64),
) -> (Expr, DefineDefault) {
	let kind = if if_not_exists {
		DefineKind::IfNotExists
	} else {
		DefineKind::Overwrite
	};
	let name = Expr::Literal(Literal::String(Strand::from(name)));
	let next = Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("sequence::nextval".to_string()),
		arguments: vec![name.clone()],
	}));
	(define_sequence_with_start(kind, name, start), DefineDefault::Set(next))
}

fn column_sequence_with_start(
	table: &str,
	column: &str,
	if_not_exists: bool,
	start: (i64, i64),
) -> (Expr, DefineDefault) {
	let name = sequence_name(table, column);
	column_sequence_named(&name, if_not_exists, start)
}

fn restart_sequence_named_of_new_table(table: &str, seq_name: &str, start: (i64, i64)) -> Expr {
	let name = Expr::Literal(Literal::String(Strand::from(seq_name)));
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			database_table_compared(table, BinaryOperator::Equal),
			Expr::Block(Box::new(Block(vec![define_sequence_with_start(
				DefineKind::Overwrite,
				name,
				start,
			)]))),
		)],
		close: None,
	}))
}

fn identity_sequence_name(parts: &[String]) -> String {
	match parts {
		[schema, name] if schema == "public" => name.clone(),
		_ => parts.join("."),
	}
}

/// The `MAXVALUE` PostgreSQL gives the sequence of an identity column of `sql_type` when none is
/// written: the largest value of `smallint` or `integer`, and of `bigint` for any other type.
fn identity_type_max(sql_type: crate::SqlType) -> i64 {
	if matches!(sql_type, crate::SqlType::Int2) {
		i64::from(i16::MAX)
	} else if matches!(sql_type, crate::SqlType::Int4) {
		i64::from(i32::MAX)
	} else {
		i64::MAX
	}
}

/// The SQL type of the PostgreSQL column `type_name`, as [`identity_type_max`] reads it.
fn pgsql_column_sql_type(type_name: &TypeName) -> crate::SqlType {
	type_name
		.name
		.parts
		.last()
		.map_or(crate::SqlType::Unknown, |name| crate::SqlType::from_name(name))
}

/// The SQL type of the column `column` of `table` that `catalog` lists, as [`identity_type_max`]
/// reads it; `Unknown` for a column the catalog does not list.
fn catalog_column_sql_type(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	column: &str,
) -> crate::SqlType {
	let Some(table) =
		listed_table(catalog, schema, table).or_else(|| catalog.get_table(schema, table))
	else {
		return crate::SqlType::Unknown;
	};
	let Some(col) = table.columns.iter().find(|col| col.name == column) else {
		return crate::SqlType::Unknown;
	};
	col.declared.as_ref().and_then(crate::reported_type::pg_wire_type).unwrap_or_else(|| {
		col.data_type.as_deref().map(crate::SqlType::from_name).unwrap_or(crate::SqlType::Unknown)
	})
}

/// Refuse the identity options the column's sequence would accept and not follow: the column draws
/// its default from a sequence that counts up by its `INCREMENT` and is bounded only by the range
/// of the column's type (`sql_type`), so a negative `INCREMENT`, any other `MINVALUE` or
/// `MAXVALUE`, or `CYCLE` would be recorded and reported while the column ignored it.
/// `NO MINVALUE`, `NO MAXVALUE`, `NO CYCLE`, `MINVALUE 1` and a `MAXVALUE` that is the largest
/// value of the column's type ([`identity_type_max`]) say what the column does, as a migration
/// tool that spells out the defaults writes them.
fn refuse_unenforced_identity_options(
	options: &IdentityOptions,
	sql_type: crate::SqlType,
) -> Result<(), PlanError> {
	let refused = if options.increment.is_some_and(|inc| inc < 0) {
		Some("a negative INCREMENT")
	} else if options.increment == Some(0) {
		return Err(PlanError::InvalidParameterValue("INCREMENT must not be zero".into()));
	} else if matches!(options.min_value, Some(Some(min)) if min != 1) {
		Some("MINVALUE")
	} else if matches!(options.max_value, Some(Some(max)) if max != identity_type_max(sql_type)) {
		Some("MAXVALUE")
	} else if options.cycle == Some(true) {
		Some("CYCLE")
	} else {
		None
	};
	match refused {
		Some(option) => Err(unsupported_ddl(format!("identity column with {option}"))),
		None => Ok(()),
	}
}

/// Where the sequence of an identity column with `options` starts, and its step; the options it
/// would not follow are refused.
fn identity_counting(
	options: &IdentityOptions,
	sql_type: crate::SqlType,
) -> Result<(i64, i64), PlanError> {
	refuse_unenforced_identity_options(options, sql_type)?;
	let start = options.start.or_else(|| options.min_value.flatten()).unwrap_or(1);
	Ok((start, options.increment.unwrap_or(1)))
}

fn identity_meta_from_options(
	options: &IdentityOptions,
	sql_type: crate::SqlType,
) -> Result<Option<metadata::IdentityMeta>, PlanError> {
	refuse_unenforced_identity_options(options, sql_type)?;
	let meta = metadata::IdentityMeta {
		start: options.start,
		increment: options.increment,
		min_value: options.min_value.flatten(),
		max_value: options.max_value.flatten(),
		cache: options.cache,
		cycle: options.cycle,
		sequence_name: options.sequence_name.as_deref().map(identity_sequence_name),
	};
	Ok((!meta.is_empty()).then_some(meta))
}

pub(super) fn column_sequence(
	table: &str,
	column: &str,
	if_not_exists: bool,
) -> (Expr, DefineDefault) {
	column_sequence_with_start(table, column, if_not_exists, (1, 1))
}

fn restart_sequence_of_new_table_with_start(table: &str, column: &str, start: (i64, i64)) -> Expr {
	let name = Expr::Literal(Literal::String(Strand::from(sequence_name(table, column).as_str())));
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			database_table_compared(table, BinaryOperator::Equal),
			Expr::Block(Box::new(Block(vec![define_sequence_with_start(
				DefineKind::Overwrite,
				name,
				start,
			)]))),
		)],
		close: None,
	}))
}

fn restart_sequence_of_new_table(table: &str, column: &str) -> Expr {
	restart_sequence_of_new_table_with_start(table, column, (1, 1))
}

/// The condition that the definition of the table `table` in the database, as the statement reads
/// it when it runs, compares to `NONE` with `op`: `Equal` when there is none, `NotEqual` when
/// there is one.
fn database_table_compared(table: &str, op: BinaryOperator) -> Expr {
	Expr::Binary {
		left: Box::new(Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Info(Box::new(InfoStatement::Db(false, None)))),
			Part::Field(Strand::from("tables")),
			Part::Value(Expr::Literal(Literal::String(Strand::from(table)))),
		]))),
		op,
		right: Box::new(Expr::Literal(Literal::None)),
	}
}

/// `exprs`, which run only when the table `table` is there as the statement runs.
fn when_table_is_there(table: &str, exprs: Vec<Expr>) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			database_table_compared(table, BinaryOperator::NotEqual),
			Expr::Block(Box::new(Block(exprs))),
		)],
		close: None,
	}))
}

/// The assertion a `NOT NULL` column lowers to: its value is neither NONE nor NULL. The column's
/// type refuses NULL itself unless it names a type that admits NULL, such as a nullable domain.
pub(crate) fn not_null_assertion() -> Expr {
	Expr::Binary {
		left: Box::new(value_is_not(Literal::None)),
		op: BinaryOperator::And,
		right: Box::new(value_is_not(Literal::Null)),
	}
}

/// `$value != literal`.
fn value_is_not(literal: Literal) -> Expr {
	Expr::Binary {
		left: Box::new(Expr::Param(Param::from("value".to_string()))),
		op: BinaryOperator::NotEqual,
		right: Box::new(Expr::Literal(literal)),
	}
}

/// Whether `expr` is the assertion `NOT NULL` lowers to, or `$value != NONE` alone, which states
/// the same of a column whose type refuses NULL.
pub(crate) fn is_not_null_assertion(expr: &Expr) -> bool {
	*expr == not_null_assertion() || *expr == value_is_not(Literal::None)
}

/// Lower a PostgreSQL CREATE TABLE statement into SurrealDB expressions.
///
/// A column with a foreign key is a link to the referenced table; see [`super::foreign_key`].
pub fn lower_pgsql_create_table(create: &PgCreateTableStmt) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_create_table_with(create, &EmptyCatalog)
}

/// Whether `kind` can be stored directly as a SurrealDB record id key.
fn is_record_key_kind(kind: &Kind) -> bool {
	matches!(
		kind,
		Kind::I8
			| Kind::U8
			| Kind::I16
			| Kind::U16
			| Kind::I32
			| Kind::U32
			| Kind::Int
			| Kind::Uuid
			| Kind::String
	)
}

/// Resolve the effective collation of a PostgreSQL column definition (`COLLATE` constraint or
/// `citext` type). Unknown collations are refused loudly.
fn resolve_pg_column_collation(
	col: &surrealdb_pgsql::ast::stmt::ColumnDef,
) -> Result<Option<(String, crate::collation::CollationMode)>, PlanError> {
	let mut explicit: Option<(String, crate::collation::CollationMode)> = None;
	for con in &col.constraints {
		if let ColumnConstraint::Collate(qname) = con {
			let resolved =
				crate::collation::resolve_pg_collation(&qname.parts).ok_or_else(|| {
					PlanError::UnsupportedStatement(format!("COLLATE {}", qname.parts.join(".")))
				})?;
			explicit = Some(resolved);
		}
	}
	if let Some(resolved) = explicit {
		return Ok(Some(resolved));
	}
	if col.data_type.name.parts.last().is_some_and(|name| name.eq_ignore_ascii_case("citext"))
		&& col.data_type.array_bounds.is_empty()
	{
		return Ok(Some(("citext".to_owned(), crate::collation::CollationMode::AsCi)));
	}
	Ok(None)
}

/// Resolve the effective collation of a MySQL column definition given optional table-level
/// `CHARACTER SET` and `COLLATE` options. Unknown charsets and collations are refused loudly.
fn resolve_mysql_column_collation(
	col: &MyColumnDef,
	table_charset: Option<&str>,
	table_collate: Option<&str>,
) -> Result<Option<(String, crate::collation::CollationMode)>, PlanError> {
	if let Some(cs) = &col.charset
		&& crate::collation::default_mysql_charset_collation(cs).is_none()
	{
		return Err(PlanError::UnsupportedStatement(format!("CHARACTER SET {cs}")));
	}
	if let Some(coll) = &col.collate {
		let resolved = crate::collation::resolve_mysql_collation(coll)
			.ok_or_else(|| PlanError::UnsupportedStatement(format!("COLLATE {coll}")))?;
		return Ok(Some(resolved));
	}
	if let Some(cs) = &col.charset
		&& let Some((default_coll, mode)) = crate::collation::default_mysql_charset_collation(cs)
	{
		return Ok(Some((default_coll.to_owned(), mode)));
	}
	if crate::collation::is_mysql_string_type(&col.data_type) {
		if let Some(coll) = table_collate {
			let resolved = crate::collation::resolve_mysql_collation(coll)
				.ok_or_else(|| PlanError::UnsupportedStatement(format!("COLLATE {coll}")))?;
			return Ok(Some(resolved));
		}
		if let Some(cs) = table_charset {
			let (default_coll, mode) = crate::collation::default_mysql_charset_collation(cs)
				.ok_or_else(|| PlanError::UnsupportedStatement(format!("CHARACTER SET {cs}")))?;
			return Ok(Some((default_coll.to_owned(), mode)));
		}
	}
	Ok(None)
}

/// The default collation `CREATE TABLE` declared for the string columns of the MySQL table
/// `table`, as [`metadata::Key::table_collation`] keeps it.
fn mysql_stored_table_collation(catalog: &dyn BinderCatalog, table: &str) -> Option<String> {
	catalog.column_collation(None, table, metadata::TABLE_COLLATION_COLUMN)
}

/// The default collation a MySQL `CREATE TABLE` declares for its string columns: its `COLLATE`,
/// or the default collation of its `CHARACTER SET`, or `None` when it declares neither.
fn mysql_table_default_collation(
	charset: Option<&str>,
	collate: Option<&str>,
) -> Result<Option<String>, PlanError> {
	if let Some(coll) = collate {
		let (name, _) = crate::collation::resolve_mysql_collation(coll)
			.ok_or_else(|| PlanError::UnsupportedStatement(format!("COLLATE {coll}")))?;
		return Ok(Some(name));
	}
	if let Some(cs) = charset {
		let (name, _) = crate::collation::default_mysql_charset_collation(cs)
			.ok_or_else(|| PlanError::UnsupportedStatement(format!("CHARACTER SET {cs}")))?;
		return Ok(Some(name.to_owned()));
	}
	Ok(None)
}

/// Build `(cols, key_exprs)` for a B-tree index over plain columns, turning any column with a
/// non-binary collation into an expression key `string::collation_key(field, '<mode>')`.
fn collated_index_cols_and_exprs(
	columns: &[&str],
	record_id_col: Option<&str>,
	col_mode: impl Fn(&str) -> Option<crate::collation::CollationMode>,
) -> (Vec<Expr>, Vec<Option<Expr>>) {
	let mut cols = Vec::with_capacity(columns.len());
	let mut key_exprs = Vec::with_capacity(columns.len());
	for &c in columns {
		let stored = stored_field_name(c, record_id_col);
		if let Some(mode) = col_mode(c)
			&& !mode.is_binary()
		{
			cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
			key_exprs.push(Some(super::collation::index_key_expr(mode, stored)));
		} else {
			cols.push(Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))])));
			key_exprs.push(None);
		}
	}
	if key_exprs.iter().all(Option::is_none) {
		key_exprs.clear();
	}
	(cols, key_exprs)
}

/// Determine the `record_id_column` metadata value for a PostgreSQL `CREATE TABLE`:
/// - `None`: default native record `id` (either `"id"` is a keyable single-column PK, or no column
///   is named `"id"` and no single-column keyable PK is declared).
/// - `Some("")` ([`crate::catalog::DETACHED_ID_MARKER`]): the table declares a SQL column named
///   `"id"` that cannot be stored in SurrealDB's native record `id` (no PK, composite PK, or
///   non-keyable / domain / generated / non-binary-collated type), so SQL `"id"` is stored in
///   [`crate::catalog::DETACHED_ID_FIELD`] (`"__sql_id"`).
/// - `Some(pk_name)`: a single-column keyable PK not literally named `"id"` stored directly in
///   SurrealDB's record `id`.
fn detect_pgsql_record_id_column(
	create: &PgCreateTableStmt,
	catalog: &dyn BinderCatalog,
) -> Option<String> {
	if !create.likes.is_empty() {
		return None;
	}
	let mut pk_cols: Vec<&str> = Vec::new();
	for col in &create.columns {
		if col.constraints.iter().any(|c| matches!(c, ColumnConstraint::PrimaryKey { .. })) {
			pk_cols.push(col.name.as_str());
		}
	}
	for con in &create.constraints {
		if let PgTableConstraint::PrimaryKey {
			columns,
			..
		} = con
		{
			for col_name in columns {
				pk_cols.push(col_name.as_str());
			}
		}
	}
	if let Some(id_col) = create.columns.iter().find(|c| c.name == "id") {
		let is_single_pk = pk_cols.len() == 1 && pk_cols[0] == "id";
		let is_domain = domain_of(&id_col.data_type, catalog).ok().flatten().is_some();
		let is_generated =
			id_col.constraints.iter().any(|c| matches!(c, ColumnConstraint::Generated { .. }));
		let has_non_binary_collation =
			resolve_pg_column_collation(id_col).ok().flatten().is_some_and(|(_, m)| !m.is_binary());
		let base_kind = column_kind(&id_col.data_type, true, catalog);
		let keyable = is_record_key_kind(&base_kind);
		if !is_single_pk || !keyable || is_domain || is_generated || has_non_binary_collation {
			return Some(crate::catalog::DETACHED_ID_MARKER.to_owned());
		}
		return None;
	}
	if pk_cols.len() != 1 {
		return None;
	}
	let pk_name = pk_cols[0];
	let col = create.columns.iter().find(|c| c.name == pk_name)?;
	if domain_of(&col.data_type, catalog).ok().flatten().is_some() {
		return None;
	}
	if col.constraints.iter().any(|c| {
		matches!(c, ColumnConstraint::References { .. } | ColumnConstraint::Generated { .. })
	}) {
		return None;
	}
	if resolve_pg_column_collation(col).ok().flatten().is_some_and(|(_, mode)| !mode.is_binary()) {
		return None;
	}
	if create.constraints.iter().any(|c| {
		matches!(
			c,
			PgTableConstraint::ForeignKey {
				columns,
				..
			} if columns.iter().any(|cn| cn == pk_name)
		)
	}) {
		return None;
	}
	let base_kind = column_kind(&col.data_type, true, catalog);
	is_record_key_kind(&base_kind).then(|| pk_name.to_owned())
}

/// Determine the `record_id_column` metadata value for a MySQL `CREATE TABLE`:
/// - `None`: default native record `id`.
/// - `Some("")` ([`crate::catalog::DETACHED_ID_MARKER`]): the table declares a SQL column named
///   `"id"` (case-insensitive) that cannot be stored in SurrealDB's native record `id` (no PK,
///   composite PK, non-keyable type such as `BINARY(16)` / `DECIMAL` / `ENUM`, generated column, or
///   non-binary collation), so lowercase `"id"` is stored in `"__sql_id"`.
/// - `Some(pk_name)`: a single-column keyable PK not literally `"id"` stored in record `id`.
fn detect_mysql_record_id_column(create: &MyCreateTableStmt) -> Option<String> {
	let mut pk_cols: Vec<&str> = Vec::new();
	for col in &create.columns {
		if col.primary_key {
			pk_cols.push(col.name.as_str());
		}
	}
	for con in &create.constraints {
		if let MyTableConstraint::PrimaryKey {
			columns,
			..
		} = con
		{
			for col_name in columns {
				pk_cols.push(col_name.as_str());
			}
		}
	}
	if let Some(id_col) = create.columns.iter().find(|c| c.name == "id") {
		let is_single_pk = pk_cols.len() == 1 && pk_cols[0].eq_ignore_ascii_case("id");
		let base_kind = key_column_kind("id", map_mysql_type(&id_col.data_type));
		let keyable = is_record_key_kind(&base_kind);
		let is_generated = id_col.generated.is_some();
		let has_non_binary_collation = resolve_mysql_column_collation(
			id_col,
			create.charset.as_deref(),
			create.collate.as_deref(),
		)
		.ok()
		.flatten()
		.is_some_and(|(_, mode)| !mode.is_binary());
		if !is_single_pk || !keyable || is_generated || has_non_binary_collation {
			return Some(crate::catalog::DETACHED_ID_MARKER.to_owned());
		}
		return None;
	}
	if create.columns.iter().any(|c| c.name.eq_ignore_ascii_case("id")) {
		return None;
	}
	if pk_cols.len() != 1 {
		return None;
	}
	let pk_name = pk_cols[0];
	if pk_name.eq_ignore_ascii_case("id") {
		return None;
	}
	let col = create.columns.iter().find(|c| c.name == pk_name)?;
	if col.generated.is_some() {
		return None;
	}
	if resolve_mysql_column_collation(col, create.charset.as_deref(), create.collate.as_deref())
		.ok()
		.flatten()
		.is_some_and(|(_, mode)| !mode.is_binary())
	{
		return None;
	}
	if create.constraints.iter().any(|c| {
		matches!(
			c,
			MyTableConstraint::ForeignKey {
				columns,
				..
			} if columns.iter().any(|cn| cn.eq_ignore_ascii_case(pk_name))
		)
	}) {
		return None;
	}
	let base_kind = map_mysql_type(&col.data_type);
	is_record_key_kind(&base_kind).then(|| pk_name.to_owned())
}

/// Map a SQL column name to its stored SurrealDB field name (`"__sql_id"` for detached `"id"`,
/// `"id"` for a renamed `record_id_column`, otherwise unchanged).
fn stored_field_name<'a>(column: &'a str, record_id_col: Option<&str>) -> &'a str {
	crate::catalog::stored_field_name(column, record_id_col)
}

/// Persist the declared SQL column order of a newly created table in `__sql_metadata`.
///
/// Unconditional creates and `IF NOT EXISTS` creates against a table known to be absent emit a
/// direct `UPSERT`; `IF NOT EXISTS` against a catalog that does not list the table emits
/// [`metadata::put_if_absent`] so an existing table keeps its stored order.
fn emit_column_order(
	exprs: &mut Vec<Expr>,
	tbl_name: &str,
	columns: Vec<String>,
	if_not_exists: bool,
	catalog: &dyn BinderCatalog,
) {
	if columns.is_empty() {
		return;
	}
	let key = metadata::Key::column_order(tbl_name);
	let row = metadata::Row::ColumnOrder {
		columns,
	};
	if !if_not_exists || matches!(catalog.relation(tbl_name), Relation::Absent) {
		exprs.push(metadata::put(&key, &row));
	} else if matches!(catalog.relation(tbl_name), Relation::Unknown) {
		exprs.push(metadata::put_if_absent(&key, &row));
	}
}

/// [`lower_pgsql_create_table`], where a column may be declared with a user-defined enum type
/// that `catalog` holds, and the tables a foreign key names are checked against the tables it
/// lists.
///
/// `CREATE TABLE IF NOT EXISTS` over a relation that `catalog` lists lowers to nothing.
#[inline(never)]
pub fn lower_pgsql_create_table_with(
	create: &PgCreateTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	refuse_empty_pgsql_column_names(create.columns.iter().map(|col| col.name.as_str()))?;
	if create.temporary {
		return Err(PlanError::UnsupportedStatement("TEMPORARY tables".into()));
	}
	let (schema, tbl_name_str) =
		crate::namespace::resolve_pgsql_table_name(&create.name.parts, Some(catalog))?;
	let tbl_name = tbl_name_str.as_str();
	// `CREATE TABLE IF NOT EXISTS` over a relation that is there, a view as well as a table, is a
	// no-op: PostgreSQL returns before it reads a column, a constraint or a foreign key, so none
	// is validated, and the definitions below would add the new ones to the relation that is
	// there. A catalog that lists no relation answers `Relation::Unknown`, and the table is then
	// defined.
	if create.if_not_exists && matches!(catalog.relation(tbl_name), Relation::Is(_)) {
		return Ok(Vec::new());
	}
	// A clause the wire does not carry out refuses the statement before anything else in it is
	// read, but only where PostgreSQL reads the clause: not in a statement it skips.
	if let Some(feature) = create.columns.iter().find_map(unsupported_column_clause) {
		return Err(unsupported_feature(feature));
	}
	refuse_initially_deferred(create_timings(create))?;
	let record_id_col = detect_pgsql_record_id_column(create, catalog);
	check_create_targets(create, record_id_col.as_deref(), catalog)?;
	let emulated_keys = pg_emulated_keys(create, record_id_col.as_deref(), catalog)?;
	let safe_idx_prefix = tbl_name.replace('.', "_");

	let mut exprs = Vec::new();
	let mut index_exprs = Vec::new();
	let mut deferrable_fk_events = Vec::new();
	// What must run before the table is defined.
	let mut before = Vec::new();

	let table_def = DefineTableStatement {
		name: Expr::Table(TableName::from(tbl_name)),
		kind: if create.if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		full: true,
		table_type: TableType::Normal,
		..Default::default()
	};
	exprs.push(Expr::Define(Box::new(DefineStatement::Table(table_def))));
	if let Some(pk_col) = &record_id_col {
		exprs.push(metadata::put(
			&metadata::Key::table(tbl_name),
			&metadata::Row::RecordIdColumn {
				column: pk_col.clone(),
			},
		));
	}

	let mut index_counter = 0;
	let foreign_keys = table_foreign_keys(create, record_id_col.as_deref(), catalog)?;
	let mut declared_column_order: Vec<String> = Vec::with_capacity(create.columns.len());

	// Copy columns, defaults, comments, generated metadata, and indexes from any `LIKE source`
	// clauses declared in the table definition.
	for like in &create.likes {
		let (src_schema, src_tbl) =
			crate::namespace::resolve_pgsql_table_name(&like.source.parts, Some(catalog))?;
		let Some(source) = listed_table(catalog, src_schema.as_deref(), &src_tbl)
			.or_else(|| catalog.get_table(src_schema.as_deref(), &src_tbl))
		else {
			if !catalog.defers_schema_checks() {
				return Err(PlanError::UndefinedTable(src_tbl));
			}
			continue;
		};
		// The copy declares the columns in the order the source declares them: the order its
		// positional writes take when the catalog keeps one, the columns' ordinals otherwise.
		let mut source_columns: Vec<_> = source.columns.iter().collect();
		let declared_order = catalog.positional_columns(src_schema.as_deref(), &src_tbl);
		source_columns.sort_by_key(|col| {
			declared_order
				.as_ref()
				.and_then(|order| order.iter().position(|name| *name == col.name))
				.unwrap_or(usize::MAX - source.columns.len() + col.ordinal)
		});
		for col in source_columns {
			if col.name == "id" && col.declared.is_none() && col.data_type.is_none() {
				continue;
			}
			if create.columns.iter().any(|explicit| explicit.name == col.name) {
				continue;
			}
			if !declared_column_order.iter().any(|existing| existing == &col.name) {
				declared_column_order.push(col.name.clone());
			}
			let base_kind = sql_type_to_kind(
				col.declared.as_ref().and_then(crate::reported_type::pg_wire_type).unwrap_or_else(
					|| {
						col.data_type
							.as_deref()
							.map(crate::SqlType::from_name)
							.unwrap_or(crate::SqlType::Unknown)
					},
				),
			);
			// A copied `id` is the copy's record id, as it is the source's: a record id is never
			// NULL, so it keeps the column's type as it is.
			let nullable = col.is_nullable && col.name != "id";
			let field_kind = if !nullable || matches!(base_kind, Kind::Any) {
				base_kind
			} else {
				Kind::either(vec![Kind::None, Kind::Null, base_kind])
			};
			let mut field_def = DefineFieldStatement {
				name: Expr::Idiom(Idiom::field(col.name.as_str())),
				what: Expr::Table(TableName::from(tbl_name)),
				flexible: holds_object(&field_kind),
				field_kind: Some(field_kind),
				kind: if create.if_not_exists {
					DefineKind::IfNotExists
				} else {
					DefineKind::Default
				},
				sql_type: col.declared.as_ref().map(|d| SqlType {
					dialect: SqlTypeDialect::PostgreSql,
					text: d.canonical_text(),
				}),
				comment: if like.including_comments {
					col.comment.as_ref().map_or(Expr::Literal(Literal::None), |c| {
						Expr::Literal(Literal::String(Strand::from(c.as_str())))
					})
				} else {
					Expr::Literal(Literal::None)
				},
				..Default::default()
			};
			if !col.is_nullable {
				field_def.assert = Some(not_null_assertion());
			}
			if let Some(gen_col) = &col.generated {
				if gen_col.mode.is_identity() && like.including_identity {
					let (sequence, default) =
						column_sequence(tbl_name, &col.name, create.if_not_exists);
					if create.if_not_exists {
						before.push(restart_sequence_of_new_table(tbl_name, &col.name));
					}
					exprs.push(sequence);
					field_def.default = default;
					exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
					exprs.push(metadata::put(
						&metadata::Key::field(tbl_name, &col.name),
						&metadata::Row::ColumnGenerated {
							mode: gen_col.mode,
							expression: None,
							identity: gen_col.identity.clone(),
						},
					));
					continue;
				}
			} else if like.including_defaults && col.sequence.is_some() {
				let (sequence, default) =
					column_sequence(tbl_name, &col.name, create.if_not_exists);
				if create.if_not_exists {
					before.push(restart_sequence_of_new_table(tbl_name, &col.name));
				}
				exprs.push(sequence);
				field_def.default = default;
			} else if like.including_defaults
				&& let Some(default) = &col.default
			{
				// The catalog keeps a default in the form the system views print, so only the
				// forms that say which expression wrote them are copied; any other is refused
				// rather than left off the copy.
				let Some(expr) = default.to_expr() else {
					return Err(PlanError::UnsupportedStatement(format!(
						"CREATE TABLE ... (LIKE ... INCLUDING DEFAULTS) of the column \"{}\", \
						 whose default is not a string, an integer, a boolean, now() or \
						 gen_random_uuid()",
						col.name
					)));
				};
				field_def.default = DefineDefault::Set(expr);
			}
			exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
		}
		if like.including_indexes {
			for idx in &source.indexes {
				let suffix = if idx.unique {
					if idx.name.ends_with("_pk") {
						"pk"
					} else {
						"uniq"
					}
				} else {
					"idx"
				};
				let new_name = format!("{safe_idx_prefix}_{}_{suffix}", idx.columns.join("_"));
				index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(
					DefineIndexStatement {
						name: Expr::Idiom(Idiom::field(new_name)),
						what: Expr::Table(TableName::from(tbl_name)),
						cols: idx
							.columns
							.iter()
							.map(|c| {
								Expr::Idiom(Idiom(vec![Part::Field(Strand::from(c.as_str()))]))
							})
							.collect(),
						index: if idx.unique {
							Index::Uniq {
								nulls_not_distinct: false,
							}
						} else {
							Index::Idx
						},
						kind: if create.if_not_exists {
							DefineKind::IfNotExists
						} else {
							DefineKind::Default
						},
						..Default::default()
					},
				))));
			}
		}
	}

	let mut pg_col_collations: std::collections::HashMap<&str, crate::collation::CollationMode> =
		std::collections::HashMap::new();
	for col in &create.columns {
		if let Some((coll_name, mode)) = resolve_pg_column_collation(col)? {
			pg_col_collations.insert(col.name.as_str(), mode);
			if !coll_name.eq_ignore_ascii_case("default") {
				exprs.push(metadata::put(
					&metadata::Key::collation(tbl_name, &col.name),
					&metadata::Row::ColumnCollation {
						collation: coll_name,
					},
				));
			}
		}
	}

	for col in &create.columns {
		let is_detached = crate::catalog::is_detached_id(record_id_col.as_deref());
		let is_record_id_col = !is_detached && record_id_col.as_deref() == Some(col.name.as_str());
		let is_id = !is_detached && (col.name == "id" || is_record_id_col);
		let stored_name = stored_field_name(&col.name, record_id_col.as_deref());
		let is_table_pk = create.constraints.iter().any(|c| {
			if let PgTableConstraint::PrimaryKey {
				columns: cols,
				..
			} = c
			{
				cols.iter().any(|c| c == &col.name)
			} else {
				false
			}
		});
		super::vector_ddl::check_column(&col.data_type)?;
		let serial = is_serial(&col.data_type);
		let identity_spec = col.constraints.iter().find_map(|c| match c {
			ColumnConstraint::Identity {
				generation,
				options,
			} => Some((*generation, options)),
			ColumnConstraint::PrimaryKey {
				..
			}
			| ColumnConstraint::NotNull
			| ColumnConstraint::Null
			| ColumnConstraint::Default(_)
			| ColumnConstraint::Unique {
				..
			}
			| ColumnConstraint::References {
				..
			}
			| ColumnConstraint::Check {
				..
			}
			| ColumnConstraint::Generated {
				..
			}
			| ColumnConstraint::Unsupported {
				..
			}
			| ColumnConstraint::Collate(_) => None,
		});
		let generated_spec = col.constraints.iter().find_map(|c| match c {
			ColumnConstraint::Generated {
				expr,
				storage,
			} => Some((expr, *storage)),
			ColumnConstraint::PrimaryKey {
				..
			}
			| ColumnConstraint::NotNull
			| ColumnConstraint::Null
			| ColumnConstraint::Default(_)
			| ColumnConstraint::Unique {
				..
			}
			| ColumnConstraint::References {
				..
			}
			| ColumnConstraint::Check {
				..
			}
			| ColumnConstraint::Identity {
				..
			}
			| ColumnConstraint::Unsupported {
				..
			}
			| ColumnConstraint::Collate(_) => None,
		});
		let domain = domain_of(&col.data_type, catalog)?;
		let own_not_null = is_id
			|| is_table_pk
			|| serial || identity_spec.is_some()
			|| col.constraints.iter().any(|c| {
				matches!(c, ColumnConstraint::NotNull | ColumnConstraint::PrimaryKey { .. })
			});
		let is_not_null = own_not_null;
		let foreign_key = foreign_keys.get(col.name.as_str());
		if foreign_key.is_some() && domain.is_some() {
			return Err(PlanError::unsupported(format!(
				"a foreign key on the column \"{}\" of \"{tbl_name}\", which is of a domain",
				col.name
			)));
		}
		if foreign_key.is_some() && (is_id || serial || identity_spec.is_some()) {
			return Err(PlanError::UnsupportedStatement(format!(
				"a foreign key on the {} column \"{}\" of \"{tbl_name}\"",
				if is_id {
					"id"
				} else {
					"serial"
				},
				col.name
			)));
		}
		let field_kind = match foreign_key {
			Some(fk) => link_kind(&fk.target, !is_not_null),
			None => column_kind(&col.data_type, is_not_null, catalog),
		};

		let mut field_def = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(stored_name)),
			what: Expr::Table(TableName::from(tbl_name)),
			flexible: holds_object(&field_kind),
			field_kind: Some(field_kind),
			kind: if create.if_not_exists {
				DefineKind::IfNotExists
			} else {
				DefineKind::Default
			},
			sql_type: Some(pgsql_column_declared_type(&col.data_type, catalog)?),
			..Default::default()
		};

		for con in &col.constraints {
			match con {
				ColumnConstraint::NotNull => {
					if foreign_key.is_none() {
						field_def.assert = Some(not_null_assertion());
					}
				}
				ColumnConstraint::Default(def) => {
					refuse_bounded_sequence_default(def, catalog)?;
					let lowered = lower_pgsql_default(def, &col.data_type, domain.as_ref())?;
					field_def.default = DefineDefault::Set(match foreign_key {
						Some(fk) => link_assignment(&fk.target, lowered, !is_not_null),
						None => lowered,
					});
				}
				ColumnConstraint::References {
					..
				}
				| ColumnConstraint::Identity {
					..
				}
				| ColumnConstraint::Generated {
					..
				} => {}
				ColumnConstraint::Unsupported {
					feature,
				} => return Err(unsupported_feature(feature)),
				ColumnConstraint::PrimaryKey {
					name,
					..
				} => {
					if let Some(pk_name) = name {
						exprs.push(metadata::put(
							&metadata::Key::primary_key(tbl_name),
							&metadata::Row::PrimaryKeyName {
								name: pk_name.clone(),
							},
						));
					}
					if !is_record_id_col {
						index_counter += 1;
						let (idx_cols, idx_key_exprs) = collated_index_cols_and_exprs(
							&[col.name.as_str()],
							record_id_col.as_deref(),
							|c| pg_col_collations.get(c).copied(),
						);
						// Primary-key indexes keep the `{table}_{col}_pk` engine naming convention
						// so `catalog::relations` recognises them as the primary key
						// (`<table>_pkey`) rather than listing a duplicate secondary unique index.
						let idx = DefineIndexStatement {
							name: Expr::Idiom(Idiom::field(format!(
								"{safe_idx_prefix}_{}_pk",
								col.name
							))),
							what: Expr::Table(TableName::from(tbl_name)),
							cols: idx_cols,
							key_exprs: idx_key_exprs,
							index: Index::Uniq {
								nulls_not_distinct: false,
							},
							kind: if create.if_not_exists {
								DefineKind::IfNotExists
							} else {
								DefineKind::Default
							},
							..Default::default()
						};
						index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
					}
				}
				ColumnConstraint::Unique {
					name,
					..
				} => {
					index_counter += 1;
					let idx_name = name
						.clone()
						.unwrap_or_else(|| format!("{safe_idx_prefix}_{}_uniq", col.name));
					let (idx_cols, idx_key_exprs) = collated_index_cols_and_exprs(
						&[col.name.as_str()],
						record_id_col.as_deref(),
						|c| pg_col_collations.get(c).copied(),
					);
					let idx = DefineIndexStatement {
						name: Expr::Idiom(Idiom::field(idx_name.clone())),
						what: Expr::Table(TableName::from(tbl_name)),
						cols: idx_cols,
						key_exprs: idx_key_exprs,
						index: Index::Uniq {
							nulls_not_distinct: false,
						},
						kind: if create.if_not_exists {
							DefineKind::IfNotExists
						} else {
							DefineKind::Default
						},
						..Default::default()
					};
					index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
					if name.is_some() {
						index_exprs.push(metadata::put(
							&metadata::Key::index_meta(tbl_name, &idx_name),
							&metadata::Row::IndexMeta {
								method: "btree".to_owned(),
								options: Vec::new(),
								column_options: Vec::new(),
								opclasses: Vec::new(),
								key_sql: Vec::new(),
								where_sql: None,
								is_unique_constraint: true,
							},
						));
					}
				}
				ColumnConstraint::Null
				| ColumnConstraint::Collate(_)
				| ColumnConstraint::Check {
					..
				} => {}
			}
		}

		if let Some(fk) = foreign_key {
			let name = fk.name.clone().unwrap_or_else(|| constraint_name(tbl_name, &col.name));
			let key = KeyColumn {
				table: tbl_name,
				column: &col.name,
				target: &fk.target,
				name: &name,
			};
			field_def.reference = Some(field_reference_with_timing(
				fk.on_delete,
				key,
				&field_def.default,
				fk.timing.deferrable,
			));
			field_def.assert = Some(existence_assertion_with_timing(
				tbl_name,
				&col.name,
				&name,
				&fk.target,
				!is_not_null,
				fk.timing,
			));
			if fk.timing.deferrable && fk.on_delete == PgReferentialAction::NoAction {
				deferrable_fk_events.push(deferrable_delete_event(
					key,
					fk.timing.initially_deferred,
					create.if_not_exists,
				));
			}
			if fk.on_delete == PgReferentialAction::Restrict
				|| fk.on_update != PgReferentialAction::NoAction
			{
				exprs.push(metadata::put(
					&metadata::Key::link_meta(tbl_name, &col.name),
					&metadata::Row::LinkForeignKeyActions {
						on_delete: super::foreign_key_emulated::action_of_pg(fk.on_delete),
						on_update: super::foreign_key_emulated::action_of_pg(fk.on_update),
					},
				));
			}
		}

		let mut col_meta: Option<Expr> = None;
		if let Some((generation, options)) = identity_spec {
			let start_val = identity_counting(options, pgsql_column_sql_type(&col.data_type))?;
			let custom_seq = options.sequence_name.as_deref().map(identity_sequence_name);
			let (sequence, default) = if let Some(seq_name) = custom_seq.as_deref() {
				if create.if_not_exists {
					before.push(restart_sequence_named_of_new_table(tbl_name, seq_name, start_val));
				}
				column_sequence_named(seq_name, create.if_not_exists, start_val)
			} else {
				if create.if_not_exists {
					before.push(restart_sequence_of_new_table_with_start(
						tbl_name, &col.name, start_val,
					));
				}
				column_sequence_with_start(tbl_name, &col.name, create.if_not_exists, start_val)
			};
			exprs.push(sequence);
			field_def.default = default;
			if foreign_key.is_none() && field_def.assert.is_none() {
				field_def.assert = Some(not_null_assertion());
			}
			let mode = match generation {
				IdentityGeneration::Always => metadata::GeneratedColumnMode::IdentityAlways,
				IdentityGeneration::ByDefault => metadata::GeneratedColumnMode::IdentityByDefault,
			};
			col_meta = Some(metadata::put(
				&metadata::Key::field(tbl_name, &col.name),
				&metadata::Row::ColumnGenerated {
					mode,
					expression: None,
					identity: identity_meta_from_options(
						options,
						pgsql_column_sql_type(&col.data_type),
					)?,
				},
			));
		} else if let Some((gen_expr, storage)) = generated_spec {
			let lowered = crate::lower::write::lower_pgsql_check_condition(
				gen_expr,
				&create.name,
				schema.clone(),
				tbl_name,
				catalog,
			)?;
			let base_kind = map_pgsql_type_in(&col.data_type, catalog);
			let typed_expr = if matches!(base_kind, Kind::Any) {
				lowered
			} else {
				null_preserving_cast(base_kind, lowered, false)
			};
			let mode = match storage {
				PgGeneratedStorage::Stored => {
					field_def.value = Some(typed_expr);
					metadata::GeneratedColumnMode::Stored
				}
				PgGeneratedStorage::Virtual => {
					field_def.assert = None;
					field_def.default = DefineDefault::None;
					field_def.value = None;
					field_def.computed = Some(typed_expr);
					metadata::GeneratedColumnMode::Virtual
				}
			};
			col_meta = Some(metadata::put(
				&metadata::Key::field(tbl_name, &col.name),
				&metadata::Row::ColumnGenerated {
					mode,
					expression: Some(gen_expr.to_pgsql_string()),
					identity: None,
				},
			));
		} else if serial && matches!(field_def.default, DefineDefault::None) {
			let (sequence, default) = column_sequence(tbl_name, &col.name, create.if_not_exists);
			if create.if_not_exists {
				before.push(restart_sequence_of_new_table(tbl_name, &col.name));
			}
			exprs.push(sequence);
			field_def.default = default;
		}

		exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
		if let Some(meta) = col_meta {
			exprs.push(meta);
		}
		if !declared_column_order.iter().any(|existing| existing == &col.name) {
			declared_column_order.push(col.name.clone());
		}
	}

	for con in &create.constraints {
		match con {
			// The exclusions are lowered together once the indexes are.
			PgTableConstraint::Exclude {
				..
			} => {}
			PgTableConstraint::PrimaryKey {
				name,
				columns: cols,
				..
			} => {
				if let Some(pk_name) = name {
					exprs.push(metadata::put(
						&metadata::Key::primary_key(tbl_name),
						&metadata::Row::PrimaryKeyName {
							name: pk_name.clone(),
						},
					));
				}
				if !(cols.len() == 1 && record_id_col.as_deref() == Some(cols[0].as_str())) {
					index_counter += 1;
					let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
					let (idx_cols, idx_key_exprs) =
						collated_index_cols_and_exprs(&col_refs, record_id_col.as_deref(), |c| {
							pg_col_collations.get(c).copied()
						});
					let idx = DefineIndexStatement {
						name: Expr::Idiom(Idiom::field(format!(
							"{safe_idx_prefix}_{}_pk",
							cols.join("_")
						))),
						what: Expr::Table(TableName::from(tbl_name)),
						cols: idx_cols,
						key_exprs: idx_key_exprs,
						index: Index::Uniq {
							nulls_not_distinct: false,
						},
						kind: if create.if_not_exists {
							DefineKind::IfNotExists
						} else {
							DefineKind::Default
						},
						..Default::default()
					};
					index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				}
			}
			PgTableConstraint::Unique {
				name,
				columns: cols,
				..
			} => {
				index_counter += 1;
				let idx_name = name
					.clone()
					.unwrap_or_else(|| format!("{safe_idx_prefix}_{}_uniq", cols.join("_")));
				let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
				let (idx_cols, idx_key_exprs) =
					collated_index_cols_and_exprs(&col_refs, record_id_col.as_deref(), |c| {
						pg_col_collations.get(c).copied()
					});
				let idx = DefineIndexStatement {
					name: Expr::Idiom(Idiom::field(idx_name.clone())),
					what: Expr::Table(TableName::from(tbl_name)),
					cols: idx_cols,
					key_exprs: idx_key_exprs,
					index: Index::Uniq {
						nulls_not_distinct: false,
					},
					kind: if create.if_not_exists {
						DefineKind::IfNotExists
					} else {
						DefineKind::Default
					},
					..Default::default()
				};
				index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				if name.is_some() {
					index_exprs.push(metadata::put(
						&metadata::Key::index_meta(tbl_name, &idx_name),
						&metadata::Row::IndexMeta {
							method: "btree".to_owned(),
							options: Vec::new(),
							column_options: Vec::new(),
							opclasses: Vec::new(),
							key_sql: Vec::new(),
							where_sql: None,
							is_unique_constraint: true,
						},
					));
				}
			}
			PgTableConstraint::ForeignKey {
				..
			}
			| PgTableConstraint::Check {
				..
			} => {}
		}
	}

	exprs.extend(index_exprs);
	exprs.extend(deferrable_fk_events);
	// A key over several columns, or to a column other than the `id`, is enforced by events.
	for (key, indexes) in &emulated_keys {
		exprs.extend(lookup_index(key, indexes, None, create.if_not_exists));
		exprs.extend(key.definitions(create.if_not_exists));
	}
	let exclusions = exclude::lower_create(create, tbl_name, &check::given_names(create))?;
	exprs.extend(exclusions.iter().flat_map(|(_, definition)| definition.clone()));
	let _ = index_counter;
	let checks = check::lower_create(create, schema.as_deref(), tbl_name, catalog, &exprs)?;
	// A statement that names a constraint twice is refused.
	let mut names = constraint_names::Names::of_new_table(constraint_names::relation_name(
		schema.as_deref(),
		tbl_name,
	));
	for (name, _) in &checks {
		names.claim_check(name)?;
	}
	for (name, _) in &exclusions {
		names.claim_exclusion(name)?;
	}
	exprs.extend(checks.into_iter().flat_map(|(_, definition)| definition));
	emit_column_order(&mut exprs, tbl_name, declared_column_order, create.if_not_exists, catalog);
	before.extend(exprs);
	Ok(before)
}

/// Lower a PostgreSQL CREATE INDEX statement into SurrealDB expressions.
///
/// An `hnsw` index needs the dimensions of the column it covers, which this lowering does not
/// know: see [`lower_pgsql_create_index_over`].
pub fn lower_pgsql_create_index(idx: &CreateIndexStmt) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_create_index_over(idx, &|_, _| None)
}

/// A source of the dimensions of the vector column `column` of the table `table`, if it is one.
pub type VectorDimensions<'a> = &'a dyn Fn(&str, &str) -> Option<usize>;

/// Lower a PostgreSQL CREATE INDEX statement into SurrealDB expressions, where `dimensions` says
/// how many dimensions the vector column the index covers has.
#[inline(never)]
pub fn lower_pgsql_create_index_over(
	idx: &CreateIndexStmt,
	dimensions: VectorDimensions<'_>,
) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_create_index_with(idx, &EmptyCatalog, dimensions)
}

fn validate_index_bound_expr(expr: &crate::ir::BoundExpr, what: &str) -> Result<(), PlanError> {
	use crate::ir::BoundExpr;
	match expr {
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => Ok(()),
		BoundExpr::Param {
			..
		} => Err(PlanError::Custom(format!("parameters are not allowed in {what}"))),
		BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_) => Err(PlanError::Custom(format!("cannot use subquery in {what}"))),
		BoundExpr::WindowFunction {
			..
		} => Err(PlanError::Custom(format!("window functions are not allowed in {what}"))),
		BoundExpr::Access {
			base,
			..
		} => validate_index_bound_expr(base, what),
		BoundExpr::Binary {
			left,
			right,
			..
		} => {
			validate_index_bound_expr(left, what)?;
			validate_index_bound_expr(right, what)
		}
		BoundExpr::Unary {
			expr,
			..
		}
		| BoundExpr::IsNull {
			expr,
			..
		}
		| BoundExpr::Cast {
			expr,
			..
		}
		| BoundExpr::Collate {
			expr,
			..
		} => validate_index_bound_expr(expr, what),
		BoundExpr::FunctionCall {
			args,
			..
		} => {
			for arg in args {
				validate_index_bound_expr(arg, what)?;
			}
			Ok(())
		}
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			if let Some(op) = operand {
				validate_index_bound_expr(op, what)?;
			}
			for (w, t) in branches {
				validate_index_bound_expr(w, what)?;
				validate_index_bound_expr(t, what)?;
			}
			if let Some(el) = else_expr {
				validate_index_bound_expr(el, what)?;
			}
			Ok(())
		}
		BoundExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			validate_index_bound_expr(expr, what)?;
			validate_index_bound_expr(low, what)?;
			validate_index_bound_expr(high, what)
		}
		BoundExpr::InList {
			expr,
			list,
			..
		} => {
			validate_index_bound_expr(expr, what)?;
			for item in list {
				validate_index_bound_expr(item, what)?;
			}
			Ok(())
		}
	}
}

fn lower_pgsql_create_index_with(
	idx: &CreateIndexStmt,
	catalog: &dyn BinderCatalog,
	dimensions: VectorDimensions<'_>,
) -> Result<Vec<Expr>, PlanError> {
	let (schema, tbl_str) =
		crate::namespace::resolve_pgsql_table_name(&idx.table.parts, Some(catalog))?;
	let tbl = tbl_str.as_str();
	let record_id_col = catalog.record_id_column(schema.as_deref(), tbl);

	let method = idx.method.as_deref().map(str::to_ascii_lowercase);
	let index = match method.as_deref() {
		Some("hnsw") => {
			let column = match idx.columns.first().map(|column| &column.expr) {
				Some(surrealdb_pgsql::ast::expr::Expr::ColumnRef(column)) => {
					column.fields.last().map(String::as_str)
				}
				_ => None,
			};
			super::vector_ddl::hnsw_index(idx, column.and_then(|column| dimensions(tbl, column)))?
		}
		Some("ivfflat") => {
			return Err(PlanError::UnsupportedStatement("access method \"ivfflat\"".into()));
		}
		Some(_) | None => {
			super::vector_ddl::refuse_vector_options(idx)?;
			if idx.unique {
				Index::Uniq {
					nulls_not_distinct: false,
				}
			} else {
				Index::Idx
			}
		}
	};

	let policy = crate::dialect::DialectPolicy::postgres();
	let mut cols = Vec::with_capacity(idx.columns.len());
	let mut key_exprs: Vec<Option<Expr>> = Vec::with_capacity(idx.columns.len());
	let mut scope_opt: Option<crate::QueryScope> = None;

	for col in &idx.columns {
		if let surrealdb_pgsql::ast::expr::Expr::ColumnRef(cr) = &col.expr
			&& let Some(name) = cr.fields.last()
		{
			let stored = stored_field_name(name.as_str(), record_id_col.as_deref());
			let mode = catalog
				.column_collation(schema.as_deref(), tbl, name)
				.as_deref()
				.and_then(crate::collation::mode_of_stored)
				.or_else(|| {
					catalog
						.column_sql_type(schema.as_deref(), tbl, name)
						.filter(|d| d.canonical_text().eq_ignore_ascii_case("citext"))
						.map(|_| crate::collation::CollationMode::AsCi)
				});
			if let Some(mode) = mode
				&& !mode.is_binary()
			{
				cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
				key_exprs.push(Some(super::collation::index_key_expr(mode, stored)));
			} else {
				cols.push(Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))])));
				key_exprs.push(None);
			}
		} else if let surrealdb_pgsql::ast::expr::Expr::Collate {
			expr: inner,
			collation,
			..
		} = &col.expr
		{
			let (_, mode) =
				crate::collation::resolve_pg_collation(&collation.parts).ok_or_else(|| {
					PlanError::UnsupportedStatement(format!(
						"COLLATE {}",
						collation.parts.join(".")
					))
				})?;
			if let surrealdb_pgsql::ast::expr::Expr::ColumnRef(cr) = inner.as_ref()
				&& let Some(name) = cr.fields.last()
			{
				let stored = stored_field_name(name.as_str(), record_id_col.as_deref());
				if mode.is_binary() {
					cols.push(Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))])));
					key_exprs.push(None);
				} else {
					cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
					key_exprs.push(Some(super::collation::index_key_expr(mode, stored)));
				}
			} else {
				let scope = scope_opt.get_or_insert_with(|| {
					let mut s = crate::QueryScope::new();
					s.register_relation(schema.clone(), tbl, None, catalog, &policy);
					s
				});
				scope.refuse_aggregates_in(Some("index expression"));
				let bound = crate::binder::pgsql::bind_expr(inner, scope, catalog, &policy)?;
				validate_index_bound_expr(&bound, "index expression")?;
				let mut logical = crate::lower::expr::lower_bound_expr(&bound, &policy)?;
				if !mode.is_binary() {
					logical = super::collation::wrap_key(mode, logical);
				}
				let expr = crate::lower::write_function::logical_to_expr(&logical)?;
				cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
				key_exprs.push(Some(expr));
			}
		} else {
			let scope = scope_opt.get_or_insert_with(|| {
				let mut s = crate::QueryScope::new();
				s.register_relation(schema.clone(), tbl, None, catalog, &policy);
				s
			});
			scope.refuse_aggregates_in(Some("index expression"));
			let bound = crate::binder::pgsql::bind_expr(&col.expr, scope, catalog, &policy)?;
			validate_index_bound_expr(&bound, "index expression")?;
			let logical = crate::lower::expr::lower_bound_expr(&bound, &policy)?;
			let expr = crate::lower::write_function::logical_to_expr(&logical)?;
			cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
			key_exprs.push(Some(expr));
		}
	}

	let where_cond = match &idx.predicate {
		Some(pred) => {
			let scope = scope_opt.get_or_insert_with(|| {
				let mut s = crate::QueryScope::new();
				s.register_relation(schema.clone(), tbl, None, catalog, &policy);
				s
			});
			scope.refuse_aggregates_in(Some("index predicate"));
			let bound = crate::binder::pgsql::bind_expr(pred, scope, catalog, &policy)?;
			validate_index_bound_expr(&bound, "index predicate")?;
			let logical = crate::lower::plan::truth::lower_truth(&bound, &policy)?;
			let expr = crate::lower::write_function::logical_to_expr(&logical)?;
			Some(Cond(expr))
		}
		None => None,
	};

	let idx_name = match &idx.name {
		Some(n) => n.clone(),
		None => {
			let col_names: Vec<String> = idx
				.columns
				.iter()
				.map(|c| {
					if let surrealdb_pgsql::ast::expr::Expr::ColumnRef(cr) = &c.expr {
						cr.fields.last().cloned().unwrap_or_else(|| "expr".to_owned())
					} else if let surrealdb_pgsql::ast::expr::Expr::FunctionCall {
						name,
						..
					} = &c.expr
					{
						name.parts.last().cloned().unwrap_or_else(|| "expr".to_owned())
					} else {
						"expr".to_owned()
					}
				})
				.collect();
			let safe_tbl = tbl.replace('.', "_");
			format!("{safe_tbl}_{}_idx", col_names.join("_"))
		}
	};

	let meta_method = method.clone().unwrap_or_else(|| "btree".to_owned());
	let meta_options: Vec<String> = idx
		.options
		.iter()
		.map(|opt| match &opt.value {
			Some(v) => {
				let raw = v.to_pgsql_string();
				let cleaned = if raw.len() >= 2 && raw.starts_with('\'') && raw.ends_with('\'') {
					raw[1..raw.len() - 1].replace("''", "'")
				} else {
					raw
				};
				format!("{}={cleaned}", opt.name)
			}
			None => opt.name.clone(),
		})
		.collect();
	let meta_column_options: Vec<i64> = idx
		.columns
		.iter()
		.map(|c| {
			let desc =
				matches!(c.direction, Some(surrealdb_pgsql::ast::expr::OrderDirection::Desc));
			let nulls_first = match c.nulls {
				Some(surrealdb_pgsql::ast::expr::NullsOrder::First) => true,
				Some(surrealdb_pgsql::ast::expr::NullsOrder::Last) => false,
				None => desc,
			};
			i64::from(desc) | (i64::from(nulls_first) << 1)
		})
		.collect();
	let meta_opclasses: Vec<String> = idx
		.columns
		.iter()
		.map(|c| {
			c.opclass
				.as_ref()
				.and_then(|q| q.parts.last())
				.map(|s| s.to_ascii_lowercase())
				.unwrap_or_default()
		})
		.collect();
	let meta_key_sql: Vec<String> = idx
		.columns
		.iter()
		.enumerate()
		.map(|(i, c)| {
			let is_plain_col = matches!(&c.expr, surrealdb_pgsql::ast::expr::Expr::ColumnRef(_))
				&& key_exprs.get(i).and_then(Option::as_ref).is_none();
			if is_plain_col {
				String::new()
			} else {
				c.expr.to_pgsql_string()
			}
		})
		.collect();
	let meta_where_sql = idx.predicate.as_ref().map(|p| p.to_pgsql_string());
	let needs_index_meta = !matches!(method.as_deref(), Some("hnsw"))
		&& (meta_method != "btree"
			|| !meta_options.is_empty()
			|| meta_column_options.iter().any(|&o| o != 0)
			|| meta_opclasses.iter().any(|o| !o.is_empty())
			|| meta_key_sql.iter().any(|k| !k.is_empty())
			|| meta_where_sql.is_some());

	let key_exprs = if key_exprs.iter().any(Option::is_some) {
		key_exprs
	} else {
		Vec::new()
	};

	let index_stmt = DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(idx_name.as_str())),
		what: Expr::Table(TableName::from(tbl)),
		cols,
		key_exprs,
		where_cond,
		index,
		kind: if idx.if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		concurrently: idx.concurrently,
		..Default::default()
	};

	let mut out = vec![Expr::Define(Box::new(DefineStatement::Index(index_stmt)))];
	if needs_index_meta {
		out.push(metadata::put(
			&metadata::Key::index_meta(tbl, &idx_name),
			&metadata::Row::IndexMeta {
				method: meta_method,
				options: meta_options,
				column_options: meta_column_options,
				opclasses: meta_opclasses,
				key_sql: meta_key_sql,
				where_sql: meta_where_sql,
				is_unique_constraint: false,
			},
		));
	}
	Ok(out)
}

/// Collect unique engine table names referenced by a bound `SELECT` query (including joins,
/// subqueries, CTEs, and set-operation branches).
fn collect_bound_select_sources(select: &crate::ir::BoundSelect) -> Vec<String> {
	fn visit_source(source: &crate::ir::BoundTableSource, out: &mut BTreeSet<String>) {
		match source {
			crate::ir::BoundTableSource::Table {
				name,
				..
			} => {
				if !crate::catalog::system::is_system_catalog_table(None, name) {
					out.insert(name.clone());
				}
			}
			crate::ir::BoundTableSource::Subquery {
				query,
				..
			} => visit_select(query, out),
			crate::ir::BoundTableSource::Join {
				left,
				right,
				..
			} => {
				visit_source(left, out);
				visit_source(right, out);
			}
			crate::ir::BoundTableSource::LateralQuery {
				query,
				..
			} => visit_select(query, out),
			crate::ir::BoundTableSource::Lateral {
				..
			}
			| crate::ir::BoundTableSource::Values => {}
		}
	}
	fn visit_select(select: &crate::ir::BoundSelect, out: &mut BTreeSet<String>) {
		if let Some(with) = &select.with {
			for cte in &with.ctes {
				visit_select(&cte.query, out);
			}
		}
		if let Some(from) = &select.from {
			visit_source(from, out);
		}
		if let Some(op) = &select.set_op {
			visit_select(&op.right, out);
		}
	}
	let mut set = BTreeSet::new();
	visit_select(select, &mut set);
	set.into_iter().collect()
}

fn bound_select_has_param_or_var(select: &crate::ir::BoundSelect) -> bool {
	fn in_expr(expr: &crate::ir::BoundExpr) -> bool {
		use crate::ir::BoundExpr;
		match expr {
			BoundExpr::Param {
				..
			}
			| BoundExpr::UserVar(_) => true,
			BoundExpr::Literal(_)
			| BoundExpr::Column(_)
			| BoundExpr::SystemVar {
				..
			} => false,
			BoundExpr::Binary {
				left,
				right,
				..
			} => in_expr(left) || in_expr(right),
			BoundExpr::Unary {
				expr,
				..
			}
			| BoundExpr::IsNull {
				expr,
				..
			}
			| BoundExpr::Cast {
				expr,
				..
			}
			| BoundExpr::Collate {
				expr,
				..
			}
			| BoundExpr::Access {
				base: expr,
				..
			} => in_expr(expr),
			BoundExpr::FunctionCall {
				args,
				..
			}
			| BoundExpr::WindowFunction {
				args,
				..
			} => args.iter().any(in_expr),
			BoundExpr::Case {
				operand,
				branches,
				else_expr,
			} => {
				operand.as_deref().is_some_and(in_expr)
					|| branches.iter().any(|(w, t)| in_expr(w) || in_expr(t))
					|| else_expr.as_deref().is_some_and(in_expr)
			}
			BoundExpr::Between {
				expr,
				low,
				high,
				..
			} => in_expr(expr) || in_expr(low) || in_expr(high),
			BoundExpr::InList {
				expr,
				list,
				..
			} => in_expr(expr) || list.iter().any(in_expr),
			BoundExpr::ScalarSubquery(q) | BoundExpr::Exists(q) | BoundExpr::ArraySubquery(q) => {
				bound_select_has_param_or_var(q)
			}
			BoundExpr::InSubquery {
				expr,
				subquery,
				..
			} => in_expr(expr) || bound_select_has_param_or_var(subquery),
		}
	}
	fn in_source(source: &crate::ir::BoundTableSource) -> bool {
		use crate::ir::{BoundJoinCondition, BoundTableSource};
		match source {
			BoundTableSource::Table {
				..
			}
			| BoundTableSource::Values => false,
			BoundTableSource::Subquery {
				query,
				..
			}
			| BoundTableSource::LateralQuery {
				query,
				..
			} => bound_select_has_param_or_var(query),
			BoundTableSource::Lateral {
				targets,
				..
			} => targets.iter().any(|t| in_expr(&t.expr)),
			BoundTableSource::Join {
				left,
				right,
				condition,
				..
			} => {
				in_source(left)
					|| in_source(right)
					|| matches!(condition, Some(BoundJoinCondition::On(e)) if in_expr(e))
			}
		}
	}
	select
		.with
		.as_ref()
		.is_some_and(|w| w.ctes.iter().any(|c| bound_select_has_param_or_var(&c.query)))
		|| select.from.as_ref().is_some_and(in_source)
		|| select.where_clause.as_ref().is_some_and(in_expr)
		|| select.targets.iter().any(|t| in_expr(&t.expr))
		|| select.group_by.iter().any(in_expr)
		|| select.having.as_ref().is_some_and(in_expr)
		|| select.order_by.iter().any(|o| in_expr(&o.expr))
		|| select.limit.as_ref().is_some_and(in_expr)
		|| select.offset.as_ref().is_some_and(in_expr)
		|| select.set_op.as_ref().is_some_and(|op| bound_select_has_param_or_var(&op.right))
}

/// Lower a general SQL view (`CREATE [OR REPLACE] VIEW ... AS <select>`) whose query cannot be
/// expressed as a native SurrealDB table view (joins, subqueries, `ORDER BY`, `LIMIT`, `WITH`,
/// window functions, set operations, `HAVING`, etc.) into a `SCHEMAFULL` placeholder table with
/// typed columns plus a `Row::SqlView { virtual_view: true }` metadata row expanded on read.
#[allow(clippy::too_many_arguments)]
fn lower_general_sql_view(
	view_name: &str,
	or_replace: bool,
	dialect_tag: &str,
	sql_text: String,
	explicit_columns: &[String],
	bound: &crate::ir::BoundSelect,
	catalog: &dyn BinderCatalog,
	policy: &crate::DialectPolicy,
) -> Result<Vec<Expr>, PlanError> {
	if bound_select_has_param_or_var(bound) {
		return Err(PlanError::UnsupportedStatement(
			"CREATE VIEW over a query with a parameter or a variable".to_owned(),
		));
	}
	// A view's columns are fixed when it is created, as PostgreSQL and MySQL fix them, so a `*` is
	// the columns its relations have now. A `*` the catalog cannot list them for would be kept as
	// one column named `*`, so it is refused; a catalog that defers its checks is given the `*` to
	// be lowered again once the tables are described.
	if bound.targets.iter().any(crate::ir::BoundTarget::is_unlisted_wildcard)
		&& !catalog.defers_schema_checks()
	{
		return Err(PlanError::UnsupportedStatement(
			"CREATE VIEW over * of a relation whose columns are not known; list the columns"
				.to_owned(),
		));
	}
	let desc = bound.describe(catalog, policy);
	// A query whose `*` the binder leaves to be expanded when it runs names no columns here: the
	// view keeps none, and a read of it expands the `*` as the query does. A column list cannot
	// be applied to such a query by position.
	if desc.has_dynamic_columns() {
		if !explicit_columns.is_empty() {
			return Err(PlanError::UnsupportedStatement(
				"CREATE VIEW with a column list over a * is not supported: the columns the * \
				 stands for are not known when the view is defined"
					.to_owned(),
			));
		}
		return Ok(vec![
			Expr::Define(Box::new(DefineStatement::Table(DefineTableStatement {
				name: Expr::Table(TableName::from(view_name)),
				kind: if or_replace {
					DefineKind::Overwrite
				} else {
					DefineKind::Default
				},
				full: true,
				table_type: TableType::Normal,
				..Default::default()
			}))),
			metadata::put(
				&metadata::Key::sql_view(view_name),
				&metadata::Row::SqlView {
					dialect: dialect_tag.to_owned(),
					sql: sql_text,
					columns: Vec::new(),
					sources: collect_bound_select_sources(bound),
					virtual_view: true,
				},
			),
		]);
	}
	if explicit_columns.len() > desc.columns.len() {
		return Err(PlanError::Custom(
			"CREATE VIEW specifies more column names than columns".to_owned(),
		));
	}
	let sql_dialect = match dialect_tag {
		"mysql" => SqlTypeDialect::MySql,
		_ => SqlTypeDialect::PostgreSql,
	};
	let mut seen = std::collections::HashSet::new();
	let mut col_names = Vec::with_capacity(desc.columns.len());
	let mut col_types = Vec::with_capacity(desc.columns.len());
	for (i, col) in desc.columns.iter().enumerate() {
		let col_name = explicit_columns.get(i).cloned().unwrap_or_else(|| {
			if col.name.is_empty() || col.name == "?column?" {
				format!("column{}", i + 1)
			} else {
				col.name.clone()
			}
		});
		if !seen.insert(col_name.clone()) {
			return Err(PlanError::Custom(format!(
				"column \"{col_name}\" specified more than once"
			)));
		}
		col_names.push(col_name);
		col_types.push(col.ty);
	}
	let def_kind = if or_replace {
		DefineKind::Overwrite
	} else {
		DefineKind::Default
	};
	let mut exprs = vec![Expr::Define(Box::new(DefineStatement::Table(DefineTableStatement {
		name: Expr::Table(TableName::from(view_name)),
		kind: def_kind,
		full: true,
		table_type: TableType::Normal,
		..Default::default()
	})))];
	let id_needs_detach = col_names
		.iter()
		.zip(&col_types)
		.any(|(c, ty)| c == "id" && !RecordIdKeyLit::kind_supported(&sql_type_to_kind(*ty)));
	let rid_marker = id_needs_detach.then_some(crate::catalog::DETACHED_ID_MARKER);
	for (col_name, ty) in col_names.iter().zip(&col_types) {
		let base_kind = sql_type_to_kind(*ty);
		let stored = crate::catalog::stored_field_name(col_name, rid_marker);
		let field_kind = if stored == "id" {
			base_kind
		} else if matches!(base_kind, Kind::Any) {
			Kind::Any
		} else {
			Kind::either(vec![Kind::None, Kind::Null, base_kind])
		};
		exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(
			DefineFieldStatement {
				name: Expr::Idiom(Idiom::field(stored)),
				what: Expr::Table(TableName::from(view_name)),
				flexible: holds_object(&field_kind),
				field_kind: Some(field_kind),
				kind: DefineKind::Overwrite,
				sql_type: sql_type_to_declared(*ty, sql_dialect),
				..Default::default()
			},
		)))));
	}
	if id_needs_detach {
		exprs.push(metadata::put(
			&metadata::Key::table(view_name),
			&metadata::Row::RecordIdColumn {
				column: crate::catalog::DETACHED_ID_MARKER.to_owned(),
			},
		));
	}
	let sources = collect_bound_select_sources(bound);
	exprs.push(metadata::put(
		&metadata::Key::column_order(view_name),
		&metadata::Row::ColumnOrder {
			columns: col_names.clone(),
		},
	));
	exprs.push(metadata::put(
		&metadata::Key::sql_view(view_name),
		&metadata::Row::SqlView {
			dialect: dialect_tag.to_owned(),
			sql: sql_text,
			columns: col_names,
			sources,
			virtual_view: true,
		},
	));
	Ok(exprs)
}

/// Lower `ALTER INDEX [IF EXISTS] old_name RENAME TO new_name`.
fn lower_pgsql_alter_index(
	alter: &surrealdb_pgsql::ast::stmt::AlterIndexStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (req_schema, resolved) =
		crate::namespace::resolve_pgsql_table_name(&alter.name.parts, Some(catalog))?;
	let idx_name = resolved.split_once('.').map_or(resolved.as_str(), |(_, r)| r);
	let target_schema = req_schema.as_deref().unwrap_or("public");
	let tables = catalog.constraint_tables();
	let found = tables.iter().find_map(|tbl| {
		let tbl_schema =
			tbl.name.split_once('.').map(|(s, _)| s).or(tbl.schema.as_deref()).unwrap_or("public");
		if tbl_schema != target_schema {
			return None;
		}
		tbl.indexes.iter().find(|i| i.name == idx_name).map(|i| (tbl, i))
	});
	let Some((table, index)) = found else {
		if catalog.defers_schema_checks() || alter.if_exists {
			return Ok(Vec::new());
		}
		return Err(PlanError::UndefinedTable(idx_name.to_owned()));
	};
	if idx_name == alter.new_name {
		return Ok(Vec::new());
	}
	let new_def = rename_table::recreate_index_statement(
		&table.name,
		&alter.new_name,
		index,
		table,
		table.record_id_column.as_deref(),
		Dialect::PostgreSql,
	)?;
	let mut exprs = vec![
		Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
			name: Expr::Idiom(Idiom::field(idx_name)),
			what: Expr::Table(TableName::from(table.name.as_str())),
			if_exists: true,
		}))),
		Expr::Define(Box::new(DefineStatement::Index(new_def))),
	];
	if let Some(meta) = table.index_meta.get(idx_name) {
		exprs.push(metadata::put(
			&metadata::Key::index_meta(&table.name, &alter.new_name),
			&metadata::Row::IndexMeta {
				method: meta.method.clone(),
				options: meta.options.clone(),
				column_options: meta.column_options.clone(),
				opclasses: meta.opclasses.clone(),
				key_sql: meta.key_sql.clone(),
				where_sql: meta.where_sql.clone(),
				is_unique_constraint: meta.is_unique_constraint,
			},
		));
		exprs.push(metadata::remove(&metadata::Key::index_meta(&table.name, idx_name)));
	}
	Ok(exprs)
}

/// Lower a PostgreSQL CREATE VIEW statement into SurrealDB expressions, with no description of the
/// schema: see [`lower_pgsql_create_view_with`].
pub fn lower_pgsql_create_view(view: &CreateViewStmt) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_create_view_with(view, &EmptyCatalog)
}

/// Lower a PostgreSQL CREATE VIEW statement into a table view that reads the one table the query
/// names, keeping the projection and the filter of the query ([`lower_pgsql_view_query`]).
///
/// The view holds the rows of the table that pass the filter, as of the time it is defined and
/// after every later write to the table. `catalog` says which columns of the table hold record
/// links, which the filter compares by key.
///
/// A materialized view is not a view of the engine: it is a table that holds the rows of the query
/// as of its last fill ([`materialized::lower_create`]).
#[inline(never)]
pub fn lower_pgsql_create_view_with(
	view: &CreateViewStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if let Some(clauses) = &view.materialized {
		return materialized::lower_create(view, clauses, catalog);
	}
	let (_, view_name_str) =
		crate::namespace::resolve_pgsql_table_name(&view.name.parts, Some(catalog))?;
	let view_name = view_name_str.as_str();
	match lower_pgsql_view_query(&view.query, &view.columns, catalog) {
		Ok(query) => {
			let table_def = DefineTableStatement {
				name: Expr::Table(TableName::from(view_name)),
				kind: if view.or_replace {
					DefineKind::Overwrite
				} else {
					DefineKind::Default
				},
				view: Some(View {
					expr: query.fields,
					what: query.what,
					cond: query.cond,
					group: query.group,
				}),
				..Default::default()
			};
			Ok(vec![Expr::Define(Box::new(DefineStatement::Table(table_def)))])
		}
		Err(PlanError::UnsupportedStatement(msg)) => {
			if msg.contains("column list over a *")
				|| msg.contains("over a column that holds other than numbers")
			{
				return Err(PlanError::UnsupportedStatement(msg));
			}
			let policy = crate::DialectPolicy::postgres();
			let mut query = view.query.clone();
			expand_pgsql_view_star(&mut query, catalog)?;
			let bound = crate::binder::pgsql::bind_top_select(&query, catalog, &policy)?;
			lower_general_sql_view(
				view_name,
				view.or_replace,
				"pgsql",
				query.to_pgsql_string(),
				&view.columns,
				&bound,
				catalog,
				&policy,
			)
		}
		Err(other) => Err(name_materialized_view_refusal(other, false)),
	}
}

/// A refusal of the query of a view, worded for the statement that was refused: the query of a
/// materialized view is refused for what the query of a view is, and says `CREATE MATERIALIZED
/// VIEW`, and a column list longer than the query is worded as PostgreSQL words it for one.
fn name_materialized_view_refusal(refusal: PlanError, materialized: bool) -> PlanError {
	if !materialized {
		return refusal;
	}
	if let PlanError::UnsupportedStatement(message) = &refusal
		&& let Some(rest) = message.strip_prefix("CREATE VIEW")
	{
		return PlanError::UnsupportedStatement(format!("CREATE MATERIALIZED VIEW{rest}"));
	}
	if let PlanError::Custom(message) = &refusal
		&& message.starts_with("CREATE VIEW specifies more")
	{
		return PlanError::Custom("too many column names were specified".into());
	}
	refusal
}

/// Refuse a statement that writes to a materialized view ([`materialized::refuse_write`]).
pub fn refuse_pgsql_materialized_view_write(
	stmt: &PgStatement,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	materialized::refuse_write(stmt, catalog)
}

/// Lower a PostgreSQL `REFRESH MATERIALIZED VIEW` statement
/// ([`materialized::lower_refresh`]).
#[inline(never)]
pub fn lower_pgsql_refresh_with(
	refresh: &RefreshMaterializedViewStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	materialized::lower_refresh(refresh, catalog)
}

/// Refuse a `DROP TABLE`, `DROP VIEW` or `DROP MATERIALIZED VIEW` that names a relation of
/// another kind than the statement removes, as PostgreSQL does (`42809`): a materialized view is
/// removed by `DROP MATERIALIZED VIEW` alone, and `DROP MATERIALIZED VIEW` removes nothing else.
///
/// A relation the catalog does not list is not refused here: the statement removes it, or finds
/// it absent, as it would anyway. A plain table and a plain view are not told apart, as they are
/// not by `DROP TABLE` and `DROP VIEW`.
fn check_drop_kinds(drop: &PgDropStmt, catalog: &dyn BinderCatalog) -> Result<(), PlanError> {
	if !matches!(
		drop.object_type,
		DropObjectType::Table | DropObjectType::View | DropObjectType::MaterializedView
	) {
		return Ok(());
	}
	for name in &drop.names {
		let (_, table) = crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
		let Relation::Is(kind) = catalog.relation(&table) else {
			continue;
		};
		let is_materialized = kind == RelationKind::MaterializedView;
		let removes_materialized = drop.object_type == DropObjectType::MaterializedView;
		if is_materialized == removes_materialized {
			continue;
		}
		let shown = name.parts.last().map_or(table.as_str(), String::as_str);
		let what = match drop.object_type {
			DropObjectType::Table => "table",
			DropObjectType::View => "view",
			DropObjectType::MaterializedView => "materialized view",
			DropObjectType::Index
			| DropObjectType::Schema
			| DropObjectType::Type
			| DropObjectType::Domain
			| DropObjectType::Sequence => continue,
		};
		return Err(PlanError::WrongObjectType(format!("\"{shown}\" is not a {what}")));
	}
	Ok(())
}

/// What `DROP SEQUENCE` does about the column defaults that draw from the sequences it drops:
/// PostgreSQL refuses the drop (`2BP01`), and with `CASCADE` it drops those defaults, which leaves
/// the columns in place with no default. The result drops the defaults, ahead of the sequence,
/// and is empty for any other `DROP`.
fn drop_sequence_defaults(
	drop: &PgDropStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if drop.object_type != DropObjectType::Sequence {
		return Ok(Vec::new());
	}
	let tables = catalog.constraint_tables();
	let mut exprs = Vec::new();
	for name in &drop.names {
		let (_, sequence) = crate::namespace::resolve_pgsql_table_name(&name.parts, None)?;
		for table in &tables {
			for column in &table.columns {
				if column.sequence.as_deref() != Some(sequence.as_str()) {
					continue;
				}
				if !drop.cascade {
					return Err(PlanError::WrongObjectType(format!(
						"cannot drop sequence {sequence} because other objects depend on it"
					)));
				}
				let mut field = alter_column(&table.name, &column.name);
				restate_set_default(catalog, &table.name, &column.name, None, &mut field);
				field.default = AlterDefault::Drop;
				exprs.push(alter_field(field));
			}
		}
	}
	Ok(exprs)
}

/// What `DROP TABLE` does about the foreign keys of other tables that refer to the tables it
/// drops: PostgreSQL refuses the drop (`2BP01`), and with `CASCADE` it drops the keys with the
/// table. The result drops those keys, ahead of the table, and is empty for any other `DROP`.
fn drop_referencing_keys(
	drop: &PgDropStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if drop.object_type != DropObjectType::Table {
		return Ok(Vec::new());
	}
	let mut dropped = Vec::new();
	for name in &drop.names {
		let (_, table) = crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
		dropped.push(table);
	}
	let keys = keys_referring_to(catalog, &dropped);
	if let Some(key) = keys.first()
		&& !drop.cascade
	{
		return Err(PlanError::WrongObjectType(format!(
			"cannot drop table {} because other objects depend on it",
			key.target
		)));
	}
	let mut dropped_keys: Vec<Expr> =
		keys.iter().flat_map(|key| drop_key(&key.holder, &key.key)).collect();
	dropped_keys.extend(release_targets(catalog, &dropped));
	Ok(dropped_keys)
}

/// Lower `ALTER TABLE ... RENAME CONSTRAINT old_name TO new_name`.
fn lower_rename_constraint(
	catalog: &dyn BinderCatalog,
	relation: &surrealdb_pgsql::ast::expr::QualifiedName,
	schema: Option<&str>,
	table: &str,
	old_name: &str,
	new_name: &str,
) -> Result<Vec<Expr>, PlanError> {
	if old_name == new_name {
		return Ok(Vec::new());
	}
	let Some(listed) = listed_table(catalog, schema, table) else {
		if catalog.defers_schema_checks() {
			return Ok(Vec::new());
		}
		return Err(PlanError::UndefinedConstraint {
			constraint: old_name.to_owned(),
			table: table.to_owned(),
		});
	};
	match constraint_target(&listed, old_name) {
		Some(ConstraintTarget::RecordId)
		| Some(ConstraintTarget::Index {
			primary: true,
			..
		}) => Ok(vec![metadata::put(
			&metadata::Key::primary_key(table),
			&metadata::Row::PrimaryKeyName {
				name: new_name.to_owned(),
			},
		)]),
		Some(ConstraintTarget::Index {
			name: idx_name,
			primary: false,
		}) => {
			let Some(idx) = listed.indexes.iter().find(|i| i.name == idx_name) else {
				return Err(PlanError::UndefinedConstraint {
					constraint: old_name.to_owned(),
					table: table.to_owned(),
				});
			};
			let rid = listed.record_id_column.as_deref();
			let cols: Vec<Expr> = idx
				.columns
				.iter()
				.map(|c| {
					Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored_field_name(c, rid)))]))
				})
				.collect();
			let new_def = DefineIndexStatement {
				name: Expr::Idiom(Idiom::field(new_name)),
				what: Expr::Table(TableName::from(table)),
				cols,
				index: if idx.unique {
					Index::Uniq {
						nulls_not_distinct: false,
					}
				} else {
					Index::Idx
				},
				kind: DefineKind::Default,
				..Default::default()
			};
			let mut out = vec![
				Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
					name: Expr::Idiom(Idiom::field(idx_name.as_str())),
					what: Expr::Table(TableName::from(table)),
					if_exists: true,
				}))),
				Expr::Define(Box::new(DefineStatement::Index(new_def))),
			];
			if let Some(excl) = listed.exclusions.iter().find(|e| e.name == idx_name) {
				out.push(metadata::remove(&metadata::Key::index(table, &idx_name)));
				out.push(metadata::put(
					&metadata::Key::index(table, new_name),
					&metadata::Row::Exclusion {
						method: excl.method.clone(),
					},
				));
			} else if let Some(meta) = listed.index_meta.get(&idx_name) {
				out.push(metadata::remove(&metadata::Key::index_meta(table, &idx_name)));
				out.push(metadata::put(
					&metadata::Key::index_meta(table, new_name),
					&metadata::Row::IndexMeta {
						method: meta.method.clone(),
						options: meta.options.clone(),
						column_options: meta.column_options.clone(),
						opclasses: meta.opclasses.clone(),
						key_sql: meta.key_sql.clone(),
						where_sql: meta.where_sql.clone(),
						is_unique_constraint: true,
					},
				));
			} else {
				out.push(metadata::put(
					&metadata::Key::index_meta(table, new_name),
					&metadata::Row::IndexMeta {
						method: "btree".to_owned(),
						options: Vec::new(),
						column_options: Vec::new(),
						opclasses: Vec::new(),
						key_sql: Vec::new(),
						where_sql: None,
						is_unique_constraint: true,
					},
				));
			}
			Ok(out)
		}
		Some(ConstraintTarget::ForeignKey {
			key,
		}) => {
			if key.is_emulated() {
				use super::foreign_key_emulated::{EmulatedKey, TableInfo};
				let mut out = Vec::new();
				out.extend(EmulatedKey::of_info(table, &key).removal(true));
				let mut updated = EmulatedKey::of_info(table, &key);
				new_name.clone_into(&mut updated.name);
				let child_info = TableInfo::listed(catalog, table);
				let target_info = TableInfo::listed(catalog, &updated.target);
				updated.bind_tables(child_info.as_ref(), target_info.as_ref());
				out.extend(updated.definitions(false));
				Ok(out)
			} else {
				let col = &key.column;
				let col_info = listed.columns.iter().find(|c| c.name == *col);
				let nullable = col_info.is_none_or(|c| c.is_nullable);
				let default = engine_column_shape(catalog, table, col)
					.and_then(|s| s.default)
					.map_or(DefineDefault::None, DefineDefault::Set);
				let new_key = KeyColumn {
					table,
					column: col,
					target: &key.target_table,
					name: new_name,
				};
				let timing = ConstraintTiming {
					deferrable: key.deferrable,
					initially_deferred: key.initially_deferred,
				};
				let pg_on_delete = match key.on_delete {
					crate::ReferentialAction::NoAction => PgReferentialAction::NoAction,
					crate::ReferentialAction::Restrict => PgReferentialAction::Restrict,
					crate::ReferentialAction::Cascade => PgReferentialAction::Cascade,
					crate::ReferentialAction::SetNull => PgReferentialAction::SetNull,
					crate::ReferentialAction::SetDefault => PgReferentialAction::SetDefault,
				};
				let reference =
					field_reference_with_timing(pg_on_delete, new_key, &default, key.deferrable);
				let assert = existence_assertion_with_timing(
					table,
					col,
					new_name,
					&key.target_table,
					nullable,
					timing,
				);
				let mut out = Vec::new();
				if key.deferrable && key.on_delete == crate::ReferentialAction::NoAction {
					out.push(super::foreign_key::remove_deferrable_delete_event(
						table,
						old_name,
						&key.target_table,
					));
				}
				let stored = stored_field_name(col, listed.record_id_column.as_deref());
				let mut alter_f = alter_column(table, stored);
				alter_f.reference = AlterKind::Set(reference);
				alter_f.assert = AlterKind::Set(assert);
				out.push(alter_field(alter_f));
				if key.deferrable && key.on_delete == crate::ReferentialAction::NoAction {
					out.push(deferrable_delete_event(new_key, key.initially_deferred, false));
				}
				Ok(out)
			}
		}
		Some(ConstraintTarget::Check {
			name: check_name,
		}) => {
			let Some(chk) = listed.checks.iter().find(|c| c.name == check_name) else {
				return Err(PlanError::UndefinedConstraint {
					constraint: old_name.to_owned(),
					table: table.to_owned(),
				});
			};
			let body_sql = chk
				.definition
				.strip_prefix("CHECK (")
				.and_then(|s| s.strip_suffix(')'))
				.unwrap_or(&chk.definition);
			let parsed = surrealdb_pgsql::parse_expr(body_sql).map_err(|e| {
				PlanError::UnsupportedStatement(format!(
					"RENAME CONSTRAINT \"{old_name}\": cannot reparse CHECK expression: {e}"
				))
			})?;
			let lowered =
				check::lower_renamed_pg(catalog, relation, schema, &listed, new_name, &parsed)?;
			Ok(vec![
				check::remove_event(table, &check_name, true),
				check::define_event(table, &lowered, false),
				check::put_row(table, &lowered),
			])
		}
		None => Err(PlanError::UndefinedConstraint {
			constraint: old_name.to_owned(),
			table: table.to_owned(),
		}),
	}
}

/// Lower a PostgreSQL ALTER TABLE statement into SurrealDB expressions, with no description of the
/// schema: see [`lower_pgsql_alter_table_with`].
pub fn lower_pgsql_alter_table(alter: &AlterTableStmt) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_alter_table_with(alter, &EmptyCatalog)
}

/// The table of `catalog` that an `ALTER TABLE` of the table `name` in `schema` names, when the
/// catalog lists it.
fn listed_table(
	catalog: &dyn BinderCatalog,
	_schema: Option<&str>,
	name: &str,
) -> Option<TableSchema> {
	catalog.constraint_tables().into_iter().find(|table| table.name == name)
}

/// Whether `catalog` declares the column `column` of the table the engine stores as `table`: it
/// lists the column, or an earlier statement of the request declares it.
///
/// Every table the catalog lists has an `id` column, declared or not, so the listing says nothing
/// of a column of that name: only a declaration of it counts.
fn declares_column(catalog: &dyn BinderCatalog, table: &str, column: &str) -> bool {
	let listed = column != "id"
		&& catalog.constraint_tables().iter().any(|listed| {
			listed.name == table && listed.columns.iter().any(|held| held.name == column)
		});
	listed || engine_column_shape(catalog, table, column).is_some()
}

/// Lower `DROP CONSTRAINT name` of table `table`.
///
/// The name is resolved against the constraints the catalog lists for the table
/// ([`constraint_target`]):
///
/// - a `UNIQUE` or `EXCLUDE` constraint removes its index;
/// - a foreign key removes the `REFERENCE` and the existence `ASSERT` of its field and keeps its
///   type, so the column still reads and writes as a key;
/// - a check removes its event;
/// - the primary key removes the `<table>_<columns>_pk` index when there is one, and is refused
///   (`0A000`) when it is the record id, which cannot be dropped;
/// - a name the table does not have is `42704`, or nothing to do under `IF EXISTS`.
///
/// A table the catalog does not list (the session may not view definitions, or the table does not
/// exist) cannot be resolved against, and the name is taken as the name of an index.
fn lower_drop_constraint(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	name: &str,
	if_exists: bool,
) -> Result<Vec<Expr>, PlanError> {
	let remove_index = |index: &str| {
		Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
			name: Expr::Idiom(Idiom::field(index)),
			what: Expr::Table(TableName::from(table)),
			if_exists,
		})))
	};
	let Some(listed) = listed_table(catalog, schema, table) else {
		return Ok(vec![remove_index(name)]);
	};
	match constraint_target(&listed, name) {
		Some(ConstraintTarget::Index {
			name: index,
			..
		}) => {
			check_index_kept(catalog, Dialect::PostgreSql, table, &index, Some(name))?;
			let mut out = vec![remove_index(&index)];
			if listed.index_meta.contains_key(&index) {
				out.push(metadata::remove(&metadata::Key::index_meta(table, &index)));
			}
			Ok(out)
		}
		Some(ConstraintTarget::ForeignKey {
			key,
		}) => Ok(drop_key(table, &key)),
		Some(ConstraintTarget::Check {
			name: check,
		}) => Ok(vec![check::remove_event(table, &check, if_exists)]),
		Some(ConstraintTarget::RecordId) => Err(PlanError::UnsupportedStatement(format!(
			"DROP CONSTRAINT \"{name}\": the primary key of \"{table}\" is its record id, which cannot be dropped"
		))),
		None if if_exists => Ok(Vec::new()),
		None => Err(PlanError::UndefinedConstraint {
			constraint: name.to_owned(),
			table: table.to_owned(),
		}),
	}
}

/// Lower a PostgreSQL ALTER TABLE statement into SurrealDB expressions.
///
/// `catalog` describes the schema the statement runs against. `DROP CONSTRAINT` resolves its name
/// against the constraints the catalog lists, and `ADD FOREIGN KEY` needs to know that its column
/// is declared; see [`lower_drop_constraint`] and [`lower_add_foreign_key`].
///
/// `ALTER TABLE IF EXISTS` over a table that is not there is a no-op, as in PostgreSQL, which
/// skips every action without reading it: the statement lowers to nothing, where a definition
/// over a table that is not there would create it. A catalog that lists no relation does not say
/// whether the table is there, so the actions are lowered to run only when the table is there as
/// the statement runs, and a refusal of an action is left to that run too.
#[inline(never)]
pub fn lower_pgsql_alter_table_with(
	alter: &AlterTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if !alter.if_exists {
		return lower_alter_actions(alter, catalog);
	}
	let (_, tbl_name_str) =
		crate::namespace::resolve_pgsql_table_name(&alter.name.parts, Some(catalog))?;
	let tbl_name = tbl_name_str.as_str();
	match catalog.relation(tbl_name) {
		Relation::Is(_) => lower_alter_actions(alter, catalog),
		Relation::Absent => Ok(Vec::new()),
		Relation::Unknown => {
			let actions = match lower_alter_actions(alter, catalog) {
				Ok(actions) => actions,
				Err(refusal) => vec![Expr::Throw(Box::new(Expr::Literal(Literal::String(
					Strand::from(refusal.to_string().as_str()),
				))))],
			};
			if actions.is_empty() {
				return Ok(actions);
			}
			Ok(vec![when_table_is_there(tbl_name, actions)])
		}
	}
}

/// The expressions of the actions of `alter`, which `ALTER TABLE IF EXISTS` runs for a table that
/// is there.
fn lower_alter_actions(
	alter: &AlterTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	refuse_empty_pgsql_column_names(alter.actions.iter().filter_map(|action| {
		if let AlterTableAction::AddColumn {
			column,
			..
		} = action
		{
			Some(column.name.as_str())
		} else if let AlterTableAction::RenameColumn {
			new_name,
			..
		} = action
		{
			Some(new_name.as_str())
		} else {
			None
		}
	}))?;
	let (schema, mut tbl_name_str) =
		crate::namespace::resolve_pgsql_table_name(&alter.name.parts, Some(catalog))?;

	materialized::refuse_alter(alter, catalog)?;
	refuse_initially_deferred(alter_timings(alter))?;
	let mut exprs = Vec::new();
	// An action reads the declarations the actions before it make, as the statement runs them in
	// order.
	let mut staged = StagedCatalog::new(catalog);
	for action in &alter.actions {
		let staged_from = exprs.len();
		let tbl_name = tbl_name_str.as_str();
		match action {
			AlterTableAction::Unsupported {
				feature,
			} => return Err(unsupported_feature(feature)),
			AlterTableAction::AddColumn {
				if_not_exists,
				column,
			} => {
				// `ADD COLUMN IF NOT EXISTS` over a column that is there is a no-op: PostgreSQL
				// skips the action without reading the column's type, default, foreign key or
				// constraints.
				if *if_not_exists && declares_column(&staged, tbl_name, &column.name) {
					continue;
				}
				super::vector_ddl::check_column(&column.data_type)?;
				let serial = is_serial(&column.data_type);
				let domain = domain_of(&column.data_type, catalog)?;
				let own_not_null = serial
					|| column.constraints.iter().any(|c| {
						matches!(c, ColumnConstraint::NotNull | ColumnConstraint::PrimaryKey { .. })
					});
				let not_null = own_not_null;
				let own_rid = staged.record_id_column(schema.as_deref(), tbl_name);
				let foreign_key =
					column_foreign_key(column, tbl_name, own_rid.as_deref(), &staged)?;
				if let Some(fk) = &foreign_key {
					check_target_exists(&staged, &fk.target, tbl_name)?;
					if domain.is_some() {
						return Err(PlanError::unsupported(format!(
							"a foreign key on the column \"{}\" of \"{tbl_name}\", which is of a domain",
							column.name
						)));
					}
				}
				let mut field_def = DefineFieldStatement {
					name: Expr::Idiom(Idiom::field(column.name.as_str())),
					what: Expr::Table(TableName::from(tbl_name)),
					field_kind: Some(match &foreign_key {
						Some(fk) => link_kind(&fk.target, !not_null),
						None => key_column_kind(
							&column.name,
							column_kind(&column.data_type, not_null, catalog),
						),
					}),
					kind: if *if_not_exists {
						DefineKind::IfNotExists
					} else {
						DefineKind::Default
					},
					sql_type: Some(pgsql_column_declared_type(&column.data_type, catalog)?),
					..Default::default()
				};
				let add_col_collation = resolve_pg_column_collation(column)?;
				let add_col_mode = add_col_collation.as_ref().map(|(_, m)| *m);
				let mut add_col_indexes = Vec::new();
				let safe_idx_prefix = tbl_name.replace('.', "_");
				for con in &column.constraints {
					match con {
						ColumnConstraint::NotNull => {
							if foreign_key.is_none() {
								field_def.assert = Some(not_null_assertion());
							}
						}
						ColumnConstraint::Default(def) => {
							refuse_bounded_sequence_default(def, &staged)?;
							let lowered =
								lower_pgsql_default(def, &column.data_type, domain.as_ref())?;
							field_def.default = DefineDefault::Set(match &foreign_key {
								Some(fk) => link_assignment(&fk.target, lowered, !not_null),
								None => lowered,
							});
						}
						ColumnConstraint::Unsupported {
							feature,
						} => return Err(unsupported_feature(feature)),
						ColumnConstraint::PrimaryKey {
							..
						} => {
							if foreign_key.is_none() {
								field_def.assert = Some(not_null_assertion());
							}
							let (idx_cols, idx_key_exprs) = collated_index_cols_and_exprs(
								&[column.name.as_str()],
								None,
								|_| add_col_mode,
							);
							add_col_indexes.push(Expr::Define(Box::new(DefineStatement::Index(
								DefineIndexStatement {
									name: Expr::Idiom(Idiom::field(format!(
										"{safe_idx_prefix}_{}_pk",
										column.name
									))),
									what: Expr::Table(TableName::from(tbl_name)),
									cols: idx_cols,
									key_exprs: idx_key_exprs,
									index: Index::Uniq {
										nulls_not_distinct: false,
									},
									kind: if *if_not_exists {
										DefineKind::IfNotExists
									} else {
										DefineKind::Default
									},
									..Default::default()
								},
							))));
						}
						ColumnConstraint::Unique {
							name,
							..
						} => {
							let idx_name = name.clone().unwrap_or_else(|| {
								format!("{safe_idx_prefix}_{}_uniq", column.name)
							});
							let (idx_cols, idx_key_exprs) = collated_index_cols_and_exprs(
								&[column.name.as_str()],
								None,
								|_| add_col_mode,
							);
							add_col_indexes.push(Expr::Define(Box::new(DefineStatement::Index(
								DefineIndexStatement {
									name: Expr::Idiom(Idiom::field(idx_name)),
									what: Expr::Table(TableName::from(tbl_name)),
									cols: idx_cols,
									key_exprs: idx_key_exprs,
									index: Index::Uniq {
										nulls_not_distinct: false,
									},
									kind: if *if_not_exists {
										DefineKind::IfNotExists
									} else {
										DefineKind::Default
									},
									..Default::default()
								},
							))));
						}
						ColumnConstraint::Null
						| ColumnConstraint::Collate(_)
						| ColumnConstraint::References {
							..
						}
						| ColumnConstraint::Check {
							..
						}
						| ColumnConstraint::Identity {
							..
						}
						| ColumnConstraint::Generated {
							..
						} => {}
					}
				}
				if let Some((coll_name, _)) = add_col_collation
					&& !coll_name.eq_ignore_ascii_case("default")
				{
					add_col_indexes.push(metadata::put(
						&metadata::Key::collation(tbl_name, &column.name),
						&metadata::Row::ColumnCollation {
							collation: coll_name,
						},
					));
				}
				let mut add_col_meta: Option<Expr> = None;
				if serial {
					let (sequence, default) =
						column_sequence_with_start(tbl_name, &column.name, *if_not_exists, (1, 1));
					exprs.push(sequence);
					field_def.default = default;
					if foreign_key.is_none() && field_def.assert.is_none() {
						field_def.assert = Some(not_null_assertion());
					}
				} else if let Some((generation, options)) =
					column.constraints.iter().find_map(|c| match c {
						ColumnConstraint::Identity {
							generation,
							options,
						} => Some((*generation, options)),
						ColumnConstraint::PrimaryKey {
							..
						}
						| ColumnConstraint::NotNull
						| ColumnConstraint::Null
						| ColumnConstraint::Default(_)
						| ColumnConstraint::Unique {
							..
						}
						| ColumnConstraint::References {
							..
						}
						| ColumnConstraint::Check {
							..
						}
						| ColumnConstraint::Generated {
							..
						}
						| ColumnConstraint::Unsupported {
							..
						}
						| ColumnConstraint::Collate(_) => None,
					}) {
					let start_val =
						identity_counting(options, pgsql_column_sql_type(&column.data_type))?;
					let custom_seq = options.sequence_name.as_deref().map(identity_sequence_name);
					let (sequence, default) = if let Some(seq_name) = custom_seq.as_deref() {
						column_sequence_named(seq_name, *if_not_exists, start_val)
					} else {
						column_sequence_with_start(
							tbl_name,
							&column.name,
							*if_not_exists,
							start_val,
						)
					};
					exprs.push(sequence);
					field_def.default = default;
					if foreign_key.is_none() && field_def.assert.is_none() {
						field_def.assert = Some(not_null_assertion());
					}
					let mode = match generation {
						IdentityGeneration::Always => metadata::GeneratedColumnMode::IdentityAlways,
						IdentityGeneration::ByDefault => {
							metadata::GeneratedColumnMode::IdentityByDefault
						}
					};
					add_col_meta = Some(metadata::put(
						&metadata::Key::field(tbl_name, &column.name),
						&metadata::Row::ColumnGenerated {
							mode,
							expression: None,
							identity: identity_meta_from_options(
								options,
								pgsql_column_sql_type(&column.data_type),
							)?,
						},
					));
				} else if let Some((gen_expr, storage)) =
					column.constraints.iter().find_map(|c| match c {
						ColumnConstraint::Generated {
							expr,
							storage,
						} => Some((expr, *storage)),
						ColumnConstraint::PrimaryKey {
							..
						}
						| ColumnConstraint::NotNull
						| ColumnConstraint::Null
						| ColumnConstraint::Default(_)
						| ColumnConstraint::Unique {
							..
						}
						| ColumnConstraint::References {
							..
						}
						| ColumnConstraint::Check {
							..
						}
						| ColumnConstraint::Identity {
							..
						}
						| ColumnConstraint::Unsupported {
							..
						}
						| ColumnConstraint::Collate(_) => None,
					}) {
					let lowered = crate::lower::write::lower_pgsql_check_condition(
						gen_expr,
						&alter.name,
						schema.clone(),
						tbl_name,
						&staged,
					)?;
					let base_kind = map_pgsql_type_in(&column.data_type, catalog);
					let typed_expr = if matches!(base_kind, Kind::Any) {
						lowered
					} else {
						null_preserving_cast(base_kind, lowered, false)
					};
					let mode = match storage {
						PgGeneratedStorage::Stored => {
							field_def.value = Some(typed_expr);
							metadata::GeneratedColumnMode::Stored
						}
						PgGeneratedStorage::Virtual => {
							field_def.assert = None;
							field_def.default = DefineDefault::None;
							field_def.value = None;
							field_def.computed = Some(typed_expr);
							metadata::GeneratedColumnMode::Virtual
						}
					};
					add_col_meta = Some(metadata::put(
						&metadata::Key::field(tbl_name, &column.name),
						&metadata::Row::ColumnGenerated {
							mode,
							expression: Some(gen_expr.to_pgsql_string()),
							identity: None,
						},
					));
				}
				let mut add_col_deferrable_event: Option<Expr> = None;
				if let Some(fk) = &foreign_key {
					let name =
						fk.name.clone().unwrap_or_else(|| constraint_name(tbl_name, &column.name));
					let key = KeyColumn {
						table: tbl_name,
						column: &column.name,
						target: &fk.target,
						name: &name,
					};
					field_def.reference = Some(field_reference_with_timing(
						fk.on_delete,
						key,
						&field_def.default,
						fk.timing.deferrable,
					));
					field_def.assert = Some(existence_assertion_with_timing(
						tbl_name,
						&column.name,
						&name,
						&fk.target,
						!not_null,
						fk.timing,
					));
					if fk.timing.deferrable && fk.on_delete == PgReferentialAction::NoAction {
						add_col_deferrable_event = Some(deferrable_delete_event(
							key,
							fk.timing.initially_deferred,
							*if_not_exists,
						));
					}
				}
				let backfill_default = if column.name != "id"
					&& let DefineDefault::Set(ref def) = field_def.default
					&& (not_null
						|| staged.get_table(schema.as_deref(), tbl_name).is_some()
						|| staged.constraint_tables().iter().any(|t| t.name == tbl_name))
				{
					Some(def.clone())
				} else {
					None
				};
				if let Some(def) = backfill_default {
					if not_null && matches!(def, Expr::Literal(_)) {
						// Constant NOT NULL default: attach a lazy O(1) field migration directly
						// so SCHEMAFULL v4 tables with existing rows backfill without a full
						// rewrite.
						field_def.migrate = Some(MigrateClause {
							name: next_sql_migration_name("add", &column.name),
							using: def.clone(),
							fallback: Some(def),
						});
						exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(
							field_def,
						)))));
					} else if not_null {
						// Non-literal NOT NULL default (for example uuid_generate_v4() or now()):
						// define nullable first, backfill existing rows with UPDATE, then narrow
						// with a pure identity MIGRATE clause.
						let target_kind = field_def.field_kind.clone();
						let target_assert = field_def.assert.take();
						if let Some(ref k) = target_kind
							&& !column_admits_none(k, catalog)
						{
							field_def.field_kind =
								Some(Kind::either(vec![Kind::None, Kind::Null, k.clone()]));
						}
						let col_idiom = Idiom::field(column.name.as_str());
						let define_expr =
							Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def))));
						let update_expr = Expr::Update(Box::new(UpdateStatement {
							what: vec![Expr::Table(TableName::from(tbl_name))],
							data: Some(Data::SetExpression(vec![Assignment {
								place: col_idiom.clone(),
								operator: AssignOperator::Assign,
								value: def,
							}])),
							cond: Some(Cond(Expr::Binary {
								left: Box::new(Expr::Idiom(col_idiom)),
								op: BinaryOperator::Equal,
								right: Box::new(Expr::Literal(Literal::None)),
							})),
							output: Some(Output::None),
							..Default::default()
						}));
						let mut narrow = alter_column(tbl_name, &column.name);
						if let Some(k) = target_kind {
							narrow.migrate = Some(MigrateClause {
								name: next_sql_migration_name("add", &column.name),
								using: Expr::Param(Param::from(Strand::from("value"))),
								fallback: Some(migration_fallback_for_kind(&k, &staged)),
							});
							narrow.kind = AlterKind::Set(k);
						}
						if let Some(assert_expr) = target_assert {
							narrow.assert = AlterKind::Set(assert_expr);
						}
						exprs.push(atomically(vec![define_expr, update_expr, alter_field(narrow)]));
					} else {
						let col_idiom = Idiom::field(column.name.as_str());
						let define_expr =
							Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def))));
						let update_expr = Expr::Update(Box::new(UpdateStatement {
							what: vec![Expr::Table(TableName::from(tbl_name))],
							data: Some(Data::SetExpression(vec![Assignment {
								place: col_idiom.clone(),
								operator: AssignOperator::Assign,
								value: def,
							}])),
							cond: Some(Cond(Expr::Binary {
								left: Box::new(Expr::Idiom(col_idiom)),
								op: BinaryOperator::Equal,
								right: Box::new(Expr::Literal(Literal::None)),
							})),
							output: Some(Output::None),
							..Default::default()
						}));
						exprs.push(atomically(vec![define_expr, update_expr]));
					}
				} else {
					exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
				}
				exprs.extend(add_col_indexes);
				if let Some(ev) = add_col_deferrable_event {
					exprs.push(ev);
				}
				if let Some(meta) = add_col_meta {
					exprs.push(meta);
				}
				exprs.extend(check::lower_added_column(
					&staged,
					&alter.name,
					schema.as_deref(),
					tbl_name,
					column,
				)?);
				if let Some(mut cols) = staged.positional_columns(schema.as_deref(), tbl_name)
					&& !cols.iter().any(|c| c == &column.name)
				{
					cols.push(column.name.clone());
					exprs.push(metadata::put(
						&metadata::Key::column_order(tbl_name),
						&metadata::Row::ColumnOrder {
							columns: cols,
						},
					));
				}
			}
			AlterTableAction::DropColumn {
				if_exists,
				name,
				..
			} => {
				if staged.record_id_column(schema.as_deref(), tbl_name).as_deref()
					== Some(name.as_str())
				{
					return Err(PlanError::UnsupportedStatement(format!(
						"ALTER TABLE ... DROP COLUMN \"{name}\": cannot drop the record-id \
						 primary key column of \"{tbl_name}\""
					)));
				}
				exprs.extend(lower_column_change(
					&staged,
					Dialect::PostgreSql,
					tbl_name,
					name,
					ColumnChange::Drop,
				)?);
				exprs.extend(check::remove_reading(&staged, schema.as_deref(), tbl_name, name));
				let rem = RemoveFieldStatement {
					name: Expr::Idiom(Idiom::field(name.as_str())),
					table_name: Expr::Table(TableName::from(tbl_name)),
					if_exists: *if_exists,
				};
				exprs.extend(exclude::remove_reading(&staged, schema.as_deref(), tbl_name, name));
				exprs.push(Expr::Remove(Box::new(RemoveStatement::Field(rem))));
				if let Some(mut cols) = staged.positional_columns(schema.as_deref(), tbl_name) {
					let before_len = cols.len();
					cols.retain(|c| c != name);
					if cols.len() != before_len {
						exprs.push(metadata::put(
							&metadata::Key::column_order(tbl_name),
							&metadata::Row::ColumnOrder {
								columns: cols,
							},
						));
					}
				}
			}
			AlterTableAction::AlterColumnType {
				name,
				data_type,
				collation,
				using,
			} => {
				super::vector_ddl::check_column(data_type)?;
				domain_of(data_type, catalog)?;
				let resolved_collation = if let Some(coll) = collation {
					let resolved =
						crate::collation::resolve_pg_collation(&coll.parts).ok_or_else(|| {
							PlanError::UnsupportedStatement(format!("COLLATE {coll}"))
						})?;
					Some(resolved)
				} else {
					None
				};
				exprs.extend(lower_column_change(
					&staged,
					Dialect::PostgreSql,
					tbl_name,
					name,
					ColumnChange::Retype(family_of(&map_pgsql_type(data_type))),
				)?);
				// ALTER FIELD changes the type alone, so the column keeps its DEFAULT, its
				// assertion and its permissions. A column that took NULL keeps taking it.
				let existing_shape = engine_column_shape(&staged, tbl_name, name);
				let existing_kind = existing_shape.as_ref().and_then(|shape| shape.kind.clone());
				let existing_not_null_assert = existing_shape
					.as_ref()
					.is_some_and(|shape| shape.assert == ColumnAssert::NotNull);
				let not_null =
					existing_kind.as_ref().is_some_and(|kind| !column_admits_none(kind, catalog));
				let new_base_kind = map_pgsql_type_in(data_type, catalog);
				let stored_name = stored_field_name(
					name,
					staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
				);
				let link_target = staged.link_table(schema.as_deref(), tbl_name, name);
				let new_kind = if let Some(ref target) = link_target {
					link_kind(target, !not_null)
				} else if stored_name == "id" {
					key_column_kind("id", new_base_kind.clone())
				} else {
					column_kind(data_type, not_null, catalog)
				};
				let mut field = alter_column(tbl_name, stored_name);
				field.kind = AlterKind::Set(new_kind);
				field.sql_type = AlterKind::Set(pgsql_column_declared_type(data_type, catalog)?);
				if existing_not_null_assert {
					field.assert = AlterKind::Set(not_null_assertion());
				}

				let needs_rewrite = link_target.is_none()
					&& stored_name != "id"
					&& (using.is_some()
						|| existing_kind
							.as_ref()
							.is_some_and(|old| strip_null_members(old) != new_base_kind));
				if needs_rewrite {
					let value_expr = if let Some(using_expr) = using {
						let lowered = crate::lower::write::lower_pgsql_check_condition(
							using_expr,
							&alter.name,
							schema.clone(),
							tbl_name,
							&staged,
						)?;
						if matches!(new_base_kind, Kind::Any) {
							lowered
						} else {
							null_preserving_cast(new_base_kind.clone(), lowered, true)
						}
					} else {
						let col_expr = Expr::Idiom(Idiom::field(stored_name));
						if matches!(new_base_kind, Kind::Any) {
							col_expr
						} else {
							null_preserving_cast(new_base_kind.clone(), col_expr, true)
						}
					};
					// Widen first so the rewrite UPDATE can store the converted value without
					// violating the previous field kind, then narrow with a pure MIGRATE clause so
					// SCHEMAFULL v4 tables accept the type change over existing rows.
					let mut widen = alter_column(tbl_name, stored_name);
					widen.kind = AlterKind::Set(Kind::Any);
					widen.sql_type = AlterKind::Drop;
					if existing_not_null_assert {
						widen.assert = AlterKind::Drop;
					}
					let rewrite = Expr::Update(Box::new(UpdateStatement {
						what: vec![Expr::Table(TableName::from(tbl_name))],
						data: Some(Data::SetExpression(vec![Assignment {
							place: Idiom::field(stored_name),
							operator: AssignOperator::Assign,
							value: value_expr,
						}])),
						output: Some(Output::None),
						..Default::default()
					}));
					let migrate_using = if matches!(new_base_kind, Kind::Any) {
						Expr::Param(Param::from(Strand::from("value")))
					} else {
						null_preserving_cast(
							new_base_kind,
							Expr::Param(Param::from(Strand::from("value"))),
							false,
						)
					};
					let fallback_kind = match &field.kind {
						AlterKind::Set(k) => k.clone(),
						AlterKind::None | AlterKind::Drop => Kind::Any,
					};
					let indexed =
						listed_table(&staged, schema.as_deref(), tbl_name).is_some_and(|listed| {
							listed.indexes.iter().any(|idx| {
								idx.columns.iter().any(|c| c == name || c == stored_name)
							})
						}) || staged.foreign_keys(None, tbl_name).is_some_and(|keys| {
							keys.iter().any(|fk| {
								!fk.target_columns.is_empty()
									&& fk.columns.iter().any(|c| c == name || c == stored_name)
							})
						});
					if !indexed {
						field.migrate = Some(MigrateClause {
							name: next_sql_migration_name("type", name),
							using: migrate_using,
							fallback: Some(migration_fallback_for_kind(&fallback_kind, &staged)),
						});
					}
					let mut steps = vec![alter_field(widen), rewrite];
					if not_null {
						steps.push(null_rows_guard(
							tbl_name,
							stored_name,
							&format!(
								"column \"{name}\" of relation \"{tbl_name}\" contains null values"
							),
						));
					}
					steps.push(alter_field(field));
					exprs.push(atomically(steps));
				} else {
					exprs.push(alter_field(field));
				}
				if let Some((coll_name, _)) = resolved_collation {
					if coll_name.eq_ignore_ascii_case("default") {
						exprs.push(metadata::remove(&metadata::Key::collation(tbl_name, name)));
					} else {
						exprs.push(metadata::put(
							&metadata::Key::collation(tbl_name, name),
							&metadata::Row::ColumnCollation {
								collation: coll_name,
							},
						));
					}
				}
			}
			AlterTableAction::SetDefault {
				column,
				default,
			} => {
				let stored_col = stored_field_name(
					column,
					staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
				);
				let mut field = alter_column(tbl_name, stored_col);
				refuse_bounded_sequence_default(default, &staged)?;
				let mut lowered = lower_pgsql_default_expr(default)?;
				if staged.column_type(schema.as_deref(), tbl_name, column) == crate::SqlType::Json
					&& let Expr::Literal(Literal::String(ref text)) = lowered
				{
					let is_jsonb = staged
						.column_sql_type(schema.as_deref(), tbl_name, column)
						.is_none_or(|st| st.base().eq_ignore_ascii_case("jsonb"));
					lowered = default_text::read_json_default(text.as_str(), is_jsonb)?;
				}
				let default = match staged.link_table(schema.as_deref(), tbl_name, column) {
					// A default for a link column names the row it links to.
					Some(target) => link_assignment(
						&target,
						lowered,
						staged.link_admits_none(schema.as_deref(), tbl_name, column),
					),
					None => lowered,
				};
				restate_set_default(&staged, tbl_name, column, Some(&default), &mut field);
				field.default = AlterDefault::Set(default);
				exprs.push(alter_field(field));
			}
			AlterTableAction::DropDefault {
				column,
			} => {
				let stored_col = stored_field_name(
					column,
					staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
				);
				let mut field = alter_column(tbl_name, stored_col);
				restate_set_default(&staged, tbl_name, column, None, &mut field);
				field.default = AlterDefault::Drop;
				exprs.push(alter_field(field));
			}
			AlterTableAction::SetNotNull {
				column,
			} => {
				let stored_col = stored_field_name(
					column,
					staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
				);
				let mut field = alter_column(tbl_name, stored_col);
				let mut null_guard = None;
				match staged.link_table(schema.as_deref(), tbl_name, column) {
					Some(target) => {
						let fk_timing = staged
							.foreign_keys(None, tbl_name)
							.and_then(|keys| keys.into_iter().find(|k| k.column == *column))
							.map(|k| ConstraintTiming {
								deferrable: k.deferrable,
								initially_deferred: k.initially_deferred,
							})
							.unwrap_or_default();
						field.kind = AlterKind::Set(link_kind(&target, false));
						field.assert = AlterKind::Set(existence_assertion_with_timing(
							tbl_name,
							column,
							&key_name(&staged, tbl_name, column),
							&target,
							false,
							fk_timing,
						));
					}
					None => {
						field.assert = AlterKind::Set(not_null_assertion());
						// The assertion checks the writes after it, not the rows already written,
						// so a column that holds `NULL` is refused first, as PostgreSQL
						// refuses it.
						null_guard = Some(null_rows_guard(
							tbl_name,
							stored_col,
							&format!(
								"column \"{column}\" of relation \"{tbl_name}\" contains null values"
							),
						));
					}
				}
				let alter = alter_field(field);
				exprs.push(match null_guard {
					Some(guard) => atomically(vec![guard, alter]),
					None => alter,
				});
			}
			AlterTableAction::DropNotNull {
				column,
			} => {
				let stored_col = stored_field_name(
					column,
					staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
				);
				let mut field = alter_column(tbl_name, stored_col);
				match staged.link_table(schema.as_deref(), tbl_name, column) {
					Some(target) => {
						let fk_timing = staged
							.foreign_keys(None, tbl_name)
							.and_then(|keys| keys.into_iter().find(|k| k.column == *column))
							.map(|k| ConstraintTiming {
								deferrable: k.deferrable,
								initially_deferred: k.initially_deferred,
							})
							.unwrap_or_default();
						field.kind = AlterKind::Set(link_kind(&target, true));
						field.assert = AlterKind::Set(existence_assertion_with_timing(
							tbl_name,
							column,
							&key_name(&staged, tbl_name, column),
							&target,
							true,
							fk_timing,
						));
					}
					None => {
						field.assert = AlterKind::Drop;
						// A scalar column made `NOT NULL` by its type takes `NULL` and `NONE`
						// again. A domain column keeps its kind: the domain says whether it takes
						// NULL, as a column's own constraint cannot override.
						if stored_col != "id"
							&& let Some(shape) = engine_column_shape(&staged, tbl_name, column)
							&& let Some(kind) = shape.kind
							&& !names_domain(&kind, catalog)
							&& !kind_admits_none(&kind)
						{
							field.kind =
								AlterKind::Set(Kind::either(vec![Kind::None, Kind::Null, kind]));
						}
					}
				}
				exprs.push(alter_field(field));
			}
			AlterTableAction::AddConstraint(PgTableConstraint::PrimaryKey {
				name,
				columns: cols,
				..
			}) => {
				// The columns of a primary key are `NOT NULL`, as `CREATE TABLE` makes them.
				for column in cols {
					exprs.extend(pgsql_primary_key_column_not_null(&staged, tbl_name, column)?);
				}
				let rid = staged.record_id_column(schema.as_deref(), tbl_name);
				let safe_prefix = tbl_name.replace('.', "_");
				let idx = DefineIndexStatement {
					name: Expr::Idiom(Idiom::field(format!("{safe_prefix}_{}_pk", cols.join("_")))),
					what: Expr::Table(TableName::from(tbl_name)),
					cols: cols
						.iter()
						.map(|c| {
							let stored = stored_field_name(c.as_str(), rid.as_deref());
							Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))]))
						})
						.collect(),
					index: Index::Uniq {
						nulls_not_distinct: false,
					},
					..Default::default()
				};
				exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				if let Some(pk_name) = name {
					exprs.push(metadata::put(
						&metadata::Key::primary_key(tbl_name),
						&metadata::Row::PrimaryKeyName {
							name: pk_name.clone(),
						},
					));
				}
			}
			AlterTableAction::AddConstraint(PgTableConstraint::Exclude {
				name,
				method,
				elements,
				..
			}) => {
				exprs.extend(exclude::lower_add(
					&staged,
					schema.as_deref(),
					tbl_name,
					name.as_deref(),
					method.as_deref(),
					elements,
				)?);
			}
			AlterTableAction::AddConstraint(PgTableConstraint::Unique {
				name,
				columns: cols,
				..
			}) => {
				let record_id_col = staged.record_id_column(schema.as_deref(), tbl_name);
				let safe_prefix = tbl_name.replace('.', "_");
				let idx_name = name
					.clone()
					.unwrap_or_else(|| format!("{safe_prefix}_{}_uniq", cols.join("_")));
				let idx = DefineIndexStatement {
					name: Expr::Idiom(Idiom::field(idx_name.clone())),
					what: Expr::Table(TableName::from(tbl_name)),
					cols: cols
						.iter()
						.map(|c| {
							Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored_field_name(
								c.as_str(),
								record_id_col.as_deref(),
							)))]))
						})
						.collect(),
					index: Index::Uniq {
						nulls_not_distinct: false,
					},
					..Default::default()
				};
				exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				if name.is_some() {
					exprs.push(metadata::put(
						&metadata::Key::index_meta(tbl_name, &idx_name),
						&metadata::Row::IndexMeta {
							method: "btree".to_owned(),
							options: Vec::new(),
							column_options: Vec::new(),
							opclasses: Vec::new(),
							key_sql: Vec::new(),
							where_sql: None,
							is_unique_constraint: true,
						},
					));
				}
			}
			AlterTableAction::AddConstraint(PgTableConstraint::Check {
				name,
				expr,
			}) => {
				exprs.extend(check::lower_add(
					&staged,
					&alter.name,
					schema.as_deref(),
					tbl_name,
					name.as_deref(),
					expr,
				)?);
			}
			AlterTableAction::DropConstraint {
				if_exists,
				name,
				..
			} => {
				exprs.extend(lower_drop_constraint(
					&staged,
					schema.as_deref(),
					tbl_name,
					name,
					*if_exists,
				)?);
			}
			AlterTableAction::AddConstraint(
				key @ PgTableConstraint::ForeignKey {
					..
				},
			) => {
				exprs.extend(lower_add_foreign_key(&staged, schema.as_deref(), tbl_name, key)?);
			}
			AlterTableAction::AddGeneratedIdentity {
				column,
				generation,
				options,
			} => {
				let start_val = identity_counting(
					options,
					catalog_column_sql_type(&staged, schema.as_deref(), tbl_name, column),
				)?;
				let custom_seq = options.sequence_name.as_deref().map(identity_sequence_name);
				let (sequence, default) = if let Some(seq_name) = custom_seq.as_deref() {
					column_sequence_named(seq_name, false, start_val)
				} else {
					column_sequence_with_start(tbl_name, column, false, start_val)
				};
				let stored_col = stored_field_name(
					column,
					staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
				);
				let mut field = alter_column(tbl_name, stored_col);
				if let DefineDefault::Set(def) = default {
					field.default = AlterDefault::Set(def);
				}
				field.assert = AlterKind::Set(not_null_assertion());
				let mode = match generation {
					IdentityGeneration::Always => metadata::GeneratedColumnMode::IdentityAlways,
					IdentityGeneration::ByDefault => {
						metadata::GeneratedColumnMode::IdentityByDefault
					}
				};
				let guard = null_rows_guard(
					tbl_name,
					stored_col,
					&format!("column \"{column}\" of relation \"{tbl_name}\" contains null values"),
				);
				let meta = metadata::put(
					&metadata::Key::field(tbl_name, column),
					&metadata::Row::ColumnGenerated {
						mode,
						expression: None,
						identity: identity_meta_from_options(
							options,
							catalog_column_sql_type(&staged, schema.as_deref(), tbl_name, column),
						)?,
					},
				);
				exprs.push(atomically(vec![guard, sequence, alter_field(field), meta]));
			}
			AlterTableAction::SetGeneratedIdentity {
				column,
				generation,
				options,
			} => {
				let existing = staged.column_generated(schema.as_deref(), tbl_name, column);
				let is_identity = existing.as_ref().is_some_and(|g| g.mode.is_identity());
				if !is_identity && !staged.defers_schema_checks() {
					return Err(PlanError::Custom(format!(
						"column \"{column}\" of relation \"{tbl_name}\" is not an identity column"
					)));
				}
				let mode = match generation {
					Some(IdentityGeneration::Always) => {
						metadata::GeneratedColumnMode::IdentityAlways
					}
					Some(IdentityGeneration::ByDefault) => {
						metadata::GeneratedColumnMode::IdentityByDefault
					}
					None => existing
						.as_ref()
						.map(|g| g.mode)
						.unwrap_or(metadata::GeneratedColumnMode::IdentityByDefault),
				};
				refuse_unenforced_identity_options(
					options,
					catalog_column_sql_type(&staged, schema.as_deref(), tbl_name, column),
				)?;
				let mut meta = existing.and_then(|g| g.identity).unwrap_or_default();
				if let Some(start) = options.start {
					meta.start = Some(start);
				}
				if let Some(inc) = options.increment {
					meta.increment = Some(inc);
				}
				if let Some(min_opt) = options.min_value {
					meta.min_value = min_opt;
				}
				if let Some(max_opt) = options.max_value {
					meta.max_value = max_opt;
				}
				if let Some(cache) = options.cache {
					meta.cache = Some(cache);
				}
				if let Some(cycle) = options.cycle {
					meta.cycle = Some(cycle);
				}
				if let Some(parts) = &options.sequence_name {
					meta.sequence_name = Some(identity_sequence_name(parts));
				}
				if let Some(restart) = options.restart {
					let seq_name = meta
						.sequence_name
						.clone()
						.unwrap_or_else(|| sequence_name(tbl_name, column));
					let start_val = (
						restart.or(meta.start).or(meta.min_value).unwrap_or(1),
						meta.increment.unwrap_or(1),
					);
					exprs.push(define_sequence_with_start(
						DefineKind::Overwrite,
						Expr::Literal(Literal::String(Strand::from(seq_name.as_str()))),
						start_val,
					));
				} else if let Some(increment) = options.increment {
					// A new step leaves the column's sequence where it is.
					let seq_name = meta
						.sequence_name
						.clone()
						.unwrap_or_else(|| sequence_name(tbl_name, column));
					exprs.push(Expr::Alter(Box::new(AlterStatement::Sequence(
						surrealdb_expr::expr::statements::alter::AlterSequenceStatement {
							name: Expr::Literal(Literal::String(Strand::from(seq_name.as_str()))),
							if_exists: false,
							increment: Some(Expr::Literal(Literal::Integer(increment))),
							timeout: None,
						},
					))));
				}
				let identity = (!meta.is_empty()).then_some(meta);
				exprs.push(metadata::put(
					&metadata::Key::field(tbl_name, column),
					&metadata::Row::ColumnGenerated {
						mode,
						expression: None,
						identity,
					},
				));
			}
			AlterTableAction::DropIdentity {
				column,
				if_exists,
			} => {
				let is_identity = staged
					.column_generated(schema.as_deref(), tbl_name, column)
					.is_some_and(|g| g.mode.is_identity());
				if !is_identity && !*if_exists && !staged.defers_schema_checks() {
					return Err(PlanError::Custom(format!(
						"column \"{column}\" of relation \"{tbl_name}\" is not an identity column"
					)));
				}
				if is_identity || staged.defers_schema_checks() {
					let stored_col = stored_field_name(
						column,
						staged.record_id_column(schema.as_deref(), tbl_name).as_deref(),
					);
					let mut field = alter_column(tbl_name, stored_col);
					field.default = AlterDefault::Drop;
					exprs.push(alter_field(field));
					exprs.push(metadata::remove(&metadata::Key::field(tbl_name, column)));
				}
			}
			AlterTableAction::RenameColumn {
				old_name,
				new_name,
			} => {
				exprs.extend(rename_column::lower_pgsql_rename_column(
					&staged,
					&alter.name,
					schema.as_deref(),
					tbl_name,
					old_name,
					new_name,
				)?);
			}
			AlterTableAction::RenameConstraint {
				old_name,
				new_name,
			} => {
				exprs.extend(lower_rename_constraint(
					&staged,
					&alter.name,
					schema.as_deref(),
					tbl_name,
					old_name,
					new_name,
				)?);
			}
			AlterTableAction::RenameTable {
				new_name,
			} => {
				let (rename_exprs, resolved_new) = rename_table::lower_pgsql_rename_table(
					&staged,
					schema.as_deref(),
					tbl_name,
					new_name,
				)?;
				exprs.extend(rename_exprs);
				tbl_name_str = resolved_new;
			}
			AlterTableAction::EnableRowLevelSecurity
			| AlterTableAction::DisableRowLevelSecurity
			| AlterTableAction::ForceRowLevelSecurity
			| AlterTableAction::NoForceRowLevelSecurity => {
				exprs.extend(security::lower_pgsql_alter_rls(&staged, tbl_name, action)?);
			}
		}
		staged.stage(&exprs[staged_from..]);
	}

	Ok(exprs)
}

/// Lower a PostgreSQL DROP statement into SurrealDB expressions.
///
/// `DROP SCHEMA` and `DROP INDEX` need the tables of the database and are refused here; see
/// [`lower_pgsql_drop_with`].
pub fn lower_pgsql_drop(drop: &PgDropStmt) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_drop_inner(drop, &EmptyCatalog)
}

fn lower_pgsql_drop_inner(
	drop: &PgDropStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let mut exprs = Vec::new();

	for name in &drop.names {
		let (_, obj_name_str) =
			crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
		let obj_name = obj_name_str.as_str();

		match drop.object_type {
			DropObjectType::Table | DropObjectType::View | DropObjectType::MaterializedView => {
				let rem = RemoveTableStatement {
					name: Expr::Table(TableName::from(obj_name)),
					if_exists: drop.if_exists,
					expunge: false,
				};
				exprs.push(Expr::Remove(Box::new(RemoveStatement::Table(rem))));
				if drop.object_type == DropObjectType::MaterializedView {
					exprs.push(materialized::remove_refresh_function(obj_name));
				}
			}
			DropObjectType::Index => {
				return Err(PlanError::UnsupportedStatement(format!(
					"DROP INDEX \"{obj_name}\" needs the tables of the database to find the table of the index"
				)));
			}
			DropObjectType::Type => {
				exprs.push(user_types::drop_type(
					obj_name,
					SqlTypeObject::Type,
					drop.if_exists,
					drop.cascade,
				)?);
			}
			DropObjectType::Domain => {
				exprs.push(user_types::drop_type(
					obj_name,
					SqlTypeObject::Domain,
					drop.if_exists,
					drop.cascade,
				)?);
			}
			DropObjectType::Sequence => {
				exprs.extend(user_sequence::lower_drop_sequence(
					&name.parts,
					drop.if_exists,
					catalog,
				)?);
			}
			DropObjectType::Schema => {
				return Err(PlanError::unsupported(format!(
					"DROP {:?} is not supported for typed lowering",
					drop.object_type
				)));
			}
		}
	}

	Ok(exprs)
}

/// The names of `tables` in the order they can be removed: a view before the tables it reads, and
/// otherwise by name.
///
/// A topological sort that always takes the first name among the tables no remaining table reads,
/// in time proportional to the tables and the sources the views read, times a logarithm. A source
/// that is not among `tables` is ignored.
fn removal_order(mut tables: Vec<TableSchema>) -> Vec<String> {
	tables.sort_by(|a, b| a.name.cmp(&b.name));
	tables.dedup_by(|a, b| a.name == b.name);
	let position: HashMap<&str, usize> =
		tables.iter().enumerate().map(|(at, table)| (table.name.as_str(), at)).collect();
	// `reads[at]` is what table `at` reads, and `readers[at]` how many tables left still read it.
	let reads: Vec<Vec<usize>> = tables
		.iter()
		.map(|table| {
			let mut sources: Vec<usize> = table
				.view_over
				.iter()
				.filter_map(|name| position.get(name.as_str()).copied())
				.collect();
			sources.sort_unstable();
			sources.dedup();
			sources
		})
		.collect();
	let mut readers = vec![0usize; tables.len()];
	for source in reads.iter().flatten() {
		readers[*source] += 1;
	}
	let mut ready: BTreeSet<usize> = (0..tables.len()).filter(|at| readers[*at] == 0).collect();
	let mut removed = vec![false; tables.len()];
	let mut order: Vec<String> = Vec::with_capacity(tables.len());
	while let Some(at) = ready.pop_first() {
		removed[at] = true;
		order.push(tables[at].name.clone());
		for source in &reads[at] {
			readers[*source] -= 1;
			if readers[*source] == 0 {
				ready.insert(*source);
			}
		}
	}
	// A view cycle, which the engine does not allow, leaves tables that something still reads: they
	// go last, in name order.
	order.extend(
		tables.iter().zip(&removed).filter(|(_, done)| !**done).map(|(t, _)| t.name.clone()),
	);
	order
}

/// The schemas whose contents the front end synthesises, which cannot be dropped.
const SYSTEM_SCHEMAS: [&str; 3] = ["pg_catalog", "information_schema", "pg_toast"];

/// Internal `__sql_metadata` schema tombstone written when `DROP SCHEMA public` removes the
/// default `public` schema, allowing a subsequent `CREATE SCHEMA public` to restore it.
pub(crate) const PUBLIC_DROPPED_MARKER: &str = "__public_dropped";

/// Lower `CREATE SCHEMA [IF NOT EXISTS] <name>` into a `__sql_metadata` schema row.
///
/// System schemas (`pg_catalog`, `information_schema`, `pg_toast`) are refused. `public` exists
/// by default unless dropped by `DROP SCHEMA public`, in which case `CREATE SCHEMA public` clears
/// the tombstone and recreates it. User schemas are checked against [`BinderCatalog::schemas`]
/// (deferring to the real catalog when `defers_schema_checks()` is set).
pub(crate) fn lower_pgsql_create_schema(
	create: &surrealdb_pgsql::ast::stmt::CreateSchemaStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let name = create.name.as_str();
	if SYSTEM_SCHEMAS.contains(&name) || name == PUBLIC_DROPPED_MARKER {
		return Err(PlanError::unsupported(format!(
			"CREATE SCHEMA {name}: unacceptable schema name, prefix \"pg_\" or system schema is reserved"
		)));
	}
	let existing = catalog.schemas();
	let deferred = catalog.defers_schema_checks();
	if name == "public" {
		if deferred {
			return Ok(Vec::new());
		}
		if existing.iter().any(|s| s == PUBLIC_DROPPED_MARKER) {
			return Ok(vec![metadata::remove(&metadata::Key::schema(PUBLIC_DROPPED_MARKER))]);
		}
		return if create.if_not_exists {
			Ok(Vec::new())
		} else {
			Err(PlanError::DuplicateSchema(name.to_owned()))
		};
	}
	if !deferred && existing.iter().any(|s| s == name) {
		return if create.if_not_exists {
			Ok(Vec::new())
		} else {
			Err(PlanError::DuplicateSchema(name.to_owned()))
		};
	}
	Ok(vec![metadata::put(&metadata::Key::schema(name), &metadata::Row::Schema)])
}

/// Generates a unique migration name for SQL DDL field backfills / type changes so repeated
/// `ALTER TABLE` operations on the same column never collide in `tb_migration_runs`.
pub(crate) fn next_sql_migration_name(prefix: &str, column: &str) -> String {
	use std::sync::atomic::{AtomicU64, Ordering};
	static COUNTER: AtomicU64 = AtomicU64::new(1);
	let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
	format!("__sql_{prefix}_{column}_{seq}")
}

/// Returns a constant fallback expression valid for `kind`, required by SurrealDB's
/// `MIGRATE EXISTING ROWS` when narrowing a field whose transform is not statically proven total.
fn migration_fallback_for_kind(kind: &Kind, catalog: &dyn BinderCatalog) -> Expr {
	match kind {
		Kind::Either(members) => {
			if members.iter().any(|m| matches!(m, Kind::None)) {
				Expr::Literal(Literal::None)
			} else if members.iter().any(|m| matches!(m, Kind::Null)) {
				Expr::Literal(Literal::Null)
			} else if let Some(first) = members.first() {
				migration_fallback_for_kind(first, catalog)
			} else {
				Expr::Literal(Literal::None)
			}
		}
		Kind::Bool => Expr::Literal(Literal::Bool(false)),
		Kind::Int => Expr::Literal(Literal::Integer(0)),
		Kind::I8 => Expr::Literal(Literal::I8(0)),
		Kind::I16 => Expr::Literal(Literal::I16(0)),
		Kind::I32 => Expr::Literal(Literal::I32(0)),
		Kind::U8 => Expr::Literal(Literal::U8(0)),
		Kind::U16 => Expr::Literal(Literal::U16(0)),
		Kind::U32 => Expr::Literal(Literal::U32(0)),
		Kind::U64 => Expr::Literal(Literal::U64(0)),
		Kind::Float => Expr::Literal(Literal::Float(0.0)),
		Kind::F16 | Kind::F32 => Expr::Literal(Literal::F32(0.0)),
		Kind::Decimal => Expr::Literal(Literal::Decimal(Decimal::ZERO)),
		Kind::String => Expr::Literal(Literal::String(Strand::from(""))),
		Kind::Bytes => Expr::Literal(Literal::Bytes(Vec::new().into())),
		Kind::Uuid => Expr::Literal(Literal::Uuid(Uuid::nil())),
		Kind::Array(_, None) => Expr::Literal(Literal::Array(Vec::new())),
		Kind::Object => Expr::Literal(Literal::Object(Vec::new())),
		Kind::Any | Kind::None => Expr::Literal(Literal::None),
		Kind::Null => Expr::Literal(Literal::Null),
		Kind::Record(tables) => {
			if let Some(tb) = tables.first() {
				Expr::Literal(Literal::RecordId(RecordIdLit {
					table: tb.clone(),
					key: RecordIdKeyLit::Number(0),
				}))
			} else {
				Expr::Literal(Literal::None)
			}
		}
		Kind::Enum(labels) => labels.first().map_or(Expr::Literal(Literal::None), |l| {
			Expr::Literal(Literal::String(Strand::from(l.as_str())))
		}),
		Kind::Named(type_name) => {
			let lookup = crate::type_name::pg_type_name(type_name);
			if let Some(enum_ty) =
				catalog.enum_type(&lookup).or_else(|| catalog.enum_type(type_name))
				&& let Some(first) = enum_ty.labels.first()
			{
				Expr::Literal(Literal::String(Strand::from(first.label.as_str())))
			} else if let Some(domain) =
				catalog.domain_type(&lookup).or_else(|| catalog.domain_type(type_name))
			{
				migration_fallback_for_kind(&domain.base, catalog)
			} else {
				Expr::Literal(Literal::None)
			}
		}
		Kind::Literal(lit) => match lit {
			surrealdb_expr::expr::kind::KindLiteral::String(s) => {
				Expr::Literal(Literal::String(s.clone()))
			}
			surrealdb_expr::expr::kind::KindLiteral::Integer(n) => {
				Expr::Literal(Literal::Integer(*n))
			}
			surrealdb_expr::expr::kind::KindLiteral::Float(f) => Expr::Literal(Literal::Float(*f)),
			surrealdb_expr::expr::kind::KindLiteral::Decimal(d) => {
				Expr::Literal(Literal::Decimal(*d))
			}
			surrealdb_expr::expr::kind::KindLiteral::Duration(d) => {
				Expr::Literal(Literal::Duration(*d))
			}
			surrealdb_expr::expr::kind::KindLiteral::Bool(b) => Expr::Literal(Literal::Bool(*b)),
			surrealdb_expr::expr::kind::KindLiteral::Array(_) => {
				Expr::Literal(Literal::Array(Vec::new()))
			}
			surrealdb_expr::expr::kind::KindLiteral::Object(_) => {
				Expr::Literal(Literal::Object(Vec::new()))
			}
		},
		Kind::BigDecimal
		| Kind::Datetime
		| Kind::Date
		| Kind::Time
		| Kind::Timestamp
		| Kind::Interval
		| Kind::Duration
		| Kind::Function(_, _)
		| Kind::Geometry(_)
		| Kind::Number
		| Kind::Range
		| Kind::Regex
		| Kind::Set(_, _)
		| Kind::Array(_, Some(_))
		| Kind::File(_)
		| Kind::Table(_) => Expr::Literal(Literal::None),
	}
}

/// Remove `Kind::None` / `Kind::Null` wrappers from `kind` to inspect its underlying value type.
fn strip_null_members(kind: &Kind) -> Kind {
	if let Kind::Either(members) = kind {
		let non_null: Vec<Kind> =
			members.iter().filter(|m| !matches!(m, Kind::None | Kind::Null)).cloned().collect();
		if non_null.len() == 1 {
			return non_null.into_iter().next().unwrap_or(Kind::Any);
		}
		if !non_null.is_empty() {
			return Kind::either(non_null);
		}
	}
	kind.clone()
}

/// Cast `expr` to `kind`, preserving `NULL` and `NONE` untouched.
///
/// When `allow_internal_fns` is true (direct AST execution such as the rewrite `UPDATE`), casts to
/// `Kind::String` call `sql::text(expr, '')` so typed integer/decimal values render as PostgreSQL
/// text (`"20"`) without SurrealQL suffixes (`"20i32"`). When false (expressions persisted and
/// re-parsed by SurrealQL such as `MIGRATE EXISTING ROWS`), `type::string(expr)` keeps the
/// transform valid SurrealQL (and is an identity on rows already rewritten to strings).
fn null_preserving_cast(kind: Kind, expr: Expr, allow_internal_fns: bool) -> Expr {
	let is_null = Expr::Binary {
		left: Box::new(expr.clone()),
		op: BinaryOperator::Equal,
		right: Box::new(Expr::Literal(Literal::Null)),
	};
	let is_none = Expr::Binary {
		left: Box::new(expr.clone()),
		op: BinaryOperator::Equal,
		right: Box::new(Expr::Literal(Literal::None)),
	};
	let converted = if matches!(kind, Kind::String) {
		if allow_internal_fns {
			Expr::FunctionCall(Box::new(FunctionCall {
				receiver: Function::Normal("sql::text".to_owned()),
				arguments: vec![expr.clone(), Expr::Literal(Literal::String(Strand::from("")))],
			}))
		} else {
			Expr::FunctionCall(Box::new(FunctionCall {
				receiver: Function::Normal("type::string".to_owned()),
				arguments: vec![expr.clone()],
			}))
		}
	} else {
		crate::lower::write::cast_to_kind(kind, expr.clone())
	};
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			Expr::Binary {
				left: Box::new(is_null),
				op: BinaryOperator::Or,
				right: Box::new(is_none),
			},
			expr,
		)],
		close: Some(converted),
	}))
}

/// Whether `table` belongs to the PostgreSQL schema `schema`.
fn table_in_schema(table: &TableSchema, schema: &str) -> bool {
	if schema == "public" {
		table.schema.as_deref().is_none_or(|s| s == "public") && !table.name.contains('.')
	} else {
		table.schema.as_deref() == Some(schema)
			|| table.name.strip_prefix(schema).is_some_and(|rest| rest.starts_with('.'))
	}
}

/// Lower a PostgreSQL DROP statement against `catalog`, which lists the tables of the database.
///
/// `DROP INDEX` removes each index from the table the catalog lists it under (see `drop_index`).
///
/// A SurrealDB database is one PostgreSQL schema, `public`: `pg_namespace` and
/// `information_schema` list every user table under it, and `public.t` is the table `t`.
/// `DROP SCHEMA public CASCADE` therefore removes every table of the database, each as `REMOVE
/// TABLE` does, then the sequences their serial and auto-increment columns draw from, and then
/// the enum, domain and composite types of the database (a type before the types it names), so it
/// needs the role that removing them one by one needs, and the whole statement succeeds or fails
/// together. Without `CASCADE` it is refused (`0A000`) while the database holds a table or a
/// type, as PostgreSQL refuses a schema that holds objects.
///
/// A name that is not `public` is no schema: it is `42P01`, or nothing to do under `IF EXISTS`.
/// The synthesised schemas (`pg_catalog`, `information_schema`, `pg_toast`) are refused (`0A000`).
/// A catalog that lists no table (a session that may not view them, or an empty database) removes
/// nothing, and a catalog that defers its checks to the
/// schema ([`BinderCatalog::defers_schema_checks`]) is lowered again once the tables are known.
///
/// `DROP TYPE` and `DROP DOMAIN` with `CASCADE` also remove the columns of the database that hold
/// the type, the indexes over them and the domains over the type (see `drop_type_cascade`).
///
/// Every other object type lowers as [`lower_pgsql_drop`] does.
#[inline(never)]
pub fn lower_pgsql_drop_with(
	drop: &PgDropStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if drop.object_type == DropObjectType::Index {
		return super::drop_index::lower(drop, catalog);
	}
	if !matches!(drop.object_type, DropObjectType::Schema) {
		check_drop_kinds(drop, catalog)?;
		if let Some(object) = drop_type_cascade::cascading_object(drop) {
			return drop_type_cascade::lower(drop, object, catalog);
		}
		let mut exprs = materialized::drop_dependents(drop, catalog)?;
		exprs.extend(drop_referencing_keys(drop, catalog)?);
		exprs.extend(drop_sequence_defaults(drop, catalog)?);
		exprs.extend(lower_pgsql_drop_inner(drop, catalog)?);
		return Ok(exprs);
	}
	let listed_all = catalog.constraint_tables();
	let registered_schemas = catalog.schemas();
	let deferred = catalog.defers_schema_checks();
	let mut exprs = Vec::new();
	for name in &drop.names {
		let [schema] = name.parts.as_slice() else {
			return Err(PlanError::unsupported(format!(
				"DROP SCHEMA of the qualified name {}",
				name.parts.join(".")
			)));
		};
		if SYSTEM_SCHEMAS.contains(&schema.as_str()) {
			return Err(PlanError::unsupported(format!(
				"DROP SCHEMA {schema}: the schema is required by the database system"
			)));
		}
		let is_public = schema == "public";
		let public_dropped = registered_schemas.iter().any(|s| s == PUBLIC_DROPPED_MARKER);
		let mut listed: Vec<TableSchema> =
			listed_all.iter().filter(|t| table_in_schema(t, schema)).cloned().collect();
		let schema_exists = if is_public {
			!public_dropped || !listed.is_empty()
		} else {
			registered_schemas.iter().any(|s| s == schema) || !listed.is_empty()
		};
		if !schema_exists {
			if drop.if_exists || deferred {
				continue;
			}
			return Err(PlanError::UndefinedTable(schema.clone()));
		}
		// Under CASCADE, views in other schemas that read any table being dropped also depend on
		// the schema and must be removed first, transitively.
		if drop.cascade && !listed.is_empty() {
			let mut drop_set: BTreeSet<String> = listed.iter().map(|t| t.name.clone()).collect();
			loop {
				let mut added = false;
				for table in &listed_all {
					if !drop_set.contains(&table.name)
						&& table.view_over.iter().any(|src| drop_set.contains(src))
					{
						drop_set.insert(table.name.clone());
						listed.push(table.clone());
						added = true;
					}
				}
				if !added {
					break;
				}
			}
		}
		let sequences: BTreeSet<String> = listed
			.iter()
			.flat_map(|table| &table.columns)
			.filter_map(|column| column.sequence.clone())
			.collect();
		let materialized: Vec<String> = listed
			.iter()
			.filter(|table| table.materialized)
			.map(|table| table.name.clone())
			.collect();
		let tables = removal_order(listed);
		let types = if is_public {
			UserTypes::of_catalog(catalog)
		} else {
			UserTypes::default()
		};
		let holds_types =
			!(types.enums.is_empty() && types.domains.is_empty() && types.composites.is_empty());
		if !drop.cascade && !deferred && (!tables.is_empty() || holds_types) {
			let held = if tables.is_empty() {
				"types"
			} else {
				"tables"
			};
			return Err(PlanError::unsupported(format!(
				"DROP SCHEMA {schema}: the database holds {held} that depend on it; use CASCADE"
			)));
		}
		if drop.cascade {
			let external_keys = keys_referring_to(catalog, &tables);
			exprs.extend(external_keys.iter().flat_map(|key| drop_key(&key.holder, &key.key)));
			exprs.extend(release_targets(catalog, &tables));
			exprs.extend(tables.iter().map(|table| {
				Expr::Remove(Box::new(RemoveStatement::Table(RemoveTableStatement {
					name: Expr::Table(TableName::from(table.as_str())),
					if_exists: true,
					expunge: false,
				})))
			}));
			exprs.extend(
				materialized.iter().map(|table| materialized::remove_refresh_function(table)),
			);
			// A sequence outlives the table that draws from it, so the schema's removal takes the
			// sequences of the serial and auto-increment columns along.
			exprs.extend(sequences.iter().map(|sequence| {
				Expr::Remove(Box::new(RemoveStatement::Sequence(RemoveSequenceStatement {
					name: Expr::Idiom(Idiom::field(sequence.as_str())),
					if_exists: true,
				})))
			}));
			// The types of the schema go with it, after the tables whose columns use them.
			if is_public {
				exprs.extend(user_types::drop_all_types(&types));
			}
		}
		if is_public {
			if !deferred {
				exprs.push(metadata::put(
					&metadata::Key::schema(PUBLIC_DROPPED_MARKER),
					&metadata::Row::Schema,
				));
			}
		} else {
			exprs.push(metadata::remove(&metadata::Key::schema(schema)));
		}
	}
	Ok(exprs)
}

/// Lower a PostgreSQL DDL statement against a catalog that describes no table.
///
/// Returns the definitions it runs, one expression each, in the order they run.
#[cfg(test)]
pub(crate) fn lower_pgsql_ddl_definitions(stmt: &PgStatement) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_ddl_definitions_with(stmt, &EmptyCatalog)
}

/// Lower a PostgreSQL DDL statement against `catalog`, which `ALTER TABLE` reads for the
/// constraints of the table (see [`lower_pgsql_alter_table_with`]) and which says how many
/// dimensions a vector column has.
///
/// Returns the definitions it runs, one expression each, in the order they run.
pub(crate) fn lower_pgsql_ddl_definitions_with(
	stmt: &PgStatement,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_ddl_definitions_over(stmt, catalog, &|table, column| {
		catalog.vector_dimension(None, table, column)
	})
}

/// Refuses the lowering of a table statement when the sequence it defines for a serial or identity
/// column is a sequence that `CREATE SEQUENCE` made. The column's sequence is named
/// `<table>.<column>`, which a sequence in a schema other than `public` (`<schema>.<name>`) can
/// also be named; the column would otherwise number its rows from that sequence's count.
fn refuse_column_sequence_over_a_sequence(
	exprs: Vec<Expr>,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let user_sequences = catalog.user_sequences();
	if user_sequences.is_empty() {
		return Ok(exprs);
	}
	for expr in &exprs {
		if let Expr::Define(define) = expr
			&& let DefineStatement::Sequence(seq) = define.as_ref()
			&& let Expr::Literal(Literal::String(name)) = &seq.name
			&& user_sequences.iter().any(|s| s.name == name.as_str())
		{
			return Err(PlanError::DuplicateTable(name.as_str().to_owned()));
		}
	}
	Ok(exprs)
}

/// Lower a PostgreSQL DDL statement as [`lower_pgsql_ddl_definitions_with`] does, where
/// `dimensions` says how many dimensions a vector column has.
///
/// Each statement kind is lowered by a function that is never inlined here, so a statement
/// compiles only the lowering of its own kind.
fn lower_pgsql_ddl_definitions_over(
	stmt: &PgStatement,
	catalog: &dyn BinderCatalog,
	dimensions: VectorDimensions<'_>,
) -> Result<Vec<Expr>, PlanError> {
	match stmt {
		PgStatement::CreateTable(s) => refuse_column_sequence_over_a_sequence(
			lower_pgsql_create_table_with(s, catalog)?,
			catalog,
		),
		PgStatement::CreateTableAs(s) => lower_pgsql_create_table_as_ddl(s, catalog),
		PgStatement::CreateType(s) => user_types::lower_create_enum(s),
		PgStatement::AlterType(s) => user_types::lower_alter_enum(s, catalog),
		PgStatement::CreateIndex(s) => lower_pgsql_create_index_with(s, catalog, dimensions),
		PgStatement::AlterIndex(s) => lower_pgsql_alter_index(s, catalog),
		PgStatement::CreateExtension(s) => super::vector_ddl::lower_create_extension(s),
		PgStatement::CreateDatabase(s) => lower_pgsql_create_database(s),
		PgStatement::DropDatabase(s) => lower_pgsql_drop_database(s),
		PgStatement::CreateView(s) => lower_pgsql_create_view_with(s, catalog),
		PgStatement::RefreshMaterializedView(s) => lower_pgsql_refresh_with(s, catalog),
		PgStatement::AlterTable(s) => refuse_column_sequence_over_a_sequence(
			lower_pgsql_alter_table_with(s, catalog)?,
			catalog,
		),
		PgStatement::Drop(s) => lower_pgsql_drop_with(s, catalog),
		PgStatement::CommentOn(s) => comment_on::lower(s, catalog),
		PgStatement::CreateDomain(s) => user_types::lower_create_domain(s, catalog),
		PgStatement::CreateSequence(s) => user_sequence::lower_create_sequence(s, catalog),
		PgStatement::AlterSequence(s) => user_sequence::lower_alter_sequence(s, catalog),
		PgStatement::AlterDomain(s) => user_types::lower_alter_domain(s, catalog),
		PgStatement::CreateCompositeType(s) => user_types::lower_create_composite(s, catalog),
		PgStatement::CreateSchema(s) => lower_pgsql_create_schema(s, catalog),
		PgStatement::Grant(s) => security::lower_pgsql_grant(s, catalog),
		PgStatement::Revoke(s) => security::lower_pgsql_revoke(s, catalog),
		PgStatement::CreatePolicy(s) => security::lower_pgsql_create_policy(s, catalog),
		PgStatement::AlterPolicy(s) => security::lower_pgsql_alter_policy(s, catalog),
		PgStatement::DropPolicy(s) => security::lower_pgsql_drop_policy(s, catalog),
		PgStatement::CreateRole(s) => security::lower_pgsql_create_role(s, catalog),
		PgStatement::AlterRole(s) => security::lower_pgsql_alter_role(s, catalog),
		PgStatement::DropRole(s) => security::lower_pgsql_drop_role(s, catalog),
		PgStatement::Do(s) => lower_pgsql_do_block(s, catalog, dimensions),
		PgStatement::Unsupported(s) => Err(unsupported_feature(s.feature)),
		PgStatement::Copy(_)
		| PgStatement::Select(_)
		| PgStatement::Insert(_)
		| PgStatement::Update(_)
		| PgStatement::Delete(_)
		| PgStatement::Truncate(_)
		| PgStatement::Transaction(_)
		| PgStatement::Set(_)
		| PgStatement::Show(_)
		| PgStatement::Reset(_)
		| PgStatement::Discard(_)
		| PgStatement::Explain(_)
		| PgStatement::Prepare(_)
		| PgStatement::Execute(_)
		| PgStatement::Deallocate(_)
		| PgStatement::CreatePropertyGraph(_)
		| PgStatement::DropPropertyGraph(_)
		| PgStatement::Empty => Err(PlanError::unsupported(format!(
			"PostgreSQL statement not recognized as DDL: {stmt:?}"
		))),
	}
}

/// Lower a PostgreSQL `DO` block when it is strictly the standard idempotent DDL wrapper:
/// `BEGIN <ddl_stmt>; EXCEPTION WHEN duplicate_object THEN NULL; END [;]`.
/// Any other PL/pgSQL body is refused with SQLSTATE `0A000`.
fn lower_pgsql_do_block(
	do_stmt: &surrealdb_pgsql::ast::stmt::DoStmt,
	catalog: &dyn BinderCatalog,
	dimensions: VectorDimensions<'_>,
) -> Result<Vec<Expr>, PlanError> {
	if let Some(lang) = &do_stmt.language
		&& !lang.eq_ignore_ascii_case("plpgsql")
	{
		return Err(PlanError::UnsupportedStatement(format!(
			"DO block with language \"{lang}\" is not supported"
		)));
	}
	let Some(inner_sql) = extract_duplicate_object_guarded_sql(&do_stmt.body) else {
		return Err(PlanError::UnsupportedStatement(
			"DO block with arbitrary PL/pgSQL is not supported".into(),
		));
	};
	let stmts = surrealdb_pgsql::parse_statements(inner_sql).map_err(|e| {
		PlanError::UnsupportedStatement(format!("DO block body could not be parsed as SQL: {e}"))
	})?;
	let non_empty: Vec<PgStatement> =
		stmts.into_iter().filter(|s| !matches!(s, PgStatement::Empty)).collect();
	if non_empty.is_empty() {
		return Ok(Vec::new());
	}
	let mut staged = StagedCatalog::new(catalog);
	let mut out = Vec::new();
	for inner in non_empty {
		if let PgStatement::CreateType(ref ct) = inner {
			let (_, type_name) =
				crate::namespace::resolve_pgsql_table_name(&ct.name.parts, Some(&staged))?;
			if staged.enum_type(&type_name).is_some() {
				continue;
			}
			let exprs = user_types::lower_create_enum(ct)?;
			staged.stage(&exprs);
			out.extend(exprs);
		} else if let PgStatement::AlterTable(ref alter) = inner
			&& alter.actions.iter().all(|a| matches!(a, AlterTableAction::AddConstraint(_)))
		{
			let (schema, tbl_name) =
				crate::namespace::resolve_pgsql_table_name(&alter.name.parts, Some(&staged))?;
			let mut remaining = Vec::new();
			for action in &alter.actions {
				if let AlterTableAction::AddConstraint(con) = action
					&& pg_constraint_already_exists(&staged, schema.as_deref(), &tbl_name, con)
				{
					continue;
				}
				remaining.push(action.clone());
			}
			if remaining.is_empty() {
				continue;
			}
			let mut filtered = alter.as_ref().clone();
			filtered.actions = remaining;
			let exprs = lower_pgsql_alter_table_with(&filtered, &staged)?;
			staged.stage(&exprs);
			out.extend(exprs);
		} else if let PgStatement::CreateIndex(ref idx) = inner {
			let mut idx = idx.as_ref().clone();
			idx.if_not_exists = true;
			let exprs = lower_pgsql_create_index_with(&idx, &staged, dimensions)?;
			staged.stage(&exprs);
			out.extend(exprs);
		} else {
			let exprs = lower_pgsql_ddl_definitions_over(&inner, &staged, dimensions)?;
			staged.stage(&exprs);
			out.extend(exprs);
		}
	}
	Ok(out)
}

/// Extract `<sql>` from `BEGIN <sql> EXCEPTION WHEN duplicate_object THEN NULL; END [;]` when the
/// body matches that exact idempotent DDL pattern (case-insensitive, outside quotes).
fn extract_duplicate_object_guarded_sql(body: &str) -> Option<&str> {
	let trimmed = body.trim();
	// Strip leading `BEGIN` keyword followed by whitespace.
	let after_begin = strip_leading_keyword(trimmed, "begin")?;
	// Strip trailing optional `;` and `END` keyword.
	let without_semi = after_begin.trim_end().strip_suffix(';').unwrap_or(after_begin).trim_end();
	let before_end = strip_trailing_keyword(without_semi, "end")?;
	// Find the last top-level `EXCEPTION` keyword outside single/double quotes.
	let exc_idx = find_top_level_keyword(before_end, "exception")?;
	let inner = before_end[..exc_idx].trim();
	let handler = before_end[exc_idx + "exception".len()..].trim();
	let handler = handler.strip_suffix(';').unwrap_or(handler).trim();
	let tokens: Vec<String> = handler.split_whitespace().map(|t| t.to_ascii_lowercase()).collect();
	if tokens == ["when", "duplicate_object", "then", "null"] {
		Some(inner)
	} else {
		None
	}
}

fn strip_leading_keyword<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
	if s.len() <= kw.len() || !s.is_char_boundary(kw.len()) {
		return None;
	}
	if !s[..kw.len()].eq_ignore_ascii_case(kw) {
		return None;
	}
	let rest = &s[kw.len()..];
	if rest.starts_with(|c: char| c.is_ascii_whitespace()) {
		Some(rest.trim_start())
	} else {
		None
	}
}

fn strip_trailing_keyword<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
	if s.len() <= kw.len() || !s.is_char_boundary(s.len() - kw.len()) {
		return None;
	}
	let split = s.len() - kw.len();
	if !s[split..].eq_ignore_ascii_case(kw) {
		return None;
	}
	let prefix = &s[..split];
	if prefix.ends_with(|c: char| c.is_ascii_whitespace() || c == ';') {
		Some(prefix.trim_end())
	} else {
		None
	}
}

fn find_top_level_keyword(s: &str, kw: &str) -> Option<usize> {
	let bytes = s.as_bytes();
	let kw_len = kw.len();
	let mut i = 0;
	let mut in_single = false;
	let mut in_double = false;
	let mut found = None;
	while i < bytes.len() {
		let b = bytes[i];
		if in_single {
			if b == b'\'' {
				if bytes.get(i + 1) == Some(&b'\'') {
					i += 2;
					continue;
				}
				in_single = false;
			}
			i += 1;
			continue;
		}
		if in_double {
			if b == b'"' {
				if bytes.get(i + 1) == Some(&b'"') {
					i += 2;
					continue;
				}
				in_double = false;
			}
			i += 1;
			continue;
		}
		if b == b'\'' {
			in_single = true;
			i += 1;
			continue;
		}
		if b == b'"' {
			in_double = true;
			i += 1;
			continue;
		}
		if i + kw_len <= bytes.len()
			&& s.is_char_boundary(i)
			&& s.is_char_boundary(i + kw_len)
			&& s[i..i + kw_len].eq_ignore_ascii_case(kw)
		{
			let before_ok =
				i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
			let after_ok = i + kw_len == bytes.len()
				|| !(bytes[i + kw_len].is_ascii_alphanumeric() || bytes[i + kw_len] == b'_');
			if before_ok && after_ok {
				found = Some(i);
			}
		}
		i += 1;
	}
	found
}

fn pg_constraint_already_exists(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	constraint: &PgTableConstraint,
) -> bool {
	let Some(name) = (match constraint {
		PgTableConstraint::PrimaryKey {
			name,
			..
		}
		| PgTableConstraint::Unique {
			name,
			..
		}
		| PgTableConstraint::ForeignKey {
			name,
			..
		}
		| PgTableConstraint::Check {
			name,
			..
		}
		| PgTableConstraint::Exclude {
			name,
			..
		} => name.as_deref(),
	}) else {
		return false;
	};
	if catalog
		.foreign_keys(schema, table)
		.is_some_and(|fks| fks.iter().any(|fk| fk.name.as_deref() == Some(name)))
	{
		return true;
	}
	if let Some(tbl) = catalog.get_table(schema, table)
		&& (tbl.foreign_keys.iter().any(|fk| fk.name.as_deref() == Some(name))
			|| tbl.checks.iter().any(|c| c.name == name)
			|| tbl.indexes.iter().any(|idx| idx.name == name)
			|| tbl.exclusions.iter().any(|e| e.name == name))
	{
		return true;
	}
	false
}

/// An index that a primary key or a unique key of a MySQL `CREATE TABLE` makes.
struct KeyIndex {
	/// The name the index has in the engine.
	name: String,
	/// Whether the statement names the key so, rather than the lowering.
	given: bool,
	/// The key as a message words it.
	key: String,
}

/// The indexes the primary keys and the unique keys of `create` make: those a column declares,
/// then those of the table's list, each named as the lowering names it.
fn mysql_key_indexes(create: &MyCreateTableStmt, table: &str) -> Vec<KeyIndex> {
	let record_id_col = detect_mysql_record_id_column(create);
	let mut keys = Vec::new();
	for column in &create.columns {
		let columns = [column.name.as_str()];
		if column.primary_key && record_id_col.as_deref() != Some(column.name.as_str()) {
			keys.push(KeyIndex {
				name: primary_key_index_name(table, &columns),
				given: false,
				key: format!("PRIMARY KEY ({})", column.name),
			});
		}
		if column.unique {
			keys.push(KeyIndex {
				name: unique_index_name(table, &columns),
				given: false,
				key: format!("UNIQUE ({})", column.name),
			});
		}
	}
	for constraint in &create.constraints {
		match constraint {
			MyTableConstraint::PrimaryKey {
				columns,
				..
			} => {
				if !(columns.len() == 1 && record_id_col.as_deref() == Some(columns[0].as_str())) {
					keys.push(KeyIndex {
						name: primary_key_index_name(table, columns),
						given: false,
						key: format!("PRIMARY KEY ({})", columns.join(", ")),
					});
				}
			}
			MyTableConstraint::Unique {
				name,
				columns,
				..
			} => keys.push(KeyIndex {
				name: name.clone().unwrap_or_else(|| unique_index_name(table, columns)),
				given: name.is_some(),
				key: match name {
					Some(name) => format!("UNIQUE KEY '{name}' ({})", columns.join(", ")),
					None => format!("UNIQUE ({})", columns.join(", ")),
				},
			}),
			MyTableConstraint::ForeignKey {
				..
			}
			| MyTableConstraint::Check {
				..
			} => {}
		}
	}
	keys
}

/// The refusal of an index that would take the name of another index of the table. MySQL accepts
/// the statement, since it names the keys of a table differently, so no number of MySQL's fits and
/// the refusal is reported as unsupported (errno 1235): the engine keeps one index of each name for
/// a table, and defining the second would fail (or, for `CREATE TABLE IF NOT EXISTS`, be skipped).
fn shared_index_name(later: &str, name: &str, earlier: &str) -> PlanError {
	PlanError::UnsupportedStatement(format!(
		"{later} cannot be created: its index would be named '{name}', as the index of {earlier} \
		 is, and a table cannot have two indexes of one name"
	))
}

/// Refuse the key names of a MySQL `CREATE TABLE` that the listings of keys could not tell from the
/// primary key's, or that MySQL refuses.
///
/// A table has at most one primary key, as MySQL requires (errno 1068). No index may be named
/// `PRIMARY`, in any letter case, which MySQL reserves for the primary key (errno 1280). A `UNIQUE`
/// key may not take the name this server gives the index of a primary key over the same columns,
/// since a listing of keys names that index `PRIMARY` and would name the `UNIQUE` key so too; MySQL
/// accepts such a name, so the refusal is a limit of the engine's index names, reported as
/// unsupported (errno 1235).
fn check_mysql_key_names(create: &MyCreateTableStmt, table: &str) -> Result<(), PlanError> {
	let primary_keys = create.columns.iter().filter(|column| column.primary_key).count()
		+ create
			.constraints
			.iter()
			.filter(|constraint| matches!(constraint, MyTableConstraint::PrimaryKey { .. }))
			.count();
	if primary_keys > 1 {
		return Err(PlanError::Custom("Multiple primary key defined".to_owned()));
	}
	let named_constraints = create.constraints.iter().filter_map(|constraint| match constraint {
		MyTableConstraint::Unique {
			name: Some(name),
			columns,
			..
		} => Some((name, Some(columns.as_slice()))),
		MyTableConstraint::Unique {
			name: None,
			..
		}
		| MyTableConstraint::PrimaryKey {
			..
		}
		| MyTableConstraint::ForeignKey {
			..
		}
		| MyTableConstraint::Check {
			..
		} => None,
	});
	let named_indexes =
		create.indexes.iter().filter_map(|index| Some((index.name.as_ref()?, None::<&[String]>)));
	for (name, unique_columns) in named_constraints.chain(named_indexes) {
		check_client_index_name(table, name, unique_columns)?;
	}
	let keys = mysql_key_indexes(create, table);
	for (position, key) in keys.iter().enumerate() {
		for earlier in &keys[..position] {
			if key.given && earlier.given && key.name.to_lowercase() == earlier.name.to_lowercase()
			{
				return Err(PlanError::Custom(format!("Duplicate key name '{}'", key.name)));
			}
			if key.name == earlier.name {
				return Err(shared_index_name(&key.key, &key.name, &earlier.key));
			}
		}
	}
	Ok(())
}

/// Check the name `name` that a statement gives an index of `table`: every statement of the MySQL
/// dialect that names an index asks this ([`check_given_index_name`]), so the refusals are one
/// rule. `unique_columns` is the columns of the index when it is unique.
///
/// The reserved name is refused as MySQL refuses it (errno 1280). A unique index named as the index
/// of a primary key over the same columns is refused as unsupported (errno 1235): a listing of keys
/// would name it `PRIMARY`, and MySQL accepts the name.
fn check_client_index_name<C: AsRef<str>>(
	table: &str,
	name: &str,
	unique_columns: Option<&[C]>,
) -> Result<(), PlanError> {
	check_given_index_name(table, name, unique_columns).map_err(|refusal| match refusal {
		GivenIndexNameError::Reserved => {
			PlanError::Custom(format!("Incorrect index name '{name}'"))
		}
		GivenIndexNameError::NamedAsPrimaryKey => PlanError::UnsupportedStatement(format!(
			"a UNIQUE key named '{name}' over the columns of a primary key cannot be created: \
			 that is the name this server gives the index of a PRIMARY KEY over them"
		)),
	})
}

/// The column of `create` that a key part names. MySQL matches a key part to the columns of the
/// table without regard to letter case, and refuses one the table does not declare (errno 1072).
fn declared_key_column<'a>(
	create: &'a MyCreateTableStmt,
	name: &str,
) -> Result<&'a MyColumnDef, PlanError> {
	create
		.columns
		.iter()
		.find(|column| column.name.eq_ignore_ascii_case(name))
		.ok_or_else(|| PlanError::Custom(format!("Key column '{name}' doesn't exist in table")))
}

/// The names the table declares for the columns `listed` of one of its keys, in the order the key
/// lists them. A column a key lists twice is refused as MySQL refuses it (errno 1060).
fn declared_key_columns(
	create: &MyCreateTableStmt,
	listed: &[String],
) -> Result<Vec<String>, PlanError> {
	let mut declared: Vec<String> = Vec::with_capacity(listed.len());
	for name in listed {
		let column = declared_key_column(create, name)?;
		if declared.iter().any(|seen| seen.eq_ignore_ascii_case(&column.name)) {
			return Err(PlanError::Custom(format!("Duplicate column name '{name}'")));
		}
		declared.push(column.name.clone());
	}
	Ok(declared)
}

/// `create` with the columns of its primary key, unique keys and foreign keys named as the table
/// declares them, so that nothing built from a key depends on the letter case its parts are
/// written in.
fn with_declared_key_columns(create: &MyCreateTableStmt) -> Result<MyCreateTableStmt, PlanError> {
	let mut declared = create.clone();
	for constraint in &mut declared.constraints {
		match constraint {
			MyTableConstraint::PrimaryKey {
				columns,
				..
			}
			| MyTableConstraint::Unique {
				columns,
				..
			}
			| MyTableConstraint::ForeignKey {
				columns,
				..
			} => {
				*columns = declared_key_columns(create, columns)?;
			}
			MyTableConstraint::Check {
				..
			} => {}
		}
	}
	Ok(declared)
}

/// The columns of the primary key of `create`: those a column makes its key by itself, then those
/// of the table's list.
fn primary_key_columns(create: &MyCreateTableStmt) -> Vec<&str> {
	let mut columns: Vec<&str> = create
		.columns
		.iter()
		.filter(|column| column.primary_key)
		.map(|column| column.name.as_str())
		.collect();
	for constraint in &create.constraints {
		if let MyTableConstraint::PrimaryKey {
			columns: listed,
			..
		} = constraint
		{
			columns.extend(listed.iter().map(String::as_str));
		}
	}
	columns
}

/// Refuse a primary key over a column that is declared to hold NULL, as MySQL does (errno 1171).
/// A column is declared so by the `NULL` attribute, or by `DEFAULT NULL` where the key of the table
/// is what makes it not nullable: a column that is `NOT NULL` or `PRIMARY KEY` by itself is not
/// nullable to begin with, and its `DEFAULT NULL` is refused where the default is lowered.
fn check_mysql_primary_key_columns(create: &MyCreateTableStmt) -> Result<(), PlanError> {
	for name in primary_key_columns(create) {
		let Some(column) = create.columns.iter().find(|column| column.name == name) else {
			continue;
		};
		let default_null = matches!(column.default, Some(MyExpr::Literal(MyLiteral::Null, _)));
		if column.explicit_null || (default_null && !column.primary_key && !column.not_null) {
			return Err(PlanError::Custom(
				"All parts of a PRIMARY KEY must be NOT NULL; if you need NULL in a key, use \
				 UNIQUE instead"
					.to_owned(),
			));
		}
	}
	Ok(())
}

/// Refuse a MySQL column definition that names its column by the empty string, as MySQL does
/// (`ER_WRONG_COLUMN_NAME`). The empty name is never a column's: the metadata rows keep a table's
/// own collation under it ([`metadata::TABLE_COLLATION_COLUMN`]).
fn refuse_empty_mysql_column_names<'a>(
	names: impl IntoIterator<Item = &'a str>,
) -> Result<(), PlanError> {
	match names.into_iter().find(|name| name.is_empty()) {
		Some(name) => Err(PlanError::incorrect_column_name(name)),
		None => Ok(()),
	}
}

/// Refuse a PostgreSQL column definition that names its column by the empty string (`""`), which
/// PostgreSQL refuses as a zero-length delimited identifier when it reads the statement. The
/// empty name is never a column's: the metadata rows keep a table's own collation under it
/// ([`metadata::TABLE_COLLATION_COLUMN`]), which both front ends read.
fn refuse_empty_pgsql_column_names<'a>(
	names: impl IntoIterator<Item = &'a str>,
) -> Result<(), PlanError> {
	if names.into_iter().any(str::is_empty) {
		return Err(PlanError::Custom("zero-length delimited identifier".to_owned()));
	}
	Ok(())
}

/// The name of the column an `ALTER TABLE` action defines or renames a column to, if it does.
fn defined_mysql_column_name(action: &MyAlterTableAction) -> Option<&str> {
	if let MyAlterTableAction::AddColumn(col) | MyAlterTableAction::ModifyColumn(col) = action {
		Some(col.name.as_str())
	} else if let MyAlterTableAction::ChangeColumn {
		new_def,
		..
	} = action
	{
		Some(new_def.name.as_str())
	} else if let MyAlterTableAction::RenameColumn {
		new_name,
		..
	} = action
	{
		Some(new_name.as_str())
	} else {
		None
	}
}

/// Lower a MySQL CREATE TABLE statement into SurrealDB expressions.
///
/// Every column of the primary key is `NOT NULL`, whether the key is the column's own or the
/// table's list names it, as MySQL makes it: the field refuses NULL, and so the catalog lists the
/// column as not nullable.
pub fn lower_mysql_create_table(create: &MyCreateTableStmt) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_create_table_with(create, &EmptyCatalog)
}

/// Lower a MySQL CREATE TABLE statement into SurrealDB expressions against `catalog`, which lists
/// the tables a foreign key of the table can reference.
pub fn lower_mysql_create_table_with(
	create: &MyCreateTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	refuse_empty_mysql_column_names(create.columns.iter().map(|col| col.name.as_str()))?;
	if create.temporary {
		return Err(PlanError::UnsupportedStatement("TEMPORARY tables".into()));
	}
	let auto_increment_start: i64 = match create.auto_increment {
		Some(start) => i64::try_from(start.max(1)).map_err(|_| {
			PlanError::InvalidParameterValue(format!(
				"table option AUTO_INCREMENT = {start} exceeds signed 64-bit integer range"
			))
		})?,
		None => 1,
	};
	let (_, tbl_name_str) =
		crate::namespace::resolve_mysql_table_name(&create.name.parts, Some(catalog))?;
	let tbl_name = tbl_name_str.as_str();
	if let Some(like_ref) = &create.like {
		let (src_schema, src_tbl) =
			crate::namespace::resolve_mysql_table_name(&like_ref.parts, Some(catalog))?;
		let Some(source) = listed_table(catalog, src_schema.as_deref(), &src_tbl)
			.or_else(|| catalog.get_table(src_schema.as_deref(), &src_tbl))
		else {
			if !catalog.defers_schema_checks() {
				return Err(PlanError::UndefinedTable(src_tbl));
			}
			return Ok(vec![Expr::Define(Box::new(DefineStatement::Table(
				DefineTableStatement {
					name: Expr::Table(TableName::from(tbl_name)),
					kind: if create.if_not_exists {
						DefineKind::IfNotExists
					} else {
						DefineKind::Default
					},
					full: true,
					table_type: TableType::Normal,
					..Default::default()
				},
			)))]);
		};
		let mut exprs = Vec::new();
		let mut before = Vec::new();
		exprs.push(Expr::Define(Box::new(DefineStatement::Table(DefineTableStatement {
			name: Expr::Table(TableName::from(tbl_name)),
			kind: if create.if_not_exists {
				DefineKind::IfNotExists
			} else {
				DefineKind::Default
			},
			full: true,
			table_type: TableType::Normal,
			comment: source.comment.as_ref().map_or(Expr::Literal(Literal::None), |c| {
				Expr::Literal(Literal::String(Strand::from(c.as_str())))
			}),
			..Default::default()
		}))));
		let mut like_column_order: Vec<String> = Vec::with_capacity(source.columns.len());
		// The copy declares the columns in the order the source declares them: the order its
		// positional writes take when the catalog keeps one, the columns' ordinals otherwise.
		let mut source_columns: Vec<_> = source.columns.iter().collect();
		let declared_order = catalog.positional_columns(src_schema.as_deref(), &src_tbl);
		source_columns.sort_by_key(|col| {
			declared_order
				.as_ref()
				.and_then(|order| order.iter().position(|name| *name == col.name))
				.unwrap_or(usize::MAX - source.columns.len() + col.ordinal)
		});
		for col in source_columns {
			if col.name == "id" && col.declared.is_none() && col.data_type.is_none() {
				continue;
			}
			like_column_order.push(col.name.clone());
			let base_kind = sql_type_to_kind(
				col.declared.as_ref().and_then(crate::reported_type::pg_wire_type).unwrap_or_else(
					|| {
						col.data_type
							.as_deref()
							.map(crate::SqlType::from_name)
							.unwrap_or(crate::SqlType::Unknown)
					},
				),
			);
			let field_kind = if !col.is_nullable || matches!(base_kind, Kind::Any) {
				base_kind
			} else {
				Kind::either(vec![Kind::None, Kind::Null, base_kind])
			};
			let mut field_def = DefineFieldStatement {
				name: Expr::Idiom(Idiom::field(col.name.as_str())),
				what: Expr::Table(TableName::from(tbl_name)),
				flexible: holds_object(&field_kind),
				field_kind: Some(field_kind),
				kind: if create.if_not_exists {
					DefineKind::IfNotExists
				} else {
					DefineKind::Default
				},
				sql_type: col.declared.as_ref().map(|d| SqlType {
					dialect: SqlTypeDialect::MySql,
					text: d.canonical_text(),
				}),
				comment: col.comment.as_ref().map_or(Expr::Literal(Literal::None), |c| {
					Expr::Literal(Literal::String(Strand::from(c.as_str())))
				}),
				..Default::default()
			};
			if !col.is_nullable {
				field_def.assert = Some(not_null_assertion());
			}
			if col.sequence.is_some() {
				let (sequence, default) =
					column_sequence(tbl_name, &col.name, create.if_not_exists);
				if create.if_not_exists {
					before.push(restart_sequence_of_new_table(tbl_name, &col.name));
				}
				exprs.push(sequence);
				field_def.default = default;
			}
			exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
		}
		emit_column_order(&mut exprs, tbl_name, like_column_order, create.if_not_exists, catalog);
		for idx in &source.indexes {
			let new_name = if idx.unique
				&& surrealdb_mysql::index_names::is_primary_key_index(
					&source.name,
					&idx.name,
					idx.unique,
					&idx.columns,
				) {
				primary_key_index_name(tbl_name, &idx.columns)
			} else if idx.unique {
				unique_index_name(tbl_name, &idx.columns)
			} else {
				idx.name.clone()
			};
			exprs.push(Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
				name: Expr::Idiom(Idiom::field(new_name)),
				what: Expr::Table(TableName::from(tbl_name)),
				cols: idx
					.columns
					.iter()
					.map(|c| Expr::Idiom(Idiom(vec![Part::Field(Strand::from(c.as_str()))])))
					.collect(),
				index: if idx.unique {
					Index::Uniq {
						nulls_not_distinct: false,
					}
				} else {
					Index::Idx
				},
				kind: if create.if_not_exists {
					DefineKind::IfNotExists
				} else {
					DefineKind::Default
				},
				..Default::default()
			}))));
		}
		before.extend(exprs);
		return Ok(before);
	}
	if create.query.is_some() {
		return lower_mysql_create_table_as_ddl(create, catalog);
	}
	let declared = with_declared_key_columns(create)?;
	let create = &declared;
	check_mysql_key_names(create, tbl_name)?;
	check_mysql_primary_key_columns(create)?;
	let record_id_col = detect_mysql_record_id_column(create);
	check_mysql_create_targets(create, record_id_col.as_deref(), catalog)?;
	let keys = mysql_table_foreign_keys(create, record_id_col.as_deref(), catalog)?;
	let foreign_keys = keys.links;
	let emulated_keys = keys.emulated;
	let primary_key = primary_key_columns(create);

	let mut exprs = Vec::new();
	let mut index_exprs = Vec::new();
	// What must run before the table is defined.
	let mut before = Vec::new();

	let table_def = DefineTableStatement {
		name: Expr::Table(TableName::from(tbl_name)),
		kind: if create.if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		full: true,
		table_type: TableType::Normal,
		comment: create
			.comment
			.as_ref()
			.filter(|c| !c.is_empty())
			.map_or(Expr::Literal(Literal::None), |c| {
				Expr::Literal(Literal::String(Strand::from(c.as_str())))
			}),
		..Default::default()
	};
	exprs.push(Expr::Define(Box::new(DefineStatement::Table(table_def))));
	if let Some(pk_col) = &record_id_col {
		exprs.push(metadata::put(
			&metadata::Key::table(tbl_name),
			&metadata::Row::RecordIdColumn {
				column: pk_col.clone(),
			},
		));
	}

	let mut mysql_checks: Vec<(Option<&str>, &MyExpr)> = Vec::new();
	if let Some(cs) = &create.charset
		&& crate::collation::default_mysql_charset_collation(cs).is_none()
	{
		return Err(PlanError::UnsupportedStatement(format!("CHARACTER SET {cs}")));
	}
	if let Some(coll) = &create.collate
		&& crate::collation::resolve_mysql_collation(coll).is_none()
	{
		return Err(PlanError::UnsupportedStatement(format!("COLLATE {coll}")));
	}
	let mut mysql_col_collations: std::collections::HashMap<
		String,
		crate::collation::CollationMode,
	> = std::collections::HashMap::new();
	// The table's default collation is kept, so that a column `ALTER TABLE` adds later takes it
	// as the columns declared here do.
	if let Some(default_collation) =
		mysql_table_default_collation(create.charset.as_deref(), create.collate.as_deref())?
	{
		exprs.push(metadata::put(
			&metadata::Key::table_collation(tbl_name),
			&metadata::Row::ColumnCollation {
				collation: default_collation,
			},
		));
	}
	for col in &create.columns {
		if let Some((coll_name, mode)) = resolve_mysql_column_collation(
			col,
			create.charset.as_deref(),
			create.collate.as_deref(),
		)? {
			mysql_col_collations.insert(col.name.to_ascii_lowercase(), mode);
			exprs.push(metadata::put(
				&metadata::Key::collation(tbl_name, &col.name),
				&metadata::Row::ColumnCollation {
					collation: coll_name,
				},
			));
		}
	}

	for col in &create.columns {
		let is_detached = crate::catalog::is_detached_id(record_id_col.as_deref());
		let is_record_id_col = !is_detached && record_id_col.as_deref() == Some(col.name.as_str());
		let is_id = !is_detached && (col.name == "id" || is_record_id_col);
		let stored_name = stored_field_name(&col.name, record_id_col.as_deref());
		let is_not_null = is_id
			|| col.not_null
			|| col.primary_key
			|| col.auto_increment
			|| primary_key.contains(&col.name.as_str());
		check_mysql_set_limit(&col.data_type)?;
		let foreign_key = foreign_keys.get(col.name.as_str());
		if foreign_key.is_some() && (is_id || col.auto_increment) {
			return Err(PlanError::UnsupportedStatement(format!(
				"a foreign key on the {} column \"{}\" of \"{tbl_name}\"",
				if is_id {
					"id"
				} else {
					"auto_increment"
				},
				col.name
			)));
		}
		let field_kind = match foreign_key {
			Some((target, _, _)) => link_kind(target, !is_not_null),
			None => {
				let base_kind = key_column_kind(stored_name, map_mysql_type(&col.data_type));
				if is_not_null || matches!(base_kind, Kind::Any) {
					base_kind
				} else {
					Kind::either(vec![Kind::None, Kind::Null, base_kind])
				}
			}
		};

		let mut field_def = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(stored_name)),
			what: Expr::Table(TableName::from(tbl_name)),
			flexible: holds_object(&field_kind),
			field_kind: Some(field_kind),
			kind: if create.if_not_exists {
				DefineKind::IfNotExists
			} else {
				DefineKind::Default
			},
			sql_type: Some(mysql_declared_type(&col.data_type)?),
			comment: col
				.comment
				.as_ref()
				.filter(|c| !c.is_empty())
				.map_or(Expr::Literal(Literal::None), |c| {
					Expr::Literal(Literal::String(Strand::from(c.as_str())))
				}),
			..Default::default()
		};

		// A link refuses `NULL` by its type, which the foreign key's assertion states.
		if col.not_null && foreign_key.is_none() {
			field_def.assert = Some(not_null_assertion());
		}

		let mut col_meta: Option<Expr> = None;
		if let Some(gen_col) = &col.generated {
			let lowered = lower_mysql_expr(&gen_col.expr)?;
			let base_kind = map_mysql_type(&col.data_type);
			let typed_expr = if matches!(base_kind, Kind::Any) {
				lowered
			} else {
				null_preserving_cast(base_kind, lowered, false)
			};
			let mode = match gen_col.storage {
				MyGeneratedStorage::Stored => {
					field_def.value = Some(typed_expr);
					metadata::GeneratedColumnMode::Stored
				}
				MyGeneratedStorage::Virtual => {
					field_def.assert = None;
					field_def.default = DefineDefault::None;
					field_def.value = None;
					field_def.computed = Some(typed_expr);
					metadata::GeneratedColumnMode::Virtual
				}
			};
			col_meta = Some(metadata::put(
				&metadata::Key::field(tbl_name, &col.name),
				&metadata::Row::ColumnGenerated {
					mode,
					expression: Some(mysql_generation_expr_text(&gen_col.expr, tbl_name)),
					identity: None,
				},
			));
		} else if let Some(def) = &col.default {
			let lowered =
				lower_mysql_default(def, col.default_parenthesized, &col.name, &col.data_type)?;
			field_def.default = DefineDefault::Set(match foreign_key {
				Some((target, _, _)) => link_assignment(target, lowered, !is_not_null),
				None => lowered,
			});
		} else if col.auto_increment {
			let (sequence, default) = column_sequence_with_start(
				tbl_name,
				&col.name,
				create.if_not_exists,
				(auto_increment_start, 1),
			);
			if create.if_not_exists {
				before.push(restart_sequence_of_new_table_with_start(
					tbl_name,
					&col.name,
					(auto_increment_start, 1),
				));
			}
			exprs.push(sequence);
			field_def.default = default;
		}

		if let Some(on_update) = &col.on_update {
			field_def.value = Some(mysql_on_update_value(
				col,
				stored_name,
				on_update,
				is_id || foreign_key.is_some(),
			)?);
		}

		if let Some((target, on_delete, name)) = foreign_key {
			let key = KeyColumn {
				table: tbl_name,
				column: &col.name,
				target,
				name,
			};
			field_def.reference = Some(field_reference(*on_delete, key, &field_def.default));
			field_def.assert =
				Some(existence_assertion_mysql(tbl_name, name, target, !is_not_null));
		}

		if col.primary_key && !is_record_id_col {
			let (idx_cols, idx_key_exprs) = collated_index_cols_and_exprs(
				&[col.name.as_str()],
				record_id_col.as_deref(),
				|c| mysql_col_collations.get(&c.to_ascii_lowercase()).copied(),
			);
			let idx = DefineIndexStatement {
				name: Expr::Idiom(Idiom::field(primary_key_index_name(
					tbl_name,
					&[col.name.as_str()],
				))),
				what: Expr::Table(TableName::from(tbl_name)),
				cols: idx_cols,
				key_exprs: idx_key_exprs,
				index: Index::Uniq {
					nulls_not_distinct: false,
				},
				kind: if create.if_not_exists {
					DefineKind::IfNotExists
				} else {
					DefineKind::Default
				},
				..Default::default()
			};
			index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
		}

		if col.unique {
			let (idx_cols, idx_key_exprs) = collated_index_cols_and_exprs(
				&[col.name.as_str()],
				record_id_col.as_deref(),
				|c| mysql_col_collations.get(&c.to_ascii_lowercase()).copied(),
			);
			let idx_name = if col.data_type.eq_ignore_ascii_case("serial") {
				col.name.clone()
			} else {
				unique_index_name(tbl_name, &[col.name.as_str()])
			};
			let idx = DefineIndexStatement {
				name: Expr::Idiom(Idiom::field(idx_name)),
				what: Expr::Table(TableName::from(tbl_name)),
				cols: idx_cols,
				key_exprs: idx_key_exprs,
				index: Index::Uniq {
					nulls_not_distinct: false,
				},
				kind: if create.if_not_exists {
					DefineKind::IfNotExists
				} else {
					DefineKind::Default
				},
				..Default::default()
			};
			index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
		}

		if let Some((chk_name, chk_expr)) = &col.check {
			mysql_checks.push((chk_name.as_deref(), chk_expr));
		}

		exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
		if let Some(meta) = col_meta {
			exprs.push(meta);
		}
	}

	for con in &create.constraints {
		match con {
			MyTableConstraint::PrimaryKey {
				columns,
				..
			} => {
				if !(columns.len() == 1 && record_id_col.as_deref() == Some(columns[0].as_str())) {
					let idx_name = primary_key_index_name(tbl_name, columns);
					let col_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
					let (idx_cols, idx_key_exprs) =
						collated_index_cols_and_exprs(&col_refs, record_id_col.as_deref(), |c| {
							mysql_col_collations.get(&c.to_ascii_lowercase()).copied()
						});
					let idx = DefineIndexStatement {
						name: Expr::Idiom(Idiom::field(idx_name)),
						what: Expr::Table(TableName::from(tbl_name)),
						cols: idx_cols,
						key_exprs: idx_key_exprs,
						index: Index::Uniq {
							nulls_not_distinct: false,
						},
						kind: if create.if_not_exists {
							DefineKind::IfNotExists
						} else {
							DefineKind::Default
						},
						..Default::default()
					};
					index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				}
			}
			MyTableConstraint::Unique {
				name,
				columns,
				..
			} => {
				let idx_name = match name {
					Some(n) => n.clone(),
					None => unique_index_name(tbl_name, columns),
				};
				let col_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
				let (idx_cols, idx_key_exprs) =
					collated_index_cols_and_exprs(&col_refs, record_id_col.as_deref(), |c| {
						mysql_col_collations.get(&c.to_ascii_lowercase()).copied()
					});
				let idx = DefineIndexStatement {
					name: Expr::Idiom(Idiom::field(idx_name)),
					what: Expr::Table(TableName::from(tbl_name)),
					cols: idx_cols,
					key_exprs: idx_key_exprs,
					index: Index::Uniq {
						nulls_not_distinct: false,
					},
					kind: if create.if_not_exists {
						DefineKind::IfNotExists
					} else {
						DefineKind::Default
					},
					..Default::default()
				};
				index_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
			}
			// The column the key is on is a link with the key's `REFERENCE`, defined with the
			// column above.
			MyTableConstraint::ForeignKey {
				..
			} => {}
			MyTableConstraint::Check {
				name,
				expr,
				..
			} => {
				mysql_checks.push((name.as_deref(), expr));
			}
		}
	}

	index_exprs.extend(lower_mysql_table_indexes(
		create,
		tbl_name,
		record_id_col.as_deref(),
		&mysql_col_collations,
	)?);
	exprs.extend(index_exprs);
	// A key over several columns, or to a column other than the `id`, is enforced by events.
	// MySQL indexes the columns of a key that no index serves, under the name of the constraint.
	for (key, indexes) in &emulated_keys {
		exprs.extend(lookup_index(key, indexes, Some(&key.name), create.if_not_exists));
		exprs.extend(key.definitions(create.if_not_exists));
	}
	let mut taken_checks: Vec<String> = Vec::new();
	for (name, check_expr) in mysql_checks {
		let lowered = check::lower_mysql_check(tbl_name, name, check_expr, &taken_checks)?;
		taken_checks.push(lowered.name.clone());
		exprs.push(check::define_mysql_event(tbl_name, &lowered, create.if_not_exists));
		exprs.push(check::put_row(tbl_name, &lowered));
	}
	let mysql_column_order: Vec<String> =
		create.columns.iter().map(|col| col.name.clone()).collect();
	emit_column_order(&mut exprs, tbl_name, mysql_column_order, create.if_not_exists, catalog);

	before.extend(exprs);
	Ok(before)
}

/// The definitions of the indexes a MySQL `CREATE TABLE` declares with `INDEX` or `KEY`.
///
/// A key part names a column the statement declares, in any letter case, and the index covers the
/// column as the statement spells its declaration. The names are those of [`allocate_index_names`].
/// A name that the engine's index of a primary key or of a unique key the statement does not name
/// has ([`mysql_key_indexes`]) is refused too, as unsupported ([`shared_index_name`]). Either index
/// type, `BTREE` or `HASH`, is a `BTREE`, as it is to InnoDB.
///
/// What the engine's index cannot hold is refused instead of dropped, since MySQL reports it:
/// a prefix of a column, a descending column, and invalid `FULLTEXT` / `SPATIAL` columns.
fn lower_mysql_table_indexes(
	create: &MyCreateTableStmt,
	table: &str,
	record_id_col: Option<&str>,
	col_collations: &std::collections::HashMap<String, crate::collation::CollationMode>,
) -> Result<Vec<Expr>, PlanError> {
	let mut covered: Vec<Vec<&str>> = Vec::with_capacity(create.indexes.len());
	for index in &create.indexes {
		let fulltext = matches!(index.kind, MyIndexKind::Fulltext);
		let spatial = matches!(index.kind, MyIndexKind::Spatial);
		if spatial && index.columns.len() != 1 {
			return Err(PlanError::UnsupportedStatement(
				"A SPATIAL index may only contain a single geometry column".to_owned(),
			));
		}
		let mut columns = Vec::with_capacity(index.columns.len());
		for part in &index.columns {
			// A full-text index holds the words of a whole column, so MySQL takes the length of
			// a key part and ignores it; it refuses an order.
			if part.prefix_length.is_some() && !fulltext {
				return Err(PlanError::UnsupportedStatement(format!(
					"an index on a prefix of the column '{}' is not supported",
					part.column
				)));
			}
			if part.descending {
				if fulltext {
					return Err(PlanError::fulltext_index_order());
				}
				return Err(PlanError::UnsupportedStatement(format!(
					"a descending index column ('{}') is not supported",
					part.column
				)));
			}
			let declared = declared_key_column(create, &part.column)?;
			if fulltext {
				check_fulltext_column(&declared.name, &declared.data_type)?;
			}
			if spatial {
				check_spatial_column(
					&declared.name,
					&declared.data_type,
					declared.not_null || declared.primary_key,
				)?;
			}
			if columns.iter().any(|seen: &&str| seen.eq_ignore_ascii_case(&declared.name)) {
				return Err(PlanError::Custom(format!("Duplicate column name '{}'", part.column)));
			}
			columns.push(declared.name.as_str());
		}
		covered.push(columns);
	}

	let names = allocate_index_names(create, &covered)?;
	let keys = mysql_key_indexes(create, table);
	let kind = if create.if_not_exists {
		DefineKind::IfNotExists
	} else {
		DefineKind::Default
	};
	let mut definitions = Vec::with_capacity(create.indexes.len());
	let mut analyzer = false;
	for ((index, columns), name) in create.indexes.iter().zip(&covered).zip(names) {
		if let Some(key) = keys.iter().find(|key| key.name == name) {
			let described = format!("INDEX '{name}' ({})", columns.join(", "));
			return Err(shared_index_name(&described, &name, &key.key));
		}
		if matches!(index.kind, MyIndexKind::Fulltext) {
			if !std::mem::replace(&mut analyzer, true) {
				definitions.push(fulltext_analyzer());
			}
			definitions.push(fulltext_index(table, &name, columns, &kind));
			continue;
		}
		if matches!(index.kind, MyIndexKind::Spatial) {
			definitions.push(spatial_index(table, &name, columns[0], record_id_col, &kind));
			continue;
		}
		let (idx_cols, idx_key_exprs) =
			collated_index_cols_and_exprs(columns, record_id_col, |c| {
				col_collations.get(&c.to_ascii_lowercase()).copied()
			});
		definitions.push(Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
			name: Expr::Idiom(Idiom::field(name)),
			what: Expr::Table(TableName::from(table)),
			cols: idx_cols,
			key_exprs: idx_key_exprs,
			index: Index::Idx,
			kind: kind.clone(),
			..Default::default()
		}))));
	}
	Ok(definitions)
}

/// Whether MySQL lets a column of type `data_type` be in a `SPATIAL` index: only a `NOT NULL`
/// geometry column is permitted.
fn check_spatial_column(column: &str, data_type: &str, not_null: bool) -> Result<(), PlanError> {
	let (name, _) = mysql_type_name(data_type);
	match name.as_str() {
		"geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
		| "multipolygon" | "geometrycollection" | "geomcollection" => {}
		_ => {
			return Err(PlanError::Custom(format!(
				"Column '{column}' cannot be part of a SPATIAL index"
			)));
		}
	}
	if !not_null {
		return Err(PlanError::spatial_cant_have_null());
	}
	Ok(())
}

/// Whether `kind` is a geometry type (ignoring `NONE`/`NULL` wrappers).
fn kind_is_geometry(kind: &Kind) -> bool {
	let absent = |kind: &Kind| matches!(kind, Kind::None | Kind::Null);
	if let Kind::Either(kinds) = kind {
		return !kinds.iter().all(absent) && kinds.iter().all(|k| absent(k) || kind_is_geometry(k));
	}
	matches!(kind, Kind::Geometry(_))
}

/// Validate that a column in an existing table can carry a MySQL `SPATIAL` index when `catalog`
/// describes it: it must be a `NOT NULL` geometry column.
fn check_declared_spatial_column(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
) -> Result<(), PlanError> {
	let Some(shape) = engine_column_shape(catalog, table, column) else {
		catalog.defers_schema_checks();
		return Ok(());
	};
	if shape.kind.as_ref().is_some_and(|k| !kind_is_geometry(k)) {
		return Err(PlanError::Custom(format!(
			"Column '{column}' cannot be part of a SPATIAL index"
		)));
	}
	let nullable =
		shape.assert != ColumnAssert::NotNull && shape.kind.as_ref().is_none_or(kind_admits_none);
	if nullable {
		return Err(PlanError::spatial_cant_have_null());
	}
	Ok(())
}

/// The definition of a MySQL `SPATIAL` index backed by SurrealDB's native `Index::Spatial`.
pub(crate) fn spatial_index(
	table: &str,
	name: &str,
	column: &str,
	record_id_col: Option<&str>,
	kind: &DefineKind,
) -> Expr {
	let stored = if record_id_col.is_some_and(|pk| pk.eq_ignore_ascii_case(column)) {
		"id"
	} else {
		column
	};
	Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(name)),
		what: Expr::Table(TableName::from(table)),
		cols: vec![Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))]))],
		index: Index::Spatial,
		kind: kind.clone(),
		..Default::default()
	})))
}

/// Whether MySQL lets a column of type `data_type` be in a `FULLTEXT` index: only a text column is.
fn check_fulltext_column(column: &str, data_type: &str) -> Result<(), PlanError> {
	let (name, _) = mysql_type_name(data_type);
	match name.as_str() {
		"char" | "varchar" | "character" | "nchar" | "nvarchar" | "national" | "text"
		| "tinytext" | "mediumtext" | "longtext" | "long" => Ok(()),
		"json" => Err(PlanError::json_column_index(column)),
		_ => Err(PlanError::column_not_fulltext(column)),
	}
}

/// The definition of the analyzer that every `FULLTEXT` index is defined with
/// ([`crate::fulltext::ANALYZER`]). It is defined when it is not, so that any number of indexes
/// share it.
fn fulltext_analyzer() -> Expr {
	Expr::Define(Box::new(DefineStatement::Analyzer(DefineAnalyzerStatement {
		kind: DefineKind::IfNotExists,
		name: Expr::Idiom(Idiom::field(crate::fulltext::ANALYZER)),
		tokenizers: Some(vec![Tokenizer::Blank, Tokenizer::Punct]),
		filters: Some(vec![Filter::Lowercase]),
		..Default::default()
	})))
}

/// The definition of the `FULLTEXT` index `name` of `table` over `columns`: one full-text index of
/// the engine for each column, named by [`crate::fulltext::member_names`], and after each the row
/// that says which index it is a member of and at which position
/// ([`crate::catalog::metadata::Row::FulltextMember`]). A definition of several is one statement,
/// so that none of them is defined when one fails.
fn fulltext_index(table: &str, name: &str, columns: &[&str], kind: &DefineKind) -> Expr {
	let members = crate::fulltext::member_names(name, columns.len());
	let mut definitions: Vec<Expr> = Vec::with_capacity(2 * members.len());
	for (position, (member, column)) in members.into_iter().zip(columns).enumerate() {
		let row = crate::catalog::metadata::put(
			&crate::catalog::metadata::Key::index(table, &member),
			&crate::catalog::metadata::Row::FulltextMember {
				index: name.to_owned(),
				position,
			},
		);
		definitions.push(Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
			name: Expr::Idiom(Idiom::field(member)),
			what: Expr::Table(TableName::from(table)),
			cols: vec![Expr::Idiom(Idiom(vec![Part::Field(Strand::from(*column))]))],
			index: Index::FullText(FullTextParams {
				az: Strand::from(crate::fulltext::ANALYZER),
				hl: false,
				sc: Scoring::Bm {
					k1: 1.2,
					b: 0.75,
				},
			}),
			kind: kind.clone(),
			..Default::default()
		}))));
		definitions.push(row);
	}
	atomically(definitions)
}

/// The name of each index `create` declares with `INDEX` or `KEY`, in the order it writes them:
/// the name the statement gives the index, or, for an index that has none, the name of its first
/// column, followed by `_2`, `_3`, ... when a name is taken ([`generated_index_name`]). `covered`
/// is the columns each index covers.
///
/// MySQL names the indexes and the named unique constraints in the order the statement writes them,
/// comparing the names without regard to letter case, so an index without a name does not avoid the
/// name that a key writes after it: that key's name is the duplicate (errno 1061). The reserved
/// name `PRIMARY` is always taken, so an index over a column of that name is named `PRIMARY_2`.
fn allocate_index_names(
	create: &MyCreateTableStmt,
	covered: &[Vec<&str>],
) -> Result<Vec<String>, PlanError> {
	#[derive(Clone, Copy)]
	enum Written<'a> {
		NamedUnique(&'a str),
		Index(usize),
	}
	let mut written = Vec::with_capacity(create.indexes.len() + create.constraints.len());
	for constraint in &create.constraints {
		if let MyTableConstraint::Unique {
			name: Some(name),
			span,
			..
		} = constraint
		{
			written.push((span.start, Written::NamedUnique(name)));
		}
	}
	for (position, index) in create.indexes.iter().enumerate() {
		written.push((index.span.start, Written::Index(position)));
	}
	written.sort_by_key(|(start, _)| *start);

	let mut taken: Vec<String> = Vec::with_capacity(written.len());
	let mut names = vec![String::new(); create.indexes.len()];
	for (_, key) in written {
		let given = match key {
			Written::NamedUnique(name) => Some(name),
			Written::Index(position) => create.indexes[position].name.as_deref(),
		};
		let name = match (given, key) {
			(Some(name), _) => {
				if taken.contains(&name.to_lowercase()) {
					return Err(PlanError::Custom(format!("Duplicate key name '{name}'")));
				}
				name.to_owned()
			}
			(None, Written::Index(position)) => {
				let Some(first) = covered[position].first().copied() else {
					return Err(PlanError::UnsupportedStatement(
						"an index covers no column".to_owned(),
					));
				};
				generated_index_name(first, |candidate| taken.contains(&candidate.to_lowercase()))
			}
			(None, Written::NamedUnique(_)) => continue,
		};
		taken.push(name.to_lowercase());
		if let Written::Index(position) = key {
			names[position] = name;
		}
	}
	Ok(names)
}

/// A foreign key of a table that is not among `dropped`, which refers to a table that is.
struct ReferringKey {
	/// The name of the constraint.
	constraint: String,
	/// The table that holds the key.
	holder: String,
	/// The key.
	key: ForeignKeyInfo,
	/// The table the key refers to.
	target: String,
}

/// The foreign keys of other tables that refer to the tables `dropped`, in the order of the
/// listing. The tables the catalog lists are asked about, so a catalog that lists none says there
/// is no such key.
fn keys_referring_to(catalog: &dyn BinderCatalog, dropped: &[String]) -> Vec<ReferringKey> {
	let mut found = Vec::new();
	for table in catalog.constraint_tables() {
		if dropped.contains(&table.name) {
			continue;
		}
		for key in &table.foreign_keys {
			if dropped.contains(&key.target_table) {
				found.push(ReferringKey {
					constraint: key.constraint_name(&table.name),
					holder: table.name.clone(),
					key: key.clone(),
					target: key.target_table.clone(),
				});
			}
		}
	}
	found
}

/// The name of the constraint and of the table of a foreign key of another table that refers to
/// `table`, `None` when no key of the listing does.
pub(super) fn key_referring_to(
	catalog: &dyn BinderCatalog,
	table: &str,
) -> Option<(String, String)> {
	keys_referring_to(catalog, &[table.to_owned()])
		.into_iter()
		.next()
		.map(|key| (key.constraint, key.holder))
}

/// Lower a MySQL DROP TABLE statement into SurrealDB expressions, with no description of the
/// schema: see [`lower_mysql_drop_table_with`].
pub fn lower_mysql_drop_table(drop: &MyDropTableStmt) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_drop_table_with(drop, &EmptyCatalog)
}

/// Lower a MySQL DROP TABLE statement into SurrealDB expressions against `catalog`.
///
/// A table that a foreign key of another table of the database refers to is refused (`3730`), as
/// MySQL refuses it while the session enforces foreign keys; the tables the statement drops
/// together do not count, and `foreign_key_checks = 0` lifts the refusal.
pub fn lower_mysql_drop_table_with(
	drop: &MyDropTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if drop.temporary {
		return Err(PlanError::UnsupportedStatement("DROP TEMPORARY TABLE".into()));
	}
	let mut exprs = Vec::new();

	let mut dropped = Vec::new();
	for name in &drop.names {
		let (_, table) = crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
		dropped.push(table);
	}
	if catalog.foreign_key_checks()
		&& let Some(key) = keys_referring_to(catalog, &dropped).into_iter().next()
	{
		return Err(PlanError::WrongObjectType(format!(
			"Cannot drop table '{}' referenced by a foreign key constraint '{}' on table '{}'.",
			key.target, key.constraint, key.holder
		)));
	}

	exprs.extend(release_targets(catalog, &dropped));
	for name in &drop.names {
		let (_, tbl_name_str) =
			crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
		let tbl_name = tbl_name_str.as_str();

		let rem = RemoveTableStatement {
			name: Expr::Table(TableName::from(tbl_name)),
			if_exists: drop.if_exists,
			expunge: false,
		};
		exprs.push(Expr::Remove(Box::new(RemoveStatement::Table(rem))));
	}

	Ok(exprs)
}

/// Lower a MySQL `USE` statement into a SurrealDB `UseStatement`.
pub fn lower_mysql_use(
	use_stmt: &surrealdb_mysql::ast::stmt::UseStmt,
) -> Result<surrealdb_expr::expr::statements::UseStatement, PlanError> {
	if use_stmt.database.trim().is_empty() {
		return Err(PlanError::Custom("empty database name in USE".into()));
	}
	Ok(surrealdb_expr::expr::statements::UseStatement::Db(Expr::Idiom(Idiom::field(
		use_stmt.database.clone(),
	))))
}

/// Lower a PostgreSQL `CREATE DATABASE` into `DEFINE DATABASE` in the namespace of the
/// connection.
///
/// A database of the engine has none of what the options of PostgreSQL set (the template, the
/// encoding, the owner, the tablespace, the connection limit), so a statement that carries one is
/// refused rather than run without it.
fn lower_pgsql_create_database(
	create: &surrealdb_pgsql::ast::stmt::CreateDatabaseStmt,
) -> Result<Vec<Expr>, PlanError> {
	if let Some(option) = create.options.first() {
		return Err(PlanError::UnsupportedStatement(format!(
			"CREATE DATABASE option {}",
			option.name.to_uppercase()
		)));
	}
	let def = DefineDatabaseStatement {
		name: Expr::Idiom(Idiom::field(create.name.as_str())),
		kind: DefineKind::Default,
		..Default::default()
	};
	Ok(vec![Expr::Define(Box::new(DefineStatement::Database(def)))])
}

/// Lower a PostgreSQL `DROP DATABASE` into `REMOVE DATABASE` in the namespace of the connection.
///
/// `WITH (FORCE)` ends the other sessions of the database, which the engine does not do, so it is
/// refused rather than run without it.
fn lower_pgsql_drop_database(
	drop: &surrealdb_pgsql::ast::stmt::DropDatabaseStmt,
) -> Result<Vec<Expr>, PlanError> {
	if drop.force {
		return Err(PlanError::UnsupportedStatement("DROP DATABASE WITH (FORCE)".into()));
	}
	let rem = RemoveDatabaseStatement {
		name: Expr::Idiom(Idiom::field(drop.name.as_str())),
		if_exists: drop.if_exists,
		..Default::default()
	};
	Ok(vec![Expr::Remove(Box::new(RemoveStatement::Database(rem)))])
}

/// Lower a MySQL `CREATE DATABASE` statement into SurrealDB expressions.
pub fn lower_mysql_create_database(create: &MyCreateDatabaseStmt) -> Result<Vec<Expr>, PlanError> {
	let def = DefineDatabaseStatement {
		name: Expr::Idiom(Idiom::field(create.name.as_str())),
		kind: if create.if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		..Default::default()
	};
	Ok(vec![Expr::Define(Box::new(DefineStatement::Database(def)))])
}

/// Lower a MySQL `DROP DATABASE` statement into SurrealDB expressions.
pub fn lower_mysql_drop_database(drop: &MyDropDatabaseStmt) -> Result<Vec<Expr>, PlanError> {
	let rem = RemoveDatabaseStatement {
		name: Expr::Idiom(Idiom::field(drop.name.as_str())),
		if_exists: drop.if_exists,
		..Default::default()
	};
	Ok(vec![Expr::Remove(Box::new(RemoveStatement::Database(rem)))])
}

/// A refusal of a MySQL DDL form that no definition expresses: `what` names the form.
fn unsupported_ddl(what: impl Into<String>) -> PlanError {
	PlanError::UnsupportedStatement(what.into())
}

/// `ALTER TABLE <table>` without a clause. It changes nothing and fails when the table does not
/// exist, which `DEFINE FIELD` and `DEFINE INDEX` do not: they define the table they name.
fn table_must_exist(table: &str) -> Expr {
	Expr::Alter(Box::new(AlterStatement::Table(AlterTableStatement {
		name: Expr::Table(TableName::from(table)),
		..Default::default()
	})))
}

/// `ALTER FIELD <column> ON <table>` without a clause. It changes nothing and fails when the field
/// does not exist, which `DEFINE FIELD OVERWRITE` does not: it defines the field it names.
fn column_must_exist(table: &str, column: &str) -> Expr {
	Expr::Alter(Box::new(AlterStatement::Field(Box::new(AlterFieldStatement {
		name: Expr::Idiom(Idiom::field(column)),
		what: Expr::Table(TableName::from(table)),
		..Default::default()
	}))))
}

/// Lower a MySQL `CREATE INDEX` statement into SurrealDB expressions. The name of the index is
/// checked as the name of a `CREATE TABLE` key is ([`check_client_index_name`]).
///
/// A `FULLTEXT` index is defined as the engine holds one ([`fulltext_index`]), over the columns as
/// they are listed; a column is refused as MySQL refuses one a full-text index cannot cover only
/// when the catalog describes it.
pub fn lower_mysql_create_index(idx: &MyCreateIndexStmt) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_create_index_with(idx, &EmptyCatalog)
}

/// [`lower_mysql_create_index`] against `catalog`, which tells the types of the columns.
pub fn lower_mysql_create_index_with(
	idx: &MyCreateIndexStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, tbl_str) = crate::namespace::resolve_mysql_table_name(&idx.table.parts, Some(catalog))?;
	let tbl = tbl_str.as_str();

	let listed: Vec<&str> = idx.columns.iter().map(String::as_str).collect();
	check_client_index_name(tbl, &idx.name, idx.unique.then_some(listed.as_slice()))?;

	let has_expr_cols = idx.key_exprs.iter().any(Option::is_some);
	if idx.fulltext {
		if has_expr_cols {
			return Err(PlanError::UnsupportedStatement(
				"functional key parts in FULLTEXT indexes".into(),
			));
		}
		let mut seen: Vec<&str> = Vec::with_capacity(listed.len());
		for column in &listed {
			check_declared_fulltext_column(catalog, tbl, column)?;
			if seen.iter().any(|earlier| earlier.eq_ignore_ascii_case(column)) {
				return Err(PlanError::Custom(format!("Duplicate column name '{column}'")));
			}
			seen.push(column);
		}
		return Ok(vec![
			table_must_exist(tbl),
			fulltext_analyzer(),
			fulltext_index(tbl, &idx.name, &listed, &DefineKind::Default),
		]);
	}

	if idx.spatial {
		if has_expr_cols {
			return Err(PlanError::UnsupportedStatement(
				"functional key parts in SPATIAL indexes".into(),
			));
		}
		if listed.len() != 1 {
			return Err(PlanError::UnsupportedStatement(
				"A SPATIAL index may only contain a single geometry column".to_owned(),
			));
		}
		check_declared_spatial_column(catalog, tbl, listed[0])?;
		let record_id_col = catalog.record_id_column(None, tbl);
		return Ok(vec![
			table_must_exist(tbl),
			spatial_index(
				tbl,
				&idx.name,
				listed[0],
				record_id_col.as_deref(),
				&DefineKind::Default,
			),
		]);
	}

	let record_id_col = catalog.record_id_column(None, tbl);
	let policy = crate::dialect::DialectPolicy::mysql();
	let mut scope_opt: Option<crate::QueryScope> = None;
	let mut cols = Vec::with_capacity(idx.columns.len());
	let mut key_exprs: Vec<Option<Expr>> = Vec::with_capacity(idx.columns.len());
	for (i, col) in idx.columns.iter().enumerate() {
		if let Some(expr) = idx.key_exprs.get(i).and_then(Option::as_ref) {
			let scope = scope_opt.get_or_insert_with(|| {
				let mut s = crate::QueryScope::new();
				s.refuse_aggregates_in(Some("functional index"));
				s.register_relation(None, tbl, None, catalog, &policy);
				s
			});
			let bound = crate::binder::mysql::bind_expr(expr, scope, catalog, &policy)?;
			validate_index_bound_expr(&bound, "functional index")?;
			let logical = crate::lower::expr::lower_bound_expr(&bound, &policy)?;
			let lowered = crate::lower::write_function::logical_to_expr(&logical)?;
			cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
			key_exprs.push(Some(lowered));
		} else {
			let stored = if record_id_col.as_deref().is_some_and(|pk| pk.eq_ignore_ascii_case(col))
			{
				"id"
			} else {
				col.as_str()
			};
			let mode = catalog
				.column_collation(None, tbl, col)
				.as_deref()
				.and_then(crate::collation::mode_of_stored);
			if let Some(mode) = mode
				&& !mode.is_binary()
			{
				cols.push(Expr::Idiom(Idiom(vec![Part::Doc])));
				key_exprs.push(Some(super::collation::index_key_expr(mode, stored)));
			} else {
				cols.push(Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))])));
				key_exprs.push(None);
			}
		}
	}

	let key_exprs = if key_exprs.iter().any(Option::is_some) {
		key_exprs
	} else {
		Vec::new()
	};

	let def = DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(idx.name.as_str())),
		what: Expr::Table(TableName::from(tbl)),
		cols,
		key_exprs,
		index: if idx.unique {
			Index::Uniq {
				nulls_not_distinct: false,
			}
		} else {
			Index::Idx
		},
		kind: DefineKind::Default,
		..Default::default()
	};
	Ok(vec![table_must_exist(tbl), Expr::Define(Box::new(DefineStatement::Index(def)))])
}

/// Refuse `column` of `table` as MySQL refuses it in a `FULLTEXT` index when it is not text. A
/// column the catalog does not describe is left to the lowering against the schema.
fn check_declared_fulltext_column(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
) -> Result<(), PlanError> {
	let Some(shape) = engine_column_shape(catalog, table, column) else {
		// A catalog that has not described the table yet is asked again once it has, which
		// asking whether it defers its checks records.
		catalog.defers_schema_checks();
		return Ok(());
	};
	if shape.kind.as_ref().is_some_and(kind_is_not_text) {
		return Err(PlanError::column_not_fulltext(column));
	}
	Ok(())
}

/// Whether `kind` is a type of value that is not text: a number, a boolean, a date or time, with or
/// without `NONE` and `NULL`.
fn kind_is_not_text(kind: &Kind) -> bool {
	let absent = |kind: &Kind| matches!(kind, Kind::None | Kind::Null);
	if let Kind::Either(kinds) = kind {
		return !kinds.iter().all(absent)
			&& kinds.iter().all(|kind| absent(kind) || kind_is_not_text(kind));
	}
	matches!(
		kind,
		Kind::Bool
			| Kind::Datetime
			| Kind::Decimal
			| Kind::Duration
			| Kind::Float
			| Kind::Int
			| Kind::Number
			| Kind::Uuid
			| Kind::I8
			| Kind::U8
			| Kind::I16
			| Kind::U16
			| Kind::I32
			| Kind::U32
			| Kind::U64
			| Kind::F16
			| Kind::F32
			| Kind::Date
			| Kind::Time
			| Kind::Timestamp
			| Kind::Interval
			| Kind::BigDecimal
	)
}

/// Lower a MySQL `DROP INDEX` statement into SurrealDB expressions: the index is removed with every
/// engine index that holds a column of it when it is a `FULLTEXT` index of the catalog.
pub fn lower_mysql_drop_index(drop: &MyDropIndexStmt) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_drop_index_with(drop, &EmptyCatalog)
}

/// [`lower_mysql_drop_index`] against `catalog`, which tells the `FULLTEXT` indexes of the table
/// and refuses an index that a foreign key needs.
pub fn lower_mysql_drop_index_with(
	drop: &MyDropIndexStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, listed) = crate::namespace::resolve_mysql_table_name(&drop.table.parts, Some(catalog))?;
	check_index_kept(catalog, Dialect::MySql, &listed, &drop.name, None)?;
	let (_, tbl_str) =
		crate::namespace::resolve_mysql_table_name(&drop.table.parts, Some(catalog))?;
	Ok(vec![drop_index_definition(catalog, tbl_str.as_str(), &drop.name)])
}

/// The statement that removes the index `name` of `table`: one for each engine index that holds a
/// column of it when it is a `FULLTEXT` index.
fn drop_index_definition(catalog: &dyn BinderCatalog, table: &str, name: &str) -> Expr {
	let remove = |member: &str| {
		Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
			name: Expr::Idiom(Idiom::field(member)),
			what: Expr::Table(TableName::from(table)),
			if_exists: false,
		})))
	};
	let members = catalog
		.fulltext_indexes(None, table)
		.into_iter()
		.find(|index| index.name.eq_ignore_ascii_case(name))
		.map(|index| index.members);
	match members {
		Some(members) if members.len() > 1 => {
			atomically(members.iter().map(|member| remove(member)).collect())
		}
		Some(_) | None => remove(name),
	}
}

/// The refusal of a view over a query that holds `what`.
fn unsupported_view(what: &str) -> PlanError {
	unsupported_ddl(format!("CREATE VIEW over a query with {what}"))
}

/// Whether `expr`, an expression of the query of a view over `table` (read as `alias` too), reads
/// the way its lowering writes it. The refusal names what does not: an aggregate, a window
/// function, a cast (the lowering drops its type), a parameter, a subquery and the like, and a
/// column that is not a column of the table.
fn check_view_expr(expr: &MyExpr, table: &str, alias: Option<&str>) -> Result<(), PlanError> {
	// The parser bounds the depth of an expression, so this walk is bounded by it too.
	let check = |expr: &MyExpr| check_view_expr(expr, table, alias);
	match expr {
		MyExpr::Literal(..) => Ok(()),
		MyExpr::ColumnRef(col) => match col.fields.as_slice() {
			[_] => Ok(()),
			[qualifier, _]
				if qualifier.eq_ignore_ascii_case(table)
					|| alias.is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias)) =>
			{
				Ok(())
			}
			[_, qualifier, _]
				if qualifier.eq_ignore_ascii_case(table)
					|| alias.is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias)) =>
			{
				Ok(())
			}
			_ => Err(unsupported_view("a column of another table")),
		},
		MyExpr::UnaryOp {
			expr,
			..
		}
		| MyExpr::IsNull {
			expr,
			..
		} => check(expr),
		MyExpr::BinaryOp {
			left,
			right,
			..
		} => {
			check(left)?;
			check(right)
		}
		MyExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			check(expr)?;
			check(low)?;
			check(high)
		}
		MyExpr::InList {
			expr,
			list,
			..
		} => {
			check(expr)?;
			list.iter().try_for_each(check)
		}
		MyExpr::Case {
			operand: None,
			branches,
			else_expr,
			..
		} => {
			for branch in branches {
				check(&branch.when)?;
				check(&branch.then)?;
			}
			else_expr.as_deref().map_or(Ok(()), check)
		}
		MyExpr::Case {
			operand: Some(_),
			..
		} => Err(unsupported_view("a CASE with an operand")),
		MyExpr::FunctionCall {
			name,
			distinct,
			args,
			over,
			..
		} => {
			let name = name.to_ascii_lowercase();
			if *distinct
				|| over.is_some()
				|| FunctionRegistry::is_aggregate(&name, SqlDialect::MySql)
				|| FunctionRegistry::is_window(&name, SqlDialect::MySql)
			{
				return Err(unsupported_view("an aggregate or window function"));
			}
			args.iter().try_for_each(check)
		}
		MyExpr::Cast {
			..
		} => Err(unsupported_view("a CAST")),
		MyExpr::Param(..)
		| MyExpr::UserVar(..)
		| MyExpr::SystemVar {
			..
		} => Err(unsupported_view("a parameter or a variable")),
		MyExpr::InSubquery {
			..
		}
		| MyExpr::Quantified {
			..
		}
		| MyExpr::Exists {
			..
		}
		| MyExpr::Subquery {
			..
		} => Err(unsupported_view("a subquery")),
		MyExpr::IsTruthValue {
			..
		}
		| MyExpr::Collate {
			..
		}
		| MyExpr::Interval {
			..
		}
		| MyExpr::MatchAgainst {
			..
		} => Err(unsupported_view("this kind of expression")),
	}
}

/// The columns of `table` as a view's `*` lists them: in the order the table declares them, or as
/// the catalog describes the table, or `None` when it says neither.
fn view_star_columns(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
) -> Option<Vec<String>> {
	catalog
		.positional_columns(schema, table)
		.or_else(|| catalog.get_table(schema, table).map(|t| t.column_names()))
		.filter(|columns| !columns.is_empty())
}

/// Replace the `*` of `query`, the query of a PostgreSQL view over one table, by the columns the
/// table has now, which a view keeps from its creation on as PostgreSQL keeps them. The query is
/// stored as text and read again, so its columns no longer depend on what the catalog of the
/// session that reads the view describes. A query over anything but one table, or whose table the
/// catalog cannot list the columns of, keeps its `*`, which [`lower_general_sql_view`] refuses.
fn expand_pgsql_view_star(
	query: &mut surrealdb_pgsql::ast::stmt::SelectStmt,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	use surrealdb_pgsql::ast::expr::{ColumnRef, Expr as PgExpr};
	let is_star = |target: &surrealdb_pgsql::ast::stmt::ResTarget| matches!(&target.expr, PgExpr::ColumnRef(col) if col.fields == ["*"]);
	if query.set_op.is_some() || query.group.is_some() || !query.targets.iter().any(is_star) {
		return Ok(());
	}
	let [
		surrealdb_pgsql::ast::stmt::TableRef::Table {
			name,
			..
		},
	] = query.from.as_slice()
	else {
		return Ok(());
	};
	let (schema, table) = crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
	let Some(columns) = view_star_columns(catalog, schema.as_deref(), &table) else {
		return Ok(());
	};
	let mut targets = Vec::with_capacity(query.targets.len() + columns.len());
	for target in std::mem::take(&mut query.targets) {
		if is_star(&target) {
			targets.extend(columns.iter().map(|column| surrealdb_pgsql::ast::stmt::ResTarget {
				expr: PgExpr::ColumnRef(ColumnRef {
					fields: vec![column.clone()],
					span: target.span,
				}),
				alias: None,
				span: target.span,
			}));
		} else {
			targets.push(target);
		}
	}
	query.targets = targets;
	Ok(())
}

/// [`expand_pgsql_view_star`] for the query of a MySQL view.
fn expand_mysql_view_star(
	query: &mut surrealdb_mysql::ast::stmt::SelectStmt,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	use surrealdb_mysql::ast::expr::{ColumnRef, Expr as MyExpr};
	use surrealdb_mysql::ast::stmt::SelectItem;
	let is_star = |item: &SelectItem| matches!(item, SelectItem::Wildcard(_));
	if query.set_op.is_some() || !query.projection.iter().any(is_star) {
		return Ok(());
	}
	let Some(MyTableRef::Table {
		name,
		..
	}) = &query.from
	else {
		return Ok(());
	};
	let (_, table) = crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
	let Some(columns) = view_star_columns(catalog, None, &table) else {
		return Ok(());
	};
	let mut items = Vec::with_capacity(query.projection.len() + columns.len());
	for item in std::mem::take(&mut query.projection) {
		if let SelectItem::Wildcard(span) = item {
			items.extend(columns.iter().map(|column| SelectItem::Expr {
				expr: MyExpr::ColumnRef(ColumnRef {
					fields: vec![column.clone()],
					span,
				}),
				alias: None,
				span,
				text: None,
			}));
		} else {
			items.push(item);
		}
	}
	query.projection = items;
	Ok(())
}

/// Lower a MySQL `CREATE VIEW` statement into SurrealDB expressions.
///
/// A view is a table defined `AS SELECT <fields> FROM <table> [WHERE <condition>]`, which is the
/// only query it lowers: one table, read as itself or under an alias, and a projection of its
/// columns (an expression needs an alias, which names the view's column) and of `*`. A query with
/// anything else (a join or a subquery as the source, `DISTINCT`, `GROUP BY`, `HAVING`, `ORDER BY`,
/// `LIMIT`, a set operation, a `WITH` clause, a column list for the view) is refused rather than
/// defined as a view of another query.
///
/// `CREATE OR REPLACE VIEW` over a base table is refused as MySQL refuses it (errno 1347): it
/// replaces a view only, and `catalog` says which kind a relation is.
pub fn lower_mysql_create_view(
	view: &MyCreateViewStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, view_name_str) =
		crate::namespace::resolve_mysql_table_name(&view.name.parts, Some(catalog))?;
	let view_name = view_name_str.as_str();
	if view.or_replace && catalog.relation(view_name) == Relation::Is(RelationKind::Table) {
		return Err(not_a_view(catalog, &view.name.parts));
	}
	match lower_mysql_native_view(view, view_name, catalog) {
		Ok(exprs) => Ok(exprs),
		Err(PlanError::UnsupportedStatement(_)) => {
			let policy = crate::DialectPolicy::mysql();
			let mut query = view.query.clone();
			expand_mysql_view_star(&mut query, catalog)?;
			let bound = crate::binder::mysql::bind_select(&query, catalog, &policy, None)?;
			let sql = surrealdb_mysql::ToMySql::to_mysql_string(query.as_ref());
			lower_general_sql_view(
				view_name,
				view.or_replace,
				"mysql",
				sql,
				&view.columns,
				&bound,
				catalog,
				&policy,
			)
		}
		Err(other) => Err(other),
	}
}

fn lower_mysql_native_view(
	view: &MyCreateViewStmt,
	view_name: &str,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let query = &view.query;

	if !view.columns.is_empty() {
		return Err(unsupported_view("a column list"));
	}
	let clauses = [
		(query.with.is_some(), "a WITH clause"),
		(query.distinct, "DISTINCT"),
		(!query.group_by.is_empty() || query.with_rollup, "GROUP BY"),
		(query.having.is_some(), "HAVING"),
		(!query.window.is_empty(), "a WINDOW clause"),
		(!query.order_by.is_empty(), "ORDER BY"),
		(query.limit.is_some(), "LIMIT"),
		(query.lock.is_some(), "a locking clause"),
		(query.set_op.is_some(), "a set operation"),
	];
	if let Some((_, what)) = clauses.iter().find(|(present, _)| *present) {
		return Err(unsupported_view(what));
	}
	let Some(MyTableRef::Table {
		name,
		alias,
		..
	}) = &query.from
	else {
		return Err(unsupported_view("a source that is not one table"));
	};
	let (_, source) = crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
	let source = source.as_str();
	let qualified = match name.parts.as_slice() {
		[db, tbl] => Some(format!("{db}.{tbl}")),
		_ => catalog.current_database().map(|db| format!("{db}.{source}")),
	};
	let alias = alias.as_deref();

	let mut selectors = Vec::with_capacity(query.projection.len());
	for item in &query.projection {
		match item {
			MySelectItem::Wildcard(_) => selectors.push(Field::All),
			MySelectItem::QualifiedWildcard(parts, _) => {
				let qualifier = match parts.as_slice() {
					[qualifier] | [_, qualifier] => qualifier.as_str(),
					_ => return Err(unsupported_view("a column of another table")),
				};
				if !qualifier.eq_ignore_ascii_case(source)
					&& !alias.is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias))
				{
					return Err(unsupported_view("a column of another table"));
				}
				selectors.push(Field::All);
			}
			MySelectItem::Expr {
				expr,
				alias: column_alias,
				..
			} => {
				check_view_expr(expr, source, alias)?;
				let column = if let MyExpr::ColumnRef(column) = expr {
					column.fields.last()
				} else {
					None
				};
				let named = column_alias.as_deref().or(column.map(String::as_str));
				let Some(named) = named else {
					return Err(unsupported_view("an expression that has no alias"));
				};
				// The view's own `id` is the key of the row it reads, so no column carries the
				// name.
				let selector = if column_alias.is_none() && named.eq_ignore_ascii_case("id") {
					Expr::Idiom(Idiom::field("id"))
				} else if named.eq_ignore_ascii_case("id") {
					return Err(unsupported_view("a column aliased id"));
				} else {
					lower_mysql_view_expr(expr, source, qualified.as_deref(), alias)?
				};
				selectors.push(Field::Single(Selector {
					expr: selector,
					alias: column_alias.as_ref().map(|name| Idiom::field(name.as_str())),
				}));
			}
		}
	}

	let cond = match &query.where_clause {
		Some(condition) => {
			check_view_expr(condition, source, alias)?;
			Some(Cond(lower_mysql_view_expr(condition, source, qualified.as_deref(), alias)?))
		}
		None => None,
	};

	let table_def = DefineTableStatement {
		name: Expr::Table(TableName::from(view_name)),
		kind: if view.or_replace {
			DefineKind::Overwrite
		} else {
			DefineKind::Default
		},
		view: Some(View {
			expr: Fields::Select(selectors),
			what: vec![TableName::from(source)],
			cond,
			group: None,
		}),
		..Default::default()
	};

	Ok(vec![Expr::Define(Box::new(DefineStatement::Table(table_def)))])
}

/// Lower a MySQL `DROP VIEW` statement into SurrealDB expressions.
///
/// A name that is a base table is refused, and nothing is dropped, as MySQL refuses it (errno
/// 1347); with `IF EXISTS` it is skipped, as MySQL skips it. `catalog` says which kind a relation
/// is, and a relation it does not describe is dropped as a view.
pub fn lower_mysql_drop_view(
	drop: &MyDropViewStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let mut exprs = Vec::new();
	for name in &drop.names {
		let (_, vname_str) =
			crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
		if catalog.relation(vname_str.as_str()) == Relation::Is(RelationKind::Table) {
			if drop.if_exists {
				continue;
			}
			return Err(not_a_view(catalog, &name.parts));
		}
		let rem = RemoveTableStatement {
			name: Expr::Table(TableName::from(vname_str.as_str())),
			if_exists: drop.if_exists,
			expunge: false,
		};
		exprs.push(Expr::Remove(Box::new(RemoveStatement::Table(rem))));
	}
	Ok(exprs)
}

/// The refusal of a statement that names a base table where a view is required, worded as MySQL
/// words it: `'db.t' is not VIEW`, the name qualified by its database or, for a name written
/// without one, by the current database of `catalog` when it has one.
fn not_a_view(catalog: &dyn BinderCatalog, parts: &[String]) -> PlanError {
	let shown = match parts {
		[table] => match catalog.current_database() {
			Some(database) => format!("{database}.{table}"),
			None => table.clone(),
		},
		_ => parts.join("."),
	};
	PlanError::WrongObjectType(format!("'{shown}' is not VIEW"))
}

/// Whether `action` adds or drops a foreign key, which [`lower_mysql_alter_table_with`] checks
/// against the catalog.
fn is_foreign_key_action(action: &MyAlterTableAction) -> bool {
	matches!(
		action,
		MyAlterTableAction::AddConstraint(MyTableConstraint::ForeignKey { .. })
			| MyAlterTableAction::DropForeignKey { .. }
			| MyAlterTableAction::DropConstraint { .. }
	)
}

/// The unique index that the `UNIQUE` of the column `col` of `table` stands for, named as an
/// `ADD UNIQUE` over the column names it, or `None` when the column is not `UNIQUE`.
///
/// An index of that name that `catalog` shows to be unique over this column alone already holds
/// the constraint, which is then not defined a second time. An index of that name with another
/// definition would be kept by a definition that skipped it and the column left without its
/// constraint, where MySQL adds a key under another name, so it is refused. A name the catalog
/// does not list is defined, and an index that is there after all fails the definition.
fn mysql_alter_column_unique(
	catalog: &dyn BinderCatalog,
	table: &str,
	col: &MyColumnDef,
) -> Result<Option<Expr>, PlanError> {
	if !col.unique {
		return Ok(None);
	}
	let name = unique_index_name(table, std::slice::from_ref(&col.name));
	if let Some(index) = catalog.named_index(table, &name) {
		let holds = index.unique
			&& matches!(index.columns.as_slice(), [only] if only.eq_ignore_ascii_case(&col.name));
		if holds {
			return Ok(None);
		}
		return Err(unsupported_ddl(format!(
			"ALTER TABLE with UNIQUE on column '{}': the index '{name}' already exists with \
			 another definition",
			col.name
		)));
	}
	let mode = resolve_mysql_column_collation(col, None, None)?.map(|(_, m)| m).or_else(|| {
		// A column the table does not have yet is one `ADD COLUMN` adds, with the table's
		// default collation.
		let exists = catalog
			.get_table(None, table)
			.is_some_and(|t| t.find_column(&col.name, true).is_some());
		catalog
			.column_collation(None, table, &col.name)
			.or_else(|| {
				if exists {
					None
				} else {
					mysql_stored_table_collation(catalog, table)
				}
			})
			.as_deref()
			.and_then(crate::collation::mode_of_stored)
	});
	let (idx_cols, idx_key_exprs) =
		collated_index_cols_and_exprs(&[col.name.as_str()], None, |_| mode);
	Ok(Some(Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(name)),
		what: Expr::Table(TableName::from(table)),
		cols: idx_cols,
		key_exprs: idx_key_exprs,
		index: Index::Uniq {
			nulls_not_distinct: false,
		},
		kind: DefineKind::Default,
		..Default::default()
	})))))
}

/// The `DEFINE FIELD` of the column `col` of `table` that an `ALTER TABLE` adds (`kind` is
/// `Default`, so the column must not exist) or replaces (`Overwrite`), typed and constrained as
/// `CREATE TABLE` types and constrains it.
///
/// A column that numbers its rows (`AUTO_INCREMENT`) is refused, since the numbers of the rows the
/// table holds cannot be drawn, and so is a column that is `PRIMARY KEY`, since MySQL refuses a
/// second primary key and the lowering does not know whether the table has one: it is added with
/// `ADD PRIMARY KEY`. A column that is `UNIQUE` is given the index [`mysql_alter_column_unique`]
/// returns.
fn mysql_alter_column_field(
	catalog: &dyn BinderCatalog,
	table: &str,
	sql_col: &str,
	col: &MyColumnDef,
	kind: DefineKind,
) -> Result<(Vec<Expr>, Vec<Expr>), PlanError> {
	let mut pre_exprs = Vec::new();
	let mut post_exprs = Vec::new();
	if col.auto_increment && kind == DefineKind::Default && !col.primary_key {
		return Err(unsupported_ddl("ALTER TABLE with an AUTO_INCREMENT column"));
	}
	if col.primary_key {
		let rid = catalog.record_id_column(None, table);
		let listed = listed_table(catalog, None, table);
		let is_already_sole_pk = col.name == "id"
			|| rid.as_deref().is_some_and(|pk| pk.eq_ignore_ascii_case(sql_col))
			|| listed.as_ref().is_some_and(|t| {
				t.indexes.iter().any(|i| {
					i.unique
						&& i.name.ends_with("_pk")
						&& i.columns.len() == 1
						&& i.columns[0].eq_ignore_ascii_case(sql_col)
				})
			});
		if !is_already_sole_pk {
			if let Some(t) = &listed {
				let has_other_pk = rid.as_deref().is_some_and(|pk| !pk.is_empty())
					|| t.indexes.iter().any(|i| i.unique && i.name.ends_with("_pk"))
					|| t.columns.iter().any(|c| c.name == "id");
				if has_other_pk {
					return Err(PlanError::Custom("Multiple primary key defined".to_owned()));
				}
				let idx = DefineIndexStatement {
					name: Expr::Idiom(Idiom::field(primary_key_index_name(
						table,
						std::slice::from_ref(&sql_col.to_owned()),
					))),
					what: Expr::Table(TableName::from(table)),
					cols: vec![Expr::Idiom(Idiom(vec![Part::Field(Strand::from(
						col.name.as_str(),
					))]))],
					index: Index::Uniq {
						nulls_not_distinct: false,
					},
					kind: DefineKind::Overwrite,
					..Default::default()
				};
				post_exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
			} else if kind == DefineKind::Default {
				return Err(unsupported_ddl(
					"ALTER TABLE with a PRIMARY KEY column: add the key with ADD PRIMARY KEY",
				));
			}
		}
	}
	check_mysql_set_limit(&col.data_type)?;
	// A column `ADD COLUMN` declares without a collation takes the table's default, as a column
	// of `CREATE TABLE` does. A column `CHANGE` and `MODIFY` redefine keeps the collation of the
	// column it replaces, which the caller writes.
	let table_collation = if kind == DefineKind::Default {
		mysql_stored_table_collation(catalog, table)
	} else {
		None
	};
	let col_collation = resolve_mysql_column_collation(col, None, table_collation.as_deref())?;
	let base_kind = key_column_kind(&col.name, map_mysql_type(&col.data_type));
	let not_null = col.name == "id" || col.not_null || col.primary_key;
	let field_kind = if not_null || matches!(base_kind, Kind::Any) {
		base_kind.clone()
	} else {
		Kind::either(vec![Kind::None, Kind::Null, base_kind.clone()])
	};
	let mut definition = DefineFieldStatement {
		name: Expr::Idiom(Idiom::field(col.name.as_str())),
		what: Expr::Table(TableName::from(table)),
		field_kind: Some(field_kind),
		kind,
		sql_type: Some(mysql_declared_type(&col.data_type)?),
		comment: col
			.comment
			.as_ref()
			.filter(|c| !c.is_empty())
			.map_or(Expr::Literal(Literal::None), |c| {
				Expr::Literal(Literal::String(Strand::from(c.as_str())))
			}),
		..Default::default()
	};
	let mut col_meta = Vec::new();
	if let Some((coll_name, _)) = col_collation {
		col_meta.push(metadata::put(
			&metadata::Key::collation(table, &col.name),
			&metadata::Row::ColumnCollation {
				collation: coll_name,
			},
		));
	}
	if let Some(gen_col) = &col.generated {
		let lowered = lower_mysql_expr(&gen_col.expr)?;
		let typed_expr = if matches!(base_kind, Kind::Any) {
			lowered
		} else {
			null_preserving_cast(base_kind, lowered, false)
		};
		let mode = match gen_col.storage {
			MyGeneratedStorage::Stored => {
				definition.value = Some(typed_expr);
				metadata::GeneratedColumnMode::Stored
			}
			MyGeneratedStorage::Virtual => {
				definition.assert = None;
				definition.default = DefineDefault::None;
				definition.value = None;
				definition.computed = Some(typed_expr);
				metadata::GeneratedColumnMode::Virtual
			}
		};
		col_meta.push(metadata::put(
			&metadata::Key::field(table, &col.name),
			&metadata::Row::ColumnGenerated {
				mode,
				expression: Some(mysql_generation_expr_text(&gen_col.expr, table)),
				identity: None,
			},
		));
	} else if col.auto_increment {
		let existing_default = engine_column_shape(catalog, table, sql_col)
			.or_else(|| engine_column_shape(catalog, table, &col.name))
			.and_then(|s| s.default);
		if let Some(default_expr) = existing_default {
			definition.default = DefineDefault::Set(default_expr);
		} else {
			let (seq, default) = column_sequence(table, &col.name, true);
			pre_exprs.push(seq);
			definition.default = default;
		}
	} else if let Some(default) = &col.default {
		definition.default = DefineDefault::Set(lower_mysql_default(
			default,
			col.default_parenthesized,
			&col.name,
			&col.data_type,
		)?);
	}
	if let Some(on_update) = &col.on_update {
		definition.value =
			Some(mysql_on_update_value(col, &col.name, on_update, col.name == "id")?);
	}
	pre_exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(definition)))));
	pre_exprs.extend(post_exprs);
	Ok((pre_exprs, col_meta))
}

/// Render a MySQL generated column expression for
/// `INFORMATION_SCHEMA.COLUMNS.GENERATION_EXPRESSION`, stripping redundant qualifications that
/// reference `table` itself so MySQL introspection tools see bare column names (e.g. `` `name` ``
/// instead of `` `users`.`name` ``).
fn mysql_generation_expr_text(expr: &MyExpr, table: &str) -> String {
	use surrealdb_mysql::ToMySql;
	fn strip_table(expr: &mut MyExpr, table: &str) {
		match expr {
			MyExpr::ColumnRef(col) => {
				if col.fields.len() == 2 && col.fields[0].eq_ignore_ascii_case(table) {
					col.fields.remove(0);
				} else if col.fields.len() == 3 && col.fields[1].eq_ignore_ascii_case(table) {
					let last = col.fields.pop();
					col.fields.clear();
					if let Some(name) = last {
						col.fields.push(name);
					}
				}
			}
			MyExpr::BinaryOp {
				left,
				right,
				..
			} => {
				strip_table(left, table);
				strip_table(right, table);
			}
			MyExpr::UnaryOp {
				expr,
				..
			}
			| MyExpr::IsNull {
				expr,
				..
			}
			| MyExpr::IsTruthValue {
				expr,
				..
			}
			| MyExpr::Cast {
				expr,
				..
			}
			| MyExpr::Collate {
				expr,
				..
			}
			| MyExpr::Interval {
				expr,
				..
			} => strip_table(expr, table),
			MyExpr::FunctionCall {
				args,
				..
			} => {
				for a in args {
					strip_table(a, table);
				}
			}
			MyExpr::Case {
				operand,
				branches,
				else_expr,
				..
			} => {
				if let Some(op) = operand {
					strip_table(op, table);
				}
				for branch in branches {
					strip_table(&mut branch.when, table);
					strip_table(&mut branch.then, table);
				}
				if let Some(el) = else_expr {
					strip_table(el, table);
				}
			}
			MyExpr::Between {
				expr,
				low,
				high,
				..
			} => {
				strip_table(expr, table);
				strip_table(low, table);
				strip_table(high, table);
			}
			MyExpr::InList {
				expr,
				list,
				..
			} => {
				strip_table(expr, table);
				for item in list {
					strip_table(item, table);
				}
			}
			MyExpr::InSubquery {
				expr,
				..
			}
			| MyExpr::Quantified {
				expr,
				..
			} => strip_table(expr, table),
			MyExpr::MatchAgainst {
				query,
				..
			} => strip_table(query, table),
			MyExpr::Literal(_, _)
			| MyExpr::UserVar(_, _)
			| MyExpr::SystemVar {
				..
			}
			| MyExpr::Param(_, _)
			| MyExpr::Exists {
				..
			}
			| MyExpr::Subquery {
				..
			} => {}
		}
	}
	fn fmt_gen_expr(expr: &MyExpr) -> String {
		match expr {
			MyExpr::ColumnRef(col) => col
				.fields
				.iter()
				.map(|f| format!("`{}`", f.replace('`', "``")))
				.collect::<Vec<_>>()
				.join("."),
			MyExpr::BinaryOp {
				left,
				op,
				right,
				..
			} => format!("({} {} {})", fmt_gen_expr(left), op.as_str(), fmt_gen_expr(right)),
			MyExpr::UnaryOp {
				op,
				expr,
				..
			} => format!("{} {}", op.as_str(), fmt_gen_expr(expr)),
			MyExpr::FunctionCall {
				name,
				distinct,
				args,
				..
			} => {
				let rendered: Vec<String> = args.iter().map(fmt_gen_expr).collect();
				if *distinct {
					format!("{}(DISTINCT {})", name.to_ascii_lowercase(), rendered.join(","))
				} else {
					format!("{}({})", name.to_ascii_lowercase(), rendered.join(","))
				}
			}
			MyExpr::IsNull {
				expr,
				negated,
				..
			} => {
				if *negated {
					format!("({} is not null)", fmt_gen_expr(expr))
				} else {
					format!("({} is null)", fmt_gen_expr(expr))
				}
			}
			MyExpr::Cast {
				expr,
				target_type,
				..
			} => format!("cast({} as {target_type})", fmt_gen_expr(expr)),
			other @ (MyExpr::Literal(..)
			| MyExpr::UserVar(..)
			| MyExpr::SystemVar {
				..
			}
			| MyExpr::Param(..)
			| MyExpr::Case {
				..
			}
			| MyExpr::InList {
				..
			}
			| MyExpr::InSubquery {
				..
			}
			| MyExpr::Quantified {
				..
			}
			| MyExpr::Between {
				..
			}
			| MyExpr::IsTruthValue {
				..
			}
			| MyExpr::Exists {
				..
			}
			| MyExpr::Subquery {
				..
			}
			| MyExpr::Collate {
				..
			}
			| MyExpr::Interval {
				..
			}
			| MyExpr::MatchAgainst {
				..
			}) => other.to_mysql_string(),
		}
	}
	let mut cloned = expr.clone();
	strip_table(&mut cloned, table);
	fmt_gen_expr(&cloned)
}

/// The `VALUE` clause that gives the MySQL column `col` its `ON UPDATE` attribute, refused when the
/// column is `DATETIME` or `TIMESTAMP` of another precision than the attribute's, or any other
/// type ([`crate::on_update::lower`]).
///
/// A column that is the `id` of the table's rows or a foreign key (`record_or_link`) is refused:
/// its field is the key of the record or a link, and a clause that rewrites it on a write could
/// not keep it so. A column of a primary key that is neither is an ordinary field and has the
/// attribute.
fn mysql_on_update_value(
	col: &MyColumnDef,
	stored_name: &str,
	on_update: &surrealdb_mysql::ast::stmt::OnUpdateTimestamp,
	record_or_link: bool,
) -> Result<Expr, PlanError> {
	let value = crate::on_update::lower(stored_name, &col.data_type, on_update)?;
	if record_or_link {
		return Err(unsupported_ddl(format!(
			"ON UPDATE on the column '{}', which is the id of the rows or a foreign key",
			col.name
		)));
	}
	Ok(value)
}

/// `ALTER TABLE ... ADD INDEX`: the index a `CREATE TABLE` declares by the same words, named as the
/// statement says or, when it does not, after its first column (`_2`, `_3`, ... while that name
/// is taken by another index of the table, as MySQL does).
fn lower_mysql_add_index(
	catalog: &dyn BinderCatalog,
	table: &str,
	index: &MyTableIndex,
) -> Result<Vec<Expr>, PlanError> {
	let fulltext = matches!(index.kind, MyIndexKind::Fulltext);
	let spatial = matches!(index.kind, MyIndexKind::Spatial);
	if spatial && index.columns.len() != 1 {
		return Err(PlanError::UnsupportedStatement(
			"A SPATIAL index may only contain a single geometry column".to_owned(),
		));
	}
	let mut columns: Vec<&str> = Vec::with_capacity(index.columns.len());
	for part in &index.columns {
		if part.prefix_length.is_some() && !fulltext {
			return Err(PlanError::UnsupportedStatement(format!(
				"an index on a prefix of the column '{}' is not supported",
				part.column
			)));
		}
		if part.descending {
			if fulltext {
				return Err(PlanError::fulltext_index_order());
			}
			return Err(PlanError::UnsupportedStatement(format!(
				"a descending index column ('{}') is not supported",
				part.column
			)));
		}
		if fulltext {
			check_declared_fulltext_column(catalog, table, &part.column)?;
		}
		if spatial {
			check_declared_spatial_column(catalog, table, &part.column)?;
		}
		if columns.iter().any(|seen| seen.eq_ignore_ascii_case(&part.column)) {
			return Err(PlanError::Custom(format!("Duplicate column name '{}'", part.column)));
		}
		columns.push(part.column.as_str());
	}
	let name = match (&index.name, columns.first()) {
		(Some(name), _) => {
			check_client_index_name(table, name, None::<&[String]>)?;
			name.clone()
		}
		(None, Some(first)) => {
			let mut taken: Vec<String> = catalog
				.constraint_tables()
				.into_iter()
				.find(|listed| listed.name == table)
				.map(|listed| {
					listed
						.indexes
						.iter()
						.map(|index| index.name.to_lowercase())
						.chain(listed.spatial_indexes.iter().map(|index| index.name.to_lowercase()))
						.collect()
				})
				.unwrap_or_default();
			if fulltext {
				taken.extend(
					catalog
						.fulltext_indexes(None, table)
						.into_iter()
						.map(|index| index.name.to_lowercase()),
				);
			}
			generated_index_name(first, |candidate| {
				candidate.eq_ignore_ascii_case("primary")
					|| taken.contains(&candidate.to_lowercase())
			})
		}
		(None, None) => return Err(PlanError::Custom("An index needs a column".into())),
	};
	if fulltext {
		return Ok(vec![
			fulltext_analyzer(),
			fulltext_index(table, &name, &columns, &DefineKind::Default),
		]);
	}
	let record_id_col = catalog.record_id_column(None, table);
	if spatial {
		return Ok(vec![spatial_index(
			table,
			&name,
			columns[0],
			record_id_col.as_deref(),
			&DefineKind::Default,
		)]);
	}
	Ok(vec![Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(name)),
		what: Expr::Table(TableName::from(table)),
		cols: columns
			.iter()
			.map(|column| {
				let stored =
					if record_id_col.as_deref().is_some_and(|pk| pk.eq_ignore_ascii_case(column)) {
						"id"
					} else {
						*column
					};
				Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))]))
			})
			.collect(),
		index: Index::Idx,
		kind: DefineKind::Default,
		..Default::default()
	})))])
}

/// The statement that makes `column` of `table` `NOT NULL` for a primary key over it: a column that
/// holds `NULL` is refused with `null_message`, and the writes after it are checked by the
/// assertion `CREATE TABLE` gives a column of a primary key. Nothing for a column whose type
/// refuses `NULL`, one whose assertion states more than that, one that holds a foreign key (a link
/// column keeps what its key states), or one the catalog does not describe.
///
/// A column of a domain gets the statement whatever the domain says of `NULL`: the domain decides
/// whether the column takes `NULL` only for as long as it is not altered, and the key must refuse
/// `NULL` after an `ALTER DOMAIN ... DROP NOT NULL` too.
fn primary_key_column_not_null(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
	null_message: &str,
	narrow_kind: bool,
) -> Result<Option<Expr>, PlanError> {
	if catalog.link_table(None, table, column).is_some() {
		return Ok(None);
	}
	let Some(shape) = engine_column_shape(catalog, table, column) else {
		// A catalog that has not described the table yet is asked again once it has, which
		// asking whether it defers its checks records.
		catalog.defers_schema_checks();
		return Ok(None);
	};
	if shape.assert != ColumnAssert::None
		|| shape
			.kind
			.as_ref()
			.is_some_and(|kind| !kind_admits_none(kind) && !names_domain(kind, catalog))
	{
		return Ok(None);
	}
	let rid = catalog.record_id_column(None, table);
	let stored = stored_field_name(column, rid.as_deref());
	let mut field = alter_column(table, stored);
	if narrow_kind
		&& let Some(kind) = &shape.kind
		&& !names_domain(kind, catalog)
	{
		let non_null = strip_null_members(kind);
		let indexed = listed_table(catalog, None, table).is_some_and(|listed| {
			listed.indexes.iter().any(|idx| idx.columns.iter().any(|c| c == column || c == stored))
		});
		if non_null != *kind && !indexed {
			field.migrate = Some(MigrateClause {
				name: next_sql_migration_name("pk", column),
				using: Expr::Param(Param::from(Strand::from("value"))),
				fallback: Some(migration_fallback_for_kind(&non_null, catalog)),
			});
			field.kind = AlterKind::Set(non_null);
		}
	}
	field.assert = AlterKind::Set(not_null_assertion());
	Ok(Some(atomically(vec![null_rows_guard(table, stored, null_message), alter_field(field)])))
}

/// [`primary_key_column_not_null`] as MySQL words the refusal of a column that holds `NULL`.
fn mysql_primary_key_column_not_null(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
) -> Result<Option<Expr>, PlanError> {
	primary_key_column_not_null(catalog, table, column, "Invalid use of NULL value", true)
}

/// [`primary_key_column_not_null`] as PostgreSQL words the refusal of a column that holds `NULL`.
fn pgsql_primary_key_column_not_null(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
) -> Result<Option<Expr>, PlanError> {
	primary_key_column_not_null(
		catalog,
		table,
		column,
		&format!("column \"{column}\" of relation \"{table}\" contains null values"),
		false,
	)
}

/// Lower a MySQL `ALTER TABLE` statement into SurrealDB expressions.
///
/// `ADD PRIMARY KEY` defines the index, named as the primary key of a `CREATE TABLE` over the same
/// columns is ([`primary_key_index_name`]), so that a listing of keys reads it as `PRIMARY`, and
/// makes the columns it covers `NOT NULL` ([`mysql_primary_key_column_not_null`]); an added
/// key's columns are not matched to the table's own. `DROP PRIMARY KEY` is refused: the index to
/// remove is named after the columns of the key, which the statement does not give. The name
/// of an added `UNIQUE` key is checked as the name of a `CREATE TABLE` key is
/// ([`check_client_index_name`]), and a key that has none is named as a `CREATE TABLE`'s is
/// ([`unique_index_name`]).
pub fn lower_mysql_alter_table(alter: &MyAlterTableStmt) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_alter_table_with(alter, &EmptyCatalog)
}

/// Lower a MySQL `ALTER TABLE` statement into SurrealDB expressions against `catalog`, which says
/// which tables and columns exist and which columns have foreign keys. An action reads what the
/// actions before it in the statement declare.
pub fn lower_mysql_alter_table_with(
	alter: &MyAlterTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	refuse_empty_mysql_column_names(alter.actions.iter().filter_map(defined_mysql_column_name))?;
	let (_, mut tbl_name_str) =
		crate::namespace::resolve_mysql_table_name(&alter.table.parts, Some(catalog))?;

	// A definition of a field or an index defines the table it names, so the statement checks
	// first that the table exists. The foreign key actions read the table from the catalog.
	let mut exprs = Vec::new();
	if !alter.actions.iter().all(is_foreign_key_action) {
		exprs.push(table_must_exist(tbl_name_str.as_str()));
	}
	let mut staged = StagedCatalog::new(catalog);

	for action in &alter.actions {
		let staged_from = exprs.len();
		let tbl_name = tbl_name_str.as_str();
		match action {
			MyAlterTableAction::AddColumn(col) => {
				let (field_exprs, meta) = mysql_alter_column_field(
					&staged,
					tbl_name,
					&col.name,
					col,
					DefineKind::Default,
				)?;
				exprs.extend(field_exprs);
				exprs.extend(meta);
				exprs.extend(mysql_alter_column_unique(&staged, tbl_name, col)?);
				if let Some((chk_name, chk_expr)) = &col.check {
					let taken: Vec<String> = staged
						.constraint_tables()
						.into_iter()
						.find(|t| t.name == tbl_name)
						.map(|t| t.checks.into_iter().map(|c| c.name).collect())
						.unwrap_or_default();
					let lowered =
						check::lower_mysql_check(tbl_name, chk_name.as_deref(), chk_expr, &taken)?;
					exprs.push(atomically(vec![
						check::validate_mysql_rows(tbl_name, &lowered),
						check::define_mysql_event(tbl_name, &lowered, false),
						check::put_row(tbl_name, &lowered),
					]));
				}
				if let Some(mut cols) = staged.positional_columns(None, tbl_name)
					&& !cols.iter().any(|c| c.eq_ignore_ascii_case(&col.name))
				{
					cols.push(col.name.clone());
					exprs.push(metadata::put(
						&metadata::Key::column_order(tbl_name),
						&metadata::Row::ColumnOrder {
							columns: cols,
						},
					));
				}
			}
			MyAlterTableAction::DropColumn {
				name,
			} => {
				if staged
					.record_id_column(None, tbl_name)
					.as_deref()
					.is_some_and(|pk| pk.eq_ignore_ascii_case(name))
				{
					return Err(PlanError::UnsupportedStatement(format!(
						"ALTER TABLE ... DROP COLUMN '{name}': cannot drop the record-id \
						 primary key column of '{tbl_name}'"
					)));
				}
				exprs.extend(lower_column_change(
					&staged,
					Dialect::MySql,
					tbl_name,
					name,
					ColumnChange::Drop,
				)?);
				let rem = RemoveFieldStatement {
					name: Expr::Idiom(Idiom::field(name.as_str())),
					table_name: Expr::Table(TableName::from(tbl_name)),
					if_exists: false,
				};
				exprs.push(Expr::Remove(Box::new(RemoveStatement::Field(rem))));
				if let Some(mut cols) = staged.positional_columns(None, tbl_name) {
					let before_len = cols.len();
					cols.retain(|c| !c.eq_ignore_ascii_case(name));
					if cols.len() != before_len {
						exprs.push(metadata::put(
							&metadata::Key::column_order(tbl_name),
							&metadata::Row::ColumnOrder {
								columns: cols,
							},
						));
					}
				}
			}
			MyAlterTableAction::ModifyColumn(col) => {
				exprs.extend(lower_column_change(
					&staged,
					Dialect::MySql,
					tbl_name,
					&col.name,
					ColumnChange::Retype(family_of(&map_mysql_type(&col.data_type))),
				)?);
				let rid = staged.record_id_column(None, tbl_name);
				let stored = stored_field_name(&col.name, rid.as_deref());
				exprs.push(column_must_exist(tbl_name, stored));
				let mut stored_col = col.clone();
				stored.clone_into(&mut stored_col.name);
				let (field_exprs, meta) = mysql_alter_column_field(
					&staged,
					tbl_name,
					&col.name,
					&stored_col,
					DefineKind::Overwrite,
				)?;
				exprs.extend(field_exprs);
				exprs.extend(meta);
				exprs.extend(mysql_alter_column_unique(&staged, tbl_name, col)?);
			}
			MyAlterTableAction::ChangeColumn {
				old_name,
				new_def,
			} => {
				if !old_name.eq_ignore_ascii_case(&new_def.name) {
					exprs.extend(rename_column::lower_mysql_rename_column(
						&staged,
						tbl_name,
						old_name,
						&new_def.name,
						Some(new_def),
					)?);
				} else {
					exprs.extend(lower_column_change(
						&staged,
						Dialect::MySql,
						tbl_name,
						&new_def.name,
						ColumnChange::Retype(family_of(&map_mysql_type(&new_def.data_type))),
					)?);
					let rid = staged.record_id_column(None, tbl_name);
					let stored = stored_field_name(&new_def.name, rid.as_deref());
					exprs.push(column_must_exist(tbl_name, stored));
					let mut stored_col = new_def.clone();
					stored.clone_into(&mut stored_col.name);
					let (field_exprs, meta) = mysql_alter_column_field(
						&staged,
						tbl_name,
						&new_def.name,
						&stored_col,
						DefineKind::Overwrite,
					)?;
					exprs.extend(field_exprs);
					exprs.extend(meta);
					exprs.extend(mysql_alter_column_unique(&staged, tbl_name, new_def)?);
				}
			}
			MyAlterTableAction::RenameColumn {
				old_name,
				new_name,
			} => {
				exprs.extend(rename_column::lower_mysql_rename_column(
					&staged, tbl_name, old_name, new_name, None,
				)?);
			}
			MyAlterTableAction::AddIndex(index) => {
				exprs.extend(lower_mysql_add_index(&staged, tbl_name, index)?);
			}
			MyAlterTableAction::AddConstraint(c) => match c {
				MyTableConstraint::PrimaryKey {
					columns,
					..
				} => {
					// The columns of a primary key are `NOT NULL`, as `CREATE TABLE` makes them.
					for column in columns {
						exprs.extend(mysql_primary_key_column_not_null(&staged, tbl_name, column)?);
					}
					let rid = staged.record_id_column(None, tbl_name);
					let idx = DefineIndexStatement {
						name: Expr::Idiom(Idiom::field(primary_key_index_name(tbl_name, columns))),
						what: Expr::Table(TableName::from(tbl_name)),
						cols: columns
							.iter()
							.map(|col| {
								let stored = stored_field_name(col.as_str(), rid.as_deref());
								Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))]))
							})
							.collect(),
						index: Index::Uniq {
							nulls_not_distinct: false,
						},
						kind: DefineKind::Default,
						..Default::default()
					};
					exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				}
				MyTableConstraint::Unique {
					name,
					columns,
					..
				} => {
					let record_id_col = staged.record_id_column(None, tbl_name);
					let idx_name = match name {
						Some(name) => {
							check_client_index_name(tbl_name, name, Some(columns.as_slice()))?;
							name.clone()
						}
						None => unique_index_name(tbl_name, columns),
					};
					let idx = DefineIndexStatement {
						name: Expr::Idiom(Idiom::field(idx_name)),
						what: Expr::Table(TableName::from(tbl_name)),
						cols: columns
							.iter()
							.map(|col| {
								let stored = if record_id_col
									.as_deref()
									.is_some_and(|pk| pk.eq_ignore_ascii_case(col))
								{
									"id"
								} else {
									col.as_str()
								};
								Expr::Idiom(Idiom(vec![Part::Field(Strand::from(stored))]))
							})
							.collect(),
						index: Index::Uniq {
							nulls_not_distinct: false,
						},
						kind: DefineKind::Default,
						..Default::default()
					};
					exprs.push(Expr::Define(Box::new(DefineStatement::Index(idx))));
				}
				MyTableConstraint::ForeignKey {
					..
				} => {
					exprs.extend(lower_mysql_add_foreign_key(&staged, tbl_name, c)?);
				}
				MyTableConstraint::Check {
					name,
					expr,
					..
				} => {
					let taken: Vec<String> = staged
						.constraint_tables()
						.into_iter()
						.find(|t| t.name == tbl_name)
						.map(|t| t.checks.into_iter().map(|c| c.name).collect())
						.unwrap_or_default();
					let lowered =
						check::lower_mysql_check(tbl_name, name.as_deref(), expr, &taken)?;
					exprs.push(atomically(vec![
						check::validate_mysql_rows(tbl_name, &lowered),
						check::define_mysql_event(tbl_name, &lowered, false),
						check::put_row(tbl_name, &lowered),
					]));
				}
			},
			MyAlterTableAction::DropForeignKey {
				name,
			} => {
				exprs.extend(lower_mysql_drop_foreign_key(&staged, tbl_name, name)?);
			}
			MyAlterTableAction::DropConstraint {
				name,
			} => {
				exprs.extend(lower_mysql_drop_constraint(&staged, tbl_name, name)?);
			}
			MyAlterTableAction::DropCheck {
				name,
			} => {
				let listed = staged.constraint_tables().into_iter().find(|t| t.name == tbl_name);
				if let Some(table) = listed {
					let Some(found) =
						table.checks.iter().find(|c| c.name.eq_ignore_ascii_case(name))
					else {
						return Err(PlanError::WrongObjectType(format!(
							"Constraint '{name}' does not exist."
						)));
					};
					exprs.push(check::remove_event(tbl_name, &found.name, false));
				} else {
					exprs.push(check::remove_event(tbl_name, name, false));
				}
			}
			MyAlterTableAction::TableComment(comment) => {
				exprs.push(Expr::Alter(Box::new(AlterStatement::Table(AlterTableStatement {
					name: Expr::Table(TableName::from(tbl_name)),
					if_exists: false,
					schemafull: AlterKind::None,
					permissions: None,
					changefeed: AlterKind::None,
					comment: if comment.is_empty() {
						AlterKind::Drop
					} else {
						AlterKind::Set(comment.clone())
					},
					compact: false,
					kind: None,
					inline_edges_cap: AlterKind::None,
					inline_refs_cap: AlterKind::None,
					migrate: None,
				}))));
			}
			MyAlterTableAction::AutoIncrement(target) => {
				let min_next = i64::try_from((*target).max(1)).map_err(|_| {
					PlanError::InvalidParameterValue(format!(
						"AUTO_INCREMENT = {target} exceeds signed 64-bit integer range"
					))
				})?;
				let auto_seq = listed_table(&staged, None, tbl_name)
					.and_then(|t| t.columns.into_iter().find_map(|c| c.sequence));
				if let Some(seq_name) = auto_seq {
					exprs.push(Expr::FunctionCall(Box::new(FunctionCall {
						receiver: Function::Normal("sequence::advance_at_least".to_string()),
						arguments: vec![
							Expr::Literal(Literal::String(Strand::from(seq_name.as_str()))),
							Expr::Literal(Literal::Integer(min_next)),
						],
					})));
				}
			}
			MyAlterTableAction::DropPrimaryKey => {
				if let Some(listed) = listed_table(&staged, None, tbl_name) {
					if let Some(pk_idx) = listed.indexes.iter().find(|idx| {
						surrealdb_mysql::index_names::is_primary_key_index(
							tbl_name,
							&idx.name,
							idx.unique,
							&idx.columns,
						)
					}) {
						check_index_kept(&staged, Dialect::MySql, tbl_name, &pk_idx.name, None)?;
						exprs.push(drop_index_definition(&staged, tbl_name, &pk_idx.name));
					} else if listed.record_id_column.is_some()
						|| listed.columns.iter().any(|c| c.name == "id")
					{
						return Err(PlanError::UnsupportedStatement(format!(
							"DROP PRIMARY KEY: the primary key of '{tbl_name}' is its record id, \
							 which cannot be dropped"
						)));
					} else {
						return Err(PlanError::UndefinedConstraint {
							constraint: "PRIMARY".to_owned(),
							table: tbl_name.to_owned(),
						});
					}
				} else {
					return Err(PlanError::UnsupportedStatement(
						"DROP PRIMARY KEY: the index of the primary key is named after the columns \
						 it covers, which the statement does not give"
							.into(),
					));
				}
			}
			MyAlterTableAction::DropIndex {
				name,
			} => {
				check_index_kept(&staged, Dialect::MySql, tbl_name, name, None)?;
				exprs.push(drop_index_definition(&staged, tbl_name, name));
			}
			MyAlterTableAction::RenameTable {
				new_name,
			} => {
				let (rename_exprs, resolved_new) =
					rename_table::lower_mysql_rename_table(&staged, tbl_name, new_name)?;
				exprs.extend(rename_exprs);
				tbl_name_str = resolved_new;
			}
		}
		staged.stage(&exprs[staged_from..]);
	}

	Ok(exprs)
}

/// The parts of the name of each table that the MySQL statement `stmt` alters, indexes, views or
/// drops, as written (`t`, or `db.t`): the table of an `ALTER TABLE`, `CREATE INDEX` or
/// `DROP INDEX`, the view of a `CREATE VIEW` and its source table, and the views of a `DROP VIEW`.
/// A caller that knows the database of the connection refuses a name that qualifies another one.
pub fn mysql_view_and_index_table_names(stmt: &MyStatement) -> Vec<&[String]> {
	match stmt {
		MyStatement::AlterTable(s) => {
			let mut names = vec![s.table.parts.as_slice()];
			for action in &s.actions {
				if let MyAlterTableAction::RenameTable {
					new_name,
				} = action
				{
					names.push(new_name.parts.as_slice());
				}
			}
			names
		}
		MyStatement::CreateIndex(s) => vec![&s.table.parts],
		MyStatement::DropIndex(s) => vec![&s.table.parts],
		MyStatement::CreateView(s) => {
			let mut names = vec![s.name.parts.as_slice()];
			if let Some(MyTableRef::Table {
				name,
				..
			}) = &s.query.from
			{
				names.push(&name.parts);
			}
			names
		}
		MyStatement::DropView(s) => s.names.iter().map(|name| name.parts.as_slice()).collect(),
		MyStatement::RenameTable {
			pairs,
			..
		} => pairs
			.iter()
			.flat_map(|(old, new)| [old.parts.as_slice(), new.parts.as_slice()])
			.collect(),
		MyStatement::Select(_)
		| MyStatement::Insert(_)
		| MyStatement::Update(_)
		| MyStatement::Delete(_)
		| MyStatement::Replace(_)
		| MyStatement::Truncate(_)
		| MyStatement::CreateTable(_)
		| MyStatement::DropTable(_)
		| MyStatement::CreateDatabase(_)
		| MyStatement::DropDatabase(_)
		| MyStatement::CreateUser(_)
		| MyStatement::DropUser(_)
		| MyStatement::Grant(_)
		| MyStatement::Revoke(_)
		| MyStatement::LockTables(_)
		| MyStatement::UnlockTables(_)
		| MyStatement::Prepare(_)
		| MyStatement::Execute(_)
		| MyStatement::Deallocate(_)
		| MyStatement::Use(_)
		| MyStatement::Set(_)
		| MyStatement::Show(_)
		| MyStatement::Describe(_)
		| MyStatement::Explain(_)
		| MyStatement::Transaction(_) => Vec::new(),
	}
}

/// Lower a MySQL DDL statement.
///
/// Returns the definitions it runs, one expression each, in the order they run.
#[cfg(test)]
pub(crate) fn lower_mysql_ddl_definitions(stmt: &MyStatement) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_ddl_definitions_with(stmt, &EmptyCatalog)
}

/// Lower a MySQL DDL statement against `catalog`; see [`lower_mysql_ddl_definitions`].
pub(crate) fn lower_mysql_ddl_definitions_with(
	stmt: &MyStatement,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	match stmt {
		MyStatement::CreateTable(s) => lower_mysql_create_table_with(s, catalog),
		MyStatement::DropTable(s) => lower_mysql_drop_table_with(s, catalog),
		MyStatement::CreateIndex(s) => lower_mysql_create_index_with(s, catalog),
		MyStatement::DropIndex(s) => lower_mysql_drop_index_with(s, catalog),
		MyStatement::CreateView(s) => lower_mysql_create_view(s, catalog),
		MyStatement::DropView(s) => lower_mysql_drop_view(s, catalog),
		MyStatement::AlterTable(s) => lower_mysql_alter_table_with(s, catalog),
		MyStatement::CreateDatabase(s) => lower_mysql_create_database(s),
		MyStatement::DropDatabase(s) => lower_mysql_drop_database(s),
		MyStatement::RenameTable {
			pairs,
			..
		} => rename_table::lower_mysql_rename_tables(catalog, pairs),
		MyStatement::Grant(s) => security::lower_mysql_grant(s, catalog),
		MyStatement::Revoke(s) => security::lower_mysql_revoke(s, catalog),
		MyStatement::Select(_)
		| MyStatement::Insert(_)
		| MyStatement::Update(_)
		| MyStatement::Delete(_)
		| MyStatement::Replace(_)
		| MyStatement::Truncate(_)
		| MyStatement::CreateUser(_)
		| MyStatement::DropUser(_)
		| MyStatement::LockTables(_)
		| MyStatement::UnlockTables(_)
		| MyStatement::Prepare(_)
		| MyStatement::Execute(_)
		| MyStatement::Deallocate(_)
		| MyStatement::Use(_)
		| MyStatement::Set(_)
		| MyStatement::Show(_)
		| MyStatement::Describe(_)
		| MyStatement::Explain(_)
		| MyStatement::Transaction(_) => {
			Err(PlanError::unsupported(format!("MySQL statement not recognized as DDL: {stmt:?}")))
		}
	}
}

/// Lower a PostgreSQL DDL statement into the expression that answers it.
///
/// The result holds exactly one expression, so a caller that runs every returned expression as a
/// statement of its own answers the one SQL statement once. A statement that lowers to several
/// definitions (a table with its fields and indexes, an `ALTER TABLE` with several actions, a
/// `DROP` of several tables) lowers to a block of them: a definition that fails fails the
/// statement as a whole, and none of its definitions is committed.
pub fn lower_pgsql_ddl(stmt: &PgStatement) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_ddl_with(stmt, &EmptyCatalog)
}

/// Lower a PostgreSQL DDL statement against `catalog` into the expression that answers it, as
/// [`lower_pgsql_ddl`] does; `ALTER TABLE` reads `catalog` for the constraints of the table.
pub fn lower_pgsql_ddl_with(
	stmt: &PgStatement,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_ddl_definitions_with(stmt, catalog)
		.map(|definitions| vec![one_statement(metadata_rows::settle(definitions, catalog))])
}

/// Lower a PostgreSQL DDL statement as [`lower_pgsql_ddl`] does, unless the lowering depends on
/// whether the table of the metadata rows is there, which only the schema says as the statement
/// runs: such a statement is `None`, and a plan made without the schema would hold what the
/// lowering does when it does not know.
pub fn lower_pgsql_ddl_standing(stmt: &PgStatement) -> Result<Option<Vec<Expr>>, PlanError> {
	struct Asking(std::sync::atomic::AtomicBool);

	impl BinderCatalog for Asking {
		fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
			EmptyCatalog.get_table(schema, name)
		}

		fn schemas(&self) -> Vec<String> {
			self.0.store(true, std::sync::atomic::Ordering::Relaxed);
			Vec::new()
		}

		fn roles(&self) -> Vec<crate::catalog::RoleInfo> {
			self.0.store(true, std::sync::atomic::Ordering::Relaxed);
			Vec::new()
		}

		fn metadata_table(&self) -> Option<bool> {
			self.0.store(true, std::sync::atomic::Ordering::Relaxed);
			None
		}
	}

	let asking = Asking(std::sync::atomic::AtomicBool::new(false));
	match lower_pgsql_ddl_with(stmt, &asking) {
		Ok(exprs) => Ok((!asking.0.load(std::sync::atomic::Ordering::Relaxed)).then_some(exprs)),
		Err(_) if asking.0.load(std::sync::atomic::Ordering::Relaxed) => Ok(None),
		Err(err) => Err(err),
	}
}

/// Lower a PostgreSQL DDL statement as [`lower_pgsql_ddl`] does, where `dimensions` says how many
/// dimensions a vector column has, which an `hnsw` index needs.
pub fn lower_pgsql_ddl_over(
	stmt: &PgStatement,
	dimensions: VectorDimensions<'_>,
) -> Result<Vec<Expr>, PlanError> {
	lower_pgsql_ddl_definitions_over(stmt, &EmptyCatalog, dimensions)
		.map(|definitions| vec![one_statement(metadata_rows::settle(definitions, &EmptyCatalog))])
}

/// Lower a MySQL DDL statement into the expression that answers it.
///
/// The result holds exactly one expression, as [`lower_pgsql_ddl`] does, and a statement that
/// lowers to several definitions (a table with its fields and indexes, several tables dropped at
/// once) lowers to a block of them with the same all-or-nothing outcome.
pub fn lower_mysql_ddl(stmt: &MyStatement) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_ddl_with(stmt, &EmptyCatalog)
}

/// Lower a MySQL DDL statement against `catalog` into the expression that answers it, as
/// [`lower_mysql_ddl`] does; `CREATE TABLE` and `ALTER TABLE` read `catalog` for the tables and
/// foreign keys of the database.
pub fn lower_mysql_ddl_with(
	stmt: &MyStatement,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	lower_mysql_ddl_definitions_with(stmt, catalog)
		.map(|definitions| vec![one_statement(metadata_rows::settle(definitions, catalog))])
}

/// Map a binder `SqlType` to the SurrealDB storage `Kind` used for inferred CTAS / LIKE columns.
fn sql_type_to_kind(ty: crate::SqlType) -> Kind {
	match ty {
		crate::SqlType::Bool => Kind::Bool,
		crate::SqlType::Int2 => Kind::I16,
		crate::SqlType::Int4 => Kind::I32,
		crate::SqlType::Int8 => Kind::Int,
		crate::SqlType::UInt8 => Kind::U64,
		crate::SqlType::Float4 => Kind::F32,
		crate::SqlType::Float8 => Kind::Float,
		crate::SqlType::Numeric | crate::SqlType::Money => Kind::Decimal,
		crate::SqlType::Text
		| crate::SqlType::Varchar
		| crate::SqlType::Char
		| crate::SqlType::Bpchar
		| crate::SqlType::Name
		| crate::SqlType::Inet
		| crate::SqlType::Cidr
		| crate::SqlType::MacAddr
		| crate::SqlType::MacAddr8
		| crate::SqlType::Bit
		| crate::SqlType::Varbit => Kind::String,
		crate::SqlType::Bytea => Kind::Bytes,
		crate::SqlType::Date => Kind::Date,
		crate::SqlType::Time | crate::SqlType::Timetz => Kind::Time,
		crate::SqlType::Timestamp => Kind::Timestamp,
		crate::SqlType::TimestampTz => Kind::Datetime,
		crate::SqlType::Interval => Kind::Interval,
		crate::SqlType::Uuid => Kind::Uuid,
		crate::SqlType::Json => Kind::Any,
		crate::SqlType::Array(elem) => Kind::Array(Box::new(sql_type_to_kind(*elem)), None),
		crate::SqlType::Vector => Kind::Array(Box::new(Kind::Float), None),
		crate::SqlType::Oid | crate::SqlType::Regclass => Kind::U32,
		crate::SqlType::PgLsn | crate::SqlType::MySqlBit(_) => Kind::U64,
		crate::SqlType::Year => Kind::U16,
		crate::SqlType::Range(_) => Kind::Range,
		crate::SqlType::Multirange(_) => Kind::Array(Box::new(Kind::Range), None),
		crate::SqlType::Unknown
		| crate::SqlType::Record
		| crate::SqlType::Int2Vector
		| crate::SqlType::OidVector
		| crate::SqlType::Point
		| crate::SqlType::Lseg
		| crate::SqlType::Path
		| crate::SqlType::PgBox
		| crate::SqlType::Polygon
		| crate::SqlType::Line
		| crate::SqlType::Circle
		| crate::SqlType::Geometry(_) => Kind::Any,
	}
}

/// Map a binder `SqlType` to a declared SQL type string for PostgreSQL or MySQL.
fn sql_type_to_declared(ty: crate::SqlType, dialect: SqlTypeDialect) -> Option<SqlType> {
	let text = match dialect {
		SqlTypeDialect::PostgreSql => match ty {
			crate::SqlType::Bool => "boolean",
			crate::SqlType::Int2 => "smallint",
			crate::SqlType::Int4 => "integer",
			crate::SqlType::Int8 => "bigint",
			crate::SqlType::Float4 => "real",
			crate::SqlType::Float8 => "double precision",
			crate::SqlType::Numeric | crate::SqlType::UInt8 => "numeric",
			crate::SqlType::Money => "money",
			crate::SqlType::Text
			| crate::SqlType::Varchar
			| crate::SqlType::Char
			| crate::SqlType::Bpchar
			| crate::SqlType::Name => "text",
			crate::SqlType::Bytea => "bytea",
			crate::SqlType::Date => "date",
			crate::SqlType::Time => "time without time zone",
			crate::SqlType::Timetz => "time with time zone",
			crate::SqlType::Timestamp => "timestamp without time zone",
			crate::SqlType::TimestampTz => "timestamp with time zone",
			crate::SqlType::Interval => "interval",
			crate::SqlType::Uuid => "uuid",
			crate::SqlType::Json => "jsonb",
			crate::SqlType::Inet => "inet",
			crate::SqlType::Cidr => "cidr",
			crate::SqlType::MacAddr => "macaddr",
			crate::SqlType::MacAddr8 => "macaddr8",
			crate::SqlType::Bit => "bit",
			crate::SqlType::Varbit => "bit varying",
			crate::SqlType::Oid
			| crate::SqlType::Regclass
			| crate::SqlType::Record
			| crate::SqlType::Int2Vector
			| crate::SqlType::OidVector
			| crate::SqlType::PgLsn
			| crate::SqlType::Point
			| crate::SqlType::Lseg
			| crate::SqlType::Path
			| crate::SqlType::PgBox
			| crate::SqlType::Polygon
			| crate::SqlType::Line
			| crate::SqlType::Circle
			| crate::SqlType::Array(_)
			| crate::SqlType::Vector
			| crate::SqlType::Range(_)
			| crate::SqlType::Multirange(_)
			| crate::SqlType::Year
			| crate::SqlType::MySqlBit(_)
			| crate::SqlType::Geometry(_)
			| crate::SqlType::Unknown => return None,
		},
		SqlTypeDialect::MySql => match ty {
			crate::SqlType::Bool => "tinyint(1)",
			crate::SqlType::Int2 => "smallint",
			crate::SqlType::Int4 => "int",
			crate::SqlType::Int8 => "bigint",
			crate::SqlType::UInt8 => "bigint unsigned",
			crate::SqlType::Float4 => "float",
			crate::SqlType::Float8 => "double",
			crate::SqlType::Numeric | crate::SqlType::Money => "decimal(65,30)",
			crate::SqlType::Text
			| crate::SqlType::Varchar
			| crate::SqlType::Char
			| crate::SqlType::Bpchar
			| crate::SqlType::Name => "text",
			crate::SqlType::Bytea => "blob",
			crate::SqlType::Date => "date",
			crate::SqlType::Time | crate::SqlType::Timetz | crate::SqlType::Interval => "time",
			crate::SqlType::Timestamp | crate::SqlType::TimestampTz => "datetime",
			crate::SqlType::Uuid => "char(36)",
			crate::SqlType::Json => "json",
			crate::SqlType::Year => "year",
			crate::SqlType::Inet
			| crate::SqlType::Cidr
			| crate::SqlType::MacAddr
			| crate::SqlType::MacAddr8
			| crate::SqlType::Bit
			| crate::SqlType::Varbit
			| crate::SqlType::Oid
			| crate::SqlType::Regclass
			| crate::SqlType::Record
			| crate::SqlType::Int2Vector
			| crate::SqlType::OidVector
			| crate::SqlType::PgLsn
			| crate::SqlType::Point
			| crate::SqlType::Lseg
			| crate::SqlType::Path
			| crate::SqlType::PgBox
			| crate::SqlType::Polygon
			| crate::SqlType::Line
			| crate::SqlType::Circle
			| crate::SqlType::Array(_)
			| crate::SqlType::Vector
			| crate::SqlType::Range(_)
			| crate::SqlType::Multirange(_)
			| crate::SqlType::MySqlBit(_)
			| crate::SqlType::Geometry(_)
			| crate::SqlType::Unknown => return None,
		},
		SqlTypeDialect::DynamoDb => return None,
	};
	Some(SqlType {
		dialect,
		text: text.to_owned(),
	})
}

struct CtasDefinitions {
	exprs: Vec<Expr>,
	mapping: Vec<(String, String)>,
	dynamic: bool,
}

/// Build the DDL definitions (`DEFINE TABLE` + `DEFINE FIELD`s) and resolved column mappings
/// `(output_col_name, source_row_key)` for a `CREATE TABLE ... AS SELECT` statement.
fn ctas_definitions(
	tbl_name: &str,
	if_not_exists: bool,
	explicit_columns: &[String],
	comment: Option<&str>,
	desc: &crate::descriptor::ResultDescriptor,
	dialect: SqlTypeDialect,
	catalog: &dyn BinderCatalog,
) -> Result<CtasDefinitions, PlanError> {
	let has_dynamic = desc.columns.iter().any(|c| c.dynamic);
	let mut exprs = Vec::new();
	let table_def = DefineTableStatement {
		name: Expr::Table(TableName::from(tbl_name)),
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		full: !has_dynamic,
		table_type: TableType::Normal,
		comment: comment.filter(|c| !c.is_empty()).map_or(Expr::Literal(Literal::None), |c| {
			Expr::Literal(Literal::String(Strand::from(c)))
		}),
		..Default::default()
	};
	exprs.push(Expr::Define(Box::new(DefineStatement::Table(table_def))));
	if has_dynamic {
		return Ok(CtasDefinitions {
			exprs,
			mapping: Vec::new(),
			dynamic: true,
		});
	}
	if explicit_columns.len() > desc.columns.len() {
		return Err(PlanError::Custom(
			"CREATE TABLE specifies more column names than columns".to_owned(),
		));
	}
	let mut mapping = Vec::with_capacity(desc.columns.len());
	for (i, col) in desc.columns.iter().enumerate() {
		let col_name = explicit_columns.get(i).cloned().unwrap_or_else(|| {
			if col.name.is_empty() || col.name == "?column?" {
				format!("column{}", i + 1)
			} else {
				col.name.clone()
			}
		});
		let src_key = col.key.clone().unwrap_or_else(|| col.name.clone());
		mapping.push((col_name.clone(), src_key));
		let base_kind = sql_type_to_kind(col.ty);
		let field_kind = if col_name == "id" {
			key_column_kind("id", base_kind)
		} else if matches!(base_kind, Kind::Any) {
			Kind::Any
		} else {
			Kind::either(vec![Kind::None, Kind::Null, base_kind])
		};
		let field_def = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(col_name.as_str())),
			what: Expr::Table(TableName::from(tbl_name)),
			flexible: holds_object(&field_kind),
			field_kind: Some(field_kind),
			kind: if if_not_exists {
				DefineKind::IfNotExists
			} else {
				DefineKind::Default
			},
			sql_type: sql_type_to_declared(col.ty, dialect),
			..Default::default()
		};
		exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field_def)))));
	}
	let column_order: Vec<String> = mapping.iter().map(|(dst, _)| dst.clone()).collect();
	emit_column_order(&mut exprs, tbl_name, column_order, if_not_exists, catalog);
	Ok(CtasDefinitions {
		exprs,
		mapping,
		dynamic: false,
	})
}

/// Build the single `LogicalOp` that defines the CTAS table and populates it from `select_plan`.
fn build_ctas_plan(
	tbl_name: &str,
	settled_ddl: Vec<Expr>,
	mapping: &[(String, String)],
	dynamic: bool,
	select_plan: surrealdb_expr::expr::logical::LogicalOp,
) -> Result<surrealdb_expr::expr::logical::LogicalOp, PlanError> {
	use surrealdb_expr::expr::logical::LogicalOp;
	use surrealdb_expr::expr::statements::{InsertStatement, SelectStatement, SetStatement};
	const ROWS_VAR: &str = "__ctas_rows";

	let mut stmts = settled_ddl;
	let let_idx = stmts.len();
	stmts.push(Expr::Let(Box::new(SetStatement {
		name: Strand::from(ROWS_VAR),
		what: Expr::Literal(Literal::None),
		kind: None,
	})));
	let insert_source = if dynamic {
		Expr::Param(Param::from(Strand::from(ROWS_VAR)))
	} else {
		let fields = mapping
			.iter()
			.map(|(dst, src)| {
				Field::Single(Selector {
					expr: Expr::Idiom(Idiom::field(src.as_str())),
					alias: Some(Idiom::field(dst.as_str())),
				})
			})
			.collect();
		Expr::Select(Box::new(SelectStatement {
			fields: Fields::Select(fields),
			omit: Vec::new(),
			only: false,
			what: vec![Expr::Param(Param::from(Strand::from(ROWS_VAR)))],
			with: None,
			cond: None,
			split: None,
			group: None,
			order: None,
			limit: None,
			start: None,
			fetch: None,
			version: Expr::Literal(Literal::None),
			timeout: Expr::Literal(Literal::None),
			explain: None,
			tempfiles: false,
			for_update: false,
		}))
	};
	stmts.push(Expr::Insert(Box::new(InsertStatement {
		into: Some(Expr::Table(TableName::from(tbl_name))),
		data: Data::SingleExpression(insert_source),
		ignore: false,
		update: None,
		output: Some(Output::None),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	})));
	stmts.push(Expr::Literal(Literal::None));

	let mut plan = surrealdb_expr::expr::logical::lower(Expr::Block(Box::new(Block(stmts))))
		.map_err(|err| PlanError::Custom(err.to_string()))?;
	let LogicalOp::Sequence(sequence) = &mut plan else {
		return Err(PlanError::Custom("CTAS block did not lower to a sequence".to_owned()));
	};
	let Some(LogicalOp::Let(binding)) = sequence.stmts.get_mut(let_idx) else {
		return Err(PlanError::Custom("CTAS plan missing row binding".to_owned()));
	};
	*binding.value = select_plan;
	Ok(plan)
}

/// DDL-only lowering of PostgreSQL `CREATE TABLE ... AS SELECT` (definitions only, no populate).
fn lower_pgsql_create_table_as_ddl(
	ctas: &CreateTableAsStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if ctas.temporary {
		return Err(PlanError::UnsupportedStatement("TEMPORARY tables".into()));
	}
	let (_, tbl_name) =
		crate::namespace::resolve_pgsql_table_name(&ctas.name.parts, Some(catalog))?;
	if ctas.if_not_exists && matches!(catalog.relation(&tbl_name), Relation::Is(_)) {
		return Ok(Vec::new());
	}
	let policy = crate::DialectPolicy::postgres();
	let bound = crate::binder::pgsql::bind_top_select(&ctas.query, catalog, &policy)?;
	let desc = bound.describe(catalog, &policy);
	let CtasDefinitions {
		exprs: defs,
		..
	} = ctas_definitions(
		&tbl_name,
		ctas.if_not_exists,
		&ctas.columns,
		None,
		&desc,
		SqlTypeDialect::PostgreSql,
		catalog,
	)?;
	Ok(defs)
}

/// Lower a PostgreSQL `CREATE TABLE ... AS SELECT [WITH [NO] DATA]` into its staged DDL
/// expressions (for subsequent statements in a batch) and an optional single execution plan.
///
/// When `IF NOT EXISTS` hits an existing relation, returns `(vec![], None)`. When `WITH NO DATA`
/// is specified, returns `(settled_ddl, None)` so the caller executes the DDL alone.
pub fn lower_pgsql_create_table_as(
	ctas: &CreateTableAsStmt,
	catalog: &dyn BinderCatalog,
) -> Result<(Vec<Expr>, Option<surrealdb_expr::expr::logical::LogicalOp>), PlanError> {
	if ctas.temporary {
		return Err(PlanError::UnsupportedStatement("TEMPORARY tables".into()));
	}
	let (_, tbl_name) =
		crate::namespace::resolve_pgsql_table_name(&ctas.name.parts, Some(catalog))?;
	if ctas.if_not_exists && matches!(catalog.relation(&tbl_name), Relation::Is(_)) {
		return Ok((Vec::new(), None));
	}
	let policy = crate::DialectPolicy::postgres();
	let bound = crate::binder::pgsql::bind_top_select(&ctas.query, catalog, &policy)?;
	let desc = bound.describe(catalog, &policy);
	let CtasDefinitions {
		exprs: defs,
		mapping,
		dynamic,
	} = ctas_definitions(
		&tbl_name,
		ctas.if_not_exists,
		&ctas.columns,
		None,
		&desc,
		SqlTypeDialect::PostgreSql,
		catalog,
	)?;
	let settled = metadata_rows::settle(defs, catalog);
	if !ctas.with_data {
		return Ok((vec![one_statement(settled)], None));
	}
	let select_plan = crate::lower_bound_select(&bound, &policy)?;
	let plan = build_ctas_plan(&tbl_name, settled.clone(), &mapping, dynamic, select_plan)?;
	Ok((settled, Some(plan)))
}

/// Lower a PostgreSQL `CREATE MATERIALIZED VIEW` into staged DDL expressions and an optional
/// execution plan.
///
/// Single-table queries use the native SurrealQL refresh function path
/// ([`materialized::lower_create`]); general queries (joins, subqueries, CTEs, set operations,
/// window functions, `DISTINCT`) fall back to full SQL planning and populate the materialized
/// table atomically via [`build_ctas_plan`].
pub fn lower_pgsql_create_materialized_view(
	view: &CreateViewStmt,
	clauses: &surrealdb_pgsql::ast::stmt::MaterializedViewClauses,
	catalog: &dyn BinderCatalog,
) -> Result<(Vec<Expr>, Option<surrealdb_expr::expr::logical::LogicalOp>), PlanError> {
	match materialized::lower_create(view, clauses, catalog) {
		Ok(defs) => {
			if defs.is_empty() {
				return Ok((Vec::new(), None));
			}
			let settled = metadata_rows::settle(defs, catalog);
			Ok((vec![one_statement(settled)], None))
		}
		Err(PlanError::UnsupportedStatement(msg))
			if !msg.contains("USING ")
				&& !msg.contains("TABLESPACE ")
				&& !msg.contains("column list over a *")
				&& !msg.contains("over a column that holds other than numbers") =>
		{
			let (_, view_name) =
				crate::namespace::resolve_pgsql_table_name(&view.name.parts, Some(catalog))?;
			if clauses.if_not_exists && matches!(catalog.relation(&view_name), Relation::Is(_)) {
				return Ok((Vec::new(), None));
			}
			let policy = crate::DialectPolicy::postgres();
			let bound = crate::binder::pgsql::bind_top_select(&view.query, catalog, &policy)?;
			if bound_select_has_param_or_var(&bound) {
				return Err(PlanError::UnsupportedStatement(
					"CREATE MATERIALIZED VIEW over a query with a parameter or a variable"
						.to_owned(),
				));
			}
			let desc = bound.describe(catalog, &policy);
			if view.columns.len() > desc.columns.len() {
				return Err(PlanError::Custom(
					"CREATE MATERIALIZED VIEW specifies more column names than columns".to_owned(),
				));
			}
			let CtasDefinitions {
				exprs: mut defs,
				mapping,
				dynamic,
			} = ctas_definitions(
				&view_name,
				clauses.if_not_exists,
				&view.columns,
				None,
				&desc,
				SqlTypeDialect::PostgreSql,
				catalog,
			)?;
			let sources = collect_bound_select_sources(&bound);
			let col_names: Vec<String> = mapping.iter().map(|(dst, _)| dst.clone()).collect();
			let mv_row = crate::catalog::MaterializedViewInfo {
				sources,
				reads: crate::catalog::ViewReads::of_at_least(&[]),
				columns: col_names,
				sql: Some(view.query.to_pgsql_string()),
			}
			.row();
			defs.push(metadata::put(&metadata::Key::table(&view_name), &mv_row));
			let settled = metadata_rows::settle(defs, catalog);
			if clauses.with_data == Some(false) {
				return Ok((vec![one_statement(settled)], None));
			}
			let select_plan = crate::lower_bound_select(&bound, &policy)?;
			let plan =
				build_ctas_plan(&view_name, settled.clone(), &mapping, dynamic, select_plan)?;
			Ok((settled, Some(plan)))
		}
		Err(other) => Err(other),
	}
}

/// Lower a PostgreSQL `REFRESH MATERIALIZED VIEW`, using the native refresh function for
/// single-table materialized views and re-planning the persisted SQL query via
/// [`build_ctas_plan`] for general materialized views (joins, subqueries, etc.).
pub fn lower_pgsql_refresh_materialized_view(
	refresh: &RefreshMaterializedViewStmt,
	catalog: &dyn BinderCatalog,
) -> Result<(Vec<Expr>, Option<surrealdb_expr::expr::logical::LogicalOp>), PlanError> {
	let (_, table) =
		crate::namespace::resolve_pgsql_table_name(&refresh.name.parts, Some(catalog))?;
	if refresh.with_data != Some(false)
		&& catalog.relation(&table) == Relation::Is(RelationKind::MaterializedView)
		&& let Some(listed) = listed_table(catalog, None, &table)
		&& let Some(sql) = &listed.materialized_sql
		&& let Ok(stmts) = surrealdb_pgsql::parse_statements(sql)
		&& let [PgStatement::Select(sel)] = stmts.as_slice()
		&& crate::lower::write::lower_pgsql_view_query(sel, &[], catalog).is_err()
	{
		let policy = crate::DialectPolicy::postgres();
		let bound = crate::binder::pgsql::bind_top_select(sel, catalog, &policy)?;
		let desc = bound.describe(catalog, &policy);
		let mut mapping = Vec::with_capacity(desc.columns.len());
		for (i, col) in desc.columns.iter().enumerate() {
			let dst = listed.columns.get(i).map(|c| c.name.clone()).unwrap_or_else(|| {
				if col.name.is_empty() || col.name == "?column?" {
					format!("column{}", i + 1)
				} else {
					col.name.clone()
				}
			});
			let src = col.key.clone().unwrap_or_else(|| col.name.clone());
			mapping.push((dst, src));
		}
		let select_plan = crate::lower_bound_select(&bound, &policy)?;
		let plan = build_ctas_plan(
			&table,
			vec![materialized::empty_table(&table)],
			&mapping,
			false,
			select_plan,
		)?;
		return Ok((Vec::new(), Some(plan)));
	}
	let defs = materialized::lower_refresh(refresh, catalog)?;
	let settled = metadata_rows::settle(defs, catalog);
	Ok((vec![one_statement(settled)], None))
}

/// DDL-only lowering of MySQL `CREATE TABLE ... [AS] SELECT`.
fn lower_mysql_create_table_as_ddl(
	create: &MyCreateTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let Some(query) = create.query.as_deref() else {
		return Err(PlanError::Custom("CREATE TABLE AS without query".to_owned()));
	};
	let (_, tbl_name) =
		crate::namespace::resolve_mysql_table_name(&create.name.parts, Some(catalog))?;
	if create.if_not_exists && matches!(catalog.relation(&tbl_name), Relation::Is(_)) {
		return Ok(Vec::new());
	}
	let policy = crate::DialectPolicy::mysql();
	let bound = crate::binder::mysql::bind_select(query, catalog, &policy, None)?;
	let desc = bound.describe(catalog, &policy);
	let CtasDefinitions {
		exprs: defs,
		..
	} = ctas_definitions(
		&tbl_name,
		create.if_not_exists,
		&[],
		create.comment.as_deref(),
		&desc,
		SqlTypeDialect::MySql,
		catalog,
	)?;
	Ok(defs)
}

/// Lower a MySQL `CREATE TABLE ... [AS] SELECT` into its staged DDL expressions and execution plan.
pub fn lower_mysql_create_table_as(
	create: &MyCreateTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<(Vec<Expr>, Option<surrealdb_expr::expr::logical::LogicalOp>), PlanError> {
	let Some(query) = create.query.as_deref() else {
		return Err(PlanError::Custom("CREATE TABLE AS without query".to_owned()));
	};
	let (_, tbl_name) =
		crate::namespace::resolve_mysql_table_name(&create.name.parts, Some(catalog))?;
	if create.if_not_exists && matches!(catalog.relation(&tbl_name), Relation::Is(_)) {
		return Ok((Vec::new(), None));
	}
	let policy = crate::DialectPolicy::mysql();
	let bound = crate::binder::mysql::bind_select(query, catalog, &policy, None)?;
	let desc = bound.describe(catalog, &policy);
	let CtasDefinitions {
		exprs: defs,
		mapping,
		dynamic,
	} = ctas_definitions(
		&tbl_name,
		create.if_not_exists,
		&[],
		create.comment.as_deref(),
		&desc,
		SqlTypeDialect::MySql,
		catalog,
	)?;
	let settled = metadata_rows::settle(defs, catalog);
	let select_plan = crate::lower_bound_select(&bound, &policy)?;
	let plan = build_ctas_plan(&tbl_name, settled.clone(), &mapping, dynamic, select_plan)?;
	Ok((settled, Some(plan)))
}

/// The single expression that runs `definitions`: the definition itself when there is exactly
/// one, otherwise a block of them in order. A statement that lowers to no definition is an empty
/// block, which answers `NONE`.
fn one_statement(mut definitions: Vec<Expr>) -> Expr {
	if definitions.len() == 1
		&& let Some(definition) = definitions.pop()
	{
		return definition;
	}
	Expr::Block(Box::new(surrealdb_expr::expr::Block(definitions)))
}

#[cfg(test)]
mod domain_key_tests;
mod drop_type_cascade;
mod metadata_rows;
#[cfg(test)]
mod statement_tests;
mod user_sequence;
mod user_types;

mod exclude;
