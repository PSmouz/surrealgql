//! Collation classification and resolution for PostgreSQL and MySQL.
//!
//! Supported collations map to deterministic sort-key modes implemented by `string::collation_key`
//! in `surrealdb-runtime`. Unrecognised collations are refused loudly rather than silently falling
//! back to binary order.

/// The comparison and sort-key mode of a collation.
///
/// A `*Pad` mode is the PAD SPACE form of its base mode (MySQL `information_schema.COLLATIONS`
/// `PAD_ATTRIBUTE = 'PAD SPACE'`): trailing U+0020 spaces are ignored, so `'a'` and `'a '`
/// compare, group, and index as equal. Every other mode is NO PAD.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CollationMode {
	/// Exact UTF-8 codepoint / byte order with no padding (`C`, `POSIX`, `default`, `ucs_basic`,
	/// `utf8mb4_0900_bin`, `binary`, etc.).
	Binary,
	/// Codepoint order ignoring trailing spaces (`utf8mb4_bin`, `utf8_bin`, `latin1_bin`, etc.).
	BinaryPad,
	/// Accent-insensitive, case-insensitive (`utf8mb4_0900_ai_ci`, PG `und-u-ks-level1`).
	AiCi,
	/// Accent-insensitive, case-insensitive, ignoring trailing spaces (`utf8mb4_unicode_ci`,
	/// `utf8mb4_general_ci`, `latin1_swedish_ci`, etc.).
	AiCiPad,
	/// Accent-sensitive, case-insensitive (`utf8mb4_0900_as_ci`, PG `citext`, `und-u-ks-level2`).
	AsCi,
	/// Accent-sensitive, case-sensitive UCA root order (`utf8mb4_0900_as_cs`, PG `und-x-icu`,
	/// `en-US-x-icu`, `en_US.UTF-8`).
	AsCs,
	/// Accent-sensitive, case-sensitive, ignoring trailing spaces (`latin1_general_cs`).
	AsCsPad,
}

impl CollationMode {
	/// The mode argument passed to `string::collation_key(value, mode)`.
	pub const fn key_arg(self) -> &'static str {
		match self {
			Self::Binary => "binary",
			Self::BinaryPad => "binary_pad",
			Self::AiCi => "ai_ci",
			Self::AiCiPad => "ai_ci_pad",
			Self::AsCi => "as_ci",
			Self::AsCs => "as_cs",
			Self::AsCsPad => "as_cs_pad",
		}
	}

	/// Whether this collation compares as plain NO PAD binary UTF-8 and needs no sort-key wrapper.
	pub const fn is_binary(self) -> bool {
		matches!(self, Self::Binary)
	}
}

/// Canonical identifier for every supported PostgreSQL or MySQL collation.
///
/// Kept as a 1-byte `Copy` enum so `Option<CollationId>` fits inside existing padding on
/// `BoundColumnRef` without growing `BoundExpr`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CollationId {
	PgDefault,
	PgC,
	PgPosix,
	PgCUtf8,
	PgUcsBasic,
	PgUndLevel1,
	PgUndLevel2,
	PgCitext,
	PgUndIcu,
	PgEnUsIcu,
	PgEnUs,
	PgEnUsUtf8,
	MysqlBinary,
	MysqlUtf8mb4Bin,
	MysqlUtf8mb4_0900Bin,
	MysqlUtf8Bin,
	MysqlUtf8mb3Bin,
	MysqlLatin1Bin,
	MysqlAsciiBin,
	MysqlUtf8mb4_0900AiCi,
	MysqlUtf8mb4UnicodeCi,
	MysqlUtf8mb4Unicode520Ci,
	MysqlUtf8mb4GeneralCi,
	MysqlUtf8GeneralCi,
	MysqlUtf8UnicodeCi,
	MysqlUtf8mb3GeneralCi,
	MysqlUtf8mb3UnicodeCi,
	MysqlLatin1SwedishCi,
	MysqlLatin1GeneralCi,
	MysqlLatin1German1Ci,
	MysqlLatin1German2Ci,
	MysqlLatin1DanishCi,
	MysqlLatin1SpanishCi,
	MysqlAsciiGeneralCi,
	MysqlUtf8mb4_0900AsCi,
	MysqlUtf8mb4_0900AsCs,
	MysqlLatin1GeneralCs,
}

impl CollationId {
	/// Canonical stored name for this collation.
	pub const fn as_str(self) -> &'static str {
		match self {
			Self::PgDefault => "default",
			Self::PgC => "C",
			Self::PgPosix => "POSIX",
			Self::PgCUtf8 => "C.UTF-8",
			Self::PgUcsBasic => "ucs_basic",
			Self::PgUndLevel1 => "und-u-ks-level1",
			Self::PgUndLevel2 => "und-u-ks-level2",
			Self::PgCitext => "citext",
			Self::PgUndIcu => "und-x-icu",
			Self::PgEnUsIcu => "en-US-x-icu",
			Self::PgEnUs => "en_US",
			Self::PgEnUsUtf8 => "en_US.UTF-8",
			Self::MysqlBinary => "binary",
			Self::MysqlUtf8mb4Bin => "utf8mb4_bin",
			Self::MysqlUtf8mb4_0900Bin => "utf8mb4_0900_bin",
			Self::MysqlUtf8Bin => "utf8_bin",
			Self::MysqlUtf8mb3Bin => "utf8mb3_bin",
			Self::MysqlLatin1Bin => "latin1_bin",
			Self::MysqlAsciiBin => "ascii_bin",
			Self::MysqlUtf8mb4_0900AiCi => "utf8mb4_0900_ai_ci",
			Self::MysqlUtf8mb4UnicodeCi => "utf8mb4_unicode_ci",
			Self::MysqlUtf8mb4Unicode520Ci => "utf8mb4_unicode_520_ci",
			Self::MysqlUtf8mb4GeneralCi => "utf8mb4_general_ci",
			Self::MysqlUtf8GeneralCi => "utf8_general_ci",
			Self::MysqlUtf8UnicodeCi => "utf8_unicode_ci",
			Self::MysqlUtf8mb3GeneralCi => "utf8mb3_general_ci",
			Self::MysqlUtf8mb3UnicodeCi => "utf8mb3_unicode_ci",
			Self::MysqlLatin1SwedishCi => "latin1_swedish_ci",
			Self::MysqlLatin1GeneralCi => "latin1_general_ci",
			Self::MysqlLatin1German1Ci => "latin1_german1_ci",
			Self::MysqlLatin1German2Ci => "latin1_german2_ci",
			Self::MysqlLatin1DanishCi => "latin1_danish_ci",
			Self::MysqlLatin1SpanishCi => "latin1_spanish_ci",
			Self::MysqlAsciiGeneralCi => "ascii_general_ci",
			Self::MysqlUtf8mb4_0900AsCi => "utf8mb4_0900_as_ci",
			Self::MysqlUtf8mb4_0900AsCs => "utf8mb4_0900_as_cs",
			Self::MysqlLatin1GeneralCs => "latin1_general_cs",
		}
	}

	/// Sort-key mode for this collation.
	pub const fn mode(self) -> CollationMode {
		match self {
			Self::PgDefault
			| Self::PgC
			| Self::PgPosix
			| Self::PgCUtf8
			| Self::PgUcsBasic
			| Self::MysqlBinary
			| Self::MysqlUtf8mb4_0900Bin => CollationMode::Binary,
			Self::MysqlUtf8mb4Bin
			| Self::MysqlUtf8Bin
			| Self::MysqlUtf8mb3Bin
			| Self::MysqlLatin1Bin
			| Self::MysqlAsciiBin => CollationMode::BinaryPad,
			Self::PgUndLevel1 | Self::MysqlUtf8mb4_0900AiCi => CollationMode::AiCi,
			Self::MysqlUtf8mb4UnicodeCi
			| Self::MysqlUtf8mb4Unicode520Ci
			| Self::MysqlUtf8mb4GeneralCi
			| Self::MysqlUtf8GeneralCi
			| Self::MysqlUtf8UnicodeCi
			| Self::MysqlUtf8mb3GeneralCi
			| Self::MysqlUtf8mb3UnicodeCi
			| Self::MysqlLatin1SwedishCi
			| Self::MysqlLatin1GeneralCi
			| Self::MysqlLatin1German1Ci
			| Self::MysqlLatin1German2Ci
			| Self::MysqlLatin1DanishCi
			| Self::MysqlLatin1SpanishCi
			| Self::MysqlAsciiGeneralCi => CollationMode::AiCiPad,
			Self::PgUndLevel2 | Self::PgCitext | Self::MysqlUtf8mb4_0900AsCi => CollationMode::AsCi,
			Self::PgUndIcu
			| Self::PgEnUsIcu
			| Self::PgEnUs
			| Self::PgEnUsUtf8
			| Self::MysqlUtf8mb4_0900AsCs => CollationMode::AsCs,
			Self::MysqlLatin1GeneralCs => CollationMode::AsCsPad,
		}
	}

	/// Resolve any stored PostgreSQL or MySQL collation name.
	pub fn from_stored(name: &str) -> Option<Self> {
		resolve_pg_collation_name_id(name).or_else(|| resolve_mysql_collation_id(name))
	}
}

/// Resolve a PostgreSQL collation name (bare or `pg_catalog.`-qualified) into a [`CollationId`].
pub fn resolve_pg_collation_id(parts: &[String]) -> Option<CollationId> {
	let raw = match parts {
		[name] => name.as_str(),
		[schema, name] if schema.eq_ignore_ascii_case("pg_catalog") => name.as_str(),
		_ => return None,
	};
	resolve_pg_collation_name_id(raw)
}

/// Resolve an unqualified PostgreSQL collation name into a [`CollationId`].
pub fn resolve_pg_collation_name_id(raw: &str) -> Option<CollationId> {
	match raw.to_ascii_lowercase().as_str() {
		"default" => Some(CollationId::PgDefault),
		"c" => Some(CollationId::PgC),
		"posix" => Some(CollationId::PgPosix),
		"c.utf8" | "c.utf-8" => Some(CollationId::PgCUtf8),
		"ucs_basic" => Some(CollationId::PgUcsBasic),
		"und-u-ks-level1" | "en-us-u-ks-level1" => Some(CollationId::PgUndLevel1),
		"und-u-ks-level2" | "en-us-u-ks-level2" => Some(CollationId::PgUndLevel2),
		"citext" => Some(CollationId::PgCitext),
		"und-x-icu" => Some(CollationId::PgUndIcu),
		"en-us-x-icu" => Some(CollationId::PgEnUsIcu),
		"en_us" => Some(CollationId::PgEnUs),
		"en-us" | "en_us.utf8" | "en_us.utf-8" => Some(CollationId::PgEnUsUtf8),
		_ => None,
	}
}

/// Resolve a MySQL collation name into a [`CollationId`].
pub fn resolve_mysql_collation_id(raw: &str) -> Option<CollationId> {
	match raw.to_ascii_lowercase().as_str() {
		"binary" => Some(CollationId::MysqlBinary),
		"utf8mb4_bin" => Some(CollationId::MysqlUtf8mb4Bin),
		"utf8mb4_0900_bin" => Some(CollationId::MysqlUtf8mb4_0900Bin),
		"utf8_bin" => Some(CollationId::MysqlUtf8Bin),
		"utf8mb3_bin" => Some(CollationId::MysqlUtf8mb3Bin),
		"latin1_bin" => Some(CollationId::MysqlLatin1Bin),
		"ascii_bin" => Some(CollationId::MysqlAsciiBin),
		"utf8mb4_0900_ai_ci" => Some(CollationId::MysqlUtf8mb4_0900AiCi),
		"utf8mb4_unicode_ci" => Some(CollationId::MysqlUtf8mb4UnicodeCi),
		"utf8mb4_unicode_520_ci" => Some(CollationId::MysqlUtf8mb4Unicode520Ci),
		"utf8mb4_general_ci" => Some(CollationId::MysqlUtf8mb4GeneralCi),
		"utf8_general_ci" => Some(CollationId::MysqlUtf8GeneralCi),
		"utf8_unicode_ci" => Some(CollationId::MysqlUtf8UnicodeCi),
		"utf8mb3_general_ci" => Some(CollationId::MysqlUtf8mb3GeneralCi),
		"utf8mb3_unicode_ci" => Some(CollationId::MysqlUtf8mb3UnicodeCi),
		"latin1_swedish_ci" => Some(CollationId::MysqlLatin1SwedishCi),
		"latin1_general_ci" => Some(CollationId::MysqlLatin1GeneralCi),
		"latin1_german1_ci" => Some(CollationId::MysqlLatin1German1Ci),
		"latin1_german2_ci" => Some(CollationId::MysqlLatin1German2Ci),
		"latin1_danish_ci" => Some(CollationId::MysqlLatin1DanishCi),
		"latin1_spanish_ci" => Some(CollationId::MysqlLatin1SpanishCi),
		"ascii_general_ci" => Some(CollationId::MysqlAsciiGeneralCi),
		"utf8mb4_0900_as_ci" => Some(CollationId::MysqlUtf8mb4_0900AsCi),
		"utf8mb4_0900_as_cs" => Some(CollationId::MysqlUtf8mb4_0900AsCs),
		"latin1_general_cs" => Some(CollationId::MysqlLatin1GeneralCs),
		_ => None,
	}
}

/// Resolve a PostgreSQL collation name (bare or `pg_catalog.`-qualified) into its canonical stored
/// name and [`CollationMode`]. Returns `None` for unsupported collations.
pub fn resolve_pg_collation(parts: &[String]) -> Option<(String, CollationMode)> {
	let id = resolve_pg_collation_id(parts)?;
	Some((id.as_str().to_owned(), id.mode()))
}

/// Resolve an unqualified PostgreSQL collation name into its canonical name and [`CollationMode`].
pub fn resolve_pg_collation_name(raw: &str) -> Option<(String, CollationMode)> {
	let id = resolve_pg_collation_name_id(raw)?;
	Some((id.as_str().to_owned(), id.mode()))
}

/// Resolve a MySQL collation name into its canonical lower-case name and [`CollationMode`].
/// Returns `None` for unsupported collations.
pub fn resolve_mysql_collation(raw: &str) -> Option<(String, CollationMode)> {
	let id = resolve_mysql_collation_id(raw)?;
	Some((id.as_str().to_owned(), id.mode()))
}

/// Resolve a MySQL character set name into its default collation name and [`CollationMode`].
/// Returns `None` for unsupported character sets.
pub fn default_mysql_charset_collation(charset: &str) -> Option<(&'static str, CollationMode)> {
	let id = match charset.to_ascii_lowercase().as_str() {
		"utf8mb4" | "utf8" | "utf8mb3" => CollationId::MysqlUtf8mb4_0900AiCi,
		"latin1" => CollationId::MysqlLatin1SwedishCi,
		"ascii" => CollationId::MysqlAsciiGeneralCi,
		"binary" => CollationId::MysqlBinary,
		_ => return None,
	};
	Some((id.as_str(), id.mode()))
}

/// Resolve any stored collation name (PostgreSQL or MySQL) into its [`CollationMode`].
pub fn mode_of_stored(name: &str) -> Option<CollationMode> {
	resolve_pg_collation_name(name).or_else(|| resolve_mysql_collation(name)).map(|(_, mode)| mode)
}

/// PostgreSQL `pg_collation` OID for a known PostgreSQL collation name.
pub fn pg_collation_oid(name: &str) -> Option<i64> {
	match name.to_ascii_lowercase().as_str() {
		"default" => Some(100),
		"c" => Some(950),
		"posix" => Some(951),
		"ucs_basic" => Some(952),
		"c.utf8" | "c.utf-8" => Some(962),
		"und-x-icu" => Some(963),
		"en-us-x-icu" => Some(964),
		"en_us.utf8" | "en_us.utf-8" => Some(965),
		"und-u-ks-level1" => Some(966),
		"und-u-ks-level2" => Some(967),
		"en_us" => Some(968),
		_ => None,
	}
}

/// Whether a MySQL declared type name is a character string type that accepts collations.
pub fn is_mysql_string_type(data_type: &str) -> bool {
	let base = data_type
		.split('(')
		.next()
		.unwrap_or(data_type)
		.split_whitespace()
		.next()
		.unwrap_or(data_type);
	matches!(
		base.to_ascii_lowercase().as_str(),
		"char"
			| "varchar"
			| "text" | "tinytext"
			| "mediumtext"
			| "longtext"
			| "character"
			| "nchar" | "nvarchar"
	)
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use crate::binder::pgsql::bind_select;
	use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
	use crate::dialect::DialectPolicy;
	use crate::lower::ddl::{lower_mysql_ddl_with, lower_pgsql_ddl_with};
	use crate::lower::plan::lower_bound_select;

	#[test]
	fn mysql_pad_space_collations_key_without_trailing_spaces() {
		use super::{CollationMode, default_mysql_charset_collation, resolve_mysql_collation};

		let mode = |name: &str| resolve_mysql_collation(name).expect(name).1;
		for name in ["utf8mb4_bin", "utf8_bin", "utf8mb3_bin", "latin1_bin", "ascii_bin"] {
			assert_eq!(mode(name), CollationMode::BinaryPad, "{name}");
		}
		for name in [
			"utf8mb4_unicode_ci",
			"utf8mb4_unicode_520_ci",
			"utf8mb4_general_ci",
			"utf8_general_ci",
			"utf8_unicode_ci",
			"utf8mb3_general_ci",
			"utf8mb3_unicode_ci",
			"latin1_swedish_ci",
			"latin1_general_ci",
			"latin1_german1_ci",
			"latin1_german2_ci",
			"latin1_danish_ci",
			"latin1_spanish_ci",
			"ascii_general_ci",
		] {
			assert_eq!(mode(name), CollationMode::AiCiPad, "{name}");
		}
		assert_eq!(mode("latin1_general_cs"), CollationMode::AsCsPad);
		assert_eq!(mode("binary"), CollationMode::Binary);
		assert_eq!(mode("utf8mb4_0900_bin"), CollationMode::Binary);
		assert_eq!(mode("utf8mb4_0900_ai_ci"), CollationMode::AiCi);
		assert_eq!(mode("utf8mb4_0900_as_ci"), CollationMode::AsCi);
		assert_eq!(mode("utf8mb4_0900_as_cs"), CollationMode::AsCs);
		assert!(!CollationMode::BinaryPad.is_binary());

		// A charset's default collation keeps the pad attribute of that collation.
		assert_eq!(default_mysql_charset_collation("latin1").unwrap().1, CollationMode::AiCiPad);
		assert_eq!(default_mysql_charset_collation("ascii").unwrap().1, CollationMode::AiCiPad);
		assert_eq!(default_mysql_charset_collation("utf8mb4").unwrap().1, CollationMode::AiCi);
		assert_eq!(default_mysql_charset_collation("binary").unwrap().1, CollationMode::Binary);

		let cat = MemoryCatalog::new();
		let stmt = surrealdb_mysql::parse_statement(
			"CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(10) COLLATE utf8mb4_unicode_ci UNIQUE, \
			 b VARCHAR(10) COLLATE utf8mb4_bin UNIQUE)",
		)
		.expect("parse mysql");
		let rendered = lower_mysql_ddl_with(&stmt, &cat)
			.expect("lower mysql")
			.iter()
			.map(ToSql::to_sql)
			.collect::<Vec<_>>()
			.join("; ");
		assert!(rendered.contains("string::collation_key(a, 'ai_ci_pad')"), "{rendered}");
		assert!(rendered.contains("string::collation_key(b, 'binary_pad')"), "{rendered}");
	}

	#[test]
	fn pg_and_mysql_collated_ddl_emits_metadata_and_expression_indexes() {
		let cat = MemoryCatalog::new();
		for sql in [
			"CREATE TABLE users (id int PRIMARY KEY, email citext UNIQUE)",
			"CREATE TABLE words (id int PRIMARY KEY, label text COLLATE \"und-u-ks-level1\", icu_word text COLLATE \"und-x-icu\")",
		] {
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse pg");
			let exprs = lower_pgsql_ddl_with(&stmt, &cat).expect("lower pg");
			let rendered = exprs.iter().map(ToSql::to_sql).collect::<Vec<_>>().join("; ");
			assert!(surrealdb_expr::parser::parse(&rendered).is_ok(), "reparse failed: {rendered}");
			assert!(rendered.contains("column-collation"), "missing metadata: {rendered}");
		}

		let mysql_stmt = surrealdb_mysql::parse_statement(
			"CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255) COLLATE utf8mb4_0900_ai_ci UNIQUE)",
		)
		.expect("parse mysql");
		let mysql_exprs = lower_mysql_ddl_with(&mysql_stmt, &cat).expect("lower mysql");
		let rendered = mysql_exprs.iter().map(ToSql::to_sql).collect::<Vec<_>>().join("; ");
		assert!(surrealdb_expr::parser::parse(&rendered).is_ok(), "reparse failed: {rendered}");
		assert!(rendered.contains("string::collation_key(email, 'ai_ci')"), "{rendered}");
		assert!(rendered.contains("column-collation"), "{rendered}");
	}

	#[test]
	fn collated_select_and_conflicting_explicit_collations() {
		let mut cat =
			MemoryCatalog::new().with_column_collation("words", "label", "und-u-ks-level1");
		cat.add_table(
			TableSchema::new(
				"words",
				vec![
					ColumnInfo::new("id", 0).with_type("int4"),
					ColumnInfo::new("label", 1).with_type("text").with_collation("und-u-ks-level1"),
				],
			)
			.as_closed(),
		);
		let policy = DialectPolicy::postgres();

		let sel =
			surrealdb_pgsql::parse_statement("SELECT id, label FROM words WHERE label = 'CAFE'")
				.expect("parse");
		let surrealdb_pgsql::ast::stmt::Statement::Select(sel) = sel else {
			panic!("expected select");
		};
		let bound = bind_select(&sel, &cat, &policy, None).expect("bind");
		let plan = lower_bound_select(&bound, &policy).expect("lower");
		let debug = format!("{plan:?}");
		assert!(debug.contains("string::collation_key"), "{debug}");

		let conflict = surrealdb_pgsql::parse_statement(
			"SELECT 'a' COLLATE \"und-u-ks-level1\" = 'a' COLLATE \"C\"",
		)
		.expect("parse conflict");
		let surrealdb_pgsql::ast::stmt::Statement::Select(conflict) = conflict else {
			panic!("expected select");
		};
		let bound_conflict = bind_select(&conflict, &cat, &policy, None).expect("bind conflict");
		assert!(
			lower_bound_select(&bound_conflict, &policy).is_err(),
			"conflicting explicit collations must be rejected"
		);
	}

	#[test]
	fn a_collated_distinct_may_not_order_by_what_it_does_not_select() {
		let mut cat =
			MemoryCatalog::new().with_column_collation("words", "label", "und-u-ks-level1");
		cat.add_table(
			TableSchema::new(
				"words",
				vec![
					ColumnInfo::new("id", 0).with_type("int4"),
					ColumnInfo::new("label", 1).with_type("text").with_collation("und-u-ks-level1"),
				],
			)
			.as_closed(),
		);
		let policy = DialectPolicy::postgres();
		let plan = |sql: &str| {
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
			let surrealdb_pgsql::ast::stmt::Statement::Select(sel) = stmt else {
				panic!("expected select");
			};
			let bound = bind_select(&sel, &cat, &policy, None).expect("bind");
			lower_bound_select(&bound, &policy)
		};
		for sql in [
			"SELECT DISTINCT label FROM words ORDER BY id",
			"SELECT DISTINCT label FROM words ORDER BY lower(label)",
		] {
			let err = plan(sql).expect_err(sql);
			assert_eq!(err, crate::PlanError::DistinctOrderByNotSelected, "{sql}");
			assert_eq!(err.pg_sqlstate(), "42P10", "{sql}");
		}
		for sql in [
			"SELECT DISTINCT label FROM words ORDER BY label",
			"SELECT DISTINCT label AS l FROM words ORDER BY l",
			"SELECT DISTINCT label FROM words ORDER BY 1",
			"SELECT DISTINCT label, id FROM words ORDER BY id",
		] {
			let debug = format!("{:?}", plan(sql).unwrap_or_else(|err| panic!("{sql}: {err}")));
			assert!(debug.contains("string::collation_key"), "{sql}: {debug}");
		}
	}
}
