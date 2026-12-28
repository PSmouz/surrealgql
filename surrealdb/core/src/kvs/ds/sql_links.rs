//! What the datastore knows of the tables an SQL statement names: the record-link columns, the
//! declared columns and their types.
//!
//! The PostgreSQL and MySQL front ends read and write a column declared
//! `record<T>` by its bare key: a comparison against `1` matches the link
//! `T:1`, and an assignment of `1` stores it. A table declared `SCHEMAFULL` has the
//! columns it defines and no others, so a name outside them is an error and `*` is those columns.
//! The front ends can only do that when the lowering is told about the tables, and a catalog read
//! is `async` where the lowering is not, so a request is lowered twice at most.
//!
//! 1. The statements are lowered against a [`RecordingCatalog`], which describes nothing and notes
//!    each table the lowering asks about.
//! 2. When it noted tables, those tables are read: for the links alone ([`link_columns`]), or for
//!    the links, the vector columns, the HNSW indexes over them and the declared columns
//!    ([`describe_tables`]). If nothing they declare changes how a statement lowers, the first
//!    lowering already is the answer; otherwise the statements are lowered again against a catalog
//!    that describes the tables. A statement the first lowering refused is settled the same way: a
//!    refusal that rests on what the catalog holds (an `hnsw` index over a column whose dimensions
//!    are not known) is lifted by the second lowering, and one that does not is reported again.
//!
//! A statement over a system view that lists the user's tables (`information_schema.tables`,
//! `pg_class`, ...) names no table of the database, so the first lowering notes none. The recorder
//! notes that it was asked for such a view ([`RecordingCatalog::asked_table_listing`]), and the
//! statements are then lowered against a catalog that also lists the tables of the database
//! ([`database_tables`]), which `Datastore::listed_tables` reads for a session that may view them.
//!
//! A request that names no table (`SELECT 1`) reads nothing, and neither does one whose session the
//! datastore refuses or whose level cannot reach the selected database: `Datastore::link_columns`
//! and `Datastore::read_tables` decide whether the tables are read, and `read_tables` whether the
//! session may be told the columns.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::Result;
use surrealdb_sqlplan::catalog::foreign_keys::HIDDEN_INDEX_PREFIX;
use surrealdb_sqlplan::catalog::metadata::{
	Datum as MetadataDatum, Key as MetadataKey, Row as MetadataRow, is_reserved_table,
};
use surrealdb_sqlplan::vector::VectorMetric;
use surrealdb_sqlplan::{
	BinderCatalog, ColumnInfo, ColumnShape, EmptyCatalog, ForeignKeyInfo, FulltextIndexInfo,
	IndexInfo, MaterializedViewInfo, MemoryCatalog, ParameterType, ParameterValue,
	ReferentialAction, RlsPolicyInfo, SpatialIndexInfo, SqlPrincipal, SqlType, TableGrantInfo,
	TableSchema, TableSecurityInfo, UnlistedIndex, ViewReads,
};

use crate::catalog::providers::{DatabaseProvider, TableProvider};
use crate::catalog::{
	DatabaseId, DefineDefault, FieldDefinition, IndexDefinition, NamespaceId, TableDefinition,
	TableType, ViewDefinition,
};
use crate::expr::computed_deps::extract_computed_deps;
use crate::expr::field::Selector;
use crate::expr::statements::define::SqlTypeDialect;
use crate::expr::statements::define::declared_type::DeclaredSqlType;
use crate::expr::{Expr, Field, Fields, Function, Idiom, Kind, Literal, Part};
use crate::kvs::Transaction;
use crate::val::TableName;

/// A catalog that describes nothing, as [`EmptyCatalog`] does, and notes every
/// table the lowering asks it about.
#[derive(Default)]
pub(super) struct RecordingCatalog {
	tables: Mutex<BTreeSet<String>>,
	database: Option<String>,
	listing: AtomicBool,
	deferred: AtomicBool,
	shapes: AtomicBool,
	enums: AtomicBool,
	fulltext: AtomicBool,
	metadata: AtomicBool,
	schemas: AtomicBool,
	/// The types a client declared for the parameters of the statement, by position, when it
	/// prepared it; see [`BinderCatalog::parameter_type`].
	parameters: Option<Vec<ParameterType>>,
	/// Effective PostgreSQL OIDs used to decode bound parameter values on the wire.
	bound_parameters: Option<Vec<i32>>,
	/// Per-session backing table prefix (`__sql_tmp_<session>_`) allowed through the reserved
	/// guard.
	temp_table_prefix: Option<String>,
	/// Effective SQL principal for privilege queries (`has_table_privilege`, `GRANT`, etc.).
	principal: Option<SqlPrincipal>,
}

impl RecordingCatalog {
	pub(super) fn with_database(database: Option<&str>) -> Self {
		Self {
			tables: Mutex::new(BTreeSet::new()),
			database: database.map(str::to_owned),
			listing: AtomicBool::new(false),
			deferred: AtomicBool::new(false),
			shapes: AtomicBool::new(false),
			enums: AtomicBool::new(false),
			fulltext: AtomicBool::new(false),
			metadata: AtomicBool::new(false),
			schemas: AtomicBool::new(false),
			parameters: None,
			bound_parameters: None,
			temp_table_prefix: None,
			principal: None,
		}
	}

	/// Attach the effective SQL principal for `has_table_privilege` / security DDL recording.
	pub(super) fn with_principal(mut self, principal: Option<SqlPrincipal>) -> Self {
		self.principal = principal;
		self
	}

	/// Permit internal temporary backing tables with `prefix` belonging to the current session.
	pub(super) fn with_temp_table_prefix(mut self, prefix: Option<String>) -> Self {
		self.temp_table_prefix = prefix;
		self
	}

	/// Answer for the parameters of the statement with the types a client declared for them as
	/// `oids`, by position, when it did; see [`MemoryCatalog::set_parameter_types`].
	pub(super) fn with_parameters(mut self, oids: Option<&[i32]>) -> Self {
		self.parameters = oids
			.map(|oids| oids.iter().copied().map(ParameterType::from_declared).collect::<Vec<_>>());
		self
	}

	/// Record effective wire-decoded parameter OIDs; see
	/// [`MemoryCatalog::set_bound_parameter_types`].
	pub(super) fn with_bound_parameters(mut self, oids: Option<&[i32]>) -> Self {
		self.bound_parameters = oids.map(|oids| oids.to_vec());
		self
	}

	fn note(&self, table: &str) {
		self.tables.lock().unwrap_or_else(PoisonError::into_inner).insert(table.to_owned());
	}

	/// Whether the lowering asked for a system view whose rows list the user's tables.
	pub(super) fn asked_table_listing(&self) -> bool {
		self.listing.load(Ordering::Relaxed)
	}

	/// Whether the lowering asked for a user-defined enum, domain or composite type, which only the
	/// schema holds.
	pub(super) fn asked_user_types(&self) -> bool {
		self.enums.load(Ordering::Relaxed)
	}

	/// Whether the lowering asked for the `FULLTEXT` indexes of a table, which are read apart from
	/// the columns ([`describe_fulltext`]).
	pub(super) fn asked_fulltext(&self) -> bool {
		self.fulltext.load(Ordering::Relaxed)
	}

	/// Whether the lowering asked if the table of the metadata rows is there
	/// ([`BinderCatalog::metadata_table`]), which only the schema says.
	pub(super) fn asked_metadata_table(&self) -> bool {
		self.metadata.load(Ordering::Relaxed)
	}

	/// Whether the lowering asked for user-defined PostgreSQL schemas (`pg_namespace` or
	/// `information_schema.schemata`).
	pub(super) fn asked_schemas(&self) -> bool {
		self.schemas.load(Ordering::Relaxed)
	}

	/// Whether the lowering left a refusal to the schema ([`BinderCatalog::defers_schema_checks`]),
	/// so that it must be lowered again against the schema even when the schema names no link.
	pub(super) fn deferred_schema_checks(&self) -> bool {
		self.deferred.load(Ordering::Relaxed)
	}

	/// Whether the lowering asked for any column's [`ColumnShape`].
	pub(super) fn asked_column_shapes(&self) -> bool {
		self.shapes.load(Ordering::Relaxed)
	}

	/// Note `table` unless it is a system table, which the datastore does not hold.
	fn note_user_table(&self, schema: Option<&str>, table: &str) {
		if EmptyCatalog.get_table(schema, table).is_none() {
			self.note(table);
		}
	}

	/// The tables asked about, in name order.
	pub(super) fn into_tables(self) -> Vec<String> {
		let tables = self.tables.into_inner().unwrap_or_else(PoisonError::into_inner);
		tables.into_iter().collect()
	}
}

impl BinderCatalog for RecordingCatalog {
	fn parameter_type(&self, number: usize) -> Option<ParameterType> {
		self.parameters.as_deref().map(|declared| ParameterType::declared_at(declared, number))
	}

	fn bound_parameter_type(&self, number: usize) -> Option<i32> {
		let idx = number.checked_sub(1)?;
		self.bound_parameters.as_deref()?.get(idx).copied().filter(|&oid| oid != 0)
	}

	fn current_database(&self) -> Option<&str> {
		self.database.as_deref()
	}

	fn allows_temp_table(&self, name: &str) -> bool {
		self.temp_table_prefix.as_deref().is_some_and(|prefix| name.starts_with(prefix))
	}

	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		let system = EmptyCatalog.get_table(schema, name);
		if matches!(name, "pg_type" | "pg_enum") {
			self.enums.store(true, Ordering::Relaxed);
		}
		if matches!(
			name,
			"pg_namespace"
				| "pg_catalog.pg_namespace"
				| "pg_database"
				| "pg_catalog.pg_database"
				| "schemata" | "information_schema.schemata"
		) {
			self.schemas.store(true, Ordering::Relaxed);
		}
		if system.is_none() {
			self.note(name);
		} else if surrealdb_sqlplan::catalog::system::lists_user_tables(schema, name) {
			self.listing.store(true, Ordering::Relaxed);
		}
		system
	}

	fn enum_type(&self, _name: &str) -> Option<surrealdb_sqlplan::EnumType> {
		self.enums.store(true, Ordering::Relaxed);
		None
	}

	fn enum_types(&self) -> Vec<surrealdb_sqlplan::EnumType> {
		self.enums.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn domain_type(&self, _name: &str) -> Option<surrealdb_sqlplan::DomainType> {
		self.enums.store(true, Ordering::Relaxed);
		None
	}

	fn composite_type(&self, _name: &str) -> Option<surrealdb_sqlplan::CompositeType> {
		self.enums.store(true, Ordering::Relaxed);
		None
	}

	fn domain_types(&self) -> Vec<surrealdb_sqlplan::DomainType> {
		self.enums.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn composite_types(&self) -> Vec<surrealdb_sqlplan::CompositeType> {
		self.enums.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn link_table(&self, _schema: Option<&str>, table: &str, _column: &str) -> Option<String> {
		self.note(table);
		None
	}

	fn column_enum(
		&self,
		_schema: Option<&str>,
		table: &str,
		_column: &str,
	) -> Option<surrealdb_sqlplan::EnumColumn> {
		self.note(table);
		None
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, _column: &str) -> Option<String> {
		self.note_user_table(schema, table);
		None
	}

	fn vector_dimension(&self, schema: Option<&str>, table: &str, _column: &str) -> Option<usize> {
		self.note_user_table(schema, table);
		None
	}

	fn write_type(&self, schema: Option<&str>, table: &str, _column: &str) -> SqlType {
		self.note_user_table(schema, table);
		SqlType::Unknown
	}

	fn null_columns(&self, schema: Option<&str>, table: &str) -> Vec<String> {
		self.note_user_table(schema, table);
		Vec::new()
	}

	fn generates_key(&self, schema: Option<&str>, table: &str) -> bool {
		self.note_user_table(schema, table);
		false
	}

	fn default_columns(&self, schema: Option<&str>, table: &str) -> Vec<(String, Expr)> {
		self.note_user_table(schema, table);
		Vec::new()
	}

	fn hnsw_indexes(&self, schema: Option<&str>, table: &str) -> Vec<(String, VectorMetric)> {
		self.note_user_table(schema, table);
		Vec::new()
	}

	fn column_shape(
		&self,
		_schema: Option<&str>,
		table: &str,
		_column: &str,
	) -> Option<ColumnShape> {
		self.note(table);
		self.shapes.store(true, Ordering::Relaxed);
		None
	}

	fn fulltext_indexes(&self, schema: Option<&str>, table: &str) -> Vec<FulltextIndexInfo> {
		self.note_user_table(schema, table);
		self.fulltext.store(true, Ordering::Relaxed);
		Vec::new()
	}

	/// The lowering asks for the tables of the database to resolve a constraint name against them.
	fn constraint_tables(&self) -> Vec<TableSchema> {
		self.listing.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn defers_schema_checks(&self) -> bool {
		self.deferred.store(true, Ordering::Relaxed);
		true
	}

	fn metadata_table(&self) -> Option<bool> {
		self.metadata.store(true, Ordering::Relaxed);
		None
	}

	fn schemas(&self) -> Vec<String> {
		self.schemas.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn roles(&self) -> Vec<surrealdb_sqlplan::RoleInfo> {
		self.schemas.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn user_sequences(&self) -> Vec<surrealdb_sqlplan::SequenceInfo> {
		self.schemas.store(true, Ordering::Relaxed);
		Vec::new()
	}

	fn sql_view(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<surrealdb_sqlplan::SqlViewInfo> {
		self.note_user_table(schema, table);
		None
	}

	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		_column: &str,
	) -> Option<surrealdb_sqlplan::GeneratedColumn> {
		self.note_user_table(schema, table);
		None
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		self.note_user_table(schema, table);
		None
	}

	fn positional_columns(&self, schema: Option<&str>, table: &str) -> Option<Vec<String>> {
		self.note_user_table(schema, table);
		None
	}

	fn current_principal(&self) -> Option<SqlPrincipal> {
		self.principal.clone()
	}

	fn table_security(&self, schema: Option<&str>, table: &str) -> Option<TableSecurityInfo> {
		self.note_user_table(schema, table);
		self.listing.store(true, Ordering::Relaxed);
		None
	}
}

/// Pre-scanned table references for single-pass SQL lowering (`columns_stay == true`).
///
/// Wraps a preloaded [`MemoryCatalog`] and records any catalog access that missed the preloaded
/// snapshot (for example a table referenced only inside a scalar subquery, a `regclass`/catalog
/// function calling `constraint_tables`, a user-defined enum/domain/composite cast, or MySQL
/// `MATCH ... AGAINST`). When no misses occur — the common path for `SELECT`/`INSERT`/`UPDATE`/
/// `DELETE` — lowering completes in a single pass instead of two.
pub(super) struct TrackingCatalog<'a> {
	inner: &'a MemoryCatalog,
	preloaded: BTreeSet<String>,
	missed_tables: Mutex<BTreeSet<String>>,
	missed_listing: AtomicBool,
	missed_user_types: AtomicBool,
	missed_fulltext: AtomicBool,
	missed_metadata: AtomicBool,
	missed_schemas: AtomicBool,
}

impl<'a> TrackingCatalog<'a> {
	pub(super) fn new(inner: &'a MemoryCatalog, preloaded: &[String]) -> Self {
		Self {
			inner,
			preloaded: preloaded.iter().cloned().collect(),
			missed_tables: Mutex::new(BTreeSet::new()),
			missed_listing: AtomicBool::new(false),
			missed_user_types: AtomicBool::new(false),
			missed_fulltext: AtomicBool::new(false),
			missed_metadata: AtomicBool::new(false),
			missed_schemas: AtomicBool::new(false),
		}
	}

	fn note_table(&self, schema: Option<&str>, table: &str) {
		if EmptyCatalog.get_table(schema, table).is_some() {
			if matches!(table, "pg_type" | "pg_enum") {
				self.missed_user_types.store(true, Ordering::Relaxed);
			}
			if matches!(
				table,
				"pg_namespace"
					| "pg_catalog.pg_namespace"
					| "pg_database" | "pg_catalog.pg_database"
					| "schemata" | "information_schema.schemata"
			) {
				self.missed_schemas.store(true, Ordering::Relaxed);
			}
			if surrealdb_sqlplan::catalog::system::lists_user_tables(schema, table) {
				self.missed_listing.store(true, Ordering::Relaxed);
			}
		} else if !self.preloaded.contains(table) {
			self.missed_tables
				.lock()
				.unwrap_or_else(PoisonError::into_inner)
				.insert(table.to_owned());
		}
	}

	pub(super) fn missed_listing(&self) -> bool {
		self.missed_listing.load(Ordering::Relaxed)
	}

	pub(super) fn missed_user_types(&self) -> bool {
		self.missed_user_types.load(Ordering::Relaxed)
	}

	pub(super) fn missed_fulltext(&self) -> bool {
		self.missed_fulltext.load(Ordering::Relaxed)
	}

	pub(super) fn missed_metadata(&self) -> bool {
		self.missed_metadata.load(Ordering::Relaxed)
	}

	pub(super) fn missed_schemas(&self) -> bool {
		self.missed_schemas.load(Ordering::Relaxed)
	}

	pub(super) fn into_missed_tables(self) -> Vec<String> {
		self.missed_tables
			.into_inner()
			.unwrap_or_else(PoisonError::into_inner)
			.into_iter()
			.collect()
	}
}

impl BinderCatalog for TrackingCatalog<'_> {
	fn parameter_type(&self, number: usize) -> Option<ParameterType> {
		self.inner.parameter_type(number)
	}

	fn bound_parameter_type(&self, number: usize) -> Option<i32> {
		self.inner.bound_parameter_type(number)
	}

	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		self.note_table(schema, name);
		self.inner.get_table(schema, name)
	}

	fn enum_type(&self, name: &str) -> Option<surrealdb_sqlplan::EnumType> {
		self.missed_user_types.store(true, Ordering::Relaxed);
		self.inner.enum_type(name)
	}

	fn enum_types(&self) -> Vec<surrealdb_sqlplan::EnumType> {
		self.missed_user_types.store(true, Ordering::Relaxed);
		self.inner.enum_types()
	}

	fn domain_type(&self, name: &str) -> Option<surrealdb_sqlplan::DomainType> {
		self.missed_user_types.store(true, Ordering::Relaxed);
		self.inner.domain_type(name)
	}

	fn composite_type(&self, name: &str) -> Option<surrealdb_sqlplan::CompositeType> {
		self.missed_user_types.store(true, Ordering::Relaxed);
		self.inner.composite_type(name)
	}

	fn domain_types(&self) -> Vec<surrealdb_sqlplan::DomainType> {
		self.missed_user_types.store(true, Ordering::Relaxed);
		self.inner.domain_types()
	}

	fn composite_types(&self) -> Vec<surrealdb_sqlplan::CompositeType> {
		self.missed_user_types.store(true, Ordering::Relaxed);
		self.inner.composite_types()
	}

	fn current_database(&self) -> Option<&str> {
		self.inner.current_database()
	}

	fn requires_database_qualifier(&self) -> bool {
		self.inner.requires_database_qualifier()
	}

	fn allows_foreign_database(&self, db: &str) -> bool {
		self.inner.allows_foreign_database(db)
	}

	fn allows_temp_table(&self, name: &str) -> bool {
		self.inner.allows_temp_table(name)
	}

	fn foreign_rows_param(&self, db: &str, table: &str) -> Option<String> {
		self.inner.foreign_rows_param(db, table)
	}

	fn has_foreign_rows(&self) -> bool {
		self.inner.has_foreign_rows()
	}

	fn connection_database(&self) -> Option<&str> {
		self.inner.connection_database()
	}

	fn all_tables(&self) -> Vec<TableSchema> {
		self.missed_listing.store(true, Ordering::Relaxed);
		self.inner.all_tables()
	}

	fn schemas(&self) -> Vec<String> {
		self.missed_schemas.store(true, Ordering::Relaxed);
		self.inner.schemas()
	}

	fn roles(&self) -> Vec<surrealdb_sqlplan::RoleInfo> {
		self.missed_schemas.store(true, Ordering::Relaxed);
		self.inner.roles()
	}

	fn user_sequences(&self) -> Vec<surrealdb_sqlplan::SequenceInfo> {
		self.missed_schemas.store(true, Ordering::Relaxed);
		self.inner.user_sequences()
	}

	fn other_databases(&self) -> Vec<(String, Vec<TableSchema>)> {
		self.inner.other_databases()
	}

	fn sql_view(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<surrealdb_sqlplan::SqlViewInfo> {
		self.note_table(schema, table);
		self.inner.sql_view(schema, table)
	}

	fn lists_every_table(&self) -> bool {
		self.inner.lists_every_table()
	}

	fn metadata_table(&self) -> Option<bool> {
		self.missed_metadata.store(true, Ordering::Relaxed);
		self.inner.metadata_table()
	}

	fn constraint_tables(&self) -> Vec<TableSchema> {
		self.missed_listing.store(true, Ordering::Relaxed);
		self.inner.constraint_tables()
	}

	fn generates_key(&self, schema: Option<&str>, table: &str) -> bool {
		self.note_table(schema, table);
		self.inner.generates_key(schema, table)
	}

	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::GeneratedColumn> {
		self.note_table(schema, table);
		self.inner.column_generated(schema, table, column)
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.note_table(schema, table);
		self.inner.column_collation(schema, table, column)
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		self.note_table(schema, table);
		self.inner.record_id_column(schema, table)
	}

	fn declared_column_types(&self, schema: Option<&str>, table: &str) -> Vec<(String, SqlType)> {
		self.note_table(schema, table);
		self.inner.declared_column_types(schema, table)
	}

	fn column_sql_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<DeclaredSqlType> {
		self.note_table(schema, table);
		self.inner.column_sql_type(schema, table, column)
	}

	fn declared_sql_types(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, DeclaredSqlType)> {
		self.note_table(schema, table);
		self.inner.declared_sql_types(schema, table)
	}

	fn write_type(&self, schema: Option<&str>, table: &str, column: &str) -> SqlType {
		self.note_table(schema, table);
		self.inner.write_type(schema, table, column)
	}

	fn column_type(&self, schema: Option<&str>, table: &str, column: &str) -> SqlType {
		self.note_table(schema, table);
		self.inner.column_type(schema, table, column)
	}

	fn defers_schema_checks(&self) -> bool {
		self.inner.defers_schema_checks()
	}

	fn foreign_key_checks(&self) -> bool {
		self.inner.foreign_key_checks()
	}

	fn link_table(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.note_table(schema, table);
		self.inner.link_table(schema, table, column)
	}

	fn link_admits_none(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		self.note_table(schema, table);
		self.inner.link_admits_none(schema, table, column)
	}

	fn column_enum(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::EnumColumn> {
		self.note_table(schema, table);
		self.inner.column_enum(schema, table, column)
	}

	fn column_composite(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.note_table(schema, table);
		self.inner.column_composite(schema, table, column)
	}

	fn null_columns(&self, schema: Option<&str>, table: &str) -> Vec<String> {
		self.note_table(schema, table);
		self.inner.null_columns(schema, table)
	}

	fn positional_columns(&self, schema: Option<&str>, table: &str) -> Option<Vec<String>> {
		self.note_table(schema, table);
		self.inner.positional_columns(schema, table)
	}

	fn default_columns(&self, schema: Option<&str>, table: &str) -> Vec<(String, Expr)> {
		self.note_table(schema, table);
		self.inner.default_columns(schema, table)
	}

	fn column_shape(&self, schema: Option<&str>, table: &str, column: &str) -> Option<ColumnShape> {
		self.note_table(schema, table);
		self.inner.column_shape(schema, table, column)
	}

	fn vector_dimension(&self, schema: Option<&str>, table: &str, column: &str) -> Option<usize> {
		self.note_table(schema, table);
		self.inner.vector_dimension(schema, table, column)
	}

	fn hnsw_indexes(&self, schema: Option<&str>, table: &str) -> Vec<(String, VectorMetric)> {
		self.note_table(schema, table);
		self.inner.hnsw_indexes(schema, table)
	}

	fn fulltext_indexes(&self, schema: Option<&str>, table: &str) -> Vec<FulltextIndexInfo> {
		self.note_table(schema, table);
		self.missed_fulltext.store(true, Ordering::Relaxed);
		self.inner.fulltext_indexes(schema, table)
	}

	fn parameter_value(&self, number: usize) -> Option<ParameterValue> {
		self.inner.parameter_value(number)
	}

	fn current_principal(&self) -> Option<SqlPrincipal> {
		self.inner.current_principal()
	}

	fn table_security(&self, schema: Option<&str>, table: &str) -> Option<TableSecurityInfo> {
		self.note_table(schema, table);
		self.inner.table_security(schema, table)
	}
}

/// Extract referenced user tables from plain PostgreSQL `SELECT`/`INSERT`/`UPDATE`/`DELETE`
/// statements for single-pass lowering. Returns `None` if any statement is not a plain DML/query
/// statement, references a system view, or has an unresolvable table qualifier (falling back to
/// the two-pass [`RecordingCatalog`] path).
#[cfg(feature = "postgres")]
pub(super) fn prescan_pgsql_tables(
	stmts: &[surrealdb_pgsql::ast::stmt::Statement],
	active_db: Option<&str>,
) -> Option<Vec<String>> {
	use surrealdb_pgsql::ast::stmt::{SelectStmt, Statement, TableRef, WithClause};

	let mut db_cat = MemoryCatalog::new();
	db_cat.set_database(active_db.map(str::to_owned));
	let mut tables = BTreeSet::new();

	fn add_qname(
		parts: &[String],
		db_cat: &MemoryCatalog,
		ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		if parts.len() == 1 && ctes.contains(&parts[0]) {
			return Some(());
		}
		let (schema, name) =
			surrealdb_sqlplan::resolve_pgsql_table_name(parts, Some(db_cat)).ok()?;
		if EmptyCatalog.get_table(schema.as_deref(), &name).is_some() {
			return None;
		}
		out.insert(name);
		Some(())
	}

	fn scan_with(
		with: &Option<WithClause>,
		db_cat: &MemoryCatalog,
		outer_ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<BTreeSet<String>> {
		let mut ctes = outer_ctes.clone();
		if let Some(with) = with {
			if with.recursive {
				return None;
			}
			for cte in &with.ctes {
				ctes.insert(cte.name.clone());
				scan_stmt(&cte.query, db_cat, &ctes, out)?;
			}
		}
		Some(ctes)
	}

	fn scan_tref(
		tr: &TableRef,
		db_cat: &MemoryCatalog,
		ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		match tr {
			TableRef::Table {
				name,
				..
			} => add_qname(&name.parts, db_cat, ctes, out),
			TableRef::Subquery {
				query,
				..
			} => scan_select(query, db_cat, ctes, out),
			TableRef::Join {
				left,
				right,
				..
			} => {
				scan_tref(left, db_cat, ctes, out)?;
				scan_tref(right, db_cat, ctes, out)
			}
			TableRef::Function {
				..
			}
			| TableRef::JsonTable(_) => Some(()),
			TableRef::GraphTable {
				..
			} => None,
		}
	}

	fn scan_select(
		sel: &SelectStmt,
		db_cat: &MemoryCatalog,
		outer_ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		let ctes = scan_with(&sel.with, db_cat, outer_ctes, out)?;
		if let Some(group) = &sel.group {
			scan_select(group, db_cat, &ctes, out)?;
		}
		for tr in &sel.from {
			scan_tref(tr, db_cat, &ctes, out)?;
		}
		if let Some(set_op) = &sel.set_op {
			scan_select(&set_op.right, db_cat, &ctes, out)?;
		}
		Some(())
	}

	fn scan_stmt(
		stmt: &Statement,
		db_cat: &MemoryCatalog,
		outer_ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		if let Statement::Select(sel) = stmt {
			scan_select(sel, db_cat, outer_ctes, out)
		} else if let Statement::Insert(ins) = stmt {
			let ctes = scan_with(&ins.with, db_cat, outer_ctes, out)?;
			add_qname(&ins.relation.parts, db_cat, &BTreeSet::new(), out)?;
			if let Some(query) = &ins.query {
				scan_select(query, db_cat, &ctes, out)?;
			}
			Some(())
		} else if let Statement::Update(upd) = stmt {
			let ctes = scan_with(&upd.with, db_cat, outer_ctes, out)?;
			add_qname(&upd.relation.parts, db_cat, &BTreeSet::new(), out)?;
			if let Some(from) = &upd.from {
				for tr in from {
					scan_tref(tr, db_cat, &ctes, out)?;
				}
			}
			Some(())
		} else if let Statement::Delete(del) = stmt {
			let ctes = scan_with(&del.with, db_cat, outer_ctes, out)?;
			add_qname(&del.relation.parts, db_cat, &BTreeSet::new(), out)?;
			if let Some(using) = &del.using {
				for tr in using {
					scan_tref(tr, db_cat, &ctes, out)?;
				}
			}
			Some(())
		} else {
			None
		}
	}

	if stmts.is_empty() {
		return None;
	}
	let empty_ctes = BTreeSet::new();
	for stmt in stmts {
		scan_stmt(stmt, &db_cat, &empty_ctes, &mut tables)?;
	}
	Some(tables.into_iter().collect())
}

/// Extract referenced user tables from plain MySQL `SELECT`/`INSERT`/`UPDATE`/`DELETE`
/// statements for single-pass lowering. Returns `None` for DDL, `REPLACE`, system views, or
/// unresolvable qualifiers (falling back to two-pass [`RecordingCatalog`]).
#[cfg(feature = "mysql")]
pub(super) fn prescan_mysql_tables(
	stmts: &[surrealdb_mysql::ast::stmt::Statement],
	active_db: Option<&str>,
) -> Option<Vec<String>> {
	use surrealdb_mysql::ast::stmt::{SelectStmt, Statement, TableRef};

	let mut db_cat = MemoryCatalog::new();
	db_cat.set_database(active_db.map(str::to_owned));
	let mut tables = BTreeSet::new();

	fn add_qname(
		parts: &[String],
		db_cat: &MemoryCatalog,
		ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		if parts.len() == 1 && ctes.contains(&parts[0].to_ascii_lowercase()) {
			return Some(());
		}
		let (schema, name) =
			surrealdb_sqlplan::resolve_mysql_table_name(parts, Some(db_cat)).ok()?;
		if EmptyCatalog.get_table(schema.as_deref(), &name).is_some() {
			return None;
		}
		out.insert(name);
		Some(())
	}

	fn scan_tref(
		tr: &TableRef,
		db_cat: &MemoryCatalog,
		ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		match tr {
			TableRef::Table {
				name,
				..
			} => add_qname(&name.parts, db_cat, ctes, out),
			TableRef::Subquery {
				subquery,
				..
			} => scan_select(subquery, db_cat, ctes, out),
			TableRef::Join {
				left,
				right,
				..
			} => {
				scan_tref(left, db_cat, ctes, out)?;
				scan_tref(right, db_cat, ctes, out)
			}
		}
	}

	fn scan_select(
		sel: &SelectStmt,
		db_cat: &MemoryCatalog,
		outer_ctes: &BTreeSet<String>,
		out: &mut BTreeSet<String>,
	) -> Option<()> {
		let mut ctes = outer_ctes.clone();
		if let Some(with) = &sel.with {
			if with.recursive {
				return None;
			}
			for cte in &with.ctes {
				ctes.insert(cte.name.to_ascii_lowercase());
				scan_select(&cte.query, db_cat, &ctes, out)?;
			}
		}
		if let Some(group) = &sel.group {
			scan_select(group, db_cat, &ctes, out)?;
		}
		if let Some(from) = &sel.from {
			scan_tref(from, db_cat, &ctes, out)?;
		}
		if let Some(set_op) = &sel.set_op {
			scan_select(&set_op.right, db_cat, &ctes, out)?;
		}
		Some(())
	}

	if stmts.is_empty() {
		return None;
	}
	let empty_ctes = BTreeSet::new();
	for stmt in stmts {
		if let Statement::Select(sel) = stmt {
			scan_select(sel, &db_cat, &empty_ctes, &mut tables)?;
		} else if let Statement::Insert(ins) = stmt {
			add_qname(&ins.table.parts, &db_cat, &empty_ctes, &mut tables)?;
			if let Some(query) = &ins.query {
				scan_select(query, &db_cat, &empty_ctes, &mut tables)?;
			}
		} else if let Statement::Update(upd) = stmt {
			scan_tref(&upd.table, &db_cat, &empty_ctes, &mut tables)?;
		} else if let Statement::Delete(del) = stmt {
			add_qname(&del.table.parts, &db_cat, &empty_ctes, &mut tables)?;
		} else {
			return None;
		}
	}
	Some(tables.into_iter().collect())
}

/// Whether the database `ns`/`db` holds the table of the metadata rows. A database that does not
/// exist holds none.
pub(super) async fn holds_metadata_table(txn: &Transaction, ns: &str, db: &str) -> Result<bool> {
	use crate::catalog::providers::TableProvider;
	let name = TableName::from(surrealdb_sqlplan::catalog::metadata::TABLE);
	Ok(txn.get_tb_by_name(ns, db, &name, None).await?.is_some())
}

/// User-defined PostgreSQL schema names registered in `__sql_metadata` for `ns`/`db`, sorted.
pub(super) async fn user_schemas(txn: &Transaction, ns: &str, db: &str) -> Result<Vec<String>> {
	use std::borrow::Cow;

	use surrealdb_sqlplan::catalog::metadata::{Object as MetadataObject, TABLE as METADATA_TABLE};

	use crate::key::schema::{RecordKey, RecordPrefix};
	use crate::key::{KVKey, KVKeyDecode};
	use crate::val::{Array, Object as ValObject, RecordIdKey, Value};

	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Vec::new());
	};
	let meta_tb = TableName::from(METADATA_TABLE);
	if txn.get_tb_by_name(ns, db, &meta_tb, None).await?.is_none() {
		return Ok(Vec::new());
	}
	let start_id = RecordIdKey::Array(Array(vec![
		Value::from(MetadataObject::Schema.as_str()),
		Value::from(""),
	]));
	let end_id = RecordIdKey::Array(Array(vec![
		Value::from(MetadataObject::Schema.as_str()),
		Value::from(""),
		Value::Object(ValObject::default()),
	]));
	let start = RecordKey::new(
		database.namespace_id,
		database.database_id,
		Cow::Borrowed(&meta_tb),
		Cow::Owned(start_id),
	)
	.encode_key()?;
	let end = RecordKey::new(
		database.namespace_id,
		database.database_id,
		Cow::Borrowed(&meta_tb),
		Cow::Owned(end_id),
	)
	.encode_key()?;
	let table_range = RecordPrefix {
		ns: database.namespace_id,
		db: database.database_id,
		tb: Cow::Borrowed(&meta_tb),
	}
	.range()?;
	let range = table_range.part(start.as_slice(), end.as_slice());
	let raw = txn.scan_raw(range, u32::MAX, 0, None).await?;
	let mut names = Vec::with_capacity(raw.len());
	for (key_bytes, _) in &raw {
		let Ok(decoded) = RecordKey::decode_key(key_bytes) else {
			continue;
		};
		if let RecordIdKey::Array(arr) = decoded.id.as_ref()
			&& let [Value::String(obj), Value::String(tbl), Value::String(name)] = arr.0.as_slice()
			&& obj.as_str() == MetadataObject::Schema.as_str()
			&& tbl.as_str().is_empty()
		{
			names.push(name.as_str().to_owned());
		}
	}
	names.sort();
	names.dedup();
	Ok(names)
}

/// User-defined PostgreSQL roles registered in `__sql_metadata` for `ns`/`db`, sorted by name.
pub(super) async fn user_roles(
	txn: &Transaction,
	ns: &str,
	db: &str,
) -> Result<Vec<surrealdb_sqlplan::RoleInfo>> {
	use std::borrow::Cow;

	use surrealdb_sqlplan::catalog::metadata::{
		Key as MetadataKey, Object as MetadataObject, Row as MetadataRow, TABLE as METADATA_TABLE,
	};

	use crate::key::schema::{RecordKey, RecordPrefix};
	use crate::key::{KVKey, KVKeyDecode};
	use crate::kvs::CachePolicy;
	use crate::val::{Array, Object as ValObject, RecordId, RecordIdKey, Value};

	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Vec::new());
	};
	let meta_tb = TableName::from(METADATA_TABLE);
	if txn.get_tb_by_name(ns, db, &meta_tb, None).await?.is_none() {
		return Ok(Vec::new());
	}
	let start_id = RecordIdKey::Array(Array(vec![
		Value::from(MetadataObject::Role.as_str()),
		Value::from(""),
	]));
	let end_id = RecordIdKey::Array(Array(vec![
		Value::from(MetadataObject::Role.as_str()),
		Value::from(""),
		Value::Object(ValObject::default()),
	]));
	let start = RecordKey::new(
		database.namespace_id,
		database.database_id,
		Cow::Borrowed(&meta_tb),
		Cow::Owned(start_id),
	)
	.encode_key()?;
	let end = RecordKey::new(
		database.namespace_id,
		database.database_id,
		Cow::Borrowed(&meta_tb),
		Cow::Owned(end_id),
	)
	.encode_key()?;
	let table_range = RecordPrefix {
		ns: database.namespace_id,
		db: database.database_id,
		tb: Cow::Borrowed(&meta_tb),
	}
	.range()?;
	let range = table_range.part(start.as_slice(), end.as_slice());
	let raw = txn.scan_raw(range, u32::MAX, 0, None).await?;
	let mut entries: Vec<(MetadataKey, RecordId)> = Vec::new();
	for (key_bytes, _) in &raw {
		let Ok(decoded) = RecordKey::decode_key(key_bytes) else {
			continue;
		};
		if let RecordIdKey::Array(arr) = decoded.id.as_ref()
			&& let [Value::String(obj), Value::String(tbl), Value::String(name)] = arr.0.as_slice()
			&& obj.as_str() == MetadataObject::Role.as_str()
			&& tbl.as_str().is_empty()
		{
			let meta_key = MetadataKey::role(name.as_str());
			let rid = RecordId {
				table: meta_tb.clone(),
				key: decoded.id.into_owned(),
			};
			entries.push((meta_key, rid));
		}
	}
	if entries.is_empty() {
		return Ok(Vec::new());
	}
	let ids: Vec<RecordId> = entries.iter().map(|(_, rid)| rid.clone()).collect();
	let records = txn
		.get_records(database.namespace_id, database.database_id, &ids, None, CachePolicy::ReadOnly)
		.await?;
	let mut roles = Vec::with_capacity(entries.len());
	for ((meta_key, _), record) in entries.into_iter().zip(records.iter()) {
		let Some(doc) = document_of(&record.data) else {
			continue;
		};
		if let Some(MetadataRow::Role {
			superuser,
			inherit,
			create_role,
			create_db,
			can_login,
			replication,
			bypass_rls,
			conn_limit,
		}) = MetadataRow::of_document(&meta_key, &doc)
		{
			roles.push(surrealdb_sqlplan::RoleInfo {
				name: meta_key.name,
				superuser,
				inherit,
				create_role,
				create_db,
				can_login,
				replication,
				bypass_rls,
				conn_limit,
			});
		}
	}
	roles.sort_by(|a, b| a.name.cmp(&b.name));
	Ok(roles)
}

/// Standalone user-defined PostgreSQL sequences persisted in `__sql_metadata` under
/// `['sequence', '', name]`.
pub(super) async fn user_sequences(
	txn: &Transaction,
	ns: &str,
	db: &str,
) -> Result<Vec<surrealdb_sqlplan::SequenceInfo>> {
	use std::borrow::Cow;

	use surrealdb_sqlplan::catalog::metadata::{
		Key as MetadataKey, Object as MetadataObject, Row as MetadataRow, TABLE as METADATA_TABLE,
	};

	use crate::key::schema::{RecordKey, RecordPrefix};
	use crate::key::{KVKey, KVKeyDecode};
	use crate::kvs::CachePolicy;
	use crate::val::{Array, Object as ValObject, RecordId, RecordIdKey, Value};

	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Vec::new());
	};
	let meta_tb = TableName::from(METADATA_TABLE);
	if txn.get_tb_by_name(ns, db, &meta_tb, None).await?.is_none() {
		return Ok(Vec::new());
	}
	let start_id = RecordIdKey::Array(Array(vec![
		Value::from(MetadataObject::Sequence.as_str()),
		Value::from(""),
	]));
	let end_id = RecordIdKey::Array(Array(vec![
		Value::from(MetadataObject::Sequence.as_str()),
		Value::from(""),
		Value::Object(ValObject::default()),
	]));
	let start = RecordKey::new(
		database.namespace_id,
		database.database_id,
		Cow::Borrowed(&meta_tb),
		Cow::Owned(start_id),
	)
	.encode_key()?;
	let end = RecordKey::new(
		database.namespace_id,
		database.database_id,
		Cow::Borrowed(&meta_tb),
		Cow::Owned(end_id),
	)
	.encode_key()?;
	let table_range = RecordPrefix {
		ns: database.namespace_id,
		db: database.database_id,
		tb: Cow::Borrowed(&meta_tb),
	}
	.range()?;
	let range = table_range.part(start.as_slice(), end.as_slice());
	let raw = txn.scan_raw(range, u32::MAX, 0, None).await?;
	let mut entries: Vec<(MetadataKey, RecordId)> = Vec::new();
	for (key_bytes, _) in &raw {
		let Ok(decoded) = RecordKey::decode_key(key_bytes) else {
			continue;
		};
		if let RecordIdKey::Array(arr) = decoded.id.as_ref()
			&& let [Value::String(obj), Value::String(tbl), Value::String(name)] = arr.0.as_slice()
			&& obj.as_str() == MetadataObject::Sequence.as_str()
			&& tbl.as_str().is_empty()
		{
			let meta_key = MetadataKey::sequence(name.as_str());
			let rid = RecordId {
				table: meta_tb.clone(),
				key: decoded.id.into_owned(),
			};
			entries.push((meta_key, rid));
		}
	}
	if entries.is_empty() {
		return Ok(Vec::new());
	}
	let ids: Vec<RecordId> = entries.iter().map(|(_, rid)| rid.clone()).collect();
	let records = txn
		.get_records(database.namespace_id, database.database_id, &ids, None, CachePolicy::ReadOnly)
		.await?;
	let mut seqs = Vec::with_capacity(entries.len());
	for ((meta_key, _), record) in entries.into_iter().zip(records.iter()) {
		let Some(doc) = document_of(&record.data) else {
			continue;
		};
		if let Some(MetadataRow::SequenceMeta {
			schema,
			data_type,
			start,
			increment,
			min_value,
			max_value,
			cache,
			cycle,
		}) = MetadataRow::of_document(&meta_key, &doc)
		{
			seqs.push(surrealdb_sqlplan::SequenceInfo {
				name: meta_key.name,
				schema,
				data_type,
				start,
				increment,
				min_value,
				max_value,
				cache,
				cycle,
			});
		}
	}
	seqs.sort_by(|a, b| a.name.cmp(&b.name));
	Ok(seqs)
}

/// Load persisted SQL ACL (`GRANT`/`REVOKE`) and RLS (`rls`/`policy`) security metadata from
/// `__sql_metadata` for `ns`/`db`, keyed by table name.
///
/// SECURITY (SECURITY_GUIDE.md Appendix B): This reader runs with datastore authority so that
/// non-owner / record-auth sessions cannot evade ACLs or RLS, and it fails closed (returning an
/// error) if any stored `rls`, `grant`, or `policy` row cannot be decoded.
pub(super) async fn load_table_security(
	txn: &Transaction,
	ns: &str,
	db: &str,
) -> Result<std::collections::HashMap<String, TableSecurityInfo>> {
	use std::borrow::Cow;
	use std::collections::HashMap;

	use surrealdb_sqlplan::catalog::metadata::{Object as MetadataObject, TABLE as METADATA_TABLE};

	use crate::key::schema::{RecordKey, RecordPrefix};
	use crate::key::{KVKey, KVKeyDecode};
	use crate::kvs::CachePolicy;
	use crate::val::{Array, Object as ValObject, RecordId, RecordIdKey, Value};

	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(HashMap::new());
	};
	let meta_tb = TableName::from(METADATA_TABLE);
	if txn.get_tb_by_name(ns, db, &meta_tb, None).await?.is_none() {
		return Ok(HashMap::new());
	}

	let table_range = RecordPrefix {
		ns: database.namespace_id,
		db: database.database_id,
		tb: Cow::Borrowed(&meta_tb),
	}
	.range()?;

	let mut entries: Vec<(MetadataKey, RecordId)> = Vec::new();
	for obj in [MetadataObject::Rls, MetadataObject::Grant, MetadataObject::Policy] {
		let start_id = RecordIdKey::Array(Array(vec![Value::from(obj.as_str())]));
		let end_id = RecordIdKey::Array(Array(vec![
			Value::from(obj.as_str()),
			Value::Object(ValObject::default()),
		]));
		let start = RecordKey::new(
			database.namespace_id,
			database.database_id,
			Cow::Borrowed(&meta_tb),
			Cow::Owned(start_id),
		)
		.encode_key()?;
		let end = RecordKey::new(
			database.namespace_id,
			database.database_id,
			Cow::Borrowed(&meta_tb),
			Cow::Owned(end_id),
		)
		.encode_key()?;
		let range = table_range.part(start.as_slice(), end.as_slice());
		let raw = txn.scan_raw(range, u32::MAX, 0, None).await?;
		for (key_bytes, _) in &raw {
			let decoded = RecordKey::decode_key(key_bytes).map_err(|err| {
				anyhow::anyhow!("corrupt SQL security metadata key in __sql_metadata: {err}")
			})?;
			let RecordIdKey::Array(arr) = decoded.id.as_ref() else {
				continue;
			};
			let [Value::String(kind), Value::String(tbl), Value::String(name)] = arr.0.as_slice()
			else {
				continue;
			};
			if kind.as_str() != obj.as_str() {
				continue;
			}
			let meta_key = match obj {
				MetadataObject::Rls => MetadataKey::rls(tbl.as_str()),
				MetadataObject::Grant => MetadataKey::grant(tbl.as_str(), name.as_str()),
				MetadataObject::Policy => MetadataKey::policy(tbl.as_str(), name.as_str()),
				MetadataObject::Table
				| MetadataObject::Event
				| MetadataObject::Index
				| MetadataObject::Field
				| MetadataObject::ColumnOrder
				| MetadataObject::Schema
				| MetadataObject::Comment
				| MetadataObject::Collation
				| MetadataObject::Role
				| MetadataObject::SqlView
				| MetadataObject::Sequence
				| MetadataObject::IndexMeta
				| MetadataObject::PrimaryKey
				| MetadataObject::LinkMeta => continue,
			};
			let rid = RecordId {
				table: meta_tb.clone(),
				key: decoded.id.into_owned(),
			};
			entries.push((meta_key, rid));
		}
	}

	if entries.is_empty() {
		return Ok(HashMap::new());
	}

	let ids: Vec<RecordId> = entries.iter().map(|(_, rid)| rid.clone()).collect();
	let records = txn
		.get_records(database.namespace_id, database.database_id, &ids, None, CachePolicy::ReadOnly)
		.await?;
	let mut map: HashMap<String, TableSecurityInfo> = HashMap::new();
	for ((meta_key, _), record) in entries.into_iter().zip(records.iter()) {
		let Some(doc) = document_of(&record.data) else {
			anyhow::bail!(
				"corrupt SQL security metadata document for table '{}' — failing closed",
				meta_key.table
			);
		};
		let Some(row) = MetadataRow::of_document(&meta_key, &doc) else {
			anyhow::bail!(
				"unsupported or corrupt SQL security metadata row for table '{}' — failing closed",
				meta_key.table
			);
		};
		let entry = map.entry(meta_key.table.clone()).or_default();
		match row {
			MetadataRow::TableRls {
				enabled,
				forced,
				acl_enforced,
			} => {
				entry.rls_enabled = enabled;
				entry.rls_forced = forced;
				entry.acl_enforced = acl_enforced;
			}
			MetadataRow::TableGrant {
				privileges,
				column_privileges,
			} => {
				entry.grants.push(TableGrantInfo {
					grantee: meta_key.name,
					privileges,
					column_privileges,
				});
			}
			MetadataRow::RlsPolicy {
				permissive,
				command,
				roles,
				using_expr,
				check_expr,
			} => {
				entry.policies.push(RlsPolicyInfo {
					name: meta_key.name,
					permissive,
					command,
					roles,
					using_expr,
					check_expr,
				});
			}
			MetadataRow::MaterializedView {
				..
			}
			| MetadataRow::RecordIdColumn {
				..
			}
			| MetadataRow::ForeignKey {
				..
			}
			| MetadataRow::Check {
				..
			}
			| MetadataRow::Exclusion {
				..
			}
			| MetadataRow::HiddenIndex
			| MetadataRow::Role {
				..
			}
			| MetadataRow::SqlView {
				..
			}
			| MetadataRow::SequenceMeta {
				..
			}
			| MetadataRow::IndexMeta {
				..
			}
			| MetadataRow::PrimaryKeyName {
				..
			}
			| MetadataRow::LinkForeignKeyActions {
				..
			}
			| MetadataRow::FulltextMember {
				..
			}
			| MetadataRow::ColumnGenerated {
				..
			}
			| MetadataRow::ObjectComment {
				..
			}
			| MetadataRow::ColumnOrder {
				..
			}
			| MetadataRow::Schema
			| MetadataRow::ColumnCollation {
				..
			} => {
				anyhow::bail!(
					"unexpected SQL metadata variant under security prefix for table '{}' — \
					 failing closed",
					meta_key.table
				);
			}
		}
	}
	for sec in map.values_mut() {
		sec.grants.sort_by(|a, b| a.grantee.cmp(&b.grantee));
		sec.policies.sort_by(|a, b| a.name.cmp(&b.name));
	}
	Ok(map)
}

/// Declared SQL types of top-level fields on `table`, for typed bulk ingest (`COPY FROM STDIN`).
pub(super) async fn table_column_types(
	txn: &Transaction,
	ns: &str,
	db: &str,
	table: &str,
) -> Result<(Vec<(String, SqlType)>, Option<String>)> {
	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok((Vec::new(), None));
	};
	let (record_id_col, column_order) = if holds_metadata_table(txn, ns, db).await? {
		let table_key = MetadataKey::table(table);
		let order_key = MetadataKey::column_order(table);
		let mut rows = metadata_rows(
			txn,
			database.namespace_id,
			database.database_id,
			&[table_key.clone(), order_key.clone()],
		)
		.await?;
		let rid = rows.remove(&table_key).and_then(|row| {
			if let MetadataRow::RecordIdColumn {
				column,
			} = row
			{
				Some(column)
			} else {
				None
			}
		});
		let order = rows.remove(&order_key).and_then(|row| {
			if let MetadataRow::ColumnOrder {
				columns,
			} = row
			{
				Some(columns)
			} else {
				None
			}
		});
		(rid, order)
	} else {
		(None, None)
	};
	let user_types = {
		use crate::catalog::providers::TypeProvider;
		txn.all_db_types(database.namespace_id, database.database_id, None).await?
	};
	let tb_name = TableName::from(table);
	let fields = column_fields(txn, database.namespace_id, database.database_id, &tb_name).await?;
	let mut out = Vec::with_capacity(fields.len());
	for field in fields.iter() {
		if field.is_key_part() {
			continue;
		}
		let Some(column) = field.name.field_name() else {
			continue;
		};
		let sql_type = if let Some(declared) = declared_sql_type(field) {
			if declared.json_flavour().is_some() {
				SqlType::Json
			} else if let Some(kind) = &field.field_kind {
				let resolved = resolved_kind(kind, &user_types);
				scalar_type(&resolved)
			} else {
				SqlType::Unknown
			}
		} else if let Some(kind) = &field.field_kind {
			let resolved = resolved_kind(kind, &user_types);
			scalar_type(&resolved)
		} else {
			SqlType::Unknown
		};
		if sql_type != SqlType::Unknown {
			let sql_col = if column == "id" {
				record_id_col.as_deref().unwrap_or("id")
			} else {
				column
			};
			out.push((sql_col.to_owned(), sql_type));
		}
	}
	if let Some(order) = column_order {
		out.sort_by_key(|(col, _)| order.iter().position(|name| name == col).unwrap_or(usize::MAX));
	}
	Ok((out, record_id_col))
}

/// The types of the database `ns`/`db`, as the enum, domain and composite types PostgreSQL
/// knows them by. A database that does not exist has none.
pub(super) async fn user_types(
	txn: &Transaction,
	ns: &str,
	db: &str,
) -> Result<surrealdb_sqlplan::UserTypes> {
	use crate::catalog::providers::TypeProvider;
	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Default::default());
	};
	let definitions = txn.all_db_types(database.namespace_id, database.database_id, None).await?;
	Ok(sql_user_types(&definitions))
}

/// The types of `definitions`, as the lowering describes them.
fn sql_user_types(definitions: &[crate::catalog::TypeDefinition]) -> surrealdb_sqlplan::UserTypes {
	let mut types = surrealdb_sqlplan::UserTypes::default();
	for definition in definitions {
		match sql_user_type(definition) {
			surrealdb_sqlplan::UserType::Enum(enumeration) => types.enums.push(enumeration),
			surrealdb_sqlplan::UserType::Domain(domain) => types.domains.push(domain),
			surrealdb_sqlplan::UserType::Composite(composite) => types.composites.push(composite),
		}
	}
	types
}

/// `definition` as the lowering describes it; a union keeps the order and identity of its stored
/// labels.
fn sql_user_type(definition: &crate::catalog::TypeDefinition) -> surrealdb_sqlplan::UserType {
	if let Some(labels) = definition.union() {
		return surrealdb_sqlplan::UserType::Enum(surrealdb_sqlplan::EnumType {
			name: definition.name.to_string(),
			id: definition.id.0,
			labels: labels
				.labels
				.iter()
				.map(|l| surrealdb_sqlplan::EnumTypeLabel {
					label: l.label.clone(),
					order: l.order,
					ident: l.ident,
				})
				.collect(),
		});
	}
	surrealdb_sqlplan::UserType::of_definition(
		definition.name.as_str(),
		definition.id.0,
		&definition.kind(),
		&definition.asserts,
		definition.default.as_ref(),
		definition.sql_type.as_deref(),
	)
}

/// The type of `definitions` the kind of `field` names, alone or with `none` and `null`, with
/// whether it is a domain (`true`) or a composite type (`false`). A union type is neither.
fn declared_user_type<'a>(
	field: &FieldDefinition,
	definitions: &'a [crate::catalog::TypeDefinition],
) -> Option<(&'a str, bool)> {
	let name = named_type(field.field_kind.as_ref()?)?;
	let definition = definitions.iter().find(|definition| definition.name.as_str() == name)?;
	if definition.union().is_some() {
		return None;
	}
	Some((definition.name.as_str(), definition.is_domain()))
}

/// Whether `name` is a domain of `definitions` declared `NOT NULL`, which a base whose kind admits
/// NULL states as an assertion.
fn domain_refuses_null(definitions: &[crate::catalog::TypeDefinition], name: &str) -> bool {
	definitions.iter().filter(|definition| definition.name.as_str() == name).any(|definition| {
		matches!(
			sql_user_type(definition),
			surrealdb_sqlplan::UserType::Domain(domain) if domain.not_null
		)
	})
}

/// The type `kind` names, alone or with `none` and `null`.
fn named_type(kind: &Kind) -> Option<&str> {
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

/// `kind` with each type it names replaced by that type's body, as `definitions` define them, so
/// a column of a domain is described by the domain's base. A name `definitions` does not hold is
/// kept, and the replacement stops at a depth no definition reaches.
fn resolved_kind(kind: &Kind, definitions: &[crate::catalog::TypeDefinition]) -> Kind {
	fn resolve(kind: &Kind, definitions: &[crate::catalog::TypeDefinition], depth: u8) -> Kind {
		if depth == 0 || !kind.has_named_type() {
			return kind.clone();
		}
		if let Kind::Named(name) = kind {
			return match definitions.iter().find(|definition| definition.name.as_str() == name) {
				Some(definition) => resolve(&definition.kind(), definitions, depth - 1),
				None => kind.clone(),
			};
		}
		if let Kind::Either(kinds) = kind {
			return Kind::either(
				kinds.iter().map(|k| resolve(k, definitions, depth - 1)).collect(),
			);
		}
		if let Kind::Array(inner, len) = kind {
			return Kind::Array(Box::new(resolve(inner, definitions, depth - 1)), *len);
		}
		if let Kind::Set(inner, len) = kind {
			return Kind::Set(Box::new(resolve(inner, definitions, depth - 1)), *len);
		}
		kind.clone()
	}
	resolve(kind, definitions, 32)
}

/// Whether `name` is a union type of `definitions`.
fn names_union(definitions: &[crate::catalog::TypeDefinition], name: &str) -> bool {
	definitions
		.iter()
		.any(|definition| definition.name.as_str() == name && definition.union().is_some())
}

/// The table a field of this type links to; see [`surrealdb_sqlplan::link_target`].
fn link_target(kind: &Kind) -> Option<&str> {
	surrealdb_sqlplan::link_target(kind)
}

/// The field definitions the front ends read the columns of the table `table` from: its own, and
/// when it declares none and is a view, the fields of the one table it reads that it passes
/// through ([`view_fields`]).
///
/// A view the SQL front ends define declares no field, yet its columns are those of the table it
/// reads: they have its types, and a link column is a link in the view as it is in the table.
///
/// The views are followed from the one that is read to the table that declares fields. A view
/// that reads itself, directly or through other views, has no columns to pass through and
/// answers none: `DEFINE TABLE` defines no such view, but a catalog an earlier release wrote can
/// hold one, and it must stay readable.
async fn column_fields(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	table: &TableName,
) -> Result<Arc<[FieldDefinition]>> {
	column_fields_below(txn, ns, db, table, &mut Vec::new()).await
}

/// [`column_fields`] for a table read by the views of `above`, outermost first.
async fn column_fields_below(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	table: &TableName,
	above: &mut Vec<TableName>,
) -> Result<Arc<[FieldDefinition]>> {
	let own = txn.all_tb_fields(ns, db, table, None).await?;
	if !own.is_empty() {
		return Ok(own);
	}
	let Some(definition) = txn.get_tb(ns, db, table, None).await? else {
		return Ok(own);
	};
	passed_fields_below(txn, ns, db, &definition, above).await
}

/// The fields the view `definition` passes through from the table it reads, or none for a table
/// that is not a view.
async fn passed_fields(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	definition: &TableDefinition,
) -> Result<Arc<[FieldDefinition]>> {
	passed_fields_below(txn, ns, db, definition, &mut Vec::new()).await
}

/// [`passed_fields`] for a view read by the views of `above`, outermost first.
async fn passed_fields_below(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	definition: &TableDefinition,
	above: &mut Vec<TableName>,
) -> Result<Arc<[FieldDefinition]>> {
	let Some((fields, tables)) = view_select(definition) else {
		return Ok(Arc::from(Vec::new()));
	};
	let [source] = tables else {
		return Ok(Arc::from(Vec::new()));
	};
	above.push(definition.name.clone());
	if above.contains(source) {
		above.pop();
		return Ok(Arc::from(Vec::new()));
	}
	let source_fields = Box::pin(column_fields_below(txn, ns, db, source, above)).await?;
	above.pop();
	Ok(view_fields(&definition.name, fields, &source_fields).into())
}

/// What a view reads of the rows of its source tables: the fields its projection, its filter and
/// its group keys name, each by the field its path starts with, and whether that is all. It is not
/// for a `*`, which takes every field a row has, and not for an expression whose reads
/// [`extract_computed_deps`] cannot name.
fn view_reads(view: &ViewDefinition) -> ViewReads {
	let (fields, condition, groups) = match view {
		ViewDefinition::Materialized {
			fields,
			condition,
			..
		} => (fields, condition, None),
		ViewDefinition::Aggregated {
			fields,
			condition,
			groups,
			..
		} => (fields, condition, Some(groups)),
		ViewDefinition::Select {
			fields,
			condition,
			groups,
			..
		} => (fields, condition, groups.as_ref()),
	};
	let mut complete = true;
	let mut exprs: Vec<&Expr> = condition.iter().collect();
	match fields {
		Fields::Value(selector) => exprs.push(&selector.expr),
		Fields::Select(items) => {
			for item in items {
				match item {
					Field::All => complete = false,
					Field::Single(selector) => exprs.push(&selector.expr),
				}
			}
		}
	}
	let mut columns = BTreeSet::new();
	for expr in exprs {
		let reads = extract_computed_deps(expr);
		complete &= reads.is_complete;
		columns.extend(reads.fields);
	}
	for group in groups.into_iter().flat_map(|groups| &groups.0) {
		if let Some(Part::Field(name)) = group.0.0.first() {
			columns.insert(name.as_str().to_owned());
		} else {
			complete = false;
		}
	}
	ViewReads {
		columns: columns.into_iter().collect(),
		complete,
	}
}

/// The select list and the tables of a view the SQL front ends read the columns of: one that keeps
/// a projection of its tables or the aggregates of their groups.
fn view_select(definition: &TableDefinition) -> Option<(&Fields, &[TableName])> {
	match definition.view.as_ref()? {
		ViewDefinition::Materialized {
			fields,
			tables,
			..
		}
		| ViewDefinition::Aggregated {
			fields,
			tables,
			..
		} => Some((fields, tables)),
		ViewDefinition::Select {
			..
		} => None,
	}
}

/// The columns of an aggregated view, in the order its select list names them, when every item
/// names one.
///
/// A row of an aggregated view is keyed by its group, and the record id it is given is no column a
/// SQL client of a view expects: the columns of such a view are the items of its select list and no
/// others.
fn grouped_view_columns(definition: &TableDefinition) -> Option<Vec<String>> {
	grouped_select_names(definition.view.as_ref()?)
}

/// [`grouped_view_columns`] for the view a table is defined as.
fn grouped_select_names(view: &ViewDefinition) -> Option<Vec<String>> {
	let ViewDefinition::Aggregated {
		fields: Fields::Select(items),
		..
	} = view
	else {
		return None;
	};
	let mut names: Vec<String> = Vec::with_capacity(items.len());
	for item in items {
		let Field::Single(Selector {
			expr,
			alias,
		}) = item
		else {
			return None;
		};
		let name = match alias {
			Some(alias) => alias.field_name()?,
			None => field_read(expr)?,
		};
		if name == "id" || names.iter().any(|existing| existing == name) {
			return None;
		}
		names.push(name.to_owned());
	}
	Some(names)
}

/// `columns`, which [`table_columns`] lists with the key first, as the columns of an aggregated
/// view that selects `names`: those items in the order of the select list, typed as listed, and no
/// key.
fn grouped_columns(columns: &[ColumnInfo], names: &[String]) -> Vec<ColumnInfo> {
	names
		.iter()
		.enumerate()
		.map(|(ordinal, name)| {
			let mut column = columns
				.iter()
				.find(|column| column.name == *name)
				.cloned()
				.unwrap_or_else(|| ColumnInfo::new(name.as_str(), ordinal));
			column.ordinal = ordinal;
			column
		})
		.collect()
}

/// `columns` in the order of the select list `order` of a materialized view's query, where the
/// query names its columns: those first, as listed, then any other column, in its own order.
fn in_query_order(columns: &[ColumnInfo], order: &[String]) -> Vec<ColumnInfo> {
	if order.is_empty() {
		return columns.to_vec();
	}
	let named = order.iter().filter_map(|name| columns.iter().find(|column| column.name == *name));
	let rest = columns.iter().filter(|column| !order.contains(&column.name));
	named
		.chain(rest)
		.enumerate()
		.map(|(ordinal, column)| ColumnInfo {
			ordinal,
			..column.clone()
		})
		.collect()
}

/// The field definitions of the view `view` for the columns that read a field of its source as it
/// is, or under an alias: each takes the type of that field, and the SQL type it is declared with.
/// A column the view computes has no definition, so it is typed from its values.
///
/// `*` passes through every field of `source`. A later item of the projection replaces an earlier
/// column of the same name.
fn view_fields(
	view: &TableName,
	projection: &Fields,
	source: &[FieldDefinition],
) -> Vec<FieldDefinition> {
	let Fields::Select(items) = projection else {
		return Vec::new();
	};
	let source_field = |name: &str| {
		source.iter().find(|field| !field.is_key_part() && field.name.field_name() == Some(name))
	};
	let mut columns: Vec<FieldDefinition> = Vec::new();
	let mut put = |name: &str, from: &FieldDefinition| {
		let column = FieldDefinition {
			name: Idiom::field(name),
			table: view.clone(),
			field_kind: from.field_kind.clone(),
			sql_type: from.sql_type.clone(),
			..Default::default()
		};
		match columns.iter_mut().find(|column| column.name.field_name() == Some(name)) {
			Some(slot) => *slot = column,
			None => columns.push(column),
		}
	};
	for item in items {
		match item {
			Field::All => {
				for field in source.iter().filter(|field| !field.is_key_part()) {
					if let Some(name) = field.name.field_name() {
						put(name, field);
					}
				}
			}
			Field::Single(Selector {
				expr,
				alias,
			}) => {
				let Some(read) = field_read(expr) else {
					// An aggregate the SQL front ends keep has the type its function gives it.
					if let (Some(name), Some(computed)) = (
						alias.as_ref().and_then(Idiom::field_name),
						aggregate_column(expr, &source_field),
					) {
						put(name, &computed);
					}
					continue;
				};
				if let Some(from) = source_field(read) {
					let name = alias.as_ref().and_then(Idiom::field_name).unwrap_or(read);
					put(name, from);
				}
			}
		}
	}
	columns
}

/// The field of the row that `expr` reads as it is: the field itself, or the key of the record id
/// for `record::id(id)`, which is how the SQL front ends read an `id` column.
fn field_read(expr: &Expr) -> Option<&str> {
	if let Expr::Idiom(idiom) = expr {
		return idiom.field_name();
	}
	let Expr::FunctionCall(call) = expr else {
		return None;
	};
	match (&call.receiver, call.arguments.as_slice()) {
		(Function::Normal(name), [Expr::Idiom(idiom)])
			if name == "record::id" && idiom.field_name() == Some("id") =>
		{
			Some("id")
		}
		_ => None,
	}
}

/// The definition of the column an aggregate item of a view computes, when the item is one of the
/// aggregates the SQL front ends keep over groups (`surrealdb_sqlplan::lower`): a `count`, and the
/// sum, mean, minimum and maximum of one column of `source`, a sum optionally guarded to be `NULL`
/// over no value. The column has the type PostgreSQL gives the aggregate, except that a mean is a
/// float, as the table view computes it.
fn aggregate_column<'a>(
	expr: &Expr,
	source: &dyn Fn(&str) -> Option<&'a FieldDefinition>,
) -> Option<FieldDefinition> {
	let computed = |kind: Kind, sql_type| FieldDefinition {
		field_kind: Some(Kind::Either(vec![Kind::None, Kind::Null, kind])),
		sql_type,
		..Default::default()
	};
	if let Expr::IfElse(branches) = expr {
		return aggregate_column(branches.close.as_ref()?, source);
	}
	let Expr::FunctionCall(call) = expr else {
		return None;
	};
	let Function::Normal(name) = &call.receiver else {
		return None;
	};
	if name == "count" {
		return Some(FieldDefinition {
			field_kind: Some(Kind::Int),
			..Default::default()
		});
	}
	let [argument] = call.arguments.as_slice() else {
		return None;
	};
	let from = source(field_read(argument)?)?;
	let kind = present_kind(from.field_kind.as_ref()?)?;
	match name.as_str() {
		"math::min" | "math::max" => Some(FieldDefinition {
			field_kind: from.field_kind.clone(),
			sql_type: from.sql_type.clone(),
			..Default::default()
		}),
		"math::mean" => Some(computed(Kind::Float, None)),
		// An integer sum is a `bigint`, and a sum of `bigint` values a `numeric`, which holds
		// what a `bigint` cannot.
		"math::sum" => Some(match kind {
			Kind::I8 | Kind::I16 | Kind::I32 | Kind::U8 | Kind::U16 => computed(Kind::Int, None),
			Kind::Int | Kind::U32 | Kind::U64 | Kind::Decimal | Kind::BigDecimal => {
				computed(Kind::Decimal, None)
			}
			Kind::Float => computed(Kind::Float, None),
			Kind::F16 | Kind::F32 => computed(Kind::F32, None),
			Kind::Any
			| Kind::None
			| Kind::Null
			| Kind::Bool
			| Kind::Bytes
			| Kind::Datetime
			| Kind::Duration
			| Kind::Number
			| Kind::Object
			| Kind::String
			| Kind::Uuid
			| Kind::Regex
			| Kind::Table(_)
			| Kind::Record(_)
			| Kind::Geometry(_)
			| Kind::Either(_)
			| Kind::Set(..)
			| Kind::Array(..)
			| Kind::Function(..)
			| Kind::Range
			| Kind::Literal(_)
			| Kind::File(_)
			| Kind::Date
			| Kind::Time
			| Kind::Timestamp
			| Kind::Interval
			| Kind::Enum(_)
			| Kind::Named(_) => return None,
		}),
		_ => None,
	}
}

/// The kind of the values a column of kind `kind` holds, with the absence of a value left out:
/// `i32` for `none | null | i32`.
fn present_kind(kind: &Kind) -> Option<&Kind> {
	let Kind::Either(kinds) = kind else {
		return Some(kind);
	};
	let mut present = kinds.iter().filter(|kind| !matches!(kind, Kind::None | Kind::Null));
	let only = present.next()?;
	present.next().is_none().then(|| present_kind(only)).flatten()
}

/// Reconcile a persisted `Row::ColumnOrder` against the live top-level fields of a table.
///
/// Filters out stale names no longer defined on `fields` and returns `Some(order)` only when every
/// live top-level non-key-part column (mapping stored `"id"` to `record_id_col`) is accounted for.
/// If a SurrealQL `DEFINE FIELD` added a column outside SQL DDL, returns `None` so positional
/// `INSERT` refuses rather than guessing an order.
fn live_positional_order(
	persisted: &[String],
	fields: &[FieldDefinition],
	record_id_col: Option<&str>,
) -> Option<Vec<String>> {
	let mut live: Vec<&str> = Vec::with_capacity(fields.len());
	for field in fields {
		if field.is_key_part() {
			continue;
		}
		let Some(name) = field.name.field_name() else {
			continue;
		};
		let sql_name = surrealdb_sqlplan::catalog::sql_field_name(name, record_id_col);
		if !live.contains(&sql_name) {
			live.push(sql_name);
		}
	}
	if live.is_empty() {
		return None;
	}
	let mut order: Vec<String> = Vec::with_capacity(live.len());
	for name in persisted {
		if live.contains(&name.as_str()) && !order.iter().any(|seen| seen == name) {
			order.push(name.clone());
		}
	}
	(order.len() == live.len()).then_some(order)
}

/// What the field definitions of some tables declare, for the lowering of SQL statements.
#[derive(Default)]
pub(super) struct Declared {
	/// The link columns, as `(table, column, target, admits NONE)`.
	pub(super) links: Vec<(String, String, String, bool)>,
	/// How the columns are declared, with the expression of the default of each that has one, as
	/// `(table, column, shape)`, read only when a statement asks for them
	/// (`ALTER TABLE ... ADD FOREIGN KEY`).
	pub(super) shapes: Vec<(String, String, ColumnShape)>,
	/// The columns that hold the labels of an enum, as `(table, column, held)`.
	pub(super) enums: Vec<(String, String, surrealdb_sqlplan::EnumColumn)>,
	/// The columns whose declared SQL type is a JSON type, as `(table, column)`: text written to
	/// one is JSON text.
	pub(super) json: Vec<(String, String)>,
	/// Tables whose record `id` backs a differently named SQL primary-key column, as
	/// `(table, sql_column)`.
	pub(super) record_id_columns: Vec<(String, String)>,
	/// Tables with a persisted SQL declaration column order, as `(table, columns)`.
	pub(super) positional_columns: Vec<(String, Vec<String>)>,
	/// Columns carrying a declared SQL collation or `citext` type, as `(table, column,
	/// collation)`.
	pub(super) collations: Vec<(String, String, String)>,
}

/// The link columns of `tables`, and their shapes when `shapes` asks, read through `txn` from
/// the database `ns`/`db`. A database that does not exist has none.
pub(super) async fn link_columns(
	txn: &Transaction,
	ns: &str,
	db: &str,
	tables: &[String],
	shapes: bool,
) -> Result<Declared> {
	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Declared::default());
	};
	let types = {
		use crate::catalog::providers::TypeProvider;
		txn.all_db_types(database.namespace_id, database.database_id, None).await?
	};
	let is_enum = |name: &str| names_union(&types, name);
	let mut declared = Declared::default();
	let has_metadata = !tables.is_empty() && holds_metadata_table(txn, ns, db).await?;
	let meta_rows = if has_metadata {
		let keys: Vec<MetadataKey> = tables
			.iter()
			.flat_map(|t| [MetadataKey::table(t.as_str()), MetadataKey::column_order(t.as_str())])
			.collect();
		metadata_rows(txn, database.namespace_id, database.database_id, &keys).await?
	} else {
		std::collections::HashMap::new()
	};
	let mut collation_keys: Vec<MetadataKey> = Vec::new();
	let record_id_cols: std::collections::HashMap<&str, String> = tables
		.iter()
		.filter_map(|t| {
			if let Some(MetadataRow::RecordIdColumn {
				column,
			}) = meta_rows.get(&MetadataKey::table(t.as_str()))
			{
				Some((t.as_str(), column.clone()))
			} else {
				None
			}
		})
		.collect();
	for (table, pk_col) in &record_id_cols {
		declared.record_id_columns.push(((*table).to_owned(), pk_col.clone()));
	}
	for table in tables {
		let name = TableName::from(table.as_str());
		let fields = column_fields(txn, database.namespace_id, database.database_id, &name).await?;
		let table_rid_col = record_id_cols.get(table.as_str()).map(String::as_str);
		// The default collation of a MySQL table, which a column `ALTER TABLE` adds takes.
		if has_metadata {
			collation_keys.push(MetadataKey::table_collation(table));
		}
		if let Some(MetadataRow::ColumnOrder {
			columns,
		}) = meta_rows.get(&MetadataKey::column_order(table.as_str()))
			&& let Some(order) = live_positional_order(columns, &fields, table_rid_col)
		{
			declared.positional_columns.push((table.clone(), order));
		}
		for field in fields.iter() {
			if field.is_key_part() {
				continue;
			}
			if let Some(column) = field.name.field_name() {
				let meta_col = if column == "id" {
					table_rid_col.unwrap_or("id")
				} else {
					column
				};
				if has_metadata {
					collation_keys.push(MetadataKey::collation(table, meta_col));
				}
				if field.sql_type.as_ref().is_some_and(|st| {
					st.dialect == SqlTypeDialect::PostgreSql
						&& st.text.eq_ignore_ascii_case("citext")
				}) {
					declared.collations.push((
						table.clone(),
						meta_col.to_owned(),
						"citext".to_owned(),
					));
				}
			}
			let (Some(column), Some(named)) = (field.name.field_name(), &field.field_kind) else {
				continue;
			};
			let held = surrealdb_sqlplan::EnumColumn::of_kind(named, &is_enum);
			let resolved = resolved_kind(named, &types);
			let kind = &resolved;
			if let Some(target) = link_target(kind) {
				declared.links.push((
					table.clone(),
					column.to_owned(),
					target.to_owned(),
					surrealdb_sqlplan::kind_admits_none(kind),
				));
			}
			if let Some(held) = held {
				declared.enums.push((table.clone(), column.to_owned(), held));
			}
			if declared_json_type(field).is_some() {
				declared.json.push((table.clone(), column.to_owned()));
			}
			if shapes {
				let shape = ColumnShape::new(
					Some(kind.clone()),
					field.assert.as_ref(),
					!matches!(field.default, DefineDefault::None),
				);
				let shape = match restatable_default(field) {
					Some(default) => shape.with_default(default.clone()),
					None => shape,
				};
				let shape = match column_on_update(field) {
					Some(precision) => shape.with_on_update(precision),
					None => shape,
				}
				.with_reference(field.reference.is_some());
				if column == "id"
					&& let Some(pk_col) = table_rid_col
				{
					declared.shapes.push((table.clone(), pk_col.to_owned(), shape.clone()));
				}
				declared.shapes.push((table.clone(), column.to_owned(), shape));
			}
		}
	}
	if !collation_keys.is_empty() {
		let rows = metadata_rows(txn, database.namespace_id, database.database_id, &collation_keys)
			.await?;
		for (key, row) in rows {
			if let MetadataRow::ColumnCollation {
				collation,
			} = row
			{
				declared.collations.push((key.table, key.name, collation));
			}
		}
	}
	Ok(declared)
}

/// A catalog naming what `declared` holds, as [`link_columns`] returns it, in the database
/// `database`, or `None` when it holds nothing.
pub(super) fn link_catalog(declared: &Declared, database: Option<&str>) -> Option<MemoryCatalog> {
	if declared.links.is_empty()
		&& declared.shapes.is_empty()
		&& declared.enums.is_empty()
		&& declared.json.is_empty()
		&& declared.record_id_columns.is_empty()
		&& declared.positional_columns.is_empty()
		&& declared.collations.is_empty()
	{
		return None;
	}
	let catalog = declared.links.iter().fold(
		MemoryCatalog::new(),
		|catalog, (table, column, target, admits_none)| {
			let catalog = catalog.with_link(table, column, target);
			if *admits_none {
				catalog.with_nullable_link(table, column)
			} else {
				catalog
			}
		},
	);
	let catalog = declared.enums.iter().fold(catalog, |catalog, (table, column, held)| {
		catalog.with_enum_column(table, column, held.clone())
	});
	let catalog = declared.shapes.iter().fold(catalog, |catalog, (table, column, shape)| {
		catalog.with_column_shape(table, column, shape.clone())
	});
	let mut catalog = declared.json.iter().fold(catalog, |catalog, (table, column)| {
		catalog.with_column_type(table, column, SqlType::Json)
	});
	for (table, column) in &declared.record_id_columns {
		catalog.add_record_id_column(table, column);
	}
	for (table, columns) in &declared.positional_columns {
		catalog.add_positional_columns(table, columns.clone());
	}
	for (table, column, collation) in &declared.collations {
		catalog.add_column_collation(table, column, collation);
	}
	if let Some(database) = database {
		catalog.set_database(Some(database.to_owned()));
	}
	Some(catalog)
}

/// The SQL type of a field of `kind`, where it has one wire representation. Optionality does not
/// change the type, and an array of such a scalar is an array of its type. An array of such an
/// array is a two-dimensional array of its type. Mixed unions, record links, sets, arrays nested
/// deeper than two and arrays of anything else are [`SqlType::Unknown`], typed from the values
/// they hold.
///
/// [`SqlType::Unknown`]: surrealdb_sqlplan::SqlType::Unknown
fn scalar_type(kind: &Kind) -> SqlType {
	match kind {
		Kind::Bool => SqlType::Bool,
		Kind::Bytes => SqlType::Bytea,
		Kind::Datetime => SqlType::TimestampTz,
		Kind::Date => SqlType::Date,
		Kind::Time => SqlType::Time,
		Kind::Timestamp => SqlType::Timestamp,
		Kind::Interval => SqlType::Interval,
		Kind::Decimal | Kind::BigDecimal => SqlType::Numeric,
		Kind::Duration => SqlType::Interval,
		Kind::Float => SqlType::Float8,
		Kind::F16 => SqlType::Float4,
		Kind::F32 => SqlType::Float4,
		Kind::Int => SqlType::Int8,
		Kind::I8 => SqlType::Int2,
		Kind::I16 => SqlType::Int2,
		Kind::I32 => SqlType::Int4,
		Kind::U8 => SqlType::Int2,
		Kind::U16 => SqlType::Int4,
		Kind::U32 => SqlType::Int8,
		Kind::U64 => SqlType::UInt8,
		Kind::String => SqlType::Text,
		Kind::Uuid => SqlType::Uuid,
		Kind::Object => SqlType::Json,
		Kind::Enum(_) => SqlType::Unknown,
		Kind::Array(..) if vector_dimension(kind).is_some() => SqlType::Vector,
		Kind::Array(elem, _) => SqlType::array_of(scalar_type(elem)).unwrap_or(SqlType::Unknown),
		Kind::Either(kinds) => {
			let mut types = kinds
				.iter()
				.filter(|kind| !matches!(kind, Kind::None | Kind::Null))
				.map(scalar_type);
			match types.next() {
				Some(ty) if types.all(|other| other == ty) => ty,
				_ => SqlType::Unknown,
			}
		}
		Kind::Any
		| Kind::Named(_)
		| Kind::None
		| Kind::Null
		| Kind::Number
		| Kind::Regex
		| Kind::Table(_)
		| Kind::Record(_)
		| Kind::Geometry(_)
		| Kind::Set(..)
		| Kind::Function(..)
		| Kind::Range
		| Kind::Literal(_)
		| Kind::File(_) => SqlType::Unknown,
	}
}

/// Whether a field of `kind` can hold `NONE` or `NULL`: its type is `any`, or is, or has a member
/// that is, `none` or `null`.
fn admits_absence(kind: &Kind) -> bool {
	match kind {
		Kind::Any | Kind::Named(_) | Kind::None | Kind::Null => true,
		Kind::Either(kinds) => kinds.iter().any(admits_absence),
		Kind::Bool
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
		| Kind::F16
		| Kind::F32
		| Kind::Int
		| Kind::I8
		| Kind::I16
		| Kind::I32
		| Kind::U8
		| Kind::U16
		| Kind::U32
		| Kind::U64
		| Kind::Number
		| Kind::Object
		| Kind::String
		| Kind::Uuid
		| Kind::Regex
		| Kind::Table(_)
		| Kind::Record(_)
		| Kind::Geometry(_)
		| Kind::Set(..)
		| Kind::Array(..)
		| Kind::Function(..)
		| Kind::Range
		| Kind::Literal(_)
		| Kind::File(_)
		| Kind::Enum(_) => false,
	}
}

/// The number of dimensions of a field of this type when it holds vectors: an array of floats of
/// a given length, which is the type `vector(n)` is stored as. Optionality does not change it.
fn vector_dimension(kind: &Kind) -> Option<usize> {
	match kind {
		Kind::Array(element, Some(count)) => {
			matches!(**element, Kind::Float | Kind::F32 | Kind::F16)
				.then(|| usize::try_from(*count).ok())
				.flatten()
		}
		Kind::Either(kinds) => {
			let mut found = None;
			for kind in kinds {
				if matches!(kind, Kind::None | Kind::Null) {
					continue;
				}
				if found.is_some() {
					return None;
				}
				found = Some(vector_dimension(kind)?);
			}
			found
		}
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
		| Kind::F16
		| Kind::F32
		| Kind::Int
		| Kind::I8
		| Kind::I16
		| Kind::I32
		| Kind::U8
		| Kind::U16
		| Kind::U32
		| Kind::U64
		| Kind::Number
		| Kind::Object
		| Kind::String
		| Kind::Uuid
		| Kind::Regex
		| Kind::Table(_)
		| Kind::Record(_)
		| Kind::Geometry(_)
		| Kind::Set(..)
		| Kind::Array(..)
		| Kind::Function(..)
		| Kind::Range
		| Kind::Literal(_)
		| Kind::File(_)
		| Kind::Enum(_) => None,
	}
}

/// The PostgreSQL type name and nullability of a column declared as `kind`. A column with no
/// declared type, or one with no single wire type, has no type name, and is nullable.
fn column_type_name(kind: Option<&Kind>) -> (Option<String>, bool) {
	let Some(kind) = kind else {
		return (None, true);
	};
	(scalar_type(kind).name(), admits_absence(kind))
}

/// The wire type a field's declared SQL type names where its kind alone does not say it
/// ([`SqlType::of_declared`]). `None` for a field with no declared type, or one whose type follows
/// from its kind.
fn declared_wire_type(field: &FieldDefinition) -> Option<SqlType> {
	let declared = DeclaredSqlType::from_sql_type(field.sql_type.as_ref()?).ok()?;
	SqlType::of_declared(&declared)
}

/// The name of a PostgreSQL `json` or `jsonb` column's declared type, or of an array of either
/// (`jsonb[]`), which the column reports when its kind has no wire type of its own.
fn declared_json_name(field: &FieldDefinition) -> Option<String> {
	let declared = declared_sql_type(field)?;
	if declared.dialect() != SqlTypeDialect::PostgreSql {
		return None;
	}
	json_element(&declared)?;
	Some(format!("{}{}", declared.base(), "[]".repeat(declared.array_dimensions().len())))
}

/// The wire type of a PostgreSQL `json[]` or `jsonb[]` column of one or two dimensions, whose
/// kind, an array of `any`, does not say its elements are JSON documents. `None` for any other
/// field.
fn declared_json_array_type(field: &FieldDefinition) -> Option<SqlType> {
	let declared = declared_sql_type(field)?;
	if declared.dialect() != SqlTypeDialect::PostgreSql || declared.array_dimensions().is_empty() {
		return None;
	}
	json_element(&declared)?;
	declared.array_dimensions().iter().try_fold(SqlType::Json, |ty, _| SqlType::array_of(ty))
}

/// The JSON type the elements of `declared` are, at every array dimension it has, or the JSON
/// type it is when it has none.
fn json_element(
	declared: &DeclaredSqlType,
) -> Option<crate::expr::statements::define::declared_type::JsonFlavour> {
	let mut element = declared.clone();
	while let Some(inner) = element.element() {
		element = inner;
	}
	element.json_flavour()
}

/// Whether a field is declared as a one-dimensional array of PostgreSQL `json` or `jsonb`.
fn declares_array_of_json(field: &FieldDefinition) -> bool {
	declared_sql_type(field).is_some_and(|declared| {
		declared.dialect() == SqlTypeDialect::PostgreSql
			&& declared.array_dimensions().len() == 1
			&& matches!(declared.base(), "json" | "jsonb")
	})
}

/// The declared SQL type of a field declared as a JSON type of either dialect: PostgreSQL `json`
/// or `jsonb`, or MySQL `JSON`.
fn declared_json_type(field: &FieldDefinition) -> Option<DeclaredSqlType> {
	let declared = DeclaredSqlType::from_sql_type(field.sql_type.as_ref()?).ok()?;
	declared.json_flavour()?;
	Some(declared)
}

/// The SQL type a field is declared with (`SQL TYPE`), which the system views report for its
/// column. A declaration that no longer reads as a type of its dialect reports nothing, and the
/// column is reported by its kind.
fn declared_sql_type(field: &FieldDefinition) -> Option<DeclaredSqlType> {
	DeclaredSqlType::from_sql_type(field.sql_type.as_ref()?).ok()
}

/// The sequence that numbers a column whose `DEFAULT` draws its next value from one
/// (`sequence::nextval('name')`), as the SQL DDL defines it for a serial or auto-increment column.
fn default_sequence(field: &FieldDefinition) -> Option<String> {
	let DefineDefault::Set(Expr::FunctionCall(call)) = &field.default else {
		return None;
	};
	match (&call.receiver, call.arguments.as_slice()) {
		(Function::Normal(name), [Expr::Literal(Literal::String(sequence))])
			if name == "sequence::nextval" =>
		{
			Some(sequence.to_string())
		}
		_ => None,
	}
}

/// Whether the field has a `VALUE` clause of its own, which sets it on every write: any `VALUE`
/// but the one that gives a MySQL column its `ON UPDATE CURRENT_TIMESTAMP` attribute, which leaves
/// the column to take its `DEFAULT` and the statement's assignments like any other.
fn field_sets_own_value(field: &FieldDefinition) -> bool {
	field.name.field_name().is_some_and(|name| {
		surrealdb_sqlplan::on_update::sets_own_value(name, field.value.as_ref())
	})
}

/// The fractional digits of the `ON UPDATE CURRENT_TIMESTAMP` attribute of the column that
/// `field` defines.
fn column_on_update(field: &FieldDefinition) -> Option<u8> {
	surrealdb_sqlplan::on_update::precision_of(field.name.field_name()?, field.value.as_ref()?)
}

/// The default of a column that the system views print: the value its `DEFAULT` clause gives a
/// write that leaves the column out, as far as [`surrealdb_sqlplan::column_default::ColumnDefault`]
/// reads it. A field whose value is set by a `VALUE` or a `COMPUTED` clause takes no default of its
/// own, and `DEFAULT ALWAYS` is a SurrealQL rule that a PostgreSQL column cannot declare.
fn column_default(
	field: &FieldDefinition,
) -> Option<surrealdb_sqlplan::column_default::ColumnDefault> {
	if field_sets_own_value(field) || field.computed.is_some() {
		return None;
	}
	let DefineDefault::Set(default) = &field.default else {
		return None;
	};
	surrealdb_sqlplan::column_default::ColumnDefault::of_expr(default)
}

/// The SQL type name of the key of each table, by table name: the type of its `id` field, which a
/// column that links to the table reports as its own type. A table whose `id` declares no single
/// type has no entry value.
type KeyTypes = std::collections::HashMap<String, Option<String>>;

/// Whether the rows of a table are keyed by a value that the SQL DDL which created it never
/// declared, so that its `id` is no column of the table: a `SCHEMAFULL` table of declared SQL
/// types that is neither a view nor a relation, and has no `id` field and no column that its key
/// is composed of. The key the engine gives such a row is how the engine finds it, and no SQL
/// client may name it. A table that has no declared SQL type was not created by the SQL DDL, and
/// its `id` is the only handle the client has on its rows.
fn hides_key(definition: &TableDefinition, fields: &[FieldDefinition]) -> bool {
	definition.schemafull
		&& definition.view.is_none()
		&& matches!(definition.table_type, TableType::Normal)
		&& fields.iter().any(|field| field.sql_type.is_some())
		&& !fields.iter().any(|field| field.is_key_part() || field.name.field_name() == Some("id"))
}

/// The columns [`database_tables`] lists for a table with these field definitions, `id` first.
///
/// A column is a top-level field: a nested path (`a.b`, `a[*]`) and the virtual definition of a
/// record id component are not columns. `id` is always the first column and never nullable; the
/// other columns follow in the order the definitions are given. A column that links to one table
/// has the type of that table's key (`keys`). A table that [`hides_key`] has no `id` column, and
/// its first column is the first of the others.
fn column_generated_meta(
	table: &str,
	column: &str,
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
) -> Option<surrealdb_sqlplan::GeneratedColumn> {
	if let Some(MetadataRow::ColumnGenerated {
		mode,
		expression,
		identity,
	}) = rows.get(&MetadataKey::field(table, column))
	{
		Some(surrealdb_sqlplan::GeneratedColumn {
			mode: *mode,
			expression: expression.clone(),
			identity: identity.clone(),
		})
	} else {
		None
	}
}

fn column_collation_meta(
	table: &str,
	column: &str,
	field: Option<&FieldDefinition>,
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
) -> Option<String> {
	if let Some(MetadataRow::ColumnCollation {
		collation,
	}) = rows.get(&MetadataKey::collation(table, column))
	{
		return Some(collation.clone());
	}
	if field.and_then(|f| f.sql_type.as_ref()).is_some_and(|st| {
		st.dialect == SqlTypeDialect::PostgreSql && st.text.eq_ignore_ascii_case("citext")
	}) {
		return Some("citext".to_owned());
	}
	None
}

/// If `expr` is the collation sort-key wrapper `string::collation_key(<field>, '<mode>')` over a
/// plain top-level field, return `<field>`.
fn collation_key_field(expr: &Expr) -> Option<&str> {
	let Expr::FunctionCall(call) = expr else {
		return None;
	};
	let Function::Normal(name) = &call.receiver else {
		return None;
	};
	if name != "string::collation_key" {
		return None;
	}
	match call.arguments.as_slice() {
		[Expr::Idiom(idiom), Expr::Literal(Literal::String(_))] => idiom.field_name(),
		_ => None,
	}
}

fn table_columns(
	table_name: &str,
	fields: &[FieldDefinition],
	keys: &KeyTypes,
	user_types: &[crate::catalog::TypeDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
	hides_key: bool,
	record_id_col: Option<&str>,
) -> Vec<ColumnInfo> {
	let is_enum = |name: &str| names_union(user_types, name);
	let mut columns = Vec::with_capacity(fields.len() + 1);
	let id = fields.iter().find(|field| field.name.field_name() == Some("id"));
	let (data_type, _) = column_type_name(id.and_then(|field| field.field_kind.as_ref()));
	let pk_name = record_id_col.unwrap_or("id");
	let is_detached = surrealdb_sqlplan::catalog::is_detached_id(record_id_col);
	if !hides_key && !is_detached {
		columns.push(ColumnInfo {
			name: pk_name.to_owned(),
			ordinal: 0,
			data_type,
			is_nullable: false,
			default: id.and_then(column_default),
			sequence: id.and_then(default_sequence),
			enum_held: None,
			domain: None,
			composite: None,
			declared: id.and_then(declared_sql_type),
			comment: id.and_then(|field| field.comment.clone()),
			on_update: None,
			generated: column_generated_meta(table_name, pk_name, rows),
			collation: column_collation_meta(table_name, pk_name, id, rows),
		});
	}
	for field in fields {
		let Some(raw_name) = field.name.field_name() else {
			continue;
		};
		if field.is_key_part() || raw_name == "id" {
			continue;
		}
		let name = surrealdb_sqlplan::catalog::sql_field_name(raw_name, record_id_col);
		// A column of a domain is described by the domain's base.
		let resolved = field.field_kind.as_ref().map(|kind| resolved_kind(kind, user_types));
		let (mut data_type, mut is_nullable) = column_type_name(resolved.as_ref());
		// A PostgreSQL column whose declared type names its own wire type reports that type.
		if let Some(declared) = declared_wire_type(field)
			&& field.sql_type.as_ref().is_some_and(|ty| ty.dialect == SqlTypeDialect::PostgreSql)
		{
			data_type = declared.name();
		}
		// A PostgreSQL JSON column is `any`, and an array of them an array of `any`, which have no
		// wire type of their own, so each keeps the JSON type its declared SQL type names.
		if data_type.is_none()
			&& let Some(json) = declared_json_name(field)
		{
			data_type = Some(json);
		}
		// A `NOT NULL` assertion makes the column required whatever its type admits.
		if surrealdb_sqlplan::ColumnShape::new(None, field.assert.as_ref(), false).assert
			== surrealdb_sqlplan::ColumnAssert::NotNull
		{
			is_nullable = false;
		}
		// A link column is typed as the key of the table it links to.
		if data_type.is_none()
			&& let Some(target) = field.field_kind.as_ref().and_then(link_target)
		{
			data_type = keys.get(target).cloned().flatten();
		}
		columns.push(ColumnInfo {
			name: name.to_owned(),
			ordinal: columns.len(),
			data_type,
			is_nullable,
			default: column_default(field),
			sequence: default_sequence(field),
			enum_held: field
				.field_kind
				.as_ref()
				.and_then(|kind| surrealdb_sqlplan::EnumColumn::of_kind(kind, &is_enum)),
			domain: None,
			composite: None,
			declared: declared_sql_type(field),
			comment: field.comment.clone(),
			on_update: column_on_update(field),
			generated: column_generated_meta(table_name, name, rows),
			collation: column_collation_meta(table_name, name, Some(field), rows),
		});
		if let (Some((name, is_domain)), Some(column)) =
			(declared_user_type(field, user_types), columns.last_mut())
		{
			if is_domain {
				column.domain = Some(name.to_owned());
				// A column of a `NOT NULL` domain refuses NULL whatever its own kind admits.
				if domain_refuses_null(user_types, name) {
					column.is_nullable = false;
				}
			} else {
				column.composite = Some(name.to_owned());
			}
		}
	}
	columns
}

/// The indexes [`database_tables`] does not list for a table (see [`table_indexes`]), which
/// `DROP INDEX` finds by name and a cascading drop of a type removes when they read a column it
/// drops. An index being removed is not one.
fn table_unlisted_indexes(
	table: &str,
	definitions: &[IndexDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
	record_id_col: Option<&str>,
) -> Vec<UnlistedIndex> {
	let listed: std::collections::HashSet<String> =
		table_indexes(table, definitions, rows, record_id_col)
			.into_iter()
			.map(|index| index.name)
			.collect();
	definitions
		.iter()
		.filter(|index| !index.prepare_remove)
		.filter(|index| !listed.contains(index.name.as_str()))
		.map(|index| UnlistedIndex {
			name: index.name.as_str().to_owned(),
			columns: index_columns(index),
		})
		.collect()
}

/// The columns of the table an index reads: the field each of its paths starts with, and the
/// fields its count condition reads. `None` when a path does not start with a field, or the
/// condition reads fields that static analysis cannot name ([`extract_computed_deps`]): the
/// columns are then not known, which is not the same as there being none.
fn index_columns(index: &IndexDefinition) -> Option<Vec<String>> {
	let mut columns = BTreeSet::new();
	for (i, path) in index.cols.iter().enumerate() {
		if let Some(expr) = index.key_expr(i) {
			let reads = extract_computed_deps(expr);
			if !reads.is_complete {
				return None;
			}
			columns.extend(reads.fields);
			continue;
		}
		let Some(Part::Field(name)) = path.0.first() else {
			return None;
		};
		columns.insert(name.as_str().to_owned());
	}
	if let Some(cond) = index.guard_cond() {
		let reads = extract_computed_deps(&cond.0);
		if !reads.is_complete {
			return None;
		}
		columns.extend(reads.fields);
	}
	Some(columns.into_iter().collect())
}

/// The indexes [`database_tables`] lists for a table: the ordered and unique indexes over plain
/// top-level fields. An index being removed, one of another kind (full-text, vector, count) and
/// one over a computed or nested path have no PostgreSQL counterpart and are not listed, nor is an
/// index that a row of the metadata table says only serves the lookups of a foreign key
/// ([`surrealdb_sqlplan::catalog::metadata::Row::HiddenIndex`]).
fn table_indexes(
	table: &str,
	definitions: &[IndexDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
	record_id_col: Option<&str>,
) -> Vec<IndexInfo> {
	definitions
		.iter()
		.filter(|index| !index.prepare_remove)
		.filter(|index| {
			!matches!(
				rows.get(&MetadataKey::index(table, index.name.as_str())),
				Some(MetadataRow::HiddenIndex)
			)
		})
		.filter_map(|index| {
			let unique = match index.index {
				crate::catalog::Index::Idx => false,
				crate::catalog::Index::Uniq => true,
				crate::catalog::Index::Hnsw(_)
				| crate::catalog::Index::FullText(_)
				| crate::catalog::Index::Count(_)
				| crate::catalog::Index::DiskAnn(_)
				| crate::catalog::Index::Spatial => return None,
			};
			let mut columns = Vec::with_capacity(index.cols.len());
			let mut key_exprs = Vec::with_capacity(index.cols.len());
			for (i, col) in index.cols.iter().enumerate() {
				if let Some(expr) = index.key_expr(i) {
					if let Some(name) = collation_key_field(expr) {
						let mapped =
							surrealdb_sqlplan::catalog::sql_field_name(name, record_id_col)
								.to_owned();
						columns.push(mapped);
						key_exprs.push(None);
					} else {
						columns.push(String::new());
						key_exprs.push(Some(surrealdb_types::ToSql::to_sql(expr)));
					}
				} else if let Some(name) = col.field_name() {
					let mapped =
						surrealdb_sqlplan::catalog::sql_field_name(name, record_id_col).to_owned();
					columns.push(mapped);
					key_exprs.push(None);
				} else {
					return None;
				}
			}
			if !key_exprs.iter().any(Option::is_some) {
				key_exprs.clear();
			}
			let predicate = index.where_cond.as_ref().map(|c| surrealdb_types::ToSql::to_sql(&c.0));
			Some(IndexInfo {
				name: index.name.as_str().to_owned(),
				columns,
				unique,
				key_exprs,
				predicate,
			})
		})
		.collect()
}

/// The MySQL `FULLTEXT` indexes of `table`, reconstructed from the per-column engine full-text
/// indexes and their [`MetadataRow::FulltextMember`] rows.
fn table_fulltext_indexes(
	table: &str,
	definitions: &[IndexDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
	record_id_col: Option<&str>,
) -> Vec<FulltextIndexInfo> {
	let mut grouped: std::collections::BTreeMap<&str, Vec<(usize, String, String)>> =
		std::collections::BTreeMap::new();
	for index in definitions {
		if index.prepare_remove || !matches!(index.index, crate::catalog::Index::FullText(_)) {
			continue;
		}
		let Some(raw_col) = index.cols.first().and_then(|c| c.field_name()) else {
			continue;
		};
		let col = surrealdb_sqlplan::catalog::sql_field_name(raw_col, record_id_col).to_owned();
		let Some(MetadataRow::FulltextMember {
			index: ft_name,
			position,
		}) = rows.get(&MetadataKey::index(table, index.name.as_str()))
		else {
			continue;
		};
		grouped.entry(ft_name.as_str()).or_default().push((
			*position,
			col,
			index.name.as_str().to_owned(),
		));
	}
	let mut found = Vec::with_capacity(grouped.len());
	for (index_name, mut parts) in grouped {
		parts.sort_by_key(|(position, ..)| *position);
		if !parts.iter().enumerate().all(|(expected, (position, ..))| *position == expected) {
			continue;
		}
		let (columns, members) =
			parts.into_iter().map(|(_, column, member)| (column, member)).unzip();
		found.push(FulltextIndexInfo {
			name: index_name.to_owned(),
			columns,
			members,
		});
	}
	found
}

/// The `SPATIAL` indexes of `table`, each backed by a single-column `Index::Spatial`.
fn table_spatial_indexes(
	definitions: &[IndexDefinition],
	record_id_col: Option<&str>,
) -> Vec<SpatialIndexInfo> {
	definitions
		.iter()
		.filter(|index| {
			!index.prepare_remove && matches!(index.index, crate::catalog::Index::Spatial)
		})
		.filter_map(|index| {
			let raw_col = index.cols.first()?.field_name()?;
			let column =
				surrealdb_sqlplan::catalog::sql_field_name(raw_col, record_id_col).to_owned();
			Some(SpatialIndexInfo {
				name: index.name.as_str().to_owned(),
				column,
			})
		})
		.collect()
}

/// The exclusion constraints [`database_tables`] lists for the table `table`: each unique index
/// over plain top-level fields that a row of the metadata table says enforces an exclusion
/// ([`surrealdb_sqlplan::catalog::exclusions::exclusion_of_index`]). A unique index without such
/// a row is no constraint.
fn table_exclusions(
	table: &str,
	definitions: &[IndexDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
) -> Vec<surrealdb_sqlplan::catalog::exclusions::ExclusionInfo> {
	definitions
		.iter()
		.filter(|index| !index.prepare_remove)
		.filter(|index| matches!(index.index, crate::catalog::Index::Uniq))
		.filter_map(|index| {
			let columns = index
				.cols
				.iter()
				.map(|col| col.field_name().map(str::to_owned))
				.collect::<Option<Vec<_>>>()?;
			surrealdb_sqlplan::catalog::exclusions::exclusion_of_index(
				index.name.as_str(),
				&columns,
				rows.get(&MetadataKey::index(table, index.name.as_str())),
			)
		})
		.collect()
}

/// The foreign keys [`database_tables`] lists for a table: each top-level field declared
/// `REFERENCE` whose type is a link to one table ([`link_target`]), and each key that a row of
/// the metadata table says the event of the table enforces
/// ([`surrealdb_sqlplan::catalog::foreign_keys::key_of_event`]).
fn table_foreign_keys(
	table: &str,
	fields: &[FieldDefinition],
	events: &[crate::catalog::EventDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
) -> Vec<ForeignKeyInfo> {
	let enforced = events.iter().filter_map(|event| {
		surrealdb_sqlplan::catalog::foreign_keys::key_of_event(
			table,
			event.name.as_str(),
			rows.get(&MetadataKey::event(table, event.name.as_str())),
		)
	});
	link_foreign_keys(table, fields, rows).into_iter().chain(enforced).collect()
}

/// The foreign keys of a table that are record links.
fn link_foreign_keys(
	table: &str,
	fields: &[FieldDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
) -> Vec<ForeignKeyInfo> {
	fields
		.iter()
		.filter(|field| !field.is_key_part())
		.filter_map(|field| {
			let reference = field.reference.as_ref()?;
			let column = field.name.field_name()?;
			let target = link_target(field.field_kind.as_ref()?)?;
			let mut on_delete = ReferentialAction::of_strategy(&reference.on_delete, column);
			let mut on_update = ReferentialAction::NoAction;
			if let Some(MetadataRow::LinkForeignKeyActions {
				on_delete: explicit_del,
				on_update: explicit_upd,
			}) = rows.get(&MetadataKey::link_meta(table, column))
			{
				on_delete = *explicit_del;
				on_update = *explicit_upd;
			}
			let (deferrable, initially_deferred) =
				surrealdb_sqlplan::foreign_key_deferrable_timing(field.assert.as_ref());
			let mut info = ForeignKeyInfo::link(
				surrealdb_sqlplan::foreign_key_constraint_name(
					table,
					column,
					field.assert.as_ref(),
				),
				column,
				target,
				on_delete,
			)
			.with_timing(deferrable, initially_deferred);
			info.on_update = on_update;
			Some(info)
		})
		.collect()
}

/// The `CHECK` constraints [`database_tables`] lists for the table `table`: each event that a row
/// of the metadata table says enforces one
/// ([`surrealdb_sqlplan::catalog::checks::check_of_event`]).
fn table_checks(
	table: &str,
	events: &[crate::catalog::EventDefinition],
	rows: &std::collections::HashMap<MetadataKey, MetadataRow>,
) -> Vec<surrealdb_sqlplan::CheckInfo> {
	events
		.iter()
		.filter_map(|event| {
			surrealdb_sqlplan::catalog::checks::check_of_event(
				event.name.as_str(),
				rows.get(&MetadataKey::event(table, event.name.as_str())),
				&event.then,
			)
		})
		.collect()
}

/// The rows of the metadata table under `keys`, as `get_records` reads them through `txn`: a key
/// whose table or row is not there has none, and a row that
/// [`surrealdb_sqlplan::catalog::metadata::Row::of_document`] does not read describes nothing.
async fn metadata_rows(
	txn: &Transaction,
	namespace: NamespaceId,
	database: DatabaseId,
	keys: &[MetadataKey],
) -> Result<std::collections::HashMap<MetadataKey, MetadataRow>> {
	use crate::kvs::CachePolicy;
	use crate::val::{Array, RecordId, RecordIdKey};
	let mut found = std::collections::HashMap::new();
	if keys.is_empty() {
		return Ok(found);
	}
	let ids: Vec<RecordId> = keys
		.iter()
		.map(|key| RecordId {
			table: TableName::from(surrealdb_sqlplan::catalog::metadata::TABLE),
			key: RecordIdKey::Array(Array(
				key.elements().iter().map(|element| crate::val::Value::from(*element)).collect(),
			)),
		})
		.collect();
	let records = txn.get_records(namespace, database, &ids, None, CachePolicy::ReadOnly).await?;
	for (key, record) in keys.iter().zip(records.iter()) {
		let Some(document) = document_of(&record.data) else {
			continue;
		};
		if let Some(row) = MetadataRow::of_document(key, &document) {
			found.insert(key.clone(), row);
		}
	}
	Ok(found)
}

/// The plain data of the stored document `value`: its fields other than the record id, when they
/// are made of strings, integers, arrays and objects alone.
fn document_of(value: &crate::val::Value) -> Option<MetadataDatum> {
	let crate::val::Value::Object(object) = value else {
		return None;
	};
	object
		.iter()
		.filter(|(key, _)| key.as_str() != "id")
		.map(|(key, value)| Some((key.as_str().to_owned(), datum_of(value)?)))
		.collect::<Option<Vec<_>>>()
		.map(MetadataDatum::Map)
}

/// The plain data of `value`, when it is made of strings, integers, arrays and objects alone.
fn datum_of(value: &crate::val::Value) -> Option<MetadataDatum> {
	use crate::val::{Number, Value};
	if let Value::String(text) = value {
		Some(MetadataDatum::Text(text.as_str().to_owned()))
	} else if let Value::Number(Number::Int(number)) = value {
		Some(MetadataDatum::Int(*number))
	} else if let Value::Bool(flag) = value {
		Some(MetadataDatum::Bool(*flag))
	} else if let Value::Array(items) = value {
		items.iter().map(datum_of).collect::<Option<Vec<_>>>().map(MetadataDatum::List)
	} else if let Value::Object(object) = value {
		object
			.iter()
			.map(|(key, value)| Some((key.as_str().to_owned(), datum_of(value)?)))
			.collect::<Option<Vec<_>>>()
			.map(MetadataDatum::Map)
	} else {
		None
	}
}

/// Every table of the database `ns`/`db` with its columns, in the `public` schema, read through
/// `txn`. A database that does not exist has none.
///
/// Normal tables, relation tables and views are all listed as tables: [`TableSchema`] carries no
/// kind. A table with no field definitions lists the column `id` alone. The columns follow
/// [`table_columns`], and the types are those [`scalar_type`] derives, named as `SqlType::name`
/// names them.
///
/// This reads every table definition and every field definition of the database, with the
/// datastore's own authority, and returns them all: the caller decides whether the session may see
/// them (`Datastore::listed_tables`).
pub(super) async fn database_tables(
	txn: &Transaction,
	ns: &str,
	db: &str,
) -> Result<Vec<TableSchema>> {
	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Vec::new());
	};
	use crate::catalog::providers::TypeProvider;
	let all_tables = txn.all_tb(database.namespace_id, database.database_id, None).await?;
	// The table of the metadata rows is no table of the database as the SQL dialects list it.
	let holds_metadata = all_tables.iter().any(|table| is_reserved_table(table.name.as_str()));
	let tables: Vec<&TableDefinition> =
		all_tables.iter().filter(|table| !is_reserved_table(table.name.as_str())).collect();
	let ns_id = database.namespace_id;
	let db_id = database.database_id;
	let user_types = txn.all_db_types(ns_id, db_id, None).await?;
	let definitions = futures::future::try_join_all(tables.iter().map(|table| async move {
		let (mut fields, indexes, events) = futures::future::try_join3(
			txn.all_tb_fields(ns_id, db_id, &table.name, None),
			txn.all_tb_indexes(ns_id, db_id, &table.name, None),
			txn.all_tb_events(ns_id, db_id, &table.name, None),
		)
		.await?;
		if fields.is_empty() {
			fields = passed_fields(txn, ns_id, db_id, table).await?;
		}
		let (view_over, reads): (Vec<String>, Option<ViewReads>) = match &table.view {
			Some(view) => (
				view.source_tables().iter().map(|source| source.as_str().to_owned()).collect(),
				Some(view_reads(view)),
			),
			None => (Vec::new(), None),
		};
		let hides_key = hides_key(table, &fields);
		anyhow::Ok((table.name.as_str(), fields, indexes, view_over, reads, events, hides_key))
	}))
	.await?;
	let metadata_keys: Vec<MetadataKey> = if holds_metadata {
		// A materialized view is a table, not a view, that a row says is one; SQL view and
		// primary-key metadata also live per table.
		let of_tables = tables.iter().flat_map(|table| {
			let mut keys = vec![MetadataKey::sql_view(table.name.as_str())];
			if table.view.is_none() {
				keys.push(MetadataKey::table(table.name.as_str()));
				keys.push(MetadataKey::column_order(table.name.as_str()));
				keys.push(MetadataKey::primary_key(table.name.as_str()));
			}
			keys
		});
		let of_objects = definitions.iter().flat_map(|(name, fields, indexes, .., events, _)| {
			let of_events =
				events.iter().map(|event| MetadataKey::event(name, event.name.as_str()));
			// Only a unique index can enforce an exclusion, and only an index named for a
			// foreign key can be hidden as the lookup of one.
			let of_indexes = indexes
				.iter()
				.filter(|index| {
					matches!(
						index.index,
						crate::catalog::Index::Uniq | crate::catalog::Index::FullText(_)
					) || index.name.as_str().starts_with(HIDDEN_INDEX_PREFIX)
				})
				.map(|index| MetadataKey::index(name, index.name.as_str()));
			let of_index_meta = indexes
				.iter()
				.filter(|index| !index.prepare_remove)
				.map(|index| MetadataKey::index_meta(name, index.name.as_str()));
			let of_fields = fields
				.iter()
				.filter(|field| {
					!field.is_key_part()
						&& (field.value.is_some()
							|| field.computed.is_some()
							|| default_sequence(field).is_some())
				})
				.filter_map(|field| Some(MetadataKey::field(name, field.name.field_name()?)));
			let of_collations = fields
				.iter()
				.filter(|field| !field.is_key_part())
				.filter_map(|field| Some(MetadataKey::collation(name, field.name.field_name()?)));
			let of_links = fields
				.iter()
				.filter(|field| !field.is_key_part() && field.reference.is_some())
				.filter_map(|field| Some(MetadataKey::link_meta(name, field.name.field_name()?)));
			of_events
				.chain(of_indexes)
				.chain(of_index_meta)
				.chain(of_fields)
				.chain(of_collations)
				.chain(of_links)
		});
		of_tables.chain(of_objects).collect()
	} else {
		Vec::new()
	};
	let mut rows = metadata_rows(txn, ns_id, db_id, &metadata_keys).await?;
	let security_map = if holds_metadata {
		load_table_security(txn, ns, db).await?
	} else {
		std::collections::HashMap::new()
	};
	let materials: std::collections::HashMap<&str, MaterializedViewInfo> = tables
		.iter()
		.filter(|table| table.view.is_none())
		.filter_map(|table| {
			let row = rows.get(&MetadataKey::table(table.name.as_str()))?;
			Some((table.name.as_str(), MaterializedViewInfo::of_row(row)?))
		})
		.collect();
	let record_id_cols: std::collections::HashMap<&str, String> = tables
		.iter()
		.filter(|table| table.view.is_none())
		.filter_map(|table| {
			if let Some(MetadataRow::RecordIdColumn {
				column,
			}) = rows.get(&MetadataKey::table(table.name.as_str()))
			{
				Some((table.name.as_str(), column.clone()))
			} else {
				None
			}
		})
		.collect();
	// A generated/identity column stored under a renamed `record_id_column` or detached
	// `__sql_id` records its `ColumnGenerated` / `ColumnCollation` metadata under its SQL column
	// name.
	if holds_metadata && !record_id_cols.is_empty() {
		let extra_keys: Vec<MetadataKey> = definitions
			.iter()
			.flat_map(|(name, fields, ..)| {
				let mut keys = Vec::new();
				if let Some(pk_col) = record_id_cols.get(*name) {
					let (stored_target, sql_target) =
						if surrealdb_sqlplan::catalog::is_detached_id(Some(pk_col.as_str())) {
							(surrealdb_sqlplan::catalog::DETACHED_ID_FIELD, "id")
						} else {
							("id", pk_col.as_str())
						};
					if let Some(id_field) =
						fields.iter().find(|f| f.name.field_name() == Some(stored_target))
					{
						keys.push(MetadataKey::collation(name, sql_target));
						if id_field.value.is_some()
							|| id_field.computed.is_some()
							|| default_sequence(id_field).is_some()
						{
							keys.push(MetadataKey::field(name, sql_target));
						}
					}
				}
				keys
			})
			.collect();
		if !extra_keys.is_empty() {
			rows.extend(metadata_rows(txn, ns_id, db_id, &extra_keys).await?);
		}
	}
	let keys: KeyTypes = definitions
		.iter()
		.map(|(name, fields, ..)| {
			let id = fields.iter().find(|field| field.name.field_name() == Some("id"));
			let (data_type, _) = column_type_name(id.and_then(|field| field.field_kind.as_ref()));
			((*name).to_owned(), data_type)
		})
		.collect();
	let mut schemas: Vec<TableSchema> = definitions
		.iter()
		.map(|(name, fields, indexes, view_over, reads, events, hides_key)| {
			let table_schema = match name.split_once('.') {
				Some((prefix, _)) if !prefix.is_empty() && prefix != "public" => prefix,
				_ => "public",
			};
			let rid_col = record_id_cols.get(*name).map(String::as_str);
			let mut columns =
				table_columns(name, fields, &keys, &user_types, &rows, *hides_key, rid_col);
			if let Some(MetadataRow::ColumnOrder {
				columns: order,
			}) = rows.get(&MetadataKey::column_order(name))
			{
				columns = in_query_order(&columns, order);
			}
			let mut table = TableSchema::new(*name, columns)
				.with_schema(table_schema)
				.with_indexes(table_indexes(name, indexes, &rows, rid_col))
				.with_fulltext_indexes(table_fulltext_indexes(name, indexes, &rows, rid_col))
				.with_spatial_indexes(table_spatial_indexes(indexes, rid_col))
				.with_exclusions(table_exclusions(name, indexes, &rows))
				.with_foreign_keys(table_foreign_keys(name, fields, events, &rows))
				.with_checks(table_checks(name, events, &rows))
				.with_view_over(view_over.clone());
			if let Some(pk_col) = rid_col {
				table = table.with_record_id_column(pk_col);
			}
			if let Some(reads) = reads {
				table = table.with_view_reads(reads.clone());
			}
			if let Some(sec) = security_map.get(*name) {
				table = table.with_security(sec.clone());
			}
			if let Some(MetadataRow::PrimaryKeyName {
				name: pk_name,
			}) = rows.get(&MetadataKey::primary_key(name))
			{
				table = table.with_primary_key_name(pk_name.clone());
			}
			let mut idx_meta = std::collections::BTreeMap::new();
			for idx in indexes.iter() {
				if let Some(MetadataRow::IndexMeta {
					method,
					options,
					column_options,
					opclasses,
					key_sql,
					where_sql,
					is_unique_constraint,
				}) = rows.get(&MetadataKey::index_meta(name, idx.name.as_str()))
				{
					idx_meta.insert(
						idx.name.as_str().to_owned(),
						surrealdb_sqlplan::IndexMetaInfo {
							method: method.clone(),
							options: options.clone(),
							column_options: column_options.clone(),
							opclasses: opclasses.clone(),
							key_sql: key_sql.clone(),
							where_sql: where_sql.clone(),
							is_unique_constraint: *is_unique_constraint,
						},
					);
				}
			}
			if !idx_meta.is_empty() {
				table = table.with_index_meta(idx_meta);
			}
			if let Some(MetadataRow::SqlView {
				dialect,
				sql,
				columns: view_cols,
				sources,
				virtual_view,
			}) = rows.get(&MetadataKey::sql_view(name))
			{
				if *virtual_view && table.view_over.is_empty() {
					table = table.with_view_over(sources.clone());
				}
				table = table.with_sql_view(surrealdb_sqlplan::SqlViewInfo {
					dialect: dialect.clone(),
					sql: sql.clone(),
					columns: view_cols.clone(),
					sources: sources.clone(),
					virtual_view: *virtual_view,
				});
			}
			// A materialized view is told from a table by the row that names what its query
			// reads.
			if let Some(view) = materials.get(*name) {
				if let Some(msql) = &view.sql {
					table = table.with_materialized_sql(msql.clone());
				}
				table
					.with_view_over(view.sources.clone())
					.with_view_reads(view.reads.clone())
					.as_materialized()
			} else {
				table
			}
		})
		.collect();
	for (schema, (name, _, indexes, ..)) in schemas.iter_mut().zip(&definitions) {
		let rid_col = record_id_cols.get(*name).map(String::as_str);
		schema.unlisted_indexes = table_unlisted_indexes(name, indexes, &rows, rid_col);
	}
	// `schemas` is in the order of `tables`: a view over groups lists the items of its select list.
	for (schema, table) in schemas.iter_mut().zip(tables.iter()) {
		if let Some(names) = grouped_view_columns(table) {
			schema.columns = grouped_columns(&schema.columns, &names);
		}
		if let Some(view) = materials.get(table.name.as_str()) {
			schema.columns = in_query_order(&schema.columns, &view.columns);
		}
		schema.comment.clone_from(&table.comment);
	}
	Ok(schemas)
}

/// Whether none of the PostgreSQL `stmts` can change the columns of a table, so that the tables
/// read before any of them runs are the tables each of them sees.
///
/// A statement is listed as keeping the columns; one that is not listed, whatever is added to the
/// dialect, is taken to change them.
#[cfg(feature = "postgres")]
pub(super) fn pgsql_keeps_columns(stmts: &[surrealdb_pgsql::ast::stmt::Statement]) -> bool {
	use surrealdb_pgsql::ast::stmt::Statement;
	stmts.iter().all(|stmt| {
		matches!(
			stmt,
			Statement::Copy(_)
				| Statement::Select(_)
				| Statement::Insert(_)
				| Statement::Update(_)
				| Statement::Delete(_)
				| Statement::Truncate(_)
				| Statement::CreateIndex(_)
				| Statement::CommentOn(_)
				| Statement::CreateExtension(_)
				| Statement::CreateType(_)
				| Statement::AlterType(_)
				| Statement::CreateDomain(_)
				| Statement::CreateSequence(_)
				| Statement::AlterSequence(_)
				| Statement::AlterDomain(_)
				| Statement::CreateCompositeType(_)
				| Statement::Transaction(_)
				| Statement::Set(_)
				| Statement::Show(_)
				| Statement::Reset(_)
				| Statement::Explain(_)
				| Statement::Prepare(_)
				| Statement::Execute(_)
				| Statement::Deallocate(_)
				| Statement::Empty
		)
	})
}

/// [`pgsql_keeps_columns`] for MySQL statements.
#[cfg(feature = "mysql")]
pub(super) fn mysql_keeps_columns(stmts: &[surrealdb_mysql::ast::stmt::Statement]) -> bool {
	use surrealdb_mysql::ast::stmt::Statement;
	stmts.iter().all(|stmt| {
		// A `FULLTEXT` index is refused over a column that is not text, which only the declared
		// type of the column tells, so its request is lowered against the shapes of the columns.
		matches!(
			stmt,
			Statement::CreateIndex(index) if !index.fulltext
		) || matches!(
			stmt,
			Statement::Select(_)
				| Statement::Insert(_)
				| Statement::Update(_)
				| Statement::Delete(_)
				| Statement::Replace(_)
				| Statement::Truncate(_)
				| Statement::DropIndex(_)
				| Statement::CreateUser(_)
				| Statement::DropUser(_)
				| Statement::LockTables(_)
				| Statement::UnlockTables(_)
				| Statement::Prepare(_)
				| Statement::Execute(_)
				| Statement::Deallocate(_)
				| Statement::Use(_)
				| Statement::Set(_)
				| Statement::Show(_)
				| Statement::Describe(_)
				| Statement::Explain(_)
				| Statement::Transaction(_)
		)
	})
}

/// What the datastore knows of the tables a statement names, as the catalog it is bound against.
pub(super) struct Described {
	pub(super) catalog: MemoryCatalog,
	/// Whether lowering against `catalog` can differ from lowering against none: a column holds
	/// links or vectors, a vector column has an HNSW index, a column has a type that text written
	/// to it is read as, or a table declares all the columns it has.
	pub(super) shapes_lowering: bool,
}

/// Why the tables of a statement are read.
#[derive(Clone, Copy)]
pub(super) enum Purpose {
	/// Lowering the statements of a request.
	#[cfg_attr(not(feature = "postgres"), allow(dead_code))]
	Lowering,
	/// Lowering the statements of a MySQL request, which reads a value written to a date, a
	/// datetime or an unsigned column as the type of the column, as MySQL does.
	#[cfg_attr(not(feature = "mysql"), allow(dead_code))]
	LoweringMySql,
	/// Describing the result of one `SELECT` to its client, which is also told the types of the
	/// columns it reads.
	Describing,
}

/// What a client told of the parameters of the statements of a request.
#[derive(Clone, Copy, Default)]
pub(super) struct Parameters<'a> {
	/// The OIDs the client declared for the parameters, by position, when it prepared the
	/// statement.
	pub(super) types: Option<&'a [i32]>,
	/// Effective PostgreSQL OIDs used to decode bound parameter values on the wire (declared or
	/// inferred), by position.
	pub(super) bound_types: Option<&'a [i32]>,
	/// The values the client bound to the parameters, by position, for the parameters whose
	/// lowering reads the value ([`BinderCatalog::parameter_value`]).
	pub(super) values: &'a [Option<ParameterValue>],
}

/// How the statements of a request are lowered against the catalog.
#[derive(Clone, Copy)]
pub(super) struct LoweringMode {
	/// Whether the columns of the tables stay as the catalog describes them while the request
	/// runs, which a request that holds DDL does not guarantee.
	pub(super) columns_stay: bool,
	/// Why the tables are read.
	pub(super) purpose: Purpose,
}

/// Which columns of a table are told their scalar type.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ColumnTypes {
	/// None.
	None,
	/// The columns of a date, time, timestamp or interval type, which a comparison or an
	/// arithmetic operation over them converts its other operand to, and the columns that hold
	/// arrays, which `||` joins as arrays and not as text.
	Temporal,
	/// Every column of a scalar type.
	All,
}

impl Purpose {
	/// The columns whose scalar types are read.
	pub(super) fn column_types(self) -> ColumnTypes {
		match self {
			Self::Lowering | Self::LoweringMySql => ColumnTypes::Temporal,
			Self::Describing => ColumnTypes::All,
		}
	}
}

/// The tables `tables` of the database `ns`/`db`, as read through `txn`.
///
/// A column that holds links is named. With `types` the columns it selects of a scalar type are
/// typed, and with `columns` a table that is `SCHEMAFULL` and not a view is described as having the
/// columns it defines and no others: see [`declared_columns`]. A database that does not exist has
/// no tables.
///
/// `columns` is set only for a reader that may be told the columns, which is what viewing the
/// definitions of the tables allows. Without it only the links are read: they decide how an
/// operand is converted and are never answered to the reader, whereas a column that is declared
/// reads as NONE and one that is not is an error, which tells them apart.
///
/// A column that holds vectors is named with its dimensions, and the HNSW indexes over a table
/// that has one are listed. Like the links they are read with the datastore's authority and decide
/// how a statement lowers: how text written to the column is read, and whether a nearest-neighbour
/// search is asked of an index. A statement that defines an index over the column is told the
/// dimensions it needs, which only a reader who may define it learns from that statement's result.
///
/// The catalog names `db` as its current database, which is what the table-name resolution of both
/// dialects checks a qualified name against: a table of another database is refused, where a
/// catalog without a current database accepts any qualifier.
pub(super) async fn describe_tables(
	txn: &Transaction,
	ns: &str,
	db: &str,
	tables: &[String],
	columns: bool,
	types: ColumnTypes,
	mysql_writes: bool,
) -> Result<Described> {
	let mut catalog = MemoryCatalog::new();
	catalog.set_database(Some(db.to_owned()));
	let mut described = Described {
		catalog,
		shapes_lowering: false,
	};
	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(described);
	};
	let user_types = {
		use crate::catalog::providers::TypeProvider;
		txn.all_db_types(database.namespace_id, database.database_id, None).await?
	};
	let is_enum = |name: &str| names_union(&user_types, name);
	let mut composite_columns = false;
	let mut enum_columns = false;
	let mut targets: BTreeSet<String> = BTreeSet::new();
	let mut generated_keys: Vec<MetadataKey> = Vec::new();
	let has_metadata = !tables.is_empty() && holds_metadata_table(txn, ns, db).await?;
	// Expand virtual SQL views (`Row::SqlView { virtual_view: true }`) transitively so every
	// underlying source table gets its links, column types, and record-id mapping described too.
	let mut all_tables_vec: Vec<String> = Vec::with_capacity(tables.len());
	let mut seen_tables: BTreeSet<String> = BTreeSet::new();
	let mut queue: std::collections::VecDeque<String> = std::collections::VecDeque::new();
	for t in tables {
		if seen_tables.insert(t.clone()) {
			queue.push_back(t.clone());
			all_tables_vec.push(t.clone());
		}
	}
	let mut table_meta_rows = std::collections::HashMap::new();
	if has_metadata {
		while !queue.is_empty() {
			let batch: Vec<String> = queue.drain(..).collect();
			let keys: Vec<MetadataKey> = batch
				.iter()
				.flat_map(|table| {
					[
						MetadataKey::table(table.as_str()),
						MetadataKey::column_order(table.as_str()),
						MetadataKey::sql_view(table.as_str()),
					]
				})
				.collect();
			let fetched =
				metadata_rows(txn, database.namespace_id, database.database_id, &keys).await?;
			for table in &batch {
				if let Some(MetadataRow::SqlView {
					dialect,
					sql,
					columns: view_cols,
					sources,
					virtual_view,
				}) = fetched.get(&MetadataKey::sql_view(table.as_str()))
				{
					described.catalog.add_sql_view(
						table,
						surrealdb_sqlplan::SqlViewInfo {
							dialect: dialect.clone(),
							sql: sql.clone(),
							columns: view_cols.clone(),
							sources: sources.clone(),
							virtual_view: *virtual_view,
						},
					);
					if *virtual_view {
						described.shapes_lowering = true;
						for src in sources {
							if seen_tables.insert(src.clone()) {
								queue.push_back(src.clone());
								all_tables_vec.push(src.clone());
							}
						}
					}
				}
			}
			table_meta_rows.extend(fetched);
		}
	}
	for table in &all_tables_vec {
		let name = TableName::from(table.as_str());
		let fields = column_fields(txn, database.namespace_id, database.database_id, &name).await?;
		let table_meta = table_meta_rows.get(&MetadataKey::table(table.as_str()));
		let record_id_col: Option<&str> = if let Some(MetadataRow::RecordIdColumn {
			column,
		}) = table_meta
		{
			Some(column.as_str())
		} else {
			None
		};
		if let Some(pk_col) = record_id_col {
			described.catalog.add_record_id_column(table, pk_col);
			described.shapes_lowering = true;
		}
		// The default collation of a MySQL table, which a column `ALTER TABLE` adds takes.
		if has_metadata {
			generated_keys.push(MetadataKey::table_collation(table));
		}
		let mut has_vectors = false;
		for field in fields.iter() {
			if field.is_key_part() {
				continue;
			}
			if let Some(raw_column) = field.name.field_name() {
				let meta_col =
					surrealdb_sqlplan::catalog::sql_field_name(raw_column, record_id_col);
				if field.value.is_some()
					|| field.computed.is_some()
					|| default_sequence(field).is_some()
				{
					generated_keys.push(MetadataKey::field(table, meta_col));
				}
				if has_metadata {
					generated_keys.push(MetadataKey::collation(table, meta_col));
				}
				if field.sql_type.as_ref().is_some_and(|st| {
					st.dialect == SqlTypeDialect::PostgreSql
						&& st.text.eq_ignore_ascii_case("citext")
				}) {
					described.catalog.add_column_collation(table, meta_col, "citext");
					described.shapes_lowering = true;
				}
			}
			let (Some(raw_column), Some(declared)) = (field.name.field_name(), &field.field_kind)
			else {
				continue;
			};
			let is_detached = surrealdb_sqlplan::catalog::is_detached_id(record_id_col);
			let column =
				if is_detached && raw_column == surrealdb_sqlplan::catalog::DETACHED_ID_FIELD {
					"id"
				} else {
					raw_column
				};
			let alias_pk = (!is_detached && raw_column == "id").then_some(record_id_col).flatten();
			let held = surrealdb_sqlplan::EnumColumn::of_kind(declared, &is_enum);
			let resolved = resolved_kind(declared, &user_types);
			let kind = &resolved;
			let mut shape = ColumnShape::new(
				Some(kind.clone()),
				field.assert.as_ref(),
				!matches!(field.default, DefineDefault::None),
			);
			if let Some(default) = restatable_default(field) {
				shape = shape.with_default(default.clone());
			}
			if let Some(precision) = column_on_update(field) {
				shape = shape.with_on_update(precision);
			}
			shape = shape.with_reference(field.reference.is_some());
			if let Some(pk_col) = alias_pk {
				described.catalog.add_column_shape(table, pk_col, shape.clone());
			}
			described.catalog.add_column_shape(table, column, shape);
			if let Some(target) = link_target(kind) {
				targets.insert(target.to_owned());
				described.catalog.add_link(None, table, column, target);
				if surrealdb_sqlplan::kind_admits_none(kind) {
					described.catalog.add_nullable_link(table, column);
				}
				described.shapes_lowering = true;
			}
			if let Some(held) = held {
				enum_columns |= matches!(held.reference, surrealdb_sqlplan::EnumRef::Named(_));
				described.catalog =
					std::mem::take(&mut described.catalog).with_enum_column(table, column, held);
				described.shapes_lowering = true;
			}
			if types != ColumnTypes::All {
				add_write_type(&mut described, table, column, kind, mysql_writes);
				if let Some(pk_col) = alias_pk {
					add_write_type(&mut described, table, pk_col, kind, mysql_writes);
				}
			}
			if let Some(dimensions) = vector_dimension(kind) {
				described.catalog.add_vector(table, column, dimensions);
				described.shapes_lowering = true;
				has_vectors = true;
			}
			// A column declared with a SQL type is reported as that type to a client told the
			// types of the columns it reads, and a numeric/decimal column's declared scale also
			// shapes exact `AVG` formatting during execution.
			if let Some(declared) = declared_sql_type(field)
				&& (types == ColumnTypes::All
					|| (types != ColumnTypes::None
						&& declared.array_dimensions().is_empty()
						&& matches!(declared.base(), "numeric" | "decimal" | "dec" | "fixed")))
			{
				if let Some(pk_col) = alias_pk {
					described.catalog.add_sql_type(table, pk_col, declared.clone());
				}
				described.catalog.add_sql_type(table, column, declared);
			}
			// Text written to a JSON column is JSON text, which the lowering parses.
			if declared_json_type(field).is_some() {
				described.catalog.add_column_type(table, column, SqlType::Json);
				described.shapes_lowering = true;
				continue;
			}
			// A column declared as an array of JSON values holds arrays as the elements of its one
			// dimension, which the array operators must not read as a second dimension.
			if types != ColumnTypes::All && declares_array_of_json(field) {
				described.catalog.add_column_type(table, column, SqlType::Array(&SqlType::Json));
				described.shapes_lowering = true;
				continue;
			}
			// A declared SQL type that names its own wire type decides how the lowering reads the
			// column (a range column answers `@>` and `<@` with an element) as well as how the
			// column is described.
			let declared = declared_wire_type(field);
			if types != ColumnTypes::None
				&& let Some(ty) = declared
			{
				described.catalog.add_column_type(table, column, ty);
				if let Some(pk_col) = alias_pk {
					described.catalog.add_column_type(table, pk_col, ty);
				}
				described.shapes_lowering = true;
			} else if types != ColumnTypes::None {
				// A `json[]` or `jsonb[]` column is an array of `any`, which its kind alone
				// types as nothing.
				let mut ty = declared_json_array_type(field).unwrap_or_else(|| scalar_type(kind));
				// A link column is typed as the key of the table it links to.
				if types == ColumnTypes::All
					&& ty == SqlType::Unknown
					&& let Some(target) = link_target(kind)
				{
					ty = key_type(txn, &database, target).await?;
				}
				// A MySQL `BOOLEAN` column holds booleans that MySQL compares as the numbers 0
				// and 1, which the lowering reads from the column's type.
				let mysql_bool = mysql_writes && ty == SqlType::Bool;
				if ty != SqlType::Unknown
					&& (types == ColumnTypes::All
						|| ty.is_temporal()
						|| ty == SqlType::Uuid
						|| mysql_bool || matches!(
						ty,
						SqlType::Array(_)
							| SqlType::Int2 | SqlType::Int4
							| SqlType::Int8 | SqlType::Numeric
					)) {
					described.catalog.add_column_type(table, column, ty);
					if let Some(pk_col) = alias_pk {
						described.catalog.add_column_type(table, pk_col, ty);
					}
					if ty == SqlType::Uuid || mysql_bool {
						described.shapes_lowering = true;
					}
				}
			}
		}
		// Load table indexes when vector columns are present or when building full column/table
		// metadata (used for MySQL index-hint validation as well as vector search).
		let indexes = if has_vectors || columns {
			txn.all_tb_indexes(database.namespace_id, database.database_id, &name, None).await?
		} else {
			Default::default()
		};
		for index in indexes.iter() {
			let (crate::catalog::Index::Hnsw(params), false, [column]) =
				(&index.index, index.prepare_remove, index.cols.as_slice())
			else {
				continue;
			};
			let metric = match params.distance {
				crate::catalog::Distance::Euclidean => VectorMetric::L2,
				crate::catalog::Distance::Cosine => VectorMetric::Cosine,
				crate::catalog::Distance::InnerProduct => VectorMetric::NegativeInnerProduct,
				crate::catalog::Distance::Manhattan => VectorMetric::L1,
				crate::catalog::Distance::Chebyshev
				| crate::catalog::Distance::Hamming
				| crate::catalog::Distance::Jaccard
				| crate::catalog::Distance::Minkowski(_)
				| crate::catalog::Distance::Pearson
				| crate::catalog::Distance::CosineNormalized => continue,
			};
			if let Some(column) = column.field_name() {
				described.catalog.add_hnsw_index(table, column, metric);
				described.shapes_lowering = true;
			}
		}
		if !columns {
			continue;
		}
		let definition = txn.get_tb(database.namespace_id, database.database_id, &name, None);
		let definition = definition.await?;
		// The columns of an aggregated view are the items of its select list, which a client may
		// name and no other: its row's id is its group, not a column.
		if let Some(names) = definition.as_deref().and_then(grouped_view_columns) {
			let columns = names
				.iter()
				.enumerate()
				.map(|(ordinal, name)| ColumnInfo::new(name.as_str(), ordinal))
				.collect();
			described.catalog.add_table(TableSchema::new(table, columns).as_closed());
			described.shapes_lowering = true;
		}
		if let Some(definition) = definition
			&& definition.schemafull
			&& definition.view.is_none()
		{
			let mut declared = declared_columns(&definition, &fields, record_id_col);
			for field in fields.iter().filter(|field| !field.is_key_part()) {
				let (Some(column), Some((name, false))) =
					(field.name.field_name(), declared_user_type(field, &user_types))
				else {
					continue;
				};
				if let Some(info) = declared.iter_mut().find(|info| info.name == column) {
					info.composite = Some(name.to_owned());
					composite_columns = true;
				}
			}
			let view = table_meta.and_then(MaterializedViewInfo::of_row);
			let column_order = match table_meta_rows.get(&MetadataKey::column_order(table.as_str()))
			{
				Some(MetadataRow::ColumnOrder {
					columns,
				}) => Some(columns.as_slice()),
				_ => None,
			};
			// A materialized view lists its columns in the order of its query; a base table
			// created through SQL DDL lists them in its persisted declaration order.
			let declared = match &view {
				Some(view) => in_query_order(&declared, &view.columns),
				None => match column_order {
					Some(order) => in_query_order(&declared, order),
					None => declared,
				},
			};
			let mut schema = TableSchema::new(table, declared).as_closed();
			if !indexes.is_empty() {
				let visible_indexes =
					table_indexes(table, &indexes, &table_meta_rows, record_id_col)
						.into_iter()
						.filter(|idx| !idx.name.starts_with(HIDDEN_INDEX_PREFIX))
						.collect();
				schema = schema.with_indexes(visible_indexes);
			}
			if let Some(pk_col) = record_id_col {
				schema = schema.with_record_id_column(pk_col);
			}
			// A materialized view is told from a table by the row that names what its query reads.
			if let Some(view) = view {
				schema = schema.with_view_over(view.sources).with_view_reads(view.reads);
				schema = schema.as_materialized();
			} else if let Some(order) = column_order
				&& let Some(pos) = live_positional_order(order, &fields, record_id_col)
			{
				described.catalog.add_positional_columns(table, pos);
			}
			described.catalog.add_table(schema);
			described.catalog.add_null_columns(table, null_columns(&fields, record_id_col));
			// A table whose key is an `id` field, or is composed of columns, declares it.
			if !fields
				.iter()
				.any(|field| field.is_key_part() || field.name.field_name() == Some("id"))
			{
				described.catalog.add_generated_key(table);
			}
			described.catalog.add_default_columns(table, default_columns(&fields, record_id_col));
			described.shapes_lowering = true;
		}
	}
	// The composite type of a column describes how a result reads it.
	if composite_columns {
		let composites = sql_user_types(&user_types).composites;
		described.catalog = std::mem::take(&mut described.catalog).with_composites(composites);
	}
	// A parameter written to, or compared with, a column that holds the labels of a named enum
	// takes the type of that enum, whose identity only its definition gives.
	if enum_columns && types == ColumnTypes::All {
		let enums = sql_user_types(&user_types).enums;
		described.catalog = std::mem::take(&mut described.catalog).with_enums(enums);
	}
	if types != ColumnTypes::All {
		// Text written to a link column names a record of the table it links to by that table's
		// key, so the type of the key of every target is read too.
		for target in targets.iter().filter(|target| !tables.contains(target)) {
			let name = TableName::from(target.as_str());
			let fields =
				txn.all_tb_fields(database.namespace_id, database.database_id, &name, None);
			for field in fields.await?.iter() {
				if field.is_key_part() || field.name.field_name() != Some("id") {
					continue;
				}
				if let Some(kind) = &field.field_kind {
					add_write_type(&mut described, target, "id", kind, mysql_writes);
				}
			}
		}
	}
	if !generated_keys.is_empty() && has_metadata {
		let rows = metadata_rows(txn, database.namespace_id, database.database_id, &generated_keys)
			.await?;
		for (key, row) in rows {
			match row {
				MetadataRow::ColumnGenerated {
					mode,
					expression,
					identity,
				} => {
					described.catalog.add_generated_column(
						&key.table,
						&key.name,
						surrealdb_sqlplan::GeneratedColumn {
							mode,
							expression,
							identity,
						},
					);
					described.shapes_lowering = true;
				}
				MetadataRow::ColumnCollation {
					collation,
				} => {
					described.catalog.add_column_collation(&key.table, &key.name, collation);
					described.shapes_lowering = true;
				}
				MetadataRow::Check {
					..
				}
				| MetadataRow::Exclusion {
					..
				}
				| MetadataRow::ForeignKey {
					..
				}
				| MetadataRow::HiddenIndex
				| MetadataRow::Role {
					..
				}
				| MetadataRow::MaterializedView {
					..
				}
				| MetadataRow::FulltextMember {
					..
				}
				| MetadataRow::RecordIdColumn {
					..
				}
				| MetadataRow::ColumnOrder {
					..
				}
				| MetadataRow::Schema
				| MetadataRow::ObjectComment {
					..
				}
				| MetadataRow::TableGrant {
					..
				}
				| MetadataRow::TableRls {
					..
				}
				| MetadataRow::RlsPolicy {
					..
				}
				| MetadataRow::SqlView {
					..
				}
				| MetadataRow::SequenceMeta {
					..
				}
				| MetadataRow::IndexMeta {
					..
				}
				| MetadataRow::PrimaryKeyName {
					..
				}
				| MetadataRow::LinkForeignKeyActions {
					..
				} => {}
			}
		}
	}
	Ok(described)
}

/// The `FULLTEXT` indexes MySQL defined over `tables` of the database `ns`/`db`: the engine indexes
/// that a row of the metadata table says are members of one
/// ([`surrealdb_sqlplan::catalog::metadata::Row::FulltextMember`]), gathered by the name of the
/// index they are members of and ordered by the position of their column. An index that lacks a
/// member, or is being removed, is not one, and neither is a full-text index defined by any other
/// statement.
pub(super) async fn describe_fulltext(
	txn: &Transaction,
	ns: &str,
	db: &str,
	tables: &[String],
) -> Result<Vec<(String, FulltextIndexInfo)>> {
	let Some(database) = txn.get_db_by_name(ns, db, None).await? else {
		return Ok(Vec::new());
	};
	if !holds_metadata_table(txn, ns, db).await? {
		return Ok(Vec::new());
	}
	let mut candidates = Vec::new();
	for table in tables {
		let name = TableName::from(table.as_str());
		let indexes =
			txn.all_tb_indexes(database.namespace_id, database.database_id, &name, None).await?;
		for index in indexes.iter().filter(|index| !index.prepare_remove) {
			let (crate::catalog::Index::FullText(_), [column]) =
				(&index.index, index.cols.as_slice())
			else {
				continue;
			};
			let Some(column) = column.field_name() else {
				continue;
			};
			candidates.push((table, index.name.as_str().to_owned(), column.to_owned()));
		}
	}
	let keys: Vec<MetadataKey> =
		candidates.iter().map(|(table, name, _)| MetadataKey::index(table, name)).collect();
	let rows = metadata_rows(txn, database.namespace_id, database.database_id, &keys).await?;
	let mut found = Vec::new();
	for table in tables {
		let mut grouped: std::collections::BTreeMap<&str, Vec<(usize, String, String)>> =
			std::collections::BTreeMap::new();
		for (_, member, column) in candidates.iter().filter(|(owner, ..)| *owner == table) {
			let Some(MetadataRow::FulltextMember {
				index,
				position,
			}) = rows.get(&MetadataKey::index(table, member))
			else {
				continue;
			};
			grouped.entry(index).or_default().push((*position, column.clone(), member.clone()));
		}
		for (index_name, mut parts) in grouped {
			parts.sort_by_key(|(position, ..)| *position);
			if !parts.iter().enumerate().all(|(expected, (position, ..))| *position == expected) {
				continue;
			}
			let (columns, members) =
				parts.into_iter().map(|(_, column, member)| (column, member)).unzip();
			found.push((
				table.clone(),
				FulltextIndexInfo {
					name: index_name.to_owned(),
					columns,
					members,
				},
			));
		}
	}
	Ok(found)
}

/// Note that text written to `column` of `table` is read as the type of `kind`, if it has one.
/// With `mysql_writes`, text written to a date, datetime, time or unsigned column is read as well.
fn add_write_type(
	described: &mut Described,
	table: &str,
	column: &str,
	kind: &Kind,
	mysql_writes: bool,
) {
	let ty = scalar_type(kind);
	if mysql_writes
		&& matches!(
			ty,
			SqlType::Date
				| SqlType::Timestamp
				| SqlType::Interval
				| SqlType::UInt8
				| SqlType::Bytea
		) {
		described.catalog.add_write_type(table, column, ty);
		described.shapes_lowering = true;
	}
	if matches!(
		ty,
		SqlType::Int2
			| SqlType::Int4
			| SqlType::Int8
			| SqlType::Float4
			| SqlType::Float8
			| SqlType::Numeric
			| SqlType::Bool
			| SqlType::TimestampTz
			| SqlType::Uuid
			| SqlType::Json
	) {
		described.catalog.add_write_type(table, column, ty);
		described.shapes_lowering = true;
	}
}

/// The columns of the `SCHEMAFULL` table `definition`, whose field definitions are `fields`: `id`
/// first, then the others in name order, the catalog not keeping the order they were defined in.
///
/// A field defined by a path (`address.city`, `tags[*]`) is a column by its first name. The record
/// id components of a table whose `id` is composed are not columns, and the endpoints of a
/// relation table, `in` and `out`, are.
fn declared_columns(
	definition: &TableDefinition,
	fields: &[FieldDefinition],
	record_id_col: Option<&str>,
) -> Vec<ColumnInfo> {
	let mut names: Vec<&str> = fields
		.iter()
		.filter(|field| !field.is_key_part())
		.filter_map(|field| match field.name.first() {
			Some(Part::Field(name)) => Some(name.as_str()),
			Some(_) | None => None,
		})
		.collect();
	if matches!(definition.table_type, TableType::Relation(_)) {
		names.extend(["in", "out"]);
	}
	names.sort_unstable();
	names.dedup();
	let rest = names
		.into_iter()
		.filter(|name| *name != "id")
		.map(|name| surrealdb_sqlplan::catalog::sql_field_name(name, record_id_col));
	let key = (!hides_key(definition, fields)
		&& !surrealdb_sqlplan::catalog::is_detached_id(record_id_col))
	.then_some(record_id_col.unwrap_or("id"));
	key.into_iter()
		.chain(rest)
		.enumerate()
		.map(|(ordinal, name)| ColumnInfo::new(name, ordinal))
		.collect()
}

/// The columns of a table with the field definitions `fields` that hold NULL in a row written
/// without them, in name order: a top-level field other than `id` that has no type, or whose
/// type admits NULL, and that has no `DEFAULT`, `VALUE` or `COMPUTED` clause. A field with one
/// of those clauses is given its value by the write, and one whose type refuses NULL
/// (`option<int>`, a link that admits `NONE`) cannot hold it.
fn null_columns(fields: &[FieldDefinition], record_id_col: Option<&str>) -> Vec<String> {
	let mut columns: Vec<String> = fields
		.iter()
		.filter(|field| !field.is_key_part())
		.filter(|field| {
			matches!(field.default, DefineDefault::None)
				&& !field_sets_own_value(field)
				&& field.computed.is_none()
				&& field.field_kind.as_ref().is_none_or(surrealdb_sqlplan::kind_admits_null)
		})
		.filter_map(|field| field.name.field_name())
		.filter(|name| *name != "id")
		.map(|name| surrealdb_sqlplan::catalog::sql_field_name(name, record_id_col).to_owned())
		.collect();
	columns.sort_unstable();
	columns.dedup();
	columns
}

/// The columns of a table with the field definitions `fields` that take a default in a row written
/// without them, in name order, with the expression that gives it; see [`restatable_default`].
fn default_columns(fields: &[FieldDefinition], record_id_col: Option<&str>) -> Vec<(String, Expr)> {
	let mut columns: Vec<(String, Expr)> = fields
		.iter()
		.filter_map(|field| {
			let default = restatable_default(field)?;
			let raw = field.name.field_name()?;
			let sql = surrealdb_sqlplan::catalog::sql_field_name(raw, record_id_col);
			Some((sql.to_owned(), default.clone()))
		})
		.collect();
	columns.sort_by(|a, b| a.0.cmp(&b.0));
	columns.dedup_by(|a, b| a.0 == b.0);
	columns
}

/// The expression of the `DEFAULT` of `field` where that is what a write computes for the field
/// and the expression means the same wherever it is written: a top-level field other than `id`
/// with a `DEFAULT` clause and with neither a `VALUE` nor a `COMPUTED` one, whose default reads no
/// other field of the row (or whose reads cannot be told, in which case it is left out: it is
/// evaluated where it is used, which is not the row it is a default of).
fn restatable_default(field: &FieldDefinition) -> Option<&Expr> {
	if field.is_key_part()
		|| field_sets_own_value(field)
		|| field.computed.is_some()
		|| field.name.field_name().is_none_or(|name| name == "id")
	{
		return None;
	}
	let (DefineDefault::Set(default) | DefineDefault::Always(default)) = &field.default else {
		return None;
	};
	let reads = extract_computed_deps(default);
	(reads.is_complete && reads.fields.is_empty()).then_some(default)
}

/// The SQL type of the key of `table`, which is the type of its `id` field; a column that links
/// to the table has that type. A table with no `id` of a single type has none.
async fn key_type(
	txn: &Transaction,
	database: &crate::catalog::DatabaseDefinition,
	table: &str,
) -> Result<SqlType> {
	let fields = txn
		.all_tb_fields(database.namespace_id, database.database_id, &TableName::from(table), None)
		.await?;
	let id = fields.iter().find(|field| field.name.field_name() == Some("id"));
	Ok(id.and_then(|field| field.field_kind.as_ref()).map_or(SqlType::Unknown, scalar_type))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::expr::reference::ReferenceDeleteStrategy;
	use crate::expr::{Idiom, Part};

	fn record(table: &str) -> Kind {
		Kind::Record(vec![TableName::from(table)])
	}

	#[test]
	fn a_link_is_a_type_naming_one_table_and_nothing_else() {
		assert_eq!(link_target(&record("dept")), Some("dept"));
		assert_eq!(link_target(&Kind::Either(vec![Kind::None, record("dept")])), Some("dept"));
		assert_eq!(link_target(&Kind::Either(vec![record("dept"), Kind::Null])), Some("dept"));
		assert_eq!(
			link_target(&Kind::Either(vec![Kind::None, Kind::Either(vec![record("dept")])])),
			Some("dept")
		);
	}

	#[test]
	fn other_types_are_not_links() {
		assert_eq!(link_target(&Kind::Record(Vec::new())), None);
		assert_eq!(link_target(&Kind::Record(vec!["a".into(), "b".into()])), None);
		assert_eq!(link_target(&Kind::Either(vec![record("a"), record("b")])), None);
		assert_eq!(link_target(&Kind::Either(vec![record("dept"), Kind::Int])), None);
		assert_eq!(link_target(&Kind::Either(vec![Kind::Int, record("dept")])), None);
		assert_eq!(link_target(&Kind::Array(Box::new(record("dept")), None)), None);
		assert_eq!(link_target(&Kind::Any), None);
		assert_eq!(link_target(&Kind::Either(vec![Kind::None, Kind::Null])), None);
	}

	#[test]
	fn an_array_of_floats_of_a_given_length_is_a_vector() {
		let floats = |count: Option<u64>| Kind::Array(Box::new(Kind::Float), count);
		assert_eq!(vector_dimension(&floats(Some(3))), Some(3));
		assert_eq!(vector_dimension(&Kind::Array(Box::new(Kind::F32), Some(8))), Some(8));
		assert_eq!(
			vector_dimension(&Kind::Either(vec![Kind::None, Kind::Null, floats(Some(3))])),
			Some(3)
		);
		assert_eq!(scalar_type(&floats(Some(3))), SqlType::Vector);
		assert_eq!(scalar_type(&Kind::Either(vec![Kind::None, floats(Some(3))])), SqlType::Vector);
	}

	#[test]
	fn other_arrays_are_not_vectors() {
		let array = |kind: Kind, count: Option<u64>| Kind::Array(Box::new(kind), count);
		assert_eq!(vector_dimension(&array(Kind::Float, None)), None);
		assert_eq!(vector_dimension(&array(Kind::Int, Some(3))), None);
		assert_eq!(vector_dimension(&array(array(Kind::Float, Some(3)), Some(3))), None);
		assert_eq!(vector_dimension(&Kind::Float), None);
		assert_eq!(
			vector_dimension(&Kind::Either(vec![array(Kind::Float, Some(3)), Kind::String])),
			None
		);
		assert_eq!(scalar_type(&array(Kind::Float, None)), SqlType::Array(&SqlType::Float8));
		assert_eq!(scalar_type(&array(Kind::Int, Some(3))), SqlType::Array(&SqlType::Int8));
	}

	#[test]
	fn an_array_of_a_scalar_is_typed_and_other_collections_are_not() {
		use surrealdb_sqlplan::SqlType;
		let array = |kind: Kind| Kind::Array(Box::new(kind), None);
		assert_eq!(scalar_type(&array(Kind::String)), SqlType::Array(&SqlType::Text));
		assert_eq!(scalar_type(&array(Kind::Int)), SqlType::Array(&SqlType::Int8));
		assert_eq!(
			scalar_type(&Kind::Either(vec![Kind::None, array(Kind::String)])),
			SqlType::Array(&SqlType::Text)
		);
		assert_eq!(
			scalar_type(&array(array(Kind::String))),
			SqlType::Array(&SqlType::Array(&SqlType::Text))
		);
		assert_eq!(scalar_type(&array(array(array(Kind::String)))), SqlType::Unknown);
		assert_eq!(scalar_type(&array(array(Kind::Any))), SqlType::Unknown);
		assert_eq!(scalar_type(&array(Kind::Any)), SqlType::Unknown);
		assert_eq!(scalar_type(&array(record("dept"))), SqlType::Unknown);
		assert_eq!(scalar_type(&Kind::Set(Box::new(Kind::String), None)), SqlType::Unknown);
	}

	fn array(kind: Kind) -> Kind {
		Kind::Array(Box::new(kind), None)
	}

	fn column(kind: &Kind) -> (Option<String>, bool) {
		column_type_name(Some(kind))
	}

	fn typed(name: &str, kind: Option<Kind>) -> FieldDefinition {
		FieldDefinition {
			name: Idiom::field(name),
			field_kind: kind,
			..Default::default()
		}
	}

	fn nested(path: &[&str]) -> Idiom {
		Idiom(path.iter().map(|name| Part::Field((*name).into())).collect())
	}

	#[test]
	fn a_column_is_named_by_its_scalar_type_and_nullable_unless_it_excludes_absence() {
		let named = |name: &str, nullable: bool| (Some(name.to_owned()), nullable);
		assert_eq!(column(&Kind::Int), named("bigint", false));
		assert_eq!(column(&Kind::String), named("text", false));
		assert_eq!(column(&Kind::Bool), named("boolean", false));
		assert_eq!(column(&Kind::Float), named("double precision", false));
		assert_eq!(column(&Kind::Decimal), named("numeric", false));
		assert_eq!(column(&Kind::Datetime), named("timestamp with time zone", false));
		assert_eq!(column(&Kind::Duration), named("interval", false));
		assert_eq!(column(&Kind::Uuid), named("uuid", false));
		assert_eq!(column(&Kind::Bytes), named("bytea", false));
		assert_eq!(column(&Kind::Object), named("jsonb", false));
		assert_eq!(column(&array(Kind::String)), named("text[]", false));
		assert_eq!(column(&array(array(Kind::Int))), named("bigint[]", false));
		assert_eq!(
			column(&Kind::Either(vec![Kind::None, array(Kind::Int)])),
			named("bigint[]", true)
		);
		assert_eq!(column(&Kind::Either(vec![Kind::String, Kind::Null])), named("text", true));
		assert_eq!(column(&Kind::Any), (None, true));
		assert_eq!(column(&Kind::Either(vec![Kind::Int, Kind::String])), (None, false));
		assert_eq!(column(&record("dept")), (None, false));
		assert_eq!(column_type_name(None), (None, true));
	}

	#[test]
	fn the_columns_of_a_table_are_its_top_level_fields_with_id_first() {
		let fields = [
			typed("name", Some(Kind::String)),
			FieldDefinition {
				name: nested(&["address", "city"]),
				field_kind: Some(Kind::String),
				..Default::default()
			},
			FieldDefinition {
				name: Idiom(vec![Part::Field("tags".into()), Part::All]),
				field_kind: Some(Kind::String),
				..Default::default()
			},
			typed("id", Some(Kind::Int)),
			typed("tags", Some(Kind::Either(vec![Kind::None, array(Kind::String)]))),
			FieldDefinition {
				key_part: Some(0),
				..typed("part", Some(Kind::Int))
			},
		];
		let column = |name: &str, ordinal, ty: Option<&str>, nullable| ColumnInfo {
			name: name.to_owned(),
			ordinal,
			data_type: ty.map(str::to_owned),
			is_nullable: nullable,
			default: None,
			sequence: None,
			enum_held: None,
			domain: None,
			composite: None,
			declared: None,
			comment: None,
			on_update: None,
			generated: None,
			collation: None,
		};
		let empty_rows = std::collections::HashMap::new();
		assert_eq!(
			table_columns("t", &fields, &KeyTypes::new(), &[], &empty_rows, false, None),
			vec![
				column("id", 0, Some("bigint"), false),
				column("name", 1, Some("text"), false),
				column("tags", 2, Some("text[]"), true),
			]
		);
		assert_eq!(
			table_columns("t", &[], &KeyTypes::new(), &[], &empty_rows, false, None),
			vec![column("id", 0, None, false)]
		);
	}

	fn declared_sql(name: &str, kind: Kind) -> FieldDefinition {
		FieldDefinition {
			sql_type: Some(crate::expr::statements::define::SqlType {
				dialect: SqlTypeDialect::MySql,
				text: "int".to_owned(),
			}),
			..typed(name, Some(kind))
		}
	}

	fn table_of(schemafull: bool, table_type: TableType) -> TableDefinition {
		use crate::catalog::{DatabaseId, FromStored, NamespaceId, StoredTableDefinition, TableId};
		let mut table = TableDefinition::from_stored(&StoredTableDefinition::new(
			NamespaceId(0),
			DatabaseId(0),
			TableId(0),
			TableName::from("t"),
		))
		.expect("a definition");
		table.schemafull = schemafull;
		table.table_type = table_type;
		table
	}

	fn schemafull(table_type: TableType) -> TableDefinition {
		table_of(true, table_type)
	}

	#[test]
	fn a_table_of_declared_columns_that_declares_no_key_hides_the_key_the_engine_gives_it() {
		let keyless = [declared_sql("a", Kind::Int), declared_sql("b", Kind::String)];
		let table = schemafull(TableType::Normal);
		assert!(hides_key(&table, &keyless));
		let columns = table_columns(
			"t",
			&keyless,
			&KeyTypes::new(),
			&[],
			&std::collections::HashMap::new(),
			true,
			None,
		);
		let names: Vec<_> = columns.iter().map(|c| (c.name.as_str(), c.ordinal)).collect();
		assert_eq!(names, [("a", 0), ("b", 1)]);
		assert_eq!(declared_columns(&table, &keyless, None).len(), 2);
		let names: Vec<_> = declared_columns(&table, &keyless, None)
			.into_iter()
			.map(|c| (c.name, c.ordinal))
			.collect();
		assert_eq!(names, [("a".to_owned(), 0), ("b".to_owned(), 1)]);
	}

	#[test]
	fn a_table_that_declares_a_key_or_is_not_a_table_of_declared_columns_keeps_its_id() {
		let table = schemafull(TableType::Normal);
		let with_id = [declared_sql("id", Kind::Int), declared_sql("a", Kind::Int)];
		assert!(!hides_key(&table, &with_id));
		let composite = [
			FieldDefinition {
				key_part: Some(0),
				..declared_sql("part", Kind::Int)
			},
			declared_sql("a", Kind::Int),
		];
		assert!(!hides_key(&table, &composite));
		// A table that no SQL DDL created has no declared type, and its `id` is the handle.
		let native = [typed("a", Some(Kind::Int))];
		assert!(!hides_key(&table, &native));
		assert!(!hides_key(&table, &[]));
		let keyless = [declared_sql("a", Kind::Int)];
		assert!(!hides_key(&table_of(false, TableType::Normal), &keyless));
		assert!(!hides_key(&schemafull(TableType::Any), &keyless));
		let names: Vec<_> =
			declared_columns(&table, &with_id, None).into_iter().map(|c| c.name).collect();
		assert_eq!(names, ["id", "a"]);
	}

	#[test]
	fn a_link_column_has_the_type_of_the_key_it_links_to() {
		let fields = [
			typed("author", Some(record("user"))),
			typed("editor", Some(Kind::option(record("user")))),
			typed("owner", Some(record("team"))),
			typed("anyone", Some(Kind::Record(Vec::new()))),
		];
		let keys: KeyTypes = [("user".to_owned(), Some("bigint".to_owned()))].into();
		let columns =
			table_columns("t", &fields, &keys, &[], &std::collections::HashMap::new(), false, None);
		let typed = |name: &str| {
			let column = columns.iter().find(|c| c.name == name).unwrap();
			(column.data_type.clone(), column.is_nullable)
		};
		assert_eq!(typed("author"), (Some("bigint".to_owned()), false));
		assert_eq!(typed("editor"), (Some("bigint".to_owned()), true));
		assert_eq!(typed("owner"), (None, false));
		assert_eq!(typed("anyone"), (None, false));
	}

	#[test]
	fn a_json_array_column_is_typed_by_its_declared_type() {
		let declared = |name: &str, kind: Kind, text: &str| FieldDefinition {
			sql_type: Some(crate::expr::statements::define::SqlType {
				dialect: SqlTypeDialect::PostgreSql,
				text: text.to_owned(),
			}),
			..typed(name, Some(kind))
		};
		let fields = [
			declared("j", Kind::option(array(Kind::Any)), "json[]"),
			declared("jb", array(Kind::Any), "jsonb[]"),
			declared("grid", array(array(Kind::Any)), "jsonb[][]"),
			declared("deep", array(array(array(Kind::Any))), "jsonb[][][]"),
			declared("doc", Kind::Any, "jsonb"),
		];
		let columns = table_columns(
			"t",
			&fields,
			&KeyTypes::new(),
			&[],
			&std::collections::HashMap::new(),
			false,
			None,
		);
		let named = |name: &str| {
			let column = columns.iter().find(|c| c.name == name).unwrap();
			(column.data_type.clone(), column.is_nullable)
		};
		assert_eq!(named("j"), (Some("json[]".to_owned()), true));
		assert_eq!(named("jb"), (Some("jsonb[]".to_owned()), false));
		assert_eq!(named("grid"), (Some("jsonb[][]".to_owned()), false));
		assert_eq!(named("doc"), (Some("jsonb".to_owned()), true));
		let json_array = SqlType::Array(&SqlType::Json);
		assert_eq!(declared_json_array_type(&fields[0]), Some(json_array));
		assert_eq!(declared_json_array_type(&fields[1]), Some(json_array));
		assert_eq!(
			declared_json_array_type(&fields[2]),
			Some(SqlType::Array(&SqlType::Array(&SqlType::Json)))
		);
		assert_eq!(declared_json_array_type(&fields[3]), None);
		assert_eq!(declared_json_array_type(&fields[4]), None);
	}

	fn index(name: &str, cols: &[&str], kind: crate::catalog::Index) -> IndexDefinition {
		IndexDefinition {
			index_id: crate::catalog::IndexId(1),
			name: name.into(),
			table_name: TableName::from("t"),
			cols: cols.iter().map(|col| Idiom::field(*col)).collect(),
			index: kind,
			count_cond: None,
			prepare_remove: false,
			format_version: 1,
			comment: None,
			nulls_not_distinct: false,
			where_cond: None,
			key_exprs: None,
		}
	}

	#[test]
	fn only_ordered_and_unique_indexes_over_plain_fields_are_listed() {
		use crate::catalog::Index;
		let removing = IndexDefinition {
			prepare_remove: true,
			..index("gone", &["a"], Index::Idx)
		};
		let nested = IndexDefinition {
			cols: vec![nested(&["a", "b"])],
			..index("deep", &["a"], Index::Idx)
		};
		let listed = table_indexes(
			"t",
			&[
				index("t_a_idx", &["a"], Index::Idx),
				index("t_a_b_uniq", &["a", "b"], Index::Uniq),
				index("t_count", &[], Index::Count(None)),
				removing,
				nested,
			],
			&Default::default(),
			None,
		);
		let info = |name: &str, columns: &[&str], unique| IndexInfo {
			name: name.to_owned(),
			columns: columns.iter().map(|c| (*c).to_owned()).collect(),
			unique,
			..Default::default()
		};
		assert_eq!(
			listed,
			vec![info("t_a_idx", &["a"], false), info("t_a_b_uniq", &["a", "b"], true)]
		);
	}

	#[test]
	fn the_indexes_that_are_not_listed_are_named_apart() {
		use crate::catalog::Index;
		let removing = IndexDefinition {
			prepare_remove: true,
			..index("gone", &["a"], Index::Idx)
		};
		let nested = IndexDefinition {
			cols: vec![nested(&["a", "b"])],
			..index("deep", &["a"], Index::Idx)
		};
		let unlisted = table_unlisted_indexes(
			"t",
			&[
				index("t_a_idx", &["a"], Index::Idx),
				index("t_a_b_uniq", &["a", "b"], Index::Uniq),
				index("t_count", &[], Index::Count(None)),
				removing,
				nested,
			],
			&Default::default(),
			None,
		);
		assert_eq!(
			unlisted.iter().map(|index| index.name.as_str()).collect::<Vec<_>>(),
			["t_count", "deep"],
			"the indexes of other kinds and over nested paths, and not the one being removed"
		);
	}

	#[test]
	fn an_index_that_is_not_listed_carries_the_columns_it_reads() {
		use crate::catalog::Index;
		let over = |path: &[&str]| IndexDefinition {
			cols: vec![nested(path)],
			..index("deep", &["a"], Index::Idx)
		};
		let columns = |index: &IndexDefinition| {
			table_unlisted_indexes("t", std::slice::from_ref(index), &Default::default(), None)[0]
				.columns
				.clone()
		};
		let owned =
			|names: &[&str]| Some(names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>());
		assert_eq!(
			columns(&over(&["a", "b"])),
			owned(&["a"]),
			"a nested path reads its first field"
		);
		assert_eq!(
			columns(&IndexDefinition {
				cols: vec![nested(&["b", "x"]), nested(&["a"]), nested(&["b", "y"])],
				..index("deep", &["a"], Index::Idx)
			}),
			owned(&["a", "b"]),
			"each column once, whichever path reads it"
		);
		assert_eq!(
			columns(&index("text", &["body"], Index::Spatial)),
			owned(&["body"]),
			"an index of another kind reads the fields of its paths"
		);
		assert_eq!(
			columns(&index("t_count", &[], Index::Count(None))),
			owned(&[]),
			"a count index with no condition reads no column"
		);
		let counted = |cond: &str| IndexDefinition {
			count_cond: Some(crate::expr::Cond(crate::syn::expr(cond).expect("parses"))),
			..index("t_count", &[], Index::Count(None))
		};
		assert_eq!(
			columns(&counted("a > 1 AND b.c = 2")),
			owned(&["a", "b"]),
			"a count index reads what its condition reads"
		);
		assert_eq!(
			columns(&counted("(SELECT * FROM other WHERE x = a).len() > 0")),
			None,
			"a condition that reads fields the analysis cannot name leaves the columns unknown"
		);
		assert_eq!(
			columns(&IndexDefinition {
				cols: vec![Idiom(vec![Part::All, Part::Field("a".into())])],
				..index("odd", &["a"], Index::Idx)
			}),
			None,
			"a path that does not start with a field leaves the columns unknown"
		);
	}

	#[test]
	fn a_reference_field_that_links_to_one_table_is_a_foreign_key() {
		let reference = |on_delete| {
			Some(crate::expr::reference::Reference {
				on_delete,
				materialize: None,
			})
		};
		let fields = [
			FieldDefinition {
				reference: reference(ReferenceDeleteStrategy::Cascade),
				..typed("author", Some(record("user")))
			},
			FieldDefinition {
				reference: reference(ReferenceDeleteStrategy::Reject),
				..typed("editor", Some(Kind::Either(vec![Kind::None, record("user")])))
			},
			FieldDefinition {
				reference: reference(ReferenceDeleteStrategy::Unset),
				..typed("many", Some(Kind::Record(vec!["a".into(), "b".into()])))
			},
			typed("plain", Some(record("user"))),
			FieldDefinition {
				reference: reference(ReferenceDeleteStrategy::Unset),
				..typed("owner", Some(record("org")))
			},
		];
		let key = |column: &str, target: &str, on_delete| {
			ForeignKeyInfo::link(None, column, target, on_delete)
		};
		assert_eq!(
			table_foreign_keys("post", &fields, &[], &Default::default()),
			vec![
				key("author", "user", ReferentialAction::Cascade),
				key("editor", "user", ReferentialAction::NoAction),
				key("owner", "org", ReferentialAction::SetNull),
			]
		);
	}

	#[cfg(feature = "postgres")]
	#[test]
	fn a_pgsql_request_keeps_the_columns_unless_it_changes_a_table() {
		let keeps = |sql: &str| {
			pgsql_keeps_columns(&surrealdb_pgsql::parse_statements(sql).expect("the text parses"))
		};
		assert!(keeps("SELECT a FROM t; INSERT INTO t (a) VALUES (1); UPDATE t SET a = 2"));
		assert!(keeps("DELETE FROM t; TRUNCATE t; CREATE INDEX i ON t (a); BEGIN; COMMIT"));
		assert!(keeps("COMMENT ON TABLE t IS 'x'; COMMENT ON COLUMN t.a IS NULL"));
		assert!(!keeps("ALTER TABLE t ADD COLUMN b INT; SELECT b FROM t"));
		assert!(!keeps("ALTER TABLE t ADD COLUMN b INT; COMMENT ON COLUMN t.b IS 'x'"));
		assert!(!keeps("SELECT a FROM t; DROP TABLE t"));
		assert!(!keeps("CREATE TABLE t (a INT)"));
		assert!(!keeps("CREATE VIEW v AS SELECT a FROM t"));
	}

	#[cfg(feature = "mysql")]
	#[test]
	fn a_mysql_request_keeps_the_columns_unless_it_changes_a_table() {
		let keeps = |sql: &str| {
			mysql_keeps_columns(&surrealdb_mysql::parse_statements(sql).expect("the text parses"))
		};
		assert!(keeps("SELECT a FROM t; INSERT INTO t (a) VALUES (1); UPDATE t SET a = 2"));
		assert!(keeps("REPLACE INTO t (a) VALUES (1); USE d; DELETE FROM t; TRUNCATE t"));
		assert!(!keeps("ALTER TABLE t ADD COLUMN b INT; SELECT b FROM t"));
		assert!(!keeps("SELECT a FROM t; DROP TABLE t"));
		assert!(!keeps("CREATE TABLE t (a INT)"));
		assert!(!keeps("DROP DATABASE d"));
	}

	#[test]
	fn the_recording_catalog_notes_when_a_table_listing_is_asked_for() {
		let catalog = RecordingCatalog::default();
		assert!(catalog.get_table(Some("information_schema"), "columns").is_some());
		assert!(catalog.asked_table_listing());
		let catalog = RecordingCatalog::default();
		assert!(catalog.get_table(None, "pg_catalog.pg_class").is_some());
		assert!(catalog.asked_table_listing());
		let catalog = RecordingCatalog::default();
		assert!(catalog.get_table(Some("pg_catalog"), "pg_type").is_some());
		assert!(catalog.asked_table_listing());
		let catalog = RecordingCatalog::default();
		assert!(catalog.get_table(Some("pg_catalog"), "pg_namespace").is_some());
		assert!(catalog.get_table(None, "emp").is_none());
		assert!(!catalog.asked_table_listing());
		assert_eq!(catalog.into_tables(), vec!["emp".to_owned()]);
	}

	#[test]
	fn the_recording_catalog_notes_tables_but_not_system_ones() {
		let catalog = RecordingCatalog::default();
		assert!(catalog.get_table(None, "emp").is_none());
		assert_eq!(catalog.link_table(None, "emp", "dept"), None);
		assert_eq!(catalog.link_table(None, "dept", "boss"), None);
		assert_eq!(catalog.vector_dimension(None, "doc", "embedding"), None);
		assert!(catalog.hnsw_indexes(None, "doc").is_empty());
		// A system table is not one the datastore holds, however it is asked about.
		assert_eq!(catalog.vector_dimension(None, "pg_type", "oid"), None);
		assert!(catalog.hnsw_indexes(None, "pg_class").is_empty());
		assert_eq!(
			catalog.into_tables(),
			vec!["dept".to_owned(), "doc".to_owned(), "emp".to_owned()]
		);
	}

	#[test]
	fn a_column_whose_default_draws_from_a_sequence_lists_it() {
		use crate::expr::FunctionCall;

		let drawing = |sequence: &str| {
			DefineDefault::Set(Expr::FunctionCall(Box::new(FunctionCall {
				receiver: Function::Normal("sequence::nextval".to_string()),
				arguments: vec![Expr::Literal(Literal::String(sequence.into()))],
			})))
		};
		let fields = vec![
			FieldDefinition {
				default: drawing("t_id_seq"),
				..typed("id", Some(Kind::Int))
			},
			FieldDefinition {
				default: drawing("t_n_seq"),
				..typed("n", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(Expr::Literal(Literal::Integer(1))),
				..typed("plain", Some(Kind::Int))
			},
			typed("other", Some(Kind::String)),
		];
		let sequences: Vec<_> = table_columns(
			"t",
			&fields,
			&KeyTypes::new(),
			&[],
			&std::collections::HashMap::new(),
			false,
			None,
		)
		.into_iter()
		.map(|c| (c.name, c.sequence))
		.collect();
		assert_eq!(
			sequences,
			[
				("id".to_owned(), Some("t_id_seq".to_owned())),
				("n".to_owned(), Some("t_n_seq".to_owned())),
				("plain".to_owned(), None),
				("other".to_owned(), None),
			]
		);
	}

	#[test]
	fn a_column_that_admits_null_and_has_no_value_of_its_own_holds_null_when_left_out() {
		let nullable = |kind: Kind| Kind::Either(vec![Kind::None, Kind::Null, kind]);
		let one = DefineDefault::Set(Expr::Literal(Literal::Integer(1)));
		let fields = vec![
			typed("id", Some(nullable(Kind::Int))),
			typed("b", Some(nullable(Kind::String))),
			typed("a", Some(nullable(Kind::Int))),
			typed("untyped", Some(Kind::Any)),
			typed("required", Some(Kind::Int)),
			typed("optional", Some(Kind::Either(vec![Kind::None, Kind::Int]))),
			typed("link", Some(Kind::Either(vec![Kind::None, record("dept")]))),
			FieldDefinition {
				default: one,
				..typed("defaulted", Some(nullable(Kind::Int)))
			},
			FieldDefinition {
				default: DefineDefault::Always(Expr::Literal(Literal::Integer(1))),
				..typed("always", Some(nullable(Kind::Int)))
			},
			FieldDefinition {
				value: Some(Expr::Literal(Literal::Integer(1))),
				..typed("valued", Some(nullable(Kind::Int)))
			},
			FieldDefinition {
				computed: Some(Expr::Literal(Literal::Integer(1))),
				..typed("computed", Some(nullable(Kind::Int)))
			},
			FieldDefinition {
				name: nested(&["address", "city"]),
				field_kind: Some(nullable(Kind::String)),
				..Default::default()
			},
			typed("no_type", None),
		];
		assert_eq!(null_columns(&fields, None), ["a", "b", "no_type", "untyped"]);
	}
	#[test]
	fn a_column_with_a_default_and_no_value_of_its_own_takes_the_default_when_left_out() {
		let int = |n: i64| Expr::Literal(Literal::Integer(n));
		let fields = vec![
			FieldDefinition {
				default: DefineDefault::Set(int(1)),
				..typed("id", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(int(7)),
				..typed("seven", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Always(int(2)),
				..typed("always", Some(Kind::Int))
			},
			typed("plain", Some(Kind::Int)),
			FieldDefinition {
				default: DefineDefault::Set(int(3)),
				value: Some(int(4)),
				..typed("valued", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(int(3)),
				computed: Some(int(4)),
				..typed("computed", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(int(5)),
				name: nested(&["address", "city"]),
				field_kind: Some(Kind::Int),
				..Default::default()
			},
		];
		assert_eq!(
			default_columns(&fields, None),
			[("always".to_owned(), int(2)), ("seven".to_owned(), int(7))]
		);
		// No column is both given NULL and given a default when it is left out.
		let nulls = null_columns(&fields, None);
		assert!(default_columns(&fields, None).iter().all(|(column, _)| !nulls.contains(column)));
	}

	#[test]
	fn a_default_that_reads_another_field_is_not_listed_but_one_that_draws_a_number_is() {
		use crate::expr::{FunctionCall, Idiom};

		let draw = Expr::FunctionCall(Box::new(FunctionCall {
			receiver: Function::Normal("sequence::nextval".to_string()),
			arguments: vec![Expr::Literal(Literal::String("t_n_seq".into()))],
		}));
		let fields = vec![
			FieldDefinition {
				default: DefineDefault::Set(Expr::Idiom(Idiom::field("a".to_owned()))),
				..typed("reads", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(draw.clone()),
				..typed("n", Some(Kind::Int))
			},
		];
		assert_eq!(default_columns(&fields, None), [("n".to_owned(), draw)]);
	}

	#[test]
	fn a_column_lists_the_default_its_clause_gives_and_none_that_the_views_cannot_print() {
		use surrealdb_sqlplan::column_default::ColumnDefault;

		let int = |n: i64| Expr::Literal(Literal::Integer(n));
		let fields = vec![
			FieldDefinition {
				default: DefineDefault::Set(int(1)),
				..typed("id", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(Expr::Literal(Literal::String("anon".into()))),
				..typed("name", Some(Kind::String))
			},
			FieldDefinition {
				default: DefineDefault::Always(int(2)),
				..typed("always", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(int(3)),
				value: Some(int(4)),
				..typed("valued", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(int(3)),
				computed: Some(int(4)),
				..typed("computed", Some(Kind::Int))
			},
			FieldDefinition {
				default: DefineDefault::Set(Expr::FunctionCall(Box::new(
					crate::expr::FunctionCall {
						receiver: Function::Normal("sequence::nextval".to_string()),
						arguments: vec![Expr::Literal(Literal::String("t_n_seq".into()))],
					},
				))),
				..typed("numbered", Some(Kind::Int))
			},
			typed("plain", Some(Kind::Int)),
		];
		let columns = table_columns(
			"t",
			&fields,
			&KeyTypes::new(),
			&[],
			&std::collections::HashMap::new(),
			false,
			None,
		);
		let default_of = |name: &str| {
			columns.iter().find(|column| column.name == name).expect("the column").default.clone()
		};
		assert_eq!(default_of("id"), Some(ColumnDefault::Integer(1)));
		assert_eq!(default_of("name"), Some(ColumnDefault::String("anon".to_owned())));
		for name in ["always", "valued", "computed", "numbered", "plain"] {
			assert_eq!(default_of(name), None, "{name}");
		}
		// The draw from a sequence is the column's sequence, not a default of its own.
		let numbered = columns.iter().find(|column| column.name == "numbered").expect("the column");
		assert_eq!(numbered.sequence.as_deref(), Some("t_n_seq"));
	}

	#[test]
	fn the_default_a_shape_carries_is_one_that_means_the_same_wherever_it_is_written() {
		use crate::expr::{FunctionCall, Idiom};

		let int = |n: i64| Expr::Literal(Literal::Integer(n));
		let draw = Expr::FunctionCall(Box::new(FunctionCall {
			receiver: Function::Normal("sequence::nextval".to_string()),
			arguments: vec![Expr::Literal(Literal::String("t_n_seq".into()))],
		}));
		let defaulted = |name: &str, default: DefineDefault| FieldDefinition {
			default,
			..typed(name, Some(Kind::Int))
		};
		assert_eq!(restatable_default(&defaulted("a", DefineDefault::Set(int(2)))), Some(&int(2)));
		assert_eq!(
			restatable_default(&defaulted("a", DefineDefault::Always(int(3)))),
			Some(&int(3))
		);
		assert_eq!(
			restatable_default(&defaulted("a", DefineDefault::Set(draw.clone()))),
			Some(&draw)
		);
		assert_eq!(restatable_default(&typed("a", Some(Kind::Int))), None);
		// A default that reads another field means another thing in another row.
		let reads = Expr::Idiom(Idiom::field("b".to_owned()));
		assert_eq!(restatable_default(&defaulted("a", DefineDefault::Set(reads))), None);
		// A field with a `VALUE` or a `COMPUTED` clause is not given its default as it is written.
		let valued = FieldDefinition {
			value: Some(int(4)),
			..defaulted("a", DefineDefault::Set(int(2)))
		};
		assert_eq!(restatable_default(&valued), None);
		let computed = FieldDefinition {
			computed: Some(int(4)),
			..defaulted("a", DefineDefault::Set(int(2)))
		};
		assert_eq!(restatable_default(&computed), None);
		// The key of a row is not given a default as a column is.
		assert_eq!(restatable_default(&defaulted("id", DefineDefault::Set(int(1)))), None);
	}

	/// A view over `source` with `fields`, as the front ends read it.
	fn view_over(fields: Vec<Field>, source: &[FieldDefinition]) -> Vec<(String, Option<Kind>)> {
		view_fields(&TableName::from("v"), &Fields::Select(fields), source)
			.into_iter()
			.map(|field| (field.name.to_raw_string(), field.field_kind))
			.collect()
	}

	fn read(field: &str, alias: Option<&str>) -> Field {
		Field::Single(Selector {
			expr: Expr::Idiom(Idiom::field(field.to_owned())),
			alias: alias.map(|alias| Idiom::field(alias.to_owned())),
		})
	}

	fn source() -> Vec<FieldDefinition> {
		vec![
			typed("id", Some(Kind::I32)),
			typed("name", Some(Kind::String)),
			typed("city_id", Some(record("cities"))),
			typed("untyped", None),
		]
	}

	#[test]
	fn a_view_over_a_star_has_the_fields_of_its_source() {
		assert_eq!(
			view_over(vec![Field::All], &source()),
			[
				("id".to_owned(), Some(Kind::I32)),
				("name".to_owned(), Some(Kind::String)),
				("city_id".to_owned(), Some(record("cities"))),
				("untyped".to_owned(), None),
			]
		);
	}

	#[test]
	fn a_column_read_as_it_is_or_under_an_alias_has_the_type_of_the_field_it_reads() {
		assert_eq!(
			view_over(vec![read("name", Some("who")), read("city_id", None)], &source()),
			[
				("who".to_owned(), Some(Kind::String)),
				("city_id".to_owned(), Some(record("cities"))),
			]
		);
	}

	#[test]
	fn the_key_read_under_an_alias_has_the_type_of_the_id_field() {
		let key = Field::Single(Selector {
			expr: Expr::FunctionCall(Box::new(crate::expr::FunctionCall {
				receiver: Function::Normal("record::id".to_owned()),
				arguments: vec![Expr::Idiom(Idiom::field("id".to_owned()))],
			})),
			alias: Some(Idiom::field("uid".to_owned())),
		});
		assert_eq!(view_over(vec![key], &source()), [("uid".to_owned(), Some(Kind::I32))]);
	}

	#[test]
	fn a_column_read_from_its_source_has_the_sql_type_the_source_declares() {
		let declared = crate::expr::statements::define::SqlType {
			dialect: SqlTypeDialect::PostgreSql,
			text: "numeric(10,2)".to_owned(),
		};
		let source = vec![FieldDefinition {
			sql_type: Some(declared.clone()),
			..typed("price", Some(Kind::Decimal))
		}];
		let columns = view_fields(
			&TableName::from("v"),
			&Fields::Select(vec![read("price", None), read("price", Some("cost"))]),
			&source,
		);
		let found: Vec<_> = columns
			.iter()
			.map(|field| (field.name.to_raw_string(), field.sql_type.clone()))
			.collect();
		assert_eq!(
			found,
			[("price".to_owned(), Some(declared.clone())), ("cost".to_owned(), Some(declared))]
		);
	}

	#[test]
	fn a_later_item_replaces_an_earlier_column_of_the_same_name() {
		assert_eq!(
			view_over(vec![Field::All, read("name", Some("id"))], &source())[0],
			("id".to_owned(), Some(Kind::String))
		);
	}

	#[test]
	fn a_column_the_view_computes_or_the_source_lacks_has_no_definition() {
		let sum = Field::Single(Selector {
			expr: Expr::Literal(Literal::Integer(1)),
			alias: Some(Idiom::field("one".to_owned())),
		});
		assert_eq!(view_over(vec![sum, read("missing", None)], &source()), []);
	}

	#[test]
	fn the_projection_of_a_value_view_has_no_definition() {
		let value = Fields::Value(Box::new(Selector {
			expr: Expr::Idiom(Idiom::field("name".to_owned())),
			alias: None,
		}));
		assert!(view_fields(&TableName::from("v"), &value, &source()).is_empty());
	}

	/// A column the way the SQL front ends declare one that may hold no value: `none | null |
	/// kind`.
	fn nullable(kind: Kind) -> Option<Kind> {
		Some(Kind::Either(vec![Kind::None, Kind::Null, kind]))
	}

	fn numbers() -> Vec<FieldDefinition> {
		vec![
			typed("id", Some(Kind::I32)),
			typed("small", nullable(Kind::I16)),
			typed("qty", nullable(Kind::I32)),
			typed("big", nullable(Kind::Int)),
			typed("price", nullable(Kind::Decimal)),
			typed("f", nullable(Kind::Float)),
			typed("r", nullable(Kind::F32)),
			typed("name", nullable(Kind::String)),
		]
	}

	fn call(function: &str, arguments: Vec<Expr>) -> Expr {
		Expr::FunctionCall(Box::new(crate::expr::FunctionCall {
			receiver: Function::Normal(function.to_owned()),
			arguments,
		}))
	}

	fn field(name: &str) -> Expr {
		Expr::Idiom(Idiom::field(name.to_owned()))
	}

	/// `function` over the column `column` of `numbers`, selected as `alias`, as a view that groups
	/// keeps it: `IF count(..) = 0 THEN NULL ELSE function(column) END`.
	fn folded(function: &str, column: &str, alias: &str) -> Field {
		let none = Expr::IfElse(Box::new(crate::expr::statements::IfelseStatement {
			exprs: vec![(Expr::Literal(Literal::Bool(false)), Expr::Literal(Literal::Null))],
			close: Some(call(function, vec![field(column)])),
		}));
		Field::Single(Selector {
			expr: none,
			alias: Some(Idiom::field(alias.to_owned())),
		})
	}

	fn aggregates() -> Vec<(String, Option<Kind>)> {
		let count = Field::Single(Selector {
			expr: call("count", Vec::new()),
			alias: Some(Idiom::field("n".to_owned())),
		});
		let items = vec![
			read("name", Some("region")),
			count,
			folded("math::sum", "small", "s_small"),
			folded("math::sum", "qty", "s_qty"),
			folded("math::sum", "big", "s_big"),
			folded("math::sum", "price", "s_price"),
			folded("math::sum", "f", "s_f"),
			folded("math::sum", "r", "s_r"),
			folded("math::mean", "qty", "m_qty"),
			folded("math::min", "qty", "min_qty"),
			folded("math::max", "price", "max_price"),
		];
		view_fields(&TableName::from("v"), &Fields::Select(items), &numbers())
			.into_iter()
			.map(|field| (field.name.to_raw_string(), field.field_kind))
			.collect()
	}

	#[test]
	fn an_aggregate_column_has_the_type_postgresql_gives_it() {
		let columns = aggregates();
		let kind =
			|name: &str| columns.iter().find(|(column, _)| column == name).unwrap().1.clone();
		// A count is a `bigint`, never missing.
		assert_eq!(kind("n"), Some(Kind::Int));
		// The sum of integers is a `bigint`, of `bigint` and `numeric` values a `numeric`, and of
		// floating-point numbers the type of the numbers.
		assert_eq!(kind("s_small"), nullable(Kind::Int));
		assert_eq!(kind("s_qty"), nullable(Kind::Int));
		assert_eq!(kind("s_big"), nullable(Kind::Decimal));
		assert_eq!(kind("s_price"), nullable(Kind::Decimal));
		assert_eq!(kind("s_f"), nullable(Kind::Float));
		assert_eq!(kind("s_r"), nullable(Kind::F32));
		// The table view computes a mean as a float.
		assert_eq!(kind("m_qty"), nullable(Kind::Float));
		// A minimum and a maximum are of the column's type.
		assert_eq!(kind("min_qty"), nullable(Kind::I32));
		assert_eq!(kind("max_price"), nullable(Kind::Decimal));
		assert_eq!(kind("region"), nullable(Kind::String));
	}

	#[test]
	fn an_aggregate_the_front_ends_do_not_keep_has_no_definition() {
		let items = vec![
			folded("math::stddev", "qty", "sd"),
			folded("math::sum", "name", "s_name"),
			folded("math::sum", "missing", "s_missing"),
			Field::Single(Selector {
				expr: call("math::sum", vec![field("qty"), field("big")]),
				alias: Some(Idiom::field("two".to_owned())),
			}),
		];
		assert!(view_fields(&TableName::from("v"), &Fields::Select(items), &numbers()).is_empty());
	}

	fn aggregated(items: Vec<Field>) -> ViewDefinition {
		let count = Fields::Select(vec![Field::Single(Selector {
			expr: call("count", Vec::new()),
			alias: Some(Idiom::field("n".to_owned())),
		})]);
		let groups = crate::expr::Groups(vec![]);
		ViewDefinition::Aggregated {
			analysis: surrealdb_catalog::aggregation::AggregationAnalysis::analyze_fields_groups(
				&count, &groups, true,
			)
			.unwrap(),
			condition: None,
			tables: vec![TableName::from("sales")],
			groups,
			fields: Fields::Select(items),
		}
	}

	/// A view that keeps a projection of `sales`, selecting `items` where `condition` holds.
	fn projecting(items: Vec<Field>, condition: Option<&str>) -> ViewDefinition {
		ViewDefinition::Materialized {
			fields: Fields::Select(items),
			tables: vec![TableName::from("sales")],
			condition: condition.map(|text| crate::syn::expr(text).expect("a condition")),
			condition_body: None,
		}
	}

	fn reads(columns: &[&str], complete: bool) -> ViewReads {
		ViewReads {
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
			complete,
		}
	}

	#[test]
	fn a_view_reads_the_fields_its_projection_its_filter_and_its_groups_name() {
		assert_eq!(
			view_reads(&projecting(vec![read("name", Some("who")), read("city_id", None)], None)),
			reads(&["city_id", "name"], true),
			"a projection reads the field, whatever name it gives it"
		);
		assert_eq!(
			view_reads(&projecting(vec![read("name", None)], Some("region = 'x' AND size.w > 1"))),
			reads(&["name", "region", "size"], true),
			"a filter reads the first field of each path it names"
		);
		let expression = Field::Single(Selector {
			expr: call("string::uppercase", vec![field("name")]),
			alias: Some(Idiom::field("shout".to_owned())),
		});
		assert_eq!(
			view_reads(&projecting(vec![expression], None)),
			reads(&["name"], true),
			"an expression reads what its arguments read"
		);
		let mut grouped = aggregated(vec![
			read("region", None),
			Field::Single(Selector {
				expr: call("count", Vec::new()),
				alias: Some(Idiom::field("n".to_owned())),
			}),
		]);
		let ViewDefinition::Aggregated {
			groups,
			..
		} = &mut grouped
		else {
			panic!("an aggregated view");
		};
		*groups = crate::expr::Groups(vec![crate::expr::Group(nested(&["region", "code"]))]);
		assert_eq!(view_reads(&grouped), reads(&["region"], true), "a group key reads its field");
		assert_eq!(
			view_reads(&aggregated(vec![
				read("region", None),
				folded("math::sum", "amount", "total")
			])),
			reads(&["amount", "region"], true),
			"the column an aggregate folds is read, though no group key names it"
		);
	}

	#[test]
	fn a_view_that_takes_the_whole_row_or_reads_what_cannot_be_named_reads_at_least_what_it_names()
	{
		assert_eq!(
			view_reads(&projecting(vec![Field::All], None)),
			reads(&[], false),
			"a `*` takes every field the row has"
		);
		assert_eq!(
			view_reads(&projecting(vec![Field::All, read("name", None)], None)),
			reads(&["name"], false)
		);
		assert_eq!(
			view_reads(&projecting(vec![read("name", None)], Some("fn::keep($this)"))),
			reads(&["name"], false),
			"the call of a function that runs against the row reads fields it does not name"
		);
		assert_eq!(
			view_reads(&projecting(
				vec![read("name", None)],
				Some("(SELECT * FROM other WHERE x = region).len() > 0")
			)),
			reads(&["name"], false),
			"a subquery reads fields that cannot be told"
		);
	}

	#[test]
	fn the_columns_of_an_aggregated_view_are_the_items_of_its_select_list_in_order() {
		let definition = aggregated(vec![
			read("name", Some("region")),
			Field::Single(Selector {
				expr: call("count", Vec::new()),
				alias: Some(Idiom::field("n".to_owned())),
			}),
			read("city_id", None),
		]);
		assert_eq!(
			grouped_select_names(&definition),
			Some(vec!["region".to_owned(), "n".to_owned(), "city_id".to_owned()])
		);
		let columns = grouped_columns(
			&[
				ColumnInfo::new("id", 0),
				ColumnInfo::new("city_id", 1),
				ColumnInfo::new("n", 2),
				ColumnInfo::new("region", 3),
			],
			&["region".to_owned(), "n".to_owned(), "city_id".to_owned()],
		);
		let listed: Vec<_> =
			columns.iter().map(|column| (column.name.as_str(), column.ordinal)).collect();
		assert_eq!(listed, [("region", 0), ("n", 1), ("city_id", 2)]);
	}

	#[test]
	fn a_view_with_a_column_that_is_no_name_or_the_key_is_not_described_by_its_select_list() {
		// An item with no alias that is no field, a column named `id`, a name twice, a `*`.
		for items in [
			vec![Field::Single(Selector {
				expr: call("count", Vec::new()),
				alias: None,
			})],
			vec![read("name", Some("id"))],
			vec![read("name", Some("a")), read("city_id", Some("a"))],
			vec![Field::All],
		] {
			assert_eq!(grouped_select_names(&aggregated(items)), None);
		}
		// A view that keeps a projection has the key as a column.
		let projection = ViewDefinition::Materialized {
			fields: Fields::Select(vec![read("name", None)]),
			tables: vec![TableName::from("sales")],
			condition: None,
			condition_body: None,
		};
		assert_eq!(grouped_select_names(&projection), None);
	}

	/// The datastore of `setup`, with the view `view` rewritten to read `source` alone, as a
	/// catalog an earlier release wrote can hold it.
	async fn reading_only(
		setup: &str,
		view: &str,
		source: &str,
	) -> crate::exec::operators::test_util::TestDb {
		use crate::catalog::providers::{DatabaseProvider, TableProvider};
		use crate::kvs::TransactionType::Write;

		let db = crate::exec::operators::test_util::TestDb::new(setup).await;
		let txn = db.datastore().transaction(Write).await.unwrap();
		let database = txn.get_db_by_name("test", "test", None).await.unwrap().unwrap();
		let view = TableName::from(view);
		let mut definition = (*txn
			.get_tb(database.namespace_id, database.database_id, &view, None)
			.await
			.unwrap()
			.unwrap())
		.clone();
		let Some(ViewDefinition::Materialized {
			tables,
			..
		}) = &mut definition.view
		else {
			panic!("`{view}` must be a materialized view");
		};
		*tables = vec![TableName::from(source)];
		txn.replace_tb("test", "test", &definition).await.unwrap();
		txn.commit().await.unwrap();
		db
	}

	async fn columns_of(
		db: &crate::exec::operators::test_util::TestDb,
		table: &str,
	) -> Result<Vec<String>> {
		use crate::catalog::providers::DatabaseProvider;
		use crate::kvs::TransactionType::Read;

		let txn = db.datastore().transaction(Read).await.unwrap();
		let database = txn.get_db_by_name("test", "test", None).await.unwrap().unwrap();
		let fields = column_fields(
			&txn,
			database.namespace_id,
			database.database_id,
			&TableName::from(table),
		)
		.await?;
		Ok(fields.iter().filter_map(|field| field.name.field_name().map(str::to_owned)).collect())
	}

	const LAYERED: &str = "DEFINE TABLE src SCHEMAFULL; DEFINE FIELD n ON src TYPE int;
		DEFINE TABLE v1 AS SELECT n FROM src;
		DEFINE TABLE v2 AS SELECT n FROM v1;
		DEFINE TABLE v3 AS SELECT n FROM v2;";

	#[tokio::test]
	async fn the_columns_of_a_view_over_views_are_those_of_the_table_below_them() {
		let db = crate::exec::operators::test_util::TestDb::new(LAYERED).await;
		assert_eq!(columns_of(&db, "v3").await.unwrap(), ["n"]);
	}

	#[tokio::test]
	async fn views_that_read_each_other_have_no_columns_to_pass_through() {
		let db = reading_only(LAYERED, "v1", "v2").await;
		for table in ["v1", "v2", "v3"] {
			assert_eq!(columns_of(&db, table).await.unwrap(), [] as [&str; 0], "`{table}`");
		}
	}

	#[tokio::test]
	async fn a_view_that_reads_itself_has_no_columns_to_pass_through() {
		let db = reading_only(LAYERED, "v1", "v1").await;
		for table in ["v1", "v2", "v3"] {
			assert_eq!(columns_of(&db, table).await.unwrap(), [] as [&str; 0], "`{table}`");
		}
	}

	#[tokio::test]
	async fn three_views_in_a_ring_have_no_columns_to_pass_through() {
		let db = reading_only(LAYERED, "v1", "v3").await;
		for table in ["v1", "v2", "v3"] {
			assert_eq!(columns_of(&db, table).await.unwrap(), [] as [&str; 0], "`{table}`");
		}
	}

	#[tokio::test]
	async fn a_view_over_a_ring_of_views_does_not_hide_the_columns_of_a_separate_chain() {
		let db = reading_only(
			"DEFINE TABLE src SCHEMAFULL; DEFINE FIELD n ON src TYPE int;
			 DEFINE TABLE a1 AS SELECT n FROM src;
			 DEFINE TABLE a2 AS SELECT n FROM a1;
			 DEFINE TABLE b1 AS SELECT n FROM src;
			 DEFINE TABLE b2 AS SELECT n FROM b1;",
			"b1",
			"b2",
		)
		.await;
		assert_eq!(columns_of(&db, "a2").await.unwrap(), ["n"]);
		assert_eq!(columns_of(&db, "b2").await.unwrap(), [] as [&str; 0]);
	}

	#[tokio::test]
	async fn only_an_ordinary_table_that_a_row_says_so_is_a_materialized_view() {
		use surrealdb_sqlplan::{RelationKind, ViewReads};

		use crate::kvs::TransactionType::Read;

		let row = |table: &str| {
			format!(
				"UPSERT __sql_metadata:['table', '{table}', '{table}'] CONTENT {{ kind: \
				 'materialized-view', table: '{table}', name: '{table}', version: 1, payload: {{ \
				 sources: ['src'], reads: ['n'], readsComplete: true, columns: ['n'] }} }} \
				 RETURN NONE;"
			)
		};
		let db = crate::exec::operators::test_util::TestDb::new(&format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE src SCHEMAFULL; DEFINE FIELD n ON src TYPE int;
			 DEFINE TABLE plain AS SELECT n FROM src;
			 DEFINE TABLE marked_view AS SELECT n FROM src;
			 DEFINE TABLE other COMMENT 'another comment';
			 DEFINE TABLE held COMMENT 'kept as written';
			 DEFINE TABLE crooked;
			 {} {} {}
			 UPSERT __sql_metadata:['table', 'crooked', 'crooked'] CONTENT {{ kind: \
			 'materialized-view', table: 'crooked', name: 'crooked', version: 1, payload: {{ \
			 sources: ['src'] }} }} RETURN NONE;",
			row("marked_view"),
			row("held"),
			row("removed"),
		))
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let tables = database_tables(&txn, "test", "test").await.unwrap();
		let table = |name: &str| tables.iter().find(|table| table.name == name).unwrap();
		let kind = |name: &str| table(name).kind();
		assert_eq!(kind("src"), RelationKind::Table);
		assert_eq!(kind("plain"), RelationKind::View);
		assert_eq!(kind("marked_view"), RelationKind::View, "a view is no table that a row marks");
		assert_eq!(kind("other"), RelationKind::Table);
		assert_eq!(kind("crooked"), RelationKind::Table, "a row that does not describe a view");
		assert_eq!(kind("held"), RelationKind::MaterializedView);
		assert_eq!(table("held").view_over, ["src"]);
		assert_eq!(table("held").view_reads, Some(ViewReads::of(&["n"])));
		assert_eq!(
			table("held").comment.as_deref(),
			Some("kept as written"),
			"the comment of a materialized view is the one it was given"
		);
		assert_eq!(table("other").comment.as_deref(), Some("another comment"));
	}

	const CHECK_BODY: &str = "WHEN $event != 'DELETE' THEN { IF (n < 9) = false { THROW 'no' } }";

	fn check_row(table: &str, name: &str, definition: &str) -> String {
		format!(
			"UPSERT __sql_metadata:['event', '{table}', '{name}'] CONTENT {{ kind: 'check', \
			 table: '{table}', name: '{name}', version: 1, \
			 payload: {{ definition: '{definition}' }} }} RETURN NONE;"
		)
	}

	async fn checks_of(setup: &str, table: &str) -> Vec<(String, String, Vec<String>)> {
		use crate::kvs::TransactionType::Read;

		let db = crate::exec::operators::test_util::TestDb::new(setup).await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let tables = database_tables(&txn, "test", "test").await.unwrap();
		tables
			.iter()
			.find(|candidate| candidate.name == table)
			.map(|found| {
				found
					.checks
					.iter()
					.map(|check| {
						(check.name.clone(), check.definition.clone(), check.columns.clone())
					})
					.collect()
			})
			.unwrap()
	}

	#[tokio::test]
	async fn an_event_is_a_check_only_when_a_row_of_the_metadata_table_says_so() {
		let setup = format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE t SCHEMAFULL; DEFINE FIELD n ON t TYPE int;
			 DEFINE EVENT held ON t {CHECK_BODY};
			 DEFINE EVENT plain ON t {CHECK_BODY};
			 {}",
			check_row("t", "held", "CHECK (n < 9)"),
		);
		assert_eq!(
			checks_of(&setup, "t").await,
			[("held".to_owned(), "CHECK (n < 9)".to_owned(), vec!["n".to_owned()])]
		);
	}

	#[tokio::test]
	async fn a_row_describes_nothing_when_its_event_or_its_shape_is_not_there() {
		let setup = format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE t SCHEMAFULL; DEFINE FIELD n ON t TYPE int;
			 DEFINE EVENT other ON t {CHECK_BODY};
			 DEFINE EVENT crooked ON t {CHECK_BODY};
			 {} {}
			 UPSERT __sql_metadata:['event', 't', 'crooked'] CONTENT {{ kind: 'check', \
			 table: 't', name: 'crooked', version: 999, payload: {{ definition: 'CHECK (n < 9)' }} }} \
			 RETURN NONE;",
			check_row("t", "removed", "CHECK (n < 9)"),
			check_row("u", "other", "CHECK (n < 9)"),
		);
		assert!(checks_of(&setup, "t").await.is_empty());
	}

	#[tokio::test]
	async fn a_database_without_the_metadata_table_lists_no_check() {
		let setup = format!(
			"DEFINE TABLE t SCHEMAFULL; DEFINE FIELD n ON t TYPE int;
			 DEFINE EVENT held ON t {CHECK_BODY};"
		);
		assert!(checks_of(&setup, "t").await.is_empty());
	}

	#[tokio::test]
	async fn the_metadata_table_is_not_a_table_of_the_listing() {
		use crate::kvs::TransactionType::Read;

		let db = crate::exec::operators::test_util::TestDb::new(&format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE t SCHEMAFULL; DEFINE FIELD n ON t TYPE int;
			 {}",
			check_row("t", "held", "CHECK (n < 9)"),
		))
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let names: Vec<String> = database_tables(&txn, "test", "test")
			.await
			.unwrap()
			.into_iter()
			.map(|table| table.name)
			.collect();
		assert_eq!(names, ["t"]);
	}

	#[tokio::test]
	async fn a_unique_index_is_an_exclusion_only_when_a_row_of_the_metadata_table_says_so() {
		use crate::kvs::TransactionType::Read;

		let row = |table: &str, name: &str, method: &str| {
			format!(
				"UPSERT __sql_metadata:['index', '{table}', '{name}'] CONTENT {{ kind: \
				 'exclusion', table: '{table}', name: '{name}', version: 1, \
				 payload: {{ method: '{method}' }} }} RETURN NONE;"
			)
		};
		let db = crate::exec::operators::test_util::TestDb::new(&format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE t SCHEMAFULL; DEFINE FIELD a ON t TYPE int; DEFINE FIELD b ON t TYPE int;
			 DEFINE INDEX held ON t FIELDS a UNIQUE;
			 DEFINE INDEX plain ON t FIELDS b UNIQUE;
			 DEFINE INDEX orderly ON t FIELDS a, b;
			 DEFINE INDEX crooked ON t FIELDS b, a UNIQUE;
			 {} {} {} {}",
			row("t", "held", "gist"),
			row("t", "orderly", "btree"),
			row("t", "gone", "btree"),
			row("t", "crooked", "spgist"),
		))
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let tables = database_tables(&txn, "test", "test").await.unwrap();
		let table = tables.iter().find(|table| table.name == "t").unwrap();
		let listed: Vec<(String, String, Vec<String>)> = table
			.exclusions
			.iter()
			.map(|exclusion| {
				(exclusion.name.clone(), exclusion.method.clone(), exclusion.columns.clone())
			})
			.collect();
		assert_eq!(listed, [("held".to_owned(), "gist".to_owned(), vec!["a".to_owned()])]);
	}

	#[tokio::test]
	async fn an_event_enforces_a_foreign_key_only_when_a_row_of_the_metadata_table_says_so() {
		use crate::kvs::TransactionType::Read;

		let row = |table: &str, name: &str, columns: &str, target_columns: &str| {
			format!(
				"UPSERT __sql_metadata:['event', '{table}', '{name}'] CONTENT {{ kind: \
				 'foreign-key', table: '{table}', name: '{name}', version: 1, payload: {{ columns: \
				 [{columns}], target: 'parent', targetColumns: [{target_columns}], onDelete: 'c', \
				 onUpdate: 'r' }} }} RETURN NONE;"
			)
		};
		let db = crate::exec::operators::test_util::TestDb::new(&format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE parent SCHEMAFULL; DEFINE FIELD a ON parent TYPE int;
			 DEFINE TABLE child SCHEMAFULL; DEFINE FIELD x ON child TYPE int;
			 DEFINE EVENT held ON child WHEN $event != 'DELETE' THEN {{}};
			 DEFINE EVENT plain ON child WHEN $event != 'DELETE' THEN {{}};
			 DEFINE EVENT crooked ON child WHEN $event != 'DELETE' THEN {{}};
			 {} {} {}
			 UPSERT __sql_metadata:['event', 'child', 'crooked'] CONTENT {{ kind: 'foreign-key', \
			 table: 'child', name: 'crooked', version: 1, payload: {{ columns: ['x'], target: \
			 'parent', targetColumns: ['a'], onDelete: 'z', onUpdate: 'r' }} }} RETURN NONE;",
			row("child", "held", "'x'", "'a'"),
			row("child", "removed", "'x'", "'a'"),
			row("parent", "held", "'a'", "'a'"),
		))
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let tables = database_tables(&txn, "test", "test").await.unwrap();
		let keys = |name: &str| {
			tables
				.iter()
				.find(|table| table.name == name)
				.unwrap()
				.foreign_keys
				.iter()
				.map(|key| (key.constraint_name(name), key.columns.clone(), key.on_delete))
				.collect::<Vec<_>>()
		};
		assert_eq!(
			keys("child"),
			[("held".to_owned(), vec!["x".to_owned()], ReferentialAction::Cascade)]
		);
		// A row of an event of another table describes that table's event alone.
		assert_eq!(keys("parent").len(), 0);
	}

	#[tokio::test]
	async fn an_index_is_hidden_only_when_a_row_of_the_metadata_table_says_so() {
		use crate::kvs::TransactionType::Read;

		let db = crate::exec::operators::test_util::TestDb::new(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE TABLE t SCHEMAFULL; DEFINE FIELD a ON t TYPE int; DEFINE FIELD b ON t TYPE int;
			 DEFINE INDEX `fk_idx:held` ON t FIELDS a;
			 DEFINE INDEX `fk_idx:user` ON t FIELDS b;
			 DEFINE INDEX plain ON t FIELDS a, b;
			 UPSERT __sql_metadata:['index', 't', 'fk_idx:held'] CONTENT { kind: 'hidden-index', \
			 table: 't', name: 'fk_idx:held', version: 1, payload: {} } RETURN NONE;
			 UPSERT __sql_metadata:['index', 't', 'plain'] CONTENT { kind: 'hidden-index', \
			 table: 't', name: 'plain', version: 1, payload: {} } RETURN NONE;",
		)
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let tables = database_tables(&txn, "test", "test").await.unwrap();
		let table = tables.iter().find(|table| table.name == "t").unwrap();
		let listed: Vec<&str> = table.indexes.iter().map(|index| index.name.as_str()).collect();
		// A row is read for an index named as a hidden one is, and for no other.
		assert_eq!(listed, ["fk_idx:user", "plain"]);
		let unlisted: Vec<&str> =
			table.unlisted_indexes.iter().map(|index| index.name.as_str()).collect();
		assert_eq!(unlisted, ["fk_idx:held"]);
	}

	#[tokio::test]
	async fn full_text_indexes_are_members_of_a_fulltext_index_only_by_the_rows_that_say_so() {
		use crate::kvs::TransactionType::Read;

		let member = |name: &str, index: &str, position: i64| {
			format!(
				"UPSERT __sql_metadata:['index', 't', '{name}'] CONTENT {{ kind: \
				 'fulltext-member', table: 't', name: '{name}', version: 1, payload: {{ index: \
				 '{index}', position: {position} }} }} RETURN NONE;"
			)
		};
		let full_text = |name: &str, column: &str| {
			format!("DEFINE INDEX {name} ON t FIELDS {column} FULLTEXT ANALYZER az BM25;")
		};
		let db = crate::exec::operators::test_util::TestDb::new(&format!(
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
			 DEFINE ANALYZER az TOKENIZERS blank FILTERS lowercase;
			 DEFINE TABLE t SCHEMAFULL;
			 DEFINE FIELD a ON t TYPE string; DEFINE FIELD b ON t TYPE string;
			 {} {} {} {} {}
			 {} {} {} {}",
			full_text("ft__2", "b"),
			full_text("ft", "a"),
			full_text("plain", "a"),
			full_text("gap", "b"),
			full_text("gone_row", "b"),
			member("ft", "ft", 0),
			member("ft__2", "ft", 1),
			member("gap", "broken", 1),
			member("removed", "ft", 2),
		))
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		let found = describe_fulltext(&txn, "test", "test", &["t".to_owned()]).await.unwrap();
		assert_eq!(
			found,
			[(
				"t".to_owned(),
				FulltextIndexInfo {
					name: "ft".to_owned(),
					columns: vec!["a".to_owned(), "b".to_owned()],
					members: vec!["ft".to_owned(), "ft__2".to_owned()],
				}
			)],
			"an index with no row, a gap in the positions and a row without its index list nothing"
		);
	}

	#[tokio::test]
	async fn a_database_without_the_metadata_table_has_no_fulltext_index() {
		use crate::kvs::TransactionType::Read;

		let db = crate::exec::operators::test_util::TestDb::new(
			"DEFINE ANALYZER az TOKENIZERS blank FILTERS lowercase;
			 DEFINE TABLE t SCHEMAFULL; DEFINE FIELD a ON t TYPE string;
			 DEFINE INDEX ft ON t FIELDS a FULLTEXT ANALYZER az BM25;",
		)
		.await;
		let txn = db.datastore().transaction(Read).await.unwrap();
		assert!(
			describe_fulltext(&txn, "test", "test", &["t".to_owned()]).await.unwrap().is_empty()
		);
	}

	#[cfg(feature = "postgres")]
	#[test]
	fn prescan_pgsql_extracts_user_tables_and_skips_system_views_and_ddl() {
		let stmts = surrealdb_pgsql::parse_statements(
			"WITH recent AS (SELECT * FROM website_event) \
			 SELECT r.url_path, s.browser FROM recent r JOIN session s ON s.id = r.session_id",
		)
		.unwrap();
		assert_eq!(
			prescan_pgsql_tables(&stmts, Some("test")),
			Some(vec!["session".to_owned(), "website_event".to_owned()])
		);

		let sys = surrealdb_pgsql::parse_statements("SELECT relname FROM pg_class").unwrap();
		assert_eq!(prescan_pgsql_tables(&sys, Some("test")), None);

		let ddl = surrealdb_pgsql::parse_statements("CREATE TABLE t (id INT)").unwrap();
		assert_eq!(prescan_pgsql_tables(&ddl, Some("test")), None);
	}

	#[cfg(feature = "mysql")]
	#[test]
	fn prescan_mysql_extracts_user_tables_and_skips_replace_and_system_views() {
		let stmts = surrealdb_mysql::parse_statements(
			"SELECT u.id FROM users u JOIN orders o ON o.user_id = u.id",
		)
		.unwrap();
		assert_eq!(
			prescan_mysql_tables(&stmts, Some("test")),
			Some(vec!["orders".to_owned(), "users".to_owned()])
		);

		let rep = surrealdb_mysql::parse_statements("REPLACE INTO users (id) VALUES (1)").unwrap();
		assert_eq!(prescan_mysql_tables(&rep, Some("test")), None);
	}

	#[test]
	fn tracking_catalog_records_only_unpreloaded_accesses() {
		let catalog = MemoryCatalog::new();
		let preloaded = vec!["users".to_owned()];
		let tracker = TrackingCatalog::new(&catalog, &preloaded);
		let _ = tracker.get_table(None, "users");
		assert!(!tracker.missed_listing());
		assert!(!tracker.missed_user_types());
		assert!(!tracker.missed_fulltext());
		assert!(!tracker.missed_metadata());
		assert!(tracker.into_missed_tables().is_empty());

		let tracker = TrackingCatalog::new(&catalog, &preloaded);
		let _ = tracker.get_table(None, "other");
		let _ = tracker.enum_type("status");
		let _ = tracker.constraint_tables();
		assert!(tracker.missed_listing());
		assert!(tracker.missed_user_types());
		assert_eq!(tracker.into_missed_tables(), vec!["other".to_owned()]);
	}
}
