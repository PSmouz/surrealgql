//! The columns that earlier statements of one request declare.
//!
//! The statements of a request are lowered together, before any of them runs, so a table that an
//! earlier statement of the request creates is in no catalog yet. A migration is sent that way
//! (`CREATE TABLE` followed by `ALTER TABLE ... ADD FOREIGN KEY` over one of its columns), and the
//! alteration needs the declaration of the column it changes. [`StagedCatalog`] answers for the
//! columns the statements lowered so far declare, and for every other column asks the catalog it
//! wraps.
//!
//! The tables the staged statements create or remove are applied to the tables the catalog lists
//! ([`BinderCatalog::all_tables`], [`BinderCatalog::constraint_tables`]), so a statement that
//! follows `CREATE TABLE` or `DROP TABLE` in one request lists the tables as they then stand. A
//! created table lists the columns the staged statements declare, with no type name.
//!
//! A definition that does nothing when its object exists (`IF NOT EXISTS`) is tentative: the
//! catalog it wraps answers first, and what the statement declares answers only for a column that
//! catalog does not describe.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use surrealdb_expr::expr::statements::AlterStatement;
use surrealdb_expr::expr::statements::alter::{AlterDefault, AlterFieldStatement, AlterKind};
use surrealdb_expr::expr::statements::define::{DefineDefault, DefineKind, DefineStatement};
use surrealdb_expr::expr::statements::remove::{RemoveStatement, SqlTypeObject};
use surrealdb_expr::expr::{Expr, Function, Literal};

use super::checks::{CheckInfo, fields_read};
use super::foreign_keys::key_of_event;
use super::metadata::{Row, Write};
use super::{
	BinderCatalog, ColumnAssert, ColumnInfo, ColumnShape, ForeignKeyInfo, IndexInfo,
	ReferentialAction, Relation, TableSchema, kind_admits_none, kind_admits_null, kind_type_name,
	link_target,
};
use crate::column_default::ColumnDefault;
use crate::on_update::{precision_of, sets_own_value};

/// A catalog that answers for the columns of the statements staged on it, and otherwise for the
/// catalog it wraps.
pub struct StagedCatalog<'a> {
	inner: &'a dyn BinderCatalog,
	/// The shapes of the staged columns, by (table, column).
	shapes: HashMap<(String, String), ColumnShape>,
	/// The SQL type each staged column is declared with, by (table, column), for the staged
	/// columns that declare one.
	declared: HashMap<(String, String), crate::declared_type::DeclaredSqlType>,
	/// The staged columns whose definition applies only if the column does not exist.
	tentative: HashSet<(String, String)>,
	/// Tables a staged statement creates or removes: the wrapped catalog describes none of their
	/// columns.
	own: HashSet<String>,
	/// The tables a staged statement creates, which the table listings include.
	created: HashSet<String>,
	/// The tables each staged view reads, by view.
	view_over: HashMap<String, Vec<String>>,
	/// The staged views that are materialized views.
	materialized: HashSet<String>,
	/// The exclusion constraints the staged statements define, by table.
	exclusions: HashMap<String, Vec<super::exclusions::ExclusionInfo>>,
	/// The foreign keys the staged statements define, by table.
	keys: HashMap<String, Vec<ForeignKeyInfo>>,
	/// The foreign keys that events enforce, by (table, constraint name), that a staged statement
	/// defines or removes, which replace what the wrapped catalog lists under that name.
	replaced_keys: HashSet<(String, String)>,
	/// The ordered and unique indexes the staged statements define, by table.
	indexes: HashMap<String, Vec<IndexInfo>>,
	/// The `CHECK` constraints the staged statements define, by table.
	checks: HashMap<String, Vec<CheckInfo>>,
	/// Whether a staged statement defines the table of the metadata rows.
	metadata_table: bool,
	/// The columns the body of each event that a staged statement defines reads, by (table, name),
	/// which the row of a check completes into the constraint.
	event_reads: HashMap<(String, String), Vec<String>>,
	/// The constraints, by (table, name), that a staged statement defines or removes, which
	/// replace what the wrapped catalog lists under that name.
	replaced_checks: HashSet<(String, String)>,
	/// The sequence that numbers a staged column, by (table, column).
	sequences: HashMap<(String, String), String>,
	/// The columns whose foreign key and sequence a staged statement defines or removes, which
	/// replace what the wrapped catalog lists for them.
	touched: HashSet<(String, String)>,
	/// The columns of tables the wrapped catalog describes that a staged statement alters without
	/// changing their kind or declared SQL type, whose type the wrapped catalog still answers.
	retained_types: HashSet<(String, String)>,
	/// The indexes, by (table, name), that a staged statement defines or removes.
	replaced_indexes: HashSet<(String, String)>,
	/// The `SPATIAL` indexes staged statements define, by table.
	spatial_indexes: HashMap<String, Vec<super::SpatialIndexInfo>>,
	/// The engine indexes that hold the columns of the `FULLTEXT` indexes the staged statements
	/// define, by table.
	fulltext: HashMap<String, Vec<StagedFulltextMember>>,
	/// The column of each full-text index of the engine, by (table, name), that a staged statement
	/// defines: the row that makes it a member of a `FULLTEXT` index follows its definition.
	fulltext_columns: HashMap<(String, String), String>,
	/// The engine indexes of `FULLTEXT` indexes, by (table, name), that a staged statement removes
	/// from those the wrapped catalog lists.
	fulltext_removed: HashSet<(String, String)>,
	/// The tables a staged statement removes, whose `FULLTEXT` indexes the wrapped catalog lists
	/// no more.
	fulltext_dropped: HashSet<String>,
	/// The columns that hold NULL in a row written without them, for each `SCHEMAFULL` table a
	/// staged statement creates, and the columns a staged statement adds to a table the wrapped
	/// catalog describes; see [`BinderCatalog::null_columns`]. A column that a later statement
	/// alters or removes is dropped from it.
	nulls: HashMap<String, BTreeSet<String>>,
	/// The columns that take a default in a row written without them, with the expression that
	/// gives it, for each `SCHEMAFULL` table a staged statement creates; see
	/// [`BinderCatalog::default_columns`]. Kept as `nulls` is.
	defaults: HashMap<String, BTreeMap<String, Expr>>,
	/// The columns of each table a staged statement creates, in the order the staged statements
	/// defined them: the order the `CREATE TABLE` lists them in, then each column added after it.
	/// A column that is removed leaves the list, and one that is defined again keeps its place.
	order: HashMap<String, Vec<String>>,
	/// The columns of tables the wrapped catalog describes that a staged statement defines,
	/// alters or removes, whose entry in the wrapped catalog's NULL-holding columns is no longer
	/// known to hold.
	changed: HashSet<(String, String)>,
	/// The enum types as the staged statements leave them, once one of them defines, alters or
	/// removes an enum; until then the wrapped catalog answers.
	enums: Option<Vec<crate::catalog::EnumType>>,
	/// The domains and composite types as the staged statements leave them, once one of them
	/// defines or removes one; until then the wrapped catalog answers.
	user_types: Option<StagedUserTypes>,
	/// User-defined PostgreSQL schemas as staged statements leave them.
	schemas: Option<BTreeSet<String>>,
	/// User-defined PostgreSQL roles as staged statements leave them.
	roles: Option<Vec<super::RoleInfo>>,
	/// Standalone user-defined PostgreSQL sequences as staged statements leave them.
	user_sequences: Option<Vec<super::SequenceInfo>>,
	/// Staged SQL view metadata by table name.
	sql_views: HashMap<String, super::SqlViewInfo>,
	/// Staged materialized-view SQL text by table name.
	materialized_sql: HashMap<String, String>,
	/// Staged PostgreSQL index metadata by `(table, index)`.
	index_meta: HashMap<(String, String), super::IndexMetaInfo>,
	/// Staged custom primary-key constraint names by table.
	primary_key_names: HashMap<String, String>,
	/// Staged identity / generated column metadata, by `(table, column)`.
	generated: HashMap<(String, String), super::GeneratedColumn>,
	/// Columns whose generated metadata was explicitly removed in staged statements.
	removed_generated: HashSet<(String, String)>,
	/// Staged column collations, by `(table, column)`.
	collations: HashMap<(String, String), String>,
	/// Columns whose collation metadata was explicitly removed in staged statements.
	removed_collations: HashSet<(String, String)>,
	/// Staged SQL primary-key column names backed directly by SurrealDB record `id`, by table.
	/// `Some(Some(col))` sets a non-`id` record-id column; `Some(None)` clears it back to `"id"`.
	record_id_columns: HashMap<String, Option<String>>,
	/// Staged declared SQL column ordinal orders, by table (from `Row::ColumnOrder`).
	column_orders: HashMap<String, Vec<String>>,
	/// Staged per-table SQL ACL and RLS security state, by table.
	table_security: HashMap<String, super::TableSecurityInfo>,
}

/// An engine index that holds a column of a `FULLTEXT` index a staged statement defines.
struct StagedFulltextMember {
	/// The name of the engine index.
	engine: String,
	/// The name of the `FULLTEXT` index it is a member of.
	index: String,
	/// The position of its column in that index.
	position: usize,
	column: String,
}

/// The domains and composite types of a [`StagedCatalog`].
struct StagedUserTypes {
	domains: Vec<crate::catalog::DomainType>,
	composites: Vec<crate::catalog::CompositeType>,
}

/// Whether `default` reads no field of the row it is a default of, and nothing that might.
fn reads_no_field(default: &Expr) -> bool {
	let reads = surrealdb_expr::expr::computed_deps::extract_computed_deps(default);
	reads.is_complete && reads.fields.is_empty()
}

impl<'a> StagedCatalog<'a> {
	pub fn new(inner: &'a dyn BinderCatalog) -> Self {
		Self {
			inner,
			shapes: HashMap::new(),
			declared: HashMap::new(),
			tentative: HashSet::new(),
			own: HashSet::new(),
			created: HashSet::new(),
			view_over: HashMap::new(),
			materialized: HashSet::new(),
			exclusions: HashMap::new(),
			keys: HashMap::new(),
			replaced_keys: HashSet::new(),
			indexes: HashMap::new(),
			checks: HashMap::new(),
			metadata_table: false,
			event_reads: HashMap::new(),
			replaced_checks: HashSet::new(),
			sequences: HashMap::new(),
			touched: HashSet::new(),
			retained_types: HashSet::new(),
			replaced_indexes: HashSet::new(),
			spatial_indexes: HashMap::new(),
			fulltext: HashMap::new(),
			fulltext_columns: HashMap::new(),
			fulltext_removed: HashSet::new(),
			fulltext_dropped: HashSet::new(),
			nulls: HashMap::new(),
			defaults: HashMap::new(),
			order: HashMap::new(),
			changed: HashSet::new(),
			enums: None,
			user_types: None,
			schemas: None,
			roles: None,
			user_sequences: None,
			sql_views: HashMap::new(),
			materialized_sql: HashMap::new(),
			index_meta: HashMap::new(),
			primary_key_names: HashMap::new(),
			generated: HashMap::new(),
			removed_generated: HashSet::new(),
			collations: HashMap::new(),
			removed_collations: HashSet::new(),
			record_id_columns: HashMap::new(),
			column_orders: HashMap::new(),
			table_security: HashMap::new(),
		}
	}

	/// The domains and composite types as they stand, copied from the wrapped catalog on first
	/// use.
	fn staged_user_types(&mut self) -> &mut StagedUserTypes {
		let inner = self.inner;
		self.user_types.get_or_insert_with(|| StagedUserTypes {
			domains: inner.domain_types(),
			composites: inner.composite_types(),
		})
	}

	/// Stage the definition of a type. A name already defined keeps its definition and id unless
	/// the statement overwrites it.
	fn stage_type(&mut self, stmt: &surrealdb_expr::expr::statements::define::DefineTypeStatement) {
		let name = stmt.name.as_str().to_owned();
		self.staged_enums();
		let enums = self.enums.take().unwrap_or_default();
		let types = self.staged_user_types();
		let existing = enums
			.iter()
			.map(|e| (e.name.as_str(), e.id))
			.chain(types.domains.iter().map(|d| (d.name.as_str(), d.id)))
			.chain(types.composites.iter().map(|c| (c.name.as_str(), c.id)))
			.find(|(n, _)| *n == name)
			.map(|(_, id)| id);
		let mut enums = enums;
		if existing.is_none() || stmt.kind == DefineKind::Overwrite {
			let id = existing.unwrap_or_else(|| {
				enums
					.iter()
					.map(|e| e.id + 1)
					.chain(types.domains.iter().map(|d| d.id + 1))
					.chain(types.composites.iter().map(|c| c.id + 1))
					.max()
					.unwrap_or(0)
			});
			enums.retain(|e| e.name != name);
			types.domains.retain(|d| d.name != name);
			types.composites.retain(|c| c.name != name);
			match crate::catalog::UserType::of_definition(
				&name,
				id,
				&stmt.body,
				&stmt.asserts,
				stmt.default.as_ref(),
				stmt.sql_type.as_deref(),
			) {
				crate::catalog::UserType::Enum(declared) => enums.push(declared),
				crate::catalog::UserType::Domain(domain) => types.domains.push(domain),
				crate::catalog::UserType::Composite(composite) => types.composites.push(composite),
			}
		}
		self.enums = Some(enums);
	}

	/// Record what the lowered statements `exprs` declare, for the statements lowered after them.
	pub fn stage(&mut self, exprs: &[Expr]) {
		for expr in exprs {
			if let Expr::Define(define) = expr {
				if let DefineStatement::Table(table) = define.as_ref()
					&& let Expr::Table(name) = &table.name
					&& name.as_str() == super::metadata::TABLE
				{
					self.metadata_table = true;
					continue;
				}
				self.stage_define(define);
			} else if let Expr::Alter(alter) = expr
				&& let AlterStatement::Type(stmt) = alter.as_ref()
			{
				self.stage_alter_enum(stmt);
			} else if let Expr::Alter(alter) = expr
				&& let AlterStatement::Field(field) = alter.as_ref()
			{
				self.stage_alter(field);
			} else if let Expr::Remove(remove) = expr {
				self.stage_remove(remove);
			} else if let Expr::Block(block) = expr {
				self.stage(&block.0);
			} else if let Some(Write::Put(key, row)) = super::metadata::write_of(expr) {
				self.stage_row(&key, row);
			} else if let Some(Write::Remove(key)) = super::metadata::write_of(expr) {
				if key.object == super::metadata::Object::Schema {
					let schemas = self
						.schemas
						.get_or_insert_with(|| self.inner.schemas().into_iter().collect());
					schemas.remove(&key.name);
				} else if key.object == super::metadata::Object::Role {
					let roles = self.roles.get_or_insert_with(|| self.inner.roles());
					roles.retain(|r| r.name != key.name);
				} else if key.object == super::metadata::Object::Field {
					let fkey = (key.table.clone(), key.name.clone());
					self.generated.remove(&fkey);
					self.removed_generated.insert(fkey);
				} else if key.object == super::metadata::Object::Collation {
					let fkey = (key.table.clone(), key.name.clone());
					self.collations.remove(&fkey);
					self.removed_collations.insert(fkey);
				} else if key.object == super::metadata::Object::Table {
					self.record_id_columns.insert(key.table.clone(), None);
				} else if key.object == super::metadata::Object::ColumnOrder {
					self.column_orders.remove(&key.table);
				} else if key.object == super::metadata::Object::Grant {
					let sec = self.table_security.entry(key.table.clone()).or_insert_with(|| {
						self.inner.table_security(None, &key.table).unwrap_or_default()
					});
					sec.grants.retain(|g| !g.grantee.eq_ignore_ascii_case(&key.name));
				} else if key.object == super::metadata::Object::Policy {
					let sec = self.table_security.entry(key.table.clone()).or_insert_with(|| {
						self.inner.table_security(None, &key.table).unwrap_or_default()
					});
					sec.policies.retain(|p| p.name != key.name);
				} else if key.object == super::metadata::Object::Rls {
					self.table_security.remove(&key.table);
				}
			}
		}
	}

	/// The enum types as they stand, copied from the wrapped catalog on first use.
	fn staged_enums(&mut self) -> &mut Vec<crate::catalog::EnumType> {
		self.enums.get_or_insert_with(|| self.inner.enum_types())
	}

	fn stage_alter_enum(
		&mut self,
		stmt: &surrealdb_expr::expr::statements::alter::AlterTypeStatement,
	) {
		use surrealdb_expr::expr::statements::alter::{AlterTypeAction, EnumPosition};
		let name = stmt.name.as_str().to_owned();
		let Some(en) = self.staged_enums().iter_mut().find(|e| e.name == name) else {
			return;
		};
		for action in &stmt.actions {
			match action {
				AlterTypeAction::AddValue {
					value,
					position,
					..
				} => en.add_label(
					value,
					match position {
						Some(EnumPosition::Before(anchor)) => Some((anchor.as_str(), false)),
						Some(EnumPosition::After(anchor)) => Some((anchor.as_str(), true)),
						None => None,
					},
				),
				AlterTypeAction::RenameValue {
					from,
					to,
				} => en.rename_label(from, to),
			}
		}
	}

	fn stage_define(&mut self, define: &DefineStatement) {
		if let DefineStatement::Type(stmt) = define {
			self.stage_type(stmt);
		} else if let DefineStatement::Table(table) = define {
			if let Expr::Table(name) = &table.name
				&& (table.kind != DefineKind::IfNotExists || self.is_absent(name.as_str()))
			{
				self.forget(name.as_str());
				self.created.insert(name.as_str().to_owned());
				if let Some(view) = &table.view {
					let sources = view.what.iter().map(|source| source.as_str().to_owned());
					self.view_over.insert(name.as_str().to_owned(), sources.collect());
				}
				// A materialized view is a table until a row says it is one, which follows its
				// definition ([`Self::stage_row`]).
				if table.full && table.view.is_none() {
					self.nulls.insert(name.as_str().to_owned(), BTreeSet::new());
					self.defaults.insert(name.as_str().to_owned(), BTreeMap::new());
				}
			}
		} else if let DefineStatement::Field(field) = define
			&& let (Some(table), Some(column), Some(kind)) =
				(table_name(&field.what), column_name(&field.name), &field.field_kind)
		{
			let shape = ColumnShape::new(
				Some(kind.clone()),
				field.assert.as_ref(),
				!matches!(field.default, DefineDefault::None),
			);
			let shape = match &field.default {
				DefineDefault::Set(default) | DefineDefault::Always(default) => {
					shape.with_default(default.clone())
				}
				DefineDefault::None => shape,
			};
			let shape = match field.value.as_ref().and_then(|value| precision_of(column, value)) {
				Some(precision) => shape.with_on_update(precision),
				None => shape,
			}
			.with_reference(field.reference.is_some());
			let own_value = sets_own_value(column, field.value.as_ref());
			let key = (table.to_owned(), column.to_owned());
			let defined_before = self.shapes.contains_key(&key);
			// A column a staged statement removed is absent, so a definition that applies only
			// when the column does not exist applies.
			let dropped = self.is_dropped(table, column);
			if field.kind == DefineKind::IfNotExists && !dropped {
				self.tentative.insert(key.clone());
			} else {
				self.tentative.remove(&key);
			}
			match field.sql_type.as_ref().and_then(declared_of) {
				Some(declared) => self.declared.insert(key.clone(), declared),
				None => self.declared.remove(&key),
			};
			self.retained_types.remove(&key);
			self.shapes.insert(key, shape);
			// A definition that does nothing when the column exists may leave what the wrapped
			// catalog says of the column as it is.
			if field.kind != DefineKind::IfNotExists {
				self.changed.insert((table.to_owned(), column.to_owned()));
			}
			// A definition that does nothing when the column exists leaves a column that an earlier
			// statement of the request defined as it is. On a table the wrapped catalog describes,
			// only a definition that runs adds a column.
			let own = self.own.contains(table);
			let applies =
				field.kind != DefineKind::IfNotExists || dropped || (own && !defined_before);
			if applies && own {
				let order = self.order.entry(table.to_owned()).or_default();
				if !order.iter().any(|existing| existing == column) {
					order.push(column.to_owned());
				}
			}
			if applies && (!own || self.nulls.contains_key(table)) {
				let holds_null = column != "id"
					&& kind_admits_null(kind)
					&& matches!(field.default, DefineDefault::None)
					&& !own_value && field.computed.is_none();
				if holds_null {
					self.nulls.entry(table.to_owned()).or_default().insert(column.to_owned());
				} else if let Some(columns) = self.nulls.get_mut(table) {
					columns.remove(column);
				}
			}
			if applies && (!own || self.defaults.contains_key(table)) {
				let default = if let DefineDefault::Set(default) | DefineDefault::Always(default) =
					&field.default && column != "id"
					&& !own_value && field.computed.is_none()
					&& reads_no_field(default)
				{
					Some(default)
				} else {
					None
				};
				if let Some(default) = default {
					self.defaults
						.entry(table.to_owned())
						.or_default()
						.insert(column.to_owned(), default.clone());
				} else if let Some(columns) = self.defaults.get_mut(table) {
					columns.remove(column);
				}
			}
			// A definition that does nothing when the column exists leaves the foreign key and
			// the sequence of the column as they are.
			if field.kind != DefineKind::IfNotExists {
				self.stage_column_metadata(table, column, field);
			}
		} else if let DefineStatement::Index(index) = define {
			self.stage_index(index);
		} else if let DefineStatement::Event(event) = define {
			self.stage_event(event);
		}
	}

	/// Note the foreign key that the event `name` of `table` enforces.
	fn stage_enforced_key(&mut self, table: &str, name: &str, key: ForeignKeyInfo) {
		self.replaced_keys.insert((table.to_owned(), name.to_owned()));
		let keys = self.keys.entry(table.to_owned()).or_default();
		keys.retain(|held| !(held.is_emulated() && held.constraint_name(table) == name));
		keys.push(key);
	}

	/// Note the event that a staged statement defines: the columns its body reads, which a row
	/// that makes it a `CHECK` constraint completes ([`Self::stage_row`]).
	fn stage_event(&mut self, event: &surrealdb_expr::expr::statements::DefineEventStatement) {
		let (Some(table), Some(name)) = (table_name(&event.target_table), column_name(&event.name))
		else {
			return;
		};
		// The event is a constraint only once a row says so, which follows its definition. An event
		// of the name that is defined again is not the constraint the earlier one was.
		self.event_reads.insert((table.to_owned(), name.to_owned()), fields_read(&event.then));
		self.replaced_checks.insert((table.to_owned(), name.to_owned()));
		if let Some(checks) = self.checks.get_mut(table) {
			checks.retain(|existing| existing.name != name);
		}
		self.replaced_keys.insert((table.to_owned(), name.to_owned()));
		if let Some(keys) = self.keys.get_mut(table) {
			keys.retain(|key| !(key.is_emulated() && key.constraint_name(table) == name));
		}
	}

	/// Note that the object the row of `key` describes is what the row says.
	fn stage_row(&mut self, key: &super::metadata::Key, row: Row) {
		if let Row::Schema = &row {
			let schemas =
				self.schemas.get_or_insert_with(|| self.inner.schemas().into_iter().collect());
			schemas.insert(key.name.clone());
			return;
		}
		if let Row::Role {
			superuser,
			inherit,
			create_role,
			create_db,
			can_login,
			replication,
			bypass_rls,
			conn_limit,
		} = &row
		{
			let roles = self.roles.get_or_insert_with(|| self.inner.roles());
			roles.retain(|r| r.name != key.name);
			roles.push(super::RoleInfo {
				name: key.name.clone(),
				superuser: *superuser,
				inherit: *inherit,
				create_role: *create_role,
				create_db: *create_db,
				can_login: *can_login,
				replication: *replication,
				bypass_rls: *bypass_rls,
				conn_limit: *conn_limit,
			});
			roles.sort_by(|a, b| a.name.cmp(&b.name));
			return;
		}
		if let Row::ColumnGenerated {
			mode,
			expression,
			identity,
		} = &row
		{
			let fkey = (key.table.clone(), key.name.clone());
			self.removed_generated.remove(&fkey);
			self.generated.insert(
				fkey,
				super::GeneratedColumn {
					mode: *mode,
					expression: expression.clone(),
					identity: identity.clone(),
				},
			);
			return;
		}
		if let Row::ObjectComment {
			..
		} = &row
		{
			return;
		}
		if let Row::RecordIdColumn {
			column,
		} = &row
		{
			self.record_id_columns.insert(key.table.clone(), Some(column.clone()));
			return;
		}
		if let Row::ColumnOrder {
			columns,
		} = &row
		{
			self.column_orders.insert(key.table.clone(), columns.clone());
			return;
		}
		if let Row::ColumnCollation {
			collation,
		} = &row
		{
			let fkey = (key.table.clone(), key.name.clone());
			self.removed_collations.remove(&fkey);
			self.collations.insert(fkey, collation.clone());
			return;
		}
		if let Row::TableRls {
			enabled,
			forced,
			acl_enforced,
		} = &row
		{
			let sec = self
				.table_security
				.entry(key.table.clone())
				.or_insert_with(|| self.inner.table_security(None, &key.table).unwrap_or_default());
			sec.rls_enabled = *enabled;
			sec.rls_forced = *forced;
			sec.acl_enforced = *acl_enforced;
			return;
		}
		if let Row::TableGrant {
			privileges,
			column_privileges,
		} = &row
		{
			let sec = self
				.table_security
				.entry(key.table.clone())
				.or_insert_with(|| self.inner.table_security(None, &key.table).unwrap_or_default());
			sec.grants.retain(|g| !g.grantee.eq_ignore_ascii_case(&key.name));
			sec.grants.push(super::TableGrantInfo {
				grantee: key.name.clone(),
				privileges: privileges.clone(),
				column_privileges: column_privileges.clone(),
			});
			return;
		}
		if let Row::RlsPolicy {
			permissive,
			command,
			roles,
			using_expr,
			check_expr,
		} = &row
		{
			let sec = self
				.table_security
				.entry(key.table.clone())
				.or_insert_with(|| self.inner.table_security(None, &key.table).unwrap_or_default());
			sec.policies.retain(|p| p.name != key.name);
			sec.policies.push(super::RlsPolicyInfo {
				name: key.name.clone(),
				permissive: *permissive,
				command: command.clone(),
				roles: roles.clone(),
				using_expr: using_expr.clone(),
				check_expr: check_expr.clone(),
			});
			return;
		}
		if let Row::Exclusion {
			..
		} = &row
		{
			self.stage_exclusion(key, &row);
			return;
		}
		if let Row::ForeignKey {
			..
		} = &row
		{
			if let Some(enforced) = key_of_event(&key.table, &key.name, Some(&row)) {
				self.stage_enforced_key(&key.table, &key.name, enforced);
			}
			return;
		}
		if let Row::HiddenIndex = &row {
			self.stage_hidden_index(key);
			return;
		}
		if let Row::FulltextMember {
			index,
			position,
		} = &row
		{
			self.stage_fulltext_member(key, index, *position);
			return;
		}
		if let Row::SqlView {
			dialect,
			sql,
			columns,
			sources,
			virtual_view,
		} = &row
		{
			if *virtual_view {
				self.view_over.insert(key.table.clone(), sources.clone());
			}
			self.sql_views.insert(
				key.table.clone(),
				super::SqlViewInfo {
					dialect: dialect.clone(),
					sql: sql.clone(),
					columns: columns.clone(),
					sources: sources.clone(),
					virtual_view: *virtual_view,
				},
			);
			return;
		}
		if let Row::SequenceMeta {
			schema,
			data_type,
			start,
			increment,
			min_value,
			max_value,
			cache,
			cycle,
		} = &row
		{
			let seqs = self.user_sequences.get_or_insert_with(|| self.inner.user_sequences());
			seqs.retain(|s| s.name != key.name);
			seqs.push(super::SequenceInfo {
				name: key.name.clone(),
				schema: schema.clone(),
				data_type: data_type.clone(),
				start: *start,
				increment: *increment,
				min_value: *min_value,
				max_value: *max_value,
				cache: *cache,
				cycle: *cycle,
			});
			seqs.sort_by(|a, b| a.name.cmp(&b.name));
			return;
		}
		if let Row::IndexMeta {
			method,
			options,
			column_options,
			opclasses,
			key_sql,
			where_sql,
			is_unique_constraint,
		} = &row
		{
			self.index_meta.insert(
				(key.table.clone(), key.name.clone()),
				super::IndexMetaInfo {
					method: method.clone(),
					options: options.clone(),
					column_options: column_options.clone(),
					opclasses: opclasses.clone(),
					key_sql: key_sql.clone(),
					where_sql: where_sql.clone(),
					is_unique_constraint: *is_unique_constraint,
				},
			);
			return;
		}
		if let Row::PrimaryKeyName {
			name,
		} = &row
		{
			self.primary_key_names.insert(key.table.clone(), name.clone());
			return;
		}
		if let Row::LinkForeignKeyActions {
			on_delete,
			on_update,
		} = &row
		{
			if let Some(keys) = self.keys.get_mut(&key.table) {
				for fk in keys.iter_mut() {
					if !fk.is_emulated() && fk.column == key.name {
						fk.on_delete = *on_delete;
						fk.on_update = *on_update;
					}
				}
			}
			return;
		}
		if let Some(view) = crate::catalog::MaterializedViewInfo::of_row(&row) {
			self.view_over.insert(key.table.clone(), view.sources);
			self.materialized.insert(key.table.clone());
			if let Some(sql) = view.sql {
				self.materialized_sql.insert(key.table.clone(), sql);
			}
			return;
		}
		let Row::Check {
			definition,
		} = row
		else {
			return;
		};
		let columns = self
			.event_reads
			.get(&(key.table.clone(), key.name.clone()))
			.cloned()
			.unwrap_or_default();
		self.replaced_checks.insert((key.table.clone(), key.name.clone()));
		let checks = self.checks.entry(key.table.clone()).or_default();
		checks.retain(|existing| existing.name != key.name);
		checks.push(CheckInfo {
			name: key.name.clone(),
			definition,
			columns,
		});
	}

	/// Note that the index of `key` only serves the lookups of a foreign key and is no index of the
	/// table's: the statement that defined it, which precedes the row, listed it.
	fn stage_hidden_index(&mut self, key: &super::metadata::Key) {
		self.replaced_indexes.insert((key.table.clone(), key.name.clone()));
		if let Some(indexes) = self.indexes.get_mut(&key.table) {
			indexes.retain(|existing| existing.name != key.name);
		}
	}

	/// Note the exclusion that the row `row` of the unique index `key` says it enforces. The index
	/// is the one the statement defined before the row, whose columns the constraint covers.
	fn stage_exclusion(&mut self, key: &super::metadata::Key, row: &Row) {
		let Some(index) = self
			.indexes
			.get(&key.table)
			.and_then(|indexes| indexes.iter().find(|index| index.name == key.name))
			.filter(|index| index.unique)
		else {
			return;
		};
		let columns = index.columns.clone();
		let exclusions = self.exclusions.entry(key.table.clone()).or_default();
		exclusions.retain(|existing| existing.name != key.name);
		exclusions.extend(super::exclusions::exclusion_of_index(&key.name, &columns, Some(row)));
	}

	/// Note the foreign key and the sequence that the definition of a column carries.
	fn stage_column_metadata(
		&mut self,
		table: &str,
		column: &str,
		field: &surrealdb_expr::expr::statements::define::DefineFieldStatement,
	) {
		self.touched.insert((table.to_owned(), column.to_owned()));
		let keys = self.keys.entry(table.to_owned()).or_default();
		keys.retain(|key| key.is_emulated() || key.column != column);
		if let (Some(reference), Some(target)) =
			(&field.reference, field.field_kind.as_ref().and_then(link_target))
		{
			let (deferrable, initially_deferred) =
				crate::foreign_key_deferrable_timing(field.assert.as_ref());
			keys.push(
				ForeignKeyInfo::link(
					crate::foreign_key_constraint_name(table, column, field.assert.as_ref()),
					column,
					target,
					ReferentialAction::of_strategy(&reference.on_delete, column),
				)
				.with_timing(deferrable, initially_deferred),
			);
		}
		let key = (table.to_owned(), column.to_owned());
		match &field.default {
			DefineDefault::Set(Expr::FunctionCall(call)) => {
				match (&call.receiver, call.arguments.as_slice()) {
					(Function::Normal(name), [Expr::Literal(Literal::String(sequence))])
						if name == "sequence::nextval" =>
					{
						self.sequences.insert(key, sequence.to_string());
					}
					_ => {
						self.sequences.remove(&key);
					}
				}
			}
			DefineDefault::Set(_) | DefineDefault::None | DefineDefault::Always(_) => {
				self.sequences.remove(&key);
			}
		}
	}

	/// Note an ordered or unique index over plain columns.
	fn stage_index(
		&mut self,
		index: &surrealdb_expr::expr::statements::define::DefineIndexStatement,
	) {
		use surrealdb_expr::expr::index_kind::Index;
		let (Some(table), Some(name)) = (table_name(&index.what), column_name(&index.name)) else {
			return;
		};
		if let Index::FullText(_) = &index.index {
			self.stage_fulltext_column(table, name, index);
			return;
		}
		// A definition that does nothing when the index exists leaves an existing one as it is.
		if index.kind == DefineKind::IfNotExists
			&& (self
				.indexes
				.get(table)
				.is_some_and(|indexes| indexes.iter().any(|i| i.name == name))
				|| self.inner.all_tables().iter().any(|listed| {
					listed.name == table && listed.indexes.iter().any(|i| i.name == name)
				})) {
			return;
		}
		if matches!(index.index, Index::Spatial) {
			if index.kind == DefineKind::IfNotExists
				&& (self
					.spatial_indexes
					.get(table)
					.is_some_and(|indexes| indexes.iter().any(|i| i.name == name))
					|| self.inner.all_tables().iter().any(|listed| {
						listed.name == table
							&& listed.spatial_indexes.iter().any(|i| i.name == name)
					})) {
				return;
			}
			let Some(col_name) = index.cols.first().and_then(column_name) else {
				return;
			};
			self.replaced_indexes.insert((table.to_owned(), name.to_owned()));
			let spatials = self.spatial_indexes.entry(table.to_owned()).or_default();
			spatials.retain(|existing| existing.name != name);
			spatials.push(super::SpatialIndexInfo {
				name: name.to_owned(),
				column: col_name.to_owned(),
			});
			return;
		}
		let unique = match &index.index {
			Index::Idx => false,
			Index::Uniq {
				..
			} => true,
			Index::Hnsw(_)
			| Index::FullText(_)
			| Index::Count(_)
			| Index::DiskAnn(_)
			| Index::Spatial => return,
		};
		let mut columns = Vec::with_capacity(index.cols.len());
		let mut key_exprs = Vec::with_capacity(index.cols.len());
		for (i, col) in index.cols.iter().enumerate() {
			if let Some(expr) = index.key_exprs.get(i).and_then(Option::as_ref) {
				if let Expr::FunctionCall(call) = expr
					&& matches!(&call.receiver, Function::Normal(n) if n == "string::collation_key")
					&& let [Expr::Idiom(idiom), Expr::Literal(Literal::String(_))] =
						call.arguments.as_slice()
					&& let Some(field) = idiom.field_name()
				{
					columns.push(field.to_owned());
					key_exprs.push(None);
				} else {
					columns.push(String::new());
					key_exprs.push(Some(surrealdb_types::ToSql::to_sql(expr)));
				}
			} else if let Some(col_name) = column_name(col) {
				columns.push(col_name.to_owned());
				key_exprs.push(None);
			} else {
				return;
			}
		}
		if !key_exprs.iter().any(Option::is_some) {
			key_exprs.clear();
		}
		let predicate = index.where_cond.as_ref().map(|c| surrealdb_types::ToSql::to_sql(&c.0));
		self.replaced_indexes.insert((table.to_owned(), name.to_owned()));
		let indexes = self.indexes.entry(table.to_owned()).or_default();
		indexes.retain(|existing| existing.name != name);
		indexes.push(IndexInfo {
			name: name.to_owned(),
			columns,
			unique,
			key_exprs,
			predicate,
		});
		let exclusions = self.exclusions.entry(table.to_owned()).or_default();
		exclusions.retain(|existing| existing.name != name);
	}

	/// Note the column of the full-text index `name` of `table`, which is a member of a `FULLTEXT`
	/// index only once a row says so ([`Self::stage_fulltext_member`]). A full-text index of the
	/// name that is defined again is not the member the earlier one was.
	fn stage_fulltext_column(
		&mut self,
		table: &str,
		name: &str,
		index: &surrealdb_expr::expr::statements::define::DefineIndexStatement,
	) {
		let key = (table.to_owned(), name.to_owned());
		self.fulltext_columns.remove(&key);
		if let [column] = index.cols.as_slice()
			&& let Some(column) = column_name(column)
		{
			self.fulltext_columns.insert(key, column.to_owned());
		}
		self.fulltext_removed.insert((table.to_owned(), name.to_owned()));
		if let Some(members) = self.fulltext.get_mut(table) {
			members.retain(|member| member.engine != name);
		}
	}

	/// Note that the engine index of `key` holds the column at `position` of the `FULLTEXT` index
	/// `index`: the full-text index the statement defined before the row.
	fn stage_fulltext_member(&mut self, key: &super::metadata::Key, index: &str, position: usize) {
		let Some(column) = self.fulltext_columns.get(&(key.table.clone(), key.name.clone())) else {
			return;
		};
		let column = column.clone();
		self.fulltext_removed.remove(&(key.table.clone(), key.name.clone()));
		let members = self.fulltext.entry(key.table.clone()).or_default();
		members.retain(|member| member.engine != key.name);
		members.push(StagedFulltextMember {
			engine: key.name.clone(),
			index: index.to_owned(),
			position,
			column,
		});
	}

	/// Note the foreign key an alteration gives a column or takes from it.
	fn stage_reference(&mut self, table: &str, column: &str, field: &AlterFieldStatement) {
		match &field.reference {
			AlterKind::Set(reference) => {
				let from_kind = match &field.kind {
					AlterKind::Set(kind) => link_target(kind).map(str::to_owned),
					AlterKind::Drop | AlterKind::None => None,
				};
				let target = from_kind.or_else(|| self.link_table(None, table, column));
				self.touched.insert((table.to_owned(), column.to_owned()));
				let keys = self.keys.entry(table.to_owned()).or_default();
				keys.retain(|existing| existing.is_emulated() || existing.column != column);
				let (custom_name, (deferrable, initially_deferred)) = match &field.assert {
					AlterKind::Set(expr) => (
						crate::foreign_key_constraint_name(table, column, Some(expr)),
						crate::foreign_key_deferrable_timing(Some(expr)),
					),
					AlterKind::Drop | AlterKind::None => (None, (false, false)),
				};
				if let Some(target) = target {
					keys.push(
						ForeignKeyInfo::link(
							custom_name,
							column,
							target,
							ReferentialAction::of_strategy(&reference.on_delete, column),
						)
						.with_timing(deferrable, initially_deferred),
					);
				}
			}
			AlterKind::Drop => {
				self.touched.insert((table.to_owned(), column.to_owned()));
				if let Some(keys) = self.keys.get_mut(table) {
					keys.retain(|existing| existing.is_emulated() || existing.column != column);
				}
			}
			AlterKind::None => {}
		}
	}

	fn stage_alter(&mut self, field: &AlterFieldStatement) {
		let (Some(table), Some(column)) = (table_name(&field.what), column_name(&field.name))
		else {
			return;
		};
		let key = (table.to_owned(), column.to_owned());
		self.forget_null_column(table, column);
		self.stage_reference(table, column, field);
		// A column the catalog describes changes from the shape it has there, which an alteration
		// of the assertion or default alone leaves in part as it is.
		if !self.shapes.contains_key(&key) && !self.own.contains(table) {
			let Some(shape) = self.inner.column_shape(None, table, column) else {
				return;
			};
			if let Some(declared) = self.inner.column_sql_type(None, table, column) {
				self.declared.insert(key.clone(), declared);
			}
			self.shapes.insert(key.clone(), shape);
			self.retained_types.insert(key.clone());
		}
		if !matches!(field.kind, AlterKind::None) || !matches!(field.sql_type, AlterKind::None) {
			self.retained_types.remove(&key);
		}
		let Some(shape) = self.shapes.get_mut(&key) else {
			return;
		};
		if let AlterKind::Set(kind) = &field.kind {
			shape.kind = Some(kind.clone());
		}
		match &field.sql_type {
			AlterKind::Set(sql_type) => match declared_of(sql_type) {
				Some(declared) => {
					self.declared.insert(key.clone(), declared);
				}
				None => {
					self.declared.remove(&key);
				}
			},
			AlterKind::Drop => {
				self.declared.remove(&key);
			}
			AlterKind::None => {}
		}
		match &field.assert {
			AlterKind::Set(assert) => {
				shape.assert = ColumnShape::new(None, Some(assert), false).assert;
			}
			AlterKind::Drop => shape.assert = ColumnAssert::None,
			AlterKind::None => {}
		}
		match &field.value {
			AlterKind::Set(value) => shape.on_update = precision_of(column, value),
			AlterKind::Drop => shape.on_update = None,
			AlterKind::None => {}
		}
		match &field.default {
			AlterDefault::Set(default) | AlterDefault::Always(default) => {
				shape.has_default = true;
				shape.default = Some(default.clone());
			}
			AlterDefault::Drop => {
				shape.has_default = false;
				shape.default = None;
			}
			AlterDefault::None => {}
		}
		match &field.reference {
			AlterKind::Set(_) => shape.has_reference = true,
			AlterKind::Drop => shape.has_reference = false,
			AlterKind::None => {}
		}
	}

	fn stage_remove(&mut self, remove: &RemoveStatement) {
		if let RemoveStatement::Type(stmt) = remove {
			// A removal that names the type as another kind of object is refused when it runs,
			// so it leaves the type in place.
			let name = stmt.name.as_str().to_owned();
			// The removal of a type something still names is refused when it runs, so the
			// statements after it read the type as it stands.
			if self.names_type(&name) {
				return;
			}
			let (removes_types, removes_domains) = match stmt.object {
				None => (true, true),
				Some(SqlTypeObject::Type) => (true, false),
				Some(SqlTypeObject::Domain) => (false, true),
			};
			if removes_types {
				self.staged_enums().retain(|e| e.name != name);
			}
			let types = self.staged_user_types();
			if removes_domains {
				types.domains.retain(|d| d.name != name);
			}
			if removes_types {
				types.composites.retain(|c| c.name != name);
			}
		} else if let RemoveStatement::Table(table) = remove {
			if let Expr::Table(name) = &table.name {
				self.forget(name.as_str());
				self.created.remove(name.as_str());
				self.fulltext.remove(name.as_str());
				self.fulltext_dropped.insert(name.as_str().to_owned());
			}
		} else if let RemoveStatement::Field(field) = remove
			&& let (Some(table), Some(column)) =
				(table_name(&field.table_name), column_name(&field.name))
		{
			self.shapes.remove(&(table.to_owned(), column.to_owned()));
			if let Some(order) = self.order.get_mut(table) {
				order.retain(|existing| existing != column);
			}
			self.declared.remove(&(table.to_owned(), column.to_owned()));
			self.tentative.remove(&(table.to_owned(), column.to_owned()));
			self.retained_types.remove(&(table.to_owned(), column.to_owned()));
			self.forget_null_column(table, column);
			self.touched.insert((table.to_owned(), column.to_owned()));
			if let Some(keys) = self.keys.get_mut(table) {
				keys.retain(|key| key.is_emulated() || key.column != column);
			}
			self.sequences.remove(&(table.to_owned(), column.to_owned()));
			self.generated.remove(&(table.to_owned(), column.to_owned()));
			self.removed_generated.insert((table.to_owned(), column.to_owned()));
			self.collations.remove(&(table.to_owned(), column.to_owned()));
			self.removed_collations.insert((table.to_owned(), column.to_owned()));
		} else if let RemoveStatement::Index(index) = remove
			&& let (Some(table), Some(name)) = (table_name(&index.what), column_name(&index.name))
		{
			self.replaced_indexes.insert((table.to_owned(), name.to_owned()));
			self.fulltext_removed.insert((table.to_owned(), name.to_owned()));
			if let Some(members) = self.fulltext.get_mut(table) {
				members.retain(|member| member.engine != name);
			}
			if let Some(exclusions) = self.exclusions.get_mut(table) {
				exclusions.retain(|existing| existing.name != name);
			}
			if let Some(indexes) = self.indexes.get_mut(table) {
				indexes.retain(|existing| existing.name != name);
			}
			if let Some(spatials) = self.spatial_indexes.get_mut(table) {
				spatials.retain(|existing| existing.name != name);
			}
		} else if let RemoveStatement::Event(event) = remove
			&& let (Some(table), Some(name)) =
				(table_name(&event.table_name), column_name(&event.name))
		{
			self.replaced_checks.insert((table.to_owned(), name.to_owned()));
			if let Some(checks) = self.checks.get_mut(table) {
				checks.retain(|existing| existing.name != name);
			}
			self.replaced_keys.insert((table.to_owned(), name.to_owned()));
			if let Some(keys) = self.keys.get_mut(table) {
				keys.retain(|key| !(key.is_emulated() && key.constraint_name(table) == name));
			}
		}
	}

	/// Whether the wrapped catalog, which lists tables, proves that it has no table `name`, and no
	/// staged statement has created it: a catalog that lists nothing proves nothing, unless it
	/// lists every table of the database.
	fn is_absent(&self, name: &str) -> bool {
		if self.created.contains(name) {
			return false;
		}
		let listed = self.inner.all_tables();
		(!listed.is_empty() || self.inner.lists_every_table())
			&& !listed.iter().any(|table| table.name == name)
	}

	fn is_tentative(&self, table: &str, column: &str) -> bool {
		self.tentative.contains(&(table.to_owned(), column.to_owned()))
	}

	/// Whether a staged statement changed or removed the foreign key `key` of `table` that the
	/// wrapped catalog lists: it changed the column of a record link, or the event that enforces
	/// another.
	fn replaces_key(&self, table: &str, key: &ForeignKeyInfo) -> bool {
		if key.is_emulated() {
			self.replaced_keys.contains(&(table.to_owned(), key.constraint_name(table)))
		} else {
			self.touched.contains(&(table.to_owned(), key.column.clone()))
		}
	}

	/// Whether a staged statement removed `column` of `table` and none defines it again: the
	/// column is gone, whatever the wrapped catalog says of it.
	fn is_dropped(&self, table: &str, column: &str) -> bool {
		let key = (table.to_owned(), column.to_owned());
		self.touched.contains(&key) && !self.shapes.contains_key(&key)
	}

	/// Drop what is known of the columns of `table`, which a staged statement creates anew or
	/// removes.
	fn forget(&mut self, table: &str) {
		self.shapes.retain(|(name, _), _| name != table);
		self.declared.retain(|(name, _), _| name != table);
		self.retained_types.retain(|(name, _)| name != table);
		self.tentative.retain(|(name, _)| name != table);
		self.keys.remove(table);
		self.replaced_keys.retain(|(name, _)| name != table);
		self.exclusions.remove(table);
		self.indexes.remove(table);
		self.spatial_indexes.remove(table);
		self.checks.remove(table);
		self.event_reads.retain(|(name, _), _| name != table);
		self.replaced_checks.retain(|(name, _)| name != table);
		self.sequences.retain(|(name, _), _| name != table);
		self.view_over.remove(table);
		self.materialized.remove(table);
		self.nulls.remove(table);
		self.defaults.remove(table);
		self.order.remove(table);
		self.changed.retain(|(name, _)| name != table);
		self.generated.retain(|(name, _), _| name != table);
		self.removed_generated.retain(|(name, _)| name != table);
		self.collations.retain(|(name, _), _| name != table);
		self.removed_collations.retain(|(name, _)| name != table);
		self.record_id_columns.remove(table);
		self.column_orders.remove(table);
		self.own.insert(table.to_owned());
	}

	/// Stop saying that `column` of `table` holds NULL, or takes a default, in a row written
	/// without it, which a staged statement alters or removes.
	fn forget_null_column(&mut self, table: &str, column: &str) {
		if let Some(columns) = self.nulls.get_mut(table) {
			columns.remove(column);
		}
		if let Some(columns) = self.defaults.get_mut(table) {
			columns.remove(column);
		}
		self.changed.insert((table.to_owned(), column.to_owned()));
	}
}
impl StagedCatalog<'_> {
	/// The description of the table `name`, which a staged statement creates.
	/// Whether a column of a table, a domain or a composite type names the type `name`.
	fn names_type(&self, name: &str) -> bool {
		use crate::catalog::BinderCatalog;
		let staged = self
			.shapes
			.values()
			.any(|shape| shape.kind.as_ref().is_some_and(|kind| kind.references_type(name)));
		// The tables the wrapped catalog lists, asked for as constraint tables so that a catalog
		// that records what is asked of it lists them for the lowering that follows. A column a
		// staged statement removed names nothing; one whose shape is not known names the type
		// when the listing declares it with the type as its domain or composite type.
		let held = self.inner.constraint_tables().into_iter().any(|table| {
			!self.own.contains(&table.name)
				&& table.columns.iter().any(|column| {
					match self.column_shape(table.schema.as_deref(), &table.name, &column.name) {
						Some(shape) => shape.kind.is_some_and(|kind| kind.references_type(name)),
						None => {
							!self.is_dropped(&table.name, &column.name)
								&& (column.domain.as_deref() == Some(name)
									|| column.composite.as_deref() == Some(name))
						}
					}
				})
		});
		staged
			|| held || self
			.domain_types()
			.iter()
			.any(|domain| domain.name != name && domain.base.references_type(name))
			|| self.composite_types().iter().any(|composite| {
				composite.name != name
					&& composite.fields.iter().any(|(_, kind)| kind.references_type(name))
			})
	}

	fn created_table(&self, name: &str) -> TableSchema {
		let mut columns: Vec<(&str, &ColumnShape)> = self
			.shapes
			.iter()
			.filter(|((table, _), _)| table == name)
			.map(|((_, column), shape)| (column.as_str(), shape))
			.filter(|(column, _)| *column != "id")
			.collect();
		columns.sort_by_key(|(column, _)| *column);
		let pk_id_col = self.record_id_columns.get(name).and_then(Option::as_ref);
		let is_detached = super::is_detached_id(pk_id_col.map(String::as_str));
		let id_name = pk_id_col.map_or("id", String::as_str);
		let sequence = |column: &str| self.sequences.get(&(name.to_owned(), column.to_owned()));
		let mut infos = Vec::with_capacity(columns.len() + 1);
		if !is_detached {
			let mut id = ColumnInfo::new(id_name, 0);
			id.sequence = sequence("id").cloned();
			if let Some(shape) = self.shapes.get(&(name.to_owned(), "id".to_owned())) {
				id.data_type = shape.kind.as_ref().and_then(kind_type_name);
				id.default = shape.default.as_ref().and_then(ColumnDefault::of_expr);
			}
			id.declared = self.declared.get(&(name.to_owned(), "id".to_owned())).cloned();
			id.generated = self.generated.get(&(name.to_owned(), id_name.to_owned())).cloned();
			infos.push(id);
		}
		for (column, shape) in columns {
			let sql_col = super::sql_field_name(column, pk_id_col.map(String::as_str));
			let mut info = ColumnInfo::new(sql_col, infos.len());
			info.is_nullable = shape.assert != ColumnAssert::NotNull
				&& shape.kind.as_ref().is_none_or(kind_admits_none);
			info.sequence = sequence(column).cloned();
			info.data_type = shape.kind.as_ref().and_then(kind_type_name);
			info.declared = self.declared.get(&(name.to_owned(), column.to_owned())).cloned();
			info.default = shape.default.as_ref().and_then(ColumnDefault::of_expr);
			info.on_update = shape.on_update;
			info.generated = self.generated.get(&(name.to_owned(), sql_col.to_owned())).cloned();
			infos.push(info);
		}
		let mut table = TableSchema::new(name, infos)
			.with_schema("public")
			.with_indexes(self.indexes.get(name).cloned().unwrap_or_default())
			.with_spatial_indexes(self.spatial_indexes.get(name).cloned().unwrap_or_default())
			.with_exclusions(self.exclusions.get(name).cloned().unwrap_or_default())
			.with_foreign_keys(self.keys.get(name).cloned().unwrap_or_default())
			.with_checks(self.checks.get(name).cloned().unwrap_or_default())
			.with_view_over(self.view_over.get(name).cloned().unwrap_or_default());
		if let Some(pk_col) = pk_id_col {
			table = table.with_record_id_column(pk_col.clone());
		}
		if let Some(sv) = self.sql_views.get(name) {
			table = table.with_sql_view(sv.clone());
		}
		if let Some(msql) = self.materialized_sql.get(name) {
			table = table.with_materialized_sql(msql.clone());
		}
		if let Some(pk_name) = self.primary_key_names.get(name) {
			table = table.with_primary_key_name(pk_name.clone());
		}
		let idx_meta: BTreeMap<String, super::IndexMetaInfo> = self
			.index_meta
			.iter()
			.filter(|((t, _), _)| t == name)
			.map(|((_, idx), meta)| (idx.clone(), meta.clone()))
			.collect();
		if !idx_meta.is_empty() {
			table = table.with_index_meta(idx_meta);
		}
		if self.materialized.contains(name) {
			table.as_materialized()
		} else {
			table
		}
	}

	/// `listed`, the tables the catalog lists, with the staged creations and removals applied. A
	/// catalog that lists no table and does not list every table of the database (one that is not
	/// allowed to, or that only records) stays empty.
	fn listed(&self, mut listed: Vec<TableSchema>) -> Vec<TableSchema> {
		if listed.is_empty() && !self.inner.lists_every_table() {
			return listed;
		}
		listed.retain(|table| !self.own.contains(&table.name));
		// A table the wrapped catalog lists takes what the staged statements changed on it.
		for table in &mut listed {
			let name = &table.name;
			if let Some(new_rid) = self.record_id_columns.get(name) {
				let old_rid_name = table.record_id_column.as_deref().unwrap_or("id").to_owned();
				let new_rid_name = new_rid.as_deref().unwrap_or("id");
				if let Some(col) = table.columns.iter_mut().find(|c| c.name == old_rid_name) {
					new_rid_name.clone_into(&mut col.name);
				}
				table.record_id_column.clone_from(new_rid);
			}
			table.foreign_keys.retain(|key| !self.replaces_key(name, key));
			table.foreign_keys.extend(self.keys.get(name).into_iter().flatten().cloned());
			table.indexes.retain(|index| {
				!self.replaced_indexes.contains(&(name.clone(), index.name.clone()))
			});
			table.exclusions.retain(|exclusion| {
				!self.replaced_indexes.contains(&(name.clone(), exclusion.name.clone()))
			});
			table.exclusions.extend(self.exclusions.get(name).into_iter().flatten().cloned());
			table.indexes.extend(self.indexes.get(name).into_iter().flatten().cloned());
			table.spatial_indexes.retain(|index| {
				!self.replaced_indexes.contains(&(name.clone(), index.name.clone()))
			});
			table
				.spatial_indexes
				.extend(self.spatial_indexes.get(name).into_iter().flatten().cloned());
			table.checks.retain(|check| {
				!self.replaced_checks.contains(&(name.clone(), check.name.clone()))
			});
			table.checks.extend(self.checks.get(name).into_iter().flatten().cloned());
			// A column a staged statement removed is gone; one it declares replaces or joins
			// what the wrapped catalog lists.
			table.columns.retain(|column| {
				let key = (name.clone(), column.name.clone());
				!self.touched.contains(&key) || self.shapes.contains_key(&key)
			});
			for column in &mut table.columns {
				let key = (name.clone(), column.name.clone());
				if self.touched.contains(&key) {
					column.sequence = self.sequences.get(&key).cloned();
				}
				if let Some(gen_col) = self.generated.get(&key) {
					column.generated = Some(gen_col.clone());
				} else if self.removed_generated.contains(&key) {
					column.generated = None;
				}
				if let Some(shape) = self.shapes.get(&key)
					&& !self.tentative.contains(&key)
				{
					column.is_nullable = shape.assert != ColumnAssert::NotNull
						&& shape.kind.as_ref().is_none_or(kind_admits_none);
					if !self.retained_types.contains(&key) {
						if let Some(kind) = &shape.kind {
							column.data_type = kind_type_name(kind);
						}
						column.declared = self.declared.get(&key).cloned();
					}
					column.default = shape.default.as_ref().and_then(ColumnDefault::of_expr);
					column.on_update = shape.on_update;
				}
			}
			let mut added: Vec<(&String, &ColumnShape)> = self
				.shapes
				.iter()
				.filter(|((shape_table, column), _)| {
					shape_table == name && !table.columns.iter().any(|c| &c.name == column)
				})
				.map(|((_, column), shape)| (column, shape))
				.collect();
			added.sort_by_key(|(column, _)| *column);
			for (column, shape) in added {
				let mut info = ColumnInfo::new(column.as_str(), 0);
				info.is_nullable = shape.assert != ColumnAssert::NotNull
					&& shape.kind.as_ref().is_none_or(kind_admits_none);
				info.sequence = self.sequences.get(&(name.clone(), column.clone())).cloned();
				info.data_type = shape.kind.as_ref().and_then(kind_type_name);
				info.declared = self.declared.get(&(name.clone(), column.clone())).cloned();
				info.default = shape.default.as_ref().and_then(ColumnDefault::of_expr);
				info.on_update = shape.on_update;
				info.generated = self.generated.get(&(name.clone(), column.clone())).cloned();
				table.columns.push(info);
			}
			for (ordinal, column) in table.columns.iter_mut().enumerate() {
				column.ordinal = ordinal;
			}
		}
		let mut created: Vec<&String> = self.created.iter().collect();
		created.sort();
		for name in created {
			listed.push(self.created_table(name));
		}
		listed
	}
}

fn table_name(expr: &Expr) -> Option<&str> {
	if let Expr::Table(name) = expr {
		Some(name.as_str())
	} else {
		None
	}
}

fn column_name(expr: &Expr) -> Option<&str> {
	if let Expr::Idiom(idiom) = expr {
		idiom.field_name()
	} else {
		None
	}
}

impl BinderCatalog for StagedCatalog<'_> {
	fn parameter_type(&self, number: usize) -> Option<crate::catalog::ParameterType> {
		self.inner.parameter_type(number)
	}

	fn bound_parameter_type(&self, number: usize) -> Option<i32> {
		self.inner.bound_parameter_type(number)
	}

	fn enum_type(&self, name: &str) -> Option<crate::catalog::EnumType> {
		match &self.enums {
			Some(enums) => enums.iter().find(|e| e.name == name).cloned(),
			None => self.inner.enum_type(name),
		}
	}

	fn enum_types(&self) -> Vec<crate::catalog::EnumType> {
		match &self.enums {
			Some(enums) => enums.clone(),
			None => self.inner.enum_types(),
		}
	}

	fn domain_type(&self, name: &str) -> Option<crate::catalog::DomainType> {
		match &self.user_types {
			Some(types) => types.domains.iter().find(|d| d.name == name).cloned(),
			None => self.inner.domain_type(name),
		}
	}

	fn composite_type(&self, name: &str) -> Option<crate::catalog::CompositeType> {
		match &self.user_types {
			Some(types) => types.composites.iter().find(|c| c.name == name).cloned(),
			None => self.inner.composite_type(name),
		}
	}

	fn domain_types(&self) -> Vec<crate::catalog::DomainType> {
		match &self.user_types {
			Some(types) => types.domains.clone(),
			None => self.inner.domain_types(),
		}
	}

	fn composite_types(&self) -> Vec<crate::catalog::CompositeType> {
		match &self.user_types {
			Some(types) => types.composites.clone(),
			None => self.inner.composite_types(),
		}
	}

	/// A `SCHEMAFULL` table a staged statement creates is described with the columns the staged
	/// statements leave it, as a closed table ([`TableSchema::closed`]): a statement that follows
	/// its `CREATE TABLE` in the request is refused a column the table does not have, as it is
	/// once the table is in the catalog. A table that is not `SCHEMAFULL`, a view and a
	/// materialized view are left to the wrapped catalog, which describes none of them yet.
	///
	/// The wrapped catalog is asked either way: one that records what a lowering asks of it notes
	/// the table, which decides what the statements are lowered against once it is read.
	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		let inner = self.inner.get_table(schema, name);
		let foreign = schema.is_some_and(|db| self.inner.allows_foreign_database(db));
		if !foreign
			&& self.created.contains(name)
			&& self.nulls.contains_key(name)
			&& !self.view_over.contains_key(name)
			&& !self.materialized.contains(name)
			&& !self.sql_views.contains_key(name)
		{
			return Some(self.created_table(name).as_closed());
		}
		inner
	}

	fn table_exists(&self, schema: Option<&str>, name: &str) -> bool {
		self.inner.table_exists(schema, name)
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

	fn foreign_rows_param(&self, db: &str, table: &str) -> Option<String> {
		self.inner.foreign_rows_param(db, table)
	}

	fn has_foreign_rows(&self) -> bool {
		self.inner.has_foreign_rows()
	}

	fn connection_database(&self) -> Option<&str> {
		self.inner.connection_database()
	}

	fn allows_temp_table(&self, name: &str) -> bool {
		self.inner.allows_temp_table(name)
	}

	fn current_principal(&self) -> Option<super::SqlPrincipal> {
		self.inner.current_principal()
	}

	fn table_security(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<super::TableSecurityInfo> {
		if let Some(sec) = self.table_security.get(table) {
			return Some(sec.clone());
		}
		self.inner.table_security(schema, table)
	}

	fn all_tables(&self) -> Vec<TableSchema> {
		self.listed(self.inner.all_tables())
	}

	fn schemas(&self) -> Vec<String> {
		match &self.schemas {
			Some(schemas) => schemas.iter().cloned().collect(),
			None => self.inner.schemas(),
		}
	}

	fn roles(&self) -> Vec<super::RoleInfo> {
		match &self.roles {
			Some(roles) => roles.clone(),
			None => self.inner.roles(),
		}
	}

	fn user_sequences(&self) -> Vec<super::SequenceInfo> {
		match &self.user_sequences {
			Some(seqs) => seqs.clone(),
			None => self.inner.user_sequences(),
		}
	}

	fn other_databases(&self) -> Vec<(String, Vec<TableSchema>)> {
		self.inner.other_databases()
	}

	fn sql_view(&self, schema: Option<&str>, table: &str) -> Option<super::SqlViewInfo> {
		if schema.is_some_and(|db| self.inner.allows_foreign_database(db)) {
			return self.inner.sql_view(schema, table);
		}
		if let Some(sv) = self.sql_views.get(table) {
			return Some(sv.clone());
		}
		if self.own.contains(table) {
			return None;
		}
		self.inner.sql_view(schema, table)
	}

	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<super::GeneratedColumn> {
		if schema.is_some_and(|db| self.inner.allows_foreign_database(db)) {
			return self.inner.column_generated(schema, table, column);
		}
		let key = (table.to_owned(), column.to_owned());
		if let Some(gen_col) = self.generated.get(&key) {
			return Some(gen_col.clone());
		}
		if self.own.contains(table) || self.removed_generated.contains(&key) {
			return None;
		}
		self.inner.column_generated(schema, table, column)
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		if schema.is_some_and(|db| self.inner.allows_foreign_database(db)) {
			return self.inner.column_collation(schema, table, column);
		}
		let key = (table.to_owned(), column.to_owned());
		if let Some(collation) = self.collations.get(&key) {
			return Some(collation.clone());
		}
		if let Some((_, collation)) =
			self.collations.iter().find(|((t, c), _)| t == table && c.eq_ignore_ascii_case(column))
		{
			return Some(collation.clone());
		}
		if self.own.contains(table) || self.removed_collations.contains(&key) {
			return None;
		}
		self.inner.column_collation(schema, table, column)
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		if schema.is_some_and(|db| self.inner.allows_foreign_database(db)) {
			return self.inner.record_id_column(schema, table);
		}
		if let Some(col) = self.record_id_columns.get(table) {
			return col.clone();
		}
		if self.own.contains(table) {
			return None;
		}
		self.inner.record_id_column(schema, table)
	}

	fn lists_every_table(&self) -> bool {
		self.inner.lists_every_table()
	}

	fn metadata_table(&self) -> Option<bool> {
		if self.metadata_table {
			Some(true)
		} else {
			self.inner.metadata_table()
		}
	}

	fn constraint_tables(&self) -> Vec<TableSchema> {
		self.listed(self.inner.constraint_tables())
	}

	/// The keys of a table, with what the staged statements changed on them. A table a staged
	/// statement creates, or one the wrapped catalog knows though it lists no table (it may itself
	/// be a staged catalog over a database with no table), is known all the same, so that a key of
	/// the request is found by the name it was declared with.
	fn foreign_keys(&self, schema: Option<&str>, table: &str) -> Option<Vec<ForeignKeyInfo>> {
		let listed = self
			.listed(self.inner.constraint_tables())
			.into_iter()
			.find(|listed| listed.name == table);
		if let Some(listed) = listed {
			return Some(listed.foreign_keys);
		}
		if self.own.contains(table) {
			return Some(self.keys.get(table).cloned().unwrap_or_default());
		}
		let mut keys = self.inner.foreign_keys(schema, table)?;
		keys.retain(|key| !self.replaces_key(table, key));
		keys.extend(self.keys.get(table).into_iter().flatten().cloned());
		Some(keys)
	}

	/// A key a staged statement creates counts whether or not the wrapped catalog lists any
	/// table, which is the case for the statements of a request that runs on a database with no
	/// table. A key of the wrapped catalog is gone when a staged statement changed its column or
	/// the table.
	fn foreign_key_action(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<ReferentialAction> {
		let staged = self
			.keys
			.get(table)
			.and_then(|keys| keys.iter().find(|key| key.column == column && !key.is_emulated()));
		if let Some(key) = staged {
			return Some(key.on_delete);
		}
		if self.own.contains(table) || self.touched.contains(&(table.to_owned(), column.to_owned()))
		{
			return None;
		}
		self.inner.foreign_key_action(schema, table, column)
	}

	/// An index a staged statement creates counts whether or not the wrapped catalog lists any
	/// table, which is the case for the first statements of a request that runs on a database
	/// with no table. A catalog that lists no table answers through the wrapped catalog, which
	/// may hold the statements of the request that came before.
	fn column_indexed(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		let reads = |index: &IndexInfo| index.columns.iter().any(|read| read == column);
		if self.indexes.get(table).is_some_and(|indexes| indexes.iter().any(reads)) {
			return true;
		}
		let listed = self.listed(self.inner.constraint_tables());
		if listed.is_empty() {
			return self.inner.column_indexed(schema, table, column);
		}
		listed.iter().any(|listed| listed.name == table && listed.indexes.iter().any(reads))
	}

	/// An index a staged statement defines or removes is what that statement made it, and a table
	/// a staged statement creates holds only the indexes staged statements define, whether or not
	/// the wrapped catalog lists any table. A catalog that lists no table answers through the
	/// wrapped catalog, which may hold the statements of the request that came before.
	fn named_index(&self, table: &str, name: &str) -> Option<IndexInfo> {
		if let Some(staged) =
			self.indexes.get(table).and_then(|indexes| indexes.iter().find(|i| i.name == name))
		{
			return Some(staged.clone());
		}
		if self.own.contains(table)
			|| self.replaced_indexes.contains(&(table.to_owned(), name.to_owned()))
		{
			return None;
		}
		let listed = self.listed(self.inner.constraint_tables());
		if listed.is_empty() {
			return self.inner.named_index(table, name);
		}
		listed
			.into_iter()
			.find(|listed| listed.name == table)?
			.indexes
			.into_iter()
			.find(|index| index.name == name)
	}

	/// A table a staged statement creates is what that statement made it, and one it removes is
	/// absent, whether or not the wrapped catalog lists any table.
	fn relation(&self, table: &str) -> Relation {
		if self.created.contains(table) {
			return Relation::Is(self.created_table(table).kind());
		}
		if self.own.contains(table) {
			return Relation::Absent;
		}
		self.inner.relation(table)
	}

	fn column_type(&self, schema: Option<&str>, table: &str, column: &str) -> crate::SqlType {
		if schema.is_some_and(|db| self.inner.allows_foreign_database(db)) {
			return self.inner.column_type(schema, table, column);
		}
		let rid = self.record_id_column(schema, table);
		let stored = super::stored_field_name(column, rid.as_deref());
		let key = (table.to_owned(), stored.to_owned());
		let staged = schema.is_none_or(|schema| schema == "public")
			&& (self.created.contains(table)
				|| (self.shapes.contains_key(&key)
					&& !self.tentative.contains(&key)
					&& !self.retained_types.contains(&key)));
		if !staged {
			if schema.is_none_or(|schema| schema == "public") && self.is_dropped(table, stored) {
				return crate::SqlType::Unknown;
			}
			return self.inner.column_type(schema, table, column);
		}
		if let Some(ty) = self.declared.get(&key).and_then(crate::SqlType::of_declared) {
			return ty;
		}
		self.shapes
			.get(&key)
			.and_then(|shape| shape.kind.as_ref())
			.and_then(kind_type_name)
			.map(|name| crate::SqlType::from_name(&name))
			.unwrap_or(crate::SqlType::Unknown)
	}

	fn column_sql_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<crate::declared_type::DeclaredSqlType> {
		if schema.is_some_and(|db| self.inner.allows_foreign_database(db)) {
			return self.inner.column_sql_type(schema, table, column);
		}
		let rid = self.record_id_column(schema, table);
		let stored = super::stored_field_name(column, rid.as_deref());
		let key = (table.to_owned(), stored.to_owned());
		if schema.is_some_and(|schema| schema != "public")
			|| self.tentative.contains(&key)
			|| self.retained_types.contains(&key)
		{
			return self.inner.column_sql_type(schema, table, column);
		}
		if self.created.contains(table) || self.shapes.contains_key(&key) {
			return self.declared.get(&key).cloned();
		}
		if self.own.contains(table) || self.is_dropped(table, stored) {
			return None;
		}
		self.inner.column_sql_type(schema, table, column)
	}

	fn defers_schema_checks(&self) -> bool {
		self.inner.defers_schema_checks()
	}

	fn vector_dimension(&self, schema: Option<&str>, table: &str, column: &str) -> Option<usize> {
		self.inner.vector_dimension(schema, table, column)
	}

	fn write_type(&self, schema: Option<&str>, table: &str, column: &str) -> crate::SqlType {
		self.inner.write_type(schema, table, column)
	}

	fn hnsw_indexes(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, crate::vector::VectorMetric)> {
		self.inner.hnsw_indexes(schema, table)
	}

	fn fulltext_indexes(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<crate::catalog::FulltextIndexInfo> {
		let mut found: Vec<crate::catalog::FulltextIndexInfo> =
			if self.fulltext_dropped.contains(table) {
				Vec::new()
			} else {
				self.inner
					.fulltext_indexes(schema, table)
					.into_iter()
					.filter(|index| {
						index.members.iter().all(|member| {
							!self.fulltext_removed.contains(&(table.to_owned(), member.clone()))
						})
					})
					.collect()
			};
		let mut staged: BTreeMap<&str, Vec<&StagedFulltextMember>> = BTreeMap::new();
		for member in self.fulltext.get(table).into_iter().flatten() {
			staged.entry(member.index.as_str()).or_default().push(member);
		}
		for (name, mut members) in staged {
			members.sort_by_key(|member| member.position);
			if !members.iter().enumerate().all(|(expected, member)| member.position == expected) {
				continue;
			}
			found.retain(|index| index.name != name);
			found.push(crate::catalog::FulltextIndexInfo {
				name: name.to_owned(),
				columns: members.iter().map(|member| member.column.clone()).collect(),
				members: members.iter().map(|member| member.engine.clone()).collect(),
			});
		}
		found
	}

	fn parameter_value(&self, number: usize) -> Option<crate::catalog::ParameterValue> {
		self.inner.parameter_value(number)
	}

	fn link_table(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		let rid = self.record_id_column(schema, table);
		let stored = super::stored_field_name(column, rid.as_deref());
		if self.is_tentative(table, stored)
			&& let Some(linked) = self.inner.link_table(schema, table, column)
		{
			return Some(linked);
		}
		match self.shapes.get(&(table.to_owned(), stored.to_owned())) {
			Some(shape) => shape.kind.as_ref().and_then(link_target).map(str::to_owned),
			None if self.own.contains(table) || self.is_dropped(table, stored) => None,
			None => self.inner.link_table(schema, table, column),
		}
	}

	fn column_enum(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<crate::catalog::EnumColumn> {
		let rid = self.record_id_column(schema, table);
		let stored = super::stored_field_name(column, rid.as_deref());
		if self.is_tentative(table, stored)
			&& let Some(held) = self.inner.column_enum(schema, table, column)
		{
			return Some(held);
		}
		match self.shapes.get(&(table.to_owned(), stored.to_owned())) {
			Some(shape) => shape.kind.as_ref().and_then(|kind| {
				crate::catalog::EnumColumn::of_kind(kind, &|name| self.enum_type(name).is_some())
			}),
			None if self.own.contains(table) || self.is_dropped(table, stored) => None,
			None => self.inner.column_enum(schema, table, column),
		}
	}

	fn link_admits_none(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		let rid = self.record_id_column(schema, table);
		let stored = super::stored_field_name(column, rid.as_deref());
		if self.is_tentative(table, stored)
			&& self.inner.link_table(schema, table, column).is_some()
		{
			return self.inner.link_admits_none(schema, table, column);
		}
		match self.shapes.get(&(table.to_owned(), stored.to_owned())) {
			Some(shape) => shape.kind.as_ref().is_some_and(kind_admits_none),
			None if self.own.contains(table) || self.is_dropped(table, stored) => false,
			None => self.inner.link_admits_none(schema, table, column),
		}
	}

	/// The columns the wrapped catalog describes, without those a staged statement defines, alters
	/// or removes; for a table a staged statement creates or removes, whose columns are not those
	/// the wrapped catalog holds, the columns the staged definitions give.
	fn null_columns(&self, schema: Option<&str>, table: &str) -> Vec<String> {
		let rid = self.record_id_column(schema, table);
		let map_col = |c: String| super::sql_field_name(&c, rid.as_deref()).to_owned();
		if self.own.contains(table) {
			return self
				.nulls
				.get(table)
				.map(|columns| columns.iter().cloned().map(map_col).collect())
				.unwrap_or_default();
		}
		let mut columns = self.inner.null_columns(schema, table);
		columns.retain(|column| {
			let stored = super::stored_field_name(column, rid.as_deref());
			!self.changed.contains(&(table.to_owned(), stored.to_owned()))
		});
		if let Some(added) = self.nulls.get(table) {
			columns.extend(added.iter().cloned().map(map_col));
			columns.sort_unstable();
			columns.dedup();
		}
		columns
	}

	/// A table a staged statement creates generates a key when it defines no `id` field (including
	/// tables whose SQL `"id"` column is detached into `"__sql_id"`).
	fn generates_key(&self, schema: Option<&str>, table: &str) -> bool {
		if self.own.contains(table) {
			return self
				.record_id_columns
				.get(table)
				.and_then(Option::as_deref)
				.is_some_and(|pk| pk == super::DETACHED_ID_MARKER);
		}
		self.inner.generates_key(schema, table)
	}

	/// The columns of a `SCHEMAFULL` table that a staged statement creates, in the order the
	/// staged statements defined them, which is the order PostgreSQL lists them in: the order of
	/// the `CREATE TABLE`, then the columns added after it. `id` is among them only where the table
	/// declares it, and in the place it was declared in.
	///
	/// A table that a staged statement removes, or creates as anything but a table that declares
	/// all its columns, has none; neither has a table whose staged columns are not the ones the
	/// order lists. For any other table the wrapped catalog answers, unless a staged statement
	/// defines or removes a column of it, which the wrapped catalog's list does not show.
	fn positional_columns(&self, schema: Option<&str>, table: &str) -> Option<Vec<String>> {
		if self.own.contains(table) && !self.created.contains(table) {
			return None;
		}
		if let Some(order) = self.column_orders.get(table) {
			return Some(order.clone());
		}
		if self.own.contains(table) {
			if !self.created.contains(table) || !self.nulls.contains_key(table) {
				return None;
			}
			let mut order = self.order.get(table).cloned().unwrap_or_default();
			let staged = self.shapes.keys().filter(|(name, _)| name == table).count();
			let defined = order
				.iter()
				.all(|column| self.shapes.contains_key(&(table.to_owned(), column.clone())));
			if defined && staged == order.len() {
				if let Some(Some(pk_col)) = self.record_id_columns.get(table) {
					for col in &mut order {
						let sql = super::sql_field_name(col, Some(pk_col.as_str()));
						if sql != col.as_str() {
							*col = sql.to_owned();
						}
					}
				}
				return Some(order);
			}
			return None;
		}
		if self.shapes.keys().any(|(staged, _)| staged == table)
			|| self.touched.iter().any(|(staged, _)| staged == table)
		{
			return None;
		}
		self.inner.positional_columns(schema, table)
	}

	/// As [`Self::null_columns`]: the wrapped catalog's without the columns a staged statement
	/// changes, or the staged definitions' for a table a staged statement creates or removes.
	fn default_columns(&self, schema: Option<&str>, table: &str) -> Vec<(String, Expr)> {
		let rid = self.record_id_column(schema, table);
		let map_col = |(column, default): (String, Expr)| {
			(super::sql_field_name(&column, rid.as_deref()).to_owned(), default)
		};
		if self.own.contains(table) {
			return self
				.defaults
				.get(table)
				.map(|columns| {
					columns
						.iter()
						.map(|(column, default)| map_col((column.clone(), default.clone())))
						.collect()
				})
				.unwrap_or_default();
		}
		let mut columns = self.inner.default_columns(schema, table);
		columns.retain(|(column, _)| {
			let stored = super::stored_field_name(column, rid.as_deref());
			!self.changed.contains(&(table.to_owned(), stored.to_owned()))
		});
		if let Some(added) = self.defaults.get(table) {
			columns.extend(
				added.iter().map(|(column, default)| map_col((column.clone(), default.clone()))),
			);
			columns.sort_by(|a, b| a.0.cmp(&b.0));
			columns.dedup_by(|a, b| a.0 == b.0);
		}
		columns
	}

	fn column_shape(&self, schema: Option<&str>, table: &str, column: &str) -> Option<ColumnShape> {
		let rid = self.record_id_column(schema, table);
		let stored = super::stored_field_name(column, rid.as_deref());
		// The staged declarations are keyed by the name the engine stores a table by, which
		// carries the schema of a table outside `public` (`schema.table`), so they answer for it
		// whatever the qualifier. The wrapped catalog decides for itself what a qualifier means.
		if self.is_tentative(table, stored)
			&& let Some(shape) = self.inner.column_shape(schema, table, column)
		{
			return Some(shape);
		}
		match self.shapes.get(&(table.to_owned(), stored.to_owned())) {
			Some(shape) => Some(shape.clone()),
			None if self.own.contains(table) || self.is_dropped(table, stored) => None,
			None => self.inner.column_shape(schema, table, column),
		}
	}
}

/// The SQL type `sql_type` declares, as the catalog describes a column's.
fn declared_of(
	sql_type: &surrealdb_expr::expr::statements::define::SqlType,
) -> Option<crate::declared_type::DeclaredSqlType> {
	crate::declared_type::DeclaredSqlType::parse(sql_type.dialect, &sql_type.text).ok()
}
