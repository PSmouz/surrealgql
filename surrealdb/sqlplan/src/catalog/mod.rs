//! Narrow catalog abstraction for the SQL binder.

use std::collections::HashMap;

use surrealdb_expr::expr::{Expr, Kind};

use crate::declared_type::DeclaredSqlType;

/// Sentinel stored in [`metadata::Row::RecordIdColumn`] when a table declares a SQL column named
/// `"id"` that cannot be stored in SurrealDB's native record `id` (for example, a non-keyable
/// type such as `BINARY(16)` / `NUMERIC` / enum, a composite primary key, or a table with no
/// primary key). The SQL `"id"` column is stored in [`DETACHED_ID_FIELD`] while SurrealDB's
/// native record `id` remains an auto-generated hidden row key.
pub const DETACHED_ID_MARKER: &str = "";

/// SurrealDB field name holding a table's SQL `"id"` column when its `record_id_column` is
/// [`DETACHED_ID_MARKER`].
pub const DETACHED_ID_FIELD: &str = "__sql_id";

/// Whether `record_id_column` marks a table whose SQL `"id"` column is stored in
/// [`DETACHED_ID_FIELD`] rather than SurrealDB's native record `id`.
pub fn is_detached_id(record_id_column: Option<&str>) -> bool {
	record_id_column == Some(DETACHED_ID_MARKER)
}

/// Map a SQL column name to its stored SurrealDB field name given the table's `record_id_column`.
pub fn stored_field_name<'a>(column: &'a str, record_id_column: Option<&str>) -> &'a str {
	match record_id_column {
		Some(DETACHED_ID_MARKER) if column == "id" => DETACHED_ID_FIELD,
		Some(pk) if !pk.is_empty() && pk == column => "id",
		_ => column,
	}
}

/// Map a stored SurrealDB field name back to its SQL column name given the table's
/// `record_id_column`.
pub fn sql_field_name<'a>(stored: &'a str, record_id_column: Option<&'a str>) -> &'a str {
	match record_id_column {
		Some(DETACHED_ID_MARKER) if stored == DETACHED_ID_FIELD => "id",
		Some(pk) if !pk.is_empty() && stored == "id" => pk,
		_ => stored,
	}
}

/// Metadata describing an identity or generated column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedColumn {
	/// Identity (`ALWAYS` / `BY DEFAULT`) or generated expression (`STORED` / `VIRTUAL`).
	pub mode: metadata::GeneratedColumnMode,
	/// SQL generation expression text for `STORED` / `VIRTUAL` columns (`None` for identity).
	pub expression: Option<String>,
	/// Optional explicit PostgreSQL identity sequence parameters.
	pub identity: Option<metadata::IdentityMeta>,
}

/// Information about a single column in a table schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
	/// Column name.
	pub name: String,
	/// 0-based ordinal index of column within table.
	pub ordinal: usize,
	/// Optional type name/kind description.
	pub data_type: Option<String>,
	/// Whether column is nullable.
	pub is_nullable: bool,
	/// The `DEFAULT` of the column, when it is one the system views print as PostgreSQL does (see
	/// [`ColumnDefault`](crate::column_default::ColumnDefault)). A column that a sequence numbers
	/// lists the draw from the sequence instead.
	pub default: Option<crate::column_default::ColumnDefault>,
	/// The sequence that numbers the column when a write gives it no value, as `pg_sequences`
	/// lists it.
	pub sequence: Option<String>,
	/// The enum whose labels the column holds, or a set or an array of them, which the system
	/// views name as the column's type.
	pub enum_held: Option<EnumColumn>,
	/// The user-defined domain the column is declared with. `data_type` then names the base type
	/// of the domain, which is the type a client sees for the column.
	pub domain: Option<String>,
	/// The user-defined composite type the column is declared with, when it is one.
	pub composite: Option<String>,
	/// The SQL type the column is declared with (`SQL TYPE`), which the system views report in
	/// place of the type its kind maps to.
	pub declared: Option<DeclaredSqlType>,
	/// The comment of the column, which `col_description` and `pg_description` answer.
	pub comment: Option<String>,
	/// The fractional digits of the `ON UPDATE CURRENT_TIMESTAMP` attribute of a MySQL column
	/// (see [`crate::on_update`]), which `information_schema.columns` lists in `EXTRA`.
	pub on_update: Option<u8>,
	/// Identity or generated-expression metadata for the column.
	pub generated: Option<GeneratedColumn>,
	/// Declared SQL collation name (`utf8mb4_0900_ai_ci`, `und-u-ks-level1`, `citext`, ...).
	pub collation: Option<String>,
}

impl ColumnInfo {
	pub fn new(name: impl Into<String>, ordinal: usize) -> Self {
		Self {
			name: name.into(),
			ordinal,
			data_type: None,
			is_nullable: true,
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
		}
	}

	/// This column, declared with the SQL collation `collation`.
	pub fn with_collation(mut self, collation: impl Into<String>) -> Self {
		self.collation = Some(collation.into());
		self
	}

	/// This column, carrying identity or generated-expression metadata.
	pub fn with_generated(mut self, generated: GeneratedColumn) -> Self {
		self.generated = Some(generated);
		self
	}

	/// This column, with the `ON UPDATE CURRENT_TIMESTAMP` attribute of `precision` digits.
	pub fn with_on_update(mut self, precision: u8) -> Self {
		self.on_update = Some(precision);
		self
	}

	/// This column, carrying the comment `comment`.
	pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
		self.comment = Some(comment.into());
		self
	}

	/// This column, declared with the SQL type `declared`.
	pub fn with_declared(mut self, declared: DeclaredSqlType) -> Self {
		self.declared = Some(declared);
		self
	}

	/// This column, declared with the user-defined domain `name`.
	pub fn with_domain(mut self, name: impl Into<String>) -> Self {
		self.domain = Some(name.into());
		self
	}

	/// This column, declared with the user-defined composite type `name`.
	pub fn with_composite(mut self, name: impl Into<String>) -> Self {
		self.composite = Some(name.into());
		self
	}

	/// This column, with the default `default`.
	pub fn with_default(mut self, default: crate::column_default::ColumnDefault) -> Self {
		self.default = Some(default);
		self
	}

	/// This column, holding the labels of the enum `held`.
	pub fn with_enum(mut self, held: EnumColumn) -> Self {
		self.enum_held = Some(held);
		self
	}

	pub fn with_sequence(mut self, sequence: impl Into<String>) -> Self {
		self.sequence = Some(sequence.into());
		self
	}

	pub fn with_type(mut self, data_type: impl Into<String>) -> Self {
		self.data_type = Some(data_type.into());
		self
	}
}

/// An index of a table, as the system views list it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexInfo {
	/// Index name.
	pub name: String,
	/// The indexed columns, in index order. For expression/functional key parts,
	/// the slot holds an empty string and the matching entry of [`Self::key_exprs`]
	/// carries the rendered expression.
	pub columns: Vec<String>,
	/// Whether the index rejects duplicate entries.
	pub unique: bool,
	/// Rendered key expressions for expression/functional index key parts, parallel
	/// to [`Self::columns`]. Empty when every key part is a plain column.
	pub key_exprs: Vec<Option<String>>,
	/// Rendered partial index `WHERE` predicate, if any.
	pub predicate: Option<String>,
}

impl IndexInfo {
	/// Whether this index has a partial `WHERE` predicate.
	pub fn is_partial(&self) -> bool {
		self.predicate.is_some()
	}

	/// Whether any key part of this index is an expression rather than a plain column.
	pub fn has_exprs(&self) -> bool {
		self.key_exprs.iter().any(Option::is_some)
	}
}

/// A MySQL `FULLTEXT` index: the engine holds it as one full-text index over each column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FulltextIndexInfo {
	/// The name the index has in MySQL.
	pub name: String,
	/// The columns the index covers, in the order the index lists them.
	pub columns: Vec<String>,
	/// The names of the engine's indexes that hold it, one for each column in the same order.
	pub members: Vec<String>,
}

/// A MySQL `SPATIAL` index, backed by SurrealDB's native `Index::Spatial` over one geometry column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpatialIndexInfo {
	/// Index name.
	pub name: String,
	/// The geometry column this index covers.
	pub column: String,
}

/// What a client bound to a parameter of a prepared statement, as far as a lowering that reads
/// the text of a search string needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParameterValue {
	/// `NULL`.
	Null,
	/// A value, in the text MySQL reads it as.
	Text(String),
}

/// An index of a table that the system views do not list, and the columns it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnlistedIndex {
	/// Index name.
	pub name: String,
	/// The columns of the table the index reads, each named by the field its path starts with (an
	/// index over `a.b` reads the column `a`), and no column for an index over none, such as a
	/// count index with no condition. `None` when the definition does not say which columns it
	/// reads: a path that does not start with a field, or a condition that reads fields it names
	/// by a computation.
	pub columns: Option<Vec<String>>,
}

impl UnlistedIndex {
	/// The index `name`, which reads `columns`.
	pub fn reading(name: impl Into<String>, columns: &[&str]) -> Self {
		Self {
			name: name.into(),
			columns: Some(columns.iter().map(|column| (*column).to_owned()).collect()),
		}
	}

	/// The index `name`, whose columns the catalog cannot tell.
	pub fn unread(name: impl Into<String>) -> Self {
		Self {
			name: name.into(),
			columns: None,
		}
	}
}

/// What a view reads of the rows of the tables it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewReads {
	/// The fields it reads by name, each named by its first part (a read of `a.b` is a read of
	/// the field `a`): a projection, its filter and a group key name them.
	pub columns: Vec<String>,
	/// Whether `columns` is all it reads. It is not for a `*`, which takes every field a row has
	/// now and will have, and not for an expression whose reads cannot be told, such as a
	/// subquery or the call of a function that runs against the row. The view may then read any
	/// field the table has.
	pub complete: bool,
}

impl ViewReads {
	/// A view that reads exactly the fields `columns`.
	pub fn of(columns: &[&str]) -> Self {
		Self {
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
			complete: true,
		}
	}

	/// A view that reads the fields `columns` and possibly others.
	pub fn of_at_least(columns: &[&str]) -> Self {
		Self {
			complete: false,
			..Self::of(columns)
		}
	}
}

/// What happens to a referencing row when the row it references is deleted or its key changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReferentialAction {
	/// The delete is refused.
	NoAction,
	/// The delete is refused at once. A key that is a record link cannot tell this from
	/// [`Self::NoAction`] and lists as `NO ACTION`.
	Restrict,
	/// The referencing row is deleted too.
	Cascade,
	/// The referencing column is set to `NONE`.
	SetNull,
	/// The referencing column is set to its default.
	SetDefault,
}

impl ReferentialAction {
	/// The `pg_constraint.confdeltype` code of the action.
	pub const fn pg_code(self) -> char {
		match self {
			Self::NoAction => 'a',
			Self::Restrict => 'r',
			Self::Cascade => 'c',
			Self::SetNull => 'n',
			Self::SetDefault => 'd',
		}
	}

	/// The action whose [`Self::pg_code`] is `code`.
	pub fn of_pg_code(code: &str) -> Option<Self> {
		match code {
			"a" => Some(Self::NoAction),
			"r" => Some(Self::Restrict),
			"c" => Some(Self::Cascade),
			"n" => Some(Self::SetNull),
			"d" => Some(Self::SetDefault),
			_ => None,
		}
	}

	/// The action as `pg_get_constraintdef` words it.
	pub const fn sql(self) -> &'static str {
		match self {
			Self::NoAction => "NO ACTION",
			Self::Restrict => "RESTRICT",
			Self::Cascade => "CASCADE",
			Self::SetNull => "SET NULL",
			Self::SetDefault => "SET DEFAULT",
		}
	}

	/// The action the `ON DELETE` strategy of the `REFERENCE` of the column `column` carries out.
	/// A `THEN` that is the strategy of `SET DEFAULT` for that column
	/// ([`crate::set_default`]) is that action; any other `THEN`, a block a user wrote included,
	/// and `IGNORE`, are no action a foreign key has and list as `NO ACTION`.
	pub fn of_strategy(
		strategy: &surrealdb_expr::expr::reference::ReferenceDeleteStrategy,
		column: &str,
	) -> Self {
		use surrealdb_expr::expr::reference::ReferenceDeleteStrategy as Strategy;
		match strategy {
			Strategy::Cascade => Self::Cascade,
			Strategy::Unset => Self::SetNull,
			Strategy::Custom(_) if crate::set_default::is_strategy(strategy, column) => {
				Self::SetDefault
			}
			Strategy::Reject | Strategy::Ignore | Strategy::Custom(_) => Self::NoAction,
		}
	}
}

/// A foreign key: a column that holds record links to the primary key (`id`) of another table, or
/// a key over any columns of a table that refers to the columns of a unique key of another, which
/// is enforced by the events of [`foreign_keys`] and leaves its columns holding the values they
/// are written with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyInfo {
	/// The name the statement that defined the key gave its constraint, when it is not the
	/// default `{table}_{column}_fkey`.
	pub name: Option<String>,
	/// The referencing column; the first of `columns`.
	pub column: String,
	/// Every referencing column, in the order the key names them.
	pub columns: Vec<String>,
	/// The referenced table.
	pub target_table: String,
	/// The referenced columns, in the order the key names them. Empty for a record link, which
	/// refers to the `id` of the target.
	pub target_columns: Vec<String>,
	/// What deleting the referenced row does to this one.
	pub on_delete: ReferentialAction,
	/// What changing the referenced key does to this one. A record link refers to an `id`, which
	/// never changes: `NO ACTION`.
	pub on_update: ReferentialAction,
	/// Whether the foreign key is declared `DEFERRABLE`.
	pub deferrable: bool,
	/// Whether the foreign key is declared `INITIALLY DEFERRED`.
	pub initially_deferred: bool,
}

impl ForeignKeyInfo {
	/// The key of the column `column`, a record link to the `id` of `target_table`.
	pub fn link(
		name: Option<String>,
		column: impl Into<String>,
		target_table: impl Into<String>,
		on_delete: ReferentialAction,
	) -> Self {
		let column = column.into();
		Self {
			name,
			columns: vec![column.clone()],
			column,
			target_table: target_table.into(),
			target_columns: Vec::new(),
			on_delete,
			on_update: ReferentialAction::NoAction,
			deferrable: false,
			initially_deferred: false,
		}
	}

	/// Attach `DEFERRABLE` / `INITIALLY DEFERRED` timing attributes to this foreign key.
	pub fn with_timing(mut self, deferrable: bool, initially_deferred: bool) -> Self {
		self.deferrable = deferrable;
		self.initially_deferred = initially_deferred;
		self
	}

	/// Whether the key is enforced by events over columns that hold plain values, rather than
	/// being a record link.
	pub fn is_emulated(&self) -> bool {
		!self.target_columns.is_empty()
	}

	/// The referenced columns: those the key names, or the `id` of a record link.
	pub fn referenced_columns(&self) -> Vec<&str> {
		if self.target_columns.is_empty() {
			vec!["id"]
		} else {
			self.target_columns.iter().map(String::as_str).collect()
		}
	}

	/// Whether the key holds the column `column`.
	pub fn holds_column(&self, column: &str) -> bool {
		self.columns.iter().any(|held| held == column)
	}

	/// The name the listings of constraints give the key, of a key of the table `table`.
	pub fn constraint_name(&self, table: &str) -> String {
		self.name.clone().unwrap_or_else(|| {
			if self.columns.len() <= 1 {
				format!("{table}_{}_fkey", self.column)
			} else {
				format!("{table}_{}_fkey", self.columns.join("_"))
			}
		})
	}
}

/// What a relation of the database is, as `DROP` and `REFRESH` tell relations apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKind {
	/// A table that is not a view.
	Table,
	/// A view that a `CREATE VIEW` defines, or that `DEFINE TABLE ... AS SELECT` does.
	View,
	/// The table that a `CREATE MATERIALIZED VIEW` defines, which a row of the metadata table says
	/// ([`metadata::Row::MaterializedView`]).
	MaterializedView,
}

/// What a catalog says of a relation it is asked for by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relation {
	/// The relation exists and is of this kind.
	Is(RelationKind),
	/// The catalog lists tables and the relation is none of them.
	Absent,
	/// The catalog does not say: it lists no table, because the session may not view definitions,
	/// because it only records what it is asked, or because the database holds none.
	Unknown,
}

/// Authenticated SQL principal used for ACL evaluation, `has_table_privilege` /
/// `has_column_privilege`, and row-level security enforcement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlPrincipal {
	/// Effective SQL username / role name (`current_user`).
	pub user: String,
	/// Whether this principal is an owner / superuser (`Role::Owner` without a lowered `SET ROLE`,
	/// or anonymous when server auth is disabled).
	pub is_owner: bool,
	/// Whether this principal holds SurrealDB Editor-level write capability (before SQL ACLs).
	pub is_editor: bool,
	/// Whether this principal holds SurrealDB Viewer-level read capability (before SQL ACLs).
	pub is_viewer: bool,
	/// Whether datastore authentication is enabled.
	pub auth_enabled: bool,
}

impl SqlPrincipal {
	/// Whether this principal matches a policy/grant role entry (`PUBLIC`, `CURRENT_USER`, or
	/// case-insensitive username match).
	pub fn matches_role(&self, role: &str) -> bool {
		role.eq_ignore_ascii_case("PUBLIC") || role.eq_ignore_ascii_case(&self.user)
	}
}

/// Persisted SQL table and column privileges granted to one grantee (`['grant', table, grantee]`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableGrantInfo {
	/// Lowercased grantee name (`"public"` or username/role).
	pub grantee: String,
	/// Uppercase table-level privilege names (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`,
	/// `REFERENCES`, `TRIGGER`, `ALL`).
	pub privileges: Vec<String>,
	/// Column-level privilege strings formatted as `PRIV:column` (e.g. `SELECT:email`).
	pub column_privileges: Vec<String>,
}

/// One PostgreSQL row-level security policy (`['policy', table, name]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsPolicyInfo {
	pub name: String,
	pub permissive: bool,
	pub command: String,
	pub roles: Vec<String>,
	pub using_expr: Option<String>,
	pub check_expr: Option<String>,
}

/// Metadata for one PostgreSQL role registered via `CREATE ROLE` / `ALTER ROLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleInfo {
	pub name: String,
	pub superuser: bool,
	pub inherit: bool,
	pub create_role: bool,
	pub create_db: bool,
	pub can_login: bool,
	pub replication: bool,
	pub bypass_rls: bool,
	pub conn_limit: i64,
}

/// Persisted SQL view definition (`Row::SqlView`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlViewInfo {
	/// Dialect that created the view (`"pgsql"` or `"mysql"`).
	pub dialect: String,
	/// SQL `SELECT` query text of the view.
	pub sql: String,
	/// Explicit or inferred output column names.
	pub columns: Vec<String>,
	/// Engine table names referenced by the view.
	pub sources: Vec<String>,
	/// When `true`, the view is backed by a placeholder table and expanded as a subquery on read;
	/// when `false`, the view is a native SurrealDB table view and `sql` supplies
	/// `VIEW_DEFINITION`.
	pub virtual_view: bool,
}

/// The name of the call that carries the bounds and the increment of the bounded sequences to the
/// lowering of `nextval`, `currval` and `setval`, as their last argument.
pub(crate) const SEQUENCE_BOUNDS_FN: &str = "__sql_sequence_bounds";

/// Persisted standalone PostgreSQL sequence metadata (`Row::SequenceMeta`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceInfo {
	/// Engine sequence name (unqualified for `public`, `schema.name` otherwise).
	pub name: String,
	/// Schema name (`"public"` or user schema).
	pub schema: String,
	/// SQL integer type name (`"bigint"`, `"integer"`, `"smallint"`).
	pub data_type: String,
	pub start: i64,
	pub increment: i64,
	pub min_value: i64,
	pub max_value: i64,
	pub cache: i64,
	pub cycle: bool,
}

impl SequenceInfo {
	/// Whether the values of the sequence are not the engine sequence's own: bounded below
	/// `bigint`'s range from 1, wrapping, or counting down, whose values the engine counts up in
	/// reverse (`lower::ddl::user_sequence`).
	pub fn is_bounded(&self) -> bool {
		self.min_value != 1 || self.max_value != i64::MAX || self.cycle || self.descends()
	}

	/// Whether the sequence counts down: its `INCREMENT` is negative.
	pub fn descends(&self) -> bool {
		self.increment < 0
	}

	/// Whether the sequence is bounded by a `MINVALUE`, a `MAXVALUE` or `CYCLE` of its own, and
	/// not only by the range of its `AS` type, or counts down: a bare draw of the engine sequence,
	/// as a column `DEFAULT` makes, would not follow it.
	pub fn has_explicit_bounds(&self) -> bool {
		let type_max = match self.data_type.as_str() {
			"smallint" => i64::from(i16::MAX),
			"integer" => i64::from(i32::MAX),
			_ => i64::MAX,
		};
		self.min_value != 1 || self.max_value != type_max || self.cycle || self.descends()
	}
}

/// Persisted PostgreSQL index catalog properties (`Row::IndexMeta`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexMetaInfo {
	/// Access method (`"btree"`, `"hash"`, `"gin"`, `"gist"`, `"brin"`, `"spgist"`, `"hnsw"`).
	pub method: String,
	/// Storage parameter strings (`["fillfactor=70", ...]`).
	pub options: Vec<String>,
	/// Per-key PostgreSQL `indoption` bitmasks (`1` = DESC, `2` = NULLS FIRST).
	pub column_options: Vec<i64>,
	/// Per-key operator class names (empty string for default).
	pub opclasses: Vec<String>,
	/// Per-key original SQL expression texts (empty string for plain columns).
	pub key_sql: Vec<String>,
	/// Original SQL `WHERE` predicate text, if partial.
	pub where_sql: Option<String>,
	/// Whether this unique index backs a SQL `UNIQUE` constraint (`pg_constraint.contype = 'u'`).
	pub is_unique_constraint: bool,
}

/// Complete SQL ACL & RLS security configuration of a single table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableSecurityInfo {
	pub rls_enabled: bool,
	pub rls_forced: bool,
	pub acl_enforced: bool,
	pub grants: Vec<TableGrantInfo>,
	pub policies: Vec<RlsPolicyInfo>,
}

impl TableSecurityInfo {
	/// Format PostgreSQL `pg_class.relacl` text array representation, or `None` when no explicit
	/// grants exist.
	pub fn format_pg_acl(&self) -> Option<String> {
		if self.grants.is_empty() {
			return None;
		}
		let mut items = Vec::new();
		for g in &self.grants {
			let mut codes = String::new();
			let has = |p: &str| {
				g.privileges
					.iter()
					.any(|x| x.eq_ignore_ascii_case("ALL") || x.eq_ignore_ascii_case(p))
			};
			if has("INSERT") {
				codes.push('a');
			}
			if has("SELECT") {
				codes.push('r');
			}
			if has("UPDATE") {
				codes.push('w');
			}
			if has("DELETE") {
				codes.push('d');
			}
			if has("TRUNCATE") {
				codes.push('D');
			}
			if has("REFERENCES") {
				codes.push('x');
			}
			if has("TRIGGER") {
				codes.push('t');
			}
			if !codes.is_empty() {
				let grantee = if g.grantee.eq_ignore_ascii_case("public") {
					""
				} else {
					g.grantee.as_str()
				};
				items.push(format!("{grantee}={codes}/root"));
			}
		}
		if items.is_empty() {
			None
		} else {
			Some(format!("{{{}}}", items.join(",")))
		}
	}

	/// Check whether `user` (with `is_owner`) holds table-level privilege `priv_name` (uppercase).
	/// When `acl_enforced` is false, non-owners fall back to SurrealDB role defaults (`is_editor` /
	/// `is_viewer`); when `acl_enforced` is true, an explicit matching grant (to `user` or
	/// `PUBLIC`) is required.
	pub fn user_has_table_privilege(
		&self,
		user: &str,
		is_owner: bool,
		is_editor: bool,
		is_viewer: bool,
		priv_name: &str,
	) -> bool {
		if is_owner {
			return true;
		}
		let wanted = priv_name.trim().to_ascii_uppercase();
		if !self.acl_enforced {
			return match wanted.as_str() {
				"SELECT" => is_viewer || is_editor,
				"INSERT" | "UPDATE" | "DELETE" | "TRUNCATE" | "REFERENCES" | "TRIGGER" => is_editor,
				_ => false,
			};
		}
		self.grants.iter().any(|g| {
			(g.grantee.eq_ignore_ascii_case("public") || g.grantee.eq_ignore_ascii_case(user))
				&& g.privileges
					.iter()
					.any(|p| p.eq_ignore_ascii_case("ALL") || p.eq_ignore_ascii_case(&wanted))
		})
	}

	/// Check whether `user` holds privilege `priv_name` on `column` (either via a table-level
	/// grant or a column-level grant `PRIV:column`).
	pub fn user_has_column_privilege(
		&self,
		user: &str,
		is_owner: bool,
		is_editor: bool,
		is_viewer: bool,
		column: &str,
		priv_name: &str,
	) -> bool {
		if self.user_has_table_privilege(user, is_owner, is_editor, is_viewer, priv_name) {
			return true;
		}
		if !self.acl_enforced {
			return false;
		}
		let wanted = priv_name.trim().to_ascii_uppercase();
		let col_target = format!("{wanted}:{}", column.to_ascii_lowercase());
		let all_target = format!("ALL:{}", column.to_ascii_lowercase());
		self.grants.iter().any(|g| {
			(g.grantee.eq_ignore_ascii_case("public") || g.grantee.eq_ignore_ascii_case(user))
				&& g.column_privileges.iter().any(|cp| {
					cp.eq_ignore_ascii_case(&col_target) || cp.eq_ignore_ascii_case(&all_target)
				})
		})
	}
}

/// Metadata about a table or view schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
	/// Table name.
	pub name: String,
	/// Optional schema namespace (e.g. `public`).
	pub schema: Option<String>,
	/// Ordered list of columns.
	pub columns: Vec<ColumnInfo>,
	/// The indexes the system views list for the table.
	pub indexes: Vec<IndexInfo>,
	/// The exclusion constraints of the table, each enforced by the index of the same name in
	/// `indexes`.
	pub exclusions: Vec<exclusions::ExclusionInfo>,
	/// The columns that reference another table, listed as foreign keys.
	pub foreign_keys: Vec<ForeignKeyInfo>,
	/// The `CHECK` constraints of the table, in the order of their names.
	pub checks: Vec<CheckInfo>,
	/// Whether `columns` is every column the table has, so that a name outside it is an error.
	/// A table whose list is a subset of what a client may read (a system catalog table) or that
	/// declares no columns (a schemaless table) is not closed.
	pub closed: bool,
	/// The indexes the system views do not list: full-text, vector, count and spatial indexes, and
	/// those over a computed or nested path. `DROP INDEX` finds them by name, and a cascading
	/// drop of a type removes the ones that read a column it drops.
	pub unlisted_indexes: Vec<UnlistedIndex>,
	/// The tables a view or a materialized view reads, empty for a table that is neither. A table
	/// cannot be removed while a view reads it.
	pub view_over: Vec<String>,
	/// What the view reads of the rows of the tables in `view_over`; `None` for a table that is
	/// not a view, and for a catalog that does not say.
	pub view_reads: Option<ViewReads>,
	/// Whether the table is the one that a `CREATE MATERIALIZED VIEW` defined.
	pub materialized: bool,
	/// The comment of the table, which `obj_description` and `pg_description` answer.
	pub comment: Option<String>,
	/// The SQL column name whose values are stored directly in SurrealDB's record `id`, when that
	/// column is not literally named `id`.
	pub record_id_column: Option<String>,
	/// Row-level security and SQL ACL metadata for this table (`__sql_metadata` `rls`/`grant`/
	/// `policy` rows).
	pub security: TableSecurityInfo,
	/// Stored SQL view metadata (`Row::SqlView`), when this relation is a SQL view.
	pub sql_view: Option<SqlViewInfo>,
	/// Stored SQL query text of a materialized view (`Row::MaterializedView.sql`), if any.
	pub materialized_sql: Option<String>,
	/// Stored PostgreSQL index properties (`Row::IndexMeta`), keyed by index name.
	pub index_meta: std::collections::BTreeMap<String, IndexMetaInfo>,
	/// Explicit primary-key constraint name (`CONSTRAINT "name" PRIMARY KEY (...)`), if given.
	pub primary_key_name: Option<String>,
	/// MySQL `FULLTEXT` indexes on this table, for `INFORMATION_SCHEMA.STATISTICS`.
	pub fulltext_indexes: Vec<FulltextIndexInfo>,
	/// MySQL `SPATIAL` indexes on this table, for `INFORMATION_SCHEMA.STATISTICS` and `SHOW CREATE
	/// TABLE`.
	pub spatial_indexes: Vec<SpatialIndexInfo>,
}

impl TableSchema {
	pub fn new(name: impl Into<String>, columns: Vec<ColumnInfo>) -> Self {
		Self {
			name: name.into(),
			schema: None,
			columns,
			indexes: Vec::new(),
			exclusions: Vec::new(),
			foreign_keys: Vec::new(),
			checks: Vec::new(),
			closed: false,
			unlisted_indexes: Vec::new(),
			view_over: Vec::new(),
			view_reads: None,
			materialized: false,
			comment: None,
			record_id_column: None,
			security: TableSecurityInfo::default(),
			sql_view: None,
			materialized_sql: None,
			index_meta: std::collections::BTreeMap::new(),
			primary_key_name: None,
			fulltext_indexes: Vec::new(),
			spatial_indexes: Vec::new(),
		}
	}

	/// Attach MySQL `FULLTEXT` indexes to this table schema.
	pub fn with_fulltext_indexes(mut self, fulltext_indexes: Vec<FulltextIndexInfo>) -> Self {
		self.fulltext_indexes = fulltext_indexes;
		self
	}

	/// Attach MySQL `SPATIAL` indexes to this table schema.
	pub fn with_spatial_indexes(mut self, spatial_indexes: Vec<SpatialIndexInfo>) -> Self {
		self.spatial_indexes = spatial_indexes;
		self
	}

	/// Attach SQL view metadata to this relation.
	pub fn with_sql_view(mut self, view: SqlViewInfo) -> Self {
		self.sql_view = Some(view);
		self
	}

	/// Attach the SQL definition of a materialized view.
	pub fn with_materialized_sql(mut self, sql: impl Into<String>) -> Self {
		self.materialized_sql = Some(sql.into());
		self
	}

	/// Attach persisted PostgreSQL index metadata keyed by index name.
	pub fn with_index_meta(
		mut self,
		index_meta: std::collections::BTreeMap<String, IndexMetaInfo>,
	) -> Self {
		self.index_meta = index_meta;
		self
	}

	/// Attach an explicit primary-key constraint name.
	pub fn with_primary_key_name(mut self, name: impl Into<String>) -> Self {
		self.primary_key_name = Some(name.into());
		self
	}

	/// Attach SQL ACL and row-level security metadata to this table schema.
	pub fn with_security(mut self, security: TableSecurityInfo) -> Self {
		self.security = security;
		self
	}

	/// This table, storing the SQL primary-key column `column` in SurrealDB's record `id`.
	pub fn with_record_id_column(mut self, column: impl Into<String>) -> Self {
		self.record_id_column = Some(column.into());
		self
	}

	/// This table, carrying the comment `comment`.
	pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
		self.comment = Some(comment.into());
		self
	}

	pub fn with_view_over(mut self, tables: Vec<String>) -> Self {
		self.view_over = tables;
		self
	}

	/// This view, reading `reads` of the rows of the tables it reads.
	pub fn with_view_reads(mut self, reads: ViewReads) -> Self {
		self.view_reads = Some(reads);
		self
	}

	/// Declare the table the one that a `CREATE MATERIALIZED VIEW` defined.
	pub fn as_materialized(mut self) -> Self {
		self.materialized = true;
		self
	}

	/// What the relation is: a materialized view when it was declared one, otherwise a view when
	/// it reads tables.
	pub fn kind(&self) -> RelationKind {
		if self.materialized {
			RelationKind::MaterializedView
		} else if !self.view_over.is_empty() || self.sql_view.is_some() {
			RelationKind::View
		} else {
			RelationKind::Table
		}
	}

	pub fn with_indexes(mut self, indexes: Vec<IndexInfo>) -> Self {
		self.indexes = indexes;
		self
	}

	/// This table, carrying the exclusion constraints `exclusions`.
	pub fn with_exclusions(mut self, exclusions: Vec<exclusions::ExclusionInfo>) -> Self {
		self.exclusions = exclusions;
		self
	}

	pub fn with_foreign_keys(mut self, foreign_keys: Vec<ForeignKeyInfo>) -> Self {
		self.foreign_keys = foreign_keys;
		self
	}

	/// This table, carrying the `CHECK` constraints `checks`.
	pub fn with_checks(mut self, checks: Vec<CheckInfo>) -> Self {
		self.checks = checks;
		self
	}

	/// Declare `columns` to be every column the table has.
	pub fn as_closed(mut self) -> Self {
		self.closed = true;
		self
	}

	/// This table, carrying the indexes `indexes` that the system views do not list.
	pub fn with_unlisted_indexes(mut self, indexes: Vec<UnlistedIndex>) -> Self {
		self.unlisted_indexes = indexes;
		self
	}

	pub fn with_schema(mut self, schema: impl Into<String>) -> Self {
		self.schema = Some(schema.into());
		self
	}

	/// Find a column by case-insensitive or exact name.
	pub fn find_column(&self, name: &str, case_insensitive: bool) -> Option<&ColumnInfo> {
		if case_insensitive {
			self.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name))
		} else {
			self.columns.iter().find(|c| c.name == name)
		}
	}

	/// Get column names in ordinal order.
	pub fn column_names(&self) -> Vec<String> {
		self.columns.iter().map(|c| c.name.clone()).collect()
	}
}

pub mod checks;
pub mod foreign_keys;
pub mod materialized;
pub mod metadata;
pub mod mysql_info;
pub mod relations;
pub mod staged;
pub mod system;

pub use checks::CheckInfo;
pub use materialized::{MaterializedViewInfo, refresh_function_name};

/// The assertion of a column, as far as a statement that changes the column's type needs to read
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnAssert {
	/// The column has no assertion.
	None,
	/// The assertion is the `NOT NULL` one the SQL DDL defines (`$value != NONE`).
	NotNull,
	/// Any other assertion, written in SurrealQL.
	Other,
}

/// How a column is declared: what `ALTER TABLE` must know to give the column a new type.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnShape {
	/// The declared type, `None` for a column that declares none.
	pub kind: Option<Kind>,
	/// The assertion of the column.
	pub assert: ColumnAssert,
	/// Whether the column has a `DEFAULT`.
	pub has_default: bool,
	/// The expression of the `DEFAULT`, when the column has one that can be written again on
	/// another definition of the column: it reads no other field of the row. A column with a
	/// default that cannot be restated has `has_default` and no expression.
	pub default: Option<Expr>,
	/// The fractional digits of the column's `ON UPDATE CURRENT_TIMESTAMP` attribute, when it has
	/// one (see [`crate::on_update`]).
	pub on_update: Option<u8>,
	/// Whether the field definition currently carries a `REFERENCE` clause.
	pub has_reference: bool,
}

impl ColumnShape {
	/// The shape of a column declared as `kind` with `assert` and a `DEFAULT` when `has_default`.
	pub fn new(kind: Option<Kind>, assert: Option<&Expr>, has_default: bool) -> Self {
		let assert = match assert {
			None => ColumnAssert::None,
			Some(expr) if crate::lower::ddl::is_not_null_assertion(expr) => ColumnAssert::NotNull,
			Some(_) => ColumnAssert::Other,
		};
		Self {
			kind,
			assert,
			has_default,
			default: None,
			on_update: None,
			has_reference: false,
		}
	}

	/// The shape with the `ON UPDATE CURRENT_TIMESTAMP` attribute of `precision` digits.
	pub fn with_on_update(mut self, precision: u8) -> Self {
		self.on_update = Some(precision);
		self
	}

	/// The shape with the `REFERENCE` clause presence flag set.
	pub fn with_reference(mut self, has_reference: bool) -> Self {
		self.has_reference = has_reference;
		self
	}

	/// The shape with the `DEFAULT` expression `default`, which the column then has.
	pub fn with_default(mut self, default: Expr) -> Self {
		self.has_default = true;
		self.default = Some(default);
		self
	}
}

/// The table that a field of this type holds links to, when the type names exactly one table and
/// admits nothing but a link besides `NONE` and `NULL`: `record<t>`, `option<record<t>>` and
/// `record<t> | none`.
pub fn link_target(kind: &Kind) -> Option<&str> {
	match kind {
		Kind::Record(tables) => match tables.as_slice() {
			[table] => Some(table.as_str()),
			_ => None,
		},
		Kind::Either(kinds) => {
			let mut target = None;
			for kind in kinds {
				if matches!(kind, Kind::None | Kind::Null) {
					continue;
				}
				if target.is_some() {
					return None;
				}
				target = Some(link_target(kind)?);
			}
			target
		}
		Kind::Any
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
		| Kind::Geometry(_)
		| Kind::Set(..)
		| Kind::Array(..)
		| Kind::Function(..)
		| Kind::Range
		| Kind::Literal(_)
		| Kind::File(_)
		| Kind::Enum(_)
		| Kind::Named(_) => None,
	}
}

/// The `information_schema.columns.data_type` of a column declared as `kind` where it has one
/// wire type: `None` for a type with no single one (a record link, a mixed union, `any`).
/// Optionality does not change it, and an array is its element's name followed by `[]`.
pub(crate) fn kind_type_name(kind: &Kind) -> Option<String> {
	let name = match kind {
		Kind::Bool => "boolean",
		Kind::Bytes => "bytea",
		Kind::Datetime => "timestamp with time zone",
		Kind::Date => "date",
		Kind::Time => "time without time zone",
		Kind::Timestamp => "timestamp without time zone",
		Kind::Interval => "interval",
		Kind::Decimal | Kind::BigDecimal | Kind::U64 => "numeric",
		Kind::Duration => "interval",
		Kind::Float => "double precision",
		Kind::F16 | Kind::F32 => "real",
		Kind::Int | Kind::U32 => "bigint",
		Kind::I8 | Kind::I16 | Kind::U8 => "smallint",
		Kind::I32 | Kind::U16 => "integer",
		Kind::String => "text",
		Kind::Uuid => "uuid",
		Kind::Object => "jsonb",
		Kind::Named(_) => "USER-DEFINED",
		Kind::Enum(_) => "enum",
		// Every dimension of an array is named alike, as PostgreSQL names them.
		Kind::Array(element, _) => {
			let mut scalar = element.as_ref();
			while let Kind::Array(inner, _) = scalar {
				scalar = inner.as_ref();
			}
			return kind_type_name(scalar).map(|name| format!("{name}[]"));
		}
		Kind::Either(kinds) => {
			let mut names = kinds
				.iter()
				.filter(|kind| !matches!(kind, Kind::None | Kind::Null))
				.map(kind_type_name);
			let first = names.next()??;
			return names.all(|name| name.as_deref() == Some(first.as_str())).then_some(first);
		}
		Kind::Any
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
		| Kind::File(_) => return None,
	};
	Some(name.to_owned())
}

/// Whether a column of `kind` can hold `NONE`.
pub fn kind_admits_none(kind: &Kind) -> bool {
	if let Kind::Either(kinds) = kind {
		kinds.iter().any(kind_admits_none)
	} else {
		matches!(kind, Kind::Any | Kind::None)
	}
}

/// How a column holds the labels of an enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnumShape {
	/// One label (`enum<..>`, optionally `NONE`).
	Scalar,
	/// A set of labels (`set<enum<..>>`), which MySQL `SET` columns are.
	Set,
	/// A list of labels (`array<enum<..>>`).
	Array,
}

/// The enum whose labels a column holds: a type of the database whose body is a union of labels,
/// by name, or a column-scoped enum, its labels inline.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EnumRef {
	/// A type of the database whose body is a union of labels.
	Named(String),
	/// A column-scoped enum, its labels in declaration order.
	Inline(Vec<String>),
}

/// A column that holds the labels of an enum, as its declared kind says.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EnumColumn {
	/// The enum the labels belong to.
	pub reference: EnumRef,
	/// Whether the column holds one label, a set of them or a list.
	pub shape: EnumShape,
}

impl EnumColumn {
	/// The enum a field of `kind` holds labels of: the enum itself, a set or an array of it, any
	/// of them besides `NONE` and `NULL`. A named type is an enum when `is_enum` says it is one.
	/// `None` for every other kind, including a union of several enums.
	pub fn of_kind(kind: &Kind, is_enum: &dyn Fn(&str) -> bool) -> Option<Self> {
		let reference = |kind: &Kind| {
			if let Kind::Enum(labels) = kind {
				Some(EnumRef::Inline(labels.clone()))
			} else if let Kind::Named(name) = kind
				&& is_enum(name)
			{
				Some(EnumRef::Named(name.clone()))
			} else {
				None
			}
		};
		match kind {
			Kind::Enum(_) | Kind::Named(_) => Some(Self {
				reference: reference(kind)?,
				shape: EnumShape::Scalar,
			}),
			Kind::Set(element, _) | Kind::Array(element, _) => {
				let shape = if matches!(kind, Kind::Set(..)) {
					EnumShape::Set
				} else {
					EnumShape::Array
				};
				Some(Self {
					reference: reference(element)?,
					shape,
				})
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
					found = Some(Self::of_kind(kind, is_enum)?);
				}
				found
			}
			Kind::Any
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
			| Kind::Function(..)
			| Kind::Range
			| Kind::Literal(_)
			| Kind::File(_) => None,
		}
	}
}

/// A user-defined enum type: its name, its database-scoped identity, and its labels with the sort
/// key that places each in declaration order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumType {
	/// The type's name.
	pub name: String,
	/// The id the type's OID is allocated from.
	pub id: u32,
	/// The labels in declaration order.
	pub labels: Vec<EnumTypeLabel>,
}

/// A label of an [`EnumType`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumTypeLabel {
	/// The label's text.
	pub label: String,
	/// The sort key that places it in declaration order; a re-spacing rewrites it.
	pub order: u64,
	/// The identity the label keeps through a rename or a re-spacing, which its `pg_enum` OID is
	/// derived from. Labels declared together take 1, 2, ...; an added label takes one past the
	/// greatest, as the catalog does.
	pub ident: u32,
}

impl EnumType {
	/// The gap between the sort keys of labels declared together.
	const ORDER_STRIDE: u64 = 1 << 32;

	/// An enum of `labels`, declared together, with the id `id`.
	pub fn declared(name: &str, id: u32, labels: &[String]) -> Self {
		Self {
			name: name.to_owned(),
			id,
			labels: labels
				.iter()
				.zip(1..)
				.map(|(label, ident)| EnumTypeLabel {
					label: label.clone(),
					order: u64::from(ident) * Self::ORDER_STRIDE,
					ident,
				})
				.collect(),
		}
	}

	/// Places `label` before or after `anchor` (last when there is none), taking the midpoint of
	/// its neighbours' sort keys, as the catalog does. Does nothing for a label the enum holds or
	/// an anchor it does not.
	pub fn add_label(&mut self, label: &str, anchor: Option<(&str, bool)>) {
		if self.labels.iter().any(|l| l.label == label) {
			return;
		}
		let index = match anchor {
			None => self.labels.len(),
			Some((anchor, after)) => match self.labels.iter().position(|l| l.label == anchor) {
				Some(at) => at + usize::from(after),
				None => return,
			},
		};
		let ident = self.labels.iter().map(|l| l.ident).max().unwrap_or(0).saturating_add(1);
		let below = index.checked_sub(1).map(|i| self.labels[i].order).unwrap_or(0);
		let order = match self.labels.get(index) {
			Some(above) if above.order - below >= 2 => below + (above.order - below) / 2,
			Some(_) => {
				for (position, existing) in self.labels.iter_mut().enumerate() {
					existing.order = (position as u64 + 1) * Self::ORDER_STRIDE;
				}
				let below = index.checked_sub(1).map(|i| self.labels[i].order).unwrap_or(0);
				match self.labels.get(index) {
					Some(above) => below + (above.order - below) / 2,
					None => below + Self::ORDER_STRIDE,
				}
			}
			None => below + Self::ORDER_STRIDE,
		};
		self.labels.insert(
			index,
			EnumTypeLabel {
				label: label.to_owned(),
				order,
				ident,
			},
		);
	}

	/// Renames `from` to `to`, keeping its place and its identity.
	pub fn rename_label(&mut self, from: &str, to: &str) {
		if self.labels.iter().any(|l| l.label == to) {
			return;
		}
		if let Some(existing) = self.labels.iter_mut().find(|l| l.label == from) {
			to.clone_into(&mut existing.label);
		}
	}
}

/// A user-defined domain: a base type with the `NOT NULL` and `DEFAULT` a column of the domain
/// takes, and the checks every value it holds must pass.
#[derive(Debug, Clone, PartialEq)]
pub struct DomainType {
	/// The domain's name.
	pub name: String,
	/// The id the type's OID is allocated from, below [`crate::descriptor::USER_TYPE_ID_LIMIT`].
	pub id: u32,
	/// The kind of the base type. A column of the domain holds values of this kind.
	pub base: Kind,
	/// The base type as the domain declares it, in the canonical text of a PostgreSQL declared
	/// type.
	pub base_type: String,
	/// Whether a column of the domain refuses NULL.
	pub not_null: bool,
	/// The value a column of the domain takes when a write names none.
	pub default: Option<Expr>,
	/// The checks, in declaration order. Each reads the value under test as `$value`.
	pub checks: Vec<DomainCheck>,
}

/// One `CHECK` of a domain, with the name given by `CONSTRAINT`, when one was.
#[derive(Debug, Clone, PartialEq)]
pub struct DomainCheck {
	/// The constraint name, when declared.
	pub name: Option<String>,
	/// The check, as a SurrealQL expression over `$value`. It holds when it evaluates to true.
	pub check: Expr,
}

/// A user-defined composite type: its attributes in declaration order, each with its kind.
#[derive(Debug, Clone, PartialEq)]
pub struct CompositeType {
	/// The type's name.
	pub name: String,
	/// The id the type's OIDs are allocated from, below [`crate::descriptor::USER_TYPE_ID_LIMIT`].
	pub id: u32,
	/// The attributes in declaration order, with the kind each holds.
	pub fields: Vec<(String, Kind)>,
	/// The SQL type each attribute was declared with, for the attributes declared with a type the
	/// front end reads (an enum attribute is read through its kind).
	pub declared: Vec<(String, DeclaredSqlType)>,
}

impl CompositeType {
	/// The SQL type `attribute` was declared with, if it was declared with one.
	pub fn declared_type(&self, attribute: &str) -> Option<&DeclaredSqlType> {
		self.declared.iter().find(|(name, _)| name == attribute).map(|(_, declared)| declared)
	}

	/// The SQL type the values of `attribute`, of `kind`, travel as: the wire type of its
	/// declared type ([`crate::reported_type::pg_wire_type`]), or the type its kind reads as.
	pub fn attribute_sql_type(&self, attribute: &str, kind: &Kind) -> crate::SqlType {
		if let Some(sql_type) =
			self.declared_type(attribute).and_then(crate::reported_type::pg_wire_type)
		{
			return sql_type;
		}
		crate::SqlType::from_name(&kind_type_name(kind).unwrap_or_else(|| "text".to_owned()))
	}
}

/// What the PostgreSQL front end reads a type of the database as.
#[derive(Debug, Clone, PartialEq)]
pub enum UserType {
	/// A type whose body is a union of string labels.
	Enum(EnumType),
	/// A type whose body is an object literal: the shape of a composite type.
	Composite(CompositeType),
	/// Any other type, read as a domain over its body.
	Domain(DomainType),
}

impl UserType {
	/// The type `name`, with the id `id`, defined with `body`, `asserts`, `default` and
	/// `sql_type`. An enum's labels are numbered as labels declared together are.
	pub fn of_definition(
		name: &str,
		id: u32,
		body: &Kind,
		asserts: &[surrealdb_expr::expr::statements::define::TypeAssert],
		default: Option<&Expr>,
		sql_type: Option<&str>,
	) -> Self {
		use surrealdb_expr::expr::KindLiteral;
		if let Some(labels) = surrealdb_expr::expr::statements::define::union_labels(body) {
			return UserType::Enum(EnumType::declared(name, id, &labels));
		}
		if let Kind::Literal(KindLiteral::Object(fields)) = body {
			let declared = sql_type.map(composite_attributes).unwrap_or_default();
			let mut ordered: Vec<(String, Kind)> = declared
				.iter()
				.filter_map(|(attribute, _)| {
					fields.get(attribute.as_str()).map(|kind| (attribute.clone(), kind.clone()))
				})
				.collect();
			for (field, kind) in fields {
				if !ordered.iter().any(|(name, _)| name == field.as_str()) {
					ordered.push((field.as_str().to_owned(), kind.clone()));
				}
			}
			let declared = declared
				.into_iter()
				.filter_map(|(attribute, text)| {
					DeclaredSqlType::parse(crate::SqlTypeDialect::PostgreSql, &text)
						.ok()
						.map(|declared| (attribute, declared))
				})
				.collect();
			return UserType::Composite(CompositeType {
				name: name.to_owned(),
				id,
				fields: ordered,
				declared,
			});
		}
		let members = if let Kind::Either(members) = body {
			members.clone()
		} else {
			vec![body.clone()]
		};
		// A domain whose base admits NULL states `NOT NULL` as an assertion.
		let asserts_not_null =
			asserts.iter().any(|assert| crate::lower::ddl::is_not_null_assertion(&assert.check));
		let not_null = asserts_not_null
			|| !members.iter().any(|kind| matches!(kind, Kind::None | Kind::Null | Kind::Any));
		let base = Kind::either(
			members.into_iter().filter(|kind| !matches!(kind, Kind::None | Kind::Null)).collect(),
		);
		let base_type = sql_type
			.map(str::to_owned)
			.or_else(|| kind_type_name(&base))
			.unwrap_or_else(|| "text".to_owned());
		UserType::Domain(DomainType {
			name: name.to_owned(),
			id,
			base,
			base_type,
			not_null,
			// A domain stated with no default holds the NULL PostgreSQL gives an omitted column.
			default: default
				.filter(|expr| !matches!(expr, Expr::Literal(surrealdb_expr::expr::Literal::Null)))
				.cloned(),
			checks: asserts
				.iter()
				.filter(|assert| !crate::lower::ddl::is_not_null_assertion(&assert.check))
				.map(|assert| DomainCheck {
					name: assert.name.clone(),
					check: domain_check_of_assert(&assert.check),
				})
				.collect(),
		})
	}
}

/// The check a domain's `ASSERT` states: `check` of `check != false`, or the assertion itself
/// when it is not of that shape.
pub fn domain_check_of_assert(assert: &Expr) -> Expr {
	use surrealdb_expr::expr::{BinaryOperator, Literal};
	if let Expr::Binary {
		left,
		op: BinaryOperator::NotEqual,
		right,
	} = assert
		&& matches!(**right, Expr::Literal(Literal::Bool(false)))
	{
		return (**left).clone();
	}
	assert.clone()
}

/// The attributes of a composite type in declaration order, each with its declared type, read
/// from the `SQL TYPE POSTGRESQL '(attr type, …)'` its definition carries. An attribute name holds
/// no space, and a comma inside parentheses belongs to the type it is part of.
pub fn composite_attributes(sql_type: &str) -> Vec<(String, String)> {
	let Some(inner) = sql_type.trim().strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
		return Vec::new();
	};
	let mut attributes = Vec::new();
	let mut depth = 0usize;
	let mut start = 0usize;
	let mut push = |part: &str| {
		if let Some((name, ty)) = part.trim().split_once(char::is_whitespace) {
			attributes.push((name.to_owned(), ty.trim().to_owned()));
		}
	};
	for (i, c) in inner.char_indices() {
		match c {
			'(' => depth += 1,
			')' => depth = depth.saturating_sub(1),
			',' if depth == 0 => {
				push(&inner[start..i]);
				start = i + 1;
			}
			_ => {}
		}
	}
	push(&inner[start..]);
	attributes
}

/// The user-defined types that the catalog views list: enums, domains and composite types.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UserTypes {
	/// The enum types, with the sort key of each label.
	pub enums: Vec<EnumType>,
	/// The domains.
	pub domains: Vec<DomainType>,
	/// The composite types.
	pub composites: Vec<CompositeType>,
}

impl UserTypes {
	/// Every user-defined type `catalog` describes.
	pub fn of_catalog(catalog: &dyn BinderCatalog) -> Self {
		Self {
			enums: catalog.enum_types(),
			domains: catalog.domain_types(),
			composites: catalog.composite_types(),
		}
	}
}

/// Whether a column of `kind` can hold `NULL`: its type is `any`, `null`, or has a member that is.
pub fn kind_admits_null(kind: &Kind) -> bool {
	if let Kind::Either(kinds) = kind {
		kinds.iter().any(kind_admits_null)
	} else {
		matches!(kind, Kind::Any | Kind::Null)
	}
}

/// What a client said of the type of a parameter when it prepared the statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParameterType {
	/// The client left the type to the server: the parameter has the type `unknown`, and takes
	/// the type of what the statement compares it with.
	Unspecified,
	/// The client declared the type, by the OID PostgreSQL gives it.
	Declared(i32),
}

impl ParameterType {
	/// What a prepared statement's `Parse` message says of a parameter by its OID: zero leaves the
	/// type to the server.
	pub fn from_declared(oid: i32) -> Self {
		match oid {
			0 => Self::Unspecified,
			oid => Self::Declared(oid),
		}
	}

	/// The type of the parameter `$number`, counted from one, among the `declared` ones in order: a
	/// parameter past the end is left to the server.
	pub fn declared_at(declared: &[Self], number: usize) -> Self {
		number
			.checked_sub(1)
			.and_then(|position| declared.get(position))
			.copied()
			.unwrap_or(Self::Unspecified)
	}
}

/// Narrow catalog trait required by the binder to resolve table and column names.
pub trait BinderCatalog: Send + Sync {
	/// What the client declared for the type of the parameter `$number`, counted from one, when it
	/// prepared the statement the binder is analysing. A catalog answers `None` when nothing is
	/// said of the parameters (a statement lowered to run, whose parameters the statement
	/// preparing it already analysed), and the binder then makes no claim about the type of a
	/// parameter. A catalog that is asked to analyse a statement answers for every parameter.
	fn parameter_type(&self, _number: usize) -> Option<ParameterType> {
		None
	}

	/// Effective PostgreSQL type OID used when decoding the bound value of parameter `$number`
	/// (1-based) on the wire (combining client-declared and server-inferred OIDs). When `Some(114)`
	/// (`json`) or `Some(3802)` (`jsonb`), the parameter value has already been JSON-decoded on the
	/// wire and must not be JSON-decoded a second time during writes.
	fn bound_parameter_type(&self, _number: usize) -> Option<i32> {
		None
	}

	/// Look up a table schema by optional namespace and table name.
	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema>;

	/// The user-defined enum type `name`, for a column declared with it.
	fn enum_type(&self, _name: &str) -> Option<EnumType> {
		None
	}

	/// Every user-defined enum type, for the system views that list them.
	fn enum_types(&self) -> Vec<EnumType> {
		Vec::new()
	}

	/// The user-defined domain `name`, for a column declared with it.
	fn domain_type(&self, _name: &str) -> Option<DomainType> {
		None
	}

	/// The user-defined composite type `name`, for a column declared with it.
	fn composite_type(&self, _name: &str) -> Option<CompositeType> {
		None
	}

	/// Every user-defined domain, for the system views that list them.
	fn domain_types(&self) -> Vec<DomainType> {
		Vec::new()
	}

	/// Every user-defined composite type, for the system views that list them.
	fn composite_types(&self) -> Vec<CompositeType> {
		Vec::new()
	}

	/// Check if a table exists.
	fn table_exists(&self, schema: Option<&str>, name: &str) -> bool {
		self.get_table(schema, name).is_some()
	}

	/// Current active database name, if known.
	fn current_database(&self) -> Option<&str> {
		None
	}

	/// Whether the statement runs in a database that is not the connection's own, so that every
	/// table it names must be named with that database: a table named without one would be the
	/// connection's, which the statement does not run in. A MySQL statement then refuses a table
	/// named alone, a table of `information_schema`, and a function that reports the database.
	fn requires_database_qualifier(&self) -> bool {
		false
	}

	/// Whether a MySQL statement may reference tables qualified with foreign database `db`.
	fn allows_foreign_database(&self, _db: &str) -> bool {
		false
	}

	/// Internal parameter name holding pre-read rows of `(db, table)` when executing a single
	/// MySQL statement across multiple databases.
	fn foreign_rows_param(&self, _db: &str, _table: &str) -> Option<String> {
		None
	}

	/// Whether this catalog carries any cross-database foreign table row bindings.
	fn has_foreign_rows(&self) -> bool {
		false
	}

	/// The connection's active database when a cross-database write executes in another database,
	/// so `DATABASE()` and `SCHEMA()` continue to report the connection's database.
	fn connection_database(&self) -> Option<&str> {
		None
	}

	/// Whether `name` is an internal backing table (`__sql_tmp_<session>_...`) owned by the
	/// current session and therefore permitted through the reserved-table guard.
	fn allows_temp_table(&self, _name: &str) -> bool {
		false
	}

	/// Effective SQL principal of the current session, when known.
	fn current_principal(&self) -> Option<SqlPrincipal> {
		None
	}

	/// SQL ACL and row-level security metadata for `table`, when loaded by this catalog.
	fn table_security(&self, _schema: Option<&str>, table: &str) -> Option<TableSecurityInfo> {
		self.constraint_tables()
			.into_iter()
			.find(|listed| listed.name == table)
			.map(|listed| listed.security)
	}

	/// Return all user-defined table schemas in the catalog.
	fn all_tables(&self) -> Vec<TableSchema> {
		Vec::new()
	}

	/// Return all user-defined PostgreSQL schema names (excluding built-in `public`, `pg_catalog`,
	/// `information_schema`, `pg_toast`), sorted by name.
	fn schemas(&self) -> Vec<String> {
		Vec::new()
	}

	/// Return all user-defined PostgreSQL roles registered via `CREATE ROLE`, sorted by name.
	fn roles(&self) -> Vec<RoleInfo> {
		Vec::new()
	}

	/// Return all standalone user-defined PostgreSQL sequences registered via `CREATE SEQUENCE`.
	fn user_sequences(&self) -> Vec<SequenceInfo> {
		Vec::new()
	}

	/// Other accessible databases in the same namespace and their tables, exposed in
	/// `pg_database` (PostgreSQL) and `information_schema.*` (MySQL).
	fn other_databases(&self) -> Vec<(String, Vec<TableSchema>)> {
		Vec::new()
	}

	/// Return the stored SQL view definition for `(schema, table)` when it is a SQL view.
	fn sql_view(&self, schema: Option<&str>, table: &str) -> Option<SqlViewInfo> {
		self.get_table(schema, table).and_then(|t| t.sql_view)
	}

	/// Whether [`BinderCatalog::all_tables`] is the complete list of the tables of the database, so
	/// that an empty list says the database has none. A catalog that only records what a
	/// lowering asks of it, or that may not list the tables of the session's database, lists none
	/// whatever the database holds, and its silence proves nothing.
	fn lists_every_table(&self) -> bool {
		false
	}

	/// Whether the table the front ends keep their metadata rows in ([`metadata::TABLE`]) is there,
	/// when the catalog knows: a statement that removes or defines an object then removes the rows
	/// of that object without asking the database at run time. `None` is a catalog that cannot say,
	/// and the statement asks as it runs.
	fn metadata_table(&self) -> Option<bool> {
		None
	}

	/// The tables a statement resolves constraint names and serial columns against: `ALTER TABLE`
	/// constraints, `pg_get_constraintdef` and `pg_get_serial_sequence`. The same as
	/// [`BinderCatalog::all_tables`] unless the catalog says otherwise, so that a catalog that
	/// records what is asked of it can tell this question from the binder's.
	fn constraint_tables(&self) -> Vec<TableSchema> {
		self.all_tables()
	}

	/// The `ON DELETE` action of the foreign key of column `column` of table `table`, with the
	/// table named as [`BinderCatalog::constraint_tables`] names it and counting the keys that
	/// earlier statements of the request create or remove. `None` for a column that has no
	/// foreign key, and for a catalog that lists no table.
	fn foreign_key_action(
		&self,
		_schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<ReferentialAction> {
		self.constraint_tables()
			.iter()
			.find(|listed| listed.name == table)?
			.foreign_keys
			.iter()
			.find(|key| key.column == column && !key.is_emulated())
			.map(|key| key.on_delete)
	}

	/// The foreign keys of the table `table`, named as [`BinderCatalog::constraint_tables`] names
	/// it and counting the keys that earlier statements of the request create or remove, with the
	/// constraint name each was declared with. `None` for a table the catalog does not know,
	/// which includes every table of a catalog that lists no table.
	fn foreign_keys(&self, _schema: Option<&str>, table: &str) -> Option<Vec<ForeignKeyInfo>> {
		self.constraint_tables()
			.into_iter()
			.find(|listed| listed.name == table)
			.map(|listed| listed.foreign_keys)
	}

	/// Whether an index of the table `table`, named as [`BinderCatalog::constraint_tables`]
	/// names it, reads the column `column`, counting the indexes that earlier statements of the
	/// request create.
	fn column_indexed(&self, _schema: Option<&str>, table: &str, column: &str) -> bool {
		self.constraint_tables().iter().any(|listed| {
			listed.name == table
				&& listed
					.indexes
					.iter()
					.any(|index| index.columns.iter().any(|read| read == column))
		})
	}

	/// The index `name` of the table `table`, named as [`BinderCatalog::constraint_tables`] names
	/// it, counting the indexes that earlier statements of the request create or remove. `None`
	/// for an index the catalog does not list, and for a catalog that lists no table.
	fn named_index(&self, table: &str, name: &str) -> Option<IndexInfo> {
		self.constraint_tables()
			.into_iter()
			.find(|listed| listed.name == table)?
			.indexes
			.into_iter()
			.find(|index| index.name == name)
	}

	/// What the catalog says of the table `table`, the name it is stored by, which a name outside
	/// the `public` schema spells with its schema (`schema.name`). Answered from
	/// [`BinderCatalog::constraint_tables`], so that a catalog that records what is asked of it
	/// lists the tables for the lowering that follows.
	fn relation(&self, table: &str) -> Relation {
		let listed = self.constraint_tables();
		if listed.is_empty() {
			return Relation::Unknown;
		}
		match listed.iter().find(|listed| listed.name == table) {
			Some(found) => Relation::Is(found.kind()),
			None => Relation::Absent,
		}
	}

	/// Whether table `table` is a `SCHEMAFULL` table, not a view, that defines no `id` field, so
	/// that a row written without an `id` is given a key the engine generates, which is random.
	/// `false` for a table the catalog does not describe, and for one it does not say so of. The
	/// table is named as the lowering names it and compared exactly.
	fn generates_key(&self, _schema: Option<&str>, _table: &str) -> bool {
		false
	}

	/// Every column of `table` whose type is declared, in no particular order. A schemaless
	/// table may declare only some of its columns, so this is not the table's column list.
	fn declared_column_types(
		&self,
		_schema: Option<&str>,
		_table: &str,
	) -> Vec<(String, crate::SqlType)> {
		Vec::new()
	}

	/// The SQL type column `column` of table `table` is declared with (`SQL TYPE`), which the wire
	/// reports for the column in place of the type its kind maps to. `None` for a column declared
	/// without one, and for a table or column the catalog does not describe. Answered from the
	/// column's description in [`BinderCatalog::get_table`] by default.
	fn column_sql_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<DeclaredSqlType> {
		self.get_table(schema, table)
			.and_then(|table| table.find_column(column, false).and_then(|c| c.declared.clone()))
	}

	/// Every column of `table` declared with a SQL type, in no particular order. As for
	/// [`BinderCatalog::declared_column_types`], this is not the table's column list.
	fn declared_sql_types(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, DeclaredSqlType)> {
		self.get_table(schema, table)
			.map(|table| {
				table
					.columns
					.into_iter()
					.filter_map(|column| column.declared.map(|declared| (column.name, declared)))
					.collect()
			})
			.unwrap_or_default()
	}

	/// The declared type of column `column` of table `table` when a text value written to it is
	/// read as that type: the integer, float, `numeric`, boolean, timestamp, `uuid` and `json`
	/// types. [`crate::SqlType::Unknown`] for every other column, and for a column the catalog does
	/// not describe.
	///
	/// The table and the column are named as the lowering names them, and are compared exactly.
	fn write_type(&self, _schema: Option<&str>, _table: &str, _column: &str) -> crate::SqlType {
		crate::SqlType::Unknown
	}

	/// A declared column type, independent of whether the table's columns can be enumerated.
	fn column_type(&self, schema: Option<&str>, table: &str, column: &str) -> crate::SqlType {
		self.get_table(schema, table)
			.and_then(|table| {
				table.find_column(column, false).and_then(|column| column.data_type.clone())
			})
			.map(|name| crate::SqlType::from_name(&name))
			.unwrap_or(crate::SqlType::Unknown)
	}

	/// Whether this catalog only records what a lowering asks of it and describes no table, so
	/// that its silence says nothing about the schema. A lowering asks this exactly where it would
	/// refuse a statement for what the schema lacks (a column that is not a link); on `true` it
	/// does not refuse and returns the statements it would run if the schema allowed them, and
	/// the caller lowers again against the schema.
	fn defers_schema_checks(&self) -> bool {
		false
	}

	/// Whether the session enforces foreign keys (MySQL's `foreign_key_checks`). With it off, a
	/// table that a foreign key refers to can be dropped.
	fn foreign_key_checks(&self) -> bool {
		true
	}

	/// The table that column `column` of table `table` holds record links to.
	///
	/// A column holds links to one table when its declared type names exactly that table:
	/// `record<t>`, `option<record<t>>` or `record<t> | none`. The answer is `None` for a table or
	/// a column the catalog does not describe, for a `record` of several tables or of any table,
	/// and for every other type, including a collection of links.
	///
	/// The table and the column are named as the lowering names them, which is the name of the
	/// stored field, and are compared exactly: SurrealDB field names are case-sensitive, so a field
	/// that differs from a link column only in case is not a link.
	///
	/// The binder and the write lowering ask for each column they resolve against a table (a column
	/// may be asked about more than once), never for the columns of a table as a whole, so an
	/// implementation may answer from the definition of the one column. The answer does not change
	/// what [`BinderCatalog::get_table`] returns: a table that only has link columns described is
	/// still an undescribed table.
	fn link_table(&self, _schema: Option<&str>, _table: &str, _column: &str) -> Option<String> {
		None
	}

	/// Whether the link column `column` of table `table` admits `NONE` (`option<record<t>>`, or a
	/// union with `none`), so that SQL `NULL` written to it is stored as `NONE`. A link column that
	/// does not refuses `NULL`. `false` where the catalog does not say.
	fn link_admits_none(&self, _schema: Option<&str>, _table: &str, _column: &str) -> bool {
		false
	}

	/// The enum that column `column` of table `table` holds labels of, when its declared type is
	/// an enum, or a set or an array of one. `None` for every other column and for a table or a
	/// column the catalog does not describe. The names are compared exactly, as for
	/// [`BinderCatalog::link_table`].
	fn column_enum(
		&self,
		_schema: Option<&str>,
		_table: &str,
		_column: &str,
	) -> Option<EnumColumn> {
		None
	}

	/// The user-defined composite type that column `column` of table `table` is declared with, by
	/// name, when it is one. Answered from the column's description in [`BinderCatalog::get_table`]
	/// by default.
	fn column_composite(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.get_table(schema, table)
			.and_then(|table| table.find_column(column, false).and_then(|c| c.composite.clone()))
	}

	/// The columns of table `table` that hold NULL in a row written without a value for them: the
	/// columns the table declares whose type admits NULL and that have none of a `DEFAULT`, a
	/// `VALUE` and a `COMPUTED` clause. A column left out of an `INSERT` is stored as `NONE`
	/// unless the write names it, and `NONE` and `NULL` are two values to a grouping, a
	/// `DISTINCT` and a set operation, so an `INSERT` names each of these as `NULL`.
	///
	/// Empty for a table the catalog does not describe and for one that does not declare all the
	/// columns it has, where the columns that are left out are not known. The table is named as the
	/// lowering names it and compared exactly.
	fn null_columns(&self, _schema: Option<&str>, _table: &str) -> Vec<String> {
		Vec::new()
	}

	/// The columns of table `table` in the order the table declares them in, which is the order
	/// PostgreSQL gives the values of an `INSERT` that lists no columns to: all of them, with `id`
	/// among them only where the table declares it.
	///
	/// A stored table keeps no such order (see [`TableSchema::column_names`], which lists `id`
	/// and then the other columns by name), so a catalog answers only for a table whose
	/// declaration it has seen, and `None` for every other table. The table is named as the
	/// lowering names it and compared exactly.
	fn positional_columns(&self, _schema: Option<&str>, _table: &str) -> Option<Vec<String>> {
		None
	}

	/// The columns of table `table` that take a default in a row written without a value for them,
	/// with the expression that gives it: the columns the table declares with a `DEFAULT` clause
	/// and without a `VALUE` or a `COMPUTED` one. A `REPLACE` over an existing row writes the row
	/// as a new one, so each of these is set to its default, as each of
	/// [`null_columns`](Self::null_columns) is set to `NULL`, where an `INSERT` of a new row
	/// leaves the defaults to the table.
	///
	/// Empty where [`null_columns`](Self::null_columns) is, and compared as it is.
	fn default_columns(&self, _schema: Option<&str>, _table: &str) -> Vec<(String, Expr)> {
		Vec::new()
	}

	/// How column `column` of table `table` is declared, for the statements that give a column a
	/// new type (`ALTER TABLE ... ADD FOREIGN KEY` over a scalar column). The answer is `None` for
	/// a table or column the catalog does not describe.
	///
	/// The names are compared exactly, as for [`BinderCatalog::link_table`].
	fn column_shape(
		&self,
		_schema: Option<&str>,
		_table: &str,
		_column: &str,
	) -> Option<ColumnShape> {
		None
	}

	/// The number of dimensions of column `column` of table `table` when it holds vectors
	/// (`vector(n)`, which the engine stores as `array<float, n>`), and `None` for a table or
	/// column the catalog does not describe and for every other type.
	///
	/// The table and the column are named as the lowering names them, and are compared exactly.
	fn vector_dimension(
		&self,
		_schema: Option<&str>,
		_table: &str,
		_column: &str,
	) -> Option<usize> {
		None
	}

	/// The HNSW indexes of table `table`, as the column each covers and the metric it ranks by.
	/// An index that is being removed is not one.
	fn hnsw_indexes(
		&self,
		_schema: Option<&str>,
		_table: &str,
	) -> Vec<(String, crate::vector::VectorMetric)> {
		Vec::new()
	}

	/// The `FULLTEXT` indexes of table `table`. An index that is being removed is not one.
	fn fulltext_indexes(&self, _schema: Option<&str>, _table: &str) -> Vec<FulltextIndexInfo> {
		Vec::new()
	}

	/// Identity or generated-expression metadata for column `column` of table `table`, when it is
	/// an identity or generated column.
	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<GeneratedColumn> {
		self.get_table(schema, table)
			.and_then(|table| table.find_column(column, false).and_then(|c| c.generated.clone()))
	}

	/// Declared SQL collation name for column `column` of table `table`, when it carries an
	/// explicit or non-default collation (`citext`, `und-u-ks-level1`, `utf8mb4_0900_ai_ci`, ...).
	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.get_table(schema, table).and_then(|table| {
			table
				.find_column(column, false)
				.or_else(|| table.find_column(column, true))
				.and_then(|c| c.collation.clone())
		})
	}

	/// The SQL column name stored directly in SurrealDB's record `id` for `table`, when that
	/// primary-key column is not literally named `id`.
	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		self.get_table(schema, table).and_then(|table| table.record_id_column)
	}

	/// What the client bound to the parameter `?` number `number`, counted from one, when the
	/// statement is lowered to run. A catalog answers `None` when it is not told: a search string
	/// that is a parameter is then not known, and the lowering that needs it refuses.
	fn parameter_value(&self, _number: usize) -> Option<ParameterValue> {
		None
	}
}

/// An empty or schemaless catalog.
///
/// In SurrealDB, tables can be schemaless, where columns are not predefined.
/// Returning `None` signals to the binder that column resolution should proceed
/// flexibly without failing early on non-predefined column names.
/// System catalog tables are still recognized.
#[derive(Debug, Default, Clone)]
pub struct EmptyCatalog;

impl BinderCatalog for EmptyCatalog {
	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		system::get_system_table_schema(schema, name)
	}
}

/// An in-memory catalog used for tests and static schema definitions.
#[derive(Debug, Default, Clone)]
pub struct MemoryCatalog {
	/// Whether the session does not enforce foreign keys; see
	/// [`BinderCatalog::foreign_key_checks`].
	foreign_key_checks_off: bool,
	/// Whether the catalog holds no schema and leaves a refusal that rests on one to whoever
	/// lowers the statement against the schema; see [`BinderCatalog::defers_schema_checks`].
	defers_schema_checks: bool,
	/// Whether `listed` is every table of the database; see [`BinderCatalog::lists_every_table`].
	lists_every_table: bool,
	/// Whether the table of the metadata rows is there; see [`BinderCatalog::metadata_table`].
	metadata_table: Option<bool>,
	tables: HashMap<(Option<String>, String), TableSchema>,
	/// Tables that [`BinderCatalog::all_tables`] lists in the system views and
	/// [`BinderCatalog::get_table`] does not resolve, so a statement naming one binds against it
	/// as against an undescribed table.
	listed: Vec<TableSchema>,
	/// The link columns, by (schema, table, column), and the table each holds links to. Kept apart
	/// from `tables`: describing a link column does not describe its table.
	links: HashMap<(Option<String>, String, String), String>,
	current_db: Option<String>,
	/// Whether every table is named with its database; see
	/// [`BinderCatalog::requires_database_qualifier`].
	requires_database_qualifier: bool,
	column_types: HashMap<(String, String), crate::SqlType>,
	/// How columns are declared, by (table, column).
	shapes: HashMap<(String, String), ColumnShape>,
	/// The link columns that admit `NONE`, by (table, column).
	nullable_links: std::collections::HashSet<(String, String)>,
	/// The columns that hold NULL in a row written without them, by table.
	null_columns: HashMap<String, Vec<String>>,
	/// The tables that define no `id` field; see [`BinderCatalog::generates_key`].
	generated_keys: std::collections::HashSet<String>,
	/// The columns of each table in the order it declares them in, by table; see
	/// [`BinderCatalog::positional_columns`].
	positional: HashMap<String, Vec<String>>,
	default_columns: HashMap<String, Vec<(String, Expr)>>,
	/// The dimensions of the vector columns, by (table, column).
	vectors: HashMap<(String, String), usize>,
	/// The types text is read as when written to a column, by (table, column).
	write_types: HashMap<(String, String), crate::SqlType>,
	/// The HNSW indexes, by table, as the column each covers and its metric.
	hnsw: HashMap<String, Vec<(String, crate::vector::VectorMetric)>>,
	/// The `FULLTEXT` indexes, by table.
	fulltext: HashMap<String, Vec<FulltextIndexInfo>>,
	/// What the client bound to each parameter, by position, when the statement is lowered to run.
	parameter_values: Option<Vec<Option<ParameterValue>>>,
	/// The user-defined enum types.
	enums: Vec<EnumType>,
	/// The columns that hold enum labels, by (table, column).
	enum_columns: HashMap<(String, String), EnumColumn>,
	/// The user-defined domains.
	domains: Vec<DomainType>,
	/// The user-defined composite types.
	composites: Vec<CompositeType>,
	/// The SQL types columns are declared with, by (table, column).
	sql_types: HashMap<(String, String), DeclaredSqlType>,
	/// What the client declared for each parameter, by position, when the catalog analyses a
	/// prepared statement; see [`BinderCatalog::parameter_type`].
	parameters: Option<Vec<ParameterType>>,
	/// Effective PostgreSQL OIDs used when decoding bound parameter values on the wire; see
	/// [`BinderCatalog::bound_parameter_type`].
	bound_parameters: Option<Vec<i32>>,
	/// User-defined PostgreSQL schemas (excluding built-ins like `public`).
	schemas: Vec<String>,
	/// User-defined PostgreSQL roles registered via `CREATE ROLE`.
	roles: Vec<RoleInfo>,
	/// Standalone user-defined PostgreSQL sequences registered via `CREATE SEQUENCE`.
	user_sequences: Vec<SequenceInfo>,
	/// Other accessible databases in the same namespace and their tables.
	other_databases: Vec<(String, Vec<TableSchema>)>,
	/// Stored SQL view definitions keyed by engine table name.
	sql_views: HashMap<String, SqlViewInfo>,
	/// Identity or generated-expression metadata by `(table, column)`.
	generated_columns: HashMap<(String, String), GeneratedColumn>,
	/// Declared SQL collation names by `(table, column)`.
	column_collations: HashMap<(String, String), String>,
	/// SQL primary-key column name backed by SurrealDB record `id`, by table.
	record_id_columns: HashMap<String, String>,
	/// Per-database catalogs for foreign databases referenced in a cross-database MySQL statement,
	/// keyed by lowercased database name.
	foreign_catalogs: HashMap<String, MemoryCatalog>,
	/// Internal parameter names (`__xdb_N`) holding pre-read rows for `(db_lower, table)` in a
	/// cross-database MySQL statement.
	foreign_rows: HashMap<(String, String), String>,
	/// Connection's active database when a cross-database write executes inside another database.
	connection_db: Option<String>,
	/// Per-session backing table prefix (`__sql_tmp_<session>_`) permitted by this catalog.
	temp_table_prefix: Option<String>,
	/// Effective SQL principal for ACL / privilege checks.
	principal: Option<SqlPrincipal>,
	/// Per-table SQL ACL and RLS metadata keyed by table name.
	table_security: HashMap<String, TableSecurityInfo>,
}

impl MemoryCatalog {
	/// Analyse a statement whose parameters the client declared with `oids`, in order: an OID of
	/// zero leaves the type to the server, and a parameter past the end is left to it too.
	pub fn set_parameter_types(&mut self, oids: &[i32]) {
		self.parameters = Some(oids.iter().copied().map(ParameterType::from_declared).collect());
	}

	/// Record the effective PostgreSQL OIDs used to decode bound parameter values on the wire.
	pub fn set_bound_parameter_types(&mut self, oids: &[i32]) {
		self.bound_parameters = Some(oids.to_vec());
	}

	/// Run a statement whose parameters the client bound to `values`, in order; see
	/// [`BinderCatalog::parameter_value`].
	pub fn set_parameter_values(&mut self, values: &[Option<ParameterValue>]) {
		self.parameter_values = Some(values.to_vec());
	}

	/// Declare that table `table` has the `FULLTEXT` index `index`; see
	/// [`BinderCatalog::fulltext_indexes`].
	pub fn add_fulltext_index(&mut self, table: &str, index: FulltextIndexInfo) -> &mut Self {
		self.fulltext.entry(table.to_owned()).or_default().push(index);
		self
	}

	/// The catalog of a statement whose parameters the client declared with `oids`; see
	/// [`Self::set_parameter_types`].
	pub fn with_parameter_types(mut self, oids: &[i32]) -> Self {
		self.set_parameter_types(oids);
		self
	}

	/// Clear any declared parameter OIDs so [`BinderCatalog::parameter_type`] returns `None`.
	pub fn without_parameter_types(mut self) -> Self {
		self.parameters = None;
		self
	}

	/// Declare identity or generated-expression metadata for `(table, column)`.
	pub fn add_generated_column(
		&mut self,
		table: &str,
		column: &str,
		generated: GeneratedColumn,
	) -> &mut Self {
		self.generated_columns.insert((table.to_owned(), column.to_owned()), generated);
		self
	}

	/// Declare a SQL collation name for `(table, column)`.
	pub fn add_column_collation(
		&mut self,
		table: &str,
		column: &str,
		collation: impl Into<String>,
	) -> &mut Self {
		self.column_collations.insert((table.to_owned(), column.to_owned()), collation.into());
		self
	}

	/// This catalog with `(table, column)` carrying SQL collation `collation`.
	pub fn with_column_collation(
		mut self,
		table: &str,
		column: &str,
		collation: impl Into<String>,
	) -> Self {
		self.add_column_collation(table, column, collation);
		self
	}

	/// Declare that `column` of `table` is stored directly in SurrealDB's record `id`.
	pub fn add_record_id_column(&mut self, table: &str, column: &str) -> &mut Self {
		self.record_id_columns.insert(table.to_owned(), column.to_owned());
		self
	}

	/// Declare that column `column` of table `table` holds the labels of an enum; see
	/// [`BinderCatalog::column_enum`].
	pub fn with_enum_column(mut self, table: &str, column: &str, held: EnumColumn) -> Self {
		self.enum_columns.insert((table.to_owned(), column.to_owned()), held);
		self
	}

	/// This catalog as one that holds no schema and defers every refusal that rests on one
	/// ([`BinderCatalog::defers_schema_checks`]): a statement is bound against it to check what
	/// does not depend on the schema.
	pub fn deferring_schema_checks(mut self) -> Self {
		self.defers_schema_checks = true;
		self
	}

	/// This catalog with the user-defined enum types `enums`.
	pub fn with_enums(mut self, enums: Vec<EnumType>) -> Self {
		self.enums = enums;
		self
	}

	/// This catalog with the user-defined domains `domains`.
	pub fn with_domains(mut self, domains: Vec<DomainType>) -> Self {
		self.domains = domains;
		self
	}

	/// This catalog with the user-defined composite types `composites`.
	pub fn with_composites(mut self, composites: Vec<CompositeType>) -> Self {
		self.composites = composites;
		self
	}

	/// This catalog with the user-defined PostgreSQL schema names `schemas`.
	pub fn with_schemas(mut self, mut schemas: Vec<String>) -> Self {
		schemas.sort();
		schemas.dedup();
		self.schemas = schemas;
		self
	}

	/// Register user-defined PostgreSQL roles exposed in `pg_roles`.
	pub fn with_roles(mut self, mut roles: Vec<RoleInfo>) -> Self {
		roles.sort_by(|a, b| a.name.cmp(&b.name));
		self.roles = roles;
		self
	}

	/// Register standalone user-defined PostgreSQL sequences exposed in `pg_sequences`.
	pub fn with_user_sequences(mut self, mut sequences: Vec<SequenceInfo>) -> Self {
		sequences.sort_by(|a, b| a.name.cmp(&b.name));
		self.user_sequences = sequences;
		self
	}

	/// Attach a stored SQL view definition for `table`.
	pub fn add_sql_view(&mut self, table: &str, view: SqlViewInfo) -> &mut Self {
		self.sql_views.insert(table.to_owned(), view);
		self
	}

	pub fn new() -> Self {
		Self {
			foreign_key_checks_off: false,
			defers_schema_checks: false,
			lists_every_table: false,
			metadata_table: None,
			parameters: None,
			bound_parameters: None,
			tables: HashMap::new(),
			listed: Vec::new(),
			links: HashMap::new(),
			current_db: None,
			requires_database_qualifier: false,
			column_types: HashMap::new(),
			shapes: HashMap::new(),
			nullable_links: std::collections::HashSet::new(),
			null_columns: HashMap::new(),
			generated_keys: std::collections::HashSet::new(),
			positional: HashMap::new(),
			default_columns: HashMap::new(),
			vectors: HashMap::new(),
			write_types: HashMap::new(),
			hnsw: HashMap::new(),
			fulltext: HashMap::new(),
			parameter_values: None,
			enums: Vec::new(),
			enum_columns: HashMap::new(),
			domains: Vec::new(),
			composites: Vec::new(),
			sql_types: HashMap::new(),
			schemas: Vec::new(),
			roles: Vec::new(),
			user_sequences: Vec::new(),
			other_databases: Vec::new(),
			sql_views: HashMap::new(),
			generated_columns: HashMap::new(),
			column_collations: HashMap::new(),
			record_id_columns: HashMap::new(),
			foreign_catalogs: HashMap::new(),
			foreign_rows: HashMap::new(),
			connection_db: None,
			temp_table_prefix: None,
			principal: None,
			table_security: HashMap::new(),
		}
	}

	/// Attach the schema catalog of a foreign database referenced by a cross-database MySQL
	/// statement.
	pub fn add_foreign_database(&mut self, db: &str, catalog: MemoryCatalog) -> &mut Self {
		self.foreign_catalogs.insert(db.to_ascii_lowercase(), catalog);
		self
	}

	/// Bind `(db, table)` to an internal query parameter holding its pre-read rows.
	pub fn add_foreign_rows_param(
		&mut self,
		db: &str,
		table: &str,
		param: impl Into<String>,
	) -> &mut Self {
		self.foreign_rows.insert((db.to_ascii_lowercase(), table.to_owned()), param.into());
		self
	}

	/// Record the connection's active database when a cross-database write executes in another
	/// database.
	pub fn set_connection_database(&mut self, db: Option<String>) {
		self.connection_db = db;
	}

	/// Permit internal temporary backing tables with `prefix` (`__sql_tmp_<session>_`) belonging
	/// to the current session.
	pub fn set_temp_table_prefix(&mut self, prefix: Option<String>) {
		self.temp_table_prefix = prefix;
	}

	/// Builder variant of [`Self::set_temp_table_prefix`].
	pub fn with_temp_table_prefix(mut self, prefix: Option<String>) -> Self {
		self.temp_table_prefix = prefix;
		self
	}

	/// Record the effective SQL principal for ACL checks and `has_*_privilege`.
	pub fn set_principal(&mut self, principal: Option<SqlPrincipal>) {
		self.principal = principal;
	}

	/// Record SQL ACL / RLS metadata for `table`.
	pub fn set_table_security(&mut self, table: impl Into<String>, security: TableSecurityInfo) {
		self.table_security.insert(table.into(), security);
	}

	fn foreign_catalog(&self, schema: Option<&str>) -> Option<&MemoryCatalog> {
		let db = schema?;
		self.foreign_catalogs.get(&db.to_ascii_lowercase())
	}

	/// Declare that column `column` of table `table` is declared with the SQL type `declared`; see
	/// [`BinderCatalog::column_sql_type`].
	pub fn with_sql_type(mut self, table: &str, column: &str, declared: DeclaredSqlType) -> Self {
		self.add_sql_type(table, column, declared);
		self
	}

	/// Declare a column's SQL type, as [`Self::with_sql_type`] does.
	pub fn add_sql_type(
		&mut self,
		table: &str,
		column: &str,
		declared: DeclaredSqlType,
	) -> &mut Self {
		self.sql_types.insert((table.to_owned(), column.to_owned()), declared);
		self
	}

	/// Describe the vector columns that `other` does, besides what this catalog describes.
	pub fn with_vectors_of(mut self, other: &MemoryCatalog) -> Self {
		self.vectors.extend(other.vectors.iter().map(|(key, count)| (key.clone(), *count)));
		self
	}

	/// Forget the HNSW indexes, as a catalog does that cannot say which indexes a request leaves.
	pub fn clear_hnsw_indexes(&mut self) {
		self.hnsw.clear();
	}

	/// Declare that the link column `column` of table `table` admits `NONE`; see
	/// [`BinderCatalog::link_admits_none`].
	pub fn with_nullable_link(mut self, table: &str, column: &str) -> Self {
		self.nullable_links.insert((table.to_owned(), column.to_owned()));
		self
	}

	pub fn add_nullable_link(&mut self, table: &str, column: &str) -> &mut Self {
		self.nullable_links.insert((table.to_owned(), column.to_owned()));
		self
	}

	/// Declare the columns of table `table` that hold NULL in a row written without them; see
	/// [`BinderCatalog::null_columns`].
	pub fn add_null_columns(&mut self, table: &str, columns: Vec<String>) -> &mut Self {
		self.null_columns.insert(table.to_owned(), columns);
		self
	}

	/// Declare that table `table` defines no `id` field; see [`BinderCatalog::generates_key`].
	pub fn add_generated_key(&mut self, table: &str) -> &mut Self {
		self.generated_keys.insert(table.to_owned());
		self
	}

	/// Declare that a table defines no `id` field, as [`Self::add_generated_key`] does.
	pub fn with_generated_key(mut self, table: &str) -> Self {
		self.add_generated_key(table);
		self
	}

	/// Declare the columns of table `table` in the order it declares them in; see
	/// [`BinderCatalog::positional_columns`].
	pub fn add_positional_columns(&mut self, table: &str, columns: Vec<String>) -> &mut Self {
		self.positional.insert(table.to_owned(), columns);
		self
	}

	/// Declare the positional columns of a table, as [`Self::add_positional_columns`] does.
	pub fn with_positional_columns(mut self, table: &str, columns: &[&str]) -> Self {
		self.add_positional_columns(
			table,
			columns.iter().map(|column| (*column).to_owned()).collect(),
		);
		self
	}

	/// Declare the NULL-holding columns of a table, as [`Self::add_null_columns`] does.
	pub fn with_null_columns(mut self, table: &str, columns: &[&str]) -> Self {
		self.add_null_columns(table, columns.iter().map(|column| (*column).to_owned()).collect());
		self
	}

	/// Declare the columns of table `table` that take a default in a row written without them,
	/// with their default expressions; see [`BinderCatalog::default_columns`].
	pub fn add_default_columns(&mut self, table: &str, columns: Vec<(String, Expr)>) -> &mut Self {
		self.default_columns.insert(table.to_owned(), columns);
		self
	}

	/// Declare the defaulted columns of a table, as [`Self::add_default_columns`] does.
	pub fn with_default_columns(mut self, table: &str, columns: &[(&str, Expr)]) -> Self {
		self.add_default_columns(
			table,
			columns
				.iter()
				.map(|(column, default)| ((*column).to_owned(), default.clone()))
				.collect(),
		);
		self
	}

	/// Declare how column `column` of table `table` is declared; see
	/// [`BinderCatalog::column_shape`].
	pub fn with_column_shape(mut self, table: &str, column: &str, shape: ColumnShape) -> Self {
		self.add_column_shape(table, column, shape);
		self
	}

	/// Declare a column's shape, as [`Self::with_column_shape`] does.
	pub fn add_column_shape(&mut self, table: &str, column: &str, shape: ColumnShape) -> &mut Self {
		self.shapes.insert((table.to_owned(), column.to_owned()), shape);
		self
	}

	/// Attach accessible sibling databases in the same namespace and their tables, for
	/// `pg_database` (PostgreSQL) and `information_schema.*` (MySQL).
	pub fn with_other_databases(mut self, other: Vec<(String, Vec<TableSchema>)>) -> Self {
		self.other_databases = other;
		self
	}

	/// Declare an HNSW index of table `table` over column `column`, ranking by `metric`.
	pub fn add_hnsw_index(
		&mut self,
		table: &str,
		column: &str,
		metric: crate::vector::VectorMetric,
	) -> &mut Self {
		self.hnsw.entry(table.to_owned()).or_default().push((column.to_owned(), metric));
		self
	}

	/// Declare that text written to column `column` of table `table` is read as `ty`.
	pub fn add_write_type(&mut self, table: &str, column: &str, ty: crate::SqlType) -> &mut Self {
		self.write_types.insert((table.to_owned(), column.to_owned()), ty);
		self
	}

	/// Declare that column `column` of table `table` holds vectors of `dimensions` dimensions.
	pub fn add_vector(&mut self, table: &str, column: &str, dimensions: usize) -> &mut Self {
		self.vectors.insert((table.to_owned(), column.to_owned()), dimensions);
		self
	}

	/// Declare a vector column, as [`Self::add_vector`] does.
	pub fn with_vector(mut self, table: &str, column: &str, dimensions: usize) -> Self {
		self.add_vector(table, column, dimensions);
		self
	}

	/// Supply a field's declared type without treating a schemaless table as a closed schema.
	pub fn with_column_type(mut self, table: &str, column: &str, ty: crate::SqlType) -> Self {
		self.add_column_type(table, column, ty);
		self
	}

	/// Supply a field's declared type, as [`Self::with_column_type`] does.
	pub fn add_column_type(&mut self, table: &str, column: &str, ty: crate::SqlType) -> &mut Self {
		self.column_types.insert((table.to_owned(), column.to_owned()), ty);
		self
	}

	/// List `tables` in the system views (`information_schema.tables`, `pg_class`, ...) without
	/// describing them to the binder: a table named in a statement stays as described, or
	/// undescribed, as it was. `tables` are every table of the database, so the catalog proves a
	/// table it does not list is not there (see [`BinderCatalog::lists_every_table`]).
	pub fn with_listed_tables(mut self, tables: Vec<TableSchema>) -> Self {
		self.listed = tables;
		self.lists_every_table = true;
		self
	}

	/// This catalog, which knows whether the table of the metadata rows is there; see
	/// [`BinderCatalog::metadata_table`].
	pub fn with_metadata_table(mut self, present: bool) -> Self {
		self.metadata_table = Some(present);
		self
	}

	/// A catalog whose session does not enforce foreign keys (MySQL's `foreign_key_checks = 0`).
	pub fn without_foreign_key_checks(mut self) -> Self {
		self.foreign_key_checks_off = true;
		self
	}

	/// Set the active database name.
	pub fn with_database(mut self, db: impl Into<String>) -> Self {
		self.current_db = Some(db.into());
		self
	}

	/// Set the active database name mutably.
	pub fn set_database(&mut self, db: Option<String>) {
		self.current_db = db;
	}

	/// Require every table to be named with its database; see
	/// [`BinderCatalog::requires_database_qualifier`].
	pub fn requiring_database_qualifier(mut self) -> Self {
		self.requires_database_qualifier = true;
		self
	}

	/// Register a table schema.
	pub fn add_table(&mut self, schema: TableSchema) {
		let key = (schema.schema.clone(), schema.name.clone());
		self.tables.insert(key, schema);
	}

	/// Declare that column `column` of the schema-less table `table` holds record links to the
	/// table `target`, whether the table is named bare or qualified. The table itself stays as
	/// described (or undescribed) as it was.
	pub fn with_link(mut self, table: &str, column: &str, target: &str) -> Self {
		self.add_link(None, table, column, target);
		self
	}

	/// Declare that column `column` of table `table` in `schema` holds record links to the table
	/// `target`.
	pub fn add_link(
		&mut self,
		schema: Option<&str>,
		table: &str,
		column: &str,
		target: &str,
	) -> &mut Self {
		self.links.insert(
			(schema.map(str::to_string), table.to_string(), column.to_string()),
			target.to_string(),
		);
		self
	}

	/// Helper to define a table quickly.
	pub fn define_table(
		&mut self,
		schema: Option<&str>,
		name: &str,
		columns: &[&str],
	) -> &mut Self {
		let cols = columns.iter().enumerate().map(|(i, &c)| ColumnInfo::new(c, i)).collect();
		let mut table = TableSchema::new(name, cols);
		if let Some(s) = schema {
			table = table.with_schema(s);
		}
		self.add_table(table);
		self
	}
}

impl BinderCatalog for MemoryCatalog {
	fn foreign_key_checks(&self) -> bool {
		!self.foreign_key_checks_off
	}

	fn lists_every_table(&self) -> bool {
		self.lists_every_table
	}

	fn metadata_table(&self) -> Option<bool> {
		self.metadata_table
	}

	fn defers_schema_checks(&self) -> bool {
		self.defers_schema_checks
	}

	fn parameter_type(&self, number: usize) -> Option<ParameterType> {
		self.parameters.as_deref().map(|declared| ParameterType::declared_at(declared, number))
	}

	fn bound_parameter_type(&self, number: usize) -> Option<i32> {
		let idx = number.checked_sub(1)?;
		self.bound_parameters.as_deref()?.get(idx).copied().filter(|&oid| oid != 0)
	}

	fn current_database(&self) -> Option<&str> {
		self.current_db.as_deref()
	}

	fn requires_database_qualifier(&self) -> bool {
		self.requires_database_qualifier
	}

	fn allows_foreign_database(&self, db: &str) -> bool {
		self.foreign_catalogs.contains_key(&db.to_ascii_lowercase())
	}

	fn foreign_rows_param(&self, db: &str, table: &str) -> Option<String> {
		self.foreign_rows.get(&(db.to_ascii_lowercase(), table.to_owned())).cloned()
	}

	fn has_foreign_rows(&self) -> bool {
		!self.foreign_rows.is_empty()
	}

	fn connection_database(&self) -> Option<&str> {
		self.connection_db.as_deref()
	}

	fn allows_temp_table(&self, name: &str) -> bool {
		self.temp_table_prefix.as_deref().is_some_and(|prefix| name.starts_with(prefix))
	}

	fn current_principal(&self) -> Option<SqlPrincipal> {
		self.principal.clone()
	}

	fn table_security(&self, schema: Option<&str>, table: &str) -> Option<TableSecurityInfo> {
		if let Some(sec) = self.table_security.get(table) {
			return Some(sec.clone());
		}
		if let Some(listed) = self.listed.iter().find(|t| t.name == table) {
			return Some(listed.security.clone());
		}
		self.tables
			.get(&(schema.map(str::to_owned), table.to_owned()))
			.or_else(|| self.tables.get(&(None, table.to_owned())))
			.map(|t| t.security.clone())
	}

	fn enum_type(&self, name: &str) -> Option<EnumType> {
		self.enums.iter().find(|e| e.name == name).cloned()
	}

	fn enum_types(&self) -> Vec<EnumType> {
		self.enums.clone()
	}

	fn domain_type(&self, name: &str) -> Option<DomainType> {
		self.domains.iter().find(|d| d.name == name).cloned()
	}

	fn composite_type(&self, name: &str) -> Option<CompositeType> {
		self.composites.iter().find(|c| c.name == name).cloned()
	}

	fn domain_types(&self) -> Vec<DomainType> {
		self.domains.clone()
	}

	fn composite_types(&self) -> Vec<CompositeType> {
		self.composites.clone()
	}

	fn schemas(&self) -> Vec<String> {
		self.schemas.clone()
	}

	fn roles(&self) -> Vec<RoleInfo> {
		self.roles.clone()
	}

	fn user_sequences(&self) -> Vec<SequenceInfo> {
		self.user_sequences.clone()
	}

	fn other_databases(&self) -> Vec<(String, Vec<TableSchema>)> {
		self.other_databases.clone()
	}

	fn sql_view(&self, schema: Option<&str>, table: &str) -> Option<SqlViewInfo> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.sql_view(None, table);
		}
		if let Some(v) = self.sql_views.get(table) {
			return Some(v.clone());
		}
		if let Some(v) = self.get_table(schema, table).and_then(|t| t.sql_view) {
			return Some(v);
		}
		self.listed.iter().find(|t| t.name == table).and_then(|t| t.sql_view.clone())
	}

	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<GeneratedColumn> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.column_generated(None, table, column);
		}
		if let Some(found) = self.generated_columns.get(&(table.to_owned(), column.to_owned())) {
			return Some(found.clone());
		}
		if let Some(found) = self
			.get_table(schema, table)
			.and_then(|t| t.find_column(column, false).and_then(|c| c.generated.clone()))
		{
			return Some(found);
		}
		self.listed
			.iter()
			.find(|t| t.name == table)
			.and_then(|t| t.find_column(column, false).and_then(|c| c.generated.clone()))
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.column_collation(None, table, column);
		}
		if let Some(found) = self.column_collations.get(&(table.to_owned(), column.to_owned())) {
			return Some(found.clone());
		}
		if let Some((_, found)) = self
			.column_collations
			.iter()
			.find(|((t, c), _)| t == table && c.eq_ignore_ascii_case(column))
		{
			return Some(found.clone());
		}
		if let Some(found) = self.get_table(schema, table).and_then(|t| {
			t.find_column(column, false)
				.or_else(|| t.find_column(column, true))
				.and_then(|c| c.collation.clone())
		}) {
			return Some(found);
		}
		self.listed.iter().find(|t| t.name == table).and_then(|t| {
			t.find_column(column, false)
				.or_else(|| t.find_column(column, true))
				.and_then(|c| c.collation.clone())
		})
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.record_id_column(None, table);
		}
		if let Some(col) = self.record_id_columns.get(table) {
			return Some(col.clone());
		}
		if let Some(col) = self.get_table(schema, table).and_then(|t| t.record_id_column) {
			return Some(col);
		}
		self.listed.iter().find(|t| t.name == table).and_then(|t| t.record_id_column.clone())
	}

	fn all_tables(&self) -> Vec<TableSchema> {
		let mut seen =
			std::collections::HashSet::with_capacity(self.tables.len() + self.listed.len());
		// `self.listed` carries full schema metadata (column types, defaults, indexes,
		// foreign keys, checks), whereas `self.tables` may hold stripped `declared_columns`
		// stubs added for regular-query binding; prefer the full listing when both hold a table,
		// preserving `closed` when the declared-columns lookup marked the table closed.
		self.listed
			.iter()
			.chain(self.tables.values())
			.filter(|t| seen.insert((t.schema.as_deref().unwrap_or("public"), t.name.as_str())))
			.map(|t| {
				let mut out = t.clone();
				if !out.closed
					&& (self
						.tables
						.get(&(t.schema.clone(), t.name.clone()))
						.is_some_and(|declared| declared.closed)
						|| self
							.tables
							.get(&(None, t.name.clone()))
							.is_some_and(|declared| declared.closed))
				{
					out.closed = true;
				}
				out
			})
			.collect()
	}

	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		if let Some(sys_tbl) = system::get_system_table_schema(schema, name) {
			return Some(sys_tbl);
		}
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.get_table(None, name);
		}
		let key = (schema.map(|s| s.to_string()), name.to_string());
		if let Some(tbl) = self.tables.get(&key) {
			return Some(tbl.clone());
		}
		// A closed table is registered without a schema: the datastore holds one namespace of
		// tables per database, and a qualifier (`public`, the database name) names that same
		// table.
		if schema.is_some()
			&& let Some(tbl) = self.tables.get(&(None, name.to_string()))
			&& tbl.closed
		{
			return Some(tbl.clone());
		}
		// If schema was not specified, try with None. A closed table is found under the exact
		// name only: table names the datastore holds are case-sensitive.
		if schema.is_none() {
			for ((s, n), tbl) in &self.tables {
				if (s.is_none() || s.as_deref() == Some("public"))
					&& !tbl.closed && n.eq_ignore_ascii_case(name)
				{
					return Some(tbl.clone());
				}
			}
		}
		None
	}

	fn column_type(&self, schema: Option<&str>, table: &str, column: &str) -> crate::SqlType {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.column_type(None, table, column);
		}
		if let Some(ty) = self.column_types.get(&(table.to_owned(), column.to_owned())) {
			return *ty;
		}
		// A closed table is typed by `column_types` alone, so looking it up would copy its columns
		// to find none.
		if self.tables.get(&(None, table.to_owned())).is_some_and(|table| table.closed) {
			return crate::SqlType::Unknown;
		}
		self.get_table(schema, table)
			.and_then(|table| {
				table.find_column(column, false).and_then(|column| column.data_type.clone())
			})
			.map(|name| crate::SqlType::from_name(&name))
			.unwrap_or(crate::SqlType::Unknown)
	}

	fn link_admits_none(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.link_admits_none(None, table, column);
		}
		self.nullable_links.contains(&(table.to_owned(), column.to_owned()))
	}

	fn column_enum(&self, schema: Option<&str>, table: &str, column: &str) -> Option<EnumColumn> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.column_enum(None, table, column);
		}
		if schema.is_some_and(|schema| schema != "public") {
			return None;
		}
		self.enum_columns.get(&(table.to_owned(), column.to_owned())).cloned()
	}

	fn null_columns(&self, schema: Option<&str>, table: &str) -> Vec<String> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.null_columns(None, table);
		}
		self.null_columns.get(table).cloned().unwrap_or_default()
	}

	fn generates_key(&self, schema: Option<&str>, table: &str) -> bool {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.generates_key(None, table);
		}
		schema.is_none_or(|schema| schema == "public") && self.generated_keys.contains(table)
	}

	fn positional_columns(&self, schema: Option<&str>, table: &str) -> Option<Vec<String>> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.positional_columns(None, table);
		}
		if schema.is_some_and(|schema| schema != "public") {
			return None;
		}
		self.positional.get(table).cloned()
	}

	fn default_columns(&self, schema: Option<&str>, table: &str) -> Vec<(String, Expr)> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.default_columns(None, table);
		}
		self.default_columns.get(table).cloned().unwrap_or_default()
	}

	fn column_shape(&self, schema: Option<&str>, table: &str, column: &str) -> Option<ColumnShape> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.column_shape(None, table, column);
		}
		if schema.is_some_and(|schema| schema != "public") {
			return None;
		}
		self.shapes.get(&(table.to_owned(), column.to_owned())).cloned()
	}

	fn declared_column_types(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, crate::SqlType)> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.declared_column_types(None, table);
		}
		self.column_types
			.iter()
			.filter(|((name, _), _)| name == table)
			.map(|((_, column), ty)| (column.clone(), *ty))
			.collect()
	}

	fn column_sql_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<DeclaredSqlType> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.column_sql_type(None, table, column);
		}
		if let Some(declared) = self.sql_types.get(&(table.to_owned(), column.to_owned())) {
			return Some(declared.clone());
		}
		self.get_table(schema, table)
			.and_then(|table| table.find_column(column, false).and_then(|c| c.declared.clone()))
	}

	fn declared_sql_types(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, DeclaredSqlType)> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.declared_sql_types(None, table);
		}
		let mut declared: Vec<(String, DeclaredSqlType)> = self
			.sql_types
			.iter()
			.filter(|((name, _), _)| name == table)
			.map(|((_, column), declared)| (column.clone(), declared.clone()))
			.collect();
		if let Some(table) = self.get_table(schema, table) {
			for column in table.columns {
				if let Some(sql_type) = column.declared
					&& !declared.iter().any(|(name, _)| *name == column.name)
				{
					declared.push((column.name, sql_type));
				}
			}
		}
		declared
	}

	fn vector_dimension(&self, schema: Option<&str>, table: &str, column: &str) -> Option<usize> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.vector_dimension(None, table, column);
		}
		self.vectors.get(&(table.to_owned(), column.to_owned())).copied()
	}

	fn write_type(&self, schema: Option<&str>, table: &str, column: &str) -> crate::SqlType {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.write_type(None, table, column);
		}
		self.write_types
			.get(&(table.to_owned(), column.to_owned()))
			.copied()
			.unwrap_or(crate::SqlType::Unknown)
	}

	fn hnsw_indexes(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, crate::vector::VectorMetric)> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.hnsw_indexes(None, table);
		}
		self.hnsw.get(table).cloned().unwrap_or_default()
	}

	fn fulltext_indexes(&self, schema: Option<&str>, table: &str) -> Vec<FulltextIndexInfo> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.fulltext_indexes(None, table);
		}
		self.fulltext.get(table).cloned().unwrap_or_default()
	}

	fn parameter_value(&self, number: usize) -> Option<ParameterValue> {
		self.parameter_values.as_ref()?.get(number.checked_sub(1)?)?.clone()
	}

	fn link_table(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		if let Some(sub) = self.foreign_catalog(schema) {
			return sub.link_table(None, table, column);
		}
		let key = (schema.map(str::to_string), table.to_string(), column.to_string());
		if let Some(target) = self.links.get(&key) {
			return Some(target.clone());
		}
		// A link declared without a schema belongs to the table whatever qualifier names it: a
		// qualified name (`public.emp`, `db.emp`) reads the same table of the current database.
		if schema.is_some()
			&& let Some(target) = self.links.get(&(None, table.to_string(), column.to_string()))
		{
			return Some(target.clone());
		}
		// A bare table is the table of the `public` schema, as `get_table` reads it.
		if schema.is_none() {
			return self
				.links
				.get(&(Some("public".to_string()), table.to_string(), column.to_string()))
				.cloned();
		}
		None
	}
}

pub mod exclusions;
