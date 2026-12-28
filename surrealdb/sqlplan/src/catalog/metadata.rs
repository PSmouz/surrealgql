//! What the SQL front ends know of an object of the database that the engine's own definition of
//! the object does not say, kept as rows of one ordinary table, [`TABLE`].
//!
//! A `CHECK` constraint is an event that refuses a write; nothing in the event says it is a
//! constraint, or what `pg_get_constraintdef` answers for it. The row that describes it does.
//!
//! # Rows
//!
//! A row describes one table, one event or one index ([`Object`]), is stored under the record id
//! `[object, table, name]` ([`Key`]), and is a document of the fields
//!
//! ```text
//! { kind, table, name, version, payload }
//! ```
//!
//! `kind` says which feature the row describes and so what `payload` holds ([`Kind`], [`Row`]);
//! `table` and `name` repeat the key; `version` says which shape of document this is
//! ([`Version`]). A reader takes the fields it knows from `payload` and ignores the rest. A row of
//! a version this release does not read, of a kind it does not know, or whose fields contradict its
//! key describes nothing: the object it names is a plain object, which is what every release that
//! predates the row's feature sees as well.
//!
//! # The row and the object
//!
//! Readers find a row by the key of a live object, so a row whose object is gone is never read,
//! and an object with no row is a plain object. The statements the SQL front ends lower keep the
//! two together ([`crate::lower::ddl`]): a row is written, replaced and removed by the same block
//! that defines, redefines and removes the object, and a block that creates an object first clears
//! the row of any earlier object of that name. The table is defined by the first block that writes
//! a row, so a database that never needs a row has no table.
//!
//! A statement of the SurrealQL language can remove an object without removing its row. The row is
//! then an orphan that nothing reads, and the next object of that name created through a SQL
//! front end starts with no row.
//!
//! # The table
//!
//! The table is [`TABLE`], `SCHEMALESS`, with `PERMISSIONS NONE`, so no record user reads or
//! writes it. The SQL front ends list no such table and refuse every statement that names it
//! ([`is_reserved_table`]). Outside a SQL dialect request the engine lets only an owner write its
//! rows or redefine, alter or remove it, since its rows hold the grants and row-level security the
//! front ends enforce; the definitions [`schema`] adds are `IF NOT EXISTS`, which an editor's DDL
//! may write. How its definition is kept current is [`schema`].
//!
//! # Compatibility
//!
//! Rows outlive the release that wrote them, and a database is read by releases older and newer
//! than the one that wrote a row: during a rolling upgrade, after a rollback, and by a patch line
//! shipped before a newer line. The rules below keep that safe without a step an operator runs.
//!
//! - A release reads every [`Version`] its upgrade path allows ([`READ_VERSIONS`]) and writes only
//!   [`WRITE_VERSION`].
//! - A row is upgraded when the DDL of its object next writes it. The row of an object that is
//!   never written again stays at the version it has, so a version can be dropped from
//!   [`READ_VERSIONS`] only after every row of it has been rewritten, which no release does by
//!   itself.
//! - [`WRITE_VERSION`] lags [`READ_VERSIONS`]: version `n + 1` is first written by a release that
//!   follows one that reads both, in every line that can run against the same data. A release that
//!   does not read a version sees its rows as plain objects, and an object that is a plain object
//!   to it must still work: for the kinds that describe what the engine does not say, the feature
//!   degrades to the engine's own view of the object and nothing fails. Its DDL on the object
//!   replaces the row with one of its own version; rows are never merged.
//! - A table definition only ever gains: an older release must keep working on a table that a newer
//!   one changed ([`schema`]).
//!
//! # Changing it
//!
//! Each change below is guarded by the frozen documents of `fixtures.rs`, which hold the exact
//! document each kind was stored as at each version. A fixture is never edited, and never
//! regenerated to make a test pass; a change that cannot read one is a break.
//!
//! **Add a kind.** Add a variant to [`Row`] and to [`Kind`], and a line to [`Kind::ALL`]. The
//! compiler lists the rest: [`Kind::name`], [`Kind::object`], [`Row::kind`], `Row::payload` and
//! [`Kind::decode`] (one arm per [`Version`]). Add a fixture for the kind at every version in
//! [`READ_VERSIONS`]. A kind that describes a new kind of object needs a variant of [`Object`]; say
//! there whether the object belongs to a table ([`Object::in_a_table`]), because
//! [`remove_table`] clears the rows of a table by the objects that do. Write the row with [`put`]
//! in the block that defines the object, and read it by its key. A kind whose row restricts access
//! must decide at its reader what a row that cannot be read means, because a plain object is the
//! answer of every release that does not know the row.
//!
//! **Add a payload field.** A field that a reader may find missing, with a default, needs no new
//! version: old documents lack it and decode with the default; documents a newer release wrote
//! carry it and an older release ignores it. Encode it in `Row::payload`, decode it in
//! [`Kind::decode`], and append a fixture that shows the new document; the fixtures already there
//! stay and must still decode. A field a reader requires is a change of shape.
//!
//! **Change a payload shape** (rename or retype a field, or require one). Add a [`Version`]; the
//! compiler lists every pair that has to say how it is read and written at that version. Keep
//! [`WRITE_VERSION`] where it is: the release that adds the version reads both. A release after it
//! moves [`WRITE_VERSION`] to the new one, and the rows convert as their objects are redefined.
//! Because the old version stays writable until then, the new in-memory [`Row`] must still encode
//! at the old version.
//!
//! **Change the definition of the table.** Add an index or a field with `IF NOT EXISTS` to the
//! additions of [`schema`], or a migration behind the revision marker for what an addition cannot
//! do. A field with a type, an assertion or a default is not an addition: it constrains the rows
//! that other releases write.
//!
//! **Upgrade tests.** `language-tests/tests/upgrade/` proves that a binary reads what a released
//! one wrote, which a fixture cannot: the read path around the decoder. A release that can write
//! the table owes a pair that creates its rows with the old binary and reads them with the new one,
//! and so does the first release that writes each later [`Version`] and each migration. A pair
//! goes in with the release that makes it possible and is gated to that release; before it, there
//! is no old binary to write the state. Never write `REBUILD INDEX` in a test body.

mod kinds;
pub mod schema;

#[cfg(test)]
mod fixtures;

use std::ops::Bound;

use surrealdb_expr::expr::literal::ObjectEntry;
use surrealdb_expr::expr::statements::{DeleteStatement, UpsertStatement};
use surrealdb_expr::expr::{
	Data, Expr, Literal, Output, RecordIdKeyLit, RecordIdKeyRangeLit, RecordIdLit,
};
use surrealdb_strand::{Strand, TableName};

pub use self::kinds::{
	GeneratedColumnMode, IdentityMeta, Kind, READ_VERSIONS, Row, Version, WRITE_VERSION,
};
pub use self::schema::define_table;

/// The table that holds the rows.
pub const TABLE: &str = surrealdb_mysql::metadata_table::NAME;

/// Prefix of internal backing tables used for session-scoped temporary tables.
///
/// SECURITY: No SQL statement may directly reference a table with this prefix; only the session
/// that owns a temporary table may access its backing table through logical name rewriting.
pub const TEMP_TABLE_PREFIX: &str = surrealdb_mysql::metadata_table::TEMP_TABLE_PREFIX;

/// The column name under which a table's default collation is kept as a column collation row
/// ([`Key::table_collation`]). No column is named by the empty string.
pub const TABLE_COLLATION_COLUMN: &str = "";

/// Whether `name` is an internal backing table for a session-scoped temporary table.
pub fn is_temp_backing_table(name: &str) -> bool {
	name.starts_with(TEMP_TABLE_PREFIX)
}

/// Whether `name` is an internal SQL system table (metadata or temporary backing table), which
/// must be hidden from catalog listings and refused on direct user SQL references.
pub fn is_reserved_table(name: &str) -> bool {
	name == TABLE || is_temp_backing_table(name)
}

/// What a row describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Object {
	/// A table.
	Table,
	/// An event of a table.
	Event,
	/// An index of a table.
	Index,
	/// A PostgreSQL schema (namespace) within the database.
	Schema,
	/// A column (field) of a table.
	Field,
	/// A column's declared collation within a table.
	Collation,
	/// Declared column ordinal order of a table.
	ColumnOrder,
	/// A comment on a non-table object (index, schema, type, domain, sequence).
	Comment,
	/// A table/column SQL privilege grant for one grantee (`[grant, table, grantee]`).
	Grant,
	/// Row-level security and ACL enforcement state of a table (`[rls, table, table]`).
	Rls,
	/// One PostgreSQL row-level security policy (`[policy, table, policy_name]`).
	Policy,
	/// A PostgreSQL role (`[role, '', role_name]`).
	Role,
	/// A SQL view definition (`[sql-view, table, table]`).
	SqlView,
	/// A standalone PostgreSQL sequence (`[sequence, '', sequence_name]`).
	Sequence,
	/// PostgreSQL index properties (`[index-meta, table, index_name]`).
	IndexMeta,
	/// Custom primary-key constraint name (`[primary-key, table, table]`).
	PrimaryKey,
	/// Explicit referential actions of a record-link foreign key (`[link-meta, table, column]`).
	LinkMeta,
}

impl Object {
	/// Every kind of object.
	pub const ALL: [Self; 17] = [
		Self::Table,
		Self::Event,
		Self::Index,
		Self::Schema,
		Self::Field,
		Self::Collation,
		Self::ColumnOrder,
		Self::Comment,
		Self::Grant,
		Self::Rls,
		Self::Policy,
		Self::Role,
		Self::SqlView,
		Self::Sequence,
		Self::IndexMeta,
		Self::PrimaryKey,
		Self::LinkMeta,
	];

	/// The first element of the record id of a row that describes this kind of object.
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Table => "table",
			Self::Event => "event",
			Self::Index => "index",
			Self::Schema => "namespace",
			Self::Field => "field",
			Self::Collation => "collation",
			Self::ColumnOrder => "column-order",
			Self::Comment => "comment",
			Self::Grant => "grant",
			Self::Rls => "rls",
			Self::Policy => "policy",
			Self::Role => "role",
			Self::SqlView => "sql-view",
			Self::Sequence => "sequence",
			Self::IndexMeta => "index-meta",
			Self::PrimaryKey => "primary-key",
			Self::LinkMeta => "link-meta",
		}
	}

	fn of_str(text: &str) -> Option<Self> {
		Self::ALL.into_iter().find(|object| object.as_str() == text)
	}

	/// Whether an object of this kind belongs to a table, and so is described by a row that names
	/// the table: the rows of a removed table are the rows of its objects. An object that belongs
	/// to no table is removed by its own key.
	pub const fn in_a_table(self) -> bool {
		match self {
			Self::Table
			| Self::Event
			| Self::Index
			| Self::Field
			| Self::Collation
			| Self::ColumnOrder
			| Self::Grant
			| Self::Rls
			| Self::Policy
			| Self::SqlView
			| Self::IndexMeta
			| Self::PrimaryKey
			| Self::LinkMeta => true,
			Self::Schema | Self::Comment | Self::Role | Self::Sequence => false,
		}
	}
}

/// The identity of a row: the object it describes, as `(object, table, name)`. A row that
/// describes a table has the name of the table as its name.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
	/// The kind of object.
	pub object: Object,
	/// The table the object belongs to, or is.
	pub table: String,
	/// The name of the object.
	pub name: String,
}

impl Key {
	/// The key of the row that describes the table `table`.
	pub fn table(table: &str) -> Self {
		Self {
			object: Object::Table,
			table: table.to_owned(),
			name: table.to_owned(),
		}
	}

	/// The key of the row that describes the event `name` of `table`.
	pub fn event(table: &str, name: &str) -> Self {
		Self {
			object: Object::Event,
			table: table.to_owned(),
			name: name.to_owned(),
		}
	}

	/// The key of the row that describes the index `name` of `table`.
	pub fn index(table: &str, name: &str) -> Self {
		Self {
			object: Object::Index,
			table: table.to_owned(),
			name: name.to_owned(),
		}
	}

	/// The key of the row that describes the PostgreSQL schema `name`.
	pub fn schema(name: &str) -> Self {
		Self {
			object: Object::Schema,
			table: String::new(),
			name: name.to_owned(),
		}
	}

	/// The key of the row that describes the column `column` of `table`.
	pub fn field(table: &str, column: &str) -> Self {
		Self {
			object: Object::Field,
			table: table.to_owned(),
			name: column.to_owned(),
		}
	}

	/// The key of the row that records the collation of column `column` of `table`.
	pub fn collation(table: &str, column: &str) -> Self {
		Self {
			object: Object::Collation,
			table: table.to_owned(),
			name: column.to_owned(),
		}
	}

	/// The key of the row that holds the declared column order of `table`.
	pub fn column_order(table: &str) -> Self {
		Self {
			object: Object::ColumnOrder,
			table: table.to_owned(),
			name: table.to_owned(),
		}
	}

	/// The key of the row that holds the comment on the non-table object `(object_kind, name)`.
	pub fn object_comment(object_kind: &str, name: &str) -> Self {
		Self {
			object: Object::Comment,
			table: object_kind.to_owned(),
			name: name.to_owned(),
		}
	}

	/// The key of the row that records the default collation a MySQL `CREATE TABLE` declares for
	/// the string columns of `table`: a column collation row under the name no column has,
	/// [`TABLE_COLLATION_COLUMN`].
	pub fn table_collation(table: &str) -> Self {
		Self::collation(table, TABLE_COLLATION_COLUMN)
	}

	/// The key of the row that records SQL privileges granted on `table` to `grantee`.
	pub fn grant(table: &str, grantee: &str) -> Self {
		Self {
			object: Object::Grant,
			table: table.to_owned(),
			name: grantee.to_ascii_lowercase(),
		}
	}

	/// The key of the row that records row-level security and ACL enforcement flags for `table`.
	pub fn rls(table: &str) -> Self {
		Self {
			object: Object::Rls,
			table: table.to_owned(),
			name: table.to_owned(),
		}
	}

	/// The key of the row that records one row-level security policy `policy` on `table`.
	pub fn policy(table: &str, policy: &str) -> Self {
		Self {
			object: Object::Policy,
			table: table.to_owned(),
			name: policy.to_owned(),
		}
	}

	/// The key of the row that records the PostgreSQL role `name`.
	pub fn role(name: &str) -> Self {
		Self {
			object: Object::Role,
			table: String::new(),
			name: name.to_owned(),
		}
	}

	/// The key of the row that records a SQL view definition for `table`.
	pub fn sql_view(table: &str) -> Self {
		Self {
			object: Object::SqlView,
			table: table.to_owned(),
			name: table.to_owned(),
		}
	}

	/// The key of the row that records a standalone sequence `name`.
	pub fn sequence(name: &str) -> Self {
		Self {
			object: Object::Sequence,
			table: String::new(),
			name: name.to_owned(),
		}
	}

	/// The key of the row that records PostgreSQL index properties for `index` of `table`.
	pub fn index_meta(table: &str, index: &str) -> Self {
		Self {
			object: Object::IndexMeta,
			table: table.to_owned(),
			name: index.to_owned(),
		}
	}

	/// The key of the row that records the custom primary-key constraint name of `table`.
	pub fn primary_key(table: &str) -> Self {
		Self {
			object: Object::PrimaryKey,
			table: table.to_owned(),
			name: table.to_owned(),
		}
	}

	/// The key of the row that records explicit referential actions for record-link `column` of
	/// `table`.
	pub fn link_meta(table: &str, column: &str) -> Self {
		Self {
			object: Object::LinkMeta,
			table: table.to_owned(),
			name: column.to_owned(),
		}
	}

	/// The elements of the record id the row is stored under.
	pub fn elements(&self) -> [&str; 3] {
		[self.object.as_str(), &self.table, &self.name]
	}
}

/// A value of the document of a row, as plain data: what a row is written as, and what a reader
/// of the stored document hands back, whichever representation of values it reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Datum {
	/// A string.
	Text(String),
	/// An integer.
	Int(i64),
	/// A boolean.
	Bool(bool),
	/// An array.
	List(Vec<Datum>),
	/// An object, in the order of its fields.
	Map(Vec<(String, Datum)>),
}

impl Datum {
	/// The field `key` of an object.
	pub fn get(&self, key: &str) -> Option<&Datum> {
		match self {
			Self::Map(fields) => {
				fields.iter().find(|(name, _)| name == key).map(|(_, value)| value)
			}
			Self::Text(_) | Self::Int(_) | Self::Bool(_) | Self::List(_) => None,
		}
	}

	/// The text of a string.
	pub fn text(&self) -> Option<&str> {
		match self {
			Self::Text(text) => Some(text),
			Self::Int(_) | Self::Bool(_) | Self::List(_) | Self::Map(_) => None,
		}
	}

	/// The value of an integer.
	pub fn int(&self) -> Option<i64> {
		match self {
			Self::Int(number) => Some(*number),
			Self::Text(_) | Self::Bool(_) | Self::List(_) | Self::Map(_) => None,
		}
	}

	/// The value of a boolean.
	pub fn bool(&self) -> Option<bool> {
		match self {
			Self::Bool(value) => Some(*value),
			Self::Text(_) | Self::Int(_) | Self::List(_) | Self::Map(_) => None,
		}
	}

	/// The strings of an array of strings.
	pub fn texts(&self) -> Option<Vec<String>> {
		match self {
			Self::List(items) => items.iter().map(|item| item.text().map(str::to_owned)).collect(),
			Self::Text(_) | Self::Int(_) | Self::Bool(_) | Self::Map(_) => None,
		}
	}

	/// An array of the strings `texts`.
	pub fn of_texts(texts: &[String]) -> Self {
		Self::List(texts.iter().map(|text| Self::Text(text.clone())).collect())
	}

	/// The integers of an array of integers.
	pub fn ints(&self) -> Option<Vec<i64>> {
		match self {
			Self::List(items) => items.iter().map(Self::int).collect(),
			Self::Text(_) | Self::Int(_) | Self::Bool(_) | Self::Map(_) => None,
		}
	}

	/// An array of the integers `values`.
	pub fn of_ints(values: &[i64]) -> Self {
		Self::List(values.iter().map(|&n| Self::Int(n)).collect())
	}

	/// An object of `fields`, in that order.
	pub fn object<const N: usize>(fields: [(&str, Datum); N]) -> Self {
		Self::Map(fields.into_iter().map(|(key, value)| (key.to_owned(), value)).collect())
	}

	fn to_expr(&self) -> Expr {
		match self {
			Self::Text(text) => Expr::Literal(Literal::String(Strand::from(text.as_str()))),
			Self::Int(number) => Expr::Literal(Literal::Integer(*number)),
			Self::Bool(value) => Expr::Literal(Literal::Bool(*value)),
			Self::List(items) => {
				Expr::Literal(Literal::Array(items.iter().map(Self::to_expr).collect()))
			}
			Self::Map(fields) => Expr::Literal(Literal::Object(
				fields
					.iter()
					.map(|(key, value)| ObjectEntry {
						key: Strand::from(key.as_str()),
						value: value.to_expr(),
					})
					.collect(),
			)),
		}
	}

	fn of_expr(expr: &Expr) -> Option<Self> {
		let Expr::Literal(literal) = expr else {
			return None;
		};
		match literal {
			Literal::String(text) => Some(Self::Text(text.as_str().to_owned())),
			Literal::Integer(number) => Some(Self::Int(*number)),
			Literal::Bool(value) => Some(Self::Bool(*value)),
			Literal::Array(items) => {
				items.iter().map(Self::of_expr).collect::<Option<Vec<_>>>().map(Self::List)
			}
			Literal::Object(entries) => entries
				.iter()
				.map(|entry| Some((entry.key.as_str().to_owned(), Self::of_expr(&entry.value)?)))
				.collect::<Option<Vec<_>>>()
				.map(Self::Map),
			Literal::None
			| Literal::Null
			| Literal::UnboundedRange
			| Literal::Float(_)
			| Literal::Decimal(_)
			| Literal::BigDecimal(_)
			| Literal::Bytes(_)
			| Literal::Regex(_)
			| Literal::RecordId(_)
			| Literal::Set(_)
			| Literal::Duration(_)
			| Literal::Datetime(_)
			| Literal::Uuid(_)
			| Literal::Geometry(_)
			| Literal::File(_)
			| Literal::I8(_)
			| Literal::U8(_)
			| Literal::I16(_)
			| Literal::U16(_)
			| Literal::I32(_)
			| Literal::U32(_)
			| Literal::U64(_)
			| Literal::F16(_)
			| Literal::F32(_)
			| Literal::Date(_)
			| Literal::Time(_)
			| Literal::Timestamp(_)
			| Literal::Interval(_) => None,
		}
	}
}

impl Row {
	/// The document the row is stored as, under `key`, at [`WRITE_VERSION`].
	pub fn document(&self, key: &Key) -> Datum {
		Datum::object([
			("kind", Datum::Text(self.kind().name().to_owned())),
			("table", Datum::Text(key.table.clone())),
			("name", Datum::Text(key.name.clone())),
			("version", Datum::Int(WRITE_VERSION.number())),
			("payload", self.payload(WRITE_VERSION)),
		])
	}

	/// The row that `document`, stored under `key`, holds, when it is a row this release reads: of
	/// a version in [`READ_VERSIONS`], of a kind it knows that describes the object of `key`, and
	/// naming that key.
	pub fn of_document(key: &Key, document: &Datum) -> Option<Self> {
		let version = Version::of_number(document.get("version")?.int()?)?;
		let kind = Kind::of_name(document.get("kind")?.text()?)?;
		if kind.object() != key.object
			|| document.get("table")?.text()? != key.table
			|| document.get("name")?.text()? != key.name
		{
			return None;
		}
		kind.decode(version, document.get("payload")?)
	}
}

fn table_name() -> TableName {
	TableName::from(TABLE)
}

fn text(value: &str) -> Expr {
	Expr::Literal(Literal::String(Strand::from(value)))
}

/// The record id of [`TABLE`] with the array key of `elements`.
fn record_id_of(elements: &[&str]) -> Expr {
	Expr::Literal(Literal::RecordId(RecordIdLit {
		table: table_name(),
		key: RecordIdKeyLit::Array(elements.iter().map(|element| text(element)).collect()),
	}))
}

fn record_id(key: &Key) -> Expr {
	record_id_of(&key.elements())
}

/// The statement that writes `row` under `key`, replacing the row that is there. It answers
/// nothing.
pub fn put(key: &Key, row: &Row) -> Expr {
	Expr::Upsert(Box::new(UpsertStatement {
		what: vec![record_id(key)],
		data: Some(Data::ContentExpression(row.document(key).to_expr())),
		output: Some(Output::None),
		..Default::default()
	}))
}

/// The statement that writes `row` under `key` only when no row already exists under `key`.
/// Used by `CREATE TABLE IF NOT EXISTS` so an existing table's column order is never overwritten.
pub fn put_if_absent(key: &Key, row: &Row) -> Expr {
	use surrealdb_expr::expr::operator::BinaryOperator;
	use surrealdb_expr::expr::statements::{IfelseStatement, SelectStatement};
	use surrealdb_expr::expr::{Block, Fields};
	let exists_check = Expr::Binary {
		left: Box::new(Expr::Select(Box::new(SelectStatement {
			fields: Fields::all(),
			omit: Vec::new(),
			only: true,
			what: vec![record_id(key)],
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
		}))),
		op: BinaryOperator::Equal,
		right: Box::new(Expr::Literal(Literal::None)),
	};
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(exists_check, Expr::Block(Box::new(Block(vec![put(key, row)]))))],
		close: None,
	}))
}

/// The statement that removes the row under `key`, if there is one.
pub fn remove(key: &Key) -> Expr {
	Expr::Delete(Box::new(DeleteStatement {
		what: vec![record_id(key)],
		output: Some(Output::None),
		..Default::default()
	}))
}

/// The statement that removes every row of `table`, of the table itself and of its events and
/// indexes.
///
/// A key is `[object, table, name]` and arrays order by their elements, so the rows of one object
/// kind of a table are the range of keys from `[object, table]` up to, and not including,
/// `[object, table, {}]`, since an object sorts after every string a name can be. The statement
/// reads those ranges and no more; it needs no index and never scans the table of rows. It
/// ranges over the kinds of object that belong to a table ([`Object::in_a_table`]) and removes by
/// key alone, so it decodes no row and removes a row of any version.
pub fn remove_table(table: &str) -> Expr {
	Expr::Delete(Box::new(DeleteStatement {
		what: Object::ALL
			.into_iter()
			.filter(|object| object.in_a_table())
			.map(|object| rows_of(object, table))
			.collect(),
		output: Some(Output::None),
		..Default::default()
	}))
}

/// The keys of the rows that describe the objects of kind `object` of `table`.
fn rows_of(object: Object, table: &str) -> Expr {
	let prefix = || vec![text(object.as_str()), text(table)];
	let mut above = prefix();
	above.push(Expr::Literal(Literal::Object(Vec::new())));
	Expr::Literal(Literal::RecordId(RecordIdLit {
		table: table_name(),
		key: RecordIdKeyLit::Range(Box::new(RecordIdKeyRangeLit {
			start: Bound::Included(RecordIdKeyLit::Array(prefix())),
			end: Bound::Excluded(RecordIdKeyLit::Array(above)),
		})),
	}))
}

/// A statement that writes or removes rows, as [`put`], [`remove`] and [`remove_table`] build it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Write {
	/// The row of `Key` is replaced by the row, when the document the statement writes is one this
	/// release reads.
	Put(Key, Row),
	/// The row of the key is removed.
	Remove(Key),
	/// Every row of the table is removed.
	RemoveTable(String),
}

/// The write that `expr` is, when it is one of the statements of this module.
pub fn write_of(expr: &Expr) -> Option<Write> {
	if let Expr::Upsert(upsert) = expr {
		let [target] = upsert.what.as_slice() else {
			return None;
		};
		let key = key_of(target)?;
		let Some(Data::ContentExpression(content)) = &upsert.data else {
			return None;
		};
		let row = Row::of_document(&key, &Datum::of_expr(content)?)?;
		Some(Write::Put(key, row))
	} else if let Expr::Delete(delete) = expr {
		if delete.cond.is_some() {
			return None;
		}
		match delete.what.as_slice() {
			[target @ Expr::Literal(Literal::RecordId(_))] if key_of(target).is_some() => {
				Some(Write::Remove(key_of(target)?))
			}
			[first, ..] => {
				let table = table_of_rows(first)?;
				(*expr == remove_table(&table)).then_some(Write::RemoveTable(table))
			}
			[] => None,
		}
	} else {
		None
	}
}

/// The table whose rows of some kind of object the range `target` selects, as [`rows_of`] builds
/// it.
fn table_of_rows(target: &Expr) -> Option<String> {
	let Expr::Literal(Literal::RecordId(RecordIdLit {
		table,
		key: RecordIdKeyLit::Range(range),
	})) = target
	else {
		return None;
	};
	if !is_reserved_table(table.as_str()) {
		return None;
	}
	let Bound::Included(RecordIdKeyLit::Array(elements)) = &range.start else {
		return None;
	};
	let [Expr::Literal(Literal::String(_)), Expr::Literal(Literal::String(table))] =
		elements.as_slice()
	else {
		return None;
	};
	Some(table.as_str().to_owned())
}

fn key_of(target: &Expr) -> Option<Key> {
	let Expr::Literal(Literal::RecordId(RecordIdLit {
		table,
		key: RecordIdKeyLit::Array(elements),
	})) = target
	else {
		return None;
	};
	if !is_reserved_table(table.as_str()) {
		return None;
	}
	let [
		Expr::Literal(Literal::String(object)),
		Expr::Literal(Literal::String(table)),
		Expr::Literal(Literal::String(name)),
	] = elements.as_slice()
	else {
		return None;
	};
	Some(Key {
		object: Object::of_str(object.as_str())?,
		table: table.as_str().to_owned(),
		name: name.as_str().to_owned(),
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::ReferentialAction;

	fn check() -> Row {
		Row::Check {
			definition: "CHECK (v < 9)".to_owned(),
		}
	}

	fn foreign_key() -> Row {
		Row::ForeignKey {
			columns: vec!["x".to_owned(), "y".to_owned()],
			target: "parent".to_owned(),
			target_columns: vec!["a".to_owned(), "b".to_owned()],
			on_delete: ReferentialAction::Cascade,
			on_update: ReferentialAction::Restrict,
			deferrable: false,
			initially_deferred: false,
		}
	}

	#[test]
	fn a_row_is_read_back_from_the_document_it_is_stored_as() {
		let key = Key::event("t", "c");
		assert_eq!(Row::of_document(&key, &check().document(&key)), Some(check()));
		assert_eq!(Row::of_document(&key, &foreign_key().document(&key)), Some(foreign_key()));
		let index = Key::index("t", "i");
		assert_eq!(
			Row::of_document(&index, &Row::HiddenIndex.document(&index)),
			Some(Row::HiddenIndex)
		);
		let member = Row::FulltextMember {
			index: "ft".to_owned(),
			position: 1,
		};
		assert_eq!(Row::of_document(&index, &member.document(&index)), Some(member));
	}

	#[test]
	fn a_position_below_zero_is_no_position() {
		let index = Key::index("t", "i");
		let Datum::Map(mut fields) = (Row::FulltextMember {
			index: "ft".to_owned(),
			position: 1,
		})
		.document(&index) else {
			panic!("a document is a map");
		};
		if let Some((_, Datum::Map(payload))) =
			fields.iter_mut().find(|(name, _)| name == "payload")
		{
			payload.retain(|(name, _)| name != "position");
			payload.push(("position".to_owned(), Datum::Int(-1)));
		}
		assert_eq!(Row::of_document(&index, &Datum::Map(fields)), None);
	}

	#[test]
	fn a_row_is_written_at_the_write_version() {
		let key = Key::event("t", "c");
		assert_eq!(
			check().document(&key).get("version"),
			Some(&Datum::Int(WRITE_VERSION.number()))
		);
	}

	#[test]
	fn a_foreign_key_row_that_cannot_be_a_key_describes_nothing() {
		let key = Key::event("t", "c");
		let document = |payload: Datum| {
			Datum::object([
				("kind", Datum::Text("foreign-key".to_owned())),
				("table", Datum::Text("t".to_owned())),
				("name", Datum::Text("c".to_owned())),
				("version", Datum::Int(WRITE_VERSION.number())),
				("payload", payload),
			])
		};
		let payload = |columns: &[&str], target_columns: &[&str], delete: &str| {
			let texts = |names: &[&str]| {
				Datum::List(names.iter().map(|name| Datum::Text((*name).to_owned())).collect())
			};
			Datum::object([
				("columns", texts(columns)),
				("target", Datum::Text("p".to_owned())),
				("targetColumns", texts(target_columns)),
				("onDelete", Datum::Text(delete.to_owned())),
				("onUpdate", Datum::Text("a".to_owned())),
			])
		};
		assert!(Row::of_document(&key, &document(payload(&["x"], &["a"], "c"))).is_some());
		// No column, columns that do not pair up, and an action that is none of the five.
		assert_eq!(Row::of_document(&key, &document(payload(&[], &[], "c"))), None);
		assert_eq!(Row::of_document(&key, &document(payload(&["x", "y"], &["a"], "c"))), None);
		assert_eq!(Row::of_document(&key, &document(payload(&["x"], &["a"], "x"))), None);
	}

	fn altered(document: &Datum, field: &str, value: &Datum) -> Datum {
		let Datum::Map(fields) = document else {
			panic!("a document is a map");
		};
		Datum::Map(
			fields
				.iter()
				.map(|(name, held)| {
					(
						name.clone(),
						if name == field {
							value.clone()
						} else {
							held.clone()
						},
					)
				})
				.collect(),
		)
	}

	#[test]
	fn a_document_that_this_release_does_not_read_describes_nothing() {
		let key = Key::event("t", "c");
		let document = check().document(&key);
		// The versions of a release that is not this one: none yet, one that is newer, and one that
		// is not a version at all.
		for version in [0, 99, -1, i64::MAX] {
			assert_eq!(
				Row::of_document(&key, &altered(&document, "version", &Datum::Int(version))),
				None,
				"version {version}"
			);
		}
		assert_eq!(
			Row::of_document(&key, &altered(&document, "version", &Datum::Text("1".into()))),
			None
		);
		assert_eq!(
			Row::of_document(&key, &altered(&document, "kind", &Datum::Text("check2".into()))),
			None
		);
		assert_eq!(
			Row::of_document(&key, &altered(&document, "table", &Datum::Text("u".into()))),
			None
		);
		assert_eq!(
			Row::of_document(&key, &altered(&document, "name", &Datum::Text("d".into()))),
			None
		);
		assert_eq!(
			Row::of_document(&key, &altered(&document, "payload", &Datum::Map(Vec::new()))),
			None
		);
		// A row of an event is no row of an index of that name.
		let index = Key {
			object: Object::Index,
			..key
		};
		assert_eq!(Row::of_document(&index, &document), None);
	}

	#[test]
	fn fields_a_reader_does_not_know_are_ignored() {
		let key = Key::event("t", "c");
		let Datum::Map(mut fields) = check().document(&key) else {
			panic!("a document is a map");
		};
		fields.push(("added".to_owned(), Datum::Int(1)));
		if let Some((_, Datum::Map(payload))) =
			fields.iter_mut().find(|(name, _)| name == "payload")
		{
			payload.push(("alsoAdded".to_owned(), Datum::List(Vec::new())));
		}
		assert_eq!(Row::of_document(&key, &Datum::Map(fields)), Some(check()));
	}

	#[test]
	fn the_statements_that_write_rows_are_read_back_as_the_writes_they_are() {
		let key = Key::event("t", "c");
		assert_eq!(write_of(&put(&key, &check())), Some(Write::Put(key.clone(), check())));
		assert_eq!(
			write_of(&put(&key, &foreign_key())),
			Some(Write::Put(key.clone(), foreign_key()))
		);
		assert_eq!(write_of(&remove(&key)), Some(Write::Remove(key)));
		assert_eq!(write_of(&remove_table("t")), Some(Write::RemoveTable("t".to_owned())));
		assert_eq!(write_of(&define_table()), None);
	}

	#[test]
	fn a_delete_that_is_not_one_of_these_is_no_write_of_a_row() {
		let Expr::Delete(delete) = remove_table("t") else {
			panic!("a removal is a delete");
		};
		let mut fewer = (*delete).clone();
		fewer.what.pop();
		assert_eq!(write_of(&Expr::Delete(Box::new(fewer))), None);
		let mut other = (*delete).clone();
		other.what[1] = rows_of(Object::Index, "u");
		assert_eq!(write_of(&Expr::Delete(Box::new(other))), None);
		let mut conditional = (*delete).clone();
		conditional.cond = Some(surrealdb_expr::expr::Cond(Expr::Literal(Literal::Bool(true))));
		assert_eq!(write_of(&Expr::Delete(Box::new(conditional))), None);
	}

	#[test]
	fn a_row_is_stored_under_the_record_id_of_its_object() {
		use surrealdb_types::ToSql;
		let key = Key::event("t", "c");
		assert_eq!(
			put(&key, &check()).to_sql(),
			"UPSERT __sql_metadata:['event', 't', 'c'] CONTENT { kind: 'check', table: 't', name: \
			 'c', version: 1, payload: { definition: 'CHECK (v < 9)' } } RETURN NONE"
		);
		assert_eq!(remove(&key).to_sql(), "DELETE __sql_metadata:['event', 't', 'c'] RETURN NONE");
	}

	#[test]
	fn the_rows_of_a_table_are_removed_by_the_ranges_of_keys_they_are_under() {
		use surrealdb_types::ToSql;
		assert_eq!(
			remove_table("t").to_sql(),
			"DELETE __sql_metadata:['table', 't']..['table', 't', {  }], \
			 __sql_metadata:['event', 't']..['event', 't', {  }], \
			 __sql_metadata:['index', 't']..['index', 't', {  }], \
			 __sql_metadata:['field', 't']..['field', 't', {  }], \
			 __sql_metadata:['collation', 't']..['collation', 't', {  }], \
			 __sql_metadata:['column-order', 't']..['column-order', 't', {  }], \
			 __sql_metadata:['grant', 't']..['grant', 't', {  }], \
			 __sql_metadata:['rls', 't']..['rls', 't', {  }], \
			 __sql_metadata:['policy', 't']..['policy', 't', {  }], \
			 __sql_metadata:['sql-view', 't']..['sql-view', 't', {  }], \
			 __sql_metadata:['index-meta', 't']..['index-meta', 't', {  }], \
			 __sql_metadata:['primary-key', 't']..['primary-key', 't', {  }], \
			 __sql_metadata:['link-meta', 't']..['link-meta', 't', {  }] RETURN NONE"
		);
	}

	#[test]
	fn a_removed_table_clears_every_kind_of_object_that_belongs_to_a_table() {
		let Expr::Delete(delete) = remove_table("t") else {
			panic!("a removal is a delete");
		};
		assert_eq!(
			delete.what.len(),
			Object::ALL.into_iter().filter(|object| object.in_a_table()).count()
		);
		for object in Object::ALL {
			assert_eq!(Object::of_str(object.as_str()), Some(object));
		}
	}

	#[test]
	fn every_kind_is_listed_once_and_is_named_by_its_name() {
		// Adding a kind fails to compile here until it has an index; the list must then hold it.
		let index = |kind: Kind| match kind {
			Kind::Check => 0,
			Kind::Exclusion => 1,
			Kind::ForeignKey => 2,
			Kind::HiddenIndex => 3,
			Kind::MaterializedView => 4,
			Kind::FulltextMember => 5,
			Kind::Schema => 6,
			Kind::ColumnGenerated => 7,
			Kind::ObjectComment => 8,
			Kind::RecordIdColumn => 9,
			Kind::ColumnOrder => 10,
			Kind::ColumnCollation => 11,
			Kind::TableGrant => 12,
			Kind::TableRls => 13,
			Kind::RlsPolicy => 14,
			Kind::Role => 15,
			Kind::SqlView => 16,
			Kind::SequenceMeta => 17,
			Kind::IndexMeta => 18,
			Kind::PrimaryKeyName => 19,
			Kind::LinkForeignKeyActions => 20,
		};
		let mut seen: Vec<usize> = Kind::ALL.iter().copied().map(index).collect();
		seen.sort_unstable();
		assert_eq!(seen, (0..Kind::ALL.len()).collect::<Vec<_>>());
		for kind in Kind::ALL {
			assert_eq!(Kind::of_name(kind.name()), Some(kind));
		}
	}

	#[test]
	fn every_version_is_listed_once_and_is_named_by_its_number() {
		let index = |version: Version| match version {
			Version::V1 => 0,
		};
		let mut seen: Vec<usize> = READ_VERSIONS.iter().copied().map(index).collect();
		seen.sort_unstable();
		assert_eq!(seen, (0..READ_VERSIONS.len()).collect::<Vec<_>>());
		for version in READ_VERSIONS {
			assert_eq!(Version::of_number(version.number()), Some(*version));
		}
		assert!(READ_VERSIONS.contains(&WRITE_VERSION));
	}
}
