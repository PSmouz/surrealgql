//! The catalog state a compilation depended on, checked before its code is
//! reused.
//!
//! A compilation run inside a recording of the transaction's catalog reads
//! ([`crate::kvs::catalog_reads`]) knows every catalog entry it read, by name.
//! [`CatalogDeps::resolve`] reads each of them once more, in the same
//! transaction, and keeps what identifies its state: a table's catalog
//! version — which every write of the table's definition, fields, indexes,
//! events or views mints afresh — or, for a table with no version proven
//! against its definition, the content hash of that definition; a function's content hash; a
//! parameter's and a database's definition; for a database whose tables were
//! listed, the tables it defines and the catalog versions stamped in it,
//! which stand for the state of each of its tables; and, for the `REFERENCE`
//! fields read for the records of a table, those fields. Each is kept as
//! absent where the entry does not exist, so defining it later is a change
//! too.
//!
//! [`CatalogDeps::hold`] reads the same entries through another transaction,
//! or the same one later, and answers whether every one is as it was. A
//! listed database's state is not read again by a transaction under the
//! catalog epoch it was last read under ([`Transaction::catalog_epoch`]),
//! which sees every table the database defines as that read did; it is noted
//! in the transaction's open recordings as a read of the listing all the
//! same, so a compilation that links what these deps guard depends on the
//! listing too. What it answers rests on the identities: a version is
//! answered only while the definition it was stamped beside is unchanged, so
//! one an older build in the same cluster has rewritten since is no version
//! and its table is held by content instead
//! ([`Transaction::catalog_version`]); and a catalog version is
//! minted per write and is visible only to the transaction that minted it
//! until it commits, so a state read through one transaction's uncommitted
//! DDL is never matched by another transaction until that DDL commits, and
//! never at all once it rolls back. The `REFERENCE` fields that can name a
//! record of a table are found again from those read before, reading the
//! fields only of the tables whose catalog version changed
//! ([`Transaction::reference_fields`]), and stand under a catalog epoch as a
//! listing does.
//!
//! The tables, and the databases read by name, are not read again by a
//! transaction under the catalog epoch they were last found to hold under, as
//! a listing is not. Functions and parameters are: a write of their
//! definitions does not move the epoch.
//!
//! A recording that read anything its names cannot identify
//! ([`CatalogReads::opaque`](crate::kvs::catalog_reads::CatalogReads))
//! resolves to nothing: what was compiled under it is not reused.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use surrealdb_strand::TableName;
use uuid::Uuid;

use crate::catalog::providers::{DatabaseProvider, TableProvider};
use crate::catalog::{
	DatabaseDefinition, DatabaseId, FunctionDefinition, NamespaceId, ParamDefinition,
};
use crate::kvs::Transaction;
use crate::kvs::cache::ds::FunctionSnapshot;
use crate::kvs::catalog_reads::CatalogReads;
use crate::kvs::tx::ReferenceFields;

/// The state one table was read in.
#[derive(Clone, Debug, PartialEq, Eq)]
enum TableState {
	/// Stamped with this catalog version, proven against the definition.
	Version(Uuid),
	/// No proven version, defined as this content hash.
	Content(u64),
	/// No proven version and not defined.
	Absent,
}

/// The definition a function was read as, and its content hash.
#[derive(Clone, Debug)]
struct FunctionState {
	definition: Arc<FunctionDefinition>,
	hash: u64,
}

impl PartialEq for FunctionState {
	fn eq(&self, other: &Self) -> bool {
		self.hash == other.hash
	}
}

impl Eq for FunctionState {}

/// What a compilation read of the catalog, and the state it read it in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CatalogDeps {
	tables: Vec<(NamespaceId, DatabaseId, TableName, TableState)>,
	/// The catalog epoch [`Self::tables`] were last found to hold under; every
	/// transaction under that epoch finds them so.
	tables_seen: SeenAt,
	/// Tables read by name whose database did not exist.
	missing_databases: Vec<(String, String)>,
	/// The catalog epoch [`Self::databases`] and [`Self::missing_databases`]
	/// were last found to hold under; every transaction under that epoch finds
	/// them so, since a write of a namespace's or a database's definition
	/// moves the epoch.
	databases_seen: SeenAt,
	functions: Vec<(NamespaceId, DatabaseId, String, Option<FunctionState>)>,
	params: Vec<(NamespaceId, DatabaseId, String, Option<Arc<ParamDefinition>>)>,
	databases: Vec<(String, String, Option<Arc<DatabaseDefinition>>)>,
	/// The state of every table of each database whose tables were listed,
	/// which stands for the state of each table of it read by name.
	listings: Vec<(NamespaceId, DatabaseId, DatabaseState)>,
	/// The `REFERENCE` fields of each database read for the records of a
	/// table, or of any table where it is `None`.
	references: Vec<(NamespaceId, DatabaseId, Option<TableName>, ReferencesState)>,
}

/// The `REFERENCE` fields read for the records of one table: those that can
/// name one, by the table that defines them. Compared by those fields alone.
#[derive(Clone, Debug)]
struct ReferencesState {
	fields: Referencing,
	/// The `REFERENCE` fields of every table they were found among, which a
	/// later check reads only the changed tables of again: the latest
	/// found to hold.
	read: Arc<std::sync::Mutex<Arc<ReferenceFields>>>,
	seen: SeenAt,
}

impl PartialEq for ReferencesState {
	fn eq(&self, other: &Self) -> bool {
		self.fields == other.fields
	}
}

impl Eq for ReferencesState {}

/// The `REFERENCE` fields that can name a record of a table, by the table
/// that defines them, in the database's table order.
pub(crate) type Referencing = Arc<[(TableName, Arc<[crate::catalog::FieldDefinition]>)]>;

/// Of the `REFERENCE` fields `fields` holds, those that can name a record of
/// `target`, or every one where it is `None`, by the table that defines them.
pub(crate) fn references_to(fields: &ReferenceFields, target: Option<&TableName>) -> Referencing {
	let Some(target) = target else {
		return fields.tables.iter().cloned().collect();
	};
	fields
		.tables
		.iter()
		.filter_map(|(table, declared)| {
			let can = |field: &crate::catalog::FieldDefinition| {
				field.field_kind.as_ref().is_none_or(|kind| kind.reference_can_target(target))
			};
			if declared.iter().all(can) {
				return Some((table.clone(), Arc::clone(declared)));
			}
			let kept: Arc<[crate::catalog::FieldDefinition]> =
				declared.iter().filter(|field| can(field)).cloned().collect();
			(!kept.is_empty()).then(|| (table.clone(), kept))
		})
		.collect()
}

/// The state of every table of a database: the tables it defines, the
/// catalog versions stamped in it, and the definition of each table it
/// defines that no catalog write has stamped.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DatabaseState {
	catalog: Arc<crate::kvs::tx::DatabaseCatalogState>,
	unstamped: Vec<(TableName, TableState)>,
	/// The catalog epoch of the latest transaction that read the database in
	/// this state ([`Transaction::catalog_epoch`]); every transaction under
	/// that epoch reads it so.
	seen: SeenAt,
}

/// The catalog epoch a state was last read under, or
/// [`crate::kvs::tx::NO_CATALOG_EPOCH`]. It records where a state was seen,
/// not what the state is, and compares equal to every other.
#[derive(Debug)]
struct SeenAt(std::sync::atomic::AtomicU64);

impl SeenAt {
	fn unseen() -> Self {
		Self(std::sync::atomic::AtomicU64::new(crate::kvs::tx::NO_CATALOG_EPOCH))
	}

	fn is(&self, epoch: u64) -> bool {
		self.0.load(std::sync::atomic::Ordering::Acquire) == epoch
	}

	fn set(&self, epoch: u64) {
		self.0.store(epoch, std::sync::atomic::Ordering::Release);
	}
}

impl Default for SeenAt {
	fn default() -> Self {
		Self::unseen()
	}
}

impl Clone for SeenAt {
	fn clone(&self) -> Self {
		Self(std::sync::atomic::AtomicU64::new(self.0.load(std::sync::atomic::Ordering::Acquire)))
	}
}

impl PartialEq for SeenAt {
	fn eq(&self, _: &Self) -> bool {
		true
	}
}

impl Eq for SeenAt {}

impl CatalogDeps {
	/// The state `txn` holds each entry `reads` names in; `None` for an
	/// opaque recording, or one naming an entry that cannot be read.
	pub(crate) async fn resolve(txn: &Transaction, reads: &CatalogReads) -> Option<Self> {
		if reads.opaque {
			return None;
		}
		let mut deps = Self::default();
		for (ns, db, tb) in &reads.tables {
			let state = table_state(txn, *ns, *db, tb).await?;
			deps.tables.push((*ns, *db, tb.clone(), state));
		}
		for (ns, db, tb) in &reads.named_tables {
			match txn.get_db_by_name(ns, db, None).await.ok()? {
				Some(def) => {
					let (ns, db) = (def.namespace_id, def.database_id);
					if !deps.tables.iter().any(|(n, d, t, _)| *n == ns && *d == db && t == tb) {
						let state = table_state(txn, ns, db, tb).await?;
						deps.tables.push((ns, db, tb.clone(), state));
					}
				}
				None => deps.missing_databases.push((ns.clone(), db.clone())),
			}
		}
		for (ns, db, name) in &reads.functions {
			deps.functions.push((
				*ns,
				*db,
				name.clone(),
				function_state(txn, *ns, *db, name).await?,
			));
		}
		for (ns, db, name) in &reads.params {
			deps.params.push((*ns, *db, name.clone(), param_state(txn, *ns, *db, name).await?));
		}
		for (ns, db) in &reads.databases {
			deps.databases.push((
				ns.clone(),
				db.clone(),
				txn.get_db_by_name(ns, db, None).await.ok()?,
			));
		}
		for (ns, db) in &reads.listings {
			let state = database_state(txn, *ns, *db).await?;
			// The epoch is asked after the read, which it then covers.
			if let Some(epoch) = txn.catalog_epoch() {
				state.seen.set(epoch);
			}
			deps.listings.push((*ns, *db, state));
		}
		for (ns, db, target) in &reads.references {
			let read = txn.reference_fields(*ns, *db, None).await.ok()?;
			let seen = SeenAt::unseen();
			if let Some(epoch) = txn.catalog_epoch() {
				seen.set(epoch);
			}
			deps.references.push((
				*ns,
				*db,
				target.clone(),
				ReferencesState {
					fields: references_to(&read, target.as_ref()),
					read: Arc::new(std::sync::Mutex::new(read)),
					seen,
				},
			));
		}
		// A listed database's state holds the state of each of its tables.
		let listed = &deps.listings;
		deps.tables.retain(|(ns, db, _, _)| {
			!listed.iter().any(|(listed_ns, listed_db, _)| listed_ns == ns && listed_db == db)
		});
		// The epoch is asked after the reads, which it then covers.
		if let Some(epoch) = txn.catalog_epoch() {
			deps.tables_seen.set(epoch);
			deps.databases_seen.set(epoch);
		}
		Some(deps)
	}

	/// Whether every entry is, as `txn` reads it, in the state it was
	/// resolved in.
	///
	/// A transaction under the catalog epoch the entries were last found to
	/// hold under reads them so, and reads none of them: every table,
	/// function, parameter and database the store defines moves the catalog
	/// epoch when written or removed ([`Transaction::catalog_epoch`]). The
	/// tables, functions and parameters are held by one epoch and the databases
	/// by another, each refreshed when its entries are read again.
	pub(crate) async fn hold(&self, txn: &Transaction) -> bool {
		let epoch = txn.catalog_epoch();
		let tables_hold = epoch.is_some_and(|epoch| self.tables_seen.is(epoch));
		let databases_hold = epoch.is_some_and(|epoch| self.databases_seen.is(epoch));
		if tables_hold {
			self.note_tables_functions_params(txn);
		}
		if databases_hold {
			self.note_databases(txn);
		}
		if tables_hold && databases_hold && self.listings.is_empty() && self.references.is_empty() {
			return true;
		}
		crate::exec::vm::out_of_line(|| self.hold_slow(txn, tables_hold, databases_hold)).await
	}

	/// Note the reads of the tables, functions and parameters, as a
	/// compilation holding this one compiles depending on the same entries.
	fn note_tables_functions_params(&self, txn: &Transaction) {
		for (ns, db, tb, _) in &self.tables {
			txn.note_table_read(*ns, *db, tb);
		}
		for (ns, db, name, _) in &self.functions {
			txn.note_function_read(*ns, *db, name);
		}
		for (ns, db, name, _) in &self.params {
			txn.note_param_read(*ns, *db, name);
		}
	}

	/// Note the reads of the databases, defined or not, as a compilation
	/// holding this one compiles depending on the same databases.
	fn note_databases(&self, txn: &Transaction) {
		for (ns, db) in &self.missing_databases {
			txn.note_database_read(ns, db);
		}
		for (ns, db, _) in &self.databases {
			txn.note_database_read(ns, db);
		}
	}

	async fn hold_slow(&self, txn: &Transaction, tables_hold: bool, databases_hold: bool) -> bool {
		if !tables_hold {
			for (ns, db, tb, state) in &self.tables {
				if table_state(txn, *ns, *db, tb).await.as_ref() != Some(state) {
					return false;
				}
			}
			for (ns, db, name, state) in &self.functions {
				if !function_holds(txn, *ns, *db, name, state.as_ref()).await {
					return false;
				}
			}
			for (ns, db, name, state) in &self.params {
				match param_state(txn, *ns, *db, name).await {
					Some(now) if now.as_deref() == state.as_deref() => {}
					_ => return false,
				}
			}
			if let Some(epoch) = txn.catalog_epoch() {
				self.tables_seen.set(epoch);
			}
		}
		if !databases_hold && !self.hold_databases(txn).await {
			return false;
		}
		self.hold_listings_and_references(txn).await
	}

	/// Whether every listing and `REFERENCE` entry holds.
	async fn hold_listings_and_references(&self, txn: &Transaction) -> bool {
		for (ns, db, state) in &self.listings {
			// A transaction under the epoch the state was read under reads
			// it so, with no read; any other reads it, and where it finds it
			// so under an epoch, the state is that epoch's.
			if txn.catalog_epoch().is_some_and(|epoch| state.seen.is(epoch)) {
				// What a compilation holding this one compiles depends on the
				// listing as much as if it had read it.
				txn.note_listing_read(*ns, *db);
				continue;
			}
			if database_state(txn, *ns, *db).await.as_ref() != Some(state) {
				return false;
			}
			if let Some(epoch) = txn.catalog_epoch() {
				state.seen.set(epoch);
			}
		}
		for (ns, db, target, state) in &self.references {
			// What a compilation holding this one compiles depends on the
			// same fields.
			txn.note_references_read(*ns, *db, target.as_ref());
			if txn.catalog_epoch().is_some_and(|epoch| state.seen.is(epoch)) {
				continue;
			}
			let before =
				Arc::clone(&state.read.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
			let Ok(read) = txn.reference_fields(*ns, *db, Some(&before)).await else {
				return false;
			};
			// Fields found again from the same reads of every table are the
			// same fields.
			let same = before.tables.len() == read.tables.len()
				&& before
					.tables
					.iter()
					.zip(&read.tables)
					.all(|((a, x), (b, y))| a == b && Arc::ptr_eq(x, y));
			if !same && references_to(&read, target.as_ref()) != state.fields {
				return false;
			}
			*state.read.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = read;
			if let Some(epoch) = txn.catalog_epoch() {
				state.seen.set(epoch);
			}
		}
		true
	}

	/// Whether every database read by name, defined or not, is as `txn` reads
	/// it; where it is under an epoch, that epoch's transactions read them so.
	async fn hold_databases(&self, txn: &Transaction) -> bool {
		for (ns, db) in &self.missing_databases {
			if !matches!(txn.get_db_by_name(ns, db, None).await, Ok(None)) {
				return false;
			}
		}
		for (ns, db, state) in &self.databases {
			match txn.get_db_by_name(ns, db, None).await {
				Ok(now) if now.as_deref() == state.as_deref() => {}
				_ => return false,
			}
		}
		// The epoch is asked after the reads, which it then covers.
		if let Some(epoch) = txn.catalog_epoch() {
			self.databases_seen.set(epoch);
		}
		true
	}
}

/// The state of every table `ns`/`db` defines, as `txn` reads it: two
/// scans, and the definition of each table no catalog write has stamped.
async fn database_state(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
) -> Option<DatabaseState> {
	let catalog = txn.database_catalog_state(ns, db).await.ok()?;
	let stamped: std::collections::HashSet<&TableName> =
		catalog.versions.iter().map(|(table, _)| table).collect();
	let mut unstamped = Vec::new();
	for table in catalog.tables.iter().filter(|table| !stamped.contains(table)) {
		unstamped.push((table.clone(), table_state(txn, ns, db, table).await?));
	}
	Some(DatabaseState {
		catalog,
		unstamped,
		seen: SeenAt::unseen(),
	})
}

async fn table_state(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	tb: &TableName,
) -> Option<TableState> {
	if let Some(version) = txn.catalog_version(ns, db, tb).await.ok()? {
		return Some(TableState::Version(version));
	}
	Some(match txn.get_tb(ns, db, tb, None).await.ok()? {
		Some(def) => {
			let mut hasher = DefaultHasher::new();
			def.hash(&mut hasher);
			TableState::Content(hasher.finish())
		}
		None => TableState::Absent,
	})
}

/// Whether `fn::name` is, as `txn` reads it, as `state` records it: the same
/// definition, told by the allocation the transaction cache hands out for as
/// long as the definition stands, or else by its content hash.
async fn function_holds(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	name: &str,
	state: Option<&FunctionState>,
) -> bool {
	match (txn.get_db_function(ns, db, name, None).await, state) {
		(Ok(def), Some(state)) => {
			Arc::ptr_eq(&def, &state.definition) || FunctionSnapshot::hash_of(&def) == state.hash
		}
		(Err(e), None) => matches!(
			e.downcast_ref::<crate::catalog::Error>(),
			Some(crate::catalog::Error::FcNotFound { .. })
		),
		_ => false,
	}
}

/// The definition of `fn::name`, `Some(None)` when it is not defined.
async fn function_state(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	name: &str,
) -> Option<Option<FunctionState>> {
	match txn.get_db_function(ns, db, name, None).await {
		Ok(def) => Some(Some(FunctionState {
			hash: FunctionSnapshot::hash_of(&def),
			definition: def,
		})),
		Err(e)
			if matches!(
				e.downcast_ref::<crate::catalog::Error>(),
				Some(crate::catalog::Error::FcNotFound { .. })
			) =>
		{
			Some(None)
		}
		Err(_) => None,
	}
}

/// The definition of `$name`, `Some(None)` when it is not defined.
async fn param_state(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	name: &str,
) -> Option<Option<Arc<ParamDefinition>>> {
	match txn.get_db_param(ns, db, name, None).await {
		Ok(def) => Some(Some(def)),
		Err(e)
			if matches!(
				e.downcast_ref::<crate::catalog::Error>(),
				Some(crate::catalog::Error::PaNotFound { .. })
			) =>
		{
			Some(None)
		}
		Err(_) => None,
	}
}

#[cfg(test)]
mod tests {

	use surrealdb_strand::TableName;

	use super::CatalogDeps;
	use crate::catalog::providers::DatabaseProvider;
	use crate::exec::operators::test_util::TestDb;
	use crate::kvs::TransactionType;

	/// The catalog deps of a read of `person`'s catalog version, resolved in a
	/// fresh read transaction of `db`.
	async fn person_deps(db: &TestDb) -> CatalogDeps {
		let txn = db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
		let def = txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined");
		let recording = txn.record_catalog_reads();
		txn.catalog_version(def.namespace_id, def.database_id, &TableName::new("person"))
			.await
			.expect("read");
		let reads = recording.finish();
		let deps = CatalogDeps::resolve(&txn, &reads).await.expect("resolved");
		txn.cancel().await.expect("cancelled");
		deps
	}

	async fn holds(db: &TestDb, deps: &CatalogDeps) -> bool {
		let txn = db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
		let recording = txn.record_catalog_reads();
		let held = deps.hold(&txn).await;
		let reads = recording.finish();
		assert_eq!(reads.tables.len(), 1, "the table is noted as read either way: {reads:?}");
		txn.cancel().await.expect("cancelled");
		held
	}

	/// The catalog deps of a read of database `db` of namespace `test` by
	/// name, resolved in a fresh read transaction of `test_db`.
	async fn database_deps(test_db: &TestDb, db: &str) -> CatalogDeps {
		let txn =
			test_db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
		let recording = txn.record_catalog_reads();
		txn.get_db_by_name("test", db, None).await.expect("read");
		let reads = recording.finish();
		let deps = CatalogDeps::resolve(&txn, &reads).await.expect("resolved");
		txn.cancel().await.expect("cancelled");
		deps
	}

	async fn holds_database(test_db: &TestDb, deps: &CatalogDeps) -> bool {
		let txn =
			test_db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
		let recording = txn.record_catalog_reads();
		let held = deps.hold(&txn).await;
		let reads = recording.finish();
		assert_eq!(reads.databases.len(), 1, "the database is noted as read either way: {reads:?}");
		txn.cancel().await.expect("cancelled");
		held
	}

	#[tokio::test]
	async fn databases_held_under_an_epoch_are_not_read_again_until_the_catalog_changes() {
		let db = TestDb::new("DEFINE TABLE person SCHEMALESS").await;
		let deps = database_deps(&db, "test").await;
		let txn = db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
		let epoch = txn.catalog_epoch().expect("a sole writer's transaction names its epoch");
		txn.cancel().await.expect("cancelled");
		assert!(
			deps.databases_seen.is(epoch),
			"resolving records the epoch the databases were read under"
		);
		assert!(holds_database(&db, &deps).await);
		assert!(holds_database(&db, &deps).await, "held again under the same epoch");

		db.run("DEFINE DATABASE OVERWRITE test COMMENT 'changed'").await;
		assert!(!holds_database(&db, &deps).await, "a database redefined is a change");

		let deps = database_deps(&db, "other").await;
		assert!(holds_database(&db, &deps).await);
		db.run("DEFINE DATABASE other").await;
		assert!(!holds_database(&db, &deps).await, "a database defined where none was is a change");

		let deps = database_deps(&db, "other").await;
		assert!(holds_database(&db, &deps).await);
		db.run("REMOVE DATABASE other").await;
		assert!(!holds_database(&db, &deps).await, "a database removed is a change");
	}

	/// A function or parameter defined after its absence was read is a change
	/// under any epoch, since its definition does not move the epoch.
	#[tokio::test]
	async fn functions_and_params_are_read_again_whatever_the_epoch() {
		let db = TestDb::new("DEFINE TABLE person SCHEMALESS").await;
		for statement in ["DEFINE FUNCTION fn::f() { 1 }", "DEFINE PARAM $p VALUE 1"] {
			let txn =
				db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
			let def =
				txn.get_db_by_name("test", "test", None).await.expect("read").expect("defined");
			let (ns, dbid) = (def.namespace_id, def.database_id);
			let recording = txn.record_catalog_reads();
			let _ = txn.get_db_function(ns, dbid, "f", None).await;
			let _ = txn.get_db_param(ns, dbid, "p", None).await;
			let reads = recording.finish();
			let deps = CatalogDeps::resolve(&txn, &reads).await.expect("resolved");
			txn.cancel().await.expect("cancelled");
			let held = async |deps: &CatalogDeps| {
				let txn =
					db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
				let held = deps.hold(&txn).await;
				txn.cancel().await.expect("cancelled");
				held
			};
			assert!(held(&deps).await);
			db.run(statement).await;
			assert!(!held(&deps).await, "{statement} is a change");
		}
	}

	#[tokio::test]
	async fn tables_held_under_an_epoch_are_not_read_again_until_the_catalog_changes() {
		let db = TestDb::new("DEFINE TABLE person SCHEMALESS").await;
		let deps = person_deps(&db).await;
		let txn = db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
		let epoch = txn.catalog_epoch().expect("a sole writer's transaction names its epoch");
		txn.cancel().await.expect("cancelled");
		assert!(
			deps.tables_seen.is(epoch),
			"resolving records the epoch the tables were read under"
		);
		assert!(holds(&db, &deps).await);

		db.run("DEFINE FIELD name ON person TYPE string").await;
		assert!(!holds(&db, &deps).await, "a field defined on the table is a change");

		let deps = person_deps(&db).await;
		assert!(holds(&db, &deps).await);
		db.run("REMOVE TABLE person").await;
		assert!(!holds(&db, &deps).await, "a table removed is a change");

		let deps = person_deps(&db).await;
		assert!(holds(&db, &deps).await);
		db.run("DEFINE TABLE person SCHEMAFULL").await;
		assert!(!holds(&db, &deps).await, "a table defined where none was is a change");
	}
}
