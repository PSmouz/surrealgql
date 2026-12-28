//! Catalog definitions shared by the transactions of one catalog epoch.
//!
//! Where a datastore is its store's sole writer, every transaction that names
//! the same catalog epoch ([`crate::tx::Transaction::catalog_epoch`]) sees the
//! same namespaces, databases and tables, each in the same state: every commit
//! that writes one of their definitions moves the epoch. A definition one such
//! transaction read is therefore the definition every other one would read,
//! and is kept here under the epoch it was read in. An entry of an earlier
//! epoch is never answered; it stays until the cache's capacity evicts it.
//!
//! Only definitions that exist are kept: a lookup that finds nothing reads the
//! store each time. A listing is kept whole, empty or not, since an empty one
//! is what the store holds.
//!
//! A listing is a definition's neighbours, so it is kept under the same
//! contract: whatever adds, removes or rewrites a member moves the epoch.
//!
//! - The tables of a database: every write of a table definition (`DEFINE`, `ALTER` and `REMOVE
//!   TABLE`, and the rewrite of one that registers an event, a view or a live query) is a change of
//!   the `!tb` key, which marks the writing transaction as having changed the catalog
//!   (`Transaction::touches_catalog`), as does the deletion of a range that holds them.
//! - A table's fields, events and the views reading it: a write of a field (`!fd`), an event
//!   (`!ev`) or a view's registration (`!ft`) under a table, and the deletion of a range starting
//!   at the table's root or at one of those prefixes, marks the writing transaction the same way,
//!   whatever path the write takes and whether or not a catalog version is stamped with it.
//!
//! A transaction so marked names no epoch, so it neither reads what it wrote from the epoch nor
//! keeps it there.
//!
//! A table's definition is kept under its ids as well as its names.
//!
//! A table's layouts (its `!mi` ring and `!lg` generations) are kept too, empty
//! ones included. Every write of those keys moves the epoch: a mint
//! (`Transaction::mint_with_body`, reached from a stamped generation's
//! settlement and from the DDL that mints a migration) and a floor move
//! (`Transaction::move_floor`) mark the transaction as having changed the
//! catalog, and the DDL that clears a table's keys (`DEFINE TABLE ... OVERWRITE`,
//! `REMOVE TABLE`) stamps the table. Layouts are never answered to, or kept
//! from, a writeable transaction, whose reads must see its own writes.
//!
//! An index's build state is kept in one form only: that the index is settled online, under the
//! catalog epoch and the build epoch together ([`crate::tx::Transaction::build_epoch`]) and its
//! namespace, database, table and index id. The entry says that the index's durable build state
//! (`!bs`) is `Online` with no build owner, or absent while the catalog still names the index,
//! and nothing else is kept (index ids are never reused and a rename stamps the catalog, so the
//! id alone names the index): a building, closing, failed, replaced or retired index is read from
//! the store each time. Every commit that writes a `!bs` key or a value shape key of an index
//! (`!it`, `!ia`, `!ir`), or deletes a range that may hold one (a phase change, a generation or
//! owner change, a heartbeat, a removal of the index or of its table), moves the build epoch, and a
//! transaction that has itself written one names none. A transaction answers or keeps the entry
//! only while it names both epochs, so the build state it would read is the build state the entry
//! was read from.
//!
//! The value shapes a settled online B-tree index has stored (its `!it` marker, `!ia` and `!ir`
//! keys) are kept per index under the same pair of epochs, and only for an index the online entry
//! above names. Every writer of those keys moves the build epoch by writing them, and the
//! following also hold:
//!
//! - `Transaction::record_index_shapes` for a document write (`!ia`) stamps the table's catalog
//!   version in the same transaction, which moves the catalog epoch.
//! - `Transaction::track_index_shapes` (`!it` and `!ir`, at the beginning of a build) runs in the
//!   builder's transaction after `maintain_build_ownership` has rewritten the index's `!bs` in it,
//!   which moves the build epoch, and after `wipe_index_data` has deleted the index's range, which
//!   holds the same keys.
//! - `Transaction::record_index_shapes` for a build (`!ir`) runs between the `!bs` write that left
//!   `Online` and the one that returns to it, so no entry is kept or served for the index.
//! - A deletion of an index's range is a build's wipe or the cleanup of a retired build, each with
//!   a `!bs` write in the same transaction, or the cleanup of a removed index, which the catalog no
//!   longer names: the removal stamped it, and index ids are never reused.
//!
//! A transaction that has written a shape key of its own neither answers nor keeps shapes from the
//! epochs: a build's recording stamps nothing, so it still names both, and a rollback to a save
//! point could otherwise return its reads to the snapshot's shapes while an enclosing write stands.
//!
//! What a database's catalog state names (its table keys, and the catalog versions proven against
//! them) and which tables its `REFERENCE` fields can target are pure functions of its table
//! definitions (`!tb`), version stamps (`!cv`) and field definitions (`!fd`). They are kept whole
//! under the catalog epoch, on the same contract as the listings above: a write of a table
//! definition marks the writing transaction as having changed the catalog, a stamp writes `!cv`
//! and counts, and a write of a field marks it.

use std::sync::Arc;

use quick_cache::sync::Cache;
use quick_cache::{Equivalent, UnitWeighter};
use surrealdb_catalog::{DatabaseId, IndexId, NamespaceId};
use surrealdb_strand::TableName;

use crate::values::catalog_version::CatalogObjectKind;

/// How many definitions the cache keeps, across epochs.
const CAPACITY: usize = 8192;

#[derive(Hash, Eq, PartialEq)]
enum Key {
	Namespace(u64, String),
	Database(u64, String, String),
	Table(u64, String, String, TableName),
	Version(u64, NamespaceId, DatabaseId, TableName),
	Layouts(u64, NamespaceId, DatabaseId, TableName),
	TableById(u64, NamespaceId, DatabaseId, TableName),
	Tables(u64, NamespaceId, DatabaseId),
	Events(u64, NamespaceId, DatabaseId, TableName),
	Fields(u64, NamespaceId, DatabaseId, TableName),
	Views(u64, NamespaceId, DatabaseId, TableName),
	OnlineIndex(u64, u64, NamespaceId, DatabaseId, TableName, IndexId),
	IndexShapes(u64, u64, NamespaceId, DatabaseId, TableName, IndexId),
	CatalogState(u64, NamespaceId, DatabaseId),
	ReferenceTargets(u64, NamespaceId, DatabaseId),
	Function(u64, NamespaceId, DatabaseId, String),
	FunctionSnapshot(u64, NamespaceId, DatabaseId, String),
	Param(u64, NamespaceId, DatabaseId, String),
	ObjectVersion(u64, NamespaceId, DatabaseId, CatalogObjectKind, String, String),
	FunctionMemo(u64, NamespaceId, DatabaseId, u64, String),
}

/// A borrowed [`Key`].
#[derive(Clone, Copy, Hash)]
pub(crate) enum Lookup<'a> {
	Namespace(u64, &'a str),
	Database(u64, &'a str, &'a str),
	Table(u64, &'a str, &'a str, &'a TableName),
	Version(u64, NamespaceId, DatabaseId, &'a TableName),
	Layouts(u64, NamespaceId, DatabaseId, &'a TableName),
	TableById(u64, NamespaceId, DatabaseId, &'a TableName),
	Tables(u64, NamespaceId, DatabaseId),
	Events(u64, NamespaceId, DatabaseId, &'a TableName),
	Fields(u64, NamespaceId, DatabaseId, &'a TableName),
	Views(u64, NamespaceId, DatabaseId, &'a TableName),
	/// An index read as settled online under a catalog epoch and a build epoch.
	OnlineIndex(u64, u64, NamespaceId, DatabaseId, &'a TableName, IndexId),
	/// The value shapes of an index settled online, under a catalog epoch and a build epoch.
	IndexShapes(u64, u64, NamespaceId, DatabaseId, &'a TableName, IndexId),
	/// What identifies the catalog of every table of a database.
	CatalogState(u64, NamespaceId, DatabaseId),
	/// Which tables the `REFERENCE` fields of a database can target.
	ReferenceTargets(u64, NamespaceId, DatabaseId),
	/// A `DEFINE FUNCTION` read under a catalog epoch.
	Function(u64, NamespaceId, DatabaseId, &'a str),
	/// A compiled `FunctionSnapshot` read under a catalog epoch.
	FunctionSnapshot(u64, NamespaceId, DatabaseId, &'a str),
	/// A `DEFINE PARAM` read under a catalog epoch.
	Param(u64, NamespaceId, DatabaseId, &'a str),
	/// A `CatalogObject` version (`!ov`) proven under a catalog epoch.
	ObjectVersion(u64, NamespaceId, DatabaseId, CatalogObjectKind, &'a str, &'a str),
	/// A pure function-call-graph memo (mutability or effect summary) keyed by
	/// `(epoch, ns, db, tag, name)`.
	FunctionMemo(u64, NamespaceId, DatabaseId, u64, &'a str),
}

impl Key {
	/// The catalog epoch this key is kept under.
	fn epoch(&self) -> u64 {
		match self {
			Self::Namespace(e, ..)
			| Self::Database(e, ..)
			| Self::Table(e, ..)
			| Self::Version(e, ..)
			| Self::Layouts(e, ..)
			| Self::TableById(e, ..)
			| Self::Tables(e, ..)
			| Self::Events(e, ..)
			| Self::Fields(e, ..)
			| Self::Views(e, ..)
			| Self::OnlineIndex(e, ..)
			| Self::IndexShapes(e, ..)
			| Self::CatalogState(e, ..)
			| Self::ReferenceTargets(e, ..)
			| Self::Function(e, ..)
			| Self::FunctionSnapshot(e, ..)
			| Self::Param(e, ..)
			| Self::ObjectVersion(e, ..)
			| Self::FunctionMemo(e, ..) => *e,
		}
	}
}

impl Lookup<'_> {
	/// The catalog epoch this lookup is answered under.
	fn epoch(&self) -> u64 {
		match self {
			Self::Namespace(e, ..)
			| Self::Database(e, ..)
			| Self::Table(e, ..)
			| Self::Version(e, ..)
			| Self::Layouts(e, ..)
			| Self::TableById(e, ..)
			| Self::Tables(e, ..)
			| Self::Events(e, ..)
			| Self::Fields(e, ..)
			| Self::Views(e, ..)
			| Self::OnlineIndex(e, ..)
			| Self::IndexShapes(e, ..)
			| Self::CatalogState(e, ..)
			| Self::ReferenceTargets(e, ..)
			| Self::Function(e, ..)
			| Self::FunctionSnapshot(e, ..)
			| Self::Param(e, ..)
			| Self::ObjectVersion(e, ..)
			| Self::FunctionMemo(e, ..) => *e,
		}
	}
}

impl Equivalent<Key> for Lookup<'_> {
	fn equivalent(&self, key: &Key) -> bool {
		match self {
			Self::Namespace(e, ns) => {
				matches!(key, Key::Namespace(ke, kns) if e == ke && *ns == kns)
			}
			Self::Database(e, ns, db) => {
				matches!(key, Key::Database(ke, kns, kdb) if e == ke && *ns == kns && *db == kdb)
			}
			Self::Table(e, ns, db, tb) => {
				matches!(
					key,
					Key::Table(ke, kns, kdb, ktb)
						if e == ke && *ns == kns && *db == kdb && *tb == ktb
				)
			}
			Self::Version(e, ns, db, tb) => {
				matches!(
					key,
					Key::Version(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Layouts(e, ns, db, tb) => {
				matches!(
					key,
					Key::Layouts(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::TableById(e, ns, db, tb) => {
				matches!(
					key,
					Key::TableById(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Tables(e, ns, db) => {
				matches!(key, Key::Tables(ke, kns, kdb) if e == ke && ns == kns && db == kdb)
			}
			Self::Events(e, ns, db, tb) => {
				matches!(
					key,
					Key::Events(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Fields(e, ns, db, tb) => {
				matches!(
					key,
					Key::Fields(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::Views(e, ns, db, tb) => {
				matches!(
					key,
					Key::Views(ke, kns, kdb, ktb)
						if e == ke && ns == kns && db == kdb && *tb == ktb
				)
			}
			Self::OnlineIndex(e, b, ns, db, tb, ix) => {
				matches!(
					key,
					Key::OnlineIndex(ke, kb, kns, kdb, ktb, kix)
						if e == ke && b == kb && ns == kns && db == kdb && *tb == ktb && ix == kix
				)
			}
			Self::IndexShapes(e, b, ns, db, tb, ix) => {
				matches!(
					key,
					Key::IndexShapes(ke, kb, kns, kdb, ktb, kix)
						if e == ke && b == kb && ns == kns && db == kdb && *tb == ktb && ix == kix
				)
			}
			Self::CatalogState(e, ns, db) => {
				matches!(key, Key::CatalogState(ke, kns, kdb) if e == ke && ns == kns && db == kdb)
			}
			Self::ReferenceTargets(e, ns, db) => {
				matches!(
					key,
					Key::ReferenceTargets(ke, kns, kdb) if e == ke && ns == kns && db == kdb
				)
			}
			Self::Function(e, ns, db, fc) => {
				matches!(
					key,
					Key::Function(ke, kns, kdb, kfc)
						if e == ke && ns == kns && db == kdb && *fc == kfc
				)
			}
			Self::FunctionSnapshot(e, ns, db, fc) => {
				matches!(
					key,
					Key::FunctionSnapshot(ke, kns, kdb, kfc)
						if e == ke && ns == kns && db == kdb && *fc == kfc
				)
			}
			Self::Param(e, ns, db, pa) => {
				matches!(
					key,
					Key::Param(ke, kns, kdb, kpa)
						if e == ke && ns == kns && db == kdb && *pa == kpa
				)
			}
			Self::ObjectVersion(e, ns, db, kind, name, sub) => {
				matches!(
					key,
					Key::ObjectVersion(ke, kns, kdb, kkind, kname, ksub)
						if e == ke
							&& ns == kns
							&& db == kdb
							&& kind == kkind
							&& *name == kname
							&& *sub == ksub
				)
			}
			Self::FunctionMemo(e, ns, db, tag, fc) => {
				matches!(
					key,
					Key::FunctionMemo(ke, kns, kdb, ktag, kfc)
						if e == ke && ns == kns && db == kdb && tag == ktag && *fc == kfc
				)
			}
		}
	}
}

impl From<Lookup<'_>> for Key {
	fn from(lookup: Lookup<'_>) -> Self {
		match lookup {
			Lookup::Namespace(e, ns) => Key::Namespace(e, ns.to_owned()),
			Lookup::Database(e, ns, db) => Key::Database(e, ns.to_owned(), db.to_owned()),
			Lookup::Table(e, ns, db, tb) => Key::Table(e, ns.to_owned(), db.to_owned(), tb.clone()),
			Lookup::Version(e, ns, db, tb) => Key::Version(e, ns, db, tb.clone()),
			Lookup::Layouts(e, ns, db, tb) => Key::Layouts(e, ns, db, tb.clone()),
			Lookup::TableById(e, ns, db, tb) => Key::TableById(e, ns, db, tb.clone()),
			Lookup::Tables(e, ns, db) => Key::Tables(e, ns, db),
			Lookup::Events(e, ns, db, tb) => Key::Events(e, ns, db, tb.clone()),
			Lookup::Fields(e, ns, db, tb) => Key::Fields(e, ns, db, tb.clone()),
			Lookup::Views(e, ns, db, tb) => Key::Views(e, ns, db, tb.clone()),
			Lookup::OnlineIndex(e, b, ns, db, tb, ix) => {
				Key::OnlineIndex(e, b, ns, db, tb.clone(), ix)
			}
			Lookup::IndexShapes(e, b, ns, db, tb, ix) => {
				Key::IndexShapes(e, b, ns, db, tb.clone(), ix)
			}
			Lookup::CatalogState(e, ns, db) => Key::CatalogState(e, ns, db),
			Lookup::ReferenceTargets(e, ns, db) => Key::ReferenceTargets(e, ns, db),
			Lookup::Function(e, ns, db, fc) => Key::Function(e, ns, db, fc.to_owned()),
			Lookup::FunctionSnapshot(e, ns, db, fc) => {
				Key::FunctionSnapshot(e, ns, db, fc.to_owned())
			}
			Lookup::Param(e, ns, db, pa) => Key::Param(e, ns, db, pa.to_owned()),
			Lookup::ObjectVersion(e, ns, db, kind, name, sub) => {
				Key::ObjectVersion(e, ns, db, kind, name.to_owned(), sub.to_owned())
			}
			Lookup::FunctionMemo(e, ns, db, tag, fc) => {
				Key::FunctionMemo(e, ns, db, tag, fc.to_owned())
			}
		}
	}
}

/// How many definitions a thread keeps copies of, across catalogs and epochs.
const LOCAL_SLOTS: usize = 64;

/// The catalog definitions read under each catalog epoch, by the epoch and
/// what names them.
///
/// A definition read through [`Self::get_local`] is also copied into the
/// reading thread, which then answers the same lookup from its copy. A thread
/// keeps a bounded number of copies, and makes at most one for each of them
/// an epoch; a lookup with no room for a copy is answered from the shared
/// entry. A thread that read a definition from the store and kept it through
/// [`Self::insert_local`] holds that allocation in place of a copy. Threads
/// reading the same definition at once then neither probe the shared cache
/// nor count references on one allocation. A copy is answered under the same
/// contract as the entry it was copied from: it names the catalog it was read
/// through and the epoch, and the definition of an epoch never changes.
pub(crate) struct EpochCatalog {
	/// Unique among the catalogs of this process, so that a thread's copies
	/// are answered only through the catalog they were read through.
	id: u64,
	entries: Cache<Key, Arc<dyn std::any::Any + Send + Sync>, UnitWeighter>,
}

impl Default for EpochCatalog {
	fn default() -> Self {
		static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
		Self {
			id: NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
			entries: Cache::with_weighter(CAPACITY, CAPACITY as u64, UnitWeighter),
		}
	}
}

/// A thread's copy of a definition, with the catalog and key it was read under.
struct LocalCopy {
	catalog: u64,
	key: Key,
	value: Arc<dyn std::any::Any + Send + Sync>,
}

thread_local! {
	/// This thread's copies, each in the slot its catalog and key hash to.
	static LOCAL: std::cell::RefCell<[Option<LocalCopy>; LOCAL_SLOTS]> =
		const { std::cell::RefCell::new([const { None }; LOCAL_SLOTS]) };
}

impl LocalCopy {
	/// Whether this copy is kept over a copy for `lookup` of `catalog`: it is
	/// a copy of the same catalog at the same epoch or a later one. Epochs only
	/// move forward, so a copy is displaced at most once by each later epoch,
	/// whatever order lookups of earlier epochs arrive in.
	fn kept_over(&self, catalog: u64, lookup: &Lookup<'_>) -> bool {
		self.catalog == catalog && self.key.epoch() >= lookup.epoch()
	}
}

impl EpochCatalog {
	/// The definition kept for `lookup`, as a `T`.
	pub(crate) fn get<T: Send + Sync + 'static>(&self, lookup: &Lookup<'_>) -> Option<Arc<T>> {
		self.entries.get(lookup).and_then(|held| held.downcast::<T>().ok())
	}

	/// The definition kept for `lookup`, as a `T`, answered from this thread's
	/// copy where it holds one, and otherwise copied into this thread from the
	/// shared entry.
	pub(crate) fn get_local<T: Clone + Send + Sync + 'static>(
		&self,
		lookup: &Lookup<'_>,
	) -> Option<Arc<T>> {
		let slot = self.slot(lookup);
		let held = LOCAL
			.try_with(|local| {
				let local = local.borrow();
				local[slot]
					.as_ref()
					.filter(|copy| copy.catalog == self.id && lookup.equivalent(&copy.key))
					.and_then(|copy| Arc::clone(&copy.value).downcast::<T>().ok())
			})
			.ok()
			.flatten();
		if held.is_some() {
			return held;
		}
		let shared = self.get::<T>(lookup)?;
		let copied = LOCAL
			.try_with(|local| {
				let mut local = local.borrow_mut();
				let held = &mut local[slot];
				if held.as_ref().is_some_and(|copy| copy.kept_over(self.id, lookup)) {
					return None;
				}
				let copy = Arc::new(T::clone(&shared));
				*held = Some(LocalCopy {
					catalog: self.id,
					key: (*lookup).into(),
					value: Arc::clone(&copy) as Arc<dyn std::any::Any + Send + Sync>,
				});
				Some(copy)
			})
			.ok()
			.flatten();
		Some(copied.unwrap_or(shared))
	}

	/// Keep `value` for `lookup`.
	pub(crate) fn insert<T: Send + Sync + 'static>(&self, lookup: Lookup<'_>, value: Arc<T>) {
		self.entries.insert(lookup.into(), value);
	}

	/// Keep `value` for `lookup`, and answer this thread's next
	/// [`Self::get_local`] of it with `value` itself, as a copy would be, so a
	/// thread that read a definition from the store is answered the same
	/// allocation until its epoch moves.
	pub(crate) fn insert_local<T: Send + Sync + 'static>(&self, lookup: Lookup<'_>, value: Arc<T>) {
		let slot = self.slot(&lookup);
		let _ = LOCAL.try_with(|local| {
			let mut local = local.borrow_mut();
			let held = &mut local[slot];
			if !held.as_ref().is_some_and(|copy| copy.kept_over(self.id, &lookup)) {
				*held = Some(LocalCopy {
					catalog: self.id,
					key: lookup.into(),
					value: Arc::clone(&value) as Arc<dyn std::any::Any + Send + Sync>,
				});
			}
		});
		self.entries.insert(lookup.into(), value);
	}

	/// The slot of this thread's copies `lookup` of this catalog is kept in.
	fn slot(&self, lookup: &Lookup<'_>) -> usize {
		use std::hash::{Hash, Hasher};
		let mut hasher = std::hash::DefaultHasher::new();
		self.id.hash(&mut hasher);
		lookup.hash(&mut hasher);
		(hasher.finish() as usize) % LOCAL_SLOTS
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use super::{EpochCatalog, Lookup};

	/// A thread answers a lookup from its own copy, which is not the shared
	/// entry, and answers the same copy until the epoch moves.
	#[test]
	fn a_thread_answers_from_its_own_copy_of_the_epoch() {
		let catalog = EpochCatalog::default();
		catalog.insert(Lookup::Namespace(1, "ns"), Arc::new(String::from("one")));
		let shared = catalog.get::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		let first = catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		let again = catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		assert_eq!(*first, "one");
		assert!(!Arc::ptr_eq(&first, &shared), "a copy of its own");
		assert!(Arc::ptr_eq(&first, &again), "answered from the copy");
		assert!(catalog.get_local::<String>(&Lookup::Namespace(2, "ns")).is_none());
	}

	/// A copy is answered only through the catalog it was read through.
	#[test]
	fn a_copy_is_answered_only_through_its_catalog() {
		let first = EpochCatalog::default();
		let second = EpochCatalog::default();
		first.insert(Lookup::Namespace(1, "ns"), Arc::new(String::from("first")));
		second.insert(Lookup::Namespace(1, "ns"), Arc::new(String::from("second")));
		assert_eq!(*first.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept"), "first");
		assert_eq!(
			*second.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept"),
			"second"
		);
		assert_eq!(*first.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept"), "first");
	}

	/// Lookups of one epoch beyond what a thread keeps are answered from the
	/// shared entries, without displacing the copies already made.
	#[test]
	fn lookups_beyond_the_copies_are_answered_from_the_shared_entries() {
		let catalog = EpochCatalog::default();
		let names: Vec<String> = (0..4 * super::LOCAL_SLOTS).map(|n| format!("ns{n}")).collect();
		for name in &names {
			catalog.insert(Lookup::Namespace(1, name), Arc::new(name.clone()));
		}
		for _ in 0..2 {
			for name in &names {
				let held = catalog.get_local::<String>(&Lookup::Namespace(1, name)).expect("kept");
				assert_eq!(&*held, name);
			}
		}
	}

	/// A thread that kept what it read is answered that allocation, not a copy.
	#[test]
	fn a_thread_that_kept_a_definition_is_answered_it() {
		let catalog = EpochCatalog::default();
		let read = Arc::new(String::from("read"));
		catalog.insert_local(Lookup::Namespace(1, "ns"), Arc::clone(&read));
		let held = catalog.get_local::<String>(&Lookup::Namespace(1, "ns")).expect("kept");
		assert!(Arc::ptr_eq(&held, &read));
	}

	/// A copy is kept over a lookup of the same catalog at its epoch or an
	/// earlier one, and displaced by a later epoch or another catalog.
	#[test]
	fn a_copy_gives_way_only_to_a_later_epoch_or_another_catalog() {
		let copy = super::LocalCopy {
			catalog: 7,
			key: Lookup::Namespace(5, "ns").into(),
			value: Arc::new(()),
		};
		assert!(copy.kept_over(7, &Lookup::Namespace(5, "other")));
		assert!(copy.kept_over(7, &Lookup::Namespace(4, "ns")));
		assert!(!copy.kept_over(7, &Lookup::Namespace(6, "ns")));
		assert!(!copy.kept_over(8, &Lookup::Namespace(5, "ns")));
	}
}
