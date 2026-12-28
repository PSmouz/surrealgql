//! The compile cache: compiled units, served by the catalog object they were
//! compiled from.
//!
//! A unit is code compiled from one catalog object's definition: a function
//! body with its `PERMISSIONS` predicate, a table's read. The node keeps it
//! under a [`UnitKey`]: the namespace and database, by name and by id; the
//! object, by kind and name; the version the object's definition was read at
//! ([`ObjectVersion`]); and the identity of the build that compiled it
//! ([`BuildId`]). A unit is derived state, never part of the catalog: it may be
//! dropped at any time, and is compiled again from the definition.
//!
//! **Principal-generic.** Nothing that tells one caller from another is in
//! the key. A key holds one compilation per frame it is linked into
//! ([`UnitFrame`]): the class of the principal
//! ([`super::program::PrincipalClass`]), not its identity, and the permission
//! contract — whether permissions are suppressed, and whether reads are
//! checked. Every principal of a class is served the one compilation, which
//! is the code it would compile itself, and the frames inside it admit the
//! class, so a run under a principal of another class fails closed. The
//! `AUTH LIMIT` cap, the `PERMISSIONS` predicate, the capability to call a
//! function and the computation-depth budget are applied by the run, against
//! the run's principal: a unit is compiled at the depth of a call made from a
//! statement, and binds only its own arguments, whatever surrounds the call.
//!
//! **Single flight.** The first request for a key and frame compiles; a
//! request for it while that compilation runs waits for it and takes its
//! result, so concurrent requests compile once. A compilation that requests
//! another unit while it compiles never waits on a flight it does not lead:
//! it takes a unit already compiled, or compiles one itself and keeps it as a
//! flight's leader would, so two compilations that request each other's units
//! never wait on each other.
//!
//! **What else a unit depends on.** A unit's code may hold what its
//! compilation read of catalog objects other than its own — the tables its
//! reads plan against, the bodies of the functions it calls, which bundle
//! with it — and the values its binding folded in from the planning context.
//! Those are kept with it ([`CatalogDeps`], [`ContextDeps`]) and checked when
//! it is served; a unit whose dependencies no longer hold for the requesting
//! transaction is compiled again, and replaces the one kept. A compilation
//! whose dependencies cannot be named is not kept.
//!
//! What a transaction's uncommitted DDL defines is read under versions no
//! other transaction sees until it commits ([`crate::kvs::Transaction`]'s
//! catalog versions are minted afresh per write), so a unit compiled against
//! it is served to no other transaction, and to none once it rolls back.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arc_swap::ArcSwap;
use uuid::Uuid;

use super::program::{FrameRef, ISA_VERSION, UnitFrame};
use super::units::{CapabilitiesId, ContextDeps};
use crate::catalog::{DatabaseId, NamespaceId};
use crate::exec::catalog_deps::CatalogDeps;

/// The identity of the build a unit was compiled by: the instruction set
/// and the release, which name the compiler and the instructions together,
/// and the capabilities the node runs under, which compilation folds where it
/// can. Two builds, or two configurations of one node, share no unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BuildId {
	isa: u32,
	release: &'static str,
	capabilities: CapabilitiesId,
}

impl std::hash::Hash for BuildId {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		self.as_ref().hash(state);
	}
}

/// A [`BuildId`] borrowing the capabilities it names: equal to, and hashing as, the build it
/// stands for.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BuildRef<'a> {
	isa: u32,
	release: &'static str,
	capabilities: &'a Arc<crate::dbs::Capabilities>,
}

impl<'a> BuildRef<'a> {
	/// This build, under `capabilities`.
	pub(crate) fn current(capabilities: &'a Arc<crate::dbs::Capabilities>) -> Self {
		Self {
			isa: ISA_VERSION,
			release: env!("CARGO_PKG_VERSION"),
			capabilities,
		}
	}

	fn into_owned(self) -> BuildId {
		BuildId {
			isa: self.isa,
			release: self.release,
			capabilities: CapabilitiesId::new(Arc::clone(self.capabilities)),
		}
	}
}

impl PartialEq for BuildRef<'_> {
	fn eq(&self, other: &Self) -> bool {
		self.isa == other.isa
			&& self.release == other.release
			&& Arc::ptr_eq(self.capabilities, other.capabilities)
	}
}

impl std::hash::Hash for BuildRef<'_> {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		self.isa.hash(state);
		self.release.hash(state);
		Arc::as_ptr(self.capabilities).hash(state);
	}
}

impl BuildId {
	/// This build, under `capabilities`.
	pub(crate) fn current(capabilities: Arc<crate::dbs::Capabilities>) -> Self {
		Self {
			isa: ISA_VERSION,
			release: env!("CARGO_PKG_VERSION"),
			capabilities: CapabilitiesId::new(capabilities),
		}
	}

	pub(crate) fn as_ref(&self) -> BuildRef<'_> {
		BuildRef {
			isa: self.isa,
			release: self.release,
			capabilities: self.capabilities.capabilities(),
		}
	}
}

/// The version an object's definition was read at: the catalog version its
/// writes stamp, or, for a definition no write of this build has stamped, a
/// hash of its content.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ObjectVersion {
	Stamped(Uuid),
	Content(u64),
	/// Code the query text carries — a closure literal — rather than the
	/// catalog: identified by the object's own key, its reads of the catalog
	/// checked as dependencies.
	Inline,
}

/// The class of the value a kept request statement reads as its source when
/// it runs (`FROM $name`), or as the target of its write (`UPDATE $name`):
/// what the statement is kept under besides its text, so a value of another
/// class is never served the compilation kept for this one. The compilation
/// reads the value when it runs and holds none of it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum SourceClass {
	/// A record id of the table, whose key names one record.
	Record(crate::val::TableName),
	/// An array whose every element is such a record id, by the tables they
	/// name, sorted and each named once; empty for an empty array.
	Records(Vec<crate::val::TableName>),
	/// The table itself, which a `CREATE` generates the id of a record in.
	Table(crate::val::TableName),
}

impl SourceClass {
	/// The one table every value of the class names a record of, or is.
	pub(crate) fn table(&self) -> Option<&crate::val::TableName> {
		match self {
			SourceClass::Record(table) | SourceClass::Table(table) => Some(table),
			SourceClass::Records(tables) => match tables.as_slice() {
				[table] => Some(table),
				_ => None,
			},
		}
	}
}

/// A statement's plan as a unit key holds it: shared by every request that runs the statement,
/// with its hash and the parameters it names taken once.
///
/// Two keys of the same shared plan are equal without comparing the plans, and hashing one writes
/// the hash taken when it was made, so a lookup does not walk the plan.
#[derive(Clone, Debug)]
pub(crate) struct KeptOp(Arc<KeptOpInner>);

struct KeptOpInner {
	op: Arc<crate::expr::logical::LogicalOp>,
	hash: u64,
	params: std::sync::OnceLock<std::collections::BTreeSet<String>>,
	uses: std::sync::OnceLock<super::serve::ParamUses>,
	/// The unit the plan was last served as by a cache, with what it was served for
	/// ([`UnitCache::get_or_compile_memo`]).
	served: arc_swap::ArcSwapOption<Served>,
}

impl std::fmt::Debug for KeptOpInner {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("KeptOpInner")
			.field("op", &self.op)
			.field("hash", &self.hash)
			.finish_non_exhaustive()
	}
}

/// The unit a statement's plan was last served as, and the request it was served for: the cache,
/// every part of the key but the plan, which is the plan holding it, and the frame.
///
/// It names the plan only through the slot that holds it, so the unit kept here keeps no plan
/// alive that would keep it.
struct Served {
	/// The [`UnitCache::id`] of the cache that served it, which a request of another cache does
	/// not match.
	cache: u64,
	ns: String,
	db: String,
	ids: (NamespaceId, DatabaseId),
	depth: u32,
	import: bool,
	shadowed: Vec<String>,
	binds_rows: bool,
	sources: Vec<(String, SourceClass)>,
	version: ObjectVersion,
	build: BuildId,
	frame: UnitFrame,
	/// The `Kept<V>` of the cache that served it.
	unit: Arc<dyn std::any::Any + Send + Sync>,
}

impl Served {
	/// Whether a request of `cache` for the statement under `key` in `frame` asks for what this
	/// was served for. The plan of `key` is the one holding this, which the caller has matched.
	fn serves(&self, cache: u64, key: &UnitKeyRef<'_>, frame: FrameRef<'_>) -> bool {
		let ObjectRef::Statement {
			depth,
			import,
			shadowed,
			binds_rows,
			sources,
			..
		} = key.object
		else {
			return false;
		};
		self.cache == cache
			&& self.ids == key.ids
			&& self.depth == depth
			&& self.import == import
			&& self.binds_rows == binds_rows
			&& self.version == key.version
			&& self.ns == key.ns
			&& self.db == key.db
			&& self.build.as_ref() == key.build
			&& frame.is(&self.frame)
			&& self.shadowed == shadowed
			&& self.sources == sources
	}
}

impl KeptOp {
	pub(crate) fn new(op: Arc<crate::expr::logical::LogicalOp>) -> Self {
		use std::hash::{Hash, Hasher};
		let mut hasher = std::hash::DefaultHasher::new();
		op.hash(&mut hasher);
		Self(Arc::new(KeptOpInner {
			op,
			hash: hasher.finish(),
			params: std::sync::OnceLock::new(),
			uses: std::sync::OnceLock::new(),
			served: arc_swap::ArcSwapOption::empty(),
		}))
	}

	/// The plan.
	pub(crate) fn op(&self) -> &Arc<crate::expr::logical::LogicalOp> {
		&self.0.op
	}

	/// The parameters the plan names, worked out by `names` the first time they are asked for.
	pub(crate) fn params(
		&self,
		names: impl FnOnce(&crate::expr::logical::LogicalOp) -> std::collections::BTreeSet<String>,
	) -> &std::collections::BTreeSet<String> {
		self.0.params.get_or_init(|| names(&self.0.op))
	}

	/// Where the plan reads the variables it names, worked out the first time it is asked for.
	pub(crate) fn uses(&self) -> &super::serve::ParamUses {
		self.0.uses.get_or_init(|| super::serve::ParamUses::of(&self.0.op))
	}
}

impl PartialEq for KeptOp {
	fn eq(&self, other: &Self) -> bool {
		Arc::ptr_eq(&self.0, &other.0)
			|| Arc::ptr_eq(&self.0.op, &other.0.op)
			|| (self.0.hash == other.0.hash && self.0.op == other.0.op)
	}
}

impl Eq for KeptOp {}

impl std::hash::Hash for KeptOp {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		state.write_u64(self.0.hash);
	}
}

/// The catalog object a unit is compiled from.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum UnitObject {
	/// A user-defined function, by its name without `fn::`: its body, its
	/// `PERMISSIONS` predicate and the expression a call inlines.
	Function(String),
	/// A table's read: decode, the `SELECT` permission, computed fields and
	/// field permissions.
	TableRead(crate::val::TableName),
	/// The field state a table's read applies: its computed fields and, for a
	/// checked frame, its field permissions, with their statements planned,
	/// for a read at the `VERSION` stamp it names, or the current state.
	FieldState(crate::val::TableName, Option<u64>),
	/// A table's `SELECT` permission, with its statements planned, for a read
	/// at the `VERSION` stamp it names, or the current state.
	SelectPermission(crate::val::TableName, Option<u64>),
	/// A table's `UPDATE` permission, with its statements planned, as the guard on the records a
	/// locked read locks, at the `VERSION` stamp it names, or the current state.
	UpdatePermission(crate::val::TableName, Option<u64>),
	/// The unit of a closure's body, for values that capture `captured` and
	/// the row captures `rows`, lowered at re-entry depth `depth`.
	Closure {
		closure: ClosureId,
		captured: Vec<String>,
		rows: super::program::RowBits,
		depth: u32,
	},
	/// An expression reached at run time through one the program did not
	/// compile, compiled at re-entry depth `depth`, with the names `shadowed`
	/// read when it runs ([`super::serve::expr`]).
	Expr {
		expr: Arc<crate::expr::logical::LogicalExpr>,
		depth: u32,
		shadowed: Vec<String>,
	},
	/// A statement reached at run time through an expression the program did
	/// not compile — a function body, an API handler — planned at re-entry
	/// depth `depth`, with the names `shadowed` read when it runs
	/// ([`super::serve::statement`]); `binds_rows` is whether it is the value
	/// of a top-level `LET`, whose plan states that its rows arrive in the
	/// order they were bound. `sources` are the names among `shadowed` the
	/// statement reads as its source, each with the class of the value it was
	/// compiled for ([`SourceClass`]).
	Statement {
		op: KeptOp,
		depth: u32,
		import: bool,
		shadowed: Vec<String>,
		binds_rows: bool,
		sources: Vec<(String, SourceClass)>,
	},
	/// A top-level statement of a request served when it is reached, planned
	/// with the values the session's own parameters it reads hold folded in,
	/// for those values ([`super::serve::request_statement`]); `binds_rows` is
	/// whether it is the value of a top-level `LET`, whose rows the statements
	/// after it read in the order they were bound, which its plan states.
	SessionStatement {
		op: KeptOp,
		session: ArgValues,
		import: bool,
		shadowed: Vec<String>,
		binds_rows: bool,
		sources: Vec<(String, SourceClass)>,
	},
	/// A front end's plan — a GQL query `eval::gql` evaluates — compiled at
	/// re-entry depth `depth`, with the names `shadowed` read when it runs
	/// ([`super::serve::front_end`]).
	FrontEnd {
		op: Arc<crate::expr::logical::LogicalOp>,
		depth: u32,
		shadowed: Vec<String>,
	},
	/// The bundle of the stages a write that may reach any table applies to
	/// the records of `table`, or of a table the catalog does not hold where
	/// `generic`, lowered on behalf of an actor whose enforcement is `actor`
	/// where it differs from the frame's.
	StageBundle {
		set: Arc<super::units::StageSetUnit>,
		table: crate::val::TableName,
		generic: bool,
		actor: Option<bool>,
	},
	/// The order of the rows of view table `table`: the write of a view row
	/// for each action a view's maintenance settles, as the table's
	/// definitions state it ([`super::fault::view_rows`]).
	ViewRows {
		table: crate::val::TableName,
	},
	/// A call of a user-defined function, by its name without `fn::` and the
	/// number of arguments it is called with, as a late-bound statement makes
	/// it: the checks, the binding of the arguments and the body of the
	/// definition the version names ([`super::call_unit`]).
	FunctionCall(String, usize),
	/// The arm of a statement whose target is chosen when it runs, compiled
	/// for `table` and the statement shape `shape`: `shape` is
	/// [`shape::arm_key`](crate::exec::ir::cache::shape::arm_key) of the
	/// statement's `ShapeDigest`. The catalog version and the frame key it
	/// beside the object, as for every other object. Built by
	/// [`UnitObject::dynamic_target_arm`].
	// Read by the unit load of a dynamic-target arm.
	#[allow(dead_code)]
	DynamicTargetArm {
		table: crate::val::TableName,
		shape: u64,
	},
}

impl UnitObject {
	/// The arm of a dynamic-target statement compiled for `table` and the
	/// statement shape `shape`. Keyed, as every object is, by the catalog
	/// version and the frame beside it, so the cache checks it under the same
	/// `CatalogDeps` as a table read.
	#[cfg_attr(
		not(test),
		expect(
			dead_code,
			reason = "constructed by the unit load lowered for a `phys.choose` dynamic-target arm"
		)
	)]
	pub(crate) fn dynamic_target_arm(
		table: crate::val::TableName,
		shape: &crate::exec::ir::iface::premise::ShapeDigest,
	) -> Self {
		Self::DynamicTargetArm {
			table,
			shape: crate::exec::ir::cache::shape::arm_key(shape),
		}
	}
}

/// The argument values a specialised body is compiled for, as a key: a
/// SHA-256 digest of their type-exact encoding — each value's variant and,
/// for a number, its exact bits, recursively through arrays, sets, objects,
/// record ids and ranges. Two calls share a body only where their values are
/// the same values, not merely equal ones: `1`, `1.0f` and `1dec` compare
/// equal but compile to bodies that answer differently (`type::of`), as do
/// `0.0f` and `-0.0f`. The key holds the digest, not the values, so its size
/// and the cost of comparing it are fixed whatever a call brings.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArgValues {
	digest: [u8; 32],
}

impl ArgValues {
	/// The key of `values`. Returns `None` for values whose encoding (with
	/// the count of values that leads it) is longer than `max_bytes`, and
	/// for values that have no encoding (a closure). The encoding stops at
	/// `max_bytes`. A body compiled for such values is compiled for the call
	/// alone.
	pub(crate) fn of(values: &[crate::val::Value], max_bytes: usize) -> Option<Self> {
		use std::io::Write as _;

		use sha2::Digest as _;
		/// Hashes what is written, and refuses a write past `max_bytes`,
		/// which ends the encoding there.
		struct Hashing {
			hasher: sha2::Sha256,
			len: usize,
			max_bytes: usize,
		}
		impl std::io::Write for Hashing {
			fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
				self.len = self.len.saturating_add(buf.len());
				if self.len > self.max_bytes {
					return Err(std::io::ErrorKind::FileTooLarge.into());
				}
				self.hasher.update(buf);
				Ok(buf.len())
			}
			fn flush(&mut self) -> std::io::Result<()> {
				Ok(())
			}
		}
		let mut out = Hashing {
			hasher: sha2::Sha256::new(),
			len: 0,
			max_bytes,
		};
		out.write_all(&(values.len() as u64).to_le_bytes()).ok()?;
		for value in values {
			revision::SerializeRevisioned::serialize_revisioned(value, &mut out).ok()?;
		}
		Some(Self {
			digest: out.hasher.finalize().into(),
		})
	}
}

/// Whether `a` and `b` are the same value, not merely equal ones; see
/// [`crate::val::same_value`]. A value folded into compiled code stands for
/// another only where they are the same: `1` and `1.0f` compare equal, but a
/// body that folded `1` answers `type::of` with `int`.
pub(crate) fn same_value(a: &crate::val::Value, b: &crate::val::Value) -> bool {
	crate::val::same_value(a, b)
}

/// A closure as written, as a key: hashed by its digest, and equal to another
/// only where the two are the same closure, since two closures may share a
/// digest.
#[derive(Clone, Debug)]
pub(crate) struct ClosureId {
	pub(crate) closure: Arc<crate::expr::logical::LogicalClosure>,
	pub(crate) digest: super::program::ClosureDigest,
}

impl PartialEq for ClosureId {
	fn eq(&self, other: &Self) -> bool {
		self.digest == other.digest
			&& (Arc::ptr_eq(&self.closure, &other.closure) || *self.closure == *other.closure)
	}
}

impl Eq for ClosureId {}

impl std::hash::Hash for ClosureId {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		self.digest.hash(state);
	}
}

/// What the node keeps a unit under; see the module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnitKey {
	pub(crate) ns: String,
	pub(crate) db: String,
	pub(crate) ids: (NamespaceId, DatabaseId),
	pub(crate) object: UnitObject,
	pub(crate) version: ObjectVersion,
	pub(crate) build: BuildId,
}

impl UnitKey {
	/// The key, borrowed.
	pub(crate) fn as_ref(&self) -> UnitKeyRef<'_> {
		UnitKeyRef {
			ns: &self.ns,
			db: &self.db,
			ids: self.ids,
			object: ObjectRef::of(&self.object),
			version: self.version,
			build: self.build.as_ref(),
		}
	}
}

impl std::hash::Hash for UnitKey {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		self.as_ref().hash(state);
	}
}

/// A [`UnitKey`] borrowing what it holds, which a request looks a unit up by: the owned key is
/// made only where the cache keeps an entry for a key it did not hold.
///
/// A borrowed key hashes as the key it stands for, and is [`quick_cache::Equivalent`] to a key
/// exactly where it is equal to that key borrowed, so either finds the same entry.
#[derive(Clone, Copy, Debug, PartialEq, Hash)]
pub(crate) struct UnitKeyRef<'a> {
	pub(crate) ns: &'a str,
	pub(crate) db: &'a str,
	pub(crate) ids: (NamespaceId, DatabaseId),
	pub(crate) object: ObjectRef<'a>,
	pub(crate) version: ObjectVersion,
	pub(crate) build: BuildRef<'a>,
}

impl UnitKeyRef<'_> {
	fn into_owned(self) -> UnitKey {
		UnitKey {
			ns: self.ns.to_owned(),
			db: self.db.to_owned(),
			ids: self.ids,
			object: self.object.into_owned(),
			version: self.version,
			build: self.build.into_owned(),
		}
	}
}

impl quick_cache::Equivalent<UnitKey> for UnitKeyRef<'_> {
	fn equivalent(&self, key: &UnitKey) -> bool {
		*self == key.as_ref()
	}
}

/// A [`UnitObject`] as a borrowed key holds it: a statement's parts borrowed, so a request for a
/// statement clones none of the names it is keyed under; any other object as it is.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ObjectRef<'a> {
	/// [`UnitObject::Statement`], borrowed.
	Statement {
		op: &'a KeptOp,
		depth: u32,
		import: bool,
		shadowed: &'a [String],
		binds_rows: bool,
		sources: &'a [(String, SourceClass)],
	},
	/// Any object but a [`UnitObject::Statement`], which is always borrowed as its parts so that
	/// a statement has one borrowed form ([`ObjectRef::of`]).
	Other(&'a UnitObject),
}

impl<'a> ObjectRef<'a> {
	/// `object`, borrowed.
	pub(crate) fn of(object: &'a UnitObject) -> Self {
		match object {
			UnitObject::Statement {
				op,
				depth,
				import,
				shadowed,
				binds_rows,
				sources,
			} => Self::Statement {
				op,
				depth: *depth,
				import: *import,
				shadowed,
				binds_rows: *binds_rows,
				sources,
			},
			other @ (UnitObject::Function(_)
			| UnitObject::TableRead(_)
			| UnitObject::FieldState(..)
			| UnitObject::SelectPermission(..)
			| UnitObject::UpdatePermission(..)
			| UnitObject::Closure {
				..
			}
			| UnitObject::Expr {
				..
			}
			| UnitObject::SessionStatement {
				..
			}
			| UnitObject::FrontEnd {
				..
			}
			| UnitObject::StageBundle {
				..
			}
			| UnitObject::ViewRows {
				..
			}
			| UnitObject::FunctionCall(..)
			| UnitObject::DynamicTargetArm {
				..
			}) => Self::Other(other),
		}
	}

	fn into_owned(self) -> UnitObject {
		match self {
			Self::Statement {
				op,
				depth,
				import,
				shadowed,
				binds_rows,
				sources,
			} => UnitObject::Statement {
				op: op.clone(),
				depth,
				import,
				shadowed: shadowed.to_vec(),
				binds_rows,
				sources: sources.to_vec(),
			},
			Self::Other(object) => object.clone(),
		}
	}
}

impl PartialEq for ObjectRef<'_> {
	fn eq(&self, other: &Self) -> bool {
		match (self, other) {
			(
				Self::Statement {
					op,
					depth,
					import,
					shadowed,
					binds_rows,
					sources,
				},
				Self::Statement {
					op: other_op,
					depth: other_depth,
					import: other_import,
					shadowed: other_shadowed,
					binds_rows: other_binds_rows,
					sources: other_sources,
				},
			) => {
				depth == other_depth
					&& import == other_import
					&& binds_rows == other_binds_rows
					&& op == other_op
					&& shadowed == other_shadowed
					&& sources == other_sources
			}
			(Self::Other(object), Self::Other(other)) => object == other,
			_ => false,
		}
	}
}

impl std::hash::Hash for ObjectRef<'_> {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		match self {
			Self::Statement {
				op,
				depth,
				import,
				shadowed,
				binds_rows,
				sources,
			} => {
				state.write_u8(0);
				op.hash(state);
				depth.hash(state);
				import.hash(state);
				shadowed.hash(state);
				binds_rows.hash(state);
				sources.hash(state);
			}
			Self::Other(object) => {
				state.write_u8(1);
				object.hash(state);
			}
		}
	}
}

/// A compiled unit and what else its compilation depended on.
struct Kept<V> {
	value: V,
	deps: Arc<CatalogDeps>,
	context: Arc<ContextDeps>,
}

/// One compilation of a key for a frame: empty while it runs, then the unit,
/// or `None` for a compilation that could not be kept.
struct Flight<V> {
	cell: tokio::sync::OnceCell<Option<Arc<Kept<V>>>>,
}

impl<V> Flight<V> {
	fn new() -> Arc<Self> {
		Arc::new(Self {
			cell: tokio::sync::OnceCell::new(),
		})
	}
}

/// How many units one frame of a key keeps, one per state of what else
/// their compilations depended on, the latest last.
const VARIANTS: usize = 4;

/// The units one frame of a key keeps, oldest first.
type KeptUnits<V> = Arc<[Arc<Kept<V>>]>;

/// One frame of a key: the flight compiling for it now or last, and the
/// units it keeps.
struct Slot<V> {
	frame: UnitFrame,
	flight: Arc<Flight<V>>,
	kept: KeptUnits<V>,
}

impl<V> Clone for Slot<V> {
	fn clone(&self) -> Self {
		Self {
			frame: self.frame.clone(),
			flight: Arc::clone(&self.flight),
			kept: Arc::clone(&self.kept),
		}
	}
}

/// The frames of one key. Every request for the key reads them, so they are
/// published whole, and a request reads them without taking a lock; a change
/// publishes them anew under `changing`.
struct Entry<V> {
	slots: ArcSwap<Vec<Slot<V>>>,
	/// Held while the slots are changed, so no change is lost to another.
	changing: Mutex<()>,
}

impl<V> Entry<V> {
	fn new() -> Self {
		Self {
			slots: ArcSwap::from_pointee(Vec::new()),
			changing: Mutex::new(()),
		}
	}

	/// Run `f` over the slot for `frame`, made where there is none, and
	/// publish the slots it leaves.
	fn with_slot<R>(&self, frame: FrameRef<'_>, f: impl FnOnce(&mut Slot<V>) -> R) -> R {
		let _changing = self.changing.lock().unwrap_or_else(PoisonError::into_inner);
		let mut slots: Vec<Slot<V>> = self.slots.load().iter().cloned().collect();
		let at = match slots.iter().position(|slot| frame.is(&slot.frame)) {
			Some(at) => at,
			None => {
				slots.push(Slot {
					frame: frame.into_owned(),
					flight: Flight::new(),
					kept: Arc::from(Vec::new()),
				});
				slots.len() - 1
			}
		};
		let answer = f(&mut slots[at]);
		self.slots.store(Arc::new(slots));
		answer
	}

	/// The flight for `frame`, and the units it keeps.
	fn flight(&self, frame: FrameRef<'_>) -> (Arc<Flight<V>>, KeptUnits<V>) {
		if let Some(slot) = self.slots.load().iter().find(|slot| frame.is(&slot.frame)) {
			return (Arc::clone(&slot.flight), Arc::clone(&slot.kept));
		}
		self.with_slot(frame, |slot| (Arc::clone(&slot.flight), Arc::clone(&slot.kept)))
	}

	/// Replace `stale`, the flight for `frame`, with a new one, unless another
	/// request replaced it first; the flight that stands for `frame` now.
	fn replace(&self, frame: FrameRef<'_>, stale: &Arc<Flight<V>>) -> Arc<Flight<V>> {
		self.with_slot(frame, |slot| {
			if Arc::ptr_eq(&slot.flight, stale) {
				slot.flight = Flight::new();
			}
			Arc::clone(&slot.flight)
		})
	}

	/// Keep `unit` for `frame`, dropping the oldest past [`VARIANTS`].
	fn keep(&self, frame: FrameRef<'_>, unit: Arc<Kept<V>>) {
		self.with_slot(frame, |slot| {
			let from = (slot.kept.len() + 1).saturating_sub(VARIANTS);
			slot.kept = slot.kept[from..].iter().cloned().chain([unit]).collect();
		});
	}
}

/// Remember in `op`, the shared plan of the statement `key` names, `unit`, the unit `cache`
/// served the request for `key` in `frame`.
fn remember<V: Send + Sync + 'static>(
	op: &KeptOp,
	cache: u64,
	key: &UnitKeyRef<'_>,
	frame: FrameRef<'_>,
	unit: Arc<Kept<V>>,
) {
	let ObjectRef::Statement {
		op: of,
		depth,
		import,
		shadowed,
		binds_rows,
		sources,
	} = key.object
	else {
		return;
	};
	// A plan no other request holds, made for this request alone, is served
	// to no later one through it.
	if of != op || Arc::strong_count(&op.0) < 2 {
		return;
	}
	op.0.served.store(Some(Arc::new(Served {
		cache,
		ns: key.ns.to_owned(),
		db: key.db.to_owned(),
		ids: key.ids,
		depth,
		import,
		shadowed: shadowed.to_vec(),
		binds_rows,
		sources: sources.to_vec(),
		version: key.version,
		build: key.build.into_owned(),
		frame: frame.into_owned(),
		unit,
	})));
}

/// What a compilation answers: the unit, and what its compilation depended
/// on besides its own definition, or `None` where that cannot be named and
/// the unit is not kept.
pub(crate) type Compiled<V> = (V, Option<(CatalogDeps, ContextDeps)>);

/// How the requests of a cache were served.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Stats {
	/// Served a kept unit.
	pub(crate) hits: u64,
	/// Compiled the unit and kept it.
	pub(crate) compiles: u64,
	/// Served the unit another request's flight compiled meanwhile.
	pub(crate) waits: u64,
	/// Found the kept unit's dependencies changed, and compiled again.
	pub(crate) stale: u64,
	/// Compiled a unit that could not be kept, or that a unit kept meanwhile
	/// already stood for.
	pub(crate) private: u64,
}

#[derive(Default)]
struct Counters {
	hits: AtomicU64,
	compiles: AtomicU64,
	waits: AtomicU64,
	stale: AtomicU64,
	private: AtomicU64,
}

impl Counters {
	fn add(&self, other: &Counters) {
		for (to, from) in [
			(&self.hits, &other.hits),
			(&self.compiles, &other.compiles),
			(&self.waits, &other.waits),
			(&self.stale, &other.stale),
			(&self.private, &other.private),
		] {
			to.fetch_add(from.load(Ordering::Relaxed), Ordering::Relaxed);
		}
	}

	fn stats(&self) -> Stats {
		Stats {
			hits: self.hits.load(Ordering::Relaxed),
			compiles: self.compiles.load(Ordering::Relaxed),
			waits: self.waits.load(Ordering::Relaxed),
			stale: self.stale.load(Ordering::Relaxed),
			private: self.private.load(Ordering::Relaxed),
		}
	}
}

/// The requests of every cache this process dropped, by kind of object, for
/// a measurement over many datastores ([`report`]).
static FUNCTIONS_TOTAL: Counters = Counters {
	hits: AtomicU64::new(0),
	compiles: AtomicU64::new(0),
	waits: AtomicU64::new(0),
	stale: AtomicU64::new(0),
	private: AtomicU64::new(0),
};
static TABLES_TOTAL: Counters = Counters {
	hits: AtomicU64::new(0),
	compiles: AtomicU64::new(0),
	waits: AtomicU64::new(0),
	stale: AtomicU64::new(0),
	private: AtomicU64::new(0),
};

thread_local! {
	/// How many flights this thread is compiling, nested: a request made
	/// inside one never waits on another's.
	static IN_FLIGHT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// `future`, polled as the compilation of a flight.
struct Leading<F>(std::pin::Pin<Box<F>>);

impl<F: std::future::Future> std::future::Future for Leading<F> {
	type Output = F::Output;
	fn poll(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> std::task::Poll<F::Output> {
		IN_FLIGHT.with(|depth| depth.set(depth.get() + 1));
		let polled = self.0.as_mut().poll(cx);
		IN_FLIGHT.with(|depth| depth.set(depth.get() - 1));
		polled
	}
}

/// The units of one kind of object the node keeps; see the module.
pub(crate) struct UnitCache<V> {
	/// Unique to this cache among every cache the process makes, so a unit remembered by a plan
	/// that outlives its cache is never taken for one of a cache made later, whatever address
	/// that cache is allocated at.
	id: u64,
	entries: Option<quick_cache::sync::Cache<UnitKey, Arc<Entry<V>>>>,
	/// The most keys `entries` keeps, as it was made with. Held here because
	/// the cache's own `capacity` takes a read lock on each of its shards.
	capacity: usize,
	counters: Counters,
	totals: &'static Counters,
}

impl<V> Drop for UnitCache<V> {
	fn drop(&mut self) {
		self.totals.add(&self.counters);
		// With `SURREAL_COMPILE_CACHE_STATS` naming a file, each cache dropped
		// appends how its requests were served to it, for a measurement over
		// a run that makes many datastores.
		if let Some(path) = std::env::var_os("SURREAL_COMPILE_CACHE_STATS") {
			use std::io::Write as _;
			let stats = self.counters.stats();
			if stats != Stats::default()
				&& let Ok(mut file) =
					std::fs::OpenOptions::new().create(true).append(true).open(path)
			{
				let kind = if std::ptr::eq(self.totals, &FUNCTIONS_TOTAL) {
					"function"
				} else {
					"table"
				};
				let _ = writeln!(
					file,
					"{kind} hits={} compiles={} waits={} stale={} private={}",
					stats.hits, stats.compiles, stats.waits, stats.stale, stats.private
				);
			}
		}
	}
}

impl<V: Clone + Send + Sync + 'static> UnitCache<V> {
	/// A cache for at most `capacity` keys; one of `0` keeps none.
	fn new(capacity: usize, totals: &'static Counters) -> Self {
		static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
		Self {
			id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
			entries: (capacity > 0).then(|| quick_cache::sync::Cache::new(capacity)),
			capacity,
			counters: Counters::default(),
			totals,
		}
	}

	/// A cache of function units for at most `capacity` keys.
	pub(crate) fn functions(capacity: usize) -> Self {
		Self::new(capacity, &FUNCTIONS_TOTAL)
	}

	/// A cache of table units for at most `capacity` keys.
	pub(crate) fn tables(capacity: usize) -> Self {
		Self::new(capacity, &TABLES_TOTAL)
	}

	/// How this cache's requests were served.
	pub(crate) fn stats(&self) -> Stats {
		self.counters.stats()
	}

	/// The most keys this cache keeps; `0` for a cache that keeps none.
	pub(crate) fn capacity(&self) -> usize {
		self.capacity
	}

	/// The unit for `key` linked into `frame`, as the transaction `txn` and
	/// the planning context `ctx` would compile it: the one kept where it
	/// still holds for them, the one a concurrent request's flight compiles,
	/// or the one `compile` compiles now, which is kept for later requests
	/// where its dependencies can be named. An error of `compile` is the
	/// request's, and nothing is kept.
	pub(crate) async fn get_or_compile<E, Fut>(
		&self,
		key: &UnitKey,
		frame: &UnitFrame,
		txn: &crate::kvs::Transaction,
		ctx: &crate::ctx::FrozenContext,
		compile: impl FnOnce() -> Fut,
	) -> Result<V, E>
	where
		Fut: std::future::Future<Output = Result<Compiled<V>, E>>,
	{
		self.get_or_compile_ref(key.as_ref(), frame.as_ref(), txn, ctx, compile).await
	}

	/// [`Self::get_or_compile_ref`] for a statement's key, served first from the unit `op`, the
	/// statement's shared plan, was last served as by this cache, where the request asks for what
	/// that was served for and its dependencies still hold for `txn` and `ctx`: the checks a unit
	/// kept by the cache is served under, without hashing the key or reading the cache. Any other
	/// request is served by the cache, and the unit it is served is the one remembered.
	pub(crate) async fn get_or_compile_memo<E, Fut>(
		&self,
		op: &KeptOp,
		key: UnitKeyRef<'_>,
		frame: FrameRef<'_>,
		txn: &crate::kvs::Transaction,
		ctx: &crate::ctx::FrozenContext,
		compile: impl FnOnce() -> Fut,
	) -> Result<V, E>
	where
		Fut: std::future::Future<Output = Result<Compiled<V>, E>>,
	{
		let cache = self.id;
		let held = if let ObjectRef::Statement {
			op: of,
			..
		} = key.object
			&& of == op
		{
			let served = op.0.served.load();
			served
				.as_ref()
				.filter(|served| served.serves(cache, &key, frame))
				.and_then(|served| Arc::clone(&served.unit).downcast::<Kept<V>>().ok())
		} else {
			None
		};

		if let Some(unit) = held
			&& unit.context.hold(ctx)
			&& unit.deps.hold(txn).await
		{
			self.counters.hits.fetch_add(1, Ordering::Relaxed);
			return Ok(unit.value.clone());
		}
		let (value, unit) = self.get_or_compile_kept(key, frame, txn, ctx, compile).await?;
		if let Some(unit) = unit {
			remember(op, cache, &key, frame, unit);
		}
		Ok(value)
	}

	/// [`Self::get_or_compile`] for a key and frame borrowed: the owned key is made only where
	/// the cache holds no entry for it.
	pub(crate) async fn get_or_compile_ref<E, Fut>(
		&self,
		key: UnitKeyRef<'_>,
		frame: FrameRef<'_>,
		txn: &crate::kvs::Transaction,
		ctx: &crate::ctx::FrozenContext,
		compile: impl FnOnce() -> Fut,
	) -> Result<V, E>
	where
		Fut: std::future::Future<Output = Result<Compiled<V>, E>>,
	{
		Ok(self.get_or_compile_kept(key, frame, txn, ctx, compile).await?.0)
	}

	/// [`Self::get_or_compile_ref`], with the unit kept that answered, where one did.
	async fn get_or_compile_kept<E, Fut>(
		&self,
		key: UnitKeyRef<'_>,
		frame: FrameRef<'_>,
		txn: &crate::kvs::Transaction,
		ctx: &crate::ctx::FrozenContext,
		compile: impl FnOnce() -> Fut,
	) -> Result<(V, Option<Arc<Kept<V>>>), E>
	where
		Fut: std::future::Future<Output = Result<Compiled<V>, E>>,
	{
		let Some(entries) = &self.entries else {
			return Ok((self.private(compile).await?, None));
		};
		let entry = match entries.get(&key) {
			Some(entry) => entry,
			None => {
				let Ok(entry) = entries.get_or_insert_with(&key.into_owned(), || {
					Ok::<_, std::convert::Infallible>(Arc::new(Entry::new()))
				});
				entry
			}
		};
		let (mut flight, kept) = entry.flight(frame);
		// A unit kept for another state of what else it depends on serves a
		// request for which that state holds.
		for kept in kept.iter().rev() {
			if kept.context.hold(ctx) && kept.deps.hold(txn).await {
				self.counters.hits.fetch_add(1, Ordering::Relaxed);
				return Ok((kept.value.clone(), Some(Arc::clone(kept))));
			}
		}
		let nested = IN_FLIGHT.with(std::cell::Cell::get) > 0;
		let mut compile = Some(compile);
		// A kept unit that no longer holds is replaced once; a request that
		// finds the replacement stale too compiles for itself.
		for _ in 0..2 {
			if nested && !flight.cell.initialized() {
				// Inside another compilation: compile without waiting on the
				// flight, and keep what compiles for the requests after.
				let Some(compile) = compile.take() else {
					unreachable!("a request that has not compiled yet")
				};
				let (value, deps) = compile().await?;
				// A concurrent request may have kept a unit that holds for this one meanwhile;
				// a second copy would push out a variant kept for another state.
				let (_, kept) = entry.flight(frame);
				let mut held = false;
				for kept in kept.iter().rev() {
					if kept.context.hold(ctx) && kept.deps.hold(txn).await {
						held = true;
						break;
					}
				}
				let unit = match deps {
					Some(_) if held => {
						self.counters.private.fetch_add(1, Ordering::Relaxed);
						None
					}
					Some((deps, context)) => {
						let unit = Arc::new(Kept {
							value: value.clone(),
							deps: Arc::new(deps),
							context: Arc::new(context),
						});
						entry.keep(frame, Arc::clone(&unit));
						self.counters.compiles.fetch_add(1, Ordering::Relaxed);
						Some(unit)
					}
					None => {
						self.counters.private.fetch_add(1, Ordering::Relaxed);
						None
					}
				};
				return Ok((value, unit));
			}
			let ready = flight.cell.initialized();
			let mut led: Option<V> = None;
			let mut failed: Option<E> = None;
			let held = flight
				.cell
				.get_or_init(|| {
					let compile = compile.take();
					let led = &mut led;
					let failed = &mut failed;
					Leading(Box::pin(async move {
						let compile = compile?;
						match compile().await {
							Ok((value, deps)) => {
								*led = Some(value.clone());
								deps.map(|(deps, context)| {
									Arc::new(Kept {
										value,
										deps: Arc::new(deps),
										context: Arc::new(context),
									})
								})
							}
							Err(e) => {
								*failed = Some(e);
								None
							}
						}
					}))
				})
				.await
				.clone();
			if let Some(e) = failed {
				// The flight holds nothing for a compilation that failed: the
				// next request compiles again.
				entry.replace(frame, &flight);
				return Err(e);
			}
			if let Some(value) = led {
				if let Some(kept) = &held {
					entry.keep(frame, Arc::clone(kept));
					self.counters.compiles.fetch_add(1, Ordering::Relaxed);
				} else {
					self.counters.private.fetch_add(1, Ordering::Relaxed);
				}
				return Ok((value, held));
			}
			match held {
				// A unit already judged among those kept is not judged again.
				Some(found) if ready && kept.iter().any(|k| Arc::ptr_eq(k, &found)) => {
					self.counters.stale.fetch_add(1, Ordering::Relaxed);
					flight = entry.replace(frame, &flight);
				}
				Some(kept) => {
					if kept.context.hold(ctx) && kept.deps.hold(txn).await {
						if ready {
							self.counters.hits.fetch_add(1, Ordering::Relaxed);
						} else {
							self.counters.waits.fetch_add(1, Ordering::Relaxed);
						}
						return Ok((kept.value.clone(), Some(kept)));
					}
					self.counters.stale.fetch_add(1, Ordering::Relaxed);
					flight = entry.replace(frame, &flight);
				}
				// The compilation that led the flight could not be kept: this
				// request compiles for itself.
				None => break,
			}
		}
		match compile {
			Some(compile) => Ok((self.private(compile).await?, None)),
			None => unreachable!("a request whose compilation ran answered it"),
		}
	}

	/// The unit kept for `key` linked into `frame` that holds for the
	/// transaction `txn` and the context `ctx`, compiling nothing: what a
	/// running program loads a unit with. `None` where none is kept, which the
	/// caller serves by asking for the unit to be compiled.
	pub(crate) async fn lookup(
		&self,
		key: &UnitKey,
		frame: &UnitFrame,
		txn: &crate::kvs::Transaction,
		ctx: &crate::ctx::FrozenContext,
	) -> Option<V> {
		self.lookup_with_context(key, frame, txn, ctx).await.map(|(value, _)| value)
	}

	/// [`Self::lookup`], with the context values the unit served was lowered
	/// against, which a caller holding the unit checks again before reusing
	/// it under another context.
	pub(crate) async fn lookup_with_context(
		&self,
		key: &UnitKey,
		frame: &UnitFrame,
		txn: &crate::kvs::Transaction,
		ctx: &crate::ctx::FrozenContext,
	) -> Option<(V, Arc<ContextDeps>)> {
		let entry = self.entries.as_ref()?.get(&key.as_ref())?;
		let (flight, kept) = entry.flight(frame.as_ref());
		// The unit the flight compiled last is asked first, where it is not
		// among those kept.
		let latest = flight
			.cell
			.get()
			.and_then(Option::as_ref)
			.filter(|latest| !kept.iter().any(|held| Arc::ptr_eq(held, latest)));
		for kept in latest.into_iter().chain(kept.iter().rev()) {
			if kept.context.hold(ctx) && kept.deps.hold(txn).await {
				self.counters.hits.fetch_add(1, Ordering::Relaxed);
				return Some((kept.value.clone(), Arc::clone(&kept.context)));
			}
		}
		None
	}

	/// `compile`'s unit, compiled for this request alone.
	async fn private<E, Fut>(&self, compile: impl FnOnce() -> Fut) -> Result<V, E>
	where
		Fut: std::future::Future<Output = Result<Compiled<V>, E>>,
	{
		let (value, _) = compile().await?;
		self.counters.private.fetch_add(1, Ordering::Relaxed);
		Ok(value)
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};

	use super::{BuildId, ObjectVersion, UnitCache, UnitKey, UnitObject};
	use crate::catalog::{DatabaseId, NamespaceId};
	use crate::exec::catalog_deps::CatalogDeps;
	use crate::exec::vm::program::UnitFrame;
	use crate::exec::vm::units::ContextDeps;

	/// Argument values key a specialised body type-exact: values that compare
	/// equal across number kinds, or as `0.0` and `-0.0`, at any depth, are
	/// different keys; the same values are one key.
	#[test]
	fn argument_values_key_type_exact() {
		use crate::val::{Number, Value};
		let key = |values: Vec<Value>| super::ArgValues::of(&values, usize::MAX).expect("encodes");
		let num = |n: Number| Value::Number(n);
		let dec = |s: &str| num(Number::Decimal(s.parse().expect("decimal")));
		let distinct = [
			vec![num(Number::Int(1))],
			vec![num(Number::Float(1.0))],
			vec![dec("1")],
			vec![dec("1.0")],
			vec![num(Number::Float(0.0))],
			vec![num(Number::Float(-0.0))],
			vec![Value::from(vec![num(Number::Int(1))])],
			vec![Value::from(vec![num(Number::Float(1.0))])],
			vec![num(Number::Int(1)), num(Number::Int(2))],
			vec![num(Number::Int(2)), num(Number::Int(1))],
		];
		for (i, a) in distinct.iter().enumerate() {
			assert_eq!(key(a.clone()), key(a.clone()), "{a:?} keys itself");
			assert!(super::same_value(&Value::from(a.clone()), &Value::from(a.clone())));
			for b in &distinct[i + 1..] {
				assert_ne!(key(a.clone()), key(b.clone()), "{a:?} and {b:?}");
				assert!(
					!super::same_value(&Value::from(a.clone()), &Value::from(b.clone())),
					"{a:?} and {b:?}"
				);
			}
		}
	}

	/// Values whose encoding is longer than the bound have no key, and are
	/// encoded no further than the bound; values within it have one.
	#[test]
	fn argument_values_past_the_bound_have_no_key() {
		use crate::val::Value;
		let encoded = |values: &[Value]| {
			let mut len = std::mem::size_of::<u64>();
			for value in values {
				len += revision::to_vec(value).expect("encodes").len();
			}
			len
		};
		let small = vec![Value::from("x".repeat(16))];
		let bound = encoded(&small);
		assert!(super::ArgValues::of(&small, bound).is_some(), "values at the bound");
		assert!(super::ArgValues::of(&small, bound - 1).is_none(), "values past the bound");
		assert_eq!(
			super::ArgValues::of(&small, bound),
			super::ArgValues::of(&small, usize::MAX),
			"the bound does not change the key"
		);
		let large = vec![Value::from(vec![Value::from("x".repeat(64)); 1024])];
		assert!(super::ArgValues::of(&large, 4096).is_none());
	}

	/// Values compare the same only where their variant-specific parts are:
	/// numbers nested in a record id's key, a range's bounds or a geometry's
	/// coordinates differ by kind and by bits, though the values compare
	/// equal.
	#[test]
	fn same_value_is_type_exact_inside_record_ids_ranges_and_geometries() {
		let value = |text: &str| crate::val::Value::from(crate::syn::value(text).expect("parses"));
		for (a, b) in [
			("t:[1]", "t:[1.0f]"),
			("t:{ a: 1 }", "t:{ a: 1.0f }"),
			("t:[0.0f]", "t:[-0.0f]"),
			("1..2", "1.0f..2"),
			("1..=2", "1..=2.0f"),
			("(0.0, 1.0)", "(-0.0, 1.0)"),
			(
				"{ type: 'LineString', coordinates: [[0.0, 1.0], [2.0, 3.0]] }",
				"{ type: 'LineString', coordinates: [[-0.0, 1.0], [2.0, 3.0]] }",
			),
		] {
			let (a, b) = (value(a), value(b));
			assert!(super::same_value(&a, &a.clone()), "{a:?} is itself");
			assert!(super::same_value(&b, &b.clone()), "{b:?} is itself");
			assert!(!super::same_value(&a, &b), "{a:?} and {b:?}");
			assert!(!super::same_value(&b, &a), "{b:?} and {a:?}");
		}
		for text in ["(0.0, 1.0)", "{ type: 'LineString', coordinates: [[0.0, 1.0], [2.0, 3.0]] }"]
		{
			assert!(matches!(value(text), crate::val::Value::Geometry(_)), "{text} is a geometry");
		}
		// A record id whose key is a range of array keys.
		let ranged = |start: crate::val::Number| {
			use crate::val::{Array, RecordId, RecordIdKey, RecordIdKeyRange, Value};
			let key = |n| RecordIdKey::Array(Array(vec![Value::Number(n)]));
			Value::RecordId(RecordId {
				table: "t".into(),
				key: RecordIdKey::Range(Box::new(RecordIdKeyRange {
					start: std::ops::Bound::Included(key(start)),
					end: std::ops::Bound::Excluded(key(crate::val::Number::Int(2))),
				})),
			})
		};
		let (int, float) =
			(ranged(crate::val::Number::Int(1)), ranged(crate::val::Number::Float(1.0)));
		assert!(super::same_value(&int, &int.clone()));
		assert!(!super::same_value(&int, &float));
		assert!(matches!(value("1..2"), crate::val::Value::Range(_)));
		assert!(super::same_value(&value("t:1"), &value("t:1")));
		assert!(!super::same_value(&value("t:1"), &value("u:1")));
		assert!(!super::same_value(&value("1..2"), &value("1..=2")));
	}

	/// A cache made after another is dropped, wherever it is allocated, is not that cache: a unit
	/// a plan remembers from the first is never served for the second.
	#[test]
	fn a_cache_made_after_another_is_dropped_is_another_cache() {
		let mut seen = std::collections::HashSet::new();
		for _ in 0..64 {
			let cache: UnitCache<u64> = UnitCache::functions(16);
			assert!(seen.insert(cache.id), "a cache id is never reused");
		}
	}

	/// A borrowed key hashes as the owned key it stands for, and is equivalent to an owned key
	/// exactly where the owned keys are equal: a lookup by either finds the same entry, and never
	/// another key's.
	#[test]
	fn a_borrowed_key_finds_exactly_its_owned_key() {
		use std::hash::{BuildHasher, Hash, Hasher};

		use quick_cache::Equivalent;

		use super::{KeptOp, SourceClass};

		let statement = |sql: &str| {
			let expr = crate::exec::operators::test_util::parse_expr(sql);
			let crate::expr::logical::LogicalExpr::Subquery(op) = expr else {
				panic!("not a statement: {expr:?}");
			};
			KeptOp::new(Arc::new((*op).clone()))
		};
		let caps = Arc::new(crate::dbs::Capabilities::all());
		let other_caps = Arc::new(crate::dbs::Capabilities::all());
		let read = statement("(SELECT * FROM $id)");
		let write = statement("(UPDATE $id CONTENT $content RETURN NULL)");
		let stmt = |op: &KeptOp, shadowed: &[&str], sources: Vec<(String, SourceClass)>| {
			UnitObject::Statement {
				op: op.clone(),
				depth: 0,
				import: false,
				shadowed: shadowed.iter().map(|name| (*name).to_owned()).collect(),
				binds_rows: false,
				sources,
			}
		};
		let table = |name: &str| SourceClass::Record(crate::val::TableName::new(name));
		let key = |ns: &str, object: UnitObject, caps: &Arc<crate::dbs::Capabilities>| UnitKey {
			ns: ns.into(),
			db: "db".into(),
			ids: (NamespaceId(1), DatabaseId(1)),
			object,
			version: ObjectVersion::Inline,
			build: BuildId::current(Arc::clone(caps)),
		};
		let keys = [
			key("ns", stmt(&read, &["id"], vec![("id".into(), table("person"))]), &caps),
			key("ns", stmt(&read, &["id"], vec![("id".into(), table("user"))]), &caps),
			key("ns", stmt(&read, &["id", "auth"], vec![("id".into(), table("person"))]), &caps),
			key("ns", stmt(&write, &["id", "content"], Vec::new()), &caps),
			key("other", stmt(&write, &["id", "content"], Vec::new()), &caps),
			key("ns", stmt(&write, &["id", "content"], Vec::new()), &other_caps),
			key("ns", UnitObject::Function("f".into()), &caps),
			key("ns", UnitObject::FunctionCall("f".into(), 1), &caps),
			key("ns", UnitObject::TableRead(crate::val::TableName::new("person")), &caps),
			key("ns", UnitObject::FieldState(crate::val::TableName::new("person"), None), &caps),
			key(
				"ns",
				UnitObject::Expr {
					expr: Arc::new(crate::exec::operators::test_util::parse_expr("$a + 1")),
					depth: 0,
					shadowed: vec!["a".into()],
				},
				&caps,
			),
		];
		let hasher = std::hash::RandomState::new();
		let hash = |value: &dyn Fn(&mut std::hash::DefaultHasher)| {
			let mut state = hasher.build_hasher();
			value(&mut state);
			state.finish()
		};
		for (i, a) in keys.iter().enumerate() {
			// The same key made again, from a plan parsed again, is the same key.
			let again = a.clone();
			assert_eq!(
				hash(&|state| a.as_ref().hash(state)),
				hash(&|state| a.hash(state)),
				"{a:?} hashes as its borrowed form"
			);
			assert!(a.as_ref().equivalent(&again), "{a:?} finds itself");
			assert_eq!(a.as_ref().into_owned(), *a, "{a:?} borrowed and owned again is itself");
			for (j, b) in keys.iter().enumerate() {
				assert_eq!(a.as_ref().equivalent(b), i == j, "{a:?} against {b:?}");
				assert_eq!(a == b, i == j, "{a:?} against {b:?}");
			}
		}
		// A frame borrowed is the frame it borrows, and no other.
		let frames = [frame(1), frame(2), UnitFrame::unprincipled()];
		for (i, a) in frames.iter().enumerate() {
			assert_eq!(a.as_ref().into_owned(), *a);
			for (j, b) in frames.iter().enumerate() {
				assert_eq!(a.as_ref().is(b), i == j, "{a:?} against {b:?}");
			}
		}
	}

	fn key(build: &BuildId, version: u64) -> UnitKey {
		UnitKey {
			ns: "ns".into(),
			db: "db".into(),
			ids: (NamespaceId(1), DatabaseId(1)),
			object: UnitObject::Function("f".into()),
			version: ObjectVersion::Content(version),
			build: build.clone(),
		}
	}

	fn frame(class_digest: u64) -> UnitFrame {
		UnitFrame {
			class_digest,
			ns: Some("ns".into()),
			db: Some("db".into()),
			perms_suppressed: false,
			checked: true,
		}
	}

	/// Concurrent requests for one key and frame compile once; a request for
	/// another frame, version or build compiles its own.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn concurrent_requests_compile_once() {
		let ds = crate::kvs::Datastore::new("memory").await.unwrap();
		let txn = ds.transaction(crate::kvs::TransactionType::Read).await.unwrap();
		let ctx = crate::ctx::Context::new_test().freeze();
		let cache: Arc<UnitCache<u64>> = Arc::new(UnitCache::functions(16));
		let build = BuildId::current(Arc::new(crate::dbs::Capabilities::all()));
		let compiled = Arc::new(AtomicUsize::new(0));
		let requests = (0..32).map(|_| {
			let (cache, txn, ctx, build, compiled) = (
				Arc::clone(&cache),
				Arc::clone(&txn),
				Arc::clone(&ctx),
				build.clone(),
				Arc::clone(&compiled),
			);
			tokio::spawn(async move {
				cache
					.get_or_compile::<(), _>(
						&key(&build, 1),
						&frame(3),
						&txn,
						&ctx,
						|| async move {
							compiled.fetch_add(1, Ordering::SeqCst);
							tokio::time::sleep(std::time::Duration::from_millis(20)).await;
							Ok((7, Some((CatalogDeps::default(), ContextDeps::default()))))
						},
					)
					.await
			})
		});
		for answer in futures::future::join_all(requests).await {
			assert_eq!(answer.unwrap(), Ok(7));
		}
		assert_eq!(compiled.load(Ordering::SeqCst), 1);
		let stats = cache.stats();
		assert_eq!(stats.compiles, 1);
		assert_eq!(stats.hits + stats.waits, 31);
		// Another frame, another version and another build are other units.
		for (key, frame) in [
			(key(&build, 1), frame(5)),
			(key(&build, 2), frame(3)),
			(key(&BuildId::current(Arc::new(crate::dbs::Capabilities::all())), 1), frame(3)),
		] {
			let compiled = Arc::clone(&compiled);
			let answer = cache
				.get_or_compile::<(), _>(&key, &frame, &txn, &ctx, || async move {
					compiled.fetch_add(1, Ordering::SeqCst);
					Ok((8, Some((CatalogDeps::default(), ContextDeps::default()))))
				})
				.await;
			assert_eq!(answer, Ok(8));
		}
		assert_eq!(compiled.load(Ordering::SeqCst), 4);
		txn.cancel().await.unwrap();
	}

	/// A failed compilation keeps nothing, and a compilation that cannot be
	/// kept is compiled again by the next request.
	#[tokio::test]
	async fn failures_and_unkeepable_units_are_not_kept() {
		let ds = crate::kvs::Datastore::new("memory").await.unwrap();
		let txn = ds.transaction(crate::kvs::TransactionType::Read).await.unwrap();
		let ctx = crate::ctx::Context::new_test().freeze();
		let cache: UnitCache<u64> = UnitCache::functions(16);
		let build = BuildId::current(Arc::new(crate::dbs::Capabilities::all()));
		let failed = cache
			.get_or_compile(&key(&build, 1), &frame(3), &txn, &ctx, || async { Err("no") })
			.await;
		assert_eq!(failed, Err("no"));
		let mut compiled = 0;
		for _ in 0..2 {
			let answer = cache
				.get_or_compile::<(), _>(&key(&build, 1), &frame(3), &txn, &ctx, || {
					compiled += 1;
					async { Ok((1, None)) }
				})
				.await;
			assert_eq!(answer, Ok(1));
		}
		assert_eq!(compiled, 2);
		let kept = cache
			.get_or_compile::<(), _>(&key(&build, 2), &frame(3), &txn, &ctx, || async {
				Ok((2, Some((CatalogDeps::default(), ContextDeps::default()))))
			})
			.await;
		assert_eq!(kept, Ok(2));
		let served = cache
			.get_or_compile::<(), _>(&key(&build, 2), &frame(3), &txn, &ctx, || async {
				panic!("a kept unit was compiled again")
			})
			.await;
		assert_eq!(served, Ok(2));
		txn.cancel().await.unwrap();
	}

	/// A dynamic-target arm is keyed by its table and the arm key of its
	/// statement shape: the same table and digest are one object; another
	/// table, or a digest with another arm key, is another.
	#[test]
	fn dynamic_target_arm_keys_by_table_and_shape() {
		use crate::exec::ir::iface::premise::ShapeDigest;
		let digest = |head: u8| {
			let mut bytes = [0u8; 32];
			bytes[0] = head;
			ShapeDigest(bytes)
		};
		let arm = |table: &str, digest: &ShapeDigest| {
			UnitObject::dynamic_target_arm(table.into(), digest)
		};
		assert_eq!(arm("t", &digest(1)), arm("t", &digest(1)));
		assert_ne!(arm("t", &digest(1)), arm("u", &digest(1)));
		assert_ne!(arm("t", &digest(1)), arm("t", &digest(2)));
	}
}
