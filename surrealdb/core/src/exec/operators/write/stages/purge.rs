//! A deleted record's storage, taken back out.
//!
//! One stage, and four things it does in this order: the record itself, the record's own inline
//! cache keys, the four graph keys an edge's endpoints hold, and the two cascades — over the
//! records joined to this one by an edge, and over the records that reference
//! it by a `REFERENCE` field.
//!
//! # Which of the row's two markers is read
//!
//! Every dispatch here reads
//! [`WriteRow::initial_metadata`](super::super::row::WriteRow), never
//! `metadata`. The keys being removed were written under the layout the record
//! *had*, and `ClearRecordData` — which runs earlier in `DELETE`'s order —
//! has already blanked the post-image and its marker. Reading `metadata` would
//! find `None`, take the latest-layout branch, and leave a legacy-layout edge's
//! four keys on disk with nothing left to name them.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Arc;

use super::store::table_is_lightweight;
use crate::doc::Error as DocError;
use crate::err::EngineError;
use crate::exec::ExecutionContext;
use crate::exec::memory::runs::{
	BreakerKind, Record as SpilledRecord, Run, RunOrder, RunSource, RunSpec,
};
use crate::exec::memory::size::record_id_bytes;
use crate::exec::memory::{QueryMemory, Reservation, Verdict};
use crate::exec::operators::write::ctx::WriteCtx;
use crate::exec::vm::{fuel, write_run};
use crate::expr::data::Assignment;
use crate::expr::logical::{LogicalOp, LogicalSubquery, lower_select};
use crate::expr::lookup::LookupKind;
use crate::expr::statements::{DeleteStatement, SelectStatement, UpdateStatement};
use crate::expr::{
	AssignOperator, ControlFlow, Data, Dir, Expr, Field, Fields, Idiom, Literal, Lookup, Param,
	Part,
};
use crate::idx::adjacency::{AdjacencyScope, MergedAdjacencyCursor};
use crate::key::KVKeyDecode;
use crate::key::schema::{GraphIdPrefix, ReferenceIdPrefix, ReferenceKey};
use crate::kvs::{Direction, NORMAL_BATCH_SIZE, Transaction};
use crate::val::{RecordId, Value};

// ===========================================================================
// The cascades
// ===========================================================================

/// `$__purge_vertex`: the record whose graph edges are being deleted.
pub(crate) const PURGE_VERTEX: &str = "__purge_vertex";
/// `$__purge_referencing`: the record holding a `REFERENCE` field that named
/// the record being deleted.
pub(crate) const PURGE_REFERENCING: &str = "__purge_referencing";
/// `$__purge_deleted`: the record being deleted, as an `ON DELETE UNSET`
/// repair of a collection subtracts it.
pub(crate) const PURGE_DELETED: &str = "__purge_deleted";
/// `$reference`: the record being deleted, as a custom delete strategy names
/// it. The name is the user-facing one the strategy is written against.
pub(crate) const REFERENCE: &str = "reference";

/// `DELETE $__purge_vertex<->`, as a plan.
pub(crate) fn purge_edges_statement() -> Result<LogicalOp, ControlFlow> {
	let what = Expr::Idiom(Idiom(vec![
		Part::Start(Expr::Param(Param::from(PURGE_VERTEX.to_owned()))),
		Part::Lookup(Box::new(Lookup {
			kind: LookupKind::Graph(Dir::Both),
			..Default::default()
		})),
	]));
	delete_of(what)
}

/// Whether the record `rid`, of the table `ctx` writes, has an edge to
/// cascade over.
///
/// A lightweight edge has none: nothing can connect to it, since it is
/// refused as a graph endpoint, and its synthesized adjacency derives from its
/// id whether or not it exists, so the peek would see its own endpoints.
pub(crate) async fn has_edges(ctx: &WriteCtx, rid: &RecordId) -> Result<bool, ControlFlow> {
	if table_is_lightweight(&ctx.table) {
		return Ok(false);
	}
	let ns = ctx.ns.namespace_id;
	let db = ctx.db.database_id;
	let txn = ctx.txn();
	let delta_range = GraphIdPrefix {
		ns,
		db,
		tb: Cow::Borrowed(&rid.table),
		id: Cow::Borrowed(&rid.key),
	}
	.range()
	.map_err(ControlFlow::Err)?;
	let mut cursor = MergedAdjacencyCursor::open(
		&txn,
		AdjacencyScope {
			ns,
			db,
			vertex: rid,
			dir: None,
			edge_table: None,
			fk_lower: None,
			delta_range,
		},
		ctx.table.graph_folded,
		None,
		Some(ctx.exec().root().ctx.get_index_stores().adjacency_resolve()),
	)
	.await
	.map_err(ControlFlow::Err)?;
	// Only emptiness matters, so one key is fetched and nothing is decoded.
	let any = !cursor.next_batch_keys(1).await.map_err(ControlFlow::Err)?.is_empty();
	drop(cursor);
	Ok(any)
}

#[cfg(test)]
thread_local! {
	/// How many times this thread dispatched a purge's reference repairs through
	/// [`purge_references`], for tests that must know a delete dispatched them as
	/// instructions.
	pub(crate) static CASCADE_DISPATCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One incoming `REFERENCE` back-link naming the record being deleted.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IncomingReference {
	pub(crate) record: RecordId,
	pub(crate) field: String,
}

impl IncomingReference {
	/// The bytes this entry holds in memory, its own size included.
	fn bytes(&self) -> usize {
		std::mem::size_of::<Self>() - std::mem::size_of::<RecordId>()
			+ record_id_bytes(&self.record)
			+ self.field.capacity()
	}

	fn into_record(self) -> SpilledRecord {
		(vec![Value::from(self.record), Value::from(self.field)], Value::None)
	}

	fn from_record((keys, _): SpilledRecord) -> Result<Self, ControlFlow> {
		let mut keys = keys.into_iter();
		let (Some(Value::RecordId(record)), Some(Value::String(field))) =
			(keys.next(), keys.next())
		else {
			return Err(ControlFlow::Err(anyhow::Error::new(EngineError::unreachable(
				"Expected a spilled reference entry to hold a record id and field name",
			))));
		};
		Ok(Self {
			record,
			field: String::from(field),
		})
	}
}

/// The incoming reference keys naming a record being deleted, drained before
/// any repair runs: held in memory while the query's lease covers them and
/// spilled to its temporary store in sequential runs once it does not.
///
/// # Why the whole range is drained before any repair
///
/// A cursor is a live view over the transaction's write batch on key-ordered
/// backends, and every `ON DELETE` strategy except `IGNORE` writes into that
/// batch — potentially creating, updating, or cascade-deleting other records
/// that also reference the deleted record. Draining the snapshot and closing
/// the cursor before the first repair keeps the cursor out of harm's way and
/// keeps repair semantics independent of cursor batch boundaries, while
/// [`Reservation`] and [`Run`] bound the resident memory the snapshot holds.
pub(crate) struct DrainedReferences {
	pub(crate) range: surrealdb_kvs::key::TypedRange<()>,
	spec: RunSpec,
	runs: VecDeque<Run>,
	reader: Option<(Run, RunSource)>,
	mem: VecDeque<IncomingReference>,
	mem_bytes: usize,
	account: Reservation,
	side: Reservation,
}

impl DrainedReferences {
	async fn spill_mem(
		&mut self,
		memory: &Arc<QueryMemory>,
		exec: &ExecutionContext,
	) -> Result<(), ControlFlow> {
		let records = std::mem::take(&mut self.mem).into_iter().map(IncomingReference::into_record);
		let run = write_run(memory, self.spec.clone(), records, exec).await?;
		self.runs.push_back(run);
		self.mem_bytes = 0;
		self.account.clear();
		Ok(())
	}

	/// Take the next incoming reference in key order, reading spilled runs
	/// first and then the tail still held in memory.
	///
	/// At most one [`RunSource`] is open at a time, so its part buffer sits
	/// inside the spill headroom [`QueryMemory::lease`] already reserves;
	/// `side` counts the single active [`IncomingReference`] while its repair
	/// runs.
	pub(crate) async fn next(
		&mut self,
		exec: &ExecutionContext,
	) -> Result<Option<IncomingReference>, ControlFlow> {
		if self.account.wants_spill()
			&& !self.mem.is_empty()
			&& let Some(memory) = self.account.memory().filter(|m| m.can_spill()).cloned()
		{
			self.spill_mem(&memory, exec).await?;
		}
		loop {
			if self.reader.is_none() {
				let Some(run) = self.runs.pop_front() else {
					break;
				};
				let source = run.read().await.map_err(ControlFlow::Err)?;
				self.reader = Some((run, source));
			}
			let (_, source) = self.reader.as_mut().ok_or_else(|| {
				ControlFlow::Err(anyhow::Error::new(EngineError::unreachable(
					"Expected an open reference run reader",
				)))
			})?;
			if let Some(record) = source.next().await.map_err(ControlFlow::Err)? {
				let entry = IncomingReference::from_record(record)?;
				if self.side.settle(entry.bytes()) == Verdict::Spill {
					self.side.insist(exec).await?;
				}
				return Ok(Some(entry));
			}
			self.reader = None;
			self.side.settle(0);
		}
		if let Some(entry) = self.mem.pop_front() {
			let entry_bytes = entry.bytes();
			self.mem_bytes = self.mem_bytes.saturating_sub(entry_bytes);
			if self.mem.is_empty() {
				self.mem = VecDeque::new();
			} else if self.mem.capacity() > 64 && self.mem.len() * 4 <= self.mem.capacity() {
				self.mem.shrink_to(self.mem.len() * 2);
			}
			self.account.settle(self.mem_bytes);
			if self.side.settle(entry_bytes) == Verdict::Spill {
				self.side.insist(exec).await?;
			}
			return Ok(Some(entry));
		}
		self.account.clear();
		self.side.clear();
		Ok(None)
	}
}

/// The reference keys naming `rid`, drained, and the range they were drained
/// from; `None` when no field in the database can target `rid`'s table, or
/// none names `rid`. See [`DrainedReferences`] for why the whole range is read
/// before any repair.
pub(crate) async fn referencing_keys(
	ctx: &WriteCtx,
	rid: &RecordId,
) -> Result<Option<DrainedReferences>, ControlFlow> {
	let ns = ctx.ns.namespace_id;
	let db = ctx.db.database_id;
	let txn = ctx.txn();
	if !txn
		.table_may_have_incoming_references(ns, db, &rid.table)
		.await
		.map_err(ControlFlow::Err)?
	{
		return Ok(None);
	}
	let range = ReferenceIdPrefix {
		ns,
		db,
		tb: Cow::Borrowed(&rid.table),
		id: Cow::Borrowed(&rid.key),
	}
	.range()
	.map_err(ControlFlow::Err)?;
	// An empty range leaves nothing to repay, and the range delete would still
	// cost the transaction an op.
	drain_references(ctx.exec(), &txn, range, NORMAL_BATCH_SIZE).await
}

/// Read a whole reference range into [`DrainedReferences`], charging fuel and
/// the query's memory lease, with the cursor dropped before the caller runs
/// any repair.
async fn drain_references(
	exec: &ExecutionContext,
	txn: &Arc<Transaction>,
	range: surrealdb_kvs::key::TypedRange<()>,
	batch_size: u32,
) -> Result<Option<DrainedReferences>, ControlFlow> {
	let batch_size = batch_size.max(1);
	let mut cursor = txn
		.open_keys_cursor(range.clone(), Direction::Forward, 0, None)
		.await
		.map_err(ControlFlow::Err)?;
	let first = cursor.next_batch(fuel::batch(batch_size)).await.map_err(ControlFlow::Err)?;
	fuel::tick(exec, fuel::units(first.len()).saturating_add(1)).await?;
	if first.is_empty() {
		return Ok(None);
	}
	let memory = exec.ctx().memory().cloned();
	let (account, side) = match &memory {
		Some(m) => (m.reservation(), m.pinned_reservation()),
		None => (Reservation::unbounded(), Reservation::unbounded()),
	};
	let mut drained = DrainedReferences {
		range,
		spec: RunSpec::new(BreakerKind::References, 0, 2, RunOrder::Plain),
		runs: VecDeque::new(),
		reader: None,
		mem: VecDeque::new(),
		mem_bytes: 0,
		account,
		side,
	};
	let mut batch = first;
	loop {
		for encoded in batch.iter() {
			let key = ReferenceKey::decode_key(encoded).map_err(ControlFlow::Err)?;
			let entry = IncomingReference {
				record: RecordId {
					table: key.foreign_table.into_owned(),
					key: key.foreign_key.into_owned(),
				},
				field: key.foreign_field.into_owned(),
			};
			let bytes = entry.bytes();
			drained.mem_bytes = drained.mem_bytes.saturating_add(bytes);
			drained.mem.push_back(entry);
			if drained.account.charge(bytes) == Verdict::Spill {
				match drained.account.memory().filter(|m| m.can_spill()).cloned() {
					Some(memory) => drained.spill_mem(&memory, exec).await?,
					None => drained.account.insist(exec).await?,
				}
			}
		}
		if drained.account.wants_spill()
			&& !drained.mem.is_empty()
			&& let Some(memory) = drained.account.memory().filter(|m| m.can_spill()).cloned()
		{
			drained.spill_mem(&memory, exec).await?;
		}
		batch = cursor.next_batch(fuel::batch(batch_size)).await.map_err(ControlFlow::Err)?;
		fuel::tick(exec, fuel::units(batch.len()).saturating_add(1)).await?;
		if batch.is_empty() {
			break;
		}
	}
	drop(cursor);
	// Once a drain has already spilled, flush the trailing partial buffer too
	// so `account` holds zero working bytes while nested `ON DELETE` repairs
	// run against the same query lease.
	if !drained.runs.is_empty()
		&& !drained.mem.is_empty()
		&& let Some(memory) = memory.as_ref().filter(|m| m.can_spill())
	{
		drained.spill_mem(memory, exec).await?;
	}
	Ok(Some(drained))
}

/// The data of the update that takes a link out of the single-link field
/// `field`: `UNSET field`.
pub(crate) fn unset_data(field: &Idiom) -> Data {
	Data::UnsetExpression(vec![field.clone()])
}

/// The data of the update that takes the deleted record out of the collection
/// field `field`: `SET field -= $__purge_deleted`.
pub(crate) fn subtract_data(field: &Idiom) -> Data {
	Data::SetExpression(vec![Assignment {
		place: field.clone(),
		operator: AssignOperator::Subtract,
		value: Expr::Param(Param::from(PURGE_DELETED.to_owned())),
	}])
}

/// Report a failed repair as the referential failure it is. The record whose
/// deletion triggered it is named by `rid`, already reduced to the display the
/// caller is owed: `Some(id)` when the caller may read that record, and `None`
/// to withhold it so a record a permission-checked caller cannot read is not
/// disclosed in the wrapped message.
pub(crate) fn wrap(rid: Option<String>, err: ControlFlow) -> ControlFlow {
	err.map_err(|err| anyhow::anyhow!(DocError::RefsUpdateFailure(rid, err.to_string())))
}

// ===========================================================================
// The statements, built rather than parsed
// ===========================================================================

/// `DELETE <what>`, as a plan.
pub(crate) fn delete_of(what: Expr) -> Result<LogicalOp, ControlFlow> {
	let statement = DeleteStatement {
		what: vec![what],
		..Default::default()
	};
	lowered(Expr::Delete(Box::new(statement)))
}

/// `UPDATE <what> <data>`, as a plan.
pub(crate) fn update_of(what: Expr, data: Data) -> Result<LogicalOp, ControlFlow> {
	let statement = UpdateStatement {
		what: vec![what],
		data: Some(data),
		..Default::default()
	};
	lowered(Expr::Update(Box::new(statement)))
}

/// `SELECT * FROM <what>`, as a plan.
pub(crate) fn select_all_of(what: Expr) -> LogicalOp {
	let statement = SelectStatement {
		fields: Fields::Select(vec![Field::All]),
		what: vec![what],
		omit: vec![],
		only: false,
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
	};
	LogicalOp::Subquery(LogicalSubquery {
		input: Box::new(
			lower_select(statement).expect("a SELECT of all fields has a logical form"),
		),
	})
}

/// One built statement, lowered.
///
/// The statements above are assembled as the engine's own AST and converted,
/// rather than formatted and re-parsed: a field name reaches them as the
/// catalog holds it, and nothing depends on that name surviving a round trip
/// through text.
fn lowered(statement: Expr) -> Result<LogicalOp, ControlFlow> {
	crate::expr::logical::lower(statement).map_err(|err| ControlFlow::Err(anyhow::Error::new(err)))
}

#[cfg(test)]
#[cfg(feature = "kv-mem")]
mod tests {
	use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
	use std::sync::{Arc, Mutex};

	use surrealdb_cnf::ConfigMap;
	use surrealdb_types::ToSql;

	use super::*;
	use crate::catalog::providers::CatalogProvider;
	use crate::ctx::CancelHandle;
	use crate::exec::memory::runs::read_spec;
	use crate::exec::memory::{
		BoxFut, FairGovernor, MemTempStore, MemoryGovernor, RunRead, RunRef, RunWrite, SessionName,
		Sharing, TempStore,
	};
	use crate::exec::operators::test_util::TestDb;
	use crate::exec::scheduler::{Scheduler, YieldFuture, yields_on_this_thread};
	use crate::kvs::{Datastore, QueryRequest};
	use crate::val::{RecordIdKey, TableName};

	/// Offset of a run's spec in its header: after magic (8), format (2), and build key (16).
	const SPEC_AT: usize = 8 + 2 + 16;

	/// A [`TempStore`] that counts how many runs each [`BreakerKind`] writes.
	struct CountingTempStore {
		inner: MemTempStore,
		by_kind: Arc<[AtomicUsize; 16]>,
	}

	impl CountingTempStore {
		fn new(part_size: usize) -> Self {
			Self {
				inner: MemTempStore::new(part_size, None),
				by_kind: Arc::new(std::array::from_fn(|_| AtomicUsize::new(0))),
			}
		}

		fn written(&self, kind: BreakerKind) -> usize {
			self.by_kind[kind as usize].load(Ordering::Relaxed)
		}
	}

	struct CountingWrite {
		inner: Box<dyn RunWrite>,
		first: bool,
		by_kind: Arc<[AtomicUsize; 16]>,
	}

	impl RunWrite for CountingWrite {
		fn write_part(&mut self, part: Vec<u8>) -> BoxFut<'_, anyhow::Result<()>> {
			if std::mem::take(&mut self.first) {
				let (spec, _) =
					read_spec(&part, SPEC_AT).expect("a run's first part holds its spec");
				self.by_kind[spec.kind as usize].fetch_add(1, Ordering::Relaxed);
			}
			self.inner.write_part(part)
		}

		fn finish(self: Box<Self>) -> BoxFut<'static, anyhow::Result<RunRef>> {
			self.inner.finish()
		}
	}

	impl TempStore for CountingTempStore {
		fn part_size(&self) -> usize {
			self.inner.part_size()
		}

		fn quota(&self) -> Option<u64> {
			self.inner.quota()
		}

		fn session(&self) -> &SessionName {
			self.inner.session()
		}

		fn shares(&self) -> bool {
			self.inner.shares()
		}

		fn write_run(&self, sharing: Sharing) -> BoxFut<'_, anyhow::Result<Box<dyn RunWrite>>> {
			Box::pin(async move {
				let inner = self.inner.write_run(sharing).await?;
				Ok(Box::new(CountingWrite {
					inner,
					first: true,
					by_kind: Arc::clone(&self.by_kind),
				}) as Box<dyn RunWrite>)
			})
		}

		fn read_run(&self, run: &RunRef) -> BoxFut<'_, anyhow::Result<Box<dyn RunRead>>> {
			self.inner.read_run(run)
		}

		fn delete_run(&self, run: &RunRef) {
			self.inner.delete_run(run);
		}
	}

	/// Without a temporary store to spill to, incoming reference keys are held
	/// as pinned memory of the query and bounded by `query_memory_max`: a small
	/// fan-in delete succeeds, while a high-fan-in delete exceeding the ceiling
	/// fails promptly with `QueryBeyondMemoryThreshold` and leaves the target
	/// record intact.
	#[tokio::test]
	async fn unspillable_reference_drain_enforces_query_memory_max() {
		let config = ConfigMap::empty()
			.with_key_value("query_memory_minimum", "4096")
			.with_key_value("memory_reserve_chunk", "4096")
			.with_key_value("query_memory_max", "24KiB");
		let builder = Datastore::builder().without_temp_store();
		let db = TestDb::new_on(
			builder,
			"DEFINE TABLE parent SCHEMALESS;
			 DEFINE TABLE child SCHEMALESS;
			 DEFINE FIELD target ON child TYPE option<record<parent>> REFERENCE ON DELETE IGNORE;
			 CREATE parent:small, parent:hot RETURN NONE;
			 CREATE child:s1, child:s2 SET target = parent:small RETURN NONE;",
			config,
		)
		.await;

		// Seed 600 incoming references (> NORMAL_BATCH_SIZE) in small chunks so
		// each setup transaction stays well within the 24 KiB query ceiling.
		for chunk_start in (0..600).step_by(25) {
			let chunk_end = chunk_start + 25;
			db.run(&format!(
				"FOR $i IN {chunk_start}..{chunk_end} {{
					CREATE type::record('child', string::concat('k_', <string>$i, '_0123456789abcdef0123456789abcdef'))
						SET target = parent:hot RETURN NONE;
				}};"
			))
			.await;
		}

		// Deleting `parent:small` (2 incoming references) fits within `query_memory_max`.
		db.run("DELETE parent:small;").await;

		// Deleting `parent:hot` (600 padded incoming references, > 24 KiB) must
		// hit `QueryBeyondMemoryThreshold` instead of allocating an untracked Vec.
		let responses = db
			.datastore()
			.execute("DELETE parent:hot;", &TestDb::owner(), None)
			.await
			.expect("execute returns statement results");
		let err = responses.into_iter().next().expect("one statement").result.unwrap_err();
		let msg = err.to_string();
		assert!(
			msg.contains("memory threshold"),
			"expected QueryBeyondMemoryThreshold, got: {err:?}"
		);

		// `parent:hot` must remain intact because the delete aborted.
		let check = db
			.datastore()
			.execute("RETURN record::exists(parent:hot);", &TestDb::owner(), None)
			.await
			.expect("exists query");
		let exists = check.into_iter().next().expect("one result").result.expect("ok");
		assert_eq!(exists, surrealdb_types::Value::Bool(true));
	}

	/// With a temporary store and a tight `FairGovernor` limit, draining more
	/// than `NORMAL_BATCH_SIZE` incoming references spills runs to `TempStore`,
	/// stays within the lease grant (zero overcommits), deletes every temporary
	/// run when finished (including on early `ON DELETE REJECT` failure), and
	/// releases all lease memory.
	#[tokio::test]
	async fn spilling_reference_drain_bounds_memory_and_cleans_up_runs() {
		let store = Arc::new(CountingTempStore::new(1024));
		let governor = Arc::new(FairGovernor::new(32 << 10));
		let config = ConfigMap::empty()
			.with_key_value("spill_part_size", "1024")
			.with_key_value("spill_merge_fan_in", "2")
			.with_key_value("query_memory_minimum", "4096")
			.with_key_value("memory_reserve_chunk", "4096");
		let builder = Datastore::builder()
			.with_memory_governor(Arc::clone(&governor) as Arc<dyn MemoryGovernor>)
			.with_temp_store(Arc::clone(&store) as Arc<dyn TempStore>);
		let db = TestDb::new_on(
			builder,
			"DEFINE TABLE parent SCHEMALESS;
			 DEFINE TABLE ignored SCHEMALESS;
			 DEFINE TABLE child SCHEMALESS;
			 DEFINE TABLE guard SCHEMALESS;
			 DEFINE FIELD target ON ignored TYPE option<record<parent>> REFERENCE ON DELETE IGNORE;
			 DEFINE FIELD target ON child TYPE option<record<parent>> REFERENCE ON DELETE UNSET;
			 DEFINE FIELD target ON guard TYPE option<record<parent>> REFERENCE ON DELETE REJECT;
			 CREATE parent:ignored, parent:hot, parent:guarded RETURN NONE;",
			config,
		)
		.await;

		for chunk_start in (0..650).step_by(50) {
			let chunk_end = chunk_start + 50;
			db.run(&format!(
				"FOR $i IN {chunk_start}..{chunk_end} {{
					LET $k = string::concat('item_', <string>(1000 + $i), '_padding_0123456789abcdef');
					CREATE type::record('ignored', $k) SET target = parent:ignored RETURN NONE;
					CREATE type::record('child', $k) SET target = parent:hot RETURN NONE;
					CREATE type::record('guard', $k) SET target = parent:guarded RETURN NONE;
				}};"
			))
			.await;
		}

		// 1. `ON DELETE IGNORE` drains and iterates all 650 incoming keys across
		// spilled runs without writing 650 child mutations into the transaction's
		// own unspillable write buffer, proving the drain + replay path itself
		// causes zero governor overcommits under the 32 KiB limit.
		let written_before_ignore = store.written(BreakerKind::References);
		let overcommits_before_ignore = governor.overcommits();
		db.run("DELETE parent:ignored;").await;
		assert!(
			store.written(BreakerKind::References) > written_before_ignore,
			"expected incoming references to spill runs under 32 KiB limit"
		);
		assert_eq!(store.inner.runs(), 0, "all spilled runs must be deleted once DELETE completes");
		assert_eq!(governor.granted(), 0, "query lease must be closed after DELETE completes");
		assert_eq!(
			governor.overcommits() - overcommits_before_ignore,
			0,
			"spilling reference drain and replay must not overcommit the governor"
		);

		// 2. `ON DELETE UNSET` drains and spills runs, updates all 650 child
		// records, deletes all temporary runs, and closes the lease.
		let written_before = store.written(BreakerKind::References);
		db.run("DELETE parent:hot;").await;

		let spilled_runs = store.written(BreakerKind::References) - written_before;
		assert!(spilled_runs > 0, "expected incoming references to spill runs under 32 KiB limit");
		assert_eq!(store.inner.runs(), 0, "all spilled runs must be deleted once DELETE completes");
		assert_eq!(governor.granted(), 0, "query lease must be closed after DELETE completes");

		let remaining = db
			.datastore()
			.execute(
				"SELECT VALUE count() FROM child WHERE target != NONE GROUP ALL;",
				&TestDb::owner(),
				None,
			)
			.await
			.expect("count query")
			.remove(0)
			.result
			.expect("count ok");
		assert_eq!(remaining.to_sql(), "[0]");

		// 3. `ON DELETE REJECT` after spilling runs rejects naming the exact
		// lexicographically first referencing record, causes zero overcommits,
		// and cleans up all spilled runs on early abort.
		let written_before_reject = store.written(BreakerKind::References);
		let overcommits_before_reject = governor.overcommits();
		let reject_res = db
			.datastore()
			.execute("DELETE parent:guarded;", &TestDb::owner(), None)
			.await
			.expect("execute")
			.remove(0)
			.result;
		let reject_err =
			reject_res.expect_err("DELETE parent:guarded must be rejected").to_string();
		assert!(
			reject_err.contains("guard:item_1000_padding_0123456789abcdef"),
			"expected first referencing record in key order, got: {reject_err}"
		);
		assert!(
			store.written(BreakerKind::References) > written_before_reject,
			"expected runs to spill before REJECT ran"
		);
		assert_eq!(
			governor.overcommits() - overcommits_before_reject,
			0,
			"spilling reference drain before REJECT must not overcommit the governor"
		);
		assert_eq!(store.inner.runs(), 0, "early REJECT abort must delete all spilled runs");
		assert_eq!(governor.granted(), 0, "early REJECT abort must release the query lease");
	}

	/// `Scheduler` that trips a [`CancelHandle`] once `cancel_at` yields have
	/// occurred (and optionally sleeps to trigger a query timeout).
	struct HookScheduler {
		yields: AtomicUsize,
		cancel_at: usize,
		cancel: Mutex<Option<CancelHandle>>,
		sleep_ms: u64,
		armed: AtomicBool,
	}

	impl Scheduler for HookScheduler {
		fn yield_now(&self) -> YieldFuture {
			let should_act = self.armed.load(Ordering::Acquire);
			let count = if should_act {
				self.yields.fetch_add(1, Ordering::AcqRel) + 1
			} else {
				0
			};
			if should_act
				&& self.cancel_at > 0
				&& count >= self.cancel_at
				&& let Some(handle) = self.cancel.lock().unwrap().as_ref()
			{
				handle.trip();
			}
			let sleep_ms = if should_act {
				self.sleep_ms
			} else {
				0
			};
			Box::pin(async move {
				if sleep_ms > 0 {
					tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
				} else {
					tokio::task::yield_now().await;
				}
			})
		}
	}

	/// `drain_references` bounds cursor reads with `fuel::batch`, yields at
	/// `vm_quantum` boundaries via `fuel::tick`, and aborts mid-drain when
	/// cancelled or past a query timeout instead of spinning uninterruptibly.
	#[tokio::test]
	async fn reference_drain_yields_and_aborts_on_cancellation_and_timeout() {
		let session = TestDb::owner();

		// 1. Direct `drain_references` test with a small batch size (`7`):
		// verifies yield points fire and entries replay in strict key order.
		{
			let db = TestDb::new(
				"DEFINE TABLE parent SCHEMALESS;
				 DEFINE TABLE child SCHEMALESS;
				 DEFINE FIELD target ON child TYPE option<record<parent>> REFERENCE ON DELETE IGNORE;
				 CREATE parent:hot RETURN NONE;
				 FOR $i IN 0..600 {
					CREATE type::record('child', 1000 + $i) SET target = parent:hot RETURN NONE;
				 };",
			)
			.await;
			let exec = db.exec_ctx().await;
			let txn = exec.txn();
			let ns = exec.namespace().expect("ns").ns.namespace_id;
			let db_id = exec.database().expect("db").db.database_id;
			let rid = RecordId {
				table: TableName::from("parent"),
				key: RecordIdKey::String("hot".to_owned().into()),
			};
			let range = ReferenceIdPrefix {
				ns,
				db: db_id,
				tb: Cow::Borrowed(&rid.table),
				id: Cow::Borrowed(&rid.key),
			}
			.range()
			.expect("range");

			fuel::refill(16);
			let yields_before = yields_on_this_thread();
			let mut drained = drain_references(&exec, &txn, range, 7)
				.await
				.expect("drain succeeds")
				.expect("non-empty references");
			let yields_during_drain = yields_on_this_thread() - yields_before;
			assert!(
				yields_during_drain > 0,
				"expected drain_references to reach yield points across 600 keys"
			);

			let mut count = 0usize;
			let mut prev = None;
			while let Some(entry) = drained.next(&exec).await.expect("next") {
				if let Some(prev_rec) = prev.replace(entry.record.clone()) {
					assert!(prev_rec < entry.record, "entries must be yielded in key order");
				}
				assert_eq!(entry.field, "target");
				count += 1;
			}
			assert_eq!(count, 600);
		}

		// 2. End-to-end mid-drain cancellation via `CancelHandle` + `HookScheduler`:
		// with `vm_quantum = 8` and 600 incoming keys, tripping cancellation on
		// yield #3 aborts mid-drain and leaves `parent:hot` intact.
		let cancel_hook = Arc::new(HookScheduler {
			yields: AtomicUsize::new(0),
			cancel_at: 3,
			cancel: Mutex::new(None),
			sleep_ms: 0,
			armed: AtomicBool::new(false),
		});
		let ds_cancel = Arc::new(
			Arc::into_inner(
				Datastore::builder()
					.without_maintenance_tasks()
					.with_config(ConfigMap::empty().with_key_value("vm_quantum", "8"))
					.build_with_path("memory")
					.await
					.expect("datastore"),
			)
			.expect("sole owner")
			.with_scheduler(Arc::clone(&cancel_hook) as Arc<dyn Scheduler>),
		);
		{
			let txn = ds_cancel.transaction(crate::kvs::TransactionType::Write).await.expect("txn");
			txn.ensure_ns_db(None, "test", "test").await.expect("ns/db");
			txn.commit().await.expect("commit");
		}
		for res in ds_cancel
			.execute(
				"DEFINE TABLE parent SCHEMALESS;
				 DEFINE TABLE child SCHEMALESS;
				 DEFINE FIELD target ON child TYPE option<record<parent>> REFERENCE ON DELETE IGNORE;
				 CREATE parent:hot RETURN NONE;
				 FOR $i IN 0..600 {
					CREATE type::record('child', 1000 + $i) SET target = parent:hot RETURN NONE;
				 };",
				&session,
				None,
			)
			.await
			.expect("setup")
		{
			res.result.expect("setup ok");
		}
		let handle = CancelHandle::new();
		*cancel_hook.cancel.lock().unwrap() = Some(handle.clone());
		cancel_hook.armed.store(true, Ordering::Release);
		let cancelled_res = ds_cancel
			.run(QueryRequest::new("DELETE parent:hot;", &session).with_cancel(handle))
			.await
			.expect("run returns statement results")
			.remove(0)
			.result;
		cancel_hook.armed.store(false, Ordering::Release);
		let cancel_err =
			cancelled_res.expect_err("expected DELETE to cancel mid-drain").to_string();
		assert!(
			cancel_err.contains("cancelled") || cancel_err.contains("Canceled"),
			"expected QueryCancelled, got: {cancel_err}"
		);
		assert!(
			cancel_hook.yields.load(Ordering::Acquire) < 20,
			"expected prompt cancellation well before draining all 600 keys in quanta of 8"
		);
		let still_exists = ds_cancel
			.execute("RETURN record::exists(parent:hot);", &session, None)
			.await
			.expect("exists")
			.remove(0)
			.result
			.expect("ok");
		assert_eq!(still_exists, surrealdb_types::Value::Bool(true));

		// 3. End-to-end `DELETE ... TIMEOUT` aborts mid-drain via `fuel::tick`.
		let timeout_hook = Arc::new(HookScheduler {
			yields: AtomicUsize::new(0),
			cancel_at: 0,
			cancel: Mutex::new(None),
			sleep_ms: 5,
			armed: AtomicBool::new(false),
		});
		let ds_timeout = Arc::new(
			Arc::into_inner(
				Datastore::builder()
					.without_maintenance_tasks()
					.with_config(ConfigMap::empty().with_key_value("vm_quantum", "8"))
					.build_with_path("memory")
					.await
					.expect("datastore"),
			)
			.expect("sole owner")
			.with_scheduler(Arc::clone(&timeout_hook) as Arc<dyn Scheduler>),
		);
		{
			let txn =
				ds_timeout.transaction(crate::kvs::TransactionType::Write).await.expect("txn");
			txn.ensure_ns_db(None, "test", "test").await.expect("ns/db");
			txn.commit().await.expect("commit");
		}
		for res in ds_timeout
			.execute(
				"DEFINE TABLE parent SCHEMALESS;
				 DEFINE TABLE child SCHEMALESS;
				 DEFINE FIELD target ON child TYPE option<record<parent>> REFERENCE ON DELETE IGNORE;
				 CREATE parent:hot RETURN NONE;
				 FOR $i IN 0..600 {
					CREATE type::record('child', 1000 + $i) SET target = parent:hot RETURN NONE;
				 };",
				&session,
				None,
			)
			.await
			.expect("setup")
		{
			res.result.expect("setup ok");
		}
		timeout_hook.armed.store(true, Ordering::Release);
		let timed_out = ds_timeout
			.execute("DELETE parent:hot TIMEOUT 2ms;", &session, None)
			.await
			.expect("execute")
			.remove(0)
			.result;
		timeout_hook.armed.store(false, Ordering::Release);
		let err = timed_out.expect_err("expected DELETE to time out during drain").to_string();
		assert!(
			err.contains("timeout") || err.contains("Timedout") || err.contains("beyond"),
			"expected timeout error, got: {err}"
		);
		assert!(
			timeout_hook.yields.load(Ordering::Acquire) < 20,
			"expected prompt abort well before draining all 600 keys in quanta of 8"
		);
	}

	/// Every `ON DELETE` strategy (`IGNORE`, `REJECT`, `CASCADE`, `UNSET` on
	/// single links and collections, and `THEN`) preserves exact semantics when
	/// fan-in exceeds `NORMAL_BATCH_SIZE` and spills across multiple runs.
	#[tokio::test]
	async fn all_on_delete_modes_work_across_multi_batch_spilled_fan_in() {
		let store = Arc::new(CountingTempStore::new(1024));
		let governor = Arc::new(FairGovernor::new(32 << 10));
		let config = ConfigMap::empty()
			.with_key_value("spill_part_size", "1024")
			.with_key_value("spill_merge_fan_in", "2")
			.with_key_value("query_memory_minimum", "4096")
			.with_key_value("memory_reserve_chunk", "4096");
		let builder = Datastore::builder()
			.with_memory_governor(Arc::clone(&governor) as Arc<dyn MemoryGovernor>)
			.with_temp_store(Arc::clone(&store) as Arc<dyn TempStore>);
		let db = TestDb::new_on(
			builder,
			"DEFINE TABLE target SCHEMALESS;
			 DEFINE TABLE c_ignore SCHEMALESS;
			 DEFINE TABLE c_cascade SCHEMALESS;
			 DEFINE TABLE c_unset SCHEMALESS;
			 DEFINE TABLE c_bag SCHEMALESS;
			 DEFINE TABLE c_then SCHEMALESS;
			 DEFINE TABLE tally SCHEMALESS;
			 DEFINE FIELD r ON c_ignore TYPE option<record<target>> REFERENCE ON DELETE IGNORE;
			 DEFINE FIELD r ON c_cascade TYPE option<record<target>> REFERENCE ON DELETE CASCADE;
			 DEFINE FIELD r ON c_unset TYPE option<record<target>> REFERENCE ON DELETE UNSET;
			 DEFINE FIELD r ON c_bag TYPE option<array<record<target>>> REFERENCE ON DELETE UNSET;
			 DEFINE FIELD r ON c_then TYPE option<record<target>>
				REFERENCE ON DELETE THEN (UPSERT tally:runs SET n += 1, last = $reference);
			 CREATE target:ig, target:cas, target:un, target:th, target:keep RETURN NONE;",
			config,
		)
		.await;

		let n = 550usize;
		for chunk_start in (0..n).step_by(50) {
			let chunk_end = chunk_start + 50;
			db.run(&format!(
				"FOR $i IN {chunk_start}..{chunk_end} {{
					LET $k = string::concat('r_', <string>(1000 + $i), '_pad_0123456789');
					CREATE type::record('c_ignore', $k) SET r = target:ig RETURN NONE;
					CREATE type::record('c_cascade', $k) SET r = target:cas RETURN NONE;
					CREATE type::record('c_unset', $k) SET r = target:un RETURN NONE;
					CREATE type::record('c_bag', $k) SET r = [target:un, target:keep] RETURN NONE;
					CREATE type::record('c_then', $k) SET r = target:th RETURN NONE;
				}};"
			))
			.await;
		}

		db.run("DELETE target:ig, target:cas, target:un, target:th;").await;
		assert!(store.written(BreakerKind::References) > 0, "expected spilled reference runs");
		assert_eq!(store.inner.runs(), 0, "all spilled runs cleaned up");

		let results = db
			.datastore()
			.execute(
				"SELECT VALUE count() FROM c_ignore WHERE r = target:ig GROUP ALL;
				 SELECT VALUE count() FROM c_cascade GROUP ALL;
				 SELECT VALUE count() FROM c_unset WHERE r != NONE GROUP ALL;
				 SELECT VALUE count() FROM c_bag WHERE r = [target:keep] GROUP ALL;
				 SELECT VALUE n FROM ONLY tally:runs;",
				&TestDb::owner(),
				None,
			)
			.await
			.expect("verify queries");
		let rendered: Vec<String> =
			results.into_iter().map(|r| r.result.expect("ok").to_sql()).collect();
		assert_eq!(
			rendered,
			vec![
				format!("[{n}]"), // IGNORE leaves all 550 dangling links untouched
				"[0]".to_owned(), // CASCADE deleted all 550 referencing records
				"[0]".to_owned(), // UNSET cleared all 550 single-link fields
				format!("[{n}]"), /* UNSET subtracted target:un from all 550 arrays, keeping
				                   * target:keep */
				format!("{n}"), // THEN ran once per referencing record (550 times)
			]
		);
	}
}
