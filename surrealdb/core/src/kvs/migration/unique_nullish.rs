//! Repairs `NONE` and `NULL` entries in pre-3.3 `UNIQUE` B-tree indexes.
//!
//! Releases 3.0.0 to 3.0.5 stored nullish tuples on `UNIQUE` B-tree indexes
//! inconsistently with the read and write kernels introduced in 3.1.0:
//!
//! - **Bare unique-slot nullish keys (3.0.0–3.0.1, `#1653`).** Compound `UNIQUE` tuples with at
//!   least one non-nullish member and at least one `NONE`/`NULL` member (such as `['k', NONE]`)
//!   were written at the bare unique-slot key (ending in `0x02`, with no record-id suffix).
//!   Releases from 3.1.0 onward delete the record-id-suffixed entry key (`0x03{id}`) on update or
//!   delete, leaving the bare unique-slot key dangling.
//! - **Missing nullish entries (3.0.0–3.0.5, `#1652`).** Single-column `NONE` or `NULL` values and
//!   all-nullish compound tuples wrote no index entry in 3.0.0–3.0.5, and partial-nullish compound
//!   tuples wrote no index entry in 3.0.2–3.0.5. Index scans on 3.1.0+ seek the non-unique entry
//!   range for those predicates and silently miss the unindexed records.
//!
//! # Scope gate (`format_version < BTREE_ENTRY_DOC_IDS_FORMAT_VERSION`)
//!
//! Every B-tree index defined or rebuilt on 3.3.0 or later carries
//! `format_version >= BTREE_ENTRY_DOC_IDS_FORMAT_VERSION` (`2`): no 3.0.x
//! binary could have written to it, and any `REBUILD INDEX` that stamped it
//! already wiped old entries and wrote record-id-suffixed entries for all
//! exempt tuples. Indexes stamped at `2` or above, non-`UNIQUE` indexes,
//! indexes marked `prepare_remove`, and indexes whose build state is not ready
//! (`Building`, `Closing`, `Error`) are skipped from the catalog alone without
//! scanning index keys or table rows.
//!
//! # Two-pass repair per table with qualifying `UNIQUE` indexes
//!
//! 1. **Slot pass (`#1653`).** Scans each qualifying index's key range in bounded pages (`BATCH =
//!    500` keys). Any bare unique-slot key whose decoded values hold a uniqueness-exempt member
//!    (`NONE`, or `NULL` unless `NULLS NOT DISTINCT`) is verified in a write transaction against
//!    the record its value names. If the record still exists and evaluates to a matching exempt
//!    tuple, its record-id-suffixed entry key is written in the index's own `format_version`
//!    spelling before the bare slot key is deleted in the same transaction; otherwise (an update or
//!    delete on `>= 3.1.0` already moved the record on) the stale bare slot key is deleted alone.
//! 2. **Backfill pass (`#1652`).** Scans the table's records once across all of its qualifying
//!    `UNIQUE` indexes in bounded pages (`BATCH = 500` rows). Read snapshots check whether every
//!    exempt tuple of each record already has its record-id-suffixed entry key, opening a write
//!    transaction only for records missing at least one entry.
//!
//! # Rolling upgrade & re-entrancy
//!
//! Every entry this migration writes uses the record-id-suffixed layout and
//! format-version spelling that 3.1.0+ readers and writers already agree on.
//! Every write batch re-reads under conflict detection (`getu_*`) and uses
//! conditional writes (`put_compare_key`, `del_compare`), retrying write
//! conflicts with jittered exponential backoff.

#![deny(clippy::wildcard_enum_match_arm)]

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use surrealdb_datastore::index_shapes::ShapeRecorder;
use surrealdb_types::ToSql;
use tracing::{debug, trace, warn};

use crate::catalog::providers::{DatabaseProvider, NamespaceProvider, TableProvider};
use crate::catalog::{
	BTREE_ENTRY_DOC_IDS_FORMAT_VERSION, DatabaseId, Index, IndexDefinition, IndexId, KeyOrigin,
	NamespaceId, Record, table_key,
};
use crate::exec::ExecutionContext;
use crate::exec::migrate::Replay;
use crate::exec::permission::{PhysicalIndexEntry, index_entry_physical};
use crate::exec::planner::Planner;
use crate::exec::vm::closure::ClosureUnits;
use crate::idx::IndexKeyBase;
use crate::idx::entry::IndexEntryValue;
use crate::idx::index::{Indexable, recorded_shapes};
use crate::idx::kernels::btree::{IndexKeyspace, StoredKey};
use crate::key::schema::{RecordKey, RecordPrefix};
use crate::key::{KVKeyDecode, KVValue, Key, Resumable};
use crate::kvs::ds::Datastore;
use crate::kvs::index::{IndexBuildPhase, entry_image};
use crate::kvs::tasklease::LeaseHandler;
#[cfg(test)]
use crate::kvs::testing::{RetryableConflictSite, maybe_inject_retryable_conflict};
use crate::kvs::version::ledger::{LedgerClass, LedgerId};
use crate::kvs::{Direction, LayoutSet, Transaction, TransactionType};
use crate::val::{RecordId, RecordIdKey, TableName, Value};

const TARGET: &str = "surrealdb::core::kvs::migration";

/// The ledger entry this migration is recorded under, at `/!mg{id}`.
///
/// Compatible, as every startup migration a 4.x build adds is: a build that
/// does not know the entry reads and maintains the repaired `UNIQUE` index
/// entries just like any other 3.1.0+ `UNIQUE` index entries.
pub(super) const LEDGER_ID: LedgerId = LedgerId::new(LedgerClass::Compatible, 11);

/// How many index keys or table records one batch scans at a time.
const BATCH: usize = 500;

/// How many times one write batch is attempted before a conflict fails the
/// migration.
const WRITE_ATTEMPTS: usize = 5;

/// Delay before the first retry; doubled on each attempt, plus jitter.
const RETRY_BACKOFF: Duration = Duration::from_millis(10);

/// One table that holds at least one pre-3.3 `UNIQUE` B-tree index.
struct TableTarget {
	ns: NamespaceId,
	ns_name: String,
	db: DatabaseId,
	db_name: String,
	tb: TableName,
	index_ids: Vec<IndexId>,
}

/// Compiled evaluation state for one qualifying `UNIQUE` index in a transaction.
struct CompiledUniqueIndex {
	def: Arc<IndexDefinition>,
	entry: PhysicalIndexEntry,
}

/// Repairs bare unique-slot nullish keys (`#1653`) and missing nullish entries
/// (`#1652`) across all pre-3.3 `UNIQUE` B-tree indexes in the datastore.
pub(super) async fn repair_nullish_entries_in_unique_indexes(ds: &Datastore) -> Result<()> {
	repair_with_batch_size(ds, BATCH).await
}

async fn repair_with_batch_size(ds: &Datastore, batch_size: usize) -> Result<()> {
	let batch_size = batch_size.max(1);
	let lease = super::lease(ds)?;
	let targets = collect_targets(ds, &lease).await?;
	if targets.is_empty() {
		return Ok(());
	}

	let (mut moved_slots, mut pruned_slots, mut backfilled_entries) = (0usize, 0usize, 0usize);
	for target in &targets {
		for &ix_id in &target.index_ids {
			let (moved, pruned) = repair_index_slots(ds, &lease, target, ix_id, batch_size).await?;
			moved_slots += moved;
			pruned_slots += pruned;
		}
		backfilled_entries += backfill_table_entries(ds, &lease, target, batch_size).await?;
		let _ = lease.try_maintain_lease().await;
	}

	if moved_slots + pruned_slots + backfilled_entries > 0 {
		debug!(
			target: TARGET,
			moved_slots,
			pruned_slots,
			backfilled_entries,
			"Repaired nullish entries in pre-3.3 UNIQUE B-tree indexes"
		);
	}
	Ok(())
}

/// Whether `e` is a commit lost to a concurrent writer: a retryable transaction
/// conflict, or a conditional write whose condition a racing writer broke.
fn is_write_conflict(e: &anyhow::Error) -> bool {
	surrealdb_datastore::is_retryable_transaction_conflict(e)
		|| crate::kvs::is_conditional_write_conflict(e)
}

/// Whether `e` is a storage key refusal for a value that has no index-key
/// encoding (such as a regex, closure, or object with an empty field name,
/// which 3.0.2–3.0.5 skipped before encoding when paired with `NONE`/`NULL`).
fn is_unencodable_key(e: &anyhow::Error) -> bool {
	matches!(
		e.downcast_ref::<surrealdb_kvs::key::Error>(),
		Some(
			surrealdb_kvs::key::Error::Unencodable
				| surrealdb_kvs::key::Error::EmptyFieldName { .. }
		)
	)
}

/// Whether `ix` is a live, queryable pre-3.3 `UNIQUE` B-tree index that a
/// 3.0.0–3.0.5 binary could have written to.
async fn is_qualifying_index(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	ix: &IndexDefinition,
) -> Result<bool> {
	if !matches!(ix.index, Index::Uniq)
		|| ix.prepare_remove
		|| ix.format_version >= BTREE_ENTRY_DOC_IDS_FORMAT_VERSION
	{
		return Ok(false);
	}
	let ikb = IndexKeyBase::new(ns, db, ix.table_name.clone(), ix.index_id);
	let state = txn.get_key(&ikb.new_bs_key(), None).await?;
	Ok(state.is_none_or(|state| matches!(state.phase, IndexBuildPhase::Online)))
}

/// Lists every table in `ds` that carries at least one qualifying pre-3.3
/// `UNIQUE` B-tree index.
async fn collect_targets(ds: &Datastore, lease: &LeaseHandler) -> Result<Vec<TableTarget>> {
	let txn = ds.transaction(TransactionType::Read).await?;
	let collected = async {
		let mut targets = Vec::new();
		for ns in txn.all_ns(None).await?.iter() {
			for db in txn.all_db(ns.namespace_id, None).await?.iter() {
				for tb in txn.all_tb(ns.namespace_id, db.database_id, None).await?.iter() {
					let indexes =
						txn.all_tb_indexes(ns.namespace_id, db.database_id, &tb.name, None).await?;
					let mut qualifying = Vec::new();
					for ix in indexes.iter() {
						if is_qualifying_index(&txn, ns.namespace_id, db.database_id, ix).await? {
							qualifying.push(ix.index_id);
						}
					}
					if !qualifying.is_empty() {
						targets.push(TableTarget {
							ns: ns.namespace_id,
							ns_name: ns.name.clone().into_string(),
							db: db.database_id,
							db_name: db.name.clone().into_string(),
							tb: tb.name.clone(),
							index_ids: qualifying,
						});
					}
				}
				let _ = lease.try_maintain_lease().await;
			}
		}
		Ok::<_, anyhow::Error>(targets)
	}
	.await;
	txn.cancel().await?;
	collected
}

/// Builds a privileged database execution context bound to `txn`, with a fresh
/// closure-unit table for evaluating compiled index column expressions.
async fn database_exec_ctx(
	ds: &Datastore,
	txn: &Arc<Transaction>,
	target: &TableTarget,
) -> Result<ExecutionContext> {
	Ok(ds
		.privileged_database_context(txn, &target.ns_name, &target.db_name)
		.await?
		.with_vm_closures(Arc::new(ClosureUnits::default())))
}

/// Compiles `indexes` against the table's record-id structure in `txn`.
async fn compile_indexes(
	txn: &Transaction,
	exec: &ExecutionContext,
	target: &TableTarget,
	indexes: &[Arc<IndexDefinition>],
) -> Result<Vec<CompiledUniqueIndex>> {
	let key_structure = match txn.get_tb(target.ns, target.db, &target.tb, None).await? {
		Some(tb_def) => {
			let fields = txn.all_tb_fields(target.ns, target.db, &target.tb, None).await?;
			table_key(&tb_def, &fields).filter(|key| key.origin == KeyOrigin::IdField)
		}
		None => None,
	};
	let planner = Planner::new(exec.ctx(), exec.function_registry());
	let mut compiled = Vec::with_capacity(indexes.len());
	for ix in indexes {
		let entry = index_entry_physical(ix, &planner, key_structure.as_deref()).await?;
		compiled.push(CompiledUniqueIndex {
			def: Arc::clone(ix),
			entry,
		});
	}
	Ok(compiled)
}

/// Decodes a stored record value as written and replays any pending table
/// layout migration steps so index expressions see the current record image.
async fn decode_record_data(
	txn: &Transaction,
	exec: &ExecutionContext,
	layouts: &mut LayoutSet,
	replay: Option<&Replay>,
	rid: &RecordId,
	bytes: &[u8],
) -> Result<Value> {
	let (stamp, admitted) = layouts.admit_with_layouts(txn, &rid.table, bytes).await?;
	let mut record =
		Record::decode_admitted_as_written(bytes, admitted.map(|held| &**held), || rid.clone())?;
	if let Some(replay) = replay {
		replay
			.apply(exec, &mut record.data, stamp)
			.await
			.map_err(crate::exec::migrate::into_error)?;
	}
	Ok(record.data)
}

/// Records any unexpected value shapes `vals` stores on `ix` without touching
/// the index's `!it` tracking marker.
async fn record_shapes(
	txn: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
	ix: &IndexDefinition,
	vals: &[Value],
) -> Result<()> {
	if recorded_shapes(vals, ix).next().is_none() {
		return Ok(());
	}
	let known = txn.index_shapes(ns, db, &ix.table_name, ix.index_id).await?;
	if known.records_all(recorded_shapes(vals, ix)) {
		return Ok(());
	}
	let shapes: Vec<_> = recorded_shapes(vals, ix).collect();
	txn.record_index_shapes(ns, db, &ix.table_name, ix.index_id, &shapes, ShapeRecorder::Write)
		.await
}

/// Pass 1 (`#1653`): scans `ix_id`'s B-tree keyspace in bounded pages, moving
/// live bare unique-slot nullish keys to record-id-suffixed entry keys and
/// pruning stale ones.
async fn repair_index_slots(
	ds: &Datastore,
	lease: &LeaseHandler,
	target: &TableTarget,
	ix_id: IndexId,
	batch_size: usize,
) -> Result<(usize, usize)> {
	let (mut moved, mut pruned) = (0usize, 0usize);
	let mut resume: Option<Vec<u8>> = None;
	loop {
		let Some((slot_keys, last)) =
			read_slot_candidates_page(ds, target, ix_id, resume.as_deref(), batch_size).await?
		else {
			return Ok((moved, pruned));
		};
		resume = Some(last);
		if !slot_keys.is_empty() {
			let (m, p) = write_slot_batch_with_retry(ds, target, ix_id, &slot_keys).await?;
			moved += m;
			pruned += p;
		}
		let _ = lease.try_maintain_lease().await;
	}
}

/// Reads up to `batch_size` keys from `ix_id` after `resume`, returning any
/// bare unique-slot keys whose decoded values are exempt from uniqueness along
/// with the last key scanned.
async fn read_slot_candidates_page(
	ds: &Datastore,
	target: &TableTarget,
	ix_id: IndexId,
	resume: Option<&[u8]>,
	batch_size: usize,
) -> Result<Option<(Vec<Vec<u8>>, Vec<u8>)>> {
	let txn = ds.transaction(TransactionType::Read).await?;
	let page = async {
		let Some(ix) =
			txn.get_tb_index_by_id(target.ns, target.db, &target.tb, ix_id, None).await?
		else {
			return Ok(None);
		};
		if !is_qualifying_index(&txn, target.ns, target.db, &ix).await? {
			return Ok(None);
		}
		let keyspace = IndexKeyspace::of(target.ns, target.db, &ix);
		let range = keyspace.all()?;
		let range = match resume {
			Some(resume) => range.resume_after(resume, Direction::Forward),
			None => range,
		};
		let keys = txn.keys(range, batch_size as u32, 0, None).await?;
		let Some(last) = keys.last().cloned() else {
			return Ok(None);
		};
		let candidates = keys
			.into_iter()
			.filter(|key| {
				keyspace
					.decode_unique_slot_values(key)
					.is_some_and(|fd| keyspace.is_exempt_tuple(&fd))
			})
			.collect();
		Ok::<_, anyhow::Error>(Some((candidates, last)))
	}
	.await;
	txn.cancel().await?;
	page
}

async fn write_slot_batch_with_retry(
	ds: &Datastore,
	target: &TableTarget,
	ix_id: IndexId,
	slot_keys: &[Vec<u8>],
) -> Result<(usize, usize)> {
	for attempt in 1..=WRITE_ATTEMPTS {
		let txn = ds.transaction(TransactionType::Write).await?;
		let done = async {
			#[cfg(test)]
			maybe_inject_retryable_conflict(
				RetryableConflictSite::UniqueNullishMigration,
				ds.id(),
			)?;
			repair_slot_batch(ds, &txn, target, ix_id, slot_keys).await
		}
		.await;
		let outcome = match done {
			Ok(counts) => txn.commit().await.map(|()| counts),
			Err(e) => {
				txn.cancel().await?;
				Err(e)
			}
		};
		match outcome {
			Err(e) if attempt < WRITE_ATTEMPTS && is_write_conflict(&e) => {
				trace!(
					target: TARGET,
					attempt,
					"Retrying UNIQUE nullish slot repair batch after a write conflict"
				);
				let base = RETRY_BACKOFF * (1 << (attempt - 1));
				let jitter = Duration::from_millis(rand::random::<u64>() % 20);
				crate::common::time::sleep(base + jitter).await;
			}
			other => return other,
		}
	}
	unreachable!("the final attempt returns rather than looping")
}

/// Repairs one batch of bare unique-slot nullish keys inside `txn`.
async fn repair_slot_batch(
	ds: &Datastore,
	txn: &Arc<Transaction>,
	target: &TableTarget,
	ix_id: IndexId,
	slot_keys: &[Vec<u8>],
) -> Result<(usize, usize)> {
	let Some(ix) = txn.get_tb_index_by_id(target.ns, target.db, &target.tb, ix_id, None).await?
	else {
		return Ok((0, 0));
	};
	if !is_qualifying_index(txn, target.ns, target.db, &ix).await? {
		return Ok((0, 0));
	}

	let exec = database_exec_ctx(ds, txn, target).await?;
	let mut compiled_list = compile_indexes(txn, &exec, target, std::slice::from_ref(&ix)).await?;
	let Some(compiled) = compiled_list.pop() else {
		return Ok((0, 0));
	};
	let replay = crate::exec::migrate::replay_for(&exec, &target.tb, None)
		.await
		.map_err(crate::exec::migrate::into_error)?;
	let mut layouts = LayoutSet::new(target.ns, target.db, None);
	let keyspace = IndexKeyspace::of(target.ns, target.db, &compiled.def);
	let mut written_in_tx: HashSet<Vec<u8>> = HashSet::new();

	let (mut moved, mut pruned) = (0usize, 0usize);
	for raw_key in slot_keys {
		let Some(current_raw) = txn.getu_raw(Key::from(raw_key.as_slice())).await? else {
			continue;
		};
		let entry_val = match IndexEntryValue::kv_decode_value(&current_raw, ()) {
			Ok(val) => val,
			Err(e) => {
				warn!(
					target: TARGET,
					table = %target.tb,
					index = %compiled.def.name,
					error = %e,
					"Deleting a bare UNIQUE slot nullish entry whose value does not decode"
				);
				txn.del_compare(Key::from(raw_key.as_slice()), Some(current_raw.as_slice()))
					.await?;
				pruned += 1;
				continue;
			}
		};

		let mut matched_live_record = false;
		if entry_val.rid.table == target.tb {
			let rec_key = RecordKey::new(
				target.ns,
				target.db,
				Cow::Borrowed(&target.tb),
				Cow::Borrowed(&entry_val.rid.key),
			);
			if let Some(rec_bytes) = txn.getu_key_raw(&rec_key).await? {
				let data = decode_record_data(
					txn,
					&exec,
					&mut layouts,
					replay.as_ref(),
					&entry_val.rid,
					&rec_bytes,
				)
				.await?;
				let image = entry_image(&data, &entry_val.rid, compiled.entry.reads_record_id());
				if let Some(vals) = compiled.entry.values(&image, &exec).await? {
					let mut matching_comb = None;
					for comb in Indexable::new(vals.clone(), &compiled.def) {
						if !keyspace.is_exempt_tuple(&comb) {
							continue;
						}
						match keyspace.unique_key(&comb) {
							Ok(slot) if slot.as_slice() == raw_key.as_slice() => {
								matching_comb = Some(comb);
								break;
							}
							Ok(_) => {}
							Err(e) if is_unencodable_key(&e) => {}
							Err(e) => return Err(e),
						}
					}
					if let Some(comb) = matching_comb {
						matched_live_record = true;
						record_shapes(txn, target.ns, target.db, &compiled.def, &vals).await?;
						let ek = keyspace.entry_key(&comb, &entry_val.rid.key)?;
						let stored = StoredKey {
							key: ek,
							unique: false,
						};
						if written_in_tx.insert(stored.key.as_slice().to_vec())
							&& !txn.exists_key(&stored, None).await?
						{
							let migrated = IndexEntryValue {
								rid: entry_val.rid.clone(),
								doc_id: None,
								point: None,
							};
							txn.put_compare_key(&stored, &migrated, None).await?;
						}
					}
				}
			}
		}

		txn.del_compare(Key::from(raw_key.as_slice()), Some(current_raw.as_slice())).await?;
		if matched_live_record {
			moved += 1;
		} else {
			pruned += 1;
		}
	}

	Ok((moved, pruned))
}

/// Pass 2 (`#1652`): scans `target.tb` once across all qualifying `UNIQUE`
/// indexes in bounded pages, writing any missing record-id-suffixed entries for
/// exempt (`NONE`/`NULL`) tuples.
async fn backfill_table_entries(
	ds: &Datastore,
	lease: &LeaseHandler,
	target: &TableTarget,
	batch_size: usize,
) -> Result<usize> {
	let mut backfilled = 0usize;
	let mut resume: Option<Vec<u8>> = None;
	loop {
		let Some((missing_ids, last)) =
			read_missing_records_page(ds, target, resume.as_deref(), batch_size).await?
		else {
			return Ok(backfilled);
		};
		resume = Some(last);
		if !missing_ids.is_empty() {
			backfilled += write_backfill_batch_with_retry(ds, target, &missing_ids).await?;
		}
		let _ = lease.try_maintain_lease().await;
	}
}

/// Scans up to `batch_size` records of `target.tb` after `resume` in a read
/// snapshot, returning the record IDs that lack at least one exempt `UNIQUE`
/// entry along with the raw key of the last record read.
async fn read_missing_records_page(
	ds: &Datastore,
	target: &TableTarget,
	resume: Option<&[u8]>,
	batch_size: usize,
) -> Result<Option<(Vec<RecordIdKey>, Vec<u8>)>> {
	let txn = ds.transaction(TransactionType::Read).await?;
	let page = async {
		let mut live_defs = Vec::with_capacity(target.index_ids.len());
		for &ix_id in &target.index_ids {
			if let Some(ix) =
				txn.get_tb_index_by_id(target.ns, target.db, &target.tb, ix_id, None).await?
				&& is_qualifying_index(&txn, target.ns, target.db, &ix).await?
			{
				live_defs.push(ix);
			}
		}
		if live_defs.is_empty() {
			return Ok(None);
		}

		let range = RecordPrefix::new(target.ns, target.db, Cow::Borrowed(&target.tb)).range()?;
		let range = match resume {
			Some(resume) => range.resume_after(resume, Direction::Forward),
			None => range,
		};
		let batch = txn.batch_keys_vals_raw(range, batch_size as u32, None).await?;
		let Some((last_key, _)) = batch.result.last() else {
			return Ok(None);
		};
		let last_key = last_key.clone();

		let exec = database_exec_ctx(ds, &txn, target).await?;
		let compiled = compile_indexes(&txn, &exec, target, &live_defs).await?;
		let replay = crate::exec::migrate::replay_for(&exec, &target.tb, None)
			.await
			.map_err(crate::exec::migrate::into_error)?;
		let mut layouts = LayoutSet::new(target.ns, target.db, None);

		let mut missing_ids = Vec::new();
		for (raw_key, raw_val) in &batch.result {
			let rec_key = RecordKey::decode_key(raw_key)?;
			let rid = RecordId {
				table: rec_key.tb.into_owned(),
				key: rec_key.id.into_owned(),
			};
			let data = decode_record_data(
				&txn,
				&exec,
				&mut layouts,
				replay.as_ref(),
				&rid,
				raw_val.as_slice(),
			)
			.await?;
			let mut record_missing = false;
			for ix in &compiled {
				let keyspace = IndexKeyspace::of(target.ns, target.db, &ix.def);
				let image = entry_image(&data, &rid, ix.entry.reads_record_id());
				let Some(vals) = ix.entry.values(&image, &exec).await? else {
					continue;
				};
				for comb in Indexable::new(vals, &ix.def) {
					if !keyspace.is_exempt_tuple(&comb) {
						continue;
					}
					let ek = match keyspace.entry_key(&comb, &rid.key) {
						Ok(ek) => ek,
						Err(e) if is_unencodable_key(&e) => continue,
						Err(e) => return Err(e),
					};
					let stored = StoredKey {
						key: ek,
						unique: false,
					};
					if !txn.exists_key(&stored, None).await? {
						record_missing = true;
						break;
					}
				}
				if record_missing {
					break;
				}
			}
			if record_missing {
				missing_ids.push(rid.key);
			}
		}

		Ok::<_, anyhow::Error>(Some((missing_ids, last_key)))
	}
	.await;
	txn.cancel().await?;
	page
}

async fn write_backfill_batch_with_retry(
	ds: &Datastore,
	target: &TableTarget,
	record_ids: &[RecordIdKey],
) -> Result<usize> {
	for attempt in 1..=WRITE_ATTEMPTS {
		let txn = ds.transaction(TransactionType::Write).await?;
		let done = async {
			#[cfg(test)]
			maybe_inject_retryable_conflict(
				RetryableConflictSite::UniqueNullishMigration,
				ds.id(),
			)?;
			backfill_records_batch(ds, &txn, target, record_ids).await
		}
		.await;
		let outcome = match done {
			Ok(n) => txn.commit().await.map(|()| n),
			Err(e) => {
				txn.cancel().await?;
				Err(e)
			}
		};
		match outcome {
			Err(e) if attempt < WRITE_ATTEMPTS && is_write_conflict(&e) => {
				trace!(
					target: TARGET,
					attempt,
					"Retrying UNIQUE nullish backfill batch after a write conflict"
				);
				let base = RETRY_BACKOFF * (1 << (attempt - 1));
				let jitter = Duration::from_millis(rand::random::<u64>() % 20);
				crate::common::time::sleep(base + jitter).await;
			}
			other => return other,
		}
	}
	unreachable!("the final attempt returns rather than looping")
}

/// Re-reads `record_ids` inside `txn` and writes any missing exempt `UNIQUE`
/// entries on `target`'s qualifying indexes.
async fn backfill_records_batch(
	ds: &Datastore,
	txn: &Arc<Transaction>,
	target: &TableTarget,
	record_ids: &[RecordIdKey],
) -> Result<usize> {
	let mut live_defs = Vec::with_capacity(target.index_ids.len());
	for &ix_id in &target.index_ids {
		if let Some(ix) =
			txn.get_tb_index_by_id(target.ns, target.db, &target.tb, ix_id, None).await?
			&& is_qualifying_index(txn, target.ns, target.db, &ix).await?
		{
			live_defs.push(ix);
		}
	}
	if live_defs.is_empty() {
		return Ok(0);
	}

	let exec = database_exec_ctx(ds, txn, target).await?;
	let compiled = compile_indexes(txn, &exec, target, &live_defs).await?;
	let replay = crate::exec::migrate::replay_for(&exec, &target.tb, None)
		.await
		.map_err(crate::exec::migrate::into_error)?;
	let mut layouts = LayoutSet::new(target.ns, target.db, None);
	let mut written_in_tx: HashSet<Vec<u8>> = HashSet::new();
	let mut backfilled = 0usize;

	for id in record_ids {
		let rec_key =
			RecordKey::new(target.ns, target.db, Cow::Borrowed(&target.tb), Cow::Borrowed(id));
		let Some(rec_bytes) = txn.getu_key_raw(&rec_key).await? else {
			continue;
		};
		let rid = RecordId {
			table: target.tb.clone(),
			key: id.clone(),
		};
		let data =
			decode_record_data(txn, &exec, &mut layouts, replay.as_ref(), &rid, &rec_bytes).await?;
		let entry_val = IndexEntryValue {
			rid: rid.clone(),
			doc_id: None,
			point: None,
		};

		for ix in &compiled {
			let keyspace = IndexKeyspace::of(target.ns, target.db, &ix.def);
			let image = entry_image(&data, &rid, ix.entry.reads_record_id());
			let Some(vals) = ix.entry.values(&image, &exec).await? else {
				continue;
			};
			let mut recorded_for_record = false;
			for comb in Indexable::new(vals.clone(), &ix.def) {
				if !keyspace.is_exempt_tuple(&comb) {
					continue;
				}
				let ek = match keyspace.entry_key(&comb, &rid.key) {
					Ok(ek) => ek,
					Err(e) if is_unencodable_key(&e) => {
						warn!(
							target: TARGET,
							table = %target.tb,
							index = %ix.def.name,
							record = %rid.to_sql(),
							error = %e,
							"Skipping unencodable indexed value while backfilling nullish UNIQUE entry"
						);
						continue;
					}
					Err(e) => return Err(e),
				};
				let stored = StoredKey {
					key: ek,
					unique: false,
				};
				if !written_in_tx.insert(stored.key.as_slice().to_vec()) {
					continue;
				}
				if !txn.exists_key(&stored, None).await? {
					if !recorded_for_record {
						record_shapes(txn, target.ns, target.db, &ix.def, &vals).await?;
						recorded_for_record = true;
					}
					txn.put_compare_key(&stored, &entry_val, None).await?;
					backfilled += 1;
				}
			}
		}
	}

	Ok(backfilled)
}

#[cfg(all(test, feature = "kv-mem"))]
mod tests {
	use uuid::Uuid;

	use super::*;
	use crate::catalog::TableDefinition;
	use crate::dbs::Session;
	use crate::key::schema::{MigrationKey, StorageVersionKey, VersionKey};
	use crate::kvs::migration::{LEDGER, MIGRATIONS, record_baseline, run_with};
	use crate::kvs::testing::inject_retryable_conflicts;
	use crate::kvs::version::{MajorVersion, StorageVersion};
	use crate::val::{Array, Datetime};

	async fn run_sql(ds: &Datastore, sql: &str) -> Vec<surrealdb_types::Value> {
		let ses = Session::owner().with_ns("test").with_db("test");
		let res = ds.execute(sql, &ses, None).await.expect("SQL execution should succeed");
		res.into_iter().map(|r| r.result.expect("statement should succeed")).collect()
	}

	async fn query_one(ds: &Datastore, sql: &str) -> surrealdb_types::Value {
		let mut out = run_sql(ds, sql).await;
		assert_eq!(out.len(), 1, "expected 1 statement result for `{sql}`, got {}", out.len());
		out.pop().expect("checked single statement result")
	}

	/// Downgrades `ix_name` on `tb_name` in `test/test` to `format_version = 0`
	/// (the stamp every `< 3.3.0` index carries) and returns `(ns, db, ix_def)`.
	async fn downgrade_index_to_pre_3_3(
		ds: &Datastore,
		tb_name: &str,
		ix_name: &str,
	) -> (NamespaceId, DatabaseId, IndexDefinition) {
		let txn = ds.transaction(TransactionType::Write).await.expect("write txn");
		let ns = txn.expect_ns_by_name("test").await.expect("namespace").namespace_id;
		let db = txn.expect_db_by_name("test", "test").await.expect("database").database_id;
		let tb = TableName::from(tb_name);
		let current = txn
			.get_tb_index(ns, db, &tb, ix_name, None)
			.await
			.expect("read index")
			.expect("index should exist");
		let mut downgraded = (*current).clone();
		downgraded.format_version = 0;
		txn.put_tb_index(ns, db, &tb, &downgraded).await.expect("put downgraded index");
		let table_def = txn.expect_tb(ns, db, &tb).await.expect("table definition");
		let restamped = TableDefinition {
			cache_indexes_ts: Uuid::now_v7(),
			..(*table_def).clone()
		};
		txn.replace_tb("test", "test", &restamped).await.expect("replace table");
		txn.commit().await.expect("commit downgrade");
		(ns, db, downgraded)
	}

	/// Replaces `rid`'s `entry_key` on `ix` with the legacy 3.0.0–3.0.1 bare
	/// unique-slot key for `tuple`.
	async fn rewrite_as_legacy_3_0_0_slot(
		ds: &Datastore,
		ns: NamespaceId,
		db: DatabaseId,
		ix: &IndexDefinition,
		rid: &RecordId,
		tuple: &[Value],
	) {
		let ks = IndexKeyspace::of(ns, db, ix);
		let ek = ks.entry_key(tuple, &rid.key).expect("encode entry key");
		let uk = ks.unique_key(tuple).expect("encode unique key");
		let val = IndexEntryValue {
			rid: rid.clone(),
			doc_id: None,
			point: None,
		};
		let txn = ds.transaction(TransactionType::Write).await.expect("write txn");
		txn.del(ek).await.expect("delete entry key");
		txn.set_key(
			&StoredKey {
				key: uk,
				unique: true,
			},
			&val,
		)
		.await
		.expect("write legacy slot key");
		txn.commit().await.expect("commit legacy slot");
	}

	/// Deletes `rid`'s `entry_key` on `ix`, reproducing a 3.0.0–3.0.5 write that
	/// skipped indexing a nullish value.
	async fn drop_nullish_entry_as_3_0_x(
		ds: &Datastore,
		ns: NamespaceId,
		db: DatabaseId,
		ix: &IndexDefinition,
		rid: &RecordId,
		tuple: &[Value],
	) {
		let ks = IndexKeyspace::of(ns, db, ix);
		let ek = ks.entry_key(tuple, &rid.key).expect("encode entry key");
		let txn = ds.transaction(TransactionType::Write).await.expect("write txn");
		txn.del(ek).await.expect("delete entry key");
		txn.commit().await.expect("commit entry drop");
	}

	/// `#1653`: live bare unique-slot nullish entries from 3.0.0/3.0.1 are moved
	/// to record-id-suffixed entries, so subsequent `UPDATE`, `DELETE`, and
	/// re-`CREATE` leave no stale or duplicate rows.
	#[tokio::test]
	async fn live_bare_nullish_slots_move_to_entries_and_update_cleanly() {
		let ds = Datastore::new("memory").await.unwrap();
		run_sql(
			&ds,
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test;
			 DEFINE TABLE pair SCHEMALESS;
			 DEFINE FIELD a ON pair TYPE string;
			 DEFINE FIELD b ON pair TYPE option<string | null>;
			 DEFINE INDEX pair_ab ON pair FIELDS a, b UNIQUE;
			 CREATE pair:1 SET a = 'k', b = 'v';
			 CREATE pair:2 SET a = 'k';
			 CREATE pair:3 SET a = 'k', b = NULL;
			 CREATE pair:4 SET a = 'j', b = 'v';
			 CREATE pair:5 SET a = 'j';",
		)
		.await;

		let (ns, db, ix) = downgrade_index_to_pre_3_3(&ds, "pair", "pair_ab").await;
		// Rewrite complete entries with doc_id: None too, matching a 3.0.0 store.
		for (id, tuple) in [
			(1, vec![Value::from("k"), Value::from("v")]),
			(4, vec![Value::from("j"), Value::from("v")]),
		] {
			let rid = RecordId::new(TableName::from("pair"), RecordIdKey::from(id));
			let uk = IndexKeyspace::of(ns, db, &ix).unique_key(&tuple).unwrap();
			let txn = ds.transaction(TransactionType::Write).await.unwrap();
			txn.set_key(
				&StoredKey {
					key: uk,
					unique: true,
				},
				&IndexEntryValue {
					rid,
					doc_id: None,
					point: None,
				},
			)
			.await
			.unwrap();
			txn.commit().await.unwrap();
		}
		// Synthesize 3.0.0/3.0.1 bare unique-slot keys for the nullish tuples.
		for (id, tuple) in [
			(2, vec![Value::from("k"), Value::None]),
			(3, vec![Value::from("k"), Value::Null]),
			(5, vec![Value::from("j"), Value::None]),
		] {
			let rid = RecordId::new(TableName::from("pair"), RecordIdKey::from(id));
			rewrite_as_legacy_3_0_0_slot(&ds, ns, db, &ix, &rid, &tuple).await;
		}

		repair_nullish_entries_in_unique_indexes(&ds).await.unwrap();
		// Idempotent on a second run.
		repair_nullish_entries_in_unique_indexes(&ds).await.unwrap();

		// Coexisting nullish writes + updates + deletes + re-creates match NOINDEX.
		run_sql(
			&ds,
			"CREATE pair:7 SET a = 'k';
			 CREATE pair:8 SET a = 'k', b = NULL;
			 UPDATE pair:2 SET b = 'w';
			 DELETE pair:3;
			 CREATE pair:3 SET a = 'k', b = 'z';",
		)
		.await;

		for q in [
			"SELECT VALUE id FROM pair WHERE a = 'k' AND b = NONE ORDER BY id",
			"SELECT VALUE id FROM pair WHERE a = 'k' AND b = NULL ORDER BY id",
			"SELECT VALUE id FROM pair WHERE a = 'k' ORDER BY id",
			"SELECT VALUE id FROM pair WHERE a = 'j' ORDER BY id",
			"SELECT count() FROM pair WHERE a = 'k' GROUP ALL",
		] {
			let indexed = query_one(&ds, q).await;
			let noindex_q = q.replacen("FROM pair", "FROM pair WITH NOINDEX", 1);
			let noindex = query_one(&ds, &noindex_q).await;
			assert_eq!(indexed, noindex, "mismatch on `{q}`");
		}
	}

	/// `#1653`: bare unique-slot nullish keys left behind by an earlier `>= 3.1.0`
	/// `UPDATE` or `DELETE` (including delete + re-create) are pruned without
	/// duplicating or corrupting live entries.
	#[tokio::test]
	async fn stale_bare_nullish_slots_after_update_or_delete_are_pruned() {
		let ds = Datastore::new("memory").await.unwrap();
		run_sql(
			&ds,
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test;
			 DEFINE TABLE pair SCHEMALESS;
			 DEFINE FIELD a ON pair TYPE string;
			 DEFINE FIELD b ON pair TYPE option<string | null>;
			 DEFINE INDEX pair_ab ON pair FIELDS a, b UNIQUE;
			 CREATE pair:1 SET a = 'k', b = 'v';
			 CREATE pair:2 SET a = 'k';
			 CREATE pair:3 SET a = 'k', b = NULL;
			 CREATE pair:4 SET a = 'k';",
		)
		.await;

		let (ns, db, ix) = downgrade_index_to_pre_3_3(&ds, "pair", "pair_ab").await;
		for (id, tuple) in [
			(2, vec![Value::from("k"), Value::None]),
			(3, vec![Value::from("k"), Value::Null]),
			(4, vec![Value::from("k"), Value::None]),
		] {
			let rid = RecordId::new(TableName::from("pair"), RecordIdKey::from(id));
			rewrite_as_legacy_3_0_0_slot(&ds, ns, db, &ix, &rid, &tuple).await;
		}

		// Simulate mutations that ran on 3.1.0–4.0.x BEFORE this migration:
		// - pair:2 updated to b = 'w' (left stale ['k', NONE] slot)
		// - pair:3 deleted (left phantom ['k', NULL] slot)
		// - pair:4 deleted and re-created with ['k', NONE] (wrote entry_key beside bare slot!)
		run_sql(
			&ds,
			"UPDATE pair:2 SET b = 'w';
			 DELETE pair:3;
			 DELETE pair:4;
			 CREATE pair:4 SET a = 'k';",
		)
		.await;

		// Before repair, ['k', NONE] wrongly includes pair:2 and ['k', NULL] returns deleted
		// pair:3!
		let broken_null =
			query_one(&ds, "SELECT VALUE id FROM pair WHERE a = 'k' AND b = NULL").await;
		assert_eq!(broken_null.to_sql(), "[pair:3]");

		repair_nullish_entries_in_unique_indexes(&ds).await.unwrap();
		repair_nullish_entries_in_unique_indexes(&ds).await.unwrap();

		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM pair WHERE a = 'k' AND b = NONE ORDER BY id")
				.await
				.to_sql(),
			"[pair:4]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM pair WHERE a = 'k' AND b = NULL ORDER BY id")
				.await
				.to_sql(),
			"[]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM pair WHERE a = 'k' ORDER BY id").await.to_sql(),
			"[pair:1, pair:2, pair:4]"
		);
	}

	/// `#1652`: missing single-column, all-nullish compound, partial-nullish
	/// compound, and array fan-out nullish entries from 3.0.0–3.0.5 are
	/// backfilled and match `WITH NOINDEX` on reads and subsequent writes.
	#[tokio::test]
	async fn missing_nullish_entries_from_3_0_0_to_3_0_5_are_backfilled() {
		let ds = Datastore::new("memory").await.unwrap();
		run_sql(
			&ds,
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test;
			 DEFINE TABLE solo SCHEMALESS;
			 DEFINE INDEX solo_v ON solo FIELDS v UNIQUE;
			 CREATE solo:1 SET v = 'a';
			 CREATE solo:2 SET v = NULL;
			 CREATE solo:3 SET v = NULL;
			 CREATE solo:4 SET w = 1;
			 CREATE solo:5 SET v = ['x', 'x', NONE];

			 DEFINE TABLE nul SCHEMALESS;
			 DEFINE INDEX nul_ab ON nul FIELDS a, b UNIQUE;
			 CREATE nul:1 SET a = 'k', b = 'v';
			 CREATE nul:2 SET a = 'k';
			 CREATE nul:3 SET a = 'k';
			 CREATE nul:4 SET a = 'k', b = NULL;
			 CREATE nul:5;",
		)
		.await;

		let (ns, db, solo_ix) = downgrade_index_to_pre_3_3(&ds, "solo", "solo_v").await;
		let (_, _, nul_ix) = downgrade_index_to_pre_3_3(&ds, "nul", "nul_ab").await;

		for (id, tuple) in [
			(2, vec![Value::Null]),
			(3, vec![Value::Null]),
			(4, vec![Value::None]),
			(5, vec![Value::None]),
		] {
			let rid = RecordId::new(TableName::from("solo"), RecordIdKey::from(id));
			drop_nullish_entry_as_3_0_x(&ds, ns, db, &solo_ix, &rid, &tuple).await;
		}
		for (id, tuple) in [
			(2, vec![Value::from("k"), Value::None]),
			(3, vec![Value::from("k"), Value::None]),
			(4, vec![Value::from("k"), Value::Null]),
			(5, vec![Value::None, Value::None]),
		] {
			let rid = RecordId::new(TableName::from("nul"), RecordIdKey::from(id));
			drop_nullish_entry_as_3_0_x(&ds, ns, db, &nul_ix, &rid, &tuple).await;
		}

		// Confirm entries are genuinely missing before migration.
		assert_eq!(query_one(&ds, "SELECT VALUE id FROM solo WHERE v = NULL").await.to_sql(), "[]");
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM nul WHERE a = 'k' AND b = NONE").await.to_sql(),
			"[]"
		);

		// Run across multiple small batches AND conflict injection to exercise
		// pagination, duplicate array elements (`['x', 'x', NONE]`), and retry.
		let _conflict =
			inject_retryable_conflicts(RetryableConflictSite::UniqueNullishMigration, ds.id(), 2);
		repair_with_batch_size(&ds, 2).await.unwrap();
		// Second run is a read-only no-op.
		repair_with_batch_size(&ds, 2).await.unwrap();

		for q in [
			"SELECT VALUE id FROM solo WHERE v = NULL ORDER BY id",
			"SELECT VALUE id FROM solo WHERE v = NONE ORDER BY id",
			"SELECT VALUE id FROM solo WHERE v CONTAINS NONE ORDER BY id",
			"SELECT VALUE id FROM solo WHERE v = 'a' ORDER BY id",
			"SELECT VALUE id FROM nul WHERE a = 'k' AND b = NONE ORDER BY id",
			"SELECT VALUE id FROM nul WHERE a = 'k' AND b = NULL ORDER BY id",
			"SELECT VALUE id FROM nul WHERE a = NONE AND b = NONE ORDER BY id",
			"SELECT VALUE id FROM nul WHERE a = 'k' ORDER BY id",
		] {
			let indexed = query_one(&ds, q).await;
			let table = if q.contains("FROM solo") {
				"FROM solo"
			} else {
				"FROM nul"
			};
			let noindex =
				query_one(&ds, &q.replacen(table, &format!("{table} WITH NOINDEX"), 1)).await;
			assert_eq!(indexed, noindex, "mismatch on `{q}`");
		}

		// Subsequent updates and deletes cleanly remove the backfilled entries.
		run_sql(
			&ds,
			"UPDATE solo:2 SET v = 'b';
			 DELETE solo:4;
			 UPDATE nul:2 SET b = 'w';
			 DELETE nul:5;",
		)
		.await;
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM solo WHERE v = NULL ORDER BY id").await.to_sql(),
			"[solo:3]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM solo WHERE v = NONE ORDER BY id").await.to_sql(),
			"[]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM solo WHERE v CONTAINS NONE ORDER BY id")
				.await
				.to_sql(),
			"[solo:5]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM nul WHERE a = 'k' AND b = NONE ORDER BY id")
				.await
				.to_sql(),
			"[nul:3]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM nul WHERE a = NONE AND b = NONE ORDER BY id")
				.await
				.to_sql(),
			"[]"
		);
	}

	/// Modern indexes (`format_version >= BTREE_ENTRY_DOC_IDS_FORMAT_VERSION`)
	/// and `NULLS NOT DISTINCT` `NULL` slots are left untouched.
	#[tokio::test]
	async fn modern_indexes_and_nulls_not_distinct_slots_are_untouched() {
		let ds = Datastore::new("memory").await.unwrap();
		run_sql(
			&ds,
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test;
			 DEFINE TABLE modern SCHEMALESS;
			 DEFINE INDEX modern_v ON modern FIELDS v UNIQUE;
			 CREATE modern:1 SET v = NULL;
			 DEFINE TABLE nnd SCHEMALESS;
			 DEFINE INDEX nnd_ab ON nnd FIELDS a, b UNIQUE NULLS NOT DISTINCT;
			 CREATE nnd:1 SET a = 'k', b = NULL;",
		)
		.await;

		let txn = ds.transaction(TransactionType::Read).await.unwrap();
		let ns = txn.expect_ns_by_name("test").await.unwrap().namespace_id;
		let db = txn.expect_db_by_name("test", "test").await.unwrap().database_id;
		let modern_ix = txn
			.get_tb_index(ns, db, &TableName::from("modern"), "modern_v", None)
			.await
			.unwrap()
			.unwrap();
		assert!(modern_ix.format_version >= BTREE_ENTRY_DOC_IDS_FORMAT_VERSION);
		txn.cancel().await.unwrap();

		let lease = super::super::lease(&ds).unwrap();
		assert!(
			collect_targets(&ds, &lease).await.unwrap().is_empty(),
			"indexes stamped at >= 2 must not be selected for scanning"
		);

		// Even if a NULLS NOT DISTINCT index had format_version = 0, its NULL
		// slot is NOT exempt, so Pass 1 must keep the unique slot intact!
		downgrade_index_to_pre_3_3(&ds, "nnd", "nnd_ab").await;
		repair_nullish_entries_in_unique_indexes(&ds).await.unwrap();
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM nnd WHERE a = 'k' AND b = NULL").await.to_sql(),
			"[nnd:1]"
		);
	}

	/// End-to-end startup `run_with(&ds, MIGRATIONS, ...)` selects migration 11
	/// on an upgraded store, repairs both `#1652` and `#1653`, and records
	/// `LEDGER_ID` in `/!mg`.
	#[tokio::test]
	async fn startup_migration_registry_selects_and_records_ledger_id() {
		let ds = Datastore::new("memory").await.unwrap();
		run_sql(
			&ds,
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test;
			 DEFINE TABLE t SCHEMALESS;
			 DEFINE INDEX t_ab ON t FIELDS a, b UNIQUE;
			 CREATE t:1 SET a = 'k';
			 CREATE t:2;",
		)
		.await;
		let (ns, db, ix) = downgrade_index_to_pre_3_3(&ds, "t", "t_ab").await;
		rewrite_as_legacy_3_0_0_slot(
			&ds,
			ns,
			db,
			&ix,
			&RecordId::new(TableName::from("t"), RecordIdKey::from(1)),
			&[Value::from("k"), Value::None],
		)
		.await;
		drop_nullish_entry_as_3_0_x(
			&ds,
			ns,
			db,
			&ix,
			&RecordId::new(TableName::from("t"), RecordIdKey::from(2)),
			&[Value::None, Value::None],
		)
		.await;

		// Simulate a datastore upgraded from 4.0.0 before migration 11.
		crate::kvs::migration::tests::at_the_legacy_level(&ds).await;
		record_baseline(&ds, LEDGER).await.unwrap();
		let txn = ds.transaction(TransactionType::Write).await.unwrap();
		txn.set_key(&VersionKey {}, &MajorVersion::latest()).await.unwrap();
		txn.set_key(&StorageVersionKey {}, &StorageVersion::parse("4.0.0").unwrap()).await.unwrap();
		txn.del_key(&MigrationKey::new(LEDGER_ID.raw())).await.unwrap();
		txn.commit().await.unwrap();

		run_with(&ds, MIGRATIONS, &[], &StorageVersion::current(), false).await.unwrap();

		let txn = ds.transaction(TransactionType::Read).await.unwrap();
		let recorded = txn.exists_key(&MigrationKey::new(LEDGER_ID.raw()), None).await.unwrap();
		txn.cancel().await.unwrap();
		assert!(recorded, "LEDGER_ID must be recorded after startup migration");

		run_sql(&ds, "UPDATE t:1 SET b = 'x';").await;
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM t WHERE a = 'k' AND b = NONE").await.to_sql(),
			"[]"
		);
		assert_eq!(
			query_one(&ds, "SELECT VALUE id FROM t WHERE a = NONE AND b = NONE").await.to_sql(),
			"[t:2]"
		);
	}

	/// `format_version = 0` indexes encoding RFC 3339 `Datetime` text and
	/// named record-id component columns (`TYPE [part: string, seq: int]`)
	/// preserve the index's `format_version` spelling across both Pass 1 and
	/// Pass 2.
	#[tokio::test]
	async fn legacy_datetime_spelling_and_keyed_record_id_columns_round_trip() {
		let ds = Datastore::new("memory").await.unwrap();
		run_sql(
			&ds,
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test;
			 DEFINE TABLE ev SCHEMALESS;
			 DEFINE INDEX ev_ts_tag ON ev FIELDS ts, tag UNIQUE;
			 DEFINE TABLE comp SCHEMALESS;
			 DEFINE FIELD id ON comp TYPE [part: string, seq: int];
			 DEFINE INDEX comp_idx ON comp FIELDS part, seq, opt UNIQUE;",
		)
		.await;
		let (ns, db, ev_ix) = downgrade_index_to_pre_3_3(&ds, "ev", "ev_ts_tag").await;
		let (_, _, comp_ix) = downgrade_index_to_pre_3_3(&ds, "comp", "comp_idx").await;

		run_sql(
			&ds,
			"CREATE ev:1 SET ts = d'2024-06-15T12:30:45Z';
			 CREATE ev:2 SET ts = d'2024-06-15T12:30:45Z', tag = NULL;
			 CREATE comp:['p1', 11];",
		)
		.await;

		let dt: Datetime = "2024-06-15T12:30:45Z".parse().unwrap();
		rewrite_as_legacy_3_0_0_slot(
			&ds,
			ns,
			db,
			&ev_ix,
			&RecordId::new(TableName::from("ev"), RecordIdKey::from(1)),
			&[Value::Datetime(dt), Value::None],
		)
		.await;
		drop_nullish_entry_as_3_0_x(
			&ds,
			ns,
			db,
			&ev_ix,
			&RecordId::new(TableName::from("ev"), RecordIdKey::from(2)),
			&[Value::Datetime(dt), Value::Null],
		)
		.await;
		drop_nullish_entry_as_3_0_x(
			&ds,
			ns,
			db,
			&comp_ix,
			&RecordId::new(
				TableName::from("comp"),
				RecordIdKey::Array(Array(vec![Value::from("p1"), Value::from(11i64)])),
			),
			&[Value::from("p1"), Value::from(11i64), Value::None],
		)
		.await;

		repair_nullish_entries_in_unique_indexes(&ds).await.unwrap();

		assert_eq!(
			query_one(
				&ds,
				"SELECT VALUE id FROM ev WHERE ts = d'2024-06-15T12:30:45Z' AND tag = NONE"
			)
			.await
			.to_sql(),
			"[ev:1]"
		);
		assert_eq!(
			query_one(
				&ds,
				"SELECT VALUE id FROM ev WHERE ts = d'2024-06-15T12:30:45Z' AND tag = NULL"
			)
			.await
			.to_sql(),
			"[ev:2]"
		);
		assert_eq!(
			query_one(
				&ds,
				"SELECT VALUE id FROM comp WHERE part = 'p1' AND seq = 11 AND opt = NONE"
			)
			.await
			.to_sql(),
			"[comp:['p1', 11]]"
		);

		// Subsequent UPDATE and DELETE on the format_version = 0 index cleanly
		// find and remove the RFC 3339-spelled migrated entry keys.
		run_sql(
			&ds,
			"UPDATE ev:1 SET tag = 'done';
			 DELETE ev:2;
			 UPDATE comp:['p1', 11] SET opt = 'set';",
		)
		.await;
		assert_eq!(
			query_one(
				&ds,
				"SELECT VALUE id FROM ev WHERE ts = d'2024-06-15T12:30:45Z' ORDER BY id"
			)
			.await
			.to_sql(),
			"[ev:1]"
		);
		assert_eq!(
			query_one(
				&ds,
				"SELECT VALUE id FROM comp WHERE part = 'p1' AND seq = 11 AND opt = NONE"
			)
			.await
			.to_sql(),
			"[]"
		);
	}
}
