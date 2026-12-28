//! The read of a B-tree or `UNIQUE` index's entries, as a program runs it.
//!
//! A program's index source names the index, the access its predicate
//! admits and the direction to read in. Opening it applies the bounds kernel
//! (`btree.bounds`) to the access: a pure computation of the half-open key
//! range the access covers. Each step then reads the next batch of that
//! range through [`Services::read_range`], a read of the keyspace that knows
//! nothing of what the keys hold, and applies the entry kernel
//! (`btree.decode_entry`) to each stored value to find the record it names.
//!
//! No index-specific cursor is involved: the range is the program's, the read
//! is the storage seam's, and the computations are the kernels the index
//! write path shares (`idx::kernels::btree`), so a scan reads exactly the
//! entries a write stores for the values it admits.

use std::sync::Arc;

use crate::exec::index::access_path::{BTreeAccess, IndexRef, KeyAccess, SpatialPointFilter};
use crate::exec::index::iterator::btree::INDEX_BATCH_SIZE;
use crate::exec::vm::services::Services;
use crate::exec::{ExecutionContext, FlowResult};
use crate::expr::{ControlFlow, ControlFlowExt};
use crate::idx::entry::IndexEntryValue;
use crate::idx::kernels::btree::{IndexKeyspace, decode_record_id};
use crate::key::RawRange;
use crate::kvs::Direction;
use crate::val::RecordId;

/// Result of opening a B-tree entry scan for a [`BTreeAccess`] that may hold runtime parameter
/// bounds.
pub(super) enum OpenEntryScan {
	/// Concrete B-tree entry scan ready to stream record IDs.
	Scan(EntryScan),
	/// Provably empty range at runtime (for example `lo > up`); emits zero records immediately.
	Empty,
	/// A runtime parameter value could not be safely keyed by the index; fall back to scanning the
	/// table and letting the residual filter decide.
	FallbackToTableScan,
}

/// The key range B-tree index `index` holds the entries of `access` in,
/// from the bounds kernel. Fails when `access` is not one a B-tree index
/// answers.
///
/// A bound that reads the statement clock resolves here, as the scan opens, to
/// the instant of the statement `ctx` runs in (the wall clock where none is
/// installed), so a program that outlives its statement reads the clock of the
/// statement that runs it.
pub(in crate::exec::vm) fn entry_range(
	ctx: &ExecutionContext,
	index: &IndexRef,
	access: &BTreeAccess,
) -> FlowResult<RawRange> {
	let db = ctx.database().context("the VM requires a database context")?;
	let ks = IndexKeyspace::of(db.ns_ctx.ns.namespace_id, db.db.database_id, index.definition());
	let unique = index.is_unique();
	let resolved = access.resolve(ctx.ctx().statement_clock()).map_err(ControlFlow::Err)?;
	let range = match &resolved {
		Some(KeyAccess::Equality(value)) => ks.equality(unique, value),
		Some(KeyAccess::Range(range)) => ks.range(range.start.as_ref(), range.end.as_ref()),
		Some(KeyAccess::Compound {
			prefix,
			range,
			upper,
		}) => ks.compound_between(
			prefix,
			range.as_ref().map(|(op, value)| (op, value)),
			upper.as_ref().map(|(op, value)| (op, value)),
		),
		None => {
			return Err(ControlFlow::Err(anyhow::anyhow!("an index source with no B-tree access")));
		}
	};
	Ok(range.map_err(ControlFlow::Err)?.into())
}

/// Like [`entry_range`], resolving runtime parameter bounds against `ctx` with empty-range
/// short-circuiting and safe table-scan fallback.
fn entry_range_checked(
	ctx: &ExecutionContext,
	index: &IndexRef,
	access: &BTreeAccess,
) -> FlowResult<Option<Option<RawRange>>> {
	use crate::exec::index::access_path::ScanResolution;
	let db = ctx.database().context("the VM requires a database context")?;
	let ks = IndexKeyspace::of(db.ns_ctx.ns.namespace_id, db.db.database_id, index.definition());
	let unique = index.is_unique();
	let resolved = access
		.resolve_safe_for_scan(index.definition(), ctx.ctx().statement_clock(), ctx.ctx())
		.map_err(ControlFlow::Err)?;
	match resolved {
		ScanResolution::Access(key_access) => {
			let range = match key_access.as_ref() {
				KeyAccess::Equality(value) => ks.equality(unique, value),
				KeyAccess::Range(range) => ks.range(range.start.as_ref(), range.end.as_ref()),
				KeyAccess::Compound {
					prefix,
					range,
					upper,
				} => ks.compound_between(
					prefix,
					range.as_ref().map(|(op, value)| (op, value)),
					upper.as_ref().map(|(op, value)| (op, value)),
				),
			};
			Ok(Some(Some(range.map_err(ControlFlow::Err)?.into())))
		}
		ScanResolution::Empty => Ok(Some(None)),
		ScanResolution::FallbackToTableScan => Ok(None),
		ScanResolution::NonBTree => {
			Err(ControlFlow::Err(anyhow::anyhow!("an index source with no B-tree access")))
		}
	}
}

/// The fewest entries a batch asks for, so that a range whose entries name
/// few distinct records — repeats of a record that holds an array — is not
/// read a handful of entries at a time.
pub(super) const MIN_ENTRY_READ: u32 = 32;

/// The entries of one index range not yet read, in key order along a
/// direction.
pub(super) struct EntryScan {
	range: RawRange,
	direction: Direction,
	point_filter: Option<Arc<SpatialPointFilter>>,
}

impl EntryScan {
	/// The entries of B-tree index `index` under `access`, read along
	/// `direction`.
	pub(super) fn open(
		ctx: &ExecutionContext,
		index: &IndexRef,
		access: &BTreeAccess,
		direction: Direction,
	) -> FlowResult<Self> {
		Ok(Self {
			range: entry_range(ctx, index, access)?,
			direction,
			point_filter: access.point_filter().cloned(),
		})
	}

	/// Open an entry scan for an access that may hold runtime parameter bounds, reporting empty
	/// ranges and unkeyable parameter fallbacks explicitly.
	pub(super) fn open_checked(
		ctx: &ExecutionContext,
		index: &IndexRef,
		access: &BTreeAccess,
		direction: Direction,
	) -> FlowResult<OpenEntryScan> {
		match entry_range_checked(ctx, index, access)? {
			Some(Some(range)) => Ok(OpenEntryScan::Scan(Self {
				range,
				direction,
				point_filter: access.point_filter().cloned(),
			})),
			Some(None) => Ok(OpenEntryScan::Empty),
			None => Ok(OpenEntryScan::FallbackToTableScan),
		}
	}

	/// The record ids the next batch of entries names; empty once the range
	/// is read.
	///
	/// A batch asks for about `wanted` entries, the records the reader takes
	/// next, so the scan never reads further ahead than those records need.
	/// The size is at least [`MIN_ENTRY_READ`], at most [`INDEX_BATCH_SIZE`]
	/// and at most the fuel left ([`super::fuel::batch`]). The initial probe is
	/// also capped by `paged`, the rows the reading pipeline's paging still
	/// takes, but never falls below [`MIN_ENTRY_READ`]: when `point_filter`
	/// rejects every entry in a probe, subsequent probes double up to
	/// [`INDEX_BATCH_SIZE`] so sparse boundary cells do not crawl at `paged`.
	/// Each entry read spends one unit,
	/// including entries that name no kept record (repeats of one record, or a
	/// record that is gone).
	pub(super) async fn next_batch(
		&mut self,
		ctx: &ExecutionContext,
		services: &impl Services,
		wanted: usize,
		paged: usize,
	) -> FlowResult<Vec<RecordId>> {
		let wanted = u32::try_from(wanted).unwrap_or(u32::MAX);
		let paged = u32::try_from(paged).unwrap_or(u32::MAX).max(MIN_ENTRY_READ);
		let mut most =
			super::fuel::batch(wanted.clamp(MIN_ENTRY_READ, INDEX_BATCH_SIZE).min(paged));
		loop {
			let mut out = Vec::with_capacity(most as usize);
			let pf = self.point_filter.as_deref();
			let read = services
				.read_range_with(&mut self.range, self.direction, most, &mut |_, value| {
					if let Some(pf) = pf {
						let (_, point) = IndexEntryValue::decode_spatial_trailer(value)?;
						let Some((x, y)) = point else {
							anyhow::bail!(
								"Spatial point filter applied to index entry without embedded point coordinates"
							);
						};
						if !pf.matches(x, y) {
							return Ok(());
						}
					}
					out.push(decode_record_id(value)?);
					Ok(())
				})
				.await?;
			super::fuel::tick(ctx, super::fuel::units(read)).await?;
			if read == 0 {
				return Ok(Vec::new());
			}
			if !out.is_empty() || pf.is_none() {
				return Ok(out);
			}
			most = super::fuel::batch(most.saturating_mul(2).min(INDEX_BATCH_SIZE));
		}
	}
}

/// Result of counting B-tree entries for a [`BTreeAccess`] that may hold runtime parameter bounds.
pub(super) enum EntryCount {
	/// Exact entry count read from B-tree keys without fetching records.
	Count(usize),
	/// A runtime parameter resolved to `NULL`/`NONE` or an unkeyable value; fall back to the
	/// ordinary statement plan so exact SQL/SurrealQL predicate semantics apply.
	Fallback,
}

fn key_access_has_nullish(access: &KeyAccess) -> bool {
	use std::ops::Bound;

	use crate::val::Value;
	match access {
		KeyAccess::Equality(v) => v.is_nullish(),
		KeyAccess::Range(r) => {
			matches!(&r.start, Bound::Included(v) | Bound::Excluded(v) if v.is_nullish())
				|| matches!(&r.end, Bound::Included(v) | Bound::Excluded(v) if v.is_nullish())
		}
		KeyAccess::Compound {
			prefix,
			range,
			upper,
		} => {
			prefix.iter().any(Value::is_nullish)
				|| range.as_ref().is_some_and(|(_, v)| v.is_nullish())
				|| upper.as_ref().is_some_and(|(_, v)| v.is_nullish())
		}
	}
}

async fn count_raw_range(
	ctx: &ExecutionContext,
	services: &impl Services,
	mut range: RawRange,
	at_most: Option<usize>,
) -> FlowResult<usize> {
	let Some(at_most) = at_most else {
		let most = super::fuel::batch(INDEX_BATCH_SIZE);
		let first = services.read_range_keys(&mut range, Direction::Forward, most).await?.len();
		super::fuel::tick(ctx, super::fuel::units(first)).await?;
		if first < most as usize {
			return Ok(first);
		}
		return Ok(first + services.count_keys(range, None).await?);
	};
	let mut counted = 0;
	while counted < at_most {
		let left = u32::try_from(at_most - counted).unwrap_or(u32::MAX);
		let most = super::fuel::batch(INDEX_BATCH_SIZE).min(left);
		let read = services.read_range_keys(&mut range, Direction::Forward, most).await?.len();
		super::fuel::tick(ctx, super::fuel::units(read)).await?;
		counted += read;
		if read < most as usize {
			break;
		}
	}
	Ok(counted)
}

/// The number of entries B-tree index `index` holds under `access`, over the
/// range the bounds kernel encodes, with no entry value read.
///
/// The first batch of keys is read, asking for no more than the fuel left
/// allows: a range that answers fewer keys than were asked for is counted by
/// it, at the cost of one keyspace read. A range that fills the batch has what
/// remains of it counted by the store in place (`count_keys`), in parts the
/// fuel bounds, so a large count copies no key out of storage.
///
/// With `at_most`, the count stops once it reaches that many entries, reading
/// keys batch by batch and no further than it counts.
pub(super) async fn count(
	ctx: &ExecutionContext,
	services: &impl Services,
	index: &IndexRef,
	access: &BTreeAccess,
	at_most: Option<usize>,
) -> FlowResult<usize> {
	let range = entry_range(ctx, index, access)?;
	count_raw_range(ctx, services, range, at_most).await
}

/// Like [`count`], handling runtime query-parameter bounds with empty-range short-circuiting and
/// fallback to the ordinary plan whenever any parameter resolves to nullish or an unkeyable value.
pub(super) async fn count_checked(
	ctx: &ExecutionContext,
	services: &impl Services,
	index: &IndexRef,
	access: &BTreeAccess,
	at_most: Option<usize>,
) -> FlowResult<EntryCount> {
	use crate::exec::index::access_path::ScanResolution;
	if !access.has_param() {
		return Ok(EntryCount::Count(count(ctx, services, index, access, at_most).await?));
	}
	let db = ctx.database().context("the VM requires a database context")?;
	let ks = IndexKeyspace::of(db.ns_ctx.ns.namespace_id, db.db.database_id, index.definition());
	let unique = index.is_unique();
	let resolved = access
		.resolve_safe_for_scan(index.definition(), ctx.ctx().statement_clock(), ctx.ctx())
		.map_err(ControlFlow::Err)?;
	match resolved {
		ScanResolution::Access(key_access) => {
			if key_access_has_nullish(&key_access) {
				return Ok(EntryCount::Fallback);
			}
			let range = match key_access.as_ref() {
				KeyAccess::Equality(value) => ks.equality(unique, value),
				KeyAccess::Range(range) => ks.range(range.start.as_ref(), range.end.as_ref()),
				KeyAccess::Compound {
					prefix,
					range,
					upper,
				} => ks.compound_between(
					prefix,
					range.as_ref().map(|(op, value)| (op, value)),
					upper.as_ref().map(|(op, value)| (op, value)),
				),
			};
			let raw: RawRange = range.map_err(ControlFlow::Err)?.into();
			Ok(EntryCount::Count(count_raw_range(ctx, services, raw, at_most).await?))
		}
		ScanResolution::Empty => Ok(EntryCount::Count(0)),
		ScanResolution::FallbackToTableScan => Ok(EntryCount::Fallback),
		ScanResolution::NonBTree => {
			Err(ControlFlow::Err(anyhow::anyhow!("an index source with no B-tree access")))
		}
	}
}
