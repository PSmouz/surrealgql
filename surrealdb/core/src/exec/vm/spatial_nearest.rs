//! The nearest search of a `SPATIAL` index: the records nearest a point, as
//! `geo::distance` measures them, once the table's permission and the
//! statement's conditions narrow the candidates.
//!
//! The planner chooses the search for `ORDER BY geo::distance(field, center)
//! LIMIT k` only over an index that holds every record of its table at one
//! leaf cell, with the record's point in the entry
//! (`IndexAnalyzer::spatial_nearest`). The search walks the index best first:
//! one queue holds the cells not yet read, each at a lower bound of the
//! distance of any point stored in it
//! ([`surrealdb_idx::spatial::nearest_distance_lower_bound`]), and the points
//! read, each at its distance. A point is taken off the queue only once no
//! cell left could hold a point that measures less or as much, so the points
//! leave the queue in order of distance, and of stored record key among
//! points that measure the same. That is the order a stable sort of a table
//! scan by the distance gives, and the search keeps the first `k` points the
//! gate admits, so the sort above it, over the rows it returns, answers what
//! the sort over every row answers.
//!
//! A cell is read a bounded number of entries at a time: a cell that holds
//! more is split into its four children, so a dense region is read no
//! further than its nearest cells.

use std::borrow::Cow;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};
use std::ops::Bound;

use surrealdb_idx::spatial::{MAX_LEVEL, SpatialCellId, nearest_distance_lower_bound};

use super::knn::admits;
use super::program::{KnnGate, Program};
use super::services::{EngineServices, Services};
use crate::exe::FlowResultExt as _;
use crate::exec::index::access_path::IndexRef;
use crate::exec::permission::validate_record_user_access;
use crate::exec::{ExecutionContext, FlowResult};
use crate::expr::{ControlFlow, ControlFlowExt};
use crate::idx::entry::IndexEntryValue;
use crate::idx::kernels::btree::{IndexKeyspace, decode_record_id};
use crate::key::KVKey;
use crate::key::schema::RecordKey;
use crate::kvs::Direction;
use crate::val::{Geometry, Number, RecordId, Value};

/// The most entries of a cell read before the cell is split into its children.
const CELL_READ: u32 = 64;

/// What the queue holds: a cell not yet read, or a point read from one.
enum Held {
	Cell(SpatialCellId),
	Point {
		/// The stored key of the record, which orders points that measure the same as a table
		/// scan meets them.
		key: Vec<u8>,
		rid: RecordId,
	},
}

/// An entry of the queue, ordered by distance, a cell before a point at the same distance, and
/// points at the same distance by stored record key.
struct Next {
	at: f64,
	held: Held,
}

impl Next {
	fn rank(&self) -> (u8, &[u8]) {
		match &self.held {
			Held::Cell(_) => (0, &[]),
			Held::Point {
				key,
				..
			} => (1, key),
		}
	}
}

impl Ord for Next {
	fn cmp(&self, other: &Self) -> Ordering {
		self.at.total_cmp(&other.at).then_with(|| self.rank().cmp(&other.rank()))
	}
}

impl PartialOrd for Next {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl PartialEq for Next {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other) == Ordering::Equal
	}
}

impl Eq for Next {}

/// The records `SPATIAL` index `index` holds nearest the point `center` (`[longitude, latitude]`),
/// at most `k`, nearest first and, among those that measure the same, in stored record key order,
/// each with its distance, among the records `gate` admits; every record the index holds is a
/// candidate without one.
///
/// The distance is `geo::distance(point, center)` of the point the entry holds. Fails when the
/// principal may not read the context's database, and when an entry holds no point, which an index
/// the planner chose this search for never stores.
pub(super) async fn search(
	program: &Program,
	ctx: &ExecutionContext,
	index: &IndexRef,
	center: &[Number],
	k: u32,
	version: Option<u64>,
	gate: Option<&KnnGate>,
) -> FlowResult<Vec<(RecordId, f64)>> {
	let [x, y] = center else {
		return Err(ControlFlow::Err(anyhow::anyhow!(
			"a spatial nearest search whose centre is not a longitude and a latitude"
		)));
	};
	let center = geo_types::Point::new(x.as_float(), y.as_float());
	// The permission is judged inside the search only for a caller whose reads are checked; a
	// condition is judged after it, by the pipeline that holds both.
	let judged = gate.and_then(|gate| {
		let judges_permission = gate.permission.is_some() && !ctx.root().skip_fetch_perms;
		gate.matches_condition
			.or(gate.residual)
			.or(judges_permission.then_some(gate.permission).flatten())
	});
	let services = EngineServices::new(ctx);
	let db = ctx.database().context("a spatial nearest search requires a database context")?;
	// The principal is confined to its namespace and database before any entry is read, as it is
	// for an ANN search.
	validate_record_user_access(db)?;
	let ns_id = db.ns_ctx.ns.namespace_id;
	let db_id = db.db.database_id;
	let definition = index.definition();
	let keyspace = IndexKeyspace::of(ns_id, db_id, definition);

	let mut queue = BinaryHeap::new();
	queue.push(Reverse(Next {
		at: 0.0,
		held: Held::Cell(SpatialCellId::root()),
	}));
	let mut seen: HashSet<RecordId> = HashSet::new();
	let mut found = Vec::new();
	while found.len() < k as usize {
		let Some(Reverse(next)) = queue.pop() else {
			break;
		};
		match next.held {
			Held::Cell(cell) => {
				super::fuel::tick(ctx, 1).await?;
				let min = Value::Number(Number::Int(cell.range_min().0));
				let max = Value::Number(Number::Int(cell.range_max().0));
				let mut range = keyspace
					.range(Bound::Included(&min), Bound::Included(&max))
					.map_err(ControlFlow::Err)?
					.into();
				let leaf = cell.level() >= MAX_LEVEL;
				let mut entries = Vec::new();
				loop {
					let most = super::fuel::batch(CELL_READ);
					let read = services.read_range(&mut range, Direction::Forward, most).await?;
					super::fuel::tick(ctx, super::fuel::units(read.len())).await?;
					let full = read.len() >= most as usize;
					entries.extend(read);
					if !full || (!leaf && entries.len() >= CELL_READ as usize) {
						break;
					}
				}
				// A cell that may hold more than one read is split, and its children read in
				// its place; a leaf cell is read whole.
				if !leaf && entries.len() >= CELL_READ as usize {
					for child in cell.children() {
						queue.push(Reverse(Next {
							at: nearest_distance_lower_bound(center, child),
							held: Held::Cell(child),
						}));
					}
					continue;
				}
				for (_, value) in entries {
					let (_, point) = IndexEntryValue::decode_spatial_trailer(&value)
						.map_err(ControlFlow::Err)?;
					let Some((px, py)) = point else {
						return Err(ControlFlow::Err(anyhow::anyhow!(
							"a spatial nearest search met an index entry with no point"
						)));
					};
					let rid = decode_record_id(&value).map_err(ControlFlow::Err)?;
					let key = RecordKey::new(
						ns_id,
						db_id,
						Cow::Borrowed(&rid.table),
						Cow::Borrowed(&rid.key),
					)
					.encode_key()
					.map_err(ControlFlow::Err)?
					.to_vec();
					queue.push(Reverse(Next {
						at: distance((px, py), center)?,
						held: Held::Point {
							key,
							rid,
						},
					}));
				}
			}
			Held::Point {
				rid,
				..
			} => {
				if !seen.insert(rid.clone()) {
					continue;
				}
				if let Some(pipeline) = judged {
					let Some(row) = services.read_record(&rid, version).await? else {
						continue;
					};
					if !admits(program, pipeline, ctx, &row).await.catch_return()?.is_truthy() {
						continue;
					}
				}
				found.push((rid, next.at));
			}
		}
	}
	Ok(found)
}

/// `geo::distance(point, center)`, with a negative zero read as zero.
fn distance((x, y): (f64, f64), center: geo_types::Point<f64>) -> FlowResult<f64> {
	let measured =
		crate::fnc::geo::distance((Geometry::Point((x, y).into()), Geometry::Point(center)))
			.map_err(ControlFlow::Err)?;
	if let Value::Number(n) = measured {
		Ok(n.as_float() + 0.0)
	} else {
		Err(ControlFlow::Err(anyhow::anyhow!("geo::distance of two points measured {measured:?}")))
	}
}
