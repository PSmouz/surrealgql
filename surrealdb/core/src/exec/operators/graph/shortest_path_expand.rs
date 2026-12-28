//! Shortest-path search for GQL v2 `MATCH` (the `ALL SHORTEST` / `ANY SHORTEST`
//! / `SHORTEST k` / `SHORTEST k GROUP(S)` path-search prefixes).
//!
//! Like [`expand_paths`](super::path_expand::expand_paths) it expands a single
//! quantified segment from a bound *source* node, per input binding row, and
//! emits one row per selected path with the terminal node, the edge group
//! and the alternating path array. It differs in *which* paths it keeps:
//! a pattern carrying a `SHORTEST` (or `ANY`) selector is routed here.
//! Grouping is per-source-row by terminal node id, which equals the GQL endpoint
//! partition `(start, end)`. A pattern bound on its far node expands backwards
//! (`source` is the pattern's end); grouping and path length are symmetric so
//! selection is unaffected, and `reversed` flips the emitted path/group back to
//! the pattern's written order.
//!
//! ## Algorithm: BFS over partial paths
//!
//! Per source row the search runs a breadth-first traversal (the shared
//! traversal loop with a [`Fifo`] frontier, see [`super::walk`]) whose frontier is
//! a FIFO queue of partial paths `{ tip, edges, nodes }` (the same struct
//! path expansion uses). Because successors are enqueued at the back, paths are
//! processed in non-decreasing depth (hop count), so a terminal is *reached* in
//! non-decreasing length order — the property every selector relies on.
//! Edge-uniqueness within a path (DIFFERENT EDGES) is enforced by the
//! adjacency scan exactly as in path expansion, which also bounds the queue on
//! cyclic graphs; the optional path mode adds node-uniqueness
//! ([`step_kind`]). Shortest is by **hop count** (unweighted).
//!
//! Per distinct terminal node id (the GQL endpoint), a [`TerminalSelector`]
//! decides emission:
//! - **ANY SHORTEST** — the first in-window arrival; the rest suppressed.
//! - **ALL SHORTEST** — every arrival at the minimum in-window depth.
//! - **SHORTEST k** — the first `k` arrivals (i.e. the `k` shortest, ties in KV order).
//! - **SHORTEST k GROUP(S)** — every arrival whose length is among the `k` smallest distinct
//!   lengths.
//!
//! ## Extension pruning & termination
//!
//! With `min <= 1` (the common case, where the in-window shortest equals the
//! global shortest) a selector that keeps one path or one length per terminal
//! caps how many times each node is extended, so the frontier is O(E) instead
//! of every path: `ANY SHORTEST` and `ANY` visit each node once (count cap 1),
//! and `ALL SHORTEST`, `SHORTEST 1 GROUP` extend every arrival at a node's
//! minimum depth (depth cap 1, the shortest-path DAG). These caps are exact:
//! a shortest path is simple and every prefix of one is a shortest path to its
//! tip. Cheap even on unbounded `*`.
//!
//! A selector that keeps `k > 1` paths or lengths caps nothing. A path never
//! repeats an edge, and under `ACYCLIC` or `SIMPLE` never a node, so the first
//! `k` paths to reach a node may each hold an edge or node every continuation
//! from it needs; a per-node cap of `k` could fill with paths that cannot go on
//! and drop the one that can.
//!
//! With `min > 1` the in-window shortest can sit above a node's globally
//! smallest depths, so the caps are disabled too (full enumeration). Without a
//! cap, termination
//! then rests on edge-uniqueness (each path has at most `|E|` edges) and the
//! per-source `SURREAL_GQL_MAX_PATH_ROWS` budget, which counts every frontier
//! push and every emit.
//!
//! ## Weighted: the `CHEAPEST` family
//!
//! [`expand_cheapest`] is the same search ranked by total cost instead of hop
//! count (a vendor extension: `CHEAPEST … COST <expr>`). The cost of a hop is
//! the pattern's cost expression evaluated over that hop's edge, and a path's
//! cost is the sum over its hops. The frontier is a [`BestFirst`] heap ordered
//! by accumulated cost (Dijkstra's order; ties in push order), and a path is
//! judged when it is *taken* from the heap rather than when it is reached, so a
//! terminal is settled in non-decreasing cost order — the same property the
//! breadth-first search gives the hop count. The selectors and the per-node
//! caps are those above with the cost as the length, applied at that moment.
//! A cap is sound only when every path may extend as far as the cheapest one,
//! so it is applied only when `min <= 1` and `max` is unbounded; otherwise
//! every path is kept and edge-uniqueness plus the per-source budget bound the
//! search. Costs tie when they are equal as `f64`.

#![cfg_attr(not(feature = "gql"), allow(dead_code))]

use std::collections::{HashMap, HashSet};

use super::path_expand::{PathCaches, PathFlush, PathParams, walk};
use super::walk::{BatchSink, CostedPath, HopCost, WeightedExpander, WeightedWalk};
use crate::exec::operators::traverse::{BestFirst, Fifo, Outcome, traverse};
use crate::exec::{ExecutionContext, FlowResult};
use crate::val::{RecordId, Value};

/// Which of the paths to each endpoint a path search keeps. Named for the
/// shortest family (its main job), it also serves the non-shortest `ANY [k]`
/// selector ([`ShortestSelector::Any`]) — a shortest representative is a valid
/// arbitrary path, so `ANY` reuses the same cheap visit-once / `k`-bounded
/// traversal rather than the full path-expansion DFS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShortestSelector {
	/// `k` arbitrary paths per endpoint (`ANY [k]`); implemented as the `k`
	/// shortest (a valid arbitrary choice).
	Any {
		count: u32,
	},
	/// One minimum-length path per endpoint (`ANY SHORTEST`).
	AnyShortest,
	/// Every minimum-length path per endpoint (`ALL SHORTEST`).
	AllShortest,
	/// The `k` shortest paths per endpoint (`SHORTEST k`).
	Counted(u32),
	/// Every path in the `k` smallest distinct lengths per endpoint
	/// (`SHORTEST [k] GROUP(S)`).
	CountedGroups(u32),
}

impl ShortestSelector {
	/// The EXPLAIN label for this selector.
	pub(crate) fn attr(self) -> String {
		match self {
			ShortestSelector::Any {
				count: 1,
			} => "any".to_string(),
			ShortestSelector::Any {
				count,
			} => format!("any {count}"),
			ShortestSelector::AnyShortest => "any shortest".to_string(),
			ShortestSelector::AllShortest => "all shortest".to_string(),
			ShortestSelector::Counted(k) => format!("shortest {k}"),
			ShortestSelector::CountedGroups(k) => format!("shortest {k} groups"),
		}
	}

	/// The EXPLAIN label for this selector ranking paths by cost (`CHEAPEST`).
	pub(crate) fn cheapest_attr(self) -> String {
		match self {
			ShortestSelector::Any {
				count: 1,
			} => "any".to_string(),
			ShortestSelector::Any {
				count,
			} => format!("any {count}"),
			ShortestSelector::AnyShortest => "any cheapest".to_string(),
			ShortestSelector::AllShortest => "all cheapest".to_string(),
			ShortestSelector::Counted(k) => format!("cheapest {k}"),
			ShortestSelector::CountedGroups(k) => format!("cheapest {k} groups"),
		}
	}
}

/// Per-source-row emission/extension bookkeeping for a [`ShortestSelector`],
/// over path lengths `L`: the hop count (`u32`) of the shortest family, or the
/// total cost (`f64`) of the cheapest family. Arrivals must be judged in
/// non-decreasing length order.
///
/// All state is keyed by record id. The emission maps decide which arrivals at a
/// terminal are surfaced; the extension maps prune the frontier for the
/// shortest selectors (see the module docs).
pub(crate) struct TerminalSelector<L = u32> {
	selector: ShortestSelector,
	/// Whether to prune the frontier with per-node extension caps. Sound only
	/// when the window starts at the natural shortest (`min <= 1`) and the cap is
	/// one path or one length; for `min > 1` the in-window shortest may sit above
	/// a node's globally-smallest depths, and a cap of `k > 1` may fill with paths
	/// that a repeated edge or node keeps from going on, so the search falls back
	/// to full enumeration.
	prune: bool,
	/// `ANY SHORTEST`: terminals already emitted.
	any_emitted: HashSet<RecordId>,
	/// `ALL SHORTEST`: the minimum in-window length emitted per terminal.
	best_emit_depth: HashMap<RecordId, L>,
	/// `ANY [k]` / `SHORTEST k`: paths emitted per terminal.
	counts: HashMap<RecordId, u32>,
	/// `SHORTEST k GROUP(S)`: `(distinct lengths emitted, last length)` per
	/// terminal. `None` marks "no length yet".
	groups: HashMap<RecordId, (u32, Option<L>)>,
	/// Count-based extension cap: paths already extended from each node (drives
	/// the visit-once `ANY SHORTEST` and the `≤ k` `ANY [k]` / `SHORTEST k` bound).
	extend_count: HashMap<RecordId, u32>,
	/// Depth-based extension cap: `(distinct lengths extended, last length)` per
	/// node (drives the min-depth-DAG `ALL SHORTEST` and the `≤ k` smallest
	/// distinct depths `SHORTEST k GROUP(S)` bound).
	extend_groups: HashMap<RecordId, (u32, Option<L>)>,
}

impl TerminalSelector<u32> {
	/// The selector of a search by hop count, whose caps prune when `min <= 1`.
	pub(crate) fn new(selector: ShortestSelector, min: u32) -> Self {
		Self::with_pruning(selector, min <= 1)
	}
}

impl TerminalSelector<f64> {
	/// The selector of a search by total cost, whose caps prune when `min <= 1`
	/// and `max` is unbounded: under a bounded `max` a costlier path with fewer
	/// hops may reach further than the cheapest one, so no path may be capped.
	pub(crate) fn weighted(selector: ShortestSelector, min: u32, max: Option<u32>) -> Self {
		Self::with_pruning(selector, min <= 1 && max.is_none())
	}
}

impl<L: Copy + PartialEq> TerminalSelector<L> {
	fn with_pruning(selector: ShortestSelector, prune: bool) -> Self {
		let one = matches!(
			selector,
			ShortestSelector::AnyShortest
				| ShortestSelector::AllShortest
				| ShortestSelector::Any {
					count: 1
				} | ShortestSelector::Counted(1)
				| ShortestSelector::CountedGroups(1)
		);
		Self {
			selector,
			prune: prune && one,
			any_emitted: HashSet::new(),
			best_emit_depth: HashMap::new(),
			counts: HashMap::new(),
			groups: HashMap::new(),
			extend_count: HashMap::new(),
			extend_groups: HashMap::new(),
		}
	}

	/// The per-node extension cap for this selector: how many paths (count-based)
	/// or how many distinct depths (depth-based) each node may be extended from.
	/// `ANY SHORTEST`/`ALL SHORTEST` are the `k == 1` cases.
	fn extend_cap(&self) -> u32 {
		match self.selector {
			ShortestSelector::AnyShortest | ShortestSelector::AllShortest => 1,
			ShortestSelector::Any {
				count: k,
			}
			| ShortestSelector::Counted(k)
			| ShortestSelector::CountedGroups(k) => k,
		}
	}

	/// Whether this selector caps extension by distinct *depth* (the all-shortest
	/// / group family) rather than by path *count* (the any / counted family).
	fn depth_based(&self) -> bool {
		matches!(self.selector, ShortestSelector::AllShortest | ShortestSelector::CountedGroups(_))
	}

	/// Record the source as already extended at length `zero` so a later cycle
	/// back onto it is bounded by the cap (only when pruning is active).
	pub(crate) fn mark_source(&mut self, source: &RecordId, zero: L) {
		if !self.prune {
			return;
		}
		if self.depth_based() {
			self.extend_groups.insert(source.clone(), (1, Some(zero)));
		} else {
			self.extend_count.insert(source.clone(), 1);
		}
	}

	/// Whether an in-window arrival at `terminal` at `depth` should be emitted,
	/// recording it.
	pub(crate) fn should_emit(&mut self, terminal: &RecordId, depth: L) -> bool {
		match self.selector {
			ShortestSelector::AnyShortest => self.any_emitted.insert(terminal.clone()),
			ShortestSelector::AllShortest => match self.best_emit_depth.get(terminal).copied() {
				None => {
					self.best_emit_depth.insert(terminal.clone(), depth);
					true
				}
				Some(best) => best == depth,
			},
			ShortestSelector::Counted(k)
			| ShortestSelector::Any {
				count: k,
			} => {
				let count = self.counts.entry(terminal.clone()).or_insert(0);
				if *count < k {
					*count += 1;
					true
				} else {
					false
				}
			}
			ShortestSelector::CountedGroups(k) => {
				let entry = self.groups.entry(terminal.clone()).or_insert((0, None));
				let (groups_seen, last_len) = *entry;
				if last_len == Some(depth) {
					// Another path of a length already counted for this terminal.
					true
				} else if groups_seen < k {
					*entry = (groups_seen + 1, Some(depth));
					true
				} else {
					false
				}
			}
		}
	}

	/// Whether a path reaching `tip` at `depth` should be extended (enqueued).
	///
	/// With pruning active (`min <= 1` and a cap of one), each node is extended
	/// from one path (count-based selectors) or across its smallest depth
	/// (depth-based selectors): the exact visit-once / shortest-path-DAG
	/// traversal, since shortest paths are simple. Without pruning every path is
	/// kept; edge-uniqueness + the per-source row budget terminate the search.
	pub(crate) fn should_extend(&mut self, tip: &RecordId, depth: L) -> bool {
		if !self.prune {
			return true;
		}
		let cap = self.extend_cap();
		if self.depth_based() {
			let entry = self.extend_groups.entry(tip.clone()).or_insert((0, None));
			let (seen, last) = *entry;
			if last == Some(depth) {
				// Another sub-path at a depth already opened — needed for the ties.
				true
			} else if seen < cap {
				*entry = (seen + 1, Some(depth));
				true
			} else {
				false
			}
		} else {
			let count = self.extend_count.entry(tip.clone()).or_insert(0);
			if *count < cap {
				*count += 1;
				true
			} else {
				false
			}
		}
	}
}

/// The paths from the node bound at `params.source` in `row` that `selector`
/// keeps, as the rows of `out`: breadth-first, so a terminal is reached in
/// non-decreasing length, with a full batch handed to `flush` as it forms.
/// Selection and the per-source budget (frontier pushes and emits) are per
/// source row.
///
/// `false` once `flush` refused a batch, which ends the search.
pub(crate) async fn expand_shortest(
	ctx: &ExecutionContext,
	params: &PathParams,
	selector: ShortestSelector,
	caches: &mut PathCaches,
	row: &Value,
	out: &mut Vec<Value>,
	flush: &mut dyn PathFlush,
) -> FlowResult<bool> {
	let selector = TerminalSelector::new(selector, params.min);
	walk::<Fifo<_>>(ctx, params, Some(selector), caches, row, out, flush).await
}

/// The paths from the node bound at `params.source` in `row` that `selector`
/// keeps when paths are ranked by total cost, `cost` answering the cost of
/// each hop, as the rows of `out`: cheapest first, so a terminal is settled in
/// non-decreasing cost, with a full batch handed to `flush` as it forms.
/// Selection and the per-source budget (frontier pushes and emits) are per
/// source row.
///
/// Fails when a hop's cost is not a finite number of at least 0. `false` once
/// `flush` refused a batch, which ends the search.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn expand_cheapest(
	ctx: &ExecutionContext,
	params: &PathParams,
	selector: ShortestSelector,
	cost: &mut dyn HopCost,
	caches: &mut PathCaches,
	row: &Value,
	out: &mut Vec<Value>,
	flush: &mut dyn PathFlush,
) -> FlowResult<bool> {
	// Fail on a context without a database before reading the row.
	ctx.database()?;
	let Some(source) = super::path_expand::source_record_id(row, &params.source) else {
		return Ok(true);
	};
	let source_obj = if let Value::Object(obj) = row {
		obj.get(&params.source).cloned().unwrap_or(Value::Null)
	} else {
		Value::Null
	};
	let policy = WeightedWalk {
		params,
		row,
		source,
		selector: TerminalSelector::weighted(selector, params.min, params.max),
		path_count: 0,
	};
	let mut expander = WeightedExpander::new(ctx, params, caches, cost);
	let mut sink = BatchSink {
		params,
		out,
		flush,
	};
	// The pattern's own bounds stop each branch, so the search has no depth cap of its own.
	let outcome = traverse::<_, BestFirst<CostedPath>>(
		&source_obj,
		&mut expander,
		policy,
		u32::MAX,
		&mut sink,
	)
	.await?;
	Ok(!matches!(outcome, Outcome::Stopped))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::val::TableName;

	fn rid(key: &str) -> RecordId {
		RecordId {
			table: TableName::new("hub".to_string()),
			key: crate::val::RecordIdKey::from(key.to_string()),
		}
	}

	#[test]
	fn any_shortest_emits_first_and_visits_once() {
		let mut s = TerminalSelector::new(ShortestSelector::AnyShortest, 1);
		let t = rid("t");
		assert!(s.should_emit(&t, 2)); // first arrival emits
		assert!(!s.should_emit(&t, 2)); // second suppressed
		assert!(!s.should_emit(&t, 3));
		// Extension: each node visited once.
		let x = rid("x");
		assert!(s.should_extend(&x, 1));
		assert!(!s.should_extend(&x, 1));
		assert!(!s.should_extend(&x, 2));
	}

	#[test]
	fn all_shortest_emits_min_depth_ties_only() {
		let mut s = TerminalSelector::new(ShortestSelector::AllShortest, 1);
		let t = rid("t");
		assert!(s.should_emit(&t, 2)); // sets best = 2
		assert!(s.should_emit(&t, 2)); // tie at 2 emits
		assert!(!s.should_emit(&t, 3)); // deeper suppressed
		// Extension allows ties at min depth, prunes deeper.
		let x = rid("x");
		assert!(s.should_extend(&x, 1));
		assert!(s.should_extend(&x, 1));
		assert!(!s.should_extend(&x, 2));
	}

	#[test]
	fn counted_emits_k_and_caps_no_extension() {
		let mut s = TerminalSelector::new(ShortestSelector::Counted(2), 1);
		let t = rid("t");
		assert!(s.should_emit(&t, 2));
		assert!(s.should_emit(&t, 3));
		assert!(!s.should_emit(&t, 4)); // k == 2 reached
		// A cap of two could fill with paths a repeated edge keeps from going on.
		let x = rid("x");
		assert!(s.should_extend(&x, 1));
		assert!(s.should_extend(&x, 1));
		assert!(s.should_extend(&x, 5));
	}

	#[test]
	fn one_group_extends_the_least_depth_only() {
		let mut s = TerminalSelector::new(ShortestSelector::CountedGroups(1), 1);
		let x = rid("x");
		assert!(s.should_extend(&x, 1)); // depth 1
		assert!(s.should_extend(&x, 1)); // tie at depth 1
		assert!(!s.should_extend(&x, 2)); // a deeper arrival is pruned
		// Two groups cap nothing.
		let mut s = TerminalSelector::new(ShortestSelector::CountedGroups(2), 1);
		assert!(s.should_extend(&x, 1));
		assert!(s.should_extend(&x, 2));
		assert!(s.should_extend(&x, 3));
	}

	#[test]
	fn counted_groups_emits_k_distinct_lengths() {
		let mut s = TerminalSelector::new(ShortestSelector::CountedGroups(2), 1);
		let t = rid("t");
		assert!(s.should_emit(&t, 2)); // group 1 (len 2)
		assert!(s.should_emit(&t, 2)); // same group
		assert!(s.should_emit(&t, 3)); // group 2 (len 3)
		assert!(s.should_emit(&t, 3)); // same group
		assert!(!s.should_emit(&t, 4)); // would be a 3rd group
	}

	#[test]
	fn weighted_selectors_compare_costs() {
		let t = rid("t");
		// ALL CHEAPEST: every arrival tied at the first (minimum) cost.
		let mut s = TerminalSelector::weighted(ShortestSelector::AllShortest, 1, None);
		assert!(s.should_emit(&t, 2.5));
		assert!(s.should_emit(&t, 2.5));
		assert!(!s.should_emit(&t, 3.0));
		// CHEAPEST 2 GROUPS: the two smallest distinct costs, every tie in each.
		let mut s = TerminalSelector::weighted(ShortestSelector::CountedGroups(2), 1, None);
		assert!(s.should_emit(&t, 1.0));
		assert!(s.should_emit(&t, 1.5));
		assert!(s.should_emit(&t, 1.5));
		assert!(!s.should_emit(&t, 4.0));
		// CHEAPEST 1 GROUP: every arrival at a node's least cost extends, no costlier one.
		let mut s = TerminalSelector::weighted(ShortestSelector::CountedGroups(1), 1, None);
		let x = rid("x");
		assert!(s.should_extend(&x, 0.75));
		assert!(s.should_extend(&x, 0.75));
		assert!(!s.should_extend(&x, 1.0));
	}

	#[test]
	fn weighted_pruning_needs_an_unbounded_max() {
		let x = rid("x");
		// Unbounded: ANY CHEAPEST extends each node from its cheapest path only.
		let mut s = TerminalSelector::weighted(ShortestSelector::AnyShortest, 1, None);
		assert!(s.should_extend(&x, 1.0));
		assert!(!s.should_extend(&x, 2.0));
		// Bounded: a costlier path with fewer hops may reach further, so no cap.
		let mut s = TerminalSelector::weighted(ShortestSelector::AnyShortest, 1, Some(3));
		assert!(s.should_extend(&x, 1.0));
		assert!(s.should_extend(&x, 2.0));
		// A window above one disables the caps as it does by hop count.
		let mut s = TerminalSelector::weighted(ShortestSelector::AnyShortest, 2, None);
		assert!(s.should_extend(&x, 1.0));
		assert!(s.should_extend(&x, 2.0));
	}

	#[test]
	fn min_above_one_disables_pruning() {
		let mut s = TerminalSelector::new(ShortestSelector::AnyShortest, 2);
		let x = rid("x");
		// With min > 1 the in-window shortest may differ from the global
		// shortest, so frontier pruning is disabled (full enumeration).
		assert!(s.should_extend(&x, 1));
		assert!(s.should_extend(&x, 1));
	}
}
