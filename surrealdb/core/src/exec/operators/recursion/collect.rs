//! Collect recursion strategy: gather all unique nodes during BFS traversal.
//!
//! Uses breadth-first search to collect all reachable nodes, respecting
//! depth bounds and avoiding cycles via hash-based deduplication.
//! Fully iterative — frontier-based BFS loop.
//!
//! # Example data and query
//!
//! Using a hierarchy of record links (e.g. planet → country → state/province → city):
//!
//! ```text
//! planet:earth  (contains: [country:us, country:canada])
//! ├── country:us     → contains: [state:california, state:texas]
//! │   └── state:california → contains: [city:los_angeles, city:san_francisco]
//! └── country:canada  → contains: [province:ontario, province:bc]
//!     └── province:ontario → contains: [city:toronto, city:ottawa]
//! ```
//!
//! Example SurrealQL:
//!
//! ```surql
//! planet:earth.{..+collect}.contains
//! -- or: planet:earth.{2..4+collect+inclusive}->contains->?
//! ```
//!
//! With `min_depth=1`, `max_depth=3`, `inclusive=false`: "collect every unique node
//! reached at depth 1, 2, or 3 (do not include the start node)."
//!
//! # How the loop runs (step-by-step)
//!
//! Internal state: `collected` (output list), `seen` (hashes of nodes already collected),
//! `expanded` (hashes of nodes already expanded at depth >= min_depth),
//! `frontier` (nodes to expand at current depth), `depth` (current level).
//!
//! 1. **Initial:** `frontier = [planet:earth]`, `collected = []`, `seen = {}`, `depth = 0`. If
//!    `inclusive`: push start into `collected` and `seen`.
//!
//! 2. **Iteration 1 (depth 0):** For each value in `frontier` (planet:earth), evaluate path → e.g.
//!    `[country:us, country:canada]`. For each `v` (discovered at `depth + 1 = 1 >= min_depth`): if
//!    `v` not in `seen`, insert hash into `seen` and push `v` into `collected`; if `v` not in
//!    `expanded`, insert hash and push `v` into `next_frontier`. Then `frontier = next_frontier` =
//!    [country:us, country:canada], `depth = 1`. (At depths below `min_depth`, discovered nodes are
//!    instead deduplicated per level only and pushed to `next_frontier` without collection.)
//!
//! 3. **Iteration 2 (depth 1):** Expand country:us → states; country:canada → provinces. Each new
//!    node (state:california, state:texas, province:ontario, province:bc) is added to `seen`, to
//!    `collected` (2 >= 1), and to `next_frontier`. `frontier` = those four, `depth = 2`.
//!
//! 4. **Iteration 3 (depth 2):** Expand each state/province to cities. New nodes (cities) go into
//!    `seen`, `collected` (3 >= 1), and `next_frontier`. `depth = 3`.
//!
//! 5. **Loop exit:** `depth (3) < max_depth (3)` is false → exit. Return `Value::Array(collected)`.
//!
//! Result: a flat array of all unique nodes at depths 1..max_depth (e.g. countries, then
//! states/provinces, then cities), with no duplicates even if the graph has cycles.

use std::collections::HashSet;

use super::common::{DepthBody, RecursionBounds};
use super::hops::{Admit, BodyExpander, Collector, Hop, HopPolicy, limit_exceeded};
use crate::exec::FlowResult;
use crate::exec::operators::traverse::arena::{PathArena, PathRef};
use crate::exec::operators::traverse::{Gather, Levels, traverse};
use crate::exec::parts::recurse::value_hash;
use crate::val::Value;

/// Collect recursion: gather all unique nodes encountered during BFS traversal.
///
/// Collects every distinct node reachable by a walk whose length falls in
/// `[min_depth, max_depth]`. Walks may revisit nodes, so cycle pruning must not
/// lose nodes whose only in-range walk passes through an already-visited node
/// (see [`CollectAdmit`]).
pub(crate) async fn evaluate_recurse_collect_with(
	start: &Value,
	body: &impl DepthBody,
	bounds: RecursionBounds,
	inclusive: bool,
) -> FlowResult<Value> {
	let policy = HopPolicy {
		collector: Collect {
			bounds,
			inclusive,
			seen: HashSet::new(),
			arena: PathArena::default(),
		},
		admit: CollectAdmit {
			min: bounds.min,
			collecting: false,
			expanded: HashSet::new(),
			level: HashSet::new(),
		},
	};
	let mut gather = Gather::default();
	let outcome =
		traverse::<_, Levels<_>>(start, &mut BodyExpander(body), policy, bounds.cap(), &mut gather)
			.await?;
	Ok(outcome.gathered(gather))
}

/// Emits each node reached at a depth within `[min, max]` once, in the order reached.
struct Collect {
	bounds: RecursionBounds,
	inclusive: bool,
	/// Nodes already collected. The inclusive start is seeded here so it is not
	/// collected again if re-reached through a cycle.
	seen: HashSet<u64>,
	/// Unused: collecting reads no paths.
	arena: PathArena,
}

impl Collector for Collect {
	type Entry = Value;

	fn roots(&mut self, start: &Value, out: &mut Vec<Value>) -> Vec<Value> {
		if self.inclusive {
			out.push(start.clone());
			self.seen.insert(value_hash(start));
		}
		vec![start.clone()]
	}

	fn node<'a>(&'a self, entry: &'a Value) -> &'a Value {
		entry
	}

	fn arena(&self) -> &PathArena {
		&self.arena
	}

	fn on_hop(&mut self, _: &Value, hop: &Hop, depth: u32, out: &mut Vec<Value>) -> Option<Value> {
		if depth >= self.bounds.min && self.seen.insert(hop.hash) {
			out.push(hop.value.clone());
		}
		None
	}

	fn extend(&mut self, _: &Value, hop: Hop) -> Value {
		hop.value
	}

	fn finish(self, kept: Vec<(Value, u32)>, _: &mut Vec<Value>) -> FlowResult<Option<Value>> {
		// Unbounded recursion truncated at the system limit with the frontier
		// still non-empty: hard error (see `RecursionBounds`).
		if self.bounds.errors_on_limit() && !kept.is_empty() {
			return Err(limit_exceeded(self.bounds));
		}
		Ok(None)
	}
}

/// Which nodes a collect recursion expands from.
///
/// - Below `min`, the frontier is deduplicated per level only. A node visited there is not
///   collected, so it must remain collectable (and expandable) when re-reached at a depth within
///   range via a cycle.
/// - At or beyond `min`, a node is expanded once: any walk through a later occurrence reaches the
///   same nodes at shallower, still-in-range depths via the first occurrence. This also bounds
///   unbounded recursion on cyclic graphs.
struct CollectAdmit {
	min: u32,
	/// Whether the level being judged reaches depths within range.
	collecting: bool,
	/// Nodes already expanded at a depth >= `min`. Deliberately separate from the collector's
	/// `seen`: the inclusive start sits there from depth 0 but must still be expanded when
	/// re-reached at a depth within range.
	expanded: HashSet<u64>,
	/// Nodes of the level being judged, below `min`.
	level: HashSet<u64>,
}

impl Admit for CollectAdmit {
	fn begin_level(&mut self, depth: u32) {
		self.collecting = depth + 1 >= self.min;
		self.level.clear();
	}

	fn admit(&mut self, hop: &Hop, _: u32, _: &PathArena, _: Option<PathRef>) -> bool {
		if self.collecting {
			self.expanded.insert(hop.hash)
		} else {
			self.level.insert(hop.hash)
		}
	}
}
