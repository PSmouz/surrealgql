//! Shortest path recursion strategy: find shortest path to a target using BFS.
//!
//! Returns the first (shortest) path found to the target, or None if not
//! reachable within max_depth. Fully iterative — level-based BFS loop.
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
//! Example SurrealQL (target = a specific city):
//!
//! ```surql
//! planet:earth.{..+shortest=city:vancouver}.contains
//! -- or: planet:earth.{1..+shortest=city:vancouver+inclusive}->contains->?
//! ```
//!
//! With `min_depth=1`, `max_depth=10`, `inclusive=true`: "find the shortest path from
//! planet:earth to city:vancouver, including the start node in the path, and only
//! consider paths of length >= 1."
//!
//! # How the loop runs (step-by-step)
//!
//! Internal state: `queue` (FIFO of `(node, path_so_far)`), `seen` (hashes of visited
//! nodes so we do not re-enqueue the same node), `depth` (current BFS level).
//!
//! 1. **Initial:** `queue = [(planet:earth, [planet:earth])]` (if inclusive), `seen =
//!    {planet:earth}`, `depth = 0`.
//!
//! 2. **Iteration 1:** Process all nodes at this level (`level_size = queue.len()`). Pop
//!    (planet:earth, path). Evaluate path(planet:earth) → [country:us, country:canada]. For each
//!    successor: if it equals `target` (city:vancouver), we're not at min_depth yet (1 >= 1 but
//!    we're still at depth 0 before increment), so we only check target when `depth + 1 >=
//!    min_depth`. Neither country is the target. Add (country:us, [planet:earth, country:us]) and
//!    (country:canada, [planet:earth, country:canada]) to queue if not in `seen`. Then `depth = 1`.
//!
//! 3. **Iteration 2:** Process level: expand country:us and country:canada to states/provinces.
//!    None is city:vancouver. Enqueue (state:california, path), (state:texas, path),
//!    (province:ontario, path), (province:bc, path). `depth = 2`.
//!
//! 4. **Iteration 3:** Expand states/provinces to cities. When we expand province:bc we get
//!    city:vancouver. Check: `depth + 1 (3) >= min_depth (1)` and `v == target` → found. Build
//!    `final_path = current_path + city:vancouver`, return `Ok(Value::Array(final_path))`
//!    immediately.
//!
//! Result: e.g. `[planet:earth, country:canada, province:bc, city:vancouver]`. If the target
//! is never found before `max_depth`, we return `None` (or an array of remaining paths for
//! compatibility).

use std::collections::HashSet;

use super::common::{DepthBody, RecursionBounds};
use super::hops::{BodyExpander, Collector, Hop, HopPolicy, Visited, limit_exceeded};
use crate::exec::FlowResult;
use crate::exec::operators::traverse::arena::{PathArena, PathRef};
use crate::exec::operators::traverse::{Gather, Levels, traverse};
use crate::exec::parts::recurse::value_hash;
use crate::val::Value;

/// Shortest path recursion: find the shortest path to a target node using BFS.
///
/// Returns the first (shortest) path found to the target. When the target is
/// not reached within max_depth, returns the paths still being extended, or
/// None if there are none.
pub(crate) async fn evaluate_recurse_shortest_with(
	start: &Value,
	target: &Value,
	body: &impl DepthBody,
	bounds: RecursionBounds,
	inclusive: bool,
) -> FlowResult<Value> {
	let policy = HopPolicy {
		collector: Shortest {
			target: target.clone(),
			bounds,
			inclusive,
			arena: PathArena::default(),
		},
		// A node is expanded from once: the first time BFS reaches it is along a shortest path.
		admit: Visited(HashSet::from([value_hash(start)])),
	};
	let mut gather = Gather::default();
	let outcome =
		traverse::<_, Levels<_>>(start, &mut BodyExpander(body), policy, bounds.cap(), &mut gather)
			.await?;
	Ok(outcome.gathered(gather))
}

struct Shortest {
	target: Value,
	bounds: RecursionBounds,
	inclusive: bool,
	arena: PathArena,
}

impl Collector for Shortest {
	type Entry = PathRef;

	fn roots(&mut self, start: &Value, _: &mut Vec<Value>) -> Vec<PathRef> {
		vec![self.arena.root(start.clone())]
	}

	fn node<'a>(&'a self, entry: &'a PathRef) -> &'a Value {
		self.arena.node(*entry)
	}

	fn path(&self, entry: &PathRef) -> Option<PathRef> {
		Some(*entry)
	}

	fn arena(&self) -> &PathArena {
		&self.arena
	}

	fn on_hop(
		&mut self,
		entry: &PathRef,
		hop: &Hop,
		depth: u32,
		_: &mut Vec<Value>,
	) -> Option<Value> {
		// The target counts only once the minimum depth is reached.
		if depth >= self.bounds.min && hop.value == self.target {
			let mut path = self.arena.materialise(*entry, self.inclusive);
			path.push(hop.value.clone());
			return Some(Value::Array(path.into()));
		}
		None
	}

	fn extend(&mut self, entry: &PathRef, hop: Hop) -> PathRef {
		self.arena.extend(*entry, hop.value)
	}

	fn finish(self, kept: Vec<(PathRef, u32)>, _: &mut Vec<Value>) -> FlowResult<Option<Value>> {
		// Unbounded recursion truncated at the system limit with the queue still
		// non-empty: hard error (see `RecursionBounds`).
		if self.bounds.errors_on_limit() && !kept.is_empty() {
			return Err(limit_exceeded(self.bounds));
		}
		// Target not found within max_depth.
		let remaining_paths: Vec<Value> = kept
			.into_iter()
			.map(|(p, _)| self.arena.materialise(p, self.inclusive))
			.filter(|p| !p.is_empty())
			.map(|p| Value::Array(p.into()))
			.collect();
		if remaining_paths.is_empty() {
			Ok(Some(Value::None))
		} else {
			Ok(Some(Value::Array(remaining_paths.into())))
		}
	}
}
