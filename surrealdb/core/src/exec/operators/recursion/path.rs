//! Path recursion strategy: return all paths as arrays of arrays.
//!
//! Tracks all possible paths through the graph, returning each complete
//! path as an array. Paths terminate at dead ends or max depth.
//! Fully iterative — BFS loop over active paths.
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
//! planet:earth.{..+path}.contains
//! -- or: planet:earth.{2..3+path+inclusive}->contains->?
//! ```
//!
//! With `min_depth=2`, `max_depth=3`, `inclusive=true`: "return every path from the start
//! that has length between 2 and 3 steps, with the start node included in each path."
//!
//! # How the loop runs (step-by-step)
//!
//! Internal state: `completed_paths` (finished paths to return), `active_paths` (paths we are
//! still extending; each element is a `Vec<Value>` = one path), `depth` (current step index).
//!
//! 1. **Initial:** If `inclusive`: `active_paths = [[planet:earth]]`; else `active_paths = [[]]`.
//!    `completed_paths = []`, `depth = 0`.
//!
//! 2. **Iteration 1:** For each path in `active_paths`, take the last value (e.g. planet:earth),
//!    evaluate path → [country:us, country:canada]. We get two successors. For each successor we
//!    push a new path: [planet:earth, country:us] and [planet:earth, country:canada]. So
//!    `next_paths` has 2 paths. `active_paths = next_paths`, `depth = 1`.
//!
//! 3. **Iteration 2:** Expand [planet:earth, country:us] from country:us → state:california,
//!    state:texas; expand [planet:earth, country:canada] → province:ontario, province:bc. Each
//!    yields two new paths (clone path prefix + one successor, or move for the last). So we get 4
//!    paths of length 3. If `depth >= min_depth` and we hit a dead end on some branch, that path is
//!    pushed to `completed_paths`. `depth = 2`.
//!
//! 4. **Iteration 3:** Expand the 4 paths from their leaf nodes (states/provinces) to cities. Each
//!    state/province may have 2 cities, so we get many new paths. Paths that reach a dead end (city
//!    with no contains) are completed and pushed to `completed_paths`. `depth = 3`.
//!
//! 5. **Loop exit:** `depth (3) < max_depth (3)` is false → exit. Any remaining `active_paths` that
//!    reached max_depth without a dead end are appended to `completed_paths`. Return
//!    `Value::Array(completed_paths)` — each element is `Value::Array(path)`.
//!
//! Result: e.g. `[[planet:earth, country:us, state:california], [planet:earth, country:us,
//! state:texas], [planet:earth, country:canada, province:ontario], [planet:earth, country:canada,
//! province:bc], ...]`.

use super::common::{DepthBody, RecursionBounds};
use super::hops::{BodyExpander, Collector, Hop, HopPolicy, Walk, limit_exceeded};
use crate::exec::FlowResult;
use crate::exec::operators::traverse::arena::{PathArena, PathRef};
use crate::exec::operators::traverse::{Gather, Levels, traverse};
use crate::val::Value;

/// Path recursion: return all paths as arrays of arrays.
///
/// Tracks all possible paths through the graph, returning each complete
/// path as an array. Paths terminate at dead ends or max depth. A path may
/// revisit a node.
pub(crate) async fn evaluate_recurse_path_with(
	start: &Value,
	body: &impl DepthBody,
	bounds: RecursionBounds,
	inclusive: bool,
) -> FlowResult<Value> {
	let policy = HopPolicy {
		collector: Paths {
			bounds,
			inclusive,
			arena: PathArena::default(),
		},
		admit: Walk,
	};
	let mut gather = Gather::default();
	let outcome =
		traverse::<_, Levels<_>>(start, &mut BodyExpander(body), policy, bounds.cap(), &mut gather)
			.await?;
	Ok(outcome.gathered(gather))
}

/// Emits each path once it is complete: when it reaches no further node, or the maximum depth.
struct Paths {
	bounds: RecursionBounds,
	inclusive: bool,
	arena: PathArena,
}

impl Paths {
	/// Emit `path`, at `depth`, when it is long enough and holds a node.
	fn complete(&self, path: PathRef, depth: u32, out: &mut Vec<Value>) {
		if depth < self.bounds.min {
			return;
		}
		let nodes = self.arena.materialise(path, self.inclusive);
		if !nodes.is_empty() {
			out.push(Value::Array(nodes.into()));
		}
	}
}

impl Collector for Paths {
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

	fn extend(&mut self, entry: &PathRef, hop: Hop) -> PathRef {
		self.arena.extend(*entry, hop.value)
	}

	fn on_dead_end(&mut self, entry: PathRef, depth: u32, out: &mut Vec<Value>) {
		self.complete(entry, depth, out);
	}

	fn finish(self, kept: Vec<(PathRef, u32)>, out: &mut Vec<Value>) -> FlowResult<Option<Value>> {
		// Unbounded recursion truncated at the system limit with paths still
		// active: hard error (see `RecursionBounds`).
		if self.bounds.errors_on_limit() && !kept.is_empty() {
			return Err(limit_exceeded(self.bounds));
		}
		// Paths that reached max depth are complete too.
		for (path, depth) in kept {
			self.complete(path, depth, out);
		}
		Ok(None)
	}
}
