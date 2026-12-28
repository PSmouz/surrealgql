//! RepeatRecurse (`@`) strategy: two-phase BFS discovery + backward assembly.
//!
//! Fully iterative — no stack recursion. Used when the path contains `@` markers
//! (e.g. in destructuring to build a tree of nested results).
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
//! Example SurrealQL (repeat recurse builds a nested tree per record):
//!
//! ```surql
//! SELECT VALUE @{..}.{ id, name, places: contains.@ } FROM planet;
//! -- For planet:earth this yields one object: { id, name, places: [ { id, name, places: [ ... ] }, ... ] }
//! ```
//!
//! The `@` means "recurse here and replace with the same shape"; the engine uses this
//! module to evaluate that recursion without stack recursion.
//!
//! # How the two phases run (step-by-step)
//!
//! **Phase 1 — Forward BFS Discovery**
//!
//! Internal state: `levels[d]` = list of values (record ids) discovered at depth `d`.
//!
//! 1. **Initial:** `levels[0] = [planet:earth]`.
//!
//! 2. **Depth 0:** For each value in `levels[0]`, evaluate the full path with `@` in *discovery*
//!    mode: the `@` writes its inputs (the children) into a shared `sink` instead of recursing. So
//!    path(planet:earth) pushes country:us, country:canada into the sink. Deduplicate within level
//!    → `next_level = [country:us, country:canada]`. `levels = [[planet:earth], [country:us,
//!    country:canada]]`.
//!
//! 3. **Depth 1:** Evaluate path for country:us and country:canada; `@` writes states and provinces
//!    into the sink. `levels` gains a third row: states and provinces.
//!
//! 4. **Depth 2:** Same for states/provinces → cities. Then no new nodes (cities have no contains),
//!    so `next_level` is empty and we break. We now have `levels[0..=3]` with no stack recursion.
//!
//! **Phase 2 — Backward Assembly**
//!
//! Internal state: `next_cache` = map from value_hash to the assembled result for that
//! value (the nested structure for the sub-tree rooted at that value). We iterate depths
//! from highest to 0.
//!
//! 1. **Depth 3 (cities):** At or beyond max_depth we store raw values: `current_cache[hash(city)]
//!    = city`.
//!
//! 2. **Depth 2 (states/provinces):** For each state/province, evaluate the path with `@` in
//!    *assembly* mode: `@` looks up each child in `next_cache` (the cities we just stored). We get
//!    e.g. `[city:la, city:sf]`. Store `current_cache[hash(state:california)] = [city:la,
//!    city:sf]`. Then `next_cache = current_cache` for the next (lower) depth.
//!
//! 3. **Depth 1 (countries):** Same: path(country:us) in assembly mode looks up states in
//!    `next_cache`, gets their assembled arrays. Store country → { places: [state:ca, state:tx] }
//!    etc.
//!
//! 4. **Depth 0 (start):** path(planet:earth) in assembly mode looks up countries in `next_cache`.
//!    We get the full nested tree. Return `next_cache.remove(hash(planet:earth))`.
//!
//! Result: a single value that is the nested tree for the start record (e.g. planet:earth
//! with places: [country:us with places: [...], country:canada with places: [...]], without
//! using any stack recursion.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use surrealdb_types::ToSql;

use super::common::{self, RecursionBounds, eval_buffered_all, is_recursion_target};
use super::hops::limit_exceeded;
use crate::exec::eval_context::{EvalContext, RecursionCtx};
use crate::exec::operators::traverse::{
	Expander, Flow, Gather, Levels, Outcome, Policy, Sink, traverse,
};
use crate::exec::parts::recurse::value_hash;
use crate::exec::parts::{clean_iteration, get_final, is_final};
use crate::exec::{BoxFut, FlowResult};
use crate::expr::ControlFlow;
use crate::val::Value;

/// Sentinel error type used to signal path elimination during recursion.
///
/// When a RepeatRecurse (`@`) in assembly mode finds that all results are
/// dead ends and the current depth is below `min_depth`, it raises this
/// signal. The signal propagates through the Destructure (skipping
/// remaining field evaluation) and is caught by the assembly loop in
/// `evaluate_recurse_iterative`, which stores `Value::None` -- allowing
/// the parent level's `clean_iteration` to filter the eliminated sub-tree.
#[derive(Debug)]
pub(crate) struct PathEliminationSignal;

impl std::fmt::Display for PathEliminationSignal {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "path elimination signal")
	}
}

impl std::error::Error for PathEliminationSignal {}

/// Handle the RepeatRecurse (@) marker during path evaluation.
///
/// This reads the recursion context from EvalContext and dispatches to one
/// of two modes set by `evaluate_recurse_iterative`:
///
/// 1. **Discovery mode** (`discovery_sink` is `Some`): Write each non-final input value to the
///    shared sink. Returns the input as-is (the value won't be used -- only the sink contents
///    matter). No recursion.
///
/// 2. **Assembly mode** (`assembly_cache` is `Some`): Look up each element's pre-computed result
///    from the cache via `value_hash`. Apply `clean_iteration` and path-elimination checks. No
///    recursion.
///
/// Both modes are fully iterative -- no stack recursion occurs.
pub(crate) fn evaluate_repeat_recurse<'a>(
	value: &'a Value,
	ctx: EvalContext<'a>,
) -> crate::exec::BoxFut<'a, FlowResult<Value>> {
	Box::pin(async move {
		let rec_ctx = match &ctx.recursion_ctx {
			Some(rc) => rc.clone(),
			None => {
				// RepeatRecurse outside recursion context is an error
				return Err(crate::exec::Error::UnsupportedRepeatRecurse.into());
			}
		};

		// ── Discovery mode ──────────────────────────────────────────────
		// Write non-final, valid recursion targets to the shared sink,
		// return input as-is. Only RecordIds (and arrays of them) are
		// valid recursion targets.
		if let Some(ref sink) = rec_ctx.discovery_sink {
			let values_to_write: Vec<Value> = if let Value::Array(arr) = value {
				let mut targets = Vec::new();
				for v in arr.iter() {
					if is_final(v) {
						continue;
					}
					if !is_recursion_target(v) {
						return Err(crate::exec::Error::InvalidRecursionTarget {
							value: v.to_sql(),
						}
						.into());
					}
					targets.push(v.clone());
				}
				targets
			} else if is_final(value) {
				vec![]
			} else if is_recursion_target(value) {
				vec![value.clone()]
			} else {
				return Err(crate::exec::Error::InvalidRecursionTarget {
					value: value.to_sql(),
				}
				.into());
			};
			if !values_to_write.is_empty() {
				sink.lock().extend(values_to_write);
			}
			// Return a placeholder -- the discovery phase discards results.
			return Ok(value.clone());
		}

		// ── Assembly mode ───────────────────────────────────────────────
		// Look up pre-computed results from the cache.
		// The depth check uses `(depth + 1) < min_depth` to match the
		// semantics where the recursive call would happen at `depth + 1`.
		if let Some(ref cache) = rec_ctx.assembly_cache {
			let next_depth = rec_ctx.depth + 1;
			return if let Value::Array(arr) = value {
				let mut results = Vec::with_capacity(arr.len());
				for elem in arr.iter() {
					if is_final(elem) {
						continue;
					}
					let hash = value_hash(elem);
					if let Some(cached) = cache.get(&hash) {
						results.push(cached.clone());
					}
					// If not in cache, the value was never discovered
					// (shouldn't happen), skip it.
				}
				let result = clean_iteration(Value::Array(results.into()));
				if is_final(&result) && next_depth < rec_ctx.min_depth {
					return Err(ControlFlow::Err(anyhow::Error::new(PathEliminationSignal)));
				}
				Ok(result)
			} else if !is_final(value) {
				let hash = value_hash(value);
				let result = cache.get(&hash).cloned().unwrap_or(Value::None);
				if is_final(&result) && next_depth < rec_ctx.min_depth {
					return Err(ControlFlow::Err(anyhow::Error::new(PathEliminationSignal)));
				}
				Ok(result)
			} else {
				// Final values (None, Null) -- check path elimination.
				if next_depth < rec_ctx.min_depth {
					return Err(ControlFlow::Err(anyhow::Error::new(PathEliminationSignal)));
				}
				Ok(Value::None)
			};
		}

		// Neither discovery_sink nor assembly_cache is set -- this should
		// not happen in normal execution since RecursionOp always uses the
		// iterative evaluator which sets one of these fields.
		Err(crate::exec::Error::UnsupportedRepeatRecurse.into())
	})
}

/// What a `.@` recursion evaluates at each depth: its path over the depth's
/// value, under the recursion context of the phase (`RecursionCtx`), which
/// the path's `@` markers read ([`evaluate_repeat_recurse`]). An evaluation
/// holds no state a concurrent evaluation of another value reads.
pub(crate) trait RepeatBody: Sync {
	/// The path over `value` under recursion context `rec`.
	fn eval<'a>(&'a self, value: &'a Value, rec: RecursionCtx) -> BoxFut<'a, FlowResult<Value>>;

	/// Whether the depth's targets are read directly ([`Self::discover`])
	/// rather than written by the path's `@` in discovery mode.
	fn discovers(&self) -> bool {
		false
	}

	/// The targets `value` reaches, read directly.
	fn discover<'a>(&'a self, value: &'a Value) -> BoxFut<'a, FlowResult<Vec<Value>>> {
		let _ = value;
		Box::pin(async { Ok(Vec::new()) })
	}
}

/// [`evaluate_recurse_iterative`] over any [`RepeatBody`].
pub(crate) async fn evaluate_recurse_iterative_with(
	start: &Value,
	bounds: RecursionBounds,
	path: &impl RepeatBody,
) -> FlowResult<Value> {
	// Early exit: if start is a dead end, return immediately.
	if is_final(start) {
		return Ok(get_final(start));
	}
	let mut expander = Discover {
		path,
		min_depth: bounds.min,
	};
	let policy = Discovered {
		path,
		bounds,
		levels: Vec::new(),
		seen_level: HashSet::new(),
	};
	let mut gather = Gather::default();
	let outcome =
		traverse::<_, Levels<_>>(start, &mut expander, policy, bounds.cap(), &mut gather).await?;
	Ok(outcome.gathered(gather))
}

/// ── Phase 1: Forward BFS Discovery ──────────────────────────────
///
/// The values each value of a level reaches.
///
/// When the body reads targets directly ([`RepeatBody::discovers`]), it runs for each value --
/// this produces the target RecordIds without evaluating the full destructure path, which
/// eliminates record fetches for non-recursive fields (e.g. `name` in
/// `{ name, knows: ->knows->person.@ }`).
///
/// Otherwise the full path is evaluated with `@` in discovery mode: it writes its inputs to a
/// sink of the value's own instead of recursing.
struct Discover<'p, B: RepeatBody> {
	path: &'p B,
	min_depth: u32,
}

impl<'p, B: RepeatBody> Expander<Discovered<'p, B>> for Discover<'p, B> {
	fn expand<'a>(
		&'a mut self,
		policy: &'a Discovered<'p, B>,
		entries: Vec<&'a (u32, u32)>,
		depth: u32,
	) -> BoxFut<'a, FlowResult<Vec<Value>>> {
		let path = self.path;
		let min_depth = self.min_depth;
		Box::pin(async move {
			let nodes: Vec<&Value> = entries.into_iter().map(|e| policy.node(*e)).collect();
			if path.discovers() {
				// ── Fast path: the body reads each value's targets directly ──
				let futs: Vec<_> = nodes
					.into_iter()
					.map(|val| {
						if !is_final(val) && is_recursion_target(val) {
							path.discover(val)
						} else {
							Box::pin(async { Ok(Vec::new()) }) as BoxFut<'_, _>
						}
					})
					.collect();
				let discovered = common::eval_buffered(futs).await?;
				return Ok(discovered.into_iter().map(|v| Value::Array(v.into())).collect());
			}

			// ── Fallback: full-path evaluation with a discovery sink per value ──
			let sinks: Vec<Arc<parking_lot::Mutex<Vec<Value>>>> =
				nodes.iter().map(|_| Arc::new(parking_lot::Mutex::new(Vec::new()))).collect();
			let futures: Vec<_> = nodes
				.iter()
				.zip(&sinks)
				.map(|(val, sink)| {
					if is_final(val) {
						return Box::pin(async { Ok(Value::None) }) as BoxFut<'_, _>;
					}
					// The `@` part writes the values it is handed to the sink.
					let discovery_ctx = RecursionCtx {
						min_depth,
						depth,
						discovery_sink: Some(Arc::clone(sink)),
						assembly_cache: None,
					};
					path.eval(val, discovery_ctx)
				})
				.collect();
			let eval_results = eval_buffered_all(futures).await;

			// Check for hard errors (PathEliminationSignal is OK).
			for result in eval_results {
				match result {
					Ok(_) => {}
					Err(ControlFlow::Err(ref e))
						if e.downcast_ref::<PathEliminationSignal>().is_some() => {}
					Err(other) => return Err(other),
				}
			}

			// We take the contents instead of Arc::try_unwrap because the cloned
			// RecursionCtx instances may still hold Arc references to a sink.
			Ok(sinks
				.into_iter()
				.map(|sink| Value::Array(std::mem::take(&mut *sink.lock()).into()))
				.collect())
		})
	}
}

/// `levels[d]` = values discovered at depth d.
///
/// Values are deduplicated WITHIN each level (same value at same depth is redundant) but NOT
/// across levels. The same value CAN appear at different depths -- this is required for DAGs
/// where a node is reachable via multiple paths of different lengths. An entry is the
/// `(depth, index)` of its value.
struct Discovered<'p, B: RepeatBody> {
	path: &'p B,
	bounds: RecursionBounds,
	levels: Vec<Vec<Value>>,
	seen_level: HashSet<u64>,
}

impl<B: RepeatBody> Discovered<'_, B> {
	fn node(&self, (depth, index): (u32, u32)) -> &Value {
		&self.levels[depth as usize][index as usize]
	}
}

impl<B: RepeatBody> Policy for Discovered<'_, B> {
	type Entry = (u32, u32);
	type Answer = Value;

	fn roots<'a>(
		&'a mut self,
		start: &'a Value,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<(u32, u32)>>>> {
		self.levels.push(vec![start.clone()]);
		Box::pin(async { Ok(Some(vec![(0, 0)])) })
	}

	fn begin_batch(&mut self, _: u32) {
		self.seen_level.clear();
	}

	fn on_answer<'a>(
		&'a mut self,
		_: (u32, u32),
		answer: Value,
		depth: u32,
		next: &'a mut Vec<(u32, u32)>,
		_: &'a mut dyn Sink,
	) -> impl std::future::Future<Output = FlowResult<Flow>> + Send + 'a {
		if let Value::Array(discovered) = answer {
			let d = depth as usize + 1;
			for v in discovered.0 {
				if self.seen_level.insert(value_hash(&v)) {
					// A level is held once it has a value.
					if self.levels.len() == d {
						self.levels.push(Vec::new());
					}
					next.push((d as u32, self.levels[d].len() as u32));
					self.levels[d].push(v);
				}
			}
		}
		std::future::ready(Ok(Flow::Continue))
	}

	fn finish<'a>(
		self,
		kept: Vec<((u32, u32), u32)>,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async move {
			// Unbounded recursion with a non-empty level still discovered at the system
			// limit: hard error (see `RecursionBounds`).
			if self.bounds.errors_on_limit() && !kept.is_empty() {
				return Err(limit_exceeded(self.bounds));
			}
			Ok(Outcome::Value(assemble(self.path, self.levels, self.bounds).await?))
		})
	}
}

/// ── Phase 2: Backward Assembly ──────────────────────────────────
///
/// Start from the deepest level and work backward to depth 0.
/// At each depth, evaluate the full path with `@` in assembly mode:
/// it looks up the NEXT depth's pre-computed results from a cache.
///
/// At levels >= max_depth, store raw values as base cases (matching
/// the original recursive behavior where `depth >= max_depth` returns
/// the value without evaluating the path).
async fn assemble(
	path: &impl RepeatBody,
	levels: Vec<Vec<Value>>,
	bounds: RecursionBounds,
) -> FlowResult<Value> {
	let min_depth = bounds.min;
	let max_depth = bounds.cap();
	let start_hash = value_hash(&levels[0][0]);
	let mut next_cache: HashMap<u64, Value> = HashMap::new();

	for d in (0..levels.len()).rev() {
		let mut current_cache: HashMap<u64, Value> = HashMap::new();

		if d as u32 >= max_depth {
			// Base case: at or beyond max_depth, store raw values.
			// The `@` marker at this depth would not recurse further.
			for val in &levels[d] {
				current_cache.insert(value_hash(val), val.clone());
			}
		} else {
			let cache_arc = Arc::new(next_cache);

			let assembly_ctx = RecursionCtx {
				min_depth,
				depth: d as u32,
				discovery_sink: None,
				assembly_cache: Some(Arc::clone(&cache_arc)),
			};

			// Handle final values directly (no I/O needed).
			// Collect non-final values for concurrent evaluation.
			let eval_values: Vec<&Value> = levels[d]
				.iter()
				.filter(|val| {
					if is_final(val) {
						current_cache.insert(value_hash(val), get_final(val));
						false
					} else {
						true
					}
				})
				.collect();

			// Evaluate non-final values concurrently (bounded).
			// Uses `buffered` (ordered) so results align with `eval_values` for zip.
			let futures: Vec<_> =
				eval_values.iter().map(|val| path.eval(val, assembly_ctx.clone())).collect();
			let eval_results = eval_buffered_all(futures).await;

			// Process results: PathEliminationSignal -> Value::None, others propagate.
			for (val, result) in eval_values.iter().zip(eval_results) {
				let result = match result {
					Ok(v) => v,
					// PathEliminationSignal during assembly means the sub-tree
					// was eliminated. Store Value::None so the parent can filter.
					Err(ControlFlow::Err(ref e))
						if e.downcast_ref::<PathEliminationSignal>().is_some() =>
					{
						Value::None
					}
					Err(other) => return Err(other),
				};
				current_cache.insert(value_hash(val), result);
			}
		}

		next_cache = current_cache;
	}

	// The depth-0 result for `start` is the final assembled tree.
	Ok(next_cache.remove(&start_hash).unwrap_or(Value::None))
}

#[cfg(test)]
mod tests {

	// =========================================================================
	// evaluate_repeat_recurse — the two phases of the `@` protocol
	// =========================================================================

	// =========================================================================
	// evaluate_recurse_iterative — discovery + assembly end to end
	// =========================================================================
}
