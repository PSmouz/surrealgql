//! Default recursion strategy: follow path until bounds or dead end.
//!
//! Returns the final value after traversing the path up to max_depth times.
//! Runs on the shared traversal loop, one entry per level: the whole value a depth reaches.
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
//! Example SurrealQL (default instruction = no `+collect` / `+path` / `+shortest`):
//!
//! ```surql
//! planet:earth.{3}.contains
//! -- or with graph edges: planet:earth.{1..4}->contains->?
//! ```
//!
//! With `min_depth=1`, `max_depth=3` this means: "follow the path up to 3 steps and return
//! the value we have after the last step (or when we hit a dead end)."
//!
//! # How the loop runs (step-by-step)
//!
//! Internal state: `current` (the value at the current depth), `depth` (steps taken).
//!
//! 1. **Initial:** `current = planet:earth`, `depth = 0`.
//!
//! 2. **Iteration 1:** `next = step(current, path)` → e.g. `[country:us, country:canada]`.
//!    - `depth` becomes 1.
//!    - `clean_iteration(next)` leaves an array (not a dead end).
//!    - Not final, not a cycle, and contains valid RecordIds, so we do not return.
//!    - `current = next` → `current` is now the countries array.
//!
//! 3. **Iteration 2:** `next = step(current, path)` → e.g. `[state:california, state:texas,
//!    province:ontario, province:bc]`.
//!    - `depth` becomes 2.
//!    - Not final, not equal to current; `current = next` (states/provinces).
//!
//! 4. **Iteration 3:** `next = step(current, path)` → e.g. array of cities.
//!    - `depth` becomes 3.
//!    - Not final; `current = next` (cities).
//!
//! 5. **Loop condition:** `depth (3) < max_depth (3)` is false → exit loop.
//!
//! 6. **After loop:** `depth >= min_depth` → return `Ok(current)` (the cities array).
//!
//! If at any step the path returns a dead end (`None`/`Null` or empty after cleaning), only
//! `depth - 1` traversals succeeded: we return the previous `current` if `depth > min_depth`,
//! otherwise the final value from the dead end. If a step reaches a fixed point (`next == current`)
//! on valid recursion target(s), that step succeeded: once `depth >= min_depth`, we return `next`
//! early to avoid redundant cycles and unbounded loops; below `min_depth`, we keep stepping until
//! `min_depth` is satisfied (or a dead end is hit).

use surrealdb_types::ToSql;

use super::common::{DepthBody, RecursionBounds, is_recursion_target};
use super::hops::{BodyExpander, NodePolicy, limit_exceeded};
use crate::exec::operators::traverse::{Flow, Gather, Levels, Outcome, Policy, Sink, traverse};
use crate::exec::parts::{clean_iteration, get_final, is_final};
use crate::exec::{BoxFut, FlowResult};
use crate::val::Value;

/// Default recursion: keep following the path until bounds or dead end.
///
/// Returns the final value after traversing the path up to max_depth times,
/// or None if min_depth is not reached before termination.
pub(crate) async fn evaluate_recurse_default_with(
	start: &Value,
	body: &impl DepthBody,
	bounds: RecursionBounds,
) -> FlowResult<Value> {
	let mut gather = Gather::default();
	let policy = Last {
		bounds,
	};
	let outcome =
		traverse::<_, Levels<_>>(start, &mut BodyExpander(body), policy, bounds.cap(), &mut gather)
			.await?;
	Ok(outcome.gathered(gather))
}

/// The body is evaluated over the whole value a depth reaches (one entry per level), and the
/// traversal answers the value of the last depth it reaches.
struct Last {
	bounds: RecursionBounds,
}

impl Policy for Last {
	type Entry = Value;
	type Answer = Value;

	fn roots<'a>(
		&'a mut self,
		start: &'a Value,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<Value>>>> {
		Box::pin(async move { Ok(Some(vec![start.clone()])) })
	}

	async fn on_answer<'a>(
		&'a mut self,
		current: Value,
		next: Value,
		depth: u32,
		out: &'a mut Vec<Value>,
		_: &'a mut dyn Sink,
	) -> FlowResult<Flow> {
		let depth = depth + 1;

		// Clean up dead ends from array results
		let next = clean_iteration(next);

		// Check dead-end termination.
		if is_final(&next) {
			// Reached a dead end: the current iteration produced no live
			// targets, so we've only completed (depth - 1) successful
			// traversals.
			return Ok(Flow::Return(if depth > self.bounds.min {
				current
			} else {
				get_final(&next)
			}));
		}

		// Non-RecordId values during recursion are an error --
		// recursion is intended purely for record graph traversal.
		if !is_recursion_target(&next) {
			return Err(crate::exec::Error::InvalidRecursionTarget {
				value: next.to_sql(),
			}
			.into());
		}

		// Fixed point: the current iteration succeeded and produced the exact
		// same live target(s) as the previous depth. Once `min_depth` steps
		// have completed, stop early to avoid redundant cycles and unbounded
		// loops on `{..}` traversals.
		if next == current && depth >= self.bounds.min {
			return Ok(Flow::Return(next));
		}

		out.push(next);
		Ok(Flow::Continue)
	}

	fn finish<'a>(
		self,
		kept: Vec<(Value, u32)>,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async move {
			// Each depth reaches exactly one value, so the level is never empty and the depth
			// limit is what stops the walk.
			let Some((current, depth)) = kept.into_iter().next() else {
				return Ok(Outcome::Value(Value::None));
			};
			// Exhausted depth limit without resolving
			if self.bounds.errors_on_limit() && depth >= self.bounds.system_limit {
				return Err(limit_exceeded(self.bounds));
			}
			Ok(Outcome::Value(if depth >= self.bounds.min {
				current
			} else {
				Value::None
			}))
		})
	}
}

impl NodePolicy for Last {
	fn node<'a>(&'a self, entry: &'a Value) -> &'a Value {
		entry
	}
}

#[cfg(test)]
mod tests {
	use std::collections::HashMap;
	use std::sync::atomic::{AtomicU32, Ordering};

	use super::super::tests::SYSTEM_LIMIT;
	use super::*;
	use crate::exec::BoxFut;
	use crate::expr::ControlFlow;
	use crate::val::{RecordId, RecordIdKey};

	fn rid(table: &str, key: &str) -> Value {
		Value::RecordId(RecordId {
			table: table.into(),
			key: RecordIdKey::String(key.into()),
		})
	}

	/// In-memory step evaluator mimicking SurrealQL idiom/graph broadcast:
	/// - On a `Value::RecordId`, looks up its outgoing value in `edges` (default `Value::None`).
	/// - On a `Value::Array`, evaluates each element and wraps the results in `Value::Array`.
	/// - Counts how many depth evaluations ran via `steps`.
	struct MapBody {
		edges: HashMap<Value, Value>,
		steps: AtomicU32,
	}

	impl MapBody {
		fn new(entries: impl IntoIterator<Item = (Value, Value)>) -> Self {
			Self {
				edges: entries.into_iter().collect(),
				steps: AtomicU32::new(0),
			}
		}

		fn eval_sync(&self, value: &Value) -> Value {
			match value {
				Value::Array(arr) => {
					Value::from(arr.iter().map(|elem| self.eval_sync(elem)).collect::<Vec<_>>())
				}
				other @ (Value::None
				| Value::Null
				| Value::Bool(_)
				| Value::Number(_)
				| Value::String(_)
				| Value::Duration(_)
				| Value::Datetime(_)
				| Value::Date(_)
				| Value::Time(_)
				| Value::Timestamp(_)
				| Value::Interval(_)
				| Value::Uuid(_)
				| Value::Set(_)
				| Value::Object(_)
				| Value::Geometry(_)
				| Value::Bytes(_)
				| Value::Table(_)
				| Value::RecordId(_)
				| Value::File(_)
				| Value::Regex(_)
				| Value::Range(_)
				| Value::Closure(_)) => self.edges.get(other).cloned().unwrap_or(Value::None),
			}
		}

		fn take_steps(&self) -> u32 {
			self.steps.swap(0, Ordering::SeqCst)
		}
	}

	impl DepthBody for MapBody {
		fn eval<'a>(&'a self, value: &'a Value) -> BoxFut<'a, FlowResult<Value>> {
			self.steps.fetch_add(1, Ordering::SeqCst);
			let out = self.eval_sync(value);
			Box::pin(async move { Ok(out) })
		}
	}

	fn fixed(depth: u32) -> RecursionBounds {
		RecursionBounds {
			min: depth,
			max: Some(depth),
			system_limit: SYSTEM_LIMIT,
		}
	}

	fn range(min: u32, max: Option<u32>) -> RecursionBounds {
		RecursionBounds {
			min,
			max,
			system_limit: SYSTEM_LIMIT,
		}
	}

	#[tokio::test]
	async fn dead_end_sibling_beside_cyclic_branch_preserves_live_targets_across_depths() {
		// p:a -> [p:b, p:c], p:b has no outgoing links (None or []),
		// p:c -> [p:b, p:c]. At depth >= 1 the reachable frontier is [p:b, p:c].
		let a = rid("p", "a");
		let b = rid("p", "b");
		let c = rid("p", "c");
		let bc = Value::from(vec![b.clone(), c.clone()]);

		for dead_end in [Value::None, Value::Null, Value::from(Vec::<Value>::new())] {
			let body = MapBody::new([
				(a.clone(), bc.clone()),
				(b.clone(), dead_end),
				(c.clone(), bc.clone()),
			]);

			assert_eq!(evaluate_recurse_default_with(&a, &body, fixed(1)).await.unwrap(), bc);
			assert_eq!(body.take_steps(), 1);

			assert_eq!(evaluate_recurse_default_with(&a, &body, fixed(2)).await.unwrap(), bc);
			assert_eq!(body.take_steps(), 2);

			assert_eq!(evaluate_recurse_default_with(&a, &body, fixed(3)).await.unwrap(), bc);
			assert_eq!(body.take_steps(), 3);

			// `{2..4}` reaches the fixed point at depth 2 == min_depth and stops early.
			assert_eq!(
				evaluate_recurse_default_with(&a, &body, range(2, Some(4))).await.unwrap(),
				bc
			);
			assert_eq!(body.take_steps(), 2);

			// Unbounded `{1..}` converges at depth 2 instead of hitting system_limit.
			assert_eq!(evaluate_recurse_default_with(&a, &body, range(1, None)).await.unwrap(), bc);
			assert_eq!(body.take_steps(), 2);
		}
	}

	#[tokio::test]
	async fn scalar_self_loop_counts_toward_depth_and_converges_when_unbounded() {
		// s:x -> s:x: `.{1}`, `.{2}`, `.{1..3}`, and `.{..}` all answer `s:x`.
		let x = rid("s", "x");
		let body = MapBody::new([(x.clone(), x.clone())]);

		assert_eq!(evaluate_recurse_default_with(&x, &body, fixed(1)).await.unwrap(), x);
		assert_eq!(body.take_steps(), 1);

		assert_eq!(evaluate_recurse_default_with(&x, &body, fixed(3)).await.unwrap(), x);
		assert_eq!(body.take_steps(), 3);

		assert_eq!(evaluate_recurse_default_with(&x, &body, range(1, Some(3))).await.unwrap(), x);
		assert_eq!(body.take_steps(), 1);

		assert_eq!(evaluate_recurse_default_with(&x, &body, range(1, None)).await.unwrap(), x);
		assert_eq!(body.take_steps(), 1);
	}

	#[tokio::test]
	async fn dead_end_sibling_beside_acyclic_deeper_branch_traverses_to_each_depth() {
		// n:a -> [n:b, n:c], n:b dead end, n:c -> [n:d], n:d -> [n:e], n:e dead end.
		let a = rid("n", "a");
		let b = rid("n", "b");
		let c = rid("n", "c");
		let d = rid("n", "d");
		let e = rid("n", "e");
		let body = MapBody::new([
			(a.clone(), Value::from(vec![b.clone(), c.clone()])),
			(c.clone(), Value::from(vec![d.clone()])),
			(d.clone(), Value::from(vec![e.clone()])),
		]);

		assert_eq!(
			evaluate_recurse_default_with(&a, &body, fixed(1)).await.unwrap(),
			Value::from(vec![b, c])
		);
		assert_eq!(
			evaluate_recurse_default_with(&a, &body, fixed(2)).await.unwrap(),
			Value::from(vec![d])
		);
		assert_eq!(
			evaluate_recurse_default_with(&a, &body, fixed(3)).await.unwrap(),
			Value::from(vec![e.clone()])
		);
		// Depth 4 hits a true dead end on all branches (`[]`).
		assert_eq!(
			evaluate_recurse_default_with(&a, &body, fixed(4)).await.unwrap(),
			Value::from(Vec::<Value>::new())
		);
		assert_eq!(
			evaluate_recurse_default_with(&a, &body, range(1, Some(4))).await.unwrap(),
			Value::from(vec![e.clone()])
		);
		assert_eq!(
			evaluate_recurse_default_with(&a, &body, range(1, None)).await.unwrap(),
			Value::from(vec![e])
		);
	}

	#[tokio::test]
	async fn non_record_fixed_point_still_raises_invalid_recursion_target() {
		let num = Value::from(42_i64);
		let body = MapBody::new([(num.clone(), num.clone())]);

		let err = evaluate_recurse_default_with(&num, &body, fixed(1))
			.await
			.expect_err("non-record target must fail even when next == current");
		let ControlFlow::Err(err) = err else {
			panic!("expected error, got {err}");
		};
		assert!(err.to_string().contains("Expected a record ID during recursive traversal"));
	}

	#[tokio::test]
	async fn multi_node_cycle_still_errors_on_unbounded_limit() {
		let a = rid("c", "1");
		let b = rid("c", "2");
		let body = MapBody::new([(a.clone(), b.clone()), (b.clone(), a.clone())]);

		let bounds = RecursionBounds {
			min: 1,
			max: None,
			system_limit: 8,
		};
		let err = evaluate_recurse_default_with(&a, &body, bounds)
			.await
			.expect_err("oscillating 2-cycle exceeds unbounded recursion limit");
		let ControlFlow::Err(err) = err else {
			panic!("expected error, got {err}");
		};
		assert!(err.to_string().contains("Exceeded the idiom recursion limit of 8."));
	}
}
