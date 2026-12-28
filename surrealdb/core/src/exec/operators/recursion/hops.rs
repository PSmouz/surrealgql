//! How the recursion strategies read a body's answers on the shared traversal loop
//! ([`crate::exec::operators::traverse`]).
//!
//! A body answers a value per node. [`hops`] reads it as the record ids it reaches; a
//! [`HopPolicy`] offers each to a [`Collector`] (what the strategy keeps and returns) and expands
//! from those its [`Admit`] rule lets through.

use std::collections::HashSet;

use surrealdb_types::ToSql;

use super::common::{DepthBody, RecursionBounds, is_recursion_target};
use crate::exec::operators::traverse::arena::{PathArena, PathRef};
use crate::exec::operators::traverse::{Expander, Flow, Outcome, Policy, Sink};
use crate::exec::parts::is_final;
use crate::exec::parts::recurse::value_hash;
use crate::exec::{BoxFut, FlowResult};
use crate::val::Value;

/// A policy whose entries each name the node a recursion body is evaluated over.
pub(crate) trait NodePolicy: Policy<Answer = Value> {
	fn node<'a>(&'a self, entry: &'a Self::Entry) -> &'a Value;
}

/// A recursion body evaluated over each batch of entries ([`DepthBody::eval_batch`]).
pub(crate) struct BodyExpander<'b, B: DepthBody>(pub(crate) &'b B);

impl<P: NodePolicy, B: DepthBody> Expander<P> for BodyExpander<'_, B> {
	fn expand<'a>(
		&'a mut self,
		policy: &'a P,
		entries: Vec<&'a P::Entry>,
		_depth: u32,
	) -> BoxFut<'a, FlowResult<Vec<Value>>> {
		self.0.eval_batch(entries.into_iter().map(|e| policy.node(e)).collect())
	}
}

/// One node an answer reaches, with its hash computed once.
pub(crate) struct Hop {
	pub(crate) value: Value,
	pub(crate) hash: u64,
	/// The elements the body's markers bound on the way to the node, as an object keyed by the
	/// markers' names: `Some` for the answer of a body that marks its lookups.
	pub(crate) marks: Option<Value>,
}

/// Whether a node reached at a depth is expanded from.
pub(crate) trait Admit: Send + Sync {
	/// Called before the hops of the level at `depth` are judged.
	fn begin_level(&mut self, depth: u32) {
		let _ = depth;
	}

	/// Whether `hop`, reached at `depth` along the path `from` ends, is expanded from.
	fn admit(&mut self, hop: &Hop, depth: u32, paths: &PathArena, from: Option<PathRef>) -> bool;
}

/// Every hop is expanded from.
pub(crate) struct Walk;

impl Admit for Walk {
	fn admit(&mut self, _: &Hop, _: u32, _: &PathArena, _: Option<PathRef>) -> bool {
		true
	}
}

/// A node is expanded from the first time it is reached, at any depth.
pub(crate) struct Visited(pub(crate) HashSet<u64>);

impl Admit for Visited {
	fn admit(&mut self, hop: &Hop, _: u32, _: &PathArena, _: Option<PathRef>) -> bool {
		self.0.insert(hop.hash)
	}
}

/// What a hop-reading strategy keeps and returns. What it pushes onto `out` is emitted, in order.
pub(crate) trait Collector: Send + Sync {
	type Entry: Send + Sync;

	fn roots(&mut self, start: &Value, out: &mut Vec<Value>) -> Vec<Self::Entry>;

	fn node<'a>(&'a self, entry: &'a Self::Entry) -> &'a Value;

	/// The path `entry` ends, for an [`Admit`] rule that reads paths.
	fn path(&self, entry: &Self::Entry) -> Option<PathRef> {
		let _ = entry;
		None
	}

	/// The arena the paths of [`Collector::path`] live in.
	fn arena(&self) -> &PathArena;

	/// `hop` was reached from `entry` at `depth`, before the admit rule judges it. `Some` ends
	/// the traversal with that value.
	fn on_hop(
		&mut self,
		entry: &Self::Entry,
		hop: &Hop,
		depth: u32,
		out: &mut Vec<Value>,
	) -> Option<Value> {
		let _ = (entry, hop, depth, out);
		None
	}

	/// The entry of depth `depth + 1` that expands from `hop`, reached from `entry`.
	fn extend(&mut self, entry: &Self::Entry, hop: Hop) -> Self::Entry;

	/// `entry`, at `depth`, reached no node.
	fn on_dead_end(&mut self, entry: Self::Entry, depth: u32, out: &mut Vec<Value>) {
		let _ = (entry, depth, out);
	}

	/// The result once the frontier is spent: `Some` answers that value, `None` the results
	/// emitted.
	fn finish(
		self,
		kept: Vec<(Self::Entry, u32)>,
		out: &mut Vec<Value>,
	) -> FlowResult<Option<Value>>;
}

/// A policy that reads each answer as the record ids it reaches (see [`hops`]), offers each to
/// the collector, and expands from those the admit rule lets through.
pub(crate) struct HopPolicy<C, A> {
	pub(crate) collector: C,
	pub(crate) admit: A,
}

/// Hand each of `out` to `sink`, in order. `false` once the sink refused one.
async fn drain(out: &mut Vec<Value>, sink: &mut dyn Sink) -> FlowResult<bool> {
	for row in out.drain(..) {
		if !sink.emit(row).done().await? {
			return Ok(false);
		}
	}
	Ok(true)
}

impl<C: Collector, A: Admit> Policy for HopPolicy<C, A> {
	type Entry = C::Entry;
	type Answer = Value;

	fn roots<'a>(
		&'a mut self,
		start: &'a Value,
		sink: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<Self::Entry>>>> {
		Box::pin(async move {
			let mut out = Vec::new();
			let roots = self.collector.roots(start, &mut out);
			Ok(drain(&mut out, sink).await?.then_some(roots))
		})
	}

	fn begin_batch(&mut self, depth: u32) {
		self.admit.begin_level(depth);
	}

	async fn on_answer<'a>(
		&'a mut self,
		entry: Self::Entry,
		answer: Value,
		depth: u32,
		next: &'a mut Vec<Self::Entry>,
		sink: &'a mut dyn Sink,
	) -> FlowResult<Flow> {
		let mut out = Vec::new();
		let mut reached = false;
		for hop in hops(answer, false) {
			let hop = hop?;
			reached = true;
			let found = self.collector.on_hop(&entry, &hop, depth + 1, &mut out);
			if !drain(&mut out, sink).await? {
				return Ok(Flow::Stop);
			}
			if let Some(value) = found {
				return Ok(Flow::Return(value));
			}
			let from = self.collector.path(&entry);
			if self.admit.admit(&hop, depth + 1, self.collector.arena(), from) {
				next.push(self.collector.extend(&entry, hop));
			}
		}
		if !reached {
			self.collector.on_dead_end(entry, depth, &mut out);
			if !drain(&mut out, sink).await? {
				return Ok(Flow::Stop);
			}
		}
		Ok(Flow::Continue)
	}

	fn finish<'a>(
		self,
		kept: Vec<(Self::Entry, u32)>,
		sink: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async move {
			let mut out = Vec::new();
			let value = self.collector.finish(kept, &mut out)?;
			if !drain(&mut out, sink).await? {
				return Ok(Outcome::Stopped);
			}
			Ok(match value {
				Some(value) => Outcome::Value(value),
				None => Outcome::Emitted,
			})
		})
	}
}

impl<C: Collector, A: Admit> NodePolicy for HopPolicy<C, A> {
	fn node<'a>(&'a self, entry: &'a Self::Entry) -> &'a Value {
		self.collector.node(entry)
	}
}

/// The nodes an answer reaches, in order: the elements of an array answer, or the answer
/// itself; nothing for `NONE` or `NULL`. A dead end (`NONE`, `NULL`, an empty array) among them
/// is skipped, and anything that is no record id (nor an array holding one) is an error when it
/// is reached, so the hops before it are read first.
///
/// The answer of a body that marks its lookups (`marked`) holds pairs `[node, marks]`, one per
/// hop: each pair is read as its node, carrying `marks`.
pub(crate) fn hops(answer: Value, marked: bool) -> impl Iterator<Item = FlowResult<Hop>> {
	let values = match answer {
		Value::Array(arr) => arr.0,
		Value::None | Value::Null => Vec::new(),
		other @ (Value::Bool(_)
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
		| Value::Closure(_)) => vec![other],
	};
	values
		.into_iter()
		.map(move |v| {
			if marked && let Value::Array(pair) = v {
				let mut pair = pair.0.into_iter();
				return (pair.next().unwrap_or(Value::None), pair.next());
			}
			(v, None)
		})
		.filter(|(v, _)| !is_final(v))
		.map(|(v, marks)| {
			if !is_recursion_target(&v) {
				return Err(crate::exec::Error::InvalidRecursionTarget {
					value: v.to_sql(),
				}
				.into());
			}
			let hash = value_hash(&v);
			Ok(Hop {
				value: v,
				hash,
				marks,
			})
		})
}

/// The error an unbounded recursion raises when the system limit stops it with nodes left to
/// expand.
pub(crate) fn limit_exceeded(bounds: RecursionBounds) -> crate::expr::ControlFlow {
	crate::exec::Error::IdiomRecursionLimitExceeded {
		limit: bounds.system_limit,
	}
	.into()
}
