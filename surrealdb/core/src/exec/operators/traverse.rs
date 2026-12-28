//! The one loop every graph traversal runs: the recursion strategies of a recursive idiom
//! (`.{min..max}`) and the quantified and shortest-path steps of a GQL `MATCH`.
//!
//! A traversal composes four parts:
//!
//! - a [`Frontier`], the order entries are expanded in and how many at once;
//! - an [`Expander`], which answers what each entry of a batch reaches (a recursion body over a
//!   value, or an adjacency scan and the record fetches behind it);
//! - a [`Policy`], which reads each answer, pushes the entries it extends into, emits results as
//!   they become final, and builds the result of what is left once the frontier is spent;
//! - a [`Sink`], which receives what the policy emits and may refuse more, which ends the
//!   traversal.
//!
//! ```text
//! frontier ← policy.roots(start)                  (may emit: a zero-length path, an inclusive start)
//! while let Some(batch) = frontier.pop_batch():   (all entries of a batch share one depth)
//!     entries at depth >= cap are kept, not expanded
//!     answers ← expander.expand(batch)             (one answer per entry, in order)
//!     for (entry, answer) in batch:
//!         policy.on_answer(entry, answer) ──► next     emits ──► sink (false: stop)
//!     frontier.push(next, depth + 1)
//! policy.finish(kept)                             (may emit; or answer one value)
//! ```
//!
//! A batch is expanded whole before any answer is read, so an error the expander raises for one
//! entry is raised before the policy reads an answer of that batch.

pub(crate) mod arena;

use std::collections::VecDeque;

use crate::exec::{BoxFut, FlowResult};
use crate::val::Value;

/// Where emitted results go.
pub(crate) trait Sink: Send {
	/// Hand on `row`. `false` once nothing downstream wants another, which ends the traversal.
	fn emit(&mut self, row: Value) -> Emitted<'_>;
}

/// What a [`Sink`] answers for a row: at once when it took the row where it is, or later when
/// taking it waits on something downstream. Only the second allocates.
pub(crate) enum Emitted<'a> {
	Ready(FlowResult<bool>),
	Later(BoxFut<'a, FlowResult<bool>>),
}

impl Emitted<'_> {
	/// Whether the sink wants another row.
	pub(crate) async fn done(self) -> FlowResult<bool> {
		match self {
			Emitted::Ready(wants) => wants,
			Emitted::Later(wants) => wants.await,
		}
	}
}

/// Keeps every emitted result, in order. It never refuses one.
#[derive(Default)]
pub(crate) struct Gather(pub(crate) Vec<Value>);

impl Sink for Gather {
	fn emit(&mut self, row: Value) -> Emitted<'_> {
		self.0.push(row);
		Emitted::Ready(Ok(true))
	}
}

/// How a traversal ended.
pub(crate) enum Outcome {
	/// The policy answered one value.
	Value(Value),
	/// The result is what was emitted.
	Emitted,
	/// The sink refused a result.
	Stopped,
}

impl Outcome {
	/// The result of a traversal whose results were gathered by `gather`.
	pub(crate) fn gathered(self, gather: Gather) -> Value {
		match self {
			Outcome::Value(value) => value,
			// A gather refuses nothing, so a stopped traversal emitted all it had.
			Outcome::Emitted | Outcome::Stopped => Value::Array(gather.0.into()),
		}
	}
}

/// What the policy says after reading an answer.
pub(crate) enum Flow {
	Continue,
	/// End the traversal with this value.
	Return(Value),
	/// The sink refused a result: end the traversal.
	Stop,
}

/// The order entries are expanded in. Every batch it hands out holds entries of one depth.
pub(crate) trait Frontier<E>: Default + Send {
	/// Add `entries`, reached at `depth`, in the order they were reached.
	fn push(&mut self, entries: Vec<E>, depth: u32);
	/// The next entries to expand, with their depth.
	fn pop_batch(&mut self) -> Option<(Vec<E>, u32)>;
}

/// Breadth-first, a whole level per batch.
pub(crate) struct Levels<E> {
	next: Option<(Vec<E>, u32)>,
}

impl<E> Default for Levels<E> {
	fn default() -> Self {
		Self {
			next: None,
		}
	}
}

impl<E: Send> Frontier<E> for Levels<E> {
	fn push(&mut self, entries: Vec<E>, depth: u32) {
		if entries.is_empty() {
			return;
		}
		match &mut self.next {
			Some((level, d)) if *d == depth => level.extend(entries),
			_ => self.next = Some((entries, depth)),
		}
	}

	fn pop_batch(&mut self) -> Option<(Vec<E>, u32)> {
		self.next.take()
	}
}

/// Breadth-first, one entry per batch.
pub(crate) struct Fifo<E>(VecDeque<(E, u32)>);

impl<E> Default for Fifo<E> {
	fn default() -> Self {
		Self(VecDeque::new())
	}
}

impl<E: Send> Frontier<E> for Fifo<E> {
	fn push(&mut self, entries: Vec<E>, depth: u32) {
		self.0.extend(entries.into_iter().map(|e| (e, depth)));
	}

	fn pop_batch(&mut self) -> Option<(Vec<E>, u32)> {
		self.0.pop_front().map(|(e, d)| (vec![e], d))
	}
}

/// Depth-first, one entry per batch. Entries pushed together are popped in the order they were
/// reached, so the walk is a pre-order over the order each answer lists its hops in.
pub(crate) struct Lifo<E>(Vec<(E, u32)>);

impl<E> Default for Lifo<E> {
	fn default() -> Self {
		Self(Vec::new())
	}
}

impl<E: Send> Frontier<E> for Lifo<E> {
	fn push(&mut self, entries: Vec<E>, depth: u32) {
		self.0.extend(entries.into_iter().rev().map(|e| (e, depth)));
	}

	fn pop_batch(&mut self) -> Option<(Vec<E>, u32)> {
		self.0.pop().map(|(e, d)| (vec![e], d))
	}
}

/// An entry a [`BestFirst`] frontier orders: lower priorities are expanded first.
pub(crate) trait Prioritised {
	fn priority(&self) -> f64;
}

/// Cheapest first, one entry per batch: Dijkstra's order, or A*'s when the priority adds an
/// estimate of the cost still to come. Entries of equal priority are expanded in the order they
/// were pushed.
pub(crate) struct BestFirst<E> {
	heap: std::collections::BinaryHeap<Ranked<E>>,
	pushed: u64,
}

impl<E> Default for BestFirst<E> {
	fn default() -> Self {
		Self {
			heap: std::collections::BinaryHeap::new(),
			pushed: 0,
		}
	}
}

struct Ranked<E> {
	priority: f64,
	order: u64,
	depth: u32,
	entry: E,
}

impl<E> PartialEq for Ranked<E> {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other).is_eq()
	}
}

impl<E> Eq for Ranked<E> {}

impl<E> PartialOrd for Ranked<E> {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
		Some(self.cmp(other))
	}
}

impl<E> Ord for Ranked<E> {
	/// Reversed, so the max-heap pops the lowest priority, then the earliest push.
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		other.priority.total_cmp(&self.priority).then_with(|| other.order.cmp(&self.order))
	}
}

impl<E: Prioritised + Send> Frontier<E> for BestFirst<E> {
	fn push(&mut self, entries: Vec<E>, depth: u32) {
		for entry in entries {
			self.pushed += 1;
			self.heap.push(Ranked {
				priority: entry.priority(),
				order: self.pushed,
				depth,
				entry,
			});
		}
	}

	fn pop_batch(&mut self) -> Option<(Vec<E>, u32)> {
		self.heap.pop().map(|r| (vec![r.entry], r.depth))
	}
}

/// What answers the entries of a batch.
pub(crate) trait Expander<P: Policy>: Send {
	/// What each of `entries`, reached at `depth`, reaches: one answer per entry, in order.
	fn expand<'a>(
		&'a mut self,
		policy: &'a P,
		entries: Vec<&'a P::Entry>,
		depth: u32,
	) -> BoxFut<'a, FlowResult<Vec<P::Answer>>>;
}

/// How a traversal reads its answers and what it returns.
pub(crate) trait Policy: Send + Sync {
	/// What the policy keeps per entry it expands from.
	type Entry: Send + Sync;
	/// What the expander answers per entry.
	type Answer: Send;

	/// The entries of depth 0, after emitting what depth 0 holds. `None` when the sink refused.
	fn roots<'a>(
		&'a mut self,
		start: &'a Value,
		sink: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<Self::Entry>>>>;

	/// Called before the answers of a batch at `depth` are read.
	fn begin_batch(&mut self, depth: u32) {
		let _ = depth;
	}

	/// Read `answer`, what `entry` (at `depth`) reaches, pushing the entries of depth
	/// `depth + 1` onto `next`. Called once per entry, so the future is the policy's own type
	/// rather than a box.
	fn on_answer<'a>(
		&'a mut self,
		entry: Self::Entry,
		answer: Self::Answer,
		depth: u32,
		next: &'a mut Vec<Self::Entry>,
		sink: &'a mut dyn Sink,
	) -> impl std::future::Future<Output = FlowResult<Flow>> + Send + 'a;

	/// Called once every answer of a batch at `depth` is read, with the entries it pushed for
	/// depth `depth + 1`, which the policy may rewrite.
	fn end_batch(&mut self, depth: u32, next: &mut Vec<Self::Entry>) -> FlowResult<Flow> {
		let _ = (depth, next);
		Ok(Flow::Continue)
	}

	/// The result once the frontier is spent: `kept` holds the entries the cap kept from being
	/// expanded, with their depth.
	fn finish<'a>(
		self,
		kept: Vec<(Self::Entry, u32)>,
		sink: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a;
}

/// Run `policy` from `start` in the order of frontier `F`, expanding with `expander`, emitting
/// into `sink`. An entry at depth `cap` or deeper is not expanded.
pub(crate) async fn traverse<P: Policy, F: Frontier<P::Entry>>(
	start: &Value,
	expander: &mut impl Expander<P>,
	mut policy: P,
	cap: u32,
	sink: &mut dyn Sink,
) -> FlowResult<Outcome> {
	let mut frontier = F::default();
	match policy.roots(start, sink).await? {
		Some(roots) => frontier.push(roots, 0),
		None => return Ok(Outcome::Stopped),
	}

	let mut kept = Vec::new();
	while let Some((batch, depth)) = frontier.pop_batch() {
		if depth >= cap {
			kept.extend(batch.into_iter().map(|e| (e, depth)));
			continue;
		}
		let answers = {
			let entries = batch.iter().collect();
			expander.expand(&policy, entries, depth).await?
		};
		policy.begin_batch(depth);
		let mut next = Vec::new();
		for (entry, answer) in batch.into_iter().zip(answers) {
			match policy.on_answer(entry, answer, depth, &mut next, sink).await? {
				Flow::Continue => {}
				Flow::Return(value) => return Ok(Outcome::Value(value)),
				Flow::Stop => return Ok(Outcome::Stopped),
			}
		}
		match policy.end_batch(depth, &mut next)? {
			Flow::Continue => {}
			Flow::Return(value) => return Ok(Outcome::Value(value)),
			Flow::Stop => return Ok(Outcome::Stopped),
		}
		frontier.push(next, depth + 1);
	}

	policy.finish(kept, sink).await
}
