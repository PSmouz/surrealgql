//! The recursion strategies behind the modifiers of a recursive idiom (`+until`, `+prune`,
//! `+limit`, `+ranks`, `+each`, `+weight`, `+heuristic`, `+budget`, `+acyclic`, `+simple`,
//! `+levels`), on the shared traversal loop.
//!
//! A recursion that names none of them runs the strategies of the sibling modules unchanged.
//! One that names any runs here, where the body is evaluated once per node.
//!
//! Every output is a function of one set of paths:
//!
//! ```text
//! paths     every path from the start within the depth bounds,
//!           admitted by the mode            (walk | +acyclic | +simple),
//!           ended by +until (a match), +prune or a +simple path closing on its start,
//!           cut off by +budget
//! answers   the paths that end at a match under +until, and every path that ends otherwise,
//!           of the minimum depth or more
//! selected  the answers +limit, +ranks and +each keep, shortest (or cheapest) first
//!
//! +path, +shortest   the selected paths
//! +collect           the nodes of the selected paths, from the minimum depth on, once each
//! +levels            each of those nodes at the least position it holds
//! ```
//!
//! `follow` is the one place a hop is judged (`End`), and `is_answer` the one place a path is.
//! The outputs only render what the cuts select.
//!
//! `+path` and `+shortest` list the paths on the traversal loop: Levels (breadth-first), or
//! BestFirst on cost once `+weight` is given, so the cuts meet the answers shortest first and
//! the search ends as soon as no cut can keep another. `+collect` and `+levels` list them the
//! same way when a cut selects paths or something they evaluate reads `$path`. Otherwise
//! their result depends only on the graph, so they discover it with each node expanded once
//! and derive the nodes from it ([`Ways`]): the walks in linear time, the `+acyclic` and
//! `+simple` paths listed in memory over the discovered graph.

use std::collections::{HashMap, HashSet};

use surrealdb_types::ToSql;

use super::common::{DepthBody, RecursionBounds, eval_buffered};
use super::hops::{hops, limit_exceeded};
use crate::exec::operators::traverse::arena::{PathArena, PathRef};
use crate::exec::operators::traverse::{
	BestFirst, Expander, Flow, Gather, Levels, Outcome, Policy, Prioritised, Sink, traverse,
};
use crate::exec::parts::recurse::value_hash;
use crate::exec::{BoxFut, FlowResult};
use crate::val::{Number, Value};

/// What a recursion returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Output {
	/// The nodes of the last depth reached (the default output).
	Last,
	/// Every node reached, once each; with `+until`, every node on a path to a match.
	Collect,
	/// Every path.
	Path,
	/// The nodes of each depth, each node at the first depth it is reached.
	Levels,
	/// The paths to a target, as one path when at most one can result.
	Shortest,
}

/// Which nodes a path may revisit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
	/// Nodes may repeat. On the default output a repeated frontier counts toward the depth.
	Walk,
	/// No node repeats within a path.
	Acyclic,
	/// No node repeats within a path, except that a path may close back on its start.
	Simple,
}

/// The values a hop expression is evaluated with.
pub(crate) struct HopVars {
	/// The node the step expanded from.
	pub(crate) from: Value,
	/// The node the step reached: the current document.
	pub(crate) next: Value,
	/// The nodes walked from the start up to `next`, when the expression reads `$path`.
	pub(crate) path: Option<Value>,
	/// The target of a single-target `+until`.
	pub(crate) target: Option<Value>,
	/// The elements the body's markers bound on this hop, keyed by name, when the body marks
	/// its lookups.
	pub(crate) marks: Option<Value>,
}

/// An expression a recursion evaluates per hop (`+until`, `+prune`, `+weight`, `+heuristic`).
pub(crate) trait HopExpr: Send + Sync {
	/// Whether the expression reads `$path`.
	fn reads_path(&self) -> bool;

	fn eval<'a>(&'a self, vars: HopVars) -> BoxFut<'a, FlowResult<Value>>;

	/// The expression's value for each of `vars`, in order: the hops one node's answer reaches.
	fn eval_batch<'a>(&'a self, vars: Vec<HopVars>) -> BoxFut<'a, FlowResult<Vec<Value>>> {
		Box::pin(async move {
			let mut answers = Vec::with_capacity(vars.len());
			for vars in vars {
				answers.push(self.eval(vars).await?);
			}
			Ok(answers)
		})
	}
}

/// A hop the mode admits, as [`Search::follow`] judges it.
struct Taken {
	slot: PathRef,
	marks: Option<Value>,
	/// A `+simple` path that closes on its start ends there.
	closes: bool,
	/// The node is already on the path of a listing nothing ends but the system limit.
	revisits: bool,
	end: End,
	step: f64,
}

impl Taken {
	/// The slot and marks a hop expression judges the hop by.
	fn hop(&self) -> (PathRef, Option<&Value>) {
		(self.slot, self.marks.as_ref())
	}
}

/// Where a path ends and what it is kept for.
#[derive(Clone)]
pub(crate) enum Until<'h> {
	/// The nodes a path ends at: one record, or several.
	Targets(Vec<Value>),
	/// Judged per node reached: `true` is a match, `false` is not, and any other value is a
	/// target the node is compared with.
	Condition(&'h dyn HopExpr),
}

/// The modifiers of a recursion that runs here.
#[derive(Clone)]
pub(crate) struct Modifiers<'h> {
	pub(crate) output: Output,
	pub(crate) mode: Option<Mode>,
	pub(crate) until: Option<Until<'h>>,
	pub(crate) prune: Option<&'h dyn HopExpr>,
	pub(crate) limit: Option<u64>,
	pub(crate) ranks: Option<u64>,
	pub(crate) each: bool,
	pub(crate) weight: Option<&'h dyn HopExpr>,
	pub(crate) heuristic: Option<&'h dyn HopExpr>,
	pub(crate) budget: Option<f64>,
	pub(crate) inclusive: bool,
	/// Whether the body's answer for a node may be kept and reused: the body is pure and reads
	/// nothing but the node.
	pub(crate) memo: bool,
	/// Whether the body and every hop expression answer alike each time they are evaluated for
	/// the same node, so a frontier seen twice proves the frontiers after it repeat.
	pub(crate) stable: bool,
	/// Whether the body reads `$path`: it is then evaluated with the path that reached the node.
	pub(crate) body_path: bool,
	/// Whether the body marks its lookups, and so answers `[node, marks]` pairs ([`hops`]).
	pub(crate) marks: bool,
}

/// Run the recursion `modifiers` describe from `start`.
pub(crate) async fn evaluate_recurse_search_with(
	start: &Value,
	body: &impl DepthBody,
	bounds: RecursionBounds,
	modifiers: Modifiers<'_>,
) -> FlowResult<Value> {
	let mut expander = NodeExpander {
		body,
		memo: (modifiers.memo && !modifiers.body_path).then(HashMap::new),
		path: modifiers.body_path,
	};
	if modifiers.output == Output::Last {
		let policy = LastWalk::new(bounds, &modifiers);
		let mut gather = Gather::default();
		let outcome =
			traverse::<_, Levels<_>>(start, &mut expander, policy, bounds.cap(), &mut gather)
				.await?;
		return Ok(outcome.gathered(gather));
	}

	let single = modifiers.output == Output::Shortest && single_result(&modifiers);
	// `+collect` and `+levels` derive their nodes from the graph when nothing they evaluate
	// reads `$path` and no cut selects paths; otherwise they read them off the listed paths.
	let reads_path = modifiers.body_path
		|| [modifiers.prune, modifiers.weight, modifiers.heuristic]
			.into_iter()
			.flatten()
			.any(|e| e.reads_path())
		|| matches!(&modifiers.until, Some(Until::Condition(c)) if c.reads_path());
	let cut = modifiers.limit.is_some() || modifiers.ranks.is_some() || modifiers.each;
	// The graph expands each node once, so it stands for the paths only when the body and every
	// hop expression answer alike each time they meet the same hop.
	let discover = matches!(modifiers.output, Output::Collect | Output::Levels)
		&& !reads_path
		&& !cut
		&& modifiers.stable;
	let weighted = modifiers.weight.is_some() && !discover;
	// A listing of walks that nothing ends but the system limit: no depth bound, no cut, no
	// budget, and every hop judged the same on every path and on every visit.
	let endless = !discover
		&& bounds.max.is_none()
		&& matches!(modifiers.mode, None | Some(Mode::Walk))
		&& !cut
		&& modifiers.output != Output::Shortest
		&& modifiers.budget.is_none()
		&& !reads_path
		&& modifiers.stable;
	let policy = Search::new(bounds, modifiers, discover, endless);
	let mut gather = Gather::default();
	// A listing visits the entries at the depth cap itself, in frontier order, so the cuts meet
	// a cheap path at the cap before a dearer one short of it.
	let cap = if discover {
		bounds.cap()
	} else {
		bounds.cap().saturating_add(1)
	};
	let outcome = if weighted {
		traverse::<_, BestFirst<_>>(start, &mut expander, policy, cap, &mut gather).await?
	} else {
		traverse::<_, Levels<_>>(start, &mut expander, policy, cap, &mut gather).await?
	};
	let value = outcome.gathered(gather);
	if !single {
		return Ok(value);
	}
	// One path at most: the path itself, or NONE.
	Ok(if let Value::Array(paths) = value {
		paths.0.into_iter().next().unwrap_or(Value::None)
	} else {
		value
	})
}

/// Whether a `+shortest` recursion can keep at most one path.
fn single_result(modifiers: &Modifiers<'_>) -> bool {
	!modifiers.each && modifiers.ranks.is_none() && modifiers.limit.is_none_or(|n| n <= 1)
}

// ─── Expansion ──────────────────────────────────────────────────────────────

/// A policy whose entries name a node and may end where they are.
pub(crate) trait NodeEntries: Policy<Answer = Value> {
	fn node<'a>(&'a self, entry: &'a Self::Entry) -> &'a Value;
	/// Whether `entry` is not expanded: its answer is never read.
	fn ends(&self, entry: &Self::Entry) -> bool;
	/// The nodes the path of `entry` walked from the start, for a body that reads `$path`.
	fn walk(&self, entry: &Self::Entry) -> Value;
}

/// The body evaluated once per node that does not end, a batch at a time, reusing an earlier
/// answer for the same node when the body allows it.
struct NodeExpander<'b, B: DepthBody> {
	body: &'b B,
	memo: Option<HashMap<u64, Value>>,
	/// Whether the body reads `$path`.
	path: bool,
}

impl<P: NodeEntries, B: DepthBody> Expander<P> for NodeExpander<'_, B> {
	fn expand<'a>(
		&'a mut self,
		policy: &'a P,
		entries: Vec<&'a P::Entry>,
		_depth: u32,
	) -> BoxFut<'a, FlowResult<Vec<Value>>> {
		Box::pin(async move {
			let mut answers: Vec<Option<Value>> = Vec::with_capacity(entries.len());
			let mut pending = Vec::new();
			for (i, entry) in entries.iter().enumerate() {
				if policy.ends(entry) {
					answers.push(Some(Value::None));
					continue;
				}
				let node = policy.node(entry);
				let cached = self.memo.as_ref().and_then(|m| m.get(&value_hash(node)));
				match cached {
					Some(answer) => answers.push(Some(answer.clone())),
					None => {
						answers.push(None);
						pending.push(i);
					}
				}
			}
			let body = self.body;
			let evaluated = if self.path {
				eval_buffered(
					pending
						.iter()
						.map(|&i| {
							body.eval_on_path(policy.node(entries[i]), policy.walk(entries[i]))
						})
						.collect(),
				)
				.await?
			} else {
				body.eval_batch(pending.iter().map(|&i| policy.node(entries[i])).collect()).await?
			};
			for (i, answer) in pending.into_iter().zip(evaluated) {
				if let Some(memo) = &mut self.memo {
					memo.insert(value_hash(policy.node(entries[i])), answer.clone());
				}
				answers[i] = Some(answer);
			}
			Ok(answers.into_iter().map(|a| a.unwrap_or(Value::None)).collect())
		})
	}
}

// ─── Hop expressions ────────────────────────────────────────────────────────

/// A modifier's per-hop value as a cost: a finite number of zero or more.
fn as_cost(modifier: &'static str, value: &Value) -> FlowResult<f64> {
	let cost = if let Value::Number(n) = value {
		n.to_float()
	} else {
		f64::NAN
	};
	if cost.is_finite() && cost >= 0.0 {
		Ok(cost)
	} else {
		Err(crate::exec::Error::InvalidRecursionModifier {
			modifier,
			expected: "a number of zero or more",
			value: value.to_sql(),
		}
		.into())
	}
}

/// Whether `node` matches `until`, given the value its condition evaluated to (if any).
fn matches_value(node: &Value, judged: &Value) -> bool {
	if let Value::Bool(b) = judged {
		return *b;
	}
	if let Value::Array(targets) = judged {
		return targets.iter().any(|t| t == node);
	}
	judged == node
}

// ─── Cuts ───────────────────────────────────────────────────────────────────

/// What the cuts say about a result.
enum Cut {
	Keep,
	/// Keep it, and keep nothing after it.
	KeepLast,
	Drop,
	/// Drop it, and keep nothing after it.
	Done,
}

/// `+limit`, `+ranks` and `+each` over results that arrive shortest (or cheapest) first.
struct Cuts {
	limit: Option<u64>,
	ranks: Option<u64>,
	each: bool,
	/// The number of distinct targets when they are known up front, so `+each` can tell when
	/// every one is served: a scope is keyed by its target's hash, so a target named twice is
	/// one scope.
	targets: Option<usize>,
	/// Per scope (a target under `+each`, else one): results kept, ranks opened, last length.
	scopes: HashMap<u64, (u64, u64, f64)>,
	/// Scopes that keep no more.
	full: HashSet<u64>,
}

impl Cuts {
	fn new(modifiers: &Modifiers<'_>, default_limit: Option<u64>) -> Self {
		Self {
			limit: modifiers.limit.or(if modifiers.ranks.is_none() {
				default_limit
			} else {
				None
			}),
			ranks: modifiers.ranks,
			each: modifiers.each,
			targets: match &modifiers.until {
				Some(Until::Targets(t)) => {
					Some(t.iter().map(value_hash).collect::<HashSet<_>>().len())
				}
				_ => None,
			},
			scopes: HashMap::new(),
			full: HashSet::new(),
		}
	}

	fn any(&self) -> bool {
		self.limit.is_some() || self.ranks.is_some()
	}

	/// Judge a result that ends at a node hashed `end`, of length (or cost) `len`.
	fn judge(&mut self, end: u64, len: f64) -> Cut {
		let scope = if self.each {
			end
		} else {
			0
		};
		if self.full.contains(&scope) {
			return if self.all_full() {
				Cut::Done
			} else {
				Cut::Drop
			};
		}
		let (kept, ranks, last) = self.scopes.entry(scope).or_insert((0, 0, f64::NAN));
		// A new rank opens when the length differs from the last one kept.
		let opens = *last != len;
		if let Some(max) = self.ranks
			&& opens && *ranks >= max
		{
			self.full.insert(scope);
			return if self.all_full() {
				Cut::Done
			} else {
				Cut::Drop
			};
		}
		// Reached only by a scope that keeps nothing at all: `+limit=0`.
		if let Some(max) = self.limit
			&& *kept >= max
		{
			self.full.insert(scope);
			return if self.all_full() {
				Cut::Done
			} else {
				Cut::Drop
			};
		}
		if opens {
			*ranks += 1;
			*last = len;
		}
		*kept += 1;
		if let Some(max) = self.limit
			&& *kept >= max
		{
			self.full.insert(scope);
			return if self.all_full() {
				Cut::KeepLast
			} else {
				Cut::Keep
			};
		}
		Cut::Keep
	}

	/// Whether no scope can keep another result.
	fn all_full(&self) -> bool {
		if !self.each {
			return self.full.contains(&0);
		}
		self.targets.is_some_and(|n| self.full.len() >= n)
	}
}

/// How often a node may be expanded from, so a cut search stays small: from at most `limit`
/// paths, or across at most `ranks` distinct lengths, counted apart for each depth below `floor`
/// and together from `floor` on.
///
/// While the window starts at depth one (`floor` is 0) these caps never drop a result the cuts
/// would keep, as long as either a cap admits one path or one length, or a path may revisit any
/// node. A shortest path never revisits a node, and every prefix of one is a shortest path to
/// its tip. Under `+acyclic` or `+simple` the first paths to reach a node may each hold a node
/// every continuation from it needs, so a cap above one could fill with paths that cannot go on.
///
/// A window that starts at depth `min > 1` sets `floor` to `min`, and is capped only where a path
/// may revisit any node. A walk into the window is then a walk over the pairs of a node and its
/// depth up to `min`, and the caps hold for those pairs as they do for nodes at depth one. They
/// also keep a cycle that costs nothing from being taken more than once per depth, which would
/// otherwise hold every costlier path back until the recursion limit.
///
/// Under `+heuristic` the estimate is evaluated per hop and may differ between two paths to one
/// node, so the first path to reach a node need not be the cheapest. Each node then admits one
/// path or one length, and a later path while it is cheaper than every earlier one (`reopen`),
/// which keeps the search exact for any estimate that never overstates the cost left.
struct ExtendCaps {
	limit: Option<u64>,
	ranks: Option<u64>,
	floor: u32,
	reopen: bool,
	seen: HashMap<(u64, u32), (u64, u64, f64)>,
}

impl ExtendCaps {
	fn admit(&mut self, node: u64, depth: u32, len: f64) -> bool {
		let key = (node, depth.min(self.floor));
		let (count, ranks, last) = self.seen.entry(key).or_insert((0, 0, f64::NAN));
		if self.reopen {
			// `last` is the least length admitted. A tie is a further path only for `+ranks`.
			if last.is_nan() || len < *last || (self.ranks.is_some() && len == *last) {
				*last = len;
				return true;
			}
			return false;
		}
		if let Some(max) = self.ranks {
			if *last == len {
				return true;
			}
			if *ranks >= max {
				return false;
			}
			*ranks += 1;
			*last = len;
			return true;
		}
		if let Some(max) = self.limit {
			if *count >= max {
				return false;
			}
			*count += 1;
		}
		true
	}
}

// ─── Search: the paths, and what each output makes of them ──────────────────

/// How a path ends at its last hop. `follow` decides it, and nothing else reads `+until`,
/// `+prune` or the closing of a `+simple` path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
	/// It continues.
	Open,
	/// It reached a `+until` match.
	Match,
	/// `+prune` stops it, or a `+simple` path closed on its start.
	Stop,
}

pub(crate) struct Entry {
	path: PathRef,
	/// The hops of the path.
	depth: u32,
	cost: f64,
	priority: f64,
	end: End,
}

impl Prioritised for Entry {
	fn priority(&self) -> f64 {
		self.priority
	}
}

/// What the search does with the paths it walks.
enum Run {
	/// List them: every path is its own entry, and the answer paths go to the output.
	Paths(Render),
	/// Discover the graph the paths run over, each node expanded once, and derive the output
	/// from the graph when the walk ends (see [`Graph`]).
	Discover(Graph),
}

/// What an output makes of the answer paths the cuts select.
enum Render {
	/// `+path`, `+shortest`: each path.
	Paths,
	/// `+collect`: the nodes of the paths at a position of `lo` or more, once each, nearest
	/// first: by the least length the search reaches a node at from position `lo` on, then in
	/// the order first kept.
	Nodes {
		at: HashMap<u64, (usize, Value)>,
		least: HashMap<u64, f64>,
	},
	/// `+levels`: each node at the least position it holds on a path, by position.
	Levels {
		at: HashMap<u64, (u32, usize, Value)>,
	},
}

struct Search<'h> {
	bounds: RecursionBounds,
	m: Modifiers<'h>,
	arena: PathArena,
	cuts: Cuts,
	caps: Option<ExtendCaps>,
	run: Run,
	/// The least position a node of a path is part of the `+collect` or `+levels` output at:
	/// the minimum depth, and never the start. `+inclusive` adds the start apart, as the first
	/// node of `+collect` and the level of `+levels` before every other, whatever the bounds.
	lo: u32,
	/// The single target, for `$target`.
	target: Option<Value>,
	/// Whether the listing is of walks only the system limit ends. A hop that continues onto a
	/// node already on its path then repeats forever, so the limit is certain to be reached.
	endless: bool,
}

impl<'h> Search<'h> {
	fn new(bounds: RecursionBounds, m: Modifiers<'h>, discover: bool, endless: bool) -> Self {
		let default_limit = (m.output == Output::Shortest).then_some(1);
		let cuts = Cuts::new(&m, default_limit);
		let one = match cuts.ranks {
			Some(ranks) => ranks == 1,
			None => cuts.limit == Some(1),
		};
		let repeats = matches!(m.mode, None | Some(Mode::Walk));
		let capped = if bounds.min <= 1 {
			one || repeats
		} else {
			repeats
		} && (m.heuristic.is_none() || one);
		let caps = (m.until.is_some() && cuts.any() && capped).then(|| ExtendCaps {
			limit: cuts.limit,
			ranks: cuts.ranks,
			floor: if bounds.min > 1 {
				bounds.min
			} else {
				0
			},
			reopen: m.heuristic.is_some(),
			seen: HashMap::new(),
		});
		let target = match &m.until {
			Some(Until::Targets(t)) if t.len() == 1 => Some(t[0].clone()),
			_ => None,
		};
		let run = if discover {
			Run::Discover(Graph::default())
		} else {
			Run::Paths(match m.output {
				Output::Collect => Render::Nodes {
					at: HashMap::new(),
					least: HashMap::new(),
				},
				Output::Levels => Render::Levels {
					at: HashMap::new(),
				},
				Output::Path | Output::Shortest | Output::Last => Render::Paths,
			})
		};
		let lo = bounds.min.max(1);
		Self {
			bounds,
			m,
			arena: PathArena::default(),
			cuts,
			caps,
			run,
			lo,
			target,
			endless,
		}
	}

	/// The length a cut compares: the cost when weighted, else the depth.
	fn length(&self, entry: &Entry, depth: u32) -> f64 {
		if self.m.weight.is_some() {
			entry.cost
		} else {
			f64::from(depth)
		}
	}

	/// Whether a path of `depth` hops that ends with `end` is an answer: it ends at a match when
	/// there is a `+until`, wherever it ends when there is none, and never short of the minimum
	/// depth. An `Open` path ends when it reaches no further node or the depth cap.
	fn is_answer(&self, end: End, depth: u32) -> bool {
		depth >= self.bounds.min
			&& match end {
				End::Match => true,
				End::Stop | End::Open => self.m.until.is_none(),
			}
	}

	/// Offer the answer path `entry` to the cuts, and give the output what it keeps of it.
	/// `false` once no more can be kept.
	async fn answer(&mut self, entry: &Entry, depth: u32, sink: &mut dyn Sink) -> FlowResult<bool> {
		let end = value_hash(self.arena.node(entry.path));
		let len = self.length(entry, depth);
		if matches!(self.run, Run::Paths(Render::Paths)) && depth == 0 && !self.m.inclusive {
			// The path holds no node to return.
			return Ok(true);
		}
		let more = match self.cuts.judge(end, len) {
			Cut::Keep => true,
			Cut::KeepLast => false,
			Cut::Drop => return Ok(true),
			Cut::Done => return Ok(false),
		};
		let Run::Paths(render) = &mut self.run else {
			unreachable!("a discovering search lists no paths")
		};
		match render {
			Render::Paths => {
				let path = self.arena.materialise(entry.path, self.m.inclusive);
				if !sink.emit(Value::Array(path.into())).done().await? {
					return Ok(false);
				}
			}
			Render::Nodes {
				at,
				..
			} => {
				let nodes = self.arena.materialise(entry.path, true);
				for node in nodes.into_iter().skip(self.lo as usize) {
					let seq = at.len();
					at.entry(value_hash(&node)).or_insert((seq, node));
				}
			}
			Render::Levels {
				at,
			} => {
				let nodes = self.arena.materialise(entry.path, true);
				for (position, node) in nodes.into_iter().enumerate().skip(self.lo as usize) {
					let position = position as u32;
					let seq = at.len();
					let slot = at.entry(value_hash(&node)).or_insert((position, seq, node));
					if position < slot.0 {
						slot.0 = position;
					}
				}
			}
		}
		Ok(more)
	}

	/// Visit `entry` at `depth`: give an answer path to the output, and say whether the entry
	/// is expanded. `None` once no more results can be kept.
	async fn visit(
		&mut self,
		entry: &Entry,
		depth: u32,
		sink: &mut dyn Sink,
	) -> FlowResult<Option<bool>> {
		if let Run::Discover(graph) = &mut self.run {
			let node = graph.id(self.arena.node(entry.path));
			graph.visit(node);
			return Ok(Some(entry.end == End::Open && graph.claim(node)));
		}
		if depth >= self.lo
			&& let Run::Paths(Render::Nodes {
				least,
				..
			}) = &mut self.run
		{
			let len = if self.m.weight.is_some() {
				entry.cost
			} else {
				f64::from(depth)
			};
			let at = least.entry(value_hash(self.arena.node(entry.path))).or_insert(len);
			*at = at.min(len);
		}
		let capped = depth >= self.bounds.cap();
		if entry.end != End::Open || capped {
			// Unbounded recursion stopped at the system limit with the path still open: hard
			// error (see `RecursionBounds`).
			if entry.end == End::Open && self.bounds.errors_on_limit() {
				return Err(limit_exceeded(self.bounds));
			}
			if self.is_answer(entry.end, depth) && !self.answer(entry, depth, sink).await? {
				return Ok(None);
			}
			return Ok(Some(false));
		}
		let hash = value_hash(self.arena.node(entry.path));
		let len = self.length(entry, depth);
		let open = match &mut self.caps {
			Some(caps) => caps.admit(hash, depth, len),
			None => true,
		};
		Ok(Some(open))
	}

	/// A path that reached no further node at `depth`: it ends there.
	async fn dead_end(
		&mut self,
		entry: &Entry,
		depth: u32,
		sink: &mut dyn Sink,
	) -> FlowResult<bool> {
		if matches!(self.run, Run::Discover(_)) || !self.is_answer(End::Open, depth) {
			return Ok(true);
		}
		self.answer(entry, depth, sink).await
	}

	fn vars(
		&self,
		from: PathRef,
		slot: PathRef,
		marks: Option<&Value>,
		reads_path: bool,
	) -> HopVars {
		HopVars {
			from: self.arena.node(from).clone(),
			next: self.arena.node(slot).clone(),
			path: reads_path.then(|| Value::Array(self.arena.materialise(slot, true).into())),
			target: self.target.clone(),
			marks: marks.cloned(),
		}
	}

	/// Follow every hop of `answer` from `entry`, pushing what is admitted onto `next`.
	/// `false` when no hop was followed. A discovering search records every hop in the graph
	/// and leaves the mode and the budget to the derivation.
	///
	/// Each modifier judges the hops of the answer as one batch, in this order: `+weight` every
	/// hop the mode admits, the `+until` condition every hop, `+prune` every hop still open, and
	/// `+heuristic` every hop the budget keeps.
	async fn follow(
		&mut self,
		entry: &Entry,
		answer: Value,
		next: &mut Vec<Entry>,
	) -> FlowResult<bool> {
		let discover = matches!(self.run, Run::Discover(_));
		let root = self.arena.root_of(entry.path);
		let mut taken = Vec::new();
		for hop in hops(answer, self.m.marks) {
			let hop = hop?;
			let mut closes = false;
			if !discover {
				match self.m.mode {
					Some(Mode::Acyclic) => {
						if self.arena.contains(entry.path, &hop.value) {
							continue;
						}
					}
					Some(Mode::Simple) => {
						if *self.arena.node(root) == hop.value {
							closes = true;
						} else if self.arena.contains(entry.path, &hop.value) {
							continue;
						}
					}
					Some(Mode::Walk) | None => {}
				}
			}
			let revisits = self.endless && self.arena.contains(entry.path, &hop.value);
			taken.push(Taken {
				slot: self.arena.extend(entry.path, hop.value),
				marks: hop.marks,
				closes,
				revisits,
				end: End::Open,
				step: 0.0,
			});
		}
		if taken.is_empty() {
			return Ok(false);
		}

		if let Some(weight) = self.m.weight {
			let hops: Vec<_> = taken.iter().map(Taken::hop).collect();
			let costs = self.judge(weight, entry.path, &hops).await?;
			for (hop, cost) in taken.iter_mut().zip(costs) {
				hop.step = as_cost("weight", &cost)?;
			}
		}
		match &self.m.until {
			Some(Until::Targets(targets)) => {
				for hop in &mut taken {
					if targets.contains(self.arena.node(hop.slot)) {
						hop.end = End::Match;
					}
				}
			}
			Some(Until::Condition(cond)) => {
				let hops: Vec<_> = taken.iter().map(Taken::hop).collect();
				let answers = self.judge(*cond, entry.path, &hops).await?;
				for (hop, answer) in taken.iter_mut().zip(answers) {
					if matches_value(self.arena.node(hop.slot), &answer) {
						hop.end = End::Match;
					}
				}
			}
			None => {}
		}
		for hop in &mut taken {
			if hop.end == End::Open && hop.closes {
				hop.end = End::Stop;
			}
		}
		if let Some(prune) = self.m.prune {
			let open: Vec<usize> =
				(0..taken.len()).filter(|at| taken[*at].end == End::Open).collect();
			let hops: Vec<_> = open.iter().map(|at| taken[*at].hop()).collect();
			let answers = self.judge(prune, entry.path, &hops).await?;
			for (at, answer) in open.into_iter().zip(answers) {
				if matches!(answer, Value::Bool(true)) {
					taken[at].end = End::Stop;
				}
			}
		}

		let mut kept = Vec::with_capacity(taken.len());
		for hop in taken {
			if hop.revisits && hop.end == End::Open {
				return Err(limit_exceeded(self.bounds));
			}
			let cost = entry.cost + hop.step;
			if let Run::Discover(graph) = &mut self.run {
				let from = graph.id(self.arena.node(entry.path));
				let to = graph.id(self.arena.node(hop.slot));
				graph.out[from as usize].get_or_insert_with(Vec::new).push(Edge {
					to,
					end: hop.end,
					cost: hop.step,
				});
			} else if self.m.budget.is_some_and(|budget| cost > budget) {
				continue;
			}
			kept.push((hop, cost));
		}
		let mut estimates = vec![0.0; kept.len()];
		if !discover && let Some(heuristic) = self.m.heuristic {
			let hops: Vec<_> = kept.iter().map(|(hop, _)| hop.hop()).collect();
			let answers = self.judge(heuristic, entry.path, &hops).await?;
			for (estimate, answer) in estimates.iter_mut().zip(answers) {
				*estimate = as_cost("heuristic", &answer)?;
			}
		}
		let followed = !kept.is_empty();
		for ((hop, cost), estimate) in kept.into_iter().zip(estimates) {
			next.push(Entry {
				path: hop.slot,
				depth: entry.depth + 1,
				cost,
				priority: cost + estimate,
				end: hop.end,
			});
		}
		Ok(followed)
	}

	/// The value of `expr` for each of `hops`, a slot and its marks, from the path at `from`, as
	/// one batch.
	async fn judge(
		&self,
		expr: &dyn HopExpr,
		from: PathRef,
		hops: &[(PathRef, Option<&Value>)],
	) -> FlowResult<Vec<Value>> {
		if hops.is_empty() {
			return Ok(Vec::new());
		}
		let reads_path = expr.reads_path();
		let vars = hops.iter().map(|(slot, marks)| self.vars(from, *slot, *marks, reads_path));
		expr.eval_batch(vars.collect()).await
	}

	/// The value of an output that renders once the listing ends, rather than path by path.
	fn rendered(&mut self) -> Option<Value> {
		match &mut self.run {
			Run::Paths(Render::Levels {
				at,
			}) => Some(levels_value(std::mem::take(at), self.bounds)),
			Run::Paths(Render::Nodes {
				at,
				least,
			}) => {
				let mut nodes: Vec<(f64, usize, Value)> = std::mem::take(at)
					.into_iter()
					.map(|(hash, (seq, node))| {
						(least.get(&hash).copied().unwrap_or(f64::INFINITY), seq, node)
					})
					.collect();
				nodes.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
				Some(Value::Array(nodes.into_iter().map(|(_, _, n)| n).collect::<Vec<_>>().into()))
			}
			Run::Paths(Render::Paths) | Run::Discover(_) => None,
		}
	}

	/// End the listing once no cut can keep another answer.
	fn stop(&mut self) -> Flow {
		match self.rendered() {
			Some(value) => Flow::Return(value),
			None => Flow::Stop,
		}
	}

	/// The output of a discovering search, derived from the graph it discovered.
	fn derive(&self, graph: &Graph) -> FlowResult<Value> {
		let ways = Ways {
			graph,
			bounds: self.bounds,
			lo: self.lo,
			until: self.m.until.is_some(),
			weighted: self.m.weight.is_some(),
			budget: self.m.budget.unwrap_or(f64::INFINITY),
			mode: self.m.mode,
		};
		if self.m.output == Output::Levels {
			let mut levels = ways.levels();
			if self.m.inclusive {
				// The start is the level before every other, and in no level after it.
				for level in &mut levels {
					level.retain(|&n| n != 0);
				}
				if levels.is_empty() {
					levels.push(Vec::new());
				}
				levels[0].insert(0, 0);
			}
			return Ok(Value::Array(
				levels
					.into_iter()
					.filter(|level| !level.is_empty())
					.map(|level| {
						Value::Array(
							level
								.into_iter()
								.map(|n| graph.nodes[n as usize].clone())
								.collect::<Vec<_>>()
								.into(),
						)
					})
					.collect::<Vec<_>>()
					.into(),
			));
		}
		let mut kept = ways.collect()?;
		// Nearest first, as a listing finds them: by the least length a node is reached at,
		// then in the order the nodes were first visited. The start comes first under
		// `+inclusive`.
		let mut least = ways.reach(ways.limit()).any;
		if self.m.inclusive {
			kept[0] = true;
			least[0] = 0.0;
		}
		let mut nodes: Vec<(usize, u32)> = graph
			.order
			.iter()
			.enumerate()
			.filter(|&(_, &n)| kept[n as usize])
			.map(|(seq, &n)| (seq, n))
			.collect();
		nodes.sort_by(|a, b| {
			least[a.1 as usize].total_cmp(&least[b.1 as usize]).then(a.0.cmp(&b.0))
		});
		Ok(Value::Array(
			nodes
				.into_iter()
				.map(|(_, n)| graph.nodes[n as usize].clone())
				.collect::<Vec<_>>()
				.into(),
		))
	}
}

impl NodeEntries for Search<'_> {
	fn node<'a>(&'a self, entry: &'a Entry) -> &'a Value {
		self.arena.node(entry.path)
	}

	fn walk(&self, entry: &Entry) -> Value {
		Value::Array(self.arena.materialise(entry.path, true).into())
	}

	fn ends(&self, entry: &Entry) -> bool {
		if entry.end != End::Open {
			return true;
		}
		match &self.run {
			Run::Discover(graph) => graph.claimed(self.arena.node(entry.path)),
			Run::Paths(_) => entry.depth >= self.bounds.cap(),
		}
	}
}

impl Policy for Search<'_> {
	type Entry = Entry;
	type Answer = Value;

	fn roots<'a>(
		&'a mut self,
		start: &'a Value,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<Entry>>>> {
		let path = self.arena.root(start.clone());
		match &mut self.run {
			Run::Discover(graph) => {
				graph.id(start);
			}
			Run::Paths(Render::Nodes {
				at,
				least,
			}) if self.m.inclusive => {
				let hash = value_hash(start);
				at.insert(hash, (0, start.clone()));
				least.insert(hash, 0.0);
			}
			Run::Paths(Render::Levels {
				at,
			}) if self.m.inclusive => {
				at.insert(value_hash(start), (0, 0, start.clone()));
			}
			Run::Paths(_) => {}
		}
		Box::pin(async move {
			Ok(Some(vec![Entry {
				path,
				depth: 0,
				cost: 0.0,
				priority: 0.0,
				end: End::Open,
			}]))
		})
	}

	async fn on_answer<'a>(
		&'a mut self,
		entry: Entry,
		answer: Value,
		depth: u32,
		next: &'a mut Vec<Entry>,
		sink: &'a mut dyn Sink,
	) -> FlowResult<Flow> {
		let expand = match self.visit(&entry, depth, sink).await? {
			None => return Ok(self.stop()),
			Some(expand) => expand,
		};
		if !expand {
			return Ok(Flow::Continue);
		}
		if !self.follow(&entry, answer, next).await? && !self.dead_end(&entry, depth, sink).await? {
			return Ok(self.stop());
		}
		Ok(Flow::Continue)
	}

	fn finish<'a>(
		mut self,
		kept: Vec<(Entry, u32)>,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async move {
			if let Run::Discover(graph) = &mut self.run {
				// The entries the depth cap kept are reached, and expand no further.
				let mut open = false;
				for (entry, _) in &kept {
					let node = graph.id(self.arena.node(entry.path));
					graph.visit(node);
					open |= entry.end == End::Open && !graph.claimed_id(node);
				}
				if self.bounds.errors_on_limit() && open {
					return Err(limit_exceeded(self.bounds));
				}
				let Run::Discover(graph) =
					std::mem::replace(&mut self.run, Run::Paths(Render::Paths))
				else {
					unreachable!()
				};
				return Ok(Outcome::Value(self.derive(&graph)?));
			}
			// A listing visits the entries at its depth cap as they leave the frontier, so the
			// loop keeps none.
			debug_assert!(kept.is_empty());
			Ok(match self.rendered() {
				Some(value) => Outcome::Value(value),
				None => Outcome::Emitted,
			})
		})
	}
}

/// The `+levels` output from each node's least position, the positions past the maximum depth
/// left out.
fn levels_value(at: HashMap<u64, (u32, usize, Value)>, bounds: RecursionBounds) -> Value {
	let mut nodes: Vec<(u32, usize, Value)> = at.into_values().collect();
	nodes.sort_by_key(|(position, seq, _)| (*position, *seq));
	let mut levels: Vec<Value> = Vec::new();
	let mut current: Option<u32> = None;
	let mut level = Vec::new();
	for (position, _, node) in nodes {
		if bounds.max.is_some_and(|max| position > max) {
			break;
		}
		if current.is_some_and(|c| c != position) {
			levels.push(Value::Array(std::mem::take(&mut level).into()));
		}
		current = Some(position);
		level.push(node);
	}
	if !level.is_empty() {
		levels.push(Value::Array(level.into()));
	}
	Value::Array(levels.into())
}

// ─── Graph: collect and levels without listing paths ────────────────────────

/// A hop of the discovered graph: where it leads, how a path ends there, and its weight.
#[derive(Clone, Copy, Debug)]
struct Edge {
	to: u32,
	end: End,
	cost: f64,
}

/// The graph the paths of a recursion run over, discovered by expanding each node once.
///
/// Every hop expression is judged on the hop alone (`$from`, `$next`, `$target`, the markers) when
/// a search discovers: nothing it evaluates reads `$path`, so a hop ends the same way and weighs
/// the same on every path that takes it, and the answer paths are fixed by the graph, the bounds
/// and the mode. [`Ways`] derives the output from it.
#[derive(Default)]
struct Graph {
	ids: HashMap<u64, u32>,
	nodes: Vec<Value>,
	/// The hops of each node expanded; `None` for a node never expanded.
	out: Vec<Option<Vec<Edge>>>,
	/// Nodes claimed for expansion.
	claims: Vec<bool>,
	/// Nodes in the order first visited.
	order: Vec<u32>,
	visited: Vec<bool>,
}

impl Graph {
	fn id(&mut self, node: &Value) -> u32 {
		let hash = value_hash(node);
		if let Some(&id) = self.ids.get(&hash) {
			return id;
		}
		let id = self.nodes.len() as u32;
		self.ids.insert(hash, id);
		self.nodes.push(node.clone());
		self.out.push(None);
		self.claims.push(false);
		self.visited.push(false);
		id
	}

	fn visit(&mut self, node: u32) {
		if !std::mem::replace(&mut self.visited[node as usize], true) {
			self.order.push(node);
		}
	}

	/// Claim `node` for expansion: `true` the first time.
	fn claim(&mut self, node: u32) -> bool {
		!std::mem::replace(&mut self.claims[node as usize], true)
	}

	fn claimed_id(&self, node: u32) -> bool {
		self.claims[node as usize]
	}

	fn claimed(&self, node: &Value) -> bool {
		self.ids.get(&value_hash(node)).is_some_and(|&id| self.claims[id as usize])
	}

	fn edges(&self, node: u32) -> &[Edge] {
		self.out[node as usize].as_deref().unwrap_or(&[])
	}
}

/// A length a path is measured by, ordered for a heap.
#[derive(Clone, Copy, PartialEq)]
struct Len(f64);

impl Eq for Len {}

impl PartialOrd for Len {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Len {
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		self.0.total_cmp(&other.0)
	}
}

/// The least lengths [`Ways::reach`] finds per node: of any arrival, of a continuing one, and
/// whether one is a match.
struct Reach {
	any: Vec<f64>,
	open: Vec<f64>,
	matched: Vec<bool>,
}

/// The answer paths over a discovered graph, as `+collect` and `+levels` read them.
///
/// A path is measured by its hops, or by its weight under `+weight`; `limit` is the depth cap
/// or the `+budget`. A node is collected when it holds a position of `lo` or more on an answer
/// path: one that ends at a match within the limit under `+until`, and any path otherwise.
struct Ways<'g> {
	graph: &'g Graph,
	bounds: RecursionBounds,
	lo: u32,
	until: bool,
	weighted: bool,
	budget: f64,
	mode: Option<Mode>,
}

impl Ways<'_> {
	fn count(&self) -> usize {
		self.graph.nodes.len()
	}

	fn step(&self, edge: &Edge) -> f64 {
		if self.weighted {
			edge.cost
		} else {
			1.0
		}
	}

	/// The length a path may reach: the budget under `+weight`, else the depth cap of a bounded
	/// recursion. An unbounded walk has no cap: the set of nodes on its paths is reached at a
	/// finite length.
	fn limit(&self) -> f64 {
		if self.weighted {
			self.budget
		} else {
			self.bounds.max.map_or(f64::INFINITY, f64::from)
		}
	}

	/// The nodes `+collect` returns.
	fn collect(&self) -> FlowResult<Vec<bool>> {
		// Without a target and from position one on, the least length that reaches a node is a
		// simple path's, so the walks reach the nodes the modes do, the start aside. Paths with
		// a depth cap and a budget at once are listed, as the shortest walk to a node and the
		// cheapest may differ.
		let listed = match self.mode {
			Some(Mode::Acyclic | Mode::Simple) => self.until || self.lo > 1,
			Some(Mode::Walk) | None => false,
		} || (self.weighted && self.bounds.max.is_some());
		if !listed {
			let mut kept = self.walks(self.limit());
			if self.mode == Some(Mode::Acyclic) && self.lo > 0 {
				// An acyclic path never returns to its start.
				kept[0] = false;
			}
			return Ok(kept);
		}
		// The nodes on any walk to a match are a superset: once they are all kept, no further
		// path can add one.
		let bound = self.walks(f64::INFINITY);
		self.paths(&bound, &self.onward())
	}

	/// The least lengths the walks reach each node at, from position `lo` on, within `limit` and
	/// the depth cap.
	///
	/// A walk is a sequence of hops in which every node but the last continues (`Open`). Below
	/// position `lo` a node is told apart by its position, as no output holds it there; from
	/// `lo` on only the least length matters.
	fn reach(&self, limit: f64) -> Reach {
		let n = self.count();
		let lo = self.lo;
		let mut reach = Reach {
			any: vec![f64::INFINITY; n],
			open: vec![f64::INFINITY; n],
			matched: vec![false; n],
		};
		if lo == 0 {
			reach.any[0] = 0.0;
			reach.open[0] = 0.0;
		}
		// The least length of each state a continuing arrival reaches: a node and its position up
		// to `lo`. Under `+weight` with a depth cap the state holds the whole position, as a
		// cheaper arrival with more hops may not reach as far as a costlier one.
		let exact = self.weighted && self.bounds.max.is_some();
		let mut best: HashMap<(u32, u32), f64> = HashMap::new();
		let mut heap = std::collections::BinaryHeap::new();
		best.insert((0, 0), 0.0);
		heap.push(std::cmp::Reverse((Len(0.0), 0u32, 0u32, 0u32)));
		while let Some(std::cmp::Reverse((Len(len), node, layer, position))) = heap.pop() {
			if best.get(&(node, layer)).is_some_and(|&b| b < len) {
				continue;
			}
			if self.bounds.max.is_some_and(|max| position >= max) {
				continue;
			}
			for edge in self.graph.edges(node) {
				let next = len + self.step(edge);
				if next > limit {
					continue;
				}
				let to = edge.to as usize;
				let position = position.saturating_add(1);
				if position >= lo {
					reach.any[to] = reach.any[to].min(next);
					if edge.end == End::Match {
						reach.matched[to] = true;
					}
				}
				if edge.end != End::Open {
					continue;
				}
				let layer = if exact {
					position
				} else {
					position.min(lo)
				};
				let b = best.entry((edge.to, layer)).or_insert(f64::INFINITY);
				if next < *b {
					*b = next;
					if position >= lo {
						reach.open[to] = reach.open[to].min(next);
					}
					heap.push(std::cmp::Reverse((Len(next), edge.to, layer, position)));
				}
			}
		}
		reach
	}

	/// The nodes at a position of `lo` or more on some walk that is an answer within `limit`:
	/// every node a walk reaches without `+until`; under it, a node reached at a match, or one
	/// that continues where the least length to it and on to a match fits the limit.
	fn walks(&self, limit: f64) -> Vec<bool> {
		let reach = self.reach(limit);
		if !self.until {
			return reach.any.iter().map(|l| l.is_finite()).collect();
		}
		let onward = self.onward();
		(0..self.count())
			.map(|node| {
				let through = reach.open[node] + onward[node];
				reach.matched[node] || (through.is_finite() && through <= limit)
			})
			.collect()
	}

	/// The least length from each node, continuing, on to a hop that matches.
	fn onward(&self) -> Vec<f64> {
		let n = self.count();
		let mut into: Vec<Vec<(u32, f64)>> = vec![Vec::new(); n];
		let mut dist = vec![f64::INFINITY; n];
		let mut heap = std::collections::BinaryHeap::new();
		for from in 0..n as u32 {
			for edge in self.graph.edges(from) {
				match edge.end {
					End::Match => {
						let d = self.step(edge);
						if d < dist[from as usize] {
							dist[from as usize] = d;
						}
					}
					End::Open => into[edge.to as usize].push((from, self.step(edge))),
					End::Stop => {}
				}
			}
		}
		for (node, &d) in dist.iter().enumerate() {
			if d.is_finite() {
				heap.push(std::cmp::Reverse((Len(d), node as u32)));
			}
		}
		while let Some(std::cmp::Reverse((Len(d), node))) = heap.pop() {
			if d > dist[node as usize] {
				continue;
			}
			for &(from, step) in &into[node as usize] {
				let next = d + step;
				if next < dist[from as usize] {
					dist[from as usize] = next;
					heap.push(std::cmp::Reverse((Len(next), from)));
				}
			}
		}
		dist
	}

	/// The nodes at a position of `lo` or more on some answer path under the mode, by listing
	/// the paths depth first. Under `+until` a path only continues into a node `onward` finds a
	/// match from, and the listing ends once every node `bound` keeps is kept.
	fn paths(&self, bound: &[bool], onward: &[f64]) -> FlowResult<Vec<bool>> {
		let n = self.count();
		let target = bound.iter().filter(|&&b| b).count();
		let mut kept = vec![false; n];
		let mut found = 0;
		let cap = self.bounds.cap();
		let mut on_path = vec![false; n];
		// The path: each node with the index of the next hop to try from it, and the length so
		// far.
		let mut path: Vec<(u32, usize, f64)> = vec![(0, 0, 0.0)];
		on_path[0] = true;
		if !self.until && self.lo == 0 {
			// Every path holds the start at position zero, the start alone included.
			kept[0] = true;
			if bound[0] {
				found += 1;
			}
		}
		let keep =
			|kept: &mut Vec<bool>, found: &mut usize, nodes: &[(u32, usize, f64)], last: u32| {
				let positions = nodes.iter().map(|(node, _, _)| *node).chain(std::iter::once(last));
				for (position, node) in positions.enumerate() {
					if position as u32 >= self.lo && !kept[node as usize] {
						kept[node as usize] = true;
						if bound[node as usize] {
							*found += 1;
						}
					}
				}
			};
		while let Some(&(node, next, len)) = path.last() {
			if found >= target {
				break;
			}
			let edges = self.graph.edges(node);
			let Some(edge) = edges.get(next) else {
				// Every hop from `node` is tried.
				let (node, _, _) = path.pop().expect("the path holds the node");
				on_path[node as usize] = false;
				continue;
			};
			path.last_mut().expect("the path holds the node").1 += 1;
			let depth = path.len() as u32;
			if depth > cap {
				continue;
			}
			let mut end = edge.end;
			match self.mode {
				Some(Mode::Acyclic) if on_path[edge.to as usize] => continue,
				// A path that closes on its start ends there, a match staying a match.
				Some(Mode::Simple) if edge.to == 0 => {
					end = match end {
						End::Open => End::Stop,
						closed @ (End::Match | End::Stop) => closed,
					};
				}
				Some(Mode::Simple) if on_path[edge.to as usize] => continue,
				_ => {}
			}
			let total = len + self.step(edge);
			if self.weighted && total > self.budget {
				continue;
			}
			if self.until
				&& (end == End::Stop
					|| (end == End::Open && onward[edge.to as usize].is_infinite()))
			{
				continue;
			}
			let at_cap = depth == cap;
			let answer = depth >= self.bounds.min
				&& match end {
					End::Match => true,
					End::Stop => !self.until,
					// An open path is part of an answer when nothing targets it; one cut off
					// at the depth cap of an unbounded recursion is the system limit.
					End::Open => !self.until,
				};
			if end == End::Open && at_cap && self.bounds.errors_on_limit() {
				return Err(limit_exceeded(self.bounds));
			}
			if answer {
				keep(&mut kept, &mut found, &path, edge.to);
			}
			if end == End::Open && !at_cap {
				on_path[edge.to as usize] = true;
				path.push((edge.to, 0, total));
			}
		}
		Ok(kept)
	}

	/// The nodes of `+levels` by position: each node at the least position of `lo` or more it
	/// is reached at, up to the maximum depth.
	fn levels(&self) -> Vec<Vec<u32>> {
		let reach = self.reach(self.limit());
		let mut levels: Vec<Vec<u32>> = Vec::new();
		for &node in &self.graph.order {
			let at = reach.any[node as usize];
			if !at.is_finite() {
				continue;
			}
			let at = at as usize;
			if levels.len() <= at {
				levels.resize_with(at + 1, Vec::new);
			}
			levels[at].push(node);
		}
		levels
	}
}

// ─── LastWalk: the default output ───────────────────────────────────────────

pub(crate) struct LastEntry {
	node: Value,
	/// `+prune` stopped it: it is part of its depth's frontier but expands no further.
	stopped: bool,
}

/// The default output with modifiers: the frontier of the last depth, evaluated per node, as
/// a set. Without `+walk` a frontier equal to the one before it is a fixed point, as without
/// modifiers: once the minimum depth is reached the walk answers it. With `+walk` a repeated
/// frontier counts toward the depth: the frontiers repeat from then on, so the frontier at the last
/// depth is read off the cycle.
struct LastWalk<'h> {
	bounds: RecursionBounds,
	walk: bool,
	/// Whether a `+walk` frontier seen twice is read as a cycle. Without it every depth is
	/// evaluated, since an effectful body or `+prune` may answer a repeated frontier differently.
	cycles: bool,
	prune: Option<&'h dyn HopExpr>,
	/// Whether the body answers `[node, marks]` pairs.
	marks: bool,
	/// The frontier of each depth, and whether every answer that formed it was a single value.
	history: Vec<(Vec<Value>, bool)>,
	/// The depth each distinct frontier was first seen at.
	seen: HashMap<u64, u32>,
	/// Within the batch being read: the nodes pushed, and whether every answer was single.
	level: HashSet<u64>,
	single: bool,
}

impl<'h> LastWalk<'h> {
	fn new(bounds: RecursionBounds, m: &Modifiers<'h>) -> Self {
		Self {
			bounds,
			walk: m.mode == Some(Mode::Walk),
			cycles: m.stable,
			prune: m.prune,
			marks: m.marks,
			history: Vec::new(),
			seen: HashMap::new(),
			level: HashSet::new(),
			single: true,
		}
	}

	/// The frontier of `depth` as a value: the node itself when the frontier is one node every
	/// answer gave as a single value, else an array.
	fn value_at(&self, depth: usize) -> Value {
		let (nodes, single) = &self.history[depth];
		if *single && nodes.len() == 1 {
			nodes[0].clone()
		} else {
			Value::Array(nodes.clone().into())
		}
	}

	/// The state a frontier hands the rest of the walk: its entries in order, whether each is
	/// stopped, and whether it prints as a single value. Two frontiers alike in all three expand
	/// alike and print alike, so a repeat of one is a cycle; the order is part of it because a
	/// frontier is an array, and the node that reaches a hop first decides its `+prune`.
	fn fingerprint(entries: &[LastEntry], single: bool) -> u64 {
		let mut state = Vec::with_capacity(entries.len() * 2 + 1);
		for e in entries {
			state.push(Value::Number(Number::Int(value_hash(&e.node) as i64)));
			state.push(Value::Bool(e.stopped));
		}
		state.push(Value::Bool(single));
		value_hash(&Value::Array(state.into()))
	}

	/// The result once the walk ends without reaching a further depth after `depth`.
	fn settle(&self, depth: u32) -> Value {
		if depth >= self.bounds.min {
			self.value_at(depth as usize)
		} else if self.history[depth as usize].1 {
			Value::None
		} else {
			Value::Array(Vec::<Value>::new().into())
		}
	}
}

impl NodeEntries for LastWalk<'_> {
	fn node<'a>(&'a self, entry: &'a LastEntry) -> &'a Value {
		&entry.node
	}

	/// A frontier holds nodes, not paths: the body of the default output reads no `$path`.
	fn walk(&self, _: &LastEntry) -> Value {
		Value::None
	}

	fn ends(&self, entry: &LastEntry) -> bool {
		entry.stopped
	}
}

impl Policy for LastWalk<'_> {
	type Entry = LastEntry;
	type Answer = Value;

	fn roots<'a>(
		&'a mut self,
		start: &'a Value,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<LastEntry>>>> {
		let root = LastEntry {
			node: start.clone(),
			stopped: false,
		};
		self.seen.insert(Self::fingerprint(std::slice::from_ref(&root), true), 0);
		self.history.push((vec![start.clone()], true));
		Box::pin(async move { Ok(Some(vec![root])) })
	}

	fn begin_batch(&mut self, _: u32) {
		self.level.clear();
		self.single = true;
	}

	async fn on_answer<'a>(
		&'a mut self,
		entry: LastEntry,
		answer: Value,
		_: u32,
		next: &'a mut Vec<LastEntry>,
		_: &'a mut dyn Sink,
	) -> FlowResult<Flow> {
		if entry.stopped {
			return Ok(Flow::Continue);
		}
		if matches!(answer, Value::Array(_)) {
			self.single = false;
		}
		for hop in hops(answer, self.marks) {
			let hop = hop?;
			if !self.level.insert(hop.hash) {
				continue;
			}
			let stopped = match &self.prune {
				Some(prune) => matches!(
					prune
						.eval(HopVars {
							from: entry.node.clone(),
							next: hop.value.clone(),
							path: None,
							target: None,
							marks: hop.marks,
						})
						.await?,
					Value::Bool(true)
				),
				None => false,
			};
			next.push(LastEntry {
				node: hop.value,
				stopped,
			});
		}
		Ok(Flow::Continue)
	}

	fn end_batch(&mut self, depth: u32, next: &mut Vec<LastEntry>) -> FlowResult<Flow> {
		let reached = depth + 1;
		if next.is_empty() {
			// A dead end: the walk completed `depth` steps.
			return Ok(Flow::Return(self.settle(depth)));
		}
		let nodes: Vec<Value> = next.iter().map(|e| e.node.clone()).collect();
		if self.walk && !self.cycles {
			self.history.push((nodes, self.single));
			return Ok(Flow::Continue);
		}
		let print = Self::fingerprint(next, self.single);
		let previous = self.seen.get(&print).copied();
		self.history.push((nodes, self.single));
		// The latest depth each frontier was reached at: `+walk` answers at its first repeat, so
		// for it this is the first depth too.
		self.seen.insert(print, reached);

		let Some(first) = previous else {
			return Ok(Flow::Continue);
		};
		if !self.walk {
			// Without `+walk`, a frontier equal to the one before it is a fixed point once the
			// minimum depth is reached, as without modifiers: the walk answers it. Below the
			// minimum the walk steps on.
			if first == depth && reached >= self.bounds.min {
				return Ok(Flow::Return(self.value_at(reached as usize)));
			}
			return Ok(Flow::Continue);
		}
		// From `first` on, the frontiers repeat every `period` depths.
		let period = reached - first;
		let last = match self.bounds.max {
			Some(max) => max.min(self.bounds.system_limit),
			None if period == 1 => reached.max(self.bounds.min),
			None => {
				return Err(crate::exec::Error::RecursionCycleWithoutResult {
					period,
					depth: first,
				}
				.into());
			}
		};
		if last < self.bounds.min {
			return Ok(Flow::Return(Value::None));
		}
		let at = first + (last - first) % period;
		Ok(Flow::Return(self.value_at(at as usize)))
	}

	fn finish<'a>(
		self,
		kept: Vec<(LastEntry, u32)>,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async move {
			let depth = kept.first().map(|(_, d)| *d).unwrap_or(0);
			// Exhausted depth limit without resolving
			if self.bounds.errors_on_limit() && depth >= self.bounds.system_limit {
				return Err(limit_exceeded(self.bounds));
			}
			Ok(Outcome::Value(self.settle((self.history.len() - 1) as u32)))
		})
	}
}

#[cfg(test)]
mod oracle {
	//! The search against a reference that lists every path and derives each output from the
	//! answer paths, on random small graphs. The reference states the model; the search may
	//! reach the same results any way it likes.

	use super::*;
	use crate::val::{RecordId, RecordIdKey, TableName};

	const SYSTEM_LIMIT: u32 = 256;

	/// `+each` with a target named twice is served once that target is: the scopes are keyed by
	/// target, so the count the cuts wait for is of distinct targets.
	#[test]
	fn each_counts_a_repeated_target_once() {
		let modifiers = Modifiers {
			output: Output::Path,
			mode: Some(Mode::Walk),
			until: Some(Until::Targets(vec![rid(1), rid(1)])),
			prune: None,
			limit: Some(1),
			ranks: None,
			each: true,
			weight: None,
			heuristic: None,
			budget: None,
			inclusive: false,
			memo: false,
			stable: false,
			body_path: false,
			marks: false,
		};
		let mut cuts = Cuts::new(&modifiers, None);
		assert!(matches!(cuts.judge(value_hash(&rid(1)), 2.0), Cut::KeepLast));
		assert!(matches!(cuts.judge(value_hash(&rid(1)), 3.0), Cut::Done));
	}

	fn rid(i: u32) -> Value {
		Value::RecordId(RecordId {
			table: TableName::new("n".to_string()),
			key: RecordIdKey::from(i.to_string()),
		})
	}

	/// A deterministic generator.
	struct Rng(u64);

	impl Rng {
		fn next(&mut self) -> u64 {
			self.0 ^= self.0 << 13;
			self.0 ^= self.0 >> 7;
			self.0 ^= self.0 << 17;
			self.0
		}

		fn below(&mut self, n: u64) -> u64 {
			self.next() % n
		}

		fn chance(&mut self, percent: u64) -> bool {
			self.below(100) < percent
		}

		fn subset(&mut self, n: u32, percent: u64) -> Vec<bool> {
			(0..n).map(|_| self.chance(percent)).collect()
		}
	}

	struct G {
		out: Vec<Vec<u32>>,
		cost: HashMap<(u32, u32), f64>,
		ids: HashMap<u64, u32>,
	}

	impl G {
		fn idx(&self, v: &Value) -> u32 {
			self.ids[&value_hash(v)]
		}
	}

	struct Body<'g>(&'g G);

	impl DepthBody for Body<'_> {
		fn eval<'a>(&'a self, value: &'a Value) -> BoxFut<'a, FlowResult<Value>> {
			let i = self.0.idx(value);
			let out: Vec<Value> = self.0.out[i as usize].iter().map(|&j| rid(j)).collect();
			Box::pin(async move { Ok(Value::Array(out.into())) })
		}
	}

	/// `true` when the node a hop reaches is in the set.
	struct Member<'g> {
		g: &'g G,
		set: Vec<bool>,
		reads_path: bool,
	}

	impl HopExpr for Member<'_> {
		fn reads_path(&self) -> bool {
			self.reads_path
		}

		fn eval<'a>(&'a self, vars: HopVars) -> BoxFut<'a, FlowResult<Value>> {
			let hit = self.set[self.g.idx(&vars.next) as usize];
			Box::pin(async move { Ok(Value::Bool(hit)) })
		}
	}

	/// The weight of the hop.
	struct Weight<'g> {
		g: &'g G,
		reads_path: bool,
	}

	impl HopExpr for Weight<'_> {
		fn reads_path(&self) -> bool {
			self.reads_path
		}

		fn eval<'a>(&'a self, vars: HopVars) -> BoxFut<'a, FlowResult<Value>> {
			let cost = self.g.cost[&(self.g.idx(&vars.from), self.g.idx(&vars.next))];
			Box::pin(async move { Ok(Value::Number(Number::Int(cost as i64))) })
		}
	}

	#[derive(Debug, Clone)]
	struct Case {
		n: u32,
		out: Vec<Vec<u32>>,
		cost: HashMap<(u32, u32), f64>,
		min: u32,
		max: Option<u32>,
		inclusive: bool,
		mode: Option<Mode>,
		output: Output,
		until: Option<Vec<bool>>,
		/// `+until` as a condition rather than as target records.
		until_condition: bool,
		prune: Option<Vec<bool>>,
		weighted: bool,
		budget: Option<f64>,
		ranks: Option<u64>,
		each: bool,
		/// Every hop expression claims to read `$path`, so `+collect` and `+levels` list paths.
		reads_path: bool,
	}

	impl Case {
		fn generate(rng: &mut Rng) -> Option<Case> {
			let n = 3 + rng.below(4) as u32;
			let mut out = vec![Vec::new(); n as usize];
			let mut cost = HashMap::new();
			for (i, hops) in out.iter_mut().enumerate() {
				for j in 0..n {
					if rng.chance(35) {
						hops.push(j);
						cost.insert((i as u32, j), rng.below(4) as f64);
					}
				}
			}
			let output = match rng.below(4) {
				0 => Output::Collect,
				1 => Output::Levels,
				2 => Output::Path,
				_ => Output::Shortest,
			};
			let mut case = Case {
				n,
				out,
				cost,
				min: rng.below(3) as u32,
				max: rng.chance(50).then(|| 1 + rng.below(4) as u32),
				inclusive: rng.chance(30),
				mode: match rng.below(3) {
					0 => None,
					1 => Some(Mode::Acyclic),
					_ => Some(Mode::Simple),
				},
				output,
				until: rng.chance(60).then(|| rng.subset(n, 30)),
				until_condition: rng.chance(50),
				prune: rng.chance(30).then(|| rng.subset(n, 25)),
				weighted: rng.chance(30),
				budget: None,
				ranks: rng.chance(30).then(|| 1 + rng.below(2)),
				each: rng.chance(20),
				reads_path: rng.chance(30),
			};
			if case.weighted && rng.chance(50) {
				case.budget = Some(rng.below(7) as f64);
			}
			if case.max.is_some_and(|max| max < case.min) {
				return None;
			}
			// The combinations the parser admits.
			match case.output {
				Output::Levels => {
					case.until = None;
					case.mode = None;
					case.weighted = false;
					case.budget = None;
					case.ranks = None;
					case.each = false;
				}
				Output::Collect | Output::Path => {
					if case.until.is_none() {
						case.ranks = None;
						case.each = false;
					}
				}
				Output::Shortest => {
					case.until.get_or_insert_with(|| vec![false; n as usize]);
				}
				Output::Last => unreachable!(),
			}
			let bounded = case.max.is_some() || case.mode.is_some();
			// A listing of walks with no cap ends only where the cuts stop it.
			let lists = matches!(case.output, Output::Path | Output::Shortest)
				|| case.reads_path
				|| case.ranks.is_some()
				|| case.each;
			if lists && !bounded {
				return None;
			}
			// The reference lists every walk of an unbounded one; keep that listing small.
			if !bounded && case.n > 3 {
				return None;
			}
			Some(case)
		}

		fn graph(&self) -> G {
			G {
				out: self.out.clone(),
				cost: self.cost.clone(),
				ids: (0..self.n).map(|i| (value_hash(&rid(i)), i)).collect(),
			}
		}

		fn lo(&self) -> u32 {
			self.min.max(1)
		}

		/// Every answer path, from the start, with its length.
		fn answers(&self) -> Vec<(Vec<u32>, f64)> {
			// An unbounded walk is listed far enough for every node set to settle: a walk that
			// reaches a node at a position of `lo` or more has a prefix of `lo` hops, from whose
			// end the node is within `n - 1` more, and a match within `n` after that.
			let cap = self.max.unwrap_or(if self.mode.is_some() {
				SYSTEM_LIMIT
			} else {
				self.lo() + 2 * self.n
			});
			let mut answers = Vec::new();
			let mut path = vec![0u32];
			if !self.extend(&mut path, 0.0, cap, &mut answers) {
				self.end(&path, 0.0, End::Open, &mut answers);
			}
			answers
		}

		fn end(&self, path: &[u32], cost: f64, end: End, answers: &mut Vec<(Vec<u32>, f64)>) {
			let depth = path.len() as u32 - 1;
			let answer = depth >= self.min
				&& match end {
					End::Match => true,
					End::Stop | End::Open => self.until.is_none(),
				};
			if answer {
				let len = if self.weighted {
					cost
				} else {
					f64::from(depth)
				};
				answers.push((path.to_vec(), len));
			}
		}

		/// Extend `path` by every admitted hop. `false` when none is admitted.
		fn extend(
			&self,
			path: &mut Vec<u32>,
			cost: f64,
			cap: u32,
			answers: &mut Vec<(Vec<u32>, f64)>,
		) -> bool {
			let last = *path.last().expect("a path holds its start");
			let mut any = false;
			for &next in &self.out[last as usize] {
				let mut closes = false;
				match self.mode {
					Some(Mode::Acyclic) if path.contains(&next) => continue,
					Some(Mode::Simple) if next == 0 => closes = true,
					Some(Mode::Simple) if path.contains(&next) => continue,
					_ => {}
				}
				let step = if self.weighted {
					self.cost[&(last, next)]
				} else {
					0.0
				};
				let total = cost + step;
				let mut end = End::Open;
				if self.until.as_ref().is_some_and(|u| u[next as usize]) {
					end = End::Match;
				} else if closes || self.prune.as_ref().is_some_and(|p| p[next as usize]) {
					end = End::Stop;
				}
				if self.budget.is_some_and(|b| total > b) {
					continue;
				}
				any = true;
				path.push(next);
				let depth = path.len() as u32 - 1;
				if end != End::Open || depth == cap || !self.extend(path, total, cap, answers) {
					self.end(path, total, end, answers);
				}
				path.pop();
			}
			any
		}

		/// The answer paths the cuts select.
		fn selected(&self) -> Vec<(Vec<u32>, f64)> {
			let mut answers = self.answers();
			let ranks = match (self.output, self.ranks) {
				(_, Some(r)) => r,
				(Output::Shortest, None) => 1,
				_ => return answers,
			};
			answers.sort_by(|a, b| a.1.total_cmp(&b.1));
			let mut lengths: HashMap<u32, Vec<f64>> = HashMap::new();
			answers
				.into_iter()
				.filter(|(path, len)| {
					let scope = if self.each {
						*path.last().expect("a path holds its start")
					} else {
						u32::MAX
					};
					let seen = lengths.entry(scope).or_default();
					if seen.contains(len) {
						return true;
					}
					if (seen.len() as u64) < ranks {
						seen.push(*len);
						return true;
					}
					false
				})
				.collect()
		}

		async fn run(&self, g: &G) -> FlowResult<Value> {
			let member = |set: &Vec<bool>| Member {
				g,
				set: set.clone(),
				reads_path: self.reads_path,
			};
			let until_expr = self.until.as_ref().map(member);
			let prune_expr = self.prune.as_ref().map(member);
			let weight_expr = Weight {
				g,
				reads_path: self.reads_path,
			};
			let until = match (&self.until, &until_expr) {
				(Some(set), _) if !self.until_condition && !self.reads_path => Some(
					Until::Targets((0..self.n).filter(|&i| set[i as usize]).map(rid).collect()),
				),
				(Some(_), Some(expr)) => Some(Until::Condition(expr as &dyn HopExpr)),
				_ => None,
			};
			let modifiers = Modifiers {
				output: self.output,
				mode: self.mode,
				until,
				prune: prune_expr.as_ref().map(|e| e as &dyn HopExpr),
				limit: None,
				ranks: self.ranks,
				each: self.each,
				weight: self.weighted.then_some(&weight_expr as &dyn HopExpr),
				heuristic: None,
				budget: self.budget,
				inclusive: self.inclusive,
				memo: true,
				stable: true,
				body_path: false,
				marks: false,
			};
			let bounds = RecursionBounds {
				min: self.min,
				max: self.max,
				system_limit: SYSTEM_LIMIT,
			};
			evaluate_recurse_search_with(&rid(0), &Body(g), bounds, modifiers).await
		}

		/// What the reference says the output is, normalised for comparison.
		fn expected(&self) -> Vec<Vec<u32>> {
			let selected = self.selected();
			let lo = self.lo() as usize;
			match self.output {
				Output::Collect => {
					let mut nodes: Vec<u32> =
						selected.iter().flat_map(|(p, _)| p.iter().skip(lo).copied()).collect();
					// `+inclusive` adds the start, whatever the answers.
					if self.inclusive {
						nodes.push(0);
					}
					nodes.sort_unstable();
					nodes.dedup();
					vec![nodes]
				}
				Output::Levels => {
					let mut least: HashMap<u32, usize> = HashMap::new();
					if self.inclusive {
						least.insert(0, 0);
					}
					for (path, _) in &selected {
						for (position, &node) in path.iter().enumerate().skip(lo) {
							let at = least.entry(node).or_insert(position);
							*at = (*at).min(position);
						}
					}
					let mut levels: Vec<Vec<u32>> = Vec::new();
					for (node, at) in least {
						if levels.len() <= at {
							levels.resize_with(at + 1, Vec::new);
						}
						levels[at].push(node);
					}
					sorted_levels(levels.into_iter().filter(|l| !l.is_empty()).collect())
				}
				Output::Path | Output::Shortest => {
					let mut paths: Vec<Vec<u32>> = selected
						.into_iter()
						.map(|(p, _)| p.into_iter().skip(usize::from(!self.inclusive)).collect())
						.filter(|p: &Vec<u32>| !p.is_empty())
						.collect();
					paths.sort();
					paths
				}
				Output::Last => unreachable!(),
			}
		}

		/// The search's output, normalised as [`Case::expected`] is.
		fn normalise(&self, value: &Value, g: &G) -> Vec<Vec<u32>> {
			let Value::Array(items) = value else {
				return vec![vec![u32::MAX]];
			};
			let list = |v: &Value| {
				if let Value::Array(l) = v {
					l.iter().map(|x| g.idx(x)).collect()
				} else {
					vec![u32::MAX]
				}
			};
			match self.output {
				Output::Collect => {
					let mut nodes: Vec<u32> = items.iter().map(|x| g.idx(x)).collect();
					nodes.sort_unstable();
					vec![nodes]
				}
				Output::Levels => sorted_levels(items.iter().map(list).collect()),
				Output::Path | Output::Shortest => {
					let mut paths: Vec<Vec<u32>> = items.iter().map(list).collect();
					paths.sort();
					paths
				}
				Output::Last => unreachable!(),
			}
		}
	}

	fn sorted_levels(levels: Vec<Vec<u32>>) -> Vec<Vec<u32>> {
		levels
			.into_iter()
			.map(|mut l| {
				l.sort_unstable();
				l
			})
			.collect()
	}

	#[tokio::test]
	async fn every_output_is_derived_from_the_answer_paths() {
		let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
		let mut checked = 0;
		let mut failures = Vec::new();
		while checked < 20_000 {
			let Some(mut case) = Case::generate(&mut rng) else {
				continue;
			};
			// Without `+ranks` a `+shortest` search keeps one of the shortest paths, which one
			// among ties being unspecified; with `+ranks=1` it keeps them all, as the reference.
			if case.output == Output::Shortest && case.ranks.is_none() {
				case.ranks = Some(1);
			}
			checked += 1;
			let g = case.graph();
			let got = match case.run(&g).await {
				Ok(value) => case.normalise(&value, &g),
				Err(e) => {
					failures.push(format!("{case:?}\n  error: {e:?}"));
					continue;
				}
			};
			let want = case.expected();
			if got != want {
				failures.push(format!("{case:?}\n  want: {want:?}\n  got:  {got:?}"));
			}
		}
		assert!(
			failures.is_empty(),
			"{} of {checked} cases differ; the first:\n{}",
			failures.len(),
			failures.iter().take(4).cloned().collect::<Vec<_>>().join("\n\n")
		);
	}
}
