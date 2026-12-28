//! The quantified and shortest-path traversals of GQL `MATCH`, on the shared traversal loop
//! ([`crate::exec::operators::traverse`]).
//!
//! All three walk partial paths `{ tip, edges, nodes }` from a bound source node and emit one
//! binding row per path they keep. They differ in their frontier and in what they keep:
//!
//! ```text
//!                    policy         frontier                 keeps
//! expand_paths       GqlWalk        Lifo (depth-first)       every path the pattern admits
//! expand_shortest    GqlWalk        Fifo (breadth-first)     the arrivals a TerminalSelector admits
//! expand_cheapest    WeightedWalk   BestFirst (by cost)      the settled paths a TerminalSelector
//!                                                            admits, by total cost
//! ```
//!
//! An entry owns its path. Depth-first, an entry is dropped as soon as it is expanded, so live
//! memory is one root-to-tip path plus the unexplored siblings on the stack.
//!
//! `GqlWalk` judges a path when it is reached. `WeightedWalk` judges it when it is taken from the
//! frontier, which a cheapest-first frontier hands out in non-decreasing cost: each path passes
//! through the frontier twice, once to be judged ([`Phase::Arrive`]: emitted, and kept for
//! extension if the selector admits it) and once to be extended ([`Phase::Extend`]: its hops read
//! and costed). The second push carries the same cost, and every hop costs at least 0, so the order
//! the frontier hands paths out in stays non-decreasing.

use surrealdb_types::ToSql;

use super::path_expand::{
	PartialPath, PathCaches, PathFlush, PathParams, StepKind, assemble_row, build_group_and_path,
	edge_target, node_id, node_passes_label, path_rows_exceeded, scan_dir, step_kind, target_field,
};
use super::shortest_path_expand::TerminalSelector;
use crate::exec::operators::scan::fetch::resolve_with_field_state;
use crate::exec::operators::scan::graph_keys::collect_adjacency;
use crate::exec::operators::traverse::{
	Emitted, Expander, Flow, Outcome, Policy, Prioritised, Sink,
};
use crate::exec::{BoxFut, ExecutionContext, FlowResult};
use crate::expr::ControlFlow;
use crate::val::{Object, RecordId, Value};

/// One hop from a path's tip: an edge not yet on the path, both records fetched and visible.
pub(crate) struct Hop {
	edge_id: RecordId,
	edge: Value,
	node: Value,
}

/// Answers each path with the hops from its tip: the tip's adjacency in decoded (KV) order,
/// less the edges already on the path (DIFFERENT EDGES), with every edge and far node fetched
/// through its FieldState. A missing or permission-denied edge or node prunes that hop.
pub(crate) struct AdjacencyExpander<'c> {
	pub(crate) ctx: &'c ExecutionContext,
	pub(crate) params: &'c PathParams,
	pub(crate) caches: &'c mut PathCaches,
}

impl<P: Policy<Entry = PartialPath, Answer = Vec<Hop>>> Expander<P> for AdjacencyExpander<'_> {
	fn expand<'a>(
		&'a mut self,
		_: &'a P,
		entries: Vec<&'a PartialPath>,
		_: u32,
	) -> BoxFut<'a, FlowResult<Vec<Vec<Hop>>>> {
		Box::pin(async move {
			let mut answers = Vec::with_capacity(entries.len());
			for path in entries {
				answers.push(self.hops(path).await?);
			}
			Ok(answers)
		})
	}
}

impl AdjacencyExpander<'_> {
	async fn hops(&mut self, path: &PartialPath) -> FlowResult<Vec<Hop>> {
		let ctx = self.ctx;
		let params = self.params;
		// The walk can run very long (up to the per-source path budget) emitting nothing: each
		// path expanded is a unit of fuel, and the walk yields once a quantum is spent.
		crate::exec::vm::fuel::tick(ctx, 1).await?;

		let db_ctx = ctx.database()?;
		let txn = ctx.txn();
		// Enumerate the tip's adjacency for this direction, retaining only the (edge id, decoded
		// target) pairs not already used on this path (DIFFERENT EDGES) — the filter runs per
		// streamed item, so the whole unfiltered fan-out is never buffered. The cursor is dropped
		// before the FieldState fetch can borrow `txn` again.
		let mut edge_ids: Vec<RecordId> = Vec::new();
		let mut decoded_targets: Vec<Option<RecordId>> = Vec::new();
		collect_adjacency(
			&txn,
			db_ctx.ns_ctx.ns.namespace_id,
			db_ctx.db.database_id,
			&path.tip,
			scan_dir(params.direction),
			&params.edge_specs,
			ctx,
			ctx.version_stamp(),
			&mut self.caches.adjacency,
			|item| {
				if !path.contains_edge(&item.edge) {
					edge_ids.push(item.edge);
					decoded_targets.push(item.target);
				}
				Ok(())
			},
		)
		.await?;

		if edge_ids.is_empty() {
			return Ok(Vec::new());
		}

		// Batch FieldState-fetch every candidate edge (always — the edge is part of the
		// group/path value). A None (missing / permission-denied) prunes that branch.
		let edge_objs = resolve_with_field_state(ctx, &mut self.caches.edges, &edge_ids).await?;

		// Pair each surviving edge with its far-endpoint node id (decoded target => fetched edge
		// `out`/`in`), then batch-fetch those nodes.
		let tgt_field = target_field(params.direction);
		let mut step_edges: Vec<(RecordId, Value)> = Vec::new();
		let mut node_ids: Vec<RecordId> = Vec::new();
		for ((edge_id, decoded_target), edge_obj) in
			edge_ids.into_iter().zip(decoded_targets).zip(edge_objs)
		{
			let Some(edge_obj) = edge_obj else {
				continue;
			};
			// No usable endpoint => this edge can't extend the path; prune the branch.
			let Some(next_id) = decoded_target.or_else(|| edge_target(&edge_obj, tgt_field)) else {
				continue;
			};
			step_edges.push((edge_id, edge_obj));
			node_ids.push(next_id);
		}

		if node_ids.is_empty() {
			return Ok(Vec::new());
		}

		let node_objs = resolve_with_field_state(ctx, &mut self.caches.nodes, &node_ids).await?;
		// A permission-denied / missing next node prunes the branch (permission-prune
		// semantics).
		Ok(step_edges
			.into_iter()
			.zip(node_objs)
			.filter_map(|((edge_id, edge), node)| {
				node.map(|node| Hop {
					edge_id,
					edge,
					node,
				})
			})
			.collect())
	}
}

/// Where the rows of a walk go: batches of `scan_batch_size` handed to a [`PathFlush`].
pub(crate) struct BatchSink<'s> {
	pub(crate) params: &'s PathParams,
	pub(crate) out: &'s mut Vec<Value>,
	pub(crate) flush: &'s mut dyn PathFlush,
}

impl Sink for BatchSink<'_> {
	fn emit(&mut self, row: Value) -> Emitted<'_> {
		self.out.push(row);
		if self.out.len() < self.params.scan_batch_size {
			return Emitted::Ready(Ok(true));
		}
		let full = std::mem::replace(self.out, Vec::with_capacity(self.params.scan_batch_size));
		Emitted::Later(self.flush.flush(full))
	}
}

/// The paths of one source row a quantified pattern keeps, emitted as binding rows.
///
/// Without a selector every admitted path is emitted, and a node without an id is a leaf
/// candidate (emitted, never extended). With one, only the arrivals the selector admits are
/// emitted and extended, and a node without an id is skipped, as it can be no endpoint.
pub(crate) struct GqlWalk<'r> {
	pub(crate) params: &'r PathParams,
	pub(crate) row: &'r Value,
	pub(crate) source: RecordId,
	pub(crate) selector: Option<TerminalSelector>,
	/// The per-source path budget: every path pushed on the frontier plus every path emitted.
	pub(crate) path_count: usize,
}

impl GqlWalk<'_> {
	fn count(&mut self) -> FlowResult<()> {
		self.path_count += 1;
		if self.path_count > self.params.path_row_limit {
			return Err(path_rows_exceeded(self.params.path_row_limit));
		}
		Ok(())
	}

	fn assemble(&self, node: Value, group: &[Value], path: &[Value]) -> Value {
		assemble_row(
			self.row,
			&self.params.target_binding,
			node,
			self.params.group_binding.as_deref(),
			group,
			self.params.path_binding.as_deref(),
			path,
		)
	}
}

impl Policy for GqlWalk<'_> {
	type Entry = PartialPath;
	type Answer = Vec<Hop>;

	fn roots<'a>(
		&'a mut self,
		source: &'a Value,
		sink: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<PartialPath>>>> {
		Box::pin(async move {
			let params = self.params;
			if let Some(selector) = &mut self.selector {
				selector.mark_source(&self.source, 0);
			}

			// --- Zero-length path: target == source, [] group, [source] path. Emitted iff
			// min == 0, the source node itself passes the target-label filter, and the
			// selector (if any) admits it.
			if params.min == 0
				&& node_passes_label(source, params.target_label.as_ref())
				&& self.selector.as_mut().is_none_or(|s| s.should_emit(&self.source, 0))
			{
				self.count()?;
				let row = self.assemble(source.clone(), &[], std::slice::from_ref(source));
				if !sink.emit(row).done().await? {
					return Ok(None);
				}
			}

			// A path is only pushed when the branch may still extend (depth < max).
			if !params.extends_past(0) {
				return Ok(Some(Vec::new()));
			}
			self.count()?;
			Ok(Some(vec![PartialPath {
				tip: self.source.clone(),
				edges: Vec::new(),
				nodes: vec![source.clone()],
			}]))
		})
	}

	async fn on_answer<'a>(
		&'a mut self,
		path: PartialPath,
		hops: Vec<Hop>,
		depth: u32,
		next: &'a mut Vec<PartialPath>,
		sink: &'a mut dyn Sink,
	) -> FlowResult<Flow> {
		let params = self.params;
		let new_depth = depth + 1;
		for Hop {
			edge_id,
			edge,
			node,
		} in hops
		{
			let target_id = node_id(&node);

			// Path-mode admissibility (edge-uniqueness is already enforced by the adjacency
			// scan): drop a disallowed node repeat, or allow a SIMPLE close that may emit
			// but not extend.
			let kind = match (&target_id, &self.selector) {
				(Some(tid), _) => step_kind(params.mode, &path.nodes, tid),
				// A node without an id cannot be deduplicated or extended from: a leaf
				// candidate for path expansion, and no endpoint for a selector.
				(None, None) => StepKind::EmitOnly,
				(None, Some(_)) => continue,
			};
			if matches!(kind, StepKind::Reject) {
				continue;
			}

			// Extend the path by this hop.
			let mut edges = path.edges.clone();
			edges.push((edge_id, edge));
			let mut nodes = path.nodes.clone();
			nodes.push(node.clone());

			// Emit at this depth when in window, the terminal node passes the label filter,
			// and the selector (if any) admits this arrival.
			if params.emits_at(new_depth)
				&& node_passes_label(&node, params.target_label.as_ref())
				&& match (&mut self.selector, &target_id) {
					(Some(selector), Some(tid)) => selector.should_emit(tid, new_depth),
					_ => true,
				} {
				self.count()?;
				let (group, path_arr) = build_group_and_path(&nodes, &edges, params.reversed);
				let row = self.assemble(node, &group, &path_arr);
				if !sink.emit(row).done().await? {
					return Ok(Flow::Stop);
				}
			}

			// Keep extending only when the mode permits it (a SIMPLE close does not),
			// another hop is allowed, and the selector's frontier pruning admits it.
			if matches!(kind, StepKind::EmitAndExtend)
				&& params.extends_past(new_depth)
				&& let Some(tip) = target_id
				&& self.selector.as_mut().is_none_or(|s| s.should_extend(&tip, new_depth))
			{
				self.count()?;
				next.push(PartialPath {
					tip,
					edges,
					nodes,
				});
			}
		}
		Ok(Flow::Continue)
	}

	fn finish<'a>(
		self,
		_: Vec<(PartialPath, u32)>,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async { Ok(Outcome::Emitted) })
	}
}

/// Answers the cost of one hop of a weighted path search.
pub(crate) trait HopCost: Send {
	/// The value of the pattern's cost expression over `hop`: a row binding the quantified edge's
	/// name to the hop's edge record, and nothing else.
	fn cost<'a>(&'a mut self, hop: &'a Value) -> BoxFut<'a, FlowResult<Value>>;
}

/// Where a path of a weighted walk stands on its way through the frontier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
	/// Reached and not yet judged: taken, it is emitted and kept for extension as the selector
	/// admits. The expander answers it with no hops.
	Arrive,
	/// Judged and kept for extension: taken, its hops are read and costed.
	Extend,
}

/// A path on the frontier of a weighted walk, ranked by the total cost of its hops.
pub(crate) struct CostedPath {
	pub(crate) path: PartialPath,
	/// The sum of the costs of the path's hops; 0 for the zero-length path.
	pub(crate) cost: f64,
	pub(crate) phase: Phase,
	/// Whether the path mode lets the path extend (a SIMPLE close onto its start does not).
	pub(crate) extends: bool,
}

impl Prioritised for CostedPath {
	fn priority(&self) -> f64 {
		self.cost
	}
}

/// One hop from a path's tip that the path mode admits, with the total cost of the path it makes.
pub(crate) struct CostedHop {
	hop: Hop,
	/// The far node's id.
	tip: RecordId,
	kind: StepKind,
	cost: f64,
}

/// Answers each path of a weighted walk being extended with its admissible hops, costed: the hops
/// [`AdjacencyExpander`] answers, less those to a node without an id (no endpoint) and those the
/// path mode rejects, each with the cost of the path it makes. A path being judged is answered
/// with no hops.
///
/// Fails when a hop's cost is not a finite number of at least 0.
pub(crate) struct WeightedExpander<'c> {
	adjacency: AdjacencyExpander<'c>,
	cost: &'c mut dyn HopCost,
}

impl<'c> WeightedExpander<'c> {
	pub(crate) fn new(
		ctx: &'c ExecutionContext,
		params: &'c PathParams,
		caches: &'c mut PathCaches,
		cost: &'c mut dyn HopCost,
	) -> Self {
		Self {
			adjacency: AdjacencyExpander {
				ctx,
				params,
				caches,
			},
			cost,
		}
	}

	async fn hops(&mut self, from: &CostedPath) -> FlowResult<Vec<CostedHop>> {
		if from.phase == Phase::Arrive {
			return Ok(Vec::new());
		}
		let params = self.adjacency.params;
		let mut costed = Vec::new();
		for hop in self.adjacency.hops(&from.path).await? {
			let Some(tip) = node_id(&hop.node) else {
				continue;
			};
			let kind = step_kind(params.mode, &from.path.nodes, &tip);
			if kind == StepKind::Reject {
				continue;
			}
			let cost = from.cost + self.hop_cost(&hop).await?;
			costed.push(CostedHop {
				hop,
				tip,
				kind,
				cost,
			});
		}
		Ok(costed)
	}

	/// The cost of `hop`: the cost expression over a row binding the edge group's name to the
	/// hop's edge.
	async fn hop_cost(&mut self, hop: &Hop) -> FlowResult<f64> {
		let mut row = Object::default();
		if let Some(name) = &self.adjacency.params.group_binding {
			row.insert(name.clone(), hop.edge.clone());
		}
		let value = self.cost.cost(&Value::Object(row)).await?;
		if let Value::Number(number) = &value {
			let cost = number.to_float();
			if cost.is_finite() && cost >= 0.0 {
				return Ok(cost);
			}
		}
		Err(ControlFlow::Err(anyhow::anyhow!(
			"A GQL path search COST must be a finite number of at least 0 for every hop, but the \
			 hop over {} costs {}",
			hop.edge_id.to_sql(),
			value.to_sql()
		)))
	}
}

impl<P: Policy<Entry = CostedPath, Answer = Vec<CostedHop>>> Expander<P> for WeightedExpander<'_> {
	fn expand<'a>(
		&'a mut self,
		_: &'a P,
		entries: Vec<&'a CostedPath>,
		_: u32,
	) -> BoxFut<'a, FlowResult<Vec<Vec<CostedHop>>>> {
		Box::pin(async move {
			let mut answers = Vec::with_capacity(entries.len());
			for entry in entries {
				answers.push(self.hops(entry).await?);
			}
			Ok(answers)
		})
	}
}

/// The paths of one source row a weighted path search keeps, emitted as binding rows in
/// non-decreasing total cost.
///
/// A path is judged when the frontier hands it out ([`Phase::Arrive`]): it is emitted when its
/// depth is in the pattern's window, its far node passes the label filter and the selector admits
/// its cost, and it is pushed back to be extended when the path mode and the pattern's bounds
/// allow another hop and the selector's cap admits it.
pub(crate) struct WeightedWalk<'r> {
	pub(crate) params: &'r PathParams,
	pub(crate) row: &'r Value,
	pub(crate) source: RecordId,
	pub(crate) selector: TerminalSelector<f64>,
	/// The per-source path budget: every path reached plus every path emitted.
	pub(crate) path_count: usize,
}

impl WeightedWalk<'_> {
	fn count(&mut self) -> FlowResult<()> {
		self.path_count += 1;
		if self.path_count > self.params.path_row_limit {
			return Err(path_rows_exceeded(self.params.path_row_limit));
		}
		Ok(())
	}

	/// Judge `entry`, taken from the frontier: emit it, and push it back on `next` to be extended.
	async fn arrive(
		&mut self,
		entry: CostedPath,
		next: &mut Vec<CostedPath>,
		sink: &mut dyn Sink,
	) -> FlowResult<Flow> {
		let params = self.params;
		let depth = entry.path.edges.len() as u32;
		let Some(node) = entry.path.nodes.last() else {
			return Ok(Flow::Continue);
		};
		if params.emits_at(depth)
			&& node_passes_label(node, params.target_label.as_ref())
			&& self.selector.should_emit(&entry.path.tip, entry.cost)
		{
			self.count()?;
			let (group, path) =
				build_group_and_path(&entry.path.nodes, &entry.path.edges, params.reversed);
			let row = assemble_row(
				self.row,
				&params.target_binding,
				node.clone(),
				params.group_binding.as_deref(),
				&group,
				params.path_binding.as_deref(),
				&path,
			);
			if !sink.emit(row).done().await? {
				return Ok(Flow::Stop);
			}
		}
		if entry.extends
			&& params.extends_past(depth)
			&& self.selector.should_extend(&entry.path.tip, entry.cost)
		{
			next.push(CostedPath {
				phase: Phase::Extend,
				..entry
			});
		}
		Ok(Flow::Continue)
	}
}

impl Policy for WeightedWalk<'_> {
	type Entry = CostedPath;
	type Answer = Vec<CostedHop>;

	fn roots<'a>(
		&'a mut self,
		source: &'a Value,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Option<Vec<CostedPath>>>> {
		Box::pin(async move {
			// The zero-length path is judged like any other, when the frontier hands it out.
			self.count()?;
			Ok(Some(vec![CostedPath {
				path: PartialPath {
					tip: self.source.clone(),
					edges: Vec::new(),
					nodes: vec![source.clone()],
				},
				cost: 0.0,
				phase: Phase::Arrive,
				extends: true,
			}]))
		})
	}

	async fn on_answer<'a>(
		&'a mut self,
		entry: CostedPath,
		hops: Vec<CostedHop>,
		_: u32,
		next: &'a mut Vec<CostedPath>,
		sink: &'a mut dyn Sink,
	) -> FlowResult<Flow> {
		if entry.phase == Phase::Arrive {
			return self.arrive(entry, next, sink).await;
		}
		for CostedHop {
			hop,
			tip,
			kind,
			cost,
		} in hops
		{
			let mut edges = entry.path.edges.clone();
			edges.push((hop.edge_id, hop.edge));
			let mut nodes = entry.path.nodes.clone();
			nodes.push(hop.node);
			self.count()?;
			next.push(CostedPath {
				path: PartialPath {
					tip,
					edges,
					nodes,
				},
				cost,
				phase: Phase::Arrive,
				extends: kind == StepKind::EmitAndExtend,
			});
		}
		Ok(Flow::Continue)
	}

	fn finish<'a>(
		self,
		_: Vec<(CostedPath, u32)>,
		_: &'a mut dyn Sink,
	) -> BoxFut<'a, FlowResult<Outcome>>
	where
		Self: 'a,
	{
		Box::pin(async { Ok(Outcome::Emitted) })
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::exec::operators::ExpandDir;
	use crate::exec::operators::graph::path_expand::PathMode;
	use crate::exec::operators::graph::shortest_path_expand::ShortestSelector;
	use crate::exec::operators::traverse::{BestFirst, Gather, traverse};
	use crate::val::{RecordIdKey, TableName};

	fn rid(table: &str, key: &str) -> RecordId {
		RecordId {
			table: TableName::new(table.to_string()),
			key: RecordIdKey::from(key.to_string()),
		}
	}

	fn node(key: &str) -> Value {
		let mut obj = Object::default();
		obj.insert("id", Value::RecordId(rid("n", key)));
		Value::Object(obj)
	}

	/// An in-memory graph: `(edge, from, to, cost)`. It answers a path being extended with the
	/// edges leaving its tip that are not on it, in the order listed, costed as the walk's expander
	/// would.
	struct Graph(Vec<(&'static str, &'static str, &'static str, f64)>);

	impl Graph {
		fn hops(&self, from: &CostedPath) -> Vec<CostedHop> {
			if from.phase == Phase::Arrive {
				return Vec::new();
			}
			self.0
				.iter()
				.filter(|(edge, tail, _, _)| {
					rid("n", tail) == from.path.tip && !from.path.contains_edge(&rid("e", edge))
				})
				.map(|(edge, _, head, cost)| {
					let mut obj = Object::default();
					obj.insert("id", Value::RecordId(rid("e", edge)));
					CostedHop {
						hop: Hop {
							edge_id: rid("e", edge),
							edge: Value::Object(obj),
							node: node(head),
						},
						tip: rid("n", head),
						kind: StepKind::EmitAndExtend,
						cost: from.cost + cost,
					}
				})
				.collect()
		}
	}

	impl<P: Policy<Entry = CostedPath, Answer = Vec<CostedHop>>> Expander<P> for Graph {
		fn expand<'a>(
			&'a mut self,
			_: &'a P,
			entries: Vec<&'a CostedPath>,
			_: u32,
		) -> BoxFut<'a, FlowResult<Vec<Vec<CostedHop>>>> {
			Box::pin(async move { Ok(entries.into_iter().map(|entry| self.hops(entry)).collect()) })
		}
	}

	fn params(min: u32) -> PathParams {
		PathParams {
			source: "s".to_string(),
			direction: ExpandDir::Out,
			edge_specs: Vec::new(),
			min,
			max: None,
			target_binding: "t".to_string(),
			target_label: None,
			group_binding: Some("r".to_string()),
			path_binding: None,
			mode: PathMode::Walk,
			reversed: false,
			scan_batch_size: 100,
			path_row_limit: 1000,
		}
	}

	/// Runs a weighted walk from `s` over `graph` and answers each emitted row as
	/// `(terminal, [edge, …])`, in emission order.
	async fn cheapest(
		graph: Vec<(&'static str, &'static str, &'static str, f64)>,
		selector: ShortestSelector,
		min: u32,
	) -> Vec<(String, Vec<String>)> {
		let params = params(min);
		let mut row = Object::default();
		row.insert("s", node("s"));
		let row = Value::Object(row);
		let policy = WeightedWalk {
			params: &params,
			row: &row,
			source: rid("n", "s"),
			selector: TerminalSelector::weighted(selector, params.min, params.max),
			path_count: 0,
		};
		let mut graph = Graph(graph);
		let mut gather = Gather::default();
		let walked = traverse::<_, BestFirst<CostedPath>>(
			&node("s"),
			&mut graph,
			policy,
			u32::MAX,
			&mut gather,
		)
		.await;
		assert!(walked.is_ok(), "the walk fails");
		let key = |value: &Value| {
			let Value::Object(obj) = value else {
				panic!("not an object");
			};
			let Some(Value::RecordId(id)) = obj.get("id") else {
				panic!("an object without an id");
			};
			id.key.to_sql()
		};
		gather
			.0
			.iter()
			.map(|row| {
				let Value::Object(row) = row else {
					panic!("a row that is no object");
				};
				let Some(Value::Array(edges)) = row.get("r") else {
					panic!("a row without its edge group");
				};
				(key(row.get("t").expect("a terminal")), edges.iter().map(key).collect())
			})
			.collect()
	}

	fn row(terminal: &str, edges: &[&str]) -> (String, Vec<String>) {
		(terminal.to_string(), edges.iter().map(|edge| edge.to_string()).collect())
	}

	/// `s→a` 1, `s→b` 4, `a→b` 1, `b→t` 1, `a→t` 5: by hop count `b` and `t` are both reached
	/// in fewer hops directly, but by cost through `a`.
	fn diamond() -> Vec<(&'static str, &'static str, &'static str, f64)> {
		vec![
			("sa", "s", "a", 1.0),
			("sb", "s", "b", 4.0),
			("ab", "a", "b", 1.0),
			("bt", "b", "t", 1.0),
			("at", "a", "t", 5.0),
		]
	}

	#[tokio::test]
	async fn any_cheapest_emits_in_dijkstra_order() {
		let rows = cheapest(diamond(), ShortestSelector::AnyShortest, 1).await;
		assert_eq!(
			rows,
			vec![row("a", &["sa"]), row("b", &["sa", "ab"]), row("t", &["sa", "ab", "bt"])]
		);
	}

	#[tokio::test]
	async fn cheapest_k_emits_paths_in_non_decreasing_cost() {
		// Paths to t: s-a-b-t 3, s-b-t 5, s-a-t 6.
		let rows = cheapest(diamond(), ShortestSelector::Counted(3), 1).await;
		let to_t: Vec<_> = rows.into_iter().filter(|(terminal, _)| terminal == "t").collect();
		assert_eq!(
			to_t,
			vec![row("t", &["sa", "ab", "bt"]), row("t", &["sb", "bt"]), row("t", &["sa", "at"])]
		);
	}

	#[tokio::test]
	async fn all_cheapest_keeps_every_tie() {
		// Two paths to t cost 2; the 3-cost one is dropped.
		let graph = vec![
			("sa", "s", "a", 1.0),
			("sb", "s", "b", 1.0),
			("at", "a", "t", 1.0),
			("bt", "b", "t", 1.0),
			("st", "s", "t", 3.0),
		];
		let rows = cheapest(graph, ShortestSelector::AllShortest, 1).await;
		let to_t: Vec<_> = rows.into_iter().filter(|(terminal, _)| terminal == "t").collect();
		assert_eq!(to_t, vec![row("t", &["sa", "at"]), row("t", &["sb", "bt"])]);
	}

	#[tokio::test]
	async fn zero_length_path_is_judged_first() {
		let rows = cheapest(diamond(), ShortestSelector::AnyShortest, 0).await;
		assert_eq!(rows.first(), Some(&row("s", &[])));
	}
}
