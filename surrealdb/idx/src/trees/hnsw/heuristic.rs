use anyhow::Result;
use surrealdb_datastore::Transaction;

use crate::catalog::HnswParams;
use crate::trees::dynamicset::DynamicSet;
use crate::trees::hnsw::layer::HnswLayer;
use crate::trees::hnsw::{ElementId, HnswElements};
use crate::trees::knn::DoublePriorityQueue;
use crate::trees::vector::SharedVector;

#[derive(Debug)]
pub(super) enum Heuristic {
	Standard,
	Ext,
	Keep,
	ExtAndKeep,
}

impl From<&HnswParams> for Heuristic {
	fn from(p: &HnswParams) -> Self {
		if p.keep_pruned_connections {
			if p.extend_candidates {
				Self::ExtAndKeep
			} else {
				Self::Keep
			}
		} else if p.extend_candidates {
			Self::Ext
		} else {
			Self::Standard
		}
	}
}

impl Heuristic {
	#[expect(clippy::too_many_arguments)]
	pub(super) async fn select<S>(
		&self,
		tx: &Transaction,
		elements: &HnswElements,
		layer: &HnswLayer<S>,
		q_id: ElementId,
		q_pt: &SharedVector,
		c: DoublePriorityQueue,
		ignore: Option<ElementId>,
		res: &mut S,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		match self {
			Self::Standard => Self::heuristic(tx, elements, layer.m_max(), c, res).await,
			Self::Ext => Self::heuristic_ext(tx, elements, layer, q_id, q_pt, c, ignore, res).await,
			Self::Keep => Self::heuristic_keep(tx, elements, layer.m_max(), c, res).await,
			Self::ExtAndKeep => {
				Self::heuristic_ext_keep(tx, elements, layer, q_id, q_pt, c, ignore, res).await
			}
		}
	}

	/// Selects `q`'s neighbours for a staged batch, from candidates that come
	/// partly from the committed graph and partly from the batch itself.
	///
	/// The batch's elements have no edges until the batch publishes, so the
	/// neighbour-extension variants extend only `graph` candidates, through the
	/// committed `layer`; `layer` is `None` for a layer the batch creates. The
	/// batch candidates then join, graph candidates first so equal distances
	/// resolve the same way on every run, and selection proceeds as for a
	/// serial insertion.
	#[expect(clippy::too_many_arguments)]
	pub(super) async fn select_batch<S>(
		&self,
		tx: &Transaction,
		elements: &HnswElements,
		layer: Option<&HnswLayer<S>>,
		m_max: usize,
		q_id: ElementId,
		q_pt: &SharedVector,
		mut graph: DoublePriorityQueue,
		batch: DoublePriorityQueue,
		res: &mut S,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		if matches!(self, Self::Ext | Self::ExtAndKeep)
			&& let Some(layer) = layer
		{
			Self::extend_candidates(tx, elements, layer, q_id, q_pt, &mut graph, None).await?;
		}
		for (dist, id) in batch.into_sorted_vec() {
			graph.push(dist, id);
		}
		match self {
			Self::Standard | Self::Ext => Self::heuristic(tx, elements, m_max, graph, res).await,
			Self::Keep | Self::ExtAndKeep => {
				Self::heuristic_keep(tx, elements, m_max, graph, res).await
			}
		}
	}

	async fn heuristic<S>(
		tx: &Transaction,
		elements: &HnswElements,
		m_max: usize,
		c: DoublePriorityQueue,
		res: &mut S,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		if c.len() <= m_max {
			c.to_dynamic_set(res);
		} else {
			let mut selection = Selection::open(tx, elements, c, res).await?;
			while let Some((e_dist, e_id, e_vec)) = selection.next_candidate() {
				if selection.is_closer(elements, e_dist, e_id, e_vec, res) && res.len() == m_max {
					break;
				}
			}
		}
		Ok(())
	}

	async fn heuristic_keep<S>(
		tx: &Transaction,
		elements: &HnswElements,
		m_max: usize,
		c: DoublePriorityQueue,
		res: &mut S,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		if c.len() <= m_max {
			c.to_dynamic_set(res);
			return Ok(());
		}
		let mut pruned = Vec::new();
		let mut selection = Selection::open(tx, elements, c, res).await?;
		while let Some((e_dist, e_id, e_vec)) = selection.next_candidate() {
			if selection.is_closer(elements, e_dist, e_id, e_vec, res) {
				if res.len() == m_max {
					break;
				}
			} else {
				pruned.push(e_id);
			}
		}
		let n = m_max - res.len();
		if n > 0 {
			for e_id in pruned.drain(0..n) {
				res.insert(e_id);
			}
		}
		Ok(())
	}

	async fn extend_candidates<S>(
		tx: &Transaction,
		elements: &HnswElements,
		layer: &HnswLayer<S>,
		q_id: ElementId,
		q_pt: &SharedVector,
		c: &mut DoublePriorityQueue,
		ignore: Option<ElementId>,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		let m_max = layer.m_max();
		let mut ex = c.to_set();
		if let Some(i) = ignore {
			ex.insert(i);
		}
		let mut ext = Vec::with_capacity(m_max.min(c.len()));
		for (_, e_id) in c.to_vec() {
			if let Some(e_conn) = layer.live_edges(e_id) {
				for e_adj in e_conn {
					if e_adj != q_id
						&& ex.insert(e_adj)
						&& let Some(d) = elements.get_distance(tx, q_pt, &e_adj).await?
					{
						ext.push((d, e_adj));
					}
				}
			} else {
				#[cfg(debug_assertions)]
				unreachable!()
			}
		}
		for (e_dist, e_id) in ext {
			c.push(e_dist, e_id);
		}
		Ok(())
	}

	#[expect(clippy::too_many_arguments)]
	async fn heuristic_ext<S>(
		tx: &Transaction,
		elements: &HnswElements,
		layer: &HnswLayer<S>,
		q_id: ElementId,
		q_pt: &SharedVector,
		mut c: DoublePriorityQueue,
		ignore: Option<ElementId>,
		res: &mut S,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		Self::extend_candidates(tx, elements, layer, q_id, q_pt, &mut c, ignore).await?;
		Self::heuristic(tx, elements, layer.m_max(), c, res).await
	}

	#[expect(clippy::too_many_arguments)]
	async fn heuristic_ext_keep<S>(
		tx: &Transaction,
		elements: &HnswElements,
		layer: &HnswLayer<S>,
		q_id: ElementId,
		q_pt: &SharedVector,
		mut c: DoublePriorityQueue,
		ignore: Option<ElementId>,
		res: &mut S,
	) -> Result<()>
	where
		S: DynamicSet,
	{
		Self::extend_candidates(tx, elements, layer, q_id, q_pt, &mut c, ignore).await?;
		Self::heuristic_keep(tx, elements, layer.m_max(), c, res).await
	}
}

/// The candidates of one neighbour selection, nearest first, with their vectors resolved once, and
/// the vectors of the neighbours selected so far.
///
/// A candidate is selected when it is no farther from the query than from every neighbour already
/// selected. Holding the vectors here makes each such comparison a distance between two vectors in
/// hand, rather than a cache lookup of the selected neighbour's vector per comparison.
struct Selection {
	candidates: std::iter::Zip<
		std::vec::IntoIter<(f64, ElementId)>,
		std::vec::IntoIter<Option<SharedVector>>,
	>,
	selected: Vec<SharedVector>,
}

impl Selection {
	/// Resolves the vectors of `c`'s candidates in one batch, and of the neighbours `res` holds.
	async fn open<S>(
		tx: &Transaction,
		elements: &HnswElements,
		c: DoublePriorityQueue,
		res: &S,
	) -> Result<Self>
	where
		S: DynamicSet,
	{
		let sorted = c.into_sorted_vec();
		let ids: Vec<ElementId> = sorted.iter().map(|(_, id)| *id).collect();
		let vectors = elements.get_vectors(tx, &ids).await?;
		let held: Vec<ElementId> = res.iter().copied().collect();
		let selected = elements.get_vectors(tx, &held).await?.into_iter().flatten().collect();
		Ok(Self {
			candidates: sorted.into_iter().zip(vectors),
			selected,
		})
	}

	/// The next-nearest candidate, with its distance to the query and its vector, if it has one.
	fn next_candidate(&mut self) -> Option<(f64, ElementId, Option<SharedVector>)> {
		self.candidates.next().map(|((dist, id), vector)| (dist, id, vector))
	}

	/// Selects the candidate `e_id` into `res` when it is nearer the query than every neighbour
	/// selected so far, and returns whether it did. A candidate without a vector is never selected.
	fn is_closer<S>(
		&mut self,
		elements: &HnswElements,
		e_dist: f64,
		e_id: ElementId,
		e_vec: Option<SharedVector>,
		res: &mut S,
	) -> bool
	where
		S: DynamicSet,
	{
		let Some(e_vec) = e_vec else {
			return false;
		};
		if self.selected.iter().any(|r| e_dist > elements.distance(&e_vec, r)) {
			return false;
		}
		res.insert(e_id);
		self.selected.push(e_vec);
		true
	}
}
