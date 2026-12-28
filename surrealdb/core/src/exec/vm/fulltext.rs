//! The candidates of a full-text query, as a program reads them.
//!
//! The index is opened through [`Services::open_full_text`] for its analyzer
//! and its doc-id layout, and the query is analyzed into its terms
//! (`FullTextIndex::plan_query`), which names what each term reads. Every one
//! of those reads is a plain read of the keyspace — the change keys and change
//! batches through [`Services::read_range`], the residuals and compacted
//! bitmaps through [`Services::read_values`] — and the changes the transaction
//! buffered come from [`Services::pending_term_changes`]. The full-text kernels
//! (`idx::kernels::fulltext`) fold what was read into each term's document set
//! and combine the sets under the query's operator; the hits are the records
//! the combined set names, resolved a batch at a time.

use std::sync::Arc;

use roaring::RoaringTreemap;

use crate::catalog::IndexId;
use crate::exec::analyzer_function::StreamingAnalyzerFunction;
use crate::exec::function::MatchContext;
use crate::exec::index::access_path::IndexRef;
use crate::exec::index::iterator::btree::INDEX_BATCH_SIZE;
use crate::exec::ir::phys::ops::ScoreSum;
use crate::exec::operators::SortDirection;
use crate::exec::operators::scan::FullTextHits;
use crate::exec::vm::interp::ScanMatch;
use crate::exec::vm::program::TopKScan;
use crate::exec::vm::services::Services;
use crate::exec::{ExecutionContext, FlowResult};
use crate::expr::operator::{MatchRef, MatchesOperator};
use crate::expr::{ControlFlow, ControlFlowExt};
use crate::idx::docids::DocId;
use crate::idx::ft::fulltext::{
	ChangeBatch, Compacted, FullTextIndex, PostingBlock, QueryTerms, TermDocsResidual, TermState,
};
use crate::idx::kernels::fulltext::CompactedReads;
use crate::key::{KVValue, RawRange};
use crate::kvs::Direction;
use crate::val::{Number, RecordId, TableName, Value};

/// How many times dearer an entry of a read in an order index's order is than a hit of a read in
/// doc-id order: the first resolves each entry's record to its doc id with a read of its own, where
/// the second reads its hits' records in batches. A read in the index's order walks about
/// `keep * docs / hits` entries to fill a sort keeping `keep` rows; a read in doc-id order reads
/// every hit.
const ORDERED_READ_FACTOR: u64 = 16;

/// Whether a scan of `hits` hits among `docs` documents, under a sort keeping `keep` rows, reads
/// them in the order of the sort's index: where the entries such a read walks, `keep * docs /
/// hits`, each [`ORDERED_READ_FACTOR`] times as dear, cost less than the `hits` records a read in
/// doc-id order reads.
pub(super) fn reads_in_order(hits: u64, keep: usize, docs: u64) -> bool {
	let keep = u64::try_from(keep).unwrap_or(u64::MAX);
	// Saturating: a walk too long to count is never the cheaper read.
	let walked = u128::from(keep)
		.saturating_mul(u128::from(docs))
		.saturating_mul(u128::from(ORDERED_READ_FACTOR));
	hits > 0 && u128::from(hits) * u128::from(hits) > walked
}

/// The hits of `query` against full-text index `index` of `table` under
/// `operator`, or `None` when no record can match.
///
/// Where `shared` is the context of the clause the scan answers
/// ([`super::interp::State::scan_match_context`]), the index and the query's
/// terms are the context's: read here unless a call of the run already read
/// them, and read by no call after.
pub(super) async fn candidates(
	ctx: &ExecutionContext,
	services: &impl Services,
	table: &TableName,
	index: &IndexRef,
	query: &str,
	operator: &MatchesOperator,
	shared: Option<&MatchContext>,
) -> FlowResult<Option<FullTextHits>> {
	if let Some(shared) = shared
		&& let Some(ft) = shared
			.resources_for_scan(ctx, index.definition().index_id, || {
				query_terms(ctx, services, table, index, query, !shared.reads_postings())
			})
			.await?
	{
		return Ok(ft.index.new_hits_iterator(&ft.terms, operator.operator).map(FullTextHits::new));
	}
	// No call of the program scores from these terms: the scan lists their
	// documents, and any score is the shared context's.
	let (fti, terms) = query_terms(ctx, services, table, index, query, true).await?;
	Ok(fti.new_hits_iterator(&terms, operator.operator).map(FullTextHits::new))
}

/// Full-text index `index` of `table`, opened, and `query`'s terms with the
/// documents each carries; the documents alone where `docs_only`, for a
/// caller that scores none of them from the terms
/// ([`FullTextIndex::cached_states`]).
async fn query_terms(
	ctx: &ExecutionContext,
	services: &impl Services,
	table: &TableName,
	index: &IndexRef,
	query: &str,
	docs_only: bool,
) -> FlowResult<(FullTextIndex, QueryTerms)> {
	#[cfg(test)]
	crate::exec::function::TERM_READS.with(|reads| reads.set(reads.get() + 1));
	let fti = services.open_full_text(table, index).await?;
	let az_fn = StreamingAnalyzerFunction::new(ctx);
	let plan =
		fti.plan_query(&az_fn, query.to_owned()).await.context("Failed to extract query terms")?;
	// Every term's change ranges, and the residual and bitmap point keys every
	// term names, are read at once: an engine whose transaction serves reads
	// concurrently overlaps their round trips, and one that does not serves
	// them in turn.
	// A term whose compacted state the node has cached for the generation this
	// snapshot reads takes it from memory; only the others' are read. The
	// cache is keyed by the table's catalog version, which the run reads as
	// it reads the version a compiled unit is kept under.
	let txn = ctx.txn();
	let scope = crate::exec::compiles::seam(fti.term_scope(&txn)).await?;
	// The first reader of a term the cache lacks reads it; the others wait for
	// what it reads.
	let (cached, fills) = fti.load_states(scope.as_ref(), &plan, docs_only).await;
	// An uncached term reads its residual, and its bitmap where the index
	// keeps one, as point keys; its posting blocks, where the index keeps
	// those, are a range read beside its changes.
	let stored = plan
		.reads()
		.iter()
		.zip(&cached)
		.filter(|(_, cached)| cached.is_none())
		.flat_map(|(r, _)| {
			let bitmap = match &r.compacted {
				CompactedReads::Bitmap(key) => Some(key.clone()),
				CompactedReads::Blocks(_) => None,
			};
			std::iter::once(r.residual.clone()).chain(bitmap)
		})
		.collect();
	let ranges = futures::future::try_join_all(plan.reads().iter().zip(&cached).map(
		|(reads, cached)| async move {
			let change_keys = read_all_keys(ctx, services, reads.changes.clone().into()).await?;
			let batches = read_all(ctx, services, reads.batches.clone().into())
				.await?
				.into_iter()
				.map(|(key, value)| Ok((key, decode::<ChangeBatch>(&value)?)))
				.collect::<FlowResult<Vec<_>>>()?;
			let blocks = match (&reads.compacted, cached) {
				(CompactedReads::Blocks(range), None) => Some(
					read_all(ctx, services, range.clone().into())
						.await?
						.iter()
						.map(|(_, value)| decode::<PostingBlock>(value))
						.collect::<FlowResult<Vec<_>>>()?,
				),
				_ => None,
			};
			FlowResult::Ok((change_keys, batches, blocks))
		},
	));
	let (ranges, values) = futures::future::try_join(ranges, services.read_values(stored)).await?;
	let mut states = Vec::with_capacity(plan.terms().len());
	let mut blocks = Vec::with_capacity(plan.terms().len());
	for (term, (change_keys, batches, term_blocks)) in plan.terms().iter().zip(ranges) {
		let (pending_added, pending_removed) = services.pending_term_changes(&fti, term);
		states.push(TermState {
			change_keys,
			batches,
			pending_added,
			pending_removed,
			residual: None,
			compacted: Compacted::Absent,
		});
		blocks.push(term_blocks);
	}
	// Each uncached term's residual and compacted documents, decoded from the
	// values read in the order they were asked for.
	let mut values = values.into_iter();
	let mut read = Vec::new();
	for ((reads, term_blocks), cached) in plan.reads().iter().zip(blocks).zip(&cached) {
		if cached.is_some() {
			continue;
		}
		#[cfg(test)]
		crate::exec::function::TERM_STATES_READ.with(|read| read.set(read.get() + 1));
		let residual = values.next().context("a residual the read did not answer")?;
		let residual = residual.as_deref().map(decode::<TermDocsResidual>).transpose()?;
		let compacted = match &reads.compacted {
			CompactedReads::Bitmap(_) => {
				let bitmap = values.next().context("a bitmap the read did not answer")?;
				Compacted::from_bitmap(bitmap.as_deref().map(decode::<RoaringTreemap>).transpose()?)
			}
			CompactedReads::Blocks(_) => Compacted::from_blocks(
				&term_blocks.context("posting blocks the read did not answer")?,
			)?,
		};
		read.push((compacted, residual));
	}
	fti.settle_states(scope.as_ref(), &plan, &mut states, cached, fills, read)
		.context("Failed to extract query terms")?;
	FullTextIndex::record_pending_read(&txn, &states);
	let terms = plan.resolve(states).context("Failed to extract query terms")?.with_scope(scope);
	Ok((fti, terms))
}

#[cfg(test)]
thread_local! {
	/// How many full-text hits this thread's scans handed on to have their
	/// records read, for tests that must know a threshold passed hits over.
	pub(super) static HITS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many full-text hits this thread's scans passed over by their posting
	/// blocks' bounds before scoring them, for tests that must know the bounds
	/// were used.
	pub(super) static BLOCK_SKIPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many full-text hits this thread's index union branches cut by the
	/// ceilings of a sum's clauses, for tests that must know the cut was made.
	pub(super) static UNION_CUTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many full-text hits this thread's index union branches passed over a
	/// posting-block range at a time, every other clause at its ceiling, for tests
	/// that must know the ranges were used.
	pub(super) static UNION_RANGE_SKIPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many full-text scans of this thread read their hits in the order of the index a bounded
	/// sort above orders by, for tests that must know which read answered.
	pub(super) static ORDERED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many speculative floors this thread's full-text scans lifted, the sort short of rows,
	/// for tests that must know they did.
	pub(super) static SPECULATIVE_LIFTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many speculative floors this thread's full-text scans lowered, the sort short of rows,
	/// for tests that must know they did.
	pub(super) static SPECULATIVE_LOWERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
	/// How many times this thread's index union branches passed no range over because another
	/// clause's terms held uncompacted state for a document carrying them without matching it,
	/// for tests that must know they did.
	pub(super) static UNION_UNLISTED_FALLBACKS: std::cell::Cell<usize> =
		const { std::cell::Cell::new(0) };
	/// How many full-text hits this thread's index union branches passed over by their own
	/// clause's score with every other clause at its bound, before scoring them under the
	/// other clauses, for tests that must know they were.
	pub(super) static UNION_SCORED_SKIPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What a full-text listing rejects a hit by before reading its record, with the
/// threshold the sort above has published.
pub(super) enum Threshold<'a> {
	/// The score of the clause the listing answers ([`Source::FullText`]).
	///
	/// [`Source::FullText`]: super::program::Source::FullText
	Single(&'a TopKScan, Arc<Value>),
	/// A sum of clause scores an index union's branches compare
	/// ([`UnionScores`]), with the clause the listing's branch answers.
	Sum(&'a UnionScores, Arc<Value>, Option<MatchRef>),
}

/// What the full-text branches of an index union reject hits by
/// ([`super::program::UnionTopK`]): the threshold the sort above publishes, and
/// the sum of clause scores its first key is, each clause scored in the
/// context the program's calls on it share.
pub(super) struct UnionScores {
	pub(super) cell: Arc<crate::exec::topk_pushdown::TopKThresholdCell>,
	pub(super) direction: SortDirection,
	pub(super) single_key: bool,
	pub(super) sum: ScoreSum,
	pub(super) clauses: Vec<UnionClause>,
	/// Whether every doc id judged carries a term of every clause: the members of an
	/// intersection holding each clause's posting bitmap.
	pub(super) all_carry: bool,
}

/// One clause of a [`UnionScores`] sum: the branch answering it, and its
/// context.
pub(super) struct UnionClause {
	pub(super) clause: MatchRef,
	pub(super) table: TableName,
	pub(super) index: IndexRef,
	pub(super) query: String,
	pub(super) context: Arc<MatchContext>,
	/// The operator the union's own branch for the clause lists its hits
	/// under, where a branch of the union lists them; `None` where none does,
	/// as for the children of a fused bitmap.
	pub(super) listed: Option<crate::expr::operator::BooleanOperator>,
}

impl UnionScores {
	/// Reads every clause's terms into its context, as the scan of its branch
	/// would when it opens, so a hit another branch lists can be scored under
	/// it before that branch is reached.
	pub(super) async fn prepare(
		&self,
		ctx: &ExecutionContext,
		services: &impl Services,
	) -> FlowResult<()> {
		for clause in &self.clauses {
			clause
				.context
				.resources_for_scan(ctx, clause.index.definition().index_id, || {
					let docs_only = !clause.context.reads_postings();
					query_terms(
						ctx,
						services,
						&clause.table,
						&clause.index,
						&clause.query,
						docs_only,
					)
				})
				.await?;
		}
		Ok(())
	}

	/// The doc ids of `doc_ids` whose sum may still enter the sort's top k, in order: all of them
	/// until the sort publishes a threshold, and otherwise those whose sum, bounded by the
	/// clauses' posting blocks ([`Self::within_bounds_keeping`]) and then scored
	/// ([`Self::clause_scores`]), may beat it. A batch no clause can score keeps every doc id.
	///
	/// Where the batch was scored, each clause's scores of the doc ids kept come with them, in the
	/// same order, for [`Self::remember_clause_scores`].
	pub(super) async fn admit(
		&self,
		ctx: &ExecutionContext,
		doc_ids: Vec<DocId>,
	) -> FlowResult<(Vec<DocId>, Option<Vec<(MatchRef, Vec<f32>)>>)> {
		// Before the sort has a threshold every doc id is kept unscored: a filter between the read
		// and the sort may pass over most of them, and a row the sort takes scores itself.
		let Some(threshold) = self.cell.snapshot() else {
			return Ok((doc_ids, None));
		};
		let (doc_ids, bounds) = self.within_bounds_keeping(ctx, doc_ids, &threshold, None).await?;
		if doc_ids.is_empty() {
			return Ok((doc_ids, None));
		}
		// The clause whose words the fewest documents carry is scored first: each doc id is
		// bounded once more by that score with every other clause at its bound, and only those
		// that may still beat the threshold are scored under the other clauses.
		let (doc_ids, lead) = match bounds {
			Some(mut bounds) if self.direction == SortDirection::Desc => {
				match self.lead_scores(ctx, &doc_ids).await? {
					Some((lead, scores))
						if scores.len() == doc_ids.len()
							&& bounds.iter().any(|(clause, _)| *clause == lead) =>
					{
						for (clause, values) in &mut bounds {
							if *clause == lead {
								values.clone_from(&scores);
							}
						}
						let sum = ResolvedSum::of(&self.sum, &bounds);
						let keep: Vec<bool> = (0..doc_ids.len())
							.map(|at| {
								sum.at(&bounds, at).is_none_or(|bound| {
									sum_beats(bound, &threshold, self.direction, self.single_key)
								})
							})
							.collect();
						#[cfg(test)]
						UNION_SCORED_SKIPS.with(|skips| {
							skips.set(skips.get() + keep.iter().filter(|keep| !**keep).count())
						});
						(kept_of(doc_ids, &keep), Some((lead, kept_of(scores, &keep))))
					}
					Some(_) | None => (doc_ids, None),
				}
			}
			Some(_) | None => (doc_ids, None),
		};
		if doc_ids.is_empty() {
			return Ok((doc_ids, None));
		}
		let own = lead.as_ref().map(|(lead, scores)| (*lead, scores.as_slice()));
		let Some(scored) = self.clause_scores(ctx, &doc_ids, own).await? else {
			return Ok((doc_ids, None));
		};
		let Some(sums) = self.sums_of(&scored, doc_ids.len()) else {
			return Ok((doc_ids, None));
		};
		let keep: Vec<bool> = sums
			.iter()
			.map(|sum| sum_beats(*sum, &threshold, self.direction, self.single_key))
			.collect();
		let doc_ids = doc_ids.into_iter().zip(&keep).filter(|(_, k)| **k).map(|(d, _)| d).collect();
		let scored = scored
			.into_iter()
			.map(|(clause, values)| {
				(
					clause,
					values.into_iter().zip(&keep).filter(|(_, k)| **k).map(|(v, _)| v).collect(),
				)
			})
			.collect();
		Ok((doc_ids, Some(scored)))
	}

	/// Each clause's score of each of `doc_ids`, in order, by clause. `own` holds the scores of
	/// one clause already read for the same doc ids, which are taken as they are. `None` where a
	/// clause's context cannot score the batch.
	pub(super) async fn clause_scores(
		&self,
		ctx: &ExecutionContext,
		doc_ids: &[DocId],
		own: Option<(MatchRef, &[f32])>,
	) -> FlowResult<Option<Vec<(MatchRef, Vec<f32>)>>> {
		let mut scored = Vec::with_capacity(self.clauses.len());
		for clause in &self.clauses {
			if let Some((held, scores)) = own
				&& held == clause.clause
				&& scores.len() == doc_ids.len()
			{
				scored.push((clause.clause, scores.to_vec()));
				continue;
			}
			let index_id = clause.index.definition().index_id;
			let scores = if self.all_carry {
				clause.context.scores_of_hits(ctx, index_id, doc_ids).await?
			} else {
				clause.context.scores(ctx, index_id, doc_ids).await?
			};
			let Some(scores) = scores else {
				return Ok(None);
			};
			scored.push((clause.clause, scores));
		}
		Ok(Some(scored))
	}

	/// The clause whose words the fewest documents carry, with its score of each of `doc_ids`,
	/// in order: the clause scoring which decodes the fewest posting blocks. `None` where the
	/// sum adds fewer than two clauses, or a clause cannot be weighed or scored.
	async fn lead_scores(
		&self,
		ctx: &ExecutionContext,
		doc_ids: &[DocId],
	) -> FlowResult<Option<(MatchRef, Vec<f32>)>> {
		if self.clauses.len() < 2 {
			return Ok(None);
		}
		let mut lead: Option<(&UnionClause, u64)> = None;
		for clause in &self.clauses {
			let Some(widest) = clause.context.widest_word(clause.index.definition().index_id)
			else {
				return Ok(None);
			};
			if lead.is_none_or(|(_, least)| widest < least) {
				lead = Some((clause, widest));
			}
		}
		let Some((lead, _)) = lead else {
			return Ok(None);
		};
		let index_id = lead.index.definition().index_id;
		let scores = if self.all_carry {
			lead.context.scores_of_hits(ctx, index_id, doc_ids).await?
		} else {
			lead.context.scores(ctx, index_id, doc_ids).await?
		};
		Ok(scores.map(|scores| (lead.clause, scores)))
	}

	/// The sum of clause scores `scored` gives each of `count` doc ids, in order, or `None` where
	/// a summed clause has no score.
	fn sums_of(&self, scored: &[(MatchRef, Vec<f32>)], count: usize) -> Option<Vec<f64>> {
		let sum = ResolvedSum::of(&self.sum, scored);
		(0..count).map(|at| sum.at(scored, at)).collect()
	}

	/// Records in each clause's context the score `scored` gives each of `hits`, a record with
	/// its doc id, at the same position, so a call scoring the row under any clause of the sum
	/// takes it in place of reading the record's doc id and scoring it again.
	pub(super) fn remember_clause_scores(
		&self,
		scored: &[(MatchRef, Vec<f32>)],
		hits: &[(RecordId, DocId)],
	) {
		for clause in &self.clauses {
			let Some((_, scores)) = scored.iter().find(|(held, _)| *held == clause.clause) else {
				continue;
			};
			let remembered: Vec<_> = hits
				.iter()
				.zip(scores)
				.map(|((rid, doc_id), score)| (rid.clone(), *doc_id, Some(*score)))
				.collect();
			clause.context.remember(clause.index.definition().index_id, &remembered);
		}
	}
}

impl UnionScores {
	/// The doc ids of `doc_ids` a sort keeping the highest sums may still keep:
	/// every one but those whose sum, bounded clause by clause by the clauses'
	/// posting blocks, cannot beat `threshold`, with each clause's bound of each
	/// doc id kept, in order, by clause: an unbounded score as infinity.
	///
	/// A bound is at or above its clause's score, a document carrying none of a
	/// clause's terms scores zero under it, and the sum only adds, so a sum of
	/// bounds is at or above the hit's sum. All clauses read one table's doc ids,
	/// as only an index keeping its postings in blocks bounds a score. A hit
	/// a clause does not bound is kept; where a clause bounds nothing, every hit
	/// is, with no bounds.
	///
	/// `listed` is the clause whose branch listed `doc_ids`, where one did: every doc id it lists
	/// matches the clause, so carries one of its words, and is bounded under it as a hit
	/// ([`MatchContext::score_bounds_of_hits`]) without asking whether it does.
	async fn within_bounds_keeping(
		&self,
		ctx: &ExecutionContext,
		doc_ids: Vec<DocId>,
		threshold: &Value,
		listed: Option<MatchRef>,
	) -> FlowResult<(Vec<DocId>, Option<Vec<(MatchRef, Vec<f32>)>>)> {
		if self.direction != SortDirection::Desc {
			return Ok((doc_ids, None));
		}
		let mut bounded = Vec::with_capacity(self.clauses.len());
		for clause in &self.clauses {
			let index_id = clause.index.definition().index_id;
			let bounds = if self.all_carry || listed == Some(clause.clause) {
				clause.context.score_bounds_of_hits(ctx, index_id, &doc_ids).await?
			} else {
				clause.context.score_bounds(ctx, index_id, &doc_ids).await?
			};
			let Some(bounds) = bounds else {
				return Ok((doc_ids, None));
			};
			// A score no bound holds is taken as unbounded, so its sum beats any
			// threshold.
			let bounds = bounds.into_iter().map(|bound| bound.unwrap_or(f32::INFINITY)).collect();
			bounded.push((clause.clause, bounds));
		}
		let sum = ResolvedSum::of(&self.sum, &bounded);
		let keep: Vec<bool> = (0..doc_ids.len())
			.map(|at| {
				sum.at(&bounded, at).is_none_or(|bound| {
					sum_beats(bound, threshold, self.direction, self.single_key)
				})
			})
			.collect();
		let bounded =
			bounded.into_iter().map(|(clause, bounds)| (clause, kept_of(bounds, &keep))).collect();
		Ok((kept_of(doc_ids, &keep), Some(bounded)))
	}
}

impl UnionScores {
	/// The doc ids of up to `limit` hits `listing` has not yet taken, for the branch answering
	/// clause `own`, whose sum may still beat `threshold`, with how many were passed over on the
	/// way: the hits of the clause's posting-block ranges whose bound, added as the sum adds the
	/// clauses with every other clause at its ceiling ([`MatchContext::score_ceiling`]), cannot
	/// beat it are passed over a range at a time ([`MatchContext::take_within_bounds_by`]).
	///
	/// A ceiling bounds a clause's score of a document its terms hold no uncompacted state for.
	/// A document they do hold such state for and that matches the clause is taken by the clause's
	/// own branch, whatever its bounds say there, since every clause of the sum has a branch. One
	/// that carries some of the clause's terms without matching it, under `AND`, is listed by no
	/// branch of the clause, and its score of the clause, which the terms it carries give, is not
	/// bounded by the ceiling: while another clause holds such a document, no range is passed
	/// over. `None`, with no hit taken, then; where another clause bounds nothing, as where the
	/// sort orders the other way or the context cannot bound the branch's clause; and where the
	/// branch's lowest range bound with the other clauses' ceilings may beat the threshold, which
	/// no range can then fall short of.
	#[allow(clippy::too_many_arguments)]
	async fn take_within_ceilings(
		&self,
		ctx: &ExecutionContext,
		listing: &mut FullTextHits,
		shared: &ScanMatch,
		index_id: IndexId,
		own: MatchRef,
		limit: usize,
		threshold: &Value,
	) -> FlowResult<Option<(Vec<DocId>, u64, Option<Vec<Option<f32>>>)>> {
		if self.direction != SortDirection::Desc {
			return Ok(None);
		}
		let mut ceilings: Vec<(MatchRef, f32)> = Vec::with_capacity(self.clauses.len());
		// Every clause of the sum has a branch of its own (no union is ranked by a sum otherwise),
		// and that branch takes every hit matching it that its terms hold uncompacted state for,
		// whatever its bounds say, so such a document another clause's ceiling does not bound is
		// still listed. One carrying the clause's terms without matching it is listed by none.
		for held in &self.clauses {
			if held.clause == own || ceilings.iter().any(|(seen, _)| *seen == held.clause) {
				continue;
			}
			let other = held.index.definition().index_id;
			let Some(op) = held.listed else {
				return Ok(None);
			};
			let Some(unlisted) = held.context.holds_unlisted(other, op) else {
				return Ok(None);
			};
			if unlisted {
				#[cfg(test)]
				UNION_UNLISTED_FALLBACKS.with(|fallbacks| fallbacks.set(fallbacks.get() + 1));
				return Ok(None);
			}
			let Some(ceiling) = held.context.score_ceiling(ctx, other).await? else {
				return Ok(None);
			};
			ceilings.push((held.clause, ceiling));
		}
		// Whether the branch's clause scoring `bound`, with every other clause at its ceiling, may
		// beat the threshold.
		let judge = move |bound: f32| {
			float_sum_with(&self.sum, &|clause| {
				if clause == own {
					Some(bound)
				} else {
					ceilings.iter().find(|(held, _)| *held == clause).map(|(_, ceiling)| *ceiling)
				}
			})
			.is_none_or(|sum| sum_beats(sum, threshold, self.direction, self.single_key))
		};
		// Against a numeric threshold, under the descending sort this take serves (checked above),
		// the judgement only turns from false to true as `bound` rises: the sum adds it in `f64` to
		// the same ceilings, and `f64` addition and the comparison with the threshold keep order.
		// It is then `bound` at or above the lowest bound it accepts, found once by bisecting the
		// finite non-negative floats, rather than a sum per hit; a bound that is negative,
		// infinite or `NaN` is judged as it comes.
		let lowest = matches!(threshold, Value::Number(_)).then(|| lowest_accepted(&judge));
		let judged = judge.clone();
		let beats = move |bound: f32| match lowest {
			Some(lowest) if bound.is_finite() && bound >= 0.0 => {
				lowest.is_some_and(|lowest| bound >= lowest)
			}
			_ => judged(bound),
		};
		#[cfg(debug_assertions)]
		let beats = move |bound: f32| {
			let cut = beats(bound);
			debug_assert_eq!(cut, judge(bound), "the bound {bound} judged by its cutoff");
			cut
		};
		// Where the branch's lowest range bound with the other clauses' ceilings may beat the
		// threshold, every range may, and the hits are taken as they come.
		let Some(floor) = shared.context.score_floor(ctx, index_id).await? else {
			return Ok(None);
		};
		if beats(floor) {
			return Ok(None);
		}
		// A lone term's hits are taken with their scores, each kept only where its own score with
		// every other clause at its ceiling may beat the threshold, as its block's bound may.
		if let Some((doc_ids, scores, passed)) = shared
			.context
			.take_scored_within_by(ctx, index_id, listing.hits_mut(), limit, beats.clone())
			.await?
		{
			#[cfg(test)]
			UNION_RANGE_SKIPS.with(|skips| skips.set(skips.get() + passed as usize));
			return Ok(Some((doc_ids, passed, Some(scores))));
		}
		let taken = shared
			.context
			.take_within_bounds_by(ctx, index_id, listing.hits_mut(), limit, beats)
			.await?;
		#[cfg(test)]
		if let Some((_, passed)) = &taken {
			UNION_RANGE_SKIPS.with(|skips| skips.set(skips.get() + *passed as usize));
		}
		Ok(taken.map(|(doc_ids, passed)| (doc_ids, passed, None)))
	}
}

impl UnionScores {
	/// Cuts the hits not yet listed by the branch answering clause `clause` to
	/// those a sort keeping the highest sums may still keep by the clauses'
	/// ceilings alone, and answers how many were cut.
	///
	/// A clause scores a document its terms hold no uncompacted state for at
	/// most its ceiling ([`MatchContext::score_ceiling`]), and zero where the
	/// document carries none of its terms. The most clauses, taken lowest
	/// ceiling first, whose ceilings, added as the sum adds the clauses'
	/// scores with zero for every other clause, cannot beat `threshold`, bound
	/// the sum of every such document carrying none of the other clauses'
	/// terms. Where the branch's own clause is among them, only the hits
	/// carrying another clause's terms, and those any clause holds uncompacted
	/// state for, may still be kept; as the threshold only tightens, the rest
	/// are cut for good. Of the hits carrying another clause's terms, those
	/// matching it are cut too where the union's own branch for that clause
	/// lists them: the union passes each record once, and that branch judges
	/// such a hit by the same sum, so it is kept or passed over there. Nothing
	/// is cut for a branch whose clause the sum does not add, or where a clause
	/// bounds nothing.
	async fn cut(
		&self,
		ctx: &ExecutionContext,
		listing: &mut FullTextHits,
		clause: MatchRef,
		threshold: &Value,
	) -> FlowResult<u64> {
		// Each clause once, however many times the sum adds it.
		let mut clauses: Vec<&UnionClause> = Vec::with_capacity(self.clauses.len());
		for held in &self.clauses {
			if !clauses.iter().any(|seen| seen.clause == held.clause) {
				clauses.push(held);
			}
		}
		let Some(own) = clauses.iter().position(|held| held.clause == clause) else {
			return Ok(0);
		};
		if self.direction != SortDirection::Desc || clauses.len() < 2 {
			return Ok(0);
		}
		let mut ceilings = Vec::with_capacity(clauses.len());
		for held in &clauses {
			let index_id = held.index.definition().index_id;
			let Some(ceiling) = held.context.score_ceiling(ctx, index_id).await? else {
				return Ok(0);
			};
			ceilings.push(ceiling);
		}
		let mut order: Vec<usize> = (0..ceilings.len()).collect();
		order.sort_by(|a, b| ceilings[*a].total_cmp(&ceilings[*b]));
		let mut passed = vec![false; ceilings.len()];
		for at in order {
			passed[at] = true;
			let bounded: Vec<(MatchRef, Vec<f32>)> = clauses
				.iter()
				.zip(&ceilings)
				.zip(&passed)
				.map(|((held, ceiling), passed)| {
					(
						held.clause,
						vec![if *passed {
							*ceiling
						} else {
							0.0
						}],
					)
				})
				.collect();
			let beats = float_sum_of(&self.sum, &bounded, 0)
				.is_none_or(|bound| sum_beats(bound, threshold, self.direction, self.single_key));
			if beats {
				passed[at] = false;
				break;
			}
		}
		let count = passed.iter().filter(|passed| **passed).count();
		if !passed[own] || count <= listing.passed_clauses {
			return Ok(0);
		}
		let mut kept = RoaringTreemap::new();
		for (held, passed) in clauses.iter().zip(&passed) {
			let index_id = held.index.definition().index_id;
			let Some((carriers, uncompacted)) = held.context.carriers(index_id) else {
				return Ok(0);
			};
			kept |= uncompacted;
			if !passed {
				// A hit the clause's own branch lists is judged there by its whole
				// sum, so this branch need not keep it: only the hits carrying the
				// clause's terms without matching it are this branch's alone.
				match held.listed {
					Some(op) => {
						let Some(matching) = held.context.matching(index_id, op) else {
							return Ok(0);
						};
						kept |= carriers - &*matching;
					}
					None => kept |= carriers,
				}
			}
		}
		listing.passed_clauses = count;
		Ok(listing.hits_mut().retain(&kept))
	}
}

/// Whether a sum of clause scores that comes to `sum` may still beat `threshold`, the first key of
/// the worst row a sort keeping the best rows in `direction` holds ([`cannot_beat`]). A sum is a
/// float, and two numbers compare in value order as the numbers do, so a numeric threshold is
/// compared with the sum without building a value of it.
///
/// [`cannot_beat`]: crate::exec::topk_pushdown::cannot_beat
/// The lowest finite non-negative float `accepts` holds for, where it holds for every float
/// above one it holds for; `None` where it holds for no finite one.
fn lowest_accepted(accepts: &impl Fn(f32) -> bool) -> Option<f32> {
	if !accepts(f32::MAX) {
		return None;
	}
	if accepts(0.0) {
		return Some(0.0);
	}
	// Non-negative floats order as their bits do.
	let (mut rejected, mut accepted) = (0u32, f32::MAX.to_bits());
	while accepted - rejected > 1 {
		let mid = rejected + (accepted - rejected) / 2;
		if accepts(f32::from_bits(mid)) {
			accepted = mid;
		} else {
			rejected = mid;
		}
	}
	Some(f32::from_bits(accepted))
}

fn sum_beats(sum: f64, threshold: &Value, direction: SortDirection, single_key: bool) -> bool {
	// Two floats compare as numbers compare them: by `total_cmp`, but for `NaN` above every
	// other float and the two zeros equal.
	if let Value::Number(Number::Float(threshold)) = threshold {
		let order = match (sum.is_nan(), threshold.is_nan()) {
			(true, true) => std::cmp::Ordering::Equal,
			(true, false) => std::cmp::Ordering::Greater,
			(false, true) => std::cmp::Ordering::Less,
			(false, false) if sum == 0.0 && *threshold == 0.0 => std::cmp::Ordering::Equal,
			(false, false) => sum.total_cmp(threshold),
		};
		return !crate::exec::topk_pushdown::cannot_beat_by(order, direction, single_key);
	}
	if let Value::Number(threshold) = threshold {
		!crate::exec::topk_pushdown::cannot_beat_by(
			Number::Float(sum).cmp(threshold),
			direction,
			single_key,
		)
	} else {
		let sum = Value::Number(Number::Float(sum));
		!crate::exec::topk_pushdown::cannot_beat(threshold, &sum, direction, single_key)
	}
}

/// The sum `sum` comes to for the hit at `at`, its clauses' scores taken from `scored`; `None`
/// where a clause has no score.
///
/// Every clause's score is a float, and two floats add as `Number` adds them, to the float of
/// their sum ([`TryAdd`](crate::val::TryAdd)), so the sum is added in `f64` in the order the
/// expression adds it.
fn float_sum_of(sum: &ScoreSum, scored: &[(MatchRef, Vec<f32>)], at: usize) -> Option<f64> {
	match sum {
		ScoreSum::Clause(clause) => {
			let (_, scores) = scored.iter().find(|(held, _)| held == clause)?;
			Some(f64::from(*scores.get(at)?))
		}
		ScoreSum::Add(left, right) => {
			Some(float_sum_of(left, scored, at)? + float_sum_of(right, scored, at)?)
		}
	}
}

/// A sum of clause scores with each clause found once in the scores it is added from, by its
/// place there, so a hit's sum is added without looking each clause up again
/// ([`float_sum_of`]).
enum ResolvedSum {
	/// The clause at this place in the scores, or none where it has none.
	Clause(Option<usize>),
	Add(Box<ResolvedSum>, Box<ResolvedSum>),
}

impl ResolvedSum {
	/// `sum`, its clauses found in `scored`.
	fn of(sum: &ScoreSum, scored: &[(MatchRef, Vec<f32>)]) -> Self {
		match sum {
			ScoreSum::Clause(clause) => {
				Self::Clause(scored.iter().position(|(held, _)| held == clause))
			}
			ScoreSum::Add(left, right) => {
				Self::Add(Box::new(Self::of(left, scored)), Box::new(Self::of(right, scored)))
			}
		}
	}

	/// [`float_sum_of`] the sum this was resolved from, for the hit at `at` of `scored`: the
	/// same sum, added in the same order.
	fn at(&self, scored: &[(MatchRef, Vec<f32>)], at: usize) -> Option<f64> {
		match self {
			Self::Clause(place) => Some(f64::from(*scored.get((*place)?)?.1.get(at)?)),
			Self::Add(left, right) => Some(left.at(scored, at)? + right.at(scored, at)?),
		}
	}
}

/// The values of `values` whose place `keep` marks, in order: `values` itself where every place
/// is marked.
fn kept_of<T>(values: Vec<T>, keep: &[bool]) -> Vec<T> {
	if keep.iter().all(|keep| *keep) {
		return values;
	}
	values.into_iter().zip(keep).filter(|&(_, &keep)| keep).map(|(value, _)| value).collect()
}

/// The sum `sum` comes to with each clause's score `score` gives it, added as [`float_sum_of`]
/// adds them; `None` where a clause has no score.
fn float_sum_with(sum: &ScoreSum, score: &impl Fn(MatchRef) -> Option<f32>) -> Option<f64> {
	match sum {
		ScoreSum::Clause(clause) => score(*clause).map(f64::from),
		ScoreSum::Add(left, right) => {
			Some(float_sum_with(left, score)? + float_sum_with(right, score)?)
		}
	}
}

/// The doc ids of the records a full-text scan handed on most recently, over an
/// index on `table`'s shared record ↔ doc-ID mapping.
///
/// Within a read-only run a record's doc id in that mapping does not change, so
/// a `MATCHES` over any index of `table` on the same mapping may take a row's
/// doc id from here in place of reading the record's id mapping. A record not
/// held here is read from the mapping as usual. The scan's state and the states
/// of the morsels its rows run in share one cell ([`super::interp::RunShare`]);
/// it holds the last two generations of [`Self::GENERATION`] records, which
/// covers the rows in flight between the scan and the morsels judging them.
/// The morsels read the cell concurrently while only the scan writes it.
pub(crate) struct DocIdHints {
	table: TableName,
	generations: parking_lot::RwLock<HintGenerations>,
}

/// The two generations of hints, keyed by the bytes each record is addressed
/// by ([`identity_bytes`]): a record id key's own comparison is cross-variant
/// (`[1]` and `[1dec]` compare equal), while the two address different records
/// with different doc ids.
#[derive(Default)]
struct HintGenerations {
	current: std::collections::HashMap<Vec<u8>, DocId>,
	previous: std::collections::HashMap<Vec<u8>, DocId>,
}

/// The bytes record key `key` is addressed by, as [`crate::val::RecordIdentity`]
/// compares identities: its lossless encoding, which keeps number variants
/// apart, or its debug spelling, which does too, for a key that will not encode.
fn identity_bytes(key: &crate::val::RecordIdKey) -> Vec<u8> {
	storekey::encode_vec(key).unwrap_or_else(|_| format!("{key:?}").into_bytes())
}

impl DocIdHints {
	/// The most records one generation holds.
	const GENERATION: usize = 1024;

	pub(crate) fn new(table: TableName) -> Self {
		Self {
			table,
			generations: parking_lot::RwLock::new(HintGenerations::default()),
		}
	}

	/// Holds the doc id of each of `hits` that is a record of the hint's table; a
	/// record of another table names no document of the mapping and is passed
	/// over. The keys are encoded before the cell is locked.
	pub(super) fn remember<'a>(&self, hits: impl IntoIterator<Item = (&'a RecordId, DocId)>) {
		let held: Vec<(Vec<u8>, DocId)> = hits
			.into_iter()
			.filter(|(rid, _)| rid.table == self.table)
			.map(|(rid, doc_id)| (identity_bytes(&rid.key), doc_id))
			.collect();
		if held.is_empty() {
			return;
		}
		let mut generations = self.generations.write();
		for (identity, doc_id) in held {
			if generations.current.len() >= Self::GENERATION {
				let generations = &mut *generations;
				std::mem::swap(&mut generations.current, &mut generations.previous);
				generations.current.clear();
			}
			generations.current.insert(identity, doc_id);
		}
	}

	/// The doc id of record `rid` in the table's shared mapping, when held.
	pub(crate) fn doc_id(&self, rid: &RecordId) -> Option<DocId> {
		if rid.table != self.table {
			return None;
		}
		let identity = identity_bytes(&rid.key);
		let generations = self.generations.read();
		generations.current.get(&identity).or_else(|| generations.previous.get(&identity)).copied()
	}
}

/// The records of the next batch of hits a full-text scan of index `index_id`
/// hands on, or `None` once the hits have run out. Where `hints` is given, it
/// holds the doc ids of the records handed on ([`DocIdHints`]); the caller
/// gives it only for a read-only run over an index on the shared mapping.
///
/// A batch is up to `limit` doc ids. Where the program scores
/// the clause the scan answers (`shared`), they are scored first, and where a
/// sort above keeps the best scores, those that cannot beat its `threshold`
/// are passed over ([`admitted`]) before anything else is read of them. Only
/// the rest are resolved to their records, in one batched read, and remembered
/// in the clause's context with their doc ids and scores. A batch every hit of
/// which is passed over hands on no record.
/// The most rows a sort may keep for a scan to seed a floor for it
/// ([`next_records`]'s `seed`): finding the floor holds as many scores as the sort keeps, outside
/// the query's memory accounting.
pub(super) const MOST_SEEDED: usize = 2_048;

/// How many times the rows a sort keeps a scan seeds its floor for where rows may be dropped
/// between them: the floor is the `keep * SPECULATIVE_SEED`-th best score, lifted where fewer than
/// `keep` rows reach the sort.
pub(super) const SPECULATIVE_SEED: usize = 16;

/// How many times as many hits a speculative floor the sort is short of rows under is lowered
/// to the best score of, before it is lifted at [`MOST_SEEDED`].
pub(super) const SPECULATIVE_STEP: usize = 4;

#[allow(clippy::too_many_arguments)]
pub(super) async fn next_records(
	ctx: &ExecutionContext,
	listing: &mut FullTextHits,
	limit: usize,
	shared: Option<&ScanMatch>,
	index_id: IndexId,
	threshold: Option<Threshold<'_>>,
	hints: Option<&DocIdHints>,
	seed: Option<usize>,
) -> FlowResult<Option<Vec<RecordId>>> {
	// Where the sort keeps the best sums of clause scores, the hits carrying only
	// the terms of clauses whose ceilings together cannot beat its threshold are
	// cut before any is taken.
	if let Some(Threshold::Sum(union, threshold, Some(clause))) = &threshold {
		let cut = union.cut(ctx, listing, *clause, threshold).await?;
		#[cfg(test)]
		{
			BLOCK_SKIPS.with(|skips| skips.set(skips.get() + cut as usize));
			UNION_CUTS.with(|cuts| cuts.set(cuts.get() + cut as usize));
		}
		#[cfg(not(test))]
		let _ = cut;
	}
	// Where the sort keeps the best scores of the clause the scan answers, the
	// hits whose posting blocks bound their score below its threshold are
	// passed over a range of blocks at a time, before they are taken.
	// The score of each doc id kept, where reading or bounding a lone clause's hits read it.
	let mut bounded_scores: Option<Vec<Option<f32>>> = None;
	// Whether the hits were taken above a floor, which holds only while every hit at or above it
	// reaches the sort.
	let mut floored = false;
	let bounded = match (&threshold, shared) {
		// Where every hit reaches a sort keeping the best scores of a lone term, they are taken
		// above a floor from the first batch, before the sort publishes a threshold.
		(None, Some(shared)) if shared.scored && seed.is_some() => {
			let taken = shared
				.context
				.take_scored_within_bounds(
					ctx,
					index_id,
					listing.hits_mut(),
					limit,
					None,
					true,
					seed,
				)
				.await?;
			floored = listing.hits_mut().floored();
			taken.map(|(doc_ids, scores, passed)| {
				bounded_scores = Some(scores);
				(doc_ids, passed)
			})
		}
		(Some(Threshold::Single(topk, threshold)), Some(shared))
			if shared.scored && topk.direction == SortDirection::Desc =>
		{
			// A lone term's hits are taken a block at a time with their scores, where its
			// postings answer them all; any other clause's are taken and then scored.
			let taken = shared
				.context
				.take_scored_within_bounds(
					ctx,
					index_id,
					listing.hits_mut(),
					limit,
					Some(threshold),
					topk.single_key,
					seed,
				)
				.await?;
			floored = listing.hits_mut().floored();
			match taken {
				Some((doc_ids, scores, passed)) => {
					bounded_scores = Some(scores);
					Some((doc_ids, passed))
				}
				None => {
					shared
						.context
						.take_within_bounds(
							ctx,
							index_id,
							listing.hits_mut(),
							limit,
							threshold,
							topk.single_key,
						)
						.await?
				}
			}
		}
		// Where the sort keeps the best sums of clause scores, the branch's own clause's blocks
		// pass hits over a range at a time, every other clause taken at its ceiling.
		(Some(Threshold::Sum(union, threshold, Some(own))), Some(shared)) if shared.scored => {
			let taken = union
				.take_within_ceilings(ctx, listing, shared, index_id, *own, limit, threshold)
				.await?;
			taken.map(|(doc_ids, passed, scores)| {
				bounded_scores = scores;
				(doc_ids, passed)
			})
		}
		(Some(Threshold::Single(..) | Threshold::Sum(..)) | None, Some(_) | None) => None,
	};
	let doc_ids = match bounded {
		Some((doc_ids, passed)) => {
			#[cfg(test)]
			BLOCK_SKIPS.with(|skips| skips.set(skips.get() + passed as usize));
			#[cfg(not(test))]
			let _ = passed;
			doc_ids
		}
		None => listing.take_doc_ids(limit),
	};
	if doc_ids.is_empty() {
		return Ok(None);
	}
	super::fuel::tick(ctx, super::fuel::units(doc_ids.len())).await?;
	// Where the sort keeps the best sums of clause scores, the hits whose sum
	// every clause's posting blocks bound below its threshold are passed over
	// before they are scored.
	// Each clause's bound of each doc id kept, where a sum's clauses bounded them.
	let mut union_bounds: Option<Vec<(MatchRef, Vec<f32>)>> = None;
	let doc_ids = match &threshold {
		// A sum over several clauses is bounded by every clause's blocks at once.
		Some(Threshold::Sum(union, threshold, listed))
			if union.direction == SortDirection::Desc =>
		{
			#[cfg(test)]
			let taken = doc_ids.len();
			let (kept, bounds) =
				union.within_bounds_keeping(ctx, doc_ids.clone(), threshold, *listed).await?;
			union_bounds = bounds;
			// The scores the branch took its hits with follow the hits kept, a subsequence of
			// those taken.
			if kept.len() < doc_ids.len()
				&& let Some(scores) = bounded_scores.take()
			{
				let mut kept_at = kept.iter().peekable();
				bounded_scores = Some(
					doc_ids
						.iter()
						.zip(scores)
						.filter(|(doc_id, _)| kept_at.next_if(|kept| *kept == *doc_id).is_some())
						.map(|(_, score)| score)
						.collect(),
				);
			}
			#[cfg(test)]
			BLOCK_SKIPS.with(|skips| skips.set(skips.get() + taken - kept.len()));
			kept
		}
		// A lone clause's hits are bounded once more, each by its terms' exact scores but for
		// its most common term's, whose blocks are left undecoded.
		Some(Threshold::Single(topk, threshold)) if topk.direction == SortDirection::Desc => {
			match shared {
				Some(shared) if shared.scored => {
					#[cfg(test)]
					let taken = doc_ids.len();
					let (kept, scores) = shared
						.context
						.scored_within_term_bounds(
							ctx,
							index_id,
							doc_ids,
							threshold,
							topk.single_key,
						)
						.await?;
					#[cfg(test)]
					BLOCK_SKIPS.with(|skips| skips.set(skips.get() + taken - kept.len()));
					if scores.is_some() {
						bounded_scores = scores;
					}
					kept
				}
				Some(_) | None => doc_ids,
			}
		}
		Some(Threshold::Sum(..) | Threshold::Single(..)) | None => doc_ids,
	};
	if doc_ids.is_empty() {
		return Ok(Some(Vec::new()));
	}
	let scores = match shared {
		// The hits were listed from the shared context's own terms ([`candidates`]), so each
		// carries a word of the query. Those bounding them already scored are not scored again.
		Some(shared) if shared.scored => match bounded_scores {
			Some(mut scores) if scores.len() == doc_ids.len() => {
				let missing: Vec<DocId> = doc_ids
					.iter()
					.zip(&scores)
					.filter(|(_, score)| score.is_none())
					.map(|(doc_id, _)| *doc_id)
					.collect();
				if missing.is_empty() {
					scores.into_iter().collect::<Option<Vec<f32>>>()
				} else {
					match shared.context.scores_of_hits(ctx, index_id, &missing).await? {
						Some(filled) => {
							let mut filled = filled.into_iter();
							for score in &mut scores {
								if score.is_none() {
									*score = filled.next();
								}
							}
							scores.into_iter().collect::<Option<Vec<f32>>>()
						}
						None => None,
					}
				}
			}
			Some(_) | None => shared.context.scores_of_hits(ctx, index_id, &doc_ids).await?,
		},
		Some(_) | None => None,
	};
	// The scores of every clause of a sum, for the doc ids kept, by clause, and the union they
	// were read for.
	let mut clause_scores: Option<Vec<(MatchRef, Vec<f32>)>> = None;
	let mut union_kept: Option<&UnionScores> = None;
	let (doc_ids, scores) = match (threshold, scores) {
		(Some(Threshold::Single(topk, threshold)), Some(scores)) => {
			let (doc_ids, scores) =
				admitted(doc_ids, scores, &threshold, topk.direction, topk.single_key);
			(doc_ids, Some(scores))
		}
		(Some(Threshold::Sum(union, threshold, own)), scores) => {
			// The branch's own clause scored, each hit is bounded once more by that score with
			// every other clause at its bound, and only the hits that may still beat the
			// threshold are scored under the other clauses.
			let (doc_ids, scores) = match (own, scores, union_bounds) {
				(Some(own), Some(scores), Some(mut bounds))
					if union.direction == SortDirection::Desc
						&& scores.len() == doc_ids.len()
						&& bounds.iter().any(|(clause, _)| *clause == own) =>
				{
					for (clause, values) in &mut bounds {
						if *clause == own {
							values.clone_from(&scores);
						}
					}
					let sum = ResolvedSum::of(&union.sum, &bounds);
					let keep: Vec<bool> = (0..doc_ids.len())
						.map(|at| {
							sum.at(&bounds, at).is_none_or(|bound| {
								sum_beats(bound, &threshold, union.direction, union.single_key)
							})
						})
						.collect();
					#[cfg(test)]
					UNION_SCORED_SKIPS.with(|skips| {
						skips.set(skips.get() + keep.iter().filter(|k| !**k).count())
					});
					(kept_of(doc_ids, &keep), Some(kept_of(scores, &keep)))
				}
				(_, scores, _) => (doc_ids, scores),
			};
			if doc_ids.is_empty() {
				return Ok(Some(Vec::new()));
			}
			let own = own.zip(scores.as_deref());
			let scored = union.clause_scores(ctx, &doc_ids, own).await?;
			match scored.as_ref().and_then(|scored| union.sums_of(scored, doc_ids.len())) {
				Some(sums) => {
					let keep: Vec<bool> = sums
						.iter()
						.map(|sum| sum_beats(*sum, &threshold, union.direction, union.single_key))
						.collect();
					let kept = |values: Vec<f32>| -> Vec<f32> {
						values
							.into_iter()
							.zip(&keep)
							.filter(|(_, keep)| **keep)
							.map(|(s, _)| s)
							.collect()
					};
					let scores = scores.map(kept);
					clause_scores = scored.map(|scored| {
						scored.into_iter().map(|(clause, values)| (clause, kept(values))).collect()
					});
					union_kept = Some(union);
					let doc_ids = doc_ids
						.into_iter()
						.zip(&keep)
						.filter(|(_, keep)| **keep)
						.map(|(d, _)| d)
						.collect();
					(doc_ids, scores)
				}
				None => (doc_ids, scores),
			}
		}
		(Some(Threshold::Single(..)) | None, scores) => (doc_ids, scores),
	};
	if doc_ids.is_empty() {
		return Ok(Some(Vec::new()));
	}
	let records = listing.records(&ctx.txn(), &doc_ids).await?;
	// A hit taken above the floor that names no record never reaches the sort, which may then
	// keep a hit the floor passed over: those are taken again before the hits after this batch.
	if floored && records.iter().any(Option::is_none) {
		listing.hits_mut().lift_floor();
	}
	let mut hits = Vec::with_capacity(doc_ids.len());
	let mut resolved = Vec::with_capacity(doc_ids.len());
	for (at, (doc_id, rid)) in doc_ids.into_iter().zip(records).enumerate() {
		if let Some(rid) = rid {
			hits.push((rid, doc_id, scores.as_ref().and_then(|scores| scores.get(at).copied())));
			resolved.push(at);
		}
	}
	if let (Some(union), Some(scored)) = (union_kept, clause_scores) {
		// Only the doc ids that resolved to a record keep their scores.
		let scored: Vec<_> = scored
			.into_iter()
			.map(|(clause, values)| (clause, resolved.iter().map(|at| values[*at]).collect()))
			.collect();
		let rows: Vec<_> = hits.iter().map(|(rid, doc_id, _)| (rid.clone(), *doc_id)).collect();
		union.remember_clause_scores(&scored, &rows);
	}
	if let Some(shared) = shared {
		shared.context.remember(index_id, &hits);
	}
	if let Some(hints) = hints {
		hints.remember(hits.iter().map(|(rid, doc_id, _)| (rid, *doc_id)));
	}
	#[cfg(test)]
	HITS_READ.with(|read| read.set(read.get() + hits.len()));
	Ok(Some(hits.into_iter().map(|(rid, _, _)| rid).collect()))
}

/// The doc ids of `doc_ids` a sort keeping the best rows in `direction` may
/// still keep, with their scores: every one but those whose score, `scores` at
/// the same position, cannot beat `threshold`, the first key of the worst row
/// the sort keeps.
pub(super) fn admitted(
	doc_ids: Vec<DocId>,
	scores: Vec<f32>,
	threshold: &Value,
	direction: SortDirection,
	single_key: bool,
) -> (Vec<DocId>, Vec<f32>) {
	// A score is a float, judged against the threshold as a sum of scores is.
	doc_ids
		.into_iter()
		.zip(scores)
		.filter(|(_, score)| sum_beats(f64::from(*score), threshold, direction, single_key))
		.unzip()
}

/// Every entry of `range`, read a batch at a time.
///
/// Each read asks for no more entries than the fuel left allows
/// ([`super::fuel::batch`]) and charges the entries it returns. A read that
/// answers fewer entries than it asked for has drained the range, so the
/// loop ends on it rather than on a further read that answers none.
pub(super) async fn read_all(
	ctx: &ExecutionContext,
	services: &impl Services,
	mut range: RawRange,
) -> FlowResult<Vec<(Vec<u8>, Vec<u8>)>> {
	let mut out = Vec::new();
	loop {
		let most = super::fuel::batch(INDEX_BATCH_SIZE);
		let batch = services.read_range(&mut range, Direction::Forward, most).await?;
		let read = batch.len();
		out.extend(batch);
		super::fuel::tick(ctx, super::fuel::units(read)).await?;
		if read < most as usize {
			return Ok(out);
		}
	}
}

/// Every key of `range`, read a batch at a time with no value read, as
/// [`read_all`] reads its entries.
pub(super) async fn read_all_keys(
	ctx: &ExecutionContext,
	services: &impl Services,
	mut range: RawRange,
) -> FlowResult<Vec<Vec<u8>>> {
	let mut out = Vec::new();
	loop {
		let most = super::fuel::batch(INDEX_BATCH_SIZE);
		let batch = services.read_range_keys(&mut range, Direction::Forward, most).await?;
		let read = batch.len();
		out.extend(batch);
		super::fuel::tick(ctx, super::fuel::units(read)).await?;
		if read < most as usize {
			return Ok(out);
		}
	}
}

fn decode<V: KVValue<KeyContext = ()>>(bytes: &[u8]) -> FlowResult<V> {
	V::kv_decode_value(bytes, ()).map_err(ControlFlow::Err)
}

#[cfg(all(test, feature = "kv-mem"))]
mod tests {
	use super::*;
	use crate::catalog::providers::TableProvider;
	use crate::exec::operators::test_util::TestDb;
	use crate::exec::vm::services::EngineServices;

	/// More documents carrying the term than one read takes, each written by a
	/// statement of its own, so each leaves the term a change batch of its own.
	const DOCS: usize = INDEX_BATCH_SIZE as usize + 100;

	/// A term with more uncompacted change batches than one read takes is
	/// read whole: every batch once, in key order, by both the entry and the
	/// key read, and the match answers every document.
	#[tokio::test]
	async fn a_term_read_crosses_batches_and_misses_none() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		for i in 0..DOCS {
			setup.push_str(&format!(" CREATE d:{i} SET body = 'hello world';"));
		}
		// No maintenance task runs, so no compaction folds the batches.
		let db = TestDb::quiescent(&setup, false).await;
		let ctx = db.exec_ctx().await;
		let db_ctx = ctx.database().expect("a database context");
		let table = TableName::from("d");
		let def = ctx
			.txn()
			.expect_tb_index(db_ctx.ns_ctx.ns.namespace_id, db_ctx.db.database_id, &table, "d_body")
			.await
			.expect("the index");
		let index = IndexRef::new(std::slice::from_ref(def.as_ref()), 0);
		let services = EngineServices::new(&ctx);
		let fti = services.open_full_text(&table, &index).await.expect("the index opens");
		let plan = fti
			.plan_query(&StreamingAnalyzerFunction::new(&ctx), "hello".to_owned())
			.await
			.expect("the query plans");
		let reads = &plan.reads()[0];

		let entries = read_all(&ctx, &services, reads.batches.clone().into()).await.expect("read");
		let keys =
			read_all_keys(&ctx, &services, reads.batches.clone().into()).await.expect("read");
		assert_eq!(entries.len(), DOCS, "one change batch per committed statement");
		assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0), "in key order, once each");
		let entry_keys: Vec<_> = entries.into_iter().map(|(key, _)| key).collect();
		assert_eq!(keys, entry_keys, "the key read answers the entry read's keys");
		let none =
			read_all_keys(&ctx, &services, reads.changes.clone().into()).await.expect("read");
		assert!(none.is_empty(), "no per-document change key is written");

		let ds = db.datastore();
		let session = TestDb::owner();
		let count = |sql: &'static str| {
			let session = &session;
			async move {
				let mut responses = ds.execute(sql, session, None).await.expect("the query runs");
				responses.remove(0).result.expect("a count")
			}
		};
		assert_eq!(
			count("SELECT count() FROM d WHERE body @@ 'hello' GROUP ALL").await,
			count("SELECT count() FROM d GROUP ALL").await,
			"the match answers every document"
		);
	}
	/// A statement that scores, orders by and highlights the clause its scan
	/// answers reads the query's terms once: the scan reads them, and every
	/// call reads the scan's. Nor does a call read a row's doc id or score it:
	/// it takes the doc id the scan listed the row with, and the score the scan
	/// computed for the row's batch.
	#[tokio::test]
	async fn a_scored_scan_reads_its_terms_once() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25 HIGHLIGHTS; \
			 CREATE d:1 SET body = 'hello world'; \
			 CREATE d:2 SET body = 'hello hello there'; \
			 CREATE d:3 SET body = 'goodbye';",
			false,
		)
		.await;
		let sql = "SELECT id, search::score(1) AS s, search::highlight('<b>', '</b>', 1) AS h \
			FROM d WHERE body @1@ 'hello' ORDER BY s DESC";
		crate::exec::function::TERM_READS.with(|reads| reads.set(0));
		crate::exec::function::DOC_ID_READS.with(|reads| reads.set(0));
		crate::exec::function::ROW_SCORES.with(|scores| scores.set(0));
		let mut responses =
			db.datastore().execute(sql, &TestDb::owner(), None).await.expect("the query runs");
		let rows = responses.remove(0).result.expect("rows");
		assert_eq!(crate::exec::function::TERM_READS.with(|reads| reads.get()), 1);
		assert_eq!(
			crate::exec::function::DOC_ID_READS.with(|reads| reads.get()),
			0,
			"every call takes the doc id the scan listed its row with"
		);
		assert_eq!(
			crate::exec::function::ROW_SCORES.with(|scores| scores.get()),
			0,
			"every score is the one the scan computed with its row's batch"
		);
		let surrealdb_types::Value::Array(rows) = rows else {
			panic!("the statement answers an array of rows: {rows:?}");
		};
		assert_eq!(rows.len(), 2, "two documents carry the term: {rows:?}");
		for row in rows.iter() {
			let surrealdb_types::Value::Object(row) = row else {
				panic!("each row is an object: {row:?}");
			};
			assert!(
				matches!(row.get("s"), Some(surrealdb_types::Value::Number(_))),
				"each row is scored: {row:?}"
			);
			assert!(
				matches!(row.get("h"), Some(surrealdb_types::Value::String(h)) if h.contains("<b>hello</b>")),
				"each row is highlighted: {row:?}"
			);
		}
	}
	/// The scores of a ranked `AND` of clauses on two indexes, answered by a fused bitmap, read no
	/// row's doc id from the index: each call takes the doc id the bitmap scan resolved the row's
	/// record from, and scores the row as each clause's own scan scores it.
	#[tokio::test]
	async fn a_fused_scan_hands_its_doc_ids_to_the_scores() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', title = 'red cat'; \
			 CREATE d:2 SET body = 'hello hello there', title = 'red red dog'; \
			 CREATE d:3 SET body = 'goodbye', title = 'red'; \
			 CREATE d:4 SET body = 'hello again', title = 'red fox'; \
			 CREATE d:5 SET body = 'farewell', title = 'red'; \
			 CREATE d:6 SET body = 'so long', title = 'green';",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		let fused = "SELECT id, search::score(1) AS b, search::score(2) AS t FROM d \
			WHERE body @1@ 'hello' AND title @2@ 'red' ORDER BY id";
		let plan = format!("{:?}", run("EXPLAIN SELECT id, search::score(1) AS b, search::score(2) AS t FROM d WHERE body @1@ 'hello' AND title @2@ 'red' ORDER BY id").await);
		assert!(plan.contains("BitmapScan"), "{plan}");
		crate::exec::function::DOC_ID_READS.with(|reads| reads.set(0));
		let rows = run(fused).await;
		assert_eq!(
			crate::exec::function::DOC_ID_READS.with(|reads| reads.get()),
			0,
			"every score takes the doc id the bitmap scan resolved its row from"
		);
		let body =
			run("SELECT id, search::score(1) AS b FROM d WHERE body @1@ 'hello' ORDER BY id").await;
		let title =
			run("SELECT id, search::score(2) AS t FROM d WHERE title @2@ 'red' ORDER BY id").await;
		let (
			surrealdb_types::Value::Array(rows),
			surrealdb_types::Value::Array(body),
			surrealdb_types::Value::Array(title),
		) = (rows, body, title)
		else {
			panic!("each statement answers an array of rows");
		};
		assert_eq!(rows.len(), 3, "three documents carry both terms: {rows:?}");
		for row in rows.iter() {
			let surrealdb_types::Value::Object(row) = row else {
				panic!("each row is an object: {row:?}");
			};
			let id = row.get("id");
			let score_of = |rows: &surrealdb_types::Array, field: &str| {
				rows.iter()
					.find_map(|other| {
						if let surrealdb_types::Value::Object(other) = other
							&& other.get("id") == id
						{
							other.get(field).cloned()
						} else {
							None
						}
					})
					.expect("the row is a hit of the clause alone")
			};
			assert_eq!(row.get("b").cloned(), Some(score_of(&body, "b")), "{row:?}");
			assert_eq!(row.get("t").cloned(), Some(score_of(&title, "t")), "{row:?}");
		}
	}

	/// Two `MATCHES` over the same field with different queries are each a branch of the fused
	/// bitmap: the intersection holds the documents carrying both, and no residual filter judges
	/// either of them again.
	#[tokio::test]
	async fn two_matches_on_one_field_are_both_fused() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', title = 'red cat'; \
			 CREATE d:2 SET body = 'hello there', title = 'red dog'; \
			 CREATE d:3 SET body = 'hello again', title = 'blue cat'; \
			 CREATE d:4 SET body = 'goodbye', title = 'red cat';",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		let plan = run("EXPLAIN SELECT id FROM d \
			WHERE body @@ 'hello' AND title @@ 'red' AND title @@ 'cat'")
		.await;
		assert_eq!(plan.matches("BitmapFullTextScan").count(), 3, "{plan}");
		assert!(!plan.contains("Filter"), "{plan}");
		let fused = run("SELECT id FROM d \
			WHERE body @@ 'hello' AND title @@ 'red' AND title @@ 'cat' ORDER BY id")
		.await;
		let scanned = run("SELECT id FROM d WITH NOINDEX WHERE string::contains(body, 'hello') \
			AND string::contains(title, 'red') AND string::contains(title, 'cat') ORDER BY id")
		.await;
		assert_eq!(fused, scanned);
		assert!(fused.contains("Number(1)") && !fused.contains("Number(2)"), "{fused}");
		// The same query under another boolean operator lists other documents, so it is a
		// branch of its own: `red OR cat` holds d:1 to d:4, `red AND cat` only d:1 and d:4.
		let plan = run("EXPLAIN SELECT id FROM d \
			WHERE body @@ 'hello' AND title @OR@ 'red cat' AND title @AND@ 'red cat'")
		.await;
		assert_eq!(plan.matches("BitmapFullTextScan").count(), 3, "{plan}");
		assert!(!plan.contains("Filter"), "{plan}");
		let fused = run("SELECT id FROM d \
			WHERE body @@ 'hello' AND title @OR@ 'red cat' AND title @AND@ 'red cat' ORDER BY id")
		.await;
		assert!(fused.contains("Number(1)") && !fused.contains("Number(2)"), "{fused}");
		assert!(!fused.contains("Number(3)") && !fused.contains("Number(4)"), "{fused}");
	}

	/// A sort keeping the best sums of the scores of an `AND` of clauses on two indexes, answered
	/// by a fused bitmap, has the bitmap read pass over the doc ids whose sum cannot enter its top
	/// k before their records are read, and keeps the rows the same sort keeps without a limit.
	#[tokio::test]
	async fn a_fused_scan_passes_over_doc_ids_that_cannot_enter_the_top_k() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25;",
		);
		for at in 0..400u32 {
			let body = match at % 4 {
				0 => "hello hello world",
				1 => "hello there",
				2 => "hello again and again and again",
				_ => "goodbye",
			};
			let title = match at % 3 {
				0 => "red red cat",
				1 => "red dog in a very long title",
				_ => "blue",
			};
			setup.push_str(&format!(
				" CREATE d:{at} SET body = '{body} w{at}', title = '{title} t{at}', n = {at};"
			));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		let plan = run("EXPLAIN SELECT *, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' AND title @2@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		assert!(plan.contains("BitmapScan") && plan.contains("topk_pushdown"), "{plan}");
		let all = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' AND title @2@ 'red' ORDER BY s DESC LIMIT 1000")
		.await;
		crate::exec::vm::host::BITMAP_RESOLVED.with(|resolved| resolved.set(0));
		let bounded = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' AND title @2@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		let resolved = crate::exec::vm::host::BITMAP_RESOLVED.with(|resolved| resolved.get());
		// Once the sort has a threshold, the rows take both clauses' scores from the batch that
		// judged them: only the rows read before it score a clause themselves.
		crate::exec::function::ROW_SCORES.with(|scores| scores.set(0));
		run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' AND title @2@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		let rescored = crate::exec::function::ROW_SCORES.with(|scores| scores.get());
		assert!(rescored <= 50, "{rescored} row scores were computed again");
		// Rows tied on the key may be kept in any order, so the scores are compared.
		let scores = |rows: &str| -> Vec<String> {
			rows.split("Float(")
				.skip(1)
				.map(|rest| rest.split(')').next().unwrap_or("").to_owned())
				.collect()
		};
		assert_eq!(scores(&bounded), scores(&all)[..5].to_vec(), "{bounded}");
		let both =
			run("SELECT count() FROM d WHERE body @@ 'hello' AND title @@ 'red' GROUP ALL").await;
		assert!(both.contains("Int(200)"), "{both}");
		assert!(resolved < 100, "{resolved} of the intersection's 200 doc ids were resolved");
		// A child of the `AND` no score names only narrows the intersection.
		let plan = run("EXPLAIN SELECT *, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND title @@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		assert!(plan.contains("BitmapScan") && plan.contains("topk_pushdown"), "{plan}");
		let all = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND title @@ 'red' ORDER BY s DESC LIMIT 1000")
		.await;
		let bounded = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND title @@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		assert_eq!(scores(&bounded), scores(&all)[..5].to_vec(), "{bounded}");
	}

	/// A sort keeping the best sums of the scores of an `OR` whose branch is an `AND`, answered by
	/// a union of posting bitmaps, has the bitmap read pass over the doc ids whose sum cannot
	/// enter its top k, with no residual filter left to judge the union's rows, and keeps the rows
	/// the same sort keeps without a limit. An `OR` of single clauses stays a streaming union.
	#[tokio::test]
	async fn a_fused_union_passes_over_doc_ids_that_cannot_enter_the_top_k() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25;",
		);
		for at in 0..400u32 {
			let body = match at % 4 {
				0 => "hello hello world",
				1 => "hello there",
				2 => "hello again and again and again",
				_ => "goodbye",
			};
			let title = match at % 5 {
				0 => "red red cat",
				1 => "red dog in a very long title",
				2 => "blue blue",
				_ => "green",
			};
			setup.push_str(&format!(
				" CREATE d:{at} SET body = '{body} w{at}', title = '{title} t{at}', n = {at};"
			));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		let plan = run("EXPLAIN SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE (body @1@ 'hello' AND title @@ 'red') OR title @2@ 'blue' \
			ORDER BY s DESC LIMIT 5")
		.await;
		assert!(
			plan.contains("BitmapScan")
				&& plan.contains("BitmapAnd")
				&& plan.contains("topk_pushdown"),
			"{plan}"
		);
		assert!(!plan.contains("Filter"), "{plan}");
		let all = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE (body @1@ 'hello' AND title @@ 'red') OR title @2@ 'blue' ORDER BY s DESC")
		.await;
		crate::exec::vm::host::BITMAP_RESOLVED.with(|resolved| resolved.set(0));
		let bounded = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE (body @1@ 'hello' AND title @@ 'red') OR title @2@ 'blue' \
			ORDER BY s DESC LIMIT 5")
		.await;
		let resolved = crate::exec::vm::host::BITMAP_RESOLVED.with(|resolved| resolved.get());
		// Rows tied on the key may be kept in any order, so the scores are compared.
		let scores = |rows: &str| -> Vec<String> {
			rows.split("Float(")
				.skip(1)
				.map(|rest| rest.split(')').next().unwrap_or("").to_owned())
				.collect()
		};
		assert_eq!(scores(&bounded), scores(&all)[..5].to_vec(), "{bounded}");
		let union = run("SELECT count() FROM d WITH NOINDEX \
			WHERE (string::contains(body, 'hello') AND string::contains(title, 'red')) \
			OR string::contains(title, 'blue') GROUP ALL")
		.await;
		assert!(union.contains("Int(200)"), "{union}");
		assert_eq!(scores(&all).len(), 200, "{all}");
		assert!(resolved < 100, "{resolved} of the union's 200 doc ids were resolved");
		// An `OR` of single clauses keeps the streaming union and its own pushdown.
		let plan = run("EXPLAIN SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' OR title @2@ 'blue' ORDER BY s DESC LIMIT 5")
		.await;
		assert!(plan.contains("UnionIndexScan") && plan.contains("topk_pushdown"), "{plan}");
	}

	/// The hints answer for a record of their own table only: a record of
	/// another table with the same key is neither held nor answered.
	#[test]
	fn hints_hold_and_answer_records_of_their_table_alone() {
		let rid = |table: &str, key: i64| RecordId {
			table: TableName::from(table),
			key: crate::val::RecordIdKey::Number(key),
		};
		let hints = DocIdHints::new(TableName::from("t1"));
		hints.remember([(&rid("t2", 1), 7), (&rid("t1", 2), 8)]);
		assert_eq!(hints.doc_id(&rid("t1", 1)), None, "another table's record is not held");
		assert_eq!(hints.doc_id(&rid("t2", 1)), None, "another table's record is not answered");
		assert_eq!(hints.doc_id(&rid("t1", 2)), Some(8));
	}

	/// A `MATCHES` judging a row a full-text scan produced in a read-only
	/// statement takes the doc id the scan resolved the row from, over the same
	/// index or another index of the table on the shared doc-id mapping, and
	/// answers as reading the mapping would. A statement that writes reads the
	/// mapping for every row.
	#[tokio::test]
	async fn a_match_on_a_scanned_row_takes_the_doc_id_the_scan_resolved() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_tag ON d FIELDS tag FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', tag = 'x'; \
			 CREATE d:2 SET body = 'hello there', tag = 'y'; \
			 CREATE d:3 SET body = 'world', tag = 'x'; \
			 CREATE d:4 SET body = 'hello world again', tag = 'x'; \
			 CREATE d:[1] SET body = 'alpha beta', tag = 'x'; \
			 CREATE d:[1dec] SET body = 'alpha gamma', tag = 'y'; \
			 CREATE d:[2] SET body = 'alpha beta', tag = 'y'; \
			 CREATE d:[2f] SET body = 'alpha gamma', tag = 'x';",
			false,
		)
		.await;
		let ds = db.datastore();
		let session = TestDb::owner();
		let run = |sql: &'static str| {
			let session = &session;
			async move {
				crate::exec::vm::matches::MATCHES_DOC_ID_READS.with(|reads| reads.set(0));
				let mut responses = ds.execute(sql, session, None).await.expect("the query runs");
				let value = responses.remove(0).result.expect("a value");
				(value, crate::exec::vm::matches::MATCHES_DOC_ID_READS.with(|reads| reads.get()))
			}
		};
		let (expected, _) = run("RETURN [1, 4]").await;
		for sql in [
			"SELECT VALUE record::id(id) FROM d WHERE body @@ 'hello' AND body @@ 'world'",
			"SELECT VALUE record::id(id) FROM d WHERE body @@ 'hello' AND tag @@ 'x'",
			"SELECT VALUE record::id(id) FROM d WHERE tag @@ 'x' AND body @@ 'hello'",
		] {
			let (rows, reads) = run(sql).await;
			assert_eq!(format!("{rows:?}"), format!("{expected:?}"), "{sql}");
			assert_eq!(reads, 0, "every row's doc id is the scan's: {sql}");
		}
		// Record ids whose keys compare equal across number variants address
		// different records, each judged by its own document.
		for (sql, want) in [
			(
				"SELECT VALUE record::id(id) FROM d WHERE body @@ 'alpha' AND body @@ 'beta'",
				"RETURN [[1], [2]]",
			),
			(
				"SELECT VALUE record::id(id) FROM d WHERE body @@ 'alpha' AND body @@ 'gamma'",
				"RETURN [[1dec], [2f]]",
			),
		] {
			let (want, _) = run(want).await;
			let (rows, reads) = run(sql).await;
			assert_eq!(format!("{rows:?}"), format!("{want:?}"), "{sql}");
			assert_eq!(reads, 0, "every row's doc id is the scan's: {sql}");
		}
		let (rows, reads) = run("UPDATE d SET seen = true WHERE body @@ 'hello' AND tag @@ 'x' \
			 RETURN VALUE record::id(id)")
		.await;
		assert_eq!(format!("{rows:?}"), format!("{expected:?}"));
		assert!(reads > 0, "a statement that writes reads each row's doc id");
	}
	/// The scores a scan computes with its batches are the scores each row
	/// gets scored alone: the same statement with the scan taken out of the
	/// plan (`WITH NOINDEX`) scores every row in `search::score` itself.
	#[tokio::test]
	async fn batch_scores_are_the_scores_rows_get_alone() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world'; \
			 CREATE d:2 SET body = 'hello hello there'; \
			 CREATE d:3 SET body = 'world without end'; \
			 CREATE d:4 SET body = 'goodbye'; \
			 CREATE d:5 SET body = 'hello world hello world hello';",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		crate::exec::function::ROW_SCORES.with(|scores| scores.set(0));
		let scanned = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello world' ORDER BY id")
		.await;
		assert_eq!(crate::exec::function::ROW_SCORES.with(|scores| scores.get()), 0);
		let alone = run("SELECT id, search::score(1) AS s FROM d WITH NOINDEX \
			WHERE body @1@ 'hello world' ORDER BY id")
		.await;
		assert!(crate::exec::function::ROW_SCORES.with(|scores| scores.get()) > 0);
		assert_eq!(scanned, alone);
	}
	/// A row no scan scored is scored once however many calls score it: the
	/// first remembers its score for the rest.
	#[tokio::test]
	async fn a_row_is_scored_once_by_the_calls_that_score_it() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world'; \
			 CREATE d:2 SET body = 'hello there'; \
			 CREATE d:3 SET body = 'goodbye';",
			false,
		)
		.await;
		crate::exec::function::ROW_SCORES.with(|scores| scores.set(0));
		let mut responses = db
			.datastore()
			.execute(
				"SELECT search::score(1) AS a, search::score(1) * 2 AS b FROM d WITH NOINDEX \
				 WHERE body @1@ 'hello'",
				&TestDb::owner(),
				None,
			)
			.await
			.expect("runs");
		let rows = responses.remove(0).result.expect("rows");
		let surrealdb_types::Value::Array(rows) = rows else {
			panic!("the statement answers an array of rows: {rows:?}");
		};
		assert_eq!(rows.len(), 2, "{rows:?}");
		assert_eq!(
			crate::exec::function::ROW_SCORES.with(|scores| scores.get()),
			2,
			"one score per row, not per call"
		);
	}
	/// A sort keeping the best sums of the scores of an `OR` of clauses on two indexes, answered
	/// by an index union, scores no row again once it has a threshold: each branch's batch reads
	/// every clause's score of its hits, and the calls on the rows take them.
	#[tokio::test]
	async fn a_union_hands_every_clause_score_to_its_rows() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25;",
		);
		for at in 0..300u32 {
			let body = match at % 3 {
				0 => "hello hello world",
				1 => "hello there and more",
				_ => "goodbye",
			};
			let title = match at % 4 {
				0 => "red red cat",
				1 => "red dog",
				_ => "blue",
			};
			setup.push_str(&format!(
				" CREATE d:{at} SET body = '{body} w{at}', title = '{title} t{at}';"
			));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		let plan = run("EXPLAIN SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' OR title @2@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		assert!(plan.contains("UnionIndexScan") && plan.contains("topk_pushdown"), "{plan}");
		let all = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' OR title @2@ 'red' ORDER BY s DESC")
		.await;
		crate::exec::function::ROW_SCORES.with(|scores| scores.set(0));
		let bounded = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE body @1@ 'hello' OR title @2@ 'red' ORDER BY s DESC LIMIT 5")
		.await;
		let rescored = crate::exec::function::ROW_SCORES.with(|scores| scores.get());
		let scores = |rows: &str| -> Vec<String> {
			rows.split("Float(")
				.skip(1)
				.map(|rest| rest.split(')').next().unwrap_or("").to_owned())
				.collect()
		};
		assert_eq!(scores(&bounded), scores(&all)[..5].to_vec(), "{bounded}");
		// Only the rows of the first batch, read before the sort keeps five rows and publishes a
		// threshold, score a clause their branch does not answer themselves.
		assert!(rescored <= 5, "{rescored} rows scored a clause again");
	}

	/// A threshold pushed beneath a residual filter that compares fields of the row keeps the rows
	/// the same sort keeps without a limit, and has the scan pass hits over unread.
	#[tokio::test]
	async fn a_threshold_passes_under_a_residual_that_cannot_raise() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		for at in 0..600u32 {
			let body = match at % 3 {
				0 => "hello hello world",
				1 => "hello there and some more words here",
				_ => "hello again",
			};
			setup.push_str(&format!(" CREATE d:{at} SET body = '{body} w{at}', n = {at};"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		let plan = run("EXPLAIN SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND n > 100 ORDER BY s DESC LIMIT 5")
		.await;
		assert!(plan.contains("topk_pushdown: score"), "{plan}");
		let all = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND n > 100 ORDER BY s DESC")
		.await;
		HITS_READ.with(|read| read.set(0));
		let bounded = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND n > 100 ORDER BY s DESC LIMIT 5")
		.await;
		let read = HITS_READ.with(|read| read.get());
		let scores = |rows: &str| -> Vec<String> {
			rows.split("Float(")
				.skip(1)
				.map(|rest| rest.split(')').next().unwrap_or("").to_owned())
				.collect()
		};
		assert_eq!(scores(&all).len(), 499, "{all}");
		assert_eq!(scores(&bounded), scores(&all)[..5].to_vec(), "{bounded}");
		assert!(read < 499, "{read} of the 600 hits were read");
		// Ties on the score are broken by the record id, a field of the row each hit's record
		// is: the threshold keeps every hit tied with it, and the rows kept are the first rows of
		// the unbounded sort, in order.
		let plan = run("EXPLAIN SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND n > 100 ORDER BY s DESC, id LIMIT 5")
		.await;
		assert!(plan.contains("topk_pushdown: score"), "{plan}");
		let all = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND n > 100 ORDER BY s DESC, id")
		.await;
		let bounded = run("SELECT id, search::score(1) AS s FROM d \
			WHERE body @1@ 'hello' AND n > 100 ORDER BY s DESC, id LIMIT 5")
		.await;
		let ids = |rows: &str| -> Vec<String> {
			rows.split("key: Number(")
				.skip(1)
				.map(|rest| rest.split(')').next().unwrap_or("").to_owned())
				.collect()
		};
		assert_eq!(ids(&all).len(), 499, "{all}");
		assert_eq!(ids(&bounded), ids(&all)[..5].to_vec(), "{bounded}");
	}

	/// A sort under a literal `LIMIT` ordered first by the score of the clause
	/// the full-text scan answers has the scan reject hits by its threshold;
	/// any other order, no limit, or an op a rejected hit would skip that may
	/// raise leaves the scan as it is.
	#[tokio::test]
	async fn a_bounded_sort_by_the_clause_score_pushes_its_threshold_into_the_scan() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', n = 1; \
			 DEFINE PARAM $guarded VALUE true PERMISSIONS NONE;",
			false,
		)
		.await;
		let explain = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("a plan"))
			}
		};
		let pushed = [
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC, n LIMIT 2 START 1",
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC, id LIMIT 2",
			// A residual conjunct that compares a field of the row raises for no row.
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 AND n > 0 AND n != 3 ORDER BY s DESC LIMIT 2",
			// Nor does a disjunction of such comparisons.
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 AND (n > 0 OR n < -5) ORDER BY s DESC LIMIT 2",
		];
		for sql in pushed {
			let plan = explain(sql).await;
			assert!(plan.contains("topk_pushdown: score"), "{sql}\n{plan}");
		}
		let kept = [
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC",
			"EXPLAIN SELECT id, search::score(1) * 2 AS s FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, n FROM d WHERE body @1@ 'hello' ORDER BY n DESC LIMIT 2",
			// A residual conjunct that may raise would go unjudged for a hit rejected unread.
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 AND <int> n > 0 ORDER BY s DESC LIMIT 2",
			// So would a parameter whose stored permission may deny it, past a short-circuit.
			"EXPLAIN SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			 AND (n > 0 OR $guarded) ORDER BY s DESC LIMIT 2",
			// A call with more arguments than the clause raises however it is answered.
			"EXPLAIN SELECT id, search::score(1, 2) AS s FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC LIMIT 2",
			// So would a later sort key that may raise.
			"EXPLAIN SELECT id, search::score(1) AS s, <int> n AS m FROM d WHERE body @1@ 'hello' \
			 ORDER BY s DESC, m LIMIT 2",
		];
		for sql in kept {
			let plan = explain(sql).await;
			assert!(plan.contains("FullTextScan"), "{sql}\n{plan}");
			assert!(!plan.contains("topk_pushdown: score"), "{sql}\n{plan}");
		}
	}
	/// A hit is passed over only when its score cannot beat the threshold: a
	/// tie is passed over only when the order has a single key, and a better
	/// score is kept with its doc id.
	#[test]
	fn a_threshold_passes_over_only_hits_that_cannot_beat_it() {
		let doc_ids = vec![1, 2, 3];
		let scores = vec![1.0, 2.0, 3.0];
		let threshold = Value::Number(Number::Float(2.0));
		assert_eq!(
			admitted(doc_ids.clone(), scores.clone(), &threshold, SortDirection::Desc, true),
			(vec![3], vec![3.0]),
			"worse and tied are passed over"
		);
		assert_eq!(
			admitted(doc_ids.clone(), scores.clone(), &threshold, SortDirection::Desc, false),
			(vec![2, 3], vec![2.0, 3.0]),
			"a tie may still win on a later key"
		);
		assert_eq!(
			admitted(doc_ids, scores, &threshold, SortDirection::Asc, true),
			(vec![1], vec![1.0]),
			"ascending keeps the lower scores"
		);
	}

	/// A score is judged against a numeric threshold as the value comparison judges it: whatever
	/// the threshold's kind, the direction and whether the order has a single key, including a tie,
	/// zero against negative zero and a NaN threshold.
	#[test]
	fn a_score_is_judged_against_a_number_as_values_are() {
		let scores = vec![0.0f32, -0.0, 1.0, 1.5, 2.0, 3.0, f32::NAN];
		let doc_ids: Vec<DocId> = (0..scores.len() as u64).collect();
		let thresholds = [
			Value::Number(Number::Float(2.0)),
			Value::Number(Number::Float(0.0)),
			Value::Number(Number::Float(-0.0)),
			Value::Number(Number::Float(f64::NAN)),
			Value::Number(Number::Int(2)),
			Value::Number(Number::Int(1)),
			Value::Number(Number::Decimal(rust_decimal::Decimal::new(15, 1))),
			Value::None,
		];
		for threshold in &thresholds {
			for direction in [SortDirection::Asc, SortDirection::Desc] {
				for single_key in [true, false] {
					let expected: Vec<DocId> = doc_ids
						.iter()
						.zip(&scores)
						.filter(|(_, score)| {
							let score = Value::Number(Number::Float(f64::from(**score)));
							!crate::exec::topk_pushdown::cannot_beat(
								threshold, &score, direction, single_key,
							)
						})
						.map(|(doc_id, _)| *doc_id)
						.collect();
					let (kept, _) =
						admitted(doc_ids.clone(), scores.clone(), threshold, direction, single_key);
					assert_eq!(kept, expected, "{threshold:?} {direction:?} {single_key}");
				}
			}
		}
	}

	/// A sum of clause scores comes to the value adding the scores as values gives, bit for bit,
	/// in the order the expression adds them, whatever the scores: zeros of either sign, an
	/// infinity (an unbounded clause) and a NaN.
	#[test]
	fn a_sum_of_scores_adds_as_values_add() {
		fn reference(sum: &ScoreSum, scored: &[(MatchRef, Vec<f32>)], at: usize) -> Option<Value> {
			match sum {
				ScoreSum::Clause(clause) => {
					let (_, scores) = scored.iter().find(|(held, _)| held == clause)?;
					Some(Value::Number(Number::Float(f64::from(*scores.get(at)?))))
				}
				ScoreSum::Add(left, right) => crate::fnc::operate::add(
					reference(left, scored, at)?,
					reference(right, scored, at)?,
				)
				.ok(),
			}
		}
		let values = [0.0f32, -0.0, 0.1, 1.0 / 3.0, 7.5, 1e30, f32::MAX, f32::INFINITY, f32::NAN];
		let column = |shift: usize| -> Vec<f32> {
			(0..values.len() * values.len())
				.map(|at| values[(at / values.len().pow(shift as u32)) % values.len()])
				.collect()
		};
		let scored = vec![(1, column(0)), (2, column(1)), (3, column(0))];
		let clause = |n| Box::new(ScoreSum::Clause(n));
		let sums = [
			ScoreSum::Clause(2),
			ScoreSum::Add(clause(1), clause(2)),
			ScoreSum::Add(Box::new(ScoreSum::Add(clause(1), clause(2))), clause(3)),
			ScoreSum::Add(clause(3), Box::new(ScoreSum::Add(clause(2), clause(1)))),
		];
		for sum in &sums {
			for at in 0..scored[0].1.len() {
				let got =
					float_sum_of(sum, &scored, at).map(|sum| Value::Number(Number::Float(sum)));
				let want = reference(sum, &scored, at);
				match (&got, &want) {
					(
						Some(Value::Number(Number::Float(g))),
						Some(Value::Number(Number::Float(w))),
					) => {
						assert_eq!(g.to_bits(), w.to_bits(), "{sum:?} at {at}");
					}
					_ => assert_eq!(got, want, "{sum:?} at {at}"),
				}
			}
		}
		assert_eq!(float_sum_of(&ScoreSum::Clause(9), &scored, 0), None, "a clause with no scores");
		// Resolved once, a sum adds each hit's scores as it does looked up afresh, bit for bit.
		let missing = ScoreSum::Add(clause(1), clause(9));
		for sum in sums.iter().chain([&missing]) {
			let resolved = ResolvedSum::of(sum, &scored);
			for at in 0..=scored[0].1.len() {
				assert_eq!(
					resolved.at(&scored, at).map(f64::to_bits),
					float_sum_of(sum, &scored, at).map(f64::to_bits),
					"{sum:?} at {at}"
				);
			}
		}
	}

	/// A sum is judged against a threshold as the value comparison judges it: whatever the
	/// threshold's kind, the direction and whether the order has a single key.
	#[test]
	fn a_sum_is_judged_against_a_threshold_as_values_are() {
		let sums = [0.0f64, -0.0, 1.5, 2.0, 3.25, f64::INFINITY, f64::NAN];
		let thresholds = [
			Value::Number(Number::Float(2.0)),
			Value::Number(Number::Float(-0.0)),
			Value::Number(Number::Float(f64::NAN)),
			Value::Number(Number::Float(f64::INFINITY)),
			Value::Number(Number::Int(2)),
			Value::Number(Number::Decimal(rust_decimal::Decimal::new(325, 2))),
			Value::None,
		];
		for threshold in &thresholds {
			for direction in [SortDirection::Asc, SortDirection::Desc] {
				for single_key in [true, false] {
					for sum in sums {
						let value = Value::Number(Number::Float(sum));
						assert_eq!(
							sum_beats(sum, threshold, direction, single_key),
							!crate::exec::topk_pushdown::cannot_beat(
								threshold, &value, direction, single_key,
							),
							"{sum} {threshold:?} {direction:?} {single_key}"
						);
					}
				}
			}
		}
	}

	/// The setup of a table of `count` documents each carrying `hello` once in
	/// a body whose length, and so whose score, is its own, in an order that is
	/// not the order of the scores; `n` numbers them and `keep` flags every
	/// other one. As many documents again and a half carry no `hello`, so the
	/// term is rare enough to weigh well above the scores' rounding: a term
	/// every document carries weighs next to nothing, and its scores would
	/// differ by less than a threshold can tell apart.
	fn scored_corpus(count: usize) -> String {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		// Each document's padding, and so its score's rank, shuffled with a
		// fixed seed: the order the scan reads the hits in has nothing to do
		// with the order of their scores.
		let mut paddings: Vec<usize> = (0..count).collect();
		let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
		for at in (1..paddings.len()).rev() {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			paddings.swap(at, (seed % (at as u64 + 1)) as usize);
		}
		for (i, padding) in paddings.into_iter().enumerate() {
			let body = format!("hello{}", " x".repeat(padding));
			setup.push_str(&format!(
				" CREATE d:{i} SET body = '{body}', n = {i}, keep = {};",
				i % 2 == 0
			));
		}
		for j in 0..count + count / 2 {
			setup.push_str(&format!(
				" CREATE d:{} SET body = 'filler', n = -1, keep = false;",
				count + j
			));
		}
		setup
	}

	/// A bounded sort by the clause's score answers what the same statement
	/// answers with no index (where no threshold reaches a scan), while the
	/// scan reads far fewer records than the clause matches.
	///
	/// The scan's pipeline runs serially, so each row reaches the sort as it is
	/// read and the sort publishes its threshold once it holds the rows it
	/// keeps.
	#[tokio::test]
	async fn a_score_threshold_keeps_the_answer_and_reads_fewer_records() {
		const COUNT: usize = 300;
		let db = TestDb::quiescent(&scored_corpus(COUNT), false).await;
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		for (clause, tail) in
			[("", "LIMIT 5"), ("", "LIMIT 5 START 3"), (" AND keep = true", "LIMIT 5")]
		{
			let indexed = format!(
				"SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello'{clause} \
				 ORDER BY s DESC {tail}"
			);
			let unindexed = format!(
				"SELECT id, search::score(1) AS s FROM d WITH NOINDEX \
				 WHERE body @1@ 'hello'{clause} ORDER BY s DESC {tail}"
			);
			HITS_READ.with(|read| read.set(0));
			let answer = run(indexed.clone()).await;
			let read = HITS_READ.with(|read| read.get());
			assert_eq!(answer, run(unindexed).await, "{indexed}");
			if clause.is_empty() {
				assert!(read < COUNT / 4, "{indexed}: {read} of {COUNT} records read");
			}
		}
	}

	/// A ranked scan of a lone term whose rows read their records passes over the hits scoring
	/// below the best `LIMIT + START`-th where every row reaches the sort, as one building its rows
	/// from ids does: it answers what the scan answers behind a filter admitting every row, and
	/// resolves no more hits than those scoring the k-th score or above. Where rows are dropped
	/// between the scan and the sort, by a filter or by the table's permission for a record user,
	/// the scores kept are those reading every row gives.
	#[tokio::test]
	async fn a_scan_reading_records_passes_over_hits_below_its_kth_score_where_every_row_reaches_the_sort()
	 {
		// Twenty documents for each of twenty body lengths, and so for each of twenty scores. A
		// record user sees the documents whose `n` is not a multiple of three.
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS PERMISSIONS FOR select WHERE n % 3 != 0; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25 HIGHLIGHTS; \
			 DEFINE ACCESS user ON DATABASE TYPE RECORD; \
			 DEFINE TABLE user SCHEMALESS PERMISSIONS FULL; \
			 CREATE user:alice;",
		);
		for i in 0..400 {
			let body = format!("hello{}", " x".repeat((i * 7) % 20));
			setup.push_str(&format!(" CREATE d:{i} SET body = '{body}', n = {i}, c = 1;"));
		}
		for j in 400..1000 {
			setup.push_str(&format!(" CREATE d:{j} SET body = 'filler', n = -1, c = 1;"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let user = crate::dbs::Session::for_record(
			"test",
			"test",
			"user",
			crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", "alice")),
		);
		let run = |sql: String, session: crate::dbs::Session| {
			let db = &db;
			async move {
				HITS_READ.with(|read| read.set(0));
				let mut responses =
					db.datastore().execute(&sql, &session, None).await.expect("runs");
				let rows = responses.remove(0).result.expect("rows");
				(rows, HITS_READ.with(|read| read.get()))
			}
		};
		for projection in [
			"*",
			"id, n",
			"id, search::highlight('<b>', '</b>', 1) AS h",
			"id, string::concat('n', <string> n) AS t, (SELECT VALUE c FROM ONLY $parent.id) AS c",
		] {
			for tail in ["LIMIT 1", "LIMIT 10", "LIMIT 25", "LIMIT 5 START 37"] {
				let seeded = format!(
					"SELECT {projection}, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
					 ORDER BY s DESC {tail}"
				);
				let filtered = format!(
					"SELECT {projection}, search::score(1) AS s FROM d \
					 WHERE body @1@ 'hello' AND n >= 0 ORDER BY s DESC {tail}"
				);
				let (answer, read) = run(seeded.clone(), TestDb::owner()).await;
				let (expected, read_filtered) = run(filtered, TestDb::owner()).await;
				assert_eq!(answer, expected, "{seeded}");
				let keep: usize =
					tail.split_whitespace().filter_map(|word| word.parse::<usize>().ok()).sum();
				assert!(read <= keep + 20, "{seeded}: {read} hits read for {keep}");
				assert!(read <= read_filtered, "{seeded}: {read} read, {read_filtered} filtered");
			}
		}
		// A sort key that may fail runs on every row the sort is handed, so no floor passes rows
		// over for one: the sort pushes no threshold down past such a key, and the analysis admits
		// a highlight in the projection alone.
		let keyed = "SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
		             ORDER BY s DESC, search::highlight('<b>', '</b>', 1) LIMIT 10";
		let (answer, read) = run(keyed.to_owned(), TestDb::owner()).await;
		let (expected, _) =
			run(keyed.replace("'hello' ", "'hello' AND n >= 0 "), TestDb::owner()).await;
		assert_eq!(answer, expected, "{keyed}");
		assert!(read > 30, "{keyed}: {read} hits read, as if under a floor");
		// Rows dropped between the scan and the sort leave no floor. Every row reads `c`, which is
		// the same in each, so rows of tied scores are alike and the answers compare whole.
		for tail in ["LIMIT 1", "LIMIT 10", "LIMIT 25", "LIMIT 5 START 37"] {
			for (clause, session) in [
				(" AND n >= 300", TestDb::owner()),
				("", user.clone()),
				(" AND n >= 300", user.clone()),
			] {
				let indexed = format!(
					"SELECT c, search::score(1) AS s FROM d WHERE body @1@ 'hello'{clause} \
					 ORDER BY s DESC {tail}"
				);
				let unindexed = format!(
					"SELECT c, search::score(1) AS s FROM d WITH NOINDEX \
					 WHERE body @1@ 'hello'{clause} ORDER BY s DESC {tail}"
				);
				let answer = run(indexed.clone(), session.clone()).await.0;
				assert_eq!(answer, run(unindexed, session.clone()).await.0, "{indexed}");
			}
		}
	}

	/// A read in an order index's order is taken where the hits are many against the walk to fill
	/// the sort, never where there are none, and the bound holds at the extremes of every input.
	#[test]
	fn a_read_in_order_is_taken_where_the_hits_outweigh_the_walk() {
		assert!(reads_in_order(165_000, 10, 200_000));
		assert!(!reads_in_order(3_000, 10, 200_000));
		assert!(!reads_in_order(0, 10, 0));
		assert!(!reads_in_order(u64::MAX, usize::MAX, u64::MAX));
		assert!(reads_in_order(u64::MAX, 1, 1));
	}

	/// A scan behind a filter that may raise reads every hit: a read in an order index's order
	/// would end before the filter judged a hit whose key the sort no longer takes, and so before
	/// it raised.
	#[tokio::test]
	async fn a_scan_behind_a_fallible_filter_reads_every_hit_in_doc_id_order() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_n ON d FIELDS n;",
		);
		for i in 0..600 {
			setup.push_str(&format!(" CREATE d:{i} SET body = 'hello', n = {i}, t = 1;"));
		}
		// The last hit by `n` descending, which no read in the index's order reaches.
		setup.push_str(" CREATE d:low SET body = 'hello', n = -1, t = 'oops';");
		for j in 600..1000 {
			setup.push_str(&format!(" CREATE d:{j} SET body = 'filler', n = {j}, t = 1;"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		ORDERED_READS.with(|reads| reads.set(0));
		let sql =
			"SELECT id, n FROM d WHERE body @1@ 'hello' AND <int> t >= 0 ORDER BY n DESC LIMIT 5";
		let mut responses =
			db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
		assert!(responses.remove(0).result.is_err(), "the filter raises on d:low");
		assert_eq!(ORDERED_READS.with(|reads| reads.get()), 0, "read in the index's order");
	}

	/// A scan of a query matching many records under a sort bounded by a field an index orders by
	/// reads its hits in that index's order, and answers what a scan reading every record answers:
	/// in either direction, past a `START`, behind a filter, by a second key and over records with
	/// no value for the key. A query matching few records reads them in doc-id order.
	#[tokio::test]
	async fn a_scan_of_many_hits_under_a_sort_an_index_orders_by_reads_them_in_its_order() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_n ON d FIELDS n;",
		);
		for i in 0..600 {
			let body = if i % 200 == 7 {
				"hello rare"
			} else {
				"hello"
			};
			if i % 50 == 3 {
				setup.push_str(&format!(" CREATE d:{i} SET body = '{body}';"));
			} else {
				setup.push_str(&format!(
					" CREATE d:{i} SET body = '{body}', n = {};",
					(i * 37) % 600
				));
			}
		}
		for j in 600..1000 {
			setup.push_str(&format!(" CREATE d:{j} SET body = 'filler', n = {j};"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: String| {
			let db = &db;
			async move {
				ORDERED_READS.with(|reads| reads.set(0));
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				let rows = responses.remove(0).result.expect("rows");
				(rows, ORDERED_READS.with(|reads| reads.get()))
			}
		};
		for (term, ordered) in [("hello", true), ("rare", false)] {
			for (filter, order, tail) in [
				("", "n DESC", "LIMIT 5"),
				("", "n ASC", "LIMIT 5"),
				("", "n DESC", "LIMIT 3 START 4"),
				(" AND n < 300", "n DESC", "LIMIT 5"),
				("", "n DESC, id DESC", "LIMIT 5"),
				("", "n ASC", "LIMIT 20"),
			] {
				let indexed = format!(
					"SELECT id, n FROM d WHERE body @1@ '{term}'{filter} ORDER BY {order} {tail}"
				);
				let unindexed = format!(
					"SELECT id, n FROM d WITH NOINDEX WHERE body @1@ '{term}'{filter} \
					 ORDER BY {order} {tail}"
				);
				let (answer, reads) = run(indexed.clone()).await;
				assert_eq!(answer, run(unindexed).await.0, "{indexed}");
				assert_eq!(reads > 0, ordered, "{indexed}: {reads} reads in the index's order");
			}
		}
		// A score the projection reads takes the doc id the read found each hit by.
		let scored = "SELECT id, n, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
		              ORDER BY n DESC LIMIT 5";
		crate::exec::function::DOC_ID_READS.with(|reads| reads.set(0));
		let (_, reads) = run(scored.to_owned()).await;
		assert!(reads > 0, "{scored}: read in the index's order");
		assert_eq!(crate::exec::function::DOC_ID_READS.with(|reads| reads.get()), 0, "{scored}");
	}

	/// A ranked scan of a lone term behind a filter seeds a speculative floor, a multiple of the
	/// rows the sort keeps: where enough rows pass the filter above it, the sort fills from the
	/// hits at or above it alone; where too few do, the floor is lifted and the hits it passed over
	/// are taken again. Either way the answer is what reading every row gives.
	#[tokio::test]
	async fn a_filtered_scan_lifts_a_speculative_floor_the_sort_is_short_of() {
		// Twenty documents for each of twenty body lengths, and so for each of twenty scores.
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		for i in 0..400 {
			let body = format!("hello{}", " x".repeat((i * 7) % 20));
			setup.push_str(&format!(" CREATE d:{i} SET body = '{body}', n = {i}, c = 1;"));
		}
		for j in 400..1000 {
			setup.push_str(&format!(" CREATE d:{j} SET body = 'filler', n = -1, c = 1;"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let run = |sql: String| {
			let db = &db;
			async move {
				HITS_READ.with(|read| read.set(0));
				SPECULATIVE_LIFTS.with(|lifts| lifts.set(0));
				SPECULATIVE_LOWERS.with(|lowers| lowers.set(0));
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				let rows = responses.remove(0).result.expect("rows");
				let short =
					SPECULATIVE_LIFTS.with(|l| l.get()) + SPECULATIVE_LOWERS.with(|l| l.get());
				(rows, HITS_READ.with(|read| read.get()), short)
			}
		};
		// Every row reads `c`, the same in each, so rows of tied scores are alike and the answers
		// compare whole.
		for (filter, lifts) in [("n >= 200", false), ("n >= 390", true), ("n = 7", true)] {
			for tail in ["LIMIT 1", "LIMIT 3", "LIMIT 2 START 2"] {
				let indexed = format!(
					"SELECT c, search::score(1) AS s FROM d WHERE body @1@ 'hello' AND {filter} \
					 ORDER BY s DESC {tail}"
				);
				let unindexed = format!(
					"SELECT c, search::score(1) AS s FROM d WITH NOINDEX \
					 WHERE body @1@ 'hello' AND {filter} ORDER BY s DESC {tail}"
				);
				let (answer, read, lifted) = run(indexed.clone()).await;
				assert_eq!(answer, run(unindexed).await.0, "{indexed}");
				assert_eq!(lifted > 0, lifts, "{indexed}: {lifted} floors lowered or lifted");
				if !lifts {
					assert!(read < 200, "{indexed}: {read} hits read");
				}
			}
		}
	}

	/// A ranked scan of a lone term whose every hit reaches the sort, the rows built from their
	/// ids, passes over from the first batch the hits scoring below the best `LIMIT +
	/// START`-th: it answers what the same scan answers when a residual filter admitting every
	/// row stands between it and the sort, ties at that score included, while it resolves no
	/// more hits than those scoring it or above.
	#[tokio::test]
	async fn a_scan_whose_every_hit_reaches_the_sort_passes_over_those_below_its_kth_score() {
		// Twenty documents for each of twenty body lengths, and so for each of twenty scores.
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		for i in 0..400 {
			let body = format!("hello{}", " x".repeat((i * 7) % 20));
			setup.push_str(&format!(" CREATE d:{i} SET body = '{body}', n = {i};"));
		}
		for j in 400..1000 {
			setup.push_str(&format!(" CREATE d:{j} SET body = 'filler', n = -1;"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		// Compacted, the term's hits are its posting blocks' alone.
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let run = |sql: String| {
			let db = &db;
			async move {
				HITS_READ.with(|read| read.set(0));
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				let rows = responses.remove(0).result.expect("rows");
				(rows, HITS_READ.with(|read| read.get()))
			}
		};
		for tail in ["LIMIT 1", "LIMIT 10", "LIMIT 20", "LIMIT 25", "LIMIT 5 START 37", "LIMIT 400"]
		{
			let seeded = format!(
				"SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
				 ORDER BY s DESC {tail}"
			);
			let filtered = format!(
				"SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' AND n >= 0 \
				 ORDER BY s DESC {tail}"
			);
			let (answer, read) = run(seeded.clone()).await;
			let (expected, read_filtered) = run(filtered).await;
			assert_eq!(answer, expected, "{seeded}");
			// The k-th best score is shared by twenty documents at most, so no more are read
			// than k and the twenty of a tie, against the hits a threshold from the sort reads.
			let keep: usize =
				tail.split_whitespace().filter_map(|word| word.parse::<usize>().ok()).sum();
			assert!(read <= keep + 20, "{seeded}: {read} hits read for {keep}");
			assert!(read <= read_filtered, "{seeded}: {read} read, {read_filtered} filtered");
			// A filter dropping rows between the scan and the sort leaves no floor: the scores
			// kept are those reading every row gives, ties ordered as they may be.
			let selective = format!(
				"SELECT search::score(1) AS s FROM d WHERE body @1@ 'hello' AND n >= 300 \
				 ORDER BY s DESC {tail}"
			);
			let unindexed = format!(
				"SELECT search::score(1) AS s FROM d WITH NOINDEX \
				 WHERE body @1@ 'hello' AND n >= 300 ORDER BY s DESC {tail}"
			);
			assert_eq!(run(selective.clone()).await.0, run(unindexed).await.0, "{selective}");
		}
		// Scans of one clause in one statement, keeping different counts, each answer as they
		// do with no floor.
		let scan = |tail: &str| {
			format!(
				"SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
				 ORDER BY s DESC {tail}"
			)
		};
		for (first, second) in
			[("LIMIT 1", "LIMIT 25"), ("LIMIT 25", "LIMIT 1"), ("LIMIT 3", "LIMIT 5 START 37")]
		{
			let both = format!("RETURN [({}), ({})]", scan(first), scan(second));
			let alone = format!(
				"RETURN [({}), ({})]",
				scan(first),
				scan(second).replace("'hello'", "'hello' AND n >= 0")
			);
			assert_eq!(run(both.clone()).await.0, run(alone).await.0, "{both}");
		}
	}

	/// A full-text scan whose rows are read for their `id` alone builds them from its hits' record
	/// ids, and answers as reading the records would; one whose rows are read for another field, or
	/// are judged by a table permission or a residual filter, reads its records.
	#[tokio::test]
	async fn a_scan_read_for_ids_alone_builds_its_rows_from_the_ids() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', n = 1; \
			 CREATE d:2 SET body = 'hello there', n = 2; \
			 CREATE d:3 SET body = 'goodbye', n = 3; \
			 CREATE d:4 SET body = 'hello again', n = 4; \
			 DELETE d:4;",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				crate::exec::vm::host::ID_BUILT_ROWS.with(|built| built.set(0));
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				let rows = responses.remove(0).result.expect("rows");
				(
					format!("{rows:?}"),
					crate::exec::vm::host::ID_BUILT_ROWS.with(|built| built.get()),
				)
			}
		};
		let (ids, built) = run("SELECT id FROM d WHERE body @@ 'hello'").await;
		let (scanned, _) =
			run("SELECT id FROM d WITH NOINDEX WHERE string::contains(body, 'hello')").await;
		assert_eq!(ids, scanned, "the rows are those reading the records gives");
		assert_eq!(built, 2, "both rows are built from their ids");
		let (limited, built) = run("SELECT id FROM d WHERE body @@ 'hello' LIMIT 1").await;
		let (limited_scanned, _) =
			run("SELECT id FROM d WITH NOINDEX WHERE string::contains(body, 'hello') LIMIT 1")
				.await;
		assert_eq!(limited, limited_scanned, "a paged read answers as reading the records would");
		assert!(built >= 1, "a paged read builds its rows from their ids");
		let (_, built) = run("SELECT id, n FROM d WHERE body @@ 'hello'").await;
		assert_eq!(built, 0, "a row read for another field reads its record");
		let (filtered, built) = run("SELECT id FROM d WHERE body @@ 'hello' AND n > 1").await;
		assert_eq!(built, 0, "a residual filter reads the record");
		assert!(filtered.contains("Number(2)") && !filtered.contains("Number(1)"), "{filtered}");
		// A score reads the record id alone; the residual `n > 0` admits every row and has the same
		// query read its records.
		let (scored, built) =
			run("SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello'").await;
		let (scored_read, _) =
			run("SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' AND n > 0").await;
		assert_eq!(scored, scored_read, "a scored row answers as reading the record would");
		assert_eq!(built, 2, "a row read for its id and score is built from the id");
		let (ranked, built) = run(
			"SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' ORDER BY s DESC LIMIT 1",
		)
		.await;
		let (ranked_read, _) =
			run("SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' AND n > 0 \
			 ORDER BY s DESC LIMIT 1")
			.await;
		assert_eq!(ranked, ranked_read, "a ranked row answers as reading the record would");
		assert!(built >= 1, "a ranked read for ids and scores builds its rows from the ids");
		let (_, built) = run("SELECT id FROM d WHERE body @1@ 'hello' ORDER BY n LIMIT 1").await;
		assert_eq!(built, 0, "a sort by another field reads the record");
		let (_, built) = run(
			"SELECT id, search::highlight('<b>', '</b>', 1) AS h FROM d WHERE body @1@ 'hello'",
		)
		.await;
		assert_eq!(built, 0, "a highlight reads the record");
	}

	/// A bounded sort by a sum of clause scores over an `OR` of clauses, a lone
	/// clause's score included, has the index union of the clauses' full-text
	/// scans reject hits by it, the `OR` the union answers dropped; one whose key
	/// is not such a sum, or reads a clause the union does not answer, does not.
	#[tokio::test]
	async fn a_bounded_sort_by_a_sum_of_clause_scores_pushes_its_threshold_into_the_union() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', title = 'hello', n = 1;",
			false,
		)
		.await;
		let explain = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("a plan"))
			}
		};
		let pushed = [
			"EXPLAIN SELECT id, search::score(1) + search::score(2) AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, search::score(1) + search::score(2) AS s FROM d \
			 WHERE body @1@ 'hello' OR title @2@ 'hello' ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, search::score(2) AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, (search::score(2) + search::score(1)) + search::score(2) AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC LIMIT 2",
		];
		for sql in pushed {
			let plan = explain(sql).await;
			assert!(plan.contains("UnionIndexScan"), "{sql}\n{plan}");
			assert!(plan.contains("topk_pushdown: score"), "{sql}\n{plan}");
			assert!(!plan.contains("Filter"), "{sql}\n{plan}");
		}
		let kept = [
			"EXPLAIN SELECT id, search::score(1) + search::score(2) AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC",
			"EXPLAIN SELECT id, search::score(1) + 1 AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, search::score(1) - search::score(2) AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, search::score(1) + search::score(3) AS s FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC LIMIT 2",
			"EXPLAIN SELECT id, search::score(1) + search::score(2) AS s, <int> n AS m FROM d \
			 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC, m LIMIT 2",
		];
		for sql in kept {
			let plan = explain(sql).await;
			assert!(!plan.contains("topk_pushdown: score"), "{sql}\n{plan}");
		}
	}

	/// A bounded sort by the sum of two clauses' scores over their `OR` answers
	/// what the same statement answers with no index, while the union's
	/// branches read far fewer records than the clauses match.
	#[tokio::test]
	async fn a_summed_score_threshold_keeps_the_answer_and_reads_fewer_records() {
		const COUNT: usize = 300;
		let mut setup = scored_corpus(COUNT);
		// Every third document carries `world` too, at a frequency of its own,
		// and as many again carry `world` alone.
		for i in (0..COUNT).step_by(3) {
			setup.push_str(&format!(
				" UPDATE d:{i} SET body = string::concat(body, '{}');",
				" world".repeat(1 + i % 4)
			));
		}
		for j in 0..COUNT / 3 {
			setup.push_str(&format!(
				" CREATE d:{} SET body = 'world{}', n = -2, keep = false;",
				10_000 + j,
				" y".repeat(j % 11)
			));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		// A lone clause's score is zero for every hit of the other branch, so its
		// threshold rises only as the first branch meets hits of its clause.
		let matched = COUNT + COUNT / 3;
		for (sum, tail, bound) in [
			("search::score(1) + search::score(2)", "LIMIT 5", matched / 4),
			("search::score(2) + search::score(1)", "LIMIT 5 START 3", matched / 4),
			("search::score(2)", "LIMIT 5", matched / 2),
		] {
			let indexed = format!(
				"SELECT id, {sum} AS s FROM d WHERE body @1@ 'hello' OR body @2@ 'world' \
				 ORDER BY s DESC {tail}"
			);
			let unindexed = format!(
				"SELECT id, {sum} AS s FROM d WITH NOINDEX \
				 WHERE body @1@ 'hello' OR body @2@ 'world' ORDER BY s DESC {tail}"
			);
			HITS_READ.with(|read| read.set(0));
			let answer = run(indexed.clone()).await;
			let read = HITS_READ.with(|read| read.get());
			assert_eq!(answer, run(unindexed).await, "{indexed}");
			assert!(read < bound, "{indexed}: {read} of {matched} records read");
		}
	}

	/// A branch whose own clause can no longer beat the threshold alone passes
	/// over the hits the other clause's branch lists, but keeps a hit carrying
	/// a word of that clause without matching it, which no other branch lists:
	/// here d, carrying `x` but not `y`, reached only by the `common` branch
	/// after the `x y` hits before it have raised the threshold.
	#[tokio::test]
	async fn a_cut_branch_keeps_a_hit_only_it_lists() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:a1 SET body = 'common x y x y'; \
			 CREATE d:a2 SET body = 'common x y x'; \
			 CREATE d:a3 SET body = 'common x y filler filler filler filler filler filler';",
		);
		for i in 0..100 {
			setup.push_str(&format!(" CREATE d:b{i:03} SET body = 'common filler';"));
		}
		setup.push_str(" CREATE d:z SET body = 'common x x x x';");
		let db = TestDb::quiescent(&setup, false).await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		let all = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			 WHERE body @1@ 'common' OR body @2@ 'x y' ORDER BY s DESC")
		.await;
		UNION_CUTS.with(|cuts| cuts.set(0));
		let top = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			 WHERE body @1@ 'common' OR body @2@ 'x y' ORDER BY s DESC LIMIT 3")
		.await;
		assert!(UNION_CUTS.with(|cuts| cuts.get()) > 0, "the `common` branch is cut");
		let ids = |rows: &surrealdb_types::Value, k: usize| -> Vec<String> {
			let surrealdb_types::Value::Array(rows) = rows else {
				panic!("rows: {rows:?}");
			};
			rows.iter().take(k).map(|row| format!("{row:?}")).collect()
		};
		// The shape the test relies on: z is among the top three by its sum.
		assert!(ids(&all, 3).iter().any(|row| row.contains("\"z\"")), "{all:?}");
		assert_eq!(ids(&top, 3), ids(&all, 3));
	}

	/// A ranked union's top k is the one every hit judged by its sum gives,
	/// whichever order the clauses are written in and whether a clause is one
	/// word or several: a branch that cuts the hits another branch lists keeps
	/// those it alone lists, such as a hit carrying a word of an `AND` clause
	/// without matching it.
	#[tokio::test]
	async fn a_ranked_union_keeps_the_top_k_its_sums_give() {
		let words = ["apple", "berry", "cherry", "damson"];
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
		let mut next = |bound: u64| {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			seed % bound
		};
		for i in 0..400 {
			let mut body = Vec::new();
			for _ in 0..1 + next(6) {
				// The first word is common, the rest ever rarer.
				let at = (next(16) as f64).sqrt() as usize;
				body.push(words[at.min(words.len() - 1)]);
			}
			body.push("filler");
			setup.push_str(&format!(" CREATE d:{i} SET body = '{}';", body.join(" ")));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		let sums = |rows: &surrealdb_types::Value| -> Vec<String> {
			let surrealdb_types::Value::Array(rows) = rows else {
				panic!("rows: {rows:?}");
			};
			rows.iter()
				.map(|row| {
					let surrealdb_types::Value::Object(row) = row else {
						panic!("row: {row:?}");
					};
					match row.get("s") {
						Some(surrealdb_types::Value::Number(n)) => {
							format!("{:.4}", n.to_f64().unwrap_or_default())
						}
						other => panic!("s: {other:?}"),
					}
				})
				.collect()
		};
		for (one, two) in [
			("apple", "berry"),
			("berry", "apple"),
			("apple", "berry cherry"),
			("berry cherry", "apple"),
			("apple berry", "damson"),
		] {
			let filter = format!("body @1@ '{one}' OR body @2@ '{two}'");
			let all = run(format!(
				"SELECT search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
				 ORDER BY s DESC"
			))
			.await;
			let all = sums(&all);
			for k in [1, 3, 10] {
				let top = run(format!(
					"SELECT search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC LIMIT {k}"
				))
				.await;
				assert_eq!(sums(&top), all[..k.min(all.len())], "{filter} LIMIT {k}");
			}
		}
	}

	/// A ranked union's branches pass their own clause's hits over a posting-block range at a
	/// time, every other clause at its ceiling, and keep the top k the sums give: here the
	/// `berry` branch alone lists the documents reaching the top by their `apple` score.
	/// The lowest float a judgement rising with its input accepts is found by bisection: the
	/// smallest accepted, zero where every float is, and none where none is.
	#[test]
	fn the_lowest_accepted_bound_is_the_smallest_one_accepted() {
		for cut in [1.0e-30f32, 0.25, 1.0, 1.5, 7.123_456, 3.0e30] {
			let lowest = lowest_accepted(&|bound: f32| bound >= cut);
			assert_eq!(lowest, Some(cut), "cut at {cut}");
		}
		// A sum judged against a threshold, as a union branch judges its bounds.
		let threshold = 2.5f64;
		let judge = |bound: f32| f64::from(bound) + 0.3f64 > threshold;
		let lowest = lowest_accepted(&judge).expect("accepted");
		assert!(judge(lowest));
		assert!(!judge(f32::from_bits(lowest.to_bits() - 1)));
		assert_eq!(lowest_accepted(&|_: f32| true), Some(0.0));
		assert_eq!(lowest_accepted(&|_: f32| false), None);
		// Infinity is no finite float: a judgement accepting it alone accepts none of them, and an
		// infinite bound is judged by the sum.
		assert_eq!(lowest_accepted(&|bound: f32| bound == f32::INFINITY), None);
	}

	#[tokio::test]
	async fn a_ranked_union_passes_over_ranges_and_keeps_the_top_k() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
		let mut next = |bound: u64| {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			seed % bound
		};
		for i in 0..3000 {
			let mut body = Vec::new();
			if i < 5 {
				// The documents scoring highest for `berry` alone come first.
				body.extend(["berry", "berry", "berry", "filler"]);
			} else if i == 1500 || i == 2500 {
				// Two reach the top by `apple` beside one `berry`: only the `berry`
				// branch lists them once `apple` alone cannot beat the threshold.
				body.extend(["berry", "apple", "apple", "filler"]);
			} else {
				if i % 3 == 0 {
					body.push("berry");
					body.extend(std::iter::repeat_n("filler", (30 + next(30)) as usize));
				}
				if i % 3 == 1 {
					body.push("apple");
					body.extend(std::iter::repeat_n("filler", (30 + next(30)) as usize));
				}
			}
			body.push("filler");
			setup.push_str(&format!(" CREATE d:{i} SET body = '{}';", body.join(" ")));
		}
		let db = TestDb::quiescent(&setup, false).await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		let sums = |rows: &surrealdb_types::Value| -> Vec<String> {
			let surrealdb_types::Value::Array(rows) = rows else {
				panic!("rows: {rows:?}");
			};
			rows.iter()
				.map(|row| {
					let surrealdb_types::Value::Object(row) = row else {
						panic!("row: {row:?}");
					};
					match row.get("s") {
						Some(surrealdb_types::Value::Number(n)) => {
							format!("{:.5}", n.to_f64().unwrap_or_default())
						}
						other => panic!("s: {other:?}"),
					}
				})
				.collect()
		};
		UNION_RANGE_SKIPS.with(|skips| skips.set(0));
		UNION_SCORED_SKIPS.with(|skips| skips.set(0));
		for (one, two) in [("apple", "berry"), ("berry", "apple")] {
			let filter = format!("body @1@ '{one}' OR body @2@ '{two}'");
			let all = sums(
				&run(format!(
					"SELECT search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC"
				))
				.await,
			);
			for k in [1, 2, 4] {
				let indexed = format!(
					"SELECT id, search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC, id LIMIT {k}"
				);
				let top = run(indexed.clone()).await;
				assert_eq!(sums(&top), all[..k], "{indexed}");
				let unindexed = run(format!(
					"SELECT id, search::score(1) + search::score(2) AS s FROM d WITH NOINDEX \
					 WHERE {filter} ORDER BY s DESC, id LIMIT {k}"
				))
				.await;
				assert_eq!(top, unindexed, "{indexed}");
			}
		}
		assert!(
			UNION_RANGE_SKIPS.with(|skips| skips.get()) > 0,
			"a branch passed hits over a range at a time"
		);
		assert!(
			UNION_SCORED_SKIPS.with(|skips| skips.get()) > 0,
			"a branch passed hits over by its own clause's score"
		);
		// Documents written since the compaction leave both clauses uncompacted state, which
		// no ceiling bounds: a branch takes those documents whatever their bounds say, and still
		// passes the other hits over a range at a time.
		for (id, body) in [
			(7, "apple apple apple berry filler"),
			(9, "berry berry berry apple filler"),
			(12, "filler filler"),
			(3001, "apple berry filler"),
		] {
			run(format!("UPSERT d:{id} SET body = '{body}'")).await;
		}
		UNION_RANGE_SKIPS.with(|skips| skips.set(0));
		UNION_UNLISTED_FALLBACKS.with(|fallbacks| fallbacks.set(0));
		for (one, two) in [("apple", "berry"), ("berry", "apple")] {
			let filter = format!("body @1@ '{one}' OR body @2@ '{two}'");
			let all = sums(
				&run(format!(
					"SELECT search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC"
				))
				.await,
			);
			for k in [1, 2, 4] {
				let indexed = format!(
					"SELECT id, search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC, id LIMIT {k}"
				);
				let top = run(indexed.clone()).await;
				assert_eq!(sums(&top), all[..k], "uncompacted: {indexed}");
				let unindexed = run(format!(
					"SELECT id, search::score(1) + search::score(2) AS s FROM d WITH NOINDEX \
					 WHERE {filter} ORDER BY s DESC, id LIMIT {k}"
				))
				.await;
				assert_eq!(top, unindexed, "uncompacted: {indexed}");
			}
		}
		assert!(
			UNION_RANGE_SKIPS.with(|skips| skips.get()) > 0,
			"with uncompacted documents, a branch still passed hits over a range at a time"
		);
		assert_eq!(
			UNION_UNLISTED_FALLBACKS.with(|fallbacks| fallbacks.get()),
			0,
			"a clause of one word lists every document carrying it"
		);
		// A clause of two words under `AND` lists only the documents carrying both. d:7 carries
		// `apple` without `kiwi`, with uncompacted state, so its score of that clause is no
		// ceiling's: the other branch passes no range over while it is held, and the top k are
		// those every row gives.
		for (id, body) in [(3002, "apple kiwi filler"), (3003, "kiwi apple apple filler")] {
			run(format!("UPSERT d:{id} SET body = '{body}'")).await;
		}
		for (one, two) in [("apple kiwi", "berry"), ("berry", "apple kiwi")] {
			let filter = format!("body @1@ '{one}' OR body @2@ '{two}'");
			let all = sums(
				&run(format!(
					"SELECT search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC"
				))
				.await,
			);
			for k in [1, 2, 4] {
				UNION_UNLISTED_FALLBACKS.with(|fallbacks| fallbacks.set(0));
				let indexed = format!(
					"SELECT id, search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
					 ORDER BY s DESC, id LIMIT {k}"
				);
				let top = run(indexed.clone()).await;
				assert_eq!(sums(&top), all[..k], "unlisted: {indexed}");
				let unindexed = run(format!(
					"SELECT id, search::score(1) + search::score(2) AS s FROM d WITH NOINDEX \
					 WHERE {filter} ORDER BY s DESC, id LIMIT {k}"
				))
				.await;
				assert_eq!(top, unindexed, "unlisted: {indexed}");
				assert!(
					UNION_UNLISTED_FALLBACKS.with(|fallbacks| fallbacks.get()) > 0,
					"{indexed}: the berry branch passed ranges over with d:7 unlisted"
				);
			}
		}
	}

	/// A ranked intersection of clauses over two indexes, which no branch lists for one clause,
	/// scores the clause whose words the fewest documents carry first, passes over the hits the
	/// other clause's bounds then keep from the top, and keeps the top k its sums give.
	#[tokio::test]
	async fn a_ranked_intersection_scores_its_rarest_clause_first() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25;",
		);
		let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
		let mut next = |bound: u64| {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			seed % bound
		};
		for i in 0..3000 {
			let mut body = vec!["common"; (1 + next(3)) as usize];
			body.extend(std::iter::repeat_n("filler", next(30) as usize));
			let mut title = Vec::new();
			if next(4) == 0 {
				title.extend(std::iter::repeat_n("rare", (1 + next(3)) as usize));
			}
			title.extend(std::iter::repeat_n("filler", next(8) as usize));
			setup.push_str(&format!(
				" CREATE d:{i} SET body = '{}', title = '{}';",
				body.join(" "),
				title.join(" ")
			));
		}
		let db = TestDb::quiescent(&setup, false).await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		UNION_SCORED_SKIPS.with(|skips| skips.set(0));
		for k in [1, 5, 20] {
			let filter = "body @1@ 'common' AND title @2@ 'rare'";
			let indexed = format!(
				"SELECT id, search::score(1) + search::score(2) AS s FROM d WHERE {filter} \
				 ORDER BY s DESC, id LIMIT {k}"
			);
			let unindexed = format!(
				"SELECT id, search::score(1) + search::score(2) AS s FROM d WITH NOINDEX \
				 WHERE {filter} ORDER BY s DESC, id LIMIT {k}"
			);
			assert_eq!(run(indexed.clone()).await, run(unindexed).await, "{indexed}");
		}
		assert!(
			UNION_SCORED_SKIPS.with(|skips| skips.get()) > 0,
			"hits are passed over by the rarest clause's score"
		);
	}

	/// A document both clauses match reaches the top of a sum that neither of
	/// its scores alone would reach: each is below a document matching one
	/// clause, listed first by its branch. Both branches judge it by the sum,
	/// so neither passes it over; judged by its own clause's score, both would.
	#[tokio::test]
	async fn a_hit_both_clauses_match_is_judged_by_its_sum() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:p SET body = 'apple apple apple apple'; \
			 CREATE d:q SET body = 'berry berry berry berry'; \
			 CREATE d:x SET body = 'apple berry';",
		);
		for i in 0..20 {
			setup.push_str(&format!(" CREATE d:f{i} SET body = 'filler';"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		// The shape the test relies on: x scores below p under the first clause
		// and below q under the second, and above both summed.
		let scores = run("SELECT id, search::score(1) AS a, search::score(2) AS b FROM d \
			 WHERE body @1@ 'apple' OR body @2@ 'berry' ORDER BY id")
		.await;
		let score = |id: &str, clause: &str| -> f64 {
			let surrealdb_types::Value::Array(rows) = &scores else {
				panic!("rows: {scores:?}");
			};
			rows.iter()
				.find_map(|row| {
					let surrealdb_types::Value::Object(row) = row else {
						return None;
					};
					(format!("{:?}", row.get("id")).contains(id))
						.then(|| match row.get(clause) {
							Some(surrealdb_types::Value::Number(n)) => n.to_f64(),
							other => panic!("{id}.{clause}: {other:?}"),
						})
						.flatten()
				})
				.unwrap_or_else(|| panic!("no score for {id}.{clause} in {scores:?}"))
		};
		let (xa, xb, pa, qb) =
			(score("\"x\"", "a"), score("\"x\"", "b"), score("\"p\"", "a"), score("\"q\"", "b"));
		assert!(xa < pa && xb < qb && xa + xb > pa.max(qb), "x {xa} + {xb}, p {pa}, q {qb}");

		// p is listed first and sets the threshold; x then passes it by its sum
		// alone, and q and x's second listing do not, so two records are read.
		HITS_READ.with(|read| read.set(0));
		let top = run("SELECT id, search::score(1) + search::score(2) AS s \
			 FROM d WHERE body @1@ 'apple' OR body @2@ 'berry' ORDER BY s DESC LIMIT 1")
		.await;
		let read = HITS_READ.with(|read| read.get());
		assert!(format!("{top:?}").contains("\"x\""), "the top row: {top:?}");
		assert_eq!(read, 2, "records read for {top:?}");
	}

	/// A reference written on several `MATCHES` resolves to the last of them, so
	/// its score may not be the score of the scan or branch carrying the
	/// reference: no scan rejects hits by it, and the answer is the one the
	/// statement gives with no index.
	#[tokio::test]
	async fn a_reused_clause_reference_pushes_no_threshold() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25;",
		);
		for i in 0..40 {
			let body = match i % 4 {
				0 => format!("apple{}", " apple".repeat(i % 5)),
				1 => format!("apple berry{}", " berry".repeat(i % 7)),
				2 => format!("berry{}", " x".repeat(i % 3)),
				_ => "filler".to_string(),
			};
			let title = if i % 3 == 0 {
				format!("apple{}", " y".repeat(i % 4))
			} else {
				"berry".to_string()
			};
			setup.push_str(&format!(" CREATE d:{i} SET body = '{body}', title = '{title}';"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		for (key, filter) in [
			("search::score(1)", "body @1@ 'apple' OR body @1@ 'berry'"),
			("search::score(1)", "body @1@ 'berry' OR title @1@ 'apple'"),
			(
				"search::score(1) + search::score(2)",
				"body @1@ 'apple' OR body @2@ 'berry' OR title @2@ 'apple'",
			),
			("search::score(1)", "body @1@ 'apple' AND (body @1@ 'berry' OR body @2@ 'apple')"),
		] {
			let indexed =
				format!("SELECT id, {key} AS s FROM d WHERE {filter} ORDER BY s DESC LIMIT 3");
			let plan = run(format!("EXPLAIN {indexed}")).await;
			assert!(!plan.contains("topk_pushdown: score"), "{indexed}\n{plan}");
			let unindexed = format!(
				"SELECT id, {key} AS s FROM d WITH NOINDEX WHERE {filter} ORDER BY s DESC LIMIT 3"
			);
			assert_eq!(run(indexed.clone()).await, run(unindexed).await, "{indexed}");
		}
	}

	/// The scores of the rows `rows` holds, as `f32` bits, in order.
	fn scores(rows: surrealdb_types::Value) -> Vec<u64> {
		let surrealdb_types::Value::Array(rows) = rows else {
			panic!("rows: {rows:?}");
		};
		rows.iter()
			.map(|row| {
				if let surrealdb_types::Value::Object(row) = row {
					if let Some(surrealdb_types::Value::Number(n)) = row.get("s") {
						n.to_f64().expect("a float").to_bits()
					} else {
						panic!("a score: {:?}", row.get("s"));
					}
				} else {
					panic!("a row: {row:?}");
				}
			})
			.collect()
	}
	/// A scan passes hits over by their posting blocks' bounds only where no
	/// hit the bound covers could beat the sort's threshold: the best scores
	/// are those the statement gives with no index, for one term, for an `AND`
	/// and an `OR` of terms, for several `k` and length weights `b`, with
	/// documents rewritten and indexed since the compaction among the best. The
	/// bounds pass hits over in each case.
	#[tokio::test]
	async fn block_bounds_pass_over_only_hits_that_cannot_beat_the_threshold() {
		let words = ["apple", "berry", "cherry"];
		for b in ["0", "0.75", "1"] {
			let mut setup = format!(
				"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
				 DEFINE TABLE d SCHEMALESS; \
				 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25(1.2, {b});"
			);
			let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
			let mut next = |bound: u64| {
				seed ^= seed << 13;
				seed ^= seed >> 7;
				seed ^= seed << 17;
				seed % bound
			};
			for i in 0..1600 {
				let mut body = Vec::new();
				for _ in 0..1 + next(24) {
					body.push(match next(20) {
						0..=5 => words[0],
						6..=8 => words[1],
						9 => words[2],
						_ => "filler",
					});
				}
				setup.push_str(&format!(" CREATE d:{i} SET body = '{}';", body.join(" ")));
			}
			let db = TestDb::quiescent(&setup, false).await;
			crate::kvs::Datastore::index_compaction(
				std::sync::Arc::clone(db.datastore()),
				std::time::Duration::from_secs(1),
				tokio_util::sync::CancellationToken::new(),
			)
			.await
			.expect("compaction runs");
			let run = |sql: String| {
				let db = &db;
				async move {
					let mut responses =
						db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
					responses.remove(0).result.expect("rows")
				}
			};
			// Rewritten and new documents the compaction has not folded, each carrying a
			// term far more often than any compacted document: they are the best, and
			// the blocks their old postings sit in bound them far below what they score.
			// Their doc ids are among the last a scan lists, so it reaches them with the
			// threshold set by the compacted documents before them.
			let many = |word: &str| vec![word; 40].join(" ");
			run(format!(
				"UPDATE d:1590 SET body = '{} berry'; UPDATE d:1595 SET body = '{} apple'; \
				 CREATE d:5000 SET body = '{} apple cherry';",
				many("apple"),
				many("cherry"),
				many("berry")
			))
			.await;
			BLOCK_SKIPS.with(|skips| skips.set(0));
			for (op, query) in
				[("@1@", "apple"), ("@1@", "apple berry"), ("@1,OR@", "berry cherry")]
			{
				for k in [1, 10, 100] {
					let indexed = format!(
						"SELECT id, search::score(1) AS s FROM d WHERE body {op} '{query}' \
						 ORDER BY s DESC LIMIT {k}"
					);
					let unindexed = format!(
						"SELECT id, search::score(1) AS s FROM d WITH NOINDEX WHERE body {op} '{query}' \
						 ORDER BY s DESC LIMIT {k}"
					);
					assert_eq!(
						scores(run(indexed.clone()).await),
						scores(run(unindexed).await),
						"BM25(1.2, {b}): {indexed}"
					);
				}
			}
			let skipped = BLOCK_SKIPS.with(|skips| skips.get());
			assert!(skipped > 0, "BM25(1.2, {b}): no hit was passed over by a block bound");
		}
	}

	/// An index union whose sort keeps the highest sum of clause scores passes
	/// hits over by the sum of every clause's block bounds only where no hit the
	/// bounds cover could beat the sort's threshold. The answer is the one the
	/// statement gives with no index, row for row, for two clauses on one column
	/// and on two columns, three clauses, single- and multi-key orders, several
	/// `k` and BM25 parameters, with documents rewritten and indexed since the
	/// compaction among the best. The bounds pass hits over for each shape.
	#[tokio::test]
	async fn block_bounds_pass_over_only_hits_whose_sum_cannot_beat_the_threshold() {
		let words = ["apple", "berry", "cherry"];
		for (k1, b) in [("1.2", "0"), ("1.2", "0.75"), ("2", "1")] {
			let mut setup = format!(
				"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
				 DEFINE TABLE d SCHEMALESS; \
				 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25({k1}, {b}); \
				 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25({k1}, {b});"
			);
			let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
			let mut next = |bound: u64| {
				seed ^= seed << 13;
				seed ^= seed >> 7;
				seed ^= seed << 17;
				seed % bound
			};
			let mut text = |len: u64| {
				let mut text = Vec::new();
				for _ in 0..1 + next(len) {
					text.push(match next(20) {
						0..=5 => words[0],
						6..=8 => words[1],
						9 => words[2],
						_ => "filler",
					});
				}
				text.join(" ")
			};
			for i in 0..1600 {
				let (body, title) = (text(24), text(8));
				setup.push_str(&format!(" CREATE d:{i} SET body = '{body}', title = '{title}';"));
			}
			let db = TestDb::quiescent(&setup, false).await;
			crate::kvs::Datastore::index_compaction(
				std::sync::Arc::clone(db.datastore()),
				std::time::Duration::from_secs(1),
				tokio_util::sync::CancellationToken::new(),
			)
			.await
			.expect("compaction runs");
			let run = |sql: String| {
				let db = &db;
				async move {
					let mut responses =
						db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
					responses.remove(0).result.expect("rows")
				}
			};
			// Rewritten and new documents the compaction has not folded, carrying
			// the terms far more often than any compacted document, in one clause
			// or both: they are the best, and the blocks their old postings sit in
			// bound them far below what they score.
			let many = |word: &str| vec![word; 40].join(" ");
			run(format!(
				"UPDATE d:1590 SET body = '{} berry'; \
				 UPDATE d:1595 SET body = 'apple', title = '{}'; \
				 CREATE d:5000 SET body = '{}', title = '{}';",
				many("apple"),
				many("cherry"),
				many("berry"),
				many("berry")
			))
			.await;
			for (sum, condition) in [
				("search::score(1) + search::score(2)", "body @1@ 'apple' OR body @2@ 'berry'"),
				("search::score(1) + search::score(2)", "body @1@ 'apple' OR title @2@ 'cherry'"),
				(
					"search::score(1) + search::score(2) + search::score(3)",
					"body @1@ 'apple' OR body @2@ 'berry' OR title @3@ 'cherry'",
				),
			] {
				BLOCK_SKIPS.with(|skips| skips.set(0));
				for order in ["s DESC", "s DESC, id ASC"] {
					for k in [1, 10, 100] {
						let indexed = format!(
							"SELECT id, {sum} AS s FROM d WHERE {condition} \
							 ORDER BY {order} LIMIT {k}"
						);
						let unindexed = format!(
							"SELECT id, {sum} AS s FROM d WITH NOINDEX WHERE {condition} \
							 ORDER BY {order} LIMIT {k}"
						);
						let (indexed_rows, unindexed_rows) =
							(run(indexed.clone()).await, run(unindexed).await);
						if order == "s DESC" {
							// Rows tied on the only key may come in either order.
							assert_eq!(
								scores(indexed_rows),
								scores(unindexed_rows),
								"BM25({k1}, {b}): {indexed}"
							);
						} else {
							assert_eq!(indexed_rows, unindexed_rows, "BM25({k1}, {b}): {indexed}");
						}
					}
				}
				let skipped = BLOCK_SKIPS.with(|skips| skips.get());
				assert!(skipped > 0, "BM25({k1}, {b}): no hit of `{condition}` was passed over");
			}
		}
	}

	/// Ranked full-text queries answer exactly as exhaustive scoring does, over
	/// random corpora whose terms span several posting blocks: the rows and
	/// scores of a query with no index, for one term, an `AND` of terms, an `OR`
	/// of terms (one a rare term, one repeated), and a sum of clauses combined
	/// with `OR`, for `k` of 1, 10 and 100, BM25 `b` of 0, 0.75 and 1, single-
	/// and multi-key orders, with documents tied on their score, documents
	/// rewritten and indexed since the compaction among the best, and a share of
	/// the index left uncompacted. Hits are passed over in each corpus.
	#[tokio::test]
	async fn ranked_queries_answer_as_exhaustive_scoring() {
		for (round, (k1, b)) in [("1.2", "0"), ("1.2", "0.75"), ("2", "1")].into_iter().enumerate()
		{
			let mut setup = format!(
				"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
				 DEFINE TABLE d SCHEMALESS; \
				 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25({k1}, {b});"
			);
			let mut seed: u64 =
				0x9e37_79b9_7f4a_7c15 ^ (round as u64 + 1).wrapping_mul(0x2545_f491);
			let mut next = |bound: u64| {
				seed ^= seed << 13;
				seed ^= seed >> 7;
				seed ^= seed << 17;
				seed % bound
			};
			let text = |next: &mut dyn FnMut(u64) -> u64| {
				let mut text = Vec::new();
				for _ in 0..1 + next(30) {
					text.push(match next(40) {
						0..=11 => "common",
						12..=16 => "mid",
						17 => "rare",
						_ => "filler",
					});
				}
				text.join(" ")
			};
			let mut last = String::new();
			for i in 0..2400 {
				// Every so often a document repeats the one before it, so the two tie.
				if i % 37 != 0 {
					last = text(&mut next);
				}
				setup.push_str(&format!(" CREATE d:{i} SET body = '{last}';"));
			}
			let db = TestDb::quiescent(&setup, false).await;
			crate::kvs::Datastore::index_compaction(
				std::sync::Arc::clone(db.datastore()),
				std::time::Duration::from_secs(1),
				tokio_util::sync::CancellationToken::new(),
			)
			.await
			.expect("compaction runs");
			let run = |sql: String| {
				let db = &db;
				async move {
					let mut responses =
						db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
					responses.remove(0).result.expect("rows")
				}
			};
			// Documents written since the compaction: a share of the index left
			// uncompacted, and rewritten and new documents carrying the terms far
			// more often than any compacted one, which are the best.
			let mut writes = String::new();
			for i in 2400..2700 {
				writes.push_str(&format!(" CREATE d:{i} SET body = '{}';", text(&mut next)));
			}
			let many = |word: &str| vec![word; 40].join(" ");
			writes.push_str(&format!(
				" UPDATE d:2390 SET body = '{} rare'; UPDATE d:5 SET body = '{} mid'; \
				 CREATE d:5000 SET body = '{} common'; CREATE d:5001 SET body = '{} common';",
				many("common"),
				many("rare"),
				many("mid"),
				many("mid"),
			));
			run(writes).await;
			let (mut skipped, mut cut) = (0, 0);
			for (score, condition) in [
				("search::score(1)", "body @1@ 'common'"),
				("search::score(1)", "body @1@ 'rare'"),
				("search::score(1)", "body @1@ 'common mid'"),
				("search::score(1)", "body @1,OR@ 'common rare'"),
				("search::score(1)", "body @1,OR@ 'mid common mid rare'"),
				("search::score(1) + search::score(2)", "body @1@ 'common' OR body @2@ 'rare'"),
				(
					"search::score(1) + search::score(2) + search::score(3)",
					"body @1@ 'mid' OR body @2@ 'common rare' OR body @3@ 'rare'",
				),
			] {
				for order in ["s DESC", "s DESC, id ASC"] {
					for k in [1, 10, 100] {
						let indexed = format!(
							"SELECT id, {score} AS s FROM d WHERE {condition} \
							 ORDER BY {order} LIMIT {k}"
						);
						let unindexed = format!(
							"SELECT id, {score} AS s FROM d WITH NOINDEX WHERE {condition} \
							 ORDER BY {order} LIMIT {k}"
						);
						BLOCK_SKIPS.with(|skips| skips.set(0));
						UNION_CUTS.with(|cuts| cuts.set(0));
						let indexed_rows = run(indexed.clone()).await;
						skipped += BLOCK_SKIPS.with(|skips| skips.get());
						cut += UNION_CUTS.with(|cuts| cuts.get());
						let unindexed_rows = run(unindexed).await;
						if order == "s DESC" {
							// Rows tied on the only key may come in either order.
							assert_eq!(
								scores(indexed_rows),
								scores(unindexed_rows),
								"BM25({k1}, {b}): {indexed}"
							);
						} else {
							assert_eq!(indexed_rows, unindexed_rows, "BM25({k1}, {b}): {indexed}");
						}
					}
				}
			}
			assert!(skipped > 0, "BM25({k1}, {b}): no hit was passed over");
			assert!(cut > 0, "BM25({k1}, {b}): no union branch was cut by its clauses' ceilings");
		}
	}

	/// A branch of an index union cut to the hits carrying another clause's
	/// terms, once its own clause's ceiling cannot beat the threshold, still
	/// lists the documents written since the compaction: one carrying only the
	/// cut clause's term, far more often than any compacted document does, is
	/// among the best, as it is with no index.
	#[tokio::test]
	async fn a_cut_union_branch_keeps_its_uncompacted_documents() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25(1.2, 0);",
		);
		// `apple` and `berry` each in a tenth of the documents, never together,
		// once each but for one `berry` document.
		for i in 0..2000 {
			let body = match i % 10 {
				0 => "apple filler",
				5 if i == 1005 => "berry berry berry berry berry",
				5 => "berry filler",
				_ => "filler",
			};
			setup.push_str(&format!(" CREATE d:{i} SET body = '{body}';"));
		}
		let db = TestDb::quiescent(&setup, false).await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let run = |sql: String| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(&sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		// Early documents that raise the threshold above `apple`'s ceiling, and a
		// later one that beats them.
		run("UPDATE d:0 SET body = 'apple apple apple'; UPDATE d:10 SET body = 'apple apple apple'; \
			 UPDATE d:1990 SET body = 'apple apple apple apple apple apple'"
			.to_owned())
		.await;
		let sql = |noindex: &str| {
			format!(
				"SELECT id, search::score(1) + search::score(2) AS s FROM d {noindex} \
				 WHERE body @1@ 'apple' OR body @2@ 'berry' ORDER BY s DESC LIMIT 3"
			)
		};
		UNION_CUTS.with(|cuts| cuts.set(0));
		let indexed = run(sql("")).await;
		assert!(UNION_CUTS.with(|cuts| cuts.get()) > 0, "the `apple` branch is cut");
		let unindexed = run(sql("WITH NOINDEX")).await;
		assert!(format!("{indexed:?}").contains("1990"), "{indexed:?}");
		assert_eq!(scores(indexed), scores(unindexed));
	}

	/// Where scores tie, the threshold passes over no tie of a multi-key order,
	/// so the later key still decides between the tied rows.
	#[tokio::test]
	async fn tied_scores_are_left_to_the_later_key() {
		let mut setup = String::from(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
		);
		for i in 0..120 {
			let body = format!("hello{}", " x".repeat(i % 3));
			setup.push_str(&format!(" CREATE d:{i} SET body = '{body}', n = {};", 1000 - i));
		}
		let db = TestDb::quiescent(&setup, false).await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.remove(0).result.expect("rows")
			}
		};
		assert_eq!(
			run("SELECT id, search::score(1) AS s, n FROM d WHERE body @1@ 'hello' \
				 ORDER BY s DESC, n LIMIT 7")
			.await,
			run("SELECT id, search::score(1) AS s, n FROM d WITH NOINDEX WHERE body @1@ 'hello' \
				 ORDER BY s DESC, n LIMIT 7")
			.await,
		);
	}
	/// A read-only query serves the compacted state of terms a compaction has
	/// folded from the node's cache, keyed by the generation the compaction
	/// left: a second query reads none of it again, a write after it is still
	/// seen through the deltas read beside it, a compaction moves the
	/// generation and the next query reads afresh, and a query in a write
	/// transaction neither reads nor fills the cache.
	#[tokio::test]
	async fn compacted_terms_are_served_from_the_cache_of_their_generation() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world'; \
			 CREATE d:2 SET body = 'hello there'; \
			 CREATE d:3 SET body = 'goodbye';",
			false,
		)
		.await;
		let compact = || async {
			crate::kvs::Datastore::index_compaction(
				std::sync::Arc::clone(db.datastore()),
				std::time::Duration::from_secs(1),
				tokio_util::sync::CancellationToken::new(),
			)
			.await
			.expect("compaction runs");
		};
		let query = |sql: &'static str| {
			let db = &db;
			async move {
				crate::exec::function::TERM_STATES_READ.with(|read| read.set(0));
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				let rows = responses.pop().expect("a response").result.expect("rows");
				(rows, crate::exec::function::TERM_STATES_READ.with(|read| read.get()))
			}
		};
		const IDS: &str = "SELECT VALUE id FROM d WHERE body @1@ 'hello world' ORDER BY id";
		compact().await;
		let (first, read) = query(IDS).await;
		assert_eq!(read, 2, "the first query reads both terms");
		let (second, read) = query(IDS).await;
		assert_eq!(read, 0, "the second is served from the cache");
		assert_eq!(first, second);

		query("CREATE d:4 SET body = 'hello world again'").await;
		let (after_write, read) = query(IDS).await;
		assert_eq!(read, 0, "no compaction ran, so the generation is the same");
		assert_ne!(after_write, second, "the new document is seen through its delta");

		compact().await;
		let (after_compaction, read) = query(IDS).await;
		assert_eq!(read, 2, "the compaction moved the generation");
		assert_eq!(after_compaction, after_write);

		let (_, read) = query(
			"BEGIN; CREATE d:5 SET body = 'hello'; \
			 SELECT VALUE id FROM d WHERE body @1@ 'hello world' ORDER BY id; COMMIT;",
		)
		.await;
		assert_eq!(read, 2, "a write transaction reads around the cache");
	}
	/// A document a scored query read, rewritten with the same length and the
	/// same query term at another frequency, is scored as it is stored now,
	/// before and after a compaction, whether the index keeps its terms in
	/// bitmaps or in posting blocks.
	///
	/// The rewrite records a change for every term the document carries. On a
	/// bitmap index that keeps the document's cached postings from being
	/// served while the change is uncompacted; on a block index it keeps the
	/// document's block entries from being scored until a compaction puts them
	/// afresh. A re-index that recorded no change for a term it keeps would
	/// leave the old frequency in place, and this test would fail.
	///
	/// A write transaction on a block index scores from the blocks too, so the
	/// block index's scores are also held to the bitmap index's, which takes
	/// every frequency from the document's postings.
	#[tokio::test]
	async fn a_rewritten_document_is_scored_as_stored() {
		let bitmaps = rewritten_document_is_scored_as_stored(false).await;
		let blocks = rewritten_document_is_scored_as_stored(true).await;
		assert_eq!(blocks, bitmaps, "the block index scored as the bitmap index");
	}

	/// A statement that writes scores a record as it holds it when the score is
	/// read: a row that rewrites its record before scoring it gets the score of
	/// what it wrote, not the score the scan gave the record it listed.
	#[tokio::test]
	async fn a_write_returns_the_score_of_what_it_wrote() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.into_iter().last().expect("a response").result.expect("rows")
			}
		};
		run("CREATE d:1 SET body = 'hello hello world'; \
			 CREATE d:2 SET body = 'hello there now'; \
			 FOR $i IN 3..9 { CREATE type::record('d', $i) SET body = 'some other words' };")
		.await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let written = run("SELECT VALUE [\
				(UPDATE ONLY $parent.id SET body = 'goodbye world' RETURN NONE), \
				search::score(1)\
			][1] FROM d WHERE body @1@ 'hello'")
		.await;
		let surrealdb_types::Value::Array(scores) = written else {
			panic!("the update's rows: {written:?}");
		};
		assert_eq!(scores.len(), 2, "both documents carrying the term were rewritten");
		for score in scores.iter() {
			assert_eq!(
				*score,
				surrealdb_types::Value::Number(surrealdb_types::Number::Float(0.0)),
				"a document that no longer carries the term scores nothing: {scores:?}"
			);
		}
	}

	/// In a statement that writes, a call reads the index as the writes before
	/// it left it, rather than as another call of the same clause read it before
	/// them: the only row, admitted by another clause and rewritten to carry the
	/// term between a score and an offsets call, carries no term for the first
	/// and is located by the second.
	#[tokio::test]
	async fn a_call_after_a_write_reads_what_it_wrote() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25 HIGHLIGHTS; \
			 CREATE d:1 SET body = 'world'; \
			 FOR $i IN 3..9 { CREATE type::record('d', $i) SET body = 'some other words' };",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.into_iter().last().expect("a response").result.expect("rows")
			}
		};
		let written = run("SELECT VALUE [\
				search::score(1), \
				(UPDATE ONLY $parent.id SET body = 'hello world' RETURN NONE), \
				search::offsets(1)\
			] FROM d WHERE body @1@ 'hello' OR body @2@ 'world'")
		.await;
		let expected = run("RETURN [[0f, NONE, { 0: [{ e: 5, s: 0 }] }]]").await;
		assert_eq!(written, expected, "the offsets call reads the rewritten document");
	}

	/// In a statement that writes, each row's calls read the index as the
	/// writes before them left it, not as an earlier row's call read it: every
	/// row, rewritten to carry the term before it is located, is located.
	#[tokio::test]
	async fn each_row_of_a_write_reads_what_it_wrote() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25 HIGHLIGHTS; \
			 CREATE d:1 SET body = 'hello'; \
			 CREATE d:2 SET body = 'world'; \
			 FOR $i IN 3..9 { CREATE type::record('d', $i) SET body = 'some other words' };",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses.into_iter().last().expect("a response").result.expect("rows")
			}
		};
		let written = run("SELECT VALUE [\
				(UPDATE ONLY $parent.id SET body = 'hello world' RETURN NONE), \
				search::offsets(1)\
			] FROM d WHERE body @1@ 'hello' OR body @2@ 'world'")
		.await;
		let located = run("RETURN [NONE, { 0: [{ e: 5, s: 0 }] }]").await;
		assert_eq!(
			written,
			surrealdb_types::Value::Array(vec![located.clone(), located].into()),
			"every row is located in what it wrote"
		);
	}

	/// A statement that writes reads the query's terms once per run, not once
	/// per row: scoring, highlighting and locating every record a bulk write
	/// rewrites reads the terms as often, and reads about as many bytes per
	/// row, at two table sizes. Reading the terms per row reads each term's
	/// compacted postings per row, which grow with the table.
	#[tokio::test]
	async fn a_scored_write_reads_its_terms_once_per_run() {
		const STATEMENTS: [&str; 4] = [
			"UPDATE d SET n = 1 WHERE body @1@ 'hello' RETURN search::score(1) AS s",
			"UPDATE d SET s = search::score(1) WHERE body @1@ 'hello' RETURN NONE",
			"UPDATE d SET n = 1 WHERE body @1@ 'hello' \
			 RETURN search::highlight('<b>', '</b>', 1) AS h, search::offsets(1) AS o",
			"UPDATE d SET body = 'hello there' WHERE body @1@ 'hello' \
			 RETURN search::score(1) AS s, search::offsets(1) AS o",
		];
		const SMALL: usize = 100;
		const LARGE: usize = 400;
		let mut measured = Vec::new();
		for sql in STATEMENTS {
			let (small_terms, small) = reads_of_a_write(SMALL, sql).await;
			let (large_terms, large) = reads_of_a_write(LARGE, sql).await;
			println!(
				"{sql}\n  {SMALL} rows: {small_terms} term reads, {} keys, {} bytes, {} gets, {} scans\
				 \n  {LARGE} rows: {large_terms} term reads, {} keys, {} bytes, {} gets, {} scans",
				small.keys_read,
				small.total_bytes_read,
				small.ops_get,
				small.ops_scan,
				large.keys_read,
				large.total_bytes_read,
				large.ops_get,
				large.ops_scan,
			);
			measured.push((sql, small_terms, small, large_terms, large));
		}
		for (sql, small_terms, small, large_terms, large) in measured {
			// The scan reads the terms once, and the calls naming the clause once
			// between them.
			assert_eq!(small_terms, 2, "{sql}: the terms are read once by the calls");
			assert_eq!(large_terms, 2, "{sql}: the terms are read once by the calls");
			// Each row reads its own record and index entries, so the bytes read
			// grow with the rows by about what a row reads at the smaller size.
			let per_row = small.total_bytes_read as f64 / SMALL as f64;
			let per_added_row =
				(large.total_bytes_read - small.total_bytes_read) as f64 / (LARGE - SMALL) as f64;
			assert!(
				per_added_row <= per_row * 1.25,
				"{sql}: each row reads a bounded number of bytes: {per_row:.0} per row at \
				 {SMALL} rows, {per_added_row:.0} per added row"
			);
		}
	}

	/// How many times the query's terms are read, and what the transaction
	/// counts, running the write `sql` in a transaction of its own over `rows`
	/// compacted documents of `d` carrying `hello` and as many carrying none of
	/// it.
	async fn reads_of_a_write(
		rows: usize,
		sql: &'static str,
	) -> (usize, surrealdb_observe::TransactionMetricsSnapshot) {
		let db = TestDb::quiescent(
			&format!(
				"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
				 DEFINE TABLE d SCHEMALESS; \
				 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25 HIGHLIGHTS; \
				 FOR $i IN 0..{rows} {{ \
					CREATE type::record('d', $i) SET body = 'hello world' RETURN NONE; \
					CREATE type::record('d', $i + {rows}) SET body = 'other words' RETURN NONE; \
				 }};"
			),
			false,
		)
		.await;
		crate::kvs::Datastore::index_compaction(
			std::sync::Arc::clone(db.datastore()),
			std::time::Duration::from_secs(1),
			tokio_util::sync::CancellationToken::new(),
		)
		.await
		.expect("compaction runs");
		let txn = db
			.datastore()
			.transaction(crate::kvs::TransactionType::Write)
			.await
			.expect("a transaction");
		let session = TestDb::owner();
		let request = crate::kvs::request::QueryRequest::new(sql, &session)
			.with_transaction(std::sync::Arc::clone(&txn));
		crate::exec::function::TERM_READS.with(|reads| reads.set(0));
		let responses = db.datastore().run(request).await.expect("the request runs");
		for response in responses {
			response.result.expect("the write succeeds");
		}
		let terms = crate::exec::function::TERM_READS.with(|reads| reads.get());
		let reads = txn.metrics_snapshot_for_test();
		txn.cancel().await.expect("the transaction ends");
		(terms, reads)
	}

	/// On an index keeping its own doc ids (format 0), a rewrite gives the
	/// record a new doc id, so the id the scan listed a record with no longer
	/// names it once the record is rewritten. A statement that writes reads each
	/// record's doc id from its mapping when a call needs it, rather than taking
	/// the scan's.
	#[tokio::test]
	async fn a_write_reads_each_doc_id_from_the_mapping() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25 HIGHLIGHTS;",
			false,
		)
		.await;
		stamp(db.datastore(), crate::catalog::DOC_IDS_FORMAT_VERSION - 1).await;
		db.datastore()
			.execute(
				"CREATE d:1 SET body = 'hello world'; \
				 CREATE d:2 SET body = 'hello there now'; \
				 FOR $i IN 3..9 { CREATE type::record('d', $i) SET body = 'some other words' };",
				&TestDb::owner(),
				None,
			)
			.await
			.expect("runs");
		crate::exec::function::DOC_ID_READS.with(|reads| reads.set(0));
		let responses = db
			.datastore()
			.execute(
				"SELECT VALUE [\
					(UPDATE ONLY $parent.id SET body = 'goodbye hello' RETURN NONE), \
					search::offsets(1)\
				][1] FROM d WHERE body @1@ 'hello'",
				&TestDb::owner(),
				None,
			)
			.await
			.expect("runs");
		let rows = responses.into_iter().last().expect("a response").result.expect("rows");
		let surrealdb_types::Value::Array(rows) = rows else {
			panic!("the rows: {rows:?}");
		};
		assert_eq!(rows.len(), 2, "both documents carrying the term were rewritten");
		assert_eq!(
			crate::exec::function::DOC_ID_READS.with(|reads| reads.get()),
			2,
			"each call read its record's doc id after the rewrite"
		);
	}

	/// [`a_rewritten_document_is_scored_as_stored`] on an index stamped with
	/// the posting-block format where `blocks`, and with the format before it
	/// otherwise: the scores before the rewrite, after it, and once compacted.
	async fn rewritten_document_is_scored_as_stored(blocks: bool) -> Vec<surrealdb_types::Value> {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25;",
			false,
		)
		.await;
		if !blocks {
			stamp(db.datastore(), crate::catalog::FULLTEXT_POSTING_BLOCKS_FORMAT_VERSION - 1).await;
		}
		let compact = || async {
			crate::kvs::Datastore::index_compaction(
				std::sync::Arc::clone(db.datastore()),
				std::time::Duration::from_secs(1),
				tokio_util::sync::CancellationToken::new(),
			)
			.await
			.expect("compaction runs");
		};
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				responses
					.into_iter()
					.map(|response| response.result.expect("rows"))
					.filter(|rows| matches!(rows, surrealdb_types::Value::Array(_)))
					.last()
					.expect("the select's rows")
			}
		};
		run("CREATE d:1 SET body = 'hello hello world'; \
			 CREATE d:2 SET body = 'hello there now'; \
			 FOR $i IN 3..9 { CREATE type::record('d', $i) SET body = 'some other words' };")
		.await;
		const SCORED: &str = "SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' \
			ORDER BY id";
		// A write transaction reads around the cache, so it scores what is stored.
		const STORED: &str = "BEGIN; UPSERT x:1; \
			SELECT id, search::score(1) AS s FROM d WHERE body @1@ 'hello' ORDER BY id; COMMIT;";

		compact().await;
		let before = run(SCORED).await;
		assert_eq!(before, run(STORED).await);
		// A bitmap index scores from each document's postings, which the
		// query caches; a block index scores compacted documents from their
		// blocks and reads no document.
		let cached = db.datastore().index_store().fulltext_cache().documents();
		if blocks {
			assert_eq!(cached, 0, "the scored query read documents");
		} else {
			assert!(cached > 0, "the scored query cached its documents");
		}

		run("UPDATE d:1 SET body = 'hello world world'").await;
		let rewritten = run(SCORED).await;
		assert_ne!(rewritten, before, "the rewrite changed the document's score");
		assert_eq!(rewritten, run(STORED).await, "uncompacted");

		compact().await;
		let compacted = run(SCORED).await;
		assert_eq!(compacted, run(STORED).await, "compacted");
		vec![before, rewritten, compacted]
	}

	/// Stamps the `d_body` index on `d` with `format_version` before it holds
	/// any document, as a binary that wrote that format would have.
	async fn stamp(ds: &crate::kvs::Datastore, format_version: u16) {
		use crate::catalog::providers::{DatabaseProvider, NamespaceProvider, TableProvider};
		let tx = ds.transaction(crate::kvs::TransactionType::Write).await.expect("a transaction");
		let ns = tx.get_ns_by_name("test", None).await.expect("a read").expect("the namespace");
		let db =
			tx.get_db_by_name("test", "test", None).await.expect("a read").expect("the database");
		let tb: crate::val::TableName = "d".into();
		let def = tx
			.get_tb_index(ns.namespace_id, db.database_id, &tb, "d_body", None)
			.await
			.expect("a read")
			.expect("the index");
		let mut stamped = (*def).clone();
		stamped.format_version = format_version;
		tx.put_tb_index(ns.namespace_id, db.database_id, &tb, &stamped).await.expect("a write");
		tx.commit().await.expect("the commit");
	}

	/// An OR whose branch is an AND of matches over two indexes reads the intersection of that
	/// branch rather than every document of its best match, and answers the rows the unindexed
	/// predicate does.
	#[tokio::test]
	async fn an_and_branch_of_a_fused_union_reads_its_intersection() {
		let db = TestDb::quiescent(
			"DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase; \
			 DEFINE TABLE d SCHEMALESS; \
			 DEFINE INDEX d_body ON d FIELDS body FULLTEXT ANALYZER simple BM25; \
			 DEFINE INDEX d_title ON d FIELDS title FULLTEXT ANALYZER simple BM25; \
			 CREATE d:1 SET body = 'hello world', title = 'red cat'; \
			 CREATE d:2 SET body = 'hello there', title = 'blue dog'; \
			 CREATE d:3 SET body = 'hello again', title = 'red dog'; \
			 CREATE d:4 SET body = 'goodbye', title = 'green cat'; \
			 CREATE d:5 SET body = 'farewell', title = 'blue bird';",
			false,
		)
		.await;
		let run = |sql: &'static str| {
			let db = &db;
			async move {
				let mut responses =
					db.datastore().execute(sql, &TestDb::owner(), None).await.expect("runs");
				format!("{:?}", responses.remove(0).result.expect("rows"))
			}
		};
		let plan = run("EXPLAIN ANALYZE SELECT id FROM d \
			WHERE (body @@ 'hello' AND title @@ 'red') OR title @@ 'green'")
		.await;
		assert!(plan.contains("BitmapAnd"), "{plan}");
		assert_eq!(plan.matches("BitmapFullTextScan").count(), 3, "{plan}");
		let fused = run("SELECT id FROM d \
			WHERE (body @@ 'hello' AND title @@ 'red') OR title @@ 'green' ORDER BY id")
		.await;
		let scanned = run("SELECT id FROM d WITH NOINDEX \
			WHERE (string::contains(body, 'hello') AND string::contains(title, 'red')) \
			OR string::contains(title, 'green') ORDER BY id")
		.await;
		assert_eq!(fused, scanned);
		for (id, kept) in [(1, true), (2, false), (3, true), (4, true), (5, false)] {
			assert_eq!(fused.contains(&format!("Number({id})")), kept, "{fused}");
		}
		let ranked = run("SELECT id, search::score(1) + search::score(2) AS s FROM d \
			WHERE (body @1@ 'hello' AND title @@ 'red') OR title @2@ 'green' ORDER BY s DESC")
		.await;
		assert_eq!(ranked.matches("key: Number(").count(), 3, "{ranked}");
	}
}
