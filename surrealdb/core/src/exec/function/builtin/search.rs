//! Search functions for the engine.
//!
//! These functions provide full-text search capabilities including
//! analyzer operations, result highlighting, scoring, offsets, and fusion.
//!
//! Functions are divided into:
//! - ScalarFunction: search::analyze, search::rrf, search::linear
//! - IndexFunction: search::highlight, search::score, search::offsets

use std::collections::hash_map::Entry;
use std::collections::{BinaryHeap, HashMap};

use anyhow::Result;

use crate::catalog::providers::DatabaseProvider;
use crate::exec::analyzer_function::StreamingAnalyzerFunction;
use crate::exec::function::index::{IndexContext, IndexContextKind, IndexFunction};
use crate::exec::function::{FunctionRegistry, ScalarFunction, Signature};
use crate::exec::ir::iface::Fallibility;
use crate::exec::{ContextLevel, EvalContext};
use crate::expr::logical::EffectSet;
use crate::expr::{Error, Kind};
use crate::fnc::args::{FromArgs, Optional};
use crate::fnc::search::{
	LinearNorm, NormParams, extract_linear_doc_score, validate_linear_weights,
};
use crate::idx::ft::analyzer::Analyzer;
use crate::idx::ft::highlighter::HighlightParams;
use crate::val::{Array, Number, Object, Value};

// =========================================================================
// search::analyze - ScalarFunction
// =========================================================================

/// Analyzes text using a specified analyzer.
///
/// Usage: `search::analyze('analyzer_name', 'text to analyze')`
///
/// Returns an array of tokens produced by the analyzer.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchAnalyze;

impl ScalarFunction for SearchAnalyze {
	fn name(&self) -> &'static str {
		"search::analyze"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Scalar,
			"search::analyze",
			Fallibility::VALUE.union(Fallibility::CONTEXT).union(Fallibility::DATA)
		)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_CATALOG
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("analyzer", Kind::String)
			.arg("value", Kind::String)
			.returns(Kind::Array(Box::new(Kind::Any), None))
	}

	fn required_context(&self) -> crate::exec::ContextLevel {
		crate::exec::ContextLevel::Database
	}

	fn is_pure(&self) -> bool {
		false // Depends on database state (analyzer definition)
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			// Expects exactly two arguments. Returns NONE when either is not a
			// string.
			let (az, val): (Value, Value) = FromArgs::from_args("search::analyze", args)?;
			let (Value::String(az), Value::String(val)) = (az, val) else {
				return Ok(Value::None);
			};

			// Get database context - if not available, return NONE
			let db_ctx = match ctx.exec_ctx.database() {
				Ok(db_ctx) => db_ctx,
				Err(_) => return Ok(Value::None),
			};

			let ns_id = db_ctx.ns_ctx.ns.namespace_id;
			let db_id = db_ctx.db.database_id;

			// Get the analyzer definition from the database
			let txn = ctx.txn();
			let az_def = crate::exec::vm::descriptor::object(txn.get_db_analyzer(
				ns_id,
				db_id,
				&az,
				ctx.exec_ctx.version_stamp(),
			))
			.await
			.map_err(|e| anyhow::anyhow!("Analyzer '{}' not found: {}", az, e))?;

			// Create the analyzer
			let analyzer = Analyzer::new(ctx.exec_ctx.ctx().get_index_stores(), az_def).await?;

			let az_fn = StreamingAnalyzerFunction::new(ctx.exec_ctx);
			analyzer.analyze(&az_fn, val).await
		})
	}
}

// =========================================================================
// search::highlight - IndexFunction
// =========================================================================

/// Highlights matching keywords in full-text search results.
///
/// Usage: `search::highlight('<b>', '</b>', 1)` or
///        `search::highlight('<b>', '</b>', 1, true)`
///
/// The match_ref (3rd argument, index 2) is extracted at plan time.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchHighlight;

impl IndexFunction for SearchHighlight {
	fn name(&self) -> &'static str {
		"search::highlight"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Index,
			"search::highlight",
			Fallibility::VALUE.union(Fallibility::DATA)
		)
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("prefix", Kind::String)
			.arg("suffix", Kind::String)
			.arg("match_ref", Kind::Number)
			.optional("partial", Kind::Bool)
			.returns(Kind::Any)
	}

	fn index_context_kind(&self) -> IndexContextKind {
		IndexContextKind::FullText
	}

	fn index_ref_arg_index(&self) -> Option<usize> {
		Some(2)
	}

	fn required_context(&self) -> ContextLevel {
		ContextLevel::Root
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		index_ctx: &'a IndexContext,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let match_ctx = match index_ctx {
				IndexContext::FullText(ctx) => ctx,
				_ => {
					return Err(anyhow::anyhow!(
						"search::highlight requires a FullText index context"
					));
				}
			};

			let mut args = args.into_iter();

			let prefix = args.next().unwrap_or(Value::None);
			let suffix = args.next().unwrap_or(Value::None);
			let partial = args.next().map(|v| v.is_truthy()).unwrap_or(false);

			// Extract RecordId from the current row
			let rid = extract_record_id(ctx)?;

			// Get the current document value
			let doc = ctx.value_in_scope().read()?.unwrap_or(&Value::None);

			// Get the full-text index resources (lazy init); no index on
			// the scan table covering the idiom → NONE.
			let Some(ft) = match_ctx.ft_resources(ctx).await? else {
				return Ok(Value::None);
			};

			let tx = ctx.txn();

			let hlp = HighlightParams {
				prefix,
				suffix,
				match_ref: Value::None, // Not needed - already resolved via MatchContext
				partial,
			};

			let Some(doc_id) = match_ctx.doc_id(ctx, ft, &rid).await? else {
				return Ok(Value::None);
			};
			let terms: Vec<&_> = std::iter::once(&ft.terms).chain(ft.extra_terms.iter()).collect();
			ft.index.highlight_doc(&tx, doc_id, &terms, hlp, &ft.column, doc).await
		})
	}
}

// =========================================================================
// search::score - IndexFunction
// =========================================================================

/// Returns the relevance score for a full-text search match.
///
/// Usage: `search::score(1)`
///
/// The match_ref (1st argument, index 0) is extracted at plan time.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchScore;

impl IndexFunction for SearchScore {
	fn name(&self) -> &'static str {
		"search::score"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Index, "search::score", Fallibility::DATA)
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("match_ref", Kind::Number).returns(Kind::Number)
	}

	fn index_context_kind(&self) -> IndexContextKind {
		IndexContextKind::FullText
	}

	fn index_ref_arg_index(&self) -> Option<usize> {
		Some(0)
	}

	fn required_context(&self) -> ContextLevel {
		ContextLevel::Root
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		index_ctx: &'a IndexContext,
		_args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let match_ctx = match index_ctx {
				IndexContext::FullText(ctx) => ctx,
				_ => {
					return Err(anyhow::anyhow!("search::score requires a FullText index context"));
				}
			};

			// Extract RecordId from the current row
			let rid = extract_record_id(ctx)?;

			// Get the full-text index resources (lazy init); no index on
			// the scan table covering the idiom → NONE.
			let Some(ft) = match_ctx.ft_resources(ctx).await? else {
				return Ok(Value::None);
			};

			// The scan that listed the row scored it with its batch.
			if let Some(score) = match_ctx.remembered_score(&rid) {
				return Ok(Value::Number(Number::Float(score as f64)));
			}
			#[cfg(test)]
			crate::exec::function::ROW_SCORES.with(|scores| scores.set(scores.get() + 1));

			let Some(scorer) = match_ctx.scorer(ctx, ft).await? else {
				return Ok(Value::None);
			};

			let tx = ctx.txn();

			// Get the document ID from the record ID
			let Some(doc_id) = match_ctx.doc_id(ctx, ft, &rid).await? else {
				return Ok(Value::None);
			};

			// Compute the BM25 score
			let idfs = match_ctx.idfs(scorer, ft);
			let score = scorer.score_with_idfs(&ft.index, &tx, &ft.terms, idfs, doc_id).await?;
			match_ctx.remember_score(&rid, doc_id, score);
			Ok(Value::Number(Number::Float(score as f64)))
		})
	}
}

// =========================================================================
// search::offsets - IndexFunction
// =========================================================================

/// Returns the positions of matching keywords in full-text search results.
///
/// Usage: `search::offsets(1)` or `search::offsets(1, true)`
///
/// The match_ref (1st argument, index 0) is extracted at plan time.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchOffsets;

impl IndexFunction for SearchOffsets {
	fn name(&self) -> &'static str {
		"search::offsets"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Index, "search::offsets", Fallibility::DATA)
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("match_ref", Kind::Number)
			.optional("partial", Kind::Bool)
			.returns(Kind::Any)
	}

	fn index_context_kind(&self) -> IndexContextKind {
		IndexContextKind::FullText
	}

	fn index_ref_arg_index(&self) -> Option<usize> {
		Some(0)
	}

	fn required_context(&self) -> ContextLevel {
		ContextLevel::Root
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		index_ctx: &'a IndexContext,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let match_ctx = match index_ctx {
				IndexContext::FullText(ctx) => ctx,
				_ => {
					return Err(anyhow::anyhow!(
						"search::offsets requires a FullText index context"
					));
				}
			};

			let mut args = args.into_iter();
			let partial = args.next().map(|v| v.is_truthy()).unwrap_or(false);

			// Extract RecordId from the current row
			let rid = extract_record_id(ctx)?;

			// Get the full-text index resources (lazy init); no index on
			// the scan table covering the idiom → NONE.
			let Some(ft) = match_ctx.ft_resources(ctx).await? else {
				return Ok(Value::None);
			};

			let tx = ctx.txn();

			let Some(doc_id) = match_ctx.doc_id(ctx, ft, &rid).await? else {
				return Ok(Value::None);
			};
			let terms: Vec<&_> = std::iter::once(&ft.terms).chain(ft.extra_terms.iter()).collect();
			ft.index.read_offsets_doc(&tx, doc_id, &terms, partial).await
		})
	}
}

// =========================================================================
// search::rrf - ScalarFunction
// =========================================================================

/// Reciprocal Rank Fusion for combining multiple ranked result lists.
///
/// Usage: `search::rrf([$vs, $ft], 10, 60)`
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchRrf;

/// Internal structure for storing documents during RRF/linear processing.
///
/// Comparison traits delegate to reversed [`f64::total_cmp`] on the score field
/// so `Ord` forms a valid total order across all `f64` bit patterns and
/// `BinaryHeap` acts as a min-heap during top-k selection.
struct FusionDoc(f64, Value, Vec<Object>);

impl PartialEq for FusionDoc {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other).is_eq()
	}
}

impl Eq for FusionDoc {}

impl PartialOrd for FusionDoc {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for FusionDoc {
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		// Reversed IEEE 754 total order for min-heap behavior with BinaryHeap.
		// peek() returns the smallest-scoring element, enabling top-k selection:
		// evict the smallest when a higher-scoring element arrives.
		other.0.total_cmp(&self.0)
	}
}

impl ScalarFunction for SearchRrf {
	fn name(&self) -> &'static str {
		"search::rrf"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "search::rrf", Fallibility::VALUE)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::PURE
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("results", Kind::Array(Box::new(Kind::Any), None))
			.arg("limit", Kind::Number)
			.optional("rrf_constant", Kind::Number)
			.returns(Kind::Array(Box::new(Kind::Any), None))
	}

	fn is_pure(&self) -> bool {
		false // Needs context for cancellation checks
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			// results and limit are required. rrf_constant is optional.
			let (results, limit, Optional(rrf_constant)): (Array, i64, Optional<i64>) =
				FromArgs::from_args("search::rrf", args)?;
			let limit = if limit < 1 {
				anyhow::bail!(Error::InvalidFunctionArguments {
					name: "search::rrf".to_string(),
					message: "limit must be at least 1".to_string(),
				});
			} else {
				limit as usize
			};
			let rrf_constant = if let Some(rrf_constant) = rrf_constant {
				if rrf_constant < 0 {
					anyhow::bail!(Error::InvalidFunctionArguments {
						name: "search::rrf".to_string(),
						message: "RRF constant must be at least 0".to_string(),
					});
				}
				rrf_constant as f64
			} else {
				60.0
			};

			let mut count = 0;
			if results.is_empty() {
				check_interrupted(ctx.exec_ctx, &mut count).await?;
				return Ok(Value::Array(Array::new()));
			}

			#[expect(clippy::mutable_key_type)]
			let mut documents: HashMap<Value, (f64, Vec<Object>)> = HashMap::new();

			for result_list in results {
				if let Value::Array(array) = result_list {
					if array.is_empty() {
						check_interrupted(ctx.exec_ctx, &mut count).await?;
						continue;
					}
					for (rank, doc) in array.into_iter().enumerate() {
						if let Value::Object(mut obj) = doc
							&& let Some(id_value) = obj.remove("id")
						{
							let rrf_contribution = 1.0 / (rrf_constant + (rank + 1) as f64);
							match documents.entry(id_value) {
								Entry::Vacant(entry) => {
									entry.insert((rrf_contribution, vec![obj]));
								}
								Entry::Occupied(e) => {
									let (score, objects) = e.into_mut();
									*score += rrf_contribution;
									objects.push(obj);
								}
							}
						}
						check_interrupted(ctx.exec_ctx, &mut count).await?;
					}
				} else {
					check_interrupted(ctx.exec_ctx, &mut count).await?;
				}
			}

			let mut scored_docs = BinaryHeap::with_capacity(limit.min(documents.len()));
			for (id, (score, objects)) in documents {
				if score.is_finite() {
					if scored_docs.len() < limit {
						scored_docs.push(FusionDoc(score, id, objects));
					} else if let Some(FusionDoc(worst_score, _, _)) = scored_docs.peek()
						&& score > *worst_score
					{
						scored_docs.pop();
						scored_docs.push(FusionDoc(score, id, objects));
					}
				}
				check_interrupted(ctx.exec_ctx, &mut count).await?;
			}

			let mut result_array = Array::new();
			while let Some(doc) = scored_docs.pop() {
				let mut obj = Object::default();
				for mut o in doc.2 {
					obj.append(&mut o.0);
				}
				obj.insert("id", doc.1);
				obj.insert("rrf_score", Value::Number(Number::Float(doc.0)));
				result_array.push(Value::Object(obj));
				check_interrupted(ctx.exec_ctx, &mut count).await?;
			}
			// Min-heap pop yields ascending order; reverse for descending score order
			result_array.0.reverse();

			Ok(Value::Array(result_array))
		})
	}
}

// =========================================================================
// search::linear - ScalarFunction
// =========================================================================

/// Weighted linear combination to fuse multiple ranked result lists.
///
/// Usage: `search::linear([$vs, $ft], [2, 1], 10, 'minmax')`
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchLinear;

impl ScalarFunction for SearchLinear {
	fn name(&self) -> &'static str {
		"search::linear"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Scalar, "search::linear", Fallibility::VALUE)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::PURE
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("results", Kind::Array(Box::new(Kind::Any), None))
			.arg("weights", Kind::Array(Box::new(Kind::Number), None))
			.arg("limit", Kind::Number)
			.arg("norm", Kind::String)
			.returns(Kind::Array(Box::new(Kind::Any), None))
	}

	fn is_pure(&self) -> bool {
		false // Needs context for cancellation checks
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			// results, weights, limit and norm are all required.
			let (results, weights, limit, norm): (Array, Array, i64, String) =
				FromArgs::from_args("search::linear", args)?;
			let limit = if limit < 1 {
				anyhow::bail!(Error::InvalidFunctionArguments {
					name: "search::linear".to_string(),
					message: "Limit must be at least 1".to_string(),
				});
			} else {
				limit as usize
			};
			if weights.len() != results.len() {
				anyhow::bail!(Error::InvalidFunctionArguments {
					name: "search::linear".to_string(),
					message: "The results and the weights array should have the same length"
						.to_string(),
				});
			}
			let weight_values = validate_linear_weights(&weights)?;
			let norm = match norm.as_str() {
				"minmax" => LinearNorm::MinMax,
				"zscore" => LinearNorm::ZScore,
				_ => anyhow::bail!(Error::InvalidFunctionArguments {
					name: "search::linear".to_string(),
					message: "Norm must be 'minmax' or 'zscore'".to_string(),
				}),
			};

			let mut count = 0;
			if results.is_empty() {
				check_interrupted(ctx.exec_ctx, &mut count).await?;
				return Ok(Value::Array(Array::new()));
			}

			let results_len = results.len();
			#[expect(clippy::mutable_key_type)]
			let mut documents: HashMap<Value, (Vec<Option<f64>>, Vec<Object>)> = HashMap::new();

			for (list_idx, result_list) in results.into_iter().enumerate() {
				if let Value::Array(array) = result_list {
					if array.is_empty() {
						check_interrupted(ctx.exec_ctx, &mut count).await?;
						continue;
					}
					for (rank, doc) in array.into_iter().enumerate() {
						if let Value::Object(mut obj) = doc
							&& let Some(id_value) = obj.remove("id")
						{
							let score = extract_linear_doc_score(&obj, list_idx, rank)?;

							match documents.entry(id_value) {
								Entry::Vacant(entry) => {
									let mut scores = vec![None; results_len];
									scores[list_idx] = Some(score);
									entry.insert((scores, vec![obj]));
								}
								Entry::Occupied(e) => {
									let (scores, objects) = e.into_mut();
									scores[list_idx] = Some(score);
									objects.push(obj);
								}
							}
						}
						check_interrupted(ctx.exec_ctx, &mut count).await?;
					}
				} else {
					check_interrupted(ctx.exec_ctx, &mut count).await?;
				}
			}

			// Compute normalization parameters
			let mut all_scores_by_list: Vec<Vec<f64>> = vec![Vec::new(); results_len];
			for (scores, _) in documents.values() {
				for (list_idx, &score) in scores.iter().enumerate() {
					if let Some(score) = score {
						all_scores_by_list[list_idx].push(score);
					}
				}
				check_interrupted(ctx.exec_ctx, &mut count).await?;
			}

			let normalized_params: Vec<NormParams> = all_scores_by_list
				.iter()
				.map(|list_scores| NormParams::from_scores(norm, list_scores))
				.collect();

			let mut scored_docs = BinaryHeap::with_capacity(limit.min(documents.len()));
			for (id, (scores, objects)) in documents {
				let mut combined_score = 0.0;
				for (list_idx, &score) in scores.iter().enumerate() {
					if let Some(score) = score {
						let weight = weight_values[list_idx];
						let normalized_score = normalized_params[list_idx].normalize(score);
						combined_score += weight * normalized_score;
					}
				}

				if combined_score.is_finite() {
					if scored_docs.len() < limit {
						scored_docs.push(FusionDoc(combined_score, id, objects));
					} else if let Some(FusionDoc(worst_score, _, _)) = scored_docs.peek()
						&& combined_score > *worst_score
					{
						scored_docs.pop();
						scored_docs.push(FusionDoc(combined_score, id, objects));
					}
				}
				check_interrupted(ctx.exec_ctx, &mut count).await?;
			}

			let mut result_array = Array::new();
			while let Some(doc) = scored_docs.pop() {
				let mut obj = Object::default();
				for mut o in doc.2 {
					obj.append(&mut o.0);
				}
				obj.insert("id", doc.1);
				obj.insert("linear_score", Value::Number(Number::Float(doc.0)));
				result_array.push(Value::Object(obj));
				check_interrupted(ctx.exec_ctx, &mut count).await?;
			}
			// Min-heap pop yields ascending order; reverse for descending score order
			result_array.0.reverse();

			Ok(Value::Array(result_array))
		})
	}
}

// =========================================================================
// Helpers
// =========================================================================

/// Fail with [`crate::err::EngineError::QueryTimedout`] or
/// [`crate::err::EngineError::QueryCancelled`] when the context or execution
/// cancellation token signals that processing must stop.
#[inline]
async fn check_interrupted(
	exec_ctx: &crate::exec::ExecutionContext,
	count: &mut usize,
) -> Result<()> {
	let frozen = exec_ctx.ctx();
	frozen.expect_not_done(Some(*count)).await?;
	if exec_ctx.cancellation().is_cancelled() {
		frozen.expect_not_timedout().await?;
		anyhow::bail!(crate::err::EngineError::QueryCancelled);
	}
	*count += 1;
	Ok(())
}

/// Extract the RecordId from the current row value.
///
/// The current row is a Value::Object with an "id" field containing the RecordId.
fn extract_record_id(ctx: &EvalContext<'_>) -> Result<crate::val::RecordId> {
	let current = ctx.value_in_scope().read()?.ok_or_else(|| {
		anyhow::anyhow!("Index function requires a current document (must be used in SELECT)")
	})?;

	if let Value::Object(obj) = current {
		match obj.get("id") {
			Some(Value::RecordId(rid)) => Ok(rid.clone()),
			Some(_) => Err(anyhow::anyhow!("Current document 'id' field is not a RecordId")),
			None => Err(anyhow::anyhow!("Current document has no 'id' field")),
		}
	} else if let Value::RecordId(rid) = current {
		Ok(rid.clone())
	} else {
		Err(anyhow::anyhow!(
			"Expected current document to be an Object, got: {}",
			current.kind_of()
		))
	}
}

// =========================================================================
// Registration
// =========================================================================

/// The `search::*` scalar builtins.
pub(super) const SCALARS: &[&dyn ScalarFunction] = &[&SearchAnalyze, &SearchRrf, &SearchLinear];

pub fn register(registry: &mut FunctionRegistry) {
	// Index functions (bound to WHERE clause MATCHES predicates)
	registry.register_index_function(SearchHighlight);
	registry.register_index_function(SearchScore);
	registry.register_index_function(SearchOffsets);
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::exec::operators::test_util::TestDb;

	fn doc(id: &str) -> Value {
		let mut obj = Object::default();
		obj.insert("id", Value::from(id));
		Value::Object(obj)
	}

	#[tokio::test]
	async fn rrf_and_linear_cap_heap_capacity_on_huge_limit() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);

		let empty_lists = Value::Array(Array::from(vec![Value::Array(Array::new())]));
		let rrf_res = SearchRrf
			.invoke_async(&eval, vec![empty_lists.clone(), Value::from(i64::MAX)])
			.await
			.expect("search::rrf succeeds with huge limit");
		assert_eq!(rrf_res, Value::Array(Array::new()));

		let weights = Value::Array(Array::from(vec![Value::from(1)]));
		let linear_res = SearchLinear
			.invoke_async(
				&eval,
				vec![empty_lists, weights, Value::from(i64::MAX), Value::from("minmax")],
			)
			.await
			.expect("search::linear succeeds with huge limit");
		assert_eq!(linear_res, Value::Array(Array::new()));

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn linear_rank_fallback_is_per_list() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);

		let list0 = Value::Array(Array::from(vec![doc("d1"), doc("d2")]));
		let list1 = Value::Array(Array::from(vec![doc("d3"), doc("d1"), doc("d4")]));
		let results = Value::Array(Array::from(vec![list0, list1]));
		let weights = Value::Array(Array::from(vec![Value::from(1.0), Value::from(1.0)]));

		let Value::Array(out) = SearchLinear
			.invoke_async(&eval, vec![results, weights, Value::from(10), Value::from("minmax")])
			.await
			.expect("search::linear succeeds")
		else {
			panic!("expected array output");
		};

		let d1_score = out
			.iter()
			.find_map(|v| {
				if let Value::Object(obj) = v
					&& obj.get("id") == Some(&Value::from("d1"))
					&& let Some(Value::Number(n)) = obj.get("linear_score")
				{
					Some(n.as_float())
				} else {
					None
				}
			})
			.expect("d1 in output");
		assert!((d1_score - 1.25).abs() < 1e-12, "expected 1.25, got {d1_score}");

		exec.txn().cancel().await.expect("cancel");
	}

	fn scored_doc(id: &str, field: &str, val: f64) -> Value {
		let mut obj = Object::default();
		obj.insert("id", Value::from(id));
		obj.insert(field, Value::Number(Number::Float(val)));
		Value::Object(obj)
	}

	fn extract_id_scores(val: Value) -> Vec<(String, f64)> {
		let Value::Array(arr) = val else {
			panic!("expected Value::Array, got {val:?}");
		};
		arr.into_iter()
			.map(|v| {
				let Value::Object(obj) = v else {
					panic!("expected Value::Object, got {v:?}");
				};
				let Some(Value::String(id)) = obj.get("id") else {
					panic!("expected string id in {obj:?}");
				};
				let Some(Value::Number(score)) = obj.get("linear_score") else {
					panic!("expected numeric linear_score in {obj:?}");
				};
				(id.to_string(), score.as_float())
			})
			.collect()
	}

	#[tokio::test]
	async fn linear_zero_score_minmax_and_zscore() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);
		let frozen = exec.ctx();

		let list = Value::Array(Array::from(vec![
			scored_doc("d1", "score", 0.0),
			scored_doc("d2", "score", 0.5),
			scored_doc("d3", "score", 1.0),
		]));
		let results = Array::from(vec![list]);
		let weights = Array::from(vec![Value::from(1.0)]);

		// MinMax: min = 0.0, range = 1.0 -> d3 = 1.0, d2 = 0.5, d1 = 0.0
		let builtin_minmax = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(10),
						Value::from("minmax"),
					],
				)
				.await
				.expect("builtin search::linear minmax succeeds"),
		);
		let fnc_minmax = extract_id_scores(
			crate::fnc::search::linear(
				frozen,
				(results.clone(), weights.clone(), 10, "minmax".to_string()),
			)
			.await
			.expect("fnc search::linear minmax succeeds"),
		);

		for out in [&builtin_minmax, &fnc_minmax] {
			assert_eq!(out.len(), 3);
			assert_eq!(out[0].0, "d3");
			assert!((out[0].1 - 1.0).abs() < 1e-12, "expected 1.0, got {}", out[0].1);
			assert_eq!(out[1].0, "d2");
			assert!((out[1].1 - 0.5).abs() < 1e-12, "expected 0.5, got {}", out[1].1);
			assert_eq!(out[2].0, "d1");
			assert!((out[2].1 - 0.0).abs() < 1e-12, "expected 0.0, got {}", out[2].1);
		}

		// ZScore: mean = 0.5, std_dev = sqrt(1/6)
		// d3 = +sqrt(1.5), d2 = 0.0, d1 = -sqrt(1.5)
		let expected_hi = (1.5_f64).sqrt();
		let builtin_zscore = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(10),
						Value::from("zscore"),
					],
				)
				.await
				.expect("builtin search::linear zscore succeeds"),
		);
		let fnc_zscore = extract_id_scores(
			crate::fnc::search::linear(frozen, (results, weights, 10, "zscore".to_string()))
				.await
				.expect("fnc search::linear zscore succeeds"),
		);

		for out in [&builtin_zscore, &fnc_zscore] {
			assert_eq!(out.len(), 3);
			assert_eq!(out[0].0, "d3");
			assert!(
				(out[0].1 - expected_hi).abs() < 1e-12,
				"expected {expected_hi}, got {}",
				out[0].1
			);
			assert_eq!(out[1].0, "d2");
			assert!((out[1].1 - 0.0).abs() < 1e-12, "expected 0.0, got {}", out[1].1);
			assert_eq!(out[2].0, "d1");
			assert!(
				(out[2].1 + expected_hi).abs() < 1e-12,
				"expected {}, got {}",
				-expected_hi,
				out[2].1
			);
		}

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn linear_negative_scores_and_absent_documents() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);
		let frozen = exec.ctx();

		// d3 is absent from list1; d1 and d2 have negative ft_score in list1.
		let list0 = Value::Array(Array::from(vec![
			scored_doc("d1", "score", -1.0),
			scored_doc("d2", "score", 0.0),
			scored_doc("d3", "score", 1.0),
		]));
		let list1 = Value::Array(Array::from(vec![
			scored_doc("d1", "ft_score", -2.0),
			scored_doc("d2", "ft_score", -4.0),
		]));
		let results = Array::from(vec![list0, list1]);
		let weights = Array::from(vec![Value::from(3.0), Value::from(1.0)]);

		// MinMax:
		// list0 [-1, 0, 1] -> d1: 0.0, d2: 0.5, d3: 1.0
		// list1 [-2, -4]   -> d1: 1.0, d2: 0.0, d3: absent (no contribution)
		// combined (3 * list0 + 1 * list1): d3 = 3.0, d2 = 1.5, d1 = 1.0
		let builtin_minmax = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(10),
						Value::from("minmax"),
					],
				)
				.await
				.expect("builtin search::linear minmax succeeds"),
		);
		let fnc_minmax = extract_id_scores(
			crate::fnc::search::linear(
				frozen,
				(results.clone(), weights.clone(), 10, "minmax".to_string()),
			)
			.await
			.expect("fnc search::linear minmax succeeds"),
		);

		for out in [&builtin_minmax, &fnc_minmax] {
			assert_eq!(out.len(), 3);
			assert_eq!(out[0].0, "d3");
			assert!((out[0].1 - 3.0).abs() < 1e-12);
			assert_eq!(out[1].0, "d2");
			assert!((out[1].1 - 1.5).abs() < 1e-12);
			assert_eq!(out[2].0, "d1");
			assert!((out[2].1 - 1.0).abs() < 1e-12);
		}

		// ZScore:
		// list0 [-1, 0, 1]: mean = 0, std_dev = sqrt(2/3) -> z = [-sqrt(1.5), 0, +sqrt(1.5)]
		// list1 [-2, -4]:   mean = -3, std_dev = 1.0      -> d1: +1.0, d2: -1.0, d3: absent
		let z = (1.5_f64).sqrt();
		let builtin_zscore = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(10),
						Value::from("zscore"),
					],
				)
				.await
				.expect("builtin search::linear zscore succeeds"),
		);
		let fnc_zscore = extract_id_scores(
			crate::fnc::search::linear(frozen, (results, weights, 10, "zscore".to_string()))
				.await
				.expect("fnc search::linear zscore succeeds"),
		);

		for out in [&builtin_zscore, &fnc_zscore] {
			assert_eq!(out.len(), 3);
			assert_eq!(out[0].0, "d3");
			assert!((out[0].1 - 3.0 * z).abs() < 1e-12);
			assert_eq!(out[1].0, "d2");
			assert!((out[1].1 - (-1.0)).abs() < 1e-12);
			assert_eq!(out[2].0, "d1");
			assert!((out[2].1 - (-3.0 * z + 1.0)).abs() < 1e-12);
		}

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn linear_single_non_positive_score_and_rejects_non_finite_doc_scores() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);
		let frozen = exec.ctx();

		// Single negative score under both norms produces 0.0 without division by zero.
		for norm in ["minmax", "zscore"] {
			let results =
				Array::from(vec![Value::Array(Array::from(vec![scored_doc("d1", "score", -5.0)]))]);
			let weights = Array::from(vec![Value::from(2.0)]);

			let builtin_out = extract_id_scores(
				SearchLinear
					.invoke_async(
						&eval,
						vec![
							Value::Array(results.clone()),
							Value::Array(weights.clone()),
							Value::from(10),
							Value::from(norm),
						],
					)
					.await
					.expect("builtin single negative score succeeds"),
			);
			let fnc_out = extract_id_scores(
				crate::fnc::search::linear(frozen, (results, weights, 10, norm.to_string()))
					.await
					.expect("fnc single negative score succeeds"),
			);

			assert_eq!(builtin_out, vec![("d1".to_string(), 0.0)]);
			assert_eq!(fnc_out, vec![("d1".to_string(), 0.0)]);
		}

		// Non-finite document scores (`score`, `ft_score`, `distance` = NaN / +inf / -inf,
		// and `distance = -1.0` where `1.0 / (1.0 + d) = +inf`) are rejected with
		// `InvalidFunctionArguments` rather than silently mapped to `None` (absent).
		let doc_with_num = |id: &str, field: &str, n: Number| -> Value {
			let mut obj = Object::default();
			obj.insert("id", Value::from(id));
			obj.insert(field, Value::Number(n));
			Value::Object(obj)
		};

		let bad_doc_cases = [
			(
				doc_with_num("d", "score", Number::Float(f64::NAN)),
				"Document 'score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "score", Number::Float(f64::INFINITY)),
				"Document 'score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "score", Number::Float(f64::NEG_INFINITY)),
				"Document 'score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "score", Number::F32(f32::NAN)),
				"Document 'score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "ft_score", Number::Float(f64::NAN)),
				"Document 'ft_score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "ft_score", Number::Float(f64::INFINITY)),
				"Document 'ft_score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "ft_score", Number::Float(f64::NEG_INFINITY)),
				"Document 'ft_score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "ft_score", Number::F16(surrealdb_types::f16::INFINITY)),
				"Document 'ft_score' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "distance", Number::Float(f64::NAN)),
				"Document 'distance' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "distance", Number::Float(f64::INFINITY)),
				"Document 'distance' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "distance", Number::Float(f64::NEG_INFINITY)),
				"Document 'distance' at index 0 in result list 0 must be a finite number",
			),
			(
				doc_with_num("d", "distance", Number::Float(-1.0)),
				"Document 'distance' at index 0 in result list 0 produces a non-finite score",
			),
		];

		for norm in ["minmax", "zscore"] {
			for (bad_doc, expected_msg) in &bad_doc_cases {
				let results = Array::from(vec![Value::Array(Array::from(vec![
					bad_doc.clone(),
					scored_doc("valid", "score", 1.0),
				]))]);
				let weights = Array::from(vec![Value::from(1.0)]);

				let builtin_err = SearchLinear
					.invoke_async(
						&eval,
						vec![
							Value::Array(results.clone()),
							Value::Array(weights.clone()),
							Value::from(10),
							Value::from(norm),
						],
					)
					.await
					.expect_err("builtin search::linear must reject non-finite document score");
				assert!(
					matches!(
						builtin_err.downcast_ref::<Error>(),
						Some(Error::InvalidFunctionArguments { name, message })
							if name == "search::linear" && message == expected_msg
					),
					"unexpected builtin error for {bad_doc:?} ({norm}): {builtin_err:#}"
				);

				let fnc_err =
					crate::fnc::search::linear(frozen, (results, weights, 10, norm.to_string()))
						.await
						.expect_err("fnc search::linear must reject non-finite document score");
				assert!(
					matches!(
						fnc_err.downcast_ref::<Error>(),
						Some(Error::InvalidFunctionArguments { name, message })
							if name == "search::linear" && message == expected_msg
					),
					"unexpected fnc error for {bad_doc:?} ({norm}): {fnc_err:#}"
				);
			}

			// Multi-list zscore/minmax with a non-finite score at a non-zero list and rank
			// reports the exact document index and result list index.
			let multi_results = Array::from(vec![
				Value::Array(Array::from(vec![
					scored_doc("doc1", "score", 10.0),
					scored_doc("doc2", "score", 5.0),
				])),
				Value::Array(Array::from(vec![
					scored_doc("doc2", "ft_score", 1.0),
					scored_doc("doc1", "ft_score", f64::NAN),
					scored_doc("doc3", "ft_score", 5.0),
				])),
			]);
			let multi_weights = Array::from(vec![Value::from(1.0), Value::from(1.0)]);
			let expected_multi =
				"Document 'ft_score' at index 1 in result list 1 must be a finite number";

			let builtin_err = SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(multi_results.clone()),
						Value::Array(multi_weights.clone()),
						Value::from(10),
						Value::from(norm),
					],
				)
				.await
				.expect_err("builtin search::linear must reject non-finite ft_score in list 1");
			assert!(builtin_err.to_string().contains(expected_multi), "got {builtin_err:#}");

			let fnc_err = crate::fnc::search::linear(
				frozen,
				(multi_results, multi_weights, 10, norm.to_string()),
			)
			.await
			.expect_err("fnc search::linear must reject non-finite ft_score in list 1");
			assert!(fnc_err.to_string().contains(expected_multi), "got {fnc_err:#}");
		}

		exec.txn().cancel().await.expect("cancel");
	}

	fn sample_multi_list_results() -> (Array, Array) {
		let list0 = Value::Array(Array::from(vec![
			scored_doc("d1", "score", 0.9),
			scored_doc("d2", "score", 0.6),
			scored_doc("d3", "score", 0.3),
		]));
		let list1 = Value::Array(Array::from(vec![
			scored_doc("d4", "ft_score", 5.0),
			scored_doc("d1", "ft_score", 4.0),
			scored_doc("d5", "ft_score", 1.0),
		]));
		let results = Array::from(vec![list0, list1]);
		let weights = Array::from(vec![Value::from(1.0), Value::from(1.0)]);
		(results, weights)
	}

	#[tokio::test]
	async fn rrf_and_linear_fail_on_cancelled_context_without_partial_ranking() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let (results, weights) = sample_multi_list_results();

		// 1. Context cancelled via `Context::add_cancel()`
		let mut cancelled_ctx = crate::ctx::Context::new_child(exec.ctx());
		cancelled_ctx.add_cancel().cancel();
		let cancelled_frozen = cancelled_ctx.freeze();
		let cancelled_exec = exec.with_new_ctx(std::sync::Arc::clone(&cancelled_frozen));
		let cancelled_eval = EvalContext::from_exec_ctx(&cancelled_exec);

		let rrf_err = SearchRrf
			.invoke_async(&cancelled_eval, vec![Value::Array(results.clone()), Value::from(10)])
			.await
			.expect_err("builtin search::rrf must fail on cancelled context");
		assert!(
			crate::err::is_query_cancelled(&rrf_err),
			"expected QueryCancelled, got {rrf_err:#}"
		);

		let fnc_rrf_err =
			crate::fnc::search::rrf(&cancelled_frozen, (results.clone(), 10, Optional(None)))
				.await
				.expect_err("fnc search::rrf must fail on cancelled context");
		assert!(
			crate::err::is_query_cancelled(&fnc_rrf_err),
			"expected QueryCancelled, got {fnc_rrf_err:#}"
		);

		for norm in ["minmax", "zscore"] {
			let linear_err = SearchLinear
				.invoke_async(
					&cancelled_eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(10),
						Value::from(norm),
					],
				)
				.await
				.expect_err("builtin search::linear must fail on cancelled context");
			assert!(
				crate::err::is_query_cancelled(&linear_err),
				"expected QueryCancelled for {norm}, got {linear_err:#}"
			);

			let fnc_linear_err = crate::fnc::search::linear(
				&cancelled_frozen,
				(results.clone(), weights.clone(), 10, norm.to_string()),
			)
			.await
			.expect_err("fnc search::linear must fail on cancelled context");
			assert!(
				crate::err::is_query_cancelled(&fnc_linear_err),
				"expected QueryCancelled for fnc {norm}, got {fnc_linear_err:#}"
			);
		}

		// Empty and nested-empty inputs also propagate cancellation rather than succeeding.
		for (empty_results, empty_weights) in [
			(Array::new(), Array::new()),
			(Array::from(vec![Value::Array(Array::new())]), Array::from(vec![Value::from(1.0)])),
		] {
			let err = SearchRrf
				.invoke_async(
					&cancelled_eval,
					vec![Value::Array(empty_results.clone()), Value::from(10)],
				)
				.await
				.expect_err("empty search::rrf must fail on cancelled context");
			assert!(crate::err::is_query_cancelled(&err));

			let err = SearchLinear
				.invoke_async(
					&cancelled_eval,
					vec![
						Value::Array(empty_results),
						Value::Array(empty_weights),
						Value::from(10),
						Value::from("minmax"),
					],
				)
				.await
				.expect_err("empty search::linear must fail on cancelled context");
			assert!(crate::err::is_query_cancelled(&err));
		}

		// 2. ExecutionContext cancelled via `CancellationToken` alone
		let token = tokio_util::sync::CancellationToken::new();
		token.cancel();
		let token_exec = exec.clone().with_cancellation(token);
		let token_eval = EvalContext::from_exec_ctx(&token_exec);

		let rrf_token_err = SearchRrf
			.invoke_async(&token_eval, vec![Value::Array(results.clone()), Value::from(10)])
			.await
			.expect_err("search::rrf must fail when ExecutionContext token is cancelled");
		assert!(crate::err::is_query_cancelled(&rrf_token_err));

		let linear_token_err = SearchLinear
			.invoke_async(
				&token_eval,
				vec![
					Value::Array(results),
					Value::Array(weights),
					Value::from(10),
					Value::from("minmax"),
				],
			)
			.await
			.expect_err("search::linear must fail when ExecutionContext token is cancelled");
		assert!(crate::err::is_query_cancelled(&linear_token_err));

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn rrf_and_linear_fail_on_expired_deadline_and_query_timeout() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let (results, weights) = sample_multi_list_results();

		let direct_timeout = std::time::Duration::from_millis(25);
		let mut direct_ctx = crate::ctx::Context::new_child(exec.ctx());
		direct_ctx.add_deadline(web_time::Instant::now(), direct_timeout);
		let direct_frozen = direct_ctx.freeze();

		// Parent context carrying QUERY_TIMEOUT while child statement context carries none.
		let query_timeout = std::time::Duration::from_millis(75);
		let mut root_with_query_timeout = crate::ctx::Context::new_child(exec.ctx());
		root_with_query_timeout.add_deadline(web_time::Instant::now(), query_timeout);
		let root_frozen = root_with_query_timeout.freeze();
		let child_frozen = crate::ctx::Context::new_child(&root_frozen).freeze();

		for (frozen_case, expected_timeout) in
			[(&direct_frozen, direct_timeout), (&child_frozen, query_timeout)]
		{
			let case_exec = exec.with_new_ctx(std::sync::Arc::clone(frozen_case));
			let case_eval = EvalContext::from_exec_ctx(&case_exec);

			let rrf_err = SearchRrf
				.invoke_async(&case_eval, vec![Value::Array(results.clone()), Value::from(10)])
				.await
				.expect_err("builtin search::rrf must fail on expired deadline");
			assert!(
				matches!(
					crate::err::engine_error(&rrf_err),
					Some(crate::err::EngineError::QueryTimedout(d)) if *d == expected_timeout
				),
				"expected QueryTimedout({expected_timeout:?}), got {rrf_err:#}"
			);

			let fnc_rrf_err =
				crate::fnc::search::rrf(frozen_case, (results.clone(), 10, Optional(None)))
					.await
					.expect_err("fnc search::rrf must fail on expired deadline");
			assert!(
				matches!(
					crate::err::engine_error(&fnc_rrf_err),
					Some(crate::err::EngineError::QueryTimedout(d)) if *d == expected_timeout
				),
				"expected QueryTimedout({expected_timeout:?}), got {fnc_rrf_err:#}"
			);

			for norm in ["minmax", "zscore"] {
				let linear_err = SearchLinear
					.invoke_async(
						&case_eval,
						vec![
							Value::Array(results.clone()),
							Value::Array(weights.clone()),
							Value::from(10),
							Value::from(norm),
						],
					)
					.await
					.expect_err("builtin search::linear must fail on expired deadline");
				assert!(
					matches!(
						crate::err::engine_error(&linear_err),
						Some(crate::err::EngineError::QueryTimedout(d)) if *d == expected_timeout
					),
					"expected QueryTimedout({expected_timeout:?}) for {norm}, got {linear_err:#}"
				);

				let fnc_linear_err = crate::fnc::search::linear(
					frozen_case,
					(results.clone(), weights.clone(), 10, norm.to_string()),
				)
				.await
				.expect_err("fnc search::linear must fail on expired deadline");
				assert!(
					matches!(
						crate::err::engine_error(&fnc_linear_err),
						Some(crate::err::EngineError::QueryTimedout(d)) if *d == expected_timeout
					),
					"expected QueryTimedout({expected_timeout:?}) for fnc {norm}, got {fnc_linear_err:#}"
				);
			}
		}

		// When Executor's timeout guard also cancels the ExecutionContext token, the expired
		// Context deadline still reports QueryTimedout rather than QueryCancelled.
		let token = tokio_util::sync::CancellationToken::new();
		token.cancel();
		let both_exec = exec.with_new_ctx(direct_frozen).with_cancellation(token);
		let both_eval = EvalContext::from_exec_ctx(&both_exec);

		let rrf_both_err = SearchRrf
			.invoke_async(&both_eval, vec![Value::Array(results.clone()), Value::from(10)])
			.await
			.expect_err("search::rrf must fail with timeout when deadline and token both fired");
		assert!(crate::err::is_query_timedout(&rrf_both_err), "got {rrf_both_err:#}");

		let linear_both_err = SearchLinear
			.invoke_async(
				&both_eval,
				vec![
					Value::Array(results),
					Value::Array(weights),
					Value::from(10),
					Value::from("minmax"),
				],
			)
			.await
			.expect_err("search::linear must fail with timeout when deadline and token both fired");
		assert!(crate::err::is_query_timedout(&linear_both_err), "got {linear_both_err:#}");

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn rrf_and_linear_fail_when_cancelled_mid_ingestion_or_top_k_loop() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;

		// `yield_now!()` consumes 1 unit of Tokio's 128-unit cooperative budget every 32
		// iterations, yielding at `count = 127 * 32 = 4064`.
		// - `per_list = 2500` (5000 ingestion steps): yields at count = 4064 mid-ingestion in
		//   list1.
		// - `per_list = 1500` with distinct IDs (3000 ingestion steps + 3000 post-ingestion steps):
		//   completes ingestion in 94 budget units and yields at count = 4064 inside the
		//   post-ingestion normalization / top-k BinaryHeap loop.
		for per_list in [2500usize, 1500usize] {
			let list0 = Value::Array(Array::from(
				(0..per_list)
					.map(|i| scored_doc(&format!("a{i}"), "score", (per_list - i) as f64))
					.collect::<Vec<_>>(),
			));
			let list1 = Value::Array(Array::from(
				(0..per_list)
					.map(|i| scored_doc(&format!("b{i}"), "ft_score", (i + 1) as f64))
					.collect::<Vec<_>>(),
			));
			let results = Array::from(vec![list0, list1]);
			let weights = Array::from(vec![Value::from(2.0), Value::from(1.0)]);

			// SearchRrf
			{
				let mut child = crate::ctx::Context::new_child(exec.ctx());
				let canceller = child.add_cancel();
				let frozen = child.freeze();
				let run_exec = exec.with_new_ctx(frozen);
				let eval = EvalContext::from_exec_ctx(&run_exec);

				let cancel_task = tokio::spawn(async move {
					canceller.cancel();
				});

				let err = SearchRrf
					.invoke_async(&eval, vec![Value::Array(results.clone()), Value::from(10)])
					.await
					.expect_err("mid-loop cancelled search::rrf must return Err");
				cancel_task.await.expect("cancel task");
				assert!(
					crate::err::is_query_cancelled(&err),
					"expected QueryCancelled for per_list={per_list}, got {err:#}"
				);
			}

			// fnc::search::rrf
			{
				let mut child = crate::ctx::Context::new_child(exec.ctx());
				let canceller = child.add_cancel();
				let frozen = child.freeze();

				let cancel_task = tokio::spawn(async move {
					canceller.cancel();
				});

				let err = crate::fnc::search::rrf(&frozen, (results.clone(), 10, Optional(None)))
					.await
					.expect_err("mid-loop cancelled fnc::search::rrf must return Err");
				cancel_task.await.expect("cancel task");
				assert!(
					crate::err::is_query_cancelled(&err),
					"expected QueryCancelled for fnc per_list={per_list}, got {err:#}"
				);
			}

			// SearchLinear & fnc::search::linear
			for norm in ["minmax", "zscore"] {
				let mut child = crate::ctx::Context::new_child(exec.ctx());
				let canceller = child.add_cancel();
				let frozen = child.freeze();
				let run_exec = exec.with_new_ctx(frozen);
				let eval = EvalContext::from_exec_ctx(&run_exec);

				let cancel_task = tokio::spawn(async move {
					canceller.cancel();
				});

				let err = SearchLinear
					.invoke_async(
						&eval,
						vec![
							Value::Array(results.clone()),
							Value::Array(weights.clone()),
							Value::from(10),
							Value::from(norm),
						],
					)
					.await
					.expect_err("mid-loop cancelled search::linear must return Err");
				cancel_task.await.expect("cancel task");
				assert!(
					crate::err::is_query_cancelled(&err),
					"expected QueryCancelled for {norm} per_list={per_list}, got {err:#}"
				);

				let mut fnc_child = crate::ctx::Context::new_child(exec.ctx());
				let fnc_canceller = fnc_child.add_cancel();
				let fnc_frozen = fnc_child.freeze();

				let fnc_cancel_task = tokio::spawn(async move {
					fnc_canceller.cancel();
				});

				let fnc_err = crate::fnc::search::linear(
					&fnc_frozen,
					(results.clone(), weights.clone(), 10, norm.to_string()),
				)
				.await
				.expect_err("mid-loop cancelled fnc::search::linear must return Err");
				fnc_cancel_task.await.expect("cancel task");
				assert!(
					crate::err::is_query_cancelled(&fnc_err),
					"expected QueryCancelled for fnc {norm} per_list={per_list}, got {fnc_err:#}"
				);
			}
		}

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn rrf_and_linear_propagate_api_timeout_and_datastore_query_timeout() {
		let setup = "
			DEFINE API '/rrf'
				FOR get
				MIDDLEWARE api::timeout(0ns)
				THEN {
					{
						status: 200,
						body: search::rrf(
							[[{ id: 'd1' }, { id: 'd2' }], [{ id: 'd3' }, { id: 'd1' }]],
							10
						)
					};
				};
			DEFINE API '/linear'
				FOR get
				MIDDLEWARE api::timeout(0ns)
				THEN {
					{
						status: 200,
						body: search::linear(
							[[{ id: 'd1', score: 0.9 }, { id: 'd2', score: 0.4 }], [{ id: 'd3', score: 0.8 }, { id: 'd1', score: 0.7 }]],
							[1, 1],
							10,
							'minmax'
						)
					};
				};
		";
		let db = TestDb::new(setup).await;
		let session = TestDb::owner();

		// 1. DEFINE API + api::timeout(0ns) + api::invoke(...) must fail with HTTP 500 timeout
		// rather than returning HTTP 200 with a truncated, head-contaminated ranking.
		for path in ["/rrf", "/linear"] {
			let mut responses = db
				.datastore()
				.execute(&format!("RETURN api::invoke('{path}');"), &session, None)
				.await
				.expect("api::invoke query executes");
			let res = responses.remove(0).result.expect("api::invoke returns response object");
			let Value::Object(obj) = crate::val::convert_public_value_to_internal(res) else {
				panic!("expected response object for {path}");
			};
			assert_eq!(
				obj.get("status"),
				Some(&Value::from(500)),
				"expected status 500 on timed-out {path}, got {obj:?}"
			);
			let Some(Value::String(body)) = obj.get("body") else {
				panic!("expected error string body for {path}, got {obj:?}");
			};
			assert!(
				body.contains("exceeded the timeout"),
				"expected timeout message for {path}, got {body:?}"
			);
		}

		// 2. Direct `api::timeout` expression wrapping `search::rrf` / `search::linear` fails
		// with `QueryTimedout` even though the outer statement has no deadline of its own.
		for query in [
			"RETURN api::timeout({}, |$req| search::rrf([[{ id: 'd1' }, { id: 'd2' }], [{ id: 'd3' }, { id: 'd1' }]], 10), 0ns);",
			"RETURN api::timeout({}, |$req| search::linear([[{ id: 'd1', score: 1.0 }, { id: 'd2', score: 0.5 }], [{ id: 'd3', score: 0.8 }]], [1, 1], 10, 'minmax'), 0ns);",
		] {
			let mut responses =
				db.datastore().execute(query, &session, None).await.expect("query executes");
			let err =
				responses.remove(0).result.expect_err("timed-out api::timeout closure must fail");
			assert!(
				matches!(err.query_details(), Some(surrealdb_types::QueryError::TimedOut { .. })),
				"expected QueryError::TimedOut, got {err:?}"
			);
		}

		// 3. Global datastore `QUERY_TIMEOUT` (minimum 1ms in `DynamicConfiguration`) fails both
		// `search::rrf` and `search::linear` with `QueryError::TimedOut` when elapsed
		// mid-expression.
		db.datastore().set_query_timeout(Some(std::time::Duration::from_millis(1)));
		for query in [
			"RETURN [sleep(5ms), search::rrf([[{ id: 'd1' }, { id: 'd2' }], [{ id: 'd3' }, { id: 'd1' }]], 10)];",
			"RETURN [sleep(5ms), search::linear([[{ id: 'd1', score: 1.0 }, { id: 'd2', score: 0.5 }], [{ id: 'd3', score: 0.8 }]], [1, 1], 10, 'zscore')];",
		] {
			let mut responses =
				db.datastore().execute(query, &session, None).await.expect("query executes");
			let err = responses.remove(0).result.expect_err("timed-out query must fail");
			assert!(
				matches!(err.query_details(), Some(surrealdb_types::QueryError::TimedOut { .. })),
				"expected QueryError::TimedOut, got {err:?}"
			);
		}
		db.datastore().set_query_timeout(None);
	}

	fn assert_total_ord_laws<T, F>(make: F, scores: &[f64])
	where
		T: Ord + PartialOrd + Eq + PartialEq,
		F: Fn(f64) -> T,
	{
		let items: Vec<T> = scores.iter().copied().map(&make).collect();
		for (i, a) in items.iter().enumerate() {
			let same = make(scores[i]);
			assert!(a == &same, "Eq reflexivity violated at index {i} ({:?})", scores[i]);
			assert_eq!(
				a.cmp(&same),
				std::cmp::Ordering::Equal,
				"Ord reflexivity violated at index {i} ({:?})",
				scores[i]
			);

			for (j, b) in items.iter().enumerate() {
				let ab = a.cmp(b);
				let ba = b.cmp(a);
				assert_eq!(
					ab,
					ba.reverse(),
					"Ord antisymmetry violated for ({:?}, {:?})",
					scores[i],
					scores[j]
				);
				assert_eq!(
					a.partial_cmp(b),
					Some(ab),
					"PartialOrd disagrees with Ord for ({:?}, {:?})",
					scores[i],
					scores[j]
				);
				assert_eq!(
					a == b,
					ab.is_eq(),
					"Eq disagrees with Ord::Equal for ({:?}, {:?})",
					scores[i],
					scores[j]
				);

				for (k, c) in items.iter().enumerate() {
					let bc = b.cmp(c);
					let ac = a.cmp(c);
					if ab.is_le() && bc.is_le() {
						assert!(
							ac.is_le(),
							"Ord <= transitivity violated for ({:?}, {:?}, {:?})",
							scores[i],
							scores[j],
							scores[k]
						);
					}
					if ab.is_lt() && bc.is_lt() {
						assert!(
							ac.is_lt(),
							"Ord < transitivity violated for ({:?}, {:?}, {:?})",
							scores[i],
							scores[j],
							scores[k]
						);
					}
					if ab.is_eq() && bc.is_eq() {
						assert!(
							ac.is_eq(),
							"Ord == transitivity violated for ({:?}, {:?}, {:?})",
							scores[i],
							scores[j],
							scores[k]
						);
					}
				}
			}
		}
	}

	#[test]
	fn scored_doc_and_fusion_doc_ord_total_order_and_transitivity() {
		let scores = [
			f64::NEG_INFINITY,
			f64::MIN,
			-1e308,
			-1.0,
			-f64::MIN_POSITIVE,
			-f64::from_bits(1),
			-0.0,
			0.0,
			f64::from_bits(1),
			f64::MIN_POSITIVE,
			1.0,
			1e308,
			f64::MAX,
			f64::INFINITY,
			f64::NAN,
			-f64::NAN,
			f64::from_bits(0x7ff8_0000_0000_0001),
			f64::from_bits(0xfff8_0000_0000_0001),
			f64::from_bits(0x7ff0_0000_0000_0001),
		];

		assert_total_ord_laws(
			|s| crate::fnc::search::ScoredDoc(s, Value::from("d"), Vec::new()),
			&scores,
		);
		assert_total_ord_laws(|s| FusionDoc(s, Value::from("d"), Vec::new()), &scores);

		// Reversed total_cmp makes BinaryHeap act as a min-heap over finite scores.
		let finite = [-10.0, 3.5, 0.0, -0.5, 42.0, 1.0];
		let mut scored_heap = BinaryHeap::new();
		let mut fusion_heap = BinaryHeap::new();
		for (idx, &s) in finite.iter().enumerate() {
			scored_heap.push(crate::fnc::search::ScoredDoc(
				s,
				Value::from(format!("d{idx}")),
				Vec::new(),
			));
			fusion_heap.push(FusionDoc(s, Value::from(format!("d{idx}")), Vec::new()));
		}
		assert_eq!(scored_heap.peek().map(|d| d.0), Some(-10.0));
		assert_eq!(fusion_heap.peek().map(|d| d.0), Some(-10.0));

		let sorted_scored: Vec<f64> =
			scored_heap.into_sorted_vec().into_iter().map(|d| d.0).collect();
		assert_eq!(sorted_scored, vec![42.0, 3.5, 1.0, 0.0, -0.5, -10.0]);

		let mut popped_fusion = Vec::new();
		while let Some(d) = fusion_heap.pop() {
			popped_fusion.push(d.0);
		}
		popped_fusion.reverse();
		assert_eq!(popped_fusion, vec![42.0, 3.5, 1.0, 0.0, -0.5, -10.0]);
	}

	#[tokio::test]
	async fn linear_rejects_non_finite_weights_and_preserves_valid_weights() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);
		let frozen = exec.ctx();

		let single_list = Array::from(vec![Value::Array(Array::from(vec![
			scored_doc("a", "score", 1.0),
			scored_doc("b", "score", 2.0),
			scored_doc("c", "score", 3.0),
		]))]);

		let bad_single_weights = [
			Value::Number(Number::Float(f64::INFINITY)),
			Value::Number(Number::Float(f64::NEG_INFINITY)),
			Value::Number(Number::Float(f64::NAN)),
			Value::Number(Number::F32(f32::INFINITY)),
			Value::Number(Number::F32(f32::NEG_INFINITY)),
			Value::Number(Number::F32(f32::NAN)),
			Value::Number(Number::F16(surrealdb_types::f16::INFINITY)),
			Value::Number(Number::F16(surrealdb_types::f16::NEG_INFINITY)),
			Value::Number(Number::F16(surrealdb_types::f16::NAN)),
		];

		for norm in ["minmax", "zscore"] {
			for bad_weight in &bad_single_weights {
				let weights = Array::from(vec![bad_weight.clone()]);

				let builtin_err = SearchLinear
					.invoke_async(
						&eval,
						vec![
							Value::Array(single_list.clone()),
							Value::Array(weights.clone()),
							Value::from(2),
							Value::from(norm),
						],
					)
					.await
					.expect_err("builtin search::linear must reject non-finite weight");
				assert!(
					matches!(
						builtin_err.downcast_ref::<Error>(),
						Some(Error::InvalidFunctionArguments { name, message })
							if name == "search::linear"
								&& message == "Weight at index 0 must be a finite number"
					),
					"unexpected builtin error for {bad_weight:?} ({norm}): {builtin_err:#}"
				);

				let fnc_err = crate::fnc::search::linear(
					frozen,
					(single_list.clone(), weights, 2, norm.to_string()),
				)
				.await
				.expect_err("fnc search::linear must reject non-finite weight");
				assert!(
					matches!(
						fnc_err.downcast_ref::<Error>(),
						Some(Error::InvalidFunctionArguments { name, message })
							if name == "search::linear"
								&& message == "Weight at index 0 must be a finite number"
					),
					"unexpected fnc error for {bad_weight:?} ({norm}): {fnc_err:#}"
				);
			}

			// Non-finite weight at a non-zero index reports the offending index.
			let two_lists = Array::from(vec![single_list[0].clone(), single_list[0].clone()]);
			for bad in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
				let weights =
					Array::from(vec![Value::from(1.0), Value::Number(Number::Float(bad))]);
				let builtin_err = SearchLinear
					.invoke_async(
						&eval,
						vec![
							Value::Array(two_lists.clone()),
							Value::Array(weights.clone()),
							Value::from(2),
							Value::from(norm),
						],
					)
					.await
					.expect_err("builtin search::linear must reject non-finite weight at index 1");
				assert!(
					builtin_err.to_string().contains("Weight at index 1 must be a finite number"),
					"got {builtin_err:#}"
				);

				let fnc_err = crate::fnc::search::linear(
					frozen,
					(two_lists.clone(), weights, 2, norm.to_string()),
				)
				.await
				.expect_err("fnc search::linear must reject non-finite weight at index 1");
				assert!(
					fnc_err.to_string().contains("Weight at index 1 must be a finite number"),
					"got {fnc_err:#}"
				);
			}
		}

		// Finite zero and negative weights remain valid.
		let two_lists = Array::from(vec![
			Value::Array(Array::from(vec![
				scored_doc("a", "score", 0.0),
				scored_doc("b", "score", 10.0),
			])),
			Value::Array(Array::from(vec![
				scored_doc("a", "ft_score", 1.0),
				scored_doc("b", "ft_score", 3.0),
			])),
		]);
		let weights = Array::from(vec![Value::from(0.0), Value::from(-2.0)]);
		let builtin_out = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(two_lists.clone()),
						Value::Array(weights.clone()),
						Value::from(2),
						Value::from("minmax"),
					],
				)
				.await
				.expect("zero and negative finite weights succeed in builtin"),
		);
		let fnc_out = extract_id_scores(
			crate::fnc::search::linear(frozen, (two_lists, weights, 2, "minmax".to_string()))
				.await
				.expect("zero and negative finite weights succeed in fnc"),
		);
		for out in [&builtin_out, &fnc_out] {
			assert_eq!(out, &vec![("a".to_string(), 0.0), ("b".to_string(), -2.0)]);
		}

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn linear_skips_overflowed_combined_scores_and_preserves_top_k() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);
		let frozen = exec.ctx();

		// Scores [4, 1, 1, 0, 0, 0, -1, -1, -4] have exact mean = 0.0 and std_dev = 2.0,
		// yielding z-scores [+2.0, +0.5, +0.5, 0.0, 0.0, 0.0, -0.5, -0.5, -2.0].
		// With weights [1e308, -1e308]:
		// - `doc_nan`:    z0 = +2.0, z1 = +2.0 -> (+inf) + (-inf) = NaN (skipped)
		// - `doc_posinf`: absent in list0, z1 = -2.0 -> (-1e308) * (-2.0) = +inf (skipped)
		// - `doc_neginf`: z0 = -2.0, absent in list1 -> 1e308 * (-2.0) = -inf (skipped)
		// - `doc_first`:  z0 = +0.5, z1 = -0.5 -> 5e307 + 5e307 = 1e308
		// - `doc_second`: z0 = +0.5, z1 = 0.0  -> 5e307
		// All remaining documents have finite scores <= 0.0.
		let list0 = Value::Array(Array::from(vec![
			scored_doc("doc_nan", "score", 4.0),
			scored_doc("doc_first", "score", 1.0),
			scored_doc("doc_second", "score", 1.0),
			scored_doc("p1", "score", 0.0),
			scored_doc("p2", "score", 0.0),
			scored_doc("p3", "score", 0.0),
			scored_doc("p4", "score", -1.0),
			scored_doc("p5", "score", -1.0),
			scored_doc("doc_neginf", "score", -4.0),
		]));
		let list1 = Value::Array(Array::from(vec![
			scored_doc("doc_nan", "score", 4.0),
			scored_doc("q1", "score", 1.0),
			scored_doc("q2", "score", 1.0),
			scored_doc("doc_second", "score", 0.0),
			scored_doc("p1", "score", 0.0),
			scored_doc("p2", "score", 0.0),
			scored_doc("doc_first", "score", -1.0),
			scored_doc("p4", "score", -1.0),
			scored_doc("doc_posinf", "score", -4.0),
		]));
		let results = Array::from(vec![list0, list1]);
		let weights = Array::from(vec![Value::from(1e308), Value::from(-1e308)]);

		let builtin_zscore = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(2),
						Value::from("zscore"),
					],
				)
				.await
				.expect("builtin zscore with huge finite weights succeeds"),
		);
		let fnc_zscore = extract_id_scores(
			crate::fnc::search::linear(frozen, (results, weights, 2, "zscore".to_string()))
				.await
				.expect("fnc zscore with huge finite weights succeeds"),
		);

		for out in [&builtin_zscore, &fnc_zscore] {
			assert_eq!(out.len(), 2);
			for (id, score) in out {
				assert!(score.is_finite(), "non-finite score leaked for {id}: {score}");
			}
			assert_eq!(out[0].0, "doc_first");
			assert_eq!(out[0].1, 1e308);
			assert_eq!(out[1].0, "doc_second");
			assert_eq!(out[1].1, 5e307);
		}

		// Under minmax, weights [1e308, 1e308] overflow `doc_overflow` (1e308 + 1e308 = +inf)
		// while preserving finite top-k results.
		let mm_list0 = Value::Array(Array::from(vec![
			scored_doc("doc_overflow", "score", 2.0),
			scored_doc("doc_valid_hi", "score", 1.5),
			scored_doc("doc_valid_lo", "score", 0.0),
		]));
		let mm_list1 = Value::Array(Array::from(vec![
			scored_doc("doc_overflow", "score", 2.0),
			scored_doc("doc_valid_hi", "score", 0.5),
			scored_doc("doc_valid_lo", "score", 0.0),
		]));
		let mm_results = Array::from(vec![mm_list0, mm_list1]);
		let mm_weights = Array::from(vec![Value::from(1e308), Value::from(1e308)]);

		let builtin_mm = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(mm_results.clone()),
						Value::Array(mm_weights.clone()),
						Value::from(2),
						Value::from("minmax"),
					],
				)
				.await
				.expect("builtin minmax with huge finite weights succeeds"),
		);
		let fnc_mm = extract_id_scores(
			crate::fnc::search::linear(frozen, (mm_results, mm_weights, 2, "minmax".to_string()))
				.await
				.expect("fnc minmax with huge finite weights succeeds"),
		);

		for out in [&builtin_mm, &fnc_mm] {
			assert_eq!(out.len(), 2);
			for (id, score) in out {
				assert!(score.is_finite(), "non-finite score leaked for {id}: {score}");
			}
			assert_eq!(out[0].0, "doc_valid_hi");
			assert!((out[0].1 - 1e308).abs() <= 1e293, "expected ~1e308, got {}", out[0].1);
			assert_eq!(out[1].0, "doc_valid_lo");
			assert_eq!(out[1].1, 0.0);
		}

		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn linear_extreme_finite_scores_do_not_overflow_normalization() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);
		let frozen = exec.ctx();

		let results = Array::from(vec![Value::Array(Array::from(vec![
			scored_doc("low", "score", -1e308),
			scored_doc("mid", "score", 0.0),
			scored_doc("high", "score", 1e308),
		]))]);
		let weights = Array::from(vec![Value::from(1.0)]);

		let builtin_minmax = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(3),
						Value::from("minmax"),
					],
				)
				.await
				.expect("builtin minmax on extreme finite scores succeeds"),
		);
		let fnc_minmax = extract_id_scores(
			crate::fnc::search::linear(
				frozen,
				(results.clone(), weights.clone(), 3, "minmax".to_string()),
			)
			.await
			.expect("fnc minmax on extreme finite scores succeeds"),
		);
		for out in [&builtin_minmax, &fnc_minmax] {
			assert_eq!(
				out,
				&vec![
					("high".to_string(), 1.0),
					("mid".to_string(), 0.5),
					("low".to_string(), 0.0),
				]
			);
		}

		let expected_z = (1.5_f64).sqrt();
		let builtin_zscore = extract_id_scores(
			SearchLinear
				.invoke_async(
					&eval,
					vec![
						Value::Array(results.clone()),
						Value::Array(weights.clone()),
						Value::from(3),
						Value::from("zscore"),
					],
				)
				.await
				.expect("builtin zscore on extreme finite scores succeeds"),
		);
		let fnc_zscore = extract_id_scores(
			crate::fnc::search::linear(frozen, (results, weights, 3, "zscore".to_string()))
				.await
				.expect("fnc zscore on extreme finite scores succeeds"),
		);
		for out in [&builtin_zscore, &fnc_zscore] {
			assert_eq!(out.len(), 3);
			assert_eq!(out[0].0, "high");
			assert!((out[0].1 - expected_z).abs() < 1e-12);
			assert_eq!(out[1].0, "mid");
			assert!((out[1].1 - 0.0).abs() < 1e-12);
			assert_eq!(out[2].0, "low");
			assert!((out[2].1 + expected_z).abs() < 1e-12);
		}

		exec.txn().cancel().await.expect("cancel");
	}
}
