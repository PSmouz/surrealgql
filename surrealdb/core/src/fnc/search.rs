use std::collections::hash_map::Entry;
use std::collections::{BinaryHeap, HashMap};

use anyhow::Result;

use super::args::Optional;
use crate::catalog::providers::DatabaseProvider;
use crate::ctx::FrozenContext;
use crate::dbs::Options;
use crate::doc::CursorDoc;
use crate::exec::analyzer_function::StreamingAnalyzerFunction;
use crate::expr::Error;
use crate::idx::ft::analyzer::Analyzer;
use crate::val::{Array, Number, Object, Value};

pub async fn analyze(
	(ctx, opt): (&FrozenContext, Option<&Options>),
	(az, val): (Value, Value),
) -> Result<Value> {
	if let (Some(opt), Value::String(az), Value::String(val)) = (opt, az, val) {
		let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
		let az = ctx.tx().get_db_analyzer(ns, db, &az, opt.version).await?;
		let az = Analyzer::new(ctx.get_index_stores(), az).await?;
		let exec = crate::exec::entry::frame(ctx, opt, None).await;
		az.analyze(&StreamingAnalyzerFunction::new(&exec), val).await
	} else {
		Ok(Value::None)
	}
}

/// `search::score`, `search::highlight` and `search::offsets` answer from the
/// full-text index an index-driven scan holds for the record it is reading.
/// The operators of the engine evaluate them there; reached from any
/// other caller there is no index to answer from, and the answer is `NONE`.
pub async fn score(
	(_ctx, _doc): (&FrozenContext, Option<&CursorDoc>),
	(_match_ref,): (Value,),
) -> Result<Value> {
	Ok(Value::None)
}

/// See [`score`].
pub async fn highlight(
	(_ctx, _doc): (&FrozenContext, Option<&CursorDoc>),
	(_prefix, _suffix, _match_ref, Optional(_partial)): (Value, Value, Value, Optional<bool>),
) -> Result<Value> {
	Ok(Value::None)
}

/// See [`score`].
pub async fn offsets(
	(_ctx, _doc): (&FrozenContext, Option<&CursorDoc>),
	(_match_ref, Optional(_partial)): (Value, Optional<bool>),
) -> Result<Value> {
	Ok(Value::None)
}

/// Internal structure for storing scored documents during search result fusion
/// (used by both `search::rrf` and `search::linear`).
///
/// This tuple struct contains:
/// - `f64`: The accumulated fusion score for the document (RRF score or linear combination score)
/// - `Value`: The document ID used to identify the same document across different result lists
/// - `Vec<Object>`: Collection of original objects from different search results that will be
///   merged
///
/// Comparison traits (`Eq`, `Ord`, `PartialEq`, `PartialOrd`) delegate to
/// reversed [`f64::total_cmp`] on the score field so `Ord` forms a valid total
/// order across all `f64` bit patterns and `BinaryHeap` behaves as a min-heap
/// during top-k selection.
pub(crate) struct ScoredDoc(pub(crate) f64, pub(crate) Value, pub(crate) Vec<Object>);

impl PartialEq for ScoredDoc {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other).is_eq()
	}
}

impl Eq for ScoredDoc {}

impl PartialOrd for ScoredDoc {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for ScoredDoc {
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		other.0.total_cmp(&self.0)
	}
}

/// Implements Reciprocal Rank Fusion (RRF) to combine multiple ranked result
/// lists.
///
/// RRF is a method for combining results from different search algorithms
/// (e.g., vector search and full-text search) by computing a unified score
/// based on the reciprocal of each document's rank in each result list. The
/// algorithm uses the formula: `1 / (k + rank)` where `k` is the RRF constant
/// and `rank` is the 1-based position in the result list.
///
/// # Parameters
///
/// * `ctx` - The execution context for cancellation checking and transaction management
/// * `results` - An array of result lists, where each list contains documents with an "id" field
/// * `limit` - Maximum number of documents to return (must be ≥ 1)
/// * `rrf_constant` - Optional RRF constant (k) for score calculation (defaults to 60.0, must be ≥
///   0)
///
/// # Returns
///
/// Returns a `Value::Array` containing the top `limit` documents sorted by RRF
/// score in descending order. Each document includes:
/// - All original fields from the input documents (merged if the same document appears in multiple
///   lists)
/// - `id`: The document identifier
/// - `rrf_score`: The computed RRF score as a float
///
/// # Errors
///
/// * `Error::InvalidFunctionArguments` - If `limit` < 1 or `rrf_constant` < 0
/// * Context cancellation errors if the operation is cancelled during processing
///
/// # Example
///
/// ```surql
/// -- Combine vector search and full-text search results
/// LET $vector_results = SELECT id, distance FROM docs WHERE embedding <|5|> $query_vector;
/// LET $text_results = SELECT id, ft_score FROM docs WHERE text @@ 'search terms';
/// RETURN search::rrf([$vector_results, $text_results], 10, 60);
/// ```
pub async fn rrf(
	ctx: &FrozenContext,
	(results, limit, rrf_constant): (Array, i64, Optional<i64>),
) -> Result<Value> {
	let limit = if limit < 1 {
		anyhow::bail!(Error::InvalidFunctionArguments {
			name: "search::rrf".to_string(),
			message: "limit must be at least 1".to_string(),
		});
	} else {
		limit as usize
	};
	let rrf_constant = if let Some(rrf_constant) = rrf_constant.0 {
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
	if results.is_empty() {
		ctx.expect_not_done(Some(0)).await?;
		return Ok(Value::Array(Array::new()));
	}

	// Map to store document IDs with their accumulated RRF scores and original
	// objects. Key: document ID, Value: (accumulated_rrf_score,
	// vector_of_original_objects)
	#[expect(clippy::mutable_key_type)]
	let mut documents: HashMap<Value, (f64, Vec<Object>)> = HashMap::new();

	// Process each result list from the input array (e.g., vector search results,
	// full-text search results)
	let mut count = 0;
	for result_list in results {
		if let Value::Array(array) = result_list {
			if array.is_empty() {
				ctx.expect_not_done(Some(count)).await?;
				count += 1;
				continue;
			}
			// Process each document in this result list, using enumerate to get 0-based
			// rank
			for (rank, doc) in array.into_iter().enumerate() {
				if let Value::Object(mut obj) = doc {
					// Extract the document ID (required for RRF to identify same documents across
					// lists)
					if let Some(id_value) = obj.remove("id") {
						// Calculate RRF contribution using the standard formula: 1 / (k + rank + 1)
						// where k is the RRF constant and rank is converted from 0-based to 1-based
						let rrf_contribution = 1.0 / (rrf_constant + (rank + 1) as f64);

						// Store or merge the document based on whether we've seen this ID before
						match documents.entry(id_value) {
							// First time seeing this document ID - store it with its RRF
							// contribution
							Entry::Vacant(entry) => {
								entry.insert((rrf_contribution, vec![obj]));
							}
							// Document ID already exists - accumulate RRF scores and merge objects
							Entry::Occupied(e) => {
								let (score, objects) = e.into_mut();
								// Accumulate RRF scores (this is the core of RRF fusion)
								*score += rrf_contribution;
								// Keep all original objects for later merging
								objects.push(obj);
							}
						}
					}
				}
				ctx.expect_not_done(Some(count)).await?;
				count += 1;
			}
		} else {
			ctx.expect_not_done(Some(count)).await?;
			count += 1;
		}
	}

	// Use a min-heap (via reversed Ord) to efficiently maintain only the top
	// `limit` documents. This avoids sorting all documents when we only need the
	// top-k results.
	let mut scored_docs = BinaryHeap::with_capacity(limit.min(documents.len()));
	for (id, (score, objects)) in documents {
		if score.is_finite() {
			if scored_docs.len() < limit {
				// Heap not full yet - add document directly
				scored_docs.push(ScoredDoc(score, id, objects));
			} else if let Some(ScoredDoc(heap_min_score, _, _)) = scored_docs.peek()
				&& score > *heap_min_score
			{
				// Heap is full - only add if this document has a higher score than the heap minimum
				scored_docs.pop(); // Remove the lowest scoring document from top-k
				scored_docs.push(ScoredDoc(score, id, objects)); // Add the new higher scoring document
			}
		}
		ctx.expect_not_done(Some(count)).await?;
		count += 1;
	}

	// Build the final result array sorted by RRF score in descending order.
	// `into_sorted_vec()` on our min-heap (reversed Ord) yields documents from
	// highest to lowest score, so no reversal is needed.
	let sorted_docs = scored_docs.into_sorted_vec();
	let mut result_array = Array::with_capacity(sorted_docs.len());
	for doc in sorted_docs {
		// Merge all objects from the same document ID across different result lists
		// This combines fields like 'distance' from vector search and 'ft_score' from
		// full-text search
		let mut obj = Object::default();
		for mut o in doc.2 {
			obj.append(&mut o.0);
		}
		// Add the document ID back (was removed during processing) and the computed RRF
		// score
		obj.insert("id", doc.1);
		obj.insert("rrf_score", Value::Number(Number::Float(doc.0)));
		result_array.push(Value::Object(obj));
		ctx.expect_not_done(Some(count)).await?;
		count += 1;
	}
	Ok(Value::Array(result_array))
}

#[derive(Clone, Copy)]
pub(crate) enum LinearNorm {
	MinMax,
	ZScore,
}

#[derive(Clone, Copy)]
pub(crate) enum NormParams {
	MinMax {
		min: f64,
		range: f64,
	},
	MinMaxHalf {
		half_min: f64,
		half_range: f64,
	},
	ZScore {
		mean: f64,
		std_dev: f64,
	},
	ZScoreScaled {
		scale: f64,
		scaled_mean: f64,
		scaled_std_dev: f64,
	},
}

impl NormParams {
	pub(crate) fn from_scores(norm: LinearNorm, list_scores: &[f64]) -> Self {
		if list_scores.is_empty() {
			return match norm {
				LinearNorm::MinMax => Self::MinMax {
					min: 0.0,
					range: 1.0,
				},
				LinearNorm::ZScore => Self::ZScore {
					mean: 0.0,
					std_dev: 1.0,
				},
			};
		}

		match norm {
			LinearNorm::MinMax => {
				let min_score = list_scores.iter().fold(f64::INFINITY, |a, &b| a.min(b));
				let max_score = list_scores.iter().fold(f64::NEG_INFINITY, |a, &b| a.max(b));
				let range = max_score - min_score;
				if !range.is_finite() {
					let half_min = min_score * 0.5;
					let half_range = max_score * 0.5 - half_min;
					Self::MinMaxHalf {
						half_min,
						half_range: if half_range > 0.0 {
							half_range
						} else {
							1.0
						},
					}
				} else if range > 0.0 {
					Self::MinMax {
						min: min_score,
						range,
					}
				} else {
					Self::MinMax {
						min: min_score,
						range: 1.0,
					}
				}
			}
			LinearNorm::ZScore => {
				let len = list_scores.len() as f64;
				let mean = list_scores.iter().sum::<f64>() / len;
				let variance = list_scores.iter().map(|&x| (x - mean).powi(2)).sum::<f64>() / len;
				let std_dev = variance.sqrt();
				if mean.is_finite() && std_dev.is_finite() {
					Self::ZScore {
						mean,
						std_dev: if std_dev > 0.0 {
							std_dev
						} else {
							1.0
						},
					}
				} else {
					let scale = list_scores.iter().fold(0.0_f64, |a, &b| a.max(b.abs()));
					let scale = if scale > 0.0 {
						scale
					} else {
						1.0
					};
					let scaled_mean = list_scores.iter().map(|&x| x / scale).sum::<f64>() / len;
					let scaled_variance =
						list_scores.iter().map(|&x| (x / scale - scaled_mean).powi(2)).sum::<f64>()
							/ len;
					let scaled_std_dev = scaled_variance.sqrt();
					Self::ZScoreScaled {
						scale,
						scaled_mean,
						scaled_std_dev: if scaled_std_dev > 0.0 {
							scaled_std_dev
						} else {
							1.0
						},
					}
				}
			}
		}
	}

	pub(crate) fn normalize(self, score: f64) -> f64 {
		match self {
			Self::MinMax {
				min,
				range,
			} => (score - min) / range,
			Self::MinMaxHalf {
				half_min,
				half_range,
			} => (score * 0.5 - half_min) / half_range,
			Self::ZScore {
				mean,
				std_dev,
			} => (score - mean) / std_dev,
			Self::ZScoreScaled {
				scale,
				scaled_mean,
				scaled_std_dev,
			} => (score / scale - scaled_mean) / scaled_std_dev,
		}
	}
}

pub(crate) fn validate_linear_weights(weights: &Array) -> Result<Vec<f64>> {
	let mut weight_values = Vec::with_capacity(weights.len());
	for (i, weight) in weights.iter().enumerate() {
		let Value::Number(w) = weight else {
			anyhow::bail!(Error::InvalidFunctionArguments {
				name: "search::linear".to_string(),
				message: format!("Weight at index {} must be a number", i),
			});
		};
		let w = w.as_float();
		if !w.is_finite() {
			anyhow::bail!(Error::InvalidFunctionArguments {
				name: "search::linear".to_string(),
				message: format!("Weight at index {} must be a finite number", i),
			});
		}
		weight_values.push(w);
	}
	Ok(weight_values)
}

pub(crate) fn extract_linear_doc_score(obj: &Object, list_idx: usize, rank: usize) -> Result<f64> {
	if let Some(Value::Number(n)) = obj.get("distance") {
		let d = n.as_float();
		if !d.is_finite() {
			anyhow::bail!(Error::InvalidFunctionArguments {
				name: "search::linear".to_string(),
				message: format!(
					"Document 'distance' at index {rank} in result list {list_idx} must be a finite number"
				),
			});
		}
		// For distance metrics, lower is better, so we invert it.
		let raw_score = 1.0 / (1.0 + d);
		if !raw_score.is_finite() {
			anyhow::bail!(Error::InvalidFunctionArguments {
				name: "search::linear".to_string(),
				message: format!(
					"Document 'distance' at index {rank} in result list {list_idx} produces a non-finite score"
				),
			});
		}
		Ok(raw_score)
	} else if let Some(Value::Number(n)) = obj.get("ft_score") {
		let s = n.as_float();
		if !s.is_finite() {
			anyhow::bail!(Error::InvalidFunctionArguments {
				name: "search::linear".to_string(),
				message: format!(
					"Document 'ft_score' at index {rank} in result list {list_idx} must be a finite number"
				),
			});
		}
		Ok(s)
	} else if let Some(Value::Number(n)) = obj.get("score") {
		let s = n.as_float();
		if !s.is_finite() {
			anyhow::bail!(Error::InvalidFunctionArguments {
				name: "search::linear".to_string(),
				message: format!(
					"Document 'score' at index {rank} in result list {list_idx} must be a finite number"
				),
			});
		}
		Ok(s)
	} else {
		// If no score field found, use rank-based scoring (higher rank = lower score).
		Ok(1.0 / (1.0 + rank as f64))
	}
}

/// Implements weighted linear combination to fuse multiple ranked result lists.
///
/// Linear combination is a method for combining results from different search
/// algorithms (e.g., vector search and full-text search) by computing a unified
/// score based on weighted linear combination of normalized scores.
/// The algorithm first normalizes scores from each result list using either
/// MinMax or Z-score normalization, then computes a weighted sum: `weight₁ ×
/// norm_score₁ + weight₂ × norm_score₂ + ...`
///
/// # Parameters
///
/// * `ctx` - The execution context for cancellation checking and transaction management
/// * `results` - An array of result lists, where each list contains documents with an "id" field
/// * `weights` - An array of finite numeric weights corresponding to each result list (must have
///   same length as results)
/// * `limit` - Maximum number of documents to return (must be ≥ 1)
/// * `norm` - Normalization method: "minmax" for MinMax normalization or "zscore" for Z-score
///   normalization
///
/// # Returns
///
/// Returns a `Value::Array` containing the top `limit` documents with finite
/// linear scores sorted in descending order. Each document includes:
/// - All original fields from the input documents (merged if the same document appears in multiple
///   lists)
/// - `id`: The document identifier
/// - `linear_score`: The computed weighted linear combination score as a float
///
/// # Errors
///
/// * `Error::InvalidFunctionArguments` - If:
///   - `limit` < 1
///   - `results` and `weights` arrays have different lengths
///   - Any weight is not a finite numeric value
///   - Any document's numeric `distance`, `ft_score`, or `score` (or `1.0 / (1.0 + distance)`) is
///     not finite
///   - `norm` is not "minmax" or "zscore"
/// * Context cancellation errors if the operation is cancelled during processing
///
/// # Score Extraction
///
/// The function automatically extracts scores from documents using the
/// following priority:
/// 1. `distance` field - converted using `1.0 / (1.0 + distance)` (lower distance = higher score)
/// 2. `ft_score` field - used directly (full-text search scores)
/// 3. `score` field - used directly (generic scores)
/// 4. Rank-based fallback - `1.0 / (1.0 + rank)` if no score field is found
///
/// # Normalization Methods
///
/// * **MinMax**: Scales scores to [0,1] range using `(score - min) / (max - min)`
/// * **Z-score**: Standardizes scores using `(score - mean) / std_dev`
///
/// # Example
///
/// ```surql
/// -- Combine vector search and full-text search results with different weights
/// LET $vector_results = SELECT id, distance FROM docs WHERE embedding <|5|> $query_vector;
/// LET $text_results = SELECT id, ft_score FROM docs WHERE text @@ 'search terms';
///
/// -- Use MinMax normalization with 2:1 weighting favoring vector search
/// RETURN search::linear([$vector_results, $text_results], [2.0, 1.0], 10, 'minmax');
///
/// -- Use Z-score normalization with equal weighting
/// RETURN search::linear([$vector_results, $text_results], [1.0, 1.0], 10, 'zscore');
/// ```
pub async fn linear(
	ctx: &FrozenContext,
	(results, weights, limit, norm): (Array, Array, i64, String),
) -> Result<Value> {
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
			message: "The results and the weights array should have the same length".to_string(),
		});
	}
	let weight_values = validate_linear_weights(&weights)?;
	let norm = match norm.as_str() {
		"minmax" => LinearNorm::MinMax,
		"zscore" => LinearNorm::ZScore,
		_ => anyhow::bail!(Error::InvalidFunctionArguments {
			name: "search::linear".to_string(),
			message: "Norm must be 'minmax' or 'zscore'".to_string()
		}),
	};
	if results.is_empty() {
		ctx.expect_not_done(Some(0)).await?;
		return Ok(Value::Array(Array::new()));
	}

	let results_len = results.len();

	// Map to store document IDs with their scores from each result list and
	// original objects. Key: document ID, Value: (scores_per_list,
	// vector_of_original_objects)
	#[expect(clippy::mutable_key_type)]
	let mut documents: HashMap<Value, (Vec<Option<f64>>, Vec<Object>)> = HashMap::new();

	// First pass: collect all documents and their raw scores from each result list
	let mut count = 0;
	for (list_idx, result_list) in results.into_iter().enumerate() {
		if let Value::Array(array) = result_list {
			if array.is_empty() {
				ctx.expect_not_done(Some(count)).await?;
				count += 1;
				continue;
			}
			for (rank, doc) in array.into_iter().enumerate() {
				if let Value::Object(mut obj) = doc {
					// Extract the document ID
					if let Some(id_value) = obj.remove("id") {
						let score = extract_linear_doc_score(&obj, list_idx, rank)?;

						// Store or merge the document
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
				}
				ctx.expect_not_done(Some(count)).await?;
				count += 1;
			}
		} else {
			ctx.expect_not_done(Some(count)).await?;
			count += 1;
		}
	}

	// Second pass: gather raw scores per list for normalization
	let mut all_scores_by_list: Vec<Vec<f64>> = vec![Vec::new(); results_len];

	// Collect all scores for normalization
	for (scores, _) in documents.values() {
		for (list_idx, &score) in scores.iter().enumerate() {
			if let Some(score) = score {
				all_scores_by_list[list_idx].push(score);
			}
		}
		ctx.expect_not_done(Some(count)).await?;
		count += 1;
	}

	let normalized_params: Vec<NormParams> = all_scores_by_list
		.iter()
		.map(|list_scores| NormParams::from_scores(norm, list_scores))
		.collect();

	// Use a min-heap (via reversed Ord) to efficiently maintain only the top
	// `limit` documents with finite combined scores.
	let mut scored_docs = BinaryHeap::with_capacity(limit.min(documents.len()));

	for (id, (scores, objects)) in documents {
		// Compute weighted linear combination of normalized scores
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
				scored_docs.push(ScoredDoc(combined_score, id, objects));
			} else if let Some(ScoredDoc(heap_min_score, _, _)) = scored_docs.peek()
				&& combined_score > *heap_min_score
			{
				scored_docs.pop();
				scored_docs.push(ScoredDoc(combined_score, id, objects));
			}
		}
		ctx.expect_not_done(Some(count)).await?;
		count += 1;
	}

	// Build the final result array sorted by linear score in descending order.
	// `into_sorted_vec()` on our min-heap (reversed Ord) yields documents from
	// highest to lowest score, so no reversal is needed.
	let sorted_docs = scored_docs.into_sorted_vec();
	let mut result_array = Array::with_capacity(sorted_docs.len());
	for doc in sorted_docs {
		// Merge all objects from the same document ID
		let mut obj = Object::default();
		for mut o in doc.2 {
			obj.append(&mut o.0);
		}
		// Add the document ID and the computed linear score
		obj.insert("id", doc.1);
		obj.insert("linear_score", Value::Number(Number::Float(doc.0)));
		result_array.push(Value::Object(obj));
		ctx.expect_not_done(Some(count)).await?;
		count += 1;
	}
	Ok(Value::Array(result_array))
}
