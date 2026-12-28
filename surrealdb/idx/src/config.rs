//! The index and graph-adjacency engines' configurable resource limits.
//!
//! A knob lives here when this layer is the lowest that reads it: layers
//! above only thread the values down, so this layer owns each knob's
//! invariant.
//!
//! `file_allowlist` belongs here for the same reason. The allowlist is only
//! ever *enforced* by `crate::file::check_is_path_allowed`, and its only
//! callers are the two analyzer mapper loaders —
//! `idx::trees::store::mapper`, which caches a mapper per
//! `DEFINE ANALYZER … mapper('<path>')` path, and `idx::ft::analyzer::mapper`,
//! which reads the term file itself. Every other site in the engine merely
//! threads the value down to one of those two, so idx is the lowest layer that
//! reads it and therefore the owner of its invariant: an empty allowlist denies
//! every path, so file access must be configured explicitly.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::str::FromStr;

use surrealdb_cnf as cnf;

/// How many tasks one graph-construction batch may run on.
///
/// A property of the machine rather than of any index, so it is configuration
/// and never part of an index definition: the graph a batch builds does not
/// depend on it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BuildParallelism {
	/// As many tasks as the machine reports available parallelism.
	#[default]
	Auto,
	/// No spawned tasks: the batch runs on the task applying it.
	Serial,
	/// Exactly this many tasks.
	Fixed(NonZeroUsize),
}

impl BuildParallelism {
	/// The number of tasks a batch runs on; at least one.
	pub fn tasks(self) -> usize {
		match self {
			Self::Auto => std::thread::available_parallelism().map_or(1, NonZeroUsize::get),
			Self::Serial => 1,
			Self::Fixed(n) => n.get(),
		}
	}
}

impl FromStr for BuildParallelism {
	type Err = ();

	/// Accepts `auto`, `serial`, or a task count; `0` means `auto`.
	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let s = s.trim();
		if s.eq_ignore_ascii_case("auto") {
			return Ok(Self::Auto);
		}
		if s.eq_ignore_ascii_case("serial") {
			return Ok(Self::Serial);
		}
		let n: usize = s.parse().map_err(|_| ())?;
		Ok(NonZeroUsize::new(n).map_or(Self::Auto, Self::Fixed))
	}
}

/// Configuration of the index engines.
#[derive(Clone, Debug)]
pub struct IdxConfig {
	/// Batch size used when allocating sequence-based document IDs for a table's
	/// shared doc-ID space (used by full-text, HNSW and DiskANN indexes). Larger
	/// batches reduce coordination on the distributed sequence at the cost of
	/// larger gaps when a node is lost before exhausting its current batch.
	/// (default: 1000)
	pub table_doc_ids_batch_size: u32,
	/// The maximum total size of the HNSW ANN cache (default: an eighth of the
	/// system memory, at least 256 MiB)
	pub hnsw_cache_size: u64,
	/// How many tasks one HNSW compaction batch builds its graph changes on:
	/// `auto`, `serial` or a task count. Batches that remove vectors always
	/// apply serially. (default: auto)
	pub hnsw_build_parallelism: BuildParallelism,
	/// How many batches the initial scan of a B-tree index build indexes at
	/// once, each in a transaction of its own: `auto`, `serial` or a task
	/// count. `auto` uses the available parallelism, up to 16. (default: auto)
	pub index_build_parallelism: BuildParallelism,
	/// The maximum total size of the DiskANN ANN cache (default: an eighth of
	/// the system memory, at least 256 MiB)
	pub diskann_cache_size: u64,
	/// How many search-list nodes a DiskANN kNN walk expands per hop. Each
	/// hop reads the adjacency lists, then the neighbour vectors, of its whole
	/// beam in one batched read, so a wider beam takes fewer storage round
	/// trips per query at the cost of expanding some nodes a narrower beam
	/// would skip, and a filtered walk classifies more candidates per hop.
	/// A value is clamped to between 1 and the query's search-list size.
	/// (default: 1)
	pub diskann_search_beam_width: usize,
	/// Whether a DiskANN kNN walk scores candidates on the 8-bit element codes
	/// an index of `F32` or `F16` vectors keeps from format version 6, then
	/// ranks its nearest results exactly from the vectors, on every storage
	/// engine. Off, the walk reads and scores every candidate's full vector.
	/// Ignored by an index without codes. (default: true)
	pub diskann_quantized_search: bool,
	/// Specifies a list of paths in which files can be accessed (default: empty)
	pub file_allowlist: Vec<PathBuf>,
	/// Directory holding the morphological dictionaries `TOKENIZERS
	/// SEGMENT(<language>)` reads, one subdirectory per language (`chinese`,
	/// `japanese`, `korean`). Unset means every language uses the dictionary
	/// compiled into the binary, which is present only for the `cjk-embed-*`
	/// features enabled at build time. Not subject to `file_allowlist`: the
	/// subdirectory names are this engine's own, so the files this key can
	/// make the engine open are fixed at compile time, whereas the allowlist
	/// bounds paths a statement supplies. (default: none)
	pub segment_dictionary_path: Option<PathBuf>,
	/// How many unfolded per-edge adjacency keys a graph traversal tolerates
	/// on one (vertex, direction) scope before observing it for a background
	/// fold into packed blocks. Folding is always on at this built-in
	/// threshold: the value is deliberately not read from the config map, so
	/// every node against a shared datastore folds identically. `0` disables
	/// folding entirely — nothing is observed, queued or folded — and exists
	/// for code constructing the config directly (tests needing a quiescent
	/// adjacency layer). (default: 64)
	pub graph_fold_threshold: usize,
	/// How many adjacency keys one fold pass consumes per transaction.
	/// Bounds the fold's transaction size on high-degree vertices; a scope
	/// with more keys drains over several passes. (default: 1024)
	pub graph_fold_batch: usize,
	/// Whether folds emit numeric-encoded blocks, compressing each entry's
	/// record ids into table-level doc-IDs. Existing plain blocks migrate
	/// on their next fold; readers handle both encodings either way.
	/// (default: false)
	pub graph_numeric_ids: bool,
	/// The maximum total size of the doc-ID → record-key cache that
	/// resolves numeric adjacency entries (default: 64 MiB)
	pub graph_resolve_cache_size: u64,
	/// The maximum total size of the cache of full-text terms' compacted
	/// document sets, which read-only queries share on a node; `0` disables
	/// it (default: 128 MiB)
	pub fulltext_cache_size: u64,
	/// The maximum encoded size, in bytes, of one edge's inline property
	/// payload. A payload past the cap is written spilled — the values live
	/// only in the edge record and filtered traversals fall back to it.
	/// Read by the document pipeline when writing edges, not by an index
	/// engine; it lives here because the payload rides the adjacency
	/// values the graph engine owns. (default: 64)
	pub graph_inline_props_cap: usize,
}

/// The smallest default budget of an ANN cache.
const MIN_ANN_CACHE_SIZE: u64 = 256 * 1024 * 1024;

/// The default budget of the HNSW and of the DiskANN cache: an eighth of the memory available
/// to the process, but no less than [`MIN_ANN_CACHE_SIZE`].
///
/// A search or an insert walk reads the full vector of every node it visits, so a cache smaller
/// than the vectors it serves sends most of those reads to the key-value store, where each costs
/// a lookup, a decode and an allocation. The budget is a ceiling: a cache holds only what the
/// indexes have read, and the two caches are each allowed their share alongside the storage
/// engine's own block cache.
fn default_ann_cache_size() -> u64 {
	#[cfg(not(target_family = "wasm"))]
	{
		(*common::sys::TOTAL_SYSTEM_MEMORY / 8).max(MIN_ANN_CACHE_SIZE)
	}
	#[cfg(target_family = "wasm")]
	{
		MIN_ANN_CACHE_SIZE
	}
}

impl Default for IdxConfig {
	fn default() -> Self {
		Self {
			table_doc_ids_batch_size: 1000,
			hnsw_cache_size: default_ann_cache_size(),
			hnsw_build_parallelism: BuildParallelism::Auto,
			index_build_parallelism: BuildParallelism::Auto,
			diskann_cache_size: default_ann_cache_size(),
			diskann_search_beam_width: 1,
			diskann_quantized_search: true,
			file_allowlist: Vec::new(),
			segment_dictionary_path: None,
			graph_fold_threshold: 64,
			graph_fold_batch: 1024,
			graph_numeric_ids: false,
			graph_resolve_cache_size: 64 * 1024 * 1024,
			fulltext_cache_size: 128 * 1024 * 1024,
			graph_inline_props_cap: 64,
		}
	}
}

impl cnf::Config for IdxConfig {
	fn parse(&mut self, map: &cnf::ConfigMap) {
		map.parse_key("table_doc_ids_batch_size", &mut self.table_doc_ids_batch_size)
			.parse_key("hnsw_cache_size", &mut self.hnsw_cache_size)
			.parse_key("hnsw_build_parallelism", &mut self.hnsw_build_parallelism)
			.parse_key("index_build_parallelism", &mut self.index_build_parallelism)
			.parse_key("diskann_cache_size", &mut self.diskann_cache_size)
			.parse_key("diskann_search_beam_width", &mut self.diskann_search_beam_width)
			.parse_key("diskann_quantized_search", &mut self.diskann_quantized_search)
			.parse_key("graph_fold_batch", &mut self.graph_fold_batch)
			.parse_key("graph_numeric_ids", &mut self.graph_numeric_ids)
			.parse_key("graph_resolve_cache_size", &mut self.graph_resolve_cache_size)
			.parse_key("fulltext_cache_size", &mut self.fulltext_cache_size)
			.parse_key("graph_inline_props_cap", &mut self.graph_inline_props_cap)
			.parse_key_option("segment_dictionary_path", &mut self.segment_dictionary_path)
			.parse_key_with("file_allowlist", &mut self.file_allowlist, |x| {
				// FIXME: We really shouldn't be doing random, faillable, IO when reading
				// configuration values. But no way to fix it without restructuring the
				// datastore entirely.
				Some(cnf::extract_allowed_paths(x, true, "file"))
			});
	}
}

#[cfg(test)]
mod tests {
	use cnf::Config as _;

	use super::*;

	/// The ANN caches default to a share of the memory available to the process, never below the
	/// floor, and an explicit setting overrides the default.
	#[test]
	#[cfg(not(target_family = "wasm"))]
	fn ann_cache_defaults_follow_system_memory() {
		let expected = (*common::sys::TOTAL_SYSTEM_MEMORY / 8).max(MIN_ANN_CACHE_SIZE);
		let config = IdxConfig::default();
		assert_eq!(config.hnsw_cache_size, expected);
		assert_eq!(config.diskann_cache_size, expected);
		assert!(config.hnsw_cache_size >= MIN_ANN_CACHE_SIZE);
		let mut config = IdxConfig::default();
		config.parse(
			&cnf::ConfigMap::default()
				.with_key_value("hnsw_cache_size", "1048576")
				.with_key_value("diskann_cache_size", "2097152"),
		);
		assert_eq!(config.hnsw_cache_size, 1_048_576);
		assert_eq!(config.diskann_cache_size, 2_097_152);
	}
}
