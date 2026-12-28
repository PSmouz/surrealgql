//! Posting-block kernels: a term's compacted postings as a full-text index
//! stamped at [`crate::catalog::FULLTEXT_POSTING_BLOCKS_FORMAT_VERSION`] or
//! later keeps them.
//!
//! A term's compacted documents are split into blocks (`!tp`), each covering
//! the document ids from its start up to the next block's, and listed in the
//! term's block list (`!tk`). [`TermPostings`] is what a query makes of a
//! term's blocks: its document set, and each document's frequency and length.
//! [`BlockWindow`] is what compaction makes of them: the block list, the
//! blocks a round's changes fall in, and the edits that round makes, with the
//! writes they come to.
//!
//! The first block of a term starts at zero, so every document id has exactly
//! one block: the last whose start is at or below it. A block is split once it
//! holds more than twice [`POSTING_BLOCK_SIZE`] documents, and merged with a
//! neighbour once it holds fewer than a quarter of it. A merge keeps the lower
//! block's start, so the first block keeps starting at zero.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{Context as _, Result};
use roaring::{RoaringBitmap, RoaringTreemap};

use crate::docids::DocId;
use crate::ft::fulltext::{BlockSummary, PostingBlock, TermBlocks};
use crate::ft::{DocLength, TermFrequency};

/// How many documents a posting block holds once split.
pub const POSTING_BLOCK_SIZE: usize = 256;

/// The most documents a block holds before it is split.
const SPLIT_ABOVE: usize = POSTING_BLOCK_SIZE * 2;

/// The fewest documents a block holds before it is merged with a neighbour.
const MERGE_BELOW: usize = POSTING_BLOCK_SIZE / 4;

/// One document's entry in a term's postings: its frequency of the term and
/// its length.
type Entry = (TermFrequency, DocLength);

/// A term's compacted postings, from all of its blocks: the documents carrying
/// it, and each one's frequency and length.
///
/// The blocks are held as they are stored, a few bytes an entry, and decoded
/// one at a time where an entry or a block's impacts are asked for: the
/// postings of a term most documents of a large index carry are millions of
/// entries, and held decoded they would outweigh what the node's full-text
/// cache admits, to be decoded again by every query that reads them. Every
/// block is checked to decode when the postings are made, so a block is never
/// found not to when it is read.
#[derive(Debug, Default, PartialEq)]
pub struct TermPostings {
	docs: Arc<RoaringTreemap>,
	/// The blocks holding an entry, in ascending order of document.
	blocks: Vec<HeldBlock>,
	/// Every block's impacts, block after block: the `(frequency, length)`
	/// pairs of its entries no other entry of the block has at least as high a
	/// frequency and at most as short a length as, an entry of frequency zero
	/// left out ([`impacts`]). Worked out as the blocks are read, so the
	/// postings weigh what they hold from the start.
	impacts: Vec<Entry>,
	/// The bounds of the term's blocks alone, for the last weighing asked for
	/// ([`Self::lone_bounds`]).
	lone: LoneBoundsHeld,
}

/// The bounds a lone term's blocks give a score: where each block starts, the best
/// score of its impacts raised past its rounding, the highest and the lowest of
/// those, with the best score of all as it was summed, and the best-bound blocks
/// in order, chosen the first time they are asked for ([`HeadOrder`]).
#[derive(Clone, Debug)]
pub struct LoneBounds {
	pub starts: Arc<[DocId]>,
	pub bounds: Arc<[f32]>,
	pub best: f64,
	pub ceiling: Option<f32>,
	pub floor: Option<f32>,
	pub order: Arc<HeadOrder>,
}

/// A lone term's best-bound blocks, best first, chosen once from the bounds the
/// term's impacts gave under one weighing (`by`) and shared by every bounds
/// derived from those. A derived bound scales its block's bound by a factor every
/// block shares, rounded up, so it never ranks a block above one of a higher
/// bound in `by`: an order of `by` is an order of each of them, ties aside. An
/// order chosen from derived bounds is not one of `by`, where rounding tied two
/// bounds that `by` tells apart.
#[derive(Debug)]
pub struct HeadOrder {
	pub by: Arc<[f32]>,
	pub blocks: std::sync::OnceLock<Box<[u32]>>,
}

impl HeadOrder {
	/// An order of the blocks bounded by `by`, not yet chosen.
	pub fn new(by: Arc<[f32]>) -> Self {
		Self {
			by,
			blocks: std::sync::OnceLock::new(),
		}
	}
}

/// What a lone term's bounds depend on: its idf and every other parameter of the
/// weighing, by their bits.
pub type WeighingKey = [u64; 5];

/// The bounds kept beside the postings, so the queries weighing a lone term alike
/// work them out once between them.
#[derive(Debug, Default)]
struct LoneBoundsHeld(std::sync::Mutex<Option<HeldLone>>);

/// The bounds worked out from a term's impacts under one weighing, and those
/// derived from them for the weighing last asked for, where it differs.
#[derive(Debug)]
struct HeldLone {
	base: (WeighingKey, LoneBounds),
	derived: Option<(WeighingKey, LoneBounds)>,
}

/// Postings compare by what they hold; the bounds kept beside them are worked
/// out from it.
impl PartialEq for LoneBoundsHeld {
	fn eq(&self, _: &Self) -> bool {
		true
	}
}

/// One of a term's blocks, with the first and last documents it holds and
/// where its impacts lie in [`TermPostings::impacts`].
#[derive(Debug, PartialEq)]
struct HeldBlock {
	first: DocId,
	last: DocId,
	impacts: std::ops::Range<usize>,
	block: PostingBlock,
}

/// Where a reader asking a term's [`TermPostings`] for entries in ascending
/// doc-id order stands: the block it last read, decoded, and the entry of it
/// the next search starts from.
#[derive(Debug, Default)]
pub struct PostingCursor {
	block: Option<usize>,
	entries: Vec<(DocId, TermFrequency, DocLength)>,
	at: usize,
}

impl TermPostings {
	/// The postings `blocks` hold, given in ascending order of start, as a
	/// range read of the term's blocks returns them. Fails on a block whose
	/// bytes do not decode to its entries.
	pub fn from_blocks<'a>(blocks: impl IntoIterator<Item = &'a PostingBlock>) -> Result<Self> {
		let blocks: Vec<&PostingBlock> = blocks.into_iter().collect();
		// Read into one vector sized for every block's documents: the count is
		// what the blocks claim, so a reservation it cannot have is not insisted
		// on.
		let claimed: u64 = blocks.iter().map(|block| block.len()).sum();
		let mut ids = Vec::new();
		let _ = ids.try_reserve_exact(usize::try_from(claimed).unwrap_or(0));
		let mut held = Vec::with_capacity(blocks.len());
		let mut impacts = Vec::new();
		let mut entries = Vec::with_capacity(POSTING_BLOCK_SIZE * 2);
		for block in blocks {
			entries.clear();
			block
				.extend_entries(&mut entries)
				.context("a posting block whose columns do not hold its entries")?;
			let (Some((first, ..)), Some((last, ..))) = (entries.first(), entries.last()) else {
				continue;
			};
			ids.extend(entries.iter().map(|(doc_id, ..)| *doc_id));
			let start = impacts.len();
			impacts_into(entries.iter().map(|(_, f, l)| (*f, *l)), &mut impacts);
			held.push(HeldBlock {
				first: *first,
				last: *last,
				impacts: start..impacts.len(),
				block: block.clone(),
			});
		}
		// The blocks of a range read follow one another in document order; a
		// sequence out of it, which no compaction writes, is put in order so a
		// document is still found in the one block whose span holds it.
		if !held.windows(2).all(|pair| pair[0].first < pair[1].first) {
			held.sort_by_key(|held| held.first);
		}
		Ok(Self {
			docs: Arc::new(docs_of(&ids)),
			blocks: held,
			impacts,
			lone: LoneBoundsHeld::default(),
		})
	}

	/// Every entry the postings hold, in ascending document order.
	#[cfg(test)]
	fn entries(&self) -> Vec<(DocId, TermFrequency, DocLength)> {
		let mut all = Vec::new();
		let mut entries = Vec::new();
		for at in 0..self.blocks.len() {
			self.decode(at, &mut entries);
			all.extend_from_slice(&entries);
		}
		all
	}

	/// The documents carrying the term.
	pub fn docs(&self) -> &RoaringTreemap {
		&self.docs
	}

	/// The documents holding an entry, shared rather than copied.
	pub fn shared_docs(&self) -> Arc<RoaringTreemap> {
		Arc::clone(&self.docs)
	}

	/// The block holding `doc_id` if any does: the last whose first document is
	/// at or below it.
	fn block_of(&self, doc_id: DocId) -> Option<usize> {
		let at = self.blocks.partition_point(|held| held.first <= doc_id).checked_sub(1)?;
		(doc_id <= self.blocks[at].last).then_some(at)
	}

	/// Decodes block `at` into `entries`, replacing what they held.
	fn decode(&self, at: usize, entries: &mut Vec<(DocId, TermFrequency, DocLength)>) {
		entries.clear();
		// Every block was checked to decode when the postings were made.
		if self.blocks[at].block.extend_entries(entries).is_none() {
			entries.clear();
		}
	}

	/// `doc_id`'s frequency of the term and its length, when the term's blocks
	/// hold it.
	pub fn entry(&self, doc_id: DocId) -> Option<Entry> {
		let at = self.block_of(doc_id)?;
		let mut entries = Vec::with_capacity(self.blocks[at].block.len() as usize);
		self.decode(at, &mut entries);
		let at = entries.binary_search_by_key(&doc_id, |(id, ..)| *id).ok()?;
		let (_, frequency, length) = entries[at];
		Some((frequency, length))
	}

	/// [`Self::entry`] of `doc_id`, found through `cursor`, which a caller
	/// asking in ascending doc-id order moves forward: a block is decoded once
	/// however many of its documents are asked for, and the search within it
	/// gallops from where the last one stopped. A doc id below the cursor's
	/// entry is searched for from the start of its block.
	pub fn entry_at(&self, cursor: &mut PostingCursor, doc_id: DocId) -> Option<Entry> {
		let within = cursor.block.is_some_and(|at| {
			self.blocks[at].first <= doc_id
				&& self.blocks.get(at + 1).is_none_or(|next| doc_id < next.first)
		});
		if !within {
			let at = self.block_of(doc_id)?;
			self.decode(at, &mut cursor.entries);
			cursor.block = Some(at);
			cursor.at = 0;
		}
		let entries = &cursor.entries;
		// Consecutive hits of the term ask for the cursor's entry or the one after it, which
		// answer without a search.
		let from = match entries.get(cursor.at) {
			Some((id, frequency, length)) if *id == doc_id => return Some((*frequency, *length)),
			Some((id, ..)) if *id < doc_id => match entries.get(cursor.at + 1) {
				Some((next, frequency, length)) if *next >= doc_id => {
					cursor.at += 1;
					return (*next == doc_id).then_some((*frequency, *length));
				}
				Some(_) | None => cursor.at,
			},
			Some(_) => 0,
			// The cursor passed the block's last entry: a doc id past it is in
			// the gap before the next block, which holds no entry.
			None if entries.last().is_some_and(|(last, ..)| *last < doc_id) => return None,
			None => 0,
		};
		// The first window past `from`, doubling, whose last entry is not below
		// `doc_id` holds it, if any entry does.
		let mut end = from + 1;
		let mut step = 1;
		while end < entries.len() && entries[end - 1].0 < doc_id {
			step *= 2;
			end = (end + step).min(entries.len());
		}
		let end = end.min(entries.len());
		cursor.at = from + entries[from..end].partition_point(|(id, ..)| *id < doc_id);
		match entries.get(cursor.at) {
			Some((id, frequency, length)) if *id == doc_id => Some((*frequency, *length)),
			Some(_) | None => None,
		}
	}

	/// Each block, in order, as its first document and its impacts. A score that
	/// rises with frequency and does not rise with length is highest, over a
	/// block's documents, at one of its impacts.
	pub fn block_impacts(&self) -> impl Iterator<Item = (DocId, &[Entry])> + '_ {
		self.blocks.iter().map(|held| (held.first, &self.impacts[held.impacts.clone()]))
	}

	/// The bounds of the term's blocks alone under the weighing `key` names: those
	/// kept for that key, else those `derive` makes from the bounds `work` last
	/// worked out and their key, else those `work` works out afresh, which are
	/// kept to derive from.
	pub fn lone_bounds(
		&self,
		key: WeighingKey,
		derive: impl FnOnce(&WeighingKey, &LoneBounds) -> Option<LoneBounds>,
		work: impl FnOnce() -> LoneBounds,
	) -> LoneBounds {
		let Ok(mut held) = self.lone.0.lock() else {
			return work();
		};
		if let Some(held) = held.as_mut() {
			if held.base.0 == key {
				return held.base.1.clone();
			}
			if let Some((derived_key, bounds)) = &held.derived
				&& *derived_key == key
			{
				return bounds.clone();
			}
			if let Some(bounds) = derive(&held.base.0, &held.base.1) {
				held.derived = Some((key, bounds.clone()));
				return bounds;
			}
		}
		let bounds = work();
		*held = Some(HeldLone {
			base: (key, bounds.clone()),
			derived: None,
		});
		bounds
	}

	/// The block holding `doc_id`, by its position, and that block's impacts,
	/// without decoding it; `None` for a doc id no block's range covers, which
	/// carries no compacted entry of the term. `hint` is the position the last
	/// call answered, which a caller asking in ascending doc-id order keeps: a
	/// doc id in that block or the next is found without a search.
	pub fn impacts_at(&self, hint: &mut usize, doc_id: DocId) -> Option<(usize, &[Entry])> {
		let fits = |at: usize| {
			self.blocks.get(at).is_some_and(|held| held.first <= doc_id && doc_id <= held.last)
		};
		let at = if fits(*hint) {
			*hint
		} else if fits(*hint + 1) {
			*hint + 1
		} else {
			self.block_of(doc_id)?
		};
		*hint = at;
		Some((at, &self.impacts[self.blocks[at].impacts.clone()]))
	}

	/// Block `at`'s impacts ([`Self::block_impacts`]), empty past the last block.
	pub fn impacts_of(&self, at: usize) -> &[Entry] {
		self.blocks.get(at).map_or(&[], |held| &self.impacts[held.impacts.clone()])
	}

	/// How many blocks hold the postings.
	pub fn block_count(&self) -> usize {
		self.blocks.len()
	}

	/// The first and last documents block `at` holds.
	pub fn block_span(&self, at: usize) -> Option<(DocId, DocId)> {
		self.blocks.get(at).map(|held| (held.first, held.last))
	}

	/// How many entries block `at` holds.
	pub fn block_len(&self, at: usize) -> u64 {
		self.blocks.get(at).map_or(0, |held| held.block.len())
	}

	/// Block `at`'s entries, decoded into `entries` in place of what they held.
	pub fn decode_block(&self, at: usize, entries: &mut Vec<(DocId, TermFrequency, DocLength)>) {
		self.decode(at, entries);
	}

	/// The bytes the postings hold, as a cache weighs them: the documents, the
	/// blocks as stored, their impacts, and the bounds kept for them.
	pub fn weight(&self) -> u64 {
		let blocks: usize = self
			.blocks
			.iter()
			.map(|held| held.block.encoded_len() + std::mem::size_of::<HeldBlock>())
			.sum();
		let impacts = self.impacts.len() * std::mem::size_of::<Entry>();
		// The lone bounds: each block's start and its bound, worked out and derived, and the
		// best-bound blocks kept in order, which the two share.
		let lone = self.blocks.len()
			* (std::mem::size_of::<DocId>() + 2 * std::mem::size_of::<f32>())
			+ self.blocks.len().min(ORDERED_HEAD_BLOCKS) * std::mem::size_of::<u32>();
		(self.docs.serialized_size() + blocks + impacts + lone) as u64
	}
}

/// How many of a lone term's best-bound blocks [`LoneBounds::order`] holds, at
/// most, in order.
pub const ORDERED_HEAD_BLOCKS: usize = 256;

/// The bytes a laid-out run of a word's documents is kept below: every bit of
/// them must be countable in a `u32`, which [`RoaringBitmap::from_lsb0_bytes`]
/// counts them in.
const MAX_BIT_BYTES: usize = 1 << 29;

/// The documents `ids` lists, in a term's block order.
///
/// The blocks hold their entries in ascending doc-id order and follow one
/// another in that order, so each run of documents sharing their high 32 bits
/// is laid out as the bits of a bitmap and handed to it whole, rather than
/// inserted one document at a time. A run too sparse for its bits to be
/// cheaper than its documents is appended in order instead, and a sequence out
/// of order, which no compaction writes, is inserted one document at a time.
fn docs_of(ids: &[DocId]) -> RoaringTreemap {
	if !ids.windows(2).all(|pair| pair[0] < pair[1]) {
		return ids.iter().copied().collect();
	}
	let high = |doc_id: DocId| (doc_id >> 32) as u32;
	let mut bitmaps = Vec::new();
	let mut rest = ids;
	while let Some(first) = rest.first() {
		let word = high(*first);
		let run = &rest[..rest.partition_point(|doc_id| high(*doc_id) == word)];
		rest = &rest[run.len()..];
		let low = |doc_id: DocId| doc_id as u32;
		let base = low(*first) & !7;
		let span = run.last().map_or(0, |last| (low(*last) - base) as usize + 1);
		// Eight bytes a document is what a sorted append costs at most, so the
		// bits are laid out only where they take no more than that, and only
		// where they number fewer than 2^32: a run spanning the whole word holds
		// more bits than the bitmap constructor counts.
		let bits_fit = span.div_ceil(8) < MAX_BIT_BYTES;
		let bitmap = if bits_fit && span.div_ceil(8) <= run.len().saturating_mul(8) {
			let mut bits = vec![0u8; span.div_ceil(8)];
			for doc_id in run {
				let at = (low(*doc_id) - base) as usize;
				bits[at / 8] |= 1 << (at % 8);
			}
			RoaringBitmap::from_lsb0_bytes(base, &bits)
		} else {
			let lows = || run.iter().map(|doc_id| low(*doc_id));
			RoaringBitmap::from_sorted_iter(lows()).unwrap_or_else(|_| lows().collect())
		};
		bitmaps.push((word, bitmap));
	}
	RoaringTreemap::from_bitmaps(bitmaps)
}

/// One block as a round edits it: its entries by document.
type Block = BTreeMap<DocId, Entry>;

/// A term's block list and the blocks one compaction round loaded, with the
/// edits the round makes to them.
///
/// The round names the documents its changes touch ([`Self::starts_for`]),
/// loads the blocks those fall in ([`Self::load`]), puts or removes each
/// document's entry, loads the neighbours an under-full block merges with
/// ([`Self::merge_partners`]), and takes the writes ([`Self::finish`]). A
/// block the round does not load is neither read nor written.
#[derive(Debug, Default)]
pub struct BlockWindow {
	/// Every block of the term, by start, with its summary as stored.
	summaries: BTreeMap<DocId, BlockSummary>,
	/// The blocks loaded, by start.
	loaded: BTreeMap<DocId, Block>,
	/// The starts of loaded blocks the round changed.
	dirty: BTreeSet<DocId>,
	/// The starts of stored blocks the round removed.
	removed: BTreeSet<DocId>,
}

impl BlockWindow {
	/// The window over a term whose block list is `blocks`, absent for a term
	/// with none.
	pub fn new(blocks: Option<TermBlocks>) -> Self {
		Self {
			summaries: blocks
				.unwrap_or_default()
				.blocks
				.into_iter()
				.map(|summary| (summary.start, summary))
				.collect(),
			..Self::default()
		}
	}

	/// The start of the block `doc_id` falls in, when the term has a block.
	fn covering(&self, doc_id: DocId) -> Option<DocId> {
		self.summaries.range(..=doc_id).next_back().map(|(start, _)| *start)
	}

	/// The starts of the stored blocks `doc_ids` fall in, which the round
	/// loads before it edits them.
	pub fn starts_for(&self, doc_ids: impl IntoIterator<Item = DocId>) -> BTreeSet<DocId> {
		doc_ids.into_iter().filter_map(|doc_id| self.covering(doc_id)).collect()
	}

	/// Takes in the stored block starting at `start`. Fails on a block whose
	/// bytes do not decode to its entries.
	pub fn load(&mut self, start: DocId, block: &PostingBlock) -> Result<()> {
		let entries = decoded(block)?.into_iter().map(|(doc_id, f, l)| (doc_id, (f, l))).collect();
		self.loaded.insert(start, entries);
		Ok(())
	}

	/// The block `doc_id` falls in, which must be loaded, or a first block
	/// starting at zero for a term with none.
	fn block_mut(&mut self, doc_id: DocId) -> Option<(DocId, &mut Block)> {
		let start = match self.covering(doc_id) {
			Some(start) => start,
			None => {
				self.summaries.insert(0, BlockSummary::default());
				self.loaded.insert(0, Block::new());
				0
			}
		};
		self.loaded.get_mut(&start).map(|block| (start, block))
	}

	/// Whether the term's blocks hold `doc_id`. Its block must be loaded.
	pub fn contains(&self, doc_id: DocId) -> bool {
		self.covering(doc_id)
			.and_then(|start| self.loaded.get(&start))
			.is_some_and(|block| block.contains_key(&doc_id))
	}

	/// Puts `doc_id`'s entry, replacing the one its block holds. Its block must
	/// be loaded.
	pub fn put(&mut self, doc_id: DocId, frequency: TermFrequency, length: DocLength) {
		match self.block_mut(doc_id) {
			Some((start, block)) => {
				block.insert(doc_id, (frequency, length));
				self.dirty.insert(start);
			}
			None => debug_assert!(false, "a put into an unloaded block"),
		}
	}

	/// Removes `doc_id`'s entry. Its block must be loaded.
	pub fn remove(&mut self, doc_id: DocId) {
		let Some(start) = self.covering(doc_id) else {
			return;
		};
		match self.loaded.get_mut(&start) {
			Some(block) => {
				if block.remove(&doc_id).is_some() {
					self.dirty.insert(start);
				}
			}
			None => debug_assert!(false, "a removal from an unloaded block"),
		}
	}

	/// The neighbour an under-full block merges with: the next block, or the
	/// previous one for the last block.
	fn partner(&self, start: DocId) -> Option<DocId> {
		self.summaries
			.range(start + 1..)
			.next()
			.or_else(|| self.summaries.range(..start).next_back())
			.map(|(start, _)| *start)
	}

	/// Drops every changed block above the first that the round left empty.
	/// It holds no document, so dropping it only widens the block before it,
	/// which is neither read nor rewritten for it. The first block is kept, so
	/// the term's blocks still start at zero; it is merged instead.
	fn drop_empty(&mut self) {
		let empty: Vec<DocId> = self
			.dirty
			.iter()
			.copied()
			.filter(|start| *start > 0 && self.loaded.get(start).is_some_and(Block::is_empty))
			.collect();
		for start in empty {
			self.loaded.remove(&start);
			self.summaries.remove(&start);
			self.dirty.remove(&start);
			self.removed.insert(start);
		}
	}

	/// The starts of the stored blocks the round must load before
	/// [`Self::finish`], so every changed block left under-full can be merged.
	///
	/// Called once the round's edits are made. Every block above the first
	/// that they emptied is dropped first, so a block an under-full one merges
	/// with is never empty.
	pub fn merge_partners(&mut self) -> BTreeSet<DocId> {
		self.drop_empty();
		self.dirty
			.iter()
			.filter(|start| self.loaded.get(start).is_some_and(|block| block.len() < MERGE_BELOW))
			.filter_map(|start| self.partner(*start))
			.filter(|start| !self.loaded.contains_key(start))
			.collect()
	}

	/// Merges every changed block left under-full into its neighbour, keeping
	/// the lower block's start, where the neighbour is loaded.
	fn merge(&mut self) {
		self.drop_empty();
		let underfull: Vec<DocId> = self
			.dirty
			.iter()
			.copied()
			.filter(|start| self.loaded.get(start).is_some_and(|block| block.len() < MERGE_BELOW))
			.collect();
		for start in underfull {
			// An earlier merge may have taken this block already.
			if !self.summaries.contains_key(&start) {
				continue;
			}
			match self.partner(start) {
				Some(partner) if self.loaded.contains_key(&partner) => {
					let (low, high) = if partner > start {
						(start, partner)
					} else {
						(partner, start)
					};
					let taken = self.loaded.remove(&high).unwrap_or_default();
					self.loaded.entry(low).or_default().extend(taken);
					self.summaries.remove(&high);
					self.dirty.remove(&high);
					self.removed.insert(high);
					self.dirty.insert(low);
				}
				// The term's only block: dropped once empty.
				None if self.loaded.get(&start).is_some_and(Block::is_empty) => {
					self.loaded.remove(&start);
					self.summaries.remove(&start);
					self.dirty.remove(&start);
					self.removed.insert(start);
				}
				_ => {}
			}
		}
	}

	/// Splits every changed block holding more than it may into blocks of
	/// [`POSTING_BLOCK_SIZE`] or so, each but the first starting at its first
	/// document.
	fn split(&mut self) {
		let overfull: Vec<DocId> = self
			.dirty
			.iter()
			.copied()
			.filter(|start| self.loaded.get(start).is_some_and(|block| block.len() > SPLIT_ABOVE))
			.collect();
		for start in overfull {
			let Some(block) = self.loaded.remove(&start) else {
				continue;
			};
			let parts = block.len().div_ceil(POSTING_BLOCK_SIZE);
			let per_part = block.len().div_ceil(parts);
			let entries: Vec<_> = block.into_iter().collect();
			for (at, chunk) in entries.chunks(per_part).enumerate() {
				let part_start = if at == 0 {
					start
				} else {
					chunk[0].0
				};
				self.loaded.insert(part_start, chunk.iter().copied().collect());
				self.summaries.insert(part_start, BlockSummary::default());
				self.removed.remove(&part_start);
				self.dirty.insert(part_start);
			}
		}
	}

	/// The writes the round's edits come to: each changed block, with `None`
	/// for one to delete, and the term's block list, with `None` where the term
	/// has no block left.
	pub fn finish(mut self) -> (Vec<(DocId, Option<PostingBlock>)>, Option<TermBlocks>) {
		self.merge();
		self.split();
		let mut writes = Vec::new();
		for start in &self.removed {
			writes.push((*start, None));
		}
		for start in &self.dirty {
			let Some(block) = self.loaded.get(start) else {
				continue;
			};
			let summary = summarise(*start, block);
			self.summaries.insert(*start, summary);
			writes.push((
				*start,
				Some(PostingBlock::from_entries(
					block.iter().map(|(doc_id, (f, l))| (*doc_id, *f, *l)),
				)),
			));
		}
		let blocks = (!self.summaries.is_empty()).then(|| TermBlocks {
			blocks: self.summaries.into_values().collect(),
		});
		(writes, blocks)
	}
}

/// The impacts of `entries`, `(frequency, length)` pairs: those no other pair has at
/// least as high a frequency and at most as short a length as, by descending
/// frequency. A pair of frequency zero is left out: it stands for a document
/// a reader scores from its stored postings.
#[cfg(test)]
fn impacts(entries: impl Iterator<Item = Entry> + Clone) -> Vec<Entry> {
	let mut kept = Vec::new();
	impacts_into(entries, &mut kept);
	kept
}

/// The highest frequency whose impacts [`impacts_into`] finds from each
/// frequency's shortest length rather than by sorting the pairs.
const BUCKETED_FREQUENCIES: usize = 64;

/// Appends [`impacts`] of `entries` to `kept`.
///
/// Of the pairs sharing a frequency only the shortest can be an impact, and it
/// is one exactly when it is shorter than every impact of a higher frequency.
/// So where no frequency exceeds [`BUCKETED_FREQUENCIES`], as in text whose
/// terms recur a handful of times a document, the shortest length of each
/// frequency is taken in one pass and the impacts read off from the highest
/// frequency down; otherwise the pairs are sorted by descending frequency and
/// ascending length and read in that order.
fn impacts_into(entries: impl Iterator<Item = Entry> + Clone, kept: &mut Vec<Entry>) {
	let mut shortest: Option<DocLength> = None;
	let mut keep = |kept: &mut Vec<Entry>, pair: Entry| {
		if shortest.is_none_or(|shortest| pair.1 < shortest) {
			shortest = Some(pair.1);
			kept.push(pair);
		}
	};
	let mut lengths: [Option<DocLength>; BUCKETED_FREQUENCIES + 1] =
		[None; BUCKETED_FREQUENCIES + 1];
	let mut highest = 0;
	for (frequency, length) in entries.clone() {
		match usize::try_from(frequency) {
			Ok(0) => {}
			Ok(at) if at <= BUCKETED_FREQUENCIES => {
				let held = &mut lengths[at];
				*held = Some(held.map_or(length, |held| held.min(length)));
				highest = highest.max(at);
			}
			_ => {
				let mut pairs: Vec<Entry> =
					entries.filter(|(frequency, _)| *frequency > 0).collect();
				pairs.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
				for pair in pairs {
					keep(kept, pair);
				}
				return;
			}
		}
	}
	for frequency in (1..=highest).rev() {
		if let Some(length) = lengths[frequency] {
			keep(kept, (frequency as TermFrequency, length));
		}
	}
}

/// The entries `block` holds, or an error naming a block whose bytes do not
/// decode to them.
fn decoded(block: &PostingBlock) -> Result<Vec<(DocId, TermFrequency, DocLength)>> {
	block.entries().context("a posting block whose columns do not hold its entries")
}

/// The summary of the block starting at `start` that holds `block`.
///
/// An entry of frequency zero is one compaction placed for a document whose
/// stored postings no longer carry the term, which a reader scores from those
/// postings instead; it raises neither bound.
fn summarise(start: DocId, block: &Block) -> BlockSummary {
	let mut summary = BlockSummary {
		start,
		count: block.len() as u64,
		max_frequency: 0,
		min_length: DocLength::MAX,
	};
	for (frequency, length) in block.values() {
		if *frequency > 0 {
			summary.max_frequency = summary.max_frequency.max(*frequency);
			summary.min_length = summary.min_length.min(*length);
		}
	}
	summary
}

#[cfg(test)]
mod tests {
	/// The documents of a term's entries are the same set however they are laid
	/// out: densely, sparsely, across the 32-bit word boundary and at its top,
	/// and out of order.
	#[test]
	fn the_documents_of_entries_are_built_whole() {
		let cases: Vec<Vec<DocId>> = vec![
			vec![],
			vec![7],
			(0..5_000).filter(|id| id % 3 != 0).collect(),
			(0..200).map(|id| id * 1_000_003).collect(),
			vec![u32::MAX as DocId - 9, u32::MAX as DocId - 1, u32::MAX as DocId],
			vec![3, (1 << 32) - 1, 1 << 32, (1 << 32) + 5, (7 << 32) + 1_000_000],
			vec![5, 3, 9],
		];
		for ids in cases {
			let expected: RoaringTreemap = ids.iter().copied().collect();
			assert_eq!(super::docs_of(&ids), expected, "{ids:?}");
		}
	}

	use super::*;

	/// A stored term: its block list and its blocks, as a round would read them.
	#[derive(Default)]
	struct Stored {
		blocks: Option<TermBlocks>,
		data: BTreeMap<DocId, PostingBlock>,
	}

	impl Stored {
		/// Runs one round over the stored term: loads what the edits touch,
		/// applies them, loads merge partners, and writes the result back.
		fn round(&mut self, edits: &[(DocId, Option<Entry>)]) {
			let mut window = BlockWindow::new(self.blocks.clone());
			for start in window.starts_for(edits.iter().map(|(doc_id, _)| *doc_id)) {
				window.load(start, &self.data[&start]).unwrap();
			}
			for (doc_id, entry) in edits {
				match entry {
					Some((f, l)) => window.put(*doc_id, *f, *l),
					None => window.remove(*doc_id),
				}
			}
			for start in window.merge_partners() {
				window.load(start, &self.data[&start]).unwrap();
			}
			let (writes, blocks) = window.finish();
			for (start, block) in writes {
				match block {
					Some(block) => self.data.insert(start, block),
					None => self.data.remove(&start),
				};
			}
			self.blocks = blocks;
		}

		/// Checks the stored blocks against `expected` and the block invariants.
		fn check(&self, expected: &BTreeMap<DocId, Entry>) {
			let postings = TermPostings::from_blocks(self.data.values()).unwrap();
			let held: BTreeMap<_, _> =
				postings.entries().iter().map(|(doc_id, f, l)| (*doc_id, (*f, *l))).collect();
			assert_eq!(&held, expected, "the postings the blocks hold");
			let Some(blocks) = &self.blocks else {
				assert!(self.data.is_empty(), "blocks without a block list");
				assert!(expected.is_empty(), "no block list for a term with documents");
				return;
			};
			let starts: Vec<_> = blocks.blocks.iter().map(|summary| summary.start).collect();
			assert_eq!(starts, self.data.keys().copied().collect::<Vec<_>>(), "listed blocks");
			assert_eq!(starts.first(), Some(&0), "the first block starts at zero");
			for (at, summary) in blocks.blocks.iter().enumerate() {
				let block = &self.data[&summary.start];
				assert!(!block.is_empty(), "an empty block is kept");
				assert!(block.len() <= SPLIT_ABOVE as u64, "a block over the split size");
				let end = blocks.blocks.get(at + 1).map_or(DocId::MAX, |next| next.start);
				for (doc_id, f, l) in block.entries().unwrap() {
					assert!(doc_id >= summary.start && doc_id < end, "{doc_id} outside its block");
					assert!(f <= summary.max_frequency && l >= summary.min_length, "a loose bound");
				}
				assert_eq!(summary.count, block.len(), "the listed count");
			}
		}
	}

	fn entry(doc_id: DocId) -> Entry {
		(1 + doc_id % 7, 10 + doc_id % 13)
	}

	#[test]
	fn appended_documents_split_into_blocks() {
		let mut stored = Stored::default();
		let mut expected = BTreeMap::new();
		for round in 0..12u64 {
			let edits: Vec<_> = (round * 200..(round + 1) * 200)
				.map(|doc_id| (doc_id, Some(entry(doc_id))))
				.collect();
			expected.extend(edits.iter().map(|(doc_id, e)| (*doc_id, e.unwrap())));
			stored.round(&edits);
			stored.check(&expected);
		}
		assert!(stored.data.len() > 4, "2400 documents kept in {} blocks", stored.data.len());
	}

	#[test]
	fn removals_merge_blocks_and_the_last_removal_drops_the_term() {
		let mut stored = Stored::default();
		let mut expected: BTreeMap<_, _> =
			(0..2000).map(|doc_id| (doc_id, entry(doc_id))).collect();
		stored.round(&expected.iter().map(|(doc_id, e)| (*doc_id, Some(*e))).collect::<Vec<_>>());
		stored.check(&expected);
		// Thin the term out from both ends and the middle, round by round.
		for step in 0..20u64 {
			let edits: Vec<_> = expected
				.keys()
				.copied()
				.filter(|doc_id| (doc_id + step) % 3 == 0 || *doc_id < step * 60)
				.take(150)
				.map(|doc_id| (doc_id, None))
				.collect();
			for (doc_id, _) in &edits {
				expected.remove(doc_id);
			}
			stored.round(&edits);
			stored.check(&expected);
		}
		let rest: Vec<_> = expected.keys().map(|doc_id| (*doc_id, None)).collect();
		expected.clear();
		stored.round(&rest);
		stored.check(&expected);
		assert!(stored.blocks.is_none(), "a term with no document keeps a block list");
	}

	#[test]
	fn a_document_below_every_block_falls_in_the_first() {
		let mut stored = Stored::default();
		let mut expected: BTreeMap<_, _> =
			(1000..2200).map(|doc_id| (doc_id, entry(doc_id))).collect();
		stored.round(&expected.iter().map(|(doc_id, e)| (*doc_id, Some(*e))).collect::<Vec<_>>());
		for doc_id in [3, 999, 1500] {
			expected.insert(doc_id, (9, 9));
		}
		stored.round(&[(3, Some((9, 9))), (999, Some((9, 9))), (1500, Some((9, 9)))]);
		stored.check(&expected);
	}

	/// A term of three blocks, starting at 0, 300 and 600, each holding a
	/// hundred documents from its start.
	fn three_blocks() -> (Stored, BTreeMap<DocId, Entry>) {
		let mut stored = Stored::default();
		let mut expected = BTreeMap::new();
		let mut blocks = TermBlocks::default();
		for start in [0, 300, 600] {
			let entries: Vec<_> = (start..start + 100).map(|d| (d, entry(d))).collect();
			expected.extend(entries.iter().copied());
			let block = PostingBlock::from_entries(entries.iter().map(|(d, (f, l))| (*d, *f, *l)));
			blocks.blocks.push(summarise(start, &entries.into_iter().collect()));
			stored.data.insert(start, block);
		}
		stored.blocks = Some(blocks);
		stored.check(&expected);
		(stored, expected)
	}

	#[test]
	fn emptying_two_neighbouring_blocks_in_one_round_keeps_no_empty_block() {
		for emptied in [[0, 300], [300, 600], [0, 600]] {
			let (mut stored, mut expected) = three_blocks();
			let edits: Vec<_> = emptied
				.iter()
				.flat_map(|start| *start..*start + 100)
				.map(|doc_id| (doc_id, None))
				.collect();
			for (doc_id, _) in &edits {
				expected.remove(doc_id);
			}
			stored.round(&edits);
			stored.check(&expected);
		}
	}

	#[test]
	fn the_postings_answer_each_document_once() {
		let blocks = [
			PostingBlock::from_entries([(0, 1, 5), (7, 2, 6)]),
			PostingBlock::from_entries([(300, 3, 7)]),
		];
		let postings = TermPostings::from_blocks(&blocks).unwrap();
		assert_eq!(postings.docs().iter().collect::<Vec<_>>(), [0, 7, 300]);
		assert_eq!(postings.entry(7), Some((2, 6)));
		assert_eq!(postings.entry(8), None);
	}

	/// The documents of many blocks are those the blocks hold, appended in bulk where the blocks
	/// ascend, and the same where they do not.
	#[test]
	fn the_documents_are_those_the_blocks_hold() {
		let entries: Vec<_> = (0..5000u64).map(|d| (d * 3, 1, 4)).collect();
		let blocks: Vec<_> = entries
			.chunks(128)
			.map(|chunk| PostingBlock::from_entries(chunk.iter().copied()))
			.collect();
		let postings = TermPostings::from_blocks(&blocks).unwrap();
		assert!(postings.docs().iter().eq(entries.iter().map(|(d, ..)| *d)));
		let reversed: Vec<_> = blocks.iter().rev().cloned().collect();
		let postings = TermPostings::from_blocks(&reversed).unwrap();
		assert_eq!(postings.docs().len(), 5000);
		assert!(postings.docs().iter().eq(entries.iter().map(|(d, ..)| *d)));
	}

	/// The postings weigh every impact their blocks hold, however many: a block
	/// whose every entry is an impact weighs each of them.
	/// A lone term's bounds are kept for the weighing they were worked out under,
	/// and worked out afresh under another: the bounds kept never answer for a
	/// weighing with another key.
	/// The weight a cache charges for a term's postings covers the best-bound
	/// blocks its lone bounds keep in order, up to their most.
	#[test]
	fn the_weight_counts_the_ordered_head_of_the_lone_bounds() {
		let weigh = |count: u64| {
			let blocks: Vec<_> = (0..count)
				.map(|block| {
					PostingBlock::from_entries((0..4u64).map(|at| (block * 4 + at, 1, 10)))
				})
				.collect();
			let postings = TermPostings::from_blocks(&blocks).unwrap();
			let bare = postings.docs().serialized_size()
				+ postings.blocks.iter().map(|held| held.block.encoded_len()).sum::<usize>()
				+ postings.blocks.len() * std::mem::size_of::<HeldBlock>()
				+ postings.impacts.len() * std::mem::size_of::<Entry>()
				+ postings.blocks.len()
					* (std::mem::size_of::<DocId>() + 2 * std::mem::size_of::<f32>());
			postings.weight() - bare as u64
		};
		assert_eq!(weigh(3), 3 * 4);
		assert_eq!(weigh(300), ORDERED_HEAD_BLOCKS as u64 * 4);
	}

	#[test]
	fn lone_bounds_are_kept_for_their_weighing_alone() {
		let blocks: Vec<_> = (0..8u64)
			.map(|block| PostingBlock::from_entries((0..16u64).map(|at| (block * 16 + at, 1, 10))))
			.collect();
		let postings = TermPostings::from_blocks(&blocks).unwrap();
		let bounds = |level: f32| LoneBounds {
			order: Arc::new(HeadOrder::new(vec![level; postings.block_impacts().count()].into())),
			starts: postings.block_impacts().map(|(first, _)| first).collect(),
			bounds: vec![level; postings.block_impacts().count()].into(),
			best: f64::from(level),
			ceiling: Some(level),
			floor: Some(level),
		};
		let none = |_: &WeighingKey, _: &LoneBounds| None;
		let a = postings.lone_bounds([1, 0, 0, 0, 0], none, || bounds(1.0));
		assert_eq!(a.ceiling, Some(1.0));
		let b = postings.lone_bounds([2, 0, 0, 0, 0], none, || bounds(2.0));
		assert_eq!(b.ceiling, Some(2.0), "another key is worked out afresh");
		let again = postings.lone_bounds([2, 0, 0, 0, 0], none, || bounds(5.0));
		assert!(Arc::ptr_eq(&b.bounds, &again.bounds), "the same key answers the bounds kept");
		let a = postings.lone_bounds([1, 0, 0, 0, 0], none, || bounds(3.0));
		assert_eq!(a.ceiling, Some(3.0), "a key no longer kept is worked out afresh");
		// Bounds derived from those worked out answer their key, and are derived from those
		// worked out again for the next key; the worked-out ones still answer their own.
		let derive = |key: &WeighingKey, base: &LoneBounds| {
			assert_eq!(*key, [1, 0, 0, 0, 0], "derived from the bounds worked out");
			Some(bounds(base.ceiling.unwrap_or(0.0) + 10.0))
		};
		let d = postings.lone_bounds([4, 0, 0, 0, 0], derive, || bounds(99.0));
		assert_eq!(d.ceiling, Some(13.0));
		let d = postings.lone_bounds([4, 0, 0, 0, 0], none, || bounds(99.0));
		assert_eq!(d.ceiling, Some(13.0), "the derived bounds answer their key");
		let e = postings.lone_bounds([5, 0, 0, 0, 0], derive, || bounds(99.0));
		assert_eq!(e.ceiling, Some(13.0), "derived from the worked-out bounds, not the derived");
		let a = postings.lone_bounds([1, 0, 0, 0, 0], none, || bounds(99.0));
		assert_eq!(a.ceiling, Some(3.0), "the worked-out bounds still answer their key");
	}

	#[test]
	fn the_postings_weigh_every_impact() {
		let block = PostingBlock::from_entries((1..=SPLIT_ABOVE as u64).map(|d| (d, d, d)));
		let postings = TermPostings::from_blocks(&[block]).unwrap();
		let held = postings.block_impacts().map(|(_, impacts)| impacts.len()).sum::<usize>();
		assert_eq!(held, SPLIT_ABOVE);
		assert!(postings.weight() >= (held * std::mem::size_of::<Entry>()) as u64);
	}

	/// Postings held as their stored blocks answer as the same entries held
	/// decoded in one vector would: the documents, each document's entry, a
	/// cursor asked in any order, and each block's impacts, over blocks of
	/// every size the window keeps, frequencies of zero included.
	#[test]
	fn held_blocks_answer_as_their_decoded_entries() {
		let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
		let mut next = |bound: u64| {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			seed % bound
		};
		for _ in 0..40 {
			let mut flat: Vec<(DocId, TermFrequency, DocLength)> = Vec::new();
			let mut blocks = Vec::new();
			let mut doc_id = next(5);
			for _ in 0..1 + next(12) {
				let size = 1 + next(SPLIT_ABOVE as u64) as usize;
				let mut block = Vec::with_capacity(size);
				for _ in 0..size {
					block.push((doc_id, next(5), 1 + next(400)));
					let gap = if next(4) == 0 {
						5000
					} else {
						3
					};
					doc_id += 1 + next(gap);
				}
				blocks.push(PostingBlock::from_entries(block.iter().copied()));
				flat.extend(block);
			}
			let postings = TermPostings::from_blocks(&blocks).unwrap();
			assert!(postings.docs().iter().eq(flat.iter().map(|(d, ..)| *d)));
			assert_eq!(postings.entries(), flat);
			let last = flat.last().map_or(0, |(d, ..)| *d);
			let find = |doc_id: DocId| {
				flat.binary_search_by_key(&doc_id, |(d, ..)| *d)
					.ok()
					.map(|at| (flat[at].1, flat[at].2))
			};
			for (doc_id, ..) in &flat {
				for doc_id in [doc_id.saturating_sub(1), *doc_id, doc_id + 1] {
					assert_eq!(postings.entry(doc_id), find(doc_id), "{doc_id}");
				}
			}
			assert_eq!(postings.entry(last + 3), None);
			let mut cursor = PostingCursor::default();
			let mut doc_id = 0;
			for _ in 0..2000 {
				doc_id = match next(8) {
					0 => next(last + 10),
					1 => doc_id.saturating_sub(next(50)),
					2 => doc_id,
					_ => doc_id + next(40),
				};
				assert_eq!(postings.entry_at(&mut cursor, doc_id), find(doc_id), "{doc_id}");
			}
			let expected: Vec<(DocId, Vec<Entry>)> = blocks
				.iter()
				.map(|block| {
					let entries = block.entries().unwrap();
					(entries[0].0, impacts(entries.iter().map(|(_, f, l)| (*f, *l))))
				})
				.collect();
			let held: Vec<(DocId, Vec<Entry>)> =
				postings.block_impacts().map(|(first, held)| (first, held.to_vec())).collect();
			assert_eq!(held, expected);
		}
	}

	/// A cursor finds every entry [`TermPostings::entry`] finds, whether the doc
	/// ids it is asked for ascend, skip ahead, repeat or go back.
	#[test]
	fn a_cursor_finds_what_a_search_finds() {
		let entries: Vec<_> =
			(0..3000u64).filter(|d| d % 3 != 1).map(|d| (d * 2, d + 1, 9)).collect();
		let postings = TermPostings::from_blocks(&[
			PostingBlock::from_entries(entries[..700].iter().copied()),
			PostingBlock::from_entries(entries[700..].iter().copied()),
		])
		.unwrap();
		let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
		let mut next = |bound: u64| {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			seed % bound
		};
		for _ in 0..50 {
			let mut at = PostingCursor::default();
			let mut doc_id = 0;
			for _ in 0..400 {
				doc_id = match next(10) {
					0 => next(7000),
					1 => doc_id,
					2 => doc_id + next(2000),
					_ => doc_id + next(4),
				};
				assert_eq!(postings.entry_at(&mut at, doc_id), postings.entry(doc_id), "{doc_id}");
			}
		}
		let empty = TermPostings::default();
		assert_eq!(empty.entry_at(&mut PostingCursor::default(), 5), None);
	}

	/// The impacts read off each frequency's shortest length are those of the
	/// pairs sorted by descending frequency and ascending length, with every
	/// frequency in range of the buckets and with one past it.
	#[test]
	fn impacts_are_the_sorted_pairs_frontier() {
		fn sorted(pairs: &[Entry]) -> Vec<Entry> {
			let mut pairs: Vec<Entry> = pairs.iter().copied().filter(|(f, _)| *f > 0).collect();
			pairs.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
			let mut kept: Vec<Entry> = Vec::new();
			for pair in pairs {
				if kept.last().is_none_or(|(_, shortest)| pair.1 < *shortest) {
					kept.push(pair);
				}
			}
			kept
		}
		let mut x: u64 = 0x2545_F491_4F6C_DD1D;
		let mut next = |bound: u64| {
			x ^= x << 13;
			x ^= x >> 7;
			x ^= x << 17;
			x % bound
		};
		for round in 0..2_000 {
			let top = match round % 4 {
				0 => 3,
				1 => 12,
				2 => BUCKETED_FREQUENCIES as u64 + 1,
				_ => 500,
			};
			let len = 1 + next(300) as usize;
			let pairs: Vec<Entry> = (0..len).map(|_| (next(top + 1), next(200))).collect();
			assert_eq!(impacts(pairs.iter().copied()), sorted(&pairs), "{pairs:?}");
		}
		assert_eq!(impacts([(2, DocLength::MAX)].into_iter()), [(2, DocLength::MAX)]);
		assert_eq!(impacts([(0, 5)].into_iter()), []);
	}

	#[test]
	fn impacts_keep_the_pairs_no_other_dominates() {
		let held =
			impacts([(1, 10), (3, 40), (3, 20), (2, 5), (0, 1), (1, 30), (2, 25)].into_iter());
		assert_eq!(held, [(3, 20), (2, 5)]);
		for (f, l) in [(1, 10), (3, 40), (3, 20), (2, 5), (1, 30), (2, 25)] {
			assert!(
				held.iter().any(|(hf, hl)| *hf >= f && *hl <= l),
				"({f}, {l}) is not dominated"
			);
		}
	}

	#[test]
	fn a_placeholder_entry_raises_no_bound() {
		let block: Block = [(1, (0, 1)), (2, (4, 50))].into_iter().collect();
		let summary = summarise(0, &block);
		assert_eq!((summary.max_frequency, summary.min_length, summary.count), (4, 50, 2));
	}
}
