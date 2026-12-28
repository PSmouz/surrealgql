//! Binary quantization shared by the vector indexes.
//!
//! A [`BinaryCode`] keeps one sign bit per vector dimension, packed
//! least-significant bit first into 64-bit words, so a 768-dimension vector
//! takes 96 bytes instead of 3 KiB as `f32`. Two codes are compared by their
//! Hamming distance, the number of differing bits, which is a popcount over
//! the XOR of the words.
//!
//! A code is a pruning aid, never an answer: an index scores its candidates on
//! codes, keeps [`candidate_count`] of the nearest, and ranks those exactly from
//! the full vectors under the index's own distance.
//!
//! The kernels are portable Rust over `u64` words. `u64::count_ones` lowers to
//! a hardware population count where the target has one (including NEON), and
//! to a short bit-twiddling sequence elsewhere, so the same code runs on wasm.

use anyhow::{Result, ensure};

use crate::catalog::VectorType;

/// The number of 64-bit words that hold `dimension` bits.
#[inline]
pub fn words_for(dimension: usize) -> usize {
	dimension.div_ceil(64)
}

/// The number of candidates a search keeps for its exact re-rank, for `k`
/// requested neighbours: `k * oversample`, never fewer than `k`.
#[inline]
pub fn candidate_count(k: usize, oversample: u8) -> usize {
	k.saturating_mul(usize::from(oversample).max(1))
}

/// Refuses a binary quantizer an index cannot honour: an `oversample` of zero ranks no
/// candidate, and an unsigned element type has no sign to keep.
pub fn check_binary(vector_type: VectorType, oversample: u8) -> Result<()> {
	ensure!(oversample > 0, "QUANTIZER BINARY OVERSAMPLE must be at least 1");
	ensure!(
		vector_type != VectorType::U8,
		"QUANTIZER BINARY does not support TYPE U8, which has no sign to keep"
	);
	Ok(())
}

/// A vector's sign bits: bit `i` is set when component `i` is positive.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct BinaryCode {
	words: Vec<u64>,
}

impl BinaryCode {
	/// The code of `vector`. A component that is not strictly positive, `NaN`
	/// included, is a clear bit.
	pub fn from_f32(vector: &[f32]) -> Self {
		Self::from_signs(vector.len(), |i| vector[i] > 0.0)
	}

	/// The code of `dimension` components whose `i`-th sign `positive(i)` reports.
	pub fn from_signs(dimension: usize, positive: impl Fn(usize) -> bool) -> Self {
		let mut words = vec![0u64; words_for(dimension)];
		for i in 0..dimension {
			if positive(i) {
				words[i / 64] |= 1 << (i % 64);
			}
		}
		Self {
			words,
		}
	}

	/// The code held by `words`, as [`Self::words`] returns them.
	pub fn from_words(words: Vec<u64>) -> Self {
		Self {
			words,
		}
	}

	/// The packed words, by value.
	pub fn into_words(self) -> Vec<u64> {
		self.words
	}

	/// The packed words.
	#[inline]
	pub fn words(&self) -> &[u64] {
		&self.words
	}

	/// The number of differing bits between two codes of the same dimension.
	#[inline]
	pub fn hamming(&self, other: &Self) -> u32 {
		hamming(&self.words, &other.words)
	}
}

/// The number of differing bits between two equal-length word slices. Words past the shorter
/// slice are not compared.
///
/// Four independent accumulators keep the popcounts off one dependency chain.
#[inline]
pub fn hamming(a: &[u64], b: &[u64]) -> u32 {
	debug_assert_eq!(a.len(), b.len());
	let n = a.len().min(b.len());
	let mut acc = [0u32; 4];
	let mut ca = a[..n].chunks_exact(4);
	let mut cb = b[..n].chunks_exact(4);
	for (x, y) in (&mut ca).zip(&mut cb) {
		acc[0] += (x[0] ^ y[0]).count_ones();
		acc[1] += (x[1] ^ y[1]).count_ones();
		acc[2] += (x[2] ^ y[2]).count_ones();
		acc[3] += (x[3] ^ y[3]).count_ones();
	}
	let tail: u32 =
		ca.remainder().iter().zip(cb.remainder()).map(|(x, y)| (x ^ y).count_ones()).sum();
	acc[0] + acc[1] + acc[2] + acc[3] + tail
}

#[cfg(test)]
mod tests {
	use super::*;

	fn naive(a: &[f32], b: &[f32]) -> u32 {
		a.iter().zip(b).filter(|(x, y)| (**x > 0.0) != (**y > 0.0)).count() as u32
	}

	fn lcg(seed: &mut u64) -> f32 {
		*seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		((*seed >> 33) as f32 / (1u64 << 31) as f32) - 0.5
	}

	#[test]
	fn sign_bits_pack_lsb_first() {
		let code = BinaryCode::from_f32(&[1.0, -1.0, 0.0, 2.0]);
		assert_eq!(code.words(), &[0b1001]);
		assert_eq!(BinaryCode::from_f32(&[f32::NAN, -0.0, 3.0]).words(), &[0b100]);
	}

	#[test]
	fn word_count_covers_every_dimension() {
		assert_eq!(words_for(0), 0);
		assert_eq!(words_for(1), 1);
		assert_eq!(words_for(64), 1);
		assert_eq!(words_for(65), 2);
		assert_eq!(words_for(768), 12);
	}

	#[test]
	fn hamming_matches_the_naive_count_at_every_tail_length() {
		let mut seed = 7;
		for dim in [1, 3, 63, 64, 65, 127, 128, 255, 256, 257, 300, 768, 1000] {
			let a: Vec<f32> = (0..dim).map(|_| lcg(&mut seed)).collect();
			let b: Vec<f32> = (0..dim).map(|_| lcg(&mut seed)).collect();
			let (ca, cb) = (BinaryCode::from_f32(&a), BinaryCode::from_f32(&b));
			assert_eq!(ca.hamming(&cb), naive(&a, &b), "dim {dim}");
			assert_eq!(ca.hamming(&ca), 0);
			assert_eq!(ca.hamming(&cb), cb.hamming(&ca));
		}
	}

	#[test]
	fn a_binary_quantizer_needs_a_signed_type_and_a_positive_oversample() {
		assert!(check_binary(VectorType::F32, 4).is_ok());
		assert!(check_binary(VectorType::I8, 1).is_ok());
		assert!(check_binary(VectorType::F32, 0).is_err());
		assert!(check_binary(VectorType::U8, 4).is_err());
	}

	#[test]
	fn candidate_count_never_drops_below_k() {
		assert_eq!(candidate_count(10, 4), 40);
		assert_eq!(candidate_count(10, 0), 10);
		assert_eq!(candidate_count(usize::MAX, 255), usize::MAX);
	}
}
