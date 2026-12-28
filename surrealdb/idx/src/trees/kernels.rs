//! Distance kernels and a memory hint for the vector indexes.
//!
//! On 64-bit targets and on wasm (the `diskann` cfg) the kernels are
//! `diskann-vector`'s runtime-dispatched comparers: the first call for an
//! element type picks the widest instruction set the CPU offers — AVX-512,
//! AVX2, NEON — whatever the build targets, and every later call goes through
//! that choice. (The `PureDistanceFunction` slice entry points would not: they
//! run the architecture the build was compiled for, which on an x86-64 build
//! without AVX target features is the scalar fallback.) `diskann-wide` has no
//! wasm SIMD backend, so on wasm the comparers run its scalar emulation. On
//! other targets the `f32` and `f16` kernels are portable Rust and the narrow integer
//! kernels do not exist. `diskann-vector` has no `f64` comparers, so the `f64`
//! kernels are portable Rust on every target; they accumulate in eight
//! independent lanes, which vectorise at the build's baseline instruction set. The
//! `f32` and `f16` kernels accumulate in `f32` and sum in different orders, so the same
//! pair of vectors can differ in the low digits across targets and instruction
//! sets; within one process a pair always scores the same.

#[cfg(diskann)]
use std::sync::OnceLock;

#[cfg(diskann)]
use diskann_vector::distance::{Distance, DistanceProvider, Metric};
use surrealdb_runtime::util::math::ToFloat;

/// The runtime-dispatched comparers of one element type, for slices of any
/// length.
#[cfg(diskann)]
pub(crate) struct Comparers<T: 'static> {
	/// Ranks by negated inner product, so smaller is nearer.
	negated_inner_product: Distance<T, T>,
	squared_l2: Distance<T, T>,
}

#[cfg(diskann)]
impl<T: DistanceProvider<T>> Comparers<T> {
	fn new() -> Self {
		Self {
			negated_inner_product: T::distance_comparer(Metric::InnerProduct, None),
			squared_l2: T::distance_comparer(Metric::L2, None),
		}
	}
}

/// An element type the kernels measure, with its comparers chosen on first use
/// and kept for the life of the process.
#[cfg(diskann)]
pub(crate) trait KernelElement: DistanceProvider<Self> + Sized + 'static {
	fn comparers() -> &'static Comparers<Self>;
}

#[cfg(diskann)]
macro_rules! kernel_element {
	($($T:ty),*) => {$(
		impl KernelElement for $T {
			#[inline]
			fn comparers() -> &'static Comparers<Self> {
				static COMPARERS: OnceLock<Comparers<$T>> = OnceLock::new();
				COMPARERS.get_or_init(Comparers::new)
			}
		}
	)*};
}

#[cfg(diskann)]
kernel_element!(f32, half::f16, i8, u8);

/// The dot product of two vectors of equal length. Negating the comparer's
/// negated inner product is exact.
#[cfg(diskann)]
#[inline]
fn dot<T: KernelElement>(a: &[T], b: &[T]) -> f32 {
	-T::comparers().negated_inner_product.call(a, b)
}

/// The squared Euclidean distance between two vectors of equal length.
#[cfg(diskann)]
#[inline]
fn squared_l2<T: KernelElement>(a: &[T], b: &[T]) -> f32 {
	T::comparers().squared_l2.call(a, b)
}

/// The dot product of two `f32` vectors of equal length.
#[cfg(diskann)]
#[inline]
pub(crate) fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
	dot(a, b)
}

/// The dot product of two `f32` vectors of equal length.
#[cfg(not(diskann))]
#[inline]
pub(crate) fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
	ndarray::ArrayView1::from(a).dot(&ndarray::ArrayView1::from(b))
}

/// The squared Euclidean distance between two `f32` vectors of equal length.
#[cfg(diskann)]
#[inline]
pub(crate) fn squared_l2_f32(a: &[f32], b: &[f32]) -> f32 {
	squared_l2(a, b)
}

/// The squared Euclidean distance between two `f32` vectors of equal length.
#[cfg(not(diskann))]
#[inline]
pub(crate) fn squared_l2_f32(a: &[f32], b: &[f32]) -> f32 {
	sum_in_lanes(a, b, |x, y| (x - y) * (x - y))
}

/// `Σ term(aᵢ, bᵢ)` over two slices of equal length, accumulated in eight
/// independent `f32` lanes. Unlike a single running total, the lanes carry no
/// dependency on one another, which is what lets the loop vectorise.
#[cfg(not(diskann))]
#[inline]
fn sum_in_lanes<T>(a: &[T], b: &[T], term: impl Fn(&T, &T) -> f32) -> f32 {
	let mut p = [0.0f32; 8];
	let (chunks_a, chunks_b) = (a.chunks_exact(8), b.chunks_exact(8));
	let (rest_a, rest_b) = (chunks_a.remainder(), chunks_b.remainder());
	for (x, y) in chunks_a.zip(chunks_b) {
		for lane in 0..8 {
			p[lane] += term(&x[lane], &y[lane]);
		}
	}
	let mut acc = (p[0] + p[4]) + (p[1] + p[5]) + (p[2] + p[6]) + (p[3] + p[7]);
	for (x, y) in rest_a.iter().zip(rest_b) {
		acc += term(x, y);
	}
	acc
}

/// The dot product of two `f16` vectors of equal length, with each component
/// widened to `f32` and accumulated in `f32`.
#[cfg(diskann)]
#[inline]
pub(crate) fn dot_f16(a: &[half::f16], b: &[half::f16]) -> f32 {
	dot(a, b)
}

/// The dot product of two `f16` vectors of equal length, with each component
/// widened to `f32` and accumulated in `f32`.
#[cfg(not(diskann))]
#[inline]
pub(crate) fn dot_f16(a: &[half::f16], b: &[half::f16]) -> f32 {
	sum_in_lanes(a, b, |x, y| x.to_f32() * y.to_f32())
}

/// The squared Euclidean distance between two `f16` vectors of equal length,
/// with each component widened to `f32` and accumulated in `f32`.
#[cfg(diskann)]
#[inline]
pub(crate) fn squared_l2_f16(a: &[half::f16], b: &[half::f16]) -> f32 {
	squared_l2(a, b)
}

/// The squared Euclidean distance between two `f16` vectors of equal length,
/// with each component widened to `f32` and accumulated in `f32`.
#[cfg(not(diskann))]
#[inline]
pub(crate) fn squared_l2_f16(a: &[half::f16], b: &[half::f16]) -> f32 {
	sum_in_lanes(a, b, |x, y| {
		let d = x.to_f32() - y.to_f32();
		d * d
	})
}

/// The squared Euclidean distance between two equal-length vectors of a
/// narrow integer element type (`i8`, `u8`), accumulated in `i32` and
/// returned as `f32`.
#[cfg(diskann)]
#[inline]
pub(crate) fn squared_l2_narrow<T: KernelElement>(a: &[T], b: &[T]) -> f32 {
	squared_l2(a, b)
}

/// The dot product of two equal-length vectors of a narrow integer element type
/// (`i8`, `u8`), accumulated in `i32` and returned as `f32`.
#[cfg(diskann)]
#[inline]
pub(crate) fn dot_narrow<T: KernelElement>(a: &[T], b: &[T]) -> f32 {
	dot(a, b)
}

/// The dot product of two `f64` vectors of equal length: ndarray's `dot`, which
/// accumulates in eight independent lanes.
#[inline]
pub(crate) fn dot_f64(a: &[f64], b: &[f64]) -> f64 {
	ndarray::ArrayView1::from(a).dot(&ndarray::ArrayView1::from(b))
}

/// The squared Euclidean distance between two `f64` vectors of equal length.
#[inline]
pub(crate) fn squared_l2_f64(a: &[f64], b: &[f64]) -> f64 {
	sum_of_squared_differences(a, b)
}

/// `Σ (aᵢ - bᵢ)²`, measured in `f64`, over two contiguous slices of equal
/// length, without materialising the squared differences.
///
/// Accumulates in eight independent lanes, combined in the order ndarray's
/// `sum` combines its own, so the result is bit-identical to summing a
/// collected array of the squared differences — and, unlike a single running
/// total, the lanes carry no dependency on one another, which is what lets the
/// loop vectorise.
#[inline]
pub(crate) fn sum_of_squared_differences<T: ToFloat>(a: &[T], b: &[T]) -> f64 {
	let sq = |x: &T, y: &T| {
		let d = x.to_float() - y.to_float();
		d * d
	};
	let mut p = [0.0f64; 8];
	let (chunks_a, chunks_b) = (a.chunks_exact(8), b.chunks_exact(8));
	let (rest_a, rest_b) = (chunks_a.remainder(), chunks_b.remainder());
	for (x, y) in chunks_a.zip(chunks_b) {
		for lane in 0..8 {
			p[lane] += sq(&x[lane], &y[lane]);
		}
	}
	let mut acc = 0.0 + (p[0] + p[4]);
	acc += p[1] + p[5];
	acc += p[2] + p[6];
	acc += p[3] + p[7];
	for (x, y) in rest_a.iter().zip(rest_b) {
		acc += sq(x, y);
	}
	acc
}

/// The cache line size the prefetch steps by.
#[cfg(any(target_arch = "x86_64", test))]
const CACHE_LINE: usize = 64;

/// Asks the CPU to start loading `values` into its caches, so that a
/// computation reading them shortly after does not stall on memory.
///
/// A hint only: it changes no value, reads nothing into the program and cannot
/// fault. On targets other than `x86_64` it does nothing.
#[inline]
pub(crate) fn prefetch<T>(values: &[T]) {
	#[cfg(target_arch = "x86_64")]
	{
		use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};

		let start = values.as_ptr().cast::<i8>();
		for offset in line_offsets(start.addr(), std::mem::size_of_val(values)) {
			// SAFETY: `line_offsets` yields offsets below the slice's length in
			// bytes, so `start.add(offset)` stays within the allocation
			// `values` borrows and the pointer arithmetic is in bounds.
			// `_mm_prefetch` needs SSE, which every `x86_64` target has; the
			// instruction only hints the cache hierarchy, so the address is
			// never dereferenced by the program and a prefetch cannot fault.
			unsafe { _mm_prefetch::<_MM_HINT_T0>(start.add(offset)) };
		}
	}
	#[cfg(not(target_arch = "x86_64"))]
	let _ = values;
}

/// Asks the CPU to start loading the cache line holding `addr`; a hint that changes nothing.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64", test))]
#[inline]
pub(crate) fn prefetch_address(addr: *const u8) {
	#[cfg(target_arch = "x86_64")]
	{
		use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
		// SAFETY: `_mm_prefetch` needs SSE, which every `x86_64` target has. The instruction only
		// hints the cache hierarchy: the address is never dereferenced by the program, so it may
		// be any address, held or freed, and a prefetch cannot fault.
		unsafe { _mm_prefetch::<_MM_HINT_T0>(addr.cast::<i8>()) };
	}
	#[cfg(target_arch = "aarch64")]
	{
		// SAFETY: `prfm` is in the base `aarch64` instruction set. Like `_mm_prefetch`, it only
		// hints the cache hierarchy: a prefetch to any address, held or freed, neither faults nor
		// writes memory, and the block touches no register beyond its input and no stack or flags.
		unsafe {
			std::arch::asm!(
				"prfm pldl1keep, [{addr}]",
				addr = in(reg) addr,
				options(nostack, readonly, preserves_flags),
			);
		}
	}
	#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
	let _ = addr;
}

/// The offsets into a slice of `bytes` bytes at address `addr` at which one
/// prefetch per cache line reaches every line the slice spans: its first
/// byte, then the first byte of each later line. A slice rarely starts on a
/// line boundary, so it can span one line more than its length alone
/// suggests. Every offset is below `bytes`, and none is yielded for an empty
/// slice.
#[cfg(any(target_arch = "x86_64", test))]
#[inline]
fn line_offsets(addr: usize, bytes: usize) -> impl Iterator<Item = usize> {
	let next_line = CACHE_LINE - addr % CACHE_LINE;
	(bytes > 0).then_some(0).into_iter().chain((next_line..bytes).step_by(CACHE_LINE))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn vectors(len: usize) -> (Vec<f32>, Vec<f32>) {
		let a = (0..len).map(|i| ((i * 37 % 101) as f32 - 50.0) / 7.0).collect();
		let b = (0..len).map(|i| ((i * 53 % 97) as f32 - 48.0) / 5.0).collect();
		(a, b)
	}

	/// The kernels agree with an `f64` reference to `f32` precision, over
	/// lengths that exercise every tail a SIMD kernel can leave, including
	/// empty vectors, and over slices that start at different offsets from
	/// their allocation, as a vector decoded out of a stored value does.
	#[test]
	fn kernels_match_an_f64_reference() {
		for len in [0, 1, 3, 7, 8, 15, 16, 17, 31, 64, 100, 768, 1023] {
			for (skip_a, skip_b) in OFFSETS {
				let (a, _) = vectors(len + skip_a);
				let (_, b) = vectors(len + skip_b);
				let (a, b) = (&a[skip_a..], &b[skip_b..]);
				let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
				let l2: f64 = a.iter().zip(b).map(|(x, y)| (*x as f64 - *y as f64).powi(2)).sum();
				let scale =
					a.iter().zip(b).map(|(x, y)| (*x as f64 * *y as f64).abs()).sum::<f64>();
				assert!(
					(dot_f32(a, b) as f64 - dot).abs() <= 1e-5 * scale.max(1.0),
					"dot, len {len}, skip {skip_a}/{skip_b}"
				);
				assert!(
					(squared_l2_f32(a, b) as f64 - l2).abs() <= 1e-5 * l2.max(1.0),
					"squared L2, len {len}, skip {skip_a}/{skip_b}"
				);
			}
		}
	}

	/// The `f64` kernels agree with a running-sum reference, over the same
	/// lengths and offsets as the `f32` kernels.
	#[test]
	fn f64_kernels_match_a_running_sum() {
		for len in [0, 1, 3, 7, 8, 15, 16, 17, 31, 64, 100, 768, 1023] {
			for (skip_a, skip_b) in OFFSETS {
				let wide = |v: Vec<f32>| v.into_iter().map(f64::from).collect::<Vec<_>>();
				let a = wide(vectors(len + skip_a).0);
				let b = wide(vectors(len + skip_b).1);
				let (a, b) = (&a[skip_a..], &b[skip_b..]);
				let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
				let l2: f64 = a.iter().zip(b).map(|(x, y)| (x - y).powi(2)).sum();
				let scale = a.iter().zip(b).map(|(x, y)| (x * y).abs()).sum::<f64>();
				assert!(
					(dot_f64(a, b) - dot).abs() <= 1e-12 * scale.max(1.0),
					"dot, len {len}, skip {skip_a}/{skip_b}"
				);
				assert!(
					(squared_l2_f64(a, b) - l2).abs() <= 1e-12 * l2.max(1.0),
					"squared L2, len {len}, skip {skip_a}/{skip_b}"
				);
			}
		}
	}

	/// The pairs of offsets into their allocations the kernels are scored at.
	const OFFSETS: [(usize, usize); 3] = [(0, 0), (1, 3), (3, 1)];

	/// The narrow integer kernels agree with an exact integer reference, up to
	/// the one rounding of the `i32` sum to `f32`, over the same lengths and
	/// offsets as the `f32` kernels, the extremes of each type included.
	#[cfg(diskann)]
	#[test]
	fn narrow_kernels_match_an_integer_reference() {
		fn check<T: KernelElement + Copy + Into<i64> + std::fmt::Debug>(
			element: impl Fn(usize, usize) -> T,
		) {
			for len in [0, 1, 3, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 768, 1023] {
				for (skip_a, skip_b) in OFFSETS {
					let a: Vec<T> = (0..len + skip_a).map(|i| element(i, 0)).collect();
					let b: Vec<T> = (0..len + skip_b).map(|i| element(i, 1)).collect();
					let (a, b) = (&a[skip_a..], &b[skip_b..]);
					let pairs = || a.iter().zip(b).map(|(x, y)| ((*x).into(), (*y).into()));
					let dot: i64 = pairs().map(|(x, y): (i64, i64)| x * y).sum();
					let l2: i64 = pairs().map(|(x, y): (i64, i64)| (x - y) * (x - y)).sum();
					let close = |got: f32, want: i64| {
						(got as f64 - want as f64).abs()
							<= (want as f64).abs() * f64::from(f32::EPSILON)
					};
					assert!(close(dot_narrow(a, b), dot), "dot, len {len}, skip {skip_a}/{skip_b}");
					assert!(
						close(squared_l2_narrow(a, b), l2),
						"squared L2, len {len}, skip {skip_a}/{skip_b}"
					);
				}
			}
		}
		// Every value of each type appears, the extremes paired with each other.
		check::<i8>(|i, side| match (i % 7, side) {
			(0, 0) => i8::MIN,
			(0, _) => i8::MAX,
			(1, _) => i8::MIN,
			_ => {
				((i * if side == 0 {
					37
				} else {
					53
				}) % 256) as u8 as i8
			}
		});
		check::<u8>(|i, side| match (i % 7, side) {
			(0, 0) => u8::MIN,
			(0, _) => u8::MAX,
			(1, _) => u8::MAX,
			_ => {
				((i * if side == 0 {
					37
				} else {
					53
				}) % 256) as u8
			}
		});
	}

	/// The `f16` kernels agree with an `f64` reference over the components
	/// widened exactly to `f32`, to `f32` precision, over the same lengths and
	/// offsets as the `f32` kernels.
	#[test]
	fn f16_kernels_match_an_f64_reference() {
		for len in [0, 1, 3, 7, 8, 15, 16, 17, 31, 64, 100, 768, 1023] {
			for (skip_a, skip_b) in OFFSETS {
				let (a, _) = vectors(len + skip_a);
				let (_, b) = vectors(len + skip_b);
				let a: Vec<half::f16> =
					a[skip_a..].iter().map(|x| half::f16::from_f32(*x)).collect();
				let b: Vec<half::f16> =
					b[skip_b..].iter().map(|x| half::f16::from_f32(*x)).collect();
				let wide = |x: &half::f16| x.to_f32() as f64;
				let dot: f64 = a.iter().zip(&b).map(|(x, y)| wide(x) * wide(y)).sum();
				let l2: f64 = a.iter().zip(&b).map(|(x, y)| (wide(x) - wide(y)).powi(2)).sum();
				let scale = a.iter().zip(&b).map(|(x, y)| (wide(x) * wide(y)).abs()).sum::<f64>();
				assert!(
					(dot_f16(&a, &b) as f64 - dot).abs() <= 1e-5 * scale.max(1.0),
					"dot, len {len}, skip {skip_a}/{skip_b}"
				);
				assert!(
					(squared_l2_f16(&a, &b) as f64 - l2).abs() <= 1e-5 * l2.max(1.0),
					"squared L2, len {len}, skip {skip_a}/{skip_b}"
				);
			}
		}
	}

	/// One offset per cache line a slice spans, at every alignment and length:
	/// each in bounds, on a distinct line, and together covering the line of
	/// every byte.
	#[test]
	fn line_offsets_reach_every_line_once() {
		for misalign in 0..CACHE_LINE {
			let addr = 4096 + misalign;
			for bytes in [0, 1, 4, 31, 32, 33, 63, 64, 65, 96, 127, 128, 129, 3072, 3073] {
				let offsets: Vec<usize> = line_offsets(addr, bytes).collect();
				assert!(offsets.iter().all(|&o| o < bytes), "in bounds: {misalign} {bytes}");
				let lines: Vec<usize> = offsets.iter().map(|o| (addr + o) / CACHE_LINE).collect();
				let spanned: Vec<usize> = if bytes == 0 {
					Vec::new()
				} else {
					(addr / CACHE_LINE..=(addr + bytes - 1) / CACHE_LINE).collect()
				};
				assert_eq!(lines, spanned, "lines: misalign {misalign}, bytes {bytes}");
			}
		}
	}

	/// A prefetch changes nothing, for every length and alignment of slice,
	/// empty and one-element slices and slices ending mid cache line included.
	#[test]
	fn prefetch_changes_nothing() {
		let values: Vec<f32> = (0..1000).map(|i| i as f32).collect();
		let before = values.clone();
		for start in 0..17 {
			for end in [start, start + 1, start + 15, start + 16, start + 17, 1000] {
				prefetch(&values[start..end]);
			}
		}
		prefetch::<u8>(&[]);
		prefetch(&[0u8; 3]);
		assert_eq!(values, before);
	}
}
