#![cfg(all(feature = "allocator", feature = "allocation-tracking"))]

use std::alloc::{Layout, System};

/// Reports the bytes an allocator reserves to satisfy a [`Layout`].
///
/// Allocators round a request up to a size class, so [`Layout::size`]
/// understates what a live allocation occupies. Tracking the reserved size
/// instead makes the tracked total reflect what the allocator holds, which is
/// the quantity a memory threshold has to compare against.
///
/// The answer is derived from the layout alone, never from a live allocation.
/// That matters three ways:
///
/// - it costs no pointer-to-metadata lookup, so it leaves the allocator's sized-deallocation fast
///   path intact;
/// - the same layout always yields the same value, and the deallocation path receives the layout
///   the allocation was made with, so the two counters cannot drift;
/// - the value is a function of the request, so an identical workload reports an identical figure.
pub trait ReservedSize {
	/// The bytes this allocator reserves for `layout`.
	fn reserved_size(&self, layout: Layout) -> usize;
}

/// The system allocator exposes no portable way to predict a size class, so the
/// requested size is the best available answer. Tracked totals on these targets
/// keep understating the heap by whatever the platform allocator rounds up.
impl ReservedSize for System {
	#[inline]
	fn reserved_size(&self, layout: Layout) -> usize {
		layout.size()
	}
}

/// Alignment below which the C malloc APIs already return suitably aligned
/// memory without an explicit alignment flag, for a request at least that
/// large. `_Alignof(max_align_t)` is 16 on every architecture this arm is
/// compiled for.
#[cfg(all(
	any(target_arch = "x86_64", target_arch = "x86"),
	any(target_os = "linux", target_os = "macos"),
	not(target_env = "msvc"),
))]
const ALIGNOF_MAX_ALIGN_T: usize = 16;

#[cfg(all(
	any(target_arch = "x86_64", target_arch = "x86"),
	any(target_os = "linux", target_os = "macos"),
	not(target_env = "msvc"),
))]
impl ReservedSize for jemallocator::Jemalloc {
	#[inline]
	fn reserved_size(&self, layout: Layout) -> usize {
		// Mirrors the flag the allocator itself passes for this layout: an
		// explicit alignment is only needed when the request cannot already be
		// satisfied by natural alignment.
		let flags = if layout.align() <= ALIGNOF_MAX_ALIGN_T && layout.align() <= layout.size() {
			// A naturally aligned request up to 32 KiB takes its size class from the class
			// formula, which answers what `nallocx` does without a call, where this jemalloc's
			// classes are the ones the formula computes.
			if let Some(class) = jemalloc_size_class(layout.size())
				&& jemalloc_classes_match()
			{
				return class;
			}
			0
		} else {
			jemalloc_sys::MALLOCX_ALIGN(layout.align())
		};
		// `nallocx` computes the size class arithmetically — no allocation, no
		// lock, and no metadata access — so it is safe to call from inside the
		// global allocator. It answers 0 for a request it could not serve,
		// which is not a size the caller can act on; fall back to the request.
		let reserved = unsafe { jemalloc_sys::nallocx(layout.size(), flags) };
		if reserved == 0 {
			layout.size()
		} else {
			reserved
		}
	}
}

/// The jemalloc size class of a naturally aligned request of `size` bytes, for `size` from 1
/// byte to 32 KiB; `None` outside that range.
///
/// With jemalloc's default 16-byte quantum the classes are 8, then multiples of 16 to 128, then
/// four classes to each doubling: a request above 128 bytes is rounded up to a multiple of an
/// eighth of the power of two at or above it. Above 32 KiB the large classes are spaced by pages
/// instead, so those sizes are left to `nallocx`. Within the range the class is a few
/// instructions where `nallocx` is a call. A jemalloc built with other classes, such as an 8-byte
/// quantum, is detected by [`jemalloc_classes_match`] and keeps calling `nallocx`.
#[cfg(all(
	any(target_arch = "x86_64", target_arch = "x86"),
	any(target_os = "linux", target_os = "macos"),
	not(target_env = "msvc"),
))]
#[inline]
const fn jemalloc_size_class(size: usize) -> Option<usize> {
	const MAX: usize = 1 << 15;
	match size {
		0 => None,
		1..=8 => Some(8),
		9..=128 => Some((size + 15) & !15),
		129..=MAX => {
			// An eighth of the power of two at or above `size`.
			let delta = size.next_power_of_two() >> 3;
			Some((size + delta - 1) & !(delta - 1))
		}
		_ => None,
	}
}

/// Sizes at which [`jemalloc_size_class`] is compared with `nallocx` before it is trusted: one in
/// every band of its classes, and the sizes an 8-byte quantum gives classes of their own.
#[cfg(all(
	any(target_arch = "x86_64", target_arch = "x86"),
	any(target_os = "linux", target_os = "macos"),
	not(target_env = "msvc"),
))]
const JEMALLOC_CLASS_PROBES: [usize; 16] =
	[1, 8, 9, 17, 24, 40, 56, 100, 129, 200, 1000, 4097, 9000, 16385, 30000, 32768];

/// Whether this jemalloc's size classes are the ones [`jemalloc_size_class`] computes, judged
/// once by comparing them with `nallocx` at [`JEMALLOC_CLASS_PROBES`] and remembered.
///
/// The check calls only `nallocx`, which neither allocates nor locks, so it is safe inside the
/// global allocator. Threads that race to make it reach the same answer.
#[cfg(all(
	any(target_arch = "x86_64", target_arch = "x86"),
	any(target_os = "linux", target_os = "macos"),
	not(target_env = "msvc"),
))]
#[inline]
fn jemalloc_classes_match() -> bool {
	use std::sync::atomic::{AtomicU8, Ordering};
	const UNKNOWN: u8 = 0;
	const MATCH: u8 = 1;
	const DIFFER: u8 = 2;
	static STATE: AtomicU8 = AtomicU8::new(UNKNOWN);
	match STATE.load(Ordering::Relaxed) {
		MATCH => true,
		DIFFER => false,
		_ => {
			let matches = JEMALLOC_CLASS_PROBES.iter().all(|&size| {
				// SAFETY: `nallocx` only computes a size class; flags 0 asks for natural
				// alignment.
				let class = unsafe { jemalloc_sys::nallocx(size, 0) };
				jemalloc_size_class(size) == Some(class)
			});
			STATE.store(
				if matches {
					MATCH
				} else {
					DIFFER
				},
				Ordering::Relaxed,
			);
			matches
		}
	}
}

/// Alignment up to which mimalloc satisfies a request from a natural block.
/// Above it, mimalloc over-allocates and returns an interior pointer, so the
/// block it reserves covers the padding as well as the payload.
#[cfg(all(
	any(unix, windows),
	not(all(
		any(target_arch = "x86_64", target_arch = "x86"),
		any(target_os = "linux", target_os = "macos"),
		not(target_env = "msvc"),
	)),
))]
const MI_MAX_ALIGN_SIZE: usize = 16;

#[cfg(all(
	any(unix, windows),
	not(all(
		any(target_arch = "x86_64", target_arch = "x86"),
		any(target_os = "linux", target_os = "macos"),
		not(target_env = "msvc"),
	)),
))]
impl ReservedSize for mimalloc::MiMalloc {
	#[inline]
	fn reserved_size(&self, layout: Layout) -> usize {
		// An over-aligned request is served by over-allocating and handing back
		// an interior pointer, so the reserved block is sized from the padded
		// request rather than the payload. This reproduces the allocator's own
		// arithmetic for that case; querying the returned pointer instead would
		// report the block minus the alignment adjustment, understating it by
		// an amount that varies per allocation.
		let size = if layout.align() > MI_MAX_ALIGN_SIZE {
			layout.size().max(MI_MAX_ALIGN_SIZE).saturating_add(layout.align().saturating_sub(1))
		} else {
			layout.size()
		};
		// `mi_good_size` is a pure size-class computation, so it neither
		// allocates nor takes a lock and is safe to call from inside the global
		// allocator.
		//
		// It is not exact at both ends of the range. Below mimalloc's smallest
		// bin it answers the request rather than the bin, understating a
		// handful of bytes per allocation; for an over-aligned request the
		// padding folded in above is a worst case, so where the natural block
		// was already aligned the answer overstates by up to `align - 1`. Both
		// errors are deterministic functions of the layout, which is the
		// property the counters depend on.
		unsafe { mimalloc_sys::mi_good_size(size) }
	}
}

#[cfg(all(
	test,
	any(target_arch = "x86_64", target_arch = "x86"),
	any(target_os = "linux", target_os = "macos"),
	not(target_env = "msvc"),
))]
mod tests {
	use super::{jemalloc_classes_match, jemalloc_size_class};

	/// The class formula answers what jemalloc's own `nallocx` does for every size it covers, and
	/// declines the sizes it does not.
	#[test]
	fn jemalloc_size_class_matches_nallocx() {
		for size in 1..=(1 << 15) {
			// SAFETY: `nallocx` only computes a size class; flags 0 asks for natural alignment.
			let expected = unsafe { jemalloc_sys::nallocx(size, 0) };
			assert_eq!(jemalloc_size_class(size), Some(expected), "size {size}");
		}
		assert_eq!(jemalloc_size_class(0), None);
		assert!(jemalloc_classes_match(), "the probes agree with this jemalloc");
		assert_eq!(jemalloc_size_class((1 << 15) + 1), None);
	}
}
