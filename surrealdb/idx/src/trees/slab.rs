//! A dense map from element id to a per-element slot, for hot lookups by sequential id.
//!
//! A graph search resolves the vector, code or adjacency list of every neighbour it visits. A
//! shared cache answers that with a hash of its composite key and two dependent memory reads; a
//! slab answers it from an array indexed by element id, which an index allows because it
//! allocates element ids sequentially. A slab is an accelerator in front of a cache, not a store:
//! a slot holds a weak handle on a value the cache owns, so the cache's budget alone decides what
//! stays resident, and a slot whose value the cache has let go of fails to upgrade.

use std::sync::OnceLock;

use parking_lot::RwLock;

/// The id of an element: an index allocates them sequentially.
type ElementId = u64;

/// The number of slots in the first chunk; each later chunk doubles the one before.
const FIRST_CHUNK: u64 = 1 << 10;

/// The number of chunks, which bounds the ids the slab covers to `FIRST_CHUNK * (2^CHUNKS - 1)`:
/// about a billion on a 64-bit target and 67 million on a 32-bit one, where the largest chunk
/// must still be addressable. An id beyond that is never held, and is served by the cache alone.
const CHUNKS: usize = if usize::BITS >= 64 {
	20
} else {
	16
};

type Slot<T> = RwLock<Option<T>>;

/// The slots of one index at one stored format version, by element id.
pub(crate) struct Slab<T> {
	/// Chunk `c` holds `FIRST_CHUNK << c` slots, allocated when its first id is stored.
	chunks: [OnceLock<Box<[Slot<T>]>>; CHUNKS],
}

impl<T> Default for Slab<T> {
	fn default() -> Self {
		Self {
			chunks: std::array::from_fn(|_| OnceLock::new()),
		}
	}
}

impl<T> Slab<T> {
	/// The chunk and the offset within it that hold `id`, when the slab covers it.
	fn locate(id: ElementId) -> Option<(usize, usize)> {
		let n = id / FIRST_CHUNK + 1;
		let chunk = (u64::BITS - 1 - n.leading_zeros()) as usize;
		if chunk >= CHUNKS {
			return None;
		}
		let offset = id - FIRST_CHUNK * ((1u64 << chunk) - 1);
		Some((chunk, offset as usize))
	}

	/// What `read` makes of the value held for `id`, which it sees under the slot's read lock.
	pub(crate) fn read<R>(&self, id: ElementId, read: impl FnOnce(&T) -> Option<R>) -> Option<R> {
		let (chunk, offset) = Self::locate(id)?;
		let slots = self.chunks[chunk].get()?;
		read(slots[offset].read().as_ref()?)
	}

	/// Asks the CPU to start loading the slot of `id` into its caches, so a later [`Self::read`]
	/// of it does not wait on memory; a hint that changes nothing. Only `x86_64` acts on the hint,
	/// so other targets build it only for tests, where it does not locate the slot either.
	#[cfg(any(target_arch = "x86_64", test))]
	#[inline]
	pub(crate) fn prefetch(&self, id: ElementId) {
		#[cfg(target_arch = "x86_64")]
		if let Some((chunk, offset)) = Self::locate(id)
			&& let Some(slots) = self.chunks[chunk].get()
		{
			crate::trees::kernels::prefetch(std::slice::from_ref(&slots[offset]));
		}
		#[cfg(not(target_arch = "x86_64"))]
		let _ = id;
	}

	/// Holds `value` for `id`, replacing what the slot held.
	pub(crate) fn set(&self, id: ElementId, value: T) {
		let Some((chunk, offset)) = Self::locate(id) else {
			return;
		};
		let slots = self.chunks[chunk]
			.get_or_init(|| (0..(FIRST_CHUNK << chunk)).map(|_| RwLock::new(None)).collect());
		*slots[offset].write() = Some(value);
	}

	/// Forgets the value held for `id`.
	pub(crate) fn clear(&self, id: ElementId) {
		let Some((chunk, offset)) = Self::locate(id) else {
			return;
		};
		if let Some(slots) = self.chunks[chunk].get() {
			*slots[offset].write() = None;
		}
	}

	/// Forgets every value.
	pub(crate) fn clear_all(&self) {
		for chunk in &self.chunks {
			if let Some(slots) = chunk.get() {
				for slot in slots.iter() {
					*slot.write() = None;
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::{Arc, Weak};

	use super::*;

	fn held(slab: &Slab<Weak<u32>>, id: ElementId) -> Option<Arc<u32>> {
		slab.read(id, Weak::upgrade)
	}

	#[test]
	fn locate_covers_ids_contiguously() {
		let mut expected = (0usize, 0usize);
		for id in 0..FIRST_CHUNK * 7 {
			assert_eq!(Slab::<()>::locate(id), Some(expected), "id {id}");
			expected.1 += 1;
			if expected.1 as u64 == FIRST_CHUNK << expected.0 {
				expected = (expected.0 + 1, 0);
			}
		}
		assert_eq!(Slab::<()>::locate(u64::MAX), None);
	}

	#[test]
	fn prefetch_changes_nothing_held_or_unheld() {
		let slab = Slab::default();
		let v = Arc::new(1u32);
		slab.set(5, Arc::downgrade(&v));
		// A held slot, an empty slot of an allocated chunk, a slot of an unallocated chunk and an
		// id beyond the slab are all hints that leave what is held as it was.
		for id in [5, 6, FIRST_CHUNK * 9, u64::MAX] {
			slab.prefetch(id);
		}
		assert_eq!(held(&slab, 5), Some(Arc::clone(&v)));
		assert_eq!(held(&slab, 6), None);
		assert_eq!(held(&slab, FIRST_CHUNK * 9), None);
	}

	#[test]
	fn holds_a_value_only_while_another_owner_does() {
		let slab = Slab::default();
		let v = Arc::new(1u32);
		slab.set(5, Arc::downgrade(&v));
		assert_eq!(held(&slab, 5), Some(Arc::clone(&v)));
		assert_eq!(held(&slab, 6), None);
		drop(v);
		assert_eq!(held(&slab, 5), None);
	}

	#[test]
	fn clear_forgets_a_value_that_is_still_owned() {
		let slab = Slab::default();
		let (a, b) = (Arc::new(1u32), Arc::new(2u32));
		slab.set(3, Arc::downgrade(&a));
		slab.set(FIRST_CHUNK * 5, Arc::downgrade(&b));
		slab.clear(3);
		assert_eq!(held(&slab, 3), None);
		assert_eq!(held(&slab, FIRST_CHUNK * 5), Some(b));
		slab.clear_all();
		assert_eq!(held(&slab, FIRST_CHUNK * 5), None);
		drop(a);
	}
}
