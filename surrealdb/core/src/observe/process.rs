//! Public process-level metrics snapshot.
//!
//! Thin wrapper over [`crate::sys`] so the observability layer can read CPU
//! and memory stats without the private module being exposed to every
//! consumer. Every field is aggregate, host-wide, and free of tenant
//! attribution.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

/// Instantaneous view of the current process resource usage.
///
/// Fields mirror the subset of [`crate::sys::Information`] that carries no
/// tenant attribution. That makes them safe to aggregate, not automatically
/// safe to publish anonymously: the memory figures together describe how close
/// an instance is to refusing queries, so the metrics layer withholds them from
/// unauthenticated callers.
#[derive(Copy, Clone, Debug, Default)]
pub struct ProcessSnapshot {
	/// Resident set size in bytes, as reported by `sysinfo`.
	pub memory_bytes: u64,
	/// Tracked bytes: reserved Rust-heap allocations plus every registered
	/// external memory reporter. This is the quantity
	/// `SURREAL_MEMORY_THRESHOLD` is compared against, and it is a lower bound
	/// on [`Self::memory_bytes`] — the gap is allocator overhead plus any
	/// memory neither term covers. Always `0` in builds without allocation
	/// tracking compiled in.
	pub memory_allocated_bytes: u64,
	/// Bytes the program requested, before the allocator rounded each request
	/// up to a size class. Always `0` in builds without allocation tracking
	/// compiled in.
	pub memory_requested_bytes: u64,
	/// Reserved Rust-heap bytes: the size classes the allocator rounded those
	/// requests up into. Subtracting [`Self::memory_requested_bytes`] from this
	/// gives internal fragmentation — note that
	/// [`Self::memory_allocated_bytes`] is the wrong term for that subtraction,
	/// because it also carries the external reporters. Always `0` in builds
	/// without allocation tracking compiled in.
	pub memory_reserved_bytes: u64,
	/// Process CPU usage as a percentage. May exceed 100% on multi-core
	/// hosts because `sysinfo` sums across cores.
	pub cpu_percent: f32,
}

/// Atomic backing store for the synchronous [`ProcessSnapshot`] cache.
///
/// Extracted into a value type (mirroring [`RefreshClaim::on`]) so the
/// process-wide [`SYNC_SNAPSHOT`] has zero allocation or locking overhead in
/// production while unit tests can exercise cold-start and async refresh
/// publication against an isolated cache free of contention from datastores
/// running elsewhere in the test binary.
struct SyncSnapshotCache {
	memory_bytes: AtomicU64,
	memory_allocated_bytes: AtomicU64,
	memory_requested_bytes: AtomicU64,
	memory_reserved_bytes: AtomicU64,
	cpu_percent_bits: AtomicU32,
}

impl SyncSnapshotCache {
	const fn new() -> Self {
		Self {
			memory_bytes: AtomicU64::new(0),
			memory_allocated_bytes: AtomicU64::new(0),
			memory_requested_bytes: AtomicU64::new(0),
			memory_reserved_bytes: AtomicU64::new(0),
			cpu_percent_bits: AtomicU32::new(0),
		}
	}

	fn load(&self) -> ProcessSnapshot {
		ProcessSnapshot {
			memory_bytes: self.memory_bytes.load(Ordering::Relaxed),
			memory_allocated_bytes: self.memory_allocated_bytes.load(Ordering::Relaxed),
			memory_requested_bytes: self.memory_requested_bytes.load(Ordering::Relaxed),
			memory_reserved_bytes: self.memory_reserved_bytes.load(Ordering::Relaxed),
			cpu_percent: f32::from_bits(self.cpu_percent_bits.load(Ordering::Relaxed)),
		}
	}

	fn store(&self, snapshot: ProcessSnapshot) {
		self.memory_bytes.store(snapshot.memory_bytes, Ordering::Relaxed);
		self.memory_allocated_bytes.store(snapshot.memory_allocated_bytes, Ordering::Relaxed);
		self.memory_requested_bytes.store(snapshot.memory_requested_bytes, Ordering::Relaxed);
		self.memory_reserved_bytes.store(snapshot.memory_reserved_bytes, Ordering::Relaxed);
		self.cpu_percent_bits.store(snapshot.cpu_percent.to_bits(), Ordering::Relaxed);
	}
}

/// Process-wide cached snapshot updated by [`refresh_process_snapshot`].
/// Read synchronously by [`process_snapshot`] from any context (including
/// OpenTelemetry observable-gauge callbacks, which are not async).
static SYNC_SNAPSHOT: SyncSnapshotCache = SyncSnapshotCache::new();

/// Read the cached process snapshot without awaiting a refresh.
///
/// Returns the values most recently observed by [`refresh_process_snapshot`],
/// or the all-zero default before the first refresh has completed.
pub fn process_snapshot() -> ProcessSnapshot {
	SYNC_SNAPSHOT.load()
}

/// Refresh the cached system information, update the synchronous cache, and
/// return a fresh [`ProcessSnapshot`].
///
/// Uses the same underlying [`crate::sys`] cache that the INFO statement
/// reads from, so repeated callers share the refresh cost. Updates the
/// process-wide synchronous cache so [`process_snapshot`] returns the same
/// values without needing an async context.
pub async fn refresh_process_snapshot() -> ProcessSnapshot {
	refresh_process_snapshot_into(&SYNC_SNAPSHOT).await
}

async fn refresh_process_snapshot_into(cache: &SyncSnapshotCache) -> ProcessSnapshot {
	crate::sys::refresh().await;
	let info = crate::sys::INFORMATION.lock().await;
	let snapshot = ProcessSnapshot {
		memory_bytes: info.memory_usage,
		memory_allocated_bytes: info.memory_allocated as u64,
		memory_requested_bytes: info.memory_requested as u64,
		memory_reserved_bytes: info.memory_reserved as u64,
		cpu_percent: info.cpu_usage,
	};
	cache.store(snapshot);
	snapshot
}

/// Whether some holder currently has the process-wide refresh claim.
static PROCESS_REFRESH_CLAIMED: AtomicBool = AtomicBool::new(false);

/// One holder's claim on refreshing the process snapshot on a schedule.
///
/// [`refresh_process_snapshot`] reads a single `sysinfo` handle per process and
/// `sysinfo` derives CPU percentage as a delta since that handle's previous
/// refresh, so the reading is only meaningful when one scheduler owns the
/// cadence. Every datastore schedules the refresh — the datastore that has this
/// claim performs it and the rest skip — which is what keeps the reading
/// independent of how many datastores a process builds.
///
/// The claim is sticky: a holder that has taken it keeps it across passes, so
/// the delta window stays one refresh interval rather than alternating between
/// holders. It is released when the last clone of a holder is dropped, so it
/// passes to another datastore when the owning task ends — including when that
/// task is dropped rather than returning.
#[derive(Clone)]
pub(crate) struct RefreshClaim(Arc<Holder>);

struct Holder {
	/// The claim being competed for; process-wide in production.
	slot: &'static AtomicBool,
	/// Whether this holder is the one that took `slot`. Read and written only
	/// by the task that owns the holder, so it carries no ordering of its own —
	/// the claim itself is published through `slot`.
	held: AtomicBool,
}

impl Drop for Holder {
	fn drop(&mut self) {
		if *self.held.get_mut() {
			self.slot.store(false, Ordering::Release);
		}
	}
}

impl RefreshClaim {
	/// A holder competing for the process-wide claim, not yet holding it.
	pub(crate) fn process() -> Self {
		Self::on(&PROCESS_REFRESH_CLAIMED)
	}

	/// A holder competing for `slot`, not yet holding it. Tests compete for a
	/// slot of their own rather than the process-wide one, which every
	/// datastore built anywhere in a test binary contends for.
	pub(crate) fn on(slot: &'static AtomicBool) -> Self {
		Self(Arc::new(Holder {
			slot,
			held: AtomicBool::new(false),
		}))
	}

	/// Whether this holder may refresh, taking the claim when it is free.
	///
	/// Call it on every pass: a holder that is refused now takes over once the
	/// current holder is dropped, so the refresh does not stop with whichever
	/// datastore happened to start first.
	pub(crate) fn take(&self) -> bool {
		if self.0.held.load(Ordering::Relaxed) {
			return true;
		}
		let taken =
			self.0.slot.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok();
		if taken {
			self.0.held.store(true, Ordering::Relaxed);
		}
		taken
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The claim admits one holder at a time, keeps it across passes, and hands
	/// it on once that holder is gone.
	///
	/// Competes for a slot of its own rather than the process-wide one, which
	/// every datastore built anywhere in this test binary is also competing for.
	#[test]
	fn claim_admits_one_holder_and_hands_over_on_drop() {
		static SLOT: AtomicBool = AtomicBool::new(false);
		let first = RefreshClaim::on(&SLOT);
		let second = RefreshClaim::on(&SLOT);

		assert!(first.take(), "an unclaimed slot must admit the first holder");
		assert!(!second.take(), "a second holder must be refused while the first holds the claim");
		assert!(first.take(), "the holder keeps its claim across passes");

		// A clone is the same holder, so the claim survives until the last one
		// is dropped — the scheduler hands a clone to every pass.
		let clone = first.clone();
		drop(first);
		assert!(!second.take(), "the claim must outlive a clone of its holder");

		drop(clone);
		assert!(second.take(), "the claim must pass on once its holder is gone");
	}

	#[tokio::test]
	async fn refresh_populates_sync_snapshot_cache() {
		// Exercise an isolated cache rather than the process-wide `SYNC_SNAPSHOT`,
		// which concurrent datastores and `SystemMetricsRefresh` schedulers in the
		// test binary (some running on 5–10 ms intervals) overwrite continuously.
		// A dedicated cache lets us deterministically verify both the cold
		// all-zero default and exact field-for-field publication across an async
		// refresh with zero sensitivity to concurrent heap churn or refreshes.
		let cache = SyncSnapshotCache::new();
		let cold = cache.load();
		assert_eq!(cold.memory_bytes, 0, "cold cache must report zero RSS");
		assert_eq!(cold.memory_allocated_bytes, 0, "cold cache must report zero tracked bytes");
		assert_eq!(cold.memory_requested_bytes, 0, "cold cache must report zero requested bytes");
		assert_eq!(cold.memory_reserved_bytes, 0, "cold cache must report zero reserved bytes");
		assert_eq!(
			cold.cpu_percent.to_bits(),
			0.0_f32.to_bits(),
			"cold cache must report zero CPU percentage",
		);

		// One refresh cycle must populate the cache from cold and publish the
		// exact snapshot returned by the async refresh. This is what the OTel
		// observable-gauge callbacks read on the OTLP push path without an async
		// context of their own.
		let refreshed = refresh_process_snapshot_into(&cache).await;
		#[cfg(not(target_family = "wasm"))]
		assert!(refreshed.memory_bytes > 0, "sysinfo failed to read RSS");
		assert!(
			refreshed.cpu_percent.is_finite() && refreshed.cpu_percent >= 0.0,
			"cpu_percent must be finite and non-negative, got {}",
			refreshed.cpu_percent,
		);
		let after = cache.load();
		assert_eq!(
			after.memory_bytes, refreshed.memory_bytes,
			"sync cache did not pick up the async refresh RSS figure",
		);
		assert_eq!(
			after.memory_allocated_bytes, refreshed.memory_allocated_bytes,
			"sync cache did not pick up the tracked-memory figure",
		);
		assert_eq!(
			after.memory_requested_bytes, refreshed.memory_requested_bytes,
			"sync cache did not pick up the requested-memory figure",
		);
		assert_eq!(
			after.memory_reserved_bytes, refreshed.memory_reserved_bytes,
			"sync cache did not pick up the reserved-memory figure",
		);
		assert_eq!(
			after.cpu_percent.to_bits(),
			refreshed.cpu_percent.to_bits(),
			"sync cache did not pick up the CPU percentage figure",
		);

		// Seed every slot with a distinct non-zero sentinel before refreshing
		// again. In builds without `allocation-tracking` the three tracked-memory
		// figures are legitimately zero (and `cpu_percent` can be `0.0` on an idle
		// host), so comparing against a zero-initialised cache alone would miss a
		// dropped store or cross-wired atomic for any of those fields.
		let seeded = ProcessSnapshot {
			memory_bytes: u64::MAX - 1,
			memory_allocated_bytes: u64::MAX - 2,
			memory_requested_bytes: u64::MAX - 3,
			memory_reserved_bytes: u64::MAX - 4,
			cpu_percent: f32::MAX,
		};
		cache.store(seeded);
		let loaded_seed = cache.load();
		assert_eq!(loaded_seed.memory_bytes, seeded.memory_bytes);
		assert_eq!(loaded_seed.memory_allocated_bytes, seeded.memory_allocated_bytes);
		assert_eq!(loaded_seed.memory_requested_bytes, seeded.memory_requested_bytes);
		assert_eq!(loaded_seed.memory_reserved_bytes, seeded.memory_reserved_bytes);
		assert_eq!(loaded_seed.cpu_percent.to_bits(), seeded.cpu_percent.to_bits());

		let overwritten = refresh_process_snapshot_into(&cache).await;
		let after_overwrite = cache.load();
		assert_eq!(after_overwrite.memory_bytes, overwritten.memory_bytes);
		assert_eq!(after_overwrite.memory_allocated_bytes, overwritten.memory_allocated_bytes);
		assert_eq!(after_overwrite.memory_requested_bytes, overwritten.memory_requested_bytes);
		assert_eq!(after_overwrite.memory_reserved_bytes, overwritten.memory_reserved_bytes);
		assert_eq!(after_overwrite.cpu_percent.to_bits(), overwritten.cpu_percent.to_bits());

		// Also verify the public entry points wire to `SYNC_SNAPSHOT`, asserting
		// only invariants that hold even if another test thread refreshes
		// `SYNC_SNAPSHOT` between the two calls.
		let public_refreshed = refresh_process_snapshot().await;
		let public_cached = process_snapshot();
		#[cfg(not(target_family = "wasm"))]
		{
			assert!(public_refreshed.memory_bytes > 0, "sysinfo failed to read RSS");
			assert!(
				public_cached.memory_bytes > 0,
				"process_snapshot() must observe a populated global cache after refresh",
			);
		}
		assert!(
			public_cached.cpu_percent.is_finite() && public_cached.cpu_percent >= 0.0,
			"process_snapshot() returned invalid cpu_percent: {}",
			public_cached.cpu_percent,
		);
	}
}
