use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

/// External cancellation handle plumbed from connection-owning layers
/// (e.g. the WebSocket RPC server) into the executor's [`super::Context`].
///
/// Cancellation has two views:
///
/// * `flag` — a hot-path `AtomicBool` checked by [`super::Context::done`] at every executor yield
///   (statement boundaries, iterator hot loops, HNSW/DiskANN search). Reading this is
///   single-digit-nanoseconds.
/// * `token` — a `tokio_util::sync::CancellationToken` suitable for `select!`-based races. Lets
///   points that bare-await on an external timer (e.g. `SLEEP`) be interrupted instead of running
///   to completion.
///
/// Both views are tripped together by [`Self::trip`] (or [`Self::trip_timeout`]
/// when the stop was triggered by a wall-clock query timeout) so
/// executor-driven code and bare-await code converge on the same stop decision
/// and reason. Callers who only need *one* view can still use it independently
/// — e.g. the engine layer holds the token on its own
/// [`crate::exec::context::ExecutionContext`] for `select!` use.
#[derive(Clone, Debug)]
pub struct CancelHandle {
	flag: Arc<AtomicBool>,
	timed_out: Arc<OnceLock<Option<Duration>>>,
	token: CancellationToken,
}

impl Default for CancelHandle {
	fn default() -> Self {
		Self::new()
	}
}

impl CancelHandle {
	/// Construct a fresh, untripped handle.
	pub fn new() -> Self {
		Self {
			flag: Arc::new(AtomicBool::new(false)),
			timed_out: Arc::new(OnceLock::new()),
			token: CancellationToken::new(),
		}
	}

	/// The `AtomicBool` view, suitable for installing on a
	/// [`super::Context`] via [`super::Context::set_cancellation`].
	pub fn flag(&self) -> Arc<AtomicBool> {
		Arc::clone(&self.flag)
	}

	/// Shared timeout cell installed alongside [`Self::flag`] by
	/// [`super::Context::set_cancellation`] so [`super::Context::done`] can
	/// distinguish a wall-clock timeout from a client cancellation.
	pub(crate) fn timed_out_cell(&self) -> Arc<OnceLock<Option<Duration>>> {
		Arc::clone(&self.timed_out)
	}

	/// The `CancellationToken` view, suitable for `select!`-based races
	/// against external timers. Child tokens (via
	/// [`CancellationToken::child_token`]) inherit cancellation, so the
	/// executor's per-query token can be derived from this without losing
	/// the connection-level cancel signal.
	pub fn token(&self) -> CancellationToken {
		self.token.clone()
	}

	/// Returns `true` once [`Self::trip`] or [`Self::trip_timeout`] has been
	/// called.
	///
	/// Both views are checked: the flag covers the executor's hot path,
	/// the token covers the (rarer) case where only the token was tripped
	/// by something other than `trip` itself.
	pub fn is_cancelled(&self) -> bool {
		self.flag.load(Ordering::Relaxed) || self.token.is_cancelled()
	}

	/// Returns the timeout duration if this handle was first tripped via
	/// [`Self::trip_timeout`], or `None` if untripped or tripped via
	/// [`Self::trip`].
	pub fn timeout(&self) -> Option<Duration> {
		self.timed_out.get().copied().flatten()
	}

	/// Trip both views in lockstep as a client/caller cancellation. Idempotent;
	/// the first trip (`trip` vs `trip_timeout`) fixes the recorded reason.
	pub fn trip(&self) {
		let _ = self.timed_out.set(None);
		self.flag.store(true, Ordering::Release);
		self.token.cancel();
	}

	/// Trip both views in lockstep because a wall-clock query timeout of
	/// `duration` elapsed. Idempotent; the first trip (`trip` vs
	/// `trip_timeout`) fixes the recorded reason.
	pub fn trip_timeout(&self, duration: Duration) {
		let _ = self.timed_out.set(Some(duration));
		self.flag.store(true, Ordering::Release);
		self.token.cancel();
	}

	/// Trip `self`, preserving `other`'s timeout duration when `other` was
	/// tripped via [`Self::trip_timeout`].
	pub fn trip_from(&self, other: Option<&Self>) {
		if let Some(duration) = other.and_then(Self::timeout) {
			self.trip_timeout(duration);
		} else {
			self.trip();
		}
	}

	/// Await cancellation. Convenience over `self.token().cancelled()`.
	pub async fn cancelled(&self) {
		self.token.cancelled().await
	}
}
