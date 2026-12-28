//! Mutable per-request query deadline shared across a request's [`Context`](super::Context)
//! hierarchy and transport wall-clock guard.
//!
//! `ALTER SYSTEM QUERY_TIMEOUT` and `ALTER SYSTEM DROP QUERY_TIMEOUT` mutate the
//! global [`DynamicConfiguration`](surrealdb_cnf::dynamic::DynamicConfiguration)
//! **and** update the running request's [`QueryDeadline`], so statements (and
//! intra-statement blocks, loops, and transport wall-clock guards) in the same
//! request immediately observe the newly configured or cleared query timeout.

use std::fmt::{self, Debug};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use web_time::Instant;

use crate::kvs::DatastoreError;

/// Grace window added to [`QueryDeadline::expired_backstop`] while a cooperative
/// [`Executor`](crate::dbs::Executor) is actively running statements on a
/// deadline that `ALTER SYSTEM QUERY_TIMEOUT` set during the request. A deadline
/// the request started with gets no grace: the transport answers it at the
/// deadline, as a timeout of the whole request. The executor's own cooperative checks
/// (`ctx.done(true)`, `ctx.expired()`, `spawn_context_timeout`) fire right at `deadline`, roll back
/// the in-flight statement's transaction, record slow-log entries, and return
/// structured per-statement `QueryResult` errors. Giving the transport
/// wall-clock backstop this short grace window while an executor is active
/// prevents timer-wheel jitter from dropping the request future mid-rollback,
/// while still bounding non-yielding work if the executor fails to stop.
const EXECUTOR_BACKSTOP_GRACE: Duration = Duration::from_millis(100);

tokio::task_local! {
	/// The active request's [`QueryDeadline`], installed by HTTP and RPC
	/// transport wall-clock guards so [`Context::from_handles`](super::Context::from_handles)
	/// shares the exact same deadline handle with the transport bounding the
	/// request.
	static ACTIVE_QUERY_DEADLINE: Arc<QueryDeadline>;
}

/// Action executed when a [`QueryDeadline`] expires while a statement or
/// streaming watchdog is active.
enum ExpireAction {
	CancelToken(CancellationToken),
	Custom(Box<dyn FnOnce() + Send>),
}

impl ExpireAction {
	fn fire(self) {
		match self {
			Self::CancelToken(token) => token.cancel(),
			Self::Custom(callback) => callback(),
		}
	}
}

#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
struct AbortTask(common::rt::JoinHandle<()>);

#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
impl AbortTask {
	fn abort(self) {
		self.0.abort();
	}
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
struct AbortTask(CancellationToken);

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
impl AbortTask {
	fn abort(self) {
		self.0.cancel();
	}
}

enum WatcherState {
	/// Registered while the deadline was unarmed; spawned lazily if the
	/// request's query timeout is armed mid-execution.
	Pending(ExpireAction),
	/// Background task actively awaiting [`QueryDeadline::expired`].
	Spawned(AbortTask),
}

impl WatcherState {
	fn ensure_spawned(&mut self, qd: &Arc<QueryDeadline>) {
		// Temporarily swap only when transitioning `Pending` -> `Spawned`.
		if matches!(self, Self::Pending(_)) {
			let prev = std::mem::replace(
				self,
				Self::Pending(ExpireAction::CancelToken(CancellationToken::new())),
			);
			if let Self::Pending(action) = prev {
				*self = Self::Spawned(spawn_watcher(Arc::clone(qd), action));
			}
		}
	}
}

struct WatcherEntry {
	id: u64,
	state: WatcherState,
}

#[derive(Default)]
struct Inner {
	deadline: Option<(Instant, Duration)>,
	next_watcher_id: u64,
	/// Inline fast slot for the common single-statement case (zero heap allocation).
	inline_watcher: Option<WatcherEntry>,
	/// Overflow slots when nested or concurrent statements share a request context.
	extra_watchers: Vec<WatcherEntry>,
}

fn spawn_watcher(qd: Arc<QueryDeadline>, action: ExpireAction) -> AbortTask {
	#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
	{
		AbortTask(common::rt::spawn(async move {
			qd.expired().await;
			action.fire();
		}))
	}
	#[cfg(all(target_family = "wasm", target_os = "unknown"))]
	{
		let stop = CancellationToken::new();
		let stop_wait = stop.clone();
		common::rt::spawn_detached(async move {
			tokio::select! {
				_ = qd.expired() => action.fire(),
				_ = stop_wait.cancelled() => {}
			}
		});
		AbortTask(stop)
	}
}

/// Guard returned by [`QueryDeadline::watch_token`] and
/// [`QueryDeadline::on_expire`]. Dropping the guard unregisters the watcher and
/// aborts any spawned timer task.
pub struct ExpireGuard {
	deadline: Arc<QueryDeadline>,
	id: u64,
}

impl Drop for ExpireGuard {
	fn drop(&mut self) {
		let removed = {
			let mut inner = self.deadline.inner.lock();
			if inner.inline_watcher.as_ref().is_some_and(|w| w.id == self.id) {
				inner.inline_watcher.take()
			} else {
				inner
					.extra_watchers
					.iter()
					.position(|w| w.id == self.id)
					.map(|pos| inner.extra_watchers.swap_remove(pos))
			}
		};
		if let Some(WatcherEntry {
			state: WatcherState::Spawned(task),
			..
		}) = removed
		{
			task.abort();
		}
	}
}

/// Guard held by [`Executor`](crate::dbs::Executor) while cooperatively driving
/// statements under a [`QueryDeadline`]. While at least one guard is alive,
/// [`QueryDeadline::expired_backstop`] grants [`EXECUTOR_BACKSTOP_GRACE`] past
/// a deadline set during the request, so the executor can roll back its transaction and
/// return structured per-statement timeout errors before the outer transport
/// backstop drops the request future.
pub(crate) struct ExecutorGuard(Arc<QueryDeadline>);

impl Drop for ExecutorGuard {
	fn drop(&mut self) {
		if self.0.active_executors.fetch_sub(1, Ordering::AcqRel) == 1 && self.0.is_armed() {
			self.0.changed.notify_waiters();
		}
	}
}

/// Mutable request-scoped query-timeout deadline.
///
/// When unarmed (`QUERY_TIMEOUT` is `None`), [`Self::get`] performs a single
/// `Acquire` atomic load and returns `None` without locking or reading the
/// clock.
pub struct QueryDeadline {
	armed: AtomicBool,
	/// Whether [`Self::set`] has run, that is whether the deadline now in force
	/// was set during the request rather than inherited at its start.
	set_in_request: AtomicBool,
	active_executors: AtomicUsize,
	inner: Mutex<Inner>,
	changed: Notify,
}

impl Debug for QueryDeadline {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("QueryDeadline").field("deadline", &self.get()).finish()
	}
}

impl QueryDeadline {
	/// Create an unarmed [`QueryDeadline`].
	pub fn unarmed() -> Arc<Self> {
		Arc::new(Self {
			armed: AtomicBool::new(false),
			set_in_request: AtomicBool::new(false),
			active_executors: AtomicUsize::new(0),
			inner: Mutex::new(Inner::default()),
			changed: Notify::new(),
		})
	}

	/// Create a [`QueryDeadline`] from an optional timeout duration, returning
	/// [`DatastoreError::InvalidTimeout`] if `Instant::now() + duration`
	/// overflows.
	pub fn new(timeout: Option<Duration>) -> Result<Arc<Self>, DatastoreError> {
		let deadline = match timeout {
			Some(duration) => match Instant::now().checked_add(duration) {
				Some(at) => Some((at, duration)),
				None => return Err(DatastoreError::InvalidTimeout(duration.as_secs())),
			},
			None => None,
		};
		Ok(Arc::new(Self {
			armed: AtomicBool::new(deadline.is_some()),
			set_in_request: AtomicBool::new(false),
			active_executors: AtomicUsize::new(0),
			inner: Mutex::new(Inner {
				deadline,
				..Inner::default()
			}),
			changed: Notify::new(),
		}))
	}

	/// Create a [`QueryDeadline`] for a transport wall-clock guard from an
	/// optional timeout duration. If `Instant::now() + duration` overflows, the
	/// transport guard stays unarmed so `Context::from_handles` surfaces
	/// [`DatastoreError::InvalidTimeout`] on the normal error path.
	pub fn from_optional_timeout(timeout: Option<Duration>) -> Arc<Self> {
		let deadline =
			timeout.and_then(|duration| Instant::now().checked_add(duration).zip(Some(duration)));
		Arc::new(Self {
			armed: AtomicBool::new(deadline.is_some()),
			set_in_request: AtomicBool::new(false),
			active_executors: AtomicUsize::new(0),
			inner: Mutex::new(Inner {
				deadline,
				..Inner::default()
			}),
			changed: Notify::new(),
		})
	}

	/// Mark a cooperative [`Executor`](crate::dbs::Executor) as active on this
	/// deadline until the returned [`ExecutorGuard`] drops.
	pub(crate) fn enter_executor(self: &Arc<Self>) -> ExecutorGuard {
		self.active_executors.fetch_add(1, Ordering::AcqRel);
		ExecutorGuard(Arc::clone(self))
	}

	/// Return the task-local [`QueryDeadline`] if one is active on this task.
	pub fn current() -> Option<Arc<Self>> {
		ACTIVE_QUERY_DEADLINE.try_with(Arc::clone).ok()
	}

	/// Return the active task-local [`QueryDeadline`], or build a new one from
	/// `timeout` when none is scoped around this call.
	pub fn current_or_from_timeout(timeout: Option<Duration>) -> Arc<Self> {
		Self::current().unwrap_or_else(|| Self::from_optional_timeout(timeout))
	}

	/// Run `fut` with `deadline` installed as the task-local [`QueryDeadline`]
	/// so [`Context::from_handles`](super::Context::from_handles) adopts it.
	///
	/// The returned future holds `fut` in place, so it is not moved again when
	/// first polled.
	pub fn scope<F: Future>(deadline: Arc<Self>, fut: F) -> impl Future<Output = F::Output> {
		ACTIVE_QUERY_DEADLINE.scope(deadline, fut)
	}

	/// Fast check whether a deadline is currently armed.
	#[inline]
	pub fn is_armed(&self) -> bool {
		self.armed.load(Ordering::Acquire)
	}

	/// Read the currently armed `(deadline_instant, configured_duration)`, if
	/// any. Fast-paths via a single atomic load when unarmed.
	#[inline]
	pub fn get(&self) -> Option<(Instant, Duration)> {
		if !self.armed.load(Ordering::Acquire) {
			return None;
		}
		self.inner.lock().deadline
	}

	/// Update or clear the deadline on this running request.
	///
	/// Passing `Some(duration)` sets the deadline to `Instant::now() + duration`
	/// (measured from when `ALTER SYSTEM QUERY_TIMEOUT` executes) and spawns any
	/// pending statement/stream watchers. Passing `None` clears the deadline so
	/// subsequent work in this request is no longer bounded by `QUERY_TIMEOUT`.
	pub fn set(self: &Arc<Self>, timeout: Option<Duration>) -> Result<(), DatastoreError> {
		let next = match timeout {
			Some(duration) => match Instant::now().checked_add(duration) {
				Some(at) => Some((at, duration)),
				None => return Err(DatastoreError::InvalidTimeout(duration.as_secs())),
			},
			None => None,
		};
		{
			let mut inner = self.inner.lock();
			inner.deadline = next;
			self.set_in_request.store(true, Ordering::Release);
			self.armed.store(next.is_some(), Ordering::Release);
			if next.is_some() {
				if let Some(entry) = inner.inline_watcher.as_mut() {
					entry.state.ensure_spawned(self);
				}
				for entry in &mut inner.extra_watchers {
					entry.state.ensure_spawned(self);
				}
			}
		}
		self.changed.notify_waiters();
		Ok(())
	}

	/// Register `token` to be cancelled if this [`QueryDeadline`] expires while
	/// the returned [`ExpireGuard`] is alive. No task is spawned while the
	/// deadline remains unarmed.
	pub(crate) fn watch_token(self: &Arc<Self>, token: CancellationToken) -> ExpireGuard {
		self.register_watcher(ExpireAction::CancelToken(token))
	}

	/// Register `callback` to run if this [`QueryDeadline`] expires while the
	/// returned [`ExpireGuard`] is alive. No task is spawned while the deadline
	/// remains unarmed.
	pub fn on_expire<F>(self: &Arc<Self>, callback: F) -> ExpireGuard
	where
		F: FnOnce() + Send + 'static,
	{
		self.register_watcher(ExpireAction::Custom(Box::new(callback)))
	}

	fn register_watcher(self: &Arc<Self>, action: ExpireAction) -> ExpireGuard {
		let mut inner = self.inner.lock();
		let id = inner.next_watcher_id;
		inner.next_watcher_id = inner.next_watcher_id.wrapping_add(1);
		let state = if inner.deadline.is_some() {
			WatcherState::Spawned(spawn_watcher(Arc::clone(self), action))
		} else {
			WatcherState::Pending(action)
		};
		let entry = WatcherEntry {
			id,
			state,
		};
		if inner.inline_watcher.is_none() {
			inner.inline_watcher = Some(entry);
		} else {
			inner.extra_watchers.push(entry);
		}
		drop(inner);
		ExpireGuard {
			deadline: Arc::clone(self),
			id,
		}
	}

	/// Resolves with the configured timeout `Duration` once the current
	/// deadline has elapsed, dynamically re-arming or parking whenever
	/// [`Self::set`] updates or clears the deadline.
	pub async fn expired(&self) -> Duration {
		self.wait_until_expired(false).await
	}

	/// Wall-clock backstop used by HTTP and RPC transport guards. Fires right
	/// at the configured deadline when no [`Executor`](crate::dbs::Executor) is
	/// active or the deadline is the one the request started with, and grants
	/// [`EXECUTOR_BACKSTOP_GRACE`] while an executor is running on a deadline set
	/// during the request so cooperative statement rollback and per-statement
	/// timeout results complete cleanly before the transport drops the request.
	pub async fn expired_backstop(&self) -> Duration {
		self.wait_until_expired(true).await
	}

	async fn wait_until_expired(&self, backstop: bool) -> Duration {
		loop {
			let notified = self.changed.notified();
			tokio::pin!(notified);
			// Register interest before reading `inner.deadline` and
			// `active_executors` so a concurrent `set()` or `ExecutorGuard`
			// drop cannot miss waking us.
			notified.as_mut().enable();
			let current = self.inner.lock().deadline;
			match current {
				Some((deadline, duration)) => {
					let target = if backstop
						&& self.set_in_request.load(Ordering::Acquire)
						&& self.active_executors.load(Ordering::Acquire) > 0
					{
						deadline.checked_add(EXECUTOR_BACKSTOP_GRACE).unwrap_or(deadline)
					} else {
						deadline
					};
					let now = Instant::now();
					let remaining = target.saturating_duration_since(now);
					if remaining.is_zero() {
						return duration;
					}
					tokio::select! {
						_ = common::time::sleep(remaining) => {}
						_ = &mut notified => {}
					}
				}
				None => {
					notified.await;
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::AtomicUsize;

	use super::*;

	#[tokio::test]
	async fn unarmed_fast_path_and_arm_shorten_lengthen_disarm() {
		let qd = QueryDeadline::unarmed();
		assert!(!qd.is_armed());
		assert!(qd.get().is_none());

		// Arm with 40ms, then lengthen to 5s before 40ms elapses: `expired()`
		// must NOT fire at 40ms.
		qd.set(Some(Duration::from_millis(40))).expect("valid timeout");
		assert!(qd.is_armed());
		let qd_wait = Arc::clone(&qd);
		let waiter = tokio::spawn(async move { qd_wait.expired().await });
		tokio::time::sleep(Duration::from_millis(10)).await;
		qd.set(Some(Duration::from_secs(5))).expect("valid timeout");
		tokio::time::sleep(Duration::from_millis(60)).await;
		assert!(!waiter.is_finished(), "lengthening the deadline must postpone expiry");

		// Disarm (`ALTER SYSTEM DROP QUERY_TIMEOUT`), then re-arm with 20ms:
		// `expired()` resolves with the newly configured 20ms duration.
		qd.set(None).expect("disarm succeeds");
		assert!(!qd.is_armed());
		assert!(qd.get().is_none());
		tokio::time::sleep(Duration::from_millis(30)).await;
		assert!(!waiter.is_finished(), "disarmed deadline must park waiter");

		let rearm = Duration::from_millis(20);
		qd.set(Some(rearm)).expect("re-arm succeeds");
		let fired = tokio::time::timeout(Duration::from_secs(2), waiter)
			.await
			.expect("re-armed deadline must expire")
			.expect("task joins");
		assert_eq!(fired, rearm);
	}

	#[test]
	fn overflow_timeout_is_rejected_without_corrupting_existing_deadline() {
		assert!(matches!(
			QueryDeadline::new(Some(Duration::MAX)),
			Err(DatastoreError::InvalidTimeout(_))
		));

		let qd = QueryDeadline::new(Some(Duration::from_secs(10))).expect("valid timeout");
		let before = qd.get().expect("armed");
		assert!(matches!(qd.set(Some(Duration::MAX)), Err(DatastoreError::InvalidTimeout(_))));
		assert_eq!(qd.get(), Some(before), "failed set must leave previous deadline intact");
	}

	#[tokio::test]
	async fn watch_token_spawns_lazily_and_handles_multiple_concurrent_watchers() {
		let qd = QueryDeadline::unarmed();
		let t1 = CancellationToken::new();
		let t2 = CancellationToken::new();
		let t3 = CancellationToken::new();

		// Registered while unarmed: inline slot + extra_watchers overflow slot.
		let g1 = qd.watch_token(t1.clone());
		let g2 = qd.watch_token(t2.clone());
		let g3 = qd.watch_token(t3.clone());
		assert!(!t1.is_cancelled() && !t2.is_cancelled() && !t3.is_cancelled());

		// Dropping `g2` before arming unregisters `t2` cleanly.
		drop(g2);

		// Arming spawns the remaining pending watchers so `t1` and `t3` cancel.
		qd.set(Some(Duration::from_millis(20))).expect("arm succeeds");
		tokio::time::timeout(Duration::from_secs(2), async {
			t1.cancelled().await;
			t3.cancelled().await;
		})
		.await
		.expect("remaining watchers must cancel on expiry");
		assert!(!t2.is_cancelled(), "dropped guard's token must not be cancelled");
		drop((g1, g3));
	}

	#[tokio::test]
	async fn disarming_stops_armed_watcher_from_cancelling() {
		let qd = QueryDeadline::new(Some(Duration::from_millis(40))).expect("valid");
		let token = CancellationToken::new();
		let _guard = qd.watch_token(token.clone());

		tokio::time::sleep(Duration::from_millis(10)).await;
		qd.set(None).expect("disarm succeeds");
		tokio::time::sleep(Duration::from_millis(70)).await;
		assert!(!token.is_cancelled(), "disarmed watcher must not cancel token");
	}

	#[tokio::test]
	async fn backstop_grants_grace_only_while_executor_is_active() {
		let qd = QueryDeadline::new(Some(Duration::from_millis(20))).expect("valid");
		qd.set(Some(Duration::from_millis(20))).expect("valid");
		let exec_guard = qd.enter_executor();
		let hits = Arc::new(AtomicUsize::new(0));
		let hits_clone = Arc::clone(&hits);
		let _cb = qd.on_expire(move || {
			hits_clone.fetch_add(1, Ordering::SeqCst);
		});

		let qd_backstop = Arc::clone(&qd);
		let backstop = tokio::spawn(async move { qd_backstop.expired_backstop().await });

		// Wait until the cooperative deadline has definitely fired, while
		// `exec_guard` is still held: the backstop must still be waiting in its
		// grace window so the executor can finish rollback cleanly.
		qd.expired().await;
		tokio::task::yield_now().await;
		assert!(!backstop.is_finished(), "backstop must wait during executor grace window");

		// Once the executor finishes and drops its guard, an already-elapsed
		// deadline wakes the backstop immediately without waiting out the rest
		// of the grace window.
		drop(exec_guard);
		let dur = tokio::time::timeout(Duration::from_millis(50), backstop)
			.await
			.expect("backstop must wake immediately once executor guard drops")
			.expect("task joins");
		assert_eq!(dur, Duration::from_millis(20));
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(hits.load(Ordering::SeqCst), 1);
	}
}
