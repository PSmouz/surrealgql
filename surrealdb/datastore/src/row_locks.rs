//! In-process pessimistic row-lock manager with shared/exclusive lock modes, `NOWAIT`,
//! `SKIP LOCKED`, lock wait timeouts, and wait-for-graph deadlock detection.
//!
//! Stored inside [`crate::triggers::CommitTriggers`] so it adds zero bytes to
//! [`crate::tx::Transaction`] and [`crate::factory::TransactionFactory`]. Transactions that never
//! acquire a row lock pay a single relaxed atomic load on commit, cancel, and drop.
//!
//! # Scope
//!
//! The lock table lives in the memory of one datastore, so a lock binds only what consults it:
//! locking reads (`SELECT ... FOR UPDATE` / `FOR SHARE`) and SQL-wire `UPDATE` / `DELETE`
//! statements run on the same node. A SurrealQL or RPC write, and any write made on another node
//! of a cluster sharing the store, neither waits for a lock nor is refused by one. What a locking
//! read guarantees beyond that node is enforced at commit, by the callers: they read the locked
//! row with a conflict-registering read ([`crate::tx::Transaction::getu_key_raw`]), so a write to
//! the row committed by another transaction after the lock was taken fails one of the two at
//! commit. A `FOR SHARE` read registers it only where locked reads do not conflict with one
//! another ([`crate::tx::Transaction::shared_locked_reads`]), so that two shared holders never
//! fail each other.
//!
//! # Waiting
//!
//! [`RowLockManager::acquire`] and [`RowLockManager::wait_if_locked`] wait until the lock is
//! released or their timeout runs out. They are cancel-safe: dropping either future at an await
//! point leaves no wait registered (`WaitGuard`) and acquires nothing. A caller races them against
//! its statement's cancellation and deadline, so a waiter never outlives its statement.
//!
//! # Savepoints
//!
//! A transaction's locks are released together when it ends. A caller that follows PostgreSQL
//! savepoint semantics may also release the locks taken after a point inside the transaction:
//! [`RowLockManager::mark`] returns a position, and [`RowLockManager::release_since`] releases each
//! lock first taken at or after it and turns back to `Shared` each `Shared` lock raised to
//! `Exclusive` at or after it. Locks held before the position are kept. Other callers, such as the
//! MySQL wire (where InnoDB keeps row locks across `ROLLBACK TO SAVEPOINT`), do not call it, and
//! their locks last until the transaction ends.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

use crate::error::DatastoreError;

/// Lock strength for a pessimistic row lock, ordered from weakest to strongest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RowLockMode {
	/// Compatible with other `Shared` holders; blocks `Exclusive` (`FOR SHARE`, `FOR KEY SHARE`,
	/// `LOCK IN SHARE MODE`).
	Shared,
	/// Incompatible with every other transaction's `Shared` or `Exclusive` lock (`FOR UPDATE`,
	/// `FOR NO KEY UPDATE`, `UPDATE`, `DELETE`).
	Exclusive,
}

/// Behavior when a requested row lock conflicts with another transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLockWait {
	/// Block until the lock becomes available or the optional timeout elapses.
	Wait(Option<Duration>),
	/// Fail immediately with [`DatastoreError::LockNotAvailable`] (`NOWAIT`).
	NoWait,
	/// Skip the locked row without blocking (`SKIP LOCKED`).
	SkipLocked,
}

/// Active statement-level pessimistic row-locking policy carried on `Options`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowLockSpec {
	/// Lock strength for a row of any table of the statement: that of the strongest locking
	/// clause without an `OF` list, or `None` when every clause names its tables, so a table no
	/// clause names is read without a lock.
	pub mode: Option<RowLockMode>,
	/// Wait policy (`Wait`, `NoWait`, or `SkipLocked`) for `SELECT ... FOR UPDATE / FOR SHARE`.
	pub wait: RowLockWait,
	/// The stored tables `OF` lists name, each with the strength of a clause naming it. A table
	/// named by several clauses is locked with the strongest of them.
	pub tables: Vec<(String, RowLockMode)>,
	/// Lock wait timeout applied to write-path (`UPDATE`/`DELETE`) row locks.
	pub write_timeout: Option<Duration>,
}

impl RowLockSpec {
	/// The strength a locking read takes on a row of the stored table `table`, the strongest of
	/// [`Self::mode`] and the strengths of the clauses naming it, or `None` when the statement
	/// does not lock that table's rows.
	pub fn mode_for(&self, table: &str) -> Option<RowLockMode> {
		self.tables
			.iter()
			.filter(|(t, _)| t.eq_ignore_ascii_case(table))
			.map(|(_, mode)| *mode)
			.chain(self.mode)
			.max()
	}
}

/// Result of attempting to acquire a pessimistic row lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLockOutcome {
	/// The transaction now holds the requested lock.
	Acquired {
		/// Whether the caller waited for another transaction to release a conflicting lock.
		waited: bool,
		/// What this call changed in the transaction's hold on the key, or `None` when the
		/// transaction already held the key at the requested strength or stronger.
		change: Option<RowLockChange>,
	},
	/// Under [`RowLockWait::SkipLocked`], another transaction held a conflicting lock so the row
	/// should be skipped.
	Skipped,
}

/// How an acquisition changed a transaction's hold on one key. A caller that took the lock on a
/// row it then does not keep gives the change back with
/// [`crate::tx::Transaction::restore_row_lock`], leaving the hold as it was before the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLockChange {
	/// The transaction held no lock on the key, and now holds it.
	New,
	/// The transaction held the key `Shared`, and now holds it `Exclusive`.
	Upgraded,
}

struct LockEntry {
	exclusive: Option<u64>,
	shared: HashSet<u64>,
	notify: Arc<Notify>,
	waiters: usize,
}

impl LockEntry {
	fn new() -> Self {
		Self {
			exclusive: None,
			shared: HashSet::new(),
			notify: Arc::new(Notify::new()),
			waiters: 0,
		}
	}

	fn is_empty(&self) -> bool {
		self.exclusive.is_none() && self.shared.is_empty() && self.waiters == 0
	}
}

/// When a transaction took its lock on one key, as positions of [`RowLockState::clock`].
#[derive(Clone, Copy)]
struct HeldSince {
	/// When the transaction first held the key in any mode.
	held: u64,
	/// When the transaction raised its hold to `Exclusive`, if it holds it so.
	exclusive: Option<u64>,
}

#[derive(Default)]
struct RowLockState {
	locks: HashMap<Vec<u8>, LockEntry>,
	/// The keys each transaction holds, with when it took each.
	tx_keys: HashMap<u64, HashMap<Vec<u8>, HeldSince>>,
	/// The next position to stamp on a new hold or an upgrade; a [`RowLockManager::mark`] is the
	/// value at that time, so a stamp is at or after a mark exactly when it was taken later.
	clock: u64,
	/// Directed wait-for graph: each waiting transaction, with the key it waits on, the
	/// strength it waits for and the transactions holding that key against it.
	waiting_on: HashMap<u64, Waiting>,
}

/// What one transaction waits for: `key` at `mode`, which `blockers` hold against it. An edge
/// is removed once the holder no longer holds the key against that strength, so the graph
/// never shows a wait a release ended.
struct Waiting {
	key: Vec<u8>,
	mode: RowLockMode,
	blockers: HashSet<u64>,
}

/// Remove `holder` from the blockers of the transactions waiting on `key` that it no longer
/// holds the key against: every one when it has released the key, the ones waiting for `Shared`
/// when it holds the key `Shared` now.
fn unblock_waiters(
	waiting_on: &mut HashMap<u64, Waiting>,
	holder: u64,
	key: &[u8],
	still_shared: bool,
) {
	for waiting in waiting_on.values_mut() {
		if waiting.key == key && !(still_shared && waiting.mode == RowLockMode::Exclusive) {
			waiting.blockers.remove(&holder);
		}
	}
}

enum TryResult {
	Acquired {
		change: Option<RowLockChange>,
	},
	Blocked {
		blockers: HashSet<u64>,
		notify: Arc<Notify>,
	},
}

/// Per-datastore pessimistic row-lock table with wait-for-graph deadlock detection.
#[derive(Default)]
pub(crate) struct RowLockManager {
	state: Mutex<RowLockState>,
	/// Fast-path count of transactions currently holding or waiting on any row lock so
	/// transactions that never touched row locks skip acquiring the mutex on close.
	active_entries: AtomicUsize,
}

impl RowLockManager {
	/// Acquire a pessimistic row lock on `key` for transaction `tx_id`.
	pub(crate) async fn acquire(
		&self,
		tx_id: u64,
		key: Vec<u8>,
		mode: RowLockMode,
		wait: RowLockWait,
	) -> Result<RowLockOutcome, DatastoreError> {
		let deadline = match wait {
			RowLockWait::Wait(Some(dur)) => Some(Instant::now() + dur),
			RowLockWait::Wait(None) | RowLockWait::NoWait | RowLockWait::SkipLocked => None,
		};
		let mut waited = false;

		loop {
			let (notify, mut wait_guard) = {
				let mut state = self.state.lock();
				match try_lock_locked(&mut state, tx_id, &key, mode) {
					TryResult::Acquired {
						change,
					} => {
						state.waiting_on.remove(&tx_id);
						self.active_entries
							.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
						return Ok(RowLockOutcome::Acquired {
							waited,
							change,
						});
					}
					TryResult::Blocked {
						blockers,
						notify,
					} => match wait {
						RowLockWait::NoWait => {
							return Err(DatastoreError::LockNotAvailable);
						}
						RowLockWait::SkipLocked => {
							return Ok(RowLockOutcome::Skipped);
						}
						RowLockWait::Wait(_) => {
							if has_cycle(&state.waiting_on, tx_id, &blockers) {
								return Err(DatastoreError::DeadlockDetected);
							}
							state.waiting_on.insert(
								tx_id,
								Waiting {
									key: key.clone(),
									mode,
									blockers,
								},
							);
							if let Some(entry) = state.locks.get_mut(&key) {
								entry.waiters += 1;
							}
							self.active_entries.store(
								state.tx_keys.len() + state.waiting_on.len(),
								Ordering::Relaxed,
							);
							(
								notify,
								WaitGuard {
									manager: self,
									tx_id,
									key: key.clone(),
									armed: true,
								},
							)
						}
					},
				}
			};

			// Register wakeup interest BEFORE checking whether a release raced between dropping the
			// mutex and polling `notified`.
			let notified = notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();

			// Re-check once after arming `notified` so no release between the mutex drop and
			// `enable()` can ever be missed.
			let ready_now = {
				let state = self.state.lock();
				can_acquire_locked(&state, tx_id, &key, mode)
			};
			if !ready_now {
				if let Some(dl) = deadline {
					if timeout_at(dl, notified).await.is_err() {
						drop(wait_guard);
						return Err(DatastoreError::LockWaitTimeout);
					}
				} else {
					notified.await;
				}
			}

			wait_guard.disarm_and_clean();
			waited = true;
		}
	}

	/// Wait until no other transaction holds a pessimistic lock (`Shared` or `Exclusive`) on `key`,
	/// without registering a new lock entry for `tx_id`.
	///
	/// Used by SQL write statements (`UPDATE` / `DELETE`) so they honor active `FOR UPDATE` /
	/// `FOR SHARE` row locks (including deadlock detection and lock wait timeouts) while preserving
	/// SurrealDB's optimistic MVCC write-write conflict semantics when no explicit row lock is
	/// held. Returns `Ok(true)` if the caller waited for another transaction, or `Ok(false)`
	/// otherwise.
	pub(crate) async fn wait_if_locked(
		&self,
		tx_id: u64,
		key: &[u8],
		timeout: Option<Duration>,
	) -> Result<bool, DatastoreError> {
		if self.active_entries.load(Ordering::Relaxed) == 0 {
			return Ok(false);
		}
		let deadline = timeout.map(|dur| Instant::now() + dur);
		let mut waited = false;

		loop {
			let (notify, mut wait_guard) = {
				let mut state = self.state.lock();
				let (blockers, notify) = {
					let Some(entry) = state.locks.get(key) else {
						state.waiting_on.remove(&tx_id);
						self.active_entries
							.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
						return Ok(waited);
					};
					let mut blockers = HashSet::new();
					if let Some(ex) = entry.exclusive
						&& ex != tx_id
					{
						blockers.insert(ex);
					}
					for &sh in &entry.shared {
						if sh != tx_id {
							blockers.insert(sh);
						}
					}
					if blockers.is_empty() {
						state.waiting_on.remove(&tx_id);
						self.active_entries
							.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
						return Ok(waited);
					}
					(blockers, Arc::clone(&entry.notify))
				};
				if has_cycle(&state.waiting_on, tx_id, &blockers) {
					return Err(DatastoreError::DeadlockDetected);
				}
				// Any other holder blocks this wait, as an `Exclusive` request would be blocked.
				state.waiting_on.insert(
					tx_id,
					Waiting {
						key: key.to_vec(),
						mode: RowLockMode::Exclusive,
						blockers,
					},
				);
				if let Some(entry) = state.locks.get_mut(key) {
					entry.waiters += 1;
				}
				self.active_entries
					.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
				(
					notify,
					WaitGuard {
						manager: self,
						tx_id,
						key: key.to_vec(),
						armed: true,
					},
				)
			};

			let notified = notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();

			let ready_now = {
				let state = self.state.lock();
				can_acquire_locked(&state, tx_id, key, RowLockMode::Exclusive)
			};
			if !ready_now {
				if let Some(dl) = deadline {
					if timeout_at(dl, notified).await.is_err() {
						drop(wait_guard);
						return Err(DatastoreError::LockWaitTimeout);
					}
				} else {
					notified.await;
				}
			}

			wait_guard.disarm_and_clean();
			waited = true;
		}
	}

	/// Release a single lock held by `tx_id` on `key` (used when `SKIP LOCKED` locks a candidate
	/// row that is subsequently discarded by a `WHERE` filter).
	pub(crate) fn release_single(&self, tx_id: u64, key: &[u8]) {
		if self.active_entries.load(Ordering::Relaxed) == 0 {
			return;
		}
		let mut state = self.state.lock();
		let mut notify_target = None;
		if let Some(entry) = state.locks.get_mut(key) {
			let mut changed = false;
			if entry.exclusive == Some(tx_id) {
				entry.exclusive = None;
				changed = true;
			}
			if entry.shared.remove(&tx_id) {
				changed = true;
			}
			if changed {
				notify_target = Some(Arc::clone(&entry.notify));
			}
			if entry.is_empty() {
				state.locks.remove(key);
			}
		}
		if notify_target.is_some() {
			unblock_waiters(&mut state.waiting_on, tx_id, key, false);
		}
		if let Some(keys) = state.tx_keys.get_mut(&tx_id) {
			keys.remove(key);
			if keys.is_empty() {
				state.tx_keys.remove(&tx_id);
			}
		}
		self.active_entries.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
		drop(state);
		if let Some(n) = notify_target {
			n.notify_waiters();
		}
	}

	/// Turn `tx_id`'s `Exclusive` lock on `key` back to `Shared` (used when `SKIP LOCKED` or a
	/// lookup by key raises a `Shared` lock the transaction holds on a candidate row that is
	/// subsequently discarded). Does nothing unless `tx_id` holds `key` `Exclusive`.
	///
	/// The key stays held from when the transaction first locked it, so a
	/// [`Self::release_since`] to a mark taken after the `Shared` lock keeps it. Wakes the key's
	/// waiters: one waiting for `Shared` may now take it, and one waiting for `Exclusive` still
	/// waits on `tx_id`.
	pub(crate) fn downgrade_single(&self, tx_id: u64, key: &[u8]) {
		if self.active_entries.load(Ordering::Relaxed) == 0 {
			return;
		}
		let notify = {
			let mut state = self.state.lock();
			let RowLockState {
				locks,
				tx_keys,
				waiting_on,
				..
			} = &mut *state;
			let Some(entry) = locks.get_mut(key) else {
				return;
			};
			if entry.exclusive != Some(tx_id) {
				return;
			}
			entry.exclusive = None;
			entry.shared.insert(tx_id);
			if let Some(since) = tx_keys.get_mut(&tx_id).and_then(|keys| keys.get_mut(key)) {
				since.exclusive = None;
			}
			unblock_waiters(waiting_on, tx_id, key, true);
			Arc::clone(&entry.notify)
		};
		notify.notify_waiters();
	}

	/// The current position of the lock clock, to give to [`Self::release_since`] later.
	pub(crate) fn mark(&self) -> u64 {
		self.state.lock().clock
	}

	/// Undo the row locks `tx_id` took at or after `mark`: release a key it first held then, and
	/// turn back to `Shared` a key it held `Shared` before and raised to `Exclusive` then. Wakes
	/// the waiters of every key that changed.
	pub(crate) fn release_since(&self, tx_id: u64, mark: u64) {
		if self.active_entries.load(Ordering::Relaxed) == 0 {
			return;
		}
		let mut to_notify = Vec::new();
		{
			let mut state = self.state.lock();
			let RowLockState {
				locks,
				tx_keys,
				waiting_on,
				..
			} = &mut *state;
			let Some(keys) = tx_keys.get_mut(&tx_id) else {
				return;
			};
			keys.retain(|key, since| {
				let release = since.held >= mark;
				let downgrade = !release && since.exclusive.is_some_and(|at| at >= mark);
				if !release && !downgrade {
					return true;
				}
				if let Some(entry) = locks.get_mut(key) {
					if entry.exclusive == Some(tx_id) {
						entry.exclusive = None;
					}
					if release {
						entry.shared.remove(&tx_id);
					} else {
						entry.shared.insert(tx_id);
					}
					to_notify.push(Arc::clone(&entry.notify));
					if entry.is_empty() {
						locks.remove(key);
					}
				}
				// The waiters this undoes no longer wait on `tx_id`, so a lock `tx_id` asks for
				// next is not refused over a wait that has ended.
				unblock_waiters(waiting_on, tx_id, key, !release);
				since.exclusive = None;
				!release
			});
			if keys.is_empty() {
				tx_keys.remove(&tx_id);
			}
			self.active_entries
				.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
		}
		for n in to_notify {
			n.notify_waiters();
		}
	}

	/// Release every row lock held by `tx_id` and wake all waiting transactions.
	pub(crate) fn release_all(&self, tx_id: u64) {
		if self.active_entries.load(Ordering::Relaxed) == 0 {
			return;
		}
		let mut to_notify = Vec::new();
		{
			let mut state = self.state.lock();
			state.waiting_on.remove(&tx_id);
			if let Some(keys) = state.tx_keys.remove(&tx_id) {
				for key in keys.into_keys() {
					if let Some(entry) = state.locks.get_mut(&key) {
						let mut changed = false;
						if entry.exclusive == Some(tx_id) {
							entry.exclusive = None;
							changed = true;
						}
						if entry.shared.remove(&tx_id) {
							changed = true;
						}
						if changed {
							to_notify.push(Arc::clone(&entry.notify));
						}
						if entry.is_empty() {
							state.locks.remove(&key);
						}
					}
				}
			}
			self.active_entries
				.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
		}
		for n in to_notify {
			n.notify_waiters();
		}
	}
}

/// Ensures `waiting_on` and `LockEntry::waiters` are always cleaned up even if a waiting future is
/// cancelled or dropped mid-await.
struct WaitGuard<'a> {
	manager: &'a RowLockManager,
	tx_id: u64,
	key: Vec<u8>,
	armed: bool,
}

impl WaitGuard<'_> {
	fn disarm_and_clean(&mut self) {
		if !self.armed {
			return;
		}
		self.armed = false;
		let mut state = self.manager.state.lock();
		state.waiting_on.remove(&self.tx_id);
		if let Some(entry) = state.locks.get_mut(&self.key) {
			entry.waiters = entry.waiters.saturating_sub(1);
			if entry.is_empty() {
				state.locks.remove(&self.key);
			}
		}
		self.manager
			.active_entries
			.store(state.tx_keys.len() + state.waiting_on.len(), Ordering::Relaxed);
	}
}

impl Drop for WaitGuard<'_> {
	fn drop(&mut self) {
		self.disarm_and_clean();
	}
}

fn can_acquire_locked(state: &RowLockState, tx_id: u64, key: &[u8], mode: RowLockMode) -> bool {
	let Some(entry) = state.locks.get(key) else {
		return true;
	};
	match mode {
		RowLockMode::Shared => entry.exclusive.is_none() || entry.exclusive == Some(tx_id),
		RowLockMode::Exclusive => {
			if let Some(ex) = entry.exclusive {
				return ex == tx_id;
			}
			entry.shared.is_empty() || (entry.shared.len() == 1 && entry.shared.contains(&tx_id))
		}
	}
}

fn try_lock_locked(
	state: &mut RowLockState,
	tx_id: u64,
	key: &[u8],
	mode: RowLockMode,
) -> TryResult {
	let stamp = state.clock;
	let entry = state.locks.entry(key.to_vec()).or_insert_with(LockEntry::new);
	match mode {
		RowLockMode::Shared => {
			if entry.exclusive == Some(tx_id) {
				return TryResult::Acquired {
					change: None,
				};
			}
			if let Some(other) = entry.exclusive {
				let mut blockers = HashSet::with_capacity(1);
				blockers.insert(other);
				return TryResult::Blocked {
					blockers,
					notify: Arc::clone(&entry.notify),
				};
			}
			let inserted = entry.shared.insert(tx_id);
			if inserted {
				state.tx_keys.entry(tx_id).or_default().insert(
					key.to_vec(),
					HeldSince {
						held: stamp,
						exclusive: None,
					},
				);
				state.clock += 1;
			}
			TryResult::Acquired {
				change: inserted.then_some(RowLockChange::New),
			}
		}
		RowLockMode::Exclusive => {
			if entry.exclusive == Some(tx_id) {
				return TryResult::Acquired {
					change: None,
				};
			}
			if let Some(other) = entry.exclusive {
				let mut blockers = HashSet::with_capacity(1);
				blockers.insert(other);
				return TryResult::Blocked {
					blockers,
					notify: Arc::clone(&entry.notify),
				};
			}
			let other_shared: HashSet<u64> =
				entry.shared.iter().copied().filter(|&id| id != tx_id).collect();
			if !other_shared.is_empty() {
				return TryResult::Blocked {
					blockers: other_shared,
					notify: Arc::clone(&entry.notify),
				};
			}
			let was_shared = entry.shared.remove(&tx_id);
			entry.exclusive = Some(tx_id);
			let since =
				state.tx_keys.entry(tx_id).or_default().entry(key.to_vec()).or_insert(HeldSince {
					held: stamp,
					exclusive: None,
				});
			since.exclusive = Some(stamp);
			state.clock += 1;
			TryResult::Acquired {
				change: Some(if was_shared {
					RowLockChange::Upgraded
				} else {
					RowLockChange::New
				}),
			}
		}
	}
}

/// Returns `true` if adding directed edges `tx_id -> blockers` creates a cycle in `waiting_on`.
fn has_cycle(waiting_on: &HashMap<u64, Waiting>, tx_id: u64, blockers: &HashSet<u64>) -> bool {
	let mut visited = HashSet::new();
	let mut stack: Vec<u64> = blockers.iter().copied().collect();
	while let Some(cur) = stack.pop() {
		if cur == tx_id {
			return true;
		}
		if !visited.insert(cur) {
			continue;
		}
		if let Some(waiting) = waiting_on.get(&cur) {
			for &next in &waiting.blockers {
				if !visited.contains(&next) {
					stack.push(next);
				}
			}
		}
	}
	false
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn shared_locks_are_compatible_and_block_exclusive() {
		let mgr = Arc::new(RowLockManager::default());
		let k = b"row:1".to_vec();
		assert_eq!(
			mgr.acquire(1, k.clone(), RowLockMode::Shared, RowLockWait::NoWait).await.expect("s1"),
			RowLockOutcome::Acquired {
				waited: false,
				change: Some(RowLockChange::New)
			}
		);
		assert_eq!(
			mgr.acquire(2, k.clone(), RowLockMode::Shared, RowLockWait::NoWait).await.expect("s2"),
			RowLockOutcome::Acquired {
				waited: false,
				change: Some(RowLockChange::New)
			}
		);
		assert!(matches!(
			mgr.acquire(3, k.clone(), RowLockMode::Exclusive, RowLockWait::NoWait).await,
			Err(DatastoreError::LockNotAvailable)
		));
		assert_eq!(
			mgr.acquire(3, k.clone(), RowLockMode::Exclusive, RowLockWait::SkipLocked)
				.await
				.expect("skip"),
			RowLockOutcome::Skipped
		);
		mgr.release_all(1);
		mgr.release_all(2);
		assert_eq!(
			mgr.acquire(3, k, RowLockMode::Exclusive, RowLockWait::NoWait).await.expect("ex3"),
			RowLockOutcome::Acquired {
				waited: false,
				change: Some(RowLockChange::New)
			}
		);
	}

	#[tokio::test]
	async fn detects_ab_ba_deadlock_immediately() {
		let mgr = Arc::new(RowLockManager::default());
		let ka = b"row:a".to_vec();
		let kb = b"row:b".to_vec();

		mgr.acquire(1, ka.clone(), RowLockMode::Exclusive, RowLockWait::NoWait).await.expect("1a");
		mgr.acquire(2, kb.clone(), RowLockMode::Exclusive, RowLockWait::NoWait).await.expect("2b");

		let mgr_wait = Arc::clone(&mgr);
		let kb_wait = kb.clone();
		let h1 = tokio::spawn(async move {
			mgr_wait.acquire(1, kb_wait, RowLockMode::Exclusive, RowLockWait::Wait(None)).await
		});

		// Give tx 1 a moment to register its wait edge `1 -> 2`.
		tokio::time::sleep(Duration::from_millis(20)).await;

		let err = mgr
			.acquire(2, ka, RowLockMode::Exclusive, RowLockWait::Wait(None))
			.await
			.expect_err("deadlock");
		assert!(matches!(err, DatastoreError::DeadlockDetected));

		mgr.release_all(2);
		let res1 = h1.await.expect("join").expect("tx1 acquires kb after tx2 releases");
		assert_eq!(
			res1,
			RowLockOutcome::Acquired {
				waited: true,
				change: Some(RowLockChange::New)
			}
		);
	}

	#[tokio::test]
	async fn release_since_undoes_only_the_locks_taken_after_the_mark() {
		let mgr = RowLockManager::default();
		let (before, after, upgraded, exclusive) =
			(b"r:1".to_vec(), b"r:2".to_vec(), b"r:3".to_vec(), b"r:4".to_vec());
		let take = |key: &Vec<u8>, mode| mgr.acquire(1, key.clone(), mode, RowLockWait::NoWait);
		take(&before, RowLockMode::Exclusive).await.expect("before");
		take(&upgraded, RowLockMode::Shared).await.expect("upgraded, shared");
		take(&exclusive, RowLockMode::Exclusive).await.expect("exclusive");
		let mark = mgr.mark();
		take(&after, RowLockMode::Exclusive).await.expect("after");
		take(&upgraded, RowLockMode::Exclusive).await.expect("upgraded, exclusive");
		take(&before, RowLockMode::Exclusive).await.expect("before, again");
		take(&exclusive, RowLockMode::Shared).await.expect("exclusive, as shared");
		mgr.release_since(1, mark);

		let other = |key: &Vec<u8>, mode| mgr.acquire(2, key.clone(), mode, RowLockWait::NoWait);
		assert!(matches!(
			other(&before, RowLockMode::Shared).await,
			Err(DatastoreError::LockNotAvailable)
		));
		assert!(matches!(
			other(&exclusive, RowLockMode::Shared).await,
			Err(DatastoreError::LockNotAvailable)
		));
		assert!(other(&after, RowLockMode::Exclusive).await.is_ok());
		assert!(other(&upgraded, RowLockMode::Shared).await.is_ok());
		mgr.release_all(2);
		assert!(matches!(
			other(&upgraded, RowLockMode::Exclusive).await,
			Err(DatastoreError::LockNotAvailable)
		));
		mgr.release_all(1);
		assert!(other(&before, RowLockMode::Exclusive).await.is_ok());
		assert!(other(&upgraded, RowLockMode::Exclusive).await.is_ok());
	}

	#[tokio::test]
	async fn downgrade_single_returns_an_upgrade_to_the_shared_lock_it_raised() {
		let mgr = Arc::new(RowLockManager::default());
		let (shared, exclusive) = (b"r:1".to_vec(), b"r:2".to_vec());
		let take =
			|tx, key: &Vec<u8>, mode| mgr.acquire(tx, key.clone(), mode, RowLockWait::NoWait);
		let change = |outcome: Result<RowLockOutcome, DatastoreError>| match outcome {
			Ok(RowLockOutcome::Acquired {
				waited: false,
				change,
			}) => change,
			other => panic!("{other:?}"),
		};
		assert_eq!(change(take(1, &shared, RowLockMode::Shared).await), Some(RowLockChange::New));
		assert_eq!(
			change(take(1, &exclusive, RowLockMode::Exclusive).await),
			Some(RowLockChange::New)
		);
		let mark = mgr.mark();
		assert_eq!(
			change(take(1, &shared, RowLockMode::Exclusive).await),
			Some(RowLockChange::Upgraded)
		);
		assert_eq!(change(take(1, &exclusive, RowLockMode::Exclusive).await), None);
		assert_eq!(change(take(1, &exclusive, RowLockMode::Shared).await), None);

		// A transaction waiting for the upgraded key `Exclusive` still waits on tx 1 once the
		// key is shared again.
		let waiter = {
			let (mgr, key) = (Arc::clone(&mgr), shared.clone());
			tokio::spawn(async move {
				mgr.acquire(3, key, RowLockMode::Exclusive, RowLockWait::Wait(None)).await
			})
		};
		while !mgr.state.lock().waiting_on.contains_key(&3) {
			tokio::task::yield_now().await;
		}

		mgr.downgrade_single(1, &shared);
		mgr.downgrade_single(1, b"r:unheld");
		assert!(take(2, &shared, RowLockMode::Shared).await.is_ok());
		assert!(matches!(
			take(2, &exclusive, RowLockMode::Shared).await,
			Err(DatastoreError::LockNotAvailable)
		));
		mgr.release_all(2);
		assert!(matches!(
			take(2, &shared, RowLockMode::Exclusive).await,
			Err(DatastoreError::LockNotAvailable)
		));
		assert_eq!(
			mgr.state.lock().waiting_on.get(&3).map(|w| w.blockers.contains(&1)),
			Some(true)
		);
		assert!(!waiter.is_finished());

		// The shared lock was taken before the mark, so rolling back to the mark keeps it.
		mgr.release_since(1, mark);
		assert!(matches!(
			take(2, &shared, RowLockMode::Exclusive).await,
			Err(DatastoreError::LockNotAvailable)
		));
		mgr.release_all(1);
		assert!(matches!(
			waiter.await.expect("join"),
			Ok(RowLockOutcome::Acquired {
				waited: true,
				..
			})
		));
	}

	#[tokio::test]
	async fn release_since_wakes_the_transactions_waiting_on_what_it_undoes() {
		let mgr = Arc::new(RowLockManager::default());
		let (after, upgraded) = (b"r:1".to_vec(), b"r:2".to_vec());
		mgr.acquire(1, upgraded.clone(), RowLockMode::Shared, RowLockWait::NoWait)
			.await
			.expect("upgraded, shared");
		let mark = mgr.mark();
		mgr.acquire(1, after.clone(), RowLockMode::Exclusive, RowLockWait::NoWait)
			.await
			.expect("after");
		mgr.acquire(1, upgraded.clone(), RowLockMode::Exclusive, RowLockWait::NoWait)
			.await
			.expect("upgraded, exclusive");

		let wait = |tx, key: &Vec<u8>, mode| {
			let (mgr, key) = (Arc::clone(&mgr), key.clone());
			tokio::spawn(async move { mgr.acquire(tx, key, mode, RowLockWait::Wait(None)).await })
		};
		let exclusive_waiter = wait(2, &after, RowLockMode::Exclusive);
		let shared_waiter = wait(3, &upgraded, RowLockMode::Shared);
		tokio::time::sleep(Duration::from_millis(20)).await;
		assert!(!exclusive_waiter.is_finished() && !shared_waiter.is_finished());

		mgr.release_since(1, mark);
		let woke = |outcome| {
			matches!(
				outcome,
				RowLockOutcome::Acquired {
					waited: true,
					..
				}
			)
		};
		assert!(woke(exclusive_waiter.await.expect("join").expect("released key")));
		assert!(woke(shared_waiter.await.expect("join").expect("downgraded key")));
	}

	#[tokio::test]
	async fn a_wait_release_since_ends_is_no_deadlock() {
		let mgr = Arc::new(RowLockManager::default());
		let (held_by_a, released_by_b) = (b"r:a".to_vec(), b"r:b".to_vec());
		mgr.acquire(1, held_by_a.clone(), RowLockMode::Exclusive, RowLockWait::NoWait)
			.await
			.expect("a holds its row");
		let mark = mgr.mark();
		mgr.acquire(2, released_by_b.clone(), RowLockMode::Exclusive, RowLockWait::NoWait)
			.await
			.expect("b holds its row");

		// `a` waits on the row `b` locked after the mark.
		let waiter = {
			let (mgr, key) = (Arc::clone(&mgr), released_by_b.clone());
			tokio::spawn(async move {
				mgr.acquire(1, key, RowLockMode::Exclusive, RowLockWait::Wait(None)).await
			})
		};
		while !mgr.state.lock().waiting_on.contains_key(&1) {
			tokio::task::yield_now().await;
		}

		// `b` rolls back to the mark and, before `a` has run again, asks for `a`'s row: `a` no
		// longer waits on `b`, so this is a wait, not a deadlock.
		mgr.release_since(2, mark);
		let outcome = mgr
			.acquire(
				2,
				held_by_a.clone(),
				RowLockMode::Exclusive,
				RowLockWait::Wait(Some(Duration::from_millis(50))),
			)
			.await;
		assert!(matches!(outcome, Err(DatastoreError::LockWaitTimeout)), "{outcome:?}");
		assert!(matches!(
			waiter.await.expect("join"),
			Ok(RowLockOutcome::Acquired {
				waited: true,
				..
			})
		));
	}

	#[tokio::test]
	async fn wait_if_locked_respects_holders_without_acquiring() {
		let mgr = Arc::new(RowLockManager::default());
		let k = b"row:w".to_vec();

		// Fast path when unlocked: does not wait and does not acquire.
		assert!(!mgr.wait_if_locked(1, &k, None).await.expect("unlocked"));
		assert!(!mgr.wait_if_locked(2, &k, None).await.expect("still unlocked"));

		// When tx 1 holds FOR UPDATE, tx 2 times out under lock_timeout and wakes on release.
		mgr.acquire(1, k.clone(), RowLockMode::Exclusive, RowLockWait::NoWait).await.expect("ex1");
		assert!(matches!(
			mgr.wait_if_locked(2, &k, Some(Duration::from_millis(25))).await,
			Err(DatastoreError::LockWaitTimeout)
		));

		let mgr_w = Arc::clone(&mgr);
		let k_w = k.clone();
		let h = tokio::spawn(async move { mgr_w.wait_if_locked(2, &k_w, None).await });
		tokio::time::sleep(Duration::from_millis(20)).await;
		mgr.release_all(1);
		assert!(h.await.expect("join").expect("woke after release"));
	}
}
