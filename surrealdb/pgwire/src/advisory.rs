//! Session- and transaction-level advisory locks: exclusive and shared variants
//! (`pg_advisory_lock[_shared]`, `pg_try_advisory_lock[_shared]`, `pg_advisory_unlock[_shared]`,
//! `pg_advisory_unlock_all`, `pg_advisory_xact_lock[_shared]`,
//! `pg_try_advisory_xact_lock[_shared]`).
//!
//! When backed by a [`Datastore`] (via [`AdvisoryLocks::with_datastore`]), holds are coordinated
//! cluster-wide through `/!nl{scope}{name}` KV leases with periodic lease renewal and automatic
//! expiry on node crash, scoped per `(namespace, database)` for tenant isolation. Without a
//! datastore (`AdvisoryLocks::default()`), the lock table operates purely in memory for one
//! listener.
//!
//! Session-level locks belong to the session (connection) that took them and
//! survive the end of any transaction block; each take needs its own unlock.
//! Transaction-level (`xact`) locks are released automatically when the active
//! transaction ends (or immediately after acquisition outside an explicit
//! transaction block) and cannot be explicitly unlocked. A rollback to a
//! savepoint releases the transaction-level holds taken after it (see
//! [`AdvisoryLocks::xact_holds`] and [`AdvisoryLocks::rollback_xact_to`]) and
//! leaves session-level holds and unlocks as they are. Whatever a session
//! still holds is released when its [`AdvisorySession`] is dropped, which
//! covers a clean close, an abrupt disconnect and an aborted task alike.
//!
//! A key is either one `bigint` or a pair of `int4`s; as in PostgreSQL the two
//! forms are different key spaces even when their values coincide.
//!
//! The functions run only as a whole statement, `SELECT pg_advisory_lock(key)`
//! (see [`parse_call`]): taking a lock waits on other sessions, which the query
//! executor cannot do, so they are refused inside any larger query.
//!
//! A wait for a key that would close a cycle of waits among the sessions of this
//! node fails at once with `40P01`, and the session keeps its holds. Waits are
//! known only to the node they run on: a cycle that passes through a hold taken
//! on another node is not detected, and its sessions wait until they are
//! cancelled.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::time::{Instant, sleep};
use surrealdb_core::kvs::Datastore;
#[cfg(not(target_arch = "wasm32"))]
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::error::PgError;

/// Upper bound on the distinct keys one session may hold, so a client cannot
/// grow the shared table without limit.
pub(crate) const MAX_LOCKS_PER_SESSION: usize = 1024;

/// TTL of a cluster-wide KV lease backing a PostgreSQL advisory lock.
const LEASE_TTL: Duration = Duration::from_secs(15);

/// How often the listener renews active KV leases for held advisory locks.
const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(5);

/// How long a lease may go without a confirmed renewal before its holds are revoked. The renewal
/// task first sees a lease up to one interval after it was taken, so the lease may be that much
/// older than the last confirmation it counts from.
const LEASE_UNCONFIRMED_LIMIT: Duration = LEASE_TTL.saturating_sub(LEASE_RENEW_INTERVAL);

/// Polling interval while waiting for a lock that may be released on another node.
const CROSS_NODE_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Format the tenant-isolated KV lease scope for PostgreSQL advisory locks.
pub(crate) fn advisory_scope(ns: Option<&str>, db: Option<&str>) -> String {
	match (ns, db) {
		(Some(ns), Some(db)) => format!("pg:{ns}/{db}"),
		(Some(ns), None) => format!("pg:{ns}"),
		_ => String::from("pg"),
	}
}

/// A lock key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum AdvisoryKey {
	/// `pg_advisory_lock(bigint)`.
	Big(i64),
	/// `pg_advisory_lock(int4, int4)`.
	Pair(i32, i32),
}

impl AdvisoryKey {
	fn lease_name(self) -> String {
		match self {
			Self::Big(k) => format!("big:{k}"),
			Self::Pair(a, b) => format!("pair:{a}:{b}"),
		}
	}
}

/// Lock compatibility mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LockMode {
	Exclusive,
	Shared,
}

/// Hold counts for one session on one key in one mode, split by lifetime.
#[derive(Default, Clone, Copy, Debug)]
struct HoldCount {
	session: u32,
	xact: u32,
}

impl HoldCount {
	fn is_empty(self) -> bool {
		self.session == 0 && self.xact == 0
	}

	fn increment(&mut self, xact: bool) -> Result<(), PgError> {
		let slot = if xact {
			&mut self.xact
		} else {
			&mut self.session
		};
		*slot = slot.checked_add(1).ok_or_else(too_many_locks)?;
		Ok(())
	}
}

/// Current holders of one advisory key within one scope.
#[derive(Default)]
struct KeyEntry {
	/// Exclusive owner and its hold counts, if any.
	exclusive: Option<(i32, HoldCount)>,
	/// Shared owners and their hold counts.
	shared: HashMap<i32, HoldCount>,
}

impl KeyEntry {
	fn is_empty(&self) -> bool {
		self.exclusive.is_none() && self.shared.is_empty()
	}

	fn holds_any(&self, session: i32) -> bool {
		self.exclusive.is_some_and(|(owner, _)| owner == session)
			|| self.shared.contains_key(&session)
	}

	fn holds_mode(&self, session: i32, mode: LockMode) -> bool {
		match mode {
			LockMode::Exclusive => self.exclusive.is_some_and(|(owner, _)| owner == session),
			LockMode::Shared => self.shared.contains_key(&session),
		}
	}
}

/// Local tracking key: `(scope, AdvisoryKey)`.
type ScopedKey = (String, AdvisoryKey);

/// The transaction-level hold counts of one session at one instant, as
/// `(exclusive, shared)` per key it then held at transaction level. Taken by
/// [`AdvisoryLocks::xact_holds`] at a savepoint and given back to
/// [`AdvisoryLocks::rollback_xact_to`]. Its size is bounded by
/// [`MAX_LOCKS_PER_SESSION`].
#[derive(Clone, Default, Debug)]
pub(crate) struct XactHolds(HashMap<ScopedKey, (u32, u32)>);

/// A KV lease release to execute after updating local state.
struct KvRelease {
	scope: String,
	name: String,
	owner: Uuid,
	release_exclusive: bool,
	release_shared: bool,
}

#[derive(Default)]
struct State {
	held: HashMap<ScopedKey, KeyEntry>,
	/// The distinct keys each session currently holds in any mode or lifetime.
	sessions: HashMap<i32, HashSet<ScopedKey>>,
	/// Globally unique KV lease owner UUID assigned to each local session id.
	owners: HashMap<i32, Uuid>,
	/// The grant of each key a session holds: a number given when the session takes the key's
	/// lease while holding the key in no mode, so a revocation decided on an earlier lease never
	/// reaches a hold taken again since.
	grants: HashMap<(ScopedKey, i32), u64>,
	/// The number the next grant is given.
	next_grant: u64,
	/// The key and mode each session of this node is waiting to take. A session runs one
	/// statement at a time, so it waits for at most one key.
	waiting: HashMap<i32, (ScopedKey, LockMode)>,
}

/// One KV lease a session holds through the renewal task's eyes: its scope, its lease name, its
/// owner, the session's connection id, and the grant of the holds it backs.
struct ActiveLease {
	scope: String,
	name: String,
	owner: Uuid,
	conn_id: u32,
	session: i32,
	key: AdvisoryKey,
	grant: u64,
}

impl State {
	fn owner_for(&mut self, session: i32) -> Uuid {
		*self.owners.entry(session).or_insert_with(Uuid::new_v4)
	}

	/// The sessions of this node whose holds of `scoped` keep `session` from taking it in `mode`.
	fn blockers(&self, session: i32, scoped: &ScopedKey, mode: LockMode) -> Vec<i32> {
		let Some(entry) = self.held.get(scoped) else {
			return Vec::new();
		};
		let mut blockers = Vec::new();
		if let Some((owner, _)) = &entry.exclusive
			&& *owner != session
		{
			blockers.push(*owner);
		}
		if mode == LockMode::Exclusive {
			blockers.extend(entry.shared.keys().copied().filter(|&owner| owner != session));
		}
		blockers
	}

	/// Whether `session` waiting for `scoped` in `mode` would close a cycle of waits among the
	/// sessions of this node: a session holding `scoped` waits for a key held by a session that
	/// waits, and so on, for a key `session` holds. The walk ends without a cycle at a key no
	/// session of this node holds, whether it is free or held on another node.
	fn closes_cycle(&self, session: i32, scoped: &ScopedKey, mode: LockMode) -> bool {
		let mut seen = HashSet::new();
		let mut pending = self.blockers(session, scoped, mode);
		while let Some(holder) = pending.pop() {
			if holder == session {
				return true;
			}
			if !seen.insert(holder) {
				continue;
			}
			if let Some((wanted, wanted_mode)) = self.waiting.get(&holder) {
				pending.extend(self.blockers(holder, wanted, *wanted_mode));
			}
		}
		false
	}

	fn active_leases(&self) -> Vec<ActiveLease> {
		let mut leases = Vec::new();
		for (&session, keys) in &self.sessions {
			let Some(&owner) = self.owners.get(&session) else {
				continue;
			};
			let conn_id = session.max(0) as u32;
			for scoped in keys {
				let Some(&grant) = self.grants.get(&(scoped.clone(), session)) else {
					continue;
				};
				leases.push(ActiveLease {
					scope: scoped.0.clone(),
					name: scoped.1.lease_name(),
					owner,
					conn_id,
					session,
					key: scoped.1,
					grant,
				});
			}
		}
		leases
	}
}

/// Why a wait for a lock ended without the lock.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Interrupted {
	/// The abort future given to [`AdvisoryLocks::lock`] completed first.
	Aborted,
}

/// The advisory locks of one listener, optionally backed by cluster-wide KV leases in `ds`.
#[derive(Default)]
pub(crate) struct AdvisoryLocks {
	state: Mutex<State>,
	/// Woken whenever a key hold is released locally.
	released: Notify,
	/// Optional datastore providing cluster-wide named leases.
	ds: Option<Arc<Datastore>>,
}

impl AdvisoryLocks {
	/// Create a cluster-wide advisory lock manager backed by KV leases in `ds`, spawning a
	/// background heartbeat task that renews active leases until `shutdown` fires or all handles
	/// drop.
	pub(crate) fn with_datastore(ds: Arc<Datastore>, shutdown: CancellationToken) -> Arc<Self> {
		let locks = Arc::new(Self {
			state: Mutex::new(State::default()),
			released: Notify::new(),
			ds: Some(ds),
		});
		#[cfg(not(target_arch = "wasm32"))]
		{
			let weak = Arc::downgrade(&locks);
			tokio::spawn(async move {
				let mut confirmed = HashMap::new();
				loop {
					tokio::select! {
						biased;
						() = shutdown.cancelled() => break,
						() = sleep(LEASE_RENEW_INTERVAL) => {}
					}
					let Some(locks) = weak.upgrade() else {
						break;
					};
					locks.renew_leases(&mut confirmed).await;
				}
			});
		}
		#[cfg(target_arch = "wasm32")]
		let _ = shutdown;
		locks
	}

	/// Renew the KV lease behind every hold, and revoke the holds whose lease this node can no
	/// longer show it holds: one renewal finds no unexpired entry of its owner, or none has been
	/// confirmed for [`LEASE_UNCONFIRMED_LIMIT`]. Such a lease may already be granted to another
	/// node, so the session keeps no hold of the key: its unlock answers that it held nothing, and
	/// it takes the key again through the cluster. `confirmed` keeps, between calls, when each
	/// lease grant was last confirmed.
	async fn renew_leases(&self, confirmed: &mut HashMap<(String, i32, u64), Instant>) {
		let Some(ds) = self.ds.as_ref() else {
			return;
		};
		let leases = self.state().active_leases();
		let mut live = HashSet::new();
		for lease in leases {
			let id = (lease.scope.clone(), lease.session, lease.grant);
			let last = *confirmed.entry(id.clone()).or_insert_with(Instant::now);
			let held = match ds
				.renew_named_lease(&lease.scope, &lease.name, lease.owner, lease.conn_id, LEASE_TTL)
				.await
			{
				Ok(true) => {
					confirmed.insert(id.clone(), Instant::now());
					true
				}
				Ok(false) => false,
				Err(_) => last.elapsed() < LEASE_UNCONFIRMED_LIMIT,
			};
			if held {
				live.insert(id);
			} else {
				let releases = self.revoke(lease.session, &(lease.scope, lease.key), lease.grant);
				self.flush_kv_releases(releases).await;
			}
		}
		confirmed.retain(|id, _| live.contains(id));
	}

	/// Drop every hold `session` has of `scoped`, in both modes and lifetimes, when they are still
	/// those of `grant`, and return the KV leases to release.
	fn revoke(&self, session: i32, scoped: &ScopedKey, grant: u64) -> Vec<KvRelease> {
		if self.state().grants.get(&(scoped.clone(), session)) != Some(&grant) {
			return Vec::new();
		}
		self.lower_holds_local(session, |key, _, counts| {
			if key != scoped || counts.is_empty() {
				return false;
			}
			*counts = HoldCount::default();
			true
		})
	}

	fn state(&self) -> std::sync::MutexGuard<'_, State> {
		// Every operation leaves the maps consistent before it can panic, so a
		// poisoned lock still guards valid state.
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Take `key` within `scope` for `session` in `mode` (session- or transaction-scoped) if
	/// compatible with current holders across the cluster. Returns whether the session acquired
	/// the lock.
	pub(crate) async fn try_lock_with_scoped(
		&self,
		session: i32,
		scope: &str,
		key: AdvisoryKey,
		mode: LockMode,
		xact: bool,
	) -> Result<bool, PgError> {
		let scoped = (scope.to_owned(), key);
		let owner_for_kv = {
			let mut state = self.state();
			let already_holds_any =
				state.held.get(&scoped).is_some_and(|entry| entry.holds_any(session));
			let already_holds_mode =
				state.held.get(&scoped).is_some_and(|entry| entry.holds_mode(session, mode));
			if let Some(entry) = state.held.get(&scoped) {
				let blocked = match mode {
					LockMode::Exclusive => {
						entry.exclusive.is_some_and(|(owner, _)| owner != session)
							|| entry.shared.keys().any(|&owner| owner != session)
					}
					LockMode::Shared => entry.exclusive.is_some_and(|(owner, _)| owner != session),
				};
				if blocked {
					return Ok(false);
				}
			}
			if !already_holds_any {
				let owned_len = state.sessions.get(&session).map_or(0, HashSet::len);
				if owned_len >= MAX_LOCKS_PER_SESSION {
					return Err(too_many_locks());
				}
			}
			if already_holds_mode || self.ds.is_none() {
				Self::record_local_hold(
					&mut state,
					session,
					scoped,
					mode,
					xact,
					already_holds_any,
				)?;
				return Ok(true);
			}
			state.owner_for(session)
		};

		let ds = self.ds.as_ref().expect("checked ds.is_some() above");
		let lease_name = key.lease_name();
		let exclusive = mode == LockMode::Exclusive;
		let acquired = ds
			.try_acquire_named_lease(
				scope,
				&lease_name,
				owner_for_kv,
				session.max(0) as u32,
				exclusive,
				LEASE_TTL,
			)
			.await
			.map_err(|e| PgError::internal(format!("failed to acquire advisory lock: {e}")))?;
		if !acquired {
			return Ok(false);
		}

		let record_err = {
			let mut state = self.state();
			let already_holds_any =
				state.held.get(&scoped).is_some_and(|entry| entry.holds_any(session));
			if !already_holds_any
				&& state.sessions.get(&session).map_or(0, HashSet::len) >= MAX_LOCKS_PER_SESSION
			{
				Some(too_many_locks())
			} else {
				Self::record_local_hold(&mut state, session, scoped, mode, xact, already_holds_any)
					.err()
			}
		};
		if let Some(err) = record_err {
			let _ = ds
				.release_named_lease(scope, &lease_name, owner_for_kv, exclusive, !exclusive)
				.await;
			return Err(err);
		}
		Ok(true)
	}

	fn record_local_hold(
		state: &mut State,
		session: i32,
		scoped: ScopedKey,
		mode: LockMode,
		xact: bool,
		already_holds_any: bool,
	) -> Result<(), PgError> {
		let entry = state.held.entry(scoped.clone()).or_default();
		match mode {
			LockMode::Exclusive => match &mut entry.exclusive {
				Some((owner, counts)) if *owner == session => counts.increment(xact)?,
				None => {
					let mut counts = HoldCount::default();
					counts.increment(xact)?;
					entry.exclusive = Some((session, counts));
				}
				Some(_) => unreachable!("checked conflict above"),
			},
			LockMode::Shared => {
				entry.shared.entry(session).or_default().increment(xact)?;
			}
		}
		if !already_holds_any {
			let grant = state.next_grant;
			state.next_grant += 1;
			state.grants.insert((scoped.clone(), session), grant);
			state.sessions.entry(session).or_default().insert(scoped);
		}
		Ok(())
	}

	/// Convenience wrapper in the default scope (for unit tests).
	#[cfg(test)]
	pub(crate) async fn try_lock_with(
		&self,
		session: i32,
		key: AdvisoryKey,
		mode: LockMode,
		xact: bool,
	) -> Result<bool, PgError> {
		self.try_lock_with_scoped(session, "pg", key, mode, xact).await
	}

	/// Convenience wrapper: acquire a session-level exclusive lock if free.
	#[cfg(test)]
	pub(crate) async fn try_lock(&self, session: i32, key: AdvisoryKey) -> Result<bool, PgError> {
		self.try_lock_with(session, key, LockMode::Exclusive, false).await
	}

	/// Take `key` within `scope` for `session` in `mode` (session- or transaction-scoped), waiting
	/// while another session holds a conflicting lock. The wait ends early, without the lock, when
	/// `abort` completes. No lock of the table is held while waiting.
	pub(crate) async fn lock_with_scoped(
		&self,
		session: i32,
		scope: &str,
		key: AdvisoryKey,
		mode: LockMode,
		xact: bool,
		abort: impl Future<Output = ()>,
	) -> Result<Result<(), Interrupted>, PgError> {
		tokio::pin!(abort);
		let poll_remote = self.ds.is_some();
		let mut waiting = None;
		loop {
			// Register for the next release before looking at the table, so a
			// release between the look and the wait is not missed.
			let released = self.released.notified();
			tokio::pin!(released);
			released.as_mut().enable();
			if self.try_lock_with_scoped(session, scope, key, mode, xact).await? {
				return Ok(Ok(()));
			}
			if waiting.is_none() {
				waiting = Some(self.start_waiting(session, (scope.to_owned(), key), mode)?);
			}
			if poll_remote {
				tokio::select! {
					biased;
					() = &mut abort => return Ok(Err(Interrupted::Aborted)),
					() = &mut released => {}
					() = sleep(CROSS_NODE_POLL_INTERVAL) => {}
				}
			} else {
				tokio::select! {
					biased;
					() = &mut abort => return Ok(Err(Interrupted::Aborted)),
					() = &mut released => {}
				}
			}
		}
	}

	/// Record that `session` waits for `scoped` in `mode`, for as long as the returned guard
	/// lives. Fails with `40P01` when the wait would close a cycle among the waits of this node:
	/// the session asking is the one refused, and it keeps its holds. The check is made once,
	/// together with the record: a session is granted either the key it waits for, which ends its
	/// wait, or a key while it waits for nothing, so a grant never leaves its holder waiting for a
	/// key another session holds, and only a wait that starts can close a cycle.
	fn start_waiting(
		&self,
		session: i32,
		scoped: ScopedKey,
		mode: LockMode,
	) -> Result<Waiting<'_>, PgError> {
		let mut state = self.state();
		if state.closes_cycle(session, &scoped, mode) {
			return Err(PgError::new("40P01", "deadlock detected").with_detail(
				"The advisory lock this session waits for is held by a session that waits, \
				 directly or through others, for an advisory lock this session holds.",
			));
		}
		state.waiting.insert(session, (scoped, mode));
		Ok(Waiting {
			locks: self,
			session,
		})
	}

	/// Convenience wrapper: acquire a session-level exclusive lock in the default scope.
	#[cfg(test)]
	pub(crate) async fn lock(
		&self,
		session: i32,
		key: AdvisoryKey,
		abort: impl Future<Output = ()>,
	) -> Result<Result<(), Interrupted>, PgError> {
		self.lock_with_scoped(session, "pg", key, LockMode::Exclusive, false, abort).await
	}

	/// Release one session-level hold of `key` within `scope` by `session` in `mode`.
	/// Transaction-level holds are untouched. Returns whether a session-level hold existed.
	pub(crate) async fn unlock_mode_scoped(
		&self,
		session: i32,
		scope: &str,
		key: AdvisoryKey,
		mode: LockMode,
	) -> bool {
		let scoped = (scope.to_owned(), key);
		let kv_release = {
			let mut state = self.state();
			let Some(entry) = state.held.get_mut(&scoped) else {
				return false;
			};
			let (released_hold, dropped_mode) = match mode {
				LockMode::Exclusive => match &mut entry.exclusive {
					Some((owner, counts)) if *owner == session && counts.session > 0 => {
						counts.session -= 1;
						let dropped = counts.is_empty();
						if dropped {
							entry.exclusive = None;
						}
						(true, dropped)
					}
					_ => (false, false),
				},
				LockMode::Shared => match entry.shared.get_mut(&session) {
					Some(counts) if counts.session > 0 => {
						counts.session -= 1;
						let dropped = counts.is_empty();
						if dropped {
							entry.shared.remove(&session);
						}
						(true, dropped)
					}
					_ => (false, false),
				},
			};
			if !released_hold {
				return false;
			}
			let still_holds = entry.holds_any(session);
			let entry_empty = entry.is_empty();
			if entry_empty {
				state.held.remove(&scoped);
			}
			if !still_holds {
				state.grants.remove(&(scoped.clone(), session));
				if let Some(owned) = state.sessions.get_mut(&session) {
					owned.remove(&scoped);
					if owned.is_empty() {
						state.sessions.remove(&session);
					}
				}
			}
			let owner = if state.sessions.contains_key(&session) {
				state.owners.get(&session).copied()
			} else {
				state.owners.remove(&session)
			};
			let kv = if dropped_mode {
				owner.map(|owner| KvRelease {
					scope: scope.to_owned(),
					name: key.lease_name(),
					owner,
					release_exclusive: mode == LockMode::Exclusive,
					release_shared: mode == LockMode::Shared,
				})
			} else {
				None
			};
			drop(state);
			self.released.notify_waiters();
			kv
		};
		if let (Some(ds), Some(rel)) = (&self.ds, kv_release) {
			let _ = ds
				.release_named_lease(
					&rel.scope,
					&rel.name,
					rel.owner,
					rel.release_exclusive,
					rel.release_shared,
				)
				.await;
		}
		true
	}

	/// Convenience wrapper in the default scope (for unit tests).
	#[cfg(test)]
	pub(crate) async fn unlock_mode(&self, session: i32, key: AdvisoryKey, mode: LockMode) -> bool {
		self.unlock_mode_scoped(session, "pg", key, mode).await
	}

	/// Convenience wrapper: release one session-level exclusive hold.
	#[cfg(test)]
	pub(crate) async fn unlock(&self, session: i32, key: AdvisoryKey) -> bool {
		self.unlock_mode(session, key, LockMode::Exclusive).await
	}

	/// Release every **session-level** lock `session` holds (leaving transaction-level locks
	/// intact, as PostgreSQL `pg_advisory_unlock_all()` does).
	pub(crate) async fn unlock_all(&self, session: i32) {
		let releases = self.clear_holds_local(session, true, false);
		self.flush_kv_releases(releases).await;
	}

	/// Release every **transaction-level** lock `session` holds (called on `COMMIT`/`ROLLBACK`).
	pub(crate) async fn unlock_xact(&self, session: i32) {
		let releases = self.clear_holds_local(session, false, true);
		self.flush_kv_releases(releases).await;
	}

	/// The transaction-level hold counts `session` has now (taken at `SAVEPOINT`).
	pub(crate) fn xact_holds(&self, session: i32) -> XactHolds {
		let state = self.state();
		let mut holds = HashMap::new();
		let Some(owned) = state.sessions.get(&session) else {
			return XactHolds(holds);
		};
		for scoped in owned {
			let Some(entry) = state.held.get(scoped) else {
				continue;
			};
			let exclusive = match entry.exclusive {
				Some((owner, counts)) if owner == session => counts.xact,
				_ => 0,
			};
			let shared = entry.shared.get(&session).map_or(0, |counts| counts.xact);
			if exclusive > 0 || shared > 0 {
				holds.insert(scoped.clone(), (exclusive, shared));
			}
		}
		XactHolds(holds)
	}

	/// Lower the transaction-level hold counts of `session` to those in `mark` (called on
	/// `ROLLBACK TO SAVEPOINT` with the counts taken at that savepoint), releasing a key in a
	/// mode once the session holds it in that mode at neither level. Session-level holds are
	/// untouched: they do not follow transaction semantics.
	pub(crate) async fn rollback_xact_to(&self, session: i32, mark: &XactHolds) {
		let releases = self.lower_holds_local(session, |scoped, mode, counts| {
			let (exclusive, shared) = mark.0.get(scoped).copied().unwrap_or((0, 0));
			let kept = match mode {
				LockMode::Exclusive => exclusive,
				LockMode::Shared => shared,
			};
			if counts.xact > kept {
				counts.xact = kept;
				true
			} else {
				false
			}
		});
		self.flush_kv_releases(releases).await;
	}

	/// Release every lock (both session- and transaction-level) `session` holds (called on
	/// disconnect).
	pub(crate) async fn release_all(&self, session: i32) {
		let releases = self.clear_holds_local(session, true, true);
		self.flush_kv_releases(releases).await;
	}

	/// Synchronous best-effort cleanup for `Drop`: clears local state immediately and spawns KV
	/// lease deletions on the active runtime if any remain.
	fn release_all_in_drop(&self, session: i32) {
		let releases = self.clear_holds_local(session, true, true);
		if releases.is_empty() {
			return;
		}
		#[cfg(not(target_arch = "wasm32"))]
		if let Some(ds) = self.ds.as_ref().map(Arc::clone)
			&& let Ok(handle) = Handle::try_current()
		{
			handle.spawn(async move {
				for rel in releases {
					let _ = ds
						.release_named_lease(
							&rel.scope,
							&rel.name,
							rel.owner,
							rel.release_exclusive,
							rel.release_shared,
						)
						.await;
				}
			});
		}
	}

	async fn flush_kv_releases(&self, releases: Vec<KvRelease>) {
		if let Some(ds) = &self.ds {
			for rel in releases {
				let _ = ds
					.release_named_lease(
						&rel.scope,
						&rel.name,
						rel.owner,
						rel.release_exclusive,
						rel.release_shared,
					)
					.await;
			}
		}
	}

	fn clear_holds_local(
		&self,
		session: i32,
		clear_session: bool,
		clear_xact: bool,
	) -> Vec<KvRelease> {
		self.lower_holds_local(session, |_, _, counts| {
			let mut changed = false;
			if clear_session && counts.session > 0 {
				counts.session = 0;
				changed = true;
			}
			if clear_xact && counts.xact > 0 {
				counts.xact = 0;
				changed = true;
			}
			changed
		})
	}

	/// Apply `lower` to every hold count of `session` (per key and mode), drop the modes and keys
	/// left with no hold, and return the KV leases to release. `lower` may only decrease counts
	/// and returns whether it changed any. Waiters are woken when a count changed.
	fn lower_holds_local(
		&self,
		session: i32,
		mut lower: impl FnMut(&ScopedKey, LockMode, &mut HoldCount) -> bool,
	) -> Vec<KvRelease> {
		let mut state = self.state();
		let Some(owned) = state.sessions.get(&session).cloned() else {
			return Vec::new();
		};
		let owner = state.owners.get(&session).copied();
		let mut any_changed = false;
		let mut remaining = HashSet::new();
		let mut kv_releases = Vec::new();
		for scoped in owned {
			let Some(entry) = state.held.get_mut(&scoped) else {
				continue;
			};
			let mut dropped_exclusive = false;
			let mut dropped_shared = false;
			if let Some((owner_id, counts)) = &mut entry.exclusive
				&& *owner_id == session
			{
				any_changed |= lower(&scoped, LockMode::Exclusive, counts);
				if counts.is_empty() {
					entry.exclusive = None;
					dropped_exclusive = true;
				}
			}
			if let Some(counts) = entry.shared.get_mut(&session) {
				any_changed |= lower(&scoped, LockMode::Shared, counts);
				if counts.is_empty() {
					entry.shared.remove(&session);
					dropped_shared = true;
				}
			}
			if (dropped_exclusive || dropped_shared)
				&& let Some(owner) = owner
			{
				kv_releases.push(KvRelease {
					scope: scoped.0.clone(),
					name: scoped.1.lease_name(),
					owner,
					release_exclusive: dropped_exclusive,
					release_shared: dropped_shared,
				});
			}
			let still_holds = entry.holds_any(session);
			if entry.is_empty() {
				state.held.remove(&scoped);
			}
			if still_holds {
				remaining.insert(scoped);
			} else {
				state.grants.remove(&(scoped, session));
			}
		}
		if remaining.is_empty() {
			state.sessions.remove(&session);
			state.owners.remove(&session);
		} else {
			state.sessions.insert(session, remaining);
		}
		if any_changed {
			drop(state);
			self.released.notify_waiters();
		}
		kv_releases
	}

	/// The number of distinct keys `session` holds.
	#[cfg(test)]
	fn held_by(&self, session: i32) -> usize {
		self.state().sessions.get(&session).map_or(0, HashSet::len)
	}
}

/// A session's wait for a key, recorded in [`State::waiting`] until the guard drops.
struct Waiting<'a> {
	locks: &'a AdvisoryLocks,
	session: i32,
}

impl Drop for Waiting<'_> {
	fn drop(&mut self) {
		self.locks.state().waiting.remove(&self.session);
	}
}

fn too_many_locks() -> PgError {
	PgError::new("53200", "out of shared memory")
		.with_hint("A session may hold a bounded number of advisory locks; release some first.")
}

/// A connection's claim on the lock table: its locks are released when it is
/// dropped.
pub(crate) struct AdvisorySession {
	locks: Arc<AdvisoryLocks>,
	id: i32,
}

impl AdvisorySession {
	pub(crate) fn new(locks: Arc<AdvisoryLocks>, id: i32) -> Self {
		Self {
			locks,
			id,
		}
	}

	pub(crate) fn id(&self) -> i32 {
		self.id
	}

	pub(crate) fn locks(&self) -> Arc<AdvisoryLocks> {
		Arc::clone(&self.locks)
	}

	/// Release all transaction-scoped advisory locks held by this session.
	pub(crate) async fn unlock_xact(&self) {
		self.locks.unlock_xact(self.id).await;
	}

	/// The transaction-level hold counts of this session now (see [`AdvisoryLocks::xact_holds`]).
	pub(crate) fn xact_holds(&self) -> XactHolds {
		self.locks.xact_holds(self.id)
	}

	/// Lower this session's transaction-level holds to `mark` (see
	/// [`AdvisoryLocks::rollback_xact_to`]).
	pub(crate) async fn rollback_xact_to(&self, mark: &XactHolds) {
		self.locks.rollback_xact_to(self.id, mark).await;
	}

	/// Release all advisory locks held by this session before drop (deterministic KV cleanup on
	/// clean disconnect).
	pub(crate) async fn release_all(&self) {
		self.locks.release_all(self.id).await;
	}
}

impl Drop for AdvisorySession {
	fn drop(&mut self) {
		self.locks.release_all_in_drop(self.id);
	}
}

/// The advisory function a statement calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdvisoryOp {
	Lock,
	TryLock,
	Unlock,
	UnlockAll,
	XactLock,
	TryXactLock,
	LockShared,
	TryLockShared,
	UnlockShared,
	XactLockShared,
	TryXactLockShared,
}

impl AdvisoryOp {
	/// Every supported advisory lock function.
	const ALL: [Self; 11] = [
		Self::Lock,
		Self::TryLock,
		Self::Unlock,
		Self::UnlockAll,
		Self::XactLock,
		Self::TryXactLock,
		Self::LockShared,
		Self::TryLockShared,
		Self::UnlockShared,
		Self::XactLockShared,
		Self::TryXactLockShared,
	];

	/// The function's name, which is also its result column's default name.
	pub(crate) fn name(self) -> &'static str {
		match self {
			Self::Lock => "pg_advisory_lock",
			Self::TryLock => "pg_try_advisory_lock",
			Self::Unlock => "pg_advisory_unlock",
			Self::UnlockAll => "pg_advisory_unlock_all",
			Self::XactLock => "pg_advisory_xact_lock",
			Self::TryXactLock => "pg_try_advisory_xact_lock",
			Self::LockShared => "pg_advisory_lock_shared",
			Self::TryLockShared => "pg_try_advisory_lock_shared",
			Self::UnlockShared => "pg_advisory_unlock_shared",
			Self::XactLockShared => "pg_advisory_xact_lock_shared",
			Self::TryXactLockShared => "pg_try_advisory_xact_lock_shared",
		}
	}

	/// Whether the function returns `void` rather than `boolean`.
	pub(crate) fn returns_void(self) -> bool {
		matches!(
			self,
			Self::Lock | Self::UnlockAll | Self::XactLock | Self::LockShared | Self::XactLockShared
		)
	}

	/// Whether the lock is transaction-scoped.
	pub(crate) fn is_xact(self) -> bool {
		matches!(
			self,
			Self::XactLock | Self::TryXactLock | Self::XactLockShared | Self::TryXactLockShared
		)
	}

	/// Whether the lock mode is shared or exclusive.
	pub(crate) fn mode(self) -> LockMode {
		match self {
			Self::LockShared
			| Self::TryLockShared
			| Self::UnlockShared
			| Self::XactLockShared
			| Self::TryXactLockShared => LockMode::Shared,
			Self::Lock
			| Self::TryLock
			| Self::Unlock
			| Self::UnlockAll
			| Self::XactLock
			| Self::TryXactLock => LockMode::Exclusive,
		}
	}
}

/// One argument of an advisory call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdvisoryArg {
	Literal(i64),
	/// `NULL`, which a call answers with `NULL` and takes no lock for.
	Null,
	/// `$n`, numbered from one.
	Param(usize),
}

/// A statement that is one call of an advisory function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AdvisoryCall {
	pub(crate) op: AdvisoryOp,
	pub(crate) args: Vec<AdvisoryArg>,
	/// The name the result column carries.
	pub(crate) column: String,
}

impl AdvisoryCall {
	/// The highest `$n` the call reads, or zero.
	pub(crate) fn param_count(&self) -> usize {
		self.args
			.iter()
			.map(|arg| match arg {
				AdvisoryArg::Param(n) => *n,
				AdvisoryArg::Literal(_) | AdvisoryArg::Null => 0,
			})
			.max()
			.unwrap_or(0)
	}

	/// The PostgreSQL type oid of each argument position: `int8` for the
	/// one-key form and `int4` for each half of the two-key form.
	pub(crate) fn arg_oid(&self) -> i32 {
		if self.args.len() == 2 {
			23
		} else {
			20
		}
	}
}

/// Recognise a statement that is exactly one call of an advisory function,
/// `SELECT pg_advisory_lock(<key>)` with an optional `AS name` and a trailing
/// `;`, where each key argument is an integer literal or a `$n` parameter,
/// optionally cast to an integer type. `sql` has its comments removed. Any
/// other statement, including one that merely contains such a call, is not
/// recognised.
pub(crate) fn parse_call(sql: &str) -> Option<AdvisoryCall> {
	let rest = sql.trim().trim_end_matches(';').trim();
	let rest = strip_keyword(rest, "select")?;
	let open = rest.find('(')?;
	let name = rest[..open].trim();
	let name = name
		.get(.."pg_catalog.".len())
		.filter(|prefix| prefix.eq_ignore_ascii_case("pg_catalog."))
		.map_or(name, |_| name["pg_catalog.".len()..].trim_start());
	let op = AdvisoryOp::ALL.into_iter().find(|op| op.name().eq_ignore_ascii_case(name))?;
	let close = rest[open..].find(')')? + open;
	let inner = rest[open + 1..close].trim();
	let args = if inner.is_empty() {
		Vec::new()
	} else {
		inner.split(',').map(parse_arg).collect::<Option<Vec<_>>>()?
	};
	let arity_ok = match op {
		AdvisoryOp::UnlockAll => args.is_empty(),
		AdvisoryOp::Lock
		| AdvisoryOp::TryLock
		| AdvisoryOp::Unlock
		| AdvisoryOp::XactLock
		| AdvisoryOp::TryXactLock
		| AdvisoryOp::LockShared
		| AdvisoryOp::TryLockShared
		| AdvisoryOp::UnlockShared
		| AdvisoryOp::XactLockShared
		| AdvisoryOp::TryXactLockShared => args.len() == 1 || args.len() == 2,
	};
	if !arity_ok {
		return None;
	}
	let tail = rest[close + 1..].trim();
	let column = if tail.is_empty() {
		op.name().to_owned()
	} else {
		match strip_keyword(tail, "as") {
			Some(alias) => parse_alias(alias.trim())?,
			// Without `AS` a keyword starts another clause, which this is not a call alone for.
			None if CLAUSE_KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(tail)) => return None,
			None => parse_alias(tail)?,
		}
	};
	Some(AdvisoryCall {
		op,
		args,
		column,
	})
}

/// Keywords that may follow a select list, which are not a column's name.
const CLAUSE_KEYWORDS: &[&str] = &[
	"from",
	"where",
	"group",
	"having",
	"window",
	"order",
	"limit",
	"offset",
	"fetch",
	"for",
	"union",
	"intersect",
	"except",
];

/// `text` without a leading `keyword` that is followed by whitespace, matched
/// without regard to case.
fn strip_keyword<'a>(text: &'a str, keyword: &str) -> Option<&'a str> {
	let head = text.get(..keyword.len())?;
	let rest = &text[keyword.len()..];
	(head.eq_ignore_ascii_case(keyword) && rest.starts_with(char::is_whitespace))
		.then(|| rest.trim_start())
}

fn parse_alias(alias: &str) -> Option<String> {
	if let Some(quoted) = alias.strip_prefix('"').and_then(|rest| rest.strip_suffix('"')) {
		return (!quoted.is_empty() && !quoted.contains('"')).then(|| quoted.to_owned());
	}
	let mut chars = alias.chars();
	let first = chars.next()?;
	(first.is_ascii_alphabetic() || first == '_')
		.then_some(())
		.filter(|()| chars.all(|c| c.is_ascii_alphanumeric() || c == '_'))
		.map(|()| alias.to_ascii_lowercase())
}

fn parse_arg(arg: &str) -> Option<AdvisoryArg> {
	let arg = arg.trim();
	let (value, cast) = match arg.split_once("::") {
		Some((value, cast)) => (value.trim(), Some(cast.trim())),
		None => (arg, None),
	};
	if let Some(cast) = cast
		&& !["bigint", "int8", "int", "int4", "integer", "smallint", "int2"]
			.iter()
			.any(|ty| ty.eq_ignore_ascii_case(cast))
	{
		return None;
	}
	if let Some(index) = value.strip_prefix('$') {
		let index: usize = index.parse().ok()?;
		return (index >= 1).then_some(AdvisoryArg::Param(index));
	}
	if value.eq_ignore_ascii_case("null") {
		return Some(AdvisoryArg::Null);
	}
	let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
	if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
		return None;
	}
	value.parse::<i64>().ok().map(AdvisoryArg::Literal)
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use tokio::time::{sleep, timeout};

	use super::*;

	fn locks() -> Arc<AdvisoryLocks> {
		Arc::new(AdvisoryLocks::default())
	}

	const KEY: AdvisoryKey = AdvisoryKey::Big(72707369);
	const OTHER: AdvisoryKey = AdvisoryKey::Big(4);

	#[tokio::test]
	async fn a_hold_whose_lease_is_lost_is_revoked_at_renewal() {
		let ds = Arc::new(Datastore::new("memory").await.expect("datastore"));
		let shutdown = CancellationToken::new();
		let locks = AdvisoryLocks::with_datastore(Arc::clone(&ds), shutdown.clone());
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(locks.try_lock(1, OTHER).await.unwrap());
		let mut confirmed = HashMap::new();
		locks.renew_leases(&mut confirmed).await;
		assert!(locks.try_lock(1, KEY).await.unwrap(), "a renewed hold is kept");
		// The lease lapses and another node takes the key.
		let owner = locks.state().owners[&1];
		ds.release_named_lease("pg", &KEY.lease_name(), owner, true, true).await.unwrap();
		let elsewhere = Uuid::new_v4();
		assert!(
			ds.try_acquire_named_lease("pg", &KEY.lease_name(), elsewhere, 9, true, LEASE_TTL)
				.await
				.unwrap()
		);
		locks.renew_leases(&mut confirmed).await;
		// The session holds nothing of the key, so it neither unlocks it nor takes it again while
		// the other node holds it, and keeps the key whose lease it still holds.
		assert!(!locks.unlock(1, KEY).await);
		assert!(!locks.try_lock(1, KEY).await.unwrap());
		assert!(locks.unlock(1, OTHER).await);
		ds.release_named_lease("pg", &KEY.lease_name(), elsewhere, true, true).await.unwrap();
		assert!(locks.try_lock(1, KEY).await.unwrap());
		shutdown.cancel();
	}

	#[tokio::test]
	async fn a_session_may_take_a_key_again_and_each_take_needs_its_own_unlock() {
		let locks = locks();
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(!locks.try_lock(2, KEY).await.unwrap(), "another session is refused while held");
		assert!(locks.unlock(1, KEY).await);
		assert!(!locks.try_lock(2, KEY).await.unwrap(), "one hold is left");
		assert!(locks.unlock(1, KEY).await);
		assert!(!locks.unlock(1, KEY).await, "a third unlock finds nothing held");
		assert!(locks.try_lock(2, KEY).await.unwrap(), "the key is free after the last unlock");
	}

	#[tokio::test]
	async fn unlocking_a_key_the_session_does_not_hold_is_false_and_changes_nothing() {
		let locks = locks();
		assert!(!locks.unlock(1, KEY).await);
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(!locks.unlock(2, KEY).await, "a key another session holds is not released");
		assert!(!locks.try_lock(2, KEY).await.unwrap());
	}

	#[tokio::test]
	async fn the_one_key_and_two_key_forms_are_different_key_spaces() {
		let locks = locks();
		assert!(locks.try_lock(1, AdvisoryKey::Big(1)).await.unwrap());
		assert!(locks.try_lock(2, AdvisoryKey::Pair(0, 1)).await.unwrap());
		assert!(locks.try_lock(3, AdvisoryKey::Pair(1, 0)).await.unwrap());
	}

	#[tokio::test]
	async fn unlock_all_releases_every_hold_of_the_session_only() {
		let locks = locks();
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(locks.try_lock(1, AdvisoryKey::Big(2)).await.unwrap());
		assert!(locks.try_lock(2, AdvisoryKey::Big(3)).await.unwrap());
		locks.unlock_all(1).await;
		assert_eq!(locks.held_by(1), 0);
		assert!(locks.try_lock(3, KEY).await.unwrap());
		assert!(!locks.try_lock(3, AdvisoryKey::Big(3)).await.unwrap());
	}

	/// A wait that would close a cycle of waits among the sessions of the node is refused with
	/// `40P01`; the refused session keeps its holds, and the other wait ends once it releases.
	#[tokio::test]
	async fn a_wait_that_closes_a_cycle_is_refused_as_a_deadlock() {
		let locks = locks();
		assert!(locks.try_lock(1, KEY).await.unwrap());
		assert!(locks.try_lock(2, OTHER).await.unwrap());
		let first = tokio::spawn({
			let locks = Arc::clone(&locks);
			async move { locks.lock(1, OTHER, std::future::pending()).await }
		});
		while !locks.state().waiting.contains_key(&1) {
			sleep(Duration::from_millis(5)).await;
		}
		let err = timeout(Duration::from_secs(5), locks.lock(2, KEY, std::future::pending()))
			.await
			.expect("a deadlock is refused, not waited out")
			.unwrap_err();
		assert_eq!(err.code, "40P01", "{err:?}");
		assert!(!locks.state().waiting.contains_key(&2), "a refused wait is not recorded");
		assert!(!locks.try_lock(1, OTHER).await.unwrap(), "the refused session keeps its holds");
		assert!(locks.unlock(2, OTHER).await);
		timeout(Duration::from_secs(5), first).await.unwrap().unwrap().unwrap().unwrap();

		// Two shared holders that each wait to take the key exclusively wait for each other.
		let shared = AdvisoryKey::Big(10);
		assert!(locks.try_lock_with(4, shared, LockMode::Shared, false).await.unwrap());
		assert!(locks.try_lock_with(5, shared, LockMode::Shared, false).await.unwrap());
		let upgrade = tokio::spawn({
			let locks = Arc::clone(&locks);
			async move {
				locks
					.lock_with_scoped(
						4,
						"pg",
						shared,
						LockMode::Exclusive,
						false,
						std::future::pending(),
					)
					.await
			}
		});
		while !locks.state().waiting.contains_key(&4) {
			sleep(Duration::from_millis(5)).await;
		}
		let err = timeout(
			Duration::from_secs(5),
			locks.lock_with_scoped(
				5,
				"pg",
				shared,
				LockMode::Exclusive,
				false,
				std::future::pending(),
			),
		)
		.await
		.expect("a deadlock is refused, not waited out")
		.unwrap_err();
		assert_eq!(err.code, "40P01", "{err:?}");
		upgrade.abort();
		let _ = upgrade.await;
		assert!(locks.state().waiting.is_empty(), "an ended wait is no longer recorded");
	}

	#[tokio::test]
	async fn dropping_the_session_releases_what_it_holds() {
		let locks = locks();
		let session = AdvisorySession::new(Arc::clone(&locks), 7);
		assert!(locks.try_lock(session.id(), KEY).await.unwrap());
		assert!(!locks.try_lock(8, KEY).await.unwrap());
		drop(session);
		assert!(locks.try_lock(8, KEY).await.unwrap());
	}

	#[tokio::test]
	async fn a_savepoint_rollback_lowers_only_transaction_level_holds() {
		let locks = locks();
		let (a, b, c) = (AdvisoryKey::Big(1), AdvisoryKey::Big(2), AdvisoryKey::Big(3));
		assert!(locks.try_lock_with_scoped(1, "pg", a, LockMode::Exclusive, true).await.unwrap());
		let mark = locks.xact_holds(1);
		assert!(locks.try_lock_with_scoped(1, "pg", a, LockMode::Exclusive, true).await.unwrap());
		assert!(locks.try_lock_with_scoped(1, "pg", b, LockMode::Shared, true).await.unwrap());
		assert!(locks.try_lock_with_scoped(1, "pg", c, LockMode::Exclusive, false).await.unwrap());
		locks.rollback_xact_to(1, &mark).await;
		// `a` keeps the hold taken before the mark, `b` is free, `c` is a session hold.
		assert!(!locks.try_lock_with_scoped(2, "pg", a, LockMode::Shared, true).await.unwrap());
		assert!(locks.try_lock_with_scoped(2, "pg", b, LockMode::Exclusive, true).await.unwrap());
		assert!(!locks.try_lock_with_scoped(2, "pg", c, LockMode::Shared, true).await.unwrap());
		locks.unlock_xact(1).await;
		assert!(locks.try_lock_with_scoped(2, "pg", a, LockMode::Shared, true).await.unwrap());
		assert_eq!(locks.held_by(1), 1);
	}

	#[tokio::test]
	async fn a_session_holds_a_bounded_number_of_keys() {
		let locks = locks();
		for key in 0..MAX_LOCKS_PER_SESSION as i64 {
			assert!(locks.try_lock(1, AdvisoryKey::Big(key)).await.unwrap());
		}
		let err = locks.try_lock(1, AdvisoryKey::Big(i64::MAX)).await.unwrap_err();
		assert_eq!(err.to_string(), "53200: out of shared memory");
		// A key the session already holds needs no room.
		assert!(locks.try_lock(1, AdvisoryKey::Big(0)).await.unwrap());
		assert!(locks.try_lock(2, AdvisoryKey::Big(i64::MAX)).await.unwrap());
	}

	#[tokio::test]
	async fn a_waiter_takes_the_key_when_its_holder_releases_it() {
		let locks = locks();
		assert!(locks.try_lock(1, KEY).await.unwrap());
		let waiter = {
			let locks = Arc::clone(&locks);
			tokio::spawn(async move {
				locks.lock(2, KEY, std::future::pending()).await.unwrap().unwrap();
			})
		};
		sleep(Duration::from_millis(50)).await;
		assert!(!waiter.is_finished(), "the waiter blocks while the key is held");
		assert!(locks.unlock(1, KEY).await);
		timeout(Duration::from_secs(5), waiter).await.unwrap().unwrap();
		assert!(!locks.try_lock(3, KEY).await.unwrap(), "the waiter now holds the key");
	}

	#[tokio::test]
	async fn a_waiter_takes_the_key_when_its_holder_is_dropped() {
		let locks = locks();
		let holder = AdvisorySession::new(Arc::clone(&locks), 1);
		assert!(locks.try_lock(holder.id(), KEY).await.unwrap());
		let waiter = {
			let locks = Arc::clone(&locks);
			tokio::spawn(async move {
				locks.lock(2, KEY, std::future::pending()).await.unwrap().unwrap();
			})
		};
		sleep(Duration::from_millis(50)).await;
		assert!(!waiter.is_finished());
		drop(holder);
		timeout(Duration::from_secs(5), waiter).await.unwrap().unwrap();
	}

	#[tokio::test]
	async fn a_wait_ends_without_the_lock_when_it_is_aborted() {
		let locks = locks();
		assert!(locks.try_lock(1, KEY).await.unwrap());
		let outcome = locks.lock(2, KEY, sleep(Duration::from_millis(20))).await;
		assert_eq!(outcome.unwrap(), Err(Interrupted::Aborted));
		assert!(locks.unlock(1, KEY).await, "the holder is untouched");
		assert!(locks.try_lock(3, KEY).await.unwrap(), "the aborted waiter took nothing");
	}

	#[tokio::test]
	async fn a_free_key_is_taken_without_waiting() {
		let locks = locks();
		let outcome = locks.lock(1, KEY, std::future::pending()).await;
		assert_eq!(outcome.unwrap(), Ok(()));
	}

	#[test]
	fn recognises_a_whole_statement_call() {
		let call = parse_call("SELECT pg_advisory_lock(72707369)").unwrap();
		assert_eq!(call.op, AdvisoryOp::Lock);
		assert_eq!(call.args, [AdvisoryArg::Literal(72707369)]);
		assert_eq!(call.column, "pg_advisory_lock");
		let call = parse_call(" select PG_TRY_ADVISORY_LOCK ( $1::bigint ) as got ; ").unwrap();
		assert_eq!(call.op, AdvisoryOp::TryLock);
		assert_eq!(call.args, [AdvisoryArg::Param(1)]);
		assert_eq!(call.column, "got");
		let call = parse_call("SELECT pg_catalog.pg_advisory_unlock(1, $2)").unwrap();
		assert_eq!(call.op, AdvisoryOp::Unlock);
		assert_eq!(call.args, [AdvisoryArg::Literal(1), AdvisoryArg::Param(2)]);
		assert_eq!(call.param_count(), 2);
		assert_eq!(call.arg_oid(), 23);
		let call = parse_call("SELECT pg_advisory_unlock_all()").unwrap();
		assert_eq!(call.op, AdvisoryOp::UnlockAll);
		assert!(call.args.is_empty());
		assert_eq!(
			parse_call("SELECT pg_advisory_lock(-5)").unwrap().args,
			[AdvisoryArg::Literal(-5)]
		);
		assert_eq!(
			parse_call("SELECT pg_try_advisory_lock(NULL)").unwrap().args,
			[AdvisoryArg::Null]
		);
		assert_eq!(
			parse_call("SELECT pg_try_advisory_lock(1, null::int)").unwrap().args,
			[AdvisoryArg::Literal(1), AdvisoryArg::Null]
		);
		let call = parse_call("SELECT pg_advisory_xact_lock(42)").unwrap();
		assert_eq!(call.op, AdvisoryOp::XactLock);
		assert_eq!(call.op.is_xact(), true);
		assert_eq!(call.op.returns_void(), true);
		let call = parse_call("SELECT pg_advisory_lock_shared(1)").unwrap();
		assert_eq!(call.op, AdvisoryOp::LockShared);
		assert_eq!(call.op.mode(), LockMode::Shared);
		let call = parse_call("SELECT pg_try_advisory_xact_lock_shared(1, 2)").unwrap();
		assert_eq!(call.op, AdvisoryOp::TryXactLockShared);
		assert_eq!(call.op.mode(), LockMode::Shared);
		assert!(call.op.is_xact());
		assert!(!call.op.returns_void());
	}

	#[tokio::test]
	async fn shared_and_xact_locks_follow_postgresql_compatibility_rules() {
		let locks = locks();
		// Multiple sessions may hold shared locks concurrently.
		assert!(locks.try_lock_with(1, KEY, LockMode::Shared, false).await.unwrap());
		assert!(locks.try_lock_with(2, KEY, LockMode::Shared, false).await.unwrap());
		// Exclusive lock is blocked while another session holds a shared lock.
		assert!(!locks.try_lock_with(3, KEY, LockMode::Exclusive, false).await.unwrap());
		assert!(!locks.try_lock_with(1, KEY, LockMode::Exclusive, false).await.unwrap());
		// Once session 2 releases its shared lock, session 1 can acquire exclusive too.
		assert!(locks.unlock_mode(2, KEY, LockMode::Shared).await);
		assert!(locks.try_lock_with(1, KEY, LockMode::Exclusive, false).await.unwrap());
		assert!(locks.unlock_mode(1, KEY, LockMode::Exclusive).await);
		assert!(locks.unlock_mode(1, KEY, LockMode::Shared).await);

		// Transaction-level locks survive pg_advisory_unlock / pg_advisory_unlock_all and release
		// on unlock_xact.
		assert!(locks.try_lock_with(1, KEY, LockMode::Exclusive, true).await.unwrap());
		assert!(!locks.unlock_mode(1, KEY, LockMode::Exclusive).await);
		locks.unlock_all(1).await;
		assert!(!locks.try_lock_with(2, KEY, LockMode::Exclusive, false).await.unwrap());
		locks.unlock_xact(1).await;
		assert!(locks.try_lock_with(2, KEY, LockMode::Exclusive, false).await.unwrap());
	}

	#[test]
	fn leaves_everything_else_to_the_planner() {
		for sql in [
			"SELECT pg_advisory_lock(1) FROM t",
			"SELECT pg_advisory_lock(1) from",
			"SELECT pg_advisory_lock(1) union SELECT 1",
			"SELECT pg_advisory_lock(1), 2",
			"SELECT 1 WHERE pg_try_advisory_lock(1)",
			"SELECT pg_advisory_lock(id)",
			"SELECT pg_advisory_lock(1::text)",
			"SELECT pg_advisory_lock()",
			"SELECT pg_advisory_unlock_all(1)",
			"SELECT pg_advisory_lock(1,2,3)",
			"SELECT pg_advisory_lock(99999999999999999999)",
			"SELECT foo(1)",
			"SELECTpg_advisory_lock(1)",
			"INSERT INTO t VALUES (1)",
		] {
			assert_eq!(parse_call(sql), None, "{sql}");
		}
	}
}
