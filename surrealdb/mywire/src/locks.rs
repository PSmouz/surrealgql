//! Session-level MySQL named locks: `GET_LOCK`, `RELEASE_LOCK`, `IS_FREE_LOCK`, `IS_USED_LOCK`,
//! and `RELEASE_ALL_LOCKS`.
//!
//! When backed by a [`Datastore`] (via [`NamedLocks::with_datastore`]), locks coordinate
//! cluster-wide through `/!nl{scope}{name}` KV leases with periodic lease renewal and automatic
//! expiry on node crash, scoped per SurrealDB namespace (matching MySQL server-wide semantics
//! across databases within one namespace while maintaining multi-tenant isolation). Without a
//! datastore (`NamedLocks::default()`), the lock table operates purely in memory for one listener.
//!
//! Locks belong to the connection that acquired them, survive transaction boundaries, are
//! re-entrant per connection, and are automatically released when [`NamedLockSession`] is dropped
//! on disconnect.
//!
//! A `GET_LOCK` that would wait for a name in a cycle of waits among the connections of this node
//! fails at once with `ER_USER_LOCK_DEADLOCK`, and the connection keeps its holds and its
//! transaction. Waits are known only to the node they run on: a cycle that passes through a hold
//! taken on another node is not detected, and its waits end at their timeouts.
//!
//! A function is answered only as a statement of its own (`SELECT GET_LOCK('name', 10) [AS
//! alias]`, whose arguments are literals or `?` parameters), since waiting on another connection
//! cannot run inside the query engine. A call in any other place, such as a select list with a
//! `FROM`, an `INSERT ... SELECT` or a `SET @var = ...`, reaches the planner, which refuses it as
//! unsupported (`ER_NOT_SUPPORTED_YET`) before the statement runs.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::time::{Instant, sleep, timeout as wait_timeout};
use surrealdb_core::kvs::Datastore;
use surrealdb_mysql::ast::expr::Expr as MyExpr;
use surrealdb_mysql::ast::literal::Literal as MyLit;
use surrealdb_mysql::ast::operator::UnaryOperator;
use surrealdb_mysql::ast::stmt::{SelectItem, Statement as MyStatement};
use surrealdb_types::{Number, Value};
#[cfg(not(target_arch = "wasm32"))]
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::msg::ErrPacket;

/// Upper bound on distinct lock names one connection may hold simultaneously.
pub(crate) const MAX_LOCKS_PER_CONNECTION: usize = 1024;

/// MySQL 8 user-level lock name length limit (characters).
const MAX_LOCK_NAME_LEN: usize = 64;

/// TTL of a cluster-wide KV lease backing a MySQL named lock.
const LEASE_TTL: Duration = Duration::from_secs(15);

/// How often the listener renews active KV leases for held named locks.
const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(5);

/// How long a lease may go without a confirmed renewal before its hold is revoked. The renewal
/// task first sees a lease up to one interval after it was taken, so the lease may be that much
/// older than the last confirmation it counts from.
const LEASE_UNCONFIRMED_LIMIT: Duration = LEASE_TTL.saturating_sub(LEASE_RENEW_INTERVAL);

/// Polling interval while waiting for a lock that may be released on another node.
const CROSS_NODE_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Format the namespace-isolated KV lease scope for MySQL user-level locks.
pub(crate) fn lock_scope(ns: Option<&str>) -> String {
	match ns {
		Some(ns) => format!("mysql:{ns}"),
		None => String::from("mysql"),
	}
}

struct Holder {
	connection_id: u32,
	count: u32,
	/// A number given when the hold is taken, so a revocation decided on an earlier lease never
	/// reaches a hold taken again since.
	grant: u64,
}

type ScopedName = (String, String);

struct KvRelease {
	scope: String,
	name: String,
	owner: Uuid,
}

#[derive(Default)]
struct State {
	held: HashMap<ScopedName, Holder>,
	connections: HashMap<u32, HashSet<ScopedName>>,
	owners: HashMap<u32, Uuid>,
	/// The name each connection of this node is waiting to take in `GET_LOCK`. A connection runs
	/// one statement at a time, so it waits for at most one name.
	waiting: HashMap<u32, ScopedName>,
	/// The grant the next hold is given.
	next_grant: u64,
}

impl State {
	fn owner_for(&mut self, connection_id: u32) -> Uuid {
		*self.owners.entry(connection_id).or_insert_with(Uuid::new_v4)
	}

	/// Record a first hold of `scoped` by `connection_id`.
	fn hold(&mut self, connection_id: u32, scoped: ScopedName) {
		let grant = self.next_grant;
		self.next_grant += 1;
		self.connections.entry(connection_id).or_default().insert(scoped.clone());
		self.held.insert(
			scoped,
			Holder {
				connection_id,
				count: 1,
				grant,
			},
		);
	}

	/// Whether `connection_id` waiting for `scoped` would close a cycle of waits among the
	/// connections of this node: the holder of `scoped` waits for a name whose holder waits, and
	/// so on, for a name `connection_id` holds. The walk ends without a cycle at a name no
	/// connection of this node holds, whether it is free or held on another node.
	fn closes_cycle(&self, connection_id: u32, scoped: &ScopedName) -> bool {
		let mut wanted = scoped;
		// Each connection waits for one name, so a walk that has not come back after every
		// waiting connection has been passed never will.
		for _ in 0..=self.waiting.len() {
			let Some(holder) = self.held.get(wanted) else {
				return false;
			};
			if holder.connection_id == connection_id {
				return true;
			}
			let Some(next) = self.waiting.get(&holder.connection_id) else {
				return false;
			};
			wanted = next;
		}
		false
	}

	/// The KV lease behind each hold: its scoped name, its owner, the connection and the hold's
	/// grant.
	fn active_leases(&self) -> Vec<(ScopedName, Uuid, u32, u64)> {
		let mut leases = Vec::new();
		for (&connection_id, keys) in &self.connections {
			let Some(&owner) = self.owners.get(&connection_id) else {
				continue;
			};
			for scoped in keys {
				if let Some(holder) = self.held.get(scoped) {
					leases.push((scoped.clone(), owner, connection_id, holder.grant));
				}
			}
		}
		leases
	}
}

/// MySQL named lock manager shared across connections of one listener and optionally coordinated
/// cluster-wide via KV leases in `ds`.
#[derive(Default)]
pub(crate) struct NamedLocks {
	state: Mutex<State>,
	released: Notify,
	ds: Option<Arc<Datastore>>,
}

impl NamedLocks {
	/// Create a cluster-wide named lock manager backed by KV leases in `ds`, spawning a periodic
	/// lease renewal task until `shutdown` fires or all handles drop.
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

	fn state(&self) -> std::sync::MutexGuard<'_, State> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Renew the KV lease behind every hold, and revoke the holds whose lease this node can no
	/// longer show it holds: one renewal finds no unexpired entry of its owner, or none has been
	/// confirmed for [`LEASE_UNCONFIRMED_LIMIT`]. Such a lease may already be granted to another
	/// node, so the connection keeps no hold of the name: `RELEASE_LOCK` answers that another
	/// connection holds it or that it is free, and `GET_LOCK` takes it again through the cluster.
	/// `confirmed` keeps, between calls, when each hold's lease was last confirmed.
	async fn renew_leases(&self, confirmed: &mut HashMap<u64, Instant>) {
		let Some(ds) = self.ds.as_ref() else {
			return;
		};
		let leases = self.state().active_leases();
		let mut live = HashSet::new();
		for ((scope, name), owner, connection_id, grant) in leases {
			let last = *confirmed.entry(grant).or_insert_with(Instant::now);
			let held =
				match ds.renew_named_lease(&scope, &name, owner, connection_id, LEASE_TTL).await {
					Ok(true) => {
						confirmed.insert(grant, Instant::now());
						true
					}
					Ok(false) => false,
					Err(_) => last.elapsed() < LEASE_UNCONFIRMED_LIMIT,
				};
			if held {
				live.insert(grant);
			} else if self.revoke(connection_id, &(scope.clone(), name.clone()), grant) {
				let _ = ds.release_named_lease(&scope, &name, owner, true, false).await;
			}
		}
		confirmed.retain(|grant, _| live.contains(grant));
	}

	/// Drop the hold of `scoped` when it is still `connection_id`'s hold of `grant`. Returns
	/// whether it was.
	fn revoke(&self, connection_id: u32, scoped: &ScopedName, grant: u64) -> bool {
		let mut state = self.state();
		if !state
			.held
			.get(scoped)
			.is_some_and(|holder| holder.connection_id == connection_id && holder.grant == grant)
		{
			return false;
		}
		state.held.remove(scoped);
		if let Some(owned) = state.connections.get_mut(&connection_id) {
			owned.remove(scoped);
			if owned.is_empty() {
				state.connections.remove(&connection_id);
				state.owners.remove(&connection_id);
			}
		}
		drop(state);
		self.released.notify_waiters();
		true
	}

	/// Try to acquire `name` within `scope` for `connection_id` without waiting. Returns
	/// `Ok(true)` if acquired (including re-entrant acquisition by the current holder) or
	/// `Ok(false)` if held by another connection anywhere in the cluster.
	pub(crate) async fn try_get_lock_scoped(
		&self,
		connection_id: u32,
		scope: &str,
		name: &str,
	) -> Result<bool, ErrPacket> {
		let key = normalize_lock_name(name)?;
		let scoped = (scope.to_owned(), key.clone());
		let owner_for_kv = {
			let mut state = self.state();
			if let Some(holder) = state.held.get_mut(&scoped) {
				if holder.connection_id != connection_id {
					return Ok(false);
				}
				holder.count = holder.count.checked_add(1).ok_or_else(too_many_locks)?;
				return Ok(true);
			}
			let owned_len = state.connections.get(&connection_id).map_or(0, HashSet::len);
			if owned_len >= MAX_LOCKS_PER_CONNECTION {
				return Err(too_many_locks());
			}
			if self.ds.is_none() {
				state.hold(connection_id, scoped);
				return Ok(true);
			}
			state.owner_for(connection_id)
		};

		let ds = self.ds.as_ref().expect("checked ds.is_some() above");
		let acquired = ds
			.try_acquire_named_lease(scope, &key, owner_for_kv, connection_id, true, LEASE_TTL)
			.await
			.map_err(|e| {
				ErrPacket::general(1205, b"HY000", format!("Failed to acquire named lock: {e}"))
			})?;
		if !acquired {
			return Ok(false);
		}

		let exceeded = {
			let mut state = self.state();
			let owned_len = state.connections.get(&connection_id).map_or(0, HashSet::len);
			if owned_len >= MAX_LOCKS_PER_CONNECTION {
				true
			} else {
				state.hold(connection_id, scoped.clone());
				false
			}
		};
		if exceeded {
			let _ = ds.release_named_lease(scope, &key, owner_for_kv, true, false).await;
			return Err(too_many_locks());
		}
		Ok(true)
	}

	/// Acquire `name` within `scope` for `connection_id`, waiting up to `timeout` (or indefinitely
	/// when `None`). Returns `Ok(Some(1))` if acquired, `Ok(Some(0))` if timed out, or `Ok(None)`
	/// if aborted. A wait that would close a cycle of waits on this node fails with
	/// `ER_USER_LOCK_DEADLOCK` before it starts.
	pub(crate) async fn get_lock_scoped(
		&self,
		connection_id: u32,
		scope: &str,
		name: &str,
		timeout: Option<Duration>,
		abort: impl Future<Output = ()>,
	) -> Result<Option<i64>, ErrPacket> {
		// Validate the lock name upfront before any waiting.
		let _ = normalize_lock_name(name)?;
		if self.try_get_lock_scoped(connection_id, scope, name).await? {
			return Ok(Some(1));
		}
		if matches!(timeout, Some(d) if d.is_zero()) {
			return Ok(Some(0));
		}
		let _waiting = self.start_waiting(connection_id, scope, name)?;
		tokio::pin!(abort);
		let deadline = timeout.map(|d| Instant::now() + d);
		let poll_remote = self.ds.is_some();
		loop {
			let notified = self.released.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if self.try_get_lock_scoped(connection_id, scope, name).await? {
				return Ok(Some(1));
			}
			if let Some(dl) = deadline {
				let Some(remaining) = dl.checked_duration_since(Instant::now()) else {
					return Ok(Some(0));
				};
				if remaining.is_zero() {
					return Ok(Some(0));
				}
				let wait_step = if poll_remote {
					remaining.min(CROSS_NODE_POLL_INTERVAL)
				} else {
					remaining
				};
				let wait = async {
					tokio::select! {
						biased;
						() = &mut abort => false,
						() = &mut notified => true,
					}
				};
				match wait_timeout(wait_step, wait).await {
					Ok(true) => {}
					Ok(false) => return Ok(None),
					Err(_) => {
						if !poll_remote || Instant::now() >= dl {
							return Ok(Some(0));
						}
					}
				}
			} else if poll_remote {
				tokio::select! {
					biased;
					() = &mut abort => return Ok(None),
					() = &mut notified => {}
					() = sleep(CROSS_NODE_POLL_INTERVAL) => {}
				}
			} else {
				tokio::select! {
					biased;
					() = &mut abort => return Ok(None),
					() = &mut notified => {}
				}
			}
		}
	}

	/// Record that `connection_id` waits for `name` within `scope`, for as long as the returned
	/// guard lives. Fails with `ER_USER_LOCK_DEADLOCK` when the wait would close a cycle among the
	/// waits of this node: the connection asking is the one refused, and it keeps its holds and
	/// its transaction. The check is made once, together with the record: a connection is granted
	/// either the name it waits for, which ends its wait, or a name while it waits for nothing, so
	/// a grant never leaves its holder waiting for a name another connection holds, and only a
	/// wait that starts can close a cycle.
	fn start_waiting(
		&self,
		connection_id: u32,
		scope: &str,
		name: &str,
	) -> Result<Waiting<'_>, ErrPacket> {
		let scoped = (scope.to_owned(), normalize_lock_name(name)?);
		let mut state = self.state();
		if state.closes_cycle(connection_id, &scoped) {
			return Err(user_lock_deadlock());
		}
		state.waiting.insert(connection_id, scoped);
		Ok(Waiting {
			locks: self,
			connection_id,
		})
	}

	/// Release one hold of `name` within `scope` by `connection_id`.
	///
	/// Matches MySQL semantics: returns `Some(1)` if released, `Some(0)` if held by another
	/// connection (locally or on another node), and `None` (`NULL`) if the lock does not exist.
	pub(crate) async fn release_lock_scoped(
		&self,
		connection_id: u32,
		scope: &str,
		name: &str,
	) -> Result<Option<i64>, ErrPacket> {
		let key = normalize_lock_name(name)?;
		let scoped = (scope.to_owned(), key.clone());
		let local = {
			let mut state = self.state();
			if let Some(holder) = state.held.get_mut(&scoped) {
				if holder.connection_id != connection_id {
					return Ok(Some(0));
				}
				holder.count -= 1;
				if holder.count == 0 {
					state.held.remove(&scoped);
					if let Some(owned) = state.connections.get_mut(&connection_id) {
						owned.remove(&scoped);
						if owned.is_empty() {
							state.connections.remove(&connection_id);
						}
					}
					let owner = if state.connections.contains_key(&connection_id) {
						state.owners.get(&connection_id).copied()
					} else {
						state.owners.remove(&connection_id)
					};
					drop(state);
					self.released.notify_waiters();
					Some((true, owner))
				} else {
					Some((false, None))
				}
			} else {
				None
			}
		};

		match local {
			Some((dropped_last, owner)) => {
				if dropped_last && let (Some(ds), Some(owner)) = (&self.ds, owner) {
					let _ = ds.release_named_lease(scope, &key, owner, true, false).await;
				}
				Ok(Some(1))
			}
			None => {
				if let Some(ds) = &self.ds {
					let live = ds.inspect_named_lease(scope, &key).await.map_err(|e| {
						ErrPacket::general(
							1205,
							b"HY000",
							format!("Failed to inspect named lock: {e}"),
						)
					})?;
					if live.and_then(|l| l.exclusive).is_some() {
						return Ok(Some(0));
					}
				}
				Ok(None)
			}
		}
	}

	/// Returns `1` if `name` within `scope` is free across the cluster, `0` if held by any
	/// connection.
	pub(crate) async fn is_free_lock_scoped(
		&self,
		scope: &str,
		name: &str,
	) -> Result<i64, ErrPacket> {
		let key = normalize_lock_name(name)?;
		let scoped = (scope.to_owned(), key.clone());
		if self.state().held.contains_key(&scoped) {
			return Ok(0);
		}
		if let Some(ds) = &self.ds {
			let live = ds.inspect_named_lease(scope, &key).await.map_err(|e| {
				ErrPacket::general(1205, b"HY000", format!("Failed to inspect named lock: {e}"))
			})?;
			if live.and_then(|l| l.exclusive).is_some() {
				return Ok(0);
			}
		}
		Ok(1)
	}

	/// Returns `Some(connection_id)` if `name` within `scope` is held anywhere in the cluster, or
	/// `None` (`NULL`) if free.
	pub(crate) async fn is_used_lock_scoped(
		&self,
		scope: &str,
		name: &str,
	) -> Result<Option<i64>, ErrPacket> {
		let key = normalize_lock_name(name)?;
		let scoped = (scope.to_owned(), key.clone());
		if let Some(holder) = self.state().held.get(&scoped) {
			return Ok(Some(i64::from(holder.connection_id)));
		}
		if let Some(ds) = &self.ds {
			let live = ds.inspect_named_lease(scope, &key).await.map_err(|e| {
				ErrPacket::general(1205, b"HY000", format!("Failed to inspect named lock: {e}"))
			})?;
			if let Some(holder) = live.and_then(|l| l.exclusive) {
				return Ok(Some(i64::from(holder.connection_id)));
			}
		}
		Ok(None)
	}

	/// Release all locks held by `connection_id`, returning the total count of holds released.
	pub(crate) async fn release_all_locks(&self, connection_id: u32) -> i64 {
		let (total, releases) = self.release_all_local(connection_id);
		if let Some(ds) = &self.ds {
			for rel in releases {
				let _ = ds.release_named_lease(&rel.scope, &rel.name, rel.owner, true, false).await;
			}
		}
		total
	}

	fn release_all_in_drop(&self, connection_id: u32) {
		let (_total, releases) = self.release_all_local(connection_id);
		if releases.is_empty() {
			return;
		}
		#[cfg(not(target_arch = "wasm32"))]
		if let Some(ds) = self.ds.as_ref().map(Arc::clone)
			&& let Ok(handle) = Handle::try_current()
		{
			handle.spawn(async move {
				for rel in releases {
					let _ =
						ds.release_named_lease(&rel.scope, &rel.name, rel.owner, true, false).await;
				}
			});
		}
	}

	fn release_all_local(&self, connection_id: u32) -> (i64, Vec<KvRelease>) {
		let mut state = self.state();
		let Some(owned) = state.connections.remove(&connection_id) else {
			state.owners.remove(&connection_id);
			return (0, Vec::new());
		};
		let owner = state.owners.remove(&connection_id);
		let mut total = 0i64;
		let mut releases = Vec::new();
		for scoped in owned {
			if let Some(holder) = state.held.remove(&scoped) {
				total += i64::from(holder.count);
				if let Some(owner) = owner {
					releases.push(KvRelease {
						scope: scoped.0,
						name: scoped.1,
						owner,
					});
				}
			}
		}
		if total > 0 {
			drop(state);
			self.released.notify_waiters();
		}
		(total, releases)
	}

	#[cfg(test)]
	pub(crate) async fn get_lock(
		&self,
		connection_id: u32,
		name: &str,
		timeout: Option<Duration>,
		abort: impl Future<Output = ()>,
	) -> Result<Option<i64>, ErrPacket> {
		self.get_lock_scoped(connection_id, "mysql", name, timeout, abort).await
	}

	#[cfg(test)]
	pub(crate) async fn release_lock(
		&self,
		connection_id: u32,
		name: &str,
	) -> Result<Option<i64>, ErrPacket> {
		self.release_lock_scoped(connection_id, "mysql", name).await
	}

	#[cfg(test)]
	pub(crate) async fn is_free_lock(&self, name: &str) -> Result<i64, ErrPacket> {
		self.is_free_lock_scoped("mysql", name).await
	}

	#[cfg(test)]
	pub(crate) async fn is_used_lock(&self, name: &str) -> Result<Option<i64>, ErrPacket> {
		self.is_used_lock_scoped("mysql", name).await
	}
}

/// The key `name` is held under. Lock names compare case-insensitively in any script, as MySQL
/// lowers a lock name in its system character set before taking the lock: each character is
/// mapped to its simple Unicode lowercase on its own, so `Ä` and `ä` name one lock. The limit of
/// [`MAX_LOCK_NAME_LEN`] counts the characters of `name` as given.
fn normalize_lock_name(name: &str) -> Result<String, ErrPacket> {
	if name.is_empty() || name.chars().count() > MAX_LOCK_NAME_LEN {
		return Err(ErrPacket::general(
			3057,
			b"42000",
			format!("Incorrect user-level lock name '{name}'."),
		));
	}
	Ok(name.chars().flat_map(|c| c.to_lowercase().take(1)).collect())
}

/// `ER_USER_LOCK_DEADLOCK`.
fn user_lock_deadlock() -> ErrPacket {
	ErrPacket::general(
		3058,
		b"HY000",
		"Deadlock found when trying to get user-level lock; try rolling back \
		 transaction/releasing locks and restarting lock acquisition.",
	)
}

/// A wait of one connection for a named lock, recorded for deadlock detection until dropped.
struct Waiting<'a> {
	locks: &'a NamedLocks,
	connection_id: u32,
}

impl Drop for Waiting<'_> {
	fn drop(&mut self) {
		self.locks.state().waiting.remove(&self.connection_id);
	}
}

fn too_many_locks() -> ErrPacket {
	ErrPacket::general(1041, b"HY000", "Out of memory; too many user-level locks held")
}

/// Connection-scoped guard that releases all named locks held by this connection on drop.
pub(crate) struct NamedLockSession {
	locks: Arc<NamedLocks>,
	connection_id: u32,
}

impl NamedLockSession {
	pub(crate) fn new(locks: Arc<NamedLocks>, connection_id: u32) -> Self {
		Self {
			locks,
			connection_id,
		}
	}

	pub(crate) fn locks(&self) -> Arc<NamedLocks> {
		Arc::clone(&self.locks)
	}

	pub(crate) fn connection_id(&self) -> u32 {
		self.connection_id
	}

	/// Release all named locks held by this connection before drop (deterministic KV cleanup on
	/// clean disconnect).
	pub(crate) async fn release_all(&self) {
		self.locks.release_all_locks(self.connection_id).await;
	}
}

impl Drop for NamedLockSession {
	fn drop(&mut self) {
		self.locks.release_all_in_drop(self.connection_id);
	}
}

/// Which MySQL named-lock function a whole-statement `SELECT` calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NamedLockOp {
	GetLock,
	ReleaseLock,
	IsFreeLock,
	IsUsedLock,
	ReleaseAllLocks,
}

/// One argument of a named-lock function call.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum LockArg {
	String(String),
	Number(f64),
	Null,
	/// 0-based positional `?` parameter index.
	Param(usize),
}

/// A parsed whole-statement named-lock call.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NamedLockCall {
	pub(crate) op: NamedLockOp,
	pub(crate) args: Vec<LockArg>,
	pub(crate) column: String,
}

impl NamedLockCall {
	/// Resolve the string lock-name argument at index 0, returning `Ok(None)` for SQL `NULL`.
	pub(crate) fn resolve_name(&self, params: &[Value]) -> Result<Option<String>, ErrPacket> {
		let Some(arg) = self.args.first() else {
			return Ok(None);
		};
		match arg {
			LockArg::Null => Ok(None),
			LockArg::String(s) => Ok(Some(s.clone())),
			LockArg::Number(n) => Ok(Some(n.to_string())),
			LockArg::Param(idx) => {
				let Some(val) = params.get(*idx) else {
					return Ok(None);
				};
				if matches!(val, Value::Null | Value::None) {
					Ok(None)
				} else if let Value::String(s) = val {
					Ok(Some(s.clone()))
				} else if let Value::Number(n) = val {
					Ok(Some(n.to_string()))
				} else if let Value::Bool(b) = val {
					Ok(Some(
						if *b {
							"1"
						} else {
							"0"
						}
						.to_owned(),
					))
				} else {
					Ok(Some(surrealdb_types::ToSql::to_sql(val)))
				}
			}
		}
	}

	/// Resolve the timeout argument at index 1 for `GET_LOCK`: `None` means wait indefinitely
	/// (negative timeout), `Some(Duration)` waits up to that duration.
	pub(crate) fn resolve_timeout(&self, params: &[Value]) -> Result<Option<Duration>, ErrPacket> {
		let Some(arg) = self.args.get(1) else {
			return Ok(Some(Duration::ZERO));
		};
		let secs = match arg {
			LockArg::Null => 0.0,
			LockArg::Number(n) => *n,
			LockArg::String(s) => s.trim().parse::<f64>().unwrap_or(0.0),
			LockArg::Param(idx) => {
				if let Some(Value::Number(Number::Int(i))) = params.get(*idx) {
					*i as f64
				} else if let Some(Value::Number(Number::Float(f))) = params.get(*idx) {
					*f
				} else if let Some(Value::Number(Number::Decimal(d))) = params.get(*idx) {
					d.to_string().parse::<f64>().unwrap_or(0.0)
				} else if let Some(Value::String(s)) = params.get(*idx) {
					s.trim().parse::<f64>().unwrap_or(0.0)
				} else {
					0.0
				}
			}
		};
		if secs < 0.0 || !secs.is_finite() {
			Ok(None)
		} else if secs == 0.0 {
			Ok(Some(Duration::ZERO))
		} else {
			// Cap to a reasonable upper bound to prevent Duration overflow.
			let capped = secs.min(365.0 * 24.0 * 3600.0);
			Ok(Some(Duration::from_secs_f64(capped)))
		}
	}
}

/// Recognise a whole-statement call of a MySQL named-lock function:
/// `SELECT GET_LOCK(name, timeout)`, `SELECT RELEASE_LOCK(name)`, `SELECT IS_FREE_LOCK(name)`,
/// `SELECT IS_USED_LOCK(name)`, or `SELECT RELEASE_ALL_LOCKS()`, with an optional column alias.
pub(crate) fn parse_call(sql: &str) -> Option<NamedLockCall> {
	let trimmed = sql.trim().trim_end_matches(';').trim();
	// Quick prefix filter to avoid parsing non-lock queries twice.
	let upper = trimmed.to_ascii_uppercase();
	if !upper.contains("_LOCK") {
		return None;
	}
	let stmt = surrealdb_mysql::parse_statement(trimmed).ok()?;
	let MyStatement::Select(select) = stmt else {
		return None;
	};
	if select.with.is_some()
		|| select.distinct
		|| select.from.is_some()
		|| select.where_clause.is_some()
		|| !select.group_by.is_empty()
		|| select.having.is_some()
		|| !select.window.is_empty()
		|| !select.order_by.is_empty()
		|| select.limit.is_some()
		|| select.lock.is_some()
		|| select.set_op.is_some()
		|| select.group.is_some()
		|| select.projection.len() != 1
	{
		return None;
	}
	let SelectItem::Expr {
		expr,
		alias,
		span,
		..
	} = &select.projection[0]
	else {
		return None;
	};
	let MyExpr::FunctionCall {
		name,
		args,
		distinct: false,
		over: None,
		..
	} = expr
	else {
		return None;
	};
	let (op, expected_arity) = if name.eq_ignore_ascii_case("get_lock") {
		(NamedLockOp::GetLock, 2)
	} else if name.eq_ignore_ascii_case("release_lock") {
		(NamedLockOp::ReleaseLock, 1)
	} else if name.eq_ignore_ascii_case("is_free_lock") {
		(NamedLockOp::IsFreeLock, 1)
	} else if name.eq_ignore_ascii_case("is_used_lock") {
		(NamedLockOp::IsUsedLock, 1)
	} else if name.eq_ignore_ascii_case("release_all_locks") {
		(NamedLockOp::ReleaseAllLocks, 0)
	} else {
		return None;
	};
	if args.len() != expected_arity {
		return None;
	}
	let mut parsed_args = Vec::with_capacity(args.len());
	for arg in args {
		parsed_args.push(parse_lock_arg(arg)?);
	}
	let column = alias
		.clone()
		.unwrap_or_else(|| trimmed.get(span.start..span.end).unwrap_or(name).trim().to_owned());
	Some(NamedLockCall {
		op,
		args: parsed_args,
		column,
	})
}

fn parse_lock_arg(expr: &MyExpr) -> Option<LockArg> {
	if let MyExpr::Literal(lit, _) = expr {
		if matches!(lit, MyLit::Null) {
			return Some(LockArg::Null);
		} else if let MyLit::String(s) = lit {
			return Some(LockArg::String(s.clone()));
		} else if let MyLit::Integer(i) = lit {
			return Some(LockArg::Number(*i as f64));
		} else if let MyLit::Float(f) = lit {
			return Some(LockArg::Number(*f));
		} else if let MyLit::Decimal(d) = lit {
			return d.parse::<f64>().ok().map(LockArg::Number);
		}
		return None;
	}
	if let MyExpr::UnaryOp {
		op: UnaryOperator::Minus,
		expr: inner,
		..
	} = expr
	{
		return match parse_lock_arg(inner)? {
			LockArg::Number(n) => Some(LockArg::Number(-n)),
			LockArg::String(_) | LockArg::Null | LockArg::Param(_) => None,
		};
	}
	if let MyExpr::UnaryOp {
		op: UnaryOperator::Plus,
		expr: inner,
		..
	} = expr
	{
		return match parse_lock_arg(inner)? {
			LockArg::Number(n) => Some(LockArg::Number(n)),
			LockArg::String(_) | LockArg::Null | LockArg::Param(_) => None,
		};
	}
	if let MyExpr::Param(idx, _) = expr {
		return Some(LockArg::Param(idx.saturating_sub(1)));
	}
	None
}

#[cfg(test)]
mod tests {
	use tokio::task::{JoinHandle, yield_now};
	use tokio::time::{sleep, timeout};

	use super::*;

	#[tokio::test]
	async fn a_hold_whose_lease_is_lost_is_revoked_at_renewal() {
		let ds = Arc::new(Datastore::new("memory").await.expect("datastore"));
		let shutdown = CancellationToken::new();
		let locks = NamedLocks::with_datastore(Arc::clone(&ds), shutdown.clone());
		assert!(locks.try_get_lock_scoped(1, "mysql", "deploy").await.unwrap());
		assert!(locks.try_get_lock_scoped(1, "mysql", "kept").await.unwrap());
		let mut confirmed = HashMap::new();
		locks.renew_leases(&mut confirmed).await;
		assert!(locks.try_get_lock_scoped(1, "mysql", "deploy").await.unwrap());
		// The lease lapses and another node takes the name.
		let owner = locks.state().owners[&1];
		ds.release_named_lease("mysql", "deploy", owner, true, true).await.unwrap();
		let elsewhere = Uuid::new_v4();
		assert!(
			ds.try_acquire_named_lease("mysql", "deploy", elsewhere, 9, true, LEASE_TTL)
				.await
				.unwrap()
		);
		locks.renew_leases(&mut confirmed).await;
		// The connection holds nothing of the name: the release finds another holder, and a take
		// waits for it rather than counting one more hold.
		assert_eq!(locks.release_lock(1, "deploy").await.unwrap(), Some(0));
		assert!(!locks.try_get_lock_scoped(1, "mysql", "deploy").await.unwrap());
		assert_eq!(locks.release_lock(1, "kept").await.unwrap(), Some(1));
		shutdown.cancel();
	}

	#[tokio::test]
	async fn get_release_and_reentrancy_match_mysql_semantics() {
		let locks = Arc::new(NamedLocks::default());
		assert_eq!(locks.is_free_lock("alpha").await.unwrap(), 1);
		assert_eq!(locks.is_used_lock("alpha").await.unwrap(), None);
		assert_eq!(locks.release_lock(1, "alpha").await.unwrap(), None);

		// Connection 1 acquires twice (case-insensitive).
		assert_eq!(
			locks.get_lock(1, "Alpha", Some(Duration::ZERO), std::future::pending()).await.unwrap(),
			Some(1)
		);
		assert_eq!(
			locks.get_lock(1, "ALPHA", Some(Duration::ZERO), std::future::pending()).await.unwrap(),
			Some(1)
		);
		assert_eq!(locks.is_free_lock("alpha").await.unwrap(), 0);
		assert_eq!(locks.is_used_lock("alpha").await.unwrap(), Some(1));

		// Connection 2 times out immediately and cannot release connection 1's lock.
		assert_eq!(
			locks.get_lock(2, "alpha", Some(Duration::ZERO), std::future::pending()).await.unwrap(),
			Some(0)
		);
		assert_eq!(locks.release_lock(2, "alpha").await.unwrap(), Some(0));

		// One release leaves one hold; second release frees the lock.
		assert_eq!(locks.release_lock(1, "alpha").await.unwrap(), Some(1));
		assert_eq!(locks.is_free_lock("alpha").await.unwrap(), 0);
		assert_eq!(locks.release_lock(1, "alpha").await.unwrap(), Some(1));
		assert_eq!(locks.is_free_lock("alpha").await.unwrap(), 1);
		assert_eq!(locks.is_used_lock("alpha").await.unwrap(), None);
	}

	#[tokio::test]
	async fn waiter_acquires_when_holder_drops() {
		let locks = Arc::new(NamedLocks::default());
		let holder = NamedLockSession::new(Arc::clone(&locks), 10);
		assert_eq!(
			locks.get_lock(10, "job", Some(Duration::ZERO), std::future::pending()).await.unwrap(),
			Some(1)
		);
		let waiter = {
			let locks = Arc::clone(&locks);
			tokio::spawn(async move {
				locks
					.get_lock(20, "job", Some(Duration::from_secs(5)), std::future::pending())
					.await
					.unwrap()
			})
		};
		sleep(Duration::from_millis(30)).await;
		assert!(!waiter.is_finished());
		drop(holder);
		assert_eq!(waiter.await.unwrap(), Some(1));
		assert_eq!(locks.is_used_lock("job").await.unwrap(), Some(20));
	}

	/// Start `connection_id` waiting for `name` with no timeout, until it acquires the name or
	/// `abort` fires, and return once its wait is recorded.
	async fn wait_for(
		locks: &Arc<NamedLocks>,
		connection_id: u32,
		name: &'static str,
		abort: CancellationToken,
	) -> JoinHandle<Option<i64>> {
		let waiter = {
			let locks = Arc::clone(locks);
			tokio::spawn(async move {
				locks.get_lock(connection_id, name, None, abort.cancelled_owned()).await.unwrap()
			})
		};
		while !locks.state().waiting.contains_key(&connection_id) {
			assert!(!waiter.is_finished(), "connection {connection_id} took '{name}' at once");
			yield_now().await;
		}
		waiter
	}

	async fn take(locks: &NamedLocks, connection_id: u32, name: &str) {
		assert_eq!(
			locks
				.get_lock(connection_id, name, Some(Duration::ZERO), std::future::pending())
				.await
				.unwrap(),
			Some(1)
		);
	}

	/// The error of `connection_id` waiting for `name` with no timeout, which must fail at once.
	async fn refused_wait(locks: &NamedLocks, connection_id: u32, name: &str) -> ErrPacket {
		let wait = locks.get_lock(connection_id, name, None, std::future::pending());
		timeout(Duration::from_secs(5), wait)
			.await
			.expect("the wait that closes a cycle must not wait")
			.unwrap_err()
	}

	#[tokio::test]
	async fn the_wait_that_closes_a_cycle_fails_with_a_deadlock() {
		let locks = Arc::new(NamedLocks::default());
		take(&locks, 1, "a").await;
		take(&locks, 2, "b").await;
		let first = wait_for(&locks, 1, "b", CancellationToken::new()).await;
		let err = refused_wait(&locks, 2, "A").await;
		assert_eq!((err.error_code, &err.sql_state), (3058, b"HY000"));
		// The refused connection keeps what it holds, and waits for nothing.
		assert_eq!(locks.is_used_lock("b").await.unwrap(), Some(2));
		assert!(!locks.state().waiting.contains_key(&2));
		assert_eq!(locks.release_lock(2, "b").await.unwrap(), Some(1));
		assert_eq!(first.await.unwrap(), Some(1));
	}

	#[tokio::test]
	async fn a_cycle_through_three_connections_is_found() {
		let locks = Arc::new(NamedLocks::default());
		take(&locks, 1, "a").await;
		take(&locks, 2, "b").await;
		take(&locks, 3, "c").await;
		let _first = wait_for(&locks, 1, "b", CancellationToken::new()).await;
		let _second = wait_for(&locks, 2, "c", CancellationToken::new()).await;
		let err = refused_wait(&locks, 3, "a").await;
		assert_eq!(err.error_code, 3058);
	}

	#[tokio::test]
	async fn a_chain_of_waits_without_a_cycle_waits_out_its_timeout() {
		let locks = Arc::new(NamedLocks::default());
		take(&locks, 1, "a").await;
		take(&locks, 2, "b").await;
		let _first = wait_for(&locks, 1, "b", CancellationToken::new()).await;
		// The chain a -> 1 -> b -> 2 ends at a connection that waits for nothing.
		assert_eq!(
			locks
				.get_lock(3, "a", Some(Duration::from_millis(50)), std::future::pending())
				.await
				.unwrap(),
			Some(0)
		);
	}

	#[tokio::test]
	async fn a_wait_that_ends_leaves_no_edge_behind() {
		let locks = Arc::new(NamedLocks::default());
		take(&locks, 1, "a").await;
		take(&locks, 2, "b").await;
		let abort = CancellationToken::new();
		let aborted = wait_for(&locks, 1, "b", abort.clone()).await;
		abort.cancel();
		assert_eq!(aborted.await.unwrap(), None);
		let dropped = wait_for(&locks, 1, "b", CancellationToken::new()).await;
		dropped.abort();
		assert!(dropped.await.unwrap_err().is_cancelled());
		assert!(locks.state().waiting.is_empty());
		// Connection 1 waits for nothing, so connection 2 waiting for `a` closes no cycle.
		assert_eq!(
			locks
				.get_lock(2, "a", Some(Duration::from_millis(50)), std::future::pending())
				.await
				.unwrap(),
			Some(0)
		);
	}

	#[test]
	fn parses_whole_statement_lock_calls() {
		let c = parse_call("SELECT GET_LOCK('my_lock', 10) AS got").unwrap();
		assert_eq!(c.op, NamedLockOp::GetLock);
		assert_eq!(c.column, "got");
		assert_eq!(c.args, vec![LockArg::String("my_lock".into()), LockArg::Number(10.0)]);

		let c = parse_call("SELECT GET_LOCK(?, ?)").unwrap();
		assert_eq!(c.args, vec![LockArg::Param(0), LockArg::Param(1)]);

		let c = parse_call("SELECT RELEASE_ALL_LOCKS()").unwrap();
		assert_eq!(c.op, NamedLockOp::ReleaseAllLocks);
		assert!(c.args.is_empty());

		assert!(parse_call("SELECT GET_LOCK('a', 0) FROM t").is_none());
		assert!(parse_call("SELECT 1, GET_LOCK('a', 0)").is_none());
	}
}
