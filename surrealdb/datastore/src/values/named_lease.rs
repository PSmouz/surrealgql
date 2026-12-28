//! Cluster-wide named lock leases stored under `/!nl{scope}{name}`.
//!
//! Backs PostgreSQL advisory locks (exclusive and shared holds) and MySQL named user-level locks
//! (`GET_LOCK` / `RELEASE_LOCK` / `IS_FREE_LOCK` / `IS_USED_LOCK`) across nodes sharing a KV
//! datastore. Each holder entry carries an expiration timestamp so crashed or partitioned nodes
//! never wedge locks permanently.

use revision::revisioned;
use surrealdb_kvs::impl_kv_value_revisioned;
use uuid::Uuid;

/// One live holder of a cluster-wide named lease.
#[revisioned(revision = 1)]
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct LeaseHolder {
	/// Globally unique owner identifier (one per SQL connection / session).
	pub owner: Uuid,
	/// Connection / backend ID reported by inspection functions (`IS_USED_LOCK`).
	pub connection_id: u32,
	/// Wall-clock expiration in milliseconds since the UNIX epoch.
	pub expires_at_ms: i64,
}

/// Persisted state of a single cluster-wide named lock under `/!nl{scope}{name}`.
#[revisioned(revision = 1)]
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct NamedLease {
	/// Current exclusive holder, if any.
	pub exclusive: Option<LeaseHolder>,
	/// Current shared holders (used by PostgreSQL shared advisory locks).
	pub shared: Vec<LeaseHolder>,
}

impl NamedLease {
	/// Remove any holders whose lease has expired at `now_ms`.
	pub fn prune_expired(&mut self, now_ms: i64) {
		if let Some(ex) = &self.exclusive
			&& ex.expires_at_ms <= now_ms
		{
			self.exclusive = None;
		}
		self.shared.retain(|h| h.expires_at_ms > now_ms);
	}

	/// Whether no live exclusive or shared holders remain.
	pub fn is_empty(&self) -> bool {
		self.exclusive.is_none() && self.shared.is_empty()
	}
}

impl_kv_value_revisioned!(NamedLease);
