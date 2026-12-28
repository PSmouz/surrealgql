//! Cluster-wide named lock leases backed by `/!nl{scope}{name}`.
//!
//! Provides optimistic compare-and-swap lease acquisition, renewal, release, and inspection for
//! PostgreSQL advisory locks (exclusive and shared holds) and MySQL user-level named locks across
//! nodes sharing a datastore.

use std::borrow::Cow;
use std::time::Duration;

use anyhow::Result;
use surrealdb_datastore::values::named_lease::{LeaseHolder, NamedLease};
use surrealdb_kvs::TransactionType::Read;
use uuid::Uuid;

use super::{ConditionalWrite, Datastore, commit_conditional_write};
use crate::key::schema::NamedLeaseKey;

/// Maximum optimistic CAS retries on concurrent updates to a single named lease key.
const NAMED_LEASE_WRITE_ATTEMPTS: usize = 16;

impl Datastore {
	/// Attempt to acquire (or refresh) a cluster-wide named lease for `owner` under `(scope,
	/// name)`.
	///
	/// Expired holders are pruned atomically. Exclusive acquisition succeeds when no *other* live
	/// exclusive or shared holder exists; shared acquisition succeeds when no *other* live
	/// exclusive holder exists. Re-acquiring a mode already held by `owner` refreshes its expiry.
	pub async fn try_acquire_named_lease(
		&self,
		scope: &str,
		name: &str,
		owner: Uuid,
		connection_id: u32,
		exclusive: bool,
		ttl: Duration,
	) -> Result<bool> {
		let key = NamedLeaseKey {
			scope: Cow::Borrowed(scope),
			name: Cow::Borrowed(name),
		};
		let ttl_ms = ttl.as_millis().min(i64::MAX as u128) as i64;
		let mut attempt = 1;
		loop {
			let now_ms = self.clock_now().value as i64;
			let expires_at_ms = now_ms.saturating_add(ttl_ms);
			let txn = self.bookkeeping_transaction().await?;
			let current = catch!(txn, txn.get_key(&key, None).await);
			let mut next = current.clone().unwrap_or_default();
			next.prune_expired(now_ms);

			let blocked = if exclusive {
				next.exclusive.as_ref().is_some_and(|h| h.owner != owner)
					|| next.shared.iter().any(|h| h.owner != owner)
			} else {
				next.exclusive.as_ref().is_some_and(|h| h.owner != owner)
			};
			if blocked {
				let _ = txn.cancel().await;
				return Ok(false);
			}

			let holder = LeaseHolder {
				owner,
				connection_id,
				expires_at_ms,
			};
			if exclusive {
				next.exclusive = Some(holder);
			} else if let Some(existing) = next.shared.iter_mut().find(|h| h.owner == owner) {
				*existing = holder;
			} else {
				next.shared.push(holder);
			}

			let write = txn.put_compare_key(&key, &next, current.as_ref()).await;
			let lost = match commit_conditional_write(&txn, write).await? {
				ConditionalWrite::Committed => return Ok(true),
				ConditionalWrite::Superseded => {
					anyhow::Error::new(crate::kvs::Error::TransactionConditionNotMet)
				}
				ConditionalWrite::Conflicted(e) => e,
			};
			if attempt == NAMED_LEASE_WRITE_ATTEMPTS {
				return Err(lost);
			}
			attempt += 1;
		}
	}

	/// Release `owner`'s exclusive and/or shared hold on `(scope, name)`.
	///
	/// Deletes the key when no live holders remain; otherwise updates it in place via CAS.
	pub async fn release_named_lease(
		&self,
		scope: &str,
		name: &str,
		owner: Uuid,
		release_exclusive: bool,
		release_shared: bool,
	) -> Result<()> {
		if !release_exclusive && !release_shared {
			return Ok(());
		}
		let key = NamedLeaseKey {
			scope: Cow::Borrowed(scope),
			name: Cow::Borrowed(name),
		};
		let mut attempt = 1;
		loop {
			let now_ms = self.clock_now().value as i64;
			let txn = self.bookkeeping_transaction().await?;
			let Some(current) = catch!(txn, txn.get_key(&key, None).await) else {
				let _ = txn.cancel().await;
				return Ok(());
			};
			let mut next = current.clone();
			next.prune_expired(now_ms);
			if release_exclusive && next.exclusive.as_ref().is_some_and(|h| h.owner == owner) {
				next.exclusive = None;
			}
			if release_shared {
				next.shared.retain(|h| h.owner != owner);
			}
			if next == current {
				let _ = txn.cancel().await;
				return Ok(());
			}
			let write = if next.is_empty() {
				txn.del_compare_key(&key, Some(&current)).await
			} else {
				txn.put_compare_key(&key, &next, Some(&current)).await
			};
			let lost = match commit_conditional_write(&txn, write).await? {
				ConditionalWrite::Committed => return Ok(()),
				ConditionalWrite::Superseded => {
					anyhow::Error::new(crate::kvs::Error::TransactionConditionNotMet)
				}
				ConditionalWrite::Conflicted(e) => e,
			};
			if attempt == NAMED_LEASE_WRITE_ATTEMPTS {
				return Err(lost);
			}
			attempt += 1;
		}
	}

	/// Extend the lease expiration for any exclusive or shared hold owned by `owner` on
	/// `(scope, name)`.
	///
	/// Returns whether `owner` still holds the lease: `false` when the lease is absent or holds no
	/// unexpired entry of `owner`, which then holds nothing it may act on, since an expired hold
	/// may already have been granted to another owner. Nothing is written in that case.
	pub async fn renew_named_lease(
		&self,
		scope: &str,
		name: &str,
		owner: Uuid,
		connection_id: u32,
		ttl: Duration,
	) -> Result<bool> {
		let key = NamedLeaseKey {
			scope: Cow::Borrowed(scope),
			name: Cow::Borrowed(name),
		};
		let ttl_ms = ttl.as_millis().min(i64::MAX as u128) as i64;
		let mut attempt = 1;
		loop {
			let now_ms = self.clock_now().value as i64;
			let expires_at_ms = now_ms.saturating_add(ttl_ms);
			let txn = self.bookkeeping_transaction().await?;
			let Some(current) = catch!(txn, txn.get_key(&key, None).await) else {
				let _ = txn.cancel().await;
				return Ok(false);
			};
			let mut next = current.clone();
			next.prune_expired(now_ms);
			let mut touched = false;
			if let Some(ex) = &mut next.exclusive
				&& ex.owner == owner
			{
				ex.connection_id = connection_id;
				ex.expires_at_ms = expires_at_ms;
				touched = true;
			}
			for sh in &mut next.shared {
				if sh.owner == owner {
					sh.connection_id = connection_id;
					sh.expires_at_ms = expires_at_ms;
					touched = true;
				}
			}
			if !touched {
				let _ = txn.cancel().await;
				return Ok(false);
			}
			let write = txn.put_compare_key(&key, &next, Some(&current)).await;
			let lost = match commit_conditional_write(&txn, write).await? {
				ConditionalWrite::Committed => return Ok(true),
				ConditionalWrite::Superseded => {
					anyhow::Error::new(crate::kvs::Error::TransactionConditionNotMet)
				}
				ConditionalWrite::Conflicted(e) => e,
			};
			if attempt == NAMED_LEASE_WRITE_ATTEMPTS {
				return Err(lost);
			}
			attempt += 1;
		}
	}

	/// Read the live (unexpired) state of a named lease under `(scope, name)`.
	///
	/// Returns `None` when the key is absent or all recorded holders have expired.
	pub async fn inspect_named_lease(&self, scope: &str, name: &str) -> Result<Option<NamedLease>> {
		let key = NamedLeaseKey {
			scope: Cow::Borrowed(scope),
			name: Cow::Borrowed(name),
		};
		let now_ms = self.clock_now().value as i64;
		let txn = self.transaction(Read).await?;
		let stored = catch!(txn, txn.get_key(&key, None).await);
		let _ = txn.cancel().await;
		let Some(mut lease) = stored else {
			return Ok(None);
		};
		lease.prune_expired(now_ms);
		Ok((!lease.is_empty()).then_some(lease))
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use uuid::Uuid;

	use crate::kvs::Datastore;

	#[tokio::test]
	async fn exclusive_and_shared_leases_enforce_compatibility_and_release() {
		let ds = Datastore::new("memory").await.unwrap();
		let owner_a = Uuid::new_v4();
		let owner_b = Uuid::new_v4();
		let ttl = Duration::from_secs(30);

		// Exclusive lock blocks both exclusive and shared from another owner.
		assert!(
			ds.try_acquire_named_lease("pg:t/d", "big:1", owner_a, 10, true, ttl).await.unwrap()
		);
		assert!(
			!ds.try_acquire_named_lease("pg:t/d", "big:1", owner_b, 20, true, ttl).await.unwrap()
		);
		assert!(
			!ds.try_acquire_named_lease("pg:t/d", "big:1", owner_b, 20, false, ttl).await.unwrap()
		);
		// Same owner can also take shared alongside exclusive.
		assert!(
			ds.try_acquire_named_lease("pg:t/d", "big:1", owner_a, 10, false, ttl).await.unwrap()
		);

		let live = ds.inspect_named_lease("pg:t/d", "big:1").await.unwrap().unwrap();
		assert_eq!(live.exclusive.as_ref().map(|h| h.connection_id), Some(10));
		assert_eq!(live.shared.len(), 1);

		// Releasing exclusive leaves shared held by owner_a: owner_b can now take shared, not
		// exclusive.
		ds.release_named_lease("pg:t/d", "big:1", owner_a, true, false).await.unwrap();
		assert!(
			!ds.try_acquire_named_lease("pg:t/d", "big:1", owner_b, 20, true, ttl).await.unwrap()
		);
		assert!(
			ds.try_acquire_named_lease("pg:t/d", "big:1", owner_b, 20, false, ttl).await.unwrap()
		);

		// Releasing both shared holders deletes the key.
		ds.release_named_lease("pg:t/d", "big:1", owner_a, false, true).await.unwrap();
		ds.release_named_lease("pg:t/d", "big:1", owner_b, false, true).await.unwrap();
		assert!(ds.inspect_named_lease("pg:t/d", "big:1").await.unwrap().is_none());
	}

	#[tokio::test]
	async fn expired_lease_is_reclaimed_by_next_acquirer() {
		let ds = Datastore::new("memory").await.unwrap();
		let owner_a = Uuid::new_v4();
		let owner_b = Uuid::new_v4();

		// Zero TTL expires immediately.
		assert!(
			ds.try_acquire_named_lease("mysql:t", "deploy", owner_a, 1, true, Duration::ZERO)
				.await
				.unwrap()
		);
		assert!(ds.inspect_named_lease("mysql:t", "deploy").await.unwrap().is_none());
		assert!(
			ds.try_acquire_named_lease(
				"mysql:t",
				"deploy",
				owner_b,
				2,
				true,
				Duration::from_secs(30),
			)
			.await
			.unwrap()
		);
		let live = ds.inspect_named_lease("mysql:t", "deploy").await.unwrap().unwrap();
		assert_eq!(live.exclusive.as_ref().map(|h| h.owner), Some(owner_b));
	}

	#[tokio::test]
	async fn renewal_reports_whether_the_owner_still_holds_the_lease() {
		let ds = Datastore::new("memory").await.unwrap();
		let owner_a = Uuid::new_v4();
		let owner_b = Uuid::new_v4();
		let ttl = Duration::from_secs(30);
		assert!(
			ds.try_acquire_named_lease("pg:t/d", "big:2", owner_a, 1, true, ttl).await.unwrap()
		);
		assert!(ds.renew_named_lease("pg:t/d", "big:2", owner_a, 1, ttl).await.unwrap());
		// Another owner, and an owner whose hold is gone, hold nothing to renew.
		assert!(!ds.renew_named_lease("pg:t/d", "big:2", owner_b, 2, ttl).await.unwrap());
		ds.release_named_lease("pg:t/d", "big:2", owner_a, true, true).await.unwrap();
		assert!(!ds.renew_named_lease("pg:t/d", "big:2", owner_a, 1, ttl).await.unwrap());
		// A hold that expired is not renewed, though no other owner has taken it.
		assert!(
			ds.try_acquire_named_lease("pg:t/d", "big:3", owner_a, 1, true, Duration::ZERO)
				.await
				.unwrap()
		);
		assert!(!ds.renew_named_lease("pg:t/d", "big:3", owner_a, 1, ttl).await.unwrap());
	}
}
