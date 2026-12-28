//! Versioned reads must treat a key deleted at or before the read version as
//! absent: `keys`, `keysr`, `scan`, `scanr` and `count` as of the same version
//! must agree on the live key set.
#![cfg(not(target_family = "wasm"))]
#![allow(clippy::unwrap_used)]

use std::env::temp_dir;
use std::fs::remove_dir_all;
use std::process;
use std::time::Duration;

use chrono::Utc;
use surrealdb_kvs::{KeyRange, TransactionType};
use surrealdb_kvs_surrealkv::{Datastore, SurrealKvConfig};
use tokio::time::sleep;

const TOTAL: usize = 120;
const DELETED: usize = 40;

fn key(i: usize) -> Vec<u8> {
	format!("k{i:04}").into_bytes()
}

/// SurrealKV stamps commits with wall-clock nanoseconds, which is also how a
/// SurrealQL `VERSION d'...'` datetime is converted into a read version.
async fn now(_ds: &Datastore) -> u64 {
	now_nanos() as u64
}

#[tokio::test(flavor = "multi_thread")]
async fn versioned_reads_hide_keys_deleted_before_the_version() {
	let dir =
		temp_dir().join(format!("skv-versioned-tombstones-{}-{}", process::id(), now_nanos()));
	let config = SurrealKvConfig {
		versioned: true,
		..Default::default()
	};
	let ds = Datastore::new(dir.to_str().unwrap(), config).await.unwrap();
	let rng = || KeyRange::from(&b"k"[..]..&b"l"[..]);

	// Write TOTAL keys.
	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	for i in 0..TOTAL {
		tx.set(key(i).as_slice().into(), b"v".to_vec()).await.unwrap();
	}
	tx.commit().await.unwrap();
	sleep(Duration::from_millis(5)).await;
	let before_delete = now(&ds).await;
	sleep(Duration::from_millis(5)).await;

	// Delete the first DELETED keys.
	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	for i in 0..DELETED {
		tx.del(key(i).as_slice().into()).await.unwrap();
	}
	tx.commit().await.unwrap();
	sleep(Duration::from_millis(5)).await;
	let after_delete = now(&ds).await;

	let tx = ds.transaction(TransactionType::Read).await.unwrap();
	let mut report = Vec::new();
	for (label, version, expected) in
		[("before delete", before_delete, TOTAL), ("after delete", after_delete, TOTAL - DELETED)]
	{
		let v = Some(version);
		let count = tx.count(rng(), v).await.unwrap();
		let keys = tx.keys(rng(), u32::MAX, 0, v).await.unwrap().keys.len();
		let keysr = tx.keysr(rng(), u32::MAX, 0, v).await.unwrap().keys.len();
		let scan = tx.scan(rng(), u32::MAX, 0, v).await.unwrap().values.len();
		let scanr = tx.scanr(rng(), u32::MAX, 0, v).await.unwrap().values.len();
		let get_deleted = tx.get(key(0).as_slice().into(), v).await.unwrap().is_some();
		println!(
			"{label}: expected={expected} count={count} keys={keys} keysr={keysr} scan={scan} scanr={scanr} get(k0000).is_some={get_deleted}"
		);
		report.push((label, expected, count, keys, keysr, scan, scanr));
	}
	let unversioned = tx.keys(rng(), u32::MAX, 0, None).await.unwrap().keys.len();
	println!("current (no version): keys={unversioned}");
	tx.cancel().await.unwrap();
	ds.shutdown().await.unwrap();
	let _ = remove_dir_all(&dir);

	for (label, expected, count, keys, keysr, scan, scanr) in report {
		assert_eq!(count, expected, "count {label}");
		assert_eq!(keys, expected, "keys {label}");
		assert_eq!(keysr, expected, "keysr {label}");
		assert_eq!(scan, expected, "scan {label}");
		assert_eq!(scanr, expected, "scanr {label}");
	}
}

fn now_nanos() -> u128 {
	Utc::now().timestamp_nanos_opt().unwrap() as u128
}
