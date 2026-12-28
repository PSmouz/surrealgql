#![allow(clippy::unwrap_used)]
//! What a transaction keeps about its writes beyond the writes themselves does
//! not grow with the number of records it writes.
//!
//! A transaction notes which tables it has written records of
//! ([`surrealdb_datastore::Transaction::wrote_records_of`]), which is the same
//! for one record as for a million. This binary installs a counting global
//! allocator, so it is its own test target: a global allocator is per binary.
//!
//! The store holds each written key and value, which is what a write costs and
//! is the same for any key of a given length. So the check writes the same
//! number of equally long keys twice, once as the records of a table and once as
//! keys no table's records start with, and compares the bytes each run leaves
//! live. Whatever a transaction keeps per record it writes shows in the
//! difference; what the store keeps cancels.
//!
//! The counter is process-wide, and the memory store runs surrealmx's GC and
//! cleanup workers on their default intervals on threads of their own (the
//! store has no option to stop them). With only cancelled transactions behind
//! them they have next to nothing to reclaim, so what they allocate during a
//! run is far below the allowance of one byte per write, while a copy of each
//! record key kept by the transaction would be tens of bytes per write.

use std::alloc::{GlobalAlloc, Layout, System};
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use surrealdb_catalog::{DatabaseId, NamespaceId};
use surrealdb_cnf::ConfigMap;
use surrealdb_datastore::key::schema::RecordKey;
use surrealdb_datastore::sequences::Sequences;
use surrealdb_datastore::triggers::CommitTriggers;
use surrealdb_datastore::{Key, Transaction, TransactionFactory, TransactionType};
use surrealdb_expr::val::{RecordIdKey, TableName};
use surrealdb_kvs::key::KVKey;

/// Counts the bytes allocated and not yet freed, on every thread.
struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);

// SAFETY: every call is forwarded to `System`, which upholds the contract; the
// counter is updated beside it.
unsafe impl GlobalAlloc for Counting {
	unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
		LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
		unsafe { System.alloc(layout) }
	}

	unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
		LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
		unsafe { System.alloc_zeroed(layout) }
	}

	unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
		LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
		unsafe { System.dealloc(ptr, layout) }
	}

	unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
		LIVE.fetch_add(new_size as i64 - layout.size() as i64, Ordering::Relaxed);
		unsafe { System.realloc(ptr, layout, new_size) }
	}
}

#[global_allocator]
static ALLOC: Counting = Counting;

const NS: NamespaceId = NamespaceId(1);
const DB: DatabaseId = DatabaseId(2);
const WRITES: i64 = 50_000;

/// The key of record `id` of table `t`.
fn record(id: i64) -> Vec<u8> {
	let tb = TableName::from("t");
	let id = RecordIdKey::Number(id);
	RecordKey::new(NS, DB, Cow::Borrowed(&tb), Cow::Borrowed(&id)).encode_key().unwrap().to_vec()
}

/// A key as long as `record(id)` that no table's record prefix starts: the byte
/// after the table's name is not the `*` a record key has there.
fn other(id: i64) -> Vec<u8> {
	let mut key = record(id);
	// `/*{ns}*{db}*{tb}\0*{id}`: the ids are four bytes each and may hold zeros, so the
	// table's name, which starts at byte 12, is where to look for its end.
	let at = 12 + key[12..].iter().position(|&b| b == 0).unwrap() + 1;
	assert_eq!(key[at], b'*');
	key[at] = b'~';
	key
}

/// The bytes left live by writing `WRITES` keys through one transaction, held
/// open, with the keys `key` makes.
async fn retained(tf: &TransactionFactory, sq: &Sequences, key: fn(i64) -> Vec<u8>) -> i64 {
	let tx: Arc<Transaction> = tf.transaction(TransactionType::Write, sq.clone()).await.unwrap();
	// Writes that happen once, whatever the number of keys, settle before the
	// count starts.
	tx.set(Key::from(key(-1)), b"v".to_vec()).await.unwrap();
	let before = LIVE.load(Ordering::SeqCst);
	for id in 0..WRITES {
		tx.set(Key::from(key(id)), b"v".to_vec()).await.unwrap();
	}
	let after = LIVE.load(Ordering::SeqCst);
	tx.cancel().await.unwrap();
	after - before
}

#[tokio::test(flavor = "current_thread")]
async fn a_transaction_keeps_nothing_per_record_it_writes() {
	let builder = surrealdb_kvs_any::Backends::community()
		.new_transaction_builder("mem://", Default::default(), ConfigMap::default())
		.await
		.unwrap();
	let tf = TransactionFactory::new(
		Arc::new(CommitTriggers::new()),
		builder,
		Arc::new(Default::default()),
	);
	let sq = Sequences::new(tf.clone(), uuid::Uuid::new_v4());
	// The first run of each shape pays for what the process allocates once.
	retained(&tf, &sq, record).await;
	retained(&tf, &sq, other).await;
	let records = retained(&tf, &sq, record).await;
	let others = retained(&tf, &sq, other).await;
	assert!(others > 0, "the store holds the keys written, which the count must see");
	// An allowance of one byte per write, far below what a copy of each key costs.
	let extra = records - others;
	assert!(
		extra < WRITES,
		"writing {WRITES} records kept {extra} bytes more than writing {WRITES} other keys: \
		 {records} against {others}"
	);
}
