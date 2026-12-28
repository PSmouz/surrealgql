#![recursion_limit = "256"]
// The crate's `allocator` feature installs the crate's own global allocator, and a binary has one,
// so with it this harness compiles to nothing.
#![cfg(not(feature = "allocator"))]
//! The peak live heap of one small write does not grow with the catalogue of its database.
//!
//! The write is an `UPSERT` of a computed record id into a table the database does not define. The
//! check runs once against an empty database and once against one defining many tables with many
//! fields each, in a datastore whose store is not the sole writer (the shared-store protocol an
//! embedded backend reports by default), and compares the two peaks.
//!
//! `write_peak_vs_catalogue` (ignored) prints the peak for each catalogue size:
//!
//! ```text
//! cargo test --locked -p surrealdb-core --test write_catalogue_memory -- --ignored --nocapture --test-threads 1
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::runtime::Builder;

/// Counts the bytes live at once, on every thread, while a measurement is open.
struct Counting;

static ENABLED: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);

fn track(delta: i64) {
	let now = LIVE.fetch_add(delta, Ordering::Relaxed) + delta;
	if ENABLED.load(Ordering::Relaxed) {
		PEAK.fetch_max(now, Ordering::Relaxed);
	}
}

unsafe impl GlobalAlloc for Counting {
	unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
		track(layout.size() as i64);
		// SAFETY: forwarded unchanged from the caller's contract.
		unsafe { System.alloc(layout) }
	}
	unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
		track(layout.size() as i64);
		// SAFETY: forwarded unchanged from the caller's contract.
		unsafe { System.alloc_zeroed(layout) }
	}
	unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
		track(-(layout.size() as i64));
		// SAFETY: forwarded unchanged from the caller's contract.
		unsafe { System.dealloc(ptr, layout) }
	}
	unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
		track(new_size as i64 - layout.size() as i64);
		// SAFETY: forwarded unchanged from the caller's contract.
		unsafe { System.realloc(ptr, layout, new_size) }
	}
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The DDL that defines `tables` tables, each with `fields` fields.
fn catalogue(tables: usize, fields: usize) -> String {
	let mut sql = String::new();
	for t in 0..tables {
		sql.push_str(&format!("DEFINE TABLE t{t} SCHEMAFULL;\n"));
		for f in 0..fields.saturating_sub(1) {
			sql.push_str(&format!("DEFINE FIELD f{f} ON t{t} TYPE option<string>;\n"));
		}
		if fields > 0 {
			sql.push_str(&format!(
				"DEFINE FIELD created_at ON t{t} TYPE datetime DEFAULT time::now();\n"
			));
		}
	}
	sql
}

async fn run(ds: &Datastore, session: &Session, sql: &str) {
	for r in ds.execute(sql, session, None).await.expect("query runs") {
		if let Err(e) = &r.result {
			panic!("`{sql}` failed: {e}");
		}
	}
}

/// Peak bytes above the baseline while one UPSERT of a computed record id runs, after a warm-up
/// UPSERT of another, over a database of `tables` tables with `fields` fields each.
async fn upsert_peak(tables: usize, fields: usize) -> i64 {
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.build_with_path("memory")
		.await
		.expect("datastore");
	// The store is not the sole writer: the shared-store protocol, which turns off the shared
	// catalogue-epoch cache, as a backend that does not report `sole_writer` does.
	ds.commit_triggers().assume_shared_store();
	let session = Session::owner().with_ns("test").with_db("test");
	run(&ds, &Session::owner(), "DEFINE NS test; USE NS test; DEFINE DB test;").await;
	if tables > 0 {
		run(&ds, &session, &catalogue(tables, fields)).await;
	}
	run(&ds, &session, "UPSERT type::record('_bench_tmp', 'p0') CONTENT { k: 0 };").await;
	let base = LIVE.load(Ordering::SeqCst);
	PEAK.store(base, Ordering::SeqCst);
	ENABLED.store(true, Ordering::SeqCst);
	run(&ds, &session, "UPSERT type::record('_bench_tmp', 'p1') CONTENT { k: 1 };").await;
	ENABLED.store(false, Ordering::SeqCst);
	PEAK.load(Ordering::SeqCst) - base
}

/// Runs `body` on a thread with a stack large enough for the engine's futures in a debug build.
fn with_big_stack<F, Fut>(body: F)
where
	F: FnOnce() -> Fut + Send + 'static,
	Fut: std::future::Future<Output = ()>,
{
	std::thread::Builder::new()
		.stack_size(256 << 20)
		.spawn(move || {
			Builder::new_current_thread().enable_all().build().expect("runtime").block_on(body());
		})
		.expect("thread")
		.join()
		.expect("measurement ran");
}

/// The write's peak must stay within this many bytes of the empty database's.
const SLACK: i64 = 1024 * 1024;

#[test]
fn an_upsert_into_an_unrelated_table_does_not_grow_with_the_catalogue() {
	with_big_stack(|| async {
		let empty = upsert_peak(0, 0).await;
		let wide = upsert_peak(191, 11).await;
		assert!(
			wide - empty < SLACK,
			"one UPSERT peaked at {} KB over an empty database's {} KB with 191 tables of 11 \
			 fields; it must not scale with the catalogue",
			wide / 1024,
			empty / 1024,
		);
	});
}

#[test]
#[ignore = "a measurement, not a check"]
fn write_peak_vs_catalogue() {
	with_big_stack(|| async {
		for (tables, fields) in [(0, 0), (50, 0), (191, 0), (191, 11), (1, 2101)] {
			let peak = upsert_peak(tables, fields).await;
			println!(
				"tables={tables:<4} fields/table={fields:<5} peak={:>8.3} MB",
				peak as f64 / 1_048_576.0
			);
		}
	});
}
