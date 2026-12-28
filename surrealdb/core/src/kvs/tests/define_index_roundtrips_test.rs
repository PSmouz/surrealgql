//! Storage transactions and serial round trips of a blocking `DEFINE INDEX` on an
//! empty table.
//!
//! A blocking build runs the index's whole build lifecycle before the statement
//! answers, and every step of it is a transaction of its own. On a store where a
//! transaction's reads and its commit each cost a network round trip, that count
//! is the statement's latency, whatever the table holds. These tests run the
//! statement on a datastore whose transactions are wrapped by
//! [`latency`](super::latency), on both build shapes: one that leaves builds to
//! passes its host drives, where the statement runs the build on its own task
//! and awaits it once its definition has committed, and one that runs every
//! build on a task of its own. They bound the begins, commits and serial round
//! trips of the statement, check the index is ready from a finished build when
//! it answers, that it can then be removed and defined again, that it serves the
//! records written after it, and that a rebuild over them indexes them again.
//!
//! Run with `-- --nocapture` to print the counts; set `SURREAL_RT_TRACE=1` to
//! print every counted operation.
#![allow(clippy::unwrap_used)]

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use surrealdb_types::ToSql;

use super::latency::{Class, LatencyComposer, LatencyStats, Profile, RoundTrips};
use crate::dbs::Session;
use crate::kvs::index::waiting_heartbeats;
use crate::kvs::{Builder, Datastore};

/// The most transactions a blocking `DEFINE INDEX` on an empty table may open,
/// its own included, besides its build's waiting heartbeats.
const MAX_BEGINS: u64 = 24;

/// The most transactions a blocking `DEFINE INDEX` on an empty table may commit,
/// its own included, besides its build's waiting heartbeats.
const MAX_COMMITS: u64 = 12;

/// The most serial storage round trips a blocking `DEFINE INDEX` on an empty
/// table may wait for, besides its build's waiting heartbeats.
const MAX_ROUNDS: u64 = 89;

/// The serial round trips one ownership heartbeat may add: its read of the
/// build state, its compare-and-set and its commit (a begin is not a round of
/// its own).
const HEARTBEAT_ROUNDS: u64 = 3;

/// Execute `sql`, failing on any error, and return every result as SurrealQL.
async fn run(ds: &Datastore, ses: &Session, sql: &str) -> String {
	let mut out = String::new();
	for r in ds.execute(sql, ses, None).await.unwrap() {
		match r.result {
			Ok(v) => writeln!(out, "{}", v.to_sql()).unwrap(),
			Err(e) => panic!("{sql}: {e:?}"),
		}
	}
	out
}

/// A memory datastore from `builder` whose transactions count into `stats`,
/// with a namespace and database to work in.
async fn open(builder: Builder, stats: &Arc<LatencyStats>) -> (Arc<Datastore>, Session) {
	let ds = builder
		.build_with_factory_path("memory", LatencyComposer(Arc::clone(stats)))
		.await
		.unwrap();
	let ses = Session::owner().with_ns("t").with_db("t");
	run(&ds, &ses, "DEFINE NAMESPACE t; DEFINE DATABASE t;").await;
	(ds, ses)
}

/// The counters of `sql` alone, run inside the measurement window at 1 ms per
/// round trip, with the operation trace when `SURREAL_RT_TRACE` is set.
async fn measure(
	ds: &Datastore,
	ses: &Session,
	stats: &LatencyStats,
	sql: &str,
) -> (RoundTrips, String) {
	let tracing = std::env::var_os("SURREAL_RT_TRACE").is_some();
	stats.set_profile(Profile::Forward);
	stats.set_latency(Duration::from_millis(1));
	stats.reset();
	stats.set_tracing(tracing);
	stats.set_enabled(true);
	run(ds, ses, sql).await;
	stats.set_enabled(false);
	stats.set_tracing(false);
	let counted = stats.snapshot();
	let mut trace = String::new();
	for e in stats.take_trace() {
		writeln!(trace, "  r{} {} {} {}", e.round, e.class.name(), e.category.name(), e.key)
			.unwrap();
	}
	(counted, trace)
}

/// Defines an index on each of three new empty tables, checking each
/// statement's counts against the bounds and that its index is ready from a
/// finished build when it answers; then removes and redefines one, writes
/// records and finds them through an index, and rebuilds that index over them.
async fn check_empty_table_definitions(shape: &str, builder: fn() -> Builder) {
	let stats = LatencyStats::new();
	let (ds, ses) = open(builder(), &stats).await;
	for i in 0..3 {
		run(&ds, &ses, &format!("DEFINE TABLE e{i} SCHEMALESS;")).await;
		let heartbeats_before = waiting_heartbeats::count(ds.id());
		let (counted, trace) =
			measure(&ds, &ses, &stats, &format!("DEFINE INDEX e{i}_a ON e{i} FIELDS a;")).await;
		// A build waiting for its statement to close heartbeats on a timer, so a
		// runner that stalls the close adds transactions that are not the build's.
		let heartbeats = waiting_heartbeats::count(ds.id()) - heartbeats_before;
		let (begins, commits) = (counted.class(Class::Begin), counted.class(Class::Commit));
		println!(
			"{shape}: DEFINE INDEX #{i} on an empty table: {begins} begins, {commits} commits, \
			 {} serial round trips, {heartbeats} waiting heartbeats",
			counted.rounds
		);
		if !trace.is_empty() {
			print!("{trace}");
		}
		let (max_begins, max_commits, max_rounds) = (
			MAX_BEGINS + heartbeats,
			MAX_COMMITS + heartbeats,
			MAX_ROUNDS + heartbeats * HEARTBEAT_ROUNDS,
		);
		assert!(begins <= max_begins, "{shape}: {begins} transactions, over {max_begins}");
		assert!(commits <= max_commits, "{shape}: {commits} commits, over {max_commits}");
		assert!(
			counted.rounds <= max_rounds,
			"{shape}: {} serial round trips, over {max_rounds}",
			counted.rounds
		);
		let info = run(&ds, &ses, &format!("INFO FOR INDEX e{i}_a ON e{i};")).await;
		// `initial` is reported only from a build state, so this tells a finished
		// build from an index whose build state is missing, which reads as ready too.
		assert!(
			info.contains("initial: 0") && info.contains("status: 'ready'"),
			"{shape}: index not ready from a finished build: {info}"
		);
	}
	// A finished build leaves nothing behind that stops the index being removed
	// and defined again.
	run(&ds, &ses, "REMOVE INDEX e0_a ON e0; DEFINE INDEX e0_a ON e0 FIELDS a;").await;
	let info = run(&ds, &ses, "INFO FOR INDEX e0_a ON e0;").await;
	assert!(
		info.contains("initial: 0") && info.contains("status: 'ready'"),
		"{shape}: redefined index not ready from a finished build: {info}"
	);
	// The index serves the records written once it is defined.
	run(&ds, &ses, "CREATE e1:1 SET a = 1; CREATE e1:2 SET a = 2;").await;
	let found = run(&ds, &ses, "SELECT VALUE id FROM e1 WITH INDEX e1_a WHERE a = 1;").await;
	assert_eq!(found.trim(), "[e1:1]", "{shape}: written record not found through the index");
	// A rebuild over records starts a later generation, which clears what the
	// first one left and indexes every record again.
	run(&ds, &ses, "REBUILD INDEX e1_a ON e1;").await;
	let info = run(&ds, &ses, "INFO FOR INDEX e1_a ON e1;").await;
	assert!(
		info.contains("initial: 2") && info.contains("status: 'ready'"),
		"{shape}: rebuilt index not ready over both records: {info}"
	);
	let found = run(&ds, &ses, "SELECT VALUE id FROM e1 WITH INDEX e1_a WHERE a = 2;").await;
	assert_eq!(found.trim(), "[e1:2]", "{shape}: rebuilt index lost a record");
}

#[tokio::test(flavor = "multi_thread")]
async fn blocking_define_index_on_an_empty_table_host_driven() {
	check_empty_table_definitions("host-driven", Builder::host_driven).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn blocking_define_index_on_an_empty_table_spawned() {
	check_empty_table_definitions("spawned", || Builder::new().without_maintenance_tasks()).await;
}
