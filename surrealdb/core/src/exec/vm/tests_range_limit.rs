//! A `LIMIT` on a record-id range bounds what the scan reads from storage, not
//! only what it returns.
//!
//! Each test counts the keys a read transaction reads while running one
//! statement, on two datastores that differ only in how many records the range
//! holds. A scan that stops at its limit reads the same keys on both; a scan
//! that reads the range before cutting it to the limit reads more on the
//! larger one.

use std::sync::Arc;

use surrealdb_kvs::consts::NORMAL_BATCH_SIZE;
use surrealdb_types::ToSql;

use crate::exec::operators::test_util::TestDb;
use crate::kvs::TransactionType;
use crate::kvs::request::QueryRequest;

/// The records of `bucket_file` whose ids are `[bytes, int, bytes]`, the
/// shape of surrealdb/surrealdb#7474, all inside the range `[b"31"]..[b"39"]`, in key order by
/// `$i`.
fn files(rows: usize) -> String {
	format!(
		"INSERT INTO bucket_file (array::map(<array> 0..{rows}, |$i| {{
			id: [<bytes> <string> (10000 + $i), 0, <bytes> 'x'], host: 'example.com'
		}})) RETURN NONE;"
	)
}

/// The keys a read transaction reads running `sql` over `rows` records.
async fn keys_read(rows: usize, sql: &str) -> u64 {
	let db = TestDb::quiescent(&files(rows), false).await;
	let txn = db.datastore().transaction(TransactionType::Read).await.expect("a transaction");
	let session = TestDb::owner();
	let request = QueryRequest::new(sql, &session).with_transaction(Arc::clone(&txn));
	db.datastore().run(request).await.expect("the request runs");
	let read = txn.metrics_snapshot_for_test().keys_read;
	txn.cancel().await.expect("the transaction ends");
	read
}

#[tokio::test]
async fn a_limited_record_id_range_reads_no_more_of_a_larger_range() {
	for sql in [
		"SELECT * FROM bucket_file:[b\"31\"]..[b\"39\"] LIMIT 3;",
		"SELECT id FROM bucket_file:[b\"31\"]..[b\"39\"] LIMIT 3;",
		"SELECT * FROM bucket_file:[b\"31\"]..[b\"39\"] START 5 LIMIT 3;",
	] {
		let small = keys_read(100, sql).await;
		let large = keys_read(5000, sql).await;
		assert_eq!(
			small, large,
			"{sql}: read {small} keys over 100 records and {large} over 5000, so the scan read \
			 past its limit"
		);
	}
}

/// An id filter over a table scan, the report's second form, stops at its first
/// match: the table holds the match fiftieth, and the scan reads no more of a
/// table four times the size. Both tables are larger than a cursor batch, so
/// what a batch reads past the match is the same on both.
#[tokio::test]
async fn a_limited_id_filter_over_a_table_scan_reads_no_more_of_a_larger_table() {
	let batch = NORMAL_BATCH_SIZE as usize;
	let sql = "SELECT id FROM bucket_file WHERE id >= bucket_file:[b\"3130303439\", NONE] LIMIT 1;";
	let small = keys_read(2 * batch, sql).await;
	let large = keys_read(8 * batch, sql).await;
	assert_eq!(
		small,
		large,
		"read {small} keys over {} records and {large} over {}, so the scan read past its first \
		 match",
		2 * batch,
		8 * batch
	);
	// Without the limit the same filter reads the whole table, so the count
	// tells the two tables apart.
	let unlimited = "SELECT id FROM bucket_file WHERE id >= bucket_file:[b\"3130303439\", NONE];";
	let small = keys_read(2 * batch, unlimited).await;
	let large = keys_read(8 * batch, unlimited).await;
	assert!(large >= small + 6 * batch as u64 - 1, "read {small} keys and {large} without a limit");
}

/// Control for the tests above: the same range without a limit reads every
/// record, so the key count does tell the two datastores apart.
#[tokio::test]
async fn an_unlimited_record_id_range_reads_every_record() {
	let sql = "SELECT * FROM bucket_file:[b\"31\"]..[b\"39\"];";
	let small = keys_read(100, sql).await;
	let large = keys_read(5000, sql).await;
	assert!(large >= small + 4900, "read {small} keys over 100 records and {large} over 5000");
}

fn numbered_rows(rows: usize) -> String {
	format!(
		"INSERT INTO big (array::map(<array> 0..{rows}, |$i| {{
			id: $i, n: $i, payload: 'record'
		}})) RETURN NONE;"
	)
}

async fn run_recording_chunks(
	db: &TestDb,
	sql: &str,
) -> (Vec<Result<surrealdb_types::Value, surrealdb_types::Error>>, Vec<u32>, usize) {
	super::fuel::refill(4096);
	super::host::RECORDS_SCANNED.with(|scanned| scanned.set(0));
	super::host::CURSOR_CHUNKS.with(|chunks| chunks.borrow_mut().clear());
	let session = TestDb::owner();
	let responses = db.datastore().execute(sql, &session, None).await.expect("the request runs");
	let results = responses.into_iter().map(|r| r.result).collect();
	let chunks = super::host::CURSOR_CHUNKS.with(|chunks| chunks.borrow().clone());
	let scanned = super::host::RECORDS_SCANNED.with(std::cell::Cell::get);
	(results, chunks, scanned)
}

/// Unfiltered `LIMIT`, `START` + `LIMIT`, and `ONLY` table scans size their
/// initial storage cursor read to the rows the clause needs rather than
/// requesting `NORMAL_BATCH_SIZE` upfront.
#[tokio::test]
async fn limited_and_only_table_scans_size_initial_cursor_chunk_to_requested_rows() {
	let db = TestDb::quiescent(&numbered_rows(20), false).await;

	for (sql, expected_first_chunk, expected_scanned) in [
		("SELECT VALUE id FROM big LIMIT 1;", 1u32, 1usize),
		("SELECT * FROM big LIMIT 1;", 1, 1),
		("SELECT VALUE id FROM big START 2 LIMIT 1;", 3, 3),
		("SELECT * FROM ONLY big LIMIT 1;", 1, 1),
		("SELECT (SELECT VALUE id FROM big LIMIT 1) AS first FROM ONLY [1];", 1, 1),
		// Host-step expression forces the decoded `kv_scan_stream` path rather than `in_place`.
		("SELECT VALUE id FROM big WHERE sleep(0ns) IS NONE LIMIT 1;", 1, 1),
	] {
		let (results, chunks, scanned) = run_recording_chunks(&db, sql).await;
		assert!(results[0].is_ok(), "{sql} failed: {:?}", results[0]);
		assert_eq!(
			chunks,
			vec![expected_first_chunk],
			"{sql}: expected single storage chunk of {expected_first_chunk}, got {chunks:?}"
		);
		assert_eq!(scanned, expected_scanned, "{sql}: scanned {scanned} records");
	}

	// `ONLY` without `LIMIT` needs at most 2 output rows (the second rejects with
	// SingleOnlyOutput), so over a 20-row table it requests an initial chunk of 2 rather than
	// `NORMAL_BATCH_SIZE`.
	let (results, chunks, scanned) = run_recording_chunks(&db, "SELECT * FROM ONLY big;").await;
	assert!(results[0].is_err(), "expected SingleOnlyOutput on 20-row table: {results:?}");
	assert_eq!(chunks, vec![2], "ONLY should request initial chunk of 2, got {chunks:?}");
	assert_eq!(scanned, 2, "ONLY should stop after 2 records, scanned {scanned}");

	let single_db = TestDb::quiescent(&numbered_rows(1), false).await;
	let (results, chunks, scanned) =
		run_recording_chunks(&single_db, "SELECT VALUE id FROM ONLY big;").await;
	assert_eq!(results[0].as_ref().expect("single row succeeds").to_sql(), "big:0");
	assert_eq!(chunks, vec![2]);
	assert_eq!(scanned, 1);
}

/// When a `WHERE` filter rejects rows in the small initial `LIMIT` chunk, the
/// scan continues fetching full batches on subsequent cursor calls until the
/// `LIMIT` is satisfied or the table is exhausted.
#[tokio::test]
async fn filtered_limit_scan_continues_past_initial_chunk_until_match_is_found() {
	let db = TestDb::quiescent(&numbered_rows(20), false).await;

	// In-place cursor path: matching row is at index 7 (past initial chunk of 1).
	let (results, chunks, _) =
		run_recording_chunks(&db, "SELECT VALUE id FROM big WHERE n >= 7 LIMIT 1;").await;
	assert_eq!(results[0].as_ref().expect("query succeeds").to_sql(), "[big:7]");
	assert_eq!(chunks.first().copied(), Some(1), "initial chunk should be 1: {chunks:?}");
	assert!(
		chunks.len() >= 2 && chunks[1] > 1,
		"subsequent chunk must expand past the initial hint when filtered: {chunks:?}"
	);

	// Decoded `kv_scan_stream` path: matching row is also past initial chunk of 1.
	let (results, chunks, _) = run_recording_chunks(
		&db,
		"SELECT VALUE id FROM big WHERE sleep(0ns) IS NONE AND n >= 7 LIMIT 1;",
	)
	.await;
	assert_eq!(results[0].as_ref().expect("decoded query succeeds").to_sql(), "[big:7]");
	assert_eq!(chunks.first().copied(), Some(1), "decoded initial chunk should be 1: {chunks:?}");
	assert!(
		chunks.len() >= 2 && chunks[1] > 1,
		"decoded subsequent chunk must expand past initial hint: {chunks:?}"
	);

	// Filtered `ONLY` where the sole matching row lies past the initial chunk of 2.
	let (results, chunks, _) =
		run_recording_chunks(&db, "SELECT VALUE id FROM ONLY big WHERE n = 12;").await;
	assert_eq!(results[0].as_ref().expect("filtered ONLY succeeds").to_sql(), "big:12");
	assert_eq!(chunks.first().copied(), Some(2), "ONLY initial chunk should be 2: {chunks:?}");
	assert!(chunks.len() >= 2, "filtered ONLY must continue past initial chunk: {chunks:?}");
}
