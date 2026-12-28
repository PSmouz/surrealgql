//! A `SPLIT` builds the rows it splits a row into as the pipeline below takes
//! them, so a `LIMIT` below it bounds how many copies of the row it builds.
//!
//! Each test runs statements through the datastore, as a session would, in a
//! database of its own, and counts the rows the split built
//! ([`super::host::SPLIT_ROWS_BUILT`]), which the process keeps by database: a
//! count is the test's whichever thread a run took, and whatever tests run
//! beside it. The record each test splits holds a field larger than the rest of
//! the row together, as a record a `SPLIT` copies in practice does.

use surrealdb_types::{ToSql, Value};

use super::host::SPLIT_ROWS_BUILT;
use crate::exec::operators::test_util::TestDb;

/// The elements of `tags`.
const TAGS: usize = 1000;
/// The elements of `more`.
const MORE: usize = 50;
/// The bytes of `body`.
const BODY: usize = 4096;

/// The session of the database `db`, which only one test uses.
fn session(db: &str) -> crate::dbs::Session {
	crate::dbs::Session::owner().with_ns("test").with_db(db)
}

/// The rows splits built against the database `db`.
fn built(db: &str) -> usize {
	SPLIT_ROWS_BUILT
		.lock()
		.unwrap_or_else(std::sync::PoisonError::into_inner)
		.get(db)
		.copied()
		.unwrap_or(0)
}

/// The database `db`, holding `post:abc` with a `body` of [`BODY`] bytes, the
/// [`TAGS`] integers from zero in `tags`, and the [`MORE`] integers from zero
/// in `more`.
async fn post(db: &str) -> TestDb {
	let test = TestDb::new("").await;
	let define = format!("DEFINE DATABASE {db};");
	let namespace = crate::dbs::Session::owner().with_ns("test");
	for response in test.datastore().execute(&define, &namespace, None).await.expect("runs") {
		response.result.expect("the database is defined");
	}
	let create = format!(
		"CREATE post:abc SET body = string::repeat('x', {BODY}), tags = <array> 0..{TAGS}, \
		 more = <array> 0..{MORE};"
	);
	for response in test.datastore().execute(&create, &session(db), None).await.expect("runs") {
		response.result.expect("the record is written");
	}
	test
}

/// The rows `sql` answers in the database `db`, each as its `tags` and `more`
/// fields in SurrealQL, and how many rows its splits built. Every row answered
/// carries the whole `body`.
async fn split(test: &TestDb, db: &str, sql: &str) -> (Vec<String>, usize) {
	let before = built(db);
	let mut responses = test.datastore().execute(sql, &session(db), None).await.expect("runs");
	let value = responses.remove(0).result.expect("answers");
	let Value::Array(rows) = value else {
		panic!("{sql} answers rows: {}", value.to_sql());
	};
	let rows = rows
		.into_iter()
		.map(|row| {
			let Value::String(body) = row.get("body") else {
				panic!("{sql}: a row carries the body: {}", row.to_sql());
			};
			assert_eq!(body.len(), BODY, "{sql}");
			format!("{} {}", row.get("tags").to_sql(), row.get("more").to_sql())
		})
		.collect();
	(rows, built(db) - before)
}

/// `n` rows of `tags` from `from`, each holding the whole of `more`.
fn tags_from(from: usize, n: usize) -> Vec<String> {
	let more = format!("[{}]", (0..MORE).map(|i| i.to_string()).collect::<Vec<_>>().join(", "));
	(from..from + n).map(|tag| format!("{tag} {more}")).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limited_split_builds_no_more_rows_than_its_page_reaches() {
	const DB: &str = "split_limit_one_target";
	let test = post(DB).await;
	for (sql, rows, most) in [
		("SELECT * FROM post:abc SPLIT tags LIMIT 1", tags_from(0, 1), 1),
		("SELECT * FROM post:abc SPLIT tags START 3 LIMIT 2", tags_from(3, 2), 5),
		("SELECT * FROM post WHERE tags CONTAINS 7 SPLIT tags LIMIT 4", tags_from(0, 4), 4),
	] {
		let (answered, made) = split(&test, DB, sql).await;
		assert_eq!(answered, rows, "{sql}");
		assert!(
			made <= most,
			"{sql}: built {made} rows to answer {}, of a split into {TAGS}",
			rows.len()
		);
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limited_split_over_several_targets_builds_no_more_rows_than_its_page_reaches() {
	const DB: &str = "split_limit_two_targets";
	let test = post(DB).await;
	let sql = "SELECT * FROM post:abc SPLIT tags, more LIMIT 3";
	let (answered, made) = split(&test, DB, sql).await;
	assert_eq!(answered, ["0 0", "0 1", "0 2"], "{sql}");
	// One row of `tags`, then a row of `more` for each row the page takes.
	assert!(made <= 4, "{sql}: built {made} rows to answer 3, of a split into {}", TAGS * MORE);
}

/// Control for the tests above: a split no limit bounds builds a row for every
/// element, so the count does tell a bounded split from a whole one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unlimited_split_builds_a_row_for_every_element() {
	const DB: &str = "split_unlimited";
	let test = post(DB).await;
	let sql = "SELECT * FROM post:abc SPLIT tags";
	let (answered, made) = split(&test, DB, sql).await;
	assert_eq!(answered, tags_from(0, TAGS), "{sql}");
	assert_eq!(made, TAGS, "{sql}");
}
