//! A top-level `LET` holds the rows its statement gathered for the rest of the request, and
//! those bytes cannot be spilled: they count toward the query's ceiling (`query_memory_max`)
//! while the name is bound to them.

use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;

/// Rows of the table the tests read.
const ROWS: usize = 400;

/// Bytes of padding each row holds: the table is about `ROWS * PAD` bytes.
const PAD: usize = 1_024;

/// A ceiling a quarter of the table: one gathered copy of it passes the ceiling.
const CEILING: usize = ROWS * PAD / 4;

/// Rows a part-table binding takes: two such bindings fit under [`CEILING`] with room for each
/// value's overhead, and three pass it on their padding alone.
const PART: usize = 35;

/// Rows a setup statement writes, each in a transaction of its own, so that no setup write
/// approaches the ceiling.
const CHUNK: usize = 50;

/// A datastore whose queries are held to [`CEILING`] pinned bytes, holding the table `r`.
async fn bounded() -> TestDb {
	let config = surrealdb_cnf::ConfigMap::empty()
		.with_key_value("query_memory_minimum", "4096")
		.with_key_value("memory_reserve_chunk", "4096")
		.with_key_value("query_memory_max", CEILING.to_string());
	let setup = std::iter::once("DEFINE TABLE r;".to_owned())
		.chain((0..ROWS).step_by(CHUNK).map(|from| {
			format!(
				"FOR $i IN {from}..{} {{ CREATE type::record('r', $i) SET pad = string::repeat('x', {PAD}) RETURN NONE }};",
				from + CHUNK
			)
		}))
		.collect::<Vec<_>>()
		.join(" ");
	TestDb::new_with_config(&setup, config).await
}

/// Each statement's result: `Ok` where it succeeded, its error message where it failed.
async fn run(db: &TestDb, sql: &str) -> Vec<Result<(), String>> {
	let session = Session::owner().with_ns("test").with_db("test");
	db.datastore()
		.execute(sql, &session, None)
		.await
		.expect("the request runs")
		.into_iter()
		.map(|response| response.result.map(|_| ()).map_err(|e| e.to_string()))
		.collect()
}

fn names_memory(result: &Result<(), String>) -> bool {
	matches!(result, Err(message) if message.contains("memory threshold"))
}

#[tokio::test]
async fn a_let_binding_rows_past_the_ceiling_is_stopped() {
	let db = bounded().await;
	let results = run(&db, "LET $a = SELECT * FROM r; RETURN array::len($a);").await;
	assert!(names_memory(&results[0]), "the LET bound the rows: {results:?}");
}

/// Each binding is under the ceiling on its own; the bindings held together are not.
#[tokio::test]
async fn bindings_held_together_count_toward_one_ceiling() {
	let db = bounded().await;
	let sql = format!(
		"LET $a = SELECT * FROM r LIMIT {PART}; LET $b = SELECT * FROM r LIMIT {PART}; \
		 LET $c = SELECT * FROM r LIMIT {PART}; RETURN 1;"
	);
	let results = run(&db, &sql).await;
	assert!(results[0].is_ok() && results[1].is_ok(), "{results:?}");
	assert!(names_memory(&results[2]), "three bindings past the ceiling were held: {results:?}");
}

/// Binding a name again lets go of what it held: rebinding one name never adds up.
#[tokio::test]
async fn binding_a_name_again_releases_its_rows() {
	let db = bounded().await;
	let sql = format!(
		"LET $a = SELECT * FROM r LIMIT {PART}; LET $a = SELECT * FROM r LIMIT {PART}; \
		 LET $a = SELECT * FROM r LIMIT {PART}; LET $a = 1; LET $b = SELECT * FROM r LIMIT {PART}; \
		 LET $c = SELECT * FROM r LIMIT {PART}; RETURN 1;"
	);
	let results = run(&db, &sql).await;
	assert!(results.iter().all(Result::is_ok), "{results:?}");
}

/// A `LET` inside a block bound by an outer `LET` leaves the outer binding's account in place.
#[tokio::test]
async fn nested_let_bindings_keep_the_outer_account() {
	let db = bounded().await;
	let sql = format!(
		"LET $a = {{ LET $b = SELECT * FROM r LIMIT {PART}; $b }}; \
		 LET $c = SELECT * FROM r LIMIT {PART}; LET $d = SELECT * FROM r LIMIT {PART}; RETURN 1;"
	);
	let results = run(&db, &sql).await;
	assert!(results[0].is_ok() && results[1].is_ok(), "{results:?}");
	assert!(names_memory(&results[2]), "nested bindings past the ceiling were held: {results:?}");
}
