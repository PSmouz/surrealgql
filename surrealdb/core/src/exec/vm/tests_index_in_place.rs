//! The records an index lists, run on their stored bytes.
//!
//! A read of a B-tree index whose body runs in place runs each record it lists on the record's
//! stored bytes, as a scan of the table's range does, so a record the body emits unchanged into a
//! row frame is transcoded from its bytes there rather than decoded and encoded again. These tests
//! hold every statement to the same statement with its records decoded first, row by row and byte
//! for byte in every row format, under the table's and its fields' permissions, `COMPUTED`,
//! `VALUE` and `DEFAULT` fields, packed and document records, paging, projections, `FETCH`, sorts,
//! and the transaction's own writes. A table whose rows are put through its declarations as values
//! (`COMPUTED` fields, field permissions) decodes its records whichever way the index lists them.

use std::collections::BTreeMap;

use surrealdb_rpc::{EncodedRows, QueryStreamItem, RowFormat};

use super::host::{INDEX_DECODES, INDEX_IN_PLACE, PREFILTER_REJECTS};
use crate::catalog::StoredRecord;
use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;
use crate::kvs::QueryRequest;

const FORMATS: [RowFormat; 3] = [RowFormat::Cbor, RowFormat::Cbor2, RowFormat::Json];

const SETUP: &str = "
	DEFINE ACCESS user ON DATABASE TYPE RECORD;
	DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
	CREATE user:alice CONTENT { name: 'Alice' };
	CREATE user:bob CONTENT { name: 'Bob' };
	DEFINE TABLE d SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth OR public = true;
	DEFINE INDEX d_n ON d FIELDS n;
	FOR $i IN 1..=300 {
		CREATE type::record('d', $i) CONTENT {
			n: $i % 7,
			owner: IF $i % 2 = 0 THEN user:alice ELSE user:bob END,
			public: $i % 5 = 0,
			nested: { a: [$i, 'x', { b: $i * 1.5 }], s: <string> $i },
			link: IF $i % 3 = 0 THEN user:alice ELSE user:bob END,
			at: <datetime> '2024-01-01T00:00:00Z' + <duration> (<string> $i + 's'),
			maybe: IF $i % 4 = 0 THEN NONE ELSE NULL END,
		};
	};
	DEFINE TABLE p SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD a ON p TYPE int;
	DEFINE FIELD v ON p TYPE string VALUE string::concat('v', <string> a);
	DEFINE FIELD dflt ON p TYPE int DEFAULT 7;
	DEFINE FIELD s ON p TYPE option<string>;
	DEFINE FIELD tags ON p TYPE array<string>;
	DEFINE FIELD f ON p TYPE float;
	DEFINE FIELD at ON p TYPE datetime;
	DEFINE FIELD link ON p TYPE option<record<user>>;
	DEFINE INDEX p_a ON p FIELDS a;
	FOR $i IN 1..=200 {
		CREATE type::record('p', $i) CONTENT {
			a: $i % 11, s: IF $i % 3 = 0 THEN NONE ELSE 'v' END, tags: ['x', <string> $i],
			f: $i / 3.0, at: <datetime> '2024-01-01T00:00:00Z' + <duration> (<string> $i + 'ms'),
			link: IF $i % 2 = 0 THEN user:alice ELSE NONE END,
		};
	};
	DEFINE TABLE q SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD a ON q TYPE int;
	DEFINE FIELD c ON q COMPUTED a * 2;
	DEFINE FIELD v ON q TYPE string VALUE string::concat('v', <string> a);
	DEFINE FIELD dflt ON q TYPE int DEFAULT 7;
	DEFINE FIELD s ON q TYPE option<string>;
	DEFINE FIELD owner ON q TYPE option<record<user>>;
	DEFINE FIELD secret ON q TYPE string PERMISSIONS FOR select NONE;
	DEFINE FIELD mine ON q TYPE option<int> PERMISSIONS FOR select WHERE owner = $auth;
	DEFINE INDEX q_a ON q FIELDS a;
	FOR $i IN 1..=200 {
		CREATE type::record('q', $i) CONTENT {
			a: $i % 11, secret: 'hidden', s: IF $i % 3 = 0 THEN NONE ELSE 'v' END,
			owner: IF $i % 2 = 0 THEN user:alice ELSE NONE END, mine: $i,
		};
	};
";

/// Statements whose plain `SELECT *` over an index must run its records in place.
const IN_PLACE: &[&str] = &[
	"SELECT * FROM d WHERE n = 3",
	"SELECT * FROM d WHERE n >= 2 AND n <= 4",
	"SELECT * FROM d WHERE n = 3 LIMIT 5",
	"SELECT * FROM d WHERE n = 3 START 4 LIMIT 5",
	"SELECT * FROM p WHERE a = 4",
	"SELECT * FROM p WHERE a >= 3 AND a < 6",
	"SELECT * FROM p WHERE a = 4 LIMIT 3",
	"SELECT * FROM d WHERE n = 3 OR n = 5",
	"SELECT * FROM p WHERE a = 4 OR a = 6",
	"SELECT * FROM p WHERE a = 4 OR a = 6 LIMIT 5",
	"SELECT * FROM p WHERE a = 4 OR a = 6 START 3 LIMIT 5",
];

/// Statements over an index answered the same whichever way their records are read.
const OTHERS: &[&str] = &[
	"SELECT * FROM p WHERE a = 4 OR a >= 3",
	"SELECT * FROM d WHERE n = 3 AND public = true",
	"SELECT n, nested.a FROM d WHERE n = 3",
	"SELECT *, n * 2 AS twice FROM d WHERE n = 3",
	"SELECT * OMIT nested FROM d WHERE n = 3",
	"SELECT VALUE nested FROM d WHERE n = 3",
	"SELECT * FROM d WHERE n = 3 FETCH link",
	"SELECT * FROM d WHERE n = 3 ORDER BY at DESC LIMIT 7",
	"SELECT count() FROM d WHERE n = 3 GROUP ALL",
	"SELECT id, (SELECT * FROM p WHERE a = $parent.n) AS ps FROM d WHERE n = 3",
	"SELECT id, (SELECT a, v FROM p WHERE a = $parent.n LIMIT 2) AS ps FROM d WHERE n >= 5",
	"SELECT id FROM d WHERE n = 3",
	"SELECT a, v, dflt FROM p WHERE a = 4",
	"SELECT * FROM p WHERE a = 4 FETCH link",
	"SELECT * FROM p WHERE a = 99",
	"SELECT * FROM q WHERE a = 4",
	"SELECT * FROM q WHERE a >= 3 AND a < 6",
	"SELECT c, dflt, v FROM q WHERE a = 4",
	"SELECT * FROM q WHERE a = 4 AND s = 'v'",
	"SELECT * FROM q WHERE a = 99",
	"BEGIN; UPDATE d:3 SET extra = 1; CREATE d:1000 CONTENT { n: 3, public: true }; \
	 DELETE d:10; SELECT * FROM d WHERE n = 3; CANCEL;",
];

/// What one statement answered when streamed: each row's bytes, how many rows each frame held, the
/// rows and value that left as values, and its error.
#[derive(Debug, Default, PartialEq)]
struct Answer {
	rows: Vec<Vec<u8>>,
	frames: Vec<usize>,
	/// For each frame, how many interruption checks the thread had made when it arrived.
	checked: Vec<usize>,
	values: Vec<String>,
	error: Option<String>,
}

/// The bytes of each row of `frame`, in order.
fn rows_of(frame: &EncodedRows) -> Vec<Vec<u8>> {
	let bytes = frame.bytes();
	let mut start = 0;
	let mut rows = Vec::new();
	for &end in frame.ends() {
		let end = end as usize;
		let row = &bytes[start..end];
		// A JSON row after the first is joined to the one before by `,`.
		rows.push(row.strip_prefix(b",").unwrap_or(row).to_vec());
		start = end;
	}
	rows
}

/// Every statement of `sql` as `session`, streamed with rows in `format`, its records read in place
/// unless `decode`.
async fn stream(
	db: &TestDb,
	session: &Session,
	sql: &str,
	format: RowFormat,
	decode: bool,
) -> Vec<Answer> {
	INDEX_DECODES.with(|decodes| decodes.set(decode));
	let (items, received) = async_channel::unbounded();
	let job = db
		.datastore()
		.run_streaming(QueryRequest::new(sql, session).with_row_format(Some(format)), items)
		.expect("the query starts");
	let mut answers: BTreeMap<usize, Answer> = BTreeMap::new();
	let drain = async {
		while let Ok(item) = received.recv().await {
			match item {
				QueryStreamItem::Frame {
					index,
					rows,
				} => {
					let answer = answers.entry(index).or_default();
					answer.frames.push(rows.len());
					answer.checked.push(super::fuel::INTERRUPT_CHECKS.with(std::cell::Cell::get));
					answer.rows.extend(rows_of(&rows));
				}
				QueryStreamItem::Rows {
					index,
					values,
				} => answers
					.entry(index)
					.or_default()
					.values
					.extend(values.iter().map(|value| format!("{value:?}"))),
				QueryStreamItem::Value {
					index,
					value,
				} => answers.entry(index).or_default().values.push(format!("{value:?}")),
				QueryStreamItem::Finished {
					index,
					error,
					..
				} => answers.entry(index).or_default().error = error.map(|e| e.to_string()),
				QueryStreamItem::Trace {
					..
				} => {}
			}
		}
	};
	let (ran, ()) = futures::join!(job.run, drain);
	INDEX_DECODES.with(|decodes| decodes.set(false));
	ran.expect("the query runs");
	answers.into_values().collect()
}

/// `sql` as `session` answers the same, byte for byte in every row format, with its records read
/// in place as decoded. Answers how many index reads ran their records in place, and how many rows
/// the statements answered.
///
/// Every test here runs on `#[tokio::test]`'s current-thread runtime, so the statement runs on this
/// thread and the thread-local switch and count are its own.
async fn assert_same(db: &TestDb, session: &Session, sql: &str) -> (usize, usize) {
	let mut in_place = 0;
	let mut rows = 0;
	for format in FORMATS {
		let before = INDEX_IN_PLACE.with(std::cell::Cell::get);
		let placed = stream(db, session, sql, format, false).await;
		in_place += INDEX_IN_PLACE.with(std::cell::Cell::get) - before;
		let decoded = stream(db, session, sql, format, true).await;
		assert_eq!(placed.len(), decoded.len(), "{sql} {format:?}: statements");
		for (at, (p, d)) in placed.iter().zip(&decoded).enumerate() {
			assert_eq!(p.error, d.error, "{sql} {format:?}: statement {at}'s error");
			assert_eq!(p.values, d.values, "{sql} {format:?}: statement {at}'s values");
			assert_eq!(p.rows.len(), d.rows.len(), "{sql} {format:?}: statement {at}'s rows");
			for (row, (p, d)) in p.rows.iter().zip(&d.rows).enumerate() {
				assert_eq!(
					String::from_utf8_lossy(p),
					String::from_utf8_lossy(d),
					"{sql} {format:?}: statement {at}, row {row}"
				);
				assert_eq!(p, d, "{sql} {format:?}: statement {at}, row {row}");
			}
			rows += p.rows.len() + p.values.len();
		}
	}
	(in_place, rows)
}

fn owner() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

fn user(name: &str) -> Session {
	let rid = crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", name));
	Session::for_record("test", "test", "user", rid)
}

/// The stored values of `table`'s records.
async fn stored(db: &TestDb, table: &str) -> Vec<Vec<u8>> {
	super::tests_packed_reads::rows(db, table).await.into_iter().map(|(_, value)| value).collect()
}

#[tokio::test]
async fn an_index_read_in_place_answers_as_its_records_decoded() {
	let db = TestDb::new_with_auth(SETUP).await;
	for table in ["p", "q"] {
		let stored = stored(&db, table).await;
		assert!(
			stored.iter().all(|value| StoredRecord::is_packed_bytes(value)),
			"{table} is packed"
		);
	}
	assert!(!stored(&db, "d").await.iter().any(|value| StoredRecord::is_packed_bytes(value)));
	for (session, checked) in [(owner(), false), (user("alice"), true), (user("bob"), true)] {
		for sql in IN_PLACE {
			let (in_place, rows) = assert_same(&db, &session, sql).await;
			// A caller the table's `PERMISSIONS FOR select` checks has its rows put through it as
			// values, so its records are decoded.
			let expected = if checked && sql.contains("FROM d") {
				0
			} else {
				FORMATS.len()
			};
			assert_eq!(in_place, expected, "{sql} as {:?}: runs in place", session.au);
			assert!(rows > 0, "{sql}: answers rows");
		}
		for sql in OTHERS {
			assert_same(&db, &session, sql).await;
		}
	}
}

#[tokio::test]
async fn an_index_read_in_place_honours_the_table_permission() {
	let db = TestDb::new_with_auth(SETUP).await;
	let sql = "SELECT * FROM d WHERE n = 3";
	let (_, all) = assert_same(&db, &owner(), sql).await;
	let (_, alice) = assert_same(&db, &user("alice"), sql).await;
	assert!(0 < alice && alice < all, "alice sees {alice} of {all} rows");
	// No row alice may not select reaches her, whichever way it is read.
	let answers = stream(&db, &user("alice"), sql, RowFormat::Json, false).await;
	for row in &answers[0].rows {
		let row = String::from_utf8_lossy(row);
		assert!(
			row.contains("user:alice") || row.contains("\"public\":true"),
			"alice may not select {row}"
		);
	}
}

#[tokio::test]
async fn an_index_read_in_place_hides_the_fields_it_must() {
	let db = TestDb::new_with_auth(SETUP).await;
	let answers =
		stream(&db, &user("bob"), "SELECT * FROM q WHERE a = 4", RowFormat::Json, false).await;
	assert!(!answers[0].rows.is_empty());
	for row in &answers[0].rows {
		let row = String::from_utf8_lossy(row);
		assert!(!row.contains("hidden"), "a field no one may select is cut: {row}");
		assert!(!row.contains("\"mine\""), "a field bob may not select is cut: {row}");
		assert!(row.contains("\"c\""), "a computed field is derived: {row}");
	}
}

#[tokio::test]
async fn an_index_read_in_place_hands_its_rows_on_at_the_batch_size() {
	let config = surrealdb_cnf::ConfigMap::empty().with_key_value("scan_batch_size", "1");
	let db = TestDb::new_with_config(SETUP, config).await;
	let sql = "SELECT * FROM d WHERE n = 3";
	let before = INDEX_IN_PLACE.with(std::cell::Cell::get);
	let answers = stream(&db, &owner(), sql, RowFormat::Cbor, false).await;
	assert_eq!(
		INDEX_IN_PLACE.with(std::cell::Cell::get) - before,
		1,
		"the index read runs in place"
	);
	let frames = &answers[0].frames;
	assert!(frames.len() > 1, "{sql}: answers rows in frames: {frames:?}");
	assert!(frames.iter().all(|&rows| rows == 1), "{sql}: a frame holds one row: {frames:?}");
}

#[tokio::test]
async fn an_index_read_in_place_yields_as_it_spends_its_fuel() {
	// A frame a row, and a quantum of four units.
	let config = surrealdb_cnf::ConfigMap::empty()
		.with_key_value("vm_quantum", "4")
		.with_key_value("scan_batch_size", "1");
	let db = TestDb::new_with_config(SETUP, config).await;
	let sql = "SELECT * FROM d WHERE n = 3";
	let before = INDEX_IN_PLACE.with(std::cell::Cell::get);
	let answers = stream(&db, &owner(), sql, RowFormat::Cbor, false).await;
	assert_eq!(INDEX_IN_PLACE.with(std::cell::Cell::get) - before, 1, "{sql} runs in place");
	let checked = &answers[0].checked;
	assert!(checked.len() > 20, "{sql}: answers {} frames", checked.len());
	// The statement and the reader of its frames share this thread, so the reader takes frames
	// only while the statement waits at a yield point, which checks the deadline and
	// cancellation. The frames it takes between two checks are the rows run between them: each
	// record spends a unit at least, so no more than four run before the run yields.
	let longest = checked.chunk_by(|a, b| a == b).map(<[usize]>::len).max().unwrap_or(0);
	assert!(longest <= 4, "{sql}: {longest} rows ran between yield points: {checked:?}");
}

const FILTERED: &str = "
	DEFINE TABLE r SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD a ON r TYPE int;
	DEFINE FIELD b ON r TYPE int;
	DEFINE FIELD s ON r TYPE option<string>;
	DEFINE INDEX r_a ON r FIELDS a;
	FOR $i IN 1..=300 {
		CREATE type::record('r', $i) CONTENT {
			a: $i % 5, b: $i % 7, s: IF $i % 3 = 0 THEN NONE ELSE 'v' END,
		};
	};
	DEFINE TABLE m SCHEMALESS PERMISSIONS FULL;
	DEFINE INDEX m_a ON m FIELDS a;
	FOR $i IN 1..=300 {
		CREATE type::record('m', $i) CONTENT { a: $i % 5, b: $i % 7, c: { d: $i % 3 } };
	};
";

/// Statements whose residual `WHERE` over an index the pre-decode filter judges from the stored
/// bytes of each record the index lists.
const PREFILTERED: &[&str] = &[
	"SELECT * FROM r WHERE a = 2 AND b = 3",
	"SELECT * FROM r WHERE a = 2 AND (b = 3 OR b = 5)",
	"SELECT * FROM r WHERE a = 2 AND !(b = 3) AND s = 'v'",
	"SELECT * FROM r WHERE a >= 1 AND a <= 3 AND b = 6",
	"SELECT * FROM r WHERE a = 2 AND b = 3 LIMIT 3",
	"SELECT * FROM r WHERE (a = 2 OR a = 4) AND b = 3",
	"SELECT a, b FROM r WHERE a = 2 AND b = 3",
	"SELECT * FROM m WHERE a = 2 AND b = 3",
	"SELECT * FROM m WHERE a = 2 AND c.d = 1",
	"SELECT * FROM m WHERE (a = 2 OR a = 4) AND c.d = 1",
];

#[tokio::test]
async fn an_index_read_judges_its_residual_where_before_decoding() {
	let db = TestDb::new_with_auth(FILTERED).await;
	let mut judged = 0;
	for sql in PREFILTERED {
		for decode in [false, true] {
			let before = PREFILTER_REJECTS.with(std::cell::Cell::get);
			let indexed = stream(&db, &owner(), sql, RowFormat::Json, decode).await;
			judged += PREFILTER_REJECTS.with(std::cell::Cell::get) - before;
			// The table read with no index, whose rows the filter never judges before the
			// authoritative evaluator does, answers the same rows, whichever order they come in.
			let scanned = sql.replacen(" WHERE ", " WITH NOINDEX WHERE ", 1);
			let scanned = stream(&db, &owner(), &scanned, RowFormat::Json, decode).await;
			let mut left = indexed[0].rows.clone();
			let mut right = scanned[0].rows.clone();
			left.sort();
			right.sort();
			assert!(!left.is_empty(), "{sql}: answers rows");
			assert_eq!(left, right, "{sql} (decoding: {decode}): the rows the evaluator keeps");
		}
		assert_same(&db, &owner(), sql).await;
	}
	assert!(judged > 0, "the filter refused records from their stored bytes");
}

#[tokio::test]
async fn an_index_read_judges_each_record_it_lists_in_both_ways_of_reading() {
	let db = TestDb::new_with_auth(FILTERED).await;
	for decode in [false, true] {
		let before = PREFILTER_REJECTS.with(std::cell::Cell::get);
		stream(&db, &owner(), "SELECT * FROM r WHERE a = 2 AND b = 3", RowFormat::Json, decode)
			.await;
		let refused = PREFILTER_REJECTS.with(std::cell::Cell::get) - before;
		// 60 records have `a = 2`, and all but the ones with `b = 3` are refused.
		assert!(refused >= 50, "decoding: {decode}: {refused} records refused");
	}
}

/// A table whose rows a migration step brings through, and a table whose rows alternate between
/// two layouts so that a batch of an index read crosses the generations it admits.
const MIGRATED: &str = "
	DEFINE TABLE g SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD price ON g TYPE string;
	DEFINE FIELD k ON g TYPE int;
	DEFINE INDEX g_k ON g FIELDS k;
	FOR $i IN 1..=300 { CREATE type::record('g', $i) CONTENT { price: <string> ($i % 9), k: $i % 4 }; };
	ALTER FIELD price ON g TYPE int MIGRATE EXISTING ROWS AS price_to_int USING <int>$value FALLBACK 0;
	FOR $i IN 301..=600 { CREATE type::record('g', $i) CONTENT { price: $i % 9, k: $i % 4 }; };
	DEFINE TABLE w SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD a ON w TYPE int;
	DEFINE FIELD b ON w TYPE int;
	DEFINE INDEX w_a ON w FIELDS a;
	FOR $i IN 0..600 { CREATE type::record('w', $i * 2) SET a = $i % 3, b = $i % 5; };
	DEFINE FIELD c ON w TYPE option<int>;
	FOR $i IN 0..600 { CREATE type::record('w', $i * 2 + 1) SET a = $i % 3, b = $i % 5, c = $i; };
";

const MIGRATED_SELECTS: &[&str] = &[
	"SELECT * FROM g WHERE k = 1 AND price = 4",
	"SELECT * FROM g WHERE k = 2 AND price != 4",
	"SELECT * FROM g WHERE k = 3 AND price >= 5",
	"SELECT * FROM w WHERE a = 1 AND b = 3",
	"SELECT * FROM w WHERE a = 2 AND b = 4 AND c > 100",
	"SELECT * FROM w WHERE a = 0 AND (b = 1 OR b = 2) LIMIT 40",
];

#[tokio::test]
async fn an_index_read_answers_the_same_over_rows_behind_a_migration_or_of_mixed_layouts() {
	let db = TestDb::new_with_auth(MIGRATED).await;
	for sql in MIGRATED_SELECTS {
		for decode in [false, true] {
			let indexed = stream(&db, &owner(), sql, RowFormat::Json, decode).await;
			let scanned = sql.replacen(" WHERE ", " WITH NOINDEX WHERE ", 1);
			let scanned = stream(&db, &owner(), &scanned, RowFormat::Json, decode).await;
			let mut left = indexed[0].rows.clone();
			let mut right = scanned[0].rows.clone();
			if !sql.contains("LIMIT") {
				left.sort();
				right.sort();
				assert_eq!(left, right, "{sql} (decoding: {decode}): the rows the evaluator keeps");
			}
			assert!(!left.is_empty(), "{sql}: answers rows");
		}
		assert_same(&db, &owner(), sql).await;
	}
}

/// A full-text scan whose rows read more of each record than its id runs its records on their
/// stored bytes, as an index read does, and answers byte for byte as reading them decoded: over a
/// schemaless table and a schemafull, packed one, under paging, projections, a residual filter and
/// a table permission.
#[tokio::test]
async fn a_full_text_scan_read_in_place_answers_as_its_records_decoded() {
	let db = TestDb::new_with_auth(
		"
		DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		CREATE user:alice CONTENT { name: 'Alice' };
		DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase;
		DEFINE TABLE t SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth OR public = true;
		DEFINE INDEX t_body ON t FIELDS body FULLTEXT ANALYZER simple BM25;
		FOR $i IN 1..=200 {
			CREATE type::record('t', $i) CONTENT {
				body: IF $i % 3 = 0 THEN 'hello world' ELSE 'goodbye world' END,
				n: $i % 7,
				owner: IF $i % 2 = 0 THEN user:alice ELSE NONE END,
				public: $i % 5 = 0,
				nested: { a: [$i, 'x \"q\"', { b: $i * 1.5 }] },
				maybe: IF $i % 4 = 0 THEN NONE ELSE NULL END,
			};
		};
		DEFINE TABLE s SCHEMAFULL PERMISSIONS FULL;
		DEFINE FIELD body ON s TYPE string;
		DEFINE FIELD a ON s TYPE int;
		DEFINE FIELD tags ON s TYPE array<string>;
		DEFINE INDEX s_body ON s FIELDS body FULLTEXT ANALYZER simple BM25;
		FOR $i IN 1..=150 {
			CREATE type::record('s', $i) CONTENT {
				body: IF $i % 2 = 0 THEN 'hello there' ELSE 'nothing here' END,
				a: $i % 11, tags: ['x', <string> $i],
			};
		};
		",
	)
	.await;
	let queries = [
		"SELECT * FROM t WHERE body @@ 'hello'",
		"SELECT * FROM t WHERE body @@ 'hello' LIMIT 5",
		"SELECT * FROM t WHERE body @@ 'hello' LIMIT 5 START 7",
		"SELECT body, n, nested FROM t WHERE body @@ 'world' LIMIT 20",
		"SELECT * FROM t WHERE body @@ 'hello' AND n > 2",
		"SELECT * FROM t WHERE body @@ 'hello' OR body @@ 'goodbye'",
		"SELECT * FROM s WHERE body @@ 'hello'",
		"SELECT a, tags FROM s WHERE body @@ 'hello' LIMIT 10",
		"SELECT id, search::score(1) AS sc FROM t WHERE body @1@ 'hello'",
		"SELECT *, search::highlight('<b>', '</b>', 1) AS h FROM t WHERE body @1@ 'hello' LIMIT 3",
	];
	let mut placed = 0;
	for session in [owner(), user("alice"), user("bob")] {
		for sql in queries {
			let (in_place, rows) = assert_same(&db, &session, sql).await;
			assert!(rows > 0, "{sql} answers rows");
			placed += in_place;
		}
	}
	assert!(placed > 0, "some full-text scans run their records in place");
	// The plain scan of the schemaless table, as its owner, runs in place.
	let (in_place, _) = assert_same(&db, &owner(), "SELECT * FROM t WHERE body @@ 'hello'").await;
	assert!(in_place > 0, "a full-text scan of whole records runs in place");
}

/// A full-text scan under `VERSION`, on a store that keeps versions, reads its records at the
/// stamp and decodes each, migrated as of the stamp, rather than running it in place.
#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn a_full_text_scan_under_a_version_decodes_its_records() {
	let dir = temp_dir::TempDir::new().expect("a directory");
	let path = format!("surrealkv://{}?versioned=true&retention=1h", dir.path().display());
	let ds = crate::kvs::Datastore::builder()
		.without_maintenance_tasks()
		.with_capabilities(crate::dbs::Capabilities::all())
		.build_with_path(&path)
		.await
		.expect("a versioned SurrealKV datastore");
	ds.execute("DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test", &owner(), None)
		.await
		.expect("defines the database");
	let db = TestDb::over(ds);
	db.run(
		"
		DEFINE ANALYZER simple TOKENIZERS blank FILTERS lowercase;
		DEFINE TABLE t SCHEMALESS PERMISSIONS FULL;
		DEFINE INDEX t_body ON t FIELDS body FULLTEXT ANALYZER simple BM25;
		FOR $i IN 1..=50 {
			CREATE type::record('t', $i) CONTENT {
				body: IF $i % 3 = 0 THEN 'hello world' ELSE 'goodbye world' END, n: $i,
			};
		};
		",
	)
	.await;
	let sql = "LET $at = time::now(); SELECT * FROM t WHERE body @@ 'hello' VERSION $at";
	let (in_place, rows) = assert_same(&db, &owner(), sql).await;
	assert!(rows > 0, "a read under VERSION answers the records at the stamp");
	assert_eq!(in_place, 0, "a read under VERSION decodes its records");
	// The same scan at the current version runs in place.
	let (in_place, _) = assert_same(&db, &owner(), "SELECT * FROM t WHERE body @@ 'hello'").await;
	assert!(in_place > 0, "a full-text scan at the current version runs in place");
}
