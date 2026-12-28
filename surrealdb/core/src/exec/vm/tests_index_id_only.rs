//! A B-tree index read that needs nothing of a record but its id reads no record.
//!
//! Each statement is held to the same rows as the same statement over the table (`WITH NOINDEX`),
//! over values that key alike and compare apart, arrays, unique, compound and datetime indexes, the
//! transaction's own writes, and a table whose reads are permission checked.

use surrealdb_cnf::ConfigMap;

use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;

const SETUP: &str = "
	DEFINE TABLE t SCHEMALESS PERMISSIONS FULL;
	DEFINE INDEX t_n ON t FIELDS n;
	DEFINE INDEX t_s ON t FIELDS s;
	DEFINE INDEX t_u ON t FIELDS u UNIQUE;
	DEFINE INDEX t_tags ON t FIELDS tags;
	DEFINE INDEX t_ns ON t FIELDS n, s;
	DEFINE INDEX t_at ON t FIELDS at;
	FOR $i IN 1..=300 {
		CREATE type::record('t', $i) CONTENT {
			n: IF $i % 17 = 0 THEN 'text' ELSE IF $i % 19 = 0 THEN NONE ELSE $i % 20 END,
			s: IF $i % 3 = 0 THEN 'a' ELSE 'b' END,
			u: $i,
			tags: [$i % 5, $i % 7],
			at: <datetime> '2024-01-01T00:00:00Z' + <duration> (<string> $i + 's'),
		};
	};
	DEFINE TABLE p SCHEMAFULL PERMISSIONS FOR select WHERE n < 10;
	DEFINE FIELD n ON p TYPE int;
	DEFINE INDEX p_n ON p FIELDS n;
	FOR $i IN 1..=100 {
		CREATE type::record('p', $i) CONTENT { n: $i % 20 };
	};
	DEFINE ACCESS user ON DATABASE TYPE RECORD;
	DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
	CREATE user:alice;
";

const STATEMENTS: &[&str] = &[
	"SELECT id FROM t WHERE n >= 5 AND n <= 12",
	"SELECT id FROM t WHERE n > 3",
	"SELECT id FROM t WHERE n = 7",
	"SELECT id FROM t WHERE n < 4",
	"SELECT id FROM t WHERE n = 'text'",
	"SELECT id FROM t WHERE n = NONE",
	"SELECT id FROM t WHERE n >= 5 AND s = 'a'",
	"SELECT id FROM t WHERE s = 'a'",
	"SELECT id FROM t WHERE u >= 10 AND u <= 40",
	"SELECT id FROM t WHERE u = 77",
	"SELECT id FROM t WHERE tags CONTAINS 3",
	"SELECT id FROM t WHERE n = 7 AND s = 'a'",
	"SELECT id FROM t WHERE n >= 7 AND n <= 9 AND s = 'b'",
	"SELECT id FROM t WHERE at > <datetime> '2024-01-01T00:02:00Z'",
	"SELECT id FROM t WHERE n >= 5 AND n <= 12 ORDER BY id",
	"SELECT VALUE id FROM t WHERE n >= 5 AND n <= 12",
	"SELECT id, id AS again FROM t WHERE n >= 5 AND n <= 12",
	"SELECT id FROM p WHERE n >= 2 AND n <= 14",
	"SELECT id FROM t WHERE n >= 5 AND n <= 12 AND rand() >= 0",
	"SELECT id FROM t WHERE n >= 5 AND n <= 12 AND id != t:100",
	"SELECT id FROM t WHERE n >= 5 AND (s = 'a' OR n < 3)",
	"BEGIN; DELETE t:10; UPDATE t:11 SET n = 100; CREATE t:1000 CONTENT { n: 6, s: 'a', u: 1000 }; \
	 SELECT id FROM t WHERE n >= 5 AND n <= 12; CANCEL;",
];

fn record_user() -> Session {
	let rid = crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", "alice"));
	Session::for_record("test", "test", "user", rid)
}

async fn answer(db: &TestDb, session: &Session, sql: &str) -> Vec<String> {
	let responses = db.datastore().execute(sql, session, None).await.expect("the query runs");
	// A block ending in `CANCEL` answers `NONE` last; the statement it asked about is the last
	// that answered a value.
	let answered = responses
		.into_iter()
		.rev()
		.find(|response| !matches!(&response.result, Ok(surrealdb_types::Value::None)))
		.expect("a statement answered");
	match answered.result {
		Ok(surrealdb_types::Value::Array(rows)) => {
			let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
			rows.sort();
			rows
		}
		other => vec![format!("{other:?}")],
	}
}

/// The `WITH NOINDEX` spelling of `sql`.
fn over_table(sql: &str) -> String {
	let mut out = String::new();
	for (at, statement) in sql.split(';').enumerate() {
		if at > 0 {
			out.push(';');
		}
		let trimmed = statement.trim_start();
		if trimmed.starts_with("SELECT") {
			out.push_str(&statement.replacen(" WHERE ", " WITH NOINDEX WHERE ", 1));
		} else {
			out.push_str(statement);
		}
	}
	out
}

#[tokio::test]
async fn an_id_only_read_returns_the_rows_the_table_does() {
	let db = TestDb::new_with_config(SETUP, ConfigMap::empty()).await;
	let owner = TestDb::owner();
	for sql in STATEMENTS {
		let through_index = answer(&db, &owner, sql).await;
		let through_table = answer(&db, &owner, &over_table(sql)).await;
		assert!(!through_index.is_empty(), "{sql}: the statement selects rows");
		assert_eq!(through_index, through_table, "{sql}");
	}
}

#[tokio::test]
async fn an_id_only_read_under_permissions_returns_the_rows_the_table_does() {
	let db = TestDb::new_with_auth_and_config(SETUP, ConfigMap::empty()).await;
	let viewer = record_user();
	for sql in ["SELECT id FROM p WHERE n >= 2 AND n <= 14", "SELECT id FROM t WHERE n >= 5"] {
		let through_index = answer(&db, &viewer, sql).await;
		let through_table = answer(&db, &viewer, &over_table(sql)).await;
		assert_eq!(through_index, through_table, "{sql}");
	}
}

#[tokio::test]
async fn an_exact_range_reads_no_record() {
	let db = TestDb::new_with_auth_and_config(SETUP, ConfigMap::empty()).await;
	let owner = TestDb::owner();
	for sql in [
		"EXPLAIN SELECT id FROM t WHERE n >= 5 AND n <= 12",
		"EXPLAIN SELECT id FROM t WHERE u >= 10 AND u <= 40",
		"EXPLAIN SELECT id FROM t WHERE n = 7",
	] {
		let plan = answer(&db, &owner, sql).await.join("");
		assert!(plan.contains("id_only: yes"), "{sql}: {plan}");
	}
	for sql in [
		"EXPLAIN SELECT id FROM t WHERE n >= 5 AND s = 'a'",
		"EXPLAIN SELECT id FROM t WHERE tags CONTAINS 3",
		"EXPLAIN SELECT * FROM t WHERE n >= 5 AND n <= 12",
	] {
		let plan = answer(&db, &owner, sql).await.join("");
		assert!(!plan.contains("id_only: yes"), "{sql}: {plan}");
	}
	let viewer = record_user();
	let plan = answer(&db, &viewer, "EXPLAIN SELECT id FROM p WHERE n >= 2 AND n <= 14").await;
	assert!(!plan.join("").contains("id_only: yes"), "a permission reads the record: {plan:?}");
}
