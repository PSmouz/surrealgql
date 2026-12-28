//! The cache of compiled top-level statements. Each test runs requests through a datastore of its
//! own, whose [`Datastore::statement_cache_stats`] count only that test's requests.
//!
//! A read-only statement of a request is compiled once per statement text and frame; the
//! compilation reads the request's variables when it runs, so requests that bind other values to
//! them are served the one kept. A catalog change the compilation depends on makes the kept one
//! stale, and the next request compiles again.

use std::sync::Arc;

use surrealdb_cnf::ConfigMap;
use surrealdb_types::{RecordId, ToSql, Variables};

use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;
use crate::kvs::{Datastore, StatementCacheStats};

const PEOPLE: &str = "
	DEFINE TABLE person SCHEMALESS;
	CREATE person:1 SET name = 'ann', age = 31;
	CREATE person:2 SET name = 'bob', age = 25;
	CREATE person:3 SET name = 'cat', age = 40;
	CREATE person:4 SET name = 'dan', age = 25;
";

/// `person:n` as the variable `id`.
fn person(n: i64) -> Variables {
	let mut vars = Variables::new();
	vars.insert("id", RecordId::new("person", n));
	vars
}

/// `n` as the variable `n`.
fn number(n: i64) -> Variables {
	let mut vars = Variables::new();
	vars.insert("n", n);
	vars
}

/// The value the first statement of `sql` answers, as SurrealQL; a failing statement fails the
/// test.
async fn answer(ds: &Datastore, session: &Session, sql: &str, vars: Option<Variables>) -> String {
	let mut responses = ds.execute(sql, session, vars).await.expect("the request runs");
	responses.remove(0).result.expect("the statement answers").to_sql()
}

/// The value the last statement of `sql` answers, as SurrealQL.
async fn last_answer(ds: &Datastore, session: &Session, sql: &str) -> String {
	let responses = ds.execute(sql, session, None).await.expect("the request runs");
	responses.into_iter().last().expect("a statement").result.expect("answers").to_sql()
}

/// `after` less `before`.
fn since(before: StatementCacheStats, after: StatementCacheStats) -> StatementCacheStats {
	StatementCacheStats {
		hits: after.hits - before.hits,
		misses: after.misses - before.misses,
		invalidations: after.invalidations - before.invalidations,
	}
}

fn stats(hits: u64, misses: u64, invalidations: u64) -> StatementCacheStats {
	StatementCacheStats {
		hits,
		misses,
		invalidations,
	}
}

#[tokio::test]
async fn a_statement_is_served_the_compilation_kept_for_it_under_other_values() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	assert_eq!(now(), stats(0, 0, 0));
	for (n, name) in [(1, "ann"), (2, "bob"), (3, "cat"), (4, "dan"), (2, "bob")] {
		let got =
			answer(ds, &owner, "SELECT name FROM type::record('person', $n)", Some(number(n)))
				.await;
		assert_eq!(got, format!("[{{ name: '{name}' }}]"), "`$n` = {n}");
	}
	assert_eq!(now(), stats(4, 1, 0));
	for (n, name) in [(3, "cat"), (1, "ann"), (3, "cat")] {
		let sql = "SELECT VALUE name FROM type::record('person', $n)";
		let got = answer(ds, &owner, sql, Some(number(n))).await;
		assert_eq!(got, format!("['{name}']"), "`$n` = {n}");
	}
	assert_eq!(now(), stats(6, 2, 0));
}

#[tokio::test]
async fn a_source_named_by_a_variable_is_compiled_with_its_request() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let sql = "SELECT VALUE name FROM $src ORDER BY name";
	let bind = |value: surrealdb_types::Value| {
		let mut vars = Variables::new();
		vars.insert("src", value);
		Some(vars)
	};
	let record = |n: i64| surrealdb_types::Value::RecordId(RecordId::new("person", n));
	let table = surrealdb_types::Value::Table(surrealdb_types::Table::new("person"));
	let array =
		surrealdb_types::Value::Array(surrealdb_types::Array::from(vec![record(4), record(1)]));
	assert_eq!(answer(ds, &owner, sql, bind(record(2))).await, "['bob']");
	assert_eq!(answer(ds, &owner, sql, bind(table)).await, "['ann', 'bob', 'cat', 'dan']");
	assert_eq!(answer(ds, &owner, sql, bind(array)).await, "['ann', 'dan']");
	assert_eq!(answer(ds, &owner, sql, bind(record(3))).await, "['cat']");
	// Main plans `FROM $src` for the table or record the value names.
	assert_eq!(now(), stats(0, 0, 0));
}

#[tokio::test]
async fn a_value_a_let_binds_is_the_value_the_statement_reads() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	for (min, expected) in [
		(30, "['ann', 'cat']"),
		(26, "['ann', 'cat']"),
		(40, "['cat']"),
		(0, "['ann', 'bob', 'cat', 'dan']"),
		(30, "['ann', 'cat']"),
	] {
		let sql = format!(
			"LET $min = {min}; SELECT VALUE name FROM person WHERE age >= $min ORDER BY name"
		);
		assert_eq!(last_answer(ds, &owner, &sql).await, expected, "`$min` = {min}");
	}
}

#[tokio::test]
async fn a_write_keyed_by_a_record_call_is_served_from_the_cache() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	for n in 10..14 {
		let sql = "CREATE type::record('person', $n) SET name = 'x'";
		answer(ds, &owner, sql, Some(number(n))).await;
		answer(ds, &owner, "UPDATE type::record('person', $n) SET age = 1", Some(number(n))).await;
		answer(ds, &owner, "DELETE type::record('person', $n)", Some(number(n))).await;
	}
	assert_eq!(now(), stats(9, 3, 0));
}

#[tokio::test]
async fn a_field_defined_or_removed_changes_what_a_kept_statement_reads() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let read =
		|n: i64| answer(ds, &owner, "SELECT * FROM type::record('person', $n)", Some(number(n)));
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann' }]");
	assert_eq!(read(2).await, "[{ age: 25, id: person:2, name: 'bob' }]");
	let before = now();
	assert_eq!(before, stats(1, 1, 0));

	db.run("DEFINE FIELD twice ON person COMPUTED age * 2").await;
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann', twice: 62 }]");
	assert_eq!(read(2).await, "[{ age: 25, id: person:2, name: 'bob', twice: 50 }]");
	let after = since(before, now());
	assert_eq!(after.hits + after.misses, 2, "{after:?}");

	db.run("REMOVE FIELD twice ON person").await;
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann' }]");
	assert_eq!(read(3).await, "[{ age: 40, id: person:3, name: 'cat' }]");
}

const ACCESS: &str = "
	DEFINE ACCESS user ON DATABASE TYPE RECORD;
	DEFINE TABLE doc SCHEMALESS PERMISSIONS FULL;
	CREATE doc:1 SET owner = user:alice;
	CREATE doc:2 SET owner = user:bob;
";

fn record_user(user: &str) -> Session {
	let rid = surrealdb_types::Value::RecordId(RecordId::new("user", user));
	Session::for_record("test", "test", "user", rid)
}

#[tokio::test]
async fn a_table_redefined_or_removed_changes_what_a_kept_statement_is_allowed() {
	let db = TestDb::new_with_auth(ACCESS).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let alice = record_user("alice");
	let sql = "SELECT VALUE id FROM type::record('doc', $n)";
	let doc = |n: i64| {
		let mut vars = Variables::new();
		vars.insert("n", n);
		vars
	};
	let read = |n: i64| answer(ds, &alice, sql, Some(doc(n)));
	assert_eq!(read(1).await, "[doc:1]");
	assert_eq!(read(2).await, "[doc:2]");
	assert_eq!(now(), stats(1, 1, 0));

	db.run("DEFINE TABLE OVERWRITE doc SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth")
		.await;
	assert_eq!(read(1).await, "[doc:1]");
	assert_eq!(read(2).await, "[]");

	db.run("DEFINE TABLE OVERWRITE doc SCHEMALESS PERMISSIONS NONE").await;
	assert_eq!(read(1).await, "[]");

	db.run("DEFINE TABLE OVERWRITE doc SCHEMALESS PERMISSIONS FULL").await;
	assert_eq!(read(2).await, "[doc:2]");

	db.run("REMOVE TABLE doc").await;
	let removed = ds.execute(sql, &alice, Some(doc(1))).await.expect("the request runs").remove(0);
	let error = removed.result.expect_err("a table that is not defined is not read");
	assert!(error.message().contains("does not exist"), "{error}");
}

#[tokio::test]
async fn a_table_defined_after_a_statement_that_failed_on_it_is_read_by_it() {
	let db = TestDb::new("").await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let sql = "SELECT * FROM type::record('late', $n)";
	let missing = |what: &str| format!("{what}: the table does not exist");
	let read = || async {
		match ds
			.execute(sql, &owner, Some(number(1)))
			.await
			.expect("the request runs")
			.remove(0)
			.result
		{
			Ok(value) => value.to_sql(),
			Err(e) => {
				assert!(e.message().contains("does not exist"), "{e}");
				missing("error")
			}
		}
	};
	assert_eq!(read().await, missing("error"));
	db.run(
		"DEFINE TABLE late SCHEMAFULL; DEFINE FIELD v ON late TYPE int DEFAULT 7; CREATE late:1",
	)
	.await;
	assert_eq!(read().await, "[{ id: late:1, v: 7 }]");
	db.run("REMOVE TABLE late").await;
	assert_eq!(read().await, missing("error"));
}

#[tokio::test]
async fn a_database_with_another_name_is_served_its_own_compilation() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	db.run("DEFINE DATABASE other; USE DB other; DEFINE TABLE person SCHEMALESS; CREATE person:1 SET name = 'zed'")
		.await;
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let other = Session::owner().with_ns("test").with_db("other");
	let sql = "SELECT VALUE name FROM type::record('person', $n)";
	assert_eq!(answer(ds, &owner, sql, Some(number(1))).await, "['ann']");
	assert_eq!(answer(ds, &other, sql, Some(number(1))).await, "['zed']");
	assert_eq!(answer(ds, &owner, sql, Some(number(1))).await, "['ann']");
	assert_eq!(now(), stats(1, 2, 0));
}

/// Statements run with their variables, as `(statement, variable name, values)`.
const READS: &[(&str, &str, &[i64])] = &[
	("SELECT * FROM $id", "id", &[1, 2, 3, 4, 9]),
	("SELECT VALUE name FROM $id", "id", &[4, 1]),
	("SELECT * FROM ONLY $id", "id", &[3, 9, 1]),
	("SELECT name FROM $id LIMIT 1 FETCH friends", "id", &[2, 9]),
	("SELECT name, age FROM type::record('person', $n)", "n", &[1, 2, 3, 4, 9]),
	("SELECT VALUE id FROM person WHERE age = $n ORDER BY id", "n", &[25, 31, 99]),
	("SELECT * FROM person WHERE age > $n ORDER BY age, id LIMIT 2", "n", &[0, 26, 40]),
	("SELECT VALUE array::len(<array> $n) FROM ONLY $id", "id", &[1]),
	("SELECT count() FROM person WHERE age = $n GROUP ALL", "n", &[25, 7]),
	("RETURN $n + 1", "n", &[1, 2]),
	("SELECT VALUE (SELECT VALUE name FROM $id) FROM person:1", "id", &[2, 3]),
	("SELECT VALUE name FROM person ORDER BY name LIMIT $n", "n", &[1, 3]),
];

/// The answers of every statement of [`READS`] against a datastore built with `config`.
async fn run_reads(config: ConfigMap) -> (Vec<String>, StatementCacheStats) {
	let db = TestDb::new_with_config(PEOPLE, config).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let mut answers = Vec::new();
	for round in 0..2 {
		for (sql, name, values) in READS {
			for value in *values {
				let mut vars = Variables::new();
				match *name {
					"id" => vars.insert("id", RecordId::new("person", *value)),
					_ => vars.insert("n", *value),
				}
				let mut responses = ds.execute(sql, &owner, Some(vars)).await.expect("runs");
				let result = responses.remove(0).result;
				let shown = match result {
					Ok(value) => value.to_sql(),
					Err(e) => format!("error: {e}"),
				};
				answers.push(format!("round {round}: {sql} [{value}] => {shown}"));
			}
		}
	}
	(answers, now())
}

#[tokio::test]
async fn the_answers_are_the_same_with_the_cache_on_and_off() {
	let (on, kept) = run_reads(ConfigMap::empty()).await;
	let (off, none) =
		run_reads(ConfigMap::empty().with_key_value("statement_cache_size", "0")).await;
	assert_eq!(on.len(), off.len());
	for (on, off) in on.iter().zip(&off) {
		assert_eq!(on, off);
	}
	assert!(kept.hits > kept.misses, "{kept:?}");
	assert_eq!(none.hits, 0, "{none:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_and_catalog_changes_each_read_a_consistent_catalog() {
	const READERS: usize = 6;
	const ROUNDS: i64 = 60;
	let db = Arc::new(TestDb::new(PEOPLE).await);
	let mut tasks = tokio::task::JoinSet::new();
	for reader in 0..READERS {
		let db = Arc::clone(&db);
		tasks.spawn(async move {
			let (ds, owner) = (db.datastore(), TestDb::owner());
			for round in 0..ROUNDS {
				let n = (round + reader as i64) % 4 + 1;
				let rows = ds
					.execute("SELECT * FROM type::record('person', $n)", &owner, Some(number(n)))
					.await
					.expect("the request runs")
					.remove(0)
					.result
					.expect("the statement answers")
					.to_sql();
				let age = [31, 25, 40, 25][(n - 1) as usize];
				let plain = format!("id: person:{n}");
				assert!(rows.contains(&plain), "person:{n} is read: {rows}");
				let twice = format!("twice: {}", age * 2);
				assert!(
					rows.contains("twice") == rows.contains(&twice),
					"a computed field is read whole or not at all: {rows}"
				);
			}
		});
	}
	let definer = Arc::clone(&db);
	tasks.spawn(async move {
		for _ in 0..ROUNDS / 3 {
			definer.run("DEFINE FIELD twice ON person COMPUTED age * 2").await;
			tokio::task::yield_now().await;
			definer.run("REMOVE FIELD twice ON person").await;
		}
	});
	while let Some(done) = tasks.join_next().await {
		done.expect("no task panics");
	}
	let kept = db.datastore().statement_cache_stats();
	assert!(kept.hits > 0, "{kept:?}");
	// What follows the last change reads what the catalog holds.
	let rows = answer(
		db.datastore(),
		&TestDb::owner(),
		"SELECT * FROM type::record('person', $n)",
		Some(number(1)),
	)
	.await;
	assert_eq!(rows, "[{ age: 31, id: person:1, name: 'ann' }]");
}

#[tokio::test]
async fn a_table_or_field_altered_changes_what_a_kept_statement_reads() {
	let db = TestDb::new_with_auth(ACCESS).await;
	let ds = db.datastore();
	let alice = record_user("alice");
	let sql = "SELECT * FROM $id";
	let doc = |n: i64| {
		let mut vars = Variables::new();
		vars.insert("id", RecordId::new("doc", n));
		Some(vars)
	};
	db.run(
		"DEFINE FIELD secret ON doc TYPE string PERMISSIONS FULL; UPDATE doc:1 SET secret = 's1'",
	)
	.await;
	let shown = "[{ id: doc:1, owner: user:alice, secret: 's1' }]";
	assert_eq!(answer(ds, &alice, sql, doc(1)).await, shown);
	assert_eq!(answer(ds, &alice, sql, doc(1)).await, shown);
	db.run("ALTER FIELD secret ON doc PERMISSIONS NONE").await;
	assert_eq!(answer(ds, &alice, sql, doc(1)).await, "[{ id: doc:1, owner: user:alice }]");
	db.run("ALTER TABLE doc PERMISSIONS NONE").await;
	assert_eq!(answer(ds, &alice, sql, doc(1)).await, "[]");
	db.run("ALTER TABLE doc PERMISSIONS FULL").await;
	assert_eq!(answer(ds, &alice, sql, doc(1)).await, "[{ id: doc:1, owner: user:alice }]");
}

#[tokio::test]
async fn a_table_defined_after_a_kept_statement_read_it_absent_is_read() {
	let db = TestDb::new("").await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let sql = "SELECT VALUE v FROM $id";
	let row = |n: i64| {
		let mut vars = Variables::new();
		vars.insert("id", RecordId::new("fresh", n));
		Some(vars)
	};
	let owner = &owner;
	let read = |n: i64| async move {
		match ds.execute(sql, owner, row(n)).await.expect("the request runs").remove(0).result {
			Ok(value) => value.to_sql(),
			Err(e) => format!("error: {}", e.message()),
		}
	};
	let before = read(1).await;
	assert_eq!(before, read(2).await);
	db.run("DEFINE TABLE fresh SCHEMALESS; CREATE fresh:1 SET v = 1; CREATE fresh:2 SET v = 2")
		.await;
	assert_eq!(read(1).await, "[1]");
	assert_eq!(read(2).await, "[2]");
}

#[tokio::test]
async fn a_field_permission_changes_what_a_kept_statement_shows() {
	let db = TestDb::new_with_auth(ACCESS).await;
	let ds = db.datastore();
	let alice = record_user("alice");
	let sql = "SELECT * FROM $id";
	let doc = |n: i64| {
		let mut vars = Variables::new();
		vars.insert("id", RecordId::new("doc", n));
		Some(vars)
	};
	db.run("UPDATE doc:1 SET secret = 's1'; UPDATE doc:2 SET secret = 's2'").await;
	assert_eq!(
		answer(ds, &alice, sql, doc(1)).await,
		"[{ id: doc:1, owner: user:alice, secret: 's1' }]"
	);
	db.run("DEFINE FIELD secret ON doc PERMISSIONS FOR select NONE").await;
	assert_eq!(answer(ds, &alice, sql, doc(1)).await, "[{ id: doc:1, owner: user:alice }]");
	assert_eq!(answer(ds, &alice, sql, doc(2)).await, "[{ id: doc:2, owner: user:bob }]");
	// The owner is not bound by the permission.
	assert_eq!(
		answer(ds, &TestDb::owner(), sql, doc(2)).await,
		"[{ id: doc:2, owner: user:bob, secret: 's2' }]"
	);
	db.run("DEFINE FIELD OVERWRITE secret ON doc PERMISSIONS FULL").await;
	assert_eq!(
		answer(ds, &alice, sql, doc(2)).await,
		"[{ id: doc:2, owner: user:bob, secret: 's2' }]"
	);
}

#[tokio::test]
async fn record_users_sharing_a_kept_statement_each_see_only_what_they_may() {
	let db = TestDb::new_with_auth(ACCESS).await;
	let ds = db.datastore();
	db.run("DEFINE TABLE OVERWRITE doc SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth")
		.await;
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let (alice, bob) = (record_user("alice"), record_user("bob"));
	let sql = "SELECT VALUE id FROM type::record('doc', $n)";
	let doc = |n: i64| {
		let mut vars = Variables::new();
		vars.insert("n", n);
		Some(vars)
	};
	for _ in 0..2 {
		assert_eq!(answer(ds, &alice, sql, doc(1)).await, "[doc:1]");
		assert_eq!(answer(ds, &alice, sql, doc(2)).await, "[]");
		assert_eq!(answer(ds, &bob, sql, doc(1)).await, "[]");
		assert_eq!(answer(ds, &bob, sql, doc(2)).await, "[doc:2]");
	}
	let kept = now();
	assert!(kept.hits > 0, "{kept:?}");
}

#[tokio::test]
async fn a_field_defined_in_a_cancelled_transaction_is_never_read_by_a_kept_statement() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let read = |n: i64| answer(ds, &owner, "SELECT * FROM $id", Some(person(n)));
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann' }]");
	let mut vars = Variables::new();
	vars.insert("id", RecordId::new("person", 2));
	let inside = ds
		.execute(
			"BEGIN; DEFINE FIELD twice ON person COMPUTED age * 2; SELECT * FROM $id; CANCEL;",
			&owner,
			Some(vars),
		)
		.await
		.expect("the request runs");
	drop(inside);
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann' }]");
	assert_eq!(read(2).await, "[{ age: 25, id: person:2, name: 'bob' }]");
}

#[tokio::test]
async fn a_database_removed_and_defined_again_is_read_afresh() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let read = |n: i64| answer(ds, &owner, "SELECT VALUE name FROM $id", Some(person(n)));
	assert_eq!(read(1).await, "['ann']");
	assert_eq!(read(1).await, "['ann']");
	db.run("REMOVE DATABASE test; DEFINE DATABASE test; USE DB test; DEFINE TABLE person SCHEMALESS; CREATE person:1 SET name = 'new'")
		.await;
	assert_eq!(read(1).await, "['new']");
	assert_eq!(read(2).await, "[]");
}

#[tokio::test]
async fn a_param_or_function_redefined_changes_what_a_kept_statement_reads() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	db.run(
		"DEFINE PARAM $greeting VALUE 'hi'; DEFINE FUNCTION fn::tag($n: string) { RETURN 'a-' + $n }",
	)
	.await;
	let sql = "SELECT VALUE [$greeting, fn::tag(name)] FROM $id";
	let read = |n: i64| answer(ds, &owner, sql, Some(person(n)));
	assert_eq!(read(1).await, "[['hi', 'a-ann']]");
	assert_eq!(read(2).await, "[['hi', 'a-bob']]");
	db.run("DEFINE PARAM OVERWRITE $greeting VALUE 'yo'").await;
	assert_eq!(read(1).await, "[['yo', 'a-ann']]");
	db.run("DEFINE FUNCTION OVERWRITE fn::tag($n: string) { RETURN 'b-' + $n }").await;
	assert_eq!(read(2).await, "[['yo', 'b-bob']]");
}

#[tokio::test]
async fn a_kept_statement_is_served_when_its_request_arrives_and_binds_nothing_again() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	// In one transaction, so the second statement is compiled with the request.
	let sql = "BEGIN; SELECT VALUE name FROM person:1; SELECT VALUE name FROM type::record('person', $n); COMMIT";
	let served = crate::exec::compiles::statements_after_arrival();
	let responses = ds.execute(sql, &owner, Some(number(2))).await.expect("the request runs");
	let read = responses.into_iter().nth(2).expect("the second select");
	assert_eq!(read.result.expect("answers").to_sql(), "['bob']");
	// Each select is missed and kept: the first for the table its record names.
	assert_eq!(now(), stats(0, 2, 0), "the statements are missed and kept");
	assert_eq!(
		crate::exec::compiles::statements_after_arrival(),
		served,
		"a statement the cache keeps is served as its request arrives, not when it is reached"
	);

	let read = |n: i64| {
		answer(ds, &owner, "SELECT VALUE name FROM type::record('person', $n)", Some(number(n)))
	};
	let binds = crate::exec::planner::COMPILES.with(std::cell::Cell::get);
	assert_eq!(read(3).await, "['cat']");
	assert_eq!(now(), stats(1, 2, 0));
	assert_eq!(
		crate::exec::planner::COMPILES.with(std::cell::Cell::get),
		binds,
		"a statement served the kept compilation is neither bound nor planned again"
	);
	assert_eq!(crate::exec::compiles::statements_after_arrival(), served);
}

#[tokio::test]
async fn a_field_defined_on_a_table_a_kept_statement_names_changes_what_it_reads() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let sql = "SELECT * FROM type::record('person', $n)";
	let read = |n: i64| answer(ds, &owner, sql, Some(number(n)));
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann' }]");
	assert_eq!(read(2).await, "[{ age: 25, id: person:2, name: 'bob' }]");
	db.run("DEFINE FIELD twice ON person COMPUTED age * 2").await;
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann', twice: 62 }]");
	db.run("DEFINE FIELD OVERWRITE twice ON person COMPUTED age * 3").await;
	assert_eq!(read(2).await, "[{ age: 25, id: person:2, name: 'bob', twice: 75 }]");
	db.run("REMOVE FIELD twice ON person").await;
	assert_eq!(read(1).await, "[{ age: 31, id: person:1, name: 'ann' }]");
	db.run("REMOVE TABLE person").await;
	let removed = ds.execute(sql, &owner, Some(number(1))).await.expect("runs").remove(0).result;
	assert!(removed.as_ref().map_or(true, |v| v.to_sql() == "[]"), "{removed:?}");
}

const SOURCES: &str = "
	DEFINE TABLE person SCHEMALESS;
	DEFINE INDEX person_age ON person FIELDS age;
	CREATE person:1 SET name = 'ann', age = 31, friends = [person:2, person:3];
	CREATE person:2 SET name = 'bob', age = 25;
	CREATE person:3 SET name = 'cat', age = 40;
	DEFINE TABLE pts SCHEMALESS;
	DEFINE INDEX hnsw ON pts FIELDS v HNSW DIMENSION 2 DIST EUCLIDEAN;
	CREATE pts:1 SET v = [1, 1]; CREATE pts:2 SET v = [3, 3]; CREATE pts:3 SET v = [9, 9];
	DEFINE TABLE follows TYPE RELATION IN person OUT person LIGHTWEIGHT;
	RELATE person:1->follows->person:2; RELATE person:2->follows->person:3;
	DEFINE ANALYZER simple TOKENIZERS blank,class FILTERS lowercase;
	DEFINE TABLE doc SCHEMALESS;
	DEFINE INDEX doc_title ON doc FIELDS title FULLTEXT ANALYZER simple BM25;
	CREATE doc:1 SET title = 'hello world'; CREATE doc:2 SET title = 'goodbye';
";

/// The answer of `sql` with `vars` bound, as SurrealQL, or its error.
async fn either(ds: &Datastore, sql: &str, vars: Option<Variables>) -> String {
	match ds.execute(sql, &TestDb::owner(), vars).await.expect("the request runs").remove(0).result
	{
		Ok(value) => value.to_sql(),
		Err(e) => format!("error: {}", e.message()),
	}
}

fn bound(name: &str, value: surrealdb_types::Value) -> Option<Variables> {
	let mut vars = Variables::new();
	vars.insert(name, value);
	Some(vars)
}

fn table(name: &str) -> surrealdb_types::Value {
	surrealdb_types::Value::Table(surrealdb_types::Table::new(name))
}

fn record(table: &str, key: i64) -> surrealdb_types::Value {
	surrealdb_types::Value::RecordId(RecordId::new(table, key))
}

/// A statement whose `FROM $param` is bound to a table or a record answers as the statement with
/// the value written in place does, every time, and is planned with its request as that one is:
/// the plan depends on the table the value names.
#[tokio::test]
async fn a_source_bound_to_a_table_or_a_record_is_planned_as_the_value_written_in_place() {
	let db = TestDb::new(SOURCES).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	let cases: Vec<(&str, &str, Option<Variables>)> = vec![
		(
			"SELECT VALUE id FROM $t WHERE age = 25",
			"SELECT VALUE id FROM person WHERE age = 25",
			bound("t", table("person")),
		),
		(
			"SELECT VALUE id FROM $t WHERE v <|2,40|> [0, 0]",
			"SELECT VALUE id FROM pts WHERE v <|2,40|> [0, 0]",
			bound("t", table("pts")),
		),
		(
			"SELECT VALUE id FROM $t ORDER BY id",
			"SELECT VALUE id FROM follows ORDER BY id",
			bound("t", table("follows")),
		),
		(
			"SELECT VALUE id FROM $t WITH INDEX nope WHERE age = 25",
			"SELECT VALUE id FROM person WITH INDEX nope WHERE age = 25",
			bound("t", table("person")),
		),
		(
			"SELECT id, search::score(1) AS s FROM $t WHERE title @1@ 'hello'",
			"SELECT id, search::score(1) AS s FROM doc WHERE title @1@ 'hello'",
			bound("t", table("doc")),
		),
		(
			"SELECT VALUE id FROM $id WHERE title @@ 'hello'",
			"SELECT VALUE id FROM doc:1 WHERE title @@ 'hello'",
			bound("id", record("doc", 1)),
		),
	];
	for (param, literal, vars) in cases {
		let expected = either(ds, literal, None).await;
		for round in 0..2 {
			assert_eq!(either(ds, param, vars.clone()).await, expected, "{param}, round {round}");
		}
	}
	assert_eq!(
		since(base, ds.statement_cache_stats()),
		stats(0, 0, 0),
		"a source bound to a table or a record is compiled with its request"
	);
}

/// A name a source's expression reads in a filter or a subquery is a value its plan may fold, not
/// a source: the statement is compiled with its request.
#[tokio::test]
async fn a_name_a_source_reads_in_a_filter_or_a_subquery_is_not_read_as_a_source() {
	let db = TestDb::new(SOURCES).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	let mut vars = Variables::new();
	vars.insert("id", RecordId::new("person", 1));
	vars.insert("min", 30);
	assert_eq!(
		either(ds, "SELECT VALUE name FROM $id.friends[WHERE age > $min]", Some(vars)).await,
		"['cat']"
	);
	let got = either(
		ds,
		"SELECT VALUE name FROM type::record('person', (SELECT VALUE record::id(id) FROM person WHERE age = $x)[0])",
		{ let mut vars = Variables::new(); vars.insert("x", 25); Some(vars) },
	)
	.await;
	assert_eq!(got, "['bob']");
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

/// A kept statement's plan reads neither the table its source names nor a parameter's definition:
/// main plans `FROM type::record(<table>, $n)` as a value the statement computes, and a stored
/// parameter is read when the statement runs. Defining or removing an index of the table, or
/// redefining the parameter, leaves the kept plan standing, and each read after is a hit that
/// answers the catalog as it stands. A change of the database is a miss.
#[tokio::test]
async fn a_kept_plan_is_served_across_changes_it_did_not_read_and_compiled_again_after_one_it_did()
{
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	db.run("DEFINE PARAM $tag VALUE 'a-'").await;
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let sql = "SELECT VALUE $tag + name FROM type::record('person', $n)";
	let read = |n: i64| answer(ds, &owner, sql, Some(number(n)));
	assert_eq!(read(2).await, "['a-bob']");
	assert_eq!(read(4).await, "['a-dan']");
	assert_eq!(now(), stats(1, 1, 0));
	db.run("DEFINE PARAM OVERWRITE $tag VALUE 'b-'").await;
	assert_eq!(read(1).await, "['b-ann']");
	assert_eq!(now(), stats(2, 1, 0), "the parameter is read when the statement runs");
	db.run("DEFINE INDEX person_age ON person FIELDS age").await;
	assert_eq!(read(3).await, "['b-cat']");
	assert_eq!(now(), stats(3, 1, 0), "the plan read no index of the table");
	db.run("REMOVE INDEX person_age ON person").await;
	assert_eq!(read(2).await, "['b-bob']");
	assert_eq!(now(), stats(4, 1, 0));
	db.run(
		"REMOVE DATABASE test; DEFINE DATABASE test; USE DB test; DEFINE PARAM $tag VALUE 'c-'; \
		 DEFINE TABLE person SCHEMALESS; CREATE person:1 SET name = 'new'",
	)
	.await;
	assert_eq!(read(1).await, "['c-new']");
	assert_eq!(now(), stats(4, 2, 0), "a database defined again is compiled for afresh");
}

const CLASSES: &str = "
	DEFINE ACCESS user ON DATABASE TYPE RECORD;
	DEFINE TABLE pk SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON pk TYPE string;
	DEFINE FIELD secret ON pk TYPE string PERMISSIONS FOR select NONE;
	DEFINE FIELD owner ON pk TYPE record<user>;
	DEFINE TABLE ls SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth;
	CREATE pk:1 SET name = 'p1', secret = 's1', owner = user:alice;
	CREATE pk:2 SET name = 'p2', secret = 's2', owner = user:bob;
	CREATE ls:1 SET name = 'l1', owner = user:alice, extra = true;
	CREATE ls:2 SET name = 'l2', owner = user:bob;
";

/// The answer of `sql` with `vars` bound, as SurrealQL, or its error, for `session`.
async fn either_as(
	ds: &Datastore,
	session: &Session,
	sql: &str,
	vars: Option<Variables>,
) -> String {
	match ds.execute(sql, session, vars).await.expect("the request runs").remove(0).result {
		Ok(value) => value.to_sql(),
		Err(e) => format!("error: {}", e.message()),
	}
}

/// `value` written in place of `$id` in `sql`.
fn written(sql: &str, value: &surrealdb_types::Value) -> String {
	sql.replace("$id", &value.to_sql())
}

/// A statement that reads `FROM $id` only as its source is kept for the class of the value: two
/// records of one table share one compilation, each answered with its own row, and a record of
/// another table is compiled afresh and kept beside it.
#[tokio::test]
async fn a_source_variable_is_kept_for_the_table_its_record_names() {
	let db = TestDb::new(CLASSES).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	for sql in ["SELECT * FROM $id", "SELECT name FROM ONLY $id"] {
		let mut seen = Vec::new();
		for (value, served) in [
			(record("pk", 1), stats(0, 1, 0)),
			(record("pk", 2), stats(1, 0, 0)),
			(record("ls", 1), stats(0, 1, 0)),
			(record("pk", 1), stats(1, 0, 0)),
			(record("ls", 2), stats(1, 0, 0)),
		] {
			// The statement written with the value in place is kept apart from this one.
			let want = either_as(ds, &owner, &written(sql, &value), None).await;
			let at = now();
			let got = either_as(ds, &owner, sql, bound("id", value.clone())).await;
			assert_eq!(got, want, "{sql}");
			assert_eq!(since(at, now()), served, "{sql} with {}", value.to_sql());
			seen.push(got);
		}
		assert_ne!(seen[0], seen[1], "each record answers its own row");
		assert_eq!(seen[0], seen[3]);
	}
}

/// A record user is shown what the table the record names allows, cached or not: the field a
/// permission hides on one table, the rows another table's permission refuses.
#[tokio::test]
async fn a_kept_source_variable_enforces_the_permissions_of_the_table_its_record_names() {
	for size in [None, Some("0")] {
		let config = match size {
			Some(size) => ConfigMap::empty().with_key_value("statement_cache_size", size),
			None => ConfigMap::empty(),
		};
		let db = TestDb::new_with_auth_and_config(CLASSES, config).await;
		let ds = db.datastore();
		let alice = record_user("alice");
		for sql in ["SELECT * FROM $id", "SELECT * FROM ONLY $id", "SELECT VALUE secret FROM $id"] {
			for _ in 0..2 {
				for value in [record("pk", 1), record("ls", 1), record("ls", 2), record("pk", 2)] {
					assert_eq!(
						either_as(ds, &alice, sql, bound("id", value.clone())).await,
						either_as(ds, &alice, &written(sql, &value), None).await,
						"{sql} with {} (cache size {size:?})",
						value.to_sql(),
					);
				}
			}
		}
	}
}

/// A value that is not a record id naming one record, or an array of them, is never served a kept
/// compilation: the statement is compiled with its request and answers as main does.
#[tokio::test]
async fn a_source_variable_bound_to_another_value_is_compiled_with_its_request() {
	let range = surrealdb_types::Value::RecordId(RecordId::new(
		"pk",
		surrealdb_types::RecordIdKey::Range(Box::new(surrealdb_types::RecordIdKeyRange {
			start: std::ops::Bound::Included(surrealdb_types::RecordIdKey::Number(1)),
			end: std::ops::Bound::Included(surrealdb_types::RecordIdKey::Number(2)),
		})),
	));
	let mixed = surrealdb_types::Value::Array(surrealdb_types::Array::from(vec![
		record("pk", 1),
		surrealdb_types::Value::String("pk".into()),
	]));
	let object = {
		let mut object = surrealdb_types::Object::new();
		object.insert("a".to_owned(), surrealdb_types::Value::Number(1.into()));
		surrealdb_types::Value::Object(object)
	};
	let values = [
		table("pk"),
		surrealdb_types::Value::String("pk".into()),
		range,
		mixed,
		surrealdb_types::Value::None,
		object,
	];
	let cached = TestDb::new(CLASSES).await;
	let plain = TestDb::new_with_config(
		CLASSES,
		ConfigMap::empty().with_key_value("statement_cache_size", "0"),
	)
	.await;
	let owner = TestDb::owner();
	let base = cached.datastore().statement_cache_stats();
	for sql in ["SELECT * FROM $id", "SELECT * FROM ONLY $id"] {
		for value in &values {
			for _ in 0..2 {
				assert_eq!(
					either_as(cached.datastore(), &owner, sql, bound("id", value.clone())).await,
					either_as(plain.datastore(), &owner, sql, bound("id", value.clone())).await,
					"{sql} with {}",
					value.to_sql(),
				);
			}
		}
	}
	assert_eq!(since(base, cached.datastore().statement_cache_stats()), stats(0, 0, 0));
}

/// An array of record ids is kept for the tables it names, whatever records of them it holds; an
/// array naming other tables, or none, is compiled afresh. Missing records, a table that does not
/// exist and `ONLY` over an array answer as the value written in place does.
#[tokio::test]
async fn a_source_variable_bound_to_records_is_kept_for_the_tables_they_name() {
	let db = TestDb::new(CLASSES).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let array = |items: Vec<surrealdb_types::Value>| {
		surrealdb_types::Value::Array(surrealdb_types::Array::from(items))
	};
	let sql = "SELECT VALUE name FROM $id";
	for (value, served) in [
		(array(vec![record("pk", 1), record("ls", 1)]), stats(0, 1, 0)),
		(array(vec![record("ls", 2), record("pk", 2), record("pk", 1)]), stats(1, 0, 0)),
		(array(vec![record("pk", 9)]), stats(0, 1, 0)),
		(array(vec![record("pk", 2)]), stats(1, 0, 0)),
		(array(vec![]), stats(0, 1, 0)),
	] {
		let at = now();
		assert_eq!(
			either_as(ds, &owner, sql, bound("id", value.clone())).await,
			either_as(ds, &owner, &written(sql, &value), None).await,
			"{}",
			value.to_sql(),
		);
		assert_eq!(since(at, now()), served, "{}", value.to_sql());
	}
	for (sql, value) in [
		("SELECT * FROM ONLY $id", array(vec![record("pk", 1), record("pk", 2)])),
		("SELECT * FROM ONLY $id", record("pk", 9)),
		("SELECT * FROM ONLY $id", record("nosuch", 1)),
		("SELECT * FROM $id", record("nosuch", 1)),
		("SELECT * FROM $id", array(vec![record("nosuch", 1), record("pk", 1)])),
	] {
		for _ in 0..2 {
			assert_eq!(
				either_as(ds, &owner, sql, bound("id", value.clone())).await,
				either_as(ds, &owner, &written(sql, &value), None).await,
				"{sql} with {}",
				value.to_sql(),
			);
		}
	}
}

/// A kept compilation reads the table its source's record names as the catalog holds it when the
/// statement runs: a field defined on it afterwards is read, and one removed is not.
#[tokio::test]
async fn a_field_defined_on_the_table_a_kept_source_variable_names_is_read() {
	let db = TestDb::new(CLASSES).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let sql = "SELECT VALUE twice FROM ONLY $id";
	let read = |n: i64| either_as(ds, &owner, sql, bound("id", record("ls", n)));
	assert_eq!(read(1).await, "NONE");
	assert_eq!(read(2).await, "NONE");
	db.run("DEFINE FIELD twice ON ls COMPUTED string::concat(name, name)").await;
	assert_eq!(read(1).await, "'l1l1'");
	assert_eq!(read(2).await, "'l2l2'");
	db.run("REMOVE FIELD twice ON ls").await;
	assert_eq!(read(1).await, "NONE");
}

/// A statement that filters or orders the rows of `FROM $id`, or reads it with an index hint, is
/// compiled with its request: main resolves the source to the record the value names, and its plan
/// may choose by that record's table.
#[tokio::test]
async fn a_source_variable_a_statement_filters_or_orders_is_compiled_with_its_request() {
	let db = TestDb::new(CLASSES).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	for sql in [
		"SELECT * FROM $id WHERE name = 'p1'",
		"SELECT * FROM $id ORDER BY name",
		"SELECT * FROM $id WITH NOINDEX",
		"SELECT name, (SELECT VALUE name FROM pk:2) AS other FROM $id",
		"SELECT * FROM $id GROUP ALL",
	] {
		for n in [1, 2] {
			let value = record("pk", n);
			assert_eq!(
				either_as(ds, &owner, sql, bound("id", value.clone())).await,
				either_as(ds, &owner, &written(sql, &value), None).await,
				"{sql}",
			);
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

fn vector(values: &[f64]) -> surrealdb_types::Value {
	surrealdb_types::Value::Array(surrealdb_types::Array::from(
		values
			.iter()
			.map(|v| surrealdb_types::Value::Number(surrealdb_types::Number::from(*v)))
			.collect::<Vec<_>>(),
	))
}

/// The query vector of an approximate nearest-neighbour operator is read when the statement runs:
/// requests that bind other vectors to it are served the one compilation kept, and each answers as
/// the statement with the vector written in place does.
#[tokio::test]
async fn the_query_vector_of_an_approximate_search_is_read_when_the_statement_runs() {
	let db = TestDb::new(SOURCES).await;
	let reference = TestDb::new(SOURCES).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	let sql = "SELECT VALUE id FROM pts WHERE v <|2,40|> $q";
	let queries: [&[f64]; 4] = [&[0.0, 0.0], &[9.0, 9.0], &[3.0, 3.0], &[9.0, 9.0]];
	for query in queries {
		let written = format!("SELECT VALUE id FROM pts WHERE v <|2,40|> {:?}", query);
		let expected = either(reference.datastore(), &written, None).await;
		assert_eq!(either(ds, sql, bound("q", vector(query))).await, expected, "{query:?}");
	}
	let now = since(base, ds.statement_cache_stats());
	assert_eq!(now.misses, 1, "{now:?}");
	assert_eq!(now.hits, 3, "{now:?}");
}

/// A query vector the search cannot rank is refused when the statement runs, with the error the
/// statement with that value written in place raises, every time.
#[tokio::test]
async fn a_query_vector_of_the_wrong_shape_is_refused_when_the_statement_runs() {
	let db = TestDb::new(SOURCES).await;
	let ds = db.datastore();
	let sql = "SELECT VALUE id FROM pts WHERE v <|2,40|> $q";
	let wrong_dimension = vector(&[1.0, 2.0, 3.0]);
	let not_a_vector = surrealdb_types::Value::Number(surrealdb_types::Number::from(5_i64));
	let empty = vector(&[]);
	for (round, value) in [
		vector(&[1.0, 1.0]),
		wrong_dimension.clone(),
		not_a_vector.clone(),
		empty.clone(),
		vector(&[9.0, 9.0]),
	]
	.into_iter()
	.enumerate()
	{
		let got = either(ds, sql, bound("q", value.clone())).await;
		let written = format!("SELECT VALUE id FROM pts WHERE v <|2,40|> {}", value.to_sql());
		let want = either(ds, &written, None).await;
		assert_eq!(got.starts_with("error"), want.starts_with("error"), "round {round}: {got}");
		if !got.starts_with("error") {
			assert_eq!(got, want, "round {round}");
		}
	}
}

/// A catalog change the kept compilation depends on makes it stale: after the index is removed
/// the statement is compiled again for the catalog it now reads.
#[tokio::test]
async fn a_catalog_change_is_read_by_a_kept_approximate_search() {
	let db = TestDb::new(SOURCES).await;
	let ds = db.datastore();
	let sql = "SELECT VALUE id FROM pts WHERE v <|2,40|> $q";
	let vars = || bound("q", vector(&[1.0, 1.0]));
	let before = either(ds, sql, vars()).await;
	assert_eq!(either(ds, sql, vars()).await, before);
	db.run("REMOVE INDEX hnsw ON pts").await;
	let after = either(ds, sql, vars()).await;
	assert!(after.starts_with("error"), "no index serves the search: {after}");
}

/// A read that names no request variable is kept for its own text from the second time it is
/// written, and every later request is served the one kept, answering as the statement compiled
/// with its request does. A statement written once is not kept.
#[tokio::test]
async fn a_read_with_no_request_variable_is_kept_for_its_text_once_repeated() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let now = || since(base, ds.statement_cache_stats());
	let sql = "SELECT VALUE name FROM person WHERE age = 25 ORDER BY name";
	for _ in 0..5 {
		assert_eq!(answer(ds, &owner, sql, None).await, "['bob', 'dan']");
	}
	assert_eq!(now(), stats(3, 1, 0), "kept on the second request, served from the third");
	for age in 100..130 {
		let sql = format!("SELECT VALUE name FROM person WHERE age = {age}");
		assert_eq!(answer(ds, &owner, &sql, None).await, "[]");
	}
	assert_eq!(now(), stats(3, 1, 0), "a statement written once is not kept");
}

/// A scan write, a statement that reads a variable a `LET` binds and a statement that reads a
/// request variable elsewhere than where one compilation serves every value are not kept as a
/// constant statement. A constant point write and a repeatable `DEFINE FIELD` are kept from the
/// second time they are written.
#[tokio::test]
async fn a_constant_statement_that_is_not_a_read_is_compiled_with_its_request() {
	let db = TestDb::new(PEOPLE).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for sql in [
		"UPDATE person SET age = 31 WHERE age = 99 RETURN NONE",
		"LET $a = 25; SELECT VALUE name FROM person WHERE age = $a ORDER BY name",
		"SELECT VALUE name FROM person WHERE age IN [$n] ORDER BY name",
	] {
		for _ in 0..3 {
			let _ = either(ds, sql, Some(number(25))).await;
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));

	let base = ds.statement_cache_stats();
	for sql in [
		"UPDATE person:1 SET age = 31 RETURN NONE",
		"DEFINE FIELD OVERWRITE note ON person TYPE option<string>",
	] {
		for _ in 0..3 {
			let _ = either(ds, sql, None).await;
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(2, 2, 0));
}

/// A `DEFINE FIELD` whose name, table or comment reads a request variable is compiled with its
/// request: the walks that find a statement's variables do not enter a schema statement, so a
/// kept compilation would act on the catalog object the first binding named.
#[tokio::test]
async fn a_define_field_whose_operands_read_a_variable_is_compiled_with_its_request() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	db.run("DEFINE TABLE pet").await;
	let bind = |name: &str, value: surrealdb_types::Value| {
		let mut vars = Variables::new();
		vars.insert(name, value);
		Some(vars)
	};
	let text = |s: &str| surrealdb_types::Value::String(s.to_owned());
	let base = ds.statement_cache_stats();
	let sql = "DEFINE FIELD OVERWRITE note ON person TYPE option<string> COMMENT $c";
	for comment in ["one", "two", "three"] {
		let _ = answer(ds, &owner, sql, bind("c", text(comment))).await;
	}
	let sql = "DEFINE FIELD OVERWRITE tag ON $t TYPE option<string>";
	for name in ["person", "person", "pet"] {
		let _ = answer(ds, &owner, sql, bind("t", text(name))).await;
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));

	let person = last_answer(ds, &owner, "INFO FOR TABLE person").await;
	assert!(person.contains("COMMENT 'three'"), "the last `$c` is the comment: {person}");
	let pet = last_answer(ds, &owner, "INFO FOR TABLE pet").await;
	assert!(pet.contains("tag"), "`$t` = pet defines `tag` on pet: {pet}");
}

/// A catalog change the kept compilation depends on makes it stale: the statement is compiled
/// again for the catalog it reads, and answers from the new one. A change of the data is read as
/// it is.
#[tokio::test]
async fn a_catalog_change_is_read_by_a_kept_constant_read() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let sql = "SELECT VALUE nick FROM person WHERE age = 25 ORDER BY name";
	for _ in 0..3 {
		assert_eq!(answer(ds, &owner, sql, None).await, "[NONE, NONE]");
	}
	db.run("DEFINE FIELD nick ON person COMPUTED string::uppercase(name)").await;
	for _ in 0..3 {
		assert_eq!(answer(ds, &owner, sql, None).await, "['BOB', 'DAN']");
	}
	db.run("UPDATE person:2 SET age = 26").await;
	assert_eq!(answer(ds, &owner, sql, None).await, "['DAN']");
}

/// A read that holds a long list of literals is not kept, however often it is written: the cache
/// bounds the number of statements it keeps and not their size.
#[tokio::test]
async fn a_read_that_holds_a_long_list_of_literals_is_not_kept() {
	let db = TestDb::new(PEOPLE).await;
	let (ds, owner) = (db.datastore(), TestDb::owner());
	let base = ds.statement_cache_stats();
	let list = (0..20_000).map(|n| n.to_string()).collect::<Vec<_>>().join(", ");
	let long = format!("SELECT VALUE name FROM person WHERE age IN [{list}] ORDER BY name");
	for _ in 0..4 {
		let _ = answer(ds, &owner, &long, None).await;
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
	let short = "SELECT VALUE name FROM person WHERE age IN [25, 40] ORDER BY name";
	for _ in 0..4 {
		let _ = answer(ds, &owner, short, None).await;
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(2, 1, 0));
}

/// A request variable a closure's subquery reads as its source is a value the plan folds, so a
/// statement that holds a closure is compiled with its request, and each request reads the rows
/// its own variable names.
#[tokio::test]
async fn a_variable_a_closure_reads_as_a_source_is_read_by_each_request() {
	let db = TestDb::new(PEOPLE).await;
	let ds = db.datastore();
	let sql = "SELECT VALUE (|$n| (SELECT VALUE name FROM $rows))(1) FROM person LIMIT 1";
	let base = ds.statement_cache_stats();
	for (row, name) in [(1, "ann"), (2, "bob"), (3, "cat"), (2, "bob"), (1, "ann")] {
		let got = either(ds, sql, bound("rows", record("person", row))).await;
		assert_eq!(got, format!("[['{name}']]"), "$rows = person:{row}");
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

const MIXED: &str = "
	DEFINE TABLE m SCHEMALESS;
	DEFINE INDEX m_v ON m FIELDS v;
	CREATE m:1 SET v = 1, w = 1;
	CREATE m:2 SET v = 'a', w = 'a';
	CREATE m:3 SET v = [1, 2], w = [1, 2];
	CREATE m:4 SET w = NONE;
	CREATE m:5 SET v = NULL, w = NULL;
	CREATE m:6 SET v = { a: 1 }, w = { a: 1 };
	CREATE m:7 SET v = 1.5, w = 1.5;
	CREATE m:8 SET v = true, w = true;
	CREATE m:9 SET v = 2, w = 2;
	CREATE m:10 SET v = 'zz', w = 'zz';
";

/// The value `sql` writes.
async fn value_of(ds: &Datastore, sql: &str) -> surrealdb_types::Value {
	ds.execute(&format!("RETURN {sql}"), &TestDb::owner(), None)
		.await
		.expect("runs")
		.remove(0)
		.result
		.expect("a value")
}

/// A request variable compared with a field in a filter is read when the statement runs: requests
/// that bind other values to it are served the one compilation kept, and each answers as the
/// statement with the value written in place does, whatever the value's type and whether the field
/// is indexed.
#[tokio::test]
async fn a_variable_compared_with_a_field_is_read_when_the_statement_runs() {
	let db = TestDb::new(MIXED).await;
	let ds = db.datastore();
	let values = [
		"1", "'a'", "[1, 2]", "NULL", "NONE", "{ a: 1 }", "1.5", "true", "2", "'zz'", "9999", "[]",
	];
	let base = ds.statement_cache_stats();
	let mut runs = 0;
	for field in ["v", "w"] {
		for op in ["=", "=="] {
			for value in values {
				let param = format!("SELECT VALUE id FROM m WHERE {field} {op} $x");
				let written = format!("SELECT VALUE id FROM m WHERE {field} {op} {value}");
				let want = either(ds, &written, None).await;
				let got = either(ds, &param, bound("x", value_of(ds, value).await)).await;
				assert_eq!(got, want, "{field} {op} {value}");
				runs += 1;
			}
		}
	}
	// One compilation per statement text, served to every other value.
	assert_eq!(since(base, ds.statement_cache_stats()), stats(runs - 4, 4, 0));
}

/// A variable a filter compares with a field is read when the statement runs only where the
/// comparison is the whole condition of a filter that holds no subquery: a variable that is part
/// of an expression or of a longer condition, or that a subquery reads, is folded into the plan by
/// its value and keeps the statement out of the cache.
#[tokio::test]
async fn a_variable_read_elsewhere_in_a_filter_is_compiled_with_its_request() {
	let db = TestDb::new(MIXED).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for sql in [
		"SELECT VALUE id FROM m WHERE v = $x + 0",
		"SELECT VALUE id FROM m WHERE v IN [$x]",
		"SELECT VALUE id FROM m WHERE v = $x OR w = 1",
		"SELECT VALUE id FROM m WHERE v = $x AND w = (SELECT VALUE w FROM m:1)",
		"SELECT VALUE id FROM m WHERE v = $x AND w = $x",
	] {
		for x in [1, 2, 1] {
			let _ = either(
				ds,
				sql,
				bound("x", surrealdb_types::Value::Number(surrealdb_types::Number::from(x as i64))),
			)
			.await;
		}
	}
	let now = since(base, ds.statement_cache_stats());
	assert_eq!(now, stats(0, 0, 0), "{now:?}");
}

/// A variable a range comparison or an inequality reads is folded into the plan by its value, as
/// the access path of a range reads its bound when the plan is made: the statement is compiled
/// with its request and answers as the statement with the value written in place does.
#[tokio::test]
async fn a_variable_a_range_comparison_reads_is_compiled_with_its_request() {
	let db = TestDb::new(MIXED).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for op in ["!=", "<", "<=", ">", ">="] {
		for value in ["1", "'a'", "[1, 2]", "NULL", "NONE", "9999"] {
			let param = format!("SELECT VALUE id FROM m WHERE v {op} $x ORDER BY id");
			let written = format!("SELECT VALUE id FROM m WHERE v {op} {value} ORDER BY id");
			let want = either(ds, &written, None).await;
			let got = either(ds, &param, bound("x", value_of(ds, value).await)).await;
			assert_eq!(got, want, "v {op} {value}");
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

/// A variable compared with the record id, or with a path into a field, is folded into the plan
/// by its value: the plan reads the record the value names, or reads an index of the path, and the
/// statement is compiled with its request.
#[tokio::test]
async fn a_variable_compared_with_a_record_id_or_a_path_is_compiled_with_its_request() {
	let db = TestDb::new(MIXED).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for (sql, values) in [
		("SELECT VALUE v FROM m WHERE id = $x", ["m:1", "m:2", "m:3"]),
		("SELECT VALUE id FROM m WHERE v[0] = $x", ["1", "2", "3"]),
		("SELECT VALUE id FROM m WHERE v.a = $x", ["1", "2", "3"]),
	] {
		for value in values {
			let written = sql.replace("$x", value);
			let want = either(ds, &written, None).await;
			let got = either(ds, sql, bound("x", value_of(ds, value).await)).await;
			assert_eq!(got, want, "{sql} with $x = {value}");
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

/// A statement that reads a source `WITH` an index hint is compiled with its request: the hint
/// makes the index the one the plan reads, and the keys it reads are built from the value when the
/// plan is made.
#[tokio::test]
async fn a_variable_compared_in_a_statement_with_an_index_hint_is_compiled_with_its_request() {
	let db = TestDb::new(MIXED).await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for sql in [
		"SELECT VALUE id FROM m WITH INDEX m_v WHERE v = $x ORDER BY id",
		"SELECT VALUE id FROM m WITH NOINDEX WHERE v = $x ORDER BY id",
	] {
		for value in ["1", "'a'", "NULL"] {
			let want = either(ds, &sql.replace("$x", value), None).await;
			let got = either(ds, sql, bound("x", value_of(ds, value).await)).await;
			assert_eq!(got, want, "{sql} with $x = {value}");
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

/// A statement that compares fields with variables is compiled with its request where the plan
/// that reads the values when it runs would read no index: a table whose only index covers
/// several fields, and one a permission governs for the caller. A caller no permission governs is
/// served the kept plan of a table with permissions.
#[tokio::test]
async fn a_variable_an_index_the_value_plan_reads_would_not_serve_is_compiled_with_its_request() {
	let db = TestDb::new(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE TABLE pair SCHEMALESS;
		DEFINE INDEX pair_gn ON pair FIELDS g, n;
		CREATE pair:1 SET g = 1, n = 1; CREATE pair:2 SET g = 1, n = 2; CREATE pair:3 SET g = 2, n = 1;
		DEFINE TABLE gated SCHEMALESS PERMISSIONS FOR select WHERE true;
		DEFINE INDEX gated_n ON gated FIELDS n;
		CREATE gated:1 SET n = 1; CREATE gated:2 SET n = 2;
		DEFINE TABLE single SCHEMALESS;
		DEFINE INDEX single_n ON single FIELDS n;
		CREATE single:1 SET n = 1; CREATE single:2 SET n = 2;",
	)
	.await;
	let ds = db.datastore();
	let user = Session::for_record(
		"test",
		"test",
		"user",
		surrealdb_types::Value::RecordId(RecordId::new("user", "u")),
	);
	for (sql, session, kept) in [
		("SELECT VALUE id FROM pair WHERE g = $g AND n = $n", TestDb::owner(), false),
		("SELECT VALUE id FROM pair WHERE g = $g", TestDb::owner(), false),
		("SELECT VALUE id FROM single WHERE n = $n", TestDb::owner(), true),
		("SELECT VALUE id FROM gated WHERE n = $n", TestDb::owner(), true),
		("SELECT VALUE id FROM gated WHERE n = $n", user.clone(), false),
	] {
		let base = ds.statement_cache_stats();
		for (g, n) in [(1, 1), (2, 2), (3, 3), (4, 4)] {
			let mut vars = Variables::new();
			vars.insert("g", g);
			vars.insert("n", n);
			let written = sql.replace("$g", &g.to_string()).replace("$n", &n.to_string());
			let want = answers_as(ds, &session, &written, None).await;
			let got = answers_as(ds, &session, sql, Some(vars)).await;
			assert_eq!(got, want, "{sql} with g = {g}, n = {n}");
		}
		let now = since(base, ds.statement_cache_stats());
		if kept {
			assert!(now.hits >= 2, "{sql}: {now:?}");
		} else {
			assert_eq!(now.hits, 0, "{sql}: {now:?}");
		}
	}
}

/// The answer of `sql` with `vars` bound, as `session`, as SurrealQL, or its error.
async fn answers_as(
	ds: &Datastore,
	session: &Session,
	sql: &str,
	vars: Option<Variables>,
) -> String {
	match ds.execute(sql, session, vars).await.expect("the request runs").remove(0).result {
		Ok(value) => value.to_sql(),
		Err(e) => format!("error: {}", e.message()),
	}
}

/// A statement that orders is compiled with its request: an index that delivers the order is a
/// candidate beside the equality's own, and a plan that holds no value for the equality may read
/// the whole of that index.
#[tokio::test]
async fn a_variable_compared_in_a_statement_that_orders_is_compiled_with_its_request() {
	let db = TestDb::new(
		"DEFINE TABLE ord SCHEMALESS;
		DEFINE INDEX ord_n ON ord FIELDS n;
		DEFINE INDEX ord_m ON ord FIELDS m;
		CREATE ord:1 SET n = 1, m = 3; CREATE ord:2 SET n = 2, m = 2; CREATE ord:3 SET n = 3, m = 1;",
	)
	.await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for sql in [
		"SELECT VALUE id FROM ord WHERE n = $x ORDER BY m LIMIT 1",
		"SELECT VALUE id FROM ord WHERE n = $x ORDER BY m",
		"SELECT VALUE id FROM ord WHERE n = $x ORDER BY id",
	] {
		for x in [1, 2, 3, 4] {
			let want = either(ds, &sql.replace("$x", &x.to_string()), None).await;
			let got = either(ds, sql, bound("x", surrealdb_types::Value::Number(x.into()))).await;
			assert_eq!(got, want, "{sql} with $x = {x}");
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

/// A comparison that is one conjunct of a longer condition is compiled with its request: the plan
/// that holds no value for it ranks the indexes that serve the other conjuncts differently, and
/// reads an approximate nearest-neighbour search without the allow-list the equality's index
/// builds.
#[tokio::test]
async fn a_variable_compared_beside_other_conjuncts_is_compiled_with_its_request() {
	let db = TestDb::new(
		"DEFINE TABLE tenant SCHEMALESS;
		DEFINE INDEX tenant_t ON tenant FIELDS t;
		DEFINE INDEX tenant_u ON tenant FIELDS u;
		DEFINE INDEX tenant_v ON tenant FIELDS v HNSW DIMENSION 2 DIST EUCLIDEAN;
		CREATE tenant:1 SET t = 1, u = 1, v = [1, 1]; CREATE tenant:2 SET t = 1, u = 2, v = [3, 3];
		CREATE tenant:3 SET t = 2, u = 3, v = [9, 9];",
	)
	.await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	for (sql, names) in [
		("SELECT VALUE id FROM tenant WHERE t = $t AND u = $u", ["t", "u"]),
		("SELECT VALUE id FROM tenant WHERE t = $t AND v <|2, 40|> [2, 2]", ["t", "unused"]),
	] {
		for (t, u) in [(1, 1), (1, 2), (2, 3), (3, 4)] {
			let mut vars = Variables::new();
			vars.insert(names[0], t);
			vars.insert(names[1], u);
			let written = sql.replace("$t", &t.to_string()).replace("$u", &u.to_string());
			assert_eq!(
				either(ds, sql, Some(vars)).await,
				either(ds, &written, None).await,
				"{sql} with t = {t}, u = {u}"
			);
		}
	}
	assert_eq!(since(base, ds.statement_cache_stats()).hits, 0);
}

/// A variable that bounds a page, `LIMIT $n` or `START $n`, is read when the statement runs:
/// requests that bind other values to it are served the one compilation kept, and each answers, or
/// fails, as the statement with the value written in place does. A statement that sorts is
/// compiled with its request, since a sort bounded by a limit known when the plan is made keeps
/// only the rows that fit.
#[tokio::test]
async fn a_variable_that_bounds_a_page_is_read_when_the_statement_runs() {
	let db = TestDb::new(PEOPLE).await;
	let ds = db.datastore();
	let values = [
		"0",
		"1",
		"2",
		"3",
		"100",
		"-1",
		"'2'",
		"2.0",
		"2.5",
		"NONE",
		"NULL",
		"[]",
		"9223372036854775807",
	];
	for (shape, kept) in [
		("SELECT VALUE name FROM person LIMIT $x", true),
		("SELECT VALUE name FROM person LIMIT 2 START $x", true),
		("SELECT VALUE name FROM person WHERE age > 20 LIMIT $x", true),
		("SELECT VALUE name FROM person LIMIT $x START $x", true),
		("SELECT VALUE name FROM person ORDER BY age, name LIMIT $x", false),
		("SELECT VALUE name FROM person ORDER BY age, name LIMIT 2 START $x", false),
	] {
		let base = ds.statement_cache_stats();
		for value in values {
			let want = either(ds, &shape.replace("$x", value), None).await;
			let got = either(ds, shape, bound("x", value_of(ds, value).await)).await;
			assert_eq!(got, want, "{shape} with $x = {value}");
		}
		let now = since(base, ds.statement_cache_stats());
		if kept {
			assert!(now.hits >= 12 && now.misses <= 2, "{shape}: {now:?}");
		} else {
			assert_eq!(now, stats(0, 0, 0), "{shape}");
		}
	}
}

/// A statement that holds a closure is compiled with its request, whatever else it compares with a
/// variable: a variable the closure's body reads as a source is read where the closure runs.
#[tokio::test]
async fn a_variable_compared_beside_a_closure_is_compiled_with_its_request() {
	let db = TestDb::new(PEOPLE).await;
	let ds = db.datastore();
	let sql =
		"SELECT VALUE (|$n| (SELECT VALUE name FROM $rows))(1) FROM person WHERE age = $x LIMIT 1";
	let base = ds.statement_cache_stats();
	for (row, name) in [(1, "ann"), (2, "bob"), (3, "cat"), (2, "bob")] {
		let mut vars = Variables::new();
		vars.insert("rows", record("person", row));
		vars.insert("x", 25);
		let got = either(ds, sql, Some(vars)).await;
		assert_eq!(got, format!("[['{name}']]"), "$rows = person:{row}");
	}
	assert_eq!(since(base, ds.statement_cache_stats()), stats(0, 0, 0));
}

/// A view's record ids name the components its `GROUP BY` derives, so a plan that holds no value
/// for an equality over one of its fields reads the view whole: the statement is compiled with its
/// request.
#[tokio::test]
async fn a_variable_compared_over_a_view_is_compiled_with_its_request() {
	let db = TestDb::new(
		"DEFINE TABLE sales SCHEMALESS;
		CREATE sales:1 SET region = 'a', amount = 1; CREATE sales:2 SET region = 'a', amount = 2;
		CREATE sales:3 SET region = 'b', amount = 3;
		DEFINE TABLE by_region AS SELECT region, count() AS n FROM sales GROUP BY region;
		DEFINE INDEX by_region_n ON by_region FIELDS n;",
	)
	.await;
	let ds = db.datastore();
	let base = ds.statement_cache_stats();
	let sql = "SELECT VALUE region FROM by_region WHERE n = $x";
	for x in [1, 2, 3, 4] {
		let want = either(ds, &sql.replace("$x", &x.to_string()), None).await;
		let got = either(ds, sql, bound("x", surrealdb_types::Value::Number(x.into()))).await;
		assert_eq!(got, want, "$x = {x}");
	}
	assert_eq!(since(base, ds.statement_cache_stats()).hits, 0);
}

/// Cached `CREATE`, `UPDATE`, and `DELETE` units (both static request-cached writes and dynamic
/// stage-bundle writes) on a table with a `DEFINE EVENT ... WHEN ... THEN ...` referencing
/// `$param` observe `DEFINE PARAM OVERWRITE` rather than serving stale parameter values, and
/// request-scoped variable bindings do not poison cached event units.
#[tokio::test]
async fn cached_writes_with_table_event_reflect_param_overwrite_and_context_vars() {
	let db = TestDb::new(
		"DEFINE PARAM $gate VALUE 10;
		DEFINE PARAM $tag VALUE 'v1';
		DEFINE TABLE log SCHEMALESS;
		DEFINE TABLE item SCHEMALESS;
		DEFINE EVENT on_write ON TABLE item WHEN ($after.x ?? $before.x) >= $gate THEN (
			CREATE log SET rec = ($after.id ?? $before.id), ev = $event, tag = $tag
		);",
	)
	.await;
	let (ds, owner) = (db.datastore(), TestDb::owner());

	// Populate the statement and stage-bundle caches under `$gate = 10`, `$tag = 'v1'`.
	answer(ds, &owner, "CREATE item:1 SET x = 10", None).await;
	answer(ds, &owner, "CREATE item:2 SET x = 10", None).await;
	answer(ds, &owner, "UPDATE item:1 SET x = 12", None).await;
	answer(ds, &owner, "UPDATE item:2 SET x = 14", None).await;
	answer(ds, &owner, "DELETE item:2", None).await;
	assert_eq!(
		answer(ds, &owner, "SELECT rec, ev, tag FROM log ORDER BY rec, ev", None).await,
		"[{ ev: 'CREATE', rec: item:1, tag: 'v1' }, { ev: 'UPDATE', rec: item:1, tag: 'v1' }, { ev: 'CREATE', rec: item:2, tag: 'v1' }, { ev: 'DELETE', rec: item:2, tag: 'v1' }, { ev: 'UPDATE', rec: item:2, tag: 'v1' }]",
	);

	// Overwrite database parameters and run the same cached `CREATE`, `UPDATE` and `DELETE` shapes.
	db.run(
		"DELETE log; DEFINE PARAM OVERWRITE $gate VALUE 20; DEFINE PARAM OVERWRITE $tag VALUE 'v2';",
	)
	.await;
	answer(ds, &owner, "CREATE item:3 SET x = 15", None).await;
	answer(ds, &owner, "UPDATE item:1 SET x = 18", None).await;
	answer(ds, &owner, "DELETE item:1", None).await;
	assert_eq!(
		answer(ds, &owner, "SELECT * FROM log", None).await,
		"[]",
		"writes below the new `$gate = 20` must not fire under a stale `$gate = 10`",
	);

	answer(ds, &owner, "CREATE item:4 SET x = 25", None).await;
	answer(ds, &owner, "UPDATE item:3 SET x = 30", None).await;
	answer(ds, &owner, "DELETE item:4", None).await;
	assert_eq!(
		answer(ds, &owner, "SELECT rec, ev, tag FROM log ORDER BY rec, ev", None).await,
		"[{ ev: 'UPDATE', rec: item:3, tag: 'v2' }, { ev: 'CREATE', rec: item:4, tag: 'v2' }, { ev: 'DELETE', rec: item:4, tag: 'v2' }]",
	);

	// Also exercise dynamic writes (`serve_stage_bundle`) across request-bound variables and
	// subsequent `DEFINE PARAM OVERWRITE`.
	db.run("DELETE log;").await;
	let mut poisoned_vars = Variables::new();
	poisoned_vars.insert("id", 5_i64);
	poisoned_vars.insert("gate", 100_i64);
	poisoned_vars.insert("tag", "ctx_ignored");
	answer(ds, &owner, "CREATE type::record('item', $id) SET x = 25", Some(poisoned_vars)).await;

	let mut next_vars = Variables::new();
	next_vars.insert("id", 6_i64);
	answer(ds, &owner, "CREATE type::record('item', $id) SET x = 25", Some(next_vars)).await;
	assert_eq!(
		answer(ds, &owner, "SELECT rec, ev, tag FROM log ORDER BY rec", None).await,
		"[{ ev: 'CREATE', rec: item:5, tag: 'v2' }, { ev: 'CREATE', rec: item:6, tag: 'v2' }]",
	);

	db.run(
		"DELETE log; DEFINE PARAM OVERWRITE $gate VALUE 30; DEFINE PARAM OVERWRITE $tag VALUE 'v3';",
	)
	.await;
	let mut after_overwrite = Variables::new();
	after_overwrite.insert("id", 7_i64);
	answer(ds, &owner, "CREATE type::record('item', $id) SET x = 25", Some(after_overwrite)).await;
	let mut high_record = Variables::new();
	high_record.insert("id", 8_i64);
	answer(ds, &owner, "CREATE type::record('item', $id) SET x = 35", Some(high_record)).await;
	assert_eq!(
		answer(ds, &owner, "SELECT rec, ev, tag FROM log ORDER BY rec", None).await,
		"[{ ev: 'CREATE', rec: item:8, tag: 'v3' }]",
	);
}

/// Cached `CREATE`, `UPDATE`, `DELETE` and `SELECT count()` units on tables with conditional /
/// expression `DEFINE INDEX`es or `REFERENCE ... MATERIALIZE` filters referencing `$param`
/// reflect `DEFINE PARAM OVERWRITE` and context-bound `$param` updates.
#[tokio::test]
async fn cached_writes_and_counts_with_conditional_and_expr_index_reflect_param_overwrite() {
	let db = TestDb::new(
		"DEFINE PARAM $min VALUE 10;
		DEFINE PARAM $kind VALUE 'a';
		DEFINE PARAM $want_active VALUE true;
		DEFINE TABLE metric SCHEMALESS;
		DEFINE INDEX active_cnt ON TABLE metric COUNT WHERE score >= $min;
		DEFINE INDEX by_kind ON TABLE metric FIELDS entries[WHERE k = $kind].v;
		DEFINE TABLE parent SCHEMALESS;
		DEFINE FIELD kids ON TABLE parent TYPE array<record<child>> DEFAULT [] READONLY;
		DEFINE TABLE child SCHEMALESS;
		DEFINE FIELD p ON TABLE child TYPE option<record<parent>>
			REFERENCE ON DELETE IGNORE
			MATERIALIZE INTO parent.kids WHERE active = $want_active;
		CREATE parent:1;",
	)
	.await;
	let (ds, owner) = (db.datastore(), TestDb::owner());

	// Prime cached `CREATE`, `UPDATE` and `SELECT count()` under `$min = 10`, `$kind = 'a'`.
	answer(
		ds,
		&owner,
		"CREATE metric:1 SET score = 10, entries = [{ k: 'a', v: 100 }, { k: 'b', v: 200 }]",
		None,
	)
	.await;
	answer(
		ds,
		&owner,
		"CREATE metric:2 SET score = 5, entries = [{ k: 'a', v: 300 }, { k: 'b', v: 400 }]",
		None,
	)
	.await;
	answer(
		ds,
		&owner,
		"UPDATE metric:2 SET score = 12, entries = [{ k: 'a', v: 300 }, { k: 'b', v: 400 }]",
		None,
	)
	.await;
	assert_eq!(
		answer(ds, &owner, "SELECT count() FROM metric WHERE score >= $min GROUP ALL", None).await,
		"[{ count: 2 }]",
	);
	assert_eq!(
		answer(
			ds,
			&owner,
			"SELECT VALUE id FROM metric WHERE entries[WHERE k = $kind].v CONTAINS 100",
			None,
		)
		.await,
		"[metric:1]",
	);

	// Overwrite `$min` and `$kind`; subsequent cached `CREATE`, `UPDATE` and `SELECT count()`
	// must reflect the new values.
	db.run("DEFINE PARAM OVERWRITE $min VALUE 15; DEFINE PARAM OVERWRITE $kind VALUE 'b';").await;
	answer(
		ds,
		&owner,
		"CREATE metric:3 SET score = 12, entries = [{ k: 'a', v: 500 }, { k: 'b', v: 600 }]",
		None,
	)
	.await;
	answer(
		ds,
		&owner,
		"CREATE metric:4 SET score = 20, entries = [{ k: 'a', v: 700 }, { k: 'b', v: 800 }]",
		None,
	)
	.await;
	answer(
		ds,
		&owner,
		"UPDATE metric:1 SET score = 14, entries = [{ k: 'a', v: 100 }, { k: 'b', v: 200 }]",
		None,
	)
	.await;
	assert_eq!(
		answer(ds, &owner, "SELECT count() FROM metric WHERE score >= $min GROUP ALL", None).await,
		"[{ count: 1 }]",
	);
	assert_eq!(
		answer(
			ds,
			&owner,
			"SELECT VALUE id FROM metric WHERE entries[WHERE k = $kind].v CONTAINS 600",
			None,
		)
		.await,
		"[metric:3]",
	);

	// Exercise `MATERIALIZE ... WHERE active = $want_active` across context-var changes and
	// `DEFINE PARAM OVERWRITE`.
	let mut want_true = Variables::new();
	want_true.insert("want_active", true);
	answer(ds, &owner, "CREATE child:1 SET p = parent:1, active = true", Some(want_true)).await;
	assert_eq!(answer(ds, &owner, "SELECT VALUE kids FROM ONLY parent:1", None).await, "[child:1]");

	let mut want_false = Variables::new();
	want_false.insert("want_active", false);
	answer(ds, &owner, "CREATE child:2 SET p = parent:1, active = false", Some(want_false)).await;
	assert_eq!(
		answer(ds, &owner, "SELECT VALUE kids FROM ONLY parent:1", None).await,
		"[child:1, child:2]",
		"`child:2` must materialize when `$want_active` is bound to `false` in the request context",
	);

	db.run("DEFINE PARAM OVERWRITE $want_active VALUE false;").await;
	answer(ds, &owner, "CREATE child:3 SET p = parent:1, active = false", None).await;
	assert_eq!(
		answer(ds, &owner, "SELECT VALUE kids FROM ONLY parent:1", None).await,
		"[child:1, child:2, child:3]",
	);
}
