//! Tests for `SELECT ... FOR UPDATE` conflict registration.
//!
//! A `FOR UPDATE` read registers the fetched record key on the storage
//! engine for commit-time conflict detection: a transaction that locked a
//! record with `SELECT ... FOR UPDATE` commits successfully only if no
//! other transaction commits a write to that record after the locking
//! transaction's snapshot was established. These tests drive the same
//! [`Datastore::run`] entry point the RPC session
//! transaction layer uses, with an await-sequenced interleaving so the
//! outcome is deterministic.

use std::sync::Arc;

use surrealdb_kvs::TransactionType::Write;
use temp_dir::TempDir;

use crate::CommunityComposer;
use crate::catalog::providers::CatalogProvider;
use crate::dbs::Session;
use crate::kvs::{Datastore, QueryRequest, Transaction, is_retryable_transaction_conflict};

/// A SurrealKV datastore with the `test`/`test` namespace and database
/// created, plus an owner session scoped to them.
///
/// The returned [`TempDir`] owns the store's directory: hold it for as
/// long as the datastore is used, and drop it to delete the store.
async fn surrealkv_ds() -> (TempDir, Arc<Datastore>, Session) {
	let dir = TempDir::new().unwrap();
	let path = format!("surrealkv:{}", dir.path().to_string_lossy());
	let ds =
		Datastore::builder().build_with_factory_path(&path, CommunityComposer()).await.unwrap();
	let ses = Session::owner().with_ns("test").with_db("test");
	let txn = ds.transaction(Write).await.unwrap();
	txn.ensure_ns_db(None, "test", "test").await.unwrap();
	txn.commit().await.unwrap();
	(dir, ds, ses)
}

/// Run a query on the given caller-held transaction, asserting every
/// statement succeeded.
async fn run_in_tx(ds: &Datastore, ses: &Session, tx: &Arc<Transaction>, sql: &str) {
	let results =
		ds.run(QueryRequest::new(sql, ses).with_transaction(Arc::clone(tx))).await.unwrap();
	for result in results {
		result.result.unwrap();
	}
}

/// Run an auto-committed query, asserting every statement succeeded.
async fn run(ds: &Datastore, ses: &Session, sql: &str) {
	for result in ds.execute(sql, ses, None).await.unwrap() {
		result.result.unwrap();
	}
}

/// A record read with `SELECT ... FOR UPDATE` conflicts with a concurrent
/// committed write to that record: the locking transaction fails to commit
/// with a retryable transaction conflict, even though its own writes touch
/// a different record.
#[tokio::test]
async fn surrealkv_select_for_update_conflicts_with_concurrent_write() {
	let (_dir, ds, ses) = surrealkv_ds().await;
	run(&ds, &ses, "CREATE item:one SET value = 1;").await;

	// tx1 takes a locked read of the record.
	let tx1 = ds.transaction(Write).await.unwrap();
	run_in_tx(&ds, &ses, &tx1, "LET $a = SELECT * FROM ONLY item:one FOR UPDATE;").await;

	// tx2 commits a write to the locked record.
	let tx2 = ds.transaction(Write).await.unwrap();
	run_in_tx(&ds, &ses, &tx2, "UPDATE item:one SET value = 2;").await;
	tx2.commit().await.unwrap();

	// tx1 writes a different record, then fails to commit: the locked
	// read of item:one no longer validates against tx1's snapshot.
	run_in_tx(&ds, &ses, &tx1, "CREATE other:one;").await;
	let err = tx1.commit().await.unwrap_err();
	assert!(
		is_retryable_transaction_conflict(&err),
		"expected a retryable transaction conflict, got: {err}"
	);
}

/// Without a concurrent writer the locked read is inert: the locking
/// transaction commits normally and its writes are visible afterwards.
#[tokio::test]
async fn surrealkv_select_for_update_commits_without_concurrent_write() {
	let (_dir, ds, ses) = surrealkv_ds().await;
	run(&ds, &ses, "CREATE item:one SET value = 1;").await;

	let tx1 = ds.transaction(Write).await.unwrap();
	run_in_tx(&ds, &ses, &tx1, "LET $a = SELECT * FROM ONLY item:one FOR UPDATE;").await;
	run_in_tx(&ds, &ses, &tx1, "CREATE other:one;").await;
	tx1.commit().await.unwrap();

	let mut results = ds.execute("SELECT count() FROM other GROUP ALL;", &ses, None).await.unwrap();
	let value = results.remove(0).result.unwrap();
	assert_eq!(
		value,
		crate::types::PublicValue::Array(surrealdb_types::array![surrealdb_types::object! {
			count: 1
		}]),
	);
}

/// A plain `SELECT` (no `FOR UPDATE`) registers no conflict: the reading
/// transaction commits successfully despite a concurrent committed write
/// to the record it read.
#[tokio::test]
async fn surrealkv_plain_select_does_not_conflict_with_concurrent_write() {
	let (_dir, ds, ses) = surrealkv_ds().await;
	run(&ds, &ses, "CREATE item:one SET value = 1;").await;

	let tx1 = ds.transaction(Write).await.unwrap();
	run_in_tx(&ds, &ses, &tx1, "LET $a = SELECT * FROM ONLY item:one;").await;

	let tx2 = ds.transaction(Write).await.unwrap();
	run_in_tx(&ds, &ses, &tx2, "UPDATE item:one SET value = 2;").await;
	tx2.commit().await.unwrap();

	run_in_tx(&ds, &ses, &tx1, "CREATE other:one;").await;
	tx1.commit().await.unwrap();
}

/// A pushed-down `LIMIT 0` must not skip the locked read: the lock is a
/// side effect of evaluating the FROM target, independent of how many rows
/// the statement returns. A function-call source the planner cannot inline
/// (a body of more than one statement) plans as a DynamicScan with the
/// limit pushed into the scan (no outer Limit operator); a call the rules
/// inline to a record id, like a literal or constant-folded source, plans
/// as a RecordIdScan below a Limit operator — every plan must register the
/// key.
#[tokio::test]
async fn surrealkv_select_for_update_limit_zero_still_locks() {
	for (label, lock_stmt) in [
		("dynamic", "LET $a = SELECT * FROM fn::dynamic_rid() LIMIT 0 FOR UPDATE;"),
		("inlined", "LET $a = SELECT * FROM fn::rid() LIMIT 0 FOR UPDATE;"),
		("literal", "LET $a = SELECT * FROM item:one LIMIT 0 FOR UPDATE;"),
	] {
		let (_dir, ds, ses) = surrealkv_ds().await;
		run(&ds, &ses, "CREATE item:one SET value = 1;").await;
		run(&ds, &ses, "DEFINE FUNCTION fn::rid() { RETURN item:one };").await;
		run(&ds, &ses, "DEFINE FUNCTION fn::dynamic_rid() { LET $rid = item:one; RETURN $rid; };")
			.await;

		// tx1 takes a locked read whose row is discarded by LIMIT 0.
		let tx1 = ds.transaction(Write).await.unwrap();
		run_in_tx(&ds, &ses, &tx1, lock_stmt).await;

		// tx2 commits a write to the locked record.
		let tx2 = ds.transaction(Write).await.unwrap();
		run_in_tx(&ds, &ses, &tx2, "UPDATE item:one SET value = 2;").await;
		tx2.commit().await.unwrap();

		// tx1 writes a different record, then must fail to commit.
		run_in_tx(&ds, &ses, &tx1, "CREATE other:one;").await;
		let err = tx1.commit().await.unwrap_err();
		assert!(
			is_retryable_transaction_conflict(&err),
			"[{label}] expected a retryable transaction conflict, got: {err}"
		);
	}
}

/// PostgreSQL `SELECT ... FROM t WHERE id = <key> FOR UPDATE` (literal, parameterised, and
/// `IN` list) locks the target record(s) for commit-time conflict detection, while a non-PK
/// `FOR UPDATE` query is refused with [`crate::dbs::FOR_UPDATE_TARGETS_ERROR`].
#[cfg(feature = "postgres")]
#[tokio::test]
async fn surrealkv_pgsql_select_for_update_point_lookup_where_id() {
	use crate::kvs::QuerySource;
	use crate::types::{PublicNumber, PublicValue, PublicVariables};

	type LockParam = (&'static str, PublicValue);
	let cases: &[(&str, &str, Option<LockParam>)] = &[
		("where_eq_literal", "SELECT * FROM item WHERE id = 1 FOR UPDATE", None),
		("where_in_literal", "SELECT * FROM item WHERE id IN (1, 2) FOR UPDATE", None),
		(
			"where_eq_param",
			"SELECT * FROM item WHERE id = $1 FOR UPDATE",
			Some(("_1", PublicValue::Number(PublicNumber::Int(1)))),
		),
		(
			"where_in_param",
			"SELECT * FROM item WHERE id IN ($1, 2) FOR UPDATE",
			Some(("_1", PublicValue::Number(PublicNumber::Int(1)))),
		),
	];

	for (label, lock_sql, param) in cases {
		let (_dir, ds, ses) = surrealkv_ds().await;
		let setup = ds
			.run(QueryRequest::new(
				QuerySource::pgsql(
					"CREATE TABLE item (id INTEGER PRIMARY KEY, val INTEGER); \
					 INSERT INTO item (id, val) VALUES (1, 10), (2, 20);",
				),
				&ses,
			))
			.await
			.unwrap();
		for r in setup {
			r.result.unwrap();
		}

		let tx1 = ds.transaction(Write).await.unwrap();
		let mut req = QueryRequest::new(QuerySource::pgsql(lock_sql), &ses)
			.with_transaction(Arc::clone(&tx1));
		if let Some((name, value)) = param {
			let mut vars = PublicVariables::new();
			vars.insert((*name).to_string(), value.clone());
			req = req.with_variables(Some(vars));
		}
		for r in ds.run(req).await.unwrap() {
			r.result.unwrap();
		}

		let ds2 = Arc::clone(&ds);
		let ses2 = ses.clone();
		let mut writer = tokio::spawn(async move {
			let tx2 = ds2.transaction(Write).await.unwrap();
			for r in ds2
				.run(
					QueryRequest::new(
						QuerySource::pgsql("UPDATE item SET val = 99 WHERE id = 1"),
						&ses2,
					)
					.with_transaction(Arc::clone(&tx2)),
				)
				.await
				.unwrap()
			{
				r.result.unwrap();
			}
			tx2.commit().await.unwrap();
		});
		// Pessimistic row lock on `item:1` must block the concurrent SQL writer until tx1 commits.
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(80), &mut writer).await.is_err(),
			"[{label}] concurrent SQL UPDATE on locked row must block while tx1 holds FOR UPDATE"
		);
		tx1.commit().await.unwrap();
		tokio::time::timeout(std::time::Duration::from_secs(5), writer)
			.await
			.unwrap_or_else(|_| panic!("[{label}] writer did not resume after tx1 commit"))
			.unwrap();
	}

	// Non-PK table scan, projected-without-id scan, and secondary index scan all lock matching
	// rows for update without locking non-matching rows.
	let (_dir, ds, ses) = surrealkv_ds().await;
	for r in ds
		.run(QueryRequest::new(
			QuerySource::pgsql(
				"CREATE TABLE item (id INTEGER PRIMARY KEY, val INTEGER, tag TEXT); \
				 INSERT INTO item (id, val, tag) VALUES (1, 10, 'hot'), (2, 20, 'cold');",
			),
			&ses,
		))
		.await
		.unwrap()
	{
		r.result.unwrap();
	}

	// 1. Table scan with WHERE val = 10 locks row 1 (blocking a concurrent SQL writer until tx1
	//    commits), and projecting only `tag` (dropping `id`) still locks row 1.
	for (label, sql) in [
		("table_scan_star", "SELECT * FROM item WHERE val = 10 FOR UPDATE"),
		("table_scan_projected", "SELECT tag FROM item WHERE val = 10 FOR UPDATE"),
	] {
		let tx1 = ds.transaction(Write).await.unwrap();
		for r in ds
			.run(
				QueryRequest::new(QuerySource::pgsql(sql), &ses).with_transaction(Arc::clone(&tx1)),
			)
			.await
			.unwrap()
		{
			r.result.unwrap();
		}

		let ds2 = Arc::clone(&ds);
		let ses2 = ses.clone();
		let update_sql = format!("UPDATE item SET tag = 'bumped_{label}' WHERE id = 1");
		let mut writer = tokio::spawn(async move {
			let tx2 = ds2.transaction(Write).await.unwrap();
			for r in ds2
				.run(
					QueryRequest::new(QuerySource::pgsql(&update_sql), &ses2)
						.with_transaction(Arc::clone(&tx2)),
				)
				.await
				.unwrap()
			{
				r.result.unwrap();
			}
			tx2.commit().await.unwrap();
		});
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(80), &mut writer).await.is_err(),
			"[{label}] concurrent SQL UPDATE on matched row must block while tx1 holds FOR UPDATE"
		);
		tx1.commit().await.unwrap();
		tokio::time::timeout(std::time::Duration::from_secs(5), writer)
			.await
			.unwrap_or_else(|_| panic!("[{label}] writer did not resume after tx1 commit"))
			.unwrap();
	}

	// 2. Non-matching row (id = 2) is NOT locked by `WHERE val = 10 FOR UPDATE`.
	{
		let tx1 = ds.transaction(Write).await.unwrap();
		for r in ds
			.run(
				QueryRequest::new(
					QuerySource::pgsql("SELECT tag FROM item WHERE val = 10 FOR UPDATE"),
					&ses,
				)
				.with_transaction(Arc::clone(&tx1)),
			)
			.await
			.unwrap()
		{
			r.result.unwrap();
		}

		let tx2 = ds.transaction(Write).await.unwrap();
		for r in ds
			.run(
				QueryRequest::new(
					QuerySource::pgsql("UPDATE item SET tag = 'untouched_conflict' WHERE id = 2"),
					&ses,
				)
				.with_transaction(Arc::clone(&tx2)),
			)
			.await
			.unwrap()
		{
			r.result.unwrap();
		}
		tx2.commit().await.unwrap();

		run_in_tx(&ds, &ses, &tx1, "CREATE other:no_conflict;").await;
		tx1.commit().await.expect("updating non-matching row must not conflict with FOR UPDATE");
	}

	// 3. Secondary index scan (`CREATE INDEX idx_item_val ON item (val)`) locks matching rows.
	for r in ds
		.run(QueryRequest::new(QuerySource::pgsql("CREATE INDEX idx_item_val ON item (val)"), &ses))
		.await
		.unwrap()
	{
		r.result.unwrap();
	}
	{
		let tx1 = ds.transaction(Write).await.unwrap();
		for r in ds
			.run(
				QueryRequest::new(
					QuerySource::pgsql("SELECT tag FROM item WHERE val = 10 FOR UPDATE"),
					&ses,
				)
				.with_transaction(Arc::clone(&tx1)),
			)
			.await
			.unwrap()
		{
			r.result.unwrap();
		}

		let ds2 = Arc::clone(&ds);
		let ses2 = ses.clone();
		let mut writer = tokio::spawn(async move {
			let tx2 = ds2.transaction(Write).await.unwrap();
			for r in ds2
				.run(
					QueryRequest::new(
						QuerySource::pgsql("UPDATE item SET tag = 'indexed_bump' WHERE id = 1"),
						&ses2,
					)
					.with_transaction(Arc::clone(&tx2)),
				)
				.await
				.unwrap()
			{
				r.result.unwrap();
			}
			tx2.commit().await.unwrap();
		});
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(80), &mut writer).await.is_err(),
			"[index_scan] concurrent SQL UPDATE on matched row must block while tx1 holds FOR UPDATE"
		);
		tx1.commit().await.unwrap();
		tokio::time::timeout(std::time::Duration::from_secs(5), writer)
			.await
			.unwrap_or_else(|_| panic!("[index_scan] writer did not resume after tx1 commit"))
			.unwrap();
	}
}

/// A SurrealKV datastore with authentication enabled and the `test`/`test` namespace and database
/// created, plus an owner session scoped to them.
async fn surrealkv_auth_ds() -> (TempDir, Arc<Datastore>, Session) {
	let dir = TempDir::new().unwrap();
	let path = format!("surrealkv:{}", dir.path().to_string_lossy());
	let ds = Datastore::builder()
		.with_auth(true)
		.build_with_factory_path(&path, CommunityComposer())
		.await
		.unwrap();
	let ses = Session::owner().with_ns("test").with_db("test");
	let txn = ds.transaction(Write).await.unwrap();
	txn.ensure_ns_db(None, "test", "test").await.unwrap();
	txn.commit().await.unwrap();
	(dir, ds, ses)
}

/// Whether a transaction holds the pessimistic row lock on the record `table:key` of
/// `test`/`test`, probed from a transaction of its own without waiting and without keeping the
/// lock.
async fn row_lock_held(ds: &Datastore, table: &str, key: i64) -> bool {
	use std::borrow::Cow;

	use surrealdb_datastore::row_locks::{RowLockMode, RowLockOutcome, RowLockWait};

	use crate::catalog::providers::DatabaseProvider;
	use crate::key::KVKey;

	let probe = ds.transaction(Write).await.unwrap();
	let db = probe.expect_db_by_name("test", "test").await.unwrap();
	let table = crate::val::TableName::from(table);
	let id = crate::val::RecordIdKey::Number(key);
	let encoded = crate::key::schema::RecordKey {
		ns: db.namespace_id,
		db: db.database_id,
		tb: Cow::Borrowed(&table),
		id: Cow::Borrowed(&id),
	}
	.encode_key()
	.unwrap()
	.to_vec();
	let outcome = probe
		.acquire_row_lock(encoded, RowLockMode::Exclusive, RowLockWait::SkipLocked)
		.await
		.unwrap();
	probe.release_all_row_locks();
	probe.cancel().await.unwrap();
	matches!(outcome, RowLockOutcome::Skipped)
}

/// A SurrealQL locked read takes a pessimistic row lock, which blocks the writers of every other
/// session, only for a caller that may update the record: an owner or editor may, a viewer may
/// not, and a record user may where the table's `PERMISSIONS FOR update` admits the record. A
/// refused read is an error and leaves the record unlocked.
#[tokio::test]
async fn surrealkv_select_for_update_locks_only_for_a_caller_that_may_update() {
	use crate::iam::{Level, Role};

	let (_dir, ds, owner) = surrealkv_auth_ds().await;
	run(
		&ds,
		&owner,
		"DEFINE ACCESS acc ON DATABASE TYPE RECORD DURATION FOR SESSION 1h;
		 DEFINE TABLE user PERMISSIONS FULL;
		 DEFINE TABLE item PERMISSIONS FOR select, update FULL;
		 DEFINE TABLE ro PERMISSIONS FOR select FULL, FOR update NONE;
		 DEFINE TABLE own PERMISSIONS FOR select FULL, FOR update WHERE owner = $auth.id;
		 DEFINE FUNCTION fn::lk($p: any) { RETURN SELECT * FROM item WHERE id = $p FOR UPDATE; };
		 CREATE user:me;
		 CREATE item:1, item:2, item:3, item:4;
		 CREATE ro:1;
		 CREATE own:1 SET owner = user:me;
		 CREATE own:2 SET owner = user:other;",
	)
	.await;
	let system = |role| Session::for_level(Level::Root, role).with_ns("test").with_db("test");
	let record = Session::for_record(
		"test",
		"test",
		"acc",
		crate::types::PublicValue::RecordId(crate::types::PublicRecordId::new("user", "me")),
	);
	// (case, session, statement, locked table, locked key, whether the read may lock)
	let cases: Vec<(&str, Session, &str, &str, i64, bool)> = vec![
		("owner", system(Role::Owner), "SELECT * FROM item:1 FOR UPDATE", "item", 1, true),
		("editor", system(Role::Editor), "SELECT * FROM item:2 FOR UPDATE", "item", 2, true),
		("viewer", system(Role::Viewer), "SELECT * FROM item:3 FOR UPDATE", "item", 3, false),
		(
			"viewer_scan",
			system(Role::Viewer),
			"SELECT * FROM item WHERE math::abs(1) = 1 FOR UPDATE",
			"item",
			4,
			false,
		),
		(
			"viewer_dynamic",
			system(Role::Viewer),
			"LET $p = item:4; SELECT * FROM item WHERE id = $p FOR UPDATE",
			"item",
			4,
			false,
		),
		("viewer_function", system(Role::Viewer), "RETURN fn::lk(item:4)", "item", 4, false),
		("record_full", record.clone(), "SELECT * FROM item:3 FOR UPDATE", "item", 3, true),
		("record_none", record.clone(), "SELECT * FROM ro:1 FOR UPDATE", "ro", 1, false),
		("record_own", record.clone(), "SELECT * FROM own:1 FOR UPDATE", "own", 1, true),
		("record_other", record.clone(), "SELECT * FROM own:2 FOR UPDATE", "own", 2, false),
	];
	for (label, ses, sql, table, key, may_lock) in cases {
		let tx = ds.transaction(Write).await.unwrap();
		let results =
			ds.run(QueryRequest::new(sql, &ses).with_transaction(Arc::clone(&tx))).await.unwrap();
		let outcome = results.into_iter().last().unwrap().result;
		let held = row_lock_held(&ds, table, key).await;
		if may_lock {
			outcome.unwrap_or_else(|err| panic!("[{label}] the locked read failed: {err}"));
			assert!(held, "[{label}] the locked read must hold the row lock");
		} else {
			assert!(!held, "[{label}] a refused locked read must leave the row unlocked");
			let err = outcome
				.err()
				.unwrap_or_else(|| panic!("[{label}] the locked read must be refused"));
			assert!(
				err.to_string().contains("Not enough permissions"),
				"[{label}] expected a permission refusal, got: {err}"
			);
		}
		tx.release_all_row_locks();
		tx.cancel().await.unwrap();
	}
}
