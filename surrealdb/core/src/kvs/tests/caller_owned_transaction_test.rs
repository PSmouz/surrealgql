//! Statements run in a transaction their caller owns, as an SDK's `begin` …
//! `commit` does: `QueryRequest::with_transaction`, after which the caller
//! commits whatever the statements answered.
//!
//! - `OPTION` applies to the statements after it in the request, as it does in a `BEGIN` block, and
//!   a principal that may not edit options is refused with an error of its own.
//! - A statement that fails after writing part of its change leaves the caller nothing to commit:
//!   the commit is refused, and cancels the transaction. One that fails before writing anything
//!   leaves the transaction as it was, so the caller commits what the other statements wrote.
//! - An index the caller's transaction defines is built in transactions of its own, past the
//!   caller's snapshot, for as long as the caller holds the transaction open: its reads go around
//!   the index, and a write that would fail the commit against the build's own is refused where it
//!   is made, across the requests of the one transaction and the save points it rolls back.
//! - A statement dropped part-way — a request deadline drops the statement's future — leaves the
//!   caller nothing to commit when it may have written: the commit is refused, whether or not one
//!   of its records' attempts held a save point open. One that cannot write and wrote nothing
//!   leaves the transaction as it was.
//! - A COMMIT sent while another request's statement that may write is still running is refused
//!   before it persists anything, and a CANCEL sent then returns at once. Either way the running
//!   statement runs to its end and the transaction is rolled back once it has, so what it did after
//!   the refusal is rolled back with the rest. A statement that may write and starts once the
//!   commit or cancel has begun is refused. A statement that cannot write does not hold the commit
//!   back.
//! - A statement that returns a failure refuses the commit when it may write and the transaction
//!   issued a write while it ran, a range delete included. One that cannot write never does.
//! - A statement may write where its text shows a write, or where it runs a closure value whose
//!   body writes, such as one an earlier `LET` bound, handed to `array::map`.
//! - A request holds the commit back from its first statement that may write until its last
//!   statement has returned, and one dropped in between refuses the commit, whichever statement it
//!   was in. So does one whose cancel handle is tripped, or whose query timeout passes, before it
//!   ends, though it runs to its end; a statement after the stop does not run.

#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use surrealdb_kvs::TransactionType::{Read, Write};
use surrealdb_types::Value as PublicValue;

use crate::catalog::providers::CatalogProvider;
use crate::dbs::Session;
use crate::kvs::{Datastore, QueryRequest, Transaction};

/// What a commit refused for a statement that failed after writing answers.
const REFUSED_COMMIT: &str = "A statement failed after writing part of its change";

/// What a commit refused for a statement that may write, still running, answers.
const COMMIT_WHILE_WRITING: &str =
	"cannot commit while a statement that may write is still running on it";

async fn ds() -> Arc<Datastore> {
	let ds =
		Datastore::builder().without_maintenance_tasks().build_with_path("memory").await.unwrap();
	let tx = ds.transaction(Write).await.unwrap();
	tx.ensure_ns_db(None, "test", "test").await.unwrap();
	tx.commit().await.unwrap();
	ds
}

fn owner() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

/// The answers of `sql`, one per statement, each a value or an error's message.
async fn answers(ds: &Datastore, sql: &str) -> Vec<Result<PublicValue, String>> {
	ds.execute(sql, &owner(), None)
		.await
		.unwrap()
		.into_iter()
		.map(|response| response.result.map_err(|e| e.to_string()))
		.collect()
}

/// The answer of `sql`, a single statement that must succeed.
async fn answer(ds: &Datastore, sql: &str) -> PublicValue {
	let [answer] = <[_; 1]>::try_from(answers(ds, sql).await).unwrap();
	answer.unwrap_or_else(|e| panic!("{sql:?} failed: {e}"))
}

/// Runs `sql` and fails unless every statement succeeds.
async fn run(ds: &Datastore, sql: &str) {
	for (at, answer) in answers(ds, sql).await.into_iter().enumerate() {
		if let Err(e) = answer {
			panic!("statement {at} of {sql:?} failed: {e}");
		}
	}
}

/// The answers of `sql` run by `session` in one transaction its caller owns,
/// then the answer of the caller's commit, which follows whatever the
/// statements answered.
async fn client_answers(
	ds: &Datastore,
	session: &Session,
	sql: &str,
) -> Vec<Result<PublicValue, String>> {
	client_answers_by_request(ds, session, &[sql]).await
}

/// The answers of each of `requests`, run by `session` one after the other in
/// one transaction its caller owns, then the answer of the caller's commit.
async fn client_answers_by_request(
	ds: &Datastore,
	session: &Session,
	requests: &[&str],
) -> Vec<Result<PublicValue, String>> {
	let txn = ds.transaction(Write).await.unwrap();
	let mut out = Vec::new();
	for sql in requests {
		let request = QueryRequest::new(*sql, session).with_transaction(Arc::clone(&txn));
		out.extend(
			ds.run(request)
				.await
				.unwrap()
				.into_iter()
				.map(|response| response.result.map_err(|e| e.to_string())),
		);
	}
	out.push(txn.commit().await.map(|()| PublicValue::None).map_err(|e| e.to_string()));
	out
}

fn assert_ok(answer: &Result<PublicValue, String>) {
	if let Err(e) = answer {
		panic!("expected success, got {e:?}");
	}
}

fn assert_err(answer: &Result<PublicValue, String>, contains: &str) {
	match answer {
		Err(message) => {
			assert!(message.contains(contains), "expected {contains:?}, got {message:?}")
		}
		Ok(value) => panic!("expected an error containing {contains:?}, got {value:?}"),
	}
}

async fn export_text(ds: &Datastore) -> String {
	let (tx, rx) = crate::channel::bounded::<Vec<u8>>(16);
	let session = owner();
	let task = ds.export(&session, tx).await.unwrap();
	let collector = tokio::spawn(async move {
		let mut out = Vec::new();
		while let Ok(chunk) = rx.recv().await {
			out.extend_from_slice(&chunk);
		}
		out
	});
	task.await.unwrap();
	String::from_utf8(collector.await.unwrap()).unwrap()
}

/// Exports `ds` and imports the dump into a new store, which must accept every
/// statement of it.
async fn assert_round_trips(ds: &Datastore) {
	let dump = export_text(ds).await;
	let target = self::ds().await;
	for (at, result) in target.import(&dump, &owner()).await.unwrap().into_iter().enumerate() {
		if let Err(e) = result.result {
			panic!("statement {at} of the dump was refused on import: {e}\n{dump}");
		}
	}
}

// ------------------------------------------------------------------------------------------------
// A dropped statement
// ------------------------------------------------------------------------------------------------

/// What a commit refused for a save point its opener never closed answers.
const ABANDONED_SAVE_POINT: &str = "A save point could not be closed";

/// A table whose writes of a record marked `slow` run an event that writes, then waits an hour,
/// inside the attempt the write opens a save point for.
const SLOW_EVENT: &str = "
	DEFINE TABLE item SCHEMALESS;
	DEFINE TABLE marker SCHEMALESS;
	CREATE marker:1 SET n = 0 RETURN NONE;
	CREATE item:1 SET slow = false RETURN NONE;
	DEFINE EVENT slow ON item WHEN $after.slow = true
		THEN { UPDATE marker:1 SET n += 1 RETURN NONE; sleep(1h) };
";

/// Runs `sql` in `txn` until the transaction holds a write the statement made, then drops the
/// statement's future, as a request deadline does.
async fn drop_once_written(ds: &Datastore, txn: &Arc<Transaction>, sql: &str) {
	let before = txn.write_mutations();
	let session = owner();
	let mut running =
		std::pin::pin!(ds.run(QueryRequest::new(sql, &session).with_transaction(Arc::clone(txn))));
	for _ in 0..12_000 {
		if txn.write_mutations() > before {
			return;
		}
		if let Ok(answered) =
			tokio::time::timeout(std::time::Duration::from_millis(5), running.as_mut()).await
		{
			panic!("{sql:?} answered before it was dropped: {:?}", answered.map(|_| ()));
		}
	}
	panic!("{sql:?} wrote nothing within a minute");
}

/// A statement dropped while a record's attempt holds its save point open refuses the commit:
/// the update of a record that stands, the create of one that does not, and the update an
/// `INSERT` makes of a duplicate. The same writes run to completion commit.
#[tokio::test]
async fn a_statement_dropped_inside_a_save_point_is_not_committed() {
	for sql in [
		"UPSERT item:1 SET slow = true RETURN NONE;",
		"UPSERT item:2 SET slow = true RETURN NONE;",
		"INSERT INTO item { id: item:1 } ON DUPLICATE KEY UPDATE slow = true RETURN NONE;",
	] {
		let ds = ds().await;
		run(&ds, SLOW_EVENT).await;
		let txn = ds.transaction(Write).await.unwrap();
		drop_once_written(&ds, &txn, sql).await;
		match txn.commit().await {
			Err(e) => assert!(
				e.to_string().contains(ABANDONED_SAVE_POINT),
				"{sql:?}: expected {ABANDONED_SAVE_POINT:?}, got {e}"
			),
			Ok(()) => {
				panic!("{sql:?}: the commit of the dropped statement's transaction succeeded")
			}
		}
		assert_eq!(
			answer(&ds, "SELECT VALUE [id, slow] FROM item ORDER BY id;").await,
			answer(&ds, "RETURN [[item:1, false]];").await,
			"{sql:?}",
		);

		let completed = sql.replace("slow = true", "slow = false");
		for answer in client_answers(&ds, &owner(), &completed).await {
			assert_ok(&answer);
		}
	}
}

/// Runs `sql` in `txn` for `running`, then drops the statement's future, as a request deadline
/// does. `sql` must still be running by then.
async fn drop_after(
	ds: &Datastore,
	txn: &Arc<Transaction>,
	sql: &str,
	running: std::time::Duration,
) {
	let session = owner();
	let request = ds.run(QueryRequest::new(sql, &session).with_transaction(Arc::clone(txn)));
	if let Ok(answered) = tokio::time::timeout(running, request).await {
		panic!("{sql:?} answered before it was dropped: {:?}", answered.map(|_| ()));
	}
}

/// A statement that writes with no save point of its own — a `CREATE` of a record a `UNIQUE`
/// index covers, whose event writes and then waits — dropped part-way refuses the commit, and none
/// of what it wrote persists.
#[tokio::test]
async fn a_statement_dropped_part_way_is_not_committed() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE doc SCHEMALESS;
		 DEFINE INDEX by_k ON doc FIELDS k UNIQUE;
		 DEFINE TABLE marker SCHEMALESS;
		 CREATE marker:1 SET n = 0 RETURN NONE;
		 DEFINE EVENT slow ON doc WHEN $event = 'CREATE'
		     THEN { UPDATE marker:1 SET n += 1 RETURN NONE; sleep(1h) };",
	)
	.await;
	let txn = ds.transaction(Write).await.unwrap();
	drop_once_written(&ds, &txn, "CREATE doc:1 SET k = 1 RETURN NONE;").await;
	match txn.commit().await {
		Err(e) => {
			assert!(e.to_string().contains(REFUSED_COMMIT), "expected {REFUSED_COMMIT:?}, got {e}")
		}
		Ok(()) => panic!("the commit of the dropped statement's transaction succeeded"),
	}
	assert_eq!(answer(&ds, "SELECT VALUE id FROM doc;").await, answer(&ds, "RETURN [];").await);
	assert_eq!(answer(&ds, "SELECT VALUE n FROM marker;").await, answer(&ds, "RETURN [0];").await);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM doc WITH INDEX by_k WHERE k = 1;").await,
		answer(&ds, "RETURN [];").await,
	);
}

/// A statement that cannot write, dropped part-way, leaves the transaction as it was: its caller
/// commits what the earlier statements wrote.
#[tokio::test]
async fn a_statement_that_cannot_write_dropped_part_way_leaves_the_transaction_committable() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE keep SCHEMALESS;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	for answer in ds
		.run(
			QueryRequest::new("CREATE keep:1 RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap()
	{
		answer.result.unwrap();
	}
	for sql in ["SLEEP 1h;", "SELECT * FROM keep WHERE sleep(1h) = NONE;"] {
		drop_after(&ds, &txn, sql, std::time::Duration::from_millis(200)).await;
	}
	txn.commit().await.unwrap();
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM keep;").await,
		answer(&ds, "RETURN [keep:1];").await
	);
}

/// Requests may share one transaction and run concurrently. A statement that cannot write, dropped
/// part-way, is not charged with the write another request completed beside it: the commit
/// succeeds and that write persists. A statement that can write, dropped in the same
/// circumstances, still refuses the commit.
#[tokio::test]
async fn a_dropped_statement_is_not_charged_with_a_concurrent_requests_write() {
	for (sql, committable) in [
		("SLEEP 1h;", true),
		("SELECT * FROM seed WHERE sleep(1h) = NONE;", true),
		("CREATE keep:2 SET n = sleep(1h) RETURN NONE;", false),
	] {
		let ds = ds().await;
		run(&ds, "DEFINE TABLE keep SCHEMALESS; CREATE seed:1 RETURN NONE;").await;
		let txn = ds.transaction(Write).await.unwrap();
		let session = owner();
		let mut slow =
			Box::pin(ds.run(QueryRequest::new(sql, &session).with_transaction(Arc::clone(&txn))));
		// The statement is running, and has recorded the bytes the transaction held when it
		// started.
		if let Ok(answered) =
			tokio::time::timeout(std::time::Duration::from_millis(200), slow.as_mut()).await
		{
			panic!("{sql:?} answered before it was dropped: {:?}", answered.map(|_| ()));
		}
		let written = txn.bytes_written();
		for answer in ds
			.run(
				QueryRequest::new("CREATE keep:1 RETURN NONE;", &session)
					.with_transaction(Arc::clone(&txn)),
			)
			.await
			.unwrap()
		{
			answer.result.unwrap();
		}
		assert!(txn.bytes_written() > written, "the concurrent write is recorded");
		drop(slow);
		match (txn.commit().await, committable) {
			(Ok(()), true) => assert_eq!(
				answer(&ds, "SELECT VALUE id FROM keep;").await,
				answer(&ds, "RETURN [keep:1];").await,
				"{sql:?}",
			),
			(Err(e), false) => assert!(
				e.to_string().contains(REFUSED_COMMIT),
				"{sql:?}: expected {REFUSED_COMMIT:?}, got {e}"
			),
			(Ok(()), false) => panic!("{sql:?}: the commit of a dropped write statement succeeded"),
			(Err(e), true) => panic!("{sql:?}: the commit was refused: {e}"),
		}
	}
}

/// Polls `sql`, run in `txn`, for `running`, and hands back its future still pending.
async fn running_for<'a>(
	ds: &'a Datastore,
	session: &'a Session,
	txn: &Arc<Transaction>,
	sql: &'a str,
	running: std::time::Duration,
) -> std::pin::Pin<
	Box<
		impl std::future::Future<Output = Result<Vec<crate::dbs::QueryResult>, surrealdb_types::Error>>
		+ 'a,
	>,
> {
	let mut request =
		Box::pin(ds.run(QueryRequest::new(sql, session).with_transaction(Arc::clone(txn))));
	if let Ok(answered) = tokio::time::timeout(running, request.as_mut()).await {
		panic!("{sql:?} answered while it should still be running: {:?}", answered.map(|_| ()));
	}
	request
}

/// A COMMIT sent while another request's statement that may write is still running is refused
/// before it persists anything, whether that statement is held mid-way or has already written:
/// the record, its index entry and its event's write all stay out, and the transaction is
/// cancelled, so the statement's later drop leaves nothing to commit either.
#[tokio::test]
async fn a_commit_sent_while_a_statement_may_write_is_refused() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE doc SCHEMALESS;
		 DEFINE INDEX by_k ON doc FIELDS k UNIQUE;
		 DEFINE TABLE marker SCHEMALESS;
		 CREATE marker:1 SET n = 0 RETURN NONE;
		 DEFINE EVENT slow ON doc WHEN $event = 'CREATE'
		     THEN { UPDATE marker:1 SET n += 1 RETURN NONE; sleep(1h) };",
	)
	.await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let before = txn.bytes_written();
	let held = running_for(
		&ds,
		&session,
		&txn,
		"CREATE doc:1 SET k = 1 RETURN NONE;",
		std::time::Duration::from_millis(300),
	)
	.await;
	assert!(txn.bytes_written() > before, "the held statement has written");
	match txn.commit().await {
		Err(e) => assert!(
			e.to_string().contains(COMMIT_WHILE_WRITING),
			"expected {COMMIT_WHILE_WRITING:?}, got {e}"
		),
		Ok(()) => panic!("the commit succeeded while a statement that may write was running"),
	}
	drop(held);
	assert!(txn.commit().await.is_err(), "the refused commit's transaction committed later");
	assert_eq!(answer(&ds, "SELECT VALUE id FROM doc;").await, answer(&ds, "RETURN [];").await);
	assert_eq!(answer(&ds, "SELECT VALUE n FROM marker;").await, answer(&ds, "RETURN [0];").await);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM doc WITH INDEX by_k WHERE k = 1;").await,
		answer(&ds, "RETURN [];").await,
	);
}

/// A statement that cannot write does not hold a commit back: with a `SLEEP` and a `SELECT` still
/// running in the transaction, its commit persists what an earlier request wrote.
#[tokio::test]
async fn a_statement_that_cannot_write_does_not_hold_the_commit_back() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE keep SCHEMALESS;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	for answer in ds
		.run(
			QueryRequest::new("CREATE keep:1 RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap()
	{
		answer.result.unwrap();
	}
	let running = std::time::Duration::from_millis(200);
	let sleeping = running_for(&ds, &session, &txn, "SLEEP 1h;", running).await;
	let selecting =
		running_for(&ds, &session, &txn, "SELECT * FROM keep WHERE sleep(1h) = NONE;", running)
			.await;
	txn.commit().await.unwrap();
	drop((sleeping, selecting));
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM keep;").await,
		answer(&ds, "RETURN [keep:1];").await
	);
}

/// A statement that may write, started once the transaction's commit has begun, is refused before
/// it runs, and the commit persists only what was written before it began.
#[tokio::test]
async fn a_statement_that_may_write_started_during_the_commit_is_refused() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE keep SCHEMALESS;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	for answer in ds
		.run(
			QueryRequest::new("CREATE keep:1 RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap()
	{
		answer.result.unwrap();
	}
	let answered = Arc::new(std::sync::Mutex::new(None));
	{
		let triggers = Arc::clone(ds.commit_triggers());
		let ds = Arc::clone(&ds);
		let txn = Arc::clone(&txn);
		let answered = Arc::clone(&answered);
		triggers.set_before_commit_hook(Box::new(move || {
			Box::pin(async move {
				let session = owner();
				let answers = ds
					.run(
						QueryRequest::new("CREATE keep:2 RETURN NONE;", &session)
							.with_transaction(txn),
					)
					.await
					.unwrap();
				*answered.lock().unwrap() = Some(
					answers
						.into_iter()
						.map(|answer| answer.result.map(|_| ()).map_err(|e| e.to_string()))
						.collect::<Vec<_>>(),
				);
			})
		}));
	}
	txn.commit().await.unwrap();
	let answered = answered.lock().unwrap().take().expect("the hook ran inside the commit");
	match answered.as_slice() {
		[Err(e)] => assert!(e.contains("finished transaction"), "expected a refusal, got {e}"),
		other => panic!("the statement started during the commit was not refused: {other:?}"),
	}
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM keep;").await,
		answer(&ds, "RETURN [keep:1];").await
	);
}

/// Waits, at most twenty seconds, for `txn` to be finished: by the cancel a running statement owed
/// it, once that statement has ended.
async fn finished(txn: &Transaction) {
	tokio::time::timeout(std::time::Duration::from_secs(20), async {
		while !txn.closed() {
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		}
	})
	.await
	.expect("the transaction was cancelled once its running statement ended");
}

/// The answers of a request polled to completion, at most twenty seconds.
async fn completed<F>(request: std::pin::Pin<Box<F>>) -> F::Output
where
	F: std::future::Future,
{
	tokio::time::timeout(std::time::Duration::from_secs(20), request)
		.await
		.expect("the running statement finished")
}

/// A table whose records' creation runs an event that waits and then writes.
const SLOW_THEN_WRITES: &str = "
	DEFINE TABLE doc SCHEMALESS;
	DEFINE TABLE late SCHEMALESS;
	DEFINE EVENT slow ON doc WHEN $event = 'CREATE'
		THEN { sleep(1500ms); CREATE late:1 RETURN NONE };
";

/// A commit refused for a running statement that may write does not end the transaction under
/// it: the statement runs until its next write, which is refused, and the transaction is rolled
/// back once it has ended. Nothing of it persists, and no later commit or statement that may
/// write gets past the refusal.
#[tokio::test]
async fn a_commit_refused_for_a_running_statement_rolls_back_once_it_ends() {
	let ds = ds().await;
	run(&ds, SLOW_THEN_WRITES).await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let held = running_for(
		&ds,
		&session,
		&txn,
		"CREATE doc:1 RETURN NONE;",
		std::time::Duration::from_millis(100),
	)
	.await;
	assert_err(
		&txn.commit().await.map(|()| PublicValue::None).map_err(|e| e.to_string()),
		COMMIT_WHILE_WRITING,
	);
	let refused = ds
		.run(
			QueryRequest::new("CREATE doc:2 RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap();
	assert_err(&refused[0].result.clone().map_err(|e| e.to_string()), "finished transaction");
	assert!(!txn.closed(), "the refused commit cancelled under the running statement");
	let outcome = completed(held).await.unwrap();
	assert_eq!(outcome.len(), 1);
	assert_err(&outcome[0].result.clone().map_err(|e| e.to_string()), "finished transaction");
	finished(&txn).await;
	assert!(txn.commit().await.is_err(), "the refused commit's transaction committed later");
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM doc, late;").await,
		answer(&ds, "RETURN [];").await
	);
}

/// A cancel sent while a statement that may write is running returns at once and refuses every
/// statement that may write from then on. The running statement runs until its next write, which
/// is refused, and the transaction is rolled back once it has ended, with nothing of it
/// persisting.
#[tokio::test]
async fn a_cancel_sent_while_a_statement_may_write_is_owed_until_it_ends() {
	let ds = ds().await;
	run(&ds, SLOW_THEN_WRITES).await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let held = running_for(
		&ds,
		&session,
		&txn,
		"CREATE doc:1 RETURN NONE;",
		std::time::Duration::from_millis(100),
	)
	.await;
	txn.cancel().await.unwrap();
	let refused = ds
		.run(
			QueryRequest::new("CREATE doc:2 RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap();
	assert_err(&refused[0].result.clone().map_err(|e| e.to_string()), "finished transaction");
	assert!(!txn.closed(), "the cancel ran under the running statement");
	let outcome = completed(held).await.unwrap();
	assert_err(&outcome[0].result.clone().map_err(|e| e.to_string()), "finished transaction");
	finished(&txn).await;
	assert!(txn.commit().await.is_err(), "the cancelled transaction committed");
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM doc, late;").await,
		answer(&ds, "RETURN [];").await
	);
}

/// A `DEFINE INDEX` that starts after its transaction's commit was refused fails at its first
/// write, and leaves nothing behind once the transaction is rolled back: the same index is
/// defined and built afterwards, and serves its reads.
#[tokio::test]
async fn an_index_definition_running_past_a_refused_commit_leaves_no_build_behind() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE t SCHEMALESS; CREATE t:1 SET f = 1 RETURN NONE;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let held = running_for(
		&ds,
		&session,
		&txn,
		"{ sleep(1500ms); DEFINE INDEX ix ON t FIELDS f; };",
		std::time::Duration::from_millis(100),
	)
	.await;
	assert_err(
		&txn.commit().await.map(|()| PublicValue::None).map_err(|e| e.to_string()),
		COMMIT_WHILE_WRITING,
	);
	let outcome = completed(held).await.unwrap();
	assert_err(&outcome[0].result.clone().map_err(|e| e.to_string()), "finished transaction");
	finished(&txn).await;
	assert_eq!(answer(&ds, "(INFO FOR TABLE t).indexes;").await, answer(&ds, "RETURN {};").await);
	// The rollback that gives back any build ownership the definition took runs after the
	// transaction is finished, on the cancel's own task. An ownership never given back would hold
	// for its lease, a minute.
	let mut last = None;
	let defined = tokio::time::timeout(std::time::Duration::from_secs(20), async {
		loop {
			match answers(&ds, "DEFINE INDEX ix ON t FIELDS f;").await.remove(0) {
				Ok(_) => break,
				Err(e) => last = Some(e),
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await;
	assert!(defined.is_ok(), "the index was not defined again: {last:?}");
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM t WITH INDEX ix WHERE f = 1;").await,
		answer(&ds, "RETURN [t:1];").await,
	);
}

// ------------------------------------------------------------------------------------------------
// A statement that returns a failure
// ------------------------------------------------------------------------------------------------

/// A statement that cannot write and fails — its `TIMEOUT` ends it, or it throws — after another
/// request on the same transaction wrote leaves the transaction committable: it is not charged
/// with the other request's write.
#[tokio::test]
async fn a_failed_statement_that_cannot_write_is_not_charged_with_a_concurrent_write() {
	for (sql, error) in [
		("SELECT * FROM seed WHERE sleep(5s) = NONE TIMEOUT 1500ms;", "timeout"),
		("{ sleep(1500ms); THROW 'refused after the write' };", "refused after the write"),
	] {
		let ds = ds().await;
		run(&ds, "DEFINE TABLE keep SCHEMALESS; CREATE seed:1 RETURN NONE;").await;
		let txn = ds.transaction(Write).await.unwrap();
		let session = owner();
		let slow =
			running_for(&ds, &session, &txn, sql, std::time::Duration::from_millis(100)).await;
		let writes = txn.write_ops();
		for answer in ds
			.run(
				QueryRequest::new("CREATE keep:1 RETURN NONE;", &session)
					.with_transaction(Arc::clone(&txn)),
			)
			.await
			.unwrap()
		{
			answer.result.unwrap();
		}
		assert!(txn.write_ops() > writes, "the concurrent write is counted");
		let outcome = completed(slow).await.unwrap();
		match &outcome[0].result {
			Err(e) => {
				assert!(e.to_string().contains(error), "{sql:?}: expected {error:?}, got {e}")
			}
			Ok(value) => panic!("{sql:?} answered {value:?}"),
		}
		txn.commit().await.unwrap_or_else(|e| panic!("{sql:?}: the commit was refused: {e}"));
		assert_eq!(
			answer(&ds, "SELECT VALUE id FROM keep;").await,
			answer(&ds, "RETURN [keep:1];").await,
			"{sql:?}",
		);
	}
}

/// A statement that removes a sequence, whose state it deletes by range, and then fails refuses
/// the commit, and the sequence stays defined with its state.
#[tokio::test]
async fn a_statement_that_fails_after_a_range_delete_is_not_committed() {
	let ds = ds().await;
	run(&ds, "DEFINE SEQUENCE s; RETURN sequence::nextval('s');").await;
	let client =
		client_answers(&ds, &owner(), "{ REMOVE SEQUENCE s; THROW 'after the removal' };").await;
	assert_err(&client[0], "after the removal");
	assert_err(&client[1], REFUSED_COMMIT);
	assert_eq!(
		answer(&ds, "object::keys((INFO FOR DB).sequences);").await,
		answer(&ds, "RETURN ['s'];").await,
	);
	assert_eq!(answer(&ds, "RETURN sequence::nextval('s');").await, answer(&ds, "RETURN 1;").await);
}

/// A statement that may write and fails before it issues a write leaves the transaction as it
/// was: a block that throws before its write, and a `CREATE` refused for its value.
#[tokio::test]
async fn a_writing_statement_that_fails_before_writing_leaves_the_transaction_committable() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE keep SCHEMAFULL; DEFINE FIELD a ON keep TYPE option<int>; CREATE keep:0 RETURN NONE;").await;
	let client = client_answers(
		&ds,
		&owner(),
		"CREATE keep:1 RETURN NONE;
		 { THROW 'before the write'; CREATE keep:2 RETURN NONE };
		 CREATE keep:3 SET a = 'x' RETURN NONE;",
	)
	.await;
	assert_ok(&client[0]);
	assert_err(&client[1], "before the write");
	assert_err(&client[2], "Couldn't coerce value for field `a` of `keep:3`");
	assert_eq!(client[3], Ok(PublicValue::None), "the caller's commit");
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM keep ORDER BY id;").await,
		answer(&ds, "RETURN [keep:0, keep:1];").await,
	);
}

/// A statement that opens no save point (`CREATE`, `UPDATE`, `INSERT`, `DELETE`) and is dropped
/// after writing part of its change refuses the commit (`poison_failed_statement`), taking any
/// earlier completed statement's writes with it; a statement dropped before writing anything
/// leaves the transaction committable.
#[tokio::test]
async fn a_statement_dropped_after_writing_without_a_save_point_is_not_committed() {
	for sql in [
		"CREATE item:2 SET slow = true RETURN NONE;",
		"UPDATE item:1 SET slow = true RETURN NONE;",
		"INSERT INTO item [{ id: item:2, slow: false }, { id: item:3, slow: true }] RETURN NONE;",
	] {
		let ds = ds().await;
		run(&ds, SLOW_EVENT).await;
		let txn = ds.transaction(Write).await.unwrap();
		let session = owner();
		let earlier = ds
			.run(
				QueryRequest::new("CREATE item:0 SET slow = false RETURN NONE;", &session)
					.with_transaction(Arc::clone(&txn)),
			)
			.await
			.unwrap();
		assert!(earlier[0].result.is_ok());

		drop_once_written(&ds, &txn, sql).await;
		match txn.commit().await {
			Err(e) => assert!(
				e.to_string().contains(REFUSED_COMMIT),
				"{sql:?}: expected {REFUSED_COMMIT:?}, got {e}"
			),
			Ok(()) => {
				panic!("{sql:?}: the commit of the dropped statement's transaction succeeded")
			}
		}
		assert_eq!(
			answer(&ds, "SELECT VALUE [id, slow] FROM item ORDER BY id;").await,
			answer(&ds, "RETURN [[item:1, false]];").await,
			"{sql:?}",
		);
		assert_eq!(
			answer(&ds, "SELECT VALUE n FROM marker;").await,
			answer(&ds, "RETURN [0];").await,
			"{sql:?}: the event's side effect must not commit either",
		);
	}

	// A statement dropped before writing anything leaves earlier writes committable.
	let ds = ds().await;
	run(&ds, SLOW_EVENT).await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let earlier = ds
		.run(
			QueryRequest::new("CREATE item:0 SET slow = false RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap();
	assert!(earlier[0].result.is_ok());
	let pre_write =
		ds.run(QueryRequest::new("RETURN sleep(1h);", &session).with_transaction(Arc::clone(&txn)));
	assert!(
		tokio::time::timeout(std::time::Duration::from_millis(25), pre_write).await.is_err(),
		"pre-write statement must still be running when dropped",
	);
	txn.commit().await.unwrap();
	assert_eq!(
		answer(&ds, "SELECT VALUE [id, slow] FROM item ORDER BY id;").await,
		answer(&ds, "RETURN [[item:0, false], [item:1, false]];").await,
	);
}

/// Range and prefix deletes (`delr`, `del_prefix_key`, `clrr`, `clr_prefix_key`) do not report
/// byte counts (`Transaction::bytes_written` stays unchanged), so a statement whose only writes
/// before failing or being dropped are range/prefix deletes — such as `REMOVE TABLE` purging
/// vertex-side graph edge pointers page by page — must still poison a caller-owned transaction
/// via `Transaction::write_mutations`.
#[tokio::test]
async fn a_statement_whose_only_writes_are_range_deletes_poisons_on_failure_or_drop() {
	for sql in ["REMOVE TABLE knows;", "REMOVE TABLE AND EXPUNGE knows;"] {
		for cancel_instead_of_drop in [true, false] {
			let ds = Datastore::builder()
				.without_maintenance_tasks()
				.with_config(surrealdb_cnf::ConfigMap::empty().with_key_value("vm_quantum", "1"))
				.build_with_path("memory")
				.await
				.unwrap();
			let setup = ds.transaction(Write).await.unwrap();
			setup.ensure_ns_db(None, "test", "test").await.unwrap();
			setup.commit().await.unwrap();

			run(
				&ds,
				"DEFINE TABLE v SCHEMALESS;
				 DEFINE TABLE knows TYPE RELATION IN v OUT v;
				 CREATE v:1, v:2, v:3, v:4 RETURN NONE;
				 RELATE v:1->knows:1->v:2 RETURN NONE;
				 RELATE v:3->knows:2->v:4 RETURN NONE;",
			)
			.await;

			let session = owner();
			let txn = ds.transaction(Write).await.unwrap();
			let earlier = ds
				.run(
					QueryRequest::new("CREATE v:0 RETURN NONE;", &session)
						.with_transaction(Arc::clone(&txn)),
				)
				.await
				.unwrap();
			assert!(earlier[0].result.is_ok());

			let bytes_before = txn.bytes_written();
			let mutations_before = txn.write_mutations();
			let cancel = crate::ctx::CancelHandle::new();
			{
				let mut running = std::pin::pin!(
					ds.run(
						QueryRequest::new(sql, &session)
							.with_transaction(Arc::clone(&txn))
							.with_cancel(cancel.clone()),
					)
				);
				let mut observed_range_delete = false;
				for _ in 0..10_000 {
					let stepped = std::future::poll_fn(|cx| {
						std::task::Poll::Ready(running.as_mut().poll(cx))
					})
					.await;
					if let std::task::Poll::Ready(answered) = stepped {
						panic!(
							"{sql:?} finished before yielding after its first range delete: {:?}",
							answered.map(|_| ()),
						);
					}
					if txn.write_mutations() > mutations_before {
						observed_range_delete = true;
						break;
					}
					tokio::task::yield_now().await;
				}
				assert!(observed_range_delete, "{sql:?} never issued a range delete");
				assert_eq!(
					txn.bytes_written(),
					bytes_before,
					"{sql:?}: vertex adjacency purge must be a pure range/prefix delete with 0 bytes_written",
				);

				if cancel_instead_of_drop {
					cancel.trip();
					let responses = running.await.unwrap();
					assert!(
						responses[0].result.is_err(),
						"{sql:?}: cancelled statement must fail, got {:?}",
						responses[0].result,
					);
					assert_eq!(
						txn.bytes_written(),
						bytes_before,
						"{sql:?}: cancelled range-delete statement must still have 0 bytes_written delta",
					);
				}
			}

			match txn.commit().await {
				Err(e) => assert!(
					e.to_string().contains(REFUSED_COMMIT),
					"{sql:?} (cancel={cancel_instead_of_drop}): expected {REFUSED_COMMIT:?}, got {e}",
				),
				Ok(()) => panic!(
					"{sql:?} (cancel={cancel_instead_of_drop}): commit succeeded with half-purged graph edges",
				),
			}

			assert_eq!(
				answer(&ds, "SELECT VALUE [id, ->knows->v] FROM v ORDER BY id;").await,
				answer(&ds, "RETURN [[v:1, [v:2]], [v:2, []], [v:3, [v:4]], [v:4, []]];").await,
				"{sql:?} (cancel={cancel_instead_of_drop}): vertex edge pointers must remain intact",
			);
		}
	}

	// Rolling back a save point restores `write_mutations` so an undone write
	// inside a rolled-back save point does not falsely poison a later pre-write failure.
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 RETURN NONE;").await;
	let session = owner();
	let txn = ds.transaction(Write).await.unwrap();
	let baseline = txn.write_mutations();
	txn.new_save_point().await.unwrap();
	let item_tb = crate::val::TableName::from("item");
	txn.del_prefix_key(&crate::key::schema::RecordPrefix {
		ns: crate::catalog::NamespaceId(1),
		db: crate::catalog::DatabaseId(1),
		tb: std::borrow::Cow::Borrowed(&item_tb),
	})
	.await
	.unwrap();
	assert!(txn.write_mutations() > baseline);
	txn.rollback_to_save_point().await.unwrap();
	assert_eq!(txn.write_mutations(), baseline);

	let failed = ds
		.run(QueryRequest::new("THROW 'boom';", &session).with_transaction(Arc::clone(&txn)))
		.await
		.unwrap();
	assert!(failed[0].result.is_err());
	txn.commit().await.unwrap();
}

// ------------------------------------------------------------------------------------------------
// OPTION
// ------------------------------------------------------------------------------------------------

/// `OPTION IMPORT` skips field processing for the statements after it, so a
/// value the field's type refuses is written as it is, in a caller's
/// transaction as in a block.
#[tokio::test]
async fn an_option_applies_to_the_statements_after_it_as_in_a_block() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE p SCHEMAFULL; DEFINE FIELD a ON p TYPE int;").await;
	let client =
		client_answers(&ds, &owner(), "OPTION IMPORT; CREATE p:1 SET a = 'x' RETURN NONE;").await;
	let block =
		answers(&ds, "BEGIN; OPTION IMPORT; CREATE p:2 SET a = 'x' RETURN NONE; COMMIT;").await;
	assert_eq!(client[..2], block[1..3], "the option and the write answer as in a block");
	assert_eq!(client[2], Ok(PublicValue::None), "the caller's commit");
	assert_eq!(
		answer(&ds, "SELECT VALUE a FROM p ORDER BY id;").await,
		answer(&ds, "RETURN ['x', 'x'];").await,
	);
}

/// The option ends with its request: a later request on the same transaction
/// runs without it.
#[tokio::test]
async fn an_option_ends_with_its_request() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE p SCHEMAFULL; DEFINE FIELD a ON p TYPE int;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	for (sql, succeeds) in [("OPTION IMPORT;", true), ("CREATE p:1 SET a = 'x';", false)] {
		let request = QueryRequest::new(sql, &session).with_transaction(Arc::clone(&txn));
		let [response] = <[_; 1]>::try_from(ds.run(request).await.unwrap()).unwrap();
		match response.result {
			Ok(_) => assert!(succeeds, "{sql:?} succeeded"),
			Err(e) => {
				assert!(!succeeds, "{sql:?} failed: {e}");
				assert!(e.to_string().contains("Couldn't coerce value for field `a`"), "{e}");
			}
		}
	}
	txn.commit().await.unwrap();
	assert_eq!(answer(&ds, "SELECT * FROM p;").await, answer(&ds, "RETURN [];").await);
}

/// A principal that may not edit options is refused, and the statements after
/// the option run without it.
#[tokio::test]
async fn an_option_a_principal_may_not_edit_is_refused() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE p SCHEMAFULL; DEFINE FIELD a ON p TYPE int;").await;
	let viewer = Session::viewer().with_ns("test").with_db("test");
	let client = client_answers(&ds, &viewer, "OPTION IMPORT; SELECT * FROM p;").await;
	assert_err(&client[0], "Not enough permissions");
	assert_eq!(client[1], answers(&ds, "SELECT * FROM p;").await[0]);
	assert_eq!(client[2], Ok(PublicValue::None), "nothing was written, so the commit stands");
}

// ------------------------------------------------------------------------------------------------
// A statement that fails after writing
// ------------------------------------------------------------------------------------------------

/// A `UNIQUE` index whose build finds duplicates has written its definition
/// when the build is refused. The definition never commits, so it is not
/// listed, and is not exported over the rows that violate it. The record the
/// transaction writes before it is another table's: a record of the table
/// itself is a write the build cannot see, which refuses the definition before
/// it writes anything.
#[tokio::test]
async fn a_unique_definition_whose_build_fails_is_not_committed() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE u SCHEMAFULL; DEFINE FIELD v ON u TYPE string; DEFINE TABLE w SCHEMALESS;
		 CREATE u:1 SET v = 'a' RETURN NONE; CREATE u:2 SET v = 'a' RETURN NONE;",
	)
	.await;
	let client = client_answers(
		&ds,
		&owner(),
		"CREATE w:9 SET v = 'b' RETURN NONE; DEFINE INDEX uv ON u FIELDS v UNIQUE;",
	)
	.await;
	assert_ok(&client[0]);
	assert_err(&client[1], "Database index `uv` already contains 'a'");
	assert_err(&client[2], REFUSED_COMMIT);
	assert_eq!(answer(&ds, "(INFO FOR TABLE u).indexes;").await, answer(&ds, "RETURN {};").await);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM u ORDER BY id;").await,
		answer(&ds, "RETURN [u:1, u:2];").await,
	);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM w;").await,
		answer(&ds, "RETURN [];").await,
		"the refused commit takes the statements before the failure with it",
	);
	assert_round_trips(&ds).await;
	// Defined again once the rows admit it, the index builds and enforces.
	run(&ds, "DELETE u:2; DEFINE INDEX uv ON u FIELDS v UNIQUE;").await;
	assert_err(&answers(&ds, "CREATE u:3 SET v = 'a';").await[0], "already contains 'a'");
}

/// A record whose value a `UNIQUE` index refuses has been written when the
/// index refuses it. It never commits beside the record that holds the value.
#[tokio::test]
async fn a_record_a_unique_index_refuses_is_not_committed() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE p SCHEMAFULL; DEFINE FIELD v ON p TYPE string;
		 DEFINE INDEX pv ON p FIELDS v UNIQUE; CREATE p:0 SET v = 'taken' RETURN NONE;",
	)
	.await;
	let client = client_answers(&ds, &owner(), "CREATE p:1 SET v = 'taken' RETURN NONE;").await;
	assert_err(&client[0], "Database index `pv` already contains 'taken'");
	assert_err(&client[1], REFUSED_COMMIT);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM p ORDER BY id;").await,
		answer(&ds, "RETURN [p:0];").await,
	);
	assert_round_trips(&ds).await;
}

/// A table event used as a guard that writes a side effect and then `THROW`s
/// has written both the triggering record and the side effect when it throws:
/// the record in its own store stage, the side effect in the event's nested
/// `CREATE`, both before the `THROW`. Catching the statement's error and
/// committing does not get past the guard: the commit is refused and neither
/// write persists (GHSA-623g-mhxq-5hmf).
#[tokio::test]
async fn an_event_that_writes_then_throws_is_not_committed() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE item SCHEMALESS; DEFINE TABLE audit SCHEMALESS;
		 DEFINE EVENT guard ON item WHEN $event = 'CREATE' AND $after.qty < 0
		     THEN { CREATE audit SET k = 'before-throw'; THROW 'qty must be >= 0' };",
	)
	.await;
	let client = client_answers(&ds, &owner(), "CREATE item:bad SET qty = -1 RETURN NONE;").await;
	assert_err(&client[0], "qty must be >= 0");
	assert_err(&client[1], REFUSED_COMMIT);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM item, audit;").await,
		answer(&ds, "RETURN [];").await,
	);
	assert_round_trips(&ds).await;
}

/// A multi-row write refused on a later row has written the rows before it.
#[tokio::test]
async fn a_write_refused_part_way_is_not_committed() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE p SCHEMAFULL; DEFINE FIELD a ON p TYPE int;").await;
	let client = client_answers(
		&ds,
		&owner(),
		"INSERT INTO p [{ id: p:1, a: 1 }, { id: p:2, a: 'x' }] RETURN NONE;",
	)
	.await;
	assert_err(&client[0], "Couldn't coerce value for field `a` of `p:2`");
	assert_err(&client[1], REFUSED_COMMIT);
	assert_eq!(answer(&ds, "SELECT * FROM p;").await, answer(&ds, "RETURN [];").await);
}

/// A field definition refused for a table that does not exist yet has created
/// the table when it is refused.
#[tokio::test]
async fn a_definition_refused_after_creating_its_table_is_not_committed() {
	let ds = ds().await;
	let client = client_answers(&ds, &owner(), "DEFINE FIELD b ON t INLINE TYPE int;").await;
	assert_err(&client[0], "INLINE requires an existing TYPE RELATION table");
	assert_err(&client[1], REFUSED_COMMIT);
	assert_eq!(answer(&ds, "(INFO FOR DB).tables;").await, answer(&ds, "RETURN {};").await);
}

/// An index definition without `CONCURRENTLY` that the transaction's own record
/// writes refuse is refused before it writes anything, so the caller commits what
/// the other statements wrote: over a table that exists, and over a table the
/// transaction has removed with its records, which the statement would otherwise
/// create again. A strict database, which cannot create the table, says so before
/// it judges the writes.
#[tokio::test]
async fn a_blocking_definition_refused_for_the_records_written_writes_nothing() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE kept SCHEMALESS; CREATE kept:1 SET a = 1 RETURN NONE;
		 DEFINE TABLE gone SCHEMALESS; CREATE gone:1 SET a = 1 RETURN NONE;",
	)
	.await;
	let refusal = |table: &str| {
		format!(
			"Cannot define index `ix` on `{table}`: this transaction has written records of `{table}`"
		)
	};

	let client = client_answers(
		&ds,
		&owner(),
		"CREATE kept:2 SET a = 2 RETURN NONE; DEFINE INDEX ix ON kept FIELDS a;",
	)
	.await;
	assert_ok(&client[0]);
	assert_err(&client[1], &refusal("kept"));
	assert_eq!(client[2], Ok(PublicValue::None), "the caller's commit over a table that exists");
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM kept ORDER BY id;").await,
		answer(&ds, "RETURN [kept:1, kept:2];").await,
	);

	let client =
		client_answers(&ds, &owner(), "REMOVE TABLE gone; DEFINE INDEX ix ON gone FIELDS a;").await;
	assert_ok(&client[0]);
	assert_err(&client[1], &refusal("gone"));
	assert_eq!(client[2], Ok(PublicValue::None), "the caller's commit over a table it removed");
	assert_eq!(
		answer(&ds, "object::keys((INFO FOR DB).tables);").await,
		answer(&ds, "RETURN ['kept'];").await,
		"the removal commits, and the refused statement does not create the table again",
	);

	run(
		&ds,
		"DEFINE DATABASE strict STRICT; USE DB strict;
		 DEFINE TABLE gone SCHEMALESS; CREATE gone:1 SET a = 1 RETURN NONE;",
	)
	.await;
	let strict = Session::owner().with_ns("test").with_db("strict");
	let client =
		client_answers(&ds, &strict, "REMOVE TABLE gone; DEFINE INDEX ix ON gone FIELDS a;").await;
	assert_ok(&client[0]);
	assert_err(&client[1], "The table 'gone' does not exist");
	assert_eq!(client[2], Ok(PublicValue::None), "the caller's commit in a strict database");
}

/// Statements refused before they write anything leave the transaction as it
/// was, and the caller commits what the others wrote.
#[tokio::test]
async fn statements_refused_before_writing_leave_the_transaction_committable() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE p SCHEMAFULL; DEFINE FIELD a ON p TYPE int;").await;
	let client = client_answers(
		&ds,
		&owner(),
		"CREATE p:1 SET a = 1 RETURN NONE;
		 CREATE p:2 SET a = 'x' RETURN NONE;
		 UPDATE p:1 SET a = 'x' RETURN NONE;
		 SELECT * FROM nosuch;
		 THROW 'boom';
		 CREATE p:3 SET a = 3 RETURN NONE;",
	)
	.await;
	assert_ok(&client[0]);
	assert_err(&client[1], "Couldn't coerce value for field `a` of `p:2`");
	assert_err(&client[2], "Couldn't coerce value for field `a` of `p:1`");
	assert_err(&client[3], "The table 'nosuch' does not exist");
	assert_err(&client[4], "boom");
	assert_ok(&client[5]);
	assert_eq!(client[6], Ok(PublicValue::None), "the caller's commit");
	assert_eq!(
		answer(&ds, "SELECT * FROM p ORDER BY id;").await,
		answer(&ds, "RETURN [{ id: p:1, a: 1 }, { id: p:3, a: 3 }];").await,
	);
}

/// A table definition refused for a clause with an effect, or for a migration
/// step its rows are behind, is refused before it writes a relation's `in` and
/// `out`, its changefeed or itself, so the caller commits what the other
/// statements wrote and the table is left as it was.
#[tokio::test]
async fn a_table_definition_refused_for_its_clauses_or_a_step_writes_nothing() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE log SCHEMALESS;
		 DEFINE FUNCTION fn::writes() { CREATE log; RETURN true; };
		 DEFINE TABLE p SCHEMAFULL;
		 DEFINE TABLE ed TYPE ANY SCHEMAFULL;
		 DEFINE FIELD a ON ed TYPE string;
		 RELATE pt:1->ed:1->pt:2 SET a = '5' RETURN NONE;
		 ALTER FIELD a ON ed TYPE int MIGRATE EXISTING ROWS AS a_int USING <int>$value FALLBACK -1;",
	)
	.await;
	let table = "[(INFO FOR DB).tables.ed, (INFO FOR TABLE ed).fields];";
	let before = answer(&ds, table).await;
	for (at, (sql, refusal)) in [
		(
			"DEFINE TABLE OVERWRITE ed TYPE RELATION SCHEMAFULL CHANGEFEED 1h \
			 PERMISSIONS FOR select WHERE fn::writes();",
			"The PERMISSIONS clause must not have effects",
		),
		(
			"DEFINE TABLE OVERWRITE ed TYPE RELATION SCHEMAFULL CHANGEFEED 1h;",
			"rows are behind a migration step",
		),
	]
	.into_iter()
	.enumerate()
	{
		let client = client_answers(
			&ds,
			&owner(),
			&format!("CREATE p:{at} RETURN NONE; {sql} CREATE p:{} RETURN NONE;", at + 10),
		)
		.await;
		assert_ok(&client[0]);
		assert_err(&client[1], refusal);
		assert_ok(&client[2]);
		assert_eq!(client[3], Ok(PublicValue::None), "the caller's commit after {sql:?}");
		assert_eq!(answer(&ds, table).await, before, "{sql:?} left the table as it was");
	}
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM p ORDER BY id;").await,
		answer(&ds, "RETURN [p:0, p:1, p:10, p:11];").await,
	);
}

// ------------------------------------------------------------------------------------------------
// An index the transaction defines
// ------------------------------------------------------------------------------------------------

/// The index a caller's transaction defined holds what its build wrote, which
/// the transaction's snapshot predates: its reads answer for every row, in the
/// request that defined the index and in the requests after it, and the index
/// serves the rows it indexed once the caller commits.
#[tokio::test]
async fn an_index_the_callers_transaction_defined_is_read_around_until_it_commits() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE item SCHEMALESS;
		 CREATE item:1 SET k = 1 RETURN NONE;
		 CREATE item:2 SET k = 2 RETURN NONE;",
	)
	.await;
	let read = "SELECT VALUE id FROM item WITH INDEX by_k WHERE k = 1 ORDER BY id;";
	let client = client_answers_by_request(
		&ds,
		&owner(),
		&[
			&format!("DEFINE INDEX by_k ON item FIELDS k; {read}"),
			&format!(
				"CREATE item:3 SET k = 1 RETURN NONE; {read} SELECT count() FROM item GROUP ALL;"
			),
		],
	)
	.await;
	assert_ok(&client[0]);
	assert_eq!(client[1], Ok(answer(&ds, "RETURN [item:1];").await), "the row the build indexed");
	assert_ok(&client[2]);
	assert_eq!(
		client[3],
		Ok(answer(&ds, "RETURN [item:1, item:3];").await),
		"the build's row and the caller's own, in a request after the definition",
	);
	assert_eq!(client[4], Ok(answer(&ds, "RETURN [{ count: 3 }];").await));
	assert_eq!(client[5], Ok(PublicValue::None), "the caller's commit");
	assert_eq!(
		answer(&ds, read).await,
		answer(&ds, "RETURN [item:1, item:3];").await,
		"the index serves every row it indexed once the caller has committed",
	);
}

/// A duplicate of a committed value is a uniqueness error where it is written.
/// It is not a write conflict at the caller's commit, which the caller would
/// retry into the same conflict.
#[tokio::test]
async fn a_duplicate_of_a_committed_value_is_refused_in_the_callers_transaction() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1 RETURN NONE;").await;
	let client = client_answers_by_request(
		&ds,
		&owner(),
		&["DEFINE INDEX u ON item FIELDS k UNIQUE;", "CREATE item:2 SET k = 1 RETURN NONE;"],
	)
	.await;
	assert_ok(&client[0]);
	assert_err(&client[1], "Database index `u` already contains 1, with record `item:1`");
	assert_err(&client[2], REFUSED_COMMIT);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM item ORDER BY id;").await,
		answer(&ds, "RETURN [item:1];").await,
	);
	assert_eq!(
		answer(&ds, "(INFO FOR TABLE item).indexes;").await,
		answer(&ds, "RETURN {};").await
	);
}

/// A value no committed row holds is written, and the index enforces it, and
/// every committed value, once the caller has committed.
#[tokio::test]
async fn a_free_value_is_written_in_the_callers_transaction_and_enforced_after_it() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1 RETURN NONE;").await;
	let client = client_answers_by_request(
		&ds,
		&owner(),
		&["DEFINE INDEX u ON item FIELDS k UNIQUE;", "CREATE item:2 SET k = 2 RETURN NONE;"],
	)
	.await;
	client.iter().for_each(assert_ok);
	assert_err(
		&answers(&ds, "CREATE item:3 SET k = 1;").await[0],
		"Database index `u` already contains 1, with record `item:1`",
	);
	assert_err(
		&answers(&ds, "CREATE item:3 SET k = 2;").await[0],
		"Database index `u` already contains 2, with record `item:2`",
	);
}

/// A change that leaves the indexed value of a row alone writes nothing the
/// build wrote, so the transaction that defined the index makes it, and the
/// index serves the row once the caller has committed.
#[tokio::test]
async fn a_change_that_leaves_the_indexed_value_alone_is_made_in_the_callers_transaction() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1, other = 1 RETURN NONE;").await;
	let client = client_answers_by_request(
		&ds,
		&owner(),
		&["DEFINE INDEX by_k ON item FIELDS k;", "UPDATE item:1 SET other = 2 RETURN NONE;"],
	)
	.await;
	client.iter().for_each(assert_ok);
	assert_eq!(
		answer(&ds, "SELECT * FROM item WITH INDEX by_k WHERE k = 1;").await,
		answer(&ds, "RETURN [{ id: item:1, k: 1, other: 2 }];").await,
	);
}

/// A row the build indexed is not given another indexed value by the
/// transaction that defined the index, whichever request makes the change. The
/// refusal names the record and the index. It leaves the caller nothing to
/// commit, as does any statement that fails after writing part of its change.
#[tokio::test]
async fn a_row_the_build_indexed_is_not_given_another_value_in_the_callers_transaction() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1, other = 1 RETURN NONE;").await;
	let client = client_answers_by_request(
		&ds,
		&owner(),
		&["DEFINE INDEX by_k ON item FIELDS k;", "UPDATE item:1 SET k = 9 RETURN NONE;"],
	)
	.await;
	assert_ok(&client[0]);
	assert_err(
		&client[1],
		"Cannot change record `item:1`: index `by_k` was defined by this transaction",
	);
	assert_err(&client[2], REFUSED_COMMIT);
	assert_eq!(
		answer(&ds, "SELECT * FROM item;").await,
		answer(&ds, "RETURN [{ id: item:1, k: 1, other: 1 }];").await,
	);
}

/// The answers of `sql`, run by `session` in `txn`, which the caller keeps open
/// across requests.
async fn in_transaction(
	ds: &Datastore,
	session: &Session,
	txn: &Arc<Transaction>,
	sql: &str,
) -> Vec<Result<PublicValue, String>> {
	let request = QueryRequest::new(sql, session).with_transaction(Arc::clone(txn));
	ds.run(request)
		.await
		.unwrap()
		.into_iter()
		.map(|response| response.result.map_err(|e| e.to_string()))
		.collect()
}

/// A save point rolls back to a row the caller's transaction deleted, or away
/// from one it created, after it defined the index. A row the caller created
/// is its own however the save points fall: it changes the row as it likes
/// whether the rollback restored it or created it afresh, and the index serves
/// it once the caller has committed.
#[tokio::test]
async fn a_row_the_callers_save_point_restores_is_still_the_callers_own() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1 RETURN NONE;").await;
	let session = owner();
	let txn = ds.transaction(Write).await.unwrap();
	let step = |sql: &'static str| in_transaction(&ds, &session, &txn, sql);

	step("DEFINE INDEX by_k ON item FIELDS k; CREATE item:2 SET k = 2 RETURN NONE;")
		.await
		.iter()
		.for_each(assert_ok);

	// The row the caller created is deleted, and the rollback brings it back.
	txn.new_save_point().await.unwrap();
	step("DELETE item:2 RETURN NONE;").await.iter().for_each(assert_ok);
	txn.rollback_to_save_point().await.unwrap();
	step("UPDATE item:2 SET k = 3 RETURN NONE;").await.iter().for_each(assert_ok);

	// The row the caller creates is rolled back, and the caller creates it again.
	txn.new_save_point().await.unwrap();
	step("CREATE item:3 SET k = 4 RETURN NONE;").await.iter().for_each(assert_ok);
	txn.rollback_to_save_point().await.unwrap();
	step("CREATE item:3 SET k = 5 RETURN NONE; UPDATE item:3 SET k = 6 RETURN NONE;")
		.await
		.iter()
		.for_each(assert_ok);

	txn.commit().await.unwrap();
	assert_eq!(
		answer(&ds, "SELECT * FROM item WITH INDEX by_k WHERE k >= 0 ORDER BY id;").await,
		answer(&ds, "RETURN [{ id: item:1, k: 1 }, { id: item:2, k: 3 }, { id: item:3, k: 6 }];")
			.await,
	);
}

/// A save point rollback does not hand the rows the build indexed to the
/// caller's transaction: the build wrote their entries, and a change of them
/// is refused after the rollback as it was before.
#[tokio::test]
async fn a_row_the_build_indexed_stays_out_of_reach_across_the_callers_save_points() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1 RETURN NONE;").await;
	let session = owner();
	let txn = ds.transaction(Write).await.unwrap();
	let refused = "Cannot change record `item:1`: index `by_k` was defined by this transaction";

	in_transaction(&ds, &session, &txn, "DEFINE INDEX by_k ON item FIELDS k;")
		.await
		.iter()
		.for_each(assert_ok);
	for _ in 0..2 {
		txn.new_save_point().await.unwrap();
		let answers =
			in_transaction(&ds, &session, &txn, "UPDATE item:1 SET k = 9 RETURN NONE;").await;
		assert_err(&answers[0], refused);
		txn.rollback_to_save_point().await.unwrap();
	}
	txn.cancel().await.unwrap();
	assert_eq!(
		answer(&ds, "SELECT * FROM item;").await,
		answer(&ds, "RETURN [{ id: item:1, k: 1 }];").await,
	);
}

/// A row the caller's snapshot holds and the store no longer does, because
/// another transaction deleted it after the snapshot, is a row no build indexed.
/// Because the caller has not written records of the table, its own snapshot is
/// probed as well and the index is recorded as one the caller cannot read, so
/// its reads go around the empty index and find the snapshot's row alongside
/// any row the caller writes after the definition.
#[tokio::test]
async fn an_index_defined_over_rows_only_the_callers_snapshot_holds_has_no_entry_for_them() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE item SCHEMALESS; CREATE item:1 SET k = 1 RETURN NONE;").await;
	let session = owner();
	let txn = ds.transaction(Write).await.unwrap();
	let step = |sql: &'static str| in_transaction(&ds, &session, &txn, sql);
	let held = answer(&ds, "RETURN [item:1];").await;
	let none = answer(&ds, "RETURN [];").await;

	assert_eq!(step("SELECT VALUE id FROM item ORDER BY id;").await, [Ok(held.clone())]);
	run(&ds, "DELETE item:1;").await;
	assert_eq!(answer(&ds, "SELECT VALUE id FROM item;").await, none);

	step("DEFINE INDEX by_k ON item FIELDS k;").await.iter().for_each(assert_ok);
	assert_eq!(
		step("SELECT VALUE id FROM item WITH NOINDEX WHERE k = 1 ORDER BY id;").await,
		[Ok(held.clone())],
		"a read of the table finds the row the caller's snapshot holds",
	);
	assert_eq!(
		step("SELECT VALUE id FROM item WITH INDEX by_k WHERE k = 1 ORDER BY id;").await,
		[Ok(held)],
		"the caller reads around the index and finds the row its snapshot holds",
	);
	step("CREATE item:2 SET k = 1 RETURN NONE;").await.iter().for_each(assert_ok);
	assert_eq!(
		step("SELECT VALUE id FROM item WITH INDEX by_k WHERE k = 1 ORDER BY id;").await,
		[Ok(answer(&ds, "RETURN [item:1, item:2];").await)],
		"the caller reads around the index and finds both its snapshot's row and the row it wrote",
	);
	txn.cancel().await.unwrap();
}

/// Whether the stored-format ledger entry is committed in `ds`.
async fn stored_format_ledger_committed(ds: &Datastore) -> bool {
	use crate::key::schema::MigrationKey;
	use crate::kvs::version::ledger::RECORD_FORMAT_V1;

	let tx = ds.transaction(Read).await.unwrap();
	let found = tx.exists_key(&MigrationKey::new(RECORD_FORMAT_V1.raw()), None).await.unwrap();
	tx.cancel().await.unwrap();
	found
}

/// An explicit transaction that creates a record in a new table on a fresh store
/// (implicitly defining the table and allocating its table-id batch) does not
/// hold the global stored-format ledger entry in its uncommitted write set, so
/// concurrent table creations or background maintenance task leases committing
/// before `COMMIT` do not cause a transaction conflict.
#[tokio::test]
async fn implicit_table_creation_in_explicit_transaction_commits_after_concurrent_stored_format_writes()
 {
	let ds = Datastore::new("memory").await.unwrap();
	let session = owner();
	ds.execute("DEFINE NAMESPACE test; DEFINE DATABASE test;", &session, None)
		.await
		.unwrap()
		.into_iter()
		.for_each(|r| {
			r.result.unwrap();
		});

	// Caller-owned transaction implicitly defines `slp` and writes `slp:1`
	// before any stored-format entry has committed on `ds`.
	let txn = Arc::new(ds.transaction(Write).await.unwrap());
	in_transaction(&ds, &session, &txn, "CREATE slp:1 SET x = 1;").await.iter().for_each(assert_ok);

	// While `txn` is still open, background index compaction (which acquires a
	// levelled `TaskLease`) and another transaction implicitly defining a second
	// table commit their writes.
	Datastore::index_compaction_slice(
		Arc::clone(&ds),
		std::time::Duration::from_secs(5),
		tokio_util::sync::CancellationToken::new(),
	)
	.await
	.unwrap();
	run(&ds, "CREATE other:1 SET x = 2;").await;

	txn.commit().await.expect("explicit transaction creating a new table must commit cleanly");

	assert_eq!(
		answer(&ds, "SELECT * FROM slp;").await,
		answer(&ds, "RETURN [{ id: slp:1, x: 1 }];").await,
	);
	assert_eq!(
		answer(&ds, "SELECT * FROM other;").await,
		answer(&ds, "RETURN [{ id: other:1, x: 2 }];").await,
	);
	assert!(stored_format_ledger_committed(&ds).await);
}

/// Committing a stored write records the stored-format ledger entry, and a
/// later stored write commits against the recorded entry without rewriting it.
#[tokio::test]
async fn a_committed_stored_write_records_the_stored_format_ledger_entry() {
	let ds = Datastore::new("memory").await.unwrap();
	let session = owner();
	run(&ds, "DEFINE NAMESPACE test; DEFINE DATABASE test;").await;

	let txn = Arc::new(ds.transaction(Write).await.unwrap());
	in_transaction(&ds, &session, &txn, "CREATE slp:1 SET x = 1;").await.iter().for_each(assert_ok);
	txn.commit().await.unwrap();
	assert!(stored_format_ledger_committed(&ds).await);

	let txn = Arc::new(ds.transaction(Write).await.unwrap());
	in_transaction(&ds, &session, &txn, "CREATE slp:2 SET x = 2;").await.iter().for_each(assert_ok);
	txn.commit().await.unwrap();
	assert!(stored_format_ledger_committed(&ds).await);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM slp ORDER BY id;").await,
		answer(&ds, "RETURN [slp:1, slp:2];").await,
	);
}

/// A transaction that is cancelled leaves no data, and one whose own commit
/// fails after the entry committed leaves the entry in place with none of its
/// data; the next stored write commits normally.
#[tokio::test]
async fn a_stored_write_that_does_not_commit_leaves_no_data_without_the_ledger_entry() {
	let ds = Datastore::new("memory").await.unwrap();
	let session = owner();
	run(&ds, "DEFINE NAMESPACE test; DEFINE DATABASE test;").await;

	let txn = Arc::new(ds.transaction(Write).await.unwrap());
	in_transaction(&ds, &session, &txn, "CREATE slp:1 SET x = 1;").await.iter().for_each(assert_ok);
	txn.cancel().await.unwrap();
	let [selected] = <[_; 1]>::try_from(answers(&ds, "SELECT * FROM slp;").await).unwrap();
	assert!(selected.is_err(), "the cancelled transaction left its table behind");

	// A competing commit of the same record lands once the ledger entry has
	// committed and before this transaction's own commit, which then fails.
	let txn = Arc::new(ds.transaction(Write).await.unwrap());
	in_transaction(&ds, &session, &txn, "CREATE slp:1 SET x = 1;").await.iter().for_each(assert_ok);
	let rival = Arc::clone(&ds);
	ds.commit_triggers().set_before_commit_hook(Box::new(move || {
		Box::pin(async move {
			run(&rival, "CREATE slp:1 SET x = 9;").await;
		})
	}));
	assert!(txn.commit().await.is_err(), "the conflicting commit must fail");
	assert!(stored_format_ledger_committed(&ds).await);
	assert_eq!(
		answer(&ds, "SELECT * FROM slp;").await,
		answer(&ds, "RETURN [{ id: slp:1, x: 9 }];").await,
	);

	run(&ds, "CREATE slp:2 SET x = 2;").await;
	assert!(stored_format_ledger_committed(&ds).await);
}

// ------------------------------------------------------------------------------------------------
// A closure value whose body writes
// ------------------------------------------------------------------------------------------------

/// Binds `$slow`, a closure whose body writes a record, then waits an hour. The statements after
/// it hand `$slow` to a builtin through the parameter, so their own text shows no write.
const SLOW_CLOSURE: &str = "LET $slow = |$x| { CREATE doc:1 RETURN NONE; sleep(1h); $x };";

/// The statements handing `$slow` to a builtin, a builtin method or a chain.
const SLOW_CLOSURE_CALLS: &[&str] =
	&["RETURN array::map([0], $slow);", "RETURN [0].map($slow);", "RETURN value::chain(0, $slow);"];

/// A statement handing a closure whose body writes to a builtin through a parameter, dropped
/// part-way, refuses the commit, as one whose text shows the write does.
#[tokio::test]
async fn a_closure_value_that_writes_dropped_part_way_is_not_committed() {
	for call in SLOW_CLOSURE_CALLS {
		let ds = ds().await;
		run(&ds, "DEFINE TABLE doc SCHEMALESS;").await;
		let txn = ds.transaction(Write).await.unwrap();
		let sql = format!("{SLOW_CLOSURE} {call}");
		drop_once_written(&ds, &txn, &sql).await;
		match txn.commit().await {
			Err(e) => assert!(
				e.to_string().contains(REFUSED_COMMIT),
				"{sql:?}: expected {REFUSED_COMMIT:?}, got {e}"
			),
			Ok(()) => {
				panic!("{sql:?}: the commit of the dropped statement's transaction succeeded")
			}
		}
		assert_eq!(
			answer(&ds, "SELECT VALUE id FROM doc;").await,
			answer(&ds, "RETURN [];").await,
			"{sql:?}"
		);
	}
}

/// A statement that hands a builtin a closure whose body writes, through a parameter, and then
/// fails, refuses the commit, as a statement whose text shows the write does: its text alone calls
/// it one that cannot write.
#[tokio::test]
async fn a_closure_value_that_writes_then_fails_is_not_committed() {
	for call in [
		"RETURN array::map([0], $fails);",
		"RETURN [0].map($fails);",
		"RETURN value::chain(0, $fails);",
	] {
		let ds = ds().await;
		run(&ds, "DEFINE TABLE doc SCHEMALESS;").await;
		let sql = format!(
			"LET $fails = |$x| {{ CREATE doc:2 RETURN NONE; THROW 'after the write' }}; {call}"
		);
		let client = client_answers(&ds, &owner(), &sql).await;
		assert_ok(&client[0]);
		assert_err(&client[1], "after the write");
		assert_err(&client[2], REFUSED_COMMIT);
		assert_eq!(
			answer(&ds, "SELECT VALUE id FROM doc;").await,
			answer(&ds, "RETURN [];").await,
			"{sql:?}"
		);
	}
}

/// A COMMIT sent while a statement runs a closure value whose body writes is refused, and nothing
/// the body wrote persists.
#[tokio::test]
async fn a_commit_sent_while_a_closure_value_writes_is_refused() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE doc SCHEMALESS;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let sql = format!("{SLOW_CLOSURE} RETURN array::map([0], $slow);");
	let held = running_for(&ds, &session, &txn, &sql, std::time::Duration::from_millis(300)).await;
	match txn.commit().await {
		Err(e) => assert!(
			e.to_string().contains(COMMIT_WHILE_WRITING),
			"expected {COMMIT_WHILE_WRITING:?}, got {e}"
		),
		Ok(()) => panic!("the commit succeeded while a closure value was writing"),
	}
	drop(held);
	assert_eq!(answer(&ds, "SELECT VALUE id FROM doc;").await, answer(&ds, "RETURN [];").await);
}

/// A closure value whose body writes nothing does not hold the commit back.
#[tokio::test]
async fn a_closure_value_that_reads_does_not_hold_the_commit_back() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE doc SCHEMALESS;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	for answer in ds
		.run(
			QueryRequest::new("CREATE doc:3 RETURN NONE;", &session)
				.with_transaction(Arc::clone(&txn)),
		)
		.await
		.unwrap()
	{
		answer.result.unwrap();
	}
	let reading = running_for(
		&ds,
		&session,
		&txn,
		"LET $reads = |$x| { sleep(1h); $x }; RETURN array::map([0], $reads);",
		std::time::Duration::from_millis(200),
	)
	.await;
	txn.commit().await.unwrap();
	drop(reading);
	assert_eq!(
		answer(&ds, "SELECT VALUE id FROM doc;").await,
		answer(&ds, "RETURN [doc:3];").await
	);
}

// ------------------------------------------------------------------------------------------------
// A request of several statements
// ------------------------------------------------------------------------------------------------

/// A request dropped in a statement that cannot write, after an earlier statement of it wrote,
/// refuses the commit: its caller cannot tell which of its statements ran. A request whose
/// statements cannot write, dropped the same way, leaves the transaction committable.
#[tokio::test]
async fn a_request_dropped_after_its_write_is_not_committed() {
	for (sql, committable) in [
		("CREATE doc:1 RETURN NONE; SLEEP 1h; CREATE doc:2 RETURN NONE;", false),
		("CREATE doc:1 RETURN NONE; SELECT * FROM doc WHERE sleep(1h) = NONE;", false),
		("SELECT * FROM doc; SLEEP 1h;", true),
	] {
		let ds = ds().await;
		run(&ds, "DEFINE TABLE doc SCHEMALESS; DEFINE TABLE keep SCHEMALESS;").await;
		let txn = ds.transaction(Write).await.unwrap();
		let session = owner();
		for answer in ds
			.run(
				QueryRequest::new("CREATE keep:1 RETURN NONE;", &session)
					.with_transaction(Arc::clone(&txn)),
			)
			.await
			.unwrap()
		{
			answer.result.unwrap();
		}
		drop_after(&ds, &txn, sql, std::time::Duration::from_millis(300)).await;
		match (txn.commit().await, committable) {
			(Ok(()), true) => assert_eq!(
				answer(&ds, "SELECT VALUE id FROM keep;").await,
				answer(&ds, "RETURN [keep:1];").await,
				"{sql:?}",
			),
			(Err(e), false) => assert!(
				e.to_string().contains(REFUSED_COMMIT),
				"{sql:?}: expected {REFUSED_COMMIT:?}, got {e}"
			),
			(Ok(()), false) => panic!("{sql:?}: the commit of a dropped request succeeded"),
			(Err(e), true) => panic!("{sql:?}: the commit was refused: {e}"),
		}
		assert_eq!(
			answer(&ds, "SELECT VALUE id FROM doc;").await,
			answer(&ds, "RETURN [];").await,
			"{sql:?}"
		);
	}
}

/// How a test stops a request part-way while still running it to its end.
#[derive(Clone, Copy, Debug)]
enum Stop {
	/// The request's cancel handle is tripped, as a cancelled stream's or a closed connection's is.
	Cancel,
	/// The datastore's query timeout passes.
	QueryTimeout,
}

/// The requests a stop is tested with, and whether the transaction stays committable once the
/// request is stopped 300 ms in, during its `SLEEP` statement or `sleep()` call, each of which the
/// query timeout fails rather than cuts short to an answer. A statement after the stop does not
/// run, so the `CREATE` after a read-only prefix writes nothing and takes no fence.
const STOPPED_REQUESTS: [(&str, bool); 5] = [
	("CREATE doc:1 RETURN NONE; SLEEP 1h;", false),
	("CREATE doc:1 RETURN NONE; RETURN sleep(1h);", false),
	("CREATE doc:1 RETURN NONE; SLEEP 1h; CREATE doc:2 RETURN NONE;", false),
	("SELECT * FROM doc; SLEEP 1h;", true),
	("SELECT * FROM doc; SLEEP 1h; CREATE doc:1 RETURN NONE;", true),
];

/// Runs each of [`STOPPED_REQUESTS`] to its end, stopped by `stop` part-way, then commits.
async fn stopped_requests(stop: Stop) {
	let after = std::time::Duration::from_millis(300);
	for (sql, committable) in STOPPED_REQUESTS {
		let ds = ds().await;
		run(&ds, "DEFINE TABLE doc SCHEMALESS;").await;
		let txn = ds.transaction(Write).await.unwrap();
		let session = owner();
		let mut request = QueryRequest::new(sql, &session).with_transaction(Arc::clone(&txn));
		let trip = match stop {
			Stop::Cancel => {
				let cancel = crate::ctx::CancelHandle::new();
				request = request.with_cancel(cancel.clone());
				Some(tokio::spawn(async move {
					tokio::time::sleep(after).await;
					cancel.trip();
				}))
			}
			Stop::QueryTimeout => {
				ds.set_query_timeout(Some(after));
				None
			}
		};
		tokio::time::timeout(std::time::Duration::from_secs(30), ds.run(request))
			.await
			.unwrap_or_else(|_| panic!("{stop:?} {sql:?}: the request did not stop"))
			.unwrap();
		if let Some(trip) = trip {
			trip.await.unwrap();
		}
		ds.set_query_timeout(None);
		match (txn.commit().await, committable) {
			(Ok(()), true) => {}
			(Err(e), false) => assert!(
				e.to_string().contains(REFUSED_COMMIT),
				"{stop:?} {sql:?}: expected {REFUSED_COMMIT:?}, got {e}"
			),
			(Ok(()), false) => {
				panic!("{stop:?} {sql:?}: the commit of a stopped request succeeded")
			}
			(Err(e), true) => panic!("{stop:?} {sql:?}: the commit was refused: {e}"),
		}
		assert_eq!(
			answer(&ds, "SELECT VALUE id FROM doc;").await,
			answer(&ds, "RETURN [];").await,
			"{stop:?} {sql:?}"
		);
	}
}

/// A request whose cancel handle is tripped while it runs, and which is then run to its end rather
/// than dropped (a cancelled stream whose consumer still reads, a closed connection), refuses the
/// commit once an earlier statement of it wrote, even when the cancel lands in its last statement:
/// its caller is answered with an error for the whole request. A request whose statements before
/// the cancel cannot write leaves the transaction committable, and runs none after it.
#[tokio::test]
async fn a_request_cancelled_after_its_write_is_not_committed() {
	stopped_requests(Stop::Cancel).await;
}

/// A request the query timeout stops part-way, which is run to its end, refuses the commit once an
/// earlier statement of it wrote, as a cancelled one does, and runs no statement after the timeout.
#[tokio::test]
async fn a_request_past_the_query_timeout_after_its_write_is_not_committed() {
	stopped_requests(Stop::QueryTimeout).await;
}

/// A COMMIT sent while a request runs a statement that cannot write, after an earlier statement of
/// it wrote, is refused: the request holds the commit back until its last statement has returned.
#[tokio::test]
async fn a_commit_sent_between_a_requests_statements_is_refused() {
	let ds = ds().await;
	run(&ds, "DEFINE TABLE doc SCHEMALESS;").await;
	let txn = ds.transaction(Write).await.unwrap();
	let session = owner();
	let held = running_for(
		&ds,
		&session,
		&txn,
		"CREATE doc:1 RETURN NONE; SLEEP 1h; CREATE doc:2 RETURN NONE;",
		std::time::Duration::from_millis(300),
	)
	.await;
	match txn.commit().await {
		Err(e) => assert!(
			e.to_string().contains(COMMIT_WHILE_WRITING),
			"expected {COMMIT_WHILE_WRITING:?}, got {e}"
		),
		Ok(()) => panic!("the commit succeeded between the statements of a writing request"),
	}
	drop(held);
	assert_eq!(answer(&ds, "SELECT VALUE id FROM doc;").await, answer(&ds, "RETURN [];").await);
}

// ------------------------------------------------------------------------------------------------
// A draw from a sequence the transaction defined
// ------------------------------------------------------------------------------------------------

/// A statement that draws from a sequence its transaction defined, which writes the sequence's
/// window and state into the transaction, then fails, refuses the commit: the definition and the
/// draw persist with nothing else.
#[tokio::test]
async fn a_draw_from_a_sequence_the_transaction_defined_then_a_failure_is_not_committed() {
	let ds = ds().await;
	let client = client_answers_by_request(
		&ds,
		&owner(),
		&["DEFINE SEQUENCE sq;", "RETURN [sequence::nextval('sq'), <int> 'not a number'];"],
	)
	.await;
	assert_ok(&client[0]);
	assert!(client[1].is_err(), "the draw's statement answered {:?}", client[1]);
	assert_err(&client[2], REFUSED_COMMIT);
	assert_eq!(
		answer(&ds, "object::keys((INFO FOR DB).sequences);").await,
		answer(&ds, "RETURN [];").await,
	);
}

/// A request that draws from a sequence its transaction defined, dropped part-way, refuses the
/// commit; a COMMIT sent while it runs is refused. A draw from a sequence committed before the
/// transaction opened writes nothing into it, so a request that only draws one, dropped the same
/// way, leaves the transaction committable.
#[tokio::test]
async fn a_draw_from_a_sequence_the_transaction_defined_holds_the_commit_back() {
	let session = owner();
	let drawing = "RETURN [sequence::nextval('sq'), sleep(1h)];";
	// Dropped part-way.
	let ds = ds().await;
	let txn = ds.transaction(Write).await.unwrap();
	for answer in ds
		.run(QueryRequest::new("DEFINE SEQUENCE sq;", &session).with_transaction(Arc::clone(&txn)))
		.await
		.unwrap()
	{
		answer.result.unwrap();
	}
	drop_after(&ds, &txn, drawing, std::time::Duration::from_millis(300)).await;
	match txn.commit().await {
		Err(e) => {
			assert!(e.to_string().contains(REFUSED_COMMIT), "expected {REFUSED_COMMIT:?}, got {e}")
		}
		Ok(()) => panic!("the commit of a dropped draw succeeded"),
	}
	// A COMMIT sent while it runs.
	let ds = self::ds().await;
	let txn = ds.transaction(Write).await.unwrap();
	for answer in ds
		.run(QueryRequest::new("DEFINE SEQUENCE sq;", &session).with_transaction(Arc::clone(&txn)))
		.await
		.unwrap()
	{
		answer.result.unwrap();
	}
	let held =
		running_for(&ds, &session, &txn, drawing, std::time::Duration::from_millis(300)).await;
	match txn.commit().await {
		Err(e) => assert!(
			e.to_string().contains(COMMIT_WHILE_WRITING),
			"expected {COMMIT_WHILE_WRITING:?}, got {e}"
		),
		Ok(()) => panic!("the commit succeeded while a draw was running"),
	}
	drop(held);
	// A sequence committed before the transaction opened.
	let ds = self::ds().await;
	run(&ds, "DEFINE SEQUENCE sq;").await;
	let txn = ds.transaction(Write).await.unwrap();
	drop_after(&ds, &txn, drawing, std::time::Duration::from_millis(300)).await;
	txn.commit().await.unwrap();
}

/// Reads in the same block or explicit transaction as a preceding `DEFINE INDEX`
/// see all rows committed before the transaction began.
#[tokio::test]
async fn same_transaction_define_index_read_sees_all_committed_rows() {
	let ds = ds().await;
	run(
		&ds,
		"DEFINE TABLE t;
		 FOR $i IN 0..2000 { CREATE type::record('t', $i) SET n = $i % 10 };",
	)
	.await;

	assert_eq!(
		answer(
			&ds,
			"{ DEFINE INDEX by_n ON t FIELDS n; RETURN count(SELECT * FROM t WHERE n = 5) };"
		)
		.await,
		answer(&ds, "RETURN 200;").await,
	);
	assert_eq!(
		answer(&ds, "RETURN count(SELECT * FROM t WHERE n = 5);").await,
		answer(&ds, "RETURN 200;").await,
	);

	let begin_commit = answers(
		&ds,
		"BEGIN;
		 DEFINE INDEX by_m ON t FIELDS n;
		 SELECT count() FROM t WHERE n = 5 GROUP ALL;
		 COMMIT;",
	)
	.await;
	assert_eq!(begin_commit.len(), 4);
	assert_ok(&begin_commit[0]);
	assert_ok(&begin_commit[1]);
	assert_eq!(begin_commit[2], Ok(answer(&ds, "RETURN [{ count: 200 }];").await));
	assert_ok(&begin_commit[3]);
}
