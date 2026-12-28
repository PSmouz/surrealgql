use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use surrealdb_core::dbs::Session;
#[allow(unused_imports)]
use surrealdb_core::kvs::Datastore;
use surrealdb_rpc::capabilities::Capabilities;

async fn new_ds_with_timeout(
	query: Option<Duration>,
	transaction: Option<Duration>,
) -> Arc<Datastore> {
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.with_query_timeout(query)
		.with_transaction_timeout(transaction)
		.build_with_path("memory")
		.await
		.expect("success");
	ds.execute("DEFINE NS `test`", &Session::owner(), None).await.expect("success");
	let sess = Session::owner().with_ns("test");
	ds.execute("DEFINE DB `test`", &sess, None).await.expect("success");
	ds
}

#[tokio::test]
async fn query_timeout() -> Result<()> {
	let sql = "
		FOR $i in 0..1000000000{
			FOR $i in 0..1000000000{
				FOR $i in 0..1000000000{
				}
			}
		}
	";
	let ds = new_ds_with_timeout(Some(Duration::from_millis(500)), None).await;
	let session = Session::owner();
	let before = Instant::now();
	let mut res = ds.execute(sql, &session, None).await.unwrap();
	if before.elapsed() > Duration::from_millis(7050) {
		panic!("Query did not properly timeout");
	}
	res.pop().unwrap().result.unwrap_err();

	Ok(())
}

#[tokio::test]
async fn transaction_timeout() -> Result<()> {
	let ds = new_ds_with_timeout(None, Some(Duration::from_millis(500))).await;
	let session = Session::owner().with_ns("test").with_db("test");

	let before = Instant::now();
	let mut res = ds.execute("SLEEP 10s", &session, None).await.unwrap();
	let elapsed = before.elapsed();
	assert!(
		elapsed < Duration::from_secs(5),
		"Transaction timeout was not enforced, took {elapsed:?}"
	);

	let result = res.pop().unwrap().result;
	let err = result.unwrap_err().to_string();
	assert!(err.contains("exceeded the timeout"), "Expected transaction timeout error, got: {err}");

	Ok(())
}

#[tokio::test]
async fn transaction_timeout_begin_commit() -> Result<()> {
	let ds = new_ds_with_timeout(None, Some(Duration::from_millis(500))).await;
	let session = Session::owner().with_ns("test").with_db("test");

	let before = Instant::now();
	let res = ds
		.execute("BEGIN; CREATE person:1 SET name = 'a'; SLEEP 10s; COMMIT;", &session, None)
		.await
		.unwrap();
	let elapsed = before.elapsed();
	assert!(
		elapsed < Duration::from_secs(5),
		"Transaction timeout was not enforced in BEGIN block, took {elapsed:?}"
	);

	let has_timeout_err = res.iter().any(|r| {
		r.result.as_ref().is_err_and(|e| {
			e.to_string().contains("exceeded the timeout") || e.to_string().contains("timed out")
		})
	});
	assert!(has_timeout_err, "Expected transaction timeout error in BEGIN block results: {res:?}");

	Ok(())
}

#[tokio::test]
async fn alter_system_query_timeout_applies_to_rest_of_request() -> Result<()> {
	let ds = new_ds_with_timeout(None, None).await;
	let session = Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE TABLE person;", &session, None).await?;

	let res = ds
		.execute(
			"ALTER SYSTEM QUERY_TIMEOUT 1ms; CREATE |person:100000| RETURN NONE;",
			&session,
			None,
		)
		.await?;
	assert_eq!(res.len(), 2);
	assert_eq!(res[0].result, Ok(surrealdb_types::Value::None));
	let err = res[1].result.as_ref().expect_err("CREATE must time out").to_string();
	assert_eq!(err, "The query was not executed because it exceeded the timeout: 1ms");

	// Reset the timeout and verify that the timed-out CREATE rolled back cleanly.
	let check = ds
		.execute("ALTER SYSTEM DROP QUERY_TIMEOUT; SELECT * FROM person;", &session, None)
		.await?;
	assert_eq!(check[0].result, Ok(surrealdb_types::Value::None));
	assert_eq!(check[1].result, Ok(surrealdb_types::Value::Array(surrealdb_types::Array::new())));

	Ok(())
}

#[tokio::test]
async fn alter_system_query_timeout_applies_inside_block_and_sleep() -> Result<()> {
	// 1. Intra-statement block with heavy loop (`CREATE |person:100000|`).
	{
		let ds = new_ds_with_timeout(None, None).await;
		let session = Session::owner().with_ns("test").with_db("test");
		let res = ds
			.execute(
				"RETURN { ALTER SYSTEM QUERY_TIMEOUT 1ms; CREATE |person:100000| RETURN NONE; };",
				&session,
				None,
			)
			.await?;
		let err = res[0].result.as_ref().expect_err("block must time out").to_string();
		assert_eq!(err, "The query was not executed because it exceeded the timeout: 1ms");
	}

	// 2. Intra-statement block with `SLEEP` statement: statements after `SLEEP`
	// must NOT execute.
	{
		let ds = new_ds_with_timeout(None, None).await;
		let session = Session::owner().with_ns("test").with_db("test");
		ds.execute("DEFINE TABLE person;", &session, None).await?;
		let before = Instant::now();
		let res = ds
			.execute(
				"RETURN { ALTER SYSTEM QUERY_TIMEOUT 20ms; SLEEP 5s; CREATE person:after_sleep; };",
				&session,
				None,
			)
			.await?;
		assert!(before.elapsed() < Duration::from_secs(2));
		let err = res[0].result.as_ref().expect_err("SLEEP block must time out").to_string();
		assert_eq!(err, "The query was not executed because it exceeded the timeout: 20ms");

		let check = ds
			.execute("ALTER SYSTEM DROP QUERY_TIMEOUT; SELECT * FROM person;", &session, None)
			.await?;
		assert_eq!(
			check[1].result,
			Ok(surrealdb_types::Value::Array(surrealdb_types::Array::new()))
		);
	}

	// 3. Intra-statement block with `sleep()` builtin function.
	{
		let ds = new_ds_with_timeout(None, None).await;
		let session = Session::owner().with_ns("test").with_db("test");
		ds.execute("DEFINE TABLE person;", &session, None).await?;
		let before = Instant::now();
		let res = ds
			.execute(
				"RETURN { ALTER SYSTEM QUERY_TIMEOUT 20ms; sleep(5s); CREATE person:after_fn; };",
				&session,
				None,
			)
			.await?;
		assert!(before.elapsed() < Duration::from_secs(2));
		let err = res[0].result.as_ref().expect_err("sleep() block must time out").to_string();
		assert_eq!(err, "The query was not executed because it exceeded the timeout: 20ms");

		let check = ds
			.execute("ALTER SYSTEM DROP QUERY_TIMEOUT; SELECT * FROM person;", &session, None)
			.await?;
		assert_eq!(
			check[1].result,
			Ok(surrealdb_types::Value::Array(surrealdb_types::Array::new()))
		);
	}

	Ok(())
}

#[tokio::test]
async fn alter_system_drop_and_extend_query_timeout_in_running_request() -> Result<()> {
	// Clearing an active 30ms query timeout allows subsequent `SLEEP 120ms` in
	// the same request (both top-level and inside a block) to succeed.
	let ds = new_ds_with_timeout(Some(Duration::from_millis(30)), None).await;
	let session = Session::owner().with_ns("test").with_db("test");
	let res = ds
		.execute("ALTER SYSTEM DROP QUERY_TIMEOUT; SLEEP 120ms; RETURN 'ok';", &session, None)
		.await?;
	assert_eq!(res.len(), 3);
	assert_eq!(res[0].result, Ok(surrealdb_types::Value::None));
	assert_eq!(res[1].result, Ok(surrealdb_types::Value::None));
	assert_eq!(res[2].result, Ok(surrealdb_types::Value::String("ok".to_owned())));

	// Extending a tight 30ms query timeout to 5s inside a block also applies
	// immediately to the rest of the block and request.
	let ds = new_ds_with_timeout(Some(Duration::from_millis(30)), None).await;
	let res = ds
		.execute(
			"RETURN { ALTER SYSTEM QUERY_TIMEOUT 5s; SLEEP 120ms; RETURN 'extended'; };",
			&session,
			None,
		)
		.await?;
	assert_eq!(res.len(), 1);
	assert_eq!(res[0].result, Ok(surrealdb_types::Value::String("extended".to_owned())));

	Ok(())
}

#[tokio::test]
async fn alter_system_query_timeout_in_begin_commit_rolls_back_and_preserves_stmt_timeout()
-> Result<()> {
	let ds = new_ds_with_timeout(None, None).await;
	let session = Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE TABLE person;", &session, None).await?;

	let res = ds
		.execute(
			"BEGIN; CREATE person:1 SET name = 'alice'; ALTER SYSTEM QUERY_TIMEOUT 1ms; CREATE |person:100000| RETURN NONE; COMMIT;",
			&session,
			None,
		)
		.await?;
	let has_timeout = res.iter().any(|r| {
		r.result.as_ref().is_err_and(|e| e.to_string().contains("exceeded the timeout: 1ms"))
	});
	assert!(has_timeout, "expected 1ms query timeout inside BEGIN..COMMIT, got: {res:?}");

	// Dropping `QUERY_TIMEOUT` must NOT erase an explicit per-statement `TIMEOUT`
	// clause, and `person:1` from the aborted transaction must have rolled back.
	let check = ds
		.execute(
			"ALTER SYSTEM DROP QUERY_TIMEOUT; SELECT * FROM person; CREATE person:2 TIMEOUT 0s;",
			&session,
			None,
		)
		.await?;
	assert_eq!(check[0].result, Ok(surrealdb_types::Value::None));
	assert_eq!(check[1].result, Ok(surrealdb_types::Value::Array(surrealdb_types::Array::new())));
	let stmt_err =
		check[2].result.as_ref().expect_err("per-statement TIMEOUT 0s must still fail").to_string();
	assert_eq!(stmt_err, "The query was not executed because it exceeded the timeout: 0ns");

	Ok(())
}

#[tokio::test]
async fn alter_system_query_timeout_does_not_retroactively_abort_unrelated_inflight_request()
-> Result<()> {
	let ds = new_ds_with_timeout(None, None).await;
	let session = Session::owner().with_ns("test").with_db("test");

	let ds_inflight = Arc::clone(&ds);
	let session_inflight = session.clone();
	let inflight = tokio::spawn(async move {
		ds_inflight.execute("SLEEP 150ms; RETURN 'finished';", &session_inflight, None).await
	});

	// Give the first request time to start with `QUERY_TIMEOUT = NONE`, then
	// tighten the global `QUERY_TIMEOUT` in a second request.
	tokio::time::sleep(Duration::from_millis(20)).await;
	ds.execute("ALTER SYSTEM QUERY_TIMEOUT 20ms;", &session, None).await?;

	let inflight_res = inflight.await??;
	assert_eq!(inflight_res[1].result, Ok(surrealdb_types::Value::String("finished".to_owned())));

	// A new request started afterwards observes the 20ms timeout.
	let next_res = ds.execute("SLEEP 5s;", &session, None).await?;
	let err =
		next_res[0].result.as_ref().expect_err("subsequent request must time out").to_string();
	assert_eq!(err, "The query was not executed because it exceeded the timeout: 20ms");

	Ok(())
}

#[cfg(feature = "api")]
#[tokio::test]
async fn api_timeout_sleep_preserves_elapsed_error_while_query_timeout_produces_query_timedout()
-> Result<()> {
	let ds = new_ds_with_timeout(None, None).await;
	let session = Session::owner().with_ns("test").with_db("test");

	ds.execute(
		"DEFINE API '/sleep_short' FOR get MIDDLEWARE api::timeout(10ms) THEN { SLEEP 100ms; { status: 200 } }; \
		 DEFINE API '/sleep_long_api' FOR get MIDDLEWARE api::timeout(5s) THEN { SLEEP 5s; { status: 200 } };",
		&session,
		None,
	)
	.await?;

	// 1. `api::timeout(10ms)` cutting `SLEEP 100ms` short preserves the `deadline has elapsed` API
	//    response body.
	let api_res = ds.execute("RETURN api::invoke('/sleep_short').body;", &session, None).await?;
	assert_eq!(
		api_res[0].result,
		Ok(surrealdb_types::Value::String("deadline has elapsed".to_owned()))
	);

	// 2. When `ALTER SYSTEM QUERY_TIMEOUT` sets a tighter request-level query timeout in the same
	//    request, `QUERY_TIMEOUT` aborts the statement with `QueryTimedout`.
	let qt_res = ds
		.execute(
			"ALTER SYSTEM QUERY_TIMEOUT 20ms; RETURN api::invoke('/sleep_long_api').body;",
			&session,
			None,
		)
		.await?;
	let err = qt_res[1]
		.result
		.as_ref()
		.expect_err("request QUERY_TIMEOUT must abort the statement")
		.to_string();
	assert_eq!(err, "The query was not executed because it exceeded the timeout: 20ms");

	Ok(())
}
