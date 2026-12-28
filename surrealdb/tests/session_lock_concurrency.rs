//! End-to-end SDK integration tests verifying that an in-flight `query` or `run` on an embedded
//! `Surreal::<Db>` connection does not hold `SessionState` read locks across
//! execution and therefore does not block concurrent `use_ns`/`use_db`,
//! `signin`/`invalidate`, or `set`/`unset` on the same session.

#![cfg(feature = "kv-mem")]
#![allow(clippy::absolute_paths)]

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use surrealdb::Surreal;
use surrealdb::engine::local::{Db, Mem};
use surrealdb::opt::Config;
use surrealdb::opt::auth::Root;
use surrealdb::types::{SurrealValue, Value};
use tokio::time::timeout;

#[derive(Debug, Clone, SurrealValue)]
struct Marker {
	phase: String,
}

fn root_credentials() -> Root {
	Root {
		username: "root".to_string(),
		password: "root".to_string(),
	}
}

#[tokio::test]
async fn local_query_does_not_block_concurrent_use_or_auth_mutations() {
	let db: Arc<Surreal<Db>> =
		Arc::new(Surreal::new::<Mem>(Config::new().user(root_credentials())).await.unwrap());
	db.signin(root_credentials()).await.unwrap();
	db.use_ns("initial_ns").use_db("initial_db").await.unwrap();
	db.query("DEFINE TABLE marker SCHEMALESS;").await.unwrap().check().unwrap();

	// Watch `marker` on a cloned session so `invalidate` on `db` does not tear
	// down the entry barrier subscription.
	let observer = (*db).clone();
	let mut live = observer.select::<Vec<Marker>>("marker").live().await.unwrap();

	let query_db = Arc::clone(&db);
	let query_task = tokio::spawn(async move {
		query_db
			.query(
				"CREATE marker:started SET phase = 'query'; \
				 LET $_ = sleep(400ms); \
				 RETURN session::ns();",
			)
			.await
	});

	// Wait until `CREATE marker:started` has committed inside `LocalEngine::query`.
	timeout(Duration::from_secs(5), live.next())
		.await
		.expect("query should enter LocalEngine::query and emit marker notification")
		.expect("live stream open")
		.expect("notification ok");

	// Concurrent session writers on the same `Surreal` handle (same `session_id`)
	// must complete promptly without waiting for `sleep(400ms)` to finish.
	timeout(Duration::from_millis(250), async {
		db.use_ns("switched_ns")
			.use_db("switched_db")
			.await
			.expect("use_ns/use_db must not block on in-flight query");
		db.invalidate().await.expect("invalidate must not block on in-flight query");
		db.signin(root_credentials()).await.expect("signin must not block on in-flight query");
		db.use_ns("final_ns")
			.use_db("initial_db")
			.await
			.expect("post-signin use_ns/use_db must succeed promptly");
	})
	.await
	.expect("concurrent use_ns/invalidate/signin blocked on in-flight query");

	assert!(!query_task.is_finished(), "mutations must finish while query is still sleeping");

	// The in-flight query finishes against its cloned `Session` snapshot (`initial_ns`),
	// while subsequent queries on `db` observe `final_ns`.
	let mut query_res = query_task.await.unwrap().unwrap().check().unwrap();
	let query_ns: Option<String> = query_res.take(2).unwrap();
	assert_eq!(query_ns.as_deref(), Some("initial_ns"));

	let current_ns: Option<String> =
		db.query("RETURN session::ns()").await.unwrap().take(0).unwrap();
	assert_eq!(current_ns.as_deref(), Some("final_ns"));
}

#[tokio::test]
async fn local_run_does_not_block_concurrent_set_unset_or_use() {
	let db: Arc<Surreal<Db>> = Arc::new(Surreal::new::<Mem>(()).await.unwrap());
	db.use_ns("test").use_db("test").await.unwrap();
	db.query(
		"DEFINE FUNCTION fn::slow_echo() { \
		     sleep(400ms); \
		     RETURN $x; \
		 };",
	)
	.await
	.unwrap()
	.check()
	.unwrap();

	db.set("x", 1_i64).await.unwrap();

	let run_db = Arc::clone(&db);
	let run_task = tokio::spawn(async move { run_db.run::<Value>("fn::slow_echo").await });

	// Let `run_task` snapshot `state.vars` (`$x = 1`) and suspend inside `sleep(400ms)`.
	tokio::time::sleep(Duration::from_millis(30)).await;

	timeout(Duration::from_millis(250), async {
		db.set("x", 2_i64).await.expect("set must not block on in-flight run");
		db.unset("x").await.expect("unset must not block on in-flight run");
		db.set("x", 3_i64).await.expect("second set must not block on in-flight run");
		db.use_ns("after_run").await.expect("use_ns must not block on in-flight run");
	})
	.await
	.expect("concurrent set/unset/use_ns blocked on in-flight run");

	assert!(!run_task.is_finished(), "mutations must finish while run is still sleeping");

	// `run` returning `1` proves it entered `LocalEngine::run` before `set("x", 2)` ran,
	// while the session now holds `$x = 3`.
	let run_val = run_task.await.unwrap().unwrap();
	assert_eq!(run_val, Value::from_t(1_i64));

	let current_x: Option<i64> = db.query("RETURN $x").await.unwrap().take(0).unwrap();
	assert_eq!(current_x, Some(3));
}
