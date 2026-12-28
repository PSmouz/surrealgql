//! Integration tests for subject-level arbitrary-query capability enforcement
//! on the embedded local engine (`Surreal::new::<Mem>`).

#![cfg(feature = "kv-mem")]
// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths)]

use std::time::Duration;

use futures::StreamExt;
use surrealdb::Surreal;
use surrealdb::engine::local::{Db, Mem};
use surrealdb::method::StreamItem;
use surrealdb::opt::Config;
use surrealdb::opt::auth::{Record, Root};
use surrealdb::opt::capabilities::{ArbitraryQueryTarget, Capabilities};
use surrealdb::types::{Action, NotAllowedError, SurrealValue, Value};

#[derive(Debug, Clone, PartialEq, Eq, SurrealValue)]
struct Person {
	name: String,
}

#[derive(Debug, Clone, SurrealValue)]
struct Credentials {
	email: String,
	pass: String,
}

fn root_credentials() -> Root {
	Root {
		username: "root".to_string(),
		password: "root".to_string(),
	}
}

fn assert_method_not_allowed(err: &surrealdb::Error, expected_method: &str) {
	assert!(err.is_not_allowed(), "expected NotAllowed error, got {err:?}");
	assert_eq!(
		err.not_allowed_details(),
		Some(&NotAllowedError::Method {
			name: expected_method.to_string(),
		}),
		"expected NotAllowedError::Method({expected_method}), got {err:?}",
	);
}

async fn drain_stream_rows(db: &Surreal<Db>, sql: &str) -> surrealdb::Result<Vec<Value>> {
	let mut stream = db.query(sql).stream_items()?;
	let mut rows = Vec::new();
	while let Some(item) = stream.next().await {
		match item? {
			StreamItem::Row {
				value,
				..
			} => rows.push(value),
			StreamItem::StatementEnd {
				result,
				..
			} => result?,
		}
	}
	Ok(rows)
}

async fn assert_all_gated_operations_allowed(db: &Surreal<Db>, tag: &str) {
	db.use_ns("test").await.expect("allowed session should use_ns");
	db.use_db("test").await.expect("allowed session should use_db");

	db.set("tag", tag.to_string()).await.expect("allowed session should set");
	let bound: Option<String> = db
		.query("RETURN $tag")
		.await
		.expect("allowed session should query")
		.take(0)
		.expect("bound value");
	assert_eq!(bound.as_deref(), Some(tag));
	db.unset("tag").await.expect("allowed session should unset");

	let rows = drain_stream_rows(db, "RETURN 42")
		.await
		.expect("allowed session should stream query items");
	assert_eq!(rows, vec![42_i64.into_value()]);

	let upper: String = db
		.run("string::uppercase")
		.args(tag.to_string())
		.await
		.expect("allowed session should run function");
	assert_eq!(upper, tag.to_uppercase());

	// CRUD helpers (compile to SurrealQL and execute through `LocalEngine::query`)
	let created_key = format!("{tag}_created");
	let inserted_key = format!("{tag}_inserted");
	let upserted_key = format!("{tag}_upserted");

	let created: Option<Person> = db
		.create(("person", created_key.as_str()))
		.content(Person {
			name: "Ada".to_string(),
		})
		.await
		.expect("allowed session should create");
	assert_eq!(
		created,
		Some(Person {
			name: "Ada".to_string(),
		})
	);

	let selected: Option<Person> =
		db.select(("person", created_key.as_str())).await.expect("allowed session should select");
	assert_eq!(
		selected,
		Some(Person {
			name: "Ada".to_string(),
		})
	);

	let inserted: Option<Person> = db
		.insert(("person", inserted_key.as_str()))
		.content(Person {
			name: "Grace".to_string(),
		})
		.await
		.expect("allowed session should insert");
	assert_eq!(
		inserted,
		Some(Person {
			name: "Grace".to_string(),
		})
	);

	let updated: Option<Person> = db
		.update(("person", created_key.as_str()))
		.content(Person {
			name: "Ada Lovelace".to_string(),
		})
		.await
		.expect("allowed session should update");
	assert_eq!(
		updated,
		Some(Person {
			name: "Ada Lovelace".to_string(),
		})
	);

	let upserted: Option<Person> = db
		.upsert(("person", upserted_key.as_str()))
		.content(Person {
			name: "Barbara".to_string(),
		})
		.await
		.expect("allowed session should upsert");
	assert_eq!(
		upserted,
		Some(Person {
			name: "Barbara".to_string(),
		})
	);

	for key in [&created_key, &inserted_key, &upserted_key] {
		let deleted: Option<Person> =
			db.delete(("person", key.as_str())).await.expect("allowed session should delete");
		assert!(deleted.is_some());
	}
}

async fn assert_all_gated_operations_denied(db: &Surreal<Db>) {
	assert_method_not_allowed(
		&db.use_ns("test").await.expect_err("denied session must fail use_ns"),
		"use",
	);
	assert_method_not_allowed(
		&db.use_db("test").await.expect_err("denied session must fail use_db"),
		"use",
	);
	assert_method_not_allowed(
		&db.set("tag", "nope").await.expect_err("denied session must fail set"),
		"set",
	);
	assert_method_not_allowed(
		&db.unset("tag").await.expect_err("denied session must fail unset"),
		"unset",
	);
	assert_method_not_allowed(
		&db.query("RETURN 1").await.expect_err("denied session must fail query"),
		"query",
	);
	assert_method_not_allowed(
		&drain_stream_rows(db, "RETURN 1")
			.await
			.expect_err("denied session must fail query_stream"),
		"query",
	);
	assert_method_not_allowed(
		&db.run::<String>("string::uppercase")
			.args("ada")
			.await
			.expect_err("denied session must fail run"),
		"run",
	);

	// CRUD helpers
	assert_method_not_allowed(
		&db.create::<Option<Person>>(("person", "denied"))
			.content(Person {
				name: "Denied".to_string(),
			})
			.await
			.expect_err("denied session must fail create"),
		"query",
	);
	assert_method_not_allowed(
		&db.select::<Vec<Person>>("person").await.expect_err("denied session must fail select"),
		"query",
	);
	assert_method_not_allowed(
		&db.insert::<Option<Person>>(("person", "denied"))
			.content(Person {
				name: "Denied".to_string(),
			})
			.await
			.expect_err("denied session must fail insert"),
		"query",
	);
	assert_method_not_allowed(
		&db.update::<Option<Person>>(("person", "denied"))
			.content(Person {
				name: "Denied".to_string(),
			})
			.await
			.expect_err("denied session must fail update"),
		"query",
	);
	assert_method_not_allowed(
		&db.upsert::<Option<Person>>(("person", "denied"))
			.content(Person {
				name: "Denied".to_string(),
			})
			.await
			.expect_err("denied session must fail upsert"),
		"query",
	);
	assert_method_not_allowed(
		&db.delete::<Option<Person>>(("person", "denied"))
			.await
			.expect_err("denied session must fail delete"),
		"query",
	);
	assert_method_not_allowed(
		&db.select::<Vec<Person>>("person")
			.live()
			.await
			.expect_err("denied session must fail live select"),
		"query",
	);
}

#[tokio::test]
async fn capabilities_none_preserves_embedded_queries_until_explicitly_restricted() {
	let cap = Capabilities::none()
		.with_live_query_notifications(true)
		.with_function_allowed("string::uppercase")
		.expect("valid function target");
	let db = Surreal::new::<Mem>(Config::new().capabilities(cap))
		.await
		.expect("embedded Mem database should open");

	assert_all_gated_operations_allowed(&db, "caps_none").await;

	let mut live = db
		.select::<Vec<Person>>("person")
		.live()
		.await
		.expect("live query under Capabilities::none");
	let _: Option<Person> = db
		.create(("person", "live_check"))
		.content(Person {
			name: "Live".to_string(),
		})
		.await
		.expect("create for live check");
	let note = tokio::time::timeout(Duration::from_secs(5), live.next())
		.await
		.expect("live notification should arrive")
		.expect("stream open")
		.expect("notification ok");
	assert_eq!(note.action, Action::Create);
	drop(live);

	// Explicitly restricting arbitrary query targets from `Capabilities::none()` denies queries.
	for restricted in [
		Capabilities::none().with_no_arbitrary_query_targets_allowed(),
		Capabilities::none().with_all_arbitrary_query_targets_denied(),
	] {
		let locked_db = Surreal::new::<Mem>(Config::new().capabilities(restricted))
			.await
			.expect("locked-down Mem database should open");
		assert_all_gated_operations_denied(&locked_db).await;
	}
}

const SCHEMA_SURQL: &str = "
	DEFINE NAMESPACE test;
	USE NS test;
	DEFINE DATABASE test;
	USE DB test;
	DEFINE TABLE person SCHEMALESS PERMISSIONS FULL;
	DEFINE TABLE account_user SCHEMALESS PERMISSIONS NONE;
	DEFINE ACCESS account ON DATABASE TYPE RECORD
		SIGNUP (CREATE account_user SET email = $email, pass = $pass)
		SIGNIN (SELECT * FROM account_user WHERE email = $email AND pass = $pass)
		DURATION FOR SESSION 1h;
";

#[tokio::test]
async fn guest_record_and_system_sessions_respect_arbitrary_query_allow_and_deny_lists() {
	// Scenario 1: Only `System` allowed (`Guest` and `Record` denied).
	{
		let cap =
			Capabilities::all().with_arbitrary_query_target_allowed(ArbitraryQueryTarget::System);
		let guest = Surreal::new::<Mem>(Config::new().user(root_credentials()).capabilities(cap))
			.await
			.expect("Mem db should open");

		let system = guest.clone();
		system.signin(root_credentials()).await.expect("root signin should succeed");
		system
			.query(SCHEMA_SURQL)
			.await
			.expect("system schema setup")
			.check()
			.expect("operation should succeed");

		let record = guest.clone();
		record
			.signup(Record {
				namespace: "test".to_string(),
				database: "test".to_string(),
				access: "account".to_string(),
				params: Credentials {
					email: "ada@example.com".to_string(),
					pass: "secret".to_string(),
				},
			})
			.await
			.expect("record signup should remain available when record queries are denied");

		let record_signin = guest.clone();
		record_signin
			.signin(Record {
				namespace: "test".to_string(),
				database: "test".to_string(),
				access: "account".to_string(),
				params: Credentials {
					email: "ada@example.com".to_string(),
					pass: "secret".to_string(),
				},
			})
			.await
			.expect("record signin should remain available when record queries are denied");

		assert_all_gated_operations_denied(&guest).await;
		assert_all_gated_operations_denied(&record).await;
		assert_all_gated_operations_denied(&record_signin).await;
		assert_all_gated_operations_allowed(&system, "sys_only").await;
	}

	// Scenario 2: All allowed except `Record` denied (`Guest` and `System` allowed).
	{
		let cap =
			Capabilities::all().with_arbitrary_query_target_denied(ArbitraryQueryTarget::Record);
		let guest = Surreal::new::<Mem>(Config::new().user(root_credentials()).capabilities(cap))
			.await
			.expect("Mem db should open");

		let system = guest.clone();
		system.signin(root_credentials()).await.expect("root signin should succeed");
		system
			.query(SCHEMA_SURQL)
			.await
			.expect("system schema setup")
			.check()
			.expect("operation should succeed");

		let record = guest.clone();
		record
			.signup(Record {
				namespace: "test".to_string(),
				database: "test".to_string(),
				access: "account".to_string(),
				params: Credentials {
					email: "grace@example.com".to_string(),
					pass: "secret".to_string(),
				},
			})
			.await
			.expect("record signup should succeed");

		assert_all_gated_operations_allowed(&guest, "guest_allowed").await;
		assert_all_gated_operations_denied(&record).await;
		assert_all_gated_operations_allowed(&system, "sys_allowed").await;
	}

	// Scenario 3: `Record` + `System` allowed, `Guest` denied -> `Guest` denied, `Record` and
	// `System` allowed.
	{
		let cap = Capabilities::all()
			.with_arbitrary_query_targets_allowed(&[
				ArbitraryQueryTarget::Guest,
				ArbitraryQueryTarget::Record,
				ArbitraryQueryTarget::System,
			])
			.with_arbitrary_query_targets_denied(&[ArbitraryQueryTarget::Guest]);
		let guest = Surreal::new::<Mem>(Config::new().user(root_credentials()).capabilities(cap))
			.await
			.expect("Mem db should open");

		let system = guest.clone();
		system.signin(root_credentials()).await.expect("root signin should succeed");
		system
			.query(SCHEMA_SURQL)
			.await
			.expect("system schema setup")
			.check()
			.expect("operation should succeed");

		let record = guest.clone();
		record
			.signup(Record {
				namespace: "test".to_string(),
				database: "test".to_string(),
				access: "account".to_string(),
				params: Credentials {
					email: "barbara@example.com".to_string(),
					pass: "secret".to_string(),
				},
			})
			.await
			.expect("record signup should succeed");

		assert_all_gated_operations_denied(&guest).await;
		assert_all_gated_operations_allowed(&record, "rec_allowed").await;
		assert_all_gated_operations_allowed(&system, "sys_also_allowed").await;
	}

	// Scenario 4: `Guest` + `Record` allowed, `System` denied (both by omission from allowlist
	// and when explicitly denied). With auth disabled initially, `Guest` bootstraps schema and
	// root user, then `System` signin succeeds while `System` queries are denied.
	{
		let cap = Capabilities::all()
			.with_arbitrary_query_targets_allowed(&[
				ArbitraryQueryTarget::Guest,
				ArbitraryQueryTarget::Record,
			])
			.with_arbitrary_query_target_denied(ArbitraryQueryTarget::System);
		let guest =
			Surreal::new::<Mem>(Config::new().capabilities(cap)).await.expect("Mem db should open");

		guest
			.query(format!("{SCHEMA_SURQL}\nDEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER;"))
			.await
			.expect("guest schema setup when auth disabled")
			.check()
			.expect("operation should succeed");

		let system = guest.clone();
		system
			.signin(root_credentials())
			.await
			.expect("root signin should remain available when system queries are denied");

		let record = guest.clone();
		record
			.signup(Record {
				namespace: "test".to_string(),
				database: "test".to_string(),
				access: "account".to_string(),
				params: Credentials {
					email: "margaret@example.com".to_string(),
					pass: "secret".to_string(),
				},
			})
			.await
			.expect("record signup should succeed");

		assert_all_gated_operations_allowed(&guest, "guest_ok").await;
		assert_all_gated_operations_allowed(&record, "rec_ok").await;
		assert_all_gated_operations_denied(&system).await;
	}
}

#[tokio::test]
async fn live_query_kill_respects_session_arbitrary_query_capability() {
	let cap = Capabilities::all().with_arbitrary_query_target_denied(ArbitraryQueryTarget::Guest);
	let admin = Surreal::new::<Mem>(Config::new().user(root_credentials()).capabilities(cap))
		.await
		.expect("Mem db should open");
	admin.signin(root_credentials()).await.expect("admin signin");
	admin.use_ns("test").use_db("test").await.expect("admin ns/db");
	admin
		.query("DEFINE TABLE person SCHEMALESS PERMISSIONS FULL;")
		.await
		.expect("define table")
		.check()
		.expect("operation should succeed");

	// 1. A denied `Guest` session cannot kill an active live subscription.
	let guest = admin.clone();
	guest.invalidate().await.expect("invalidate to guest should succeed");

	let allowed_sub = admin.clone();
	let mut stream = allowed_sub.select::<Vec<Person>>("person").live().await.expect("live select");
	let _: Option<Person> = admin
		.create(("person", "one"))
		.content(Person {
			name: "One".to_string(),
		})
		.await
		.expect("operation should succeed");
	let first_note = tokio::time::timeout(Duration::from_secs(5), stream.next())
		.await
		.expect("live notification")
		.expect("stream item")
		.expect("notification ok");
	let live_id = first_note.query_id;

	let err = guest
		.query("KILL $id")
		.bind(("id", live_id))
		.await
		.expect_err("denied guest must not kill live query");
	assert_method_not_allowed(&err, "query");

	// Subscription remains active after the denied kill attempt.
	let _: Option<Person> = admin
		.create(("person", "two"))
		.content(Person {
			name: "Two".to_string(),
		})
		.await
		.expect("operation should succeed");
	let second_note = tokio::time::timeout(Duration::from_secs(5), stream.next())
		.await
		.expect("second live notification")
		.expect("stream item")
		.expect("notification ok");
	assert_eq!(second_note.query_id, live_id);

	// 2. Dropping the live stream on the allowed `System` session kills the subscription via
	//    `LocalEngine::kill`, so a subsequent `KILL` fails.
	drop(stream);
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let res = admin
				.query("KILL $id")
				.bind(("id", live_id))
				.await
				.expect("operation should succeed")
				.check();
			if res.is_err() {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("allowed Stream::drop should kill the live subscription in the datastore");
}
