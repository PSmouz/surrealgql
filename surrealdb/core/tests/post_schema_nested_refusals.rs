#![recursion_limit = "256"]
#![cfg(feature = "kv-mem")]
#![allow(clippy::unwrap_used)]
//! Tests for nested scopes (`IF`, `FOR`, inner `LET` bindings) after a schema statement
//! inside a block:
//! - Static `LET` refusals (`LET` written as an expression such as `IF $d THEN (LET $x = 1) ELSE 3
//!   END`, or `LET` of a protected parameter) are rejected upfront from the lowered query text
//!   regardless of whether outer or inner branches are taken.
//! - Valid block arms holding `LET` statements (`IF $d THEN { LET $x = 2; ... }`) inside nested
//!   parameter-shadowed blocks after `DEFINE TABLE` execute and resolve local bindings properly.
//! - Deferred statement/catalog refusals (`RaiseKind::Refused`, such as whole-table `FOR UPDATE`,
//!   and unindexed `@@` predicates) inside nested parameter-shadowed scopes after `DEFINE TABLE`
//!   raise only when the branch is actually reached at runtime.

use std::sync::Arc;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_types::{ToSql, Value};

const LET_IN_EXPR_FRAGMENT: &str = "LET statements can only appear at the top level";

async fn new_ds() -> (Arc<Datastore>, Session) {
	let ds =
		Datastore::builder().without_maintenance_tasks().build_with_path("memory").await.unwrap();
	let session = Session::owner().with_ns("test").with_db("test");
	for res in
		ds.execute("DEFINE NAMESPACE test; DEFINE DATABASE test;", &session, None).await.unwrap()
	{
		res.result.unwrap();
	}
	(ds, session)
}

async fn exec_last(ds: &Datastore, session: &Session, sql: &str) -> Result<Value, String> {
	let mut responses = ds.execute(sql, session, None).await.unwrap();
	responses.pop().unwrap().result.map_err(|err| err.message().to_owned())
}

#[tokio::test]
async fn static_let_in_expression_is_refused_upfront_in_nested_post_schema_scopes() {
	for (c, d) in [(false, false), (false, true), (true, false), (true, true)] {
		let (ds, session) = new_ds().await;
		let sql = format!(
			"LET $c = {c};
			 LET $d = {d};
			 {{
			     DEFINE TABLE t;
			     IF $c {{
			         LET $local = 1;
			         RETURN IF $d THEN (LET $x = 1) ELSE 3 END;
			     }}
			 }};"
		);
		let err =
			exec_last(&ds, &session, &sql).await.expect_err("must reject invalid LET upfront");
		assert!(err.contains(LET_IN_EXPR_FRAGMENT), "c={c}, d={d}, got: {err}");

		// Because the block is rejected at plan time, `DEFINE TABLE t` must not have committed.
		let info = exec_last(&ds, &session, "INFO FOR DB;").await.unwrap().to_sql();
		assert!(
			info.contains("tables: {  }"),
			"expected no tables defined when block planning is refused, got: {info}"
		);
	}

	// Empty `FOR` loop with parameter shadowing after `DEFINE TABLE` also refuses upfront.
	let (ds, session) = new_ds().await;
	let for_err = exec_last(
		&ds,
		&session,
		"LET $items = [];
		 LET $d = false;
		 {
		     DEFINE TABLE t;
		     FOR $item IN $items {
		         LET $local = $item;
		         RETURN IF $d THEN (LET $x = 1) ELSE 3 END;
		     };
		     RETURN 5;
		 };",
	)
	.await
	.expect_err("must reject invalid LET in empty loop upfront");
	assert!(for_err.contains(LET_IN_EXPR_FRAGMENT), "got: {for_err}");

	// Protected parameter `LET $auth` inside nested `IF` + `LET $local` after `DEFINE TABLE`.
	let protected_err = exec_last(
		&ds,
		&session,
		"LET $c = false;
		 {
		     DEFINE TABLE t;
		     IF $c {
		         LET $local = 1;
		         LET $auth = $local;
		     };
		     RETURN 5;
		 };",
	)
	.await
	.expect_err("must reject protected LET upfront");
	assert!(protected_err.contains("protected variable"), "got: {protected_err}");
}

#[tokio::test]
async fn valid_block_let_in_nested_post_schema_scope_evaluates_with_shadowed_locals() {
	for (c, d, expected) in [(false, false, "NONE"), (true, false, "3"), (true, true, "12")] {
		let (ds, session) = new_ds().await;
		let sql = format!(
			"LET $c = {c};
			 LET $d = {d};
			 {{
			     DEFINE TABLE t;
			     IF $c {{
			         LET $local = 10;
			         RETURN IF $d THEN {{ LET $x = 2; RETURN $local + $x; }} ELSE 3 END;
			     }}
			 }};"
		);
		let got = exec_last(&ds, &session, &sql).await.unwrap().to_sql();
		assert_eq!(got, expected, "c={c}, d={d}");
	}
}

#[tokio::test]
async fn deferred_refusal_in_nested_post_schema_scope_raises_only_when_reached() {
	// 1. Statement-level IR `RaiseKind::Refused` (`SELECT count() FROM t GROUP ALL FOR UPDATE`)
	//    inside nested `IF $c { LET $local = 7; IF $d { ... } ELSE { ... } }` after `DEFINE TABLE`:
	{
		let (ds, session) = new_ds().await;
		let outer_skipped = exec_last(
			&ds,
			&session,
			"LET $c = false;
			 LET $d = true;
			 {
			     DEFINE TABLE t;
			     IF $c {
			         LET $local = 7;
			         IF $d {
			             RETURN (SELECT count() FROM t GROUP ALL FOR UPDATE);
			         } ELSE {
			             RETURN $local;
			         }
			     }
			 };",
		)
		.await
		.unwrap()
		.to_sql();
		assert_eq!(outer_skipped, "NONE");
		let info = exec_last(&ds, &session, "INFO FOR DB;").await.unwrap().to_sql();
		assert!(info.contains("t:"), "expected `DEFINE TABLE t` to commit, got: {info}");

		let inner_skipped = exec_last(
			&ds,
			&session,
			"LET $c = true;
			 LET $d = false;
			 {
			     DEFINE TABLE t2;
			     IF $c {
			         LET $local = 7;
			         IF $d {
			             RETURN (SELECT count() FROM t2 GROUP ALL FOR UPDATE);
			         } ELSE {
			             RETURN $local;
			         }
			     }
			 };",
		)
		.await
		.unwrap()
		.to_sql();
		assert_eq!(inner_skipped, "7");

		let reached_err = exec_last(
			&ds,
			&session,
			"LET $c = true;
			 LET $d = true;
			 {
			     DEFINE TABLE t3;
			     IF $c {
			         LET $local = 7;
			         IF $d {
			             RETURN (SELECT count() FROM t3 GROUP ALL FOR UPDATE);
			         } ELSE {
			             RETURN $local;
			         }
			     }
			 };",
		)
		.await
		.expect_err("reaching grouped FOR UPDATE must raise its refusal");
		assert!(reached_err.contains("FOR UPDATE"), "unexpected error: {reached_err}");
	}

	// 2. Catalog-dependent `NoIndexFoundForMatch` (`@@` without a full-text index) inside nested
	//    `IF` and `FOR` with local `LET` parameter shadowing after `DEFINE TABLE`:
	{
		let (ds, session) = new_ds().await;
		let outer_skipped = exec_last(
			&ds,
			&session,
			"LET $c = false;
			 LET $d = true;
			 {
			     DEFINE TABLE t;
			     CREATE t:1 SET a = 'hello world';
			     IF $c {
			         LET $local = 'hello';
			         RETURN IF $d THEN (SELECT * FROM t WHERE a @@ $local) ELSE 3 END;
			     }
			 };",
		)
		.await
		.unwrap()
		.to_sql();
		assert_eq!(outer_skipped, "NONE");

		let inner_skipped = exec_last(
			&ds,
			&session,
			"LET $c = true;
			 LET $d = false;
			 {
			     DEFINE TABLE t2;
			     CREATE t2:1 SET a = 'hello world';
			     IF $c {
			         LET $local = 'hello';
			         RETURN IF $d THEN (SELECT * FROM t2 WHERE a @@ $local) ELSE 3 END;
			     }
			 };",
		)
		.await
		.unwrap()
		.to_sql();
		assert_eq!(inner_skipped, "3");

		let reached_err = exec_last(
			&ds,
			&session,
			"LET $c = true;
			 LET $d = true;
			 {
			     DEFINE TABLE t3;
			     CREATE t3:1 SET a = 'hello world';
			     IF $c {
			         LET $local = 'hello';
			         RETURN IF $d THEN (SELECT * FROM t3 WHERE a @@ $local) ELSE 3 END;
			     }
			 };",
		)
		.await
		.expect_err("reaching `@@` without a full-text index must fail");
		assert!(
			reached_err.contains("There was no suitable index supporting the expression"),
			"unexpected error message: {reached_err}"
		);

		let for_skipped = exec_last(
			&ds,
			&session,
			"LET $items = ['hello'];
			 LET $d = false;
			 {
			     DEFINE TABLE t4;
			     CREATE t4:1 SET a = 'hello world';
			     FOR $item IN $items {
			         LET $local = $item;
			         RETURN IF $d THEN (SELECT * FROM t4 WHERE a @@ $local) ELSE 3 END;
			     }
			 };",
		)
		.await
		.unwrap()
		.to_sql();
		assert_eq!(for_skipped, "3");

		let for_reached_err = exec_last(
			&ds,
			&session,
			"LET $items = ['hello'];
			 LET $d = true;
			 {
			     DEFINE TABLE t5;
			     CREATE t5:1 SET a = 'hello world';
			     FOR $item IN $items {
			         LET $local = $item;
			         RETURN IF $d THEN (SELECT * FROM t5 WHERE a @@ $local) ELSE 3 END;
			     }
			 };",
		)
		.await
		.expect_err("reaching `@@` inside FOR loop without FT index must fail");
		assert!(
			for_reached_err.contains("There was no suitable index supporting the expression"),
			"unexpected error message: {for_reached_err}"
		);
	}

	// 3. When the same block defines the full-text index beforehand, reaching the branch succeeds.
	#[cfg(feature = "fulltext")]
	{
		let (ds, session) = new_ds().await;
		let got = exec_last(
			&ds,
			&session,
			"LET $c = true;
			 LET $d = true;
			 {
			     DEFINE ANALYZER simple TOKENIZERS blank;
			     DEFINE TABLE t;
			     DEFINE INDEX ft ON t FIELDS a FULLTEXT ANALYZER simple;
			     CREATE t:1 SET a = 'hello world';
			     IF $c {
			         LET $local = 'hello';
			         RETURN IF $d THEN (SELECT VALUE id FROM t WHERE a @@ $local) ELSE 3 END;
			     }
			 };",
		)
		.await
		.unwrap()
		.to_sql();
		assert_eq!(got, "[t:1]");
	}
}
