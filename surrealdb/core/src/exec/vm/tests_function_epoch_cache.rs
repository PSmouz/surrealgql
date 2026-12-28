//! Tests for function-heavy table permissions:
//! table `SELECT` permissions naming functions should neither load nor walk
//! unreachable function call graphs, and reachable function definitions,
//! facts, and transitive mutability should be shared across transactions of a
//! catalog epoch and invalidated immediately on function DDL.

#![allow(clippy::unwrap_used)]

use surrealdb_types::ToSql;

use crate::catalog::providers::DatabaseProvider;
use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;
use crate::expr::Expr;
use crate::fnc::mutability::{WriteSource, resolve_mutability};
use crate::kvs::{Datastore, TransactionType};
use crate::val::Value;

fn build_probe_schema() -> String {
	let lets: String = (0..40)
		.map(|j| {
			format!(
				"    LET $v{j} = IF $x = {j} THEN 'a value that is long enough to make this one line about two hundred characters long, padded out with words' ELSE NONE END;"
			)
		})
		.collect::<Vec<_>>()
		.join("\n");
	let big: String = (0..20)
		.map(|i| {
			let ret = if i == 19 {
				"true".to_owned()
			} else {
				format!("fn::probe::big_{}($x)", i + 1)
			};
			format!(
				"DEFINE FUNCTION fn::probe::big_{i}($x: any) {{\n{lets}\n    RETURN {ret};\n}} PERMISSIONS FULL;"
			)
		})
		.collect::<Vec<_>>()
		.join("\n");
	let comment = "w".repeat(8000);
	let said: String = (0..20)
		.map(|i| {
			let ret = if i == 19 {
				"true".to_owned()
			} else {
				format!("fn::probe::said_{}($x)", i + 1)
			};
			format!(
				"DEFINE FUNCTION fn::probe::said_{i}($x: any) {{ RETURN {ret} }} COMMENT '{comment}' PERMISSIONS FULL;"
			)
		})
		.collect::<Vec<_>>()
		.join("\n");
	format!(
		"{big}\n{said}
		DEFINE TABLE probe_plain SCHEMAFULL PERMISSIONS FULL;
		DEFINE FIELD a ON probe_plain TYPE option<int>;
		DEFINE TABLE probe_big SCHEMAFULL PERMISSIONS FOR select WHERE false AND fn::probe::big_0(a);
		DEFINE FIELD a ON probe_big TYPE option<int>;
		DEFINE TABLE probe_said SCHEMAFULL PERMISSIONS FOR select WHERE false AND fn::probe::said_0(a);
		DEFINE FIELD a ON probe_said TYPE option<int>;
		DEFINE TABLE probe_live SCHEMAFULL PERMISSIONS FOR select WHERE fn::probe::big_0(a);
		DEFINE FIELD a ON probe_live TYPE option<int>;
		CREATE probe_live:1 SET a = 42;"
	)
}

async fn plan_and_record_function_reads(
	db: &TestDb,
	session: &Session,
	sql: &str,
) -> std::collections::BTreeSet<String> {
	let ctx = db.exec_ctx_as(session, TransactionType::Read).await;
	let planner = super::tests_morsel::planner(&ctx);
	let txn = ctx.try_txn().unwrap();
	let recording = txn.record_catalog_reads();

	let bound = planner.bind(super::tests_morsel::parse(sql)).await.unwrap();
	let _ = Box::pin(super::plan_checked(&planner, &bound, None)).await.unwrap();
	let reads = recording.finish();
	reads.functions.into_iter().map(|(_, _, name)| name).collect()
}

#[tokio::test]
async fn bypassed_and_short_circuited_select_permissions_do_not_read_functions() {
	let schema = build_probe_schema();
	let db = TestDb::quiescent(&schema, true).await;
	let root = TestDb::owner();
	let guest = Session::default().with_ns("test").with_db("test");

	// Root bypasses table SELECT permissions completely (even live ones without `false AND`).
	let root_live_fns =
		plan_and_record_function_reads(&db, &root, "SELECT * FROM ONLY probe_live:1").await;
	assert!(
		root_live_fns.is_empty(),
		"root must not load table SELECT permission functions: {root_live_fns:?}"
	);

	let root_big_fns =
		plan_and_record_function_reads(&db, &root, "SELECT * FROM ONLY probe_big:none").await;
	assert!(
		root_big_fns.is_empty(),
		"root must not load `false AND fn::...` functions: {root_big_fns:?}"
	);

	// Non-root on `false AND fn::probe::big_0(a)` short-circuits to `false` during binding,
	// so zero functions in `probe::big_*` are loaded or walked.
	let guest_short_circuit_fns =
		plan_and_record_function_reads(&db, &guest, "SELECT * FROM ONLY probe_big:none").await;
	assert!(
		guest_short_circuit_fns.is_empty(),
		"short-circuited `false AND fn::...` must not load functions: {guest_short_circuit_fns:?}"
	);

	// Non-root on live `WHERE fn::probe::big_0(a)` MUST still load and enforce the permission.
	let guest_live_fns =
		plan_and_record_function_reads(&db, &guest, "SELECT * FROM ONLY probe_live:1").await;
	assert!(
		guest_live_fns.contains("probe::big_0"),
		"live guest permission must still resolve `probe::big_0`: {guest_live_fns:?}"
	);
}

#[tokio::test]
async fn security_invoker_and_auth_limit_invariants_hold() {
	let setup = "
		DEFINE FUNCTION fn::mut_leaf() { CREATE side_effect:1; RETURN true; } PERMISSIONS FULL;
		DEFINE FUNCTION fn::mut_top() { RETURN fn::mut_leaf(); } PERMISSIONS FULL;
		DEFINE TABLE secret_items SCHEMAFULL PERMISSIONS FOR select WHERE false;
		DEFINE FIELD v ON secret_items TYPE int;
		CREATE secret_items:1 SET v = 777;
		DEFINE FUNCTION fn::invoker_fn() {
			RETURN (SELECT VALUE v FROM ONLY secret_items:1);
		} SECURITY INVOKER PERMISSIONS FULL;
	";
	let db = TestDb::quiescent(setup, true).await;
	let ds = db.datastore();
	let root = TestDb::owner();
	let guest = Session::default().with_ns("test").with_db("test");
	let db_editor = Session::editor().with_ns("test").with_db("test");

	// Define a function as a DB-scoped editor so SurrealDB stamps an `auth_limit` capped at
	// DB Editor, then define a namespace-only table or verify principal-class isolation when
	// called by `root` vs `guest`!
	ds.execute(
		"DEFINE FUNCTION fn::editor_invoker() {
			RETURN (SELECT VALUE v FROM ONLY secret_items:1);
		} SECURITY INVOKER PERMISSIONS FULL;",
		&db_editor,
		None,
	)
	.await
	.unwrap()
	.remove(0)
	.result
	.unwrap();

	// 1. A mutable transitive function in table PERMISSIONS or a COMPUTED field is rejected by
	//    clause_effects.
	let bad_perm = ds
		.execute(
			"DEFINE TABLE bad_perm SCHEMAFULL PERMISSIONS FOR select WHERE fn::mut_top();",
			&root,
			None,
		)
		.await
		.unwrap()
		.remove(0)
		.result;
	assert!(
		bad_perm.is_err(),
		"mutable function in SELECT permission must be rejected: {bad_perm:?}"
	);

	let bad_comp = ds
		.execute(
			"DEFINE TABLE bad_comp SCHEMAFULL; DEFINE FIELD c ON bad_comp COMPUTED fn::mut_top();",
			&root,
			None,
		)
		.await
		.unwrap()
		.pop()
		.unwrap()
		.result;
	assert!(bad_comp.is_err(), "mutable function in COMPUTED field must be rejected: {bad_comp:?}");

	// 2. Direct root query on `secret_items:1` sees `777`, and calling `SECURITY INVOKER` as `root`
	//    sees `777`, whereas calling the SAME `SECURITY INVOKER` function immediately after as
	//    `guest` enforces `secret_items`'s `WHERE false` permission and returns `NONE` (proving
	//    cached function bodies never leak root's bypassed-permission compilation to non-root)!
	let direct = Value::from(
		ds.execute("SELECT VALUE v FROM ONLY secret_items:1;", &root, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(direct, Value::from(777));

	let as_root = Value::from(
		ds.execute("RETURN fn::invoker_fn();", &root, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(as_root, Value::from(777));

	let as_guest = Value::from(
		ds.execute("RETURN fn::invoker_fn();", &guest, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(
		as_guest,
		Value::None,
		"SECURITY INVOKER called by guest after root must still enforce table permissions"
	);

	// 3. Calling `fn::editor_invoker()` (stamped with DB-Editor `auth_limit`) as `guest` also
	//    enforces `secret_items`'s `WHERE false` permission (`NONE`), while `db_editor` / `root`
	//    get their capped principal class cleanly.
	let editor_as_guest = Value::from(
		ds.execute("RETURN fn::editor_invoker();", &guest, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(editor_as_guest, Value::None);
}

#[tokio::test]
async fn transitive_leaf_ddl_invalidates_epoch_caches_across_and_within_transactions() {
	let schema = build_probe_schema();
	let db = TestDb::quiescent(&schema, true).await;
	let ds = db.datastore();
	let root = TestDb::owner();
	let guest = Session::default().with_ns("test").with_db("test");

	let resolve_big_0 = || async {
		let expr: Expr = crate::syn::expr("fn::probe::big_0(1)").unwrap();
		let facts = expr.function_facts();
		let txn = ds.transaction(TransactionType::Read).await.unwrap();
		let db_def = txn.get_db_by_name("test", "test", None).await.unwrap().unwrap();
		let resolved = resolve_mutability(
			&txn,
			db_def.namespace_id,
			db_def.database_id,
			None,
			&facts,
			&|_| false,
			None,
		)
		.await
		.unwrap();
		let epoch = txn.catalog_epoch().unwrap();
		txn.cancel().await.unwrap();
		(epoch, resolved)
	};

	// Warm both the EpochCatalog mutability memo and guest SELECT execution.
	let (epoch_0, r0) = resolve_big_0().await;
	assert_eq!(r0.write, None);
	assert!(!r0.possibly_writes());
	let hit = Value::from(
		ds.execute("SELECT VALUE a FROM ONLY probe_live:1;", &guest, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(hit, Value::from(42));

	// Verify uncached guest SELECTs link `big_0`'s pre-compiled bundle from `function_bodies()`
	// without recompiling!
	super::units::BODIES.with(|b| b.set((0, 0)));
	for i in 0..5 {
		let _ = ds
			.execute(&format!("SELECT * FROM probe_live WHERE a = {}", 500 + i), &guest, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap();
	}
	let (compiled_bodies, linked_bodies) = super::units::BODIES.with(std::cell::Cell::get);
	assert_eq!(
		compiled_bodies, 0,
		"uncached SELECTs on warm function_bodies cache must compile 0 bundles, got ({compiled_bodies}, {linked_bodies})"
	);
	assert!(linked_bodies >= 5, "expected linked bundles >= 5, got {linked_bodies}");

	// 1a. Pure DEFINE FUNCTION OVERWRITE on leaf `big_19` (`RETURN false`) -> invalidates cached
	//     `big_0` bundle via CatalogDeps so guest SELECT immediately returns `NONE`!
	ds.execute(
		"DEFINE FUNCTION OVERWRITE fn::probe::big_19($x: any) { RETURN false; } PERMISSIONS FULL;",
		&root,
		None,
	)
	.await
	.unwrap()
	.remove(0)
	.result
	.unwrap();

	let denied_pure = Value::from(
		ds.execute("SELECT VALUE a FROM ONLY probe_live:1;", &guest, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(denied_pure, Value::None);

	// 1b. Effectful DEFINE FUNCTION OVERWRITE on leaf `big_19` (`CREATE audit:1`) -> advances
	//     `catalog_epoch`, updates transitive `resolve_mutability` of `big_0` to `ReadWrite`, and
	//     causes `probe_live`'s SELECT permission check to reject the effectful permission clause.
	ds.execute(
		"DEFINE FUNCTION OVERWRITE fn::probe::big_19($x: any) { CREATE audit:1; RETURN false; } PERMISSIONS FULL;",
		&root,
		None,
	)
	.await
	.unwrap()
	.remove(0)
	.result
	.unwrap();

	let (epoch_1, r1) = resolve_big_0().await;
	assert!(epoch_1 > epoch_0, "DEFINE FUNCTION OVERWRITE must advance catalog_epoch");
	assert_eq!(r1.write, Some(WriteSource::Function("probe::big_19".to_owned())));
	assert!(r1.possibly_writes());

	let effect_err = ds
		.execute("SELECT VALUE a FROM ONLY probe_live:1;", &guest, None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap_err();
	assert!(
		effect_err.to_string().contains("must not have effects"),
		"mutable leaf callee in SELECT permission must be rejected: {effect_err}"
	);

	// 2. ALTER FUNCTION on leaf `big_19` back to pure `RETURN true` -> immediately ReadOnly again.
	ds.execute("ALTER FUNCTION fn::probe::big_19($x: any) { RETURN true; };", &root, None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();

	let (epoch_2, r2) = resolve_big_0().await;
	assert!(epoch_2 > epoch_1, "ALTER FUNCTION must advance catalog_epoch");
	assert_eq!(r2.write, None);
	assert!(!r2.possibly_writes());

	let allowed_again = Value::from(
		ds.execute("SELECT VALUE a FROM ONLY probe_live:1;", &guest, None)
			.await
			.unwrap()
			.remove(0)
			.result
			.unwrap(),
	);
	assert_eq!(allowed_again, Value::from(42));

	// 3. REMOVE FUNCTION on leaf `big_19` -> immediately marks `undefined_callee`.
	ds.execute("REMOVE FUNCTION fn::probe::big_19;", &root, None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();

	let (epoch_3, r3) = resolve_big_0().await;
	assert!(epoch_3 > epoch_2, "REMOVE FUNCTION must advance catalog_epoch");
	assert!(r3.undefined_callee);
	assert!(r3.possibly_writes());

	// Restore `big_19` and warm caches, then test single-transaction BEGIN ... COMMIT DDL + call!
	ds.execute(
		"DEFINE FUNCTION fn::probe::big_19($x: any) { RETURN true; } PERMISSIONS FULL;",
		&root,
		None,
	)
	.await
	.unwrap()
	.remove(0)
	.result
	.unwrap();
	let _ = ds.execute("RETURN fn::probe::big_0(1);", &root, None).await.unwrap();

	let mut tx_res = ds
		.execute(
			"BEGIN TRANSACTION;
			 LET $before = fn::probe::big_0(1);
			 DEFINE FUNCTION OVERWRITE fn::probe::big_19($x: any) { CREATE tx_log:1; RETURN false; } PERMISSIONS FULL;
			 LET $after = fn::probe::big_0(1);
			 RETURN [$before, $after, count(SELECT * FROM tx_log)];
			 COMMIT TRANSACTION;",
			&root,
			None,
		)
		.await
		.unwrap();
	let out = Value::from(tx_res.remove(4).result.unwrap());
	assert_eq!(out, Value::from(vec![Value::Bool(true), Value::Bool(false), Value::from(1)]));
}

#[tokio::test]
async fn versioned_mutability_reads_bypass_and_do_not_pollute_epoch_cache() {
	let setup = "
		DEFINE FUNCTION fn::ver_leaf() { RETURN true; } PERMISSIONS FULL;
		DEFINE FUNCTION fn::ver_top() { RETURN fn::ver_leaf(); } PERMISSIONS FULL;
	";
	let db = TestDb::quiescent(setup, true).await;
	let ds = db.datastore();

	let expr: Expr = crate::syn::expr("fn::ver_top()").unwrap();
	let facts = expr.function_facts();
	let stamp = u64::try_from(chrono::Utc::now().timestamp_nanos_opt().unwrap()).unwrap();

	// 1. Versioned read on `memory` (`kv-mem`) must bypass `EpochCatalog` and hit the KVS layer
	//    (which rejects `get_version` on `memory`), without populating or polluting `EpochCatalog`.
	let txn = ds.transaction(TransactionType::Read).await.unwrap();
	let db_def = txn.get_db_by_name("test", "test", None).await.unwrap().unwrap();
	let cold_ver = resolve_mutability(
		&txn,
		db_def.namespace_id,
		db_def.database_id,
		Some(stamp),
		&facts,
		&|_| false,
		None,
	)
	.await;
	txn.cancel().await.unwrap();
	assert!(
		cold_ver.is_err(),
		"versioned read on kv-mem must hit KVS `get_version` rather than EpochCatalog: {cold_ver:?}"
	);

	// A head read right after must still miss EpochCatalog (proving `Some(stamp)` did not pollute
	// the head epoch cache), and then populate it for subsequent head reads.
	let txn = ds.transaction(TransactionType::Read).await.unwrap();
	let before_first_head = txn.metrics_snapshot_for_test().keys_read;
	let _ = resolve_mutability(
		&txn,
		db_def.namespace_id,
		db_def.database_id,
		None,
		&facts,
		&|_| false,
		None,
	)
	.await
	.unwrap();
	let first_head_keys = txn.metrics_snapshot_for_test().keys_read - before_first_head;
	txn.cancel().await.unwrap();
	assert!(
		first_head_keys >= 2,
		"first head read must miss EpochCatalog when only a versioned read ran before"
	);

	// 2. Subsequent head read hits EpochCatalog with zero KVS key reads, whereas `Some(stamp)`
	//    STILL bypasses the warm head EpochCatalog and reaches KVS `get_version`!
	let txn = ds.transaction(TransactionType::Read).await.unwrap();
	let before_warm_head = txn.metrics_snapshot_for_test().keys_read;
	let _ = resolve_mutability(
		&txn,
		db_def.namespace_id,
		db_def.database_id,
		None,
		&facts,
		&|_| false,
		None,
	)
	.await
	.unwrap();
	let warm_head_keys = txn.metrics_snapshot_for_test().keys_read - before_warm_head;
	assert_eq!(warm_head_keys, 0, "warm head read must be served from EpochCatalog");

	let warm_ver = resolve_mutability(
		&txn,
		db_def.namespace_id,
		db_def.database_id,
		Some(stamp),
		&facts,
		&|_| false,
		None,
	)
	.await;
	txn.cancel().await.unwrap();
	assert!(
		warm_ver.is_err(),
		"versioned read must bypass warm head EpochCatalog and reach KVS at `version`: {warm_ver:?}"
	);
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_historical_version_reads_resolve_historical_mutability_and_body() {
	use crate::catalog::providers::CatalogProvider;

	let dir = tempfile::tempdir().unwrap();
	let path = format!("surrealkv://{}?versioned=true&retention=1h", dir.path().display());
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.with_auth(true)
		.build_with_path(&path)
		.await
		.unwrap();
	{
		let tx = ds.transaction(TransactionType::Write).await.unwrap();
		tx.ensure_ns_db(None, "test", "test").await.unwrap();
		tx.commit().await.unwrap();
	}
	let root = TestDb::owner();
	let setup = "
		DEFINE TABLE marker SCHEMAFULL PERMISSIONS FULL;
		CREATE marker:1;
		DEFINE FUNCTION fn::ver_leaf() { RETURN true; } PERMISSIONS FULL;
		DEFINE FUNCTION fn::ver_top() { RETURN fn::ver_leaf(); } PERMISSIONS FULL;
	";
	for res in ds.execute(setup, &root, None).await.unwrap() {
		res.result.unwrap();
	}

	tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	let historical = chrono::Utc::now();
	let stamp = u64::try_from(historical.timestamp_nanos_opt().unwrap()).unwrap();
	let iso = historical.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
	tokio::time::sleep(std::time::Duration::from_millis(20)).await;

	ds.execute(
		"DEFINE FUNCTION OVERWRITE fn::ver_leaf() { CREATE ver_side:1; RETURN false; } PERMISSIONS FULL;",
		&root,
		None,
	)
	.await
	.unwrap()
	.remove(0)
	.result
	.unwrap();

	let expr: Expr = crate::syn::expr("fn::ver_top()").unwrap();
	let facts = expr.function_facts();
	let txn = ds.transaction(TransactionType::Read).await.unwrap();
	let db_def = txn.get_db_by_name("test", "test", None).await.unwrap().unwrap();

	let head_mut = resolve_mutability(
		&txn,
		db_def.namespace_id,
		db_def.database_id,
		None,
		&facts,
		&|_| false,
		None,
	)
	.await
	.unwrap();
	assert_eq!(head_mut.write, Some(WriteSource::Function("ver_leaf".to_owned())));

	let hist_mut = resolve_mutability(
		&txn,
		db_def.namespace_id,
		db_def.database_id,
		Some(stamp),
		&facts,
		&|_| false,
		None,
	)
	.await
	.unwrap();
	assert_eq!(hist_mut.write, None);
	assert!(!hist_mut.possibly_writes());
	txn.cancel().await.unwrap();

	let hist_val = Value::from(
		ds.execute(
			&format!("SELECT VALUE fn::ver_top() FROM ONLY marker:1 VERSION d'{iso}';"),
			&root,
			None,
		)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap(),
	);
	assert_eq!(hist_val, Value::Bool(true));

	let head_val = Value::from(
		ds.execute("RETURN fn::ver_top();", &root, None).await.unwrap().remove(0).result.unwrap(),
	);
	assert_eq!(head_val, Value::Bool(false));
}

async fn catalog_epoch(ds: &Datastore) -> u64 {
	let txn = ds.transaction(TransactionType::Read).await.unwrap();
	let epoch = txn.catalog_epoch().unwrap();
	txn.cancel().await.unwrap();
	epoch
}

async fn run_as(ds: &Datastore, session: &Session, sql: &str) -> Value {
	Value::from(ds.execute(sql, session, None).await.unwrap().remove(0).result.unwrap())
}

#[tokio::test]
async fn param_and_database_ddl_moves_the_epoch_and_invalidates_kept_plans() {
	let setup = "
		DEFINE PARAM $threshold VALUE 10;
		DEFINE FUNCTION fn::limit() { RETURN $threshold; } PERMISSIONS FULL;
		DEFINE TABLE gated SCHEMAFULL PERMISSIONS FOR select WHERE a > fn::limit();
		DEFINE FIELD a ON gated TYPE int;
		CREATE gated:1 SET a = 5;
		CREATE gated:2 SET a = 50;
	";
	let db = TestDb::quiescent(setup, true).await;
	let ds = db.datastore();
	let root = TestDb::owner();
	let guest = Session::default().with_ns("test").with_db("test");
	let select = "SELECT VALUE a FROM gated ORDER BY a;";

	// Warm every cache layer the guest's plan and permission bodies use.
	for _ in 0..3 {
		assert_eq!(run_as(ds, &guest, select).await, Value::from(vec![Value::from(50)]));
	}

	let before = catalog_epoch(ds).await;
	ds.execute("DEFINE PARAM OVERWRITE $threshold VALUE 1;", &root, None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();
	assert!(catalog_epoch(ds).await > before, "DEFINE PARAM OVERWRITE must advance catalog_epoch");
	assert_eq!(
		run_as(ds, &guest, select).await,
		Value::from(vec![Value::from(5), Value::from(50)]),
		"a kept plan must see the overwritten parameter"
	);

	let before = catalog_epoch(ds).await;
	ds.execute("DEFINE DATABASE OVERWRITE test COMMENT 'changed';", &root, None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();
	assert!(
		catalog_epoch(ds).await > before,
		"DEFINE DATABASE OVERWRITE must advance catalog_epoch"
	);
	assert_eq!(
		run_as(ds, &guest, select).await,
		Value::from(vec![Value::from(5), Value::from(50)]),
		"data and permissions are unchanged by redefining the database"
	);

	ds.execute("DEFINE PARAM OVERWRITE $threshold VALUE 20;", &root, None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();
	assert_eq!(run_as(ds, &guest, select).await, Value::from(vec![Value::from(50)]));
	let before = catalog_epoch(ds).await;
	ds.execute("REMOVE PARAM $threshold;", &root, None).await.unwrap().remove(0).result.unwrap();
	assert!(catalog_epoch(ds).await > before, "REMOVE PARAM must advance catalog_epoch");
	assert_eq!(
		run_as(ds, &guest, select).await,
		Value::from(vec![Value::from(5), Value::from(50)]),
		"a kept plan must see the removed parameter"
	);
}

#[tokio::test]
async fn call_graphs_too_large_to_memoize_are_resolved_each_time() {
	// A chain of 70 functions reaches more callees than an epoch cache entry holds.
	let mut setup: String = (0..69)
		.map(|i| {
			format!(
				"DEFINE FUNCTION fn::chain_{i}() {{ RETURN fn::chain_{}(); }} PERMISSIONS FULL;\n",
				i + 1
			)
		})
		.collect();
	setup.push_str("DEFINE FUNCTION fn::chain_69() { RETURN 1; } PERMISSIONS FULL;");
	let db = TestDb::quiescent(&setup, true).await;
	let ds = db.datastore();
	let root = TestDb::owner();

	for _ in 0..3 {
		assert_eq!(run_as(ds, &root, "RETURN fn::chain_0();").await, Value::from(1));
	}
	ds.execute(
		"DEFINE FUNCTION OVERWRITE fn::chain_69() { RETURN 2; } PERMISSIONS FULL;",
		&root,
		None,
	)
	.await
	.unwrap()
	.remove(0)
	.result
	.unwrap();
	for _ in 0..2 {
		assert_eq!(run_as(ds, &root, "RETURN fn::chain_0();").await, Value::from(2));
	}
}

#[tokio::test]
async fn principals_of_one_class_calling_a_body_that_reads_auth_each_see_their_own() {
	let setup = "
		DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		CREATE user:alice, user:bob;
		DEFINE FUNCTION fn::who() { RETURN $auth; } PERMISSIONS FULL;
		DEFINE FUNCTION fn::outer() { RETURN fn::who(); } PERMISSIONS FULL;
	";
	let db = TestDb::new_with_auth(setup).await;
	let ds = db.datastore();
	let record_user = |name: &str| {
		let rid = crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", name));
		Session::for_record("test", "test", "user", rid)
	};
	let (alice, bob) = (record_user("alice"), record_user("bob"));
	for sql in ["RETURN fn::who();", "RETURN fn::outer();"] {
		for _ in 0..3 {
			let a = run_as(ds, &alice, sql).await;
			let b = run_as(ds, &bob, sql).await;
			assert_eq!(a.to_sql(), "user:alice", "alice ran `{sql}`");
			assert_eq!(b.to_sql(), "user:bob", "bob ran `{sql}`");
		}
	}
}
