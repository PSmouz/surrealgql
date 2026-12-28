use std::collections::HashMap;

use surrealdb_core::dbs::Session;
use surrealdb_iam::{Level, Role};
use surrealdb_types::{Number, ToSql, Value};

use crate::helpers::*;

/// `INFO FOR ROOT` must report real host metrics on the first query a datastore
/// ever serves.
///
/// The metrics live in a process-wide cache that starts zeroed and is kept
/// current by the `SystemMetricsRefresh` maintenance job. That job runs on a
/// spawned task, so before the constructor populated the cache itself a query
/// arriving first saw `physical_cores: 0` and `available_parallelism: 0` — not
/// stale values but impossible ones.
///
/// Only the two fields that cannot legitimately be zero on a running host are
/// asserted. CPU usage and load average can each be genuinely 0 on an idle
/// machine, and resident memory is not worth a threshold.
#[tokio::test]
async fn info_for_root_reports_system_metrics_immediately() {
	let (_, dbs) = new_ds("test", "test", false).await.unwrap();
	let ses = Session::owner().with_ns("test").with_db("test");
	let mut res = dbs.execute("INFO FOR ROOT", &ses, None).await.unwrap();
	let val = res.remove(0).result.unwrap();
	let Value::Object(root) = &val else {
		panic!("INFO FOR ROOT must return an object, got {val:?}");
	};
	let Some(Value::Object(system)) = root.get("system") else {
		panic!("INFO FOR ROOT must carry a `system` object, got {val:?}");
	};

	for field in ["physical_cores", "available_parallelism"] {
		let got = system.get(field);
		assert!(
			matches!(got, Some(Value::Number(Number::Int(n))) if *n > 0),
			"`{field}` must be populated before the first query, got {got:?}"
		);
	}
}

//
// Permissions
//

fn level_root() -> Level {
	Level::Root
}
fn level_ns() -> Level {
	Level::Namespace("NS".to_owned())
}
fn level_db() -> Level {
	Level::Database("NS".to_owned(), "DB".to_owned())
}

#[tokio::test]
async fn permissions_checks_info_root() {
	let scenario =
		HashMap::from([("prepare", ""), ("test", "INFO FOR ROOT"), ("check", "INFO FOR ROOT")]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = r#"{ accesses: {  }, buckets: {  }, config: { 'QUERY_TIMEOUT': None }, defaults: {  }, namespaces: { {{NS}}: 'DEFINE NAMESPACE {{NS}}' }, nodes: {  }, system: { available_parallelism: 0, cpu_usage: 0.0f, load_average: [0.0f, 0.0f, 0.0f], memory_allocated: 0, memory_requested: 0, memory_usage: 0, physical_cores: 0 }, users: {  } }"#.to_string();

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), false, check.replace("{{NS}}", "NS")),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{NS}}", "OTHER_NS")),
		((level_ns(), Role::Editor), ("NS", "DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_ns(), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		((level_ns(), Role::Viewer), ("NS", "DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_ns(), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), false, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{NS}}", "OTHER_NS")),
		((level_db(), Role::Editor), ("NS", "DB"), false, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Editor), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_db(), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		((level_db(), Role::Viewer), ("NS", "DB"), false, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Viewer), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_db(), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
	];

	let anonymous_result = check.replace("{{NS}}", "NS");

	let res =
		iam_check_cases(test_cases.iter(), &scenario, &anonymous_result, &anonymous_result).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn permissions_checks_info_ns() {
	let scenario =
		HashMap::from([("prepare", ""), ("test", "INFO FOR NS"), ("check", "INFO FOR NS")]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = "{ accesses: {  }, buckets: {  }, databases: { {{DB}}: 'DEFINE DATABASE {{DB}} COMPATIBILITY 4' }, users: {  } }";

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.replace("{{DB}}", "DB")),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.replace("{{DB}}", "DB")),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.replace("{{DB}}", "DB")),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), true, check.replace("{{DB}}", "DB")),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{DB}}", "DB")),
		((level_ns(), Role::Editor), ("NS", "DB"), true, check.replace("{{DB}}", "DB")),
		((level_ns(), Role::Editor), ("OTHER_NS", "DB"), false, check.replace("{{DB}}", "DB")),
		((level_ns(), Role::Viewer), ("NS", "DB"), true, check.replace("{{DB}}", "DB")),
		((level_ns(), Role::Viewer), ("OTHER_NS", "DB"), false, check.replace("{{DB}}", "DB")),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), false, check.replace("{{DB}}", "DB")),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.replace("{{DB}}", "OTHER_DB")),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{DB}}", "DB")),
		((level_db(), Role::Editor), ("NS", "DB"), false, check.replace("{{DB}}", "DB")),
		(
			(level_db(), Role::Editor),
			("NS", "OTHER_DB"),
			false,
			check.replace("{{DB}}", "OTHER_DB"),
		),
		((level_db(), Role::Editor), ("OTHER_NS", "DB"), false, check.replace("{{DB}}", "DB")),
		((level_db(), Role::Viewer), ("NS", "DB"), false, check.replace("{{DB}}", "DB")),
		(
			(level_db(), Role::Viewer),
			("NS", "OTHER_DB"),
			false,
			check.replace("{{DB}}", "OTHER_DB"),
		),
		((level_db(), Role::Viewer), ("OTHER_NS", "DB"), false, check.replace("{{DB}}", "DB")),
	];

	let anonymous_result = check.replace("{{DB}}", "DB");

	let res =
		iam_check_cases(test_cases.iter(), &scenario, &anonymous_result, &anonymous_result).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn permissions_checks_info_db() {
	let scenario =
		HashMap::from([("prepare", ""), ("test", "INFO FOR DB"), ("check", "INFO FOR DB")]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = "{ accesses: {  }, analyzers: {  }, apis: {  }, buckets: {  }, compatibility: 4, configs: {  }, extensions: {  }, functions: {  }, models: {  }, params: {  }, sequences: {  }, tables: {  }, types: {  }, users: {  } }";

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{NS}}", "OTHER_NS")),
		((level_ns(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		(
			(level_ns(), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		((level_ns(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		(
			(level_ns(), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{NS}}", "OTHER_NS")),
		((level_db(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Editor), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_db(), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		((level_db(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Viewer), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_db(), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
	];

	let anonymous_result = check.replace("{{NS}}", "NS");

	let res =
		iam_check_cases(test_cases.iter(), &scenario, &anonymous_result, &anonymous_result).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn permissions_checks_info_table() {
	let scenario = HashMap::from([
		("prepare", "DEFINE TABLE tb"),
		("test", "INFO FOR TABLE tb"),
		("check", "INFO FOR TABLE tb"),
	]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = "{ events: {  }, fields: {  }, indexes: {  }, lives: {  }, tables: {  } }";

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{NS}}", "OTHER_NS")),
		((level_ns(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		(
			(level_ns(), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		((level_ns(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		(
			(level_ns(), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.replace("{{NS}}", "OTHER_NS")),
		((level_db(), Role::Editor), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Editor), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_db(), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
		((level_db(), Role::Viewer), ("NS", "DB"), true, check.replace("{{NS}}", "NS")),
		((level_db(), Role::Viewer), ("NS", "OTHER_DB"), false, check.replace("{{NS}}", "NS")),
		(
			(level_db(), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			check.replace("{{NS}}", "OTHER_NS"),
		),
	];

	let anonymous_result = check.replace("{{NS}}", "NS");

	let res =
		iam_check_cases(test_cases.iter(), &scenario, &anonymous_result, &anonymous_result).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn permissions_checks_info_user_root() {
	let scenario = HashMap::from([
		(
			"prepare",
			"DEFINE USER user ON ROOT PASSHASH 'secret' ROLES VIEWER DURATION FOR TOKEN 15m, FOR SESSION 6h",
		),
		("test", "INFO FOR USER user ON ROOT"),
		("check", "INFO FOR USER user ON ROOT"),
	]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = "\"DEFINE USER user ON ROOT PASSHASH '[REDACTED]' ROLES VIEWER DURATION FOR TOKEN 15m, FOR SESSION 6h\""
		.to_string();

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.clone()),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.clone()),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.clone()),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), false, check.clone()),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.clone()),
		((level_ns(), Role::Editor), ("NS", "DB"), false, check.clone()),
		((level_ns(), Role::Editor), ("OTHER_NS", "DB"), false, check.clone()),
		((level_ns(), Role::Viewer), ("NS", "DB"), false, check.clone()),
		((level_ns(), Role::Viewer), ("OTHER_NS", "DB"), false, check.clone()),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), false, check.clone()),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.clone()),
		((level_db(), Role::Editor), ("NS", "DB"), false, check.clone()),
		((level_db(), Role::Editor), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Editor), ("OTHER_NS", "DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("NS", "DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("OTHER_NS", "DB"), false, check.clone()),
	];

	let res = iam_check_cases(test_cases.iter(), &scenario, &check, &check).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn permissions_checks_info_user_ns() {
	let scenario = HashMap::from([
		(
			"prepare",
			"DEFINE USER user ON NS PASSHASH 'secret' ROLES VIEWER DURATION FOR TOKEN 15m, FOR SESSION 6h",
		),
		("test", "INFO FOR USER user ON NS"),
		("check", "INFO FOR USER user ON NS"),
	]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = "\"DEFINE USER user ON NAMESPACE PASSHASH '[REDACTED]' ROLES VIEWER DURATION FOR TOKEN 15m, FOR SESSION 6h\""
		.to_string();

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.clone()),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.clone()),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.clone()),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), true, check.clone()),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.clone()),
		((level_ns(), Role::Editor), ("NS", "DB"), true, check.clone()),
		((level_ns(), Role::Editor), ("OTHER_NS", "DB"), false, check.clone()),
		((level_ns(), Role::Viewer), ("NS", "DB"), true, check.clone()),
		((level_ns(), Role::Viewer), ("OTHER_NS", "DB"), false, check.clone()),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), false, check.clone()),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.clone()),
		((level_db(), Role::Editor), ("NS", "DB"), false, check.clone()),
		((level_db(), Role::Editor), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Editor), ("OTHER_NS", "DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("NS", "DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("OTHER_NS", "DB"), false, check.clone()),
	];

	let res = iam_check_cases(test_cases.iter(), &scenario, &check, &check).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn permissions_checks_info_user_db() {
	let scenario = HashMap::from([
		(
			"prepare",
			"DEFINE USER user ON DB PASSHASH 'secret' ROLES VIEWER DURATION FOR TOKEN 15m, FOR SESSION 6h",
		),
		("test", "INFO FOR USER user ON DB"),
		("check", "INFO FOR USER user ON DB"),
	]);

	// Define the expected results for the check statement when the test statement
	// succeeded and when it failed
	let check = "\"DEFINE USER user ON DATABASE PASSHASH '[REDACTED]' ROLES VIEWER DURATION FOR TOKEN 15m, FOR SESSION 6h\""
		.to_string();

	let test_cases = [
		// Root level
		((level_root(), Role::Owner), ("NS", "DB"), true, check.clone()),
		((level_root(), Role::Editor), ("NS", "DB"), true, check.clone()),
		((level_root(), Role::Viewer), ("NS", "DB"), true, check.clone()),
		// Namespace level
		((level_ns(), Role::Owner), ("NS", "DB"), true, check.clone()),
		((level_ns(), Role::Owner), ("OTHER_NS", "DB"), false, check.clone()),
		((level_ns(), Role::Editor), ("NS", "DB"), true, check.clone()),
		((level_ns(), Role::Editor), ("OTHER_NS", "DB"), false, check.clone()),
		((level_ns(), Role::Viewer), ("NS", "DB"), true, check.clone()),
		((level_ns(), Role::Viewer), ("OTHER_NS", "DB"), false, check.clone()),
		// Database level
		((level_db(), Role::Owner), ("NS", "DB"), true, check.clone()),
		((level_db(), Role::Owner), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Owner), ("OTHER_NS", "DB"), false, check.clone()),
		((level_db(), Role::Editor), ("NS", "DB"), true, check.clone()),
		((level_db(), Role::Editor), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Editor), ("OTHER_NS", "DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("NS", "DB"), true, check.clone()),
		((level_db(), Role::Viewer), ("NS", "OTHER_DB"), false, check.clone()),
		((level_db(), Role::Viewer), ("OTHER_NS", "DB"), false, check.clone()),
	];

	let res = iam_check_cases(test_cases.iter(), &scenario, &check, &check).await;
	assert!(res.is_ok(), "{}", res.unwrap_err());
}

#[tokio::test]
async fn info_subquery_field_access_without_database() -> anyhow::Result<()> {
	let (_, dbs) = new_ds("main", "main", true).await?;

	// `new_ds` created namespace `main` and database `main`; add a namespace `VIEWER` user.
	let setup = r#"
		USE NS main;
		DEFINE USER viewer ON NAMESPACE PASSWORD 'pass' ROLES VIEWER;
	"#;
	let root_full = Session::owner();
	for resp in dbs.execute(setup, &root_full, None).await? {
		resp.result?;
	}

	// 1. Neither NS nor DB selected: `(INFO FOR ROOT).namespaces` and `(INFO FOR KV).namespaces`
	//    must match the `LET` form.
	{
		let mut res = dbs
			.execute(
				"LET $r = INFO FOR ROOT; $r.namespaces; (INFO FOR ROOT).namespaces; (INFO FOR KV).namespaces; object::keys((INFO FOR ROOT).namespaces);",
				&root_full,
				None,
			)
			.await?;
		assert_eq!(res.len(), 5);
		res.remove(0).result?;
		let expected = res.remove(0).result?;
		let from_root = res.remove(0).result?;
		let from_kv = res.remove(0).result?;
		let keys = res.remove(0).result?;
		assert_eq!(from_root, expected);
		assert_eq!(from_kv, expected);
		assert_eq!(keys.to_sql(), "['main']");
	}

	// 2. NS selected, NO DB selected — as root.
	{
		let root_ns_only = Session::owner().with_ns("main");
		let mut res = dbs
			.execute(
				"LET $i = INFO FOR NS; $i.databases; (INFO FOR NS).databases; (INFO FOR ROOT).namespaces; object::keys((INFO FOR NS).databases); [INFO FOR NS]; (|| (INFO FOR NS).databases)();",
				&root_ns_only,
				None,
			)
			.await?;
		assert_eq!(res.len(), 7);
		res.remove(0).result?;
		let expected_dbs = res.remove(0).result?;
		let from_ns = res.remove(0).result?;
		let from_root = res.remove(0).result?;
		let keys = res.remove(0).result?;
		let bracketed = res.remove(0).result?;
		let from_closure = res.remove(0).result?;
		assert_eq!(from_ns, expected_dbs);
		assert_eq!(from_closure, expected_dbs);
		assert_eq!(keys.to_sql(), "['main']");
		assert_eq!(from_root.to_sql(), "{ main: 'DEFINE NAMESPACE main' }");
		assert!(matches!(bracketed, Value::Array(ref arr) if arr.len() == 1));
	}

	// 3. NS selected, NO DB selected — as namespace `VIEWER`.
	{
		let viewer_ns_only =
			Session::for_level(Level::Namespace("main".to_owned()), Role::Viewer).with_ns("main");
		let mut res = dbs
			.execute(
				"LET $i = INFO FOR NS; $i.databases; (INFO FOR NS).databases; object::keys((INFO FOR NS).databases);",
				&viewer_ns_only,
				None,
			)
			.await?;
		assert_eq!(res.len(), 4);
		res.remove(0).result?;
		let expected_dbs = res.remove(0).result?;
		let from_ns = res.remove(0).result?;
		let keys = res.remove(0).result?;
		assert_eq!(from_ns, expected_dbs);
		assert_eq!(keys.to_sql(), "['main']");
	}

	// 4. Session naming an uncreated DB (with existing NS) and an uncreated NS+DB.
	{
		let missing_db = Session::owner().with_ns("main").with_db("not_created_yet");
		let mut res = dbs
			.execute("(INFO FOR NS).databases; (INFO FOR ROOT).namespaces;", &missing_db, None)
			.await?;
		assert_eq!(res.len(), 2);
		assert_eq!(
			res.remove(0).result?.to_sql(),
			"{ main: 'DEFINE DATABASE main COMPATIBILITY 4' }"
		);
		assert_eq!(res.remove(0).result?.to_sql(), "{ main: 'DEFINE NAMESPACE main' }");

		let missing_ns_and_db =
			Session::owner().with_ns("not_created_ns").with_db("not_created_db");
		let mut res = dbs.execute("(INFO FOR ROOT).namespaces;", &missing_ns_and_db, None).await?;
		assert_eq!(res.len(), 1);
		assert_eq!(res.remove(0).result?.to_sql(), "{ main: 'DEFINE NAMESPACE main' }");
	}

	Ok(())
}

#[tokio::test]
async fn info_for_ns_after_use_ns_does_not_define_namespace() {
	let (_, dbs) = new_ds("ns", "db", false).await.unwrap();
	let ses = Session::owner();

	let mut res = dbs
		.execute("USE NS nosuchns; INFO FOR NS; INFO FOR NS STRUCTURE; INFO FOR ROOT;", &ses, None)
		.await
		.unwrap();
	assert_eq!(res.len(), 4);

	let use_out = res.remove(0).output().unwrap().to_sql();
	assert_eq!(use_out, "{ database: NONE, namespace: 'nosuchns' }");

	let ns_out = res.remove(0).output().unwrap().to_sql();
	assert_eq!(ns_out, "{ accesses: {  }, buckets: {  }, databases: {  }, users: {  } }");

	let ns_struct_out = res.remove(0).output().unwrap().to_sql();
	assert_eq!(ns_struct_out, "{ accesses: [], buckets: [], databases: [], users: [] }");

	let mut root_val = res.remove(0).output().unwrap();
	crate::helpers::zero_volatile_system_block(&mut root_val);
	let root_out = root_val.to_sql();
	assert!(
		!root_out.contains("nosuchns"),
		"USE NS nosuchns; INFO FOR NS must not define nosuchns in INFO FOR ROOT: {root_out}",
	);
}

#[tokio::test]
async fn info_for_ns_without_selected_namespace() {
	let (_, dbs) = new_ds("ns", "db", false).await.unwrap();
	let ses = Session::owner();

	let mut res = dbs.execute("INFO FOR NS; INFO FOR NS STRUCTURE;", &ses, None).await.unwrap();
	assert_eq!(res.len(), 2);
	for _ in 0..2 {
		let err = res.remove(0).output().unwrap_err().to_string();
		assert!(err.contains("namespace"), "unexpected error: {err}");
	}
}
