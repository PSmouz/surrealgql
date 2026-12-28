//! End-to-end verification that graph lookup clauses (`LIMIT`, `START`, etc.)
//! survive `ToSql` round-trips across stored definitions (`DEFINE FUNCTION`,
//! `DEFINE FIELD ... COMPUTED`), `INFO FOR DB`, `INFO FOR TABLE`, database
//! export, and re-import into a fresh datastore (GitHub Issue #1389).

#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use surrealdb_rpc::export::Config as ExportConfig;
use surrealdb_types::{ToSql, Value};

use crate::dbs::Session;
use crate::kvs::Datastore;

async fn new_ds() -> Arc<Datastore> {
	Datastore::builder().without_maintenance_tasks().build_with_path("memory").await.unwrap()
}

async fn run(ds: &Datastore, ses: &Session, sql: &str) -> Vec<Value> {
	ds.execute(sql, ses, None)
		.await
		.unwrap()
		.into_iter()
		.map(|response| response.result.unwrap())
		.collect()
}

async fn export_text(ds: &Datastore, ses: &Session) -> String {
	let (tx, rx) = crate::channel::bounded::<Vec<u8>>(16);
	let task = ds.export_with_config(ses, tx, ExportConfig::default()).await.unwrap();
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

#[tokio::test]
async fn stored_definitions_and_export_preserve_graph_clause_limit_and_start() {
	let ds = new_ds().await;
	let ses = Session::owner().with_ns("test").with_db("test");

	run(
		&ds,
		&ses,
		"DEFINE NAMESPACE test;
		 DEFINE DATABASE test;
		 CREATE person:one, post:a, post:b, post:c;
		 RELATE person:one->likes->post:a SET id = likes:1;
		 RELATE person:one->likes->post:b SET id = likes:2;
		 RELATE person:one->likes->post:c SET id = likes:3;
		 DEFINE FUNCTION fn::via_sql($p: record) { RETURN $p->(likes LIMIT 1 START 1); };
		 DEFINE FUNCTION fn::start_only($p: record) { RETURN $p->(likes START 1); };
		 DEFINE FIELD first ON person COMPUTED ->(likes LIMIT 1);
		 DEFINE FIELD skipped ON person COMPUTED ->(likes START 1);
		 DEFINE FIELD paged ON person COMPUTED ->(likes LIMIT 1 START 1);",
	)
	.await;

	// 1. INFO FOR DB and INFO FOR TABLE preserve LIMIT and START in rendered SQL.
	let db_info = run(&ds, &ses, "INFO FOR DB;").await.remove(0).to_sql();
	assert!(
		db_info.contains("$p->(likes LIMIT 1 START 1)"),
		"INFO FOR DB dropped LIMIT/START on fn::via_sql: {db_info}"
	);
	assert!(
		db_info.contains("$p->(likes START 1)"),
		"INFO FOR DB dropped START on fn::start_only: {db_info}"
	);

	let tb_info = run(&ds, &ses, "INFO FOR TABLE person;").await.remove(0).to_sql();
	assert!(
		tb_info.contains("COMPUTED ->(likes LIMIT 1)"),
		"INFO FOR TABLE dropped LIMIT on computed field `first`: {tb_info}"
	);
	assert!(
		tb_info.contains("COMPUTED ->(likes START 1)"),
		"INFO FOR TABLE dropped START on computed field `skipped`: {tb_info}"
	);
	assert!(
		tb_info.contains("COMPUTED ->(likes LIMIT 1 START 1)"),
		"INFO FOR TABLE dropped LIMIT/START on computed field `paged`: {tb_info}"
	);

	// 2. Stored function and computed fields apply LIMIT and START on execution.
	let check_execution = |ds: Arc<Datastore>, ses: Session| async move {
		let counts = run(
			&ds,
			&ses,
			"RETURN [
				array::len(fn::via_sql(person:one)),
				array::len(fn::start_only(person:one)),
				(SELECT VALUE array::len(first) FROM ONLY person:one),
				(SELECT VALUE array::len(skipped) FROM ONLY person:one),
				(SELECT VALUE array::len(paged) FROM ONLY person:one),
			];",
		)
		.await
		.remove(0);
		assert_eq!(counts.to_sql(), "[1, 2, 1, 2, 1]");

		let exact = run(
			&ds,
			&ses,
			"RETURN [
				fn::via_sql(person:one),
				fn::start_only(person:one),
				(SELECT first, skipped, paged FROM ONLY person:one),
			];",
		)
		.await
		.remove(0);
		assert_eq!(
			exact.to_sql(),
			"[[likes:2], [likes:2, likes:3], { first: [likes:1], paged: [likes:2], skipped: [likes:2, likes:3] }]"
		);
	};

	check_execution(Arc::clone(&ds), ses.clone()).await;

	// 3. Export preserves the clauses in the dump and replays cleanly on a fresh datastore.
	let dump = export_text(&ds, &ses).await;
	assert!(
		dump.contains("$p->(likes LIMIT 1 START 1)"),
		"export dropped LIMIT/START from DEFINE FUNCTION: {dump}"
	);
	assert!(
		dump.contains("COMPUTED ->(likes LIMIT 1)"),
		"export dropped LIMIT from DEFINE FIELD ... COMPUTED: {dump}"
	);
	assert!(
		dump.contains("COMPUTED ->(likes LIMIT 1 START 1)"),
		"export dropped LIMIT/START from DEFINE FIELD ... COMPUTED: {dump}"
	);

	let restored_ds = new_ds().await;
	let restored_ses = Session::owner().with_ns("restored").with_db("restored");
	run(&restored_ds, &restored_ses, "DEFINE NAMESPACE restored; DEFINE DATABASE restored;").await;
	run(&restored_ds, &restored_ses, &dump).await;

	check_execution(restored_ds, restored_ses).await;
}
