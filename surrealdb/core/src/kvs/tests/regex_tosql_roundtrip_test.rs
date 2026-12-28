//! End-to-end verification that regex literals with character-class and inline
//! combinations of `\\` and `\/` round-trip through `ToSql` across stored
//! schema definitions (`DEFINE FUNCTION`, `DEFINE FIELD`, `DEFINE EVENT`,
//! `DEFINE TABLE`, `DEFINE ACCESS`, `DEFINE API`, `DEFINE INDEX`,
//! `DEFINE PARAM`), `INFO FOR DB`, `INFO FOR TABLE`, and database export/import.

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
		.unwrap_or_else(|e| panic!("execute failed for `{sql}`: {e}"))
		.into_iter()
		.map(|response| {
			response.result.unwrap_or_else(|e| panic!("statement failed in `{sql}`: {e}"))
		})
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

fn collect_info_strings(v: &Value, out: &mut String) {
	if let Value::String(s) = v {
		out.push_str(s);
		out.push('\n');
	} else if let Value::Object(obj) = v {
		for val in obj.values() {
			collect_info_strings(val, out);
		}
	}
}

#[tokio::test]
async fn stored_definitions_info_and_export_round_trip_regex_slash_and_backslash_escapes() {
	let ds = new_ds().await;
	let ses = Session::owner().with_ns("test").with_db("test");

	run(
		&ds,
		&ses,
		r#"DEFINE NAMESPACE test;
		DEFINE DATABASE test;

		DEFINE PARAM $sep VALUE /x[\\\/]y/;

		DEFINE FUNCTION fn::a1($s: string) {
			RETURN string::replace($s, /x[\\\/]y/, '-');
		};
		DEFINE FUNCTION fn::only_slash($s: string) {
			RETURN string::replace($s, /[\/]/, '-');
		};
		DEFINE FUNCTION fn::double_bs_slash($s: string) {
			RETURN string::replace($s, /[\\\\\/]/, '-');
		};
		DEFINE FUNCTION fn::outside_class($s: string) {
			RETURN string::replace($s, /a\\[\/]b/, '-');
		};
		DEFINE FUNCTION fn::inline_pair($s: string) {
			RETURN string::replace($s, /a\\\/b/, '-');
		};

		DEFINE TABLE item SCHEMAFULL
			PERMISSIONS FOR select WHERE type::is_string(raw) AND (string::matches(raw, /x[\\\/]y/) OR raw = 'keep');
		DEFINE FIELD raw ON item TYPE string DEFAULT 'x/y'
			ASSERT string::matches($value, /x[\\\/]y/) OR $value = 'keep';
		DEFINE FIELD norm ON item TYPE string VALUE string::replace($value, /x[\\\/]y/, '-');
		DEFINE FIELD comp ON item COMPUTED string::replace(raw ?? '', /x[\\\/]y/, '_');
		DEFINE INDEX idx_where ON item COUNT WHERE type::is_string(raw) AND string::matches(raw, /x[\\\/]y/);

		DEFINE TABLE audit SCHEMALESS;
		DEFINE EVENT on_item ON TABLE item
			WHEN $event = 'CREATE' AND type::is_string($after.raw) AND string::matches($after.raw, /x[\\\/]y/)
			THEN (CREATE audit SET cleaned = string::replace($after.raw, /x[\\\/]y/, ':'));

		DEFINE TABLE matched_view AS
			SELECT norm, comp FROM item WHERE type::is_string(raw) AND string::matches(raw, /x[\\\/]y/);

		DEFINE ACCESS acct ON DATABASE TYPE RECORD
			SIGNUP (CREATE audit SET cleaned = string::replace($p, /x[\\\/]y/, '-'))
			SIGNIN (SELECT * FROM audit WHERE type::is_string(cleaned) AND string::matches(cleaned, /x[\\\/]y/))
			WITH JWT ALGORITHM HS256 KEY 'test-secret-key';

		DEFINE API '/norm' FOR get THEN {
			RETURN {
				status: 200,
				body: string::replace('x\\y', /x[\\\/]y/, '-'),
			};
		};

		CREATE item:slash SET raw = 'x/y', norm = 'x/y';
		CREATE item:backslash SET raw = 'x\\y', norm = 'x\\y';
		CREATE item:plain SET raw = 'keep', norm = 'keep';"#,
	)
	.await;

	let mut db_info = String::new();
	collect_info_strings(&run(&ds, &ses, "INFO FOR DB;").await.remove(0), &mut db_info);
	assert!(db_info.contains(r"/x[\\\/]y/"), "INFO FOR DB missing `/x[\\\\\\/]y/`: {db_info}");
	assert!(db_info.contains(r"/[\/]/"), "INFO FOR DB missing `/[\\/]/`: {db_info}");
	assert!(db_info.contains(r"/[\\\\\/]/"), "INFO FOR DB missing `/[\\\\\\\\\\/]/`: {db_info}");
	assert!(db_info.contains(r"/a\\[\/]b/"), "INFO FOR DB missing `/a\\\\[\\/]b/`: {db_info}");
	assert!(db_info.contains(r"/a\\\/b/"), "INFO FOR DB missing `/a\\\\\\/b/`: {db_info}");

	let mut tb_info = String::new();
	collect_info_strings(&run(&ds, &ses, "INFO FOR TABLE item;").await.remove(0), &mut tb_info);
	assert!(tb_info.contains(r"/x[\\\/]y/"), "INFO FOR TABLE missing `/x[\\\\\\/]y/`: {tb_info}");

	let verify_behaviour = |ds: Arc<Datastore>, ses: Session| async move {
		let results = run(
			&ds,
			&ses,
			r#"RETURN [
				string::matches('x/y', $sep),
				string::matches('x\\y', $sep),
				string::matches('xay', $sep),
			];
			RETURN [
				fn::a1('x/y'),
				fn::a1('x\\y'),
				fn::a1('xay'),
				fn::only_slash('a/b\\c'),
				fn::double_bs_slash('a\\b/c'),
			];
			RETURN [
				fn::outside_class('a\\/b'),
				fn::inline_pair('a\\/b'),
			];
			SELECT norm, comp FROM item ORDER BY id;
			SELECT VALUE cleaned FROM audit ORDER BY cleaned;
			SELECT norm, comp FROM matched_view ORDER BY norm;"#,
		)
		.await;

		let sql_results: Vec<String> = results.into_iter().map(|v| v.to_sql()).collect();
		assert_eq!(
			sql_results,
			vec![
				"[true, true, false]",
				"['-', '-', 'xay', 'a-b\\\\c', 'a-b-c']",
				"['-', '-']",
				"[{ comp: '_', norm: '-' }, { comp: 'keep', norm: 'keep' }, { comp: '_', norm: '-' }]",
				"[':', ':']",
				"[{ comp: '_', norm: '-' }, { comp: '_', norm: '-' }]",
			]
		);
	};

	verify_behaviour(Arc::clone(&ds), ses.clone()).await;

	let dump = export_text(&ds, &ses).await;
	assert!(dump.contains(r"/x[\\\/]y/"), "EXPORT missing `/x[\\\\\\/]y/`: {dump}");
	assert!(dump.contains(r"/[\/]/"), "EXPORT missing `/[\\/]/`: {dump}");
	assert!(dump.contains(r"/[\\\\\/]/"), "EXPORT missing `/[\\\\\\\\\\/]/`: {dump}");
	assert!(dump.contains(r"/a\\[\/]b/"), "EXPORT missing `/a\\\\[\\/]b/`: {dump}");
	assert!(dump.contains(r"/a\\\/b/"), "EXPORT missing `/a\\\\\\/b/`: {dump}");

	// Exports redact symmetric JWT keys on `DEFINE ACCESS`; substitute a real key
	// so `DEFINE ACCESS acct` restores alongside the rest of the dump.
	let restorable = dump.replace(crate::catalog::schema::REDACTED, "test-secret-key");

	let restored_ds = new_ds().await;
	let restored_ses = Session::owner().with_ns("restored").with_db("restored");
	run(&restored_ds, &restored_ses, "DEFINE NAMESPACE restored; DEFINE DATABASE restored;").await;
	for response in restored_ds.import(&restorable, &restored_ses).await.unwrap() {
		response.result.unwrap();
	}

	let mut restored_info = String::new();
	collect_info_strings(
		&run(&restored_ds, &restored_ses, "INFO FOR DB;").await.remove(0),
		&mut restored_info,
	);
	assert!(
		restored_info.contains(r"/x[\\\/]y/"),
		"restored INFO FOR DB missing `/x[\\\\\\/]y/`: {restored_info}"
	);

	verify_behaviour(restored_ds, restored_ses).await;
}
