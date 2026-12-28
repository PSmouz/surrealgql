//! The rows of the SQL metadata table across DDL, as a client sees them: a row is written at the
//! version this release writes, a row of a version it does not read describes nothing, and
//! dropping a table removes its rows and the rows of no other table.

use std::sync::Arc;

use surrealdb_core::kvs::Datastore;
use surrealdb_sqlplan::catalog::metadata::WRITE_VERSION;

use super::check_constraints::{connect, metadata_ids, run, start_server_on, surreal};

fn table(name: &str) -> String {
	format!(
		"CREATE TABLE \"{name}\" (\"id\" integer PRIMARY KEY, \"v\" integer, \
		 CONSTRAINT \"c\" CHECK (\"v\" < 9), CONSTRAINT \"d\" CHECK (\"v\" > 0))"
	)
}

#[tokio::test]
async fn a_row_is_written_at_the_write_version() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	run(&mut stream, &table("t")).await;
	let versions = source
		.execute(
			"RETURN array::distinct((SELECT VALUE version FROM __sql_metadata))",
			&super::check_constraints::owner(),
			None,
		)
		.await
		.expect("the query runs");
	let versions = versions[0].result.clone().expect("the versions");
	assert_eq!(surrealdb_types::ToSql::to_sql(&versions), format!("[{}]", WRITE_VERSION.number()));
	shutdown.cancel();
}

#[tokio::test]
async fn dropping_a_table_removes_its_rows_and_not_those_of_a_table_whose_name_starts_with_it() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	for name in ["a", "ab", "é", "a b"] {
		run(&mut stream, &table(name)).await;
	}
	assert_eq!(metadata_ids(&source).await.len(), 8);

	run(&mut stream, "DROP TABLE \"a\"").await;
	assert_eq!(
		metadata_ids(&source).await,
		[
			"__sql_metadata:['event', 'a b', 'c']",
			"__sql_metadata:['event', 'a b', 'd']",
			"__sql_metadata:['event', 'ab', 'c']",
			"__sql_metadata:['event', 'ab', 'd']",
			"__sql_metadata:['event', 'é', 'c']",
			"__sql_metadata:['event', 'é', 'd']",
		]
	);
	run(&mut stream, "DROP TABLE \"é\"").await;
	run(&mut stream, "DROP TABLE \"ab\"").await;
	assert_eq!(metadata_ids(&source).await.len(), 2);
	run(&mut stream, "DROP TABLE \"a b\"").await;
	assert!(metadata_ids(&source).await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_row_of_a_version_this_release_does_not_read_is_a_plain_object_and_breaks_nothing() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	run(&mut stream, &table("t")).await;
	let listed = |sql: &'static str| {
		let source = Arc::clone(&source);
		async move {
			let rows = source
				.execute(sql, &super::check_constraints::owner(), None)
				.await
				.expect("the query runs");
			surrealdb_types::ToSql::to_sql(&rows[0].result.clone().expect("rows"))
		}
	};
	assert_eq!(
		super::check_constraints::rows(&mut stream, CHECKS_OF_T).await.len(),
		2,
		"both checks are listed"
	);

	// A release newer than this one rewrote the row of `c` at a version this one does not know.
	surreal(
		&source,
		"UPDATE __sql_metadata:['event', 't', 'c'] SET version = 999, payload.definition = 'CHECK \
		 (v < 1)', payload.added = [1, 2] RETURN NONE",
	)
	.await;
	let after = super::check_constraints::rows(&mut stream, CHECKS_OF_T).await;
	assert_eq!(after.len(), 1, "the check of a row this release cannot read is a plain event");
	assert_eq!(after[0][0], super::check_constraints::some("d"));
	assert!(
		listed("SELECT VALUE version FROM __sql_metadata:['event', 't', 'c']")
			.await
			.contains("999"),
		"reading a row does not rewrite it"
	);

	// Dropping the table still removes the row whatever its version.
	run(&mut stream, "DROP TABLE \"t\"").await;
	assert!(metadata_ids(&source).await.is_empty());
	shutdown.cancel();
}

/// The names of the checks of the table `t`, as `pg_constraint` lists them.
const CHECKS_OF_T: &str = "SELECT \"cnst\".\"conname\" FROM \"pg_constraint\" \"cnst\" \
	INNER JOIN \"pg_class\" \"t\" ON \"t\".\"oid\" = \"cnst\".\"conrelid\" \
	WHERE \"t\".\"relname\" = 't' AND \"cnst\".\"contype\" = 'c' ORDER BY \"cnst\".\"conname\"";
