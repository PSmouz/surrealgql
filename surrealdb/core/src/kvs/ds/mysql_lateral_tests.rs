//! A MySQL `LEFT JOIN LATERAL` over a derived table that reads the row to its left answers one
//! row per row of the table on the left, as drizzle's relational queries read it.

use std::sync::Arc;

use surrealdb_types::ToSql;

use crate::dbs::Session;
use crate::kvs::{Datastore, QueryRequest, QuerySource};

fn session() -> Session {
	Session::owner().with_ns("test").with_db("app")
}

async fn datastore() -> Arc<Datastore> {
	let ds = Datastore::builder()
		.with_auth(true)
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE app;", &session(), None)
		.await
		.expect("the setup runs")
	{
		result.result.expect("a setup statement");
	}
	for sql in [
		"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))",
		"CREATE TABLE posts (id INT PRIMARY KEY, owner_id INT, content VARCHAR(20))",
		"INSERT INTO users (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		"INSERT INTO posts (id, owner_id, content) VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'z')",
	] {
		mysql(&ds, sql).await.expect(sql);
	}
	ds
}

async fn mysql(ds: &Datastore, sql: &str) -> Result<String, String> {
	let session = session();
	let results = ds
		.run(QueryRequest::new(QuerySource::mysql(sql), &session))
		.await
		.map_err(|error| error.to_string())?;
	let mut last = String::new();
	for result in results {
		last = result.result.map_err(|error| error.to_string())?.to_sql();
	}
	Ok(last)
}

#[tokio::test]
async fn a_lateral_count_is_answered_once_per_row_to_its_left() {
	let ds = datastore().await;
	let rows = mysql(
		&ds,
		"SELECT u.id, p.n FROM users u LEFT JOIN LATERAL \
		 (SELECT COUNT(*) AS n FROM posts x WHERE x.owner_id = u.id) p ON TRUE ORDER BY u.id",
	)
	.await
	.expect("the join runs");
	assert_eq!(rows, "[{ id: 1, n: 2 }, { id: 2, n: 1 }, { id: 3, n: 0 }]");
}

#[tokio::test]
async fn a_lateral_json_aggregate_lists_the_rows_of_the_row_to_its_left() {
	let ds = datastore().await;
	let rows = mysql(
		&ds,
		"SELECT u.id, p.data FROM users u LEFT JOIN LATERAL \
		 (SELECT COALESCE(JSON_ARRAYAGG(JSON_ARRAY(x.id, x.content)), JSON_ARRAY()) AS data \
		 FROM posts x WHERE x.owner_id = u.id) p ON TRUE ORDER BY u.id",
	)
	.await
	.expect("the join runs");
	assert!(rows.contains("id: 3"), "{rows}");
	assert!(rows.contains("'x'") || rows.contains("\"x\""), "{rows}");
	assert_eq!(rows.matches("id:").count(), 3, "{rows}");
}

#[tokio::test]
async fn a_lateral_subquery_with_a_limit_reads_the_row_to_its_left() {
	let ds = datastore().await;
	let rows = mysql(
		&ds,
		"SELECT u.id, p.n FROM users u LEFT JOIN LATERAL (SELECT COUNT(*) AS n FROM \
		 (SELECT * FROM posts x WHERE x.owner_id = u.id LIMIT 1) q) p ON TRUE ORDER BY u.id",
	)
	.await
	.expect("the join runs");
	assert_eq!(rows, "[{ id: 1, n: 1 }, { id: 2, n: 1 }, { id: 3, n: 0 }]");
}
