//! What a MySQL client reads of a table that declares no key, and of the defaults of its columns,
//! from tables that earlier requests created.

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
	ds
}

/// The result of the last statement of a MySQL request for `sql`, as SurrealQL text, or the error.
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

async fn run(ds: &Datastore, statements: &[&str]) {
	for sql in statements {
		mysql(ds, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
}

#[tokio::test]
async fn a_table_that_declares_no_key_has_no_id_column() {
	let ds = datastore().await;
	run(
		&ds,
		&[
			"CREATE TABLE kl (a INT, b VARCHAR(5))",
			"INSERT INTO kl (a, b) VALUES (1, 'x'), (2, 'y')",
		],
	)
	.await;
	assert_eq!(
		mysql(&ds, "SELECT * FROM kl ORDER BY a").await.as_deref(),
		Ok("[{ a: 1i32, b: 'x' }, { a: 2i32, b: 'y' }]")
	);
	assert_eq!(
		mysql(&ds, "SELECT kl.* FROM kl WHERE a = 2").await.as_deref(),
		Ok("[{ a: 2i32, b: 'y' }]")
	);
	let error = mysql(&ds, "SELECT id FROM kl").await.expect_err("no such column");
	assert!(error.contains("id"), "{error}");
	let error = mysql(&ds, "SELECT a FROM kl WHERE id = 1").await.expect_err("no such column");
	assert!(error.contains("id"), "{error}");
	assert_eq!(
		mysql(
			&ds,
			"SELECT column_name, ordinal_position FROM information_schema.columns \
			 WHERE table_schema = DATABASE() AND table_name = 'kl' ORDER BY ordinal_position"
		)
		.await
		.as_deref(),
		Ok(
			"[{ column_name: 'a', ordinal_position: 1 }, { column_name: 'b', ordinal_position: 2 }]"
		)
	);
}

#[tokio::test]
async fn a_table_that_declares_its_key_keeps_it_as_a_column() {
	let ds = datastore().await;
	run(
		&ds,
		&[
			"CREATE TABLE kd (id INT PRIMARY KEY, a INT)",
			"CREATE TABLE kn (k INT PRIMARY KEY, a INT)",
			"INSERT INTO kd (id, a) VALUES (1, 10)",
			"INSERT INTO kn (k, a) VALUES (1, 10)",
		],
	)
	.await;
	assert_eq!(mysql(&ds, "SELECT * FROM kd").await.as_deref(), Ok("[{ a: 10i32, id: 1 }]"));
	assert_eq!(mysql(&ds, "SELECT id FROM kd").await.as_deref(), Ok("[{ id: 1 }]"));
	// A key named other than `id` is stored directly in record `id` and exposed as the column it
	// names, while `id` itself is not a column.
	assert_eq!(mysql(&ds, "SELECT * FROM kn").await.as_deref(), Ok("[{ a: 10i32, k: 1 }]"));
	let error = mysql(&ds, "SELECT id FROM kn").await.expect_err("no such column");
	assert!(error.contains("id"), "{error}");
}

#[tokio::test]
async fn information_schema_lists_the_default_of_a_column_as_mysql_does() {
	let ds = datastore().await;
	run(
		&ds,
		&["CREATE TABLE cd (id INT PRIMARY KEY, a INT DEFAULT 7, b VARCHAR(10) DEFAULT 'x', \
			 c TIMESTAMP DEFAULT CURRENT_TIMESTAMP, d DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3), \
			 e DATETIME(6) DEFAULT NOW(6), f TINYINT(1) DEFAULT 1, g DECIMAL(5,2) DEFAULT 3.50, \
			 h TEXT, i INT NOT NULL DEFAULT -3, j VARCHAR(5) DEFAULT '')"],
	)
	.await;
	let listed = mysql(
		&ds,
		"SELECT column_name, column_default, extra FROM information_schema.columns \
		 WHERE table_schema = DATABASE() AND table_name = 'cd' ORDER BY column_name",
	)
	.await
	.expect("listed");
	let expected = [
		"{ column_default: '7', column_name: 'a', extra: '' }",
		"{ column_default: 'x', column_name: 'b', extra: '' }",
		"{ column_default: 'CURRENT_TIMESTAMP', column_name: 'c', extra: 'DEFAULT_GENERATED' }",
		"{ column_default: 'CURRENT_TIMESTAMP(3)', column_name: 'd', extra: 'DEFAULT_GENERATED' }",
		"{ column_default: 'CURRENT_TIMESTAMP(6)', column_name: 'e', extra: 'DEFAULT_GENERATED' }",
		"{ column_default: '1', column_name: 'f', extra: '' }",
		"{ column_default: '3.50', column_name: 'g', extra: '' }",
		"{ column_default: NULL, column_name: 'h', extra: '' }",
		"{ column_default: '-3', column_name: 'i', extra: '' }",
		"{ column_default: NULL, column_name: 'id', extra: '' }",
		"{ column_default: '', column_name: 'j', extra: '' }",
	];
	assert_eq!(listed, format!("[{}]", expected.join(", ")));
}
