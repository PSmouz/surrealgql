//! The foreign keys that are not record links keep what the catalog knows of them in rows of the
//! metadata table, not in comments: the rows follow the DDL that defines the keys, a row describes
//! an object only while the object is there, and a dump and its import keep the keys working.

use std::sync::Arc;

use surrealdb_core::kvs::Datastore;
use tokio::net::TcpStream;

use super::check_constraints::{
	Cell, connect, export_text, metadata_ids, owner, refused, rows, run, some, start_server_on,
	surreal,
};

async fn prepare(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"parent\" (\"id\" integer PRIMARY KEY, \"a\" integer NOT NULL, \
		 \"b\" integer NOT NULL, CONSTRAINT \"UQ_parent\" UNIQUE (\"a\", \"b\"))",
	)
	.await;
	run(
		stream,
		"CREATE TABLE \"child\" (\"id\" integer PRIMARY KEY, \"x\" integer, \"y\" integer)",
	)
	.await;
}

async fn add_key(stream: &mut TcpStream) {
	run(
		stream,
		"ALTER TABLE \"child\" ADD CONSTRAINT \"FK_child\" FOREIGN KEY (\"x\", \"y\") \
		 REFERENCES \"parent\" (\"a\", \"b\") ON DELETE CASCADE",
	)
	.await;
}

/// The foreign keys of `table` as `pg_constraint` lists them: the name and the definition.
async fn keys(stream: &mut TcpStream, table: &str) -> Vec<Vec<Cell>> {
	rows(
		stream,
		&format!(
			"SELECT \"cnst\".\"conname\", pg_get_constraintdef(\"cnst\".\"oid\") \
			 FROM \"pg_constraint\" \"cnst\" \
			 INNER JOIN \"pg_class\" \"t\" ON \"t\".\"oid\" = \"cnst\".\"conrelid\" \
			 WHERE \"t\".\"relname\" = '{table}' AND \"cnst\".\"contype\" = 'f' \
			 ORDER BY \"cnst\".\"conname\""
		),
	)
	.await
}

/// The names of the indexes `pg_indexes` lists for `child`.
async fn listed_indexes(stream: &mut TcpStream) -> Vec<Vec<Cell>> {
	rows(
		stream,
		"SELECT \"indexname\" FROM \"pg_indexes\" WHERE \"tablename\" = 'child' \
		 ORDER BY \"indexname\"",
	)
	.await
}

const DEFINITION: &str = "FOREIGN KEY (x, y) REFERENCES parent(a, b) ON DELETE CASCADE";

#[tokio::test]
async fn the_rows_of_a_foreign_key_follow_the_ddl_that_defines_it() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	assert!(metadata_ids(&source).await.is_empty(), "no table before a feature needs one");

	add_key(&mut stream).await;
	assert_eq!(
		metadata_ids(&source).await,
		[
			"__sql_metadata:['event', 'child', 'FK_child']",
			"__sql_metadata:['index', 'child', 'fk_idx:FK_child']"
		]
	);
	assert_eq!(keys(&mut stream, "child").await, [[some("FK_child"), some(DEFINITION)]]);
	run(&mut stream, "INSERT INTO \"parent\" (\"id\", \"a\", \"b\") VALUES (1, 1, 2)").await;
	assert_eq!(
		refused(&mut stream, "INSERT INTO \"child\" (\"id\", \"x\", \"y\") VALUES (1, 5, 5)")
			.await
			.0,
		"23503"
	);

	run(&mut stream, "ALTER TABLE \"child\" DROP CONSTRAINT \"FK_child\"").await;
	assert!(metadata_ids(&source).await.is_empty(), "dropping a key removes its rows");
	assert!(keys(&mut stream, "child").await.is_empty());
	run(&mut stream, "INSERT INTO \"child\" (\"id\", \"x\", \"y\") VALUES (1, 5, 5)").await;
	run(&mut stream, "DELETE FROM \"child\"").await;

	add_key(&mut stream).await;
	run(&mut stream, "DROP TABLE \"child\"").await;
	assert!(metadata_ids(&source).await.is_empty(), "dropping a table removes its rows");
	run(&mut stream, "DELETE FROM \"parent\" WHERE \"id\" = 1").await;

	run(
		&mut stream,
		"CREATE TABLE \"child\" (\"id\" integer PRIMARY KEY, \"x\" integer, \"y\" integer, \
		 CONSTRAINT \"FK_child\" FOREIGN KEY (\"x\", \"y\") REFERENCES \"parent\" (\"a\", \"b\") \
		 ON DELETE CASCADE)",
	)
	.await;
	assert_eq!(metadata_ids(&source).await.len(), 2, "a table created with a key writes its rows");
	assert_eq!(keys(&mut stream, "child").await, [[some("FK_child"), some(DEFINITION)]]);
	run(&mut stream, "DROP TABLE \"parent\" CASCADE").await;
	assert!(keys(&mut stream, "child").await.is_empty(), "a cascading drop drops the key");
	shutdown.cancel();
}

#[tokio::test]
async fn a_row_describes_a_foreign_key_only_while_its_event_is_there() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	add_key(&mut stream).await;
	assert_eq!(keys(&mut stream, "child").await.len(), 1);

	surreal(&source, "REMOVE EVENT \"FK_child\" ON child").await;
	assert_eq!(
		metadata_ids(&source).await.len(),
		2,
		"a removal outside the SQL front end leaves the rows"
	);
	assert!(
		keys(&mut stream, "child").await.is_empty(),
		"a row whose event is gone describes nothing"
	);

	// The key defined again over the SQL front end starts with a row of its own.
	surreal(
		&source,
		"REMOVE EVENT \"fk_ref:5:child:FK_child\" ON parent; REMOVE INDEX \"fk_idx:FK_child\" ON child",
	)
	.await;
	run(
		&mut stream,
		"ALTER TABLE \"child\" ADD CONSTRAINT \"FK_child\" FOREIGN KEY (\"x\", \"y\") \
		 REFERENCES \"parent\" (\"a\", \"b\") ON DELETE SET NULL",
	)
	.await;
	assert_eq!(
		keys(&mut stream, "child").await,
		[[some("FK_child"), some("FOREIGN KEY (x, y) REFERENCES parent(a, b) ON DELETE SET NULL")]],
		"the earlier row is not inherited"
	);

	surreal(&source, "DEFINE EVENT \"plain\" ON child WHEN false THEN {}").await;
	assert_eq!(
		keys(&mut stream, "child").await.len(),
		1,
		"an event with no row is no key, and does not disturb the one that has a row"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn an_index_that_only_serves_a_key_is_hidden_only_while_its_row_is_there() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	add_key(&mut stream).await;
	assert_eq!(
		listed_indexes(&mut stream).await,
		[[some("child_pkey")]],
		"the lookup index is not listed"
	);

	surreal(&source, "DELETE __sql_metadata:['index', 'child', 'fk_idx:FK_child']").await;
	assert_eq!(
		listed_indexes(&mut stream).await,
		[[some("child_pkey")], [some("fk_idx:FK_child")]],
		"an index with no row is an index of the table"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_dump_and_its_import_keep_the_foreign_keys_working() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	add_key(&mut stream).await;
	run(&mut stream, "INSERT INTO \"parent\" (\"id\", \"a\", \"b\") VALUES (1, 1, 2)").await;
	let dump = export_text(&source).await;

	let target = Datastore::new("memory").await.expect("datastore");
	surreal(&target, "DEFINE NAMESPACE test; DEFINE DATABASE test").await;
	let session = owner();
	for response in target.import(&dump, &session).await.expect("the import runs") {
		response.result.unwrap_or_else(|error| panic!("{error}: {dump}"));
	}
	let (other, other_shutdown) = start_server_on(Arc::clone(&target)).await;
	let mut imported = connect(other).await;
	assert_eq!(
		keys(&mut imported, "child").await,
		keys(&mut stream, "child").await,
		"the imported database lists the key the dumped one lists: {dump}"
	);
	assert_eq!(keys(&mut imported, "child").await.len(), 1);
	assert_eq!(
		refused(&mut imported, "INSERT INTO \"child\" (\"id\", \"x\", \"y\") VALUES (1, 5, 5)")
			.await
			.0,
		"23503",
		"the imported key still refuses a row with no parent"
	);
	run(&mut imported, "INSERT INTO \"child\" (\"id\", \"x\", \"y\") VALUES (1, 1, 2)").await;
	run(&mut imported, "DELETE FROM \"parent\" WHERE \"id\" = 1").await;
	assert_eq!(
		rows(&mut imported, "SELECT count(*) FROM \"child\"").await,
		[[some("0")]],
		"the imported key still cascades"
	);
	run(&mut imported, "ALTER TABLE \"child\" DROP CONSTRAINT \"FK_child\"").await;
	assert!(metadata_ids(&target).await.is_empty());
	shutdown.cancel();
	other_shutdown.cancel();
}
