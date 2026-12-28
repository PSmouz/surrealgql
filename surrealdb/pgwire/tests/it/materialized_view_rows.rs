//! A materialized view keeps what the catalog knows of it (the tables it reads, the columns it
//! reads and the columns it selects) in a row of the metadata table, not in a comment: the row
//! follows the DDL that defines the view, it describes a table only while the table is there, a
//! table with no row is a plain table, and a dump and its import keep the view refreshing.

use std::sync::Arc;

use surrealdb_core::kvs::Datastore;
use tokio::net::TcpStream;

use super::check_constraints::{
	Cell, connect, export_text, metadata_ids, owner, refused, rows, run, some, start_server_on,
	surreal,
};

const ROW: &str = "__sql_metadata:['table', 'roster', 'roster']";

async fn prepare(stream: &mut TcpStream) {
	run(stream, "CREATE TABLE \"person\" (\"id\" integer PRIMARY KEY, \"name\" text NOT NULL)")
		.await;
	run(stream, "INSERT INTO \"person\" (\"id\", \"name\") VALUES (1, 'ann')").await;
}

async fn create_view(stream: &mut TcpStream) {
	run(stream, "CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"name\" FROM \"person\"").await;
}

/// The names `pg_matviews` lists.
async fn materialized_views(stream: &mut TcpStream) -> Vec<Vec<Cell>> {
	rows(stream, "SELECT \"matviewname\" FROM \"pg_matviews\" ORDER BY \"matviewname\"").await
}

/// The kind `pg_class` gives `roster`, none when it lists no relation of that name.
async fn relation_kind(stream: &mut TcpStream) -> Vec<Vec<Cell>> {
	rows(stream, "SELECT \"relkind\" FROM \"pg_class\" WHERE \"relname\" = 'roster'").await
}

#[tokio::test]
async fn the_row_of_a_materialized_view_follows_the_ddl_that_defines_it() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	assert!(metadata_ids(&source).await.is_empty(), "no table before a feature needs one");

	create_view(&mut stream).await;
	assert_eq!(metadata_ids(&source).await, [ROW]);
	assert_eq!(materialized_views(&mut stream).await, [[some("roster")]]);
	assert_eq!(relation_kind(&mut stream).await, [[some("m")]]);
	assert_eq!(
		rows(&mut stream, "SELECT \"name\" FROM \"roster\"").await,
		[[some("ann")]],
		"the view is filled when it is created"
	);

	run(&mut stream, "DROP MATERIALIZED VIEW \"roster\"").await;
	assert!(metadata_ids(&source).await.is_empty(), "dropping a view removes its row");
	assert!(materialized_views(&mut stream).await.is_empty());

	run(
		&mut stream,
		"CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"name\" FROM \"person\" WITH NO DATA",
	)
	.await;
	assert_eq!(metadata_ids(&source).await, [ROW], "a view with no data has a row as well");
	run(&mut stream, "REFRESH MATERIALIZED VIEW \"roster\"").await;
	assert_eq!(metadata_ids(&source).await, [ROW], "a refresh leaves the row as it is");
	assert_eq!(rows(&mut stream, "SELECT \"name\" FROM \"roster\"").await, [[some("ann")]]);

	run(&mut stream, "DROP TABLE \"person\" CASCADE").await;
	assert!(metadata_ids(&source).await.is_empty(), "a cascading drop removes the row");
	assert!(materialized_views(&mut stream).await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_row_describes_a_materialized_view_only_while_its_table_is_there() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	create_view(&mut stream).await;
	assert_eq!(materialized_views(&mut stream).await.len(), 1);

	surreal(&source, "REMOVE TABLE roster").await;
	assert_eq!(metadata_ids(&source).await, [ROW], "a removal outside the SQL front end leaves it");
	assert!(
		materialized_views(&mut stream).await.is_empty(),
		"a row whose table is gone describes nothing"
	);
	assert!(relation_kind(&mut stream).await.is_empty());

	// A table created over the name starts with no row, and so is a plain table.
	run(&mut stream, "CREATE TABLE \"roster\" (\"name\" text)").await;
	assert!(metadata_ids(&source).await.is_empty(), "the orphaned row is cleared");
	assert_eq!(relation_kind(&mut stream).await, [[some("r")]]);
	assert!(materialized_views(&mut stream).await.is_empty());
	run(&mut stream, "DROP TABLE \"roster\"").await;

	// A view created over the name starts with a row of its own.
	create_view(&mut stream).await;
	surreal(&source, "REMOVE TABLE roster").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"id\" FROM \"person\"").await;
	assert_eq!(metadata_ids(&source).await, [ROW]);
	surreal(
		&source,
		&format!(
			"LET $columns = (SELECT VALUE payload.columns FROM ONLY {ROW}); \
			 IF $columns != ['id'] {{ THROW 'the earlier row was inherited: ' + <string>$columns }}"
		),
	)
	.await;
	assert_eq!(rows(&mut stream, "SELECT \"id\" FROM \"roster\"").await, [[some("1")]]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_table_with_no_row_is_a_plain_table_though_a_function_would_fill_it() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	create_view(&mut stream).await;

	surreal(&source, &format!("DELETE {ROW}")).await;
	assert!(materialized_views(&mut stream).await.is_empty());
	assert_eq!(relation_kind(&mut stream).await, [[some("r")]], "it is listed as a table");
	let (_, message) = refused(&mut stream, "REFRESH MATERIALIZED VIEW \"roster\"").await;
	assert!(
		message.contains("is not a materialized view"),
		"it cannot be refreshed as a materialized view: {message}"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_dump_and_its_import_keep_the_materialized_view_refreshing() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare(&mut stream).await;
	create_view(&mut stream).await;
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
		materialized_views(&mut imported).await,
		[[some("roster")]],
		"the imported database lists the view the dumped one lists: {dump}"
	);
	assert_eq!(rows(&mut imported, "SELECT \"name\" FROM \"roster\"").await, [[some("ann")]]);

	run(&mut imported, "INSERT INTO \"person\" (\"id\", \"name\") VALUES (2, 'bob')").await;
	assert_eq!(
		rows(&mut imported, "SELECT count(*) FROM \"roster\"").await,
		[[some("1")]],
		"only a refresh changes the rows of the imported view"
	);
	run(&mut imported, "REFRESH MATERIALIZED VIEW \"roster\"").await;
	assert_eq!(
		rows(&mut imported, "SELECT \"name\" FROM \"roster\" ORDER BY \"name\"").await,
		[[some("ann")], [some("bob")]]
	);
	assert_eq!(
		refused(&mut imported, "DROP TABLE \"person\"").await.0,
		"2BP01",
		"the imported view still depends on the table it reads"
	);
	run(&mut imported, "DROP MATERIALIZED VIEW \"roster\"").await;
	assert!(metadata_ids(&target).await.is_empty());
	shutdown.cancel();
	other_shutdown.cancel();
}
