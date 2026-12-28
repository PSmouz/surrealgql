//! A MySQL statement over a table of another database of the namespace runs in that database, for a
//! session allowed into it, and reaches nothing the session could not.

use std::sync::Arc;

use surrealdb_types::{ToSql, Value};

use crate::dbs::Session;
use crate::iam::{Level, Role};
use crate::kvs::TransactionType::Write;
use crate::kvs::{Datastore, QueryRequest, QuerySource};

fn owner(db: &str) -> Session {
	Session::owner().with_ns("test").with_db(db)
}

/// A datastore with the databases `app` and `other` in the namespace `test`.
async fn datastore() -> Arc<Datastore> {
	let ds = Datastore::builder()
		.with_auth(true)
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	let setup = "DEFINE NAMESPACE test; DEFINE DATABASE app; DEFINE DATABASE other;
		DEFINE TABLE kept SCHEMALESS;";
	for result in ds.execute(setup, &owner("app"), None).await.expect("the setup runs") {
		result.result.expect("a setup statement");
	}
	ds
}

/// What a MySQL request for `sql` as `session` answers, rendered when it is an error.
async fn mysql(ds: &Datastore, session: &Session, sql: &str) -> Result<(), String> {
	let results = ds
		.run(QueryRequest::new(QuerySource::mysql(sql), session))
		.await
		.map_err(|error| error.to_string())?;
	for result in results {
		result.result.map_err(|error| error.to_string())?;
	}
	Ok(())
}

/// What a MySQL request for `sql` as `session` answers: the rows of its last statement, rendered,
/// or the error.
async fn answer(ds: &Datastore, session: &Session, sql: &str) -> Result<String, String> {
	let results = ds
		.run(QueryRequest::new(QuerySource::mysql(sql), session))
		.await
		.map_err(|error| error.to_string())?;
	let mut last = String::new();
	for result in results {
		last = result.result.map_err(|error| error.to_string())?.to_sql();
	}
	Ok(last)
}

/// The rows of the table `table` of the database `db`, read in SurrealQL.
async fn rows(ds: &Datastore, db: &str, table: &str) -> String {
	let mut results = ds
		.execute(&format!("SELECT id, n FROM {table} ORDER BY id"), &owner(db), None)
		.await
		.expect("the rows are read");
	results.remove(0).result.expect("the rows are read").to_sql()
}

/// The tables of the database `db` of the namespace `test`.
async fn tables(ds: &Datastore, db: &str) -> Vec<String> {
	let mut results = ds.execute("INFO FOR DB", &owner(db), None).await.expect("the info runs");
	let Value::Object(info) = results.remove(0).result.expect("the info is read") else {
		panic!("INFO FOR DB answers an object");
	};
	let Some(Value::Object(tables)) = info.get("tables") else {
		panic!("INFO FOR DB lists tables");
	};
	tables
		.keys()
		.filter(|name| name.as_str() != surrealdb_sqlplan::catalog::metadata::TABLE)
		.cloned()
		.collect()
}

/// The databases of the namespace `test`.
async fn databases(ds: &Datastore) -> Vec<String> {
	let mut results = ds.execute("INFO FOR NS", &owner("app"), None).await.expect("the info runs");
	let Value::Object(info) = results.remove(0).result.expect("the info is read") else {
		panic!("INFO FOR NS answers an object");
	};
	let Some(Value::Object(databases)) = info.get("databases") else {
		panic!("INFO FOR NS lists databases");
	};
	databases.keys().cloned().collect()
}

#[tokio::test]
async fn a_table_is_created_and_dropped_in_the_database_it_names() {
	let ds = datastore().await;
	let session = owner("app");
	mysql(&ds, &session, "CREATE TABLE other.t (id INT PRIMARY KEY, n INT)")
		.await
		.expect("created");
	assert_eq!(tables(&ds, "other").await, ["t"]);
	assert_eq!(tables(&ds, "app").await, ["kept"]);
	// The session the request ran for keeps its database.
	assert_eq!(session.db.as_deref(), Some("app"));
	mysql(&ds, &session, "DROP TABLE other.t").await.expect("dropped");
	assert!(tables(&ds, "other").await.is_empty());
	assert_eq!(tables(&ds, "app").await, ["kept"]);
	mysql(&ds, &session, "DROP TABLE IF EXISTS other.t").await.expect("dropped when missing");
}

#[tokio::test]
async fn a_key_refers_to_a_table_of_the_database_the_table_is_created_in() {
	let ds = datastore().await;
	let session = owner("app");
	mysql(&ds, &session, "CREATE TABLE other.p (id INT PRIMARY KEY)").await.expect("parent");
	mysql(
		&ds,
		&session,
		"CREATE TABLE other.c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id))",
	)
	.await
	.expect("a key to a table of the database of the new table");
	// `kept` is a table of `app`, not of `other`.
	let refused = mysql(
		&ds,
		&session,
		"CREATE TABLE other.d (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES kept (id))",
	)
	.await
	.expect_err("a key to a table of another database");
	assert!(refused.contains("referenced table 'kept'"), "{refused}");
	assert_eq!(tables(&ds, "other").await, ["c", "p"]);
}

#[tokio::test]
async fn a_database_that_does_not_exist_is_not_created() {
	let ds = datastore().await;
	let session = owner("app");
	let refused = mysql(&ds, &session, "CREATE TABLE nodb.t (id INT PRIMARY KEY)")
		.await
		.expect_err("unknown database");
	assert!(refused.contains("nodb"), "{refused}");
	assert!(mysql(&ds, &session, "DROP TABLE nodb.t").await.is_err());
	// `DROP TABLE IF EXISTS` of a table of a missing database does nothing, as in MySQL.
	mysql(&ds, &session, "DROP TABLE IF EXISTS nodb.t").await.expect("nothing to drop");
	let databases = databases(&ds).await;
	assert!(!databases.contains(&"nodb".to_owned()), "{databases:?}");
}

#[tokio::test]
async fn a_session_of_one_database_is_refused_another() {
	let ds = datastore().await;
	let session =
		Session::for_level(Level::Database("test".to_owned(), "app".to_owned()), Role::Owner)
			.with_ns("test")
			.with_db("app");
	let refused = mysql(&ds, &session, "CREATE TABLE other.t (id INT PRIMARY KEY)")
		.await
		.expect_err("another database");
	assert!(refused.contains("permission to change to the other database"), "{refused}");
	// Nor does the refusal tell whether the database exists.
	let refused = mysql(&ds, &session, "CREATE TABLE nodb.t (id INT PRIMARY KEY)")
		.await
		.expect_err("a database that does not exist");
	assert!(refused.contains("permission to change to the nodb database"), "{refused}");
	assert!(mysql(&ds, &session, "DROP TABLE IF EXISTS other.t").await.is_err());
	assert!(tables(&ds, "other").await.is_empty());
	// Its own database stays open to it.
	mysql(&ds, &session, "CREATE TABLE app.mine (id INT PRIMARY KEY)").await.expect("its own");
	assert_eq!(tables(&ds, "app").await, ["kept", "mine"]);
}

#[tokio::test]
async fn a_session_of_the_namespace_reaches_its_databases_by_its_role() {
	let ds = datastore().await;
	let editor = Session::for_level(Level::Namespace("test".to_owned()), Role::Editor)
		.with_ns("test")
		.with_db("app");
	mysql(&ds, &editor, "CREATE TABLE other.t (id INT PRIMARY KEY)").await.expect("an editor");
	assert_eq!(tables(&ds, "other").await, ["t"]);
	let viewer = Session::for_level(Level::Namespace("test".to_owned()), Role::Viewer)
		.with_ns("test")
		.with_db("app");
	assert!(mysql(&ds, &viewer, "DROP TABLE other.t").await.is_err());
	assert_eq!(tables(&ds, "other").await, ["t"]);
	// A namespace of another name is out of reach whatever the role.
	let foreign = Session::for_level(Level::Namespace("elsewhere".to_owned()), Role::Owner)
		.with_ns("test")
		.with_db("app");
	assert!(mysql(&ds, &foreign, "DROP TABLE other.t").await.is_err());
	assert_eq!(tables(&ds, "other").await, ["t"]);
}

#[tokio::test]
async fn the_statement_of_another_database_is_the_only_one_of_its_request() {
	let ds = datastore().await;
	let session = owner("app");
	for sql in [
		"CREATE TABLE other.a (id INT PRIMARY KEY); SELECT 1",
		"SELECT 1; DROP TABLE IF EXISTS other.a",
		"DROP TABLE kept, other.a",
		"DROP TABLE other.a, nodb.b",
	] {
		let refused = mysql(&ds, &session, sql).await.expect_err(sql);
		assert!(refused.contains("unsupported statement"), "{sql}: {refused}");
	}
	assert!(tables(&ds, "other").await.is_empty());
	assert_eq!(tables(&ds, "app").await, ["kept"]);
}

#[tokio::test]
async fn a_request_that_cannot_change_database_refuses_the_table() {
	let ds = datastore().await;
	let session = owner("app");
	let txn = ds.transaction(Write).await.expect("a write transaction");
	let request = QueryRequest::new(
		QuerySource::mysql("CREATE TABLE other.t (id INT PRIMARY KEY)"),
		&session,
	)
	.with_optional_transaction(Some(Arc::clone(&txn)));
	let refused = ds.run(request).await.expect_err("inside a transaction").to_string();
	assert!(refused.contains("unsupported statement"), "{refused}");
	let _ = txn.cancel().await;
	assert!(tables(&ds, "other").await.is_empty());
}

/// A datastore whose database `other` holds the table `t` with the rows 1 and 2, and whose
/// database `app` holds the table `mine`.
async fn populated() -> Arc<Datastore> {
	let ds = datastore().await;
	let session = owner("app");
	mysql(&ds, &session, "CREATE TABLE other.t (id INT PRIMARY KEY, n INT)").await.expect("t");
	mysql(&ds, &session, "INSERT INTO other.t (id, n) VALUES (1, 10), (2, 20)")
		.await
		.expect("rows");
	mysql(&ds, &session, "CREATE TABLE mine (id INT PRIMARY KEY, n INT)").await.expect("mine");
	mysql(&ds, &session, "INSERT INTO mine (id, n) VALUES (7, 70)").await.expect("a row");
	ds
}

#[tokio::test]
async fn rows_of_a_table_of_another_database_are_read_and_written_there() {
	let ds = populated().await;
	let session = owner("app");
	assert_eq!(rows(&ds, "other", "t").await, "[{ id: t:1, n: 10i32 }, { id: t:2, n: 20i32 }]");
	assert_eq!(rows(&ds, "app", "mine").await, "[{ id: mine:7, n: 70i32 }]");
	let read = answer(&ds, &session, "SELECT n FROM other.t WHERE id = 2").await.expect("read");
	assert!(read.contains("20"), "{read}");
	mysql(&ds, &session, "UPDATE other.t SET n = 11 WHERE id = 1").await.expect("updated");
	mysql(&ds, &session, "DELETE FROM other.t WHERE id = 2").await.expect("deleted");
	assert_eq!(rows(&ds, "other", "t").await, "[{ id: t:1, n: 11i32 }]");
	mysql(&ds, &session, "TRUNCATE TABLE other.t").await.expect("truncated");
	assert_eq!(rows(&ds, "other", "t").await, "[]");
	// The database of the connection and the session it ran for are untouched.
	assert_eq!(rows(&ds, "app", "mine").await, "[{ id: mine:7, n: 70i32 }]");
	assert_eq!(session.db.as_deref(), Some("app"));
	// A table named in the connection's database still reads that database.
	let own = answer(&ds, &session, "SELECT n FROM mine").await.expect("its own");
	assert!(own.contains("70"), "{own}");
}

#[tokio::test]
async fn a_table_of_another_database_that_does_not_exist_is_refused_as_missing() {
	let ds = populated().await;
	let session = owner("app");
	for sql in [
		"SELECT * FROM other.nope",
		"INSERT INTO other.nope (id) VALUES (1)",
		"UPDATE other.nope SET n = 1",
		"DELETE FROM other.nope",
		"TRUNCATE TABLE other.nope",
		"SELECT * FROM other.t JOIN other.nope ON 1 = 1",
	] {
		let refused = mysql(&ds, &session, sql).await.expect_err(sql);
		assert!(refused.contains("Table 'other.nope' doesn't exist"), "{sql}: {refused}");
	}
	// MySQL reports the database of a statement over rows as unknown, and the table of a
	// `TRUNCATE TABLE` of it as missing.
	for sql in [
		"SELECT * FROM nodb.t",
		"INSERT INTO nodb.t (id) VALUES (1)",
		"UPDATE nodb.t SET n = 1",
		"DELETE FROM nodb.t",
	] {
		let refused = mysql(&ds, &session, sql).await.expect_err(sql);
		assert!(refused.contains("Unknown database 'nodb'"), "{sql}: {refused}");
	}
	let refused = mysql(&ds, &session, "TRUNCATE TABLE nodb.t").await.expect_err("truncate");
	assert!(refused.contains("Table 'nodb.t' doesn't exist"), "{refused}");
	assert!(!databases(&ds).await.contains(&"nodb".to_owned()));
	assert!(!tables(&ds, "other").await.contains(&"nope".to_owned()));
}

#[tokio::test]
async fn rows_of_a_database_the_session_is_not_allowed_into_are_not_read_or_written() {
	let ds = populated().await;
	let session =
		Session::for_level(Level::Database("test".to_owned(), "app".to_owned()), Role::Owner)
			.with_ns("test")
			.with_db("app");
	// A table that exists and one that does not are refused alike.
	let existing = mysql(&ds, &session, "SELECT * FROM other.t").await.expect_err("existing");
	let missing = mysql(&ds, &session, "SELECT * FROM other.nope").await.expect_err("missing");
	assert!(existing.contains("permission to change to the other database"), "{existing}");
	assert_eq!(existing, missing);
	for sql in [
		"INSERT INTO other.t (id, n) VALUES (3, 30)",
		"UPDATE other.t SET n = 0",
		"DELETE FROM other.t",
		"TRUNCATE TABLE other.t",
	] {
		let refused = mysql(&ds, &session, sql).await.expect_err(sql);
		assert!(refused.contains("permission to change to the other database"), "{sql}: {refused}");
	}
	assert_eq!(rows(&ds, "other", "t").await, "[{ id: t:1, n: 10i32 }, { id: t:2, n: 20i32 }]");
	// A session of the namespace is allowed into every database of it and holds there the rights
	// its role holds in its own.
	let viewer = Session::for_level(Level::Namespace("test".to_owned()), Role::Viewer)
		.with_ns("test")
		.with_db("app");
	let read = answer(&ds, &viewer, "SELECT n FROM other.t WHERE id = 1").await.expect("read");
	assert!(read.contains("10"), "{read}");
	let foreign = Session::for_level(Level::Namespace("elsewhere".to_owned()), Role::Owner)
		.with_ns("test")
		.with_db("app");
	assert!(mysql(&ds, &foreign, "SELECT n FROM other.t").await.is_err());
	assert!(mysql(&ds, &foreign, "DELETE FROM other.t").await.is_err());
	assert_eq!(rows(&ds, "other", "t").await, "[{ id: t:1, n: 10i32 }, { id: t:2, n: 20i32 }]");
}

#[tokio::test]
async fn a_single_statement_spans_multiple_databases_in_one_transaction() {
	let ds = populated().await;
	let session = owner("app");

	// Cross-DB join between `other.t` and unqualified `mine` (in `app`), and explicit `app.mine`.
	let joined = answer(
		&ds,
		&session,
		"SELECT other.t.n AS tn, mine.n AS mn FROM other.t JOIN mine ON other.t.id < mine.id ORDER BY other.t.id",
	)
	.await
	.expect("cross-db join");
	assert!(joined.contains("10") && joined.contains("70") && joined.contains("20"), "{joined}");

	let explicit = answer(
		&ds,
		&session,
		"SELECT other.t.id, app.mine.n FROM other.t JOIN app.mine ON other.t.id = 1",
	)
	.await
	.expect("explicit cross-db join");
	assert!(explicit.contains("70"), "{explicit}");

	// Cross-DB IN subquery.
	let subq = answer(
		&ds,
		&session,
		"SELECT id FROM other.t WHERE n < (SELECT max(n) FROM mine) ORDER BY id",
	)
	.await
	.expect("cross-db subquery");
	assert!(subq.contains("1") && subq.contains("2"), "{subq}");

	// DATABASE() still reports the connection's active database (`app`), not `other`.
	let db_fn = answer(&ds, &session, "SELECT DATABASE() AS db, n FROM other.t WHERE id = 1")
		.await
		.expect("DATABASE() on foreign table");
	assert!(db_fn.contains("'app'") && db_fn.contains("10"), "{db_fn}");

	// Connection-local `information_schema.tables` joins with a foreign table cleanly.
	let info_join = answer(
		&ds,
		&session,
		"SELECT t.n FROM information_schema.tables AS s JOIN other.t AS t ON 1 = 1 WHERE s.table_name = 'mine' ORDER BY t.id",
	)
	.await
	.expect("information_schema join foreign table");
	assert!(info_join.contains("10") && info_join.contains("20"), "{info_join}");

	// Cross-DB INSERT ... SELECT from `mine` (in `app`) into `other.t`.
	mysql(&ds, &session, "INSERT INTO other.t (id, n) SELECT id, n FROM mine")
		.await
		.expect("cross-db insert select");
	assert_eq!(
		rows(&ds, "other", "t").await,
		"[{ id: t:1, n: 10i32 }, { id: t:2, n: 20i32 }, { id: t:7, n: 70i32 }]"
	);
	assert_eq!(rows(&ds, "app", "mine").await, "[{ id: mine:7, n: 70i32 }]");
}

#[tokio::test]
async fn a_statement_in_another_database_is_the_only_statement_of_its_request() {
	let ds = populated().await;
	let session = owner("app");
	for sql in [
		"SELECT 1; SELECT * FROM other.t",
		"DELETE FROM other.t; SELECT 1",
		"SET @a = 1; UPDATE other.t SET n = @a",
	] {
		let refused = mysql(&ds, &session, sql).await.expect_err(sql);
		assert!(refused.contains("unsupported statement"), "{sql}: {refused}");
	}
	// Inside a caller transaction, a cross-database DML statement participates in that
	// transaction and rolls back atomically when canceled.
	let txn = ds.transaction(Write).await.expect("a write transaction");
	let request = QueryRequest::new(QuerySource::mysql("DELETE FROM other.t"), &session)
		.with_optional_transaction(Some(Arc::clone(&txn)));
	let results = ds.run(request).await.expect("cross-db delete inside caller transaction");
	for result in results {
		result.result.expect("delete result");
	}
	let _ = txn.cancel().await;
	assert_eq!(rows(&ds, "other", "t").await, "[{ id: t:1, n: 10i32 }, { id: t:2, n: 20i32 }]");
}
