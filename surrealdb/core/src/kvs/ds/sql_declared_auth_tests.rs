//! Which sessions the SQL front ends describe the declared columns of a table to, under each
//! authentication setting of the datastore. The decision is [`Datastore::check`]'s, as it is for
//! the catalog views that list the tables.

use std::sync::Arc;

use surrealdb_sqlplan::{BinderCatalog, MemoryCatalog};

use crate::dbs::Session;
use crate::dbs::capabilities::{Capabilities, Targets};
use crate::kvs::Datastore;

/// A datastore with authentication `auth` and guest access `guests`, whose `test`/`test` database
/// has the schemafull table `emp` with the columns `name` and `note`.
async fn datastore(auth: bool, guests: bool) -> Arc<Datastore> {
	let capabilities =
		Capabilities::all().with_experimental(Targets::All).with_guest_access(guests);
	let ds = Datastore::builder()
		.with_capabilities(capabilities)
		.with_auth(auth)
		.build_with_path("memory")
		.await
		.expect("the datastore opens");
	let setup = "DEFINE NAMESPACE test; DEFINE DATABASE test;
		DEFINE TABLE emp SCHEMAFULL;
		DEFINE FIELD name ON emp TYPE string;
		DEFINE FIELD note ON emp TYPE option<string>;";
	let owner = Session::owner().with_ns("test").with_db("test");
	for result in ds.execute(setup, &owner, None).await.expect("the setup runs") {
		result.result.expect("a setup statement");
	}
	ds
}

fn anonymous_session() -> Session {
	Session::default().with_ns("test").with_db("test")
}

fn record_session() -> Session {
	Session::for_record(
		"test",
		"test",
		"access",
		surrealdb_types::Value::RecordId(surrealdb_types::RecordId::new("users", "alice")),
	)
}

/// The catalogs a session's `SELECT * FROM emp` is described by, in each dialect.
async fn catalogs(ds: &Datastore, session: &Session) -> Vec<(&'static str, MemoryCatalog)> {
	let mut catalogs = Vec::new();
	#[cfg(feature = "postgres")]
	{
		use surrealdb_pgsql::ast::stmt::Statement;
		let stmts =
			surrealdb_pgsql::parse_statements("SELECT * FROM emp").expect("the text parses");
		let Statement::Select(select) = &stmts[0] else {
			panic!("expected a SELECT");
		};
		let catalog = ds.pgsql_catalog(session, None, select).await.expect("the catalog is read");
		catalogs.push(("pgsql", catalog));
	}
	#[cfg(feature = "mysql")]
	{
		use surrealdb_mysql::ast::stmt::Statement;
		let stmts =
			surrealdb_mysql::parse_statements("SELECT * FROM emp").expect("the text parses");
		let Statement::Select(select) = &stmts[0] else {
			panic!("expected a SELECT");
		};
		let catalog = ds.mysql_catalog(session, None, select).await.expect("the catalog is read");
		catalogs.push(("mysql", catalog));
	}
	catalogs
}

/// The columns the catalog declares `emp` to have, or `None` when it does not describe the table
/// as one that declares all its columns.
fn declared_columns(catalog: &MemoryCatalog) -> Option<Vec<String>> {
	catalog.get_table(None, "emp").filter(|table| table.closed).map(|table| table.column_names())
}

fn declared() -> Option<Vec<String>> {
	Some(["id", "name", "note"].map(str::to_owned).to_vec())
}

/// With authentication disabled an anonymous session may view the definitions of tables, as
/// `INFO FOR DB` and the catalog views grant it, so it is told the columns a table declares. A
/// record session is not: authentication being disabled widens only what an anonymous session may
/// do.
#[tokio::test]
async fn an_anonymous_session_without_authentication_is_told_declared_columns() {
	let ds = datastore(false, false).await;
	for (who, session, expected) in
		[("anonymous", anonymous_session(), declared()), ("record user", record_session(), None)]
	{
		for (dialect, catalog) in catalogs(&ds, &session).await {
			assert_eq!(declared_columns(&catalog), expected, "{dialect}, {who}");
		}
	}
}

/// With authentication enabled neither a guest nor a record session may view the definitions of
/// tables, so neither is told the columns a table declares.
#[tokio::test]
async fn a_guest_or_record_session_with_authentication_is_not_told_declared_columns() {
	let ds = datastore(true, true).await;
	for (who, session) in [("guest", anonymous_session()), ("record user", record_session())] {
		for (dialect, catalog) in catalogs(&ds, &session).await {
			assert_eq!(declared_columns(&catalog), None, "{dialect}, {who}");
		}
	}
}
