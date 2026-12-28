//! The builtins only the SQL front ends lower into (`builtin_paths::is_internal`): SurrealQL text
//! cannot name them, the definitions the front ends store with calls of them still read back and
//! run, and MySQL `SLEEP()` is bound by the `sleep` capability.

use std::str::FromStr;
use std::sync::Arc;

use surrealdb_types::ToSql;

use crate::dbs::capabilities::{FuncTarget, Targets};
use crate::dbs::{Capabilities, Session};
use crate::kvs::{Datastore, QueryRequest, QuerySource};

fn session() -> Session {
	Session::owner().with_ns("test").with_db("app")
}

async fn datastore(capabilities: Capabilities) -> Arc<Datastore> {
	let ds = Datastore::builder()
		.with_auth(true)
		.with_capabilities(capabilities)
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

/// The result of the last statement of a request, as SurrealQL text, or the first error.
async fn run(ds: &Datastore, source: QuerySource<'_>) -> Result<String, String> {
	let session = session();
	let results =
		ds.run(QueryRequest::new(source, &session)).await.map_err(|error| error.to_string())?;
	let mut last = String::new();
	for result in results {
		last = result.result.map_err(|error| error.to_string())?.to_sql();
	}
	Ok(last)
}

#[tokio::test]
async fn surrealql_cannot_name_an_internal_builtin() {
	let ds = datastore(Capabilities::all()).await;
	for call in [
		"sql::check_fk_ref('n', false, NONE, 'c', a:1, 'absent')",
		"sql::check_fk_delete('n', false, a:1, 'b', 'c', 'm')",
		"sql::check_fk_tuple('n', false, a:1, ['p'], 'b', ['q'], 'm')",
		"sql::check_fk_tuple_delete('n', false, ['a', 'b'], [1], ['p'], ['q'], 'm')",
		"sql::foreign_key_checks()",
		"sql::generate_series(1, 3, 1)",
		"sql::mysql_sleep(0)",
		"sequence::setval('s', 0)",
		"sequence::advance_at_least('s', 1000)",
		"sequence::last_sequence()",
	] {
		let error = run(&ds, QuerySource::text(&format!("RETURN {call};")))
			.await
			.expect_err(&format!("`{call}` must not parse as SurrealQL"));
		assert!(error.contains("Invalid function/constant path"), "`{call}`: {error}");
	}
}

/// A syntax tree a caller builds without the parser (the RPC `run` method, GraphQL) is held to
/// the parser's rule: a call of an internal builtin, in any case and at any depth, is refused
/// before anything runs, while a tree calling an ordinary builtin runs.
#[tokio::test]
async fn a_built_syntax_tree_cannot_call_an_internal_builtin() {
	use crate::expr::{Expr, Function, FunctionCall, Literal};
	use crate::syn::{Query, TopLevelExpr};

	fn call(name: &str, arguments: Vec<Expr>) -> Expr {
		Expr::FunctionCall(Box::new(FunctionCall {
			receiver: Function::Normal(name.to_owned()),
			arguments,
		}))
	}
	fn ast(expr: Expr) -> Query {
		Query {
			expressions: vec![TopLevelExpr::Expr(expr)],
		}
	}
	let ds = datastore(Capabilities::all()).await;
	let len = call("string::len", vec![Expr::Literal(Literal::String("abc".into()))]);
	assert_eq!(run(&ds, QuerySource::Ast(ast(len))).await.as_deref(), Ok("3"));
	for name in
		["sql::check_fk_ref", "SQL::Check_Fk_Ref", "sql::generate_series", "sequence::setval"]
	{
		let error = run(&ds, QuerySource::Ast(ast(call(name, Vec::new()))))
			.await
			.expect_err(&format!("`{name}` must not be callable"));
		assert!(error.contains("Invalid function/constant path"), "`{name}`: {error}");
		// Nested in another call's argument.
		let nested = call("array::len", vec![call(name, Vec::new())]);
		let error = run(&ds, QuerySource::Ast(ast(nested)))
			.await
			.expect_err(&format!("`{name}` nested must not be callable"));
		assert!(error.contains("Invalid function/constant path"), "`{name}`: {error}");
	}
}

#[tokio::test]
async fn a_deferrable_foreign_key_still_checks_its_rows() {
	let ds = datastore(Capabilities::all()).await;
	for sql in [
		"CREATE TABLE parent (id integer PRIMARY KEY)",
		"CREATE TABLE child (id integer PRIMARY KEY, \
		 pid integer REFERENCES parent (id) DEFERRABLE INITIALLY IMMEDIATE)",
		"INSERT INTO parent (id) VALUES (1)",
		"INSERT INTO child (id, pid) VALUES (1, 1)",
	] {
		run(&ds, QuerySource::pgsql(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
	}
	let error = run(&ds, QuerySource::pgsql("INSERT INTO child (id, pid) VALUES (2, 9)"))
		.await
		.expect_err("a child naming no parent violates the foreign key");
	assert!(error.contains("violates foreign key constraint"), "{error}");
	// The same definition, read back from its stored text, guards a SurrealQL write too.
	let error = run(&ds, QuerySource::text("CREATE child:3 SET pid = parent:9;"))
		.await
		.expect_err("a SurrealQL write is held to the foreign key");
	assert!(error.contains("violates foreign key constraint"), "{error}");
	let error = run(&ds, QuerySource::pgsql("DELETE FROM parent WHERE id = 1"))
		.await
		.expect_err("a referenced parent cannot be deleted");
	assert!(error.contains("violates foreign key constraint"), "{error}");
}

/// The text a SurrealQL export of `ds` writes.
async fn export_text(ds: &Datastore) -> String {
	let (tx, rx) = crate::channel::bounded::<Vec<u8>>(16);
	let task = ds
		.export_with_config(&session(), tx, surrealdb_rpc::export::Config::default())
		.await
		.expect("the export starts");
	let collector = tokio::spawn(async move {
		let mut out = Vec::new();
		while let Ok(chunk) = rx.recv().await {
			out.extend_from_slice(&chunk);
		}
		out
	});
	task.await.expect("the export runs");
	String::from_utf8(collector.await.expect("the export is collected")).expect("UTF-8")
}

#[tokio::test]
async fn an_export_of_a_deferrable_foreign_key_imports_and_still_checks_its_rows() {
	let source = datastore(Capabilities::all()).await;
	for sql in [
		"CREATE TABLE parent (id integer PRIMARY KEY)",
		"CREATE TABLE child (id integer PRIMARY KEY, \
		 pid integer REFERENCES parent (id) DEFERRABLE INITIALLY IMMEDIATE)",
		"INSERT INTO parent (id) VALUES (1)",
	] {
		run(&source, QuerySource::pgsql(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
	}
	let dump = export_text(&source).await;
	assert!(dump.contains("sql::check_fk_"), "the dump holds the foreign-key checks:\n{dump}");

	let target = datastore(Capabilities::all()).await;
	for result in target.import(&dump, &session()).await.expect("the dump imports") {
		result.result.expect("an imported statement");
	}
	run(&target, QuerySource::pgsql("INSERT INTO child (id, pid) VALUES (1, 1)"))
		.await
		.expect("a child naming its parent is written");
	let error = run(&target, QuerySource::pgsql("INSERT INTO child (id, pid) VALUES (2, 9)"))
		.await
		.expect_err("a child naming no parent violates the foreign key");
	assert!(error.contains("violates foreign key constraint"), "{error}");
}

#[tokio::test]
async fn postgres_setval_and_generate_series_still_run() {
	let ds = datastore(Capabilities::all()).await;
	run(&ds, QuerySource::pgsql("CREATE SEQUENCE s")).await.expect("the sequence is created");
	assert_eq!(
		run(&ds, QuerySource::pgsql("SELECT setval('s', 41)")).await.as_deref(),
		Ok("[{ setval: 41 }]")
	);
	assert_eq!(
		run(&ds, QuerySource::pgsql("SELECT nextval('s')")).await.as_deref(),
		Ok("[{ nextval: 42 }]")
	);
	let rows = run(&ds, QuerySource::pgsql("SELECT count(*) FROM generate_series(1, 5)"))
		.await
		.expect("generate_series runs");
	assert!(rows.contains('5'), "{rows}");
}

#[tokio::test]
async fn mysql_sleep_is_bound_by_the_sleep_capability() {
	let allowed = datastore(Capabilities::all()).await;
	assert_eq!(
		run(&allowed, QuerySource::mysql("SELECT SLEEP(0)")).await.as_deref(),
		Ok("[{ sleep: 0 }]")
	);

	let denied = datastore(
		Capabilities::all()
			.without_functions(Targets::Some([FuncTarget::from_str("sleep").unwrap()].into())),
	)
	.await;
	let error = run(&denied, QuerySource::mysql("SELECT SLEEP(0)"))
		.await
		.expect_err("SLEEP() sleeps, so a denied `sleep` denies it");
	assert!(error.contains("Function 'sleep' is not allowed to be executed"), "{error}");
	let error =
		run(&denied, QuerySource::text("RETURN sleep(0s);")).await.expect_err("`sleep` is denied");
	assert!(error.contains("Function 'sleep' is not allowed to be executed"), "{error}");
}
