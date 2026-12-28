//! What a run settles at the first row that reaches it or at group entry
//! ([`super::interp::CallSettled`], [`super::interp::State::settled_params`]) answers every later
//! row as the host would: a refused builtin raises at the first row that reaches it, never when
//! the statement starts, and a parameter answers the binding in force where each row reads it.

use std::str::FromStr;

use crate::dbs::Session;
use crate::dbs::capabilities::{Capabilities, FuncTarget, Targets};
use crate::kvs::{Builder, Datastore};

/// A datastore whose capabilities refuse `string::uppercase`, holding `t:1`..`t:3`.
async fn refusing() -> std::sync::Arc<Datastore> {
	let caps = Capabilities::all().without_functions(Targets::Some(
		[FuncTarget::from_str("string::uppercase").expect("a target")].into(),
	));
	let ds = Builder::new().with_capabilities(caps).build_with_path("memory").await.expect("opens");
	let define = "DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;";
	for response in ds.execute(define, &Session::owner(), None).await.expect("runs") {
		response.result.expect("defined");
	}
	answers(&ds, "CREATE t:1, t:2, t:3 CONTENT { name: 'AB', n: 1 }").await;
	ds
}

fn session() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

/// The outcome of each statement of `sql`, as SurrealQL or as the error's text.
async fn outcomes(ds: &Datastore, sql: &str) -> Vec<Result<String, String>> {
	use surrealdb_types::ToSql;
	ds.execute(sql, &session(), None)
		.await
		.expect("runs")
		.into_iter()
		.map(|response| response.result.map(|value| value.to_sql()).map_err(|e| e.to_string()))
		.collect()
}

/// The value of the last statement of `sql`, which must answer.
async fn answers(ds: &Datastore, sql: &str) -> String {
	let mut outcomes = outcomes(ds, sql).await;
	outcomes.pop().expect("a statement").unwrap_or_else(|e| panic!("{sql}: {e}"))
}

const REFUSED: &str = "Function 'string::uppercase' is not allowed to be executed";

#[tokio::test]
async fn a_refused_call_no_row_reaches_raises_nothing() {
	let ds = refusing().await;
	for sql in [
		"SELECT string::uppercase(name) FROM t WHERE false",
		"SELECT string::uppercase(name) FROM t LIMIT 0",
		"SELECT string::uppercase(name) FROM t WHERE n > 5",
		"SELECT * FROM t WHERE n > 5 AND string::uppercase(name) = 'X'",
	] {
		assert_eq!(answers(&ds, sql).await, "[]", "{sql}");
	}
}

#[tokio::test]
async fn a_refused_call_raises_at_every_row_and_run_that_reaches_it() {
	let ds = refusing().await;
	for _ in 0..2 {
		let outcome = outcomes(&ds, "SELECT string::uppercase(name) FROM t").await;
		assert_eq!(outcome, vec![Err(REFUSED.to_owned())]);
	}
	// A call the run found allowed beside it does not let the refused one through.
	let outcome =
		outcomes(&ds, "SELECT string::lowercase(name), string::uppercase(name) FROM t").await;
	assert_eq!(outcome, vec![Err(REFUSED.to_owned())]);
	// An error a row raises before it reaches the refused call is the statement's error.
	let outcome = outcomes(&ds, "SELECT string::uppercase(name) FROM t WHERE <int> name > 0").await;
	assert!(outcome[0].as_ref().is_err_and(|e| e != REFUSED), "{outcome:?}");
}

#[tokio::test]
async fn an_allowed_builtin_answers_every_row() {
	let ds = refusing().await;
	assert_eq!(
		answers(&ds, "SELECT VALUE string::lowercase(name) + <string> math::abs(n - 3) FROM t")
			.await,
		"['ab2', 'ab2', 'ab2']"
	);
	assert_eq!(answers(&ds, "SELECT VALUE count(0f / 0f) FROM t GROUP ALL").await, "[3]");
	// A builtin's own error over a row is raised as the host raises it.
	let outcome = outcomes(&ds, "SELECT VALUE math::abs(name) FROM t").await;
	assert!(outcome[0].as_ref().is_err_and(|e| e.contains("math::abs")), "{outcome:?}");
}

#[tokio::test]
async fn a_parameter_answers_the_binding_in_force_where_it_is_read() {
	let ds = refusing().await;
	let sql = "
		LET $scale = 10;
		LET $a = (SELECT VALUE n * $scale FROM t);
		LET $scale = 100;
		LET $b = (SELECT VALUE n * $scale FROM t);
		FOR $i IN [1, 2, 3] { CREATE log SET i = $i, v = (SELECT VALUE n * $i FROM ONLY t:1); };
		LET $c = (SELECT VALUE v FROM log ORDER BY i);
		RETURN [$a, $b, $c];
	";
	assert_eq!(answers(&ds, sql).await, "[[10, 10, 10], [100, 100, 100], [1, 2, 3]]");
	let sql = "SELECT VALUE (SELECT VALUE $parent.n * 2 FROM ONLY t:1) FROM t";
	assert_eq!(answers(&ds, sql).await, "[2, 2, 2]");
	let sql = "SELECT VALUE { LET $k = $this.n + 1; RETURN $k * 3; } FROM t";
	assert_eq!(answers(&ds, sql).await, "[6, 6, 6]");
}
