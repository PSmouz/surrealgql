use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_core::syn;
use surrealdb_types::Value;

use crate::helpers::new_ds;

#[tokio::test]
async fn txn_unconvertible_result_rewrites_prior_slots_and_runs_rest() -> Result<()> {
	use surrealdb_core::kvs::QueryRequest;
	use surrealdb_rpc::QueryStreamItem;

	let (_, dbs) = new_ds("test", "test", true).await?;
	let ses = Session::owner().with_ns("test").with_db("test");

	// An unconvertible closure result inside
	// BEGIN ... COMMIT must rewrite earlier slots in the transaction to
	// FailedTransaction, fail COMMIT, roll back writes, and still run
	// statements after COMMIT.
	let sql = "
		BEGIN;
		CREATE e:1 RETURN NONE;
		|$x| $x;
		COMMIT;
		CREATE d:1 RETURN NONE;
	";
	let mut res = dbs.execute(sql, &ses, None).await?;
	assert_eq!(res.len(), 5);
	assert_eq!(res.remove(0).result?, Value::None);
	let err1 = res.remove(0).result.expect_err("CREATE e:1 must be rewritten as rolled back");
	assert!(
		err1.message().contains("The query was not executed due to a failed transaction"),
		"unexpected slot [1] error: {err1:?}"
	);
	let err2 = res.remove(0).result.expect_err("closure result must fail conversion");
	assert!(
		err2.message().contains("Closure values cannot be converted to public value"),
		"unexpected slot [2] error: {err2:?}"
	);
	let err3 = res.remove(0).result.expect_err("COMMIT must fail after aborted transaction");
	assert!(
		err3.message().contains("Cannot COMMIT: the transaction was aborted due to a prior error"),
		"unexpected slot [3] error: {err3:?}"
	);
	assert_eq!(res.remove(0).result?, syn::value("[]").unwrap());

	let mut verify =
		dbs.execute("SELECT * FROM ONLY e:1; SELECT VALUE id FROM d;", &ses, None).await?;
	assert_eq!(verify.len(), 2);
	assert!(
		verify
			.remove(0)
			.result
			.expect_err("table e was rolled back")
			.message()
			.contains("The table 'e' does not exist")
	);
	assert_eq!(verify.remove(0).result?, syn::value("[d:1]").unwrap());

	dbs.execute("DEFINE TABLE a; DEFINE TABLE b;", &ses, None).await?;

	// Statements before the conversion failure get FailedTransaction, and
	// statements fast-forwarded between the failure and COMMIT get
	// CancelledTransaction, keeping result alignment intact.
	let sql_mid = "
		BEGIN;
		CREATE a:1 RETURN NONE;
		RETURN |$x| $x;
		CREATE a:2 RETURN NONE;
		COMMIT;
		SELECT VALUE id FROM a;
	";
	let mut res = dbs.execute(sql_mid, &ses, None).await?;
	assert_eq!(res.len(), 6);
	assert_eq!(res.remove(0).result?, Value::None);
	assert!(
		res.remove(0)
			.result
			.expect_err("slot [1]")
			.message()
			.contains("The query was not executed due to a failed transaction")
	);
	assert!(
		res.remove(0)
			.result
			.expect_err("slot [2]")
			.message()
			.contains("Closure values cannot be converted to public value")
	);
	assert!(
		res.remove(0)
			.result
			.expect_err("slot [3]")
			.message()
			.contains("The query was not executed due to a cancelled transaction")
	);
	assert!(
		res.remove(0)
			.result
			.expect_err("slot [4]")
			.message()
			.contains("Cannot COMMIT: the transaction was aborted due to a prior error")
	);
	assert_eq!(res.remove(0).result?, syn::value("[]").unwrap());

	// Over-deep value conversion failure inside BEGIN ... COMMIT rolls back
	// both writes and session LET bindings made inside the transaction.
	let sql_deep = "
		LET $at_cap = array::fold(array::range(0, 255), [], |$a, $_| [$a]);
		LET $keep = 'before';
		BEGIN;
		LET $keep = 'inside';
		CREATE b:1 RETURN NONE;
		[$at_cap];
		COMMIT;
		RETURN $keep;
		SELECT VALUE id FROM b;
	";
	let mut res = dbs.execute(sql_deep, &ses, None).await?;
	assert_eq!(res.len(), 9);
	assert_eq!(res.remove(0).result?, Value::None);
	assert_eq!(res.remove(0).result?, Value::None);
	assert_eq!(res.remove(0).result?, Value::None);
	assert!(
		res.remove(0)
			.result
			.expect_err("rolled-back LET")
			.message()
			.contains("The query was not executed due to a failed transaction")
	);
	assert!(
		res.remove(0)
			.result
			.expect_err("rolled-back CREATE")
			.message()
			.contains("The query was not executed due to a failed transaction")
	);
	assert!(
		res.remove(0).result.expect_err("over-deep result").message().contains("nested too deeply")
	);
	assert!(
		res.remove(0)
			.result
			.expect_err("COMMIT")
			.message()
			.contains("Cannot COMMIT: the transaction was aborted due to a prior error")
	);
	assert_eq!(res.remove(0).result?, Value::from_t("before".to_owned()));
	assert_eq!(res.remove(0).result?, syn::value("[]").unwrap());

	// BEGIN ... CANCEL after a conversion failure answers NONE for CANCEL and
	// runs subsequent statements.
	let sql_cancel = "
		BEGIN;
		CREATE c:1 RETURN NONE;
		|$x| $x;
		CANCEL;
		CREATE c:2 RETURN NONE;
		SELECT VALUE id FROM c;
	";
	let mut res = dbs.execute(sql_cancel, &ses, None).await?;
	assert_eq!(res.len(), 6);
	assert_eq!(res.remove(0).result?, Value::None);
	assert!(
		res.remove(0)
			.result
			.expect_err("rolled-back CREATE c:1")
			.message()
			.contains("The query was not executed due to a failed transaction")
	);
	assert!(
		res.remove(0)
			.result
			.expect_err("closure")
			.message()
			.contains("Closure values cannot be converted to public value")
	);
	assert_eq!(res.remove(0).result?, Value::None);
	assert_eq!(res.remove(0).result?, syn::value("[]").unwrap());
	assert_eq!(res.remove(0).result?, syn::value("[c:2]").unwrap());

	// Streaming execution (with held transactions) suppresses provisional rows
	// from rolled-back statements and delivers every post-COMMIT statement.
	let (tx, rx) = async_channel::bounded(32);
	let job = dbs.run_streaming(
		QueryRequest::new("BEGIN; CREATE s:1; |$x| $x; COMMIT; CREATE s:2 RETURN NONE;", &ses)
			.with_held_transactions(),
		tx,
	)?;
	assert_eq!(job.statement_count, 5);
	job.run.await?;

	let mut finished = Vec::new();
	let mut leaked_rows_for_s1 = false;
	while let Ok(item) = rx.recv().await {
		match item {
			QueryStreamItem::Rows {
				index,
				..
			}
			| QueryStreamItem::Value {
				index,
				..
			}
			| QueryStreamItem::Frame {
				index,
				..
			} => {
				if index == 1 {
					leaked_rows_for_s1 = true;
				}
			}
			QueryStreamItem::Finished {
				index,
				error,
				..
			} => {
				finished.push((index, error.map(|e| e.message().to_owned())));
			}
			QueryStreamItem::Trace {
				..
			} => {}
		}
	}
	assert!(!leaked_rows_for_s1, "rolled-back CREATE s:1 must not emit rows/value on stream");
	assert_eq!(finished.len(), 5);
	assert_eq!(finished[0], (0, None));
	assert!(
		finished[1]
			.1
			.as_deref()
			.is_some_and(|m| m.contains("The query was not executed due to a failed transaction"))
	);
	assert!(
		finished[2]
			.1
			.as_deref()
			.is_some_and(|m| m.contains("Closure values cannot be converted to public value"))
	);
	assert!(finished[3].1.as_deref().is_some_and(|m| {
		m.contains("Cannot COMMIT: the transaction was aborted due to a prior error")
	}));
	assert_eq!(finished[4], (4, None));

	let mut verify_s = dbs.execute("SELECT VALUE id FROM s;", &ses, None).await?;
	assert_eq!(verify_s.remove(0).result?, syn::value("[s:2]").unwrap());

	// Unheld streaming also delivers the rewritten Finished errors for prior
	// slots and continues through post-COMMIT statements.
	let (tx_u, rx_u) = async_channel::bounded(32);
	let job_u = dbs.run_streaming(
		QueryRequest::new("BEGIN; CREATE s:3; |$x| $x; COMMIT; CREATE s:4 RETURN NONE;", &ses),
		tx_u,
	)?;
	job_u.run.await?;
	let mut finished_u = Vec::new();
	while let Ok(item) = rx_u.recv().await {
		if let QueryStreamItem::Finished {
			index,
			error,
			..
		} = item
		{
			finished_u.push((index, error.map(|e| e.message().to_owned())));
		}
	}
	assert_eq!(finished_u, finished);
	let mut verify_s2 = dbs.execute("SELECT VALUE id FROM s ORDER BY id;", &ses, None).await?;
	assert_eq!(verify_s2.remove(0).result?, syn::value("[s:2, s:4]").unwrap());

	Ok(())
}

#[tokio::test]
async fn row_at_depth_cap_reads_through_if_and_block() -> Result<()> {
	let (_, dbs) = new_ds("test", "test", true).await?;
	let ses = Session::owner().with_ns("test").with_db("test");

	// Store `t:1` right at MAX_VALUE_DEPTH (record object = 1 + 255 nested arrays = 256).
	let setup = "
		CREATE t:1 SET f = array::fold(array::range(0, 254), [], |$a, $_| [$a]) RETURN NONE;
		CREATE t:bad SET f = array::fold(array::range(0, 255), [], |$a, $_| [$a]) RETURN NONE;
	";
	let mut setup_res = dbs.execute(setup, &ses, None).await?;
	assert_eq!(setup_res.len(), 2);
	assert_eq!(setup_res.remove(0).result?, syn::value("[]").unwrap());
	let over_cap_write =
		setup_res.remove(0).result.expect_err("one level deeper must exceed storage depth cap");
	assert!(
		over_cap_write.message().contains("nested too deeply"),
		"unexpected write error: {over_cap_write:?}"
	);

	// Baseline: direct `SELECT * FROM t` and `SELECT * FROM ONLY t:1`.
	let mut baseline = dbs.execute("SELECT * FROM t; SELECT * FROM ONLY t:1;", &ses, None).await?;
	let expected_rows = baseline.remove(0).result?;
	let expected_only = baseline.remove(0).result?;

	// Reading a cap-depth row through blocks, IF bodies/arms,
	// RETURN, and parenthesised subqueries must not charge the statement's
	// result-array envelope an extra nesting level.
	let row_queries = [
		"SELECT * FROM t;",
		"RETURN (SELECT * FROM t);",
		"{ SELECT * FROM t };",
		"RETURN { SELECT * FROM t };",
		"{ RETURN (SELECT * FROM t); };",
		"IF true { SELECT * FROM t };",
		"IF false { 1 } ELSE { SELECT * FROM t };",
		"IF true THEN (SELECT * FROM t) END;",
		"(SELECT * FROM t);",
		"{ IF true { SELECT * FROM t } };",
		"IF true { RETURN (SELECT * FROM t); };",
	];
	for sql in row_queries {
		let mut res = dbs.execute(sql, &ses, None).await?;
		assert_eq!(res.len(), 1, "query: {sql}");
		let got = res.remove(0).result.unwrap_or_else(|e| panic!("execute failed on {sql}: {e:?}"));
		assert_eq!(got, expected_rows, "execute mismatch on {sql}");

		let mut edge_res = dbs.execute_edge(sql, &ses, None).await?;
		assert_eq!(edge_res.len(), 1, "edge query: {sql}");
		let edge_got = edge_res
			.remove(0)
			.result
			.unwrap_or_else(|e| panic!("execute_edge failed on {sql}: {e:?}"));
		assert_eq!(edge_got, expected_rows, "execute_edge mismatch on {sql}");
	}

	// Single-row `ONLY` inside blocks and IF bodies returns the cap-depth
	// object directly at depth 256.
	let scalar_row_queries = [
		"SELECT * FROM ONLY t:1;",
		"{ SELECT * FROM ONLY t:1 };",
		"IF true { SELECT * FROM ONLY t:1 };",
		"RETURN (SELECT * FROM ONLY t:1);",
	];
	for sql in scalar_row_queries {
		let mut res = dbs.execute(sql, &ses, None).await?;
		let got = res.remove(0).result.unwrap_or_else(|e| panic!("execute failed on {sql}: {e:?}"));
		assert_eq!(got, expected_only, "execute mismatch on {sql}");

		let mut edge_res = dbs.execute_edge(sql, &ses, None).await?;
		let edge_got = edge_res
			.remove(0)
			.result
			.unwrap_or_else(|e| panic!("execute_edge failed on {sql}: {e:?}"));
		assert_eq!(edge_got, expected_only, "execute_edge mismatch on {sql}");
	}

	// Genuine depth-257 scalar arrays (including via RETURN, blocks, IF arms,
	// or wrapping a depth-256 record in an explicit array literal) MUST still
	// be rejected with ValueTooDeep.
	let over_cap_queries = [
		"LET $at_cap = array::fold(array::range(0, 255), [], |$a, $_| [$a]); [$at_cap];",
		"LET $at_cap = array::fold(array::range(0, 255), [], |$a, $_| [$a]); RETURN [$at_cap];",
		"LET $at_cap = array::fold(array::range(0, 255), [], |$a, $_| [$a]); { [$at_cap] };",
		"LET $at_cap = array::fold(array::range(0, 255), [], |$a, $_| [$a]); IF true { [$at_cap] };",
		"LET $at_cap = array::fold(array::range(0, 255), [], |$a, $_| [$a]); IF false { SELECT * FROM t } ELSE { [$at_cap] };",
		"RETURN [(SELECT * FROM ONLY t:1)];",
		"CREATE ONLY probe SET n = array::len((|| { RETURN (SELECT * FROM t); })()) RETURN VALUE [(SELECT * FROM ONLY t:1)];",
	];
	for sql in over_cap_queries {
		let mut res = dbs.execute(sql, &ses, None).await?;
		let last = res.pop().expect("at least one result");
		let err = last.result.expect_err(&format!("expected ValueTooDeep on execute: {sql}"));
		assert!(
			err.message().contains("nested too deeply"),
			"unexpected execute error for {sql}: {err:?}"
		);

		let mut edge_res = dbs.execute_edge(sql, &ses, None).await?;
		let edge_last = edge_res.pop().expect("at least one edge result");
		let edge_err =
			edge_last.result.expect_err(&format!("expected ValueTooDeep on execute_edge: {sql}"));
		assert!(
			edge_err.message().contains("nested too deeply"),
			"unexpected execute_edge error for {sql}: {edge_err:?}"
		);
	}

	Ok(())
}
