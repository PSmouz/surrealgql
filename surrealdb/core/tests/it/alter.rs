use std::time::Duration;

use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_types::Value;
use tokio::time::sleep;
use web_time::SystemTime;

use crate::helpers::*;

async fn alter_statement_index_prepare_remove(def_index: &str, skip_def: usize) -> Result<()> {
	let session = Session::owner().with_ns("test").with_db("test");
	let (_, ds) = new_ds("test", "test", false).await?;

	// Populate initial records: enough that the build runs several batches
	let mut r = ds
		.execute(
			"CREATE |user:40000| SET
						   email = string::concat('user', rand::string(8), '@example.com'),
						   created_at = time::now() RETURN NONE;",
			&session,
			None,
		)
		.await?;
	skip_ok(&mut r, 1)?;

	// Define the index concurrently and decommission it in one transaction,
	// held open after the build has started. The build reads nothing before
	// that transaction closes, so it sees the definition, its analyzer and the
	// decommission together, and stops on the decommission.
	let query = format!(
		"BEGIN;\n{def_index}\nALTER INDEX test ON user PREPARE REMOVE;\nSLEEP 500ms;\nCOMMIT;"
	);
	let mut r = ds.execute(&query, &session, None).await?;
	assert_eq!(r.len(), skip_def + 4);
	skip_ok(&mut r, skip_def + 4)?;

	// Loop until the index built is in error
	let now = SystemTime::now();
	// While the concurrent indexing is running, we update and delete records
	let time_out = Duration::from_secs(300);
	loop {
		if now.elapsed().map_err(|e| anyhow::anyhow!(e.to_string()))?.gt(&time_out) {
			panic!("Time-out {time_out:?}");
		}

		// We monitor the status
		let mut r = ds.execute("INFO FOR INDEX test ON user", &session, None).await?;
		let tmp = r.remove(0).result?;
		if let Value::Object(o) = &tmp
			&& let Some(Value::Object(o)) = o.get("building")
			&& let Some(Value::String(s)) = o.get("status")
		{
			match s.as_str() {
				"started" | "cleaning" | "indexing" => {
					sleep(Duration::from_millis(200)).await;
					continue;
				}
				"error" => {
					// We expect "prepare remove" to be reported
					assert!(
						matches!(
							o.get("error"),
							Some(Value::String(error))
								if error == "Index building has been cancelled: Prepare remove."
						),
						"unexpected error status: {tmp:#?}"
					);
					break;
				}
				"ready" => {
					panic!("We should not be ready!");
				}
				_ => {}
			}
		}
		panic!("Invalid info: {tmp:#?}");
	}
	Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_statement_index_concurrently_full_text() -> Result<()> {
	alter_statement_index_prepare_remove(
		"DEFINE ANALYZER simple TOKENIZERS blank,class;
		DEFINE INDEX test ON user FIELDS email FULLTEXT ANALYZER simple BM25 HIGHLIGHTS CONCURRENTLY;",
		2,
	)
	.await
}

#[tokio::test]
async fn alter_analyzer_rejects_invalid_ngram_bounds() -> Result<()> {
	let session = Session::owner().with_ns("test").with_db("test");
	let (_, ds) = new_ds("test", "test", false).await?;

	let mut res = ds
		.execute(
			"DEFINE ANALYZER az TOKENIZERS blank FILTERS lowercase, ngram(2, 4);",
			&session,
			None,
		)
		.await?;
	assert!(res.remove(0).result.is_ok());

	for (sql, expected) in [
		(
			"ALTER ANALYZER az FILTERS ngram(0, 4);",
			"Invalid NGRAM(0,4) filter: minimum gram length must be at least 1",
		),
		(
			"ALTER ANALYZER az FILTERS edgengram(5, 3);",
			"Invalid EDGENGRAM(5,3) filter: minimum gram length (5) cannot exceed maximum gram length (3)",
		),
		(
			"ALTER ANALYZER az FILTERS ngram(70, 100);",
			"Invalid NGRAM(70,100) filter: minimum gram length (70) cannot exceed the maximum supported gram length (64)",
		),
		(
			"ALTER ANALYZER az FILTERS edgengram(70, 100);",
			"Invalid EDGENGRAM(70,100) filter: minimum gram length (70) cannot exceed the maximum supported gram length (64)",
		),
	] {
		let mut res = ds.execute(sql, &session, None).await?;
		let err = res.remove(0).result.expect_err(sql).to_string();
		assert!(err.contains(expected), "{sql}: `{err}` did not contain `{expected}`");
	}

	// Failed ALTERs must leave the stored analyzer untouched.
	let mut res = ds.execute("INFO FOR DB;", &session, None).await?;
	let info = surrealdb_types::ToSql::to_sql(&res.remove(0).result?);
	assert!(
		info.contains("DEFINE ANALYZER az TOKENIZERS BLANK FILTERS LOWERCASE, NGRAM(2,4)"),
		"{info}"
	);

	// Valid ALTER with max > 64 and min <= 64 succeeds.
	let mut res = ds
		.execute("ALTER ANALYZER az FILTERS lowercase, edgengram(2, 100);", &session, None)
		.await?;
	assert!(res.remove(0).result.is_ok());
	let mut res = ds.execute("INFO FOR DB;", &session, None).await?;
	let info = surrealdb_types::ToSql::to_sql(&res.remove(0).result?);
	assert!(
		info.contains("DEFINE ANALYZER az TOKENIZERS BLANK FILTERS LOWERCASE, EDGENGRAM(2,100)"),
		"{info}"
	);
	Ok(())
}

#[tokio::test]
async fn alter_field_rejects_value_cycle_lowered_and_preserves_definition() -> Result<()> {
	let session = Session::owner().with_ns("test").with_db("test");
	let (_, ds) = new_ds("test", "test", false).await?;

	let mut res = ds
		.execute("DEFINE FIELD a ON t VALUE b; DEFINE FIELD b ON t TYPE int;", &session, None)
		.await?;
	assert_eq!(res.len(), 2);
	res.remove(0).result?;
	res.remove(0).result?;

	// Standalone ALTER FIELD takes the lowered VM path (`Ddl::alter_field`).
	let mut res = ds.execute("ALTER FIELD b ON t VALUE a;", &session, None).await?;
	assert_eq!(res.len(), 1);
	let err = res.remove(0).result.expect_err("cyclic ALTER FIELD must fail");
	assert_eq!(err.message(), "Cyclic dependency detected among field clauses: a -> b -> a");

	// `b`'s previous definition (`TYPE int` with no `VALUE`) must remain intact.
	let mut res = ds.execute("CREATE t:1 SET b = 42;", &session, None).await?;
	assert_eq!(res.len(), 1);
	assert_eq!(res.remove(0).result?, surrealdb_core::syn::value("[{ id: t:1, a: 42, b: 42 }]")?);

	let mut res = ds.execute("CREATE t:2 SET b = 'not_an_int';", &session, None).await?;
	assert_eq!(res.len(), 1);
	assert!(res.remove(0).result.is_err(), "b's TYPE int must still be enforced");

	Ok(())
}

#[tokio::test]
async fn alter_field_rejects_cycles_across_host_routes() -> Result<()> {
	let session = Session::owner().with_ns("test").with_db("test");
	let (_, ds) = new_ds("test", "test", false).await?;

	// 1. Multi-statement request: `DEFINE FIELD` precedes `ALTER FIELD`, so `ALTER FIELD`
	// runs without plan-time `DdlChecks` through `alter_field_resolved` -> `alter_field_write`.
	let mut res = ds
		.execute(
			"DEFINE FIELD a ON t1 VALUE b;
			 DEFINE FIELD b ON t1 TYPE int;
			 ALTER FIELD b ON t1 VALUE a;",
			&session,
			None,
		)
		.await?;
	assert_eq!(res.len(), 3);
	res.remove(0).result?;
	res.remove(0).result?;
	let err = res.remove(0).result.expect_err("multi-statement cyclic ALTER FIELD must fail");
	assert_eq!(err.message(), "Cyclic dependency detected among field clauses: a -> b -> a");

	let mut res = ds.execute("CREATE t1:1 SET b = 10;", &session, None).await?;
	assert_eq!(res.remove(0).result?, surrealdb_core::syn::value("[{ id: t1:1, a: 10, b: 10 }]")?);

	// 2. Block, evaluated field/table names, and TYPE-changing ALTER FIELD.
	let mut res = ds
		.execute("DEFINE FIELD a ON t2 VALUE b; DEFINE FIELD b ON t2 TYPE int;", &session, None)
		.await?;
	res.remove(0).result?;
	res.remove(0).result?;

	for stmt in [
		"{ ALTER FIELD b ON t2 VALUE a; };",
		"ALTER FIELD ('b' + '') ON ('t' + '2') VALUE a;",
		"ALTER FIELD b ON t2 TYPE int VALUE a;",
	] {
		let mut res = ds.execute(stmt, &session, None).await?;
		let err = res.remove(0).result.unwrap_err();
		assert_eq!(
			err.message(),
			"Cyclic dependency detected among field clauses: a -> b -> a",
			"failed for statement: {stmt}"
		);
	}

	let mut res = ds.execute("CREATE t2:1 SET b = 9;", &session, None).await?;
	assert_eq!(res.remove(0).result?, surrealdb_core::syn::value("[{ id: t2:1, a: 9, b: 9 }]")?);

	Ok(())
}

#[tokio::test]
async fn alter_field_rejects_default_computed_and_multi_hop_cycles() -> Result<()> {
	let session = Session::owner().with_ns("test").with_db("test");
	let (_, ds) = new_ds("test", "test", false).await?;

	// DEFAULT <-> VALUE and DEFAULT <-> DEFAULT ALWAYS
	let mut res = ds
		.execute(
			"DEFINE FIELD a ON t1 DEFAULT b; DEFINE FIELD b ON t1 TYPE option<int>;",
			&session,
			None,
		)
		.await?;
	res.remove(0).result?;
	res.remove(0).result?;

	for stmt in [
		"ALTER FIELD b ON t1 VALUE a;",
		"ALTER FIELD b ON t1 DEFAULT a;",
		"ALTER FIELD b ON t1 DEFAULT ALWAYS a;",
		"{ ALTER FIELD b ON t1 DEFAULT a; };",
	] {
		let mut res = ds.execute(stmt, &session, None).await?;
		let err = res.remove(0).result.unwrap_err();
		assert_eq!(
			err.message(),
			"Cyclic dependency detected among field clauses: a -> b -> a",
			"failed for statement: {stmt}"
		);
	}

	// COMPUTED <-> DEFAULT and COMPUTED <-> VALUE
	let mut res = ds
		.execute(
			"DEFINE FIELD a ON t2 COMPUTED b + 1; DEFINE FIELD b ON t2 TYPE int;",
			&session,
			None,
		)
		.await?;
	res.remove(0).result?;
	res.remove(0).result?;

	for stmt in [
		"ALTER FIELD b ON t2 DEFAULT a;",
		"ALTER FIELD b ON t2 VALUE a;",
		"{ ALTER FIELD b ON t2 VALUE a; };",
	] {
		let mut res = ds.execute(stmt, &session, None).await?;
		let err = res.remove(0).result.unwrap_err();
		assert_eq!(
			err.message(),
			"Cyclic dependency detected among field clauses: a -> b -> a",
			"failed for statement: {stmt}"
		);
	}

	// 3-hop cycle: a -> b -> c -> a
	let mut res = ds
		.execute(
			"DEFINE FIELD a ON t3 VALUE b;
			 DEFINE FIELD b ON t3 DEFAULT c;
			 DEFINE FIELD c ON t3 TYPE int;",
			&session,
			None,
		)
		.await?;
	res.remove(0).result?;
	res.remove(0).result?;
	res.remove(0).result?;

	let mut res = ds.execute("ALTER FIELD c ON t3 VALUE a;", &session, None).await?;
	let err = res.remove(0).result.unwrap_err();
	assert_eq!(err.message(), "Cyclic dependency detected among field clauses: a -> b -> c -> a");

	Ok(())
}

#[tokio::test]
async fn alter_field_self_reference_non_cyclic_update_and_drop() -> Result<()> {
	let session = Session::owner().with_ns("test").with_db("test");
	let (_, ds) = new_ds("test", "test", false).await?;

	// Self-referencing DEFAULT and VALUE clauses read the field's own current input value
	// (matching DEFINE FIELD behavior, where self-reads in DEFAULT/VALUE are not cycles).
	let mut res = ds
		.execute(
			"DEFINE FIELD a ON t_self TYPE option<int>;
			 DEFINE FIELD OVERWRITE a ON t_self TYPE option<int> DEFAULT a;
			 DEFINE FIELD b ON t_self TYPE option<int>;",
			&session,
			None,
		)
		.await?;
	res.remove(0).result?;
	res.remove(0).result?;
	res.remove(0).result?;

	ds.execute("ALTER FIELD b ON t_self DEFAULT b;", &session, None).await?.remove(0).result?;
	ds.execute("ALTER FIELD b ON t_self DROP DEFAULT VALUE b ?? 5;", &session, None)
		.await?
		.remove(0)
		.result?;

	let mut res = ds.execute("CREATE t_self:1; CREATE t_self:2 SET b = 9;", &session, None).await?;
	assert_eq!(res.remove(0).result?, surrealdb_core::syn::value("[{ id: t_self:1, b: 5 }]")?);
	assert_eq!(res.remove(0).result?, surrealdb_core::syn::value("[{ id: t_self:2, b: 9 }]")?);

	// Non-cyclic update replaces old dependencies; DROP VALUE / VALUE NONE clears dependencies.
	let mut res = ds
		.execute(
			"DEFINE FIELD x ON u VALUE y;
			 DEFINE FIELD y ON u TYPE option<int>;
			 DEFINE FIELD z ON u TYPE option<int>;",
			&session,
			None,
		)
		.await?;
	res.remove(0).result?;
	res.remove(0).result?;
	res.remove(0).result?;

	// Redirect `x` from `y` to `z + 1`: `x` must be updated in the cycle graph so `y -> x` is now
	// acyclic (`y -> x -> z`), while `z -> y` creates a 3-cycle (`x -> z -> y -> x`).
	ds.execute("ALTER FIELD x ON u VALUE (z ?? 0) + 1;", &session, None).await?.remove(0).result?;
	ds.execute("ALTER FIELD y ON u VALUE x;", &session, None).await?.remove(0).result?;

	let mut res = ds.execute("ALTER FIELD z ON u VALUE y;", &session, None).await?;
	let err = res.remove(0).result.unwrap_err();
	assert_eq!(err.message(), "Cyclic dependency detected among field clauses: x -> z -> y -> x");

	// Dropping `VALUE` (or setting `VALUE NONE`) removes outgoing dependencies.
	ds.execute("ALTER FIELD x ON u DROP VALUE;", &session, None).await?.remove(0).result?;
	ds.execute("ALTER FIELD z ON u VALUE y;", &session, None).await?.remove(0).result?;
	ds.execute("ALTER FIELD y ON u VALUE NONE;", &session, None).await?.remove(0).result?;

	let mut res = ds.execute("CREATE u:1 SET x = 3;", &session, None).await?;
	assert_eq!(res.remove(0).result?, surrealdb_core::syn::value("[{ id: u:1, x: 3 }]")?);

	Ok(())
}
