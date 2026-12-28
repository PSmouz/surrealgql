//! `BEGIN READ ONLY [MAX STALENESS <duration> [STRICT]]` against a datastore
//! whose backend has no stale tier: every bound is met by the current state.

use std::sync::Arc;

use surrealdb_types::ToSql;

use crate::catalog::providers::CatalogProvider;
use crate::dbs::Session;
use crate::kvs::Datastore;

async fn memory_ds() -> (Arc<Datastore>, Session) {
	let ds = Datastore::new("memory").await.unwrap();
	{
		let tx = ds.transaction(surrealdb_kvs::TransactionType::Write).await.unwrap();
		tx.ensure_ns_db(None, "test", "test").await.unwrap();
		tx.commit().await.unwrap();
	}
	let ses = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE TABLE item SCHEMALESS; CREATE item:one SET value = 1;", &ses, None)
		.await
		.unwrap()
	{
		result.result.unwrap();
	}
	(ds, ses)
}

fn failed(results: &[crate::dbs::QueryResult]) -> bool {
	results.iter().any(|r| r.result.is_err())
}

#[tokio::test]
async fn a_read_only_request_is_the_query_wrapped_in_a_read_only_block() {
	use crate::kvs::{QueryRequest, ReadOnlyOptions};

	let (ds, ses) = memory_ds().await;
	let options = ReadOnlyOptions {
		max_staleness: std::time::Duration::from_secs(5),
		strict: true,
	};
	let sugar = ds
		.run(QueryRequest::new("SELECT * FROM item;", &ses).with_read_only(Some(options)))
		.await
		.unwrap();
	let wrapped = ds
		.execute("BEGIN READ ONLY MAX STALENESS 5s STRICT; SELECT * FROM item; COMMIT;", &ses, None)
		.await
		.unwrap();
	let shape = |r: &[crate::dbs::QueryResult]| {
		r.iter().map(|r| format!("{:?}", r.result)).collect::<Vec<_>>()
	};
	assert_eq!(shape(&sugar), shape(&wrapped));
	assert_eq!(sugar.len(), 3);

	let write = ds
		.run(QueryRequest::new("CREATE item:two;", &ses).with_read_only(Some(options)))
		.await
		.unwrap();
	assert!(failed(&write), "{write:?}");

	// A transaction-control statement of its own would end the wrapping block
	// and let the statements after it run outside it.
	for sql in [
		"BEGIN; RETURN 1; COMMIT;",
		"RETURN 1; COMMIT; CREATE item:three;",
		"RETURN 1; CANCEL; CREATE item:three;",
	] {
		let refused = ds
			.run(QueryRequest::new(sql, &ses).with_read_only(Some(options)))
			.await
			.expect_err(sql);
		assert!(refused.message().contains("cannot contain"), "{sql}: {refused:?}");
	}
	let after = ds.execute("SELECT VALUE id FROM item;", &ses, None).await.unwrap();
	assert_eq!(after.last().unwrap().result.as_ref().unwrap().to_sql(), "[item:one]");
}
