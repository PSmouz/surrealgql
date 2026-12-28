use std::str::FromStr;

use surrealdb_types::Value;

use crate::dbs::capabilities::{FuncTarget, Targets};
use crate::dbs::{Capabilities, Session};
use crate::kvs::Datastore;

async fn eval_script(
	capabilities: Capabilities,
	sql: &str,
) -> Result<Value, surrealdb_types::Error> {
	let ds = Datastore::builder()
		.with_capabilities(capabilities)
		.build_with_path("memory")
		.await
		.map_err(|e| surrealdb_types::Error::internal(e.to_string()))?;
	let sess = Session::owner().with_ns("test").with_db("test");
	ds.execute(sql, &sess, None)
		.await?
		.into_iter()
		.next()
		.ok_or_else(|| surrealdb_types::Error::internal("no result returned".to_string()))?
		.output()
}

#[tokio::test]
async fn test_meta_id_denied_individually_while_record_allowed() {
	let capabilities = Capabilities::all()
		.without_functions(Targets::Some([FuncTarget::from_str("meta::id").unwrap()].into()));

	let err = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.meta.id(r); };",
	)
	.await
	.unwrap_err();
	assert!(
		err.to_string().contains("Function 'meta::id' is not allowed to be executed"),
		"Unexpected error: {err:?}"
	);

	let meta_tb = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.meta.tb(r); };",
	)
	.await
	.unwrap();
	assert_eq!(meta_tb, Value::String("person".to_string()));

	let record_id = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.record.id(r); };",
	)
	.await
	.unwrap();
	assert_eq!(record_id, Value::String("alice".to_string()));

	let record_tb = eval_script(
		capabilities,
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.record.tb(r); };",
	)
	.await
	.unwrap();
	assert_eq!(record_tb, Value::String("person".to_string()));
}

#[tokio::test]
async fn test_meta_wildcard_denied_while_record_allowed() {
	let capabilities = Capabilities::all()
		.without_functions(Targets::Some([FuncTarget::from_str("meta::*").unwrap()].into()));

	let id_err = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.meta.id(r); };",
	)
	.await
	.unwrap_err();
	assert!(
		id_err.to_string().contains("Function 'meta::id' is not allowed to be executed"),
		"Unexpected error: {id_err:?}"
	);

	let tb_err = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.meta.tb(r); };",
	)
	.await
	.unwrap_err();
	assert!(
		tb_err.to_string().contains("Function 'meta::tb' is not allowed to be executed"),
		"Unexpected error: {tb_err:?}"
	);

	let record_id = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.record.id(r); };",
	)
	.await
	.unwrap();
	assert_eq!(record_id, Value::String("alice".to_string()));

	let record_tb = eval_script(
		capabilities,
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.record.tb(r); };",
	)
	.await
	.unwrap();
	assert_eq!(record_tb, Value::String("person".to_string()));
}

#[tokio::test]
async fn test_meta_allowed_while_record_denied() {
	let capabilities = Capabilities::default()
		.with_scripting(true)
		.with_functions(Targets::Some([FuncTarget::from_str("meta::*").unwrap()].into()))
		.without_functions(Targets::Some([FuncTarget::from_str("record::*").unwrap()].into()));

	let meta_id = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.meta.id(r); };",
	)
	.await
	.unwrap();
	assert_eq!(meta_id, Value::String("alice".to_string()));

	let meta_tb = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.meta.tb(r); };",
	)
	.await
	.unwrap();
	assert_eq!(meta_tb, Value::String("person".to_string()));

	let record_id_err = eval_script(
		capabilities.clone(),
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.record.id(r); };",
	)
	.await
	.unwrap_err();
	assert!(
		record_id_err.to_string().contains("Function 'record::id' is not allowed to be executed"),
		"Unexpected error: {record_id_err:?}"
	);

	let record_tb_err = eval_script(
		capabilities,
		"RETURN function(person:alice) { const [r] = arguments; return surrealdb.functions.record.tb(r); };",
	)
	.await
	.unwrap_err();
	assert!(
		record_tb_err.to_string().contains("Function 'record::tb' is not allowed to be executed"),
		"Unexpected error: {record_tb_err:?}"
	);
}
