//! Backwards-compatibility coverage for a function's security mode.
//!
//! A function definition written in `revision` before revision 5 stores no mode and reads as
//! `SECURITY INVOKER`. A `SECURITY DEFINER` function needs release 4.1 to read, so a store whose
//! feature level is below that refuses to write one: a node that cannot read the mode never runs
//! the function with the wrong permissions.

use surrealdb_kvs::{EncodeContext, Release};

use crate::catalog::auth::AuthLimit;
use crate::catalog::{BlockText, FunctionSecurity, StoredFunctionDefinition, StoredPermission};
use crate::key::KVValue;
use crate::val::Value;

/// A function with the mode `security`.
fn function(security: FunctionSecurity) -> StoredFunctionDefinition {
	StoredFunctionDefinition {
		name: "f".into(),
		args: vec![],
		block: BlockText::from_raw("{ 1 }"),
		comment: None,
		permissions: StoredPermission::Full,
		returns: None,
		auth_limit: AuthLimit::new_no_limit(),
		graphql_alias: None,
		graphql_deprecated: None,
		security,
	}
}

/// The mode the bytecode VM's codec reads from `bytes`.
fn vm_security(bytes: &[u8]) -> Value {
	let Value::Object(fields) = crate::exec::vm::codec::decode(
		&crate::exec::vm::codec::FULL_CODEC,
		"StoredFunctionDefinition",
		bytes,
	)
	.unwrap() else {
		panic!("a function decodes to an object");
	};
	fields.get("security").cloned().unwrap_or(Value::None)
}

#[test]
fn an_invoker_function_is_written_at_every_level() {
	let invoker = function(FunctionSecurity::Invoker);
	let at_legacy = invoker.kv_encode_value_at(&EncodeContext::LEGACY).unwrap();
	assert_eq!(at_legacy.floor, None);
	assert_eq!(StoredFunctionDefinition::kv_decode_value(&at_legacy.bytes, ()).unwrap(), invoker);
	let stored = invoker.kv_encode_value_at(&EncodeContext::CURRENT).unwrap();
	assert!(stored.floor.is_none_or(|floor| floor <= Release::FIRST_STORED));
	assert_eq!(StoredFunctionDefinition::kv_decode_value(&stored.bytes, ()).unwrap(), invoker);
}

#[test]
fn a_definer_function_is_refused_below_the_release_that_reads_it() {
	let definer = function(FunctionSecurity::Definer);
	assert!(definer.kv_encode_value().is_err());
	assert!(definer.kv_encode_value_at(&EncodeContext::LEGACY).is_err());
	let stored = definer.kv_encode_value_at(&EncodeContext::CURRENT).unwrap();
	assert_eq!(stored.floor, Some(Release::new(4, 1)));
	assert_eq!(StoredFunctionDefinition::kv_decode_value(&stored.bytes, ()).unwrap(), definer);
}

#[test]
fn the_vm_reads_the_mode_the_rust_codec_wrote() {
	let invoker = function(FunctionSecurity::Invoker).kv_encode_value().unwrap();
	let definer = function(FunctionSecurity::Definer)
		.kv_encode_value_at(&EncodeContext::CURRENT)
		.unwrap()
		.bytes;
	assert_ne!(vm_security(&invoker), vm_security(&definer));
	assert_ne!(vm_security(&definer), Value::None);
}
