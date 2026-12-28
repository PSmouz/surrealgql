//! Regression tests for Debug password redaction on `Config`, `Endpoint`,
//! `Connect`, `Surreal<C>`, and `surrealdb_engine_local::{Root, LocalConfig}`.

// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths)]

use std::fmt::Debug;

use surrealdb::opt::Config;
use surrealdb::opt::auth::Root;

const SECRET: &str = "super-secret-password";

fn configured_root_config() -> Config {
	Config::new().user(Root {
		username: "root".to_owned(),
		password: SECRET.to_owned(),
	})
}

fn assert_redacted<T: Debug>(label: &str, value: &T) {
	let compact = format!("{value:?}");
	assert!(
		!compact.contains(SECRET),
		"{label} compact Debug output leaked plaintext password: {compact}"
	);
	assert!(
		compact.contains("[REDACTED]"),
		"{label} compact Debug output should contain [REDACTED]: {compact}"
	);

	let pretty = format!("{value:#?}");
	assert!(
		!pretty.contains(SECRET),
		"{label} pretty Debug output leaked plaintext password: {pretty}"
	);
	assert!(
		pretty.contains("[REDACTED]"),
		"{label} pretty Debug output should contain [REDACTED]: {pretty}"
	);
}

#[test]
fn config_debug_redacts_root_password() {
	let cfg = configured_root_config();
	assert_redacted("Config", &cfg);

	let compact = format!("{cfg:?}");
	assert!(compact.contains("root"), "Config Debug output should retain username: {compact}");

	let default_cfg = Config::new();
	let default_formatted = format!("{default_cfg:?}");
	assert!(
		!default_formatted.contains("[REDACTED]"),
		"Default Config has no password and should not print [REDACTED]: {default_formatted}"
	);
}

#[test]
fn endpoint_and_any_connect_debug_redact_root_password() {
	let cfg = configured_root_config();
	let endpoint = surrealdb::engine::any::__into_endpoint(("ws://127.0.0.1:8000", cfg.clone()))
		.expect("static WebSocket URL should parse into Endpoint");
	assert_redacted("Endpoint", &endpoint);

	let connect = surrealdb::engine::any::connect(("ws://127.0.0.1:8000", cfg));
	assert_redacted("Connect<Any, Surreal<Any>>", &connect);
}

#[cfg(all(feature = "protocol-ws", not(target_family = "wasm")))]
#[test]
fn ws_connect_debug_redacts_root_password() {
	use surrealdb::Surreal;
	use surrealdb::engine::remote::ws::Ws;

	let cfg = configured_root_config();
	let connect = Surreal::new::<Ws>(("127.0.0.1:8000", cfg));
	assert_redacted("Connect<ws::Client, Surreal<ws::Client>>", &connect);
}

#[cfg(feature = "kv-mem")]
#[tokio::test]
async fn mem_client_and_local_config_debug_redact_root_password() {
	use surrealdb::Surreal;
	use surrealdb::engine::local::Mem;

	let cfg = configured_root_config();
	let connect = Surreal::new::<Mem>(cfg);
	assert_redacted("Connect<Db, Surreal<Db>>", &connect);

	let db = connect.await.expect("in-memory connection should succeed");
	assert_redacted("Surreal<Db>", &db);

	let local_root = surrealdb_engine_local::Root {
		username: "root".to_owned(),
		password: SECRET.to_owned(),
	};
	assert_redacted("surrealdb_engine_local::Root", &local_root);

	let local_cfg = surrealdb_engine_local::LocalConfig {
		path: "mem://".to_owned(),
		root: Some(local_root),
		..surrealdb_engine_local::LocalConfig::default()
	};
	assert_redacted("surrealdb_engine_local::LocalConfig", &local_cfg);
}
