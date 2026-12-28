//! Regression tests for Debug password redaction on `Root` and `LocalConfig`.

use surrealdb_engine_local::{LocalConfig, Root};

const SECRET: &str = "super-secret-password";

#[test]
fn root_and_local_config_debug_redact_password() {
	let root = Root {
		username: "root".to_owned(),
		password: SECRET.to_owned(),
	};

	for formatted in [format!("{root:?}"), format!("{root:#?}")] {
		assert!(!formatted.contains(SECRET), "Root Debug leaked password: {formatted}");
		assert!(formatted.contains("[REDACTED]"), "Root Debug missing [REDACTED]: {formatted}");
		assert!(formatted.contains("root"), "Root Debug missing username: {formatted}");
	}

	let cfg = LocalConfig {
		path: "mem://".to_owned(),
		root: Some(root),
		..LocalConfig::default()
	};

	for formatted in [format!("{cfg:?}"), format!("{cfg:#?}")] {
		assert!(!formatted.contains(SECRET), "LocalConfig Debug leaked password: {formatted}");
		assert!(
			formatted.contains("[REDACTED]"),
			"LocalConfig Debug missing [REDACTED]: {formatted}"
		);
	}
}
