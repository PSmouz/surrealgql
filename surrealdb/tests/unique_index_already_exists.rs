#![allow(clippy::unwrap_used)]
//! Unique index violations surface as `ErrorKind::AlreadyExists` with structured
//! `AlreadyExistsError::Index` details (`name`, `value`, `record`) across
//! `CREATE`, `UPDATE`, and `INSERT`, while preserving the human-readable message
//! and surviving JSON and CBOR wire round-trips.
#![cfg(feature = "kv-mem")]

use surrealdb::Surreal;
use surrealdb::engine::local::Mem;
use surrealdb::types::{AlreadyExistsError, Error, SurrealValue, Value, cbor};

fn assert_index_already_exists(
	err: &Error,
	expected_name: &str,
	expected_value: &str,
	expected_record: &str,
) {
	assert!(
		err.is_already_exists(),
		"expected AlreadyExists error, got kind={} err={err:?}",
		err.kind_str()
	);
	assert_eq!(
		err.message(),
		format!(
			"Database index `{expected_name}` already contains {expected_value}, with record `{expected_record}`"
		)
	);
	assert_eq!(
		err.already_exists_details(),
		Some(&AlreadyExistsError::Index {
			name: expected_name.to_string(),
			value: expected_value.to_string(),
			record: expected_record.to_string(),
		})
	);
}

#[tokio::test]
async fn unique_index_violation_reports_already_exists_with_index_details_on_create_update_insert()
{
	let db = Surreal::new::<Mem>(()).await.unwrap();
	db.use_ns("test").use_db("test").await.unwrap();
	db.query(
		"DEFINE INDEX ue ON user FIELDS email UNIQUE;
		 DEFINE INDEX ab ON pair FIELDS a, b UNIQUE;
		 CREATE user:1 SET email = 'a@x.com';
		 CREATE user:3 SET email = 'b@x.com';
		 CREATE pair:1 SET a = 'x', b = 1;",
	)
	.await
	.unwrap()
	.check()
	.unwrap();

	// 1. CREATE violating single-field UNIQUE index
	let create_err = db
		.query("CREATE user:2 SET email = 'a@x.com'")
		.await
		.unwrap()
		.check()
		.expect_err("duplicate CREATE on UNIQUE index must fail");
	assert_index_already_exists(&create_err, "ue", "'a@x.com'", "user:1");

	// 2. UPDATE violating single-field UNIQUE index
	let update_err = db
		.query("UPDATE user:3 SET email = 'a@x.com'")
		.await
		.unwrap()
		.check()
		.expect_err("duplicate UPDATE on UNIQUE index must fail");
	assert_index_already_exists(&update_err, "ue", "'a@x.com'", "user:1");

	// 3. INSERT violating single-field UNIQUE index
	let insert_err = db
		.query("INSERT INTO user { id: user:4, email: 'a@x.com' }")
		.await
		.unwrap()
		.check()
		.expect_err("duplicate INSERT on UNIQUE index must fail");
	assert_index_already_exists(&insert_err, "ue", "'a@x.com'", "user:1");

	// 4. Composite UNIQUE index violation
	let composite_err = db
		.query("CREATE pair:2 SET a = 'x', b = 1")
		.await
		.unwrap()
		.check()
		.expect_err("duplicate CREATE on composite UNIQUE index must fail");
	assert_index_already_exists(&composite_err, "ab", "['x', 1]", "pair:1");

	// 5. Wire round-trip via Value + JSON + CBOR
	let val = create_err.clone().into_value();
	let json_bytes = serde_json::to_vec(&val.clone().into_json_value()).unwrap();
	let json_decoded: serde_json::Value = serde_json::from_slice(&json_bytes).unwrap();
	assert_eq!(json_decoded["kind"], "AlreadyExists");
	assert_eq!(json_decoded["details"]["kind"], "Index");
	assert_eq!(json_decoded["details"]["details"]["name"], "ue");
	assert_eq!(json_decoded["details"]["details"]["value"], "'a@x.com'");
	assert_eq!(json_decoded["details"]["details"]["record"], "user:1");

	let cbor_bytes = cbor::encode(val).unwrap();
	let cbor_val: Value = cbor::decode(&cbor_bytes, 64, None).unwrap();
	let roundtripped = Error::from_value(cbor_val).unwrap();
	assert_index_already_exists(&roundtripped, "ue", "'a@x.com'", "user:1");
}
