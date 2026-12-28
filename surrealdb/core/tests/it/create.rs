use surrealdb_core::dbs::Session;
use surrealdb_iam::{Level, Role};
use surrealdb_types::{Array, Value};

use crate::helpers::new_ds;

//
// Permissions
//

async fn common_permissions_checks(auth_enabled: bool) {
	let tests = vec![
		// Root level
		(
			(Level::Root, Role::Owner),
			("NS", "DB"),
			true,
			"owner at root level should be able to create a new record",
		),
		(
			(Level::Root, Role::Editor),
			("NS", "DB"),
			true,
			"editor at root level should be able to create a new record",
		),
		(
			(Level::Root, Role::Viewer),
			("NS", "DB"),
			false,
			"viewer at root level should not be able to create a new record",
		),
		// Namespace level
		(
			(Level::Namespace("NS".to_string()), Role::Owner),
			("NS", "DB"),
			true,
			"owner at namespace level should be able to create a new record on its namespace",
		),
		(
			(Level::Namespace("NS".to_string()), Role::Owner),
			("OTHER_NS", "DB"),
			false,
			"owner at namespace level should not be able to create a new record on another namespace",
		),
		(
			(Level::Namespace("NS".to_string()), Role::Editor),
			("NS", "DB"),
			true,
			"editor at namespace level should be able to create a new record on its namespace",
		),
		(
			(Level::Namespace("NS".to_string()), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			"editor at namespace level should not be able to create a new record on another namespace",
		),
		(
			(Level::Namespace("NS".to_string()), Role::Viewer),
			("NS", "DB"),
			false,
			"viewer at namespace level should not be able to create a new record on its namespace",
		),
		(
			(Level::Namespace("NS".to_string()), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			"viewer at namespace level should not be able to create a new record on another namespace",
		),
		// Database level
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Owner),
			("NS", "DB"),
			true,
			"owner at database level should be able to create a new record on its database",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Owner),
			("NS", "OTHER_DB"),
			false,
			"owner at database level should not be able to create a new record on another database",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Owner),
			("OTHER_NS", "DB"),
			false,
			"owner at database level should not be able to create a new record on another namespace even if the database name matches",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Editor),
			("NS", "DB"),
			true,
			"editor at database level should be able to create a new record on its database",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Editor),
			("NS", "OTHER_DB"),
			false,
			"editor at database level should not be able to create a new record on another database",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Editor),
			("OTHER_NS", "DB"),
			false,
			"editor at database level should not be able to create a new record on another namespace even if the database name matches",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Viewer),
			("NS", "DB"),
			false,
			"viewer at database level should not be able to create a new record on its database",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Viewer),
			("NS", "OTHER_DB"),
			false,
			"viewer at database level should not be able to create a new record on another database",
		),
		(
			(Level::Database("NS".to_string(), "DB".to_string()), Role::Viewer),
			("OTHER_NS", "DB"),
			false,
			"viewer at database level should not be able to create a new record on another namespace even if the database name matches",
		),
	];
	let statement = "CREATE person";

	// Test the CREATE statement when the table has to be created
	for ((level, role), (ns, db), should_succeed, msg) in tests {
		let sess = Session::for_level(level, role).with_ns(ns).with_db(db);

		{
			let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

			ds.execute(&format!("USE NS {ns} DB {db}"), &sess, None).await.unwrap();

			let mut resp = ds.execute(statement, &sess, None).await.unwrap();
			let res = resp.remove(0).output();

			if should_succeed {
				assert!(res.is_ok(), "{}: {:?}", msg, res);
				assert_ne!(res.unwrap(), Value::Array(Array::new()), "{}", msg);
			} else {
				// Not allowed to create a record. `USE` no longer auto-creates
				// the target namespace/database when the session lacks the
				// `Edit` authorization that `DEFINE NAMESPACE` / `DEFINE
				// DATABASE` requires (SECURITY_GUIDE §3), so downstream
				// `CREATE` on a previously-unprovisioned target surfaces a
				// `NotFound` error here instead of the older `NotAllowed`.
				// Both satisfy the test's intent that the session cannot
				// reach the record-level write.
				let err = res.expect_err(msg);
				assert!(
					err.is_not_allowed() || err.is_not_found(),
					"{msg}: expected NotAllowed or NotFound, got {err}"
				)
			}
		}

		// Test the CREATE statement when the table already exists
		{
			let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

			// Define additional namespaces/databases for cross-namespace tests
			ds.execute(
				"DEFINE NS OTHER_NS; USE NS OTHER_NS; DEFINE DB DB; USE NS NS; DEFINE DB OTHER_DB;",
				&Session::owner().with_ns("NS").with_db("DB"),
				None,
			)
			.await
			.unwrap();

			ds.execute(&format!("USE NS {ns} DB {db}"), &sess, None).await.unwrap();

			let mut resp = ds
				.execute("CREATE person", &Session::owner().with_ns("NS").with_db("DB"), None)
				.await
				.unwrap();
			let res = resp.remove(0).output();
			assert!(
				res.is_ok() && res.unwrap() != Value::Array(Array::new()),
				"unexpected error creating person record"
			);

			let mut resp = ds
				.execute("CREATE person", &Session::owner().with_ns("OTHER_NS").with_db("DB"), None)
				.await
				.unwrap();
			let res = resp.remove(0).output();
			assert!(
				res.is_ok() && res.unwrap() != Value::Array(Array::new()),
				"unexpected error creating person record"
			);

			let mut resp = ds
				.execute("CREATE person", &Session::owner().with_ns("NS").with_db("OTHER_DB"), None)
				.await
				.unwrap();
			let res = resp.remove(0).output();
			assert!(
				res.is_ok() && res.unwrap() != Value::Array(Array::new()),
				"unexpected error creating person record"
			);

			// Run the test
			let mut resp = ds.execute(statement, &sess, None).await.unwrap();
			let res = resp.remove(0).output();

			if should_succeed {
				assert!(res.is_ok(), "{}: {:?}", msg, res);
				assert_ne!(res.unwrap(), Value::Array(Array::new()), "{}", msg);
			} else {
				let err = res.expect_err(msg);
				assert!(err.is_not_allowed(), "{msg}: expected NotAllowed, got {err}")
			}
		}
	}
}

#[tokio::test]
async fn check_permissions_auth_enabled() {
	let auth_enabled = true;
	//
	// Test common scenarios
	//
	common_permissions_checks(auth_enabled).await;

	//
	// Test Anonymous user
	//

	// When the table doesn't exist
	{
		let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

		let mut resp = ds
			.execute("CREATE person", &Session::default().with_ns("NS").with_db("DB"), None)
			.await
			.unwrap();
		let res = resp.remove(0).output();

		// With auth enabled, anonymous users cannot implicitly define a table.
		assert!(res.unwrap_err().is_not_allowed());
	}

	// When the table exists but grants no permissions
	{
		let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

		let mut resp = ds
			.execute(
				"DEFINE TABLE person PERMISSIONS NONE",
				&Session::owner().with_ns("NS").with_db("DB"),
				None,
			)
			.await
			.unwrap();
		let res = resp.remove(0).output();
		assert!(res.is_ok(), "failed to create table: {:?}", res);

		let mut resp = ds
			.execute("CREATE person", &Session::default().with_ns("NS").with_db("DB"), None)
			.await
			.unwrap();
		let res = resp.remove(0).output();

		assert!(
			res.unwrap() == Value::Array(Array::new()),
			"{}",
			"anonymous user should not be able to create a new record if the table exists but has no permissions"
		);
	}

	// When the table exists and grants full permissions
	{
		let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

		let mut resp = ds
			.execute(
				"DEFINE TABLE person PERMISSIONS FULL",
				&Session::owner().with_ns("NS").with_db("DB"),
				None,
			)
			.await
			.unwrap();
		let res = resp.remove(0).output();
		assert!(res.is_ok(), "failed to create table: {:?}", res);

		let mut resp = ds
			.execute("CREATE person", &Session::default().with_ns("NS").with_db("DB"), None)
			.await
			.unwrap();
		let res = resp.remove(0).output();

		assert!(
			res.unwrap() != Value::Array(Array::new()),
			"{}",
			"anonymous user should be able to create a new record if the table exists and grants full permissions"
		);
	}
}

#[tokio::test]
async fn check_permissions_auth_disabled() {
	let auth_enabled = false;
	//
	// Test common scenarios
	//
	common_permissions_checks(auth_enabled).await;

	//
	// Test Anonymous user
	//

	// When the table doesn't exist
	{
		let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

		let mut resp = ds
			.execute("CREATE person", &Session::default().with_ns("NS").with_db("DB"), None)
			.await
			.unwrap();
		let res = resp.remove(0).output();

		assert!(
			res.unwrap() != Value::Array(Array::new()),
			"{}",
			"anonymous user should be able to create the table"
		);
	}

	// When the table exists but grants no permissions
	{
		let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

		let mut resp = ds
			.execute(
				"DEFINE TABLE person PERMISSIONS NONE",
				&Session::owner().with_ns("NS").with_db("DB"),
				None,
			)
			.await
			.unwrap();
		let res = resp.remove(0).output();
		assert!(res.is_ok(), "failed to create table: {:?}", res);

		let mut resp = ds
			.execute("CREATE person", &Session::default().with_ns("NS").with_db("DB"), None)
			.await
			.unwrap();
		let res = resp.remove(0).output();

		assert!(
			res.unwrap() != Value::Array(Array::new()),
			"{}",
			"anonymous user should not be able to create a new record if the table exists but has no permissions"
		);
	}

	{
		let (_, ds) = new_ds("NS", "DB", auth_enabled).await.unwrap();

		// When the table exists and grants full permissions
		let mut resp = ds
			.execute(
				"DEFINE TABLE person PERMISSIONS FULL",
				&Session::owner().with_ns("NS").with_db("DB"),
				None,
			)
			.await
			.unwrap();
		let res = resp.remove(0).output();
		assert!(res.is_ok(), "failed to create table: {:?}", res);

		let mut resp = ds
			.execute("CREATE person", &Session::default().with_ns("NS").with_db("DB"), None)
			.await
			.unwrap();
		let res = resp.remove(0).output();

		assert!(
			res.unwrap() != Value::Array(Array::new()),
			"{}",
			"anonymous user should be able to create a new record if the table exists and grants full permissions"
		);
	}
}
