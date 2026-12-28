use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_core::syn;
use surrealdb_types::{Array, Value};

use crate::helpers::new_ds;

#[tokio::test]
async fn changefeed_with_ts() -> Result<()> {
	let (_, db) = new_ds("test-cf-ts", "test-cf-ts", false).await?;
	let ses = Session::owner().with_ns("test-cf-ts").with_db("test-cf-ts");
	// Enable change feeds
	let sql = "
	DEFINE TABLE user CHANGEFEED 1h;
	";
	let mut res = db.execute(sql, &ses, None).await?;
	res.remove(0).result.unwrap();

	// Create and update users
	let sql = "
        CREATE user:amos SET name = 'Amos';
        CREATE user:jane SET name = 'Jane';
        UPDATE user:amos SET name = 'AMOS';
    ";
	let table = "user";
	let res = db.execute(sql, &ses, None).await?;
	for res in res {
		res.result?;
	}
	let sql = format!("UPDATE {table} SET name = 'Doe'");
	let users = db.execute(&sql, &ses, None).await?.remove(0).result?;
	let expected = syn::value(
		"[
		{
			id: user:amos,
			name: 'Doe',
		},
		{
			id: user:jane,
			name: 'Doe',
		},
	]",
	)
	.unwrap();
	assert_eq!(users, expected);
	let sql = format!("SELECT * FROM {table}");
	let users = db.execute(&sql, &ses, None).await?.remove(0).result?;
	assert_eq!(users, expected);
	let sql = "
        SHOW CHANGES FOR TABLE user SINCE 0 LIMIT 10;
    ";
	let value: Value = db.execute(sql, &ses, None).await?.remove(0).result?;
	let Value::Array(array) = value.clone() else {
		unreachable!()
	};
	assert_eq!(array.len(), 5);
	// DEFINE TABLE
	let a = array.first().unwrap();
	let Value::Object(a) = a else {
		unreachable!()
	};
	let Value::Number(versionstamp1) = a.get("versionstamp").unwrap() else {
		unreachable!()
	};
	let changes = a.get("changes").unwrap().to_owned();
	assert_eq!(
		changes,
		syn::value(
			"[
		{
			define_table: {
				id: 0,
				name: 'user',
				changefeed: {
					expiry: 1h,
					original: false,
				},
				drop: false,
				kind: {
					kind: 'ANY',
				},
				permissions: {
					create: false,
					delete: false,
					select: false,
					update: false,
				},
				schemafull: false,
			}
		}
	]"
		)
		.unwrap()
	);
	// UPDATE user:amos
	let a = &array[1];
	let Value::Object(a) = a else {
		unreachable!()
	};
	let Value::Number(versionstamp2) = a.get("versionstamp").unwrap() else {
		unreachable!()
	};
	let changes = a.get("changes").unwrap().to_owned();
	assert_eq!(
		changes,
		syn::value(
			"[
		{
			update: {
				id: user:amos,
				name: 'Amos'
			}
		}
	]"
		)
		.unwrap()
	);
	// UPDATE user:jane
	let a = &array[2];
	let Value::Object(a) = a else {
		unreachable!()
	};
	let Value::Number(versionstamp3) = a.get("versionstamp").unwrap() else {
		unreachable!()
	};
	assert!(versionstamp2 < versionstamp3);
	let changes = a.get("changes").unwrap().to_owned();
	assert_eq!(
		changes,
		syn::value(
			"[
					{
						 update: {
							 id: user:jane,
							 name: 'Jane'
						 }
					}
	]"
		)
		.unwrap()
	);
	// UPDATE user:amos
	let a = &array[3];
	let Value::Object(a) = a else {
		unreachable!()
	};
	let Value::Number(versionstamp4) = a.get("versionstamp").unwrap() else {
		unreachable!()
	};
	assert!(versionstamp3 < versionstamp4);
	let changes = a.get("changes").unwrap().to_owned();
	assert_eq!(
		changes,
		syn::value(
			"[
		{
			update: {
				id: user:amos,
				name: 'AMOS'
			}
		}
	]"
		)
		.unwrap()
	);
	// UPDATE table
	let a = &array[4];
	let Value::Object(a) = a else {
		unreachable!()
	};
	let Value::Number(versionstamp5) = a.get("versionstamp").unwrap() else {
		unreachable!()
	};
	assert!(versionstamp4 < versionstamp5);
	let changes = a.get("changes").unwrap().to_owned();
	assert_eq!(
		changes,
		syn::value(
			"[
		{
			update: {
				id: user:amos,
				name: 'Doe'
			}
		},
		{
			update: {
				id: user:jane,
				name: 'Doe'
			}
		}
	]"
		)
		.unwrap()
	);
	//
	// Show changes using versionstamp1 (should exclude DEFINE TABLE, return 4 items)
	//
	let vs1_int = versionstamp1.to_int().unwrap() as u64 + 1;
	let sql = format!("SHOW CHANGES FOR TABLE user SINCE {vs1_int} LIMIT 10; ");
	let value: Value = db.execute(&sql, &ses, None).await?.remove(0).result?;
	let Value::Array(array) = value.clone() else {
		unreachable!()
	};
	assert_eq!(array.len(), 4);

	//
	// Show changes using a versionstamp past all operations (should return 0 items)
	//
	// Use versionstamp5 (last operation) which was extracted earlier
	let vs5_int = versionstamp5.to_int().unwrap() as u64 + 1;
	let sql = format!("SHOW CHANGES FOR TABLE user SINCE {vs5_int} LIMIT 10; ");
	let value: Value = db.execute(&sql, &ses, None).await?.remove(0).result?;
	let Value::Array(array) = value else {
		unreachable!()
	};
	assert_eq!(array.len(), 0);
	Ok(())
}

#[tokio::test]
async fn test_changefeed_gc_cycle_removed() -> Result<()> {
	let (_, db) = new_ds("test-cf-ts", "test-cf-ts", false).await?;
	let ses = Session::owner().with_ns("test-cf-ts").with_db("test-cf-ts");

	let src = r#"
		DEFINE TABLE t CHANGEFEED 1ns;
	"#;
	let mut res = db.execute(src, &ses, None).await?;
	res.remove(0).result.unwrap();

	let src = r#"
		SHOW CHANGES FOR TABLE t SINCE 0;
	"#;
	let mut res = db.execute(src, &ses, None).await?;
	let res1 = res.remove(0).result.unwrap();
	assert_eq!(
		res1.get(0).get("changes"),
		syn::value(
			r#"
			[{
				define_table: {
					changefeed: {
						expiry: 1ns,
						original: false,
					},
					drop: false,
					id: 0,
					kind: {
						kind: 'ANY'
					},
					name: 't',
					permissions: {
						create: false,
						delete: false,
						select: false,
						update: false,
					},
					schemafull: false
				}
			}]
		]"#
		)
		.unwrap()
	);

	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	db.changefeed_process(&std::time::Duration::from_secs(1), &Default::default()).await.unwrap();

	let src = r#"
		SHOW CHANGES FOR TABLE t SINCE 0;
	"#;
	let mut res = db.execute(src, &ses, None).await?;
	let res1 = res.remove(0).result.unwrap();
	assert_eq!(res1, syn::value(r#"[]"#).unwrap());
	Ok(())
}

#[tokio::test]
async fn test_changefeed_gc_cycle_kept() -> Result<()> {
	let (_, db) = new_ds("test-cf-ts", "test-cf-ts", false).await?;
	let ses = Session::owner().with_ns("test-cf-ts").with_db("test-cf-ts");

	let src = r#"
		DEFINE TABLE t CHANGEFEED 1d;
	"#;
	let mut res = db.execute(src, &ses, None).await?;
	res.remove(0).result.unwrap();

	let src = r#"
		SHOW CHANGES FOR TABLE t SINCE 0;
	"#;
	let mut res = db.execute(src, &ses, None).await?;
	let res1 = res.remove(0).result.unwrap();
	assert_eq!(
		res1.get(0).get("changes"),
		syn::value(
			r#"
			[{
				define_table: {
					changefeed: {
						expiry: 1d,
						original: false,
					},
					drop: false,
					id: 0,
					kind: {
						kind: 'ANY'
					},
					name: 't',
					permissions: {
						create: false,
						delete: false,
						select: false,
						update: false,
					},
					schemafull: false
				}
			}]
		]"#
		)
		.unwrap()
	);

	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	db.changefeed_process(&std::time::Duration::from_secs(1), &Default::default()).await.unwrap();

	let src = r#"
		SHOW CHANGES FOR TABLE t SINCE 0;
	"#;
	let mut res = db.execute(src, &ses, None).await?;
	let res1 = res.remove(0).result.unwrap();
	assert_eq!(
		res1.get(0).get("changes"),
		syn::value(
			r#"
			[{
				define_table: {
					changefeed: {
						expiry: 1d,
						original: false,
					},
					drop: false,
					id: 0,
					kind: {
						kind: 'ANY'
					},
					name: 't',
					permissions: {
						create: false,
						delete: false,
						select: false,
						update: false,
					},
					schemafull: false
				}
			}]"#
		)
		.unwrap()
	);

	Ok(())
}

/// `SHOW CHANGES` reads the changefeed as stored, without the per-field
/// `PERMISSIONS FOR select` pass a `SELECT` applies, so it is served only to a
/// caller exempt from `View` permission checks. A database-level principal that
/// holds no system role passes the actor-level gate yet is permission-checked,
/// so it is refused; a database-level Viewer, and a root Viewer, are exempt and
/// read the feed.
#[test_log::test(tokio::test)]
async fn show_changes_is_administrator_only() -> Result<()> {
	use std::sync::Arc;

	use surrealdb_iam::{Actor, Auth, Level, Role};

	let ns = "test-cf-perms";
	let db = "test-cf-perms";
	let (_, dbs) = new_ds(ns, db, true).await?;
	let owner = Session::owner().with_ns(ns).with_db(db);

	// A changefeed that records a field no permission-checked caller may `SELECT`.
	let setup = "
		DEFINE TABLE t CHANGEFEED 1h PERMISSIONS FOR select, create, update FULL;
		DEFINE FIELD counter ON t TYPE option<number> PERMISSIONS FOR select FULL;
		DEFINE FIELD secret ON t TYPE option<string> PERMISSIONS FOR select NONE, FOR create, update FULL;
		CREATE t:1 SET counter = 1, secret = 'TOPSECRET';
		UPDATE t:1 SET counter = 2, secret = 'TOPSECRET2';
	";
	let res = &mut dbs.execute(setup, &owner, None).await?;
	for r in res.drain(..) {
		r.result?;
	}

	// A database-level principal with no system role: covered by the actor-level
	// gate, but permission-checked, so `SHOW CHANGES` is refused.
	let limited = Session {
		au: Arc::new(Auth::new(Actor::new(
			"limited".to_string(),
			vec![],
			Level::Database(ns.to_string(), db.to_string()),
		))),
		..Session::default().with_ns(ns).with_db(db)
	};
	let res = &mut dbs.execute("SHOW CHANGES FOR TABLE t SINCE 0", &limited, None).await?;
	assert_eq!(res.len(), 1);
	let err = res.remove(0).result.expect_err("a permission-checked caller must be refused");
	assert!(
		err.to_string().contains("Not enough permissions"),
		"expected a permission refusal, got: {err}"
	);

	// A database-level Viewer is exempt from the check and reads the feed.
	let viewer = Session::for_level(Level::Database(ns.to_string(), db.to_string()), Role::Viewer)
		.with_ns(ns)
		.with_db(db);
	let res = &mut dbs.execute("SHOW CHANGES FOR TABLE t SINCE 0", &viewer, None).await?;
	assert_eq!(res.len(), 1);
	let changes = res.remove(0).result?;
	assert_ne!(changes, Value::Array(Array::new()), "a database Viewer must still read the feed");

	// A root Viewer is likewise exempt.
	let root_viewer = Session::for_level(Level::Root, Role::Viewer).with_ns(ns).with_db(db);
	let res = &mut dbs.execute("SHOW CHANGES FOR TABLE t SINCE 0", &root_viewer, None).await?;
	assert_eq!(res.len(), 1);
	let changes = res.remove(0).result?;
	assert_ne!(changes, Value::Array(Array::new()), "a root Viewer must still read the feed");

	Ok(())
}
