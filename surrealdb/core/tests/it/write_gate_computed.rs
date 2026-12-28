//! Regression tests for table write `PERMISSIONS` predicates that read a
//! `COMPUTED` field (GHSA-f6h4-5xf2-86q9).
//!
//! A computed field is stripped before storage, so the record a write gate is
//! evaluated against carries no value for it; read as `NONE`, a deny-intended
//! clause such as `WHERE blocked != true` lets every caller through. The gate
//! materialises the computed fields its predicate reads, each after the
//! computed fields it reads in turn, on a scratch copy — the derived values
//! never reach storage — on every write pipeline, not only create/update/delete.

use std::sync::Arc;

use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_iam::Auth;
use surrealdb_types::ToSql;

use crate::helpers::new_ds;

/// A database record-access session for `account:<name>`, the identity a
/// `DEFINE ACCESS ... TYPE RECORD` user carries. Table permissions are enforced
/// for it, unlike a system user.
fn record_session(name: &str) -> Session {
	Session {
		au: Arc::new(Auth::for_record(format!("account:{name}"), "test", "test", "user")),
		ns: Some("test".to_owned()),
		db: Some("test".to_owned()),
		ac: Some("user".to_owned()),
		..Session::default()
	}
}

/// The derived value a write gate reads must not be written to storage. The
/// gate is evaluated against a scratch copy; `store_record_data` persists
/// `self.current`, which must keep its stored shape.
#[tokio::test]
async fn write_gate_computed_field_not_persisted() -> Result<()> {
	let (_, ds) = new_ds("test", "test", true).await?;
	let owner = Session::owner().with_ns("test").with_db("test");

	// The create/update clauses PASS (`gate` computes to true): the point of this
	// test is what reaches storage on an allowed write, not the deny decision.
	ds.execute(
		"DEFINE ACCESS user ON DATABASE TYPE RECORD
			SIGNUP ( CREATE type::record('account', $id) )
			SIGNIN ( SELECT * FROM type::record('account', $id) )
			DURATION FOR TOKEN 1h, FOR SESSION 1h;
		 DEFINE TABLE keep SCHEMALESS
			PERMISSIONS FOR select FULL, FOR create, update WHERE gate = true;
		 DEFINE FIELD gate ON keep COMPUTED true;
		 CREATE account:alice;",
		&owner,
		None,
	)
	.await?;

	// The record user's create gate reads the COMPUTED `gate`, so it is
	// materialised for the gate to observe.
	let alice = record_session("alice");
	let out = ds.execute("CREATE keep:1 SET name = 'x'", &alice, None).await?.remove(0).output()?;
	assert!(
		out.to_sql().contains("gate: true"),
		"the create gate must observe the computed value and allow the write: {}",
		out.to_sql()
	);

	// Drop the COMPUTED definition so the read-time overlay is gone: a schemaless
	// SELECT then returns only what is stored. A `gate` here would mean the
	// derived value had been persisted by the gate.
	ds.execute("REMOVE FIELD gate ON keep", &owner, None).await?;
	let stored =
		ds.execute("SELECT * FROM keep:1", &owner, None).await?.remove(0).output()?.to_sql();
	assert_eq!(
		stored, "[{ id: keep:1, name: 'x' }]",
		"a computed field a write gate reads must not be persisted: {stored}"
	);

	Ok(())
}
