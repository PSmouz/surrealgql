//! A permission that compares an indexed field with `$auth` is offered to the index access path,
//! and the plan built for one session is the plan every session running the same text uses: the
//! session's record is read when the scan opens, never folded into the plan.

use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_types::{RecordId, ToSql, Value};

use crate::helpers::new_ds;

fn record_session(id: &str) -> Session {
	Session::for_record(
		"test",
		"test",
		"account",
		Value::RecordId(RecordId::new("user", id.to_string())),
	)
}

async fn answer(
	dbs: &surrealdb_core::kvs::Datastore,
	session: &Session,
	sql: &str,
) -> Result<String> {
	let mut responses = dbs.execute(sql, session, None).await?;
	let last = responses.pop().expect("a statement result");
	Ok(last.result?.to_sql())
}

#[tokio::test]
async fn sessions_sharing_a_query_text_each_see_their_own_rows() -> Result<()> {
	let (_, dbs) = new_ds("test", "test", true).await?;
	let owner = Session::owner().with_ns("test").with_db("test");
	for res in dbs
		.execute(
			r#"
				DEFINE TABLE vec SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth;
				DEFINE INDEX idx_owner ON vec FIELDS owner;
				INSERT INTO vec [
					{ id: vec:1, owner: user:alice },
					{ id: vec:2, owner: user:bob },
					{ id: vec:3, owner: user:alice },
				];
			"#,
			&owner,
			None,
		)
		.await?
	{
		res.result?;
	}

	let sql = "SELECT VALUE id FROM vec ORDER BY id";
	let alice = record_session("alice");
	let bob = record_session("bob");
	// Alternate the sessions so a plan built for the first caller would be reused by the second.
	for _ in 0..2 {
		assert_eq!(answer(&dbs, &alice, sql).await?, "[vec:1, vec:3]");
		assert_eq!(answer(&dbs, &bob, sql).await?, "[vec:2]");
	}
	assert_eq!(answer(&dbs, &owner, sql).await?, "[vec:1, vec:2, vec:3]");
	Ok(())
}

/// `$auth` is NONE for a caller with no record behind it. A permission of `owner = $auth.id` then
/// compares the indexed field with NONE when the scan opens, and a row whose `owner` is unset is
/// the only one it admits.
#[tokio::test]
async fn a_session_without_a_record_reads_none_for_auth() -> Result<()> {
	let (_, dbs) = new_ds("test", "test", true).await?;
	let owner = Session::owner().with_ns("test").with_db("test");
	for res in dbs
		.execute(
			r#"
				DEFINE TABLE vec SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth.id;
				DEFINE INDEX idx_owner ON vec FIELDS owner;
				INSERT INTO vec [
					{ id: vec:1, owner: user:alice },
					{ id: vec:2 },
					{ id: vec:3, owner: user:bob },
				];
			"#,
			&owner,
			None,
		)
		.await?
	{
		res.result?;
	}

	let sql = "SELECT VALUE id FROM vec ORDER BY id";
	let guest = Session::default().with_ns("test").with_db("test");
	assert_eq!(answer(&dbs, &guest, sql).await?, "[vec:2]");
	assert_eq!(answer(&dbs, &record_session("alice"), sql).await?, "[vec:1]");
	Ok(())
}
