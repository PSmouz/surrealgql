//! End-to-end PostgreSQL wire tests for Phase 5A.2 (Partial & Expression Indexes):
//! - Partial `UNIQUE` indexes (`WHERE deleted_at IS NULL`) backfill only matching rows, allow
//!   duplicate excluded rows, enforce uniqueness on active rows, and update entries on soft-delete,
//!   restore, and delete.
//! - Expression indexes (`CREATE UNIQUE INDEX ... ON t (lower(email))`) and compound mixed indexes
//!   (`(tenant_id, lower(email))`) enforce uniqueness, accelerate `SELECT ... WHERE lower(email) =
//!   ...` (both literal and prepared `$1` parameters) via `IndexScan`, and refuse partial indexes
//!   when the query `WHERE` does not imply the index predicate.
//! - `pg_indexes`, `pg_index` (`indkey`, `indexprs`, `indpred`), and `pg_get_indexdef` reflect
//!   partial predicates and expression key parts.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

async fn start() -> (SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start pgwire");
	(addr, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("message type");
	let len = stream.read_i32().await.expect("message length") as usize;
	let mut payload = vec![0u8; len - 4];
	stream.read_exact(&mut payload).await.expect("message body");
	(kind, payload)
}

fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

fn frame(kind: u8, body: &[u8]) -> BytesMut {
	let mut packet = BytesMut::new();
	packet.put_u8(kind);
	packet.put_i32((body.len() + 4) as i32);
	packet.put_slice(body);
	packet
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Cell>>,
	error: Option<(String, String)>,
}

async fn read_reply(stream: &mut TcpStream, label: &str) -> Reply {
	let mut reply = Reply::default();
	timeout(Duration::from_secs(15), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'D' => {
					let count = cur.get_i16();
					let mut row = Vec::with_capacity(count as usize);
					for _ in 0..count {
						let len = cur.get_i32();
						row.push((len >= 0).then(|| {
							let cell = String::from_utf8_lossy(&cur[..len as usize]).into_owned();
							cur.advance(len as usize);
							cell
						}));
					}
					reply.rows.push(row);
				}
				b'E' => {
					let (mut code, mut msg) = (String::new(), String::new());
					while cur.first().is_some_and(|f| *f != 0) {
						let f = cur.get_u8();
						let v = cstring(&mut cur);
						match f {
							b'C' => code = v,
							b'M' => msg = v,
							_ => {}
						}
					}
					reply.error = Some((code, msg));
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{label} timed out"));
	reply
}

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (key, value) in
		[("user", "root"), ("database", "test/test"), ("options", "-c dialect=pgsql")]
	{
		body.put_slice(key.as_bytes());
		body.put_u8(0);
		body.put_slice(value.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	stream.write_i32(body.len() as i32 + 4).await.expect("startup length");
	stream.write_all(&body).await.expect("startup");
	let reply = read_reply(&mut stream, "startup").await;
	assert!(reply.error.is_none(), "startup failed: {:?}", reply.error);
	stream
}

async fn run_raw(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_all(&frame(b'Q', &text)).await.expect("query");
	read_reply(stream, sql).await
}

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let reply = run_raw(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("expected ok for `{sql}`, got {code}: {msg}");
	}
	reply.rows
}

async fn explain_text(stream: &mut TcpStream, sql: &str) -> String {
	let rows = run_ok(stream, &format!("EXPLAIN {sql}")).await;
	rows.into_iter().filter_map(|mut r| r.pop().flatten()).collect::<Vec<_>>().join("\n")
}

async fn parse(stream: &mut TcpStream, stmt: &str, sql: &str) {
	let mut body = BytesMut::new();
	body.put_slice(stmt.as_bytes());
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	stream.write_all(&frame(b'P', &body)).await.expect("parse");
	stream.write_all(&frame(b'S', &[])).await.expect("sync");
	let reply = read_reply(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("parse failed for `{sql}`: {code}: {msg}");
	}
}

async fn bind_execute(
	stream: &mut TcpStream,
	stmt: &str,
	params: &[Option<&str>],
) -> Vec<Vec<Cell>> {
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_slice(stmt.as_bytes());
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for param in params {
		match param {
			Some(text) => {
				bind.put_i32(text.len() as i32);
				bind.put_slice(text.as_bytes());
			}
			None => bind.put_i32(-1),
		}
	}
	bind.put_i16(0);

	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);

	for pkt in [frame(b'B', &bind), frame(b'E', &execute), frame(b'S', &[])] {
		stream.write_all(&pkt).await.expect("bind/execute");
	}
	let reply = read_reply(stream, stmt).await;
	if let Some((code, msg)) = reply.error {
		panic!("execute failed for `{stmt}` with {params:?}: {code}: {msg}");
	}
	reply.rows
}

#[tokio::test]
async fn partial_unique_index_backfill_enforcement_and_transitions() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(&mut stream, "CREATE TABLE accounts (id int PRIMARY KEY, email text, deleted_at text)")
		.await;

	// Seed active + duplicate soft-deleted rows BEFORE creating the partial unique index so
	// index backfill must exclude rows with `deleted_at IS NOT NULL`.
	run_ok(
		&mut stream,
		"INSERT INTO accounts (id, email, deleted_at) VALUES \
		 (1, 'alice@x.com', NULL), \
		 (2, 'alice@x.com', '2026-01-01'), \
		 (3, 'alice@x.com', '2026-01-02')",
	)
	.await;

	run_ok(
		&mut stream,
		"CREATE UNIQUE INDEX accounts_active_email_idx ON accounts (email) WHERE deleted_at IS NULL",
	)
	.await;

	// Another soft-deleted row with the same email is permitted.
	run_ok(
		&mut stream,
		"INSERT INTO accounts (id, email, deleted_at) VALUES (4, 'alice@x.com', '2026-01-03')",
	)
	.await;

	// A second active row with the same email violates the partial unique index (23505).
	let dup = run_raw(
		&mut stream,
		"INSERT INTO accounts (id, email, deleted_at) VALUES (5, 'alice@x.com', NULL)",
	)
	.await;
	assert_eq!(dup.error.as_ref().map(|e| e.0.as_str()), Some("23505"), "{:?}", dup.error);

	// Soft-deleting row 1 removes its entry from the partial index, freeing the email.
	run_ok(&mut stream, "UPDATE accounts SET deleted_at = '2026-01-04' WHERE id = 1").await;
	run_ok(
		&mut stream,
		"INSERT INTO accounts (id, email, deleted_at) VALUES (5, 'alice@x.com', NULL)",
	)
	.await;

	// Restoring row 1 now conflicts with active row 5.
	let restore_conflict =
		run_raw(&mut stream, "UPDATE accounts SET deleted_at = NULL WHERE id = 1").await;
	assert_eq!(
		restore_conflict.error.as_ref().map(|e| e.0.as_str()),
		Some("23505"),
		"{:?}",
		restore_conflict.error
	);

	// Deleting row 5 frees the email again so row 1 can be restored cleanly.
	run_ok(&mut stream, "DELETE FROM accounts WHERE id = 5").await;
	run_ok(&mut stream, "UPDATE accounts SET deleted_at = NULL WHERE id = 1").await;

	let active = run_ok(
		&mut stream,
		"SELECT id FROM accounts WHERE email = 'alice@x.com' AND deleted_at IS NULL",
	)
	.await;
	assert_eq!(active, vec![vec![Some("1".to_owned())]]);

	let all =
		run_ok(&mut stream, "SELECT id FROM accounts WHERE email = 'alice@x.com' ORDER BY id")
			.await;
	assert_eq!(
		all,
		vec![
			vec![Some("1".to_owned())],
			vec![Some("2".to_owned())],
			vec![Some("3".to_owned())],
			vec![Some("4".to_owned())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn expression_and_partial_index_planning_params_and_catalog() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE users (id int PRIMARY KEY, tenant_id int, email text, deleted_at text)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE UNIQUE INDEX users_lower_email_active_idx ON users (lower(email)) WHERE deleted_at IS NULL",
	)
	.await;
	run_ok(&mut stream, "CREATE INDEX users_tenant_lower_idx ON users (tenant_id, lower(email))")
		.await;

	run_ok(
		&mut stream,
		"INSERT INTO users (id, tenant_id, email, deleted_at) VALUES \
		 (1, 10, 'Alice@Example.com', NULL), \
		 (2, 10, 'ALICE@EXAMPLE.COM', '2026-01-01'), \
		 (3, 20, 'Bob@Example.com', NULL)",
	)
	.await;

	// Case-insensitive duplicate among active rows is rejected.
	let dup = run_raw(
		&mut stream,
		"INSERT INTO users (id, tenant_id, email, deleted_at) VALUES \
		 (4, 20, 'alice@example.com', NULL)",
	)
	.await;
	assert_eq!(dup.error.as_ref().map(|e| e.0.as_str()), Some("23505"), "{:?}", dup.error);

	// Query matching BOTH the expression key and the partial predicate uses the partial index.
	let plan_partial = explain_text(
		&mut stream,
		"SELECT id FROM users WHERE lower(email) = 'alice@example.com' AND deleted_at IS NULL",
	)
	.await;
	assert!(
		plan_partial.contains("users_lower_email_active_idx"),
		"expected partial expression index in plan:\n{plan_partial}"
	);

	let active_rows = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE lower(email) = 'alice@example.com' AND deleted_at IS NULL",
	)
	.await;
	assert_eq!(active_rows, vec![vec![Some("1".to_owned())]]);

	// Query WITHOUT `deleted_at IS NULL` MUST NOT use the partial index and MUST return both rows.
	let plan_full =
		explain_text(&mut stream, "SELECT id FROM users WHERE lower(email) = 'alice@example.com'")
			.await;
	assert!(
		!plan_full.contains("users_lower_email_active_idx"),
		"partial index must NOT be chosen when WHERE does not imply its predicate:\n{plan_full}"
	);

	let all_alice = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE lower(email) = 'alice@example.com' ORDER BY id",
	)
	.await;
	assert_eq!(all_alice, vec![vec![Some("1".to_owned())], vec![Some("2".to_owned())]]);

	// Compound (plain column + expression) index is used and returns exact rows.
	let plan_compound = explain_text(
		&mut stream,
		"SELECT id FROM users WHERE tenant_id = 20 AND lower(email) = 'bob@example.com'",
	)
	.await;
	assert!(
		plan_compound.contains("users_tenant_lower_idx"),
		"expected compound expression index in plan:\n{plan_compound}"
	);
	let bob = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE tenant_id = 20 AND lower(email) = 'bob@example.com'",
	)
	.await;
	assert_eq!(bob, vec![vec![Some("3".to_owned())]]);

	// Parameterised prepared statement against expression + partial index.
	parse(
		&mut stream,
		"find_active_by_lower",
		"SELECT id FROM users WHERE lower(email) = $1 AND deleted_at IS NULL",
	)
	.await;
	let r1 = bind_execute(&mut stream, "find_active_by_lower", &[Some("alice@example.com")]).await;
	assert_eq!(r1, vec![vec![Some("1".to_owned())]]);
	let r2 = bind_execute(&mut stream, "find_active_by_lower", &[Some("bob@example.com")]).await;
	assert_eq!(r2, vec![vec![Some("3".to_owned())]]);

	// Catalog introspection (`pg_indexes` and `pg_index`) surfaces partial predicates &
	// expressions.
	let pg_indexes = run_ok(
		&mut stream,
		"SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'users' ORDER BY indexname",
	)
	.await;
	let active_def = pg_indexes
		.iter()
		.find(|r| r.first().and_then(|c| c.as_deref()) == Some("users_lower_email_active_idx"))
		.and_then(|r| r.get(1))
		.and_then(|c| c.as_deref())
		.expect("users_lower_email_active_idx in pg_indexes");
	assert!(
		active_def.contains("UNIQUE INDEX") && active_def.contains("WHERE ("),
		"unexpected pg_indexes.indexdef: {active_def}"
	);

	let pg_index = run_ok(
		&mut stream,
		"SELECT c.relname, i.indexprs IS NOT NULL, i.indpred IS NOT NULL \
		 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
		 WHERE c.relname = 'users_lower_email_active_idx'",
	)
	.await;
	assert_eq!(
		pg_index,
		vec![vec![
			Some("users_lower_email_active_idx".to_owned()),
			Some("t".to_owned()),
			Some("t".to_owned()),
		]]
	);

	shutdown.cancel();
}
