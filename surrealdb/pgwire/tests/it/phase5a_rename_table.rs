//! End-to-end PostgreSQL wire tests for Phase 5A.5 (Table Rename):
//! - `ALTER TABLE old RENAME TO new` preserves rows, custom record-ID primary keys, defaults,
//!   collations (`citext`), `CHECK` constraints, functional/expression indexes, partial `WHERE`
//!   indexes, and schema qualification (`app.t1` -> `app.t2`).
//! - Incoming record-link foreign keys (including `ON DELETE CASCADE`) and self-referencing foreign
//!   keys are rewired to the new table name atomically.
//! - `ALTER TABLE IF EXISTS missing RENAME TO x` is a no-op; renaming onto an existing table
//!   returns `42P07`; renaming a table with a dependent view is refused loudly.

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

#[tokio::test]
async fn pg_rename_table_preserves_rows_pks_collations_checks_and_indexes() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	run_ok(
		&mut s,
		"CREATE TABLE members ( \
		     member_id INT PRIMARY KEY, \
		     handle CITEXT UNIQUE, \
		     tag TEXT, \
		     active BOOLEAN NOT NULL DEFAULT true, \
		     age INT NOT NULL DEFAULT 18 CHECK (age >= 0) \
		 )",
	)
	.await;
	run_ok(&mut s, "CREATE INDEX idx_lower_tag ON members (LOWER(tag))").await;
	run_ok(&mut s, "CREATE UNIQUE INDEX idx_active_tag ON members (tag) WHERE active = true").await;
	run_ok(
		&mut s,
		"INSERT INTO members (member_id, handle, tag, active, age) VALUES \
		 (10, 'Alice', 'Alpha', true, 30), \
		 (20, 'Bob', 'Alpha', false, 25)",
	)
	.await;

	run_ok(&mut s, "ALTER TABLE members RENAME TO accounts").await;

	// Old table no longer exists.
	let missing = run_raw(&mut s, "SELECT * FROM members").await;
	assert!(missing.error.is_some(), "old table should be gone");

	// Rows and custom PK column survive intact.
	let rows = run_ok(
		&mut s,
		"SELECT member_id, handle, tag, active, age FROM accounts ORDER BY member_id",
	)
	.await;
	assert_eq!(
		rows,
		vec![
			vec![
				Some("10".into()),
				Some("Alice".into()),
				Some("Alpha".into()),
				Some("t".into()),
				Some("30".into()),
			],
			vec![
				Some("20".into()),
				Some("Bob".into()),
				Some("Alpha".into()),
				Some("f".into()),
				Some("25".into()),
			],
		]
	);

	// Citext collation equality and UNIQUE constraint survive.
	let ci_hit = run_ok(&mut s, "SELECT member_id FROM accounts WHERE handle = 'ALICE'").await;
	assert_eq!(ci_hit, vec![vec![Some("10".into())]]);
	let dup_ci = run_raw(
		&mut s,
		"INSERT INTO accounts (member_id, handle, tag) VALUES (30, 'alice', 'Beta')",
	)
	.await;
	assert_eq!(dup_ci.error.as_ref().map(|(c, _)| c.as_str()), Some("23505"), "{dup_ci:?}");

	// Partial UNIQUE index continues enforcing only active rows.
	let dup_partial = run_raw(
		&mut s,
		"INSERT INTO accounts (member_id, handle, tag, active) VALUES (31, 'Carol', 'Alpha', true)",
	)
	.await;
	assert_eq!(
		dup_partial.error.as_ref().map(|(c, _)| c.as_str()),
		Some("23505"),
		"{dup_partial:?}"
	);
	run_ok(
		&mut s,
		"INSERT INTO accounts (member_id, handle, tag, active) VALUES (31, 'Carol', 'Alpha', false)",
	)
	.await;

	// DEFAULT fires on new inserts without clobbering existing rows.
	let carol_age = run_ok(&mut s, "SELECT age FROM accounts WHERE member_id = 31").await;
	assert_eq!(carol_age, vec![vec![Some("18".into())]]);

	// CHECK constraint continues enforcing.
	let bad_check = run_raw(
		&mut s,
		"INSERT INTO accounts (member_id, handle, tag, age) VALUES (32, 'Dan', 'Gamma', -1)",
	)
	.await;
	assert_eq!(bad_check.error.as_ref().map(|(c, _)| c.as_str()), Some("23514"), "{bad_check:?}");

	// Functional index continues serving queries.
	let fn_hit = run_ok(
		&mut s,
		"SELECT member_id FROM accounts WHERE LOWER(tag) = 'alpha' ORDER BY member_id",
	)
	.await;
	assert_eq!(
		fn_hit,
		vec![vec![Some("10".into())], vec![Some("20".into())], vec![Some("31".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_rename_table_rewires_incoming_and_self_fks_and_preserves_schema() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	// Incoming FK with ON DELETE CASCADE.
	run_ok(&mut s, "CREATE TABLE parent (id INT PRIMARY KEY, name TEXT NOT NULL)").await;
	run_ok(
		&mut s,
		"CREATE TABLE child (id INT PRIMARY KEY, parent_id INT REFERENCES parent(id) ON DELETE CASCADE)",
	)
	.await;
	run_ok(&mut s, "INSERT INTO parent (id, name) VALUES (1, 'P1'), (2, 'P2')").await;
	run_ok(&mut s, "INSERT INTO child (id, parent_id) VALUES (100, 1), (101, 2), (102, NULL)")
		.await;

	run_ok(&mut s, "ALTER TABLE parent RENAME TO parents").await;

	let joined = run_ok(
		&mut s,
		"SELECT c.id, p.name FROM child c JOIN parents p ON c.parent_id = p.id ORDER BY c.id",
	)
	.await;
	assert_eq!(
		joined,
		vec![
			vec![Some("100".into()), Some("P1".into())],
			vec![Some("101".into()), Some("P2".into())],
		]
	);

	// FK enforcement rejects nonexistent parent on renamed table.
	let bad_fk = run_raw(&mut s, "INSERT INTO child (id, parent_id) VALUES (103, 999)").await;
	assert_eq!(bad_fk.error.as_ref().map(|(c, _)| c.as_str()), Some("23503"), "{bad_fk:?}");

	// ON DELETE CASCADE still cascades when deleting from `parents`.
	run_ok(&mut s, "DELETE FROM parents WHERE id = 1").await;
	let remaining = run_ok(&mut s, "SELECT id FROM child ORDER BY id").await;
	assert_eq!(remaining, vec![vec![Some("101".into())], vec![Some("102".into())]]);

	// Self-referencing FK tree survives rename.
	run_ok(
		&mut s,
		"CREATE TABLE node (id INT PRIMARY KEY, parent_id INT REFERENCES node(id), label TEXT)",
	)
	.await;
	run_ok(
		&mut s,
		"INSERT INTO node (id, parent_id, label) VALUES (1, NULL, 'root'), (2, 1, 'leaf')",
	)
	.await;
	run_ok(&mut s, "ALTER TABLE node RENAME TO nodes").await;
	let tree =
		run_ok(&mut s, "SELECT c.label, p.label FROM nodes c JOIN nodes p ON c.parent_id = p.id")
			.await;
	assert_eq!(tree, vec![vec![Some("leaf".into()), Some("root".into())]]);

	// Schema-qualified rename keeps the schema prefix (`app.t1` -> `app.t2`).
	run_ok(&mut s, "CREATE SCHEMA app").await;
	run_ok(&mut s, "CREATE TABLE app.t1 (id INT PRIMARY KEY, v TEXT)").await;
	run_ok(&mut s, "INSERT INTO app.t1 (id, v) VALUES (1, 'hello')").await;
	run_ok(&mut s, "ALTER TABLE app.t1 RENAME TO t2").await;
	let schema_rows = run_ok(&mut s, "SELECT id, v FROM app.t2").await;
	assert_eq!(schema_rows, vec![vec![Some("1".into()), Some("hello".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_rename_table_refusals_and_if_exists() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	// ALTER TABLE IF EXISTS on missing table is a no-op.
	run_ok(&mut s, "ALTER TABLE IF EXISTS nonexistent RENAME TO still_missing").await;

	run_ok(&mut s, "CREATE TABLE a (id INT PRIMARY KEY)").await;
	run_ok(&mut s, "CREATE TABLE b (id INT PRIMARY KEY)").await;

	// Renaming onto an existing table returns 42P07.
	let dup = run_raw(&mut s, "ALTER TABLE a RENAME TO b").await;
	assert_eq!(dup.error.as_ref().map(|(c, _)| c.as_str()), Some("42P07"), "{dup:?}");

	// Identity rename returns 42P07 in PostgreSQL.
	let same = run_raw(&mut s, "ALTER TABLE a RENAME TO a").await;
	assert_eq!(same.error.as_ref().map(|(c, _)| c.as_str()), Some("42P07"), "{same:?}");

	// Renaming a table depended on by a view is refused loudly.
	run_ok(&mut s, "CREATE VIEW v_a AS SELECT id FROM a").await;
	let blocked = run_raw(&mut s, "ALTER TABLE a RENAME TO a_new").await;
	assert!(blocked.error.is_some(), "view-dependent rename must be refused");

	shutdown.cancel();
}
