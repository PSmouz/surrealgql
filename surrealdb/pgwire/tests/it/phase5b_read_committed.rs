//! End-to-end PostgreSQL 18 wire tests for Phase 5B.1 (Per-Statement Snapshots / `READ COMMITTED`):
//! - `BEGIN ISOLATION LEVEL READ COMMITTED` and `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`
//!   refresh their read snapshot at the start of every statement so concurrent commits become
//!   visible immediately on the next query while preserving read-your-own-writes and savepoints.
//! - Write-write conflicts between a `READ COMMITTED` transaction and a concurrent committer fail
//!   cleanly at `COMMIT` without losing the earlier committed update.
//! - `REPEATABLE READ` stays pinned to the transaction's opening snapshot, and `SET
//!   default_transaction_isolation = 'read committed'` / `SHOW transaction_isolation` work.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

async fn start() -> (SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("a datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("setup")
	{
		result.result.expect("setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("bind addr");
	let addr = surrealdb_pgwire::start(bind_addr, ds, ready, shutdown.clone(), None, None)
		.await
		.expect("pgwire server");
	(addr, shutdown)
}

type Message = (u8, Vec<u8>);

async fn read_until_ready(stream: &mut TcpStream) -> Vec<Message> {
	let mut messages = Vec::new();
	let res = timeout(Duration::from_secs(10), async {
		loop {
			let msg_type = stream.read_u8().await?;
			let msg_len = stream.read_i32().await? as usize;
			let mut payload = vec![0u8; msg_len - 4];
			stream.read_exact(&mut payload).await?;
			messages.push((msg_type, payload));
			if msg_type == b'Z' {
				break;
			}
		}
		Ok::<_, std::io::Error>(())
	})
	.await;
	assert!(res.is_ok(), "timed out waiting for ReadyForQuery");
	messages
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
	let mut packet = BytesMut::new();
	packet.put_i32((body.len() + 4) as i32);
	packet.put(body);
	stream.write_all(&packet).await.expect("startup");
	for (kind, payload) in read_until_ready(&mut stream).await {
		assert_ne!(kind, b'E', "{:?}", error_fields(&payload));
	}
	stream
}

fn error_fields(payload: &[u8]) -> (String, String) {
	let (mut code, mut message) = (String::new(), String::new());
	for field in payload.split(|byte| *byte == 0) {
		let Some((&kind, text)) = field.split_first() else {
			break;
		};
		match kind {
			b'C' => code = String::from_utf8_lossy(text).into_owned(),
			b'M' => message = String::from_utf8_lossy(text).into_owned(),
			_ => {}
		}
	}
	(code, message)
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String)>,
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((sql.len() + 5) as i32);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	stream.write_all(&packet).await.expect("write query");
	let mut reply = Reply::default();
	for (kind, payload) in read_until_ready(stream).await {
		match kind {
			b'D' => {
				let mut cur = &payload[..];
				let count = cur.get_i16() as usize;
				let mut row = Vec::with_capacity(count);
				for _ in 0..count {
					let len = cur.get_i32();
					if len < 0 {
						row.push(None);
					} else {
						let len = len as usize;
						row.push(Some(String::from_utf8_lossy(&cur[..len]).into_owned()));
						cur.advance(len);
					}
				}
				reply.rows.push(row);
			}
			b'E' => reply.error = Some(error_fields(&payload)),
			_ => {}
		}
	}
	reply
}

async fn exec_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let r = query(stream, sql).await;
	assert!(r.error.is_none(), "expected ok for `{sql}`, got {:?}", r.error);
	r.rows
}

#[tokio::test]
async fn pg_read_committed_sees_concurrent_commits_with_own_writes_savepoints_and_conflicts() {
	let (addr, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	exec_ok(&mut a, "CREATE TABLE rc_items (id INT PRIMARY KEY, v INT NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO rc_items (id, v) VALUES (1, 10)").await;

	// Session A opens a READ COMMITTED transaction, observes (1, 10), and buffers an uncommitted
	// insert (10, 1000).
	exec_ok(&mut a, "BEGIN ISOLATION LEVEL READ COMMITTED").await;
	let r1 = exec_ok(&mut a, "SELECT id, v FROM rc_items ORDER BY id").await;
	assert_eq!(r1, vec![vec![Some("1".into()), Some("10".into())]]);
	exec_ok(&mut a, "INSERT INTO rc_items (id, v) VALUES (10, 1000)").await;

	// Session B does NOT see A's uncommitted insert, and commits an update to id=1 plus a new
	// row id=2.
	let b_before = exec_ok(&mut b, "SELECT id, v FROM rc_items ORDER BY id").await;
	assert_eq!(b_before, vec![vec![Some("1".into()), Some("10".into())]]);
	exec_ok(&mut b, "UPDATE rc_items SET v = 100 WHERE id = 1").await;
	exec_ok(&mut b, "INSERT INTO rc_items (id, v) VALUES (2, 200)").await;

	// Session A's next statement refreshes its read snapshot: it immediately observes B's
	// committed update and insert alongside its own uncommitted insert (10, 1000).
	let r2 = exec_ok(&mut a, "SELECT id, v FROM rc_items ORDER BY id").await;
	assert_eq!(
		r2,
		vec![
			vec![Some("1".into()), Some("100".into())],
			vec![Some("2".into()), Some("200".into())],
			vec![Some("10".into()), Some("1000".into())],
		]
	);

	// Savepoint inside READ COMMITTED rolls back only the post-savepoint write.
	exec_ok(&mut a, "SAVEPOINT sp1").await;
	exec_ok(&mut a, "INSERT INTO rc_items (id, v) VALUES (11, 1100)").await;
	let r3 = exec_ok(&mut a, "SELECT id FROM rc_items ORDER BY id").await;
	assert_eq!(
		r3,
		vec![
			vec![Some("1".into())],
			vec![Some("2".into())],
			vec![Some("10".into())],
			vec![Some("11".into())]
		]
	);
	exec_ok(&mut a, "ROLLBACK TO SAVEPOINT sp1").await;
	exec_ok(&mut a, "RELEASE SAVEPOINT sp1").await;

	// Committing A succeeds (disjoint writes from B) and publishes id=10 while keeping B's rows.
	exec_ok(&mut a, "COMMIT").await;
	let after_commit = exec_ok(&mut b, "SELECT id, v FROM rc_items ORDER BY id").await;
	assert_eq!(
		after_commit,
		vec![
			vec![Some("1".into()), Some("100".into())],
			vec![Some("2".into()), Some("200".into())],
			vec![Some("10".into()), Some("1000".into())],
		]
	);

	// Write-write conflict: A updates id=1 under READ COMMITTED, then B commits an update to id=1
	// first. A's commit must fail cleanly and leave B's committed value intact.
	exec_ok(&mut a, "BEGIN ISOLATION LEVEL READ COMMITTED").await;
	exec_ok(&mut a, "UPDATE rc_items SET v = 999 WHERE id = 1").await;
	exec_ok(&mut b, "UPDATE rc_items SET v = 555 WHERE id = 1").await;
	let conflict = query(&mut a, "COMMIT").await;
	assert!(conflict.error.is_some(), "expected write-write conflict on COMMIT");
	let final_v = exec_ok(&mut b, "SELECT v FROM rc_items WHERE id = 1").await;
	assert_eq!(final_v, vec![vec![Some("555".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_repeatable_read_stays_pinned_while_read_committed_gucs_and_set_transaction_work() {
	let (addr, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	exec_ok(&mut a, "CREATE TABLE rc_pin (id INT PRIMARY KEY, v INT NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO rc_pin (id, v) VALUES (1, 1)").await;

	// REPEATABLE READ stays pinned to the opening snapshot.
	exec_ok(&mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
	assert_eq!(
		exec_ok(&mut a, "SELECT id FROM rc_pin ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);
	exec_ok(&mut b, "INSERT INTO rc_pin (id, v) VALUES (2, 2)").await;
	assert_eq!(
		exec_ok(&mut a, "SELECT id FROM rc_pin ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);
	exec_ok(&mut a, "COMMIT").await;

	// SET TRANSACTION ISOLATION LEVEL READ COMMITTED after BEGIN switches the transaction to
	// per-statement snapshots before the first statement runs.
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").await;
	assert_eq!(
		exec_ok(&mut a, "SHOW transaction_isolation").await,
		vec![vec![Some("read committed".into())]]
	);
	assert_eq!(
		exec_ok(&mut a, "SELECT id FROM rc_pin ORDER BY id").await,
		vec![vec![Some("1".into())], vec![Some("2".into())]]
	);
	exec_ok(&mut b, "INSERT INTO rc_pin (id, v) VALUES (3, 3)").await;
	assert_eq!(
		exec_ok(&mut a, "SELECT id FROM rc_pin ORDER BY id").await,
		vec![vec![Some("1".into())], vec![Some("2".into())], vec![Some("3".into())]]
	);
	exec_ok(&mut a, "COMMIT").await;

	// Session default via `SET default_transaction_isolation = 'read committed'`.
	exec_ok(&mut a, "SET default_transaction_isolation = 'read committed'").await;
	exec_ok(&mut a, "BEGIN").await;
	assert_eq!(
		exec_ok(&mut a, "SHOW transaction_isolation").await,
		vec![vec![Some("read committed".into())]]
	);
	assert_eq!(exec_ok(&mut a, "SELECT COUNT(*) FROM rc_pin").await, vec![vec![Some("3".into())]]);
	exec_ok(&mut b, "INSERT INTO rc_pin (id, v) VALUES (4, 4)").await;
	assert_eq!(exec_ok(&mut a, "SELECT COUNT(*) FROM rc_pin").await, vec![vec![Some("4".into())]]);
	exec_ok(&mut a, "COMMIT").await;

	// READ UNCOMMITTED executes with READ COMMITTED semantics (no dirty reads, fresh committed
	// snapshot per statement) while reporting `read uncommitted`, matching PostgreSQL.
	exec_ok(&mut a, "BEGIN ISOLATION LEVEL READ UNCOMMITTED").await;
	assert_eq!(
		exec_ok(&mut a, "SHOW transaction_isolation").await,
		vec![vec![Some("read uncommitted".into())]]
	);
	exec_ok(&mut b, "BEGIN").await;
	exec_ok(&mut b, "INSERT INTO rc_pin (id, v) VALUES (5, 5)").await;
	// Uncommitted write from `b` is NOT visible (no dirty reads).
	assert_eq!(exec_ok(&mut a, "SELECT COUNT(*) FROM rc_pin").await, vec![vec![Some("4".into())]]);
	exec_ok(&mut b, "COMMIT").await;
	// Once `b` commits, the next statement in `a` sees it (READ COMMITTED semantics).
	assert_eq!(exec_ok(&mut a, "SELECT COUNT(*) FROM rc_pin").await, vec![vec![Some("5".into())]]);
	exec_ok(&mut a, "COMMIT").await;

	shutdown.cancel();
}
