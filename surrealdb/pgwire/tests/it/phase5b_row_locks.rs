//! End-to-end PostgreSQL 18 wire tests for Phase 5B.4 (Pessimistic Row Locks):
//! - `SELECT ... FOR UPDATE` blocks concurrent `FOR UPDATE` and `UPDATE` on the same row until the
//!   holder commits, and under `READ COMMITTED` the waiting session sees the committed value.
//! - `SELECT ... FOR SHARE` allows concurrent `FOR SHARE` readers while blocking `FOR UPDATE`.
//! - `FOR UPDATE NOWAIT` fails immediately with SQLSTATE `55P03` (`lock_not_available`).
//! - `FOR UPDATE SKIP LOCKED` + `LIMIT 1` builds a non-blocking multi-worker job queue.
//! - `SET lock_timeout = '100ms'` aborts a blocked `FOR UPDATE` with SQLSTATE `55P03`.
//! - Concurrent AB/BA locking detects the wait-for cycle immediately with SQLSTATE `40P01`
//!   (`deadlock_detected`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

async fn start() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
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
	let addr =
		surrealdb_pgwire::start(bind_addr, Arc::clone(&ds), ready, shutdown.clone(), None, None)
			.await
			.expect("pgwire server");
	(addr, ds, shutdown)
}

type Message = (u8, Vec<u8>);

async fn read_until_ready(stream: &mut TcpStream) -> Vec<Message> {
	let mut messages = Vec::new();
	let res = timeout(Duration::from_secs(10), async {
		loop {
			let msg_type = stream.read_u8().await?;
			let msg_len = stream.read_i32().await? as usize;
			let mut payload = vec![0u8; msg_len - 4];
			if !payload.is_empty() {
				stream.read_exact(&mut payload).await?;
			}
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

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196_608);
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
						let n = len as usize;
						let val = String::from_utf8_lossy(&cur[..n]).into_owned();
						cur.advance(n);
						row.push(Some(val));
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

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let reply = query(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("{sql} failed ({code}): {msg}");
	}
	reply.rows
}

#[tokio::test]
async fn pg_for_update_blocks_nowait_skip_locked_share_and_lock_timeout() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE jobs (id INT PRIMARY KEY, state TEXT, val INT)").await;
	run(
		&mut a,
		"INSERT INTO jobs (id, state, val) VALUES \
		 (1, 'pending', 100), (2, 'pending', 200), (3, 'done', 300)",
	)
	.await;

	// 1. Session A locks row 1 with FOR UPDATE; NOWAIT fails immediately with 55P03.
	run(&mut a, "BEGIN").await;
	assert_eq!(
		run(&mut a, "SELECT id, val FROM jobs WHERE id = 1 FOR UPDATE").await,
		vec![vec![Some("1".into()), Some("100".into())]]
	);

	run(&mut b, "BEGIN").await;
	let err = query(&mut b, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT")
		.await
		.error
		.expect("NOWAIT must fail");
	assert_eq!(err.0, "55P03", "expected 55P03 on NOWAIT: {}", err.1);
	run(&mut b, "ROLLBACK").await;

	// 2. SKIP LOCKED + LIMIT 1 skips locked row 1 and claims unlocked row 2!
	run(&mut b, "BEGIN").await;
	assert_eq!(
		run(
			&mut b,
			"SELECT id FROM jobs WHERE state = 'pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"
		)
		.await,
		vec![vec![Some("2".into())]]
	);
	run(&mut b, "COMMIT").await;

	// 3. SET lock_timeout = '100ms' aborts a blocked FOR UPDATE with 55P03.
	run(&mut b, "SET lock_timeout = '100ms'").await;
	run(&mut b, "BEGIN").await;
	let started = Instant::now();
	let err = query(&mut b, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE")
		.await
		.error
		.expect("lock_timeout must fire");
	assert_eq!(err.0, "55P03", "expected 55P03 on lock_timeout: {}", err.1);
	assert!(started.elapsed() >= Duration::from_millis(60), "timed out too fast");
	run(&mut b, "ROLLBACK").await;
	run(&mut b, "SET lock_timeout = '0'").await;

	// 4a. Blocking FOR UPDATE under READ COMMITTED wakes after holder commits, sees updated
	//     value, and commits cleanly without conflict.
	run(&mut b, "BEGIN ISOLATION LEVEL READ COMMITTED").await;
	let b_task = tokio::spawn(async move {
		let rows = run(&mut b, "SELECT val FROM jobs WHERE id = 1 FOR UPDATE").await;
		run(&mut b, "COMMIT").await;
		(b, rows)
	});
	sleep(Duration::from_millis(80)).await;
	run(&mut a, "UPDATE jobs SET val = 150 WHERE id = 1").await;
	run(&mut a, "COMMIT").await;

	let (mut b, b_rows) = b_task.await.expect("b task");
	assert_eq!(
		b_rows,
		vec![vec![Some("150".into())]],
		"waiting READ COMMITTED FOR UPDATE should observe committed val=150"
	);

	// 4b. Under REPEATABLE READ, a concurrent update to the locked row raises 40001 on commit.
	run(&mut a, "BEGIN").await;
	run(&mut a, "SELECT val FROM jobs WHERE id = 1 FOR UPDATE").await;
	run(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
	let b_rr_task = tokio::spawn(async move {
		let _ = query(&mut b, "SELECT val FROM jobs WHERE id = 1 FOR UPDATE").await;
		let commit_reply = query(&mut b, "COMMIT").await;
		(b, commit_reply)
	});
	sleep(Duration::from_millis(80)).await;
	run(&mut a, "UPDATE jobs SET val = 160 WHERE id = 1").await;
	run(&mut a, "COMMIT").await;

	let (mut b, rr_commit) = b_rr_task.await.expect("b rr task");
	let rr_err = rr_commit.error.expect("REPEATABLE READ must conflict with 40001");
	assert_eq!(rr_err.0, "40001", "expected 40001 under REPEATABLE READ: {}", rr_err.1);

	// 5. FOR SHARE allows two concurrent readers but blocks FOR UPDATE NOWAIT.
	run(&mut a, "BEGIN").await;
	run(&mut b, "BEGIN").await;
	assert_eq!(
		run(&mut a, "SELECT id FROM jobs WHERE id = 1 FOR SHARE").await,
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		run(&mut b, "SELECT id FROM jobs WHERE id = 1 FOR SHARE").await,
		vec![vec![Some("1".into())]]
	);
	let mut c = connect(addr).await;
	run(&mut c, "BEGIN").await;
	let err = query(&mut c, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT")
		.await
		.error
		.expect("FOR UPDATE NOWAIT blocked by FOR SHARE");
	assert_eq!(err.0, "55P03", "expected 55P03: {}", err.1);
	run(&mut c, "ROLLBACK").await;

	// 6. UPDATE respects active FOR SHARE / FOR UPDATE locks and honors lock_timeout (55P03).
	run(&mut c, "SET lock_timeout = '80ms'").await;
	let upd_err = query(&mut c, "UPDATE jobs SET val = 999 WHERE id = 1")
		.await
		.error
		.expect("UPDATE blocked by FOR SHARE must time out");
	assert_eq!(upd_err.0, "55P03", "expected 55P03 on blocked UPDATE: {}", upd_err.1);
	run(&mut c, "SET lock_timeout = '0'").await;

	run(&mut a, "COMMIT").await;
	run(&mut b, "COMMIT").await;

	shutdown.cancel();
}

#[tokio::test]
async fn pg_ab_ba_deadlock_detected_with_40p01() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE accts (id INT PRIMARY KEY, bal INT)").await;
	run(&mut a, "INSERT INTO accts (id, bal) VALUES (1, 100), (2, 200)").await;

	// A locks 1, B locks 2.
	run(&mut a, "BEGIN").await;
	run(&mut b, "BEGIN").await;
	run(&mut a, "SELECT id FROM accts WHERE id = 1 FOR UPDATE").await;
	run(&mut b, "SELECT id FROM accts WHERE id = 2 FOR UPDATE").await;

	// A requests 2 (blocks waiting on B).
	let a_task = tokio::spawn(async move {
		let reply = query(&mut a, "SELECT id FROM accts WHERE id = 2 FOR UPDATE").await;
		(a, reply)
	});
	sleep(Duration::from_millis(80)).await;

	// B requests 1 -> cycle B -> A -> B detected immediately with 40P01!
	let b_reply = query(&mut b, "SELECT id FROM accts WHERE id = 1 FOR UPDATE").await;
	let err = b_reply.error.expect("deadlock must be detected");
	assert_eq!(err.0, "40P01", "expected 40P01 deadlock_detected: {}", err.1);

	// B rolls back, unblocking A!
	run(&mut b, "ROLLBACK").await;
	let (mut a, a_reply) = a_task.await.expect("a task");
	assert_eq!(a_reply.error, None, "A should succeed once B rolls back");
	assert_eq!(a_reply.rows, vec![vec![Some("2".into())]]);
	run(&mut a, "COMMIT").await;

	shutdown.cancel();
}

/// A `READ COMMITTED` `UPDATE` that waited on another transaction's row lock computed its new
/// image from the row its statement snapshot holds. When the lock holder changed the row and
/// committed, the waiter's commit fails with a write conflict: the holder's update is not lost,
/// and the `UNIQUE` index keeps exactly the entry of the committed row.
#[tokio::test]
async fn pg_read_committed_update_after_a_lock_wait_does_not_lose_the_holders_update() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE pacct (id INT PRIMARY KEY, bal INT, email TEXT)").await;
	run(&mut a, "CREATE UNIQUE INDEX pacct_email ON pacct (email)").await;
	run(&mut a, "INSERT INTO pacct (id, bal, email) VALUES (1, 100, 'a')").await;

	run(&mut a, "BEGIN ISOLATION LEVEL READ COMMITTED").await;
	run(&mut a, "SELECT id FROM pacct WHERE id = 1 FOR UPDATE").await;
	run(&mut a, "UPDATE pacct SET bal = bal - 10, email = 'b' WHERE id = 1").await;

	run(&mut b, "BEGIN ISOLATION LEVEL READ COMMITTED").await;
	let b_task = tokio::spawn(async move {
		let update =
			query(&mut b, "UPDATE pacct SET bal = bal - 10, email = 'c' WHERE id = 1").await;
		let commit = query(&mut b, "COMMIT").await;
		(b, update, commit)
	});
	sleep(Duration::from_millis(150)).await;
	run(&mut a, "COMMIT").await;

	let (mut b, update, commit) = b_task.await.expect("b task");
	let failed = update.error.or(commit.error).expect("the waiter must not commit over A's update");
	assert_eq!(failed.0, "40001", "expected 40001: {}", failed.1);

	assert_eq!(
		run(&mut b, "SELECT id, bal, email FROM pacct ORDER BY id").await,
		vec![vec![Some("1".into()), Some("90".into()), Some("b".into())]]
	);
	assert_eq!(
		run(&mut b, "SELECT id FROM pacct WHERE email = 'b'").await,
		vec![vec![Some("1".into())]]
	);
	assert!(run(&mut b, "SELECT id FROM pacct WHERE email = 'c'").await.is_empty());
	assert!(run(&mut b, "SELECT id FROM pacct WHERE email = 'a'").await.is_empty());
	run(&mut b, "INSERT INTO pacct (id, bal, email) VALUES (2, 5, 'c')").await;
	run(&mut b, "INSERT INTO pacct (id, bal, email) VALUES (3, 5, 'a')").await;

	shutdown.cancel();
}

/// A row-lock wait ends at the statement's `statement_timeout` with SQLSTATE `57014`, while the
/// holder still holds the lock, for a locking read and for an `UPDATE` alike.
#[tokio::test]
async fn pg_statement_timeout_ends_a_row_lock_wait() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE waits (id INT PRIMARY KEY, val INT)").await;
	run(&mut a, "INSERT INTO waits (id, val) VALUES (1, 1)").await;
	run(&mut a, "BEGIN").await;
	run(&mut a, "SELECT id FROM waits WHERE id = 1 FOR UPDATE").await;

	run(&mut b, "SET statement_timeout = 300").await;
	for sql in
		["SELECT id FROM waits WHERE id = 1 FOR UPDATE", "UPDATE waits SET val = 2 WHERE id = 1"]
	{
		run(&mut b, "BEGIN").await;
		let started = Instant::now();
		let err = timeout(Duration::from_secs(5), query(&mut b, sql))
			.await
			.expect("the wait must end before the holder commits")
			.error
			.expect("statement_timeout must end the wait");
		assert_eq!(err.0, "57014", "{sql}: expected 57014: {}", err.1);
		assert!(started.elapsed() < Duration::from_secs(3), "{sql}: waited for the holder");
		run(&mut b, "ROLLBACK").await;
	}

	run(&mut a, "COMMIT").await;
	shutdown.cancel();
}

/// `FOR SHARE` registers its row for commit-time conflict detection, so a writer that does not
/// consult the in-process row locks (here a SurrealQL `UPDATE`) and commits a change to the row
/// fails the holder's commit instead of letting it commit over the changed row.
#[tokio::test]
async fn pg_for_share_conflicts_with_a_write_that_bypassed_the_lock() {
	let (addr, ds, shutdown) = start().await;
	let mut a = connect(addr).await;

	run(&mut a, "CREATE TABLE par (id INT PRIMARY KEY, active BOOLEAN)").await;
	run(&mut a, "CREATE TABLE child (id INT PRIMARY KEY, par_id INT)").await;
	run(&mut a, "INSERT INTO par (id, active) VALUES (1, true)").await;

	run(&mut a, "BEGIN").await;
	assert_eq!(
		run(&mut a, "SELECT id FROM par WHERE id = 1 AND active FOR SHARE").await,
		vec![vec![Some("1".into())]]
	);

	let session = Session::owner().with_ns("test").with_db("test");
	for result in
		ds.execute("UPDATE par SET active = false", &session, None).await.expect("surrealql update")
	{
		result.result.expect("the SurrealQL writer does not wait for the row lock");
	}

	run(&mut a, "INSERT INTO child (id, par_id) VALUES (10, 1)").await;
	let err = query(&mut a, "COMMIT").await.error.expect("the FOR SHARE holder must conflict");
	assert_eq!(err.0, "40001", "expected 40001: {}", err.1);
	assert!(run(&mut a, "SELECT id FROM child").await.is_empty());

	shutdown.cancel();
}

/// Whether `b`, in a transaction of its own, can lock row `id` of `lockrows` at `strength` without
/// waiting; it gives the lock back either way.
async fn row_free(b: &mut TcpStream, id: i32, strength: &str) -> bool {
	run(b, "BEGIN").await;
	let reply =
		query(b, &format!("SELECT id FROM lockrows WHERE id = {id} {strength} NOWAIT")).await;
	run(b, "ROLLBACK").await;
	match reply.error {
		None => true,
		Some((code, _)) if code == "55P03" => false,
		Some((code, msg)) => panic!("unexpected error {code}: {msg}"),
	}
}

/// A rollback to a savepoint releases the row locks taken after it, as in PostgreSQL, and
/// returns a row locked `FOR SHARE` before it and `FOR UPDATE` after it to shared. Row locks
/// taken before the savepoint, or in a released inner savepoint, stay.
#[tokio::test]
async fn pg_row_locks_taken_after_a_savepoint_roll_back_with_it() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	run(&mut a, "CREATE TABLE lockrows (id INT PRIMARY KEY)").await;
	run(&mut a, "INSERT INTO lockrows (id) VALUES (1), (2), (3), (4), (5)").await;

	run(&mut a, "BEGIN").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 1 FOR UPDATE").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 4 FOR SHARE").await;
	run(&mut a, "SAVEPOINT s").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 2 FOR UPDATE").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 4 FOR UPDATE").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 1 FOR UPDATE").await;
	assert!(!row_free(&mut b, 2, "FOR UPDATE").await);
	assert!(!row_free(&mut b, 4, "FOR SHARE").await);
	run(&mut a, "ROLLBACK TO SAVEPOINT s").await;

	assert!(row_free(&mut b, 2, "FOR UPDATE").await, "taken after the savepoint");
	assert!(!row_free(&mut b, 1, "FOR SHARE").await, "taken before the savepoint");
	assert!(row_free(&mut b, 4, "FOR SHARE").await, "upgraded after the savepoint");
	assert!(!row_free(&mut b, 4, "FOR UPDATE").await, "shared before the savepoint");

	// A released savepoint's locks belong to the enclosing one.
	run(&mut a, "SAVEPOINT t").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 3 FOR UPDATE").await;
	run(&mut a, "RELEASE SAVEPOINT t").await;
	run(&mut a, "SAVEPOINT u").await;
	run(&mut a, "SELECT id FROM lockrows WHERE id = 5 FOR UPDATE").await;
	run(&mut a, "ROLLBACK TO SAVEPOINT u").await;
	assert!(!row_free(&mut b, 3, "FOR SHARE").await, "taken in a released savepoint");
	assert!(row_free(&mut b, 5, "FOR UPDATE").await, "taken after the rolled-back savepoint");

	run(&mut a, "COMMIT").await;
	for id in 1..=5 {
		assert!(row_free(&mut b, id, "FOR UPDATE").await, "row {id} after COMMIT");
	}

	shutdown.cancel();
}

/// The SQLSTATE a `NOWAIT` probe of `probe` from `b` gets, or `None` when it takes the lock: in
/// its own transaction, rolled back after.
async fn nowait_probe(b: &mut TcpStream, probe: &str) -> Option<String> {
	run(b, "BEGIN").await;
	let code = query(b, probe).await.error.map(|(code, _)| code);
	run(b, "ROLLBACK").await;
	code
}

/// An `OF` list names a `FROM` item by its alias, or by its unqualified name when it has none, and
/// the rows locked are those of the stored table it reads.
#[tokio::test]
async fn pg_for_update_of_locks_the_table_an_alias_names() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	run(&mut a, "CREATE TABLE accounts (id INT PRIMARY KEY, v INT)").await;
	run(&mut a, "CREATE TABLE other (id INT PRIMARY KEY, v INT)").await;
	run(&mut a, "INSERT INTO accounts (id, v) VALUES (1, 10)").await;
	run(&mut a, "INSERT INTO other (id, v) VALUES (1, 100)").await;
	run(&mut a, "CREATE SCHEMA s").await;
	run(&mut a, "CREATE TABLE s.t (id INT PRIMARY KEY, v INT)").await;
	run(&mut a, "INSERT INTO s.t (id, v) VALUES (1, 1)").await;

	let accounts = "SELECT id FROM accounts WHERE id = 1 FOR UPDATE NOWAIT";
	let other = "SELECT id FROM other WHERE id = 1 FOR UPDATE NOWAIT";
	let st = "SELECT id FROM s.t WHERE id = 1 FOR UPDATE NOWAIT";
	for (lock, locked, free) in [
		("SELECT a.id FROM accounts a WHERE a.id = 1 FOR UPDATE OF a", vec![accounts], vec![]),
		("SELECT id FROM s.t WHERE id = 1 FOR UPDATE OF t", vec![st], vec![]),
		(
			"SELECT a.id FROM accounts a JOIN other o ON o.id = a.id WHERE a.id = 1 \
			 FOR UPDATE OF a",
			vec![accounts],
			vec![other],
		),
	] {
		run(&mut a, "BEGIN").await;
		assert_eq!(run(&mut a, lock).await.len(), 1, "{lock}");
		for probe in locked {
			assert_eq!(
				nowait_probe(&mut b, probe).await.as_deref(),
				Some("55P03"),
				"`{lock}` must lock the row `{probe}` asks for"
			);
		}
		for probe in free {
			assert_eq!(
				nowait_probe(&mut b, probe).await,
				None,
				"`{lock}` must not lock the row `{probe}` asks for"
			);
		}
		run(&mut a, "ROLLBACK").await;
	}

	// An aliased table is named by its alias only, and an unknown name is refused.
	for lock in [
		"SELECT a.id FROM accounts a FOR UPDATE OF accounts",
		"SELECT a.id FROM accounts a FOR UPDATE OF nope",
	] {
		let err = query(&mut a, lock).await.error.expect("an OF name that names nothing");
		assert_eq!(err.0, "42P01", "{lock}: {}", err.1);
	}

	shutdown.cancel();
}

/// Each table is locked with the strength of the strongest clause that affects it, and a clause
/// without an `OF` list affects every table: one clause's strength does not reach a table only
/// another clause names.
#[tokio::test]
async fn pg_each_locking_clause_keeps_its_own_strength() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	run(&mut a, "CREATE TABLE accounts (id INT PRIMARY KEY, v INT)").await;
	run(&mut a, "CREATE TABLE other (id INT PRIMARY KEY, v INT)").await;
	run(&mut a, "INSERT INTO accounts (id, v) VALUES (1, 10)").await;
	run(&mut a, "INSERT INTO other (id, v) VALUES (1, 100)").await;

	let share = |table: &str| format!("SELECT id FROM {table} WHERE id = 1 FOR SHARE NOWAIT");
	let update = |table: &str| format!("SELECT id FROM {table} WHERE id = 1 FOR UPDATE NOWAIT");
	let join = "SELECT a.id FROM accounts a JOIN other o ON o.id = a.id WHERE a.id = 1";
	for (clauses, blocked, allowed) in [
		// `accounts` is held exclusively, `other` shared.
		(
			"FOR UPDATE OF a FOR SHARE OF o",
			vec![share("accounts"), update("other")],
			vec![share("other")],
		),
		// `accounts` takes the stronger of the two clauses that affect it.
		(
			"FOR SHARE FOR UPDATE OF a",
			vec![share("accounts"), update("other")],
			vec![share("other")],
		),
		(
			"FOR SHARE OF a FOR UPDATE OF a",
			vec![share("accounts")],
			vec![share("other"), update("other")],
		),
	] {
		let lock = format!("{join} {clauses}");
		run(&mut a, "BEGIN").await;
		assert_eq!(run(&mut a, &lock).await.len(), 1, "{lock}");
		for probe in &blocked {
			assert_eq!(
				nowait_probe(&mut b, probe).await.as_deref(),
				Some("55P03"),
				"`{clauses}` must block `{probe}`"
			);
		}
		for probe in &allowed {
			assert_eq!(nowait_probe(&mut b, probe).await, None, "`{clauses}` must allow `{probe}`");
		}
		run(&mut a, "ROLLBACK").await;
	}

	shutdown.cancel();
}

/// A row a locking read considers and its `WHERE` rejects is held as it was before the read: a
/// `FOR SHARE` lock the transaction already holds stays shared, and an exclusive one stays
/// exclusive, as only the rows a query returns are locked. This holds for a `SKIP LOCKED` scan,
/// which tries each row's lock before its predicate, for a lookup by key, and across a savepoint
/// taken after the shared lock.
#[tokio::test]
async fn pg_a_rejected_row_keeps_the_lock_it_held_before_the_locking_read() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	run(&mut a, "CREATE TABLE lockrows (id INT PRIMARY KEY, v INT)").await;
	run(&mut a, "INSERT INTO lockrows (id, v) VALUES (1, 10), (2, 20), (3, 30)").await;

	for (rejecting, savepoint) in [
		("SELECT id FROM lockrows WHERE v > 500 FOR UPDATE SKIP LOCKED", false),
		("SELECT id FROM lockrows WHERE v + 1 = 999 FOR UPDATE SKIP LOCKED", false),
		("SELECT id FROM lockrows WHERE v > 500 FOR UPDATE SKIP LOCKED", true),
		("SELECT id FROM lockrows WHERE id = 1 AND v = 999 FOR UPDATE", false),
		("SELECT id FROM lockrows WHERE id = 1 AND v = 999 FOR UPDATE SKIP LOCKED", false),
		("SELECT id FROM lockrows WHERE id IN (1, 3) AND v = 999 FOR UPDATE", false),
	] {
		run(&mut a, "BEGIN").await;
		run(&mut a, "SELECT id FROM lockrows WHERE id = 1 FOR SHARE").await;
		run(&mut a, "SELECT id FROM lockrows WHERE id = 2 FOR UPDATE").await;
		if savepoint {
			run(&mut a, "SAVEPOINT s").await;
		}
		assert!(run(&mut a, rejecting).await.is_empty(), "{rejecting}");
		if savepoint {
			run(&mut a, "ROLLBACK TO SAVEPOINT s").await;
		}

		assert!(row_free(&mut b, 1, "FOR SHARE").await, "`{rejecting}` must leave row 1 shared");
		assert!(!row_free(&mut b, 1, "FOR UPDATE").await, "`{rejecting}` must keep row 1 shared");
		assert!(!row_free(&mut b, 2, "FOR SHARE").await, "`{rejecting}` must keep row 2 exclusive");
		assert!(row_free(&mut b, 3, "FOR UPDATE").await, "`{rejecting}` must not lock row 3");

		run(&mut a, "ROLLBACK").await;
	}

	shutdown.cancel();
}
