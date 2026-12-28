//! End-to-end MySQL 8.4 wire tests for Phase 5B.4 (Pessimistic Row Locks):
//! - `SELECT ... FOR UPDATE` blocks concurrent `FOR UPDATE` / `UPDATE` until holder commits.
//! - `SELECT ... FOR SHARE` allows concurrent `FOR SHARE` while blocking `FOR UPDATE NOWAIT`.
//! - `FOR UPDATE NOWAIT` fails immediately with MySQL `3572` (`ER_LOCK_NOWAIT`).
//! - `FOR UPDATE SKIP LOCKED` + `LIMIT 1` builds a multi-worker job queue.
//! - `SET SESSION innodb_lock_wait_timeout = 1` fails a blocked `FOR UPDATE` with MySQL `1205`
//!   (`ER_LOCK_WAIT_TIMEOUT`).
//! - AB/BA deadlock detected immediately with MySQL `1213` (`ER_LOCK_DEADLOCK`).

#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("read header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("read payload");
	payload
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("write header");
	stream.write_all(payload).await.expect("write payload");
}

async fn start_server() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE app;",
		&Session::owner(),
	))
	.await
	.expect("setup");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("addr"),
		Arc::clone(&ds),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start mywire");
	(addr, ds, shutdown)
}

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let handshake = read_packet(&mut stream).await;
	assert_eq!(handshake[0], 10);
	let mut pos = 1;
	while handshake[pos] != 0 {
		pos += 1;
	}
	pos += 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&handshake[pos..pos + 8]);
	pos += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..20].copy_from_slice(&handshake[pos..pos + 12]);

	let caps = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_PLUGIN_AUTH
		| CLIENT_DEPRECATE_EOF;
	let mut response = Vec::new();
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root");
	response.push(0);
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble("root", &salt));
	response.extend_from_slice(b"test/app");
	response.push(0);
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let mut reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		write_packet(&mut stream, 3, b"root\0").await;
		reply = read_packet(&mut stream).await;
	}
	assert_eq!(reply[0], 0x00, "login failed: {}", String::from_utf8_lossy(&reply));
	stream
}

fn read_lenenc(buf: &[u8], pos: &mut usize) -> usize {
	let b = buf[*pos];
	*pos += 1;
	match b {
		0..=250 => b as usize,
		0xfc => {
			let v = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]) as usize;
			*pos += 2;
			v
		}
		0xfd => {
			let v = (buf[*pos] as usize)
				| ((buf[*pos + 1] as usize) << 8)
				| ((buf[*pos + 2] as usize) << 16);
			*pos += 3;
			v
		}
		0xfe => {
			let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().expect("8 bytes")) as usize;
			*pos += 8;
			v
		}
		_ => panic!("invalid lenenc byte {b:#x}"),
	}
}

async fn query(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (u16, String)> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	match first[0] {
		0x00 => Ok(Vec::new()),
		0xff => {
			let code = u16::from_le_bytes([first[1], first[2]]);
			let msg = String::from_utf8_lossy(&first[9..]).to_string();
			Err((code, msg))
		}
		_ => {
			let mut pos = 0;
			let col_count = read_lenenc(&first, &mut pos);
			for _ in 0..col_count {
				let _col_def = read_packet(stream).await;
			}
			let mut rows = Vec::new();
			loop {
				let pkt = read_packet(stream).await;
				if pkt[0] == 0xfe && pkt.len() < 9 {
					break;
				}
				if pkt[0] == 0xff {
					let code = u16::from_le_bytes([pkt[1], pkt[2]]);
					let msg = String::from_utf8_lossy(&pkt[9..]).to_string();
					return Err((code, msg));
				}
				let mut row = Vec::with_capacity(col_count);
				let mut p = 0;
				for _ in 0..col_count {
					if pkt[p] == 0xfb {
						p += 1;
						row.push(None);
					} else {
						let len = read_lenenc(&pkt, &mut p);
						let val = String::from_utf8_lossy(&pkt[p..p + len]).to_string();
						p += len;
						row.push(Some(val));
					}
				}
				rows.push(row);
			}
			Ok(rows)
		}
	}
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	query(stream, sql).await.unwrap_or_else(|(c, m)| panic!("{sql} failed ({c}): {m}"))
}

#[tokio::test]
async fn mysql_for_update_share_nowait_skip_locked_timeout_and_deadlock() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE tasks (id INT PRIMARY KEY, status VARCHAR(32), val INT)").await;
	run(
		&mut a,
		"INSERT INTO tasks (id, status, val) VALUES \
		 (1, 'ready', 10), (2, 'ready', 20), (3, 'done', 30)",
	)
	.await;

	// 1. A locks row 1 with FOR UPDATE; B's NOWAIT gets 3572, SKIP LOCKED claims row 2.
	run(&mut a, "BEGIN").await;
	assert_eq!(
		run(&mut a, "SELECT id FROM tasks WHERE id = 1 FOR UPDATE").await,
		vec![vec![Some("1".into())]]
	);

	run(&mut b, "BEGIN").await;
	let (code, msg) = query(&mut b, "SELECT id FROM tasks WHERE id = 1 FOR UPDATE NOWAIT")
		.await
		.expect_err("NOWAIT must fail");
	assert_eq!(code, 3572, "expected ER_LOCK_NOWAIT (3572): {msg}");

	assert_eq!(
		run(
			&mut b,
			"SELECT id FROM tasks WHERE status = 'ready' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"
		)
		.await,
		vec![vec![Some("2".into())]]
	);
	run(&mut b, "COMMIT").await;

	// 2. innodb_lock_wait_timeout = 1 fails blocked FOR UPDATE with 1205.
	run(&mut b, "SET SESSION innodb_lock_wait_timeout = 1").await;
	run(&mut b, "BEGIN").await;
	let (code, msg) = query(&mut b, "SELECT id FROM tasks WHERE id = 1 FOR UPDATE")
		.await
		.expect_err("innodb_lock_wait_timeout must fire");
	assert_eq!(code, 1205, "expected ER_LOCK_WAIT_TIMEOUT (1205): {msg}");
	run(&mut b, "ROLLBACK").await;
	run(&mut b, "SET SESSION innodb_lock_wait_timeout = 50").await;

	run(&mut a, "COMMIT").await;

	// 3. FOR SHARE allows concurrent readers, blocks FOR UPDATE NOWAIT (3572).
	run(&mut a, "BEGIN").await;
	run(&mut b, "BEGIN").await;
	assert_eq!(
		run(&mut a, "SELECT id FROM tasks WHERE id = 1 FOR SHARE").await,
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		run(&mut b, "SELECT id FROM tasks WHERE id = 1 FOR SHARE").await,
		vec![vec![Some("1".into())]]
	);
	let mut c = connect(addr).await;
	run(&mut c, "BEGIN").await;
	let (code, msg) = query(&mut c, "SELECT id FROM tasks WHERE id = 1 FOR UPDATE NOWAIT")
		.await
		.expect_err("FOR UPDATE NOWAIT blocked by FOR SHARE");
	assert_eq!(code, 3572, "expected 3572 against FOR SHARE: {msg}");
	run(&mut c, "ROLLBACK").await;
	run(&mut a, "COMMIT").await;
	run(&mut b, "COMMIT").await;

	// 4. AB/BA deadlock detected immediately with 1213 (ER_LOCK_DEADLOCK).
	run(&mut a, "BEGIN").await;
	run(&mut b, "BEGIN").await;
	run(&mut a, "SELECT id FROM tasks WHERE id = 1 FOR UPDATE").await;
	run(&mut b, "SELECT id FROM tasks WHERE id = 2 FOR UPDATE").await;

	let a_task = tokio::spawn(async move {
		let res = query(&mut a, "SELECT id FROM tasks WHERE id = 2 FOR UPDATE").await;
		(a, res)
	});
	sleep(Duration::from_millis(80)).await;

	let (code, msg) = query(&mut b, "SELECT id FROM tasks WHERE id = 1 FOR UPDATE")
		.await
		.expect_err("deadlock must be detected");
	assert_eq!(code, 1213, "expected ER_LOCK_DEADLOCK (1213): {msg}");
	run(&mut b, "ROLLBACK").await;

	let (mut a, a_res) = a_task.await.expect("a task");
	assert_eq!(a_res.expect("A succeeds after B rollback"), vec![vec![Some("2".into())]]);
	run(&mut a, "COMMIT").await;

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_deadlock_victim_rolls_back_its_whole_transaction() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE dl (id INT PRIMARY KEY)").await;
	run(&mut a, "INSERT INTO dl (id) VALUES (1), (2)").await;
	run(&mut a, "CREATE TABLE lg (id INT PRIMARY KEY)").await;

	// B writes, then holds row 2; A holds row 1 and waits on row 2.
	run(&mut b, "BEGIN").await;
	run(&mut b, "INSERT INTO lg (id) VALUES (200)").await;
	run(&mut b, "SELECT id FROM dl WHERE id = 2 FOR UPDATE").await;
	run(&mut a, "BEGIN").await;
	run(&mut a, "SELECT id FROM dl WHERE id = 1 FOR UPDATE").await;
	let a_task = tokio::spawn(async move {
		let res = query(&mut a, "SELECT id FROM dl WHERE id = 2 FOR UPDATE").await;
		(a, res)
	});
	sleep(Duration::from_millis(80)).await;

	// B closes the cycle and is the victim.
	let (code, msg) = query(&mut b, "SELECT id FROM dl WHERE id = 1 FOR UPDATE")
		.await
		.expect_err("deadlock must be detected");
	assert_eq!(code, 1213, "expected ER_LOCK_DEADLOCK (1213): {msg}");

	// The victim's locks are released with the error: A proceeds without B sending anything.
	let (mut a, a_res) = timeout(Duration::from_secs(5), a_task)
		.await
		.expect("A must get row 2 as soon as B is chosen as the victim")
		.expect("a task");
	assert_eq!(a_res.expect("A's lock"), vec![vec![Some("2".into())]]);
	run(&mut a, "COMMIT").await;

	// The victim's transaction is over, so the retry's implicit commit commits nothing of it.
	run(&mut b, "START TRANSACTION").await;
	run(&mut b, "ROLLBACK").await;
	assert_eq!(run(&mut b, "SELECT id FROM lg").await, Vec::<Vec<Option<String>>>::new());

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_lock_wait_timeout_rolls_back_only_the_statement() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	run(&mut a, "CREATE TABLE lw (id INT PRIMARY KEY)").await;
	run(&mut a, "INSERT INTO lw (id) VALUES (1)").await;
	run(&mut a, "CREATE TABLE lk (id INT PRIMARY KEY)").await;

	run(&mut a, "BEGIN").await;
	run(&mut a, "SELECT id FROM lw WHERE id = 1 FOR UPDATE").await;

	run(&mut b, "SET SESSION innodb_lock_wait_timeout = 1").await;
	run(&mut b, "BEGIN").await;
	run(&mut b, "INSERT INTO lk (id) VALUES (7)").await;
	let (code, msg) = query(&mut b, "SELECT id FROM lw WHERE id = 1 FOR UPDATE")
		.await
		.expect_err("innodb_lock_wait_timeout must fire");
	assert_eq!(code, 1205, "expected ER_LOCK_WAIT_TIMEOUT (1205): {msg}");
	// The transaction survives the timeout and commits its earlier write.
	run(&mut b, "COMMIT").await;
	run(&mut a, "COMMIT").await;
	assert_eq!(run(&mut a, "SELECT id FROM lk").await, vec![vec![Some("7".into())]]);
	shutdown.cancel();
}

/// A row-lock wait ends at `KILL QUERY` with `ER_QUERY_INTERRUPTED` (1317) while the holder still
/// holds the lock, and a session that never set `innodb_lock_wait_timeout` reads MySQL's default.
#[tokio::test]
async fn mysql_kill_query_ends_a_row_lock_wait() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	let mut killer = connect(addr).await;

	assert_eq!(
		run(&mut b, "SELECT @@innodb_lock_wait_timeout").await,
		vec![vec![Some("50".into())]]
	);

	run(&mut a, "CREATE TABLE held (id INT PRIMARY KEY, val INT)").await;
	run(&mut a, "INSERT INTO held (id, val) VALUES (1, 1)").await;
	run(&mut a, "BEGIN").await;
	run(&mut a, "SELECT id FROM held WHERE id = 1 FOR UPDATE").await;

	let b_id = run(&mut b, "SELECT CONNECTION_ID()").await[0][0].clone().expect("connection id");
	for sql in
		["SELECT id FROM held WHERE id = 1 FOR UPDATE", "UPDATE held SET val = 2 WHERE id = 1"]
	{
		run(&mut b, "BEGIN").await;
		let waiter = tokio::spawn(async move {
			let res = query(&mut b, sql).await;
			(b, res)
		});
		sleep(Duration::from_millis(150)).await;
		run(&mut killer, &format!("KILL QUERY {b_id}")).await;
		let (returned, res) = timeout(Duration::from_secs(5), waiter)
			.await
			.expect("the wait must end before the holder commits")
			.expect("waiter task");
		b = returned;
		let (code, msg) = res.expect_err("KILL QUERY must end the wait");
		assert_eq!(code, 1317, "{sql}: expected ER_QUERY_INTERRUPTED (1317): {msg}");
		run(&mut b, "ROLLBACK").await;
	}

	run(&mut a, "COMMIT").await;
	shutdown.cancel();
}

/// As in InnoDB, `ROLLBACK TO SAVEPOINT` keeps the row locks taken after the savepoint until the
/// transaction ends.
#[tokio::test]
async fn mysql_rollback_to_savepoint_keeps_row_locks() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	run(&mut a, "CREATE TABLE kept (id INT PRIMARY KEY)").await;
	run(&mut a, "INSERT INTO kept (id) VALUES (1)").await;

	run(&mut a, "BEGIN").await;
	run(&mut a, "SAVEPOINT s").await;
	run(&mut a, "SELECT id FROM kept WHERE id = 1 FOR UPDATE").await;
	run(&mut a, "ROLLBACK TO SAVEPOINT s").await;

	run(&mut b, "BEGIN").await;
	let (code, msg) = query(&mut b, "SELECT id FROM kept WHERE id = 1 FOR UPDATE NOWAIT")
		.await
		.expect_err("the row stays locked after ROLLBACK TO SAVEPOINT");
	assert_eq!(code, 3572, "expected ER_LOCK_NOWAIT (3572): {msg}");
	run(&mut b, "ROLLBACK").await;

	run(&mut a, "COMMIT").await;
	run(&mut b, "BEGIN").await;
	run(&mut b, "SELECT id FROM kept WHERE id = 1 FOR UPDATE NOWAIT").await;
	run(&mut b, "ROLLBACK").await;
	shutdown.cancel();
}
