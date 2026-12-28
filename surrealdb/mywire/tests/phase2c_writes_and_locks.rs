//! End-to-end MySQL wire tests for Phase 2C-2:
//! - `WITH ... UPDATE` and `WITH ... DELETE`
//! - `UPDATE ... ORDER BY ... LIMIT` and `DELETE ... ORDER BY ... LIMIT`
//! - `LIKE` inside write statements
//! - MySQL named locks (`GET_LOCK`, `RELEASE_LOCK`, `IS_FREE_LOCK`, `IS_USED_LOCK`,
//!   `RELEASE_ALL_LOCKS`) with cross-connection contention and disconnect auto-release
//! - Error `1065` (`ER_EMPTY_QUERY`) on empty `COM_QUERY`

#![recursion_limit = "256"]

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

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; DEFINE DATABASE test;",
		&Session::owner(),
	))
	.await
	.expect("setup");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("addr"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start mywire");
	(addr, shutdown)
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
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

	let caps =
		CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_WITH_DB | CLIENT_PLUGIN_AUTH;
	let mut response = Vec::new();
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root\0");
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble("root", &salt));
	response.extend_from_slice(b"test/test\0");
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

enum QueryReply {
	Ok,
	Err(u16, String, String),
	Rows(Vec<Vec<Option<String>>>),
}

fn read_lenenc(buf: &[u8], pos: &mut usize) -> Option<usize> {
	let first = *buf.get(*pos)?;
	*pos += 1;
	match first {
		0..=0xfa => Some(first as usize),
		0xfb => None,
		0xfc => {
			let v = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]) as usize;
			*pos += 2;
			Some(v)
		}
		0xfd => {
			let v = (buf[*pos] as usize)
				| ((buf[*pos + 1] as usize) << 8)
				| ((buf[*pos + 2] as usize) << 16);
			*pos += 3;
			Some(v)
		}
		_ => None,
	}
}

async fn query(stream: &mut TcpStream, sql: &str) -> QueryReply {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	match first[0] {
		0x00 => QueryReply::Ok,
		0xff => {
			let code = u16::from_le_bytes([first[1], first[2]]);
			let state = String::from_utf8_lossy(&first[4..9]).into_owned();
			let msg = String::from_utf8_lossy(&first[9..]).into_owned();
			QueryReply::Err(code, state, msg)
		}
		_ => {
			let mut pos = 0;
			let cols = read_lenenc(&first, &mut pos).expect("col count");
			for _ in 0..cols {
				let _ = read_packet(stream).await;
			}
			// Intermediate EOF packet (CLIENT_DEPRECATE_EOF not negotiated).
			let eof = read_packet(stream).await;
			assert_eq!(eof[0], 0xfe);

			let mut rows = Vec::new();
			loop {
				let pkt = read_packet(stream).await;
				if pkt[0] == 0xfe && pkt.len() < 9 {
					break;
				}
				let mut p = 0;
				let mut row = Vec::with_capacity(cols);
				for _ in 0..cols {
					match read_lenenc(&pkt, &mut p) {
						None => row.push(None),
						Some(len) => {
							let s = String::from_utf8_lossy(&pkt[p..p + len]).into_owned();
							p += len;
							row.push(Some(s));
						}
					}
				}
				rows.push(row);
			}
			QueryReply::Rows(rows)
		}
	}
}

fn expect_ok(reply: QueryReply) {
	if let QueryReply::Err(code, state, msg) = reply {
		panic!("expected OK, got error {code} ({state}): {msg}");
	}
}

fn expect_rows(reply: QueryReply) -> Vec<Vec<Option<String>>> {
	match reply {
		QueryReply::Rows(rows) => rows,
		QueryReply::Ok => panic!("expected rows, got OK"),
		QueryReply::Err(code, state, msg) => {
			panic!("expected rows, got error {code} ({state}): {msg}")
		}
	}
}

#[tokio::test]
async fn mysql_with_update_delete_order_limit_and_write_like() {
	let (addr, shutdown) = start_server().await;
	let mut conn = connect(addr).await;

	expect_ok(
		query(
			&mut conn,
			"CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(50), score INT, tag VARCHAR(20))",
		)
		.await,
	);
	expect_ok(
		query(
			&mut conn,
			"INSERT INTO items (id, name, score, tag) VALUES \
			 (1, 'Alpha', 10, 'new'), \
			 (2, 'Beta', 60, 'new'), \
			 (3, 'AlphaTwo', 30, 'new'), \
			 (4, 'Gamma', 80, 'new')",
		)
		.await,
	);

	// WITH ... UPDATE
	expect_ok(
		query(
			&mut conn,
			"WITH high AS (SELECT id FROM items WHERE score >= 50) \
			 UPDATE items SET tag = 'high' WHERE id IN (SELECT id FROM high)",
		)
		.await,
	);
	assert_eq!(
		expect_rows(query(&mut conn, "SELECT id, tag FROM items ORDER BY id").await),
		vec![
			vec![Some("1".into()), Some("new".into())],
			vec![Some("2".into()), Some("high".into())],
			vec![Some("3".into()), Some("new".into())],
			vec![Some("4".into()), Some("high".into())],
		]
	);

	// UPDATE ... ORDER BY ... LIMIT (lowest 2 scores get +5)
	expect_ok(
		query(&mut conn, "UPDATE items SET score = score + 5 ORDER BY score ASC LIMIT 2").await,
	);
	assert_eq!(
		expect_rows(query(&mut conn, "SELECT id, score FROM items ORDER BY id").await),
		vec![
			vec![Some("1".into()), Some("15".into())],
			vec![Some("2".into()), Some("60".into())],
			vec![Some("3".into()), Some("35".into())],
			vec![Some("4".into()), Some("80".into())],
		]
	);

	// LIKE inside UPDATE (MySQL LIKE is case-insensitive)
	expect_ok(query(&mut conn, "UPDATE items SET tag = 'alpha' WHERE name LIKE 'alpha%'").await);
	assert_eq!(
		expect_rows(
			query(&mut conn, "SELECT id, tag FROM items WHERE tag = 'alpha' ORDER BY id").await
		),
		vec![
			vec![Some("1".into()), Some("alpha".into())],
			vec![Some("3".into()), Some("alpha".into())],
		]
	);

	// WITH ... DELETE
	expect_ok(
		query(
			&mut conn,
			"WITH low AS (SELECT id FROM items WHERE score < 20) \
			 DELETE FROM items WHERE id IN (SELECT id FROM low)",
		)
		.await,
	);
	assert_eq!(
		expect_rows(query(&mut conn, "SELECT id FROM items ORDER BY id").await),
		vec![vec![Some("2".into())], vec![Some("3".into())], vec![Some("4".into())]]
	);

	// DELETE ... ORDER BY ... LIMIT (remove highest id)
	expect_ok(query(&mut conn, "DELETE FROM items ORDER BY id DESC LIMIT 1").await);
	assert_eq!(
		expect_rows(query(&mut conn, "SELECT id FROM items ORDER BY id").await),
		vec![vec![Some("2".into())], vec![Some("3".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_named_locks_and_empty_query_1065() {
	let (addr, shutdown) = start_server().await;
	let mut c1 = connect(addr).await;
	let mut c2 = connect(addr).await;

	// Empty / whitespace / semicolon-only COM_QUERY returns 1065 (ER_EMPTY_QUERY).
	for empty in ["", "   ", ";", "/* just a comment */"] {
		match query(&mut c1, empty).await {
			QueryReply::Err(code, state, msg) => {
				assert_eq!(code, 1065, "input {empty:?}: {msg}");
				assert_eq!(state, "42000", "input {empty:?}");
			}
			QueryReply::Ok | QueryReply::Rows(_) => panic!("expected 1065 for {empty:?}"),
		}
	}

	// GET_LOCK / IS_FREE_LOCK / IS_USED_LOCK / RELEASE_LOCK across two connections.
	assert_eq!(
		expect_rows(query(&mut c1, "SELECT GET_LOCK('migrate', 0)").await),
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		expect_rows(query(&mut c2, "SELECT IS_FREE_LOCK('migrate')").await),
		vec![vec![Some("0".into())]]
	);
	assert_eq!(
		expect_rows(query(&mut c2, "SELECT GET_LOCK('migrate', 0)").await),
		vec![vec![Some("0".into())]]
	);
	assert_eq!(
		expect_rows(query(&mut c2, "SELECT RELEASE_LOCK('migrate')").await),
		vec![vec![Some("0".into())]]
	);

	let c1_id = expect_rows(query(&mut c1, "SELECT CONNECTION_ID()").await)[0][0].clone();
	let holder_id =
		expect_rows(query(&mut c2, "SELECT IS_USED_LOCK('migrate')").await)[0][0].clone();
	assert_eq!(holder_id, c1_id);

	assert_eq!(
		expect_rows(query(&mut c1, "SELECT RELEASE_LOCK('migrate')").await),
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		expect_rows(query(&mut c1, "SELECT RELEASE_LOCK('migrate')").await),
		vec![vec![None]]
	);
	assert_eq!(
		expect_rows(query(&mut c2, "SELECT IS_FREE_LOCK('migrate')").await),
		vec![vec![Some("1".into())]]
	);

	// Disconnect auto-release: c1 takes lock and drops; c2 acquires it.
	assert_eq!(
		expect_rows(query(&mut c1, "SELECT GET_LOCK('drop_me', 0)").await),
		vec![vec![Some("1".into())]]
	);
	drop(c1);
	assert_eq!(
		expect_rows(query(&mut c2, "SELECT GET_LOCK('drop_me', 2)").await),
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		expect_rows(query(&mut c2, "SELECT RELEASE_ALL_LOCKS()").await),
		vec![vec![Some("1".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn the_get_lock_that_closes_a_wait_cycle_fails_and_keeps_its_transaction() {
	let (addr, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;
	let one = || vec![vec![Some("1".to_owned())]];

	expect_ok(query(&mut a, "CREATE TABLE audit (id INT PRIMARY KEY)").await);
	assert_eq!(expect_rows(query(&mut a, "SELECT GET_LOCK('first', 0)").await), one());
	assert_eq!(expect_rows(query(&mut b, "SELECT GET_LOCK('second', 0)").await), one());
	expect_ok(query(&mut b, "BEGIN").await);
	expect_ok(query(&mut b, "INSERT INTO audit (id) VALUES (1)").await);

	let waiter = tokio::spawn(async move {
		let rows = expect_rows(query(&mut a, "SELECT GET_LOCK('second', -1)").await);
		(a, rows)
	});
	sleep(Duration::from_millis(300)).await;
	assert!(!waiter.is_finished(), "a must wait while b holds 'second'");

	// b waiting for 'first' closes the cycle, so its GET_LOCK fails at once rather than waiting
	// forever.
	let reply = timeout(Duration::from_secs(5), query(&mut b, "SELECT GET_LOCK('first', -1)"))
		.await
		.expect("the GET_LOCK that closes the cycle must not wait");
	match reply {
		QueryReply::Err(code, state, msg) => {
			assert_eq!((code, state.as_str()), (3058, "HY000"), "{msg}");
			assert!(msg.starts_with("Deadlock found when trying to get user-level lock"), "{msg}");
		}
		QueryReply::Ok | QueryReply::Rows(_) => panic!("expected ER_USER_LOCK_DEADLOCK"),
	}

	// b's transaction is still open: what it wrote commits.
	expect_ok(query(&mut b, "COMMIT").await);
	assert_eq!(expect_rows(query(&mut b, "SELECT id FROM audit").await), one());

	// b keeps 'second' until it releases it, and a's wait then ends with the lock.
	assert_eq!(expect_rows(query(&mut b, "SELECT RELEASE_LOCK('second')").await), one());
	let (_a, rows) = waiter.await.expect("join waiter");
	assert_eq!(rows, one());

	shutdown.cancel();
}

#[tokio::test]
async fn a_named_lock_function_inside_a_statement_is_refused_as_unsupported() {
	let (addr, shutdown) = start_server().await;
	let mut c = connect(addr).await;
	let one = || vec![vec![Some("1".to_owned())]];

	expect_ok(query(&mut c, "CREATE TABLE tenants (id INT PRIMARY KEY)").await);
	expect_ok(query(&mut c, "INSERT INTO tenants (id) VALUES (1), (2)").await);
	expect_ok(query(&mut c, "CREATE TABLE claims (got INT)").await);

	for (sql, function) in [
		("SELECT GET_LOCK(CONCAT('tenant-', id), 1) FROM tenants", "GET_LOCK"),
		(
			"INSERT INTO claims (got) SELECT GET_LOCK(CONCAT('tenant-', id), 0) FROM tenants",
			"GET_LOCK",
		),
		("SELECT GET_LOCK(CONCAT('tenant-', 1), 0)", "GET_LOCK"),
		("SELECT 1, RELEASE_LOCK('tenant-1')", "RELEASE_LOCK"),
		("SELECT id FROM tenants WHERE IS_FREE_LOCK(CONCAT('tenant-', id)) = 1", "IS_FREE_LOCK"),
		("SELECT IS_USED_LOCK('tenant-1') IS NULL", "IS_USED_LOCK"),
		("SELECT RELEASE_ALL_LOCKS() FROM tenants", "RELEASE_ALL_LOCKS"),
		("SET @got = GET_LOCK('tenant-1', 0)", "GET_LOCK"),
	] {
		match query(&mut c, sql).await {
			QueryReply::Err(code, state, msg) => {
				assert_eq!((code, state.as_str()), (1235, "42000"), "{sql}: {msg}");
				assert!(msg.contains(&format!("{function}() in this statement")), "{sql}: {msg}");
			}
			QueryReply::Ok | QueryReply::Rows(_) => panic!("{sql} must be refused"),
		}
	}

	// The refused statements wrote nothing and took no lock.
	assert_eq!(
		expect_rows(query(&mut c, "SELECT COUNT(*) FROM claims").await),
		vec![vec![Some("0".to_owned())]]
	);
	assert_eq!(expect_rows(query(&mut c, "SELECT IS_FREE_LOCK('tenant-1')").await), one());
	// A call that is a statement of its own still runs, and a table may bear a function's name.
	assert_eq!(expect_rows(query(&mut c, "SELECT GET_LOCK('tenant-1', 0)").await), one());
	expect_ok(query(&mut c, "CREATE TABLE get_lock (id INT PRIMARY KEY)").await);
	expect_ok(query(&mut c, "INSERT INTO get_lock (id) VALUES (1)").await);
	assert_eq!(expect_rows(query(&mut c, "SELECT id FROM get_lock").await), one());

	shutdown.cancel();
}

#[tokio::test]
async fn named_locks_compare_non_ascii_names_case_insensitively() {
	let (addr, shutdown) = start_server().await;
	let mut c1 = connect(addr).await;
	let mut c2 = connect(addr).await;
	let one = || vec![vec![Some("1".to_owned())]];
	let zero = || vec![vec![Some("0".to_owned())]];

	for (held, other_case) in [("Äpfel", "äPFEL"), ("ΣΟΦΙΑ", "σοφια")] {
		let get = format!("SELECT GET_LOCK('{held}', 0)");
		assert_eq!(expect_rows(query(&mut c1, &get).await), one(), "{get}");
		for (sql, expected) in [
			(format!("SELECT GET_LOCK('{other_case}', 0)"), zero()),
			(format!("SELECT IS_FREE_LOCK('{other_case}')"), zero()),
			(format!("SELECT RELEASE_LOCK('{other_case}')"), zero()),
		] {
			assert_eq!(expect_rows(query(&mut c2, &sql).await), expected, "{sql}");
		}
		let used = format!("SELECT IS_USED_LOCK('{other_case}')");
		assert_ne!(expect_rows(query(&mut c2, &used).await), vec![vec![None]], "{used}");
		let release = format!("SELECT RELEASE_LOCK('{other_case}')");
		assert_eq!(expect_rows(query(&mut c1, &release).await), one(), "{release}");
		let free = format!("SELECT IS_FREE_LOCK('{held}')");
		assert_eq!(expect_rows(query(&mut c2, &free).await), one(), "{free}");
	}

	// The 64-character limit counts characters, not bytes.
	let longest = "Ä".repeat(64);
	let get = format!("SELECT GET_LOCK('{longest}', 0)");
	assert_eq!(expect_rows(query(&mut c1, &get).await), one());
	match query(&mut c1, &format!("SELECT GET_LOCK('{longest}Ä', 0)")).await {
		QueryReply::Err(code, _, msg) => assert_eq!(code, 3057, "{msg}"),
		QueryReply::Ok | QueryReply::Rows(_) => panic!("a 65-character lock name must be refused"),
	}

	shutdown.cancel();
}

#[tokio::test]
async fn cluster_wide_named_locks_across_two_listeners() {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; DEFINE DATABASE test;",
		&Session::owner(),
	))
	.await
	.expect("setup");
	let shutdown_a = CancellationToken::new();
	let shutdown_b = CancellationToken::new();
	let addr_a = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("addr"),
		Arc::clone(&ds),
		Arc::new(AtomicBool::new(true)),
		shutdown_a.clone(),
		None,
		None,
	)
	.await
	.expect("start listener A");
	let addr_b = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("addr"),
		Arc::clone(&ds),
		Arc::new(AtomicBool::new(true)),
		shutdown_b.clone(),
		None,
		None,
	)
	.await
	.expect("start listener B");

	let mut a = connect(addr_a).await;
	let mut b = connect(addr_b).await;

	// Listener A acquires 'deploy'; Listener B observes it as busy and held by A's connection id.
	assert_eq!(
		expect_rows(query(&mut a, "SELECT GET_LOCK('deploy', 0)").await),
		vec![vec![Some("1".into())]]
	);
	let a_id = expect_rows(query(&mut a, "SELECT CONNECTION_ID()").await)[0][0].clone();
	assert_eq!(
		expect_rows(query(&mut b, "SELECT IS_FREE_LOCK('deploy')").await),
		vec![vec![Some("0".into())]]
	);
	assert_eq!(expect_rows(query(&mut b, "SELECT IS_USED_LOCK('deploy')").await), vec![vec![a_id]]);
	assert_eq!(
		expect_rows(query(&mut b, "SELECT GET_LOCK('deploy', 0)").await),
		vec![vec![Some("0".into())]]
	);
	// Releasing a lock held on another listener returns 0 (held by another), not NULL.
	assert_eq!(
		expect_rows(query(&mut b, "SELECT RELEASE_LOCK('deploy')").await),
		vec![vec![Some("0".into())]]
	);

	// Blocking GET_LOCK on Listener B unblocks when Listener A disconnects.
	let waiter = tokio::spawn(async move {
		let rows = expect_rows(query(&mut b, "SELECT GET_LOCK('deploy', 5)").await);
		(b, rows)
	});
	sleep(Duration::from_millis(60)).await;
	assert!(!waiter.is_finished(), "Listener B waiter must block while Listener A holds 'deploy'");
	drop(a);
	let (mut b, rows) = waiter.await.expect("join waiter");
	assert_eq!(rows, vec![vec![Some("1".into())]]);

	assert_eq!(
		expect_rows(query(&mut b, "SELECT RELEASE_LOCK('deploy')").await),
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		expect_rows(query(&mut b, "SELECT IS_FREE_LOCK('deploy')").await),
		vec![vec![Some("1".into())]]
	);

	shutdown_a.cancel();
	shutdown_b.cancel();
}
