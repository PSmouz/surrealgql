//! End-to-end MySQL wire tests for Phase 3A transactions & statement-level atomicity:
//! - Statement-level atomicity (Phase 3.1): inside an explicit transaction, a statement that fails
//!   part-way (e.g. a multi-row `INSERT` hitting a duplicate PK) rolls back only its own writes and
//!   leaves the enclosing transaction healthy and committable (both `COM_QUERY` and
//!   `COM_STMT_EXECUTE`).
//! - Explicit `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` after a statement error.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use surrealdb_mywire::msg::StmtPrepareOk;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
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
			let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().expect("u64")) as usize;
			*pos += 8;
			v
		}
		_ => unreachable!(),
	}
}

async fn try_query(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (u16, String)> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	if first[0] == 0x00 {
		return Ok(Vec::new());
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		return Err((code, msg));
	}
	let mut pos = 0;
	let col_count = read_lenenc(&first, &mut pos);
	for _ in 0..col_count {
		let _ = read_packet(stream).await;
	}
	let mut rows = Vec::new();
	loop {
		let pkt = read_packet(stream).await;
		if pkt[0] == 0xfe && pkt.len() < 9 {
			break;
		}
		if pkt[0] == 0xff {
			let code = u16::from_le_bytes([pkt[1], pkt[2]]);
			let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
			return Err((code, msg));
		}
		let mut p = 0;
		let mut row = Vec::with_capacity(col_count);
		for _ in 0..col_count {
			if pkt[p] == 0xfb {
				p += 1;
				row.push(None);
			} else {
				let len = read_lenenc(&pkt, &mut p);
				row.push(Some(String::from_utf8_lossy(&pkt[p..p + len]).into_owned()));
				p += len;
			}
		}
		rows.push(row);
	}
	Ok(rows)
}

async fn query(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	try_query(stream, sql).await.unwrap_or_else(|(c, m)| panic!("`{sql}` failed ({c}): {m}"))
}

async fn prepare(stream: &mut TcpStream, sql: &str) -> u32 {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_STMT_PREPARE);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;
	let resp = read_packet(stream).await;
	assert_ne!(resp[0], 0xff, "prepare `{sql}` failed: {}", String::from_utf8_lossy(&resp));
	let ok = StmtPrepareOk::deserialize(&resp).expect("StmtPrepareOk");
	for _ in 0..ok.num_params {
		let _ = read_packet(stream).await;
	}
	for _ in 0..ok.num_columns {
		let _ = read_packet(stream).await;
	}
	ok.statement_id
}

async fn try_execute_ints(
	stream: &mut TcpStream,
	stmt_id: u32,
	params: &[i32],
) -> Result<(), (u16, String)> {
	let mut payload = vec![COM_STMT_EXECUTE];
	payload.extend_from_slice(&stmt_id.to_le_bytes());
	payload.push(CURSOR_TYPE_NO_CURSOR);
	payload.extend_from_slice(&1u32.to_le_bytes());
	if !params.is_empty() {
		let bitmap_len = params.len().div_ceil(8);
		payload.extend(std::iter::repeat_n(0u8, bitmap_len));
		payload.push(1);
		for _ in params {
			payload.extend_from_slice(&[MYSQL_TYPE_LONG, 0]);
		}
		for &n in params {
			payload.extend_from_slice(&n.to_le_bytes());
		}
	}
	write_packet(stream, 0, &payload).await;
	let first = read_packet(stream).await;
	if first[0] == 0x00 {
		return Ok(());
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		return Err((code, msg));
	}
	panic!("unexpected response packet byte {}", first[0]);
}

#[tokio::test]
async fn statement_atomicity_rolls_back_only_failed_multi_row_insert_in_transaction() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;

	query(&mut s, "CREATE TABLE items (id INT PRIMARY KEY, v INT NOT NULL)").await;
	query(&mut s, "START TRANSACTION").await;
	query(&mut s, "INSERT INTO items (id, v) VALUES (1, 10)").await;

	// Row (2, 20) writes first, then (1, 99) hits duplicate PK (1062).
	// Statement atomicity must roll back (2, 20) and keep the transaction healthy.
	let err = try_query(&mut s, "INSERT INTO items (id, v) VALUES (2, 20), (1, 99)").await;
	assert_eq!(err.as_ref().err().map(|(c, _)| *c), Some(1062), "{err:?}");

	query(&mut s, "INSERT INTO items (id, v) VALUES (3, 30)").await;
	query(&mut s, "COMMIT").await;

	let rows = query(&mut s, "SELECT id, v FROM items ORDER BY id").await;
	assert_eq!(
		rows,
		vec![vec![Some("1".into()), Some("10".into())], vec![Some("3".into()), Some("30".into())],]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn statement_atomicity_prepared_execute_and_explicit_savepoint_recovery() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;

	query(&mut s, "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)").await;
	let stmt = prepare(&mut s, "INSERT INTO t (id, v) VALUES (?, ?), (?, ?)").await;

	query(&mut s, "START TRANSACTION").await;
	query(&mut s, "INSERT INTO t (id, v) VALUES (1, 100)").await;

	// Prepared statement fails on the second tuple (duplicate PK 1) after writing (2, 200).
	let err = try_execute_ints(&mut s, stmt, &[2, 200, 1, 999]).await;
	assert_eq!(err.as_ref().err().map(|(c, _)| *c), Some(1062), "{err:?}");

	// Explicit savepoint inside the same transaction still works cleanly.
	query(&mut s, "SAVEPOINT sp1").await;
	query(&mut s, "INSERT INTO t (id, v) VALUES (4, 400)").await;
	let err2 = try_query(&mut s, "INSERT INTO t (id, v) VALUES (5, 500), (1, 111)").await;
	assert_eq!(err2.as_ref().err().map(|(c, _)| *c), Some(1062), "{err2:?}");
	query(&mut s, "ROLLBACK TO SAVEPOINT sp1").await;

	query(&mut s, "INSERT INTO t (id, v) VALUES (6, 600)").await;
	query(&mut s, "COMMIT").await;

	let rows = query(&mut s, "SELECT id, v FROM t ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".into()), Some("100".into())],
			vec![Some("6".into()), Some("600".into())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_auto_increment_create_and_alter_table_floor() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;

	query(
		&mut s,
		"CREATE TABLE events (id INT AUTO_INCREMENT PRIMARY KEY, tag VARCHAR(32)) AUTO_INCREMENT = 500",
	)
	.await;
	query(&mut s, "INSERT INTO events (tag) VALUES ('first'), ('second')").await;

	// Raising AUTO_INCREMENT advances the next generated ID to 1000.
	query(&mut s, "ALTER TABLE events AUTO_INCREMENT = 1000").await;
	query(&mut s, "INSERT INTO events (tag) VALUES ('jumped')").await;

	// Lowering AUTO_INCREMENT below the current counter must not regress.
	query(&mut s, "ALTER TABLE events AUTO_INCREMENT = 50").await;
	query(&mut s, "INSERT INTO events (tag) VALUES ('monotonic')").await;

	let rows = query(&mut s, "SELECT id, tag FROM events ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("500".into()), Some("first".into())],
			vec![Some("501".into()), Some("second".into())],
			vec![Some("1000".into()), Some("jumped".into())],
			vec![Some("1001".into()), Some("monotonic".into())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_foreign_key_checks_zero_and_scan_for_update() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;

	// Link foreign key (references parent(id)) + emulated composite foreign key.
	query(&mut s, "CREATE TABLE parent (id INT PRIMARY KEY, tag VARCHAR(32))").await;
	query(
		&mut s,
		"CREATE TABLE child (
			id INT PRIMARY KEY,
			parent_id INT NOT NULL,
			CONSTRAINT fk_child_parent FOREIGN KEY (parent_id) REFERENCES parent (id) ON DELETE RESTRICT
		)",
	)
	.await;
	query(&mut s, "CREATE TABLE cp (a INT, b INT, PRIMARY KEY (a, b))").await;
	query(
		&mut s,
		"CREATE TABLE cc (
			id INT PRIMARY KEY,
			pa INT NOT NULL,
			pb INT NOT NULL,
			CONSTRAINT fk_cc_cp FOREIGN KEY (pa, pb) REFERENCES cp (a, b) ON DELETE RESTRICT
		)",
	)
	.await;

	query(&mut s, "INSERT INTO parent (id, tag) VALUES (1, 'keep')").await;
	query(&mut s, "INSERT INTO child (id, parent_id) VALUES (10, 1)").await;
	query(&mut s, "INSERT INTO cp (a, b) VALUES (1, 2)").await;
	query(&mut s, "INSERT INTO cc (id, pa, pb) VALUES (10, 1, 2)").await;

	// With default FOREIGN_KEY_CHECKS = 1, orphan insert and referenced delete both fail.
	assert!(try_query(&mut s, "INSERT INTO child (id, parent_id) VALUES (11, 999)").await.is_err());
	assert!(try_query(&mut s, "DELETE FROM parent WHERE id = 1").await.is_err());
	assert!(try_query(&mut s, "INSERT INTO cc (id, pa, pb) VALUES (11, 9, 9)").await.is_err());
	assert!(try_query(&mut s, "DELETE FROM cp WHERE a = 1 AND b = 2").await.is_err());

	// With SET FOREIGN_KEY_CHECKS = 0, both link and emulated FKs allow orphan inserts and
	// deleting referenced parents.
	query(&mut s, "SET FOREIGN_KEY_CHECKS = 0").await;
	query(&mut s, "INSERT INTO child (id, parent_id) VALUES (11, 999)").await;
	query(&mut s, "DELETE FROM parent WHERE id = 1").await;
	query(&mut s, "INSERT INTO cc (id, pa, pb) VALUES (11, 9, 9)").await;
	query(&mut s, "DELETE FROM cp WHERE a = 1 AND b = 2").await;

	// Re-enabling FOREIGN_KEY_CHECKS = 1 restores enforcement.
	query(&mut s, "SET FOREIGN_KEY_CHECKS = 1").await;
	assert!(try_query(&mut s, "INSERT INTO child (id, parent_id) VALUES (12, 888)").await.is_err());
	assert!(try_query(&mut s, "INSERT INTO cc (id, pa, pb) VALUES (12, 8, 8)").await.is_err());

	// Non-PK SELECT ... FOR UPDATE works cleanly over a table scan in MySQL.
	query(&mut s, "INSERT INTO parent (id, tag) VALUES (2, 'locked')").await;
	query(&mut s, "START TRANSACTION").await;
	let locked = query(&mut s, "SELECT id, tag FROM parent WHERE tag = 'locked' FOR UPDATE").await;
	assert_eq!(locked, vec![vec![Some("2".into()), Some("locked".into())]]);
	query(&mut s, "COMMIT").await;

	shutdown.cancel();
}
