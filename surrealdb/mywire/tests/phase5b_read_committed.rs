//! End-to-end MySQL 8.4 wire tests for Phase 5B.1 (Per-Statement Snapshots / `READ COMMITTED`):
//! - `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` and `SET SESSION TRANSACTION ISOLATION LEVEL
//!   READ COMMITTED` refresh the read snapshot at the start of every statement while preserving
//!   read-your-own-writes, savepoints, and write-write conflict detection at commit.
//! - Default `REPEATABLE READ` stays pinned to the transaction's opening snapshot.

#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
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

async fn start_server() -> (SocketAddr, CancellationToken) {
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
		other => panic!("unexpected lenenc marker {other:#x}"),
	}
}

#[derive(Debug)]
enum QueryReply {
	Ok,
	Err(u16, String),
	Rows(Vec<Vec<Option<String>>>),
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
			let msg = String::from_utf8_lossy(&first[9..]).into_owned();
			QueryReply::Err(code, msg)
		}
		_ => {
			let mut pos = 0;
			let col_count = read_lenenc(&first, &mut pos);
			for _ in 0..col_count {
				let _col = read_packet(stream).await;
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
					return QueryReply::Err(code, msg);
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
			QueryReply::Rows(rows)
		}
	}
}

async fn exec_ok(stream: &mut TcpStream, sql: &str) {
	match query(stream, sql).await {
		QueryReply::Ok => {}
		other @ (QueryReply::Err(..) | QueryReply::Rows(_)) => {
			panic!("expected OK for `{sql}`, got {other:?}")
		}
	}
}

async fn query_rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	match query(stream, sql).await {
		QueryReply::Rows(rows) => rows,
		other @ (QueryReply::Ok | QueryReply::Err(..)) => {
			panic!("expected rows for `{sql}`, got {other:?}")
		}
	}
}

#[tokio::test]
async fn mysql_read_committed_sees_concurrent_commits_savepoints_and_conflicts() {
	let (addr, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	exec_ok(&mut a, "CREATE TABLE rc_items (id INT PRIMARY KEY, v INT NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO rc_items (id, v) VALUES (1, 10)").await;

	// Session A starts a READ COMMITTED transaction and writes an uncommitted row (10, 1000).
	exec_ok(&mut a, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").await;
	exec_ok(&mut a, "START TRANSACTION").await;
	assert_eq!(
		query_rows(&mut a, "SELECT id, v FROM rc_items ORDER BY id").await,
		vec![vec![Some("1".into()), Some("10".into())]]
	);
	exec_ok(&mut a, "INSERT INTO rc_items (id, v) VALUES (10, 1000)").await;

	// Session B commits an update to id=1 and inserts id=2.
	exec_ok(&mut b, "UPDATE rc_items SET v = 100 WHERE id = 1").await;
	exec_ok(&mut b, "INSERT INTO rc_items (id, v) VALUES (2, 200)").await;

	// Session A's next SELECT refreshes its snapshot and sees both B's commits and its own row.
	assert_eq!(
		query_rows(&mut a, "SELECT id, v FROM rc_items ORDER BY id").await,
		vec![
			vec![Some("1".into()), Some("100".into())],
			vec![Some("2".into()), Some("200".into())],
			vec![Some("10".into()), Some("1000".into())],
		]
	);

	// Savepoint rollback inside READ COMMITTED preserves earlier buffered writes.
	exec_ok(&mut a, "SAVEPOINT sp1").await;
	exec_ok(&mut a, "INSERT INTO rc_items (id, v) VALUES (11, 1100)").await;
	exec_ok(&mut a, "ROLLBACK TO SAVEPOINT sp1").await;
	exec_ok(&mut a, "RELEASE SAVEPOINT sp1").await;
	exec_ok(&mut a, "COMMIT").await;

	assert_eq!(
		query_rows(&mut b, "SELECT id, v FROM rc_items ORDER BY id").await,
		vec![
			vec![Some("1".into()), Some("100".into())],
			vec![Some("2".into()), Some("200".into())],
			vec![Some("10".into()), Some("1000".into())],
		]
	);

	// Write-write conflict on same row fails COMMIT cleanly and preserves B's committed value.
	exec_ok(&mut a, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").await;
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "UPDATE rc_items SET v = 999 WHERE id = 1").await;
	exec_ok(&mut b, "UPDATE rc_items SET v = 555 WHERE id = 1").await;
	let commit = query(&mut a, "COMMIT").await;
	match commit {
		QueryReply::Err(code, msg) => {
			assert_ne!(code, 0, "expected nonzero MySQL error code: {msg}");
			assert!(!msg.is_empty(), "expected non-empty error message");
		}
		other @ (QueryReply::Ok | QueryReply::Rows(_)) => {
			panic!("expected commit conflict, got {other:?}")
		}
	}
	assert_eq!(
		query_rows(&mut b, "SELECT v FROM rc_items WHERE id = 1").await,
		vec![vec![Some("555".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_repeatable_read_stays_pinned_and_session_read_committed_persists() {
	let (addr, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	exec_ok(&mut a, "CREATE TABLE rc_pin (id INT PRIMARY KEY, v INT NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO rc_pin (id, v) VALUES (1, 1)").await;

	// Default REPEATABLE READ stays pinned across statements.
	exec_ok(&mut a, "BEGIN").await;
	assert_eq!(
		query_rows(&mut a, "SELECT id FROM rc_pin ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);
	exec_ok(&mut b, "INSERT INTO rc_pin (id, v) VALUES (2, 2)").await;
	assert_eq!(
		query_rows(&mut a, "SELECT id FROM rc_pin ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);
	exec_ok(&mut a, "COMMIT").await;

	// Session-level READ COMMITTED applies across multiple transactions.
	exec_ok(&mut a, "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED").await;
	for next_id in [3, 4] {
		exec_ok(&mut a, "BEGIN").await;
		let before = query_rows(&mut a, "SELECT COUNT(*) FROM rc_pin").await;
		exec_ok(&mut b, &format!("INSERT INTO rc_pin (id, v) VALUES ({next_id}, {next_id})")).await;
		let after = query_rows(&mut a, "SELECT COUNT(*) FROM rc_pin").await;
		assert_ne!(before, after, "READ COMMITTED should observe concurrent commit {next_id}");
		exec_ok(&mut a, "COMMIT").await;
	}

	shutdown.cancel();
}
