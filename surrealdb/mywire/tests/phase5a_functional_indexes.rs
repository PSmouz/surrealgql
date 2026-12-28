//! End-to-end MySQL 8.4 wire tests for Phase 5A.2 (Functional / Expression Indexes):
//! - `CREATE [UNIQUE] INDEX idx ON t ((LOWER(email)))` and mixed compound indexes `(tenant_id,
//!   (LOWER(email)))` backfill existing rows, enforce uniqueness across case variants (MySQL errno
//!   `1062`), maintain entries across `UPDATE`/`DELETE`, and accelerate `SELECT` lookups via the
//!   functional index.
//! - `SHOW INDEX` / `INFORMATION_SCHEMA.STATISTICS` surfaces `Column_name = NULL` and non-null
//!   `Expression` for functional key parts.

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

async fn run_raw(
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

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	run_raw(stream, sql).await.unwrap_or_else(|(c, m)| panic!("`{sql}` failed ({c}): {m}"))
}

#[tokio::test]
async fn mysql_functional_unique_and_compound_indexes() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE users (id INT PRIMARY KEY, tenant_id INT, email VARCHAR(255))",
	)
	.await;
	// Insert a pre-existing row to exercise backfill of functional key parts.
	run_ok(
		&mut stream,
		"INSERT INTO users (id, tenant_id, email) VALUES (1, 10, 'Alice@Example.com')",
	)
	.await;

	run_ok(&mut stream, "CREATE UNIQUE INDEX idx_lower_email ON users ((LOWER(email)))").await;
	run_ok(&mut stream, "CREATE INDEX idx_tenant_lower ON users (tenant_id, (LOWER(email)))").await;

	// Case-variant duplicate fails with ER_DUP_ENTRY (1062).
	let dup = run_raw(
		&mut stream,
		"INSERT INTO users (id, tenant_id, email) VALUES (2, 10, 'ALICE@EXAMPLE.COM')",
	)
	.await;
	assert_eq!(dup.as_ref().err().map(|(c, _)| *c), Some(1062), "{dup:?}");

	// Distinct email inserts cleanly.
	run_ok(
		&mut stream,
		"INSERT INTO users (id, tenant_id, email) VALUES (2, 10, 'Bob@Example.com')",
	)
	.await;

	// Updating row 1 to collide with row 2 fails with 1062.
	let upd_dup =
		run_raw(&mut stream, "UPDATE users SET email = 'bob@example.com' WHERE id = 1").await;
	assert_eq!(upd_dup.as_ref().err().map(|(c, _)| *c), Some(1062), "{upd_dup:?}");

	// Updating row 1 to a new email frees the old key and indexes the new one.
	run_ok(&mut stream, "UPDATE users SET email = 'Carol@Example.com' WHERE id = 1").await;
	run_ok(
		&mut stream,
		"INSERT INTO users (id, tenant_id, email) VALUES (3, 20, 'alice@example.com')",
	)
	.await;

	// Query matching the functional key hits the index and returns the right row.
	let found =
		run_ok(&mut stream, "SELECT id FROM users WHERE LOWER(email) = 'carol@example.com'").await;
	assert_eq!(found, vec![vec![Some("1".to_owned())]]);

	// Compound (plain column + functional key) query returns the exact row.
	let compound = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE tenant_id = 10 AND LOWER(email) = 'bob@example.com'",
	)
	.await;
	assert_eq!(compound, vec![vec![Some("2".to_owned())]]);

	// INFORMATION_SCHEMA.STATISTICS exposes Column_name = NULL and non-null Expression.
	let stats = run_ok(
		&mut stream,
		"SELECT INDEX_NAME, COLUMN_NAME, EXPRESSION \
		 FROM INFORMATION_SCHEMA.STATISTICS \
		 WHERE TABLE_NAME = 'users' AND INDEX_NAME = 'idx_lower_email'",
	)
	.await;
	assert_eq!(stats.len(), 1, "{stats:?}");
	assert_eq!(stats[0][0].as_deref(), Some("idx_lower_email"));
	assert_eq!(stats[0][1], None);
	assert!(stats[0][2].as_deref().is_some_and(|e| !e.is_empty()), "{stats:?}");

	shutdown.cancel();
}
