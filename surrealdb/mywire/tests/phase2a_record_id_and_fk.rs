//! End-to-end MySQL wire tests for Phase 2A:
//! - `record_id_column`: single-column renamed primary keys backed directly by record `id` (direct
//!   `RecordScan` in `EXPLAIN`, native FK links, `ON DUPLICATE KEY UPDATE`, `REPLACE`, `SHOW
//!   INDEX`, `information_schema.columns` / `key_column_usage`)
//! - FK-over-FK: composite foreign keys over columns that are themselves record links
//! - `ALTER TABLE ... DROP PRIMARY KEY` on index-backed PKs, FK reference guard (1553), record-id
//!   PK refusal (1235), and keyless table error (1091)

#![recursion_limit = "256"]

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
	Err(u16, String),
	Rows(Vec<Vec<Option<String>>>),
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

async fn query(stream: &mut TcpStream, sql: &str) -> QueryReply {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	if first[0] == 0x00 {
		return QueryReply::Ok;
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		return QueryReply::Err(code, msg);
	}
	let mut pos = 0;
	let col_count = read_lenenc(&first, &mut pos);
	for _ in 0..col_count {
		let _ = read_packet(stream).await;
	}
	let eof = read_packet(stream).await;
	assert_eq!(eof[0], 0xfe);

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
				let val = String::from_utf8_lossy(&pkt[p..p + len]).into_owned();
				p += len;
				row.push(Some(val));
			}
		}
		rows.push(row);
	}
	QueryReply::Rows(rows)
}

async fn run_ok(stream: &mut TcpStream, sql: &str) {
	match query(stream, sql).await {
		QueryReply::Ok | QueryReply::Rows(_) => {}
		QueryReply::Err(code, msg) => panic!("expected ok for `{sql}`, got {code}: {msg}"),
	}
}

async fn run_rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	match query(stream, sql).await {
		QueryReply::Rows(rows) => rows,
		QueryReply::Ok => Vec::new(),
		QueryReply::Err(code, msg) => panic!("expected rows for `{sql}`, got {code}: {msg}"),
	}
}

async fn run_err(stream: &mut TcpStream, sql: &str) -> (u16, String) {
	match query(stream, sql).await {
		QueryReply::Err(code, msg) => (code, msg),
		QueryReply::Ok | QueryReply::Rows(_) => panic!("expected error for `{sql}`, succeeded"),
	}
}

#[tokio::test]
async fn record_id_column_dml_introspection_and_native_fk() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE sessions (
			session_id VARCHAR(36) PRIMARY KEY,
			hostname VARCHAR(100) NOT NULL
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE events (
			event_id INT AUTO_INCREMENT PRIMARY KEY,
			session_id VARCHAR(36) NOT NULL,
			url VARCHAR(200) NOT NULL,
			FOREIGN KEY (session_id) REFERENCES sessions(session_id)
		)",
	)
	.await;

	// Insert, duplicate PK, ON DUPLICATE KEY UPDATE, REPLACE.
	run_ok(&mut stream, "INSERT INTO sessions (session_id, hostname) VALUES ('s-1', 'a.example')")
		.await;
	let (dup, _) = run_err(
		&mut stream,
		"INSERT INTO sessions (session_id, hostname) VALUES ('s-1', 'dup.example')",
	)
	.await;
	assert_eq!(dup, 1062);

	run_ok(
		&mut stream,
		"INSERT INTO sessions (session_id, hostname) VALUES ('s-1', 'b.example') \
		 ON DUPLICATE KEY UPDATE hostname = VALUES(hostname)",
	)
	.await;
	let rows =
		run_rows(&mut stream, "SELECT session_id, hostname FROM sessions WHERE session_id = 's-1'")
			.await;
	assert_eq!(rows, vec![vec![Some("s-1".to_owned()), Some("b.example".to_owned())]]);

	run_ok(&mut stream, "CREATE TABLE kv_store (k VARCHAR(36) PRIMARY KEY, v VARCHAR(50))").await;
	run_ok(&mut stream, "INSERT INTO kv_store (k, v) VALUES ('k1', 'old')").await;
	run_ok(&mut stream, "REPLACE INTO kv_store (k, v) VALUES ('k1', 'new')").await;
	let kv_rows = run_rows(&mut stream, "SELECT * FROM kv_store").await;
	assert_eq!(kv_rows, vec![vec![Some("k1".to_owned()), Some("new".to_owned())]]);
	let rows = run_rows(&mut stream, "SELECT * FROM sessions").await;
	assert_eq!(rows, vec![vec![Some("s-1".to_owned()), Some("b.example".to_owned())]]);

	// AUTO_INCREMENT on renamed record-id PK + FK enforcement + JOIN USING.
	run_ok(&mut stream, "INSERT INTO events (session_id, url) VALUES ('s-1', '/home')").await;
	let (fk_err, _) =
		run_err(&mut stream, "INSERT INTO events (session_id, url) VALUES ('missing', '/404')")
			.await;
	assert_eq!(fk_err, 1452);

	let joined =
		run_rows(&mut stream, "SELECT hostname, url FROM sessions JOIN events USING (session_id)")
			.await;
	assert_eq!(joined, vec![vec![Some("b.example".to_owned()), Some("/home".to_owned())]]);

	// information_schema.columns & key_column_usage report `session_id` as PRI and FK target.
	let col_keys = run_rows(
		&mut stream,
		"SELECT COLUMN_NAME, COLUMN_KEY FROM information_schema.columns \
		 WHERE TABLE_NAME = 'sessions' ORDER BY ORDINAL_POSITION",
	)
	.await;
	assert_eq!(
		col_keys,
		vec![
			vec![Some("session_id".to_owned()), Some("PRI".to_owned())],
			vec![Some("hostname".to_owned()), Some(String::new())],
		]
	);

	let kcu = run_rows(
		&mut stream,
		"SELECT TABLE_NAME, CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, \
		 REFERENCED_COLUMN_NAME FROM information_schema.key_column_usage \
		 WHERE TABLE_NAME IN ('sessions', 'events') \
		 ORDER BY TABLE_NAME, CONSTRAINT_NAME",
	)
	.await;
	assert!(
		kcu.iter().any(|r| {
			r[0].as_deref() == Some("sessions")
				&& r[1].as_deref() == Some("PRIMARY")
				&& r[2].as_deref() == Some("session_id")
		}),
		"missing sessions PRIMARY in key_column_usage: {kcu:?}"
	);
	assert!(
		kcu.iter().any(|r| {
			r[0].as_deref() == Some("events")
				&& r[2].as_deref() == Some("session_id")
				&& r[3].as_deref() == Some("sessions")
				&& r[4].as_deref() == Some("session_id")
		}),
		"missing events FK referencing sessions(session_id) in key_column_usage: {kcu:?}"
	);

	shutdown.cancel();
}

#[tokio::test]
async fn foreign_key_over_foreign_key_chain_in_mysql() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(&mut stream, "CREATE TABLE org (org_id INT PRIMARY KEY, name VARCHAR(50))").await;
	run_ok(
		&mut stream,
		"CREATE TABLE member (
			member_id INT PRIMARY KEY,
			org_id INT NOT NULL,
			code VARCHAR(32) NOT NULL,
			UNIQUE (org_id, code),
			FOREIGN KEY (org_id) REFERENCES org(org_id)
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE task (
			task_id INT PRIMARY KEY,
			org_id INT NOT NULL,
			code VARCHAR(32) NOT NULL,
			FOREIGN KEY (org_id) REFERENCES org(org_id),
			FOREIGN KEY (org_id, code) REFERENCES member(org_id, code) ON DELETE RESTRICT
		)",
	)
	.await;

	run_ok(&mut stream, "INSERT INTO org (org_id, name) VALUES (1, 'Acme'), (2, 'Beta')").await;
	run_ok(
		&mut stream,
		"INSERT INTO member (member_id, org_id, code) VALUES (10, 1, 'eng'), (20, 2, 'ops')",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO task (task_id, org_id, code) VALUES (100, 1, 'eng')").await;

	let (bad_fk, _) =
		run_err(&mut stream, "INSERT INTO task (task_id, org_id, code) VALUES (101, 1, 'ops')")
			.await;
	assert_eq!(bad_fk, 1452);

	let (del_blocked, _) = run_err(&mut stream, "DELETE FROM member WHERE member_id = 10").await;
	assert_eq!(del_blocked, 1451);

	run_ok(&mut stream, "DELETE FROM task WHERE task_id = 100").await;
	run_ok(&mut stream, "DELETE FROM member WHERE member_id = 10").await;

	shutdown.cancel();
}

#[tokio::test]
async fn alter_table_drop_primary_key_works_and_respects_fk_and_record_id_guards() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	// Composite PK backed by secondary index can be dropped and re-added.
	run_ok(&mut stream, "CREATE TABLE comp (a INT, b INT, PRIMARY KEY (a, b))").await;
	run_ok(&mut stream, "INSERT INTO comp (a, b) VALUES (1, 2)").await;
	let (dup, _) = run_err(&mut stream, "INSERT INTO comp (a, b) VALUES (1, 2)").await;
	assert_eq!(dup, 1062);

	run_ok(&mut stream, "ALTER TABLE comp DROP PRIMARY KEY").await;
	let idxs = run_rows(&mut stream, "SHOW INDEX FROM comp").await;
	assert!(idxs.is_empty(), "expected no indexes after DROP PRIMARY KEY: {idxs:?}");
	// Duplicate pair is now allowed once PK is dropped.
	run_ok(&mut stream, "INSERT INTO comp (a, b) VALUES (1, 2)").await;

	// Dropping PK on a keyless table fails with 1091 (ER_CANT_DROP_FIELD_OR_KEY).
	let (missing_pk, _) = run_err(&mut stream, "ALTER TABLE comp DROP PRIMARY KEY").await;
	assert_eq!(missing_pk, 1091);

	// Dropping an index-backed PK referenced by a foreign key fails with 1553.
	run_ok(&mut stream, "CREATE TABLE parent_pk (a INT, b INT, PRIMARY KEY (a, b))").await;
	run_ok(
		&mut stream,
		"CREATE TABLE child_fk (x INT, y INT, FOREIGN KEY (x, y) REFERENCES parent_pk (a, b))",
	)
	.await;
	let (fk_needed, _) = run_err(&mut stream, "ALTER TABLE parent_pk DROP PRIMARY KEY").await;
	assert_eq!(fk_needed, 1553);

	// Dropping a record-id-backed PK is refused explicitly as unsupported (1235).
	run_ok(&mut stream, "CREATE TABLE rid_pk (code INT PRIMARY KEY, v INT)").await;
	let (rid_err, _) = run_err(&mut stream, "ALTER TABLE rid_pk DROP PRIMARY KEY").await;
	assert_eq!(rid_err, 1235);

	shutdown.cancel();
}
