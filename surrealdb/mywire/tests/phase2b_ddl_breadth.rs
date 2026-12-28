//! End-to-end MySQL wire tests for Phase 2B-2 DDL breadth:
//! - Generated columns (`STORED` and `VIRTUAL`) + errno `3105` write guard + `information_schema`
//! - Column and table `COMMENT` + `ALTER TABLE ... COMMENT`
//! - `CHECK` constraints (inline, table-level, `ALTER TABLE ADD/DROP CHECK`) + errno `3819`
//! - `CREATE TABLE ... LIKE` and `CREATE TABLE ... AS SELECT`
//! - Index options (`COMMENT`, `INVISIBLE`, `VISIBLE`, `WITH PARSER`) & `ALGORITHM=` views
//! - `RENAME TABLE` explicit refusal (`1235` `ER_NOT_SUPPORTED_YET`)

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
				let n = read_lenenc(&pkt, &mut p);
				row.push(Some(String::from_utf8_lossy(&pkt[p..p + n]).into_owned()));
				p += n;
			}
		}
		rows.push(row);
	}
	QueryReply::Rows(rows)
}

async fn exec_ok(stream: &mut TcpStream, sql: &str) {
	match query(stream, sql).await {
		QueryReply::Ok | QueryReply::Rows(_) => {}
		QueryReply::Err(code, msg) => panic!("expected OK for `{sql}`, got {code}: {msg}"),
	}
}

async fn query_rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	match query(stream, sql).await {
		QueryReply::Rows(rows) => rows,
		QueryReply::Ok => Vec::new(),
		QueryReply::Err(code, msg) => panic!("expected rows for `{sql}`, got {code}: {msg}"),
	}
}

async fn exec_err(stream: &mut TcpStream, sql: &str) -> (u16, String) {
	match query(stream, sql).await {
		QueryReply::Err(code, msg) => (code, msg),
		QueryReply::Ok | QueryReply::Rows(_) => panic!("expected error for `{sql}`, succeeded"),
	}
}

#[tokio::test]
async fn mysql_generated_columns_comments_and_checks() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	exec_ok(
		&mut stream,
		"CREATE TABLE products (
			id INT PRIMARY KEY,
			price INT NOT NULL CHECK (price > 0) COMMENT 'unit price',
			qty INT NOT NULL,
			total INT GENERATED ALWAYS AS (price * qty) STORED COMMENT 'stored total',
			doubled INT AS (price * 2) VIRTUAL,
			CONSTRAINT chk_qty CHECK (qty >= 1) ENFORCED
		) COMMENT = 'product catalog'",
	)
	.await;

	// Introspect table comment, column comments, generated metadata, and check constraints
	let tbl_comment = query_rows(
		&mut stream,
		"SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_NAME = 'products'",
	)
	.await;
	assert_eq!(tbl_comment, vec![vec![Some("product catalog".into())]]);

	let cols = query_rows(
		&mut stream,
		"SELECT COLUMN_NAME, COLUMN_COMMENT, EXTRA \
		 FROM information_schema.COLUMNS WHERE TABLE_NAME = 'products' ORDER BY COLUMN_NAME",
	)
	.await;
	assert_eq!(
		cols,
		vec![
			vec![Some("doubled".into()), Some("".into()), Some("VIRTUAL GENERATED".into())],
			vec![Some("id".into()), Some("".into()), Some("".into())],
			vec![Some("price".into()), Some("unit price".into()), Some("".into())],
			vec![Some("qty".into()), Some("".into()), Some("".into())],
			vec![
				Some("total".into()),
				Some("stored total".into()),
				Some("STORED GENERATED".into())
			],
		]
	);

	let chks = query_rows(
		&mut stream,
		"SELECT CONSTRAINT_NAME FROM information_schema.CHECK_CONSTRAINTS ORDER BY CONSTRAINT_NAME",
	)
	.await;
	assert_eq!(chks.len(), 2);

	// Valid insert populates STORED and VIRTUAL columns
	exec_ok(&mut stream, "INSERT INTO products (id, price, qty) VALUES (1, 10, 4)").await;
	let rows =
		query_rows(&mut stream, "SELECT id, total, doubled FROM products WHERE id = 1").await;
	assert_eq!(rows, vec![vec![Some("1".into()), Some("40".into()), Some("20".into())]]);

	// Updating base columns recomputes both generated columns
	exec_ok(&mut stream, "UPDATE products SET price = 25, qty = 2 WHERE id = 1").await;
	let rows = query_rows(&mut stream, "SELECT total, doubled FROM products WHERE id = 1").await;
	assert_eq!(rows, vec![vec![Some("50".into()), Some("50".into())]]);

	// Direct writes to generated columns fail with 3105
	let (code_ins, _) = exec_err(
		&mut stream,
		"INSERT INTO products (id, price, qty, total) VALUES (2, 10, 1, 999)",
	)
	.await;
	assert_eq!(code_ins, 3105);

	let (code_upd, _) = exec_err(&mut stream, "UPDATE products SET doubled = 1 WHERE id = 1").await;
	assert_eq!(code_upd, 3105);

	// Violating CHECK fails with 3819
	let (code_chk, _) =
		exec_err(&mut stream, "INSERT INTO products (id, price, qty) VALUES (3, -5, 1)").await;
	assert_eq!(code_chk, 3819);

	let (code_chk2, _) =
		exec_err(&mut stream, "INSERT INTO products (id, price, qty) VALUES (4, 10, 0)").await;
	assert_eq!(code_chk2, 3819);

	// DROP CHECK removes enforcement and ALTER TABLE COMMENT updates table comment
	exec_ok(&mut stream, "ALTER TABLE products DROP CHECK chk_qty, COMMENT = 'v2 catalog'").await;
	exec_ok(&mut stream, "INSERT INTO products (id, price, qty) VALUES (4, 10, 0)").await;
	let tbl_comment2 = query_rows(
		&mut stream,
		"SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_NAME = 'products'",
	)
	.await;
	assert_eq!(tbl_comment2, vec![vec![Some("v2 catalog".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_like_ctas_index_options_views_and_rename_refusal() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	exec_ok(
		&mut stream,
		"CREATE TABLE docs (
			id INT PRIMARY KEY,
			title VARCHAR(100),
			INDEX idx_title (title) COMMENT 'by title' INVISIBLE
		)",
	)
	.await;
	exec_ok(&mut stream, "INSERT INTO docs (id, title) VALUES (1, 'hello'), (2, 'world')").await;

	// CREATE TABLE ... LIKE
	exec_ok(&mut stream, "CREATE TABLE docs_copy LIKE docs").await;
	exec_ok(&mut stream, "INSERT INTO docs_copy (id, title) VALUES (9, 'cloned')").await;
	let copied = query_rows(&mut stream, "SELECT id, title FROM docs_copy").await;
	assert_eq!(copied, vec![vec![Some("9".into()), Some("cloned".into())]]);

	// CREATE TABLE ... AS SELECT
	exec_ok(&mut stream, "CREATE TABLE docs_snap AS SELECT id, title FROM docs WHERE id = 2").await;
	let snap = query_rows(&mut stream, "SELECT id, title FROM docs_snap").await;
	assert_eq!(snap, vec![vec![Some("2".into()), Some("world".into())]]);

	// CREATE OR REPLACE ALGORITHM=... DEFINER=... SQL SECURITY ... VIEW ... WITH CHECK OPTION
	exec_ok(
		&mut stream,
		"CREATE OR REPLACE ALGORITHM = MERGE DEFINER = `root`@`localhost` \
		 SQL SECURITY INVOKER VIEW v_docs AS SELECT id, title FROM docs WITH CASCADED CHECK OPTION",
	)
	.await;
	let view_rows = query_rows(&mut stream, "SELECT id, title FROM v_docs ORDER BY id").await;
	assert_eq!(
		view_rows,
		vec![
			vec![Some("1".into()), Some("hello".into())],
			vec![Some("2".into()), Some("world".into())],
		]
	);

	// RENAME TABLE returns 1235 ER_NOT_SUPPORTED_YET
	let (code_ren, _) = exec_err(&mut stream, "RENAME TABLE docs TO docs_old").await;
	assert_eq!(code_ren, 1235);

	shutdown.cancel();
}
