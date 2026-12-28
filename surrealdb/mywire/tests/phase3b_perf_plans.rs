//! PR-gated MySQL wire tests for Phase 3B (`#7655` SQL performance parity):
//! - Prepared parameterised PK lookups (`WHERE session_id = ?`) and compound prefix + range queries
//!   (`WHERE website_id = ? AND created_at >= ? AND created_at <= ?`) reuse compiled VM plans
//!   cleanly across executions, including inverted ranges and NULL parameters.
//! - Bulk multi-row `INSERT` with secondary B-tree indexes maintains all indexes accurately via the
//!   direct plain-field extraction & cached index-shapes fast path.
//! - Joins using compound leading-column indexes return accurate rows.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use surrealdb_mywire::msg::{ColumnDefinition41, StmtPrepareOk};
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

fn push_lenenc_str(buf: &mut Vec<u8>, s: &str) {
	let bytes = s.as_bytes();
	assert!(bytes.len() < 251);
	buf.push(bytes.len() as u8);
	buf.extend_from_slice(bytes);
}

async fn run_text_query(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	if first[0] == 0x00 {
		return Vec::new();
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		panic!("query `{sql}` failed with {code}: {msg}");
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
			panic!("query `{sql}` failed while streaming rows ({code}): {msg}");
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
	rows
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

#[derive(Clone, Copy)]
enum Param<'a> {
	Null,
	Int(i32),
	Str(&'a str),
}

async fn execute_prepared_strings_or_i64(
	stream: &mut TcpStream,
	stmt_id: u32,
	params: &[Param<'_>],
) -> Vec<Vec<Option<String>>> {
	let mut payload = vec![COM_STMT_EXECUTE];
	payload.extend_from_slice(&stmt_id.to_le_bytes());
	payload.push(CURSOR_TYPE_NO_CURSOR);
	payload.extend_from_slice(&1u32.to_le_bytes());
	if !params.is_empty() {
		let bitmap_len = params.len().div_ceil(8);
		let mut bitmap = vec![0u8; bitmap_len];
		for (i, p) in params.iter().enumerate() {
			if matches!(p, Param::Null) {
				bitmap[i / 8] |= 1 << (i % 8);
			}
		}
		payload.extend_from_slice(&bitmap);
		payload.push(1); // new_params_bound_flag
		for p in params {
			match p {
				Param::Null => payload.extend_from_slice(&[MYSQL_TYPE_NULL, 0]),
				Param::Int(_) => payload.extend_from_slice(&[MYSQL_TYPE_LONG, 0]),
				Param::Str(_) => payload.extend_from_slice(&[MYSQL_TYPE_VAR_STRING, 0]),
			}
		}
		for p in params {
			match p {
				Param::Null => {}
				Param::Int(n) => payload.extend_from_slice(&n.to_le_bytes()),
				Param::Str(s) => push_lenenc_str(&mut payload, s),
			}
		}
	}
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	if first[0] == 0x00 {
		return Vec::new();
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		panic!("stmt {stmt_id} execute failed with {code}: {msg}");
	}
	let mut pos = 0;
	let col_count = read_lenenc(&first, &mut pos);
	let mut col_types = Vec::with_capacity(col_count);
	for _ in 0..col_count {
		let col_pkt = read_packet(stream).await;
		let col_def = ColumnDefinition41::deserialize(&col_pkt).expect("col def");
		col_types.push(col_def.column_type);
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
			panic!("stmt {stmt_id} row error {code}: {msg}");
		}
		assert_eq!(pkt[0], 0x00, "binary row header");
		let bitmap_len = (col_count + 7 + 2) / 8;
		let bitmap = &pkt[1..1 + bitmap_len];
		let mut p = 1 + bitmap_len;
		let mut row = Vec::with_capacity(col_count);
		for (i, &col_type) in col_types.iter().enumerate() {
			let bit = i + 2;
			if (bitmap[bit / 8] & (1 << (bit % 8))) != 0 {
				row.push(None);
				continue;
			}
			let val = match col_type {
				MYSQL_TYPE_LONGLONG => {
					let n = i64::from_le_bytes(pkt[p..p + 8].try_into().expect("i64"));
					p += 8;
					n.to_string()
				}
				MYSQL_TYPE_LONG => {
					let n = i32::from_le_bytes(pkt[p..p + 4].try_into().expect("i32"));
					p += 4;
					n.to_string()
				}
				_ => {
					let len = read_lenenc(&pkt, &mut p);
					let s = String::from_utf8_lossy(&pkt[p..p + len]).into_owned();
					p += len;
					s
				}
			};
			row.push(Some(val));
		}
		rows.push(row);
	}
	rows
}

#[tokio::test]
async fn mysql_prepared_pk_compound_index_and_bulk_insert_plans() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_text_query(
		&mut stream,
		"CREATE TABLE website (
			website_id INT PRIMARY KEY,
			domain VARCHAR(100) NOT NULL
		)",
	)
	.await;
	run_text_query(
		&mut stream,
		"CREATE TABLE website_event (
			event_id INT PRIMARY KEY,
			website_id INT NOT NULL,
			seq INT NOT NULL,
			url_path VARCHAR(100) NOT NULL,
			INDEX idx_site_seq (website_id, seq),
			INDEX idx_seq (seq),
			FOREIGN KEY (website_id) REFERENCES website(website_id)
		)",
	)
	.await;

	run_text_query(
		&mut stream,
		"INSERT INTO website (website_id, domain) VALUES (1, 'alpha.test'), (2, 'beta.test')",
	)
	.await;
	run_text_query(
		&mut stream,
		"INSERT INTO website_event (event_id, website_id, seq, url_path) VALUES \
		 (10, 1, 100, '/a'), \
		 (11, 1, 200, '/b'), \
		 (12, 1, 300, '/c'), \
		 (20, 2, 150, '/x'), \
		 (21, 2, 250, '/y')",
	)
	.await;

	// 1. Prepared PK lookup reused with different integer params + NULL.
	let pk_stmt = prepare(&mut stream, "SELECT domain FROM website WHERE website_id = ?").await;
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, pk_stmt, &[Param::Int(1)]).await,
		vec![vec![Some("alpha.test".to_owned())]]
	);
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, pk_stmt, &[Param::Int(2)]).await,
		vec![vec![Some("beta.test".to_owned())]]
	);
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, pk_stmt, &[Param::Null]).await,
		Vec::<Vec<Option<String>>>::new()
	);

	// 1b. Prepared VARCHAR PK lookup exercises string parameter binding across repeated runs.
	run_text_query(
		&mut stream,
		"CREATE TABLE sessions (session_id VARCHAR(36) PRIMARY KEY, browser VARCHAR(50) NOT NULL)",
	)
	.await;
	run_text_query(
		&mut stream,
		"INSERT INTO sessions (session_id, browser) VALUES ('s-1', 'firefox'), ('s-2', 'chrome')",
	)
	.await;
	let str_pk_stmt =
		prepare(&mut stream, "SELECT browser FROM sessions WHERE session_id = ?").await;
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, str_pk_stmt, &[Param::Str("s-1")]).await,
		vec![vec![Some("firefox".to_owned())]]
	);
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, str_pk_stmt, &[Param::Str("s-2")]).await,
		vec![vec![Some("chrome".to_owned())]]
	);

	// 2. Prepared compound prefix + range lookup reused with different params, inverted range,
	//    NULL.
	let comp_stmt = prepare(
		&mut stream,
		"SELECT COUNT(*) FROM website_event WHERE website_id = ? AND seq >= ? AND seq <= ?",
	)
	.await;
	assert_eq!(
		execute_prepared_strings_or_i64(
			&mut stream,
			comp_stmt,
			&[Param::Int(1), Param::Int(100), Param::Int(250)],
		)
		.await,
		vec![vec![Some("2".to_owned())]]
	);
	assert_eq!(
		execute_prepared_strings_or_i64(
			&mut stream,
			comp_stmt,
			&[Param::Int(2), Param::Int(100), Param::Int(300)],
		)
		.await,
		vec![vec![Some("2".to_owned())]]
	);
	// Inverted range -> 0 rows
	assert_eq!(
		execute_prepared_strings_or_i64(
			&mut stream,
			comp_stmt,
			&[Param::Int(1), Param::Int(500), Param::Int(100)],
		)
		.await,
		vec![vec![Some("0".to_owned())]]
	);
	// NULL bound -> 0 rows
	assert_eq!(
		execute_prepared_strings_or_i64(
			&mut stream,
			comp_stmt,
			&[Param::Int(1), Param::Null, Param::Int(300)],
		)
		.await,
		vec![vec![Some("0".to_owned())]]
	);

	// 3. Prepared single-column range query (`WHERE seq > ?`).
	let range_stmt =
		prepare(&mut stream, "SELECT url_path FROM website_event WHERE seq > ? ORDER BY url_path")
			.await;
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, range_stmt, &[Param::Int(200)]).await,
		vec![vec![Some("/c".to_owned())], vec![Some("/y".to_owned())]]
	);
	assert_eq!(
		execute_prepared_strings_or_i64(&mut stream, range_stmt, &[Param::Int(260)]).await,
		vec![vec![Some("/c".to_owned())]]
	);

	// 4. Join over compound index leading column `(website_id, seq)`.
	let joined = run_text_query(
		&mut stream,
		"SELECT w.domain, e.url_path \
		 FROM website w JOIN website_event e ON w.website_id = e.website_id \
		 ORDER BY w.domain, e.url_path",
	)
	.await;
	assert_eq!(
		joined,
		vec![
			vec![Some("alpha.test".to_owned()), Some("/a".to_owned())],
			vec![Some("alpha.test".to_owned()), Some("/b".to_owned())],
			vec![Some("alpha.test".to_owned()), Some("/c".to_owned())],
			vec![Some("beta.test".to_owned()), Some("/x".to_owned())],
			vec![Some("beta.test".to_owned()), Some("/y".to_owned())],
		]
	);

	// 5. Join probing right side by primary key (`website.website_id` -> `id`) uses O(1)
	// RecordIdLookup and returns exact rows.
	let pk_joined = run_text_query(
		&mut stream,
		"SELECT e.url_path, w.domain \
		 FROM website_event e JOIN website w ON e.website_id = w.website_id \
		 ORDER BY e.url_path",
	)
	.await;
	assert_eq!(
		pk_joined,
		vec![
			vec![Some("/a".to_owned()), Some("alpha.test".to_owned())],
			vec![Some("/b".to_owned()), Some("alpha.test".to_owned())],
			vec![Some("/c".to_owned()), Some("alpha.test".to_owned())],
			vec![Some("/x".to_owned()), Some("beta.test".to_owned())],
			vec![Some("/y".to_owned()), Some("beta.test".to_owned())],
		]
	);

	// 6. Whole-table COUNT(*) uses CountScan and returns exact count.
	assert_eq!(
		run_text_query(&mut stream, "SELECT COUNT(*) FROM website_event").await,
		vec![vec![Some("5".to_owned())]]
	);

	shutdown.cancel();
}
