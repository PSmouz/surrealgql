//! End-to-end MySQL 8.4 wire tests for Phase 5A.3 (Collations):
//! - Column-level `COLLATE utf8mb4_0900_ai_ci` / `utf8mb4_bin` and table-level `DEFAULT CHARSET=...
//!   COLLATE=...` enforce case/accent-insensitive equality, uniqueness (`1062`), `ORDER BY`, `GROUP
//!   BY`, `MIN`/`MAX`, and `COLLATE` expression overrides.
//! - Collated indexes accelerate lookups via `IndexScan` while `SHOW INDEX` /
//!   `INFORMATION_SCHEMA.STATISTICS` surfaces the plain column name (`Expression = NULL`), and
//!   `INFORMATION_SCHEMA.COLUMNS` & `SHOW CREATE TABLE` report the column's collation.
//! - Unsupported character sets and collations are refused loudly with errno `1235`.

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
async fn mysql_column_collations_uniqueness_overrides_and_introspection() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE users (\
		   id INT PRIMARY KEY, \
		   email VARCHAR(255) COLLATE utf8mb4_0900_ai_ci UNIQUE, \
		   code VARCHAR(32) COLLATE utf8mb4_bin\
		 )",
	)
	.await;
	run_ok(
		&mut stream,
		"INSERT INTO users (id, email, code) VALUES \
		 (1, 'Alice@Example.com', 'Abc'), \
		 (2, 'café@example.com', 'abc'), \
		 (3, 'Straße@example.com', 'XYZ')",
	)
	.await;

	// Case-insensitive and accent-insensitive UNIQUE collisions fail with errno 1062.
	let (errno, _) = run_raw(
		&mut stream,
		"INSERT INTO users (id, email, code) VALUES (4, 'ALICE@example.com', 'dup1')",
	)
	.await
	.expect_err("case variant must collide");
	assert_eq!(errno, 1062);

	let (errno, _) = run_raw(
		&mut stream,
		"INSERT INTO users (id, email, code) VALUES (5, 'CAFE@example.com', 'dup2')",
	)
	.await
	.expect_err("accent variant must collide");
	assert_eq!(errno, 1062);

	// Lookups match case/accent-insensitively and preserve stored spelling.
	let alice =
		run_ok(&mut stream, "SELECT id, email FROM users WHERE email = 'alice@EXAMPLE.COM'").await;
	assert_eq!(alice, vec![vec![Some("1".into()), Some("Alice@Example.com".into())]]);

	let cafe =
		run_ok(&mut stream, "SELECT id, email FROM users WHERE email = 'CAFE@example.com'").await;
	assert_eq!(cafe, vec![vec![Some("2".into()), Some("café@example.com".into())]]);

	let strasse =
		run_ok(&mut stream, "SELECT id, email FROM users WHERE email = 'strasse@example.com'")
			.await;
	assert_eq!(strasse, vec![vec![Some("3".into()), Some("Straße@example.com".into())]]);

	// Explicit COLLATE utf8mb4_bin overrides the column's AI/CI collation.
	let bin_miss = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE email COLLATE utf8mb4_bin = 'alice@example.com'",
	)
	.await;
	assert!(bin_miss.is_empty());
	let bin_hit = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE email COLLATE utf8mb4_bin = 'Alice@Example.com'",
	)
	.await;
	assert_eq!(bin_hit, vec![vec![Some("1".into())]]);

	// Binary column matches exact case unless overridden by COLLATE utf8mb4_0900_ai_ci.
	let bin_col = run_ok(&mut stream, "SELECT id FROM users WHERE code = 'abc'").await;
	assert_eq!(bin_col, vec![vec![Some("2".into())]]);
	let override_ci = run_ok(
		&mut stream,
		"SELECT id FROM users WHERE code COLLATE utf8mb4_0900_ai_ci = 'abc' ORDER BY id",
	)
	.await;
	assert_eq!(override_ci, vec![vec![Some("1".into())], vec![Some("2".into())]]);

	// ORDER BY and MIN/MAX preserve original spelling in collated order.
	let extremes = run_ok(&mut stream, "SELECT MIN(email), MAX(email) FROM users").await;
	assert_eq!(
		extremes,
		vec![vec![Some("Alice@Example.com".into()), Some("Straße@example.com".into())]]
	);

	// GROUP BY on a collated column groups case variants together.
	run_ok(
		&mut stream,
		"CREATE TABLE labels (id INT PRIMARY KEY, name VARCHAR(64) COLLATE utf8mb4_0900_ai_ci)",
	)
	.await;
	run_ok(
		&mut stream,
		"INSERT INTO labels (id, name) VALUES (1, 'Café'), (2, 'CAFE'), (3, 'Tea')",
	)
	.await;
	let grouped =
		run_ok(&mut stream, "SELECT COUNT(*) AS c FROM labels GROUP BY name ORDER BY c DESC").await;
	assert_eq!(grouped, vec![vec![Some("2".into())], vec![Some("1".into())]]);

	// SHOW INDEX surfaces `email` as a normal column index with Expression = NULL.
	let show_idx = run_ok(&mut stream, "SHOW INDEX FROM users").await;
	let email_idx = show_idx
		.iter()
		.find(|r| r.get(4).and_then(|c| c.as_deref()) == Some("email"))
		.expect("email index row");
	assert_eq!(email_idx.get(14).and_then(|c| c.as_deref()), None);

	// INFORMATION_SCHEMA.STATISTICS exposes `email` transparently with EXPRESSION = NULL.
	let stats = run_ok(
		&mut stream,
		"SELECT COLUMN_NAME, EXPRESSION FROM INFORMATION_SCHEMA.STATISTICS \
		 WHERE TABLE_NAME = 'users' AND COLUMN_NAME = 'email'",
	)
	.await;
	assert_eq!(stats, vec![vec![Some("email".into()), None]]);

	// SHOW FULL COLUMNS reports each column's declared collation and `UNI` key flag.
	let full_cols = run_ok(&mut stream, "SHOW FULL COLUMNS FROM users").await;
	let email_col = full_cols
		.iter()
		.find(|r| r.first().and_then(|c| c.as_deref()) == Some("email"))
		.expect("email column");
	assert_eq!(email_col.get(2).and_then(|c| c.as_deref()), Some("utf8mb4_0900_ai_ci"));
	assert_eq!(email_col.get(4).and_then(|c| c.as_deref()), Some("UNI"));
	let code_col = full_cols
		.iter()
		.find(|r| r.first().and_then(|c| c.as_deref()) == Some("code"))
		.expect("code column");
	assert_eq!(code_col.get(2).and_then(|c| c.as_deref()), Some("utf8mb4_bin"));

	// INFORMATION_SCHEMA.COLUMNS reports each column's collation.
	let info_cols = run_ok(
		&mut stream,
		"SELECT COLUMN_NAME, COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS \
		 WHERE TABLE_NAME = 'users' AND COLUMN_NAME IN ('code', 'email') \
		 ORDER BY COLUMN_NAME",
	)
	.await;
	assert_eq!(
		info_cols,
		vec![
			vec![Some("code".into()), Some("utf8mb4_bin".into())],
			vec![Some("email".into()), Some("utf8mb4_0900_ai_ci".into())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_table_default_collation_indexed_lookup_and_refusals() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE notes (id INT PRIMARY KEY, title VARCHAR(100), n INT) \
		 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
	)
	.await;
	run_ok(&mut stream, "CREATE INDEX idx_title ON notes (title)").await;
	run_ok(
		&mut stream,
		"INSERT INTO notes (id, title, n) VALUES (1, 'Résumé', 1), (2, 'apple', 2)",
	)
	.await;

	let hit = run_ok(&mut stream, "SELECT id, title FROM notes WHERE title = 'RESUME'").await;
	assert_eq!(hit, vec![vec![Some("1".into()), Some("Résumé".into())]]);

	let explain = run_ok(&mut stream, "EXPLAIN SELECT id FROM notes WHERE title = 'RESUME'").await;
	let explain_flat: String =
		explain.into_iter().flatten().flatten().collect::<Vec<_>>().join(" ");
	assert!(
		explain_flat.contains("idx_title") || explain_flat.contains("ref"),
		"expected index use in MySQL EXPLAIN, got: {explain_flat}"
	);

	let create_ddl = run_ok(&mut stream, "SHOW CREATE TABLE notes").await;
	let ddl_text = create_ddl[0][1].as_deref().expect("CREATE TABLE DDL");
	assert!(
		ddl_text.contains("COLLATE utf8mb4_unicode_ci"),
		"expected column collation in SHOW CREATE TABLE, got:\n{ddl_text}"
	);

	// Unsupported collations and charsets fail loudly with ER_NOT_SUPPORTED_YET (1235).
	let (errno, _) =
		run_raw(&mut stream, "CREATE TABLE bad1 (x VARCHAR(10) COLLATE utf8mb4_swedish_ci)")
			.await
			.expect_err("unsupported collation must fail");
	assert_eq!(errno, 1235);

	let (errno, _) =
		run_raw(&mut stream, "CREATE TABLE bad2 (x VARCHAR(10) CHARACTER SET shift_jis)")
			.await
			.expect_err("unsupported charset must fail");
	assert_eq!(errno, 1235);

	shutdown.cancel();
}

/// A table's `DEFAULT CHARSET` with no `COLLATE` gives its string columns the charset's default
/// collation, as a column's `CHARACTER SET` does, and a column `ADD COLUMN` adds takes the table's
/// default; `INFORMATION_SCHEMA.COLUMNS` reports `utf8mb4_bin` for a column that has none.
#[tokio::test]
async fn mysql_table_default_collation_reaches_every_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE c3 (id INT PRIMARY KEY, name VARCHAR(20)) \
		 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
	)
	.await;
	run_ok(&mut stream, "ALTER TABLE c3 ADD COLUMN extra VARCHAR(20)").await;
	run_ok(&mut stream, "INSERT INTO c3 VALUES (1, 'Alice', 'Bob')").await;
	assert_eq!(
		run_ok(&mut stream, "SELECT id FROM c3 WHERE name = 'alice'").await,
		vec![vec![Some("1".into())]]
	);
	assert_eq!(
		run_ok(&mut stream, "SELECT id FROM c3 WHERE extra = 'bob'").await,
		vec![vec![Some("1".into())]]
	);

	for table in ["c5", "c6"] {
		let column = if table == "c5" {
			"name VARCHAR(20) UNIQUE) DEFAULT CHARSET=utf8mb4"
		} else {
			"name VARCHAR(20) CHARACTER SET utf8mb4 UNIQUE)"
		};
		run_ok(&mut stream, &format!("CREATE TABLE {table} (id INT PRIMARY KEY, {column}")).await;
		run_ok(&mut stream, &format!("INSERT INTO {table} VALUES (1, 'a@x')")).await;
		let (errno, msg) = run_raw(&mut stream, &format!("INSERT INTO {table} VALUES (2, 'A@X')"))
			.await
			.expect_err("a case variant of a unique value must be refused");
		assert_eq!(errno, 1062, "{table}: {msg}");
	}

	run_ok(&mut stream, "CREATE TABLE c7 (id INT PRIMARY KEY, name VARCHAR(20))").await;
	assert_eq!(
		run_ok(
			&mut stream,
			"SELECT table_name, column_name, collation_name FROM information_schema.columns \
			 WHERE table_name IN ('c3', 'c7') AND column_name <> 'id' \
			 ORDER BY table_name, ordinal_position"
		)
		.await,
		vec![
			vec![Some("c3".into()), Some("name".into()), Some("utf8mb4_0900_ai_ci".into())],
			vec![Some("c3".into()), Some("extra".into()), Some("utf8mb4_0900_ai_ci".into())],
			vec![Some("c7".into()), Some("name".into()), Some("utf8mb4_bin".into())],
		]
	);

	shutdown.cancel();
}

/// Each request on its own, as a client sends them: a collated column deduplicates by its
/// collation in `DISTINCT` and `COUNT(DISTINCT)`, `ON DUPLICATE KEY UPDATE` finds the row a
/// collated unique column conflicts with, and a `BOOLEAN` column compares equal to `1` and `0`.
#[tokio::test]
async fn mysql_collation_and_boolean_comparisons_across_requests() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE cn (id INT PRIMARY KEY, name VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO cn VALUES (1, 'Alice'), (2, 'alice'), (3, 'Bob'), (4, NULL)")
		.await;
	assert_eq!(run_ok(&mut stream, "SELECT DISTINCT name FROM cn ORDER BY name").await.len(), 3);
	assert_eq!(
		run_ok(&mut stream, "SELECT COUNT(DISTINCT name) FROM cn").await,
		vec![vec![Some("2".into())]]
	);

	run_ok(
		&mut stream,
		"CREATE TABLE u7 (id INT PRIMARY KEY, email VARCHAR(50) COLLATE utf8mb4_0900_ai_ci \
		 UNIQUE, cnt INT)",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO u7 VALUES (1, 'a@x', 1)").await;
	run_ok(
		&mut stream,
		"INSERT INTO u7 (id, email, cnt) VALUES (50, 'A@X', 5) \
		 ON DUPLICATE KEY UPDATE cnt = cnt + VALUES(cnt)",
	)
	.await;
	assert_eq!(
		run_ok(&mut stream, "SELECT id, email, cnt FROM u7").await,
		vec![vec![Some("1".into()), Some("a@x".into()), Some("6".into())]]
	);

	run_ok(&mut stream, "CREATE TABLE fl (id INT PRIMARY KEY, active BOOLEAN, t TINYINT(1))").await;
	run_ok(&mut stream, "INSERT INTO fl VALUES (1, TRUE, 1), (2, FALSE, 0), (3, NULL, NULL)").await;
	let ids = |rows: Vec<Vec<Option<String>>>| {
		rows.into_iter().map(|row| row[0].clone().unwrap_or_default()).collect::<Vec<_>>()
	};
	for (sql, expected) in [
		("SELECT id FROM fl WHERE t IN (TRUE, FALSE) ORDER BY id", vec!["1", "2"]),
		("SELECT id FROM fl WHERE active = 1 ORDER BY id", vec!["1"]),
		("SELECT id FROM fl WHERE active = 0 ORDER BY id", vec!["2"]),
		("SELECT id FROM fl WHERE active <> 0 ORDER BY id", vec!["1"]),
		("SELECT id FROM fl WHERE active IN (1) ORDER BY id", vec!["1"]),
	] {
		assert_eq!(ids(run_ok(&mut stream, sql).await), expected, "{sql}");
	}

	shutdown.cancel();
}
