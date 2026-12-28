//! End-to-end MySQL 8.4 wire tests for Phase 5A.5 (Table Rename):
//! - `ALTER TABLE old RENAME [TO | AS] new` and multi-pair atomic `RENAME TABLE blue TO swap_tmp,
//!   green TO blue, swap_tmp TO green` preserve rows, primary keys, collations, unique indexes, and
//!   `CHECK` constraints.
//! - Incoming foreign keys (`ON DELETE CASCADE` and existence checks) are rewired atomically.
//! - Renaming onto an existing table returns errno `1050` (`ER_TABLE_EXISTS_ERROR`), and renaming a
//!   table depended on by a view is refused loudly.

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
async fn mysql_alter_rename_and_atomic_three_way_swap() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE blue ( \
		     id INT PRIMARY KEY, \
		     name VARCHAR(64) COLLATE utf8mb4_0900_ai_ci UNIQUE, \
		     age INT CHECK (age >= 0) \
		 )",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE green ( \
		     id INT PRIMARY KEY, \
		     name VARCHAR(64) COLLATE utf8mb4_0900_ai_ci UNIQUE, \
		     age INT CHECK (age >= 0) \
		 )",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO blue (id, name, age) VALUES (1, 'Café', 10)").await;
	run_ok(&mut stream, "INSERT INTO green (id, name, age) VALUES (2, 'Tea', 20)").await;

	// Atomic 3-way blue/green swap in one RENAME TABLE statement.
	run_ok(&mut stream, "RENAME TABLE blue TO swap_tmp, green TO blue, swap_tmp TO green").await;

	let blue_rows = run_ok(&mut stream, "SELECT id, name, age FROM blue").await;
	assert_eq!(blue_rows, vec![vec![Some("2".into()), Some("Tea".into()), Some("20".into())]]);
	let green_rows = run_ok(&mut stream, "SELECT id, name, age FROM green").await;
	assert_eq!(green_rows, vec![vec![Some("1".into()), Some("Café".into()), Some("10".into())]]);
	assert!(run_raw(&mut stream, "SELECT * FROM swap_tmp").await.is_err());

	// Collation equality, UNIQUE (1062), and CHECK constraints survive the swap.
	let ci_hit = run_ok(&mut stream, "SELECT id FROM green WHERE name = 'CAFE'").await;
	assert_eq!(ci_hit, vec![vec![Some("1".into())]]);
	let dup = run_raw(&mut stream, "INSERT INTO green (id, name, age) VALUES (3, 'cafe', 5)").await;
	assert_eq!(dup.as_ref().err().map(|(c, _)| *c), Some(1062), "{dup:?}");
	let bad_check =
		run_raw(&mut stream, "INSERT INTO blue (id, name, age) VALUES (4, 'Matcha', -1)").await;
	assert!(bad_check.is_err(), "CHECK constraint must still enforce after swap");

	// ALTER TABLE ... RENAME TO and RENAME AS work identically.
	run_ok(&mut stream, "ALTER TABLE blue RENAME TO navy").await;
	run_ok(&mut stream, "ALTER TABLE navy RENAME AS ocean").await;
	let ocean_rows = run_ok(&mut stream, "SELECT id, name FROM ocean").await;
	assert_eq!(ocean_rows, vec![vec![Some("2".into()), Some("Tea".into())]]);

	// SHOW INDEX and SHOW FULL COLUMNS reflect the renamed table cleanly.
	let idx = run_ok(&mut stream, "SHOW INDEX FROM ocean").await;
	assert!(idx.iter().any(|r| r.get(2).and_then(|c| c.as_deref()) == Some("PRIMARY")));
	let cols = run_ok(&mut stream, "SHOW FULL COLUMNS FROM ocean").await;
	let name_col = cols
		.iter()
		.find(|r| r.first().and_then(|c| c.as_deref()) == Some("name"))
		.expect("name col");
	assert_eq!(name_col.get(2).and_then(|c| c.as_deref()), Some("utf8mb4_0900_ai_ci"));

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_rename_table_rewires_fks_and_refuses_conflicts_or_views() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run_ok(&mut stream, "CREATE TABLE parent (id INT PRIMARY KEY, title VARCHAR(64))").await;
	run_ok(
		&mut stream,
		"CREATE TABLE child ( \
		     id INT PRIMARY KEY, \
		     parent_id INT, \
		     FOREIGN KEY (parent_id) REFERENCES parent(id) ON DELETE CASCADE \
		 )",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO parent (id, title) VALUES (1, 'One'), (2, 'Two')").await;
	run_ok(&mut stream, "INSERT INTO child (id, parent_id) VALUES (10, 1), (11, 2)").await;

	run_ok(&mut stream, "RENAME TABLE parent TO parents").await;

	let joined = run_ok(
		&mut stream,
		"SELECT c.id, p.title FROM child c JOIN parents p ON c.parent_id = p.id ORDER BY c.id",
	)
	.await;
	assert_eq!(
		joined,
		vec![
			vec![Some("10".into()), Some("One".into())],
			vec![Some("11".into()), Some("Two".into())],
		]
	);

	// FK enforcement rejects nonexistent parent on renamed table.
	let bad_fk = run_raw(&mut stream, "INSERT INTO child (id, parent_id) VALUES (12, 999)").await;
	assert_eq!(bad_fk.as_ref().err().map(|(c, _)| *c), Some(1452), "{bad_fk:?}");

	// ON DELETE CASCADE still cascades when deleting from `parents`.
	run_ok(&mut stream, "DELETE FROM parents WHERE id = 1").await;
	let remaining = run_ok(&mut stream, "SELECT id FROM child ORDER BY id").await;
	assert_eq!(remaining, vec![vec![Some("11".into())]]);

	// Target already exists fails loudly (1050).
	let exists = run_raw(&mut stream, "RENAME TABLE parents TO child").await;
	assert_eq!(exists.as_ref().err().map(|(c, _)| *c), Some(1050), "{exists:?}");

	// Dependent view blocks table rename.
	run_ok(&mut stream, "CREATE VIEW v_parents AS SELECT id, title FROM parents").await;
	let view_blocked = run_raw(&mut stream, "RENAME TABLE parents TO parents_v2").await;
	assert!(view_blocked.is_err(), "view-dependent table rename must be refused");

	shutdown.cancel();
}
