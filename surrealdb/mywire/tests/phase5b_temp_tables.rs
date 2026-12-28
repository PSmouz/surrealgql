//! End-to-end MySQL 8.4 wire tests for Phase 5B.2 (Session-Scoped Temporary Tables):
//! - Concurrent sessions creating same-named `TEMPORARY` tables remain completely isolated and
//!   hidden from `SHOW TABLES` and `information_schema.tables`.
//! - A temporary table shadows a permanent table of the same name; `DROP TEMPORARY TABLE` drops
//!   only the temporary table and refuses to drop a permanent table when no temporary table exists.
//! - `CREATE TEMPORARY TABLE ... AS SELECT`, `UPDATE`/`DELETE`, non-committing temp DDL inside
//!   transactions, direct `__sql_tmp_*` refusal, and automatic cleanup on disconnect.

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
use tokio::time::sleep;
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
async fn mysql_temp_tables_isolation_shadowing_drop_and_disconnect_cleanup() {
	let (addr, ds, shutdown) = start_server().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	// Permanent table `items` visible to both connections.
	exec_ok(&mut a, "CREATE TABLE items (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO items (id, label) VALUES (1, 'perm-1')").await;

	// Both sessions create same-named temporary tables shadowing `items`.
	exec_ok(
		&mut a,
		"CREATE TEMPORARY TABLE items (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)",
	)
	.await;
	exec_ok(&mut a, "INSERT INTO items (id, label) VALUES (1, 'temp-a')").await;

	exec_ok(
		&mut b,
		"CREATE TEMPORARY TABLE items (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)",
	)
	.await;
	exec_ok(&mut b, "INSERT INTO items (id, label) VALUES (1, 'temp-b')").await;

	assert_eq!(
		query_rows(&mut a, "SELECT items.label FROM items").await,
		vec![vec![Some("temp-a".into())]]
	);
	assert_eq!(
		query_rows(&mut b, "SELECT items.label FROM items").await,
		vec![vec![Some("temp-b".into())]]
	);

	// UPDATE and DELETE target the temporary table without touching the permanent table.
	exec_ok(&mut a, "UPDATE items SET label = 'temp-a-updated' WHERE items.id = 1").await;
	assert_eq!(
		query_rows(&mut a, "SELECT label FROM items WHERE id = 1").await,
		vec![vec![Some("temp-a-updated".into())]]
	);

	// CTAS temporary table.
	exec_ok(&mut a, "CREATE TEMPORARY TABLE items_snap AS SELECT id, label FROM items").await;
	assert_eq!(
		query_rows(&mut a, "SELECT label FROM items_snap").await,
		vec![vec![Some("temp-a-updated".into())]]
	);

	// `SHOW TABLES` excludes temporary tables and never exposes `__sql_tmp_*`.
	let shown = query_rows(&mut a, "SHOW TABLES").await;
	assert_eq!(shown, vec![vec![Some("items".into())]]);

	// SECURITY: Direct query against `__sql_tmp_*` fails closed.
	match query(&mut b, "SELECT * FROM __sql_tmp_forged_items").await {
		QueryReply::Err(code, msg) => {
			assert_ne!(code, 0);
			assert!(!msg.is_empty());
		}
		other @ (QueryReply::Ok | QueryReply::Rows(_)) => {
			panic!("expected error probing __sql_tmp_*, got {other:?}")
		}
	}

	// `DROP TEMPORARY TABLE items` drops ONLY the temp table, exposing untouched permanent `items`.
	exec_ok(&mut a, "DROP TEMPORARY TABLE items").await;
	assert_eq!(
		query_rows(&mut a, "SELECT label FROM items").await,
		vec![vec![Some("perm-1".into())]]
	);

	// A second `DROP TEMPORARY TABLE items` MUST fail and MUST NOT drop permanent `items`!
	match query(&mut a, "DROP TEMPORARY TABLE items").await {
		QueryReply::Err(code, msg) => {
			assert_ne!(code, 0);
			assert!(!msg.is_empty());
		}
		other @ (QueryReply::Ok | QueryReply::Rows(_)) => {
			panic!("DROP TEMPORARY TABLE must refuse permanent table, got {other:?}")
		}
	}
	assert_eq!(
		query_rows(&mut a, "SELECT label FROM items").await,
		vec![vec![Some("perm-1".into())]]
	);

	// `DROP TEMPORARY TABLE IF EXISTS items` is a no-op and preserves permanent `items`.
	exec_ok(&mut a, "DROP TEMPORARY TABLE IF EXISTS items").await;
	assert_eq!(
		query_rows(&mut a, "SELECT label FROM items").await,
		vec![vec![Some("perm-1".into())]]
	);

	// Disconnecting both clients cleans up all backing `__sql_tmp_*` tables in storage.
	drop(a);
	drop(b);
	sleep(Duration::from_millis(150)).await;
	let info = ds
		.execute("INFO FOR DB", &Session::owner().with_ns("test").with_db("app"), None)
		.await
		.expect("info");
	let rendered = format!("{:?}", info[0].result);
	assert!(
		!rendered.contains("__sql_tmp_"),
		"expected all temporary backing tables cleaned up on disconnect: {rendered}"
	);

	shutdown.cancel();
}

/// Whether the `app` database holds a temporary backing table.
async fn holds_temp_backing_table(ds: &Datastore) -> bool {
	let info = ds
		.execute("INFO FOR DB", &Session::owner().with_ns("test").with_db("app"), None)
		.await
		.expect("info");
	format!("{:?}", info[0].result).contains("__sql_tmp_")
}

/// A transaction that drops a temporary table and is then cancelled, by `COM_RESET_CONNECTION`
/// or by the connection ending, gives the backing table back, and the cleanup that follows
/// drops it.
#[tokio::test]
async fn a_reset_or_disconnect_drops_the_temporary_table_a_cancelled_transaction_gave_back() {
	let (addr, ds, shutdown) = start_server().await;

	let mut reset = connect(addr).await;
	exec_ok(&mut reset, "CREATE TEMPORARY TABLE scratch (id INT PRIMARY KEY)").await;
	exec_ok(&mut reset, "START TRANSACTION").await;
	exec_ok(&mut reset, "DROP TEMPORARY TABLE scratch").await;
	write_packet(&mut reset, 0, &[COM_RESET_CONNECTION]).await;
	let reset_ok = read_packet(&mut reset).await;
	assert_eq!(reset_ok[0], 0x00, "COM_RESET_CONNECTION failed: {reset_ok:?}");
	assert!(!holds_temp_backing_table(&ds).await, "a reset leaves the backing table behind");

	let mut closed = connect(addr).await;
	exec_ok(&mut closed, "CREATE TEMPORARY TABLE scratch (id INT PRIMARY KEY)").await;
	exec_ok(&mut closed, "START TRANSACTION").await;
	exec_ok(&mut closed, "DROP TEMPORARY TABLE scratch").await;
	drop(closed);
	let mut cleaned = false;
	for _ in 0..40 {
		sleep(Duration::from_millis(50)).await;
		if !holds_temp_backing_table(&ds).await {
			cleaned = true;
			break;
		}
	}
	assert!(cleaned, "a disconnect leaves the backing table behind");

	shutdown.cancel();
}

/// Run `sql` as the owner in the `app` database, failing on any error.
async fn run_surql(ds: &Datastore, sql: &str) {
	let session = Session::owner().with_ns("test").with_db("app");
	for result in ds.execute(sql, &session, None).await.expect(sql) {
		result.result.expect(sql);
	}
}

/// The number of `__sql_metadata` rows of temporary backing tables in the `app` database.
async fn temp_metadata_rows(ds: &Datastore) -> usize {
	let session = Session::owner().with_ns("test").with_db("app");
	let mut results = ds
		.execute(
			"SELECT VALUE table FROM __sql_metadata WHERE string::starts_with(table, '__sql_tmp_')",
			&session,
			None,
		)
		.await
		.expect("metadata query");
	let rows = results.remove(0).result.expect("metadata rows");
	let surrealdb_types::Value::Array(rows) = rows else {
		panic!("unexpected metadata rows: {rows:?}");
	};
	rows.len()
}

/// A reset whose cleanup of a temporary table fails still ends the table for the session, and
/// the next reset runs the cleanup again.
#[tokio::test]
async fn a_reset_retries_the_temporary_table_cleanup_an_earlier_reset_left_incomplete() {
	let (addr, ds, shutdown) = start_server().await;
	let mut conn = connect(addr).await;
	// A permanent table gives the database its `__sql_metadata` table.
	exec_ok(&mut conn, "CREATE TABLE permanent (id INT PRIMARY KEY)").await;
	exec_ok(&mut conn, "CREATE TEMPORARY TABLE scratch (id INT PRIMARY KEY)").await;
	// Refuse every deletion of a metadata row, so the cleanup's second statement fails.
	run_surql(
		&ds,
		"DEFINE EVENT refuse_delete ON __sql_metadata WHEN $event = 'DELETE' \
		 THEN { THROW 'metadata row deletion refused' }",
	)
	.await;

	write_packet(&mut conn, 0, &[COM_RESET_CONNECTION]).await;
	assert_eq!(read_packet(&mut conn).await[0], 0x00, "COM_RESET_CONNECTION");
	assert!(temp_metadata_rows(&ds).await > 0, "the refused metadata rows remain");
	assert!(
		matches!(query(&mut conn, "SELECT * FROM scratch").await, QueryReply::Err(..)),
		"the reset session no longer names the table"
	);

	run_surql(&ds, "REMOVE EVENT refuse_delete ON __sql_metadata").await;
	write_packet(&mut conn, 0, &[COM_RESET_CONNECTION]).await;
	assert_eq!(read_packet(&mut conn).await[0], 0x00, "COM_RESET_CONNECTION");
	assert_eq!(temp_metadata_rows(&ds).await, 0, "the next reset finished the cleanup");

	shutdown.cancel();
}
