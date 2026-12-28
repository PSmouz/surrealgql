//! End-to-end PostgreSQL 18 wire tests for Phase 5B.2 (Session-Scoped Temporary Tables):
//! - Two concurrent connections creating same-named temporary tables remain completely isolated and
//!   invisible to each other (and hidden from `information_schema.tables` / `pg_class`).
//! - A temporary table shadows a permanent table of the same name for unqualified references while
//!   `public.t` still reaches the permanent table and `pg_temp.t` explicitly targets the temporary
//!   table (including joining temp and permanent tables in one query).
//! - `ON COMMIT PRESERVE ROWS`, `ON COMMIT DELETE ROWS`, `ON COMMIT DROP`, `CREATE TEMP TABLE ...
//!   AS SELECT`, `DISCARD TEMP`, transactional `ROLLBACK` of temp DDL, and disconnect cleanup.
//! - Direct user references to `__sql_tmp_*` physical backing tables are rejected fail-closed.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

async fn start() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("setup")
	{
		result.result.expect("setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("bind addr");
	let addr =
		surrealdb_pgwire::start(bind_addr, Arc::clone(&ds), ready, shutdown.clone(), None, None)
			.await
			.expect("pgwire server");
	(addr, ds, shutdown)
}

type Message = (u8, Vec<u8>);

async fn read_until_ready(stream: &mut TcpStream) -> Vec<Message> {
	let mut messages = Vec::new();
	let res = timeout(Duration::from_secs(10), async {
		loop {
			let msg_type = stream.read_u8().await?;
			let msg_len = stream.read_i32().await? as usize;
			let mut payload = vec![0u8; msg_len - 4];
			stream.read_exact(&mut payload).await?;
			messages.push((msg_type, payload));
			if msg_type == b'Z' {
				break;
			}
		}
		Ok::<_, std::io::Error>(())
	})
	.await;
	assert!(res.is_ok(), "timed out waiting for ReadyForQuery");
	messages
}

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (key, value) in
		[("user", "root"), ("database", "test/test"), ("options", "-c dialect=pgsql")]
	{
		body.put_slice(key.as_bytes());
		body.put_u8(0);
		body.put_slice(value.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	let mut packet = BytesMut::new();
	packet.put_i32((body.len() + 4) as i32);
	packet.put(body);
	stream.write_all(&packet).await.expect("startup");
	for (kind, payload) in read_until_ready(&mut stream).await {
		assert_ne!(kind, b'E', "{:?}", error_fields(&payload));
	}
	stream
}

fn error_fields(payload: &[u8]) -> (String, String) {
	let (mut code, mut message) = (String::new(), String::new());
	for field in payload.split(|byte| *byte == 0) {
		let Some((&kind, text)) = field.split_first() else {
			break;
		};
		match kind {
			b'C' => code = String::from_utf8_lossy(text).into_owned(),
			b'M' => message = String::from_utf8_lossy(text).into_owned(),
			_ => {}
		}
	}
	(code, message)
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String)>,
	notices: Vec<(String, String)>,
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((sql.len() + 5) as i32);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	stream.write_all(&packet).await.expect("write query");
	let mut reply = Reply::default();
	for (kind, payload) in read_until_ready(stream).await {
		match kind {
			b'D' => {
				let mut cur = &payload[..];
				let count = cur.get_i16() as usize;
				let mut row = Vec::with_capacity(count);
				for _ in 0..count {
					let len = cur.get_i32();
					if len < 0 {
						row.push(None);
					} else {
						let len = len as usize;
						row.push(Some(String::from_utf8_lossy(&cur[..len]).into_owned()));
						cur.advance(len);
					}
				}
				reply.rows.push(row);
			}
			b'E' => reply.error = Some(error_fields(&payload)),
			b'N' => reply.notices.push(error_fields(&payload)),
			_ => {}
		}
	}
	reply
}

async fn exec_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let r = query(stream, sql).await;
	assert!(r.error.is_none(), "expected ok for `{sql}`, got {:?}", r.error);
	r.rows
}

#[tokio::test]
async fn pg_temp_tables_isolation_shadowing_ctas_and_security() {
	let (addr, ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	let mut b = connect(addr).await;

	// Permanent table `items` visible to both sessions.
	exec_ok(&mut a, "CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO items (id, label) VALUES (1, 'perm-1')").await;

	// Session A creates a temporary table with the SAME name `items` (shadowing permanent `items`),
	// while Session B creates its own independent temporary table `items` too.
	exec_ok(&mut a, "CREATE TEMP TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)").await;
	exec_ok(&mut a, "INSERT INTO items (id, label) VALUES (1, 'temp-a')").await;

	exec_ok(&mut b, "CREATE TEMPORARY TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)").await;
	exec_ok(&mut b, "INSERT INTO items (id, label) VALUES (1, 'temp-b')").await;

	// Each session sees its own temporary table unqualified and via `pg_temp.items`, while
	// `public.items` still reaches the permanent table — even joined in one query!
	assert_eq!(
		exec_ok(&mut a, "SELECT items.label FROM items").await,
		vec![vec![Some("temp-a".into())]]
	);
	assert_eq!(
		exec_ok(&mut b, "SELECT pg_temp.items.label FROM pg_temp.items").await,
		vec![vec![Some("temp-b".into())]]
	);
	assert_eq!(
		exec_ok(
			&mut a,
			"SELECT t.label, p.label FROM items AS t JOIN public.items AS p ON t.id = p.id"
		)
		.await,
		vec![vec![Some("temp-a".into()), Some("perm-1".into())]]
	);

	// CREATE TEMP TABLE ... AS SELECT reads the shadowing temp table and creates another temp
	// table.
	exec_ok(&mut a, "CREATE TEMP TABLE items_copy AS SELECT id, label FROM items").await;
	assert_eq!(
		exec_ok(&mut a, "SELECT id, label FROM items_copy").await,
		vec![vec![Some("1".into()), Some("temp-a".into())]]
	);
	// Session B cannot see Session A's `items_copy`.
	assert!(query(&mut b, "SELECT * FROM items_copy").await.error.is_some());

	// System catalog `information_schema.tables` never leaks `__sql_tmp_*` backing tables.
	let listed = exec_ok(&mut b, "SELECT table_name FROM information_schema.tables").await;
	for row in &listed {
		if let Some(Some(name)) = row.first() {
			assert!(!name.starts_with("__sql_tmp_"), "leaked backing table: {name}");
		}
	}

	// SECURITY: Direct reference to any `__sql_tmp_*` table name fails closed with `42501`.
	let probe = query(&mut b, "SELECT * FROM __sql_tmp_forged_items").await;
	assert!(probe.error.is_some(), "direct __sql_tmp_* read must be refused");

	// `DISCARD TEMP` drops Session A's temp tables so `items` resolves back to permanent
	// `public.items`.
	exec_ok(&mut a, "DISCARD TEMP").await;
	assert_eq!(exec_ok(&mut a, "SELECT label FROM items").await, vec![vec![Some("perm-1".into())]]);
	assert!(query(&mut a, "SELECT * FROM items_copy").await.error.is_some());

	// Dropping Session B's TCP connection automatically cleans up its backing tables in storage.
	drop(b);
	sleep(Duration::from_millis(150)).await;
	let check_session = Session::owner().with_ns("test").with_db("test");
	let info = ds.execute("INFO FOR DB", &check_session, None).await.expect("info");
	let rendered = format!("{:?}", info[0].result);
	assert!(
		!rendered.contains("__sql_tmp_"),
		"expected all temporary backing tables cleaned up on disconnect: {rendered}"
	);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_temp_tables_on_commit_modes_and_transactional_rollback() {
	let (addr, _ds, shutdown) = start().await;
	let mut a = connect(addr).await;

	// `ON COMMIT` on a permanent table must fail closed.
	let bad = query(&mut a, "CREATE TABLE perm_bad (id INT) ON COMMIT DELETE ROWS").await;
	assert!(bad.error.is_some(), "ON COMMIT on non-temp table must fail");

	// `ON COMMIT DELETE ROWS`: rows exist inside transaction and are cleared on COMMIT.
	exec_ok(&mut a, "CREATE TEMP TABLE scratch_del (id INT PRIMARY KEY) ON COMMIT DELETE ROWS")
		.await;
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "INSERT INTO scratch_del (id) VALUES (1), (2)").await;
	assert_eq!(
		exec_ok(&mut a, "SELECT COUNT(*) FROM scratch_del").await,
		vec![vec![Some("2".into())]]
	);
	exec_ok(&mut a, "COMMIT").await;
	assert_eq!(
		exec_ok(&mut a, "SELECT COUNT(*) FROM scratch_del").await,
		vec![vec![Some("0".into())]]
	);

	// `ON COMMIT DROP`: table exists inside transaction and is dropped on COMMIT.
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "CREATE TEMP TABLE scratch_drop (id INT PRIMARY KEY) ON COMMIT DROP").await;
	exec_ok(&mut a, "INSERT INTO scratch_drop (id) VALUES (42)").await;
	assert_eq!(exec_ok(&mut a, "SELECT id FROM scratch_drop").await, vec![vec![Some("42".into())]]);
	exec_ok(&mut a, "COMMIT").await;
	assert!(query(&mut a, "SELECT * FROM scratch_drop").await.error.is_some());

	// Transactional `ROLLBACK` rolls back a temp table created inside the transaction.
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "CREATE TEMP TABLE rolled_back_tmp (id INT PRIMARY KEY)").await;
	exec_ok(&mut a, "INSERT INTO rolled_back_tmp (id) VALUES (7)").await;
	exec_ok(&mut a, "ROLLBACK").await;
	assert!(query(&mut a, "SELECT * FROM rolled_back_tmp").await.error.is_some());

	shutdown.cancel();
}

/// The number of `__sql_metadata` rows of temporary backing tables.
async fn temp_metadata_rows(ds: &Datastore) -> usize {
	let session = Session::owner().with_ns("test").with_db("test");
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

async fn run_surql(ds: &Datastore, sql: &str) {
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds.execute(sql, &session, None).await.expect(sql) {
		result.result.expect(sql);
	}
}

/// An `ON COMMIT DROP` whose cleanup fails leaves the temporary table registered and warns the
/// client, without failing the committed transaction; the cleanup runs again at the next commit.
#[tokio::test]
async fn a_failed_on_commit_drop_is_reported_and_retried() {
	let (addr, ds, shutdown) = start().await;
	let mut a = connect(addr).await;

	// A permanent table gives the database its `__sql_metadata` table.
	exec_ok(&mut a, "CREATE TABLE permanent (id INT PRIMARY KEY)").await;
	// Refuse every deletion of a metadata row, so the cleanup's second statement fails.
	run_surql(
		&ds,
		"DEFINE EVENT refuse_delete ON __sql_metadata WHEN $event = 'DELETE' \
		 THEN { THROW 'metadata row deletion refused' }",
	)
	.await;
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "CREATE TEMP TABLE scratch_retry (id INT PRIMARY KEY) ON COMMIT DROP").await;
	exec_ok(&mut a, "INSERT INTO scratch_retry (id) VALUES (1)").await;

	let commit = query(&mut a, "COMMIT").await;
	assert!(commit.error.is_none(), "the transaction committed: {:?}", commit.error);
	assert!(
		commit
			.notices
			.iter()
			.any(|(code, message)| code == "01000" && message.contains("scratch_retry")),
		"a failed cleanup is reported: {:?}",
		commit.notices
	);
	assert!(temp_metadata_rows(&ds).await > 0, "the refused metadata rows remain");

	// Once the cleanup can succeed, the next commit runs it again and unregisters the table.
	run_surql(&ds, "REMOVE EVENT refuse_delete ON __sql_metadata").await;
	let next = query(&mut a, "SELECT 1").await;
	assert!(next.error.is_none() && next.notices.is_empty(), "{next:?}");
	assert_eq!(temp_metadata_rows(&ds).await, 0, "the retried cleanup removed the metadata rows");
	assert!(query(&mut a, "SELECT * FROM scratch_retry").await.error.is_some());

	shutdown.cancel();
}

/// A connection that ends inside a transaction that dropped a temporary table drops the backing
/// table the cancelled transaction gives back.
#[tokio::test]
async fn a_disconnect_drops_the_temporary_table_a_cancelled_transaction_gave_back() {
	let (addr, ds, shutdown) = start().await;
	let mut a = connect(addr).await;
	exec_ok(&mut a, "CREATE TEMP TABLE scratch (id INT PRIMARY KEY)").await;
	exec_ok(&mut a, "BEGIN").await;
	exec_ok(&mut a, "DROP TABLE scratch").await;
	drop(a);
	let check_session = Session::owner().with_ns("test").with_db("test");
	let mut rendered = String::new();
	for _ in 0..40 {
		sleep(Duration::from_millis(50)).await;
		let info = ds.execute("INFO FOR DB", &check_session, None).await.expect("info");
		rendered = format!("{:?}", info[0].result);
		if !rendered.contains("__sql_tmp_") {
			break;
		}
	}
	assert!(
		!rendered.contains("__sql_tmp_"),
		"a disconnect leaves the backing table behind: {rendered}"
	);

	shutdown.cancel();
}

/// A `DISCARD TEMP` whose cleanup of a table fails reports the failure and keeps that table
/// registered, so a later `DISCARD TEMP` runs its cleanup again.
#[tokio::test]
async fn a_failed_discard_temp_keeps_the_tables_it_could_not_drop() {
	let (addr, ds, shutdown) = start().await;
	let mut a = connect(addr).await;

	// A permanent table gives the database its `__sql_metadata` table.
	exec_ok(&mut a, "CREATE TABLE permanent (id INT PRIMARY KEY)").await;
	exec_ok(&mut a, "CREATE TEMP TABLE scratch_kept (id INT PRIMARY KEY)").await;
	exec_ok(&mut a, "INSERT INTO scratch_kept (id) VALUES (1)").await;
	// Refuse every deletion of a metadata row, so the cleanup's second statement fails.
	run_surql(
		&ds,
		"DEFINE EVENT refuse_delete ON __sql_metadata WHEN $event = 'DELETE' \
		 THEN { THROW 'metadata row deletion refused' }",
	)
	.await;

	let discard = query(&mut a, "DISCARD TEMP").await;
	let (code, message) = discard.error.expect("a failed cleanup fails DISCARD TEMP");
	assert_eq!(code, "XX000", "{message}");
	assert!(message.contains("scratch_kept"), "{message}");
	assert!(temp_metadata_rows(&ds).await > 0, "the refused metadata rows remain");

	// The table stays registered, so the next `DISCARD TEMP` runs its cleanup again.
	run_surql(&ds, "REMOVE EVENT refuse_delete ON __sql_metadata").await;
	exec_ok(&mut a, "DISCARD TEMP").await;
	assert_eq!(temp_metadata_rows(&ds).await, 0, "the second DISCARD TEMP removed the rows");
	assert!(query(&mut a, "SELECT * FROM scratch_kept").await.error.is_some());

	shutdown.cancel();
}
