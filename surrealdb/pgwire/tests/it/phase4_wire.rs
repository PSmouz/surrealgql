//! End-to-end PostgreSQL wire tests for Phase 4A:
//! - `DISCARD { ALL | PLANS | SEQUENCES | TEMP | TEMPORARY }` (simple & extended protocol,
//!   block-rule `25001` refusal inside transactions, PgBouncer session reset).
//! - Full `DEALLOCATE ALL` / `DEALLOCATE name` clearing both SQL `PREPARE` and extended-protocol
//!   prepared statements.
//! - `statement_timeout` GUC validation and cooperative query cancellation (`57014`).

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

async fn start() -> (std::net::SocketAddr, CancellationToken) {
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
	let bind_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("address");
	let addr = surrealdb_pgwire::start(bind_addr, ds, ready, shutdown.clone(), None, None)
		.await
		.expect("pgwire server");
	(addr, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("message kind");
	let len = stream.read_i32().await.expect("message len") as usize;
	let mut payload = vec![0u8; len - 4];
	stream.read_exact(&mut payload).await.expect("message body");
	(kind, payload)
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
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
	stream.write_i32((body.len() + 4) as i32).await.expect("startup len");
	stream.write_all(&body).await.expect("startup body");
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup error: {}", String::from_utf8_lossy(&payload));
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	stream
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	tags: Vec<String>,
	status_updates: Vec<(String, String)>,
	error: Option<(String, String)>,
	ready_status: u8,
}

fn parse_error(payload: &[u8]) -> (String, String) {
	let (mut code, mut msg) = (String::new(), String::new());
	let mut i = 0;
	while i < payload.len() && payload[i] != 0 {
		let field = payload[i];
		i += 1;
		let start = i;
		while i < payload.len() && payload[i] != 0 {
			i += 1;
		}
		let val = String::from_utf8_lossy(&payload[start..i]).into_owned();
		i += 1;
		match field {
			b'C' => code = val,
			b'M' => msg = val,
			_ => {}
		}
	}
	(code, msg)
}

async fn collect_until_ready(stream: &mut TcpStream) -> Reply {
	let mut reply = Reply::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'D' => {
					let mut slice = payload.as_slice();
					let cols = slice.get_i16() as usize;
					let mut row = Vec::with_capacity(cols);
					for _ in 0..cols {
						let len = slice.get_i32();
						if len < 0 {
							row.push(None);
						} else {
							let bytes = &slice[..len as usize];
							row.push(Some(String::from_utf8_lossy(bytes).into_owned()));
							slice.advance(len as usize);
						}
					}
					reply.rows.push(row);
				}
				b'C' => {
					let tag = String::from_utf8_lossy(&payload[..payload.len().saturating_sub(1)])
						.into_owned();
					reply.tags.push(tag);
				}
				b'S' => {
					let parts: Vec<&[u8]> = payload.split(|&b| b == 0).collect();
					if parts.len() >= 2 {
						reply.status_updates.push((
							String::from_utf8_lossy(parts[0]).into_owned(),
							String::from_utf8_lossy(parts[1]).into_owned(),
						));
					}
				}
				b'E' => reply.error = Some(parse_error(&payload)),
				b'Z' => {
					reply.ready_status = payload[0];
					break;
				}
				_ => {}
			}
		}
	})
	.await
	.expect("reply completes");
	reply
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut buf = BytesMut::new();
	buf.put_u8(b'Q');
	buf.put_i32((4 + sql.len() + 1) as i32);
	buf.put_slice(sql.as_bytes());
	buf.put_u8(0);
	stream.write_all(&buf).await.expect("write query");
	collect_until_ready(stream).await
}

fn push_parse(buf: &mut BytesMut, name: &str, sql: &str) {
	let mut payload = BytesMut::new();
	payload.put_slice(name.as_bytes());
	payload.put_u8(0);
	payload.put_slice(sql.as_bytes());
	payload.put_u8(0);
	payload.put_i16(0);
	buf.put_u8(b'P');
	buf.put_i32((4 + payload.len()) as i32);
	buf.put_slice(&payload);
}

fn push_bind_execute(buf: &mut BytesMut, stmt: &str) {
	let mut bind = BytesMut::new();
	bind.put_u8(0); // unnamed portal
	bind.put_slice(stmt.as_bytes());
	bind.put_u8(0);
	bind.put_i16(0); // param format count
	bind.put_i16(0); // param value count
	bind.put_i16(0); // result format count
	buf.put_u8(b'B');
	buf.put_i32((4 + bind.len()) as i32);
	buf.put_slice(&bind);

	let mut exec = BytesMut::new();
	exec.put_u8(0); // unnamed portal
	exec.put_i32(0); // unlimited rows
	buf.put_u8(b'E');
	buf.put_i32((4 + exec.len()) as i32);
	buf.put_slice(&exec);
}

fn push_sync(buf: &mut BytesMut) {
	buf.put_u8(b'S');
	buf.put_i32(4);
}

async fn ext_parse(stream: &mut TcpStream, name: &str, sql: &str) -> Reply {
	let mut buf = BytesMut::new();
	push_parse(&mut buf, name, sql);
	push_sync(&mut buf);
	stream.write_all(&buf).await.expect("write parse");
	collect_until_ready(stream).await
}

async fn ext_exec_named(stream: &mut TcpStream, name: &str) -> Reply {
	let mut buf = BytesMut::new();
	push_bind_execute(&mut buf, name);
	push_sync(&mut buf);
	stream.write_all(&buf).await.expect("write bind/exec");
	collect_until_ready(stream).await
}

async fn ext_run(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut buf = BytesMut::new();
	push_parse(&mut buf, "", sql);
	push_bind_execute(&mut buf, "");
	push_sync(&mut buf);
	stream.write_all(&buf).await.expect("write extended");
	collect_until_ready(stream).await
}

#[tokio::test]
async fn discard_variants_and_full_deallocate_all_for_connection_pooling() {
	let (addr, shutdown) = start().await;
	let mut c1 = connect(addr).await;
	let mut c2 = connect(addr).await;

	// Create a sequence so we can verify DISCARD SEQUENCES and DISCARD ALL reset session state.
	assert!(query(&mut c1, "CREATE SEQUENCE pool_seq START 10").await.error.is_none());
	let r = query(&mut c1, "SELECT nextval('pool_seq')").await;
	assert!(r.error.is_none(), "{r:?}");
	assert_eq!(r.rows[0][0].as_deref(), Some("10"));

	// Prepare both a SQL-level prepared statement and an extended-protocol named statement.
	assert!(query(&mut c1, "PREPARE sql_s1 AS SELECT 42 AS n").await.error.is_none());
	assert!(ext_parse(&mut c1, "ext_s1", "SELECT 99 AS n").await.error.is_none());
	assert_eq!(ext_exec_named(&mut c1, "ext_s1").await.rows[0][0].as_deref(), Some("99"));

	// DISCARD PLANS clears both SQL and extended-protocol prepared statements.
	let r = query(&mut c1, "DISCARD PLANS").await;
	assert!(r.error.is_none(), "{r:?}");
	assert_eq!(r.tags, vec!["DISCARD PLANS"]);
	assert_eq!(query(&mut c1, "EXECUTE sql_s1").await.error.unwrap().0, "26000");
	assert_eq!(ext_exec_named(&mut c1, "ext_s1").await.error.unwrap().0, "26000");

	// DEALLOCATE ALL clears both SQL and extended-protocol prepared statements (including over
	// extended protocol).
	assert!(query(&mut c1, "PREPARE sql_s2 AS SELECT 1").await.error.is_none());
	assert!(ext_parse(&mut c1, "ext_s2", "SELECT 2").await.error.is_none());
	let r = ext_run(&mut c1, "DEALLOCATE ALL").await;
	assert!(r.error.is_none(), "{r:?}");
	assert_eq!(r.tags, vec!["DEALLOCATE ALL"]);
	assert_eq!(query(&mut c1, "EXECUTE sql_s2").await.error.unwrap().0, "26000");
	assert_eq!(ext_exec_named(&mut c1, "ext_s2").await.error.unwrap().0, "26000");

	// DEALLOCATE <name> can also drop a named extended-protocol statement.
	assert!(ext_parse(&mut c1, "ext_named", "SELECT 7").await.error.is_none());
	let r = query(&mut c1, "DEALLOCATE ext_named").await;
	assert!(r.error.is_none(), "{r:?}");
	assert_eq!(r.tags, vec!["DEALLOCATE"]);
	assert_eq!(ext_exec_named(&mut c1, "ext_named").await.error.unwrap().0, "26000");

	// DISCARD SEQUENCES clears currval/lastval session state.
	assert_eq!(
		query(&mut c1, "SELECT currval('pool_seq')").await.rows[0][0].as_deref(),
		Some("10")
	);
	let r = query(&mut c1, "DISCARD SEQUENCES").await;
	assert!(r.error.is_none(), "{r:?}");
	assert_eq!(r.tags, vec!["DISCARD SEQUENCES"]);
	assert_eq!(query(&mut c1, "SELECT currval('pool_seq')").await.error.unwrap().0, "55000");

	// DISCARD TEMP / TEMPORARY succeed cleanly.
	assert_eq!(query(&mut c1, "DISCARD TEMP").await.tags, vec!["DISCARD TEMP"]);
	assert_eq!(query(&mut c1, "DISCARD TEMPORARY").await.tags, vec!["DISCARD TEMP"]);

	// DISCARD ALL cannot run inside an explicit or implicit (multi-command) transaction block.
	assert!(query(&mut c1, "BEGIN").await.error.is_none());
	let r = query(&mut c1, "DISCARD ALL").await;
	assert_eq!(r.error.as_ref().unwrap().0, "25001", "{r:?}");
	assert_eq!(r.ready_status, b'E');
	assert!(query(&mut c1, "ROLLBACK").await.error.is_none());

	let r = query(&mut c1, "SELECT 1; DISCARD ALL").await;
	assert_eq!(r.error.as_ref().unwrap().0, "25001", "{r:?}");
	assert_eq!(r.ready_status, b'I');

	// Set up full dirty session state on c1: GUC, custom GUC, prepared statements, sequence, and
	// session advisory lock.
	assert!(query(&mut c1, "SET TIME ZONE 'Asia/Tokyo'").await.error.is_none());
	assert!(query(&mut c1, "SET app.tenant = 'acme'").await.error.is_none());
	assert!(query(&mut c1, "PREPARE dirty_sql AS SELECT 1").await.error.is_none());
	assert!(ext_parse(&mut c1, "dirty_ext", "SELECT 2").await.error.is_none());
	assert_eq!(
		query(&mut c1, "SELECT nextval('pool_seq')").await.rows[0][0].as_deref(),
		Some("11")
	);
	assert!(query(&mut c1, "SELECT pg_advisory_lock(4242)").await.error.is_none());
	// Confirm c2 cannot acquire the lock while c1 holds it.
	assert_eq!(
		query(&mut c2, "SELECT pg_try_advisory_lock(4242)").await.rows[0][0].as_deref(),
		Some("f")
	);

	// DISCARD ALL resets every piece of session state cleanly.
	let r = query(&mut c1, "DISCARD ALL").await;
	assert!(r.error.is_none(), "{r:?}");
	assert_eq!(r.tags, vec!["DISCARD ALL"]);
	assert!(
		r.status_updates.iter().any(|(k, v)| k == "TimeZone" && v == "UTC"),
		"expected TimeZone ParameterStatus reset, got {:?}",
		r.status_updates
	);
	assert_eq!(query(&mut c1, "SHOW TimeZone").await.rows[0][0].as_deref(), Some("UTC"));
	assert_eq!(query(&mut c1, "EXECUTE dirty_sql").await.error.unwrap().0, "26000");
	assert_eq!(ext_exec_named(&mut c1, "dirty_ext").await.error.unwrap().0, "26000");
	assert_eq!(query(&mut c1, "SELECT currval('pool_seq')").await.error.unwrap().0, "55000");
	// Advisory lock was released, so c2 can now acquire it.
	assert_eq!(
		query(&mut c2, "SELECT pg_try_advisory_lock(4242)").await.rows[0][0].as_deref(),
		Some("t")
	);

	shutdown.cancel();
}

#[tokio::test]
async fn statement_timeout_cancels_slow_queries_and_lock_waits_with_57014() {
	let (addr, shutdown) = start().await;
	let mut c1 = connect(addr).await;
	let mut c2 = connect(addr).await;

	// GUC validation and unit normalisation.
	assert_eq!(query(&mut c2, "SET statement_timeout = '-5ms'").await.error.unwrap().0, "22023");
	assert!(query(&mut c2, "SET statement_timeout = '80ms'").await.error.is_none());
	assert_eq!(query(&mut c2, "SHOW statement_timeout").await.rows[0][0].as_deref(), Some("80ms"));

	// 1. Advisory lock wait hits statement_timeout -> 57014 and connection stays healthy.
	assert!(query(&mut c1, "SELECT pg_advisory_lock(9999)").await.error.is_none());
	let started = Instant::now();
	let r = query(&mut c2, "SELECT pg_advisory_lock(9999)").await;
	let elapsed = started.elapsed();
	let (code, msg) = r.error.expect("expected statement_timeout error on lock wait");
	assert_eq!(code, "57014", "expected 57014, got {code}: {msg}");
	assert!(msg.contains("statement timeout"), "expected statement timeout message, got: {msg}");
	assert!(elapsed < Duration::from_secs(3), "timeout took too long: {elapsed:?}");

	// Fast query still succeeds right after timeout.
	assert_eq!(query(&mut c2, "SELECT 123").await.rows[0][0].as_deref(), Some("123"));

	// 2. Inside a transaction, a statement_timeout cancels the statement, aborts the transaction
	//    cleanly (never dropping the transaction future mid-flight), and ROLLBACK recovers.
	assert!(query(&mut c2, "BEGIN").await.error.is_none());
	let r = query(&mut c2, "SELECT pg_advisory_lock(9999)").await;
	assert_eq!(r.error.as_ref().unwrap().0, "57014", "{r:?}");
	assert_eq!(r.ready_status, b'E');
	assert!(query(&mut c2, "ROLLBACK").await.error.is_none());
	assert_eq!(query(&mut c2, "SELECT 456").await.rows[0][0].as_deref(), Some("456"));

	// 3. Datastore query execution respects statement_timeout as well.
	assert!(query(&mut c2, "SET statement_timeout = '50ms'").await.error.is_none());
	let r = query(
		&mut c2,
		"SELECT count(*) FROM generate_series(1, 5000) a, generate_series(1, 5000) b",
	)
	.await;
	let (code, msg) = r.error.expect("expected statement_timeout on heavy query");
	assert_eq!(code, "57014", "expected 57014, got {code}: {msg}");
	assert!(msg.contains("statement timeout"), "expected statement timeout message, got: {msg}");

	// Disabling statement_timeout with 0 restores unrestricted execution.
	assert!(query(&mut c2, "SET statement_timeout = 0").await.error.is_none());
	assert_eq!(query(&mut c2, "SHOW statement_timeout").await.rows[0][0].as_deref(), Some("0"));
	assert_eq!(query(&mut c2, "SELECT 789").await.rows[0][0].as_deref(), Some("789"));

	shutdown.cancel();
}
