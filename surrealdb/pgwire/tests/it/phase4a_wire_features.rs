//! End-to-end PostgreSQL wire tests for Phase 4A-2:
//! - Output-formatting GUCs (`DateStyle`, `IntervalStyle`, `extra_float_digits`)
//! - SQL-level cursors (`DECLARE`, `FETCH`, `MOVE`, `CLOSE`, `WITH HOLD`, `NO SCROLL`)
//! - Real-time & transactional `LISTEN` / `NOTIFY` / `UNLISTEN` / `pg_notify`
//!   (`NotificationResponse`)
//! - PostgreSQL binary `COPY TO STDOUT` -> `COPY FROM STDIN` streaming round trip
//!   (`PGCOPY\n\xff\r\n\0`)

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use common::time::timeout;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

async fn start() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let owner = Session::owner().with_ns("test").with_db("test");
	ds.execute(
		"DEFINE NAMESPACE test; DEFINE DATABASE test; DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER",
		&owner,
		None,
	)
	.await
	.expect("setup")
	.into_iter()
	.for_each(|r| {
		r.result.expect("setup result");
	});
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("address");
	let addr =
		surrealdb_pgwire::start(bind_addr, Arc::clone(&ds), ready, shutdown.clone(), None, None)
			.await
			.expect("pgwire server");
	(addr, ds, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let mut hdr = [0u8; 5];
	stream.read_exact(&mut hdr).await.expect("read header");
	let kind = hdr[0];
	let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
	let mut payload = vec![0u8; len - 4];
	if !payload.is_empty() {
		stream.read_exact(&mut payload).await.expect("read payload");
	}
	(kind, payload)
}

async fn connect(addr: SocketAddr) -> (TcpStream, i32) {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196_608);
	for (k, v) in [("user", "root"), ("database", "test/test")] {
		body.put_slice(k.as_bytes());
		body.put_u8(0);
		body.put_slice(v.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	let mut pkt = BytesMut::new();
	pkt.put_i32((body.len() + 4) as i32);
	pkt.put_slice(&body);
	stream.write_all(&pkt).await.expect("send startup");

	let mut pid = 0;
	loop {
		let (kind, payload) = read_message(&mut stream).await;
		match kind {
			b'R' => {
				let auth = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
				if auth == 3 {
					let mut pw = BytesMut::new();
					pw.put_u8(b'p');
					pw.put_i32(9);
					pw.put_slice(b"root\0");
					stream.write_all(&pw).await.expect("send password");
				}
			}
			b'K' => {
				pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
			}
			b'Z' => break,
			b'E' => panic!("auth error: {}", error_code_and_message(&payload).1),
			_ => {}
		}
	}
	(stream, pid)
}

fn error_code_and_message(payload: &[u8]) -> (String, String) {
	let mut code = String::new();
	let mut msg = String::new();
	let mut pos = 0;
	while pos < payload.len() && payload[pos] != 0 {
		let field = payload[pos];
		pos += 1;
		let end = payload[pos..].iter().position(|&b| b == 0).unwrap_or(payload.len() - pos);
		let val = String::from_utf8_lossy(&payload[pos..pos + end]).into_owned();
		pos += end + 1;
		if field == b'C' {
			code = val;
		} else if field == b'M' {
			msg = val;
		}
	}
	(code, msg)
}

fn parse_data_row(payload: &[u8]) -> Vec<Option<String>> {
	let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
	let mut pos = 2;
	let mut out = Vec::with_capacity(count);
	for _ in 0..count {
		let len = i32::from_be_bytes([
			payload[pos],
			payload[pos + 1],
			payload[pos + 2],
			payload[pos + 3],
		]);
		pos += 4;
		if len < 0 {
			out.push(None);
		} else {
			let ulen = len as usize;
			out.push(Some(String::from_utf8_lossy(&payload[pos..pos + ulen]).into_owned()));
			pos += ulen;
		}
	}
	out
}

fn parse_notification(payload: &[u8]) -> (i32, String, String) {
	let pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
	let rest = &payload[4..];
	let ch_end = rest.iter().position(|&b| b == 0).expect("channel NUL");
	let channel = String::from_utf8_lossy(&rest[..ch_end]).into_owned();
	let rest2 = &rest[ch_end + 1..];
	let pl_end = rest2.iter().position(|&b| b == 0).expect("payload NUL");
	let pl = String::from_utf8_lossy(&rest2[..pl_end]).into_owned();
	(pid, channel, pl)
}

struct QueryReply {
	rows: Vec<Vec<Option<String>>>,
	tags: Vec<String>,
	notifications: Vec<(i32, String, String)>,
	param_statuses: Vec<(String, String)>,
	error: Option<(String, String)>,
}

async fn send_query(stream: &mut TcpStream, sql: &str) {
	let mut pkt = BytesMut::new();
	pkt.put_u8(b'Q');
	pkt.put_i32((sql.len() + 5) as i32);
	pkt.put_slice(sql.as_bytes());
	pkt.put_u8(0);
	stream.write_all(&pkt).await.expect("send Q");
}

async fn exec(stream: &mut TcpStream, sql: &str) -> QueryReply {
	send_query(stream, sql).await;
	let mut reply = QueryReply {
		rows: Vec::new(),
		tags: Vec::new(),
		notifications: Vec::new(),
		param_statuses: Vec::new(),
		error: None,
	};
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b'D' => reply.rows.push(parse_data_row(&payload)),
			b'C' => {
				let end = payload.iter().position(|&b| b == 0).unwrap_or(payload.len());
				reply.tags.push(String::from_utf8_lossy(&payload[..end]).into_owned());
			}
			b'A' => reply.notifications.push(parse_notification(&payload)),
			b'S' => {
				let k_end = payload.iter().position(|&b| b == 0).unwrap_or(payload.len());
				let k = String::from_utf8_lossy(&payload[..k_end]).into_owned();
				let rest = &payload[k_end + 1..];
				let v_end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
				let v = String::from_utf8_lossy(&rest[..v_end]).into_owned();
				reply.param_statuses.push((k, v));
			}
			b'E' => reply.error = Some(error_code_and_message(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	reply
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let r = exec(stream, sql).await;
	assert!(r.error.is_none(), "SQL failed:\n{sql}\nerror: {:?}", r.error);
	r.rows
}

#[tokio::test]
async fn phase4a_output_formatting_gucs_datestyle_intervalstyle_extra_float_digits() {
	let (addr, _ds, shutdown) = start().await;
	let (mut stream, _) = connect(addr).await;

	// 1. DateStyle formatting and ParameterStatus emission.
	assert_eq!(
		run(&mut stream, "SELECT DATE '2024-01-15'").await,
		vec![vec![Some("2024-01-15".to_owned())]]
	);

	let r = exec(&mut stream, "SET DateStyle = 'SQL, DMY'").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert!(
		r.param_statuses.contains(&("DateStyle".to_owned(), "SQL, DMY".to_owned())),
		"expected DateStyle ParameterStatus: {:?}",
		r.param_statuses
	);
	assert_eq!(
		run(&mut stream, "SELECT DATE '2024-01-15'").await,
		vec![vec![Some("15/01/2024".to_owned())]]
	);
	assert_eq!(
		run(&mut stream, "SELECT TIMESTAMP '2024-01-15 12:34:56'").await,
		vec![vec![Some("15/01/2024 12:34:56".to_owned())]]
	);

	run(&mut stream, "SET DateStyle = 'German'").await;
	assert_eq!(
		run(&mut stream, "SHOW DateStyle").await,
		vec![vec![Some("German, DMY".to_owned())]]
	);
	assert_eq!(
		run(&mut stream, "SELECT DATE '2024-01-15'").await,
		vec![vec![Some("15.01.2024".to_owned())]]
	);

	run(&mut stream, "SET DateStyle = 'Postgres, MDY'").await;
	assert_eq!(
		run(&mut stream, "SELECT DATE '2024-01-15'").await,
		vec![vec![Some("01-15-2024".to_owned())]]
	);
	assert_eq!(
		run(&mut stream, "SELECT TIMESTAMP '2024-01-15 12:34:56'").await,
		vec![vec![Some("Mon Jan 15 12:34:56 2024".to_owned())]]
	);

	let bad_ds = exec(&mut stream, "SET DateStyle = 'Martian'").await;
	assert_eq!(bad_ds.error.as_ref().map(|e| e.0.as_str()), Some("22023"));
	run(&mut stream, "RESET DateStyle").await;

	// 2. IntervalStyle formatting.
	run(&mut stream, "SET IntervalStyle = 'iso_8601'").await;
	assert_eq!(
		run(&mut stream, "SELECT INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6 seconds'")
			.await,
		vec![vec![Some("P1Y2M3DT4H5M6S".to_owned())]]
	);
	run(&mut stream, "SET IntervalStyle = 'postgres_verbose'").await;
	assert_eq!(
		run(&mut stream, "SELECT INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6 seconds'")
			.await,
		vec![vec![Some("@ 1 year 2 mons 3 days 4 hours 5 mins 6 secs".to_owned())]]
	);
	run(&mut stream, "SET IntervalStyle = 'sql_standard'").await;
	assert_eq!(
		run(&mut stream, "SELECT INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6 seconds'")
			.await,
		vec![vec![Some("1-2 3 4:05:06".to_owned())]]
	);
	let bad_iv = exec(&mut stream, "SET IntervalStyle = 'bogus'").await;
	assert_eq!(bad_iv.error.as_ref().map(|e| e.0.as_str()), Some("22023"));
	run(&mut stream, "RESET IntervalStyle").await;

	// 3. extra_float_digits formatting.
	assert_eq!(
		run(&mut stream, "SELECT 1.234567890123::float8").await,
		vec![vec![Some("1.234567890123".to_owned())]]
	);
	run(&mut stream, "SET extra_float_digits = -10").await;
	assert_eq!(
		run(&mut stream, "SELECT 1.234567890123::float8").await,
		vec![vec![Some("1.2346".to_owned())]]
	);
	let bad_flt = exec(&mut stream, "SET extra_float_digits = 5").await;
	assert_eq!(bad_flt.error.as_ref().map(|e| e.0.as_str()), Some("22023"));

	shutdown.cancel();
}

#[tokio::test]
async fn phase4a_sql_cursors_declare_fetch_move_close() {
	let (addr, _ds, shutdown) = start().await;
	let (mut stream, _) = connect(addr).await;

	run(&mut stream, "CREATE TABLE nums (id INT PRIMARY KEY, label TEXT NOT NULL)").await;
	run(
		&mut stream,
		"INSERT INTO nums (id, label) VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four')",
	)
	.await;

	// Non-HOLD DECLARE outside transaction fails with 25P01 (no_active_sql_transaction).
	let err = exec(&mut stream, "DECLARE c CURSOR FOR SELECT id FROM nums").await;
	assert_eq!(err.error.as_ref().map(|e| e.0.as_str()), Some("25P01"));

	// Transaction cursor with SCROLL navigation + MOVE + CLOSE.
	run(&mut stream, "BEGIN").await;
	let dec =
		exec(&mut stream, "DECLARE c SCROLL CURSOR FOR SELECT id, label FROM nums ORDER BY id")
			.await;
	assert!(dec.error.is_none(), "{:?}", dec.error);
	assert_eq!(dec.tags, vec!["DECLARE CURSOR".to_owned()]);

	// Duplicate cursor name -> 42P03.
	let dup = exec(&mut stream, "DECLARE c CURSOR FOR SELECT 1").await;
	assert_eq!(dup.error.as_ref().map(|e| e.0.as_str()), Some("42P03"));

	// Roll back to clean up poisoned txn, start fresh.
	run(&mut stream, "ROLLBACK").await;
	run(&mut stream, "BEGIN").await;
	run(&mut stream, "DECLARE c SCROLL CURSOR FOR SELECT id, label FROM nums ORDER BY id").await;

	let f1 = exec(&mut stream, "FETCH 2 FROM c").await;
	assert_eq!(
		f1.rows,
		vec![
			vec![Some("1".to_owned()), Some("one".to_owned())],
			vec![Some("2".to_owned()), Some("two".to_owned())],
		]
	);
	assert_eq!(f1.tags, vec!["FETCH 2".to_owned()]);

	let prev = exec(&mut stream, "FETCH PRIOR FROM c").await;
	assert_eq!(prev.rows, vec![vec![Some("1".to_owned()), Some("one".to_owned())]]);
	assert_eq!(prev.tags, vec!["FETCH 1".to_owned()]);

	let last = exec(&mut stream, "FETCH LAST FROM c").await;
	assert_eq!(last.rows, vec![vec![Some("4".to_owned()), Some("four".to_owned())]]);

	let mv = exec(&mut stream, "MOVE ABSOLUTE 2 IN c").await;
	assert_eq!(mv.tags, vec!["MOVE 1".to_owned()]);

	let rest = exec(&mut stream, "FETCH ALL FROM c").await;
	assert_eq!(
		rest.rows,
		vec![
			vec![Some("3".to_owned()), Some("three".to_owned())],
			vec![Some("4".to_owned()), Some("four".to_owned())],
		]
	);
	assert_eq!(rest.tags, vec!["FETCH 2".to_owned()]);

	// WITH HOLD cursor survives COMMIT; regular cursor c closes automatically on COMMIT.
	run(&mut stream, "DECLARE h NO SCROLL CURSOR WITH HOLD FOR SELECT id FROM nums ORDER BY id")
		.await;
	run(&mut stream, "COMMIT").await;

	let gone = exec(&mut stream, "FETCH NEXT FROM c").await;
	assert_eq!(gone.error.as_ref().map(|e| e.0.as_str()), Some("34000"));

	assert_eq!(run(&mut stream, "FETCH NEXT FROM h").await, vec![vec![Some("1".to_owned())]]);
	let no_back = exec(&mut stream, "FETCH PRIOR FROM h").await;
	assert_eq!(no_back.error.as_ref().map(|e| e.0.as_str()), Some("55000"));

	let closed = exec(&mut stream, "CLOSE h").await;
	assert!(closed.error.is_none());
	assert_eq!(closed.tags, vec!["CLOSE CURSOR".to_owned()]);
	assert_eq!(
		exec(&mut stream, "CLOSE h").await.error.as_ref().map(|e| e.0.as_str()),
		Some("34000")
	);

	shutdown.cancel();
}

#[tokio::test]
async fn phase4a_listen_notify_async_and_transactional() {
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _listener_pid) = connect(addr).await;
	let (mut sender, sender_pid) = connect(addr).await;

	let lr = exec(&mut listener, "LISTEN Orders").await;
	assert!(lr.error.is_none(), "{:?}", lr.error);
	assert_eq!(lr.tags, vec!["LISTEN".to_owned()]);

	// Direct NOTIFY delivers asynchronously to idle listener as NotificationResponse ('A').
	let nr = exec(&mut sender, "NOTIFY orders, 'order-42'").await;
	assert!(nr.error.is_none(), "{:?}", nr.error);
	assert_eq!(nr.tags, vec!["NOTIFY".to_owned()]);

	let (kind, payload) =
		timeout(Duration::from_secs(5), read_message(&mut listener)).await.expect("async notify");
	assert_eq!(kind, b'A', "expected NotificationResponse");
	assert_eq!(
		parse_notification(&payload),
		(sender_pid, "orders".to_owned(), "order-42".to_owned())
	);

	// Transactional NOTIFY: rolled-back NOTIFY must not fire; committed pg_notify fires at COMMIT.
	run(&mut sender, "BEGIN").await;
	run(&mut sender, "NOTIFY orders, 'rolled-back'").await;
	run(&mut sender, "ROLLBACK").await;

	run(&mut sender, "BEGIN").await;
	run(&mut sender, "SELECT pg_notify('orders', 'committed-99')").await;
	// Still uncommitted: listener receives nothing yet.
	assert!(
		timeout(Duration::from_millis(80), read_message(&mut listener)).await.is_err(),
		"uncommitted notification must not be delivered"
	);
	run(&mut sender, "COMMIT").await;

	let (kind, payload) =
		timeout(Duration::from_secs(5), read_message(&mut listener)).await.expect("commit notify");
	assert_eq!(kind, b'A');
	assert_eq!(
		parse_notification(&payload),
		(sender_pid, "orders".to_owned(), "committed-99".to_owned())
	);

	// UNLISTEN * stops further notifications.
	let ul = exec(&mut listener, "UNLISTEN *").await;
	assert!(ul.error.is_none());
	assert_eq!(ul.tags, vec!["UNLISTEN".to_owned()]);
	run(&mut sender, "NOTIFY orders, 'after-unlisten'").await;
	let ping = exec(&mut listener, "SELECT 1").await;
	assert!(ping.notifications.is_empty(), "unexpected notification after UNLISTEN *");

	shutdown.cancel();
}

/// The payloads of the notifications `stream` receives while it runs each command of `sql` in
/// turn and then one more query: a notification sent before a query is answered ahead of the
/// query's `ReadyForQuery`.
async fn run_each(stream: &mut TcpStream, sql: &[&str]) -> Vec<String> {
	let mut payloads = Vec::new();
	for stmt in sql.iter().chain(&["SELECT 1"]) {
		let reply = exec(stream, stmt).await;
		payloads.extend(reply.notifications.into_iter().map(|(_, _, payload)| payload));
	}
	payloads
}

/// `LISTEN` and `UNLISTEN` in a transaction block change what the connection listens to only
/// when the block commits; a rollback, of the block or of a savepoint, leaves it unchanged.
#[tokio::test]
async fn listen_and_unlisten_take_effect_at_commit() {
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _) = connect(addr).await;
	let (mut sender, _) = connect(addr).await;
	let none = Vec::<String>::new();

	// Not listening: a rolled-back `LISTEN` subscribes to nothing.
	run_each(&mut listener, &["BEGIN", "LISTEN ch", "ROLLBACK"]).await;
	run(&mut sender, "NOTIFY ch, 'after-rollback'").await;
	assert_eq!(run_each(&mut listener, &[]).await, none);

	// A block that failed after its `LISTEN` ends rolled back, by `COMMIT` too.
	run_each(&mut listener, &["BEGIN", "LISTEN ch", "SELECT 1/0", "COMMIT"]).await;
	run(&mut sender, "NOTIFY ch, 'after-failed-block'").await;
	assert_eq!(run_each(&mut listener, &[]).await, none);

	// A string of several commands that may write is one block, rolled back by its failing
	// command.
	let failed = exec(&mut listener, "SELECT 1; LISTEN ch; SELECT 1/0").await;
	assert!(failed.error.is_some(), "the division must fail");
	run(&mut sender, "NOTIFY ch, 'after-failed-string'").await;
	assert_eq!(run_each(&mut listener, &[]).await, none);

	// A savepoint rolled back undoes its `LISTEN`; the block's `COMMIT` does not restore it.
	run_each(
		&mut listener,
		&["BEGIN", "SAVEPOINT a", "LISTEN ch", "ROLLBACK TO SAVEPOINT a", "COMMIT"],
	)
	.await;
	run(&mut sender, "NOTIFY ch, 'after-savepoint-rollback'").await;
	assert_eq!(run_each(&mut listener, &[]).await, none);

	// The `LISTEN` of a committed block subscribes from its commit on.
	run_each(&mut listener, &["BEGIN", "LISTEN ch"]).await;
	run(&mut sender, "NOTIFY ch, 'before-commit'").await;
	let mut got = run_each(&mut listener, &["COMMIT"]).await;
	run(&mut sender, "NOTIFY ch, 'after-commit'").await;
	got.extend(run_each(&mut listener, &[]).await);
	assert_eq!(got, vec!["after-commit".to_owned()]);

	// Listening: a rolled-back `UNLISTEN` or `UNLISTEN *` unsubscribes from nothing.
	for unlisten in ["UNLISTEN ch", "UNLISTEN *"] {
		run_each(&mut listener, &["BEGIN", unlisten, "ROLLBACK"]).await;
		run(&mut sender, "NOTIFY ch, 'rolled-back'").await;
		assert_eq!(
			run_each(&mut listener, &[]).await,
			vec!["rolled-back".to_owned()],
			"{unlisten}"
		);
		run_each(
			&mut listener,
			&["BEGIN", "SAVEPOINT a", unlisten, "ROLLBACK TO SAVEPOINT a", "COMMIT"],
		)
		.await;
		run(&mut sender, "NOTIFY ch, 'savepoint-rolled-back'").await;
		assert_eq!(
			run_each(&mut listener, &[]).await,
			vec!["savepoint-rolled-back".to_owned()],
			"{unlisten}"
		);
	}

	// An `UNLISTEN` takes effect at its block's commit, and a block's actions apply in order. A
	// notification is delivered, once the block ends, only on a channel still listened to.
	run_each(&mut listener, &["BEGIN", "UNLISTEN *"]).await;
	run(&mut sender, "NOTIFY ch, 'before-unlisten-commit'").await;
	let mut got = run_each(&mut listener, &["COMMIT"]).await;
	run(&mut sender, "NOTIFY ch, 'after-unlisten-commit'").await;
	got.extend(run_each(&mut listener, &[]).await);
	assert_eq!(got, none);
	run_each(&mut listener, &["BEGIN", "LISTEN ch", "UNLISTEN *", "LISTEN ch", "COMMIT"]).await;
	run(&mut sender, "NOTIFY ch, 'relisten'").await;
	assert_eq!(run_each(&mut listener, &[]).await, vec!["relisten".to_owned()]);
	run_each(&mut listener, &["BEGIN", "UNLISTEN ch", "LISTEN ch"]).await;
	run(&mut sender, "NOTIFY ch, 'still-listening'").await;
	assert_eq!(run_each(&mut listener, &["COMMIT"]).await, vec!["still-listening".to_owned()]);

	// A block that subscribes and notifies the channel hears its own notification.
	let (mut own, _) = connect(addr).await;
	let got = run_each(&mut own, &["BEGIN", "LISTEN mine", "NOTIFY mine, 'self'", "COMMIT"]).await;
	assert_eq!(got, vec!["self".to_owned()]);

	shutdown.cancel();
}

/// A rollback to a savepoint drops the notifications sent after the savepoint, and only those;
/// a released savepoint keeps them for the block's commit.
#[tokio::test]
async fn savepoint_rollback_drops_its_notifications() {
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _) = connect(addr).await;
	let (mut sender, _) = connect(addr).await;
	run(&mut listener, "LISTEN ch").await;

	// `kept` was sent before the savepoint, and its repeat inside it is folded into it. `again`
	// is dropped with the savepoint and sent anew after it.
	run_each(
		&mut sender,
		&[
			"BEGIN",
			"NOTIFY ch, 'kept'",
			"SAVEPOINT a",
			"NOTIFY ch, 'kept'",
			"NOTIFY ch, 'again'",
			"NOTIFY ch, 'dropped'",
			"SELECT pg_notify('ch', 'dropped-by-function')",
			"ROLLBACK TO SAVEPOINT a",
			"NOTIFY ch, 'again'",
			"COMMIT",
		],
	)
	.await;
	assert_eq!(run_each(&mut listener, &[]).await, vec!["kept".to_owned(), "again".to_owned()]);

	// A rollback to an outer savepoint drops what the inner ones sent too.
	run_each(
		&mut sender,
		&[
			"BEGIN",
			"SAVEPOINT a",
			"NOTIFY ch, 'outer'",
			"SAVEPOINT b",
			"NOTIFY ch, 'inner'",
			"ROLLBACK TO SAVEPOINT a",
			"COMMIT",
		],
	)
	.await;
	assert_eq!(run_each(&mut listener, &[]).await, Vec::<String>::new());

	// A released savepoint's notifications belong to the block, sent when it commits.
	run_each(
		&mut sender,
		&["BEGIN", "SAVEPOINT a", "NOTIFY ch, 'released'", "RELEASE SAVEPOINT a", "COMMIT"],
	)
	.await;
	assert_eq!(run_each(&mut listener, &[]).await, vec!["released".to_owned()]);

	shutdown.cancel();
}

/// The SQLSTATE of the error an extended-protocol `Parse` of `sql`, followed by `Sync`, answers.
async fn parse_error_code(stream: &mut TcpStream, sql: &str) -> Option<String> {
	let mut body = BytesMut::new();
	body.put_u8(0); // unnamed statement
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0); // no declared parameter types
	let mut pkt = BytesMut::new();
	pkt.put_u8(b'P');
	pkt.put_i32((body.len() + 4) as i32);
	pkt.put(body);
	pkt.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&pkt).await.expect("send Parse and Sync");
	let mut code = None;
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b'E' => code = Some(error_code_and_message(&payload).0),
			b'Z' => return code,
			_ => {}
		}
	}
}

/// The string literal of a `NOTIFY` or `pg_notify` call is decoded as PostgreSQL decodes it,
/// escape strings included, and a malformed one is refused, when the statement is parsed, with
/// PostgreSQL's SQLSTATE.
#[tokio::test]
async fn notify_payload_escape_strings_decode_as_postgresql_does() {
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _) = connect(addr).await;
	let (mut sender, _) = connect(addr).await;
	run(&mut listener, "LISTEN ch").await;

	run(&mut sender, r"NOTIFY ch, E'\x41\102é\U0001F600\t\q'").await;
	run(&mut sender, r"SELECT pg_notify(E'\x63h', E'\x41')").await;
	assert_eq!(
		run_each(&mut listener, &[]).await,
		vec!["AB\u{e9}\u{1F600}\tq".to_owned(), "A".to_owned()]
	);

	for (sql, code) in [
		(r"NOTIFY ch, E'\u12'", "22025"),
		(r"NOTIFY ch, E'\0'", "22021"),
		(r"NOTIFY ch, E'\uD800'", "42601"),
		(r"SELECT pg_notify('ch', E'\U00110000')", "42601"),
	] {
		let reply = exec(&mut sender, sql).await;
		assert_eq!(reply.error.map(|(code, _)| code).as_deref(), Some(code), "{sql}");
		assert_eq!(parse_error_code(&mut sender, sql).await.as_deref(), Some(code), "{sql}");
	}
	assert!(run_each(&mut listener, &[]).await.is_empty());

	shutdown.cancel();
}

/// The payloads of the notifications a lone `Sync` on `stream` answers before its
/// `ReadyForQuery`.
async fn sync_payloads(stream: &mut TcpStream) -> Vec<String> {
	stream.write_all(&[b'S', 0, 0, 0, 4]).await.expect("send Sync");
	let mut payloads = Vec::new();
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b'A' => payloads.push(parse_notification(&payload).2),
			b'Z' => return payloads,
			_ => {}
		}
	}
}

/// A notification that a listener's full queue cannot hold is refused with `54000`, failing the
/// `NOTIFY` or the `COMMIT` of the block that sent it, which then rolls back; no committed
/// notification is lost.
#[tokio::test]
async fn a_full_listener_queue_refuses_the_notifying_commit() {
	const LISTENER_QUEUE: usize = 1024;
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _) = connect(addr).await;
	let (mut sender, _) = connect(addr).await;
	run(&mut sender, "CREATE TABLE audit (id INT PRIMARY KEY)").await;
	run(&mut listener, "LISTEN ch").await;
	// A listener inside a block holds its notifications until the block ends.
	run(&mut listener, "BEGIN").await;
	for i in 0..LISTENER_QUEUE {
		run(&mut sender, &format!("NOTIFY ch, '{i}'")).await;
	}

	run(&mut sender, "BEGIN").await;
	run(&mut sender, "INSERT INTO audit (id) VALUES (1)").await;
	run(&mut sender, "NOTIFY ch, 'in-block'").await;
	let commit = exec(&mut sender, "COMMIT").await;
	assert_eq!(commit.error.map(|(code, _)| code).as_deref(), Some("54000"));
	// The refused commit rolled the block back.
	assert_eq!(run(&mut sender, "SELECT count(*) FROM audit").await, vec![vec![Some("0".into())]]);
	let refused = exec(&mut sender, "NOTIFY ch, 'autocommit'").await;
	assert_eq!(refused.error.map(|(code, _)| code).as_deref(), Some("54000"));

	let ended = exec(&mut listener, "COMMIT").await;
	assert!(ended.error.is_none(), "{:?}", ended.error);
	let got: Vec<String> = ended.notifications.into_iter().map(|(_, _, p)| p).collect();
	assert_eq!(got, (0..LISTENER_QUEUE).map(|i| i.to_string()).collect::<Vec<_>>());

	// With its queue drained, the listener receives the next notification.
	run(&mut sender, "NOTIFY ch, 'after'").await;
	assert_eq!(run_each(&mut listener, &[]).await, vec!["after".to_owned()]);

	shutdown.cancel();
}

/// A listener inside a transaction block receives no notification until the block ends, by
/// commit or by rollback; the notifications sent meanwhile are delivered then, in order.
#[tokio::test]
async fn a_listener_in_a_transaction_receives_its_notifications_when_it_ends() {
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _) = connect(addr).await;
	let (mut sender, _) = connect(addr).await;
	let none = Vec::<String>::new();
	run(&mut listener, "LISTEN ch").await;

	for end in ["COMMIT", "ROLLBACK"] {
		run(&mut listener, "BEGIN").await;
		run(&mut sender, "NOTIFY ch, 'first'").await;
		// Neither a query, nor a `Sync`, nor waiting idle in the block delivers it.
		assert_eq!(run_each(&mut listener, &[]).await, none, "{end}");
		assert_eq!(sync_payloads(&mut listener).await, none, "{end}");
		run(&mut sender, "NOTIFY ch, 'second'").await;
		assert!(
			timeout(Duration::from_millis(100), read_message(&mut listener)).await.is_err(),
			"a notification reached a listener idle in a transaction block ({end})"
		);
		let ended = exec(&mut listener, end).await;
		assert!(ended.error.is_none(), "{:?}", ended.error);
		let got: Vec<String> = ended.notifications.into_iter().map(|(_, _, p)| p).collect();
		assert_eq!(got, vec!["first".to_owned(), "second".to_owned()], "{end}");
	}

	// A failed block holds them until its `ROLLBACK`.
	run(&mut listener, "BEGIN").await;
	let failed = exec(&mut listener, "SELECT 1/0").await;
	assert!(failed.error.is_some(), "the division must fail");
	run(&mut sender, "NOTIFY ch, 'failed'").await;
	let refused = exec(&mut listener, "SELECT 1").await;
	assert!(refused.notifications.is_empty(), "{:?}", refused.notifications);
	let ended = exec(&mut listener, "ROLLBACK").await;
	let got: Vec<String> = ended.notifications.into_iter().map(|(_, _, p)| p).collect();
	assert_eq!(got, vec!["failed".to_owned()]);

	// Outside a block, a notification is still delivered at once.
	run(&mut sender, "NOTIFY ch, 'idle'").await;
	let (kind, payload) =
		timeout(Duration::from_secs(5), read_message(&mut listener)).await.expect("idle notify");
	assert_eq!(kind, b'A');
	assert_eq!(parse_notification(&payload).2, "idle");

	// A block that listens and notifies itself hears it with its `COMMIT`.
	let (mut own, _) = connect(addr).await;
	run_each(&mut own, &["BEGIN", "LISTEN mine", "NOTIFY mine, 'self'"]).await;
	let ended = exec(&mut own, "COMMIT").await;
	let got: Vec<String> = ended.notifications.into_iter().map(|(_, _, p)| p).collect();
	assert_eq!(got, vec!["self".to_owned()]);

	shutdown.cancel();
}

/// A rollback to a savepoint closes the cursors declared after it, `WITH HOLD` ones included.
/// It neither reopens a cursor closed after it nor moves back a cursor fetched from after it.
#[tokio::test]
async fn savepoint_rollback_closes_the_cursors_declared_after_it() {
	let (addr, _ds, shutdown) = start().await;
	let (mut stream, _) = connect(addr).await;
	let code = |reply: &QueryReply| reply.error.as_ref().map(|e| e.0.clone());
	run(&mut stream, "CREATE TABLE two (id INT PRIMARY KEY)").await;
	run(&mut stream, "INSERT INTO two (id) VALUES (1), (2)").await;

	for stmt in [
		"BEGIN",
		"DECLARE before_sp CURSOR FOR SELECT id FROM two ORDER BY id",
		"DECLARE closed_in_sp CURSOR FOR SELECT 1",
		"SAVEPOINT s",
		"DECLARE in_sp CURSOR FOR SELECT 1",
		"DECLARE held_in_sp CURSOR WITH HOLD FOR SELECT 1",
		"CLOSE closed_in_sp",
		"SAVEPOINT inner_sp",
		"DECLARE in_inner CURSOR FOR SELECT 1",
		"RELEASE SAVEPOINT inner_sp",
	] {
		run(&mut stream, stmt).await;
	}
	assert_eq!(run(&mut stream, "FETCH 1 FROM before_sp").await, vec![vec![Some("1".to_owned())]]);
	run(&mut stream, "ROLLBACK TO SAVEPOINT s").await;

	for gone in ["in_sp", "held_in_sp", "in_inner", "closed_in_sp"] {
		let reply = exec(&mut stream, &format!("FETCH 1 FROM {gone}")).await;
		assert_eq!(code(&reply), Some("34000".to_owned()), "{gone}");
		// The refused FETCH failed the block; the savepoint restores it.
		run(&mut stream, "ROLLBACK TO SAVEPOINT s").await;
	}
	// The FETCH made after the savepoint is not undone.
	assert_eq!(run(&mut stream, "FETCH 1 FROM before_sp").await, vec![vec![Some("2".to_owned())]]);

	// A cursor declared after the rollback, and one declared in a released savepoint, stay.
	for stmt in [
		"DECLARE after_rb CURSOR FOR SELECT 3",
		"SAVEPOINT t",
		"DECLARE kept CURSOR FOR SELECT 4",
		"RELEASE SAVEPOINT t",
	] {
		run(&mut stream, stmt).await;
	}
	assert_eq!(run(&mut stream, "FETCH 1 FROM after_rb").await, vec![vec![Some("3".to_owned())]]);
	assert_eq!(run(&mut stream, "FETCH 1 FROM kept").await, vec![vec![Some("4".to_owned())]]);
	run(&mut stream, "COMMIT").await;

	shutdown.cancel();
}

#[tokio::test]
async fn phase4a_binary_copy_round_trip() {
	let (addr, _ds, shutdown) = start().await;
	let (mut stream, _) = connect(addr).await;

	run(
		&mut stream,
		"CREATE TABLE bin_src (
			id INT PRIMARY KEY,
			label TEXT,
			active BOOL NOT NULL,
			score DOUBLE PRECISION,
			raw BYTEA
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE bin_dst (
			id INT PRIMARY KEY,
			label TEXT,
			active BOOL NOT NULL,
			score DOUBLE PRECISION,
			raw BYTEA
		)",
	)
	.await;
	run(
		&mut stream,
		"INSERT INTO bin_src (id, label, active, score, raw) VALUES
			(1, 'alpha', true, 3.5, '\\xdeadbeef'::bytea),
			(2, NULL, false, -1.25, NULL)",
	)
	.await;

	// 1. COPY TO STDOUT WITH (FORMAT binary)
	send_query(
		&mut stream,
		"COPY (SELECT id, label, active, score, raw FROM bin_src ORDER BY id) TO STDOUT WITH (FORMAT binary)",
	)
	.await;
	let mut raw_binary = Vec::new();
	let mut copy_out_fmt = None;
	let mut tag = None;
	loop {
		let (kind, payload) = read_message(&mut stream).await;
		match kind {
			b'H' => {
				copy_out_fmt = Some(payload[0]);
				let ncols = i16::from_be_bytes([payload[1], payload[2]]);
				assert_eq!(ncols, 5);
				for c in 0..5 {
					let off = 3 + c * 2;
					assert_eq!(i16::from_be_bytes([payload[off], payload[off + 1]]), 1);
				}
			}
			b'd' => raw_binary.extend_from_slice(&payload),
			b'c' => {}
			b'C' => {
				let end = payload.iter().position(|&b| b == 0).unwrap_or(payload.len());
				tag = Some(String::from_utf8_lossy(&payload[..end]).into_owned());
			}
			b'E' => panic!("COPY TO STDOUT binary error: {:?}", error_code_and_message(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	assert_eq!(copy_out_fmt, Some(1));
	assert_eq!(tag.as_deref(), Some("COPY 2"));
	assert!(raw_binary.starts_with(b"PGCOPY\n\xff\r\n\0"), "missing PGCOPY signature");
	assert!(raw_binary.ends_with(&(-1i16).to_be_bytes()), "missing binary COPY trailer");

	// 2. Stream the exact raw binary bytes back in tiny 7-byte chunks via COPY FROM STDIN (FORMAT
	//    binary).
	send_query(
		&mut stream,
		"COPY bin_dst (id, label, active, score, raw) FROM STDIN WITH (FORMAT binary)",
	)
	.await;
	let (kind, payload) = read_message(&mut stream).await;
	assert_eq!(kind, b'G', "expected CopyInResponse");
	assert_eq!(payload[0], 1, "expected binary CopyInResponse format");

	for chunk in raw_binary.chunks(7) {
		let mut msg = BytesMut::new();
		msg.put_u8(b'd');
		msg.put_i32((chunk.len() + 4) as i32);
		msg.put_slice(chunk);
		stream.write_all(&msg).await.expect("send CopyData");
	}
	let mut done = BytesMut::new();
	done.put_u8(b'c');
	done.put_i32(4);
	stream.write_all(&done).await.expect("send CopyDone");

	let mut in_tag = None;
	loop {
		let (kind, payload) = read_message(&mut stream).await;
		match kind {
			b'C' => {
				let end = payload.iter().position(|&b| b == 0).unwrap_or(payload.len());
				in_tag = Some(String::from_utf8_lossy(&payload[..end]).into_owned());
			}
			b'E' => panic!("COPY FROM STDIN binary error: {:?}", error_code_and_message(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	assert_eq!(in_tag.as_deref(), Some("COPY 2"));

	let dst_rows =
		run(&mut stream, "SELECT id, label, active, score, raw FROM bin_dst ORDER BY id").await;
	assert_eq!(
		dst_rows,
		vec![
			vec![
				Some("1".to_owned()),
				Some("alpha".to_owned()),
				Some("t".to_owned()),
				Some("3.5".to_owned()),
				Some("\\xdeadbeef".to_owned()),
			],
			vec![Some("2".to_owned()), None, Some("f".to_owned()), Some("-1.25".to_owned()), None,],
		]
	);

	// 3. Invalid binary signature fails with 22P04.
	send_query(
		&mut stream,
		"COPY bin_dst (id, label, active, score, raw) FROM STDIN WITH (FORMAT binary)",
	)
	.await;
	let (kind, _) = read_message(&mut stream).await;
	assert_eq!(kind, b'G');
	let mut bad = BytesMut::new();
	bad.put_u8(b'd');
	bad.put_i32(19 + 4);
	bad.put_slice(b"NOT_A_PGCOPY_HEADER");
	bad.put_u8(b'c');
	bad.put_i32(4);
	stream.write_all(&bad).await.expect("send bad binary copy");
	let mut err_code = None;
	loop {
		let (kind, payload) = read_message(&mut stream).await;
		if kind == b'E' {
			err_code = Some(error_code_and_message(&payload).0);
		}
		if kind == b'Z' {
			break;
		}
	}
	assert_eq!(err_code.as_deref(), Some("22P04"));

	shutdown.cancel();
}

/// What an extended-protocol `Parse`, statement `Describe`, `Bind`, `Execute` and `Sync` of
/// `sql`, with `params` bound as text, answers.
#[derive(Debug, Default)]
struct ExtendedReply {
	param_oids: Vec<i32>,
	rows: Vec<Vec<Option<String>>>,
	error: Option<String>,
}

async fn extended(stream: &mut TcpStream, sql: &str, params: &[Option<&str>]) -> ExtendedReply {
	fn message(pkt: &mut BytesMut, kind: u8, body: &[u8]) {
		pkt.put_u8(kind);
		pkt.put_i32((body.len() + 4) as i32);
		pkt.put_slice(body);
	}
	let mut pkt = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	message(&mut pkt, b'P', &body);
	message(&mut pkt, b'D', b"S\0");
	let mut body = BytesMut::new();
	body.put_slice(b"\0\0");
	body.put_i16(0);
	body.put_i16(params.len() as i16);
	for param in params {
		match param {
			Some(text) => {
				body.put_i32(text.len() as i32);
				body.put_slice(text.as_bytes());
			}
			None => body.put_i32(-1),
		}
	}
	body.put_i16(0);
	message(&mut pkt, b'B', &body);
	message(&mut pkt, b'E', b"\0\0\0\0\0");
	pkt.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&pkt).await.expect("send the extended query");
	let mut reply = ExtendedReply::default();
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b't' => {
				reply.param_oids = payload[2..]
					.chunks_exact(4)
					.map(|oid| i32::from_be_bytes([oid[0], oid[1], oid[2], oid[3]]))
					.collect();
			}
			b'D' => reply.rows.push(parse_data_row(&payload)),
			b'E' => reply.error = Some(error_code_and_message(&payload).0),
			b'Z' => return reply,
			_ => {}
		}
	}
}

/// `pg_notify` takes its channel and payload as literals or as bound parameters, in both
/// protocols, and reads a NULL argument as PostgreSQL does: an empty payload, and an empty
/// channel, which is refused. A call whose arguments are computed, or that runs per row, is
/// refused as unsupported.
#[tokio::test]
async fn pg_notify_takes_parameters_and_nulls_as_postgresql_does() {
	let (addr, _ds, shutdown) = start().await;
	let (mut listener, _) = connect(addr).await;
	let (mut sender, _) = connect(addr).await;
	run(&mut listener, "LISTEN ch").await;

	let reply = extended(&mut sender, "SELECT pg_notify($1, $2)", &[Some("ch"), Some("p1")]).await;
	assert_eq!(reply.error, None, "{reply:?}");
	assert_eq!(reply.param_oids, [25, 25], "{reply:?}");
	assert_eq!(reply.rows, [[Some(String::new())]], "{reply:?}");
	let reply = extended(
		&mut sender,
		"SELECT pg_catalog.pg_notify($1::text, $2::text) AS sent",
		&[Some("ch"), Some("p2")],
	)
	.await;
	assert_eq!(reply.error, None, "{reply:?}");
	let reply = extended(&mut sender, "SELECT pg_notify('ch', $1)", &[None]).await;
	assert_eq!(reply.error, None, "{reply:?}");
	run(&mut sender, "SELECT pg_notify('ch', NULL)").await;
	assert_eq!(
		run_each(&mut listener, &[]).await,
		["p1".to_owned(), "p2".to_owned(), String::new(), String::new()]
	);

	// Inside a block the notification is sent when the block commits.
	run(&mut sender, "BEGIN").await;
	let reply = extended(&mut sender, "SELECT pg_notify($1, $2)", &[Some("ch"), Some("p3")]).await;
	assert_eq!(reply.error, None, "{reply:?}");
	assert!(run_each(&mut listener, &[]).await.is_empty());
	run(&mut sender, "COMMIT").await;
	assert_eq!(run_each(&mut listener, &[]).await, ["p3".to_owned()]);

	// A NULL channel is an empty one; a parameter no Bind supplies does not exist.
	let reply = exec(&mut sender, "SELECT pg_notify(NULL, 'x')").await;
	assert_eq!(reply.error.map(|(code, _)| code).as_deref(), Some("22023"));
	let reply = extended(&mut sender, "SELECT pg_notify($1, $2)", &[None, Some("x")]).await;
	assert_eq!(reply.error.as_deref(), Some("22023"), "{reply:?}");
	let reply = exec(&mut sender, "SELECT pg_notify($1, 'x')").await;
	assert_eq!(reply.error.map(|(code, _)| code).as_deref(), Some("42P02"));

	// A call evaluated per row, or over computed arguments, is not run.
	run(&mut sender, "CREATE TABLE pending (id INT PRIMARY KEY, payload TEXT)").await;
	run(&mut sender, "INSERT INTO pending VALUES (1, 'row')").await;
	for sql in [
		"SELECT pg_notify('ch', payload) FROM pending",
		"SELECT pg_notify('ch', 'a' || 'b')",
		"SELECT 1, pg_notify('ch', 'x')",
	] {
		let reply = exec(&mut sender, sql).await;
		assert_eq!(reply.error.map(|(code, _)| code).as_deref(), Some("0A000"), "{sql}");
	}
	assert!(run_each(&mut listener, &[]).await.is_empty());

	shutdown.cancel();
}
