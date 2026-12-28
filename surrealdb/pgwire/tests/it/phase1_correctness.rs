//! End-to-end verification of Phase 1 PostgreSQL compatibility and index-scan correctness:
//! - indexable predicate lowering & non-`id` UUID literal comparisons (Phase 1.10 / #7655)
//! - live session identity (`current_user`, `session_user`, `pg_backend_pid`) & `current_setting` /
//!   `set_config` round-trip (Phase 1.6)
//! - atomic autocommit `COPY FROM STDIN` and `COPY FORMAT binary` refusal (Phase 1.7)
//! - accurate SQLSTATE mappings (`25006`, `0A000`, `42704`, `23505`, `42701`) (Phase 1.8)
//! - DDL refusals (`TEMPORARY`, partial index) & named / `ADD COLUMN` constraints (Phase 1.1–1.3)

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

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

/// Connect as `user` and return `(stream, backend_pid)`.
async fn connect_as(addr: std::net::SocketAddr, user: &str) -> (TcpStream, i32) {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (key, value) in [("user", user), ("database", "test/test"), ("options", "-c dialect=pgsql")]
	{
		body.put_slice(key.as_bytes());
		body.put_u8(0);
		body.put_slice(value.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	stream.write_i32((body.len() + 4) as i32).await.expect("startup len");
	stream.write_all(&body).await.expect("startup body");

	let mut backend_pid = 0i32;
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup error: {}", String::from_utf8_lossy(&payload));
			if kind == b'K' && payload.len() >= 4 {
				backend_pid = i32::from_be_bytes(payload[..4].try_into().expect("4-byte pid"));
			}
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	(stream, backend_pid)
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String, Option<String>)>,
}

fn parse_error(payload: &[u8]) -> (String, String, Option<String>) {
	let (mut code, mut msg, mut constraint) = (String::new(), String::new(), None);
	for field in payload.split(|b| *b == 0) {
		let Some((&k, text)) = field.split_first() else {
			break;
		};
		let s = String::from_utf8_lossy(text).into_owned();
		match k {
			b'C' => code = s,
			b'M' => msg = s,
			b'n' => constraint = Some(s),
			_ => {}
		}
	}
	(code, msg, constraint)
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("Q");
	stream.write_i32((text.len() + 4) as i32).await.expect("len");
	stream.write_all(&text).await.expect("body");
	let mut reply = Reply::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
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
							let bytes = &cur[..len as usize];
							cur.advance(len as usize);
							row.push(Some(String::from_utf8_lossy(bytes).into_owned()));
						}
					}
					reply.rows.push(row);
				}
				b'E' => reply.error = Some(parse_error(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.expect("query completes");
	reply
}

#[tokio::test]
async fn indexable_predicates_and_uuid_literals_use_index_scans() {
	let (addr, shutdown) = start().await;
	let (mut stream, _) = connect_as(addr, "root").await;

	let ddl = r#"
		CREATE TABLE session (
			session_id uuid PRIMARY KEY,
			website_id uuid NOT NULL,
			browser text
		);
		CREATE TABLE website_event (
			event_id uuid PRIMARY KEY,
			website_id uuid NOT NULL,
			session_id uuid NOT NULL,
			created_at timestamptz NOT NULL
		);
		CREATE INDEX website_event_ws_created_idx ON website_event (website_id, created_at);
	"#;
	let r = query(&mut stream, ddl).await;
	assert!(r.error.is_none(), "DDL failed: {:?}", r.error);

	let s1 = "11111111-1111-1111-1111-111111111111";
	let w1 = "22222222-2222-2222-2222-222222222222";
	let e1 = "33333333-3333-3333-3333-333333333333";
	let r = query(
		&mut stream,
		&format!(
			"INSERT INTO session (session_id, website_id, browser) VALUES ('{s1}', '{w1}', 'chrome');
			 INSERT INTO website_event (event_id, website_id, session_id, created_at)
			 VALUES ('{e1}', '{w1}', '{s1}', '2026-01-15T12:00:00Z');"
		),
	)
	.await;
	assert!(r.error.is_none(), "INSERT failed: {:?}", r.error);

	// Both plain string literal and explicit ::uuid cast match the non-`id` uuid column.
	for sql in [
		format!("SELECT browser FROM session WHERE session_id = '{s1}'"),
		format!("SELECT browser FROM session WHERE session_id = '{s1}'::uuid"),
	] {
		let r = query(&mut stream, &sql).await;
		assert!(r.error.is_none(), "{sql}: {:?}", r.error);
		assert_eq!(r.rows, vec![vec![Some("chrome".to_owned())]], "{sql}");
	}

	// Verify EXPLAIN selects an IndexScan (not TableScan) for equality on indexed non-id PK
	// and composite equality + BETWEEN range.
	for sql in [
		format!("EXPLAIN SELECT browser FROM session WHERE session_id = '{s1}'"),
		format!(
			"EXPLAIN SELECT event_id FROM website_event \
			 WHERE website_id = '{w1}' \
			 AND created_at BETWEEN '2026-01-01T00:00:00Z' AND '2026-02-01T00:00:00Z'"
		),
	] {
		let r = query(&mut stream, &sql).await;
		assert!(r.error.is_none(), "{sql}: {:?}", r.error);
		let plan: String = r
			.rows
			.iter()
			.filter_map(|row| row.first().and_then(|c| c.as_deref()))
			.collect::<Vec<_>>()
			.join("\n");
		assert!(
			(plan.contains("RecordIdScan") || plan.contains("IndexScan"))
				&& !plan.contains("TableScan"),
			"expected RecordIdScan or IndexScan (no TableScan) for `{sql}`, got:\n{plan}"
		);
	}

	shutdown.cancel();
}

#[tokio::test]
async fn pg_session_identity_and_set_config_round_trip() {
	let (addr, shutdown) = start().await;
	let (mut stream, backend_pid) = connect_as(addr, "alice").await;
	assert_ne!(backend_pid, 0);

	// Identity functions reflect the real connected user and backend PID.
	let r = query(&mut stream, "SELECT current_user, session_user, pg_backend_pid()").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![
			Some("alice".to_owned()),
			Some("alice".to_owned()),
			Some(backend_pid.to_string()),
		]]
	);

	// `SET` is visible via `current_setting(...)`.
	let r = query(&mut stream, "SET timezone = 'Asia/Tokyo'").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	let r = query(&mut stream, "SELECT current_setting('timezone')").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("Asia/Tokyo".to_owned())]]);

	// `set_config` mutates custom GUCs and respects transaction-local rollback.
	let r = query(&mut stream, "SELECT set_config('myapp.tenant', 'acme', false)").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("acme".to_owned())]]);
	let r = query(&mut stream, "SELECT current_setting('myapp.tenant')").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("acme".to_owned())]]);

	let r = query(&mut stream, "BEGIN").await;
	assert!(r.error.is_none());
	let r = query(&mut stream, "SELECT set_config('myapp.tenant', 'txn_only', true)").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("txn_only".to_owned())]]);
	let r = query(&mut stream, "SELECT current_setting('myapp.tenant')").await;
	assert_eq!(r.rows, vec![vec![Some("txn_only".to_owned())]]);
	let r = query(&mut stream, "ROLLBACK").await;
	assert!(r.error.is_none());
	let r = query(&mut stream, "SELECT current_setting('myapp.tenant')").await;
	assert_eq!(r.rows, vec![vec![Some("acme".to_owned())]]);

	// Missing setting without missing_ok returns 42704.
	let r = query(&mut stream, "SELECT current_setting('no_such_guc')").await;
	assert_eq!(r.error.as_ref().map(|e| e.0.as_str()), Some("42704"), "{:?}", r.error);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_copy_binary_refused_and_autocommit_copy_is_atomic() {
	let (addr, shutdown) = start().await;
	let (mut stream, _) = connect_as(addr, "root").await;

	let r = query(&mut stream, "CREATE TABLE items (id int PRIMARY KEY, name text NOT NULL)").await;
	assert!(r.error.is_none(), "{:?}", r.error);

	// Send > 250 rows (multiple batches) via COPY FROM STDIN with a duplicate PK in the second
	// batch so batch 1 flushes before batch 2 fails. Atomicity requires 0 rows committed.
	let copy_sql = b"COPY items (id, name) FROM STDIN;\0";
	stream.write_u8(b'Q').await.unwrap();
	stream.write_i32((copy_sql.len() + 4) as i32).await.unwrap();
	stream.write_all(copy_sql).await.unwrap();

	let (kind, _) = read_message(&mut stream).await;
	assert_eq!(kind, b'G', "expected CopyInResponse");

	let mut data = String::new();
	for i in 1..=300 {
		data.push_str(&format!("{i}\trow_{i}\n"));
	}
	// Duplicate id=1 forces a failure in the second batch (BATCH_ROWS = 250).
	data.push_str("1\tduplicate\n");
	stream.write_u8(b'd').await.unwrap();
	stream.write_i32((data.len() + 4) as i32).await.unwrap();
	stream.write_all(data.as_bytes()).await.unwrap();
	// CopyDone
	stream.write_u8(b'c').await.unwrap();
	stream.write_i32(4).await.unwrap();

	let mut saw_error = false;
	timeout(Duration::from_secs(10), async {
		loop {
			let (k, _) = read_message(&mut stream).await;
			if k == b'E' {
				saw_error = true;
			}
			if k == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("copy completes");
	assert!(saw_error, "expected COPY failure on duplicate key");

	let r = query(&mut stream, "SELECT count(*) FROM items").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("0".to_owned())]], "partial batch leaked after COPY failure");

	shutdown.cancel();
}

#[tokio::test]
async fn pg_error_mappings_and_ddl_refusals() {
	let (addr, shutdown) = start().await;
	let (mut stream, _) = connect_as(addr, "root").await;

	// Session-scoped temporary tables are supported (Phase 5B.2).
	let r = query(&mut stream, "CREATE TEMPORARY TABLE tmp_t (id int PRIMARY KEY)").await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r = query(
		&mut stream,
		"CREATE TABLE users (id int CONSTRAINT users_custom_pk PRIMARY KEY, email text CONSTRAINT uniq_email UNIQUE)",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);

	// Partial B-tree indexes are supported; unsupported access methods (e.g. ivfflat) are refused
	// with 0A000.
	let r = query(&mut stream, "CREATE INDEX partial_idx ON users (email) WHERE email IS NOT NULL")
		.await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r = query(&mut stream, "CREATE INDEX ivf_idx ON users USING ivfflat (email)").await;
	assert_eq!(r.error.as_ref().map(|e| e.0.as_str()), Some("0A000"), "{:?}", r.error);

	// 1.3 Named UNIQUE constraint and ALTER TABLE ADD COLUMN UNIQUE enforce uniqueness.
	let r = query(&mut stream, "ALTER TABLE users ADD COLUMN code text UNIQUE").await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r =
		query(&mut stream, "INSERT INTO users (id, email, code) VALUES (1, 'a@b.com', 'C1')").await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r =
		query(&mut stream, "INSERT INTO users (id, email, code) VALUES (2, 'a@b.com', 'C2')").await;
	let (code, _, constraint) = r.error.expect("duplicate email");
	assert_eq!(code, "23505");
	assert_eq!(constraint.as_deref(), Some("uniq_email"));

	let r =
		query(&mut stream, "INSERT INTO users (id, email, code) VALUES (2, 'x@y.com', 'C1')").await;
	assert_eq!(r.error.as_ref().map(|e| e.0.as_str()), Some("23505"), "{:?}", r.error);

	// 3.5 Non-PK FOR UPDATE locks matching rows via scan/index rather than failing.
	let r = query(&mut stream, "SELECT id FROM users WHERE email = 'a@b.com' FOR UPDATE").await;
	assert!(r.error.is_none(), "expected non-PK FOR UPDATE to succeed: {:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("1".to_string())]]);

	// 1.8 Write inside a READ ONLY transaction maps to 25006.
	let r = query(&mut stream, "BEGIN READ ONLY").await;
	assert!(r.error.is_none());
	let r = query(&mut stream, "INSERT INTO users (id, email, code) VALUES (99, 'ro@b.com', 'RO')")
		.await;
	assert_eq!(r.error.as_ref().map(|e| e.0.as_str()), Some("25006"), "{:?}", r.error);
	let r = query(&mut stream, "ROLLBACK").await;
	assert!(r.error.is_none());

	shutdown.cancel();
}
