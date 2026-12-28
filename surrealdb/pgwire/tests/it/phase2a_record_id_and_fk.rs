//! End-to-end PostgreSQL wire tests for Phase 2A:
//! - `record_id_column`: single-column renamed primary keys backed directly by record `id`
//!   (Umami-style `session_id uuid PRIMARY KEY`, 1-hop `RecordScan` in `EXPLAIN`, native FK links,
//!   `ON CONFLICT`, `RETURNING`, `USING`, catalog introspection, identity PK, and fallback cases)
//! - FK-over-FK: multi-column / emulated foreign keys over columns that are themselves record links

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start pgwire");
	(addr, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("message type");
	let len = stream.read_i32().await.expect("message length") as usize;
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
	stream.write_i32(body.len() as i32 + 4).await.expect("startup length");
	stream.write_all(&body).await.expect("startup");
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup refused: {}", String::from_utf8_lossy(&payload));
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	stream
}

fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

struct Reply {
	columns: Vec<String>,
	rows: Vec<Vec<Cell>>,
	error: Option<(String, String)>,
}

async fn exec(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	let mut columns = Vec::new();
	let mut rows = Vec::new();
	let mut error = None;
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'T' => {
					columns.clear();
					let count = cur.get_i16();
					for _ in 0..count {
						let name = cstring(&mut cur);
						cur.advance(18);
						columns.push(name);
					}
				}
				b'D' => {
					let count = cur.get_i16();
					let mut row = Vec::new();
					for _ in 0..count {
						let len = cur.get_i32();
						row.push((len >= 0).then(|| {
							let cell = String::from_utf8_lossy(&cur[..len as usize]).into_owned();
							cur.advance(len as usize);
							cell
						}));
					}
					rows.push(row);
				}
				b'E' => {
					let (mut code, mut msg) = (String::new(), String::new());
					while cur.first().is_some_and(|f| *f != 0) {
						let f = cur.get_u8();
						let v = cstring(&mut cur);
						match f {
							b'C' => code = v,
							b'M' => msg = v,
							_ => {}
						}
					}
					error = Some((code, msg));
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} timed out"));
	Reply {
		columns,
		rows,
		error,
	}
}

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let reply = exec(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("expected ok for `{sql}`, got {code}: {msg}");
	}
	reply.rows
}

async fn run_err(stream: &mut TcpStream, sql: &str) -> (String, String) {
	let reply = exec(stream, sql).await;
	reply.error.unwrap_or_else(|| panic!("expected error for `{sql}`, succeeded"))
}

#[tokio::test]
async fn record_id_column_uuid_primary_key_uses_direct_record_scan_and_native_fk() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	let s1 = "11111111-1111-4111-8111-111111111111";
	let s2 = "22222222-2222-4222-8222-222222222222";
	let e1 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
	let e2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

	run_ok(
		&mut stream,
		"CREATE TABLE sessions (
			session_id uuid PRIMARY KEY,
			hostname text NOT NULL
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE events (
			event_id uuid PRIMARY KEY,
			session_id uuid NOT NULL REFERENCES sessions(session_id),
			url text NOT NULL
		)",
	)
	.await;

	// Insert, RETURNING, and duplicate PK enforcement.
	let ret = run_ok(
		&mut stream,
		&format!(
			"INSERT INTO sessions (session_id, hostname) VALUES ('{s1}', 'example.com') \
			 RETURNING session_id, hostname"
		),
	)
	.await;
	assert_eq!(ret, vec![vec![Some(s1.to_owned()), Some("example.com".to_owned())]]);

	let (dup_code, _) = run_err(
		&mut stream,
		&format!("INSERT INTO sessions (session_id, hostname) VALUES ('{s1}', 'dup.com')"),
	)
	.await;
	assert_eq!(dup_code, "23505");

	// ON CONFLICT DO UPDATE over renamed record-id PK.
	let upserted = run_ok(
		&mut stream,
		&format!(
			"INSERT INTO sessions (session_id, hostname) VALUES ('{s1}', 'updated.com') \
			 ON CONFLICT (session_id) DO UPDATE SET hostname = EXCLUDED.hostname \
			 RETURNING session_id, hostname"
		),
	)
	.await;
	assert_eq!(upserted, vec![vec![Some(s1.to_owned()), Some("updated.com".to_owned())]]);

	run_ok(
		&mut stream,
		&format!("INSERT INTO sessions (session_id, hostname) VALUES ('{s2}', 'other.org')"),
	)
	.await;

	// SELECT * exposes `session_id` (never `id`).
	let all = exec(&mut stream, "SELECT * FROM sessions ORDER BY hostname").await;
	assert!(all.error.is_none(), "{:?}", all.error);
	assert_eq!(all.columns, vec!["session_id", "hostname"]);
	assert_eq!(
		all.rows,
		vec![
			vec![Some(s2.to_owned()), Some("other.org".to_owned())],
			vec![Some(s1.to_owned()), Some("updated.com".to_owned())],
		]
	);

	// EXPLAIN proves 1-hop direct record lookup (RecordScan), not TableScan or IndexScan.
	for query in [
		format!("EXPLAIN SELECT hostname FROM sessions WHERE session_id = '{s1}'::uuid"),
		format!("EXPLAIN SELECT hostname FROM sessions WHERE session_id = '{s1}'"),
	] {
		let plan_rows = run_ok(&mut stream, &query).await;
		let plan: String = plan_rows.into_iter().flatten().flatten().collect::<Vec<_>>().join("\n");
		assert!(
			plan.contains("RecordScan") || plan.contains("RecordId"),
			"expected direct record lookup for `{query}`, got:\n{plan}"
		);
		assert!(
			!plan.contains("TableScan") && !plan.contains("IndexScan"),
			"unexpected scan in `{query}`:\n{plan}"
		);
	}

	// Native FK link into renamed PK table + JOIN ON & JOIN USING.
	run_ok(
		&mut stream,
		&format!("INSERT INTO events (event_id, session_id, url) VALUES ('{e1}', '{s1}', '/home')"),
	)
	.await;
	let (fk_code, _) = run_err(
		&mut stream,
		&format!(
			"INSERT INTO events (event_id, session_id, url) \
			 VALUES ('{e2}', '99999999-9999-4999-8999-999999999999', '/missing')"
		),
	)
	.await;
	assert_eq!(fk_code, "23503");

	let joined = run_ok(
		&mut stream,
		"SELECT s.hostname, e.url FROM sessions s JOIN events e ON s.session_id = e.session_id",
	)
	.await;
	assert_eq!(joined, vec![vec![Some("updated.com".to_owned()), Some("/home".to_owned())]]);

	let using_joined =
		run_ok(&mut stream, "SELECT hostname, url FROM sessions JOIN events USING (session_id)")
			.await;
	assert_eq!(using_joined, vec![vec![Some("updated.com".to_owned()), Some("/home".to_owned())]]);

	// UPDATE and DELETE by renamed record-id PK.
	run_ok(&mut stream, &format!("UPDATE events SET url = '/pricing' WHERE event_id = '{e1}'"))
		.await;
	let after_upd =
		run_ok(&mut stream, &format!("SELECT url FROM events WHERE event_id = '{e1}'::uuid")).await;
	assert_eq!(after_upd, vec![vec![Some("/pricing".to_owned())]]);

	// Catalog introspection: pg_constraint reports PK on session_id and FK referencing
	// sessions(session_id).
	let cons = run_ok(
		&mut stream,
		"SELECT c.relname, con.contype, pg_get_constraintdef(con.oid) \
		 FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid \
		 WHERE c.relname IN ('sessions', 'events') \
		 ORDER BY c.relname, con.contype",
	)
	.await;
	assert!(
		cons.iter().any(|r| {
			r[0].as_deref() == Some("sessions")
				&& r[1].as_deref() == Some("p")
				&& r[2].as_deref() == Some("PRIMARY KEY (session_id)")
		}),
		"missing sessions PK in pg_constraint: {cons:?}"
	);
	assert!(
		cons.iter().any(|r| {
			r[0].as_deref() == Some("events")
				&& r[1].as_deref() == Some("f")
				&& r[2].as_deref()
					== Some("FOREIGN KEY (session_id) REFERENCES sessions(session_id)")
		}),
		"missing events FK referencing sessions(session_id) in pg_constraint: {cons:?}"
	);

	// DELETE referenced session fails; after deleting event, deleting session succeeds.
	let (del_code, _) =
		run_err(&mut stream, &format!("DELETE FROM sessions WHERE session_id = '{s1}'")).await;
	assert_eq!(del_code, "23503");

	run_ok(&mut stream, &format!("DELETE FROM events WHERE event_id = '{e1}'")).await;
	run_ok(&mut stream, &format!("DELETE FROM sessions WHERE session_id = '{s1}'")).await;
	let remaining = run_ok(&mut stream, "SELECT session_id FROM sessions").await;
	assert_eq!(remaining, vec![vec![Some(s2.to_owned())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn record_id_column_identity_and_fallbacks() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Identity PK under a renamed column name.
	run_ok(
		&mut stream,
		"CREATE TABLE widgets (
			widget_id integer GENERATED ALWAYS AS IDENTITY (START WITH 10) PRIMARY KEY,
			label text NOT NULL
		)",
	)
	.await;
	let r1 = run_ok(
		&mut stream,
		"INSERT INTO widgets (label) VALUES ('alpha') RETURNING widget_id, label",
	)
	.await;
	assert_eq!(r1, vec![vec![Some("10".to_owned()), Some("alpha".to_owned())]]);
	let (err_code, _) =
		run_err(&mut stream, "INSERT INTO widgets (widget_id, label) VALUES (99, 'blocked')").await;
	assert_eq!(err_code, "428C9");
	let r2 = run_ok(
		&mut stream,
		"INSERT INTO widgets (widget_id, label) OVERRIDING SYSTEM VALUE VALUES (99, 'forced') \
		 RETURNING widget_id, label",
	)
	.await;
	assert_eq!(r2, vec![vec![Some("99".to_owned()), Some("forced".to_owned())]]);

	// Fallback: composite PK and table with both `id` and another PK both work cleanly.
	run_ok(&mut stream, "CREATE TABLE comp (a integer, b integer, v text, PRIMARY KEY (a, b))")
		.await;
	run_ok(&mut stream, "INSERT INTO comp (a, b, v) VALUES (1, 2, 'ok')").await;
	let (dup, _) = run_err(&mut stream, "INSERT INTO comp (a, b, v) VALUES (1, 2, 'dup')").await;
	assert_eq!(dup, "23505");

	run_ok(&mut stream, "CREATE TABLE dual_id (id integer, code integer PRIMARY KEY, v text)")
		.await;
	run_ok(&mut stream, "INSERT INTO dual_id (id, code, v) VALUES (1, 100, 'x')").await;
	let rows = run_ok(&mut stream, "SELECT id, code, v FROM dual_id WHERE code = 100").await;
	assert_eq!(
		rows,
		vec![vec![Some("1".to_owned()), Some("100".to_owned()), Some("x".to_owned())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn foreign_key_over_foreign_key_chain_enforces_integrity() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// 3-table FK-over-FK chain: org(org_id) <- member(org_id, code) <- task(org_id, code).
	// `member.org_id` is a native record<org> link; `task` has an emulated composite FK over
	// `(org_id, code)` referencing `member(org_id, code)`.
	run_ok(&mut stream, "CREATE TABLE org (org_id integer PRIMARY KEY, name text)").await;
	run_ok(
		&mut stream,
		"CREATE TABLE member (
			member_id integer PRIMARY KEY,
			org_id integer NOT NULL REFERENCES org(org_id),
			code text NOT NULL,
			UNIQUE (org_id, code)
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE task (
			task_id integer PRIMARY KEY,
			org_id integer NOT NULL REFERENCES org(org_id),
			code text NOT NULL,
			title text NOT NULL,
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

	// Valid task insert succeeds.
	run_ok(
		&mut stream,
		"INSERT INTO task (task_id, org_id, code, title) VALUES (100, 1, 'eng', 'Build')",
	)
	.await;

	// Wrong `(org_id, code)` pair fails with 23503 even though org 1 exists.
	let (bad_pair, _) = run_err(
		&mut stream,
		"INSERT INTO task (task_id, org_id, code, title) VALUES (101, 1, 'ops', 'Mismatch')",
	)
	.await;
	assert_eq!(bad_pair, "23503");

	// Deleting referenced member fails with 23503.
	let (del_member, _) = run_err(&mut stream, "DELETE FROM member WHERE member_id = 10").await;
	assert_eq!(del_member, "23503");

	// Deleting unreferenced member succeeds.
	run_ok(&mut stream, "DELETE FROM member WHERE member_id = 20").await;

	// After deleting task, member 10 can be deleted too.
	run_ok(&mut stream, "DELETE FROM task WHERE task_id = 100").await;
	run_ok(&mut stream, "DELETE FROM member WHERE member_id = 10").await;

	shutdown.cancel();
}
