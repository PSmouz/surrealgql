//! End-to-end PostgreSQL wire tests for Phase 2C-1:
//! - `AT TIME ZONE` (both directions, DST, fixed offsets, invalid zone SQLSTATE `22023`)
//! - typed string literals (`INTERVAL '60 minute'`, `INTERVAL '1' DAY`, `DATE`, `TIMESTAMP`,
//!   `TIMESTAMPTZ`, `UUID`, `JSONB`)
//! - `regexp_replace` without `'g'` and with `\1`/`\&` backreferences
//! - JSONB `@>`, `<@`, `?`, `?|`, `?&`, and `jsonb_set` (with geometry `@>` still refused)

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
	error: Option<(String, String)>,
}

fn parse_error(payload: &[u8]) -> (String, String) {
	let (mut code, mut msg) = (String::new(), String::new());
	for field in payload.split(|b| *b == 0) {
		let Some((&k, text)) = field.split_first() else {
			break;
		};
		let s = String::from_utf8_lossy(text).into_owned();
		if k == b'C' {
			code = s;
		} else if k == b'M' {
			msg = s;
		}
	}
	(code, msg)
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
async fn pg_at_time_zone_and_typed_literals_analytics_query() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	let ddl = "CREATE TABLE events (id int PRIMARY KEY, created_at timestamptz NOT NULL);";
	let r = query(&mut stream, ddl).await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r = query(
		&mut stream,
		"INSERT INTO events (id, created_at) VALUES \
		 (1, TIMESTAMPTZ '2024-07-01 12:30:00+00'), \
		 (2, TIMESTAMPTZ '2024-01-15 12:30:00+00')",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);

	// Umami-style local bucket aggregation with AT TIME ZONE + to_char.
	let r = query(
		&mut stream,
		"SELECT id, to_char(created_at AT TIME ZONE 'America/New_York', 'YYYY-MM-DD HH24:00:00') \
		 FROM events ORDER BY id",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![
			vec![Some("1".to_owned()), Some("2024-07-01 08:00:00".to_owned())],
			vec![Some("2".to_owned()), Some("2024-01-15 07:00:00".to_owned())],
		]
	);

	// Typed INTERVAL literals in arithmetic and comparisons.
	let r = query(
		&mut stream,
		"SELECT to_char((TIMESTAMPTZ '2024-07-01 12:30:00+00' - INTERVAL '60 minute') AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), \
		        to_char((DATE '2024-07-01' + INTERVAL '1' DAY), 'YYYY-MM-DD')",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![Some("2024-07-01 11:30:00".to_owned()), Some("2024-07-02".to_owned()),]]
	);

	// Unknown time zone returns SQLSTATE 22023.
	let r = query(
		&mut stream,
		"SELECT TIMESTAMPTZ '2024-07-01 12:00:00+00' AT TIME ZONE 'Mars/Olympus'",
	)
	.await;
	assert_eq!(r.error.as_ref().map(|e| e.0.as_str()), Some("22023"), "{:?}", r.error);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_regexp_replace_and_jsonb_operators() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// regexp_replace without 'g', with 'g', and with backreferences.
	let r = query(
		&mut stream,
		"SELECT regexp_replace('foo bar foo', 'foo', 'baz'), \
		        regexp_replace('foo bar foo', 'foo', 'baz', 'g'), \
		        regexp_replace('2024-07-15', '([0-9]{4})-([0-9]{2})-([0-9]{2})', '\\3/\\2/\\1')",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![
			Some("baz bar foo".to_owned()),
			Some("baz bar baz".to_owned()),
			Some("15/07/2024".to_owned()),
		]]
	);

	// JSONB table operations: @>, <@, ?, ?|, ?&, jsonb_set.
	let r = query(&mut stream, "CREATE TABLE docs (id int PRIMARY KEY, data jsonb NOT NULL)").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	let r = query(
		&mut stream,
		"INSERT INTO docs (id, data) VALUES \
		 (1, JSONB '{\"a\": 1, \"tags\": [\"rust\", \"sql\"], \"nested\": {\"x\": 10}}'), \
		 (2, JSONB '{\"b\": 2, \"tags\": [\"go\"]}')",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r = query(
		&mut stream,
		"SELECT id FROM docs WHERE data @> '{\"a\": 1, \"tags\": [\"sql\"]}' ORDER BY id",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("1".to_owned())]]);

	let r = query(&mut stream, "SELECT id FROM docs WHERE '{\"b\": 2}'::jsonb <@ data ORDER BY id")
		.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("2".to_owned())]]);

	let r = query(
		&mut stream,
		"SELECT data ? 'a', data ?| '{z,a}', data ?& '{a,tags}', data ?& '{a,missing}' \
		 FROM docs WHERE id = 1",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![
			Some("t".to_owned()),
			Some("t".to_owned()),
			Some("t".to_owned()),
			Some("f".to_owned()),
		]]
	);

	// PG rule: {"tags":["rust","sql"]} @> {"tags":"sql"} is false, while {"tags":["sql"]} is true.
	let r = query(
		&mut stream,
		"SELECT data @> '{\"tags\": \"sql\"}', data @> '{\"tags\": [\"sql\"]}' \
		 FROM docs WHERE id = 1",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("f".to_owned()), Some("t".to_owned())]]);

	// jsonb_set updates nested key and honours create_if_missing.
	let r = query(
		&mut stream,
		"SELECT jsonb_set(data, '{nested,x}', '99') -> 'nested' ->> 'x', \
		        jsonb_set(data, '{missing}', '1', false) ? 'missing', \
		        jsonb_set(data, '{added}', '1', true) ? 'added' \
		 FROM docs WHERE id = 1",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![Some("99".to_owned()), Some("f".to_owned()), Some("t".to_owned()),]]
	);

	// Geometry @> remains refused with 0A000.
	let r = query(&mut stream, "SELECT '((0,0),(2,2))'::box @> '(1,1)'::point").await;
	assert_eq!(r.error.as_ref().map(|e| e.0.as_str()), Some("0A000"), "{:?}", r.error);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_lateral_srfs_array_constructor_and_write_like() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// 3-arg generate_series (positive step, negative step, zero-step error).
	let r = query(&mut stream, "SELECT g FROM generate_series(1, 10, 4) AS g").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![Some("1".into())], vec![Some("5".into())], vec![Some("9".into())]]
	);

	let r = query(&mut stream, "SELECT g FROM generate_series(3, 1, -1) AS g").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![Some("3".into())], vec![Some("2".into())], vec![Some("1".into())]]
	);

	let r = query(&mut stream, "SELECT g FROM generate_series(1, 3, 0) AS g").await;
	assert!(r.error.is_some(), "step 0 must fail");

	// ARRAY[...] constructor in INSERT, SELECT, containment, and LATERAL unnest.
	let r = query(
		&mut stream,
		"CREATE TABLE items (id int PRIMARY KEY, name text NOT NULL, tags text[], payload jsonb)",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);

	let r = query(
		&mut stream,
		"INSERT INTO items (id, name, tags, payload) VALUES \
		 (1, 'Alpha', ARRAY['rust', 'sql'], JSONB '{\"k1\": \"v1\", \"k2\": 2}'), \
		 (2, 'Beta', ARRAY[]::text[], JSONB '{\"solo\": \"yes\"}')",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);

	// Containment with ARRAY[...].
	let r = query(&mut stream, "SELECT id FROM items WHERE tags @> ARRAY['sql']").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("1".into())]]);

	// Implicit LATERAL unnest drops empty-array row; LEFT JOIN LATERAL preserves it with NULL.
	let r = query(
		&mut stream,
		"SELECT items.id, t.tag, t.ord \
		 FROM items, LATERAL unnest(items.tags) WITH ORDINALITY AS t(tag, ord) \
		 ORDER BY items.id, t.ord",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![
			vec![Some("1".into()), Some("rust".into()), Some("1".into())],
			vec![Some("1".into()), Some("sql".into()), Some("2".into())],
		]
	);

	let r = query(
		&mut stream,
		"SELECT items.id, t.tag \
		 FROM items LEFT JOIN LATERAL unnest(items.tags) AS t(tag) ON TRUE \
		 ORDER BY items.id, t.tag",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![
			vec![Some("1".into()), Some("rust".into())],
			vec![Some("1".into()), Some("sql".into())],
			vec![Some("2".into()), None],
		]
	);

	// LATERAL jsonb_each_text & jsonb_array_elements_text.
	let r = query(
		&mut stream,
		"SELECT items.id, kv.k, kv.v \
		 FROM items, LATERAL jsonb_each_text(items.payload) AS kv(k, v) \
		 ORDER BY items.id, kv.k",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![
			vec![Some("1".into()), Some("k1".into()), Some("v1".into())],
			vec![Some("1".into()), Some("k2".into()), Some("2".into())],
			vec![Some("2".into()), Some("solo".into()), Some("yes".into())],
		]
	);

	let r = query(
		&mut stream,
		"SELECT e.val, e.ord \
		 FROM jsonb_array_elements_text('[\"x\", \"y\"]'::jsonb) WITH ORDINALITY AS e(val, ord)",
	)
	.await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(
		r.rows,
		vec![vec![Some("x".into()), Some("1".into())], vec![Some("y".into()), Some("2".into())],]
	);

	// LIKE / ILIKE in UPDATE and DELETE.
	let r =
		query(&mut stream, "UPDATE items SET name = 'AlphaUpdated' WHERE name LIKE 'Alp%'").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	let r = query(&mut stream, "DELETE FROM items WHERE name ILIKE 'beta'").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	let r = query(&mut stream, "SELECT id, name FROM items ORDER BY id").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	assert_eq!(r.rows, vec![vec![Some("1".into()), Some("AlphaUpdated".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_advisory_xact_and_shared_locks() {
	let (addr, shutdown) = start().await;
	let mut s1 = connect(addr).await;
	let mut s2 = connect(addr).await;

	// Transaction-level exclusive lock blocks another session until COMMIT and cannot be
	// manually released with pg_advisory_unlock.
	let r = query(&mut s1, "BEGIN").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	let r = query(&mut s1, "SELECT pg_try_advisory_xact_lock(99)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);
	let r = query(&mut s2, "SELECT pg_try_advisory_lock(99)").await;
	assert_eq!(r.rows, vec![vec![Some("f".into())]]);
	let r = query(&mut s1, "SELECT pg_advisory_unlock(99)").await;
	assert_eq!(r.rows, vec![vec![Some("f".into())]]);
	let r = query(&mut s2, "SELECT pg_try_advisory_lock(99)").await;
	assert_eq!(r.rows, vec![vec![Some("f".into())]]);
	let r = query(&mut s1, "COMMIT").await;
	assert!(r.error.is_none(), "{:?}", r.error);
	let r = query(&mut s2, "SELECT pg_try_advisory_lock(99)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);
	let r = query(&mut s2, "SELECT pg_advisory_unlock(99)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);

	// Shared locks allow concurrent readers and block exclusive writers.
	let r = query(&mut s1, "SELECT pg_try_advisory_lock_shared(77)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);
	let r = query(&mut s2, "SELECT pg_try_advisory_lock_shared(77)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);
	let r = query(&mut s2, "SELECT pg_try_advisory_lock(77)").await;
	assert_eq!(r.rows, vec![vec![Some("f".into())]]);
	let r = query(&mut s1, "SELECT pg_advisory_unlock_shared(77)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);
	let r = query(&mut s2, "SELECT pg_try_advisory_lock(77)").await;
	assert_eq!(r.rows, vec![vec![Some("t".into())]]);

	shutdown.cancel();
}

/// The single value `sql` answers on `stream`, which must not fail.
async fn scalar(stream: &mut TcpStream, sql: &str) -> String {
	let r = query(stream, sql).await;
	assert!(r.error.is_none(), "{sql}: {:?}", r.error);
	r.rows.first().and_then(|row| row.first().cloned().flatten()).unwrap_or_default()
}

/// Whether `stream` can take advisory `key` at session level; when it can, it gives it back.
async fn advisory_free(stream: &mut TcpStream, key: i32) -> bool {
	let took = scalar(stream, &format!("SELECT pg_try_advisory_lock({key})")).await == "t";
	if took {
		assert_eq!(scalar(stream, &format!("SELECT pg_advisory_unlock({key})")).await, "t");
	}
	took
}

/// A rollback to a savepoint releases the transaction-level advisory locks taken after it, and
/// only those: a hold taken before it, or in a released inner savepoint, stays, and a
/// session-level lock or unlock is not rolled back.
#[tokio::test]
async fn pg_advisory_xact_locks_roll_back_with_a_savepoint() {
	let (addr, shutdown) = start().await;
	let mut s1 = connect(addr).await;
	let mut s2 = connect(addr).await;

	scalar(&mut s1, "BEGIN").await;

	// Taken after the savepoint, exclusive or shared: released by the rollback to it.
	scalar(&mut s1, "SAVEPOINT a").await;
	assert_eq!(scalar(&mut s1, "SELECT pg_try_advisory_xact_lock(1)").await, "t");
	assert_eq!(scalar(&mut s1, "SELECT pg_try_advisory_xact_lock_shared(5)").await, "t");
	assert!(!advisory_free(&mut s2, 1).await);
	assert!(!advisory_free(&mut s2, 5).await);
	scalar(&mut s1, "ROLLBACK TO SAVEPOINT a").await;
	assert!(advisory_free(&mut s2, 1).await);
	assert!(advisory_free(&mut s2, 5).await);

	// Taken before and again after the savepoint: the earlier hold stays.
	assert_eq!(scalar(&mut s1, "SELECT pg_try_advisory_xact_lock(2)").await, "t");
	scalar(&mut s1, "SAVEPOINT b").await;
	assert_eq!(scalar(&mut s1, "SELECT pg_try_advisory_xact_lock(2)").await, "t");
	scalar(&mut s1, "ROLLBACK TO SAVEPOINT b").await;
	assert!(!advisory_free(&mut s2, 2).await);

	// Taken in a released inner savepoint: it belongs to the enclosing one.
	scalar(&mut s1, "SAVEPOINT c").await;
	assert_eq!(scalar(&mut s1, "SELECT pg_try_advisory_xact_lock(6)").await, "t");
	scalar(&mut s1, "RELEASE SAVEPOINT c").await;
	scalar(&mut s1, "SAVEPOINT d").await;
	assert_eq!(scalar(&mut s1, "SELECT pg_try_advisory_xact_lock(7)").await, "t");
	scalar(&mut s1, "ROLLBACK TO SAVEPOINT d").await;
	assert!(!advisory_free(&mut s2, 6).await);
	assert!(advisory_free(&mut s2, 7).await);

	// Session level: a lock taken after the savepoint is kept, and an unlock made after it stays
	// in effect.
	scalar(&mut s1, "SELECT pg_advisory_lock(3)").await;
	scalar(&mut s1, "SAVEPOINT e").await;
	scalar(&mut s1, "SELECT pg_advisory_lock(4)").await;
	assert_eq!(scalar(&mut s1, "SELECT pg_advisory_unlock(3)").await, "t");
	scalar(&mut s1, "ROLLBACK TO SAVEPOINT e").await;
	assert!(advisory_free(&mut s2, 3).await);
	assert!(!advisory_free(&mut s2, 4).await);

	// The block's end releases its transaction-level locks, not the session-level one.
	scalar(&mut s1, "COMMIT").await;
	assert!(advisory_free(&mut s2, 2).await);
	assert!(advisory_free(&mut s2, 6).await);
	assert!(!advisory_free(&mut s2, 4).await);
	assert_eq!(scalar(&mut s1, "SELECT pg_advisory_unlock(4)").await, "t");
	assert!(advisory_free(&mut s2, 4).await);

	shutdown.cancel();
}
