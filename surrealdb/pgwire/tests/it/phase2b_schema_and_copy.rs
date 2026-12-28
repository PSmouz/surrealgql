//! End-to-end PostgreSQL wire tests for Phase 2B-1:
//! - Percent-encoded `ns%2Fdb` startup database parameter
//! - Typed `COPY FROM STDIN` (text & CSV, preserving text `'true'`/`'123'`, `uuid`, `numeric`,
//!   `jsonb`, `bytea`, `date`, `timestamp`, `timestamptz`, schema-qualified targets)
//! - `pgcrypto` extension (`digest`, `hmac`, `gen_random_bytes`) + `encode`/`decode`
//! - `ALTER COLUMN ... [SET DATA] TYPE ... [USING ...]` and `ADD COLUMN ... [NOT NULL] DEFAULT`
//!   backfilling existing rows
//! - D5 PostgreSQL schemas (`CREATE SCHEMA`, `DROP SCHEMA [CASCADE|RESTRICT]`, `pg_namespace`,
//!   `information_schema.schemata`, `pg_class`, `information_schema.tables`/`columns`)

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

async fn connect_with_db(addr: std::net::SocketAddr, database: &str) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (key, value) in [("user", "root"), ("database", database), ("options", "-c dialect=pgsql")]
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

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	connect_with_db(addr, "test/test").await
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	tags: Vec<String>,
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

fn parse_data_row(payload: &[u8]) -> Vec<Option<String>> {
	let mut cur = payload;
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
	row
}

async fn simple(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut msg = BytesMut::new();
	msg.put_u8(b'Q');
	msg.put_i32((4 + sql.len() + 1) as i32);
	msg.put_slice(sql.as_bytes());
	msg.put_u8(0);
	stream.write_all(&msg).await.expect("write query");
	let mut reply = Reply::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			if kind == b'D' {
				reply.rows.push(parse_data_row(&payload));
			} else if kind == b'C' {
				let tag = String::from_utf8_lossy(&payload).trim_end_matches('\0').to_owned();
				reply.tags.push(tag);
			} else if kind == b'E' {
				reply.error = Some(parse_error(&payload));
			} else if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("query completes");
	reply
}

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let reply = simple(stream, sql).await;
	assert!(reply.error.is_none(), "query `{sql}` failed: {:?}", reply.error);
	reply.rows
}

async fn run_err(stream: &mut TcpStream, sql: &str) -> (String, String) {
	let reply = simple(stream, sql).await;
	reply.error.unwrap_or_else(|| panic!("expected `{sql}` to fail, got rows: {:?}", reply.rows))
}

async fn copy_from_stdin(stream: &mut TcpStream, sql: &str, data: &[u8]) -> Reply {
	let mut msg = BytesMut::new();
	msg.put_u8(b'Q');
	msg.put_i32((4 + sql.len() + 1) as i32);
	msg.put_slice(sql.as_bytes());
	msg.put_u8(0);
	stream.write_all(&msg).await.expect("write copy query");

	let (kind, payload) = read_message(stream).await;
	assert_eq!(
		kind,
		b'G',
		"expected CopyInResponse (G), got {} ({})",
		kind as char,
		String::from_utf8_lossy(&payload)
	);

	// Send CopyData + CopyDone
	let mut wire = BytesMut::new();
	wire.put_u8(b'd');
	wire.put_i32((4 + data.len()) as i32);
	wire.put_slice(data);
	wire.put_u8(b'c');
	wire.put_i32(4);
	stream.write_all(&wire).await.expect("write copy data");

	let mut reply = Reply::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			if kind == b'C' {
				let tag = String::from_utf8_lossy(&payload).trim_end_matches('\0').to_owned();
				reply.tags.push(tag);
			} else if kind == b'E' {
				reply.error = Some(parse_error(&payload));
			} else if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("copy completes");
	reply
}

#[tokio::test]
async fn percent_encoded_ns_db_startup_param_connects() {
	let (addr, shutdown) = start().await;
	let mut stream = connect_with_db(addr, "test%2Ftest").await;
	let rows = run_ok(&mut stream, "SELECT current_database()").await;
	assert_eq!(rows, vec![vec![Some("test".to_owned())]]);
	shutdown.cancel();
}

#[tokio::test]
async fn pgcrypto_and_encode_decode_work_end_to_end() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(&mut stream, "CREATE EXTENSION IF NOT EXISTS pgcrypto").await;

	let rows = run_ok(
		&mut stream,
		"SELECT \
		 encode(digest('abc', 'md5'), 'hex'), \
		 encode(digest('abc', 'sha256'), 'hex'), \
		 encode(hmac('hello', 'secret', 'sha256'), 'hex'), \
		 octet_length(gen_random_bytes(16)), \
		 encode(decode('68656c6c6f', 'hex'), 'escape'), \
		 encode(decode('aGVsbG8=', 'base64'), 'escape')",
	)
	.await;
	assert_eq!(
		rows,
		vec![vec![
			Some("900150983cd24fb0d6963f7d28e17f72".to_owned()),
			Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".to_owned()),
			Some("88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b".to_owned()),
			Some("16".to_owned()),
			Some("hello".to_owned()),
			Some("hello".to_owned()),
		]]
	);

	// Entropy: two gen_random_bytes calls produce distinct values
	let rand_rows = run_ok(
		&mut stream,
		"SELECT encode(gen_random_bytes(16), 'hex') <> encode(gen_random_bytes(16), 'hex')",
	)
	.await;
	assert_eq!(rand_rows, vec![vec![Some("t".to_owned())]]);

	// Invalid hash algorithm fails
	let (_code, msg) = run_err(&mut stream, "SELECT digest('abc', 'unknown_alg')").await;
	assert!(msg.contains("No such hash algorithm"), "unexpected error: {msg}");

	shutdown.cancel();
}

#[tokio::test]
async fn typed_copy_from_stdin_preserves_text_and_typed_columns() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE typed_copy (\
		 id integer PRIMARY KEY, \
		 label text NOT NULL, \
		 flag boolean, \
		 amount numeric(10, 2), \
		 uid uuid, \
		 meta jsonb, \
		 payload bytea\
		)",
	)
	.await;

	let copy_data = concat!(
		"1\ttrue\tt\t12.34\t550e8400-e29b-41d4-a716-446655440000\t{\"k\":1}\t\\\\xdeadbeef\n",
		"2\t007\tf\t99.50\t\\N\t[1,2]\t\\N\n",
		"3\t12345\t\\N\t0.00\t\\N\t\\N\t\\\\x6869\n",
		"\\.\n",
	);
	let reply = copy_from_stdin(
		&mut stream,
		"COPY typed_copy (id, label, flag, amount, uid, meta, payload) FROM STDIN",
		copy_data.as_bytes(),
	)
	.await;
	assert!(reply.error.is_none(), "COPY failed: {:?}", reply.error);
	assert_eq!(reply.tags, vec!["COPY 3"]);

	let rows = run_ok(
		&mut stream,
		"SELECT id, label, flag, amount, uid, meta->>'k', encode(payload, 'hex') \
		 FROM typed_copy ORDER BY id",
	)
	.await;
	assert_eq!(
		rows,
		vec![
			vec![
				Some("1".to_owned()),
				Some("true".to_owned()),
				Some("t".to_owned()),
				Some("12.34".to_owned()),
				Some("550e8400-e29b-41d4-a716-446655440000".to_owned()),
				Some("1".to_owned()),
				Some("deadbeef".to_owned()),
			],
			vec![
				Some("2".to_owned()),
				Some("007".to_owned()),
				Some("f".to_owned()),
				Some("99.50".to_owned()),
				None,
				None,
				None,
			],
			vec![
				Some("3".to_owned()),
				Some("12345".to_owned()),
				None,
				Some("0.00".to_owned()),
				None,
				None,
				Some("6869".to_owned()),
			],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn alter_column_set_data_type_using_and_add_column_default_backfill() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(&mut stream, "CREATE TABLE items (id integer PRIMARY KEY, raw text, qty integer)").await;
	run_ok(&mut stream, "INSERT INTO items (id, raw, qty) VALUES (1, '10', 2), (2, '25', 4)").await;

	// ADD COLUMN ... NOT NULL DEFAULT backfills existing rows (both literal and volatile defaults)
	run_ok(&mut stream, "ALTER TABLE items ADD COLUMN status text NOT NULL DEFAULT 'active'").await;
	run_ok(&mut stream, "ALTER TABLE items ADD COLUMN score integer DEFAULT 7").await;
	run_ok(&mut stream, "ALTER TABLE items ADD COLUMN tok uuid NOT NULL DEFAULT gen_random_uuid()")
		.await;
	let rows = run_ok(&mut stream, "SELECT id, status, score FROM items ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".to_owned()), Some("active".to_owned()), Some("7".to_owned())],
			vec![Some("2".to_owned()), Some("active".to_owned()), Some("7".to_owned())],
		]
	);
	let tok_rows =
		run_ok(&mut stream, "SELECT count(DISTINCT tok) FROM items WHERE tok IS NOT NULL").await;
	assert_eq!(tok_rows, vec![vec![Some("2".to_owned())]]);

	// ALTER COLUMN ... SET DATA TYPE ... USING <expr>
	run_ok(
		&mut stream,
		"ALTER TABLE items ALTER COLUMN raw SET DATA TYPE integer USING (raw::integer * qty)",
	)
	.await;
	let rows = run_ok(&mut stream, "SELECT id, raw FROM items ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".to_owned()), Some("20".to_owned())],
			vec![Some("2".to_owned()), Some("100".to_owned())],
		]
	);

	// ALTER COLUMN ... TYPE text (without USING) converts existing values
	run_ok(&mut stream, "ALTER TABLE items ALTER COLUMN raw TYPE text").await;
	let rows = run_ok(&mut stream, "SELECT id, raw || '!' FROM items ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".to_owned()), Some("20!".to_owned())],
			vec![Some("2".to_owned()), Some("100!".to_owned())],
		]
	);

	// Bad conversion rolls back atomically (leaving existing values intact)
	run_ok(&mut stream, "UPDATE items SET raw = 'not_a_number' WHERE id = 2").await;
	let (_code, _msg) =
		run_err(&mut stream, "ALTER TABLE items ALTER COLUMN raw TYPE integer USING raw::integer")
			.await;
	let rows = run_ok(&mut stream, "SELECT id, raw FROM items ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".to_owned()), Some("20".to_owned())],
			vec![Some("2".to_owned()), Some("not_a_number".to_owned())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn d5_schemas_create_introspect_and_drop_cascade() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Create schema and verify idempotency / duplicate rejection
	run_ok(&mut stream, "CREATE SCHEMA analytics").await;
	run_ok(&mut stream, "CREATE SCHEMA IF NOT EXISTS analytics").await;
	let (code, _) = run_err(&mut stream, "CREATE SCHEMA analytics").await;
	assert_eq!(code, "42P06", "duplicate schema must report 42P06");

	let (pub_code, _) = run_err(&mut stream, "CREATE SCHEMA public").await;
	assert_eq!(pub_code, "42P06", "duplicate public schema must report 42P06");
	run_ok(&mut stream, "CREATE SCHEMA IF NOT EXISTS public").await;

	// Visible in pg_namespace and information_schema.schemata
	let ns = run_ok(
		&mut stream,
		"SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname = 'analytics'",
	)
	.await;
	assert_eq!(ns, vec![vec![Some("analytics".to_owned())]]);
	let sch = run_ok(
		&mut stream,
		"SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'analytics'",
	)
	.await;
	assert_eq!(sch, vec![vec![Some("analytics".to_owned())]]);

	// Table inside schema is isolated from public and introspected under its schema
	run_ok(&mut stream, "CREATE TABLE public.events (id integer PRIMARY KEY, kind text)").await;
	run_ok(&mut stream, "CREATE TABLE analytics.events (id integer PRIMARY KEY, clicks integer)")
		.await;
	run_ok(&mut stream, "INSERT INTO public.events (id, kind) VALUES (1, 'signup')").await;
	run_ok(&mut stream, "INSERT INTO analytics.events (id, clicks) VALUES (1, 42)").await;

	let cls = run_ok(
		&mut stream,
		"SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
		 WHERE c.relname = 'events' ORDER BY n.nspname",
	)
	.await;
	assert_eq!(
		cls,
		vec![
			vec![Some("analytics".to_owned()), Some("events".to_owned())],
			vec![Some("public".to_owned()), Some("events".to_owned())],
		]
	);

	let cols = run_ok(
		&mut stream,
		"SELECT table_schema, table_name, column_name FROM information_schema.columns \
		 WHERE table_name = 'events' ORDER BY table_schema, ordinal_position",
	)
	.await;
	assert_eq!(
		cols,
		vec![
			vec![Some("analytics".to_owned()), Some("events".to_owned()), Some("id".to_owned())],
			vec![
				Some("analytics".to_owned()),
				Some("events".to_owned()),
				Some("clicks".to_owned()),
			],
			vec![Some("public".to_owned()), Some("events".to_owned()), Some("id".to_owned())],
			vec![Some("public".to_owned()), Some("events".to_owned()), Some("kind".to_owned())],
		]
	);

	// RESTRICT refuses non-empty user schema; CASCADE drops its tables and removes the schema
	let (_code, msg) = run_err(&mut stream, "DROP SCHEMA analytics").await;
	assert!(msg.contains("CASCADE"), "expected CASCADE hint: {msg}");

	run_ok(&mut stream, "DROP SCHEMA analytics CASCADE").await;
	let ns_after = run_ok(
		&mut stream,
		"SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname = 'analytics'",
	)
	.await;
	assert!(ns_after.is_empty(), "analytics schema should be gone: {ns_after:?}");

	// public.events is untouched
	let pub_rows = run_ok(&mut stream, "SELECT id, kind FROM public.events").await;
	assert_eq!(pub_rows, vec![vec![Some("1".to_owned()), Some("signup".to_owned())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn copy_from_stdin_writes_the_sessions_temporary_table() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	let mut other = connect(addr).await;
	run_ok(&mut stream, "CREATE TABLE shadowed (id INT PRIMARY KEY)").await;
	run_ok(&mut stream, "INSERT INTO shadowed (id) VALUES (100)").await;
	run_ok(&mut stream, "CREATE TEMP TABLE shadowed (id INT PRIMARY KEY)").await;

	// The unqualified name and `pg_temp` both reach the temporary table, outside and
	// inside a transaction.
	let reply = copy_from_stdin(&mut stream, "COPY shadowed (id) FROM STDIN", b"1\n2\n\\.\n").await;
	assert!(reply.error.is_none(), "COPY failed: {:?}", reply.error);
	let reply =
		copy_from_stdin(&mut stream, "COPY pg_temp.shadowed (id) FROM STDIN", b"3\n\\.\n").await;
	assert!(reply.error.is_none(), "COPY failed: {:?}", reply.error);
	run_ok(&mut stream, "BEGIN").await;
	let reply = copy_from_stdin(&mut stream, "COPY shadowed (id) FROM STDIN", b"4\n\\.\n").await;
	assert!(reply.error.is_none(), "COPY failed: {:?}", reply.error);
	run_ok(&mut stream, "COMMIT").await;
	assert_eq!(
		run_ok(&mut stream, "SELECT id FROM shadowed ORDER BY id").await,
		vec![
			vec![Some("1".to_owned())],
			vec![Some("2".to_owned())],
			vec![Some("3".to_owned())],
			vec![Some("4".to_owned())],
		]
	);

	// The permanent table it shadows, which another session reads, is left alone.
	assert_eq!(
		run_ok(&mut stream, "SELECT id FROM public.shadowed").await,
		vec![vec![Some("100".to_owned())]]
	);
	assert_eq!(
		run_ok(&mut other, "SELECT id FROM shadowed").await,
		vec![vec![Some("100".to_owned())]]
	);

	// A `pg_temp` name that names no temporary table is refused.
	let reply = simple(&mut stream, "COPY pg_temp.missing (id) FROM STDIN").await;
	assert_eq!(reply.error.map(|(code, _)| code).as_deref(), Some("42P01"));
	shutdown.cancel();
}

#[tokio::test]
async fn copy_outside_a_transaction_applies_temporary_on_commit_actions() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run_ok(&mut stream, "CREATE TEMP TABLE copy_tmp (id INT PRIMARY KEY) ON COMMIT DELETE ROWS")
		.await;

	// A text COPY commits its own transaction, which empties the table.
	let reply = copy_from_stdin(&mut stream, "COPY copy_tmp (id) FROM STDIN", b"1\n2\n\\.\n").await;
	assert!(reply.error.is_none(), "COPY failed: {:?}", reply.error);
	assert_eq!(reply.tags, vec!["COPY 2"]);
	assert_eq!(
		run_ok(&mut stream, "SELECT COUNT(*) FROM copy_tmp").await,
		vec![vec![Some("0".to_owned())]]
	);

	// So does a binary COPY.
	let mut data = b"PGCOPY\n\xff\r\n\0".to_vec();
	data.extend_from_slice(&0i32.to_be_bytes());
	data.extend_from_slice(&0i32.to_be_bytes());
	for id in [3i32, 4] {
		data.extend_from_slice(&1i16.to_be_bytes());
		data.extend_from_slice(&4i32.to_be_bytes());
		data.extend_from_slice(&id.to_be_bytes());
	}
	data.extend_from_slice(&(-1i16).to_be_bytes());
	let reply =
		copy_from_stdin(&mut stream, "COPY copy_tmp (id) FROM STDIN (FORMAT binary)", &data).await;
	assert!(reply.error.is_none(), "binary COPY failed: {:?}", reply.error);
	assert_eq!(reply.tags, vec!["COPY 2"]);
	assert_eq!(
		run_ok(&mut stream, "SELECT COUNT(*) FROM copy_tmp").await,
		vec![vec![Some("0".to_owned())]]
	);

	// Inside a transaction the rows stay until it commits.
	run_ok(&mut stream, "BEGIN").await;
	let reply = copy_from_stdin(&mut stream, "COPY copy_tmp (id) FROM STDIN", b"5\n\\.\n").await;
	assert!(reply.error.is_none(), "COPY failed: {:?}", reply.error);
	assert_eq!(
		run_ok(&mut stream, "SELECT COUNT(*) FROM copy_tmp").await,
		vec![vec![Some("1".to_owned())]]
	);
	run_ok(&mut stream, "COMMIT").await;
	assert_eq!(
		run_ok(&mut stream, "SELECT COUNT(*) FROM copy_tmp").await,
		vec![vec![Some("0".to_owned())]]
	);
	shutdown.cancel();
}
