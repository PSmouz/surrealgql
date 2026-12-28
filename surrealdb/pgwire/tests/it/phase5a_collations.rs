//! End-to-end PostgreSQL wire tests for Phase 5A.3 (Collations):
//! - `citext` columns (`AsCi`: accent-sensitive, case-insensitive) support `=`, `<`/`>`, `ORDER
//!   BY`, `GROUP BY`, `MIN`/`MAX`, `UNIQUE` (`23505`), literal & prepared `$1` `IndexScan`, and
//!   explicit `COLLATE "C"` overrides.
//! - Explicit column & expression collations (`und-u-ks-level1` accent+case-insensitive,
//!   `und-x-icu` UCA root order) enforce collation semantics, build expression-backed indexes
//!   transparently surfaced as plain column indexes in `pg_index` / `pg_indexes`, and survive
//!   `ALTER TABLE ... RENAME COLUMN`.
//! - `pg_collation` and `information_schema.columns.collation_name` expose supported collations,
//!   while unsupported collations and conflicting explicit collations fail loudly.

use std::net::SocketAddr;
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

async fn start() -> (SocketAddr, CancellationToken) {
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

fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

fn frame(kind: u8, body: &[u8]) -> BytesMut {
	let mut packet = BytesMut::new();
	packet.put_u8(kind);
	packet.put_i32((body.len() + 4) as i32);
	packet.put_slice(body);
	packet
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Cell>>,
	error: Option<(String, String)>,
}

async fn read_reply(stream: &mut TcpStream, label: &str) -> Reply {
	let mut reply = Reply::default();
	timeout(Duration::from_secs(15), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'D' => {
					let count = cur.get_i16();
					let mut row = Vec::with_capacity(count as usize);
					for _ in 0..count {
						let len = cur.get_i32();
						row.push((len >= 0).then(|| {
							let cell = String::from_utf8_lossy(&cur[..len as usize]).into_owned();
							cur.advance(len as usize);
							cell
						}));
					}
					reply.rows.push(row);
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
					reply.error = Some((code, msg));
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{label} timed out"));
	reply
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
	stream.write_i32(body.len() as i32 + 4).await.expect("startup length");
	stream.write_all(&body).await.expect("startup");
	let reply = read_reply(&mut stream, "startup").await;
	assert!(reply.error.is_none(), "startup failed: {:?}", reply.error);
	stream
}

async fn run_raw(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_all(&frame(b'Q', &text)).await.expect("query");
	read_reply(stream, sql).await
}

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let reply = run_raw(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("expected ok for `{sql}`, got {code}: {msg}");
	}
	reply.rows
}

async fn explain_text(stream: &mut TcpStream, sql: &str) -> String {
	let rows = run_ok(stream, &format!("EXPLAIN {sql}")).await;
	rows.into_iter().filter_map(|mut r| r.pop().flatten()).collect::<Vec<_>>().join("\n")
}

async fn parse(stream: &mut TcpStream, stmt: &str, sql: &str) {
	let mut body = BytesMut::new();
	body.put_slice(stmt.as_bytes());
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	stream.write_all(&frame(b'P', &body)).await.expect("parse");
	stream.write_all(&frame(b'S', &[])).await.expect("sync");
	let reply = read_reply(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("parse failed for `{sql}`: {code}: {msg}");
	}
}

async fn bind_execute(
	stream: &mut TcpStream,
	stmt: &str,
	params: &[Option<&str>],
) -> Vec<Vec<Cell>> {
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_slice(stmt.as_bytes());
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for param in params {
		match param {
			Some(text) => {
				bind.put_i32(text.len() as i32);
				bind.put_slice(text.as_bytes());
			}
			None => bind.put_i32(-1),
		}
	}
	bind.put_i16(0);

	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);

	for pkt in [frame(b'B', &bind), frame(b'E', &execute), frame(b'S', &[])] {
		stream.write_all(&pkt).await.expect("bind/execute");
	}
	let reply = read_reply(stream, stmt).await;
	if let Some((code, msg)) = reply.error {
		panic!("execute failed for `{stmt}` with {params:?}: {code}: {msg}");
	}
	reply.rows
}

#[tokio::test]
async fn citext_equality_ordering_grouping_uniqueness_and_index_scan() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(&mut stream, "CREATE TABLE users (id int PRIMARY KEY, email citext UNIQUE)").await;
	run_ok(
		&mut stream,
		"INSERT INTO users (id, email) VALUES \
		 (1, 'Alice@Example.com'), \
		 (2, 'bob@example.com'), \
		 (3, 'Café@example.com'), \
		 (4, NULL)",
	)
	.await;

	// Case-insensitive uniqueness rejects mixed-case duplicates with 23505.
	let dup =
		run_raw(&mut stream, "INSERT INTO users (id, email) VALUES (5, 'ALICE@example.com')").await;
	let (code, _) = dup.error.expect("case-insensitive duplicate must fail");
	assert_eq!(code, "23505");

	// NULLs remain distinct in a UNIQUE index.
	run_ok(&mut stream, "INSERT INTO users (id, email) VALUES (6, NULL)").await;

	// Literal equality lookup preserves original spelling and hits IndexScan.
	let found =
		run_ok(&mut stream, "SELECT id, email FROM users WHERE email = 'alice@EXAMPLE.COM'").await;
	assert_eq!(found, vec![vec![Some("1".into()), Some("Alice@Example.com".into())]]);

	let plan =
		explain_text(&mut stream, "SELECT id, email FROM users WHERE email = 'alice@EXAMPLE.COM'")
			.await;
	assert!(plan.contains("IndexScan"), "expected IndexScan for citext lookup, got:\n{plan}");

	// Prepared statement parameter lookup hits IndexScan and matches case-insensitively.
	parse(&mut stream, "by_email", "SELECT id, email FROM users WHERE email = $1").await;
	let prep = bind_execute(&mut stream, "by_email", &[Some("ALICE@example.com")]).await;
	assert_eq!(prep, vec![vec![Some("1".into()), Some("Alice@Example.com".into())]]);

	parse(&mut stream, "explain_by_email", "EXPLAIN SELECT id FROM users WHERE email = $1").await;
	let prep_rows =
		bind_execute(&mut stream, "explain_by_email", &[Some("ALICE@example.com")]).await;
	let prep_plan =
		prep_rows.into_iter().filter_map(|mut r| r.pop().flatten()).collect::<Vec<_>>().join("\n");
	assert!(
		prep_plan.contains("IndexScan"),
		"expected IndexScan for prepared citext lookup, got:\n{prep_plan}"
	);

	// citext is accent-sensitive (`AsCi`): 'cafe' != 'Café', 'CAFÉ' == 'Café'.
	let no_accent =
		run_ok(&mut stream, "SELECT id FROM users WHERE email = 'cafe@example.com'").await;
	assert!(no_accent.is_empty());
	let with_accent =
		run_ok(&mut stream, "SELECT id FROM users WHERE email = 'CAFÉ@example.com'").await;
	assert_eq!(with_accent, vec![vec![Some("3".into())]]);

	// Explicit COLLATE "C" overrides the column's citext collation to binary order.
	let binary_miss =
		run_ok(&mut stream, "SELECT id FROM users WHERE email COLLATE \"C\" = 'alice@example.com'")
			.await;
	assert!(binary_miss.is_empty());
	let binary_hit =
		run_ok(&mut stream, "SELECT id FROM users WHERE email COLLATE \"C\" = 'Alice@Example.com'")
			.await;
	assert_eq!(binary_hit, vec![vec![Some("1".into())]]);

	// ORDER BY and MIN/MAX follow citext order and return original spellings.
	let ordered =
		run_ok(&mut stream, "SELECT email FROM users WHERE email IS NOT NULL ORDER BY email ASC")
			.await;
	assert_eq!(
		ordered,
		vec![
			vec![Some("Alice@Example.com".into())],
			vec![Some("bob@example.com".into())],
			vec![Some("Café@example.com".into())],
		]
	);

	let extremes = run_ok(&mut stream, "SELECT MIN(email), MAX(email) FROM users").await;
	assert_eq!(
		extremes,
		vec![vec![Some("Alice@Example.com".into()), Some("Café@example.com".into())]]
	);

	// GROUP BY merges case variants into one group.
	run_ok(&mut stream, "CREATE TABLE tags (id int PRIMARY KEY, tag citext)").await;
	run_ok(&mut stream, "INSERT INTO tags (id, tag) VALUES (1, 'Rust'), (2, 'rust'), (3, 'SQL')")
		.await;
	let grouped =
		run_ok(&mut stream, "SELECT COUNT(*) AS cnt FROM tags GROUP BY tag ORDER BY cnt DESC")
			.await;
	assert_eq!(grouped, vec![vec![Some("2".into())], vec![Some("1".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn explicit_column_collations_icu_level1_rename_and_catalog() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run_ok(
		&mut stream,
		"CREATE TABLE words (\
		   id int PRIMARY KEY, \
		   label text COLLATE \"und-u-ks-level1\", \
		   icu_word text COLLATE \"und-x-icu\"\
		 )",
	)
	.await;
	run_ok(&mut stream, "CREATE INDEX idx_label ON words (label)").await;
	run_ok(
		&mut stream,
		"INSERT INTO words (id, label, icu_word) VALUES \
		 (1, 'café', 'Á'), \
		 (2, 'Straße', 'a'), \
		 (3, 'apple', 'b'), \
		 (4, 'Zebra', 'A'), \
		 (5, 'banana', 'á')",
	)
	.await;

	// Accent- and case-insensitive lookup on und-u-ks-level1 hits IndexScan.
	let cafe = run_ok(&mut stream, "SELECT id, label FROM words WHERE label = 'CAFE'").await;
	assert_eq!(cafe, vec![vec![Some("1".into()), Some("café".into())]]);
	let strasse = run_ok(&mut stream, "SELECT id, label FROM words WHERE label = 'strasse'").await;
	assert_eq!(strasse, vec![vec![Some("2".into()), Some("Straße".into())]]);

	let plan = explain_text(&mut stream, "SELECT id FROM words WHERE label = 'CAFE'").await;
	assert!(plan.contains("IndexScan"), "expected IndexScan for collated index, got:\n{plan}");

	// UCA root order (`und-x-icu`): a < A < á < Á < b.
	let icu = run_ok(&mut stream, "SELECT icu_word FROM words ORDER BY icu_word ASC").await;
	assert_eq!(
		icu,
		vec![
			vec![Some("a".into())],
			vec![Some("A".into())],
			vec![Some("á".into())],
			vec![Some("Á".into())],
			vec![Some("b".into())],
		]
	);

	// Renaming a collated column preserves collation metadata and its collated index.
	run_ok(&mut stream, "ALTER TABLE words RENAME COLUMN label TO tag_label").await;
	let after_rename =
		run_ok(&mut stream, "SELECT id, tag_label FROM words WHERE tag_label = 'CAFE'").await;
	assert_eq!(after_rename, vec![vec![Some("1".into()), Some("café".into())]]);
	let plan_after =
		explain_text(&mut stream, "SELECT id FROM words WHERE tag_label = 'CAFE'").await;
	assert!(
		plan_after.contains("IndexScan"),
		"expected IndexScan after renaming collated column, got:\n{plan_after}"
	);

	// pg_collation lists the supported ICU and UTF-8 collations.
	let colls = run_ok(
		&mut stream,
		"SELECT collname FROM pg_collation \
		 WHERE collname IN ('C.UTF-8', 'und-u-ks-level1', 'und-x-icu') \
		 ORDER BY collname",
	)
	.await;
	assert_eq!(
		colls,
		vec![
			vec![Some("C.UTF-8".into())],
			vec![Some("und-u-ks-level1".into())],
			vec![Some("und-x-icu".into())],
		]
	);

	// information_schema.columns reports declared collation names.
	let info_cols = run_ok(
		&mut stream,
		"SELECT column_name, collation_name FROM information_schema.columns \
		 WHERE table_name = 'words' AND column_name IN ('icu_word', 'tag_label') \
		 ORDER BY column_name",
	)
	.await;
	assert_eq!(
		info_cols,
		vec![
			vec![Some("icu_word".into()), Some("und-x-icu".into())],
			vec![Some("tag_label".into()), Some("und-u-ks-level1".into())],
		]
	);

	// pg_indexes surfaces the collation-backed index transparently on `tag_label`.
	let idx_def = run_ok(
		&mut stream,
		"SELECT indexdef FROM pg_indexes WHERE tablename = 'words' AND indexname = 'idx_label'",
	)
	.await;
	assert_eq!(idx_def.len(), 1);
	let def_text = idx_def[0][0].as_deref().expect("indexdef");
	assert!(def_text.contains("(tag_label)"), "unexpected indexdef: {def_text}");
	assert!(!def_text.contains("collation_key"), "internal wrapper leaked: {def_text}");

	shutdown.cancel();
}

#[tokio::test]
async fn unsupported_collations_and_conflicts_refused_loudly() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	let ddl_err = run_raw(&mut stream, "CREATE TABLE bad (name text COLLATE \"de_DE\")").await;
	let (code, _) = ddl_err.error.expect("unknown column collation must fail");
	assert_eq!(code, "0A000");

	let expr_err = run_raw(&mut stream, "SELECT 'a' COLLATE \"de_DE\"").await;
	let (code, _) = expr_err.error.expect("unknown expression collation must fail");
	assert_eq!(code, "0A000");

	let conflict =
		run_raw(&mut stream, "SELECT 'a' COLLATE \"und-u-ks-level1\" = 'a' COLLATE \"C\"").await;
	assert!(conflict.error.is_some(), "conflicting explicit collations must fail");

	shutdown.cancel();
}
