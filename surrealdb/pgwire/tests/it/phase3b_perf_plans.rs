//! PR-gated PostgreSQL wire tests for Phase 3B (`#7655` SQL performance parity):
//! - Prepared parameterised PK lookups (`WHERE session_id = $1`) hit 1-hop `RecordScan` and produce
//!   exact rows across repeated executions with distinct parameter values (and `NULL`).
//! - Prepared parameterised compound prefix + range queries (`WHERE website_id = $1 AND created_at
//!   >= $2 AND created_at <= $3` / `BETWEEN $2 AND $3`) hit `IndexScan` (never `TableScan`) and
//!   handle repeated executions, inverted ranges (`start > end`), and `NULL` parameters cleanly.
//! - Prepared single-column parameterised range queries (`WHERE created_at > $1`) and FK equality
//!   queries (`WHERE session_id = $1`) hit `IndexScan`.
//! - Joins against a table whose only index is a compound index `(website_id, created_at)` execute
//!   accurately with compound leading-column lookup.
//! - Bulk multi-row `INSERT` with secondary B-tree indexes maintains all indexes accurately via the
//!   direct plain-field extraction & cached index-shapes fast path.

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
	let reply = read_reply(&mut stream, "startup").await;
	assert!(reply.error.is_none(), "startup failed: {:?}", reply.error);
	stream
}

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_all(&frame(b'Q', &text)).await.expect("query");
	let reply = read_reply(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("expected ok for `{sql}`, got {code}: {msg}");
	}
	reply.rows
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
	bind.put_u8(0); // unnamed portal
	bind.put_slice(stmt.as_bytes());
	bind.put_u8(0);
	bind.put_i16(0); // all text parameter formats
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
	bind.put_i16(0); // all text result formats

	let mut execute = BytesMut::new();
	execute.put_u8(0); // unnamed portal
	execute.put_i32(0); // unlimited rows

	for pkt in [frame(b'B', &bind), frame(b'E', &execute), frame(b'S', &[])] {
		stream.write_all(&pkt).await.expect("bind/execute");
	}
	let reply = read_reply(stream, stmt).await;
	if let Some((code, msg)) = reply.error {
		panic!("execute failed for `{stmt}` with {params:?}: {code}: {msg}");
	}
	reply.rows
}

fn join_plan(rows: Vec<Vec<Cell>>) -> String {
	rows.into_iter().flatten().flatten().collect::<Vec<_>>().join("\n")
}

#[tokio::test]
async fn umami_prepared_pk_and_compound_index_plans_and_execution() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	let w1 = "11111111-1111-4111-8111-111111111111";
	let w2 = "22222222-2222-4222-8222-222222222222";
	let s1 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
	let s2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

	run_ok(
		&mut stream,
		"CREATE TABLE website (
			website_id uuid PRIMARY KEY,
			domain text NOT NULL
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE session (
			session_id uuid PRIMARY KEY,
			website_id uuid NOT NULL REFERENCES website(website_id),
			browser text NOT NULL
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE website_event (
			event_id uuid PRIMARY KEY,
			website_id uuid NOT NULL REFERENCES website(website_id),
			session_id uuid NOT NULL REFERENCES session(session_id),
			created_at timestamptz NOT NULL,
			url_path text NOT NULL
		)",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE INDEX website_event_website_id_created_at_idx \
		 ON website_event (website_id, created_at)",
	)
	.await;
	run_ok(&mut stream, "CREATE INDEX website_event_created_at_idx ON website_event (created_at)")
		.await;
	run_ok(&mut stream, "CREATE INDEX website_event_session_id_idx ON website_event (session_id)")
		.await;

	run_ok(
		&mut stream,
		&format!(
			"INSERT INTO website (website_id, domain) VALUES \
			 ('{w1}', 'alpha.example'), ('{w2}', 'beta.example')"
		),
	)
	.await;
	run_ok(
		&mut stream,
		&format!(
			"INSERT INTO session (session_id, website_id, browser) VALUES \
			 ('{s1}', '{w1}', 'firefox'), ('{s2}', '{w2}', 'chrome')"
		),
	)
	.await;

	// Bulk multi-row insert exercising secondary B-tree plain-field extraction + cached shapes.
	run_ok(
		&mut stream,
		&format!(
			"INSERT INTO website_event (event_id, website_id, session_id, created_at, url_path) VALUES \
			 ('00000001-0000-4000-8000-000000000001', '{w1}', '{s1}', '2026-01-01T10:00:00Z', '/home'), \
			 ('00000002-0000-4000-8000-000000000002', '{w1}', '{s1}', '2026-01-05T12:00:00Z', '/docs'), \
			 ('00000003-0000-4000-8000-000000000003', '{w1}', '{s1}', '2026-01-10T15:00:00Z', '/pricing'), \
			 ('00000004-0000-4000-8000-000000000004', '{w2}', '{s2}', '2026-01-05T12:00:00Z', '/beta'), \
			 ('00000005-0000-4000-8000-000000000005', '{w2}', '{s2}', '2026-01-20T18:00:00Z', '/blog')"
		),
	)
	.await;

	// 1. Prepared PK point lookup: repeated executions with distinct params & NULL, plus EXPLAIN
	// proving 1-hop RecordScan (never TableScan or IndexScan).
	parse(&mut stream, "pk_lookup", "SELECT browser FROM session WHERE session_id = $1").await;
	assert_eq!(
		bind_execute(&mut stream, "pk_lookup", &[Some(s1)]).await,
		vec![vec![Some("firefox".to_owned())]]
	);
	assert_eq!(
		bind_execute(&mut stream, "pk_lookup", &[Some(s2)]).await,
		vec![vec![Some("chrome".to_owned())]]
	);
	assert_eq!(
		bind_execute(&mut stream, "pk_lookup", &[Some("99999999-9999-4999-8999-999999999999")])
			.await,
		Vec::<Vec<Cell>>::new()
	);
	assert_eq!(bind_execute(&mut stream, "pk_lookup", &[None]).await, Vec::<Vec<Cell>>::new());

	parse(&mut stream, "explain_pk", "EXPLAIN SELECT browser FROM session WHERE session_id = $1")
		.await;
	let pk_plan = join_plan(bind_execute(&mut stream, "explain_pk", &[Some(s1)]).await);
	assert!(
		pk_plan.contains("RecordScan") || pk_plan.contains("RecordId"),
		"expected RecordScan for prepared PK lookup, got:\n{pk_plan}"
	);
	assert!(
		!pk_plan.contains("TableScan") && !pk_plan.contains("IndexScan"),
		"unexpected scan in prepared PK lookup:\n{pk_plan}"
	);

	// 2. Prepared compound prefix + range query (Umami core analytics shape):
	// EXPLAIN SELECT COUNT(*) must hit IndexCountScan (zero record fetches, never TableScan),
	// while EXPLAIN SELECT url_path must hit IndexScan on website_event_website_id_created_at_idx.
	let whole_count_plan =
		join_plan(run_ok(&mut stream, "EXPLAIN SELECT COUNT(*) FROM website_event").await);
	assert!(
		whole_count_plan.contains("CountScan") || whole_count_plan.contains("Count"),
		"expected CountScan for whole-table COUNT(*), got:\n{whole_count_plan}"
	);
	assert!(
		!whole_count_plan.contains("TableScan"),
		"unexpected TableScan for whole-table COUNT(*):\n{whole_count_plan}"
	);

	parse(
		&mut stream,
		"explain_compound",
		"EXPLAIN SELECT COUNT(*) FROM website_event \
		 WHERE website_id = $1 AND created_at >= $2 AND created_at <= $3",
	)
	.await;
	let compound_plan = join_plan(
		bind_execute(
			&mut stream,
			"explain_compound",
			&[Some(w1), Some("2026-01-01T00:00:00Z"), Some("2026-01-09T23:59:59Z")],
		)
		.await,
	);
	assert!(
		compound_plan.contains("IndexCountScan"),
		"expected IndexCountScan for prepared compound COUNT(*), got:\n{compound_plan}"
	);
	assert!(
		!compound_plan.contains("TableScan") && !compound_plan.contains("IndexScan"),
		"unexpected record-fetching scan for prepared compound COUNT(*):\n{compound_plan}"
	);

	parse(
		&mut stream,
		"explain_compound_rows",
		"EXPLAIN SELECT url_path FROM website_event \
		 WHERE website_id = $1 AND created_at >= $2 AND created_at <= $3",
	)
	.await;
	let compound_rows_plan = join_plan(
		bind_execute(
			&mut stream,
			"explain_compound_rows",
			&[Some(w1), Some("2026-01-01T00:00:00Z"), Some("2026-01-09T23:59:59Z")],
		)
		.await,
	);
	assert!(
		compound_rows_plan.contains("IndexScan")
			&& compound_rows_plan.contains("website_event_website_id_created_at_idx"),
		"expected compound IndexScan on website_event_website_id_created_at_idx, got:\n{compound_rows_plan}"
	);
	assert!(
		!compound_rows_plan.contains("TableScan"),
		"unexpected TableScan for prepared compound row query:\n{compound_rows_plan}"
	);

	parse(
		&mut stream,
		"compound_count",
		"SELECT COUNT(*) FROM website_event \
		 WHERE website_id = $1 AND created_at >= $2 AND created_at <= $3",
	)
	.await;
	// w1 in [Jan 1, Jan 9] -> 2 rows (/home, /docs)
	assert_eq!(
		bind_execute(
			&mut stream,
			"compound_count",
			&[Some(w1), Some("2026-01-01T00:00:00Z"), Some("2026-01-09T23:59:59Z")],
		)
		.await,
		vec![vec![Some("2".to_owned())]]
	);
	// Same cached compiled plan reused with w2 in [Jan 1, Jan 31] -> 2 rows (/beta, /blog)
	assert_eq!(
		bind_execute(
			&mut stream,
			"compound_count",
			&[Some(w2), Some("2026-01-01T00:00:00Z"), Some("2026-01-31T23:59:59Z")],
		)
		.await,
		vec![vec![Some("2".to_owned())]]
	);
	// Same cached plan with w1 in [Jan 1, Jan 31] -> 3 rows
	assert_eq!(
		bind_execute(
			&mut stream,
			"compound_count",
			&[Some(w1), Some("2026-01-01T00:00:00Z"), Some("2026-01-31T23:59:59Z")],
		)
		.await,
		vec![vec![Some("3".to_owned())]]
	);
	// Inverted range (lo > hi) short-circuits cleanly to 0 rows.
	assert_eq!(
		bind_execute(
			&mut stream,
			"compound_count",
			&[Some(w1), Some("2026-02-01T00:00:00Z"), Some("2026-01-01T00:00:00Z")],
		)
		.await,
		vec![vec![Some("0".to_owned())]]
	);
	// NULL parameter safely falls back and yields 0 rows.
	assert_eq!(
		bind_execute(
			&mut stream,
			"compound_count",
			&[Some(w1), None, Some("2026-01-31T23:59:59Z")],
		)
		.await,
		vec![vec![Some("0".to_owned())]]
	);

	// 3. Prepared single-column range query (`WHERE created_at > $1`) hits IndexScan.
	parse(
		&mut stream,
		"explain_single_range",
		"EXPLAIN SELECT url_path FROM website_event WHERE created_at > $1",
	)
	.await;
	let range_plan = join_plan(
		bind_execute(&mut stream, "explain_single_range", &[Some("2026-01-09T00:00:00Z")]).await,
	);
	assert!(
		range_plan.contains("IndexScan"),
		"expected IndexScan for prepared single-column range, got:\n{range_plan}"
	);
	assert!(
		!range_plan.contains("TableScan"),
		"unexpected TableScan for prepared single-column range:\n{range_plan}"
	);

	parse(
		&mut stream,
		"single_range",
		"SELECT url_path FROM website_event WHERE created_at > $1 ORDER BY url_path",
	)
	.await;
	assert_eq!(
		bind_execute(&mut stream, "single_range", &[Some("2026-01-09T00:00:00Z")]).await,
		vec![vec![Some("/blog".to_owned())], vec![Some("/pricing".to_owned())]]
	);
	assert_eq!(
		bind_execute(&mut stream, "single_range", &[Some("2026-01-15T00:00:00Z")]).await,
		vec![vec![Some("/blog".to_owned())]]
	);

	// 4. Prepared FK link equality (`WHERE session_id = $1`) hits IndexScan.
	parse(
		&mut stream,
		"explain_fk_eq",
		"EXPLAIN SELECT url_path FROM website_event WHERE session_id = $1",
	)
	.await;
	let fk_plan = join_plan(bind_execute(&mut stream, "explain_fk_eq", &[Some(s1)]).await);
	assert!(
		fk_plan.contains("IndexScan") || fk_plan.contains("IndexLookup"),
		"expected IndexScan/IndexLookup for prepared FK lookup, got:\n{fk_plan}"
	);
	assert!(
		!fk_plan.contains("TableScan"),
		"unexpected TableScan for prepared FK lookup:\n{fk_plan}"
	);

	parse(
		&mut stream,
		"fk_eq",
		"SELECT url_path FROM website_event WHERE session_id = $1 ORDER BY url_path",
	)
	.await;
	assert_eq!(
		bind_execute(&mut stream, "fk_eq", &[Some(s1)]).await,
		vec![
			vec![Some("/docs".to_owned())],
			vec![Some("/home".to_owned())],
			vec![Some("/pricing".to_owned())],
		]
	);
	assert_eq!(
		bind_execute(&mut stream, "fk_eq", &[Some(s2)]).await,
		vec![vec![Some("/beta".to_owned())], vec![Some("/blog".to_owned())]]
	);

	// 5. Join whose inner table is indexed by a compound index `(website_id, created_at)` on its
	// leading join column returns exact rows.
	let joined = run_ok(
		&mut stream,
		"SELECT w.domain, e.url_path \
		 FROM website w JOIN website_event e ON w.website_id = e.website_id \
		 ORDER BY w.domain, e.url_path",
	)
	.await;
	assert_eq!(
		joined,
		vec![
			vec![Some("alpha.example".to_owned()), Some("/docs".to_owned())],
			vec![Some("alpha.example".to_owned()), Some("/home".to_owned())],
			vec![Some("alpha.example".to_owned()), Some("/pricing".to_owned())],
			vec![Some("beta.example".to_owned()), Some("/beta".to_owned())],
			vec![Some("beta.example".to_owned()), Some("/blog".to_owned())],
		]
	);

	// 6. Join probing right side by primary key (`website.website_id` -> `id`) uses O(1)
	// RecordIdLookup rather than scanning `website` whole.
	let pk_join_plan = join_plan(
		run_ok(
			&mut stream,
			"EXPLAIN SELECT e.url_path, w.domain \
			 FROM website_event e JOIN website w ON e.website_id = w.website_id",
		)
		.await,
	);
	assert!(
		pk_join_plan.contains("RecordIdLookup"),
		"expected RecordIdLookup for FK->PK join, got:\n{pk_join_plan}"
	);
	let pk_joined = run_ok(
		&mut stream,
		"SELECT e.url_path, w.domain \
		 FROM website_event e JOIN website w ON e.website_id = w.website_id \
		 ORDER BY e.url_path",
	)
	.await;
	assert_eq!(
		pk_joined,
		vec![
			vec![Some("/beta".to_owned()), Some("beta.example".to_owned())],
			vec![Some("/blog".to_owned()), Some("beta.example".to_owned())],
			vec![Some("/docs".to_owned()), Some("alpha.example".to_owned())],
			vec![Some("/home".to_owned()), Some("alpha.example".to_owned())],
			vec![Some("/pricing".to_owned()), Some("alpha.example".to_owned())],
		]
	);

	// 7. Parameterised PK lookup on the left side of a join (`WHERE s.session_id = $1`) pushes
	// down below the join into a 1-hop `RecordIdScan` (no `TableScan` on `session`), and a
	// single-record PK lookup (`WHERE s.session_id = '<uuid>'`) additionally fires `SingleRowJoin`
	// so the unindexed right side streams instead of building a hash table.
	parse(
		&mut stream,
		"explain_single_left_join",
		"EXPLAIN SELECT s.browser, e.url_path \
		 FROM session s JOIN website_event e ON s.browser = e.url_path \
		 WHERE s.session_id = $1",
	)
	.await;
	let single_left_plan =
		join_plan(bind_execute(&mut stream, "explain_single_left_join", &[Some(s1)]).await);
	assert!(
		single_left_plan.contains("RecordIdScan") || single_left_plan.contains("RecordScan"),
		"expected pushed-down RecordIdScan on session in join plan, got:\n{single_left_plan}"
	);
	assert!(
		!single_left_plan.contains("table: session"),
		"expected no TableScan on session in join plan, got:\n{single_left_plan}"
	);

	let single_left_lit_plan = join_plan(
		run_ok(
			&mut stream,
			&format!(
				"EXPLAIN SELECT s.browser, e.url_path \
				 FROM session s JOIN website_event e ON s.browser = e.url_path \
				 WHERE s.session_id = '{s1}'"
			),
		)
		.await,
	);
	assert!(
		single_left_lit_plan.contains("SingleRowJoin"),
		"expected SingleRowJoin for single-record PK join, got:\n{single_left_lit_plan}"
	);

	shutdown.cancel();
}
