//! The comparison of two rows over the extended protocol, as an ORM sends it to page by a cursor
//! over a compound key: `WHERE col >= (SELECT col FROM t WHERE (a, b) = ($1, $2))` with
//! parameters of no declared type, which are the types of the columns they are compared with.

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

/// A server over a datastore whose `test`/`test` database exists.
async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("a datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("a setup")
	{
		result.result.expect("a setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("an address");
	let addr = surrealdb_pgwire::start(bind_addr, ds, ready, shutdown.clone(), None, None)
		.await
		.expect("a pgwire server");
	(addr, shutdown)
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

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("a connection");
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
	stream.write_all(&packet).await.expect("a startup message");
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

/// What a client sees of one request: the text of each cell and the error, as
/// `(SQLSTATE, message)`.
#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String)>,
}

fn reply(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
		let mut cur = &payload[..];
		match kind {
			b'E' => reply.error = Some(error_fields(&payload)),
			b'D' => {
				let count = cur.get_i16();
				reply.rows.push(
					(0..count)
						.map(|_| {
							let len = cur.get_i32();
							(len >= 0).then(|| {
								let cell =
									String::from_utf8_lossy(&cur[..len as usize]).into_owned();
								cur.advance(len as usize);
								cell
							})
						})
						.collect(),
				);
			}
			_ => {}
		}
	}
	reply
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut packet = BytesMut::new();
	packet.put_u8(kind);
	packet.put_i32((body.len() + 4) as i32);
	packet.put_slice(body);
	packet
}

/// `sql` as a simple query.
async fn simple(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	stream.write_all(&message(b'Q', &query)).await.expect("a query");
	reply(read_until_ready(stream).await)
}

/// `sql` as the extended protocol's Parse that declares no parameter type, a Bind of the text
/// values, Execute and Sync: what the driver of an ORM sends for a statement with parameters.
async fn bound(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Reply {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for value in params {
		bind.put_i32(value.len() as i32);
		bind.put_slice(value.as_bytes());
	}
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in
		[message(b'P', &parse), message(b'B', &bind), message(b'E', &execute), message(b'S', &[])]
	{
		stream.write_all(&packet).await.expect("a message");
	}
	reply(read_until_ready(stream).await)
}

fn cells(reply: &Reply) -> Vec<Vec<Option<&str>>> {
	reply.rows.iter().map(|row| row.iter().map(Option::as_deref).collect()).collect()
}

async fn setup(stream: &mut TcpStream) {
	let create = r#"CREATE TABLE "Post" ("id" INTEGER NOT NULL, "title" TEXT, "n" INTEGER, CONSTRAINT "Post_pkey" PRIMARY KEY ("id"))"#;
	let reply = simple(stream, create).await;
	assert!(reply.error.is_none(), "{create}: {reply:?}");
	for params in [["1", "a", "10"], ["2", "b", "20"], ["3", "b", "30"], ["4", "c", "40"]] {
		let sql = r#"INSERT INTO "Post" ("id", "title", "n") VALUES ($1, $2, $3)"#;
		let reply = bound(stream, sql, &params).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
}

/// The ids a statement selects, in the order it answers them.
fn ids(reply: &Reply) -> Vec<&str> {
	reply.rows.iter().map(|row| row[0].as_deref().expect("an id")).collect()
}

/// The cursor query of the pg adapter of Prisma: the rows from the one a row of the compound key
/// names, with no declared parameter type.
#[tokio::test]
async fn a_cursor_over_a_compound_key_pages_from_the_row_it_names() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	let cursor = r#"SELECT "public"."Post"."id", "public"."Post"."title" FROM "public"."Post" WHERE "public"."Post"."id" >= (SELECT "public"."Post"."id" FROM "public"."Post" WHERE ("public"."Post"."id","public"."Post"."title") = ($1,$2)) ORDER BY "public"."Post"."id" ASC OFFSET $3"#;
	let reply = bound(&mut stream, cursor, &["2", "b", "0"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(ids(&reply), ["2", "3", "4"]);

	let reply = bound(&mut stream, cursor, &["3", "b", "1"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(ids(&reply), ["4"]);

	// A key no row holds is a cursor that matches no row.
	let reply = bound(&mut stream, cursor, &["3", "a", "0"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert!(reply.rows.is_empty(), "{reply:?}");

	// Three columns of the key.
	let cursor = r#"SELECT "public"."Post"."id" FROM "public"."Post" WHERE "public"."Post"."id" >= (SELECT "public"."Post"."id" FROM "public"."Post" WHERE ("public"."Post"."title","public"."Post"."n","public"."Post"."id") = ($1,$2,$3)) ORDER BY "public"."Post"."id" ASC"#;
	let reply = bound(&mut stream, cursor, &["b", "30", "3"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(ids(&reply), ["3", "4"]);
	shutdown.cancel();
}

#[tokio::test]
async fn rows_are_compared_by_each_operator_with_parameters_of_no_declared_type() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	for (operator, params, expected) in [
		("=", ["b", "2"], vec!["2"]),
		("<>", ["b", "2"], vec!["1", "3", "4"]),
		("<", ["b", "3"], vec!["1", "2"]),
		("<=", ["b", "3"], vec!["1", "2", "3"]),
		(">", ["b", "2"], vec!["3", "4"]),
		(">=", ["b", "2"], vec!["2", "3", "4"]),
	] {
		let sql = format!(
			r#"SELECT "id" FROM "Post" WHERE ("title", "id") {operator} ($1, $2) ORDER BY "id""#
		);
		let reply = bound(&mut stream, &sql, &params).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
		assert_eq!(ids(&reply), expected, "{sql} {params:?}");
	}

	// A row beside NULL is NULL where no pair before it is definitely unequal, false otherwise.
	let reply = simple(
		&mut stream,
		r#"SELECT (1, NULL) = (1, 2), (1, NULL) = (2, 2), (1, NULL) < (1, 2), (1, NULL) < (2, 2)"#,
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(cells(&reply), [[None, Some("f"), None, Some("t")]]);
	shutdown.cancel();
}

#[tokio::test]
async fn rows_postgresql_refuses_are_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	// Rows of unequal width: PostgreSQL answers 42601; the planner has no error of that code and
	// answers a planning error of class 42.
	let reply =
		simple(&mut stream, r#"SELECT "id" FROM "Post" WHERE ("id", "title") = (1, 'a', 2)"#).await;
	let (code, message) = reply.error.clone().unwrap_or_else(|| panic!("{reply:?}"));
	assert!(code.starts_with("42"), "{code}: {message}");
	assert!(message.contains("unequal number of entries in row expressions"), "{message}");

	// An ordering would evaluate an expression twice.
	let reply =
		simple(&mut stream, r#"SELECT "id" FROM "Post" WHERE ("id" + 1, "title") < (3, 'z')"#)
			.await;
	let (code, message) = reply.error.clone().unwrap_or_else(|| panic!("{reply:?}"));
	assert_eq!(code, "0A000", "{message}");
	assert!(message.contains("a row comparison by order"), "{message}");
	shutdown.cancel();
}
