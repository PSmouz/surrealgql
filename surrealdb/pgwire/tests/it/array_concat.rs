//! `||` with an array operand over the extended protocol, as an ORM sends it to push to a list
//! column: `UPDATE t SET list = t.list || $1` with a parameter of no declared type, which is the
//! array of the column.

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
	for sql in [
		r#"CREATE TABLE "User" ("id" TEXT NOT NULL, "email" TEXT NOT NULL, "jsons" JSONB[], CONSTRAINT "User_pkey" PRIMARY KEY ("id"))"#,
		r#"CREATE TABLE "Item" ("id" TEXT NOT NULL, "name" TEXT NOT NULL, "tags" TEXT[], CONSTRAINT "Item_pkey" PRIMARY KEY ("id"))"#,
	] {
		let reply = simple(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
	for (sql, params) in [
		(r#"INSERT INTO "User" ("id", "email") VALUES ($1, $2)"#, ["u1", "a@x"]),
		(r#"INSERT INTO "User" ("id", "email") VALUES ($1, $2)"#, ["u2", "b@x"]),
	] {
		let reply = bound(stream, sql, &params).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
	let reply = bound(
		stream,
		r#"INSERT INTO "Item" ("id", "name", "tags") VALUES ($1, $2, $3)"#,
		&["i1", "Test", "{a,b,c}"],
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
}

/// The push of the pg adapter of Prisma: the column of the table, qualified, joined with a
/// parameter whose type the client does not declare.
#[tokio::test]
async fn a_list_column_is_pushed_to_with_a_parameter_of_no_declared_type() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	let push = r#"UPDATE "public"."Item" SET "tags" = "public"."Item"."tags" || $1 WHERE ("public"."Item"."id" = $2 AND 1=1) RETURNING "public"."Item"."id", "public"."Item"."tags""#;
	let reply = bound(&mut stream, push, &["{foo,bar}", "i1"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(cells(&reply), [[Some("i1"), Some("{a,b,c,foo,bar}")]]);

	// A list that is NULL is empty beside the array pushed.
	let push = r#"UPDATE "public"."User" SET "jsons" = "public"."User"."jsons" || $1 WHERE ("public"."User"."email" = $2 AND 1=1) RETURNING "public"."User"."id", "public"."User"."jsons""#;
	let reply = bound(&mut stream, push, &[r#"{"1"}"#, "a@x"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(cells(&reply), [[Some("u1"), Some("{1}")]]);

	// An array that is an element of the one pushed to stays one element.
	let reply = bound(&mut stream, push, &[r#"{"[1,2]"}"#, "b@x"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(cells(&reply).len(), 1, "{reply:?}");
	let length =
		simple(&mut stream, r#"SELECT array_length("jsons", 1) FROM "User" WHERE "id" = 'u2'"#)
			.await;
	assert!(length.error.is_none(), "{length:?}");
	assert_eq!(cells(&length), [[Some("1")]]);

	// The next push goes after what the list holds.
	let reply = bound(&mut stream, push, &[r#"{"3"}"#, "a@x"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(cells(&reply), [[Some("u1"), Some("{1,3}")]]);
	shutdown.cancel();
}

#[tokio::test]
async fn an_array_is_joined_to_an_element_or_to_another_array_in_a_select() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	for (sql, params, expected) in [
		(r#"SELECT "tags" || $1 FROM "Item""#, &["{d}"][..], "{a,b,c,d}"),
		(r#"SELECT $1 || "tags" FROM "Item""#, &["{z}"][..], "{z,a,b,c}"),
		(r#"SELECT "tags" || $1::text FROM "Item""#, &["d"][..], "{a,b,c,d}"),
		(r#"SELECT $1::text || "tags" FROM "Item""#, &["z"][..], "{z,a,b,c}"),
		(r#"SELECT "tags" || "tags" FROM "Item""#, &[][..], "{a,b,c,a,b,c}"),
		(r#"SELECT array_cat("tags", $1) FROM "Item""#, &["{d}"][..], "{a,b,c,d}"),
	] {
		let reply = bound(&mut stream, sql, params).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
		assert_eq!(cells(&reply), [[Some(expected)]], "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn operands_postgresql_refuses_are_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	// No operator takes an array of text and an integer: 42883, as in PostgreSQL.
	for sql in [
		r#"SELECT "tags" || 1 FROM "Item""#,
		r#"UPDATE "Item" SET "tags" = "tags" || 1 WHERE "id" = 'i1'"#,
	] {
		let reply = simple(&mut stream, sql).await;
		let (code, message) = reply.error.clone().unwrap_or_else(|| panic!("{sql}: {reply:?}"));
		assert_eq!(code, "42883", "{sql}: {message}");
		assert!(message.contains("operator does not exist: text[] || integer"), "{sql}: {message}");
	}
	// A text literal is an array literal to PostgreSQL and is not read here: refused, not joined as
	// text.
	for sql in [
		r#"SELECT "tags" || '{x}' FROM "Item""#,
		r#"UPDATE "Item" SET "tags" = "tags" || '{x}' WHERE "id" = 'i1'"#,
	] {
		let reply = simple(&mut stream, sql).await;
		let (code, message) = reply.error.clone().unwrap_or_else(|| panic!("{sql}: {reply:?}"));
		assert_eq!(code, "0A000", "{sql}: {message}");
		assert!(
			message.contains("the || operator over a text literal beside an array"),
			"{sql}: {message}"
		);
	}
	// Nothing was written.
	let reply = simple(&mut stream, r#"SELECT "tags" FROM "Item""#).await;
	assert_eq!(cells(&reply), [[Some("{a,b,c}")]]);
	shutdown.cancel();
}
