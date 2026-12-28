//! A parameter whose type the client declares at Parse is read as that type when the statement
//! runs, as it is when the statement is described: `||` over an array and a parameter declared as
//! the type of the array's elements appends it (`array_append`), and one declared as an array joins
//! the two (`array_cat`), in a read and in a write, whether the value is sent as text or binary.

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

const INT4: i32 = 23;
const INT8: i32 = 20;
const TEXT: i32 = 25;
const INT4_ARRAY: i32 = 1007;
const TEXT_ARRAY: i32 = 1009;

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

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut packet = BytesMut::new();
	packet.put_u8(kind);
	packet.put_i32((body.len() + 4) as i32);
	packet.put_slice(body);
	packet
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
		assert_ne!(kind, b'E', "{:?}", String::from_utf8_lossy(&payload));
	}
	stream
}

/// What a client sees of one request: the types the statement announced for its parameters, the
/// text of each cell and the error as `(SQLSTATE, message)`.
#[derive(Debug, Default)]
struct Reply {
	parameter_types: Vec<i32>,
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String)>,
}

fn reply(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
		let mut cur = &payload[..];
		match kind {
			b'E' => {
				let (mut code, mut text) = (String::new(), String::new());
				for field in payload.split(|byte| *byte == 0) {
					let Some((&tag, rest)) = field.split_first() else {
						break;
					};
					match tag {
						b'C' => code = String::from_utf8_lossy(rest).into_owned(),
						b'M' => text = String::from_utf8_lossy(rest).into_owned(),
						_ => {}
					}
				}
				reply.error = Some((code, text));
			}
			b't' => {
				let count = cur.get_i16();
				reply.parameter_types = (0..count).map(|_| cur.get_i32()).collect();
			}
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

async fn simple(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	stream.write_all(&message(b'Q', &query)).await.expect("a query");
	reply(read_until_ready(stream).await)
}

/// One bound value: its bytes and whether they are in the binary format.
struct Value(Vec<u8>, bool);

impl Value {
	fn text(text: &str) -> Self {
		Self(text.as_bytes().to_vec(), false)
	}

	fn int4(value: i32) -> Self {
		Self(value.to_be_bytes().to_vec(), true)
	}

	fn int8(value: i64) -> Self {
		Self(value.to_be_bytes().to_vec(), true)
	}

	/// A one-dimensional array of `element` type whose elements are `cells`, in the binary format.
	fn array(element: i32, cells: &[&[u8]]) -> Self {
		let mut body = BytesMut::new();
		body.put_i32(1);
		body.put_i32(0);
		body.put_i32(element);
		body.put_i32(cells.len() as i32);
		body.put_i32(1);
		for cell in cells {
			body.put_i32(cell.len() as i32);
			body.put_slice(cell);
		}
		Self(body.to_vec(), true)
	}
}

/// `sql` as the extended protocol's Parse that declares the parameter types `declared`, a
/// Describe of the statement, then a Bind of `values` with Execute and Sync: what a driver sends
/// for a statement whose parameters it types. The reply is that of the Execute, with the
/// parameter types the Describe announced.
async fn declared(stream: &mut TcpStream, sql: &str, declared: &[i32], values: &[Value]) -> Reply {
	let mut parse = BytesMut::new();
	parse.put_slice(b"s\0");
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(declared.len() as i16);
	for oid in declared {
		parse.put_i32(*oid);
	}
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_slice(b"s\0");
	bind.put_i16(values.len() as i16);
	for value in values {
		bind.put_i16(i16::from(value.1));
	}
	bind.put_i16(values.len() as i16);
	for value in values {
		bind.put_i32(value.0.len() as i32);
		bind.put_slice(&value.0);
	}
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in [message(b'P', &parse), message(b'D', b"Ss\0"), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("a message");
	}
	let described = reply(read_until_ready(stream).await);
	if described.error.is_some() {
		return described;
	}
	for packet in [message(b'B', &bind), message(b'E', &execute), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("a message");
	}
	let mut run = reply(read_until_ready(stream).await);
	run.parameter_types = described.parameter_types;
	// The statement is closed so that the name can be prepared again.
	stream.write_all(&message(b'C', b"Ss\0")).await.expect("a close");
	stream.write_all(&message(b'S', &[])).await.expect("a sync");
	read_until_ready(stream).await;
	run
}

fn cells(reply: &Reply) -> Vec<Vec<Option<&str>>> {
	reply.rows.iter().map(|row| row.iter().map(Option::as_deref).collect()).collect()
}

async fn setup(stream: &mut TcpStream) {
	for sql in [
		r#"CREATE TABLE "Item" ("id" TEXT NOT NULL, "nums" INTEGER[], "tags" TEXT[], CONSTRAINT "Item_pkey" PRIMARY KEY ("id"))"#,
	] {
		let reply = simple(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
	let reply = declared(
		stream,
		r#"INSERT INTO "Item" ("id", "nums", "tags") VALUES ($1, $2, $3)"#,
		&[],
		&[Value::text("i1"), Value::text("{1,2}"), Value::text("{a,b}")],
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
}

async fn column(stream: &mut TcpStream, name: &str) -> String {
	let reply = simple(stream, &format!(r#"SELECT "{name}" FROM "Item" WHERE "id" = 'i1'"#)).await;
	assert!(reply.error.is_none(), "{reply:?}");
	cells(&reply)[0][0].expect("a value").to_owned()
}

/// `column || $1` and `$1 || column`, in a read and in a write, for each declared type of the
/// parameter that an operator takes with the column.
#[tokio::test]
async fn a_declared_parameter_decides_whether_an_array_is_appended_to_or_joined() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	// An element of the array's type is appended (or put first) to it, as text or as binary.
	for (sql, oid, value, expected) in [
		(r#"SELECT "nums" || $1 FROM "Item""#, INT4, Value::text("7"), "{1,2,7}"),
		(r#"SELECT "nums" || $1 FROM "Item""#, INT4, Value::int4(7), "{1,2,7}"),
		(r#"SELECT "nums" || $1 FROM "Item""#, INT8, Value::int8(7), "{1,2,7}"),
		(r#"SELECT $1 || "nums" FROM "Item""#, INT4, Value::int4(0), "{0,1,2}"),
		(r#"SELECT "tags" || $1 FROM "Item""#, TEXT, Value::text("c"), "{a,b,c}"),
		(r#"SELECT $1 || "tags" FROM "Item""#, TEXT, Value::text("z"), "{z,a,b}"),
		// An array, or a type the client left open, is joined to it.
		(r#"SELECT "nums" || $1 FROM "Item""#, INT4_ARRAY, Value::text("{7}"), "{1,2,7}"),
		(
			r#"SELECT "nums" || $1 FROM "Item""#,
			INT4_ARRAY,
			Value::array(INT4, &[&7i32.to_be_bytes()]),
			"{1,2,7}",
		),
		(r#"SELECT "nums" || $1 FROM "Item""#, 0, Value::text("{7}"), "{1,2,7}"),
		(r#"SELECT "tags" || $1 FROM "Item""#, TEXT_ARRAY, Value::text("{c}"), "{a,b,c}"),
	] {
		let reply = declared(&mut stream, sql, &[oid], &[value]).await;
		assert!(reply.error.is_none(), "{sql} {oid}: {reply:?}");
		assert_eq!(cells(&reply), [[Some(expected)]], "{sql} {oid}");
		assert_eq!(reply.parameter_types.len(), 1, "{sql} {oid}");
		if oid != 0 {
			assert_eq!(reply.parameter_types, [oid], "{sql} {oid}");
		}
	}

	// A statement that names no table has only its parameters to go by.
	for (oids, values, expected) in [
		([INT4_ARRAY, INT4], [Value::text("{1,2}"), Value::int4(7)], "{1,2,7}"),
		([INT4, INT4_ARRAY], [Value::int4(0), Value::text("{1,2}")], "{0,1,2}"),
		([INT4_ARRAY, INT4_ARRAY], [Value::text("{1,2}"), Value::text("{3}")], "{1,2,3}"),
	] {
		let reply = declared(&mut stream, "SELECT $1 || $2", &oids, &values).await;
		assert!(reply.error.is_none(), "{oids:?}: {reply:?}");
		assert_eq!(cells(&reply), [[Some(expected)]], "{oids:?}");
		assert_eq!(reply.parameter_types, oids, "{oids:?}");
	}

	// The same statements as writes, each starting from the list `{1,2}` and `{a,b}`.
	for (sql, oid, value, column_name, expected) in [
		(
			r#"UPDATE "Item" SET "nums" = "nums" || $1 WHERE "id" = 'i1'"#,
			INT4,
			Value::int4(7),
			"nums",
			"{1,2,7}",
		),
		(
			r#"UPDATE "Item" SET "nums" = "nums" || $1 WHERE "id" = 'i1'"#,
			INT8,
			Value::text("7"),
			"nums",
			"{1,2,7}",
		),
		(
			r#"UPDATE "Item" SET "nums" = $1 || "nums" WHERE "id" = 'i1'"#,
			INT4,
			Value::int4(0),
			"nums",
			"{0,1,2}",
		),
		(
			r#"UPDATE "Item" SET "tags" = "tags" || $1 WHERE "id" = 'i1'"#,
			TEXT,
			Value::text("c"),
			"tags",
			"{a,b,c}",
		),
		(
			r#"UPDATE "Item" SET "tags" = $1 || "tags" WHERE "id" = 'i1'"#,
			TEXT,
			Value::text("z"),
			"tags",
			"{z,a,b}",
		),
		(
			r#"UPDATE "Item" SET "nums" = "nums" || $1 WHERE "id" = 'i1'"#,
			INT4_ARRAY,
			Value::text("{7,8}"),
			"nums",
			"{1,2,7,8}",
		),
		(
			r#"UPDATE "Item" SET "tags" = "tags" || $1 WHERE "id" = 'i1'"#,
			0,
			Value::text("{c,d}"),
			"tags",
			"{a,b,c,d}",
		),
		(
			r#"UPDATE "Item" SET "nums" = "nums" || $1::int WHERE "id" = 'i1'"#,
			0,
			Value::text("7"),
			"nums",
			"{1,2,7}",
		),
	] {
		let reply = declared(&mut stream, sql, &[oid], &[value]).await;
		assert!(reply.error.is_none(), "{sql} {oid}: {reply:?}");
		assert_eq!(column(&mut stream, column_name).await, expected, "{sql} {oid}");
		// Each case starts from the same lists.
		let restored = declared(
			&mut stream,
			r#"UPDATE "Item" SET "nums" = $1, "tags" = $2 WHERE "id" = 'i1'"#,
			&[],
			&[Value::text("{1,2}"), Value::text("{a,b}")],
		)
		.await;
		assert!(restored.error.is_none(), "{restored:?}");
	}
	shutdown.cancel();
}

/// A write that reads the array it joins to the parameter: a `WHERE` and a `RETURNING` over `||`
/// and a `DELETE`, lowered as the `SET` is.
#[tokio::test]
async fn a_declared_parameter_decides_the_concatenation_in_every_clause_of_a_write() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	let reply = declared(
		&mut stream,
		r#"UPDATE "Item" SET "tags" = "tags" || $1 WHERE array_length("nums" || $2, 1) = 3 RETURNING "tags""#,
		&[TEXT, INT4],
		&[Value::text("c"), Value::int4(7)],
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(cells(&reply), [[Some("{a,b,c}")]]);

	let reply = declared(
		&mut stream,
		r#"DELETE FROM "Item" WHERE array_length("nums" || $1, 1) = 4"#,
		&[INT4],
		&[Value::int4(7)],
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(column_count(&mut stream).await, 1, "no row has four elements");

	let reply = declared(
		&mut stream,
		r#"DELETE FROM "Item" WHERE array_length("nums" || $1, 1) = 3"#,
		&[INT4],
		&[Value::int4(7)],
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(column_count(&mut stream).await, 0);
	shutdown.cancel();
}

async fn column_count(stream: &mut TcpStream) -> usize {
	let reply = simple(stream, r#"SELECT "id" FROM "Item""#).await;
	assert!(reply.error.is_none(), "{reply:?}");
	reply.rows.len()
}

/// A declared type no operator takes with the array is refused when the statement is prepared, as
/// PostgreSQL refuses it, and nothing is written.
#[tokio::test]
async fn a_declared_parameter_no_operator_takes_with_the_array_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	for (sql, oid, message) in [
		(r#"UPDATE "Item" SET "nums" = "nums" || $1 WHERE "id" = 'i1'"#, TEXT, "integer[] || text"),
		(r#"UPDATE "Item" SET "tags" = "tags" || $1 WHERE "id" = 'i1'"#, INT4, "text[] || integer"),
		(
			r#"UPDATE "Item" SET "nums" = $1 || "nums" WHERE "id" = 'i1'"#,
			TEXT_ARRAY,
			"text[] || integer[]",
		),
	] {
		let reply = declared(&mut stream, sql, &[oid], &[Value::text("x")]).await;
		let (code, text) = reply.error.clone().unwrap_or_else(|| panic!("{sql}: {reply:?}"));
		assert_eq!(code, "42883", "{sql}: {text}");
		assert!(text.contains(message), "{sql}: {text}");
	}
	assert_eq!(column(&mut stream, "nums").await, "{1,2}");
	assert_eq!(column(&mut stream, "tags").await, "{a,b}");
	shutdown.cancel();
}
