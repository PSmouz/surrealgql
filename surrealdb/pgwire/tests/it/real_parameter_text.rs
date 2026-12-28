//! A text parameter of type `real` or `real[]` is the nearest 32-bit float, as PostgreSQL reads
//! it, so that it equals the value a `real` column holds.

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

const OID_INT4: i32 = 23;
const OID_FLOAT4: i32 = 700;
const OID_FLOAT8: i32 = 701;
const OID_ARRAY_FLOAT4: i32 = 1021;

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

/// `sql` as the extended protocol's Parse with the declared parameter types, a Bind of the text
/// values, Execute and Sync: what a driver sends for a statement with parameters.
async fn bound(stream: &mut TcpStream, sql: &str, params: &[(i32, &str)]) -> Reply {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(params.len() as i16);
	for (oid, _) in params {
		parse.put_i32(*oid);
	}
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for (_, value) in params {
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

fn ids(reply: &Reply) -> Vec<&str> {
	reply.rows.iter().filter_map(|row| row[0].as_deref()).collect()
}

async fn measurements_table(stream: &mut TcpStream) {
	let reply = simple(stream, "CREATE TABLE ms (id INT PRIMARY KEY, f REAL, r REAL[])").await;
	assert!(reply.error.is_none(), "{reply:?}");
	// A `real` and a `real[]` parameter, and a `double precision` one that the column rounds.
	for params in [
		[(OID_INT4, "1"), (OID_FLOAT4, "1.1"), (OID_ARRAY_FLOAT4, "{1.1,2.2,3.3}")],
		[(OID_INT4, "2"), (OID_FLOAT8, "2.2"), (OID_ARRAY_FLOAT4, "{4.4,5.5}")],
	] {
		let reply = bound(stream, "INSERT INTO ms (id, f, r) VALUES ($1, $2, $3)", &params).await;
		assert!(reply.error.is_none(), "{params:?}: {reply:?}");
	}
}

#[tokio::test]
async fn a_real_parameter_equals_the_real_value_it_was_stored_as() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	measurements_table(&mut stream).await;

	for (id, text) in [("1", "1.1"), ("2", "2.2")] {
		let reply =
			bound(&mut stream, "SELECT id FROM ms WHERE f = $1", &[(OID_FLOAT4, text)]).await;
		assert!(reply.error.is_none(), "{text}: {reply:?}");
		assert_eq!(ids(&reply), [id], "{text}");
	}
	for (id, text) in [("1", "{1.1,2.2,3.3}"), ("2", "{4.4,5.5}")] {
		let reply =
			bound(&mut stream, "SELECT id FROM ms WHERE r = $1", &[(OID_ARRAY_FLOAT4, text)]).await;
		assert!(reply.error.is_none(), "{text}: {reply:?}");
		assert_eq!(ids(&reply), [id], "{text}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_real_text_out_of_range_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	measurements_table(&mut stream).await;

	for (oid, text) in [
		(OID_FLOAT4, "1e39"),
		(OID_FLOAT4, "-1e39"),
		(OID_FLOAT4, "1e-50"),
		(OID_FLOAT4, "1.5x"),
		(OID_ARRAY_FLOAT4, "{1.1,1e39}"),
	] {
		let reply = bound(&mut stream, "SELECT id FROM ms WHERE f = $1", &[(oid, text)]).await;
		assert_eq!(reply.error.as_ref().map(|(code, _)| code.as_str()), Some("22P02"), "{text}");
	}
	shutdown.cancel();
}
