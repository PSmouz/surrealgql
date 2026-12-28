//! A text parameter of type `time` or `timetz` that is the timestamp of its value, as a driver
//! binds a JavaScript `Date`: PostgreSQL reads the time of day of it.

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

const OID_TIME: i32 = 1083;
const OID_TIMETZ: i32 = 1266;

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

/// `sql` as the extended protocol's Parse with the declared parameter type `oid`, a Bind of the
/// text `value` for its one parameter, Execute and Sync: what a driver sends for a statement
/// with a parameter.
async fn bound(stream: &mut TcpStream, sql: &str, oid: i32, value: &str) -> Reply {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(1);
	parse.put_i32(oid);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(1);
	bind.put_i32(value.len() as i32);
	bind.put_slice(value.as_bytes());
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

async fn events_table(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE ev (id INT PRIMARY KEY, t TIME, tz TIMETZ)",
		"INSERT INTO ev (id, t, tz) VALUES (1, '12:34:56.789'::time, '12:34:56.789+00'::timetz)",
		"INSERT INTO ev (id, t, tz) VALUES (2, '01:02:03'::time, '01:02:03+00'::timetz)",
	] {
		let reply = simple(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
}

fn ids(reply: &Reply) -> Vec<&str> {
	reply.rows.iter().filter_map(|row| row[0].as_deref()).collect()
}

#[tokio::test]
async fn a_time_parameter_may_be_the_timestamp_of_its_time_of_day() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	events_table(&mut stream).await;

	for text in [
		"1970-01-01 12:34:56.789",
		"1970-01-01 12:34:56.789+00:00",
		"12:34:56.789Z",
		"12:34:56.789",
	] {
		let reply = bound(&mut stream, "SELECT id FROM ev WHERE t = $1", OID_TIME, text).await;
		assert!(reply.error.is_none(), "{text}: {reply:?}");
		assert_eq!(ids(&reply), ["1"], "{text}");
	}

	// A `timetz` parameter applies the offset it is given.
	let reply = bound(
		&mut stream,
		"SELECT id FROM ev WHERE tz = $1",
		OID_TIMETZ,
		"1970-01-01 14:34:56.789+02",
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(ids(&reply), ["1"]);

	// PostgreSQL does not read the time of a `T`-separated timestamp, nor of a date alone.
	for text in ["1970-01-01T12:34:56Z", "2020-01-01", "1970-01-01 garbage"] {
		let reply = bound(&mut stream, "SELECT id FROM ev WHERE t = $1", OID_TIME, text).await;
		assert_eq!(reply.error.as_ref().map(|(code, _)| code.as_str()), Some("22P02"), "{text}");
	}
	shutdown.cancel();
}
