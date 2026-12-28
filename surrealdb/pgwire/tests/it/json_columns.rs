//! A `json` or `jsonb` column takes the text of a document and gives back what its operators read
//! from it: the listener is built with the engine functions that decode and read the document.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// The protocol version 3.0 of a `StartupMessage`.
const PROTOCOL_3_0: i32 = 196608;
/// Bound on every network exchange, so a server that stops answering fails the test instead of
/// hanging it.
const IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound on the body of a message read from the server, so a corrupt length fails the test
/// instead of allocating to it.
const MAX_MESSAGE_BODY: usize = 1 << 20;

async fn start_test_pg_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("Failed to parse socket address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("Failed to start pgwire server");
	(addr, shutdown)
}

/// Reads one message: its type and its body.
async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	timeout(IO_TIMEOUT, async {
		let msg_type = stream.read_u8().await?;
		let len = stream.read_i32().await?;
		let body_len = usize::try_from(len - 4).expect("a message length covers its own field");
		assert!(body_len <= MAX_MESSAGE_BODY, "message of {body_len} bytes");
		let mut body = vec![0u8; body_len];
		stream.read_exact(&mut body).await?;
		Ok::<_, std::io::Error>((msg_type, body))
	})
	.await
	.expect("Timed out reading a message")
	.expect("Failed to read a message")
}

/// Connects as `root` to `test/test` in the PostgreSQL dialect.
async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("Failed to connect to pgwire server");

	let mut body = BytesMut::new();
	body.put_i32(PROTOCOL_3_0);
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
	stream.write_all(&packet).await.expect("Failed to send the startup message");

	loop {
		let (msg_type, body) = read_message(&mut stream).await;
		match msg_type {
			b'Z' => return stream,
			b'E' => panic!("The handshake failed: {}", String::from_utf8_lossy(&body)),
			_ => {}
		}
	}
}

/// The text of the first column of a `DataRow`, `None` for NULL.
fn first_cell(body: &[u8]) -> Option<String> {
	let mut cur = body;
	let columns = cur.get_i16();
	assert!(columns >= 1, "a row with no column");
	let len = usize::try_from(cur.get_i32()).ok()?;
	Some(String::from_utf8(cur[..len].to_vec()).expect("a text column"))
}

/// Sends `sql` as one simple query and returns the first column of every row it answers, or the
/// server's error.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Vec<Option<String>>, String> {
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((sql.len() + 5) as i32);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	stream.write_all(&packet).await.expect("Failed to send the query");

	let mut rows = Vec::new();
	let mut error = None;
	loop {
		let (msg_type, body) = read_message(stream).await;
		match msg_type {
			b'Z' => break,
			b'D' => rows.push(first_cell(&body)),
			b'E' => error = Some(String::from_utf8_lossy(&body).into_owned()),
			_ => {}
		}
	}
	match error {
		Some(error) => Err(error),
		None => Ok(rows),
	}
}

/// Runs `sql`, which must succeed.
async fn run(stream: &mut TcpStream, sql: &str) {
	query(stream, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The one cell `sql` answers.
async fn cell(stream: &mut TcpStream, sql: &str) -> Option<String> {
	let rows = query(stream, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
	let [cell] = rows.as_slice() else {
		panic!("{sql}: expected one row: {rows:?}");
	};
	cell.clone()
}

#[tokio::test]
async fn test_pgwire_json_operators_read_the_document_a_column_was_given() {
	let (addr, shutdown) = start_test_pg_server().await;
	let mut stream = connect(addr).await;

	run(&mut stream, "CREATE TABLE json_docs (id int PRIMARY KEY, j json, b jsonb)").await;
	let document = r#"{"string":"test","number":123}"#;
	run(
		&mut stream,
		&format!("INSERT INTO json_docs (id, j, b) VALUES (1, '{document}', '{document}')"),
	)
	.await;

	// `->>` reads a member as text, `->` as a document.
	for (sql, expected) in [
		("SELECT j ->> 'string' FROM json_docs", Some("test")),
		("SELECT j ->> 'number' FROM json_docs", Some("123")),
		("SELECT b ->> 'string' FROM json_docs", Some("test")),
		("SELECT b ->> 'number' FROM json_docs", Some("123")),
		("SELECT j -> 'string' FROM json_docs", Some("\"test\"")),
		("SELECT b -> 'number' FROM json_docs", Some("123")),
		("SELECT b ->> 'missing' FROM json_docs", None),
	] {
		assert_eq!(cell(&mut stream, sql).await.as_deref(), expected, "{sql}");
	}

	shutdown.cancel();
}
