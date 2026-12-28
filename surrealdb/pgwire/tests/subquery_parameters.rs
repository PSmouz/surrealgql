//! The parameters of a subquery over the PostgreSQL wire when the client binds them as text
//! without naming their types, which is what every driver sends: a parameter that appears only
//! inside a scalar, `EXISTS` or `IN` subquery takes the type of the operand it is compared with.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// Bound on every network exchange, so a server that stops answering fails the test instead of
/// hanging it.
const IO_TIMEOUT: Duration = Duration::from_secs(10);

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
	.expect("start the postgres listener");
	(addr, shutdown)
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (name, value) in
		[("user", "root"), ("database", "test/test"), ("options", "-c dialect=pgsql")]
	{
		body.put_slice(name.as_bytes());
		body.put_u8(0);
		body.put_slice(value.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	let mut startup = BytesMut::new();
	startup.put_i32(body.len() as i32 + 4);
	startup.put(body);
	stream.write_all(&startup).await.expect("send the startup message");
	timeout(IO_TIMEOUT, async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			match kind {
				b'E' => panic!("the startup failed: {}", error_message(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.expect("the server answered the startup");
	stream
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("a message type");
	let length = stream.read_i32().await.expect("a message length");
	let mut payload = vec![0u8; usize::try_from(length - 4).expect("a message length")];
	stream.read_exact(&mut payload).await.expect("a message body");
	(kind, payload)
}

/// The text of the `M` field of an ErrorResponse.
fn error_message(payload: &[u8]) -> String {
	payload
		.split(|byte| *byte == 0)
		.find(|field| field.first() == Some(&b'M'))
		.map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
		.unwrap_or_default()
}

type Row = Vec<Option<String>>;

/// A DataRow: the number of columns, then each as its length (-1 for NULL) and its text.
fn data_row(mut payload: &[u8]) -> Row {
	let columns = payload.get_i16();
	(0..columns)
		.map(|_| {
			let length = payload.get_i32();
			let length = usize::try_from(length).ok()?;
			let text = String::from_utf8_lossy(&payload[..length]).into_owned();
			payload.advance(length);
			Some(text)
		})
		.collect()
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
}

fn parse_message(sql: &str) -> BytesMut {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	message(b'P', &parse)
}

/// Runs `sql` through the extended protocol with the parameters bound in text format and no
/// parameter types named, and gives its rows, or the message of its ErrorResponse. The
/// connection stays usable after an error.
async fn extended(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Result<Vec<Row>, String> {
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for param in params {
		bind.put_i32(param.len() as i32);
		bind.put_slice(param.as_bytes());
	}
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in
		[parse_message(sql), message(b'B', &bind), message(b'E', &execute), message(b'S', &[])]
	{
		stream.write_all(&packet).await.expect("send");
	}
	timeout(IO_TIMEOUT, async {
		let mut rows = Vec::new();
		let mut error = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'D' => rows.push(data_row(&payload)),
				b'E' => error = Some(error_message(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
		error.map_or(Ok(rows), Err)
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

fn cells(rows: &[Row]) -> Vec<Vec<&str>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.as_deref().unwrap_or("")).collect()).collect()
}

#[tokio::test]
async fn a_parameter_in_a_subquery_is_read_as_the_type_of_what_it_is_compared_with() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE count_test (id INT, name TEXT);",
		"INSERT INTO count_test (id, name) VALUES (1, 'First'), (2, 'Second'), (3, 'Third'), \
		 (4, 'Fourth');",
	] {
		extended(&mut stream, sql, &[]).await.unwrap_or_else(|message| panic!("{sql}: {message}"));
	}

	for (sql, param, expected) in [
		(
			"SELECT (SELECT count(*) FROM count_test WHERE count_test.id > $1) FROM count_test",
			"1",
			vec![vec!["3"], vec!["3"], vec!["3"], vec!["3"]],
		),
		(
			"SELECT t.id, (SELECT count(*) FROM count_test c WHERE c.id > t.id AND c.id > $1) \
			 FROM count_test t ORDER BY t.id",
			"1",
			vec![vec!["1", "3"], vec!["2", "2"], vec!["3", "1"], vec!["4", "0"]],
		),
		(
			"SELECT count(*) FROM count_test WHERE EXISTS \
			 (SELECT 1 FROM count_test c WHERE c.id = $1)",
			"2",
			vec![vec!["4"]],
		),
		(
			"SELECT count(*) FROM count_test WHERE EXISTS \
			 (SELECT 1 FROM count_test c WHERE c.id = $1)",
			"9",
			vec![vec!["0"]],
		),
		(
			"SELECT id FROM count_test WHERE id IN \
			 (SELECT c.id FROM count_test c WHERE c.id > $1) ORDER BY id",
			"1",
			vec![vec!["2"], vec!["3"], vec!["4"]],
		),
		(
			"SELECT id FROM count_test WHERE id = \
			 (SELECT max(c.id) FROM count_test c WHERE c.id < $1)",
			"3",
			vec![vec!["2"]],
		),
		(
			"SELECT id FROM count_test WHERE id > 1 AND id < (SELECT count(*) + $1 FROM count_test) \
			 ORDER BY id",
			"1",
			vec![vec!["2"], vec!["3"], vec!["4"]],
		),
	] {
		let rows = extended(&mut stream, sql, &[param])
			.await
			.unwrap_or_else(|message| panic!("{sql} with {param}: {message}"));
		assert_eq!(cells(&rows), expected, "{sql} with {param}");
	}
	shutdown.cancel();
}
