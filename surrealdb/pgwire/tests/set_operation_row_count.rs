//! A `LIMIT` or `OFFSET` that a client binds after a parenthesised set operation: every driver
//! sends a bound value as text, and the count is read as the integer the text spells.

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
				b'E' => panic!("the startup failed: {:?}", error_fields(&payload)),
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

/// The SQLSTATE (`C`) and the message (`M`) of an ErrorResponse.
fn error_fields(payload: &[u8]) -> (String, String) {
	let field = |tag: u8| {
		payload
			.split(|byte| *byte == 0)
			.find(|field| field.first() == Some(&tag))
			.map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
			.unwrap_or_default()
	};
	(field(b'C'), field(b'M'))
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

/// Runs `sql` through the extended protocol with the parameters bound in text format and of no
/// declared type, and gives its rows, or the SQLSTATE of its ErrorResponse. The connection stays
/// usable after an error.
async fn extended(
	stream: &mut TcpStream,
	sql: &str,
	params: &[Option<&str>],
) -> Result<Vec<Row>, String> {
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
	for packet in
		[message(b'P', &parse), message(b'B', &bind), message(b'E', &execute), message(b'S', &[])]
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
				b'E' => error = Some(error_fields(&payload).0),
				b'Z' => break,
				_ => {}
			}
		}
		error.map_or(Ok(rows), Err)
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

/// The rows of a query of one column, as the text of each value.
fn column(rows: Vec<Row>) -> Vec<Option<String>> {
	rows.into_iter().map(|mut row| row.remove(0)).collect()
}

fn ints(values: &[i64]) -> Vec<Option<String>> {
	values.iter().map(|value| Some(value.to_string())).collect()
}

/// The query of each shape of a `LIMIT` that follows a set operation: one that is parenthesised, so
/// that its clauses belong to the whole chain, and one that is not.
const QUERIES: &[&str] = &[
	"(SELECT 1 AS n UNION SELECT 2) UNION ALL SELECT 3 ORDER BY 1",
	"(SELECT 1 AS n UNION SELECT 2) UNION ALL SELECT 3 ORDER BY n",
	"SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 ORDER BY 1",
];

/// `LIMIT $1` and `OFFSET $2` with the text each is bound as, and the rows PostgreSQL 18.4 answers.
#[tokio::test]
async fn a_bound_limit_and_offset_count_rows_as_postgresql_counts_them() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for query in QUERIES {
		for (clause, params, expected) in [
			("LIMIT $1", vec![Some("2")], ints(&[1, 2])),
			("LIMIT $1", vec![Some("0")], ints(&[])),
			("LIMIT $1 OFFSET $2", vec![Some("2"), Some("1")], ints(&[2, 3])),
			("LIMIT $1 OFFSET $2", vec![Some("1"), Some("2")], ints(&[3])),
			("OFFSET $1", vec![Some("2")], ints(&[3])),
		] {
			let sql = format!("{query} {clause}");
			let got = extended(&mut stream, &sql, &params).await.map(column);
			assert_eq!(got, Ok(expected), "{sql} with {params:?}");
		}
	}
	shutdown.cancel();
}

/// A count that is not an integer is an error of PostgreSQL's kind, and the connection survives it.
#[tokio::test]
async fn a_bound_limit_that_is_not_a_count_is_refused_as_postgresql_refuses_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for query in QUERIES {
		for (text, code) in [("x", "22P02"), ("1.5", "22P02")] {
			let sql = format!("{query} LIMIT $1");
			let got = extended(&mut stream, &sql, &[Some(text)]).await;
			assert_eq!(got, Err(code.to_string()), "{sql} with {text:?}");
		}
	}
	let rows = extended(&mut stream, "SELECT 1 AS n LIMIT $1", &[Some("1")]).await;
	assert_eq!(rows.map(column), Ok(ints(&[1])));
	shutdown.cancel();
}
