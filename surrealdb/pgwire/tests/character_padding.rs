//! A `character(n)` value is sent padded with spaces to `n` characters, as PostgreSQL returns it,
//! wherever the column it comes from is read: directly, through a subquery or a common table
//! expression, and in the text and the binary format. The stored value keeps no trailing space.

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

const IO_TIMEOUT: Duration = Duration::from_secs(10);

const OID_BPCHAR: i32 = 1042;
const OID_VARCHAR: i32 = 1043;

async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		Datastore::new("memory").await.expect("create the datastore"),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start the postgres listener");
	(addr, shutdown)
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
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
				b'E' => panic!("the startup failed: {}", String::from_utf8_lossy(&payload)),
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

/// One column of a RowDescription: its type OID and type modifier.
#[derive(Debug, Clone, PartialEq)]
struct Column {
	oid: i32,
	typmod: i32,
}

/// What the server answered to a statement.
#[derive(Debug, Default)]
struct Answer {
	columns: Vec<Column>,
	rows: Vec<Vec<Option<String>>>,
	error: Option<String>,
}

fn parse_row_description(payload: &[u8]) -> Vec<Column> {
	let mut cur = payload;
	let count = cur.get_i16();
	let mut columns = Vec::new();
	for _ in 0..count {
		let end = cur.iter().position(|b| *b == 0).expect("a column name");
		cur.advance(end + 1);
		cur.advance(4 + 2);
		let oid = cur.get_i32();
		cur.advance(2);
		let typmod = cur.get_i32();
		cur.advance(2);
		columns.push(Column {
			oid,
			typmod,
		});
	}
	columns
}

fn parse_data_row(payload: &[u8]) -> Vec<Option<String>> {
	let mut cur = payload;
	let count = cur.get_i16();
	(0..count)
		.map(|_| {
			let length = cur.get_i32();
			(length >= 0).then(|| {
				let mut bytes = vec![0u8; length as usize];
				cur.copy_to_slice(&mut bytes);
				String::from_utf8(bytes).expect("text")
			})
		})
		.collect()
}

async fn collect(stream: &mut TcpStream) -> Answer {
	let mut answer = Answer::default();
	timeout(IO_TIMEOUT, async {
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'T' => answer.columns = parse_row_description(&payload),
				b'D' => answer.rows.push(parse_data_row(&payload)),
				b'E' => answer.error = Some(String::from_utf8_lossy(&payload).into_owned()),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.expect("the server answered the statement");
	answer
}

/// A statement over the simple protocol, whose values come in text.
async fn simple(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut body = sql.as_bytes().to_vec();
	body.push(0);
	stream.write_all(&message(b'Q', &body)).await.expect("send the query");
	collect(stream).await
}

/// A statement over the extended protocol, whose values come in the binary format, which for a
/// `character(n)` is its text.
async fn extended_binary(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(0);
	bind.put_i16(1);
	bind.put_i16(1);
	let mut describe = BytesMut::new();
	describe.put_u8(b'P');
	describe.put_u8(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in [
		message(b'P', &parse),
		message(b'B', &bind),
		message(b'D', &describe),
		message(b'E', &execute),
		message(b'S', &[]),
	] {
		stream.write_all(&packet).await.expect("send an extended message");
	}
	collect(stream).await
}

/// The values of the first column of the rows `sql` answers, in text.
async fn first_column(stream: &mut TcpStream, sql: &str) -> Vec<Option<String>> {
	let answer = simple(stream, sql).await;
	assert_eq!(answer.error, None, "{sql}");
	answer.rows.into_iter().map(|mut row| row.swap_remove(0)).collect()
}

fn cells(values: &[&str]) -> Vec<Option<String>> {
	values.iter().map(|value| Some((*value).to_owned())).collect()
}

#[tokio::test]
async fn a_character_column_is_padded_wherever_it_is_read_from() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE p (id int PRIMARY KEY, c char(5), v varchar(5))",
		// Spaces past the length are dropped, and the rest are not part of the stored value.
		"INSERT INTO p (id, c, v) VALUES (1, 'ab', 'ab'), (2, 'cd   ', 'cd'), (3, 'efgh  ', 'ef')",
	] {
		let answer = simple(&mut stream, sql).await;
		assert_eq!(answer.error, None, "{sql}");
	}
	let padded = cells(&["ab   ", "cd   ", "efgh "]);

	for sql in [
		"SELECT c FROM p ORDER BY id",
		"SELECT c FROM (SELECT c, id FROM p) AS s ORDER BY id",
		"SELECT s.c FROM (SELECT id, c FROM (SELECT * FROM p) AS i) AS s ORDER BY s.id",
		"SELECT c FROM (SELECT * FROM p) AS s ORDER BY id",
		"SELECT renamed FROM (SELECT c AS renamed, id FROM p) AS s ORDER BY id",
		"WITH w AS (SELECT c, id FROM p) SELECT c FROM w ORDER BY id",
		"WITH w AS (SELECT c AS renamed, id FROM p) SELECT renamed FROM w ORDER BY id",
	] {
		assert_eq!(first_column(&mut stream, sql).await, padded, "{sql}");
	}

	// The column is announced as the type it keeps, with its length.
	let answer = simple(&mut stream, "SELECT c, v FROM (SELECT c, v FROM p) AS s ORDER BY 1").await;
	assert_eq!(
		answer.columns,
		vec![
			Column {
				oid: OID_BPCHAR,
				typmod: 9,
			},
			Column {
				oid: OID_VARCHAR,
				typmod: 9,
			},
		]
	);
	// A varchar read the same way is not padded.
	assert_eq!(
		first_column(&mut stream, "SELECT v FROM (SELECT v, id FROM p) AS s ORDER BY id").await,
		cells(&["ab", "cd", "ef"])
	);

	// The binary format of a character(n) is its padded text.
	let answer =
		extended_binary(&mut stream, "WITH w AS (SELECT c, id FROM p) SELECT c FROM w ORDER BY id")
			.await;
	assert_eq!(answer.error, None);
	assert_eq!(answer.rows, vec![cells(&["ab   "]), cells(&["cd   "]), cells(&["efgh "])]);

	// What is stored has no trailing space: its length counts the characters before them.
	assert_eq!(
		first_column(&mut stream, "SELECT length(c) FROM p ORDER BY id").await,
		cells(&["2", "2", "4"])
	);
	shutdown.cancel();
}
