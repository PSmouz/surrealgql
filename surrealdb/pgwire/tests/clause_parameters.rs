//! The type PostgreSQL gives a parameter is the type of what it is compared with, wherever in the
//! statement the comparison is: a parameter of a join condition or a HAVING clause is read as that
//! type when the client leaves its type unspecified.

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

type Cell = Option<String>;

/// A result set: the text of each cell of each row.
struct Rows {
	rows: Vec<Vec<Cell>>,
}

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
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
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup refused: {}", String::from_utf8_lossy(&payload));
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	stream
}

/// The first line of a null-terminated string at the head of `buf`, which is advanced past it.
fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

/// Read the replies to one request, up to its `ReadyForQuery`: each result set, or the error's
/// text.
async fn collect(stream: &mut TcpStream, sql: &str) -> Result<Vec<Rows>, String> {
	let mut results: Vec<Rows> = Vec::new();
	let mut error = None;
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'T' => {
					let count = cur.get_i16();
					for _ in 0..count {
						cstring(&mut cur);
						// The table, attribute, type, size, modifier and format of the column.
						cur.advance(18);
					}
					results.push(Rows {
						rows: Vec::new(),
					});
				}
				b'D' => {
					let count = cur.get_i16();
					let mut row = Vec::new();
					for _ in 0..count {
						let len = cur.get_i32();
						row.push((len >= 0).then(|| {
							let cell = String::from_utf8_lossy(&cur[..len as usize]).into_owned();
							cur.advance(len as usize);
							cell
						}));
					}
					results.last_mut().expect("rows follow a description").rows.push(row);
				}
				b'E' => {
					let mut message = String::new();
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						if field == b'M' {
							message = value;
						}
					}
					error = Some(message);
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	match error {
		Some(message) => Err(message),
		None => Ok(results),
	}
}

/// Run `sql` as a simple query and return each of its result sets, or the error's text.
async fn query_all(stream: &mut TcpStream, sql: &str) -> Result<Vec<Rows>, String> {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	collect(stream, sql).await
}

/// Run `sql` with the text parameters `params` through Parse, Bind, Describe, Execute and Sync,
/// and return its result set.
async fn extended(stream: &mut TcpStream, sql: &str, params: &[(i32, &str)]) -> Rows {
	let mut request = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(params.len() as i16);
	for (oid, _) in params {
		body.put_i32(*oid);
	}
	request.put_u8(b'P');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);

	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_u8(0);
	body.put_i16(0);
	body.put_i16(params.len() as i16);
	for (_, value) in params {
		body.put_i32(value.len() as i32);
		body.put_slice(value.as_bytes());
	}
	body.put_i16(0);
	request.put_u8(b'B');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);

	request.put_slice(&[b'D', 0, 0, 0, 6, b'P', 0]);
	request.put_slice(&[b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("extended request");
	let mut results = collect(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
	assert_eq!(results.len(), 1, "{sql} answers one result set");
	results.remove(0)
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query_all(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

fn cells(rows: &[&[Option<&str>]]) -> Vec<Vec<Cell>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.map(str::to_string)).collect()).collect()
}

async fn seed(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE pclause (id int primary key, name text, n int)",
		"INSERT INTO pclause (id, name, n) VALUES (10, 'Ivan', 1), (11, 'Hans', 2), (12, 'Hans', 3)",
	] {
		run(stream, sql).await;
	}
}

/// Run `sql` with the text parameters `params`, whose types the client leaves unspecified, and
/// return the cells of its rows.
async fn rows_of(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Vec<Vec<Cell>> {
	let params: Vec<(i32, &str)> = params.iter().map(|value| (0, *value)).collect();
	extended(stream, sql, &params).await.rows
}

#[tokio::test]
async fn a_parameter_of_a_join_condition_is_read_as_the_type_of_its_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	assert_eq!(
		rows_of(
			&mut stream,
			"SELECT a.id, a.name, b.id, b.name FROM pclause a LEFT JOIN pclause b ON b.id = $1 WHERE a.id = $2",
			&["11", "10"],
		)
		.await,
		cells(&[&[Some("10"), Some("Ivan"), Some("11"), Some("Hans")]])
	);
	assert_eq!(
		rows_of(
			&mut stream,
			"SELECT a.id, b.id FROM pclause a JOIN pclause b ON b.id = $1 WHERE a.id = $2",
			&["11", "10"],
		)
		.await,
		cells(&[&[Some("10"), Some("11")]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_parameter_of_a_having_clause_is_read_as_the_type_of_its_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	assert_eq!(
		rows_of(
			&mut stream,
			"SELECT id FROM pclause GROUP BY id HAVING id > $1 ORDER BY id",
			&["10"]
		)
		.await,
		cells(&[&[Some("11")], &[Some("12")]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_parameter_of_a_derived_table_or_common_table_expression_is_read_as_the_type_of_its_column()
 {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	// The one row of `b` that `$1` names is joined with each of the three rows of `a`; text
	// compared with the integer `id` names none.
	for sql in [
		"WITH w AS (SELECT a.id FROM pclause a JOIN pclause b ON b.id = $1) SELECT count(*) FROM w",
		"SELECT count(*) FROM (SELECT a.id FROM pclause a JOIN pclause b ON b.id = $1) s",
		"WITH w AS (SELECT a.id FROM pclause a JOIN pclause b ON b.id = $1), \
		 v AS (SELECT id FROM w) SELECT count(*) FROM v",
	] {
		assert_eq!(rows_of(&mut stream, sql, &["11"]).await, cells(&[&[Some("3")]]), "{sql}");
	}
	shutdown.cancel();
}
