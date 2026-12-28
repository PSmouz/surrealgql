//! The parameters of a set operation over the PostgreSQL wire when the client binds them as text
//! without naming their types, which is what every driver sends: a parameter of any query of the
//! operation is typed by how that query uses it, as it is in a query without set operations.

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

/// The type OIDs the server announces for the parameters of `sql`.
async fn described_parameters(stream: &mut TcpStream, sql: &str) -> Vec<i32> {
	let mut describe = BytesMut::new();
	describe.put_u8(b'S');
	describe.put_u8(0);
	for packet in [parse_message(sql), message(b'D', &describe), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("send");
	}
	timeout(IO_TIMEOUT, async {
		let mut oids = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b't' => {
					let mut body = payload.as_slice();
					let count = body.get_i16();
					oids = Some((0..count).map(|_| body.get_i32()).collect());
				}
				b'E' => panic!("`{sql}` was refused: {}", error_message(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
		oids.expect("a ParameterDescription")
	})
	.await
	.unwrap_or_else(|_| panic!("the server described `{sql}`"))
}

async fn with_tables(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE so_cities (id serial PRIMARY KEY, name text NOT NULL);",
		"CREATE TABLE so_users (id serial PRIMARY KEY, name text NOT NULL);",
		"INSERT INTO so_cities (id, name) VALUES (1, 'New York'), (2, 'London'), (3, 'Tampa');",
		"INSERT INTO so_users (id, name) VALUES (1, 'John'), (2, 'Jane'), (3, 'Jack');",
	] {
		extended(stream, sql, &[]).await.unwrap_or_else(|message| panic!("{sql}: {message}"));
	}
}

fn cells(rows: &[Row]) -> Vec<Vec<&str>> {
	rows.iter()
		.map(|row| row.iter().map(|cell| cell.as_deref().unwrap_or("NULL")).collect())
		.collect()
}

#[tokio::test]
async fn the_parameters_of_every_query_of_a_set_operation_are_described_by_their_use() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_tables(&mut stream).await;
	let alone = described_parameters(&mut stream, "SELECT id FROM so_cities WHERE id = $1").await;
	assert_eq!(alone.len(), 1);
	assert_ne!(alone[0], 0, "a parameter compared with a column is typed");
	for sql in [
		"SELECT id FROM so_cities WHERE id = $1 UNION SELECT id FROM so_users WHERE id = $2",
		"SELECT id FROM so_cities WHERE id = $1 UNION ALL SELECT id FROM so_users WHERE id = $2",
		"SELECT id FROM so_cities WHERE id = $1 INTERSECT SELECT id FROM so_users WHERE id = $2",
		"SELECT id FROM so_cities WHERE id = $1 EXCEPT SELECT id FROM so_users WHERE id = $2",
		"(SELECT id FROM so_cities WHERE id = $1) EXCEPT (SELECT id FROM so_users WHERE id = $2)",
		"((SELECT id FROM so_cities WHERE id = $1) UNION (SELECT id FROM so_users WHERE id = $2)) \
		 UNION (SELECT id FROM so_users WHERE id = $3)",
	] {
		let described = described_parameters(&mut stream, sql).await;
		assert!(described.iter().all(|oid| *oid == alone[0]), "{sql}: {described:?}");
		assert_eq!(described.len(), sql.matches('$').count(), "{sql}");
	}
	let limits = described_parameters(
		&mut stream,
		"(SELECT id FROM so_cities LIMIT $1) UNION ALL (SELECT id FROM so_users LIMIT $2) \
		 ORDER BY id LIMIT $3 OFFSET $4",
	)
	.await;
	assert_eq!(limits.len(), 4);
	assert!(limits.iter().all(|oid| *oid == limits[0] && *oid != 0), "{limits:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn a_bound_parameter_of_any_query_of_a_set_operation_compares_as_its_use_says() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_tables(&mut stream).await;
	for (sql, params, expected) in [
		(
			"SELECT id, name FROM so_cities EXCEPT SELECT id, name FROM so_cities WHERE id > $1",
			&["1"][..],
			&[&["1", "New York"][..]][..],
		),
		(
			"SELECT id, name FROM so_cities INTERSECT SELECT id, name FROM so_cities WHERE id > $1 \
			 ORDER BY name",
			&["1"],
			&[&["2", "London"], &["3", "Tampa"]],
		),
		(
			"SELECT id, name FROM so_cities WHERE id = $1 UNION ALL \
			 SELECT id, name FROM so_users WHERE id = $2",
			&["1", "1"],
			&[&["1", "New York"], &["1", "John"]],
		),
		(
			"(SELECT id, name FROM so_cities LIMIT $1) UNION ALL \
			 (SELECT id, name FROM so_cities LIMIT $2) ORDER BY id",
			&["2", "2"],
			&[&["1", "New York"], &["1", "New York"], &["2", "London"], &["2", "London"]],
		),
		(
			"((SELECT id, name FROM so_cities WHERE id = $1) UNION \
			 (SELECT id, name FROM so_users WHERE id = $2)) \
			 UNION (SELECT id, name FROM so_users WHERE id = $3) ORDER BY name LIMIT $4 OFFSET $5",
			&["1", "1", "1", "1", "1"],
			&[&["1", "New York"]],
		),
	] {
		let rows = extended(&mut stream, sql, params)
			.await
			.unwrap_or_else(|message| panic!("{sql}: {message}"));
		let expected: Vec<Vec<&str>> = expected.iter().map(|row| row.to_vec()).collect();
		assert_eq!(cells(&rows), expected, "{sql}");
	}
	shutdown.cancel();
}
