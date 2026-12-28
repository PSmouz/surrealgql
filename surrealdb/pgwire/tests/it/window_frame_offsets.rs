//! A parameter that is the whole offset of a window frame bound, described before any value is
//! bound: the statement announces the type PostgreSQL 18 announces for it.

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

/// The OID of `integer` (`int4`), `bigint` (`int8`), `numeric`, `double precision` (`float8`) and
/// `interval`.
const INT4: u32 = 23;
const INT8: u32 = 20;
const NUMERIC: u32 = 1700;
const FLOAT8: u32 = 701;
const INTERVAL: u32 = 1186;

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

/// The OIDs of a ParameterDescription.
fn parameter_oids(mut payload: &[u8]) -> Vec<u32> {
	let count = payload.get_i16();
	(0..count).map(|_| payload.get_u32()).collect()
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
}

/// Runs `sql` in the simple protocol and gives the SQLSTATE of its ErrorResponse, if it has one.
async fn simple(stream: &mut TcpStream, sql: &str) -> Result<(), String> {
	let mut body = BytesMut::new();
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	stream.write_all(&message(b'Q', &body)).await.expect("send");
	timeout(IO_TIMEOUT, async {
		let mut error = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'E' => error = Some(error_fields(&payload).0),
				b'Z' => break,
				_ => {}
			}
		}
		error.map_or(Ok(()), Err)
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

/// The types of the parameters of `sql`, as a client is told them by describing the statement
/// before it binds any value, and so before any type is declared for them.
async fn described_parameters(stream: &mut TcpStream, sql: &str) -> Result<Vec<u32>, String> {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut describe = BytesMut::new();
	describe.put_u8(b'S');
	describe.put_u8(0);
	for packet in [message(b'P', &parse), message(b'D', &describe), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("send");
	}
	timeout(IO_TIMEOUT, async {
		let mut oids = None;
		let mut error = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b't' => oids = Some(parameter_oids(&payload)),
				b'E' => error = Some(error_fields(&payload).0),
				b'Z' => break,
				_ => {}
			}
		}
		match (error, oids) {
			(Some(code), _) => Err(code),
			(None, oids) => Ok(oids.expect("a ParameterDescription")),
		}
	})
	.await
	.unwrap_or_else(|_| panic!("the server described `{sql}`"))
}

/// A window of the `WINDOW` clause that no window function refers to: each statement announces
/// the parameter types `PREPARE` of it gives in PostgreSQL 18
/// (`pg_prepared_statements.parameter_types`), `bigint` for a `ROWS` or `GROUPS` offset, the type
/// of the sort key for a `RANGE` one, and the type another use of the parameter in the select
/// gives it.
#[tokio::test]
async fn a_frame_offset_parameter_is_described_as_postgresql_describes_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	let sql = "CREATE TABLE t (id integer PRIMARY KEY, x integer, n numeric, \
	           f double precision, ts timestamp)";
	assert_eq!(simple(&mut stream, sql).await, Ok(()), "{sql}");
	for (sql, oids) in [
		("SELECT id FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)", vec![INT8]),
		("SELECT id FROM t WINDOW w AS (ORDER BY id GROUPS $1 PRECEDING)", vec![INT8]),
		("SELECT id FROM t WINDOW w AS (ORDER BY id RANGE $1 PRECEDING)", vec![INT4]),
		("SELECT id FROM t WINDOW w AS (ORDER BY n RANGE $1 PRECEDING)", vec![NUMERIC]),
		("SELECT id FROM t WINDOW w AS (ORDER BY f RANGE $1 PRECEDING)", vec![FLOAT8]),
		("SELECT id FROM t WINDOW w AS (ORDER BY ts RANGE $1 PRECEDING)", vec![INTERVAL]),
		(
			"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING)",
			vec![INT8, INT8],
		),
		("SELECT id FROM t WHERE x = $1 WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)", vec![INT4]),
		// A window written in DISTINCT ON is typed with the other windows of the select.
		("SELECT DISTINCT ON (sum(x) OVER (ORDER BY id ROWS $1 PRECEDING)) id FROM t", vec![INT8]),
		(
			"SELECT DISTINCT ON (sum(x) OVER (ORDER BY ts RANGE $1 PRECEDING)) id FROM t",
			vec![INTERVAL],
		),
		// Each window is typed in full, its frame included, before the next.
		(
			"SELECT id FROM t WINDOW v AS (ORDER BY id ROWS $1 PRECEDING), \
			 w AS (PARTITION BY $1 + x)",
			vec![INT8],
		),
		// Each query of a set operation is typed in full, its frames last, before the next one.
		(
			"SELECT x FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING) \
			 UNION ALL SELECT x FROM t WHERE x = $1",
			vec![INT8],
		),
		(
			"SELECT x FROM t WHERE x = $1 \
			 UNION ALL SELECT x FROM t WINDOW w AS (ORDER BY id ROWS $1 PRECEDING)",
			vec![INT4],
		),
	] {
		assert_eq!(described_parameters(&mut stream, sql).await, Ok(oids), "{sql}");
	}
	// A window function whose frame offset is a parameter, written inline or in a window it
	// refers to, is refused when the statement is planned, so Describe answers with that error.
	for sql in [
		"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t",
		"SELECT id, sum(x) OVER (ORDER BY id RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t",
		"SELECT id, sum(x) OVER w FROM t WINDOW w AS (ORDER BY id GROUPS $1 PRECEDING)",
	] {
		assert_eq!(described_parameters(&mut stream, sql).await, Err("0A000".to_owned()), "{sql}");
	}
	shutdown.cancel();
}
