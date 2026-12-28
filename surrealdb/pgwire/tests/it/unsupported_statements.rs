//! A statement or clause PostgreSQL accepts and the wire does not carry out is refused as an
//! unsupported feature (SQLSTATE 0A000), over the simple and the extended protocol alike, and
//! nothing it names is created or changed. Text that is not one of them is still a syntax error,
//! and a statement PostgreSQL skips is not refused for what it carries.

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

/// What a request was answered with.
#[derive(Default)]
struct Reply {
	rows: Vec<Vec<Cell>>,
	/// The command tag of each statement that completed.
	tags: Vec<String>,
	/// The SQLSTATE and the message of the error that ended the request, when one did.
	error: Option<(String, String)>,
}

/// Read the answer of a request up to `ReadyForQuery`.
async fn read_reply(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut reply = Reply::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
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
					reply.rows.push(row);
				}
				b'C' => reply.tags.push(cstring(&mut cur)),
				b'E' => {
					let (mut code, mut message) = (String::new(), String::new());
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						match field {
							b'C' => code = value,
							b'M' => message = value,
							_ => {}
						}
					}
					reply.error = Some((code, message));
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	reply
}

/// Run `sql` as a simple query.
async fn exec(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	read_reply(stream, sql).await
}

/// Run `sql` as an unnamed prepared statement without parameters: parse, bind, execute, sync.
async fn extended(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut packet = BytesMut::new();
	packet.put_u8(b'P');
	packet.put_i32((4 + 1 + sql.len() + 1 + 2) as i32);
	packet.put_u8(0);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	packet.put_i16(0);
	packet.put_u8(b'B');
	packet.put_i32(4 + 1 + 1 + 2 + 2 + 2);
	packet.put_u8(0);
	packet.put_u8(0);
	packet.put_i16(0);
	packet.put_i16(0);
	packet.put_i16(0);
	packet.put_u8(b'E');
	packet.put_i32(4 + 1 + 4);
	packet.put_u8(0);
	packet.put_i32(0);
	packet.put_u8(b'S');
	packet.put_i32(4);
	stream.write_all(&packet).await.expect("the prepared statement");
	read_reply(stream, sql).await
}

/// Run `sql`, which must succeed, and return the command tag it completed with.
async fn run(stream: &mut TcpStream, sql: &str) -> String {
	let mut reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	reply.tags.pop().unwrap_or_default()
}

/// The rows of `sql`, which must succeed.
async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	reply.rows
}

fn some(text: &str) -> Cell {
	Some(text.to_owned())
}

/// The columns of the relation `table`, in order, which start with the record id the engine adds
/// to every table. A table of another schema is listed under the
/// name the engine stores it by, `schema.table`.
async fn columns(stream: &mut TcpStream, table: &str) -> Vec<String> {
	rows(
		stream,
		&format!(
			"SELECT column_name FROM information_schema.columns WHERE table_name = '{table}' \
			 ORDER BY ordinal_position"
		),
	)
	.await
	.into_iter()
	.map(|row| row[0].clone().expect("a column name"))
	.collect()
}

const REFUSED: &[&str] = &[
	"CREATE TEMP SEQUENCE s START WITH 5",
	"ALTER SEQUENCE s OWNER TO someone",
	"ALTER INDEX i SET TABLESPACE ts",
	"ALTER TYPE mood OWNER TO someone",
	"ALTER TYPE mood SET SCHEMA other",
	"DROP INDEX CONCURRENTLY i",
	"REINDEX TABLE u",
	"CLUSTER u",
	"CHECKPOINT",
	"ALTER SYSTEM SET work_mem = '4MB'",
	"CREATE TABLESPACE ts LOCATION '/data'",
	"CREATE USER app WITH SUPERUSER",
	"CREATE GROUP staff",
	"ALTER ROLE app SET search_path = x",
	"DROP USER app",
	"DROP GROUP staff",
];

#[tokio::test]
async fn an_unsupported_feature_is_refused_with_0a000_over_both_protocols() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (id integer PRIMARY KEY, a integer)").await;
	for sql in REFUSED {
		for (protocol, reply) in [
			("simple", exec(&mut stream, sql).await),
			("extended", extended(&mut stream, sql).await),
		] {
			let (code, message) = reply
				.error
				.unwrap_or_else(|| panic!("{sql} was accepted over the {protocol} protocol"));
			assert_eq!(code, "0A000", "{sql} over the {protocol} protocol: {message}");
			assert!(
				message.contains("unsupported statement: "),
				"{sql} over the {protocol} protocol: {message}"
			);
			assert!(reply.tags.is_empty(), "{sql} over the {protocol} protocol completed");
		}
	}
	assert_eq!(
		rows(
			&mut stream,
			"SELECT table_name FROM information_schema.tables \
			 WHERE table_name IN ('copy', 'ident', 'gen', 'u') ORDER BY table_name"
		)
		.await,
		[vec![some("u")]],
		"no statement created a relation"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn an_alter_table_with_an_unsupported_action_changes_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (id integer PRIMARY KEY, a integer, b text)").await;
	let before = columns(&mut stream, "u").await;
	for sql in [
		"ALTER TABLE u ADD COLUMN d integer, ALTER COLUMN a DROP EXPRESSION, DROP COLUMN b",
		"ALTER TABLE u ALTER COLUMN a DROP EXPRESSION",
	] {
		for reply in [exec(&mut stream, sql).await, extended(&mut stream, sql).await] {
			let (code, message) = reply.error.unwrap_or_else(|| panic!("{sql} was accepted"));
			assert_eq!(code, "0A000", "{sql}: {message}");
		}
		assert_eq!(columns(&mut stream, "u").await, before, "{sql} changed the table");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_unsupported_feature_in_a_statement_postgresql_skips_is_not_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (id integer PRIMARY KEY, a integer)").await;
	let before = columns(&mut stream, "u").await;
	let create = "CREATE TABLE IF NOT EXISTS u (id integer GENERATED ALWAYS AS IDENTITY)";
	for reply in [exec(&mut stream, create).await, extended(&mut stream, create).await] {
		assert_eq!(reply.error, None);
		assert_eq!(reply.tags, ["CREATE TABLE"]);
	}
	assert_eq!(columns(&mut stream, "u").await, before);
	shutdown.cancel();
}

#[tokio::test]
async fn text_that_is_not_an_unsupported_feature_is_still_a_syntax_error() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE t (a integer GENERATED SOMETIMES AS IDENTITY)",
		"CREATE TABLE t (a integer GENERATED BY DEFAULT AS (a))",
		"ALTER TYPE mood FOO",
		"CREATE TABLE t",
	] {
		for reply in [exec(&mut stream, sql).await, extended(&mut stream, sql).await] {
			let (code, message) = reply.error.unwrap_or_else(|| panic!("{sql} was accepted"));
			assert_eq!(code, "42601", "{sql}: {message}");
		}
	}
	shutdown.cancel();
}
