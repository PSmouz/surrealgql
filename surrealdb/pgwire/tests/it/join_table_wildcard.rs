//! The `*` of one table of a join over the wire: the columns a client is told and the rows it gets
//! are those of that table, for a simple query and for a prepared statement, as PostgreSQL answers.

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

type Cell = Option<String>;

/// A server over a datastore whose `test`/`test` database `setup` has defined, in SurrealQL.
async fn start_server(setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	let setup = format!("DEFINE NAMESPACE test; DEFINE DATABASE test; {setup}");
	for result in ds.execute(&setup, &session, None).await.expect("a setup") {
		result.result.expect("a setup statement");
	}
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
	/// The names of the columns of the rows, from the row description.
	columns: Vec<String>,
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
				b'T' => {
					let count = cur.get_i16();
					for _ in 0..count {
						reply.columns.push(cstring(&mut cur));
						// Table oid, attribute number, type oid, size, modifier and format.
						cur.advance(18);
					}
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

/// Run `sql` as an unnamed prepared statement without parameters, describing its portal as a driver
/// does: parse, bind, describe, execute, sync.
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
	packet.put_u8(b'D');
	packet.put_i32(4 + 1 + 1);
	packet.put_u8(b'P');
	packet.put_u8(0);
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

fn some(text: &str) -> Cell {
	Some(text.to_owned())
}

/// The columns and the rows a request was answered with.
type Answer = (Vec<String>, Vec<Vec<Cell>>);

/// A query, the columns it answers with and its rows.
type Case<'a> = (&'a str, &'a [&'a str], &'a [&'a [&'a str]]);

/// The columns and rows of `sql` as a simple query, which must succeed.
async fn simple(stream: &mut TcpStream, sql: &str) -> Answer {
	let reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	(reply.columns, reply.rows)
}

/// The columns and rows of `sql` as a prepared statement, which must succeed.
async fn prepared(stream: &mut TcpStream, sql: &str) -> Answer {
	let reply = extended(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	(reply.columns, reply.rows)
}

fn names(columns: &[&str]) -> Vec<String> {
	columns.iter().map(|column| (*column).to_owned()).collect()
}

fn row(cells: &[&str]) -> Vec<Cell> {
	cells.iter().map(|cell| some(cell)).collect()
}

/// Two tables that declare their columns, as an ORM creates them, and the rows the joins below
/// read.
async fn create_tables(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"m0\" (\"id\" integer NOT NULL, \"a\" character varying NOT NULL, \
		 \"b\" character varying, CONSTRAINT \"PK_m0\" PRIMARY KEY (\"id\"))",
	)
	.await;
	run(
		stream,
		"CREATE TABLE \"m2\" (\"id\" integer NOT NULL, \"a\" character varying NOT NULL, \
		 \"c\" character varying, CONSTRAINT \"PK_m2\" PRIMARY KEY (\"id\"))",
	)
	.await;
	run(stream, "INSERT INTO \"m0\" (\"id\", \"a\", \"b\") VALUES (1, 'x', 'y'), (2, 'p', 'q')")
		.await;
	run(stream, "INSERT INTO \"m2\" (\"id\", \"a\", \"c\") VALUES (5, 'x', 'z')").await;
}

#[tokio::test]
async fn the_star_of_a_table_of_a_join_lists_the_columns_of_that_table() {
	let (addr, shutdown) = start_server("").await;
	let mut stream = connect(addr).await;
	create_tables(&mut stream).await;
	let cases: [Case; 6] = [
		("SELECT t.* FROM m0 t JOIN m2 u ON t.a = u.a", &["id", "a", "b"], &[&["1", "x", "y"]]),
		(
			"SELECT u.*, t.b FROM m0 t JOIN m2 u ON t.a = u.a",
			&["id", "a", "c", "b"],
			&[&["5", "x", "z", "y"]],
		),
		(
			"SELECT t.*, u.* FROM m0 t JOIN m2 u ON t.a = u.a",
			&["id", "a", "b", "id", "a", "c"],
			&[&["1", "x", "y", "5", "x", "z"]],
		),
		(
			"SELECT t.* FROM m0 t LEFT JOIN m2 u ON t.a = u.a WHERE u.id IS NULL",
			&["id", "a", "b"],
			&[&["2", "p", "q"]],
		),
		("SELECT t.* FROM m0 t, m2 u WHERE t.a = u.a", &["id", "a", "b"], &[&["1", "x", "y"]]),
		("SELECT t.* FROM m0 t JOIN pg_class c ON c.relname = t.a", &["id", "a", "b"], &[]),
	];
	for (sql, columns, expected) in cases {
		let expected: Vec<Vec<Cell>> = expected.iter().map(|cells| row(cells)).collect();
		assert_eq!(simple(&mut stream, sql).await, (names(columns), expected.clone()), "{sql}");
		assert_eq!(prepared(&mut stream, sql).await, (names(columns), expected), "{sql} prepared");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn the_star_of_a_table_that_declares_no_columns_is_refused_among_several_tables() {
	let (addr, shutdown) =
		start_server("DEFINE TABLE loose SCHEMALESS; DEFINE TABLE other SCHEMALESS;").await;
	let mut stream = connect(addr).await;
	let sql = "SELECT t.* FROM loose t JOIN other u ON t.a = u.a";
	for reply in [exec(&mut stream, sql).await, extended(&mut stream, sql).await] {
		let (code, message) = reply.error.unwrap_or_else(|| panic!("{sql} was accepted"));
		assert_eq!(code, "0A000", "{sql}: {message}");
		assert!(
			message.contains(
				"t.* of a table whose columns are not known, in a query of several tables"
			),
			"{sql}: {message}"
		);
	}
	shutdown.cancel();
}
