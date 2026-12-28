//! `[NOT] DEFERRABLE [INITIALLY {IMMEDIATE | DEFERRED}]` over the wire, one statement per request
//! as a client sends them: a constraint the engine checks when the statement that writes the row
//! runs is created, one declared `INITIALLY DEFERRED` is refused as an unsupported statement and
//! creates nothing, and contradictory attributes are a syntax error.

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

/// The first column of the rows of `sql`, which must succeed.
async fn first_column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	rows(stream, sql)
		.await
		.into_iter()
		.map(|row| row[0].clone().unwrap_or_else(|| "NULL".to_owned()))
		.collect()
}

/// The SQLSTATE and the message of the error `sql` fails with, which must fail.
async fn refused(stream: &mut TcpStream, sql: &str) -> (String, String) {
	exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} was accepted"))
}

#[tokio::test]
async fn a_constraint_declared_not_deferrable_or_initially_immediate_is_created_and_checked_at_once()
 {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE tp (id integer PRIMARY KEY NOT DEFERRABLE, code integer)").await;
	run(
		&mut stream,
		"CREATE TABLE tc (id integer PRIMARY KEY DEFERRABLE, pid integer, tag integer UNIQUE \
		 DEFERRABLE INITIALLY IMMEDIATE, CONSTRAINT \"FK_tc\" FOREIGN KEY (pid) REFERENCES tp (id) \
		 DEFERRABLE INITIALLY IMMEDIATE)",
	)
	.await;
	run(&mut stream, "INSERT INTO tp (id, code) VALUES (1, 10)").await;
	run(&mut stream, "INSERT INTO tc (id, pid, tag) VALUES (1, 1, 100)").await;
	assert_eq!(
		refused(&mut stream, "INSERT INTO tc (id, pid, tag) VALUES (2, 99, 200)").await.0,
		"23503"
	);
	assert_eq!(
		refused(&mut stream, "INSERT INTO tc (id, pid, tag) VALUES (3, 1, 100)").await.0,
		"23505"
	);
	assert_eq!(rows(&mut stream, "SELECT count(*) FROM tc").await, [vec![some("1")]]);
	run(&mut stream, "ALTER TABLE tc ADD CONSTRAINT \"UQ_tc\" UNIQUE (pid) DEFERRABLE").await;
	shutdown.cancel();
}

#[tokio::test]
async fn a_non_fk_constraint_declared_initially_deferred_is_refused_and_creates_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE tp (id integer PRIMARY KEY)").await;
	for sql in [
		"CREATE TABLE tc (id integer, UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)",
		"CREATE TABLE tc (id integer PRIMARY KEY DEFERRABLE INITIALLY DEFERRED)",
		"CREATE TABLE tc (id integer, e integer, EXCLUDE USING gist (e WITH =) DEFERRABLE INITIALLY \
		 DEFERRED)",
	] {
		let (code, message) = refused(&mut stream, sql).await;
		assert_eq!(code, "0A000", "{sql}: {message}");
		assert!(message.contains("INITIALLY DEFERRED"), "{sql}: {message}");
	}
	assert_eq!(
		first_column(&mut stream, "SELECT count(*) FROM pg_class WHERE relname = 'tc'").await,
		["0"],
		"a refused declaration creates no table"
	);
	run(&mut stream, "CREATE TABLE tc (id integer, pid integer)").await;
	let (code, _) = refused(
		&mut stream,
		"ALTER TABLE tc ADD CONSTRAINT \"UQ_tc\" UNIQUE (id) DEFERRABLE INITIALLY DEFERRED",
	)
	.await;
	assert_eq!(code, "0A000");
	// Foreign keys DO support DEFERRABLE INITIALLY DEFERRED.
	run(
		&mut stream,
		"ALTER TABLE tc ADD CONSTRAINT \"FK_tc\" FOREIGN KEY (pid) REFERENCES tp (id) DEFERRABLE \
		 INITIALLY DEFERRED",
	)
	.await;
	run(&mut stream, "ALTER TABLE tc ADD COLUMN q integer REFERENCES tp (id) INITIALLY DEFERRED")
		.await;
	shutdown.cancel();
}

#[tokio::test]
async fn contradictory_attributes_are_a_syntax_error_and_a_check_cannot_be_deferrable() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE tc (id integer, UNIQUE (id) DEFERRABLE NOT DEFERRABLE)",
		"CREATE TABLE tc (id integer, UNIQUE (id) NOT DEFERRABLE INITIALLY DEFERRED)",
		"CREATE TABLE tc (id integer, UNIQUE (id) INITIALLY DEFERRED INITIALLY IMMEDIATE)",
		"CREATE TABLE tc (id integer, CHECK (id > 0) DEFERRABLE)",
		"CREATE TABLE tc (id integer NOT NULL DEFERRABLE)",
	] {
		let (code, message) = refused(&mut stream, sql).await;
		assert_eq!(code, "42601", "{sql}: {message}");
	}
	run(
		&mut stream,
		"CREATE TABLE tc (id integer, CHECK (id > 0) NOT DEFERRABLE INITIALLY IMMEDIATE)",
	)
	.await;
	shutdown.cancel();
}
