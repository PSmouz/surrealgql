//! A foreign key added in its own statement to a table outside the `public` schema, the order a
//! schema tool builds a schema in, each statement committed on its own and the tables of two
//! schemas sharing a name.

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

/// The protocol version 3.0 of a `StartupMessage`.
const PROTOCOL_3_0: i32 = 196608;
/// Bound on every network exchange, so a server that stops answering fails the test instead of
/// hanging it.
const IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound on the body of a message read from the server, so a corrupt length fails the test
/// instead of allocating to it.
const MAX_MESSAGE_BODY: usize = 1 << 20;

/// A server over a datastore whose `test`/`test` database is at the compatibility level from
/// which a database enforces field migrations (4), the level a database the listener creates is
/// at.
async fn start_test_pg_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	let setup = "DEFINE NAMESPACE test; DEFINE DATABASE test COMPATIBILITY 4";
	for result in ds.execute(setup, &session, None).await.expect("Failed to define the database") {
		result.result.expect("Failed to define the database");
	}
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

/// The SQLSTATE and the message of an `ErrorResponse`.
fn error_fields(body: &[u8]) -> (String, String) {
	let (mut code, mut message) = (String::new(), String::new());
	let mut rest = body;
	while let Some((&field, tail)) = rest.split_first() {
		if field == 0 {
			break;
		}
		let end = tail.iter().position(|b| *b == 0).expect("a terminated field");
		let value = String::from_utf8_lossy(&tail[..end]).into_owned();
		match field {
			b'C' => code = value,
			b'M' => message = value,
			_ => {}
		}
		rest = &tail[end + 1..];
	}
	(code, message)
}

/// Sends `sql` as one simple query and returns the first column of every row it answers, or the
/// SQLSTATE and message of the server's error.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Vec<Option<String>>, (String, String)> {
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
			b'E' => error = Some(error_fields(&body)),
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
	query(stream, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

/// The first column of the rows `sql` answers.
async fn column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	query(stream, sql)
		.await
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.into_iter()
		.map(|cell| cell.unwrap_or_else(|| "NULL".to_owned()))
		.collect()
}

/// The SQLSTATE `sql` fails with.
async fn sqlstate(stream: &mut TcpStream, sql: &str) -> String {
	match query(stream, sql).await {
		Ok(rows) => panic!("{sql}: expected an error, got {rows:?}"),
		Err((code, _)) => code,
	}
}

#[tokio::test]
async fn test_pgwire_a_foreign_key_of_a_table_outside_the_public_schema() {
	let (addr, shutdown) = start_test_pg_server().await;
	let mut stream = connect(addr).await;

	for sql in [
		"CREATE SCHEMA transactional",
		"CREATE TABLE transactional.\"User\" (id INT NOT NULL, name TEXT, CONSTRAINT \"User_pkey\" PRIMARY KEY (id))",
		"CREATE TABLE transactional.\"Post\" (id INT NOT NULL, \"authorId\" INT NOT NULL, \"editorId\" INT, CONSTRAINT \"Post_pkey\" PRIMARY KEY (id))",
		"CREATE TABLE \"Post\" (id INT NOT NULL, \"authorId\" INT NOT NULL, CONSTRAINT \"Post_pkey\" PRIMARY KEY (id))",
		"ALTER TABLE transactional.\"Post\" ADD CONSTRAINT \"Post_authorId_fkey\" FOREIGN KEY (\"authorId\") REFERENCES transactional.\"User\" (id) ON DELETE RESTRICT ON UPDATE CASCADE",
		"ALTER TABLE transactional.\"Post\" ADD CONSTRAINT \"Post_editorId_fkey\" FOREIGN KEY (\"editorId\") REFERENCES transactional.\"User\" (id) ON DELETE SET NULL ON UPDATE CASCADE",
		"INSERT INTO transactional.\"User\" (id, name) VALUES (1, 'Eve'), (2, 'Sam')",
		"INSERT INTO transactional.\"Post\" (id, \"authorId\", \"editorId\") VALUES (1, 1, 2)",
		"INSERT INTO \"Post\" (id, \"authorId\") VALUES (1, 7)",
	] {
		run(&mut stream, sql).await;
	}

	// The links are read and written as the keys they name, in the schema they were made in.
	assert_eq!(column(&mut stream, "SELECT \"authorId\" FROM transactional.\"Post\"").await, ["1"]);
	assert_eq!(
		column(
			&mut stream,
			"SELECT u.name FROM transactional.\"Post\" p JOIN transactional.\"User\" u ON u.id = p.\"editorId\""
		)
		.await,
		["Sam"]
	);
	// The table of the same name in the public schema has no foreign key.
	assert_eq!(column(&mut stream, "SELECT \"authorId\" FROM \"Post\"").await, ["7"]);

	// The keys enforce.
	assert_eq!(
		sqlstate(
			&mut stream,
			"INSERT INTO transactional.\"Post\" (id, \"authorId\") VALUES (2, 9)"
		)
		.await,
		"23503"
	);
	assert_eq!(
		sqlstate(&mut stream, "DELETE FROM transactional.\"User\" WHERE id = 1").await,
		"23503"
	);
	run(&mut stream, "DELETE FROM transactional.\"User\" WHERE id = 2").await;
	assert_eq!(
		column(&mut stream, "SELECT \"editorId\" FROM transactional.\"Post\"").await,
		["NULL"]
	);

	shutdown.cancel();
}
