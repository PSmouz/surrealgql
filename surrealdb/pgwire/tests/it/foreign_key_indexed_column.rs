//! A foreign key added in its own statement over a column an index reads, the order a schema
//! tool builds a schema in: `CREATE TABLE`, `CREATE [UNIQUE] INDEX`, `ALTER TABLE ... ADD FOREIGN
//! KEY`, each statement committed on its own, over empty tables and over tables that hold rows,
//! in a database that enforces field migrations and in one that does not.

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

/// A server over a datastore whose `test`/`test` database is defined at the compatibility level
/// `compatibility`, from which a database enforces field migrations (4).
async fn start_test_pg_server(compatibility: u8) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	let setup =
		format!("DEFINE NAMESPACE test; DEFINE DATABASE test COMPATIBILITY {compatibility}");
	for result in ds.execute(&setup, &session, None).await.expect("Failed to define the database") {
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
async fn test_pgwire_a_foreign_key_over_an_indexed_column_of_an_empty_table() {
	let (addr, shutdown) = start_test_pg_server(4).await;
	let mut stream = connect(addr).await;

	// One statement at a time, as a schema tool sends them: the unique index of a one-to-one
	// relation, the plain index of a one-to-many one and the primary key of a join table all
	// read a column that then becomes a foreign key.
	for sql in [
		"CREATE TABLE fk_owner (id INT NOT NULL, name TEXT, CONSTRAINT fk_owner_pkey PRIMARY KEY (id))",
		"CREATE TABLE fk_badge (id INT NOT NULL, owner_id INT NOT NULL, CONSTRAINT fk_badge_pkey PRIMARY KEY (id))",
		"CREATE TABLE fk_note (id INT NOT NULL, owner_id INT, CONSTRAINT fk_note_pkey PRIMARY KEY (id))",
		"CREATE TABLE fk_pair (a INT NOT NULL, b INT NOT NULL, CONSTRAINT fk_pair_pkey PRIMARY KEY (a, b))",
		"CREATE UNIQUE INDEX fk_badge_owner_id_key ON fk_badge (owner_id)",
		"CREATE INDEX fk_note_owner_id_idx ON fk_note (owner_id)",
		"ALTER TABLE fk_badge ADD CONSTRAINT fk_badge_owner_id_fkey FOREIGN KEY (owner_id) REFERENCES fk_owner (id) ON DELETE RESTRICT ON UPDATE CASCADE",
		"ALTER TABLE fk_note ADD CONSTRAINT fk_note_owner_id_fkey FOREIGN KEY (owner_id) REFERENCES fk_owner (id) ON DELETE SET NULL ON UPDATE CASCADE",
		"ALTER TABLE fk_pair ADD CONSTRAINT fk_pair_a_fkey FOREIGN KEY (a) REFERENCES fk_owner (id) ON DELETE CASCADE ON UPDATE CASCADE",
		"ALTER TABLE fk_pair ADD CONSTRAINT fk_pair_b_fkey FOREIGN KEY (b) REFERENCES fk_owner (id) ON DELETE CASCADE ON UPDATE CASCADE",
	] {
		run(&mut stream, sql).await;
	}

	run(&mut stream, "INSERT INTO fk_owner (id, name) VALUES (1, 'Eve'), (2, 'Sam')").await;
	run(&mut stream, "INSERT INTO fk_badge (id, owner_id) VALUES (1, 1)").await;
	run(&mut stream, "INSERT INTO fk_note (id, owner_id) VALUES (1, 1), (2, 1), (3, NULL)").await;
	run(&mut stream, "INSERT INTO fk_pair (a, b) VALUES (1, 2), (2, 1), (1, 1)").await;

	// The links are read and written as the keys they name.
	assert_eq!(column(&mut stream, "SELECT owner_id FROM fk_badge").await, ["1"]);
	assert_eq!(
		column(&mut stream, "SELECT owner_id FROM fk_note ORDER BY id").await,
		["1", "1", "NULL"]
	);
	assert_eq!(
		column(&mut stream, "SELECT o.name FROM fk_badge b JOIN fk_owner o ON o.id = b.owner_id")
			.await,
		["Eve"]
	);

	// The unique index still refuses a second row for the owner, and the foreign key a missing one.
	assert_eq!(
		sqlstate(&mut stream, "INSERT INTO fk_badge (id, owner_id) VALUES (2, 1)").await,
		"23505"
	);
	assert_eq!(
		sqlstate(&mut stream, "INSERT INTO fk_badge (id, owner_id) VALUES (2, 9)").await,
		"23503"
	);
	assert_eq!(sqlstate(&mut stream, "INSERT INTO fk_pair (a, b) VALUES (1, 9)").await, "23503");
	// The primary key of the join table still refuses a repeated pair.
	assert_eq!(sqlstate(&mut stream, "INSERT INTO fk_pair (a, b) VALUES (1, 2)").await, "23505");
	assert_eq!(column(&mut stream, "SELECT count(*) FROM fk_badge").await, ["1"]);

	// The actions of the keys.
	assert_eq!(sqlstate(&mut stream, "DELETE FROM fk_owner WHERE id = 1").await, "23503");
	// Deleting the second owner takes the two pairs that name it and keeps the pair of the first.
	run(&mut stream, "DELETE FROM fk_owner WHERE id = 2").await;
	assert_eq!(column(&mut stream, "SELECT count(*) FROM fk_pair").await, ["1"]);

	shutdown.cancel();
}

#[tokio::test]
async fn test_pgwire_a_foreign_key_over_an_indexed_column_of_a_table_with_rows() {
	let (addr, shutdown) = start_test_pg_server(3).await;
	let mut stream = connect(addr).await;

	for sql in [
		"CREATE TABLE fkr_owner (id INT PRIMARY KEY, name TEXT)",
		"CREATE TABLE fkr_badge (id INT PRIMARY KEY, owner_id INT)",
		"CREATE UNIQUE INDEX fkr_badge_owner_id_key ON fkr_badge (owner_id)",
		"INSERT INTO fkr_owner (id, name) VALUES (1, 'Eve'), (2, 'Sam')",
		"INSERT INTO fkr_badge (id, owner_id) VALUES (1, 1), (2, 2), (3, NULL)",
		"ALTER TABLE fkr_badge ADD CONSTRAINT fkr_badge_owner_id_fkey FOREIGN KEY (owner_id) REFERENCES fkr_owner (id)",
	] {
		run(&mut stream, sql).await;
	}

	// The rows hold links now, and the index reads them.
	assert_eq!(
		column(&mut stream, "SELECT owner_id FROM fkr_badge ORDER BY id").await,
		["1", "2", "NULL"]
	);
	assert_eq!(column(&mut stream, "SELECT id FROM fkr_badge WHERE owner_id = 2").await, ["2"]);
	assert_eq!(
		sqlstate(&mut stream, "INSERT INTO fkr_badge (id, owner_id) VALUES (4, 1)").await,
		"23505"
	);
	assert_eq!(
		sqlstate(&mut stream, "INSERT INTO fkr_badge (id, owner_id) VALUES (4, 9)").await,
		"23503"
	);

	// A row that names no owner stops the statement before anything changes.
	for sql in [
		"CREATE TABLE fkr_stray (id INT PRIMARY KEY, owner_id INT)",
		"CREATE INDEX fkr_stray_owner_id_idx ON fkr_stray (owner_id)",
		"INSERT INTO fkr_stray (id, owner_id) VALUES (1, 1), (2, 7)",
	] {
		run(&mut stream, sql).await;
	}
	assert_eq!(
		sqlstate(
			&mut stream,
			"ALTER TABLE fkr_stray ADD CONSTRAINT fkr_stray_owner_id_fkey FOREIGN KEY (owner_id) REFERENCES fkr_owner (id)"
		)
		.await,
		"23503"
	);
	assert_eq!(column(&mut stream, "SELECT owner_id FROM fkr_stray ORDER BY id").await, ["1", "7"]);

	shutdown.cancel();
}

/// A database that enforces field migrations refuses the conversion of a column an index reads
/// once the table holds rows, which no statement the lowering writes can get past: the refusal is
/// `0A000`, and the rows stay as they were.
#[tokio::test]
async fn test_pgwire_a_foreign_key_over_an_indexed_column_of_a_table_with_rows_is_refused_when_migrations_are_enforced()
 {
	let (addr, shutdown) = start_test_pg_server(4).await;
	let mut stream = connect(addr).await;

	for sql in [
		"CREATE TABLE fke_owner (id INT PRIMARY KEY, name TEXT)",
		"CREATE TABLE fke_badge (id INT PRIMARY KEY, owner_id INT)",
		"CREATE UNIQUE INDEX fke_badge_owner_id_key ON fke_badge (owner_id)",
		"INSERT INTO fke_owner (id, name) VALUES (1, 'Eve')",
		"INSERT INTO fke_badge (id, owner_id) VALUES (1, 1)",
	] {
		run(&mut stream, sql).await;
	}
	assert_eq!(
		sqlstate(
			&mut stream,
			"ALTER TABLE fke_badge ADD CONSTRAINT fke_badge_owner_id_fkey FOREIGN KEY (owner_id) REFERENCES fke_owner (id)"
		)
		.await,
		"0A000"
	);
	assert_eq!(column(&mut stream, "SELECT owner_id FROM fke_badge").await, ["1"]);
	// The column is still the integer it was: a missing owner is no violation.
	run(&mut stream, "INSERT INTO fke_badge (id, owner_id) VALUES (2, 9)").await;

	shutdown.cancel();
}
