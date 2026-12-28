//! `SET TRANSACTION` after `BEGIN`, as the PostgreSQL drivers send it to give a transaction an
//! isolation level or a mode: PostgreSQL allows it until the first statement of the
//! transaction has run.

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

/// A server over a datastore whose `test`/`test` database exists.
async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("a datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("a setup")
	{
		result.result.expect("a setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("an address");
	let addr = surrealdb_pgwire::start(bind_addr, ds, ready, shutdown.clone(), None, None)
		.await
		.expect("a pgwire server");
	(addr, shutdown)
}

type Message = (u8, Vec<u8>);

async fn read_until_ready(stream: &mut TcpStream) -> Vec<Message> {
	let mut messages = Vec::new();
	let res = timeout(Duration::from_secs(10), async {
		loop {
			let msg_type = stream.read_u8().await?;
			let msg_len = stream.read_i32().await? as usize;
			let mut payload = vec![0u8; msg_len - 4];
			stream.read_exact(&mut payload).await?;
			messages.push((msg_type, payload));
			if msg_type == b'Z' {
				break;
			}
		}
		Ok::<_, std::io::Error>(())
	})
	.await;
	assert!(res.is_ok(), "timed out waiting for ReadyForQuery");
	messages
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("a connection");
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
	let mut packet = BytesMut::new();
	packet.put_i32((body.len() + 4) as i32);
	packet.put(body);
	stream.write_all(&packet).await.expect("a startup message");
	for (kind, payload) in read_until_ready(&mut stream).await {
		assert_ne!(kind, b'E', "{:?}", error_fields(&payload));
	}
	stream
}

fn error_fields(payload: &[u8]) -> (String, String) {
	let (mut code, mut message) = (String::new(), String::new());
	for field in payload.split(|byte| *byte == 0) {
		let Some((&kind, text)) = field.split_first() else {
			break;
		};
		match kind {
			b'C' => code = String::from_utf8_lossy(text).into_owned(),
			b'M' => message = String::from_utf8_lossy(text).into_owned(),
			_ => {}
		}
	}
	(code, message)
}

/// What a client sees of one request: the text of each cell, the command tags, the warnings
/// and the error, the last two as `(SQLSTATE, message)`.
#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	tags: Vec<String>,
	notices: Vec<(String, String)>,
	error: Option<(String, String)>,
}

impl Reply {
	fn code(&self) -> Option<&str> {
		self.error.as_ref().map(|(code, _)| code.as_str())
	}

	fn message(&self) -> &str {
		self.error.as_ref().map_or("", |(_, message)| message.as_str())
	}
}

fn reply(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
		let mut cur = &payload[..];
		match kind {
			b'E' => reply.error = Some(error_fields(&payload)),
			b'N' => reply.notices.push(error_fields(&payload)),
			b'C' => reply.tags.push(
				String::from_utf8_lossy(payload.split(|byte| *byte == 0).next().unwrap_or(&[]))
					.into_owned(),
			),
			b'D' => {
				let count = cur.get_i16();
				reply.rows.push(
					(0..count)
						.map(|_| {
							let len = cur.get_i32();
							(len >= 0).then(|| {
								let cell =
									String::from_utf8_lossy(&cur[..len as usize]).into_owned();
								cur.advance(len as usize);
								cell
							})
						})
						.collect(),
				);
			}
			_ => {}
		}
	}
	reply
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut packet = BytesMut::new();
	packet.put_u8(kind);
	packet.put_i32((body.len() + 4) as i32);
	packet.put_slice(body);
	packet
}

/// `sql` as a simple query.
async fn simple(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	stream.write_all(&message(b'Q', &query)).await.expect("a query");
	reply(read_until_ready(stream).await)
}

/// `sql` as the extended protocol's Parse, Bind, Execute and Sync with no parameters.
async fn extended(stream: &mut TcpStream, sql: &str) -> Reply {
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
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in
		[message(b'P', &parse), message(b'B', &bind), message(b'E', &execute), message(b'S', &[])]
	{
		stream.write_all(&packet).await.expect("a message");
	}
	reply(read_until_ready(stream).await)
}

/// Run each statement as its own request, expecting every one to succeed.
async fn all_succeed(stream: &mut TcpStream, statements: &[&str]) {
	for sql in statements {
		let reply = simple(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
}

fn values(reply: &Reply) -> Vec<&str> {
	reply.rows.iter().filter_map(|row| row[0].as_deref()).collect()
}

#[tokio::test]
async fn set_transaction_after_begin_is_accepted_and_the_transaction_commits() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	// What the Prisma adapter sends for an interactive transaction with a level.
	for level in ["SERIALIZABLE", "REPEATABLE READ"] {
		all_succeed(&mut stream, &["BEGIN"]).await;
		let reply = simple(&mut stream, &format!("SET TRANSACTION ISOLATION LEVEL {level}")).await;
		assert!(reply.error.is_none(), "{level}: {reply:?}");
		assert_eq!(reply.tags, ["SET"], "{level}");
		all_succeed(
			&mut stream,
			&[
				&format!(
					"INSERT INTO tt (id, v) VALUES ({}, 10)",
					if level == "SERIALIZABLE" {
						1
					} else {
						2
					}
				),
				"COMMIT",
			],
		)
		.await;
	}
	let reply = simple(&mut stream, "SELECT id FROM tt ORDER BY id").await;
	assert_eq!(values(&reply), ["1", "2"], "{reply:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_over_the_extended_protocol_and_with_several_modes() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)", "BEGIN"]).await;

	let reply = extended(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(reply.tags, ["SET"]);
	let reply =
		simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ WRITE").await;
	assert!(reply.error.is_none(), "{reply:?}");
	let reply =
		simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE")
			.await;
	assert!(reply.error.is_none(), "{reply:?}");
	all_succeed(&mut stream, &["SELECT id FROM tt", "ROLLBACK"]).await;
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_read_only_refuses_writes_and_read_write_allows_them() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	all_succeed(&mut stream, &["BEGIN", "SET TRANSACTION READ ONLY"]).await;
	let reply = simple(&mut stream, "INSERT INTO tt (id, v) VALUES (1, 10)").await;
	assert!(reply.error.is_some(), "a write in a read-only transaction: {reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;

	all_succeed(
		&mut stream,
		&[
			"BEGIN READ ONLY",
			"SET TRANSACTION READ WRITE",
			"INSERT INTO tt (id, v) VALUES (2, 20)",
			"COMMIT",
		],
	)
	.await;
	let reply = simple(&mut stream, "SELECT id FROM tt ORDER BY id").await;
	assert_eq!(values(&reply), ["2"], "{reply:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_after_a_statement_may_not_change_the_level() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)", "BEGIN"]).await;
	all_succeed(&mut stream, &["SELECT id FROM tt"]).await;

	// The level the transaction already has is accepted.
	let reply = simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").await;
	assert!(reply.error.is_none(), "{reply:?}");
	// Another is refused, as PostgreSQL refuses it, and the block is then aborted.
	let reply = simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(reply.message(), "SET TRANSACTION ISOLATION LEVEL must be called before any query");
	let reply = simple(&mut stream, "SELECT id FROM tt").await;
	assert_eq!(reply.code(), Some("25P02"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK", "BEGIN READ ONLY", "SELECT id FROM tt"]).await;

	// Back to read-write after a statement is refused as PostgreSQL refuses it.
	let reply = simple(&mut stream, "SET TRANSACTION READ WRITE").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(reply.message(), "transaction read-write mode must be set before any query");
	all_succeed(&mut stream, &["ROLLBACK", "BEGIN", "SELECT id FROM tt"]).await;

	// A switch to read-only after a statement cannot be made.
	let reply = simple(&mut stream, "SET TRANSACTION READ ONLY").await;
	assert_eq!(reply.code(), Some("0A000"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_outside_a_block_in_a_savepoint_and_in_a_failed_block() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Outside a transaction block PostgreSQL warns and changes nothing.
	let reply = simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(reply.tags, ["SET"]);
	assert_eq!(
		reply.notices,
		[("25P01".to_string(), "SET TRANSACTION can only be used in transaction blocks".into())]
	);

	all_succeed(&mut stream, &["BEGIN", "SAVEPOINT a"]).await;
	let reply = simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(
		reply.message(),
		"SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction"
	);
	all_succeed(&mut stream, &["ROLLBACK", "BEGIN"]).await;

	let reply = simple(&mut stream, "SELECT id FROM no_such_table").await;
	assert!(reply.error.is_some(), "{reply:?}");
	let reply = simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
	assert_eq!(reply.code(), Some("25P02"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_in_a_savepoint_leaves_the_savepoints_working() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	// A switch to read-only cannot be made once a savepoint exists, because the engine fixes the
	// mode when a transaction begins. It is refused, which aborts the block as any error does,
	// and `ROLLBACK TO` makes the block usable again with the savepoint and the transaction
	// it belongs to.
	all_succeed(&mut stream, &["BEGIN", "SAVEPOINT s"]).await;
	let reply = simple(&mut stream, "SET TRANSACTION READ ONLY").await;
	assert_eq!(reply.code(), Some("0A000"), "{reply:?}");
	assert!(reply.message().contains("in a subtransaction"), "{reply:?}");
	let reply = simple(&mut stream, "SELECT id FROM tt").await;
	assert_eq!(reply.code(), Some("25P02"), "{reply:?}");
	all_succeed(
		&mut stream,
		&["ROLLBACK TO s", "INSERT INTO tt (id, v) VALUES (1, 10)", "RELEASE s", "COMMIT"],
	)
	.await;
	let reply = simple(&mut stream, "SELECT id FROM tt ORDER BY id").await;
	assert_eq!(values(&reply), ["1"], "{reply:?}");

	// The mode the transaction has is accepted in a savepoint, and the savepoint still undoes
	// what ran after it.
	all_succeed(
		&mut stream,
		&[
			"BEGIN",
			"SAVEPOINT s",
			"SET TRANSACTION READ WRITE",
			"INSERT INTO tt (id, v) VALUES (2, 20)",
			"ROLLBACK TO s",
			"INSERT INTO tt (id, v) VALUES (3, 30)",
			"RELEASE s",
			"COMMIT",
		],
	)
	.await;
	let reply = simple(&mut stream, "SELECT id FROM tt ORDER BY id").await;
	assert_eq!(values(&reply), ["1", "3"], "{reply:?}");

	// Once the savepoint is released, or rolled back to and released, the level may change again.
	all_succeed(
		&mut stream,
		&[
			"BEGIN",
			"SAVEPOINT s",
			"RELEASE s",
			"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
			"INSERT INTO tt (id, v) VALUES (4, 40)",
			"COMMIT",
		],
	)
	.await;
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_deferrable_is_refused_in_a_savepoint_and_after_a_statement() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	// Before any statement, outside a savepoint, the mode is accepted: it changes nothing here.
	all_succeed(&mut stream, &["BEGIN", "SET TRANSACTION NOT DEFERRABLE", "COMMIT"]).await;

	// In a savepoint it is refused as PostgreSQL refuses it, the block is aborted, and
	// `ROLLBACK TO` makes it usable again.
	all_succeed(&mut stream, &["BEGIN", "SAVEPOINT s"]).await;
	let reply = simple(&mut stream, "SET TRANSACTION NOT DEFERRABLE").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(
		reply.message(),
		"SET TRANSACTION [NOT] DEFERRABLE cannot be called within a subtransaction"
	);
	all_succeed(&mut stream, &["ROLLBACK TO s", "SELECT id FROM tt", "COMMIT"]).await;

	// After a statement it is refused too, in a serializable read-only transaction as well.
	all_succeed(&mut stream, &["BEGIN", "SELECT id FROM tt"]).await;
	let reply = simple(&mut stream, "SET TRANSACTION NOT DEFERRABLE").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(reply.message(), "SET TRANSACTION [NOT] DEFERRABLE must be called before any query");
	all_succeed(&mut stream, &["ROLLBACK", "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY"]).await;
	all_succeed(&mut stream, &["SELECT id FROM tt"]).await;
	let reply =
		simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE")
			.await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(reply.message(), "SET TRANSACTION [NOT] DEFERRABLE must be called before any query");
	all_succeed(&mut stream, &["ROLLBACK"]).await;

	// A savepoint is checked before a statement, as PostgreSQL checks them.
	all_succeed(&mut stream, &["BEGIN", "SELECT id FROM tt", "SAVEPOINT s"]).await;
	let reply = simple(&mut stream, "SET TRANSACTION NOT DEFERRABLE").await;
	assert_eq!(
		reply.message(),
		"SET TRANSACTION [NOT] DEFERRABLE cannot be called within a subtransaction"
	);
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	shutdown.cancel();
}

#[tokio::test]
async fn set_transaction_refuses_what_the_connection_cannot_give() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["BEGIN"]).await;

	// `SNAPSHOT` remains refused with 0A000.
	let reply = simple(&mut stream, "SET TRANSACTION SNAPSHOT '00000003-0000001B-1'").await;
	assert_eq!(reply.code(), Some("0A000"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;

	// `READ UNCOMMITTED` is accepted and executes as `READ COMMITTED` while reporting
	// `'read uncommitted'`, matching PostgreSQL.
	all_succeed(&mut stream, &["BEGIN", "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"]).await;
	assert_eq!(show(&mut stream, "TRANSACTION ISOLATION LEVEL").await, "read uncommitted");
	all_succeed(&mut stream, &["ROLLBACK"]).await;

	all_succeed(&mut stream, &["SET default_transaction_isolation = 'READ UNCOMMITTED'"]).await;
	assert_eq!(show(&mut stream, "default_transaction_isolation").await, "read uncommitted");
	all_succeed(&mut stream, &["BEGIN"]).await;
	assert_eq!(show(&mut stream, "TRANSACTION ISOLATION LEVEL").await, "read uncommitted");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	shutdown.cancel();
}

/// The value `SHOW name` answers with.
async fn show(stream: &mut TcpStream, name: &str) -> String {
	let reply = simple(stream, &format!("SHOW {name}")).await;
	assert!(reply.error.is_none(), "SHOW {name}: {reply:?}");
	assert_eq!(reply.rows.len(), 1, "SHOW {name}: {reply:?}");
	reply.rows[0][0].clone().expect("a value")
}

/// The modes `SHOW` reports, as `(isolation, read-only)`.
async fn reported(stream: &mut TcpStream) -> (String, String) {
	(show(stream, "transaction_isolation").await, show(stream, "transaction_read_only").await)
}

fn modes(isolation: &str, read_only: &str) -> (String, String) {
	(isolation.to_owned(), read_only.to_owned())
}

#[tokio::test]
async fn the_transaction_settings_report_the_modes_the_transaction_runs_with() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Between transactions the settings are the defaults: a snapshot, which PostgreSQL calls
	// `repeatable read`, and read-write.
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));

	// The modes of `BEGIN`, in either spelling of it.
	for (begin, expected) in [
		("BEGIN", modes("repeatable read", "off")),
		("BEGIN ISOLATION LEVEL REPEATABLE READ", modes("repeatable read", "off")),
		("BEGIN ISOLATION LEVEL SERIALIZABLE", modes("serializable", "off")),
		("BEGIN READ ONLY", modes("repeatable read", "on")),
		("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY", modes("serializable", "on")),
		(
			"START TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ WRITE",
			modes("serializable", "off"),
		),
	] {
		all_succeed(&mut stream, &[begin]).await;
		assert_eq!(reported(&mut stream).await, expected, "{begin}");
		all_succeed(&mut stream, &["ROLLBACK"]).await;
		assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"), "after {begin}");
	}

	// `SET TRANSACTION` as the first statement of the block changes what is reported, as it
	// changes what the transaction runs with, one mode at a time.
	all_succeed(&mut stream, &["BEGIN", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"]).await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));
	all_succeed(&mut stream, &["SET TRANSACTION READ ONLY"]).await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "on"));
	all_succeed(&mut stream, &["SET TRANSACTION READ WRITE"]).await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));
	all_succeed(&mut stream, &["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "on"));

	// `READ COMMITTED` and `READ UNCOMMITTED` are accepted and reported accurately.
	all_succeed(&mut stream, &["SET TRANSACTION ISOLATION LEVEL READ COMMITTED"]).await;
	assert_eq!(reported(&mut stream).await, modes("read committed", "on"));
	all_succeed(&mut stream, &["SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"]).await;
	assert_eq!(reported(&mut stream).await, modes("read uncommitted", "on"));
	// A refused change (`SNAPSHOT`) leaves them as they were.
	let reply = simple(&mut stream, "SET TRANSACTION SNAPSHOT '00000003-0000001B-1'").await;
	assert_eq!(reply.code(), Some("0A000"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));

	// The end of the block by `COMMIT` restores them, and so does a commit that fails and the
	// end of a block that an error aborted, by either of the statements that end it.
	all_succeed(&mut stream, &["BEGIN", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"]).await;
	all_succeed(&mut stream, &["COMMIT"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));
	all_succeed(&mut stream, &["BEGIN READ ONLY"]).await;
	let _ = simple(&mut stream, "COMMIT").await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));
	for end in ["ROLLBACK", "COMMIT"] {
		all_succeed(&mut stream, &["BEGIN ISOLATION LEVEL SERIALIZABLE"]).await;
		let reply = simple(&mut stream, "SELECT id FROM no_such_table").await;
		assert!(reply.error.is_some(), "{reply:?}");
		all_succeed(&mut stream, &[end]).await;
		assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"), "after {end}");
	}

	// A savepoint holds the modes of the block it belongs to.
	all_succeed(
		&mut stream,
		&["BEGIN", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "SAVEPOINT s"],
	)
	.await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));
	all_succeed(&mut stream, &["SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "ROLLBACK TO s"])
		.await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));
	all_succeed(&mut stream, &["COMMIT"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));

	// `SHOW ALL` lists the same values.
	all_succeed(&mut stream, &["BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY"]).await;
	let reply = simple(&mut stream, "SHOW ALL").await;
	let listed = |name: &str| {
		reply
			.rows
			.iter()
			.find(|row| row[0].as_deref() == Some(name))
			.and_then(|row| row[1].clone())
			.unwrap_or_default()
	};
	assert_eq!(listed("transaction_isolation"), "serializable");
	assert_eq!(listed("transaction_read_only"), "on");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	shutdown.cancel();
}

#[tokio::test]
async fn a_session_default_is_what_the_next_transaction_and_the_settings_between_them_report() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	all_succeed(&mut stream, &["SET default_transaction_isolation = 'serializable'"]).await;
	assert_eq!(show(&mut stream, "default_transaction_isolation").await, "serializable");
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));

	// `BEGIN` takes the default unless it names a level.
	all_succeed(&mut stream, &["BEGIN"]).await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));
	all_succeed(&mut stream, &["ROLLBACK", "BEGIN ISOLATION LEVEL REPEATABLE READ"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));
	all_succeed(&mut stream, &["COMMIT"]).await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "off"));

	all_succeed(&mut stream, &["SET default_transaction_isolation = 'repeatable read'"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));
	shutdown.cancel();
}

#[tokio::test]
async fn set_of_a_transaction_setting_is_the_set_transaction_of_its_mode() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	// In a block, before a statement, in every scope: reported, and enforced as `SET
	// TRANSACTION` enforces it.
	for (set, expected) in [
		("SET transaction_isolation = 'serializable'", modes("serializable", "off")),
		("SET SESSION transaction_isolation TO serializable", modes("serializable", "off")),
		("SET LOCAL transaction_isolation = 'repeatable read'", modes("repeatable read", "off")),
		("SET transaction_read_only = on", modes("repeatable read", "on")),
		("SET LOCAL transaction_read_only = 'true'", modes("repeatable read", "on")),
		("SET transaction_read_only TO 1", modes("repeatable read", "on")),
	] {
		all_succeed(&mut stream, &["BEGIN", set]).await;
		assert_eq!(reported(&mut stream).await, expected, "{set}");
		all_succeed(&mut stream, &["ROLLBACK"]).await;
		assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"), "after {set}");
	}
	all_succeed(&mut stream, &["BEGIN", "SET transaction_read_only = on"]).await;
	let reply = simple(&mut stream, "INSERT INTO tt (id, v) VALUES (1, 10)").await;
	assert!(reply.error.is_some(), "a write in a transaction set read-only: {reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	all_succeed(
		&mut stream,
		&[
			"BEGIN",
			"SET transaction_read_only = on",
			"SET transaction_read_only = off",
			"INSERT INTO tt (id, v) VALUES (2, 20)",
			"COMMIT",
		],
	)
	.await;
	let reply = simple(&mut stream, "SELECT id FROM tt ORDER BY id").await;
	assert_eq!(values(&reply), ["2"], "{reply:?}");

	// After a statement a different level is refused as `SET TRANSACTION` refuses it, and the
	// level the transaction has is accepted.
	all_succeed(&mut stream, &["BEGIN", "SELECT id FROM tt"]).await;
	all_succeed(&mut stream, &["SET transaction_isolation = 'repeatable read'"]).await;
	let reply = simple(&mut stream, "SET transaction_isolation = 'serializable'").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(reply.message(), "SET TRANSACTION ISOLATION LEVEL must be called before any query");
	all_succeed(&mut stream, &["ROLLBACK"]).await;

	// Outside a block the transaction the value was for has already ended: it is checked, and
	// nothing is reported or enforced.
	all_succeed(
		&mut stream,
		&["SET transaction_isolation = 'serializable'", "SET transaction_read_only = on"],
	)
	.await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));
	all_succeed(&mut stream, &["INSERT INTO tt (id, v) VALUES (3, 30)"]).await;

	// What PostgreSQL refuses, with its SQLSTATE.
	for (set, code, message) in [
		(
			"SET transaction_read_only = 'maybe'",
			"22023",
			"parameter \"transaction_read_only\" requires a Boolean value",
		),
		(
			"SET transaction_isolation = 'default'",
			"22023",
			"invalid value for parameter \"transaction_isolation\": \"default\"",
		),
		(
			"SET transaction_isolation TO DEFAULT",
			"0A000",
			"parameter \"transaction_isolation\" cannot be reset",
		),
		(
			"SET LOCAL transaction_read_only TO DEFAULT",
			"0A000",
			"parameter \"transaction_read_only\" cannot be reset",
		),
		(
			"RESET transaction_isolation",
			"0A000",
			"parameter \"transaction_isolation\" cannot be reset",
		),
		(
			"RESET transaction_read_only",
			"0A000",
			"parameter \"transaction_read_only\" cannot be reset",
		),
	] {
		let reply = simple(&mut stream, set).await;
		assert_eq!(reply.code(), Some(code), "{set}: {reply:?}");
		assert_eq!(reply.message(), message, "{set}");
	}
	// `read uncommitted` is accepted, while invalid isolation names are refused (22023).
	all_succeed(&mut stream, &["BEGIN", "SET transaction_isolation = 'read uncommitted'"]).await;
	assert_eq!(reported(&mut stream).await, modes("read uncommitted", "off"));
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	let reply = simple(&mut stream, "SET transaction_isolation = 'snapshot'").await;
	assert_eq!(reply.code(), Some("22023"), "{reply:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn reset_all_leaves_the_modes_of_the_transaction_as_they_are() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(
		&mut stream,
		&[
			"BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY",
			"SET LOCAL TimeZone = 'Asia/Tokyo'",
			"RESET ALL",
		],
	)
	.await;
	assert_eq!(reported(&mut stream).await, modes("serializable", "on"));
	assert_eq!(show(&mut stream, "TimeZone").await, "UTC");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	assert_eq!(reported(&mut stream).await, modes("repeatable read", "off"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_default_read_only_mode_that_nothing_enforces_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	// A statement outside a block, and a block that names no mode, would run read-write
	// whatever the setting said, so the setting cannot be turned on.
	for set in [
		"SET default_transaction_read_only = on",
		"SET default_transaction_read_only TO true",
		"SET SESSION default_transaction_read_only = 1",
	] {
		let reply = simple(&mut stream, set).await;
		assert_eq!(reply.code(), Some("0A000"), "{set}: {reply:?}");
		assert!(
			reply.message().starts_with("default_transaction_read_only = on is not supported"),
			"{set}: {reply:?}"
		);
	}
	all_succeed(&mut stream, &["BEGIN"]).await;
	let reply = simple(&mut stream, "SET LOCAL default_transaction_read_only = on").await;
	assert_eq!(reply.code(), Some("0A000"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	let reply = simple(&mut stream, "SET default_transaction_read_only = 'maybe'").await;
	assert_eq!(reply.code(), Some("22023"), "{reply:?}");
	assert_eq!(show(&mut stream, "default_transaction_read_only").await, "off");

	// Off is what it is, in any spelling, and a write goes through.
	all_succeed(
		&mut stream,
		&[
			"SET default_transaction_read_only = off",
			"SET default_transaction_read_only = 'false'",
			"INSERT INTO tt (id, v) VALUES (1, 10)",
		],
	)
	.await;
	assert_eq!(show(&mut stream, "default_transaction_read_only").await, "off");
	shutdown.cancel();
}

#[tokio::test]
async fn pg_settings_lists_the_modes_at_the_values_a_new_connection_reports() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for name in [
		"transaction_isolation",
		"transaction_read_only",
		"default_transaction_isolation",
		"default_transaction_read_only",
		"transaction_deferrable",
		"default_transaction_deferrable",
	] {
		let reply =
			simple(&mut stream, &format!("SELECT setting FROM pg_settings WHERE name = '{name}'"))
				.await;
		assert_eq!(values(&reply), [show(&mut stream, name).await.as_str()], "{name}: {reply:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn show_transaction_isolation_level_answers_with_the_transaction_isolation_setting() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	assert_eq!(show(&mut stream, "TRANSACTION ISOLATION LEVEL").await, "repeatable read");
	all_succeed(&mut stream, &["BEGIN ISOLATION LEVEL SERIALIZABLE"]).await;
	assert_eq!(show(&mut stream, "transaction isolation level").await, "serializable");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	assert_eq!(show(&mut stream, "TRANSACTION ISOLATION LEVEL").await, "repeatable read");
	shutdown.cancel();
}

/// `[NOT] DEFERRABLE` is accepted on any transaction, as PostgreSQL accepts it (it acts on one that
/// is serializable and read-only, and is ignored on any other), and `transaction_deferrable`
/// reports what the transaction was given.
#[tokio::test]
async fn deferrable_is_accepted_whatever_the_other_modes_and_reported_by_its_setting() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "off");
	assert_eq!(show(&mut stream, "default_transaction_deferrable").await, "off");

	// Outside a block PostgreSQL warns and changes nothing.
	let reply = simple(&mut stream, "SET TRANSACTION DEFERRABLE").await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(reply.notices.first().map(|(code, _)| code.as_str()), Some("25P01"), "{reply:?}");
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "off");

	// After the modes that make it act, and after the ones that make it inert, alike.
	for begin in [
		"BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY",
		"BEGIN ISOLATION LEVEL SERIALIZABLE READ WRITE",
		"BEGIN ISOLATION LEVEL REPEATABLE READ",
		"BEGIN READ ONLY",
		"BEGIN",
	] {
		all_succeed(&mut stream, &[begin]).await;
		assert_eq!(show(&mut stream, "transaction_deferrable").await, "off", "{begin}");
		all_succeed(&mut stream, &["SET TRANSACTION DEFERRABLE"]).await;
		assert_eq!(show(&mut stream, "transaction_deferrable").await, "on", "{begin}");
		all_succeed(&mut stream, &["SET TRANSACTION NOT DEFERRABLE"]).await;
		assert_eq!(show(&mut stream, "transaction_deferrable").await, "off", "{begin}");
		all_succeed(&mut stream, &["SET TRANSACTION DEFERRABLE", "ROLLBACK"]).await;
		// The transaction's own mode ends with it.
		assert_eq!(show(&mut stream, "transaction_deferrable").await, "off", "after {begin}");
	}

	// The modes may come in any order, and a later mode keeps the one given before it.
	all_succeed(
		&mut stream,
		&[
			"BEGIN",
			"SET TRANSACTION DEFERRABLE",
			"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY",
		],
	)
	.await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "on");
	assert_eq!(reported(&mut stream).await, modes("serializable", "on"));
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	all_succeed(
		&mut stream,
		&[
			"BEGIN",
			"SET TRANSACTION READ ONLY",
			"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
			"SET TRANSACTION DEFERRABLE",
		],
	)
	.await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "on");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	all_succeed(
		&mut stream,
		&["BEGIN", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE"],
	)
	.await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "on");
	all_succeed(&mut stream, &["ROLLBACK"]).await;

	// `BEGIN` and `START TRANSACTION` take the mode too, with or without the modes that make it
	// act.
	for (begin, expected) in [
		("BEGIN DEFERRABLE", "on"),
		("BEGIN NOT DEFERRABLE", "off"),
		("BEGIN ISOLATION LEVEL SERIALIZABLE DEFERRABLE", "on"),
		("BEGIN READ ONLY DEFERRABLE", "on"),
		("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE", "on"),
		("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY NOT DEFERRABLE", "off"),
		("START TRANSACTION DEFERRABLE", "on"),
		("START TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE", "on"),
	] {
		all_succeed(&mut stream, &[begin]).await;
		assert_eq!(show(&mut stream, "transaction_deferrable").await, expected, "{begin}");
		all_succeed(&mut stream, &["ROLLBACK"]).await;
	}
	shutdown.cancel();
}

/// The session's default is what a `BEGIN` that names no mode takes, and `SET` of the setting is
/// the `SET TRANSACTION` of the mode.
#[tokio::test]
async fn the_deferrable_setting_follows_the_session_default_and_set_transaction() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	all_succeed(&mut stream, &["CREATE TABLE tt (id INT PRIMARY KEY, v INT)"]).await;

	all_succeed(&mut stream, &["SET default_transaction_deferrable = on"]).await;
	assert_eq!(show(&mut stream, "default_transaction_deferrable").await, "on");
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "on");
	all_succeed(&mut stream, &["BEGIN"]).await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "on");
	all_succeed(&mut stream, &["COMMIT", "BEGIN NOT DEFERRABLE"]).await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "off");
	all_succeed(&mut stream, &["COMMIT", "RESET default_transaction_deferrable"]).await;
	assert_eq!(show(&mut stream, "default_transaction_deferrable").await, "off");
	let reply = simple(&mut stream, "SET default_transaction_deferrable = maybe").await;
	assert_eq!(reply.code(), Some("22023"), "{reply:?}");

	// `SET` of the setting in a block is `SET TRANSACTION DEFERRABLE`, with its checks.
	all_succeed(&mut stream, &["BEGIN", "SET transaction_deferrable = on"]).await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "on");
	all_succeed(&mut stream, &["SET LOCAL transaction_deferrable TO false"]).await;
	assert_eq!(show(&mut stream, "transaction_deferrable").await, "off");
	let reply = simple(&mut stream, "SET transaction_deferrable = 2").await;
	assert_eq!(reply.code(), Some("22023"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK", "BEGIN", "SELECT id FROM tt"]).await;
	let reply = simple(&mut stream, "SET transaction_deferrable = on").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert_eq!(reply.message(), "SET TRANSACTION [NOT] DEFERRABLE must be called before any query");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	// There is no value to reset it to.
	all_succeed(&mut stream, &["BEGIN"]).await;
	let reply = simple(&mut stream, "RESET transaction_deferrable").await;
	assert_eq!(reply.code(), Some("0A000"), "{reply:?}");
	all_succeed(&mut stream, &["ROLLBACK"]).await;
	shutdown.cancel();
}

#[tokio::test]
async fn serializable_transaction_with_cold_serial_commits_cleanly() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	for round in 0..2 {
		if round > 0 {
			all_succeed(&mut stream, &["DROP TABLE post", "DROP TABLE category"]).await;
		}
		all_succeed(
			&mut stream,
			&[
				"CREATE TABLE post (id SERIAL PRIMARY KEY, title VARCHAR(255) NOT NULL)",
				"CREATE TABLE category (id SERIAL PRIMARY KEY, name VARCHAR(255) NOT NULL)",
				"START TRANSACTION",
				"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
			],
		)
		.await;
		assert_eq!(show(&mut stream, "TRANSACTION ISOLATION LEVEL").await, "serializable");
		all_succeed(
			&mut stream,
			&[
				"INSERT INTO post (title) VALUES ('Post #1')",
				"INSERT INTO category (name) VALUES ('Category #1')",
				"COMMIT",
			],
		)
		.await;
		let post = simple(&mut stream, "SELECT title FROM post").await;
		assert_eq!(post.rows, vec![vec![Some("Post #1".to_owned())]]);
		let cat = simple(&mut stream, "SELECT name FROM category").await;
		assert_eq!(cat.rows, vec![vec![Some("Category #1".to_owned())]]);
	}
	shutdown.cancel();
}
