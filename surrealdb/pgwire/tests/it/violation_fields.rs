//! The fields of the error a refused unique key or foreign key answers, which a driver reads the
//! constraint and the table from: the pg adapter of Prisma names the constraint of a violation
//! from the `constraint` field and the model from the `table` field.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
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
		assert_ne!(kind, b'E', "{:?}", Violation::of(&payload));
	}
	stream
}

/// The fields of an ErrorResponse a driver reads.
#[derive(Debug, Default)]
struct Violation {
	code: String,
	message: String,
	table: Option<String>,
	constraint: Option<String>,
}

impl Violation {
	fn of(payload: &[u8]) -> Self {
		let mut violation = Self::default();
		for field in payload.split(|byte| *byte == 0) {
			let Some((&kind, text)) = field.split_first() else {
				break;
			};
			let text = String::from_utf8_lossy(text).into_owned();
			match kind {
				b'C' => violation.code = text,
				b'M' => violation.message = text,
				b't' => violation.table = Some(text),
				b'n' => violation.constraint = Some(text),
				_ => {}
			}
		}
		violation
	}
}

/// The error a simple query answers, `None` when it succeeds.
async fn refused(stream: &mut TcpStream, sql: &str) -> Option<Violation> {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((query.len() + 4) as i32);
	packet.put_slice(&query);
	stream.write_all(&packet).await.expect("a query");
	read_until_ready(stream)
		.await
		.into_iter()
		.find(|(kind, _)| *kind == b'E')
		.map(|(_, payload)| Violation::of(&payload))
}

async fn run(stream: &mut TcpStream, sql: &str) {
	let error = refused(stream, sql).await;
	assert!(error.is_none(), "{sql}: {error:?}");
}

async fn setup(stream: &mut TcpStream) {
	for sql in [
		r#"CREATE TABLE "User" ("id" TEXT NOT NULL, "email" TEXT NOT NULL, CONSTRAINT "User_pkey" PRIMARY KEY ("id"))"#,
		r#"CREATE UNIQUE INDEX "User_email_key" ON "User" ("email")"#,
		r#"CREATE TABLE "Post" ("id" TEXT NOT NULL, "authorId" TEXT NOT NULL, CONSTRAINT "Post_pkey" PRIMARY KEY ("id"))"#,
		r#"ALTER TABLE "Post" ADD CONSTRAINT "Post_authorId_fkey" FOREIGN KEY ("authorId") REFERENCES "User" ("id")"#,
		r#"INSERT INTO "User" ("id", "email") VALUES ('u1', 'a@x')"#,
	] {
		run(stream, sql).await;
	}
}

#[tokio::test]
async fn a_duplicate_key_names_the_constraint_of_the_key_and_its_table() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	let error = refused(&mut stream, r#"INSERT INTO "User" ("id", "email") VALUES ('u1', 'b@x')"#)
		.await
		.expect("a duplicate key is refused");
	assert_eq!(error.code, "23505");
	assert_eq!(error.message, "duplicate key value violates unique constraint \"User_pkey\"");
	assert_eq!(error.table.as_deref(), Some("User"));
	assert_eq!(error.constraint.as_deref(), Some("User_pkey"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_duplicate_value_of_a_unique_index_names_the_index_and_its_table() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	let error = refused(&mut stream, r#"INSERT INTO "User" ("id", "email") VALUES ('u2', 'a@x')"#)
		.await
		.expect("a duplicate value is refused");
	assert_eq!(error.code, "23505");
	assert_eq!(error.message, "duplicate key value violates unique constraint \"User_email_key\"");
	assert_eq!(error.table.as_deref(), Some("User"));
	assert_eq!(error.constraint.as_deref(), Some("User_email_key"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_link_to_no_row_names_the_foreign_key_and_its_table() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	setup(&mut stream).await;

	let error =
		refused(&mut stream, r#"INSERT INTO "Post" ("id", "authorId") VALUES ('p1', 'nobody')"#)
			.await
			.expect("a link to no row is refused");
	assert_eq!(error.code, "23503");
	assert_eq!(
		error.message,
		"insert or update on table \"Post\" violates foreign key constraint \"Post_authorId_fkey\""
	);
	assert_eq!(error.table.as_deref(), Some("Post"));
	assert_eq!(error.constraint.as_deref(), Some("Post_authorId_fkey"));
	shutdown.cancel();
}
