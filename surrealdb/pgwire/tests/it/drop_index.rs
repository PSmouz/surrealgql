//! `DROP INDEX` over the wire, one statement per request as a client sends them: an ORM drops an
//! index by the name it loaded, the index of a constraint is refused and stays, a name that is no
//! index is refused with the code PostgreSQL gives it, and an index the catalog views do not list
//! is dropped by name too.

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

/// The SQLSTATE and the message of the error `sql` fails with, which must fail, without the
/// `PostgreSQL DDL lowering error: ` head the listener puts before the planner's own words.
async fn refused(stream: &mut TcpStream, sql: &str) -> (String, String) {
	let (code, message) =
		exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} was accepted"));
	let reason = message.strip_prefix("PostgreSQL DDL lowering error: ").unwrap_or(&message);
	(code, reason.to_owned())
}

/// The names of the indexes of the table `table`, in name order, as `pg_index` lists them.
async fn index_names(stream: &mut TcpStream, table: &str) -> Vec<String> {
	rows(
		stream,
		&format!(
			"SELECT i.relname FROM pg_index x INNER JOIN pg_class i ON i.oid = x.indexrelid \
			 INNER JOIN pg_class t ON t.oid = x.indrelid WHERE t.relname = '{table}' \
			 ORDER BY i.relname"
		),
	)
	.await
	.into_iter()
	.map(|row| row[0].clone().expect("an index name"))
	.collect()
}

/// The statements TypeORM sends when it creates a table with the indexes of its entity.
async fn create_student(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"student\" (\"id\" integer NOT NULL, \"name\" character varying NOT NULL, \
		 \"code\" character varying NOT NULL, CONSTRAINT \"PK_student\" PRIMARY KEY (\"id\"))",
	)
	.await;
	run(stream, "CREATE INDEX \"student_name_index\" ON \"student\" (\"name\")").await;
	run(stream, "CREATE UNIQUE INDEX \"IDX_student_code\" ON \"student\" (\"code\")").await;
}

#[tokio::test]
async fn an_index_an_orm_created_is_dropped_by_the_name_it_loaded() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	create_student(&mut stream).await;
	run(&mut stream, "INSERT INTO \"student\" (\"id\", \"name\", \"code\") VALUES (1, 'a', 'x')")
		.await;
	let (code, _) = refused(
		&mut stream,
		"INSERT INTO \"student\" (\"id\", \"name\", \"code\") VALUES (2, 'b', 'x')",
	)
	.await;
	assert_eq!(code, "23505", "the unique index refuses the code of another student");
	assert_eq!(
		index_names(&mut stream, "student").await,
		["IDX_student_code", "PK_student", "student_name_index"]
	);

	assert_eq!(
		run(&mut stream, "DROP INDEX \"public\".\"student_name_index\"").await,
		"DROP INDEX"
	);
	assert_eq!(run(&mut stream, "DROP INDEX \"IDX_student_code\"").await, "DROP INDEX");
	assert_eq!(index_names(&mut stream, "student").await, ["PK_student"]);
	run(&mut stream, "INSERT INTO \"student\" (\"id\", \"name\", \"code\") VALUES (2, 'b', 'x')")
		.await;
	assert_eq!(
		rows(&mut stream, "SELECT \"id\" FROM \"student\" WHERE \"code\" = 'x' ORDER BY \"id\"")
			.await,
		[[some("1")], [some("2")]].map(Vec::from).to_vec(),
		"the unique index no longer refuses the write"
	);

	// The same statement as a prepared statement, and again for an index that is gone.
	run(&mut stream, "CREATE INDEX \"student_name_index\" ON \"student\" (\"name\")").await;
	let reply = extended(&mut stream, "DROP INDEX \"student_name_index\"").await;
	assert_eq!(reply.error, None);
	assert_eq!(reply.tags, ["DROP INDEX"]);
	assert_eq!(run(&mut stream, "DROP INDEX IF EXISTS \"student_name_index\"").await, "DROP INDEX");
	shutdown.cancel();
}

#[tokio::test]
async fn the_index_of_a_constraint_is_refused_and_stays_and_the_constraint_is_dropped_by_its_name()
{
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE \"member\" (\"id\" integer PRIMARY KEY, \"email\" text UNIQUE, \"n\" integer)",
	)
	.await;
	run(&mut stream, "INSERT INTO \"member\" (\"id\", \"email\") VALUES (1, 'a')").await;
	for sql in [
		"DROP INDEX member_pkey",
		"DROP INDEX member_email_uniq",
		"DROP INDEX IF EXISTS member_email_uniq CASCADE",
	] {
		let (code, message) = refused(&mut stream, sql).await;
		assert_eq!(code, "2BP01", "{sql}: {message}");
		assert!(message.starts_with("cannot drop index member_"), "{message}");
		assert!(message.ends_with(" on table member requires it"), "{message}");
	}
	assert_eq!(
		refused(&mut stream, "INSERT INTO \"member\" (\"id\", \"email\") VALUES (2, 'a')").await.0,
		"23505",
		"the refused statement left the unique constraint in force"
	);
	run(&mut stream, "ALTER TABLE \"member\" DROP CONSTRAINT member_email_uniq").await;
	run(&mut stream, "INSERT INTO \"member\" (\"id\", \"email\") VALUES (2, 'a')").await;
	shutdown.cancel();
}

#[tokio::test]
async fn what_drop_index_cannot_find_is_refused_with_the_codes_postgresql_gives() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE \"item\" (\"id\" integer PRIMARY KEY, \"a\" integer)").await;
	run(&mut stream, "CREATE INDEX \"item_a_idx\" ON \"item\" (\"a\")").await;

	let (code, message) = refused(&mut stream, "DROP INDEX \"item_none_idx\"").await;
	assert_eq!(
		(code.as_str(), message.as_str()),
		("42704", "index \"item_none_idx\" does not exist")
	);
	let (code, message) = refused(&mut stream, "DROP INDEX nosuch.item_a_idx").await;
	assert_eq!((code.as_str(), message.as_str()), ("3F000", "schema \"nosuch\" does not exist"));
	for sql in ["DROP INDEX \"item\"", "DROP INDEX IF EXISTS \"item\""] {
		let (code, message) = refused(&mut stream, sql).await;
		assert_eq!(
			(code.as_str(), message.as_str()),
			("42809", "\"item\" is not an index"),
			"{sql}"
		);
	}
	assert_eq!(run(&mut stream, "DROP INDEX IF EXISTS \"item_none_idx\"").await, "DROP INDEX");
	assert_eq!(run(&mut stream, "DROP INDEX IF EXISTS nosuch.item_a_idx").await, "DROP INDEX");

	// A list is all or nothing: the first index stays when the second is missing.
	assert_eq!(
		refused(&mut stream, "DROP INDEX \"item_a_idx\", \"item_none_idx\"").await.0,
		"42704"
	);
	assert_eq!(index_names(&mut stream, "item").await, ["item_a_idx", "item_pkey"]);
	assert_eq!(
		run(&mut stream, "DROP INDEX IF EXISTS \"item_none_idx\", \"item_a_idx\"").await,
		"DROP INDEX"
	);
	assert_eq!(index_names(&mut stream, "item").await, ["item_pkey"]);
	shutdown.cancel();
}

#[tokio::test]
async fn an_hnsw_index_is_dropped_by_name_although_the_catalog_views_do_not_list_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE EXTENSION IF NOT EXISTS vector").await;
	run(&mut stream, "CREATE TABLE \"doc\" (\"id\" integer PRIMARY KEY, \"embedding\" vector(3))")
		.await;
	let define =
		"CREATE INDEX \"doc_embedding_idx\" ON \"doc\" USING hnsw (\"embedding\" vector_l2_ops)";
	run(&mut stream, define).await;
	assert_eq!(index_names(&mut stream, "doc").await, ["doc_pkey"], "the views do not list it");
	assert!(exec(&mut stream, define).await.error.is_some(), "the index is defined");

	assert_eq!(run(&mut stream, "DROP INDEX \"doc_embedding_idx\"").await, "DROP INDEX");
	run(&mut stream, define).await;
	shutdown.cancel();
}
