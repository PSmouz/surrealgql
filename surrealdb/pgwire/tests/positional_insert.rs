// Awaiting a datastore constructor lays out the sealed async bodies it reaches, which nest deeper
// than the default recursion limit.
#![recursion_limit = "256"]

//! An `INSERT ... VALUES` that lists no columns is refused on the wire, when it is described as
//! well as when it runs, and nothing is written: a stored table keeps no record of the order its
//! columns were declared in, and the wire lowers each statement of a query on its own, so no
//! statement of a request can create the table the `INSERT` names.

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

/// A server over a datastore whose `test`/`test` database `setup` has defined, in SurrealQL.
async fn start(setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("a datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	let setup = format!("DEFINE NAMESPACE test; DEFINE DATABASE test; {setup}");
	for result in ds.execute(&setup, &session, None).await.expect("a setup") {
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

/// What a client sees of one statement: the text of each cell, and the error, as `(SQLSTATE,
/// message)`.
#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String)>,
}

fn reply(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
		let mut cur = &payload[..];
		match kind {
			b'E' => reply.error = Some(error_fields(&payload)),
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

/// `sql` as a simple query.
async fn simple(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((query.len() + 4) as i32);
	packet.put_slice(&query);
	stream.write_all(&packet).await.expect("a query");
	reply(read_until_ready(stream).await)
}

/// The `rows` of `sql`, sorted: a NULL is `None`, and sorts first.
async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let reply = simple(stream, sql).await;
	assert!(reply.error.is_none(), "{sql}: {reply:?}");
	let mut rows = reply.rows;
	rows.sort();
	rows
}

async fn run(stream: &mut TcpStream, statements: &[&str]) {
	for sql in statements {
		let reply = simple(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
}

fn cells(rows: &[&[Option<&str>]]) -> Vec<Vec<Option<String>>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.map(str::to_owned)).collect()).collect()
}

/// The type OIDs the server announces for the parameters of `sql`, and the error of its Parse.
async fn describe_parameters(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<i32>, (String, String)> {
	let mut request = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	request.put_u8(b'P');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);
	// Describe the statement, then Sync.
	request.put_slice(&[b'D', 0, 0, 0, 6, b'S', 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("a parse");
	let mut oids = Vec::new();
	let mut error = None;
	for (kind, payload) in read_until_ready(stream).await {
		let mut cur = &payload[..];
		match kind {
			b't' => {
				let count = cur.get_i16();
				oids = (0..count).map(|_| cur.get_i32()).collect();
			}
			b'E' => error = Some(error_fields(&payload)),
			_ => {}
		}
	}
	error.map_or(Ok(oids), Err)
}

/// `sql` with the text parameters `params`, whose types the client leaves unspecified, through
/// Parse, Bind, Execute and Sync.
async fn execute_with(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Reply {
	let mut request = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	request.put_u8(b'P');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_u8(0);
	body.put_i16(0);
	body.put_i16(params.len() as i16);
	for value in params {
		body.put_i32(value.len() as i32);
		body.put_slice(value.as_bytes());
	}
	body.put_i16(0);
	request.put_u8(b'B');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);
	request.put_slice(&[b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("an execution");
	reply(read_until_ready(stream).await)
}

/// The error of a statement that was refused for want of the order a table declares its columns
/// in: `(SQLSTATE, message)`.
fn is_unordered_refusal(error: &(String, String)) -> bool {
	error.0 == "0A000" && error.1.ends_with("list the columns")
}

#[tokio::test]
async fn a_table_with_declared_order_accepts_positional_inserts_while_unordered_tables_refuse() {
	let (addr, shutdown) = start(
		"DEFINE TABLE loose SCHEMALESS; DEFINE TABLE pre SCHEMAFULL; DEFINE FIELD a ON pre TYPE int;",
	)
	.await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE ordered (a INT, b TEXT)",
			"CREATE TABLE swapped (z INT, a INT)",
			"CREATE TABLE idlast (v INT, id INT PRIMARY KEY)",
			"CREATE TABLE pk (id INT PRIMARY KEY, v INT)",
		],
	)
	.await;
	for sql in [
		"INSERT INTO ordered VALUES (1, 'x')",
		"INSERT INTO ordered VALUES (2, 'y'), (3, 'z')",
		"INSERT INTO swapped VALUES (1, 2)",
		"INSERT INTO idlast VALUES (7, 8)",
		"INSERT INTO pk VALUES (1, 10)",
		"INSERT INTO pk VALUES (1, 11) ON CONFLICT (id) DO NOTHING",
		"INSERT INTO pk VALUES (2, 12) RETURNING id, v",
	] {
		let reply = simple(&mut stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT a, b FROM ordered ORDER BY a").await,
		cells(&[&[Some("1"), Some("x")], &[Some("2"), Some("y")], &[Some("3"), Some("z")]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT z, a FROM swapped").await,
		cells(&[&[Some("1"), Some("2")]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT v, id FROM idlast").await,
		cells(&[&[Some("7"), Some("8")]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, v FROM pk ORDER BY id").await,
		cells(&[&[Some("1"), Some("10")], &[Some("2"), Some("12")]])
	);

	let too_many = simple(&mut stream, "INSERT INTO pk VALUES (3, 13, 99)").await;
	let (code, message) = too_many.error.expect("too many values refused");
	assert_eq!(code, "42601");
	assert!(message.ends_with("INSERT has more expressions than target columns"), "{message}");

	// Native SurrealQL tables without stored column order still require an explicit column list.
	for sql in ["INSERT INTO loose VALUES (1, 'x')", "INSERT INTO pre VALUES (1)"] {
		let reply = simple(&mut stream, sql).await;
		let error = reply.error.unwrap_or_else(|| panic!("{sql} was accepted"));
		assert!(is_unordered_refusal(&error), "{sql}: {error:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_table_a_statement_of_the_same_query_creates_accepts_positional_insert() {
	let (addr, shutdown) = start("").await;
	let mut stream = connect(addr).await;
	let reply = simple(
		&mut stream,
		"CREATE TABLE zz (z INT, a INT); INSERT INTO zz VALUES (1, 2); SELECT z, a FROM zz",
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(reply.rows, cells(&[&[Some("1"), Some("2")]]));
	shutdown.cancel();
}

#[tokio::test]
async fn more_values_than_listed_columns_are_refused_as_postgresql_refuses_them() {
	let (addr, shutdown) = start("").await;
	let mut stream = connect(addr).await;
	run(&mut stream, &["CREATE TABLE m (a INT, b TEXT)"]).await;
	let reply = simple(&mut stream, "INSERT INTO m (a) VALUES (1, 'x')").await;
	let (code, message) = reply.error.expect("a refusal");
	assert_eq!(code, "42601");
	assert!(message.ends_with("INSERT has more expressions than target columns"), "{message}");
	assert!(rows(&mut stream, "SELECT a, b FROM m").await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn an_insert_select_without_a_column_list_is_written_by_the_names_of_the_query() {
	let (addr, shutdown) = start("").await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE src (a INT, b TEXT)",
			"INSERT INTO src (a, b) VALUES (1, 'one'), (2, 'two')",
			"CREATE TABLE dst (a INT, b TEXT)",
			"INSERT INTO dst SELECT a, b FROM src",
		],
	)
	.await;
	assert_eq!(
		rows(&mut stream, "SELECT a, b FROM dst").await,
		cells(&[&[Some("1"), Some("one")], &[Some("2"), Some("two")]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn describing_and_executing_positional_values_uses_declared_order_and_refuses_unordered() {
	let (addr, shutdown) =
		start("DEFINE TABLE pre SCHEMAFULL; DEFINE FIELD a ON pre TYPE int;").await;
	let mut stream = connect(addr).await;
	run(&mut stream, &["CREATE TABLE p (id INT PRIMARY KEY, a INT, b TEXT)"]).await;

	let described =
		describe_parameters(&mut stream, "INSERT INTO p VALUES ($1, $2, $3)").await.expect("3");
	assert_eq!(described.len(), 3);
	let reply =
		execute_with(&mut stream, "INSERT INTO p VALUES ($1, $2, $3)", &["1", "10", "x"]).await;
	assert!(reply.error.is_none(), "{reply:?}");
	let partial =
		describe_parameters(&mut stream, "INSERT INTO p VALUES ($1, $2)").await.expect("2");
	assert_eq!(partial.len(), 2);
	let reply = execute_with(&mut stream, "INSERT INTO p VALUES ($1, $2)", &["2", "20"]).await;
	assert!(reply.error.is_none(), "{reply:?}");

	// A SurrealQL table without stored column order is still refused at Describe and Execute.
	let error =
		describe_parameters(&mut stream, "INSERT INTO pre VALUES ($1)").await.expect_err("pre");
	assert!(is_unordered_refusal(&error), "{error:?}");
	let reply = execute_with(&mut stream, "INSERT INTO pre VALUES ($1)", &["1"]).await;
	let error = reply.error.expect("pre execute refused");
	assert!(is_unordered_refusal(&error), "{error:?}");

	// A statement that lists its columns is described and run as well.
	let listed = describe_parameters(&mut stream, "INSERT INTO p (id, a, b) VALUES ($1, $2, $3)")
		.await
		.expect("a listed insert");
	assert_eq!(listed.len(), 3);
	let reply = execute_with(
		&mut stream,
		"INSERT INTO p (id, a, b) VALUES ($1, $2, $3)",
		&["3", "30", "y"],
	)
	.await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(
		rows(&mut stream, "SELECT id, a, b FROM p ORDER BY id").await,
		cells(&[
			&[Some("1"), Some("10"), Some("x")],
			&[Some("2"), Some("20"), None],
			&[Some("3"), Some("30"), Some("y")],
		])
	);
	shutdown.cancel();
}
