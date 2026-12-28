//! `EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE name(..)` of a statement the connection holds prepared:
//! the plan a schema tool reads the output columns of a query from.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use serde_json::{Value, json};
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

/// What a client sees of one request: the `(name, type oid)` of each column it was told of, the
/// text of each cell, the parameter type oids it was told of, the command tag and the error, as
/// `(SQLSTATE, message)`.
#[derive(Debug, Default)]
struct Reply {
	parameters: Option<Vec<i32>>,
	columns: Option<Vec<(String, i32)>>,
	rows: Vec<Vec<Option<String>>>,
	tag: Option<String>,
	error: Option<(String, String)>,
}

impl Reply {
	/// The plan of the one row an `EXPLAIN` answered.
	fn plan(&self) -> Value {
		assert!(self.error.is_none(), "{:?}", self.error);
		let [row] = self.rows.as_slice() else {
			panic!("one row expected, got {:?}", self.rows);
		};
		let [Some(plan)] = row.as_slice() else {
			panic!("one cell expected, got {row:?}");
		};
		serde_json::from_str(plan).expect("a JSON plan")
	}

	fn error_code(&self) -> &str {
		self.error.as_ref().map(|(code, _)| code.as_str()).unwrap_or("no error")
	}
}

fn reply(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
		let mut cur = &payload[..];
		match kind {
			b'E' => reply.error = Some(error_fields(&payload)),
			b't' => {
				let count = cur.get_i16();
				reply.parameters = Some((0..count).map(|_| cur.get_i32()).collect());
			}
			b'T' => {
				let count = cur.get_i16();
				let mut columns = Vec::new();
				for _ in 0..count {
					let end = cur.iter().position(|b| *b == 0).expect("a column name");
					let name = String::from_utf8_lossy(&cur[..end]).into_owned();
					cur.advance(end + 1 + 4 + 2);
					let oid = cur.get_i32();
					cur.advance(2 + 4 + 2);
					columns.push((name, oid));
				}
				reply.columns = Some(columns);
			}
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
			b'C' => {
				let end = cur.iter().position(|b| *b == 0).expect("a command tag");
				reply.tag = Some(String::from_utf8_lossy(&cur[..end]).into_owned());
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

/// `sql` as the extended protocol's Parse of the statement `name`, Describe of it and Sync: what
/// a driver is told before it binds anything.
async fn prepared(stream: &mut TcpStream, name: &str, sql: &str) -> Reply {
	let mut parse = BytesMut::new();
	parse.put_slice(name.as_bytes());
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut describe = BytesMut::new();
	describe.put_u8(b'S');
	describe.put_slice(name.as_bytes());
	describe.put_u8(0);
	for packet in [message(b'P', &parse), message(b'D', &describe), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("a message");
	}
	reply(read_until_ready(stream).await)
}

/// The extended protocol's Bind of the statement `name` (no parameters, text results), Execute
/// and Sync.
async fn run(stream: &mut TcpStream, name: &str) -> Reply {
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_slice(name.as_bytes());
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(0);
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in [message(b'B', &bind), message(b'E', &execute), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("a message");
	}
	reply(read_until_ready(stream).await)
}

async fn user_table(stream: &mut TcpStream) {
	let sql = "CREATE TABLE \"User\" (id TEXT NOT NULL, \"favoriteAnimal\" TEXT NOT NULL, note TEXT, PRIMARY KEY (id))";
	let reply = simple(stream, sql).await;
	assert!(reply.error.is_none(), "{sql}: {reply:?}");
}

#[tokio::test]
async fn the_plan_of_a_prepared_statement_lists_its_output_columns() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	user_table(&mut stream).await;

	let described =
		prepared(&mut stream, "s2", "SELECT id, \"favoriteAnimal\" FROM \"User\" WHERE id = $1")
			.await;
	assert!(described.error.is_none(), "{described:?}");
	assert_eq!(described.parameters.as_ref().map(Vec::len), Some(1));

	// What the client is told of the EXPLAIN is one json column and no parameter.
	let explain =
		prepared(&mut stream, "s5", "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE s2(NULL)").await;
	assert!(explain.error.is_none(), "{explain:?}");
	assert_eq!(explain.parameters, Some(Vec::new()));
	assert_eq!(explain.columns, Some(vec![("QUERY PLAN".to_owned(), 114)]));

	let answered = run(&mut stream, "s5").await;
	assert_eq!(answered.tag.as_deref(), Some("EXPLAIN"));
	assert_eq!(
		answered.plan(),
		json!([{ "Plan": {
			"Node Type": "Result",
			"Parallel Aware": false,
			"Async Capable": false,
			"Output": ["id", "\"favoriteAnimal\""],
		}}])
	);

	// Without VERBOSE a plan names no output.
	prepared(&mut stream, "s6", "EXPLAIN (FORMAT JSON) EXECUTE s2(NULL)").await;
	let plan = run(&mut stream, "s6").await.plan();
	assert!(plan[0]["Plan"].get("Output").is_none(), "{plan}");
	shutdown.cancel();
}

#[tokio::test]
async fn a_statement_that_returns_no_rows_has_no_output_columns() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	user_table(&mut stream).await;

	prepared(&mut stream, "w", "DELETE FROM \"User\" WHERE id = $1").await;
	prepared(&mut stream, "e", "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE w(NULL)").await;
	let plan = run(&mut stream, "e").await.plan();
	assert_eq!(plan[0]["Plan"]["Output"], json!([]));
	shutdown.cancel();
}

#[tokio::test]
async fn an_explain_of_a_statement_the_connection_does_not_hold_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	user_table(&mut stream).await;

	// Run as a simple query, the EXPLAIN meets no statement of that name.
	let reply = simple(&mut stream, "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE nosuch").await;
	assert_eq!(
		reply.error,
		Some(("26000".to_owned(), "prepared statement \"nosuch\" does not exist".to_owned()))
	);

	// A statement made by PREPARE is held, but not in the extended protocol.
	let made = simple(&mut stream, "PREPARE made AS SELECT id FROM \"User\"").await;
	assert!(made.error.is_none(), "{made:?}");
	let reply = simple(&mut stream, "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE made").await;
	assert_eq!(reply.error_code(), "0A000");

	// The arguments are counted as PostgreSQL counts them.
	prepared(&mut stream, "one", "SELECT id FROM \"User\" WHERE id = $1").await;
	prepared(&mut stream, "bad", "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE one").await;
	let reply = run(&mut stream, "bad").await;
	assert_eq!(
		reply.error,
		Some((
			"42601".to_owned(),
			"wrong number of parameters for prepared statement \"one\"".to_owned()
		))
	);

	// The connection goes on to serve statements.
	let reply = simple(&mut stream, "SELECT id FROM \"User\"").await;
	assert!(reply.error.is_none(), "{reply:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn what_a_plan_cannot_carry_out_is_refused_when_the_statement_is_parsed() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	user_table(&mut stream).await;
	prepared(&mut stream, "s", "SELECT id FROM \"User\"").await;

	for (sql, code) in [
		("EXPLAIN (FORMAT JSON, ANALYZE) EXECUTE s", "0A000"),
		("EXPLAIN (FORMAT JSON, COSTS) EXECUTE s", "0A000"),
		("EXPLAIN (FORMAT TEXT) EXECUTE s", "0A000"),
		("EXPLAIN (VERBOSE) EXECUTE s", "0A000"),
		("EXPLAIN EXECUTE s", "0A000"),
		("EXPLAIN (FORMAT JSON, FROBNICATE) EXECUTE s", "42601"),
		("EXPLAIN (FORMAT BOGUS) EXECUTE s", "22023"),
		("EXPLAIN (FORMAT JSON, VERBOSE maybe) EXECUTE s", "42601"),
	] {
		let reply = prepared(&mut stream, "x", sql).await;
		assert_eq!(reply.error_code(), code, "{sql}: {reply:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_explain_of_a_select_refuses_an_option_with_an_argument_it_cannot_honour() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	user_table(&mut stream).await;

	for sql in [
		"EXPLAIN (FORMAT JSON) SELECT id FROM \"User\"",
		"EXPLAIN (FORMAT XML) SELECT id FROM \"User\"",
		"EXPLAIN (COSTS off) SELECT id FROM \"User\"",
		"EXPLAIN (ANALYZE maybe) SELECT id FROM \"User\"",
	] {
		let reply = simple(&mut stream, sql).await;
		assert_eq!(reply.error_code(), "0A000", "{sql}: {reply:?}");
		assert!(reply.rows.is_empty(), "{sql}: {reply:?}");
	}

	// The options it can honour are answered with the plan.
	for sql in [
		"EXPLAIN SELECT id FROM \"User\"",
		"EXPLAIN (ANALYZE false) SELECT id FROM \"User\"",
		"EXPLAIN (VERBOSE, FORMAT text) SELECT id FROM \"User\"",
	] {
		let reply = simple(&mut stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
		assert!(!reply.rows.is_empty(), "{sql}: {reply:?}");
	}
	shutdown.cancel();
}
