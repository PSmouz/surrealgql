//! Which statements make `SET TRANSACTION` too late.
//!
//! PostgreSQL refuses `SET TRANSACTION ISOLATION LEVEL` (25001) once its transaction has taken its
//! snapshot, and statements take it at different points of their life: a `SELECT`, `INSERT`,
//! `UPDATE`, `DELETE`, `EXPLAIN` and `CREATE MATERIALIZED VIEW` take it when they are parsed, when
//! a portal is bound to them and when they run; a utility statement such as `CREATE TABLE`,
//! `COMMENT` or `PREPARE` takes it when it runs; transaction control, `SET`, `SHOW` and `RESET` do
//! not take it. A statement that the connection answers itself, as it does an advisory lock
//! function, takes it as a statement that reaches the engine does.
//!
//! The classes below were measured on PostgreSQL 17.11: `BEGIN ISOLATION LEVEL REPEATABLE READ`,
//! the statement sent in one of the shapes of [`Shape`], then `SET TRANSACTION ISOLATION LEVEL
//! SERIALIZABLE`. PostgreSQL accepts `SET TRANSACTION READ ONLY` after every one of them; the
//! connection accepts it too unless the statement has run in the datastore transaction, which
//! it cannot replace after that.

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

/// What a client sees of one request: the error, as `(SQLSTATE, message)`, and the command tags.
#[derive(Debug, Default)]
struct Reply {
	tags: Vec<String>,
	error: Option<(String, String)>,
}

impl Reply {
	fn code(&self) -> Option<&str> {
		self.error.as_ref().map(|(code, _)| code.as_str())
	}
}

fn reply(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
		match kind {
			b'E' => reply.error = Some(error_fields(&payload)),
			b'C' => reply.tags.push(
				String::from_utf8_lossy(payload.split(|byte| *byte == 0).next().unwrap_or(&[]))
					.into_owned(),
			),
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

fn parse(name: &str, sql: &str) -> BytesMut {
	let mut body = BytesMut::new();
	body.put_slice(name.as_bytes());
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	message(b'P', &body)
}

fn describe(name: &str) -> BytesMut {
	let mut body = BytesMut::new();
	body.put_u8(b'S');
	body.put_slice(name.as_bytes());
	body.put_u8(0);
	message(b'D', &body)
}

fn bind(statement: &str) -> BytesMut {
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(statement.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	body.put_i16(0);
	body.put_i16(0);
	message(b'B', &body)
}

fn execute() -> BytesMut {
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_i32(0);
	message(b'E', &body)
}

/// The extended-protocol messages `packets`, then a Sync.
async fn extended(stream: &mut TcpStream, packets: &[BytesMut]) -> Reply {
	for packet in packets.iter().chain([&message(b'S', &[])]) {
		stream.write_all(packet).await.expect("a message");
	}
	reply(read_until_ready(stream).await)
}

/// How far a statement is taken before `SET TRANSACTION` follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
	/// A simple query.
	Simple,
	/// Parse of the unnamed statement.
	Parse,
	/// Parse and Describe.
	Describe,
	/// Parse and Bind.
	Bind,
	/// Parse, Bind and Execute.
	Execute,
	/// Describe of a statement parsed before the transaction began.
	PreparedDescribe,
	/// Bind to a statement parsed before the transaction began.
	PreparedBind,
	/// Bind and Execute of a statement parsed before the transaction began.
	PreparedExecute,
}

const SHAPES: [Shape; 8] = [
	Shape::Simple,
	Shape::Parse,
	Shape::Describe,
	Shape::Bind,
	Shape::Execute,
	Shape::PreparedDescribe,
	Shape::PreparedBind,
	Shape::PreparedExecute,
];

/// When a statement takes its transaction's snapshot, as PostgreSQL 17 does.
#[derive(Clone, Copy, Debug)]
enum Class {
	Never,
	WhenRun,
	WhenAnalysed,
}

/// Whether PostgreSQL 17 refuses `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` after a statement
/// of `class` has been taken as far as `shape`.
fn is_refused(class: Class, shape: Shape) -> bool {
	match class {
		Class::Never => false,
		Class::WhenRun => {
			matches!(shape, Shape::Simple | Shape::Execute | Shape::PreparedExecute)
		}
		Class::WhenAnalysed => !matches!(shape, Shape::PreparedDescribe),
	}
}

/// A statement of `class`. `simple_only` is for a statement that the extended protocol does not
/// carry: `PREPARE` and `ANALYZE` are answered to a simple query only. `prepared` is a statement
/// that must exist, prepared over the protocol, before the transaction begins. `local` is a
/// statement that the connection answers itself, so that it never runs in the datastore.
struct Case {
	sql: &'static str,
	class: Class,
	simple_only: bool,
	prepared: Option<(&'static str, &'static str)>,
	local: bool,
}

const fn case(sql: &'static str, class: Class) -> Case {
	Case {
		sql,
		class,
		simple_only: false,
		prepared: None,
		local: false,
	}
}

const fn local_case(sql: &'static str, class: Class) -> Case {
	Case {
		local: true,
		..case(sql, class)
	}
}

const fn simple_local_case(sql: &'static str, class: Class) -> Case {
	Case {
		simple_only: true,
		..local_case(sql, class)
	}
}

/// Whether a statement is run, which is all that Execute and a simple query do.
fn is_run(shape: Shape) -> bool {
	matches!(shape, Shape::Simple | Shape::Execute | Shape::PreparedExecute)
}

fn cases() -> Vec<Case> {
	vec![
		local_case("SHOW application_name", Class::Never),
		local_case("SET application_name = 'x'", Class::Never),
		local_case("SET LOCAL application_name = 'x'", Class::Never),
		local_case("RESET application_name", Class::Never),
		local_case("SET TRANSACTION READ ONLY", Class::Never),
		case("SELECT 1", Class::WhenAnalysed),
		case("SELECT * FROM tq", Class::WhenAnalysed),
		local_case("SELECT pg_advisory_lock(1)", Class::WhenAnalysed),
		local_case("SELECT pg_advisory_lock(1, 2)", Class::WhenAnalysed),
		local_case("SELECT pg_try_advisory_lock(1)", Class::WhenAnalysed),
		local_case("SELECT pg_advisory_unlock(1)", Class::WhenAnalysed),
		local_case("SELECT pg_advisory_unlock_all()", Class::WhenAnalysed),
		case("EXPLAIN SELECT 1", Class::WhenAnalysed),
		Case {
			prepared: Some(("p", "SELECT 1")),
			..local_case("EXPLAIN (FORMAT JSON) EXECUTE p", Class::WhenAnalysed)
		},
		case("INSERT INTO tq (a) VALUES (1)", Class::WhenAnalysed),
		case("INSERT INTO tq (a) VALUES (1) RETURNING a", Class::WhenAnalysed),
		case("UPDATE tq SET a = 2", Class::WhenAnalysed),
		case("DELETE FROM tq", Class::WhenAnalysed),
		case("CREATE TABLE tq2 (a INT)", Class::WhenRun),
		case("CREATE INDEX tqi ON tq (a)", Class::WhenRun),
		case("ALTER TABLE tq ADD COLUMN b INT", Class::WhenRun),
		case("TRUNCATE tq", Class::WhenRun),
		case("COMMENT ON TABLE tq IS 'x'", Class::WhenRun),
		simple_local_case("PREPARE q AS SELECT 1", Class::WhenRun),
		simple_local_case("ANALYZE tq", Class::WhenRun),
		simple_local_case("ANALYZE", Class::WhenRun),
	]
}

const REFUSAL: &str = "SET TRANSACTION ISOLATION LEVEL must be called before any query";

/// Take `case` as far as `shape` in a new transaction, then send `then`.
async fn probe(addr: std::net::SocketAddr, case: &Case, shape: Shape, then: &str) -> Reply {
	let mut stream = connect(addr).await;
	let prepared_ahead =
		matches!(shape, Shape::PreparedDescribe | Shape::PreparedBind | Shape::PreparedExecute);
	let mut before = Vec::new();
	if let Some((name, sql)) = case.prepared {
		before.push(parse(name, sql));
	}
	if prepared_ahead {
		before.push(parse("s1", case.sql));
	}
	if !before.is_empty() {
		let reply = extended(&mut stream, &before).await;
		assert!(reply.error.is_none(), "{} ahead of the block: {reply:?}", case.sql);
	}
	let reply = simple(&mut stream, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
	assert!(reply.error.is_none(), "{reply:?}");
	let reply = match shape {
		Shape::Simple => simple(&mut stream, case.sql).await,
		Shape::Parse => extended(&mut stream, &[parse("", case.sql)]).await,
		Shape::Describe => extended(&mut stream, &[parse("", case.sql), describe("")]).await,
		Shape::Bind => extended(&mut stream, &[parse("", case.sql), bind("")]).await,
		Shape::Execute => extended(&mut stream, &[parse("", case.sql), bind(""), execute()]).await,
		Shape::PreparedDescribe => extended(&mut stream, &[describe("s1")]).await,
		Shape::PreparedBind => extended(&mut stream, &[bind("s1")]).await,
		Shape::PreparedExecute => extended(&mut stream, &[bind("s1"), execute()]).await,
	};
	assert!(reply.error.is_none(), "{} as {shape:?}: {reply:?}", case.sql);
	simple(&mut stream, then).await
}

#[tokio::test]
async fn set_transaction_is_refused_after_the_statements_that_take_the_snapshot_and_only_those() {
	let (addr, shutdown) = start().await;
	let mut setup = connect(addr).await;
	let reply = simple(&mut setup, "CREATE TABLE tq (a INT)").await;
	assert!(reply.error.is_none(), "{reply:?}");
	for case in cases() {
		for shape in SHAPES {
			if case.simple_only && shape != Shape::Simple {
				continue;
			}
			let reply =
				probe(addr, &case, shape, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
			if is_refused(case.class, shape) {
				let error = reply.error.as_ref();
				assert_eq!(
					error.map(|(code, message)| (code.as_str(), message.as_str())),
					Some(("25001", REFUSAL)),
					"{} as {shape:?}: PostgreSQL refuses it: {reply:?}",
					case.sql
				);
			} else {
				assert!(
					reply.error.is_none(),
					"{} as {shape:?}: PostgreSQL accepts it: {reply:?}",
					case.sql
				);
				assert_eq!(reply.tags, ["SET"], "{} as {shape:?}", case.sql);
			}

			// PostgreSQL allows read-only after any statement. A statement that ran in the
			// datastore transaction leaves no way to give the transaction that mode.
			let reply = probe(addr, &case, shape, "SET TRANSACTION READ ONLY").await;
			if is_run(shape) && !case.local && !matches!(case.class, Class::Never) {
				assert_eq!(reply.code(), Some("0A000"), "{} as {shape:?}: {reply:?}", case.sql);
			} else {
				assert!(
					reply.error.is_none(),
					"{} as {shape:?}: PostgreSQL accepts it: {reply:?}",
					case.sql
				);
			}
		}
	}
	shutdown.cancel();
}

/// `begin`, then `call`, then `mode`, on a connection of its own, which ends with the reply.
async fn call_then(addr: std::net::SocketAddr, begin: &str, call: &str, mode: &str) -> Reply {
	let mut stream = connect(addr).await;
	assert!(simple(&mut stream, begin).await.error.is_none());
	assert!(simple(&mut stream, call).await.error.is_none(), "{call}");
	simple(&mut stream, mode).await
}

#[tokio::test]
async fn an_advisory_lock_function_makes_every_mode_of_set_transaction_too_late() {
	let (addr, shutdown) = start().await;
	// Each connection takes a key of its own, so none waits for another to end.
	let mut key = 0;
	for function in
		["pg_advisory_lock", "pg_try_advisory_lock", "pg_advisory_unlock", "pg_advisory_unlock_all"]
	{
		let mut call = || {
			key += 1;
			if function == "pg_advisory_unlock_all" {
				format!("SELECT {function}()")
			} else {
				format!("SELECT {function}({key})")
			}
		};
		// The level, as drivers send it after a `BEGIN` that named none.
		let call_1 = call();
		let reply =
			call_then(addr, "BEGIN", &call_1, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
		assert_eq!(reply.code(), Some("25001"), "{call_1}: {reply:?}");

		let call_2 = call();
		let reply = call_then(addr, "BEGIN", &call_2, "SET TRANSACTION DEFERRABLE").await;
		assert_eq!(reply.code(), Some("25001"), "{call_2}: {reply:?}");

		// Back to read-write after a statement, as PostgreSQL refuses it.
		let call_3 = call();
		let reply = call_then(addr, "BEGIN READ ONLY", &call_3, "SET TRANSACTION READ WRITE").await;
		assert_eq!(reply.code(), Some("25001"), "{call_3}: {reply:?}");

		// The level the transaction already has is accepted at any time.
		let call_4 = call();
		let reply =
			call_then(addr, "BEGIN", &call_4, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
				.await;
		assert!(reply.error.is_none(), "{call_4}: {reply:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_advisory_lock_taken_before_set_transaction_survives_the_refusal() {
	let (addr, shutdown) = start().await;
	let mut holder = connect(addr).await;
	assert!(simple(&mut holder, "BEGIN").await.error.is_none());
	assert!(simple(&mut holder, "SELECT pg_advisory_lock(7)").await.error.is_none());
	let reply = simple(&mut holder, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await;
	assert_eq!(reply.code(), Some("25001"), "{reply:?}");
	assert!(simple(&mut holder, "ROLLBACK").await.error.is_none());

	// The lock belongs to the session, so the end of the transaction did not release it.
	let mut other = connect(addr).await;
	let mut query = BytesMut::new();
	query.put_slice(b"SELECT pg_try_advisory_lock(7)");
	query.put_u8(0);
	other.write_all(&message(b'Q', &query)).await.expect("a query");
	let messages = read_until_ready(&mut other).await;
	let cell = messages
		.iter()
		.find(|(kind, _)| *kind == b'D')
		.map(|(_, payload)| String::from_utf8_lossy(&payload[6..]).into_owned());
	assert_eq!(cell.as_deref(), Some("f"), "{messages:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn vacuum_is_refused_inside_a_transaction_block_as_postgresql_refuses_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Outside a block it is accepted, and does nothing.
	let reply = simple(&mut stream, "VACUUM").await;
	assert_eq!(reply.tags, ["VACUUM"], "{reply:?}");

	assert!(simple(&mut stream, "BEGIN").await.error.is_none());
	let reply = simple(&mut stream, "VACUUM").await;
	assert_eq!(
		reply.error.as_ref().map(|(code, message)| (code.as_str(), message.as_str())),
		Some(("25001", "VACUUM cannot run inside a transaction block")),
		"{reply:?}"
	);
	// The block is aborted, as any error aborts it, and a maintenance command is no exception.
	for sql in ["SELECT 1", "ANALYZE", "VACUUM"] {
		let reply = simple(&mut stream, sql).await;
		assert_eq!(reply.code(), Some("25P02"), "{sql}: {reply:?}");
	}
	assert!(simple(&mut stream, "ROLLBACK").await.error.is_none());
	shutdown.cancel();
}
