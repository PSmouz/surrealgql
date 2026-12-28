//! The commands PostgreSQL refuses to run inside a transaction block, and where it refuses them.
//!
//! `VACUUM`, `CREATE DATABASE`, `DROP DATABASE` and `CREATE INDEX CONCURRENTLY` run only as the
//! one command of a request that is not inside `BEGIN ... COMMIT`: PostgreSQL answers 25001
//! ("cannot run inside a transaction block") for each of them in a block, and in a simple query of
//! several commands, which it runs as one implicit block, wherever the command stands in it. The
//! statements before the refused one have run and are reported; the rest do not run. `ANALYZE`
//! and `CREATE INDEX` without `CONCURRENTLY` are allowed in both.
//!
//! The expectations were measured on PostgreSQL 17.11, each command in each of the placements of
//! [`Place`], and in the extended protocol alone and after a separate `BEGIN`.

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

/// A command PostgreSQL refuses in a block, written for the `n`th case so that no two cases name
/// the same object.
struct Command {
	/// The command as text.
	sql: fn(usize) -> String,
	/// The command tag it completes with.
	tag: &'static str,
	/// The name its refusal gives it.
	name: &'static str,
	/// Whether the extended protocol runs it.
	extended: bool,
}

const COMMANDS: [Command; 5] = [
	Command {
		sql: |_| "VACUUM t".to_owned(),
		tag: "VACUUM",
		name: "VACUUM",
		extended: false,
	},
	Command {
		sql: |n| format!("CREATE DATABASE block_rule_{n}"),
		tag: "CREATE DATABASE",
		name: "CREATE DATABASE",
		extended: true,
	},
	Command {
		sql: |n| format!("DROP DATABASE IF EXISTS block_rule_{n}"),
		tag: "DROP DATABASE",
		name: "DROP DATABASE",
		extended: true,
	},
	Command {
		sql: |n| format!("CREATE INDEX CONCURRENTLY block_rule_{n} ON t (a)"),
		tag: "CREATE INDEX",
		name: "CREATE INDEX CONCURRENTLY",
		extended: true,
	},
	Command {
		sql: |n| format!("CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS block_rule_{n} ON t (a)"),
		tag: "CREATE INDEX",
		name: "CREATE INDEX CONCURRENTLY",
		extended: true,
	},
];

/// Where the command stands in the text of a simple query.
#[derive(Clone, Copy, Debug)]
enum Place {
	/// The text is the command.
	Alone,
	/// A `;` ends it, or several, or an empty statement follows.
	Terminated,
	/// A comment comes first.
	AfterComment,
	/// A `SELECT` follows it.
	BeforeSelect,
	/// A `SELECT` comes first.
	AfterSelect,
	/// A `SELECT` comes before and after it.
	BetweenSelects,
	/// A `SET` comes first.
	AfterSet,
	/// `BEGIN` comes first, in the same text.
	AfterBegin,
	/// `COMMIT` comes first, outside any block.
	AfterCommit,
	/// The text is the command, after a `BEGIN` of its own request.
	InOpenBlock,
}

const PLACES: [Place; 10] = [
	Place::Alone,
	Place::Terminated,
	Place::AfterComment,
	Place::BeforeSelect,
	Place::AfterSelect,
	Place::BetweenSelects,
	Place::AfterSet,
	Place::AfterBegin,
	Place::AfterCommit,
	Place::InOpenBlock,
];

impl Place {
	fn text(self, sql: &str) -> String {
		match self {
			Self::Alone | Self::InOpenBlock => sql.to_owned(),
			Self::Terminated => format!("{sql};;"),
			Self::AfterComment => format!("-- a comment\n{sql}"),
			Self::BeforeSelect => format!("{sql}; SELECT 1"),
			Self::AfterSelect => format!("SELECT 1; {sql}"),
			Self::BetweenSelects => format!("SELECT 1; {sql}; SELECT 2"),
			Self::AfterSet => format!("SET application_name = 'block_rule'; {sql}"),
			Self::AfterBegin => format!("BEGIN; {sql}"),
			Self::AfterCommit => format!("COMMIT; {sql}"),
		}
	}

	/// Whether PostgreSQL refuses a command here.
	fn refuses(self) -> bool {
		!matches!(self, Self::Alone | Self::Terminated | Self::AfterComment)
	}

	/// The tags of the statements that run before the command is refused.
	fn ran_before(self) -> &'static [&'static str] {
		match self {
			Self::AfterSelect | Self::BetweenSelects => &["SELECT 1"],
			Self::AfterSet => &["SET"],
			Self::AfterBegin => &["BEGIN"],
			Self::AfterCommit => &["COMMIT"],
			Self::Alone
			| Self::Terminated
			| Self::AfterComment
			| Self::BeforeSelect
			| Self::InOpenBlock => &[],
		}
	}
}

async fn server_with_table() -> (std::net::SocketAddr, CancellationToken) {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	let reply = simple(&mut stream, "CREATE TABLE t (a int)").await;
	assert!(reply.error.is_none(), "{reply:?}");
	(addr, shutdown)
}

fn refusal(name: &str) -> (String, String) {
	("25001".to_owned(), format!("{name} cannot run inside a transaction block"))
}

#[tokio::test]
async fn a_command_postgresql_refuses_in_a_block_is_refused_in_a_block_and_in_a_string_of_commands()
{
	let (addr, shutdown) = server_with_table().await;
	let mut case = 0;
	for command in &COMMANDS {
		for place in PLACES {
			case += 1;
			let sql = (command.sql)(case);
			let mut stream = connect(addr).await;
			if matches!(place, Place::InOpenBlock) {
				assert!(simple(&mut stream, "BEGIN").await.error.is_none());
			}
			let reply = simple(&mut stream, &place.text(&sql)).await;
			let what = format!("{} {place:?}: {reply:?}", command.name);
			if place.refuses() {
				assert_eq!(reply.error, Some(refusal(command.name)), "{what}");
				assert_eq!(reply.tags, place.ran_before(), "{what}");
			} else {
				assert_eq!(reply.error, None, "{what}");
				assert_eq!(reply.tags, [command.tag], "{what}");
			}
			// What the refusal leaves is a connection that answers: an implicit block ends with
			// its request, and an open one, which a `BEGIN` of the text opens as well, is aborted
			// until it is rolled back.
			let sql = if matches!(place, Place::InOpenBlock | Place::AfterBegin) {
				"ROLLBACK"
			} else {
				"SELECT 1"
			};
			let reply = simple(&mut stream, sql).await;
			assert_eq!(reply.error, None, "{what}: {reply:?}");
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn the_commands_a_block_may_run_are_not_refused_in_one() {
	let (addr, shutdown) = server_with_table().await;
	let mut case = 0;
	for (sql, tag) in [
		("ANALYZE", "ANALYZE"),
		("ANALYZE t", "ANALYZE"),
		("CREATE INDEX block_rule_{n} ON t (a)", "CREATE INDEX"),
		("CREATE UNIQUE INDEX block_rule_{n} ON t (a)", "CREATE INDEX"),
		("DROP INDEX IF EXISTS block_rule_{n}", "DROP INDEX"),
	] {
		for place in PLACES {
			case += 1;
			let sql = sql.replace("{n}", &case.to_string());
			let mut stream = connect(addr).await;
			if matches!(place, Place::InOpenBlock) {
				assert!(simple(&mut stream, "BEGIN").await.error.is_none());
			}
			let reply = simple(&mut stream, &place.text(&sql)).await;
			let what = format!("{sql} {place:?}: {reply:?}");
			assert_eq!(reply.error, None, "{what}");
			assert!(reply.tags.iter().any(|ran| ran == tag), "{what}");
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_command_of_the_extended_protocol_is_refused_in_a_block_and_runs_outside_one() {
	let (addr, shutdown) = server_with_table().await;
	let mut case = 0;
	for command in COMMANDS.iter().filter(|command| command.extended) {
		case += 1;
		let packets = |sql: &str| [parse("", sql), bind(""), execute()];

		let mut stream = connect(addr).await;
		let reply = extended(&mut stream, &packets(&(command.sql)(case))).await;
		assert_eq!(reply.error, None, "{}: {reply:?}", command.name);
		assert_eq!(reply.tags, [command.tag], "{}", command.name);

		case += 1;
		assert!(simple(&mut stream, "BEGIN").await.error.is_none());
		let reply = extended(&mut stream, &packets(&(command.sql)(case))).await;
		assert_eq!(reply.error, Some(refusal(command.name)), "{}: {reply:?}", command.name);
		assert_eq!(simple(&mut stream, "ROLLBACK").await.error, None);
	}
	shutdown.cancel();
}
