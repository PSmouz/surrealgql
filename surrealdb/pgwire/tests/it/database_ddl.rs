//! `CREATE DATABASE` and `DROP DATABASE` over the simple and the extended protocol: the command
//! tags, the SQLSTATEs of a database that exists or does not, and where PostgreSQL does not run
//! them (a transaction block, a string of several commands, the database the connection has open),
//! however the command is written: behind comments and whitespace of any length, after a control
//! statement, in a string that holds a `#` or a nested comment. Prisma's migrate tests make and
//! drop a database around each test this way.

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
	for (kind, _) in read_until_ready(&mut stream).await {
		assert_ne!(kind, b'E', "the connection is refused");
	}
	stream
}

/// What a command answered: the SQLSTATE and message of its error, else its command tag.
#[derive(Debug, PartialEq, Eq)]
enum Answer {
	Tag(String),
	Error(String, String),
}

fn answer_of(messages: &[Message]) -> Answer {
	if let Some((_, payload)) = messages.iter().find(|(kind, _)| *kind == b'E') {
		let (mut code, mut message) = (String::new(), String::new());
		for field in payload.split(|byte| *byte == 0) {
			let Some((&field_kind, text)) = field.split_first() else {
				break;
			};
			let text = String::from_utf8_lossy(text).into_owned();
			match field_kind {
				b'C' => code = text,
				b'M' => message = text,
				_ => {}
			}
		}
		return Answer::Error(code, message);
	}
	let Some((_, payload)) = messages.iter().find(|(kind, _)| *kind == b'C') else {
		panic!("neither a command tag nor an error in {messages:?}");
	};
	let tag = payload.split(|byte| *byte == 0).next().unwrap_or_default();
	Answer::Tag(String::from_utf8_lossy(tag).into_owned())
}

fn tag(text: &str) -> Answer {
	Answer::Tag(text.to_string())
}

fn error(code: &str, message: &str) -> Answer {
	Answer::Error(code.to_string(), message.to_string())
}

/// What a simple query answers.
async fn simple(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((query.len() + 4) as i32);
	packet.put_slice(&query);
	stream.write_all(&packet).await.expect("a query");
	answer_of(&read_until_ready(stream).await)
}

/// What the extended protocol answers to `sql` sent unnamed, bound with no parameters and run.
async fn extended(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut packet = BytesMut::new();

	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	packet.put_u8(b'P');
	packet.put_i32((parse.len() + 4) as i32);
	packet.put(parse);

	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(0);
	bind.put_i16(0);
	packet.put_u8(b'B');
	packet.put_i32((bind.len() + 4) as i32);
	packet.put(bind);

	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	packet.put_u8(b'E');
	packet.put_i32((execute.len() + 4) as i32);
	packet.put(execute);

	packet.put_u8(b'S');
	packet.put_i32(4);
	stream.write_all(&packet).await.expect("an extended query");
	answer_of(&read_until_ready(stream).await)
}

#[tokio::test]
async fn a_database_is_created_once_and_dropped_once() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	assert_eq!(
		simple(&mut stream, r#"CREATE DATABASE "tests-migrate-shadowdb""#).await,
		tag("CREATE DATABASE")
	);
	// A second one of that name does not exist twice.
	let Answer::Error(code, _) =
		simple(&mut stream, r#"CREATE DATABASE "tests-migrate-shadowdb""#).await
	else {
		panic!("a database was created twice");
	};
	assert_eq!(code, "42P04");

	assert_eq!(
		simple(&mut stream, r#"DROP DATABASE "tests-migrate-shadowdb""#).await,
		tag("DROP DATABASE")
	);
	let Answer::Error(code, _) =
		simple(&mut stream, r#"DROP DATABASE "tests-migrate-shadowdb""#).await
	else {
		panic!("a database that is gone was dropped");
	};
	assert_eq!(code, "3D000");
	// IF EXISTS does not mind that it is gone, and the name can be made again.
	assert_eq!(
		simple(&mut stream, r#"DROP DATABASE IF EXISTS "tests-migrate-shadowdb""#).await,
		tag("DROP DATABASE")
	);
	assert_eq!(
		simple(&mut stream, r#"CREATE DATABASE "tests-migrate-shadowdb""#).await,
		tag("CREATE DATABASE")
	);
	// A trailing semicolon ends the one command and makes it no string of several.
	assert_eq!(simple(&mut stream, "CREATE DATABASE ended;").await, tag("CREATE DATABASE"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_database_command_does_not_run_in_a_transaction_block() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	assert_eq!(simple(&mut stream, "BEGIN").await, tag("BEGIN"));
	assert_eq!(
		simple(&mut stream, "CREATE DATABASE inside").await,
		error("25001", "CREATE DATABASE cannot run inside a transaction block")
	);
	assert_eq!(simple(&mut stream, "ROLLBACK").await, tag("ROLLBACK"));

	assert_eq!(simple(&mut stream, "CREATE DATABASE inside").await, tag("CREATE DATABASE"));
	assert_eq!(simple(&mut stream, "BEGIN").await, tag("BEGIN"));
	assert_eq!(
		simple(&mut stream, "DROP DATABASE inside").await,
		error("25001", "DROP DATABASE cannot run inside a transaction block")
	);
	assert_eq!(simple(&mut stream, "ROLLBACK").await, tag("ROLLBACK"));
	// The refused drop left the database where it was.
	assert_eq!(simple(&mut stream, "DROP DATABASE inside").await, tag("DROP DATABASE"));

	// The same over the extended protocol.
	assert_eq!(simple(&mut stream, "BEGIN").await, tag("BEGIN"));
	assert_eq!(
		extended(&mut stream, "CREATE DATABASE extended_inside").await,
		error("25001", "CREATE DATABASE cannot run inside a transaction block")
	);
	assert_eq!(simple(&mut stream, "ROLLBACK").await, tag("ROLLBACK"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_database_command_does_not_run_in_a_string_of_several_commands() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	assert_eq!(
		simple(
			&mut stream,
			"DROP DATABASE IF EXISTS multi; CREATE DATABASE multi; DROP DATABASE multi;"
		)
		.await,
		error("25001", "DROP DATABASE cannot run inside a transaction block")
	);
	assert_eq!(
		simple(&mut stream, "SELECT 1; CREATE DATABASE multi").await,
		error("25001", "CREATE DATABASE cannot run inside a transaction block")
	);
	// Nothing of either string ran: the name is free, and a lone command of the string runs.
	assert_eq!(simple(&mut stream, "CREATE DATABASE multi").await, tag("CREATE DATABASE"));
	assert_eq!(simple(&mut stream, "DROP DATABASE multi").await, tag("DROP DATABASE"));
	shutdown.cancel();
}

#[tokio::test]
async fn the_database_a_connection_has_open_cannot_be_dropped() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	assert_eq!(
		simple(&mut stream, "DROP DATABASE test").await,
		error("55006", "cannot drop the currently open database")
	);
	assert_eq!(
		extended(&mut stream, "DROP DATABASE test").await,
		error("55006", "cannot drop the currently open database")
	);
	// IF EXISTS does not make an open database droppable.
	assert_eq!(
		simple(&mut stream, "DROP DATABASE IF EXISTS test").await,
		error("55006", "cannot drop the currently open database")
	);
	// The connection and its database are as they were.
	assert_eq!(simple(&mut stream, "SELECT 1").await, tag("SELECT 1"));
	shutdown.cancel();
}

#[tokio::test]
async fn the_extended_protocol_runs_a_database_command_outside_a_block() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	assert_eq!(extended(&mut stream, "CREATE DATABASE via_extended").await, tag("CREATE DATABASE"));
	let Answer::Error(code, _) = extended(&mut stream, "CREATE DATABASE via_extended").await else {
		panic!("a database was created twice");
	};
	assert_eq!(code, "42P04");
	assert_eq!(extended(&mut stream, "DROP DATABASE via_extended").await, tag("DROP DATABASE"));
	shutdown.cancel();
}

#[tokio::test]
async fn what_the_engine_cannot_keep_is_refused_and_creates_nothing() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;

	for (sql, code) in [
		("CREATE DATABASE refused WITH ENCODING 'UTF8'", "0A000"),
		("CREATE DATABASE refused OWNER = alice", "0A000"),
		("DROP DATABASE refused WITH (FORCE)", "0A000"),
		// There is no IF NOT EXISTS on a database.
		("CREATE DATABASE IF NOT EXISTS refused", "42601"),
	] {
		let Answer::Error(got, message) = simple(&mut stream, sql).await else {
			panic!("{sql} ran");
		};
		assert_eq!(got, code, "{sql}: {message}");
	}
	assert_eq!(simple(&mut stream, "CREATE DATABASE refused").await, tag("CREATE DATABASE"));
	shutdown.cancel();
}

/// Comments and whitespace that PostgreSQL skips, each of `length` bytes and of the kinds the
/// lexer reads differently: a block comment, a nested one, a line comment and a run of blanks.
fn paddings(length: usize) -> Vec<(&'static str, String)> {
	vec![
		("block", format!("/*{}*/", "x".repeat(length))),
		(
			"nested",
			format!(
				"/*{}/*{}*/{}*/",
				"x".repeat(length / 2),
				"y".repeat(length / 4),
				"z".repeat(length / 4)
			),
		),
		("line", format!("--{}\n", "x".repeat(length))),
		("blanks", " ".repeat(length + 1)),
	]
}

/// Where PostgreSQL refuses a database command, ours refuses it however far into the text the
/// command is written: the commands are written behind `pad` and between its words, and each is
/// tried in a transaction block, in a string of several commands, as the drop of the open
/// database, and where it runs. `thorough` tries every command in every place, with `pad` between
/// the words of each; otherwise `pad` is written once in front of a command, and a command of each
/// kind is tried once, for a `pad` that costs a second to read.
async fn check_padded_commands(addr: std::net::SocketAddr, label: &str, pad: &str, thorough: bool) {
	let mut stream = connect(addr).await;
	let gap = if thorough {
		pad
	} else {
		" "
	};
	let drop_victim = format!("{pad}DROP{gap}DATABASE{gap}IF EXISTS{gap}victim");
	let create_made = format!("{pad}CREATE{gap}DATABASE{gap}made");
	let drop_open = format!("{pad}DrOp{gap}dAtAbAsE{gap}test");
	let in_a_block =
		|what: &str| error("25001", &format!("{what} cannot run inside a transaction block"));
	let open_database = error("55006", "cannot drop the currently open database");

	assert_eq!(
		simple(&mut stream, "CREATE DATABASE victim").await,
		tag("CREATE DATABASE"),
		"{label}"
	);

	// The database the connection has open, however the drop of it is written.
	assert_eq!(simple(&mut stream, &drop_open).await, open_database, "{label}: open");
	if thorough {
		assert_eq!(
			extended(&mut stream, &drop_open).await,
			open_database,
			"{label}: open, extended"
		);
	}

	// A transaction block, over the simple and the extended protocol.
	let mut block = vec![(&drop_victim, "DROP DATABASE")];
	if thorough {
		block.push((&create_made, "CREATE DATABASE"));
	}
	for (command, what) in block {
		assert_eq!(simple(&mut stream, "BEGIN").await, tag("BEGIN"), "{label}");
		assert_eq!(simple(&mut stream, command).await, in_a_block(what), "{label}: block");
		assert_eq!(simple(&mut stream, "ROLLBACK").await, tag("ROLLBACK"), "{label}");
		assert_eq!(simple(&mut stream, "BEGIN").await, tag("BEGIN"), "{label}");
		assert_eq!(
			extended(&mut stream, command).await,
			in_a_block(what),
			"{label}: block, extended"
		);
		assert_eq!(simple(&mut stream, "ROLLBACK").await, tag("ROLLBACK"), "{label}");
	}

	// A string of several commands, whichever of them the database command is.
	let mut strings = vec![
		(format!("SELECT 1; {drop_victim}"), "DROP DATABASE"),
		(format!("{drop_victim}; SELECT 1"), "DROP DATABASE"),
	];
	if thorough {
		strings.extend([
			(format!("SET application_name = 'a'; {drop_victim}"), "DROP DATABASE"),
			(format!("SHOW server_version; {create_made}"), "CREATE DATABASE"),
			(format!("{create_made}; {drop_victim}"), "CREATE DATABASE"),
			(format!("SELECT 1;{pad}{drop_victim};{pad}"), "DROP DATABASE"),
		]);
	}
	for (text, what) in &strings {
		assert_eq!(
			simple(&mut stream, text).await,
			in_a_block(what),
			"{label}: {:?}",
			text.get(..60)
		);
	}

	// None of it ran: the database is there to drop and the other was not made.
	let Answer::Error(code, _) = simple(&mut stream, "DROP DATABASE made").await else {
		panic!("{label}: a database was made by a command that was refused");
	};
	assert_eq!(code, "3D000", "{label}");

	// Alone and outside a block they run.
	assert_eq!(simple(&mut stream, &create_made).await, tag("CREATE DATABASE"), "{label}");
	assert_eq!(simple(&mut stream, &drop_victim).await, tag("DROP DATABASE"), "{label}");
	if thorough {
		let drop_made = format!("{pad}DROP{pad}DATABASE made");
		assert_eq!(extended(&mut stream, &drop_made).await, tag("DROP DATABASE"), "{label}");
		assert_eq!(extended(&mut stream, &create_made).await, tag("CREATE DATABASE"), "{label}");
	}
	assert_eq!(simple(&mut stream, "DROP DATABASE made").await, tag("DROP DATABASE"), "{label}");
}

#[tokio::test]
async fn a_database_command_behind_a_comment_of_any_length_is_the_command_it_is() {
	let (addr, shutdown) = start().await;
	// A command is the same wherever in the text it lies: within the first 128 characters, past
	// them, and past ten kilobytes.
	for length in [0, 100, 128, 200, 10_000] {
		for (kind, pad) in paddings(length) {
			check_padded_commands(addr, &format!("{kind}/{length}"), &pad, true).await;
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_database_command_behind_a_megabyte_of_comment_is_read_in_linear_time() {
	let (addr, shutdown) = start().await;
	let started = std::time::Instant::now();
	let (kind, pad) = paddings(1 << 20).swap_remove(1);
	assert_eq!(kind, "nested");
	check_padded_commands(addr, "nested/1 MB", &pad, false).await;
	// Looking again from each position of the comment for what ends it takes minutes.
	assert!(started.elapsed() < Duration::from_secs(30), "{:?}", started.elapsed());
	shutdown.cancel();
}

#[tokio::test]
async fn a_control_statement_before_a_database_command_makes_a_string_of_several_commands() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	assert_eq!(simple(&mut stream, "CREATE DATABASE victim").await, tag("CREATE DATABASE"));

	for lead in [
		"SET application_name = 'a'",
		"SHOW server_version",
		"RESET application_name",
		"SET LOCAL application_name = 'a'; SET application_name = 'b'",
		"/* a /* b */ c */ SET application_name = 'a'",
		"SET application_name = 'a -- b' /* c /* d */ e */",
		"SHOW /* a /* b */ c */ server_version",
	] {
		assert_eq!(
			simple(&mut stream, &format!("{lead}; DROP DATABASE victim")).await,
			error("25001", "DROP DATABASE cannot run inside a transaction block"),
			"{lead}"
		);
	}
	// What a control statement leaves of a string that is one command is that command.
	assert_eq!(simple(&mut stream, "SET application_name = 'a';").await, tag("SET"));
	assert_eq!(simple(&mut stream, "DROP DATABASE victim").await, tag("DROP DATABASE"));
	shutdown.cancel();
}

/// A transaction block is the block it is however its `BEGIN` is written: the comments around its
/// words nest, so a text that a scan of the first `*/` would read the rest of as a statement is
/// one comment.
#[tokio::test]
async fn a_transaction_block_is_opened_and_closed_behind_nested_comments() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	let in_a_block = || error("25001", "DROP DATABASE cannot run inside a transaction block");

	for (i, begin) in [
		"/* a /* b */ c */ BEGIN",
		"BEGIN /* a /* b */ c */",
		"START /* a /* b */ c */ TRANSACTION",
		"/* a /* b */ /* c */ d */BEGIN/**/ISOLATION LEVEL SERIALIZABLE",
		"-- a\n/* b /* c */ d */ BEGIN",
	]
	.into_iter()
	.enumerate()
	{
		let victim = format!("victim_{i}");
		assert_eq!(
			simple(&mut stream, &format!("CREATE DATABASE {victim}")).await,
			tag("CREATE DATABASE")
		);
		let drop = format!("DROP DATABASE {victim}");

		// Over the simple protocol, and the extended.
		assert_eq!(simple(&mut stream, begin).await, tag("BEGIN"), "{begin}");
		assert_eq!(simple(&mut stream, &drop).await, in_a_block(), "{begin}");
		assert_eq!(
			simple(&mut stream, "/* a /* b */ c */ ROLLBACK").await,
			tag("ROLLBACK"),
			"{begin}"
		);
		assert_eq!(extended(&mut stream, begin).await, tag("BEGIN"), "{begin}");
		assert_eq!(simple(&mut stream, &drop).await, in_a_block(), "{begin}");
		assert_eq!(
			simple(&mut stream, "ROLLBACK /* a /* b */ c */").await,
			tag("ROLLBACK"),
			"{begin}"
		);

		// The block is closed, so the database is dropped, and a block that is committed is closed.
		assert_eq!(simple(&mut stream, begin).await, tag("BEGIN"), "{begin}");
		assert_eq!(simple(&mut stream, "/* a /* b */ c */ COMMIT").await, tag("COMMIT"), "{begin}");
		assert_eq!(simple(&mut stream, &drop).await, tag("DROP DATABASE"), "{begin}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_string_of_commands_is_split_where_the_parser_splits_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	let refused = error("25001", "DROP DATABASE cannot run inside a transaction block");
	assert_eq!(simple(&mut stream, "CREATE DATABASE victim").await, tag("CREATE DATABASE"));
	assert_eq!(simple(&mut stream, "CREATE TABLE tj (j jsonb)").await, tag("CREATE TABLE"));
	assert_eq!(
		simple(&mut stream, r#"INSERT INTO tj (j) VALUES ('{"a": 1}')"#).await,
		tag("INSERT 0 1")
	);

	// `#` is an operator of PostgreSQL, so the `;` after it ends a command.
	assert_eq!(
		simple(&mut stream, "SELECT j #> '{a}' FROM tj; DROP DATABASE victim").await,
		refused
	);
	// A backslash does not escape a quote in a plain string.
	assert_eq!(
		simple(&mut stream, r"SELECT 'a\'; DROP DATABASE victim; SELECT 'b'").await,
		refused
	);
	// A string of E'...' does, and a `;` inside it is no boundary.
	assert_eq!(
		simple(&mut stream, r"SELECT E'a\'; DROP DATABASE victim; ', 2; DROP DATABASE victim")
			.await,
		refused
	);
	// A block comment nests, so what the outer comment holds is no command.
	assert_eq!(
		simple(&mut stream, "SELECT 1 /* a /* b */ ; DROP DATABASE victim */ ; SELECT 2").await,
		tag("SELECT 1")
	);
	assert_eq!(
		simple(&mut stream, "SELECT 1; -- ; DROP DATABASE victim\nSELECT 2; DROP DATABASE victim")
			.await,
		refused
	);
	// None of it dropped the database, and the one in the comments is dropped by nothing.
	assert_eq!(simple(&mut stream, "DROP DATABASE victim").await, tag("DROP DATABASE"));
	shutdown.cancel();
}

#[tokio::test]
async fn text_the_lexer_cannot_read_is_an_error_and_not_a_hidden_command() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	assert_eq!(simple(&mut stream, "CREATE DATABASE victim").await, tag("CREATE DATABASE"));

	for sql in [
		"SELECT 1 /* x *",
		"SELECT 1 /*",
		"/* DROP DATABASE victim",
		"DROP /* open */ DATABASE victim /* open",
		"SELECT 'open; DROP DATABASE victim",
		"SELECT \"open; DROP DATABASE victim",
		"SELECT $a$ open; DROP DATABASE victim",
	] {
		let Answer::Error(code, message) = simple(&mut stream, sql).await else {
			panic!("{sql} ran");
		};
		assert_ne!(code, "", "{sql}: {message}");
		// The connection answers the next query, and the database is where it was.
		assert_eq!(simple(&mut stream, "SELECT 1").await, tag("SELECT 1"), "{sql}");
	}
	assert_eq!(simple(&mut stream, "DROP DATABASE victim").await, tag("DROP DATABASE"));
	shutdown.cancel();
}
