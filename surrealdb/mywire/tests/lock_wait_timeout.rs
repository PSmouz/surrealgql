//! `innodb_lock_wait_timeout` is a session variable, as in MySQL 8.4: a `SET`, `SET SESSION` or
//! `SET @@session.` of it is what the session reads back through `@@innodb_lock_wait_timeout`,
//! `@@session.innodb_lock_wait_timeout` and `SHOW VARIABLES`, and it bounds the row-lock waits of
//! the session's statements, which fail with error 1205 once it is spent. A value outside
//! 1..=1073741824 is taken as the nearest end of the range with a warning, anything that is not an
//! integer is error 1232, `DEFAULT` returns the session to 50, and `SET GLOBAL` leaves the
//! session's value as it is.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

/// A result set: the name of each column and the text of each cell.
#[derive(Debug, PartialEq)]
struct Rows {
	columns: Vec<String>,
	rows: Vec<Vec<Cell>>,
}

/// What the server answered to one statement.
#[derive(Debug, PartialEq)]
enum Reply {
	Ok {
		warnings: u16,
	},
	Err {
		code: u16,
		state: String,
		message: String,
	},
	Rows(Rows),
}

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(surrealdb_core::kvs::QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER;",
		&Session::owner(),
	))
	.await
	.expect("define the root user");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start mywire");
	(addr, shutdown)
}

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("packet header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("packet payload");
	(header[3], payload)
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("packet header");
	stream.write_all(payload).await.expect("packet payload");
}

/// A connection that has selected the database `test`, as a driver given one does.
async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	connect_to(addr, Some("test/test")).await
}

/// A connection that has selected no database, as `mysqldump` and a `mysql` client run with no
/// default database are until their first `USE`.
async fn connect_without_database(addr: std::net::SocketAddr) -> TcpStream {
	connect_to(addr, None).await
}

async fn connect_to(addr: std::net::SocketAddr, database: Option<&str>) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let (_, greeting) = read_packet(&mut stream).await;
	// The salt: 8 bytes after the connection id, 12 more after the fixed fields that follow.
	let version_end = greeting.iter().position(|b| *b == 0).expect("server version");
	let mut at = version_end + 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&greeting[at..at + 8]);
	at += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..].copy_from_slice(&greeting[at..at + 12]);

	let mut response = Vec::new();
	let mut caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
	if database.is_some() {
		caps |= CLIENT_CONNECT_WITH_DB;
	}
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root\0");
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble("root", &salt));
	if let Some(database) = database {
		response.extend_from_slice(database.as_bytes());
		response.push(0);
	}
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let (seq, reply) = read_packet(&mut stream).await;
	let reply = if reply[0] == 0xfe {
		write_packet(&mut stream, seq.wrapping_add(1), b"root\0").await;
		read_packet(&mut stream).await.1
	} else {
		reply
	};
	assert_eq!(reply[0], 0x00, "handshake refused: {}", String::from_utf8_lossy(&reply));
	stream
}

/// The length-encoded string at `at`, which moves past it.
fn lenenc(buf: &[u8], at: &mut usize) -> Vec<u8> {
	let (len, skip) = match buf[*at] {
		0xfc => ((buf[*at + 1] as usize) | ((buf[*at + 2] as usize) << 8), 3),
		0xfd => (
			(buf[*at + 1] as usize)
				| ((buf[*at + 2] as usize) << 8)
				| ((buf[*at + 3] as usize) << 16),
			4,
		),
		first => (first as usize, 1),
	};
	*at += skip;
	let bytes = buf[*at..*at + len].to_vec();
	*at += len;
	bytes
}

/// Run `sql` as a text query and read the whole answer.
async fn send(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	read_reply(stream, sql).await
}

/// Prepares `sql`, which has no parameter and no column, and executes it over the binary
/// protocol; the reply is the answer to the execution.
async fn send_prepared(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut prepare = vec![COM_STMT_PREPARE];
	prepare.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &prepare).await;
	let (_, answer) = read_packet(stream).await;
	if answer[0] == 0xff {
		return Reply::Err {
			code: u16::from_le_bytes([answer[1], answer[2]]),
			state: String::from_utf8_lossy(&answer[4..9]).into_owned(),
			message: String::from_utf8_lossy(&answer[9..]).into_owned(),
		};
	}
	assert_eq!(answer[0], 0x00, "{sql}: a prepared statement was expected");
	let columns = u16::from_le_bytes([answer[5], answer[6]]);
	let params = u16::from_le_bytes([answer[7], answer[8]]);
	assert_eq!((columns, params), (0, 0), "{sql}: no column and no parameter was expected");
	let mut execute = vec![COM_STMT_EXECUTE];
	execute.extend_from_slice(&answer[1..5]);
	execute.push(CURSOR_TYPE_NO_CURSOR);
	execute.extend_from_slice(&1u32.to_le_bytes());
	write_packet(stream, 0, &execute).await;
	read_reply(stream, sql).await
}

async fn read_reply(stream: &mut TcpStream, sql: &str) -> Reply {
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => {
			return Reply::Err {
				code: u16::from_le_bytes([first[1], first[2]]),
				state: String::from_utf8_lossy(&first[4..9]).into_owned(),
				message: String::from_utf8_lossy(&first[9..]).into_owned(),
			};
		}
		0x00 => {
			// The affected rows and the last insert id are one byte each while they are small.
			assert!(first[1] < 0xfb && first[2] < 0xfb, "{sql}: an unexpected OK packet");
			return Reply::Ok {
				warnings: u16::from_le_bytes([first[5], first[6]]),
			};
		}
		_ => {}
	}
	let mut columns = Vec::new();
	for _ in 0..first[0] {
		let (_, definition) = read_packet(stream).await;
		let mut at = 0;
		for _ in 0..4 {
			lenenc(&definition, &mut at);
		}
		columns.push(String::from_utf8_lossy(&lenenc(&definition, &mut at)).into_owned());
	}
	let (_, eof) = read_packet(stream).await;
	assert_eq!(eof[0], 0xfe, "columns end with EOF");
	let mut rows = Vec::new();
	loop {
		let (_, packet) = read_packet(stream).await;
		if packet[0] == 0xfe && packet.len() < 9 {
			break;
		}
		let mut at = 0;
		let mut row = Vec::new();
		while at < packet.len() {
			if packet[at] == 0xfb {
				row.push(None);
				at += 1;
			} else {
				row.push(Some(String::from_utf8_lossy(&lenenc(&packet, &mut at)).into_owned()));
			}
		}
		rows.push(row);
	}
	Reply::Rows(Rows {
		columns,
		rows,
	})
}

const OK: Reply = Reply::Ok {
	warnings: 0,
};
const CLAMPED: Reply = Reply::Ok {
	warnings: 1,
};

/// The first cell of the one row `sql` answers.
async fn scalar(stream: &mut TcpStream, sql: &str) -> Cell {
	let reply = send(stream, sql).await;
	let Reply::Rows(rows) = reply else {
		panic!("{sql}: {reply:?}");
	};
	assert_eq!(rows.rows.len(), 1, "{sql}");
	rows.rows[0][0].clone()
}

/// Every way the session's `innodb_lock_wait_timeout` is read, each with its text.
async fn read_back(stream: &mut TcpStream) -> Vec<Cell> {
	let mut cells = vec![
		scalar(stream, "SELECT @@innodb_lock_wait_timeout").await,
		scalar(stream, "SELECT @@session.innodb_lock_wait_timeout").await,
		scalar(stream, "SELECT @@local.innodb_lock_wait_timeout").await,
	];
	let reply = send(stream, "SHOW VARIABLES LIKE 'innodb_lock_wait_timeout'").await;
	let Reply::Rows(rows) = reply else {
		panic!("SHOW VARIABLES: {reply:?}");
	};
	assert_eq!(rows.columns, ["Variable_name", "Value"]);
	assert_eq!(rows.rows.len(), 1, "{rows:?}");
	assert_eq!(rows.rows[0][0].as_deref(), Some("innodb_lock_wait_timeout"));
	cells.push(rows.rows[0][1].clone());
	cells
}

fn all(value: &str) -> Vec<Cell> {
	vec![Some(value.to_owned()); 4]
}

#[tokio::test]
async fn the_session_reads_back_the_lock_wait_timeout_it_set() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	assert_eq!(read_back(&mut stream).await, all("50"));
	for (set, value) in [
		("SET innodb_lock_wait_timeout = 7", "7"),
		("SET SESSION innodb_lock_wait_timeout = 8", "8"),
		("SET LOCAL innodb_lock_wait_timeout = 9", "9"),
		("SET @@session.innodb_lock_wait_timeout = 10", "10"),
		("SET @@innodb_lock_wait_timeout = 11", "11"),
		("SET @@local.innodb_lock_wait_timeout := 12", "12"),
		("SET innodb_lock_wait_timeout = 1", "1"),
		("SET innodb_lock_wait_timeout = 1073741824", "1073741824"),
		("SET innodb_lock_wait_timeout = DEFAULT", "50"),
		("SET innodb_lock_wait_timeout = 3 + 4", "7"),
		("SET @t = 13", "7"),
		("SET innodb_lock_wait_timeout = @t", "13"),
		("SET autocommit = 1, innodb_lock_wait_timeout = 14", "14"),
	] {
		assert_eq!(send(&mut stream, set).await, OK, "{set}");
		assert_eq!(read_back(&mut stream).await, all(value), "{set}");
	}
	// The global value is not the session's: neither is changed by the other.
	assert_eq!(send(&mut stream, "SET GLOBAL innodb_lock_wait_timeout = 20").await, OK);
	assert_eq!(send(&mut stream, "SET @@global.innodb_lock_wait_timeout = 21").await, OK);
	assert_eq!(read_back(&mut stream).await, all("14"));
	assert_eq!(
		scalar(&mut stream, "SELECT @@global.innodb_lock_wait_timeout").await.as_deref(),
		Some("50")
	);
	let reply = send(&mut stream, "SHOW GLOBAL VARIABLES LIKE 'innodb_lock_wait_timeout'").await;
	let Reply::Rows(rows) = reply else {
		panic!("SHOW GLOBAL VARIABLES: {reply:?}");
	};
	assert_eq!(rows.rows, [[Some("innodb_lock_wait_timeout".to_owned()), Some("50".to_owned())]]);

	// Another session keeps its own value.
	let mut other = connect(addr).await;
	assert_eq!(read_back(&mut other).await, all("50"));

	shutdown.cancel();
}

#[tokio::test]
async fn a_lock_wait_timeout_outside_its_range_is_taken_as_the_nearest_end() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	for (set, reply, value) in [
		("SET innodb_lock_wait_timeout = 0", CLAMPED, "1"),
		("SET SESSION innodb_lock_wait_timeout = -5", CLAMPED, "1"),
		("SET innodb_lock_wait_timeout = 1073741825", CLAMPED, "1073741824"),
		("SET @@session.innodb_lock_wait_timeout = 99999999999999", CLAMPED, "1073741824"),
	] {
		assert_eq!(send(&mut stream, set).await, reply, "{set}");
		assert_eq!(read_back(&mut stream).await, all(value), "{set}");
	}
	// A value that is not an integer is refused, and the session keeps the value it had.
	for value in ["1.5", "'5'", "NULL", "ON", "abc"] {
		let set = format!("SET innodb_lock_wait_timeout = {value}");
		assert_eq!(
			send(&mut stream, &set).await,
			Reply::Err {
				code: 1232,
				state: "42000".to_owned(),
				message: "Incorrect argument type to variable 'innodb_lock_wait_timeout'"
					.to_owned(),
			},
			"{set}"
		);
		assert_eq!(read_back(&mut stream).await, all("1073741824"), "{set}");
	}
	// A refused value keeps the statement from setting any.
	let reply =
		send(&mut stream, "SET innodb_lock_wait_timeout = 5, innodb_lock_wait_timeout = 'x'").await;
	assert!(
		matches!(
			reply,
			Reply::Err {
				code: 1232,
				..
			}
		),
		"{reply:?}"
	);
	assert_eq!(read_back(&mut stream).await, all("1073741824"));

	shutdown.cancel();
}

#[tokio::test]
async fn a_session_without_a_database_reads_back_its_lock_wait_timeout() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect_without_database(addr).await;

	assert_eq!(
		scalar(&mut stream, "SELECT @@innodb_lock_wait_timeout").await.as_deref(),
		Some("50")
	);
	assert_eq!(send(&mut stream, "SET SESSION innodb_lock_wait_timeout = 3").await, OK);
	for sql in ["SELECT @@innodb_lock_wait_timeout", "SELECT @@session.innodb_lock_wait_timeout"] {
		assert_eq!(scalar(&mut stream, sql).await.as_deref(), Some("3"), "{sql}");
	}
	assert_eq!(
		scalar(&mut stream, "SELECT @@global.innodb_lock_wait_timeout").await.as_deref(),
		Some("50")
	);

	shutdown.cancel();
}

/// A prepared `SELECT` of the variable answers the session's value over the binary protocol, as
/// a 64-bit integer.
#[tokio::test]
async fn a_prepared_read_of_the_lock_wait_timeout_answers_the_sessions_value() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	assert_eq!(send(&mut stream, "SET innodb_lock_wait_timeout = 42").await, OK);

	let sql = "SELECT @@innodb_lock_wait_timeout";
	let mut prepare = vec![COM_STMT_PREPARE];
	prepare.extend_from_slice(sql.as_bytes());
	write_packet(&mut stream, 0, &prepare).await;
	let (_, answer) = read_packet(&mut stream).await;
	assert_eq!(answer[0], 0x00, "{}", String::from_utf8_lossy(&answer));
	let columns = u16::from_le_bytes([answer[5], answer[6]]);
	assert_eq!(columns, 1);
	assert_eq!(u16::from_le_bytes([answer[7], answer[8]]), 0);
	// The column definition and the EOF after it.
	read_packet(&mut stream).await;
	assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

	let mut execute = vec![COM_STMT_EXECUTE];
	execute.extend_from_slice(&answer[1..5]);
	execute.push(CURSOR_TYPE_NO_CURSOR);
	execute.extend_from_slice(&1u32.to_le_bytes());
	write_packet(&mut stream, 0, &execute).await;
	let (_, count) = read_packet(&mut stream).await;
	assert_eq!(count, [1]);
	let (_, definition) = read_packet(&mut stream).await;
	assert_eq!(read_packet(&mut stream).await.1[0], 0xfe, "columns end with EOF");
	// The type of the column follows its name, original name, and the fixed-length fields' length.
	let mut at = 0;
	for _ in 0..6 {
		lenenc(&definition, &mut at);
	}
	assert_eq!(definition[at + 1 + 2 + 4], MYSQL_TYPE_LONGLONG, "{definition:?}");
	let (_, row) = read_packet(&mut stream).await;
	// The row header, a NULL bitmap of one byte, and the value.
	assert_eq!(row[..2], [0x00, 0x00]);
	assert_eq!(i64::from_le_bytes(row[2..10].try_into().expect("8 bytes")), 42);
	assert_eq!(read_packet(&mut stream).await.1[0], 0xfe, "rows end with EOF");

	// A prepared `SET` keeps its value as the text one does.
	assert_eq!(send_prepared(&mut stream, "SET SESSION innodb_lock_wait_timeout = 6").await, OK);
	assert_eq!(read_back(&mut stream).await, all("6"));
	assert_eq!(send_prepared(&mut stream, "SET innodb_lock_wait_timeout = 0").await, CLAMPED);
	assert_eq!(read_back(&mut stream).await, all("1"));

	shutdown.cancel();
}

/// The row-lock waits of a session last as long as the `innodb_lock_wait_timeout` it set, however
/// it was set, and as long as the default once it is set back to `DEFAULT`.
#[tokio::test]
async fn the_lock_wait_timeout_a_session_sets_bounds_its_row_lock_waits() {
	let (addr, shutdown) = start_server().await;
	let mut holder = connect(addr).await;
	let mut waiter = connect(addr).await;

	assert_eq!(send(&mut holder, "CREATE TABLE held (id INT PRIMARY KEY, val INT)").await, OK);
	assert!(matches!(
		send(&mut holder, "INSERT INTO held (id, val) VALUES (1, 1)").await,
		Reply::Ok { .. }
	));
	assert_eq!(send(&mut holder, "BEGIN").await, OK);
	assert!(matches!(
		send(&mut holder, "SELECT id FROM held WHERE id = 1 FOR UPDATE").await,
		Reply::Rows(_)
	));

	for set in [
		"SET innodb_lock_wait_timeout = 1",
		"SET SESSION innodb_lock_wait_timeout = 1",
		"SET @@session.innodb_lock_wait_timeout = 1",
		// Clamped to the least value of the range, one second.
		"SET innodb_lock_wait_timeout = 0",
	] {
		assert!(matches!(send(&mut waiter, set).await, Reply::Ok { .. }), "{set}");
		assert_eq!(send(&mut waiter, "BEGIN").await, OK);
		let started = Instant::now();
		let reply = send(&mut waiter, "SELECT id FROM held WHERE id = 1 FOR UPDATE").await;
		let waited = started.elapsed();
		let Reply::Err {
			code,
			state,
			message,
		} = reply
		else {
			panic!("{set}: the wait must time out: {reply:?}");
		};
		assert_eq!((code, state.as_str()), (1205, "HY000"), "{set}: {message}");
		assert!(waited >= Duration::from_millis(900), "{set}: waited {waited:?}");
		assert!(waited < Duration::from_secs(10), "{set}: waited {waited:?}");
		assert_eq!(send(&mut waiter, "ROLLBACK").await, OK);
	}

	// Back at the default, the wait outlasts a second and ends when the holder commits.
	assert_eq!(send(&mut waiter, "SET innodb_lock_wait_timeout = DEFAULT").await, OK);
	assert_eq!(send(&mut waiter, "BEGIN").await, OK);
	let blocked = tokio::spawn(async move {
		let reply = send(&mut waiter, "SELECT id FROM held WHERE id = 1 FOR UPDATE").await;
		(waiter, reply)
	});
	sleep(Duration::from_millis(1500)).await;
	assert!(!blocked.is_finished(), "the wait must last longer than the timeout set before");
	assert_eq!(send(&mut holder, "COMMIT").await, OK);
	let (mut waiter, reply) = blocked.await.expect("the waiter");
	assert!(matches!(reply, Reply::Rows(_)), "{reply:?}");
	assert_eq!(send(&mut waiter, "COMMIT").await, OK);

	shutdown.cancel();
}
