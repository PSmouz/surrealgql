//! The statements the stock MySQL clients send to set up a session are accepted as MySQL accepts
//! them. `mysqldump` opens its session with `SET` statements, some inside executable comments
//! that the server runs, and a client stops at the first one that is refused. The answers
//! expected for `information_schema_stats_expiry` are those of a MySQL 8.4 server: an integer in
//! its range is set, one outside it is taken as the nearest end of the range and answered with a
//! warning, and anything else is error 1232.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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

/// The error 1232 MySQL answers a value of the wrong type for `information_schema_stats_expiry`.
fn wrong_type() -> Reply {
	Reply::Err {
		code: 1232,
		state: "42000".to_owned(),
		message: "Incorrect argument type to variable 'information_schema_stats_expiry'".to_owned(),
	}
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

/// The values of `information_schema_stats_expiry` that are one literal, a boolean or a variable
/// of the server, with the answer to a `SET` of each. They need no database to be read.
fn literal_values() -> Vec<(&'static str, Reply)> {
	vec![
		// An integer in the range, and a boolean.
		("0", OK),
		("1", OK),
		("86400", OK),
		("31536000", OK),
		("-0", OK),
		("+5", OK),
		("+ +5", OK),
		("- -0", OK),
		("TRUE", OK),
		("FALSE", OK),
		("+TRUE", OK),
		("-FALSE", OK),
		("DEFAULT", OK),
		("default", OK),
		("@@global.information_schema_stats_expiry", OK),
		// An integer outside the range is taken as the nearest end of it, with a warning.
		("31536001", CLAMPED),
		("-1", CLAMPED),
		("- +1", CLAMPED),
		("+-5", CLAMPED),
		("-TRUE", CLAMPED),
		("99999999999", CLAMPED),
		("9223372036854775807", CLAMPED),
		("9223372036854775808", CLAMPED),
		("-9223372036854775808", CLAMPED),
		("18446744073709551615", CLAMPED),
		// Anything that is not an integer is error 1232.
		("1.5", wrong_type()),
		("1.0", wrong_type()),
		("-1.5", wrong_type()),
		("+1.5", wrong_type()),
		("- -1", wrong_type()),
		("- - 1", wrong_type()),
		("- -86400", wrong_type()),
		("-'5'", wrong_type()),
		("+'5'", wrong_type()),
		("-NULL", wrong_type()),
		("-0x10", wrong_type()),
		("'0'", wrong_type()),
		("'86400'", wrong_type()),
		("'abc'", wrong_type()),
		("''", wrong_type()),
		("NULL", wrong_type()),
		("ON", wrong_type()),
		("OFF", wrong_type()),
		("abc", wrong_type()),
		("0x10", wrong_type()),
		("b'101'", wrong_type()),
		("1e3", wrong_type()),
		("7.0e0", wrong_type()),
		("99999999999999999999", wrong_type()),
	]
}

/// The values of `information_schema_stats_expiry` that the engine evaluates, with the answer to
/// a `SET` of each in a session that has selected a database.
fn expression_values() -> Vec<(&'static str, Reply)> {
	vec![
		("86400*2", OK),
		("LEAST(5,3)", OK),
		("CAST(7 AS SIGNED)", OK),
		("(5)", OK),
		("1+1", OK),
		("-(1)", CLAMPED),
		("31536000+1", CLAMPED),
		("1.5+1", wrong_type()),
		("CONCAT('1','2')", wrong_type()),
		("NULL+1", wrong_type()),
	]
}

async fn set_each_value(stream: &mut TcpStream, values: &[(&str, Reply)]) {
	let variable = "information_schema_stats_expiry";
	for (value, expected) in values {
		let sql = format!("SET SESSION {variable} = {value}");
		assert_eq!(&send(stream, &sql).await, expected, "{sql}");
	}
	// A refusal leaves the connection usable.
	assert_eq!(scalar(stream, "SELECT 1").await.as_deref(), Some("1"));
}

#[tokio::test]
async fn information_schema_stats_expiry_takes_the_values_mysql_takes() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	set_each_value(&mut stream, &literal_values()).await;
	set_each_value(&mut stream, &expression_values()).await;
	shutdown.cancel();
}

/// Expressions the engine evaluates to an integer where MySQL types the value as a decimal or a
/// double, so that MySQL refuses each with error 1232 and the listener accepts it: the value the
/// engine returns is all it reads. A refused statement is not listed.
const INTEGER_FOR_THE_ENGINE_ONLY: &[&str] = &["'5'+0", "-(-1)", "-(- 5)", "- -(5)"];

#[tokio::test]
async fn an_expression_the_engine_reads_as_an_integer_is_accepted_where_mysql_refuses_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for value in INTEGER_FOR_THE_ENGINE_ONLY {
		let sql = format!("SET SESSION information_schema_stats_expiry = {value}");
		assert_eq!(send(&mut stream, &sql).await, OK, "{sql}: update the record of this value");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn information_schema_stats_expiry_takes_a_literal_before_a_database_is_selected() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect_without_database(addr).await;
	set_each_value(&mut stream, &literal_values()).await;
	// The engine evaluates an expression in a database, and the connection has none.
	for (value, _) in expression_values() {
		let sql = format!("SET SESSION information_schema_stats_expiry = {value}");
		let reply = send(&mut stream, &sql).await;
		let Reply::Err {
			code,
			..
		} = &reply
		else {
			panic!("{sql}: {reply:?}: update the record of this statement");
		};
		assert_eq!(*code, 1105, "{sql}");
	}
	assert_eq!(scalar(&mut stream, "SELECT 1").await.as_deref(), Some("1"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_user_variable_is_a_value_of_the_variable_as_far_as_it_holds_an_integer() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	let variable = "information_schema_stats_expiry";
	// An unset variable is NULL, which is not an integer.
	assert_eq!(send(&mut stream, &format!("SET {variable} = @unset")).await, wrong_type());
	assert_eq!(send(&mut stream, "SET @seconds = 3600").await, OK);
	assert_eq!(send(&mut stream, &format!("SET {variable} = @seconds")).await, OK);
	assert_eq!(send(&mut stream, "SET @text = 'x'").await, OK);
	assert_eq!(send(&mut stream, &format!("SET {variable} = @text")).await, wrong_type());
	// An assignment of a user variable and one of the variable in the same statement.
	assert_eq!(send(&mut stream, &format!("SET @a = 1, {variable} = 5")).await, OK);
	assert_eq!(send(&mut stream, &format!("SET {variable} = 5, @a = 2")).await, OK);
	assert_eq!(send(&mut stream, &format!("SET @a = 1, {variable} = 'x'")).await, wrong_type());
	shutdown.cancel();
}

#[tokio::test]
async fn every_scope_and_spelling_of_the_variable_is_set() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"SET information_schema_stats_expiry = 5",
		"SET SESSION information_schema_stats_expiry = 5",
		"SET LOCAL information_schema_stats_expiry = 5",
		"SET GLOBAL information_schema_stats_expiry = 5",
		"SET @@information_schema_stats_expiry = 5",
		"SET @@session.information_schema_stats_expiry = 5",
		"SET @@local.information_schema_stats_expiry = 5",
		"SET @@global.information_schema_stats_expiry = 5",
		"SET @@session.information_schema_stats_expiry = DEFAULT",
		"SET @@global.information_schema_stats_expiry = DEFAULT",
		"SET SESSION information_schema_stats_expiry := 5",
		"SET `information_schema_stats_expiry` = 5",
		"SET @@`information_schema_stats_expiry` = 5",
		"SET INFORMATION_SCHEMA_STATS_EXPIRY = 5",
		"set @@SESSION.Information_Schema_Stats_Expiry=5",
		"SET information_schema_stats_expiry = 0 , information_schema_stats_expiry = 1",
		"SET information_schema_stats_expiry = 5, sql_notes = 0",
		"SET sql_notes = 0, information_schema_stats_expiry = 5",
		"SET SESSION information_schema_stats_expiry = 5, GLOBAL information_schema_stats_expiry = 6",
		"SET /*!80000 SESSION */ information_schema_stats_expiry = 5",
		"/*!80000 SET SESSION information_schema_stats_expiry=0 */",
		"/*!80000 SET SESSION information_schema_stats_expiry=default */",
		"/*!80000 SET SESSION information_schema_stats_expiry=0 */;",
		"/* tag */ SET SESSION information_schema_stats_expiry=0",
		"-- tag\nSET SESSION information_schema_stats_expiry=0",
	] {
		assert_eq!(send(&mut stream, sql).await, OK, "{sql}");
	}
	// The first value that is refused refuses the statement, wherever it stands in it.
	for sql in [
		"SET information_schema_stats_expiry = 5, information_schema_stats_expiry = 'x'",
		"SET information_schema_stats_expiry = 'x', information_schema_stats_expiry = 5",
		"SET sql_notes = 0, information_schema_stats_expiry = 'x'",
	] {
		assert_eq!(send(&mut stream, sql).await, wrong_type(), "{sql}");
	}
	// Each value outside the range is a warning of its own.
	assert_eq!(
		send(
			&mut stream,
			"SET information_schema_stats_expiry = -1, information_schema_stats_expiry = 31536001"
		)
		.await,
		Reply::Ok {
			warnings: 2
		}
	);
	// A statement that is not complete is refused, and is not taken for an assignment.
	for sql in [
		"SET SESSION information_schema_stats_expiry",
		"SET SESSION information_schema_stats_expiry =",
		"SET SESSION GLOBAL information_schema_stats_expiry = 5",
	] {
		assert!(matches!(send(&mut stream, sql).await, Reply::Err { .. }), "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn the_variable_reads_as_on_a_server_that_has_not_set_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"SELECT @@information_schema_stats_expiry",
		"SELECT @@session.information_schema_stats_expiry",
		"SELECT @@global.information_schema_stats_expiry",
		"SELECT @@INFORMATION_SCHEMA_STATS_EXPIRY",
	] {
		assert_eq!(scalar(&mut stream, sql).await.as_deref(), Some("86400"), "{sql}");
	}
	for sql in [
		"SHOW VARIABLES LIKE 'information_schema_stats_expiry'",
		"SHOW SESSION VARIABLES LIKE 'information_schema_stats_expiry'",
		"SHOW GLOBAL VARIABLES LIKE 'information_schema_stats_expiry'",
	] {
		assert_eq!(
			send(&mut stream, sql).await,
			Reply::Rows(Rows {
				columns: vec!["Variable_name".to_owned(), "Value".to_owned()],
				rows: vec![vec![
					Some("information_schema_stats_expiry".to_owned()),
					Some("86400".to_owned())
				]],
			}),
			"{sql}"
		);
	}
	// The server holds no value a `SET` gives a variable, so the reads stay as they are.
	assert_eq!(send(&mut stream, "SET SESSION information_schema_stats_expiry = 0").await, OK);
	assert_eq!(
		scalar(&mut stream, "SELECT @@information_schema_stats_expiry").await.as_deref(),
		Some("86400")
	);
	shutdown.cancel();
}

/// What `mysqldump` 8.0 and 8.4 send, in this order, to dump the one table `person` of the database
/// `test` with `--no-tablespaces --skip-lock-tables`. Each statement is answered.
const DUMP_SESSION: &[&str] = &[
	"/*!40100 SET @@SQL_MODE='' */",
	"/*!40103 SET TIME_ZONE='+00:00' */",
	"/*!80000 SET SESSION information_schema_stats_expiry=0 */",
	"SET SESSION NET_READ_TIMEOUT= 86400, SESSION NET_WRITE_TIMEOUT= 86400",
	"SHOW VARIABLES LIKE 'gtid_mode'",
	"SHOW VARIABLES LIKE 'ndbinfo\\\\_version'",
	"USE `test`",
	"SHOW TABLES LIKE 'person'",
	"show table status like 'person'",
	"SET SQL_QUOTE_SHOW_CREATE=1",
	"SET SESSION character_set_results = 'binary'",
	"show create table `person`",
	"SET SESSION character_set_results = 'utf8mb4'",
	"show fields from `person`",
	"show fields from `person`",
	"SELECT /*!40001 SQL_NO_CACHE */ * FROM `person`",
	"SET SESSION character_set_results = 'binary'",
	"use `test`",
	"select @@collation_database",
	"SHOW TRIGGERS LIKE 'person'",
	"SET SESSION character_set_results = 'utf8mb4'",
	"SET SESSION character_set_results = 'binary'",
	"SELECT COLUMN_NAME,                       JSON_EXTRACT(HISTOGRAM, '$.\"number-of-buckets-specified\"')                FROM information_schema.COLUMN_STATISTICS                WHERE SCHEMA_NAME = 'test' AND TABLE_NAME = 'person'",
	"SET SESSION character_set_results = 'utf8mb4'",
];

/// What `mysqldump` sends for its other options (the tablespaces, `LOCK TABLES`, a consistent
/// snapshot, the binary log position and the database definition) with the error number the
/// server answers, or `None` for a statement it answers. A refused statement is a client-visible
/// gap: a dump that sends it stops there.
const DUMP_OPTION_STATEMENTS: &[(&str, Option<u16>)] = &[
	(
		"SELECT LOGFILE_GROUP_NAME, FILE_NAME, TOTAL_EXTENTS, INITIAL_SIZE, ENGINE, EXTRA FROM INFORMATION_SCHEMA.FILES WHERE ENGINE = 'ndbcluster' AND FILE_TYPE = 'UNDO LOG' AND FILE_NAME IS NOT NULL AND LOGFILE_GROUP_NAME IS NOT NULL AND LOGFILE_GROUP_NAME IN (SELECT DISTINCT LOGFILE_GROUP_NAME FROM INFORMATION_SCHEMA.FILES WHERE ENGINE = 'ndbcluster' AND FILE_TYPE = 'DATAFILE' AND TABLESPACE_NAME IN (SELECT DISTINCT TABLESPACE_NAME FROM INFORMATION_SCHEMA.PARTITIONS WHERE TABLE_SCHEMA='t' AND TABLE_NAME IN ('person'))) GROUP BY LOGFILE_GROUP_NAME, FILE_NAME, ENGINE, TOTAL_EXTENTS, INITIAL_SIZE ORDER BY LOGFILE_GROUP_NAME",
		None,
	),
	(
		"SELECT DISTINCT TABLESPACE_NAME, FILE_NAME, LOGFILE_GROUP_NAME, EXTENT_SIZE, INITIAL_SIZE, ENGINE FROM INFORMATION_SCHEMA.FILES WHERE FILE_TYPE = 'DATAFILE' AND TABLESPACE_NAME IN (SELECT DISTINCT TABLESPACE_NAME FROM INFORMATION_SCHEMA.PARTITIONS WHERE TABLE_SCHEMA='t' AND TABLE_NAME IN ('person')) ORDER BY TABLESPACE_NAME, LOGFILE_GROUP_NAME",
		None,
	),
	("LOCK TABLES `person` READ /*!32311 LOCAL */", Some(1064)),
	("UNLOCK TABLES", Some(1235)),
	("FLUSH /*!40101 LOCAL */ TABLES", Some(1064)),
	("FLUSH TABLES WITH READ LOCK", Some(1064)),
	("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ", None),
	("START TRANSACTION /*!40100 WITH CONSISTENT SNAPSHOT */", None),
	(
		"SELECT LOGFILE_GROUP_NAME, FILE_NAME, TOTAL_EXTENTS, INITIAL_SIZE, ENGINE, EXTRA FROM INFORMATION_SCHEMA.FILES WHERE ENGINE = 'ndbcluster' AND FILE_TYPE = 'UNDO LOG' AND FILE_NAME IS NOT NULL AND LOGFILE_GROUP_NAME IS NOT NULL AND LOGFILE_GROUP_NAME IN (SELECT DISTINCT LOGFILE_GROUP_NAME FROM INFORMATION_SCHEMA.FILES WHERE ENGINE = 'ndbcluster' AND FILE_TYPE = 'DATAFILE' AND TABLESPACE_NAME IN (SELECT DISTINCT TABLESPACE_NAME FROM INFORMATION_SCHEMA.PARTITIONS WHERE TABLE_SCHEMA IN ('t'))) GROUP BY LOGFILE_GROUP_NAME, FILE_NAME, ENGINE, TOTAL_EXTENTS, INITIAL_SIZE ORDER BY LOGFILE_GROUP_NAME",
		None,
	),
	(
		"SELECT DISTINCT TABLESPACE_NAME, FILE_NAME, LOGFILE_GROUP_NAME, EXTENT_SIZE, INITIAL_SIZE, ENGINE FROM INFORMATION_SCHEMA.FILES WHERE FILE_TYPE = 'DATAFILE' AND TABLESPACE_NAME IN (SELECT DISTINCT TABLESPACE_NAME FROM INFORMATION_SCHEMA.PARTITIONS WHERE TABLE_SCHEMA IN ('t')) ORDER BY TABLESPACE_NAME, LOGFILE_GROUP_NAME",
		None,
	),
	("SHOW CREATE DATABASE IF NOT EXISTS `test`", None),
	("show tables", None),
	("FLUSH /*!40101 LOCAL */ TABLES WITH READ LOCK", Some(1064)),
	("SHOW BINARY LOG STATUS", Some(1064)),
];

/// What a dump file of `mysqldump` 8.0 runs to set the session, in the order it runs it: `SET`
/// statements in executable comments, some holding a user variable beside a system one, a value
/// that holds commas and one that is another variable.
const DUMP_FILE_SETTINGS: &[&str] = &[
	"/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */",
	"/*!40101 SET @OLD_CHARACTER_SET_RESULTS=@@CHARACTER_SET_RESULTS */",
	"/*!40101 SET @OLD_COLLATION_CONNECTION=@@COLLATION_CONNECTION */",
	"/*!50503 SET NAMES utf8mb4 */",
	"/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */",
	"/*!40103 SET TIME_ZONE='+00:00' */",
	"/*!40014 SET @OLD_UNIQUE_CHECKS=@@UNIQUE_CHECKS, UNIQUE_CHECKS=0 */",
	"/*!40014 SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0 */",
	"/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */",
	"/*!40111 SET @OLD_SQL_NOTES=@@SQL_NOTES, SQL_NOTES=0 */",
	"/*!40101 SET @saved_cs_client     = @@character_set_client */",
	"/*!50503 SET character_set_client = utf8mb4 */",
	"/*!40101 SET character_set_client = @saved_cs_client */",
	"/*!40101 SET @saved_cs_client     = @@character_set_client */",
	"/*!50503 SET character_set_client = utf8mb4 */",
	"/*!40101 SET character_set_client = @saved_cs_client */",
	"/*!50003 SET @saved_cs_client      = @@character_set_client */",
	"/*!50003 SET @saved_cs_results     = @@character_set_results */",
	"/*!50003 SET @saved_col_connection = @@collation_connection */",
	"/*!50003 SET character_set_client  = latin1 */",
	"/*!50003 SET character_set_results = latin1 */",
	"/*!50003 SET collation_connection  = latin1_swedish_ci */",
	"/*!50003 SET @saved_sql_mode       = @@sql_mode */",
	"/*!50003 SET sql_mode              = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION' */",
	"/*!50003 SET sql_mode              = @saved_sql_mode */",
	"/*!50003 SET character_set_client  = @saved_cs_client */",
	"/*!50003 SET character_set_results = @saved_cs_results */",
	"/*!50003 SET collation_connection  = @saved_col_connection */",
	"/*!50503 SET character_set_client = utf8mb4 */",
	"/*!50106 SET @save_time_zone= @@TIME_ZONE */",
	"/*!50003 SET @saved_cs_client      = @@character_set_client */",
	"/*!50003 SET @saved_cs_results     = @@character_set_results */",
	"/*!50003 SET @saved_col_connection = @@collation_connection */",
	"/*!50003 SET character_set_client  = latin1 */",
	"/*!50003 SET character_set_results = latin1 */",
	"/*!50003 SET collation_connection  = latin1_swedish_ci */",
	"/*!50003 SET @saved_sql_mode       = @@sql_mode */",
	"/*!50003 SET sql_mode              = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION' */",
	"/*!50003 SET @saved_time_zone      = @@time_zone */",
	"/*!50003 SET time_zone             = 'SYSTEM' */",
	"/*!50003 SET time_zone             = @saved_time_zone */",
	"/*!50003 SET sql_mode              = @saved_sql_mode */",
	"/*!50003 SET character_set_client  = @saved_cs_client */",
	"/*!50003 SET character_set_results = @saved_cs_results */",
	"/*!50003 SET collation_connection  = @saved_col_connection */",
	"/*!50106 SET TIME_ZONE= @save_time_zone */",
	"/*!50003 SET @saved_cs_client      = @@character_set_client */",
	"/*!50003 SET @saved_cs_results     = @@character_set_results */",
	"/*!50003 SET @saved_col_connection = @@collation_connection */",
	"/*!50003 SET character_set_client  = latin1 */",
	"/*!50003 SET character_set_results = latin1 */",
	"/*!50003 SET collation_connection  = latin1_swedish_ci */",
	"/*!50003 SET @saved_sql_mode       = @@sql_mode */",
	"/*!50003 SET sql_mode              = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION' */",
	"/*!50003 SET sql_mode              = @saved_sql_mode */",
	"/*!50003 SET character_set_client  = @saved_cs_client */",
	"/*!50003 SET character_set_results = @saved_cs_results */",
	"/*!50003 SET collation_connection  = @saved_col_connection */",
	"/*!50003 SET @saved_cs_client      = @@character_set_client */",
	"/*!50003 SET @saved_cs_results     = @@character_set_results */",
	"/*!50003 SET @saved_col_connection = @@collation_connection */",
	"/*!50003 SET character_set_client  = latin1 */",
	"/*!50003 SET character_set_results = latin1 */",
	"/*!50003 SET collation_connection  = latin1_swedish_ci */",
	"/*!50003 SET @saved_sql_mode       = @@sql_mode */",
	"/*!50003 SET sql_mode              = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION' */",
	"/*!50003 SET sql_mode              = @saved_sql_mode */",
	"/*!50003 SET character_set_client  = @saved_cs_client */",
	"/*!50003 SET character_set_results = @saved_cs_results */",
	"/*!50003 SET collation_connection  = @saved_col_connection */",
	"/*!50001 SET @saved_cs_client          = @@character_set_client */",
	"/*!50001 SET @saved_cs_results         = @@character_set_results */",
	"/*!50001 SET @saved_col_connection     = @@collation_connection */",
	"/*!50001 SET character_set_client      = latin1 */",
	"/*!50001 SET character_set_results     = latin1 */",
	"/*!50001 SET collation_connection      = latin1_swedish_ci */",
	"/*!50001 SET character_set_client      = @saved_cs_client */",
	"/*!50001 SET character_set_results     = @saved_cs_results */",
	"/*!50001 SET collation_connection      = @saved_col_connection */",
	"/*!40103 SET TIME_ZONE=@OLD_TIME_ZONE */",
	"/*!40101 SET SQL_MODE=@OLD_SQL_MODE */",
	"/*!40014 SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS */",
	"/*!40014 SET UNIQUE_CHECKS=@OLD_UNIQUE_CHECKS */",
	"/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */",
	"/*!40101 SET CHARACTER_SET_RESULTS=@OLD_CHARACTER_SET_RESULTS */",
	"/*!40101 SET COLLATION_CONNECTION=@OLD_COLLATION_CONNECTION */",
	"/*!40111 SET SQL_NOTES=@OLD_SQL_NOTES */",
	"/*!80000 SET SESSION information_schema_stats_expiry=default */",
];

/// The table `mysqldump` dumps, with rows.
async fn create_person(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE person (id int primary key, name varchar(20), age int)",
		"INSERT INTO person (id, name, age) VALUES (1, 'a', 30), (2, 'b', 40)",
	] {
		assert_eq!(send(stream, sql).await, OK, "{sql}");
	}
}

#[tokio::test]
async fn the_session_of_mysqldump_for_a_table_is_answered_statement_by_statement() {
	let (addr, shutdown) = start_server().await;
	let mut setup = connect(addr).await;
	create_person(&mut setup).await;
	// `mysqldump` connects with no database and selects the one it dumps with its own `USE`.
	let mut stream = connect_without_database(addr).await;
	for sql in DUMP_SESSION {
		let reply = send(&mut stream, sql).await;
		assert!(!matches!(reply, Reply::Err { .. }), "{sql}: {reply:?}");
	}
	// The statements that set the session are answered without a result.
	for sql in &DUMP_SESSION[..4] {
		assert_eq!(send(&mut stream, sql).await, OK, "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn the_statements_mysqldump_sends_for_its_other_options_are_answered_as_recorded() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	create_person(&mut stream).await;
	for (sql, expected) in DUMP_OPTION_STATEMENTS {
		let reply = send(&mut stream, sql).await;
		let refused = if let Reply::Err {
			code,
			..
		} = &reply
		{
			Some(*code)
		} else {
			None
		};
		assert_eq!(&refused, expected, "{sql}: {reply:?}: update the record of this statement");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn the_settings_a_dump_file_runs_are_accepted_in_order() {
	let (addr, shutdown) = start_server().await;
	// A dump file that creates its own database saves the settings of the session before it
	// selects one, and a dump of a table is loaded into the database the client selected.
	for mut stream in [connect_without_database(addr).await, connect(addr).await] {
		for sql in DUMP_FILE_SETTINGS {
			let reply = send(&mut stream, sql).await;
			assert!(!matches!(reply, Reply::Err { .. }), "{sql}: {reply:?}");
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_setting_saved_in_a_user_variable_holds_the_value_of_the_variable() {
	let (addr, shutdown) = start_server().await;
	for mut stream in [connect_without_database(addr).await, connect(addr).await] {
		assert_eq!(send(&mut stream, "SET @saved_sql_mode = @@sql_mode").await, OK);
		assert_eq!(
			send(&mut stream, "SET @a = @@session.sql_mode, @b = @@global.wait_timeout").await,
			OK
		);
		// The engine reads a user variable in a database.
		assert_eq!(send(&mut stream, "USE test").await, OK);
		assert_eq!(
			scalar(&mut stream, "SELECT @saved_sql_mode").await,
			scalar(&mut stream, "SELECT @@sql_mode").await
		);
		assert_eq!(scalar(&mut stream, "SELECT @b").await.as_deref(), Some("28800"));
		// The name of a variable the server does not have is refused as it is in any statement.
		let reply = send(&mut stream, "SET @a = @@no_such_variable").await;
		let Reply::Err {
			code,
			..
		} = &reply
		else {
			panic!("{reply:?}");
		};
		assert_eq!(*code, 1193);
	}
	shutdown.cancel();
}

#[tokio::test]
async fn every_isolation_level_is_set_and_the_one_a_transaction_runs_at_is_the_one_asked_for() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for level in ["REPEATABLE READ", "READ COMMITTED", "READ UNCOMMITTED", "SERIALIZABLE"] {
		for sql in [
			format!("SET TRANSACTION ISOLATION LEVEL {level}"),
			format!("set session transaction isolation level  {}  ;", level.replace(' ', "   ")),
		] {
			for reply in [send(&mut stream, &sql).await, send_prepared(&mut stream, &sql).await] {
				assert!(matches!(reply, Reply::Ok { .. }), "{sql}: {reply:?}");
			}
		}
	}
	let reply = send(&mut stream, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ").await;
	assert!(matches!(reply, Reply::Ok { .. }), "{reply:?}");
	// A level that is no level is a syntax error.
	let Reply::Err {
		code,
		..
	} = send(&mut stream, "SET TRANSACTION ISOLATION LEVEL SNAPSHOT").await
	else {
		panic!("a level MySQL does not have was accepted");
	};
	assert_eq!(code, 1064);
	// `GLOBAL` changes the level of the connections that follow, which are not this one's.
	let reply = send(&mut stream, "SET GLOBAL TRANSACTION ISOLATION LEVEL REPEATABLE READ").await;
	assert!(matches!(reply, Reply::Err { .. }), "{reply:?}");
	// The level of the next transaction alone cannot change while one is open.
	assert!(matches!(send(&mut stream, "START TRANSACTION").await, Reply::Ok { .. }));
	let Reply::Err {
		code,
		..
	} = send(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await
	else {
		panic!("the level of an open transaction was changed");
	};
	assert_eq!(code, 1568);
	assert!(matches!(
		send(&mut stream, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ").await,
		Reply::Ok { .. }
	));
	assert!(matches!(send(&mut stream, "ROLLBACK").await, Reply::Ok { .. }));
	assert_eq!(
		scalar(&mut stream, "SELECT @@transaction_isolation").await.as_deref(),
		Some("REPEATABLE-READ")
	);
	shutdown.cancel();
}

/// Reads one row and writes another in a transaction on `first` while `second` writes the row
/// that was read, then commits `first`. Two transactions that write different rows both commit
/// at snapshot isolation; at serializable isolation the one that read the row the other wrote
/// does not.
async fn write_skew(first: &mut TcpStream, second: &mut TcpStream, level: Option<&str>) -> Reply {
	assert!(matches!(send(first, "DELETE FROM iso_t").await, Reply::Ok { .. }));
	assert!(matches!(
		send(first, "INSERT INTO iso_t (id, n) VALUES (1, 0), (2, 0)").await,
		Reply::Ok { .. }
	));
	if let Some(level) = level {
		let sql = format!("SET TRANSACTION ISOLATION LEVEL {level}");
		assert!(matches!(send_prepared(first, &sql).await, Reply::Ok { .. }));
	}
	assert!(matches!(send(first, "START TRANSACTION").await, Reply::Ok { .. }));
	assert_eq!(scalar(first, "SELECT n FROM iso_t WHERE id = 1").await.as_deref(), Some("0"));
	assert!(matches!(send(second, "UPDATE iso_t SET n = 5 WHERE id = 1").await, Reply::Ok { .. }));
	assert!(matches!(send(first, "UPDATE iso_t SET n = 7 WHERE id = 2").await, Reply::Ok { .. }));
	send(first, "COMMIT").await
}

#[tokio::test]
async fn a_serializable_transaction_does_not_commit_over_a_row_it_read_that_another_wrote() {
	let (addr, shutdown) = start_server().await;
	let mut first = connect(addr).await;
	let mut second = connect(addr).await;
	assert!(matches!(
		send(&mut first, "CREATE TABLE iso_t (id INT PRIMARY KEY, n INT)").await,
		Reply::Ok { .. }
	));
	for level in [None, Some("REPEATABLE READ"), Some("READ COMMITTED"), Some("READ UNCOMMITTED")] {
		let reply = write_skew(&mut first, &mut second, level).await;
		assert!(matches!(reply, Reply::Ok { .. }), "{level:?}: {reply:?}");
	}
	let reply = write_skew(&mut first, &mut second, Some("SERIALIZABLE")).await;
	assert!(
		matches!(reply, Reply::Err { .. }),
		"the commit of a serializable transaction: {reply:?}"
	);
	// The level named for the next transaction alone is spent by it.
	let reply = write_skew(&mut first, &mut second, None).await;
	assert!(matches!(reply, Reply::Ok { .. }), "{reply:?}");
	// A level named for the session holds for every transaction after it, until another is.
	let sql = "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE";
	assert!(matches!(send(&mut first, sql).await, Reply::Ok { .. }));
	for _ in 0..2 {
		let reply = write_skew(&mut first, &mut second, None).await;
		assert!(matches!(reply, Reply::Err { .. }), "{reply:?}");
	}
	let sql = "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED";
	assert!(matches!(send(&mut first, sql).await, Reply::Ok { .. }));
	let reply = write_skew(&mut first, &mut second, None).await;
	assert!(matches!(reply, Reply::Ok { .. }), "{reply:?}");
	shutdown.cancel();
}

#[tokio::test]
async fn mysql_session_state_functions_and_autocommit_savepoint() {
	let (addr, shutdown) = start_server().await;
	let mut first = connect(addr).await;
	let mut second = connect(addr).await;

	// CONNECTION_ID() returns distinct live connection IDs across connections.
	let id1 = scalar(&mut first, "SELECT CONNECTION_ID()").await.expect("id1");
	let id2 = scalar(&mut second, "SELECT CONNECTION_ID()").await.expect("id2");
	assert_ne!(id1, id2, "distinct connections must report distinct CONNECTION_ID()");

	// SAVEPOINT in autocommit mode is a no-op and does NOT open an orphaned write transaction.
	assert!(matches!(send(&mut first, "SAVEPOINT sp_auto").await, Reply::Ok { .. }));
	assert!(matches!(
		send(&mut first, "CREATE TABLE auto_items (id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)")
			.await,
		Reply::Ok { .. }
	));
	assert!(matches!(
		send(&mut first, "INSERT INTO auto_items (v) VALUES ('one'), ('two')").await,
		Reply::Ok { .. }
	));
	// Because SAVEPOINT did not leak an open transaction, `second` sees the committed rows.
	assert_eq!(scalar(&mut second, "SELECT COUNT(*) FROM auto_items").await.as_deref(), Some("2"));
	// And ROLLBACK TO SAVEPOINT sp_auto fails with 1305 (no active savepoint).
	assert!(matches!(
		send(&mut first, "ROLLBACK TO SAVEPOINT sp_auto").await,
		Reply::Err {
			code: 1305,
			..
		}
	));

	// LAST_INSERT_ID(), ROW_COUNT(), and FOUND_ROWS() track real statement outcomes.
	assert_eq!(scalar(&mut first, "SELECT ROW_COUNT()").await.as_deref(), Some("2"));
	assert_eq!(scalar(&mut first, "SELECT LAST_INSERT_ID()").await.as_deref(), Some("1"));
	assert!(matches!(send(&mut first, "SELECT v FROM auto_items").await, Reply::Rows(_)));
	assert_eq!(scalar(&mut first, "SELECT FOUND_ROWS()").await.as_deref(), Some("2"));
	// SELECT resets ROW_COUNT() to -1.
	assert_eq!(scalar(&mut first, "SELECT ROW_COUNT()").await.as_deref(), Some("-1"));

	// Non-`id` AUTO_INCREMENT column also updates LAST_INSERT_ID().
	assert!(matches!(
		send(
			&mut first,
			"CREATE TABLE custom_ai (code INT AUTO_INCREMENT PRIMARY KEY, label TEXT)"
		)
		.await,
		Reply::Ok { .. }
	));
	assert!(matches!(
		send(&mut first, "INSERT INTO custom_ai (label) VALUES ('alpha')").await,
		Reply::Ok { .. }
	));
	assert_eq!(scalar(&mut first, "SELECT LAST_INSERT_ID()").await.as_deref(), Some("1"));
	assert!(matches!(
		send(&mut first, "INSERT INTO custom_ai (label) VALUES ('beta')").await,
		Reply::Ok { .. }
	));
	assert_eq!(scalar(&mut first, "SELECT LAST_INSERT_ID()").await.as_deref(), Some("2"));

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_sql_mode_threading_auto_increment_option_and_readonly_error() {
	let (addr, shutdown) = start_server().await;
	let mut conn = connect(addr).await;

	// Setting sql_mode updates @@sql_mode and threads into MySQL parsing (PIPES_AS_CONCAT +
	// ANSI_QUOTES).
	assert!(matches!(
		send(&mut conn, "SET SESSION sql_mode = 'ANSI_QUOTES,PIPES_AS_CONCAT'").await,
		Reply::Ok { .. }
	));
	let mode = scalar(&mut conn, "SELECT @@sql_mode").await.unwrap_or_default();
	assert!(mode.contains("ANSI_QUOTES") && mode.contains("PIPES_AS_CONCAT"), "{mode}");
	assert_eq!(scalar(&mut conn, "SELECT 'foo' || 'bar'").await.as_deref(), Some("foobar"));

	// Invalid sql_mode token fails with MySQL error 1231.
	assert!(matches!(
		send(&mut conn, "SET sql_mode = 'BOGUS_MODE_XYZ'").await,
		Reply::Err {
			code: 1231,
			..
		}
	));

	// Reset sql_mode to DEFAULT.
	assert!(matches!(send(&mut conn, "SET sql_mode = DEFAULT").await, Reply::Ok { .. }));

	// AUTO_INCREMENT = N (> 1) seeds the sequence start at N.
	assert!(matches!(
		send(
			&mut conn,
			"CREATE TABLE seeded (id INT AUTO_INCREMENT PRIMARY KEY, label TEXT) AUTO_INCREMENT = 100"
		)
		.await,
		Reply::Ok { .. }
	));
	assert!(matches!(
		send(&mut conn, "INSERT INTO seeded (label) VALUES ('first')").await,
		Reply::Ok { .. }
	));
	assert_eq!(scalar(&mut conn, "SELECT id FROM seeded").await, Some("100".into()));

	// Write in READ ONLY transaction maps to MySQL error 1792 (SQLSTATE 25006).
	assert!(matches!(
		send(&mut conn, "CREATE TABLE ro_tbl (id INT PRIMARY KEY)").await,
		Reply::Ok { .. }
	));
	assert!(matches!(send(&mut conn, "START TRANSACTION READ ONLY").await, Reply::Ok { .. }));
	let reply = send(&mut conn, "INSERT INTO ro_tbl (id) VALUES (1)").await;
	assert!(
		matches!(
			reply,
			Reply::Err {
				code: 1792,
				ref state,
				..
			} if state == "25006"
		),
		"expected 1792/25006 for write in READ ONLY transaction, got {reply:?}"
	);
	assert!(matches!(send(&mut conn, "ROLLBACK").await, Reply::Ok { .. }));

	shutdown.cancel();
}

#[tokio::test]
async fn serializable_transaction_with_cold_auto_increment_commits_cleanly() {
	let (addr, shutdown) = start_server().await;
	let mut conn = connect(addr).await;

	for round in 0..2 {
		if round > 0 {
			assert!(matches!(send(&mut conn, "DROP TABLE post").await, Reply::Ok { .. }));
			assert!(matches!(send(&mut conn, "DROP TABLE category").await, Reply::Ok { .. }));
		}
		assert!(matches!(
			send(
				&mut conn,
				"CREATE TABLE post (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, title VARCHAR(255) NOT NULL)"
			)
			.await,
			Reply::Ok { .. }
		));
		assert!(matches!(
			send(
				&mut conn,
				"CREATE TABLE category (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255) NOT NULL)"
			)
			.await,
			Reply::Ok { .. }
		));

		assert!(matches!(
			send(&mut conn, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").await,
			Reply::Ok { .. }
		));
		assert!(matches!(send(&mut conn, "START TRANSACTION").await, Reply::Ok { .. }));
		assert_eq!(
			scalar(
				&mut conn,
				"SELECT isolation_level FROM performance_schema.events_transactions_current WHERE state = 'ACTIVE'"
			)
			.await
			.as_deref(),
			Some("SERIALIZABLE")
		);
		assert!(matches!(
			send(&mut conn, "INSERT INTO post (title) VALUES ('Post #1')").await,
			Reply::Ok { .. }
		));
		assert!(matches!(
			send(&mut conn, "INSERT INTO category (name) VALUES ('Category #1')").await,
			Reply::Ok { .. }
		));
		let committed = send(&mut conn, "COMMIT").await;
		assert!(
			matches!(committed, Reply::Ok { .. }),
			"round {round}: cold AUTO_INCREMENT under SERIALIZABLE failed COMMIT: {committed:?}"
		);
		assert_eq!(scalar(&mut conn, "SELECT title FROM post").await.as_deref(), Some("Post #1"));
		assert_eq!(
			scalar(&mut conn, "SELECT name FROM category").await.as_deref(),
			Some("Category #1")
		);
	}

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_spatial_index_ddl_and_introspection() {
	let (addr, shutdown) = start_server().await;
	let mut conn = connect(addr).await;

	let create = send(
		&mut conn,
		"CREATE TABLE person (\
		 Id INT NOT NULL AUTO_INCREMENT, \
		 FirstName VARCHAR(30) NOT NULL, \
		 LastName VARCHAR(50) NOT NULL, \
		 Location POINT NOT NULL, \
		 SPATIAL INDEX idx_location (Location), \
		 FULLTEXT INDEX idx_names (FirstName, LastName), \
		 PRIMARY KEY (Id)\
		)",
	)
	.await;
	assert!(
		matches!(create, Reply::Ok { .. }),
		"CREATE TABLE with SPATIAL INDEX failed: {create:?}"
	);

	assert_eq!(
		scalar(
			&mut conn,
			"SELECT INDEX_TYPE FROM information_schema.STATISTICS \
			 WHERE TABLE_NAME = 'person' AND INDEX_NAME = 'idx_location'"
		)
		.await
		.as_deref(),
		Some("SPATIAL")
	);
	assert_eq!(
		scalar(
			&mut conn,
			"SELECT INDEX_TYPE FROM information_schema.STATISTICS \
			 WHERE TABLE_NAME = 'person' AND INDEX_NAME = 'idx_names' LIMIT 1"
		)
		.await
		.as_deref(),
		Some("FULLTEXT")
	);

	// SHOW CREATE TABLE includes SPATIAL KEY.
	let Reply::Rows(rows) = send(&mut conn, "SHOW CREATE TABLE person").await else {
		panic!("SHOW CREATE TABLE failed");
	};
	let ddl = rows.rows[0][1].as_deref().unwrap_or("");
	assert!(ddl.contains("SPATIAL KEY `idx_location` (`Location`)"), "SHOW CREATE TABLE: {ddl}");

	// SHOW INDEX reports Index_type = SPATIAL.
	let Reply::Rows(idx_rows) = send(&mut conn, "SHOW INDEX FROM person").await else {
		panic!("SHOW INDEX failed");
	};
	assert!(
		idx_rows.rows.iter().any(|r| {
			r.get(2).and_then(Option::as_deref) == Some("idx_location")
				&& r.get(10).and_then(Option::as_deref) == Some("SPATIAL")
		}),
		"SHOW INDEX rows missing SPATIAL entry: {idx_rows:?}"
	);

	// DROP INDEX + CREATE SPATIAL INDEX + ALTER TABLE ADD SPATIAL INDEX round-trip.
	assert!(matches!(send(&mut conn, "DROP INDEX idx_location ON person").await, Reply::Ok { .. }));
	assert!(matches!(
		send(&mut conn, "CREATE SPATIAL INDEX idx_loc2 ON person (Location)").await,
		Reply::Ok { .. }
	));
	assert_eq!(
		scalar(
			&mut conn,
			"SELECT INDEX_TYPE FROM information_schema.STATISTICS \
			 WHERE TABLE_NAME = 'person' AND INDEX_NAME = 'idx_loc2'"
		)
		.await
		.as_deref(),
		Some("SPATIAL")
	);
	assert!(matches!(
		send(&mut conn, "ALTER TABLE person ADD SPATIAL INDEX idx_loc3 (Location)").await,
		Reply::Ok { .. }
	));
	assert_eq!(
		scalar(
			&mut conn,
			"SELECT INDEX_TYPE FROM information_schema.STATISTICS \
			 WHERE TABLE_NAME = 'person' AND INDEX_NAME = 'idx_loc3'"
		)
		.await
		.as_deref(),
		Some("SPATIAL")
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_sleep_pauses_validates_and_respects_kill_query() {
	let (addr, shutdown) = start_server().await;
	let mut sleeper = connect(addr).await;
	let mut killer = connect(addr).await;

	// Zero and fractional sleep durations return 0 and actually pause.
	assert_eq!(scalar(&mut sleeper, "SELECT SLEEP(0)").await.as_deref(), Some("0"));
	let started = Instant::now();
	assert_eq!(scalar(&mut sleeper, "SELECT SLEEP(0.03)").await.as_deref(), Some("0"));
	assert!(started.elapsed() >= Duration::from_millis(20));

	// Prepared statement execution with a fractional DOUBLE parameter returns 0.
	{
		let sql = "SELECT SLEEP(?)";
		let mut prepare = vec![COM_STMT_PREPARE];
		prepare.extend_from_slice(sql.as_bytes());
		write_packet(&mut sleeper, 0, &prepare).await;
		let (_, answer) = read_packet(&mut sleeper).await;
		assert_eq!(answer[0], 0x00, "{sql}: prepare failed");
		let stmt_id = &answer[1..5];
		let columns = u16::from_le_bytes([answer[5], answer[6]]);
		let params = u16::from_le_bytes([answer[7], answer[8]]);
		assert_eq!((columns, params), (1, 1));
		// Drain parameter definition + EOF, then column definition + EOF.
		let _ = read_packet(&mut sleeper).await;
		let (_, eof1) = read_packet(&mut sleeper).await;
		assert_eq!(eof1[0], 0xfe);
		let _ = read_packet(&mut sleeper).await;
		let (_, eof2) = read_packet(&mut sleeper).await;
		assert_eq!(eof2[0], 0xfe);

		let mut execute = vec![COM_STMT_EXECUTE];
		execute.extend_from_slice(stmt_id);
		execute.push(CURSOR_TYPE_NO_CURSOR);
		execute.extend_from_slice(&1u32.to_le_bytes());
		execute.push(0x00); // null bitmap (1 param, not null)
		execute.push(0x01); // new_params_bound_flag = 1
		execute.extend_from_slice(&[0x05, 0x00]); // MYSQL_TYPE_DOUBLE
		execute.extend_from_slice(&0.01_f64.to_le_bytes());
		write_packet(&mut sleeper, 0, &execute).await;

		let (_, col_count) = read_packet(&mut sleeper).await;
		assert_eq!(col_count, vec![1]);
		let _ = read_packet(&mut sleeper).await; // col def
		let (_, col_eof) = read_packet(&mut sleeper).await;
		assert_eq!(col_eof[0], 0xfe);
		let (_, row) = read_packet(&mut sleeper).await;
		assert_eq!(row[0], 0x00, "expected binary row header");
		assert_eq!(row[1], 0x00, "expected non-null value");
		assert_eq!(&row[2..10], &0_i64.to_le_bytes());
		let (_, rows_eof) = read_packet(&mut sleeper).await;
		assert_eq!(rows_eof[0], 0xfe);
	}

	// Invalid arguments return ER_WRONG_ARGUMENTS (1210), never generic 1105.
	for sql in ["SELECT SLEEP(-1)", "SELECT SLEEP(NULL)", "SELECT SLEEP('abc')"] {
		let Reply::Err {
			code,
			..
		} = send(&mut sleeper, sql).await
		else {
			panic!("{sql} should have failed");
		};
		assert_eq!(code, 1210, "{sql}: expected ER_WRONG_ARGUMENTS (1210), got {code}");
	}

	// KILL QUERY interrupts a long SLEEP promptly with ER_QUERY_INTERRUPTED (1317).
	let conn_id = scalar(&mut sleeper, "SELECT CONNECTION_ID()").await.expect("connection id");
	let kill_started = Instant::now();
	// A KILL QUERY that reaches the server before the SLEEP has started finds nothing to
	// interrupt, as in MySQL, so the killer repeats it until the SLEEP answers.
	let slept = Arc::new(AtomicBool::new(false));
	let killer_task = tokio::spawn({
		let slept = Arc::clone(&slept);
		async move {
			loop {
				sleep(Duration::from_millis(40)).await;
				let reply = send(&mut killer, &format!("KILL QUERY {conn_id}")).await;
				if !matches!(reply, Reply::Ok { .. }) || slept.load(Ordering::SeqCst) {
					return reply;
				}
			}
		}
	});
	let reply = send(&mut sleeper, "SELECT SLEEP(30)").await;
	slept.store(true, Ordering::SeqCst);
	let kill_reply = killer_task.await.expect("killer task");
	assert!(matches!(kill_reply, Reply::Ok { .. }), "KILL QUERY failed: {kill_reply:?}");
	assert!(
		kill_started.elapsed() < Duration::from_secs(5),
		"SLEEP(30) was not interrupted promptly: {:?}",
		kill_started.elapsed()
	);
	let Reply::Err {
		code,
		..
	} = reply
	else {
		panic!("interrupted SLEEP should return an error: {reply:?}");
	};
	assert_eq!(code, 1317, "expected ER_QUERY_INTERRUPTED (1317), got {code}");

	shutdown.cancel();
}
