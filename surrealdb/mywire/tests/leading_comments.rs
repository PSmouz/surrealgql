//! A comment in front of a statement does not change which statement it is. The statements the
//! server answers itself, from how they begin, are answered the same with a comment, a line
//! comment or an executable comment in front of them: an update of the Performance Schema setup
//! tables, `SET autocommit`, `USE`, the probe for a column masking policy, user variables,
//! `PREPARE`, the statements that control a transaction and the DDL that commits one. An
//! ordinary comment ends at its first `*/` however many `/*!` it holds, and an executable comment
//! is the statement it holds.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

/// A result set: the name of each column and the text of each cell.
#[derive(Debug, PartialEq)]
struct Rows {
	columns: Vec<String>,
	rows: Vec<Vec<Cell>>,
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

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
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
	let caps =
		CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_WITH_DB | CLIENT_PLUGIN_AUTH;
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root\0");
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble("root", &salt));
	response.extend_from_slice(b"test/test\0");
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

/// Run `sql` as a text query and return its one result set, or the error's text.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Rows, String> {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => return Err(String::from_utf8_lossy(&first[9..]).into_owned()),
		0x00 => {
			return Ok(Rows {
				columns: Vec::new(),
				rows: Vec::new(),
			});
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
	Ok(Rows {
		columns,
		rows,
	})
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

fn names(rows: &Rows) -> Vec<&str> {
	rows.columns.iter().map(String::as_str).collect()
}

fn column(rows: &Rows, index: usize) -> Vec<Option<&str>> {
	rows.rows.iter().map(|row| row[index].as_deref()).collect()
}

/// The ways MySQL reads a statement with something in front of it: each is the text before the
/// statement and the text after it. A comment that holds the mark of an executable one (`/*!`) is
/// an ordinary comment, and ends at its first `*/`.
const FORMS: [(&str, &str); 11] = [
	("", ""),
	("/* tag */ ", ""),
	("-- x\n", ""),
	("# x\n", ""),
	("\n  /* a */ -- b\n ", ""),
	("/*!80000 ", " */"),
	("/*! ", " */"),
	("/* x /*! y */ ", ""),
	("/* a */ /* /*! */ ", ""),
	("-- c /*! d\n", ""),
	("# c /*! d\n", ""),
];

fn with(form: &(&str, &str), sql: &str) -> String {
	format!("{}{sql}{}", form.0, form.1)
}

#[tokio::test]
async fn a_comment_before_an_update_of_a_setup_table_does_not_hide_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		for sql in [
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES'",
			"UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' \
			 WHERE NAME = 'transaction'",
		] {
			let sql = with(form, sql);
			query(&mut stream, &sql).await.unwrap_or_else(|error| panic!("{sql:?}: {error}"));
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_set_autocommit_still_starts_a_transaction() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE lc_commit (a INT PRIMARY KEY)").await;
	for form in &FORMS {
		run(&mut stream, &with(form, "SET autocommit = 0")).await;
		run(&mut stream, "INSERT INTO lc_commit (a) VALUES (1)").await;
		run(&mut stream, "ROLLBACK").await;
		let rows = query(&mut stream, "SELECT COUNT(*) AS n FROM lc_commit").await.expect("count");
		assert_eq!(column(&rows, 0), [Some("0")], "{form:?}");
		run(&mut stream, "SET autocommit = 1").await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_use_selects_the_database() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		run(&mut stream, &with(form, "USE lc_other")).await;
		let rows = query(&mut stream, "SELECT DATABASE() AS d").await.expect("database");
		assert_eq!(column(&rows, 0), [Some("lc_other")], "{form:?}");
		run(&mut stream, "USE test").await;
		let rows = query(&mut stream, "SELECT DATABASE() AS d").await.expect("database");
		assert_eq!(column(&rows, 0), [Some("test")], "{form:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_the_column_masking_probe_does_not_hide_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		let sql = with(form, "SELECT policy_name FROM performance_schema.column_masking_policy");
		let rows =
			query(&mut stream, &sql).await.unwrap_or_else(|error| panic!("{sql:?}: {error}"));
		assert_eq!(names(&rows), ["policy_name"], "{sql:?}");
		assert!(rows.rows.is_empty(), "{sql:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_the_assignment_of_a_user_variable_does_not_hide_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		run(&mut stream, &with(form, "SET @lc_user = 7")).await;
		let rows = query(&mut stream, "SELECT @lc_user AS v").await.expect("read the variable");
		assert_eq!(column(&rows, 0), [Some("7")], "{form:?}");
		run(&mut stream, "SET @lc_user = 0").await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_set_of_an_unknown_variable_does_not_change_its_refusal() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		for sql in ["SET lc_nosuch = 1", "SET @@session.lc_nosuch = 1"] {
			let error = query(&mut stream, &with(form, sql)).await.expect_err("refused");
			assert_eq!(error, "Unknown system variable 'lc_nosuch'", "{form:?} {sql}");
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_prepare_does_not_hide_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		run(&mut stream, &with(form, "PREPARE lc_stmt FROM 'SELECT 7 AS seven'")).await;
		let rows = query(&mut stream, &with(form, "EXECUTE lc_stmt")).await.expect("execute");
		assert_eq!(column(&rows, 0), [Some("7")], "{form:?}");
		run(&mut stream, &with(form, "DEALLOCATE PREPARE lc_stmt")).await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_request_of_several_statements_reads_each_past_its_comments() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		run(&mut stream, &format!("SET @lc_first = 1; {}", with(form, "SET @lc_second = 2"))).await;
		let rows =
			query(&mut stream, "SELECT @lc_first AS a, @lc_second AS b").await.expect("read");
		assert_eq!(rows.rows, [[Some("1".to_string()), Some("2".to_string())]], "{form:?}");
		run(&mut stream, "SET @lc_first = 0, @lc_second = 0").await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_string_that_holds_comment_marks_is_a_string() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for (sql, expected) in [
		("SET @lc_s = '/*! x */'", "/*! x */"),
		("/* x /*! y */ SET @lc_s = '/*! z */'", "/*! z */"),
		("SET @lc_s = '/* a */ -- b # c'", "/* a */ -- b # c"),
		("-- c /*! d\n SET @lc_s = '*/'", "*/"),
	] {
		run(&mut stream, sql).await;
		let rows = query(&mut stream, "SELECT @lc_s AS s").await.expect("read the variable");
		assert_eq!(column(&rows, 0), [Some(expected)], "{sql:?}");
	}
	let rows = query(&mut stream, "/* x /*! y */ SELECT '/*! z */' AS s").await.expect("select");
	assert_eq!(column(&rows, 0), [Some("/*! z */")]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_version_past_the_servers_is_a_comment() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "SET @lc_version = 0").await;
	run(&mut stream, "/*!99999 SET @lc_version = 1 */ SET @lc_version = 2").await;
	let rows = query(&mut stream, "SELECT @lc_version AS v").await.expect("read the variable");
	assert_eq!(column(&rows, 0), [Some("2")]);
	run(&mut stream, "CREATE TABLE lc_version (a INT PRIMARY KEY)").await;
	// The comment holds a `BEGIN` that is not run (empty query in MySQL), so the insert is
	// committed on its own.
	assert_eq!(
		query(&mut stream, "/*!99999 BEGIN */").await.expect_err("comment-only query is empty"),
		"Query was empty"
	);
	run(&mut stream, "INSERT INTO lc_version (a) VALUES (1)").await;
	run(&mut stream, "ROLLBACK").await;
	let rows = query(&mut stream, "SELECT COUNT(*) AS n FROM lc_version").await.expect("count");
	assert_eq!(column(&rows, 0), [Some("1")]);
	shutdown.cancel();
}

async fn count(stream: &mut TcpStream, table: &str) -> String {
	let rows = query(stream, &format!("SELECT COUNT(*) AS n FROM {table}")).await.expect("count");
	column(&rows, 0)[0].expect("a count").to_owned()
}

#[tokio::test]
async fn a_comment_before_a_transaction_statement_does_not_hide_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE lc_tx (a INT PRIMARY KEY)").await;
	for form in &FORMS {
		// BEGIN and START TRANSACTION open a transaction that ROLLBACK undoes.
		for begin in ["BEGIN", "BEGIN WORK", "START TRANSACTION"] {
			run(&mut stream, &with(form, begin)).await;
			run(&mut stream, "INSERT INTO lc_tx (a) VALUES (1)").await;
			run(&mut stream, "ROLLBACK").await;
			assert_eq!(count(&mut stream, "lc_tx").await, "0", "{begin} {form:?}");
		}
		// COMMIT keeps what the transaction wrote, which a later ROLLBACK does not undo.
		run(&mut stream, "BEGIN").await;
		run(&mut stream, "INSERT INTO lc_tx (a) VALUES (1)").await;
		run(&mut stream, &with(form, "COMMIT")).await;
		run(&mut stream, "ROLLBACK").await;
		assert_eq!(count(&mut stream, "lc_tx").await, "1", "COMMIT {form:?}");
		run(&mut stream, "DELETE FROM lc_tx").await;
		// ROLLBACK undoes it.
		run(&mut stream, "BEGIN").await;
		run(&mut stream, "INSERT INTO lc_tx (a) VALUES (1)").await;
		run(&mut stream, &with(form, "ROLLBACK")).await;
		assert_eq!(count(&mut stream, "lc_tx").await, "0", "ROLLBACK {form:?}");
		// A savepoint, and the rollback to it, keep what came before it.
		run(&mut stream, "BEGIN").await;
		run(&mut stream, "INSERT INTO lc_tx (a) VALUES (1)").await;
		run(&mut stream, &with(form, "SAVEPOINT lc_sp")).await;
		run(&mut stream, "INSERT INTO lc_tx (a) VALUES (2)").await;
		run(&mut stream, &with(form, "ROLLBACK TO SAVEPOINT lc_sp")).await;
		run(&mut stream, "COMMIT").await;
		assert_eq!(count(&mut stream, "lc_tx").await, "1", "SAVEPOINT {form:?}");
		run(&mut stream, "DELETE FROM lc_tx").await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_ddl_does_not_stop_it_committing_the_transaction() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE lc_ddl (a INT PRIMARY KEY)").await;
	for (at, form) in FORMS.iter().enumerate() {
		run(&mut stream, "BEGIN").await;
		run(&mut stream, "INSERT INTO lc_ddl (a) VALUES (1)").await;
		run(&mut stream, &with(form, &format!("CREATE TABLE lc_ddl_{at} (a INT PRIMARY KEY)")))
			.await;
		run(&mut stream, "ROLLBACK").await;
		// The DDL committed the insert before it ran.
		assert_eq!(count(&mut stream, "lc_ddl").await, "1", "{form:?}");
		run(&mut stream, "DELETE FROM lc_ddl").await;
		run(&mut stream, &with(form, &format!("DROP TABLE lc_ddl_{at}"))).await;
	}
	// A statement that only names DDL in a comment or a string is not DDL.
	for sql in ["/* CREATE TABLE x (a INT) */ SELECT 1 AS n", "SELECT 'CREATE' AS n"] {
		run(&mut stream, "BEGIN").await;
		run(&mut stream, "INSERT INTO lc_ddl (a) VALUES (1)").await;
		run(&mut stream, sql).await;
		run(&mut stream, "ROLLBACK").await;
		assert_eq!(count(&mut stream, "lc_ddl").await, "0", "{sql:?}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_before_show_does_not_hide_its_columns() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for form in &FORMS {
		let rows = query(&mut stream, &with(form, "SHOW TABLES")).await.expect("show tables");
		assert_eq!(names(&rows), ["Tables_in_test"], "{form:?}");
	}
	// A `--` that no space follows is not a comment, so this is no `SHOW`.
	query(&mut stream, "--show tables").await.expect_err("a syntax error");
	shutdown.cancel();
}
