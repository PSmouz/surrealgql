//! `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX`, `CREATE VIEW`, `DROP VIEW`, `CREATE DATABASE` and
//! `DROP DATABASE` over the MySQL wire: each is answered once, a failing one is answered by an
//! error, they run under the permissions of the session, and a name that qualifies another
//! database is refused.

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

/// Starts a server on an in-memory datastore with the root user `root`/`root`, and the database
/// users of `test/test` that `setup` defines.
async fn start_test_mysql_server(setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	ds.run(surrealdb_core::kvs::QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER;",
		&Session::owner(),
	))
	.await
	.expect("Failed to define root user");
	if !setup.is_empty() {
		ds.run(surrealdb_core::kvs::QueryRequest::new(
			setup,
			&Session::owner().with_ns("test").with_db("test"),
		))
		.await
		.expect("Failed to run the setup");
	}
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr =
		"127.0.0.1:0".parse().expect("Failed to parse socket address");
	let addr = surrealdb_mywire::start(
		bind_addr,
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("Failed to start mywire server");
	(addr, shutdown)
}

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("Failed to read header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("Failed to read payload");
	payload
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("Failed to write packet header");
	stream.write_all(payload).await.expect("Failed to write packet payload");
}

/// Connects as `user` to `test/test`, announcing multi-statement and multi-result support, the
/// capabilities under which a client reads one result per statement.
async fn connect_as(addr: std::net::SocketAddr, user: &str, password: &str) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("Failed to connect to MySQL server");

	// The salt is split in two around the capability flags, charset and status flags of the
	// HandshakeV10 packet.
	let handshake = read_packet(&mut stream).await;
	assert_eq!(handshake[0], 10, "Protocol version should be 10 (HandshakeV10)");
	let mut pos = 1;
	while handshake[pos] != 0 {
		pos += 1;
	}
	pos += 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&handshake[pos..pos + 8]);
	pos += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..].copy_from_slice(&handshake[pos..pos + 12]);

	let caps: u32 = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_PLUGIN_AUTH
		| CLIENT_MULTI_STATEMENTS
		| CLIENT_MULTI_RESULTS;
	let mut resp = Vec::new();
	resp.extend_from_slice(&caps.to_le_bytes());
	resp.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	resp.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	resp.extend_from_slice(&[0u8; 23]);
	resp.extend_from_slice(user.as_bytes());
	resp.push(0);
	resp.push(20);
	resp.extend_from_slice(&compute_mysql_native_password_scramble(password, &salt));
	resp.extend_from_slice(b"test/test\0");
	resp.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &resp).await;

	let mut reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		// AuthSwitchRequest to mysql_clear_password.
		write_packet(&mut stream, 3, format!("{password}\0").as_bytes()).await;
		reply = read_packet(&mut stream).await;
	}
	assert_eq!(reply[0], OK_HEADER, "the handshake should end with an OK packet");
	stream
}

async fn connect_as_root(addr: std::net::SocketAddr) -> TcpStream {
	connect_as(addr, "root", "root").await
}

/// The status flags of an OK packet: the two length-encoded counters, then the flags.
fn ok_status_flags(payload: &[u8]) -> u16 {
	assert_eq!(payload[0], OK_HEADER, "expected an OK packet, got {payload:?}");
	let mut at = 1;
	for _ in 0..2 {
		at += match payload[at] {
			0xfc => 3,
			0xfd => 4,
			0xfe => 9,
			_ => 1,
		};
	}
	u16::from_le_bytes([payload[at], payload[at + 1]])
}

async fn send_query(stream: &mut TcpStream, sql: &str) {
	let mut query = vec![COM_QUERY];
	query.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &query).await;
}

/// What the server answers to one statement.
#[derive(Debug)]
enum Answer {
	/// An OK packet with the number of affected rows and the "more results" status flag.
	Ok {
		affected_rows: u8,
		more_results: bool,
	},
	/// An ERR packet with its message.
	Err(String),
	/// A result set, as the text of its rows.
	Rows(String),
}

async fn read_answer(stream: &mut TcpStream) -> Answer {
	let first = read_packet(stream).await;
	match first[0] {
		OK_HEADER => Answer::Ok {
			affected_rows: first[1],
			more_results: ok_status_flags(&first) & SERVER_MORE_RESULTS_EXISTS != 0,
		},
		ERR_HEADER => Answer::Err(String::from_utf8_lossy(&first[9..]).into_owned()),
		columns => {
			// The column definitions and their end.
			for _ in 0..=columns {
				read_packet(stream).await;
			}
			let mut rows = String::new();
			loop {
				let row = read_packet(stream).await;
				if row[0] == 0xfe && row.len() < 9 {
					break;
				}
				rows.push_str(&String::from_utf8_lossy(&row));
				rows.push('\n');
			}
			Answer::Rows(rows)
		}
	}
}

async fn answer_of(stream: &mut TcpStream, sql: &str) -> Answer {
	send_query(stream, sql).await;
	read_answer(stream).await
}

/// Checks that the connection is ready for the next statement: `SELECT 1` is answered by its own
/// result set and not by a packet left over from the statement before it.
async fn assert_ready_for_next_statement(stream: &mut TcpStream, after: &str) {
	send_query(stream, "SELECT 1").await;
	let next = read_packet(stream).await;
	assert_eq!(next, [1], "{after} left a second answer behind: {next:?}");
	// The column definition, its end, the row and the end of the result set.
	for _ in 0..4 {
		read_packet(stream).await;
	}
}

/// Runs `sql`, which must be answered by one OK packet that reports no affected rows and promises
/// no more results.
async fn assert_ok_once(stream: &mut TcpStream, sql: &str) {
	match answer_of(stream, sql).await {
		Answer::Ok {
			affected_rows: 0,
			more_results: false,
		} => {}
		answer @ (Answer::Ok {
			..
		}
		| Answer::Err(_)
		| Answer::Rows(_)) => {
			panic!("{sql} should be answered by one OK packet without rows, got {answer:?}")
		}
	}
	assert_ready_for_next_statement(stream, sql).await;
}

/// Runs `sql`, which must be answered by an ERR packet whose message contains `expected`, and
/// checks that the connection is then ready for the next statement.
async fn assert_refused(stream: &mut TcpStream, sql: &str, expected: &str) {
	match answer_of(stream, sql).await {
		Answer::Err(message) => {
			assert!(message.contains(expected), "{sql}: expected {expected:?} in {message:?}")
		}
		answer @ (Answer::Ok {
			..
		}
		| Answer::Rows(_)) => panic!("{sql} should be refused, got {answer:?}"),
	}
	assert_ready_for_next_statement(stream, sql).await;
}

/// The text of the rows that `sql` selects.
async fn rows_of(stream: &mut TcpStream, sql: &str) -> String {
	match answer_of(stream, sql).await {
		Answer::Rows(rows) => rows,
		answer @ (Answer::Ok {
			..
		}
		| Answer::Err(_)) => panic!("{sql} should return rows, got {answer:?}"),
	}
}

#[tokio::test]
async fn test_mywire_each_remaining_ddl_statement_is_answered_by_one_ok_packet() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;

	for sql in [
		"CREATE TABLE rd_people (id INT PRIMARY KEY, name VARCHAR(20), age INT)",
		// Two columns are two definitions, one statement.
		"ALTER TABLE rd_people ADD COLUMN email VARCHAR(50), ADD COLUMN city VARCHAR(20)",
		"ALTER TABLE rd_people DROP COLUMN city",
		"ALTER TABLE rd_people MODIFY COLUMN name VARCHAR(40)",
		"CREATE INDEX rd_people_age ON rd_people (age)",
		"CREATE UNIQUE INDEX rd_people_email ON rd_people (email)",
		"DROP INDEX rd_people_age ON rd_people",
		"CREATE VIEW rd_adults AS SELECT id, name FROM rd_people WHERE age >= 18",
		"DROP VIEW rd_adults",
		"CREATE DATABASE rd_extra",
		"DROP DATABASE rd_extra",
	] {
		assert_ok_once(&mut stream, sql).await;
	}

	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_remaining_ddl_statements_of_a_batch_each_get_their_own_answer() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok_once(&mut stream, "CREATE TABLE rd_batch (id INT PRIMARY KEY, age INT)").await;

	send_query(
		&mut stream,
		"ALTER TABLE rd_batch ADD COLUMN a INT, ADD COLUMN b INT; \
		 CREATE INDEX rd_batch_age ON rd_batch (age); \
		 CREATE VIEW rd_batch_v AS SELECT id FROM rd_batch",
	)
	.await;
	for position in 0..3 {
		let Answer::Ok {
			more_results,
			..
		} = read_answer(&mut stream).await
		else {
			panic!("statement {position} of the batch should be answered by an OK packet");
		};
		assert_eq!(more_results, position < 2, "more results after statement {position}");
	}
	assert_ready_for_next_statement(&mut stream, "the batch").await;

	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_remaining_ddl_statements_that_fail_are_answered_by_an_error() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok_once(&mut stream, "CREATE TABLE rd_err (id INT PRIMARY KEY, name VARCHAR(20))").await;
	assert_ok_once(&mut stream, "CREATE INDEX rd_err_name ON rd_err (name)").await;
	assert_ok_once(&mut stream, "CREATE VIEW rd_err_view AS SELECT id FROM rd_err").await;

	for (sql, expected) in [
		("ALTER TABLE rd_nosuch ADD COLUMN a INT", "'rd_nosuch' does not exist"),
		("CREATE INDEX rd_i ON rd_nosuch (a)", "'rd_nosuch' does not exist"),
		("CREATE INDEX rd_err_name ON rd_err (name)", "already exists"),
		("DROP INDEX rd_nosuch ON rd_err", "does not exist"),
		("ALTER TABLE rd_err ADD COLUMN name INT", "'name' already exists"),
		("ALTER TABLE rd_err DROP COLUMN rd_nosuch", "'rd_nosuch' does not exist"),
		("CREATE VIEW rd_err_view AS SELECT id FROM rd_err", "already exists"),
		("DROP VIEW rd_nosuch", "'rd_nosuch' does not exist"),
		("ALTER TABLE rd_err RENAME TO rd_renamed", "cannot rename table"),
	] {
		assert_refused(&mut stream, sql, expected).await;
	}
	assert_ok_once(&mut stream, "CREATE VIEW rd_grouped AS SELECT name FROM rd_err GROUP BY name")
		.await;

	// Nothing of the refused statements is left behind: a statement that failed halfway through
	// its definitions would have left a column or the renamed table.
	assert_refused(
		&mut stream,
		"ALTER TABLE rd_err ADD COLUMN z INT, ADD COLUMN name INT",
		"already exists",
	)
	.await;
	assert_ok_once(&mut stream, "ALTER TABLE rd_err ADD COLUMN z INT").await;

	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_remaining_ddl_statements_run_under_the_permissions_of_the_session() {
	let (addr, shutdown) = start_test_mysql_server(
		"DEFINE USER rd_viewer ON DATABASE PASSWORD 'rd_pw' ROLES VIEWER; \
		 DEFINE USER rd_owner ON DATABASE PASSWORD 'rd_pw' ROLES OWNER;",
	)
	.await;
	let mut root = connect_as_root(addr).await;
	assert_ok_once(&mut root, "CREATE TABLE rd_perm (id INT PRIMARY KEY, name VARCHAR(20))").await;
	assert_ok_once(&mut root, "CREATE INDEX rd_perm_name ON rd_perm (name)").await;
	assert_ok_once(&mut root, "CREATE VIEW rd_perm_view AS SELECT id FROM rd_perm").await;

	// A read-only user changes nothing.
	let mut viewer = connect_as(addr, "rd_viewer", "rd_pw").await;
	for sql in [
		"ALTER TABLE rd_perm ADD COLUMN extra INT",
		"ALTER TABLE rd_perm DROP COLUMN name",
		"CREATE INDEX rd_perm_id ON rd_perm (id)",
		"DROP INDEX rd_perm_name ON rd_perm",
		"CREATE VIEW rd_perm_view2 AS SELECT id FROM rd_perm",
		"DROP VIEW rd_perm_view",
		"CREATE DATABASE rd_perm_db",
		"DROP DATABASE test",
	] {
		assert_refused(&mut viewer, sql, "Not enough permissions").await;
	}
	let columns = rows_of(&mut root, "SHOW COLUMNS FROM rd_perm").await;
	assert!(!columns.contains("extra"), "the viewer added a column: {columns}");
	assert!(columns.contains("name"), "the viewer dropped a column: {columns}");
	assert_ok_once(&mut root, "DROP INDEX rd_perm_name ON rd_perm").await;
	assert_ok_once(&mut root, "DROP VIEW rd_perm_view").await;

	// The owner of one database defines in it, but does not define or remove databases, which
	// are the namespace's.
	let mut owner = connect_as(addr, "rd_owner", "rd_pw").await;
	assert_ok_once(&mut owner, "ALTER TABLE rd_perm ADD COLUMN extra INT").await;
	assert_ok_once(&mut owner, "CREATE INDEX rd_perm_extra ON rd_perm (extra)").await;
	assert_refused(&mut owner, "CREATE DATABASE rd_perm_db", "Not enough permissions").await;
	assert_refused(&mut owner, "DROP DATABASE test", "Not enough permissions").await;
	// The database is still there.
	assert_ok_once(&mut root, "ALTER TABLE rd_perm ADD COLUMN another INT").await;

	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_remaining_ddl_statements_refuse_a_name_of_another_database() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok_once(&mut stream, "CREATE TABLE rd_cross (id INT PRIMARY KEY, name VARCHAR(20))")
		.await;
	assert_ok_once(&mut stream, "CREATE INDEX rd_cross_name ON rd_cross (name)").await;
	assert_ok_once(&mut stream, "CREATE VIEW rd_cross_view AS SELECT id FROM rd_cross").await;

	for sql in [
		"ALTER TABLE rd_other.rd_cross ADD COLUMN extra INT",
		"CREATE INDEX rd_cross_id ON rd_other.rd_cross (id)",
		"DROP INDEX rd_cross_name ON rd_other.rd_cross",
		"CREATE VIEW rd_other.rd_cross_view2 AS SELECT id FROM rd_cross",
		"CREATE VIEW rd_cross_view2 AS SELECT id FROM rd_other.rd_cross",
		"DROP VIEW rd_other.rd_cross_view",
		"DROP VIEW rd_cross_view, rd_other.rd_cross_view",
		"ALTER TABLE a.b.rd_cross ADD COLUMN extra INT",
	] {
		match answer_of(&mut stream, sql).await {
			Answer::Err(_) => {}
			answer @ (Answer::Ok {
				..
			}
			| Answer::Rows(_)) => panic!("{sql} should be refused, got {answer:?}"),
		}
		assert_ready_for_next_statement(&mut stream, sql).await;
	}
	// The statements that were refused ran against nothing: the index and the view are still
	// there, and the column was not added.
	let columns = rows_of(&mut stream, "SHOW COLUMNS FROM rd_cross").await;
	assert!(!columns.contains("extra"), "a refused ALTER TABLE added a column: {columns}");
	assert_refused(&mut stream, "CREATE INDEX rd_cross_name ON rd_cross (name)", "already exists")
		.await;
	assert_refused(
		&mut stream,
		"CREATE VIEW rd_cross_view AS SELECT id FROM rd_cross",
		"already exists",
	)
	.await;

	// A name qualified by the database of the connection is that database's.
	assert_ok_once(&mut stream, "ALTER TABLE test.rd_cross ADD COLUMN extra INT").await;
	assert_ok_once(&mut stream, "CREATE INDEX rd_cross_extra ON test.rd_cross (extra)").await;
	assert_ok_once(&mut stream, "DROP INDEX rd_cross_extra ON test.rd_cross").await;
	assert_ok_once(&mut stream, "DROP VIEW test.rd_cross_view").await;

	shutdown.cancel();
}

/// The sequence number and the payload of the next packet the server sends.
async fn read_packet_with_seq(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("Failed to read header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("Failed to read payload");
	(header[3], payload)
}

/// The error number and the message of the ERR packet that answers `sql`.
async fn error_of(stream: &mut TcpStream, sql: &str) -> (u16, String) {
	send_query(stream, sql).await;
	let (_, packet) = read_packet_with_seq(stream).await;
	assert_eq!(packet[0], ERR_HEADER, "{sql} should be refused");
	let code = u16::from_le_bytes([packet[1], packet[2]]);
	(code, String::from_utf8_lossy(&packet[9..]).into_owned())
}

#[tokio::test]
async fn test_mywire_a_batch_runs_up_to_the_statement_it_refuses_as_mysql_does() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok_once(&mut stream, "CREATE TABLE rd_batch (id INT PRIMARY KEY)").await;

	// The statements answer in turn: the one before the refused statement runs and is answered
	// by an OK packet that says more results follow (sequence 1), and the error answers with the
	// next sequence number and ends the batch.
	send_query(
		&mut stream,
		"INSERT INTO rd_batch (id) VALUES (1); ALTER TABLE rd_other.rd_batch ADD COLUMN extra INT",
	)
	.await;
	let (seq, packet) = read_packet_with_seq(&mut stream).await;
	assert_eq!(packet[0], OK_HEADER, "the statement before the refused one should run");
	assert_ne!(ok_status_flags(&packet) & SERVER_MORE_RESULTS_EXISTS, 0);
	assert_eq!(seq, 1);
	let (seq, packet) = read_packet_with_seq(&mut stream).await;
	assert_eq!(packet[0], ERR_HEADER, "the refused statement should end the batch");
	assert_eq!(seq, 2);
	assert_ready_for_next_statement(&mut stream, "the refused batch").await;
	assert_eq!(rows_of(&mut stream, "SELECT id FROM rd_batch").await.lines().count(), 1);

	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_view_statements_refuse_a_base_table_as_mysql_does() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok_once(&mut stream, "CREATE TABLE rd_base (id INT PRIMARY KEY, name VARCHAR(20))")
		.await;
	match answer_of(&mut stream, "INSERT INTO rd_base (id, name) VALUES (1, 'a')").await {
		Answer::Ok {
			affected_rows: 1,
			..
		} => {}
		answer @ (Answer::Ok {
			..
		}
		| Answer::Err(_)
		| Answer::Rows(_)) => panic!("the INSERT should add one row, got {answer:?}"),
	}
	assert_ready_for_next_statement(&mut stream, "the INSERT").await;
	assert_ok_once(&mut stream, "CREATE VIEW rd_base_view AS SELECT id FROM rd_base").await;

	// ER_WRONG_OBJECT, and the table keeps its rows.
	for sql in [
		"DROP VIEW rd_base",
		"CREATE OR REPLACE VIEW rd_base AS SELECT id FROM rd_base_view",
		"DROP VIEW rd_base_view, rd_base",
	] {
		let (code, message) = error_of(&mut stream, sql).await;
		assert_eq!(code, 1347, "{sql}: {message}");
		assert!(message.ends_with("rd_base' is not VIEW"), "{sql}: {message}");
		assert_ready_for_next_statement(&mut stream, sql).await;
		assert_eq!(
			rows_of(&mut stream, "SELECT id, name FROM rd_base").await.matches('a').count(),
			1
		);
		assert_eq!(
			rows_of(&mut stream, "SELECT id FROM rd_base_view").await.lines().count(),
			1,
			"{sql} dropped the view that came before the base table in its list"
		);
	}

	// With IF EXISTS a base table is skipped and the views of the list are dropped.
	assert_ok_once(&mut stream, "DROP VIEW IF EXISTS rd_base_view, rd_base").await;
	assert_eq!(rows_of(&mut stream, "SELECT id FROM rd_base").await.lines().count(), 1);
	assert_refused(&mut stream, "SELECT id FROM rd_base_view", "does not exist").await;

	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_a_created_database_can_be_used_and_its_tables_altered() {
	let (addr, shutdown) = start_test_mysql_server("").await;
	let mut stream = connect_as_root(addr).await;

	assert_ok_once(&mut stream, "CREATE DATABASE rd_second").await;
	assert_ok_once(&mut stream, "USE rd_second").await;
	assert_ok_once(&mut stream, "CREATE TABLE rd_second_t (id INT PRIMARY KEY)").await;
	assert_ok_once(&mut stream, "ALTER TABLE rd_second_t ADD COLUMN c INT").await;
	assert_ok_once(&mut stream, "ALTER TABLE rd_second.rd_second_t ADD COLUMN d INT").await;
	// The table of the other database is not there.
	assert_refused(&mut stream, "ALTER TABLE rd_first_t ADD COLUMN c INT", "does not exist").await;
	assert_refused(&mut stream, "ALTER TABLE test.rd_second_t ADD COLUMN c INT", "cross-database")
		.await;

	assert_ok_once(&mut stream, "USE test").await;
	assert_refused(&mut stream, "ALTER TABLE rd_second_t ADD COLUMN e INT", "does not exist").await;
	assert_ok_once(&mut stream, "DROP DATABASE rd_second").await;

	shutdown.cancel();
}
