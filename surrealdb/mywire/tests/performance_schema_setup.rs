//! An `UPDATE` of the Performance Schema setup tables over the MySQL wire. The server announces
//! `@@performance_schema` as `OFF`, and a MySQL server with the Performance Schema off has those
//! tables and no row in them: the update succeeds with no row affected, a column the table does not
//! have is refused as MySQL refuses it, and a session that may not change server-wide settings is
//! refused with the privilege error.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

/// The answer to a text query that is not a result set.
#[derive(Debug, PartialEq, Eq)]
enum Reply {
	/// An OK packet with the number of rows it reports as affected.
	Ok {
		affected_rows: u8,
	},
	/// An error packet: the number, the SQLSTATE and the message.
	Error(u16, String, String),
}

struct Client {
	stream: TcpStream,
}

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE USER reader ON ROOT PASSWORD 'reader' ROLES VIEWER; \
		 DEFINE USER dbowner ON DATABASE PASSWORD 'dbowner' ROLES OWNER;",
		&Session::owner().with_ns("test").with_db("test"),
	))
	.await
	.expect("define the users");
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

/// Connect as `user`, selecting the database `test/test` in the handshake.
async fn connect(addr: std::net::SocketAddr, user: &str, password: &str) -> Client {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let (_, greeting) = read_packet(&mut stream).await;
	let version_end = greeting.iter().position(|b| *b == 0).expect("server version");
	// The salt: 8 bytes after the connection id, 12 more after the fixed fields that follow.
	let mut at = version_end + 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&greeting[at..at + 8]);
	at += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..].copy_from_slice(&greeting[at..at + 12]);

	let mut response = Vec::new();
	let caps =
		CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_CONNECT_WITH_DB;
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(user.as_bytes());
	response.push(0);
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble(password, &salt));
	response.extend_from_slice(b"test/test\0");
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let (seq, reply) = read_packet(&mut stream).await;
	let reply = if reply[0] == 0xfe {
		write_packet(&mut stream, seq.wrapping_add(1), format!("{password}\0").as_bytes()).await;
		read_packet(&mut stream).await.1
	} else {
		reply
	};
	assert_eq!(reply[0], 0x00, "handshake refused: {}", String::from_utf8_lossy(&reply));
	Client {
		stream,
	}
}

impl Client {
	/// Run `sql` as a text query that answers no result set.
	async fn run(&mut self, sql: &str) -> Reply {
		let mut text = vec![COM_QUERY];
		text.extend_from_slice(sql.as_bytes());
		write_packet(&mut self.stream, 0, &text).await;
		let (_, first) = read_packet(&mut self.stream).await;
		match first[0] {
			0xff => Reply::Error(
				u16::from_le_bytes([first[1], first[2]]),
				String::from_utf8_lossy(&first[4..9]).into_owned(),
				String::from_utf8_lossy(&first[9..]).into_owned(),
			),
			0x00 => Reply::Ok {
				affected_rows: first[1],
			},
			other => panic!("{sql}: a result set of {other} columns"),
		}
	}
}

#[tokio::test]
async fn an_update_of_a_setup_table_succeeds_with_no_row_affected() {
	let (addr, shutdown) = start_server().await;
	let mut client = connect(addr, "root", "root").await;
	for sql in [
		"UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' \
		 WHERE NAME = 'transaction'",
		"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
		 WHERE NAME LIKE 'events_transactions%'",
		"update PERFORMANCE_SCHEMA.Setup_Consumers set enabled = 'NO'",
	] {
		assert_eq!(
			client.run(sql).await,
			Reply::Ok {
				affected_rows: 0
			},
			"{sql}"
		);
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_column_the_setup_table_does_not_have_is_refused_as_mysql_refuses_it() {
	let (addr, shutdown) = start_server().await;
	let mut client = connect(addr, "root", "root").await;
	assert_eq!(
		client.run("UPDATE performance_schema.setup_consumers SET TIMED = 'YES'").await,
		Reply::Error(
			1054,
			"42S22".to_string(),
			"Unknown column 'TIMED' in 'field list'".to_string()
		)
	);
	assert_eq!(
		client
			.run("UPDATE performance_schema.setup_instruments SET ENABLED = 'YES' WHERE nope = 1")
			.await,
		Reply::Error(
			1054,
			"42S22".to_string(),
			"Unknown column 'nope' in 'where clause'".to_string()
		)
	);
	// The refusal leaves the connection usable.
	assert_eq!(
		client.run("UPDATE performance_schema.setup_consumers SET ENABLED = 'YES'").await,
		Reply::Ok {
			affected_rows: 0
		}
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_form_whose_columns_cannot_be_read_is_not_accepted() {
	let (addr, shutdown) = start_server().await;
	let mut client = connect(addr, "root", "root").await;
	let Reply::Error(code, state, _) = client
		.run(
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' WHERE LOWER(NAME) = 'x'",
		)
		.await
	else {
		panic!("a function call in the WHERE clause is refused");
	};
	assert_eq!((code, state.as_str()), (1235, "42000"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_session_that_may_not_change_server_settings_is_refused_with_the_privilege_error() {
	let (addr, shutdown) = start_server().await;
	for (user, password) in [("reader", "reader"), ("dbowner", "dbowner")] {
		let mut client = connect(addr, user, password).await;
		let Reply::Error(code, state, message) = client
			.run(
				"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
				 WHERE NAME LIKE 'events_transactions%'",
			)
			.await
		else {
			panic!("{user} may not update the setup tables");
		};
		assert_eq!((code, state.as_str()), (1142, "42000"), "{user}");
		assert_eq!(
			message,
			format!(
				"UPDATE command denied to user '{user}'@'127.0.0.1' for table 'setup_consumers'"
			),
			"{user}"
		);
	}
	shutdown.cancel();
}
