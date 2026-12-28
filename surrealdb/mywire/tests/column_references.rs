//! A column's own `REFERENCES` clause over the MySQL wire: MySQL reads it and keeps nothing, so the
//! table is created, the column has no foreign key, and a row may name a parent that does not
//! exist.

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

/// A result set: the text of each cell.
#[derive(Debug, PartialEq)]
struct Rows {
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

/// Run `sql` as a text query and return its rows, or the error's number and text.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Rows, (u16, String)> {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => {
			let number = u16::from_le_bytes([first[1], first[2]]);
			return Err((number, String::from_utf8_lossy(&first[9..]).into_owned()));
		}
		0x00 => {
			return Ok(Rows {
				rows: Vec::new(),
			});
		}
		_ => {}
	}
	for _ in 0..first[0] {
		read_packet(stream).await;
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
		rows,
	})
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query(stream, sql).await {
		panic!("{sql}: {error:?}");
	}
}

#[tokio::test]
async fn a_references_clause_of_a_column_is_read_and_ignored() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE ref_parent (id INT PRIMARY KEY)").await;
	run(
		&mut stream,
		"CREATE TABLE ref_child (id INT PRIMARY KEY, \
		 parent_id INT NOT NULL REFERENCES ref_parent(id) MATCH FULL ON DELETE CASCADE \
		 ON UPDATE SET NULL, \
		 other INT REFERENCES nowhere, \
		 third INT REFERENCES other_schema.nowhere (id, k) ON UPDATE NO ACTION ON DELETE SET DEFAULT)",
	)
	.await;
	// The parent does not exist, and nothing refuses the row.
	run(&mut stream, "INSERT INTO ref_child (id, parent_id, other, third) VALUES (1, 99, 7, 8)")
		.await;
	let rows = query(&mut stream, "SELECT id, parent_id, other, third FROM ref_child")
		.await
		.expect("select");
	let row: Vec<_> = rows.rows[0].iter().map(|cell| cell.as_deref()).collect();
	assert_eq!(row, [Some("1"), Some("99"), Some("7"), Some("8")]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_references_clause_that_mysql_refuses_is_a_syntax_error() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE ref_a (a INT REFERENCES p(id) NOT NULL)",
		"CREATE TABLE ref_b (a INT REFERENCES p(id) ON DELETE CASCADE ON DELETE RESTRICT)",
		"CREATE TABLE ref_c (a INT REFERENCES p(id) ON DELETE EXPLODE)",
		"CREATE TABLE ref_d (a INT REFERENCES p MATCH SOMETIMES)",
	] {
		let (number, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(number, 1064, "{sql}: {message}");
	}
	shutdown.cancel();
}
