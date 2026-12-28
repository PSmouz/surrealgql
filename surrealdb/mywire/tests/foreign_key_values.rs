#![recursion_limit = "256"]

//! What a MySQL client reads and writes through a foreign key: the key is the id of the row it
//! names, whatever way the link is kept.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// A server over a datastore whose `test`/`test` database `setup` has defined, in SurrealQL.
async fn start(setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("a datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER;",
		&Session::owner(),
	))
	.await
	.expect("a root user");
	let session = Session::owner().with_ns("test").with_db("test");
	let setup = format!("DEFINE NAMESPACE test; DEFINE DATABASE test; {setup}");
	for result in ds.execute(&setup, &session, None).await.expect("a setup") {
		result.result.expect("a setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("an address");
	let addr = surrealdb_mywire::start(bind_addr, ds, ready, shutdown.clone(), None, None)
		.await
		.expect("a mywire server");
	(addr, shutdown)
}

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
	timeout(Duration::from_secs(10), async {
		let mut header = [0u8; 4];
		stream.read_exact(&mut header).await.expect("a packet header");
		let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
		let mut payload = vec![0u8; len];
		stream.read_exact(&mut payload).await.expect("a packet payload");
		payload
	})
	.await
	.expect("a packet within 10 s")
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("a packet header");
	stream.write_all(payload).await.expect("a packet payload");
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("a connection");
	let handshake = read_packet(&mut stream).await;
	let mut pos = 1;
	while handshake[pos] != 0 {
		pos += 1;
	}
	pos += 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&handshake[pos..pos + 8]);
	pos += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..20].copy_from_slice(&handshake[pos..pos + 12]);

	let scramble = compute_mysql_native_password_scramble("root", &salt);
	let mut response = Vec::new();
	let caps: u32 =
		CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_WITH_DB | CLIENT_PLUGIN_AUTH;
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root\0");
	response.push(20);
	response.extend_from_slice(&scramble);
	response.extend_from_slice(b"test/test\0");
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		write_packet(&mut stream, 3, b"root\0").await;
		let reply = read_packet(&mut stream).await;
		assert_eq!(reply[0], 0x00, "{}", String::from_utf8_lossy(&reply));
	} else {
		assert_eq!(reply[0], 0x00, "{}", String::from_utf8_lossy(&reply));
	}
	stream
}

fn lenenc(buf: &[u8], off: &mut usize) -> Vec<u8> {
	let first = buf[*off];
	let (len, width) = match first {
		0xfc => ((buf[*off + 1] as usize) | ((buf[*off + 2] as usize) << 8), 3),
		0xfd => (
			(buf[*off + 1] as usize)
				| ((buf[*off + 2] as usize) << 8)
				| ((buf[*off + 3] as usize) << 16),
			4,
		),
		_ => (first as usize, 1),
	};
	*off += width;
	let bytes = buf[*off..*off + len].to_vec();
	*off += len;
	bytes
}

fn text_row(packet: &[u8]) -> Vec<Option<String>> {
	let mut off = 0;
	let mut cells = Vec::new();
	while off < packet.len() {
		if packet[off] == 0xfb {
			off += 1;
			cells.push(None);
		} else {
			cells.push(Some(String::from_utf8_lossy(&lenenc(packet, &mut off)).into_owned()));
		}
	}
	cells
}

/// What a client sees of one statement: the text of each cell, and the error as `(code, message)`.
#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(u16, String)>,
}

fn is_eof(packet: &[u8]) -> bool {
	packet[0] == 0xfe && packet.len() < 9
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut command = vec![COM_QUERY];
	command.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &command).await;
	let first = read_packet(stream).await;
	let mut reply = Reply::default();
	if first[0] == 0xff {
		reply.error =
			Some((u16::from(first[1]) | (u16::from(first[2]) << 8), message(&first[3..])));
		return reply;
	}
	if first[0] == 0x00 {
		return reply;
	}
	for _ in 0..first[0] {
		read_packet(stream).await;
	}
	assert!(is_eof(&read_packet(stream).await));
	loop {
		let packet = read_packet(stream).await;
		if is_eof(&packet) {
			break;
		}
		reply.rows.push(text_row(&packet));
	}
	reply
}

fn message(error: &[u8]) -> String {
	// The SQL state marker `#` and its five bytes come first when the client asked for protocol
	// 4.1.
	let text = if error.first() == Some(&b'#') {
		&error[6..]
	} else {
		error
	};
	String::from_utf8_lossy(text).into_owned()
}

/// The `rows` of `sql` in the order the server answers them: a NULL is `None`.
async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let reply = query(stream, sql).await;
	assert!(reply.error.is_none(), "{sql}: {reply:?}");
	reply.rows
}

async fn run(stream: &mut TcpStream, statements: &[&str]) {
	for sql in statements {
		let reply = query(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
}

fn cells(rows: &[&[Option<&str>]]) -> Vec<Vec<Option<String>>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.map(str::to_owned)).collect()).collect()
}

#[tokio::test]
async fn a_key_is_read_and_compared_as_the_id_it_names() {
	let (addr, shutdown) = start("").await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE customer (id INT PRIMARY KEY, name VARCHAR(20))",
			"CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, reviewer_id INT, total INT, \
			 FOREIGN KEY (customer_id) REFERENCES customer (id), \
			 FOREIGN KEY (reviewer_id) REFERENCES customer (id) ON DELETE SET NULL)",
			"INSERT INTO customer (id, name) VALUES (1, 'ada'), (2, 'grace'), (3, 'edsger')",
			"INSERT INTO orders (id, customer_id, reviewer_id, total) VALUES (10, 1, 2, 5), (11, 2, NULL, 7), (12, 1, 1, 9)",
		],
	)
	.await;

	assert_eq!(
		rows(&mut stream, "SELECT id, customer_id, reviewer_id FROM orders ORDER BY id").await,
		cells(&[
			&[Some("10"), Some("1"), Some("2")],
			&[Some("11"), Some("2"), None],
			&[Some("12"), Some("1"), Some("1")],
		]),
		"a key reads as the id it names, and NULL as NULL"
	);
	assert_eq!(
		rows(&mut stream, "SELECT * FROM orders ORDER BY id").await[1],
		cells(&[&[Some("11"), Some("2"), None, Some("7")]])[0],
	);
	for (sql, expected) in [
		("SELECT id FROM orders WHERE customer_id = 1 ORDER BY id", vec!["10", "12"]),
		("SELECT id FROM orders WHERE customer_id IN (1, 2) ORDER BY id", vec!["10", "11", "12"]),
		("SELECT id FROM orders WHERE reviewer_id IS NULL", vec!["11"]),
		("SELECT id FROM orders WHERE customer_id = reviewer_id", vec!["12"]),
		("SELECT id FROM orders ORDER BY customer_id DESC, id", vec!["11", "10", "12"]),
		(
			"SELECT o.id FROM orders o JOIN customer c ON o.customer_id = c.id WHERE c.name = 'ada' ORDER BY o.id",
			vec!["10", "12"],
		),
		(
			"SELECT id FROM customer WHERE id IN (SELECT customer_id FROM orders) ORDER BY id",
			vec!["1", "2"],
		),
	] {
		let found: Vec<_> = rows(&mut stream, sql)
			.await
			.into_iter()
			.map(|row| row[0].clone().expect(sql))
			.collect();
		assert_eq!(found, expected, "{sql}");
	}
	assert_eq!(
		rows(
			&mut stream,
			"SELECT customer_id, COUNT(*), SUM(total) FROM orders GROUP BY customer_id ORDER BY customer_id"
		)
		.await,
		cells(&[&[Some("1"), Some("2"), Some("14")], &[Some("2"), Some("1"), Some("7")]]),
	);

	// A write changes the key, and the row reads it back.
	run(&mut stream, &["UPDATE orders SET customer_id = 3 WHERE id = 11"]).await;
	assert_eq!(
		rows(&mut stream, "SELECT customer_id FROM orders WHERE id = 11").await,
		cells(&[&[Some("3")]]),
	);

	// NULL in a NOT NULL key is the error of NULL in any NOT NULL column.
	run(&mut stream, &["CREATE TABLE plain (id INT PRIMARY KEY, n INT NOT NULL)"]).await;
	let plain = query(&mut stream, "INSERT INTO plain (id, n) VALUES (1, NULL)").await;
	let key = query(&mut stream, "INSERT INTO orders (id, customer_id) VALUES (13, NULL)").await;
	assert_eq!(plain.error.as_ref().map(|e| e.0), Some(1048), "{plain:?}");
	assert_eq!(key.error.as_ref().map(|e| e.0), Some(1048), "{key:?}");

	// A record id cannot change, so a key never has a new value to follow.
	let moved = query(&mut stream, "UPDATE customer SET id = 9 WHERE id = 1").await;
	assert!(moved.error.is_some(), "{moved:?}");
	assert_eq!(
		rows(&mut stream, "SELECT customer_id FROM orders WHERE id = 10").await,
		cells(&[&[Some("1")]]),
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_key_added_to_a_column_of_a_table_that_has_rows_reads_as_the_id_too() {
	let (addr, shutdown) = start("").await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE member (id INT PRIMARY KEY)",
			"CREATE TABLE note (id INT PRIMARY KEY, author INT, editor INT)",
			"INSERT INTO member (id) VALUES (1), (2)",
			"INSERT INTO note (id, author, editor) VALUES (1, 1, 2), (2, 2, NULL)",
			"ALTER TABLE note ADD FOREIGN KEY (author) REFERENCES member (id)",
			"ALTER TABLE note ADD CONSTRAINT note_editor_fkey FOREIGN KEY (editor) REFERENCES member (id) ON DELETE SET NULL",
			"INSERT INTO note (id, author, editor) VALUES (3, 1, 1)",
			"UPDATE note SET editor = 2 WHERE id = 2",
		],
	)
	.await;
	// The key MySQL would name `note_ibfk_1` is listed under that name, and the one the statement
	// named under the name it gave.
	assert_eq!(
		rows(
			&mut stream,
			"SELECT CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS \
			 WHERE TABLE_NAME = 'note' AND CONSTRAINT_TYPE = 'FOREIGN KEY' ORDER BY CONSTRAINT_NAME",
		)
		.await,
		cells(&[&[Some("note_editor_fkey")], &[Some("note_ibfk_1")]]),
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, author, editor FROM note ORDER BY id").await,
		cells(&[
			&[Some("1"), Some("1"), Some("2")],
			&[Some("2"), Some("2"), Some("2")],
			&[Some("3"), Some("1"), Some("1")],
		]),
	);
	let orphan = query(&mut stream, "INSERT INTO note (id, author) VALUES (4, 99)").await;
	assert_eq!(orphan.error.as_ref().map(|e| e.0), Some(1452), "{orphan:?}");
	// Note 2 still has member 2 for its author, and the key has no action, so the delete is
	// refused.
	let refused = query(&mut stream, "DELETE FROM member WHERE id = 2").await;
	assert_eq!(refused.error.as_ref().map(|e| e.0), Some(1451), "{refused:?}");
	// Without note 2, only the editor of note 1 names member 2, and that key sets it to NULL.
	run(&mut stream, &["DELETE FROM note WHERE id = 2", "DELETE FROM member WHERE id = 2"]).await;
	assert_eq!(
		rows(&mut stream, "SELECT id, editor FROM note ORDER BY id").await,
		cells(&[&[Some("1"), None], &[Some("3"), Some("1")]]),
	);
	shutdown.cancel();
}
