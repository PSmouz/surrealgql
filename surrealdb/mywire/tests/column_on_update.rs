//! The `ON UPDATE CURRENT_TIMESTAMP` attribute of a column over the MySQL wire: a column that has
//! it is set to the current time by a write that changes another column of the row, keeps its value
//! when nothing changes, takes an assignment of its own, and is listed with the attribute.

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
		0xff => {
			let code = u16::from_le_bytes([first[1], first[2]]);
			return Err(format!("{code}: {}", String::from_utf8_lossy(&first[9..])));
		}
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

fn cells(rows: &Rows) -> Vec<Vec<&str>> {
	rows.rows
		.iter()
		.map(|row| row.iter().map(|cell| cell.as_deref().unwrap_or("NULL")).collect())
		.collect()
}

/// The rows of `sql`, as text.
async fn read(stream: &mut TcpStream, sql: &str) -> Vec<Vec<String>> {
	let rows = query(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
	cells(&rows).into_iter().map(|row| row.into_iter().map(str::to_owned).collect()).collect()
}

/// Whether each row of `sql` has a column that is later than 2005, in the order of the rows.
async fn bumped(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	read(stream, sql).await.into_iter().map(|row| row.join(" ")).collect()
}

async fn reset(stream: &mut TcpStream) {
	run(stream, "UPDATE ou_t SET ts = '2001-01-01 00:00:00.000000'").await;
}

#[tokio::test]
async fn a_write_sets_the_column_only_when_it_changes_the_row() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE ou_t (id INT PRIMARY KEY, a INT, b VARCHAR(10), ts DATETIME(6) NOT NULL \
		 DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6))",
	)
	.await;

	// An insert takes the default.
	run(&mut stream, "INSERT INTO ou_t (id, a, b) VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z')")
		.await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t ORDER BY id").await,
		["1 1", "2 1", "3 1"]
	);

	// An assignment of the column is its value, and a write that leaves the row as it is leaves
	// the column as it is.
	reset(&mut stream).await;
	run(&mut stream, "UPDATE ou_t SET a = a").await;
	run(&mut stream, "UPDATE ou_t SET a = 1 WHERE id = 1").await;
	assert_eq!(
		read(&mut stream, "SELECT id, ts FROM ou_t ORDER BY id").await,
		[
			["1", "2001-01-01 00:00:00.000000"],
			["2", "2001-01-01 00:00:00.000000"],
			["3", "2001-01-01 00:00:00.000000"],
		]
	);

	// A change sets it, to the rows that change only.
	run(&mut stream, "UPDATE ou_t SET a = 10 WHERE id = 1").await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t ORDER BY id").await,
		["1 1", "2 0", "3 0"]
	);

	// An assignment of the column wins over the change, and so does one that repeats the value.
	reset(&mut stream).await;
	run(&mut stream, "UPDATE ou_t SET a = 99, ts = '2002-02-02 00:00:00.000000' WHERE id = 2")
		.await;
	run(&mut stream, "UPDATE ou_t SET b = 'q', ts = ts WHERE id = 3").await;
	assert_eq!(
		read(&mut stream, "SELECT id, a, ts FROM ou_t ORDER BY id").await,
		[
			["1", "10", "2001-01-01 00:00:00.000000"],
			["2", "99", "2002-02-02 00:00:00.000000"],
			["3", "3", "2001-01-01 00:00:00.000000"],
		]
	);
	let error = query(&mut stream, "UPDATE ou_t SET ts = NULL WHERE id = 3").await.unwrap_err();
	assert!(error.starts_with("1048: "), "{error}");

	// A statement over several rows sets the column of the rows it changes.
	reset(&mut stream).await;
	run(&mut stream, "UPDATE ou_t SET a = IF(id = 2, a + 1, a)").await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t ORDER BY id").await,
		["1 0", "2 1", "3 0"]
	);
	reset(&mut stream).await;
	run(&mut stream, "UPDATE ou_t SET a = a + 1").await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t ORDER BY id").await,
		["1 1", "2 1", "3 1"]
	);

	// A duplicate key update is an update, and REPLACE writes a new row.
	reset(&mut stream).await;
	run(
		&mut stream,
		"INSERT INTO ou_t (id, a, b) VALUES (1, 12, 'x') ON DUPLICATE KEY UPDATE a = VALUES(a)",
	)
	.await;
	run(
		&mut stream,
		"INSERT INTO ou_t (id, a, b) VALUES (2, 100, 'y') ON DUPLICATE KEY UPDATE a = a",
	)
	.await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t ORDER BY id").await,
		["1 1", "2 0", "3 0"]
	);
	reset(&mut stream).await;
	run(&mut stream, "REPLACE INTO ou_t (id, a, b) VALUES (2, 102, 'y')").await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t ORDER BY id").await,
		["1 0", "2 1", "3 0"]
	);
	reset(&mut stream).await;
	run(
		&mut stream,
		"REPLACE INTO ou_t (id, a, b, ts) VALUES (3, 3, 'z', '2001-01-01 00:00:00.000000')",
	)
	.await;
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_t WHERE id = 3").await,
		["3 0"]
	);

	// A row inserted with a value for the column keeps it.
	run(
		&mut stream,
		"INSERT INTO ou_t (id, a, b, ts) VALUES (4, 4, 'w', '2003-03-03 03:03:03.333333')",
	)
	.await;
	assert_eq!(
		read(&mut stream, "SELECT ts FROM ou_t WHERE id = 4").await,
		[["2003-03-03 03:03:03.333333"]]
	);

	// A transaction that rolls back leaves the column as it was.
	run(&mut stream, "START TRANSACTION").await;
	run(&mut stream, "UPDATE ou_t SET a = 8 WHERE id = 4").await;
	assert_eq!(
		bumped(&mut stream, "SELECT a, ts > '2005-01-01' FROM ou_t WHERE id = 4").await,
		["8 1"]
	);
	run(&mut stream, "ROLLBACK").await;
	assert_eq!(
		read(&mut stream, "SELECT a, ts FROM ou_t WHERE id = 4").await,
		[["4", "2003-03-03 03:03:03.333333"]]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_prepared_update_sets_the_column_when_it_changes_the_row() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE ou_p (id INT PRIMARY KEY, a INT, ts TIMESTAMP(3) NOT NULL DEFAULT \
		 CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3))",
	)
	.await;
	run(&mut stream, "INSERT INTO ou_p (id, a) VALUES (1, 1), (2, 2)").await;
	run(&mut stream, "UPDATE ou_p SET ts = '2001-01-01 00:00:00.000'").await;

	let mut prepare = vec![COM_STMT_PREPARE];
	prepare.extend_from_slice(b"UPDATE ou_p SET a = ? WHERE id = ?");
	write_packet(&mut stream, 0, &prepare).await;
	let (_, reply) = read_packet(&mut stream).await;
	assert_eq!(reply[0], 0x00, "prepared: {}", String::from_utf8_lossy(&reply));
	let statement_id = [reply[1], reply[2], reply[3], reply[4]];
	for _ in 0..2 {
		read_packet(&mut stream).await;
	}
	read_packet(&mut stream).await;

	let execute = |a: i32, id: i32| {
		let mut packet = vec![COM_STMT_EXECUTE];
		packet.extend_from_slice(&statement_id);
		packet.push(CURSOR_TYPE_NO_CURSOR);
		packet.extend_from_slice(&1u32.to_le_bytes());
		packet.push(0x00);
		packet.push(0x01);
		packet.extend_from_slice(&[MYSQL_TYPE_LONG, 0x00, MYSQL_TYPE_LONG, 0x00]);
		packet.extend_from_slice(&a.to_le_bytes());
		packet.extend_from_slice(&id.to_le_bytes());
		packet
	};
	// The row keeps its value when the statement writes the value it holds.
	write_packet(&mut stream, 0, &execute(1, 1)).await;
	let (_, ok) = read_packet(&mut stream).await;
	assert_eq!(ok[0], 0x00, "executed: {}", String::from_utf8_lossy(&ok));
	assert_eq!(
		read(&mut stream, "SELECT id, ts FROM ou_p ORDER BY id").await,
		[["1", "2001-01-01 00:00:00.000"], ["2", "2001-01-01 00:00:00.000"]]
	);
	// And takes the time when it writes another.
	write_packet(&mut stream, 0, &execute(5, 1)).await;
	let (_, ok) = read_packet(&mut stream).await;
	assert_eq!(ok[0], 0x00, "executed: {}", String::from_utf8_lossy(&ok));
	assert_eq!(
		bumped(&mut stream, "SELECT id, ts > '2005-01-01' FROM ou_p ORDER BY id").await,
		["1 1", "2 0"]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_attribute_is_listed_with_the_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE ou_l (id INT PRIMARY KEY, \
		 a DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6), \
		 b TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE NOW(), \
		 c DATETIME(3) ON UPDATE LOCALTIME(3), \
		 d DATETIME NOT NULL ON UPDATE CURRENT_TIMESTAMP, \
		 e DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6))",
	)
	.await;
	let extra = read(
		&mut stream,
		"SELECT column_name, column_default, extra FROM information_schema.columns \
		 WHERE table_schema = DATABASE() AND table_name = 'ou_l' ORDER BY ordinal_position",
	)
	.await;
	assert_eq!(
		extra,
		[
			["id", "NULL", ""],
			["a", "CURRENT_TIMESTAMP(6)", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(6)"],
			["b", "CURRENT_TIMESTAMP", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP"],
			["c", "NULL", "on update CURRENT_TIMESTAMP(3)"],
			["d", "NULL", "on update CURRENT_TIMESTAMP"],
			["e", "CURRENT_TIMESTAMP(6)", "DEFAULT_GENERATED"],
		]
	);

	let shown = read(&mut stream, "SHOW COLUMNS FROM ou_l").await;
	let extra: Vec<(&str, &str)> =
		shown.iter().map(|row| (row[0].as_str(), row[5].as_str())).collect();
	assert_eq!(
		extra,
		[
			("id", ""),
			("a", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(6)"),
			("b", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP"),
			("c", "on update CURRENT_TIMESTAMP(3)"),
			("d", "on update CURRENT_TIMESTAMP"),
			("e", "DEFAULT_GENERATED"),
		]
	);
	let defaults: Vec<&str> = shown.iter().map(|row| row[4].as_str()).collect();
	assert_eq!(
		defaults,
		[
			"NULL",
			"CURRENT_TIMESTAMP(6)",
			"CURRENT_TIMESTAMP",
			"NULL",
			"NULL",
			"CURRENT_TIMESTAMP(6)",
		]
	);

	// MODIFY without the attribute removes it, and the columns around it are left as they are.
	run(
		&mut stream,
		"ALTER TABLE ou_l MODIFY COLUMN a DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
	)
	.await;
	run(&mut stream, "ALTER TABLE ou_l ADD COLUMN f DATETIME(2) ON UPDATE CURRENT_TIMESTAMP(2)")
		.await;
	run(&mut stream, "ALTER TABLE ou_l DROP COLUMN e").await;
	let extra = read(
		&mut stream,
		"SELECT column_name, extra FROM information_schema.columns \
		 WHERE table_schema = DATABASE() AND table_name = 'ou_l' ORDER BY column_name",
	)
	.await;
	assert_eq!(
		extra,
		[
			["a", "DEFAULT_GENERATED"],
			["b", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP"],
			["c", "on update CURRENT_TIMESTAMP(3)"],
			["d", "on update CURRENT_TIMESTAMP"],
			["f", "on update CURRENT_TIMESTAMP(2)"],
			["id", ""],
		]
	);

	// SHOW CREATE TABLE carries the definition of the column with its clause.
	let create = read(&mut stream, "SHOW CREATE TABLE ou_l").await;
	assert!(create[0][1].contains("ON UPDATE CURRENT_TIMESTAMP(2)"), "{}", create[0][1]);
	shutdown.cancel();
}

#[tokio::test]
async fn an_attribute_a_column_cannot_have_is_refused_as_mysql_refuses_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE ou_e (id INT, ts DATETIME(6) ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE ou_e (id INT, ts DATETIME ON UPDATE CURRENT_TIMESTAMP(3))",
		"CREATE TABLE ou_e (id INT, ts INT ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE ou_e (id INT, ts DATE ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE ou_e (id INT, ts DATETIME(6) ON UPDATE NOW(61))",
	] {
		let error = query(&mut stream, sql).await.unwrap_err();
		assert!(
			error.starts_with("1294: ")
				&& error.contains("Invalid ON UPDATE clause for 'ts' column"),
			"{sql}: {error}"
		);
	}
	run(&mut stream, "CREATE TABLE ou_e (id INT, ts DATETIME)").await;
	for sql in [
		"ALTER TABLE ou_e ADD COLUMN u DATETIME ON UPDATE CURRENT_TIMESTAMP(3)",
		"ALTER TABLE ou_e MODIFY COLUMN ts DATETIME(3) ON UPDATE CURRENT_TIMESTAMP",
		"ALTER TABLE ou_e CHANGE COLUMN ts ts INT ON UPDATE CURRENT_TIMESTAMP",
	] {
		let error = query(&mut stream, sql).await.unwrap_err();
		assert!(error.starts_with("1294: "), "{sql}: {error}");
	}
	for sql in [
		"CREATE TABLE ou_e (id INT, ts DATETIME ON UPDATE CURRENT_DATE)",
		"CREATE TABLE ou_e (id INT, ts DATETIME ON UPDATE 5)",
		"CREATE TABLE ou_e (id INT, ts DATETIME ON UPDATE NOW(-1))",
	] {
		let error = query(&mut stream, sql).await.unwrap_err();
		assert!(error.starts_with("1064: "), "{sql}: {error}");
	}
	shutdown.cancel();
}
