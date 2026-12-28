//! MySQL `FULLTEXT` indexes and `MATCH ... AGAINST` over the MySQL wire: the index is defined as
//! the engine holds one, a search finds the rows MySQL finds, and a definition or a search MySQL
//! refuses is refused with the number and the text MySQL gives it.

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

/// The first cell of each row of `sql`, as the rows come.
async fn firsts(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	let rows = query(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error:?}"));
	rows.rows.into_iter().map(|row| row[0].clone().unwrap_or_else(|| "NULL".to_owned())).collect()
}

/// The ids of the rows `condition` finds in `docs`, in order, or the error.
async fn found(stream: &mut TcpStream, condition: &str) -> Result<Vec<String>, (u16, String)> {
	let sql = format!("SELECT id FROM docs WHERE {condition} ORDER BY id");
	let rows = query(stream, &sql).await?;
	Ok(rows
		.rows
		.into_iter()
		.map(|row| row[0].clone().unwrap_or_else(|| "NULL".to_owned()))
		.collect())
}

async fn docs(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE docs (id INT PRIMARY KEY, title VARCHAR(100), body TEXT, n INT, \
		 FULLTEXT KEY ft_title (title), FULLTEXT KEY ft_body (body), \
		 FULLTEXT KEY ft_both (title, body))",
	)
	.await;
	run(
		stream,
		"INSERT INTO docs (id, title, body, n) VALUES \
		 (1, 'MySQL tutorial', 'how to use full-text search in mysql', 1), \
		 (2, 'Quick brown fox', 'the quick brown fox jumps over the lazy dog', 2), \
		 (3, 'Foxes', 'foxes and hounds', 3), \
		 (4, 'Numbers', 'a b cc ddd eeee', 4), \
		 (5, 'Database', 'database database database index', 5), \
		 (6, NULL, 'only a body', 6), \
		 (7, 'Only a title', NULL, 7)",
	)
	.await;
}

#[tokio::test]
async fn a_search_finds_the_rows_that_have_its_words() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	docs(&mut stream).await;
	let mut mismatches = Vec::new();
	for (condition, expected) in [
		("MATCH (body) AGAINST ('fox' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (body) AGAINST ('FOX' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (body) AGAINST ('fox >hound' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (body) AGAINST ('foxes' IN BOOLEAN MODE)", vec!["3"]),
		("MATCH (body) AGAINST ('quick fox' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (body) AGAINST ('+quick +fox' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (body) AGAINST ('+quick -lazy' IN BOOLEAN MODE)", vec![]),
		("MATCH (body) AGAINST ('+the +quick' IN BOOLEAN MODE)", vec![]),
		("MATCH (body) AGAINST ('-the quick' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (body) AGAINST ('the' IN BOOLEAN MODE)", vec![]),
		("MATCH (body) AGAINST ('cc' IN BOOLEAN MODE)", vec![]),
		("MATCH (body) AGAINST ('ddd' IN BOOLEAN MODE)", vec!["4"]),
		("MATCH (body) AGAINST ('database')", vec!["5"]),
		("MATCH (body) AGAINST ('database' IN NATURAL LANGUAGE MODE)", vec!["5"]),
		("MATCH (body) AGAINST ('+full +text' IN BOOLEAN MODE)", vec!["1"]),
		("MATCH (title, body) AGAINST ('mysql' IN BOOLEAN MODE)", vec!["1"]),
		("MATCH (body, title) AGAINST ('+fox +lazy' IN BOOLEAN MODE)", vec!["2"]),
		("MATCH (title) AGAINST ('only' IN BOOLEAN MODE)", vec!["7"]),
		("MATCH (body) AGAINST ('fox' IN BOOLEAN MODE) AND n > 1", vec!["2"]),
		("MATCH (body) AGAINST ('fox' IN BOOLEAN MODE) OR n = 4", vec!["2", "4"]),
		("MATCH (body) AGAINST ('fox' IN BOOLEAN MODE) = 0", vec!["1", "3", "4", "5", "6", "7"]),
	] {
		let got = found(&mut stream, condition).await;
		let expected: Vec<String> = expected.iter().map(|id| (*id).to_owned()).collect();
		if got.as_ref() != Ok(&expected) {
			mismatches.push(format!("{condition}: {got:?}, expected {expected:?}"));
		}
	}
	assert!(mismatches.is_empty(), "{mismatches:#?}");
	shutdown.cancel();
}

#[tokio::test]
async fn the_relevance_is_zero_for_a_row_that_does_not_match_and_positive_for_one_that_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	docs(&mut stream).await;
	let rows = query(
		&mut stream,
		"SELECT id, MATCH (body) AGAINST ('database') > 0 FROM docs ORDER BY id",
	)
	.await
	.expect("a relevance");
	let matched: Vec<_> = rows
		.rows
		.iter()
		.map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
		.filter(|(_, held)| held == "1")
		.collect();
	assert_eq!(matched, [("5".to_owned(), "1".to_owned())]);
	// Every row is kept, whatever its relevance.
	assert_eq!(rows.rows.len(), 7);
	shutdown.cancel();
}

#[tokio::test]
async fn a_search_that_mysql_refuses_is_refused_with_its_number_and_its_text() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	docs(&mut stream).await;
	for (sql, number, message) in [
		// No index covers the columns.
		(
			"SELECT id FROM docs WHERE MATCH (n) AGAINST ('x')",
			1191,
			"Can't find FULLTEXT index matching the column list",
		),
		(
			"SELECT id FROM docs WHERE MATCH (title, n) AGAINST ('x')",
			1191,
			"Can't find FULLTEXT index matching the column list",
		),
		// The search string is not a constant.
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST (title)",
			1210,
			"Incorrect arguments to AGAINST",
		),
		// A string that is not a boolean-mode search.
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('+' IN BOOLEAN MODE)",
			1064,
			"syntax error, unexpected $end",
		),
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('++fox' IN BOOLEAN MODE)",
			1064,
			"syntax error, unexpected '+'",
		),
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('+-fox' IN BOOLEAN MODE)",
			1064,
			"syntax error, unexpected '-'",
		),
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('fox)' IN BOOLEAN MODE)",
			1064,
			"syntax error, unexpected ')', expecting $end",
		),
	] {
		let (got, text) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!((got, text.as_str()), (number, message), "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_search_the_engine_cannot_express_is_refused_not_answered_differently() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	docs(&mut stream).await;
	for sql in [
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('fox' WITH QUERY EXPANSION)",
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('\"quick brown\"' IN BOOLEAN MODE)",
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('fox*' IN BOOLEAN MODE)",
		"SELECT id FROM docs WHERE NOT MATCH (body) AGAINST ('fox' IN BOOLEAN MODE)",
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('fox ~hound' IN BOOLEAN MODE)",
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('+(quick lazy) +dog' IN BOOLEAN MODE)",
	] {
		let (number, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(number, 1235, "{sql}: {message}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_fulltext_index_is_created_altered_and_dropped_as_mysql_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE d (id INT PRIMARY KEY, a TEXT, b VARCHAR(50), n INT)").await;
	run(
		&mut stream,
		"INSERT INTO d (id, a, b, n) VALUES (1, 'alpha beta', 'gamma', 1), (2, 'delta', 'alpha', 2)",
	)
	.await;
	// No index yet.
	let (number, _) = query(&mut stream, "SELECT id FROM d WHERE MATCH (a) AGAINST ('alpha')")
		.await
		.expect_err("no index");
	assert_eq!(number, 1191);

	run(&mut stream, "CREATE FULLTEXT INDEX fa ON d (a)").await;
	assert_eq!(
		firsts(&mut stream, "SELECT id FROM d WHERE MATCH (a) AGAINST ('alpha') ORDER BY id").await,
		["1"]
	);
	// An index is found by its columns in any order, and a second index may cover the same ones.
	run(&mut stream, "ALTER TABLE d ADD FULLTEXT KEY fab (a, b)").await;
	run(&mut stream, "ALTER TABLE d ADD FULLTEXT (a)").await;
	assert_eq!(
		firsts(&mut stream, "SELECT id FROM d WHERE MATCH (b, a) AGAINST ('alpha') ORDER BY id")
			.await,
		["1", "2"]
	);

	// A name in use is refused, a column that is not text is refused, an order is refused.
	assert!(
		query(&mut stream, "CREATE FULLTEXT INDEX fa ON d (b)").await.is_err(),
		"a name in use"
	);
	let (number, message) =
		query(&mut stream, "CREATE FULLTEXT INDEX fn ON d (n)").await.expect_err("not text");
	assert_eq!((number, message.as_str()), (1283, "Column 'n' cannot be part of FULLTEXT index"));
	let (number, _) =
		query(&mut stream, "ALTER TABLE d ADD FULLTEXT (a DESC)").await.expect_err("an order");
	assert_eq!(number, 1221);

	// Dropping an index of two columns removes both engine indexes it is held in.
	run(&mut stream, "DROP INDEX fab ON d").await;
	let (number, _) = query(&mut stream, "SELECT id FROM d WHERE MATCH (a, b) AGAINST ('alpha')")
		.await
		.expect_err("dropped");
	assert_eq!(number, 1191);
	run(&mut stream, "ALTER TABLE d DROP INDEX fa").await;
	assert_eq!(
		firsts(&mut stream, "SELECT id FROM d WHERE MATCH (a) AGAINST ('alpha') ORDER BY id").await,
		["1"],
		"the index added with no name is still there"
	);
	shutdown.cancel();
}
