//! The columns of a `SELECT` over the MySQL wire: each one answers under the name it has and
//! holds its own value, however its select list repeats or omits names, and an alias answers in
//! the letter case it was written in.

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

/// A statement, the names of the columns it answers and the rows it answers.
type Case<'a> = (&'a str, &'a [&'a str], Vec<Vec<Cell>>);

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
	connect_with(addr, 0).await
}

/// A connection whose client capabilities are the ones a plain client has and `extra`.
async fn connect_with(addr: std::net::SocketAddr, extra: u32) -> TcpStream {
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
	let caps = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_PLUGIN_AUTH
		| extra;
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

async fn seed(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE okey_a (id INT, k INT, v VARCHAR(10), n INT)",
		"INSERT INTO okey_a (id, k, v, n) VALUES (1, 1, 'x', 10), (2, 2, NULL, 20), (3, 3, 'z', NULL)",
		"CREATE TABLE okey_b (id INT, k INT, w INT)",
		"INSERT INTO okey_b (id, k, w) VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)",
	] {
		run(stream, sql).await;
	}
}

fn cells(rows: &[&[Option<&str>]]) -> Vec<Vec<Cell>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.map(str::to_string)).collect()).collect()
}

fn names(rows: &Rows) -> Vec<&str> {
	rows.columns.iter().map(String::as_str).collect()
}

/// Prepare and execute `sql` with no parameters, and return the binary rows of its result set.
async fn prepared(stream: &mut TcpStream, sql: &str) -> (Vec<String>, Vec<Vec<u8>>) {
	let statement_id = prepare(stream, sql).await;
	execute(stream, sql, statement_id).await
}

/// Prepare `sql` and return the id of the statement.
async fn prepare(stream: &mut TcpStream, sql: &str) -> u32 {
	let mut prepare = vec![COM_STMT_PREPARE];
	prepare.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &prepare).await;
	let (_, reply) = read_packet(stream).await;
	assert_ne!(reply[0], 0xff, "{sql}: {}", String::from_utf8_lossy(&reply));
	let statement_id = u32::from_le_bytes(reply[1..5].try_into().expect("statement id"));
	let described = u16::from_le_bytes(reply[5..7].try_into().expect("column count"));
	// The column definitions, and the EOF that ends them unless the client deprecates it.
	for _ in 0..described {
		read_packet(stream).await;
	}
	if described > 0 {
		read_packet(stream).await;
	}
	statement_id
}

/// Execute the prepared statement `statement_id`, which `sql` was prepared as, with no parameters,
/// and return the column names and the binary rows of its result set.
async fn execute(
	stream: &mut TcpStream,
	sql: &str,
	statement_id: u32,
) -> (Vec<String>, Vec<Vec<u8>>) {
	let mut execute = vec![COM_STMT_EXECUTE];
	execute.extend_from_slice(&statement_id.to_le_bytes());
	execute.push(CURSOR_TYPE_NO_CURSOR);
	execute.extend_from_slice(&1u32.to_le_bytes());
	write_packet(stream, 0, &execute).await;
	let (_, count) = read_packet(stream).await;
	assert!(count[0] != 0xff && count[0] != 0x00, "{sql} answers a result set: {count:?}");
	let mut columns = Vec::new();
	for _ in 0..count[0] {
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
		rows.push(packet);
	}
	(columns, rows)
}

#[tokio::test]
async fn a_join_selecting_a_column_two_tables_share_answers_each_tables_value() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(
		&mut stream,
		"SELECT a.k, b.k, b.w FROM okey_a a JOIN okey_b b ON a.k = b.k ORDER BY b.w",
	)
	.await
	.expect("inner join");
	assert_eq!(names(&rows), ["k", "k", "w"]);
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("1"), Some("1"), Some("100")],
			&[Some("1"), Some("1"), Some("200")],
			&[Some("2"), Some("2"), Some("300")],
		])
	);

	// The side of an outer join that has no row is NULL, and the other side keeps its value.
	let rows = query(
		&mut stream,
		"SELECT a.k, b.k, a.v FROM okey_a a LEFT JOIN okey_b b ON a.k = b.k ORDER BY a.k, b.w",
	)
	.await
	.expect("outer join");
	assert_eq!(names(&rows), ["k", "k", "v"]);
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("1"), Some("1"), Some("x")],
			&[Some("1"), Some("1"), Some("x")],
			&[Some("2"), Some("2"), None],
			&[Some("3"), None, Some("z")],
		])
	);

	let rows = query(
		&mut stream,
		"SELECT a.id, b.id, a.k, b.k FROM okey_a a JOIN okey_b b ON a.k = b.k ORDER BY b.id",
	)
	.await
	.expect("record ids");
	assert_eq!(names(&rows), ["id", "id", "k", "k"]);
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("1"), Some("1"), Some("1"), Some("1")],
			&[Some("1"), Some("2"), Some("1"), Some("1")],
			&[Some("2"), Some("3"), Some("2"), Some("2")],
		])
	);
	shutdown.cancel();
}

/// `SELECT *` over a join lists the tables in the order of the statement, the columns a `USING` or
/// `NATURAL` join merges once ahead of the rest, as MySQL does; `tbl.*` lists the one table.
#[tokio::test]
async fn star_over_a_join_lists_the_columns_in_the_order_mysql_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE star_a (id INT, k INT, x INT)",
		"INSERT INTO star_a (id, k, x) VALUES (1, 1, 10), (2, 2, 20)",
		"CREATE TABLE star_b (id INT, k INT, y INT)",
		"INSERT INTO star_b (id, k, y) VALUES (2, 2, 200), (3, 3, 300)",
	] {
		run(&mut stream, sql).await;
	}

	let cases: [Case; 8] = [
		(
			"SELECT * FROM star_a RIGHT JOIN star_b ON star_a.id = star_b.id ORDER BY star_b.id",
			&["id", "k", "x", "id", "k", "y"],
			cells(&[
				&[Some("2"), Some("2"), Some("20"), Some("2"), Some("2"), Some("200")],
				&[None, None, None, Some("3"), Some("3"), Some("300")],
			]),
		),
		(
			"SELECT * FROM star_a JOIN star_b USING (id)",
			&["id", "k", "x", "k", "y"],
			cells(&[&[Some("2"), Some("2"), Some("20"), Some("2"), Some("200")]]),
		),
		(
			"SELECT * FROM star_a LEFT JOIN star_b USING (id) ORDER BY id",
			&["id", "k", "x", "k", "y"],
			cells(&[
				&[Some("1"), Some("1"), Some("10"), None, None],
				&[Some("2"), Some("2"), Some("20"), Some("2"), Some("200")],
			]),
		),
		// The right table of a RIGHT JOIN ... USING comes before the left one.
		(
			"SELECT * FROM star_a RIGHT JOIN star_b USING (id) ORDER BY id",
			&["id", "k", "y", "k", "x"],
			cells(&[
				&[Some("2"), Some("2"), Some("200"), Some("2"), Some("20")],
				&[Some("3"), Some("3"), Some("300"), None, None],
			]),
		),
		(
			"SELECT * FROM star_a NATURAL JOIN star_b",
			&["id", "k", "x", "y"],
			cells(&[&[Some("2"), Some("2"), Some("20"), Some("200")]]),
		),
		("SELECT COUNT(*) FROM star_a NATURAL JOIN star_b", &["COUNT(*)"], cells(&[&[Some("1")]])),
		(
			"SELECT star_a.* FROM star_a JOIN star_b USING (id)",
			&["id", "k", "x"],
			cells(&[&[Some("2"), Some("2"), Some("20")]]),
		),
		(
			"SELECT star_b.*, star_a.x FROM star_a LEFT JOIN star_b USING (id) ORDER BY star_a.id",
			&["id", "k", "y", "x"],
			cells(&[
				&[None, None, None, Some("10")],
				&[Some("2"), Some("2"), Some("200"), Some("20")],
			]),
		),
	];
	for (sql, columns, rows) in cases {
		let answer = query(&mut stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
		assert_eq!(names(&answer), columns, "{sql}");
		assert_eq!(answer.rows, rows, "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_derived_table_names_an_expression_by_the_text_it_was_written_as() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE nm_t (id INT, a INT, b INT)",
		"INSERT INTO nm_t (id, a, b) VALUES (1, 10, 20), (2, 11, 21)",
	] {
		run(&mut stream, sql).await;
	}

	let eleven_twelve = || cells(&[&[Some("11")], &[Some("12")]]);
	let cases: [Case; 7] = [
		(
			"SELECT s.`a + 1` FROM (SELECT a + 1 FROM nm_t) s ORDER BY 1",
			&["a + 1"],
			eleven_twelve(),
		),
		("SELECT `a + 1` FROM (SELECT a + 1 FROM nm_t) s ORDER BY 1", &["a + 1"], eleven_twelve()),
		("SELECT s.`a+1` FROM (SELECT a+1 FROM nm_t) s ORDER BY 1", &["a+1"], eleven_twelve()),
		("SELECT * FROM (SELECT a + 1 FROM nm_t) s ORDER BY 1", &["a + 1"], eleven_twelve()),
		(
			"SELECT * FROM (SELECT a + 1, b FROM nm_t) s ORDER BY b",
			&["a + 1", "b"],
			cells(&[&[Some("11"), Some("20")], &[Some("12"), Some("21")]]),
		),
		(
			"WITH c AS (SELECT a + 1 FROM nm_t) SELECT c.`a + 1` FROM c ORDER BY 1",
			&["a + 1"],
			eleven_twelve(),
		),
		(
			"SELECT s.`count(*)` FROM (SELECT count(*) FROM nm_t) s",
			&["count(*)"],
			cells(&[&[Some("2")]]),
		),
	];
	for (sql, columns, rows) in cases {
		let answer = query(&mut stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
		assert_eq!(names(&answer), columns, "{sql}");
		assert_eq!(answer.rows, rows, "{sql}");
	}

	// The name is the text as written, so the same expression spelled otherwise is another name,
	// and the column the expression reads is not one of the derived table.
	for (sql, column) in [
		("SELECT s.`a + 1` FROM (SELECT a+1 FROM nm_t) s", "s.a + 1"),
		("SELECT s.a FROM (SELECT a + 1 FROM nm_t) s", "s.a"),
	] {
		let error = query(&mut stream, sql).await.expect_err(sql);
		assert!(
			error.contains(&format!("Unknown column '{column}' in 'field list'")),
			"{sql}: {error}"
		);
	}
	shutdown.cancel();
}

#[tokio::test]
async fn foreign_key_checks_reads_as_the_session_set_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	let read = async |stream: &mut TcpStream| {
		let mut answers = Vec::new();
		for sql in [
			"SELECT @@foreign_key_checks",
			"SELECT @@session.foreign_key_checks, @@local.foreign_key_checks",
			"SELECT @@global.foreign_key_checks",
			"SHOW VARIABLES LIKE 'foreign_key_checks'",
			"SHOW GLOBAL VARIABLES LIKE 'foreign_key_checks'",
		] {
			let answer = query(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
			answers.push(answer.rows.into_iter().flatten().flatten().collect::<Vec<_>>());
		}
		answers
	};
	let strings = |values: &[&[&str]]| -> Vec<Vec<String>> {
		values.iter().map(|row| row.iter().map(|cell| cell.to_string()).collect()).collect()
	};

	// A session starts with the checks on, and the global value stays on whatever the session does.
	assert_eq!(
		read(&mut stream).await,
		strings(&[
			&["1"],
			&["1", "1"],
			&["1"],
			&["foreign_key_checks", "ON"],
			&["foreign_key_checks", "ON"]
		])
	);
	run(&mut stream, "SET foreign_key_checks = 0").await;
	assert_eq!(
		read(&mut stream).await,
		strings(&[
			&["0"],
			&["0", "0"],
			&["1"],
			&["foreign_key_checks", "OFF"],
			&["foreign_key_checks", "ON"]
		])
	);
	run(&mut stream, "SET SESSION foreign_key_checks = ON").await;
	assert_eq!(
		read(&mut stream).await,
		strings(&[
			&["1"],
			&["1", "1"],
			&["1"],
			&["foreign_key_checks", "ON"],
			&["foreign_key_checks", "ON"]
		])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn foreign_key_checks_is_read_at_each_execution_and_restored_by_a_reset() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	let integer = |value: i64| {
		let mut row = vec![0x00, 0x00];
		row.extend_from_slice(&value.to_le_bytes());
		row
	};

	// A statement prepared with the checks on answers the setting of the session when it runs.
	let sql = "SELECT @@foreign_key_checks";
	let statement = prepare(&mut stream, sql).await;
	assert_eq!(execute(&mut stream, sql, statement).await.1, vec![integer(1)]);
	run(&mut stream, "SET foreign_key_checks = 0").await;
	assert_eq!(execute(&mut stream, sql, statement).await.1, vec![integer(0)]);
	assert_eq!(prepared(&mut stream, sql).await.1, vec![integer(0)]);

	// A reset of the connection restores the default.
	write_packet(&mut stream, 0, &[COM_RESET_CONNECTION]).await;
	let (_, reply) = read_packet(&mut stream).await;
	assert_eq!(reply[0], 0x00, "the reset is answered with OK: {reply:?}");
	let answer = query(&mut stream, sql).await.expect(sql);
	assert_eq!(answer.rows, cells(&[&[Some("1")]]));
	shutdown.cancel();
}

#[tokio::test]
async fn a_qualified_or_quoted_expression_of_a_derived_table_is_named_by_its_text() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE qn_t (id INT, a INT, b INT)",
		"INSERT INTO qn_t (id, a, b) VALUES (1, 10, 20)",
	] {
		run(&mut stream, sql).await;
	}
	let cases: [Case; 3] = [
		(
			"SELECT * FROM (SELECT t.a + 1, `b` * 2 FROM qn_t t) s",
			&["t.a + 1", "`b` * 2"],
			cells(&[&[Some("11"), Some("40")]]),
		),
		(
			"SELECT s.`t.a + 1`, s.```b`` * 2` FROM (SELECT t.a + 1, `b` * 2 FROM qn_t t) s",
			&["t.a + 1", "`b` * 2"],
			cells(&[&[Some("11"), Some("40")]]),
		),
		("SELECT s.id FROM (SELECT t.id, t.a + 1 FROM qn_t t) s", &["id"], cells(&[&[Some("1")]])),
	];
	for (sql, columns, rows) in cases {
		let answer = query(&mut stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
		assert_eq!(names(&answer), columns, "{sql}");
		assert_eq!(answer.rows, rows, "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn columns_that_repeat_a_name_answer_their_own_values() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(&mut stream, "SELECT k AS n, v AS n FROM okey_a ORDER BY k")
		.await
		.expect("one alias twice");
	assert_eq!(names(&rows), ["n", "n"]);
	assert_eq!(
		rows.rows,
		cells(&[&[Some("1"), Some("x")], &[Some("2"), None], &[Some("3"), Some("z")]])
	);

	let rows = query(&mut stream, "SELECT k, k, v FROM okey_a ORDER BY k DESC LIMIT 2")
		.await
		.expect("one column twice");
	assert_eq!(names(&rows), ["k", "k", "v"]);
	assert_eq!(
		rows.rows,
		cells(&[&[Some("3"), Some("3"), Some("z")], &[Some("2"), Some("2"), None]])
	);

	let rows = query(&mut stream, "SELECT 1 AS a, 2 AS a, 'c' AS a").await.expect("literals");
	assert_eq!(names(&rows), ["a", "a", "a"]);
	assert_eq!(rows.rows, cells(&[&[Some("1"), Some("2"), Some("c")]]));
	shutdown.cancel();
}

#[tokio::test]
async fn an_alias_answers_in_the_letter_case_it_was_written_in() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(&mut stream, "SELECT 1 AS `ABC`, 2 AS abc, 3 AS Foo_Bar, 4 AS `Mixed`")
		.await
		.expect("aliases of literals");
	assert_eq!(names(&rows), ["ABC", "abc", "Foo_Bar", "Mixed"]);
	assert_eq!(rows.rows, cells(&[&[Some("1"), Some("2"), Some("3"), Some("4")]]));

	// An alias is found whatever its case where the statement names it again, and the answer
	// keeps the spelling of the select list.
	let rows = query(
		&mut stream,
		"SELECT k AS `Kk`, COUNT(*) AS `Cnt`, MAX(n) AS Top FROM okey_a GROUP BY k ORDER BY KK DESC",
	)
	.await
	.expect("aliases of columns and aggregates");
	assert_eq!(names(&rows), ["Kk", "Cnt", "Top"]);
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("3"), Some("1"), None],
			&[Some("2"), Some("1"), Some("20")],
			&[Some("1"), Some("1"), Some("10")],
		])
	);

	// The columns of a UNION are named by its first query.
	let rows = query(
		&mut stream,
		"SELECT k AS `First` FROM okey_a WHERE k = 1 UNION SELECT 2 AS `Second`",
	)
	.await
	.expect("union");
	assert_eq!(names(&rows), ["First"]);

	// A column read through a derived table is named as it is written outside it.
	let rows = query(
		&mut stream,
		"SELECT x.`Kk`, x.Cnt FROM (SELECT k AS `Kk`, 1 AS Cnt FROM okey_a WHERE k = 2) x",
	)
	.await
	.expect("derived table");
	assert_eq!(names(&rows), ["Kk", "Cnt"]);
	assert_eq!(rows.rows, cells(&[&[Some("2"), Some("1")]]));

	// A prepared statement answers its columns under the same names.
	let (columns, _) = prepared(&mut stream, "SELECT 1 AS `Abc`, 2 AS DEF").await;
	assert_eq!(columns, ["Abc", "DEF"]);
	shutdown.cancel();
}

#[tokio::test]
async fn columns_without_a_name_answer_in_the_order_they_were_selected() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(&mut stream, "SELECT 1, 'a', NULL, 2 + 3").await.expect("expressions");
	assert_eq!(rows.rows, cells(&[&[Some("1"), Some("a"), None, Some("5")]]));

	let rows = query(&mut stream, "SELECT 1, 1, 1").await.expect("one literal thrice");
	assert_eq!(rows.rows, cells(&[&[Some("1"), Some("1"), Some("1")]]));

	let rows = query(&mut stream, "SELECT k + 1, k + 1, v FROM okey_a ORDER BY k")
		.await
		.expect("expressions over a table");
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("2"), Some("2"), Some("x")],
			&[Some("3"), Some("3"), None],
			&[Some("4"), Some("4"), Some("z")],
		])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn aggregates_that_share_a_name_answer_their_own_values() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(&mut stream, "SELECT COUNT(*), COUNT(v), COUNT(n), SUM(n) FROM okey_a")
		.await
		.expect("aggregates");
	assert_eq!(rows.rows, cells(&[&[Some("3"), Some("2"), Some("2"), Some("30")]]));

	let rows = query(
		&mut stream,
		"SELECT k, COUNT(*), COUNT(v) FROM okey_a GROUP BY k HAVING COUNT(v) > 0 \
		 ORDER BY COUNT(*), k",
	)
	.await
	.expect("grouped aggregates");
	assert_eq!(
		rows.rows,
		cells(&[&[Some("1"), Some("1"), Some("1")], &[Some("3"), Some("1"), Some("1")]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_queries_of_a_set_operation_answer_under_the_columns_of_the_first() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(
		&mut stream,
		"SELECT a.k, b.k FROM okey_a a JOIN okey_b b ON a.k = b.k UNION ALL SELECT 7, 8 \
		 ORDER BY 1, 2",
	)
	.await
	.expect("a join and a row");
	assert_eq!(names(&rows), ["k", "k"]);
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("1"), Some("1")],
			&[Some("1"), Some("1")],
			&[Some("2"), Some("2")],
			&[Some("7"), Some("8")],
		])
	);

	let rows = query(&mut stream, "SELECT 1, 2 UNION ALL SELECT 3, 4 UNION ALL SELECT 5, 6")
		.await
		.expect("three rows");
	assert_eq!(
		rows.rows,
		cells(&[&[Some("1"), Some("2")], &[Some("3"), Some("4")], &[Some("5"), Some("6")]])
	);

	let rows =
		query(&mut stream, "SELECT k, n FROM okey_a UNION SELECT k, w FROM okey_b ORDER BY 1, 2")
			.await
			.expect("differently named columns");
	assert_eq!(names(&rows), ["k", "n"]);
	assert_eq!(rows.rows.len(), 6);
	assert_eq!(rows.rows[0], cells(&[&[Some("1"), Some("10")]])[0]);
	assert_eq!(rows.rows[5], cells(&[&[Some("3"), None]])[0]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_prepared_statement_answers_each_column_under_its_own_field() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	// A binary row: the header, the null bitmap, then each cell in the encoding of its type.
	let (columns, rows) = prepared(&mut stream, "SELECT 1 AS a, 2 AS a").await;
	assert_eq!(columns, ["a", "a"]);
	let mut expected = vec![0x00, 0x00];
	expected.extend_from_slice(&1i64.to_le_bytes());
	expected.extend_from_slice(&2i64.to_le_bytes());
	assert_eq!(rows, vec![expected]);

	let (_, rows) = prepared(&mut stream, "SELECT 3, 4").await;
	let mut expected = vec![0x00, 0x00];
	expected.extend_from_slice(&3i64.to_le_bytes());
	expected.extend_from_slice(&4i64.to_le_bytes());
	assert_eq!(rows, vec![expected]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_select_of_a_wildcard_and_a_column_still_answers_from_its_rows() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows =
		query(&mut stream, "SELECT *, k AS kk FROM okey_b WHERE id = 3").await.expect("wildcard");
	let mut answered: Vec<_> = rows.columns.iter().zip(&rows.rows[0]).collect();
	answered.sort();
	let expected = [("id", "3"), ("k", "2"), ("kk", "2"), ("w", "300")];
	assert_eq!(answered.len(), expected.len());
	for ((name, cell), (expected_name, expected_cell)) in answered.into_iter().zip(expected) {
		assert_eq!((name.as_str(), cell.as_deref()), (expected_name, Some(expected_cell)));
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_set_ahead_of_other_statements_is_made_before_they_run() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	run(&mut stream, "CREATE TABLE gone (id INT)").await;

	// The statements after the `SET` run, in order, on what it set.
	let rows = query(&mut stream, "SET foreign_key_checks = 0; SELECT @@foreign_key_checks AS fk")
		.await
		.expect("set then select");
	assert_eq!(rows.rows, cells(&[&[Some("0")]]));
	let rows = query(&mut stream, "SET NAMES utf8mb4; SELECT id FROM okey_a ORDER BY id")
		.await
		.expect("set names then select");
	assert_eq!(rows.rows, cells(&[&[Some("1")], &[Some("2")], &[Some("3")]]));
	let rows = query(
		&mut stream,
		"SET NAMES 'utf8mb4'; SET autocommit = 1; SELECT ';' AS semicolon, 2 AS two",
	)
	.await
	.expect("two sets then select");
	assert_eq!(rows.rows, cells(&[&[Some(";"), Some("2")]]));

	run(&mut stream, "SET foreign_key_checks = 0; DROP TABLE gone").await;
	let rows = query(&mut stream, "SHOW TABLES").await.expect("show tables");
	assert!(
		rows.rows.iter().flatten().flatten().all(|name| name != "gone"),
		"the table the statement after the SET dropped is gone: {rows:?}"
	);

	// A `SET` that fails answers its error and the statements after it do not run.
	let refused = query(&mut stream, "SET foreign_key_checks = 'maybe'; DROP TABLE okey_b")
		.await
		.expect_err("a refused value");
	assert!(refused.contains("foreign_key_checks"), "{refused}");
	let rows = query(&mut stream, "SELECT count(*) AS n FROM okey_b").await.expect("table kept");
	assert_eq!(rows.rows, cells(&[&[Some("3")]]));
	shutdown.cancel();
}

/// What one statement of a request that holds several answers.
#[derive(Debug, PartialEq)]
enum Answer {
	/// An OK, and whether it says more results follow.
	Ok(bool),
	/// A result set: its rows, and whether it says more results follow.
	Rows(Vec<Vec<Cell>>, bool),
	/// An error: its text.
	Failed(String),
}

/// Run `sql` as a text query and read every result it answers, in order, up to the one that says
/// no more follow, or an error.
async fn all_answers(stream: &mut TcpStream, sql: &str) -> Vec<Answer> {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	let mut answers = Vec::new();
	let mut expected_seq = 1u8;
	loop {
		let (seq, first) = read_packet(stream).await;
		assert_eq!(seq, expected_seq, "the packets of one reply are numbered in one run");
		expected_seq = expected_seq.wrapping_add(1);
		let more = match first[0] {
			0xff => {
				answers.push(Answer::Failed(String::from_utf8_lossy(&first[9..]).into_owned()));
				return answers;
			}
			0x00 => {
				// The affected rows and the last insert id, then the status flags.
				let mut at = 1;
				lenenc_int(&first, &mut at);
				lenenc_int(&first, &mut at);
				let status = u16::from_le_bytes([first[at], first[at + 1]]);
				answers.push(Answer::Ok(status & SERVER_MORE_RESULTS_EXISTS != 0));
				status & SERVER_MORE_RESULTS_EXISTS != 0
			}
			columns => {
				for _ in 0..columns {
					read_packet(stream).await;
					expected_seq = expected_seq.wrapping_add(1);
				}
				let (_, eof) = read_packet(stream).await;
				expected_seq = expected_seq.wrapping_add(1);
				assert_eq!(eof[0], 0xfe, "columns end with EOF");
				let mut rows = Vec::new();
				let status = loop {
					let (_, packet) = read_packet(stream).await;
					expected_seq = expected_seq.wrapping_add(1);
					if packet[0] == 0xfe && packet.len() < 9 {
						break u16::from_le_bytes([packet[3], packet[4]]);
					}
					let mut at = 0;
					let mut row = Vec::new();
					while at < packet.len() {
						if packet[at] == 0xfb {
							row.push(None);
							at += 1;
						} else {
							row.push(Some(
								String::from_utf8_lossy(&lenenc(&packet, &mut at)).into_owned(),
							));
						}
					}
					rows.push(row);
				};
				let more = status & SERVER_MORE_RESULTS_EXISTS != 0;
				answers.push(Answer::Rows(rows, more));
				more
			}
		};
		if !more {
			return answers;
		}
	}
}

/// The length-encoded integer at `at`, which moves past it.
fn lenenc_int(buf: &[u8], at: &mut usize) -> u64 {
	let first = buf[*at];
	*at += 1;
	let width = match first {
		0xfc => 2,
		0xfd => 3,
		0xfe => 8,
		_ => return u64::from(first),
	};
	let mut value = 0u64;
	for shift in 0..width {
		value |= u64::from(buf[*at + shift]) << (8 * shift);
	}
	*at += width;
	value
}

#[tokio::test]
async fn the_statements_of_a_request_answer_in_turn_and_the_first_error_ends_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect_with(addr, CLIENT_MULTI_STATEMENTS | CLIENT_MULTI_RESULTS).await;
	run(&mut stream, "CREATE TABLE turn (id INT PRIMARY KEY, v INT)").await;

	// Each statement answers, all but the last saying more follow, in one run of packet numbers.
	let answers = all_answers(
		&mut stream,
		"INSERT INTO turn (id, v) VALUES (1, 1); INSERT INTO turn (id, v) VALUES (2, 2); \
		 SELECT id FROM turn ORDER BY id",
	)
	.await;
	assert_eq!(
		answers,
		vec![
			Answer::Ok(true),
			Answer::Ok(true),
			Answer::Rows(cells(&[&[Some("1")], &[Some("2")]]), false),
		]
	);

	// A statement that fails ends the request: the one after it does not run, and the one before
	// it keeps what it wrote.
	let answers = all_answers(
		&mut stream,
		"INSERT INTO turn (id, v) VALUES (3, 3); INSERT INTO turn (id, v) VALUES (1, 9); \
		 INSERT INTO turn (id, v) VALUES (4, 4)",
	)
	.await;
	assert!(matches!(answers.as_slice(), [Answer::Ok(true), Answer::Failed(_)]), "{answers:?}");
	let rows = query(&mut stream, "SELECT id FROM turn ORDER BY id").await.expect("rows");
	assert_eq!(rows.rows, cells(&[&[Some("1")], &[Some("2")], &[Some("3")]]));

	// A `SET` at the head of the request answers as any other statement does, and the statement
	// after it runs on what it set.
	let answers =
		all_answers(&mut stream, "SET foreign_key_checks = 0; SELECT @@foreign_key_checks AS fk")
			.await;
	assert_eq!(answers, vec![Answer::Ok(true), Answer::Rows(cells(&[&[Some("0")]]), false)]);
	shutdown.cancel();
}
