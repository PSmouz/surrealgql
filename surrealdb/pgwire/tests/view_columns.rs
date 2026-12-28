//! The columns a view answers with: a view reads the rows of its table that pass its filter,
//! including rows written after it is defined, and each column has the type of the column of the
//! table it reads, in the text format and in the binary one.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

const IO_TIMEOUT: Duration = Duration::from_secs(10);

const OID_INT4: i32 = 23;
const OID_TEXT: i32 = 25;

async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		Datastore::new("memory").await.expect("create the datastore"),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start the postgres listener");
	(addr, shutdown)
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (name, value) in
		[("user", "root"), ("database", "test/test"), ("options", "-c dialect=pgsql")]
	{
		body.put_slice(name.as_bytes());
		body.put_u8(0);
		body.put_slice(value.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	let mut startup = BytesMut::new();
	startup.put_i32(body.len() as i32 + 4);
	startup.put(body);
	stream.write_all(&startup).await.expect("send the startup message");
	timeout(IO_TIMEOUT, async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			match kind {
				b'E' => panic!("the startup failed: {}", String::from_utf8_lossy(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.expect("the server answered the startup");
	stream
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("a message type");
	let length = stream.read_i32().await.expect("a message length");
	let mut payload = vec![0u8; usize::try_from(length - 4).expect("a message length")];
	stream.read_exact(&mut payload).await.expect("a message body");
	(kind, payload)
}

/// What the server answered to a statement: the type and format of each column, each row as the
/// raw cells, and the error if there was one.
#[derive(Debug, Default)]
struct Answer {
	columns: Vec<(i32, i16)>,
	rows: Vec<Vec<Option<Vec<u8>>>>,
	error: Option<String>,
}

fn parse_row_description(payload: &[u8]) -> Vec<(i32, i16)> {
	let mut cur = payload;
	let count = cur.get_i16();
	let mut columns = Vec::new();
	for _ in 0..count {
		let end = cur.iter().position(|b| *b == 0).expect("a column name");
		cur.advance(end + 1);
		cur.advance(4 + 2);
		let oid = cur.get_i32();
		cur.advance(2 + 4);
		let format = cur.get_i16();
		columns.push((oid, format));
	}
	columns
}

fn parse_data_row(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
	let mut cur = payload;
	let count = cur.get_i16();
	(0..count)
		.map(|_| {
			let length = cur.get_i32();
			(length >= 0).then(|| {
				let mut bytes = vec![0u8; length as usize];
				cur.copy_to_slice(&mut bytes);
				bytes
			})
		})
		.collect()
}

async fn collect(stream: &mut TcpStream) -> Answer {
	let mut answer = Answer::default();
	timeout(IO_TIMEOUT, async {
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'T' => answer.columns = parse_row_description(&payload),
				b'D' => answer.rows.push(parse_data_row(&payload)),
				b'E' => answer.error = Some(String::from_utf8_lossy(&payload).into_owned()),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.expect("the server answered the statement");
	answer
}

/// A statement over the simple protocol, whose values come in text.
async fn simple(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut body = sql.as_bytes().to_vec();
	body.push(0);
	stream.write_all(&message(b'Q', &body)).await.expect("send the query");
	let answer = collect(stream).await;
	assert_eq!(answer.error, None, "{sql}");
	answer
}

/// A statement over the extended protocol, whose values come in `format` (0 text, 1 binary).
async fn extended(stream: &mut TcpStream, sql: &str, format: i16) -> Answer {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(0);
	bind.put_i16(1);
	bind.put_i16(format);
	let mut describe = BytesMut::new();
	describe.put_u8(b'P');
	describe.put_u8(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in [
		message(b'P', &parse),
		message(b'B', &bind),
		message(b'D', &describe),
		message(b'E', &execute),
		message(b'S', &[]),
	] {
		stream.write_all(&packet).await.expect("send an extended message");
	}
	let answer = collect(stream).await;
	assert_eq!(answer.error, None, "{sql}");
	answer
}

/// The rows of a three-column answer typed `int4`, `text`, `int4`, as text a client shows.
fn shown(answer: &Answer) -> Vec<String> {
	assert_eq!(
		answer.columns.iter().map(|(oid, _)| *oid).collect::<Vec<_>>(),
		[OID_INT4, OID_TEXT, OID_INT4]
	);
	answer
		.rows
		.iter()
		.map(|row| {
			row.iter()
				.zip(&answer.columns)
				.map(|(cell, (oid, format))| {
					let bytes = cell.as_deref().expect("a value");
					match (format, oid) {
						(1, &OID_INT4) => {
							i32::from_be_bytes(bytes.try_into().expect("4 bytes")).to_string()
						}
						_ => String::from_utf8_lossy(bytes).into_owned(),
					}
				})
				.collect::<Vec<_>>()
				.join(",")
		})
		.collect()
}

#[tokio::test]
async fn a_view_holds_the_rows_written_after_it_is_defined_and_types_its_columns_as_the_table_does()
{
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE cities (id SERIAL PRIMARY KEY, name TEXT NOT NULL)",
		"CREATE TABLE users2 (id SERIAL PRIMARY KEY, name TEXT NOT NULL, \
		 city_id INTEGER REFERENCES cities(id))",
		"CREATE VIEW new_yorkers AS SELECT \"id\", \"name\", \"city_id\" FROM \"users2\" \
		 WHERE \"users2\".\"city_id\" = 1",
		"INSERT INTO cities (name) VALUES ('New York'), ('Paris')",
		"INSERT INTO users2 (name, city_id) VALUES ('John', 1), ('Jane', 1), ('Jack', 2)",
	] {
		simple(&mut stream, sql).await;
	}
	let select = "SELECT \"id\", \"name\", \"city_id\" FROM \"new_yorkers\" ORDER BY \"id\"";
	let expected = ["1,John,1", "2,Jane,1"];
	assert_eq!(shown(&simple(&mut stream, select).await), expected);
	assert_eq!(shown(&extended(&mut stream, select, 0).await), expected);
	assert_eq!(shown(&extended(&mut stream, select, 1).await), expected);

	simple(&mut stream, "INSERT INTO users2 (name, city_id) VALUES ('Jill', 1)").await;
	simple(&mut stream, "UPDATE users2 SET city_id = 2 WHERE name = 'Jane'").await;
	simple(&mut stream, "DELETE FROM users2 WHERE name = 'John'").await;
	assert_eq!(shown(&extended(&mut stream, select, 1).await), ["4,Jill,1"]);

	let sub = "WITH sq AS (SELECT \"id\", \"name\", \"city_id\" FROM \"new_yorkers\") \
	           SELECT \"id\", \"name\", \"city_id\" FROM sq";
	assert_eq!(shown(&extended(&mut stream, sub, 1).await), ["4,Jill,1"]);
	shutdown.cancel();
}

/// The cells in the rows of an answer, as text a client shows, in the text format and in the
/// binary one, which carries an enum's label as its text.
fn texts(answer: &Answer) -> Vec<String> {
	answer
		.rows
		.iter()
		.map(|row| {
			row.iter()
				.map(|cell| String::from_utf8_lossy(cell.as_deref().expect("a value")).into_owned())
				.collect::<Vec<_>>()
				.join(",")
		})
		.collect()
}

#[tokio::test]
async fn a_view_over_an_enum_column_answers_as_its_table_does_and_orders_it_by_the_declaration() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
		"CREATE TABLE person (id SERIAL PRIMARY KEY, name TEXT NOT NULL, m mood)",
		"CREATE VIEW calm AS SELECT \"name\", \"m\" FROM \"person\" WHERE \"name\" <> 'c'",
		"INSERT INTO person (name, m) VALUES ('a', 'happy'), ('b', 'sad'), ('c', 'ok')",
	] {
		simple(&mut stream, sql).await;
	}
	let table = "SELECT \"name\", \"m\" FROM \"person\" WHERE \"name\" <> 'c' ORDER BY \"m\"";
	let view = "SELECT \"name\", \"m\" FROM \"calm\" ORDER BY \"m\"";
	for format in [0, 1] {
		let of_table = extended(&mut stream, table, format).await;
		let of_view = extended(&mut stream, view, format).await;
		assert_eq!(of_view.columns, of_table.columns, "format {format}");
		// The declaration orders the labels `sad`, `ok`, `happy`; their spelling would put
		// `happy` first.
		assert_eq!(texts(&of_table), ["b,sad", "a,happy"], "format {format}");
		assert_eq!(texts(&of_view), ["b,sad", "a,happy"], "format {format}");
	}
	assert_eq!(texts(&simple(&mut stream, view).await), ["b,sad", "a,happy"]);
	shutdown.cancel();
}

/// A materialized view holds the rows its query had when it was last filled, REFRESH fills it
/// again, and the catalogs list it as PostgreSQL does: in `pg_matviews`, as kind `m` in `pg_class`,
/// with its columns in `pg_attribute`, and in neither table of the information schema.
#[tokio::test]
async fn a_materialized_view_is_listed_as_one_and_holds_the_rows_of_its_table() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE mv_people (id SERIAL PRIMARY KEY, name TEXT NOT NULL, city_id INTEGER)",
		"CREATE VIEW mv_plain AS SELECT id, name FROM mv_people WHERE city_id = 1",
		"CREATE MATERIALIZED VIEW mv_london AS SELECT id, name FROM mv_people WHERE city_id = 1",
		"INSERT INTO mv_people (name, city_id) VALUES ('John', 1), ('Jack', 2)",
	] {
		simple(&mut stream, sql).await;
	}

	let read = "SELECT id, name FROM mv_london ORDER BY id";
	// The view was filled before the rows were written, so it is empty until it is refreshed.
	assert_eq!(texts(&simple(&mut stream, read).await), [] as [&str; 0]);
	simple(&mut stream, "REFRESH MATERIALIZED VIEW mv_london").await;
	assert_eq!(texts(&extended(&mut stream, read, 0).await), ["1,John"]);
	simple(&mut stream, "INSERT INTO mv_people (name, city_id) VALUES ('Jane', 1)").await;
	assert_eq!(texts(&simple(&mut stream, read).await), ["1,John"]);
	simple(&mut stream, "REFRESH MATERIALIZED VIEW mv_london").await;
	assert_eq!(texts(&extended(&mut stream, read, 0).await), ["1,John", "3,Jane"]);

	for (sql, expected) in [
		(
			"SELECT schemaname, matviewname, ispopulated, hasindexes FROM pg_matviews",
			vec!["public,mv_london,t,f"],
		),
		("SELECT relname, relkind FROM pg_class WHERE relname = 'mv_london'", vec!["mv_london,m"]),
		("SELECT relname, relkind FROM pg_class WHERE relname = 'mv_people'", vec!["mv_people,r"]),
		(
			"SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
			 WHERE c.relname = 'mv_london' AND a.attnum > 0 ORDER BY a.attnum",
			vec!["id", "name"],
		),
		(
			"SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'mv\\_%' \
			 ORDER BY table_name",
			vec!["mv_people", "mv_plain"],
		),
		(
			"SELECT table_name, column_name FROM information_schema.columns \
			 WHERE table_name = 'mv_london'",
			vec![],
		),
	] {
		assert_eq!(texts(&simple(&mut stream, sql).await), expected, "{sql}");
	}

	simple(&mut stream, "DROP MATERIALIZED VIEW mv_london").await;
	assert_eq!(
		texts(&simple(&mut stream, "SELECT matviewname FROM pg_matviews").await),
		[] as [&str; 0]
	);
	shutdown.cancel();
}
