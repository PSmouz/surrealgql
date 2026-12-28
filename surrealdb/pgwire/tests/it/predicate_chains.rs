//! A long chain of `OR` or `AND` in a `WHERE` over the wire, as an ORM sends one to list the tables
//! it manages: the query answers in time that grows with the length of the chain, where each term
//! used to double the plan the engine compiled until it ran out of registers.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start pgwire");
	(addr, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("message type");
	let len = stream.read_i32().await.expect("message length") as usize;
	let mut payload = vec![0u8; len - 4];
	stream.read_exact(&mut payload).await.expect("message body");
	(kind, payload)
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196608);
	for (key, value) in
		[("user", "root"), ("database", "test/test"), ("options", "-c dialect=pgsql")]
	{
		body.put_slice(key.as_bytes());
		body.put_u8(0);
		body.put_slice(value.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	stream.write_i32(body.len() as i32 + 4).await.expect("startup length");
	stream.write_all(&body).await.expect("startup");
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup refused: {}", String::from_utf8_lossy(&payload));
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	stream
}

/// The first line of a null-terminated string at the head of `buf`, which is advanced past it.
fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

/// Run `sql` as a simple query and return the rows of its result set, or the error's message.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Vec<Vec<Cell>>, String> {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	let mut rows: Vec<Vec<Cell>> = Vec::new();
	let mut error = None;
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'D' => {
					let count = cur.get_i16();
					let mut row = Vec::new();
					for _ in 0..count {
						let len = cur.get_i32();
						row.push((len >= 0).then(|| {
							let cell = String::from_utf8_lossy(&cur[..len as usize]).into_owned();
							cur.advance(len as usize);
							cell
						}));
					}
					rows.push(row);
				}
				b'E' => {
					let mut message = String::new();
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						if field == b'M' {
							message = value;
						}
					}
					error = Some(message);
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	match error {
		Some(message) => Err(message),
		None => Ok(rows),
	}
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

/// The first column of each row of `sql`, as text.
async fn column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	query(stream, sql)
		.await
		.unwrap_or_else(|error| panic!("{sql}: {error}"))
		.into_iter()
		.map(|row| row.into_iter().next().flatten().unwrap_or_default())
		.collect()
}

/// The query TypeORM sends to read the tables it manages, with `terms` tables named.
fn tables_query(terms: usize) -> String {
	let conditions = (0..terms)
		.map(|i| format!("(\"table_schema\" = 'public' AND \"table_name\" = 'managed_{i}')"))
		.collect::<Vec<_>>()
		.join(" OR ");
	format!(
		"SELECT \"table_schema\", \"table_name\", obj_description((quote_ident(\"table_schema\") \
		 || '.' || quote_ident(\"table_name\"))::regclass, 'pg_class') AS table_comment \
		 FROM \"information_schema\".\"tables\" WHERE {conditions}"
	)
}

#[tokio::test]
async fn an_or_chain_over_the_tables_of_the_database_answers() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for table in ["managed_0", "managed_3", "managed_17", "other"] {
		run(&mut stream, &format!("CREATE TABLE \"{table}\" (\"id\" integer NOT NULL)")).await;
	}
	for terms in [1, 8, 24, 48] {
		let rows = query(&mut stream, &tables_query(terms)).await.expect("the chain answers");
		let names: Vec<String> =
			rows.into_iter().map(|row| row[1].clone().unwrap_or_default()).collect();
		let mut expected: Vec<String> = ["managed_0", "managed_3", "managed_17"]
			.iter()
			.enumerate()
			.filter(|(_, name)| {
				let index: usize = name["managed_".len()..].parse().expect("an index");
				index < terms
			})
			.map(|(_, name)| (*name).to_owned())
			.collect();
		expected.sort();
		let mut names = names;
		names.sort();
		assert_eq!(names, expected, "{terms} terms");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_and_chain_and_an_or_chain_keep_the_three_valued_answers() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE \"chain\" (\"id\" integer NOT NULL, \"a\" integer, \"b\" integer, \"flag\" boolean)",
	)
	.await;
	run(
		&mut stream,
		"INSERT INTO \"chain\" (\"id\", \"a\", \"b\", \"flag\") VALUES \
		 (1, 1, 2, true), (2, 1, NULL, false), (3, NULL, 2, NULL), (4, 3, 4, true), (5, NULL, NULL, false)",
	)
	.await;
	for (predicate, expected) in [
		("a = 1 OR b = 2", vec!["1", "2", "3"]),
		("a = 1 AND b = 2", vec!["1"]),
		("NOT (a = 1 OR b = 2)", vec!["4"]),
		("NOT (a = 1 AND b = 2)", vec!["4"]),
		("a = 1 OR NULL", vec!["1", "2"]),
		("flag OR b = 2", vec!["1", "3", "4"]),
		("NOT flag OR a = 3", vec!["2", "4", "5"]),
		("(a = 1 AND b = 2) OR (a = 3 AND b = 4) OR flag", vec!["1", "4"]),
	] {
		let sql = format!("SELECT \"id\" FROM \"chain\" WHERE {predicate} ORDER BY \"id\"");
		assert_eq!(column(&mut stream, &sql).await, expected, "{predicate}");
	}
	shutdown.cancel();
}
