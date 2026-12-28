//! A table that declares no key returns its rows in the order they were inserted, as the heap of a
//! PostgreSQL table does until a row is updated: the key the engine gives a row that is written
//! without one is random, so the rows are given a key that increases as they are written.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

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

/// What the server answered to one request: the text of each cell of each row and the message
/// of its error.
#[derive(Default)]
struct Answer {
	rows: Vec<Vec<Option<String>>>,
	error: Option<String>,
}

/// Reads the replies to one request, up to its `ReadyForQuery`.
async fn collect(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut answer = Answer::default();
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
					answer.rows.push(row);
				}
				b'E' => {
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						if field == b'M' {
							answer.error = Some(value);
						}
					}
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	answer
}

/// Runs `sql` as a simple query, which must succeed, and answers its rows.
async fn run(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	let answer = collect(stream, sql).await;
	assert_eq!(answer.error, None, "{sql}");
	answer
}

/// The first column of `rows`, read as integers.
fn numbers(answer: &Answer) -> Vec<i64> {
	answer
		.rows
		.iter()
		.map(|row| row[0].as_deref().expect("a value").parse().expect("an integer"))
		.collect()
}

#[tokio::test]
async fn rows_of_a_table_without_a_key_are_read_in_the_order_they_were_inserted() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE ordered (n integer, label text)").await;

	// One statement of many rows, then one statement for each of the rest, then a statement
	// of several rows again: the order is that of the whole sequence.
	let first: Vec<String> = (0..100).map(|n| format!("({n}, 'row {n}')")).collect();
	run(&mut stream, &format!("INSERT INTO ordered (n, label) VALUES {}", first.join(", "))).await;
	for n in 100..140 {
		run(&mut stream, &format!("INSERT INTO ordered (n, label) VALUES ({n}, 'row {n}')")).await;
	}
	let last: Vec<String> = (140..200).map(|n| format!("({n}, 'row {n}')")).collect();
	run(&mut stream, &format!("INSERT INTO ordered (n, label) VALUES {}", last.join(", "))).await;

	let expected: Vec<i64> = (0..200).collect();
	assert_eq!(numbers(&run(&mut stream, "SELECT n FROM ordered").await), expected);
	assert_eq!(numbers(&run(&mut stream, "SELECT n, label FROM ordered").await), expected);
	shutdown.cancel();
}

#[tokio::test]
async fn rows_an_insert_select_writes_are_read_in_the_order_the_select_gave_them() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE source (n integer, label text)").await;
	run(&mut stream, "CREATE TABLE sink (n integer, label text)").await;
	run(&mut stream, "CREATE TABLE plain_sink (n integer)").await;
	let rows: Vec<String> = (0..200).map(|n| format!("({n}, 'row {n}')")).collect();
	run(&mut stream, &format!("INSERT INTO source (n, label) VALUES {}", rows.join(", "))).await;

	// A source that only filters and projects, which the statement reads as it writes.
	run(&mut stream, "INSERT INTO plain_sink (n) SELECT n FROM source WHERE n % 2 = 0").await;
	let even: Vec<i64> = (0..200).filter(|n| n % 2 == 0).collect();
	assert_eq!(numbers(&run(&mut stream, "SELECT n FROM plain_sink").await), even);

	// A source that sorts, which a plan reads in full before it writes the first row.
	let answer = run(
		&mut stream,
		"INSERT INTO sink (n, label) SELECT n, label FROM source ORDER BY n DESC RETURNING n",
	)
	.await;
	let descending: Vec<i64> = (0..200).rev().collect();
	assert_eq!(numbers(&answer), descending);
	assert_eq!(numbers(&run(&mut stream, "SELECT n FROM sink").await), descending);

	// Rows that are written after those, in the order the statement gives them.
	run(&mut stream, "INSERT INTO sink (n, label) SELECT n + 1000, label FROM source LIMIT 50")
		.await;
	let mut expected = descending;
	expected.extend(1000..1050);
	assert_eq!(numbers(&run(&mut stream, "SELECT n FROM sink").await), expected);
	shutdown.cancel();
}

#[tokio::test]
async fn rows_inserted_without_values_and_through_returning_keep_the_order_too() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE counted (n integer DEFAULT 7, tag text)").await;
	for tag in 0..30 {
		run(&mut stream, &format!("INSERT INTO counted (tag) VALUES ('{tag}') RETURNING n")).await;
	}
	run(&mut stream, "INSERT INTO counted DEFAULT VALUES").await;
	let answer = run(&mut stream, "SELECT tag FROM counted").await;
	let tags: Vec<Option<String>> = answer.rows.iter().map(|row| row[0].clone()).collect();
	let mut expected: Vec<Option<String>> = (0..30).map(|tag| Some(tag.to_string())).collect();
	expected.push(None);
	assert_eq!(tags, expected);
	shutdown.cancel();
}

#[tokio::test]
async fn a_conflicting_row_of_a_table_without_a_key_is_still_skipped_or_updated() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE tallies (name text UNIQUE, hits integer)").await;
	run(&mut stream, "INSERT INTO tallies (name, hits) VALUES ('a', 1), ('b', 1)").await;
	run(&mut stream, "INSERT INTO tallies (name, hits) VALUES ('a', 9) ON CONFLICT DO NOTHING")
		.await;
	run(
		&mut stream,
		"INSERT INTO tallies (name, hits) VALUES ('b', 5) \
		 ON CONFLICT (name) DO UPDATE SET hits = tallies.hits + 1",
	)
	.await;
	let answer = run(&mut stream, "SELECT name, hits FROM tallies").await;
	let rows: Vec<(String, String)> =
		answer.rows.iter().map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap())).collect();
	assert_eq!(rows, [("a".to_owned(), "1".to_owned()), ("b".to_owned(), "2".to_owned())]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_table_that_declares_its_key_is_written_as_it_declares_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE serials (id serial PRIMARY KEY, n integer)").await;
	run(&mut stream, "INSERT INTO serials (n) VALUES (10), (20), (30)").await;
	let answer = run(&mut stream, "SELECT id, n FROM serials ORDER BY id").await;
	let rows: Vec<(String, String)> =
		answer.rows.iter().map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap())).collect();
	assert_eq!(
		rows,
		[("1", "10"), ("2", "20"), ("3", "30")].map(|(id, n)| (id.to_owned(), n.to_owned()))
	);

	run(&mut stream, "CREATE TABLE pairs (a integer, b integer, label text, PRIMARY KEY (a, b))")
		.await;
	run(&mut stream, "INSERT INTO pairs (a, b, label) VALUES (1, 2, 'x'), (1, 3, 'y')").await;
	let answer = run(&mut stream, "SELECT b FROM pairs ORDER BY b").await;
	assert_eq!(numbers(&answer), [2, 3]);
	shutdown.cancel();
}
