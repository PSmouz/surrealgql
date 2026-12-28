//! A `date` or `date[]` parameter that the client sends as the text of a timestamp (an ORM sends
//! `2025-03-12T01:32:41.623Z` for a date column) is the day it spells, as PostgreSQL's `date_in`
//! reads it: the time of day and the zone are dropped, and the zone does not move the day.
//! The statements are the ones an ORM sends: Parse with no parameter type, Bind with text.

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

/// Parses `sql` with no parameter type, binds the text `params` and executes it, and answers
/// what the server said.
async fn extended(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Answer {
	let mut request = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	request.put_u8(b'P');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);

	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_u8(0);
	body.put_i16(0);
	body.put_i16(params.len() as i16);
	for value in params {
		body.put_i32(value.len() as i32);
		body.put_slice(value.as_bytes());
	}
	body.put_i16(0);
	request.put_u8(b'B');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);

	request.put_slice(&[b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("extended request");
	collect(stream, sql).await
}

async fn seed(stream: &mut TcpStream) {
	run(stream, "CREATE TABLE days (id serial PRIMARY KEY, day date, days date[])").await;
}

#[tokio::test]
async fn a_date_is_inserted_from_the_text_of_a_timestamp() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let insert = "INSERT INTO days (day, days) VALUES ($1, $2)";
	for (written, array) in [
		("2025-03-12T01:32:41.623Z", r#"{"2025-03-12T01:32:41.623Z"}"#),
		("2025-03-12 01:32:41", r#"{"2025-03-12 01:32:41"}"#),
		// The zone is dropped: the day written is the day stored, whatever it is in UTC.
		("2025-03-12 23:59:59-08", r#"{"2025-03-12 23:59:59-08"}"#),
		("2025-03-12", "{2025-03-12}"),
	] {
		run(&mut stream, "DELETE FROM days").await;
		let answer = extended(&mut stream, insert, &[written, array]).await;
		assert_eq!(answer.error, None, "{written}");
		let answer = run(&mut stream, "SELECT day, days FROM days").await;
		assert_eq!(
			answer.rows,
			[[Some("2025-03-12".to_owned()), Some("{2025-03-12}".to_owned())]],
			"{written}"
		);
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_text_that_is_no_date_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	for written in ["2025-03-12T", "2025-03-12 01", "2025-03-12 25:00:00", "not a date"] {
		let answer = extended(&mut stream, "INSERT INTO days (day) VALUES ($1)", &[written]).await;
		assert!(answer.error.is_some(), "{written} is no date");
	}
	let answer = run(&mut stream, "SELECT count(*) FROM days").await;
	assert_eq!(answer.rows, [[Some("0".to_owned())]]);
	shutdown.cancel();
}

/// A `date` and a `timestamp` of the era BC are read in the proleptic year `1 - year`, whose 0 is
/// 1 BC, as PostgreSQL 17 reads them: 29 February is in 1 BC and 5 BC but not in 4 BC, there is no
/// year 0 BC, and the zone of a `timestamp` text is dropped.
#[tokio::test]
async fn a_bc_date_and_timestamp_are_read_in_the_year_counted_back_from_1_bc() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE bc (id serial PRIMARY KEY, day date, at timestamp)").await;

	for (day, at, shown) in [
		("0001-02-29 BC", "0001-02-29 12:00:00 BC", "0001-02-29 12:00:00 BC"),
		("0005-02-29 BC", "0005-02-29 12:00:00 BC", "0005-02-29 12:00:00 BC"),
		("0045-03-15 BC", "0045-03-15 12:00:00+05 BC", "0045-03-15 12:00:00 BC"),
	] {
		run(&mut stream, "DELETE FROM bc").await;
		let insert = "INSERT INTO bc (day, at) VALUES ($1, $2)";
		let answer = extended(&mut stream, insert, &[day, at]).await;
		assert_eq!(answer.error, None, "{day} {at}");
		let answer = run(&mut stream, "SELECT day, at FROM bc").await;
		assert_eq!(answer.rows, [[Some(day.to_owned()), Some(shown.to_owned())]], "{day} {at}");
	}

	run(&mut stream, "DELETE FROM bc").await;
	for (day, at) in [
		("0004-02-29 BC", "2000-01-01 00:00:00"),
		("0000-01-01 BC", "2000-01-01 00:00:00"),
		("2000-01-01", "0004-02-29 12:00:00 BC"),
		("2000-01-01", "0000-01-01 00:00:00 BC"),
	] {
		let answer =
			extended(&mut stream, "INSERT INTO bc (day, at) VALUES ($1, $2)", &[day, at]).await;
		assert!(answer.error.is_some(), "{day} {at} is refused");
	}
	let answer = run(&mut stream, "SELECT count(*) FROM bc").await;
	assert_eq!(answer.rows, [[Some("0".to_owned())]]);
	shutdown.cancel();
}
