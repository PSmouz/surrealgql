//! A parameter written to, or compared with, a column that holds a list of the labels of an enum
//! (`mood[]`) is announced as that list's type when the client leaves its type open, so the text
//! of an array that the client sends for it is read as an array of labels. The statements are the
//! ones an ORM sends: Parse with no parameter type, Bind with the text of the value.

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

/// What the server answered to one request: the type of each parameter and of each column it
/// announced, the text of each cell of each row, and the SQLSTATE and message of its error.
#[derive(Default)]
struct Answer {
	parameter_types: Vec<i32>,
	column_types: Vec<i32>,
	rows: Vec<Vec<Option<String>>>,
	error: Option<String>,
	code: Option<String>,
}

/// Reads the replies to one request, up to its `ReadyForQuery`.
async fn collect(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut answer = Answer::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b't' => {
					let count = cur.get_i16();
					answer.parameter_types = (0..count).map(|_| cur.get_i32()).collect();
				}
				b'T' => {
					let count = cur.get_i16();
					answer.column_types.clear();
					for _ in 0..count {
						cstring(&mut cur);
						// The table and the attribute, then the type of the column.
						cur.advance(6);
						answer.column_types.push(cur.get_i32());
						// The size, the modifier and the format.
						cur.advance(8);
					}
				}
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
						match field {
							b'M' => answer.error = Some(value),
							b'C' => answer.code = Some(value),
							_ => {}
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

/// Parses `sql` with no parameter type, describes the statement, binds the text `params` and
/// executes it, and answers what the server said.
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

	request.put_slice(&[b'D', 0, 0, 0, 6, b'S', 0]);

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

/// The type of the one column `sql` selects, as the server announces it.
async fn column_type(stream: &mut TcpStream, sql: &str) -> i32 {
	let answer = run(stream, sql).await;
	assert_eq!(answer.column_types.len(), 1, "{sql}");
	answer.column_types[0]
}

async fn seed(stream: &mut TcpStream) {
	run(stream, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')").await;
	run(
		stream,
		"CREATE TABLE people (id serial PRIMARY KEY, name text, moods mood[], tags text[], feel mood)",
	)
	.await;
}

#[tokio::test]
async fn a_list_of_labels_is_inserted_from_the_text_of_an_array() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	let list_type = column_type(&mut stream, "SELECT moods FROM people").await;
	let label_type = column_type(&mut stream, "SELECT feel FROM people").await;
	assert_ne!(list_type, label_type);

	let insert = "INSERT INTO people (name, feel, moods, tags) VALUES ($1, $2, $3, $4)";
	let answer = extended(&mut stream, insert, &["Ann", "ok", "{sad,happy}", "{a,b}"]).await;
	assert_eq!(answer.error, None);
	// The open parameter of a column of one label is announced as the enum, that of a list of
	// labels as the list of the enum, and the others as the types of their columns.
	assert_eq!(answer.parameter_types[1], label_type);
	assert_eq!(answer.parameter_types[2], list_type);
	assert_ne!(answer.parameter_types[0], list_type);
	assert_ne!(answer.parameter_types[3], list_type);

	let answer = run(&mut stream, "SELECT name, feel, moods FROM people").await;
	assert_eq!(
		answer.rows,
		[[Some("Ann".to_owned()), Some("ok".to_owned()), Some("{sad,happy}".to_owned())]]
	);

	// An empty list is a list too.
	let answer = extended(&mut stream, insert, &["Bob", "sad", "{}", "{}"]).await;
	assert_eq!(answer.error, None);
	let answer = run(&mut stream, "SELECT moods FROM people WHERE name = 'Bob'").await;
	assert_eq!(answer.rows, [[Some("{}".to_owned())]]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_list_of_labels_is_updated_and_compared_from_the_text_of_an_array() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	let list_type = column_type(&mut stream, "SELECT moods FROM people").await;
	run(&mut stream, "INSERT INTO people (id, name) VALUES (1, 'Ann')").await;

	let answer =
		extended(&mut stream, "UPDATE people SET moods = $1 WHERE id = $2", &["{ok,sad}", "1"])
			.await;
	assert_eq!(answer.error, None);
	assert_eq!(answer.parameter_types[0], list_type);

	let answer =
		extended(&mut stream, "SELECT name FROM people WHERE moods = $1", &["{ok,sad}"]).await;
	assert_eq!(answer.error, None);
	assert_eq!(answer.parameter_types, [list_type]);
	assert_eq!(answer.rows, [[Some("Ann".to_owned())]]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_label_the_enum_does_not_hold_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let answer = extended(
		&mut stream,
		"INSERT INTO people (name, moods) VALUES ($1, $2)",
		&["Ann", "{bad}"],
	)
	.await;
	// PostgreSQL refuses it with 22P02; the SQLSTATE is the engine's, as for a single label.
	assert!(answer.error.is_some(), "a label of no enum value is refused");
	let answer = run(&mut stream, "SELECT count(*) FROM people").await;
	assert_eq!(answer.rows, [[Some("0".to_owned())]]);
	shutdown.cancel();
}
