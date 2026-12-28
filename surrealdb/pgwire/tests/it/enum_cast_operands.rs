//! A parameter set beside an explicit cast to an enum (`NULL::mood`, `NULL::mood[]`), or itself
//! cast to one (`$1::mood`), is announced as that enum or that list when the client leaves its
//! type open, so the text the client binds is read as a label or as a list of labels. A parameter
//! beside a cast to another type is announced by that type. The statements are the ones an ORM
//! sends: Parse with no parameter type, Describe, Bind with the text of the value, Execute.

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

/// The null-terminated string at the head of `buf`, which is advanced past it.
fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

/// What the server answered to one request: the type of each parameter and of each column it
/// announced, the text of each cell of each row, and the message of its error.
#[derive(Default)]
struct Answer {
	parameter_types: Vec<i32>,
	column_types: Vec<i32>,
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

/// The type a parameter must be announced as.
#[derive(Clone, Copy)]
enum Announced {
	Label,
	List,
	Oid(i32),
}

/// A statement, the texts its parameters are bound to, the type each must be announced as, and
/// the rows that must then answer `check` (the statement itself where it is `None`).
type Case = (
	&'static str,
	&'static [&'static str],
	&'static [Announced],
	Option<&'static str>,
	&'static [&'static [&'static str]],
);

/// A server whose `m` holds the rows 1 (`sad`, `{sad,ok}`), 2 (`ok`, `{ok}`) and 3 (no label
/// and no list).
async fn seeded() -> (TcpStream, i32, i32, CancellationToken) {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
	run(&mut stream, "CREATE TABLE m (id int PRIMARY KEY, feel mood, moods mood[], name text)")
		.await;
	for row in [["1", "sad", "{sad,ok}", "a"], ["2", "ok", "{ok}", "b"]] {
		let insert = "INSERT INTO m (id, feel, moods, name) VALUES ($1, $2, $3, $4)";
		assert_eq!(extended(&mut stream, insert, &row).await.error, None);
	}
	run(&mut stream, "INSERT INTO m (id, name) VALUES (3, 'c')").await;
	let label = column_type(&mut stream, "SELECT feel FROM m").await;
	let list = column_type(&mut stream, "SELECT moods FROM m").await;
	assert_ne!(label, list);
	(stream, label, list, shutdown)
}

/// Runs each case on a fresh server, and refuses those whose parameters are not announced as
/// they must be, or after which `check` does not answer the rows it must, naming them all.
async fn check(cases: &[Case]) {
	let mut failures = Vec::new();
	for (sql, params, announced, check, expected) in cases {
		let (mut stream, label, list, shutdown) = seeded().await;
		let answer = extended(&mut stream, sql, params).await;
		if let Some(error) = &answer.error {
			failures.push(format!("{sql}: refused: {error}"));
			shutdown.cancel();
			continue;
		}
		let announced: Vec<i32> = announced
			.iter()
			.map(|ty| match ty {
				Announced::Label => label,
				Announced::List => list,
				Announced::Oid(oid) => *oid,
			})
			.collect();
		if answer.parameter_types != announced {
			failures
				.push(format!("{sql}: announced {:?}, not {announced:?}", answer.parameter_types));
		}
		let rows = match check {
			Some(check) => run(&mut stream, check).await.rows,
			None => answer.rows,
		};
		let expected: Vec<Vec<Option<String>>> = expected
			.iter()
			.map(|row| row.iter().map(|cell| Some((*cell).to_owned())).collect())
			.collect();
		if rows != expected {
			failures.push(format!("{sql}: rows {rows:?}, not {expected:?}"));
		}
		shutdown.cancel();
	}
	assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[tokio::test]
async fn a_parameter_beside_a_null_cast_to_an_enum_takes_its_enum() {
	check(&[
		(
			"SELECT id FROM m WHERE feel = COALESCE(NULL::mood, $1) ORDER BY id",
			&["ok"],
			&[Announced::Label],
			None,
			&[&["2"]],
		),
		(
			"SELECT id FROM m WHERE moods = COALESCE(NULL::mood[], $1) ORDER BY id",
			&["{ok}"],
			&[Announced::List],
			None,
			&[&["2"]],
		),
		(
			"UPDATE m SET feel = COALESCE(NULL::mood, $1) WHERE id = 3",
			&["sad"],
			&[Announced::Label],
			Some("SELECT id FROM m WHERE feel = 'sad' ORDER BY id"),
			&[&["1"], &["3"]],
		),
		(
			"UPDATE m SET moods = COALESCE(NULL::mood[], $1) WHERE id = 3",
			&["{ok,sad}"],
			&[Announced::List],
			Some("SELECT moods FROM m ORDER BY id"),
			&[&["{sad,ok}"], &["{ok}"], &["{ok,sad}"]],
		),
	])
	.await;
}

#[tokio::test]
async fn a_parameter_cast_to_an_enum_is_announced_as_it() {
	check(&[
		(
			"SELECT id FROM m WHERE feel = $1::mood ORDER BY id",
			&["sad"],
			&[Announced::Label],
			None,
			&[&["1"]],
		),
		(
			"SELECT id FROM m WHERE $1 = ANY('{sad,ok}'::mood[]) AND feel = 'ok' ORDER BY id",
			&["ok"],
			&[Announced::Label],
			None,
			&[&["2"]],
		),
	])
	.await;
}

#[tokio::test]
async fn a_parameter_beside_a_cast_to_another_type_keeps_its_type() {
	check(&[(
		"SELECT id FROM m WHERE id = COALESCE(NULL::int8, $1) ORDER BY id",
		&["2"],
		&[Announced::Oid(20)],
		None,
		&[&["2"]],
	)])
	.await;
}
