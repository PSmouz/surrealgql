//! A parameter that a write compares with a column of an enum, or of a list of its labels, in its
//! `WHERE`, `FROM`/`USING`, `WITH` or `RETURNING` clause or in the condition of
//! `ON CONFLICT DO UPDATE`, is announced as that enum or that list when the client leaves its type
//! open, so the text the client binds is read as a label or as a list of labels and the write
//! reaches the rows it names. The statements are the ones an ORM sends: Parse with no parameter
//! type, Describe, Bind with the text of the value, Execute.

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
/// announced, the text of each cell of each row, the command tag, and the message of its error.
#[derive(Default)]
struct Answer {
	parameter_types: Vec<i32>,
	column_types: Vec<i32>,
	rows: Vec<Vec<Option<String>>>,
	tag: Option<String>,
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
				b'C' => answer.tag = Some(cstring(&mut cur)),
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

/// The types of a label and of a list of labels of `mood`, as the server announces them.
struct Types {
	label: i32,
	list: i32,
}

/// A server whose `m` holds the rows 1 (`sad`, `{sad,ok}`) and 2 (`ok`, `{ok}`), and whose
/// `dst` holds the rows 1 and 2.
async fn seeded() -> (TcpStream, Types, CancellationToken) {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
	run(&mut stream, "CREATE TABLE m (id int PRIMARY KEY, feel mood, moods mood[], name text)")
		.await;
	run(&mut stream, "CREATE TABLE dst (id int PRIMARY KEY)").await;
	for row in [["1", "sad", "{sad,ok}"], ["2", "ok", "{ok}"]] {
		let insert = "INSERT INTO m (id, feel, moods) VALUES ($1, $2, $3)";
		assert_eq!(extended(&mut stream, insert, &row).await.error, None);
	}
	run(&mut stream, "INSERT INTO dst (id) VALUES (1), (2)").await;
	let types = Types {
		label: column_type(&mut stream, "SELECT feel FROM m").await,
		list: column_type(&mut stream, "SELECT moods FROM m").await,
	};
	assert_ne!(types.label, types.list);
	(stream, types, shutdown)
}

/// What a write must have done: deleted row 1 of a table alone, named row 1 of `m` alone `x`
/// with a command tag, inserted row 11 into `dst` alone, or returned one row that is true.
enum Effect {
	Deleted(&'static str),
	Named(&'static str),
	Inserted,
	ReturnedTrue,
}

/// A write, the text its one parameter is bound to, whether that is a list of labels, and what
/// the write must have done.
type Case = (&'static str, &'static str, bool, Effect);

/// The ids of the rows of `table`, in order.
async fn ids(stream: &mut TcpStream, table: &str) -> Vec<String> {
	let answer = run(stream, &format!("SELECT id FROM {table} ORDER BY id")).await;
	answer.rows.into_iter().map(|row| row[0].clone().expect("an id")).collect()
}

/// Runs each case on a fresh server, and refuses those whose parameter is not announced as the
/// label or the list it is compared with, or which did not do what they must, naming them all.
async fn check(cases: &[Case]) {
	let mut failures = Vec::new();
	for (sql, value, list, effect) in cases {
		let (mut stream, types, shutdown) = seeded().await;
		let answer = extended(&mut stream, sql, &[value]).await;
		let expected = if *list {
			types.list
		} else {
			types.label
		};
		if let Some(error) = &answer.error {
			failures.push(format!("{sql}: refused: {error}"));
			shutdown.cancel();
			continue;
		}
		if answer.parameter_types != [expected] {
			failures
				.push(format!("{sql}: announced {:?}, not [{expected}]", answer.parameter_types));
		}
		match effect {
			Effect::Deleted(table) => {
				let left = ids(&mut stream, table).await;
				if answer.tag.as_deref() != Some("DELETE 1") || left != ["2"] {
					failures.push(format!("{sql}: tag {:?}, {table} holds {left:?}", answer.tag));
				}
			}
			Effect::Named(tag) => {
				let named = run(&mut stream, "SELECT id FROM m WHERE name = 'x'").await.rows;
				if answer.tag.as_deref() != Some(*tag) || named != [[Some("1".to_owned())]] {
					failures.push(format!("{sql}: tag {:?}, x names {named:?}", answer.tag));
				}
			}
			Effect::Inserted => {
				let held = ids(&mut stream, "dst").await;
				if answer.tag.as_deref() != Some("INSERT 0 1") || held != ["1", "2", "11"] {
					failures.push(format!("{sql}: tag {:?}, dst holds {held:?}", answer.tag));
				}
			}
			Effect::ReturnedTrue => {
				if answer.rows != [[Some("t".to_owned())]] {
					failures.push(format!("{sql}: returned {:?}", answer.rows));
				}
			}
		}
		shutdown.cancel();
	}
	assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[tokio::test]
async fn a_delete_reaches_the_rows_a_list_or_a_label_names() {
	check(&[
		("DELETE FROM m WHERE moods = $1", "{sad,ok}", true, Effect::Deleted("m")),
		("DELETE FROM m WHERE feel = $1", "sad", false, Effect::Deleted("m")),
		(
			"DELETE FROM dst USING m WHERE m.id = dst.id AND m.moods = $1",
			"{sad,ok}",
			true,
			Effect::Deleted("dst"),
		),
		(
			"DELETE FROM dst USING m WHERE m.id = dst.id AND m.feel = $1",
			"sad",
			false,
			Effect::Deleted("dst"),
		),
		(
			"WITH c AS (SELECT id FROM m WHERE feel = $1) DELETE FROM dst USING c \
			 WHERE dst.id = c.id",
			"sad",
			false,
			Effect::Deleted("dst"),
		),
	])
	.await;
}

#[tokio::test]
async fn an_update_reaches_the_rows_a_list_or_a_label_names() {
	check(&[
		("UPDATE m SET name = 'x' WHERE moods = $1", "{sad,ok}", true, Effect::Named("UPDATE 1")),
		("UPDATE m SET name = 'x' WHERE feel = $1", "sad", false, Effect::Named("UPDATE 1")),
		(
			"UPDATE m SET name = 'x' FROM dst WHERE dst.id = m.id AND m.moods = $1",
			"{sad,ok}",
			true,
			Effect::Named("UPDATE 1"),
		),
		(
			"UPDATE m SET name = 'x' FROM dst WHERE dst.id = m.id AND m.feel = $1",
			"sad",
			false,
			Effect::Named("UPDATE 1"),
		),
	])
	.await;
}

#[tokio::test]
async fn the_condition_of_a_conflict_update_reads_a_list_or_a_label() {
	check(&[
		(
			"INSERT INTO m (id, feel) VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET name = 'x' \
			 WHERE m.moods = $1",
			"{sad,ok}",
			true,
			Effect::Named("INSERT 0 1"),
		),
		(
			"INSERT INTO m (id, feel) VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET name = 'x' \
			 WHERE m.feel = $1",
			"sad",
			false,
			Effect::Named("INSERT 0 1"),
		),
	])
	.await;
}

#[tokio::test]
async fn the_query_of_an_insert_reads_a_list_or_a_label() {
	check(&[
		(
			"INSERT INTO dst (id) SELECT id + 10 FROM m WHERE moods = $1",
			"{sad,ok}",
			true,
			Effect::Inserted,
		),
		(
			"INSERT INTO dst (id) SELECT id + 10 FROM m WHERE feel = $1",
			"sad",
			false,
			Effect::Inserted,
		),
	])
	.await;
}

#[tokio::test]
async fn a_returned_comparison_reads_a_list_or_a_label() {
	check(&[
		(
			"UPDATE m SET name = 'x' WHERE id = 1 RETURNING (moods = $1) AS same",
			"{sad,ok}",
			true,
			Effect::ReturnedTrue,
		),
		(
			"DELETE FROM m WHERE id = 1 RETURNING (feel = $1) AS same",
			"sad",
			false,
			Effect::ReturnedTrue,
		),
		(
			"INSERT INTO m (id, feel) VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET name = 'x' \
			 RETURNING (moods = $1) AS same",
			"{sad,ok}",
			true,
			Effect::ReturnedTrue,
		),
	])
	.await;
}

#[tokio::test]
async fn the_query_of_an_insert_reads_a_list_through_a_derived_table_or_a_union() {
	check(&[
		(
			"INSERT INTO dst (id) SELECT id + 10 FROM (SELECT id FROM m WHERE moods = $1) s",
			"{sad,ok}",
			true,
			Effect::Inserted,
		),
		(
			"INSERT INTO dst (id) SELECT id + 10 FROM m WHERE id = 3 UNION \
			 SELECT id + 10 FROM m WHERE moods = $1",
			"{sad,ok}",
			true,
			Effect::Inserted,
		),
	])
	.await;
}

/// A parameter a write gives both a label and a list of labels, which PostgreSQL refuses, is
/// announced as the one the first value written gives it.
#[tokio::test]
async fn a_parameter_written_as_a_label_and_as_a_list_is_announced_as_the_first() {
	let mut failures = Vec::new();
	for (sql, value, list) in [
		("UPDATE m SET feel = $1, moods = $1 WHERE id = 3", "sad", false),
		("UPDATE m SET moods = $1, feel = $1 WHERE id = 3", "{sad}", true),
	] {
		let (mut stream, types, shutdown) = seeded().await;
		let answer = extended(&mut stream, sql, &[value]).await;
		let expected = if list {
			types.list
		} else {
			types.label
		};
		if answer.parameter_types != [expected] {
			failures
				.push(format!("{sql}: announced {:?}, not [{expected}]", answer.parameter_types));
		}
		shutdown.cancel();
	}
	assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
