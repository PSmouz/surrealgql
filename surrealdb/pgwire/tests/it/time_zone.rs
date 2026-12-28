//! The session `TimeZone`, as far as a `timestamptz` is concerned: `SET TIME ZONE` with a number
//! of hours is kept in the form `SHOW TimeZone` prints, the text of a `timestamptz` is the
//! wall-clock time of that zone followed by its offset, and the text of a `timestamptz` parameter
//! that has no offset is a time of that zone. The statements are the ones an ORM sends: Parse with
//! no parameter type, Bind with text.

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

/// What the server answered to one request: the label of each column, the text of each cell of each
/// row, the lines of a `COPY ... TO STDOUT`, the value each `ParameterStatus` reported, and the
/// SQLSTATE and message of its error.
#[derive(Default)]
struct Answer {
	columns: Vec<String>,
	rows: Vec<Vec<Option<String>>>,
	copied: Vec<String>,
	statuses: Vec<(String, String)>,
	error: Option<(String, String)>,
}

/// Reads the replies to one request, up to its `ReadyForQuery`.
async fn collect(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut answer = Answer::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'T' => {
					let count = cur.get_i16();
					for _ in 0..count {
						answer.columns.push(cstring(&mut cur));
						// The table, the attribute, the type, its size and modifier, the format.
						cur.advance(18);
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
				b'd' => answer.copied.push(String::from_utf8_lossy(&payload).into_owned()),
				b'S' => {
					let name = cstring(&mut cur);
					let value = cstring(&mut cur);
					answer.statuses.push((name, value));
				}
				b'E' => {
					let (mut code, mut message) = (String::new(), String::new());
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						match field {
							b'C' => code = value,
							b'M' => message = value,
							_ => {}
						}
					}
					answer.error = Some((code, message));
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

/// Runs `sql` as a simple query and answers what the server said.
async fn attempt(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	collect(stream, sql).await
}

/// Runs `sql` as a simple query, which must succeed, and answers its rows.
async fn run(stream: &mut TcpStream, sql: &str) -> Answer {
	let answer = attempt(stream, sql).await;
	assert_eq!(answer.error, None, "{sql}");
	answer
}

/// Parses `sql` with no parameter type, binds the text `params` and executes it, and answers
/// what the server said.
async fn extended(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Answer {
	exchange(stream, sql, params, false).await
}

/// [`extended`], asking the server to describe the portal before it executes it.
async fn described(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Answer {
	exchange(stream, sql, params, true).await
}

async fn exchange(stream: &mut TcpStream, sql: &str, params: &[&str], describe: bool) -> Answer {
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

	if describe {
		request.put_slice(&[b'D', 0, 0, 0, 6, b'P', 0]);
	}
	request.put_slice(&[b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("extended request");
	let answer = collect(stream, sql).await;
	assert_eq!(answer.error, None, "{sql}");
	answer
}

/// [`extended`] for a request that the server may refuse: the answer is returned with its error.
async fn extended_attempt(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Answer {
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

fn cell(text: &str) -> Vec<Option<String>> {
	vec![Some(text.to_owned())]
}

async fn show(stream: &mut TcpStream) -> String {
	let answer = run(stream, "SHOW timezone").await;
	answer.rows[0][0].clone().expect("a value")
}

async fn seed(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE events (id serial PRIMARY KEY, at timestamp(6) with time zone NOT NULL)",
	)
	.await;
}

/// What a client that sets a zone, writes an instant spelled in another zone and reads it back
/// sees.
#[tokio::test]
async fn a_timestamptz_is_read_back_in_the_session_zone() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	run(&mut stream, "SET TIME ZONE '-10'").await;

	extended(
		&mut stream,
		"INSERT INTO events (at) VALUES ($1)",
		&["2022-01-01 00:00:00.123456-1000"],
	)
	.await;
	let answer = run(&mut stream, "SELECT id, at FROM events").await;
	assert_eq!(
		answer.rows,
		[[Some("1".to_owned()), Some("2022-01-01 00:00:00.123456-10".to_owned())]]
	);
	let answer = extended(&mut stream, "SELECT at FROM events", &[]).await;
	assert_eq!(answer.rows, [cell("2022-01-01 00:00:00.123456-10")]);

	for (setting, expected) in [
		("'+5.5'", "2022-01-01 15:30:00.123456+05:30"),
		("5", "2022-01-01 15:00:00.123456+05"),
		("'UTC'", "2022-01-01 10:00:00.123456+00"),
		("'-3'", "2022-01-01 07:00:00.123456-03"),
		("DEFAULT", "2022-01-01 10:00:00.123456+00"),
	] {
		run(&mut stream, &format!("SET TIME ZONE {setting}")).await;
		let answer = run(&mut stream, "SELECT at FROM events").await;
		assert_eq!(answer.rows, [cell(expected)], "{setting}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn copy_to_stdout_writes_a_timestamptz_in_the_session_zone() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	run(&mut stream, "SET TIME ZONE '-10'").await;
	extended(&mut stream, "INSERT INTO events (at) VALUES ($1)", &["2022-01-01 10:00:00+00"]).await;

	let answer = run(&mut stream, "COPY events (at) TO STDOUT").await;
	assert_eq!(answer.copied, ["2022-01-01 00:00:00-10\n"]);
	shutdown.cancel();
}

#[tokio::test]
async fn the_time_zone_is_shown_as_postgresql_shows_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	assert_eq!(show(&mut stream).await, "UTC");

	for (setting, shown) in [
		("'-10'", "<-10>+10"),
		("-7", "<-07>+07"),
		("3.5", "<+03:30>-03:30"),
		("'+5.5'", "<+05:30>-05:30"),
		("0", "<+00>-00"),
		("'utc'", "UTC"),
		("'gmt'", "GMT"),
		// A zone of the time zone database is kept in the spelling of the database.
		("'Asia/Tokyo'", "Asia/Tokyo"),
		("'AMERICA/NEW_YORK'", "America/New_York"),
		("'asia/tokyo'", "Asia/Tokyo"),
		("\"europe/london\"", "Europe/London"),
		("'America/Argentina/Buenos_Aires'", "America/Argentina/Buenos_Aires"),
		("'EST5EDT'", "EST5EDT"),
		// A POSIX zone with no daylight saving rule is kept in capitals.
		("'utc+5'", "UTC+5"),
		("'<+03>-3'", "<+03>-3"),
	] {
		let answer = run(&mut stream, &format!("SET TIME ZONE {setting}")).await;
		assert_eq!(show(&mut stream).await, shown, "{setting}");
		// The client is told of the new value, in the same form.
		assert_eq!(
			answer.statuses.last(),
			Some(&("TimeZone".to_owned(), shown.to_owned())),
			"{setting}"
		);
	}
	run(&mut stream, "SET timezone = '-10'").await;
	assert_eq!(show(&mut stream).await, "<-10>+10");
	run(&mut stream, "RESET timezone").await;
	assert_eq!(show(&mut stream).await, "UTC");
	shutdown.cancel();
}

/// The column of the answer to `SHOW` is labelled with the name of the parameter as PostgreSQL
/// names it, whatever the statement spells, because a client reads the value by that field
/// (`rows[0].TimeZone`). A client that reads a zone to put it back and finds no such field puts
/// back an empty text, which is no zone.
#[tokio::test]
async fn show_labels_its_answer_with_the_name_of_the_parameter() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for (statement, label) in [
		("SHOW timezone", "TimeZone"),
		("SHOW TIME ZONE", "TimeZone"),
		("SHOW TimeZone", "TimeZone"),
		("SHOW datestyle", "DateStyle"),
		("SHOW server_version", "server_version"),
	] {
		let answer = run(&mut stream, statement).await;
		assert_eq!(answer.columns, [label], "{statement}");
		// The description of the portal says the same before the row is sent.
		let answer = described(&mut stream, statement, &[]).await;
		assert_eq!(
			answer.columns.first().map(String::as_str),
			Some(label),
			"{statement} described"
		);
		assert!(answer.columns.iter().all(|column| column == label), "{statement} described");
	}
	let answer = attempt(&mut stream, "SET TIME ZONE ''").await;
	assert_eq!(
		answer.error,
		Some(("22023".to_owned(), "invalid value for parameter \"TimeZone\": \"\"".to_owned()))
	);
	shutdown.cancel();
}

#[tokio::test]
async fn an_offset_of_a_week_or_more_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "SET TIME ZONE '-10'").await;

	for setting in ["168", "-168", "1000"] {
		let answer = attempt(&mut stream, &format!("SET TIME ZONE '{setting}'")).await;
		assert_eq!(
			answer.error,
			Some((
				"22023".to_owned(),
				format!("invalid value for parameter \"TimeZone\": \"{setting}\"")
			)),
			"{setting}"
		);
		assert_eq!(show(&mut stream).await, "<-10>+10", "the zone is kept after {setting}");
	}
	run(&mut stream, "SET TIME ZONE '167.99999'").await;
	assert_eq!(show(&mut stream).await, "<+167:59:59>-167:59:59");
	shutdown.cancel();
}

#[tokio::test]
async fn a_timestamptz_parameter_with_no_offset_is_a_time_of_the_session_zone() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE moments (id serial PRIMARY KEY, at timestamptz, ats timestamptz[])",
	)
	.await;
	run(&mut stream, "SET TIME ZONE '-10'").await;

	let insert = "INSERT INTO moments (at, ats) VALUES ($1, $2)";
	extended(
		&mut stream,
		insert,
		&["2022-01-01 00:00:00", r#"{"2022-01-01 00:00:00","2022-01-01 00:00:00+00"}"#],
	)
	.await;
	// The clocks of the session zone: ten hours behind, so ten in the morning in UTC. An offset
	// written in the text is the offset.
	run(&mut stream, "SET TIME ZONE 'UTC'").await;
	let answer = run(&mut stream, "SELECT at, ats FROM moments").await;
	assert_eq!(
		answer.rows,
		[[
			Some("2022-01-01 10:00:00+00".to_owned()),
			Some(r#"{"2022-01-01 10:00:00+00","2022-01-01 00:00:00+00"}"#.to_owned())
		]]
	);
	shutdown.cancel();
}

/// A `timestamptz` text of the era BC is read from the clocks it spells, those of its offset or of
/// the session zone, and a move to another year or from BC to AD follows the calendar. The
/// answers are the ones PostgreSQL 17 gives.
#[tokio::test]
async fn a_bc_timestamptz_parameter_is_read_from_the_clocks_it_spells() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE moments (id serial PRIMARY KEY, at timestamptz)").await;

	let insert = "INSERT INTO moments (at) VALUES ($1)";
	for (zone, text, in_utc) in [
		("2", "0001-01-01 01:00:00 BC", "0002-12-31 23:00:00+00 BC"),
		("2", "0002-01-01 00:30:00 BC", "0003-12-31 22:30:00+00 BC"),
		("2", "0045-03-15 12:00:00 BC", "0045-03-15 10:00:00+00 BC"),
		("-10", "0001-12-31 23:59:59 BC", "0001-01-01 09:59:59+00"),
		("UTC", "0001-01-01 01:00:00+02 BC", "0002-12-31 23:00:00+00 BC"),
		("UTC", "0001-12-31 23:00:00-02 BC", "0001-01-01 01:00:00+00"),
		("'Europe/Paris'", "0001-01-01 01:00:00 BC", "0001-01-01 00:50:39+00 BC"),
		("'America/New_York'", "0001-12-31 23:59:59 BC", "0001-01-01 04:56:01+00"),
		("UTC", "0001-02-29 12:00:00 BC", "0001-02-29 12:00:00+00 BC"),
		("2", "0001-01-01 00:00:00", "0001-12-31 22:00:00+00 BC"),
	] {
		run(&mut stream, "DELETE FROM moments").await;
		run(&mut stream, &format!("SET TIME ZONE {}", quoted(zone))).await;
		extended(&mut stream, insert, &[text]).await;
		run(&mut stream, "SET TIME ZONE 'UTC'").await;
		let answer = run(&mut stream, "SELECT at FROM moments").await;
		assert_eq!(answer.rows, [cell(in_utc)], "{text} in {zone}");
	}

	// The instant is shown in the session zone as it is read from the parameter.
	run(&mut stream, "SET TIME ZONE 2").await;
	let answer = extended(&mut stream, "SELECT $1::timestamptz", &["0001-01-01 01:00:00 BC"]).await;
	assert_eq!(answer.rows, [cell("0001-01-01 01:00:00+02 BC")]);
	run(&mut stream, "SET TIME ZONE 'Europe/Paris'").await;
	let answer = extended(&mut stream, "SELECT $1::timestamptz", &["0001-01-01 01:00:00 BC"]).await;
	assert_eq!(answer.rows, [cell("0001-01-01 01:00:00+00:09:21 BC")]);

	// The calendar has no year 0, and 4 BC has no 29 February: the texts are refused and write
	// nothing.
	run(&mut stream, "SET TIME ZONE 'UTC'").await;
	run(&mut stream, "DELETE FROM moments").await;
	for text in ["0000-01-01 00:00:00 BC", "0004-02-29 12:00:00 BC"] {
		let answer = extended_attempt(&mut stream, insert, &[text]).await;
		assert!(answer.error.is_some(), "{text} is refused");
	}
	let answer = run(&mut stream, "SELECT count(*) FROM moments").await;
	assert_eq!(answer.rows, [cell("0")]);
	shutdown.cancel();
}

/// A session zone as `SET TIME ZONE` takes it: a name is quoted, a number of hours is not.
fn quoted(zone: &str) -> String {
	if zone.starts_with('\'') || zone.parse::<f64>().is_ok() {
		zone.to_owned()
	} else {
		format!("'{zone}'")
	}
}

#[tokio::test]
async fn set_local_changes_the_zone_until_the_transaction_ends() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	extended(&mut stream, "INSERT INTO events (at) VALUES ($1)", &["2022-01-01 10:00:00+00"]).await;

	run(&mut stream, "BEGIN").await;
	run(&mut stream, "SET LOCAL TIME ZONE '-10'").await;
	let answer = run(&mut stream, "SELECT at FROM events").await;
	assert_eq!(answer.rows, [cell("2022-01-01 00:00:00-10")]);
	run(&mut stream, "COMMIT").await;
	let answer = run(&mut stream, "SELECT at FROM events").await;
	assert_eq!(answer.rows, [cell("2022-01-01 10:00:00+00")]);
	shutdown.cancel();
}

/// A `timestamp` has no zone: the session zone moves neither what is written nor what is read.
#[tokio::test]
async fn a_timestamp_without_time_zone_is_not_moved() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE clocks (id serial PRIMARY KEY, at timestamp)").await;
	run(&mut stream, "SET TIME ZONE '-10'").await;
	extended(&mut stream, "INSERT INTO clocks (at) VALUES ($1)", &["2022-01-01 00:00:00"]).await;

	let answer = run(&mut stream, "SELECT at FROM clocks").await;
	assert_eq!(answer.rows, [cell("2022-01-01 00:00:00")]);
	shutdown.cancel();
}

/// What a client that works in a named zone sees, as PostgreSQL 17 shows it: the offset is the one
/// in force at each instant. The clocks of New York skip 02:00 to 02:59:59 on 10 March 2024 and
/// show 01:00 to 01:59:59 twice on 3 November, and a text with no offset is a time of the zone.
#[tokio::test]
async fn a_timestamptz_is_written_and_read_in_a_named_zone_with_the_offset_in_force() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	run(&mut stream, "SET TIME ZONE 'america/new_york'").await;
	assert_eq!(show(&mut stream).await, "America/New_York");

	for text in [
		"2024-03-10 02:30:00",
		"2024-11-03 01:30:00",
		"2024-07-04 12:00:00+00",
		"2024-01-15 12:00:00",
	] {
		extended(&mut stream, "INSERT INTO events (at) VALUES ($1)", &[text]).await;
	}
	for (zone, expected) in [
		(
			"America/New_York",
			[
				"2024-03-10 03:30:00-04",
				"2024-11-03 01:30:00-05",
				"2024-07-04 08:00:00-04",
				"2024-01-15 12:00:00-05",
			],
		),
		(
			"Asia/Tokyo",
			[
				"2024-03-10 16:30:00+09",
				"2024-11-03 15:30:00+09",
				"2024-07-04 21:00:00+09",
				"2024-01-16 02:00:00+09",
			],
		),
		(
			"Europe/London",
			[
				"2024-03-10 07:30:00+00",
				"2024-11-03 06:30:00+00",
				"2024-07-04 13:00:00+01",
				"2024-01-15 17:00:00+00",
			],
		),
		(
			"UTC",
			[
				"2024-03-10 07:30:00+00",
				"2024-11-03 06:30:00+00",
				"2024-07-04 12:00:00+00",
				"2024-01-15 17:00:00+00",
			],
		),
	] {
		run(&mut stream, &format!("SET TIME ZONE '{zone}'")).await;
		let expected: Vec<_> = expected.iter().map(|text| cell(text)).collect();
		let answer = run(&mut stream, "SELECT at FROM events ORDER BY id").await;
		assert_eq!(answer.rows, expected, "{zone}");
		let answer = extended(&mut stream, "SELECT at FROM events ORDER BY id", &[]).await;
		assert_eq!(answer.rows, expected, "{zone} by the extended protocol");
		let answer = run(&mut stream, "COPY events (at) TO STDOUT").await;
		let lines: Vec<_> =
			expected.iter().map(|row| format!("{}\n", row[0].as_ref().unwrap())).collect();
		assert_eq!(answer.copied, lines, "{zone} by COPY");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_array_of_timestamptz_parameters_is_read_in_a_named_zone() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE moments (id serial PRIMARY KEY, ats timestamptz[])").await;
	run(&mut stream, "SET TIME ZONE 'America/New_York'").await;
	extended(
		&mut stream,
		"INSERT INTO moments (ats) VALUES ($1)",
		&[r#"{"2024-03-10 02:30:00","2024-03-10 02:30:00+00"}"#],
	)
	.await;

	let answer = run(&mut stream, "SELECT ats FROM moments").await;
	assert_eq!(answer.rows, [cell(r#"{"2024-03-10 03:30:00-04","2024-03-09 21:30:00-05"}"#)]);
	run(&mut stream, "SET TIME ZONE 'UTC'").await;
	let answer = run(&mut stream, "SELECT ats FROM moments").await;
	assert_eq!(answer.rows, [cell(r#"{"2024-03-10 07:30:00+00","2024-03-10 02:30:00+00"}"#)]);
	shutdown.cancel();
}

/// A setting that names no zone this listener can compute is refused, with the SQLSTATE and the
/// message PostgreSQL gives where it refuses it too, and the session keeps the zone it had.
#[tokio::test]
async fn a_zone_that_cannot_be_used_is_refused_and_the_zone_is_kept() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "SET TIME ZONE 'America/New_York'").await;

	let invalid = |value: &str| {
		("22023".to_owned(), format!("invalid value for parameter \"TimeZone\": \"{value}\""))
	};
	for (setting, refusal) in [
		("Foo/Bar", invalid("Foo/Bar")),
		("Asia/Tokio", invalid("Asia/Tokio")),
		("America/New York", invalid("America/New York")),
		("America/New_York ", invalid("America/New_York ")),
		("PST", invalid("PST")),
		("", invalid("")),
		(
			"ABC-5:30:15",
			("22023".to_owned(), "time zone \"ABC-5:30:15\" appears to use leap seconds".to_owned()),
		),
		(
			"PST8PDT,M3.2.0,M11.1.0",
			(
				"0A000".to_owned(),
				"time zone \"PST8PDT,M3.2.0,M11.1.0\" has a daylight saving rule, which is not supported"
					.to_owned(),
			),
		),
	] {
		let answer = attempt(&mut stream, &format!("SET TIME ZONE '{setting}'")).await;
		assert_eq!(answer.error, Some(refusal), "{setting:?}");
		assert_eq!(show(&mut stream).await, "America/New_York", "the zone is kept after {setting:?}");
	}

	// The same refusal, whichever way the setting is written.
	for statement in [
		"SET timezone = 'Foo/Bar'",
		"SET SESSION TIME ZONE 'Foo/Bar'",
		"SET LOCAL TIME ZONE 'Foo/Bar'",
	] {
		let answer = attempt(&mut stream, statement).await;
		assert_eq!(answer.error, Some(invalid("Foo/Bar")), "{statement}");
	}
	assert_eq!(show(&mut stream).await, "America/New_York");
	shutdown.cancel();
}

#[tokio::test]
async fn set_local_of_a_named_zone_lasts_until_the_transaction_ends() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	extended(&mut stream, "INSERT INTO events (at) VALUES ($1)", &["2024-07-04 12:00:00+00"]).await;

	run(&mut stream, "BEGIN").await;
	run(&mut stream, "SET LOCAL TIME ZONE 'Asia/Tokyo'").await;
	assert_eq!(show(&mut stream).await, "Asia/Tokyo");
	let answer = run(&mut stream, "SELECT at FROM events").await;
	assert_eq!(answer.rows, [cell("2024-07-04 21:00:00+09")]);
	run(&mut stream, "COMMIT").await;
	assert_eq!(show(&mut stream).await, "UTC");
	let answer = run(&mut stream, "SELECT at FROM events").await;
	assert_eq!(answer.rows, [cell("2024-07-04 12:00:00+00")]);
	shutdown.cancel();
}
