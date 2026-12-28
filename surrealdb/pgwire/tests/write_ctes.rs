//! The `INSERT`, `UPDATE` and `DELETE` statements in the `WITH` clause of a `SELECT`, over the
//! PostgreSQL wire as a driver sends them: through the extended protocol, with the values bound as
//! parameters. The rows and the refusals are those of PostgreSQL 18.4 where the tests say so.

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

/// Bound on every network exchange, so a server that stops answering fails the test instead of
/// hanging it.
const IO_TIMEOUT: Duration = Duration::from_secs(10);

async fn start() -> (std::net::SocketAddr, CancellationToken) {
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
	.expect("start the postgres listener");
	(addr, shutdown)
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
				b'E' => panic!("the startup failed: {}", error_message(&payload)),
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

/// One field of an ErrorResponse, by its type byte.
fn error_field(payload: &[u8], kind: u8) -> String {
	payload
		.split(|byte| *byte == 0)
		.find(|field| field.first() == Some(&kind))
		.map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
		.unwrap_or_default()
}

/// The SQLSTATE and the message of an ErrorResponse, as `<SQLSTATE>: <message>`.
fn error_message(payload: &[u8]) -> String {
	format!("{}: {}", error_field(payload, b'C'), error_field(payload, b'M'))
}

type Row = Vec<Option<String>>;

/// A DataRow: the number of columns, then each as its length (-1 for NULL) and its text.
fn data_row(mut payload: &[u8]) -> Row {
	let columns = payload.get_i16();
	(0..columns)
		.map(|_| {
			let length = payload.get_i32();
			let length = usize::try_from(length).ok()?;
			let text = String::from_utf8_lossy(&payload[..length]).into_owned();
			payload.advance(length);
			Some(text)
		})
		.collect()
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
}

/// Runs `sql` through the extended protocol with the parameters bound in text format, and gives
/// its rows, or the message of its ErrorResponse. The connection stays usable after an error.
async fn extended(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Result<Vec<Row>, String> {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for param in params {
		bind.put_i32(param.len() as i32);
		bind.put_slice(param.as_bytes());
	}
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in
		[message(b'P', &parse), message(b'B', &bind), message(b'E', &execute), message(b'S', &[])]
	{
		stream.write_all(&packet).await.expect("send");
	}
	timeout(IO_TIMEOUT, async {
		let mut rows = Vec::new();
		let mut error = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'D' => rows.push(data_row(&payload)),
				b'E' => error = Some(error_message(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
		error.map_or(Ok(rows), Err)
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

/// The rows of `sql`, as text; a failure is a failed test.
async fn rows(stream: &mut TcpStream, sql: &str, params: &[&str]) -> Vec<Vec<String>> {
	let rows = extended(stream, sql, params).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
	rows.into_iter()
		.map(|row| row.into_iter().map(|cell| cell.unwrap_or_else(|| "NULL".into())).collect())
		.collect()
}

fn texts(rows: &[&[&str]]) -> Vec<Vec<String>> {
	rows.iter().map(|row| row.iter().map(|cell| (*cell).to_owned()).collect()).collect()
}

/// The type OIDs the server announces for the parameters of `sql`.
async fn described_parameters(stream: &mut TcpStream, sql: &str) -> Vec<i32> {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut describe = BytesMut::new();
	describe.put_u8(b'S');
	describe.put_u8(0);
	for packet in [message(b'P', &parse), message(b'D', &describe), message(b'S', &[])] {
		stream.write_all(&packet).await.expect("send");
	}
	timeout(IO_TIMEOUT, async {
		let mut oids = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b't' => {
					let mut body = payload.as_slice();
					let count = body.get_i16();
					oids = Some((0..count).map(|_| body.get_i32()).collect());
				}
				b'E' => panic!("`{sql}` was refused: {}", error_message(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
		oids.expect("a ParameterDescription")
	})
	.await
	.unwrap_or_else(|_| panic!("the server described `{sql}`"))
}

/// The command tag the server completes `sql` with.
async fn command_tag(stream: &mut TcpStream, sql: &str, params: &[&str]) -> String {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for param in params {
		bind.put_i32(param.len() as i32);
		bind.put_slice(param.as_bytes());
	}
	bind.put_i16(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in
		[message(b'P', &parse), message(b'B', &bind), message(b'E', &execute), message(b'S', &[])]
	{
		stream.write_all(&packet).await.expect("send");
	}
	timeout(IO_TIMEOUT, async {
		let mut tag = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'C' => {
					tag = Some(String::from_utf8_lossy(&payload[..payload.len() - 1]).into_owned());
				}
				b'E' => panic!("`{sql}` failed: {}", error_message(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
		tag.expect("a CommandComplete")
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

#[tokio::test]
async fn an_insert_in_the_with_clause_returns_the_rows_it_wrote() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL)", &[]).await;

	let insert = "WITH sq AS (INSERT INTO users (id, name) VALUES (DEFAULT, $1) RETURNING id, name) \
	              SELECT id, name FROM sq";
	assert_eq!(rows(&mut stream, insert, &["John"]).await, texts(&[&["1", "John"]]));
	assert_eq!(
		rows(
			&mut stream,
			"WITH sq AS (INSERT INTO users (id, name) VALUES (DEFAULT, $1) RETURNING id, name) \
			 SELECT id FROM sq",
			&["John"]
		)
		.await,
		texts(&[&["2"]])
	);
	assert_eq!(rows(&mut stream, insert, &["Jane"]).await, texts(&[&["3", "Jane"]]));
	assert_eq!(
		rows(
			&mut stream,
			"WITH sq AS (INSERT INTO users (id, name) VALUES (DEFAULT, $1) RETURNING id, name) \
			 SELECT name FROM sq",
			&["Jane"]
		)
		.await,
		texts(&[&["Jane"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, name FROM users ORDER BY id", &[]).await,
		texts(&[&["1", "John"], &["2", "John"], &["3", "Jane"], &["4", "Jane"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn an_update_in_the_with_clause_returns_the_rows_as_they_are_after_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(
		&mut stream,
		"CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL, age INT NOT NULL)",
		&[],
	)
	.await;
	rows(
		&mut stream,
		"INSERT INTO users (name, age) VALUES ($1, $2), ($3, $4)",
		&["John", "30", "Jane", "30"],
	)
	.await;

	let john = "WITH sq AS (UPDATE users SET age = $1 WHERE users.name = $2 RETURNING id, name, \
	            age) SELECT id, name, age FROM sq";
	assert_eq!(rows(&mut stream, john, &["25", "John"]).await, texts(&[&["1", "John", "25"]]));
	rows(&mut stream, "UPDATE users SET age = $1", &["30"]).await;
	assert_eq!(
		rows(
			&mut stream,
			"WITH sq AS (UPDATE users SET age = $1 WHERE users.name = $2 RETURNING id, name, age) \
			 SELECT age FROM sq",
			&["25", "John"]
		)
		.await,
		texts(&[&["25"]])
	);
	assert_eq!(
		rows(
			&mut stream,
			"WITH sq AS (UPDATE users SET age = $1 WHERE users.name = $2 RETURNING name, age) \
			 SELECT name, age FROM sq",
			&["20", "Jane"]
		)
		.await,
		texts(&[&["Jane", "20"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT name, age FROM users ORDER BY id", &[]).await,
		texts(&[&["John", "25"], &["Jane", "20"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_delete_in_the_with_clause_returns_the_rows_it_deleted() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL)", &[]).await;
	rows(&mut stream, "INSERT INTO users (name) VALUES ($1), ($2)", &["John", "Jane"]).await;

	assert_eq!(
		rows(
			&mut stream,
			"WITH sq AS (DELETE FROM users WHERE users.name = $1 RETURNING id, name) SELECT id, \
			 name FROM sq",
			&["John"]
		)
		.await,
		texts(&[&["1", "John"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, name FROM users ORDER BY id", &[]).await,
		texts(&[&["2", "Jane"]])
	);
	assert_eq!(
		rows(
			&mut stream,
			"WITH sq AS (DELETE FROM users WHERE users.name = $1 RETURNING id, name) SELECT name \
			 FROM sq",
			&["Jane"]
		)
		.await,
		texts(&[&["Jane"]])
	);
	assert!(rows(&mut stream, "SELECT id FROM users", &[]).await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_statement_runs_once_however_often_the_query_reads_it_and_runs_when_it_is_not_read() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE tags (id SERIAL PRIMARY KEY, label TEXT NOT NULL)", &[]).await;

	let twice = rows(
		&mut stream,
		"WITH sq AS (INSERT INTO tags (label) VALUES ($1) RETURNING id) SELECT x.id, y.id FROM sq x, \
		 sq y",
		&["a"],
	)
	.await;
	assert_eq!(twice, texts(&[&["1", "1"]]));
	assert_eq!(rows(&mut stream, "SELECT count(*) FROM tags", &[]).await, texts(&[&["1"]]));

	rows(
		&mut stream,
		"WITH unread AS (INSERT INTO tags (label) VALUES ($1) RETURNING id) SELECT 1",
		&["b"],
	)
	.await;
	rows(
		&mut stream,
		"WITH no_returning AS (INSERT INTO tags (label) VALUES ($1)) SELECT 1",
		&["c"],
	)
	.await;
	assert_eq!(
		rows(&mut stream, "SELECT label FROM tags ORDER BY id", &[]).await,
		texts(&[&["a"], &["b"], &["c"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_rows_of_a_statement_can_be_filtered_ordered_and_joined() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE items (id SERIAL PRIMARY KEY, n INT NOT NULL)", &[]).await;
	rows(&mut stream, "CREATE TABLE labels (id INT PRIMARY KEY, label TEXT NOT NULL)", &[]).await;
	rows(&mut stream, "INSERT INTO items (n) VALUES (1), (2), (3), (4)", &[]).await;
	rows(
		&mut stream,
		"INSERT INTO labels (id, label) VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four')",
		&[],
	)
	.await;

	assert_eq!(
		rows(
			&mut stream,
			"WITH moved AS (UPDATE items SET n = n * 10 WHERE n > $1 RETURNING id, n) SELECT id, n \
			 FROM moved WHERE n > 30 ORDER BY id DESC",
			&["1"]
		)
		.await,
		texts(&[&["4", "40"]])
	);
	assert_eq!(
		rows(
			&mut stream,
			"WITH moved AS (DELETE FROM items WHERE n >= $1 RETURNING id, n) SELECT l.label, \
			 moved.n FROM moved JOIN labels l ON l.id = moved.id ORDER BY moved.n",
			&["30"]
		)
		.await,
		texts(&[&["three", "30"], &["four", "40"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_statement_without_a_returning_list_is_refused_when_the_query_reads_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE refused (id SERIAL PRIMARY KEY, v INT)", &[]).await;
	let error = extended(
		&mut stream,
		"WITH sq AS (INSERT INTO refused (v) VALUES (1)) SELECT * FROM sq",
		&[],
	)
	.await
	.unwrap_err();
	assert_eq!(
		error,
		"0A000: unsupported statement: WITH query \"sq\" does not have a RETURNING clause"
	);
	assert!(rows(&mut stream, "SELECT id FROM refused", &[]).await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_statement_below_the_top_of_the_query_is_refused_without_running() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE nested (id INT PRIMARY KEY)", &[]).await;
	rows(&mut stream, "INSERT INTO nested (id) VALUES (1)", &[]).await;
	let error = extended(
		&mut stream,
		"WITH outer_cte AS (WITH sq AS (DELETE FROM nested RETURNING id) SELECT id FROM sq) SELECT \
		 id FROM outer_cte",
		&[],
	)
	.await
	.unwrap_err();
	assert!(error.starts_with("0A000: "), "{error}");
	assert_eq!(rows(&mut stream, "SELECT id FROM nested", &[]).await, texts(&[&["1"]]));
	shutdown.cancel();
}

#[tokio::test]
async fn several_statements_of_one_clause_run_in_order_and_the_select_joins_what_they_returned() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE a (id INT PRIMARY KEY, n INT NOT NULL)", &[]).await;
	rows(&mut stream, "CREATE TABLE b (id INT PRIMARY KEY, label TEXT NOT NULL)", &[]).await;
	rows(&mut stream, "INSERT INTO a (id, n) VALUES (1, 10), (2, 20)", &[]).await;

	assert_eq!(
		rows(
			&mut stream,
			"WITH ia AS (INSERT INTO a (id, n) VALUES (3, $1) RETURNING id, n), ub AS (INSERT INTO b \
			 (id, label) VALUES (3, $2) RETURNING id, label) SELECT ia.id, ia.n, ub.label FROM ia \
			 JOIN ub ON ia.id = ub.id",
			&["30", "three"]
		)
		.await,
		texts(&[&["3", "30", "three"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, n FROM a ORDER BY id", &[]).await,
		texts(&[&["1", "10"], &["2", "20"], &["3", "30"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, label FROM b ORDER BY id", &[]).await,
		texts(&[&["3", "three"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_statement_reads_the_queries_before_it_from_the_variables_that_hold_their_rows() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE a (id INT PRIMARY KEY, n INT NOT NULL)", &[]).await;
	rows(&mut stream, "CREATE TABLE b (id INT PRIMARY KEY, n INT NOT NULL)", &[]).await;
	rows(&mut stream, "INSERT INTO a (id, n) VALUES (1, 10), (2, 20), (3, 30)", &[]).await;
	rows(&mut stream, "INSERT INTO b (id, n) VALUES (2, 0), (3, 0), (4, 0)", &[]).await;

	// A query of the clause the statement reads through a subquery.
	assert_eq!(
		rows(
			&mut stream,
			"WITH p AS (SELECT id FROM a WHERE n >= $1), u AS (UPDATE a SET n = n + 1 WHERE id IN \
			 (SELECT id FROM p) RETURNING id, n, n * 2 AS dbl) SELECT id, n, dbl FROM u ORDER BY id",
			&["20"]
		)
		.await,
		texts(&[&["2", "21", "42"], &["3", "31", "62"]])
	);
	// The rows another statement of the clause returned.
	assert_eq!(
		rows(
			&mut stream,
			"WITH d AS (DELETE FROM a WHERE id = $1 RETURNING id), u AS (UPDATE b SET n = 1 WHERE id \
			 IN (SELECT id FROM d) RETURNING id, n) SELECT d.id, u.n FROM d JOIN u ON u.id = d.id",
			&["3"]
		)
		.await,
		texts(&[&["3", "1"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, n FROM a ORDER BY id", &[]).await,
		texts(&[&["1", "10"], &["2", "21"]])
	);
	assert_eq!(
		rows(&mut stream, "SELECT id, n FROM b ORDER BY id", &[]).await,
		texts(&[&["2", "0"], &["3", "1"], &["4", "0"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_statement_runs_to_the_end_however_few_rows_the_select_takes() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE gone (id INT PRIMARY KEY)", &[]).await;
	rows(&mut stream, "INSERT INTO gone (id) VALUES (1), (2), (3)", &[]).await;
	assert_eq!(
		rows(
			&mut stream,
			"WITH d AS (DELETE FROM gone RETURNING id) SELECT id FROM d ORDER BY id LIMIT 1",
			&[]
		)
		.await,
		texts(&[&["1"]])
	);
	assert_eq!(rows(&mut stream, "SELECT count(*) FROM gone", &[]).await, texts(&[&["0"]]));
	shutdown.cancel();
}

#[tokio::test]
async fn the_statement_completes_as_a_select_with_the_rows_the_select_answers() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE tagged (id SERIAL PRIMARY KEY, v INT NOT NULL)", &[]).await;
	assert_eq!(
		command_tag(
			&mut stream,
			"WITH i AS (INSERT INTO tagged (v) VALUES ($1), ($2) RETURNING id, v) SELECT id, v FROM i",
			&["1", "2"]
		)
		.await,
		"SELECT 2"
	);
	assert_eq!(
		command_tag(
			&mut stream,
			"WITH d AS (DELETE FROM tagged WHERE v > $1 RETURNING id) SELECT id FROM d",
			&["5"]
		)
		.await,
		"SELECT 0"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_parameters_of_a_statement_of_the_clause_are_typed_by_the_columns_they_are_written_to()
{
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(
		&mut stream,
		"CREATE TABLE typed (id SERIAL PRIMARY KEY, name TEXT NOT NULL, age INT, admin BOOLEAN)",
		&[],
	)
	.await;
	let text = 25;
	let int4 = 23;
	let boolean = 16;
	assert_eq!(
		described_parameters(
			&mut stream,
			"WITH sq AS (INSERT INTO typed (id, name) VALUES (DEFAULT, $1) RETURNING id, name) \
			 SELECT id, name FROM sq"
		)
		.await,
		[text]
	);
	assert_eq!(
		described_parameters(
			&mut stream,
			"WITH sq AS (UPDATE typed SET age = $1 WHERE typed.name = $2 RETURNING id, name, age) \
			 SELECT id, name, age FROM sq"
		)
		.await,
		[int4, text]
	);
	assert_eq!(
		described_parameters(
			&mut stream,
			"WITH sq AS (DELETE FROM typed WHERE typed.name = $1 AND typed.admin = $2 RETURNING id) \
			 SELECT id FROM sq WHERE id > $3"
		)
		.await,
		[text, boolean, int4]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_failure_after_a_statement_ran_leaves_nothing_written() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE atomic (id INT PRIMARY KEY)", &[]).await;
	let error = extended(
		&mut stream,
		"WITH i AS (INSERT INTO atomic (id) VALUES (1) RETURNING id) SELECT id / 0 FROM i",
		&[],
	)
	.await
	.unwrap_err();
	assert!(error.contains("zero"), "{error}");
	assert!(rows(&mut stream, "SELECT id FROM atomic", &[]).await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn the_rows_a_statement_returns_are_the_only_view_of_what_it_wrote() {
	// PostgreSQL shows every part of the statement the tables as they were before any of them ran,
	// which a statement that runs first cannot do: a part that reads a table another one wrote is
	// refused, and nothing runs.
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE snap (id INT PRIMARY KEY, n INT NOT NULL)", &[]).await;
	rows(&mut stream, "INSERT INTO snap (id, n) VALUES (1, 10), (2, 20)", &[]).await;
	for sql in [
		"WITH s AS (DELETE FROM snap WHERE id = 1 RETURNING id) SELECT count(*) FROM snap",
		"WITH s AS (UPDATE snap SET n = 99 WHERE id = 2 RETURNING id) SELECT n FROM snap WHERE id = 2",
		"WITH i AS (INSERT INTO snap (id, n) VALUES (3, 30) RETURNING id), c AS (SELECT count(*) AS n \
		 FROM snap) SELECT n FROM c",
		"WITH i AS (INSERT INTO snap (id, n) VALUES (3, 30) RETURNING id), u AS (UPDATE snap SET n = 0 \
		 RETURNING id) SELECT i.id, u.id FROM i, u",
	] {
		let error = extended(&mut stream, sql, &[]).await.unwrap_err();
		assert!(error.starts_with("0A000: "), "{sql}: {error}");
		assert!(error.contains("after a data-modifying WITH query wrote it"), "{sql}: {error}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT id, n FROM snap ORDER BY id", &[]).await,
		texts(&[&["1", "10"], &["2", "20"]])
	);
	// Another table, and the rows the statement returned, are what a select may read.
	rows(&mut stream, "CREATE TABLE other (id INT PRIMARY KEY)", &[]).await;
	rows(&mut stream, "INSERT INTO other (id) VALUES (5)", &[]).await;
	assert_eq!(
		rows(
			&mut stream,
			"WITH d AS (DELETE FROM snap WHERE id = 1 RETURNING id) SELECT d.id, (SELECT count(*) FROM \
			 other) FROM d",
			&[]
		)
		.await,
		texts(&[&["1", "1"]])
	);
	shutdown.cancel();
}
