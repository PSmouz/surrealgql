//! A `WITH` clause in front of an `INSERT`, `UPDATE` or `DELETE`, and the subqueries of the
//! expressions of a write, over the PostgreSQL wire as a driver sends them: through the extended
//! protocol, with the values bound as parameters.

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

/// The text of the field `tag` of an ErrorResponse.
fn error_field(payload: &[u8], tag: u8) -> String {
	payload
		.split(|byte| *byte == 0)
		.find(|field| field.first() == Some(&tag))
		.map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
		.unwrap_or_default()
}

/// The text of the `M` field of an ErrorResponse.
fn error_message(payload: &[u8]) -> String {
	error_field(payload, b'M')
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
	run_extended(stream, sql, params).await.map_err(|(_, message)| message)
}

/// [`extended`], where a failure is the SQLSTATE of its ErrorResponse and its message.
async fn run_extended(
	stream: &mut TcpStream,
	sql: &str,
	params: &[&str],
) -> Result<Vec<Row>, (String, String)> {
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
				b'E' => error = Some((error_field(&payload, b'C'), error_message(&payload))),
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

#[tokio::test]
async fn a_with_clause_in_front_of_an_update_is_read_by_its_condition() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE products (id SERIAL PRIMARY KEY, price FLOAT NOT NULL, cheap BOOLEAN NOT \
		 NULL DEFAULT false)",
		"INSERT INTO products (price) VALUES (10.5), (25.5), (32.5), (2.5), (4.5)",
	] {
		rows(&mut stream, sql, &[]).await;
	}

	let updated = rows(
		&mut stream,
		"WITH average_price AS (SELECT avg(price) AS value FROM products) UPDATE products SET \
		 cheap = $1 WHERE products.price < (SELECT * FROM average_price) RETURNING id",
		&["true"],
	)
	.await;
	assert_eq!(updated, texts(&[&["1"], &["4"], &["5"]]));
	assert_eq!(
		rows(&mut stream, "SELECT id FROM products WHERE cheap ORDER BY id", &[]).await,
		texts(&[&["1"], &["4"], &["5"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_with_clause_in_front_of_a_delete_is_read_by_its_condition() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE orders (id SERIAL PRIMARY KEY, amount INT NOT NULL)", &[])
		.await;
	rows(
		&mut stream,
		"INSERT INTO orders (amount) VALUES (10), (20), (20), (30), (30), (40), (40), (50)",
		&[],
	)
	.await;

	let deleted = rows(
		&mut stream,
		"WITH average_amount AS (SELECT avg(amount) AS value FROM orders) DELETE FROM orders \
		 WHERE orders.amount > (SELECT * FROM average_amount) RETURNING id",
		&[],
	)
	.await;
	assert_eq!(deleted, texts(&[&["6"], &["7"], &["8"]]));
	assert_eq!(rows(&mut stream, "SELECT count(*) FROM orders", &[]).await, texts(&[&["5"]]));
	shutdown.cancel();
}

#[tokio::test]
async fn a_with_clause_in_front_of_an_insert_is_read_by_its_values() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(
		&mut stream,
		"CREATE TABLE users (username TEXT NOT NULL, admin BOOLEAN NOT NULL DEFAULT false)",
		&[],
	)
	.await;

	let sql = "WITH user_count AS (SELECT count(*) AS value FROM users) INSERT INTO users \
	           (username, admin) VALUES ($1, ((SELECT * FROM user_count) = 0)) RETURNING admin";
	// The first user is the only one to find the table empty.
	assert_eq!(rows(&mut stream, sql, &["user1"]).await, texts(&[&["t"]]));
	assert_eq!(rows(&mut stream, sql, &["user2"]).await, texts(&[&["f"]]));
	assert_eq!(
		rows(&mut stream, "SELECT username, admin FROM users ORDER BY username", &[]).await,
		texts(&[&["user1", "t"], &["user2", "f"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_subquery_of_a_write_sees_the_table_as_the_statement_found_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE n (id INT PRIMARY KEY, v INT NOT NULL)", &[]).await;
	rows(&mut stream, "INSERT INTO n (id, v) VALUES (1, 1), (2, 2), (3, 3)", &[]).await;

	// The highest value is read once, before the rows move: every row below it is taken up to it.
	let updated = rows(
		&mut stream,
		"UPDATE n SET v = (SELECT max(v) FROM n) WHERE v < (SELECT max(v) FROM n) RETURNING id, v",
		&[],
	)
	.await;
	assert_eq!(updated, texts(&[&["1", "3"], &["2", "3"]]));
	shutdown.cancel();
}

#[tokio::test]
async fn membership_and_existence_subqueries_select_the_rows_of_a_write() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE a (id INT PRIMARY KEY, k INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE b (k INT)", &[]).await;
	rows(&mut stream, "INSERT INTO a (id, k) VALUES (1, 10), (2, 20), (3, 30), (4, NULL)", &[])
		.await;
	rows(&mut stream, "INSERT INTO b (k) VALUES (10), (30)", &[]).await;

	assert_eq!(
		rows(
			&mut stream,
			"WITH keep AS (SELECT k FROM b) DELETE FROM a WHERE k NOT IN (SELECT k FROM keep) \
			 RETURNING id",
			&[],
		)
		.await,
		texts(&[&["2"]])
	);
	assert_eq!(
		rows(&mut stream, "UPDATE a SET k = 0 WHERE k IN (SELECT k FROM b) RETURNING id", &[])
			.await,
		texts(&[&["1"], &["3"]])
	);
	// Nothing is deleted when the subquery finds no row.
	assert_eq!(
		rows(
			&mut stream,
			"DELETE FROM a WHERE EXISTS (SELECT 1 FROM b WHERE k > 100) RETURNING id",
			&[]
		)
		.await,
		Vec::<Vec<String>>::new()
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_scalar_subquery_of_a_write_is_null_for_no_row_and_an_error_for_several() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE s (id INT PRIMARY KEY, v INT)", &[]).await;
	rows(&mut stream, "INSERT INTO s (id, v) VALUES (1, 1), (2, 2)", &[]).await;

	// No row is NULL, which compares with nothing.
	assert_eq!(
		rows(
			&mut stream,
			"DELETE FROM s WHERE v = (SELECT v FROM s WHERE id = 99) RETURNING id",
			&[]
		)
		.await,
		Vec::<Vec<String>>::new()
	);
	let error =
		extended(&mut stream, "UPDATE s SET v = 0 WHERE v = (SELECT v FROM s) RETURNING id", &[])
			.await
			.expect_err("two rows are not a value");
	assert!(error.contains("more than one row"), "{error}");
	// The statement that failed changed nothing.
	assert_eq!(
		rows(&mut stream, "SELECT v FROM s ORDER BY id", &[]).await,
		texts(&[&["1"], &["2"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_subquery_that_reads_the_row_of_the_write_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY, k INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE u (k INT)", &[]).await;
	let refused =
		extended(&mut stream, "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)", &[])
			.await;
	let error = refused.expect_err("a subquery cannot read the row of the write it is in");
	assert!(error.contains("reads the row of the write"), "{error}");
	shutdown.cancel();
}

/// A subquery two levels below a table that the subquery of a write reads reads the column of
/// that table, with a value bound as a parameter in the subquery between them. PostgreSQL 18.4
/// answers the same statement with the rows 1 and 2 set to 1 and the row 3 left at 0.
#[tokio::test]
async fn a_subquery_nested_two_levels_in_a_write_reads_a_column_of_the_subquery_above_it() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE u (k INT, w INT)", &[]).await;
	rows(&mut stream, "INSERT INTO t (id, k, v) VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0)", &[]).await;
	rows(&mut stream, "INSERT INTO u (k, w) VALUES (1, 10), (2, 20), (3, 30)", &[]).await;
	let updated = rows(
		&mut stream,
		"UPDATE t SET v = (SELECT (SELECT count(*) FROM u i WHERE i.w > (SELECT o.w)) FROM u o \
		 WHERE o.k = $1::int) \
		 WHERE id IN (SELECT o.k FROM u o WHERE o.w < \
		 (SELECT max(i.w) FROM u i WHERE i.k > (SELECT o.k))) RETURNING id",
		&["2"],
	)
	.await;
	assert_eq!(updated.len(), 2, "{updated:?}");
	assert_eq!(
		rows(&mut stream, "SELECT id, v FROM t ORDER BY id", &[]).await,
		texts(&[&["1", "1"], &["2", "1"], &["3", "0"]])
	);
	shutdown.cancel();
}

/// The subquery of a write that is nested two levels deep reads no column of the row the write is
/// at, in the `SET` list and in the `WHERE` clause, and the statement that is refused changes
/// nothing. PostgreSQL 18.4 runs both statements, reading the column of each row.
#[tokio::test]
async fn a_subquery_nested_two_levels_in_a_write_that_reads_the_row_of_the_write_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE u (k INT, w INT)", &[]).await;
	rows(&mut stream, "INSERT INTO t (id, k, v) VALUES (1, 1, 0), (2, 2, 0)", &[]).await;
	rows(&mut stream, "INSERT INTO u (k, w) VALUES (1, 10), (2, 20)", &[]).await;
	for sql in [
		"UPDATE t SET v = (SELECT (SELECT o.w FROM u o WHERE o.k = t.k) FROM u p LIMIT 1)",
		"DELETE FROM t WHERE EXISTS (SELECT 1 FROM u o WHERE o.w > \
		 (SELECT max(i.w) FROM u i WHERE i.k = t.k))",
	] {
		let refused = extended(&mut stream, sql, &[]).await;
		let error = refused.expect_err(sql);
		assert!(error.contains("reads the row of the write it is in"), "{sql}: {error}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT id, v FROM t ORDER BY id", &[]).await,
		texts(&[&["1", "0"], &["2", "0"]])
	);
	shutdown.cancel();
}

/// PostgreSQL 18.4 refuses a subquery with the wrong number of columns as a syntax error (42601):
/// `subquery has too many columns` or `too few columns` for the subquery of an `IN`, and `subquery
/// must return only one column` for a value and for `ARRAY(...)`. `EXISTS` takes any number.
#[tokio::test]
async fn a_subquery_of_a_write_with_the_wrong_number_of_columns_is_a_syntax_error() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE u (k INT)", &[]).await;
	for (sql, message) in [
		("UPDATE t SET v = 1 WHERE k IN (SELECT k, k FROM u)", "subquery has too many columns"),
		("DELETE FROM t WHERE k NOT IN (SELECT k, k, k FROM u)", "subquery has too many columns"),
		("UPDATE t SET v = 1 WHERE k IN (SELECT FROM u)", "subquery has too few columns"),
		("DELETE FROM t WHERE k NOT IN (SELECT FROM u)", "subquery has too few columns"),
		("UPDATE t SET v = (SELECT k, k FROM u LIMIT 1)", "subquery must return only one column"),
		("UPDATE t SET v = (SELECT FROM u LIMIT 1)", "subquery must return only one column"),
		("UPDATE t SET v = ARRAY(SELECT k, k FROM u)", "subquery must return only one column"),
		(
			"INSERT INTO t (id, v) VALUES (1, (SELECT k, k FROM u))",
			"subquery must return only one column",
		),
	] {
		let (code, text) = run_extended(&mut stream, sql, &[]).await.expect_err(sql);
		assert_eq!(code, "42601", "{sql}: {text}");
		assert!(text.ends_with(message), "{sql}: {text}");
	}
	for sql in [
		"DELETE FROM t WHERE EXISTS (SELECT FROM u)",
		"DELETE FROM t WHERE EXISTS (SELECT k, k FROM u)",
	] {
		rows(&mut stream, sql, &[]).await;
	}
	shutdown.cancel();
}

/// The source of an `INSERT ... SELECT` is a read of one plain table, so a common table expression
/// it names is refused: it must not be read as the table that bears its name, nor inserted as no
/// row. A subquery in the source is refused in so many words.
#[tokio::test]
async fn an_insert_select_that_reads_a_common_table_expression_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE sink (id INT PRIMARY KEY, v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE c (id INT PRIMARY KEY, v INT)", &[]).await;
	rows(&mut stream, "INSERT INTO c (id, v) VALUES (99, 99)", &[]).await;

	for (sql, message) in [
		(
			"WITH c AS (SELECT 1 AS id, 5 AS v) INSERT INTO sink (id, v) SELECT id, v FROM c",
			"an INSERT ... SELECT that reads the common table expression \"c\"",
		),
		(
			"WITH d AS (SELECT 1 AS id, 5 AS v) INSERT INTO sink (id, v) SELECT id, v FROM d",
			"an INSERT ... SELECT that reads the common table expression \"d\"",
		),
		(
			"INSERT INTO sink (id, v) SELECT id, (SELECT max(v) FROM c) FROM c",
			"an INSERT ... SELECT whose SELECT holds a subquery",
		),
		(
			"INSERT INTO sink (id, v) SELECT id, v FROM c WHERE v IN (SELECT v FROM c)",
			"an INSERT ... SELECT whose SELECT holds a subquery",
		),
	] {
		let (code, text) = run_extended(&mut stream, sql, &[]).await.expect_err(sql);
		assert_eq!(code, "0A000", "{sql}: {text}");
		assert!(text.ends_with(message), "{sql}: {text}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT id FROM sink", &[]).await,
		Vec::<Vec<String>>::new(),
		"nothing was inserted"
	);
	// The source that is a table of the schema, with a common table expression unread, still runs.
	assert_eq!(
		rows(
			&mut stream,
			"WITH unread AS (SELECT 1 AS id) INSERT INTO sink (id, v) SELECT id, v FROM c RETURNING \
			 id, v",
			&[],
		)
		.await,
		texts(&[&["99", "99"]])
	);
	shutdown.cancel();
}

/// PostgreSQL evaluates a subquery where its value is read: one in a branch that is not taken, and
/// one that no row of the write reaches, fails nothing, though it answers several rows.
#[tokio::test]
async fn a_scalar_subquery_that_answers_several_rows_fails_a_write_only_where_it_is_read() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE rows_t (id INT PRIMARY KEY, v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE many (v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE empty_t (id INT PRIMARY KEY, v INT)", &[]).await;
	rows(&mut stream, "INSERT INTO many (v) VALUES (1), (2)", &[]).await;
	rows(&mut stream, "INSERT INTO rows_t (id, v) VALUES (1, 1), (2, 2)", &[]).await;

	assert_eq!(
		rows(
			&mut stream,
			"UPDATE rows_t SET v = CASE WHEN $1::boolean THEN (SELECT v FROM many) ELSE 10 END \
			 WHERE id = 1 RETURNING id, v",
			&["false"],
		)
		.await,
		texts(&[&["1", "10"]])
	);
	assert_eq!(
		rows(
			&mut stream,
			"DELETE FROM rows_t WHERE id = 2 AND CASE WHEN false THEN (SELECT v FROM many) = 1 \
			 ELSE true END RETURNING id",
			&[],
		)
		.await,
		texts(&[&["2"]])
	);
	assert_eq!(
		rows(&mut stream, "UPDATE empty_t SET v = (SELECT v FROM many) RETURNING id", &[]).await,
		Vec::<Vec<String>>::new()
	);
	// Where the value is read, several rows are an error, and the write changes nothing.
	let (code, text) = run_extended(
		&mut stream,
		"UPDATE rows_t SET v = CASE WHEN $1::boolean THEN (SELECT v FROM many) ELSE 10 END",
		&["true"],
	)
	.await
	.expect_err("the branch that is taken reads two rows");
	assert!(text.contains("more than one row"), "{text}");
	assert_eq!(code, "P0001", "{text}");
	assert_eq!(
		rows(&mut stream, "SELECT id, v FROM rows_t ORDER BY id", &[]).await,
		texts(&[&["1", "10"]])
	);
	shutdown.cancel();
}

/// PostgreSQL evaluates a common table expression once, so every subquery that reads it sees the
/// same row of a volatile one.
#[tokio::test]
async fn a_common_table_expression_read_twice_by_a_write_is_evaluated_once() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(
		&mut stream,
		"CREATE TABLE r (id INT PRIMARY KEY, a DOUBLE PRECISION, b DOUBLE PRECISION)",
		&[],
	)
	.await;
	rows(&mut stream, "INSERT INTO r (id, a, b) VALUES (1, 0, 0), (2, 0, 0), (3, 0, 0)", &[]).await;

	for (sql, id) in [
		(
			"WITH c AS (SELECT random() AS v) UPDATE r SET a = (SELECT v FROM c), b = (SELECT v FROM \
			 c) WHERE id = 1 RETURNING a = b",
			"1",
		),
		(
			"WITH c AS MATERIALIZED (SELECT random() AS v) UPDATE r SET a = (SELECT v FROM c) WHERE id \
			 = 2 AND (SELECT v FROM c) >= 0 RETURNING a = (SELECT v FROM c)",
			"2",
		),
		(
			"WITH c AS (SELECT random() AS v) DELETE FROM r WHERE id = 3 AND (SELECT v FROM c) = \
			 (SELECT v FROM c) RETURNING id",
			"3",
		),
	] {
		let found = rows(&mut stream, sql, &[]).await;
		let expected = if sql.contains("DELETE") {
			texts(&[&[id]])
		} else {
			texts(&[&["t"]])
		};
		assert_eq!(found, expected, "{sql}");
	}
	shutdown.cancel();
}

/// A reference that names the columns of the common table expression, `FROM c AS d(x)`, reads the
/// rows the statement holds as a reference that does not: the statement is described with the
/// common table expressions in scope for the values it assigns, and one row is seen by all.
#[tokio::test]
async fn a_common_table_expression_read_through_alias_lists_is_evaluated_once() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(
		&mut stream,
		"CREATE TABLE s (id INT PRIMARY KEY, a DOUBLE PRECISION, b DOUBLE PRECISION, n INT)",
		&[],
	)
	.await;
	rows(
		&mut stream,
		"INSERT INTO s (id, a, b, n) VALUES (1, 0, 0, 0), (2, 0, 0, 0), (3, 0, 0, 0)",
		&[],
	)
	.await;

	for (sql, expected) in [
		(
			"WITH c AS (SELECT random() AS v) UPDATE s SET a = (SELECT x FROM c AS d(x)), b = (SELECT x \
			 FROM c AS d(x)) WHERE id = 1 RETURNING a = b",
			"t",
		),
		(
			"WITH c AS (SELECT random() AS v) UPDATE s SET a = (SELECT v FROM c AS d), b = (SELECT x \
			 FROM c AS d(x)) WHERE id = 2 RETURNING a = b",
			"t",
		),
		(
			"WITH c AS (SELECT random() AS v, 7 AS w) UPDATE s SET a = (SELECT x FROM c AS d(x)), b = \
			 (SELECT v FROM c), n = (SELECT w FROM c AS d(x)) WHERE id = 3 RETURNING a = b AND n = 7",
			"t",
		),
		(
			"WITH c AS (SELECT random() AS v) INSERT INTO s (id, a, b) VALUES (4, (SELECT x FROM c AS \
			 d(x)), (SELECT x FROM c AS d(x))) RETURNING a = b",
			"t",
		),
		(
			"WITH c AS (SELECT random() AS v) DELETE FROM s WHERE id = 4 AND (SELECT x FROM c AS d(x)) \
			 = (SELECT x FROM c AS d(x)) RETURNING id",
			"4",
		),
	] {
		let found = rows(&mut stream, sql, &[]).await;
		assert_eq!(found, texts(&[&[expected]]), "{sql}");
	}
	shutdown.cancel();
}

/// The proposed values of `ON CONFLICT DO UPDATE ... WHERE` read subqueries as those of any other
/// `INSERT` do.
#[tokio::test]
async fn the_values_of_a_conditional_upsert_read_subqueries_over_the_wire() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	rows(&mut stream, "CREATE TABLE up (k INT PRIMARY KEY, v INT)", &[]).await;
	rows(&mut stream, "CREATE TABLE src (n INT)", &[]).await;
	rows(&mut stream, "INSERT INTO src (n) VALUES (7)", &[]).await;
	rows(&mut stream, "INSERT INTO up (k, v) VALUES (1, 5)", &[]).await;

	assert_eq!(
		rows(
			&mut stream,
			"INSERT INTO up (k, v) VALUES (1, (SELECT max(n) FROM src)) ON CONFLICT (k) DO UPDATE SET \
			 v = excluded.v WHERE up.v < 100 RETURNING k, v",
			&[],
		)
		.await,
		texts(&[&["1", "7"]])
	);
	// The condition does not hold, so the row is neither written nor returned.
	assert_eq!(
		rows(
			&mut stream,
			"INSERT INTO up (k, v) VALUES (1, (SELECT max(n) FROM src) + 1) ON CONFLICT (k) DO UPDATE \
			 SET v = excluded.v WHERE up.v > 100 RETURNING k, v",
			&[],
		)
		.await,
		Vec::<Vec<String>>::new()
	);
	assert_eq!(
		rows(
			&mut stream,
			"INSERT INTO up (k, v) VALUES (2, (SELECT max(n) FROM src)) ON CONFLICT (k) DO UPDATE SET \
			 v = excluded.v WHERE up.v < 100 RETURNING k, v",
			&[],
		)
		.await,
		texts(&[&["2", "7"]])
	);
	shutdown.cancel();
}
