//! A value bound in the `ORDER BY` inside the call of an aggregate: the statement is described with
//! the type the sort key gives the parameter, and the value, which every driver sends as text, is
//! read as a value of that type.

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

/// The OID of `integer` (`int4`), `bigint` (`int8`), `text`, `double precision` (`float8`) and
/// `numeric`.
const INT4: u32 = 23;
const INT8: u32 = 20;
const TEXT: u32 = 25;
const FLOAT8: u32 = 701;
const NUMERIC: u32 = 1700;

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
				b'E' => panic!("the startup failed: {:?}", error_fields(&payload)),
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

/// The SQLSTATE (`C`) and the message (`M`) of an ErrorResponse.
fn error_fields(payload: &[u8]) -> (String, String) {
	let field = |tag: u8| {
		payload
			.split(|byte| *byte == 0)
			.find(|field| field.first() == Some(&tag))
			.map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
			.unwrap_or_default()
	};
	(field(b'C'), field(b'M'))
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

/// The OIDs of a ParameterDescription.
fn parameter_oids(mut payload: &[u8]) -> Vec<u32> {
	let count = payload.get_i16();
	(0..count).map(|_| payload.get_u32()).collect()
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
}

/// Runs `sql` in the simple protocol and gives the SQLSTATE of its ErrorResponse, if it has one.
async fn simple(stream: &mut TcpStream, sql: &str) -> Result<(), String> {
	let mut body = BytesMut::new();
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	stream.write_all(&message(b'Q', &body)).await.expect("send");
	timeout(IO_TIMEOUT, async {
		let mut error = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'E' => error = Some(error_fields(&payload).0),
				b'Z' => break,
				_ => {}
			}
		}
		error.map_or(Ok(()), Err)
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

/// The types of the parameters of `sql`, as a client is told them by describing the statement
/// before it binds any value, and so before any type is declared for them.
async fn described_parameters(stream: &mut TcpStream, sql: &str) -> Result<Vec<u32>, String> {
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
		let mut error = None;
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b't' => oids = Some(parameter_oids(&payload)),
				b'E' => error = Some(error_fields(&payload).0),
				b'Z' => break,
				_ => {}
			}
		}
		match (error, oids) {
			(Some(code), _) => Err(code),
			(None, oids) => Ok(oids.expect("a ParameterDescription")),
		}
	})
	.await
	.unwrap_or_else(|_| panic!("the server described `{sql}`"))
}

/// Runs `sql` through the extended protocol with the parameters bound in text format and of no
/// declared type, and gives its rows, or the SQLSTATE of its ErrorResponse. The connection stays
/// usable after an error.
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
	for text in params {
		bind.put_i32(text.len() as i32);
		bind.put_slice(text.as_bytes());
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
				b'E' => error = Some(error_fields(&payload).0),
				b'Z' => break,
				_ => {}
			}
		}
		error.map_or(Ok(rows), Err)
	})
	.await
	.unwrap_or_else(|_| panic!("the server answered `{sql}`"))
}

/// The one value of a query of one row of one column.
fn only(rows: Result<Vec<Row>, String>) -> Result<Option<String>, String> {
	rows.map(|rows| {
		assert_eq!(rows.len(), 1, "one row");
		rows.into_iter().next().and_then(|mut row| row.remove(0))
	})
}

/// `t(id, name, rank)` with the ranks 30, 10 and 20.
async fn with_table(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE t (id integer PRIMARY KEY, name text, rank integer)",
		"INSERT INTO t (id, name, rank) VALUES (1, 'a', 30), (2, 'b', 10), (3, 'c', 20)",
	] {
		assert_eq!(simple(stream, sql).await, Ok(()), "{sql}");
	}
}

/// A parameter of a sort key that adds to, subtracts from or multiplies a column is the type of the
/// column, as it is where the same expression is the `ORDER BY` of the query.
#[tokio::test]
async fn a_parameter_in_the_sort_key_of_an_aggregate_is_described_as_the_type_of_its_operand() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_table(&mut stream).await;
	for (sql, oids) in [
		("SELECT name FROM t ORDER BY rank + $1", vec![INT4]),
		("SELECT array_agg(name ORDER BY rank + $1) FROM t", vec![INT4]),
		("SELECT array_agg(name ORDER BY $1 * rank DESC) FROM t", vec![INT4]),
		("SELECT string_agg(name, ',' ORDER BY rank - $1 NULLS FIRST) FROM t", vec![INT4]),
		("SELECT json_agg(name ORDER BY abs(rank + $1)) FROM t", vec![INT4]),
		("SELECT array_agg(name ORDER BY name || $1) FROM t", vec![TEXT]),
		("SELECT name, array_agg(id ORDER BY rank + $1) FROM t GROUP BY name", vec![INT4]),
		("SELECT sum(rank ORDER BY rank + $1) FILTER (WHERE rank > $2) FROM t", vec![INT4, INT4]),
		("SELECT array_agg(name ORDER BY rank + $2) FROM t WHERE id > $1", vec![INT4, INT4]),
	] {
		assert_eq!(described_parameters(&mut stream, sql).await, Ok(oids), "{sql}");
	}
	shutdown.cancel();
}

/// The tables a subquery reads: `t`, `t8`, `tn`, `tt` and `tf` with the same columns and a `rank`
/// of an integer, a bigint, a numeric, a text and a double precision, and `ou`, whose `kk` is a
/// bigint.
async fn with_subquery_tables(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE t8 (id integer PRIMARY KEY, name text, rank bigint)",
		"CREATE TABLE tn (id integer PRIMARY KEY, name text, rank numeric)",
		"CREATE TABLE tt (id integer PRIMARY KEY, name text, rank text)",
		"CREATE TABLE tf (id integer PRIMARY KEY, name text, rank double precision)",
		"CREATE TABLE ou (id integer PRIMARY KEY, k integer, kk bigint)",
	] {
		assert_eq!(simple(stream, sql).await, Ok(()), "{sql}");
	}
}

/// A parameter in the sort key of an aggregate in a subquery is described as the type PostgreSQL
/// 18.4 announces for it: the type of the column the key combines it with, whether the subquery
/// stands alone, in another subquery, correlated with the query around it or in a clause of it.
#[tokio::test]
async fn a_parameter_in_the_sort_key_of_an_aggregate_in_a_subquery_is_described_as_postgresql_does()
{
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_table(&mut stream).await;
	with_subquery_tables(&mut stream).await;
	for (sql, oids) in [
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t)", vec![INT4]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8)", vec![INT8]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM tn)", vec![NUMERIC]),
		("SELECT (SELECT array_agg(name ORDER BY rank || $1) FROM tt)", vec![TEXT]),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM tf)", vec![FLOAT8]),
		("SELECT (SELECT array_agg(name ORDER BY $1 * rank DESC) FROM t)", vec![INT4]),
		(
			"SELECT (SELECT string_agg(name, ',' ORDER BY rank - $1 NULLS FIRST) FROM t8)",
			vec![INT8],
		),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1, id + $2) FROM t)", vec![INT4, INT4]),
		(
			"SELECT (SELECT array_agg(name ORDER BY rank + $2) FROM t WHERE id > $1)",
			vec![INT4, INT4],
		),
		("SELECT (SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8))", vec![INT8]),
		("SELECT (SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM tn))", vec![NUMERIC]),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank + $1) FROM t WHERE t.id = ou.k) FROM ou",
			vec![INT4],
		),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank + ou.kk + $1) FROM t WHERE t.id = ou.k) FROM ou",
			vec![INT8],
		),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank + ou.kk + $1) FROM t8 WHERE t8.id = ou.k) FROM ou",
			vec![INT8],
		),
		(
			"SELECT k, (SELECT array_agg(name ORDER BY rank * $1) FROM tn WHERE tn.id = ou.k) FROM ou",
			vec![NUMERIC],
		),
		(
			"SELECT k FROM ou WHERE (SELECT array_agg(name ORDER BY rank + $1) FROM t8) IS NOT NULL",
			vec![INT8],
		),
		(
			"SELECT k FROM ou WHERE EXISTS (SELECT 1 FROM t GROUP BY name HAVING array_agg(name ORDER BY rank + $1) IS NOT NULL)",
			vec![INT4],
		),
		(
			"SELECT k, x.a FROM ou, LATERAL (SELECT array_agg(name ORDER BY rank + ou.kk + $1) AS a FROM t) x",
			vec![INT8],
		),
		(
			"SELECT (SELECT x.a FROM (SELECT array_agg(name ORDER BY rank + $1) AS a FROM t8) x)",
			vec![INT8],
		),
		(
			"WITH c AS (SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8) AS a) SELECT a FROM c",
			vec![INT8],
		),
		(
			"SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t), (SELECT array_agg(name ORDER BY rank + $1) FROM t8)",
			vec![INT4],
		),
		(
			"SELECT (SELECT count(*) FROM t8 WHERE rank > $1), (SELECT array_agg(name ORDER BY rank + $1) FROM t)",
			vec![INT8],
		),
		(
			"SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t UNION ALL SELECT array_agg(name ORDER BY rank + $1) FROM t)",
			vec![INT4],
		),
	] {
		assert_eq!(described_parameters(&mut stream, sql).await, Ok(oids), "{sql}");
	}
	shutdown.cancel();
}

/// The value a client binds to such a parameter is read as the type the statement is described
/// with, and orders the rows of the aggregate in the subquery.
#[tokio::test]
async fn a_value_bound_in_the_sort_key_of_an_aggregate_in_a_subquery_orders_its_rows() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_table(&mut stream).await;
	with_subquery_tables(&mut stream).await;
	for sql in ["INSERT INTO t8 (id, name, rank) VALUES (1, 'a', 30), (2, 'b', 10), (3, 'c', 20)"] {
		assert_eq!(simple(&mut stream, sql).await, Ok(()), "{sql}");
	}
	for (sql, param, rows) in [
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t)", "0", "{b,c,a}"),
		("SELECT (SELECT array_agg(name ORDER BY rank * $1) FROM t)", "-1", "{a,c,b}"),
		("SELECT (SELECT array_agg(name ORDER BY rank + $1) FROM t8)", "0", "{b,c,a}"),
		(
			"SELECT (SELECT array_agg(name ORDER BY rank - $1) FROM t8)",
			"9223372036854775807",
			"{b,c,a}",
		),
	] {
		assert_eq!(
			only(extended(&mut stream, sql, &[param]).await),
			Ok(Some(rows.to_owned())),
			"{sql}"
		);
	}
	shutdown.cancel();
}

/// The text a client binds to such a parameter orders the rows as PostgreSQL 18.4 orders them.
#[tokio::test]
async fn a_text_value_bound_in_the_sort_key_of_an_aggregate_orders_the_rows_as_postgresql_does() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_table(&mut stream).await;
	for (sql, params, expected) in [
		("SELECT array_agg(name ORDER BY rank + $1) FROM t", vec!["5"], "{b,c,a}"),
		("SELECT array_agg(name ORDER BY rank * $1) FROM t", vec!["-1"], "{a,c,b}"),
		("SELECT array_agg(name ORDER BY rank * $1) FROM t", vec!["1"], "{b,c,a}"),
		("SELECT array_agg(name ORDER BY rank - $1 DESC) FROM t", vec!["15"], "{a,c,b}"),
		("SELECT string_agg(name, ',' ORDER BY rank + $1) FROM t", vec!["5"], "b,c,a"),
		("SELECT array_agg(name ORDER BY name || $1) FROM t", vec!["x"], "{a,b,c}"),
		(
			"SELECT sum(rank ORDER BY rank + $1) FILTER (WHERE rank > $2) FROM t",
			vec!["5", "10"],
			"50",
		),
		(
			"SELECT count(rank ORDER BY rank + $2) FILTER (WHERE rank > $1) FROM t",
			vec!["10", "5"],
			"2",
		),
	] {
		let got = only(extended(&mut stream, sql, &params).await);
		assert_eq!(got, Ok(Some(expected.to_string())), "{sql} with {params:?}");
	}
	shutdown.cancel();
}

/// A value that is not a number is refused as PostgreSQL refuses it, and the connection survives.
#[tokio::test]
async fn a_text_value_bound_in_the_sort_key_that_is_not_a_number_is_refused() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	with_table(&mut stream).await;
	let sql = "SELECT array_agg(name ORDER BY rank + $1) FROM t";
	assert_eq!(extended(&mut stream, sql, &["x"]).await, Err("22P02".to_string()));
	assert_eq!(only(extended(&mut stream, sql, &["5"]).await), Ok(Some("{b,c,a}".to_string())));
	shutdown.cancel();
}
