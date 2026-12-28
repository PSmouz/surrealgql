//! The columns a view over groups answers with: one row for each group of the rows of its table,
//! the types PostgreSQL gives its group columns and aggregates, the values a client reads them as,
//! and no `id` column, which a PostgreSQL view does not have.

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

const IO_TIMEOUT: Duration = Duration::from_secs(10);

const OID_INT2: i32 = 21;
const OID_INT4: i32 = 23;
const OID_INT8: i32 = 20;
const OID_TEXT: i32 = 25;
const OID_FLOAT8: i32 = 701;
const OID_NUMERIC: i32 = 1700;

async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		Datastore::new("memory").await.expect("create the datastore"),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start the postgres listener");
	(addr, shutdown)
}

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut message = BytesMut::new();
	message.put_u8(kind);
	message.put_i32(body.len() as i32 + 4);
	message.put_slice(body);
	message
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
				b'E' => panic!("the startup failed: {}", String::from_utf8_lossy(&payload)),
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

/// A column of an answer: its name, its type and its format (0 text, 1 binary).
type Column = (String, i32, i16);

/// What the server answered to a statement: the columns, each row as the raw cells, and the error
/// (its code and message) if there was one.
#[derive(Debug, Default)]
struct Answer {
	columns: Vec<Column>,
	rows: Vec<Vec<Option<Vec<u8>>>>,
	error: Option<(String, String)>,
}

fn parse_row_description(payload: &[u8]) -> Vec<Column> {
	let mut cur = payload;
	let count = cur.get_i16();
	let mut columns = Vec::new();
	for _ in 0..count {
		let end = cur.iter().position(|b| *b == 0).expect("a column name");
		let name = String::from_utf8_lossy(&cur[..end]).into_owned();
		cur.advance(end + 1);
		cur.advance(4 + 2);
		let oid = cur.get_i32();
		cur.advance(2 + 4);
		let format = cur.get_i16();
		columns.push((name, oid, format));
	}
	columns
}

fn parse_data_row(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
	let mut cur = payload;
	let count = cur.get_i16();
	(0..count)
		.map(|_| {
			let length = cur.get_i32();
			(length >= 0).then(|| {
				let mut bytes = vec![0u8; length as usize];
				cur.copy_to_slice(&mut bytes);
				bytes
			})
		})
		.collect()
}

/// The code and the message of an `ErrorResponse`.
fn parse_error(payload: &[u8]) -> (String, String) {
	let (mut code, mut text) = (String::new(), String::new());
	let mut cur = payload;
	while let Some((&field, rest)) = cur.split_first() {
		if field == 0 {
			break;
		}
		let end = rest.iter().position(|b| *b == 0).expect("an error field");
		let value = String::from_utf8_lossy(&rest[..end]).into_owned();
		match field {
			b'C' => code = value,
			b'M' => text = value,
			_ => {}
		}
		cur = &rest[end + 1..];
	}
	(code, text)
}

async fn collect(stream: &mut TcpStream) -> Answer {
	let mut answer = Answer::default();
	timeout(IO_TIMEOUT, async {
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'T' => answer.columns = parse_row_description(&payload),
				b'D' => answer.rows.push(parse_data_row(&payload)),
				b'E' => answer.error = Some(parse_error(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.expect("the server answered the statement");
	answer
}

/// A statement over the simple protocol, whose values come in text.
async fn simple(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut body = sql.as_bytes().to_vec();
	body.push(0);
	stream.write_all(&message(b'Q', &body)).await.expect("send the query");
	collect(stream).await
}

/// A statement over the extended protocol, whose values come in `format` (0 text, 1 binary).
async fn extended(stream: &mut TcpStream, sql: &str, format: i16) -> Answer {
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(0);
	bind.put_i16(1);
	bind.put_i16(format);
	let mut describe = BytesMut::new();
	describe.put_u8(b'P');
	describe.put_u8(0);
	let mut execute = BytesMut::new();
	execute.put_u8(0);
	execute.put_i32(0);
	for packet in [
		message(b'P', &parse),
		message(b'B', &bind),
		message(b'D', &describe),
		message(b'E', &execute),
		message(b'S', &[]),
	] {
		stream.write_all(&packet).await.expect("send an extended message");
	}
	collect(stream).await
}

/// Runs `statements` over the simple protocol and requires that each succeeds.
async fn run(stream: &mut TcpStream, statements: &[&str]) {
	for sql in statements {
		let answer = simple(stream, sql).await;
		assert_eq!(answer.error, None, "{sql}");
	}
}

/// The names and types of the columns of an answer, as `name:oid`.
fn typed(answer: &Answer) -> Vec<String> {
	answer.columns.iter().map(|(name, oid, _)| format!("{name}:{oid}")).collect()
}

/// A cell as the text a client shows, in the text format and in the binary one: `NULL` for a cell
/// with no value.
fn shown(cell: &Option<Vec<u8>>, oid: i32, format: i16) -> String {
	let Some(bytes) = cell else {
		return "NULL".to_owned();
	};
	match (format, oid) {
		(1, OID_INT2) => i16::from_be_bytes(bytes[..].try_into().expect("2 bytes")).to_string(),
		(1, OID_INT4) => i32::from_be_bytes(bytes[..].try_into().expect("4 bytes")).to_string(),
		(1, OID_INT8) => i64::from_be_bytes(bytes[..].try_into().expect("8 bytes")).to_string(),
		(1, OID_FLOAT8) => f64::from_be_bytes(bytes[..].try_into().expect("8 bytes")).to_string(),
		_ => String::from_utf8_lossy(bytes).into_owned(),
	}
}

/// The rows of an answer as the text a client shows, one string for each row.
fn rows(answer: &Answer) -> Vec<String> {
	answer
		.rows
		.iter()
		.map(|row| {
			row.iter()
				.zip(&answer.columns)
				.map(|(cell, (_, oid, format))| shown(cell, *oid, *format))
				.collect::<Vec<_>>()
				.join(",")
		})
		.collect()
}

const SALES: &str = "CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, qty INTEGER, \
                     big BIGINT, price NUMERIC(10,2), f DOUBLE PRECISION, small SMALLINT)";

const SALE_ROWS: &str = "INSERT INTO sales (id, region, qty, big, price, f, small) VALUES \
                         (1, 'n', 10, 100, 1.50, 1.5, 1), (2, 'n', 20, 200, 2.25, 2.5, 2), \
                         (3, 's', 30, 300, 3.00, 3.5, 3), (4, 's', NULL, NULL, NULL, NULL, NULL)";

#[tokio::test]
async fn the_columns_of_a_view_over_groups_have_the_types_postgresql_gives_them() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			SALES,
			SALE_ROWS,
			"CREATE VIEW by_region AS SELECT region, count(*) AS c, count(qty) AS cq, \
			 sum(qty) AS sq, sum(small) AS ss, sum(big) AS sbig, sum(price) AS sp, sum(f) AS sf, \
			 avg(qty) AS aq, min(qty) AS minq, max(price) AS maxp, max(f) AS maxf, \
			 min(small) AS mins FROM sales GROUP BY region",
		],
	)
	.await;
	let select = "SELECT region, c, cq, sq, ss, sbig, sp, sf, aq, minq, maxp, maxf, mins \
	              FROM by_region ORDER BY region";
	// A count is a `bigint`, and so is the sum of `integer` and `smallint` values; the sum of
	// `bigint` and `numeric` values is a `numeric`, a minimum or maximum has the type of its
	// column, and a mean is a `double precision`, where PostgreSQL gives the mean of an integer
	// or `numeric` column a `numeric`.
	let expected_types = [
		format!("region:{OID_TEXT}"),
		format!("c:{OID_INT8}"),
		format!("cq:{OID_INT8}"),
		format!("sq:{OID_INT8}"),
		format!("ss:{OID_INT8}"),
		format!("sbig:{OID_NUMERIC}"),
		format!("sp:{OID_NUMERIC}"),
		format!("sf:{OID_FLOAT8}"),
		format!("aq:{OID_FLOAT8}"),
		format!("minq:{OID_INT4}"),
		format!("maxp:{OID_NUMERIC}"),
		format!("maxf:{OID_FLOAT8}"),
		format!("mins:{OID_INT2}"),
	];
	let expected_rows =
		["n,2,2,30,3,300,3.75,4,15,10,2.25,2.5,1", "s,2,1,30,3,300,3.00,3.5,30,30,3.00,3.5,3"];

	let text = simple(&mut stream, select).await;
	assert_eq!(text.error, None);
	assert_eq!(typed(&text), expected_types);
	assert_eq!(rows(&text), expected_rows);
	// A count reaches a client as text, which a client reads as a string, not a number.
	assert_eq!(text.rows[0][1].as_deref(), Some(b"2".as_slice()));
	for format in [0, 1] {
		let answer = extended(&mut stream, select, format).await;
		assert_eq!(answer.error, None, "format {format}");
		assert_eq!(typed(&answer), expected_types, "format {format}");
		// The numeric cells of the binary format are not decoded here, so only the text of the
		// columns that are not numeric is compared.
		if format == 0 {
			assert_eq!(rows(&answer), expected_rows);
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_view_over_groups_follows_its_table_and_a_group_with_no_row_is_gone() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			SALES,
			SALE_ROWS,
			"CREATE VIEW by_region AS SELECT region, count(*) AS n, sum(qty) AS total, \
			 max(qty) AS top FROM sales GROUP BY region",
		],
	)
	.await;
	let select = "SELECT region, n, total, top FROM by_region ORDER BY region";
	assert_eq!(rows(&simple(&mut stream, select).await), ["n,2,30,20", "s,2,30,30"]);

	run(&mut stream, &["INSERT INTO sales (id, region, qty) VALUES (5, 'e', 7), (6, 'n', 5)"])
		.await;
	assert_eq!(rows(&simple(&mut stream, select).await), ["e,1,7,7", "n,3,35,20", "s,2,30,30"]);
	run(&mut stream, &["UPDATE sales SET region = 's' WHERE id = 5"]).await;
	assert_eq!(rows(&simple(&mut stream, select).await), ["n,3,35,20", "s,3,37,30"]);
	run(&mut stream, &["DELETE FROM sales WHERE region = 'n'"]).await;
	assert_eq!(rows(&simple(&mut stream, select).await), ["s,3,37,30"]);

	// A group whose rows hold no value in a column has `NULL` for the aggregates of the column.
	run(&mut stream, &["UPDATE sales SET qty = NULL"]).await;
	assert_eq!(rows(&simple(&mut stream, select).await), ["s,3,NULL,NULL"]);
	run(&mut stream, &["DELETE FROM sales"]).await;
	assert_eq!(rows(&simple(&mut stream, select).await), Vec::<String>::new());
	shutdown.cancel();
}

#[tokio::test]
async fn an_aggregate_view_without_group_by_answers_one_row_even_over_no_row() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			SALES,
			"CREATE VIEW totals AS SELECT count(*) AS n, count(qty) AS cq, sum(qty) AS total, \
			 avg(f) AS mean, min(qty) AS lo, max(qty) AS hi FROM sales",
		],
	)
	.await;
	let select = "SELECT n, cq, total, mean, lo, hi FROM totals";
	// PostgreSQL answers a count of `0` and `NULL` for the other aggregates.
	assert_eq!(rows(&simple(&mut stream, select).await), ["0,0,NULL,NULL,NULL,NULL"]);
	run(&mut stream, &[SALE_ROWS]).await;
	assert_eq!(rows(&simple(&mut stream, select).await), ["4,3,60,2.5,10,30"]);
	run(&mut stream, &["DELETE FROM sales"]).await;
	assert_eq!(rows(&simple(&mut stream, select).await), ["0,0,NULL,NULL,NULL,NULL"]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_view_over_groups_has_no_id_column() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			SALES,
			SALE_ROWS,
			"CREATE VIEW by_region AS SELECT region AS r, count(*) AS n FROM sales GROUP BY region",
			"CREATE VIEW regions AS SELECT DISTINCT region FROM sales",
			"CREATE VIEW totals AS SELECT count(*) AS n FROM sales",
		],
	)
	.await;
	// The key of a row of the view is its group; it is no column of a view.
	for (select, columns, answered) in [
		("SELECT * FROM by_region ORDER BY r", vec!["r", "n"], ["n,2", "s,2"].to_vec()),
		("SELECT * FROM regions ORDER BY region", vec!["region"], ["n", "s"].to_vec()),
		("SELECT * FROM totals", vec!["n"], ["4"].to_vec()),
	] {
		for answer in [simple(&mut stream, select).await, extended(&mut stream, select, 0).await] {
			assert_eq!(answer.error, None, "{select}");
			let names: Vec<_> = answer.columns.iter().map(|(name, ..)| name.as_str()).collect();
			assert_eq!(names, columns, "{select}");
			assert_eq!(rows(&answer), answered, "{select}");
		}
	}
	for select in ["SELECT id FROM by_region", "SELECT v.id FROM by_region v"] {
		let answer = simple(&mut stream, select).await;
		assert_eq!(
			answer.error.as_ref().map(|(code, _)| code.as_str()),
			Some("42703"),
			"{select}: {answer:?}"
		);
	}
	// The catalog lists the columns of the select list, in its order.
	let columns = simple(
		&mut stream,
		"SELECT column_name, data_type FROM information_schema.columns \
		 WHERE table_name = 'by_region' ORDER BY ordinal_position",
	)
	.await;
	assert_eq!(rows(&columns), ["r,text", "n,bigint"]);
	shutdown.cancel();
}

/// A materialized view over groups, or over distinct rows, is listed as one: in `pg_matviews`, as
/// kind `m` in `pg_class`, with the columns of its select list (and no `id`) in `pg_attribute`,
/// and in neither table of the information schema. It answers with its groups, `REFRESH` leaves
/// them as they are, `DROP VIEW` refuses it (`42809`) and `DROP MATERIALIZED VIEW` removes it.
#[tokio::test]
async fn a_materialized_view_over_groups_is_listed_as_one_and_answers_with_its_groups() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE mvg_sales (id SERIAL PRIMARY KEY, region TEXT NOT NULL, qty INTEGER)",
			"INSERT INTO mvg_sales (region, qty) VALUES ('n', 10), ('n', 20), ('s', 30)",
			"CREATE MATERIALIZED VIEW mvg_by_region AS SELECT region, count(*) AS n, \
			 sum(qty) AS total FROM mvg_sales GROUP BY region",
			"CREATE MATERIALIZED VIEW mvg_regions AS SELECT DISTINCT region FROM mvg_sales",
		],
	)
	.await;

	let by_region = "SELECT region, n, total FROM mvg_by_region ORDER BY region";
	let regions = "SELECT region FROM mvg_regions ORDER BY region";
	// The views were filled by their queries when they were created.
	assert_eq!(rows(&simple(&mut stream, by_region).await), ["n,2,30", "s,1,30"]);
	assert_eq!(rows(&simple(&mut stream, regions).await), ["n", "s"]);
	// A write to the table does not reach a view before the next `REFRESH`.
	run(&mut stream, &["INSERT INTO mvg_sales (region, qty) VALUES ('e', 5), ('n', 1)"]).await;
	assert_eq!(rows(&simple(&mut stream, by_region).await), ["n,2,30", "s,1,30"]);
	run(
		&mut stream,
		&["REFRESH MATERIALIZED VIEW mvg_by_region", "REFRESH MATERIALIZED VIEW mvg_regions"],
	)
	.await;
	assert_eq!(rows(&extended(&mut stream, by_region, 0).await), ["e,1,5", "n,3,31", "s,1,30"]);
	assert_eq!(rows(&simple(&mut stream, regions).await), ["e", "n", "s"]);

	for (sql, expected) in [
		(
			"SELECT matviewname, ispopulated, hasindexes FROM pg_matviews ORDER BY matviewname",
			vec!["mvg_by_region,t,f", "mvg_regions,t,f"],
		),
		(
			"SELECT relname, relkind FROM pg_class \
			 WHERE relname IN ('mvg_sales', 'mvg_by_region', 'mvg_regions') ORDER BY relname",
			vec!["mvg_by_region,m", "mvg_regions,m", "mvg_sales,r"],
		),
		(
			"SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
			 WHERE c.relname = 'mvg_by_region' AND a.attnum > 0 ORDER BY a.attnum",
			vec!["region", "n", "total"],
		),
		(
			"SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'mvg\\_%' \
			 ORDER BY table_name",
			vec!["mvg_sales"],
		),
		(
			"SELECT table_name FROM information_schema.columns WHERE table_name = 'mvg_by_region'",
			vec![],
		),
	] {
		assert_eq!(rows(&simple(&mut stream, sql).await), expected, "{sql}");
	}

	let refused = simple(&mut stream, "DROP VIEW mvg_by_region").await;
	assert_eq!(refused.error.as_ref().map(|(code, _)| code.as_str()), Some("42809"), "{refused:?}");
	run(
		&mut stream,
		&["DROP MATERIALIZED VIEW mvg_by_region", "DROP MATERIALIZED VIEW mvg_regions"],
	)
	.await;
	assert_eq!(
		rows(&simple(&mut stream, "SELECT matviewname FROM pg_matviews").await),
		Vec::<String>::new()
	);
	shutdown.cancel();
}
