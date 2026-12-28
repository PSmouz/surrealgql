//! A materialized view over the wire, one statement per request as a client sends them: it is
//! filled when it is created and holds those rows until `REFRESH MATERIALIZED VIEW`, only a
//! refresh changes its rows, the table it reads cannot be dropped from under it, and a request
//! that fails creates nothing.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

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

/// What a request was answered with.
#[derive(Default)]
struct Reply {
	rows: Vec<Vec<Cell>>,
	/// The command tag of each statement that completed.
	tags: Vec<String>,
	/// The SQLSTATE and the message of the error that ended the request, when one did.
	error: Option<(String, String)>,
}

/// Read the answer of a request up to `ReadyForQuery`.
async fn read_reply(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut reply = Reply::default();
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
					reply.rows.push(row);
				}
				b'C' => reply.tags.push(cstring(&mut cur)),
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
					reply.error = Some((code, message));
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	reply
}

/// Run `sql` as a simple query.
async fn exec(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	read_reply(stream, sql).await
}

/// Run `sql` as an unnamed prepared statement without parameters: parse, bind, execute, sync.
async fn extended(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut packet = BytesMut::new();
	packet.put_u8(b'P');
	packet.put_i32((4 + 1 + sql.len() + 1 + 2) as i32);
	packet.put_u8(0);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	packet.put_i16(0);
	packet.put_u8(b'B');
	packet.put_i32(4 + 1 + 1 + 2 + 2 + 2);
	packet.put_u8(0);
	packet.put_u8(0);
	packet.put_i16(0);
	packet.put_i16(0);
	packet.put_i16(0);
	packet.put_u8(b'E');
	packet.put_i32(4 + 1 + 4);
	packet.put_u8(0);
	packet.put_i32(0);
	packet.put_u8(b'S');
	packet.put_i32(4);
	stream.write_all(&packet).await.expect("the prepared statement");
	read_reply(stream, sql).await
}

/// Run `sql`, which must succeed, and return the command tag it completed with.
async fn run(stream: &mut TcpStream, sql: &str) -> String {
	let mut reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	reply.tags.pop().unwrap_or_default()
}

/// The rows of `sql`, which must succeed.
async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	reply.rows
}

fn some(text: &str) -> Cell {
	Some(text.to_owned())
}

/// The first column of the rows of `sql`, which must succeed.
async fn first_column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	rows(stream, sql)
		.await
		.into_iter()
		.map(|row| row[0].clone().unwrap_or_else(|| "NULL".to_owned()))
		.collect()
}

/// The SQLSTATE and the message of the error `sql` fails with, which must fail.
async fn refused(stream: &mut TcpStream, sql: &str) -> (String, String) {
	exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} was accepted"))
}

#[tokio::test]
async fn a_materialized_view_holds_the_rows_of_its_last_refresh_with_the_types_of_its_query() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE cities (id serial PRIMARY KEY, name text NOT NULL)").await;
	run(
		&mut stream,
		"CREATE TABLE users2 (id serial PRIMARY KEY, name text NOT NULL, city_id integer \
		 REFERENCES cities (id))",
	)
	.await;
	assert_eq!(
		run(
			&mut stream,
			"CREATE MATERIALIZED VIEW new_yorkers AS select \"id\", \"name\", \"city_id\" from \
			 \"users2\" where \"users2\".\"city_id\" = 1",
		)
		.await,
		"CREATE MATERIALIZED VIEW"
	);
	run(&mut stream, "INSERT INTO cities (name) VALUES ('New York'), ('Paris')").await;
	run(
		&mut stream,
		"INSERT INTO users2 (name, city_id) VALUES ('John', 1), ('Jane', 1), ('Jack', 2)",
	)
	.await;
	let read = "select \"id\", \"name\", \"city_id\" from \"new_yorkers\" order by \"id\"";
	assert!(rows(&mut stream, read).await.is_empty(), "the rows written after it are not in it");
	assert_eq!(
		run(&mut stream, "REFRESH MATERIALIZED VIEW new_yorkers").await,
		"REFRESH MATERIALIZED VIEW"
	);
	assert_eq!(
		rows(&mut stream, read).await,
		[vec![some("1"), some("John"), some("1")], vec![some("2"), some("Jane"), some("1")]]
	);
	run(&mut stream, "INSERT INTO users2 (name, city_id) VALUES ('Joan', 1)").await;
	assert_eq!(rows(&mut stream, read).await.len(), 2, "a write after the refresh is not in it");
	run(&mut stream, "REFRESH MATERIALIZED VIEW new_yorkers").await;
	assert_eq!(rows(&mut stream, read).await.len(), 3);
	assert_eq!(
		rows(
			&mut stream,
			"SELECT attname, atttypid::regtype FROM pg_attribute WHERE attrelid = \
			 'new_yorkers'::regclass AND attnum > 0 AND attname = 'id'",
		)
		.await,
		[vec![some("id"), some("integer")]]
	);
	assert_eq!(
		first_column(&mut stream, "SELECT matviewname FROM pg_matviews").await,
		["new_yorkers"]
	);
	assert_eq!(
		run(&mut stream, "DROP MATERIALIZED VIEW new_yorkers").await,
		"DROP MATERIALIZED VIEW"
	);
	assert!(first_column(&mut stream, "SELECT matviewname FROM pg_matviews").await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn only_a_refresh_changes_the_rows_of_a_materialized_view() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE t (id integer PRIMARY KEY, n integer)").await;
	run(&mut stream, "INSERT INTO t (id, n) VALUES (1, 10)").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM t").await;
	for sql in [
		"INSERT INTO mv (id, n) VALUES (2, 20)",
		"INSERT INTO mv VALUES (2, 20)",
		"UPDATE mv SET n = 11",
		"DELETE FROM mv",
		"DELETE FROM mv WHERE id = 1",
		"TRUNCATE mv",
		"TRUNCATE t, mv",
	] {
		assert_eq!(refused(&mut stream, sql).await.0, "42809", "{sql}");
	}
	assert_eq!(refused(&mut stream, "ALTER TABLE mv ADD COLUMN x integer").await.0, "42809");
	assert_eq!(
		rows(&mut stream, "SELECT id, n FROM mv").await,
		[vec![some("1"), some("10")]],
		"a refused write changes nothing"
	);
	assert_eq!(refused(&mut stream, "REFRESH MATERIALIZED VIEW t").await.0, "0A000");
	assert_eq!(refused(&mut stream, "REFRESH MATERIALIZED VIEW nope").await.0, "42P01");
	shutdown.cancel();
}

#[tokio::test]
async fn a_table_a_materialized_view_reads_is_dropped_only_with_cascade() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE t (id integer PRIMARY KEY, n integer)").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM t").await;
	assert_eq!(refused(&mut stream, "DROP TABLE t").await.0, "2BP01");
	assert_eq!(refused(&mut stream, "DROP TABLE mv").await.0, "42809");
	run(&mut stream, "DROP TABLE t CASCADE").await;
	assert!(first_column(&mut stream, "SELECT matviewname FROM pg_matviews").await.is_empty());
	run(&mut stream, "CREATE TABLE t (id integer PRIMARY KEY, n integer)").await;
	run(&mut stream, "INSERT INTO t (id, n) VALUES (7, 70)").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM t").await;
	assert_eq!(
		rows(&mut stream, "SELECT id, n FROM mv").await,
		[vec![some("7"), some("70")]],
		"the name is free again, and the new view holds the rows of its own query"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_request_that_fails_after_creating_a_materialized_view_creates_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE t (id integer PRIMARY KEY, n integer)").await;
	run(&mut stream, "INSERT INTO t (id, n) VALUES (1, 10)").await;
	assert!(
		exec(&mut stream, "CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM t; SELECT 1 / 0")
			.await
			.error
			.is_some()
	);
	assert_eq!(refused(&mut stream, "REFRESH MATERIALIZED VIEW mv").await.0, "42P01");
	assert!(first_column(&mut stream, "SELECT matviewname FROM pg_matviews").await.is_empty());
	run(&mut stream, "CREATE TABLE mv (a integer)").await;
	shutdown.cancel();
}

#[tokio::test]
async fn a_materialized_view_created_with_no_data_is_filled_by_a_refresh() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE t (id integer PRIMARY KEY, n integer)").await;
	run(&mut stream, "INSERT INTO t (id, n) VALUES (1, 10), (2, 20)").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM t WITH NO DATA").await;
	run(&mut stream, "REFRESH MATERIALIZED VIEW mv").await;
	assert_eq!(rows(&mut stream, "SELECT id, n FROM mv ORDER BY id").await.len(), 2);
	run(&mut stream, "REFRESH MATERIALIZED VIEW mv WITH NO DATA").await;
	run(&mut stream, "REFRESH MATERIALIZED VIEW mv WITH DATA").await;
	assert_eq!(rows(&mut stream, "SELECT id, n FROM mv ORDER BY id").await.len(), 2);
	shutdown.cancel();
}

/// The statements a driver that prepares every statement sends: the view is created, read,
/// refreshed and dropped as prepared statements, with the answers a simple query gets.
#[tokio::test]
async fn a_materialized_view_is_created_refreshed_and_dropped_by_prepared_statements() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE users (id integer PRIMARY KEY, name text NOT NULL, city integer)",
		"INSERT INTO users (id, name, city) VALUES (1, 'John', 1), (2, 'Jack', 2)",
	] {
		let reply = extended(&mut stream, sql).await;
		assert_eq!(reply.error, None, "{sql}");
	}
	let created = extended(
		&mut stream,
		"CREATE MATERIALIZED VIEW new_yorkers AS select \"id\", \"name\" from \"users\" \
		 where \"users\".\"city\" = 1",
	)
	.await;
	assert_eq!(created.error, None);
	assert_eq!(created.tags, ["CREATE MATERIALIZED VIEW"]);

	let read = "select \"id\", \"name\" from \"new_yorkers\"";
	assert_eq!(extended(&mut stream, read).await.rows, [[some("1"), some("John")]]);
	let insert = extended(&mut stream, "INSERT INTO users (id, name, city) VALUES (3, 'Jane', 1)");
	assert_eq!(insert.await.error, None);
	assert_eq!(extended(&mut stream, read).await.rows, [[some("1"), some("John")]]);
	let refreshed = extended(&mut stream, "REFRESH MATERIALIZED VIEW \"new_yorkers\"").await;
	assert_eq!(
		(refreshed.error, refreshed.tags),
		(None, vec!["REFRESH MATERIALIZED VIEW".to_owned()])
	);
	assert_eq!(
		extended(&mut stream, read).await.rows,
		[[some("1"), some("John")], [some("3"), some("Jane")]]
	);
	let dropped = extended(&mut stream, "drop materialized view \"new_yorkers\"").await;
	assert_eq!((dropped.error, dropped.tags), (None, vec!["DROP MATERIALIZED VIEW".to_owned()]));
	assert!(first_column(&mut stream, "SELECT matviewname FROM pg_matviews").await.is_empty());
	shutdown.cancel();
}
