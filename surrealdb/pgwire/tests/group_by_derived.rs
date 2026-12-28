//! A grouped `SELECT` over the PostgreSQL wire, with the declared types of its columns known: a
//! selected expression over the group keys, or a column of the table whose primary key is grouped
//! by, answers one value for each group.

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

type Cell = Option<String>;

/// A result set: the text of each cell of each row.
struct Rows {
	rows: Vec<Vec<Cell>>,
}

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

/// Read the replies to one request, up to its `ReadyForQuery`: each result set, or the error's
/// text.
async fn collect(stream: &mut TcpStream, sql: &str) -> Result<Vec<Rows>, String> {
	let mut results: Vec<Rows> = Vec::new();
	let mut error = None;
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'T' => {
					let count = cur.get_i16();
					for _ in 0..count {
						cstring(&mut cur);
						// The table, attribute, type, size, modifier and format of the column.
						cur.advance(18);
					}
					results.push(Rows {
						rows: Vec::new(),
					});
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
					results.last_mut().expect("rows follow a description").rows.push(row);
				}
				b'E' => {
					let mut message = String::new();
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						if field == b'M' {
							message = value;
						}
					}
					error = Some(message);
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	match error {
		Some(message) => Err(message),
		None => Ok(results),
	}
}

/// Run `sql` as a simple query and return each of its result sets, or the error's text.
async fn query_all(stream: &mut TcpStream, sql: &str) -> Result<Vec<Rows>, String> {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	collect(stream, sql).await
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query_all(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

/// The rows `sql` answers, each cell as text.
async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let mut results = query_all(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
	assert_eq!(results.len(), 1, "{sql} answers one result set");
	results.remove(0).rows
}

fn cells(rows: &[&[Option<&str>]]) -> Vec<Vec<Cell>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.map(str::to_string)).collect()).collect()
}

async fn seed(stream: &mut TcpStream) {
	run(stream, "CREATE TABLE cities (id serial PRIMARY KEY, name text NOT NULL, state char(2))")
		.await;
	run(
		stream,
		"CREATE TABLE users2 (id serial PRIMARY KEY, name text NOT NULL, city_id integer REFERENCES cities (id))",
	)
	.await;
	run(stream, "INSERT INTO cities (name) VALUES ('London'), ('Paris'), ('New York')").await;
	run(stream, "INSERT INTO users2 (name, city_id) VALUES ('John', 1), ('Jane', 1), ('Jack', 2)")
		.await;
}

#[tokio::test]
async fn a_selected_expression_over_a_grouped_primary_key_answers_one_value_for_each_group() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	// The select list of the drizzle `having` test.
	assert_eq!(
		rows(
			&mut stream,
			"SELECT cities.id, upper(cities.name) AS upper_name, count(users2.id)::int AS users_count \
			 FROM cities LEFT JOIN users2 ON users2.city_id = cities.id \
			 WHERE length(upper(cities.name)) >= 3 GROUP BY cities.id \
			 HAVING count(users2.id)::int > 0 ORDER BY upper_name"
		)
		.await,
		cells(&[&[Some("1"), Some("LONDON"), Some("2")], &[Some("2"), Some("PARIS"), Some("1")]])
	);

	// A column of the grouped table, by itself, with no join and with one.
	assert_eq!(
		rows(
			&mut stream,
			"SELECT cities.id, cities.name FROM cities GROUP BY cities.id ORDER BY 1"
		)
		.await,
		cells(&[
			&[Some("1"), Some("London")],
			&[Some("2"), Some("Paris")],
			&[Some("3"), Some("New York")]
		])
	);
	assert_eq!(
		rows(
			&mut stream,
			"SELECT c.id, c.name AS nm, count(u.id)::int AS n FROM cities c \
			 LEFT JOIN users2 u ON u.city_id = c.id GROUP BY c.id ORDER BY 1"
		)
		.await,
		cells(&[
			&[Some("1"), Some("London"), Some("2")],
			&[Some("2"), Some("Paris"), Some("1")],
			&[Some("3"), Some("New York"), Some("0")]
		])
	);

	// Expressions built from the grouped id and from columns of its table, several of them.
	assert_eq!(
		rows(
			&mut stream,
			"SELECT cities.id, upper(cities.name) AS u, lower(cities.name) AS l, \
			 upper(cities.name) || '-' || cities.id::text AS m FROM cities \
			 GROUP BY cities.id ORDER BY 1"
		)
		.await,
		cells(&[
			&[Some("1"), Some("LONDON"), Some("london"), Some("LONDON-1")],
			&[Some("2"), Some("PARIS"), Some("paris"), Some("PARIS-2")],
			&[Some("3"), Some("NEW YORK"), Some("new york"), Some("NEW YORK-3")]
		])
	);

	// The grouped table is the null-extended side of the join: its group has no row, so NULL.
	assert_eq!(
		rows(
			&mut stream,
			"SELECT users2.id, upper(users2.name) AS u, count(*) AS n FROM cities \
			 LEFT JOIN users2 ON users2.city_id = cities.id \
			 GROUP BY users2.id ORDER BY 1 NULLS LAST"
		)
		.await,
		cells(&[
			&[Some("1"), Some("JOHN"), Some("1")],
			&[Some("2"), Some("JANE"), Some("1")],
			&[Some("3"), Some("JACK"), Some("1")],
			&[None, None, Some("1")]
		])
	);

	shutdown.cancel();
}

#[tokio::test]
async fn a_selected_expression_over_a_grouped_column_answers_one_value_for_each_group() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	for (sql, expected) in [
		(
			"SELECT name || '!' AS x, count(*) AS n FROM cities GROUP BY name ORDER BY 1",
			cells(&[
				&[Some("London!"), Some("1")],
				&[Some("New York!"), Some("1")],
				&[Some("Paris!"), Some("1")],
			]),
		),
		(
			"SELECT lower(upper(name)) AS l, count(*) AS n FROM cities GROUP BY upper(name) ORDER BY 1",
			cells(&[
				&[Some("london"), Some("1")],
				&[Some("new york"), Some("1")],
				&[Some("paris"), Some("1")],
			]),
		),
		(
			"SELECT id + 1 AS x, count(*) AS n FROM cities GROUP BY id ORDER BY 1",
			cells(&[&[Some("2"), Some("1")], &[Some("3"), Some("1")], &[Some("4"), Some("1")]]),
		),
		(
			"SELECT cities.id, upper(cities.name) AS u, count(*) AS n FROM cities \
			 WHERE cities.id > 1 GROUP BY cities.id HAVING upper(cities.name) = 'PARIS' ORDER BY 1",
			cells(&[&[Some("2"), Some("PARIS"), Some("1")]]),
		),
	] {
		assert_eq!(rows(&mut stream, sql).await, expected, "{sql}");
	}

	shutdown.cancel();
}

#[tokio::test]
async fn a_scalar_subquery_that_groups_answers_its_value_not_an_array() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	assert_eq!(
		rows(
			&mut stream,
			"SELECT (SELECT upper(c2.name) FROM cities c2 WHERE c2.id = c.id GROUP BY c2.id) AS u, \
			 c.id FROM cities c ORDER BY 2"
		)
		.await,
		cells(&[
			&[Some("LONDON"), Some("1")],
			&[Some("PARIS"), Some("2")],
			&[Some("NEW YORK"), Some("3")]
		])
	);

	shutdown.cancel();
}
