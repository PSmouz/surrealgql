//! The roles that can log in, as the PostgreSQL catalogs list them: `pg_user`, `pg_roles`, and
//! the query `psql` sends for `\du`.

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

/// A result set: the name of each column and the text of each cell.
#[derive(Debug, PartialEq)]
struct Rows {
	columns: Vec<String>,
	/// The OID of the type of each column.
	types: Vec<i32>,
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
					let mut columns = Vec::new();
					let mut types = Vec::new();
					for _ in 0..count {
						columns.push(cstring(&mut cur));
						// The table and attribute, then the type, then its size, modifier and
						// format.
						cur.advance(6);
						types.push(cur.get_i32());
						cur.advance(8);
					}
					results.push(Rows {
						columns,
						types,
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

/// Run `sql` and return its one result set, or the error's text.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Rows, String> {
	let mut results = query_all(stream, sql).await?;
	assert_eq!(results.len(), 1, "{sql} answers one result set");
	Ok(results.remove(0))
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query_all(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

fn names(rows: &Rows) -> Vec<&str> {
	rows.columns.iter().map(String::as_str).collect()
}

fn cells(rows: &[&[Option<&str>]]) -> Vec<Vec<Cell>> {
	rows.iter().map(|row| row.iter().map(|cell| cell.map(str::to_string)).collect()).collect()
}

async fn seed_roles(stream: &mut TcpStream) {
	for sql in [
		"CREATE ROLE alice LOGIN PASSWORD 'secret'",
		"CREATE ROLE bob WITH LOGIN CREATEDB CONNECTION LIMIT 3",
		"CREATE ROLE readers",
	] {
		run(stream, sql).await;
	}
}

#[tokio::test]
async fn pg_user_lists_the_roles_that_can_log_in() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed_roles(&mut stream).await;

	let rows = query(&mut stream, "SELECT * FROM pg_catalog.pg_user ORDER BY usename")
		.await
		.expect("pg_user");
	assert_eq!(
		names(&rows),
		[
			"usename",
			"usesysid",
			"usecreatedb",
			"usesuper",
			"userepl",
			"usebypassrls",
			"passwd",
			"valuntil",
			"useconfig",
		]
	);
	// text (the catalogs answer their `name` columns as text), oid, four booleans, text,
	// timestamptz and text[].
	assert_eq!(rows.types, [25, 26, 16, 16, 16, 16, 25, 1184, 1009]);
	let users: Vec<_> = rows.rows.iter().map(|row| row[0].as_deref()).collect();
	assert_eq!(users, [Some("alice"), Some("bob"), Some("postgres"), Some("root")]);
	// Every column but `usesysid`, the OID the role is given.
	let without_oid: Vec<Vec<Cell>> = rows.rows[..2]
		.iter()
		.map(|row| {
			row.iter().enumerate().filter(|(i, _)| *i != 1).map(|(_, c)| c.clone()).collect()
		})
		.collect();
	assert_eq!(
		without_oid,
		cells(&[
			&[
				Some("alice"),
				Some("f"),
				Some("f"),
				Some("f"),
				Some("f"),
				Some("********"),
				None,
				None
			],
			&[
				Some("bob"),
				Some("t"),
				Some("f"),
				Some("f"),
				Some("f"),
				Some("********"),
				None,
				None
			],
		])
	);
	// No password, nor a hash of one, is shown.
	assert!(rows.rows.iter().all(|row| row[6].as_deref() == Some("********")));

	// A user is the role of the same OID.
	let rows = query(
		&mut stream,
		"SELECT u.usename, r.rolname, r.rolcanlogin FROM pg_catalog.pg_user u \
		 JOIN pg_catalog.pg_roles r ON r.oid = u.usesysid WHERE u.usename = 'bob'",
	)
	.await
	.expect("pg_user joined with pg_roles");
	assert_eq!(rows.rows, cells(&[&[Some("bob"), Some("bob"), Some("t")]]));

	let rows =
		query(&mut stream, "SELECT rolname, rolpassword FROM pg_catalog.pg_roles ORDER BY 1")
			.await
			.expect("pg_roles");
	assert_eq!(
		rows.rows,
		cells(&[
			&[Some("alice"), Some("********")],
			&[Some("bob"), Some("********")],
			&[Some("postgres"), Some("********")],
			&[Some("readers"), Some("********")],
			&[Some("root"), Some("********")],
		])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn psql_lists_the_roles_for_du() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed_roles(&mut stream).await;

	// What psql 15 sends for `\du`; later versions leave out `memberof`.
	let rows = query(
		&mut stream,
		"SELECT r.rolname, r.rolsuper, r.rolinherit,\n  r.rolcreaterole, r.rolcreatedb, \
		 r.rolcanlogin,\n  r.rolconnlimit, r.rolvaliduntil,\n  ARRAY(SELECT b.rolname\n        \
		 FROM pg_catalog.pg_auth_members m\n        JOIN pg_catalog.pg_roles b ON (m.roleid = \
		 b.oid)\n        WHERE m.member = r.oid) as memberof\n, r.rolreplication\n, \
		 r.rolbypassrls\nFROM pg_catalog.pg_roles r\nWHERE r.rolname !~ '^pg_'\nORDER BY 1;",
	)
	.await
	.expect("\\du");
	assert_eq!(
		names(&rows),
		[
			"rolname",
			"rolsuper",
			"rolinherit",
			"rolcreaterole",
			"rolcreatedb",
			"rolcanlogin",
			"rolconnlimit",
			"rolvaliduntil",
			"memberof",
			"rolreplication",
			"rolbypassrls",
		]
	);
	let roles: Vec<_> = rows
		.rows
		.iter()
		.map(|row| (row[0].as_deref(), row[5].as_deref(), row[6].as_deref()))
		.collect();
	assert_eq!(
		roles,
		[
			(Some("alice"), Some("t"), Some("-1")),
			(Some("bob"), Some("t"), Some("3")),
			(Some("postgres"), Some("t"), Some("-1")),
			(Some("readers"), Some("f"), Some("-1")),
			(Some("root"), Some("t"), Some("-1")),
		]
	);

	// What psql sends for `\du alice`.
	let rows = query(
		&mut stream,
		"SELECT r.rolname, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, \
		 r.rolcanlogin, r.rolconnlimit, r.rolvaliduntil, r.rolreplication, r.rolbypassrls \
		 FROM pg_catalog.pg_roles r WHERE r.rolname OPERATOR(pg_catalog.~) '^(alice)$' \
		 COLLATE pg_catalog.default ORDER BY 1;",
	)
	.await
	.expect("\\du alice");
	assert_eq!(rows.rows.len(), 1);
	assert_eq!(rows.rows[0][0].as_deref(), Some("alice"));
	shutdown.cancel();
}
