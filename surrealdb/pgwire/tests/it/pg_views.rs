//! `pg_views` over the wire, as an ORM that clears a database reads it: the plain views of the
//! database, one row each, listed apart from the tables and from the materialized views, so that
//! the views can be dropped before the tables they read.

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

/// The statements TypeORM sends when it creates the table of an entity, a view over it that reads
/// every column, a view that names them and a materialized view.
async fn create_blog(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"post\" (\"id\" integer NOT NULL, \"name\" character varying NOT NULL, \
		 CONSTRAINT \"PK_post\" PRIMARY KEY (\"id\"))",
	)
	.await;
	run(stream, "CREATE VIEW \"post_view\" AS SELECT * FROM \"post\"").await;
	run(stream, "CREATE VIEW \"post_names\" AS SELECT \"id\", \"name\" FROM \"post\"").await;
	run(stream, "CREATE MATERIALIZED VIEW \"post_mat\" AS SELECT \"id\", \"name\" FROM \"post\"")
		.await;
}

/// The statement TypeORM sends to find the views to drop when it clears the database `schemas`.
fn drop_view_statements(schemas: &str) -> String {
	format!(
		"SELECT 'DROP VIEW IF EXISTS \"' || schemaname || '\".\"' || viewname || '\" CASCADE;' \
		 as \"query\" FROM \"pg_views\" WHERE \"schemaname\" IN ({schemas}) AND \"viewname\" NOT \
		 IN ('geography_columns', 'geometry_columns', 'raster_columns', 'raster_overviews')"
	)
}

/// The first cell of each row of `sql`, in order.
async fn first_column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	let mut cells: Vec<String> =
		rows(stream, sql).await.into_iter().map(|row| row[0].clone().expect("a value")).collect();
	cells.sort();
	cells
}

#[tokio::test]
async fn an_orm_that_clears_a_database_finds_its_views_and_drops_them_before_their_table() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	create_blog(&mut stream).await;

	let statements = first_column(&mut stream, &drop_view_statements("'public'")).await;
	assert_eq!(
		statements,
		[
			"DROP VIEW IF EXISTS \"public\".\"post_names\" CASCADE;",
			"DROP VIEW IF EXISTS \"public\".\"post_view\" CASCADE;",
		],
		"the plain views, and neither the table nor the materialized view"
	);
	assert!(first_column(&mut stream, &drop_view_statements("'other'")).await.is_empty());
	assert_eq!(
		first_column(&mut stream, "SELECT matviewname FROM pg_matviews").await,
		["post_mat"],
		"the materialized view is listed by pg_matviews alone"
	);

	for statement in &statements {
		run(&mut stream, statement).await;
	}
	assert!(first_column(&mut stream, &drop_view_statements("'public'")).await.is_empty());
	assert_eq!(
		run(&mut stream, "DROP MATERIALIZED VIEW IF EXISTS \"public\".\"post_mat\" CASCADE").await,
		"DROP MATERIALIZED VIEW"
	);
	assert_eq!(
		run(&mut stream, "DROP TABLE IF EXISTS \"public\".\"post\" CASCADE").await,
		"DROP TABLE"
	);
	assert!(
		first_column(&mut stream, "SELECT relname FROM pg_class WHERE relname = 'post'")
			.await
			.is_empty()
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_view_is_a_row_of_pg_views_with_its_schema_its_owner_and_its_definition() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	create_blog(&mut stream).await;

	let listing = "SELECT schemaname, viewname, viewowner, definition FROM pg_catalog.pg_views \
	               ORDER BY viewname";
	let expected = vec![
		vec![some("public"), some("post_names"), some("root"), some("SELECT id, name FROM post")],
		vec![some("public"), some("post_view"), some("root"), some("SELECT id, name FROM post")],
	];
	assert_eq!(rows(&mut stream, listing).await, expected);
	let reply = extended(&mut stream, listing).await;
	assert_eq!(reply.error, None);
	assert_eq!(reply.rows, expected, "a prepared statement lists the same rows");

	let all = rows(&mut stream, "SELECT * FROM pg_views").await;
	assert_eq!(all.len(), 2);
	assert!(all.iter().all(|row| row.len() == 4), "schemaname, viewname, viewowner, definition");
	assert_eq!(
		rows(&mut stream, "SELECT count(*) FROM pg_views WHERE viewname = 'post'").await,
		[[some("0")]].map(Vec::from).to_vec(),
		"the table is no view"
	);

	run(&mut stream, "DROP VIEW \"post_view\"").await;
	assert_eq!(first_column(&mut stream, "SELECT viewname FROM pg_views").await, ["post_names"]);
	shutdown.cancel();
}

/// The engine has no schema level: a relation created outside `public` is the table of its
/// flattened name `schema.name`, which the catalogs list under `public`. Every catalog that
/// lists a relation names it as the others do, so a client that finds a view in `pg_views` finds
/// the same relation, under the same name, in `pg_class` and `information_schema.tables`, and
/// a name taken from one is read by the others. A catalog that split the name alone would lose
/// the relation to the rest.
#[tokio::test]
async fn a_relation_outside_public_is_named_alike_by_every_catalog_that_lists_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE SCHEMA shop").await;
	run(&mut stream, "CREATE TABLE shop.orders (id integer PRIMARY KEY)").await;
	run(&mut stream, "CREATE VIEW shop.orders_view AS SELECT id FROM shop.orders").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW shop.orders_mv AS SELECT id FROM shop.orders").await;

	let class = |suffix: &str| {
		format!(
			"SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = \
			 c.relnamespace WHERE c.relname LIKE '%{suffix}'"
		)
	};
	let information_schema = |suffix: &str| {
		format!(
			"SELECT table_schema, table_name FROM information_schema.tables WHERE table_name \
			 LIKE '%{suffix}'"
		)
	};
	for (suffix, specific) in [
		("orders", "SELECT schemaname, tablename FROM pg_tables WHERE tablename LIKE '%orders'"),
		(
			"orders_view",
			"SELECT schemaname, viewname FROM pg_views WHERE viewname LIKE '%orders_view'",
		),
		(
			"orders_mv",
			"SELECT schemaname, matviewname FROM pg_matviews WHERE matviewname LIKE '%orders_mv'",
		),
	] {
		let named = rows(&mut stream, specific).await;
		assert_eq!(named.len(), 1, "{suffix}: {named:?}");
		assert_eq!(rows(&mut stream, &class(suffix)).await, named, "pg_class, {suffix}");
		// `information_schema.tables` lists no materialized view, as in PostgreSQL.
		if suffix != "orders_mv" {
			assert_eq!(
				rows(&mut stream, &information_schema(suffix)).await,
				named,
				"information_schema.tables, {suffix}"
			);
		}

		// The name as listed is the one a statement that reads the relation takes.
		let [schema, name] = [0, 1].map(|i| named[0][i].clone().expect("a name"));
		let count = format!("SELECT count(*) FROM \"{schema}\".\"{name}\"");
		assert_eq!(
			rows(&mut stream, &count).await,
			[[some("0")]].map(Vec::from).to_vec(),
			"{name}"
		);
	}
	shutdown.cancel();
}
