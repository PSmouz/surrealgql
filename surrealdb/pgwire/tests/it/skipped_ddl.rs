//! A statement that PostgreSQL skips because of `IF NOT EXISTS` or `IF EXISTS` changes nothing
//! over the wire, whichever way it is sent: the declarations it carries are neither applied to the
//! relation that is there nor read, so a declaration PostgreSQL never reads is not refused.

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

/// The SQLSTATE and the message of the error `sql` fails with, which must fail.
async fn refused(stream: &mut TcpStream, sql: &str) -> (String, String) {
	exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} was accepted"))
}

/// The columns of the relation `table`, in order, which start with the record id the engine adds
/// to every table. A schema-qualified name (`schema.table`) filters by both `table_schema` and
/// `table_name`.
async fn columns(stream: &mut TcpStream, table: &str) -> Vec<String> {
	let query = match table.split_once('.') {
		Some((schema, name)) => format!(
			"SELECT column_name FROM information_schema.columns WHERE table_schema = '{schema}' \
			 AND table_name = '{name}' ORDER BY ordinal_position"
		),
		None => format!(
			"SELECT column_name FROM information_schema.columns WHERE table_name = '{table}' \
			 ORDER BY ordinal_position"
		),
	};
	rows(stream, &query)
		.await
		.into_iter()
		.map(|row| row[0].clone().expect("a column name"))
		.collect()
}

/// A declaration that applies a column, a default, a sequence, a key, an index, a check and an
/// exclusion to a table that is new, and names a table that is not there.
const DECLARATION: &str = "(id serial PRIMARY KEY, a integer UNIQUE, extra text DEFAULT 'x', \
	 c integer REFERENCES nowhere (id), CHECK (a > 5), EXCLUDE (a WITH =))";

#[tokio::test]
async fn create_table_if_not_exists_over_a_table_that_is_there_changes_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (id serial PRIMARY KEY, a integer)").await;
	run(&mut stream, "INSERT INTO u (a) VALUES (1), (1)").await;
	let create = format!("CREATE TABLE IF NOT EXISTS u {DECLARATION}");

	for reply in [exec(&mut stream, &create).await, extended(&mut stream, &create).await] {
		assert_eq!(reply.error, None);
		assert_eq!(reply.tags, ["CREATE TABLE"]);
	}
	assert_eq!(columns(&mut stream, "u").await, ["id", "a"], "no column is added");
	for sql in [
		"INSERT INTO u (a) VALUES (1)",
		"INSERT INTO u (a) VALUES (-1)",
		"INSERT INTO u (a) VALUES (1)",
	] {
		assert_eq!(run(&mut stream, sql).await, "INSERT 0 1", "{sql}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT id, a FROM u ORDER BY id").await,
		[("1", "1"), ("2", "1"), ("3", "1"), ("4", "-1"), ("5", "1")]
			.map(|(id, a)| vec![some(id), some(a)])
			.to_vec(),
		"no index, check or exclusion refuses a row, and the serial counts on"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn create_table_if_not_exists_over_a_view_a_schema_a_request_or_a_transaction() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (a integer)").await;
	run(&mut stream, "CREATE VIEW uv AS SELECT a FROM u").await;
	run(&mut stream, "CREATE SCHEMA shop").await;
	run(&mut stream, "CREATE TABLE shop.u (a integer)").await;
	let view_columns = columns(&mut stream, "uv").await;
	let shop_columns = columns(&mut stream, "shop.u").await;
	assert_eq!(shop_columns.len(), 1, "{shop_columns:?}");
	for sql in [
		format!("CREATE TABLE IF NOT EXISTS uv {DECLARATION}"),
		format!("CREATE TABLE IF NOT EXISTS shop.u {DECLARATION}"),
	] {
		assert_eq!(run(&mut stream, &sql).await, "CREATE TABLE", "{sql}");
	}
	assert_eq!(
		columns(&mut stream, "uv").await,
		view_columns,
		"a view is a relation that is there"
	);
	assert_eq!(
		columns(&mut stream, "shop.u").await,
		shop_columns,
		"a table of another schema is a table that is there"
	);

	let reply = exec(
		&mut stream,
		"CREATE TABLE r (a integer); CREATE TABLE IF NOT EXISTS r (a integer, b text)",
	)
	.await;
	assert_eq!(reply.tags, ["CREATE TABLE", "CREATE TABLE"]);
	assert_eq!(columns(&mut stream, "r").await, ["a"], "a table the request created is there");

	run(&mut stream, "BEGIN").await;
	run(&mut stream, "CREATE TABLE x (a integer)").await;
	run(&mut stream, "CREATE TABLE IF NOT EXISTS x (a integer, b text)").await;
	run(&mut stream, "COMMIT").await;
	assert_eq!(columns(&mut stream, "x").await, ["a"], "a table the transaction created is there");

	run(&mut stream, "DROP TABLE r").await;
	let reply = exec(
		&mut stream,
		"CREATE TABLE IF NOT EXISTS r (a integer, b text); CREATE TABLE IF NOT EXISTS r (z text)",
	)
	.await;
	assert_eq!(reply.error, None);
	assert_eq!(
		columns(&mut stream, "r").await,
		["a", "b"],
		"a table that is not there is created, and then is there"
	);
	shutdown.cancel();
}

/// The actions of `ALTER TABLE` that PostgreSQL skips, without reading them, for a table that is
/// not there under `IF EXISTS`.
const ACTIONS_OF_A_MISSING_TABLE: [&str; 18] = [
	"ADD COLUMN a integer",
	"ADD COLUMN a integer DEFAULT 1 CHECK (a > 0)",
	"ADD COLUMN IF NOT EXISTS a integer DEFAULT 1 CHECK (a > 0)",
	"ADD PRIMARY KEY (a)",
	"ADD CONSTRAINT uq UNIQUE (a)",
	"ADD CONSTRAINT ex EXCLUDE (a WITH =)",
	"ADD CONSTRAINT ck CHECK (a > 0)",
	"ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES nowhere (id)",
	"ALTER COLUMN a TYPE text",
	"ALTER COLUMN a SET DEFAULT 5",
	"ALTER COLUMN a DROP DEFAULT",
	"ALTER COLUMN a SET NOT NULL",
	"ALTER COLUMN a DROP NOT NULL",
	"DROP COLUMN a",
	"DROP COLUMN IF EXISTS a",
	"DROP CONSTRAINT ck",
	"RENAME COLUMN a TO b",
	"RENAME TO renamed",
];

#[tokio::test]
async fn alter_table_if_exists_over_a_table_that_is_not_there_does_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// The database holds no table, and then it holds one.
	for round in 0..2 {
		for action in ACTIONS_OF_A_MISSING_TABLE {
			let sql = format!("ALTER TABLE IF EXISTS missing {action}");
			for reply in [exec(&mut stream, &sql).await, extended(&mut stream, &sql).await] {
				assert_eq!(reply.error, None, "round {round}: {sql}");
				assert_eq!(reply.tags, ["ALTER TABLE"], "round {round}: {sql}");
			}
		}
		assert_eq!(
			rows(
				&mut stream,
				"SELECT count(*) FROM information_schema.tables \
				 WHERE table_name IN ('missing', 'renamed')"
			)
			.await,
			[[some("0")]].map(Vec::from).to_vec(),
			"round {round}: no table is created"
		);
		if round == 0 {
			run(&mut stream, "CREATE TABLE u (a integer)").await;
		}
	}

	run(&mut stream, "ALTER TABLE IF EXISTS u ADD COLUMN b text").await;
	assert_eq!(columns(&mut stream, "u").await, ["a", "b"], "a table that is there is altered");
	shutdown.cancel();
}

#[tokio::test]
async fn add_column_if_not_exists_over_a_column_that_is_there_changes_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (a integer)").await;
	for sql in [
		"ALTER TABLE u ADD COLUMN IF NOT EXISTS a integer DEFAULT 1 CHECK (a > 0)",
		"ALTER TABLE u ADD COLUMN IF NOT EXISTS a integer REFERENCES nowhere (id)",
		"ALTER TABLE u ADD COLUMN IF NOT EXISTS a text PRIMARY KEY",
		"ALTER TABLE u ADD COLUMN IF NOT EXISTS a text UNIQUE",
	] {
		for reply in [exec(&mut stream, sql).await, extended(&mut stream, sql).await] {
			assert_eq!(reply.error, None, "{sql}");
			assert_eq!(reply.tags, ["ALTER TABLE"], "{sql}");
		}
	}
	let sql = "ALTER TABLE u ADD COLUMN IF NOT EXISTS a integer DEFAULT 1 CHECK (a > 0), \
	           ADD COLUMN b text, ADD COLUMN IF NOT EXISTS b text DEFAULT 'x' CHECK (b <> '')";
	assert_eq!(run(&mut stream, sql).await, "ALTER TABLE");
	assert_eq!(columns(&mut stream, "u").await, ["a", "b"], "only the new column is added");
	for sql in ["INSERT INTO u (a) VALUES (-1)", "INSERT INTO u (a) VALUES (-1)"] {
		assert_eq!(run(&mut stream, sql).await, "INSERT 0 1", "no check or key applies: {sql}");
	}

	// A column that is not there is added, and a default with a check is refused as it is for any
	// column.
	let (state, _) = refused(
		&mut stream,
		"ALTER TABLE u ADD COLUMN IF NOT EXISTS z integer DEFAULT 1 CHECK (z > 0)",
	)
	.await;
	assert_eq!(state, "0A000");
	assert_eq!(columns(&mut stream, "u").await, ["a", "b"], "a refused action adds nothing");
	shutdown.cancel();
}
