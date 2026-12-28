//! The `DEFAULT` of a column over the wire, as an ORM that compares the schema it declares with
//! the schema it reads back finds it: `information_schema.columns.column_default`, `pg_attrdef`
//! and `pg_attribute.atthasdef` list the default of a column as PostgreSQL prints it, so that a
//! client that reads them does not find a difference after every synchronization.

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

/// The first cell of each row of `sql`, in order.
async fn first_column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	rows(stream, sql).await.into_iter().map(|row| row[0].clone().expect("a value")).collect()
}

/// The `column_default` of each column of `table` but `id`, by column name, as
/// `information_schema.columns` lists it.
async fn column_defaults(stream: &mut TcpStream, table: &str) -> Vec<(String, Cell)> {
	rows(
		stream,
		&format!(
			"SELECT column_name, column_default FROM information_schema.columns WHERE \
			 table_name = '{table}' AND column_name <> 'id' ORDER BY column_name"
		),
	)
	.await
	.into_iter()
	.map(|row| (row[0].clone().expect("a column name"), row[1].clone()))
	.collect()
}

/// The statements that create the table `d1`, whose columns have the defaults an ORM writes.
async fn create_defaults(stream: &mut TcpStream) {
	run(stream, "CREATE TYPE dcolor AS ENUM ('r', 'g')").await;
	run(stream, "CREATE TYPE \"Mixed_Enum\" AS ENUM ('0', 'a b')").await;
	run(
		stream,
		"CREATE TABLE d1 (
		 c_varchar varchar DEFAULT 'x',
		 c_varchar30 varchar(30) DEFAULT 'it''s',
		 c_text text DEFAULT 'a b',
		 c_char char(3) DEFAULT 'ab',
		 c_quote varchar DEFAULT 'a''b\\c',
		 c_empty text DEFAULT '',
		 c_uni text DEFAULT 'é✓',
		 c_int integer DEFAULT 0,
		 c_int_neg integer DEFAULT -1,
		 c_int_max integer DEFAULT 2147483647,
		 c_int_min integer DEFAULT -2147483648,
		 c_small smallint DEFAULT 7,
		 c_small_neg smallint DEFAULT -7,
		 c_big bigint DEFAULT 9999999999,
		 c_big_neg bigint DEFAULT -9999999999,
		 c_big_over bigint DEFAULT 2147483648,
		 c_big_small bigint DEFAULT 5,
		 c_num numeric DEFAULT 0,
		 c_num_f numeric(5,2) DEFAULT 3.5,
		 c_num_neg numeric(5,2) DEFAULT -3.5,
		 c_num_whole numeric(5,2) DEFAULT 100.0,
		 c_dbl double precision DEFAULT 3.5,
		 c_dbl_neg double precision DEFAULT -2.25,
		 c_dbl_whole double precision DEFAULT 3,
		 c_real real DEFAULT 1.5,
		 c_bool boolean DEFAULT true,
		 c_bool_f boolean DEFAULT false,
		 c_bool_text boolean DEFAULT 'yes',
		 c_ts timestamp DEFAULT now(),
		 c_tstz timestamptz DEFAULT now(),
		 c_date date DEFAULT '2020-01-02',
		 c_uuid uuid DEFAULT gen_random_uuid(),
		 c_uuid_ossp uuid DEFAULT uuid_generate_v4(),
		 c_uuid_lit uuid DEFAULT '00000000-0000-0000-0000-000000000001',
		 c_uuid_upper uuid DEFAULT '00000000-0000-0000-0000-00000000000A',
		 c_null text DEFAULT NULL,
		 c_enum dcolor DEFAULT 'r',
		 c_mixed \"Mixed_Enum\" DEFAULT 'a b',
		 c_plain integer
		 )",
	)
	.await;
}

/// What PostgreSQL 17 lists as the `column_default` of each column of `d1`.
fn printed_defaults() -> Vec<(String, Cell)> {
	let none = None;
	[
		("c_big", some("'9999999999'::bigint")),
		("c_big_neg", some("'-9999999999'::bigint")),
		("c_big_over", some("'2147483648'::bigint")),
		("c_big_small", some("5")),
		("c_bool", some("true")),
		("c_bool_f", some("false")),
		("c_bool_text", some("true")),
		("c_char", some("'ab'::bpchar")),
		("c_date", some("'2020-01-02'::date")),
		("c_dbl", some("3.5")),
		("c_dbl_neg", some("'-2.25'::numeric")),
		("c_dbl_whole", some("3")),
		("c_empty", some("''::text")),
		("c_enum", some("'r'::dcolor")),
		("c_int", some("0")),
		("c_int_max", some("2147483647")),
		("c_int_min", some("'-2147483648'::integer")),
		("c_int_neg", some("'-1'::integer")),
		("c_mixed", some("'a b'::\"Mixed_Enum\"")),
		("c_null", none.clone()),
		("c_num", some("0")),
		("c_num_f", some("3.5")),
		("c_num_neg", some("'-3.5'::numeric")),
		("c_num_whole", some("100.0")),
		("c_plain", none),
		("c_quote", some("'a''b\\c'::character varying")),
		("c_real", some("1.5")),
		("c_small", some("7")),
		("c_small_neg", some("'-7'::integer")),
		("c_text", some("'a b'::text")),
		("c_ts", some("now()")),
		("c_tstz", some("now()")),
		("c_uni", some("'é✓'::text")),
		("c_uuid", some("gen_random_uuid()")),
		("c_uuid_lit", some("'00000000-0000-0000-0000-000000000001'::uuid")),
		("c_uuid_ossp", some("uuid_generate_v4()")),
		("c_uuid_upper", some("'00000000-0000-0000-0000-00000000000a'::uuid")),
		("c_varchar", some("'x'::character varying")),
		("c_varchar30", some("'it''s'::character varying")),
	]
	.into_iter()
	.map(|(name, text)| (name.to_owned(), text))
	.collect()
}

#[tokio::test]
async fn a_column_default_is_listed_as_postgresql_prints_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	create_defaults(&mut stream).await;

	assert_eq!(column_defaults(&mut stream, "d1").await, printed_defaults());
	shutdown.cancel();
}

#[tokio::test]
async fn pg_attrdef_and_atthasdef_show_the_columns_that_have_a_default() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	create_defaults(&mut stream).await;

	let defaulted: Vec<(String, Cell)> =
		printed_defaults().into_iter().filter(|(_, text)| text.is_some()).collect();
	let names: Vec<String> = defaulted.iter().map(|(name, _)| name.clone()).collect();

	assert_eq!(
		first_column(
			&mut stream,
			"SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE \
			 c.relname = 'd1' AND a.attnum > 0 AND a.atthasdef ORDER BY a.attname",
		)
		.await,
		names,
		"atthasdef is true for the columns that print a default, and for no other"
	);
	let printed: Vec<(String, Cell)> = rows(
		&mut stream,
		"SELECT a.attname, pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d JOIN pg_attribute a \
		 ON a.attrelid = d.adrelid AND a.attnum = d.adnum JOIN pg_class c ON c.oid = a.attrelid \
		 WHERE c.relname = 'd1' ORDER BY a.attname",
	)
	.await
	.into_iter()
	.map(|row| (row[0].clone().expect("a column name"), row[1].clone()))
	.collect();
	assert_eq!(printed, defaulted, "pg_get_expr prints what information_schema lists");
	assert_eq!(
		first_column(
			&mut stream,
			"SELECT count(*) FROM pg_attrdef d JOIN pg_class c ON c.oid = d.adrelid WHERE \
			 c.relname = 'not_a_table'",
		)
		.await,
		["0"]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_default_that_alter_table_sets_or_drops_is_listed_after_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE d2 (a integer DEFAULT 1, b text)").await;
	assert_eq!(
		column_defaults(&mut stream, "d2").await,
		[("a".to_owned(), some("1")), ("b".to_owned(), None)]
	);

	run(&mut stream, "ALTER TABLE d2 ALTER COLUMN b SET DEFAULT 'set'").await;
	run(&mut stream, "ALTER TABLE d2 ALTER COLUMN a DROP DEFAULT").await;
	run(&mut stream, "ALTER TABLE d2 ADD COLUMN c boolean DEFAULT false").await;
	assert_eq!(
		column_defaults(&mut stream, "d2").await,
		[
			("a".to_owned(), None),
			("b".to_owned(), some("'set'::text")),
			("c".to_owned(), some("false")),
		]
	);
	assert_eq!(
		first_column(
			&mut stream,
			"SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE \
			 c.relname = 'd2' AND a.attnum > 0 AND a.atthasdef ORDER BY a.attname",
		)
		.await,
		["b", "c"]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn uuid_generate_v4_is_listed_under_the_name_the_client_wrote_and_draws_a_uuid() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// A client that installs the extension before it declares a uuid key, as TypeORM does.
	assert_eq!(
		run(&mut stream, "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\"").await,
		"CREATE EXTENSION"
	);
	run(
		&mut stream,
		"CREATE TABLE d4 (id uuid NOT NULL DEFAULT uuid_generate_v4(), g uuid DEFAULT \
		 gen_random_uuid(), n text, CONSTRAINT \"PK_d4\" PRIMARY KEY (id))",
	)
	.await;
	run(&mut stream, "ALTER TABLE d4 ADD COLUMN k uuid NOT NULL DEFAULT uuid_generate_v4()").await;
	run(&mut stream, "ALTER TABLE d4 ALTER COLUMN g SET DEFAULT uuid_generate_v4()").await;
	run(&mut stream, "ALTER TABLE d4 ADD COLUMN h uuid DEFAULT gen_random_uuid()").await;
	assert_eq!(
		column_defaults(&mut stream, "d4").await,
		[
			("g".to_owned(), some("uuid_generate_v4()")),
			("h".to_owned(), some("gen_random_uuid()")),
			("k".to_owned(), some("uuid_generate_v4()")),
			("n".to_owned(), None),
		]
	);
	assert_eq!(
		first_column(
			&mut stream,
			"SELECT column_default FROM information_schema.columns WHERE table_name = 'd4' AND \
			 column_name = 'id'",
		)
		.await,
		["uuid_generate_v4()"]
	);
	run(&mut stream, "ALTER TABLE d4 ALTER COLUMN id SET DEFAULT gen_random_uuid()").await;
	assert_eq!(
		first_column(
			&mut stream,
			"SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d JOIN pg_attribute a ON \
			 a.attrelid = d.adrelid AND a.attnum = d.adnum JOIN pg_class c ON c.oid = a.attrelid \
			 WHERE c.relname = 'd4' AND a.attname = 'id'",
		)
		.await,
		["gen_random_uuid()"]
	);

	// The default draws a uuid per row, and a query may call the function.
	run(&mut stream, "INSERT INTO d4 (n) VALUES ('a'), ('b')").await;
	assert_eq!(
		rows(
			&mut stream,
			"SELECT count(DISTINCT id), count(DISTINCT g), count(DISTINCT k), min(length(g::text)), \
			 min(length(k::text)) FROM d4",
		)
		.await,
		[vec![some("2"), some("2"), some("2"), some("36"), some("36")]]
	);
	assert_eq!(
		rows(&mut stream, "SELECT length(uuid_generate_v4()::text), pg_typeof(uuid_generate_v4())")
			.await,
		[vec![some("36"), some("uuid")]]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_other_functions_of_uuid_ossp_are_refused_as_undefined() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for call in ["uuid_generate_v1()", "uuid_generate_v1mc()", "uuid_nil()"] {
		let reply = exec(&mut stream, &format!("SELECT {call}")).await;
		let (code, _) = reply.error.unwrap_or_else(|| panic!("{call} is refused"));
		assert_eq!(code, "42883", "{call}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_serial_column_keeps_the_next_value_of_its_sequence_beside_the_literal_defaults() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE d3 (id serial PRIMARY KEY, n integer DEFAULT 5)").await;
	let all = rows(
		&mut stream,
		"SELECT column_name, column_default FROM information_schema.columns WHERE table_name = \
		 'd3' ORDER BY column_name",
	)
	.await;
	assert_eq!(
		all,
		vec![vec![some("id"), some("nextval('d3_id_seq'::regclass)")], vec![some("n"), some("5")],]
	);
	shutdown.cancel();
}

/// A column default draws a sequence with no bound, so a default over a bounded sequence is
/// refused, as is bounding a sequence a default draws; an INSERT value that draws a bounded
/// sequence follows its MAXVALUE, each request on its own as a client sends them.
#[tokio::test]
async fn a_bounded_sequence_and_a_column_default() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE SEQUENCE bd_seq MAXVALUE 2").await;
	let err = exec(
		&mut stream,
		"CREATE TABLE bd_t (id int DEFAULT nextval('bd_seq') PRIMARY KEY, v text)",
	)
	.await
	.error
	.expect("a default over a bounded sequence is refused");
	assert!(err.1.contains("bd_seq"), "{err:?}");
	run(&mut stream, "CREATE SEQUENCE bd_free").await;
	run(&mut stream, "CREATE TABLE bd_t (id int DEFAULT nextval('bd_free') PRIMARY KEY, v text)")
		.await;
	let err = exec(&mut stream, "ALTER SEQUENCE bd_free MAXVALUE 5")
		.await
		.error
		.expect("bounding a sequence a default draws is refused");
	assert!(err.1.contains("DEFAULT"), "{err:?}");
	run(&mut stream, "CREATE SEQUENCE bd_two START 9 MINVALUE 8 MAXVALUE 9").await;
	run(&mut stream, "INSERT INTO bd_t (id, v) VALUES (nextval('bd_two'), 'd')").await;
	let err =
		exec(&mut stream, "INSERT INTO bd_t (id, v) VALUES (nextval('bd_two'), 'e')").await.error;
	assert_eq!(err.map(|(code, _)| code).as_deref(), Some("2200H"), "value past MAXVALUE");
	shutdown.cancel();
}
