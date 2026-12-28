//! `CHECK` constraints over the wire, one statement per request as a client sends them: a check
//! refuses the write that makes its condition false with `23514` and lets a NULL one pass, the
//! catalog lists it the way an ORM that loads the schema reads it, and what PostgreSQL refuses is
//! refused with its SQLSTATE and changes nothing.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::channel::bounded;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

pub(super) type Cell = Option<String>;

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	start_server_on(Datastore::new("memory").await.expect("datastore")).await
}

pub(super) async fn start_server_on(
	ds: Arc<Datastore>,
) -> (std::net::SocketAddr, CancellationToken) {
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

pub(super) async fn connect(addr: std::net::SocketAddr) -> TcpStream {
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
pub(super) async fn run(stream: &mut TcpStream, sql: &str) -> String {
	let mut reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	reply.tags.pop().unwrap_or_default()
}

/// The rows of `sql`, which must succeed.
pub(super) async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Cell>> {
	let reply = exec(stream, sql).await;
	if let Some((code, message)) = reply.error {
		panic!("{sql}: {code} {message}");
	}
	reply.rows
}

pub(super) fn some(text: &str) -> Cell {
	Some(text.to_owned())
}

/// The checks of the table `table`, read as TypeORM reads the constraints of the tables it loads:
/// the name, the definition, the kind and the column of each constraint, one row for each column
/// the constraint covers.
async fn loaded_constraints(stream: &mut TcpStream, table: &str) -> Vec<Vec<Cell>> {
	rows(
		stream,
		&format!(
			"SELECT \"ns\".\"nspname\" AS \"table_schema\", \"t\".\"relname\" AS \"table_name\", \
			 \"cnst\".\"conname\" AS \"constraint_name\", \
			 pg_get_constraintdef(\"cnst\".\"oid\") AS \"expression\", \
			 CASE \"cnst\".\"contype\" WHEN 'p' THEN 'PRIMARY' WHEN 'u' THEN 'UNIQUE' \
			 WHEN 'c' THEN 'CHECK' WHEN 'x' THEN 'EXCLUDE' END AS \"constraint_type\", \
			 \"a\".\"attname\" AS \"column_name\" \
			 FROM \"pg_constraint\" \"cnst\" \
			 INNER JOIN \"pg_class\" \"t\" ON \"t\".\"oid\" = \"cnst\".\"conrelid\" \
			 INNER JOIN \"pg_namespace\" \"ns\" ON \"ns\".\"oid\" = \"cnst\".\"connamespace\" \
			 LEFT JOIN \"pg_attribute\" \"a\" ON \"a\".\"attrelid\" = \"cnst\".\"conrelid\" \
			 AND \"a\".\"attnum\" = ANY (\"cnst\".\"conkey\") \
			 WHERE \"t\".\"relkind\" IN ('r', 'p') AND (\"ns\".\"nspname\" = 'public' \
			 AND \"t\".\"relname\" = '{table}') AND \"cnst\".\"contype\" = 'c' \
			 ORDER BY \"cnst\".\"conname\", \"a\".\"attnum\""
		),
	)
	.await
}

/// The SQLSTATE and the message of the error `sql` fails with, which must fail.
pub(super) async fn refused(stream: &mut TcpStream, sql: &str) -> (String, String) {
	exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} was accepted"))
}

async fn prepare_post(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"post\" (\"id\" integer NOT NULL, \"version\" integer NOT NULL, \
		 \"name\" character varying NOT NULL DEFAULT 'My post', \"likes\" integer, \
		 CONSTRAINT \"PK_post\" PRIMARY KEY (\"id\"), \
		 CONSTRAINT \"CHK_version\" CHECK (\"version\" < 999), \
		 CONSTRAINT \"CHK_likes\" CHECK (\"likes\" > \"version\" OR \"likes\" IS NULL))",
	)
	.await;
}

#[tokio::test]
async fn a_schema_loader_reads_the_checks_a_table_was_created_with() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	assert_eq!(
		loaded_constraints(&mut stream, "post").await,
		[
			[
				some("public"),
				some("post"),
				some("CHK_likes"),
				some("CHECK (likes > version OR likes IS NULL)"),
				some("CHECK"),
				some("version")
			],
			[
				some("public"),
				some("post"),
				some("CHK_likes"),
				some("CHECK (likes > version OR likes IS NULL)"),
				some("CHECK"),
				some("likes")
			],
			[
				some("public"),
				some("post"),
				some("CHK_version"),
				some("CHECK (version < 999)"),
				some("CHECK"),
				some("version")
			],
		]
		.map(Vec::from)
		.to_vec(),
		"each check lists the columns it reads, once for each, in the order the catalog numbers them (declaration order)"
	);
	assert_eq!(
		rows(
			&mut stream,
			"SELECT constraint_name, constraint_type FROM information_schema.table_constraints \
			 WHERE table_name = 'post' AND constraint_type = 'CHECK' ORDER BY constraint_name"
		)
		.await,
		[[some("CHK_likes"), some("CHECK")], [some("CHK_version"), some("CHECK")]]
			.map(Vec::from)
			.to_vec()
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_write_that_makes_a_check_false_is_refused_as_a_check_violation() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	run(&mut stream, "INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 10, 20)")
		.await;

	let (code, message) = refused(
		&mut stream,
		"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (2, 999, NULL)",
	)
	.await;
	assert_eq!(code, "23514", "{message}");
	assert!(
		message.contains("new row for relation \"post\" violates check constraint \"CHK_version\""),
		"{message}"
	);
	let (code, message) =
		refused(&mut stream, "UPDATE \"post\" SET \"likes\" = 5 WHERE \"id\" = 1").await;
	assert_eq!(code, "23514", "{message}");
	assert!(message.contains("violates check constraint \"CHK_likes\""), "{message}");

	assert_eq!(
		run(
			&mut stream,
			"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (3, 1, NULL)"
		)
		.await,
		"INSERT 0 1",
		"a condition that is NULL passes"
	);
	let (code, _) = refused(
		&mut stream,
		"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (4, 1, 5), (5, 1000, 5)",
	)
	.await;
	assert_eq!(code, "23514");
	assert_eq!(
		rows(&mut stream, "SELECT \"id\" FROM \"post\" ORDER BY \"id\"").await,
		[[some("1")], [some("3")]].map(Vec::from).to_vec(),
		"a refused statement stores none of its rows"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_prepared_statement_is_held_to_the_checks_too() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	let reply = extended(
		&mut stream,
		"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 5000, NULL)",
	)
	.await;
	let (code, message) = reply.error.expect("the insert is refused");
	assert_eq!(code, "23514", "{message}");
	let reply = extended(
		&mut stream,
		"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 5, NULL)",
	)
	.await;
	assert!(reply.error.is_none(), "{:?}", reply.error);
	shutdown.cancel();
}

#[tokio::test]
async fn a_check_is_added_validated_and_dropped_as_postgresql_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	run(&mut stream, "INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 10, 20)")
		.await;

	let (code, message) = refused(
		&mut stream,
		"ALTER TABLE \"post\" ADD CONSTRAINT \"CHK_small\" CHECK (\"likes\" < 10)",
	)
	.await;
	assert_eq!(code, "23514", "{message}");
	assert!(
		message.contains(
			"check constraint \"CHK_small\" of relation \"post\" is violated by some row"
		),
		"{message}"
	);
	assert_eq!(
		loaded_constraints(&mut stream, "post").await.len(),
		3,
		"a refused check is not defined"
	);

	run(&mut stream, "ALTER TABLE \"post\" ADD CONSTRAINT \"CHK_name\" CHECK (\"name\" <> 'x')")
		.await;
	let (code, _) = refused(
		&mut stream,
		"INSERT INTO \"post\" (\"id\", \"version\", \"name\") VALUES (2, 1, 'x')",
	)
	.await;
	assert_eq!(code, "23514");
	assert_eq!(
		run(&mut stream, "ALTER TABLE \"post\" DROP CONSTRAINT \"CHK_name\"").await,
		"ALTER TABLE"
	);
	run(&mut stream, "INSERT INTO \"post\" (\"id\", \"version\", \"name\") VALUES (2, 1, 'x')")
		.await;

	assert_eq!(
		refused(
			&mut stream,
			"ALTER TABLE \"post\" ADD CONSTRAINT \"CHK_version\" CHECK (\"id\" > 0)"
		)
		.await
		.0,
		"42710"
	);
	assert_eq!(
		refused(&mut stream, "ALTER TABLE \"post\" ADD CONSTRAINT \"CHK_x\" CHECK (\"nope\" > 0)")
			.await
			.0,
		"42703"
	);
	assert_eq!(
		refused(&mut stream, "ALTER TABLE \"post\" DROP CONSTRAINT \"CHK_nope\"").await.0,
		"42704"
	);
	assert_eq!(
		run(&mut stream, "ALTER TABLE \"post\" DROP CONSTRAINT IF EXISTS \"CHK_nope\"").await,
		"ALTER TABLE"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn dropping_a_column_drops_the_checks_that_read_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	run(&mut stream, "ALTER TABLE \"post\" ADD COLUMN \"stars\" integer CONSTRAINT \"CHK_stars\" CHECK (\"stars\" BETWEEN 0 AND 5)").await;
	assert_eq!(
		refused(
			&mut stream,
			"INSERT INTO \"post\" (\"id\", \"version\", \"stars\") VALUES (1, 1, 9)"
		)
		.await
		.0,
		"23514"
	);
	run(&mut stream, "ALTER TABLE \"post\" DROP COLUMN \"stars\"").await;
	run(&mut stream, "ALTER TABLE \"post\" DROP COLUMN \"version\"").await;
	assert_eq!(
		rows(
			&mut stream,
			"SELECT conname FROM pg_constraint WHERE conrelid = 'post'::regclass AND contype = 'c'"
		)
		.await,
		Vec::<Vec<Cell>>::new(),
		"the checks that read a dropped column go with it"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn what_a_check_cannot_hold_is_refused_and_nothing_is_created() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for (sql, code) in [
		("CREATE TABLE t (a integer, CHECK (nope > 0))", "42703"),
		(
			"CREATE TABLE t (a integer, CONSTRAINT d CHECK (a > 0), CONSTRAINT d CHECK (a < 9))",
			"42710",
		),
		("CREATE TABLE t (a integer CHECK (a IN (SELECT 1)))", "0A000"),
		("CREATE TABLE t (a integer CHECK (a > 0) NOT VALID)", "42601"),
	] {
		assert_eq!(refused(&mut stream, sql).await.0, code, "{sql}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT count(*) FROM pg_class WHERE relname = 't'").await,
		[[some("0")]].map(Vec::from).to_vec(),
		"a refused CREATE TABLE creates nothing"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_constraint_name_is_taken_once_by_checks_and_exclusions_together() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for (sql, code, message) in [
		(
			"CREATE TABLE t (a integer, CONSTRAINT c CHECK (a > 0), CONSTRAINT c CHECK (a < 9))",
			"42710",
			"check constraint \"c\" already exists",
		),
		(
			"CREATE TABLE t (a integer, CONSTRAINT c EXCLUDE (a WITH =), CONSTRAINT c CHECK (a > 0))",
			"42710",
			"constraint \"c\" for relation \"t\" already exists",
		),
		(
			"CREATE TABLE t (a integer, CONSTRAINT c CHECK (a > 0), CONSTRAINT c EXCLUDE (a WITH =))",
			"42710",
			"constraint \"c\" for relation \"t\" already exists",
		),
	] {
		let (state, text) = refused(&mut stream, sql).await;
		assert_eq!(state, code, "{sql}: {text}");
		assert!(text.ends_with(message), "{sql}: {text}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT count(*) FROM pg_class WHERE relname = 't'").await,
		[[some("0")]].map(Vec::from).to_vec(),
		"a refused CREATE TABLE creates nothing"
	);

	run(
		&mut stream,
		"CREATE TABLE u (a integer, b integer, CONSTRAINT c CHECK (a > 0), \
		 CONSTRAINT x EXCLUDE (b WITH =))",
	)
	.await;
	for (sql, code, message) in [
		(
			"ALTER TABLE u ADD CONSTRAINT c CHECK (b > 0)",
			"42710",
			"constraint \"c\" for relation \"u\" already exists",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT x CHECK (a > 0)",
			"42710",
			"constraint \"x\" for relation \"u\" already exists",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT c EXCLUDE (a WITH =)",
			"42710",
			"constraint \"c\" for relation \"u\" already exists",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT x EXCLUDE (a WITH =)",
			"42P07",
			"relation \"x\" already exists",
		),
	] {
		let (state, text) = refused(&mut stream, sql).await;
		assert_eq!(state, code, "{sql}: {text}");
		assert!(text.ends_with(message), "{sql}: {text}");
	}
	assert_eq!(
		run(
			&mut stream,
			"CREATE TABLE IF NOT EXISTS u (a integer, CONSTRAINT c CHECK (a > 0), \
			 CONSTRAINT c CHECK (a < 9))"
		)
		.await,
		"CREATE TABLE",
		"a statement that creates a table that is there is not refused for a name it takes twice"
	);
	assert_eq!(
		rows(
			&mut stream,
			"SELECT conname FROM pg_constraint WHERE conrelid = 'u'::regclass AND contype IN ('c', 'x') \
			 ORDER BY conname"
		)
		.await,
		[[some("c")], [some("x")]].map(Vec::from).to_vec(),
		"no refused statement changed the constraints of the table"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_condition_that_is_not_a_boolean_is_refused_as_postgresql_refuses_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE u (a integer, t text, f boolean)").await;
	for (sql, code, message) in [
		(
			"CREATE TABLE t (a integer CHECK (a))",
			"42804",
			"argument of CHECK must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a text CHECK (a))",
			"42804",
			"argument of CHECK must be type boolean, not type text",
		),
		(
			"CREATE TABLE t (a integer CHECK (1))",
			"42804",
			"argument of CHECK must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a smallint, b bigint, CHECK (a + b))",
			"42804",
			"argument of CHECK must be type boolean, not type bigint",
		),
		(
			"CREATE TABLE t (a integer, CHECK ('x'))",
			"22P02",
			"invalid input syntax for type: boolean: \"x\"",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT k CHECK (a)",
			"42804",
			"argument of CHECK must be type boolean, not type integer",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT k CHECK (t || 'x')",
			"42804",
			"argument of CHECK must be type boolean, not type text",
		),
		(
			"ALTER TABLE u ADD COLUMN x integer CHECK (x)",
			"42804",
			"argument of CHECK must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (NOT a))",
			"42804",
			"argument of NOT must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer, CHECK (NOT NOT a))",
			"42804",
			"argument of NOT must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (NOT (a + 1)))",
			"42804",
			"argument of NOT must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (NOT a::text))",
			"42804",
			"argument of NOT must be type boolean, not type text",
		),
		(
			"CREATE TABLE t (a integer CHECK (a AND true))",
			"42804",
			"argument of AND must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (true OR a))",
			"42804",
			"argument of OR must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (a > 0 AND 1))",
			"42804",
			"argument of AND must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer, t text, CHECK (t AND a > 0))",
			"42804",
			"argument of AND must be type boolean, not type text",
		),
		(
			"CREATE TABLE t (a integer CHECK (a IS TRUE))",
			"42804",
			"argument of IS TRUE must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (a IS NOT TRUE))",
			"42804",
			"argument of IS NOT TRUE must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (a IS FALSE))",
			"42804",
			"argument of IS FALSE must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (a IS NOT FALSE))",
			"42804",
			"argument of IS NOT FALSE must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (a IS UNKNOWN))",
			"42804",
			"argument of IS UNKNOWN must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK (a IS NOT UNKNOWN))",
			"42804",
			"argument of IS NOT UNKNOWN must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK ((a > 0) OR (a + 1)))",
			"42804",
			"argument of OR must be type boolean, not type integer",
		),
		(
			"CREATE TABLE t (a integer CHECK ((NOT a) = true))",
			"42804",
			"argument of NOT must be type boolean, not type integer",
		),
		("CREATE TABLE t (a integer CHECK (NOT 'x'))", "22P02", "boolean: \"x\""),
		("CREATE TABLE t (a integer CHECK ('x' AND true))", "22P02", "boolean: \"x\""),
		("CREATE TABLE t (a integer CHECK (true OR 'x'))", "22P02", "boolean: \"x\""),
		("CREATE TABLE t (a integer CHECK ('x' IS TRUE))", "22P02", "boolean: \"x\""),
		(
			"CREATE TABLE t (a integer CHECK (a AND 'x'))",
			"42804",
			"argument of AND must be type boolean, not type integer",
		),
		("CREATE TABLE t (a integer CHECK ('x' AND a))", "22P02", "boolean: \"x\""),
		(
			"ALTER TABLE u ADD CONSTRAINT k CHECK (NOT a)",
			"42804",
			"argument of NOT must be type boolean, not type integer",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT k CHECK (a OR f)",
			"42804",
			"argument of OR must be type boolean, not type integer",
		),
		(
			"ALTER TABLE u ADD CONSTRAINT k CHECK (t IS TRUE)",
			"42804",
			"argument of IS TRUE must be type boolean, not type text",
		),
		("ALTER TABLE u ADD CONSTRAINT k CHECK (NOT 'x')", "22P02", "boolean: \"x\""),
		(
			"ALTER TABLE u ADD COLUMN x integer CHECK (NOT x)",
			"42804",
			"argument of NOT must be type boolean, not type integer",
		),
	] {
		let (state, text) = refused(&mut stream, sql).await;
		assert_eq!(state, code, "{sql}: {text}");
		assert!(text.ends_with(message), "{sql}: {text}");
	}
	assert_eq!(
		rows(&mut stream, "SELECT count(*) FROM pg_class WHERE relname = 't'").await,
		[[some("0")]].map(Vec::from).to_vec(),
		"a refused CREATE TABLE creates nothing"
	);
	assert_eq!(
		rows(
			&mut stream,
			"SELECT count(*) FROM information_schema.columns WHERE table_name = 'u' AND column_name = 'x'"
		)
		.await,
		[[some("0")]].map(Vec::from).to_vec(),
		"a refused ADD COLUMN adds nothing"
	);

	// A statement or an action that PostgreSQL skips does not read the condition.
	for (sql, tag) in [
		("CREATE TABLE IF NOT EXISTS u (a integer CHECK (a))", "CREATE TABLE"),
		("ALTER TABLE u ADD COLUMN IF NOT EXISTS a boolean CHECK (a)", "ALTER TABLE"),
	] {
		assert_eq!(run(&mut stream, sql).await, tag, "{sql}");
	}

	for sql in [
		"ALTER TABLE u ADD CONSTRAINT k_flag CHECK (f)",
		"ALTER TABLE u ADD CONSTRAINT k_yes CHECK ('yes')",
		"ALTER TABLE u ADD CONSTRAINT k_cmp CHECK (a > 0 AND t <> '')",
		"ALTER TABLE u ADD CONSTRAINT k_null CHECK (NULL)",
		"ALTER TABLE u ADD CONSTRAINT k_not CHECK (NOT (a > 1))",
		"ALTER TABLE u ADD CONSTRAINT k_not_flag CHECK (NOT f)",
		"ALTER TABLE u ADD CONSTRAINT k_not_null CHECK (NOT NULL)",
		"ALTER TABLE u ADD CONSTRAINT k_not_text CHECK (NOT 'true')",
		"ALTER TABLE u ADD CONSTRAINT k_and CHECK (a > 0 AND f)",
		"ALTER TABLE u ADD CONSTRAINT k_or CHECK (f OR NOT (a > 0))",
		"ALTER TABLE u ADD CONSTRAINT k_text_operand CHECK ('true' AND f)",
		"ALTER TABLE u ADD CONSTRAINT k_call CHECK (NOT abs(a) > 1)",
	] {
		assert_eq!(run(&mut stream, sql).await, "ALTER TABLE", "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_text_constant_that_stands_where_a_boolean_is_read_is_judged_as_the_boolean_it_names() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// (condition, whether a row passes it)
	for (index, (condition, passes)) in [
		("NOT 'false'", true),
		("NOT 'f'", true),
		("NOT ('no')", true),
		("NOT 'true'", false),
		("NOT 'on'", false),
		("'true' AND f", true),
		("true AND 'false'", false),
		("'false' OR f", true),
		("'false' OR NOT f", false),
		("f AND 'yes'", true),
		("'yes'", true),
		("'no'", false),
		("(NOT 'false') = f", true),
		("(NOT 'true') = f", false),
		("(true AND 'false') = f", false),
		("f = ('true' AND f)", true),
	]
	.into_iter()
	.enumerate()
	{
		let table = format!("c{index}");
		run(
			&mut stream,
			&format!("CREATE TABLE {table} (a integer, f boolean, CHECK ({condition}))"),
		)
		.await;
		let reply =
			exec(&mut stream, &format!("INSERT INTO {table} (a, f) VALUES (1, true)")).await;
		match reply.error {
			None => assert!(passes, "{condition}: the row was written"),
			Some((state, text)) => {
				assert!(!passes, "{condition}: {state} {text}");
				assert_eq!(state, "23514", "{condition}: {text}");
			}
		}
	}
	shutdown.cancel();
}

const NUMBERS: &str = "s smallint, a integer, b bigint, n numeric, r real, x double precision";

#[tokio::test]
async fn the_arithmetic_of_a_condition_is_refused_with_the_type_postgresql_gives_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, &format!("CREATE TABLE u ({NUMBERS})")).await;
	let boolean = "argument of CHECK must be type boolean, not type ";
	// (condition, code, message)
	for (condition, code, message) in [
		("r + 1.0", "42804", format!("{boolean}double precision")),
		("r + 1", "42804", format!("{boolean}double precision")),
		("x * 2", "42804", format!("{boolean}double precision")),
		("x + 1.5", "42804", format!("{boolean}double precision")),
		("r + n", "42804", format!("{boolean}double precision")),
		("r - b", "42804", format!("{boolean}double precision")),
		("r / 2", "42804", format!("{boolean}double precision")),
		("r::float8", "42804", format!("{boolean}double precision")),
		("r ^ 2", "42804", format!("{boolean}double precision")),
		("a ^ 2", "42804", format!("{boolean}double precision")),
		("n ^ a", "42804", format!("{boolean}numeric")),
		("r + r", "42804", format!("{boolean}real")),
		("-r", "42804", format!("{boolean}real")),
		("1.5e0", "42804", format!("{boolean}numeric")),
		("a + 1.5", "42804", format!("{boolean}numeric")),
		("n * 2", "42804", format!("{boolean}numeric")),
		("s + b", "42804", format!("{boolean}bigint")),
		("s + s", "42804", format!("{boolean}smallint")),
		("-(2147483648)", "42804", format!("{boolean}integer")),
		("-(-2147483648)", "42804", format!("{boolean}bigint")),
		("(r + 1) * 2", "42804", format!("{boolean}double precision")),
		("r + a::real", "42804", format!("{boolean}real")),
		("r % 2", "42883", "operator does not exist: real % integer".to_owned()),
		("x % 2", "42883", "operator does not exist: double precision % integer".to_owned()),
		("r % 1.5", "42883", "operator does not exist: real % numeric".to_owned()),
		("a % r", "42883", "operator does not exist: integer % real".to_owned()),
		(
			"(r + 1) % 2 = 0",
			"42883",
			"operator does not exist: double precision % integer".to_owned(),
		),
		("r + 'x'", "22P02", "real: \"x\"".to_owned()),
		("'x' + r", "22P02", "real: \"x\"".to_owned()),
		("a * 'x'", "22P02", "integer: \"x\"".to_owned()),
		("a ^ 'x'", "22P02", "double precision: \"x\"".to_owned()),
		("a + '1.5'", "22P02", "integer: \"1.5\"".to_owned()),
		("r % 'x'", "42883", "operator does not exist: real % unknown".to_owned()),
		("r + '1'", "42804", format!("{boolean}real")),
		("n - '1.5'", "42804", format!("{boolean}numeric")),
		(
			"NOT (r + 1)",
			"42804",
			"argument of NOT must be type boolean, not type double precision".to_owned(),
		),
		(
			"a > 0 AND r + r",
			"42804",
			"argument of AND must be type boolean, not type real".to_owned(),
		),
	] {
		for (place, sql) in [
			(
				"column",
				format!(
					"CREATE TABLE t (r real CHECK ({condition}), s smallint, a integer, b bigint, n numeric, x double precision)"
				),
			),
			("table", format!("CREATE TABLE t ({NUMBERS}, CONSTRAINT k CHECK ({condition}))")),
			("alter", format!("ALTER TABLE u ADD CONSTRAINT k CHECK ({condition})")),
		] {
			let (state, text) = refused(&mut stream, &sql).await;
			assert_eq!(state, code, "{place}: {condition}: {text}");
			assert!(text.ends_with(&message), "{place}: {condition}: {text}");
		}
	}
	assert_eq!(
		rows(&mut stream, "SELECT count(*) FROM pg_class WHERE relname = 't'").await,
		[[some("0")]].map(Vec::from).to_vec(),
		"a refused CREATE TABLE creates nothing"
	);
	assert_eq!(
		loaded_constraints(&mut stream, "u").await,
		Vec::<Vec<Cell>>::new(),
		"a refused ADD CONSTRAINT adds nothing"
	);

	// A condition over numbers that is a boolean is accepted, whatever the types it mixes, and so
	// is arithmetic whose type is not certain.
	for (index, condition) in [
		"r > 0",
		"r + 1 > 2",
		"r + n > 2",
		"a + 1.5 > 2",
		"x * 2 <> r",
		"(r + n) * 2 < x",
		"a % 2 = 0",
		"n % 2 = 1",
		"-r < 0",
		"r > n AND r < x",
		"abs(r) + 1 > 2",
		"r::float8 + 1 > 2",
	]
	.into_iter()
	.enumerate()
	{
		let sql = format!("ALTER TABLE u ADD CONSTRAINT k{index} CHECK ({condition})");
		assert_eq!(run(&mut stream, &sql).await, "ALTER TABLE", "{condition}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_condition_over_floats_and_numbers_judges_each_row_as_postgresql_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	let values = [
		"1.5, 1.25, 0.75, 1, 1, 1",
		"0.5, 0.5, 4.0, 2, 2, 3",
		"2.0, 3.0, 1.0, 4, 3, 5",
		"-1.0, -0.5, -2.0, -1, 0, 0",
		"0.1, 0.1, 0.1, 0, 0, 0",
	];
	// (condition, whether each of the rows above passes it)
	for (index, (condition, passes)) in [
		("r > 0", [true, true, true, false, true]),
		("r + 1 > 2", [true, false, true, false, false]),
		("r + n > 2", [true, false, true, false, false]),
		("i + 1.5 > 2", [true, true, true, false, false]),
		("x * 2 <> r", [false, true, false, true, true]),
		("(r + n) * 2 < x", [false, true, false, true, false]),
		("i % 2 = 0", [false, true, true, false, true]),
		("r / 2 < 1", [true, true, false, true, true]),
		("-r < 0", [true, true, true, false, true]),
		("n % 2 = 1", [false, false, true, false, false]),
		("r + 1e0 > 2", [true, false, true, false, false]),
		("s - i < 0", [false, false, true, false, false]),
		("r > n", [true, false, false, false, true]),
		("r + r > 1", [true, false, true, false, false]),
		("x / 4 > r", [false, true, false, true, false]),
	]
	.into_iter()
	.enumerate()
	{
		let table = format!("f{index}");
		run(
			&mut stream,
			&format!(
				"CREATE TABLE {table} (r real, n numeric(10,2), x double precision, i integer, \
				 s smallint, b bigint, CHECK ({condition}))"
			),
		)
		.await;
		for (row, passes) in values.into_iter().zip(passes) {
			let reply = exec(
				&mut stream,
				&format!("INSERT INTO {table} (r, n, x, i, s, b) VALUES ({row})"),
			)
			.await;
			match reply.error {
				None => assert!(passes, "{condition}: the row ({row}) was written"),
				Some((state, text)) => {
					assert!(!passes, "{condition}: ({row}): {state} {text}");
					assert_eq!(state, "23514", "{condition}: ({row}): {text}");
				}
			}
		}
	}
	shutdown.cancel();
}

pub(super) fn owner() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

/// The ids of the rows of the metadata table, as SurrealQL writes them; none when the table is not
/// there.
pub(super) async fn metadata_ids(ds: &Datastore) -> Vec<String> {
	let session = owner();
	let responses = ds
		.execute(
			"SELECT VALUE <string>id FROM __sql_metadata WHERE kind NOT IN ['column-order', 'primary-key-name', 'index-meta'] ORDER BY id",
			&session,
			None,
		)
		.await
		.expect("the query runs");
	let Some(response) = responses.into_iter().next() else {
		return Vec::new();
	};
	match response.result {
		Ok(surrealdb_types::Value::Array(ids)) => ids
			.iter()
			.map(|id| {
				if let surrealdb_types::Value::String(text) = id {
					text.clone()
				} else {
					panic!("an id is not text: {id:?}")
				}
			})
			.collect(),
		Ok(other) => panic!("the ids are not a list: {other:?}"),
		Err(_) => Vec::new(),
	}
}

/// Run `sql` in SurrealQL as the owner of the database.
pub(super) async fn surreal(ds: &Datastore, sql: &str) {
	let session = owner();
	for response in ds.execute(sql, &session, None).await.expect("the query runs") {
		response.result.unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
}

/// The export of the database as text.
pub(super) async fn export_text(ds: &Datastore) -> String {
	let (tx, rx) = bounded::<Vec<u8>>(16);
	let session = owner();
	let task = ds.export(&session, tx).await.expect("the export starts");
	let collector = tokio::spawn(async move {
		let mut out = Vec::new();
		while let Ok(chunk) = rx.recv().await {
			out.extend_from_slice(&chunk);
		}
		out
	});
	task.await.expect("the export completes");
	String::from_utf8(collector.await.expect("the export is collected")).expect("text")
}

#[tokio::test]
async fn the_rows_of_a_check_follow_the_ddl_that_defines_it() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	assert!(metadata_ids(&source).await.is_empty(), "no table before a feature needs one");
	prepare_post(&mut stream).await;
	let both = ["['event', 'post', 'CHK_likes']", "['event', 'post', 'CHK_version']"];
	assert_eq!(metadata_ids(&source).await, both.map(|id| format!("__sql_metadata:{id}")));

	run(&mut stream, "INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 10, 20)")
		.await;
	let (code, _) = refused(
		&mut stream,
		"ALTER TABLE \"post\" ADD CONSTRAINT \"CHK_small\" CHECK (\"likes\" < 10)",
	)
	.await;
	assert_eq!(code, "23514");
	assert_eq!(
		metadata_ids(&source).await.len(),
		2,
		"a check refused for a row that violates it leaves no row"
	);

	run(&mut stream, "ALTER TABLE \"post\" ADD CONSTRAINT \"CHK_name\" CHECK (\"name\" <> 'x')")
		.await;
	assert_eq!(metadata_ids(&source).await.len(), 3);
	run(&mut stream, "ALTER TABLE \"post\" DROP CONSTRAINT \"CHK_name\"").await;
	assert_eq!(metadata_ids(&source).await.len(), 2, "dropping a constraint removes its row");

	run(&mut stream, "ALTER TABLE \"post\" DROP COLUMN \"likes\"").await;
	assert_eq!(
		metadata_ids(&source).await,
		["__sql_metadata:['event', 'post', 'CHK_version']"],
		"dropping a column removes the rows of the checks that read it"
	);

	run(&mut stream, "DROP TABLE \"post\"").await;
	assert!(metadata_ids(&source).await.is_empty(), "dropping a table removes its rows");
	shutdown.cancel();
}

#[tokio::test]
async fn a_row_describes_an_event_only_while_the_event_is_there() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	assert_eq!(loaded_constraints(&mut stream, "post").await.len(), 3);

	surreal(&source, "REMOVE EVENT \"CHK_version\" ON post").await;
	assert_eq!(
		metadata_ids(&source).await.len(),
		2,
		"a removal outside the SQL front end leaves the row behind"
	);
	let listed = loaded_constraints(&mut stream, "post").await;
	assert_eq!(listed.len(), 2, "a row whose event is gone describes nothing");
	assert!(listed.iter().all(|row| row[2] == some("CHK_likes")));

	surreal(&source, "DEFINE EVENT plain ON post WHEN $event = 'CREATE' THEN { RETURN NONE }")
		.await;
	assert_eq!(
		loaded_constraints(&mut stream, "post").await.len(),
		2,
		"an event with no row is not a check"
	);

	surreal(&source, "REMOVE TABLE post").await;
	run(&mut stream, "CREATE TABLE \"post\" (\"id\" integer PRIMARY KEY, \"version\" integer)")
		.await;
	surreal(
		&source,
		"DEFINE EVENT \"CHK_version\" ON post WHEN $event != 'DELETE' THEN { IF version >= 999 { THROW 'no' } }",
	)
	.await;
	assert!(
		loaded_constraints(&mut stream, "post").await.is_empty(),
		"a table created over the SQL front end does not inherit the rows of a table of that name"
	);
	assert!(
		metadata_ids(&source).await.is_empty(),
		"creating the table cleared the rows of the table that was removed"
	);
	shutdown.cancel();
}

/// What names the table of the metadata rows and is refused with `42501`.
const DENIED: [&str; 19] = [
	"SELECT * FROM __sql_metadata",
	"SELECT * FROM \"__sql_metadata\"",
	"SELECT * FROM public.__sql_metadata",
	"INSERT INTO __sql_metadata (kind) VALUES ('x')",
	"UPDATE __sql_metadata SET kind = 'x'",
	"DELETE FROM __sql_metadata",
	"TRUNCATE __sql_metadata",
	"DROP TABLE __sql_metadata",
	"DROP TABLE IF EXISTS public.\"__sql_metadata\"",
	"ALTER TABLE __sql_metadata ADD COLUMN c integer",
	"CREATE TABLE __sql_metadata (id integer)",
	"CREATE TABLE IF NOT EXISTS __sql_metadata (id integer)",
	"CREATE INDEX i ON __sql_metadata (kind)",
	"CREATE VIEW __sql_metadata AS SELECT 1 AS one",
	"CREATE VIEW v AS SELECT * FROM __sql_metadata",
	"CREATE MATERIALIZED VIEW __sql_metadata AS SELECT 1 AS one",
	"CREATE TABLE child (id integer, m integer REFERENCES __sql_metadata (id))",
	"COMMENT ON TABLE __sql_metadata IS 'x'",
	"REFRESH MATERIALIZED VIEW __sql_metadata",
];

/// What names the table as the new name of another and is refused for another reason.
const REFUSED: [&str; 2] =
	["ALTER TABLE \"post\" RENAME TO __sql_metadata", "CREATE TABLE copy (LIKE __sql_metadata)"];

async fn assert_name_guard(source: &Datastore, stream: &mut TcpStream) {
	let before = metadata_ids(source).await;
	for statement in DENIED {
		let (code, message) = refused(stream, statement).await;
		assert_eq!(code, "42501", "{statement}: {message}");
	}
	for statement in REFUSED {
		refused(stream, statement).await;
	}
	assert_eq!(metadata_ids(source).await, before, "no refused statement changed a row");
	assert_eq!(
		rows(stream, "SELECT relname FROM pg_class WHERE relname = 'post'").await.len(),
		1,
		"nor a table"
	);
}

#[tokio::test]
async fn the_metadata_table_is_open_to_no_sql_before_or_after_it_exists() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE \"post\" (\"id\" integer PRIMARY KEY, \"version\" integer, \
		 CONSTRAINT \"CHK_a\" CHECK (\"version\" < 9), CONSTRAINT \"CHK_b\" CHECK (\"version\" > 0), \
		 CONSTRAINT \"CHK_c\" CHECK (\"version\" <> 5))",
	)
	.await;
	surreal(&source, "REMOVE TABLE __sql_metadata").await;
	assert!(metadata_ids(&source).await.is_empty(), "the table is gone");
	assert_name_guard(&source, &mut stream).await;
	assert!(metadata_ids(&source).await.is_empty(), "no refused statement made the table");
	shutdown.cancel();
}

#[tokio::test]
async fn the_metadata_table_is_neither_listed_nor_open_to_sql() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	assert_eq!(metadata_ids(&source).await.len(), 2, "the table exists");

	for listing in [
		"SELECT relname FROM pg_class WHERE relname LIKE '%sql_metadata%'",
		"SELECT table_name FROM information_schema.tables WHERE table_name LIKE '%sql_metadata%'",
		"SELECT tablename FROM pg_tables WHERE tablename LIKE '%sql_metadata%'",
		"SELECT column_name FROM information_schema.columns WHERE table_name LIKE '%sql_metadata%'",
	] {
		assert!(rows(&mut stream, listing).await.is_empty(), "{listing}");
	}
	assert_name_guard(&source, &mut stream).await;
	shutdown.cancel();
}

#[tokio::test]
async fn a_dump_and_its_import_keep_the_checks_working() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	let dump = export_text(&source).await;

	let target = Datastore::new("memory").await.expect("datastore");
	surreal(&target, "DEFINE NAMESPACE test; DEFINE DATABASE test").await;
	let session = owner();
	for response in target.import(&dump, &session).await.expect("the import runs") {
		response.result.unwrap_or_else(|error| panic!("{error}: {dump}"));
	}
	let (other, other_shutdown) = start_server_on(Arc::clone(&target)).await;
	let mut imported = connect(other).await;
	assert_eq!(
		loaded_constraints(&mut imported, "post").await,
		loaded_constraints(&mut stream, "post").await,
		"the imported database lists the checks the dumped one lists: {dump}"
	);
	let (code, _) = refused(
		&mut imported,
		"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 5000, 1)",
	)
	.await;
	assert_eq!(code, "23514", "the imported event still refuses");
	run(&mut imported, "ALTER TABLE \"post\" DROP CONSTRAINT \"CHK_version\"").await;
	assert_eq!(metadata_ids(&target).await, ["__sql_metadata:['event', 'post', 'CHK_likes']"]);
	run(
		&mut imported,
		"INSERT INTO \"post\" (\"id\", \"version\", \"likes\") VALUES (1, 5000, 6000)",
	)
	.await;
	shutdown.cancel();
	other_shutdown.cancel();
}
