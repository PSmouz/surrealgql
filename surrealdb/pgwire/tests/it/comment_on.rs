//! `COMMENT ON TABLE`, `COMMENT ON VIEW` and `COMMENT ON COLUMN` over the wire, one statement per
//! request as a client sends them: the comment is kept, `obj_description`, `col_description` and
//! `pg_description` read it back in the requests that follow, `NULL` and the empty text remove it,
//! and what PostgreSQL refuses is refused with its SQLSTATE and changes nothing.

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

/// The one cell of `sql`.
async fn cell(stream: &mut TcpStream, sql: &str) -> Cell {
	let mut rows = rows(stream, sql).await;
	assert_eq!(rows.len(), 1, "{sql}");
	let mut row = rows.remove(0);
	assert_eq!(row.len(), 1, "{sql}");
	row.remove(0)
}

fn some(text: &str) -> Cell {
	Some(text.to_owned())
}

/// The comment of the table `table`, read as a client that loads the schema reads it: the table is
/// named by joining the parts of its qualified name, quoted.
async fn table_comment(stream: &mut TcpStream, table: &str) -> Cell {
	cell(
		stream,
		&format!(
			"SELECT obj_description(('\"' || table_schema || '\".\"' || table_name || '\"')\
			 ::regclass, 'pg_class') FROM information_schema.tables WHERE table_name = '{table}'"
		),
	)
	.await
}

/// The comment of the column `column` of the table `table`, found by the column's position in
/// `information_schema.columns` and the table named as a client names it, by the oid of its
/// qualified name.
async fn column_comment(stream: &mut TcpStream, table: &str, column: &str) -> Cell {
	cell(
		stream,
		&format!(
			"SELECT col_description(('\"' || table_catalog || '\".\"' || table_schema || '\".\"' \
			 || table_name || '\"')::regclass::oid, ordinal_position) \
			 FROM information_schema.columns WHERE table_name = '{table}' \
			 AND column_name = '{column}'"
		),
	)
	.await
}

/// The comment of the relation `name`, found by the oid of its name as a regclass: a relation that
/// `information_schema.tables` does not list (a materialized view) is found as well.
async fn relation_comment(stream: &mut TcpStream, name: &str) -> Cell {
	cell(stream, &format!("SELECT obj_description('{name}'::regclass, 'pg_class')")).await
}

async fn prepare_person(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE \"person\" (\"id\" integer NOT NULL, \"age\" integer, \
		 \"name\" text NOT NULL, \"note\" text, CONSTRAINT \"PK_person\" PRIMARY KEY (\"id\"))",
		"CREATE VIEW \"adults\" AS SELECT \"name\" FROM \"person\" WHERE \"age\" >= 18",
	] {
		run(stream, sql).await;
	}
}

#[tokio::test]
async fn a_comment_is_read_back_by_the_functions_and_the_catalog_that_answer_for_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;
	assert_eq!(table_comment(&mut stream, "person").await, None, "a table starts with none");
	assert_eq!(column_comment(&mut stream, "person", "name").await, None);

	assert_eq!(run(&mut stream, "COMMENT ON TABLE \"person\" IS 'a person'").await, "COMMENT");
	assert_eq!(
		run(&mut stream, "COMMENT ON COLUMN \"person\".\"name\" IS 'the name'").await,
		"COMMENT"
	);
	run(&mut stream, "COMMENT ON COLUMN public.person.id IS 'the key'").await;
	run(&mut stream, "COMMENT ON VIEW adults IS 'the adults'").await;

	assert_eq!(table_comment(&mut stream, "person").await, some("a person"));
	assert_eq!(column_comment(&mut stream, "person", "name").await, some("the name"));
	assert_eq!(column_comment(&mut stream, "person", "id").await, some("the key"));
	assert_eq!(column_comment(&mut stream, "person", "age").await, None, "other columns keep none");
	assert_eq!(table_comment(&mut stream, "adults").await, some("the adults"));
	assert_eq!(
		rows(
			&mut stream,
			"SELECT c.relname, d.objsubid, d.description FROM pg_description d \
			 JOIN pg_class c ON c.oid = d.objoid WHERE c.relname IN ('person', 'adults') \
			 ORDER BY c.relname, d.objsubid"
		)
		.await,
		[
			[some("adults"), some("0"), some("the adults")],
			[some("person"), some("0"), some("a person")],
			[some("person"), some("1"), some("the key")],
			[some("person"), some("3"), some("the name")],
		]
		.map(Vec::from)
		.to_vec(),
		"pg_description lists a row for each comment, the table's at position 0"
	);
	assert_eq!(
		cell(&mut stream, "SELECT obj_description('person'::regclass, 'pg_class')").await,
		some("a person"),
		"a name read as a regclass names the table"
	);
	assert_eq!(
		cell(&mut stream, "SELECT col_description('person'::regclass, 0)").await,
		some("a person"),
		"position 0 of col_description is the table"
	);
	assert_eq!(
		cell(&mut stream, "SELECT obj_description('person'::regclass, 'pg_type')").await,
		None,
		"only the catalog pg_class has comments"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_is_replaced_and_removed_as_postgresql_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;

	run(&mut stream, "COMMENT ON TABLE person IS 'it''s ok'").await;
	assert_eq!(table_comment(&mut stream, "person").await, some("it's ok"));
	run(&mut stream, "COMMENT ON TABLE \"person\" IS E'two\\nlines'").await;
	assert_eq!(table_comment(&mut stream, "person").await, some("two\nlines"));
	run(&mut stream, "COMMENT ON TABLE person IS $$dollar $ quoted$$").await;
	assert_eq!(table_comment(&mut stream, "person").await, some("dollar $ quoted"));
	run(&mut stream, "COMMENT ON TABLE person IS NULL").await;
	assert_eq!(table_comment(&mut stream, "person").await, None, "NULL removes the comment");

	run(&mut stream, "COMMENT ON COLUMN person.note IS 'first'").await;
	run(&mut stream, "COMMENT ON COLUMN person.note IS 'second'").await;
	assert_eq!(column_comment(&mut stream, "person", "note").await, some("second"));
	run(&mut stream, "COMMENT ON COLUMN person.note IS ''").await;
	assert_eq!(
		column_comment(&mut stream, "person", "note").await,
		None,
		"the empty text removes the comment"
	);
	assert_eq!(
		rows(&mut stream, "SELECT count(*) FROM pg_description d WHERE d.objoid >= 16384").await,
		[[some("0")]].map(Vec::from).to_vec()
	);
	shutdown.cancel();
}

/// The rows of `pg_description` for the comments on `person` and `adults`, as (table, position,
/// text), in that order.
async fn description_rows(stream: &mut TcpStream) -> Vec<Vec<Cell>> {
	rows(
		stream,
		"SELECT c.relname, d.objsubid, d.description FROM pg_description d \
		 JOIN pg_class c ON c.oid = d.objoid WHERE c.relname IN ('person', 'adults') \
		 ORDER BY c.relname, d.objsubid",
	)
	.await
}

#[tokio::test]
async fn an_empty_text_removes_a_comment_and_a_blank_one_is_a_comment_as_in_postgresql() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;

	// The empty text removes the comment of a table, of a view and of a column, as NULL does:
	// the readers answer NULL and `pg_description` holds no row.
	run(&mut stream, "COMMENT ON TABLE person IS 'first'").await;
	run(&mut stream, "COMMENT ON VIEW adults IS 'first'").await;
	run(&mut stream, "COMMENT ON COLUMN person.note IS 'first'").await;
	assert_eq!(description_rows(&mut stream).await.len(), 3);
	run(&mut stream, "COMMENT ON TABLE person IS ''").await;
	run(&mut stream, "COMMENT ON VIEW adults IS ''").await;
	run(&mut stream, "COMMENT ON COLUMN person.note IS ''").await;
	assert_eq!(table_comment(&mut stream, "person").await, None);
	assert_eq!(table_comment(&mut stream, "adults").await, None);
	assert_eq!(column_comment(&mut stream, "person", "note").await, None);
	assert_eq!(description_rows(&mut stream).await, Vec::<Vec<Cell>>::new());

	// A text of white space only is a comment, and is read back as it was written.
	run(&mut stream, "COMMENT ON TABLE person IS '   '").await;
	run(&mut stream, "COMMENT ON VIEW adults IS E'\\n'").await;
	run(&mut stream, "COMMENT ON COLUMN person.note IS ' x '").await;
	assert_eq!(table_comment(&mut stream, "person").await, some("   "));
	assert_eq!(table_comment(&mut stream, "adults").await, some("\n"));
	assert_eq!(column_comment(&mut stream, "person", "note").await, some(" x "));
	assert_eq!(description_rows(&mut stream).await.len(), 3);

	// NULL removes a blank comment as it removes any other.
	run(&mut stream, "COMMENT ON TABLE person IS NULL").await;
	assert_eq!(table_comment(&mut stream, "person").await, None);
	assert_eq!(description_rows(&mut stream).await.len(), 2);
	shutdown.cancel();
}

#[tokio::test]
async fn a_comment_is_kept_by_a_prepared_statement_and_in_a_request_that_adds_the_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;

	let reply = extended(&mut stream, "COMMENT ON TABLE person IS 'prepared'").await;
	assert!(reply.error.is_none());
	assert_eq!(reply.tags, ["COMMENT"]);
	assert_eq!(table_comment(&mut stream, "person").await, some("prepared"));

	let reply = exec(
		&mut stream,
		"ALTER TABLE person ADD COLUMN extra text; COMMENT ON COLUMN person.extra IS 'added'",
	)
	.await;
	assert!(reply.error.is_none(), "{:?}", reply.error);
	assert_eq!(reply.tags, ["ALTER TABLE", "COMMENT"]);
	assert_eq!(
		column_comment(&mut stream, "person", "extra").await,
		some("added"),
		"a column the same request adds takes the comment"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn what_postgresql_refuses_is_refused_with_its_sqlstate_and_changes_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;
	run(&mut stream, "CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"name\" FROM \"person\"")
		.await;
	run(&mut stream, "COMMENT ON TABLE person IS 'kept'").await;
	run(&mut stream, "COMMENT ON COLUMN person.name IS 'kept too'").await;

	for (sql, sqlstate) in [
		("COMMENT ON TABLE nosuch IS 'x'", "42P01"),
		("COMMENT ON VIEW nosuch IS 'x'", "42P01"),
		("COMMENT ON MATERIALIZED VIEW nosuch IS 'x'", "42P01"),
		("COMMENT ON COLUMN nosuch.name IS 'x'", "42P01"),
		("COMMENT ON COLUMN person.nosuch IS 'x'", "42703"),
		("COMMENT ON TABLE adults IS 'x'", "42809"),
		("COMMENT ON TABLE roster IS 'x'", "42809"),
		("COMMENT ON VIEW person IS 'x'", "42809"),
		("COMMENT ON VIEW roster IS 'x'", "42809"),
		("COMMENT ON MATERIALIZED VIEW person IS 'x'", "42809"),
		("COMMENT ON MATERIALIZED VIEW adults IS 'x'", "42809"),
		("COMMENT ON COLUMN name IS 'x'", "42601"),
		("COMMENT ON COLUMN person IS 'x'", "42601"),
		// PostgreSQL keeps these; what cannot be kept is refused where it would be accepted.
		("COMMENT ON COLUMN adults.name IS 'x'", "0A000"),
		("COMMENT ON COLUMN roster.name IS 'x'", "0A000"),
	] {
		let reply = exec(&mut stream, sql).await;
		let (code, message) = reply.error.unwrap_or_else(|| panic!("{sql} was accepted"));
		assert_eq!(code, sqlstate, "{sql}: {message}");
		assert!(reply.tags.is_empty(), "{sql} completed");
	}
	assert_eq!(table_comment(&mut stream, "person").await, some("kept"));
	assert_eq!(column_comment(&mut stream, "person", "name").await, some("kept too"));
	assert_eq!(table_comment(&mut stream, "adults").await, None);
	assert_eq!(
		cell(
			&mut stream,
			"SELECT obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'roster'"
		)
		.await,
		None,
		"no refused statement wrote a comment on the materialized view"
	);
	assert_eq!(
		rows(&mut stream, "SELECT relname, relkind FROM pg_class WHERE relname = 'roster'").await,
		[[some("roster"), some("m")]].map(Vec::from).to_vec(),
		"the view is still a materialized view"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_materialized_view_keeps_the_comment_written_on_it_and_stays_a_materialized_view() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;
	run(&mut stream, "CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"name\" FROM \"person\"")
		.await;
	assert_eq!(relation_comment(&mut stream, "roster").await, None, "a view starts with none");

	assert_eq!(
		run(&mut stream, "COMMENT ON MATERIALIZED VIEW roster IS 'the roster'").await,
		"COMMENT"
	);
	assert_eq!(relation_comment(&mut stream, "roster").await, some("the roster"));
	assert_eq!(
		rows(
			&mut stream,
			"SELECT c.relname, d.objsubid, d.description FROM pg_description d \
			 JOIN pg_class c ON c.oid = d.objoid WHERE c.relname = 'roster'"
		)
		.await,
		[[some("roster"), some("0"), some("the roster")]].map(Vec::from).to_vec(),
		"pg_description lists the comment of the materialized view"
	);
	assert_eq!(
		rows(&mut stream, "SELECT matviewname FROM pg_matviews").await,
		[[some("roster")]].map(Vec::from).to_vec(),
		"the comment does not change what the relation is"
	);

	run(&mut stream, "INSERT INTO \"person\" (\"id\", \"name\") VALUES (1, 'ann')").await;
	run(&mut stream, "REFRESH MATERIALIZED VIEW roster").await;
	assert_eq!(
		rows(&mut stream, "SELECT \"name\" FROM \"roster\"").await,
		[[some("ann")]].map(Vec::from).to_vec(),
		"a refresh fills a materialized view that has a comment"
	);
	assert_eq!(relation_comment(&mut stream, "roster").await, some("the roster"));

	run(&mut stream, "COMMENT ON MATERIALIZED VIEW roster IS 'replaced'").await;
	assert_eq!(relation_comment(&mut stream, "roster").await, some("replaced"));
	run(&mut stream, "COMMENT ON MATERIALIZED VIEW roster IS NULL").await;
	assert_eq!(relation_comment(&mut stream, "roster").await, None, "NULL removes the comment");
	assert_eq!(
		rows(&mut stream, "SELECT matviewname FROM pg_matviews").await,
		[[some("roster")]].map(Vec::from).to_vec(),
		"still a materialized view once the comment is gone"
	);

	run(&mut stream, "COMMENT ON MATERIALIZED VIEW roster IS 'before the drop'").await;
	run(&mut stream, "DROP MATERIALIZED VIEW roster").await;
	run(&mut stream, "CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"name\" FROM \"person\"")
		.await;
	assert_eq!(
		relation_comment(&mut stream, "roster").await,
		None,
		"a view created over the name of a dropped one starts with none"
	);
	shutdown.cancel();
}

/// The constraints `pg_constraint` lists for `person` that are checks or exclusions.
async fn check_and_exclusion_constraints(stream: &mut TcpStream) -> Vec<Vec<Cell>> {
	rows(
		stream,
		"SELECT c.conname, c.contype FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid \
		 WHERE t.relname = 'person' AND c.contype IN ('c', 'x') ORDER BY c.conname",
	)
	.await
}

#[tokio::test]
async fn a_text_that_looks_like_a_marker_is_a_comment_as_written_and_changes_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;
	run(&mut stream, "CREATE MATERIALIZED VIEW \"roster\" AS SELECT \"name\" FROM \"person\"")
		.await;

	let kinds = "SELECT 'view' AS kind, viewname FROM pg_views WHERE schemaname = 'public' \
		UNION ALL SELECT 'matview', matviewname FROM pg_matviews ORDER BY 1, 2";
	let before = rows(&mut stream, kinds).await;
	assert_eq!(
		before,
		[[some("matview"), some("roster")], [some("view"), some("adults")]].map(Vec::from).to_vec(),
		"the view is a view and the materialized view is one"
	);
	assert!(check_and_exclusion_constraints(&mut stream).await.is_empty());

	for text in [
		"surrealdb:pg-matview:2",
		"surrealdb:pg-check:1 CHECK (age > 0)",
		"surrealdb:pg-exclude:1 gist",
		"surrealdb:sql-fk:1 parent",
		"surrealdb:my-fulltext:1 ft 0",
		"surrealdb:pg-",
		"SURREALDB:PG-MATVIEW:1",
		" surrealdb:pg-matview:1",
		"see surrealdb:pg-matview:1",
	] {
		for (object, name) in
			[("TABLE", "person"), ("VIEW", "adults"), ("MATERIALIZED VIEW", "roster")]
		{
			for protocol in ["simple", "extended"] {
				let sql = format!("COMMENT ON {object} {name} IS '{text}'");
				let reply = match protocol {
					"simple" => exec(&mut stream, &sql).await,
					_ => extended(&mut stream, &sql).await,
				};
				assert_eq!(reply.error, None, "{protocol}: {sql}");
			}
			assert_eq!(relation_comment(&mut stream, name).await, some(text), "{object}: {text}");
		}
		run(&mut stream, &format!("COMMENT ON COLUMN person.name IS '{text}'")).await;
		assert_eq!(column_comment(&mut stream, "person", "name").await, some(text), "{text}");

		assert_eq!(rows(&mut stream, kinds).await, before, "{text}: no relation changed its kind");
		assert!(
			check_and_exclusion_constraints(&mut stream).await.is_empty(),
			"{text}: no comment defines a constraint"
		);
	}

	for sql in [
		"COMMENT ON VIEW adults IS E'surrealdb:pg-matview:2'",
		"COMMENT ON VIEW adults IS $$surrealdb:pg-matview:2$$",
	] {
		run(&mut stream, sql).await;
		assert_eq!(
			relation_comment(&mut stream, "adults").await,
			some("surrealdb:pg-matview:2"),
			"{sql}"
		);
	}
	run(&mut stream, "COMMENT ON VIEW adults IS NULL").await;
	assert_eq!(relation_comment(&mut stream, "adults").await, None);
	shutdown.cancel();
}

/// A schema of many tables that each have a comment and a commented column is read back by the
/// requests a client loads comments with, each of which completes in the time of any other
/// request: a table or a column is looked up among the comments, not compared with each of them
/// in turn.
#[tokio::test]
async fn the_comments_of_a_schema_with_many_commented_tables_are_read_back_as_fast_as_any_other() {
	const TABLES: usize = 40;
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for i in 0..TABLES {
		for sql in [
			format!("CREATE TABLE \"t{i}\" (\"id\" integer NOT NULL, \"name\" text)"),
			format!("COMMENT ON TABLE \"t{i}\" IS 'table {i}'"),
			format!("COMMENT ON COLUMN \"t{i}\".\"name\" IS 'name {i}'"),
		] {
			run(&mut stream, &sql).await;
		}
	}
	for i in [0, TABLES / 2, TABLES - 1] {
		let table = format!("t{i}");
		assert_eq!(table_comment(&mut stream, &table).await, some(&format!("table {i}")));
		assert_eq!(column_comment(&mut stream, &table, "name").await, some(&format!("name {i}")));
		assert_eq!(column_comment(&mut stream, &table, "id").await, None);
	}
	// The comment of every column of the schema at once, as a client that loads all of them does.
	assert_eq!(
		cell(
			&mut stream,
			"SELECT count(col_description(('\"' || table_catalog || '\".\"' || table_schema \
			 || '\".\"' || table_name || '\"')::regclass::oid, ordinal_position)) \
			 FROM information_schema.columns"
		)
		.await,
		some(&TABLES.to_string())
	);
	shutdown.cancel();
}

/// The parameter count and the columns, as `(name, type oid)`, that a prepared statement is
/// described with.
async fn describe(stream: &mut TcpStream, sql: &str) -> (usize, Vec<(String, i32)>) {
	let mut packet = BytesMut::new();
	packet.put_u8(b'P');
	packet.put_i32((4 + 1 + sql.len() + 1 + 2) as i32);
	packet.put_u8(0);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	packet.put_i16(0);
	packet.put_u8(b'D');
	packet.put_i32(4 + 1 + 1);
	packet.put_u8(b'S');
	packet.put_u8(0);
	packet.put_u8(b'S');
	packet.put_i32(4);
	stream.write_all(&packet).await.expect("the statement to describe");
	let (mut parameters, mut columns) = (0, Vec::new());
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b't' => parameters = cur.get_i16() as usize,
				b'T' => {
					for _ in 0..cur.get_i16() {
						let name = cstring(&mut cur);
						cur.advance(4 + 2);
						columns.push((name, cur.get_i32()));
						cur.advance(2 + 4 + 2);
					}
				}
				b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&payload)),
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} was not described"));
	(parameters, columns)
}

/// A call of a catalog function is described as the call that was written: the column is named
/// after the function and is text, with the parameters of the call, whether or not the catalog
/// lists a comment for it to look up.
#[tokio::test]
async fn a_comment_function_is_described_as_the_call_that_was_written() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_person(&mut stream).await;
	let text = 25;
	for commented in [false, true] {
		for (sql, parameters, column) in [
			("SELECT col_description($1, $2)", 2, "col_description"),
			("SELECT obj_description($1, 'pg_class')", 1, "obj_description"),
			("SELECT obj_description($1)", 1, "obj_description"),
			("SELECT col_description('person'::regclass, 3)", 0, "col_description"),
			("SELECT pg_get_constraintdef($1)", 1, "pg_get_constraintdef"),
			("SELECT pg_get_serial_sequence($1, 'id')", 1, "pg_get_serial_sequence"),
		] {
			assert_eq!(
				describe(&mut stream, sql).await,
				(parameters, vec![(column.to_owned(), text)]),
				"{sql}, comments {commented}"
			);
		}
		run(&mut stream, "COMMENT ON TABLE \"person\" IS 'a person'").await;
	}
	shutdown.cancel();
}
