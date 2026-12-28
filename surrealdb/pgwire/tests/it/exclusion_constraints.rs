//! `EXCLUDE` constraints over the wire, one statement per request as a client sends them: an
//! exclusion over the equality of columns refuses a write that gives a row the values another row
//! has and lets a NULL conflict with nothing, the catalog lists it the way an ORM that loads the
//! schema reads it, and what the engine cannot hold is refused with an error and changes nothing.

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

type Cell = Option<String>;

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	start_server_on(Datastore::new("memory").await.expect("datastore")).await
}

async fn start_server_on(ds: Arc<Datastore>) -> (std::net::SocketAddr, CancellationToken) {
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

/// The exclusions of the table `table`, read as TypeORM reads the constraints of the tables it
/// loads: the name, the definition, the kind and the column of each constraint, one row for each
/// column the constraint covers.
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
			 AND \"t\".\"relname\" = '{table}') AND \"cnst\".\"contype\" = 'x' \
			 ORDER BY \"cnst\".\"conname\", \"a\".\"attnum\""
		),
	)
	.await
}

/// The SQLSTATE and the message of the error `sql` fails with, which must fail.
async fn refused(stream: &mut TcpStream, sql: &str) -> (String, String) {
	exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} was accepted"))
}

/// The indexes of the table `table`, read as TypeORM reads the indexes of the tables it loads: an
/// index that a constraint of the same name holds is left out.
async fn loaded_indexes(stream: &mut TcpStream, table: &str) -> Vec<Vec<Cell>> {
	rows(
		stream,
		&format!(
			"SELECT \"ns\".\"nspname\" AS \"table_schema\", \"t\".\"relname\" AS \"table_name\", \
			 \"i\".\"relname\" AS \"constraint_name\", \"a\".\"attname\" AS \"column_name\", \
			 CASE \"ix\".\"indisunique\" WHEN 't' THEN 'TRUE' ELSE'FALSE' END AS \"is_unique\", \
			 pg_get_expr(\"ix\".\"indpred\", \"ix\".\"indrelid\") AS \"condition\", \
			 \"types\".\"typname\" AS \"type_name\", \"am\".\"amname\" AS \"index_type\" \
			 FROM \"pg_class\" \"t\" \
			 INNER JOIN \"pg_index\" \"ix\" ON \"ix\".\"indrelid\" = \"t\".\"oid\" \
			 INNER JOIN \"pg_attribute\" \"a\" ON \"a\".\"attrelid\" = \"t\".\"oid\" \
			 AND \"a\".\"attnum\" = ANY (\"ix\".\"indkey\") \
			 INNER JOIN \"pg_namespace\" \"ns\" ON \"ns\".\"oid\" = \"t\".\"relnamespace\" \
			 INNER JOIN \"pg_class\" \"i\" ON \"i\".\"oid\" = \"ix\".\"indexrelid\" \
			 INNER JOIN \"pg_type\" \"types\" ON \"types\".\"oid\" = \"a\".\"atttypid\" \
			 INNER JOIN \"pg_am\" \"am\" ON \"i\".\"relam\" = \"am\".\"oid\" \
			 LEFT JOIN \"pg_constraint\" \"cnst\" ON \"cnst\".\"conname\" = \"i\".\"relname\" \
			 WHERE \"t\".\"relkind\" IN ('r', 'p') AND \"cnst\".\"contype\" IS NULL \
			 AND (\"ns\".\"nspname\" = 'public' AND \"t\".\"relname\" = '{table}') \
			 ORDER BY \"i\".\"relname\""
		),
	)
	.await
}

async fn prepare_post(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"post\" (\"id\" integer NOT NULL, \"name\" character varying, \
		 \"likes\" integer, CONSTRAINT \"PK_post\" PRIMARY KEY (\"id\"), \
		 CONSTRAINT \"XCL_name\" EXCLUDE USING gist (\"name\" WITH =))",
	)
	.await;
}

async fn prepare_item(stream: &mut TcpStream) {
	run(
		stream,
		"CREATE TABLE \"item\" (\"id\" integer NOT NULL, \"a\" integer, \"b\" integer, \
		 CONSTRAINT \"PK_item\" PRIMARY KEY (\"id\"))",
	)
	.await;
}

/// The names of the exclusions of `table`, once each, in name order.
async fn exclusion_names(stream: &mut TcpStream, table: &str) -> Vec<String> {
	let mut names: Vec<String> = loaded_constraints(stream, table)
		.await
		.into_iter()
		.filter_map(|row| row[2].clone())
		.collect();
	names.dedup();
	names
}

#[tokio::test]
async fn a_schema_loader_reads_the_exclusions_a_table_was_created_with() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	run(&mut stream, "CREATE INDEX \"IDX_post_likes\" ON \"post\" (\"likes\")").await;
	assert_eq!(
		loaded_constraints(&mut stream, "post").await,
		[[
			some("public"),
			some("post"),
			some("XCL_name"),
			some("EXCLUDE USING gist (name WITH =)"),
			some("EXCLUDE"),
			some("name")
		]]
		.map(Vec::from)
		.to_vec(),
		"the exclusion is listed with the text that follows EXCLUDE, which TypeORM reads"
	);
	let indexes = loaded_indexes(&mut stream, "post").await;
	let named: Vec<&str> = indexes.iter().filter_map(|row| row[2].as_deref()).collect();
	assert!(named.contains(&"IDX_post_likes"), "{named:?}");
	assert!(
		!named.contains(&"XCL_name"),
		"the index an exclusion holds is not an index of its own: {named:?}"
	);
	assert_eq!(
		rows(
			&mut stream,
			"SELECT constraint_name FROM information_schema.table_constraints \
			 WHERE table_name = 'post' AND constraint_name = 'XCL_name'"
		)
		.await,
		Vec::<Vec<Cell>>::new(),
		"information_schema.table_constraints does not list an exclusion, as PostgreSQL's does not"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_write_that_repeats_the_values_of_a_row_is_refused_and_a_null_conflicts_with_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	run(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (1, 'a')").await;

	let (code, message) =
		refused(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (2, 'a')").await;
	assert_eq!(code, "23505", "the refusal is the unique index's: {message}");
	assert!(message.contains("XCL_name"), "{message}");

	run(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (2, 'b')").await;
	let (code, message) =
		refused(&mut stream, "UPDATE \"post\" SET \"name\" = 'a' WHERE \"id\" = 2").await;
	assert_eq!(code, "23505", "{message}");
	let (code, _) =
		refused(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (3, 'c'), (4, 'c')")
			.await;
	assert_eq!(code, "23505");
	assert_eq!(
		run(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (5, NULL), (6, NULL)")
			.await,
		"INSERT 0 2",
		"a NULL conflicts with nothing"
	);
	assert_eq!(
		rows(&mut stream, "SELECT \"id\", \"name\" FROM \"post\" ORDER BY \"id\"").await,
		[[some("1"), some("a")], [some("2"), some("b")], [some("5"), None], [some("6"), None]]
			.map(Vec::from)
			.to_vec(),
		"a refused statement stores none of its rows"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_prepared_statement_is_held_to_the_exclusions_too() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	let reply =
		extended(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (1, 'a')").await;
	assert!(reply.error.is_none(), "{:?}", reply.error);
	let reply =
		extended(&mut stream, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (2, 'a')").await;
	let (code, message) = reply.error.expect("the insert is refused");
	assert_eq!(code, "23505", "{message}");
	shutdown.cancel();
}

#[tokio::test]
async fn an_exclusion_over_several_columns_is_added_and_dropped() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_item(&mut stream).await;
	run(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\", \"b\") VALUES (1, 1, 1), (2, 1, 2)")
		.await;

	assert_eq!(
		run(
			&mut stream,
			"ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_pair\" \
			 EXCLUDE USING gist (\"a\" WITH =, \"b\" WITH =)"
		)
		.await,
		"ALTER TABLE"
	);
	let loaded = loaded_constraints(&mut stream, "item").await;
	assert_eq!(
		loaded.iter().map(|row| row[5].clone()).collect::<Vec<_>>(),
		[some("a"), some("b")],
		"one row for each column the exclusion covers"
	);
	assert!(
		loaded.iter().all(|row| row[3] == some("EXCLUDE USING gist (a WITH =, b WITH =)")),
		"{loaded:?}"
	);
	assert_eq!(
		refused(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\", \"b\") VALUES (3, 1, 1)")
			.await
			.0,
		"23505"
	);
	run(
		&mut stream,
		"INSERT INTO \"item\" (\"id\", \"a\", \"b\") VALUES (3, 1, NULL), (4, 1, NULL)",
	)
	.await;

	assert_eq!(
		run(&mut stream, "ALTER TABLE \"item\" DROP CONSTRAINT \"XCL_pair\"").await,
		"ALTER TABLE"
	);
	run(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\", \"b\") VALUES (5, 1, 1)").await;
	assert_eq!(exclusion_names(&mut stream, "item").await, Vec::<String>::new());
	shutdown.cancel();
}

#[tokio::test]
async fn an_exclusion_added_over_rows_that_conflict_is_refused_and_not_defined() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_item(&mut stream).await;
	run(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\", \"b\") VALUES (1, 1, 1), (2, 1, 2)")
		.await;

	let (code, message) = refused(
		&mut stream,
		"ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_late\" EXCLUDE USING gist (\"a\" WITH =)",
	)
	.await;
	assert_eq!(code, "23505", "the engine's refusal to build the index over the rows: {message}");
	assert_eq!(exclusion_names(&mut stream, "item").await, Vec::<String>::new());
	run(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\", \"b\") VALUES (3, 1, 3)").await;

	run(
		&mut stream,
		"ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_b\" EXCLUDE USING gist (\"b\" WITH =)",
	)
	.await;
	// An exclusion is an index, so a name the table already has for one is a relation that exists
	// (42P07), as in PostgreSQL.
	for (sql, code) in [
		("ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_b\" EXCLUDE (\"a\" WITH =)", "42P07"),
		("ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_x\" EXCLUDE (\"nope\" WITH =)", "42703"),
		("ALTER TABLE \"item\" DROP CONSTRAINT \"XCL_nope\"", "42704"),
	] {
		assert_eq!(refused(&mut stream, sql).await.0, code, "{sql}");
	}
	assert_eq!(
		run(&mut stream, "ALTER TABLE \"item\" DROP CONSTRAINT IF EXISTS \"XCL_nope\"").await,
		"ALTER TABLE"
	);
	assert_eq!(exclusion_names(&mut stream, "item").await, ["XCL_b"]);
	shutdown.cancel();
}

#[tokio::test]
async fn dropping_a_column_drops_the_exclusions_that_cover_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	prepare_item(&mut stream).await;
	run(
		&mut stream,
		"ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_pair\" \
		 EXCLUDE USING gist (\"a\" WITH =, \"b\" WITH =)",
	)
	.await;
	run(&mut stream, "ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_a\" EXCLUDE (\"a\" WITH =)").await;
	assert_eq!(exclusion_names(&mut stream, "item").await, ["XCL_a", "XCL_pair"]);

	run(&mut stream, "ALTER TABLE \"item\" DROP COLUMN \"b\"").await;
	assert_eq!(
		exclusion_names(&mut stream, "item").await,
		["XCL_a"],
		"the exclusion that covers the dropped column goes with it"
	);
	run(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\") VALUES (1, 1)").await;
	assert_eq!(
		refused(&mut stream, "INSERT INTO \"item\" (\"id\", \"a\") VALUES (2, 1)").await.0,
		"23505"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn what_an_exclusion_cannot_hold_is_refused_and_nothing_is_created() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for (sql, code) in [
		("CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH &&))", "0A000"),
		("CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH <>))", "0A000"),
		("CREATE TABLE t (a integer, EXCLUDE USING spgist (a WITH =))", "0A000"),
		("CREATE TABLE t (a integer, EXCLUDE (nope WITH =))", "42703"),
		(
			"CREATE TABLE t (a integer, b integer, CONSTRAINT d EXCLUDE (a WITH =), \
			 CONSTRAINT d EXCLUDE (b WITH =))",
			"42P07",
		),
		(
			"CREATE TABLE t (a integer, b integer, CONSTRAINT d EXCLUDE (a WITH =), \
			 CONSTRAINT d CHECK (b > 0))",
			"42710",
		),
		("CREATE TABLE t (a integer, EXCLUDE ((a + 1) WITH =))", "42601"),
		("CREATE TABLE t (a integer, EXCLUDE (a WITH =) WHERE (a > 0))", "42601"),
		("CREATE TABLE t (a integer, EXCLUDE (a WITH =) DEFERRABLE INITIALLY DEFERRED)", "0A000"),
		("CREATE TABLE t (a integer, EXCLUDE (a WITH =) DEFERRABLE NOT DEFERRABLE)", "42601"),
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

fn owner() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

/// The ids of the rows of the metadata table, as SurrealQL writes them; none when the table is not
/// there.
async fn metadata_ids(ds: &Datastore) -> Vec<String> {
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
async fn surreal(ds: &Datastore, sql: &str) {
	let session = owner();
	for response in ds.execute(sql, &session, None).await.expect("the query runs") {
		response.result.unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
}

/// The export of the database as text.
async fn export_text(ds: &Datastore) -> String {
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
async fn the_rows_of_an_exclusion_follow_the_ddl_that_defines_it() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	assert!(metadata_ids(&source).await.is_empty(), "no table before a feature needs one");
	prepare_post(&mut stream).await;
	assert_eq!(metadata_ids(&source).await, ["__sql_metadata:['index', 'post', 'XCL_name']"]);

	run(
		&mut stream,
		"INSERT INTO \"post\" (\"id\", \"name\", \"likes\") VALUES (1, 'a', 5), (2, 'b', 5)",
	)
	.await;
	let (code, _) = refused(
		&mut stream,
		"ALTER TABLE \"post\" ADD CONSTRAINT \"XCL_likes\" EXCLUDE (\"likes\" WITH =)",
	)
	.await;
	assert_eq!(code, "23505", "rows that conflict refuse the exclusion");
	assert_eq!(
		metadata_ids(&source).await.len(),
		1,
		"an exclusion refused for the rows the table has leaves no row"
	);

	run(&mut stream, "DELETE FROM \"post\" WHERE \"id\" = 2").await;
	run(
		&mut stream,
		"ALTER TABLE \"post\" ADD CONSTRAINT \"XCL_pair\" EXCLUDE (\"name\" WITH =, \"likes\" WITH =)",
	)
	.await;
	assert_eq!(metadata_ids(&source).await.len(), 2);
	run(&mut stream, "ALTER TABLE \"post\" DROP CONSTRAINT \"XCL_pair\"").await;
	assert_eq!(metadata_ids(&source).await.len(), 1, "dropping a constraint removes its row");

	run(
		&mut stream,
		"ALTER TABLE \"post\" ADD CONSTRAINT \"XCL_likes\" EXCLUDE (\"likes\" WITH =)",
	)
	.await;
	run(&mut stream, "ALTER TABLE \"post\" DROP COLUMN \"likes\"").await;
	assert_eq!(
		metadata_ids(&source).await,
		["__sql_metadata:['index', 'post', 'XCL_name']"],
		"dropping a column removes the rows of the exclusions that cover it"
	);

	run(&mut stream, "ALTER TABLE \"post\" DROP CONSTRAINT \"XCL_name\"").await;
	assert!(metadata_ids(&source).await.is_empty(), "dropping the last constraint leaves no row");
	prepare_item(&mut stream).await;
	run(&mut stream, "ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_a\" EXCLUDE (\"a\" WITH =)").await;
	assert_eq!(metadata_ids(&source).await.len(), 1);
	run(&mut stream, "DROP TABLE \"item\"").await;
	assert!(metadata_ids(&source).await.is_empty(), "dropping a table removes its rows");
	shutdown.cancel();
}

#[tokio::test]
async fn a_row_describes_an_index_only_while_the_index_is_there() {
	let source = Datastore::new("memory").await.expect("datastore");
	let (addr, shutdown) = start_server_on(Arc::clone(&source)).await;
	let mut stream = connect(addr).await;
	prepare_post(&mut stream).await;
	assert_eq!(exclusion_names(&mut stream, "post").await, ["XCL_name"]);

	surreal(&source, "REMOVE INDEX \"XCL_name\" ON post").await;
	assert_eq!(
		metadata_ids(&source).await.len(),
		1,
		"a removal outside the SQL front end leaves the row"
	);
	assert!(
		exclusion_names(&mut stream, "post").await.is_empty(),
		"a row whose index is gone describes nothing"
	);

	run(&mut stream, "CREATE UNIQUE INDEX \"XCL_name\" ON \"post\" (\"name\")").await;
	assert!(
		exclusion_names(&mut stream, "post").await.is_empty(),
		"an index created over the SQL front end does not inherit the row of an earlier one"
	);
	assert!(metadata_ids(&source).await.is_empty());

	surreal(&source, "DEFINE INDEX plain ON post FIELDS likes UNIQUE").await;
	assert!(
		exclusion_names(&mut stream, "post").await.is_empty(),
		"a unique index with no row is not an exclusion"
	);

	prepare_item(&mut stream).await;
	run(&mut stream, "ALTER TABLE \"item\" ADD CONSTRAINT \"XCL_a\" EXCLUDE (\"a\" WITH =)").await;
	surreal(&source, "REMOVE TABLE item").await;
	run(
		&mut stream,
		"CREATE TABLE \"item\" (\"id\" integer PRIMARY KEY, \"a\" integer, \
		 CONSTRAINT \"XCL_a\" UNIQUE (\"a\"))",
	)
	.await;
	assert!(
		exclusion_names(&mut stream, "item").await.is_empty(),
		"a table created over the SQL front end does not inherit the rows of a table of that name"
	);
	assert!(metadata_ids(&source).await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_dump_and_its_import_keep_the_exclusions_working() {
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
		"the imported database lists the exclusions the dumped one lists: {dump}"
	);
	run(&mut imported, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (1, 'a')").await;
	assert_eq!(
		refused(&mut imported, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (2, 'a')").await.0,
		"23505",
		"the imported index still refuses"
	);
	run(&mut imported, "ALTER TABLE \"post\" DROP CONSTRAINT \"XCL_name\"").await;
	assert!(metadata_ids(&target).await.is_empty());
	run(&mut imported, "INSERT INTO \"post\" (\"id\", \"name\") VALUES (2, 'a')").await;
	shutdown.cancel();
	other_shutdown.cancel();
}
