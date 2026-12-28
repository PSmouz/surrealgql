//! `DROP TYPE ... CASCADE` over the wire, one statement per request as a client sends them: the
//! columns that hold the enum (or an array of it, or a domain over it), the indexes over those
//! columns and the domain are dropped with it, the rest of the table and the other tables stay,
//! and what the statement cannot do is refused and changes nothing.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::dbs::Session;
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

/// Run `sql` as a simple query and return the rows of its result set, or the error's message.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Vec<Vec<Cell>>, String> {
	query_coded(stream, sql).await.map_err(|(_, message)| message)
}

/// Run `sql` as a simple query and return the rows of its result set, or the error's SQLSTATE and
/// message.
async fn query_coded(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<Vec<Cell>>, (String, String)> {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	let mut rows: Vec<Vec<Cell>> = Vec::new();
	let mut error = None;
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
					rows.push(row);
				}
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
					error = Some((code, message));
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
		None => Ok(rows),
	}
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

/// The first column of each row of `sql`, as text.
async fn column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	query(stream, sql)
		.await
		.unwrap_or_else(|error| panic!("{sql}: {error}"))
		.into_iter()
		.map(|row| row.into_iter().next().flatten().unwrap_or_default())
		.collect()
}

const COLUMNS: &str = "SELECT column_name FROM information_schema.columns \
	WHERE table_name = 'person' ORDER BY column_name";

const INDEXES: &str =
	"SELECT indexname FROM pg_indexes WHERE tablename = 'person' ORDER BY indexname";

#[tokio::test]
async fn dropping_an_enum_with_cascade_drops_what_depends_on_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TYPE \"mood\" AS ENUM ('sad', 'ok', 'happy')",
		"CREATE DOMAIN \"moody\" AS mood",
		"CREATE TABLE \"person\" (\"id\" SERIAL NOT NULL, \"name\" text NOT NULL, \
		 \"feeling\" \"mood\", \"past\" \"mood\" array, \"tone\" \"moody\", \"note\" text, \
		 CONSTRAINT \"PK_person\" PRIMARY KEY (\"id\"))",
		"CREATE INDEX \"IDX_feeling\" ON \"person\" (\"feeling\")",
		"CREATE INDEX \"IDX_feeling_name\" ON \"person\" (\"name\", \"feeling\")",
		"CREATE INDEX \"IDX_name\" ON \"person\" (\"name\")",
		"CREATE TABLE \"unrelated\" (\"id\" integer NOT NULL, \"label\" text, \
		 CONSTRAINT \"PK_unrelated\" PRIMARY KEY (\"id\"))",
		"INSERT INTO \"person\" (\"name\", \"feeling\", \"tone\", \"note\") \
		 VALUES ('ann', 'happy', 'ok', 'kept')",
		"INSERT INTO \"unrelated\" (\"id\", \"label\") VALUES (1, 'kept')",
	] {
		run(&mut stream, sql).await;
	}
	assert_eq!(
		column(&mut stream, COLUMNS).await,
		["feeling", "id", "name", "note", "past", "tone"]
	);

	let refused = query(&mut stream, "DROP TYPE \"mood\"").await;
	assert!(refused.is_err(), "DROP TYPE without CASCADE is refused while a column holds it");
	assert_eq!(
		column(&mut stream, COLUMNS).await.len(),
		6,
		"the refused statement changed nothing"
	);

	run(&mut stream, "DROP TYPE IF EXISTS \"public\".\"mood\" CASCADE").await;
	assert_eq!(column(&mut stream, COLUMNS).await, ["id", "name", "note"]);
	assert_eq!(
		column(&mut stream, INDEXES).await,
		["IDX_name", "PK_person"],
		"the indexes over the dropped columns went with them"
	);
	assert_eq!(
		column(
			&mut stream,
			"SELECT typname FROM pg_type WHERE typname IN ('mood', 'moody') ORDER BY typname"
		)
		.await,
		Vec::<String>::new(),
		"the enum and the domain over it are gone"
	);
	assert_eq!(
		column(&mut stream, "SELECT name || '/' || note FROM person").await,
		["ann/kept"],
		"the rows keep the columns that do not hold the type"
	);
	assert_eq!(
		column(&mut stream, "SELECT label FROM unrelated").await,
		["kept"],
		"a table that holds none of the types is untouched"
	);

	run(&mut stream, "CREATE TYPE \"mood\" AS ENUM ('fine')").await;
	assert_eq!(
		column(&mut stream, "SELECT enumlabel FROM pg_enum").await,
		["fine"],
		"the name is free again"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn cascade_names_its_types_as_drop_type_does() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TYPE \"color\" AS ENUM ('red')",
		"CREATE TYPE \"size\" AS ENUM ('s', 'm')",
		"CREATE TABLE \"item\" (\"id\" SERIAL NOT NULL, \"c\" \"color\", \"s\" \"size\", \
		 CONSTRAINT \"PK_item\" PRIMARY KEY (\"id\"))",
	] {
		run(&mut stream, sql).await;
	}
	assert!(
		query(&mut stream, "DROP TYPE \"nosuch\" CASCADE").await.is_err(),
		"a type that does not exist is an error"
	);
	run(&mut stream, "DROP TYPE IF EXISTS \"nosuch\", \"alsonot\" CASCADE").await;
	let item_columns = "SELECT column_name FROM information_schema.columns \
		WHERE table_name = 'item' ORDER BY column_name";
	assert!(
		query(&mut stream, "DROP DOMAIN \"color\" CASCADE").await.is_err(),
		"DROP DOMAIN of an enum is an error"
	);
	assert_eq!(
		column(&mut stream, item_columns).await,
		["c", "id", "s"],
		"the refused statement dropped no column"
	);
	run(&mut stream, "DROP TYPE IF EXISTS public.color, public.size CASCADE").await;
	assert_eq!(
		column(&mut stream, item_columns).await,
		["id"],
		"both types and their columns went in one statement"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn cascade_refuses_a_composite_type_over_the_enum_and_changes_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TYPE \"mood\" AS ENUM ('sad', 'ok')",
		"CREATE TYPE \"pair\" AS (\"a\" \"mood\", \"b\" integer)",
		"CREATE TABLE \"person\" (\"id\" SERIAL NOT NULL, \"feeling\" \"mood\", \"note\" text, \
		 CONSTRAINT \"PK_person\" PRIMARY KEY (\"id\"))",
	] {
		run(&mut stream, sql).await;
	}
	let error = query(&mut stream, "DROP TYPE \"mood\" CASCADE").await.unwrap_err();
	assert!(error.contains("pair"), "{error}");
	assert_eq!(column(&mut stream, COLUMNS).await, ["feeling", "id", "note"]);
	assert_eq!(
		column(&mut stream, "SELECT typname FROM pg_type WHERE typname = 'mood'").await,
		["mood"]
	);
	run(&mut stream, "DROP TYPE \"pair\"").await;
	run(&mut stream, "DROP TYPE \"mood\" CASCADE").await;
	assert_eq!(column(&mut stream, COLUMNS).await, ["id", "note"]);
	shutdown.cancel();
}

/// A server over a datastore that has run `setup`, written in SurrealQL: the indexes the catalog
/// views do not list, which only SurrealQL defines over a typed column.
async fn start_server_after(setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	let setup = format!("DEFINE NAMESPACE test; DEFINE DATABASE test COMPATIBILITY 4; {setup}");
	for result in ds.execute(&setup, &session, None).await.expect("setup") {
		result.result.expect("setup statement");
	}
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

const ARTICLE: &str = "
	DEFINE TYPE meta AS { kind: string } SQL TYPE POSTGRESQL 'jsonb';
	DEFINE TYPE vec AS array<float, 3> SQL TYPE POSTGRESQL 'vector(3)';
	DEFINE TABLE article SCHEMAFULL;
	DEFINE FIELD title ON article TYPE string;
	DEFINE FIELD data ON article TYPE none | null | meta;
	DEFINE FIELD embedding ON article TYPE none | null | vec;
	DEFINE INDEX article_title_idx ON article FIELDS title;
	DEFINE INDEX article_count_idx ON article COUNT;
	DEFINE INDEX article_data_kind ON article FIELDS data.kind;
	DEFINE INDEX article_embedding_idx ON article FIELDS embedding HNSW DIMENSION 3 DIST EUCLIDEAN;
	CREATE article:1 SET title = 'kept', data = { kind: 'a' }, embedding = [1.0, 2.0, 3.0]
		RETURN NONE;
";

/// Whether the index `name` of `article` is defined: defining a plain index of that name over
/// `title` is refused while one is, and when it is not, it is defined (and is dropped again).
async fn is_defined(stream: &mut TcpStream, name: &str) -> bool {
	let define = format!("CREATE INDEX \"{name}\" ON \"article\" (\"title\")");
	match query(stream, &define).await {
		Ok(_) => {
			run(stream, &format!("DROP INDEX \"{name}\"")).await;
			false
		}
		Err(error) => {
			assert!(error.contains("already exists"), "{name}: {error}");
			true
		}
	}
}

#[tokio::test]
async fn cascade_drops_the_indexes_the_views_do_not_list_with_the_column_they_cover() {
	let (addr, shutdown) = start_server_after(ARTICLE).await;
	let mut stream = connect(addr).await;
	let indexes =
		["article_title_idx", "article_count_idx", "article_data_kind", "article_embedding_idx"];
	for name in indexes {
		assert!(is_defined(&mut stream, name).await, "{name} is defined to begin with");
	}

	run(&mut stream, "DROP TYPE \"meta\" CASCADE").await;
	for (name, defined) in indexes.into_iter().zip([true, true, false, true]) {
		assert_eq!(
			is_defined(&mut stream, name).await,
			defined,
			"{name} after the column of a nested path went"
		);
	}
	run(&mut stream, "DROP DOMAIN \"vec\" CASCADE").await;
	for (name, defined) in indexes.into_iter().zip([true, true, false, false]) {
		assert_eq!(
			is_defined(&mut stream, name).await,
			defined,
			"{name} after the vector column went"
		);
	}
	assert_eq!(
		column(&mut stream, "SELECT title FROM article").await,
		["kept"],
		"the rows keep the columns that do not hold the types"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn cascade_refuses_a_table_whose_index_covers_columns_that_cannot_be_told() {
	let (addr, shutdown) = start_server_after(
		"DEFINE TYPE body AS string SQL TYPE POSTGRESQL 'text';
		 DEFINE FUNCTION fn::kept($row: any) { RETURN true; };
		 DEFINE TABLE article SCHEMAFULL;
		 DEFINE FIELD title ON article TYPE string;
		 DEFINE FIELD text ON article TYPE none | null | body;
		 DEFINE INDEX article_kept ON article COUNT WHERE fn::kept(title);",
	)
	.await;
	let mut stream = connect(addr).await;
	let error = query(&mut stream, "DROP DOMAIN \"body\" CASCADE").await.unwrap_err();
	assert!(error.contains("article_kept") && error.contains("article"), "{error}");
	assert_eq!(
		column(&mut stream, "SELECT column_name FROM information_schema.columns WHERE table_name = 'article' ORDER BY column_name").await,
		["id", "text", "title"],
		"the refused statement dropped no column"
	);
	assert_eq!(
		column(&mut stream, "SELECT typname FROM pg_type WHERE typname = 'body'").await,
		["body"],
		"nor the type"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn cascade_drops_a_vector_index_with_the_domain_column_it_covers() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE EXTENSION IF NOT EXISTS vector",
		"CREATE DOMAIN \"embedding\" AS vector(3)",
		"CREATE TABLE \"doc\" (\"id\" integer NOT NULL, \"title\" text, \"vec\" \"embedding\", \
		 CONSTRAINT \"PK_doc\" PRIMARY KEY (\"id\"))",
		"CREATE INDEX \"IDX_vec\" ON \"doc\" USING hnsw (\"vec\" vector_l2_ops)",
		"CREATE INDEX \"IDX_doc_title\" ON \"doc\" (\"title\")",
	] {
		run(&mut stream, sql).await;
	}
	let define = "CREATE INDEX \"IDX_vec\" ON \"doc\" USING hnsw (\"vec\" vector_l2_ops)";
	assert!(
		query(&mut stream, define).await.is_err(),
		"the vector index is defined, though the views do not list it"
	);
	run(&mut stream, "DROP DOMAIN \"embedding\" CASCADE").await;
	let error = query(&mut stream, "DROP INDEX \"IDX_vec\"").await.unwrap_err();
	assert!(error.contains("does not exist"), "{error}");
	run(&mut stream, "DROP INDEX \"IDX_doc_title\"").await;
	run(&mut stream, "CREATE DOMAIN \"embedding\" AS vector(3)").await;
	run(&mut stream, "ALTER TABLE \"doc\" ADD COLUMN \"vec\" \"embedding\"").await;
	run(&mut stream, define).await;
	shutdown.cancel();
}

/// The tables and views of the public schema, and its materialized views, which the catalog lists
/// apart from them.
const RELATIONS: &str = "SELECT name FROM ( \
	SELECT table_name AS name FROM information_schema.tables WHERE table_schema = 'public' \
	UNION ALL SELECT matviewname FROM pg_matviews WHERE schemaname = 'public') AS r ORDER BY name";

#[tokio::test]
async fn cascade_drops_the_views_that_read_a_dropped_column_and_the_views_over_them() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TYPE \"mood\" AS ENUM ('sad', 'happy')",
		"CREATE TABLE \"person\" (\"id\" integer NOT NULL, \"name\" text, \"feeling\" \"mood\", \
		 CONSTRAINT \"PK_person\" PRIMARY KEY (\"id\"))",
		"INSERT INTO \"person\" (\"id\", \"name\", \"feeling\") VALUES (1, 'ann', 'happy')",
		"CREATE VIEW \"by_feeling\" AS SELECT id, feeling FROM person",
		"CREATE VIEW \"filtered\" AS SELECT id FROM person WHERE feeling = 'happy'",
		"CREATE VIEW \"grouped\" AS SELECT feeling, count(*) AS n FROM person GROUP BY feeling",
		"CREATE VIEW \"counted\" AS SELECT name, count(feeling) AS n FROM person GROUP BY name",
		"CREATE VIEW \"total\" AS SELECT count(feeling) AS n FROM person",
		"CREATE VIEW \"ids\" AS SELECT id FROM by_feeling",
		"CREATE VIEW \"ids_again\" AS SELECT id FROM ids",
		"CREATE MATERIALIZED VIEW \"snapshot\" AS SELECT id, feeling FROM person",
		"CREATE VIEW \"by_name\" AS SELECT id, name FROM person",
		"CREATE VIEW \"names\" AS SELECT id FROM by_name",
		"CREATE TABLE \"unrelated\" (\"id\" integer NOT NULL, \"label\" text, \
		 CONSTRAINT \"PK_unrelated\" PRIMARY KEY (\"id\"))",
		"CREATE VIEW \"everything_else\" AS SELECT * FROM unrelated",
	] {
		run(&mut stream, sql).await;
	}
	let all = [
		"by_feeling",
		"by_name",
		"counted",
		"everything_else",
		"filtered",
		"grouped",
		"ids",
		"ids_again",
		"names",
		"person",
		"snapshot",
		"total",
		"unrelated",
	];
	assert_eq!(column(&mut stream, RELATIONS).await, all);

	let (code, _) = query_coded(&mut stream, "DROP TYPE \"mood\"").await.unwrap_err();
	assert_eq!(code, "2BP01", "DROP TYPE without CASCADE is refused while a column holds it");
	assert_eq!(column(&mut stream, RELATIONS).await, all, "the refused statement changed nothing");

	run(&mut stream, "DROP TYPE \"mood\" CASCADE").await;
	assert_eq!(
		column(&mut stream, RELATIONS).await,
		["by_name", "everything_else", "names", "person", "unrelated"],
		"the views that read the column, and those over them, went; the others stayed"
	);
	assert_eq!(column(&mut stream, "SELECT name FROM by_name").await, ["ann"]);
	assert_eq!(column(&mut stream, "SELECT id FROM names").await, ["1"]);
	let (code, _) = query_coded(&mut stream, "SELECT * FROM ids").await.unwrap_err();
	assert_eq!(code, "42P01", "a dropped view is no relation");
	run(&mut stream, "CREATE TYPE \"mood\" AS ENUM ('fine')").await;
	run(&mut stream, "CREATE VIEW \"ids\" AS SELECT id FROM person").await;
	shutdown.cancel();
}

#[tokio::test]
async fn cascade_drops_the_views_over_a_domain_column_and_over_a_composite_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE DOMAIN \"tag\" AS text",
		"CREATE TYPE \"pair\" AS (\"a\" integer, \"b\" text)",
		"CREATE TABLE \"item\" (\"id\" integer NOT NULL, \"label\" \"tag\", \"at\" \"pair\", \"note\" text, \
		 CONSTRAINT \"PK_item\" PRIMARY KEY (\"id\"))",
		"INSERT INTO \"item\" (\"id\", \"note\") VALUES (1, 'kept')",
		"CREATE VIEW \"labels\" AS SELECT id, label FROM item",
		"CREATE VIEW \"places\" AS SELECT id, \"at\" FROM item",
		"CREATE VIEW \"notes\" AS SELECT id, note FROM item",
	] {
		run(&mut stream, sql).await;
	}
	run(&mut stream, "DROP DOMAIN \"tag\" CASCADE").await;
	assert_eq!(column(&mut stream, RELATIONS).await, ["item", "notes", "places"]);
	run(&mut stream, "DROP TYPE \"pair\" CASCADE").await;
	assert_eq!(column(&mut stream, RELATIONS).await, ["item", "notes"]);
	assert_eq!(column(&mut stream, "SELECT note FROM notes").await, ["kept"]);
	shutdown.cancel();
}

#[tokio::test]
async fn cascade_refuses_a_view_that_takes_the_whole_row_of_a_table_that_loses_a_column() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TYPE \"mood\" AS ENUM ('sad', 'happy')",
		"CREATE TABLE \"person\" (\"id\" integer NOT NULL, \"name\" text, \"feeling\" \"mood\", \
		 CONSTRAINT \"PK_person\" PRIMARY KEY (\"id\"))",
		"CREATE VIEW \"by_feeling\" AS SELECT id, feeling FROM person",
		"CREATE VIEW \"everything\" AS SELECT * FROM person",
	] {
		run(&mut stream, sql).await;
	}
	let (code, message) = query_coded(&mut stream, "DROP TYPE \"mood\" CASCADE").await.unwrap_err();
	assert_eq!(code, "0A000", "{message}");
	assert!(message.contains("everything") && message.contains("person"), "{message}");
	assert_eq!(
		column(&mut stream, RELATIONS).await,
		["by_feeling", "everything", "person"],
		"the refused statement changed nothing, not even the views it could have told"
	);
	assert_eq!(column(&mut stream, COLUMNS).await, ["feeling", "id", "name"]);

	run(&mut stream, "DROP VIEW \"everything\"").await;
	run(&mut stream, "DROP TYPE \"mood\" CASCADE").await;
	assert_eq!(column(&mut stream, RELATIONS).await, ["person"]);
	shutdown.cancel();
}
