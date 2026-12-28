//! MySQL's information schema over the MySQL wire: `SCHEMATA`, `TABLES` and `VIEWS` list the
//! database of the session as MySQL words them, under the upper-case column names MySQL 8 gives,
//! and what `TABLE_SCHEMA` holds is what `SELECT DATABASE()` answers, so a statement built from
//! one runs against the other.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

/// A result set: the name of each column and the text of each cell.
#[derive(Debug, PartialEq)]
struct Rows {
	columns: Vec<String>,
	rows: Vec<Vec<Cell>>,
}

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(surrealdb_core::kvs::QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER;",
		&Session::owner(),
	))
	.await
	.expect("define the root user");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start mywire");
	(addr, shutdown)
}

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("packet header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("packet payload");
	(header[3], payload)
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("packet header");
	stream.write_all(payload).await.expect("packet payload");
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let (_, greeting) = read_packet(&mut stream).await;
	// The salt: 8 bytes after the connection id, 12 more after the fixed fields that follow.
	let version_end = greeting.iter().position(|b| *b == 0).expect("server version");
	let mut at = version_end + 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&greeting[at..at + 8]);
	at += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..].copy_from_slice(&greeting[at..at + 12]);

	let mut response = Vec::new();
	let caps =
		CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_WITH_DB | CLIENT_PLUGIN_AUTH;
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root\0");
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble("root", &salt));
	response.extend_from_slice(b"test/test\0");
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let (seq, reply) = read_packet(&mut stream).await;
	let reply = if reply[0] == 0xfe {
		write_packet(&mut stream, seq.wrapping_add(1), b"root\0").await;
		read_packet(&mut stream).await.1
	} else {
		reply
	};
	assert_eq!(reply[0], 0x00, "handshake refused: {}", String::from_utf8_lossy(&reply));
	stream
}

/// The length-encoded string at `at`, which moves past it.
fn lenenc(buf: &[u8], at: &mut usize) -> Vec<u8> {
	let (len, skip) = match buf[*at] {
		0xfc => ((buf[*at + 1] as usize) | ((buf[*at + 2] as usize) << 8), 3),
		0xfd => (
			(buf[*at + 1] as usize)
				| ((buf[*at + 2] as usize) << 8)
				| ((buf[*at + 3] as usize) << 16),
			4,
		),
		first => (first as usize, 1),
	};
	*at += skip;
	let bytes = buf[*at..*at + len].to_vec();
	*at += len;
	bytes
}

/// Run `sql` as a text query and return its one result set, or the error's text.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Rows, String> {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => return Err(String::from_utf8_lossy(&first[9..]).into_owned()),
		0x00 => {
			return Ok(Rows {
				columns: Vec::new(),
				rows: Vec::new(),
			});
		}
		_ => {}
	}
	let mut columns = Vec::new();
	for _ in 0..first[0] {
		let (_, definition) = read_packet(stream).await;
		let mut at = 0;
		for _ in 0..4 {
			lenenc(&definition, &mut at);
		}
		columns.push(String::from_utf8_lossy(&lenenc(&definition, &mut at)).into_owned());
	}
	let (_, eof) = read_packet(stream).await;
	assert_eq!(eof[0], 0xfe, "columns end with EOF");
	let mut rows = Vec::new();
	loop {
		let (_, packet) = read_packet(stream).await;
		if packet[0] == 0xfe && packet.len() < 9 {
			break;
		}
		let mut at = 0;
		let mut row = Vec::new();
		while at < packet.len() {
			if packet[at] == 0xfb {
				row.push(None);
				at += 1;
			} else {
				row.push(Some(String::from_utf8_lossy(&lenenc(&packet, &mut at)).into_owned()));
			}
		}
		rows.push(row);
	}
	Ok(Rows {
		columns,
		rows,
	})
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

fn names(rows: &Rows) -> Vec<&str> {
	rows.columns.iter().map(String::as_str).collect()
}

fn column(rows: &Rows, index: usize) -> Vec<Option<&str>> {
	rows.rows.iter().map(|row| row[index].as_deref()).collect()
}

async fn seed(stream: &mut TcpStream) {
	for sql in [
		"CREATE TABLE shop_author (id INT PRIMARY KEY, name VARCHAR(20))",
		"CREATE TABLE shop_post (id INT PRIMARY KEY, title VARCHAR(20))",
	] {
		run(stream, sql).await;
	}
}

#[tokio::test]
async fn the_columns_are_named_in_upper_case_whatever_the_statement_writes() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(
		&mut stream,
		"SELECT table_name, Table_Type, `TABLE_COMMENT` FROM information_schema.tables \
		 WHERE table_schema = DATABASE() ORDER BY table_name",
	)
	.await
	.expect("tables");
	assert_eq!(names(&rows), ["TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT"]);
	assert_eq!(column(&rows, 0), [Some("shop_author"), Some("shop_post")]);
	assert_eq!(column(&rows, 1), [Some("BASE TABLE"), Some("BASE TABLE")]);

	let rows = query(&mut stream, "SELECT t.table_name FROM INFORMATION_SCHEMA.TABLES t LIMIT 1")
		.await
		.expect("qualified column");
	assert_eq!(names(&rows), ["TABLE_NAME"]);

	let rows =
		query(&mut stream, "SELECT * FROM information_schema.schemata WHERE schema_name = 'test'")
			.await
			.expect("wildcard");
	assert_eq!(
		names(&rows),
		[
			"CATALOG_NAME",
			"SCHEMA_NAME",
			"DEFAULT_CHARACTER_SET_NAME",
			"DEFAULT_COLLATION_NAME",
			"SQL_PATH",
			"DEFAULT_ENCRYPTION"
		]
	);
	assert_eq!(
		rows.rows,
		vec![vec![
			Some("def".to_string()),
			Some("test".to_string()),
			Some("utf8mb4".to_string()),
			Some("utf8mb4_0900_ai_ci".to_string()),
			None,
			Some("NO".to_string()),
		]]
	);

	// An alias keeps its own name, in lower case rather than upper, and an expression is named by
	// its text.
	let rows = query(
		&mut stream,
		"SELECT table_name AS name2, CONCAT(table_schema, '.', table_name) FROM information_schema.tables \
		 ORDER BY table_name LIMIT 1",
	)
	.await
	.expect("alias and expression");
	assert_eq!(names(&rows), ["name2", "CONCAT(table_schema, '.', table_name)"]);
	assert_eq!(column(&rows, 1), [Some("test.shop_author")]);
	shutdown.cancel();
}

#[tokio::test]
async fn table_schema_is_the_database_the_session_selected() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let database = query(&mut stream, "SELECT DATABASE()").await.expect("database");
	let database = database.rows[0][0].clone().expect("a database is selected");
	assert_eq!(database, "test");

	let rows = query(
		&mut stream,
		"SELECT table_schema, table_name FROM information_schema.tables ORDER BY table_name",
	)
	.await
	.expect("every table");
	assert_eq!(column(&rows, 0), [Some(database.as_str()), Some(database.as_str())]);

	// A statement that other databases are asked about finds none of their tables.
	let rows = query(
		&mut stream,
		"SELECT table_name FROM information_schema.tables WHERE table_schema = 'another'",
	)
	.await
	.expect("another database");
	assert!(rows.rows.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn the_statements_built_from_the_tables_drop_them() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	// The statement an ORM runs to empty a database: it builds a DROP per table from the rows.
	let rows = query(
		&mut stream,
		"SELECT concat('DROP TABLE IF EXISTS `', table_schema, '`.`', table_name, '`') AS `query` \
		 FROM `INFORMATION_SCHEMA`.`TABLES` WHERE `TABLE_SCHEMA` = 'test'",
	)
	.await
	.expect("drops");
	assert_eq!(names(&rows), ["query"]);
	assert_eq!(rows.rows.len(), 2);
	for row in &rows.rows {
		let drop = row[0].as_deref().expect("a statement");
		run(&mut stream, drop).await;
	}
	let rows = query(
		&mut stream,
		"SELECT table_name FROM information_schema.tables WHERE table_schema = 'test'",
	)
	.await
	.expect("what is left");
	assert!(rows.rows.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn the_schemata_hold_the_information_schema_and_the_database() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	let rows = query(
		&mut stream,
		"SELECT schema_name, default_character_set_name FROM information_schema.schemata \
		 ORDER BY schema_name",
	)
	.await
	.expect("schemata");
	assert_eq!(names(&rows), ["SCHEMA_NAME", "DEFAULT_CHARACTER_SET_NAME"]);
	assert_eq!(column(&rows, 0), [Some("information_schema"), Some("test")]);
	assert_eq!(column(&rows, 1), [Some("utf8mb3"), Some("utf8mb4")]);

	// A schema that is not there is not found, which is how a client tells a database is missing.
	let rows = query(
		&mut stream,
		"SELECT * FROM `INFORMATION_SCHEMA`.`SCHEMATA` WHERE `SCHEMA_NAME` = 'orm/upstream'",
	)
	.await
	.expect("a schema that is not there");
	assert!(rows.rows.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_column_the_relation_does_not_have_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	let error = query(&mut stream, "SELECT nope FROM information_schema.tables")
		.await
		.expect_err("an unknown column");
	assert!(error.contains("nope"), "{error}");
	shutdown.cancel();
}

/// The names MySQL 8.4 gives the columns of each statement, read from the result sets it sent
/// for them, in the letter case it sent them.
async fn assert_named(stream: &mut TcpStream, cases: &[(&str, &[&str])]) {
	for (sql, expected) in cases {
		let rows = query(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
		assert_eq!(names(&rows), *expected, "{sql}");
	}
}

#[tokio::test]
async fn an_alias_beside_a_wildcard_is_not_named_as_a_column_of_the_information_schema() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	let schemata = [
		"CATALOG_NAME",
		"SCHEMA_NAME",
		"DEFAULT_CHARACTER_SET_NAME",
		"DEFAULT_COLLATION_NAME",
		"SQL_PATH",
		"DEFAULT_ENCRYPTION",
	];
	let with = |before: &[&'static str], after: &[&'static str]| -> Vec<&'static str> {
		before.iter().chain(&schemata).chain(after).copied().collect()
	};

	// An alias is the name of its column, though an information schema column of that name is
	// listed in upper case beside it.
	let cases: Vec<(&str, Vec<&str>)> = vec![
		(
			"SELECT *, 1 AS schema_name FROM information_schema.schemata LIMIT 1",
			with(&[], &["schema_name"]),
		),
		(
			"SELECT 1 AS catalog_name, s.* FROM information_schema.schemata s LIMIT 1",
			with(&["catalog_name"], &[]),
		),
		(
			"SELECT *, schema_name AS schema_name FROM information_schema.schemata LIMIT 1",
			with(&[], &["schema_name"]),
		),
		(
			"SELECT s.*, 2 AS sql_path, s.sql_path FROM information_schema.schemata s LIMIT 1",
			with(&[], &["sql_path", "SQL_PATH"]),
		),
		// A column that has no alias is named by the column it reads, beside a wildcard too.
		(
			"SELECT *, schema_name FROM information_schema.schemata LIMIT 1",
			with(&[], &["SCHEMA_NAME"]),
		),
		(
			"SELECT s.*, c.*, 1 AS schema_name FROM information_schema.schemata s, information_schema.check_constraints c LIMIT 1",
			with(
				&[],
				&[
					"CONSTRAINT_CATALOG",
					"CONSTRAINT_SCHEMA",
					"CONSTRAINT_NAME",
					"CHECK_CLAUSE",
					"schema_name",
				],
			),
		),
		(
			"SELECT c.*, s.schema_name, 3 AS constraint_name FROM information_schema.schemata s, information_schema.check_constraints c LIMIT 1",
			vec![
				"CONSTRAINT_CATALOG",
				"CONSTRAINT_SCHEMA",
				"CONSTRAINT_NAME",
				"CHECK_CLAUSE",
				"SCHEMA_NAME",
				"constraint_name",
			],
		),
	];
	for (sql, expected) in &cases {
		let rows = query(&mut stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
		assert_eq!(names(&rows), *expected, "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_derived_table_passes_on_the_names_its_query_gave_its_columns() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	assert_named(
		&mut stream,
		&[
			// The column of an alias, or of an expression, has no name of the information schema.
			(
				"SELECT d.schema_name FROM (SELECT 1 AS schema_name FROM information_schema.schemata) d LIMIT 1",
				&["schema_name"],
			),
			(
				"SELECT schema_name FROM (SELECT 1 AS schema_name FROM information_schema.schemata) d LIMIT 1",
				&["schema_name"],
			),
			(
				"SELECT * FROM (SELECT 1 AS schema_name, schema_name AS sn, sql_path FROM information_schema.schemata) d LIMIT 1",
				&["schema_name", "sn", "SQL_PATH"],
			),
			(
				"SELECT d.SN FROM (SELECT schema_name AS sn FROM information_schema.schemata) d LIMIT 1",
				&["sn"],
			),
			(
				"SELECT d.`1 + 1`, d.x FROM (SELECT 1 + 1, schema_name AS x FROM information_schema.schemata) d LIMIT 1",
				&["1 + 1", "x"],
			),
			// A column the query read is the column of the information schema, in upper case.
			(
				"SELECT d.schema_name FROM (SELECT schema_name FROM information_schema.schemata) d LIMIT 1",
				&["SCHEMA_NAME"],
			),
			(
				"SELECT d.schema_name, d.sql_path FROM (SELECT * FROM information_schema.schemata) d LIMIT 1",
				&["SCHEMA_NAME", "SQL_PATH"],
			),
			(
				"SELECT * FROM (SELECT schema_name FROM information_schema.schemata) d LIMIT 1",
				&["SCHEMA_NAME"],
			),
			// Each level of nesting passes on what the level below named.
			(
				"SELECT e.schema_name FROM (SELECT d.schema_name FROM (SELECT 1 AS schema_name FROM information_schema.schemata) d) e LIMIT 1",
				&["schema_name"],
			),
			(
				"SELECT e.schema_name FROM (SELECT d.schema_name FROM (SELECT schema_name FROM information_schema.schemata) d) e LIMIT 1",
				&["SCHEMA_NAME"],
			),
			// A join names each column by its own source.
			(
				"SELECT d.schema_name, s.schema_name FROM (SELECT 1 AS schema_name FROM information_schema.schemata) d, information_schema.schemata s LIMIT 1",
				&["schema_name", "SCHEMA_NAME"],
			),
			(
				"SELECT d.*, c.* FROM (SELECT 1 AS constraint_name FROM information_schema.check_constraints) d, information_schema.check_constraints c LIMIT 1",
				&[
					"constraint_name",
					"CONSTRAINT_CATALOG",
					"CONSTRAINT_SCHEMA",
					"CONSTRAINT_NAME",
					"CHECK_CLAUSE",
				],
			),
		],
	)
	.await;
	shutdown.cancel();
}

#[tokio::test]
async fn a_wildcard_over_any_relation_of_the_information_schema_names_every_column_in_upper_case() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for relation in [
		"schemata",
		"tables",
		"views",
		"columns",
		"statistics",
		"key_column_usage",
		"referential_constraints",
		"table_constraints",
		"check_constraints",
	] {
		for sql in [
			format!("SELECT * FROM information_schema.{relation} LIMIT 1"),
			format!("SELECT r.* FROM information_schema.{relation} r LIMIT 1"),
			format!("SELECT * FROM (SELECT * FROM information_schema.{relation}) d LIMIT 1"),
		] {
			let rows =
				query(&mut stream, &sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
			let listed = names(&rows);
			assert!(!listed.is_empty(), "{sql}");
			for name in listed {
				assert_eq!(name, name.to_ascii_uppercase(), "{sql}");
				assert_ne!(name, "*", "{sql}");
			}
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_information_schema_column_beside_an_ordinary_table_is_named_as_the_catalog_names_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE lj_a (id INT PRIMARY KEY, v INT)").await;
	run(&mut stream, "CREATE TABLE lj_b (table_name INT, w INT)").await;
	assert_named(
		&mut stream,
		&[
			// A name only the catalog relation has is the column of the catalog relation,
			// however the relations are joined.
			(
				"SELECT table_name FROM information_schema.tables JOIN lj_a ON 1 = 1 LIMIT 1",
				&["TABLE_NAME"],
			),
			("SELECT table_name FROM information_schema.tables, lj_a LIMIT 1", &["TABLE_NAME"]),
			(
				"SELECT id, table_name FROM information_schema.tables JOIN lj_a ON 1 = 1 LIMIT 1",
				&["id", "TABLE_NAME"],
			),
			(
				"SELECT v, TABLE_name, lj_a.v FROM information_schema.tables JOIN lj_a ON 1 = 1 LIMIT 1",
				&["v", "TABLE_NAME", "v"],
			),
			(
				"SELECT constraint_name, x.id FROM information_schema.check_constraints JOIN lj_a x ON 1 = 1 LIMIT 1",
				&["CONSTRAINT_NAME", "id"],
			),
			(
				"SELECT constraint_name FROM information_schema.check_constraints LEFT JOIN lj_a ON lj_a.id = 1 LIMIT 1",
				&["CONSTRAINT_NAME"],
			),
			(
				"SELECT schema_name, constraint_name FROM information_schema.schemata s, information_schema.check_constraints c, lj_a LIMIT 1",
				&["SCHEMA_NAME", "CONSTRAINT_NAME"],
			),
			// A join that names the column with USING reads it from the catalog relation too.
			(
				"SELECT table_name FROM information_schema.tables JOIN lj_b USING (table_name) LIMIT 1",
				&["TABLE_NAME"],
			),
			// The column of the ordinary table keeps its own name, qualified or not.
			(
				"SELECT lj_b.table_name FROM information_schema.tables JOIN lj_b ON 1 = 1 LIMIT 1",
				&["table_name"],
			),
			(
				"SELECT i.table_name, lj_b.table_name FROM information_schema.tables i JOIN lj_b ON 1 = 1 LIMIT 1",
				&["TABLE_NAME", "table_name"],
			),
			// A derived table beside an ordinary table passes its names on all the same.
			(
				"SELECT constraint_name FROM (SELECT constraint_name FROM information_schema.check_constraints) d JOIN lj_a ON 1 = 1 LIMIT 1",
				&["CONSTRAINT_NAME"],
			),
			(
				"SELECT constraint_name, id FROM information_schema.check_constraints JOIN (SELECT id FROM lj_a) d ON 1 = 1 LIMIT 1",
				&["CONSTRAINT_NAME", "id"],
			),
		],
	)
	.await;

	// A name that both sides have is ambiguous, which MySQL refuses with 1052 (23000); the
	// column is not named for either.
	let error = query(
		&mut stream,
		"SELECT table_name FROM information_schema.tables JOIN lj_b ON 1 = 1 LIMIT 1",
	)
	.await
	.expect_err("an ambiguous column");
	assert!(error.contains("ambiguous"), "{error}");

	// A wildcard that cannot be listed leaves its placeholder, and the column beside it is named.
	let rows = query(
		&mut stream,
		"SELECT *, constraint_name FROM information_schema.check_constraints JOIN lj_a ON 1 = 1 LIMIT 1",
	)
	.await
	.expect("wildcard beside a column");
	assert_eq!(names(&rows).last().copied(), Some("CONSTRAINT_NAME"));
	shutdown.cancel();
}

#[tokio::test]
async fn a_common_table_expression_passes_on_the_names_its_query_gave_its_columns() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE cte_a (id INT PRIMARY KEY, v INT)").await;
	let constraints =
		["CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "CHECK_CLAUSE"];
	let with = |after: &[&'static str]| -> Vec<&'static str> {
		constraints.iter().chain(after).copied().collect()
	};
	let cases: Vec<(&str, Vec<&str>)> = vec![
		// A column the query read from the information schema is named in upper case.
		(
			"WITH c AS (SELECT * FROM information_schema.check_constraints) SELECT * FROM c",
			with(&[]),
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints) SELECT * FROM c",
			vec!["CONSTRAINT_NAME"],
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints) SELECT constraint_name FROM c",
			vec!["CONSTRAINT_NAME"],
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints) SELECT c.CONSTRAINT_name FROM c",
			vec!["CONSTRAINT_NAME"],
		),
		// An alias keeps the name it was written as.
		(
			"WITH c AS (SELECT constraint_name AS Cn FROM information_schema.check_constraints) SELECT * FROM c",
			vec!["Cn"],
		),
		(
			"WITH c AS (SELECT constraint_name AS Cn FROM information_schema.check_constraints) SELECT cn FROM c",
			vec!["Cn"],
		),
		// So does a list of column names.
		(
			"WITH c (a, B) AS (SELECT constraint_name, check_clause FROM information_schema.check_constraints) SELECT * FROM c",
			vec!["a", "B"],
		),
		(
			"WITH c (a, B) AS (SELECT constraint_name, check_clause FROM information_schema.check_constraints) SELECT A, b FROM c",
			vec!["a", "B"],
		),
		// Each common table expression passes on what the one it reads named.
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints), e AS (SELECT constraint_name AS Z FROM c) SELECT * FROM e",
			vec!["Z"],
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints), e AS (SELECT constraint_name FROM c) SELECT * FROM e",
			vec!["CONSTRAINT_NAME"],
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints) SELECT x.constraint_name, y.constraint_name FROM c x JOIN c y ON 1 = 1",
			vec!["CONSTRAINT_NAME", "CONSTRAINT_NAME"],
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints) SELECT constraint_name FROM c JOIN cte_a ON 1 = 1",
			vec!["CONSTRAINT_NAME"],
		),
		// A wildcard names the columns of the expression, and an alias beside it keeps its name.
		(
			"WITH c AS (SELECT * FROM information_schema.check_constraints) SELECT *, 1 AS Foo FROM c",
			with(&["Foo"]),
		),
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints) SELECT *, constraint_name FROM c",
			vec!["CONSTRAINT_NAME", "CONSTRAINT_NAME"],
		),
		// The columns of a set operation are those of its first query.
		(
			"WITH c AS (SELECT constraint_name FROM information_schema.check_constraints UNION SELECT schema_name FROM information_schema.schemata) SELECT * FROM c",
			vec!["CONSTRAINT_NAME"],
		),
		// A name with a schema is not the name of an expression.
		(
			"WITH check_constraints AS (SELECT 1 AS Shadow) SELECT * FROM information_schema.check_constraints",
			with(&[]),
		),
	];
	for (sql, expected) in &cases {
		let rows = query(&mut stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
		assert_eq!(names(&rows), *expected, "{sql}");
	}
	shutdown.cancel();
}
