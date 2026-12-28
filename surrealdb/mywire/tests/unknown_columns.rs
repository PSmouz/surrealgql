//! A column that the table a MySQL statement reads does not have is refused as MySQL 8.4 refuses
//! it: error 1054 (`ER_BAD_FIELD_ERROR`, SQLSTATE `42S22`), `Unknown column '<name>' in
//! '<clause>'`, with the column as the statement wrote it and the clause that names it. A table
//! created through SQL declares every column it has, so this holds whether the table was created
//! by an earlier request or earlier in the same one; a table that does not declare its columns (a
//! SurrealQL `SCHEMALESS` table) may hold any, and reads a column it lacks as NULL.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest, QuerySource};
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

/// What the server answered to one statement.
#[derive(Debug, PartialEq)]
enum Reply {
	Ok {
		warnings: u16,
	},
	Err {
		code: u16,
		state: String,
		message: String,
	},
	Rows(Rows),
}

async fn start_server() -> (std::net::SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;",
		&Session::owner(),
	))
	.await
	.expect("define the root user and the database");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		Arc::clone(&ds),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start mywire");
	(addr, ds, shutdown)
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

/// A connection that has selected the database `test`, as a driver given one does.
async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	connect_to(addr, Some("test/test")).await
}

async fn connect_to(addr: std::net::SocketAddr, database: Option<&str>) -> TcpStream {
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
	let mut caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
	if database.is_some() {
		caps |= CLIENT_CONNECT_WITH_DB;
	}
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(b"root\0");
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble("root", &salt));
	if let Some(database) = database {
		response.extend_from_slice(database.as_bytes());
		response.push(0);
	}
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

/// Run `sql` as a text query and read the whole answer.
async fn send(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	read_reply(stream, sql).await
}

async fn read_reply(stream: &mut TcpStream, sql: &str) -> Reply {
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => {
			return Reply::Err {
				code: u16::from_le_bytes([first[1], first[2]]),
				state: String::from_utf8_lossy(&first[4..9]).into_owned(),
				message: String::from_utf8_lossy(&first[9..]).into_owned(),
			};
		}
		0x00 => {
			// The affected rows and the last insert id are one byte each while they are small.
			assert!(first[1] < 0xfb && first[2] < 0xfb, "{sql}: an unexpected OK packet");
			return Reply::Ok {
				warnings: u16::from_le_bytes([first[5], first[6]]),
			};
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
	Reply::Rows(Rows {
		columns,
		rows,
	})
}

/// Prepares `sql` and executes it with no parameters over the binary protocol: the reply is the
/// refusal of either step, or the answer to the execution.
async fn send_prepared(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut prepare = vec![COM_STMT_PREPARE];
	prepare.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &prepare).await;
	let (_, answer) = read_packet(stream).await;
	if answer[0] == 0xff {
		return Reply::Err {
			code: u16::from_le_bytes([answer[1], answer[2]]),
			state: String::from_utf8_lossy(&answer[4..9]).into_owned(),
			message: String::from_utf8_lossy(&answer[9..]).into_owned(),
		};
	}
	assert_eq!(answer[0], 0x00, "{sql}: a prepared statement was expected");
	let columns = u16::from_le_bytes([answer[5], answer[6]]);
	let params = u16::from_le_bytes([answer[7], answer[8]]);
	assert_eq!(params, 0, "{sql}: no parameter was expected");
	// The column definitions, then an EOF.
	if columns > 0 {
		for _ in 0..=columns {
			read_packet(stream).await;
		}
	}
	let mut execute = vec![COM_STMT_EXECUTE];
	execute.extend_from_slice(&answer[1..5]);
	execute.push(CURSOR_TYPE_NO_CURSOR);
	execute.extend_from_slice(&1u32.to_le_bytes());
	write_packet(stream, 0, &execute).await;
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => Reply::Err {
			code: u16::from_le_bytes([first[1], first[2]]),
			state: String::from_utf8_lossy(&first[4..9]).into_owned(),
			message: String::from_utf8_lossy(&first[9..]).into_owned(),
		},
		0x00 => Reply::Ok {
			warnings: u16::from_le_bytes([first[5], first[6]]),
		},
		count => {
			// The column definitions and their EOF, then binary rows up to the closing EOF.
			for _ in 0..=count {
				read_packet(stream).await;
			}
			loop {
				let (_, packet) = read_packet(stream).await;
				if packet[0] == 0xfe && packet.len() < 9 {
					break;
				}
			}
			Reply::Rows(Rows {
				columns: Vec::new(),
				rows: Vec::new(),
			})
		}
	}
}

fn unknown(column: &str, clause: &str) -> Reply {
	Reply::Err {
		code: 1054,
		state: "42S22".to_owned(),
		message: format!("Unknown column '{column}' in '{clause}'"),
	}
}

/// Each statement that names a column `t` lacks, with the column as it is reported and the clause
/// it is reported in.
const REFUSED: &[(&str, &str, &str)] = &[
	("SELECT b FROM t", "b", "field list"),
	("SELECT a, b FROM t", "b", "field list"),
	("SELECT t.b FROM t", "t.b", "field list"),
	("SELECT x.b FROM t AS x", "x.b", "field list"),
	("SELECT test.t.b FROM t", "test.t.b", "field list"),
	("SELECT b + 1 AS c FROM t", "b", "field list"),
	("SELECT COUNT(b) FROM t", "b", "field list"),
	("SELECT a FROM t WHERE b = 1", "b", "where clause"),
	("SELECT a FROM t WHERE t.b = 1", "t.b", "where clause"),
	("SELECT a FROM t WHERE a = 1 AND b IS NULL", "b", "where clause"),
	("SELECT a FROM t ORDER BY b", "b", "order clause"),
	("SELECT a FROM t ORDER BY t.b DESC", "t.b", "order clause"),
	("SELECT a FROM t ORDER BY 9", "9", "order clause"),
	("SELECT a FROM t GROUP BY b", "b", "group statement"),
	("SELECT a FROM t GROUP BY 9", "9", "group statement"),
	("SELECT a FROM t GROUP BY a HAVING b > 1", "b", "having clause"),
	("SELECT t.a FROM t JOIN t AS u ON t.a = u.b", "u.b", "on clause"),
	// The clause of the query that names the column, not of the query around it.
	("SELECT a FROM t WHERE a IN (SELECT b FROM t)", "b", "field list"),
	("SELECT (SELECT a FROM t WHERE b = 1) AS x", "b", "where clause"),
	("SELECT a FROM t WHERE b = 1 FOR UPDATE", "b", "where clause"),
	("UPDATE t SET a = 2 WHERE b = 1", "b", "where clause"),
	("UPDATE t SET a = b", "b", "field list"),
	("UPDATE t SET b = 1", "b", "field list"),
	("UPDATE t SET a = 1, b = 2 WHERE a = 1", "b", "field list"),
	("INSERT INTO t (b) VALUES (1)", "b", "field list"),
	("INSERT INTO t (a, b) VALUES (1, 2)", "b", "field list"),
	("UPDATE t SET a = 2 WHERE b = 1 ORDER BY a LIMIT 1", "b", "where clause"),
	("DELETE FROM t WHERE b = 1", "b", "where clause"),
	("DELETE FROM t WHERE t.b = 1", "t.b", "where clause"),
	("DELETE FROM t WHERE b = 1 ORDER BY a LIMIT 1", "b", "where clause"),
];

#[tokio::test]
async fn a_column_the_table_lacks_is_refused_with_er_bad_field_error() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	assert_eq!(
		send(&mut stream, "CREATE TABLE t (a INT)").await,
		Reply::Ok {
			warnings: 0
		}
	);
	assert!(matches!(send(&mut stream, "INSERT INTO t (a) VALUES (1)").await, Reply::Ok { .. }));

	for (sql, column, clause) in REFUSED {
		assert_eq!(send(&mut stream, sql).await, unknown(column, clause), "{sql}");
		assert_eq!(
			send_prepared(&mut stream, sql).await,
			unknown(column, clause),
			"prepared {sql}"
		);
	}
	// The refused writes changed nothing, and the columns the table has are read and written.
	assert_eq!(
		send(&mut stream, "SELECT a FROM t").await,
		Reply::Rows(Rows {
			columns: vec!["a".to_owned()],
			rows: vec![vec![Some("1".to_owned())]],
		})
	);
	for sql in [
		"SELECT a FROM t WHERE a = 1 ORDER BY a",
		"SELECT t.a, x.a FROM t, t AS x WHERE t.a = x.a",
		"SELECT A FROM t GROUP BY a HAVING a > 0",
		"SELECT a AS b FROM t ORDER BY b",
		"UPDATE t SET a = a + 1 WHERE a = 1",
		"UPDATE t SET a = DEFAULT WHERE a = 5",
		"DELETE FROM t WHERE a = 5",
	] {
		let reply = send(&mut stream, sql).await;
		assert!(matches!(reply, Reply::Ok { .. } | Reply::Rows(_)), "{sql}: {reply:?}");
	}

	shutdown.cancel();
}

/// A statement that follows the `CREATE TABLE` of its table in the same request is refused a
/// column the table lacks, through either SQL front end, each in its own words.
#[tokio::test]
async fn a_column_a_table_created_in_the_same_request_lacks_is_refused() {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;",
		&Session::owner(),
	))
	.await
	.expect("define the database");
	let session = Session::owner().with_ns("test").with_db("test");

	for (sql, expected) in [
		("CREATE TABLE m1 (a INT); SELECT b FROM m1", "Unknown column 'b' in 'field list'"),
		(
			"CREATE TABLE m2 (a INT); INSERT INTO m2 (a) VALUES (1); SELECT a FROM m2 WHERE b = 1",
			"Unknown column 'b' in 'where clause'",
		),
		(
			"CREATE TABLE m3 (a INT); ALTER TABLE m3 ADD COLUMN c INT; SELECT a FROM m3 ORDER BY b",
			"Unknown column 'b' in 'order clause'",
		),
	] {
		let err = ds
			.run(QueryRequest::new(QuerySource::mysql(sql), &session))
			.await
			.expect_err(sql)
			.to_string();
		assert!(err.ends_with(expected), "{sql}: {err}");
	}
	// A column a staged statement adds is one the table has.
	ds.run(QueryRequest::new(
		QuerySource::mysql(
			"CREATE TABLE m4 (a INT); ALTER TABLE m4 ADD COLUMN c INT; SELECT a, c FROM m4",
		),
		&session,
	))
	.await
	.expect("a column added in the request");

	for sql in [
		"CREATE TABLE p1 (a INT); SELECT b FROM p1",
		"CREATE TABLE p2 (a INT); SELECT a FROM p2 WHERE b = 1",
	] {
		let err = ds
			.run(QueryRequest::new(QuerySource::pgsql(sql), &session))
			.await
			.expect_err(sql)
			.to_string();
		assert!(err.ends_with("column \"b\" does not exist"), "{sql}: {err}");
	}
}

/// A table that does not declare its columns may hold any column, so a column none of its rows
/// has reads as NULL.
#[tokio::test]
async fn a_table_that_declares_no_columns_reads_a_missing_column_as_null() {
	let (addr, ds, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	ds.run(QueryRequest::new(
		"DEFINE TABLE open SCHEMALESS; CREATE open:1 SET a = 1;",
		&Session::owner().with_ns("test").with_db("test"),
	))
	.await
	.expect("define the schemaless table");

	for sql in ["SELECT b FROM open", "SELECT a, b FROM open WHERE b IS NULL ORDER BY b"] {
		let reply = send(&mut stream, sql).await;
		let Reply::Rows(rows) = reply else {
			panic!("{sql}: {reply:?}");
		};
		assert_eq!(rows.rows.len(), 1, "{sql}");
		assert_eq!(rows.rows[0].last(), Some(&None), "{sql}");
	}
	let reply = send(&mut stream, "UPDATE open SET a = 2 WHERE b IS NULL").await;
	assert!(matches!(reply, Reply::Ok { .. }), "{reply:?}");

	shutdown.cancel();
}

/// A table created in the request is described with every column the request leaves it, whatever
/// the column's type or the statements that change it, so a statement that follows reads each one.
#[tokio::test]
async fn every_column_a_request_declares_is_read_after_it() {
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;",
		&Session::owner(),
	))
	.await
	.expect("define the database");
	let session = Session::owner().with_ns("test").with_db("test");
	let run = async |source: QuerySource<'_>, sql: &str| {
		let results = ds
			.run(QueryRequest::new(source, &session))
			.await
			.unwrap_or_else(|err| panic!("{sql}: {err}"));
		for result in results {
			result.result.unwrap_or_else(|err| panic!("{sql}: {err}"));
		}
	};
	run(QuerySource::mysql("CREATE TABLE base (id INT PRIMARY KEY, a INT, j JSON)"), "base").await;
	run(QuerySource::pgsql("CREATE TABLE pbase (id INT PRIMARY KEY, a INT)"), "pbase").await;

	for sql in [
		"CREATE TABLE g1 (a INT, b INT AS (a + 1)); SELECT a, b FROM g1",
		"CREATE TABLE g2 (a INT, b INT GENERATED ALWAYS AS (a + 1) STORED); SELECT a, b FROM g2",
		"CREATE TABLE j1 (a INT, j JSON, e ENUM('x','y'), s SET('p','q')); SELECT a, j, e, s FROM j1",
		"CREATE TABLE k1 (pk INT PRIMARY KEY AUTO_INCREMENT, a INT); SELECT pk, a FROM k1",
		"CREATE TABLE k2 (pk BIGINT NOT NULL, a INT, PRIMARY KEY (pk)); SELECT pk, a FROM k2",
		"CREATE TABLE k3 (a INT, b VARCHAR(10), PRIMARY KEY (a, b)); SELECT a, b FROM k3",
		"CREATE TABLE c1 (a INT); ALTER TABLE c1 CHANGE a c INT; SELECT c FROM c1",
		"CREATE TABLE c2 (a INT); ALTER TABLE c2 RENAME COLUMN a TO c; SELECT c FROM c2",
		"CREATE TABLE c3 (a INT); ALTER TABLE c3 MODIFY a BIGINT; SELECT a FROM c3",
		"CREATE TABLE c5 (a INT, b INT); ALTER TABLE c5 DROP COLUMN b; SELECT a FROM c5",
		"CREATE TABLE s1 AS SELECT id, a FROM base; SELECT id, a FROM s1",
		"CREATE TABLE l1 LIKE base; SELECT id, a, j FROM l1",
		"CREATE TEMPORARY TABLE tt (a INT); SELECT a FROM tt",
		"CREATE TABLE d1 (a INT DEFAULT 5, b TIMESTAMP DEFAULT CURRENT_TIMESTAMP \
		 ON UPDATE CURRENT_TIMESTAMP); SELECT a, b FROM d1",
		"CREATE TABLE f1 (id INT PRIMARY KEY, base_id INT, FOREIGN KEY (base_id) REFERENCES base (id)); \
		 SELECT id, base_id FROM f1",
		"CREATE TABLE x1 (a INT, t TEXT, FULLTEXT (t)); SELECT a, t FROM x1",
		"CREATE TABLE r1 (a INT); RENAME TABLE r1 TO r2; SELECT a FROM r2",
		"CREATE TABLE r3 (a INT); ALTER TABLE r3 RENAME TO r4; SELECT a FROM r4",
		"CREATE TABLE b1 (a INT, b1 BOOLEAN, d DECIMAL(10,2), dt DATETIME, bl BLOB, u CHAR(36)); \
		 SELECT a, b1, d, dt, bl, u FROM b1",
		"CREATE TABLE ins1 (a INT, b INT); INSERT INTO ins1 (a, b) VALUES (1, 2); SELECT * FROM ins1",
		"CREATE TABLE up1 (a INT); UPDATE up1 SET a = 1 WHERE a = 2",
		"CREATE TABLE cc (a INT, CHECK (a > 0)); SELECT a FROM cc",
		"CREATE TABLE ix (a INT, b INT, INDEX (a), UNIQUE KEY (b)); SELECT a, b FROM ix",
		"CREATE TABLE IF NOT EXISTS base (zz INT); SELECT id, a, j FROM base",
		"CREATE TABLE ad (a INT); ALTER TABLE ad ADD COLUMN b INT, ADD COLUMN c INT; SELECT a, b, c FROM ad",
		"CREATE TABLE ad2 (a INT); ALTER TABLE ad2 ADD COLUMN b INT GENERATED ALWAYS AS (a * 2); \
		 SELECT a, b FROM ad2",
	] {
		run(QuerySource::mysql(sql), sql).await;
	}
	for sql in [
		"CREATE TABLE pg1 (a INT, b INT GENERATED ALWAYS AS (a + 1) STORED); SELECT a, b FROM pg1",
		"CREATE TABLE pg2 (id INT GENERATED ALWAYS AS IDENTITY, a INT); SELECT id, a FROM pg2",
		"CREATE TABLE pg3 (id SERIAL PRIMARY KEY, a INT); SELECT id, a FROM pg3",
		"CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TABLE pg4 (a INT, m mood); SELECT a, m FROM pg4",
		"CREATE TABLE pg5 (a INT); ALTER TABLE pg5 RENAME COLUMN a TO c; SELECT c FROM pg5",
		"CREATE TABLE pg6 AS SELECT id, a FROM pbase; SELECT id, a FROM pg6",
		"CREATE TABLE pg7 (LIKE pbase); SELECT id, a FROM pg7",
		"CREATE TABLE pg8 (a INT, j JSONB, arr INT[], t TEXT); SELECT a, j, arr, t FROM pg8",
		"CREATE TABLE pg9 (a INT); ALTER TABLE pg9 ADD COLUMN b INT; SELECT a, b FROM pg9",
		"CREATE TABLE pg10 (a INT); ALTER TABLE pg10 RENAME TO pg11; SELECT a FROM pg11",
		"CREATE TEMPORARY TABLE pgt (a INT); SELECT a FROM pgt",
		"CREATE TABLE pg12 (a INT, b INT); ALTER TABLE pg12 DROP COLUMN b; SELECT a FROM pg12",
		"CREATE TABLE pg13 (a INT); ALTER TABLE pg13 ALTER COLUMN a TYPE BIGINT; SELECT a FROM pg13",
		"CREATE DOMAIN posint AS INT CHECK (VALUE > 0); CREATE TABLE pg14 (a posint); \
		 SELECT a FROM pg14",
		"CREATE TYPE pair AS (x INT, y INT); CREATE TABLE pg15 (p pair); SELECT p FROM pg15",
		"CREATE TABLE \"Pg16\" (\"Col\" INT); SELECT \"Col\" FROM \"Pg16\"",
		"CREATE TABLE pg17 (a INT); CREATE VIEW pv AS SELECT a FROM pg17; SELECT a FROM pv",
		"CREATE TABLE pg18 (a INT); CREATE MATERIALIZED VIEW pmv AS SELECT a FROM pg18; \
		 SELECT a FROM pmv",
	] {
		run(QuerySource::pgsql(sql), sql).await;
	}

	// A column the request drops is gone.
	let sql = "CREATE TABLE c4 (a INT, b INT); ALTER TABLE c4 DROP COLUMN b; SELECT b FROM c4";
	let err = ds
		.run(QueryRequest::new(QuerySource::mysql(sql), &session))
		.await
		.expect_err(sql)
		.to_string();
	assert!(err.ends_with("Unknown column 'b' in 'field list'"), "{err}");
}
