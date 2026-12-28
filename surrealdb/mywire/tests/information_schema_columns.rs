//! The relations of MySQL's information schema that describe a table's columns and keys over the
//! MySQL wire: `COLUMNS`, `STATISTICS`, `KEY_COLUMN_USAGE`, `TABLE_CONSTRAINTS` and
//! `REFERENTIAL_CONSTRAINTS` list what the table declares as MySQL words it, under the upper-case
//! column names MySQL 8 gives them, also when a statement reads them through a derived table.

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
	run(
		stream,
		"CREATE TABLE ic_items (id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
		 name VARCHAR(255) NOT NULL, email VARCHAR(40), born DATETIME(6), score DECIMAL(10,2), \
		 city INT, UNIQUE KEY uq_email (email), INDEX by_city (city, name))",
	)
	.await;
}

#[tokio::test]
async fn the_columns_of_a_table_are_listed_as_mysql_lists_them() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(
		&mut stream,
		"SELECT column_name, is_nullable, data_type, column_type, character_maximum_length, \
		 numeric_precision, numeric_scale, datetime_precision, column_key, extra \
		 FROM information_schema.columns \
		 WHERE table_schema = DATABASE() AND table_name = 'ic_items' ORDER BY column_name",
	)
	.await
	.expect("columns");
	assert_eq!(
		names(&rows),
		[
			"COLUMN_NAME",
			"IS_NULLABLE",
			"DATA_TYPE",
			"COLUMN_TYPE",
			"CHARACTER_MAXIMUM_LENGTH",
			"NUMERIC_PRECISION",
			"NUMERIC_SCALE",
			"DATETIME_PRECISION",
			"COLUMN_KEY",
			"EXTRA"
		]
	);
	let [born, city, email, id, name, score] =
		[Some("born"), Some("city"), Some("email"), Some("id"), Some("name"), Some("score")];
	assert_eq!(column(&rows, 0), [born, city, email, id, name, score]);
	assert_eq!(
		column(&rows, 1),
		[Some("YES"), Some("YES"), Some("YES"), Some("NO"), Some("NO"), Some("YES")]
	);
	assert_eq!(
		column(&rows, 2),
		[
			Some("datetime"),
			Some("int"),
			Some("varchar"),
			Some("int"),
			Some("varchar"),
			Some("decimal")
		]
	);
	assert_eq!(
		column(&rows, 3),
		[
			Some("datetime(6)"),
			Some("int"),
			Some("varchar(40)"),
			Some("int unsigned"),
			Some("varchar(255)"),
			Some("decimal(10,2)")
		]
	);
	assert_eq!(column(&rows, 4), [None, None, Some("40"), None, Some("255"), None]);
	assert_eq!(column(&rows, 5), [None, Some("10"), None, Some("10"), None, Some("10")]);
	assert_eq!(column(&rows, 6), [None, Some("0"), None, Some("0"), None, Some("2")]);
	assert_eq!(column(&rows, 7), [Some("6"), None, None, None, None, None]);
	assert_eq!(
		column(&rows, 8),
		[Some(""), Some("MUL"), Some("UNI"), Some("PRI"), Some(""), Some("")]
	);
	assert_eq!(
		column(&rows, 9),
		[Some(""), Some(""), Some(""), Some("auto_increment"), Some(""), Some("")]
	);

	// The positions are one to the number of columns, each once.
	let rows = query(
		&mut stream,
		"SELECT ordinal_position FROM information_schema.columns \
		 WHERE table_schema = DATABASE() AND table_name = 'ic_items' ORDER BY ordinal_position",
	)
	.await
	.expect("positions");
	assert_eq!(
		column(&rows, 0),
		[Some("1"), Some("2"), Some("3"), Some("4"), Some("5"), Some("6")]
	);

	// `SELECT *` names every column in upper case.
	let rows = query(
		&mut stream,
		"SELECT * FROM information_schema.columns WHERE table_name = 'ic_items' LIMIT 1",
	)
	.await
	.expect("star");
	assert_eq!(names(&rows).len(), 22);
	assert!(names(&rows).iter().all(|name| *name == name.to_uppercase()), "{:?}", names(&rows));
	shutdown.cancel();
}

#[tokio::test]
async fn the_indexes_and_constraints_of_a_table_are_listed_as_mysql_lists_them() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	let rows = query(
		&mut stream,
		"SELECT index_name, seq_in_index, column_name, non_unique, nullable, index_type \
		 FROM information_schema.statistics WHERE table_schema = DATABASE() \
		 AND table_name = 'ic_items' ORDER BY column_name, seq_in_index",
	)
	.await
	.expect("statistics");
	assert_eq!(
		names(&rows),
		["INDEX_NAME", "SEQ_IN_INDEX", "COLUMN_NAME", "NON_UNIQUE", "NULLABLE", "INDEX_TYPE"]
	);
	assert_eq!(
		column(&rows, 0),
		[Some("by_city"), Some("uq_email"), Some("PRIMARY"), Some("by_city")]
	);
	assert_eq!(column(&rows, 1), [Some("1"), Some("1"), Some("1"), Some("2")]);
	assert_eq!(column(&rows, 2), [Some("city"), Some("email"), Some("id"), Some("name")]);
	assert_eq!(column(&rows, 3), [Some("1"), Some("0"), Some("0"), Some("1")]);
	assert_eq!(column(&rows, 4), [Some("YES"), Some("YES"), Some(""), Some("")]);
	assert_eq!(column(&rows, 5), [Some("BTREE"), Some("BTREE"), Some("BTREE"), Some("BTREE")]);

	let rows = query(
		&mut stream,
		"SELECT constraint_name, constraint_type FROM information_schema.table_constraints \
		 WHERE table_schema = DATABASE() AND table_name = 'ic_items' ORDER BY constraint_name",
	)
	.await
	.expect("constraints");
	assert_eq!(names(&rows), ["CONSTRAINT_NAME", "CONSTRAINT_TYPE"]);
	assert_eq!(column(&rows, 0), [Some("PRIMARY"), Some("uq_email")]);
	assert_eq!(column(&rows, 1), [Some("PRIMARY KEY"), Some("UNIQUE")]);

	let rows = query(
		&mut stream,
		"SELECT constraint_name, column_name, ordinal_position, referenced_table_name \
		 FROM information_schema.key_column_usage WHERE table_schema = DATABASE() \
		 AND table_name = 'ic_items' ORDER BY constraint_name",
	)
	.await
	.expect("key columns");
	assert_eq!(column(&rows, 0), [Some("PRIMARY"), Some("uq_email")]);
	assert_eq!(column(&rows, 1), [Some("id"), Some("email")]);
	assert_eq!(column(&rows, 2), [Some("1"), Some("1")]);
	assert_eq!(column(&rows, 3), [None, None]);

	let rows = query(
		&mut stream,
		"SELECT count(*) FROM information_schema.referential_constraints \
		 WHERE constraint_schema = DATABASE()",
	)
	.await
	.expect("referential constraints");
	assert_eq!(column(&rows, 0), [Some("0")]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_derived_table_over_the_information_schema_keeps_the_upper_case_names() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	// The statements TypeORM reads the indexes and the keys of a table with.
	let rows = query(
		&mut stream,
		"SELECT `s`.* FROM (SELECT * FROM `INFORMATION_SCHEMA`.`STATISTICS` \
		 WHERE `TABLE_SCHEMA` = DATABASE() AND `TABLE_NAME` = 'ic_items') `s` \
		 LEFT JOIN (SELECT * FROM `INFORMATION_SCHEMA`.`REFERENTIAL_CONSTRAINTS` \
		 WHERE `CONSTRAINT_SCHEMA` = DATABASE() AND `TABLE_NAME` = 'ic_items') `rc` \
		 ON `s`.`INDEX_NAME` = `rc`.`CONSTRAINT_NAME` AND `s`.`TABLE_SCHEMA` = `rc`.`CONSTRAINT_SCHEMA` \
		 WHERE `rc`.`CONSTRAINT_NAME` IS NULL",
	)
	.await
	.expect("indexes");
	assert_eq!(names(&rows).len(), 18);
	assert!(names(&rows).contains(&"INDEX_NAME") && names(&rows).contains(&"SEQ_IN_INDEX"));
	assert_eq!(rows.rows.len(), 4);

	let rows = query(
		&mut stream,
		"SELECT * FROM (SELECT * FROM `INFORMATION_SCHEMA`.`KEY_COLUMN_USAGE` `kcu` \
		 WHERE `kcu`.`TABLE_SCHEMA` = DATABASE() AND `kcu`.`TABLE_NAME` = 'ic_items') `kcu` \
		 WHERE `CONSTRAINT_NAME` = 'PRIMARY'",
	)
	.await
	.expect("primary key");
	assert!(
		names(&rows).contains(&"CONSTRAINT_NAME") && names(&rows).contains(&"COLUMN_NAME"),
		"{:?}",
		names(&rows)
	);
	assert_eq!(rows.rows.len(), 1);

	// An alias keeps its own name.
	let rows = query(
		&mut stream,
		"SELECT `kcu`.`TABLE_NAME`, `rc`.`DELETE_RULE` `ON_DELETE` \
		 FROM `INFORMATION_SCHEMA`.`KEY_COLUMN_USAGE` `kcu` \
		 LEFT JOIN `INFORMATION_SCHEMA`.`REFERENTIAL_CONSTRAINTS` `rc` \
		 ON `rc`.`CONSTRAINT_NAME` = `kcu`.`CONSTRAINT_NAME` WHERE `kcu`.`TABLE_NAME` = 'ic_items'",
	)
	.await
	.expect("alias");
	assert_eq!(names(&rows), ["TABLE_NAME", "ON_DELETE"]);
	shutdown.cancel();
}

/// The statements an ORM reads the columns, primary keys, indexes and foreign keys of a set of
/// tables with: one `SELECT *` of the relation per table, joined by `UNION`, read through derived
/// tables that are joined to each other.
#[tokio::test]
async fn the_statements_that_load_the_tables_of_a_database_answer() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;
	run(
		&mut stream,
		"CREATE TABLE ic_other (id INT PRIMARY KEY, label VARCHAR(10), KEY by_label (label))",
	)
	.await;

	let per_table = |relation: &str, schema_column: &str, alias: &str| {
		let (alias_text, prefix) = if alias.is_empty() {
			(String::new(), String::new())
		} else {
			(format!("`{alias}`"), format!("`{alias}`."))
		};
		["ic_items", "ic_other"]
			.iter()
			.map(|table| {
				format!(
					"SELECT * FROM `INFORMATION_SCHEMA`.`{relation}` {alias_text} WHERE \
					 {prefix}`{schema_column}` = DATABASE() AND {prefix}`TABLE_NAME` = '{table}'"
				)
			})
			.collect::<Vec<_>>()
			.join(" UNION ")
	};
	let statistics = per_table("STATISTICS", "TABLE_SCHEMA", "");
	let key_columns = per_table("KEY_COLUMN_USAGE", "TABLE_SCHEMA", "kcu");
	let references = per_table("REFERENTIAL_CONSTRAINTS", "CONSTRAINT_SCHEMA", "");
	let columns = per_table("COLUMNS", "TABLE_SCHEMA", "");

	let rows = query(&mut stream, &columns).await.expect("columns");
	assert_eq!(names(&rows).len(), 22);
	let mut found: Vec<(&str, &str)> = rows
		.rows
		.iter()
		.map(|row| (row[2].as_deref().unwrap_or(""), row[3].as_deref().unwrap_or("")))
		.collect();
	found.sort();
	assert_eq!(
		found,
		[
			("ic_items", "born"),
			("ic_items", "city"),
			("ic_items", "email"),
			("ic_items", "id"),
			("ic_items", "name"),
			("ic_items", "score"),
			("ic_other", "id"),
			("ic_other", "label")
		]
	);

	let rows = query(
		&mut stream,
		&format!("SELECT * FROM ({key_columns}) `kcu` WHERE `CONSTRAINT_NAME` = 'PRIMARY'"),
	)
	.await
	.expect("primary keys");
	assert_eq!(names(&rows).len(), 12);
	assert_eq!(names(&rows)[5], "TABLE_NAME", "{:?}", names(&rows));
	let mut keyed: Vec<_> = rows.rows.iter().map(|row| row[5].clone()).collect();
	keyed.sort();
	assert_eq!(keyed, [Some("ic_items".to_string()), Some("ic_other".to_string())]);

	let rows = query(
		&mut stream,
		&format!(
			"SELECT `s`.* FROM ({statistics}) `s` LEFT JOIN ({references}) `rc` ON \
			 `s`.`INDEX_NAME` = `rc`.`CONSTRAINT_NAME` AND `s`.`TABLE_SCHEMA` = `rc`.`CONSTRAINT_SCHEMA` \
			 WHERE `s`.`INDEX_NAME` != 'PRIMARY' AND `rc`.`CONSTRAINT_NAME` IS NULL"
		),
	)
	.await
	.expect("indexes");
	assert_eq!(names(&rows).len(), 18);
	assert_eq!(names(&rows)[5], "INDEX_NAME");
	let mut indexed: Vec<_> =
		rows.rows.iter().map(|row| (row[5].clone(), row[7].clone())).collect();
	indexed.sort();
	let some = |text: &str| Some(text.to_string());
	assert_eq!(
		indexed,
		[
			(some("by_city"), some("city")),
			(some("by_city"), some("name")),
			(some("by_label"), some("label")),
			(some("uq_email"), some("email"))
		]
	);

	let rows = query(
		&mut stream,
		&format!(
			"SELECT `kcu`.`TABLE_SCHEMA`, `kcu`.`TABLE_NAME`, `kcu`.`CONSTRAINT_NAME`, \
			 `kcu`.`COLUMN_NAME`, `kcu`.`REFERENCED_TABLE_SCHEMA`, `kcu`.`REFERENCED_TABLE_NAME`, \
			 `kcu`.`REFERENCED_COLUMN_NAME`, `rc`.`DELETE_RULE` `ON_DELETE`, \
			 `rc`.`UPDATE_RULE` `ON_UPDATE` FROM ({key_columns}) `kcu` INNER JOIN ({references}) `rc` \
			 ON `rc`.`CONSTRAINT_SCHEMA` = `kcu`.`CONSTRAINT_SCHEMA` \
			 AND `rc`.`TABLE_NAME` = `kcu`.`TABLE_NAME` \
			 AND `rc`.`CONSTRAINT_NAME` = `kcu`.`CONSTRAINT_NAME`"
		),
	)
	.await
	.expect("foreign keys");
	assert_eq!(
		names(&rows),
		[
			"TABLE_SCHEMA",
			"TABLE_NAME",
			"CONSTRAINT_NAME",
			"COLUMN_NAME",
			"REFERENCED_TABLE_SCHEMA",
			"REFERENCED_TABLE_NAME",
			"REFERENCED_COLUMN_NAME",
			"ON_DELETE",
			"ON_UPDATE"
		]
	);
	assert!(rows.rows.is_empty());
	shutdown.cancel();
}
