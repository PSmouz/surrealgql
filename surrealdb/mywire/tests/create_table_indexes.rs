//! `INDEX` and `KEY` in a MySQL `CREATE TABLE` over the MySQL wire: the table is created with
//! non-unique indexes named as MySQL names them, and a definition MySQL refuses, or one the engine
//! cannot hold, is refused with the number MySQL gives it. Only the index of a `PRIMARY KEY` is
//! listed as `PRIMARY`.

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

/// A result set: the text of each cell.
#[derive(Debug, PartialEq)]
struct Rows {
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

/// Run `sql` as a text query and return its rows, or the error's number and text.
async fn query(stream: &mut TcpStream, sql: &str) -> Result<Rows, (u16, String)> {
	let mut text = vec![COM_QUERY];
	text.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &text).await;
	let (_, first) = read_packet(stream).await;
	match first[0] {
		0xff => {
			let number = u16::from_le_bytes([first[1], first[2]]);
			return Err((number, String::from_utf8_lossy(&first[9..]).into_owned()));
		}
		0x00 => {
			return Ok(Rows {
				rows: Vec::new(),
			});
		}
		_ => {}
	}
	for _ in 0..first[0] {
		read_packet(stream).await;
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
		rows,
	})
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query(stream, sql).await {
		panic!("{sql}: {error:?}");
	}
}

/// The `Key_name` of each row of `SHOW INDEX FROM table`, as the rows come.
async fn key_names(stream: &mut TcpStream, table: &str) -> Vec<String> {
	let rows = query(stream, &format!("SHOW INDEX FROM {table}")).await.expect("show index");
	// SHOW INDEX answers Table, Non_unique, Key_name, ... so the name is the third cell.
	rows.rows.iter().map(|row| row[2].clone().expect("a key name")).collect()
}

#[tokio::test]
async fn an_index_is_named_as_mysql_names_it_and_serves_the_table() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE ix_items (id INT PRIMARY KEY, a INT, B VARCHAR(20), INDEX (a), \
		 KEY by_b (b), INDEX (A, b), INDEX USING HASH (b))",
	)
	.await;
	run(
		&mut stream,
		"INSERT INTO ix_items (id, a, B) VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 10, 'z')",
	)
	.await;

	// The primary key comes first, then the indexes in the order of their names; the one with two
	// columns has a row for each. The index with no name that covers B is named B, as the table
	// declares the column.
	assert_eq!(
		key_names(&mut stream, "ix_items").await,
		["PRIMARY", "B", "a", "a_2", "a_2", "by_b"]
	);
	let rows = query(&mut stream, "SELECT id FROM ix_items WHERE a = 10 ORDER BY id")
		.await
		.expect("select");
	let ids: Vec<_> = rows.rows.iter().map(|row| row[0].as_deref()).collect();
	assert_eq!(ids, [Some("1"), Some("3")]);
	shutdown.cancel();
}

#[tokio::test]
async fn an_index_that_mysql_refuses_is_refused_with_its_number() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for (sql, number) in [
		("CREATE TABLE ix_a (id INT, INDEX (nosuch))", 1072),
		("CREATE TABLE ix_b (id INT, a INT, INDEX dup (id), KEY DUP (a))", 1061),
		("CREATE TABLE ix_c (id INT, UNIQUE KEY u (id), INDEX U (id))", 1061),
		("CREATE TABLE ix_d (id INT, INDEX (id, ID))", 1060),
		("CREATE TABLE ix_e (id INT, INDEX PRIMARY (id))", 1064),
		("CREATE TABLE ix_f (id INT, INDEX (id) USING RTREE)", 1064),
		("CREATE TABLE ix_g (id INT, g POINT, SPATIAL INDEX (g))", 1252),
	] {
		let (got, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(got, number, "{sql}: {message}");
	}
	// A table that was refused is not created.
	let (number, _) = query(&mut stream, "SHOW INDEX FROM ix_a").await.expect_err("no table");
	assert_ne!(number, 0);
	shutdown.cancel();
}

#[tokio::test]
async fn an_index_the_engine_cannot_hold_is_refused_not_dropped() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE ix_h (id INT, g POINT NOT NULL, h POINT NOT NULL, SPATIAL INDEX (g, h))",
		"CREATE TABLE ix_i (id INT, name VARCHAR(20), INDEX (name(5)))",
		"CREATE TABLE ix_j (id INT, INDEX (id DESC))",
	] {
		let (number, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(number, 1235, "{sql}: {message}");
	}
	shutdown.cancel();
}

/// The rows of `sql`, each cell as text and `NULL` for a missing one.
async fn cells(stream: &mut TcpStream, sql: &str) -> Vec<Vec<String>> {
	let rows = query(stream, sql).await.unwrap_or_else(|error| panic!("{sql}: {error:?}"));
	rows.rows
		.into_iter()
		.map(|row| row.into_iter().map(|cell| cell.unwrap_or_else(|| "NULL".to_owned())).collect())
		.collect()
}

fn texts(rows: &[&[&str]]) -> Vec<Vec<String>> {
	rows.iter().map(|row| row.iter().map(|cell| (*cell).to_owned()).collect()).collect()
}

#[tokio::test]
async fn an_index_is_listed_as_primary_only_when_it_holds_the_primary_key() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// `audit_pk` and `id_pk` end as the name of a primary key's index does but are plain indexes;
	// `pair_pk` is a unique index over a column other than the key's.
	run(
		&mut stream,
		"CREATE TABLE ix_audit (id INT, created_at INT, INDEX audit_pk (created_at), \
		 KEY id_pk (id))",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE ix_pair (a INT, b INT, c INT, PRIMARY KEY (a, b), UNIQUE KEY pair_pk (c))",
	)
	.await;

	assert_eq!(key_names(&mut stream, "ix_audit").await, ["audit_pk", "id_pk"]);
	assert_eq!(key_names(&mut stream, "ix_pair").await, ["PRIMARY", "PRIMARY", "pair_pk"]);

	let statistics = "SELECT table_name, index_name, non_unique, seq_in_index, column_name FROM \
		information_schema.statistics WHERE table_schema = DATABASE() AND table_name IN \
		('ix_audit', 'ix_pair') ORDER BY table_name, column_name, seq_in_index";
	assert_eq!(
		cells(&mut stream, statistics).await,
		texts(&[
			&["ix_audit", "audit_pk", "1", "1", "created_at"],
			&["ix_audit", "id_pk", "1", "1", "id"],
			&["ix_pair", "PRIMARY", "0", "1", "a"],
			&["ix_pair", "PRIMARY", "0", "2", "b"],
			&["ix_pair", "pair_pk", "0", "1", "c"],
		])
	);

	// MySQL lists `MUL` for the first column of a plain index and `PRI` for each column of the key.
	let keys = "SELECT table_name, column_name, column_key FROM information_schema.columns WHERE \
		table_schema = DATABASE() AND table_name IN ('ix_audit', 'ix_pair') AND column_name <> \
		'id' ORDER BY table_name, column_name";
	assert_eq!(
		cells(&mut stream, keys).await,
		texts(&[
			&["ix_audit", "created_at", "MUL"],
			&["ix_pair", "a", "PRI"],
			&["ix_pair", "b", "PRI"],
			&["ix_pair", "c", "UNI"],
		])
	);
	let constraints = "SELECT table_name, constraint_name, constraint_type FROM \
		information_schema.table_constraints WHERE table_schema = DATABASE() AND table_name IN \
		('ix_audit', 'ix_pair') ORDER BY table_name, constraint_type";
	assert_eq!(
		cells(&mut stream, constraints).await,
		texts(&[&["ix_pair", "PRIMARY", "PRIMARY KEY"], &["ix_pair", "pair_pk", "UNIQUE"],])
	);

	// A column whose name SurrealQL quotes is part of the key's name as the statement spells it.
	run(
		&mut stream,
		"CREATE TABLE ix_odd (`my col` INT, `a-b` INT, PRIMARY KEY (`my col`, `a-b`))",
	)
	.await;
	assert_eq!(key_names(&mut stream, "ix_odd").await, ["PRIMARY", "PRIMARY"]);
	let odd = cells(&mut stream, "DESCRIBE ix_odd").await;
	assert!(odd.iter().all(|row| row[3] == "PRI"), "{odd:?}");

	// DESCRIBE reads the same keys.
	let describe = cells(&mut stream, "DESCRIBE ix_audit").await;
	let key_of = |field: &str| {
		describe.iter().find(|row| row[0] == field).map(|row| row[3].clone()).expect("a field")
	};
	assert_eq!(key_of("created_at"), "MUL");
	assert_eq!(key_of("id"), "MUL");
	shutdown.cancel();
}

#[tokio::test]
async fn a_key_name_that_would_be_read_as_the_primary_key_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// MySQL refuses these with the number given.
	for (sql, number) in [
		("CREATE TABLE ix_k (id INT, INDEX `PRIMARY` (id))", 1280),
		("CREATE TABLE ix_l (id INT, UNIQUE KEY `primary` (id))", 1280),
		("CREATE TABLE ix_m (id INT, CONSTRAINT `Primary` UNIQUE (id))", 1280),
		("CREATE TABLE ix_n (id INT PRIMARY KEY, a INT, PRIMARY KEY (a))", 1068),
		("CREATE TABLE ix_o (id INT PRIMARY KEY, a INT PRIMARY KEY)", 1068),
		("CREATE TABLE ix_p (id INT PRIMARY KEY, PRIMARY KEY (id))", 1068),
	] {
		let (got, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(got, number, "{sql}: {message}");
	}
	// MySQL accepts a UNIQUE key named so, but its name is the one the index of a primary key over
	// the same columns has here, so it is refused as unsupported and says why.
	for sql in [
		"CREATE TABLE ix_q (id INT, UNIQUE KEY ix_q_id_pk (id))",
		"CREATE TABLE ix_r (id INT PRIMARY KEY, UNIQUE KEY ix_r_id_pk (id))",
		"CREATE TABLE ix_s (a INT, b INT, CONSTRAINT ix_s_a_b_pk UNIQUE (a, b))",
	] {
		let (got, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(got, 1235, "{sql}: {message}");
		assert!(
			message.contains("the name this server gives the index of a PRIMARY KEY"),
			"{message}"
		);
	}
	// Nothing was created.
	for table in ["ix_k", "ix_n", "ix_q", "ix_r", "ix_s"] {
		assert!(query(&mut stream, &format!("SHOW INDEX FROM {table}")).await.is_err(), "{table}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_index_that_would_take_the_name_of_a_key_index_is_refused_not_dropped() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// MySQL accepts each of these, naming the keys differently. The engine keeps one index of each
	// name, so the table is refused with the reason, as unsupported, and not created without the
	// index it names (which `IF NOT EXISTS` would otherwise do).
	for sql in [
		"CREATE TABLE ix_t1 (id INT, a INT PRIMARY KEY, INDEX ix_t1_a_pk (a))",
		"CREATE TABLE IF NOT EXISTS ix_t2 (id INT, a INT PRIMARY KEY, INDEX ix_t2_a_pk (a))",
		"CREATE TABLE ix_t3 (a INT UNIQUE, INDEX ix_t3_a_uniq (a))",
		"CREATE TABLE IF NOT EXISTS ix_t4 (a INT UNIQUE, UNIQUE (a))",
		"CREATE TABLE ix_t5 (a INT, b INT, PRIMARY KEY (a, b), KEY ix_t5_a_b_pk (b))",
	] {
		let (number, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(number, 1235, "{sql}: {message}");
		assert!(
			message.contains(" cannot be created: its index would be named '")
				&& message.ends_with("and a table cannot have two indexes of one name"),
			"{message}"
		);
	}
	for table in ["ix_t1", "ix_t2", "ix_t3", "ix_t4", "ix_t5"] {
		assert!(query(&mut stream, &format!("SHOW INDEX FROM {table}")).await.is_err(), "{table}");
	}
	// Two keys the statement names alike are MySQL's duplicate key name.
	let (number, message) =
		query(&mut stream, "CREATE TABLE ix_t6 (a INT, b INT, UNIQUE KEY u (a), UNIQUE KEY U (b))")
			.await
			.expect_err("a duplicate name");
	assert_eq!(number, 1061, "{message}");

	// A name that merely resembles a key index's is an index of its own, listed under its name.
	run(
		&mut stream,
		"CREATE TABLE ix_t7 (a INT PRIMARY KEY, INDEX ix_t7_a (a), INDEX t7_a_pk (a), \
		 INDEX Ix_T7_A_PK (a))",
	)
	.await;
	// MySQL lists the key first; the order of the others is not what is asserted here.
	let mut names = key_names(&mut stream, "ix_t7").await;
	assert_eq!(names.remove(0), "PRIMARY");
	names.sort();
	assert_eq!(names, ["Ix_T7_A_PK", "ix_t7_a", "t7_a_pk"]);
	shutdown.cancel();
}

#[tokio::test]
async fn every_column_of_a_primary_key_is_not_null_in_the_listings_and_for_writes() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	for sql in [
		"CREATE TABLE pkn_one (a INT, b INT, PRIMARY KEY (a))",
		"CREATE TABLE pkn_pair (a INT, b INT, c INT, PRIMARY KEY (a, b))",
		"CREATE TABLE pkn_case (Kk INT, v INT, PRIMARY KEY (KK))",
		"CREATE TABLE pkn_own (a INT PRIMARY KEY, b INT, c INT, UNIQUE (c))",
		"CREATE TABLE pkn_unique (a INT NULL, b INT, PRIMARY KEY (b), UNIQUE (a))",
	] {
		run(&mut stream, sql).await;
	}

	// MySQL lists a column of a primary key as not nullable, whichever clause names it, and a
	// column outside the key, or in a unique key, as nullable.
	let columns = "SELECT table_name, column_name, is_nullable, column_key FROM \
		information_schema.columns WHERE table_schema = DATABASE() AND table_name LIKE 'pkn\\_%' \
		AND column_name <> 'id' ORDER BY table_name, column_name";
	assert_eq!(
		cells(&mut stream, columns).await,
		texts(&[
			&["pkn_case", "Kk", "NO", "PRI"],
			&["pkn_case", "v", "YES", ""],
			&["pkn_one", "a", "NO", "PRI"],
			&["pkn_one", "b", "YES", ""],
			&["pkn_own", "a", "NO", "PRI"],
			&["pkn_own", "b", "YES", ""],
			&["pkn_own", "c", "YES", "UNI"],
			&["pkn_pair", "a", "NO", "PRI"],
			&["pkn_pair", "b", "NO", "PRI"],
			&["pkn_pair", "c", "YES", ""],
			&["pkn_unique", "a", "YES", "UNI"],
			&["pkn_unique", "b", "NO", "PRI"],
		])
	);
	let statistics = "SELECT table_name, index_name, seq_in_index, column_name, nullable FROM \
		information_schema.statistics WHERE table_schema = DATABASE() AND index_name = 'PRIMARY' \
		AND table_name LIKE 'pkn\\_%' ORDER BY table_name, seq_in_index";
	assert_eq!(
		cells(&mut stream, statistics).await,
		texts(&[
			&["pkn_case", "PRIMARY", "1", "Kk", ""],
			&["pkn_one", "PRIMARY", "1", "a", ""],
			&["pkn_own", "PRIMARY", "1", "a", ""],
			&["pkn_pair", "PRIMARY", "1", "a", ""],
			&["pkn_pair", "PRIMARY", "2", "b", ""],
			&["pkn_unique", "PRIMARY", "1", "b", ""],
		])
	);

	// A NULL is refused with MySQL's number 1048, and a value left out with 1364, as for a column
	// that is NOT NULL.
	for (sql, number) in [
		("INSERT INTO pkn_one (a, b) VALUES (NULL, 1)", 1048),
		("INSERT INTO pkn_one (b) VALUES (1)", 1364),
		("INSERT INTO pkn_pair (a, b, c) VALUES (1, NULL, 1)", 1048),
		("INSERT INTO pkn_pair (a, c) VALUES (1, 1)", 1364),
		("INSERT INTO pkn_case (Kk, v) VALUES (NULL, 1)", 1048),
		("INSERT INTO pkn_own (a, b) VALUES (NULL, 1)", 1048),
	] {
		let (got, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(got, number, "{sql}: {message}");
	}
	run(&mut stream, "INSERT INTO pkn_unique (a, b) VALUES (NULL, 1), (NULL, 2)").await;
	assert_eq!(
		cells(&mut stream, "SELECT a, b FROM pkn_unique ORDER BY b").await,
		texts(&[&["NULL", "1"], &["NULL", "2"]])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_key_that_mysql_refuses_over_its_columns_is_refused_with_its_number() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE pkr_parent (a INT PRIMARY KEY)").await;
	for (sql, number) in [
		// A column that is declared to hold NULL cannot be in a primary key.
		("CREATE TABLE pkr_a (a INT NULL, PRIMARY KEY (a))", 1171),
		("CREATE TABLE pkr_b (a INT NULL PRIMARY KEY)", 1171),
		("CREATE TABLE pkr_c (a INT, b INT NULL, PRIMARY KEY (a, b))", 1171),
		("CREATE TABLE pkr_d (a INT NULL, PRIMARY KEY (A))", 1171),
		("CREATE TABLE pkr_e (a INT NOT NULL NULL PRIMARY KEY)", 1171),
		("CREATE TABLE pkr_f (a INT NULL AUTO_INCREMENT PRIMARY KEY)", 1171),
		("CREATE TABLE pkr_g (a INT DEFAULT NULL, PRIMARY KEY (a))", 1171),
		// A key part names a column of the table, once.
		("CREATE TABLE pkr_h (a INT, PRIMARY KEY (nosuch))", 1072),
		("CREATE TABLE pkr_i (a INT, UNIQUE (nosuch))", 1072),
		("CREATE TABLE pkr_j (a INT, FOREIGN KEY (nosuch) REFERENCES pkr_parent (a))", 1072),
		("CREATE TABLE pkr_k (a INT, PRIMARY KEY (a, a))", 1060),
		("CREATE TABLE pkr_l (a INT, PRIMARY KEY (a, A))", 1060),
		("CREATE TABLE pkr_m (a INT, UNIQUE (a, A))", 1060),
	] {
		let (got, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(got, number, "{sql}: {message}");
	}
	// A table that was refused is not created.
	assert!(query(&mut stream, "SHOW INDEX FROM pkr_a").await.is_err());
	// A column that may hold NULL is fine where the key does not name it.
	run(&mut stream, "CREATE TABLE pkr_n (a INT NULL, b INT, PRIMARY KEY (b), UNIQUE (a))").await;
	shutdown.cancel();
}

/// The `Key_name` of each row of `SHOW INDEX FROM table` without the primary key's, in order of
/// name: MySQL lists the primary key first and leaves the order of the rest open.
async fn other_key_names(stream: &mut TcpStream, table: &str) -> Vec<String> {
	let mut names = key_names(stream, table).await;
	names.retain(|name| name != "PRIMARY");
	names.sort();
	names
}

#[tokio::test]
async fn an_index_over_a_column_named_primary_is_not_the_primary_key() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// MySQL 8.4 names the index of a column called PRIMARY, in any letter case, PRIMARY_2: the
	// reserved name is taken. It lists the index as a plain one, and the column as `MUL`.
	for (table, columns, keys) in [
		("ix_v1", "`PRIMARY` INT, INDEX (`PRIMARY`)", ["PRIMARY_2"].as_slice()),
		("ix_v2", "`primary` INT, KEY (`primary`)", ["primary_2"].as_slice()),
		(
			"ix_v3",
			"`Primary` INT, a INT, INDEX (`Primary`, a)",
			["Primary_2", "Primary_2"].as_slice(),
		),
		(
			"ix_v4",
			"`PRIMARY` INT, INDEX (`PRIMARY`), INDEX (`PRIMARY`)",
			["PRIMARY_2", "PRIMARY_3"].as_slice(),
		),
		("ix_v5", "`PRIMARY` INT, a INT, INDEX (a, `PRIMARY`)", ["a", "a"].as_slice()),
		(
			"ix_v6",
			"`PRIMARY` INT, INDEX `primary_2` (`PRIMARY`), INDEX (`PRIMARY`)",
			["PRIMARY_3", "primary_2"].as_slice(),
		),
	] {
		run(&mut stream, &format!("CREATE TABLE {table} ({columns})")).await;
		assert_eq!(other_key_names(&mut stream, table).await, keys, "{columns}");
		assert!(
			!key_names(&mut stream, table).await.iter().any(|name| name == "PRIMARY"),
			"{columns}"
		);
	}
	let statistics = "SELECT table_name, index_name, non_unique FROM information_schema.statistics \
		WHERE table_schema = DATABASE() AND table_name IN ('ix_v1', 'ix_v4') ORDER BY \
		table_name, index_name";
	assert_eq!(
		cells(&mut stream, statistics).await,
		texts(&[
			&["ix_v1", "PRIMARY_2", "1"],
			&["ix_v4", "PRIMARY_2", "1"],
			&["ix_v4", "PRIMARY_3", "1"],
		])
	);
	let keys = "SELECT table_name, column_name, column_key FROM information_schema.columns WHERE \
		table_schema = DATABASE() AND table_name IN ('ix_v1', 'ix_v2') AND column_name <> 'id' \
		ORDER BY table_name";
	assert_eq!(
		cells(&mut stream, keys).await,
		texts(&[&["ix_v1", "PRIMARY", "MUL"], &["ix_v2", "primary", "MUL"]])
	);

	// Beside a real primary key the key is the only one listed as PRIMARY, and a column called
	// PRIMARY can be that key.
	run(
		&mut stream,
		"CREATE TABLE ix_v7 (`PRIMARY` INT, a INT, PRIMARY KEY (a), INDEX (`PRIMARY`))",
	)
	.await;
	assert_eq!(key_names(&mut stream, "ix_v7").await, ["PRIMARY", "PRIMARY_2"]);
	run(
		&mut stream,
		"CREATE TABLE ix_v8 (`PRIMARY` INT, PRIMARY KEY (`PRIMARY`), INDEX (`PRIMARY`))",
	)
	.await;
	assert_eq!(key_names(&mut stream, "ix_v8").await, ["PRIMARY", "PRIMARY_2"]);
	let beside = "SELECT table_name, column_name, column_key FROM information_schema.columns WHERE \
		table_schema = DATABASE() AND table_name IN ('ix_v7', 'ix_v8') AND column_name <> 'id' \
		ORDER BY table_name, column_name";
	assert_eq!(
		cells(&mut stream, beside).await,
		texts(&[
			&["ix_v7", "PRIMARY", "MUL"],
			&["ix_v7", "a", "PRI"],
			&["ix_v8", "PRIMARY", "PRI"],
		])
	);
	shutdown.cancel();
}

#[tokio::test]
async fn an_index_without_a_name_takes_the_names_the_statement_writes_before_it() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	// MySQL names the keys in the order the statement writes them, so a name written after an
	// index that has none is the duplicate (errno 1061).
	for sql in [
		"CREATE TABLE ix_w1 (a INT, INDEX (a), INDEX a (a))",
		"CREATE TABLE ix_w2 (a INT, INDEX (a), INDEX A (a))",
		"CREATE TABLE ix_w3 (a INT, INDEX (a), UNIQUE KEY a (a))",
		"CREATE TABLE ix_w4 (a INT, INDEX (a), CONSTRAINT a UNIQUE (a))",
		"CREATE TABLE ix_w5 (a INT, INDEX (a), INDEX (a), INDEX a_2 (a))",
		"CREATE TABLE ix_w6 (`PRIMARY` INT, INDEX (`PRIMARY`), INDEX PRIMARY_2 (`PRIMARY`))",
	] {
		let (number, message) = query(&mut stream, sql).await.expect_err(sql);
		assert_eq!(number, 1061, "{sql}: {message}");
	}
	for table in ["ix_w1", "ix_w3", "ix_w6"] {
		assert!(query(&mut stream, &format!("SHOW INDEX FROM {table}")).await.is_err(), "{table}");
	}
	// A name written before it is taken, whichever key writes it.
	for (table, columns, keys) in [
		("ix_x1", "a INT, INDEX a (a), INDEX (a)", ["a", "a_2"].as_slice()),
		("ix_x2", "a INT, INDEX a_2 (a), INDEX (a), INDEX (a)", ["a", "a_2", "a_3"].as_slice()),
		("ix_x3", "a INT, CONSTRAINT a UNIQUE (a), INDEX (a)", ["a", "a_2"].as_slice()),
		("ix_x4", "a INT, UNIQUE KEY a (a), INDEX (a)", ["a", "a_2"].as_slice()),
		(
			"ix_x5",
			"`PRIMARY` INT, CONSTRAINT PRIMARY_2 UNIQUE (`PRIMARY`), INDEX (`PRIMARY`)",
			["PRIMARY_2", "PRIMARY_3"].as_slice(),
		),
	] {
		run(&mut stream, &format!("CREATE TABLE {table} ({columns})")).await;
		assert_eq!(other_key_names(&mut stream, table).await, keys, "{columns}");
	}
	shutdown.cancel();
}
