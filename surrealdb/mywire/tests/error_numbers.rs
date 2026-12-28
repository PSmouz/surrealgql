//! The number and SQLSTATE of the ERR packet that answers a failed statement.
//!
//! A client chooses what to do with a failure from these two fields, so each statement below is
//! checked against the pair MySQL 8.4 answers for the same condition. The message is the engine's
//! own text and is checked only where a test is about it.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("read the packet header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("read the packet payload");
	payload
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("write the packet header");
	stream.write_all(payload).await.expect("write the packet payload");
}

/// Start a server whose datastore has a root user and a viewer user, as `root` and `viewer`.
async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("create the datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE USER viewer ON ROOT PASSWORD 'viewer' ROLES VIEWER;",
		&Session::owner(),
	))
	.await
	.expect("define the users");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("parse the address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start the server");
	(addr, shutdown)
}

async fn connect(addr: std::net::SocketAddr, user: &str) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let handshake = read_packet(&mut stream).await;
	assert_eq!(handshake[0], 10, "HandshakeV10");
	let mut pos = 1;
	while handshake[pos] != 0 {
		pos += 1;
	}
	// The terminator, the connection id, then the first part of the salt.
	pos += 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&handshake[pos..pos + 8]);
	// The rest of the first part and the filler, the capabilities and the status, the length of
	// the salt and the reserved bytes.
	pos += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..20].copy_from_slice(&handshake[pos..pos + 12]);

	let caps =
		CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_WITH_DB | CLIENT_PLUGIN_AUTH;
	let mut response = Vec::new();
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(user.as_bytes());
	response.push(0);
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble(user, &salt));
	response.extend_from_slice(b"test/test\0");
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let mut reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		// AuthSwitchRequest to the clear-text plugin.
		write_packet(&mut stream, 3, format!("{user}\0").as_bytes()).await;
		reply = read_packet(&mut stream).await;
	}
	assert_eq!(reply[0], 0x00, "login: {}", String::from_utf8_lossy(&reply));
	stream
}

/// What the server answered to a statement.
#[derive(Debug)]
enum Answer {
	Ok,
	Rows,
	Err {
		code: u16,
		state: String,
		message: String,
	},
}

impl Answer {
	/// The number and SQLSTATE of an error, and `(0, "")` for an answer that is not one.
	fn code_and_state(&self) -> (u16, &str) {
		match self {
			Answer::Err {
				code,
				state,
				..
			} => (*code, state),
			Answer::Ok | Answer::Rows => (0, ""),
		}
	}
}

/// Read the answer to a command: an OK packet, an ERR packet or a text result set.
async fn read_answer(stream: &mut TcpStream) -> Answer {
	let first = read_packet(stream).await;
	match first[0] {
		0x00 => Answer::Ok,
		0xff => {
			assert_eq!(first[3], b'#', "ERR packet carries a SQLSTATE");
			Answer::Err {
				code: u16::from_le_bytes([first[1], first[2]]),
				state: String::from_utf8_lossy(&first[4..9]).into_owned(),
				message: String::from_utf8_lossy(&first[9..]).into_owned(),
			}
		}
		columns => {
			for _ in 0..columns {
				read_packet(stream).await;
			}
			assert_eq!(read_packet(stream).await[0], 0xfe, "EOF after the column definitions");
			loop {
				let row = read_packet(stream).await;
				if row[0] == 0xfe && row.len() < 9 {
					return Answer::Rows;
				}
			}
		}
	}
}

async fn query(stream: &mut TcpStream, sql: &str) -> Answer {
	let mut payload = vec![COM_QUERY];
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;
	read_answer(stream).await
}

/// Run `sql`, which must succeed.
async fn run(stream: &mut TcpStream, sql: &str) {
	let answer = query(stream, sql).await;
	assert!(matches!(answer, Answer::Ok | Answer::Rows), "{sql}: {answer:?}");
}

/// Prepare `sql`, which has no parameters and no columns to describe, and return its id.
async fn prepare(stream: &mut TcpStream, sql: &str) -> u32 {
	let mut payload = vec![COM_STMT_PREPARE];
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;
	let reply = read_packet(stream).await;
	assert_eq!(reply[0], 0x00, "{sql}: {}", String::from_utf8_lossy(&reply));
	assert_eq!(u16::from_le_bytes([reply[5], reply[6]]), 0, "{sql}: columns");
	assert_eq!(u16::from_le_bytes([reply[7], reply[8]]), 0, "{sql}: parameters");
	u32::from_le_bytes([reply[1], reply[2], reply[3], reply[4]])
}

async fn execute(stream: &mut TcpStream, statement: u32) -> Answer {
	let mut payload = vec![COM_STMT_EXECUTE];
	payload.extend_from_slice(&statement.to_le_bytes());
	payload.push(CURSOR_TYPE_NO_CURSOR);
	payload.extend_from_slice(&1u32.to_le_bytes());
	write_packet(stream, 0, &payload).await;
	read_answer(stream).await
}

/// The table every test below writes to.
const SETUP: [&str; 2] = [
	"CREATE TABLE coded (id INT PRIMARY KEY, name VARCHAR(10) NOT NULL, email VARCHAR(50) UNIQUE, \
	 age INT)",
	"INSERT INTO coded (id, name, email, age) VALUES (1, 'a', 'a@x', 10)",
];

#[tokio::test]
async fn a_failed_statement_has_the_number_of_its_kind() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;
	for sql in SETUP {
		run(&mut stream, sql).await;
	}

	// (statement, error number, SQLSTATE), as MySQL 8.4 answers the same condition.
	let cases = [
		// A table that does not exist, one that does, and a column defined twice.
		("SELECT * FROM no_such_table", 1146, "42S02"),
		("CREATE TABLE coded (id INT)", 1050, "42S01"),
		("CREATE TABLE twice (id INT, id INT)", 1060, "42S21"),
		// Not SQL.
		("SELEC 1", 1064, "42000"),
		("SELECT 1 +", 1064, "42000"),
		// A key that is held already: the primary key and a UNIQUE column.
		("INSERT INTO coded (id, name) VALUES (1, 'b')", 1062, "23000"),
		("INSERT INTO coded (id, name, email) VALUES (2, 'b', 'a@x')", 1062, "23000"),
		// NOT NULL: written as NULL, left out, and a value of another type.
		("INSERT INTO coded (id, name) VALUES (3, NULL)", 1048, "23000"),
		("INSERT INTO coded (id) VALUES (4)", 1364, "HY000"),
		("INSERT INTO coded (id, name, age) VALUES (5, 'e', 'abc')", 1366, "HY000"),
		("UPDATE coded SET age = 'abc'", 1366, "HY000"),
		// A column the table does not have, and a table the statement does not name.
		("UPDATE coded SET nosuch = 1", 1054, "42S22"),
		("SELECT t9.id FROM coded", 1054, "42S22"),
		("SELECT * FROM coded ORDER BY 9", 1054, "42S22"),
		("SELECT * FROM coded GROUP BY 9", 1054, "42S22"),
		// Functions.
		("SELECT nosuchfn(1)", 1305, "42000"),
		("SELECT abs(1, 2)", 1582, "42000"),
		("SELECT row_number() FROM coded", 1064, "42000"),
		("SELECT * FROM coded WHERE row_number() OVER () > 1", 3593, "HY000"),
		("SELECT * FROM coded GROUP BY sum(age)", 1111, "HY000"),
		// Arithmetic and constructs the engine does not run.
		("SELECT 9223372036854775807 + 1", 1690, "22003"),
		("SELECT count(DISTINCT age) OVER () FROM coded", 1235, "42000"),
	];
	for (sql, code, state) in cases {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (code, state), "{sql}: {answer:?}");
		// A failure leaves the connection usable.
		let after = query(&mut stream, "SELECT 1").await;
		assert!(matches!(after, Answer::Rows), "{sql}: SELECT 1 after the error: {after:?}");
	}

	shutdown.cancel();
}

#[tokio::test]
async fn the_message_of_a_failed_statement_is_the_engines_text() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;
	for sql in SETUP {
		run(&mut stream, sql).await;
	}

	let answer =
		query(&mut stream, "INSERT INTO coded (id, name, email) VALUES (2, 'b', 'a@x')").await;
	let Answer::Err {
		message,
		..
	} = answer
	else {
		panic!("expected an error, got {answer:?}");
	};
	assert!(message.starts_with("Database index `"), "{message}");
	assert!(message.contains("already contains 'a@x'"), "{message}");

	let answer = query(&mut stream, "SELECT * FROM no_such_table").await;
	let Answer::Err {
		message,
		..
	} = answer
	else {
		panic!("expected an error, got {answer:?}");
	};
	assert_eq!(message, "The table 'no_such_table' does not exist");

	shutdown.cancel();
}

#[tokio::test]
async fn a_prepared_statement_that_fails_has_the_same_number() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;
	for sql in SETUP {
		run(&mut stream, sql).await;
	}

	for (sql, code, state) in [
		("SELECT * FROM no_such_table", 1146, "42S02"),
		("INSERT INTO coded (id, name) VALUES (1, 'b')", 1062, "23000"),
		("INSERT INTO coded (id, name) VALUES (3, NULL)", 1048, "23000"),
		("SELECT t9.id FROM coded", 1054, "42S22"),
	] {
		let statement = prepare(&mut stream, sql).await;
		let answer = execute(&mut stream, statement).await;
		assert_eq!(answer.code_and_state(), (code, state), "{sql}: {answer:?}");
	}

	shutdown.cancel();
}

#[tokio::test]
async fn a_user_who_may_not_write_has_the_number_of_a_denied_command() {
	let (addr, shutdown) = start_server().await;
	let mut root = connect(addr, "root").await;
	for sql in SETUP {
		run(&mut root, sql).await;
	}

	let mut viewer = connect(addr, "viewer").await;
	for sql in ["CREATE TABLE denied (id INT)", "DROP TABLE coded"] {
		let answer = query(&mut viewer, sql).await;
		assert_eq!(answer.code_and_state(), (1142, "42000"), "{sql}: {answer:?}");
	}
	// What the viewer may do still works.
	let answer = query(&mut viewer, "SELECT * FROM coded").await;
	assert!(matches!(answer, Answer::Rows), "{answer:?}");

	shutdown.cancel();
}

#[tokio::test]
async fn the_other_protocols_dialects_are_refused_under_one_number() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	for dialect in ["surrealql", "pgsql"] {
		let sql = format!("SET dialect = '{dialect}'");
		let answer = query(&mut stream, &sql).await;
		assert!(matches!(answer, Answer::Err { .. }), "{sql}: {answer:?}");
	}
	for (sql, code, state) in [
		("THROW 'boom'", 1064, "42000"),
		("SELEC 1", 1064, "42000"),
		("SELECT * FROM no_such_table", 1146, "42S02"),
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (code, state), "{sql}: {answer:?}");
	}

	shutdown.cancel();
}

/// What a client wrote in a statement must not choose the number of the error the statement
/// fails with: each failure below is one of the same few kinds whatever text the client put in
/// its value, its record id or its names, including the words of other errors.
#[tokio::test]
async fn text_the_client_wrote_cannot_choose_the_number() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;
	for sql in SETUP {
		run(&mut stream, sql).await;
	}

	let phrases = [
		"division by zero",
		"already contains",
		"duplicate key",
		"timed out",
		"conflict",
		"parse error",
		"unexpected token",
		"does not exist",
		"but found `NULL`",
		"MySQL SELECT lowering error: bigint out of range",
		// Strings that spell the values a NOT NULL column refuses.
		"NULL",
		"NONE",
	];
	for (i, phrase) in phrases.iter().enumerate() {
		let id = 100 + i;
		// A string written to an INT column.
		let sql = format!("INSERT INTO coded (id, name, age) VALUES ({id}, 'x', '{phrase}')");
		let answer = query(&mut stream, &sql).await;
		assert_eq!(answer.code_and_state(), (1366, "HY000"), "{sql}: {answer:?}");

		// A string used as the record id, which the engine names in its message.
		let sql = format!("INSERT INTO coded (id, name) VALUES ('{phrase}', 'x')");
		let answer = query(&mut stream, &sql).await;
		assert_eq!(answer.code_and_state(), (1366, "HY000"), "{sql}: {answer:?}");
	}

	// A table that carries the words of another error is still a missing table.
	for phrase in phrases {
		let sql = format!("SELECT * FROM `{}`", phrase.replace('`', ""));
		let answer = query(&mut stream, &sql).await;
		assert_eq!(answer.code_and_state(), (1146, "42S02"), "{sql}: {answer:?}");
	}

	shutdown.cancel();
}

#[tokio::test]
async fn foreign_key_ddl_and_violations_report_mysql_numbers() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	run(&mut stream, "CREATE TABLE customer (id INT PRIMARY KEY, name VARCHAR(40) NOT NULL)").await;
	run(
		&mut stream,
		"CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, reviewer_id INT, \
		 FOREIGN KEY (customer_id) REFERENCES customer (id), \
		 FOREIGN KEY (reviewer_id) REFERENCES customer (id) ON DELETE SET NULL)",
	)
	.await;
	run(&mut stream, "INSERT INTO customer (id, name) VALUES (1, 'Ada'), (2, 'Grace')").await;
	run(&mut stream, "INSERT INTO orders (id, customer_id, reviewer_id) VALUES (10, 1, 2)").await;

	// Missing parent row on INSERT and UPDATE -> ER_NO_REFERENCED_ROW_2 (1452, 23000).
	for sql in [
		"INSERT INTO orders (id, customer_id) VALUES (11, 99)",
		"UPDATE orders SET customer_id = 99 WHERE id = 10",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1452, "23000"), "{sql}: {answer:?}");
	}

	// Deleting a referenced parent with ON DELETE NO ACTION / RESTRICT -> ER_ROW_IS_REFERENCED_2
	// (1451, 23000).
	let answer = query(&mut stream, "DELETE FROM customer WHERE id = 1").await;
	assert_eq!(answer.code_and_state(), (1451, "23000"), "{answer:?}");

	// Deleting the ON DELETE SET NULL parent succeeds.
	run(&mut stream, "DELETE FROM customer WHERE id = 2").await;

	// ALTER TABLE ADD FOREIGN KEY and DROP FOREIGN KEY.
	run(&mut stream, "CREATE TABLE shipment (id INT PRIMARY KEY, order_id INT, backup_order INT)")
		.await;
	run(&mut stream, "INSERT INTO shipment (id, order_id, backup_order) VALUES (1, 10, NULL)")
		.await;
	run(
		&mut stream,
		"ALTER TABLE shipment ADD CONSTRAINT shipment_order_id_fkey FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE CASCADE",
	)
	.await;
	run(&mut stream, "ALTER TABLE shipment ADD FOREIGN KEY (backup_order) REFERENCES orders (id)")
		.await;

	// Unknown foreign key on DROP FOREIGN KEY -> ER_CANT_DROP_FIELD_OR_KEY (1091, 42000).
	let answer = query(&mut stream, "ALTER TABLE shipment DROP FOREIGN KEY no_such_fk").await;
	assert_eq!(answer.code_and_state(), (1091, "42000"), "{answer:?}");

	// A key the statement leaves unnamed is named as MySQL generates it, `table_ibfk_N`; the
	// `table_column_fkey` name of other dialects is none of the table.
	let answer =
		query(&mut stream, "ALTER TABLE shipment DROP FOREIGN KEY shipment_backup_order_fkey")
			.await;
	assert_eq!(answer.code_and_state(), (1091, "42000"), "{answer:?}");

	// A key over a column the table does not declare is ER_KEY_COLUMN_DOES_NOT_EXITS (1072, 42000).
	for sql in [
		"ALTER TABLE shipment ADD FOREIGN KEY (no_such_column) REFERENCES orders (id)",
		"CREATE TABLE ghost (id INT PRIMARY KEY, FOREIGN KEY (no_such_column) REFERENCES orders (id))",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1072, "42000"), "{sql}: {answer:?}");
	}

	// A table that is not there is ER_NO_SUCH_TABLE (1146, 42S02).
	for sql in [
		"ALTER TABLE nowhere DROP FOREIGN KEY nowhere_x_fkey",
		"ALTER TABLE nowhere ADD FOREIGN KEY (x) REFERENCES orders (id)",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1146, "42S02"), "{sql}: {answer:?}");
	}

	// Dropping the foreign keys by their names succeeds; afterwards orphan writes succeed.
	run(&mut stream, "ALTER TABLE shipment DROP FOREIGN KEY shipment_order_id_fkey").await;
	run(&mut stream, "ALTER TABLE shipment DROP CONSTRAINT shipment_ibfk_1").await;
	// A constraint keeps the name its statement gave it: it is dropped by that name and by no
	// other, whether the key was declared by CREATE TABLE or added by ALTER TABLE.
	run(
		&mut stream,
		"CREATE TABLE named (id INT PRIMARY KEY, c INT, CONSTRAINT FK_declared FOREIGN KEY (c) REFERENCES customer (id))",
	)
	.await;
	run(
		&mut stream,
		"ALTER TABLE shipment ADD CONSTRAINT FK_added FOREIGN KEY (backup_order) REFERENCES orders (id)",
	)
	.await;
	for sql in [
		"ALTER TABLE named DROP FOREIGN KEY named_ibfk_1",
		"ALTER TABLE named DROP FOREIGN KEY named_c_fkey",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1091, "42000"), "{sql}: {answer:?}");
	}
	run(&mut stream, "ALTER TABLE named DROP FOREIGN KEY FK_declared").await;
	run(&mut stream, "ALTER TABLE shipment DROP CONSTRAINT FK_added").await;

	run(&mut stream, "INSERT INTO shipment (id, order_id, backup_order) VALUES (2, 999, 888)")
		.await;

	// A name that the engine cannot hold in a constraint's message is refused, not changed
	// (ER_NOT_SUPPORTED_YET, 1235, 42000).
	for sql in [
		"CREATE TABLE quoted (id INT PRIMARY KEY, c INT, CONSTRAINT `a\"b` FOREIGN KEY (c) REFERENCES customer (id))",
		"ALTER TABLE shipment ADD CONSTRAINT `a\"b` FOREIGN KEY (backup_order) REFERENCES orders (id)",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1235, "42000"), "{sql}: {answer:?}");
	}

	// Every ON UPDATE action is accepted: an update of the parent's key is refused, so none of
	// them has an update to follow.
	for (table, action) in [
		("onup_cascade", "CASCADE"),
		("onup_set_null", "SET NULL"),
		("onup_restrict", "RESTRICT"),
		("onup", "NO ACTION"),
	] {
		run(
			&mut stream,
			&format!(
				"CREATE TABLE {table} (id INT PRIMARY KEY, c INT, FOREIGN KEY (c) REFERENCES \
				 customer (id) ON UPDATE {action})"
			),
		)
		.await;
	}
	run(&mut stream, "CREATE TABLE onup_alter (id INT PRIMARY KEY, c INT)").await;
	run(
		&mut stream,
		"ALTER TABLE onup_alter ADD FOREIGN KEY (c) REFERENCES customer (id) ON UPDATE SET NULL",
	)
	.await;

	// A key over columns the target lacks, and one no unique key of the target serves, are
	// refused as MySQL refuses them: ER_FK_NO_COLUMN_PARENT (3734, HY000) and
	// ER_FK_NO_UNIQUE_INDEX_PARENT (6125, HY000).
	for (sql, number) in [
		("CREATE TABLE comp (a INT, b INT, FOREIGN KEY (a, b) REFERENCES customer (a, b))", 3734),
		(
			"ALTER TABLE shipment ADD FOREIGN KEY (order_id, backup_order) REFERENCES orders (id, customer_id)",
			6125,
		),
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (number, "HY000"), "{sql}: {answer:?}");
	}

	shutdown.cancel();
}

#[tokio::test]
async fn a_foreign_key_over_several_columns_reports_mysql_numbers() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	run(
		&mut stream,
		"CREATE TABLE sku (id INT PRIMARY KEY, region INT NOT NULL, code VARCHAR(10) NOT NULL, \
		 UNIQUE KEY sku_region_code (region, code))",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE stock (id INT PRIMARY KEY, region INT, code VARCHAR(10), qty INT, \
		 CONSTRAINT stock_sku FOREIGN KEY (region, code) REFERENCES sku (region, code) \
		 ON DELETE CASCADE)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE restricted (id INT PRIMARY KEY, region INT, code VARCHAR(10), \
		 CONSTRAINT restricted_sku FOREIGN KEY (region, code) REFERENCES sku (region, code))",
	)
	.await;
	run(&mut stream, "INSERT INTO sku (id, region, code) VALUES (1, 1, 'a'), (2, 2, 'b')").await;
	run(&mut stream, "INSERT INTO stock (id, region, code, qty) VALUES (1, 1, 'a', 5)").await;
	// A NULL column is not checked.
	run(&mut stream, "INSERT INTO stock (id, region, code, qty) VALUES (2, NULL, 'z', 5)").await;

	// ER_NO_REFERENCED_ROW_2 (1452, 23000).
	for sql in [
		"INSERT INTO stock (id, region, code, qty) VALUES (3, 9, 'z', 1)",
		"UPDATE stock SET code = 'q' WHERE id = 1",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1452, "23000"), "{sql}: {answer:?}");
		// The text is the engine's, without the name of the event that carried it.
		let Answer::Err {
			message,
			..
		} = &answer
		else {
			panic!("expected an error, got {answer:?}");
		};
		assert_eq!(
			message,
			"An error occurred: insert or update on table \"stock\" violates foreign key \
			 constraint \"stock_sku\"",
			"{sql}"
		);
	}

	// ER_ROW_IS_REFERENCED_2 (1451, 23000) for the key that has no action, while a row refers to
	// the row; the key that cascades takes its rows along.
	run(&mut stream, "INSERT INTO restricted (id, region, code) VALUES (1, 2, 'b')").await;
	let answer = query(&mut stream, "DELETE FROM sku WHERE id = 2").await;
	assert_eq!(answer.code_and_state(), (1451, "23000"), "{answer:?}");
	let Answer::Err {
		message,
		..
	} = &answer
	else {
		panic!("expected an error, got {answer:?}");
	};
	assert_eq!(
		message,
		"An error occurred: update or delete on table \"sku\" violates foreign key constraint \
		 \"restricted_sku\" on table \"restricted\"",
	);
	run(&mut stream, "DELETE FROM sku WHERE id = 1").await;
	// The row of `stock` that named the deleted row is gone, so its key is free again.
	run(&mut stream, "INSERT INTO stock (id, region, code, qty) VALUES (1, 2, 'b', 1)").await;

	// The columns and indexes the keys rely on are kept: ER_FK_COLUMN_CANNOT_DROP (1828),
	// ER_FK_COLUMN_CANNOT_DROP_CHILD (1829) and ER_DROP_INDEX_FK (1553).
	for (sql, number) in [
		("ALTER TABLE stock DROP COLUMN code", 1828),
		("ALTER TABLE sku DROP COLUMN code", 1829),
		("ALTER TABLE sku DROP INDEX sku_region_code", 1553),
		("ALTER TABLE stock MODIFY COLUMN code INT", 3780),
		("DROP TABLE sku", 3730),
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (number, "HY000"), "{sql}: {answer:?}");
	}

	// Dropping the key by its name lifts the check.
	run(&mut stream, "ALTER TABLE stock DROP FOREIGN KEY stock_sku").await;
	run(&mut stream, "INSERT INTO stock (id, region, code, qty) VALUES (3, 9, 'z', 1)").await;

	shutdown.cancel();
}

#[tokio::test]
async fn a_table_a_foreign_key_refers_to_is_not_dropped_while_keys_are_enforced() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	run(&mut stream, "CREATE TABLE parent (id INT PRIMARY KEY)").await;
	run(
		&mut stream,
		"CREATE TABLE child (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES parent (id))",
	)
	.await;

	// ER_FK_CANNOT_DROP_PARENT while the session enforces keys; the drop goes through once it
	// does not.
	let answer = query(&mut stream, "DROP TABLE parent").await;
	assert_eq!(answer.code_and_state(), (3730, "HY000"), "{answer:?}");
	run(&mut stream, "SET foreign_key_checks = 0").await;
	run(&mut stream, "DROP TABLE parent").await;
	run(&mut stream, "SET foreign_key_checks = 1").await;
	run(&mut stream, "DROP TABLE child").await;

	shutdown.cancel();
}

#[tokio::test]
async fn foreign_key_checks_refuses_the_values_mysql_refuses() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	// ER_WRONG_VALUE_FOR_VAR: a quoted text is a value only as 'on' or 'off', a number only as 0
	// or 1, and whitespace is no part of a value.
	for value in ["' 0 '", "'1'", "'default'", "2", "-1", "NULL", "maybe"] {
		let answer = query(&mut stream, &format!("SET foreign_key_checks = {value}")).await;
		assert_eq!(answer.code_and_state(), (1231, "42000"), "{value}: {answer:?}");
	}
	// ER_WRONG_TYPE_FOR_VAR for a number with a fraction.
	let answer = query(&mut stream, "SET foreign_key_checks = 1.5").await;
	assert_eq!(answer.code_and_state(), (1232, "42000"), "{answer:?}");
	for value in ["0", "1", "OFF", "on", "true", "FALSE", "DEFAULT", "'on'", "\"OFF\""] {
		run(&mut stream, &format!("SET foreign_key_checks = {value}")).await;
	}

	// A refused value changes nothing: the session still does not enforce keys.
	run(&mut stream, "CREATE TABLE parent (id INT PRIMARY KEY)").await;
	run(
		&mut stream,
		"CREATE TABLE child (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES parent (id))",
	)
	.await;
	run(&mut stream, "SET foreign_key_checks = 0").await;
	let answer = query(&mut stream, "SET foreign_key_checks = 'bad'").await;
	assert_eq!(answer.code_and_state(), (1231, "42000"), "{answer:?}");
	run(&mut stream, "DROP TABLE parent").await;

	shutdown.cancel();
}

#[tokio::test]
async fn a_key_to_a_missing_table_and_an_unknown_constraint_report_mysql_numbers() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	// ER_FK_CANNOT_OPEN_PARENT, and ER_CONSTRAINT_NOT_FOUND for a constraint that no table
	// carries. A database that holds no table cannot tell a table that is missing from one not
	// created yet, so it holds one.
	run(&mut stream, "CREATE TABLE plain (id INT, a INT, b INT)").await;
	let answer = query(
		&mut stream,
		"CREATE TABLE orphan (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES nowhere (id))",
	)
	.await;
	assert_eq!(answer.code_and_state(), (1824, "HY000"), "{answer:?}");
	let answer = query(&mut stream, "ALTER TABLE plain DROP CONSTRAINT no_such_constraint").await;
	assert_eq!(answer.code_and_state(), (3940, "HY000"), "{answer:?}");

	shutdown.cancel();
}

#[tokio::test]
async fn a_primary_key_over_null_is_refused_with_the_number_of_the_reference() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	// A primary key over a column that holds NULL (ER_INVALID_USE_OF_NULL), and over one that
	// does not, which then refuses NULL (ER_BAD_NULL_ERROR).
	run(&mut stream, "CREATE TABLE plain (id INT, a INT, b INT)").await;
	run(&mut stream, "INSERT INTO plain (id, a, b) VALUES (1, 10, NULL)").await;
	let answer = query(&mut stream, "ALTER TABLE plain ADD PRIMARY KEY (b)").await;
	assert_eq!(answer.code_and_state(), (1138, "22004"), "{answer:?}");
	run(&mut stream, "ALTER TABLE plain ADD PRIMARY KEY (a)").await;
	let answer = query(&mut stream, "UPDATE plain SET a = NULL WHERE id = 1").await;
	assert_eq!(answer.code_and_state(), (1048, "23000"), "{answer:?}");
	// A row written without the primary key of the table has no default to take
	// (ER_NO_DEFAULT_FOR_FIELD); a NULL written is still 1048.
	let answer = query(&mut stream, "INSERT INTO plain (id, b) VALUES (3, 1)").await;
	assert_eq!(answer.code_and_state(), (1364, "HY000"), "{answer:?}");
	let answer = query(&mut stream, "INSERT INTO plain (id, a, b) VALUES (4, NULL, 1)").await;
	assert_eq!(answer.code_and_state(), (1048, "23000"), "{answer:?}");

	shutdown.cancel();
}

#[tokio::test]
async fn a_column_a_derived_table_lacks_is_refused_with_er_bad_field_error() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	run(&mut stream, "CREATE TABLE plain (id INT, a INT)").await;
	let answer = query(&mut stream, "SELECT s.nope FROM (SELECT a FROM plain) s").await;
	assert_eq!(answer.code_and_state(), (1054, "42S22"), "{answer:?}");
	// An item without an alias is named by its text, which is not the name asked for.
	for sql in [
		"SELECT s.nope FROM (SELECT a + 1 FROM plain) s",
		"SELECT s.nope FROM (SELECT count(*) FROM plain) s",
	] {
		let answer = query(&mut stream, sql).await;
		assert_eq!(answer.code_and_state(), (1054, "42S22"), "{sql}: {answer:?}");
	}

	shutdown.cancel();
}

#[tokio::test]
async fn an_insert_select_over_an_aggregate_or_a_window_writes_the_rows_the_query_yields() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr, "root").await;

	run(&mut stream, "CREATE TABLE plain (id INT, a INT)").await;
	run(&mut stream, "INSERT INTO plain (id, a) SELECT 7, count(*) FROM plain").await;
	run(
		&mut stream,
		"INSERT INTO plain (id, a) SELECT 8 + row_number() OVER (ORDER BY id), id FROM plain",
	)
	.await;
	// A column count that differs from the query's is refused as MySQL refuses it.
	let answer =
		query(&mut stream, "INSERT INTO plain (id) SELECT id, a FROM plain ORDER BY id").await;
	assert_eq!(answer.code_and_state(), (1136, "21S01"), "{answer:?}");

	shutdown.cancel();
}
