//! The table the SQL front ends keep their metadata rows in, over the MySQL wire: a statement that
//! names it is answered by `ER_DBACCESS_DENIED_ERROR` (1044, `42000`) whether or not the table
//! exists yet, and the listings leave it out.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use surrealdb_core::channel::bounded;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

/// Starts a server on an in-memory datastore with the root user `root`/`root`, and the database
/// users of `test/test` that `setup` defines.
async fn start_test_mysql_server(setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	start_on(&ds, setup).await
}

/// Starts a server on `ds`, as [`start_test_mysql_server`] does.
async fn start_on(ds: &Arc<Datastore>, setup: &str) -> (std::net::SocketAddr, CancellationToken) {
	ds.run(surrealdb_core::kvs::QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER;",
		&Session::owner(),
	))
	.await
	.expect("Failed to define root user");
	if !setup.is_empty() {
		ds.run(surrealdb_core::kvs::QueryRequest::new(
			setup,
			&Session::owner().with_ns("test").with_db("test"),
		))
		.await
		.expect("Failed to run the setup");
	}
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr =
		"127.0.0.1:0".parse().expect("Failed to parse socket address");
	let addr = surrealdb_mywire::start(
		bind_addr,
		Arc::clone(ds),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("Failed to start mywire server");
	(addr, shutdown)
}

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("Failed to read header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("Failed to read payload");
	payload
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("Failed to write packet header");
	stream.write_all(payload).await.expect("Failed to write packet payload");
}

/// Connects as `user` to `test/test`, announcing multi-statement and multi-result support, the
/// capabilities under which a client reads one result per statement.
async fn connect_as(addr: std::net::SocketAddr, user: &str, password: &str) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("Failed to connect to MySQL server");

	// The salt is split in two around the capability flags, charset and status flags of the
	// HandshakeV10 packet.
	let handshake = read_packet(&mut stream).await;
	assert_eq!(handshake[0], 10, "Protocol version should be 10 (HandshakeV10)");
	let mut pos = 1;
	while handshake[pos] != 0 {
		pos += 1;
	}
	pos += 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&handshake[pos..pos + 8]);
	pos += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..].copy_from_slice(&handshake[pos..pos + 12]);

	let caps: u32 = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_PLUGIN_AUTH
		| CLIENT_MULTI_STATEMENTS
		| CLIENT_MULTI_RESULTS;
	let mut resp = Vec::new();
	resp.extend_from_slice(&caps.to_le_bytes());
	resp.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	resp.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	resp.extend_from_slice(&[0u8; 23]);
	resp.extend_from_slice(user.as_bytes());
	resp.push(0);
	resp.push(20);
	resp.extend_from_slice(&compute_mysql_native_password_scramble(password, &salt));
	resp.extend_from_slice(b"test/test\0");
	resp.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &resp).await;

	let mut reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		// AuthSwitchRequest to mysql_clear_password.
		write_packet(&mut stream, 3, format!("{password}\0").as_bytes()).await;
		reply = read_packet(&mut stream).await;
	}
	assert_eq!(reply[0], OK_HEADER, "the handshake should end with an OK packet");
	stream
}

async fn connect_as_root(addr: std::net::SocketAddr) -> TcpStream {
	connect_as(addr, "root", "root").await
}

async fn send_query(stream: &mut TcpStream, sql: &str) {
	let mut query = vec![COM_QUERY];
	query.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &query).await;
}

/// What the server answers to one statement.
#[derive(Debug)]
enum Answer {
	/// An OK packet.
	Ok,
	/// An ERR packet with its error number, its SQLSTATE and its message.
	Err(u16, String, String),
	/// A result set, as the text of its rows.
	Rows(String),
}

async fn read_answer(stream: &mut TcpStream) -> Answer {
	let first = read_packet(stream).await;
	match first[0] {
		OK_HEADER => Answer::Ok,
		ERR_HEADER => Answer::Err(
			u16::from_le_bytes([first[1], first[2]]),
			String::from_utf8_lossy(&first[4..9]).into_owned(),
			String::from_utf8_lossy(&first[9..]).into_owned(),
		),
		columns => {
			// The column definitions and their end.
			for _ in 0..=columns {
				read_packet(stream).await;
			}
			let mut rows = String::new();
			loop {
				let row = read_packet(stream).await;
				if row[0] == 0xfe && row.len() < 9 {
					break;
				}
				rows.push_str(&String::from_utf8_lossy(&row));
				rows.push('\n');
			}
			Answer::Rows(rows)
		}
	}
}

async fn answer_of(stream: &mut TcpStream, sql: &str) -> Answer {
	send_query(stream, sql).await;
	read_answer(stream).await
}

/// The state of the connection after an answer: `SELECT 1` is answered by its own result set.
async fn assert_ready_for_next_statement(stream: &mut TcpStream, after: &str) {
	send_query(stream, "SELECT 1").await;
	let next = read_packet(stream).await;
	assert_eq!(next, [1], "{after} left a second answer behind: {next:?}");
	for _ in 0..4 {
		read_packet(stream).await;
	}
}

/// Runs `sql`, which must be answered by `ER_DBACCESS_DENIED_ERROR`.
async fn assert_denied(stream: &mut TcpStream, sql: &str) {
	match answer_of(stream, sql).await {
		Answer::Err(number, state, message) => {
			assert_eq!((number, state.as_str()), (1044, "42000"), "{sql}: {message}");
			assert!(message.contains("__sql_metadata"), "{sql}: {message}");
		}
		answer @ (Answer::Ok | Answer::Rows(_)) => panic!("{sql} should be denied, got {answer:?}"),
	}
	assert_ready_for_next_statement(stream, sql).await;
}

/// Runs `sql`, which must be answered by an error of some kind: `CREATE TABLE ... LIKE` is a
/// statement this dialect does not parse at all.
async fn assert_refused(stream: &mut TcpStream, sql: &str) {
	match answer_of(stream, sql).await {
		Answer::Err(..) => {}
		answer @ (Answer::Ok | Answer::Rows(_)) => {
			panic!("{sql} should be refused, got {answer:?}")
		}
	}
	assert_ready_for_next_statement(stream, sql).await;
}

/// Checks that `SHOW` of the table of the metadata rows is answered as `SHOW` of a table that does
/// not exist is, in everything but the name.
async fn assert_shown_as_missing(stream: &mut TcpStream, what: &str) {
	let mut answers = Vec::new();
	for table in ["__sql_metadata", "md_missing"] {
		let sql = format!("{what} {table}");
		match answer_of(stream, &sql).await {
			Answer::Err(number, state, message) => {
				answers.push((number, state, message.replace(table, "<table>")))
			}
			answer @ (Answer::Ok | Answer::Rows(_)) => panic!("{sql} should fail, got {answer:?}"),
		}
		assert_ready_for_next_statement(stream, &sql).await;
	}
	assert_eq!(answers[0], answers[1], "{what}");
}

/// The text of the rows that `sql` selects.
async fn rows_of(stream: &mut TcpStream, sql: &str) -> String {
	match answer_of(stream, sql).await {
		Answer::Rows(rows) => rows,
		answer @ (Answer::Ok | Answer::Err(..)) => {
			panic!("{sql} should return rows, got {answer:?}")
		}
	}
}

const DENIED: [&str; 17] = [
	"SELECT * FROM __sql_metadata",
	"SELECT * FROM `__sql_metadata`",
	"SELECT * FROM test.__sql_metadata",
	"INSERT INTO __sql_metadata (kind) VALUES ('x')",
	"UPDATE __sql_metadata SET kind = 'x'",
	"DELETE FROM __sql_metadata",
	"TRUNCATE TABLE __sql_metadata",
	"DROP TABLE __sql_metadata",
	"DROP TABLE IF EXISTS __sql_metadata",
	"ALTER TABLE __sql_metadata ADD COLUMN c INT",
	"ALTER TABLE md_plain RENAME TO __sql_metadata",
	"CREATE TABLE __sql_metadata (id INT)",
	"CREATE TABLE IF NOT EXISTS __sql_metadata (id INT)",
	"CREATE INDEX i ON __sql_metadata (kind)",
	"CREATE VIEW __sql_metadata AS SELECT id FROM md_plain",
	"CREATE VIEW md_v AS SELECT * FROM __sql_metadata",
	"CREATE TABLE md_child (id INT, m INT, FOREIGN KEY (m) REFERENCES __sql_metadata (id))",
];

#[tokio::test]
async fn test_mywire_the_metadata_table_is_denied_before_it_exists() {
	let (addr, shutdown) = start_test_mysql_server(
		"DEFINE TABLE md_plain SCHEMAFULL; DEFINE FIELD id ON md_plain TYPE int;",
	)
	.await;
	let mut stream = connect_as_root(addr).await;
	for sql in DENIED {
		assert_denied(&mut stream, sql).await;
	}
	assert_refused(&mut stream, "CREATE TABLE md_copy LIKE __sql_metadata").await;
	for what in ["SHOW COLUMNS FROM", "SHOW INDEX FROM", "SHOW CREATE TABLE"] {
		assert_shown_as_missing(&mut stream, what).await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_the_metadata_table_is_denied_and_not_listed_once_it_exists() {
	let (addr, shutdown) = start_test_mysql_server(
		"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE;
		 DEFINE TABLE md_plain SCHEMAFULL; DEFINE FIELD id ON md_plain TYPE int;",
	)
	.await;
	let mut stream = connect_as_root(addr).await;
	for sql in DENIED {
		assert_denied(&mut stream, sql).await;
	}
	assert_refused(&mut stream, "CREATE TABLE md_copy LIKE __sql_metadata").await;
	for what in ["SHOW COLUMNS FROM", "SHOW INDEX FROM", "SHOW CREATE TABLE"] {
		assert_shown_as_missing(&mut stream, what).await;
	}
	let tables = rows_of(&mut stream, "SHOW TABLES").await;
	assert!(tables.contains("md_plain"), "{tables}");
	assert!(!tables.contains("__sql_metadata"), "{tables}");
	shutdown.cancel();
}

/// Runs `sql`, which must be answered by an OK packet.
async fn assert_ok(stream: &mut TcpStream, sql: &str) {
	match answer_of(stream, sql).await {
		Answer::Ok => {}
		answer @ (Answer::Err(..) | Answer::Rows(_)) => panic!("{sql} should succeed: {answer:?}"),
	}
}

/// Runs `sql`, which must be answered by the error number `number`.
async fn assert_error(stream: &mut TcpStream, sql: &str, number: u16) {
	match answer_of(stream, sql).await {
		Answer::Err(got, _, message) => assert_eq!(got, number, "{sql}: {message}"),
		answer @ (Answer::Ok | Answer::Rows(_)) => panic!("{sql} should fail: {answer:?}"),
	}
}

/// The ids of the rows of the metadata table, as SurrealQL writes them; none when the table is not
/// there.
async fn metadata_ids(ds: &Datastore) -> Vec<String> {
	let session = Session::owner().with_ns("test").with_db("test");
	let responses = ds
		.execute(
			"SELECT VALUE <string>id FROM __sql_metadata WHERE kind != 'column-order' ORDER BY id",
			&session,
			None,
		)
		.await
		.expect("the query runs");
	match responses.into_iter().next().map(|response| response.result) {
		Some(Ok(surrealdb_types::Value::Array(ids))) => ids
			.iter()
			.map(|id| {
				if let surrealdb_types::Value::String(text) = id {
					text.clone()
				} else {
					panic!("an id is not text: {id:?}")
				}
			})
			.collect(),
		Some(Ok(other)) => panic!("the ids are not a list: {other:?}"),
		Some(Err(_)) | None => Vec::new(),
	}
}

/// The names of the foreign keys `information_schema` lists for `md_child`.
async fn foreign_keys(stream: &mut TcpStream) -> String {
	rows_of(
		stream,
		"SELECT constraint_name FROM information_schema.table_constraints \
		 WHERE table_name = 'md_child' AND constraint_type = 'FOREIGN KEY'",
	)
	.await
}

#[tokio::test]
async fn test_mywire_the_rows_of_a_foreign_key_follow_the_ddl_and_never_outlive_their_event() {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	let (addr, shutdown) = start_on(&ds, "").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok(
		&mut stream,
		"CREATE TABLE md_parent (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL, \
		 UNIQUE KEY uq_parent (a, b))",
	)
	.await;
	assert_ok(&mut stream, "CREATE TABLE md_child (id INT PRIMARY KEY, x INT, y INT)").await;
	assert!(metadata_ids(&ds).await.is_empty(), "no table before a feature needs one");

	let add = "ALTER TABLE md_child ADD CONSTRAINT fk_child FOREIGN KEY (x, y) \
	           REFERENCES md_parent (a, b) ON DELETE CASCADE";
	assert_ok(&mut stream, add).await;
	assert_eq!(
		metadata_ids(&ds).await,
		["__sql_metadata:['event', 'md_child', 'fk_child']"],
		"MySQL lists the index of the key, so no row hides it"
	);
	assert!(foreign_keys(&mut stream).await.contains("fk_child"));
	assert_error(&mut stream, "INSERT INTO md_child (id, x, y) VALUES (1, 5, 5)", 1452).await;

	assert_ok(&mut stream, "ALTER TABLE md_child DROP FOREIGN KEY fk_child").await;
	assert!(metadata_ids(&ds).await.is_empty(), "dropping a key removes its row");
	assert!(!foreign_keys(&mut stream).await.contains("fk_child"));
	assert_ok(&mut stream, add).await;
	assert_ok(&mut stream, "DROP TABLE md_child").await;
	assert!(metadata_ids(&ds).await.is_empty(), "dropping a table removes its rows");

	// An event removed outside the SQL front end leaves its row, which describes nothing; a key
	// the SQL front end defines under the same name does not inherit it.
	assert_ok(&mut stream, "CREATE TABLE md_child (id INT PRIMARY KEY, x INT, y INT)").await;
	assert_ok(&mut stream, add).await;
	let session = Session::owner().with_ns("test").with_db("test");
	for response in ds
		.execute(
			"REMOVE EVENT fk_child ON md_child; \
			 REMOVE EVENT `fk_ref:8:md_child:fk_child` ON md_parent",
			&session,
			None,
		)
		.await
		.expect("the removal runs")
	{
		response.result.expect("the removal succeeds");
	}
	assert_eq!(metadata_ids(&ds).await.len(), 1, "a removal in SurrealQL leaves the row");
	assert!(!foreign_keys(&mut stream).await.contains("fk_child"));
	assert_ok(
		&mut stream,
		"ALTER TABLE md_child ADD CONSTRAINT fk_child FOREIGN KEY (x, y) \
		 REFERENCES md_parent (a, b) ON DELETE SET NULL",
	)
	.await;
	assert_eq!(metadata_ids(&ds).await.len(), 1);
	assert!(foreign_keys(&mut stream).await.contains("fk_child"));
	let rules = rows_of(
		&mut stream,
		"SELECT delete_rule FROM information_schema.referential_constraints \
		 WHERE constraint_name = 'fk_child'",
	)
	.await;
	assert!(rules.contains("SET NULL"), "the new key, not the old one: {rules}");
	shutdown.cancel();
}

/// The cells of one row of a text result set: a length-encoded string each, `None` for `NULL`.
fn cells_of(row: &[u8]) -> Vec<Option<String>> {
	let mut cells = Vec::new();
	let mut at = 0;
	while at < row.len() {
		if row[at] == 0xfb {
			cells.push(None);
			at += 1;
		} else {
			let length = usize::from(row[at]);
			cells.push(Some(String::from_utf8_lossy(&row[at + 1..at + 1 + length]).into_owned()));
			at += 1 + length;
		}
	}
	cells
}

/// The rows `sql` selects, as cells, for a result set of fewer than 251 columns and cells.
async fn table_of(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	send_query(stream, sql).await;
	let columns = read_packet(stream).await;
	assert!(columns[0] < 0xfb && columns[0] != OK_HEADER && columns[0] != ERR_HEADER, "{sql}");
	for _ in 0..=columns[0] {
		read_packet(stream).await;
	}
	let mut rows = Vec::new();
	loop {
		let row = read_packet(stream).await;
		if row[0] == 0xfe && row.len() < 9 {
			break;
		}
		rows.push(cells_of(&row));
	}
	rows
}

/// What `SHOW INDEX` lists for `md_doc`: the key name, the position in the key, the column and
/// the collation of each row.
async fn listed_indexes(stream: &mut TcpStream) -> Vec<(String, String, String, Option<String>)> {
	table_of(stream, "SHOW INDEX FROM md_doc")
		.await
		.into_iter()
		.map(|cells| {
			let text = |at: usize| cells[at].clone().unwrap_or_default();
			(text(2), text(3), text(4), cells[5].clone())
		})
		.collect()
}

fn listed(
	key: &str,
	position: &str,
	column: &str,
	collation: Option<&str>,
) -> (String, String, String, Option<String>) {
	(key.to_owned(), position.to_owned(), column.to_owned(), collation.map(str::to_owned))
}

#[tokio::test]
async fn test_mywire_the_rows_of_a_fulltext_index_follow_the_ddl_and_never_outlive_their_index() {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	let (addr, shutdown) = start_on(&ds, "").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok(
		&mut stream,
		"CREATE TABLE md_doc (id INT PRIMARY KEY, title VARCHAR(50), body TEXT, \
		 FULLTEXT KEY md_ft (title, body))",
	)
	.await;
	assert_eq!(
		metadata_ids(&ds).await,
		[
			"__sql_metadata:['index', 'md_doc', 'md_ft']",
			"__sql_metadata:['index', 'md_doc', 'md_ft__2']"
		],
		"one row for each engine index that holds a column"
	);
	assert_eq!(
		listed_indexes(&mut stream).await,
		[
			listed("PRIMARY", "1", "id", Some("A")),
			listed("md_ft", "1", "title", None),
			listed("md_ft", "2", "body", None),
		],
		"the members are listed as the one index they hold"
	);

	assert_ok(&mut stream, "DROP INDEX md_ft ON md_doc").await;
	assert!(metadata_ids(&ds).await.is_empty(), "dropping the index removes every row");
	assert_ok(&mut stream, "ALTER TABLE md_doc ADD FULLTEXT KEY md_ft2 (title)").await;
	assert_eq!(metadata_ids(&ds).await, ["__sql_metadata:['index', 'md_doc', 'md_ft2']"]);
	assert_ok(&mut stream, "DROP TABLE md_doc").await;
	assert!(metadata_ids(&ds).await.is_empty(), "dropping a table removes its rows");

	// A plain index created under the name of a member whose index was removed outside the SQL
	// front end does not inherit its row, and is listed as the plain index it is.
	assert_ok(
		&mut stream,
		"CREATE TABLE md_doc (id INT PRIMARY KEY, title VARCHAR(50), body TEXT, \
		 FULLTEXT KEY md_ft (title, body))",
	)
	.await;
	let session = Session::owner().with_ns("test").with_db("test");
	for response in ds
		.execute("REMOVE INDEX md_ft ON md_doc; REMOVE INDEX md_ft__2 ON md_doc", &session, None)
		.await
		.expect("the removal runs")
	{
		response.result.expect("the removal succeeds");
	}
	assert_eq!(metadata_ids(&ds).await.len(), 2, "a removal in SurrealQL leaves the rows");
	assert_ok(&mut stream, "CREATE INDEX md_ft ON md_doc (title)").await;
	assert_eq!(
		listed_indexes(&mut stream).await,
		[listed("PRIMARY", "1", "id", Some("A")), listed("md_ft", "1", "title", Some("A")),],
		"the index is no member, and the row of the earlier one is gone"
	);
	assert_eq!(metadata_ids(&ds).await, ["__sql_metadata:['index', 'md_doc', 'md_ft__2']"]);
	shutdown.cancel();
}

#[tokio::test]
async fn test_mywire_a_dump_and_its_import_keep_the_fulltext_indexes_working() {
	let ds = Datastore::new("memory").await.expect("Failed to create datastore");
	let (addr, shutdown) = start_on(&ds, "").await;
	let mut stream = connect_as_root(addr).await;
	assert_ok(
		&mut stream,
		"CREATE TABLE md_doc (id INT PRIMARY KEY, title VARCHAR(50), body TEXT, \
		 FULLTEXT KEY md_ft (title, body))",
	)
	.await;
	assert_ok(
		&mut stream,
		"INSERT INTO md_doc (id, title, body) VALUES (1, 'alpha beta', 'gamma'), \
		 (2, 'delta', 'epsilon')",
	)
	.await;
	let search = "SELECT id FROM md_doc WHERE MATCH (title, body) AGAINST ('alpha') ORDER BY id";
	let before = table_of(&mut stream, search).await;
	assert_eq!(before, [[Some("1".to_owned())]]);

	let (tx, rx) = bounded::<Vec<u8>>(16);
	let session = Session::owner().with_ns("test").with_db("test");
	let task = ds.export(&session, tx).await.expect("the export starts");
	let collector = tokio::spawn(async move {
		let mut out = Vec::new();
		while let Ok(chunk) = rx.recv().await {
			out.extend_from_slice(&chunk);
		}
		out
	});
	task.await.expect("the export completes");
	let dump = String::from_utf8(collector.await.expect("the export is collected")).expect("text");

	let target = Datastore::new("memory").await.expect("Failed to create datastore");
	for response in target
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("the namespace is defined")
	{
		response.result.expect("the definition succeeds");
	}
	for response in target.import(&dump, &session).await.expect("the import runs") {
		response.result.unwrap_or_else(|error| panic!("{error}: {dump}"));
	}
	let (other, other_shutdown) = start_on(&target, "").await;
	let mut imported = connect_as_root(other).await;
	assert_eq!(
		listed_indexes(&mut imported).await,
		listed_indexes(&mut stream).await,
		"the imported database lists the index as the dumped one does: {dump}"
	);
	assert_eq!(table_of(&mut imported, search).await, before, "the imported index still searches");
	shutdown.cancel();
	other_shutdown.cancel();
}
