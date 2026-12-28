//! Sequences with an `INCREMENT` over the wire: ascending and descending steps, their bounds and
//! `CYCLE` in both directions, `setval`, `lastval`, `ALTER SEQUENCE ... INCREMENT`, identity and
//! serial columns that step by more than one, the catalog views that report the step, and the
//! statements that leave a sequence's count where it is: `CREATE SEQUENCE IF NOT EXISTS` over one
//! that exists, and `ALTER SEQUENCE ... RENAME TO` / `SET SCHEMA`, which refuse a taken or missing
//! name.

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

/// The first cell of each row of `sql`, in order.
async fn first_column(stream: &mut TcpStream, sql: &str) -> Vec<String> {
	rows(stream, sql).await.into_iter().map(|row| row[0].clone().expect("a value")).collect()
}

/// `count` values of `nextval(seq)`, one statement each.
async fn draws(stream: &mut TcpStream, seq: &str, count: usize) -> Vec<String> {
	let mut out = Vec::with_capacity(count);
	for _ in 0..count {
		out.extend(first_column(stream, &format!("SELECT nextval('{seq}')")).await);
	}
	out
}

/// The SQLSTATE and message `sql` fails with.
async fn failure(stream: &mut TcpStream, sql: &str) -> (String, String) {
	exec(stream, sql).await.error.unwrap_or_else(|| panic!("{sql} succeeded"))
}

#[tokio::test]
async fn an_ascending_sequence_steps_by_its_increment_up_to_its_maxvalue() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_up START 5 INCREMENT BY 3 MAXVALUE 15").await;
	assert_eq!(draws(&mut s, "s_up", 4).await, ["5", "8", "11", "14"]);
	let (code, message) = failure(&mut s, "SELECT nextval('s_up')").await;
	assert_eq!(code, "2200H");
	assert!(
		message.contains("nextval: reached maximum value of sequence \"s_up\" (15)"),
		"{message}"
	);
	// The refused value is given back: the sequence stays at its last value, and refuses again.
	assert_eq!(first_column(&mut s, "SELECT currval('s_up')").await, ["14"]);
	assert_eq!(failure(&mut s, "SELECT nextval('s_up')").await.0, "2200H");
	// Raising the bound continues where the sequence stopped.
	run(&mut s, "ALTER SEQUENCE s_up MAXVALUE 100").await;
	assert_eq!(draws(&mut s, "s_up", 2).await, ["17", "20"]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_descending_sequence_counts_down_from_minus_one_by_default() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_down INCREMENT BY -2").await;
	assert_eq!(draws(&mut s, "s_down", 3).await, ["-1", "-3", "-5"]);
	assert_eq!(first_column(&mut s, "SELECT currval('s_down')").await, ["-5"]);
	assert_eq!(
		rows(
			&mut s,
			"SELECT start_value, min_value, max_value, increment_by FROM pg_sequences WHERE \
			 sequencename = 's_down'"
		)
		.await,
		vec![vec![some("-1"), some("-9223372036854775808"), some("-1"), some("-2")]]
	);
	// A value drawn in a written row counts down too.
	run(&mut s, "CREATE TABLE down_rows (id int PRIMARY KEY, v bigint)").await;
	run(&mut s, "INSERT INTO down_rows VALUES (1, nextval('s_down'))").await;
	assert_eq!(first_column(&mut s, "SELECT v FROM down_rows").await, ["-7"]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_descending_sequence_stops_at_its_minvalue() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_dmin INCREMENT BY -5 MINVALUE -12 MAXVALUE 0").await;
	assert_eq!(draws(&mut s, "s_dmin", 3).await, ["0", "-5", "-10"]);
	let (code, message) = failure(&mut s, "SELECT nextval('s_dmin')").await;
	assert_eq!(code, "2200H");
	assert!(
		message.contains("nextval: reached minimum value of sequence \"s_dmin\" (-12)"),
		"{message}"
	);
	assert_eq!(first_column(&mut s, "SELECT currval('s_dmin')").await, ["-10"]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_cycle_sequence_wraps_in_both_directions() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	// Past MAXVALUE an ascending sequence wraps to MINVALUE, not to MINVALUE plus the overshoot.
	run(&mut s, "CREATE SEQUENCE s_cyc_up INCREMENT BY 4 MINVALUE 1 MAXVALUE 10 START 2 CYCLE")
		.await;
	assert_eq!(draws(&mut s, "s_cyc_up", 8).await, ["2", "6", "10", "1", "5", "9", "1", "5"]);
	assert_eq!(first_column(&mut s, "SELECT currval('s_cyc_up')").await, ["5"]);
	// Past MINVALUE a descending sequence wraps to MAXVALUE.
	run(&mut s, "CREATE SEQUENCE s_cyc_down INCREMENT BY -3 MINVALUE 1 MAXVALUE 7 CYCLE").await;
	assert_eq!(draws(&mut s, "s_cyc_down", 7).await, ["7", "4", "1", "7", "4", "1", "7"]);
	assert_eq!(first_column(&mut s, "SELECT currval('s_cyc_down')").await, ["7"]);
	shutdown.cancel();
}

#[tokio::test]
async fn lastval_answers_the_value_nextval_answered() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_lv_down INCREMENT BY -1").await;
	run(&mut s, "CREATE SEQUENCE s_lv_cyc INCREMENT BY 4 MINVALUE 1 MAXVALUE 10 START 2 CYCLE")
		.await;
	// A setval alone names no sequence for lastval.
	assert_eq!(first_column(&mut s, "SELECT setval('s_lv_down', -5)").await, ["-5"]);
	let (code, message) = failure(&mut s, "SELECT lastval()").await;
	assert_eq!(code, "55000");
	assert!(message.contains("lastval is not yet defined in this session"), "{message}");
	assert_eq!(draws(&mut s, "s_lv_down", 1).await, ["-6"]);
	assert_eq!(first_column(&mut s, "SELECT lastval()").await, ["-6"]);
	assert_eq!(draws(&mut s, "s_lv_cyc", 4).await, ["2", "6", "10", "1"]);
	assert_eq!(first_column(&mut s, "SELECT lastval()").await, ["1"]);
	// A setval of the sequence lastval reads changes its value; of any other, does not.
	run(&mut s, "SELECT setval('s_lv_cyc', 9)").await;
	assert_eq!(first_column(&mut s, "SELECT lastval()").await, ["9"]);
	run(&mut s, "SELECT setval('s_lv_down', -50)").await;
	assert_eq!(first_column(&mut s, "SELECT lastval()").await, ["9"]);
	// A written value reads it as a query does.
	assert_eq!(draws(&mut s, "s_lv_down", 1).await, ["-51"]);
	run(&mut s, "CREATE TABLE lv_rows (id int PRIMARY KEY, v bigint)").await;
	run(&mut s, "INSERT INTO lv_rows VALUES (1, lastval())").await;
	assert_eq!(first_column(&mut s, "SELECT v FROM lv_rows").await, ["-51"]);
	shutdown.cancel();
}

#[tokio::test]
async fn setval_positions_a_stepping_sequence() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_set INCREMENT BY 5 MAXVALUE 1000").await;
	assert_eq!(first_column(&mut s, "SELECT setval('s_set', 7)").await, ["7"]);
	assert_eq!(draws(&mut s, "s_set", 2).await, ["12", "17"]);
	assert_eq!(first_column(&mut s, "SELECT setval('s_set', 20, false)").await, ["20"]);
	assert_eq!(draws(&mut s, "s_set", 2).await, ["20", "25"]);
	let (code, message) = failure(&mut s, "SELECT setval('s_set', 1001)").await;
	assert_eq!(code, "22003");
	assert!(message.contains("setval: value 1001 is out of bounds"), "{message}");

	run(&mut s, "CREATE SEQUENCE s_set_down INCREMENT BY -10 MINVALUE -1000").await;
	assert_eq!(first_column(&mut s, "SELECT setval('s_set_down', -100)").await, ["-100"]);
	assert_eq!(draws(&mut s, "s_set_down", 2).await, ["-110", "-120"]);
	assert_eq!(first_column(&mut s, "SELECT setval('s_set_down', -5, false)").await, ["-5"]);
	assert_eq!(draws(&mut s, "s_set_down", 2).await, ["-5", "-15"]);
	assert_eq!(failure(&mut s, "SELECT setval('s_set_down', 0)").await.0, "22003");
	assert_eq!(failure(&mut s, "SELECT setval('s_set_down', -1001)").await.0, "22003");
	shutdown.cancel();
}

#[tokio::test]
async fn alter_sequence_changes_the_increment() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_alter").await;
	assert_eq!(draws(&mut s, "s_alter", 2).await, ["1", "2"]);
	run(&mut s, "ALTER SEQUENCE s_alter INCREMENT BY 10").await;
	// The sequence continues from the position it had reached, the value after the last it
	// issued under the old step, and steps by the new one from there.
	assert_eq!(draws(&mut s, "s_alter", 3).await, ["3", "13", "23"]);
	assert_eq!(
		first_column(
			&mut s,
			"SELECT increment_by FROM pg_sequences WHERE sequencename = 's_alter'"
		)
		.await,
		["10"]
	);
	assert_eq!(
		first_column(
			&mut s,
			"SELECT increment FROM information_schema.sequences WHERE sequence_name = 's_alter'"
		)
		.await,
		["10"]
	);
	assert_eq!(
		first_column(
			&mut s,
			"SELECT seqincrement FROM pg_sequence JOIN pg_class ON pg_class.oid = \
			 pg_sequence.seqrelid WHERE pg_class.relname = 's_alter'"
		)
		.await,
		["10"]
	);
	// Turning a sequence round needs a position to count from.
	assert_eq!(failure(&mut s, "ALTER SEQUENCE s_alter INCREMENT BY -1").await.0, "0A000");
	run(&mut s, "ALTER SEQUENCE s_alter INCREMENT BY -1 RESTART WITH 3").await;
	assert_eq!(draws(&mut s, "s_alter", 3).await, ["3", "2", "1"]);
	let (code, message) = failure(&mut s, "SELECT nextval('s_alter')").await;
	assert_eq!(code, "2200H");
	assert!(message.contains("reached minimum value of sequence \"s_alter\" (1)"), "{message}");
	// RESTART with no value restarts at START, counted in the sequence's direction.
	run(&mut s, "ALTER SEQUENCE s_alter START WITH 2 RESTART").await;
	assert_eq!(draws(&mut s, "s_alter", 2).await, ["2", "1"]);
	assert_eq!(failure(&mut s, "ALTER SEQUENCE s_alter INCREMENT BY 0").await.0, "22023");
	shutdown.cancel();
}

#[tokio::test]
async fn identity_and_serial_columns_step_by_their_increment() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(
		&mut s,
		"CREATE TABLE t_ident (id int GENERATED BY DEFAULT AS IDENTITY (START WITH 5 INCREMENT \
		 BY 10) PRIMARY KEY, v text)",
	)
	.await;
	run(&mut s, "INSERT INTO t_ident (v) VALUES ('a'), ('b'), ('c')").await;
	assert_eq!(first_column(&mut s, "SELECT id FROM t_ident ORDER BY id").await, ["5", "15", "25"]);
	assert_eq!(
		first_column(
			&mut s,
			"SELECT increment_by FROM pg_sequences WHERE sequencename = 't_ident_id_seq'"
		)
		.await,
		["10"]
	);
	run(&mut s, "ALTER TABLE t_ident ALTER COLUMN id SET INCREMENT BY 100").await;
	run(&mut s, "INSERT INTO t_ident (v) VALUES ('d'), ('e')").await;
	let ids = first_column(&mut s, "SELECT id FROM t_ident ORDER BY id").await;
	let (before, after) = ids.split_at(3);
	assert_eq!(before, ["5", "15", "25"]);
	let after: Vec<i64> = after.iter().map(|id| id.parse().expect("an integer id")).collect();
	assert!(after[0] > 25 && after[1] - after[0] == 100, "{ids:?}");
	// Restarting the numbering keeps the step.
	run(&mut s, "TRUNCATE t_ident RESTART IDENTITY").await;
	run(&mut s, "INSERT INTO t_ident (v) VALUES ('f'), ('g')").await;
	assert_eq!(first_column(&mut s, "SELECT id FROM t_ident ORDER BY id").await, ["1", "101"]);

	run(&mut s, "CREATE TABLE t_serial (id serial PRIMARY KEY, v text)").await;
	run(&mut s, "ALTER SEQUENCE t_serial_id_seq INCREMENT BY 7").await;
	run(&mut s, "INSERT INTO t_serial (v) VALUES ('a'), ('b'), ('c')").await;
	assert_eq!(first_column(&mut s, "SELECT id FROM t_serial ORDER BY id").await, ["1", "8", "15"]);
	// The catalog reports the step ALTER SEQUENCE gave the serial column's sequence, and lists that
	// sequence once.
	assert_eq!(
		rows(&mut s, "SELECT sequencename, increment_by FROM pg_sequences ORDER BY sequencename")
			.await,
		vec![vec![some("t_ident_id_seq"), some("100")], vec![some("t_serial_id_seq"), some("7")]]
	);
	assert_eq!(
		first_column(
			&mut s,
			"SELECT increment FROM information_schema.sequences WHERE sequence_name = \
			 't_serial_id_seq'"
		)
		.await,
		["7"]
	);
	assert_eq!(
		first_column(&mut s, "SELECT seqincrement FROM pg_sequence ORDER BY seqrelid").await,
		["100", "7"]
	);

	// A column default counts up, so a descending identity column is refused.
	assert_eq!(
		failure(
			&mut s,
			"CREATE TABLE t_down (id int GENERATED ALWAYS AS IDENTITY (INCREMENT BY -1), v text)"
		)
		.await
		.0,
		"0A000"
	);
	assert_eq!(
		failure(&mut s, "ALTER SEQUENCE t_serial_id_seq INCREMENT BY -1 RESTART WITH 100").await.0,
		"0A000"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn create_sequence_if_not_exists_leaves_an_existing_sequence_as_it_is() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_kept INCREMENT BY 2").await;
	assert_eq!(draws(&mut s, "s_kept", 2).await, ["1", "3"]);
	run(&mut s, "CREATE SEQUENCE IF NOT EXISTS s_kept START 50 INCREMENT BY 100").await;
	assert_eq!(draws(&mut s, "s_kept", 2).await, ["5", "7"]);
	assert_eq!(
		rows(
			&mut s,
			"SELECT start_value, increment_by FROM pg_sequences WHERE sequencename = 's_kept'"
		)
		.await,
		vec![vec![some("1"), some("2")]]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn renaming_a_sequence_keeps_its_position() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_old INCREMENT BY 5").await;
	assert_eq!(draws(&mut s, "s_old", 2).await, ["1", "6"]);
	run(&mut s, "ALTER SEQUENCE s_old RENAME TO s_new").await;
	assert_eq!(draws(&mut s, "s_new", 2).await, ["11", "16"]);
	assert_eq!(failure(&mut s, "SELECT nextval('s_old')").await.0, "42P01");

	run(&mut s, "CREATE SEQUENCE s_desc INCREMENT BY -1").await;
	assert_eq!(draws(&mut s, "s_desc", 2).await, ["-1", "-2"]);
	run(&mut s, "CREATE SCHEMA other").await;
	run(&mut s, "ALTER SEQUENCE s_desc SET SCHEMA other").await;
	assert_eq!(draws(&mut s, "other.s_desc", 2).await, ["-3", "-4"]);

	// A sequence no definition holds the attributes of, such as a serial column's, keeps its
	// position too.
	run(&mut s, "CREATE TABLE t_ser (id serial, v text)").await;
	run(&mut s, "INSERT INTO t_ser (v) VALUES ('a'), ('b')").await;
	run(&mut s, "ALTER SEQUENCE t_ser_id_seq RENAME TO t_ser_ids").await;
	run(&mut s, "INSERT INTO t_ser (v) VALUES ('c')").await;
	assert_eq!(first_column(&mut s, "SELECT id FROM t_ser ORDER BY id").await, ["1", "2", "3"]);
	shutdown.cancel();
}

#[tokio::test]
async fn renaming_a_sequence_onto_a_taken_name_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_a START 100").await;
	run(&mut s, "CREATE SEQUENCE s_b INCREMENT BY 10").await;
	assert_eq!(draws(&mut s, "s_b", 2).await, ["1", "11"]);
	let (code, message) = failure(&mut s, "ALTER SEQUENCE s_a RENAME TO s_b").await;
	assert_eq!(code, "42P07", "{message}");
	assert!(message.contains("\"s_b\" already exists"), "{message}");
	// Neither sequence is touched.
	assert_eq!(draws(&mut s, "s_a", 1).await, ["100"]);
	assert_eq!(draws(&mut s, "s_b", 1).await, ["21"]);
	assert_eq!(
		rows(&mut s, "SELECT sequencename, start_value, increment_by FROM pg_sequences ORDER BY 1")
			.await,
		vec![vec![some("s_a"), some("100"), some("1")], vec![some("s_b"), some("1"), some("10")]]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn altering_a_missing_sequence_creates_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "ALTER SEQUENCE IF EXISTS s_missing RENAME TO s_created").await;
	let (code, message) = failure(&mut s, "ALTER SEQUENCE s_missing RENAME TO s_created").await;
	assert_eq!(code, "42P01", "{message}");
	assert!(message.contains("'s_missing' does not exist"), "{message}");
	assert_eq!(failure(&mut s, "SELECT nextval('s_created')").await.0, "42P01");
	run(&mut s, "ALTER SEQUENCE IF EXISTS s_missing INCREMENT BY 5").await;
	assert!(rows(&mut s, "SELECT sequencename FROM pg_sequences").await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn alter_sequence_refuses_a_cache_it_cannot_apply() {
	let (addr, shutdown) = start_server().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE SEQUENCE s_cache CACHE 20").await;
	run(&mut s, "ALTER SEQUENCE s_cache CACHE 20").await;
	assert_eq!(failure(&mut s, "ALTER SEQUENCE s_cache CACHE 100").await.0, "0A000");
	assert_eq!(failure(&mut s, "ALTER SEQUENCE s_cache RESTART CACHE 100").await.0, "0A000");
	assert_eq!(
		first_column(&mut s, "SELECT cache_size FROM pg_sequences WHERE sequencename = 's_cache'")
			.await,
		["20"]
	);
	assert_eq!(draws(&mut s, "s_cache", 2).await, ["1", "2"]);
	// A serial column's sequence reports a cache of 1, which is the one it may be given.
	run(&mut s, "CREATE TABLE t_cache (id serial, v text)").await;
	run(&mut s, "ALTER SEQUENCE t_cache_id_seq CACHE 1").await;
	assert_eq!(failure(&mut s, "ALTER SEQUENCE t_cache_id_seq CACHE 50").await.0, "0A000");
	shutdown.cancel();
}

#[tokio::test]
async fn create_sequence_if_not_exists_describes_no_sequence_defined_outside_sql() {
	let ds = Datastore::new("memory").await.expect("datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute(
			"DEFINE NAMESPACE test; DEFINE DATABASE test; \
			 DEFINE SEQUENCE s_engine BATCH 1 START 7 INCREMENT 3",
			&session,
			None,
		)
		.await
		.expect("setup")
	{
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
	let mut s = connect(addr).await;
	// A new sequence's attributes reach the statements after it in the same query.
	assert_eq!(
		rows(
			&mut s,
			"CREATE SEQUENCE IF NOT EXISTS s_neg INCREMENT BY -1; SELECT nextval('s_neg')"
		)
		.await,
		vec![vec![some("-1")]]
	);
	// The engine's sequence is left as it is, and no attribute it does not have is recorded for it;
	// the statement after the skipped one still runs.
	assert_eq!(
		rows(
			&mut s,
			"CREATE SEQUENCE IF NOT EXISTS s_engine START 50 INCREMENT BY 100; SELECT \
			 nextval('s_engine')"
		)
		.await,
		vec![vec![some("7")]]
	);
	assert_eq!(draws(&mut s, "s_engine", 1).await, ["10"]);
	assert_eq!(failure(&mut s, "CREATE SEQUENCE s_engine INCREMENT BY 100").await.0, "42P07");
	assert_eq!(
		rows(
			&mut s,
			"SELECT start_value, increment_by FROM pg_sequences WHERE sequencename = 's_engine'"
		)
		.await,
		Vec::<Vec<Cell>>::new()
	);
	shutdown.cancel();
}
