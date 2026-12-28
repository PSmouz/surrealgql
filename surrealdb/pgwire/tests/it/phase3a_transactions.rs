//! End-to-end PostgreSQL wire tests for Phase 3A transactions & savepoints:
//! - Savepoint-scoped poisons (Phase 3.1): a statement failure after `SAVEPOINT` rolls back cleanly
//!   on `ROLLBACK TO SAVEPOINT`, clears statement poison, and lets subsequent writes and `COMMIT`
//!   succeed cleanly.
//! - Nested savepoints and repeated `ROLLBACK TO SAVEPOINT`.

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

async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("setup")
	{
		result.result.expect("setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("address");
	let addr = surrealdb_pgwire::start(bind_addr, ds, ready, shutdown.clone(), None, None)
		.await
		.expect("pgwire server");
	(addr, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("message kind");
	let len = stream.read_i32().await.expect("message len") as usize;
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
	stream.write_i32((body.len() + 4) as i32).await.expect("startup len");
	stream.write_all(&body).await.expect("startup body");
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup error: {}", String::from_utf8_lossy(&payload));
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	stream
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	tags: Vec<String>,
	error: Option<(String, String)>,
	error_table: Option<String>,
	error_column: Option<String>,
	error_constraint: Option<String>,
	ready_status: u8,
	/// `(name, value)` of each ParameterStatus message.
	parameter_status: Vec<(String, String)>,
	/// `(channel, payload)` of each NotificationResponse message.
	notifications: Vec<(String, String)>,
}

fn parse_error_fields(
	payload: &[u8],
) -> ((String, String), Option<String>, Option<String>, Option<String>) {
	let (mut code, mut msg) = (String::new(), String::new());
	let (mut table, mut column, mut constraint) = (None, None, None);
	for field in payload.split(|b| *b == 0) {
		let Some((&k, text)) = field.split_first() else {
			break;
		};
		let s = String::from_utf8_lossy(text).into_owned();
		match k {
			b'C' => code = s,
			b'M' => msg = s,
			b't' => table = Some(s),
			b'c' => column = Some(s),
			b'n' => constraint = Some(s),
			_ => {}
		}
	}
	((code, msg), table, column, constraint)
}

async fn exec(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("Q");
	stream.write_i32((text.len() + 4) as i32).await.expect("len");
	stream.write_all(&text).await.expect("body");
	let mut reply = Reply::default();
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			match kind {
				b'D' => {
					let mut cur = &payload[..];
					let count = cur.get_i16() as usize;
					let mut row = Vec::with_capacity(count);
					for _ in 0..count {
						let len = cur.get_i32();
						if len < 0 {
							row.push(None);
						} else {
							let bytes = &cur[..len as usize];
							cur.advance(len as usize);
							row.push(Some(String::from_utf8_lossy(bytes).into_owned()));
						}
					}
					reply.rows.push(row);
				}
				b'C' => {
					let tag =
						String::from_utf8_lossy(payload.strip_suffix(&[0]).unwrap_or(&payload))
							.into_owned();
					reply.tags.push(tag);
				}
				b'E' => {
					let (err, table, column, constraint) = parse_error_fields(&payload);
					reply.error = Some(err);
					reply.error_table = table;
					reply.error_column = column;
					reply.error_constraint = constraint;
				}
				b'S' => {
					let mut fields = payload.split(|b| *b == 0);
					let mut text =
						|| String::from_utf8_lossy(fields.next().unwrap_or_default()).into_owned();
					let name = text();
					reply.parameter_status.push((name, text()));
				}
				b'A' => {
					let mut fields = payload[4..].split(|b| *b == 0);
					let mut text =
						|| String::from_utf8_lossy(fields.next().unwrap_or_default()).into_owned();
					let channel = text();
					reply.notifications.push((channel, text()));
				}
				b'Z' => {
					reply.ready_status = payload.first().copied().unwrap_or(0);
					break;
				}
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} timed out"));
	reply
}

async fn run(stream: &mut TcpStream, sql: &str) {
	let r = exec(stream, sql).await;
	if let Some((code, msg)) = r.error {
		panic!("{sql} failed with {code}: {msg}");
	}
}

async fn rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let r = exec(stream, sql).await;
	if let Some((code, msg)) = r.error {
		panic!("{sql} failed with {code}: {msg}");
	}
	r.rows
}

#[tokio::test]
async fn savepoint_rollback_recovers_after_duplicate_key_and_commits() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	run(&mut s, "CREATE TABLE items (id integer PRIMARY KEY, label text NOT NULL)").await;
	run(&mut s, "BEGIN").await;
	run(&mut s, "INSERT INTO items (id, label) VALUES (1, 'first')").await;
	run(&mut s, "SAVEPOINT sp1").await;
	// Partially succeeds (row 2) before hitting duplicate PK (row 1).
	let err = exec(&mut s, "INSERT INTO items (id, label) VALUES (2, 'partial'), (1, 'dup')").await;
	assert_eq!(err.error.as_ref().map(|(c, _)| c.as_str()), Some("23505"), "{err:?}");
	assert_eq!(err.ready_status, b'E');

	// While aborted, ordinary queries return 25P02.
	let aborted = exec(&mut s, "SELECT id FROM items").await;
	assert_eq!(aborted.error.as_ref().map(|(c, _)| c.as_str()), Some("25P02"));

	// ROLLBACK TO SAVEPOINT clears the abort & datastore statement poison.
	let rb = exec(&mut s, "ROLLBACK TO SAVEPOINT sp1").await;
	assert!(rb.error.is_none(), "{rb:?}");
	assert_eq!(rb.ready_status, b'T');

	run(&mut s, "INSERT INTO items (id, label) VALUES (3, 'after_sp')").await;
	let commit = exec(&mut s, "COMMIT").await;
	assert!(commit.error.is_none(), "COMMIT after savepoint recovery must succeed: {commit:?}");
	assert_eq!(commit.tags.last().map(String::as_str), Some("COMMIT"));

	let data = rows(&mut s, "SELECT id, label FROM items ORDER BY id").await;
	assert_eq!(
		data,
		vec![
			vec![Some("1".into()), Some("first".into())],
			vec![Some("3".into()), Some("after_sp".into())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn nested_savepoints_recover_after_fk_violation_and_reusable_savepoint() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	run(&mut s, "CREATE TABLE parents (id integer PRIMARY KEY)").await;
	run(
		&mut s,
		"CREATE TABLE children (id integer PRIMARY KEY, pid integer REFERENCES parents (id))",
	)
	.await;
	run(&mut s, "INSERT INTO parents (id) VALUES (1)").await;

	run(&mut s, "BEGIN").await;
	run(&mut s, "SAVEPOINT outer_sp").await;
	run(&mut s, "INSERT INTO children (id, pid) VALUES (10, 1)").await;
	run(&mut s, "SAVEPOINT inner_sp").await;
	// Violate FK inside inner savepoint.
	let err = exec(&mut s, "INSERT INTO children (id, pid) VALUES (20, 999)").await;
	assert_eq!(err.error.as_ref().map(|(c, _)| c.as_str()), Some("23503"), "{err:?}");
	run(&mut s, "ROLLBACK TO SAVEPOINT inner_sp").await;

	// Savepoint remains active and reusable after ROLLBACK TO SAVEPOINT.
	let err2 = exec(&mut s, "INSERT INTO children (id, pid) VALUES (21, 888)").await;
	assert_eq!(err2.error.as_ref().map(|(c, _)| c.as_str()), Some("23503"), "{err2:?}");
	run(&mut s, "ROLLBACK TO SAVEPOINT inner_sp").await;

	run(&mut s, "INSERT INTO children (id, pid) VALUES (30, 1)").await;
	run(&mut s, "RELEASE SAVEPOINT inner_sp").await;
	run(&mut s, "RELEASE SAVEPOINT outer_sp").await;
	run(&mut s, "COMMIT").await;

	let data = rows(&mut s, "SELECT id, pid FROM children ORDER BY id").await;
	assert_eq!(
		data,
		vec![vec![Some("10".into()), Some("1".into())], vec![Some("30".into()), Some("1".into())],]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn deferred_foreign_keys_circular_inserts_parent_deletes_and_commit_failure() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	// Circular FKs declared DEFERRABLE INITIALLY DEFERRED (A -> B, B -> A).
	run(&mut s, "CREATE TABLE node_a (id integer PRIMARY KEY, b_id integer)").await;
	run(
		&mut s,
		"CREATE TABLE node_b (
			id integer PRIMARY KEY,
			a_id integer REFERENCES node_a (id) DEFERRABLE INITIALLY DEFERRED
		)",
	)
	.await;
	run(
		&mut s,
		"ALTER TABLE node_a ADD CONSTRAINT fk_a_b FOREIGN KEY (b_id)
		 REFERENCES node_b (id) DEFERRABLE INITIALLY DEFERRED",
	)
	.await;

	// Circular insert succeeds when both rows exist by COMMIT.
	run(&mut s, "BEGIN").await;
	run(&mut s, "INSERT INTO node_a (id, b_id) VALUES (1, 10)").await;
	run(&mut s, "INSERT INTO node_b (id, a_id) VALUES (10, 1)").await;
	let commit = exec(&mut s, "COMMIT").await;
	assert!(commit.error.is_none(), "circular deferred FK commit must succeed: {commit:?}");

	// Unresolved deferred FK fails at COMMIT with SQLSTATE 23503 and rolls back.
	run(&mut s, "BEGIN").await;
	run(&mut s, "INSERT INTO node_a (id, b_id) VALUES (2, 999)").await;
	let bad_commit = exec(&mut s, "COMMIT").await;
	assert_eq!(
		bad_commit.error.as_ref().map(|(c, _)| c.as_str()),
		Some("23503"),
		"unresolved deferred FK must fail at COMMIT with 23503: {bad_commit:?}"
	);
	assert_eq!(bad_commit.ready_status, b'I');
	assert_eq!(
		rows(&mut s, "SELECT id FROM node_a ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);

	// Parent delete before child delete succeeds under deferrable ON DELETE NO ACTION.
	run(&mut s, "BEGIN").await;
	run(&mut s, "DELETE FROM node_a WHERE id = 1").await;
	run(&mut s, "DELETE FROM node_b WHERE id = 10").await;
	let del_commit = exec(&mut s, "COMMIT").await;
	assert!(
		del_commit.error.is_none(),
		"deferred parent+child delete must succeed: {del_commit:?}"
	);

	// ON DELETE RESTRICT remains immediate even on a DEFERRABLE INITIALLY DEFERRED constraint.
	run(&mut s, "CREATE TABLE p_restrict (id integer PRIMARY KEY)").await;
	run(
		&mut s,
		"CREATE TABLE c_restrict (
			id integer PRIMARY KEY,
			pid integer REFERENCES p_restrict (id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED
		)",
	)
	.await;
	run(&mut s, "INSERT INTO p_restrict (id) VALUES (1)").await;
	run(&mut s, "INSERT INTO c_restrict (id, pid) VALUES (10, 1)").await;
	run(&mut s, "BEGIN").await;
	let err = exec(&mut s, "DELETE FROM p_restrict WHERE id = 1").await;
	assert_eq!(
		err.error.as_ref().map(|(c, _)| c.as_str()),
		Some("23503"),
		"ON DELETE RESTRICT must fail immediately: {err:?}"
	);
	run(&mut s, "ROLLBACK").await;

	shutdown.cancel();
}

#[tokio::test]
async fn set_constraints_savepoint_and_composite_deferred_fks_plus_catalog() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	run(&mut s, "CREATE TABLE p_comp (a integer, b integer, PRIMARY KEY (a, b))").await;
	run(
		&mut s,
		"CREATE TABLE c_comp (
			id integer PRIMARY KEY,
			pa integer,
			pb integer,
			CONSTRAINT fk_imm FOREIGN KEY (pa, pb) REFERENCES p_comp (a, b) DEFERRABLE INITIALLY IMMEDIATE
		)",
	)
	.await;

	// Verify catalog metadata exposes condeferrable/condeferred and information_schema flags.
	let pg_con = rows(
		&mut s,
		"SELECT condeferrable, condeferred FROM pg_constraint WHERE conname = 'fk_imm'",
	)
	.await;
	assert_eq!(pg_con, vec![vec![Some("t".into()), Some("f".into())]]);

	let info_con = rows(
		&mut s,
		"SELECT is_deferrable, initially_deferred FROM information_schema.table_constraints WHERE constraint_name = 'fk_imm'",
	)
	.await;
	assert_eq!(info_con, vec![vec![Some("YES".into()), Some("NO".into())]]);

	// Initially immediate fails right away without SET CONSTRAINTS.
	run(&mut s, "BEGIN").await;
	let imm_err = exec(&mut s, "INSERT INTO c_comp (id, pa, pb) VALUES (1, 10, 20)").await;
	assert_eq!(imm_err.error.as_ref().map(|(c, _)| c.as_str()), Some("23503"), "{imm_err:?}");
	run(&mut s, "ROLLBACK").await;

	// SET CONSTRAINTS fk_imm DEFERRED lets child be inserted before parent.
	run(&mut s, "BEGIN").await;
	run(&mut s, "SET CONSTRAINTS fk_imm DEFERRED").await;
	run(&mut s, "INSERT INTO c_comp (id, pa, pb) VALUES (1, 10, 20)").await;

	// Savepoint rollback discards deferred checks queued inside the savepoint.
	run(&mut s, "SAVEPOINT sp_bad").await;
	run(&mut s, "INSERT INTO c_comp (id, pa, pb) VALUES (2, 99, 99)").await;
	run(&mut s, "ROLLBACK TO SAVEPOINT sp_bad").await;

	// SET CONSTRAINTS ALL IMMEDIATE fails mid-transaction while (10, 20) is still missing.
	run(&mut s, "SAVEPOINT sp_check").await;
	let mid_err = exec(&mut s, "SET CONSTRAINTS ALL IMMEDIATE").await;
	assert_eq!(
		mid_err.error.as_ref().map(|(c, _)| c.as_str()),
		Some("23503"),
		"SET CONSTRAINTS IMMEDIATE must surface 23503 mid-txn: {mid_err:?}"
	);
	run(&mut s, "ROLLBACK TO SAVEPOINT sp_check").await;

	// Inserting parent (10, 20) satisfies the remaining deferred check.
	run(&mut s, "INSERT INTO p_comp (a, b) VALUES (10, 20)").await;
	run(&mut s, "SET CONSTRAINTS ALL IMMEDIATE").await;
	run(&mut s, "COMMIT").await;

	assert_eq!(
		rows(&mut s, "SELECT id, pa, pb FROM c_comp ORDER BY id").await,
		vec![vec![Some("1".into()), Some("10".into()), Some("20".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_sequences_full_lifecycle_setval_currval_lastval_and_alter_sequence() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	// Fresh session: lastval() and currval() return SQLSTATE 55000.
	run(
		&mut s,
		"CREATE SEQUENCE order_seq AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 1000 START WITH 10 CACHE 4 NO CYCLE",
	)
	.await;
	let lv_err = exec(&mut s, "SELECT lastval()").await;
	assert_eq!(lv_err.error.as_ref().map(|(c, _)| c.as_str()), Some("55000"), "{lv_err:?}");
	let cv_err = exec(&mut s, "SELECT currval('order_seq')").await;
	assert_eq!(cv_err.error.as_ref().map(|(c, _)| c.as_str()), Some("55000"), "{cv_err:?}");

	// nextval / currval / lastval progression.
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("10".into())]]);
	assert_eq!(rows(&mut s, "SELECT currval('order_seq')").await, vec![vec![Some("10".into())]]);
	assert_eq!(rows(&mut s, "SELECT lastval()").await, vec![vec![Some("10".into())]]);
	assert_eq!(
		rows(&mut s, "SELECT nextval('public.order_seq')").await,
		vec![vec![Some("11".into())]]
	);

	// setval 2-arg (is_called = true) and 3-arg (is_called = false).
	assert_eq!(rows(&mut s, "SELECT setval('order_seq', 50)").await, vec![vec![Some("50".into())]]);
	assert_eq!(rows(&mut s, "SELECT currval('order_seq')").await, vec![vec![Some("50".into())]]);
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("51".into())]]);
	assert_eq!(
		rows(&mut s, "SELECT setval('order_seq', 100, false)").await,
		vec![vec![Some("100".into())]]
	);
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("100".into())]]);
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("101".into())]]);

	// Non-transactional persistence across ROLLBACK.
	run(&mut s, "BEGIN").await;
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("102".into())]]);
	run(&mut s, "ROLLBACK").await;
	assert_eq!(rows(&mut s, "SELECT currval('order_seq')").await, vec![vec![Some("102".into())]]);
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("103".into())]]);

	// ALTER SEQUENCE ... RESTART [WITH n] and IF EXISTS.
	run(&mut s, "ALTER SEQUENCE order_seq RESTART WITH 200").await;
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("200".into())]]);
	run(&mut s, "ALTER SEQUENCE order_seq RESTART").await;
	assert_eq!(rows(&mut s, "SELECT nextval('order_seq')").await, vec![vec![Some("10".into())]]);
	run(&mut s, "ALTER SEQUENCE IF EXISTS missing_seq RESTART WITH 5").await;

	// SERIAL + pg_get_serial_sequence + setval.
	run(&mut s, "CREATE TABLE tickets (id serial PRIMARY KEY, label text)").await;
	run(&mut s, "INSERT INTO tickets (id, label) VALUES (42, 'manual')").await;
	assert_eq!(
		rows(&mut s, "SELECT setval(pg_get_serial_sequence('tickets', 'id'), 42)").await,
		vec![vec![Some("42".into())]]
	);
	run(&mut s, "INSERT INTO tickets (label) VALUES ('auto')").await;
	assert_eq!(
		rows(&mut s, "SELECT id, label FROM tickets ORDER BY id").await,
		vec![
			vec![Some("42".into()), Some("manual".into())],
			vec![Some("43".into()), Some("auto".into())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_session_timezone_affects_temporal_casts_and_clock_functions() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	// Default UTC: 2026-01-15 00:30:00+00 -> 2026-01-15 00:30:00 / 2026-01-15 / 00:30:00.
	assert_eq!(
		rows(
			&mut s,
			"SELECT ('2026-01-15 00:30:00+00'::timestamptz)::timestamp, \
			 ('2026-01-15 00:30:00+00'::timestamptz)::date, \
			 ('2026-01-15 00:30:00+00'::timestamptz)::time"
		)
		.await,
		vec![vec![
			Some("2026-01-15 00:30:00".into()),
			Some("2026-01-15".into()),
			Some("00:30:00".into()),
		]]
	);

	// Asia/Tokyo (+09:00): 00:30 UTC -> 09:30 same day.
	run(&mut s, "SET TIME ZONE 'Asia/Tokyo'").await;
	assert_eq!(
		rows(
			&mut s,
			"SELECT ('2026-01-15 00:30:00+00'::timestamptz)::timestamp, \
			 ('2026-01-15 00:30:00+00'::timestamptz)::date, \
			 ('2026-01-15 00:30:00+00'::timestamptz)::time"
		)
		.await,
		vec![vec![
			Some("2026-01-15 09:30:00".into()),
			Some("2026-01-15".into()),
			Some("09:30:00".into()),
		]]
	);
	// Timestamp without time zone cast to timestamptz interprets wall clock in session TimeZone.
	assert_eq!(
		rows(
			&mut s,
			"SELECT ('2026-01-15 09:30:00'::timestamp)::timestamptz = '2026-01-15 00:30:00+00'::timestamptz"
		)
		.await,
		vec![vec![Some("t".into())]]
	);

	// America/New_York (-05:00 in January): 00:30 UTC -> 19:30 previous day.
	run(&mut s, "SET TIME ZONE 'America/New_York'").await;
	assert_eq!(
		rows(
			&mut s,
			"SELECT ('2026-01-15 00:30:00+00'::timestamptz)::timestamp, \
			 ('2026-01-15 00:30:00+00'::timestamptz)::date, \
			 ('2026-01-15 00:30:00+00'::timestamptz)::time"
		)
		.await,
		vec![vec![
			Some("2026-01-14 19:30:00".into()),
			Some("2026-01-14".into()),
			Some("19:30:00".into()),
		]]
	);

	// CURRENT_DATE, CURRENT_TIME, LOCALTIME, LOCALTIMESTAMP all execute and honour TimeZone.
	let clock = rows(&mut s, "SELECT CURRENT_DATE, CURRENT_TIME, LOCALTIME, LOCALTIMESTAMP").await;
	assert_eq!(clock.len(), 1);
	assert_eq!(clock[0].len(), 4);
	assert!(clock[0].iter().all(Option::is_some));

	// LOCALTIMESTAMP in Asia/Tokyo is +9h relative to NOW()::timestamp in UTC.
	run(&mut s, "SET TIME ZONE 'Asia/Tokyo'").await;
	assert_eq!(
		rows(
			&mut s,
			"SELECT abs(EXTRACT(EPOCH FROM (LOCALTIMESTAMP - (NOW() AT TIME ZONE 'UTC'))) - 32400) < 5"
		)
		.await,
		vec![vec![Some("t".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_structured_error_response_fields_for_constraints() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;

	run(
		&mut s,
		"CREATE TABLE accounts (
			id integer PRIMARY KEY,
			email text NOT NULL,
			balance integer NOT NULL,
			CONSTRAINT chk_nonneg CHECK (balance >= 0)
		)",
	)
	.await;

	// CHECK constraint violation populates table_name (`t`) and constraint_name (`n`).
	let chk =
		exec(&mut s, "INSERT INTO accounts (id, email, balance) VALUES (1, 'a@b.com', -5)").await;
	assert_eq!(chk.error.as_ref().map(|(c, _)| c.as_str()), Some("23514"), "{chk:?}");
	assert_eq!(chk.error_table.as_deref(), Some("accounts"), "{chk:?}");
	assert_eq!(chk.error_constraint.as_deref(), Some("chk_nonneg"), "{chk:?}");

	// NOT NULL violation populates table_name (`t`) and column_name (`c`).
	let nn = exec(&mut s, "INSERT INTO accounts (id, email, balance) VALUES (2, NULL, 10)").await;
	assert_eq!(nn.error.as_ref().map(|(c, _)| c.as_str()), Some("23502"), "{nn:?}");
	assert_eq!(nn.error_table.as_deref(), Some("accounts"), "{nn:?}");
	assert_eq!(nn.error_column.as_deref(), Some("email"), "{nn:?}");

	// Non-PK FOR UPDATE over both table scan and index scan returns matching rows.
	run(&mut s, "INSERT INTO accounts (id, email, balance) VALUES (1, 'a@b.com', 100)").await;
	run(&mut s, "CREATE INDEX idx_accounts_email ON accounts (email)").await;
	run(&mut s, "BEGIN").await;
	assert_eq!(
		rows(&mut s, "SELECT balance FROM accounts WHERE email = 'a@b.com' FOR UPDATE").await,
		vec![vec![Some("100".into())]]
	);
	run(&mut s, "COMMIT").await;

	shutdown.cancel();
}

/// The settings a transaction block can change: `application_name`, `statement_timeout`,
/// `TimeZone`, `role`, `current_user` and `request.jwt.claims`.
async fn session_settings(stream: &mut TcpStream) -> Vec<Option<String>> {
	let mut settings = Vec::new();
	for sql in [
		"SHOW application_name",
		"SHOW statement_timeout",
		"SHOW TimeZone",
		"SHOW role",
		"SELECT current_user",
		"SELECT current_setting('request.jwt.claims', true)",
	] {
		settings.push(rows(stream, sql).await.into_iter().next().and_then(|row| row[0].clone()));
	}
	settings
}

/// A `COMMIT` the engine refuses ends the block as a `ROLLBACK` does: the settings, role and JWT
/// claims set in it go back to their values at `BEGIN`, a reported parameter that changes back is
/// sent again, and its `LISTEN` and `NOTIFY` take no effect.
#[tokio::test]
async fn a_failed_commit_rolls_back_the_settings_made_in_the_block() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;
	let mut listener = connect(addr).await;
	run(&mut s, "CREATE TABLE cf_parent (id integer PRIMARY KEY)").await;
	run(
		&mut s,
		"CREATE TABLE cf_child (
			id integer PRIMARY KEY,
			pid integer REFERENCES cf_parent (id) DEFERRABLE INITIALLY DEFERRED
		)",
	)
	.await;
	run(&mut listener, "LISTEN cf_heard").await;
	let before = session_settings(&mut s).await;

	// The deferred foreign key fails only when the block commits.
	run(&mut s, "BEGIN").await;
	run(&mut s, "INSERT INTO cf_child (id, pid) VALUES (1, 999)").await;
	for sql in [
		"SET application_name = 'inside'",
		"SET statement_timeout = '7s'",
		"SET LOCAL TimeZone = 'Asia/Tokyo'",
		"SET request.jwt.claims = '{\"sub\":\"x\"}'",
		"SET ROLE viewer",
		"LISTEN cf_unheard",
		"NOTIFY cf_heard, 'lost'",
	] {
		run(&mut s, sql).await;
	}
	let inside = session_settings(&mut s).await;
	assert_eq!(
		inside,
		[Some("inside"), Some("7s"), Some("Asia/Tokyo"), Some("viewer"), Some("viewer")]
			.into_iter()
			.map(|v| v.map(String::from))
			.chain([Some(String::from("{\"sub\":\"x\"}"))])
			.collect::<Vec<_>>()
	);

	let commit = exec(&mut s, "COMMIT").await;
	assert_eq!(commit.error.as_ref().map(|(c, _)| c.as_str()), Some("23503"), "{commit:?}");
	assert_eq!(commit.ready_status, b'I');
	assert!(
		commit
			.parameter_status
			.iter()
			.any(|(name, value)| name == "application_name" && Some(value) == before[0].as_ref()),
		"{commit:?}"
	);
	assert_eq!(session_settings(&mut s).await, before);

	// Neither the block's NOTIFY nor its LISTEN took effect.
	run(&mut s, "NOTIFY cf_unheard, 'unheard'").await;
	assert_eq!(exec(&mut s, "SELECT 1").await.notifications, []);
	run(&mut s, "NOTIFY cf_heard, 'after'").await;
	let heard = exec(&mut listener, "SELECT 1").await.notifications;
	assert_eq!(heard, [(String::from("cf_heard"), String::from("after"))]);

	// The same holds for the implicit block of a query string whose commit is refused.
	let implicit = exec(
		&mut s,
		"INSERT INTO cf_parent (id) VALUES (7); SET application_name = 'implicit'; \
		 INSERT INTO cf_child (id, pid) VALUES (2, 999)",
	)
	.await;
	assert_eq!(implicit.error.as_ref().map(|(c, _)| c.as_str()), Some("23503"), "{implicit:?}");
	assert!(
		implicit
			.parameter_status
			.iter()
			.any(|(name, value)| name == "application_name" && Some(value) == before[0].as_ref()),
		"{implicit:?}"
	);
	assert_eq!(session_settings(&mut s).await, before);
	assert_eq!(rows(&mut s, "SELECT id FROM cf_parent").await, Vec::<Vec<Option<String>>>::new());

	// A block that commits keeps its plain SET.
	run(&mut s, "BEGIN").await;
	run(&mut s, "SET application_name = 'kept'").await;
	run(&mut s, "COMMIT").await;
	assert_eq!(rows(&mut s, "SHOW application_name").await, vec![vec![Some("kept".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn a_quoted_savepoint_name_keeps_its_case() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE TABLE sp_case (id integer PRIMARY KEY)").await;

	// A quoted name is exact, so `"Foo"` and `foo` are two savepoints.
	run(&mut s, "BEGIN").await;
	run(&mut s, "SAVEPOINT \"Foo\"").await;
	run(&mut s, "INSERT INTO sp_case (id) VALUES (1)").await;
	let r = exec(&mut s, "ROLLBACK TO \"foo\"").await;
	assert_eq!(r.error.map(|(code, _)| code).as_deref(), Some("3B001"));
	run(&mut s, "ROLLBACK").await;

	// An unquoted name folds to lower case, so `FOO` is `foo`; rolling back to `"Foo"`, the
	// earlier savepoint, undoes the writes after both.
	run(&mut s, "BEGIN").await;
	run(&mut s, "SAVEPOINT \"Foo\"").await;
	run(&mut s, "INSERT INTO sp_case (id) VALUES (1)").await;
	run(&mut s, "SAVEPOINT foo").await;
	run(&mut s, "INSERT INTO sp_case (id) VALUES (2)").await;
	run(&mut s, "ROLLBACK TO FOO").await;
	assert_eq!(
		rows(&mut s, "SELECT id FROM sp_case ORDER BY id").await,
		vec![vec![Some("1".to_owned())]]
	);
	run(&mut s, "ROLLBACK TO \"Foo\"").await;
	assert!(rows(&mut s, "SELECT id FROM sp_case").await.is_empty());
	run(&mut s, "COMMIT").await;

	// A quoted name may hold spaces, and rolling back to it undoes the writes after it.
	run(&mut s, "BEGIN").await;
	run(&mut s, "SAVEPOINT \"before import\"").await;
	run(&mut s, "INSERT INTO sp_case (id) VALUES (3)").await;
	run(&mut s, "ROLLBACK TO SAVEPOINT \"before import\"").await;
	run(&mut s, "RELEASE \"before import\"").await;
	run(&mut s, "COMMIT").await;
	assert!(rows(&mut s, "SELECT id FROM sp_case").await.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_failing_control_statement_rolls_back_the_string_it_ends() {
	let (addr, shutdown) = start().await;
	let mut s = connect(addr).await;
	run(&mut s, "CREATE TABLE ctl_items (id integer PRIMARY KEY)").await;

	// Each string writes a row and then fails on a control statement: the string is one
	// transaction block, so the row it wrote is not kept.
	let long_payload = "x".repeat(8000);
	for (sql, code) in [
		(format!("INSERT INTO ctl_items (id) VALUES (1); NOTIFY ch, '{long_payload}'"), "22023"),
		(String::from("INSERT INTO ctl_items (id) VALUES (2); SET no_such_setting = 1"), "42704"),
	] {
		let reply = exec(&mut s, &sql).await;
		assert_eq!(reply.error.as_ref().map(|(c, _)| c.as_str()), Some(code), "{reply:?}");
		assert_eq!(reply.ready_status, b'I', "{reply:?}");
	}
	assert_eq!(rows(&mut s, "SELECT id FROM ctl_items").await, Vec::<Vec<Option<String>>>::new());
	shutdown.cancel();
}
