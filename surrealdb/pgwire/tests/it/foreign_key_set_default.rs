//! `ON DELETE SET DEFAULT` of a foreign key: deleting the row a column links to gives the
//! referencing row the default of the column, and a default that names no row refuses the delete
//! as the foreign key violation it is. A key added by `ALTER TABLE` over a column that has a
//! default, in a request of its own as a schema tool sends it, keeps that default.
//!
//! The action is the strategy of a `REFERENCE`, which the catalog lists by its exact shape: the
//! strategy the endpoint wrote is listed as `SET DEFAULT` and a change of the default of the
//! column states it again, and a `THEN` block written in SurrealQL is listed as `NO ACTION` and
//! is left as it was written by a change of the default.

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

/// Run `surql`, SurrealQL, as the owner of the `test`/`test` database.
async fn surql(ds: &Datastore, sql: &str) {
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds.execute(sql, &session, None).await.expect("a SurrealQL request") {
		result.result.unwrap_or_else(|err| panic!("{sql}: {err}"));
	}
}

/// A server over a datastore whose `test`/`test` database exists, and the datastore itself, for
/// what only SurrealQL can write.
async fn start_over() -> (std::net::SocketAddr, CancellationToken, Arc<Datastore>) {
	let ds = Datastore::new("memory").await.expect("a datastore");
	surql(&ds, "DEFINE NAMESPACE test; DEFINE DATABASE test").await;
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("an address");
	let addr =
		surrealdb_pgwire::start(bind_addr, Arc::clone(&ds), ready, shutdown.clone(), None, None)
			.await
			.expect("a pgwire server");
	(addr, shutdown, ds)
}

/// A server over a datastore whose `test`/`test` database exists.
async fn start() -> (std::net::SocketAddr, CancellationToken) {
	let (addr, shutdown, _) = start_over().await;
	(addr, shutdown)
}

type Message = (u8, Vec<u8>);

async fn read_until_ready(stream: &mut TcpStream) -> Vec<Message> {
	let mut messages = Vec::new();
	let res = timeout(Duration::from_secs(10), async {
		loop {
			let msg_type = stream.read_u8().await?;
			let msg_len = stream.read_i32().await? as usize;
			let mut payload = vec![0u8; msg_len - 4];
			stream.read_exact(&mut payload).await?;
			messages.push((msg_type, payload));
			if msg_type == b'Z' {
				break;
			}
		}
		Ok::<_, std::io::Error>(())
	})
	.await;
	assert!(res.is_ok(), "timed out waiting for ReadyForQuery");
	messages
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("a connection");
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
	let mut packet = BytesMut::new();
	packet.put_i32((body.len() + 4) as i32);
	packet.put(body);
	stream.write_all(&packet).await.expect("a startup message");
	for (kind, payload) in read_until_ready(&mut stream).await {
		assert_ne!(kind, b'E', "{:?}", Violation::of(&payload));
	}
	stream
}

/// The fields of an ErrorResponse a driver reads.
#[derive(Debug, Default)]
struct Violation {
	code: String,
	message: String,
}

impl Violation {
	fn of(payload: &[u8]) -> Self {
		let mut violation = Self::default();
		for field in payload.split(|byte| *byte == 0) {
			let Some((&kind, text)) = field.split_first() else {
				break;
			};
			let text = String::from_utf8_lossy(text).into_owned();
			match kind {
				b'C' => violation.code = text,
				b'M' => violation.message = text,
				_ => {}
			}
		}
		violation
	}
}

/// What a client sees of one simple query: the text of each cell of each row, and the error.
#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<Violation>,
}

async fn simple(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut query = sql.as_bytes().to_vec();
	query.push(0);
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((query.len() + 4) as i32);
	packet.put_slice(&query);
	stream.write_all(&packet).await.expect("a query");
	let mut reply = Reply::default();
	for (kind, payload) in read_until_ready(stream).await {
		let mut cur = &payload[..];
		match kind {
			b'E' => reply.error = Some(Violation::of(&payload)),
			b'D' => {
				let count = cur.get_i16();
				reply.rows.push(
					(0..count)
						.map(|_| {
							let len = cur.get_i32();
							(len >= 0).then(|| {
								let cell =
									String::from_utf8_lossy(&cur[..len as usize]).into_owned();
								cur.advance(len as usize);
								cell
							})
						})
						.collect(),
				);
			}
			_ => {}
		}
	}
	reply
}

async fn run(stream: &mut TcpStream, statements: &[&str]) {
	for sql in statements {
		let reply = simple(stream, sql).await;
		assert!(reply.error.is_none(), "{sql}: {reply:?}");
	}
}

/// The `(id, user_id)` pairs of `sd_profile`, in `id` order, as text.
async fn profiles(stream: &mut TcpStream) -> Vec<(String, Option<String>)> {
	let sql = "SELECT id, user_id FROM sd_profile ORDER BY id";
	let reply = simple(stream, sql).await;
	assert!(reply.error.is_none(), "{sql}: {reply:?}");
	reply
		.rows
		.into_iter()
		.map(|row| match row.as_slice() {
			[Some(id), user_id] => (id.clone(), user_id.clone()),
			_ => panic!("an id and a user_id were expected: {row:?}"),
		})
		.collect()
}

fn pairs(rows: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
	rows.iter().map(|(id, user)| ((*id).to_owned(), user.map(str::to_owned))).collect()
}

#[tokio::test]
async fn a_deleted_row_gives_the_rows_that_link_to_it_the_default_of_their_column() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT NOT NULL DEFAULT 2 \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT)",
			"INSERT INTO sd_user (id) VALUES (1), (2)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1), (2, 2)",
			"DELETE FROM sd_user WHERE id = 1",
		],
	)
	.await;
	assert_eq!(profiles(&mut stream).await, pairs(&[("1", Some("2")), ("2", Some("2"))]));

	let reply = simple(
		&mut stream,
		"SELECT conname, confdeltype FROM pg_constraint WHERE conname = 'sd_profile_user_id_fkey'",
	)
	.await;
	assert_eq!(
		reply.rows,
		vec![vec![Some("sd_profile_user_id_fkey".to_owned()), Some("d".to_owned())]]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_default_that_names_no_row_refuses_the_delete_as_a_foreign_key_violation() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT NOT NULL DEFAULT 2 \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT)",
			"INSERT INTO sd_user (id) VALUES (1)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1)",
		],
	)
	.await;

	let reply = simple(&mut stream, "DELETE FROM sd_user WHERE id = 1").await;
	let error = reply.error.expect("the delete is refused");
	assert_eq!(error.code, "23503", "{error:?}");
	assert!(
		error.message.contains(
			"insert or update on table \"sd_profile\" violates foreign key constraint \"sd_profile_user_id_fkey\""
		),
		"{error:?}"
	);
	// The delete did not happen: the row is still there, and still linked to it.
	let users = simple(&mut stream, "SELECT id FROM sd_user").await;
	assert_eq!(users.rows, vec![vec![Some("1".to_owned())]]);
	assert_eq!(profiles(&mut stream).await, pairs(&[("1", Some("1"))]));
	shutdown.cancel();
}

#[tokio::test]
async fn a_default_that_is_the_deleted_row_refuses_the_delete() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT NOT NULL DEFAULT 2 \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT)",
			"INSERT INTO sd_user (id) VALUES (1), (2)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 2), (2, 1)",
		],
	)
	.await;

	// The row that holds the default would keep its link to a row that is gone.
	let reply = simple(&mut stream, "DELETE FROM sd_user WHERE id = 2").await;
	let error = reply.error.expect("the delete is refused");
	assert_eq!(error.code, "23503", "{error:?}");
	assert!(
		error.message.contains(
			"update or delete on table \"sd_user\" violates foreign key constraint \"sd_profile_user_id_fkey\" on table \"sd_profile\""
		),
		"{error:?}"
	);
	let users = simple(&mut stream, "SELECT id FROM sd_user ORDER BY id").await;
	assert_eq!(users.rows, vec![vec![Some("1".to_owned())], vec![Some("2".to_owned())]]);
	assert_eq!(profiles(&mut stream).await, pairs(&[("1", Some("2")), ("2", Some("1"))]));
	shutdown.cancel();
}

/// A default that is read more than once is one value for the check and another for the write, and
/// the write can name the row being deleted after the check let it through. PostgreSQL reads the
/// default once for each row it gives it to, so a delete either is refused (23503, nothing
/// changes) or leaves every row linking to a row that exists.
#[tokio::test]
async fn a_volatile_default_is_read_once_so_no_delete_leaves_a_link_to_the_deleted_row() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	let (mut refused, mut accepted) = (0, 0);
	for round in 0..40 {
		run(
			&mut stream,
			&[
				"DROP TABLE IF EXISTS sd_child",
				"DROP TABLE IF EXISTS sd_parent",
				"CREATE TABLE sd_parent (id INT PRIMARY KEY)",
				"INSERT INTO sd_parent (id) VALUES (0), (1)",
				"CREATE TABLE sd_child (id INT PRIMARY KEY, p INT NOT NULL \
				 DEFAULT floor(random() * 2)::int REFERENCES sd_parent(id) ON DELETE SET DEFAULT)",
				"INSERT INTO sd_child (id, p) VALUES (1, 0), (2, 0)",
			],
		)
		.await;
		let reply = simple(&mut stream, "DELETE FROM sd_parent WHERE id = 0").await;
		let parents = simple(&mut stream, "SELECT id FROM sd_parent ORDER BY id").await;
		let children = simple(&mut stream, "SELECT p FROM sd_child ORDER BY id").await;
		let cell = |value: &str| vec![Some(value.to_owned())];
		if let Some(error) = reply.error {
			refused += 1;
			assert_eq!(error.code, "23503", "round {round}: {error:?}");
			assert_eq!(parents.rows, vec![cell("0"), cell("1")], "round {round}: nothing changed");
			assert_eq!(children.rows, vec![cell("0"), cell("0")], "round {round}: nothing changed");
		} else {
			accepted += 1;
			assert_eq!(parents.rows, vec![cell("1")], "round {round}: the row is deleted");
			assert_eq!(
				children.rows,
				vec![cell("1"), cell("1")],
				"round {round}: every row names the row that is left, none the deleted one"
			);
		}
	}
	assert_eq!(refused + accepted, 40);
	shutdown.cancel();
}

#[tokio::test]
async fn a_column_with_no_default_is_set_to_null() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT)",
			"INSERT INTO sd_user (id) VALUES (1)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1)",
			"DELETE FROM sd_user WHERE id = 1",
		],
	)
	.await;
	assert_eq!(profiles(&mut stream).await, pairs(&[("1", None)]));
	shutdown.cancel();
}

#[tokio::test]
async fn a_key_added_over_a_column_with_a_default_keeps_the_default_for_the_action() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	// Each statement is a request of its own, as a schema tool sends them: the key is added by a
	// request that knows the column and its default only from the database.
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT NOT NULL DEFAULT 2)",
			"INSERT INTO sd_user (id) VALUES (1), (2), (3)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1)",
			"ALTER TABLE sd_profile ADD CONSTRAINT sd_profile_user_id_fkey FOREIGN KEY (user_id) \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT ON UPDATE CASCADE",
			"INSERT INTO sd_profile (id) VALUES (2)",
		],
	)
	.await;
	assert_eq!(profiles(&mut stream).await, pairs(&[("1", Some("1")), ("2", Some("2"))]));

	run(&mut stream, &["DELETE FROM sd_user WHERE id = 1"]).await;
	assert_eq!(profiles(&mut stream).await, pairs(&[("1", Some("2")), ("2", Some("2"))]));

	// A new default is the one the action gives.
	run(
		&mut stream,
		&[
			"ALTER TABLE sd_profile ALTER COLUMN user_id SET DEFAULT 3",
			"INSERT INTO sd_profile (id, user_id) VALUES (3, 3)",
			"DELETE FROM sd_user WHERE id = 2",
		],
	)
	.await;
	assert_eq!(
		profiles(&mut stream).await,
		pairs(&[("1", Some("3")), ("2", Some("3")), ("3", Some("3"))])
	);

	let reply = simple(
		&mut stream,
		"SELECT confdeltype FROM pg_constraint WHERE conname = 'sd_profile_user_id_fkey'",
	)
	.await;
	assert_eq!(reply.rows, vec![vec![Some("d".to_owned())]]);
	shutdown.cancel();
}

/// The `confdeltype` the catalog lists for the foreign key `constraint`.
async fn action_of(stream: &mut TcpStream, constraint: &str) -> String {
	let sql = format!("SELECT confdeltype FROM pg_constraint WHERE conname = '{constraint}'");
	let reply = simple(stream, &sql).await;
	assert!(reply.error.is_none(), "{sql}: {reply:?}");
	match reply.rows.as_slice() {
		[row] => match row.as_slice() {
			[Some(action)] => action.clone(),
			_ => panic!("an action was expected: {row:?}"),
		},
		rows => panic!("one foreign key was expected: {rows:?}"),
	}
}

/// The `confdeltype` the catalog lists for the foreign key of `sd_profile.user_id`.
async fn delete_action(stream: &mut TcpStream) -> String {
	action_of(stream, "sd_profile_user_id_fkey").await
}

#[tokio::test]
async fn the_action_the_endpoint_wrote_is_listed_and_follows_every_change_of_the_default() {
	let (addr, shutdown) = start().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT DEFAULT 2 \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT)",
			"INSERT INTO sd_user (id) VALUES (1), (2), (3)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1), (2, 3)",
		],
	)
	.await;
	assert_eq!(delete_action(&mut stream).await, "d");

	run(&mut stream, &["ALTER TABLE sd_profile ALTER COLUMN user_id SET DEFAULT 3"]).await;
	assert_eq!(delete_action(&mut stream).await, "d", "the action is listed after the change");
	run(&mut stream, &["DELETE FROM sd_user WHERE id = 1"]).await;
	assert_eq!(
		profiles(&mut stream).await,
		pairs(&[("1", Some("3")), ("2", Some("3"))]),
		"the new default is the one the action gives"
	);

	run(&mut stream, &["ALTER TABLE sd_profile ALTER COLUMN user_id DROP DEFAULT"]).await;
	assert_eq!(delete_action(&mut stream).await, "d", "the action is listed after the drop");
	run(&mut stream, &["DELETE FROM sd_user WHERE id = 3"]).await;
	assert_eq!(
		profiles(&mut stream).await,
		pairs(&[("1", None), ("2", None)]),
		"a column with no default is set to NULL"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_block_written_in_surrealql_is_no_action_and_a_change_of_the_default_leaves_it() {
	let (addr, shutdown, ds) = start_over().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT DEFAULT 2 \
			 REFERENCES sd_user(id))",
			"INSERT INTO sd_user (id) VALUES (1), (2), (3)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1), (2, 2)",
		],
	)
	.await;
	assert_eq!(delete_action(&mut stream).await, "a");
	// A block of one `UPDATE $this` that assigns the column a value of its own, not the default of
	// the column, is not the action.
	surql(
		&ds,
		"ALTER FIELD user_id ON sd_profile REFERENCE ON DELETE THEN { UPDATE $this SET user_id = sd_user:3 }",
	)
	.await;
	assert_eq!(
		delete_action(&mut stream).await,
		"a",
		"a block that is not the one the endpoint writes is not listed as SET DEFAULT"
	);

	// A change of the default of the column does not state the block again.
	run(&mut stream, &["ALTER TABLE sd_profile ALTER COLUMN user_id SET DEFAULT 2"]).await;
	assert_eq!(delete_action(&mut stream).await, "a");
	run(&mut stream, &["ALTER TABLE sd_profile ALTER COLUMN user_id DROP DEFAULT"]).await;
	assert_eq!(delete_action(&mut stream).await, "a");
	run(&mut stream, &["DELETE FROM sd_user WHERE id = 1"]).await;
	assert_eq!(
		profiles(&mut stream).await,
		pairs(&[("1", Some("3")), ("2", Some("2"))]),
		"the block the user wrote still runs, and no default replaced its value"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_block_that_assigns_another_field_is_not_the_action_of_the_column() {
	let (addr, shutdown, ds) = start_over().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, user_id INT DEFAULT 2 \
			 REFERENCES sd_user(id), note TEXT)",
			"INSERT INTO sd_user (id) VALUES (1), (2)",
			"INSERT INTO sd_profile (id, user_id) VALUES (1, 1)",
		],
	)
	.await;
	surql(
		&ds,
		"ALTER FIELD user_id ON sd_profile REFERENCE ON DELETE THEN { UPDATE $this SET note = 'gone' RETURN NONE }",
	)
	.await;
	assert_eq!(delete_action(&mut stream).await, "a");
	run(&mut stream, &["ALTER TABLE sd_profile ALTER COLUMN user_id SET DEFAULT 2"]).await;
	assert_eq!(delete_action(&mut stream).await, "a");
	run(&mut stream, &["DELETE FROM sd_user WHERE id = 1"]).await;
	let reply = simple(&mut stream, "SELECT user_id, note FROM sd_profile").await;
	assert!(reply.error.is_none(), "{reply:?}");
	assert_eq!(
		reply.rows,
		vec![vec![Some("1".to_owned()), Some("gone".to_owned())]],
		"the block the user wrote ran as it was written"
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_block_the_endpoint_wrote_is_still_its_action_when_it_is_stored_again_as_text() {
	let (addr, shutdown, ds) = start_over().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		&[
			"CREATE TABLE sd_user (id INT PRIMARY KEY)",
			"CREATE TABLE sd_profile (id INT PRIMARY KEY, \"userId\" INT DEFAULT 2 \
			 REFERENCES sd_user(id) ON DELETE SET DEFAULT)",
			"INSERT INTO sd_user (id) VALUES (1), (2), (3)",
			"INSERT INTO sd_profile (id, \"userId\") VALUES (1, 1)",
		],
	)
	.await;
	assert_eq!(action_of(&mut stream, "sd_profile_userId_fkey").await, "d");

	// The definition the endpoint wrote, as the engine prints it, written out in SurrealQL as
	// an export of the database holds it: parsed again, it is the same block.
	surql(
		&ds,
		"ALTER FIELD userId ON sd_profile REFERENCE ON DELETE THEN { \
		 LET $assigned = sd_user:2; \
		 IF $assigned = $reference THEN \
		 THROW 'update or delete on table \"sd_user\" violates foreign key constraint \
		 \"sd_profile_userId_fkey\" on table \"sd_profile\"' END; \
		 UPDATE $this SET userId = $assigned RETURN NONE; }",
	)
	.await;
	assert_eq!(
		action_of(&mut stream, "sd_profile_userId_fkey").await,
		"d",
		"the block parsed from its text is the action of the column"
	);

	// A change of the default states it again, for a column whose name is not lower case.
	run(&mut stream, &["ALTER TABLE sd_profile ALTER COLUMN \"userId\" SET DEFAULT 3"]).await;
	assert_eq!(action_of(&mut stream, "sd_profile_userId_fkey").await, "d");
	run(&mut stream, &["DELETE FROM sd_user WHERE id = 1"]).await;
	let sql = "SELECT \"userId\" FROM sd_profile";
	let reply = simple(&mut stream, sql).await;
	assert!(reply.error.is_none(), "{sql}: {reply:?}");
	assert_eq!(reply.rows, vec![vec![Some("3".to_owned())]], "the new default is the one given");
	shutdown.cancel();
}
