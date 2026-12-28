//! End-to-end PostgreSQL 18 wire tests for Phase 5B.3 (Object ACLs & Enforced Row-Level Security):
//! - Table-level and column-level `GRANT` / `REVOKE`, `42501` refusal on unauthorized access, and
//!   owner-only gating on security DDL (`GRANT`, `REVOKE`, `CREATE POLICY`, `DROP POLICY`, `ALTER
//!   TABLE ... ROW LEVEL SECURITY`).
//! - Live `has_table_privilege` / `has_column_privilege` evaluation.
//! - `ENABLE ROW LEVEL SECURITY` default-deny, `PERMISSIVE` (OR) + `RESTRICTIVE` (AND) policy
//!   composition, `USING` filtering on `SELECT` / `UPDATE` / `DELETE` / `LEFT JOIN`, atomic `WITH
//!   CHECK` enforcement (`42501`) on `INSERT` / `UPDATE`, and `FORCE ROW LEVEL SECURITY` enforced
//!   even against the table owner.
//! - `pg_policies`, `pg_class.relrowsecurity`, `pg_class.relforcerowsecurity`, `pg_class.relacl`,
//!   `ALTER POLICY ... RENAME TO`, and `DROP POLICY [IF EXISTS]`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::{Buf, BufMut, BytesMut};
use sha2::{Digest as _, Sha256};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

async fn start_auth_server() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	let owner = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute(
			"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
			 DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test; \
			 DEFINE USER alice ON DATABASE PASSWORD 'alicepass' ROLES EDITOR; \
			 DEFINE USER bob ON DATABASE PASSWORD 'bobpass' ROLES EDITOR; \
			 DEFINE USER vic ON DATABASE PASSWORD 'vicpass' ROLES VIEWER;",
			&owner,
			None,
		)
		.await
		.expect("setup")
	{
		result.result.expect("setup statement");
	}
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("bind addr");
	let addr =
		surrealdb_pgwire::start(bind_addr, Arc::clone(&ds), ready, shutdown.clone(), None, None)
			.await
			.expect("pgwire server");
	(addr, ds, shutdown)
}

type Message = (u8, Vec<u8>);

async fn read_message(stream: &mut TcpStream) -> Message {
	let msg_type = stream.read_u8().await.expect("msg type");
	let msg_len = stream.read_i32().await.expect("msg len") as usize;
	let mut payload = vec![0u8; msg_len - 4];
	if !payload.is_empty() {
		stream.read_exact(&mut payload).await.expect("msg payload");
	}
	(msg_type, payload)
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<Message> {
	let mut messages = Vec::new();
	let res = timeout(Duration::from_secs(10), async {
		loop {
			let msg = read_message(stream).await;
			let done = msg.0 == b'Z';
			messages.push(msg);
			if done {
				break;
			}
		}
	})
	.await;
	assert!(res.is_ok(), "timed out waiting for ReadyForQuery");
	messages
}

fn error_fields(payload: &[u8]) -> (String, String) {
	let (mut code, mut message) = (String::new(), String::new());
	for field in payload.split(|byte| *byte == 0) {
		let Some((&kind, text)) = field.split_first() else {
			break;
		};
		match kind {
			b'C' => code = String::from_utf8_lossy(text).into_owned(),
			b'M' => message = String::from_utf8_lossy(text).into_owned(),
			_ => {}
		}
	}
	(code, message)
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
	let mut key_block = [0u8; 64];
	if key.len() > 64 {
		let h = Sha256::digest(key);
		key_block[..32].copy_from_slice(&h);
	} else {
		key_block[..key.len()].copy_from_slice(key);
	}
	let mut ipad = [0x36u8; 64];
	let mut opad = [0x5cu8; 64];
	for i in 0..64 {
		ipad[i] ^= key_block[i];
		opad[i] ^= key_block[i];
	}
	let mut inner = Sha256::new();
	inner.update(ipad);
	inner.update(data);
	let inner_hash = inner.finalize();

	let mut outer = Sha256::new();
	outer.update(opad);
	outer.update(inner_hash);
	outer.finalize().into()
}

fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
	let mut salt_block = Vec::with_capacity(salt.len() + 4);
	salt_block.extend_from_slice(salt);
	salt_block.extend_from_slice(&1u32.to_be_bytes());
	let mut u = hmac_sha256(password, &salt_block);
	let mut out = u;
	for _ in 1..iterations {
		u = hmac_sha256(password, &u);
		for i in 0..32 {
			out[i] ^= u[i];
		}
	}
	out
}

async fn connect_as(addr: SocketAddr, user: &str, password: &str) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196_608);
	for (key, value) in [("user", user), ("database", "test/test"), ("options", "-c dialect=pgsql")]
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
	stream.write_all(&packet).await.expect("startup");

	let client_first_bare = format!("n={user},r=clientNonce123456");
	let gs2_header = "n,,";
	let mut expected_server_sig: Option<String> = None;

	loop {
		let (kind, payload) = read_message(&mut stream).await;
		match kind {
			b'R' => {
				let auth = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
				match auth {
					3 => {
						let mut pw = BytesMut::new();
						pw.put_u8(b'p');
						pw.put_i32((4 + password.len() + 1) as i32);
						pw.put_slice(password.as_bytes());
						pw.put_u8(0);
						stream.write_all(&pw).await.expect("send password");
					}
					10 => {
						// AuthenticationSASL -> respond with SASLInitialResponse (SCRAM-SHA-256).
						let mech = "SCRAM-SHA-256";
						let client_first = format!("{gs2_header}{client_first_bare}");
						let mut sasl = BytesMut::new();
						sasl.put_slice(mech.as_bytes());
						sasl.put_u8(0);
						sasl.put_i32(client_first.len() as i32);
						sasl.put_slice(client_first.as_bytes());
						let mut pkt = BytesMut::new();
						pkt.put_u8(b'p');
						pkt.put_i32((4 + sasl.len()) as i32);
						pkt.put(sasl);
						stream.write_all(&pkt).await.expect("send SASLInitialResponse");
					}
					11 => {
						// AuthenticationSASLContinue -> compute SCRAM-SHA-256 client-final.
						let server_first =
							std::str::from_utf8(&payload[4..]).expect("server_first utf8");
						let (mut combined_nonce, mut salt_b64, mut iterations) = ("", "", 0u32);
						for part in server_first.split(',') {
							if let Some(v) = part.strip_prefix("r=") {
								combined_nonce = v;
							} else if let Some(v) = part.strip_prefix("s=") {
								salt_b64 = v;
							} else if let Some(v) = part.strip_prefix("i=") {
								iterations = v.parse().expect("iterations");
							}
						}
						let salt = STANDARD.decode(salt_b64).expect("salt b64");
						let cbind_b64 = STANDARD.encode(gs2_header.as_bytes());
						let client_final_without_proof =
							format!("c={cbind_b64},r={combined_nonce}");
						let auth_message = format!(
							"{client_first_bare},{server_first},{client_final_without_proof}"
						);
						let salted = pbkdf2_hmac_sha256(password.as_bytes(), &salt, iterations);
						let client_key = hmac_sha256(&salted, b"Client Key");
						let stored_key: [u8; 32] = Sha256::digest(client_key).into();
						let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
						let mut proof = [0u8; 32];
						for i in 0..32 {
							proof[i] = client_key[i] ^ client_sig[i];
						}
						let server_key = hmac_sha256(&salted, b"Server Key");
						expected_server_sig = Some(
							STANDARD.encode(hmac_sha256(&server_key, auth_message.as_bytes())),
						);
						let client_final =
							format!("{client_final_without_proof},p={}", STANDARD.encode(proof));
						let mut pkt = BytesMut::new();
						pkt.put_u8(b'p');
						pkt.put_i32((4 + client_final.len()) as i32);
						pkt.put_slice(client_final.as_bytes());
						stream.write_all(&pkt).await.expect("send SASLResponse");
					}
					12 => {
						let server_final =
							std::str::from_utf8(&payload[4..]).expect("server_final utf8");
						if let Some(expected) = &expected_server_sig {
							assert_eq!(server_final, format!("v={expected}"));
						}
					}
					_ => {}
				}
			}
			b'E' => panic!("auth failed for {user}: {:?}", error_fields(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	stream
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	tags: Vec<String>,
	error: Option<(String, String)>,
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut packet = BytesMut::new();
	packet.put_u8(b'Q');
	packet.put_i32((sql.len() + 5) as i32);
	packet.put_slice(sql.as_bytes());
	packet.put_u8(0);
	stream.write_all(&packet).await.expect("write query");

	let mut reply = Reply::default();
	for (kind, payload) in read_until_ready(stream).await {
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
						let n = len as usize;
						let val = String::from_utf8_lossy(&cur[..n]).into_owned();
						cur.advance(n);
						row.push(Some(val));
					}
				}
				reply.rows.push(row);
			}
			b'C' => {
				let end = payload.iter().position(|b| *b == 0).unwrap_or(payload.len());
				reply.tags.push(String::from_utf8_lossy(&payload[..end]).into_owned());
			}
			b'E' => reply.error = Some(error_fields(&payload)),
			_ => {}
		}
	}
	reply
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let reply = query(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("{sql} failed ({code}): {msg}");
	}
	reply.rows
}

#[tokio::test]
async fn pg_object_acls_table_and_column_grants_revoke_and_privilege_functions() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(&mut root, "CREATE TABLE accounts (id INT PRIMARY KEY, label TEXT, secret TEXT)").await;
	run(&mut root, "INSERT INTO accounts (id, label, secret) VALUES (1, 'checking', 's3cr3t')")
		.await;

	// Grant alice SELECT and INSERT on `accounts`; ACL enforcement turns on for `accounts`.
	let grant_reply = query(&mut root, "GRANT SELECT, INSERT ON accounts TO alice").await;
	assert_eq!(grant_reply.error, None);
	assert_eq!(grant_reply.tags, vec!["GRANT"]);

	// Alice can SELECT and INSERT, but not UPDATE or DELETE.
	assert_eq!(
		run(&mut alice, "SELECT id, label FROM accounts ORDER BY id").await,
		vec![vec![Some("1".into()), Some("checking".into())]]
	);
	run(&mut alice, "INSERT INTO accounts (id, label, secret) VALUES (2, 'savings', 'hidden')")
		.await;

	let err = query(&mut alice, "UPDATE accounts SET label = 'bad' WHERE id = 1")
		.await
		.error
		.expect("UPDATE denied");
	assert_eq!(err.0, "42501", "expected 42501 on denied UPDATE: {}", err.1);

	let err =
		query(&mut alice, "DELETE FROM accounts WHERE id = 1").await.error.expect("DELETE denied");
	assert_eq!(err.0, "42501", "expected 42501 on denied DELETE: {}", err.1);

	// Bob has no grants -> SELECT fails closed with 42501.
	let err = query(&mut bob, "SELECT id FROM accounts").await.error.expect("SELECT denied");
	assert_eq!(err.0, "42501", "expected 42501 for ungranted bob: {}", err.1);

	// Non-owner cannot execute GRANT, REVOKE, CREATE POLICY, or ENABLE ROW LEVEL SECURITY.
	for ddl in [
		"GRANT SELECT ON accounts TO bob",
		"REVOKE SELECT ON accounts FROM alice",
		"CREATE POLICY p ON accounts FOR SELECT USING (true)",
		"ALTER TABLE accounts ENABLE ROW LEVEL SECURITY",
	] {
		let err = query(&mut alice, ddl).await.error.expect("non-owner security DDL denied");
		assert_eq!(err.0, "42501", "expected 42501 for `{ddl}`: {}", err.1);
	}

	// Column-level GRANT for bob: SELECT (id, label), UPDATE (label).
	run(&mut root, "GRANT SELECT (id, label), UPDATE (label) ON accounts TO bob").await;
	assert_eq!(
		run(&mut bob, "SELECT id, label FROM accounts ORDER BY id").await,
		vec![
			vec![Some("1".into()), Some("checking".into())],
			vec![Some("2".into()), Some("savings".into())],
		]
	);
	let err = query(&mut bob, "SELECT secret FROM accounts").await.error.expect("column denied");
	assert_eq!(err.0, "42501", "expected 42501 on denied column SELECT: {}", err.1);
	let err = query(&mut bob, "SELECT * FROM accounts").await.error.expect("wildcard denied");
	assert_eq!(err.0, "42501", "expected 42501 on wildcard SELECT: {}", err.1);

	run(&mut bob, "UPDATE accounts SET label = 'checking-v2' WHERE id = 1").await;
	let err = query(&mut bob, "UPDATE accounts SET secret = 'oops' WHERE id = 1")
		.await
		.error
		.expect("column UPDATE denied");
	assert_eq!(err.0, "42501", "expected 42501 on denied column UPDATE: {}", err.1);

	// Live privilege functions & pg_class.relacl.
	assert_eq!(
		run(
			&mut alice,
			"SELECT has_table_privilege('accounts', 'SELECT'), \
			        has_table_privilege('accounts', 'DELETE')"
		)
		.await,
		vec![vec![Some("t".into()), Some("f".into())]]
	);
	assert_eq!(
		run(
			&mut bob,
			"SELECT has_column_privilege('accounts', 'label', 'SELECT'), \
			        has_column_privilege('accounts', 'secret', 'SELECT'), \
			        has_column_privilege('accounts', 'label', 'UPDATE')"
		)
		.await,
		vec![vec![Some("t".into()), Some("f".into()), Some("t".into())]]
	);
	// A privilege named by an expression the plan cannot read is refused for a user the answer
	// could be false for, rather than answered `true`; a user who holds every privilege is
	// answered `true` whatever the arguments.
	for sql in [
		"SELECT has_table_privilege('accounts', lower('DELETE'))",
		"SELECT has_table_privilege(relname, 'DELETE') FROM pg_class WHERE relname = 'accounts'",
		"SELECT has_column_privilege('accounts', 'secret', lower('SELECT'))",
	] {
		let err =
			query(&mut alice, sql).await.error.expect("a non-literal privilege check is refused");
		assert_eq!(err.0, "0A000", "{sql}: {}", err.1);
	}
	assert_eq!(
		run(&mut root, "SELECT has_table_privilege('accounts', lower('DELETE'))").await,
		vec![vec![Some("t".into())]]
	);
	let relacl = run(&mut root, "SELECT relacl FROM pg_class WHERE relname = 'accounts'").await;
	assert!(
		relacl[0][0].as_deref().unwrap_or("").contains("alice=ar/root"),
		"expected alice=ar/root in relacl, got {relacl:?}"
	);

	// REVOKE immediately removes access.
	let rev_reply = query(&mut root, "REVOKE INSERT ON accounts FROM alice").await;
	assert_eq!(rev_reply.error, None);
	assert_eq!(rev_reply.tags, vec!["REVOKE"]);

	let err = query(&mut alice, "INSERT INTO accounts (id, label, secret) VALUES (3, 'x', 'y')")
		.await
		.error
		.expect("INSERT denied after REVOKE");
	assert_eq!(err.0, "42501", "expected 42501 after REVOKE INSERT: {}", err.1);

	shutdown.cancel();
}

/// A locking clause needs the UPDATE privilege on each table it locks: a viewer, which may only
/// read, cannot hold a row lock that would block the writes of other sessions, and on a table
/// whose ACL is enforced an editor needs the UPDATE grant.
#[tokio::test]
async fn pg_locking_clause_requires_update_privilege() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;
	let mut vic = connect_as(addr, "vic", "vicpass").await;

	run(&mut root, "CREATE TABLE pacct (id INT PRIMARY KEY, bal INT)").await;
	run(&mut root, "CREATE TABLE pnote (id INT PRIMARY KEY, body TEXT)").await;
	run(&mut root, "INSERT INTO pacct (id, bal) VALUES (1, 10)").await;
	run(&mut root, "INSERT INTO pnote (id, body) VALUES (1, 'n')").await;

	assert_eq!(
		run(&mut vic, "SELECT bal FROM pacct WHERE id = 1").await,
		vec![vec![Some("10".into())]]
	);
	for sql in [
		"SELECT bal FROM pacct WHERE id = 1 FOR UPDATE",
		"SELECT bal FROM pacct WHERE id = 1 FOR NO KEY UPDATE",
		"SELECT bal FROM pacct WHERE id = 1 FOR SHARE",
		"SELECT bal FROM pacct WHERE id = 1 FOR KEY SHARE",
		"SELECT * FROM (SELECT bal FROM pacct WHERE id = 1 FOR UPDATE) AS s",
	] {
		let err = query(&mut vic, sql).await.error.expect("viewer lock denied");
		assert_eq!(err.0, "42501", "expected 42501 for viewer `{sql}`: {}", err.1);
	}

	// An editor locks a table whose ACL is not enforced.
	assert_eq!(
		run(&mut alice, "SELECT bal FROM pacct WHERE id = 1 FOR UPDATE").await,
		vec![vec![Some("10".into())]]
	);

	// With the ACL enforced, SELECT alone does not allow a lock.
	run(&mut root, "GRANT SELECT ON pacct TO alice").await;
	run(&mut root, "GRANT SELECT ON pnote TO alice").await;
	assert_eq!(
		run(&mut alice, "SELECT bal FROM pacct WHERE id = 1").await,
		vec![vec![Some("10".into())]]
	);
	let err = query(&mut alice, "SELECT bal FROM pacct WHERE id = 1 FOR SHARE")
		.await
		.error
		.expect("lock without UPDATE denied");
	assert_eq!(err.0, "42501", "expected 42501 for a lock without UPDATE: {}", err.1);

	// `OF` limits the check to the tables it names.
	run(&mut root, "GRANT UPDATE ON pnote TO alice").await;
	assert_eq!(
		run(
			&mut alice,
			"SELECT a.bal, n.body FROM pacct a JOIN pnote n ON n.id = a.id FOR UPDATE OF n"
		)
		.await,
		vec![vec![Some("10".into()), Some("n".into())]]
	);
	let err = query(
		&mut alice,
		"SELECT a.bal, n.body FROM pacct a JOIN pnote n ON n.id = a.id FOR UPDATE OF a",
	)
	.await
	.error
	.expect("lock of the ungranted table denied");
	assert_eq!(err.0, "42501", "expected 42501 for FOR UPDATE OF a: {}", err.1);

	run(&mut root, "GRANT UPDATE ON pacct TO alice").await;
	assert_eq!(
		run(&mut alice, "SELECT bal FROM pacct WHERE id = 1 FOR UPDATE").await,
		vec![vec![Some("10".into())]]
	);

	shutdown.cancel();
}

/// The engine lets only an owner write the SQL metadata table outside a SQL request, and an
/// editor's own SQL DDL, which writes its rows, still runs: a table with a `CHECK` constraint, a
/// column added with a default, a comment, and the table dropped with its rows.
#[tokio::test]
async fn pg_editor_ddl_writes_the_metadata_table() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;

	run(&mut alice, "CREATE TABLE ed_t (id INT PRIMARY KEY, n INT CHECK (n > 0), body TEXT)").await;
	run(&mut alice, "ALTER TABLE ed_t ADD COLUMN extra INT DEFAULT 5").await;
	run(&mut alice, "COMMENT ON TABLE ed_t IS 'kept'").await;
	run(&mut alice, "INSERT INTO ed_t (id, n, body) VALUES (1, 2, 'x')").await;
	let err = query(&mut alice, "INSERT INTO ed_t (id, n, body) VALUES (2, 0, 'y')")
		.await
		.error
		.expect("the CHECK constraint holds");
	assert_eq!(err.0, "23514", "expected a check violation: {}", err.1);
	assert_eq!(
		run(&mut alice, "SELECT id, extra FROM ed_t").await,
		vec![vec![Some("1".into()), Some("5".into())]]
	);
	run(&mut alice, "DROP TABLE ed_t").await;

	shutdown.cancel();
}

/// An event an editor defines in SurrealQL runs as stored code, not as a statement the SQL front
/// end lowered: when a SQL write fires it, its write of the SQL metadata table is refused like
/// any other write by the editor, and the grants an owner placed hold.
#[tokio::test]
async fn pg_editor_event_cannot_write_the_metadata_table_through_a_sql_write() {
	let (addr, ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(&mut root, "CREATE TABLE ev_pub (id INT PRIMARY KEY, v TEXT)").await;
	run(&mut root, "GRANT SELECT ON ev_pub TO alice").await;
	run(&mut root, "CREATE TABLE ev_x (id INT PRIMARY KEY)").await;
	run(&mut root, "GRANT INSERT ON ev_x TO alice").await;

	let editor = Session::editor().with_ns("test").with_db("test");
	for result in ds
		.execute(
			"DEFINE EVENT ev_wipe ON TABLE ev_x THEN { DELETE __sql_metadata };",
			&editor,
			None,
		)
		.await
		.expect("define event")
	{
		result.result.expect("an editor defines an event on a table");
	}

	let reply = query(&mut alice, "INSERT INTO ev_x (id) VALUES (1)").await;
	assert!(reply.error.is_some(), "the event's write of the metadata table must be refused");
	let err = query(&mut bob, "SELECT * FROM ev_pub").await.error.expect("still denied");
	assert_eq!(err.0, "42501", "the grants of ev_pub must hold: {}", err.1);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_row_level_security_permissive_restrictive_with_check_force_and_catalogs() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(
		&mut root,
		"CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, title TEXT, archived BOOLEAN)",
	)
	.await;
	run(&mut root, "CREATE TABLE folders (id INT PRIMARY KEY, doc_id INT, name TEXT)").await;
	run(
		&mut root,
		"INSERT INTO docs (id, owner, title, archived) VALUES \
		 (1, 'alice', 'alice-active', false), \
		 (2, 'alice', 'alice-old', true), \
		 (3, 'bob', 'bob-active', false), \
		 (4, 'root', 'root-doc', false)",
	)
	.await;
	run(
		&mut root,
		"INSERT INTO folders (id, doc_id, name) VALUES (10, 1, 'f-alice'), (20, 3, 'f-bob')",
	)
	.await;

	// Enable RLS with zero policies -> default-deny for non-owners, owner still sees everything.
	run(&mut root, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY").await;
	assert_eq!(run(&mut alice, "SELECT id FROM docs ORDER BY id").await.len(), 0);
	let err = query(
		&mut alice,
		"INSERT INTO docs (id, owner, title, archived) VALUES (99, 'alice', 'denied', false)",
	)
	.await
	.error
	.expect("default-deny INSERT");
	assert_eq!(err.0, "42501", "expected 42501 on default-deny INSERT: {}", err.1);
	assert_eq!(run(&mut root, "SELECT id FROM docs ORDER BY id").await.len(), 4);

	// Policy syntax/duplicate checks.
	let err = query(&mut root, "CREATE POLICY bad ON docs FOR INSERT USING (true)")
		.await
		.error
		.expect("USING on INSERT refused");
	assert_eq!(err.0, "42601", "expected 42601: {}", err.1);

	// Create PERMISSIVE owner policy + RESTRICTIVE non-archived policy.
	let cp1 = query(
		&mut root,
		"CREATE POLICY owner_all ON docs AS PERMISSIVE FOR ALL TO PUBLIC \
		 USING (owner = current_user) WITH CHECK (owner = current_user)",
	)
	.await;
	assert_eq!(cp1.error, None);
	assert_eq!(cp1.tags, vec!["CREATE POLICY"]);

	let dup = query(&mut root, "CREATE POLICY owner_all ON docs FOR SELECT USING (true)")
		.await
		.error
		.expect("duplicate policy");
	assert_eq!(dup.0, "42710", "expected 42710 on duplicate policy: {}", dup.1);

	run(
		&mut root,
		"CREATE POLICY hide_archived ON docs AS RESTRICTIVE FOR SELECT TO PUBLIC \
		 USING (archived = false)",
	)
	.await;

	// Alice sees only her active row (id=1); Bob sees only his active row (id=3).
	assert_eq!(
		run(&mut alice, "SELECT id, title FROM docs ORDER BY id").await,
		vec![vec![Some("1".into()), Some("alice-active".into())]]
	);
	assert_eq!(
		run(&mut bob, "SELECT id, title FROM docs ORDER BY id").await,
		vec![vec![Some("3".into()), Some("bob-active".into())]]
	);

	// LEFT JOIN against RLS-protected `docs` preserves outer folder rows with NULL for hidden docs.
	assert_eq!(
		run(
			&mut alice,
			"SELECT f.id, d.title FROM folders f LEFT JOIN docs d ON f.doc_id = d.id ORDER BY f.id"
		)
		.await,
		vec![vec![Some("10".into()), Some("alice-active".into())], vec![Some("20".into()), None],]
	);

	// INSERT respecting WITH CHECK succeeds; violating WITH CHECK fails atomically with 42501.
	run(
		&mut alice,
		"INSERT INTO docs (id, owner, title, archived) VALUES (5, 'alice', 'alice-new', false)",
	)
	.await;
	let err = query(
		&mut alice,
		"INSERT INTO docs (id, owner, title, archived) VALUES (6, 'bob', 'spoof', false)",
	)
	.await
	.error
	.expect("WITH CHECK violation on INSERT");
	assert_eq!(err.0, "42501", "expected 42501 on INSERT WITH CHECK violation: {}", err.1);
	// Verify spoofed row was rolled back and never persisted.
	assert_eq!(run(&mut root, "SELECT id FROM docs WHERE id = 6").await.len(), 0);

	// UPDATE silently skips rows failing USING (Bob's row untouched), and rejects WITH CHECK
	// violations (trying to reassign owner to 'bob') with 42501.
	run(&mut alice, "UPDATE docs SET title = 'hijacked' WHERE id = 3").await;
	assert_eq!(
		run(&mut root, "SELECT title FROM docs WHERE id = 3").await,
		vec![vec![Some("bob-active".into())]]
	);
	let err = query(&mut alice, "UPDATE docs SET owner = 'bob' WHERE id = 1")
		.await
		.error
		.expect("WITH CHECK violation on UPDATE");
	assert_eq!(err.0, "42501", "expected 42501 on UPDATE WITH CHECK violation: {}", err.1);
	assert_eq!(
		run(&mut root, "SELECT owner FROM docs WHERE id = 1").await,
		vec![vec![Some("alice".into())]]
	);

	// DELETE respects USING: attempting to delete Bob's row does nothing; deleting own row works.
	run(&mut alice, "DELETE FROM docs WHERE id = 3").await;
	assert_eq!(run(&mut root, "SELECT id FROM docs WHERE id = 3").await.len(), 1);
	run(&mut alice, "DELETE FROM docs WHERE id = 5").await;
	assert_eq!(run(&mut root, "SELECT id FROM docs WHERE id = 5").await.len(), 0);

	// FORCE ROW LEVEL SECURITY enforces RLS even against `root` owner!
	run(&mut root, "ALTER TABLE docs FORCE ROW LEVEL SECURITY").await;
	assert_eq!(
		run(&mut root, "SELECT id, owner FROM docs ORDER BY id").await,
		vec![vec![Some("4".into()), Some("root".into())]]
	);

	// Verify pg_class & pg_policies catalog visibility.
	assert_eq!(
		run(
			&mut root,
			"SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = 'docs'"
		)
		.await,
		vec![vec![Some("t".into()), Some("t".into())]]
	);
	let policies = run(
		&mut root,
		"SELECT tablename, policyname, permissive, cmd FROM pg_policies \
		 WHERE tablename = 'docs' ORDER BY policyname",
	)
	.await;
	assert_eq!(
		policies,
		vec![
			vec![
				Some("docs".into()),
				Some("hide_archived".into()),
				Some("RESTRICTIVE".into()),
				Some("SELECT".into()),
			],
			vec![
				Some("docs".into()),
				Some("owner_all".into()),
				Some("PERMISSIVE".into()),
				Some("ALL".into()),
			],
		]
	);

	// NO FORCE restores owner bypass; DROP POLICY removes policy and checks IF EXISTS.
	run(&mut root, "ALTER TABLE docs NO FORCE ROW LEVEL SECURITY").await;
	assert_eq!(run(&mut root, "SELECT id FROM docs ORDER BY id").await.len(), 4);

	let dp = query(&mut root, "DROP POLICY hide_archived ON docs").await;
	assert_eq!(dp.error, None);
	assert_eq!(dp.tags, vec!["DROP POLICY"]);
	// Now Alice also sees her archived row (id=2)!
	assert_eq!(
		run(&mut alice, "SELECT id FROM docs ORDER BY id").await,
		vec![vec![Some("1".into())], vec![Some("2".into())]]
	);

	let missing = query(&mut root, "DROP POLICY nonexistent ON docs")
		.await
		.error
		.expect("missing policy error");
	assert_eq!(missing.0, "42704", "expected 42704: {}", missing.1);
	run(&mut root, "DROP POLICY IF EXISTS nonexistent ON docs").await;

	shutdown.cancel();
}

#[tokio::test]
async fn pg_acl_and_rls_review_regressions() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	// --- 1. Aliased single-table SELECT honors column-level grants ---
	run(&mut root, "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, secret TEXT)").await;
	run(&mut root, "INSERT INTO users (id, name, secret) VALUES (1, 'Ada', 'top-secret')").await;
	run(&mut root, "GRANT SELECT (name) ON users TO alice").await;

	assert_eq!(
		run(&mut alice, "SELECT u.name FROM users AS u ORDER BY u.name").await,
		vec![vec![Some("Ada".into())]]
	);
	assert_eq!(
		run(&mut alice, "SELECT u.name AS display_name FROM users AS u ORDER BY display_name")
			.await,
		vec![vec![Some("Ada".into())]]
	);
	let err = query(&mut alice, "SELECT u.secret FROM users AS u")
		.await
		.error
		.expect("aliased denied column");
	assert_eq!(err.0, "42501", "expected 42501 on aliased secret SELECT: {}", err.1);
	let err = query(&mut alice, "SELECT u.* FROM users AS u")
		.await
		.error
		.expect("aliased wildcard denied");
	assert_eq!(err.0, "42501", "expected 42501 on aliased wildcard SELECT: {}", err.1);

	// --- 2 & 5. Target column SELECT checks in UPDATE ... FROM and DELETE ... USING ---
	run(&mut root, "CREATE TABLE secrets (id INT PRIMARY KEY, status INT, payload TEXT)").await;
	run(
		&mut root,
		"CREATE TABLE allowed_source (src_id INT PRIMARY KEY, next_status INT, note TEXT)",
	)
	.await;
	run(
		&mut root,
		"INSERT INTO secrets (id, status, payload) VALUES (1, 0, 'classified-1'), (2, 0, 'classified-2')",
	)
	.await;
	run(
		&mut root,
		"INSERT INTO allowed_source (src_id, next_status, note) VALUES (1, 7, 'ok-1'), (2, 8, 'ok-2')",
	)
	.await;
	run(&mut root, "GRANT UPDATE (status), DELETE, SELECT (id) ON secrets TO bob").await;
	run(&mut root, "GRANT SELECT ON allowed_source TO bob").await;

	// Exfiltrating `payload` via UPDATE ... FROM (qualified, unqualified, WHERE, assignment RHS)
	// must fail.
	for bad_update in [
		"UPDATE secrets SET status = 1 FROM allowed_source WHERE secrets.id = allowed_source.src_id RETURNING secrets.payload",
		"UPDATE secrets SET status = 1 FROM allowed_source WHERE secrets.id = allowed_source.src_id RETURNING payload",
		"UPDATE secrets SET status = 1 FROM allowed_source WHERE payload = 'classified-1'",
		"UPDATE secrets SET status = length(payload) FROM allowed_source WHERE secrets.id = allowed_source.src_id",
	] {
		let err =
			query(&mut bob, bad_update).await.error.expect("UPDATE ... FROM exfiltration denied");
		assert_eq!(err.0, "42501", "expected 42501 for `{bad_update}`: {}", err.1);
	}
	// Allowed UPDATE ... FROM reading only granted target `id` and source columns succeeds.
	assert_eq!(
		run(
			&mut bob,
			"UPDATE secrets SET status = next_status FROM allowed_source \
			 WHERE secrets.id = src_id AND src_id = 1 RETURNING secrets.id, note",
		)
		.await,
		vec![vec![Some("1".into()), Some("ok-1".into())]]
	);
	assert_eq!(
		run(&mut root, "SELECT status FROM secrets WHERE id = 1").await,
		vec![vec![Some("7".into())]]
	);

	// Exfiltrating `payload` via DELETE ... USING (qualified, unqualified, WHERE) must fail.
	for bad_delete in [
		"DELETE FROM secrets USING allowed_source WHERE secrets.id = allowed_source.src_id RETURNING secrets.payload",
		"DELETE FROM secrets USING allowed_source WHERE secrets.id = allowed_source.src_id RETURNING payload",
		"DELETE FROM secrets USING allowed_source WHERE payload = 'classified-2'",
	] {
		let err =
			query(&mut bob, bad_delete).await.error.expect("DELETE ... USING exfiltration denied");
		assert_eq!(err.0, "42501", "expected 42501 for `{bad_delete}`: {}", err.1);
	}
	// Allowed DELETE ... USING reading only granted target `id` and source columns succeeds.
	assert_eq!(
		run(
			&mut bob,
			"DELETE FROM secrets USING allowed_source \
			 WHERE secrets.id = src_id AND src_id = 2 RETURNING secrets.id, note",
		)
		.await,
		vec![vec![Some("2".into()), Some("ok-2".into())]]
	);
	assert_eq!(run(&mut root, "SELECT id FROM secrets ORDER BY id").await.len(), 1);

	// --- 3. Plan-based INSERT ... SELECT and UPDATE ... FROM with column-based WITH CHECK ---
	run(&mut root, "CREATE TABLE tenant_items (id INT PRIMARY KEY, tenant_id TEXT, label TEXT)")
		.await;
	run(&mut root, "CREATE TABLE staging_items (sid INT PRIMARY KEY, stenant TEXT, slabel TEXT)")
		.await;
	run(
		&mut root,
		"INSERT INTO staging_items (sid, stenant, slabel) VALUES \
		 (10, 'alice', 'from-select-1'), (11, 'alice', 'from-select-2'), (12, 'bob', 'spoof')",
	)
	.await;
	run(&mut root, "ALTER TABLE tenant_items ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY tenant_own ON tenant_items FOR ALL TO PUBLIC \
		 USING (tenant_id = current_user) WITH CHECK (tenant_id = current_user)",
	)
	.await;

	// Plan-based INSERT ... SELECT (ORDER BY triggers plan path) WITHOUT RETURNING must succeed for
	// valid rows.
	run(
		&mut alice,
		"INSERT INTO tenant_items (id, tenant_id, label) \
		 SELECT sid, stenant, slabel FROM staging_items WHERE sid = 10 ORDER BY sid",
	)
	.await;
	// Plan-based INSERT ... SELECT WITH RETURNING omitting `tenant_id` must still validate
	// `tenant_id` and succeed.
	assert_eq!(
		run(
			&mut alice,
			"INSERT INTO tenant_items (id, tenant_id, label) \
			 SELECT sid, stenant, slabel FROM staging_items WHERE sid = 11 ORDER BY sid \
			 RETURNING id",
		)
		.await,
		vec![vec![Some("11".into())]]
	);
	// Plan-based INSERT ... SELECT violating WITH CHECK must fail atomically with 42501.
	let err = query(
		&mut alice,
		"INSERT INTO tenant_items (id, tenant_id, label) \
		 SELECT sid, stenant, slabel FROM staging_items WHERE sid = 12 ORDER BY sid",
	)
	.await
	.error
	.expect("plan INSERT ... SELECT WITH CHECK violation");
	assert_eq!(err.0, "42501", "expected 42501 on plan INSERT ... SELECT: {}", err.1);
	assert_eq!(run(&mut root, "SELECT id FROM tenant_items WHERE id = 12").await.len(), 0);

	// Plan-based UPDATE ... FROM WITHOUT RETURNING and WITH RETURNING omitting `tenant_id` must
	// succeed for valid writes.
	run(
		&mut alice,
		"UPDATE tenant_items SET label = 'upd-no-ret' FROM staging_items \
		 WHERE tenant_items.id = staging_items.sid AND staging_items.sid = 10",
	)
	.await;
	assert_eq!(
		run(
			&mut alice,
			"UPDATE tenant_items SET label = 'upd-ret-id' FROM staging_items \
			 WHERE tenant_items.id = staging_items.sid AND staging_items.sid = 11 \
			 RETURNING tenant_items.id",
		)
		.await,
		vec![vec![Some("11".into())]]
	);
	assert_eq!(
		run(&mut root, "SELECT id, label FROM tenant_items ORDER BY id").await,
		vec![
			vec![Some("10".into()), Some("upd-no-ret".into())],
			vec![Some("11".into()), Some("upd-ret-id".into())],
		]
	);
	// Plan-based UPDATE ... FROM violating WITH CHECK (reassigning tenant_id to 'bob') must fail
	// atomically with 42501.
	let err = query(
		&mut alice,
		"UPDATE tenant_items SET tenant_id = 'bob' FROM staging_items \
		 WHERE tenant_items.id = staging_items.sid AND staging_items.sid = 10 \
		 RETURNING tenant_items.id",
	)
	.await
	.error
	.expect("plan UPDATE ... FROM WITH CHECK violation");
	assert_eq!(err.0, "42501", "expected 42501 on plan UPDATE ... FROM: {}", err.1);
	assert_eq!(
		run(&mut root, "SELECT tenant_id FROM tenant_items WHERE id = 10").await,
		vec![vec![Some("alice".into())]]
	);

	// --- 4. INSERT ... ON CONFLICT DO UPDATE enforces UPDATE USING and UPDATE WITH CHECK ---
	run(&mut root, "CREATE TABLE upsert_docs (id INT PRIMARY KEY, owner TEXT, title TEXT)").await;
	run(
		&mut root,
		"INSERT INTO upsert_docs (id, owner, title) VALUES \
		 (1, 'alice', 'alice-v1'), (2, 'bob', 'bob-v1')",
	)
	.await;
	run(&mut root, "ALTER TABLE upsert_docs ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY ins_own ON upsert_docs FOR INSERT TO PUBLIC \
		 WITH CHECK (owner = current_user)",
	)
	.await;
	run(
		&mut root,
		"CREATE POLICY upd_own ON upsert_docs FOR UPDATE TO PUBLIC \
		 USING (owner = current_user) \
		 WITH CHECK (owner = current_user AND title <> 'forbidden')",
	)
	.await;

	// Conflicting UPDATE against Bob's row must be rejected by UPDATE USING even when the resulting
	// row sets owner = 'alice' (which would pass INSERT WITH CHECK).
	let err = query(
		&mut alice,
		"INSERT INTO upsert_docs (id, owner, title) VALUES (2, 'alice', 'hijack') \
		 ON CONFLICT (id) DO UPDATE SET owner = 'alice', title = 'hijack'",
	)
	.await
	.error
	.expect("ON CONFLICT DO UPDATE against bob's row denied by UPDATE USING");
	assert_eq!(err.0, "42501", "expected 42501 on UPDATE USING violation: {}", err.1);
	assert_eq!(
		run(&mut root, "SELECT owner, title FROM upsert_docs WHERE id = 2").await,
		vec![vec![Some("bob".into()), Some("bob-v1".into())]]
	);

	// Conflicting UPDATE against Alice's own row violating UPDATE WITH CHECK (`title =
	// 'forbidden'`) must be rejected with 42501 even though INSERT WITH CHECK allows `title =
	// 'forbidden'`.
	let err = query(
		&mut alice,
		"INSERT INTO upsert_docs (id, owner, title) VALUES (1, 'alice', 'ok') \
		 ON CONFLICT (id) DO UPDATE SET title = 'forbidden'",
	)
	.await
	.error
	.expect("ON CONFLICT DO UPDATE denied by UPDATE WITH CHECK");
	assert_eq!(err.0, "42501", "expected 42501 on UPDATE WITH CHECK violation: {}", err.1);
	assert_eq!(
		run(&mut root, "SELECT title FROM upsert_docs WHERE id = 1").await,
		vec![vec![Some("alice-v1".into())]]
	);

	// Conflicting UPDATE against Alice's own row passing both UPDATE USING and UPDATE WITH CHECK
	// succeeds.
	assert_eq!(
		run(
			&mut alice,
			"INSERT INTO upsert_docs (id, owner, title) VALUES (1, 'alice', 'ignored') \
			 ON CONFLICT (id) DO UPDATE SET title = 'alice-v2' RETURNING id, title",
		)
		.await,
		vec![vec![Some("1".into()), Some("alice-v2".into())]]
	);

	// Non-conflicting INSERT ... ON CONFLICT DO UPDATE takes the INSERT branch, so INSERT WITH
	// CHECK applies (`title = 'forbidden'` is allowed on fresh INSERT).
	assert_eq!(
		run(
			&mut alice,
			"INSERT INTO upsert_docs (id, owner, title) VALUES (3, 'alice', 'forbidden') \
			 ON CONFLICT (id) DO UPDATE SET title = 'never-run' RETURNING id, title",
		)
		.await,
		vec![vec![Some("3".into()), Some("forbidden".into())]]
	);

	// Conditional ON CONFLICT DO UPDATE WHERE against Bob's row must also be rejected with 42501.
	let err = query(
		&mut alice,
		"INSERT INTO upsert_docs (id, owner, title) VALUES (2, 'alice', 'cond-hijack') \
		 ON CONFLICT (id) DO UPDATE SET owner = 'alice', title = 'cond-hijack' \
		 WHERE upsert_docs.id = 2",
	)
	.await
	.error
	.expect("conditional ON CONFLICT DO UPDATE against bob's row denied");
	assert_eq!(err.0, "42501", "expected 42501 on conditional upsert UPDATE USING: {}", err.1);
	assert_eq!(
		run(&mut root, "SELECT owner, title FROM upsert_docs WHERE id = 2").await,
		vec![vec![Some("bob".into()), Some("bob-v1".into())]]
	);

	// --- 6. Non-owner EDITOR cannot execute destructive DDL (DROP / ALTER TABLE) ---
	for ddl in [
		"DROP TABLE users",
		"DROP TABLE IF EXISTS users",
		"ALTER TABLE users DROP COLUMN secret",
		"ALTER TABLE users RENAME TO stolen_users",
		"CREATE INDEX idx_users_hack ON users (name)",
	] {
		let err = query(&mut alice, ddl)
			.await
			.error
			.unwrap_or_else(|| panic!("expected 42501 for non-owner DDL: {ddl}"));
		assert_eq!(err.0, "42501", "expected 42501 for `{ddl}`: {}", err.1);
	}
	assert_eq!(
		run(&mut root, "SELECT id, name, secret FROM users ORDER BY id").await,
		vec![vec![Some("1".into()), Some("Ada".into()), Some("top-secret".into())]]
	);

	// --- 7. INSERT ... ON CONFLICT DO UPDATE checks SELECT grants on RHS & conflict WHERE ---
	run(
		&mut root,
		"CREATE TABLE conflict_acl (id INT PRIMARY KEY, public_col TEXT, secret_col TEXT)",
	)
	.await;
	run(
		&mut root,
		"INSERT INTO conflict_acl (id, public_col, secret_col) VALUES (1, 'init', 'classified')",
	)
	.await;
	run(
		&mut root,
		"GRANT INSERT, SELECT (public_col), UPDATE (public_col) ON conflict_acl TO alice",
	)
	.await;

	// Reading ungranted `secret_col` in DO UPDATE SET RHS must fail with 42501.
	let err = query(
		&mut alice,
		"INSERT INTO conflict_acl (id, public_col, secret_col) VALUES (1, 'x', 'y') \
		 ON CONFLICT (id) DO UPDATE SET public_col = secret_col RETURNING public_col",
	)
	.await
	.error
	.expect("ON CONFLICT DO UPDATE reading ungranted column in RHS must fail");
	assert_eq!(err.0, "42501", "expected 42501 on ungranted conflict RHS read: {}", err.1);

	// Reading ungranted `secret_col` in DO UPDATE WHERE must fail with 42501.
	let err = query(
		&mut alice,
		"INSERT INTO conflict_acl (id, public_col, secret_col) VALUES (1, 'x', 'y') \
		 ON CONFLICT (id) DO UPDATE SET public_col = EXCLUDED.public_col \
		 WHERE secret_col = 'classified' RETURNING public_col",
	)
	.await
	.error
	.expect("ON CONFLICT DO UPDATE reading ungranted column in WHERE must fail");
	assert_eq!(err.0, "42501", "expected 42501 on ungranted conflict WHERE read: {}", err.1);

	// Referencing only EXCLUDED.public_col (no existing-row read of secret_col) succeeds.
	assert_eq!(
		run(
			&mut alice,
			"INSERT INTO conflict_acl (id, public_col, secret_col) VALUES (1, 'via-excluded', 'y') \
			 ON CONFLICT (id) DO UPDATE SET public_col = EXCLUDED.public_col RETURNING public_col",
		)
		.await,
		vec![vec![Some("via-excluded".into())]]
	);
	assert_eq!(
		run(&mut root, "SELECT public_col, secret_col FROM conflict_acl WHERE id = 1").await,
		vec![vec![Some("via-excluded".into()), Some("classified".into())]]
	);

	// --- 8. Policy role keywords (CURRENT_USER/CURRENT_ROLE/SESSION_USER) resolve at DDL time ---
	run(&mut root, "CREATE TABLE owner_only_rls (id INT PRIMARY KEY, body TEXT)").await;
	run(&mut root, "INSERT INTO owner_only_rls (id, body) VALUES (1, 'root-secret')").await;
	run(&mut root, "ALTER TABLE owner_only_rls ENABLE ROW LEVEL SECURITY").await;
	run(&mut root, "CREATE POLICY only_creator ON owner_only_rls TO CURRENT_USER USING (true)")
		.await;
	// Created by `root`, so `roles` resolves to `root` and must NOT match `alice`.
	assert_eq!(
		run(
			&mut root,
			"SELECT roles FROM pg_policies WHERE tablename = 'owner_only_rls' AND policyname = 'only_creator'"
		)
		.await,
		vec![vec![Some("{root}".into())]]
	);
	assert!(
		run(&mut alice, "SELECT id FROM owner_only_rls").await.is_empty(),
		"TO CURRENT_USER created by root must not grant alice access"
	);

	// --- 9. Omitted RLS USING on FOR ALL / FOR UPDATE WITH CHECK defaults to true ---
	run(&mut root, "CREATE TABLE check_only_rls (id INT PRIMARY KEY, owner TEXT, val TEXT)").await;
	run(
		&mut root,
		"INSERT INTO check_only_rls (id, owner, val) VALUES (1, 'alice', 'v1'), (2, 'bob', 'v1')",
	)
	.await;
	run(&mut root, "ALTER TABLE check_only_rls ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY check_owner ON check_only_rls FOR ALL WITH CHECK (owner = current_user)",
	)
	.await;
	// Omitted USING defaults to true, so alice sees both rows and can update into owner='alice',
	// while an update violating WITH CHECK (owner='bob') is rejected with 42501.
	assert_eq!(
		run(&mut alice, "SELECT id, owner FROM check_only_rls ORDER BY id").await,
		vec![
			vec![Some("1".into()), Some("alice".into())],
			vec![Some("2".into()), Some("bob".into())],
		]
	);
	run(&mut alice, "UPDATE check_only_rls SET val = 'v2' WHERE id = 1").await;
	assert_eq!(
		run(&mut root, "SELECT val FROM check_only_rls WHERE id = 1").await,
		vec![vec![Some("v2".into())]]
	);
	let err = query(&mut alice, "UPDATE check_only_rls SET val = 'hacked' WHERE id = 2")
		.await
		.error
		.expect("UPDATE leaving owner='bob' must violate WITH CHECK");
	assert_eq!(err.0, "42501", "expected 42501 on WITH CHECK violation: {}", err.1);

	// --- 10. Joined SELECT honors column-level SELECT grants across both relations ---
	run(&mut root, "CREATE TABLE depts (id INT PRIMARY KEY, title TEXT, budget INT)").await;
	run(&mut root, "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept_id INT, secret TEXT)")
		.await;
	run(&mut root, "INSERT INTO depts (id, title, budget) VALUES (10, 'Eng', 999999)").await;
	run(&mut root, "INSERT INTO emp (id, name, dept_id, secret) VALUES (1, 'Ada', 10, 'ssn-123')")
		.await;
	run(&mut root, "GRANT SELECT (name, dept_id) ON emp TO alice").await;
	run(&mut root, "GRANT SELECT (id, title) ON depts TO alice").await;

	// Joined query reading only granted columns on both tables succeeds.
	assert_eq!(
		run(
			&mut alice,
			"SELECT e.name, d.title FROM emp AS e JOIN depts AS d ON e.dept_id = d.id ORDER BY e.name"
		)
		.await,
		vec![vec![Some("Ada".into()), Some("Eng".into())]]
	);
	// Unqualified column belonging to `depts` (closed table) also succeeds without blaming `emp`.
	assert_eq!(
		run(&mut alice, "SELECT e.name, title FROM emp AS e JOIN depts AS d ON e.dept_id = d.id")
			.await,
		vec![vec![Some("Ada".into()), Some("Eng".into())]]
	);
	// Ungranted columns or wildcards on either side of the join are still denied with 42501.
	for denied in [
		"SELECT e.secret, d.title FROM emp AS e JOIN depts AS d ON e.dept_id = d.id",
		"SELECT e.name, d.budget FROM emp AS e JOIN depts AS d ON e.dept_id = d.id",
		"SELECT e.name, secret FROM emp AS e JOIN depts AS d ON e.dept_id = d.id",
		"SELECT * FROM emp AS e JOIN depts AS d ON e.dept_id = d.id",
		"SELECT e.* FROM emp AS e JOIN depts AS d ON e.dept_id = d.id",
	] {
		let err = query(&mut alice, denied)
			.await
			.error
			.unwrap_or_else(|| panic!("expected 42501 for joined query: {denied}"));
		assert_eq!(err.0, "42501", "expected 42501 for `{denied}`: {}", err.1);
	}

	// --- 11. GROUP BY / HAVING / ORDER BY cannot bypass column ACLs via shadowed aliases ---
	run(&mut root, "GRANT SELECT (id) ON users TO alice").await;
	// Non-input output aliases in GROUP BY / ORDER BY still succeed on closed tables.
	assert_eq!(
		run(
			&mut alice,
			"SELECT u.name AS display_name, COUNT(*) FROM users AS u GROUP BY display_name ORDER BY display_name"
		)
		.await,
		vec![vec![Some("Ada".into()), Some("1".into())]]
	);
	assert_eq!(
		run(
			&mut alice,
			"SELECT e.name AS display_name, d.title FROM emp AS e JOIN depts AS d ON e.dept_id = d.id \
			 GROUP BY display_name, d.title ORDER BY display_name"
		)
		.await,
		vec![vec![Some("Ada".into()), Some("Eng".into())]]
	);
	// Output aliases that collide with real ungranted input columns (or any HAVING reference)
	// must still require SELECT privilege on the underlying column.
	for denied in [
		"SELECT id, 1 AS secret FROM users GROUP BY id, secret HAVING secret = 'top-secret'",
		"SELECT id, 1 AS secret FROM users GROUP BY id, secret",
		"SELECT id, 1 AS secret FROM users GROUP BY id HAVING secret = 'top-secret'",
		"SELECT id, 1 AS secret FROM users ORDER BY secret || ''",
		"SELECT id, 1 AS secret FROM users ORDER BY secret",
		"SELECT e.name, 1 AS secret FROM emp AS e JOIN depts AS d ON e.dept_id = d.id \
		 GROUP BY e.name, secret HAVING secret = 'ssn-123'",
	] {
		let err = query(&mut alice, denied)
			.await
			.error
			.unwrap_or_else(|| panic!("expected 42501 for shadowed-alias query: {denied}"));
		assert_eq!(err.0, "42501", "expected 42501 for `{denied}`: {}", err.1);
	}

	// --- 12. RLS policy subqueries enforce ACL and nested RLS (including aliased/joined) ---
	run(
		&mut root,
		"CREATE TABLE p_memberships (id INT PRIMARY KEY, doc_id INT, member TEXT, active BOOLEAN)",
	)
	.await;
	run(&mut root, "CREATE TABLE p_docs (id INT PRIMARY KEY, title TEXT)").await;
	run(&mut root, "CREATE TABLE p_tags (doc_id INT PRIMARY KEY, tag TEXT)").await;
	run(
		&mut root,
		"INSERT INTO p_docs (id, title) VALUES (1, 'visible-doc'), (2, 'inactive-membership-doc')",
	)
	.await;
	run(&mut root, "INSERT INTO p_tags (doc_id, tag) VALUES (1, 't1'), (2, 't2')").await;
	run(
		&mut root,
		"INSERT INTO p_memberships (id, doc_id, member, active) VALUES \
		 (1, 1, 'alice', true), (2, 2, 'alice', false)",
	)
	.await;
	run(&mut root, "ALTER TABLE p_docs ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY doc_via_mem ON p_docs FOR SELECT TO PUBLIC \
		 USING (EXISTS (SELECT 1 FROM p_memberships m WHERE m.doc_id = p_docs.id AND m.member = current_user))",
	)
	.await;
	run(
		&mut root,
		"CREATE POLICY doc_via_mem_upd ON p_docs FOR UPDATE TO PUBLIC \
		 USING (id IN (SELECT m.doc_id FROM p_memberships m WHERE m.member = current_user)) \
		 WITH CHECK (true)",
	)
	.await;
	run(
		&mut root,
		"CREATE POLICY doc_via_mem_del ON p_docs FOR DELETE TO PUBLIC \
		 USING (id IN (SELECT m.doc_id FROM p_memberships m WHERE m.member = current_user))",
	)
	.await;
	run(&mut root, "ALTER TABLE p_memberships ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY active_mem ON p_memberships FOR SELECT TO PUBLIC USING (active = true)",
	)
	.await;
	// Enable ACL on p_memberships without granting SELECT to alice yet -> aliased & joined queries
	// against p_docs must fail with 42501 instead of reading p_memberships without ACL.
	run(&mut root, "GRANT SELECT ON p_memberships TO bob").await;
	for denied in [
		"SELECT d.id, d.title FROM p_docs AS d",
		"SELECT d.id, t.tag FROM p_docs AS d JOIN p_tags AS t ON d.id = t.doc_id",
		"SELECT id, title FROM p_docs",
		"UPDATE p_docs SET title = 'blocked' WHERE id = 1",
		"DELETE FROM p_docs WHERE id = 1",
	] {
		let err = query(&mut alice, denied).await.error.unwrap_or_else(|| {
			panic!("expected 42501 when policy subquery table lacks SELECT: {denied}")
		});
		assert_eq!(err.0, "42501", "expected 42501 for `{denied}`: {}", err.1);
	}

	// Grant column-level SELECT on p_memberships to alice: aliased, joined, unaliased, and
	// CTE-shadowed queries now succeed AND enforce p_memberships's own RLS (`active = true`),
	// hiding doc 2.
	run(&mut root, "GRANT SELECT (doc_id, member) ON p_memberships TO alice").await;
	assert_eq!(
		run(&mut alice, "SELECT d.id, d.title FROM p_docs AS d ORDER BY d.id").await,
		vec![vec![Some("1".into()), Some("visible-doc".into())]]
	);
	assert_eq!(
		run(
			&mut alice,
			"SELECT d.id, t.tag FROM p_docs AS d JOIN p_tags AS t ON d.id = t.doc_id ORDER BY d.id"
		)
		.await,
		vec![vec![Some("1".into()), Some("t1".into())]]
	);
	assert_eq!(
		run(&mut alice, "SELECT id, title FROM p_docs ORDER BY id").await,
		vec![vec![Some("1".into()), Some("visible-doc".into())]]
	);
	// Caller CTE named `p_memberships` (even with `active = true`) must not shadow the real table
	// inside the stored policy.
	assert_eq!(
		run(
			&mut alice,
			"WITH p_memberships AS (SELECT 2 AS doc_id, 'alice' AS member, true AS active) \
			 SELECT d.id FROM p_docs AS d ORDER BY d.id"
		)
		.await,
		vec![vec![Some("1".into())]]
	);
	// UPDATE and DELETE on doc 2 (only backed by inactive membership) must affect 0 rows, while
	// doc 1 updates.
	run(&mut alice, "UPDATE p_docs SET title = 'should-not-change' WHERE id = 2").await;
	run(&mut alice, "DELETE FROM p_docs WHERE id = 2").await;
	run(&mut alice, "UPDATE p_docs SET title = 'updated-doc' WHERE id = 1").await;
	assert_eq!(
		run(&mut root, "SELECT id, title FROM p_docs ORDER BY id").await,
		vec![
			vec![Some("1".into()), Some("updated-doc".into())],
			vec![Some("2".into()), Some("inactive-membership-doc".into())],
		]
	);

	// Cyclic policy recursion is caught cleanly with SQLSTATE 42P17.
	run(&mut root, "CREATE TABLE p_cycle (id INT PRIMARY KEY)").await;
	run(&mut root, "INSERT INTO p_cycle (id) VALUES (1)").await;
	run(&mut root, "ALTER TABLE p_cycle ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY self_loop ON p_cycle FOR SELECT TO PUBLIC \
		 USING (EXISTS (SELECT 1 FROM p_cycle c2 WHERE c2.id = p_cycle.id))",
	)
	.await;
	let err = query(&mut alice, "SELECT id FROM p_cycle")
		.await
		.error
		.expect("recursive policy must fail with 42P17");
	assert_eq!(err.0, "42P17", "expected 42P17 on recursive policy: {}", err.1);

	// --- 13. LIMIT and OFFSET subqueries enforce both ACL and RLS ---
	run(&mut root, "CREATE TABLE limit_secret (id INT PRIMARY KEY, v INT)").await;
	run(&mut root, "INSERT INTO limit_secret (id, v) VALUES (1, 10), (2, 20)").await;
	run(&mut root, "GRANT SELECT ON limit_secret TO bob").await;
	for denied in [
		"SELECT sid FROM staging_items ORDER BY sid LIMIT (SELECT count(*) FROM limit_secret)",
		"SELECT sid FROM staging_items ORDER BY sid OFFSET (SELECT count(*) FROM limit_secret)",
	] {
		let err = query(&mut alice, denied).await.error.unwrap_or_else(|| {
			panic!("expected 42501 on unauthorized LIMIT/OFFSET subquery: {denied}")
		});
		assert_eq!(err.0, "42501", "expected 42501 for `{denied}`: {}", err.1);
	}
	run(&mut root, "CREATE TABLE limit_rls (id INT PRIMARY KEY, owner TEXT)").await;
	run(&mut root, "INSERT INTO limit_rls (id, owner) VALUES (1, 'alice'), (2, 'bob')").await;
	run(&mut root, "ALTER TABLE limit_rls ENABLE ROW LEVEL SECURITY").await;
	run(
		&mut root,
		"CREATE POLICY limit_rls_own ON limit_rls FOR SELECT TO PUBLIC USING (owner = current_user)",
	)
	.await;
	// Alice sees only 1 row in `limit_rls`, so LIMIT yields 1 row and OFFSET skips 1 row.
	assert_eq!(
		run(
			&mut alice,
			"SELECT sid FROM staging_items ORDER BY sid LIMIT (SELECT count(*) FROM limit_rls)"
		)
		.await,
		vec![vec![Some("10".into())]]
	);
	assert_eq!(
		run(
			&mut alice,
			"SELECT sid FROM staging_items ORDER BY sid OFFSET (SELECT count(*) FROM limit_rls)"
		)
		.await,
		vec![vec![Some("11".into())], vec![Some("12".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn pg_alter_policy_rename_keeps_the_policy_under_its_new_name() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;

	run(&mut root, "CREATE TABLE notes (id INT PRIMARY KEY, owner TEXT)").await;
	run(&mut root, "INSERT INTO notes (id, owner) VALUES (1, 'alice'), (2, 'bob')").await;
	run(&mut root, "GRANT SELECT ON notes TO alice").await;
	run(&mut root, "ALTER TABLE notes ENABLE ROW LEVEL SECURITY").await;
	run(&mut root, "CREATE POLICY mine ON notes FOR SELECT USING (owner = current_user)").await;
	run(&mut root, "CREATE POLICY other ON notes FOR DELETE USING (true)").await;
	assert_eq!(
		run(&mut alice, "SELECT id FROM notes ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);

	let listing = "SELECT policyname, permissive, roles, cmd, qual, with_check FROM pg_policies \
	               WHERE tablename = 'notes' ORDER BY policyname";
	let before = run(&mut root, listing).await;
	assert_eq!(before.len(), 2, "{before:?}");
	assert_eq!(before[0][0].as_deref(), Some("mine"));

	let renamed = query(&mut root, "ALTER POLICY mine ON notes RENAME TO own_rows").await;
	assert_eq!(renamed.error, None);
	assert_eq!(renamed.tags, vec!["ALTER POLICY"]);

	// The catalog lists the policy under its new name only, with everything else it had.
	let after = run(&mut root, listing).await;
	assert_eq!(after.len(), 2, "{after:?}");
	assert_eq!(after[0], before[1], "the untouched policy changed");
	assert_eq!(after[1][0].as_deref(), Some("own_rows"));
	assert_eq!(after[1][1..], before[0][1..], "the renamed policy changed");
	// The renamed policy still filters what a non-owner reads.
	assert_eq!(
		run(&mut alice, "SELECT id FROM notes ORDER BY id").await,
		vec![vec![Some("1".into())]]
	);

	// The old name is gone, and a rename onto a name the table already has is refused.
	let err = query(&mut root, "ALTER POLICY mine ON notes RENAME TO again")
		.await
		.error
		.expect("old policy name refused");
	assert_eq!(err.0, "42704", "expected 42704: {}", err.1);
	let err = query(&mut root, "ALTER POLICY own_rows ON notes RENAME TO other")
		.await
		.error
		.expect("rename onto an existing policy refused");
	assert_eq!(err.0, "42710", "expected 42710: {}", err.1);

	// The policy is dropped by its new name, which leaves the table default-deny for alice.
	let dropped = query(&mut root, "DROP POLICY own_rows ON notes").await;
	assert_eq!(dropped.error, None);
	assert_eq!(run(&mut alice, "SELECT id FROM notes ORDER BY id").await.len(), 0);

	shutdown.cancel();
}

/// An unqualified name in a nested query that no nested `FROM` provably exposes resolves against
/// the enclosing query, as PostgreSQL resolves it, so it needs the enclosing table's column
/// grant: a nested relation whose columns are unknown, a common table expression that hides a
/// table, or a column or relation spelled in another case does not stand in for the enclosing
/// one.
#[tokio::test]
async fn pg_correlated_unqualified_column_needs_the_outer_column_grant() {
	let (addr, ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;

	run(&mut root, "CREATE TABLE accounts (id INT PRIMARY KEY, public_col TEXT, secret TEXT)")
		.await;
	run(&mut root, "CREATE TABLE allowed (id INT PRIMARY KEY, label TEXT)").await;
	run(&mut root, "CREATE TABLE vault (id INT PRIMARY KEY, secret TEXT)").await;
	run(&mut root, "CREATE TABLE cased (id INT PRIMARY KEY, \"Secret\" TEXT)").await;
	run(&mut root, "INSERT INTO accounts VALUES (1, 'pub', 'TOPSECRET')").await;
	run(&mut root, "INSERT INTO allowed VALUES (1, 'ok')").await;
	run(&mut root, "INSERT INTO vault VALUES (1, 'vaulted')").await;
	run(&mut root, "INSERT INTO cased VALUES (1, 'upper')").await;
	let owner = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE TABLE free SCHEMALESS; CREATE free:1 SET label = 'loose';", &owner, None)
		.await
		.expect("schemaless table")
	{
		result.result.expect("schemaless table statement");
	}
	run(&mut root, "GRANT SELECT (id, public_col), UPDATE (public_col) ON accounts TO alice").await;
	for table in ["allowed", "vault", "cased", "free"] {
		run(&mut root, &format!("GRANT SELECT ON {table} TO alice")).await;
	}

	for denied in [
		"SELECT public_col, (SELECT secret FROM allowed LIMIT 1) FROM accounts",
		"SELECT public_col, (SELECT (SELECT secret FROM allowed a2 LIMIT 1) FROM allowed LIMIT 1) \
		 FROM accounts",
		"SELECT public_col, (SELECT v FROM (SELECT secret AS v) d LIMIT 1) FROM accounts",
		"SELECT public_col, (SELECT x FROM (SELECT secret AS x FROM allowed) d LIMIT 1) \
		 FROM accounts",
		"SELECT public_col FROM accounts WHERE EXISTS (SELECT 1 FROM allowed WHERE secret = 'x')",
		"SELECT public_col, (SELECT a.label FROM allowed a JOIN allowed b ON secret = b.label \
		 LIMIT 1) FROM accounts",
		"SELECT public_col, (WITH vault AS (SELECT 1 AS x) SELECT secret FROM vault) FROM accounts",
		"SELECT public_col, (SELECT secret FROM cased LIMIT 1) FROM accounts",
		"SELECT public_col, (SELECT secret FROM free LIMIT 1) FROM accounts",
		"SELECT public_col FROM accounts AS a WHERE EXISTS \
		 (SELECT 1 FROM allowed AS \"A\" WHERE a.secret = 'x')",
		"UPDATE accounts SET public_col = 'x' WHERE EXISTS \
		 (SELECT 1 FROM allowed WHERE secret = 'TOPSECRET')",
	] {
		let err = query(&mut alice, denied)
			.await
			.error
			.unwrap_or_else(|| panic!("expected 42501 for correlated read: {denied}"));
		assert_eq!(err.0, "42501", "expected 42501 for `{denied}`: {}", err.1);
	}

	// A name a nested `FROM` provably exposes binds there and needs no grant on `accounts`.
	for (allowed, expected) in [
		("SELECT public_col, (SELECT label FROM allowed LIMIT 1) FROM accounts", "ok"),
		("SELECT public_col, (SELECT secret FROM vault LIMIT 1) FROM accounts", "vaulted"),
		("SELECT public_col, (SELECT \"Secret\" FROM cased LIMIT 1) FROM accounts", "upper"),
		(
			"SELECT public_col, (SELECT l FROM (SELECT label AS l FROM allowed) d) FROM accounts",
			"ok",
		),
		(
			"SELECT public_col, (SELECT label AS l FROM allowed ORDER BY l LIMIT 1) FROM accounts",
			"ok",
		),
		("SELECT public_col, (SELECT label FROM free LIMIT 1) FROM accounts", "loose"),
	] {
		assert_eq!(
			run(&mut alice, allowed).await,
			vec![vec![Some("pub".into()), Some(expected.into())]],
			"{allowed}"
		);
	}
	assert_eq!(
		run(
			&mut alice,
			"SELECT public_col FROM accounts \
			 WHERE EXISTS (SELECT * FROM allowed WHERE allowed.id = accounts.id)"
		)
		.await,
		vec![vec![Some("pub".into())]]
	);
	let updated = query(
		&mut alice,
		"UPDATE accounts SET public_col = 'pub' WHERE id IN (SELECT id FROM allowed)",
	)
	.await;
	assert_eq!(updated.error, None);

	shutdown.cancel();
}

/// Every lock strength needs the `UPDATE` privilege on at least one column of each table it locks,
/// as PostgreSQL asks: a grant on one column is enough, to the user or to `PUBLIC`, and one held
/// by another user is not.
#[tokio::test]
async fn pg_locking_clause_accepts_a_column_update_grant() {
	let (addr, _ds, shutdown) = start_auth_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut alice = connect_as(addr, "alice", "alicepass").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(&mut root, "CREATE TABLE ltask (id INT PRIMARY KEY, status TEXT, note TEXT)").await;
	run(&mut root, "INSERT INTO ltask (id, status, note) VALUES (1, 'new', 'n')").await;
	run(&mut root, "GRANT SELECT ON ltask TO alice").await;
	run(&mut root, "GRANT SELECT ON ltask TO bob").await;
	run(&mut root, "GRANT UPDATE (status) ON ltask TO alice").await;

	for strength in ["UPDATE", "NO KEY UPDATE", "SHARE", "KEY SHARE"] {
		let sql = format!("SELECT id, status FROM ltask WHERE id = 1 FOR {strength}");
		assert_eq!(
			run(&mut alice, &sql).await,
			vec![vec![Some("1".into()), Some("new".into())]],
			"{sql}"
		);
		let err = query(&mut bob, &sql).await.error.expect("lock without any UPDATE denied");
		assert_eq!(err.0, "42501", "expected 42501 for bob `{sql}`: {}", err.1);
	}
	// The lock needs no `UPDATE` on the columns the query reads.
	assert_eq!(
		run(&mut alice, "SELECT note FROM ltask WHERE id = 1 FOR UPDATE").await,
		vec![vec![Some("n".into())]]
	);

	// A column grant to `PUBLIC` lets every user lock.
	run(&mut root, "GRANT UPDATE (note) ON ltask TO PUBLIC").await;
	assert_eq!(
		run(&mut bob, "SELECT id FROM ltask WHERE id = 1 FOR SHARE").await,
		vec![vec![Some("1".into())]]
	);

	shutdown.cancel();
}
