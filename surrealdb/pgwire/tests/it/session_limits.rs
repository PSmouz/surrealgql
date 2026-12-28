//! End-to-end checks that a PostgreSQL session acts only as the user it authenticated as, signals
//! only the backends it may, runs prepared statements through the SQL privilege checks, and holds
//! no more memory than the connection limits allow:
//! - `session_authorization` cannot be written, and the startup parameters `role`,
//!   `session_authorization` and `request.jwt.claim.*` pass the checks a `SET` of them passes;
//! - `pg_terminate_backend` reaches only the backends of the caller's own user, or, for an owner,
//!   the backends inside the namespace or database it owns;
//! - a prepared `TRUNCATE`, `DROP TYPE` or `DROP DOMAIN` is refused as its simple-protocol form is;
//! - binary `COPY FROM STDIN`, `DECLARE ... WITH HOLD`, `NOTIFY` and the parameters of the control
//!   functions are bounded;
//! - a control statement holding a multi-byte character where a keyword is looked for leaves the
//!   connection working.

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

async fn start_server() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	let owner = Session::owner();
	for result in ds
		.execute(
			"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
			 DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test; USE DB test; \
			 DEFINE USER alice ON DATABASE PASSWORD 'alicepass' ROLES EDITOR; \
			 DEFINE USER bob ON DATABASE PASSWORD 'bobpass' ROLES EDITOR; \
			 DEFINE USER vic ON DATABASE PASSWORD 'vicpass' ROLES VIEWER; \
			 DEFINE NAMESPACE other; USE NS other; DEFINE DATABASE o; USE DB o; \
			 DEFINE USER carol ON DATABASE PASSWORD 'carolpass' ROLES OWNER;",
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
	let res = timeout(Duration::from_secs(30), async {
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
		key_block[..32].copy_from_slice(&Sha256::digest(key));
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
	let mut outer = Sha256::new();
	outer.update(opad);
	outer.update(inner.finalize());
	outer.finalize().into()
}

fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
	let mut salt_block = salt.to_vec();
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

fn message(kind: u8, body: &[u8]) -> BytesMut {
	let mut pkt = BytesMut::new();
	pkt.put_u8(kind);
	pkt.put_i32((body.len() + 4) as i32);
	pkt.put_slice(body);
	pkt
}

/// A connection of `user` to `database` with the startup parameters `extra`, and its backend
/// pid; or the error the server ends the startup with.
async fn try_connect(
	addr: SocketAddr,
	user: &str,
	password: &str,
	database: &str,
	extra: &[(&str, &str)],
) -> Result<(TcpStream, i32), (String, String)> {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196_608);
	let params = [("user", user), ("database", database), ("options", "-c dialect=pgsql")];
	for (key, value) in params.iter().chain(extra) {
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
	let mut pid = 0;
	loop {
		let (kind, payload) = read_message(&mut stream).await;
		match kind {
			b'R' => match i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) {
				3 => {
					let mut pw = password.as_bytes().to_vec();
					pw.push(0);
					stream.write_all(&message(b'p', &pw)).await.expect("password");
				}
				10 => {
					let client_first = format!("{gs2_header}{client_first_bare}");
					let mut sasl = BytesMut::new();
					sasl.put_slice(b"SCRAM-SHA-256\0");
					sasl.put_i32(client_first.len() as i32);
					sasl.put_slice(client_first.as_bytes());
					stream.write_all(&message(b'p', &sasl)).await.expect("SASLInitialResponse");
				}
				11 => {
					let server_first = std::str::from_utf8(&payload[4..]).expect("utf8");
					let (mut nonce, mut salt_b64, mut iterations) = ("", "", 0u32);
					for part in server_first.split(',') {
						if let Some(v) = part.strip_prefix("r=") {
							nonce = v;
						} else if let Some(v) = part.strip_prefix("s=") {
							salt_b64 = v;
						} else if let Some(v) = part.strip_prefix("i=") {
							iterations = v.parse().expect("iterations");
						}
					}
					let salt = STANDARD.decode(salt_b64).expect("salt");
					let without_proof =
						format!("c={},r={nonce}", STANDARD.encode(gs2_header.as_bytes()));
					let auth_message =
						format!("{client_first_bare},{server_first},{without_proof}");
					let salted = pbkdf2_hmac_sha256(password.as_bytes(), &salt, iterations);
					let client_key = hmac_sha256(&salted, b"Client Key");
					let stored_key: [u8; 32] = Sha256::digest(client_key).into();
					let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
					let proof: Vec<u8> =
						client_key.iter().zip(client_sig).map(|(k, s)| k ^ s).collect();
					let client_final = format!("{without_proof},p={}", STANDARD.encode(proof));
					stream
						.write_all(&message(b'p', client_final.as_bytes()))
						.await
						.expect("SASLResponse");
				}
				_ => {}
			},
			b'K' => pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
			b'E' => return Err(error_fields(&payload)),
			b'Z' => return Ok((stream, pid)),
			_ => {}
		}
	}
}

async fn connect(addr: SocketAddr, user: &str, password: &str) -> (TcpStream, i32) {
	try_connect(addr, user, password, "test/test", &[])
		.await
		.unwrap_or_else(|err| panic!("{user} could not connect: {err:?}"))
}

#[derive(Debug, Default)]
struct Reply {
	rows: Vec<Vec<Option<String>>>,
	error: Option<(String, String)>,
}

fn collect(messages: Vec<Message>) -> Reply {
	let mut reply = Reply::default();
	for (kind, payload) in messages {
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
						row.push(Some(String::from_utf8_lossy(&cur[..n]).into_owned()));
						cur.advance(n);
					}
				}
				reply.rows.push(row);
			}
			b'E' => reply.error = Some(error_fields(&payload)),
			_ => {}
		}
	}
	reply
}

async fn query(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut body = sql.as_bytes().to_vec();
	body.push(0);
	stream.write_all(&message(b'Q', &body)).await.expect("write query");
	collect(read_until_ready(stream).await)
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let reply = query(stream, sql).await;
	if let Some((code, msg)) = reply.error {
		panic!("{sql} failed ({code}): {msg}");
	}
	reply.rows
}

async fn refused(stream: &mut TcpStream, sql: &str) -> String {
	match query(stream, sql).await.error {
		Some((code, _)) => code,
		None => panic!("{sql} was not refused"),
	}
}

/// Parse `sql` as the statement `name` with no parameters.
fn parse_message(name: &str, sql: &str) -> BytesMut {
	let mut body = BytesMut::new();
	body.put_slice(name.as_bytes());
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(0);
	message(b'P', &body)
}

/// Bind the statement `name` to the unnamed portal, Execute it and Sync.
fn execute_messages(name: &str) -> BytesMut {
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_slice(name.as_bytes());
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(0);
	bind.put_i16(0);
	let mut packet = message(b'B', &bind);
	packet.put(message(b'E', &[0, 0, 0, 0, 0]));
	packet.put(message(b'S', &[]));
	packet
}

/// Run `sql` over the extended protocol, as the unnamed statement.
async fn extended(stream: &mut TcpStream, sql: &str) -> Reply {
	let mut packet = parse_message("", sql);
	packet.put(execute_messages(""));
	stream.write_all(&packet).await.expect("write extended");
	collect(read_until_ready(stream).await)
}

#[tokio::test]
async fn a_session_cannot_take_another_users_identity() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE secrets (id INT PRIMARY KEY, owner TEXT, body TEXT)").await;
	run(&mut root, "INSERT INTO secrets (id, owner, body) VALUES (1, 'alice', 'alice-secret')")
		.await;
	run(&mut root, "GRANT SELECT ON secrets TO alice").await;

	let (mut bob, _) = connect(addr, "bob", "bobpass").await;
	assert_eq!(refused(&mut bob, "SELECT * FROM secrets").await, "42501");
	assert_eq!(refused(&mut bob, "SET session_authorization = 'alice'").await, "55P02");
	assert_eq!(
		refused(&mut bob, "SELECT set_config('session_authorization', 'alice', false)").await,
		"55P02"
	);
	assert_eq!(
		run(&mut bob, "SELECT current_user, session_user").await,
		vec![vec![Some("bob".into()), Some("bob".into())]]
	);
	assert_eq!(refused(&mut bob, "SELECT * FROM secrets").await, "42501");

	// A startup parameter sets nothing a `SET` on the open session could not.
	for (user, password, param, value, code) in [
		("bob", "bobpass", "session_authorization", "alice", "55P02"),
		("bob", "bobpass", "role", "alice", "42501"),
		("vic", "vicpass", "session_authorization", "alice", "55P02"),
		("vic", "vicpass", "request.jwt.claim.sub", "user:alice", "42501"),
	] {
		match try_connect(addr, user, password, "test/test", &[(param, value)]).await {
			Ok(_) => panic!("{user} connected with {param}={value}"),
			Err((got, msg)) => assert_eq!(got, code, "{user} with {param}={value}: {msg}"),
		}
	}
	// A startup parameter that decides no identity is applied as before.
	let (mut app, _) =
		try_connect(addr, "bob", "bobpass", "test/test", &[("application_name", "reporting")])
			.await
			.expect("bob connects with application_name");
	assert_eq!(run(&mut app, "SHOW application_name").await, vec![vec![Some("reporting".into())]]);
	// A role the user may narrow to is accepted at startup, and `RESET ROLE` returns to the
	// identity the connection authenticated as.
	let (mut narrowed, _) = try_connect(addr, "bob", "bobpass", "test/test", &[("role", "viewer")])
		.await
		.expect("bob connects with role=viewer");
	assert_eq!(
		run(&mut narrowed, "SELECT current_user, session_user").await,
		vec![vec![Some("viewer".into()), Some("bob".into())]]
	);
	run(&mut narrowed, "RESET ROLE").await;
	assert_eq!(
		run(&mut narrowed, "SELECT current_user, session_user").await,
		vec![vec![Some("bob".into()), Some("bob".into())]]
	);
	shutdown.cancel();
}

/// A parameter name is the setting it names however it is padded with white space, so a padded
/// `role` or `request.jwt.claim.*` passes the checks the plain name passes, through `SET`,
/// `set_config` over either protocol and the startup packet.
#[tokio::test]
async fn a_padded_parameter_name_passes_the_identity_checks() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE secrets (id INT PRIMARY KEY, owner TEXT, body TEXT)").await;
	run(&mut root, "INSERT INTO secrets (id, owner, body) VALUES (1, 'alice', 'alice-secret')")
		.await;
	run(&mut root, "GRANT SELECT ON secrets TO alice").await;
	run(&mut root, "CREATE TABLE notes (id INT PRIMARY KEY)").await;
	run(&mut root, "GRANT INSERT ON notes TO bob").await;
	let bob_is_bob = vec![vec![Some("bob".to_owned()), Some("bob".to_owned())]];

	let (mut bob, _) = connect(addr, "bob", "bobpass").await;
	for name in [" role", "role ", "\trole", " ROLE "] {
		let set = format!("SET \"{name}\" = 'alice'");
		assert_eq!(refused(&mut bob, &set).await, "42501", "{set:?}");
		let call = format!("SELECT set_config('{name}', 'alice', false)");
		assert_eq!(refused(&mut bob, &call).await, "42501", "{call:?}");
		let reply = extended(&mut bob, &call).await;
		assert_eq!(reply.error.expect("extended set_config is refused").0, "42501", "{call:?}");
		assert_eq!(run(&mut bob, "SELECT current_user, session_user").await, bob_is_bob);
		assert_eq!(refused(&mut bob, "SELECT * FROM secrets").await, "42501");
	}
	// A padded name of a role the user may narrow to is that role, and setting it back to its
	// default under a padded name returns to the identity the connection authenticated as.
	run(&mut bob, "SET \" role \" = 'viewer'").await;
	assert_eq!(
		run(&mut bob, "SELECT current_user, session_user").await,
		vec![vec![Some("viewer".into()), Some("bob".into())]]
	);
	assert_eq!(refused(&mut bob, "INSERT INTO notes (id) VALUES (1)").await, "42501");
	run(&mut bob, "SET \"role \" TO DEFAULT").await;
	assert_eq!(run(&mut bob, "SELECT current_user, session_user").await, bob_is_bob);
	run(&mut bob, "INSERT INTO notes (id) VALUES (1)").await;

	let (mut vic, _) = connect(addr, "vic", "vicpass").await;
	for (name, value) in [
		(" request.jwt.claim.sub", "user:alice"),
		("request.jwt.claim.sub ", "user:alice"),
		("\tRequest.JWT.Claim.Sub", "user:alice"),
		(" request.jwt.claims", r#"{"sub": "user:alice"}"#),
	] {
		let set = format!("SET \"{name}\" = '{value}'");
		assert_eq!(refused(&mut vic, &set).await, "42501", "{set:?}");
		let call = format!("SELECT set_config('{name}', '{value}', false)");
		assert_eq!(refused(&mut vic, &call).await, "42501", "{call:?}");
		let reply = extended(&mut vic, &call).await;
		assert_eq!(reply.error.expect("extended set_config is refused").0, "42501", "{call:?}");
		assert_eq!(
			run(&mut vic, "SELECT current_setting('request.jwt.claim.sub', true)").await,
			vec![vec![None]],
			"{name:?}"
		);
	}

	for (user, password, param, value) in [
		("bob", "bobpass", " role", "alice"),
		("bob", "bobpass", "role ", "alice"),
		("bob", "bobpass", "\tRole", "alice"),
		("vic", "vicpass", " request.jwt.claim.sub", "user:alice"),
		("vic", "vicpass", "request.jwt.claims ", r#"{"sub": "user:alice"}"#),
	] {
		match try_connect(addr, user, password, "test/test", &[(param, value)]).await {
			Ok(_) => panic!("{user} connected with {param:?}={value}"),
			Err((got, msg)) => assert_eq!(got, "42501", "{user} with {param:?}={value}: {msg}"),
		}
	}
	shutdown.cancel();
}

#[tokio::test]
async fn backends_are_signalled_only_by_their_user_or_an_owner_of_their_level() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, root_pid) = connect(addr, "root", "root").await;
	let (mut carol, _) =
		try_connect(addr, "carol", "carolpass", "other/o", &[]).await.expect("carol connects");
	let (mut alice, alice_pid) = connect(addr, "alice", "alicepass").await;
	let (mut bob, _) = connect(addr, "bob", "bobpass").await;
	let (mut bob_other, bob_other_pid) = connect(addr, "bob", "bobpass").await;
	let (mut vic, _) = connect(addr, "vic", "vicpass").await;

	// An owner of an unrelated database reaches no backend outside it.
	for pid in [root_pid, alice_pid] {
		assert_eq!(
			refused(&mut carol, &format!("SELECT pg_terminate_backend({pid})")).await,
			"42501"
		);
	}
	assert_eq!(run(&mut root, "SELECT 1").await, vec![vec![Some("1".into())]]);
	// A user that is no owner reaches no backend of another user.
	assert_eq!(
		refused(&mut bob, &format!("SELECT pg_terminate_backend({alice_pid})")).await,
		"42501"
	);
	assert_eq!(refused(&mut vic, &format!("SELECT pg_cancel_backend({root_pid})")).await, "42501");
	assert_eq!(run(&mut alice, "SELECT 1").await, vec![vec![Some("1".into())]]);
	// A user reaches its own backends.
	assert_eq!(
		run(&mut bob, &format!("SELECT pg_terminate_backend({bob_other_pid})")).await,
		vec![vec![Some("t".into())]]
	);
	let (kind, payload) =
		timeout(Duration::from_secs(10), read_message(&mut bob_other)).await.expect("57P01");
	assert_eq!(kind, b'E');
	assert_eq!(error_fields(&payload).0, "57P01");
	// A root owner reaches any backend.
	assert_eq!(
		run(&mut root, &format!("SELECT pg_cancel_backend({alice_pid})")).await,
		vec![vec![Some("t".into())]]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn a_prepared_statement_passes_the_checks_of_its_simple_form() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE logs (id INT PRIMARY KEY, msg TEXT)").await;
	run(&mut root, "INSERT INTO logs (id, msg) VALUES (1, 'a'), (2, 'b')").await;
	run(&mut root, "GRANT SELECT ON logs TO bob").await;
	run(&mut root, "CREATE TYPE mood AS ENUM ('sad', 'happy')").await;
	run(&mut root, "CREATE DOMAIN posint AS INT CHECK (VALUE > 0)").await;

	let (mut bob, _) = connect(addr, "bob", "bobpass").await;
	assert_eq!(refused(&mut bob, "TRUNCATE logs").await, "42501");
	let reply = extended(&mut bob, "TRUNCATE logs").await;
	assert_eq!(reply.error.expect("prepared TRUNCATE is refused").0, "42501");
	assert_eq!(run(&mut bob, "SELECT count(*) FROM logs").await, vec![vec![Some("2".into())]]);
	for sql in ["DROP TYPE mood", "DROP DOMAIN posint"] {
		let simple = refused(&mut bob, sql).await;
		let reply = extended(&mut bob, sql).await;
		assert_eq!(reply.error.expect("prepared drop is refused").0, simple, "{sql}");
	}
	assert_eq!(
		run(&mut root, "SELECT count(*) FROM pg_type WHERE typname IN ('mood', 'posint')").await,
		vec![vec![Some("2".into())]]
	);

	// The owner runs the same prepared statement as many times as it likes.
	let mut packet = parse_message("trunc", "TRUNCATE logs");
	packet.put(message(b'S', &[]));
	root.write_all(&packet).await.expect("parse");
	assert!(collect(read_until_ready(&mut root).await).error.is_none());
	for _ in 0..2 {
		root.write_all(&execute_messages("trunc")).await.expect("execute");
		let reply = collect(read_until_ready(&mut root).await);
		assert!(reply.error.is_none(), "{:?}", reply.error);
	}
	assert_eq!(run(&mut root, "SELECT count(*) FROM logs").await, vec![vec![Some("0".into())]]);
	shutdown.cancel();
}

/// Start `COPY cb FROM STDIN (FORMAT binary)`, send `data` as one CopyData message, and return
/// the error the server answers it with before the copy ends.
async fn binary_copy_error(stream: &mut TcpStream, data: &[u8]) -> String {
	let mut body = b"COPY cb (id, v) FROM STDIN (FORMAT binary)".to_vec();
	body.push(0);
	stream.write_all(&message(b'Q', &body)).await.expect("COPY");
	let (kind, _) = read_message(stream).await;
	assert_eq!(kind, b'G', "CopyInResponse");
	stream.write_all(&message(b'd', data)).await.expect("CopyData");
	let (kind, payload) =
		timeout(Duration::from_secs(10), read_message(stream)).await.expect("an answer");
	assert_eq!(kind, b'E', "the data is refused before the copy ends");
	stream.write_all(&message(b'c', &[])).await.expect("CopyDone");
	read_until_ready(stream).await;
	error_fields(&payload).0
}

#[tokio::test]
async fn binary_copy_refuses_a_header_or_a_tuple_past_the_record_limit() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE cb (id INT PRIMARY KEY, v TEXT)").await;

	let mut header = b"PGCOPY\n\xff\r\n\0".to_vec();
	header.extend_from_slice(&0i32.to_be_bytes());
	let mut long_extension = header.clone();
	long_extension.extend_from_slice(&i32::MAX.to_be_bytes());
	assert_eq!(binary_copy_error(&mut root, &long_extension).await, "54000");

	let mut long_field = header.clone();
	long_field.extend_from_slice(&0i32.to_be_bytes());
	long_field.extend_from_slice(&2i16.to_be_bytes());
	long_field.extend_from_slice(&4i32.to_be_bytes());
	long_field.extend_from_slice(&1i32.to_be_bytes());
	long_field.extend_from_slice(&(2 * 1024 * 1024i32).to_be_bytes());
	assert_eq!(binary_copy_error(&mut root, &long_field).await, "54000");

	assert_eq!(run(&mut root, "SELECT count(*) FROM cb").await, vec![vec![Some("0".into())]]);
	shutdown.cancel();
}

#[tokio::test]
async fn cursors_held_past_their_transaction_share_the_portal_budget() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE bigrow (id INT PRIMARY KEY, body TEXT)").await;
	let body = "x".repeat(1024 * 1024);
	run(&mut root, &format!("INSERT INTO bigrow (id, body) VALUES (1, '{body}')")).await;

	let mut refusal = None;
	for n in 0..80 {
		let reply =
			query(&mut root, &format!("DECLARE c{n} CURSOR WITH HOLD FOR SELECT body FROM bigrow"))
				.await;
		if let Some((code, _)) = reply.error {
			refusal = Some((n, code));
			break;
		}
	}
	let (n, code) = refusal.expect("the cursors are refused before they hold 80 MiB");
	assert_eq!(code, "54000");
	assert!(n <= 64, "the cursors held {n} MiB");
	// The cursors declared before the refusal still answer, and closing them frees the budget.
	assert_eq!(run(&mut root, "FETCH 1 FROM c0").await.len(), 1);
	run(&mut root, "CLOSE ALL").await;
	run(&mut root, &format!("DECLARE c{n} CURSOR WITH HOLD FOR SELECT body FROM bigrow")).await;
	shutdown.cancel();
}

/// An array or an object a held cursor keeps counts against the budget by the values inside it.
#[tokio::test]
async fn held_cursors_count_the_values_inside_arrays_and_objects() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE bigrow (id INT PRIMARY KEY, body TEXT)").await;
	let body = "x".repeat(1024 * 1024);
	run(&mut root, &format!("INSERT INTO bigrow (id, body) VALUES (1, '{body}')")).await;

	for select in [
		"SELECT array_agg(body) FROM bigrow",
		"SELECT ARRAY[body] FROM bigrow",
		"SELECT json_build_object('a', body) FROM bigrow",
	] {
		let mut refusal = None;
		for n in 0..80 {
			let reply =
				query(&mut root, &format!("DECLARE c{n} CURSOR WITH HOLD FOR {select}")).await;
			if let Some((code, _)) = reply.error {
				refusal = Some((n, code));
				break;
			}
		}
		let (n, code) = refusal
			.unwrap_or_else(|| panic!("{select}: the cursors are refused before they hold 80 MiB"));
		assert_eq!(code, "54000", "{select}");
		assert!(n <= 64, "{select}: the cursors held {n} MiB");
		assert_eq!(run(&mut root, "FETCH 1 FROM c0").await.len(), 1, "{select}");
		run(&mut root, "CLOSE ALL").await;
	}
	shutdown.cancel();
}

#[tokio::test]
async fn notifications_and_control_parameters_are_bounded() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut vic, _) = connect(addr, "vic", "vicpass").await;
	let payload = "p".repeat(8000);
	assert_eq!(refused(&mut vic, &format!("NOTIFY ch, '{payload}'")).await, "22023");
	assert_eq!(refused(&mut vic, &format!("SELECT pg_notify('ch', '{payload}')")).await, "22023");
	run(&mut vic, &format!("NOTIFY ch, '{}'", &payload[1..])).await;

	for sql in [
		"SELECT set_config('application_name', $40000, false)",
		"SELECT pg_cancel_backend($40000)",
		"SELECT pg_terminate_backend($4294967295)",
	] {
		let mut packet = parse_message("", sql);
		packet.put(message(b'S', &[]));
		vic.write_all(&packet).await.expect("parse");
		let reply = collect(read_until_ready(&mut vic).await);
		assert_eq!(reply.error.expect("too many parameters").0, "08P01", "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_multi_byte_character_in_a_control_statement_leaves_the_connection_working() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut vic, _) = connect(addr, "vic", "vicpass").await;
	for sql in ["SET CONSTRAINTS publicé DEFERRED", "SELECT pg_notifé()", "SET LOCALé = 1"] {
		query(&mut vic, sql).await;
		extended(&mut vic, sql).await;
		assert_eq!(run(&mut vic, "SELECT 1").await, vec![vec![Some("1".into())]], "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn a_cursor_declaration_runs_one_select_and_never_writes() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE ct (id INT PRIMARY KEY)").await;
	run(&mut root, "INSERT INTO ct (id) VALUES (1), (2)").await;

	// `WITH HOLD` outside a transaction, so a write the declaration ran would stay. A prepared
	// statement is one command.
	let batched = "DECLARE c CURSOR WITH HOLD FOR SELECT 1; DELETE FROM ct";
	let reply = extended(&mut root, batched).await;
	assert_eq!(reply.error.map(|(code, _)| code).as_deref(), Some("42601"), "{batched}");
	assert_eq!(refused(&mut root, "DECLARE c CURSOR WITH HOLD FOR DELETE FROM ct").await, "42601");
	assert_eq!(
		refused(
			&mut root,
			"DECLARE c CURSOR WITH HOLD FOR WITH d AS (DELETE FROM ct RETURNING id) SELECT * FROM d"
		)
		.await,
		"0A000"
	);
	assert_eq!(run(&mut root, "SELECT count(*) FROM ct").await, vec![vec![Some("2".into())]]);

	// A single query, a set operation or VALUES included, still declares a cursor.
	run(&mut root, "DECLARE ok CURSOR WITH HOLD FOR SELECT id FROM ct UNION SELECT 3").await;
	assert_eq!(run(&mut root, "FETCH ALL FROM ok").await.len(), 3);
	run(&mut root, "DECLARE vals CURSOR WITH HOLD FOR VALUES (1), (2)").await;
	assert_eq!(run(&mut root, "FETCH ALL FROM vals").await.len(), 2);

	// A simple query holds two statements, run one after the other as PostgreSQL runs them: the
	// cursor's query is the `SELECT` alone.
	run(&mut root, batched).await;
	assert_eq!(run(&mut root, "FETCH ALL FROM c").await, vec![vec![Some("1".into())]]);
	assert_eq!(run(&mut root, "SELECT count(*) FROM ct").await, vec![vec![Some("0".into())]]);
	shutdown.cancel();
}

#[tokio::test]
async fn a_bind_chooses_the_format_of_a_binary_cursors_fetch() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE bc (id INT PRIMARY KEY)").await;
	run(&mut root, "INSERT INTO bc (id) VALUES (42), (43), (44)").await;
	run(&mut root, "BEGIN").await;
	run(&mut root, "DECLARE bin BINARY CURSOR FOR SELECT id FROM bc ORDER BY id").await;
	// A Bind that names no result format asks for text, which overrides the cursor's BINARY.
	let reply = extended(&mut root, "FETCH 1 FROM bin").await;
	assert_eq!(reply.error, None);
	assert_eq!(reply.rows, vec![vec![Some("42".into())]]);
	// A simple query's FETCH answers in the cursor's binary format: an int4 of 43.
	assert_eq!(run(&mut root, "FETCH 1 FROM bin").await, vec![vec![Some("\0\0\0+".into())]]);
	run(&mut root, "COMMIT").await;
	shutdown.cancel();
}

#[tokio::test]
async fn a_cursor_refuses_a_locking_clause() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root").await;
	run(&mut root, "CREATE TABLE lc (id INT PRIMARY KEY)").await;
	run(&mut root, "INSERT INTO lc (id) VALUES (1), (2)").await;
	let reply =
		query(&mut root, "DECLARE held CURSOR WITH HOLD FOR SELECT id FROM lc FOR UPDATE").await;
	let (code, message) = reply.error.expect("refused");
	assert_eq!(code, "0A000");
	assert_eq!(message, "DECLARE CURSOR WITH HOLD ... FOR UPDATE is not supported");
	assert_eq!(refused(&mut root, "FETCH ALL FROM held").await, "34000");

	run(&mut root, "BEGIN").await;
	assert_eq!(
		refused(&mut root, "DECLARE sc SCROLL CURSOR FOR SELECT id FROM lc FOR SHARE").await,
		"0A000"
	);
	run(&mut root, "ROLLBACK").await;

	// A cursor's query runs whole when it is declared, so it would lock every row it reads, not
	// only the rows fetched: a cursor that ends with its transaction refuses a locking clause too,
	// and takes no lock.
	run(&mut root, "BEGIN").await;
	let reply = query(
		&mut root,
		"DECLARE locked NO SCROLL CURSOR FOR SELECT id FROM lc ORDER BY id FOR UPDATE SKIP LOCKED",
	)
	.await;
	let (code, message) = reply.error.expect("refused");
	assert_eq!(code, "0A000");
	assert_eq!(message, "DECLARE CURSOR ... FOR UPDATE is not supported");
	let (mut other, _) = connect(addr, "root", "root").await;
	run(&mut other, "BEGIN").await;
	assert_eq!(run(&mut other, "SELECT id FROM lc ORDER BY id FOR UPDATE NOWAIT").await.len(), 2);
	run(&mut other, "ROLLBACK").await;
	run(&mut root, "ROLLBACK").await;
	shutdown.cancel();
}
