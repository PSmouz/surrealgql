//! `KILL [CONNECTION | QUERY] <id>` and `COM_PROCESS_KILL` signal a connection only for a session
//! that may: the connection's own user, or an `OWNER` whose level contains the connection's
//! principal. Anything else is refused with `ER_KILL_DENIED_ERROR` (1095) and leaves the target
//! untouched.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use common::time::timeout;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use surrealdb_mywire::auth::compute_mysql_native_password_scramble;
use surrealdb_mywire::constants::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let mut header = [0u8; 4];
	stream.read_exact(&mut header).await.expect("read header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let seq = header[3];
	let mut payload = vec![0u8; len];
	if len > 0 {
		stream.read_exact(&mut payload).await.expect("read payload");
	}
	(seq, payload)
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("write header");
	if !payload.is_empty() {
		stream.write_all(payload).await.expect("write payload");
	}
}

async fn start_server() -> (SocketAddr, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	let res = ds
		.run(QueryRequest::new(
			"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
			 DEFINE NAMESPACE t; USE NS t; DEFINE DATABASE t; \
			 DEFINE NAMESPACE other; USE NS other; DEFINE DATABASE o; \
			 USE NS t DB t; \
			 DEFINE USER vic ON DATABASE PASSWORD 'vic' ROLES VIEWER; \
			 DEFINE USER dana ON DATABASE PASSWORD 'dana' ROLES OWNER; \
			 USE NS other DB o; \
			 DEFINE USER carol ON DATABASE PASSWORD 'carol' ROLES OWNER;",
			&Session::owner(),
		))
		.await
		.expect("setup");
	for r in res {
		r.result.expect("setup statement");
	}
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("addr"),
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

/// Log in as `user` with `database` (`ns/db`) selected, answering the clear-password switch the
/// server asks for on a cold login over loopback. Returns the stream and its connection id.
async fn connect(addr: SocketAddr, user: &str, pass: &str, database: &str) -> (TcpStream, u32) {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let (_, greeting) = read_packet(&mut stream).await;
	let ver_end = greeting[1..].iter().position(|&b| b == 0).expect("version NUL") + 1;
	let conn_id = u32::from_le_bytes([
		greeting[ver_end + 1],
		greeting[ver_end + 2],
		greeting[ver_end + 3],
		greeting[ver_end + 4],
	]);
	let salt1_start = ver_end + 1 + 4;
	let mut nonce = Vec::with_capacity(20);
	nonce.extend_from_slice(&greeting[salt1_start..salt1_start + 8]);
	let salt2_start = salt1_start + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
	nonce.extend_from_slice(&greeting[salt2_start..salt2_start + 12]);
	let auth = compute_mysql_native_password_scramble(pass, &nonce);

	let caps = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_PLUGIN_AUTH
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_DEPRECATE_EOF;
	let mut resp = Vec::new();
	resp.extend_from_slice(&caps.to_le_bytes());
	resp.extend_from_slice(&0x0100_0000u32.to_le_bytes());
	resp.push(45);
	resp.extend_from_slice(&[0u8; 23]);
	resp.extend_from_slice(user.as_bytes());
	resp.push(0);
	resp.push(auth.len() as u8);
	resp.extend_from_slice(&auth);
	resp.extend_from_slice(database.as_bytes());
	resp.push(0);
	resp.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &resp).await;
	let (seq, mut ok) = read_packet(&mut stream).await;
	if ok[0] == 0xfe {
		let mut pw = pass.as_bytes().to_vec();
		pw.push(0);
		write_packet(&mut stream, seq.wrapping_add(1), &pw).await;
		ok = read_packet(&mut stream).await.1;
	}
	assert_eq!(ok[0], 0x00, "login of {user} failed: {}", String::from_utf8_lossy(&ok));
	(stream, conn_id)
}

async fn query(stream: &mut TcpStream, sql: &str) -> Vec<u8> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;
	read_packet(stream).await.1
}

async fn com_process_kill(stream: &mut TcpStream, id: u32) -> Vec<u8> {
	let mut payload = vec![COM_PROCESS_KILL];
	payload.extend_from_slice(&id.to_le_bytes());
	write_packet(stream, 0, &payload).await;
	read_packet(stream).await.1
}

fn assert_kill_denied(reply: &[u8], id: u32) {
	assert_eq!(reply[0], 0xff, "expected ERR, got {reply:?}");
	assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1095, "{reply:?}");
	let message = String::from_utf8_lossy(&reply[9..]);
	assert_eq!(message, format!("You are not owner of thread {id}"));
}

/// Answer one query on `stream` to show it is still open and was not cancelled.
async fn assert_alive(stream: &mut TcpStream) {
	let reply = query(stream, "SELECT 1").await;
	assert_ne!(reply[0], 0xff, "connection was disturbed: {}", String::from_utf8_lossy(&reply));
	// Drain the result set: column definition, row and terminator.
	for _ in 0..3 {
		let _ = read_packet(stream).await;
	}
}

async fn assert_closed(stream: &mut TcpStream) {
	let mut probe = [0u8; 1];
	let read = timeout(Duration::from_secs(3), stream.read(&mut probe)).await.expect("eof wait");
	assert_eq!(read.unwrap_or(0), 0, "killed connection should be closed");
}

#[tokio::test]
async fn kill_is_refused_across_users_and_tenants() {
	let (addr, shutdown) = start_server().await;
	let (mut root, root_id) = connect(addr, "root", "root", "t/t").await;
	let (mut carol, carol_id) = connect(addr, "carol", "carol", "other/o").await;
	let (mut vic, _) = connect(addr, "vic", "vic", "t/t").await;

	// A database owner of an unrelated namespace may not signal root.
	assert_kill_denied(&query(&mut carol, &format!("KILL {root_id}")).await, root_id);
	assert_kill_denied(&query(&mut carol, &format!("KILL QUERY {root_id}")).await, root_id);
	assert_kill_denied(&com_process_kill(&mut carol, root_id).await, root_id);
	assert_alive(&mut root).await;

	// A viewer may signal neither another tenant's connection nor root's.
	assert_kill_denied(&query(&mut vic, &format!("KILL {carol_id}")).await, carol_id);
	assert_kill_denied(&com_process_kill(&mut vic, root_id).await, root_id);
	assert_alive(&mut carol).await;
	assert_alive(&mut root).await;

	// An unknown id is still reported as unknown.
	let unknown = query(&mut vic, "KILL 4000000000").await;
	assert_eq!(u16::from_le_bytes([unknown[1], unknown[2]]), 1094, "{unknown:?}");

	shutdown.cancel();
}

#[tokio::test]
async fn kill_reaches_own_connections_and_those_an_owner_controls() {
	let (addr, shutdown) = start_server().await;
	let (mut root, _) = connect(addr, "root", "root", "t/t").await;
	let (mut vic, _) = connect(addr, "vic", "vic", "t/t").await;
	let (mut vic2, vic2_id) = connect(addr, "vic", "vic", "t/t").await;
	let (mut vic3, vic3_id) = connect(addr, "vic", "vic", "t/t").await;
	let (mut dana, _) = connect(addr, "dana", "dana", "t/t").await;
	let (mut carol, carol_id) = connect(addr, "carol", "carol", "other/o").await;

	// A viewer may end its own other connection.
	let reply = query(&mut vic, &format!("KILL {vic2_id}")).await;
	assert_eq!(reply[0], 0x00, "{reply:?}");
	assert_closed(&mut vic2).await;

	// A database owner may end a connection in its database, but not one in another tenant.
	let reply = com_process_kill(&mut dana, vic3_id).await;
	assert_eq!(reply[0], 0x00, "{reply:?}");
	assert_closed(&mut vic3).await;
	assert_kill_denied(&query(&mut dana, &format!("KILL {carol_id}")).await, carol_id);

	// A root owner may end any connection.
	let reply = query(&mut root, &format!("KILL {carol_id}")).await;
	assert_eq!(reply[0], 0x00, "{reply:?}");
	assert_closed(&mut carol).await;

	shutdown.cancel();
}
