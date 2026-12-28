//! TLS negotiation of the Postgres listener, driven the way libpq drives it.

#![recursion_limit = "256"]

use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rcgen::CertifiedKey;
use sha2::{Digest, Sha256};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, QueryRequest};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_util::sync::CancellationToken;

/// The request code of an `SSLRequest` (80877103).
const SSL_REQUEST_CODE: i32 = 80877103;
/// The request code of a `CancelRequest` (80877102).
const CANCEL_REQUEST_CODE: i32 = 80877102;
/// The protocol version 3.0 of a `StartupMessage`.
const PROTOCOL_3_0: i32 = 196608;
/// Bound on every network exchange, so a server that stops answering fails the
/// test instead of hanging it.
const IO_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on the body of a message read from the server, so a corrupt length fails the test
/// instead of allocating to it.
const MAX_MESSAGE_BODY: usize = 1 << 20;

struct TlsServer {
	addr: SocketAddr,
	shutdown: CancellationToken,
	cert: CertificateDer<'static>,
	_dir: TempDir,
}

async fn start_tls_server() -> TlsServer {
	// The server installs a process-wide provider at startup; a test process
	// must do the same. An `Err` means one is already installed.
	let _ = aws_lc_rs::default_provider().install_default();
	let CertifiedKey {
		cert,
		signing_key,
	} = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
		.expect("generate a self-signed certificate");
	let dir = tempfile::tempdir().expect("temp dir");
	let crt = dir.path().join("server.crt");
	let key = dir.path().join("server.key");
	fs::write(&crt, cert.pem()).expect("write certificate");
	fs::write(&key, signing_key.serialize_pem()).expect("write key");

	let ds = Datastore::new("memory").await.expect("datastore");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		Some(crt),
		Some(key),
	)
	.await
	.expect("start the postgres listener with TLS");
	TlsServer {
		addr,
		shutdown,
		cert: cert.der().clone(),
		_dir: dir,
	}
}

/// Negotiate TLS as libpq does: an `SSLRequest`, the server's `S`, then the
/// TLS handshake offering `alpn`.
async fn connect_tls(server: &TlsServer, alpn: &[&[u8]]) -> std::io::Result<TlsStream<TcpStream>> {
	timeout(IO_TIMEOUT, negotiate_tls(server, alpn)).await.expect("the TLS handshake timed out")
}

async fn negotiate_tls(
	server: &TlsServer,
	alpn: &[&[u8]],
) -> std::io::Result<TlsStream<TcpStream>> {
	let mut tcp = TcpStream::connect(server.addr).await?;
	let mut request = Vec::new();
	request.extend_from_slice(&8i32.to_be_bytes());
	request.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
	tcp.write_all(&request).await?;
	let mut answer = [0u8; 1];
	tcp.read_exact(&mut answer).await?;
	assert_eq!(answer[0], b'S', "the server must accept the SSLRequest");

	let mut roots = RootCertStore::empty();
	roots.add(server.cert.clone()).expect("trust the server certificate");
	let mut config = ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
	config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
	let name = ServerName::try_from("localhost").expect("server name");
	TlsConnector::from(Arc::new(config)).connect(name, tcp).await
}

/// Send a `StartupMessage` over `stream` and read to the first `ReadyForQuery`.
async fn startup(stream: &mut TlsStream<TcpStream>) {
	timeout(IO_TIMEOUT, read_startup(stream)).await.expect("the startup exchange timed out")
}

async fn read_startup(stream: &mut TlsStream<TcpStream>) {
	let mut body = Vec::new();
	body.extend_from_slice(&PROTOCOL_3_0.to_be_bytes());
	for (key, value) in [("user", "root"), ("database", "test/test")] {
		body.extend_from_slice(key.as_bytes());
		body.push(0);
		body.extend_from_slice(value.as_bytes());
		body.push(0);
	}
	body.push(0);
	let mut packet = ((body.len() + 4) as i32).to_be_bytes().to_vec();
	packet.extend_from_slice(&body);
	stream.write_all(&packet).await.expect("send the startup message");
	loop {
		let kind = stream.read_u8().await.expect("read a message type");
		let len = stream.read_i32().await.expect("read a message length");
		let body_len = len
			.checked_sub(4)
			.and_then(|body| usize::try_from(body).ok())
			.filter(|&body| body <= MAX_MESSAGE_BODY)
			.expect("a message length covers its own field and stays within the bound");
		let mut payload = vec![0u8; body_len];
		stream.read_exact(&mut payload).await.expect("read a message body");
		match kind {
			b'Z' => return,
			b'E' => panic!("startup failed: {}", String::from_utf8_lossy(&payload)),
			_ => {}
		}
	}
}

#[tokio::test]
async fn libpq_offering_the_postgresql_alpn_protocol_connects_over_tls() {
	let server = start_tls_server().await;
	let mut stream = connect_tls(&server, &[b"postgresql"])
		.await
		.expect("a client offering the postgresql ALPN protocol must complete the handshake");
	assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"postgresql"[..]));
	startup(&mut stream).await;
	server.shutdown.cancel();
}

#[tokio::test]
async fn a_client_offering_no_alpn_protocol_connects_over_tls() {
	let server = start_tls_server().await;
	let mut stream = connect_tls(&server, &[])
		.await
		.expect("a client offering no ALPN protocol must complete the handshake");
	assert_eq!(stream.get_ref().1.alpn_protocol(), None);
	startup(&mut stream).await;
	server.shutdown.cancel();
}

#[tokio::test]
async fn a_client_offering_the_postgresql_protocol_among_others_selects_it() {
	let server = start_tls_server().await;
	let mut stream = connect_tls(&server, &[b"http/1.1", b"postgresql"])
		.await
		.expect("a client offering postgresql among other protocols must complete the handshake");
	assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"postgresql"[..]));
	startup(&mut stream).await;
	server.shutdown.cancel();
}

#[tokio::test]
async fn a_client_offering_only_other_alpn_protocols_is_refused() {
	let server = start_tls_server().await;
	let refused = connect_tls(&server, &[b"h2", b"http/1.1"]).await;
	assert!(refused.is_err(), "a client offering no postgresql protocol must not be served");
	server.shutdown.cancel();
}

/// Connect using PostgreSQL 17+ `sslnegotiation=direct`: start the TLS handshake
/// immediately on the TCP socket without sending `SSLRequest`.
async fn connect_direct_tls(
	server: &TlsServer,
	alpn: &[&[u8]],
) -> std::io::Result<TlsStream<TcpStream>> {
	timeout(IO_TIMEOUT, async move {
		let tcp = TcpStream::connect(server.addr).await?;
		let mut roots = RootCertStore::empty();
		roots.add(server.cert.clone()).expect("trust the server certificate");
		let mut config =
			ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
		config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
		let name = ServerName::try_from("localhost").expect("server name");
		TlsConnector::from(Arc::new(config)).connect(name, tcp).await
	})
	.await
	.expect("direct TLS handshake timed out")
}

async fn start_tls_server_with_auth() -> TlsServer {
	let _ = aws_lc_rs::default_provider().install_default();
	let CertifiedKey {
		cert,
		signing_key,
	} = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
		.expect("generate self-signed cert");
	let dir = tempfile::tempdir().expect("temp dir");
	let crt = dir.path().join("server.crt");
	let key = dir.path().join("server.key");
	fs::write(&crt, cert.pem()).expect("write cert");
	fs::write(&key, signing_key.serialize_pem()).expect("write key");

	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	let alice_scram = surrealdb_iam::ScramCredential::generate("pencil").to_verifier_string();
	let bob_scram = surrealdb_iam::ScramCredential::generate("viewer").to_verifier_string();
	let setup_sql = format!(
		"DEFINE USER alice ON ROOT PASSHASH '' PASSSCRAM '{alice_scram}' ROLES OWNER; \
		 DEFINE USER bob ON ROOT PASSHASH '' PASSSCRAM '{bob_scram}' ROLES VIEWER; \
		 DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;"
	);
	let res =
		ds.run(QueryRequest::new(setup_sql.as_str(), &Session::owner())).await.expect("setup");
	for r in res {
		r.result.expect("setup statement succeeded");
	}
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		Some(crt),
		Some(key),
	)
	.await
	.expect("start tls server with auth");
	TlsServer {
		addr,
		shutdown,
		cert: cert.der().clone(),
		_dir: dir,
	}
}

async fn write_startup_packet(stream: &mut TlsStream<TcpStream>, user: &str, db: &str) {
	let mut body = Vec::new();
	body.extend_from_slice(&PROTOCOL_3_0.to_be_bytes());
	for (key, value) in [("user", user), ("database", db)] {
		body.extend_from_slice(key.as_bytes());
		body.push(0);
		body.extend_from_slice(value.as_bytes());
		body.push(0);
	}
	body.push(0);
	let mut packet = ((body.len() + 4) as i32).to_be_bytes().to_vec();
	packet.extend_from_slice(&body);
	stream.write_all(&packet).await.expect("write startup");
	stream.flush().await.expect("flush startup");
}

async fn read_msg(stream: &mut TlsStream<TcpStream>) -> std::io::Result<(u8, Vec<u8>)> {
	let kind = stream.read_u8().await?;
	let len = stream.read_i32().await?;
	let body_len = usize::try_from(len - 4).expect("valid len");
	let mut payload = vec![0u8; body_len];
	stream.read_exact(&mut payload).await?;
	Ok((kind, payload))
}

async fn startup_returning_key(stream: &mut TlsStream<TcpStream>, user: &str) -> (i32, i32) {
	write_startup_packet(stream, user, "test/test").await;
	let mut key = None;
	loop {
		let (kind, payload) =
			timeout(IO_TIMEOUT, read_msg(stream)).await.expect("timeout").expect("read msg");
		match kind {
			b'K' => {
				let pid = i32::from_be_bytes(payload[0..4].try_into().expect("pid bytes"));
				let secret = i32::from_be_bytes(payload[4..8].try_into().expect("secret bytes"));
				key = Some((pid, secret));
			}
			b'Z' => return key.expect("expected BackendKeyData"),
			b'E' => panic!("startup failed: {}", String::from_utf8_lossy(&payload)),
			_ => {}
		}
	}
}

async fn send_query(stream: &mut TlsStream<TcpStream>, sql: &str) {
	let len = (4 + sql.len() + 1) as i32;
	let mut buf = Vec::with_capacity(1 + len as usize);
	buf.push(b'Q');
	buf.extend_from_slice(&len.to_be_bytes());
	buf.extend_from_slice(sql.as_bytes());
	buf.push(0);
	stream.write_all(&buf).await.expect("write Q");
	stream.flush().await.expect("flush Q");
}

/// Read responses until `ReadyForQuery` (`Z`), returning `(rows, error_sqlstate)`.
async fn read_query_result(
	stream: &mut TlsStream<TcpStream>,
) -> (Vec<Vec<Option<String>>>, Option<String>) {
	let mut rows = Vec::new();
	let mut err_code = None;
	loop {
		let (kind, payload) =
			timeout(IO_TIMEOUT, read_msg(stream)).await.expect("timeout").expect("read msg");
		match kind {
			b'D' => {
				let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
				let mut pos = 2;
				let mut row = Vec::with_capacity(count);
				for _ in 0..count {
					let clen =
						i32::from_be_bytes(payload[pos..pos + 4].try_into().expect("clen bytes"));
					pos += 4;
					if clen < 0 {
						row.push(None);
					} else {
						let clen = clen as usize;
						row.push(Some(
							String::from_utf8_lossy(&payload[pos..pos + clen]).into_owned(),
						));
						pos += clen;
					}
				}
				rows.push(row);
			}
			b'E' => {
				err_code = parse_error_code(&payload);
			}
			b'Z' => return (rows, err_code),
			_ => {}
		}
	}
}

fn parse_error_code(payload: &[u8]) -> Option<String> {
	let mut pos = 0;
	while pos < payload.len() && payload[pos] != 0 {
		let field = payload[pos];
		pos += 1;
		let end = payload[pos..].iter().position(|&b| b == 0).unwrap_or(payload.len() - pos);
		if field == b'C' {
			return Some(String::from_utf8_lossy(&payload[pos..pos + end]).into_owned());
		}
		pos += end + 1;
	}
	None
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

async fn write_sasl_initial(stream: &mut TlsStream<TcpStream>, mech: &str, client_first: &[u8]) {
	let mut payload = Vec::new();
	payload.extend_from_slice(mech.as_bytes());
	payload.push(0);
	payload.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
	payload.extend_from_slice(client_first);
	let mut pkt = Vec::with_capacity(5 + payload.len());
	pkt.push(b'p');
	pkt.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
	pkt.extend_from_slice(&payload);
	stream.write_all(&pkt).await.expect("write SASLInitialResponse");
	stream.flush().await.expect("flush SASLInitialResponse");
}

async fn write_sasl_response(stream: &mut TlsStream<TcpStream>, client_final: &[u8]) {
	let mut pkt = Vec::with_capacity(5 + client_final.len());
	pkt.push(b'p');
	pkt.extend_from_slice(&((client_final.len() + 4) as i32).to_be_bytes());
	pkt.extend_from_slice(client_final);
	stream.write_all(&pkt).await.expect("write SASLResponse");
	stream.flush().await.expect("flush SASLResponse");
}

/// Complete SCRAM-SHA-256-PLUS (when `use_plus == true`) or plain SCRAM-SHA-256 over TLS.
/// Returns `Ok((pid, secret))` on auth success or `Err(sqlstate)` on failure.
async fn scram_auth(
	stream: &mut TlsStream<TcpStream>,
	user: &str,
	password: &str,
	mech: &str,
	gs2_header: &str,
	cb_override: Option<&[u8]>,
) -> Result<(i32, i32), String> {
	write_startup_packet(stream, user, "test/test").await;
	let (kind, payload) =
		timeout(IO_TIMEOUT, read_msg(stream)).await.expect("timeout").expect("read sasl");
	assert_eq!(kind, b'R', "expected AuthenticationSASL");
	let auth_type = i32::from_be_bytes(payload[0..4].try_into().expect("auth_type bytes"));
	assert_eq!(auth_type, 10, "expected AuthenticationSASL (10)");
	let mechs: Vec<&str> = payload[4..]
		.split(|&b| b == 0)
		.filter(|s| !s.is_empty())
		.map(|s| std::str::from_utf8(s).expect("mech utf8"))
		.collect();
	assert_eq!(mechs, vec!["SCRAM-SHA-256-PLUS", "SCRAM-SHA-256"]);

	let client_first_bare = format!("n={user},r=clientNonce123456");
	let client_first = format!("{gs2_header}{client_first_bare}");
	write_sasl_initial(stream, mech, client_first.as_bytes()).await;

	let (kind, payload) =
		timeout(IO_TIMEOUT, read_msg(stream)).await.expect("timeout").expect("read continue");
	if kind == b'E' {
		return Err(parse_error_code(&payload).unwrap_or_default());
	}
	assert_eq!(kind, b'R');
	assert_eq!(i32::from_be_bytes(payload[0..4].try_into().expect("sasl continue code")), 11);
	let server_first = std::str::from_utf8(&payload[4..]).expect("server_first utf8").to_owned();
	let mut combined_nonce = "";
	let mut salt_b64 = "";
	let mut iterations = 0u32;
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
	let mut cbind_raw = gs2_header.as_bytes().to_vec();
	if let Some(cb) = cb_override {
		cbind_raw.extend_from_slice(cb);
	}
	let cbind_b64 = STANDARD.encode(&cbind_raw);
	let client_final_without_proof = format!("c={cbind_b64},r={combined_nonce}");
	let auth_message = format!("{client_first_bare},{server_first},{client_final_without_proof}");

	let salted = pbkdf2_hmac_sha256(password.as_bytes(), &salt, iterations);
	let client_key = hmac_sha256(&salted, b"Client Key");
	let stored_key: [u8; 32] = Sha256::digest(client_key).into();
	let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
	let mut proof = [0u8; 32];
	for i in 0..32 {
		proof[i] = client_key[i] ^ client_sig[i];
	}
	let server_key = hmac_sha256(&salted, b"Server Key");
	let expected_server_sig = STANDARD.encode(hmac_sha256(&server_key, auth_message.as_bytes()));

	let client_final = format!("{client_final_without_proof},p={}", STANDARD.encode(proof));
	write_sasl_response(stream, client_final.as_bytes()).await;

	let mut backend_key = None;
	loop {
		let (kind, payload) =
			timeout(IO_TIMEOUT, read_msg(stream)).await.expect("timeout").expect("read final");
		match kind {
			b'E' => return Err(parse_error_code(&payload).unwrap_or_default()),
			b'R' => {
				let code = i32::from_be_bytes(payload[0..4].try_into().expect("auth code bytes"));
				if code == 12 {
					let server_final =
						std::str::from_utf8(&payload[4..]).expect("server_final utf8");
					assert_eq!(server_final, format!("v={expected_server_sig}"));
				}
			}
			b'K' => {
				let pid = i32::from_be_bytes(payload[0..4].try_into().expect("pid bytes"));
				let secret = i32::from_be_bytes(payload[4..8].try_into().expect("secret bytes"));
				backend_key = Some((pid, secret));
			}
			b'Z' => return Ok(backend_key.expect("BackendKeyData")),
			_ => {}
		}
	}
}

#[tokio::test]
async fn direct_tls_sslnegotiation_direct_connects_without_sslrequest() {
	let server = start_tls_server().await;
	let mut stream = connect_direct_tls(&server, &[b"postgresql"])
		.await
		.expect("direct TLS handshake must succeed");
	assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"postgresql"[..]));
	let _ = startup_returning_key(&mut stream, "root").await;
	send_query(&mut stream, "SELECT 42 AS answer").await;
	let (rows, err) = read_query_result(&mut stream).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![Some("42".to_owned())]]);
	server.shutdown.cancel();
}

#[tokio::test]
async fn encrypted_cancel_request_over_tls_cancels_active_query() {
	let server = start_tls_server().await;
	let mut holder = connect_direct_tls(&server, &[b"postgresql"]).await.expect("holder tls");
	let _ = startup_returning_key(&mut holder, "root").await;
	send_query(&mut holder, "SELECT pg_advisory_lock(777)").await;
	let (_, err) = read_query_result(&mut holder).await;
	assert_eq!(err, None);

	let mut waiter = connect_tls(&server, &[b"postgresql"]).await.expect("waiter tls");
	let (waiter_pid, waiter_secret) = startup_returning_key(&mut waiter, "root").await;
	// Waiter blocks waiting for the lock held by `holder`.
	send_query(&mut waiter, "SELECT pg_advisory_lock(777)").await;
	sleep(Duration::from_millis(80)).await;

	// Send CancelRequest over a fresh direct-TLS connection (libpq 17+ behavior).
	let mut cancel_conn = connect_direct_tls(&server, &[b"postgresql"]).await.expect("cancel tls");
	let mut cancel_pkt = Vec::with_capacity(16);
	cancel_pkt.extend_from_slice(&16i32.to_be_bytes());
	cancel_pkt.extend_from_slice(&CANCEL_REQUEST_CODE.to_be_bytes());
	cancel_pkt.extend_from_slice(&waiter_pid.to_be_bytes());
	cancel_pkt.extend_from_slice(&waiter_secret.to_be_bytes());
	cancel_conn.write_all(&cancel_pkt).await.expect("send encrypted cancel");
	cancel_conn.flush().await.expect("flush encrypted cancel");

	// Waiter must fail with 57014 (query_canceled) and remain usable.
	let (_, err) = read_query_result(&mut waiter).await;
	assert_eq!(
		err.as_deref(),
		Some("57014"),
		"expected query_canceled from encrypted CancelRequest"
	);

	send_query(&mut waiter, "SELECT 1").await;
	let (rows, err) = read_query_result(&mut waiter).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![Some("1".to_owned())]]);
	server.shutdown.cancel();
}

#[tokio::test]
async fn scram_sha256_plus_channel_binding_succeeds_and_rejects_bad_binding_or_downgrade() {
	let server = start_tls_server_with_auth().await;
	let cert_hash: [u8; 32] = Sha256::digest(server.cert.as_ref()).into();

	// 1. Valid SCRAM-SHA-256-PLUS with tls-server-end-point succeeds.
	let mut ok_conn = connect_direct_tls(&server, &[b"postgresql"]).await.expect("tls");
	let res = scram_auth(
		&mut ok_conn,
		"alice",
		"pencil",
		"SCRAM-SHA-256-PLUS",
		"p=tls-server-end-point,,",
		Some(&cert_hash),
	)
	.await;
	assert!(res.is_ok(), "valid SCRAM-SHA-256-PLUS failed: {res:?}");
	send_query(&mut ok_conn, "SELECT current_user").await;
	let (rows, err) = read_query_result(&mut ok_conn).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![Some("alice".to_owned())]]);

	// 2. Wrong channel binding digest must be rejected with 28P01.
	let mut bad_cb = connect_direct_tls(&server, &[b"postgresql"]).await.expect("tls");
	let wrong_hash = [0x42u8; 32];
	let res = scram_auth(
		&mut bad_cb,
		"alice",
		"pencil",
		"SCRAM-SHA-256-PLUS",
		"p=tls-server-end-point,,",
		Some(&wrong_hash),
	)
	.await;
	assert_eq!(res.err().as_deref(), Some("28P01"));

	// 3. Downgrade probe: plain SCRAM-SHA-256 with `y,,` when server offered -PLUS must be
	//    rejected.
	let mut downgrade = connect_direct_tls(&server, &[b"postgresql"]).await.expect("tls");
	let res = scram_auth(&mut downgrade, "alice", "pencil", "SCRAM-SHA-256", "y,,", None).await;
	assert_eq!(res.err().as_deref(), Some("28P01"));

	// 4. Plain SCRAM-SHA-256 with `n,,` still works for clients that opt out of channel binding.
	let mut plain = connect_direct_tls(&server, &[b"postgresql"]).await.expect("tls");
	let res = scram_auth(&mut plain, "alice", "pencil", "SCRAM-SHA-256", "n,,", None).await;
	assert!(res.is_ok(), "plain SCRAM-SHA-256 with n,, failed: {res:?}");

	server.shutdown.cancel();
}

#[tokio::test]
async fn pg_cancel_backend_and_pg_terminate_backend_control_live_sessions() {
	let server = start_tls_server_with_auth().await;
	let cert_hash: [u8; 32] = Sha256::digest(server.cert.as_ref()).into();

	let mut admin = connect_direct_tls(&server, &[b"postgresql"]).await.expect("admin tls");
	let (admin_pid, _) = scram_auth(
		&mut admin,
		"alice",
		"pencil",
		"SCRAM-SHA-256-PLUS",
		"p=tls-server-end-point,,",
		Some(&cert_hash),
	)
	.await
	.expect("admin auth");

	let mut victim = connect_direct_tls(&server, &[b"postgresql"]).await.expect("victim tls");
	let (victim_pid, _) = scram_auth(
		&mut victim,
		"bob",
		"viewer",
		"SCRAM-SHA-256-PLUS",
		"p=tls-server-end-point,,",
		Some(&cert_hash),
	)
	.await
	.expect("victim auth");

	// Non-owner (`bob`) cannot terminate owner (`alice`): 42501.
	send_query(&mut victim, &format!("SELECT pg_terminate_backend({admin_pid})")).await;
	let (_, err) = read_query_result(&mut victim).await;
	assert_eq!(err.as_deref(), Some("42501"));

	// Unknown pid returns false; NULL returns NULL.
	send_query(&mut admin, "SELECT pg_cancel_backend(999999)").await;
	let (rows, err) = read_query_result(&mut admin).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![Some("f".to_owned())]]);

	send_query(&mut admin, "SELECT pg_cancel_backend(NULL)").await;
	let (rows, err) = read_query_result(&mut admin).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![None]]);

	// Admin holds advisory lock 888, victim blocks on it, admin cancels victim via
	// pg_cancel_backend.
	send_query(&mut admin, "SELECT pg_advisory_lock(888)").await;
	let (_, err) = read_query_result(&mut admin).await;
	assert_eq!(err, None);

	send_query(&mut victim, "SELECT pg_advisory_lock(888)").await;
	sleep(Duration::from_millis(80)).await;

	send_query(&mut admin, &format!("SELECT pg_cancel_backend({victim_pid})")).await;
	let (rows, err) = read_query_result(&mut admin).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![Some("t".to_owned())]]);

	let (_, victim_err) = read_query_result(&mut victim).await;
	assert_eq!(victim_err.as_deref(), Some("57014"));

	// Admin terminates victim via pg_terminate_backend -> victim receives 57P01 and EOF.
	send_query(&mut admin, &format!("SELECT pg_terminate_backend({victim_pid})")).await;
	let (rows, err) = read_query_result(&mut admin).await;
	assert_eq!(err, None);
	assert_eq!(rows, vec![vec![Some("t".to_owned())]]);

	let (kind, payload) =
		timeout(IO_TIMEOUT, read_msg(&mut victim)).await.expect("57P01 timeout").expect("57P01");
	assert_eq!(kind, b'E');
	assert_eq!(parse_error_code(&payload).as_deref(), Some("57P01"));
	assert!(
		timeout(IO_TIMEOUT, read_msg(&mut victim)).await.expect("eof timeout").is_err(),
		"terminated backend must close stream"
	);

	server.shutdown.cancel();
}
