//! End-to-end MySQL wire tests for Phase 4A-3:
//! - `COM_STMT_FETCH` server-side binary cursors (`CURSOR_TYPE_READ_ONLY`)
//! - `COM_CHANGE_USER` re-authentication, state reset, and database switching
//! - `CLIENT_SESSION_TRACK` (`SERVER_SESSION_STATE_CHANGED` for schema and system variable changes)
//! - `KILL [CONNECTION | QUERY] <id>` and `COM_PROCESS_KILL`
//! - `LOAD DATA LOCAL INFILE` (`0xfb` LOCAL INFILE Request exchange, CSV/TSV, `IGNORE 1 LINES`,
//!   `NULL` via `\N`, `REPLACE`/`IGNORE`)

#![recursion_limit = "256"]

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

async fn start_server() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE USER app ON ROOT PASSWORD 'secret' ROLES OWNER; \
		 DEFINE NAMESPACE test; DEFINE DATABASE test; DEFINE DATABASE alt;",
		&Session::owner(),
	))
	.await
	.expect("setup");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_mywire::start(
		"127.0.0.1:0".parse().expect("addr"),
		Arc::clone(&ds),
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start mywire");
	(addr, ds, shutdown)
}

async fn connect_with_caps(
	addr: SocketAddr,
	user: &str,
	pass: &str,
	extra_caps: u32,
) -> (TcpStream, u32) {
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

	let mut resp = Vec::new();
	let caps = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_PLUGIN_AUTH
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_DEPRECATE_EOF
		| extra_caps;
	resp.extend_from_slice(&caps.to_le_bytes());
	resp.extend_from_slice(&0x0100_0000u32.to_le_bytes());
	resp.push(45);
	resp.extend_from_slice(&[0u8; 23]);
	resp.extend_from_slice(user.as_bytes());
	resp.push(0);
	resp.push(auth.len() as u8);
	resp.extend_from_slice(&auth);
	resp.extend_from_slice(b"test/test\0");
	resp.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &resp).await;
	let (_, mut ok) = read_packet(&mut stream).await;
	if ok[0] == 0xfe {
		let mut pw = pass.as_bytes().to_vec();
		pw.push(0);
		write_packet(&mut stream, 3, &pw).await;
		ok = read_packet(&mut stream).await.1;
	}
	assert_eq!(ok[0], 0x00, "auth failed: {ok:?}");
	(stream, conn_id)
}

fn read_lenenc_int(buf: &[u8], pos: &mut usize) -> u64 {
	let first = buf[*pos];
	*pos += 1;
	match first {
		0..=250 => u64::from(first),
		0xfc => {
			let v = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]);
			*pos += 2;
			u64::from(v)
		}
		0xfd => {
			let v = u32::from_le_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], 0]);
			*pos += 3;
			u64::from(v)
		}
		0xfe => {
			let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().expect("u64"));
			*pos += 8;
			v
		}
		_ => 0,
	}
}

async fn query_raw_ok(stream: &mut TcpStream, sql: &str) -> Vec<u8> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;
	read_packet(stream).await.1
}

async fn run_rows(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let (_, first) = read_packet(stream).await;
	if first[0] == 0x00 {
		return Vec::new();
	}
	assert_ne!(first[0], 0xff, "query failed: {}", String::from_utf8_lossy(&first[9..]));
	let mut pos = 0;
	let col_count = read_lenenc_int(&first, &mut pos) as usize;
	for _ in 0..col_count {
		let _ = read_packet(stream).await;
	}
	let mut rows = Vec::new();
	loop {
		let (_, pkt) = read_packet(stream).await;
		if pkt[0] == 0xfe && pkt.len() < 9 {
			break;
		}
		let mut p = 0;
		let mut row = Vec::with_capacity(col_count);
		for _ in 0..col_count {
			if pkt[p] == 0xfb {
				p += 1;
				row.push(None);
			} else {
				let len = read_lenenc_int(&pkt, &mut p) as usize;
				row.push(Some(String::from_utf8_lossy(&pkt[p..p + len]).into_owned()));
				p += len;
			}
		}
		rows.push(row);
	}
	rows
}

#[tokio::test]
async fn phase4a_mysql_stmt_fetch_cursor_and_session_track() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut stream, _) = connect_with_caps(addr, "root", "root", CLIENT_SESSION_TRACK).await;

	run_rows(&mut stream, "CREATE TABLE nums (id INT PRIMARY KEY, label VARCHAR(32))").await;
	run_rows(&mut stream, "INSERT INTO nums (id, label) VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;

	// 1. CLIENT_SESSION_TRACK on USE alt and SET autocommit = 0.
	let ok_use = query_raw_ok(&mut stream, "USE alt").await;
	assert_eq!(ok_use[0], 0x00);
	let status = u16::from_le_bytes([ok_use[3], ok_use[4]]);
	assert_ne!(
		status & SERVER_SESSION_STATE_CHANGED,
		0,
		"expected SERVER_SESSION_STATE_CHANGED on USE alt"
	);
	assert!(ok_use.windows(3).any(|w| w == b"alt"), "expected tracked schema 'alt' in OK packet");

	let ok_ac = query_raw_ok(&mut stream, "SET autocommit = 0").await;
	assert_eq!(ok_ac[0], 0x00);
	let ac_status = u16::from_le_bytes([ok_ac[3], ok_ac[4]]);
	assert_ne!(ac_status & SERVER_SESSION_STATE_CHANGED, 0);
	assert!(ok_ac.windows(10).any(|w| w == b"autocommit"));
	query_raw_ok(&mut stream, "SET autocommit = 1").await;
	query_raw_ok(&mut stream, "USE test").await;

	// 2. COM_STMT_PREPARE + COM_STMT_EXECUTE (CURSOR_TYPE_READ_ONLY) + COM_STMT_FETCH.
	let sql = "SELECT id, label FROM nums ORDER BY id";
	let mut prep = Vec::with_capacity(1 + sql.len());
	prep.push(COM_STMT_PREPARE);
	prep.extend_from_slice(sql.as_bytes());
	write_packet(&mut stream, 0, &prep).await;
	let (_, prep_ok) = read_packet(&mut stream).await;
	assert_eq!(prep_ok[0], 0x00, "prepare failed: {prep_ok:?}");
	let stmt_id = u32::from_le_bytes([prep_ok[1], prep_ok[2], prep_ok[3], prep_ok[4]]);
	let num_cols = u16::from_le_bytes([prep_ok[5], prep_ok[6]]);
	assert_eq!(num_cols, 2);
	for _ in 0..num_cols {
		let _ = read_packet(&mut stream).await;
	}

	// Execute with CURSOR_TYPE_READ_ONLY (0x01).
	let mut exec = Vec::with_capacity(10);
	exec.push(COM_STMT_EXECUTE);
	exec.extend_from_slice(&stmt_id.to_le_bytes());
	exec.push(CURSOR_TYPE_READ_ONLY);
	exec.extend_from_slice(&1u32.to_le_bytes());
	write_packet(&mut stream, 0, &exec).await;

	let (_, col_count_pkt) = read_packet(&mut stream).await;
	assert_eq!(col_count_pkt[0], 2);
	let _ = read_packet(&mut stream).await;
	let _ = read_packet(&mut stream).await;
	let (_, cursor_eof) = read_packet(&mut stream).await;
	assert_eq!(cursor_eof[0], 0xfe);
	let cur_status = u16::from_le_bytes([cursor_eof[3], cursor_eof[4]]);
	assert_ne!(cur_status & SERVER_STATUS_CURSOR_EXISTS, 0, "expected CURSOR_EXISTS");

	// Fetch 2 rows first -> 2 binary rows + EOF with CURSOR_EXISTS (1 row still remaining).
	let mut fetch1 = Vec::with_capacity(9);
	fetch1.push(COM_STMT_FETCH);
	fetch1.extend_from_slice(&stmt_id.to_le_bytes());
	fetch1.extend_from_slice(&2u32.to_le_bytes());
	write_packet(&mut stream, 0, &fetch1).await;
	let (_, r1) = read_packet(&mut stream).await;
	let (_, r2) = read_packet(&mut stream).await;
	let (_, eof1) = read_packet(&mut stream).await;
	assert_eq!(r1[0], 0x00, "binary row 1 header");
	assert_eq!(r2[0], 0x00, "binary row 2 header");
	assert_eq!(eof1[0], 0xfe);
	let s1 = u16::from_le_bytes([eof1[3], eof1[4]]);
	assert_ne!(s1 & SERVER_STATUS_CURSOR_EXISTS, 0);
	assert_eq!(s1 & SERVER_STATUS_LAST_ROW_SENT, 0);

	// Fetch next 5 rows -> remaining 1 row + EOF with LAST_ROW_SENT.
	let mut fetch2 = Vec::with_capacity(9);
	fetch2.push(COM_STMT_FETCH);
	fetch2.extend_from_slice(&stmt_id.to_le_bytes());
	fetch2.extend_from_slice(&5u32.to_le_bytes());
	write_packet(&mut stream, 0, &fetch2).await;
	let (_, r3) = read_packet(&mut stream).await;
	let (_, eof2) = read_packet(&mut stream).await;
	assert_eq!(r3[0], 0x00, "binary row 3 header");
	assert_eq!(eof2[0], 0xfe);
	let s2 = u16::from_le_bytes([eof2[3], eof2[4]]);
	assert_ne!(s2 & SERVER_STATUS_LAST_ROW_SENT, 0, "expected LAST_ROW_SENT");

	shutdown.cancel();
}

#[tokio::test]
async fn phase4a_mysql_change_user_kill_and_load_data_local() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut conn1, id1) =
		connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES | CLIENT_SESSION_TRACK).await;
	let (mut conn2, id2) = connect_with_caps(addr, "root", "root", 0).await;
	assert_ne!(id1, id2);

	// 1. LOAD DATA LOCAL INFILE with CSV, IGNORE 1 LINES, quoted comma, and \N NULL.
	run_rows(
		&mut conn1,
		"CREATE TABLE imports (id INT PRIMARY KEY, name VARCHAR(64), note VARCHAR(64))",
	)
	.await;
	let load_sql = "LOAD DATA LOCAL INFILE '/tmp/test.csv' INTO TABLE imports \
		FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' \
		LINES TERMINATED BY '\\n' IGNORE 1 LINES (id, name, note)";
	let mut q = Vec::with_capacity(1 + load_sql.len());
	q.push(COM_QUERY);
	q.extend_from_slice(load_sql.as_bytes());
	write_packet(&mut conn1, 0, &q).await;

	// Expect LOCAL INFILE Request (0xfb + filename).
	let (req_seq, local_req) = read_packet(&mut conn1).await;
	assert_eq!(local_req[0], LOCAL_INFILE_HEADER);
	assert_eq!(&local_req[1..], b"/tmp/test.csv");

	// Stream CSV data in two chunks + terminating empty packet.
	write_packet(&mut conn1, req_seq.wrapping_add(1), b"id,name,note\n1,\"alpha, inc\",ok\n").await;
	write_packet(&mut conn1, req_seq.wrapping_add(2), b"2,beta,\\N\n").await;
	write_packet(&mut conn1, req_seq.wrapping_add(3), b"").await;

	let (_, load_ok) = read_packet(&mut conn1).await;
	assert_eq!(load_ok[0], 0x00, "LOAD DATA failed: {:?}", String::from_utf8_lossy(&load_ok));
	assert_eq!(load_ok[1], 2, "expected 2 affected rows");

	let imported = run_rows(&mut conn1, "SELECT id, name, note FROM imports ORDER BY id").await;
	assert_eq!(
		imported,
		vec![
			vec![Some("1".into()), Some("alpha, inc".into()), Some("ok".into())],
			vec![Some("2".into()), Some("beta".into()), None],
		]
	);

	// 2. COM_CHANGE_USER switches user to 'app', switches DB to 'alt', and resets @vars.
	run_rows(&mut conn1, "SET @keep = 123").await;
	let mut chg = Vec::new();
	chg.push(COM_CHANGE_USER);
	chg.extend_from_slice(b"app\0");
	chg.push(0); // empty auth response -> triggers AuthSwitchRequest clear password on loopback
	chg.extend_from_slice(b"test/alt\0");
	chg.extend_from_slice(&45u16.to_le_bytes());
	chg.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut conn1, 0, &chg).await;
	let (sw_seq, sw_pkt) = read_packet(&mut conn1).await;
	assert_eq!(sw_pkt[0], 0xfe, "expected AuthSwitchRequest: {sw_pkt:?}");
	write_packet(&mut conn1, sw_seq.wrapping_add(1), b"secret\0").await;
	let (_, chg_ok) = read_packet(&mut conn1).await;
	assert_eq!(chg_ok[0], 0x00, "COM_CHANGE_USER failed: {chg_ok:?}");
	let chg_status = u16::from_le_bytes([chg_ok[3], chg_ok[4]]);
	assert_ne!(
		chg_status & SERVER_SESSION_STATE_CHANGED,
		0,
		"COM_CHANGE_USER should emit SESSION_TRACK_SCHEMA: {chg_ok:?}"
	);

	assert_eq!(run_rows(&mut conn1, "SELECT DATABASE()").await, vec![vec![Some("alt".into())]]);
	let who = run_rows(&mut conn1, "SELECT USER()").await;
	assert!(who[0][0].as_deref().unwrap_or("").starts_with("app@"), "{who:?}");
	assert_eq!(run_rows(&mut conn1, "SELECT @keep").await, vec![vec![None]]);

	// 3. KILL <unknown> -> 1094; COM_PROCESS_KILL <id2> terminates conn2.
	let kill_bad = query_raw_ok(&mut conn1, "KILL 999999").await;
	assert_eq!(kill_bad[0], 0xff);
	assert_eq!(u16::from_le_bytes([kill_bad[1], kill_bad[2]]), 1094);

	let mut com_kill = Vec::with_capacity(5);
	com_kill.push(COM_PROCESS_KILL);
	com_kill.extend_from_slice(&id2.to_le_bytes());
	write_packet(&mut conn1, 0, &com_kill).await;
	let (_, kill_ok) = read_packet(&mut conn1).await;
	assert_eq!(kill_ok[0], 0x00, "COM_PROCESS_KILL {id2} failed: {kill_ok:?}");

	// conn2 should observe EOF when server terminates it.
	let mut probe = [0u8; 1];
	let closed = timeout(Duration::from_secs(3), conn2.read(&mut probe)).await.expect("eof wait");
	assert_eq!(closed.unwrap_or(0), 0, "killed connection should be closed");

	shutdown.cancel();
}

async fn send_query(stream: &mut TcpStream, sql: &str) {
	let mut q = Vec::with_capacity(1 + sql.len());
	q.push(COM_QUERY);
	q.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &q).await;
}

#[tokio::test]
async fn load_data_local_is_refused_before_the_file_is_requested() {
	let (addr, ds, shutdown) = start_server().await;
	let res = ds
		.run(QueryRequest::new(
			"USE NS test DB test; DEFINE USER vic ON DATABASE PASSWORD 'vic' ROLES VIEWER;",
			&Session::owner(),
		))
		.await
		.expect("define viewer");
	for r in res {
		r.result.expect("define viewer statement");
	}
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE ld (v VARCHAR(16))").await;

	// A viewer is answered 1142 at once: no LOCAL INFILE Request, so no file is read.
	let (mut vic, _) = connect_with_caps(addr, "vic", "vic", CLIENT_LOCAL_FILES).await;
	send_query(&mut vic, "LOAD DATA LOCAL INFILE '/tmp/ld.txt' INTO TABLE ld (v)").await;
	let (_, reply) = read_packet(&mut vic).await;
	assert_ne!(reply[0], LOCAL_INFILE_HEADER, "the file was requested from a viewer");
	assert_eq!(reply[0], 0xff, "{reply:?}");
	assert_eq!(
		u16::from_le_bytes([reply[1], reply[2]]),
		1142,
		"{}",
		String::from_utf8_lossy(&reply)
	);
	// The connection is still in step and answers the next statement.
	assert_eq!(run_rows(&mut vic, "SELECT COUNT(*) FROM ld").await, vec![vec![Some("0".into())]]);

	// An owner's upload of more rows than one batch is inserted batch by batch, all of it.
	send_query(&mut root, "LOAD DATA LOCAL INFILE '/tmp/ld.txt' INTO TABLE ld (v)").await;
	let (req_seq, local_req) = read_packet(&mut root).await;
	assert_eq!(local_req[0], LOCAL_INFILE_HEADER);
	let mut body = Vec::new();
	for i in 0..1001 {
		body.extend_from_slice(format!("r{i}\r\n").as_bytes());
	}
	write_packet(&mut root, req_seq.wrapping_add(1), &body).await;
	write_packet(&mut root, req_seq.wrapping_add(2), b"").await;
	let (_, ok) = read_packet(&mut root).await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM ld").await,
		vec![vec![Some("1001".into())]]
	);
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM ld WHERE v = 'r1000'").await,
		vec![vec![Some("1".into())]]
	);

	shutdown.cancel();
}

/// Sends `sql`, answers the LOCAL INFILE Request with `body`, and returns the final reply.
async fn load_data(stream: &mut TcpStream, sql: &str, body: &[u8]) -> Vec<u8> {
	send_query(stream, sql).await;
	let (req_seq, local_req) = read_packet(stream).await;
	assert_eq!(
		local_req[0],
		LOCAL_INFILE_HEADER,
		"no LOCAL INFILE Request: {}",
		String::from_utf8_lossy(&local_req)
	);
	write_packet(stream, req_seq.wrapping_add(1), body).await;
	write_packet(stream, req_seq.wrapping_add(2), b"").await;
	read_packet(stream).await.1
}

#[tokio::test]
async fn load_data_into_a_qualified_table_writes_that_database() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE DATABASE ldx").await;
	run_rows(&mut root, "CREATE TABLE items (v VARCHAR(16))").await;
	run_rows(&mut root, "CREATE TABLE ldx.items (v VARCHAR(16))").await;

	let ok = load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE ldx.items (v)", b"a\nb\n")
		.await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM ldx.items").await,
		vec![vec![Some("2".into())]]
	);
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM items").await,
		vec![vec![Some("0".into())]]
	);

	// Without a column list, the columns are those of the named database's table.
	run_rows(&mut root, "CREATE TABLE ldx.wide (a INT, b VARCHAR(16))").await;
	let ok = load_data(
		&mut root,
		"LOAD DATA LOCAL INFILE 'f' INTO TABLE `ldx`.`wide` FIELDS TERMINATED BY ','",
		b"1,x\n",
	)
	.await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	assert_eq!(
		run_rows(&mut root, "SELECT a, b FROM ldx.wide").await,
		vec![vec![Some("1".into()), Some("x".into())]]
	);

	// Inside a transaction the load writes the named database too, and commits with it.
	run_rows(&mut root, "START TRANSACTION").await;
	let ok =
		load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE ldx.items (v)", b"c\n").await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	run_rows(&mut root, "COMMIT").await;
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM ldx.items").await,
		vec![vec![Some("3".into())]]
	);
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM items").await,
		vec![vec![Some("0".into())]]
	);

	shutdown.cancel();
}

fn err_number(reply: &[u8]) -> u16 {
	assert_eq!(reply[0], 0xff, "expected ERR: {}", String::from_utf8_lossy(reply));
	u16::from_le_bytes([reply[1], reply[2]])
}

#[tokio::test]
async fn load_data_without_an_insert_grant_is_refused_before_the_file_is_requested() {
	let (addr, ds, shutdown) = start_server().await;
	let res = ds
		.run(QueryRequest::new(
			"USE NS test DB test; DEFINE USER ed ON DATABASE PASSWORD 'ed' ROLES EDITOR;",
			&Session::owner(),
		))
		.await
		.expect("define editor");
	for r in res {
		r.result.expect("define editor statement");
	}
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE acl (v VARCHAR(16))").await;
	run_rows(&mut root, "GRANT SELECT ON test.acl TO 'ed'@'%'").await;

	// An editor holding SELECT but not INSERT is answered 1142 without a LOCAL INFILE Request.
	let (mut ed, _) = connect_with_caps(addr, "ed", "ed", CLIENT_LOCAL_FILES).await;
	for sql in [
		"LOAD DATA LOCAL INFILE 'f' INTO TABLE acl (v)",
		"LOAD DATA LOCAL INFILE 'f' INTO TABLE acl",
		"LOAD DATA LOCAL INFILE 'f' INTO TABLE test.acl (v)",
	] {
		send_query(&mut ed, sql).await;
		let (_, reply) = read_packet(&mut ed).await;
		assert_ne!(reply[0], LOCAL_INFILE_HEADER, "the file was requested for `{sql}`");
		assert_eq!(err_number(&reply), 1142, "{sql}: {}", String::from_utf8_lossy(&reply));
	}
	assert_eq!(run_rows(&mut ed, "SELECT COUNT(*) FROM acl").await, vec![vec![Some("0".into())]]);

	// `REPLACE` takes `DELETE` as well as `INSERT`.
	run_rows(&mut root, "GRANT INSERT ON test.acl TO 'ed'@'%'").await;
	send_query(&mut ed, "LOAD DATA LOCAL INFILE 'f' REPLACE INTO TABLE acl (v)").await;
	let (_, reply) = read_packet(&mut ed).await;
	assert_ne!(reply[0], LOCAL_INFILE_HEADER, "the file was requested for a REPLACE load");
	assert_eq!(err_number(&reply), 1142, "{}", String::from_utf8_lossy(&reply));

	// With the grant, the same statement loads.
	let ok = load_data(&mut ed, "LOAD DATA LOCAL INFILE 'f' INTO TABLE acl (v)", b"a\n").await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	assert_eq!(run_rows(&mut ed, "SELECT COUNT(*) FROM acl").await, vec![vec![Some("1".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn load_data_with_autocommit_off_joins_the_open_transaction() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE ac (v VARCHAR(16))").await;

	// The load is the first statement after `SET autocommit = 0`, so it opens the transaction.
	run_rows(&mut root, "SET autocommit = 0").await;
	let ok =
		load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE ac (v)", b"a\nb\nc\n").await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	run_rows(&mut root, "ROLLBACK").await;
	assert_eq!(run_rows(&mut root, "SELECT COUNT(*) FROM ac").await, vec![vec![Some("0".into())]]);

	let ok = load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE ac (v)", b"d\ne\n").await;
	assert_eq!(ok[0], 0x00, "LOAD DATA failed: {}", String::from_utf8_lossy(&ok));
	run_rows(&mut root, "COMMIT").await;
	run_rows(&mut root, "SET autocommit = 1").await;
	assert_eq!(run_rows(&mut root, "SELECT COUNT(*) FROM ac").await, vec![vec![Some("2".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn a_failed_load_data_in_a_transaction_leaves_none_of_its_rows() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE pk (id INT PRIMARY KEY)").await;

	// Rows 0..=249 span two batches; the duplicate of row 0 at the end fails the second one.
	let mut body = Vec::new();
	for i in 0..250 {
		body.extend_from_slice(format!("{i}\n").as_bytes());
	}
	body.extend_from_slice(b"0\n");

	run_rows(&mut root, "START TRANSACTION").await;
	run_rows(&mut root, "INSERT INTO pk (id) VALUES (1000)").await;
	let reply = load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE pk (id)", &body).await;
	assert_eq!(err_number(&reply), 1062, "{}", String::from_utf8_lossy(&reply));
	// The transaction stays usable and keeps the work of its earlier statements.
	run_rows(&mut root, "COMMIT").await;
	assert_eq!(
		run_rows(&mut root, "SELECT id FROM pk ORDER BY id").await,
		vec![vec![Some("1000".into())]]
	);

	// The same holds in the transaction that autocommit = 0 opens.
	run_rows(&mut root, "SET autocommit = 0").await;
	run_rows(&mut root, "INSERT INTO pk (id) VALUES (1001)").await;
	let reply = load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE pk (id)", &body).await;
	assert_eq!(err_number(&reply), 1062, "{}", String::from_utf8_lossy(&reply));
	run_rows(&mut root, "COMMIT").await;
	run_rows(&mut root, "SET autocommit = 1").await;
	assert_eq!(
		run_rows(&mut root, "SELECT id FROM pk ORDER BY id").await,
		vec![vec![Some("1000".into())], vec![Some("1001".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn a_failed_load_data_in_a_transaction_commits_no_earlier_batch() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE pk (id INT PRIMARY KEY)").await;

	// The second batch fails on its first row, before it writes anything.
	let mut body = Vec::new();
	for i in 2000..2200 {
		body.extend_from_slice(format!("{i}\n").as_bytes());
	}
	body.extend_from_slice(b"not a number\n");
	run_rows(&mut root, "START TRANSACTION").await;
	run_rows(&mut root, "INSERT INTO pk (id) VALUES (1)").await;
	let reply = load_data(&mut root, "LOAD DATA LOCAL INFILE 'f' INTO TABLE pk (id)", &body).await;
	assert_eq!(reply[0], 0xff, "expected ERR: {}", String::from_utf8_lossy(&reply));
	run_rows(&mut root, "COMMIT").await;
	assert_eq!(run_rows(&mut root, "SELECT id FROM pk").await, vec![vec![Some("1".into())]]);

	shutdown.cancel();
}

#[tokio::test]
async fn load_data_refuses_a_character_set_it_does_not_read() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE cs (v VARCHAR(16))").await;

	// A character set other than UTF-8 is refused before the file is requested.
	for (sql, number) in [
		("LOAD DATA LOCAL INFILE 'f' INTO TABLE cs CHARACTER SET latin1 (v)", 1235),
		("LOAD DATA LOCAL INFILE 'f' INTO TABLE cs CHARACTER SET binary (v)", 1235),
		("LOAD DATA LOCAL INFILE 'f' INTO TABLE cs CHARSET nope (v)", 1115),
	] {
		send_query(&mut root, sql).await;
		let (_, reply) = read_packet(&mut root).await;
		assert_ne!(reply[0], LOCAL_INFILE_HEADER, "the file was requested for `{sql}`");
		assert_eq!(err_number(&reply), number, "{sql}: {}", String::from_utf8_lossy(&reply));
		assert_eq!(
			run_rows(&mut root, "SELECT COUNT(*) FROM cs").await,
			vec![vec![Some("0".into())]]
		);
	}

	// UTF-8 by any of its names loads.
	for cs in ["utf8mb4", "utf8", "utf8mb3", "DEFAULT"] {
		let sql = format!("LOAD DATA LOCAL INFILE 'f' INTO TABLE cs CHARACTER SET {cs} (v)");
		let ok = load_data(&mut root, &sql, "\u{e9}\n".as_bytes()).await;
		assert_eq!(ok[0], 0x00, "{sql}: {}", String::from_utf8_lossy(&ok));
	}
	assert_eq!(
		run_rows(&mut root, "SELECT COUNT(*) FROM cs WHERE v = '\u{e9}'").await,
		vec![vec![Some("4".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn load_data_refuses_a_field_that_is_not_utf8() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE bad (a INT, b VARCHAR(16))").await;

	// The invalid byte sits past the first batch, so the batch before it is undone too.
	let mut body = Vec::new();
	for i in 0..250 {
		body.extend_from_slice(format!("{i},ok\n").as_bytes());
	}
	body.extend_from_slice(b"250,a\xffb\n");
	let sql = "LOAD DATA LOCAL INFILE 'f' INTO TABLE bad FIELDS TERMINATED BY ',' (a, b)";
	let reply = load_data(&mut root, sql, &body).await;
	assert_eq!(err_number(&reply), 1366, "{}", String::from_utf8_lossy(&reply));
	assert!(
		String::from_utf8_lossy(&reply).contains("'\\xFFb' for column 'b' at row 251"),
		"{}",
		String::from_utf8_lossy(&reply)
	);
	assert_eq!(run_rows(&mut root, "SELECT COUNT(*) FROM bad").await, vec![vec![Some("0".into())]]);

	// In a transaction the failed load leaves the transaction's earlier work in place.
	run_rows(&mut root, "START TRANSACTION").await;
	run_rows(&mut root, "INSERT INTO bad (a, b) VALUES (-1, 'kept')").await;
	let reply = load_data(&mut root, sql, &body).await;
	assert_eq!(err_number(&reply), 1366, "{}", String::from_utf8_lossy(&reply));
	run_rows(&mut root, "COMMIT").await;
	assert_eq!(
		run_rows(&mut root, "SELECT a, b FROM bad").await,
		vec![vec![Some("-1".into()), Some("kept".into())]]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn load_data_gives_a_missing_field_its_column_default() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut root, _) = connect_with_caps(addr, "root", "root", CLIENT_LOCAL_FILES).await;
	run_rows(&mut root, "CREATE TABLE dflt (a INT, b INT DEFAULT 7, c VARCHAR(8) DEFAULT 'x')")
		.await;

	// A line short of fields leaves the missing columns at their defaults; `\N` stays NULL.
	for (verb, base) in [("", 0), (" IGNORE", 10), (" REPLACE", 20)] {
		let sql = format!(
			"LOAD DATA LOCAL INFILE 'f'{verb} INTO TABLE dflt FIELDS TERMINATED BY ',' (a, b, c)"
		);
		let body = format!("{}\n{},\\N\n{},9,\\N\n", base + 1, base + 2, base + 3);
		let ok = load_data(&mut root, &sql, body.as_bytes()).await;
		assert_eq!(ok[0], 0x00, "{sql}: {}", String::from_utf8_lossy(&ok));
		assert_eq!(
			run_rows(
				&mut root,
				&format!(
					"SELECT a, b, c FROM dflt WHERE a > {base} AND a < {} ORDER BY a",
					base + 10
				)
			)
			.await,
			vec![
				vec![Some((base + 1).to_string()), Some("7".into()), Some("x".into())],
				vec![Some((base + 2).to_string()), None, Some("x".into())],
				vec![Some((base + 3).to_string()), Some("9".into()), None],
			],
			"{sql}"
		);
	}

	shutdown.cancel();
}

/// Prepare `sql` and run it with `CURSOR_TYPE_READ_ONLY`, returning the first packet of the answer.
async fn execute_with_cursor(stream: &mut TcpStream, sql: &str) -> Vec<u8> {
	let mut prep = vec![COM_STMT_PREPARE];
	prep.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &prep).await;
	let (_, prep_ok) = read_packet(stream).await;
	assert_eq!(prep_ok[0], 0x00, "prepare failed: {prep_ok:?}");
	let stmt_id = u32::from_le_bytes([prep_ok[1], prep_ok[2], prep_ok[3], prep_ok[4]]);
	let num_cols = u16::from_le_bytes([prep_ok[5], prep_ok[6]]);
	let num_params = u16::from_le_bytes([prep_ok[7], prep_ok[8]]);
	for _ in 0..(num_cols + num_params) {
		let _ = read_packet(stream).await;
	}
	let mut exec = vec![COM_STMT_EXECUTE];
	exec.extend_from_slice(&stmt_id.to_le_bytes());
	exec.push(CURSOR_TYPE_READ_ONLY);
	exec.extend_from_slice(&1u32.to_le_bytes());
	write_packet(stream, 0, &exec).await;
	let (_, first) = read_packet(stream).await;
	if first[0] != 0xff {
		// The column definitions and the EOF that opens the cursor.
		for _ in 0..=first[0] {
			let _ = read_packet(stream).await;
		}
	}
	first
}

/// The rows a connection's open cursors hold together are bounded: an execute whose cursor would
/// take them past the bound is refused with error 1041, and opens no cursor.
#[tokio::test]
async fn open_cursors_hold_a_bounded_number_of_bytes() {
	let (addr, _ds, shutdown) = start_server().await;
	let (mut stream, _) = connect_with_caps(addr, "root", "root", 0).await;
	run_rows(&mut stream, "CREATE TABLE few (id INT PRIMARY KEY)").await;
	let values: Vec<String> = (1..=35).map(|id| format!("({id})")).collect();
	run_rows(&mut stream, &format!("INSERT INTO few (id) VALUES {}", values.join(", "))).await;

	// Each cursor holds about 35 MB: one fits, a second open beside it does not.
	let sql = "SELECT REPEAT('x', 1000000) AS s FROM few";
	let first = execute_with_cursor(&mut stream, sql).await;
	assert_eq!(first[0], 1, "the first cursor opens with one column: {first:?}");
	let second = execute_with_cursor(&mut stream, sql).await;
	assert_eq!(second[0], 0xff, "the second cursor is refused");
	assert_eq!(err_number(&second), 1041);

	// The connection keeps working.
	assert_eq!(run_rows(&mut stream, "SELECT 1").await, vec![vec![Some("1".to_owned())]]);

	shutdown.cancel();
}
