//! End-to-end MySQL 8.4 wire tests for Phase 5B.3 (Object ACLs: `GRANT` / `REVOKE` & live
//! `SHOW GRANTS`):
//! - Table-level `GRANT` / `REVOKE` enforced fail-closed with MySQL `1142`
//!   (`ER_TABLEACCESS_DENIED_ERROR`) for non-owner users.
//! - Column-level `GRANT SELECT (id, title)` / `GRANT UPDATE (title)` allows authorized columns and
//!   denies unauthorized columns (`1142`) and wildcard `SELECT *` (`1142`).
//! - Non-owner users cannot execute `GRANT` or `REVOKE` (`1142`).
//! - Live `SHOW GRANTS FOR 'bob'@'%'` reflects persisted table and column grants and updates
//!   immediately after `REVOKE`.

#![recursion_limit = "256"]

use std::net::SocketAddr;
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
	stream.read_exact(&mut header).await.expect("read header");
	let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
	let mut payload = vec![0u8; len];
	stream.read_exact(&mut payload).await.expect("read payload");
	payload
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
	let len = payload.len();
	let header = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
	stream.write_all(&header).await.expect("write header");
	stream.write_all(payload).await.expect("write payload");
}

async fn start_server() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE app; \
		 USE DB app; \
		 DEFINE USER bob ON DATABASE PASSWORD 'bobpass' ROLES EDITOR; \
		 DEFINE USER carol ON DATABASE PASSWORD 'carolpass' ROLES EDITOR; \
		 DEFINE USER vic ON DATABASE PASSWORD 'vicpass' ROLES VIEWER; \
		 DEFINE DATABASE other;",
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

async fn connect_as(addr: SocketAddr, user: &str, password: &str) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let handshake = read_packet(&mut stream).await;
	assert_eq!(handshake[0], 10);
	let mut pos = 1;
	while handshake[pos] != 0 {
		pos += 1;
	}
	pos += 1 + 4;
	let mut salt = [0u8; 20];
	salt[..8].copy_from_slice(&handshake[pos..pos + 8]);
	pos += 9 + 2 + 1 + 2 + 2 + 1 + 10;
	salt[8..20].copy_from_slice(&handshake[pos..pos + 12]);

	let caps = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_PLUGIN_AUTH
		| CLIENT_DEPRECATE_EOF;
	let mut response = Vec::new();
	response.extend_from_slice(&caps.to_le_bytes());
	response.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
	response.push(CHARSET_UTF8MB4_GENERAL_CI as u8);
	response.extend_from_slice(&[0u8; 23]);
	response.extend_from_slice(user.as_bytes());
	response.push(0);
	response.push(20);
	response.extend_from_slice(&compute_mysql_native_password_scramble(password, &salt));
	response.extend_from_slice(b"test/app");
	response.push(0);
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let mut reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		let mut pw = password.as_bytes().to_vec();
		pw.push(0);
		write_packet(&mut stream, 3, &pw).await;
		reply = read_packet(&mut stream).await;
	}
	assert_eq!(reply[0], 0x00, "login as {user} failed: {}", String::from_utf8_lossy(&reply));
	stream
}

fn read_lenenc(buf: &[u8], pos: &mut usize) -> usize {
	let b = buf[*pos];
	*pos += 1;
	match b {
		0..=250 => b as usize,
		0xfc => {
			let v = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]) as usize;
			*pos += 2;
			v
		}
		0xfd => {
			let v = (buf[*pos] as usize)
				| ((buf[*pos + 1] as usize) << 8)
				| ((buf[*pos + 2] as usize) << 16);
			*pos += 3;
			v
		}
		0xfe => {
			let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().expect("8 bytes")) as usize;
			*pos += 8;
			v
		}
		_ => panic!("invalid lenenc byte {b:#x}"),
	}
}

async fn query(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (u16, String)> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	match first[0] {
		0x00 => Ok(Vec::new()),
		0xff => {
			let code = u16::from_le_bytes([first[1], first[2]]);
			let msg = String::from_utf8_lossy(&first[9..]).to_string();
			Err((code, msg))
		}
		_ => {
			let mut pos = 0;
			let col_count = read_lenenc(&first, &mut pos);
			for _ in 0..col_count {
				let _col_def = read_packet(stream).await;
			}
			let mut rows = Vec::new();
			loop {
				let pkt = read_packet(stream).await;
				if pkt[0] == 0xfe && pkt.len() < 9 {
					break;
				}
				if pkt[0] == 0xff {
					let code = u16::from_le_bytes([pkt[1], pkt[2]]);
					let msg = String::from_utf8_lossy(&pkt[9..]).to_string();
					return Err((code, msg));
				}
				let mut row = Vec::with_capacity(col_count);
				let mut p = 0;
				for _ in 0..col_count {
					if pkt[p] == 0xfb {
						p += 1;
						row.push(None);
					} else {
						let len = read_lenenc(&pkt, &mut p);
						let val = String::from_utf8_lossy(&pkt[p..p + len]).to_string();
						p += len;
						row.push(Some(val));
					}
				}
				rows.push(row);
			}
			Ok(rows)
		}
	}
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	query(stream, sql).await.unwrap_or_else(|(c, m)| panic!("{sql} failed ({c}): {m}"))
}

#[tokio::test]
async fn mysql_table_and_column_grants_revoke_and_show_grants() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;
	let mut carol = connect_as(addr, "carol", "carolpass").await;

	run(
		&mut root,
		"CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(64), secret VARCHAR(64))",
	)
	.await;
	run(&mut root, "INSERT INTO items (id, title, secret) VALUES (1, 'alpha', 'top-secret')").await;

	// Grant bob SELECT + INSERT on items; ACL enforcement turns on for `items`.
	run(&mut root, "GRANT SELECT, INSERT ON app.items TO 'bob'@'%'").await;

	// Bob can SELECT and INSERT, but cannot UPDATE or DELETE.
	let rows = run(&mut bob, "SELECT id, title FROM items ORDER BY id").await;
	assert_eq!(rows, vec![vec![Some("1".into()), Some("alpha".into())]]);
	run(&mut bob, "INSERT INTO items (id, title, secret) VALUES (2, 'beta', 'classified')").await;

	let (code, msg) =
		query(&mut bob, "UPDATE items SET title = 'hacked' WHERE id = 1").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 on denied UPDATE: {msg}");

	let (code, msg) = query(&mut bob, "DELETE FROM items WHERE id = 1").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 on denied DELETE: {msg}");

	// Carol has NO grants on `items`, so SELECT is denied with 1142.
	let (code, msg) = query(&mut carol, "SELECT id FROM items").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 for ungranted user carol: {msg}");

	// Non-owner cannot execute GRANT or REVOKE.
	let (code, msg) =
		query(&mut bob, "GRANT ALL PRIVILEGES ON app.items TO 'carol'@'%'").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 for non-owner GRANT: {msg}");

	// Column-level GRANT for carol: SELECT (id, title) and UPDATE (title).
	run(&mut root, "GRANT SELECT (id, title), UPDATE (title) ON app.items TO 'carol'@'%'").await;
	let carol_rows = run(&mut carol, "SELECT id, title FROM items ORDER BY id").await;
	assert_eq!(
		carol_rows,
		vec![
			vec![Some("1".into()), Some("alpha".into())],
			vec![Some("2".into()), Some("beta".into())],
		]
	);
	let (code, msg) = query(&mut carol, "SELECT secret FROM items").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 on denied column SELECT: {msg}");
	let (code, msg) = query(&mut carol, "SELECT * FROM items").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 on wildcard SELECT with column-only grant: {msg}");

	run(&mut carol, "UPDATE items SET title = 'alpha-v2' WHERE id = 1").await;
	let (code, msg) =
		query(&mut carol, "UPDATE items SET secret = 'leaked' WHERE id = 1").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 on denied column UPDATE: {msg}");

	// Live SHOW GRANTS reflects persisted table & column grants.
	let bob_grants = run(&mut root, "SHOW GRANTS FOR 'bob'@'%'").await;
	let bob_text: Vec<String> = bob_grants.into_iter().filter_map(|mut r| r.pop()?).collect();
	assert!(
		bob_text.iter().any(|line| line.contains("INSERT")
			&& line.contains("SELECT")
			&& line.contains("`items`")),
		"expected live table grants for bob, got {bob_text:?}"
	);

	let carol_grants = run(&mut root, "SHOW GRANTS FOR 'carol'@'%'").await;
	let carol_text: Vec<String> = carol_grants.into_iter().filter_map(|mut r| r.pop()?).collect();
	assert!(
		carol_text.iter().any(
			|line| line.contains("SELECT (`id`, `title`)") && line.contains("UPDATE (`title`)")
		),
		"expected live column grants for carol, got {carol_text:?}"
	);

	// Non-owner EDITOR cannot execute destructive DDL (DROP / ALTER / RENAME / CREATE INDEX).
	for ddl in [
		"DROP TABLE items",
		"DROP TABLE IF EXISTS items",
		"ALTER TABLE items ADD COLUMN hacked INT",
		"RENAME TABLE items TO stolen_items",
		"CREATE INDEX idx_hack ON items (title)",
	] {
		let (code, msg) = query(&mut bob, ddl)
			.await
			.expect_err(&format!("expected 1142 for non-owner DDL: {ddl}"));
		assert_eq!(code, 1142, "expected 1142 for `{ddl}`: {msg}");
	}
	assert_eq!(
		run(&mut root, "SELECT id, title FROM items ORDER BY id").await,
		vec![
			vec![Some("1".into()), Some("alpha-v2".into())],
			vec![Some("2".into()), Some("beta".into())],
		]
	);

	// INSERT ... ON DUPLICATE KEY UPDATE must check SELECT grants on RHS column reads,
	// while allowing VALUES(col) references to the proposed inserted row.
	run(&mut root, "GRANT INSERT ON app.items TO 'carol'@'%'").await;
	let (code, msg) = query(
		&mut carol,
		"INSERT INTO items (id, title, secret) VALUES (1, 'x', 'y') \
		 ON DUPLICATE KEY UPDATE title = secret",
	)
	.await
	.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 on ungranted ON DUPLICATE KEY UPDATE RHS read: {msg}");

	let (code, msg) = query(
		&mut carol,
		"INSERT INTO items (id, title, secret) VALUES (1, 'x', 'y') \
		 ON DUPLICATE KEY UPDATE title = items.secret",
	)
	.await
	.unwrap_err();
	assert_eq!(
		code, 1142,
		"expected 1142 on qualified ungranted ON DUPLICATE KEY UPDATE RHS read: {msg}"
	);

	// VALUES(title) references the proposed inserted row rather than existing secret data.
	run(
		&mut carol,
		"INSERT INTO items (id, title, secret) VALUES (1, 'alpha-v3', 'ignored') \
		 ON DUPLICATE KEY UPDATE title = VALUES(title)",
	)
	.await;
	assert_eq!(
		run(&mut root, "SELECT title, secret FROM items WHERE id = 1").await,
		vec![vec![Some("alpha-v3".into()), Some("top-secret".into())]]
	);

	// REVOKE immediately removes access and disappears from SHOW GRANTS.
	run(&mut root, "REVOKE INSERT ON app.items FROM 'bob'@'%'").await;
	let (code, msg) =
		query(&mut bob, "INSERT INTO items (id, title, secret) VALUES (3, 'gamma', 'nope')")
			.await
			.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 after REVOKE INSERT: {msg}");

	let bob_grants_after = run(&mut root, "SHOW GRANTS FOR 'bob'@'%'").await;
	let bob_after_text: Vec<String> =
		bob_grants_after.into_iter().filter_map(|mut r| r.pop()?).collect();
	assert!(
		bob_after_text.iter().all(|line| !line.contains("INSERT")),
		"revoked INSERT still appeared in SHOW GRANTS: {bob_after_text:?}"
	);

	// Joined SELECT honors per-relation column-level SELECT grants across both sides.
	run(&mut root, "CREATE TABLE depts (id INT PRIMARY KEY, title VARCHAR(64), budget INT)").await;
	run(
		&mut root,
		"CREATE TABLE emp (id INT PRIMARY KEY, name VARCHAR(64), dept_id INT, secret VARCHAR(64))",
	)
	.await;
	run(&mut root, "INSERT INTO depts (id, title, budget) VALUES (10, 'Eng', 999999)").await;
	run(&mut root, "INSERT INTO emp (id, name, dept_id, secret) VALUES (1, 'Ada', 10, 'ssn-123')")
		.await;
	run(&mut root, "GRANT SELECT (name, dept_id) ON app.emp TO 'carol'@'%'").await;
	run(&mut root, "GRANT SELECT (id, title) ON app.depts TO 'carol'@'%'").await;

	assert_eq!(
		run(
			&mut carol,
			"SELECT e.name, d.title FROM emp e JOIN depts d ON e.dept_id = d.id ORDER BY e.name"
		)
		.await,
		vec![vec![Some("Ada".into()), Some("Eng".into())]]
	);
	assert_eq!(
		run(&mut carol, "SELECT e.name, title FROM emp e JOIN depts d ON e.dept_id = d.id").await,
		vec![vec![Some("Ada".into()), Some("Eng".into())]]
	);
	assert_eq!(
		run(
			&mut carol,
			"SELECT e.name AS display_name, d.title FROM emp e JOIN depts d ON e.dept_id = d.id \
			 GROUP BY display_name, d.title ORDER BY display_name"
		)
		.await,
		vec![vec![Some("Ada".into()), Some("Eng".into())]]
	);
	assert_eq!(
		run(
			&mut carol,
			"SELECT title AS display_title, COUNT(*) AS cnt FROM items \
			 GROUP BY display_title HAVING cnt > 0 ORDER BY display_title"
		)
		.await,
		vec![
			vec![Some("alpha-v3".into()), Some("1".into())],
			vec![Some("beta".into()), Some("1".into())],
		]
	);

	// Ungranted columns, wildcards, and shadowed-alias GROUP BY / HAVING / ORDER BY probes are
	// denied with 1142.
	for denied in [
		"SELECT e.secret, d.title FROM emp e JOIN depts d ON e.dept_id = d.id",
		"SELECT e.name, d.budget FROM emp e JOIN depts d ON e.dept_id = d.id",
		"SELECT e.name, secret FROM emp e JOIN depts d ON e.dept_id = d.id",
		"SELECT * FROM emp e JOIN depts d ON e.dept_id = d.id",
		"SELECT e.* FROM emp e JOIN depts d ON e.dept_id = d.id",
		"SELECT e.name, 1 AS secret FROM emp e JOIN depts d ON e.dept_id = d.id \
		 GROUP BY e.name, secret HAVING secret = 'ssn-123'",
		"SELECT id, 1 AS secret FROM items GROUP BY id, secret HAVING secret = 'top-secret'",
		"SELECT id, 1 AS secret FROM items GROUP BY id, secret",
		"SELECT id, 1 AS secret FROM items ORDER BY secret",
	] {
		let (code, msg) = query(&mut carol, denied)
			.await
			.expect_err(&format!("expected 1142 for denied query: {denied}"));
		assert_eq!(code, 1142, "expected 1142 for `{denied}`: {msg}");
	}

	// SELECT LIMIT / OFFSET subqueries, UPDATE/DELETE ORDER BY & LIMIT clauses, and SET
	// subqueries must enforce ACLs and target-column SELECT grants.
	run(&mut root, "CREATE TABLE secret_gate (id INT PRIMARY KEY)").await;
	run(&mut root, "INSERT INTO secret_gate (id) VALUES (1), (2)").await;
	run(&mut root, "GRANT SELECT ON app.secret_gate TO 'bob'@'%'").await;

	run(&mut root, "CREATE TABLE row_sel (id INT PRIMARY KEY, marker INT, secret VARCHAR(64))")
		.await;
	run(
		&mut root,
		"INSERT INTO row_sel (id, marker, secret) VALUES (1, 10, 'aaa'), (2, 20, 'zzz')",
	)
	.await;
	run(&mut root, "GRANT SELECT (marker), UPDATE (marker), DELETE ON app.row_sel TO 'carol'@'%'")
		.await;

	for denied in [
		"SELECT id FROM items LIMIT (SELECT COUNT(*) FROM secret_gate)",
		"SELECT id FROM items LIMIT 1 OFFSET (SELECT COUNT(*) FROM secret_gate)",
		"UPDATE row_sel SET marker = 99 ORDER BY secret LIMIT 1",
		"UPDATE row_sel SET marker = 99 LIMIT (SELECT COUNT(*) FROM secret_gate)",
		"DELETE FROM row_sel ORDER BY secret LIMIT 1",
		"DELETE FROM row_sel LIMIT (SELECT COUNT(*) FROM secret_gate)",
		"SET @leak = (SELECT COUNT(*) FROM secret_gate)",
	] {
		let (code, msg) = query(&mut carol, denied)
			.await
			.expect_err(&format!("expected 1142 for denied LIMIT/ORDER BY query: {denied}"));
		assert_eq!(code, 1142, "expected 1142 for `{denied}`: {msg}");
	}
	// UPDATE and DELETE ordering by granted `marker` only succeed.
	run(&mut carol, "UPDATE row_sel SET marker = 15 ORDER BY marker LIMIT 1").await;
	run(&mut carol, "DELETE FROM row_sel ORDER BY marker LIMIT 1").await;
	assert_eq!(
		run(&mut root, "SELECT id, marker FROM row_sel ORDER BY id").await,
		vec![vec![Some("2".into()), Some("20".into())]]
	);

	shutdown.cancel();
}

/// `SELECT ... FOR UPDATE` needs `UPDATE`, `DELETE` or `LOCK TABLES` besides `SELECT`; `FOR SHARE`
/// and `LOCK IN SHARE MODE` need the `SELECT` grant alone. A viewer may take no row lock at all: a
/// shared lock blocks the writers of other sessions as an exclusive one does.
#[tokio::test]
async fn mysql_for_update_requires_a_write_privilege() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;
	let mut vic = connect_as(addr, "vic", "vicpass").await;

	run(&mut root, "CREATE TABLE lk (id INT PRIMARY KEY, v INT)").await;
	run(&mut root, "INSERT INTO lk (id, v) VALUES (1, 10)").await;

	assert_eq!(run(&mut vic, "SELECT v FROM lk WHERE id = 1").await, vec![vec![Some("10".into())]]);
	let (code, msg) =
		query(&mut vic, "SELECT v FROM lk WHERE id = 1 FOR UPDATE").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 for a viewer's FOR UPDATE: {msg}");
	assert!(msg.contains("SELECT with locking clause"), "unexpected message: {msg}");
	for shared in ["FOR SHARE", "LOCK IN SHARE MODE"] {
		let (code, msg) =
			query(&mut vic, &format!("SELECT v FROM lk WHERE id = 1 {shared}")).await.unwrap_err();
		assert_eq!(code, 1142, "expected 1142 for a viewer's {shared}: {msg}");
		assert!(msg.contains("SELECT with locking clause"), "unexpected message: {msg}");
	}

	run(&mut root, "GRANT SELECT ON app.lk TO 'bob'@'%'").await;
	assert_eq!(
		run(&mut bob, "SELECT v FROM lk WHERE id = 1 FOR SHARE").await,
		vec![vec![Some("10".into())]]
	);
	let (code, msg) =
		query(&mut bob, "SELECT v FROM lk WHERE id = 1 FOR UPDATE").await.unwrap_err();
	assert_eq!(code, 1142, "expected 1142 for FOR UPDATE with SELECT alone: {msg}");

	run(&mut root, "GRANT DELETE ON app.lk TO 'bob'@'%'").await;
	assert_eq!(
		run(&mut bob, "SELECT v FROM lk WHERE id = 1 FOR UPDATE").await,
		vec![vec![Some("10".into())]]
	);

	shutdown.cancel();
}

/// `GRANT ... ON db.*` names the tables of `db`, which must be the current database: grants are
/// kept in the current database, so another database's wildcard is refused rather than granting
/// on, and enforcing ACLs over, every table of the current one.
#[tokio::test]
async fn mysql_grant_on_another_database_wildcard_refused() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(&mut root, "CREATE TABLE gp (id INT PRIMARY KEY, v INT)").await;
	run(&mut root, "INSERT INTO gp (id, v) VALUES (1, 10)").await;

	let (_, msg) = query(&mut root, "GRANT SELECT ON other.* TO 'vic'@'%'").await.unwrap_err();
	assert!(msg.contains("database other than the current one"), "unexpected message: {msg}");
	let (_, msg) = query(&mut root, "REVOKE SELECT ON other.* FROM 'vic'@'%'").await.unwrap_err();
	assert!(msg.contains("database other than the current one"), "unexpected message: {msg}");

	// Nothing was granted, so the ACL of `gp` is not enforced and bob still reads it.
	assert_eq!(run(&mut bob, "SELECT v FROM gp").await, vec![vec![Some("10".into())]]);

	run(&mut root, "GRANT SELECT ON app.* TO 'vic'@'%'").await;
	let grants = run(&mut root, "SHOW GRANTS FOR 'vic'@'%'").await;
	assert!(
		grants.iter().any(|row| row[0].as_deref().is_some_and(|g| g.contains("`app`.`gp`"))),
		"expected a grant on app.gp, got {grants:?}"
	);

	shutdown.cancel();
}

/// An unqualified name in a nested query that no nested `FROM` provably exposes resolves against
/// the enclosing query, as MySQL resolves it, so it needs the enclosing table's column grant: a
/// nested relation whose columns are unknown or a common table expression that hides a table
/// does not stand in for the enclosing column.
#[tokio::test]
async fn mysql_correlated_unqualified_column_needs_the_outer_column_grant() {
	let (addr, ds, shutdown) = start_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(&mut root, "CREATE TABLE accounts (id INT PRIMARY KEY, public_col TEXT, secret TEXT)")
		.await;
	run(&mut root, "CREATE TABLE allowed (id INT PRIMARY KEY, label TEXT)").await;
	run(&mut root, "CREATE TABLE vault (id INT PRIMARY KEY, secret TEXT)").await;
	run(&mut root, "INSERT INTO accounts VALUES (1, 'pub', 'TOPSECRET')").await;
	run(&mut root, "INSERT INTO allowed VALUES (1, 'ok')").await;
	run(&mut root, "INSERT INTO vault VALUES (1, 'vaulted')").await;
	ds.run(QueryRequest::new(
		"USE NS test DB app; DEFINE TABLE free SCHEMALESS; CREATE free:1 SET label = 'loose';",
		&Session::owner(),
	))
	.await
	.expect("schemaless table");
	run(
		&mut root,
		"GRANT SELECT (id, public_col), UPDATE (public_col) ON app.accounts TO 'bob'@'%'",
	)
	.await;
	for table in ["allowed", "vault", "free"] {
		run(&mut root, &format!("GRANT SELECT ON app.{table} TO 'bob'@'%'")).await;
	}

	for denied in [
		"SELECT public_col, (SELECT secret FROM allowed LIMIT 1) FROM accounts",
		"SELECT public_col, (SELECT (SELECT secret FROM allowed a2 LIMIT 1) FROM allowed LIMIT 1) \
		 FROM accounts",
		"SELECT public_col, (SELECT v FROM (SELECT secret AS v) d LIMIT 1) FROM accounts",
		"SELECT public_col FROM accounts WHERE EXISTS (SELECT 1 FROM allowed WHERE secret = 'x')",
		"SELECT public_col, (SELECT a.label FROM allowed a JOIN allowed b ON secret = b.label \
		 LIMIT 1) FROM accounts",
		"SELECT public_col, (SELECT secret FROM free LIMIT 1) FROM accounts",
		"UPDATE accounts SET public_col = 'x' WHERE EXISTS \
		 (SELECT 1 FROM allowed WHERE secret = 'TOPSECRET')",
	] {
		let (code, msg) = query(&mut bob, denied)
			.await
			.expect_err(&format!("expected 1142 for correlated read: {denied}"));
		assert_eq!(code, 1142, "expected 1142 for `{denied}`: {msg}");
	}

	// A name a nested `FROM` provably exposes binds there and needs no grant on `accounts`.
	for (allowed, expected) in [
		("SELECT public_col, (SELECT label FROM allowed LIMIT 1) FROM accounts", "ok"),
		("SELECT public_col, (SELECT secret FROM vault LIMIT 1) FROM accounts", "vaulted"),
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
			run(&mut bob, allowed).await,
			vec![vec![Some("pub".into()), Some(expected.into())]],
			"{allowed}"
		);
	}
	assert_eq!(
		run(
			&mut bob,
			"SELECT public_col FROM accounts \
			 WHERE EXISTS (SELECT * FROM allowed WHERE allowed.id = accounts.id)"
		)
		.await,
		vec![vec![Some("pub".into())]]
	);
	run(&mut bob, "UPDATE accounts SET public_col = 'pub' WHERE id IN (SELECT id FROM allowed)")
		.await;

	shutdown.cancel();
}

/// An outer `FOR UPDATE` locks the rows of its own query block only, not those a derived table
/// reads, so it needs a write privilege on the outer block's tables alone; a derived table's own
/// locking clause needs one on the tables it reads.
#[tokio::test]
async fn mysql_for_update_needs_no_write_privilege_on_a_derived_tables_tables() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut root = connect_as(addr, "root", "root").await;
	let mut holder = connect_as(addr, "root", "root").await;
	let mut bob = connect_as(addr, "bob", "bobpass").await;

	run(&mut root, "CREATE TABLE dla (id INT PRIMARY KEY, v INT)").await;
	run(&mut root, "CREATE TABLE dlb (id INT PRIMARY KEY, w INT)").await;
	run(&mut root, "INSERT INTO dla (id, v) VALUES (1, 10)").await;
	run(&mut root, "INSERT INTO dlb (id, w) VALUES (1, 20)").await;
	run(&mut root, "GRANT SELECT, UPDATE ON app.dla TO 'bob'@'%'").await;
	run(&mut root, "GRANT SELECT ON app.dlb TO 'bob'@'%'").await;

	let derived = "SELECT dla.v, d.w FROM dla JOIN (SELECT id, w FROM dlb) d ON d.id = dla.id \
	               FOR UPDATE";
	assert_eq!(run(&mut bob, derived).await, vec![vec![Some("10".into()), Some("20".into())]]);
	for denied in [
		"SELECT * FROM (SELECT id, w FROM dlb FOR UPDATE) d",
		"SELECT dla.v, dlb.w FROM dla JOIN dlb ON dlb.id = dla.id FOR UPDATE",
	] {
		let (code, msg) = query(&mut bob, denied).await.expect_err(denied);
		assert_eq!(code, 1142, "expected 1142 for `{denied}`: {msg}");
	}

	// The engine locks what the check assumes: while the locking read's transaction is open, a
	// write to the outer table waits out its lock timeout and one to the derived table's does not.
	run(&mut holder, "BEGIN").await;
	run(&mut holder, derived).await;
	run(&mut root, "SET SESSION innodb_lock_wait_timeout = 1").await;
	run(&mut root, "UPDATE dlb SET w = 21 WHERE id = 1").await;
	let (code, msg) =
		query(&mut root, "UPDATE dla SET v = 11 WHERE id = 1").await.expect_err("dla is locked");
	assert_eq!(code, 1205, "expected a lock wait timeout on dla: {msg}");
	run(&mut holder, "COMMIT").await;

	shutdown.cancel();
}
