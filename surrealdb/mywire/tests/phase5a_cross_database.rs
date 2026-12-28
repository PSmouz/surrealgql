//! End-to-end MySQL 8.4 wire tests for Phase 5A.4 (Single Statement Across Databases):
//! - Cross-database `SELECT` joins across 2 and 3 databases, same-name tables in different
//!   databases, `db.table.*` wildcards, CTEs, subqueries, `UNION`, and `DATABASE()` preservation.
//! - Cross-database writes: `INSERT INTO db2.dst SELECT ... FROM db1.src`, `UPDATE`/`DELETE` with
//!   cross-DB subqueries, and `CREATE TABLE db2.snap AS SELECT ... FROM db1.src`.
//! - Transactional atomicity across databases inside `BEGIN ... ROLLBACK` and `BEGIN ... COMMIT`.
//! - Strict `SECURITY_GUIDE.md` database-scoped authorization with zero existence oracle leakage.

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

async fn start_server() -> (SocketAddr, CancellationToken) {
	let ds =
		Datastore::builder().with_auth(true).build_with_path("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; \
		 USE NS test; \
		 DEFINE DATABASE app; \
		 DEFINE DATABASE sales; \
		 DEFINE DATABASE analytics; \
		 USE DB app; \
		 DEFINE USER app_only ON DATABASE PASSWORD 'secret' ROLES OWNER;",
		&Session::owner(),
	))
	.await
	.expect("setup");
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

async fn connect_as(addr: SocketAddr, user: &str, pass: &str, db: &str) -> TcpStream {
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
	response.extend_from_slice(&compute_mysql_native_password_scramble(pass, &salt));
	response.extend_from_slice(db.as_bytes());
	response.push(0);
	response.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &response).await;

	let mut reply = read_packet(&mut stream).await;
	if reply[0] == 0xfe {
		let mut p = pass.as_bytes().to_vec();
		p.push(0);
		write_packet(&mut stream, 3, &p).await;
		reply = read_packet(&mut stream).await;
	}
	assert_eq!(reply[0], 0x00, "login failed: {}", String::from_utf8_lossy(&reply));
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
			let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().expect("u64")) as usize;
			*pos += 8;
			v
		}
		_ => unreachable!(),
	}
}

async fn run_raw(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (u16, String)> {
	let mut payload = Vec::with_capacity(1 + sql.len());
	payload.push(COM_QUERY);
	payload.extend_from_slice(sql.as_bytes());
	write_packet(stream, 0, &payload).await;

	let first = read_packet(stream).await;
	if first[0] == 0x00 {
		return Ok(Vec::new());
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		return Err((code, msg));
	}
	let mut pos = 0;
	let col_count = read_lenenc(&first, &mut pos);
	for _ in 0..col_count {
		let _ = read_packet(stream).await;
	}
	let mut rows = Vec::new();
	loop {
		let pkt = read_packet(stream).await;
		if pkt[0] == 0xfe && pkt.len() < 9 {
			break;
		}
		if pkt[0] == 0xff {
			let code = u16::from_le_bytes([pkt[1], pkt[2]]);
			let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
			return Err((code, msg));
		}
		let mut p = 0;
		let mut row = Vec::with_capacity(col_count);
		for _ in 0..col_count {
			if pkt[p] == 0xfb {
				p += 1;
				row.push(None);
			} else {
				let len = read_lenenc(&pkt, &mut p);
				row.push(Some(String::from_utf8_lossy(&pkt[p..p + len]).into_owned()));
				p += len;
			}
		}
		rows.push(row);
	}
	Ok(rows)
}

async fn run_ok(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	run_raw(stream, sql).await.unwrap_or_else(|(c, m)| panic!("`{sql}` failed ({c}): {m}"))
}

#[tokio::test]
async fn mysql_cross_db_joins_subqueries_ctes_and_writes() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect_as(addr, "root", "root", "test/app").await;

	run_ok(&mut stream, "CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64))").await;
	run_ok(&mut stream, "CREATE TABLE items (id INT PRIMARY KEY, label VARCHAR(64))").await;
	run_ok(&mut stream, "CREATE TABLE sales.orders (id INT PRIMARY KEY, cust_id INT, total INT)")
		.await;
	run_ok(&mut stream, "CREATE TABLE sales.items (id INT PRIMARY KEY, price INT)").await;
	run_ok(
		&mut stream,
		"CREATE TABLE analytics.scores (id INT PRIMARY KEY, cust_id INT, tier VARCHAR(16))",
	)
	.await;
	run_ok(
		&mut stream,
		"CREATE TABLE analytics.archive (id INT PRIMARY KEY, cust_name VARCHAR(64), total INT)",
	)
	.await;

	run_ok(
		&mut stream,
		"INSERT INTO customers (id, name) VALUES (1, 'Ada'), (2, 'Grace'), (3, 'Linus')",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO items (id, label) VALUES (1, 'Keyboard'), (2, 'Monitor')")
		.await;
	run_ok(
		&mut stream,
		"INSERT INTO sales.orders (id, cust_id, total) VALUES (10, 1, 500), (11, 2, 1200)",
	)
	.await;
	run_ok(&mut stream, "INSERT INTO sales.items (id, price) VALUES (1, 150), (2, 400)").await;
	run_ok(
		&mut stream,
		"INSERT INTO analytics.scores (id, cust_id, tier) VALUES (100, 1, 'gold'), (101, 2, 'platinum')",
	)
	.await;

	// 1. 3-database INNER JOIN + DATABASE() preservation.
	let three_way = run_ok(
		&mut stream,
		"SELECT DATABASE(), c.name, o.total, s.tier \
		 FROM customers c \
		 JOIN sales.orders o ON o.cust_id = c.id \
		 JOIN analytics.scores s ON s.cust_id = c.id \
		 ORDER BY c.id",
	)
	.await;
	assert_eq!(
		three_way,
		vec![
			vec![Some("app".into()), Some("Ada".into()), Some("500".into()), Some("gold".into())],
			vec![
				Some("app".into()),
				Some("Grace".into()),
				Some("1200".into()),
				Some("platinum".into())
			],
		]
	);

	// 2. LEFT JOIN across DBs preserves unmatched rows with NULLs.
	let left = run_ok(
		&mut stream,
		"SELECT c.name, o.total \
		 FROM customers c \
		 LEFT JOIN sales.orders o ON o.cust_id = c.id \
		 ORDER BY c.id",
	)
	.await;
	assert_eq!(
		left,
		vec![
			vec![Some("Ada".into()), Some("500".into())],
			vec![Some("Grace".into()), Some("1200".into())],
			vec![Some("Linus".into()), None],
		]
	);

	// 3. Same table name (`items`) in two different DBs with different columns & `db.table.*`.
	let same_name = run_ok(
		&mut stream,
		"SELECT app.items.label, sales.items.price \
		 FROM app.items JOIN sales.items ON app.items.id = sales.items.id \
		 ORDER BY app.items.id",
	)
	.await;
	assert_eq!(
		same_name,
		vec![
			vec![Some("Keyboard".into()), Some("150".into())],
			vec![Some("Monitor".into()), Some("400".into())],
		]
	);

	// 4. Cross-DB CTE + UNION.
	let cte_union = run_ok(
		&mut stream,
		"WITH big_orders AS (SELECT cust_id FROM sales.orders WHERE total >= 1000) \
		 SELECT name FROM customers WHERE id IN (SELECT cust_id FROM big_orders) \
		 UNION ALL \
		 SELECT tier FROM analytics.scores WHERE cust_id = 1",
	)
	.await;
	assert_eq!(cte_union, vec![vec![Some("Grace".into())], vec![Some("gold".into())]]);

	// 5. Cross-DB INSERT ... SELECT from two DBs into a third DB.
	run_ok(
		&mut stream,
		"INSERT INTO analytics.archive (id, cust_name, total) \
		 SELECT o.id, c.name, o.total \
		 FROM sales.orders o JOIN customers c ON o.cust_id = c.id",
	)
	.await;
	let archived =
		run_ok(&mut stream, "SELECT id, cust_name, total FROM analytics.archive ORDER BY id").await;
	assert_eq!(
		archived,
		vec![
			vec![Some("10".into()), Some("Ada".into()), Some("500".into())],
			vec![Some("11".into()), Some("Grace".into()), Some("1200".into())],
		]
	);

	// 6. Cross-DB UPDATE & DELETE using subqueries referencing another DB.
	run_ok(
		&mut stream,
		"UPDATE sales.orders SET total = total + 50 \
		 WHERE cust_id IN (SELECT cust_id FROM analytics.scores WHERE tier = 'gold')",
	)
	.await;
	let updated_total = run_ok(&mut stream, "SELECT total FROM sales.orders WHERE id = 10").await;
	assert_eq!(updated_total, vec![vec![Some("550".into())]]);

	run_ok(
		&mut stream,
		"DELETE FROM analytics.archive \
		 WHERE id IN (SELECT id FROM sales.orders WHERE total < 600)",
	)
	.await;
	let remaining_archive = run_ok(&mut stream, "SELECT id FROM analytics.archive").await;
	assert_eq!(remaining_archive, vec![vec![Some("11".into())]]);

	// 7. Cross-DB CREATE TABLE ... AS SELECT.
	run_ok(
		&mut stream,
		"CREATE TABLE analytics.order_snapshot AS \
		 SELECT c.name, o.total FROM customers c JOIN sales.orders o ON c.id = o.cust_id ORDER BY c.id",
	)
	.await;
	let snap =
		run_ok(&mut stream, "SELECT name, total FROM analytics.order_snapshot ORDER BY total")
			.await;
	assert_eq!(
		snap,
		vec![
			vec![Some("Ada".into()), Some("550".into())],
			vec![Some("Grace".into()), Some("1200".into())],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn mysql_cross_db_transactions_and_security_isolation() {
	let (addr, shutdown) = start_server().await;
	let mut root = connect_as(addr, "root", "root", "test/app").await;

	run_ok(&mut root, "CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64))").await;
	run_ok(&mut root, "CREATE TABLE sales.orders (id INT PRIMARY KEY, cust_id INT, total INT)")
		.await;
	run_ok(&mut root, "INSERT INTO customers (id, name) VALUES (1, 'Ada')").await;
	run_ok(&mut root, "INSERT INTO sales.orders (id, cust_id, total) VALUES (10, 1, 100)").await;

	// 1. Transactional visibility & rollback across databases.
	run_ok(&mut root, "BEGIN").await;
	run_ok(&mut root, "INSERT INTO sales.orders (id, cust_id, total) VALUES (11, 1, 250)").await;
	let in_tx = run_ok(
		&mut root,
		"SELECT c.name, o.total FROM customers c JOIN sales.orders o ON o.cust_id = c.id ORDER BY o.id",
	)
	.await;
	assert_eq!(
		in_tx,
		vec![
			vec![Some("Ada".into()), Some("100".into())],
			vec![Some("Ada".into()), Some("250".into())],
		]
	);
	run_ok(&mut root, "ROLLBACK").await;
	let after_rb = run_ok(&mut root, "SELECT id FROM sales.orders ORDER BY id").await;
	assert_eq!(after_rb, vec![vec![Some("10".into())]]);

	// 2. Transactional commit across databases.
	run_ok(&mut root, "BEGIN").await;
	run_ok(&mut root, "INSERT INTO customers (id, name) VALUES (2, 'Grace')").await;
	run_ok(
		&mut root,
		"INSERT INTO sales.orders (id, cust_id, total) SELECT id + 20, id, 900 FROM customers WHERE id = 2",
	)
	.await;
	run_ok(&mut root, "COMMIT").await;
	let after_commit = run_ok(
		&mut root,
		"SELECT c.name, o.total FROM customers c JOIN sales.orders o ON o.cust_id = c.id ORDER BY o.id",
	)
	.await;
	assert_eq!(
		after_commit,
		vec![
			vec![Some("Ada".into()), Some("100".into())],
			vec![Some("Grace".into()), Some("900".into())],
		]
	);

	// 3. SECURITY: database-scoped user on `app` cannot read or write `sales` and cannot probe
	//    whether `nonexistent_db` exists.
	let mut app_user = connect_as(addr, "app_only", "secret", "test/app").await;
	let own = run_ok(&mut app_user, "SELECT name FROM customers ORDER BY id").await;
	assert_eq!(own, vec![vec![Some("Ada".into())], vec![Some("Grace".into())]]);

	let denied_existing = run_raw(
		&mut app_user,
		"SELECT c.name, o.total FROM customers c JOIN sales.orders o ON o.cust_id = c.id",
	)
	.await;
	let denied_missing = run_raw(
		&mut app_user,
		"SELECT c.name, o.total FROM customers c JOIN nonexistent_db.orders o ON o.cust_id = c.id",
	)
	.await;
	assert!(denied_existing.is_err(), "database-scoped user must be refused foreign DB");
	assert!(denied_missing.is_err(), "database-scoped user must be refused unknown foreign DB");
	// Both must be access denials (same error class, no Unknown database existence leak).
	assert_eq!(
		denied_existing.as_ref().err().map(|(c, _)| *c),
		denied_missing.as_ref().err().map(|(c, _)| *c),
		"existing={denied_existing:?}, missing={denied_missing:?}"
	);
	let denied_write = run_raw(
		&mut app_user,
		"INSERT INTO sales.orders (id, cust_id, total) SELECT 99, id, 1 FROM customers WHERE id = 1",
	)
	.await;
	assert!(denied_write.is_err(), "database-scoped user must be refused cross-DB write");

	shutdown.cancel();
}
