//! End-to-end MySQL wire tests for Phase 4B:
//! - `SHOW CREATE TABLE` returning real, re-executable MySQL `CREATE TABLE` DDL (columns, types,
//!   `NOT NULL`, `DEFAULT`, `AUTO_INCREMENT`, `ON UPDATE CURRENT_TIMESTAMP`, `GENERATED ALWAYS AS`,
//!   `COMMENT`, `record_id_column` PK, `UNIQUE KEY`, `KEY`, `FULLTEXT KEY`, `FOREIGN KEY`,
//!   `CHECK`).
//! - `SHOW CREATE VIEW` (valid view, error 1347 on base table, error 1146 on missing object).
//! - `SHOW CREATE DATABASE [IF NOT EXISTS]` (existing database, error 1049 on missing database).
//! - Multi-model SurrealQL <-> MySQL interoperability over the same datastore bytes.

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
	let ds = Datastore::new("memory").await.expect("datastore");
	ds.run(QueryRequest::new(
		"DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER; \
		 DEFINE NAMESPACE test; DEFINE DATABASE test;",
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

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let greeting = read_packet(&mut stream).await;
	let ver_end = greeting[1..].iter().position(|&b| b == 0).expect("version NUL") + 1;
	let salt1_start = ver_end + 1 + 4;
	let mut nonce = Vec::with_capacity(20);
	nonce.extend_from_slice(&greeting[salt1_start..salt1_start + 8]);
	let salt2_start = salt1_start + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
	nonce.extend_from_slice(&greeting[salt2_start..salt2_start + 12]);
	let auth = compute_mysql_native_password_scramble("root", &nonce);

	let mut resp = Vec::new();
	let caps = CLIENT_PROTOCOL_41
		| CLIENT_SECURE_CONNECTION
		| CLIENT_PLUGIN_AUTH
		| CLIENT_CONNECT_WITH_DB
		| CLIENT_DEPRECATE_EOF;
	resp.extend_from_slice(&caps.to_le_bytes());
	resp.extend_from_slice(&0x0100_0000u32.to_le_bytes());
	resp.push(45);
	resp.extend_from_slice(&[0u8; 23]);
	resp.extend_from_slice(b"root\0");
	resp.push(auth.len() as u8);
	resp.extend_from_slice(&auth);
	resp.extend_from_slice(b"test/test\0");
	resp.extend_from_slice(b"mysql_native_password\0");
	write_packet(&mut stream, 1, &resp).await;
	let mut ok = read_packet(&mut stream).await;
	if ok[0] == 0xfe {
		write_packet(&mut stream, 3, b"root\0").await;
		ok = read_packet(&mut stream).await;
	}
	assert_eq!(ok[0], 0x00, "auth failed: {ok:?}");
	stream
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
			let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().expect("u64 lenenc"));
			*pos += 8;
			v
		}
		_ => 0,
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
	if first[0] == 0x00 {
		return Ok(Vec::new());
	}
	if first[0] == 0xff {
		let code = u16::from_le_bytes([first[1], first[2]]);
		let msg = String::from_utf8_lossy(&first[9..]).into_owned();
		return Err((code, msg));
	}
	let mut pos = 0;
	let ncols = read_lenenc_int(&first, &mut pos) as usize;
	for _ in 0..ncols {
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
		let mut row = Vec::with_capacity(ncols);
		let mut p = 0;
		for _ in 0..ncols {
			if pkt[p] == 0xfb {
				p += 1;
				row.push(None);
			} else {
				let len = read_lenenc_int(&pkt, &mut p) as usize;
				let s = String::from_utf8_lossy(&pkt[p..p + len]).into_owned();
				p += len;
				row.push(Some(s));
			}
		}
		rows.push(row);
	}
	Ok(rows)
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	query(stream, sql).await.unwrap_or_else(|(c, m)| panic!("MySQL failed ({c}): {m}\nSQL: {sql}"))
}

#[tokio::test]
async fn phase4b_show_create_table_view_and_database_round_trip() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	// Parent with non-`id` record_id_column PK.
	run(
		&mut stream,
		"CREATE TABLE dept (
			dept_code VARCHAR(16) PRIMARY KEY,
			title VARCHAR(100) NOT NULL COMMENT 'department title'
		) COMMENT='departments'",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE product (
			id INT AUTO_INCREMENT PRIMARY KEY,
			dept_code VARCHAR(16) NOT NULL,
			sku VARCHAR(32) NOT NULL UNIQUE,
			price DECIMAL(10,2) DEFAULT 0.00,
			double_price DECIMAL(10,2) GENERATED ALWAYS AS (price * 2) STORED,
			updated_at DATETIME(2) DEFAULT CURRENT_TIMESTAMP(2) ON UPDATE CURRENT_TIMESTAMP(2),
			description TEXT,
			INDEX idx_product_dept (dept_code),
			FULLTEXT INDEX ft_product_desc (description),
			CONSTRAINT fk_product_dept FOREIGN KEY (dept_code) REFERENCES dept(dept_code) ON DELETE CASCADE,
			CONSTRAINT chk_price_nonneg CHECK (price >= 0)
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE VIEW expensive_products AS SELECT id, sku, price FROM product WHERE price > 100",
	)
	.await;

	// 1. SHOW CREATE TABLE dept (record_id_column PK + comments).
	let dept_rows = run(&mut stream, "SHOW CREATE TABLE dept").await;
	assert_eq!(dept_rows.len(), 1);
	assert_eq!(dept_rows[0][0].as_deref(), Some("dept"));
	let dept_ddl = dept_rows[0][1].as_deref().expect("dept ddl");
	assert!(dept_ddl.starts_with("CREATE TABLE `dept` ("), "{dept_ddl}");
	assert!(dept_ddl.contains("`dept_code` varchar(16) NOT NULL"), "{dept_ddl}");
	assert!(dept_ddl.contains("COMMENT 'department title'"), "{dept_ddl}");
	assert!(dept_ddl.contains("PRIMARY KEY (`dept_code`)"), "{dept_ddl}");
	assert!(dept_ddl.contains("COMMENT='departments'"), "{dept_ddl}");

	// 2. SHOW CREATE TABLE product (full MySQL DDL round-trip!).
	let prod_rows = run(&mut stream, "SHOW CREATE TABLE product").await;
	assert_eq!(prod_rows.len(), 1);
	assert_eq!(prod_rows[0][0].as_deref(), Some("product"));
	let prod_ddl = prod_rows[0][1].as_deref().expect("product ddl");
	assert!(prod_ddl.starts_with("CREATE TABLE `product` ("), "{prod_ddl}");
	assert!(prod_ddl.contains("`id` int NOT NULL AUTO_INCREMENT"), "{prod_ddl}");
	assert!(prod_ddl.contains("ON UPDATE CURRENT_TIMESTAMP(2)"), "{prod_ddl}");
	assert!(prod_ddl.contains("GENERATED ALWAYS AS ("), "{prod_ddl}");
	assert!(prod_ddl.contains("PRIMARY KEY (`id`)"), "{prod_ddl}");
	assert!(prod_ddl.contains("UNIQUE KEY"), "{prod_ddl}");
	assert!(prod_ddl.contains("KEY `idx_product_dept` (`dept_code`)"), "{prod_ddl}");
	assert!(prod_ddl.contains("FULLTEXT KEY `ft_product_desc` (`description`)"), "{prod_ddl}");
	assert!(
		prod_ddl.contains(
			"FOREIGN KEY (`dept_code`) REFERENCES `dept` (`dept_code`) ON DELETE CASCADE"
		),
		"{prod_ddl}"
	);
	assert!(prod_ddl.contains("CONSTRAINT `chk_price_nonneg` CHECK"), "{prod_ddl}");

	// Round-trip: parse the emitted DDL with surrealdb_mysql and execute a renamed copy!
	let parsed = surrealdb_mysql::parse_statements(prod_ddl).unwrap_or_else(|e| {
		panic!("SHOW CREATE TABLE DDL did not re-parse:\n{prod_ddl}\nerr: {e}")
	});
	assert_eq!(parsed.len(), 1);
	let cloned_ddl = prod_ddl
		.replacen("CREATE TABLE `product`", "CREATE TABLE `product_copy`", 1)
		.replace("`fk_product_dept`", "`fk_product_copy_dept`")
		.replace("`chk_price_nonneg`", "`chk_copy_price_nonneg`")
		.replace("`product_sku_uniq`", "`product_copy_sku_uniq`");
	run(&mut stream, &cloned_ddl).await;

	// 3. SHOW CREATE VIEW works for views and returns 1347 for base tables.
	let view_rows = run(&mut stream, "SHOW CREATE VIEW expensive_products").await;
	assert_eq!(view_rows.len(), 1);
	assert_eq!(view_rows[0][0].as_deref(), Some("expensive_products"));
	let view_ddl = view_rows[0][1].as_deref().expect("view ddl");
	assert!(
		view_ddl.starts_with(
			"CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW \
			 `expensive_products` AS SELECT "
		),
		"{view_ddl}"
	);
	assert!(view_ddl.contains("price > 100"), "view DDL lost filter predicate: {view_ddl}");
	assert!(!view_ddl.contains("PERMISSIONS"), "view DDL leaked SurrealQL PERMISSIONS: {view_ddl}");
	assert_eq!(view_rows[0][2].as_deref(), Some("utf8mb4"));
	assert_eq!(view_rows[0][3].as_deref(), Some("utf8mb4_0900_ai_ci"));

	let (code, msg) = query(&mut stream, "SHOW CREATE VIEW product").await.unwrap_err();
	assert_eq!(code, 1347, "expected ER_WRONG_OBJECT (1347), got {code}: {msg}");

	let (code, msg) = query(&mut stream, "SHOW CREATE VIEW no_such_view").await.unwrap_err();
	assert_eq!(code, 1146, "expected ER_NO_SUCH_TABLE (1146), got {code}: {msg}");

	// 4. SHOW CREATE DATABASE [IF NOT EXISTS].
	let db_rows = run(&mut stream, "SHOW CREATE DATABASE `test`").await;
	assert_eq!(db_rows.len(), 1);
	assert_eq!(db_rows[0][0].as_deref(), Some("test"));
	let db_ddl = db_rows[0][1].as_deref().expect("db ddl");
	assert!(db_ddl.starts_with("CREATE DATABASE `test`"), "{db_ddl}");

	let db_if_rows = run(&mut stream, "SHOW CREATE DATABASE IF NOT EXISTS `test`").await;
	let db_if_ddl = db_if_rows[0][1].as_deref().expect("db if ddl");
	assert!(db_if_ddl.contains("IF NOT EXISTS"), "{db_if_ddl}");

	let (code, msg) = query(&mut stream, "SHOW CREATE DATABASE `missing_db`").await.unwrap_err();
	assert_eq!(code, 1049, "expected ER_BAD_DB_ERROR (1049), got {code}: {msg}");

	// 5. SHOW GRANTS [FOR user], MySQL information_schema extensions, performance_schema, and
	// COM_RESET_CONNECTION full session reset.
	let grants = run(&mut stream, "SHOW GRANTS").await;
	assert_eq!(grants.len(), 1);
	assert!(grants[0][0].as_deref().unwrap_or("").contains("GRANT ALL PRIVILEGES"), "{grants:?}");
	let grants_for = run(&mut stream, "SHOW GRANTS FOR 'app'@'localhost'").await;
	assert!(
		grants_for[0][0].as_deref().unwrap_or("").contains("'app'@'localhost'"),
		"{grants_for:?}"
	);

	assert!(run(&mut stream, "SELECT FILE_NAME FROM information_schema.FILES").await.is_empty());
	assert!(
		run(&mut stream, "SELECT PARTITION_NAME FROM information_schema.PARTITIONS")
			.await
			.is_empty()
	);
	assert!(
		run(&mut stream, "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS").await.is_empty()
	);
	let engines = run(&mut stream, "SELECT ENGINE, SUPPORT FROM information_schema.ENGINES").await;
	assert_eq!(engines, vec![vec![Some("InnoDB".to_owned()), Some("DEFAULT".to_owned())]]);
	let collations = run(
		&mut stream,
		"SELECT COLLATION_NAME FROM information_schema.COLLATIONS WHERE IS_DEFAULT = 'Yes' ORDER BY COLLATION_NAME",
	)
	.await;
	assert_eq!(
		collations,
		vec![vec![Some("binary".to_owned())], vec![Some("utf8mb4_0900_ai_ci".to_owned())]]
	);
	let charsets = run(
		&mut stream,
		"SELECT CHARACTER_SET_NAME FROM information_schema.CHARACTER_SETS ORDER BY CHARACTER_SET_NAME",
	)
	.await;
	assert_eq!(charsets, vec![vec![Some("binary".to_owned())], vec![Some("utf8mb4".to_owned())]]);

	let perf_vars = run(
		&mut stream,
		"SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'character_set_server'",
	)
	.await;
	assert_eq!(
		perf_vars,
		vec![vec![Some("character_set_server".to_owned()), Some("utf8mb4".to_owned())]]
	);
	let threads =
		run(&mut stream, "SELECT TYPE, PROCESSLIST_DB FROM performance_schema.threads").await;
	assert_eq!(threads, vec![vec![Some("FOREGROUND".to_owned()), Some("test".to_owned())]]);

	// COM_RESET_CONNECTION resets user vars, autocommit, sql_mode, and session named locks.
	run(&mut stream, "SET @x = 42, autocommit = 0, sql_mode = 'ANSI_QUOTES'").await;
	let acquired = run(&mut stream, "SELECT GET_LOCK('reset_lock', 0)").await;
	assert_eq!(acquired, vec![vec![Some("1".to_owned())]]);
	write_packet(&mut stream, 0, &[COM_RESET_CONNECTION]).await;
	let reset_ok = read_packet(&mut stream).await;
	assert_eq!(reset_ok[0], 0x00, "COM_RESET_CONNECTION failed: {reset_ok:?}");
	assert_eq!(run(&mut stream, "SELECT @x").await, vec![vec![None]]);
	assert_eq!(run(&mut stream, "SELECT @@autocommit").await, vec![vec![Some("1".to_owned())]]);
	assert_eq!(
		run(&mut stream, "SELECT IS_FREE_LOCK('reset_lock')").await,
		vec![vec![Some("1".to_owned())]]
	);
	let mode = run(&mut stream, "SELECT @@sql_mode").await;
	assert!(!mode[0][0].as_deref().unwrap_or("").contains("ANSI_QUOTES"), "{mode:?}");

	shutdown.cancel();
}

#[tokio::test]
async fn phase4b_multimodel_surrealql_mysql_interop() {
	let (addr, ds, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run(
		&mut stream,
		"CREATE TABLE team (
			slug VARCHAR(32) PRIMARY KEY,
			label VARCHAR(64) NOT NULL
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE task (
			id INT PRIMARY KEY,
			team_slug VARCHAR(32) NOT NULL,
			title VARCHAR(100) NOT NULL,
			CONSTRAINT fk_task_team FOREIGN KEY (team_slug) REFERENCES team(slug) ON DELETE CASCADE
		)",
	)
	.await;
	run(&mut stream, "INSERT INTO team (slug, label) VALUES ('core', 'Core Engine')").await;
	run(&mut stream, "INSERT INTO task (id, team_slug, title) VALUES (1, 'core', 'Ship SQL')")
		.await;

	// SurrealQL reads the exact record-id-column team record, follows the native record link from
	// task:1 to team:core, and writes task:2 directly.
	let session = Session::owner().with_ns("test").with_db("test");
	let results = ds
		.execute(
			"SELECT id, label FROM team:core; \
			 SELECT id, team_slug.label AS team_label, title FROM task:1; \
			 CREATE task:2 SET team_slug = team:core, title = 'Added via SurrealQL';",
			&session,
			None,
		)
		.await
		.expect("surql exec");
	let team_val = format!("{:?}", results[0].result.as_ref().expect("team"));
	assert!(team_val.contains("Core Engine"), "{team_val}");
	let link_val = format!("{:?}", results[1].result.as_ref().expect("link"));
	assert!(link_val.contains("Core Engine") && link_val.contains("Ship SQL"), "{link_val}");
	results[2].result.as_ref().expect("create task:2");

	// MySQL sees the SurrealQL-inserted row immediately with the resolved FK value.
	let rows = run(&mut stream, "SELECT id, team_slug, title FROM task ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".to_owned()), Some("core".to_owned()), Some("Ship SQL".to_owned())],
			vec![
				Some("2".to_owned()),
				Some("core".to_owned()),
				Some("Added via SurrealQL".to_owned()),
			],
		]
	);

	shutdown.cancel();
}

#[tokio::test]
async fn phase5a1_mysql_column_rename_and_change() {
	let (addr, _ds, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	// 1. Populated table with stored columns, indexes, CHECK, and ON UPDATE CURRENT_TIMESTAMP.
	run(
		&mut stream,
		"CREATE TABLE item (
			slug VARCHAR(32) PRIMARY KEY,
			qty INT NOT NULL DEFAULT 0,
			sku VARCHAR(32) NOT NULL UNIQUE,
			touched TIMESTAMP DEFAULT '2020-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP,
			CONSTRAINT chk_qty_pos CHECK (qty >= 0),
			KEY idx_qty (qty)
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE order_line (
			id INT PRIMARY KEY,
			item_slug VARCHAR(32) NOT NULL,
			CONSTRAINT fk_line_item FOREIGN KEY (item_slug) REFERENCES item(slug)
		)",
	)
	.await;
	run(
		&mut stream,
		"INSERT INTO item (slug, qty, sku, touched) VALUES \
		 ('a', 5, 'SKU-1', '2020-01-01 00:00:00'), \
		 ('b', 10, 'SKU-2', '2021-06-15 12:30:00')",
	)
	.await;
	run(&mut stream, "INSERT INTO order_line (id, item_slug) VALUES (1, 'a')").await;

	// RENAME COLUMN on stored column (with index + CHECK).
	run(&mut stream, "ALTER TABLE item RENAME COLUMN qty TO quantity").await;
	let rows = run(&mut stream, "SELECT slug, quantity FROM item ORDER BY slug").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("a".to_owned()), Some("5".to_owned())],
			vec![Some("b".to_owned()), Some("10".to_owned())],
		]
	);
	// Rewired CHECK still enforces quantity >= 0.
	assert!(
		query(&mut stream, "INSERT INTO item (slug, quantity, sku) VALUES ('bad', -1, 'SKU-BAD')")
			.await
			.is_err(),
		"rewired CHECK should reject negative quantity"
	);
	// Old column name is gone (error 1054).
	let (code, _) = query(&mut stream, "SELECT qty FROM item").await.expect_err("qty removed");
	assert_eq!(code, 1054);

	// CHANGE COLUMN renaming + changing type/attributes on UNIQUE column + ON UPDATE timestamp.
	run(
		&mut stream,
		"ALTER TABLE item CHANGE COLUMN sku product_code VARCHAR(64) NOT NULL COMMENT 'catalog code'",
	)
	.await;
	run(
		&mut stream,
		"ALTER TABLE item CHANGE COLUMN touched updated_at TIMESTAMP DEFAULT '2020-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP",
	)
	.await;
	let rows =
		run(&mut stream, "SELECT slug, product_code, updated_at FROM item ORDER BY slug").await;
	assert_eq!(rows[0][0].as_deref(), Some("a"));
	assert_eq!(rows[0][1].as_deref(), Some("SKU-1"));
	assert!(
		rows[0][2].as_deref().unwrap_or("").starts_with("2020-01-01"),
		"existing timestamp must not be clobbered by ON UPDATE during CHANGE: {:?}",
		rows[0][2]
	);
	assert!(
		rows[1][2].as_deref().unwrap_or("").starts_with("2021-06-15"),
		"existing timestamp must not be clobbered by ON UPDATE during CHANGE: {:?}",
		rows[1][2]
	);
	// UNIQUE constraint on product_code still enforced.
	assert!(
		query(
			&mut stream,
			"INSERT INTO item (slug, quantity, product_code) VALUES ('c', 1, 'SKU-1')"
		)
		.await
		.is_err(),
		"UNIQUE index on renamed column should reject duplicate"
	);

	// O(1) record_id_column PK rename: slug -> code -> id -> item_code.
	run(&mut stream, "ALTER TABLE item RENAME COLUMN slug TO code").await;
	let rows = run(&mut stream, "SELECT code, product_code FROM item ORDER BY code").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("a".to_owned()), Some("SKU-1".to_owned())],
			vec![Some("b".to_owned()), Some("SKU-2".to_owned())],
		]
	);
	run(&mut stream, "ALTER TABLE item RENAME COLUMN code TO id").await;
	let rows = run(&mut stream, "SELECT id FROM item ORDER BY id").await;
	assert_eq!(rows, vec![vec![Some("a".to_owned())], vec![Some("b".to_owned())]]);
	run(&mut stream, "ALTER TABLE item RENAME COLUMN id TO item_code").await;
	let rows = run(&mut stream, "SELECT item_code FROM item ORDER BY item_code").await;
	assert_eq!(rows, vec![vec![Some("a".to_owned())], vec![Some("b".to_owned())]]);

	// Incoming FK from order_line still validates against item(item_code).
	run(&mut stream, "INSERT INTO order_line (id, item_slug) VALUES (2, 'b')").await;
	assert!(
		query(&mut stream, "INSERT INTO order_line (id, item_slug) VALUES (3, 'missing')")
			.await
			.is_err(),
		"incoming FK should still reject missing parent"
	);

	// SHOW CREATE TABLE reflects renamed columns and comment.
	let show = run(&mut stream, "SHOW CREATE TABLE item").await;
	let ddl = show[0][1].as_deref().unwrap_or("");
	assert!(ddl.contains("`item_code`"), "missing item_code in DDL:\n{ddl}");
	assert!(ddl.contains("`quantity`"), "missing quantity in DDL:\n{ddl}");
	assert!(ddl.contains("`product_code`"), "missing product_code in DDL:\n{ddl}");
	assert!(ddl.contains("`updated_at`"), "missing updated_at in DDL:\n{ddl}");
	assert!(ddl.contains("catalog code"), "missing COMMENT in DDL:\n{ddl}");
	assert!(!ddl.contains("`qty`") && !ddl.contains("`sku`"), "stale column in DDL:\n{ddl}");

	// Multi-statement transaction: rename + create index in same BEGIN ... COMMIT (Phase 3.3b +
	// 5A.1).
	run(&mut stream, "BEGIN").await;
	run(&mut stream, "ALTER TABLE item RENAME COLUMN quantity TO stock").await;
	run(&mut stream, "CREATE INDEX idx_stock ON item (stock)").await;
	run(&mut stream, "COMMIT").await;
	let rows = run(&mut stream, "SELECT item_code, stock FROM item WHERE stock >= 10").await;
	assert_eq!(rows, vec![vec![Some("b".to_owned()), Some("10".to_owned())]]);

	// Error cases: missing column (1054), duplicate target column (1060).
	let (code, _) = query(&mut stream, "ALTER TABLE item RENAME COLUMN nope TO x")
		.await
		.expect_err("missing column");
	assert_eq!(code, 1054);
	let (code, _) = query(&mut stream, "ALTER TABLE item RENAME COLUMN stock TO product_code")
		.await
		.expect_err("duplicate column");
	assert_eq!(code, 1060);

	shutdown.cancel();
}

#[tokio::test]
async fn phase4b_mysql_persisted_column_order_and_positional_insert() {
	let (addr, ds, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	run(
		&mut stream,
		"CREATE TABLE m_ord (z_title VARCHAR(64), id INT PRIMARY KEY, a_qty INT NOT NULL)",
	)
	.await;

	let show_cols = run(&mut stream, "SHOW COLUMNS FROM m_ord").await;
	let names: Vec<Option<&str>> = show_cols.iter().map(|r| r[0].as_deref()).collect();
	assert_eq!(names, vec![Some("z_title"), Some("id"), Some("a_qty")]);

	let info_cols = run(
		&mut stream,
		"SELECT COLUMN_NAME FROM information_schema.COLUMNS \
		 WHERE TABLE_NAME = 'm_ord' ORDER BY ORDINAL_POSITION",
	)
	.await;
	assert_eq!(
		info_cols,
		vec![
			vec![Some("z_title".to_owned())],
			vec![Some("id".to_owned())],
			vec![Some("a_qty".to_owned())],
		]
	);

	// SHOW CREATE TABLE emits columns in declared order.
	let create_rows = run(&mut stream, "SHOW CREATE TABLE m_ord").await;
	let ddl = create_rows[0][1].as_deref().expect("ddl");
	let pos_z = ddl.find("`z_title`").expect("z_title");
	let pos_id = ddl.find("`id`").expect("id");
	let pos_a = ddl.find("`a_qty`").expect("a_qty");
	assert!(pos_z < pos_id && pos_id < pos_a, "unexpected column order in DDL:\n{ddl}");

	// Column-less INSERT across separate requests uses persisted declaration order.
	run(&mut stream, "INSERT INTO m_ord VALUES ('alpha', 1, 5), ('beta', 2, 9)").await;
	let star = run(&mut stream, "SELECT * FROM m_ord ORDER BY id").await;
	assert_eq!(
		star,
		vec![
			vec![Some("alpha".to_owned()), Some("1".to_owned()), Some("5".to_owned())],
			vec![Some("beta".to_owned()), Some("2".to_owned()), Some("9".to_owned())],
		]
	);

	// ALTER TABLE ADD / RENAME / DROP maintains persisted declaration order.
	run(&mut stream, "ALTER TABLE m_ord ADD COLUMN m_tag VARCHAR(16)").await;
	run(&mut stream, "ALTER TABLE m_ord RENAME COLUMN z_title TO z_name").await;
	run(&mut stream, "ALTER TABLE m_ord DROP COLUMN a_qty").await;
	let altered = run(&mut stream, "SHOW COLUMNS FROM m_ord").await;
	let altered_names: Vec<Option<&str>> = altered.iter().map(|r| r[0].as_deref()).collect();
	assert_eq!(altered_names, vec![Some("z_name"), Some("id"), Some("m_tag")]);

	run(&mut stream, "INSERT INTO m_ord VALUES ('gamma', 3, 'ok')").await;
	let gamma = run(&mut stream, "SELECT z_name, id, m_tag FROM m_ord WHERE id = 3").await;
	assert_eq!(
		gamma,
		vec![vec![Some("gamma".to_owned()), Some("3".to_owned()), Some("ok".to_owned())]]
	);

	// CREATE TABLE ... LIKE inherits declared column order.
	run(&mut stream, "CREATE TABLE m_clone LIKE m_ord").await;
	let clone_cols = run(&mut stream, "SHOW COLUMNS FROM m_clone").await;
	let clone_names: Vec<Option<&str>> = clone_cols.iter().map(|r| r[0].as_deref()).collect();
	assert_eq!(clone_names, vec![Some("z_name"), Some("id"), Some("m_tag")]);

	// DROP TABLE removes the persisted column-order metadata row.
	run(&mut stream, "DROP TABLE m_ord").await;
	let session = Session::owner().with_ns("test").with_db("test");
	let leftover = ds
		.execute(
			"SELECT VALUE <string>id FROM __sql_metadata WHERE kind = 'column-order' AND table = 'm_ord'",
			&session,
			None,
		)
		.await
		.expect("metadata check");
	let ids = leftover.into_iter().next().expect("response").result.expect("result");
	assert_eq!(ids, surrealdb_types::Value::Array(Default::default()));

	shutdown.cancel();
}
