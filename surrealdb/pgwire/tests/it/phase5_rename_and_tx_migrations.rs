//! End-to-end PostgreSQL wire tests for Phase 3.3b (transactional index builds after writes and
//! field migrations) and Phase 5A.1 (`ALTER TABLE ... RENAME COLUMN`, including O(1) record-ID
//! PK renames, stored column renames with indexes/FKs/CHECK constraints, and multi-step Prisma /
//! Umami-style transactional migrations).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bytes::{BufMut, BytesMut};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

async fn start() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let owner = Session::owner().with_ns("test").with_db("test");
	ds.execute(
		"DEFINE NAMESPACE test; DEFINE DATABASE test; DEFINE USER root ON ROOT PASSWORD 'root' ROLES OWNER",
		&owner,
		None,
	)
	.await
	.expect("setup")
	.into_iter()
	.for_each(|r| {
		r.result.expect("setup result");
	});
	let ready = Arc::new(AtomicBool::new(true));
	let shutdown = CancellationToken::new();
	let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("address");
	let addr =
		surrealdb_pgwire::start(bind_addr, Arc::clone(&ds), ready, shutdown.clone(), None, None)
			.await
			.expect("pgwire server");
	(addr, ds, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let mut hdr = [0u8; 5];
	stream.read_exact(&mut hdr).await.expect("read header");
	let kind = hdr[0];
	let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
	let mut payload = vec![0u8; len - 4];
	if !payload.is_empty() {
		stream.read_exact(&mut payload).await.expect("read payload");
	}
	(kind, payload)
}

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
	let mut body = BytesMut::new();
	body.put_i32(196_608);
	for (k, v) in [("user", "root"), ("database", "test/test")] {
		body.put_slice(k.as_bytes());
		body.put_u8(0);
		body.put_slice(v.as_bytes());
		body.put_u8(0);
	}
	body.put_u8(0);
	let mut pkt = BytesMut::new();
	pkt.put_i32((body.len() + 4) as i32);
	pkt.put_slice(&body);
	stream.write_all(&pkt).await.expect("send startup");

	loop {
		let (kind, payload) = read_message(&mut stream).await;
		match kind {
			b'R' => {
				let auth = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
				if auth == 3 {
					let mut pw = BytesMut::new();
					pw.put_u8(b'p');
					pw.put_i32(9);
					pw.put_slice(b"root\0");
					stream.write_all(&pw).await.expect("send password");
				}
			}
			b'Z' => break,
			b'E' => panic!("auth error: {}", error_code_and_message(&payload).1),
			_ => {}
		}
	}
	stream
}

fn parse_data_row(payload: &[u8]) -> Vec<Option<String>> {
	let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
	let mut pos = 2;
	let mut out = Vec::with_capacity(count);
	for _ in 0..count {
		let len = i32::from_be_bytes([
			payload[pos],
			payload[pos + 1],
			payload[pos + 2],
			payload[pos + 3],
		]);
		pos += 4;
		if len < 0 {
			out.push(None);
		} else {
			let len = len as usize;
			let s = String::from_utf8_lossy(&payload[pos..pos + len]).into_owned();
			pos += len;
			out.push(Some(s));
		}
	}
	out
}

fn error_code_and_message(payload: &[u8]) -> (String, String) {
	let mut pos = 0;
	let mut code = String::new();
	let mut msg = String::new();
	while pos < payload.len() && payload[pos] != 0 {
		let field = payload[pos];
		pos += 1;
		let end = payload[pos..].iter().position(|&b| b == 0).unwrap_or(payload.len() - pos);
		let val = String::from_utf8_lossy(&payload[pos..pos + end]).into_owned();
		pos += end + 1;
		match field {
			b'C' => code = val,
			b'M' => msg = val,
			_ => {}
		}
	}
	(code, msg)
}

async fn query(
	stream: &mut TcpStream,
	sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
	let mut msg = BytesMut::new();
	msg.put_u8(b'Q');
	msg.put_i32((sql.len() + 5) as i32);
	msg.put_slice(sql.as_bytes());
	msg.put_u8(0);
	stream.write_all(&msg).await.expect("send Q");
	let mut rows = Vec::new();
	let mut err = None;
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b'D' => rows.push(parse_data_row(&payload)),
			b'E' => err = Some(error_code_and_message(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	match err {
		Some(e) => Err(e),
		None => Ok(rows),
	}
}

async fn run(stream: &mut TcpStream, sql: &str) -> Vec<Vec<Option<String>>> {
	query(stream, sql).await.unwrap_or_else(|(c, m)| panic!("SQL failed ({c}):\n{sql}\nerror: {m}"))
}

#[tokio::test]
async fn phase3_3b_transactional_migrate_and_write_plus_index_build() {
	let (addr, _ds, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run(&mut stream, "CREATE TABLE events (id INT PRIMARY KEY, title TEXT NOT NULL)").await;
	run(&mut stream, "INSERT INTO events (id, title) VALUES (1, 'launch'), (2, 'upgrade')").await;

	// 1. Field migration (ADD COLUMN NOT NULL DEFAULT) + CREATE INDEX in the SAME transaction on a
	// populated table must succeed and bring the index online at COMMIT.
	run(&mut stream, "BEGIN").await;
	run(&mut stream, "ALTER TABLE events ADD COLUMN category TEXT NOT NULL DEFAULT 'general'")
		.await;
	run(&mut stream, "CREATE INDEX events_category_idx ON events (category)").await;
	run(&mut stream, "COMMIT").await;

	let rows = run(
		&mut stream,
		"SELECT id, title, category FROM events WHERE category = 'general' ORDER BY id",
	)
	.await;
	assert_eq!(
		rows,
		vec![
			vec![Some("1".to_owned()), Some("launch".to_owned()), Some("general".to_owned())],
			vec![Some("2".to_owned()), Some("upgrade".to_owned()), Some("general".to_owned())],
		]
	);
	let plan = run(&mut stream, "EXPLAIN SELECT id FROM events WHERE category = 'general'")
		.await
		.into_iter()
		.filter_map(|r| r.into_iter().next().flatten())
		.collect::<Vec<_>>()
		.join("\n");
	assert!(
		plan.contains("IndexScan"),
		"expected IndexScan after transactional migrate+index:\n{plan}"
	);

	// 2. Data write (UPDATE) + CREATE INDEX in the SAME transaction on a populated table must
	// succeed and index the newly updated values.
	run(&mut stream, "BEGIN").await;
	run(&mut stream, "UPDATE events SET title = 'v2-launch' WHERE id = 1").await;
	run(&mut stream, "CREATE INDEX events_title_idx ON events (title)").await;
	run(&mut stream, "COMMIT").await;

	let updated = run(&mut stream, "SELECT id, title FROM events WHERE title = 'v2-launch'").await;
	assert_eq!(updated, vec![vec![Some("1".to_owned()), Some("v2-launch".to_owned())]]);

	// 3. Inline UNIQUE enforcement on a newly created table inside BEGIN ... COMMIT must still
	// reject duplicate keys immediately on INSERT (before COMMIT).
	run(&mut stream, "BEGIN").await;
	run(&mut stream, "CREATE TABLE uniq_check (id INT PRIMARY KEY, email TEXT UNIQUE)").await;
	run(&mut stream, "INSERT INTO uniq_check (id, email) VALUES (1, 'a@example.com')").await;
	let dup = query(&mut stream, "INSERT INTO uniq_check (id, email) VALUES (2, 'a@example.com')")
		.await
		.expect_err("duplicate unique key must fail immediately");
	assert_eq!(dup.0, "23505", "expected unique_violation 23505, got {dup:?}");
	run(&mut stream, "ROLLBACK").await;

	shutdown.cancel();
}

#[tokio::test]
async fn phase5a1_pgsql_column_rename_stored_pk_constraints_and_prisma_migration() {
	let (addr, _ds, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Setup parent + child tables with non-`id` record_id_column PK, FK, secondary/unique indexes,
	// CHECK constraint, NOT NULL, DEFAULT, and COMMENT.
	run(
		&mut stream,
		"CREATE TABLE website (
			website_id INT PRIMARY KEY,
			domain TEXT NOT NULL UNIQUE
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE website_event (
			event_id SERIAL PRIMARY KEY,
			site_ref INT NOT NULL REFERENCES website(website_id) ON DELETE CASCADE,
			url TEXT NOT NULL DEFAULT '/',
			score INT NOT NULL CONSTRAINT score_positive CHECK (score > 0),
			code TEXT UNIQUE
		)",
	)
	.await;
	run(&mut stream, "CREATE INDEX website_event_url_idx ON website_event (url)").await;
	run(&mut stream, "COMMENT ON COLUMN website_event.url IS 'request url'").await;

	run(&mut stream, "INSERT INTO website (website_id, domain) VALUES (10, 'example.com')").await;
	run(
		&mut stream,
		"INSERT INTO website_event (site_ref, url, score, code) VALUES
			(10, '/home', 5, 'c1'),
			(10, '/pricing', 12, 'c2')",
	)
	.await;

	// 1. O(1) metadata-only rename of record_id_column PKs: `website_id` -> `site_id`, and
	//    `event_id` -> `id` -> `ev_id`.
	run(&mut stream, "ALTER TABLE website RENAME COLUMN website_id TO site_id").await;
	let sites = run(&mut stream, "SELECT site_id, domain FROM website WHERE site_id = 10").await;
	assert_eq!(sites, vec![vec![Some("10".to_owned()), Some("example.com".to_owned())]]);
	let pk_plan = run(&mut stream, "EXPLAIN SELECT domain FROM website WHERE site_id = 10")
		.await
		.into_iter()
		.filter_map(|r| r.into_iter().next().flatten())
		.collect::<Vec<_>>()
		.join("\n");
	assert!(pk_plan.contains("RecordIdScan"), "expected RecordIdScan on renamed PK:\n{pk_plan}");

	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN event_id TO id").await;
	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN id TO ev_id").await;
	let evs = run(&mut stream, "SELECT ev_id, url FROM website_event ORDER BY ev_id").await;
	assert_eq!(
		evs,
		vec![
			vec![Some("1".to_owned()), Some("/home".to_owned())],
			vec![Some("2".to_owned()), Some("/pricing".to_owned())],
		]
	);

	// 2. Rename stored columns carrying:
	//    - secondary index + DEFAULT + NOT NULL + COMMENT (`url` -> `url_path`)
	//    - CHECK constraint (`score` -> `weight`)
	//    - UNIQUE index (`code` -> `event_code`)
	//    - Record-link FK (`site_ref` -> `website_id`)
	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN url TO url_path").await;
	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN score TO weight").await;
	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN code TO event_code").await;
	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN site_ref TO website_id").await;

	// Old column names must no longer exist (42703).
	let old_err = query(&mut stream, "SELECT url FROM website_event")
		.await
		.expect_err("old column must not exist");
	assert_eq!(old_err.0, "42703", "expected undefined_column 42703, got {old_err:?}");

	// Preserved rows and secondary index lookup on `url_path`.
	let by_url = run(
		&mut stream,
		"SELECT ev_id, website_id, url_path, weight, event_code FROM website_event WHERE url_path = '/pricing'",
	)
	.await;
	assert_eq!(
		by_url,
		vec![vec![
			Some("2".to_owned()),
			Some("10".to_owned()),
			Some("/pricing".to_owned()),
			Some("12".to_owned()),
			Some("c2".to_owned()),
		]]
	);
	let url_plan =
		run(&mut stream, "EXPLAIN SELECT ev_id FROM website_event WHERE url_path = '/home'")
			.await
			.into_iter()
			.filter_map(|r| r.into_iter().next().flatten())
			.collect::<Vec<_>>()
			.join("\n");
	assert!(
		url_plan.contains("IndexScan"),
		"expected preserved IndexScan on url_path:\n{url_plan}"
	);

	// Rewired CHECK constraint rejects weight <= 0 with 23514.
	let chk_err = query(
		&mut stream,
		"INSERT INTO website_event (website_id, weight, event_code) VALUES (10, -5, 'c3')",
	)
	.await
	.expect_err("rewired CHECK constraint must reject negative weight");
	assert_eq!(chk_err.0, "23514", "expected check_violation 23514, got {chk_err:?}");

	// Rewired UNIQUE index rejects duplicate event_code with 23505.
	let uniq_err = query(
		&mut stream,
		"INSERT INTO website_event (website_id, weight, event_code) VALUES (10, 3, 'c1')",
	)
	.await
	.expect_err("rewired UNIQUE index must reject duplicate");
	assert_eq!(uniq_err.0, "23505", "expected unique_violation 23505, got {uniq_err:?}");

	// Rewired record-link FK rejects nonexistent parent with 23503 and preserves DEFAULT + SERIAL.
	let fk_err = query(
		&mut stream,
		"INSERT INTO website_event (website_id, weight, event_code) VALUES (999, 3, 'c4')",
	)
	.await
	.expect_err("rewired FK must reject missing parent");
	assert_eq!(fk_err.0, "23503", "expected foreign_key_violation 23503, got {fk_err:?}");

	run(
		&mut stream,
		"INSERT INTO website_event (website_id, weight, event_code) VALUES (10, 7, 'c3')",
	)
	.await;
	let inserted = run(
		&mut stream,
		"SELECT ev_id, url_path, weight FROM website_event WHERE event_code = 'c3'",
	)
	.await;
	// Three rejected INSERTs above each advanced the SERIAL sequence (3, 4, 5), matching Postgres.
	assert_eq!(
		inserted,
		vec![vec![Some("6".to_owned()), Some("/".to_owned()), Some("7".to_owned())]]
	);

	// 3. Prisma / Umami-style multi-step migration inside ONE transaction: RENAME COLUMN + ALTER
	//    COLUMN TYPE + CREATE INDEX in one BEGIN ... COMMIT block!
	run(&mut stream, "BEGIN").await;
	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN url_path TO path_slug").await;
	run(&mut stream, "ALTER TABLE website_event ALTER COLUMN path_slug TYPE VARCHAR(500)").await;
	run(&mut stream, "CREATE INDEX website_event_path_slug_idx ON website_event (path_slug)").await;
	run(&mut stream, "COMMIT").await;

	let after_mig =
		run(&mut stream, "SELECT ev_id, path_slug FROM website_event WHERE path_slug = '/home'")
			.await;
	assert_eq!(after_mig, vec![vec![Some("1".to_owned()), Some("/home".to_owned())]]);

	// 4. Error cases: missing column (42703), duplicate target (42701), same-name no-op.
	let missing = query(&mut stream, "ALTER TABLE website_event RENAME COLUMN nope TO x")
		.await
		.expect_err("missing column");
	assert_eq!(missing.0, "42703", "expected 42703, got {missing:?}");

	let dup_target =
		query(&mut stream, "ALTER TABLE website_event RENAME COLUMN weight TO path_slug")
			.await
			.expect_err("duplicate target column");
	assert_eq!(dup_target.0, "42701", "expected 42701, got {dup_target:?}");

	run(&mut stream, "ALTER TABLE website_event RENAME COLUMN weight TO weight").await;

	// 5. Verify ON DELETE CASCADE backlinks were rebuilt on the renamed FK column (`website_id`).
	run(&mut stream, "DELETE FROM website WHERE site_id = 10").await;
	let remaining = run(&mut stream, "SELECT ev_id FROM website_event").await;
	assert!(
		remaining.is_empty(),
		"ON DELETE CASCADE must cascade after FK column rename: {remaining:?}"
	);

	shutdown.cancel();
}
