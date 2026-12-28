//! End-to-end PostgreSQL wire tests for Phase 4B:
//! - Missing PG catalog views (`pg_depend`, `pg_sequence`, `pg_tablespace`, `pg_stat_activity`,
//!   `pg_trigger`, `pg_prepared_statements`, `pg_auth_members`, `pg_cast`, `pg_operator`,
//!   `information_schema.key_column_usage`, `information_schema.referential_constraints`,
//!   `information_schema.check_constraints`) and functions (`to_regclass`, `pg_size_pretty`).
//! - Multi-model SurrealQL <-> PostgreSQL interoperability over the same datastore bytes.
//! - PR-gated `EXPLAIN` plan-shape regression assertions (PK `RecordIdScan`, composite `IndexScan`,
//!   parameterised extended-protocol `EXPLAIN`, and indexed join probes).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

async fn start() -> (SocketAddr, Arc<Datastore>, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let session = Session::owner().with_ns("test").with_db("test");
	for result in ds
		.execute("DEFINE NAMESPACE test; DEFINE DATABASE test", &session, None)
		.await
		.expect("setup")
	{
		result.result.expect("setup statement");
	}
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
	let kind = stream.read_u8().await.expect("message kind");
	let len = stream.read_i32().await.expect("message len") as usize;
	let mut payload = vec![0u8; len - 4];
	stream.read_exact(&mut payload).await.expect("message body");
	(kind, payload)
}

async fn connect(addr: SocketAddr) -> TcpStream {
	let mut stream = TcpStream::connect(addr).await.expect("connect");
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
	stream.write_i32((body.len() + 4) as i32).await.expect("startup len");
	stream.write_all(&body).await.expect("startup body");
	loop {
		let (kind, _) = read_message(&mut stream).await;
		if kind == b'Z' {
			return stream;
		}
	}
}

fn parse_data_row(payload: &[u8]) -> Vec<Option<String>> {
	let mut buf = payload;
	let count = buf.get_i16() as usize;
	let mut row = Vec::with_capacity(count);
	for _ in 0..count {
		let len = buf.get_i32();
		if len < 0 {
			row.push(None);
		} else {
			let bytes = buf.copy_to_bytes(len as usize);
			row.push(Some(String::from_utf8_lossy(&bytes).into_owned()));
		}
	}
	row
}

fn error_message(payload: &[u8]) -> String {
	let mut i = 0;
	let mut code = String::new();
	let mut msg = String::new();
	while i < payload.len() && payload[i] != 0 {
		let field = payload[i];
		i += 1;
		let start = i;
		while i < payload.len() && payload[i] != 0 {
			i += 1;
		}
		let val = String::from_utf8_lossy(&payload[start..i]).into_owned();
		i += 1;
		if field == b'C' {
			code = val;
		} else if field == b'M' {
			msg = val;
		}
	}
	format!("{code}: {msg}")
}

async fn query(stream: &mut TcpStream, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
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
			b'E' => err = Some(error_message(&payload)),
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
	query(stream, sql).await.unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"))
}

async fn extended_query(
	stream: &mut TcpStream,
	sql: &str,
	params: &[&str],
) -> Vec<Vec<Option<String>>> {
	let mut buf = BytesMut::new();
	// Parse (unnamed)
	let mut parse = BytesMut::new();
	parse.put_u8(0);
	parse.put_slice(sql.as_bytes());
	parse.put_u8(0);
	parse.put_i16(0);
	buf.put_u8(b'P');
	buf.put_i32((parse.len() + 4) as i32);
	buf.put_slice(&parse);
	// Bind (unnamed)
	let mut bind = BytesMut::new();
	bind.put_u8(0);
	bind.put_u8(0);
	bind.put_i16(0);
	bind.put_i16(params.len() as i16);
	for p in params {
		bind.put_i32(p.len() as i32);
		bind.put_slice(p.as_bytes());
	}
	bind.put_i16(0);
	buf.put_u8(b'B');
	buf.put_i32((bind.len() + 4) as i32);
	buf.put_slice(&bind);
	// Execute
	buf.put_u8(b'E');
	buf.put_i32(9);
	buf.put_u8(0);
	buf.put_i32(0);
	// Sync
	buf.put_u8(b'S');
	buf.put_i32(4);
	stream.write_all(&buf).await.expect("send extended");

	let mut rows = Vec::new();
	let mut err = None;
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b'D' => rows.push(parse_data_row(&payload)),
			b'E' => err = Some(error_message(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	if let Some(e) = err {
		panic!("extended SQL failed:\n{sql}\nerror: {e}");
	}
	rows
}

#[tokio::test]
async fn phase4b_pg_catalog_views_and_functions() {
	let (addr, _ds, shutdown) = start().await;
	let mut stream = connect(addr).await;

	run(&mut stream, "CREATE TABLE dept (id SERIAL PRIMARY KEY, code TEXT UNIQUE NOT NULL)").await;
	run(
		&mut stream,
		"CREATE TABLE emp (
			id SERIAL PRIMARY KEY,
			dept_id INTEGER REFERENCES dept(id) ON DELETE CASCADE,
			salary INTEGER NOT NULL CONSTRAINT emp_salary_pos CHECK (salary > 0)
		)",
	)
	.await;
	run(&mut stream, "CREATE INDEX emp_salary_idx ON emp (salary)").await;

	// 1. pg_depend links serial sequences to their owning table columns (deptype = 'a').
	let deps = run(
		&mut stream,
		"SELECT s.relname, t.relname, a.attname, d.deptype
		 FROM pg_depend d
		 JOIN pg_class s ON s.oid = d.objid
		 JOIN pg_class t ON t.oid = d.refobjid
		 JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
		 WHERE d.deptype = 'a'
		 ORDER BY s.relname",
	)
	.await;
	assert_eq!(
		deps,
		vec![
			vec![
				Some("dept_id_seq".to_owned()),
				Some("dept".to_owned()),
				Some("id".to_owned()),
				Some("a".to_owned()),
			],
			vec![
				Some("emp_id_seq".to_owned()),
				Some("emp".to_owned()),
				Some("id".to_owned()),
				Some("a".to_owned()),
			],
		]
	);

	// 2. pg_sequence joins cleanly with pg_class.
	let seqs = run(
		&mut stream,
		"SELECT c.relname, s.seqtypid, s.seqstart, s.seqincrement, s.seqcycle
		 FROM pg_sequence s
		 JOIN pg_class c ON c.oid = s.seqrelid
		 ORDER BY c.relname",
	)
	.await;
	assert_eq!(seqs.len(), 2);
	assert_eq!(seqs[0][0].as_deref(), Some("dept_id_seq"));
	assert_eq!(seqs[0][1].as_deref(), Some("23"));
	assert_eq!(seqs[0][2].as_deref(), Some("1"));
	assert_eq!(seqs[0][3].as_deref(), Some("1"));
	assert_eq!(seqs[0][4].as_deref(), Some("f"));

	// 3. pg_tablespace exposes pg_default and pg_global.
	let ts = run(&mut stream, "SELECT oid, spcname FROM pg_tablespace ORDER BY oid").await;
	assert_eq!(
		ts,
		vec![
			vec![Some("1663".to_owned()), Some("pg_default".to_owned())],
			vec![Some("1664".to_owned()), Some("pg_global".to_owned())],
		]
	);

	// 4. pg_stat_activity reports the active backend matching pg_backend_pid().
	let activity = run(
		&mut stream,
		"SELECT datname, state, backend_type FROM pg_stat_activity WHERE pid = pg_backend_pid()",
	)
	.await;
	assert_eq!(
		activity,
		vec![vec![
			Some("test".to_owned()),
			Some("active".to_owned()),
			Some("client backend".to_owned()),
		]]
	);

	// 5. Empty-with-valid-schema catalogs needed by ORMs / pg_dump / GUIs.
	for sql in [
		"SELECT name, from_sql FROM pg_prepared_statements",
		"SELECT oid, tgname, tgrelid FROM pg_trigger",
		"SELECT roleid, member, admin_option FROM pg_auth_members",
		"SELECT oid, castsource, casttarget FROM pg_cast",
		"SELECT oid, oprname, oprkind FROM pg_operator",
	] {
		let rows = run(&mut stream, sql).await;
		assert!(rows.is_empty(), "{sql} should be empty");
	}

	// 6. information_schema.key_column_usage, referential_constraints, check_constraints.
	let kcu = run(
		&mut stream,
		"SELECT table_name, constraint_name, column_name, ordinal_position, \
		 position_in_unique_constraint
		 FROM information_schema.key_column_usage
		 WHERE table_name = 'emp'
		 ORDER BY constraint_name, ordinal_position",
	)
	.await;
	assert_eq!(
		kcu,
		vec![
			vec![
				Some("emp".to_owned()),
				Some("emp_dept_id_fkey".to_owned()),
				Some("dept_id".to_owned()),
				Some("1".to_owned()),
				Some("1".to_owned()),
			],
			vec![
				Some("emp".to_owned()),
				Some("emp_pkey".to_owned()),
				Some("id".to_owned()),
				Some("1".to_owned()),
				None,
			],
		]
	);

	let rc = run(
		&mut stream,
		"SELECT constraint_name, unique_constraint_name, update_rule, delete_rule
		 FROM information_schema.referential_constraints",
	)
	.await;
	assert_eq!(
		rc,
		vec![vec![
			Some("emp_dept_id_fkey".to_owned()),
			Some("dept_pkey".to_owned()),
			Some("NO ACTION".to_owned()),
			Some("CASCADE".to_owned()),
		]]
	);

	let cc = run(
		&mut stream,
		"SELECT constraint_name, check_clause FROM information_schema.check_constraints",
	)
	.await;
	assert_eq!(cc.len(), 1);
	assert_eq!(cc[0][0].as_deref(), Some("emp_salary_pos"));
	assert!(cc[0][1].as_deref().unwrap_or("").contains("salary"), "{cc:?}");

	// 7. to_regclass resolves tables, schema-qualified names, indexes, sequences, builtins, and
	// returns NULL (never errors) for unknown names.
	let reg = run(
		&mut stream,
		"SELECT
			to_regclass('emp') = (SELECT oid FROM pg_class WHERE relname = 'emp'),
			to_regclass('public.emp') = to_regclass('emp'),
			to_regclass('emp_salary_idx') = (SELECT oid FROM pg_class WHERE relname = 'emp_salary_idx'),
			to_regclass('emp_id_seq') = (SELECT oid FROM pg_class WHERE relname = 'emp_id_seq'),
			to_regclass('pg_catalog.pg_class'),
			to_regclass('no_such_relation_anywhere')",
	)
	.await;
	assert_eq!(
		reg,
		vec![vec![
			Some("t".to_owned()),
			Some("t".to_owned()),
			Some("t".to_owned()),
			Some("t".to_owned()),
			Some("1259".to_owned()),
			None,
		]]
	);

	// 8. pg_size_pretty formats bytes/kB/MB/GB/TB, negative numbers, NULL, and pg_relation_size.
	let sizes = run(
		&mut stream,
		"SELECT
			pg_size_pretty(0),
			pg_size_pretty(1024),
			pg_size_pretty(10240),
			pg_size_pretty(1048576),
			pg_size_pretty(10485760),
			pg_size_pretty(10737418240),
			pg_size_pretty(-20480),
			pg_size_pretty(NULL),
			pg_size_pretty(pg_relation_size('emp'))",
	)
	.await;
	assert_eq!(
		sizes,
		vec![vec![
			Some("0 bytes".to_owned()),
			Some("1024 bytes".to_owned()),
			Some("10 kB".to_owned()),
			Some("1024 kB".to_owned()),
			Some("10 MB".to_owned()),
			Some("10 GB".to_owned()),
			Some("-20 kB".to_owned()),
			None,
			Some("0 bytes".to_owned()),
		]]
	);

	// 9. Catalog/admin helper functions and `bytea_output` GUC formatting.
	let helpers = run(
		&mut stream,
		"SELECT pg_get_viewdef('emp'), pg_get_function_arguments(10001), \
		 pg_get_function_result(10001), pg_cancel_backend(1), pg_terminate_backend(1)",
	)
	.await;
	assert_eq!(
		helpers,
		vec![vec![None, Some(String::new()), None, Some("f".to_owned()), Some("f".to_owned())]]
	);

	let hex_bytes = run(&mut stream, "SELECT '\\x415c00ff'::bytea").await;
	assert_eq!(hex_bytes, vec![vec![Some("\\x415c00ff".to_owned())]]);
	run(&mut stream, "SET bytea_output = 'escape'").await;
	let esc_bytes = run(&mut stream, "SELECT '\\x415c00ff'::bytea").await;
	assert_eq!(esc_bytes, vec![vec![Some("A\\\\\\000\\377".to_owned())]]);
	run(&mut stream, "SET bytea_output = 'hex'").await;

	shutdown.cancel();
}

#[tokio::test]
async fn phase4b_multimodel_surrealql_pgsql_interop() {
	let (addr, ds, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Create PG tables with non-`id` record_id_column UUID PK, record-link FK, generated column,
	// JSONB, enum, vector(3) + HNSW index, and a custom PG schema.
	run(&mut stream, "CREATE TYPE role_kind AS ENUM ('admin', 'member')").await;
	run(
		&mut stream,
		"CREATE TABLE org (
			org_id UUID PRIMARY KEY,
			name TEXT NOT NULL,
			meta JSONB
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE member (
			id INTEGER PRIMARY KEY,
			org_id UUID NOT NULL REFERENCES org(org_id) ON DELETE CASCADE,
			role role_kind NOT NULL,
			score INTEGER NOT NULL,
			double_score INTEGER GENERATED ALWAYS AS (score * 2) STORED,
			embedding vector(3)
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE INDEX member_emb_hnsw ON member USING hnsw (embedding vector_cosine_ops)",
	)
	.await;
	run(&mut stream, "CREATE SCHEMA analytics").await;
	run(&mut stream, "CREATE TABLE analytics.metric (id INTEGER PRIMARY KEY, label TEXT)").await;

	let org_uuid = "11111111-1111-4111-8111-111111111111";
	run(
		&mut stream,
		&format!(
			"INSERT INTO org (org_id, name, meta) VALUES ('{org_uuid}', 'Acme', '{{\"tier\":1}}')"
		),
	)
	.await;
	run(
		&mut stream,
		&format!(
			"INSERT INTO member (id, org_id, role, score, embedding) VALUES \
			 (1, '{org_uuid}', 'admin', 21, '[1,0,0]'), \
			 (2, '{org_uuid}', 'member', 10, '[0,1,0]')"
		),
	)
	.await;
	run(&mut stream, "INSERT INTO analytics.metric (id, label) VALUES (1, 'dau')").await;

	// Verify direct SurrealQL reads, record-link dereferencing, RELATE graph edges, KNN vector
	// search, and SurrealQL writes on the exact same datastore bytes.
	let session = Session::owner().with_ns("test").with_db("test");
	let surql = format!(
		"SELECT id, name, meta.tier AS tier FROM org:u'{org_uuid}'; \
		 SELECT id, org_id.name AS org_name, double_score FROM member:1; \
		 CREATE tag:rust SET label = 'rust'; \
		 RELATE member:1->tagged->tag:rust; \
		 SELECT ->tagged->tag.label AS tags FROM member:1; \
		 SELECT id FROM member WHERE embedding <|1,40|> [0.95, 0.05, 0.0]; \
		 CREATE member:3 SET org_id = org:u'{org_uuid}', role = 'member', score = 50, \
		   double_score = 100, embedding = [0,0,1];"
	);
	let results = ds.execute(&surql, &session, None).await.expect("surql exec");
	assert_eq!(results.len(), 7);
	let org_val = format!("{:?}", results[0].result.as_ref().expect("org select"));
	assert!(org_val.contains("Acme"), "SurrealQL org lookup failed: {org_val}");
	let link_val = format!("{:?}", results[1].result.as_ref().expect("member link deref"));
	assert!(link_val.contains("Acme") && link_val.contains("42"), "link deref failed: {link_val}");
	results[2].result.as_ref().expect("create tag");
	results[3].result.as_ref().expect("relate");
	let graph_val = format!("{:?}", results[4].result.as_ref().expect("graph traverse"));
	assert!(graph_val.contains("rust"), "graph traversal failed: {graph_val}");
	let knn_val = format!("{:?}", results[5].result.as_ref().expect("knn"));
	assert!(knn_val.contains("1"), "KNN lookup failed: {knn_val}");
	results[6].result.as_ref().expect("surql insert member:3");

	// The SurrealQL-written row is immediately readable over PostgreSQL wire.
	let pg_rows = run(&mut stream, "SELECT id, org_id, role, score FROM member ORDER BY id").await;
	assert_eq!(pg_rows.len(), 3);
	assert_eq!(pg_rows[2][0].as_deref(), Some("3"));
	assert_eq!(pg_rows[2][1].as_deref(), Some(org_uuid));
	assert_eq!(pg_rows[2][2].as_deref(), Some("member"));
	assert_eq!(pg_rows[2][3].as_deref(), Some("50"));

	// Schema-qualified table is readable via SurrealQL under its dotted name.
	let metric_res = ds
		.execute("SELECT label FROM `analytics.metric`:1", &session, None)
		.await
		.expect("metric surql");
	let metric_val = format!("{:?}", metric_res[0].result.as_ref().expect("metric ok"));
	assert!(metric_val.contains("dau"), "schema table surql lookup failed: {metric_val}");

	shutdown.cancel();
}

#[tokio::test]
async fn phase4b_explain_plan_shape_regression_gates() {
	let (addr, _ds, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Umami-style schema: UUID record_id_column PK + composite (website_id, created_at) index.
	run(
		&mut stream,
		"CREATE TABLE website (
			website_id UUID PRIMARY KEY,
			name TEXT NOT NULL
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE TABLE website_event (
			event_id UUID PRIMARY KEY,
			website_id UUID NOT NULL REFERENCES website(website_id),
			created_at TIMESTAMP NOT NULL,
			url_path TEXT NOT NULL
		)",
	)
	.await;
	run(
		&mut stream,
		"CREATE INDEX website_event_ws_created_idx ON website_event (website_id, created_at)",
	)
	.await;

	let ws_id = "22222222-2222-4222-8222-222222222222";
	let ev_id = "33333333-3333-4333-8333-333333333333";

	let plan_text = |rows: &[Vec<Option<String>>]| -> String {
		rows.iter()
			.filter_map(|r| r.first().and_then(|c| c.as_deref()))
			.collect::<Vec<_>>()
			.join("\n")
	};

	// 1. Literal UUID record_id_column PK lookup -> RecordIdScan (never TableScan).
	let pk_lit = plan_text(
		&run(
			&mut stream,
			&format!("EXPLAIN SELECT name FROM website WHERE website_id = '{ws_id}'"),
		)
		.await,
	);
	assert!(
		pk_lit.contains("RecordIdScan"),
		"expected RecordIdScan for literal UUID PK:\n{pk_lit}"
	);
	assert!(!pk_lit.contains("TableScan"), "unexpected TableScan for literal UUID PK:\n{pk_lit}");

	// 2. Parameterised extended-protocol UUID PK lookup -> RecordIdScan (never TableScan).
	let pk_param = plan_text(
		&extended_query(
			&mut stream,
			"EXPLAIN SELECT url_path FROM website_event WHERE event_id = $1",
			&[ev_id],
		)
		.await,
	);
	assert!(
		pk_param.contains("RecordIdScan"),
		"expected RecordIdScan for parameterised UUID PK:\n{pk_param}"
	);
	assert!(
		!pk_param.contains("TableScan"),
		"unexpected TableScan for parameterised UUID PK:\n{pk_param}"
	);

	// 3. Composite (website_id, created_at) equality + range -> IndexScan (literal &
	//    parameterised).
	let range_lit = plan_text(
		&run(
			&mut stream,
			&format!(
				"EXPLAIN SELECT url_path FROM website_event \
				 WHERE website_id = '{ws_id}' \
				   AND created_at >= '2026-01-01 00:00:00' \
				   AND created_at < '2026-02-01 00:00:00'"
			),
		)
		.await,
	);
	assert!(
		range_lit.contains("IndexScan"),
		"expected IndexScan for composite literal range:\n{range_lit}"
	);
	assert!(
		!range_lit.contains("TableScan"),
		"unexpected TableScan for composite literal range:\n{range_lit}"
	);

	let range_param = plan_text(
		&extended_query(
			&mut stream,
			"EXPLAIN SELECT url_path FROM website_event \
			 WHERE website_id = $1 AND created_at >= $2 AND created_at < $3",
			&[ws_id, "2026-01-01 00:00:00", "2026-02-01 00:00:00"],
		)
		.await,
	);
	assert!(
		range_param.contains("IndexScan"),
		"expected IndexScan for composite parameterised range:\n{range_param}"
	);
	assert!(
		!range_param.contains("TableScan"),
		"unexpected TableScan for composite parameterised range:\n{range_param}"
	);

	// 4. Equijoin from website_event to website PK uses RecordIdScan / IndexLookup (never nested
	//    TableScan on website).
	let join_plan = plan_text(
		&run(
			&mut stream,
			&format!(
				"EXPLAIN SELECT e.url_path, w.name \
				 FROM website_event e JOIN website w ON e.website_id = w.website_id \
				 WHERE e.website_id = '{ws_id}'"
			),
		)
		.await,
	);
	assert!(
		join_plan.contains("IndexScan") || join_plan.contains("RecordIdScan"),
		"expected indexed/record lookup in join plan:\n{join_plan}"
	);
	assert!(
		!join_plan.contains("TableScan"),
		"unexpected TableScan in indexed join plan:\n{join_plan}"
	);

	shutdown.cancel();
}

async fn copy_from_stdin(stream: &mut TcpStream, sql: &str, payload_data: &[u8]) {
	let mut msg = BytesMut::new();
	msg.put_u8(b'Q');
	msg.put_i32((sql.len() + 5) as i32);
	msg.put_slice(sql.as_bytes());
	msg.put_u8(0);
	stream.write_all(&msg).await.expect("send COPY");

	let (kind, body) = read_message(stream).await;
	assert_eq!(kind, b'G', "expected CopyInResponse ('G'), got {} ({body:?})", kind as char);

	let mut data = BytesMut::new();
	data.put_u8(b'd');
	data.put_i32((payload_data.len() + 4) as i32);
	data.put_slice(payload_data);
	// CopyDone
	data.put_u8(b'c');
	data.put_i32(4);
	stream.write_all(&data).await.expect("send CopyData + CopyDone");

	let mut err = None;
	loop {
		let (kind, payload) = read_message(stream).await;
		match kind {
			b'E' => err = Some(error_message(&payload)),
			b'Z' => break,
			_ => {}
		}
	}
	if let Some(e) = err {
		panic!("COPY failed:\n{sql}\nerror: {e}");
	}
}

#[tokio::test]
async fn phase4b_persisted_column_order_and_viewdef() {
	let (addr, ds, shutdown) = start().await;
	let mut stream = connect(addr).await;

	// Non-alphabetical column declaration with `id` in the middle.
	run(
		&mut stream,
		"CREATE TABLE ord_tbl (z_note TEXT, id INT PRIMARY KEY, a_count INT NOT NULL)",
	)
	.await;

	let info_cols = run(
		&mut stream,
		"SELECT column_name FROM information_schema.columns \
		 WHERE table_name = 'ord_tbl' ORDER BY ordinal_position",
	)
	.await;
	assert_eq!(
		info_cols,
		vec![
			vec![Some("z_note".to_owned())],
			vec![Some("id".to_owned())],
			vec![Some("a_count".to_owned())],
		]
	);

	let att_cols = run(
		&mut stream,
		"SELECT a.attname FROM pg_attribute a \
		 JOIN pg_class c ON c.oid = a.attrelid \
		 WHERE c.relname = 'ord_tbl' AND a.attnum > 0 ORDER BY a.attnum",
	)
	.await;
	assert_eq!(att_cols, info_cols);

	// Column-less INSERT across separate requests uses persisted declaration order.
	run(&mut stream, "INSERT INTO ord_tbl VALUES ('first', 1, 10), ('second', 2, 20)").await;
	let star = run(&mut stream, "SELECT * FROM ord_tbl WHERE id = 1").await;
	assert_eq!(
		star,
		vec![vec![Some("first".to_owned()), Some("1".to_owned()), Some("10".to_owned())]]
	);

	// Column-less COPY FROM STDIN (pgbench -i pattern) follows persisted declaration order.
	copy_from_stdin(&mut stream, "COPY ord_tbl FROM STDIN", b"third\t3\t30\n").await;
	let rows = run(&mut stream, "SELECT z_note, id, a_count FROM ord_tbl ORDER BY id").await;
	assert_eq!(
		rows,
		vec![
			vec![Some("first".to_owned()), Some("1".to_owned()), Some("10".to_owned())],
			vec![Some("second".to_owned()), Some("2".to_owned()), Some("20".to_owned())],
			vec![Some("third".to_owned()), Some("3".to_owned()), Some("30".to_owned())],
		]
	);

	// CREATE TABLE IF NOT EXISTS must not overwrite the existing table's column order.
	run(&mut stream, "CREATE TABLE IF NOT EXISTS ord_tbl (other INT)").await;
	let still_cols = run(
		&mut stream,
		"SELECT column_name FROM information_schema.columns \
		 WHERE table_name = 'ord_tbl' ORDER BY ordinal_position",
	)
	.await;
	assert_eq!(still_cols, info_cols);

	// ALTER TABLE ADD / RENAME / DROP COLUMN maintains persisted column order.
	run(&mut stream, "ALTER TABLE ord_tbl ADD COLUMN m_flag BOOLEAN DEFAULT true").await;
	run(&mut stream, "ALTER TABLE ord_tbl RENAME COLUMN z_note TO z_label").await;
	run(&mut stream, "ALTER TABLE ord_tbl DROP COLUMN a_count").await;
	let altered_cols = run(
		&mut stream,
		"SELECT column_name FROM information_schema.columns \
		 WHERE table_name = 'ord_tbl' ORDER BY ordinal_position",
	)
	.await;
	assert_eq!(
		altered_cols,
		vec![
			vec![Some("z_label".to_owned())],
			vec![Some("id".to_owned())],
			vec![Some("m_flag".to_owned())],
		]
	);
	run(&mut stream, "INSERT INTO ord_tbl VALUES ('fourth', 4, false)").await;
	let fourth = run(&mut stream, "SELECT z_label, id, m_flag FROM ord_tbl WHERE id = 4").await;
	assert_eq!(
		fourth,
		vec![vec![Some("fourth".to_owned()), Some("4".to_owned()), Some("f".to_owned())]]
	);

	// Non-`id` PK column retains declared position through INSERT and O(1) PK rename.
	run(
		&mut stream,
		"CREATE TABLE custom_pk (b_label TEXT, code VARCHAR(16) PRIMARY KEY, a_rank INT)",
	)
	.await;
	run(&mut stream, "INSERT INTO custom_pk VALUES ('hi', 'K1', 7)").await;
	run(&mut stream, "ALTER TABLE custom_pk RENAME COLUMN code TO sku").await;
	let pk_cols = run(
		&mut stream,
		"SELECT column_name FROM information_schema.columns \
		 WHERE table_name = 'custom_pk' ORDER BY ordinal_position",
	)
	.await;
	assert_eq!(
		pk_cols,
		vec![
			vec![Some("b_label".to_owned())],
			vec![Some("sku".to_owned())],
			vec![Some("a_rank".to_owned())],
		]
	);
	run(&mut stream, "INSERT INTO custom_pk VALUES ('bye', 'K2', 9)").await;
	let pk_rows = run(&mut stream, "SELECT sku, b_label, a_rank FROM custom_pk ORDER BY sku").await;
	assert_eq!(
		pk_rows,
		vec![
			vec![Some("K1".to_owned()), Some("hi".to_owned()), Some("7".to_owned())],
			vec![Some("K2".to_owned()), Some("bye".to_owned()), Some("9".to_owned())],
		]
	);

	// pg_get_viewdef by name, pretty flag, and pg_class.oid.
	run(
		&mut stream,
		"CREATE VIEW active_pk AS SELECT sku, b_label FROM custom_pk WHERE a_rank > 0",
	)
	.await;
	let vdef_name = run(&mut stream, "SELECT pg_get_viewdef('active_pk')").await;
	let sql_text = vdef_name[0][0].as_deref().expect("viewdef text");
	assert!(
		sql_text.trim_start().starts_with("SELECT ") && sql_text.contains("custom_pk"),
		"{sql_text}"
	);

	let vdef_pretty = run(&mut stream, "SELECT pg_get_viewdef('active_pk', true)").await;
	assert_eq!(vdef_pretty, vdef_name);

	let vdef_oid =
		run(&mut stream, "SELECT pg_get_viewdef(oid) FROM pg_class WHERE relname = 'active_pk'")
			.await;
	assert_eq!(vdef_oid, vdef_name);

	// DROP TABLE cleans up its persisted `column-order` metadata row.
	run(&mut stream, "DROP TABLE ord_tbl").await;
	let session = Session::owner().with_ns("test").with_db("test");
	let leftover = ds
		.execute(
			"SELECT VALUE <string>id FROM __sql_metadata WHERE kind = 'column-order' AND table = 'ord_tbl'",
			&session,
			None,
		)
		.await
		.expect("metadata check");
	let ids = leftover.into_iter().next().expect("response").result.expect("result");
	assert_eq!(ids, surrealdb_types::Value::Array(Default::default()));

	shutdown.cancel();
}
