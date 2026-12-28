//! The array operators `@>`, `<@` and `&&` over the PostgreSQL wire, with the array passed as a
//! parameter whose type the client leaves unspecified: the type of the array column it is compared
//! with is the type of the parameter.

#![recursion_limit = "256"]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use surrealdb_core::kvs::Datastore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Cell = Option<String>;

/// A result set: the text of each cell of each row.
struct Rows {
	rows: Vec<Vec<Cell>>,
}

async fn start_server() -> (std::net::SocketAddr, CancellationToken) {
	let ds = Datastore::new("memory").await.expect("datastore");
	let shutdown = CancellationToken::new();
	let addr = surrealdb_pgwire::start(
		"127.0.0.1:0".parse().expect("loopback address"),
		ds,
		Arc::new(AtomicBool::new(true)),
		shutdown.clone(),
		None,
		None,
	)
	.await
	.expect("start pgwire");
	(addr, shutdown)
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
	let kind = stream.read_u8().await.expect("message type");
	let len = stream.read_i32().await.expect("message length") as usize;
	let mut payload = vec![0u8; len - 4];
	stream.read_exact(&mut payload).await.expect("message body");
	(kind, payload)
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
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
	stream.write_i32(body.len() as i32 + 4).await.expect("startup length");
	stream.write_all(&body).await.expect("startup");
	timeout(Duration::from_secs(5), async {
		loop {
			let (kind, payload) = read_message(&mut stream).await;
			assert_ne!(kind, b'E', "startup refused: {}", String::from_utf8_lossy(&payload));
			if kind == b'Z' {
				break;
			}
		}
	})
	.await
	.expect("startup completes");
	stream
}

/// The first line of a null-terminated string at the head of `buf`, which is advanced past it.
fn cstring(buf: &mut &[u8]) -> String {
	let end = buf.iter().position(|b| *b == 0).expect("terminated string");
	let text = String::from_utf8_lossy(&buf[..end]).into_owned();
	buf.advance(end + 1);
	text
}

/// Read the replies to one request, up to its `ReadyForQuery`: each result set, or the error's
/// text.
async fn collect(stream: &mut TcpStream, sql: &str) -> Result<Vec<Rows>, String> {
	let mut results: Vec<Rows> = Vec::new();
	let mut error = None;
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b'T' => {
					let count = cur.get_i16();
					for _ in 0..count {
						cstring(&mut cur);
						// The table, attribute, type, size, modifier and format of the column.
						cur.advance(18);
					}
					results.push(Rows {
						rows: Vec::new(),
					});
				}
				b'D' => {
					let count = cur.get_i16();
					let mut row = Vec::new();
					for _ in 0..count {
						let len = cur.get_i32();
						row.push((len >= 0).then(|| {
							let cell = String::from_utf8_lossy(&cur[..len as usize]).into_owned();
							cur.advance(len as usize);
							cell
						}));
					}
					results.last_mut().expect("rows follow a description").rows.push(row);
				}
				b'E' => {
					let mut message = String::new();
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						if field == b'M' {
							message = value;
						}
					}
					error = Some(message);
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} did not complete"));
	match error {
		Some(message) => Err(message),
		None => Ok(results),
	}
}

/// Run `sql` as a simple query and return each of its result sets, or the error's text.
async fn query_all(stream: &mut TcpStream, sql: &str) -> Result<Vec<Rows>, String> {
	let mut text = sql.as_bytes().to_vec();
	text.push(0);
	stream.write_u8(b'Q').await.expect("query type");
	stream.write_i32(text.len() as i32 + 4).await.expect("query length");
	stream.write_all(&text).await.expect("query");
	collect(stream, sql).await
}

/// Run `sql` with the text parameters `params` through Parse, Bind, Describe, Execute and Sync,
/// and return its result set, which is empty for a statement that answers none.
async fn extended(stream: &mut TcpStream, sql: &str, params: &[(i32, &str)]) -> Rows {
	try_extended(stream, sql, params).await.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// As [`extended`], and the error's text when the statement is refused.
async fn try_extended(
	stream: &mut TcpStream,
	sql: &str,
	params: &[(i32, &str)],
) -> Result<Rows, String> {
	let mut request = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(params.len() as i16);
	for (oid, _) in params {
		body.put_i32(*oid);
	}
	request.put_u8(b'P');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);

	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_u8(0);
	body.put_i16(0);
	body.put_i16(params.len() as i16);
	for (_, value) in params {
		body.put_i32(value.len() as i32);
		body.put_slice(value.as_bytes());
	}
	body.put_i16(0);
	request.put_u8(b'B');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);

	request.put_slice(&[b'D', 0, 0, 0, 6, b'P', 0]);
	request.put_slice(&[b'E', 0, 0, 0, 9, 0, 0, 0, 0, 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("extended request");
	let mut results = collect(stream, sql).await?;
	assert!(results.len() <= 1, "{sql} answers at most one result set");
	Ok(results.pop().unwrap_or(Rows {
		rows: Vec::new(),
	}))
}

async fn run(stream: &mut TcpStream, sql: &str) {
	if let Err(error) = query_all(stream, sql).await {
		panic!("{sql}: {error}");
	}
}

fn cells(rows: &[&[&str]]) -> Vec<Vec<Cell>> {
	rows.iter().map(|row| row.iter().map(|cell| Some(cell.to_string())).collect()).collect()
}

async fn seed(stream: &mut TcpStream) {
	run(stream, "CREATE TABLE posts (id int primary key, tags text[])").await;
	for (id, tags) in [
		(1, "{ORM}"),
		(2, "{Typescript}"),
		(3, "{Typescript,ORM}"),
		(4, "{Typescript,Frontend,React}"),
		(5, "{Typescript,ORM,Database,Postgres}"),
		(6, "{Java,Spring,OOP}"),
		(8, "{}"),
	] {
		extended(stream, &format!("INSERT INTO posts (id, tags) VALUES ({id}, $1)"), &[(0, tags)])
			.await;
	}
	run(stream, "INSERT INTO posts (id, tags) VALUES (7, NULL)").await;
}

/// The `id` of each row `sql` answers, run with the one parameter `param`.
async fn ids(stream: &mut TcpStream, sql: &str, param: &str) -> Vec<String> {
	let rows = extended(stream, sql, &[(0, param)]).await;
	rows.rows.into_iter().map(|row| row[0].clone().expect("an id")).collect()
}

#[tokio::test]
async fn an_array_column_is_compared_with_an_array_parameter() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	for (operator, expected) in
		[("@>", &["3", "5"][..]), ("<@", &["1", "2", "3", "8"]), ("&&", &["1", "2", "3", "4", "5"])]
	{
		let sql = format!("SELECT id FROM posts WHERE tags {operator} $1 ORDER BY id");
		assert_eq!(ids(&mut stream, &sql, "{Typescript,ORM}").await, expected, "{operator}");
	}

	// The parameter is on the left as often as on the right.
	assert_eq!(
		ids(&mut stream, "SELECT id FROM posts WHERE $1 <@ tags ORDER BY id", "{ORM,ORM}").await,
		["1", "3", "5"]
	);
	assert_eq!(
		ids(
			&mut stream,
			"SELECT id FROM posts WHERE $1 @> tags ORDER BY id",
			"{Java,OOP,Spring,x}"
		)
		.await,
		["6", "8"]
	);

	// The empty array is contained by every array that is not NULL, and overlaps none.
	assert_eq!(
		ids(&mut stream, "SELECT id FROM posts WHERE tags @> $1 ORDER BY id", "{}").await,
		["1", "2", "3", "4", "5", "6", "8"]
	);
	assert_eq!(
		ids(&mut stream, "SELECT id FROM posts WHERE tags && $1 ORDER BY id", "{}").await,
		Vec::<String>::new()
	);
	assert_eq!(
		ids(&mut stream, "SELECT id FROM posts WHERE tags <@ $1 ORDER BY id", "{}").await,
		["8"]
	);
	shutdown.cancel();
}

#[tokio::test]
async fn an_array_column_is_compared_with_the_array_a_subquery_selects() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	for (operator, expected) in
		[("@>", &["1", "3", "5"][..]), ("<@", &["1", "8"]), ("&&", &["1", "3", "5"])]
	{
		let sql = format!(
			"SELECT id FROM posts WHERE tags {operator} (SELECT tags FROM posts WHERE id = 1) ORDER BY id"
		);
		let rows = extended(&mut stream, &sql, &[]).await;
		let ids: Vec<_> = rows.rows.iter().map(|row| row[0].clone().expect("an id")).collect();
		assert_eq!(ids, expected, "{operator}");
	}

	// The array of the row that holds no array makes every comparison NULL.
	let rows = extended(
		&mut stream,
		"SELECT id FROM posts WHERE tags @> (SELECT tags FROM posts WHERE id = 7)",
		&[],
	)
	.await;
	assert!(rows.rows.is_empty());
	shutdown.cancel();
}

#[tokio::test]
async fn a_null_element_equals_nothing() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;

	// PostgreSQL 18.4 answers false for each of the first three and true for the others.
	let rows = extended(
		&mut stream,
		"SELECT $1::int[] @> $2::int[], $1::int[] && $2::int[], $2::int[] <@ $1::int[], \
		 $1::int[] @> $3::int[], $1::int[] && $1::int[]",
		&[(0, "{1,NULL}"), (0, "{NULL}"), (0, "{1}")],
	)
	.await;
	assert_eq!(rows.rows, cells(&[&["f", "f", "f", "t", "t"]]));
	shutdown.cancel();
}

#[tokio::test]
async fn an_array_with_more_than_one_dimension_is_refused() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	seed(&mut stream).await;

	// PostgreSQL compares the elements of the leaves of such an array, so `{{ORM},{Typescript}}`
	// is contained by `{Typescript,ORM}` there; the engine compares its members, which are
	// arrays, so the answer would be a wrong one.
	for operator in ["@>", "<@", "&&"] {
		let sql = format!("SELECT id FROM posts WHERE tags {operator} $1 ORDER BY id");
		for param in ["{{ORM},{Typescript}}", "{{ORM,Typescript}}"] {
			let error = try_extended(&mut stream, &sql, &[(0, param)])
				.await
				.err()
				.unwrap_or_else(|| panic!("{operator} over {param} was answered"));
			assert!(error.contains("multidimensional array"), "{operator} over {param}: {error}");
		}
	}

	// An array of one dimension is still compared.
	let rows = extended(
		&mut stream,
		"SELECT id FROM posts WHERE tags @> $1 ORDER BY id",
		&[(0, "{Typescript,ORM}")],
	)
	.await;
	assert_eq!(rows.rows, cells(&[&["3"], &["5"]]));
	shutdown.cancel();
}

/// The OID of `jsonb[]`, which the client names for the values it inserts.
const OID_JSONB_ARRAY: i32 = 3807;

#[tokio::test]
async fn a_json_array_among_the_elements_of_a_jsonb_array_is_an_element() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE docs (id int primary key, items jsonb[])").await;
	for (id, items) in
		[(1, r#"{"[1,2]"}"#), (2, r#"{"[1,2]","[3]"}"#), (3, r#"{"{\"k\":1}"}"#), (4, r#"{"[3]"}"#)]
	{
		extended(
			&mut stream,
			&format!("INSERT INTO docs (id, items) VALUES ({id}, $1)"),
			&[(OID_JSONB_ARRAY, items)],
		)
		.await;
	}

	// The array `{"[1,2]"}` has one element, which is a JSON array: it is not a second dimension.
	// PostgreSQL answers every one of these, and the same ids.
	for (sql, param, expected) in [
		("SELECT id FROM docs WHERE items @> $1 ORDER BY id", r#"{"[1,2]"}"#, vec!["1", "2"]),
		(
			"SELECT id FROM docs WHERE items @> $1::jsonb[] ORDER BY id",
			r#"{"[1,2]"}"#,
			vec!["1", "2"],
		),
		("SELECT id FROM docs WHERE $1 <@ items ORDER BY id", r#"{"[1,2]"}"#, vec!["1", "2"]),
		("SELECT id FROM docs WHERE items && $1 ORDER BY id", r#"{"[3]"}"#, vec!["2", "4"]),
		("SELECT id FROM docs WHERE items @> $1 ORDER BY id", r#"{"{\"k\":1}"}"#, vec!["3"]),
	] {
		let rows = extended(&mut stream, sql, &[(OID_JSONB_ARRAY, param)]).await;
		let found: Vec<_> = rows.rows.iter().map(|row| row[0].clone().expect("an id")).collect();
		assert_eq!(found, expected, "{sql} with {param}");
	}
	// A parameter the client leaves untyped is the type the cast names.
	let rows = extended(
		&mut stream,
		"SELECT id FROM docs WHERE items @> $1::jsonb[] ORDER BY id",
		&[(0, r#"{"[1,2]"}"#)],
	)
	.await;
	assert_eq!(rows.rows, cells(&[&["1"], &["2"]]));
	for operator in ["@>", "<@", "&&"] {
		let sql = format!("SELECT id FROM docs WHERE items {operator} items ORDER BY id");
		let rows = extended(&mut stream, &sql, &[]).await;
		assert_eq!(rows.rows, cells(&[&["1"], &["2"], &["3"], &["4"]]), "{sql}");
	}
	shutdown.cancel();
}

/// Parse and Describe `sql`, which the client gives no parameter types, and answer the parameter
/// types the server announces, or the SQLSTATE and message of its refusal.
async fn prepare(stream: &mut TcpStream, sql: &str) -> Result<Vec<i32>, (String, String)> {
	prepare_declaring(stream, sql, &[]).await
}

/// Parse and Describe `sql`, whose parameters the client declares with `oids` (an OID of zero
/// leaves one open), and answer the parameter types the server announces, or the SQLSTATE and
/// message of its refusal.
async fn prepare_declaring(
	stream: &mut TcpStream,
	sql: &str,
	oids: &[i32],
) -> Result<Vec<i32>, (String, String)> {
	let mut request = BytesMut::new();
	let mut body = BytesMut::new();
	body.put_u8(0);
	body.put_slice(sql.as_bytes());
	body.put_u8(0);
	body.put_i16(oids.len() as i16);
	for oid in oids {
		body.put_i32(*oid);
	}
	request.put_u8(b'P');
	request.put_i32(body.len() as i32 + 4);
	request.put(body);
	request.put_slice(&[b'D', 0, 0, 0, 6, b'S', 0]);
	request.put_slice(&[b'S', 0, 0, 0, 4]);
	stream.write_all(&request).await.expect("prepare request");
	let mut oids = Vec::new();
	let mut refusal = None;
	timeout(Duration::from_secs(10), async {
		loop {
			let (kind, payload) = read_message(stream).await;
			let mut cur = &payload[..];
			match kind {
				b't' => {
					let count = cur.get_i16();
					oids = (0..count).map(|_| cur.get_i32()).collect();
				}
				b'E' => {
					let (mut code, mut message) = (String::new(), String::new());
					while cur.first().is_some_and(|field| *field != 0) {
						let field = cur.get_u8();
						let value = cstring(&mut cur);
						match field {
							b'C' => code = value,
							b'M' => message = value,
							_ => {}
						}
					}
					refusal = Some((code, message));
				}
				b'Z' => break,
				_ => {}
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{sql} was not answered"));
	refusal.map_or(Ok(oids), Err)
}

#[tokio::test]
async fn an_array_operator_over_arrays_of_different_element_types_is_refused_when_prepared() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE elements (id int primary key, ints int[], bigs bigint[], names text[], \
		 docs jsonb[], labels varchar(5)[])",
	)
	.await;

	// PostgreSQL 18.4 refuses each of these with `42883` when the statement is parsed, and the
	// engine does too, before a parameter is bound or a row read.
	for (sql, message) in [
		("SELECT id FROM elements WHERE ints @> names", "integer[] @> text[]"),
		("SELECT id FROM elements WHERE ints <@ bigs", "integer[] <@ bigint[]"),
		("SELECT id FROM elements WHERE bigs && ints", "bigint[] && integer[]"),
		("SELECT id FROM elements WHERE names @> labels", "text[] @> character varying[]"),
		("SELECT id FROM elements WHERE docs && names", "jsonb[] && text[]"),
		("SELECT id FROM elements WHERE bigs @> $1::int[]", "bigint[] @> integer[]"),
		(
			"SELECT id FROM elements WHERE ints @> (SELECT names FROM elements)",
			"integer[] @> text[]",
		),
		("SELECT $1::int[] @> $2::text[]", "integer[] @> text[]"),
		("SELECT $1::int[] @> $2::bigint[]", "integer[] @> bigint[]"),
		("SELECT $1::numeric[] <@ $2::int[]", "numeric[] <@ integer[]"),
	] {
		let (code, text) = prepare(&mut stream, sql).await.expect_err(sql);
		assert_eq!(code, "42883", "{sql}");
		assert_eq!(text, format!("operator does not exist: {message}"), "{sql}");
	}

	// A statement sent as a simple query is refused by the same types when it runs.
	for (sql, message) in [
		("SELECT id FROM elements WHERE ints @> names", "integer[] @> text[]"),
		("SELECT id FROM elements WHERE bigs && ints", "bigint[] && integer[]"),
		("SELECT id FROM elements WHERE docs <@ names", "jsonb[] <@ text[]"),
	] {
		let error = query_all(&mut stream, sql).await.err().unwrap_or_else(|| panic!("{sql}"));
		assert_eq!(error, format!("operator does not exist: {message}"), "{sql}");
	}
	assert_eq!(
		query_all(&mut stream, "SELECT id FROM elements WHERE ints @> ints").await.map(|r| r.len()),
		Ok(1)
	);

	// Two parameters with no type to give each other are ambiguous.
	let (code, text) = prepare(&mut stream, "SELECT $1 @> $2").await.expect_err("two parameters");
	assert_eq!(code, "42725");
	assert_eq!(text, "operator is not unique: unknown @> unknown");

	// A parameter of unknown type takes the type of the array it is compared with.
	for (sql, expected) in [
		("SELECT id FROM elements WHERE ints @> $1", vec![1007]),
		("SELECT id FROM elements WHERE $1 && bigs", vec![1016]),
		("SELECT id FROM elements WHERE names <@ $1", vec![1009]),
		("SELECT id FROM elements WHERE bigs @> $1::bigint[]", vec![1016]),
		("SELECT id FROM elements WHERE ints @> ints", vec![]),
	] {
		assert_eq!(prepare(&mut stream, sql).await.expect(sql), expected, "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_array_operator_over_two_operands_of_unknown_type_is_not_unique_when_prepared() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE elements (id int primary key, ints int[], names text[])").await;

	// An untyped `NULL`, an untyped string literal and a parameter all have the type `unknown`.
	// PostgreSQL 18.4 answers `42725` to every pair of them, for each of the three operators, and
	// the engine does too when the statement is parsed.
	let unknown = ["NULL", "$1", "'{1}'"];
	for left in unknown {
		for right in unknown {
			for symbol in ["@>", "<@", "&&"] {
				let message = format!("operator is not unique: unknown {symbol} unknown");
				for sql in [
					format!("SELECT {left} {symbol} {right}"),
					format!("SELECT id FROM elements WHERE {left} {symbol} {right}"),
				] {
					let (code, text) = prepare(&mut stream, &sql).await.expect_err(&sql);
					assert_eq!(
						(code.as_str(), text.as_str()),
						("42725", message.as_str()),
						"{sql}"
					);
				}
			}
		}
	}
	// The same pair given as a simple query is refused as it runs.
	for sql in ["SELECT NULL @> NULL", "SELECT id FROM elements WHERE '{1}' && NULL"] {
		let error = query_all(&mut stream, sql).await.err().unwrap_or_else(|| panic!("{sql}"));
		assert!(error.starts_with("operator is not unique: unknown "), "{sql}: {error}");
	}

	// An untyped string literal beside an array is not ambiguous, and is refused as a text literal
	// when the statement is lowered: the engine would compare the string, not the array it spells.
	for sql in [
		"SELECT id FROM elements WHERE ints @> '{1}'",
		"SELECT id FROM elements WHERE '{1}' && names",
		"SELECT id FROM elements WHERE ints <@ '{1}'::int[]",
	] {
		let error = query_all(&mut stream, sql).await.err().unwrap_or_else(|| panic!("{sql}"));
		assert!(error.contains("operator over a text literal"), "{sql}: {error}");
	}

	// An operand that states its type gives it to one that does not.
	for (sql, expected) in [
		("SELECT NULL::int[] @> NULL", vec![]),
		("SELECT NULL <@ NULL::text[]", vec![]),
		("SELECT NULL::int[] && NULL::int[]", vec![]),
		("SELECT id FROM elements WHERE ints @> NULL", vec![]),
		("SELECT id FROM elements WHERE NULL && names", vec![]),
		("SELECT id FROM elements WHERE ints <@ $1", vec![1007]),
		("SELECT id FROM elements WHERE $1 @> names", vec![1009]),
		("SELECT id FROM elements WHERE ints @> $1::int[] AND NULL && names", vec![1007]),
	] {
		assert_eq!(prepare(&mut stream, sql).await.expect(sql), expected, "{sql}");
	}
	shutdown.cancel();
}

#[tokio::test]
async fn an_array_operator_is_resolved_by_the_types_the_client_declared_for_its_parameters() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE elements (id int primary key, ints int[], names text[])").await;

	// PostgreSQL 18.4 resolves the operator by the declared types, as it does by a cast: two
	// parameters declared as the same array type are accepted, two of different element types are
	// `42883`, and a parameter the client left open (an OID of zero) is `unknown`.
	let (int_array, text_array, int, text, jsonb, int4range) = (1007, 1009, 23, 25, 3802, 3904);
	for (sql, oids) in [
		("SELECT $1 @> $2", vec![int_array, int_array]),
		("SELECT $1 <@ $2", vec![text_array, text_array]),
		("SELECT $1 && $2", vec![int_array, int_array]),
		("SELECT $1 @> $2", vec![text_array, 0]),
		("SELECT $1 @> $2", vec![0, text_array]),
		("SELECT $1 && $2", vec![int_array, 0]),
		// The types a statement of another family resolves: PostgreSQL has `jsonb @> jsonb` and
		// the operators of ranges, which the engine does not run but does not take to be
		// ambiguous.
		("SELECT $1 @> $2", vec![jsonb, jsonb]),
		("SELECT $1 <@ $2", vec![jsonb, jsonb]),
		("SELECT $1 @> $2", vec![int4range, int4range]),
		("SELECT $1 @> $2", vec![int4range, int]),
		("SELECT $1 <@ $2", vec![int, int4range]),
		("SELECT id FROM elements WHERE ints @> $1", vec![int_array]),
		("SELECT id FROM elements WHERE $1 && names", vec![0]),
	] {
		prepare_declaring(&mut stream, sql, &oids)
			.await
			.unwrap_or_else(|(code, text)| panic!("{sql} {oids:?}: {code} {text}"));
	}
	for (sql, oids, code, message) in [
		("SELECT $1 @> $2", vec![int_array, text_array], "42883", "integer[] @> text[]"),
		("SELECT $1 @> $2", vec![text_array, int_array], "42883", "text[] @> integer[]"),
		("SELECT $1 <@ $2", vec![int_array, int], "42883", "integer[] <@ integer"),
		("SELECT $1 && $2", vec![int, int_array], "42883", "integer && integer[]"),
		("SELECT $1 @> $2", vec![jsonb, int_array], "42883", "jsonb @> integer[]"),
		("SELECT $1 && $2", vec![jsonb, jsonb], "42883", "jsonb && jsonb"),
		("SELECT $1 @> $2", vec![text, text], "42883", "text @> text"),
		("SELECT $1 @> $2", vec![int, 0], "42883", "integer @> unknown"),
		("SELECT $1 @> $2", vec![0, int], "42725", "unknown @> integer"),
		("SELECT $1 <@ $2", vec![int, 0], "42725", "integer <@ unknown"),
		("SELECT $1 @> $2", vec![0, 0], "42725", "unknown @> unknown"),
		("SELECT $1 @> $2", vec![], "42725", "unknown @> unknown"),
		("SELECT id FROM elements WHERE ints @> $1", vec![int], "42883", "integer[] @> integer"),
		("SELECT id FROM elements WHERE $1 <@ ints", vec![text], "42883", "text <@ integer[]"),
		(
			"SELECT id FROM elements WHERE names && $1",
			vec![int_array],
			"42883",
			"text[] && integer[]",
		),
	] {
		let (got_code, got_message) =
			prepare_declaring(&mut stream, sql, &oids).await.expect_err(sql);
		assert_eq!(got_code, code, "{sql} {oids:?}");
		let prefix = if code == "42725" {
			"operator is not unique: "
		} else {
			"operator does not exist: "
		};
		assert_eq!(got_message, format!("{prefix}{message}"), "{sql} {oids:?}");
	}

	// An operand that is statically a scalar has no array operator: the literals, a cast, the
	// result of an operator or a function, a column, and a parameter cast to a scalar type.
	for (sql, message) in [
		("SELECT 1 @> NULL::int[]", "integer @> integer[]"),
		("SELECT NULL::int[] @> 1", "integer[] @> integer"),
		("SELECT 2147483648 <@ NULL::int[]", "bigint <@ integer[]"),
		("SELECT 1.5 && NULL::numeric[]", "numeric && numeric[]"),
		("SELECT true @> NULL::bool[]", "boolean @> boolean[]"),
		("SELECT (1 + 1) @> NULL::int[]", "integer @> integer[]"),
		("SELECT (1 + 1.5) @> NULL::numeric[]", "numeric @> numeric[]"),
		("SELECT (1 = 1) @> NULL::bool[]", "boolean @> boolean[]"),
		("SELECT ('a' || 'b') @> NULL::text[]", "text @> text[]"),
		("SELECT 'x'::text @> NULL::text[]", "text @> text[]"),
		("SELECT lower('X') @> NULL::text[]", "text @> text[]"),
		("SELECT $1::int @> $2::int[]", "integer @> integer[]"),
		("SELECT $1::text <@ $2::text[]", "text <@ text[]"),
		("SELECT id FROM elements WHERE 1 @> ints", "integer @> integer[]"),
		("SELECT id FROM elements WHERE ints @> id", "integer[] @> integer"),
		("SELECT id FROM elements WHERE ints && (id + 1)", "integer[] && integer"),
		("SELECT id FROM elements WHERE ints @> (SELECT id FROM elements)", "integer[] @> integer"),
	] {
		let (code, text) = prepare(&mut stream, sql).await.expect_err(sql);
		assert_eq!(code, "42883", "{sql}");
		assert_eq!(text, format!("operator does not exist: {message}"), "{sql}");
	}
	// A simple query is refused by the same types as it runs.
	for (sql, message) in [
		("SELECT 1 @> NULL::int[]", "integer @> integer[]"),
		("SELECT id FROM elements WHERE true && ints", "boolean && integer[]"),
	] {
		let error = query_all(&mut stream, sql).await.err().unwrap_or_else(|| panic!("{sql}"));
		assert_eq!(error, format!("operator does not exist: {message}"), "{sql}");
	}
	shutdown.cancel();
}

/// The kinds of statement the engine analyses when it parses them, each as a template in which
/// `{p}` is a predicate: the SELECT and the writes that read one in their `WHERE`, `SET`,
/// `RETURNING` and `ON CONFLICT`, an `INSERT` whose rows are a SELECT, and an `EXPLAIN`.
const PARSED_KINDS: &[(&str, &str)] = &[
	("select", "SELECT id FROM elements WHERE {p}"),
	("select list", "SELECT {p} FROM elements"),
	("update where", "UPDATE elements SET id = id WHERE {p}"),
	("update set", "UPDATE elements SET id = CASE WHEN {p} THEN 1 ELSE 2 END"),
	("update returning", "UPDATE elements SET id = id RETURNING {p}"),
	("delete where", "DELETE FROM elements WHERE {p}"),
	("delete returning", "DELETE FROM elements WHERE id = 0 RETURNING {p}"),
	("insert returning", "INSERT INTO elements (id) VALUES (1) RETURNING {p}"),
	(
		"insert on conflict where",
		"INSERT INTO elements (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 2 WHERE {p}",
	),
	(
		"insert on conflict set",
		"INSERT INTO elements (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = CASE WHEN {p} THEN 1 ELSE 2 END",
	),
	("insert select", "INSERT INTO elements (id) SELECT id FROM elements WHERE {p}"),
	("explain", "EXPLAIN SELECT id FROM elements WHERE {p}"),
];

/// The columns of the table the predicates are over.
const COLUMNS: &[&str] = &["ints", "names", "j", "r", "n", "nm", "ts", "u", "flag", "amount"];

/// The columns of the table an `ON CONFLICT` clause names are ambiguous with the row it excludes
/// unless they are qualified, as PostgreSQL requires.
fn predicate(kind: &str, text: &str) -> String {
	if !kind.starts_with("insert on conflict") {
		return text.to_string();
	}
	text.split(' ')
		.map(|token| {
			if COLUMNS.contains(&token) {
				format!("elements.{token}")
			} else {
				token.to_string()
			}
		})
		.collect::<Vec<_>>()
		.join(" ")
}

#[tokio::test]
async fn the_types_a_client_declared_decide_the_operators_of_every_kind_of_statement_it_prepares() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE elements (id int primary key, ints int[], names text[])").await;
	let (int_array, text_array) = (1007, 1009);

	for (kind, template) in PARSED_KINDS {
		for symbol in ["@>", "<@", "&&"] {
			let against_column =
				template.replace("{p}", &predicate(kind, &format!("ints {symbol} $1")));
			let between_parameters = template.replace("{p}", &format!("$1 {symbol} $2"));
			// A parameter the client declared as an array of another element type is refused,
			// as the cast to it would be, and one of the column's type, or left open, is not.
			let (code, message) = prepare_declaring(&mut stream, &against_column, &[text_array])
				.await
				.expect_err(&format!("{kind}: {against_column}"));
			assert_eq!(code, "42883", "{kind} {symbol}");
			assert_eq!(
				message,
				format!("operator does not exist: integer[] {symbol} text[]"),
				"{kind} {symbol}"
			);
			for declared in [vec![int_array], vec![0], vec![]] {
				prepare_declaring(&mut stream, &against_column, &declared).await.unwrap_or_else(
					|(code, text)| panic!("{kind} {symbol} {declared:?}: {code} {text}"),
				);
			}
			// Two parameters have no type to give each other unless the client declared one.
			for declared in [vec![], vec![0, 0]] {
				let (code, message) =
					prepare_declaring(&mut stream, &between_parameters, &declared)
						.await
						.expect_err(&format!("{kind}: {between_parameters}"));
				assert_eq!(code, "42725", "{kind} {symbol} {declared:?}");
				assert_eq!(
					message,
					format!("operator is not unique: unknown {symbol} unknown"),
					"{kind} {symbol}"
				);
			}
			for declared in [vec![int_array, int_array], vec![text_array, 0], vec![0, int_array]] {
				prepare_declaring(&mut stream, &between_parameters, &declared)
					.await
					.unwrap_or_else(|(code, text)| {
						panic!("{kind} {symbol} {declared:?}: {code} {text}")
					});
			}
			let (code, message) =
				prepare_declaring(&mut stream, &between_parameters, &[int_array, text_array])
					.await
					.expect_err(&format!("{kind}: {between_parameters}"));
			assert_eq!(code, "42883", "{kind} {symbol}");
			assert_eq!(
				message,
				format!("operator does not exist: integer[] {symbol} text[]"),
				"{kind} {symbol}"
			);
		}
	}
	shutdown.cancel();
}

/// The kinds of statement that carry a SELECT the statement's own analysis does not read, which
/// have no parameters of their own.
const CARRIED_KINDS: &[(&str, &str)] = &[
	("copy out", "COPY (SELECT id FROM elements WHERE {p}) TO STDOUT"),
	("create view", "CREATE VIEW carried_{n} AS SELECT id FROM elements WHERE {p}"),
];

#[tokio::test]
async fn the_types_of_the_columns_decide_the_operators_of_every_kind_of_statement_it_runs() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE elements (id int primary key, ints int[], names text[])").await;

	// A statement sent as a simple query is analysed by the types of its columns before it runs,
	// whatever its kind: PostgreSQL refuses each of these with `42883` before any row is read.
	for (n, (kind, template)) in PARSED_KINDS.iter().chain(CARRIED_KINDS).enumerate() {
		for symbol in ["@>", "<@", "&&"] {
			let sql = template
				.replace("{p}", &predicate(kind, &format!("ints {symbol} names")))
				.replace("{n}", &n.to_string());
			let error = query_all(&mut stream, &sql)
				.await
				.err()
				.unwrap_or_else(|| panic!("{kind}: {sql} was not refused"));
			assert_eq!(
				error,
				format!("operator does not exist: integer[] {symbol} text[]"),
				"{kind}: {sql}"
			);
		}
	}
	// PostgreSQL analyses the query of a `COPY` or a `CREATE VIEW` when it runs the statement. A
	// statement run from a prepared one is not analysed by the types of its columns, so it is
	// refused when it is parsed, with the error PostgreSQL gives when it runs it.
	for (n, (kind, template)) in CARRIED_KINDS.iter().enumerate() {
		let sql = template.replace("{p}", "ints @> names").replace("{n}", &n.to_string());
		let (code, message) =
			prepare(&mut stream, &sql).await.expect_err(&format!("{kind}: {sql}"));
		assert_eq!(
			(code.as_str(), message.as_str()),
			("42883", "operator does not exist: integer[] @> text[]")
		);
	}
	// The same statements over columns of one type are not refused.
	for (n, (_, template)) in CARRIED_KINDS.iter().enumerate() {
		let sql = template.replace("{p}", "ints @> ints").replace("{n}", &format!("ok{n}"));
		prepare(&mut stream, &sql)
			.await
			.unwrap_or_else(|(code, text)| panic!("{sql}: {code} {text}"));
	}
	assert_eq!(
		query_all(&mut stream, "SELECT id FROM elements WHERE ints @> ints").await.map(|r| r.len()),
		Ok(1)
	);
	shutdown.cancel();
}

#[tokio::test]
async fn the_types_declared_for_a_sql_level_prepared_statement_decide_its_operators() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE elements (id int primary key, ints int[], names text[])").await;

	// `EXECUTE` casts each argument to the type the `PREPARE` declared, so the statement it runs is
	// analysed with it, whatever its kind.
	for (declared, statement) in [
		("text[]", "SELECT id FROM elements WHERE ints @> $1"),
		("text[]", "UPDATE elements SET id = id WHERE ints @> $1"),
		("text[]", "DELETE FROM elements WHERE ints @> $1"),
		("text[]", "INSERT INTO elements (id) SELECT id FROM elements WHERE ints @> $1"),
	] {
		run(&mut stream, &format!("PREPARE refused ({declared}) AS {statement}")).await;
		let error = query_all(&mut stream, "EXECUTE refused('{a}')")
			.await
			.err()
			.unwrap_or_else(|| panic!("{statement} was not refused"));
		assert_eq!(error, "operator does not exist: integer[] @> text[]", "{statement}");
		run(&mut stream, "DEALLOCATE refused").await;
	}
	// Arguments of the declared types are not refused by the analysis. The engine does not run an
	// array operator over a literal, so what these statements answer is the refusal of that, never
	// the one of the operator.
	run(&mut stream, "PREPARE accepted (int[]) AS SELECT id FROM elements WHERE ints @> $1").await;
	run(&mut stream, "PREPARE typed (int[], int[]) AS SELECT id FROM elements WHERE $1 @> $2")
		.await;
	for execute in ["EXECUTE accepted('{1}')", "EXECUTE typed('{1}', '{1}')"] {
		if let Err(error) = query_all(&mut stream, execute).await {
			assert!(!error.starts_with("operator "), "{execute}: {error}");
		}
	}
	// Parameters that were declared no type are `unknown` to the statement they make.
	run(&mut stream, "PREPARE open AS SELECT id FROM elements WHERE $1 @> $2").await;
	let error = query_all(&mut stream, "EXECUTE open('{1}', '{1}')").await.err().expect("refused");
	assert_eq!(error, "operator is not unique: unknown @> unknown");
	shutdown.cancel();
}

#[tokio::test]
async fn the_types_of_the_parameters_are_announced_alike_for_every_kind_of_statement_that_reads_one()
 {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(&mut stream, "CREATE TABLE elements (id int primary key, ints int[], names text[])").await;
	let (int4, int8) = (23, 20);

	// A parameter compared with, assigned to or inserted in a column is announced as the type of
	// the column unless the client declared its own, which is kept.
	for (kind, sql) in [
		("select", "SELECT id FROM elements WHERE id = $1"),
		("update where", "UPDATE elements SET id = id WHERE id = $1"),
		("update set", "UPDATE elements SET id = $1"),
		("delete where", "DELETE FROM elements WHERE id = $1"),
		("insert values", "INSERT INTO elements (id) VALUES ($1)"),
	] {
		assert_eq!(
			prepare_declaring(&mut stream, sql, &[]).await.expect(sql),
			vec![int4],
			"{kind}"
		);
		assert_eq!(
			prepare_declaring(&mut stream, sql, &[int8]).await.expect(sql),
			vec![int8],
			"{kind}"
		);
	}
	for (kind, sql) in [
		("insert select", "INSERT INTO elements (id) SELECT id FROM elements WHERE id = $1"),
		("explain", "EXPLAIN SELECT id FROM elements WHERE id = $1"),
	] {
		assert_eq!(
			prepare_declaring(&mut stream, sql, &[int8]).await.expect(sql),
			vec![int8],
			"{kind}"
		);
		assert_eq!(
			prepare_declaring(&mut stream, sql, &[]).await.expect(sql),
			vec![int4],
			"{kind} undeclared"
		);
	}
	// A parameter an array operator compares with an array column is announced as the type of the
	// column, in every kind of statement that reads one.
	for (kind, template) in PARSED_KINDS {
		for symbol in ["@>", "&&"] {
			let sql = template.replace("{p}", &predicate(kind, &format!("ints {symbol} $1")));
			assert_eq!(
				prepare_declaring(&mut stream, &sql, &[]).await.expect(&sql),
				vec![1007],
				"{kind} {symbol}"
			);
		}
	}
	shutdown.cancel();
}

/// A parameter the client leaves open beside one it declared is announced as the declared one's
/// type, in either position, and runs with a value of that type: the second parameter of each
/// statement is handed the text of an array, a range or a document, which is decoded as the type
/// the statement announced for it.
#[tokio::test]
async fn a_parameter_beside_a_declared_one_is_announced_with_its_type_and_runs_with_a_value_of_it()
{
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	let (int_array, text_array, int4range, jsonb) = (1007, 1009, 3904, 3802);
	for (sql, declared, announced, values, answer) in [
		("SELECT $1 @> $2", [int_array, 0], [int_array, int_array], ["{1,2,3}", "{1,2}"], "t"),
		("SELECT $1 @> $2", [0, int_array], [int_array, int_array], ["{1,2,3}", "{1,4}"], "f"),
		("SELECT $1 <@ $2", [int_array, 0], [int_array, int_array], ["{1,2}", "{1,2,3}"], "t"),
		("SELECT $1 <@ $2", [0, int_array], [int_array, int_array], ["{1,4}", "{1,2,3}"], "f"),
		("SELECT $1 && $2", [int_array, 0], [int_array, int_array], ["{1,2}", "{2,3}"], "t"),
		("SELECT $1 && $2", [0, int_array], [int_array, int_array], ["{1,2}", "{3,4}"], "f"),
		("SELECT $1 @> $2", [text_array, 0], [text_array, text_array], ["{a,b}", "{a}"], "t"),
		("SELECT $1 && $2", [0, text_array], [text_array, text_array], ["{a,b}", "{c}"], "f"),
		("SELECT $2 @> $1", [text_array, 0], [text_array, text_array], ["{a}", "{a,b}"], "t"),
	] {
		let got = prepare_declaring(&mut stream, sql, &declared)
			.await
			.unwrap_or_else(|(code, message)| panic!("{sql} {declared:?}: {code} {message}"));
		assert_eq!(got, announced, "{sql} {declared:?}");
		let rows =
			extended(&mut stream, sql, &[(declared[0], values[0]), (declared[1], values[1])]).await;
		assert_eq!(rows.rows, cells(&[&[answer]]), "{sql} {declared:?} {values:?}");
	}
	// Ranges and documents are announced as PostgreSQL announces them, except that the open
	// parameter beside a `jsonb` one is announced as `json`. The engine does not run the
	// operators of ranges or of documents between two parameters, and refuses them when the
	// statement runs.
	for (sql, declared, announced) in [
		("SELECT $1 @> $2", [int4range, 0], [int4range, int4range]),
		("SELECT $1 <@ $2", [0, int4range], [int4range, int4range]),
		("SELECT $2 <@ $1", [int4range, 0], [int4range, int4range]),
		("SELECT $1 @> $2", [jsonb, 0], [jsonb, 114]),
		("SELECT $1 <@ $2", [0, jsonb], [114, jsonb]),
	] {
		let got = prepare_declaring(&mut stream, sql, &declared)
			.await
			.unwrap_or_else(|(code, message)| panic!("{sql} {declared:?}: {code} {message}"));
		assert_eq!(got, announced, "{sql} {declared:?}");
	}
	shutdown.cancel();
}

/// What PostgreSQL 18.4 announces for the parameters of a predicate, and what it refuses, in every
/// kind of statement of [`PARSED_KINDS`] (it answers alike in all of them): each line is the OIDs
/// the client declared (`-` for none), the predicate, and `ok` with the OIDs of the parameters it
/// announces or `err` with its SQLSTATE and message. The predicates are the operators `@> <@ && =
/// <> < >=` between two parameters, one declared as each class of type, in both positions, and
/// between a parameter and each class of column, declared as its type, as another, as unspecified
/// and not at all; and the other predicates that give a parameter the type of its peer (`BETWEEN`,
/// `IN`, `= ANY`, `LIKE`, `||`, `+`, `IS DISTINCT FROM`, `coalesce`, `CASE`), between two
/// parameters and beside each class of column.
const PARAMETER_TYPES: &str = include_str!("parameter_types_matrix.txt");

/// The `int4range` OID.
const INT4RANGE: i32 = 3904;

/// Whether `got` is `expected` but for `jsonb` and `jsonb[]` parameters, which the description of
/// a statement's parameters announces as `json` and `json[]`: the type of a parameter is one of the
/// types the engine tells apart, and it has a single JSON type.
fn differs_by_jsonb_only(expected: &[i32], got: &[i32]) -> bool {
	expected.len() == got.len()
		&& expected.iter().zip(got).all(|(expected, got)| {
			expected == got || [(3802, 114), (3807, 199)].contains(&(*expected, *got))
		})
}

/// Why a cell of [`PARAMETER_TYPES`] is answered differently here: the cells in the two classes
/// below are the only ones that are, among the cells of the operators that check their operands.
fn explanation(
	text: &str,
	declared: &[i32],
	expected: Option<&[i32]>,
	got: Option<&[i32]>,
) -> Option<&'static str> {
	// The engine has no lowering of `&&` between a range parameter and another parameter: it is
	// refused when the statement is lowered, and a SELECT is announced with the open parameter
	// as text.
	if text.contains(" && ") && declared.contains(&INT4RANGE) {
		return Some("range overlap over parameters");
	}
	match (expected, got) {
		(Some(expected), Some(got)) if differs_by_jsonb_only(expected, got) => {
			Some("jsonb parameter announced as json")
		}
		_ => None,
	}
}

#[tokio::test]
async fn the_parameters_of_every_kind_of_statement_are_typed_as_postgresql_types_them() {
	let (addr, shutdown) = start_server().await;
	let mut stream = connect(addr).await;
	run(
		&mut stream,
		"CREATE TABLE elements (id int primary key, ints int[], names text[], j jsonb, \
		 r int4range, n int4, nm text, ts timestamptz, u uuid, flag boolean, amount numeric)",
	)
	.await;
	let mut unexplained: Vec<String> = Vec::new();
	let mut explained: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
	let (mut compared, mut not_modelled) = (0, 0);
	for line in PARAMETER_TYPES.lines() {
		let mut fields = line.split('\t');
		let (declared, text, expected) = (
			fields.next().expect("declared"),
			fields.next().expect("predicate"),
			fields.next().expect("answer"),
		);
		let declared: Vec<i32> = if declared == "-" {
			Vec::new()
		} else {
			declared.split(',').map(|oid| oid.parse().expect("an OID")).collect()
		};
		let types = |list: &str| -> Vec<i32> {
			list.split(',')
				.filter(|oid| !oid.is_empty())
				.map(|oid| oid.parse().expect("an OID"))
				.collect()
		};
		let expected_types = expected.strip_prefix("ok ").map(types);
		let containment =
			["@>", "<@", "&&"].iter().any(|symbol| text.contains(&format!(" {symbol} ")));
		for (kind, template) in PARSED_KINDS {
			let sql = template.replace("{p}", &predicate(kind, text));
			let cell = format!("{kind}: {declared:?} {text}");
			let got = prepare_declaring(&mut stream, &sql, &declared).await;
			let difference = match (&expected_types, &got) {
				(Some(expected), Ok(got)) => {
					compared += 1;
					(expected != got)
						.then(|| format!("{cell}: PostgreSQL {expected:?}, here {got:?}"))
				}
				(Some(expected), Err((code, message))) => {
					compared += 1;
					Some(format!("{cell}: PostgreSQL {expected:?}, here refused {code} {message}"))
				}
				(None, Err((code, message))) => {
					compared += 1;
					let want = expected.strip_prefix("err ").expect("an answer");
					(want != format!("{code} {message}"))
						.then(|| format!("{cell}: PostgreSQL [{want}], here {code} {message}"))
				}
				(None, Ok(got)) => {
					// The operators other than the three do not check the types of their operands.
					if containment {
						compared += 1;
						Some(format!("{cell}: PostgreSQL [{expected}], here accepted {got:?}"))
					} else {
						not_modelled += 1;
						None
					}
				}
			};
			if let Some(difference) = difference {
				match explanation(
					text,
					&declared,
					expected_types.as_deref(),
					got.as_ref().ok().map(Vec::as_slice),
				) {
					Some(reason) => *explained.entry(reason).or_default() += 1,
					None => unexplained.push(difference),
				}
			}
		}
	}
	shutdown.cancel();
	assert!(
		unexplained.is_empty(),
		"{} of {compared} cells differ for no reason known ({not_modelled} refusals by operators \
		 that do not check their operands are not compared):\n{}",
		unexplained.len(),
		unexplained.join("\n")
	);
	// A reason no cell has any more is one to remove.
	assert_eq!(
		explained.keys().copied().collect::<Vec<_>>(),
		["jsonb parameter announced as json", "range overlap over parameters"],
		"{explained:?}"
	);
}
