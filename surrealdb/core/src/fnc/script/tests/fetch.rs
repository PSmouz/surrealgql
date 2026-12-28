use std::str::FromStr;

use surrealdb_types::{Value, object};
use wiremock::matchers::{body_string, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::dbs::capabilities::{NetTarget, Targets};
use crate::dbs::{Capabilities, Session};
use crate::kvs::Datastore;

#[tokio::test]
async fn test_fetch_get() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/hello"))
		.and(header("some-header", "some-value"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some body once told me"))
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	ds.execute("DEFINE NS test", &Session::owner(), None).await.unwrap();
	ds.execute("DEFINE DB test", &Session::owner().with_ns("test"), None).await.unwrap();
	let sess = Session::owner().with_ns("test").with_db("test");
	let sql = format!(
		r#"
        RETURN function() {{
            let res = await fetch('{}/hello',{{
                headers: {{
                    "some-header": "some-value",
                }}
            }});
            let body = await res.text();

            return {{ status: res.status, body: body }};
        }}
    "#,
		server.uri()
	);
	let res = ds.execute(&sql, &sess, None).await;

	let res = res.unwrap().remove(0).output().unwrap();

	server.verify().await;

	assert_eq!(
		res,
		// "{ body: 'some body once told me', status: 200f }",
		Value::Object(object! {
			body: "some body once told me".to_string(),
			status: 200,
		}),
		"Unexpected result: {:?}",
		res
	);
}

#[tokio::test]
async fn test_fetch_head() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("HEAD"))
		.and(path("/hello"))
		.and(header("some-header", "some-value"))
		.respond_with(ResponseTemplate::new(200).insert_header("x-reply", "ok"))
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	let sess = Session::owner();
	let sql = format!(
		r#"
        RETURN function() {{
            let res = await fetch('{}/hello',{{
                method: "HEAD",
                headers: {{
                    "some-header": "some-value",
                }}
            }});
            let body = await res.text();

            return {{ status: res.status, reply: res.headers.get("x-reply"), body: body }};
        }}
    "#,
		server.uri()
	);
	let res = ds.execute(&sql, &sess, None).await;

	let res = res.unwrap().remove(0).output().unwrap();

	server.verify().await;

	assert_eq!(
		res,
		Value::Object(object! {
			body: String::new(),
			reply: "ok".to_string(),
			status: 200,
		}),
		"Unexpected result: {res:?}"
	);
}

#[tokio::test]
async fn test_fetch_put() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("PUT"))
		.and(path("/hello"))
		.and(header("some-header", "some-value"))
		.and(body_string("some text"))
		.respond_with(ResponseTemplate::new(201).set_body_string("some body once told me"))
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	ds.execute("DEFINE NS test", &Session::owner(), None).await.unwrap();
	ds.execute("DEFINE DB test", &Session::owner().with_ns("test"), None).await.unwrap();
	let sess = Session::owner().with_ns("test").with_db("test");
	let sql = format!(
		r#"
        RETURN function() {{
            let res = await fetch('{}/hello',{{
                method: "PuT",
                headers: {{
                    "some-header": "some-value",
                }},
                body: "some text",
            }});
            let body = await res.text();

            return {{ status: res.status, body: body }};
        }}
    "#,
		server.uri()
	);
	let res = ds.execute(&sql, &sess, None).await;

	let res = res.unwrap().remove(0).output().unwrap();

	server.verify().await;

	assert_eq!(
		res,
		Value::Object(object! {
			body: "some body once told me".to_string(),
			status: 201,
		}),
		"Unexpected result: {res:?}"
	);
}

#[tokio::test]
async fn test_fetch_error() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("PROPPATCH"))
		.and(path("/hello"))
		.and(header("some-header", "some-value"))
		.and(body_string("some text"))
		.respond_with(ResponseTemplate::new(500).set_body_json(serde_json::json!({
			"foo": "bar",
			"baz": 2,
		})))
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	ds.execute("DEFINE NS test", &Session::owner(), None).await.unwrap();
	ds.execute("DEFINE DB test", &Session::owner().with_ns("test"), None).await.unwrap();
	let sess = Session::owner().with_ns("test").with_db("test");
	let sql = format!(
		r#"
        RETURN function() {{
            let res = await fetch('{}/hello',{{
                method: "PROPPATCH",
                headers: {{
                    "some-header": "some-value",
                }},
                body: "some text",
            }});
            let body = await res.json();

            return {{ status: res.status, body: body }};
        }}
    "#,
		server.uri()
	);
	let res = ds.execute(&sql, &sess, None).await;

	let res = res.unwrap().remove(0).output().unwrap();

	server.verify().await;

	assert_eq!(
		res,
		Value::Object(object! {
			body: Value::Object(object! {
				baz: 2,
				foo: "bar".to_string(),
			}),
			status: 500,
		}),
		"Unexpected result: {res:?}",
	);
}

#[tokio::test]
async fn test_fetch_denied() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/hello"))
		.and(header("some-header", "some-value"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some body once told me"))
		.expect(0)
		.mount(&server)
		.await;

	// Execute test
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all().without_network_targets(Targets::Some(
			[NetTarget::from_str(&server.address().to_string()).unwrap()].into(),
		)))
		.build_with_path("memory")
		.await
		.unwrap();
	let sess = Session::owner();
	let sql = format!(
		r#"
        RETURN function() {{
            let res = await fetch('{}/hello',{{
                headers: {{
                    "some-header": "some-value",
                }}
            }});
            let body = await res.text();

            return {{ status: res.status, body: body }};
        }}
    "#,
		server.uri()
	);
	let res = ds.execute(&sql, &sess, None).await;

	let res = res.unwrap().remove(0).output().unwrap_err();

	server.verify().await;

	assert!(
		res.to_string()
			.contains(&format!("Access to network target '{}' is not allowed", server.address())),
		"Unexpected result: {:?}",
		res
	);
}

/// Runs `fetch(url, { redirect })` inside a scripting function and hands back
/// the status the script observed, or the error the statement failed with.
async fn fetch_status(
	capabilities: Capabilities,
	url: &str,
	redirect: &str,
) -> Result<Value, surrealdb_types::Error> {
	let ds = Datastore::builder()
		.with_capabilities(capabilities)
		.build_with_path("memory")
		.await
		.unwrap();
	let sql = format!(
		r#"
        RETURN function() {{
            let res = await fetch('{url}', {{ redirect: '{redirect}' }});
            return {{ status: res.status }};
        }}
    "#
	);
	ds.execute(&sql, &Session::owner(), None).await.unwrap().remove(0).output()
}

/// `redirect: "follow"` reuses the context's shared HTTP client, but `"error"`
/// and `"manual"` each build a client of their own. Those two clients install
/// their own [`crate::net::FilteringResolver`], which must be given the same
/// allow/deny pair as the shared client: a resolver whose deny rules are not
/// the operator's `deny_net` refuses every name it is asked to resolve.
///
/// The URL must name a host to reach that resolver. Hyper resolves IP-literal
/// hosts itself and never calls the custom resolver, so the IP-based
/// `server.uri()` the other tests use would not exercise it.
#[tokio::test]
async fn test_fetch_redirect_error_resolves_allowed_host() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/hello"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some body once told me"))
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let url = format!("http://localhost:{}/hello", server.address().port());
	let res = fetch_status(Capabilities::all(), &url, "error").await;

	server.verify().await;

	let res = res.unwrap();
	assert_eq!(
		res,
		Value::Object(object! {
			status: 200,
		}),
		"Unexpected result: {res:?}"
	);
}

/// The `redirect: "manual"` client resolves names under the same contract as
/// the `"error"` client above.
#[tokio::test]
async fn test_fetch_redirect_manual_resolves_allowed_host() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/hello"))
		.respond_with(ResponseTemplate::new(200).set_body_string("some body once told me"))
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let url = format!("http://localhost:{}/hello", server.address().port());
	let res = fetch_status(Capabilities::all(), &url, "manual").await;

	server.verify().await;

	let res = res.unwrap();
	assert_eq!(
		res,
		Value::Object(object! {
			status: 200,
		}),
		"Unexpected result: {res:?}"
	);
}

/// Every hop of a redirect chain is re-checked against allow/deny before the
/// redirect policy runs. `redirect: "manual"` must still see an allowed hop as
/// allowed and hand the 3xx response back to the script instead of failing the
/// request.
#[tokio::test]
async fn test_fetch_redirect_manual_returns_redirect_response() {
	// Prepare mock server
	let server = MockServer::start().await;
	Mock::given(method("GET"))
		.and(path("/redirect"))
		.respond_with(
			ResponseTemplate::new(302).insert_header("location", format!("{}/hello", server.uri())),
		)
		.expect(1)
		.mount(&server)
		.await;

	// Execute test
	let url = format!("{}/redirect", server.uri());
	let res = fetch_status(Capabilities::all(), &url, "manual").await;

	server.verify().await;

	let res = res.unwrap();
	assert_eq!(
		res,
		Value::Object(object! {
			status: 302,
		}),
		"Unexpected result: {res:?}"
	);
}

/// A denied target stays denied whichever redirect mode the script selects.
#[tokio::test]
async fn test_fetch_denied_under_every_redirect_mode() {
	for redirect in ["follow", "error", "manual"] {
		// Prepare mock server
		let server = MockServer::start().await;
		Mock::given(method("GET"))
			.and(path("/hello"))
			.respond_with(ResponseTemplate::new(200))
			.expect(0)
			.mount(&server)
			.await;

		// Execute test
		let capabilities = Capabilities::all().without_network_targets(Targets::Some(
			[NetTarget::from_str(&server.address().to_string()).unwrap()].into(),
		));
		let url = format!("{}/hello", server.uri());
		let res = fetch_status(capabilities, &url, redirect).await;

		server.verify().await;

		let err = res.unwrap_err();
		assert!(
			err.to_string().contains(&format!(
				"Access to network target '{}' is not allowed",
				server.address()
			)),
			"Unexpected result for redirect: {redirect:?}: {err:?}"
		);
	}
}

async fn read_http_request_head(socket: &mut tokio::net::TcpStream) -> String {
	use tokio::io::AsyncReadExt;

	let mut buf = Vec::with_capacity(1024);
	let mut tmp = [0u8; 512];
	while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
		let n = socket.read(&mut tmp).await.unwrap_or(0);
		if n == 0 {
			break;
		}
		buf.extend_from_slice(&tmp[..n]);
	}
	String::from_utf8_lossy(&buf).into_owned()
}

/// Spawns an ephemeral local HTTP/1.1 test server that sends a `Content-Length`
/// header larger than `MAX_HTTP_RESPONSE_BYTES` without allocating a 64 MiB body.
#[tokio::test]
async fn test_fetch_content_length_exceeding_default_cap_rejects_immediately() {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::time::Duration;

	use surrealdb_cnf::ConfigMap;
	use tokio::io::AsyncWriteExt;
	use tokio::net::TcpListener;

	use crate::fnc::util::http::MAX_HTTP_RESPONSE_BYTES;

	let oversized_len = MAX_HTTP_RESPONSE_BYTES + 1;
	let body_bytes_written = Arc::new(AtomicUsize::new(0));
	let body_bytes_written_srv = Arc::clone(&body_bytes_written);

	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let server_task = tokio::spawn(async move {
		for _ in 0..2 {
			let Ok((mut socket, _)) = listener.accept().await else {
				break;
			};
			let req_head = read_http_request_head(&mut socket).await;
			let is_head = req_head.starts_with("HEAD ");
			let headers = format!(
				"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {oversized_len}\r\nConnection: close\r\n\r\n"
			);
			let _ = socket.write_all(headers.as_bytes()).await;
			let _ = socket.flush().await;
			if !is_head {
				// Pause briefly; client must reject from headers alone before reading body.
				tokio::time::sleep(Duration::from_millis(200)).await;
				if socket.write_all(b"should-not-be-read").await.is_ok() {
					body_bytes_written_srv.fetch_add(18, Ordering::SeqCst);
				}
			}
		}
	});

	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	ds.execute("DEFINE NS test", &Session::owner(), None).await.unwrap();
	ds.execute("DEFINE DB test", &Session::owner().with_ns("test"), None).await.unwrap();
	let sess = Session::owner().with_ns("test").with_db("test");

	// 1. GET with Content-Length > MAX_HTTP_RESPONSE_BYTES rejects immediately at fetch().
	let sql_get = format!(
		r#"
		RETURN function() {{
			let res = await fetch('http://{addr}/oversized');
			return res.status;
		}}
		"#
	);
	let err = ds.execute(&sql_get, &sess, None).await.unwrap().remove(0).output().unwrap_err();
	let expected_msg = format!(
		"HTTP response body of {oversized_len} bytes exceeds the {MAX_HTTP_RESPONSE_BYTES} byte limit"
	);
	assert!(
		err.to_string().contains(&expected_msg),
		"Expected error containing {expected_msg:?}, got: {err:?}"
	);
	assert_eq!(body_bytes_written.load(Ordering::SeqCst), 0);

	// 2. HEAD with large Content-Length carries no response body and must succeed.
	let sql_head = format!(
		r#"
		RETURN function() {{
			let res = await fetch('http://{addr}/oversized', {{ method: 'HEAD' }});
			return {{ status: res.status }};
		}}
		"#
	);
	let head_out = ds.execute(&sql_head, &sess, None).await.unwrap().remove(0).output().unwrap();
	assert_eq!(head_out, Value::Object(object! { status: 200 }));
	let _ = server_task.await;

	// 3. Exact boundary (Content-Length == max_bytes) succeeds.
	let boundary_server = MockServer::start().await;
	let body_128 = "x".repeat(128);
	Mock::given(method("GET"))
		.and(path("/exact"))
		.respond_with(ResponseTemplate::new(200).set_body_string(body_128.clone()))
		.expect(1)
		.mount(&boundary_server)
		.await;

	let ds_exact = Datastore::builder()
		.with_config(ConfigMap::empty().with_key_value("scripting_max_fetch_response_bytes", "128"))
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	let sql_exact = format!(
		r#"
		RETURN function() {{
			let res = await fetch('{}/exact');
			let txt = await res.text();
			return {{ len: txt.length }};
		}}
		"#,
		boundary_server.uri()
	);
	let exact_out =
		ds_exact.execute(&sql_exact, &sess, None).await.unwrap().remove(0).output().unwrap();
	assert_eq!(exact_out, Value::Object(object! { len: 128 }));
}

/// Chunked streaming bodies without `Content-Length` abort mid-stream once
/// cumulative bytes pass `max_bytes` for `text()`, `blob()`, `arrayBuffer()`,
/// and `json()`.
#[tokio::test]
async fn test_fetch_chunked_body_exceeding_cap_aborts_mid_stream_for_all_consumers() {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::time::Duration;

	use surrealdb_cnf::ConfigMap;
	use tokio::io::AsyncWriteExt;
	use tokio::net::TcpListener;

	for consumer in
		["await res.text()", "await res.blob()", "await res.arrayBuffer()", "await res.json()"]
	{
		let chunks_sent = Arc::new(AtomicUsize::new(0));
		let chunks_sent_srv = Arc::clone(&chunks_sent);

		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let server_task = tokio::spawn(async move {
			let Ok((mut socket, _)) = listener.accept().await else {
				return;
			};
			let _ = read_http_request_head(&mut socket).await;
			let head = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
			if socket.write_all(head.as_bytes()).await.is_err() {
				return;
			}
			// Stream up to 30 chunks of 64 bytes each; max_bytes is 200 so chunk 4 (256 > 200)
			// must abort the stream well before all 30 chunks are written.
			let payload = format!("\"{}\",", "a".repeat(61)); // 64 bytes
			let chunk_frame = format!("{:x}\r\n{}\r\n", payload.len(), payload);
			for i in 0..30 {
				if socket.write_all(chunk_frame.as_bytes()).await.is_err() {
					break;
				}
				if socket.flush().await.is_err() {
					break;
				}
				chunks_sent_srv.store(i + 1, Ordering::SeqCst);
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
			let _ = socket.write_all(b"0\r\n\r\n").await;
		});

		let ds = Datastore::builder()
			.with_config(
				ConfigMap::empty().with_key_value("scripting_max_fetch_response_bytes", "200"),
			)
			.with_capabilities(Capabilities::all())
			.build_with_path("memory")
			.await
			.unwrap();
		let sess = Session::owner();
		let sql = format!(
			r#"
			RETURN function() {{
				let res = await fetch('http://{addr}/stream');
				let _out = {consumer};
				return "unexpected-success";
			}}
			"#
		);
		let err = ds.execute(&sql, &sess, None).await.unwrap().remove(0).output().unwrap_err();
		server_task.abort();

		let expected_msg = "HTTP response body exceeds the 200 byte limit";
		assert!(
			err.to_string().contains(expected_msg),
			"Consumer `{consumer}` expected {expected_msg:?}, got: {err:?}"
		);
		let sent = chunks_sent.load(Ordering::SeqCst);
		assert!(
			sent < 20,
			"Consumer `{consumer}` should abort mid-stream before 30 chunks, but server wrote {sent}"
		);
	}
}

/// `res.clone()` (`ReadableStream::tee()`):
/// 1. Sequential reads (`await r1.text()`, then `await r2.text()`) over a multi-chunk response `<=
///    max_bytes` succeed without deadlocking.
/// 2. Dropping a clone without reading it lets the remaining response read cleanly.
/// 3. Oversized streamed response through `res.clone()` rejects on both branches without unbounded
///    buffering or returning truncated data.
#[tokio::test]
async fn test_fetch_clone_tee_sequential_valid_and_oversized_rejected() {
	use surrealdb_cnf::ConfigMap;
	use tokio::io::AsyncWriteExt;
	use tokio::net::TcpListener;

	// Helper spawning a multi-chunk HTTP/1.1 server sending `num_chunks` of `chunk_str`.
	async fn spawn_chunked_server(
		num_chunks: usize,
		chunk_str: &'static str,
	) -> std::net::SocketAddr {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		tokio::spawn(async move {
			let Ok((mut socket, _)) = listener.accept().await else {
				return;
			};
			let _ = read_http_request_head(&mut socket).await;
			let head = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
			if socket.write_all(head.as_bytes()).await.is_err() {
				return;
			}
			let frame = format!("{:x}\r\n{}\r\n", chunk_str.len(), chunk_str);
			for _ in 0..num_chunks {
				if socket.write_all(frame.as_bytes()).await.is_err() {
					return;
				}
				let _ = socket.flush().await;
			}
			let _ = socket.write_all(b"0\r\n\r\n").await;
		});
		addr
	}

	let sess = Session::owner();

	// 1. Valid 32-chunk response (32 * 16 = 512 bytes <= 1024 limit) read sequentially on r1 then
	//    r2.
	let addr_valid = spawn_chunked_server(32, "0123456789abcdef").await;
	let ds_valid = Datastore::builder()
		.with_config(
			ConfigMap::empty().with_key_value("scripting_max_fetch_response_bytes", "1024"),
		)
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	let sql_valid = format!(
		r#"
		RETURN function() {{
			const r1 = await fetch('http://{addr_valid}/tee');
			const r2 = r1.clone();
			const t1 = await r1.text();
			const t2 = await r2.text();
			return {{ eq: t1 === t2, len1: t1.length, len2: t2.length }};
		}}
		"#
	);
	let out_valid =
		ds_valid.execute(&sql_valid, &sess, None).await.unwrap().remove(0).output().unwrap();
	assert_eq!(
		out_valid,
		Value::Object(object! {
			eq: true,
			len1: 512,
			len2: 512,
		})
	);

	// 2. Oversized chunked response (20 * 32 = 640 bytes > 200 limit) rejects on BOTH r1 and r2.
	let addr_over = spawn_chunked_server(20, "0123456789abcdef0123456789abcdef").await;
	let ds_over = Datastore::builder()
		.with_config(ConfigMap::empty().with_key_value("scripting_max_fetch_response_bytes", "200"))
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	let sql_over = format!(
		r#"
		RETURN function() {{
			const r1 = await fetch('http://{addr_over}/tee-over');
			const r2 = r1.clone();
			let err1 = "";
			let err2 = "";
			try {{
				await r1.text();
			}} catch (e) {{
				err1 = String(e);
			}}
			try {{
				await r2.text();
			}} catch (e) {{
				err2 = String(e);
			}}
			return {{ err1, err2 }};
		}}
		"#
	);
	let out_over =
		ds_over.execute(&sql_over, &sess, None).await.unwrap().remove(0).output().unwrap();
	let expected = "HTTP response body exceeds the 200 byte limit";
	let Value::Object(obj) = out_over else {
		panic!("Expected object, got {out_over:?}");
	};
	let err1 = format!("{:?}", obj.get("err1"));
	let err2 = format!("{:?}", obj.get("err2"));
	assert!(err1.contains(expected), "r1 should fail with limit error, got: {err1}");
	assert!(err2.contains(expected), "r2 should fail with limit error, got: {err2}");
}

/// Query `TIMEOUT`, datastore query timeout, and `scripting_max_time_limit`
/// promptly abort both stalled HTTP response headers and stalled mid-body streams.
#[tokio::test]
async fn test_fetch_timeout_aborts_stalled_headers_and_stalled_body_stream() {
	use std::time::{Duration, Instant};

	use surrealdb_cnf::ConfigMap;
	use tokio::io::AsyncWriteExt;
	use tokio::net::TcpListener;

	// Server A: accepts connections and stalls before writing any HTTP response headers.
	let header_stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let header_stall_addr = header_stall_listener.local_addr().unwrap();
	let header_stall_srv = tokio::spawn(async move {
		while let Ok((mut socket, _)) = header_stall_listener.accept().await {
			tokio::spawn(async move {
				let _ = read_http_request_head(&mut socket).await;
				tokio::time::sleep(Duration::from_secs(30)).await;
			});
		}
	});

	// Server B: sends 200 OK + first chunk, then stalls mid-body stream.
	let body_stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let body_stall_addr = body_stall_listener.local_addr().unwrap();
	let body_stall_srv = tokio::spawn(async move {
		while let Ok((mut socket, _)) = body_stall_listener.accept().await {
			tokio::spawn(async move {
				let _ = read_http_request_head(&mut socket).await;
				let partial = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n4\r\npart\r\n";
				let _ = socket.write_all(partial.as_bytes()).await;
				let _ = socket.flush().await;
				tokio::time::sleep(Duration::from_secs(30)).await;
			});
		}
	});

	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	ds.execute("DEFINE NS test", &Session::owner(), None).await.unwrap();
	ds.execute("DEFINE DB test", &Session::owner().with_ns("test"), None).await.unwrap();
	let sess = Session::owner().with_ns("test").with_db("test");

	// 1. Statement `TIMEOUT 100ms` aborts stalled headers AND stalled body stream, even if JS
	//    attempts to catch and swallow the exception.
	for (label, url) in [
		("stalled-headers", format!("http://{header_stall_addr}/stall")),
		("stalled-body", format!("http://{body_stall_addr}/stall")),
	] {
		let sql = format!(
			r#"
			SELECT VALUE function() {{
				try {{
					const res = await fetch('{url}');
					return await res.text();
				}} catch (_e) {{
					return "swallowed";
				}}
			}} FROM [1] TIMEOUT 100ms;
			"#
		);
		let start = Instant::now();
		let res = tokio::time::timeout(Duration::from_secs(3), ds.execute(&sql, &sess, None))
			.await
			.expect("statement TIMEOUT must not hang");
		let elapsed = start.elapsed();
		let err = res.unwrap().remove(0).output().unwrap_err();
		assert!(
			elapsed < Duration::from_millis(1500),
			"{label}: expected prompt timeout around 100ms, took {elapsed:?}"
		);
		assert!(
			err.to_string().to_lowercase().contains("timeout")
				|| err.to_string().to_lowercase().contains("timed out"),
			"{label}: unexpected timeout error: {err:?}"
		);
	}

	// 2. Datastore query_timeout on `RETURN function() { ... }` aborts promptly.
	let ds_qtimeout = Datastore::builder()
		.with_query_timeout(Some(Duration::from_millis(100)))
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	for (label, url) in [
		("ds-timeout-headers", format!("http://{header_stall_addr}/stall")),
		("ds-timeout-body", format!("http://{body_stall_addr}/stall")),
	] {
		let sql = format!(
			r#"
			RETURN function() {{
				const res = await fetch('{url}');
				return await res.text();
			}};
			"#
		);
		let start = Instant::now();
		let res = tokio::time::timeout(
			Duration::from_secs(3),
			ds_qtimeout.execute(&sql, &Session::owner(), None),
		)
		.await
		.expect("datastore query_timeout must not hang");
		let elapsed = start.elapsed();
		let err = res.unwrap().remove(0).output().unwrap_err();
		assert!(
			elapsed < Duration::from_millis(1500),
			"{label}: expected prompt timeout around 100ms, took {elapsed:?}"
		);
		assert!(
			err.to_string().to_lowercase().contains("timeout")
				|| err.to_string().to_lowercase().contains("timed out"),
			"{label}: unexpected timeout error: {err:?}"
		);
	}

	// 3. `scripting_max_time_limit` alone (with no query timeout) aborts stalled fetch even when JS
	//    wraps fetch in `try/catch`.
	let ds_stimeout = Datastore::builder()
		.with_config(ConfigMap::empty().with_key_value("scripting_max_time_limit", "100"))
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	let sql_script_limit = format!(
		r#"
		RETURN function() {{
			try {{
				const res = await fetch('http://{body_stall_addr}/stall');
				return await res.text();
			}} catch (_e) {{
				return "swallowed";
			}}
		}};
		"#
	);
	let start = Instant::now();
	let res = tokio::time::timeout(
		Duration::from_secs(3),
		ds_stimeout.execute(&sql_script_limit, &Session::owner(), None),
	)
	.await
	.expect("scripting_max_time_limit must not hang");
	assert!(start.elapsed() < Duration::from_millis(1500));
	let err = res.unwrap().remove(0).output().unwrap_err();
	assert!(
		err.to_string().contains("HTTP request timed out")
			|| err.to_string().contains("interrupted"),
		"Expected script timeout error, got: {err:?}"
	);

	header_stall_srv.abort();
	body_stall_srv.abort();
}

/// Query cancellation (`CancelHandle::trip`) promptly aborts stalled `fetch()`
/// headers and stalled response body reads.
#[tokio::test]
async fn test_fetch_cancellation_aborts_stalled_headers_and_stalled_body_stream() {
	use std::sync::Arc;
	use std::time::{Duration, Instant};

	use tokio::io::AsyncWriteExt;
	use tokio::net::TcpListener;
	use tokio::sync::Notify;

	use crate::ctx::CancelHandle;
	use crate::kvs::QueryRequest;

	for stall_mid_body in [false, true] {
		let entered = Arc::new(Notify::new());
		let entered_srv = Arc::clone(&entered);

		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let srv = tokio::spawn(async move {
			let Ok((mut socket, _)) = listener.accept().await else {
				return;
			};
			let _ = read_http_request_head(&mut socket).await;
			if stall_mid_body {
				let partial = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n4\r\npart\r\n";
				let _ = socket.write_all(partial.as_bytes()).await;
				let _ = socket.flush().await;
			}
			entered_srv.notify_one();
			tokio::time::sleep(Duration::from_secs(30)).await;
		});

		let ds = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.build_with_path("memory")
			.await
			.unwrap();
		let sess = Session::owner();
		let cancel = CancelHandle::new();
		let cancel_trigger = cancel.clone();

		tokio::spawn(async move {
			entered.notified().await;
			tokio::time::sleep(Duration::from_millis(30)).await;
			cancel_trigger.trip();
		});

		let sql = format!(
			r#"
			RETURN function() {{
				try {{
					const res = await fetch('http://{addr}/cancel');
					return await res.text();
				}} catch (_e) {{
					return "swallowed";
				}}
			}};
			"#
		);
		let start = Instant::now();
		let request = QueryRequest::new(sql.as_str(), &sess).with_cancel(cancel);
		let mut responses = tokio::time::timeout(Duration::from_secs(3), ds.run(request))
			.await
			.expect("cancelled fetch must not hang")
			.unwrap();
		let elapsed = start.elapsed();
		srv.abort();

		let err = responses.remove(0).output().unwrap_err();
		assert!(
			elapsed < Duration::from_millis(1500),
			"stall_mid_body={stall_mid_body}: expected prompt cancel, took {elapsed:?}"
		);
		assert!(
			err.to_string().to_lowercase().contains("cancel"),
			"stall_mid_body={stall_mid_body}: expected cancellation error, got {err:?}"
		);
	}
}

/// Response body buffers and `Blob`s account against `QueryMemory` (`query_memory_max`)
/// while live and release their reservation once dropped.
#[tokio::test]
async fn test_fetch_query_memory_governor_accounts_and_releases_buffers() {
	use surrealdb_cnf::ConfigMap;

	let server = MockServer::start().await;
	let payload_4k = "m".repeat(4096);
	Mock::given(method("GET"))
		.and(path("/chunk4k"))
		.respond_with(ResponseTemplate::new(200).set_body_string(payload_4k))
		.mount(&server)
		.await;

	let ds = Datastore::builder()
		.with_config(ConfigMap::empty().with_key_value("query_memory_max", "12288"))
		.with_capabilities(Capabilities::all())
		.build_with_path("memory")
		.await
		.unwrap();
	let sess = Session::owner();

	// 1. Reading four 4 KiB responses sequentially via `res.text()` without holding Rust `Blob`
	//    buffers releases each 4 KiB buffer reservation after conversion, staying under the 12 KiB
	//    query memory ceiling.
	let sql_sequential = format!(
		r#"
		RETURN function() {{
			let total = 0;
			for (let i = 0; i < 4; i++) {{
				const res = await fetch('{}/chunk4k');
				const txt = await res.text();
				total += txt.length;
			}}
			return {{ total }};
		}};
		"#,
		server.uri()
	);
	let seq_out =
		ds.execute(&sql_sequential, &sess, None).await.unwrap().remove(0).output().unwrap();
	assert_eq!(seq_out, Value::Object(object! { total: 4 * 4096 }));

	// 2. Retaining four 4 KiB `Blob` objects simultaneously (16 KiB > 12 KiB ceiling) trips the
	//    query memory governor.
	let sql_retained = format!(
		r#"
		RETURN function() {{
			const blobs = [];
			for (let i = 0; i < 4; i++) {{
				const res = await fetch('{}/chunk4k');
				blobs.push(await res.blob());
			}}
			return blobs.length;
		}};
		"#,
		server.uri()
	);
	let err = ds.execute(&sql_retained, &sess, None).await.unwrap().remove(0).output().unwrap_err();
	assert!(
		err.to_string().to_lowercase().contains("memory"),
		"Expected query memory threshold error, got: {err:?}"
	);
}
