//! Integration tests for the slow-log reason when a batch is stopped
//! over HTTP `/sql` (and `/rpc`) by `--query-timeout` vs request cancellation.

#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, header};
use axum_server::Handle;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use surrealdb_core::CommunityComposer;
use surrealdb_core::channel::bounded;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_server::ntw::{RouterOptions, SurrealRouter};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use tracing::Level;
use tracing::subscriber::{DefaultGuard, set_default};
use tracing_subscriber::fmt as subscriber_fmt;
use tracing_subscriber::fmt::MakeWriter;

const USER: &str = "root";
const PASS: &str = "root";
const SLOW: Duration = Duration::from_millis(200);

#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
	fn contents(&self) -> String {
		String::from_utf8_lossy(&self.0.lock().expect("the log lock is never poisoned"))
			.into_owned()
	}
}

impl std::io::Write for CapturedLog {
	fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
		self.0.lock().expect("the log lock is never poisoned").extend_from_slice(buf);
		Ok(buf.len())
	}

	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

impl<'a> MakeWriter<'a> for CapturedLog {
	type Writer = CapturedLog;

	fn make_writer(&'a self) -> Self::Writer {
		self.clone()
	}
}

fn capture() -> (CapturedLog, DefaultGuard) {
	let log = CapturedLog::default();
	let subscriber = subscriber_fmt()
		.with_writer(log.clone())
		.with_max_level(Level::WARN)
		.with_ansi(false)
		.finish();
	(log, set_default(subscriber))
}

fn entries(log: &str) -> Vec<&str> {
	log.lines().filter(|line| line.contains("Slow query detected")).collect()
}

fn entry_time(entry: &str) -> Option<Duration> {
	let rest = entry.split("time: ").nth(1)?;
	let value = rest.split(' ').next()?;
	let (number, scale) = if let Some(ms) = value.strip_suffix("ms") {
		(ms, 1e-3)
	} else if let Some(us) = value.strip_suffix("µs") {
		(us, 1e-6)
	} else if let Some(ns) = value.strip_suffix("ns") {
		(ns, 1e-9)
	} else {
		(value.strip_suffix('s')?, 1.0)
	};
	Some(Duration::from_secs_f64(number.parse::<f64>().ok()? * scale))
}

fn batch_entries(log: &str) -> Vec<&str> {
	let (batch, statements): (Vec<&str>, Vec<&str>) =
		entries(log).into_iter().partition(|entry| entry.contains("batch did not complete"));
	for entry in statements {
		assert!(entry_time(entry).is_some_and(|time| time >= SLOW), "{log}");
	}
	batch
}

async fn wait_for_batch_entry(log: &CapturedLog) -> String {
	timeout(Duration::from_secs(10), async {
		loop {
			let contents = log.contents();
			if !batch_entries(&contents).is_empty() {
				return contents;
			}
			sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("the detached query task emits its slow-log batch entry")
}

fn sleeps(n: usize) -> String {
	"SLEEP 20ms;".repeat(n)
}

async fn build_router(query_timeout: Option<Duration>) -> (Router, CancellationToken) {
	let (send, recv) = bounded(128);
	let datastore = Datastore::builder()
		.without_maintenance_tasks()
		.with_capabilities(Capabilities::all())
		.with_slow_log(SLOW, Vec::new(), Vec::new())
		.with_query_timeout(query_timeout)
		.with_notify(send)
		.with_auth(true)
		.build_with_path("memory")
		.await
		.expect("memory datastore");
	datastore.initialise_credentials(USER, PASS).await.expect("root credentials");
	datastore
		.execute(
			"DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;",
			&Session::owner(),
			None,
		)
		.await
		.expect("initialise test ns/db");
	let canceller = CancellationToken::new();
	let router = SurrealRouter::build::<CommunityComposer>(
		RouterOptions::default(),
		datastore,
		recv,
		canceller.clone(),
		(),
	)
	.await
	.unwrap_or_else(|e| panic!("router: {e}"));
	router.spawn_notifications();
	(router.into_router(), canceller)
}

struct TestServer {
	address: SocketAddr,
	canceller: CancellationToken,
	handle: Handle<SocketAddr>,
}

impl Drop for TestServer {
	fn drop(&mut self) {
		self.canceller.cancel();
		self.handle.shutdown();
	}
}

impl TestServer {
	async fn start(query_timeout: Option<Duration>) -> Self {
		let (app, canceller) = build_router(query_timeout).await;
		let handle = Handle::new();
		tokio::spawn({
			let handle = handle.clone();
			async move {
				axum_server::bind("127.0.0.1:0".parse().expect("loopback address"))
					.handle(handle)
					.serve(app.into_make_service_with_connect_info::<SocketAddr>())
					.await
					.ok();
			}
		});
		let address = handle.listening().await.expect("server binds");
		Self {
			address,
			canceller,
			handle,
		}
	}
}

#[tokio::test]
async fn http_sql_query_timeout_slow_logs_timed_out_and_returns_gateway_timeout() {
	let (log, _guard) = capture();
	let server = TestServer::start(Some(Duration::from_secs(1))).await;

	let response = Client::new()
		.request(Method::POST, format!("http://{}/sql", server.address))
		.basic_auth(USER, Some(PASS))
		.header("surreal-ns", "test")
		.header("surreal-db", "test")
		.header("Accept", "application/json")
		.body(sleeps(100))
		.send()
		.await
		.expect("POST /sql completes");

	assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
	let body: Value =
		serde_json::from_str(&response.text().await.expect("response body")).expect("json body");
	assert_eq!(body["code"], json!(504), "{body}");
	assert_eq!(
		body["information"],
		json!("The query was not executed because it exceeded the timeout: 1s"),
		"{body}"
	);

	let log = wait_for_batch_entry(&log).await;
	let batch = batch_entries(&log);
	assert_eq!(batch.len(), 1, "{log}");
	assert!(batch[0].contains("batch did not complete (timed out after 1s)"), "{log}");
	assert!(!batch[0].contains("(cancelled)"), "{log}");
}

#[tokio::test]
async fn http_sql_cancelled_request_before_query_timeout_slow_logs_cancelled() {
	let (log, _guard) = capture();
	let (app, canceller) = build_router(Some(Duration::from_secs(5))).await;

	let peer: SocketAddr = "127.0.0.1:12345".parse().expect("socket addr");
	let mut request = Request::builder()
		.method("POST")
		.uri("/sql")
		// Base64("root:root") == "cm9vdDpyb290"
		.header(header::AUTHORIZATION, "Basic cm9vdDpyb290")
		.header("surreal-ns", "test")
		.header("surreal-db", "test")
		.header(header::ACCEPT, "application/json")
		.body(Body::from(sleeps(200)))
		.expect("valid request");
	request.extensions_mut().insert(ConnectInfo(peer));

	// Drop the in-flight HTTP `/sql` request after the slow-log threshold (200ms)
	// has passed, well before `--query-timeout` (5s) fires.
	let dropped = timeout(Duration::from_millis(700), app.oneshot(request)).await;
	assert!(dropped.is_err(), "the HTTP request future was dropped mid-batch");

	let log = wait_for_batch_entry(&log).await;
	let batch = batch_entries(&log);
	assert_eq!(batch.len(), 1, "{log}");
	assert!(batch[0].contains("batch did not complete (cancelled)"), "{log}");
	assert!(!batch[0].contains("timed out"), "{log}");

	canceller.cancel();
}

#[tokio::test]
async fn http_sql_unencoded_query_timeout_slow_logs_timed_out_and_returns_gateway_timeout() {
	let (log, _guard) = capture();
	let server = TestServer::start(Some(Duration::from_secs(1))).await;

	// `text/plain` answers through the collected (non-encoded) path.
	let response = Client::new()
		.request(Method::POST, format!("http://{}/sql", server.address))
		.basic_auth(USER, Some(PASS))
		.header("surreal-ns", "test")
		.header("surreal-db", "test")
		.header("Accept", "text/plain")
		.body(sleeps(100))
		.send()
		.await
		.expect("POST /sql completes");

	assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);

	let log = wait_for_batch_entry(&log).await;
	let batch = batch_entries(&log);
	assert_eq!(batch.len(), 1, "{log}");
	assert!(batch[0].contains("batch did not complete (timed out after 1s)"), "{log}");
	assert!(!batch[0].contains("(cancelled)"), "{log}");
}

#[tokio::test]
async fn http_sql_unencoded_dropped_request_stops_query_and_slow_logs_cancelled() {
	let (log, _guard) = capture();
	let (app, canceller) = build_router(Some(Duration::from_secs(5))).await;

	let peer: SocketAddr = "127.0.0.1:12345".parse().expect("socket addr");
	let mut request = Request::builder()
		.method("POST")
		.uri("/sql")
		// Base64("root:root") == "cm9vdDpyb290"
		.header(header::AUTHORIZATION, "Basic cm9vdDpyb290")
		.header("surreal-ns", "test")
		.header("surreal-db", "test")
		.header(header::ACCEPT, "text/plain")
		// Far longer than the test waits: the batch only ends early if the
		// dropped request stops it.
		.body(Body::from(sleeps(2000)))
		.expect("valid request");
	request.extensions_mut().insert(ConnectInfo(peer));

	let dropped = timeout(Duration::from_millis(700), app.oneshot(request)).await;
	assert!(dropped.is_err(), "the HTTP request future was dropped mid-batch");

	// The batch logs well before its 40s of sleeps (and the 5s timeout) could
	// have elapsed.
	let log = wait_for_batch_entry(&log).await;
	let batch = batch_entries(&log);
	assert_eq!(batch.len(), 1, "{log}");
	assert!(batch[0].contains("batch did not complete (cancelled)"), "{log}");
	assert!(!batch[0].contains("timed out"), "{log}");

	canceller.cancel();
}

#[tokio::test]
async fn http_rpc_query_timeout_slow_logs_timed_out() {
	let (log, _guard) = capture();
	let server = TestServer::start(Some(Duration::from_secs(1))).await;

	let response = Client::new()
		.request(Method::POST, format!("http://{}/rpc", server.address))
		.basic_auth(USER, Some(PASS))
		.header("surreal-ns", "test")
		.header("surreal-db", "test")
		.header("Content-Type", "application/json")
		.header("Accept", "application/json")
		.body(
			json!({
				"id": 1,
				"method": "query",
				"params": [sleeps(100)],
			})
			.to_string(),
		)
		.send()
		.await
		.expect("POST /rpc completes");

	let body: Value =
		serde_json::from_str(&response.text().await.expect("response body")).expect("json body");
	assert_eq!(
		body["error"]["message"],
		json!("The query was not executed because it exceeded the timeout: 1s"),
		"{body}"
	);

	let log = wait_for_batch_entry(&log).await;
	let batch = batch_entries(&log);
	assert_eq!(batch.len(), 1, "{log}");
	assert!(batch[0].contains("batch did not complete (timed out after 1s)"), "{log}");
	assert!(!batch[0].contains("(cancelled)"), "{log}");
}
