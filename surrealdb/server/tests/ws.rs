//! End-to-end tests for the WebSocket streaming protocol (`query_stream`).
//!
//! Each test serves the real community router -- the same tree, middleware
//! and `axum_server` setup the `surreal start` path builds -- on an ephemeral
//! port, and drives it with a raw WebSocket client rather than an SDK. The
//! raw client is the point: what is under test is the wire protocol itself --
//! the frame envelopes, their ordering, their correlation by request id -- as
//! any SDK would observe them, without an SDK's own accumulation in between.

// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths)]
// Proving the served router's futures `Send` walks the engine's lowering of a
// function body, which nests deeper than the default limit, as the server
// crate's own root does.
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use opentelemetry_prometheus_text_exporter::PrometheusExporter;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use surrealdb_core::CommunityComposer;
use surrealdb_core::kvs::Datastore;
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_server::ntw::{Readiness, RouterOptions, SurrealRouter};
use surrealdb_server::observe::{MetricsObserver, MetricsState, ObservabilityRuntime};
use surrealdb_server::rpc::{RpcState, WebsocketConfig};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async, connect_async};
use tokio_util::sync::CancellationToken;

const USER: &str = "root";
const PASS: &str = "root";

/// How long any single read may take before the test is called stuck.
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// A server serving the community router on an ephemeral port, shut down when
/// dropped.
struct TestServer {
	address: SocketAddr,
	http: reqwest::Client,
	rpc_state: Arc<RpcState>,
	meter_provider: SdkMeterProvider,
	canceller: CancellationToken,
	handle: axum_server::Handle<SocketAddr>,
}

impl Drop for TestServer {
	fn drop(&mut self) {
		self.canceller.cancel();
		self.handle.shutdown();
		let _ = self.meter_provider.shutdown();
	}
}

impl TestServer {
	async fn start() -> Self {
		Self::start_with_config(WebsocketConfig::from_env()).await
	}

	async fn start_with_config(ws_config: WebsocketConfig) -> Self {
		let exporter = PrometheusExporter::new();
		let meter_provider = SdkMeterProvider::builder().with_reader(exporter.clone()).build();
		let runtime = ObservabilityRuntime::builder(meter_provider.clone())
			.with_prometheus_exporter(exporter.clone())
			.build();
		let observer = Arc::new(MetricsObserver::new(&runtime).expect("metrics observer"));

		let (send, recv) = surrealdb_core::channel::bounded(128);
		let datastore = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_notify(send)
			.with_auth(true)
			.with_observer(Arc::clone(&observer) as Arc<dyn surrealdb_observe::ExecutionObserver>)
			.build_with_path("memory")
			.await
			.expect("datastore");
		datastore.initialise_credentials(USER, PASS).await.expect("root credentials");
		let datastore = Arc::new(datastore);

		let canceller = CancellationToken::new();
		let readiness = Readiness {
			ready: Arc::new(AtomicBool::new(true)),
			max_heartbeat_age: None,
		};
		let metrics = Some(MetricsState {
			exporter,
			observer,
		});
		let router = SurrealRouter::build_with_metrics::<CommunityComposer>(
			RouterOptions::default(),
			Arc::clone(&datastore),
			recv,
			canceller.clone(),
			(),
			metrics,
			readiness,
		)
		.await
		.expect("router");
		let rpc_state = Arc::clone(router.rpc_state());
		rpc_state.websocket_limiter.set_config(ws_config);
		router.spawn_notifications();

		let handle = axum_server::Handle::new();
		let app = router.into_router();
		tokio::spawn({
			let handle = handle.clone();
			async move {
				axum_server::bind("127.0.0.1:0".parse().expect("address"))
					.handle(handle)
					.serve(app.into_make_service_with_connect_info::<SocketAddr>())
					.await
					.ok();
			}
		});
		let address = handle.listening().await.expect("the server to bind");
		Self {
			address,
			http: reqwest::Client::new(),
			rpc_state,
			meter_provider,
			canceller,
			handle,
		}
	}

	async fn scrape_metrics(&self, authenticated: bool) -> String {
		let mut req = self.http.get(format!("http://{}/metrics", self.address));
		if authenticated {
			req = req.basic_auth(USER, Some(PASS));
		}
		let resp = req.send().await.expect("scrape /metrics");
		assert_eq!(resp.status(), http::StatusCode::OK);
		resp.text().await.expect("metrics body")
	}

	/// Connects an unauthenticated raw Json-format WebSocket client.
	async fn connect_raw(&self) -> WsClient {
		let mut request = format!("ws://{}/rpc", self.address)
			.into_client_request()
			.expect("a websocket request");
		request
			.headers_mut()
			.insert("Sec-WebSocket-Protocol", "json".parse().expect("a protocol header"));
		let (stream, _) = connect_async(request).await.expect("connect");
		WsClient {
			stream,
		}
	}

	/// Connects a raw Json-format WebSocket client, authenticated as root
	/// against the `test`/`test` namespace and database.
	async fn connect(&self) -> WsClient {
		let mut client = self.connect_raw().await;
		client
			.request(serde_json::json!({
				"id": "auth",
				"method": "signin",
				"params": [{ "user": USER, "pass": PASS }],
			}))
			.await;
		client
			.request(serde_json::json!({
				"id": "use",
				"method": "use",
				"params": ["test", "test"],
			}))
			.await;
		client
	}
}

/// A raw WebSocket RPC client speaking the Json format.
struct WsClient {
	stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl WsClient {
	async fn send(&mut self, body: serde_json::Value) {
		self.stream.send(Message::Text(body.to_string().into())).await.expect("send");
	}

	/// The next data message, decoded. Control frames are skipped.
	async fn recv(&mut self) -> serde_json::Value {
		loop {
			let msg = tokio::time::timeout(READ_TIMEOUT, self.stream.next())
				.await
				.expect("a message within the read timeout")
				.expect("an open connection")
				.expect("a websocket message");
			match msg {
				Message::Text(text) => {
					return serde_json::from_str(&text).expect("valid response json");
				}
				Message::Binary(bytes) => {
					return serde_json::from_slice(&bytes).expect("valid response json");
				}
				Message::Ping(_) => {
					let _ = self.stream.flush().await;
					continue;
				}
				Message::Pong(_) | Message::Close(_) | Message::Frame(_) => {
					continue;
				}
			}
		}
	}

	async fn close(mut self) {
		let _ = self.stream.close(None).await;
	}

	/// Reads frames while answering server `Ping`s with `Pong`s (sending zero
	/// RPCs) until `duration` elapses or the server closes the connection.
	async fn wait_answering_pings(&mut self, duration: Duration) -> Option<CloseFrame> {
		let deadline = tokio::time::Instant::now() + duration;
		loop {
			match tokio::time::timeout_at(deadline, self.stream.next()).await {
				Err(_) => return None,
				Ok(None) => return None,
				Ok(Some(Err(err))) => panic!("unexpected websocket error: {err}"),
				Ok(Some(Ok(Message::Ping(_)))) => {
					let _ = self.stream.flush().await;
				}
				Ok(Some(Ok(Message::Close(frame)))) => return frame,
				Ok(Some(Ok(_))) => {}
			}
		}
	}

	/// Drives `fut` to completion while keeping this WebSocket responsive to
	/// server `Ping` frames so slow auxiliary work (e.g. Argon2 authentication
	/// on another connection) never starves keepalive `Pong`s on `self`.
	async fn while_answering_pings<F: std::future::Future>(&mut self, fut: F) -> F::Output {
		tokio::pin!(fut);
		loop {
			tokio::select! {
				out = &mut fut => return out,
				msg = self.stream.next() => match msg {
					Some(Ok(Message::Ping(_))) => {
						let _ = self.stream.flush().await;
					}
					Some(Ok(Message::Close(frame))) => {
						panic!("unexpected close while driving auxiliary future: {frame:?}");
					}
					Some(Err(err)) => {
						panic!("unexpected websocket error while driving auxiliary future: {err}");
					}
					None => {
						panic!("websocket ended unexpectedly while driving auxiliary future");
					}
					Some(Ok(_)) => {}
				}
			}
		}
	}

	/// Send a request and return its response, skipping unrelated messages.
	async fn request(&mut self, body: serde_json::Value) -> serde_json::Value {
		let id = body["id"].clone();
		self.send(body).await;
		loop {
			let msg = self.recv().await;
			if msg["id"] == id {
				return msg;
			}
		}
	}

	/// Send a `query_stream` request and collect every frame through `end`.
	async fn stream(&mut self, id: &str, sql: &str) -> Vec<serde_json::Value> {
		self.send(serde_json::json!({
			"id": id,
			"method": "query_stream",
			"params": [sql],
		}))
		.await;
		let mut frames = Vec::new();
		loop {
			let msg = self.recv().await;
			if msg["id"] != id {
				continue;
			}
			let done = frame_tag(&msg) == Some("end") || msg.get("error").is_some();
			frames.push(msg);
			if done {
				return frames;
			}
		}
	}
}

/// The frame tag of a message, when it is a stream frame.
fn frame_tag(msg: &serde_json::Value) -> Option<&str> {
	msg.get("result")?.get("stream")?.as_str()
}

/// Run a test body on a dedicated OS thread + multi-threaded runtime with a
/// 24 MiB stack. The server runs in-process here, and the executor and parser
/// carry large stack frames in debug builds that overflow tokio's default
/// 2 MiB worker stack; same pattern as the `rpc::websocket` unit tests.
fn with_big_stack<F, Fut>(body: F)
where
	F: FnOnce() -> Fut + Send + 'static,
	Fut: std::future::Future<Output = ()>,
{
	std::thread::Builder::new()
		.stack_size(24 * 1024 * 1024)
		.spawn(move || {
			let runtime = tokio::runtime::Builder::new_multi_thread()
				.enable_all()
				.worker_threads(2)
				.thread_stack_size(24 * 1024 * 1024)
				.build()
				.expect("test runtime");
			runtime.block_on(body());
		})
		.expect("spawn test thread")
		.join()
		.expect("test thread");
}

/// Rebuild each statement's value from its frames, as an SDK's accumulator
/// would: rows concatenate into an array, a `single` statement is its bare
/// value, and an errored statement is its error message.
fn reconstruct(frames: &[serde_json::Value]) -> Vec<serde_json::Value> {
	let mut rows: std::collections::BTreeMap<i64, Vec<serde_json::Value>> = Default::default();
	let mut singles: std::collections::BTreeMap<i64, serde_json::Value> = Default::default();
	let mut results: std::collections::BTreeMap<i64, serde_json::Value> = Default::default();
	for msg in frames {
		let frame = &msg["result"];
		let index = || frame["index"].as_i64().expect("a statement index");
		match frame_tag(msg) {
			Some("rows") => rows
				.entry(index())
				.or_default()
				.extend(frame["values"].as_array().expect("a values array").iter().cloned()),
			Some("value") => {
				singles.insert(index(), frame["value"].clone());
			}
			Some("finished") => {
				let index = index();
				let value = if let Some(error) = frame.get("error") {
					rows.remove(&index);
					singles.remove(&index);
					error["message"].clone()
				} else if frame["single"] == true {
					singles.remove(&index).expect("a single statement sent its value")
				} else {
					serde_json::Value::Array(rows.remove(&index).unwrap_or_default())
				};
				results.insert(index, value);
			}
			_ => {}
		}
	}
	results.into_values().collect()
}

/// The streamed answer must be the buffered answer, delivered as frames: the
/// same statements, the same values, in the same order.
#[test]
fn streamed_results_match_the_buffered_response() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let seeded = client
			.request(serde_json::json!({
				"id": "seed",
				"method": "query",
				"params": ["CREATE |wide:100| SET n = rand::int(0, 9) RETURN NONE"],
			}))
			.await;
		assert!(seeded.get("error").is_none(), "seeding succeeds: {seeded}");

		let sql = "SELECT * FROM wide ORDER BY id; RETURN 42; SELECT count() FROM wide GROUP ALL;";
		let buffered = client
			.request(serde_json::json!({ "id": "q", "method": "query", "params": [sql] }))
			.await;
		let buffered: Vec<serde_json::Value> = buffered["result"]
			.as_array()
			.expect("a buffered result per statement")
			.iter()
			.map(|r| r["result"].clone())
			.collect();

		let frames = client.stream("s", sql).await;
		assert_eq!(frame_tag(&frames[0]), Some("begin"));
		assert_eq!(frames[0]["result"]["statements"], 3);
		let streamed = reconstruct(&frames);

		assert_eq!(streamed, buffered, "the stream carries exactly the buffered answer");
		let end = &frames[frames.len() - 1];
		assert_eq!(frame_tag(end), Some("end"));
		assert_eq!(end["result"]["results"], 3);
	});
}

/// The first rows must arrive while the query is still executing. A trailing
/// `SLEEP` pins the stream open long after the first statement's rows are
/// produced, so the gap between the first rows frame and the end frame proves
/// delivery happened mid-query rather than after it.
#[test]
fn rows_arrive_before_the_query_finishes_over_websocket() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		client
			.request(serde_json::json!({
				"id": "seed",
				"method": "query",
				"params": ["CREATE |wide:50| SET n = 1 RETURN NONE"],
			}))
			.await;

		client
			.send(serde_json::json!({
				"id": "s",
				"method": "query_stream",
				"params": ["SELECT * FROM wide; SLEEP 1s;"],
			}))
			.await;
		let mut first_rows = None;
		let end;
		loop {
			let msg = client.recv().await;
			if msg["id"] != "s" {
				continue;
			}
			match frame_tag(&msg) {
				Some("rows") if first_rows.is_none() => {
					first_rows = Some(tokio::time::Instant::now());
				}
				Some("end") => {
					end = tokio::time::Instant::now();
					break;
				}
				_ => {}
			}
		}
		let first_rows = first_rows.expect("rows were streamed");
		assert!(
			end.duration_since(first_rows) >= Duration::from_millis(800),
			"the first rows must precede the query's completion by the sleep",
		);
	});
}

/// A `LIVE SELECT` registered through a stream delivers notifications over
/// the same connection, exactly as one registered through the buffered path.
#[test]
fn a_streamed_live_select_delivers_notifications() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		client
			.request(serde_json::json!({
				"id": "seed",
				"method": "query",
				"params": ["DEFINE TABLE thing"],
			}))
			.await;

		let frames = client.stream("live", "LIVE SELECT * FROM thing;").await;
		let lqid = frames
			.iter()
			.find(|m| frame_tag(m) == Some("value"))
			.expect("the live query id arrives as a value frame")["result"]["value"]
			.as_str()
			.expect("a live query id")
			.to_string();

		// A write from a second connection produces a notification on this one.
		let mut writer = server.connect().await;
		writer
			.request(serde_json::json!({
				"id": "w",
				"method": "query",
				"params": ["CREATE thing:1 SET x = 1"],
			}))
			.await;

		loop {
			let msg = client.recv().await;
			// Live notifications carry no request id.
			if msg.get("id").is_none()
				&& msg["result"]["action"] == "CREATE"
				&& msg["result"]["id"] == lqid.as_str()
			{
				return;
			}
		}
	});
}

/// `query_cancel` reaches an in-flight stream over the wire and the stream
/// still ends cleanly, well before the query would have finished on its own.
#[test]
fn a_stream_cancelled_over_the_wire_ends_promptly() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let started = tokio::time::Instant::now();

		client
			.send(serde_json::json!({
				"id": "c",
				"method": "query_stream",
				"params": ["SLEEP 30s; RETURN 1;"],
			}))
			.await;
		loop {
			let msg = client.recv().await;
			if msg["id"] == "c" && frame_tag(&msg) == Some("begin") {
				break;
			}
		}

		let cancelled = client
			.request(serde_json::json!({
				"id": "k",
				"method": "query_cancel",
				"params": ["c"],
			}))
			.await;
		assert!(cancelled.get("error").is_none(), "the cancel succeeds: {cancelled}");

		loop {
			let msg = client.recv().await;
			if msg["id"] == "c" && frame_tag(&msg) == Some("end") {
				break;
			}
		}
		assert!(started.elapsed() < Duration::from_secs(20), "the cancel interrupts the sleep");
	});
}

/// The unknown-method answer is what an SDK's transparent fallback keys on: a
/// server that does not recognise a method must answer that request — id
/// echoed — with the Method-not-found wire code, leaving the connection
/// usable.
#[test]
fn an_unknown_method_answers_with_method_not_found() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let response = client
			.request(serde_json::json!({
				"id": "probe",
				"method": "query_stream_and_a_suffix_no_server_knows",
				"params": [],
			}))
			.await;
		assert_eq!(response["error"]["code"], -32601, "the wire code SDK fallbacks key on");
		assert_eq!(response["error"]["message"], "Method not found");

		// The connection survives the probe.
		let alive = client
			.request(
				serde_json::json!({ "id": "after", "method": "query", "params": ["RETURN 1"] }),
			)
			.await;
		assert!(alive.get("error").is_none(), "the connection is still usable: {alive}");
	});
}

/// An ordinary buffered `query` and live notifications keep flowing while a
/// stream occupies the connection: frames interleave rather than block.
#[test]
fn a_stream_does_not_block_the_connection() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;

		client
			.send(serde_json::json!({
				"id": "bg",
				"method": "query_stream",
				"params": ["SLEEP 2s; RETURN 'done';"],
			}))
			.await;
		loop {
			let msg = client.recv().await;
			if msg["id"] == "bg" && frame_tag(&msg) == Some("begin") {
				break;
			}
		}

		// A buffered query on the same connection answers while the stream is
		// mid-SLEEP.
		let response = client
			.request(serde_json::json!({ "id": "fg", "method": "query", "params": ["RETURN 7"] }))
			.await;
		assert!(response.get("error").is_none(), "the interleaved query succeeds: {response}");
		assert_eq!(response["result"][0]["result"], 7);

		// And the stream still completes normally afterwards.
		loop {
			let msg = client.recv().await;
			if msg["id"] == "bg" && frame_tag(&msg) == Some("end") {
				let end = &msg["result"];
				assert!(end.get("error").is_none(), "the stream ends cleanly: {msg}");
				break;
			}
		}
	});
}

/// TCP stream wrapper that can silently drop outbound bytes after the HTTP
/// WebSocket handshake completes, simulating a half-open or wedged peer that
/// never answers server `Ping` frames with `Pong`.
struct MuteableTcp {
	inner: TcpStream,
	mute_writes: Arc<AtomicBool>,
}

impl AsyncRead for MuteableTcp {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		Pin::new(&mut self.inner).poll_read(cx, buf)
	}
}

impl AsyncWrite for MuteableTcp {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		if self.mute_writes.load(Ordering::Acquire) {
			return Poll::Ready(Ok(buf.len()));
		}
		Pin::new(&mut self.inner).poll_write(cx, buf)
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		if self.mute_writes.load(Ordering::Acquire) {
			return Poll::Ready(Ok(()));
		}
		Pin::new(&mut self.inner).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		if self.mute_writes.load(Ordering::Acquire) {
			return Poll::Ready(Ok(()));
		}
		Pin::new(&mut self.inner).poll_shutdown(cx)
	}
}

async fn connect_muteable(address: SocketAddr) -> (WebSocketStream<MuteableTcp>, Arc<AtomicBool>) {
	let tcp = TcpStream::connect(address).await.expect("tcp connect");
	let mute_writes = Arc::new(AtomicBool::new(false));
	let mut request = format!("ws://{address}/rpc").into_client_request().expect("ws request");
	request
		.headers_mut()
		.insert("Sec-WebSocket-Protocol", "json".parse().expect("protocol header"));
	let (ws, _) = client_async(
		request,
		MuteableTcp {
			inner: tcp,
			mute_writes: Arc::clone(&mute_writes),
		},
	)
	.await
	.expect("ws handshake");
	(ws, mute_writes)
}

#[test]
fn pong_deadline_closes_unresponsive_peer_and_keeps_responsive_peer_open() {
	with_big_stack(|| async {
		let server = TestServer::start_with_config(WebsocketConfig {
			ping_frequency: Duration::from_millis(80),
			max_missed_pongs: NonZeroU32::new(3),
			idle_timeout: None,
			max_connections: None,
		})
		.await;

		let mut responsive = server.connect().await;
		let (mut unresponsive, mute_writes) =
			responsive.while_answering_pings(connect_muteable(server.address)).await;
		// Stop answering server Pings on the leaked socket.
		mute_writes.store(true, Ordering::Release);

		// Poll both peers concurrently: `unresponsive` drops outbound Pongs and
		// must be closed after 3 missed pings (~240ms), while `responsive`
		// answers Pings with Pongs across >2x the pong deadline (550ms) with
		// zero RPCs and must remain open.
		let wait_unresponsive = async {
			let mut saw_pings = 0usize;
			let close_frame = tokio::time::timeout(Duration::from_secs(5), async {
				loop {
					match unresponsive.next().await {
						Some(Ok(Message::Ping(_))) => {
							saw_pings += 1;
							let _ = unresponsive.flush().await;
						}
						Some(Ok(Message::Close(frame))) => break frame,
						Some(Ok(_)) => {}
						other => panic!("expected Close frame on pong timeout, got {other:?}"),
					}
				}
			})
			.await
			.expect("unresponsive peer closed within pong deadline")
			.expect("server sent close payload");
			(saw_pings, close_frame)
		};

		let ((saw_pings, close_frame), responsive_close) = tokio::join!(
			wait_unresponsive,
			responsive.wait_answering_pings(Duration::from_millis(550))
		);

		assert!(saw_pings >= 3, "server sent at least 3 unanswered pings before closing");
		assert_eq!(close_frame.code, CloseCode::Policy);
		assert!(
			close_frame.reason.contains("ping went unanswered"),
			"unexpected close reason: {}",
			close_frame.reason
		);
		assert!(
			responsive_close.is_none(),
			"responsive peer answering Pings with Pongs must remain open, got {responsive_close:?}"
		);

		let reply = responsive
			.request(serde_json::json!({ "id": "ok", "method": "query", "params": ["RETURN 42"] }))
			.await;
		assert_eq!(reply["result"][0]["result"], 42);
		responsive.close().await;
	});
}

#[test]
fn idle_timeout_spares_active_live_queries_and_in_flight_rpcs_until_idle() {
	with_big_stack(|| async {
		let server = TestServer::start_with_config(WebsocketConfig {
			ping_frequency: Duration::from_millis(50),
			max_missed_pongs: NonZeroU32::new(10),
			idle_timeout: Some(Duration::from_millis(200)),
			max_connections: None,
		})
		.await;

		// 1. An idle socket holding no live queries is closed even though it promptly answers
		//    keepalive Pings with Pongs.
		let mut idle_client = server.connect().await;
		let idle_close = idle_client
			.wait_answering_pings(Duration::from_secs(5))
			.await
			.expect("idle connection without live queries must be closed");
		assert_eq!(idle_close.code, CloseCode::Normal);
		assert!(
			idle_close.reason.contains("idle timeout"),
			"unexpected close reason: {}",
			idle_close.reason
		);

		// 2. A slow in-flight RPC (`SLEEP 450ms`) is NOT killed mid-query by a 200ms idle timeout.
		let mut busy_client = server.connect().await;
		let slow = busy_client
			.request(serde_json::json!({
				"id": "slow",
				"method": "query",
				"params": ["SLEEP 450ms; RETURN 'finished';"],
			}))
			.await;
		assert_eq!(slow["result"][1]["result"], "finished");
		busy_client.close().await;

		// 3. A connection holding an active LIVE query stays open well past `idle_timeout` with
		//    zero RPCs, and once `KILL` removes its last live query (even from a separate
		//    connection), the idle timer starts counting and closes it.
		let mut live_client = server.connect().await;
		let live_resp = live_client
			.request(serde_json::json!({
				"id": "lq",
				"method": "query",
				"params": ["DEFINE TABLE item; LIVE SELECT * FROM item;"],
			}))
			.await;
		let lqid = live_resp["result"][1]["result"].as_str().expect("live query uuid").to_owned();

		// Sit completely RPC-idle for 450ms (> 2x the 200ms idle timeout).
		assert!(
			live_client.wait_answering_pings(Duration::from_millis(450)).await.is_none(),
			"connection holding an active LIVE query must not count as idle"
		);

		// Connect a second client while keeping `live_client` responsive to Pings
		// (Argon2 authentication in debug builds can take ~100ms on loaded CI),
		// then kill the subscription and verify `live_client` begins its idle
		// countdown from the kill point rather than firing stale immediately.
		let mut admin = live_client.while_answering_pings(server.connect()).await;
		let kill_sent_at = tokio::time::Instant::now();
		let kill_resp = admin
			.request(serde_json::json!({
				"id": "kill",
				"method": "query",
				"params": [format!("KILL u'{lqid}';")],
			}))
			.await;
		assert!(kill_resp["result"][0].get("error").is_none(), "KILL succeeded: {kill_resp}");

		let post_kill_close = live_client
			.wait_answering_pings(Duration::from_secs(5))
			.await
			.expect("connection must close for idleness once its last live query is killed");
		admin.close().await;
		assert_eq!(post_kill_close.code, CloseCode::Normal);
		assert!(
			post_kill_close.reason.contains("idle timeout"),
			"unexpected close reason: {}",
			post_kill_close.reason
		);
		assert!(
			kill_sent_at.elapsed() >= Duration::from_millis(150),
			"idle countdown should start when the live query ends, not fire stale immediately"
		);
	});
}

#[test]
fn max_connections_rejects_excess_upgrades_and_releases_slots_on_disconnect() {
	with_big_stack(|| async {
		let server = TestServer::start_with_config(WebsocketConfig {
			ping_frequency: Duration::from_secs(5),
			max_missed_pongs: NonZeroU32::new(3),
			idle_timeout: None,
			max_connections: NonZeroUsize::new(2),
		})
		.await;

		let c1 = server.connect().await;
		let mut c2 = server.connect().await;
		assert_eq!(server.rpc_state.websocket_limiter.active_connections(), 2);

		// A third WebSocket upgrade on `/rpc` is refused before upgrading with
		// HTTP 503 + Retry-After + descriptive JSON error body.
		let rejected = server
			.http
			.get(format!("http://{}/rpc", server.address))
			.header(http::header::CONNECTION, "Upgrade")
			.header(http::header::UPGRADE, "websocket")
			.header(http::header::SEC_WEBSOCKET_VERSION, "13")
			.header(http::header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
			.header(http::header::SEC_WEBSOCKET_PROTOCOL, "json")
			.send()
			.await
			.expect("upgrade attempt");
		assert_eq!(rejected.status(), http::StatusCode::SERVICE_UNAVAILABLE);
		assert_eq!(rejected.headers().get(http::header::RETRY_AFTER).unwrap(), "1");
		let body: serde_json::Value = rejected.json().await.expect("json error body");
		assert_eq!(body["code"], 503);
		assert!(
			body["information"]
				.as_str()
				.unwrap_or_default()
				.contains("maximum number of concurrent WebSocket connections (2)"),
			"unexpected error body: {body}"
		);

		// `/sql` WebSocket upgrades share the same connection cap.
		let rejected_sql = server
			.http
			.get(format!("http://{}/sql", server.address))
			.basic_auth(USER, Some(PASS))
			.header(http::header::CONNECTION, "Upgrade")
			.header(http::header::UPGRADE, "websocket")
			.header(http::header::SEC_WEBSOCKET_VERSION, "13")
			.header(http::header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
			.send()
			.await
			.expect("sql upgrade attempt");
		assert_eq!(rejected_sql.status(), http::StatusCode::SERVICE_UNAVAILABLE);

		// Existing connections continue serving normally.
		let ok = c2
			.request(serde_json::json!({ "id": "1", "method": "query", "params": ["RETURN 1"] }))
			.await;
		assert_eq!(ok["result"][0]["result"], 1);

		// Disconnecting `c1` releases its permit so a new upgrade succeeds.
		c1.close().await;
		tokio::time::timeout(Duration::from_secs(5), async {
			while server.rpc_state.websocket_limiter.active_connections() >= 2 {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("closed connection releases its slot");

		let mut c3 = server.connect().await;
		let ok3 = c3
			.request(serde_json::json!({ "id": "3", "method": "query", "params": ["RETURN 99"] }))
			.await;
		assert_eq!(ok3["result"][0]["result"], 99);

		c2.close().await;
		c3.close().await;
	});
}

#[test]
fn websocket_metrics_record_active_closures_rejections_and_stay_authenticated_only() {
	with_big_stack(|| async {
		// Isolate each scenario's timeouts via `set_config` so Argon2 HTTP basic
		// auth on `/metrics` scrapes cannot race a short pong/idle deadline on
		// `c1` under slow debug CI load.
		let server = TestServer::start_with_config(WebsocketConfig {
			ping_frequency: Duration::from_secs(5),
			max_missed_pongs: NonZeroU32::new(3),
			idle_timeout: None,
			max_connections: NonZeroUsize::new(1),
		})
		.await;

		// 1. Open one connection, verify active=1, trigger one max_connections rejection, verify
		//    public `/metrics` hides `surrealdb_websocket_*`, then close cleanly (`normal`).
		let mut c1 = server.connect().await;
		c1.while_answering_pings(async {
			let active_scrape = server.scrape_metrics(true).await;
			assert!(
				active_scrape
					.lines()
					.any(|l| l.starts_with("surrealdb_websocket_active") && l.ends_with(" 1")),
				"expected surrealdb_websocket_active == 1 in:\n{active_scrape}"
			);

			let public_scrape = server.scrape_metrics(false).await;
			assert!(
				!public_scrape.contains("surrealdb_websocket_"),
				"websocket metrics must not appear on unauthenticated /metrics:\n{public_scrape}"
			);

			let rejected = server
				.http
				.get(format!("http://{}/rpc", server.address))
				.header(http::header::CONNECTION, "Upgrade")
				.header(http::header::UPGRADE, "websocket")
				.header(http::header::SEC_WEBSOCKET_VERSION, "13")
				.header(http::header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.header(http::header::SEC_WEBSOCKET_PROTOCOL, "json")
				.send()
				.await
				.expect("rejected upgrade");
			assert_eq!(rejected.status(), http::StatusCode::SERVICE_UNAVAILABLE);
		})
		.await;

		c1.close().await;
		tokio::time::timeout(Duration::from_secs(5), async {
			while server.rpc_state.websocket_limiter.active_connections() != 0 {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("c1 slot released");

		// 2. Trigger one `pong_timeout` closure (`idle_timeout: None` so only pong deadline can
		//    fire).
		server.rpc_state.websocket_limiter.set_config(WebsocketConfig {
			ping_frequency: Duration::from_millis(40),
			max_missed_pongs: NonZeroU32::new(2),
			idle_timeout: None,
			max_connections: NonZeroUsize::new(1),
		});
		let (mut muted, mute_writes) = connect_muteable(server.address).await;
		mute_writes.store(true, Ordering::Release);
		tokio::time::timeout(Duration::from_secs(5), async {
			while let Some(Ok(msg)) = muted.next().await {
				if matches!(msg, Message::Close(_)) {
					break;
				}
			}
		})
		.await
		.expect("muted peer closed on pong timeout");
		drop(muted);
		tokio::time::timeout(Duration::from_secs(5), async {
			while server.rpc_state.websocket_limiter.active_connections() != 0 {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("muted slot released");

		// 3. Trigger one `idle_timeout` closure (`ping_frequency: 5s` so only idle timeout can
		//    fire).
		server.rpc_state.websocket_limiter.set_config(WebsocketConfig {
			ping_frequency: Duration::from_secs(5),
			max_missed_pongs: NonZeroU32::new(3),
			idle_timeout: Some(Duration::from_millis(80)),
			max_connections: NonZeroUsize::new(1),
		});
		let mut idle = server.connect_raw().await;
		let _ = idle.wait_answering_pings(Duration::from_secs(5)).await.expect("idle closed");
		drop(idle);
		tokio::time::timeout(Duration::from_secs(5), async {
			while server.rpc_state.websocket_limiter.active_connections() != 0 {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("idle slot released");

		// 4. Scrape authenticated `/metrics` and verify active=0, closed counts for
		//    normal/pong_timeout/idle_timeout, age histograms, and rejected.
		let final_scrape = server.scrape_metrics(true).await;
		assert!(
			final_scrape
				.lines()
				.any(|l| l.starts_with("surrealdb_websocket_active") && l.ends_with(" 0")),
			"expected surrealdb_websocket_active == 0 in:\n{final_scrape}"
		);
		for reason in ["normal", "pong_timeout", "idle_timeout"] {
			assert!(
				final_scrape.lines().any(|l| {
					l.starts_with("surrealdb_websocket_closed_total{")
						&& l.contains(&format!("reason=\"{reason}\""))
						&& l.ends_with(" 1")
				}),
				"missing surrealdb_websocket_closed_total for {reason} in:\n{final_scrape}"
			);
			assert!(
				final_scrape.lines().any(|l| {
					l.starts_with("surrealdb_websocket_age_seconds_count{")
						&& l.contains(&format!("reason=\"{reason}\""))
						&& l.ends_with(" 1")
				}),
				"missing surrealdb_websocket_age_seconds_count for {reason} in:\n{final_scrape}"
			);
		}
		assert!(
			final_scrape.lines().any(|l| {
				l.starts_with("surrealdb_websocket_rejected_total{")
					&& l.contains("reason=\"max_connections\"")
					&& l.ends_with(" 1")
			}),
			"missing surrealdb_websocket_rejected_total for max_connections in:\n{final_scrape}"
		);
	});
}
