//! The auth rate limiter applies to scoped credential routes.
//!
//! The limiter reads its configuration from the environment once per process,
//! so this test owns its own test binary and sets that configuration before
//! the first request.

// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths)]
#![recursion_limit = "256"]

use std::net::SocketAddr;

use futures::{SinkExt, StreamExt};
use reqwest::{Client, StatusCode};
use surrealdb_core::CommunityComposer;
use surrealdb_core::kvs::Datastore;
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_server::ntw::client_ip::ClientIp;
use surrealdb_server::ntw::{RouterOptions, SurrealRouter};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::Message as WsMessage;
use tokio_util::sync::CancellationToken;

const BURST: u32 = 3;

async fn spawn_test_server(
	client_ip: ClientIp,
) -> (SocketAddr, CancellationToken, axum_server::Handle<SocketAddr>) {
	let (send, recv) = surrealdb_core::channel::bounded(128);
	let datastore = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.with_notify(send)
		.with_auth(true)
		.build_with_path("memory")
		.await
		.expect("datastore");
	let canceller = CancellationToken::new();
	let router = SurrealRouter::build::<CommunityComposer>(
		RouterOptions {
			client_ip,
			..RouterOptions::default()
		},
		datastore,
		recv,
		canceller.clone(),
		(),
	)
	.await
	.unwrap_or_else(|e| panic!("router: {e}"));
	let handle = axum_server::Handle::<SocketAddr>::new();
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
	(address, canceller, handle)
}

async fn next_ws_text<S>(ws: &mut S) -> String
where
	S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
	while let Some(msg) = ws.next().await {
		match msg.expect("ws frame") {
			WsMessage::Text(text) => return text.to_string(),
			WsMessage::Ping(_) | WsMessage::Pong(_) => continue,
			other @ (WsMessage::Binary(_) | WsMessage::Close(_) | WsMessage::Frame(_)) => {
				panic!("unexpected ws frame: {other:?}")
			}
		}
	}
	panic!("websocket closed before receiving text reply");
}

#[tokio::test]
async fn scoped_signin_spends_the_auth_rate_limit() {
	// SAFETY: this is the only test in this binary, and it sets the variables
	// before the server starts or any other thread reads the environment.
	unsafe {
		std::env::set_var("SURREAL_HTTP_AUTH_RATE_LIMIT_ENABLED", "true");
		std::env::set_var("SURREAL_HTTP_AUTH_RATE_LIMIT_BURST", BURST.to_string());
		std::env::set_var("SURREAL_HTTP_AUTH_RATE_LIMIT_PER_MINUTE", "1");
	}

	// 1. Scoped and unscoped HTTP `/signin` routes share one budget per socket IP.
	let (address, canceller, handle) = spawn_test_server(ClientIp::Socket).await;
	let client = Client::new();

	let mut statuses = Vec::new();
	for path in
		["/ns/foo/db/bar/signin", "/signin", "/ns/foo/db/bar/ac/users/signin", "/ac/admins/signin"]
	{
		let status = client
			.post(format!("http://{address}{path}"))
			.header("Content-Type", "application/json")
			.body(r#"{"user":"nobody","pass":"wrong"}"#)
			.send()
			.await
			.expect("request")
			.status();
		statuses.push(status);
	}
	assert!(
		statuses[..BURST as usize].iter().all(|s| *s != StatusCode::TOO_MANY_REQUESTS),
		"{statuses:?}"
	);
	assert_eq!(statuses[BURST as usize], StatusCode::TOO_MANY_REQUESTS, "{statuses:?}");

	// 2. Exhausting the budget on HTTP `/signin` also blocks `POST /rpc` `signin` and
	// `signup` from the same client address, while non-auth `POST /rpc` (`ping`)
	// continues to succeed.
	for method in ["signin", "signup"] {
		let rpc_status = client
			.post(format!("http://{address}/rpc"))
			.header("Content-Type", "application/json")
			.header("Accept", "application/json")
			.body(format!(
				r#"{{"id":1,"method":"{method}","params":[{{"user":"nobody","pass":"wrong"}}]}}"#
			))
			.send()
			.await
			.expect("rpc request")
			.status();
		assert_eq!(
			rpc_status,
			StatusCode::TOO_MANY_REQUESTS,
			"POST /rpc {method} must be rate-limited once the client budget is exhausted"
		);
	}
	let ping_status = client
		.post(format!("http://{address}/rpc"))
		.header("Content-Type", "application/json")
		.header("Accept", "application/json")
		.body(r#"{"id":1,"method":"ping"}"#)
		.send()
		.await
		.expect("rpc ping")
		.status();
	assert_eq!(ping_status, StatusCode::OK, "non-auth POST /rpc ping must not be rate-limited");

	canceller.cancel();
	handle.shutdown();

	// 3. `POST /rpc` `signin` and `signup` spend the client budget directly, and
	// `Authorization: Basic` on `POST /rpc` `signin` is not double-charged.
	let (xff_addr, xff_canceller, xff_handle) = spawn_test_server(ClientIp::XForwardedFor).await;

	// Client 10.10.0.1: exhausts budget purely via POST /rpc signin + signup.
	let mut rpc_statuses = Vec::new();
	for (i, method) in ["signin", "signup", "signin", "signin"].into_iter().enumerate() {
		let status = client
			.post(format!("http://{xff_addr}/rpc"))
			.header("X-Forwarded-For", "10.10.0.1")
			.header("Content-Type", "application/json")
			.header("Accept", "application/json")
			.body(format!(
				r#"{{"id":{i},"method":"{method}","params":[{{"user":"nobody","pass":"wrong"}}]}}"#
			))
			.send()
			.await
			.expect("rpc auth request")
			.status();
		rpc_statuses.push(status);
	}
	assert!(
		rpc_statuses[..BURST as usize].iter().all(|s| *s != StatusCode::TOO_MANY_REQUESTS),
		"{rpc_statuses:?}"
	);
	assert_eq!(rpc_statuses[BURST as usize], StatusCode::TOO_MANY_REQUESTS, "{rpc_statuses:?}");

	// Client 10.10.0.2: sends `Authorization: Basic` on `POST /rpc` with `signin`.
	// All `BURST` attempts must be admitted (1 token each, not 2), and the next one rejected.
	let mut basic_rpc_statuses = Vec::new();
	for i in 0..=BURST {
		let status = client
			.post(format!("http://{xff_addr}/rpc"))
			.header("X-Forwarded-For", "10.10.0.2")
			.header("Authorization", "Basic bm9ib2R5Ondyb25n")
			.header("Content-Type", "application/json")
			.header("Accept", "application/json")
			.body(format!(
				r#"{{"id":{i},"method":"signin","params":[{{"user":"nobody","pass":"wrong"}}]}}"#
			))
			.send()
			.await
			.expect("basic + rpc signin request")
			.status();
		basic_rpc_statuses.push(status);
	}
	assert!(
		basic_rpc_statuses[..BURST as usize].iter().all(|s| *s != StatusCode::TOO_MANY_REQUESTS),
		"Basic auth + POST /rpc signin must not double-charge: {basic_rpc_statuses:?}"
	);
	assert_eq!(
		basic_rpc_statuses[BURST as usize],
		StatusCode::TOO_MANY_REQUESTS,
		"{basic_rpc_statuses:?}"
	);

	// Client 10.10.0.3: refresh, revoke and the gRPC refresh route all spend the
	// sign-in budget, so the next sign-in is rejected.
	let rpc_post = |ip: &'static str, id: u32, method: &'static str, params: &'static str| {
		client
			.post(format!("http://{xff_addr}/rpc"))
			.header("X-Forwarded-For", ip)
			.header("Content-Type", "application/json")
			.header("Accept", "application/json")
			.body(format!(r#"{{"id":{id},"method":"{method}","params":{params}}}"#))
			.send()
	};
	let mut shared_statuses = Vec::new();
	shared_statuses.push(
		rpc_post("10.10.0.3", 0, "refresh", r#"[{"access":"a","refresh":"b"}]"#)
			.await
			.expect("refresh request")
			.status(),
	);
	shared_statuses.push(
		rpc_post("10.10.0.3", 1, "revoke", r#"[{"access":"a","refresh":"b"}]"#)
			.await
			.expect("revoke request")
			.status(),
	);
	shared_statuses.push(
		client
			.post(format!(
				"http://{xff_addr}/surrealdb.protocol.rpc.v1.SurrealDBService/RefreshTokens"
			))
			.header("X-Forwarded-For", "10.10.0.3")
			.header("Content-Type", "application/grpc")
			.body(Vec::<u8>::new())
			.send()
			.await
			.expect("grpc refresh request")
			.status(),
	);
	assert!(
		shared_statuses.iter().all(|s| *s != StatusCode::TOO_MANY_REQUESTS),
		"refresh, revoke and gRPC refresh within the burst must be admitted: {shared_statuses:?}"
	);
	let signin_after = rpc_post("10.10.0.3", 3, "signin", r#"[{"user":"nobody","pass":"wrong"}]"#)
		.await
		.expect("signin after refresh and revoke")
		.status();
	assert_eq!(
		signin_after,
		StatusCode::TOO_MANY_REQUESTS,
		"refresh, revoke and gRPC refresh must spend the sign-in budget: {shared_statuses:?}"
	);

	// Client 10.10.0.4: `signup` carrying `Authorization: Basic` is rejected by
	// the HTTP authentication layer before the RPC method runs, but each
	// attempt still spends the budget, so the fourth is rate-limited.
	let mut basic_signup_statuses = Vec::new();
	for i in 0..=BURST {
		let status = client
			.post(format!("http://{xff_addr}/rpc"))
			.header("X-Forwarded-For", "10.10.0.4")
			.header("Authorization", "Basic bm9ib2R5Ondyb25n")
			.header("Content-Type", "application/json")
			.header("Accept", "application/json")
			.body(format!(
				r#"{{"id":{i},"method":"signup","params":[{{"user":"nobody","pass":"wrong"}}]}}"#
			))
			.send()
			.await
			.expect("basic + rpc signup request")
			.status();
		basic_signup_statuses.push(status);
	}
	assert!(
		basic_signup_statuses[..BURST as usize].iter().all(|s| *s != StatusCode::TOO_MANY_REQUESTS),
		"{basic_signup_statuses:?}"
	);
	assert_eq!(
		basic_signup_statuses[BURST as usize],
		StatusCode::TOO_MANY_REQUESTS,
		"{basic_signup_statuses:?}"
	);

	xff_canceller.cancel();
	xff_handle.shutdown();

	// 4. WebSocket `/rpc` `signin` and `signup` messages spend the per-address budget
	// and preserve `ClientIp::Forwarded` last-element key derivation.
	let (fwd_addr, fwd_canceller, fwd_handle) = spawn_test_server(ClientIp::Forwarded).await;

	let mut ws_req = format!("ws://{fwd_addr}/rpc").into_client_request().expect("ws request");
	ws_req.headers_mut().insert("Sec-WebSocket-Protocol", "json".parse().unwrap());
	// Spoofed first `for=` element with proxy-appended `for=10.20.0.9`.
	ws_req.headers_mut().insert("Forwarded", "for=198.51.100.1, for=10.20.0.9".parse().unwrap());
	let (mut ws, _) = tokio_tungstenite::connect_async(ws_req).await.expect("ws connect");

	let mut ws_errors = Vec::new();
	for (i, method) in ["signin", "signup", "signin", "signin"].into_iter().enumerate() {
		ws.send(WsMessage::Text(
			format!(
				r#"{{"id":{i},"method":"{method}","params":[{{"user":"nobody","pass":"wrong"}}]}}"#
			)
			.into(),
		))
		.await
		.expect("ws send");
		let reply = next_ws_text(&mut ws).await;
		let json: serde_json::Value = serde_json::from_str(&reply).expect("valid json");
		let msg = json["error"]["message"].as_str().unwrap_or_default().to_string();
		ws_errors.push(msg);
	}
	assert!(
		ws_errors[..BURST as usize].iter().all(|m| !m.contains("Too many authentication attempts")),
		"first BURST WebSocket auth attempts must not be rate-limited: {ws_errors:?}"
	);
	assert!(
		ws_errors[BURST as usize].contains("Too many authentication attempts"),
		"fourth WebSocket auth attempt must be rate-limited: {ws_errors:?}"
	);

	// Non-auth WebSocket RPC (`ping`) on the same connection still succeeds.
	ws.send(WsMessage::Text(r#"{"id":99,"method":"ping"}"#.into())).await.expect("ws ping send");
	let ping_reply = next_ws_text(&mut ws).await;
	let ping_json: serde_json::Value = serde_json::from_str(&ping_reply).expect("valid json");
	assert!(
		ping_json.get("error").is_none(),
		"non-auth WebSocket ping must succeed even when auth is rate-limited: {ping_json}"
	);

	// Rotating the spoofed first `Forwarded` element on HTTP `/signin` still hits
	// the spent `10.20.0.9` bucket that the WebSocket messages exhausted.
	let spoofed_http_status = client
		.post(format!("http://{fwd_addr}/signin"))
		.header("Forwarded", "for=198.51.100.2, for=10.20.0.9")
		.header("Content-Type", "application/json")
		.body(r#"{"user":"nobody","pass":"wrong"}"#)
		.send()
		.await
		.expect("forwarded http signin")
		.status();
	assert_eq!(
		spoofed_http_status,
		StatusCode::TOO_MANY_REQUESTS,
		"WebSocket /rpc and HTTP /signin must share the proxy-appended Forwarded bucket"
	);

	let _ = ws.close(None).await;
	fwd_canceller.cancel();
	fwd_handle.shutdown();
}
