//! The server-wide bound on open gRPC transactions, exercised as each kind of caller reaches it:
//! an unauthenticated session with guest access on and off, a root user and a record user. Also
//! how the same bound relates to the WebSocket transport, which keeps its own, per-connection
//! counts.
//!
//! The bound is read from the environment once per process, so these tests live in a file of their
//! own and every test sets it before its first server starts.

// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths)]
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::Once;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value as Json, json};
use surrealdb_core::CommunityComposer;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_protocol::proto::rpc::v1 as rpc;
use surrealdb_protocol::proto::rpc::v1::surreal_db_service_client::SurrealDbServiceClient;
use surrealdb_protocol::proto::v1 as proto;
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_server::ntw::{RouterOptions, SurrealRouter};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

const USER: &str = "root";
const PASS: &str = "root";
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// The server-wide limit the tests are written against.
const LIMIT: usize = 128;
/// The per-session limit, which is the default and is not changed here.
const PER_SESSION: usize = 64;

fn configure_limit() {
	static ONCE: Once = Once::new();
	ONCE.call_once(|| {
		// SAFETY: every test calls this before starting a server, so no other thread of the
		// process has read the environment yet.
		unsafe {
			std::env::set_var("SURREAL_GRPC_MAX_TRANSACTIONS", LIMIT.to_string());
		}
	});
}

struct TestServer {
	address: SocketAddr,
	canceller: CancellationToken,
	handle: axum_server::Handle<SocketAddr>,
}

impl Drop for TestServer {
	fn drop(&mut self) {
		self.canceller.cancel();
		self.handle.shutdown();
	}
}

impl TestServer {
	/// Starts a server with authentication on, a root user, and a record access method `user`
	/// whose signup is open to anyone, with guest access `guest`.
	async fn start(guest: bool) -> Self {
		configure_limit();
		let (send, recv) = surrealdb_core::channel::bounded(128);
		let datastore = Datastore::builder()
			.with_capabilities(Capabilities::all().with_guest_access(guest))
			.with_notify(send)
			.with_auth(true)
			.build_with_path("memory")
			.await
			.expect("datastore");
		datastore.initialise_credentials(USER, PASS).await.expect("root credentials");
		let owner = Session::owner().with_ns("test").with_db("test");
		let responses = datastore
			.execute(
				"DEFINE ACCESS user ON DATABASE TYPE RECORD \
				 SIGNUP (CREATE user SET email = $email) \
				 SIGNIN (SELECT * FROM user WHERE email = $email) \
				 DURATION FOR SESSION 1h",
				&owner,
				None,
			)
			.await
			.expect("define the record access method");
		for response in responses {
			response.result.expect("the record access method is defined");
		}

		let canceller = CancellationToken::new();
		let router = SurrealRouter::build::<CommunityComposer>(
			RouterOptions::default(),
			datastore,
			recv,
			canceller.clone(),
			(),
		)
		.await
		.expect("router");
		router.spawn_notifications();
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
		Self {
			address,
			canceller,
			handle,
		}
	}

	async fn grpc(&self) -> SurrealDbServiceClient<Channel> {
		SurrealDbServiceClient::connect(format!("http://{}", self.address))
			.await
			.expect("raw gRPC client")
	}
}

/// The kinds of caller a session can belong to.
#[derive(Clone, Copy, Debug)]
enum Level {
	Anonymous,
	Root,
	Record,
}

fn context(session: &proto::Uuid, transaction: Option<proto::Uuid>) -> Option<rpc::RequestContext> {
	Some(rpc::RequestContext {
		session: Some(session.clone()),
		transaction,
		timeout: None,
	})
}

/// Attaches a session over gRPC and authenticates it as `level`.
async fn grpc_session(client: &mut SurrealDbServiceClient<Channel>, level: Level) -> proto::Uuid {
	let session = client
		.attach_session(rpc::AttachSessionRequest::default())
		.await
		.expect("attach")
		.into_inner()
		.session
		.expect("session id");
	match level {
		Level::Anonymous => {}
		Level::Root => {
			client
				.signin(rpc::SigninRequest {
					context: context(&session, None),
					access_method: Some(rpc::AccessMethod {
						method: Some(rpc::access_method::Method::User(rpc::UserCredentials {
							username: USER.to_string(),
							password: PASS.to_string(),
							..Default::default()
						})),
					}),
				})
				.await
				.expect("root signin");
		}
		Level::Record => {
			client
				.signup(rpc::SignupRequest {
					context: context(&session, None),
					credentials: Some(rpc::RecordCredentials {
						namespace: "test".to_string(),
						database: "test".to_string(),
						access: "user".to_string(),
						variables: Some(proto::Variables::from_iter([(
							"email".to_string(),
							proto::Value::string(format!("{}@example.com", uuid_text(&session))),
						)])),
					}),
				})
				.await
				.expect("record signup");
		}
	}
	session
}

fn uuid_text(id: &proto::Uuid) -> String {
	id.to_uuid().expect("a uuid").simple().to_string()
}

/// Begins transactions on freshly attached sessions of `level` until one is refused, and returns
/// how many were opened and the refusal.
async fn fill(
	client: &mut SurrealDbServiceClient<Channel>,
	level: Level,
	attempts: usize,
) -> (usize, Option<tonic::Status>) {
	let mut opened = 0;
	for _ in 0..attempts {
		let session = grpc_session(client, level).await;
		for _ in 0..PER_SESSION {
			match client
				.begin_transaction(rpc::BeginTransactionRequest {
					context: context(&session, None),
				})
				.await
			{
				Ok(_) => opened += 1,
				Err(status) => return (opened, Some(status)),
			}
		}
	}
	(opened, None)
}

/// The bound counts the transactions of a caller at every level the same way: the sessions of
/// each level are admitted up to it exactly, and the next `begin` is refused with the same error.
async fn the_bound_holds_for(level: Level, guest: bool) {
	let server = TestServer::start(guest).await;
	let mut client = server.grpc().await;
	let (opened, refusal) = fill(&mut client, level, 2 * LIMIT / PER_SESSION).await;
	let refusal = refusal.unwrap_or_else(|| {
		panic!(
			"{level:?} (guest access {guest}) opened {opened} transactions and was never refused"
		)
	});
	assert_eq!(opened, LIMIT, "{level:?} (guest access {guest}): {refusal}");
	assert_eq!(refusal.code(), tonic::Code::InvalidArgument, "{refusal}");
	client.health(rpc::HealthRequest::default()).await.expect("health after the refusal");
}

#[tokio::test]
async fn the_grpc_bound_holds_for_an_anonymous_session_with_guest_access() {
	the_bound_holds_for(Level::Anonymous, true).await;
}

#[tokio::test]
async fn the_grpc_bound_holds_for_an_anonymous_session_without_guest_access() {
	the_bound_holds_for(Level::Anonymous, false).await;
}

#[tokio::test]
async fn the_grpc_bound_holds_for_a_root_session() {
	the_bound_holds_for(Level::Root, false).await;
}

#[tokio::test]
async fn the_grpc_bound_holds_for_a_record_session() {
	the_bound_holds_for(Level::Record, false).await;
}

/// Whether a `begin` by a new session of `level` is admitted while anonymous sessions hold every
/// slot the server has.
async fn admitted_while_anonymous_callers_hold_every_slot(
	level: Level,
) -> Result<(), tonic::Status> {
	let server = TestServer::start(true).await;
	let mut client = server.grpc().await;
	let (opened, refusal) = fill(&mut client, Level::Anonymous, 2 * LIMIT / PER_SESSION).await;
	assert_eq!((opened, refusal.is_some()), (LIMIT, true), "the anonymous callers fill the bound");

	let session = grpc_session(&mut client, level).await;
	client
		.begin_transaction(rpc::BeginTransactionRequest {
			context: context(&session, None),
		})
		.await
		.map(|_| ())
}

/// While anonymous sessions hold every slot an anonymous caller may take, a root user can still
/// begin a transaction. That is the property of a bound that is split by caller or that reserves
/// room for authenticated sessions. The single bound shared by every caller does not provide it:
/// anonymous sessions that hold all of it refuse every user's `begin` for as long as they are kept
/// open.
#[tokio::test]
#[ignore = "the single shared bound lets anonymous sessions refuse a root user's begin"]
async fn anonymous_callers_holding_the_bound_do_not_starve_a_root_user() {
	admitted_while_anonymous_callers_hold_every_slot(Level::Root)
		.await
		.expect("a root user can still begin a transaction");
}

/// The same property for a record user: anonymous sessions that hold every slot an anonymous
/// caller may take leave room for a record user's `begin`, which the single shared bound does not.
#[tokio::test]
#[ignore = "the single shared bound lets anonymous sessions refuse a record user's begin"]
async fn anonymous_callers_holding_the_bound_do_not_starve_a_record_user() {
	admitted_while_anonymous_callers_hold_every_slot(Level::Record)
		.await
		.expect("a record user can still begin a transaction");
}

// ------------------------------
// WebSocket
// ------------------------------

struct Ws {
	stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
	next_id: u64,
}

impl Ws {
	async fn connect(server: &TestServer) -> Self {
		let mut request =
			format!("ws://{}/rpc", server.address).into_client_request().expect("a request");
		request
			.headers_mut()
			.insert("Sec-WebSocket-Protocol", "json".parse().expect("a protocol header"));
		let (stream, _) = connect_async(request).await.expect("a connection");
		Self {
			stream,
			next_id: 0,
		}
	}

	async fn call(&mut self, session: Option<&str>, method: &str, params: Json) -> Json {
		self.next_id += 1;
		let id = self.next_id;
		let mut body = json!({ "id": id, "method": method, "params": params });
		if let Some(session) = session {
			body["session"] = json!(session);
		}
		self.stream.send(Message::Text(body.to_string().into())).await.expect("a request");
		loop {
			let message = tokio::time::timeout(READ_TIMEOUT, self.stream.next())
				.await
				.expect("a response within the read timeout")
				.expect("an open connection")
				.expect("a message");
			let text = match message {
				Message::Text(text) => text.to_string(),
				Message::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
				Message::Ping(_) | Message::Pong(_) | Message::Close(_) | Message::Frame(_) => {
					continue;
				}
			};
			let response: Json = serde_json::from_str(&text).expect("a JSON response");
			if response["id"] == json!(id) {
				return response;
			}
		}
	}

	/// Attaches a session, authenticated as `level` (root credentials, or an open record signup).
	async fn session(&mut self, level: Level) -> String {
		let session = uuid::Uuid::new_v4().to_string();
		let attached = self.call(Some(&session), "attach", json!([])).await;
		assert!(attached.get("error").is_none(), "{attached}");
		let authenticated = match level {
			Level::Anonymous => return session,
			Level::Root => {
				self.call(Some(&session), "signin", json!([{ "user": USER, "pass": PASS }])).await
			}
			Level::Record => {
				self.call(
					Some(&session),
					"signup",
					json!([{ "ns": "test", "db": "test", "ac": "user", "email": session }]),
				)
				.await
			}
		};
		assert!(authenticated.get("error").is_none(), "{authenticated}");
		session
	}

	/// Begins transactions on `session` (the connection's own when `None`) until one is refused
	/// and returns how many were opened.
	async fn begin_all(&mut self, session: Option<&str>) -> usize {
		let mut opened = 0;
		loop {
			let response = self.call(session, "begin", json!([])).await;
			if response.get("error").is_some() {
				return opened;
			}
			opened += 1;
		}
	}
}

/// What the WebSocket transport admits from callers of `level` that open `connections`
/// connections with `sessions` attached sessions each.
async fn websocket_transactions(
	server: &TestServer,
	level: Level,
	connections: usize,
	sessions: usize,
) -> usize {
	let mut total = 0;
	let mut held = Vec::new();
	for _ in 0..connections {
		let mut ws = Ws::connect(server).await;
		total += ws.begin_all(None).await;
		for _ in 0..sessions {
			let session = ws.session(level).await;
			total += ws.begin_all(Some(&session)).await;
		}
		held.push(ws);
	}
	drop(held);
	total
}

/// A WebSocket session is bounded per session at every level, whether or not guest access is on.
/// The number of connections is not bounded.
#[tokio::test]
async fn websocket_transactions_are_bounded_per_session_at_every_level() {
	for (level, guest) in [
		(Level::Anonymous, true),
		(Level::Anonymous, false),
		(Level::Root, false),
		(Level::Record, false),
	] {
		let server = TestServer::start(guest).await;
		let mut ws = Ws::connect(&server).await;
		let session = ws.session(level).await;
		let opened = ws.begin_all(Some(&session)).await;
		assert_eq!(opened, PER_SESSION, "{level:?} (guest access {guest})");
	}
}

/// A server-wide bound on the WebSocket transport would keep anonymous callers from holding more
/// open transactions than the bound the gRPC transport enforces. No count that spans connections
/// exists, so the gRPC bound does not cover what an anonymous caller can pin through WebSocket: 6
/// connections of 3 sessions and a default session each is 24 sessions, 1,536 transactions, 12
/// times the gRPC bound on the same server.
#[tokio::test]
#[ignore = "the WebSocket transport has no server-wide bound on open transactions"]
async fn anonymous_websocket_callers_cannot_hold_more_transactions_than_the_server_wide_bound() {
	let server = TestServer::start(true).await;
	let total = websocket_transactions(&server, Level::Anonymous, 6, 3).await;
	assert!(
		total <= LIMIT,
		"anonymous WebSocket callers held {total} transactions open at once; the gRPC bound is {LIMIT}"
	);
}
