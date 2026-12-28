use std::collections::HashSet;
use std::sync::Arc;

use async_channel::Receiver;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use surrealdb_types::{ConnectionError, ValidationError};
use tokio::net::TcpStream;
use tokio::sync::{RwLock, watch};
use tokio::time;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::error::{CapacityError, Error as WsError};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::SEC_WEBSOCKET_PROTOCOL;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};
use uuid::Uuid;

use super::{
	Flush, HandleResult, PATH, PING_INTERVAL, ROUTE_BATCH, SessionState, WsMessage, answer_frame,
	create_ping_message, handle_response, handle_route, handle_session, replay_session,
	reset_sessions, reset_sessions_on_oversized_message, take_for_caller,
};
use crate::conn::{self, Route, Router};
use crate::engine::{IntervalStream, SessionError};
use crate::method::BoxFuture;
#[cfg(any(feature = "native-tls", feature = "rustls"))]
use crate::opt::Tls;
use crate::opt::{Endpoint, WaitFor};
use crate::types::HashMap;
use crate::{Error, ExtraFeatures, SessionClone, Surreal};

pub(crate) const NAGLE_ALG: bool = false;

type MessageSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;
type MessageStream = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;
type Sessions = HashMap<Uuid, Result<Arc<SessionState>, SessionError>>;

// ============================================================================
// Platform Implementation
// ============================================================================

impl WsMessage for Message {
	fn binary(payload: Vec<u8>) -> Self {
		Message::Binary(payload.into())
	}

	fn as_binary(&self) -> Option<&[u8]> {
		if let Message::Binary(data) = self {
			Some(data)
		} else {
			None
		}
	}

	fn should_process(&self) -> bool {
		matches!(self, Message::Binary(_))
	}

	fn log_description(&self) -> &'static str {
		match self {
			Message::Text(_) => "text message",
			Message::Binary(_) => "binary message",
			Message::Ping(_) => "ping",
			Message::Pong(_) => "pong",
			Message::Frame(_) => "raw frame",
			Message::Close(_) => "close message",
		}
	}
}

#[cfg(any(feature = "native-tls", feature = "rustls"))]
impl From<Tls> for Connector {
	fn from(tls: Tls) -> Self {
		match tls {
			#[cfg(feature = "native-tls")]
			Tls::Native(config) => Self::NativeTls(config),
			#[cfg(feature = "rustls")]
			Tls::Rust(config) => Self::Rustls(std::sync::Arc::new(config)),
		}
	}
}

pub(crate) async fn connect(
	endpoint: &Endpoint,
	config: Option<WebSocketConfig>,
	#[cfg_attr(not(any(feature = "native-tls", feature = "rustls")), expect(unused_variables))]
	maybe_connector: Option<Connector>,
) -> crate::Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
	let mut request = (&endpoint.url).into_client_request().map_err(|err| {
		Error::validation(format!("Invalid URL: {}", err), ValidationError::InvalidRequest)
	})?;

	request.headers_mut().insert(
		SEC_WEBSOCKET_PROTOCOL,
		HeaderValue::from_static(surrealdb_rpc::wire::PROTOCOLS_HEADER),
	);

	#[cfg(any(feature = "native-tls", feature = "rustls"))]
	let (socket, _) = tokio_tungstenite::connect_async_tls_with_config(
		request,
		config,
		NAGLE_ALG,
		maybe_connector,
	)
	.await
	.map_err(|err| {
		Error::connection(format!("WebSocket error: {}", err), ConnectionError::ConnectionFailed)
	})?;

	#[cfg(not(any(feature = "native-tls", feature = "rustls")))]
	let (socket, _) = tokio_tungstenite::connect_async_with_config(request, config, NAGLE_ALG)
		.await
		.map_err(|err| {
		Error::connection(format!("WebSocket error: {}", err), ConnectionError::ConnectionFailed)
	})?;

	Ok(socket)
}

impl crate::Connection for super::Client {}
impl conn::Sealed for super::Client {
	#[allow(private_interfaces)]
	fn connect(
		mut address: Endpoint,
		capacity: usize,
		session_clone: Option<crate::SessionClone>,
	) -> BoxFuture<'static, crate::Result<Surreal<Self>>> {
		Box::pin(async move {
			address.url = address
				.url
				.join(PATH)
				.map_err(|e| Error::validation(e.to_string(), ValidationError::InvalidRequest))?;
			#[cfg(any(feature = "native-tls", feature = "rustls"))]
			let maybe_connector = address.config.tls_config.clone().map(Connector::from);
			#[cfg(not(any(feature = "native-tls", feature = "rustls")))]
			let maybe_connector = None;

			let ws_config = WebSocketConfig::default()
				.read_buffer_size(address.config.websocket.read_buffer_size)
				.max_message_size(address.config.websocket.max_message_size)
				.max_frame_size(address.config.websocket.max_message_size)
				.max_write_buffer_size(address.config.websocket.max_write_buffer_size)
				.write_buffer_size(address.config.websocket.write_buffer_size);

			let socket = connect(&address, Some(ws_config), maybe_connector.clone()).await?;

			let (route_tx, route_rx) = match capacity {
				0 => async_channel::unbounded(),
				capacity => async_channel::bounded(capacity),
			};
			let config = address.config.clone();
			let session_clone = session_clone.unwrap_or_else(SessionClone::new);

			tokio::spawn(run_router(
				address,
				maybe_connector,
				ws_config,
				socket,
				route_rx,
				session_clone.router_receiver(),
			));

			let mut features = HashSet::new();
			features.insert(ExtraFeatures::LiveQueries);

			let waiter = watch::channel(Some(WaitFor::Connection));
			let router = Router::from_route_sender(route_tx, features, config);

			Ok((router, waiter, session_clone).into())
		})
	}
}

// ============================================================================
// Router State
// ============================================================================

/// Router state for native WebSocket connections.
struct RouterState {
	sessions: Sessions,
	sink: RwLock<MessageSink>,
	stream: RwLock<MessageStream>,
}

impl RouterState {
	fn new(sink: MessageSink, stream: MessageStream) -> Self {
		RouterState {
			sessions: HashMap::new(),
			sink: RwLock::new(sink),
			stream: RwLock::new(stream),
		}
	}

	async fn update_connection(&self, sink: MessageSink, stream: MessageStream) {
		*self.sink.write().await = sink;
		*self.stream.write().await = stream;
	}
}

// ============================================================================
// Router
// ============================================================================

async fn router_reconnect(
	maybe_connector: &Option<Connector>,
	config: &WebSocketConfig,
	state: &RouterState,
	endpoint: &Endpoint,
) {
	loop {
		trace!("Reconnecting...");
		match connect(endpoint, Some(*config), maybe_connector.clone()).await {
			Ok(s) => {
				let (new_sink, new_stream) = s.split();
				state.update_connection(new_sink, new_stream).await;
				// Replay state for ALL sessions
				for (session_id, session_result) in state.sessions.to_vec() {
					if let Ok(session_state) = session_result
						&& !session_state.unattached.load(std::sync::atomic::Ordering::SeqCst)
					{
						replay_session::<Message, _, _>(session_id, &session_state, &state.sink)
							.await
							.ok();
					}
				}
				trace!("Reconnected successfully");
				break;
			}
			Err(error) => {
				trace!("Failed to reconnect; {error}");
				time::sleep(time::Duration::from_secs(1)).await;
			}
		}
	}
}

pub(crate) async fn run_router(
	endpoint: Endpoint,
	maybe_connector: Option<Connector>,
	config: WebSocketConfig,
	socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
	route_rx: Receiver<Route>,
	session_rx: crate::RouterSessions,
) {
	let ping: Message = create_ping_message();

	let (socket_sink, socket_stream) = socket.split();
	let state = Arc::new(RouterState::new(socket_sink, socket_stream));

	'router: loop {
		let mut interval = time::interval(PING_INTERVAL);
		interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
		let mut pinger = IntervalStream::new(interval);

		reset_sessions(&state.sessions).await;

		loop {
			tokio::select! {
				biased;

				session = session_rx.recv() => {
					let Ok(session_id) = session else {
						break 'router
					};
					handle_session::<Message, _, _>(session_id, &state.sessions, &state.sink).await;
				}
				route = route_rx.recv() => {
					let Ok(route) = route else {
						match state.sink.write().await.send(Message::Close(None)).await {
							Ok(..) => trace!("Connection closed successfully"),
							Err(error) => warn!("Failed to close database connection; {error}")
						}
						break 'router;
					};

					// The requests already queued are written together and flushed once, so
					// a burst of requests costs one write to the socket rather than one each.
					let mut route = route;
					let mut written = 1;
					loop {
						// Apply any session-lifecycle events that were enqueued before this
						// query. The session channel is separate from the route channel, so a
						// freshly registered or cloned session may not have been processed
						// yet; receiving this route establishes a happens-before with the
						// sender, so those earlier events are now observable and one drain
						// pass suffices.
						while let Ok(session_id) = session_rx.try_recv() {
							handle_session::<Message, _, _>(session_id, &state.sessions, &state.sink).await;
						}

						match handle_route::<Message, _, _>(
							route, config.max_message_size, &state.sessions, &state.sink, Flush::Later
						).await {
							HandleResult::Ok => {}
							HandleResult::Disconnected => {
								// The requests already written in this batch are lost with the
								// connection: their callers are answered now, not after a
								// reconnection that may take as long as the outage.
								reset_sessions(&state.sessions).await;
								router_reconnect(&maybe_connector, &config, &state, &endpoint).await;
								continue 'router;
							}
						}
						if written == ROUTE_BATCH {
							break;
						}
						match route_rx.try_recv() {
							Ok(next) => {
								route = next;
								written += 1;
							}
							Err(_) => break,
						}
					}
					if let Err(error) = state.sink.write().await.flush().await {
						trace!("failed to flush requests to the server; {error:?}");
						// The batch was written to the sink but never reached the server: its
						// callers, and every other request in flight on the connection, are
						// answered with the connection's failure before it is re-established.
						reset_sessions(&state.sessions).await;
						router_reconnect(&maybe_connector, &config, &state, &endpoint).await;
						continue 'router;
					}
				}
				result = async { state.stream.write().await.next().await } => {
					let Some(result) = result else {
						router_reconnect(&maybe_connector, &config, &state, &endpoint).await;
						continue 'router;
					};

					match result {
						Ok(message) => {
							// A response to a request with nothing to replay goes to its caller
							// as it arrived, and is read on the caller's task, so the router
							// decodes none of it.
							if let Message::Binary(bytes) = &message
								&& let Some(pending) = take_for_caller(bytes, &state.sessions)
							{
								answer_frame(bytes.clone(), pending);
								continue;
							}
							match handle_response::<Message, _, _>(
								&message, config.max_message_size, &state.sessions, &state.sink
							).await {
								HandleResult::Ok => continue,
								HandleResult::Disconnected => {
									router_reconnect(&maybe_connector, &config, &state, &endpoint).await;
									continue 'router;
								}
							}
						}
						Err(error) => {
							if let WsError::Capacity(CapacityError::MessageTooLong {
								size,
								max_size,
							}) = error
							{
								let surfaced = reset_sessions_on_oversized_message(
									&state.sessions,
									size,
									max_size,
								)
								.await;
								warn!("{surfaced}");
							} else {
								reset_sessions(&state.sessions).await;
								if matches!(error, WsError::ConnectionClosed) {
									trace!("Connection successfully closed on the server");
								} else {
									trace!("{error}");
								}
							}
							router_reconnect(&maybe_connector, &config, &state, &endpoint).await;
							continue 'router;
						}
					}
				}
				_ = pinger.next() => {
					trace!("Pinging the server");
					if let Err(error) = state.sink.write().await.send(ping.clone()).await {
						trace!("failed to ping the server; {error:?}");
						router_reconnect(&maybe_connector, &config, &state, &endpoint).await;
						continue 'router;
					}
				}
			}
		}
	}
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;
	use std::io::Write;
	use std::net::SocketAddr;
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};

	use flate2::Compression;
	use flate2::write::GzEncoder;
	use futures::{SinkExt, StreamExt};
	use rand::Rng;
	use surrealdb_rpc::{DbResponse, DbResult, QueryResultBuilder};
	use tokio::net::TcpListener;
	use tokio::task::JoinHandle;
	use tokio_tungstenite::accept_hdr_async;
	use tokio_tungstenite::tungstenite::Message;
	use tokio_tungstenite::tungstenite::handshake::server::{
		Callback, ErrorResponse, Request, Response,
	};
	use tokio_tungstenite::tungstenite::http::HeaderValue;
	use tokio_tungstenite::tungstenite::http::header::SEC_WEBSOCKET_PROTOCOL;
	use tokio_tungstenite::tungstenite::protocol::frame::Frame;
	use tokio_tungstenite::tungstenite::protocol::frame::coding::{Data, OpCode};
	use uuid::Uuid;
	use web_time::SystemTime;

	use super::super::Ws;
	use crate::Surreal;
	use crate::opt::{Config, WebsocketConfig};
	use crate::types::{Array, SurrealValue, Value};

	#[derive(SurrealValue)]
	#[surreal(crate = "crate::types")]
	struct IncomingRpc {
		id: Option<Value>,
		method: String,
		params: Option<Vec<Value>>,
		#[surreal(rename = "session")]
		session_id: Option<Uuid>,
	}

	struct CborSubprotocol;

	impl Callback for CborSubprotocol {
		#[allow(clippy::result_large_err)]
		fn on_request(
			self,
			_request: &Request,
			mut response: Response,
		) -> Result<Response, ErrorResponse> {
			response.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, HeaderValue::from_static("cbor"));
			Ok(response)
		}
	}

	async fn spawn_mock_ws_server() -> (SocketAddr, Arc<AtomicUsize>, JoinHandle<()>) {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let accepted = Arc::new(AtomicUsize::new(0));
		let accepted_counter = Arc::clone(&accepted);

		let handle = tokio::spawn(async move {
			while let Ok((tcp, _)) = listener.accept().await {
				accepted_counter.fetch_add(1, Ordering::SeqCst);
				tokio::spawn(async move {
					let Ok(mut ws) = accept_hdr_async(tcp, CborSubprotocol).await else {
						return;
					};

					// Per-connection state: only populated if `let` is sent on
					// THIS connection, proving session replay ran after reconnect.
					let mut vars: BTreeMap<String, Value> = BTreeMap::new();

					while let Some(Ok(msg)) = ws.next().await {
						let Message::Binary(bytes) = msg else {
							continue;
						};
						let Ok(val) = surrealdb_rpc::wire::decode(&bytes) else {
							continue;
						};
						let Ok(req) = IncomingRpc::from_value(val) else {
							continue;
						};
						let Some(id) = req.id else {
							// Fire-and-forget commands (`ping` keepalive, `detach`).
							continue;
						};

						let mut fragment_64k = false;
						let db_result = match req.method.as_str() {
							"version" => DbResult::Other(Value::String("4.0.0".to_string())),
							"attach" | "use" => DbResult::Other(Value::None),
							"let" => {
								if let Some(params) = req.params {
									let mut iter = params.into_iter();
									if let (Some(Value::String(key)), Some(value)) =
										(iter.next(), iter.next())
									{
										vars.insert(key, value);
									}
								}
								DbResult::Other(Value::None)
							}
							"query" => {
								let sql = req
									.params
									.as_ref()
									.and_then(|p| p.first())
									.and_then(|v| {
										if let Value::String(s) = v {
											Some(s.as_str())
										} else {
											None
										}
									})
									.unwrap_or("");
								let out = match sql {
									"RETURN 'big'" => Value::String("x".repeat(4096)),
									"RETURN 'fragmented'" => {
										fragment_64k = true;
										Value::String("x".repeat(160 * 1024))
									}
									"RETURN $greeting" => {
										vars.get("greeting").cloned().unwrap_or(Value::None)
									}
									_ => Value::String("ok".to_string()),
								};
								let qr =
									QueryResultBuilder::started_now().finish_with_result(Ok(out));
								DbResult::Query(vec![qr])
							}
							_ => DbResult::Other(Value::None),
						};

						let response = DbResponse::success(Some(id), req.session_id, db_result);
						let encoded = surrealdb_rpc::wire::encode(&response.into_value()).unwrap();

						if fragment_64k {
							const FRAGMENT: usize = 64 * 1024;
							let payload = tokio_tungstenite::tungstenite::Bytes::from(encoded);
							let mut at = 0;
							while at < payload.len() {
								let end = (at + FRAGMENT).min(payload.len());
								let opcode = if at == 0 {
									OpCode::Data(Data::Binary)
								} else {
									OpCode::Data(Data::Continue)
								};
								let frame = Frame::message(
									payload.slice(at..end),
									opcode,
									end == payload.len(),
								);
								if ws.send(Message::Frame(frame)).await.is_err() {
									break;
								}
								at = end;
							}
						} else if ws.send(Message::Binary(encoded.into())).await.is_err() {
							break;
						}
					}
				});
			}
		});

		(addr, accepted, handle)
	}

	#[test_log::test(tokio::test)]
	async fn oversized_single_frame_response_names_limit_and_reconnects_cleanly() {
		let (addr, accepted, server) = spawn_mock_ws_server().await;

		let config =
			Config::new().websocket(WebsocketConfig::new().max_message_size(1024)).unwrap();
		let db = Surreal::new::<Ws>((addr, config)).await.unwrap();
		db.set("greeting", "hello").await.unwrap();

		let err = db.query("RETURN 'big'").await.unwrap_err();
		assert!(err.is_connection(), "expected connection error, got {err:?}");
		let msg = err.to_string();
		assert!(msg.contains("1024 bytes"), "expected configured limit in error: {msg}");
		assert!(msg.contains("Config::websocket"), "expected Config::websocket in error: {msg}");
		assert!(
			msg.contains("WebsocketConfig::max_message_size"),
			"expected WebsocketConfig::max_message_size in error: {msg}"
		);
		assert!(!msg.contains("Connection reset"), "must not degrade to Connection reset: {msg}");

		// Subsequent small query must succeed after automatic reconnect and replay.
		let mut res = db.query("RETURN $greeting").await.unwrap();
		let greeting: Option<String> = res.take(0).unwrap();
		assert_eq!(greeting.as_deref(), Some("hello"));
		assert!(
			accepted.load(Ordering::SeqCst) >= 2,
			"expected router to reconnect onto a fresh socket"
		);

		drop(db);
		server.abort();
	}

	#[test_log::test(tokio::test)]
	async fn oversized_fragmented_response_names_limit_and_reconnects_cleanly() {
		let (addr, accepted, server) = spawn_mock_ws_server().await;

		let limit = 100 * 1024;
		let config =
			Config::new().websocket(WebsocketConfig::new().max_message_size(limit)).unwrap();
		let db = Surreal::new::<Ws>((addr, config)).await.unwrap();

		let err = db.query("RETURN 'fragmented'").await.unwrap_err();
		assert!(err.is_connection(), "expected connection error, got {err:?}");
		let msg = err.to_string();
		assert!(msg.contains(&format!("{limit} bytes")), "expected limit in error: {msg}");
		assert!(
			msg.contains(&format!("{} bytes", 128 * 1024)),
			"expected accumulated fragment size in error: {msg}"
		);
		assert!(msg.contains("Config::websocket"), "expected Config::websocket in error: {msg}");
		assert!(
			msg.contains("WebsocketConfig::max_message_size"),
			"expected WebsocketConfig::max_message_size in error: {msg}"
		);
		assert!(!msg.contains("Connection reset"), "must not degrade to Connection reset: {msg}");

		let mut res = db.query("RETURN 'small'").await.unwrap();
		let small: Option<String> = res.take(0).unwrap();
		assert_eq!(small.as_deref(), Some("ok"));
		assert!(accepted.load(Ordering::SeqCst) >= 2);

		drop(db);
		server.abort();
	}

	#[test_log::test(tokio::test)]
	async fn any_engine_ws_oversized_response_names_limit_and_reconnects_cleanly() {
		let (addr, accepted, server) = spawn_mock_ws_server().await;

		let config =
			Config::new().websocket(WebsocketConfig::new().max_message_size(1024)).unwrap();
		let db = crate::engine::any::connect((format!("ws://{addr}"), config)).await.unwrap();

		let err = db.query("RETURN 'big'").await.unwrap_err();
		let msg = err.to_string();
		assert!(msg.contains("1024 bytes"), "expected configured limit in error: {msg}");
		assert!(msg.contains("Config::websocket"), "expected Config::websocket in error: {msg}");
		assert!(
			msg.contains("WebsocketConfig::max_message_size"),
			"expected WebsocketConfig::max_message_size in error: {msg}"
		);

		let mut res = db.query("RETURN 'small'").await.unwrap();
		let small: Option<String> = res.take(0).unwrap();
		assert_eq!(small.as_deref(), Some("ok"));
		assert!(accepted.load(Ordering::SeqCst) >= 2);

		drop(db);
		server.abort();
	}

	#[test_log::test(tokio::test)]
	async fn max_message_size_smaller_than_handshake_reply_surfaces_limit_instead_of_reset() {
		let (addr, _accepted, server) = spawn_mock_ws_server().await;

		let config = Config::new().websocket(WebsocketConfig::new().max_message_size(8)).unwrap();
		let err = Surreal::new::<Ws>((addr, config)).await.unwrap_err();
		let msg = err.to_string();
		assert!(msg.contains("8 bytes"), "expected 8-byte limit in error: {msg}");
		assert!(msg.contains("Config::websocket"), "expected Config::websocket in error: {msg}");
		assert!(
			msg.contains("WebsocketConfig::max_message_size"),
			"expected WebsocketConfig::max_message_size in error: {msg}"
		);
		assert!(!msg.contains("Connection reset"), "must not degrade to Connection reset: {msg}");

		server.abort();
	}

	#[test_log::test]
	fn large_vector_serialisation_bench() {
		let timed = |func: &dyn Fn() -> Vec<u8>| {
			let start = SystemTime::now();
			let r = func();
			(start.elapsed().unwrap(), r)
		};
		let compress = |v: &Vec<u8>| {
			let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
			encoder.write_all(v).unwrap();
			encoder.finish().unwrap()
		};
		let vector_size = if cfg!(debug_assertions) {
			200_000
		} else {
			2_000_000
		};
		let mut vector: Vec<i32> = Vec::new();
		let mut rng = rand::rng();
		for _ in 0..vector_size {
			vector.push(rng.random());
		}
		let mut results = vec![];

		let vector = Value::Array(Array::from(vector));

		const CBOR: &str = "CBOR Vec<Value>";
		const CBOR_COMPRESSED: &str = "CBOR Compressed Vec<Value>";
		{
			let (duration, payload) = timed(&|| surrealdb_rpc::wire::encode(&vector).unwrap());
			results.push((payload.len(), CBOR, duration, 1.0));

			let (compression_duration, payload) = timed(&|| compress(&payload));
			let duration = duration + compression_duration;
			results.push((payload.len(), CBOR_COMPRESSED, duration, 1.0));
		}

		results.sort_by_key(|(a, _, _, _)| *a);
		for (size, name, duration, factor) in &results {
			info!("{name} - Size: {size} - Duration: {duration:?} - Factor: {factor}");
		}

		let results: Vec<&str> = results.into_iter().map(|(_, name, _, _)| name).collect();
		assert_eq!(results, vec![CBOR_COMPRESSED, CBOR])
	}
}
