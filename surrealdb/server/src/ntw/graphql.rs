use std::str::FromStr;
use std::sync::Arc;

use async_graphql::Data;
use async_graphql::http::{ALL_WEBSOCKET_PROTOCOLS, WebSocketProtocols, WsMessage};
use axum::extract::ws::{CloseFrame, Message};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::HeaderMap;
use axum::http::header::SEC_WEBSOCKET_PROTOCOL;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Extension, Router};
use futures_util::{SinkExt, StreamExt, future};
use surrealdb_core::dbs::Session;
use surrealdb_rpc::capabilities::RouteTarget;
use tower_http::limit::RequestBodyLimitLayer;
use tracing::instrument;

use crate::cnf::HTTP_MAX_GRAPHQL_BODY_SIZE;
use crate::graphql::GraphQLService;
use crate::ntw::AppState;
use crate::ntw::error::Error as NetError;
use crate::rpc::RpcState;
use crate::rpc::socket::{RpcSocket, RpcUpgrade};

pub fn router() -> Router<Arc<RpcState>> {
	Router::new()
		.route("/graphql", get(ws_handler).post_service(GraphQLService::new()))
		.route_layer(DefaultBodyLimit::disable())
		.layer(RequestBodyLimitLayer::new(*HTTP_MAX_GRAPHQL_BODY_SIZE))
}

#[instrument(skip_all)]
async fn ws_handler(
	ws: RpcUpgrade,
	headers: HeaderMap,
	Extension(state): Extension<AppState>,
	Extension(session): Extension<Session>,
	State(rpc_state): State<Arc<RpcState>>,
) -> impl IntoResponse {
	let datastore = &state.datastore;

	if !datastore.allows_http_route(&RouteTarget::GraphQL) {
		warn!(
			"Capabilities denied HTTP route request attempt, target: '{}'",
			&RouteTarget::GraphQL
		);
		return NetError::ForbiddenRoute(RouteTarget::GraphQL.to_string()).into_response();
	}

	if !datastore.allows_query_by_subject(session.au.as_ref()) {
		return NetError::ForbiddenRoute(RouteTarget::GraphQL.to_string()).into_response();
	}

	if session.ns.is_none() {
		info!("GraphQL WebSocket rejected: no namespace specified");
		return NetError::Request.into_response();
	}
	if session.db.is_none() {
		info!("GraphQL WebSocket rejected: no database specified");
		return NetError::Request.into_response();
	}

	let schema = match datastore.graphql_schema(&session).await {
		Ok(schema) => schema,
		Err(err) => {
			info!(?err, "error generating GraphQL schema for websocket");
			return NetError::Request.into_response();
		}
	};

	let mut data = Data::default();
	data.insert(Arc::clone(datastore));
	data.insert(Arc::new(session));
	data.insert(Arc::clone(&rpc_state.notification_router));

	let protocol = select_ws_protocol(&headers);
	let permit = match rpc_state.websocket_limiter.try_acquire() {
		Ok(permit) => permit,
		Err(limit) => return NetError::TooManyWebSocketConnections(limit).into_response(),
	};
	let metrics_observer = state.metrics_observer.clone();

	// The same frame and buffer limits as every other WebSocket, so a GraphQL subscription
	// socket cannot exhaust memory with oversized frames or an unbounded write buffer.
	ws.protocols(ALL_WEBSOCKET_PROTOCOLS)
		.on_upgrade(
			crate::rpc::socket::config(),
			|err| warn!("Failed to upgrade GraphQL WebSocket connection: {err}"),
			move |socket| async move {
				let _permit = permit;
				let connected_at = web_time::Instant::now();
				serve_graphql_ws(socket, schema, protocol, data).await;
				if let Some(obs) = metrics_observer.as_ref() {
					obs.record_websocket_closed(
						crate::rpc::WebsocketCloseReason::Normal.as_str(),
						connected_at.elapsed(),
					);
				}
			},
		)
		.into_response()
}

fn select_ws_protocol(headers: &HeaderMap) -> WebSocketProtocols {
	headers
		.get(SEC_WEBSOCKET_PROTOCOL)
		.and_then(|value| value.to_str().ok())
		.and_then(|protocols| {
			protocols
				.split(',')
				.find_map(|protocol| WebSocketProtocols::from_str(protocol.trim()).ok())
		})
		// Default to graphql-transport-ws when no explicit protocol is supplied.
		.unwrap_or(WebSocketProtocols::GraphQLWS)
}

#[instrument(skip_all)]
async fn serve_graphql_ws(
	socket: RpcSocket,
	schema: async_graphql::dynamic::Schema,
	protocol: WebSocketProtocols,
	data: Data,
) {
	let (mut sink, stream) = socket.split();

	let input = stream
		.take_while(|res| future::ready(res.is_ok()))
		.map(Result::unwrap)
		.filter_map(|msg| {
			if let Message::Text(_) | Message::Binary(_) = msg {
				future::ready(Some(msg))
			} else {
				future::ready(None)
			}
		})
		.map(Message::into_data);

	let mut stream = async_graphql::http::WebSocket::new(schema, input, protocol)
		.connection_data(data)
		.map(|msg| match msg {
			WsMessage::Text(text) => Message::Text(text.into()),
			WsMessage::Close(code, status) => Message::Close(Some(CloseFrame {
				code,
				reason: status.into(),
			})),
		});

	while let Some(item) = stream.next().await {
		if sink.send(item).await.is_err() {
			break;
		}
	}
}
