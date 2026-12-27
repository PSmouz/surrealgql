//! HTTP service layer for GraphQL.
//!
//! Implements an Axum [`Service`] that handles incoming GraphQL HTTP requests.
//! The service:
//!
//! 1. Checks that the GraphQL HTTP route is allowed by the datastore's capabilities.
//! 2. Validates that the session specifies a namespace and database.
//! 3. Takes the [`Api`] of that database, as the session sees it.
//! 4. Reads the request, or the batch of requests, from the body.
//! 5. Answers in one JSON response. When the request has `@defer` and the client accepts
//!    `multipart/mixed`, it sends each part of the answer as soon as it is ready instead.

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_graphql::parser::types::OperationType;
use async_graphql::{BatchRequest, BatchResponse, Executor, Response, ServerError};
use async_graphql_axum::rejection::GraphQLRejection;
use async_graphql_axum::{GraphQLBatchRequest, GraphQLResponse};
use axum::BoxError;
use axum::body::{Body, HttpBody};
use axum::extract::FromRequest;
use axum::http::{Request as HttpRequest, Response as HttpResponse, StatusCode};
use axum::response::IntoResponse;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{StreamExt, stream};
use http::header::{ACCEPT, CONTENT_TYPE, HeaderValue};
use surrealdb_core::dbs::Session;
use surrealdb_core::graphql::{Api, Operation, Part, exec};
use surrealdb_observe::{Outcome, error_class};
use surrealdb_rpc::capabilities::RouteTarget;
use tower_service::Service;
use web_time::Instant;

use crate::ntw::error::Error as NetError;
use crate::ntw::timeout::{graphql_timeout_message, with_request_timeout};
use crate::observe::metrics::MetricsObserver;

/// Axum service that handles GraphQL HTTP requests.
///
/// Schema generation and caching are owned by the [`Datastore`] (see
/// [`Datastore::graphql_schema`]), so this service is stateless and every
/// transport that serves GraphQL shares one set of compiled schemas.
#[derive(Clone, Default)]
pub struct GraphQLService;

impl GraphQLService {
	/// Create a new GraphQL HTTP service.
	pub fn new() -> Self {
		GraphQLService
	}
}

impl<B> Service<HttpRequest<B>> for GraphQLService
where
	B: HttpBody<Data = Bytes> + Send + 'static,
	B::Data: Into<Bytes>,
	B::Error: Into<BoxError>,
{
	type Response = HttpResponse<Body>;
	type Error = Infallible;
	type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

	fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
		Poll::Ready(Ok(()))
	}

	fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
		let req = req.map(Body::new);

		Box::pin(async move {
			let started_at = Instant::now();
			let state = req
				.extensions()
				.get::<crate::ntw::AppState>()
				.expect("state extractor should always succeed");

			let datastore = &state.datastore;

			// Check if capabilities allow querying the requested HTTP route
			if !datastore.allows_http_route(&RouteTarget::GraphQL) {
				warn!(
					"Capabilities denied HTTP route request attempt, target: '{}'",
					&RouteTarget::GraphQL
				);
				return Ok(
					NetError::ForbiddenRoute(RouteTarget::GraphQL.to_string()).into_response()
				);
			}

			let session =
				req.extensions().get::<Session>().expect("session extractor should always succeed");

			if !datastore.allows_query_by_subject(session.au.as_ref()) {
				return Ok(
					NetError::ForbiddenRoute(RouteTarget::GraphQL.to_string()).into_response()
				);
			}

			let Some(_ns) = session.ns.as_ref() else {
				return Ok(graphql_error_response(
					"No namespace specified. Set the `surreal-ns` header on the request.",
				));
			};
			let Some(_db) = session.db.as_ref() else {
				return Ok(graphql_error_response(
					"No database specified. Set the `surreal-db` header on the request.",
				));
			};

			let api = match Api::new(datastore, session.clone()).await {
				Ok(api) => api,
				Err(e) => {
					info!(?e, "error generating schema");
					return Ok(graphql_error_response(&format!("{e}")));
				}
			};

			let guard = Guard {
				started_at,
				// The GraphQL engine's own work is not covered by the executor's
				// per-resolver deadline, so this wall-clock timeout (default off)
				// is what caps a hanging request.
				timeout: datastore.query_timeout(),
				observer: state.metrics_observer.clone(),
				ns: session.ns.clone(),
				db: session.db.clone(),
				user: if session.au.is_anon() {
					None
				} else if session.au.is_record() {
					Some("<record>".to_owned())
				} else {
					Some(session.au.id().to_owned())
				},
			};
			let accept = req.headers().get(ACCEPT).and_then(|value| value.to_str().ok());
			let in_parts = accept.is_some_and(accepts_parts);

			let request = match read_request(req).await {
				Ok(BatchRequest::Single(request)) => request,
				Ok(batch @ BatchRequest::Batch(_)) => {
					// The metric folds a batch into one operation, which failed
					// when one of its requests did.
					let response = match guard.watch(api.execute_batch(batch)).await {
						Ok(response) => {
							guard.record(
								"batch",
								(!response.is_ok()).then_some(error_class::CLIENT),
							);
							response
						}
						Err(message) => {
							guard.record("batch", Some(error_class::TIMEOUT));
							BatchResponse::Single(failure(message))
						}
					};
					return Ok(as_application_json(GraphQLResponse(response).into_response()));
				}
				Err(response) => return Ok(response),
			};

			let operation = match guard.watch(api.prepare(request)).await {
				Ok(Ok(operation)) => operation,
				Ok(Err(response)) => {
					guard.record("unknown", Some(error_class::CLIENT));
					return Ok(json_response(response));
				}
				Err(message) => {
					guard.record("unknown", Some(error_class::TIMEOUT));
					return Ok(json_response(failure(message)));
				}
			};
			let label = match operation.ty() {
				OperationType::Query => "query",
				OperationType::Mutation => "mutation",
				// Real subscriptions land on `serve_graphql_ws` (see
				// `ntw::graphql`). There is no metric for one that is sent
				// here: a series of its own would only show misuse, and would
				// miss the traffic that operators want to track.
				OperationType::Subscription => {
					return Ok(json_response(failure(
						"Subscriptions require WebSocket transport on GET /graphql",
					)));
				}
			};
			if in_parts && operation.is_incremental() {
				return Ok(multipart_response(operation, guard, label));
			}
			let response = match guard.watch(operation.respond()).await {
				Ok(response) => {
					guard.record(label, response.is_err().then_some(error_class::CLIENT));
					response
				}
				Err(message) => {
					guard.record(label, Some(error_class::TIMEOUT));
					failure(message)
				}
			};
			Ok(json_response(response))
		})
	}
}

/// Watches over the time a request takes, and measures it.
struct Guard {
	started_at: Instant,
	timeout: Option<Duration>,
	observer: Option<Arc<MetricsObserver>>,
	ns: Option<String>,
	db: Option<String>,
	user: Option<String>,
}

impl Guard {
	/// Run `work` for as long as the request may still take.
	///
	/// # Errors
	///
	/// With what to tell the client when the time is up.
	async fn watch<T>(&self, work: impl Future<Output = T>) -> Result<T, String> {
		let left = self.timeout.map(|timeout| timeout.saturating_sub(self.started_at.elapsed()));
		with_request_timeout(left, work)
			.await
			.map_err(|left| graphql_timeout_message(self.timeout.unwrap_or(left)))
	}

	/// Record the request in the metrics.
	fn record(&self, operation: &'static str, error_class: Option<&'static str>) {
		let Some(observer) = &self.observer else {
			return;
		};
		observer.record_graphql_operation(
			operation,
			if error_class.is_some() {
				Outcome::Error
			} else {
				Outcome::Success
			},
			error_class,
			self.started_at.elapsed(),
			self.ns.as_deref(),
			self.db.as_deref(),
			self.user.as_deref(),
		);
	}
}

/// Whether the client that sent `accept` can read a response in parts.
///
/// A range with a parameter such as Apollo's `deferSpec` asks for parts in a format this service
/// does not write. That client gets one response.
fn accepts_parts(accept: &str) -> bool {
	accept.to_ascii_lowercase().split(',').any(|range| {
		let mut parameters = range.split(';').map(str::trim);
		let is_multipart = parameters.next() == Some("multipart/mixed");
		is_multipart
			&& !parameters.filter_map(|parameter| parameter.split_once('=')).any(|(name, value)| {
				name.ends_with("spec") || (name == "q" && value.parse() == Ok(0.0))
			})
	})
}

/// Read a request, or a batch of them, from the body of `req`.
///
/// # Errors
///
/// With the response for the client, when there is no request in it.
async fn read_request(req: HttpRequest<Body>) -> Result<BatchRequest, HttpResponse<Body>> {
	let content_type = req.headers().get(CONTENT_TYPE).and_then(|value| value.to_str().ok());
	if content_type.is_some_and(|ty| ty.trim_start().to_ascii_lowercase().starts_with("multipart/"))
	{
		return GraphQLBatchRequest::<GraphQLRejection>::from_request(req, &())
			.await
			.map(GraphQLBatchRequest::into_inner)
			.map_err(IntoResponse::into_response);
	}
	let body = Bytes::from_request(req, &()).await.map_err(IntoResponse::into_response)?;
	exec::read_body(&body).map_err(|error| graphql_error_response(&error.to_string()))
}

/// Run `operation`, and send each part of its answer when it is ready.
fn multipart_response(
	operation: Operation,
	guard: Guard,
	label: &'static str,
) -> HttpResponse<Body> {
	struct Sending<S> {
		parts: S,
		guard: Guard,
		label: &'static str,
		error_class: Option<&'static str>,
		is_first: bool,
		is_over: bool,
	}

	let sending = Sending {
		parts: operation.respond_in_parts(),
		guard,
		label,
		error_class: None,
		is_first: true,
		is_over: false,
	};
	let body = stream::unfold(sending, |mut sending| async move {
		if sending.is_over {
			return None;
		}
		let part = match sending.guard.watch(sending.parts.next()).await {
			Ok(part) => part,
			Err(message) => {
				sending.error_class = Some(error_class::TIMEOUT);
				sending.is_over = true;
				Some(Part::failure(message))
			}
		};
		if part.as_ref().is_some_and(Part::has_errors) {
			sending.error_class = sending.error_class.or(Some(error_class::CLIENT));
		}
		sending.is_over = sending.is_over || part.is_none();

		// What separates two parts ends the first of them, so that a client can read it before the
		// next one is there.
		let mut text = String::new();
		if sending.is_first {
			text.push_str("---");
			sending.is_first = false;
		}
		if let Some(part) = part {
			let json = serde_json::to_string(&part).unwrap_or_else(|error| {
				warn!("Failed to serialise a part of a GraphQL response: {error}");
				r#"{"errors":[{"message":"Internal Error"}]}"#.to_owned()
			});
			text.push_str("\r\nContent-Type: application/json; charset=utf-8\r\n\r\n");
			text.push_str(&json);
			text.push_str("\r\n---");
		}
		if sending.is_over {
			text.push_str("--\r\n");
			sending.guard.record(sending.label, sending.error_class);
		}
		Some((Ok::<_, Infallible>(Bytes::from(text)), sending))
	});

	// Whoever compresses the body asks for more after its end.
	let mut response = HttpResponse::new(Body::from_stream(body.fuse()));
	response
		.headers_mut()
		.insert(CONTENT_TYPE, HeaderValue::from_static("multipart/mixed; boundary=\"-\""));
	response
}

/// The response for a request that gave no answer.
fn failure(message: impl Into<String>) -> Response {
	Response::from_errors(vec![ServerError::new(message, None)])
}

fn json_response(response: Response) -> HttpResponse<Body> {
	as_application_json(GraphQLResponse::from(response).into_response())
}

fn as_application_json(mut response: HttpResponse<Body>) -> HttpResponse<Body> {
	response.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
	response
}

/// Build a spec-compliant GraphQL error response (HTTP 400, `application/json`,
/// body `{"data": null, "errors": [{"message": "..."}]}`).
///
/// Used for pre-execution failures such as missing `surreal-ns` / `surreal-db`
/// headers or a schema-generation error.  Plain-text 400s break GraphQL
/// clients (Postman, GraphiQL, urql) which expect the `errors` shape when
/// they fail to parse the body, often surfacing the user-facing message
/// "Received an invalid GraphQL response".
fn graphql_error_response(message: &str) -> HttpResponse<Body> {
	let body = serde_json::json!({
		"data": null,
		"errors": [{ "message": message }],
	})
	.to_string();
	let mut response = HttpResponse::new(Body::from(body));
	*response.status_mut() = StatusCode::BAD_REQUEST;
	response.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
	response
}
