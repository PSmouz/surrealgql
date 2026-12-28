//! Executing GraphQL requests.
//!
//! An [`Api`] is the API of a database as one session sees it. Every transport runs its requests
//! through it: `/graphql` over HTTP and over a WebSocket, the `graphql` RPC method, and the MCP
//! `graphql` tool. So what a client may send, and what that means, is the same everywhere.
//!
//! A request becomes an [`Operation`] first. An operation answers in one response, or, for a client
//! that can read more than one, in [`Part`]s: what has `@defer` comes after the rest.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use async_graphql::dynamic::Schema;
use async_graphql::parser::parse_query;
use async_graphql::parser::types::{ExecutableDocument, OperationType};
use async_graphql::{
	BatchRequest, Data, Executor, PathSegment, Request, Response, ServerError, ServerResult,
	Value as GraphqlValue, Variables,
};
use futures::future::{self, BoxFuture};
use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use serde::Serialize;
use serde_json::Value as JsonValue;
use tokio::sync::Semaphore;

use super::answers::{Kept, LaterPart};
use super::defer::{Asked, Deferred, Labels};
use super::directives::Introspection;
use super::field_errors::{Collector, Gone};
use super::{GraphqlError, NotificationRouter, defer, documents, persisted};
use crate::dbs::Session;
use crate::kvs::Datastore;

#[cfg(test)]
mod tests;

/// The extension that tells Relay whether a part is the last one.
const IS_FINAL: &str = "is_final";

/// The extension in which a WebSocket message carries what a [`Part`] has besides its response.
const PART: &str = "surrealdb:part";

/// How many deferred fragments run at the same time.
const MAX_RUNNING: usize = 16;

/// How many requests a batch may have. They all run at the same time, and one that only names a
/// persisted query takes a few bytes.
const MAX_BATCH: usize = 10;

/// How many operations of one connection may run at the same time. A subscription runs for as long
/// as somebody reads it, so this is also how many of them a page can have.
const MAX_OPERATIONS: usize = 100;

/// The GraphQL API of a database, for one session.
#[derive(Clone)]
pub struct Api {
	schema: Schema,
	datastore: Arc<Datastore>,
	session: Arc<Session>,
	notifications: Option<Arc<NotificationRouter>>,
	/// How many more operations may run on the connection this was made for.
	turns: Arc<Semaphore>,
}

impl Api {
	/// The API of the database that is selected in `session`.
	///
	/// # Errors
	///
	/// When no database is selected, or the database has no GraphQL API.
	pub async fn new(datastore: &Arc<Datastore>, session: Session) -> Result<Self, GraphqlError> {
		Ok(Self {
			schema: datastore.graphql_schema(&session).await?,
			datastore: Arc::clone(datastore),
			session: Arc::new(session),
			notifications: None,
			turns: Arc::new(Semaphore::new(MAX_OPERATIONS)),
		})
	}

	/// The same API, with subscriptions. `notifications` tells them what has changed.
	#[must_use]
	pub fn with_notifications(self, notifications: Arc<NotificationRouter>) -> Self {
		Self {
			notifications: Some(notifications),
			..self
		}
	}

	/// Find out what `request` wants. Nothing runs yet.
	///
	/// # Errors
	///
	/// With the response for the client, when there is nothing that could run.
	pub async fn prepare(&self, request: Request) -> Result<Operation, Response> {
		self.read(request).await.map_err(|error| Response::from_errors(vec![error]))
	}

	async fn read(&self, mut request: Request) -> ServerResult<Operation> {
		persisted::resolve(&self.datastore, &self.session, &mut request).await?;
		documents::check_brackets(&request.query)?;
		let mut document = parse_query(&request.query)?;
		documents::check_size(&document)?;
		documents::check_types(&document, self.schema.registry())?;

		let name = request.operation_name;
		let operation = &documents::operation(&document, name.as_deref())?.node;
		let ty = operation.ty;
		let mut variables = request.variables;
		documents::complete_variables(operation, &mut variables)?;

		documents::flatten_subscriptions(&mut document, self.schema.registry());
		documents::spread_unions(&mut document, self.schema.registry())?;
		documents::wrap_type_names(&mut document);
		let labels = defer::take_out(&mut document, &variables)?;
		let has_witnesses = documents::add_witnesses(&mut document);
		Ok(Operation {
			api: self.clone(),
			ty,
			name,
			document,
			has_witnesses,
			variables,
			labels,
		})
	}

	/// A request for the operation `name` of `document`, with what the resolvers need to answer it.
	fn request(
		&self,
		document: ExecutableDocument,
		name: Option<String>,
		variables: Variables,
	) -> Request {
		let introspection = Introspection::of(&document, name.as_deref(), &variables);
		let mut request = Request::new(String::new())
			.variables(variables)
			.data(Asked::by(&document))
			.data(Arc::clone(&self.datastore))
			.data(Arc::clone(&self.session));
		if let Some(introspection) = introspection {
			request = request.data(introspection);
		}
		if let Some(notifications) = &self.notifications {
			request = request.data(Arc::clone(notifications));
		}
		request.operation_name = name;
		request.set_parsed_query(document);
		request
	}
}

/// What a client wants, ready to run.
pub struct Operation {
	api: Api,
	ty: OperationType,
	/// Its name in the document.
	name: Option<String>,
	/// Without the fragments that come later.
	document: ExecutableDocument,
	/// Whether the answer has to be cleaned of what only the document has asked for.
	has_witnesses: bool,
	variables: Variables,
	/// The labels of these fragments.
	labels: Labels,
}

impl Operation {
	pub fn ty(&self) -> OperationType {
		self.ty
	}

	/// Whether the client has asked for something to come later.
	pub fn is_incremental(&self) -> bool {
		!self.labels.is_empty()
	}

	/// Run it, and give all of the answer at once.
	pub async fn respond(self) -> Response {
		let is_incremental = self.is_incremental();
		let mut document = self.document;
		if is_incremental {
			defer::put_back(&mut document);
		}
		let request = self.api.request(document, self.name, self.variables);
		let mut response = self.api.schema.execute(request).await;
		if self.has_witnesses {
			documents::clean(&mut response.data);
		}
		if is_incremental {
			// Without it, Relay would wait for the fragments to come.
			response.extensions.insert(IS_FINAL.to_owned(), true.into());
		}
		response
	}

	/// Run it, and give each part of the answer when it is ready. A subscription gives the parts of
	/// one event after those of the other, for as long as somebody reads them.
	pub fn respond_in_parts(self) -> BoxStream<'static, Part> {
		let is_incremental = self.is_incremental();
		let is_subscription = self.ty == OperationType::Subscription;
		if !is_incremental && !is_subscription {
			return stream::once(self.respond()).map(Part::from).boxed();
		}

		let operation = Arc::new(self);
		let kept = Arc::new(Kept::default());
		let mut request = operation.api.request(
			operation.document.clone(),
			operation.name.clone(),
			operation.variables.clone(),
		);
		if is_incremental {
			request = request.data(Arc::clone(&kept));
		}
		let responses = if is_subscription {
			let errors = Arc::new(Collector::default());
			let request = request.data(Arc::clone(&errors)).data(Arc::<Gone>::default());
			let events = operation.api.schema.execute_stream(request);
			events
				.map(move |mut event| {
					event.errors.extend(errors.take());
					event
				})
				.boxed()
		} else {
			let schema = operation.api.schema.clone();
			stream::once(async move { schema.execute(request).await }).boxed()
		};
		if !is_incremental {
			let has_witnesses = operation.has_witnesses;
			let clean = move |mut response: Response| {
				if has_witnesses {
					documents::clean(&mut response.data);
				}
				Part::from(response)
			};
			return responses.map(clean).boxed();
		}
		responses
			.flat_map(move |first| {
				let delivery = Delivery::new(Arc::clone(&operation), Arc::clone(&kept), first);
				stream::unfold(delivery, |mut delivery| async move {
					let part = delivery.next().await?;
					Some((part, delivery))
				})
			})
			.boxed()
	}

	/// Run one of the fragments that come later. `kept` has what was found on the way to it.
	fn run(self: &Arc<Self>, deferred: Deferred, kept: &Arc<Kept>) -> BoxFuture<'static, Ran> {
		let operation = Arc::clone(self);
		let kept = Arc::clone(kept);
		async move {
			let response = match operation.document_of(&deferred) {
				Ok(document) => {
					let variables = operation.variables.clone();
					let request = operation.api.request(document, None, variables);
					let request = request.data(kept).data(LaterPart);
					let schema = &operation.api.schema;
					if operation.ty == OperationType::Subscription {
						let nothing = || {
							let error =
								ServerError::new("The deferred fragment has no answer", None);
							Response::from_errors(vec![error])
						};
						schema.execute_stream(request).next().await.unwrap_or_else(nothing)
					} else {
						schema.execute(request).await
					}
				}
				Err(error) => Response::from_errors(vec![error]),
			};
			(deferred, response)
		}
		.boxed()
	}

	fn document_of(&self, deferred: &Deferred) -> ServerResult<ExecutableDocument> {
		let operation = documents::operation(&self.document, self.name.as_deref())?;
		deferred
			.document(operation, &self.document.fragments)
			.ok_or_else(|| ServerError::new("The deferred fragment is not there", None))
	}
}

/// A fragment, and what its document has answered.
type Ran = (Deferred, Response);

/// Sends a response in parts: first what is there, then each fragment when it is ready.
struct Delivery {
	operation: Arc<Operation>,
	kept: Arc<Kept>,
	/// The parts to send, in their order.
	ready: VecDeque<Part>,
	/// The fragments that have not started yet. One inside another waits until the other is there,
	/// because the client has no place for it before.
	waiting: VecDeque<Deferred>,
	running: FuturesUnordered<BoxFuture<'static, Ran>>,
	/// Which fragments were sent for which objects. Two ways can lead to the same one.
	sent: HashSet<String>,
	is_over: bool,
}

impl Delivery {
	fn new(operation: Arc<Operation>, kept: Arc<Kept>, mut first: Response) -> Self {
		let mut waiting = VecDeque::new();
		if let Ok(definition) = documents::operation(&operation.document, operation.name.as_deref())
		{
			let fragments = &operation.document.fragments;
			let deferred = defer::find(&definition.node, fragments, &operation.variables);
			waiting.extend(deferred.into_iter().filter(|it| it.has_place_in(&first.data, 0)));
		}
		documents::clean(&mut first.data);
		Self {
			operation,
			kept,
			ready: VecDeque::from([Part::from(first)]),
			waiting,
			running: FuturesUnordered::new(),
			sent: HashSet::new(),
			is_over: false,
		}
	}

	async fn next(&mut self) -> Option<Part> {
		while !self.is_over {
			while self.running.len() < MAX_RUNNING
				&& let Some(deferred) = self.waiting.pop_front()
			{
				self.running.push(self.operation.run(deferred, &self.kept));
			}
			if let Some(part) = self.ready.pop_front() {
				return Some(self.send(part));
			}
			match self.running.next().await {
				Some((deferred, response)) => self.add(deferred, response),
				// The last fragments were for none of the objects, and the client still waits.
				None => return Some(self.send(Part::from(Response::default()))),
			}
		}
		None
	}

	/// Add what a fragment has brought to the parts to send.
	fn add(&mut self, mut deferred: Deferred, response: Response) {
		let label = self.operation.labels.get(deferred.label).cloned().flatten();
		if response.errors.iter().any(|error| error.path.is_empty()) {
			// All of it failed, and that must not look as if there was nothing.
			self.ready.push_back(Part {
				label,
				path: Some(Vec::new()),
				response: Response::from_errors(response.errors),
				has_next: None,
			});
			return;
		}
		let depth = deferred.depth();
		let mut within: Vec<_> =
			std::mem::take(&mut deferred.within).into_iter().map(|it| (it, false)).collect();
		for payload in deferred.deliver(response) {
			if !self.sent.insert(format!("{}:{:?}", deferred.label, payload.path)) {
				continue;
			}
			for (deferred, has_place) in &mut within {
				*has_place = *has_place || deferred.has_place_in(&payload.data, depth);
			}
			let mut response = Response::new(payload.data);
			response.errors = payload.errors;
			self.ready.push_back(Part {
				label: label.clone(),
				path: Some(payload.path),
				response,
				has_next: None,
			});
		}
		self.waiting
			.extend(within.into_iter().filter_map(|(it, has_place)| has_place.then_some(it)));
	}

	/// Say in `part` whether there is more to come.
	fn send(&mut self, mut part: Part) -> Part {
		let has_next =
			!(self.ready.is_empty() && self.waiting.is_empty() && self.running.is_empty());
		self.is_over = !has_next;
		// Another event may follow the last part of one.
		let is_final = !has_next && self.operation.ty != OperationType::Subscription;
		part.response.extensions.insert(IS_FINAL.to_owned(), is_final.into());
		part.has_next = Some(has_next);
		part
	}
}

/// A part of the answer to an operation.
///
/// Serialized, it is what Relay reads: a response, and for a fragment that comes later also its
/// label and where the object is that it is for.
#[derive(Debug, Serialize)]
pub struct Part {
	#[serde(skip_serializing_if = "Option::is_none")]
	label: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	path: Option<Vec<PathSegment>>,
	#[serde(flatten)]
	response: Response,
	#[serde(rename = "hasNext", skip_serializing_if = "Option::is_none")]
	has_next: Option<bool>,
}

impl From<Response> for Part {
	fn from(response: Response) -> Self {
		Self {
			label: None,
			path: None,
			response,
			has_next: None,
		}
	}
}

impl Part {
	/// The part that ends an answer because of an error.
	pub fn failure(message: impl Into<String>) -> Self {
		let error = ServerError::new(message, None);
		let mut part = Self::from(Response::from_errors(vec![error]));
		part.response.extensions.insert(IS_FINAL.to_owned(), true.into());
		part.has_next = Some(false);
		part
	}

	pub fn has_errors(&self) -> bool {
		!self.response.errors.is_empty()
	}

	/// The part as a response, for a transport that knows nothing else. [`finish_message`] puts
	/// what does not fit into one where it belongs.
	fn into_response(self) -> Response {
		let mut response = self.response;
		let mut rest = BTreeMap::new();
		if let Some(path) = self.path {
			let path = path.into_iter().map(|segment| match segment {
				PathSegment::Field(name) => GraphqlValue::from(name),
				PathSegment::Index(index) => GraphqlValue::from(index),
			});
			rest.insert("path", GraphqlValue::List(path.collect()));
		}
		if let Some(label) = self.label {
			rest.insert("label", label.into());
		}
		if let Some(has_next) = self.has_next {
			rest.insert("hasNext", has_next.into());
		}
		if !rest.is_empty() {
			let rest = rest.into_iter().map(|(key, value)| (async_graphql::Name::new(key), value));
			response.extensions.insert(PART.to_owned(), GraphqlValue::Object(rest.collect()));
		}
		response
	}
}

impl Executor for Api {
	async fn execute(&self, request: Request) -> Response {
		match self.prepare(request).await {
			Ok(operation) => operation.respond().await,
			Err(response) => response,
		}
	}

	/// Run an operation of a connection that stays open. The connection asks for it as soon as it
	/// has read the request, and drops what it gets when the operation is over.
	fn execute_stream(
		&self,
		request: Request,
		_session_data: Option<Arc<Data>>,
	) -> BoxStream<'static, Response> {
		let Ok(turn) = Arc::clone(&self.turns).try_acquire_owned() else {
			let message = format!(
				"A connection may run at most {MAX_OPERATIONS} operations at the same time"
			);
			let error = ServerError::new(message, None);
			return stream::once(future::ready(Response::from_errors(vec![error]))).boxed();
		};
		let api = self.clone();
		let responses = stream::once(async move {
			match api.prepare(request).await {
				Ok(operation) => operation.respond_in_parts().map(Part::into_response).boxed(),
				Err(response) => stream::iter([response]).boxed(),
			}
		});
		// Whoever drops the stream gives the turn back.
		let keep = move |response| {
			let _turn = &turn;
			response
		};
		responses.flatten().map(keep).boxed()
	}
}

/// Read the body of an HTTP request: a GraphQL request, or a batch of them.
///
/// # Errors
///
/// When it is not JSON, or JSON of something else, and when the batch is too long.
pub fn read_body(body: &[u8]) -> Result<BatchRequest, GraphqlError> {
	let not_a_request = |error| {
		let error = format!("Invalid GraphQL request, which has to be JSON: {error}");
		GraphqlError::ResolverError(error)
	};
	let mut body: JsonValue = serde_json::from_slice(body).map_err(not_a_request)?;
	let requests = if let JsonValue::Array(requests) = &mut body {
		let count = requests.len();
		if count > MAX_BATCH {
			return Err(GraphqlError::ResolverError(format!(
				"A batch may have at most {MAX_BATCH} requests, and this one has {count}"
			)));
		}
		requests.iter_mut()
	} else {
		std::slice::from_mut(&mut body).iter_mut()
	};
	requests.filter_map(JsonValue::as_object_mut).for_each(persisted::accept_id);
	serde_json::from_value(body).map_err(not_a_request)
}

/// Prepare a message a client has sent over a WebSocket for `async_graphql::http::WebSocket`,
/// which runs the requests in them with an [`Api`].
pub fn accept_message(message: Vec<u8>) -> Vec<u8> {
	let Ok(JsonValue::Object(mut envelope)) = serde_json::from_slice(&message) else {
		return message;
	};
	let starts_operation =
		envelope.get("type").is_some_and(|ty| ty == "subscribe" || ty == "start");
	let Some(JsonValue::Object(request)) = envelope.get_mut("payload") else {
		return message;
	};
	if !starts_operation {
		return message;
	}
	persisted::accept_id(request);
	serde_json::to_vec(&envelope).unwrap_or(message)
}

/// Finish a message `async_graphql::http::WebSocket` has written for a client: the parts of a
/// response have fields besides those of a response.
pub fn finish_message(message: String) -> String {
	if !message.contains(&format!("\"{PART}\"")) {
		return message;
	}
	let Ok(GraphqlValue::Object(mut envelope)) = serde_json::from_str(&message) else {
		return message;
	};
	if let Some(GraphqlValue::Object(payload)) = envelope.get_mut("payload")
		&& let Some(GraphqlValue::Object(extensions)) = payload.get_mut("extensions")
		&& let Some(GraphqlValue::Object(rest)) = extensions.shift_remove(PART)
	{
		payload.extend(rest);
	}
	serde_json::to_string(&envelope).unwrap_or(message)
}

/// Execute a GraphQL request against the namespace and database selected on
/// `session`, returning the GraphQL response envelope (`{ data, errors }`) as
/// plain JSON.
///
/// `variables` is a plain-JSON object (or `Null` for none); `operation`
/// selects a named operation when the document defines more than one. Schema
/// generation surfaces missing-namespace / missing-database / not-configured as
/// [`GraphqlError`]s; GraphQL execution errors are reported in-band in the returned
/// envelope's `errors` array, exactly as over HTTP.
pub async fn execute_request(
	ds: &Arc<Datastore>,
	session: &Session,
	query: String,
	variables: JsonValue,
	operation: Option<String>,
) -> Result<JsonValue, GraphqlError> {
	if !ds.allows_query_by_subject(session.au.as_ref()) {
		return Err(GraphqlError::AuthError(
			"GraphQL query execution is not allowed by subject capabilities".to_string(),
		));
	}

	let api = Api::new(ds, session.clone()).await?;
	let mut request = Request::new(query).variables(Variables::from_json(variables));
	request.operation_name = operation;
	let response = api.execute(request).await;
	serde_json::to_value(&response).map_err(|e| {
		GraphqlError::InternalError(format!("Failed to serialise GraphQL response: {e}"))
	})
}
