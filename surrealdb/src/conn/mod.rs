use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use async_channel::Sender;
// The engine interface, and the route-channel adapter that lets the WebSocket
// and HTTP engines serve it unchanged. `Command` is that adapter's vocabulary,
// not this crate's: nothing outside it constructs one.
// Which of these a build uses depends on which engines it enables.
#[allow(unused_imports)]
pub(crate) use surrealdb_engine_api::{
	Command, EngineContext, Reply, RequestData, ResponseSender, Route, RouteChannelEngine,
	SurrealEngine, single_result,
};
use surrealdb_rpc::QueryResult;
use uuid::Uuid;

use super::opt::Config;
use crate::method::BoxFuture;
use crate::method::query::{Lead, raw_item, raw_items};
use crate::opt::Endpoint;
use crate::types::{SurrealValue, Value, Variables};
use crate::{Error, ExtraFeatures, Result, Surreal};

/// The engine a [`Surreal`] connection drives, plus what the SDK needs to
/// know about it.
#[derive(Debug, Clone)]
pub struct Router {
	pub(crate) engine: Arc<dyn SurrealEngine>,
	#[allow(dead_code)]
	pub(crate) config: Config,
	pub(crate) features: HashSet<ExtraFeatures>,
}

/// A query the SDK has compiled but not yet run.
///
/// The builder methods (`content`, `merge`, `patch`, ...) assemble their
/// SurrealQL before the caller awaits them, so they need somewhere to keep it
/// meanwhile.
#[derive(Debug)]
pub(crate) struct QueryRequest {
	pub(crate) txn: Option<Uuid>,
	pub(crate) query: Cow<'static, str>,
	pub(crate) variables: Variables,
}

impl Router {
	/// Runs an already-compiled query, deserialising an optional record.
	pub(crate) fn run_query_opt<R>(
		&self,
		session: Uuid,
		request: QueryRequest,
	) -> BoxFuture<'_, Result<Option<R>>>
	where
		R: SurrealValue,
	{
		self.query_opt(ctx_txn(session, request.txn), request.query, request.variables)
	}

	/// Runs an already-compiled query, deserialising a list of records.
	pub(crate) fn run_query_vec<R>(
		&self,
		session: Uuid,
		request: QueryRequest,
	) -> BoxFuture<'_, Result<Vec<R>>>
	where
		R: SurrealValue,
	{
		self.query_vec(ctx_txn(session, request.txn), request.query, request.variables)
	}

	/// Runs an already-compiled query, returning its raw value.
	pub(crate) fn run_query_value(
		&self,
		session: Uuid,
		request: QueryRequest,
	) -> BoxFuture<'_, Result<Value>> {
		self.query_value(ctx_txn(session, request.txn), request.query, request.variables)
	}

	/// Builds a router around a [`Route`] channel, the shape the WebSocket and
	/// HTTP engines each already produce.
	pub(crate) fn from_route_sender(
		sender: Sender<Route>,
		features: HashSet<ExtraFeatures>,
		config: Config,
	) -> Self {
		Self {
			engine: Arc::new(RouteChannelEngine::new(sender)),
			config,
			features,
		}
	}

	/// Builds a router around an engine that serves [`SurrealEngine`]
	/// directly, with no route channel behind it.
	#[cfg_attr(
		not(any(feature = "protocol-grpc", feature = "kv-mem", feature = "kv-surrealkv",)),
		allow(dead_code)
	)]
	pub(crate) fn from_engine(
		engine: Arc<dyn SurrealEngine>,
		features: HashSet<ExtraFeatures>,
		config: Config,
	) -> Self {
		Self {
			engine,
			config,
			features,
		}
	}

	/// Runs a query and returns the single value its one statement produced.
	///
	/// The CRUD methods (`select`, `create`, `update`, ...) each compile to
	/// exactly one statement, so anything else is a bug in the caller rather
	/// than something to surface to the user.
	pub(crate) fn query_value(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> BoxFuture<'_, Result<Value>> {
		Box::pin(async move { single_result(self.engine.query(ctx, query, variables).await?) })
	}

	/// Runs a query of one statement and returns its result: decoded, or as it arrived where
	/// the engine holds it so ([`SurrealEngine::query_reply`]). A reply of any other number of
	/// statements answers as [`Self::query_value`] does.
	async fn single_reply(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> Result<Single> {
		match self.engine.query_reply(ctx, query, variables).await? {
			Reply::Raw(raw) if raw.len() == 1 => {
				Ok(Single::Raw(raw.into_statements().pop().expect("one statement")))
			}
			reply @ (Reply::Results(_) | Reply::Raw(_) | Reply::Frame(_)) => {
				Ok(Single::Value(single_result(reply.into_results()?)?))
			}
		}
	}

	/// Runs a query of one statement and returns its result as it arrived, to be read into
	/// types that borrow from it ([`crate::method::RawResult`]).
	pub(crate) fn query_raw(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> BoxFuture<'_, Result<crate::method::RawResult>> {
		Box::pin(async move {
			self.single_reply(ctx, query, variables).await.map(crate::method::RawResult)
		})
	}

	/// Runs a query and deserialises its result as an optional record.
	pub(crate) fn query_opt<R>(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> BoxFuture<'_, Result<Option<R>>>
	where
		R: SurrealValue,
	{
		Box::pin(async move { opt_of_single(self.single_reply(ctx, query, variables).await?) })
	}

	/// Runs a query and deserialises its result as a list of records.
	pub(crate) fn query_vec<R>(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> BoxFuture<'_, Result<Vec<R>>>
	where
		R: SurrealValue,
	{
		Box::pin(async move { vec_of_single(self.single_reply(ctx, query, variables).await?) })
	}

	/// Runs a query, returning every statement's result as the engine answers it: decoded, or
	/// as it arrived ([`SurrealEngine::query_reply`]).
	pub(crate) fn query_reply(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> BoxFuture<'_, Result<Reply>> {
		Box::pin(async move { self.engine.query_reply(ctx, query, variables).await })
	}

	/// Runs a query, returning every statement's result.
	pub(crate) fn query_results(
		&self,
		ctx: EngineContext,
		query: Cow<'static, str>,
		variables: Variables,
	) -> BoxFuture<'_, Result<Vec<QueryResult>>> {
		Box::pin(async move { self.engine.query(ctx, query, variables).await })
	}
}

/// The result of a query of one statement ([`Router::single_reply`]).
pub(crate) enum Single {
	Value(Value),
	Raw(surrealdb_rpc::RawStatement),
}

/// The result of a query of one statement, read as an optional record.
pub(crate) fn opt_of_single<R: SurrealValue>(single: Single) -> Result<Option<R>> {
	let value = match single {
		Single::Value(value) => value,
		Single::Raw(raw) => match Lead::of(&raw) {
			Lead::Array(0) => return Ok(None),
			// Operating on a record id yields a one-element array.
			Lead::Array(1) => {
				let mut reader = raw.reader();
				reader.array();
				return R::from_cbor(&mut reader).map(Some).map_err(deserialization_error);
			}
			Lead::Array(_) | Lead::Plain => {
				return raw_item::<R>(&raw).map(Some).map_err(deserialization_error);
			}
			Lead::Decode => raw.value()?,
		},
	};
	match value {
		Value::None | Value::Null => Ok(None),
		Value::Array(array) => match array.len() {
			// No match is not an error for an `Option<R>` caller.
			0 => Ok(None),
			// Operating on a record id yields a one-element array.
			1 => {
				let value = array.into_iter().next().expect("array has exactly one element");
				Ok(Some(R::from_value(value).map_err(deserialization_error)?))
			}
			// More than one should not happen here, but deserialising
			// the whole array gives a clearer error than truncating.
			_ => Ok(Some(R::from_value(Value::Array(array)).map_err(deserialization_error)?)),
		},
		value @ (Value::Bool(_)
		| Value::Number(_)
		| Value::String(_)
		| Value::Bytes(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_)
		| Value::Uuid(_)
		| Value::Geometry(_)
		| Value::Table(_)
		| Value::RecordId(_)
		| Value::File(_)
		| Value::Range(_)
		| Value::Regex(_)
		| Value::Object(_)
		| Value::Set(_)) => Ok(Some(R::from_value(value).map_err(deserialization_error)?)),
	}
}

/// The result of a query of one statement, read as a list of records.
pub(crate) fn vec_of_single<R: SurrealValue>(single: Single) -> Result<Vec<R>> {
	let value = match single {
		Single::Value(value) => value,
		Single::Raw(raw) => match Lead::of(&raw) {
			Lead::Array(_) => return raw_items::<R>(&raw, deserialization_error),
			Lead::Plain => {
				return Ok(vec![raw_item::<R>(&raw).map_err(deserialization_error)?]);
			}
			Lead::Decode => raw.value()?,
		},
	};
	match value {
		Value::None | Value::Null => Ok(Vec::new()),
		Value::Array(array) => array
			.into_iter()
			.map(|value| R::from_value(value).map_err(deserialization_error))
			.collect(),
		value @ (Value::Bool(_)
		| Value::Number(_)
		| Value::String(_)
		| Value::Bytes(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_)
		| Value::Uuid(_)
		| Value::Geometry(_)
		| Value::Table(_)
		| Value::RecordId(_)
		| Value::File(_)
		| Value::Range(_)
		| Value::Regex(_)
		| Value::Object(_)
		| Value::Set(_)) => Ok(vec![R::from_value(value).map_err(deserialization_error)?]),
	}
}

fn deserialization_error(error: impl std::fmt::Display) -> Error {
	Error::serialization(error.to_string(), crate::types::SerializationError::Deserialization)
}

/// A context for a request on `session`, outside any explicit transaction.
pub(crate) fn ctx(session: Uuid) -> EngineContext {
	EngineContext::new(session)
}

/// A context for a request on `session`, inside `txn` when there is one.
pub(crate) fn ctx_txn(session: Uuid, txn: Option<Uuid>) -> EngineContext {
	EngineContext::with_transaction(session, txn)
}

/// Connection trait implemented by supported protocols
pub trait Sealed: Sized + Send + Sync + 'static {
	/// Connect to the server
	#[allow(private_interfaces)]
	fn connect(
		address: Endpoint,
		capacity: usize,
		session_clone: Option<crate::SessionClone>,
	) -> BoxFuture<'static, Result<Surreal<Self>>>
	where
		Self: crate::Connection;
}
