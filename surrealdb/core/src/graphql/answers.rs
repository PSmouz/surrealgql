//! What the resolvers answer with.
//!
//! `async_graphql` consumes what a resolver returns. An [`Answer`] can be shown more than once,
//! and that is what `@defer` rests on: a deferred part of a query runs as an operation of its own,
//! which starts from the answers the first part has [`Kept`]. The records are the same ones,
//! nothing is read twice, and a mutation is not run again.

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt::Write;
use std::sync::{Arc, Mutex, PoisonError};

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{Field, FieldFuture, FieldValue, ResolverContext, TypeRef};
use async_graphql::parser::types::OperationType;
use async_graphql::{Name, PathSegment, QueryPathNode, QueryPathSegment, Value as GraphqlValue};
use futures::future::BoxFuture;

use super::error::{GraphqlError, internal_error};

/// Something with fields of its own, which its resolvers read from.
type Thing = Arc<dyn Any + Send + Sync>;

/// What a field has found.
#[derive(Clone)]
pub(crate) enum Answer {
	/// A value without fields.
	Plain(GraphqlValue),
	/// A record, an object inside one, or a part of a connection. The name of its type is there
	/// when the type of the field leaves it open.
	Thing(Thing, Option<String>),
	List(Vec<Answer>),
}

/// What a field has found, if anything.
pub(crate) type Found = Result<Option<Answer>, GraphqlError>;

impl Answer {
	pub(crate) fn thing(thing: impl Any + Send + Sync) -> Self {
		Answer::Thing(Arc::new(thing), None)
	}

	pub(crate) fn into_field_value(self) -> FieldValue<'static> {
		match self {
			Answer::Plain(value) => FieldValue::value(value),
			Answer::Thing(thing, None) => FieldValue::owned_any(thing),
			Answer::Thing(thing, Some(type_name)) => {
				FieldValue::owned_any(thing).with_type(type_name)
			}
			Answer::List(answers) => {
				FieldValue::list(answers.into_iter().map(Answer::into_field_value))
			}
		}
	}
}

/// What the field belongs to, when that is a `T`.
pub(crate) fn parent<'a, T: Any>(ctx: &ResolverContext<'a>) -> Option<&'a T> {
	let thing: &'a Thing = ctx.parent_value.downcast_ref()?;
	(**thing).downcast_ref()
}

/// Like [`parent`], for a field that belongs to nothing else.
pub(crate) fn expect_parent<'a, T: Any>(ctx: &ResolverContext<'a>) -> Result<&'a T, GraphqlError> {
	parent(ctx).ok_or_else(|| internal_error(format!("expected a {}", std::any::type_name::<T>())))
}

/// The arguments the client gave.
///
/// An argument, or an entry of an object, whose variable the client did not send counts as not
/// given. `async_graphql` hands over a null for it, which says something else in a filter or in
/// what to write.
pub(crate) fn arguments<'a>(ctx: &'a ResolverContext<'_>) -> Cow<'a, IndexMap<Name, GraphqlValue>> {
	let sent = &ctx.query_env.variables;
	let definitions = &ctx.query_env.operation.node.variable_definitions;
	if definitions.iter().all(|definition| sent.contains_key(&definition.node.name.node)) {
		return Cow::Borrowed(ctx.args.as_index_map());
	}

	let not_sent = GraphqlValue::Enum(Name::new(NOT_SENT));
	let mut given = ctx.args.as_index_map().clone();
	for (name, value) in &ctx.item.node.arguments {
		let Ok(value) = value.node.clone().into_const_with(|name| {
			Ok::<_, Infallible>(sent.get(&name).unwrap_or(&not_sent).clone())
		});
		match only_sent(value) {
			Some(value) => given.insert(name.node.clone(), value),
			None => given.shift_remove(&name.node),
		};
	}
	Cow::Owned(given)
}

/// Stands for a variable that was not sent. No enum value of a query is called that.
const NOT_SENT: &str = "\0";

/// `value` without what was not sent. A list keeps the place of it, as the specification says.
fn only_sent(value: GraphqlValue) -> Option<GraphqlValue> {
	Some(match value {
		GraphqlValue::Enum(name) if name.as_str() == NOT_SENT => return None,
		GraphqlValue::Object(entries) => GraphqlValue::Object(
			entries
				.into_iter()
				.filter_map(|(name, value)| Some((name, only_sent(value)?)))
				.collect(),
		),
		GraphqlValue::List(items) => GraphqlValue::List(
			items.into_iter().map(|item| only_sent(item).unwrap_or(GraphqlValue::Null)).collect(),
		),
		value @ (GraphqlValue::Null
		| GraphqlValue::Number(_)
		| GraphqlValue::String(_)
		| GraphqlValue::Boolean(_)
		| GraphqlValue::Binary(_)
		| GraphqlValue::Enum(_)) => value,
	})
}

/// A field that has to ask the database, or run something, for its answer.
pub(crate) fn field(
	name: impl Into<String>,
	ty: TypeRef,
	resolve: impl for<'a> Fn(ResolverContext<'a>) -> BoxFuture<'a, Found> + Send + Sync + 'static,
) -> Field {
	let resolve = Arc::new(resolve);
	Field::new(name, ty, move |ctx| {
		let resolve = Arc::clone(&resolve);
		FieldFuture::new(async move {
			let Some(kept) = ctx.data_opt::<Arc<Kept>>() else {
				return Ok(resolve(ctx).await?.map(Answer::into_field_value));
			};
			let path = key_of(ctx.path_node.as_ref());
			if let Some(found) = kept.get(&path) {
				return Ok(found?.map(Answer::into_field_value));
			}
			let writes = ctx.query_env.operation.node.ty != OperationType::Query;
			if writes && !path.contains('.') && ctx.data_opt::<LaterPart>().is_some() {
				return Err(internal_error("a deferred part must not run a mutation").into());
			}
			let found = resolve(ctx).await.map_err(async_graphql::Error::from);
			kept.put(path, found.clone());
			Ok(found?.map(Answer::into_field_value))
		})
	})
}

/// A field whose answer is in what it belongs to, so that it needs no future of its own.
pub(crate) fn known_field(
	name: impl Into<String>,
	ty: TypeRef,
	show: impl for<'a> Fn(&ResolverContext<'a>) -> Found + Send + Sync + 'static,
) -> Field {
	Field::new(name, ty, move |ctx| match show(&ctx) {
		Ok(answer) => FieldFuture::Value(answer.map(Answer::into_field_value)),
		Err(error) => FieldFuture::new(async move {
			Err::<Option<FieldValue<'_>>, async_graphql::Error>(error.into())
		}),
	})
}

/// Where in the response a field is, as an error names it.
pub(crate) fn path_of(node: Option<&QueryPathNode<'_>>) -> Vec<PathSegment> {
	segments(node)
		.into_iter()
		.map(|segment| match segment {
			QueryPathSegment::Index(index) => PathSegment::Index(index),
			QueryPathSegment::Name(name) => PathSegment::Field(name.to_owned()),
		})
		.collect()
}

/// Where in the response a field is, as [`Kept`] names it: `homes.3.host`. A name has no dot and
/// does not start with a digit, so no two places share a key.
fn key_of(node: Option<&QueryPathNode<'_>>) -> String {
	let mut key = String::new();
	for segment in segments(node) {
		if !key.is_empty() {
			key.push('.');
		}
		// Writing to a `String` cannot fail.
		let _ = match segment {
			QueryPathSegment::Index(index) => write!(key, "{index}"),
			QueryPathSegment::Name(name) => write!(key, "{name}"),
		};
	}
	key
}

fn segments<'a>(node: Option<&QueryPathNode<'a>>) -> Vec<QueryPathSegment<'a>> {
	let mut segments = Vec::new();
	let mut node = node;
	while let Some(at) = node {
		segments.push(at.segment);
		node = at.parent;
	}
	segments.reverse();
	segments
}

/// The answers of a request with deferred parts, by where in the response they are. A field that
/// failed has its error for an answer, so it says the same wherever else it is selected.
///
/// It is in the data of a request only when the request has such parts.
#[derive(Default)]
pub(crate) struct Kept(Mutex<HashMap<String, KeptAnswer>>);

type KeptAnswer = Result<Option<Answer>, async_graphql::Error>;

/// In the data of a request that runs a deferred part of another. What a mutation or the event of
/// a subscription has at its root has happened then, and its answer is among those kept.
pub(crate) struct LaterPart;

impl Kept {
	pub(crate) fn get(&self, path: &str) -> Option<KeptAnswer> {
		self.0.lock().unwrap_or_else(PoisonError::into_inner).get(path).cloned()
	}

	fn put(&self, path: String, answer: KeptAnswer) {
		self.0.lock().unwrap_or_else(PoisonError::into_inner).insert(path, answer);
	}

	/// Start over at the root field `name`, with what the next event of a subscription brings.
	pub(crate) fn start_over(&self, name: &str, answer: Option<Answer>) {
		let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
		kept.retain(|path, _| path.split('.').next() != Some(name));
		kept.insert(name.to_owned(), Ok(answer));
	}
}
