//! What the resolvers answer with.
//!
//! `async_graphql` consumes what a resolver returns. An [`Answer`] can be shown more than once,
//! and that is what `@defer` rests on: a deferred part of a query runs as an operation of its own,
//! which starts from the answers the first part has [`Kept`]. The records are the same ones,
//! nothing is read twice, and a mutation is not run again.

use std::any::Any;
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_graphql::dynamic::{Field, FieldFuture, FieldValue, ResolverContext, TypeRef};
use async_graphql::{PathSegment, QueryPathNode, QueryPathSegment, Value as GraphqlValue};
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
			if let Some(answer) = kept.get(&path) {
				return Ok(answer.map(Answer::into_field_value));
			}
			if kept.is_sealed() && !path.contains('.') {
				return Err(internal_error("a deferred part must not run a mutation").into());
			}
			let found = resolve(ctx).await;
			// A field that failed has nothing for a deferred part to start from.
			let answer = if let Ok(answer) = &found {
				answer.clone()
			} else {
				None
			};
			kept.put(path, answer);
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

/// The answers of a query with deferred parts, by where in the response they are.
///
/// It is in the data of a request only when the query has such parts.
#[derive(Default)]
pub(crate) struct Kept {
	answers: Mutex<HashMap<String, Option<Answer>>>,
	sealed: AtomicBool,
}

impl Kept {
	fn get(&self, path: &str) -> Option<Option<Answer>> {
		self.answers.lock().unwrap_or_else(PoisonError::into_inner).get(path).cloned()
	}

	fn put(&self, path: String, answer: Option<Answer>) {
		self.answers.lock().unwrap_or_else(PoisonError::into_inner).insert(path, answer);
	}

	fn is_sealed(&self) -> bool {
		self.sealed.load(Ordering::Acquire)
	}

	/// Say that the mutations of the request have run. From now on a root field answers with what
	/// it found then, or fails.
	pub(crate) fn seal(&self) {
		self.sealed.store(true, Ordering::Release);
	}
}
