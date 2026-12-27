//! What a client learns about a field that failed.
//!
//! `async_graphql` leaves such a field out of the answer and reports its error without saying
//! where it happened. Relay can use neither: it drops an error that has no path, and it takes a
//! field that is not there for data it has yet to fetch. With this extension the field is null,
//! and its error says where it was.
//!
//! The null stands there even when the type of the field says it is never null. The GraphQL
//! specification passes it on to the parent, and in this API, where nearly nothing is null, that
//! would mean to the root: one link that leads nowhere would take the whole page from the client.
//! `@throwOnFieldError` and `@catch` of Relay work with the null and the path alone.
//!
//! The extension sees every field, so it is also where [the directives](super::directives) of the
//! schema get in, and where a subscription says that a record is [gone](Gone).

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use async_graphql::async_trait::async_trait;
use async_graphql::extensions::{
	Extension, ExtensionContext, ExtensionFactory, NextExecute, NextResolve, ResolveInfo,
};
use async_graphql::{
	PathSegment, QueryPathNode, QueryPathSegment, Response, ServerError, ServerResult,
	Value as GraphqlValue,
};

use super::answers::path_of;
use super::directives::Introspection;

/// Makes a field that fails null, and gives its error the path to it.
pub(crate) struct FieldErrors;

impl ExtensionFactory for FieldErrors {
	fn create(&self) -> Arc<dyn Extension> {
		Arc::new(Collector::default())
	}
}

/// Errors, in the order in which they happened.
#[derive(Default)]
pub(crate) struct Collector(Mutex<Vec<ServerError>>);

impl Collector {
	fn add(&self, errors: impl IntoIterator<Item = ServerError>) {
		self.0.lock().unwrap_or_else(PoisonError::into_inner).extend(errors);
	}

	/// All errors so far, by where they were. A field that two fragments select fails twice, and
	/// is reported once.
	pub(crate) fn take(&self) -> Vec<ServerError> {
		let mut errors =
			std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
		errors.sort_by_cached_key(|error| error.path.iter().map(place).collect::<Vec<_>>());
		errors.dedup_by(|a, b| a.path == b.path && a.message == b.message);
		errors
	}
}

/// The root fields of a subscription that have no record in the present event, because it was
/// deleted.
///
/// `async_graphql` has no null for an event. It asks what is not there for its fields, and answers
/// with an object in which they are all null. So the resolvers say it here, and it is in the data
/// of a request for a subscription.
#[derive(Default)]
pub(crate) struct Gone(Mutex<HashSet<String>>);

impl Gone {
	/// Note whether the next event of the field `name`, as the response calls it, has no record.
	pub(crate) fn note(&self, name: &str, is_gone: bool) {
		let mut names = self.0.lock().unwrap_or_else(PoisonError::into_inner);
		if is_gone {
			names.insert(name.to_owned());
		} else {
			names.remove(name);
		}
	}

	/// Whether the field at `node` is such a root field.
	fn is_at(&self, node: &QueryPathNode<'_>) -> bool {
		let QueryPathSegment::Name(name) = node.segment else {
			return false;
		};
		let names = self.0.lock().unwrap_or_else(PoisonError::into_inner);
		node.parent.is_none() && names.contains(name)
	}
}

fn place(segment: &PathSegment) -> (usize, String) {
	match segment {
		PathSegment::Index(index) => (*index, String::new()),
		PathSegment::Field(name) => (0, name.clone()),
	}
}

#[async_trait]
impl Extension for Collector {
	async fn execute(
		&self,
		ctx: &ExtensionContext<'_>,
		operation_name: Option<&str>,
		next: NextExecute<'_>,
	) -> Response {
		let mut response = next.run(ctx, operation_name).await;
		let errors = self.take();
		match ctx.data_opt::<Arc<Collector>>() {
			// `async_graphql` ends a subscription after an event with errors, so whoever runs the
			// subscription gets them on the side.
			Some(aside) => aside.add(errors),
			None => response.errors.extend(errors),
		}
		response
	}

	async fn resolve(
		&self,
		ctx: &ExtensionContext<'_>,
		info: ResolveInfo<'_>,
		next: NextResolve<'_>,
	) -> ServerResult<Option<GraphqlValue>> {
		let node = info.path_node;
		if ctx.data_opt::<Arc<Gone>>().is_some_and(|gone| gone.is_at(node)) {
			return Ok(None);
		}
		let introspection = if Introspection::is_about_directives(info.parent_type, info.name) {
			ctx.data_opt::<Introspection>()
		} else {
			None
		};
		let found = match introspection {
			Some(introspection) => introspection.directives(info.field).await,
			None => next.run(ctx, info).await,
		};
		match found {
			Ok(found) => Ok(found),
			Err(mut error) => {
				error.path = path_of(Some(node));
				self.add([error]);
				Ok(None)
			}
		}
	}
}
