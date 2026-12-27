//! The directives a client finds in the schema.
//!
//! `@defer` has to be among them, because the compiler of Relay refuses a directive the schema does
//! not have. `async_graphql` can add one to a schema that is written in Rust, but not to one that
//! is made from the definitions of a database. So a small schema in Rust answers what introspection
//! asks about directives. Everything else comes from the schema of the database.

use std::borrow::Cow;
use std::sync::LazyLock;

use async_graphql::parser::types::{
	Directive, DocumentOperations, ExecutableDocument, Field, OperationDefinition, OperationType,
	Selection, SelectionSet,
};
use async_graphql::registry::{
	__DirectiveLocation, Deprecation, MetaDirective, MetaInputValue, Registry,
};
use async_graphql::{
	ContextDirective, CustomDirective, CustomDirectiveFactory, EmptyMutation, EmptySubscription,
	Name, Pos, Positioned, Request, Schema, ServerError, ServerResult, ValidationMode,
	Value as GraphqlValue, Variables,
};

use super::defer::DEFER;
use super::documents::{self, Fragments};

const SCHEMA: &str = "__schema";
const DIRECTIVES: &str = "directives";

/// Has the directives of the API, and nothing else.
static WITH_DIRECTIVES: LazyLock<Schema<EmptyMutation, EmptyMutation, EmptySubscription>> =
	LazyLock::new(|| {
		Schema::build(EmptyMutation, EmptyMutation, EmptySubscription)
			// The schema of the database has already checked what gets here.
			.validation_mode(ValidationMode::Fast)
			.directive(Defer)
			.finish()
	});

/// What is needed to answer a part of a request that looks at the schema.
pub(super) struct Introspection {
	/// The operation without its selections.
	operation: OperationDefinition,
	fragments: Fragments,
	variables: Variables,
}

impl Introspection {
	/// `None` when the operation does not look at the schema.
	pub(super) fn of(
		document: &ExecutableDocument,
		operation_name: Option<&str>,
		variables: &Variables,
	) -> Option<Self> {
		let operation = &documents::operation(document, operation_name).ok()?.node;
		if operation.ty != OperationType::Query
			|| !has_schema(&operation.selection_set.node, &document.fragments)
		{
			return None;
		}
		Some(Self {
			operation: OperationDefinition {
				ty: OperationType::Query,
				variable_definitions: operation.variable_definitions.clone(),
				directives: Vec::new(),
				selection_set: Positioned::default(),
			},
			fragments: document.fragments.clone(),
			variables: variables.clone(),
		})
	}

	/// Whether the field `name` of the type `parent` is one for [`Self::directives`].
	pub(super) fn is_about_directives(parent: &str, name: &str) -> bool {
		parent == "__Schema" && name == DIRECTIVES
	}

	/// The answer to `field`, the one with the directives.
	pub(super) async fn directives(&self, field: &Field) -> ServerResult<Option<GraphqlValue>> {
		let mut operation = self.operation.clone();
		let directives = vec![select(DIRECTIVES, field.selection_set.clone())];
		let directives = SelectionSet {
			items: directives,
		};
		operation.selection_set.node.items =
			vec![select(SCHEMA, Positioned::new(directives, Pos::default()))];

		let mut request = Request::new(String::new()).variables(self.variables.clone());
		request.set_parsed_query(ExecutableDocument {
			operations: DocumentOperations::Single(Positioned::new(operation, Pos::default())),
			fragments: self.fragments.clone(),
		});
		let mut response = WITH_DIRECTIVES.execute(request).await;
		if let Some(error) = response.errors.pop() {
			return Err(error);
		}
		let mut found = response.data;
		for key in [SCHEMA, DIRECTIVES] {
			let GraphqlValue::Object(mut fields) = found else {
				return Ok(None);
			};
			found = fields.swap_remove(key).unwrap_or_default();
		}
		Ok(Some(found))
	}
}

/// Whether a query with the selections `root` asks for `__schema`. What is only in a fragment that
/// is used somewhere else counts too.
fn has_schema(root: &SelectionSet, fragments: &Fragments) -> bool {
	let mut sets = vec![root];
	sets.extend(fragments.values().map(|fragment| &fragment.node.selection_set.node));
	while let Some(set) = sets.pop() {
		for selection in &set.items {
			match &selection.node {
				Selection::Field(field) if field.node.name.node == SCHEMA => return true,
				Selection::InlineFragment(fragment) => sets.push(&fragment.node.selection_set.node),
				Selection::Field(_) | Selection::FragmentSpread(_) => {}
			}
		}
	}
	false
}

fn select(name: &str, selection_set: Positioned<SelectionSet>) -> Positioned<Selection> {
	let pos = selection_set.pos;
	let field = Field {
		alias: None,
		name: Positioned::new(Name::new(name), pos),
		arguments: Vec::new(),
		directives: Vec::new(),
		selection_set,
	};
	Positioned::new(Selection::Field(Positioned::new(field, pos)), pos)
}

struct Defer;

impl CustomDirectiveFactory for Defer {
	fn name(&self) -> Cow<'static, str> {
		DEFER.into()
	}

	fn register(&self, registry: &mut Registry) {
		let argument = |name: &str, ty: &str, default: Option<&str>, description: &str| {
			let argument = MetaInputValue {
				name: name.to_owned(),
				description: Some(description.to_owned()),
				ty: ty.to_owned(),
				deprecation: Deprecation::NoDeprecated,
				default_value: default.map(str::to_owned),
				visible: None,
				inaccessible: false,
				tags: Vec::new(),
				is_secret: false,
				directive_invocations: Vec::new(),
			};
			(name.to_owned(), argument)
		};
		registry.add_directive(MetaDirective {
			name: DEFER.to_owned(),
			description: Some(
				"Directs the executor to deliver this fragment after the rest of the response when \
				 the `if` argument is true, for a client that reads a response in parts."
					.to_owned(),
			),
			locations: vec![
				__DirectiveLocation::FRAGMENT_SPREAD,
				__DirectiveLocation::INLINE_FRAGMENT,
			],
			args: [
				argument("if", "Boolean", Some("true"), "Delivered later when true."),
				argument("label", "String", None, "Names the fragment in the response."),
			]
			.into_iter()
			.collect(),
			is_repeatable: false,
			visible: None,
			composable: None,
		});
	}

	fn create(
		&self,
		_ctx: &ContextDirective<'_>,
		directive: &Directive,
	) -> ServerResult<Box<dyn CustomDirective>> {
		// `defer::take_out` has taken it out of every document before that runs.
		let message = format!("\"@{}\" is not for a field", directive.name.node);
		Err(ServerError::new(message, Some(directive.name.pos)))
	}
}
