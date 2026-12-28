//! What happens to a document before `async_graphql` runs it.
//!
//! The library leaves out parts of a response without a word in some cases where the GraphQL
//! specification asks for them: what is in a fragment on a union, and what is in a fragment on the
//! root of a subscription. It also forgets the default of a variable where a directive reads it,
//! the directives of `__typename`, and an object of which a client asks nothing in the end. The
//! functions here say the same thing in words the library does understand.

use std::collections::{HashMap, HashSet};

use async_graphql::dynamic::indexmap::IndexSet;
use async_graphql::parser::types::{
	DocumentOperations, ExecutableDocument, Field, FragmentDefinition, InlineFragment,
	OperationDefinition, OperationType, Selection, SelectionSet, TypeCondition, VariableDefinition,
};
use async_graphql::registry::{MetaType, MetaTypeName, Registry};
use async_graphql::{
	Name, Pos, Positioned, ServerError, ServerResult, Value as GraphqlValue, Variables,
};

/// The named fragments of a document.
pub(super) type Fragments = HashMap<Name, Positioned<FragmentDefinition>>;

/// How many selections a document has at most. What is in a fragment counts wherever the fragment
/// is used.
const MAX_SELECTIONS: usize = 100_000;

/// How deep the selections of a document are nested at most, those in fragments included.
pub(super) const MAX_NESTING: usize = 64;

/// How many brackets of a document are open at the same time at most. Selections need one for each
/// level, and as many are left for the lists and objects in an argument.
const MAX_OPEN_BRACKETS: usize = 2 * MAX_NESTING;

const TOO_DEEP: &str = "The operation is nested too deeply";

/// The field that shows that an object is there. No client gets to see it.
pub(super) const WITNESS: &str = "__witness";

/// The field with the name of the type of an object, which every object has.
const TYPE_NAME: &str = "__typename";

/// Refuse a text in which too many brackets are open at the same time.
///
/// It comes before the parser, which calls itself for every list and object inside another one. A
/// few thousand of them overflow the stack, and that ends the server.
///
/// Brackets in strings and comments are only text. After a string without an end nothing is
/// certain, so every bracket counts from there on. The parser does not accept such a document.
pub(super) fn check_brackets(text: &str) -> ServerResult<()> {
	let mut open = 0_usize;
	let mut is_certain = true;
	let mut has_block_end = true;
	let mut rest = text.as_bytes();
	while let Some((byte, after)) = rest.split_first() {
		rest = after;
		match byte {
			b'{' | b'[' | b'(' => {
				open += 1;
				if open > MAX_OPEN_BRACKETS {
					return Err(ServerError::new(TOO_DEEP, None));
				}
			}
			b'}' | b']' | b')' => open = open.saturating_sub(1),
			b'#' if is_certain => {
				let end = after.iter().position(|byte| matches!(byte, b'\n' | b'\r'));
				rest = end.map_or(&[], |end| &after[end..]);
			}
			b'"' if is_certain => {
				let mut block = None;
				if has_block_end && let Some(content) = after.strip_prefix(b"\"\"") {
					block = after_block_string(content);
					// When there is none from here on, there is none further on either.
					has_block_end = block.is_some();
				}
				// Without an end, the three quotes are an empty string and the start of another.
				match block.or_else(|| after_string(after)) {
					Some(after) => rest = after,
					None => is_certain = false,
				}
			}
			_ => {}
		}
	}
	Ok(())
}

/// What comes after a string whose content starts with `text`. `None` when it has no end.
fn after_string(mut text: &[u8]) -> Option<&[u8]> {
	loop {
		text = match text {
			[b'"', after @ ..] => return Some(after),
			[] | [b'\n' | b'\r', ..] => return None,
			[b'\\', b'"' | b'\\', after @ ..] | [_, after @ ..] => after,
		};
	}
}

/// The same for a string between three quotes, where only three quotes can be escaped.
fn after_block_string(mut text: &[u8]) -> Option<&[u8]> {
	loop {
		text = match text {
			[b'"', b'"', b'"', after @ ..] => return Some(after),
			[] => return None,
			[b'\\', b'"', b'"', b'"', after @ ..] | [_, after @ ..] => after,
		};
	}
}

/// Refuse a document that says too much.
///
/// It comes before everything else that looks at the document, because all of that follows the
/// fragments. A few lines are enough to use one a billion times, or inside itself.
pub(super) fn check_size(document: &ExecutableDocument) -> ServerResult<()> {
	let mut left = MAX_SELECTIONS;
	let operations = document.operations.iter();
	let mut sets: Vec<_> = operations.map(|(_, it)| (&it.node.selection_set, 1)).collect();
	while let Some((set, nesting)) = sets.pop() {
		if nesting > MAX_NESTING {
			return Err(ServerError::new(TOO_DEEP, Some(set.pos)));
		}
		left = left.checked_sub(set.node.items.len()).ok_or_else(|| too_long(set))?;
		let content = set.node.items.iter().filter_map(|selection| match &selection.node {
			Selection::Field(field) => Some(&field.node.selection_set),
			Selection::FragmentSpread(spread) => {
				let fragment = document.fragments.get(&spread.node.fragment_name.node)?;
				Some(&fragment.node.selection_set)
			}
			Selection::InlineFragment(fragment) => Some(&fragment.node.selection_set),
		});
		sets.extend(content.map(|set| (set, nesting + 1)));
	}
	Ok(())
}

/// Refuse a variable of a type the API does not have.
///
/// The checks of `async_graphql` find it as well, but they look at the default values first. For
/// one of a list they need the type of its items, and panic when it is not there. That ends a
/// server that is built for release.
pub(super) fn check_types(document: &ExecutableDocument, registry: &Registry) -> ServerResult<()> {
	for (_, operation) in document.operations.iter() {
		for definition in &operation.node.variable_definitions {
			let ty = definition.node.var_type.node.to_string();
			let name = MetaTypeName::concrete_typename(&ty);
			if !registry.types.contains_key(name) {
				let error = format!("Unknown type \"{name}\"");
				return Err(ServerError::new(error, Some(definition.pos)));
			}
		}
	}
	Ok(())
}

fn too_long(set: &Positioned<SelectionSet>) -> ServerError {
	ServerError::new("The operation is too long", Some(set.pos))
}

/// The operation of `document` that a request names, or the only one.
pub(super) fn operation<'a>(
	document: &'a ExecutableDocument,
	name: Option<&str>,
) -> ServerResult<&'a Positioned<OperationDefinition>> {
	let mut operations = document.operations.iter();
	match name {
		Some(wanted) => operations
			.find(|(name, _)| name.is_some_and(|name| name == wanted))
			.map(|(_, operation)| operation)
			.ok_or_else(|| ServerError::new(format!("Unknown operation named \"{wanted}\""), None)),
		None => match (operations.next(), operations.next()) {
			(Some((_, operation)), None) => Ok(operation),
			_ => Err(ServerError::new("The request must name one of its operations", None)),
		},
	}
}

pub(super) fn operations_mut(
	document: &mut ExecutableDocument,
) -> impl Iterator<Item = &mut OperationDefinition> {
	let (one, many) = match &mut document.operations {
		DocumentOperations::Single(operation) => (Some(operation), None),
		DocumentOperations::Multiple(operations) => (None, Some(operations.values_mut())),
	};
	one.into_iter().chain(many.into_iter().flatten()).map(|operation| &mut operation.node)
}

/// Give the variables the client did not send the defaults `operation` has for them.
///
/// # Errors
///
/// When the client did not send one that the operation cannot do without. Nothing has run then.
pub(super) fn complete_variables(
	operation: &OperationDefinition,
	variables: &mut Variables,
) -> ServerResult<()> {
	for definition in &operation.variable_definitions {
		let VariableDefinition {
			name,
			var_type,
			default_value,
			..
		} = &definition.node;
		let is_required = !var_type.node.nullable;
		let problem = match (variables.get(&name.node), default_value) {
			(Some(GraphqlValue::Null), _) if is_required => "must not be null",
			(None, None) if is_required => "was not provided",
			(None, Some(default)) => {
				variables.insert(name.node.clone(), default.node.clone());
				continue;
			}
			(Some(_), _) | (None, None) => continue,
		};
		return Err(ServerError::new(
			format!("Variable \"${}\" of type \"{}\" {problem}", name.node, var_type.node),
			Some(definition.pos),
		));
	}
	Ok(())
}

/// Write out the fragments on the root of a subscription, where `async_graphql` only looks at the
/// fields.
pub(super) fn flatten_subscriptions(document: &mut ExecutableDocument, registry: &Registry) {
	let Some(root) = &registry.subscription_type else {
		return;
	};
	let is_fragment =
		|selection: &Positioned<Selection>| !matches!(selection.node, Selection::Field(_));
	let mut flattened = false;
	let fragments = document.fragments.clone();
	for operation in operations_mut(document) {
		if operation.ty != OperationType::Subscription {
			continue;
		}
		let items = &mut operation.selection_set.node.items;
		for _ in 0..MAX_NESTING {
			// What names an unknown fragment stays, for `async_graphql` to complain about.
			if !items.iter().any(is_fragment) {
				break;
			}
			flattened = true;
			*items = std::mem::take(items)
				.into_iter()
				.flat_map(|selection| contents(selection, &fragments))
				.collect();
		}
	}
	if flattened {
		// They have no use any more, and that would be an error.
		document.fragments.retain(|_, it| it.node.type_condition.node.on.node.as_str() != root);
	}
}

/// What is in a fragment, each part with the directives of the fragment. A field is what it is.
fn contents(selection: Positioned<Selection>, fragments: &Fragments) -> Vec<Positioned<Selection>> {
	let set = match &selection.node {
		Selection::Field(_) => None,
		Selection::FragmentSpread(spread) => {
			fragments.get(&spread.node.fragment_name.node).map(|it| &it.node.selection_set)
		}
		Selection::InlineFragment(fragment) => Some(&fragment.node.selection_set),
	};
	let Some(set) = set else {
		return vec![selection];
	};
	let mut items = set.node.items.clone();
	for item in &mut items {
		item.node.directives_mut().extend(selection.node.directives().iter().cloned());
	}
	items
}

/// Write each fragment on a union as one fragment for each type in the union, which is what
/// `async_graphql` understands. It drops the others without an error.
///
/// # Errors
///
/// When the document is too long then.
pub(super) fn spread_unions(
	document: &mut ExecutableDocument,
	registry: &Registry,
) -> ServerResult<()> {
	if !has_union_fragments(document, registry) {
		return Ok(());
	}
	let fragments = std::mem::take(&mut document.fragments);
	let mut spreading = Spreading {
		registry,
		fragments: &fragments,
		left: MAX_SELECTIONS,
	};
	for operation in operations_mut(document) {
		let root = match operation.ty {
			OperationType::Query => Some(&registry.query_type),
			OperationType::Mutation => registry.mutation_type.as_ref(),
			OperationType::Subscription => registry.subscription_type.as_ref(),
		};
		if let Some(root) = root {
			let scope = Scope::of(root);
			operation.selection_set = spreading.selection_set(&operation.selection_set, scope)?;
		}
	}
	for (name, fragment) in &fragments {
		// A fragment that is now written out where it was used is not used any more.
		if spreading.union(&fragment.node.type_condition, &fragment.node.selection_set).is_some() {
			continue;
		}
		let mut fragment = fragment.clone();
		let scope = Scope::of(&fragment.node.type_condition.node.on.node);
		fragment.node.selection_set =
			spreading.selection_set(&fragment.node.selection_set, scope)?;
		document.fragments.insert(name.clone(), fragment);
	}
	Ok(())
}

fn has_union_fragments(document: &ExecutableDocument, registry: &Registry) -> bool {
	let is_union = |condition: &Positioned<TypeCondition>| {
		matches!(registry.types.get(condition.node.on.node.as_str()), Some(MetaType::Union { .. }))
	};
	let definitions = document.fragments.values();
	if definitions.clone().any(|fragment| is_union(&fragment.node.type_condition)) {
		return true;
	}
	let mut sets: Vec<&SelectionSet> =
		definitions.map(|fragment| &fragment.node.selection_set.node).collect();
	sets.extend(document.operations.iter().map(|(_, it)| &it.node.selection_set.node));
	while let Some(set) = sets.pop() {
		for selection in &set.items {
			match &selection.node {
				Selection::Field(field) => sets.push(&field.node.selection_set.node),
				Selection::FragmentSpread(_) => {}
				Selection::InlineFragment(fragment) => {
					if fragment.node.type_condition.as_ref().is_some_and(is_union) {
						return true;
					}
					sets.push(&fragment.node.selection_set.node);
				}
			}
		}
	}
	false
}

struct Spreading<'a> {
	registry: &'a Registry,
	fragments: &'a Fragments,
	/// How many more selections there may be.
	left: usize,
}

/// What is known about the objects a selection set is for.
#[derive(Clone, Copy)]
struct Scope<'a> {
	type_name: &'a str,
	/// Whether it is one type out of a union. What is there for the other types has to go then,
	/// because it would be an error.
	is_one_of_many: bool,
}

impl<'a> Scope<'a> {
	fn of(type_name: &'a str) -> Self {
		Self {
			type_name,
			is_one_of_many: false,
		}
	}
}

impl<'a> Spreading<'a> {
	fn selection_set(
		&mut self,
		set: &Positioned<SelectionSet>,
		scope: Scope<'_>,
	) -> ServerResult<Positioned<SelectionSet>> {
		let count = set.node.items.len();
		self.left = self.left.checked_sub(count).ok_or_else(|| too_long(set))?;
		let mut items = Vec::with_capacity(count);
		for selection in &set.node.items {
			self.selection(selection, scope, &mut items)?;
		}
		Ok(Positioned::new(
			SelectionSet {
				items,
			},
			set.pos,
		))
	}

	/// Add what `selection` stands for to `items`.
	fn selection(
		&mut self,
		selection: &Positioned<Selection>,
		scope: Scope<'_>,
		items: &mut Vec<Positioned<Selection>>,
	) -> ServerResult<()> {
		let registry = self.registry;
		let (condition, content) = match &selection.node {
			Selection::Field(field) => {
				let mut field = field.clone();
				let parent = registry.types.get(scope.type_name);
				let definition = parent.and_then(|ty| ty.field_by_name(&field.node.name.node));
				if let Some(definition) = definition {
					let scope = Scope::of(MetaTypeName::concrete_typename(&definition.ty));
					field.node.selection_set =
						self.selection_set(&field.node.selection_set, scope)?;
				}
				items.push(Positioned::new(Selection::Field(field), selection.pos));
				return Ok(());
			}
			Selection::FragmentSpread(spread) => {
				let Some(fragment) = self.fragments.get(&spread.node.fragment_name.node) else {
					items.push(selection.clone());
					return Ok(());
				};
				(Some(&fragment.node.type_condition), &fragment.node.selection_set)
			}
			Selection::InlineFragment(fragment) => {
				(fragment.node.type_condition.as_ref(), &fragment.node.selection_set)
			}
		};

		if let Some(condition) = condition
			&& let Some(union) = self.union(condition, content)
		{
			let before = items.len();
			for type_name in union.iter().filter(|name| overlap(registry, scope.type_name, name)) {
				let scope = Scope {
					type_name,
					is_one_of_many: true,
				};
				let selection_set = self.selection_set(content, scope)?;
				if selection_set.node.items.is_empty() {
					continue;
				}
				let on = Positioned::new(Name::new(type_name), condition.node.on.pos);
				let fragment = InlineFragment {
					type_condition: Some(Positioned::new(
						TypeCondition {
							on,
						},
						condition.pos,
					)),
					directives: selection.node.directives().clone(),
					selection_set,
				};
				let fragment = Selection::InlineFragment(Positioned::new(fragment, selection.pos));
				items.push(Positioned::new(fragment, selection.pos));
			}
			if items.len() > before || scope.is_one_of_many {
				return Ok(());
			}
			// It is for nobody. `async_graphql` says so when it sees it.
			items.push(selection.clone());
			return Ok(());
		}

		let type_name = condition.map_or(scope.type_name, |it| it.node.on.node.as_str());
		if scope.is_one_of_many && !overlap(registry, scope.type_name, type_name) {
			return Ok(());
		}
		let mut selection = selection.clone();
		if let Selection::InlineFragment(fragment) = &mut selection.node {
			let scope = if scope.is_one_of_many {
				scope
			} else {
				Scope::of(type_name)
			};
			fragment.node.selection_set = self.selection_set(content, scope)?;
			if fragment.node.selection_set.node.items.is_empty() {
				return Ok(());
			}
		}
		items.push(selection);
		Ok(())
	}

	/// The types of a fragment on a union. `None` for other fragments, and for one that has fields
	/// a union does not have: that is for `async_graphql` to say.
	fn union(
		&self,
		condition: &Positioned<TypeCondition>,
		content: &Positioned<SelectionSet>,
	) -> Option<&'a IndexSet<String>> {
		let registry = self.registry;
		let ty = registry.types.get(condition.node.on.node.as_str())?;
		let MetaType::Union {
			possible_types,
			..
		} = ty
		else {
			return None;
		};
		let is_valid = |selection: &Positioned<Selection>| {
			if let Selection::Field(field) = &selection.node {
				field.node.name.node == TYPE_NAME
			} else {
				true
			}
		};
		content.node.items.iter().all(is_valid).then_some(possible_types)
	}
}

/// Whether an object can be of both types.
fn overlap(registry: &Registry, a: &str, b: &str) -> bool {
	let types = &registry.types;
	matches!((types.get(a), types.get(b)), (Some(a), Some(b)) if a.type_overlap(b))
}

/// Write each `__typename` that has directives as a fragment that has them.
///
/// The checks of `async_graphql` do not look at `__typename`. They let any directive pass there,
/// and refuse a variable that nothing else reads.
pub(super) fn wrap_type_names(document: &mut ExecutableDocument) {
	fn wrap(set: &mut SelectionSet) {
		for selection in &mut set.items {
			let pos = selection.pos;
			let field = match &mut selection.node {
				Selection::Field(field) => &mut field.node,
				Selection::FragmentSpread(_) => continue,
				Selection::InlineFragment(fragment) => {
					wrap(&mut fragment.node.selection_set.node);
					continue;
				}
			};
			wrap(&mut field.selection_set.node);
			if field.name.node != TYPE_NAME || field.directives.is_empty() {
				continue;
			}
			let directives = std::mem::take(&mut field.directives);
			let items = vec![selection.clone()];
			let fragment = InlineFragment {
				type_condition: None,
				directives,
				selection_set: Positioned::new(
					SelectionSet {
						items,
					},
					pos,
				),
			};
			selection.node = Selection::InlineFragment(Positioned::new(fragment, pos));
		}
	}

	for operation in operations_mut(document) {
		wrap(&mut operation.selection_set.node);
	}
	for fragment in document.fragments.values_mut() {
		wrap(&mut fragment.node.selection_set.node);
	}
}

/// Add a witness to each selection set of which nothing may be left: its fields have a directive,
/// or are in fragments, which may be for objects of another type.
///
/// `async_graphql` answers an object without fields with a null, and that says that there is no
/// such object. The result is whether there are witnesses now, for [`clean`] to remove from the
/// answer.
pub(super) fn add_witnesses(document: &mut ExecutableDocument) -> bool {
	fn add(set: &mut Positioned<SelectionSet>) -> bool {
		let items = &mut set.node.items;
		let is_certain = |selection: &Positioned<Selection>| matches!(&selection.node, Selection::Field(field) if field.node.directives.is_empty());
		let is_witness = |selection: &Positioned<Selection>| matches!(&selection.node, Selection::Field(field) if field.node.response_key().node == WITNESS);
		let mut added = items.iter().any(is_witness);
		if !items.is_empty() && !items.iter().any(is_certain) {
			items.push(witness(set.pos));
			added = true;
		}
		for selection in items {
			added |= match &mut selection.node {
				Selection::Field(field) => add(&mut field.node.selection_set),
				Selection::FragmentSpread(_) => false,
				Selection::InlineFragment(fragment) => add(&mut fragment.node.selection_set),
			};
		}
		added
	}

	let mut added = false;
	for operation in operations_mut(document) {
		if operation.ty != OperationType::Subscription {
			added |= add(&mut operation.selection_set);
			continue;
		}
		// The root of a subscription has one field, and that decides what is sent.
		for selection in &mut operation.selection_set.node.items {
			if let Selection::Field(field) = &mut selection.node {
				added |= add(&mut field.node.selection_set);
			}
		}
	}
	for fragment in document.fragments.values_mut() {
		added |= add(&mut fragment.node.selection_set);
	}
	added
}

/// The field for a selection set at `pos` that is in every object it is for.
pub(super) fn witness(pos: Pos) -> Positioned<Selection> {
	let field = Field {
		alias: Some(Positioned::new(Name::new(WITNESS), pos)),
		name: Positioned::new(Name::new(TYPE_NAME), pos),
		arguments: Vec::new(),
		directives: Vec::new(),
		selection_set: Positioned::new(SelectionSet::default(), pos),
	};
	Positioned::new(Selection::Field(Positioned::new(field, pos)), pos)
}

/// Remove the witnesses from an answer.
pub(super) fn clean(value: &mut GraphqlValue) {
	match value {
		GraphqlValue::List(items) => items.iter_mut().for_each(clean),
		GraphqlValue::Object(entries) => {
			entries.shift_remove(WITNESS);
			entries.values_mut().for_each(clean);
		}
		GraphqlValue::Null
		| GraphqlValue::Number(_)
		| GraphqlValue::String(_)
		| GraphqlValue::Boolean(_)
		| GraphqlValue::Binary(_)
		| GraphqlValue::Enum(_) => {}
	}
}

/// What a part of a document needs from the rest of it.
#[derive(Default)]
pub(super) struct Used {
	pub variables: HashSet<Name>,
	pub fragments: HashSet<Name>,
}

impl Used {
	pub(super) fn by(set: &SelectionSet, fragments: &Fragments) -> Self {
		let mut used = Self::default();
		let mut sets = vec![set];
		while let Some(set) = sets.pop() {
			for selection in &set.items {
				let selection = &selection.node;
				let of_directives =
					selection.directives().iter().flat_map(|directive| &directive.node.arguments);
				let of_field = if let Selection::Field(field) = selection {
					field.node.arguments.as_slice()
				} else {
					&[]
				};
				for (_, value) in of_directives.chain(of_field) {
					let Ok(_) = value.node.clone().into_const_with(|name| {
						used.variables.insert(name);
						Ok::<_, std::convert::Infallible>(GraphqlValue::Null)
					});
				}
				match selection {
					Selection::Field(field) => sets.push(&field.node.selection_set.node),
					Selection::FragmentSpread(spread) => {
						let name = &spread.node.fragment_name.node;
						if used.fragments.insert(name.clone()) {
							sets.extend(fragments.get(name).map(|it| &it.node.selection_set.node));
						}
					}
					Selection::InlineFragment(fragment) => {
						sets.push(&fragment.node.selection_set.node);
					}
				}
			}
		}
		used
	}
}
