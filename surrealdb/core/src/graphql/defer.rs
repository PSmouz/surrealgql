//! `@defer`: fragments that arrive after the rest of a response.
//!
//! `async_graphql` runs a document from its root to its leaves and does not know the directive. So
//! a document that uses it becomes several: one without the fragments, and for each fragment one
//! with nothing but the way to it. They run one after the other, and the later ones start from what
//! the first has [found](super::answers::Kept) on that way.
//!
//! What this module does needs no database. [`take_out`] takes the fragments out, and [`put_back`]
//! undoes it for a client that wants one response. [`find`] finds the places where the fragments
//! belong, [`Deferred::document`] makes the document of one, and [`Deferred::deliver`] cuts what
//! that document has answered into a part for each object, as Relay reads them.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;

use async_graphql::parser::types::{
	Directive, DocumentOperations, ExecutableDocument, Field, InlineFragment, OperationDefinition,
	OperationType, Selection, SelectionSet, TypeCondition,
};
use async_graphql::{
	Name, PathSegment, Pos, Positioned, Response, ServerError, ServerResult, Value as GraphqlValue,
	Variables,
};

use super::documents::{Fragments, Used, WITNESS, clean, operations_mut, witness};
use super::naming;

pub(super) const DEFER: &str = "defer";

/// The labels of the fragments that were taken out of a document. Each is skipped by a directive
/// whose position in the text is in line 0, which no text has, and in the column with the index of
/// its label.
pub(super) type Labels = Vec<Option<String>>;

/// Make `document` leave out the fragments it wants to be delivered later.
///
/// They stay in it behind a `@skip`, so that the limits on depth and complexity hold for all of
/// the document. A witness in each shows later for which objects it was. Nothing is left of the
/// directive, whatever it says, and `Labels` is empty when nothing comes later.
///
/// # Errors
///
/// When the directive is not used as it is meant to be. `async_graphql` would not notice.
pub(super) fn take_out(
	document: &mut ExecutableDocument,
	variables: &Variables,
) -> ServerResult<Labels> {
	let conditions = document
		.fragments
		.iter()
		.map(|(name, fragment)| (name.clone(), fragment.node.type_condition.clone()))
		.collect();
	let mut taking = Taking {
		variables,
		conditions,
		labels: Vec::new(),
		read: HashSet::new(),
	};
	for operation in operations_mut(document) {
		taking.selection_set(&mut operation.selection_set)?;
	}
	for fragment in document.fragments.values_mut() {
		taking.selection_set(&mut fragment.node.selection_set)?;
	}
	let Taking {
		labels,
		read,
		..
	} = taking;

	for (_, operation) in document.operations.iter() {
		let operation = &operation.node;
		if operation.ty != OperationType::Query
			&& has_deferred_root(&operation.selection_set.node, &document.fragments)
		{
			return Err(ServerError::new(
				format!("\"@defer\" cannot be used at the root of a {}", operation.ty),
				Some(operation.selection_set.pos),
			));
		}
	}
	// A variable that only `@defer` reads has no use any more, and that would be an error.
	if !read.is_empty() {
		let fragments = document.fragments.clone();
		for operation in operations_mut(document) {
			let used = Used::by(&operation.selection_set.node, &fragments).variables;
			operation.variable_definitions.retain(|definition| {
				let name = &definition.node.name.node;
				!read.contains(name) || used.contains(name)
			});
		}
	}
	Ok(labels)
}

/// Undo [`take_out`], but for the directive itself and the witnesses: `document` then selects
/// everything at once.
pub(super) fn put_back(document: &mut ExecutableDocument) {
	fn selection_set(set: &mut SelectionSet) {
		for selection in &mut set.items {
			match &mut selection.node {
				Selection::Field(field) => selection_set(&mut field.node.selection_set.node),
				Selection::FragmentSpread(_) => {}
				Selection::InlineFragment(fragment) => {
					fragment.node.directives.retain(|directive| label_index(directive).is_none());
					selection_set(&mut fragment.node.selection_set.node);
				}
			}
		}
	}
	for operation in operations_mut(document) {
		selection_set(&mut operation.selection_set.node);
	}
	for fragment in document.fragments.values_mut() {
		selection_set(&mut fragment.node.selection_set.node);
	}
}

struct Taking<'a> {
	variables: &'a Variables,
	/// What each named fragment is for.
	conditions: HashMap<Name, Positioned<TypeCondition>>,
	labels: Labels,
	/// The variables that decide about `@defer`.
	read: HashSet<Name>,
}

impl Taking<'_> {
	fn selection_set(&mut self, set: &mut Positioned<SelectionSet>) -> ServerResult<()> {
		for selection in &mut set.node.items {
			let label = match &mut selection.node {
				Selection::Field(field) => {
					self.selection_set(&mut field.node.selection_set)?;
					continue;
				}
				Selection::FragmentSpread(spread) => self.label(&mut spread.node.directives)?,
				Selection::InlineFragment(fragment) => {
					self.selection_set(&mut fragment.node.selection_set)?;
					self.label(&mut fragment.node.directives)?
				}
			};
			if let Some(label) = label {
				self.leave_out(selection, label);
			}
		}
		Ok(())
	}

	/// Take `@defer` out of the `directives` of a fragment, and give its label when the fragment is
	/// to be delivered later.
	fn label(
		&mut self,
		directives: &mut Vec<Positioned<Directive>>,
	) -> ServerResult<Option<Option<String>>> {
		let is_defer = |directive: &Positioned<Directive>| directive.node.name.node == DEFER;
		let Some(index) = directives.iter().position(is_defer) else {
			return Ok(None);
		};
		let directive = directives.remove(index);
		if let Some(second) = directives.iter().find(|directive| is_defer(directive)) {
			return Err(ServerError::new(
				"\"@defer\" can only be used once at one place",
				Some(second.pos),
			));
		}

		let mut label = None;
		let mut is_active = true;
		for (name, value) in directive.node.arguments {
			let mut variable = None;
			let Ok(given) = value.node.into_const_with(|name| {
				let given = self.variables.get(&name).cloned().unwrap_or(GraphqlValue::Null);
				variable = Some(name);
				Ok::<_, Infallible>(given)
			});
			match (name.node.as_str(), given) {
				("label", GraphqlValue::String(text)) if variable.is_none() => label = Some(text),
				("label", GraphqlValue::Null) if variable.is_none() => {}
				("label", _) => {
					return Err(ServerError::new(
						"The label of \"@defer\" must be a string, and not a variable",
						Some(value.pos),
					));
				}
				("if", GraphqlValue::Boolean(answer)) => is_active = answer,
				("if", GraphqlValue::Null) => {}
				("if", _) => {
					return Err(ServerError::new(
						"The argument \"if\" of \"@defer\" must be a boolean",
						Some(value.pos),
					));
				}
				(other, _) => {
					return Err(ServerError::new(
						format!("Unknown argument \"{other}\" on directive \"@defer\""),
						Some(name.pos),
					));
				}
			}
			self.read.extend(variable);
		}
		Ok(is_active.then_some(label))
	}

	/// Skip the fragment `selection`, whose label is `label`.
	fn leave_out(&mut self, selection: &mut Positioned<Selection>, label: Option<String>) {
		let pos = selection.pos;
		let skip = Positioned::new(
			Directive {
				name: Positioned::new(Name::new("skip"), pos),
				arguments: vec![(
					Positioned::new(Name::new("if"), pos),
					Positioned::new(GraphqlValue::Boolean(true).into_value(), pos),
				)],
			},
			Pos {
				line: 0,
				column: self.labels.len(),
			},
		);
		match &mut selection.node {
			Selection::InlineFragment(fragment) => {
				fragment.node.directives.push(skip);
				fragment.node.selection_set.node.items.push(witness(pos));
			}
			Selection::FragmentSpread(spread) => {
				// Whoever has read the document so far says what is wrong with an unknown fragment.
				let Some(condition) = self.conditions.get(&spread.node.fragment_name.node) else {
					return;
				};
				let mut directives = std::mem::take(&mut spread.node.directives);
				directives.push(skip);
				let spread = Selection::FragmentSpread(spread.clone());
				selection.node = Selection::InlineFragment(Positioned::new(
					InlineFragment {
						type_condition: Some(condition.clone()),
						directives,
						selection_set: Positioned::new(
							SelectionSet {
								items: vec![Positioned::new(spread, pos), witness(pos)],
							},
							pos,
						),
					},
					pos,
				));
			}
			Selection::Field(_) => return,
		}
		self.labels.push(label);
	}
}

/// Which label belongs to a fragment that has this directive, when it is one [`take_out`] added.
fn label_index(directive: &Positioned<Directive>) -> Option<usize> {
	(directive.pos.line == 0).then_some(directive.pos.column)
}

/// Whether a fragment on the root itself was taken out.
fn has_deferred_root(root: &SelectionSet, fragments: &Fragments) -> bool {
	let mut seen = HashSet::new();
	let mut sets = vec![root];
	while let Some(set) = sets.pop() {
		for selection in &set.items {
			match &selection.node {
				Selection::Field(_) => {}
				Selection::FragmentSpread(spread) => {
					let name = &spread.node.fragment_name.node;
					if seen.insert(name) {
						sets.extend(fragments.get(name).map(|it| &it.node.selection_set.node));
					}
				}
				Selection::InlineFragment(fragment) => {
					if fragment.node.directives.iter().any(|it| label_index(it).is_some()) {
						return true;
					}
					sets.push(&fragment.node.selection_set.node);
				}
			}
		}
	}
	false
}

/// The names of the fields a request asks for, wherever it does.
#[derive(Default)]
pub(super) struct Asked {
	/// Those in the part of the answer at hand.
	now: HashSet<Name>,
	/// Those in the fragments that come later.
	later: HashSet<Name>,
}

impl Asked {
	/// The fields in `document`.
	pub(super) fn by(document: &ExecutableDocument) -> Self {
		let mut asked = Self::default();
		let mut seen = HashSet::new();
		let operations = document.operations.iter();
		let mut sets: Vec<_> =
			operations.map(|(_, it)| (&it.node.selection_set.node, false)).collect();
		while let Some((set, is_later)) = sets.pop() {
			for selection in &set.items {
				match &selection.node {
					Selection::Field(field) => {
						let names = if is_later {
							&mut asked.later
						} else {
							&mut asked.now
						};
						names.insert(field.node.name.node.clone());
						sets.push((&field.node.selection_set.node, is_later));
					}
					Selection::FragmentSpread(spread) => {
						let name = &spread.node.fragment_name.node;
						if seen.insert((name, is_later)) {
							let fragment = document.fragments.get(name);
							sets.extend(fragment.map(|it| (&it.node.selection_set.node, is_later)));
						}
					}
					Selection::InlineFragment(fragment) => {
						let is_deferred =
							fragment.node.directives.iter().any(|it| label_index(it).is_some());
						sets.push((&fragment.node.selection_set.node, is_later || is_deferred));
					}
				}
			}
		}
		asked
	}

	/// Whether the column `name` is asked for in the part at hand, as a value or as a connection.
	pub(super) fn has(&self, name: &str) -> bool {
		self.now.contains(name) || self.now.contains(naming::connection_field_name(name).as_str())
	}

	/// Whether the field `name` is asked for in the part at hand or in one that comes later.
	pub(super) fn has_ever(&self, name: &str) -> bool {
		self.now.contains(name) || self.later.contains(name)
	}
}

/// A fragment that is delivered later, at one of the places where the operation uses it.
#[derive(Debug)]
pub(super) struct Deferred {
	/// The index of its label.
	pub label: usize,
	/// Which selection leads to it, from the root of the operation on. A named fragment counts as
	/// if its content stood where it is used.
	address: Vec<usize>,
	/// Where in the response the objects are that the fragment is for, but for the places in
	/// lists.
	keys: Vec<Name>,
	/// The deferred fragments in it.
	pub within: Vec<Deferred>,
}

/// What a deferred fragment brings for one object.
#[derive(Debug)]
pub(super) struct Payload {
	/// Where in the response the object is.
	pub path: Vec<PathSegment>,
	pub data: GraphqlValue,
	/// The errors in it. Their paths begin at the object, because that is where Relay looks for
	/// them.
	pub errors: Vec<ServerError>,
}

/// Find where `operation` uses the fragments [`take_out`] took out of its document.
pub(super) fn find(
	operation: &OperationDefinition,
	fragments: &Fragments,
	variables: &Variables,
) -> Vec<Deferred> {
	let mut finding = Finding {
		fragments,
		variables,
		address: Vec::new(),
		keys: Vec::new(),
	};
	let mut found = Vec::new();
	finding.selection_set(&operation.selection_set.node, &mut found);
	found
}

struct Finding<'a> {
	fragments: &'a Fragments,
	variables: &'a Variables,
	address: Vec<usize>,
	keys: Vec<Name>,
}

impl Finding<'_> {
	fn selection_set(&mut self, set: &SelectionSet, found: &mut Vec<Deferred>) {
		for (index, selection) in set.items.iter().enumerate() {
			if !self.is_included(selection.node.directives()) {
				continue;
			}
			self.address.push(index);
			match &selection.node {
				Selection::Field(field) => {
					self.keys.push(field.node.response_key().node.clone());
					self.selection_set(&field.node.selection_set.node, found);
					self.keys.pop();
				}
				Selection::FragmentSpread(spread) => {
					if let Some(fragment) = self.fragments.get(&spread.node.fragment_name.node) {
						self.selection_set(&fragment.node.selection_set.node, found);
					}
				}
				Selection::InlineFragment(fragment) => {
					let content = &fragment.node.selection_set.node;
					if let Some(label) = fragment.node.directives.iter().find_map(label_index) {
						let mut within = Vec::new();
						self.selection_set(content, &mut within);
						found.push(Deferred {
							label,
							address: self.address.clone(),
							keys: self.keys.clone(),
							within,
						});
					} else {
						self.selection_set(content, found);
					}
				}
			}
			self.address.pop();
		}
	}

	/// Whether the client wants what has these `directives` at all.
	fn is_included(&self, directives: &[Positioned<Directive>]) -> bool {
		directives.iter().filter(|directive| label_index(directive).is_none()).all(|directive| {
			let wanted = match directive.node.name.node.as_str() {
				"skip" => false,
				"include" => true,
				_ => return true,
			};
			directive.node.get_argument("if").is_none_or(|value| {
				let Ok(given) = value.node.clone().into_const_with(|name| {
					let given = self.variables.get(&name).cloned();
					Ok::<_, Infallible>(given.unwrap_or(GraphqlValue::Null))
				});
				given == GraphqlValue::Boolean(wanted)
			})
		})
	}
}

impl Deferred {
	/// The document that asks for what is in the fragment, and for nothing but the way to it.
	///
	/// `None` when the fragment is not from this operation.
	pub(super) fn document(
		&self,
		operation: &Positioned<OperationDefinition>,
		fragments: &Fragments,
	) -> Option<ExecutableDocument> {
		let selection_set = way(&operation.node.selection_set, &self.address, fragments)?;
		let used = Used::by(&selection_set.node, fragments);
		let variable_definitions = operation.node.variable_definitions.iter();
		let definition = OperationDefinition {
			ty: operation.node.ty,
			variable_definitions: variable_definitions
				.filter(|definition| used.variables.contains(&definition.node.name.node))
				.cloned()
				.collect(),
			directives: Vec::new(),
			selection_set,
		};
		Some(ExecutableDocument {
			operations: DocumentOperations::Single(Positioned::new(definition, operation.pos)),
			fragments: fragments
				.iter()
				.filter(|(name, _)| used.fragments.contains(*name))
				.map(|(name, fragment)| (name.clone(), fragment.clone()))
				.collect(),
		})
	}

	/// Whether `data` has an object where the fragment belongs. `data` is what is at the first
	/// `depth` keys of the way there.
	pub(super) fn has_place_in(&self, data: &GraphqlValue, depth: usize) -> bool {
		fn has_object(value: &GraphqlValue, keys: &[Name]) -> bool {
			match value {
				GraphqlValue::List(items) => items.iter().any(|item| has_object(item, keys)),
				GraphqlValue::Object(entries) => keys.split_first().is_none_or(|(key, keys)| {
					entries.get(key).is_some_and(|value| has_object(value, keys))
				}),
				GraphqlValue::Null
				| GraphqlValue::Number(_)
				| GraphqlValue::String(_)
				| GraphqlValue::Boolean(_)
				| GraphqlValue::Binary(_)
				| GraphqlValue::Enum(_) => false,
			}
		}
		self.keys.get(depth..).is_some_and(|keys| has_object(data, keys))
	}

	/// How many keys lead to an object the fragment is for.
	pub(super) fn depth(&self) -> usize {
		self.keys.len()
	}

	/// Cut what the document of the fragment has answered into a part for each object it is for.
	pub(super) fn deliver(&self, response: Response) -> Vec<Payload> {
		let mut payloads = Vec::new();
		cut(response.data, &self.keys, &mut Vec::new(), &mut payloads);
		for mut error in response.errors {
			let payload =
				payloads.iter_mut().find(|payload| error.path.starts_with(payload.path.as_slice()));
			// What is wrong on the way to the objects was said when the client got them.
			if let Some(payload) = payload {
				error.path.drain(..payload.path.len());
				payload.errors.push(error);
			}
		}
		payloads
	}
}

/// What is left of `set` when only what is at `address` counts.
fn way(
	set: &Positioned<SelectionSet>,
	address: &[usize],
	fragments: &Fragments,
) -> Option<Positioned<SelectionSet>> {
	let Some((index, address)) = address.split_first() else {
		return Some(set.clone());
	};
	let selection = set.node.items.get(*index)?;
	let step = match &selection.node {
		Selection::Field(field) => Selection::Field(Positioned::new(
			Field {
				alias: field.node.alias.clone(),
				name: field.node.name.clone(),
				arguments: field.node.arguments.clone(),
				directives: field.node.directives.clone(),
				selection_set: way(&field.node.selection_set, address, fragments)?,
			},
			field.pos,
		)),
		Selection::FragmentSpread(spread) => {
			let fragment = &fragments.get(&spread.node.fragment_name.node)?.node;
			Selection::InlineFragment(Positioned::new(
				InlineFragment {
					type_condition: Some(fragment.type_condition.clone()),
					directives: spread.node.directives.clone(),
					selection_set: way(&fragment.selection_set, address, fragments)?,
				},
				spread.pos,
			))
		}
		Selection::InlineFragment(fragment) => {
			let mut directives = fragment.node.directives.clone();
			directives.retain(|directive| label_index(directive).is_none());
			Selection::InlineFragment(Positioned::new(
				InlineFragment {
					type_condition: fragment.node.type_condition.clone(),
					directives,
					selection_set: way(&fragment.node.selection_set, address, fragments)?,
				},
				fragment.pos,
			))
		}
	};
	let items = vec![Positioned::new(step, selection.pos)];
	Some(Positioned::new(
		SelectionSet {
			items,
		},
		set.pos,
	))
}

/// Collect the objects the `keys` lead to from `value`, when the fragment was for them. `path` is
/// where `value` is.
fn cut(
	value: GraphqlValue,
	keys: &[Name],
	path: &mut Vec<PathSegment>,
	payloads: &mut Vec<Payload>,
) {
	match value {
		GraphqlValue::List(items) => {
			for (index, item) in items.into_iter().enumerate() {
				path.push(PathSegment::Index(index));
				cut(item, keys, path, payloads);
				path.pop();
			}
		}
		GraphqlValue::Object(mut entries) => {
			if let Some((key, keys)) = keys.split_first() {
				if let Some(value) = entries.swap_remove(key) {
					path.push(PathSegment::Field(key.to_string()));
					cut(value, keys, path, payloads);
					path.pop();
				}
			} else if entries.contains_key(WITNESS) {
				let mut data = GraphqlValue::Object(entries);
				clean(&mut data);
				payloads.push(Payload {
					path: path.clone(),
					data,
					errors: Vec::new(),
				});
			}
		}
		GraphqlValue::Null
		| GraphqlValue::Number(_)
		| GraphqlValue::String(_)
		| GraphqlValue::Boolean(_)
		| GraphqlValue::Binary(_)
		| GraphqlValue::Enum(_) => {}
	}
}
