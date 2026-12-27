//! The columns of the API, from their definitions to their values.
//!
//! `DEFINE FIELD` names paths: `price`, `price.per_night`, `rooms.bedrooms.*.title`. [`build`]
//! turns the paths of a table into a tree of [`Column`]s. An object whose fields are defined, as
//! paths below it or in its own type, has an object type of its own, at any depth and inside
//! lists. Only an object nobody described is the `Object` scalar.
//!
//! The columns of a table, the fields of an object in it, the columns of a relation on an edge and
//! the result of a function are the same thing here. They get their types from one function and
//! their values from another ([`Column::resolve`]), so what holds for one holds for all.
//!
//! Records a value links to are read as the caller. A link to a record that does not exist and one
//! to a record the caller may not see look the same: `null`, no element of a list, or the same
//! error where the type allows neither.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_graphql::dynamic::{Field, Object, ResolverContext, TypeRef};
use async_graphql::{Name, Value as GraphqlValue};
use futures::FutureExt;
use surrealdb_strand::Strand;
use surrealdb_types::ToSql;

use super::answers::{self, Answer, Found, LaterPart, known_field, parent};
use super::error::{GraphqlError, internal_error, resolver_error};
use super::kinds::{element, enum_literals, fill_in, innermost, literal_fields, simplify};
use super::registry::{Registry, Tables};
use super::schema::{
	MAX_ARRAY_DEPTH, TypeScope, geometry_answer, kind_to_type, sanitize_kind_for_exposed_tables,
	sql_value_to_graphql_value, unwrap_type,
};
use super::tables::{
	CachedRecord, execute_select, read_only, record_answer, select_all, skip_unasked,
};
use super::{connections, naming};
use crate::catalog::{DefineDefault, FieldDefinition, Permission};
use crate::expr::part::Part;
use crate::expr::{Expr, Kind};
use crate::val::{Datetime, Object as SurObject, RecordId, TableName, Value};

/// When a client may give a column its value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Settable {
	/// The server computes it.
	Never,
	/// It is `READONLY` and the server does not fill it, so only a new record can take it.
	OnCreate,
	/// Its permissions let only an owner or editor change it. For everybody else it is as if it
	/// were `READONLY`.
	OnCreateOrByEditor,
	Always,
}

/// When the server has a value for a column the client gives none for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Filled {
	Never,
	/// It has a `DEFAULT`, which a record gets when it is created.
	OnCreate,
	Always,
}

impl Filled {
	fn of(fd: &FieldDefinition) -> Self {
		// A `VALUE` made of what the client gives is no value without it.
		let from_client =
			|value: &Expr| value.to_sql().contains("$value") || value.to_sql().contains("$input");
		if fd.value.as_ref().is_some_and(|value| !from_client(value))
			|| matches!(fd.default, DefineDefault::Always(_))
		{
			Filled::Always
		} else if matches!(fd.default, DefineDefault::Set(_)) {
			Filled::OnCreate
		} else {
			Filled::Never
		}
	}
}

/// One column of a table, or one field of an object inside a record.
pub(crate) struct Column {
	/// The key its value is stored under.
	pub key: String,
	/// Its name in the API.
	pub name: String,
	/// What reports call it: "field `price.per_night` of table `home`".
	pub label: String,
	/// What it holds. Types the database names are resolved, and the tables the API does not show
	/// are taken out.
	pub kind: Kind,
	/// The type of the field that shows it.
	pub ty: TypeRef,
	/// What names the enum of a column that is a choice of texts.
	pub enum_scope: String,
	pub description: Option<String>,
	pub settable: Settable,
	pub filled: Filled,
	/// Whether the database computes its value when somebody reads it.
	pub is_computed: bool,
	/// The object type of its value, when the fields of the object are defined.
	pub object: Option<ObjectShape>,
	/// How its value is shown.
	output: Output,
}

/// The object type of the objects in a column.
pub(crate) struct ObjectShape {
	pub type_name: String,
	/// How many lists the objects are in.
	pub lists: usize,
	pub columns: Vec<Arc<Column>>,
}

/// What some columns are fields of.
#[derive(Clone)]
pub(crate) struct Owner {
	/// The name of the type.
	pub type_name: String,
	/// What the enums of the columns are named after. An edge shows the columns of its relation
	/// and shares their enums, so it has the name of the relation's own type here.
	pub enum_owner: String,
	/// What reports call the definition the columns belong to: "table `home`".
	pub label: String,
	/// The way there from the record, such as `price.per_night.`.
	path: String,
}

impl Owner {
	/// The columns of `table` as fields of the type `type_name`, with enums named after
	/// `enum_owner`.
	pub(crate) fn new(type_name: &str, enum_owner: &str, label: String) -> Self {
		Self {
			type_name: type_name.to_owned(),
			enum_owner: enum_owner.to_owned(),
			label,
			path: String::new(),
		}
	}

	/// The fields of the objects in the column `name`, which are `lists` lists deep.
	fn inside(&self, name: &str, key: &str, lists: usize) -> Self {
		Self {
			type_name: naming::nested_object_type_name(&self.type_name, name),
			enum_owner: naming::nested_object_type_name(&self.enum_owner, name),
			label: self.label.clone(),
			path: format!("{}{key}{}.", self.path, ".*".repeat(lists)),
		}
	}

	fn describe(&self, key: &str) -> String {
		format!("field `{}{key}` of {}", self.path, self.label)
	}
}

/// What reports call a table.
pub(crate) fn table_label(table: &TableName) -> String {
	format!("table `{table}`")
}

// ---------------------------------------------------------------------------
// From definitions to columns
// ---------------------------------------------------------------------------

/// What is defined at one path and below it.
struct Node<'a> {
	/// How many lists lie between the parent and the key: the `*` in front of it.
	lists: usize,
	key: &'a str,
	definition: Option<&'a FieldDefinition>,
	/// Definitions of what is in the lists of the column (`x.*`), with how many lists deep it is.
	elements: Vec<(usize, &'a FieldDefinition)>,
	children: Vec<Node<'a>>,
}

/// Add the definition `fd`, whose path from here on is `parts`.
fn insert<'a>(nodes: &mut Vec<Node<'a>>, parts: &'a [Part], fd: &'a FieldDefinition) {
	let lists = parts.iter().take_while(|part| matches!(part, Part::All)).count();
	let Some(Part::Field(key)) = parts.get(lists) else {
		return;
	};
	let index = nodes
		.iter()
		.position(|node| node.lists == lists && node.key == key.as_str())
		.unwrap_or_else(|| {
			nodes.push(Node {
				lists,
				key: key.as_str(),
				definition: None,
				elements: Vec::new(),
				children: Vec::new(),
			});
			nodes.len() - 1
		});
	let node = &mut nodes[index];
	let rest = &parts[lists + 1..];
	if rest.is_empty() {
		node.definition = Some(fd);
	} else if rest.iter().all(|part| matches!(part, Part::All)) {
		node.elements.push((rest.len(), fd));
	} else {
		insert(&mut node.children, rest, fd);
	}
}

/// A column to build.
struct Candidate<'a> {
	key: String,
	kind: Kind,
	definition: Option<&'a FieldDefinition>,
	/// Whether nobody but an owner or editor may change it, or what is in its lists.
	is_closed_to_updates: bool,
	children: Vec<Node<'a>>,
}

impl<'a> Candidate<'a> {
	/// The column at `node`, whose kind is `known` as far as its parent says. `None` when nothing
	/// says what the column holds.
	fn new(node: Node<'a>, known: Option<Kind>) -> Option<Self> {
		let declared = node.definition.and_then(|fd| fd.field_kind.clone()).or(known);
		let mut kind = match declared {
			Some(kind) => kind,
			None if !node.children.is_empty() => Kind::Any,
			None => {
				let lists = node.elements.iter().map(|(lists, _)| *lists).max()?;
				Kind::option(lists_of(lists, Kind::Any))
			}
		};
		for (lists, fd) in &node.elements {
			if let Some(element) = &fd.field_kind {
				kind = fill_in(&kind, *lists, element);
			}
		}
		let elements = node.elements.iter().map(|(_, fd)| *fd);
		let is_closed_to_updates = node
			.definition
			.into_iter()
			.chain(elements)
			.any(|fd| matches!(fd.update_permission, Permission::None));
		Some(Self {
			key: node.key.to_owned(),
			kind,
			definition: node.definition,
			is_closed_to_updates,
			children: node.children,
		})
	}

	fn name(&self) -> String {
		match self.definition {
			Some(fd) => naming::field_graphql_name(fd),
			None => naming::graphql_safe_field_name(&self.key),
		}
	}

	/// Who gets a name two columns ask for: the one it was chosen for, then the one that is called
	/// that, then the one whose name had to be changed.
	fn rank(&self) -> u8 {
		if self.definition.is_some_and(naming::field_has_alias) {
			0
		} else if self.name() == self.key {
			1
		} else {
			2
		}
	}
}

/// `inner` in `lists` lists.
fn lists_of(lists: usize, inner: Kind) -> Kind {
	(0..lists).fold(inner, |kind, _| Kind::Array(Box::new(kind), None))
}

/// The columns `fds` define, in the order of their definitions, without those in `skip`.
///
/// A column without a type is not part of the API. One that has no place in it, because its name
/// is taken or GraphQL cannot express its type, is left out and reported.
pub(crate) fn build(
	fds: &[FieldDefinition],
	owner: &Owner,
	skip: &[&str],
	registry: &mut Registry,
) -> Vec<Arc<Column>> {
	let mut nodes = Vec::new();
	for fd in fds {
		if fd.name.0.iter().all(|part| matches!(part, Part::Field(_) | Part::All)) {
			insert(&mut nodes, &fd.name.0, fd);
		}
	}
	let candidates = nodes
		.into_iter()
		.filter(|node| node.lists == 0 && !skip.contains(&node.key))
		.filter_map(|node| Candidate::new(node, None))
		.collect();
	build_level(candidates, owner, registry)
}

fn build_level(
	candidates: Vec<Candidate<'_>>,
	owner: &Owner,
	registry: &mut Registry,
) -> Vec<Arc<Column>> {
	let mut candidates: Vec<_> = candidates.into_iter().enumerate().collect();
	candidates.sort_by_key(|(_, candidate)| candidate.rank());
	let mut columns = Vec::with_capacity(candidates.len());
	for (index, candidate) in candidates {
		let label = owner.describe(&candidate.key);
		let column = registry.attempt_or_leave_out(&label, |registry| {
			let name = candidate.name();
			registry.claim_field(&owner.type_name, &name, &label)?;
			build_column(name, candidate, owner, label.clone(), registry)
		});
		columns.extend(column.map(|column| (index, Arc::new(column))));
	}
	columns.sort_by_key(|(index, _)| *index);
	columns.into_iter().map(|(_, column)| column).collect()
}

/// The column of `owner` that is not a field with a name of its own: what a function returns or
/// takes.
pub(crate) fn build_unnamed(
	name: &str,
	kind: Kind,
	owner: &Owner,
	label: String,
	registry: &mut Registry,
) -> Result<Column, GraphqlError> {
	let candidate = Candidate {
		key: name.to_owned(),
		kind,
		definition: None,
		is_closed_to_updates: false,
		children: Vec::new(),
	};
	build_column(name.to_owned(), candidate, owner, label, registry)
}

fn build_column(
	name: String,
	candidate: Candidate<'_>,
	owner: &Owner,
	label: String,
	registry: &mut Registry,
) -> Result<Column, GraphqlError> {
	let Candidate {
		key,
		kind,
		definition,
		is_closed_to_updates,
		children,
	} = candidate;
	let mut kind = sanitize_kind_for_exposed_tables(kind, registry);

	let mut object = None;
	if let Some(lists) = object_depth(&mut kind, &children)
		&& lists <= MAX_ARRAY_DEPTH
	{
		let fields = object_fields(children, lists, literal_fields(&kind, lists));
		if !fields.is_empty() {
			let inside = owner.inside(&name, &key, lists);
			registry.claim_type(&inside.type_name, &label)?;
			let columns = build_level(fields, &inside, registry);
			if !columns.is_empty() {
				let mut ty = Object::new(&inside.type_name);
				for field in fields_of(&columns, &inside, registry) {
					ty = ty.field(field);
				}
				registry.push(ty);
				object = Some(ObjectShape {
					type_name: inside.type_name,
					lists,
					columns,
				});
			}
		}
	}

	let enum_scope = naming::field_enum_scope(&owner.enum_owner, &name);
	let output = Output::new(&kind, object.is_some(), 0);
	let mut ty = kind_to_type(
		&kind,
		registry,
		&TypeScope {
			is_input: false,
			enum_scope: Some(&enum_scope),
			owner: &label,
			object: object.as_ref().map(|object| object.type_name.as_str()),
		},
	)?;
	// A value the caller may not see is missing.
	if definition.is_some_and(|fd| !matches!(fd.select_permission, Permission::Full)) {
		ty = unwrap_type(ty);
	} else if output.is_collection() {
		ty = TypeRef::NonNull(Box::new(unwrap_type(ty)));
	}

	let description = definition
		.and_then(|fd| {
			naming::description_with_deprecation(
				fd.comment.as_deref(),
				fd.graphql_deprecated.as_deref(),
			)
		})
		.or_else(|| object.is_some().then(|| format!("Nested object field `{name}`")));
	let filled = definition.map_or(Filled::Never, Filled::of);
	let settable = match definition {
		Some(fd) if fd.computed.is_some() || fd.key_part.is_some() => Settable::Never,
		Some(fd) if fd.readonly && filled != Filled::Never => Settable::Never,
		Some(fd) if fd.readonly => Settable::OnCreate,
		_ if is_closed_to_updates => Settable::OnCreateOrByEditor,
		_ => Settable::Always,
	};
	Ok(Column {
		key,
		name,
		label,
		kind,
		ty,
		enum_scope,
		description,
		settable,
		filled,
		is_computed: definition.is_some_and(|fd| fd.computed.is_some()),
		object,
		output,
	})
}

/// How many lists deep the objects in a column are that `kind` and the definitions below it
/// describe. `None` when the column holds no objects.
///
/// Where `kind` does not say what the column holds, the definitions below it do, and `kind` is made
/// to say so.
fn object_depth(kind: &mut Kind, children: &[Node<'_>]) -> Option<usize> {
	let (lists, inner) = innermost(kind);
	if matches!(inner, Kind::Object) {
		return Some(lists);
	}
	if !matches!(inner, Kind::Any) {
		return None;
	}
	let depth = children.iter().map(|child| child.lists).find(|depth| *depth >= lists)?;
	let objects = lists_of(depth - lists, Kind::Object);
	*kind = if matches!(kind, Kind::Any) {
		Kind::option(objects)
	} else {
		fill_in(kind, lists, &objects)
	};
	// A union whose members have nothing in common stays `any`.
	(innermost(kind) == (depth, Kind::Object)).then_some(depth)
}

/// The fields of the objects `lists` lists deep in a column: those defined below it and those its
/// type spells out. A definition says more, so it wins.
fn object_fields<'a>(
	children: Vec<Node<'a>>,
	lists: usize,
	mut spelled_out: Vec<(String, Kind)>,
) -> Vec<Candidate<'a>> {
	let mut fields = Vec::new();
	for child in children.into_iter().filter(|child| child.lists == lists) {
		let known = spelled_out
			.iter()
			.position(|(key, _)| key == child.key)
			.map(|index| spelled_out.remove(index).1);
		fields.extend(Candidate::new(child, known));
	}
	fields.extend(spelled_out.into_iter().map(|(key, kind)| Candidate {
		key,
		kind,
		definition: None,
		is_closed_to_updates: false,
		children: Vec::new(),
	}));
	fields
}

/// The fields that show `columns` on the type of `owner`: one for each column, and beside each
/// list of objects or records its connection.
pub(crate) fn fields_of(
	columns: &[Arc<Column>],
	owner: &Owner,
	registry: &mut Registry,
) -> Vec<Field> {
	let mut fields: Vec<Field> = Vec::with_capacity(columns.len());
	for column in columns {
		fields.push(column.field());
		if column.output.is_collection() {
			let what = format!("the connection of {}", column.label);
			fields.extend(registry.attempt_or_leave_out(&what, |registry| {
				connections::list_connection_field(column, owner, registry)
			}));
		}
	}
	fields
}

// ---------------------------------------------------------------------------
// From values to the API
// ---------------------------------------------------------------------------

/// An object inside a record.
pub(crate) struct ObjectValue {
	pub data: SurObject,
	/// The version of the record it was read from.
	pub version: Option<Datetime>,
}

/// How a value is shown.
enum Output {
	/// As what it is.
	Plain,
	/// As the enum value of its text.
	Enum(Vec<(Strand, Name)>),
	/// As the record it names. `tagged` when the type of the field leaves open which table that is.
	Record {
		tagged: bool,
	},
	/// As a GeoJSON object. `tagged` when the type of the field leaves open which.
	Geometry {
		tagged: bool,
	},
	/// As an object with a type of its own.
	Object,
	List(Box<Output>),
}

impl Output {
	/// How values of `kind` are shown, in step with the type [`kind_to_type`] gives them.
	/// `typed` says that the objects in `kind` have a type of their own.
	fn new(kind: &Kind, typed: bool, depth: usize) -> Self {
		let (kind, _) = simplify(kind);
		if let Some(literals) = enum_literals(&kind) {
			let values = naming::literal_enum_values(&literals);
			return Output::Enum(
				literals
					.into_iter()
					.map(Strand::from)
					.zip(values.into_iter().map(Name::new))
					.collect(),
			);
		}
		if let Kind::Record(tables) = &kind {
			return Output::Record {
				tagged: tables.len() != 1,
			};
		}
		if let Kind::Geometry(shapes) = &kind {
			return Output::Geometry {
				tagged: shapes.len() != 1,
			};
		}
		if typed && matches!(kind, Kind::Object) {
			return Output::Object;
		}
		match element(&kind) {
			Some(element) if depth < MAX_ARRAY_DEPTH => {
				Output::List(Box::new(Output::new(element, typed, depth + 1)))
			}
			_ => Output::Plain,
		}
	}

	/// Whether it is a list whose elements can be the nodes of a connection.
	fn is_collection(&self) -> bool {
		if let Output::List(element) = self {
			matches!(**element, Output::Object | Output::Record { .. })
		} else {
			false
		}
	}

	/// Whether it takes other records to show a value.
	fn has_links(&self) -> bool {
		if let Output::List(element) = self {
			element.has_links()
		} else {
			matches!(self, Output::Record { .. })
		}
	}

	/// The records `value` links to.
	fn links(&self, value: &Value, out: &mut Vec<RecordId>) {
		match (self, value) {
			(
				Output::Record {
					..
				},
				value,
			) => out.extend(link(value).cloned()),
			(Output::List(element), Value::Array(values)) => {
				values.iter().for_each(|value| element.links(value, out));
			}
			(Output::List(element), Value::Set(values)) => {
				values.iter().for_each(|value| element.links(value, out));
			}
			_ => {}
		}
	}

	/// `value` as the API shows it, with the records it links to in `records`. `None` for one that
	/// is missing, and for a link to a record that is not in `records`.
	fn show(&self, value: Value, records: &Records<'_>, version: Option<Datetime>) -> Found {
		if matches!(value, Value::None | Value::Null) {
			return Ok(None);
		}
		Ok(match (self, value) {
			(Output::Plain, value) => {
				let value = sql_value_to_graphql_value(value)?;
				// A number GraphQL cannot carry, such as `NaN`, is null.
				(value != GraphqlValue::Null).then_some(Answer::Plain(value))
			}
			(Output::Enum(values), Value::String(text)) => {
				let Some((_, name)) = values.iter().find(|(literal, _)| *literal == text) else {
					return Err(mismatch());
				};
				Some(Answer::Plain(GraphqlValue::Enum(name.clone())))
			}
			(
				Output::Record {
					tagged,
				},
				value,
			) => records.answer(link(&value).ok_or_else(mismatch)?, *tagged),
			(
				Output::Geometry {
					tagged,
				},
				Value::Geometry(geometry),
			) => Some(geometry_answer(geometry, *tagged)),
			(Output::Object, Value::Object(data)) => Some(Answer::thing(ObjectValue {
				data,
				version,
			})),
			(Output::List(element), Value::Array(values)) => {
				Some(element.show_list(values, records, version)?)
			}
			(Output::List(element), Value::Set(values)) => {
				Some(element.show_list(values, records, version)?)
			}
			_ => return Err(mismatch()),
		})
	}

	/// A list of `values`, each shown in this way.
	///
	/// A plain value that is missing is `null` in the list. Anything else that is missing is not
	/// in it: links that lead nowhere, and what `async_graphql` has no `null` for.
	fn show_list(
		&self,
		values: impl IntoIterator<Item = Value>,
		records: &Records<'_>,
		version: Option<Datetime>,
	) -> Result<Answer, GraphqlError> {
		let mut out = Vec::new();
		for value in values {
			match self.show(value, records, version)? {
				Some(answer) => out.push(answer),
				None if matches!(self, Output::Plain) => {
					out.push(Answer::Plain(GraphqlValue::Null));
				}
				None => {}
			}
		}
		Ok(Answer::List(out))
	}
}

/// The record `value` links to. A `FETCH` puts the record itself in the place of the link.
fn link(value: &Value) -> Option<&RecordId> {
	let value = if let Value::Object(record) = value {
		record.get("id")?
	} else {
		value
	};
	if let Value::RecordId(rid) = value {
		Some(rid)
	} else {
		None
	}
}

/// The error for a value that is not of the type its definition gives it, which the database
/// allows for a record that is older than the definition.
fn mismatch() -> GraphqlError {
	resolver_error("The stored value does not have the type its definition gives it")
}

impl Column {
	/// The field that shows the column.
	fn field(self: &Arc<Self>) -> Field {
		let column = Arc::clone(self);
		let field = if self.output.has_links() || self.is_computed {
			answers::field(&self.name, self.ty.clone(), move |ctx| {
				let column = Arc::clone(&column);
				async move {
					let (value, version) = column.value(&ctx).await?;
					column.resolve(&ctx, value, version).await
				}
				.boxed()
			})
		} else {
			known_field(&self.name, self.ty.clone(), move |ctx| {
				let (data, version) = data_of(ctx)?;
				let value = data.get(&column.key).cloned().unwrap_or(Value::None);
				column.required(false, column.output.show(value, &Records::default(), version)?)
			})
		};
		match &self.description {
			Some(description) => field.description(description),
			None => field,
		}
	}

	/// The value of the column in the record or object the field belongs to, and the version of the
	/// record it was read from.
	pub(crate) async fn value(
		&self,
		ctx: &ResolverContext<'_>,
	) -> Result<(Value, Option<Datetime>), GraphqlError> {
		let (data, version) = data_of(ctx)?;
		if let Some(value) = data.get(&self.key) {
			return Ok((value.clone(), version));
		}
		// The part of the answer that has read the record did not ask for the column, and so did
		// not make the database compute it.
		if self.is_computed
			&& ctx.data_opt::<LaterPart>().is_some()
			&& let Some(record) =
				parent::<CachedRecord>(ctx).or_else(|| connections::relation_of(ctx))
		{
			let what = Value::RecordId(record.rid.clone()).into_literal();
			let mut stmt = select_all(vec![what], version);
			read_only(&mut stmt, [self.key.as_str()]);
			let row = execute_select(ctx, stmt).await?.pop();
			let value = row.and_then(|row| row.get(&self.key).cloned());
			return Ok((value.unwrap_or(Value::None), version));
		}
		Ok((Value::None, version))
	}

	/// What the API shows for the stored `value`, if anything.
	pub(crate) async fn show(
		&self,
		ctx: &ResolverContext<'_>,
		value: Value,
		version: Option<Datetime>,
	) -> Found {
		let mut links = Vec::new();
		self.output.links(&value, &mut links);
		let records = load_records(ctx, links, version).await?;
		self.output.show(value, &records, version)
	}

	/// The value of the field for the stored `value`.
	pub(crate) async fn resolve(
		&self,
		ctx: &ResolverContext<'_>,
		value: Value,
		version: Option<Datetime>,
	) -> Found {
		let is_link = link(&value).is_some();
		let shown = self.show(ctx, value, version).await?;
		self.required(is_link, shown)
	}

	/// `shown`, unless it is nothing where the type of the field asks for something. `link` says
	/// that the column holds the id of a record.
	fn required(&self, link: bool, shown: Option<Answer>) -> Found {
		if shown.is_some() || !matches!(self.ty, TypeRef::NonNull(_)) {
			return Ok(shown);
		}
		if self.output.is_collection() {
			return Ok(Some(Answer::List(Vec::new())));
		}
		Err(resolver_error(if link {
			format!("The record `{}` links to does not exist, or you may not see it", self.name)
		} else {
			format!("`{}` has no value, although its type says it always has one", self.name)
		}))
	}

	/// The elements of a list column as the nodes of a connection, each with its position in the
	/// list. Links that lead nowhere are not among them.
	pub(crate) async fn nodes(
		&self,
		ctx: &ResolverContext<'_>,
		value: Value,
		version: Option<Datetime>,
	) -> Result<Vec<(usize, Answer)>, GraphqlError> {
		let Output::List(element) = &self.output else {
			return Err(internal_error("a connection over a column that is no list"));
		};
		let mut links = Vec::new();
		self.output.links(&value, &mut links);
		let records = load_records(ctx, links, version).await?;
		let values = if let Value::Array(values) = value {
			values.0
		} else if let Value::Set(values) = value {
			values.into_iter().collect()
		} else if matches!(value, Value::None | Value::Null) {
			Vec::new()
		} else {
			return Err(mismatch());
		};
		let mut nodes = Vec::with_capacity(values.len());
		for (position, value) in values.into_iter().enumerate() {
			nodes.extend(element.show(value, &records, version)?.map(|node| (position, node)));
		}
		Ok(nodes)
	}

	/// The type of the nodes of the connection over a list column.
	pub(crate) fn node_type(&self) -> String {
		let mut ty = &self.ty;
		loop {
			match ty {
				TypeRef::Named(name) => return name.to_string(),
				TypeRef::NonNull(inner) | TypeRef::List(inner) => ty = inner,
			}
		}
	}

	/// Whether its value is the id of one record.
	pub(crate) fn is_link(&self) -> bool {
		matches!(self.output, Output::Record { .. })
	}

	/// Whether everybody sees the value of the column, as far as they see the record.
	pub(crate) fn is_never_null(&self) -> bool {
		matches!(self.ty, TypeRef::NonNull(_))
	}
}

/// The data a field reads from: that of the record or object it belongs to, or that of the
/// relation an edge stands for.
fn data_of<'a>(
	ctx: &ResolverContext<'a>,
) -> Result<(&'a SurObject, Option<Datetime>), GraphqlError> {
	if let Some(record) = parent::<CachedRecord>(ctx) {
		Ok((&record.data, record.version))
	} else if let Some(object) = parent::<ObjectValue>(ctx) {
		Ok((&object.data, object.version))
	} else if let Some(relation) = connections::relation_of(ctx) {
		Ok((&relation.data, relation.version))
	} else {
		Err(internal_error("a column of something that is no record"))
	}
}

/// Records of the API by their ids.
#[derive(Default)]
pub(crate) struct Records<'a> {
	records: HashMap<RecordId, Arc<CachedRecord>>,
	tables: Option<&'a Tables>,
}

impl Records<'_> {
	/// The record `rid` as the value of a field. `tagged` when the type of the field leaves open
	/// which table it is of.
	pub(crate) fn answer(&self, rid: &RecordId, tagged: bool) -> Option<Answer> {
		record_answer(Arc::clone(self.records.get(rid)?), tagged, self.tables?)
	}
}

/// Read the records `ids` as the caller.
///
/// A record that is missing from the answer does not exist, is not the caller's to see, or belongs
/// to a table the API does not show. The answer does not say which.
pub(crate) async fn load_records<'a>(
	ctx: &ResolverContext<'a>,
	mut ids: Vec<RecordId>,
	version: Option<Datetime>,
) -> Result<Records<'a>, GraphqlError> {
	if ids.is_empty() {
		return Ok(Records::default());
	}
	let tables = Tables::of(ctx)?;
	let mut seen = HashSet::new();
	ids.retain(|rid| tables.contains(&rid.table) && seen.insert(rid.clone()));
	let mut records = HashMap::with_capacity(ids.len());
	if !ids.is_empty() {
		let read_from: HashSet<&TableName> = ids.iter().map(|rid| &rid.table).collect();
		let read_from = read_from.into_iter().filter_map(|name| tables.get(name)).map(Arc::as_ref);
		let what = ids.iter().map(|rid| Value::RecordId(rid.clone()).into_literal()).collect();
		let mut stmt = select_all(what, version);
		skip_unasked(&mut stmt, ctx, read_from);
		for data in execute_select(ctx, stmt).await? {
			if let Some(record) = CachedRecord::new(data, version) {
				records.insert(record.rid.clone(), Arc::new(record));
			}
		}
	}
	Ok(Records {
		records,
		tables: Some(tables),
	})
}
