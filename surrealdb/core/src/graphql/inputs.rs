//! What a client writes: the input types for the columns of a table, and the values it gives them.
//!
//! An object whose fields are defined has an input type of its own, at any depth, just as it has
//! an object type. What a record takes when it is created, replaced and changed differs, so there
//! is an input type for each ([`Form`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{InputObject, InputValue, TypeRef};
use async_graphql::{Name, Value as GraphqlValue};
use surrealdb_strand::Strand;

use super::columns::{Column, Filled, ObjectShape, Settable};
use super::error::{GraphqlError, resolver_error};
use super::kinds::{element, linked_tables, simplify};
use super::registry::{Registry, Tables};
use super::schema::{TypeScope, graphql_to_sql_kind, kind_to_type, unwrap_type};
use super::utils::GraphqlValueUtils;
use super::{ids, naming};
use crate::expr::Kind;
use crate::val::{Object as SurObject, Set as SurSet, Value};

/// What a client says with an input object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Form {
	/// Everything a new record needs that the server has no value for.
	Create,
	/// Everything a record holds, whether it is there already or not. The database applies a
	/// `DEFAULT` to a new record only, so a column with one is needed as well.
	Upsert,
	/// What changes. The rest stays as it is.
	Update,
	/// The argument of a function.
	Argument,
}

impl Form {
	/// How the names of its input types begin.
	fn verb(self) -> &'static str {
		match self {
			Form::Create => "create",
			Form::Upsert => "upsert",
			Form::Update => "update",
			Form::Argument => "",
		}
	}

	/// The name of the input type for the objects of the type `type_name`.
	pub(crate) fn input_name(self, type_name: &str) -> String {
		naming::mutation_input_name(self.verb(), type_name)
	}

	/// Whether it has a place for `column`.
	fn takes(self, column: &Column) -> bool {
		match column.settable {
			Settable::Never => false,
			Settable::OnCreate => self != Form::Update,
			Settable::OnCreateOrByEditor | Settable::Always => true,
		}
	}

	/// Whether the client may leave out `column` although it always has a value.
	fn may_omit(self, column: &Column) -> bool {
		match self {
			Form::Create | Form::Argument => column.filled != Filled::Never,
			// A record that is there keeps what it has in a column the caller cannot change. The
			// ends of a relation are `READONLY` as well, but the statement that writes one needs
			// them.
			Form::Upsert => {
				let is_end = matches!(column.key.as_str(), "in" | "out");
				let keeps =
					matches!(column.settable, Settable::OnCreate | Settable::OnCreateOrByEditor);
				column.filled == Filled::Always || (keeps && !is_end)
			}
			Form::Update => true,
		}
	}

	/// The form of the objects in a list. A list is replaced as a whole, and so are they.
	fn in_list(self) -> Self {
		if self == Form::Update {
			Form::Upsert
		} else {
			self
		}
	}
}

/// The form of the objects of `shape` in an input of the form `form`.
fn form_inside(form: Form, shape: &ObjectShape) -> Form {
	if shape.lists == 0 {
		form
	} else {
		form.in_list()
	}
}

/// The fields of the input type `input_name` for `columns`.
pub(crate) fn input_fields(
	columns: &[Arc<Column>],
	input_name: &str,
	form: Form,
	registry: &mut Registry,
) -> Vec<InputValue> {
	columns
		.iter()
		.filter(|column| is_settable(column, form))
		.filter_map(|column| {
			let what = format!("{} in `{input_name}`", column.label);
			registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field(input_name, &column.name, &column.label)?;
				let field = InputValue::new(&column.name, input_type(column, form, registry)?);
				Ok(match &column.description {
					Some(description) => field.description(description),
					None => field,
				})
			})
		})
		.collect()
}

/// Whether an input of the form `form` can say anything about `column`.
fn is_settable(column: &Column, form: Form) -> bool {
	form.takes(column)
		&& column.object.as_ref().is_none_or(|object| {
			let form = form_inside(form, object);
			object.columns.iter().any(|column| is_settable(column, form))
		})
}

/// The type of `column` in an input of the form `form`.
pub(crate) fn input_type(
	column: &Column,
	form: Form,
	registry: &mut Registry,
) -> Result<TypeRef, GraphqlError> {
	let object = match &column.object {
		Some(object) => {
			let form = form_inside(form, object);
			let name = form.input_name(&object.type_name);
			// An upsert and the lists of an update share the type.
			if registry.claim_type(&name, &column.label)? {
				let fields = input_fields(&object.columns, &name, form, registry);
				if fields.is_empty() {
					return Err(super::error::schema_error("none of its fields can be set"));
				}
				registry.push(fields.into_iter().fold(InputObject::new(&name), InputObject::field));
			}
			Some(name)
		}
		None => None,
	};
	let ty = kind_to_type(
		&column.kind,
		registry,
		&TypeScope {
			is_input: true,
			enum_scope: Some(&column.enum_scope),
			owner: &column.label,
			object: object.as_deref(),
		},
	)?;
	Ok(if form.may_omit(column) {
		unwrap_type(ty)
	} else {
		ty
	})
}

/// The object the client means with `input`, whose fields are `columns`.
///
/// The keys are those of the database, whatever the columns are called in the API. In an
/// [update](Form::Update) and an [upsert](Form::Upsert) `null` takes a value away. Anywhere else it
/// is the same as not giving one, unless the column holds a `null` of its own.
pub(crate) fn object_value(
	input: &IndexMap<Name, GraphqlValue>,
	columns: &[Arc<Column>],
	form: Form,
	tables: &Tables,
) -> Result<SurObject, GraphqlError> {
	let mut object: BTreeMap<Strand, Value> = BTreeMap::new();
	for (name, val) in input {
		let column = columns
			.iter()
			.find(|column| column.name == name.as_str())
			.ok_or_else(|| resolver_error(format!("Field `{name}` not found")))?;
		let value = column_value(val, column, form, tables)
			.map_err(|error| in_field(&column.name, error))?;
		if let Some(value) = value {
			object.insert(column.key.as_str().into(), value);
		}
	}
	Ok(SurObject::from(object))
}

/// `error`, with the field it is about.
fn in_field(name: &str, error: GraphqlError) -> GraphqlError {
	if let GraphqlError::ResolverError(message) = error {
		resolver_error(format!("`{name}`: {message}"))
	} else {
		resolver_error(format!("`{name}`: {error}"))
	}
}

/// The value the client means with `val` for `column`. `None` when that is none at all.
pub(crate) fn column_value(
	val: &GraphqlValue,
	column: &Column,
	form: Form,
	tables: &Tables,
) -> Result<Option<Value>, GraphqlError> {
	if matches!(val, GraphqlValue::Null) {
		let value = if form != Form::Update && form.may_omit(column) {
			Value::None
		} else {
			input_value(val, &column.kind, tables)?
		};
		let takes_away = matches!(form, Form::Update | Form::Upsert);
		return Ok((takes_away || !matches!(value, Value::None)).then_some(value));
	}
	let Some(object) = &column.object else {
		return input_value(val, &column.kind, tables).map(Some);
	};
	objects_value(val, object, object.lists, form_inside(form, object), tables).map(Some)
}

/// The objects of `shape` a client means with `val`, which are `lists` lists deep in it.
fn objects_value(
	val: &GraphqlValue,
	shape: &ObjectShape,
	lists: usize,
	form: Form,
	tables: &Tables,
) -> Result<Value, GraphqlError> {
	if lists > 0 {
		return list_items(val)
			.iter()
			.map(|item| {
				if matches!(item, GraphqlValue::Null) {
					Ok(Value::None)
				} else {
					objects_value(item, shape, lists - 1, form, tables)
				}
			})
			.collect::<Result<Vec<_>, _>>()
			.map(Value::from);
	}
	let input = val.as_object().ok_or_else(|| resolver_error("Expected an object"))?;
	object_value(input, &shape.columns, form, tables).map(Value::Object)
}

/// The value of `kind` a client means with `val`.
///
/// Ids are read by [`ids::parse`], so a link takes every id the API returns. `null` is the
/// absence `kind` allows, and an error where it allows none.
pub(crate) fn input_value(
	val: &GraphqlValue,
	kind: &Kind,
	tables: &Tables,
) -> Result<Value, GraphqlError> {
	let (simple, _) = simplify(kind);
	if matches!(val, GraphqlValue::Null) {
		return graphql_to_sql_kind(val, kind.clone());
	}
	if let Kind::Record(targets) = &simple {
		return ids::parse(val, targets, tables).map(Value::RecordId);
	}
	if let Some(inner) = element(&simple) {
		if linked_tables(inner).is_some() {
			let values = list_items(val)
				.iter()
				.map(|item| input_value(item, inner, tables))
				.collect::<Result<Vec<_>, _>>()?;
			return if matches!(simple, Kind::Set(..)) {
				Ok(Value::Set(SurSet::from(values)))
			} else {
				Ok(Value::from(values))
			};
		}
		if !matches!(val, GraphqlValue::List(_)) {
			return graphql_to_sql_kind(&GraphqlValue::List(vec![val.clone()]), kind.clone());
		}
	}
	graphql_to_sql_kind(val, kind.clone())
}

/// The items of a list a client sent. GraphQL reads one value where a list is expected as a list
/// of that value.
pub(crate) fn list_items(val: &GraphqlValue) -> &[GraphqlValue] {
	if let GraphqlValue::List(items) = val {
		items
	} else {
		std::slice::from_ref(val)
	}
}
