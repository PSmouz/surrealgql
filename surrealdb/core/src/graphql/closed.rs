//! Columns that only an owner or editor may write.
//!
//! The database leaves out a value for a column the caller may not write, and does not say so. To a
//! client that looks like a success. Where the permission is `NONE` the definition alone says that
//! this will happen, so the mutation is refused before it writes anything. A permission with a
//! condition is about the record and what is written to it, so it stays with the database.

use std::sync::Arc;

use async_graphql::dynamic::ResolverContext;

use super::columns::Column;
use super::error::{GraphqlError, resolver_error};
use super::registry::Table;
use super::tables::caller;
use super::utils::is_editor;
use crate::catalog::{FieldDefinition, Permission};
use crate::expr::literal::ObjectEntry;
use crate::expr::{Data, Expr, Idiom, Literal, Part};
use crate::val::{Object as SurObject, Value};

/// What a mutation does to a record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Write {
	Create,
	/// Change it, or replace what it holds.
	Update,
}

/// A column that is closed to everybody but owners and editors.
pub(crate) struct ClosedColumn {
	/// The way to it from the record, as its definition says it. The column need not be part of
	/// the API: one inside a `FLEXIBLE` object may have no type.
	path: Vec<Part>,
	to_creates: bool,
	to_updates: bool,
}

impl ClosedColumn {
	fn is_closed_to(&self, write: Write) -> bool {
		match write {
			Write::Create => self.to_creates,
			Write::Update => self.to_updates,
		}
	}
}

/// The closed columns of a table, from the definitions `fds` of its fields.
pub(crate) fn closed_columns(fds: &[FieldDefinition], is_relation: bool) -> Vec<ClosedColumn> {
	fds.iter()
		.filter(|fd| fd.computed.is_none() && fd.key_part.is_none())
		// The database asks for no permission to write these.
		.filter(|fd| !(fd.name.is_id() || is_relation && is_end(&fd.name)))
		.map(|fd| ClosedColumn {
			path: fd.name.0.clone(),
			to_creates: matches!(fd.create_permission, Permission::None),
			to_updates: matches!(fd.update_permission, Permission::None),
		})
		.filter(|column| column.to_creates || column.to_updates)
		.collect()
}

/// Whether a relation connects its records by this column.
fn is_end(name: &Idiom) -> bool {
	matches!(name.0.as_slice(), [Part::Field(key)] if matches!(key.as_str(), "in" | "out"))
}

/// The columns of a table that the caller of a request may not write.
pub(crate) struct Closed<'a> {
	table: &'a Table,
	columns: &'a [ClosedColumn],
}

impl<'a> Closed<'a> {
	/// Those of `table`. An owner or editor may write all of them.
	pub(crate) fn to_caller(
		ctx: &ResolverContext<'_>,
		table: &'a Table,
	) -> Result<Self, GraphqlError> {
		let (datastore, session) = caller(ctx)?;
		let columns = if is_editor(datastore, session) {
			&[]
		} else {
			table.closed.as_slice()
		};
		Ok(Self {
			table,
			columns,
		})
	}

	/// Refuse to write `object` when it says something about one of them.
	pub(crate) fn check(&self, object: &SurObject, write: Write) -> Result<(), GraphqlError> {
		for column in self.columns.iter().filter(|column| column.is_closed_to(write)) {
			if let Some(name) = find_in(object, &column.path, &self.table.columns, write) {
				let name = name.join(".");
				return Err(resolver_error(match write {
					Write::Create => format!("You may not give a new record a value for `{name}`"),
					Write::Update => format!("You may not change `{name}`"),
				}));
			}
		}
		Ok(())
	}

	/// `CONTENT object` for a record that is there. It names what the record has in the columns
	/// that are closed to updates.
	///
	/// The database would keep that by itself. But before that it refuses content without the
	/// value of a column that must have one. What a list holds it keeps by its place, and that
	/// cannot be said here.
	pub(crate) fn keep(&self, object: SurObject) -> Data {
		let mut content = Value::Object(object).into_literal();
		for column in self.columns.iter().filter(|column| column.to_updates) {
			keep(&mut content, &column.path);
		}
		Data::ContentExpression(content)
	}
}

/// What the API calls the column at `path`, when `object`, which has the `columns`, says something
/// about it.
fn find_in(
	object: &SurObject,
	path: &[Part],
	columns: &[Arc<Column>],
	write: Write,
) -> Option<Vec<String>> {
	let (Part::Field(key), rest) = path.split_first()? else {
		return None;
	};
	let value = object.get(key.as_str())?;
	let column = columns.iter().find(|column| column.key == key.as_str());
	let mut name = find(value, rest, inside(column), write)?;
	// The client has said the key itself, so it is no news when the API has no name for it.
	name.insert(0, column.map_or(key.as_str(), |column| &column.name).to_owned());
	Some(name)
}

/// The same for a `value` in such an object, or in a list, from which `path` starts.
fn find(
	value: &Value,
	path: &[Part],
	columns: &[Arc<Column>],
	write: Write,
) -> Option<Vec<String>> {
	let is_change = write == Write::Update;
	let Some((part, rest)) = path.split_first() else {
		return (is_change || !value.is_nullish()).then(Vec::new);
	};
	if value.is_nullish() {
		// To take away an object or a list is to take away what is in it.
		return is_change.then(|| names(path, columns));
	}
	match (part, value) {
		(Part::Field(_), Value::Object(object)) => find_in(object, path, columns, write),
		// A change replaces a list with all that is in it.
		(Part::All, Value::Array(_) | Value::Set(_)) if is_change && rest.is_empty() => {
			Some(Vec::new())
		}
		// Nothing is changed in the items of a new list. A closed value one of them does not name
		// is the same as in any new object.
		(Part::All, Value::Array(items)) => {
			items.iter().find_map(|item| find(item, rest, columns, Write::Create))
		}
		(Part::All, Value::Set(items)) => {
			items.iter().find_map(|item| find(item, rest, columns, Write::Create))
		}
		(Part::All, Value::Object(object)) => {
			object.values().find_map(|item| find(item, rest, columns, write))
		}
		_ => None,
	}
}

/// What the API calls the columns along `path`, as far as it shows them.
fn names(path: &[Part], columns: &[Arc<Column>]) -> Vec<String> {
	let mut names = Vec::new();
	let mut columns = columns;
	for part in path {
		if let Part::Field(key) = part {
			let Some(column) = columns.iter().find(|column| column.key == key.as_str()) else {
				break;
			};
			names.push(column.name.clone());
			columns = inside(Some(column));
		}
	}
	names
}

/// The columns of the objects in `column`.
fn inside(column: Option<&Arc<Column>>) -> &[Arc<Column>] {
	column.and_then(|column| column.object.as_ref()).map_or(&[], |object| &object.columns)
}

/// Add to `content` what the record has at `path`, unless `content` leaves out the object it is in.
fn keep(content: &mut Expr, path: &[Part]) -> Option<()> {
	// A list whose items are closed is closed.
	let items = path.iter().rev().take_while(|part| matches!(part, Part::All)).count();
	let path = &path[..path.len() - items];
	let mut content = content;
	let mut parts = path.iter().peekable();
	while let Some(Part::Field(key)) = parts.next() {
		let Expr::Literal(Literal::Object(entries)) = content else {
			return None;
		};
		let entry = entries.iter().position(|entry| entry.key == *key);
		if parts.peek().is_none() {
			if entry.is_none() {
				entries.push(ObjectEntry {
					key: key.clone(),
					value: Expr::Idiom(Idiom(path.to_vec())),
				});
			}
			return Some(());
		}
		content = &mut entries[entry?].value;
	}
	None
}
