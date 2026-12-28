//! Columns that the caller of a mutation may not write, and what becomes of the record around them.
//!
//! The database leaves out a value for a column the caller may not write, and does not say so. To a
//! client that looks like a success. Where the permission is `NONE` the definition alone says that
//! this will happen, so the mutation is refused before it writes anything ([`Closed::check`]). A
//! permission with a condition is about the record and what is written to it, so it stays with the
//! database.
//!
//! Of what a mutation replaces, the database keeps the values the caller may not change, each by
//! itself and without what is around it. An object could lose what it must have that way. So an
//! object or a list that is left out stays as it is when something in it is not the caller's to
//! change ([`Closed::complete`]). What else can go wrong shows in the types of the record: one that
//! breaks them is not written ([`Closed::check_records`]).

use std::collections::HashSet;
use std::sync::Arc;

use async_graphql::dynamic::ResolverContext;

use super::columns::Column;
use super::error::{GraphqlError, internal_error, resolver_error};
use super::registry::Table;
use super::tables::caller;
use super::utils::is_editor;
use super::writes::{Failure, Writer};
use crate::catalog::{FieldDefinition, Permission};
use crate::expr::{Idiom, Kind, Part};
use crate::val::{Object as SurObject, RecordId, Set as SurSet, Value};

/// What a mutation does to a record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Write {
	Create,
	/// Change what it names, and replace the lists in that.
	Change,
	/// Replace everything the record holds.
	Replace,
}

/// Whether somebody who is no owner or editor may write to a column.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum May {
	Always,
	/// There is a condition.
	Sometimes,
	Never,
}

impl From<&Permission> for May {
	fn from(permission: &Permission) -> Self {
		match permission {
			Permission::Full => May::Always,
			Permission::Specific(_) => May::Sometimes,
			Permission::None => May::Never,
		}
	}
}

/// What the definition of a column says about writing to it.
pub(crate) struct Rule {
	/// The way to the column from the record. The column need not be part of the API: one inside a
	/// `FLEXIBLE` object may have no type.
	path: Vec<Part>,
	kind: Option<Kind>,
	create: May,
	update: May,
	/// Whether nobody may change what it holds once it is there.
	is_readonly: bool,
	/// Whether there are callers who do not see it.
	is_hidden: bool,
}

/// The rules for the columns of a table, from the definitions `fds` of its fields.
pub(crate) fn rules(fds: &[FieldDefinition], is_relation: bool) -> Vec<Rule> {
	let hides = |fd: &FieldDefinition| !matches!(fd.select_permission, Permission::Full);
	fds.iter()
		.filter(|fd| fd.computed.is_none() && fd.key_part.is_none())
		// The database asks for no permission to write these.
		.filter(|fd| !(fd.name.is_id() || is_relation && is_end(&fd.name)))
		.map(|fd| Rule {
			path: fd.name.0.clone(),
			kind: fd.field_kind.clone(),
			create: (&fd.create_permission).into(),
			update: (&fd.update_permission).into(),
			is_readonly: fd.readonly,
			is_hidden: fds.iter().any(|outer| hides(outer) && fd.name.0.starts_with(&outer.name.0)),
		})
		.collect()
}

/// Whether a relation connects its records by this column.
fn is_end(name: &Idiom) -> bool {
	matches!(name.0.as_slice(), [Part::Field(key)] if matches!(key.as_str(), "in" | "out"))
}

/// What the caller of a request may not write in the records of a table.
pub(crate) struct Closed<'a> {
	table: &'a Table,
	/// Whether the permissions of the columns concern the caller. They do not concern an owner or
	/// editor.
	is_restricted: bool,
}

impl<'a> Closed<'a> {
	pub(crate) fn to_caller(
		ctx: &ResolverContext<'_>,
		table: &'a Table,
	) -> Result<Self, GraphqlError> {
		let (datastore, session) = caller(ctx)?;
		Ok(Self {
			table,
			is_restricted: !is_editor(datastore, session),
		})
	}

	/// Refuse to write `object` when it says something about a column that is closed to the caller.
	pub(crate) fn check(&self, object: &SurObject, write: Write) -> Result<(), GraphqlError> {
		if !self.is_restricted {
			return Ok(());
		}
		for rule in &self.table.rules {
			let may = if write == Write::Create {
				rule.create
			} else {
				rule.update
			};
			if may == May::Never
				&& let Some(name) = find_in(object, &rule.path, &self.table.columns, write)
			{
				return Err(refusal(&name, write));
			}
		}
		Ok(())
	}

	/// The columns that can keep a value when something replaces what they are in.
	fn keepers(&self) -> impl Iterator<Item = Keeper<'a>> {
		let is_restricted = self.is_restricted;
		self.table.rules.iter().filter_map(move |rule| {
			let may = if is_restricted {
				rule.update
			} else {
				May::Always
			};
			let is_inside = rule.path.len() > 1;
			let keeps = may == May::Never || is_inside && (may != May::Always || rule.is_readonly);
			keeps.then_some(Keeper {
				rule,
				may,
				is_hidden: is_restricted && rule.is_hidden,
			})
		})
	}

	/// Whether it takes the record to know what [`Closed::complete`] makes of `said`.
	pub(crate) fn depends_on_record(&self, said: &SurObject, write: Write) -> bool {
		self.keepers().any(|keeper| write == Write::Replace || has_list_in(said, &keeper.rule.path))
	}

	/// What to write to the record `rid`, which the caller sees, when the client has `said`
	/// something about it: that, and what the record keeps.
	pub(crate) async fn complete(
		&self,
		writer: &Writer<'_>,
		rid: &RecordId,
		said: &SurObject,
		write: Write,
	) -> Result<SurObject, Failure> {
		if !self.depends_on_record(said, write) {
			return Ok(said.clone());
		}
		let stored = writer.stored(rid).await?;
		// This is about the lists the caller sees, and how long they are.
		let seen = if self.is_restricted {
			let mut keys = Vec::new();
			for keeper in self.keepers() {
				if let [Part::Field(key), rest @ ..] = keeper.rule.path.as_slice()
					&& rest.iter().any(|part| !matches!(part, Part::Field(_)))
					&& !keys.contains(&key.as_str())
				{
					keys.push(key.as_str());
				}
			}
			writer.seen(rid, keys).await?
		} else {
			stored.clone()
		};
		let mut whole = Value::Object(said.clone());
		for keeper in self.keepers() {
			let path = &keeper.rule.path;
			if !keeper.keep(&mut whole, &stored, &seen, path, write) {
				return Err(refusal(&names(path, &self.table.columns), write).into());
			}
		}
		let Value::Object(whole) = whole else {
			return Err(internal_error("a record is no object").into());
		};
		Ok(whole)
	}

	/// Whether the database may take something out of what the caller writes, so that
	/// [`Closed::check_records`] has to look at it.
	pub(crate) fn checks_records(&self) -> bool {
		self.table.rules.iter().any(|rule| {
			let is_limited = rule.create != May::Always || rule.update != May::Always;
			self.is_restricted && is_limited || rule.is_readonly && rule.path.len() > 1
		})
	}

	/// Refuse what `writer` has written when it leaves a record that breaks the types of the table.
	///
	/// The database looks at the types before it takes out what the caller may not write.
	pub(crate) async fn check_records(&self, writer: &Writer<'_>) -> Result<(), Failure> {
		if !self.checks_records() {
			return Ok(());
		}
		let rules = &self.table.rules;
		for (rid, record) in writer.written(&self.table.name).await? {
			let mut broken = misfits(rules, &record);
			if broken.is_empty() {
				continue;
			}
			// What was broken before is not the fault of this mutation.
			let before: HashSet<Idiom> =
				misfits(rules, &writer.committed(&rid).await?).into_iter().collect();
			broken.retain(|path| !before.contains(path));
			if let Some(path) = broken.first() {
				let names = names(path, &self.table.columns);
				let what = if names.is_empty() {
					"a column the API does not show".to_owned()
				} else {
					format!("`{}`", names.join("."))
				};
				return Err(resolver_error(format!(
					"Nothing was written: the record would have no valid value for {what}"
				))
				.into());
			}
		}
		Ok(())
	}

	/// The `message` of the database about a value that does not fit, without the value. `None`
	/// when there can be nothing in the value that the caller does not see.
	///
	/// The database does not quote a value that is hidden, but it quotes an object or a list that
	/// has a hidden value in it. With [`Closed::complete`] the client need not even have named
	/// that.
	pub(crate) fn conceal(&self, message: &str) -> Option<String> {
		let is_inside = |rule: &Rule| rule.is_hidden && rule.path.len() > 1;
		if !self.is_restricted || !self.table.rules.iter().any(is_inside) {
			return None;
		}
		if message.starts_with("Found ") && message.contains(", but field must conform to: ") {
			let (_, column) = message.rsplit_once(" for field `")?;
			return Some(format!("Found a value for field `{column}"));
		}
		let (expected, _) = message.split_once(" but found ")?;
		Some(expected.to_owned())
	}
}

/// The error for a `write` to the column the API calls `name`.
fn refusal(name: &[String], write: Write) -> GraphqlError {
	let name = name.join(".");
	resolver_error(match write {
		Write::Create => format!("You may not give a new record a value for `{name}`"),
		Write::Change | Write::Replace => format!("You may not change `{name}`"),
	})
}

// ---------------------------------------------------------------------------
// What a client says about a column
// ---------------------------------------------------------------------------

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
	let is_change = write != Write::Create;
	let Some((part, rest)) = path.split_first() else {
		return (is_change || !value.is_nullish()).then(Vec::new);
	};
	// Whether everything in `value` is closed. Then no other value can take its place.
	let is_closed = part.as_old_index().is_none() && rest.iter().all(|part| *part == Part::All);
	if let Some(items) = items(value) {
		if is_change && is_closed {
			return Some(Vec::new());
		}
		let mut items = items.into_iter().enumerate().filter(|(index, _)| is_about(part, *index));
		return items.find_map(|(_, item)| find(item, rest, columns, in_list(write)));
	}
	let Value::Object(object) = value else {
		// What takes the place of an object or a list takes away what is in it.
		return is_change.then(|| names(path, columns));
	};
	if matches!(part, Part::Field(_)) {
		return find_in(object, path, columns, write);
	}
	if write == Write::Replace && is_closed {
		return Some(Vec::new());
	}
	object.values().find_map(|value| find(value, rest, columns, write))
}

/// What a mutation does to the items of a list it writes. A change does not leave them as they are
/// where it says nothing about them.
fn in_list(write: Write) -> Write {
	if write == Write::Create {
		write
	} else {
		Write::Replace
	}
}

fn is_list(value: &Value) -> bool {
	matches!(value, Value::Array(_) | Value::Set(_))
}

/// The items of `value`, if it is a list or a set.
///
/// The database steps into both with any part of a path, and compares what they hold by its place.
fn items(value: &Value) -> Option<Vec<&Value>> {
	if let Value::Array(items) = value {
		Some(items.0.iter().collect())
	} else if let Value::Set(items) = value {
		Some(items.iter().collect())
	} else {
		None
	}
}

/// What is in a list or an object.
fn parts(value: &Value) -> Vec<&Value> {
	if let Value::Object(object) = value {
		object.values().collect()
	} else {
		items(value).unwrap_or_default()
	}
}

/// Whether a definition with `part` for the items of a list is about the one at `index`. `tags.*`
/// is about each of them, and `tags[0]` about the first.
fn is_about(part: &Part, index: usize) -> bool {
	part.as_old_index().is_none_or(|only| only == index)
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

// ---------------------------------------------------------------------------
// What a record keeps
// ---------------------------------------------------------------------------

/// A column that can keep its value when something replaces what it is in.
struct Keeper<'a> {
	rule: &'a Rule,
	/// Whether the caller may change it, unless it is `READONLY`.
	may: May,
	/// Whether there may be something in it that the caller does not see.
	is_hidden: bool,
}

/// What there is where nothing is.
static NOTHING: Value = Value::None;

impl Keeper<'_> {
	/// Add to `said` what stays of `stored`, which it takes the place of, because of the column at
	/// `path` in them. The caller sees `seen` of it. `false` when `said` takes away what has to
	/// stay.
	fn keep(
		&self,
		said: &mut Value,
		stored: &Value,
		seen: &Value,
		path: &[Part],
		write: Write,
	) -> bool {
		let Some((part, rest)) = path.split_first() else {
			return true;
		};
		let is_object = matches!(said, Value::Object(_));
		if !is_object && !is_list(said) {
			// It takes the place of an object or a list.
			return !(self.rule.is_readonly && has(stored, path));
		}
		if is_object && is_list(stored) || is_list(said) && matches!(stored, Value::Object(_)) {
			// So does an object in the place of a list, and the other way round.
			let stays = |(index, item)| is_about(part, index) && self.stays(item, rest);
			if self.may == May::Sometimes || !parts(stored).into_iter().enumerate().any(stays) {
				return true;
			}
			// Only the record tells, and that is not for those who do not see what it holds.
			let is_seen = is_list(seen) == is_list(stored) && !parts(seen).is_empty();
			if !is_seen {
				*said = stored.clone();
			}
			return !is_seen;
		}
		if let Value::Array(items) = said {
			if matches!(stored, Value::Set(_)) {
				// The items get their places from the set, and not from the client.
				items.0 = SurSet::from(std::mem::take(&mut items.0)).into_iter().collect();
			}
			return self.keep_items(&mut items.0, stored, seen, path);
		}
		if let Value::Set(set) = said {
			let mut items: Vec<_> = std::mem::take(set).into_iter().collect();
			let is_kept = self.keep_items(&mut items, stored, seen, path);
			*set = SurSet::from(items);
			return is_kept;
		}
		let Value::Object(said) = said else {
			return true;
		};
		if let Part::Field(key) = part {
			return self.keep_entry(said, key.as_str(), stored, seen, rest, write);
		}
		let Value::Object(entries) = stored else {
			return true;
		};
		entries.iter().all(|(key, _)| self.keep_entry(said, key, stored, seen, rest, write))
	}

	/// The same for what the objects have under `key`, from which `path` starts.
	fn keep_entry(
		&self,
		said: &mut SurObject,
		key: &str,
		stored: &Value,
		seen: &Value,
		path: &[Part],
		write: Write,
	) -> bool {
		let (stored, seen) = (entry(stored, key), entry(seen, key));
		match said.get_mut(key) {
			// To give no value for a column that nobody can change is to leave it out.
			Some(value) if !(path.is_empty() && value.is_none() && self.rule.is_readonly) => {
				self.keep(value, stored, seen, path, write)
			}
			None if write == Write::Change => true,
			_ => {
				if self.stays(stored, path) {
					said.insert(key, stored.clone());
				}
				true
			}
		}
	}

	/// The same for the items of a list or a set.
	fn keep_items(
		&self,
		said: &mut Vec<Value>,
		stored: &Value,
		seen: &Value,
		path: &[Part],
	) -> bool {
		let Some((part, path)) = path.split_first() else {
			return true;
		};
		let (stored, seen) = (parts(stored), parts(seen));
		for (index, (said, stored)) in said.iter_mut().zip(&stored).enumerate() {
			let seen = seen.get(index).copied().unwrap_or(&NOTHING);
			if is_about(part, index) && !self.keep(said, stored, seen, path, Write::Replace) {
				return false;
			}
		}
		let mut gone = stored.into_iter().enumerate().skip(said.len());
		if said.len() < seen.len() {
			// The client means to take away what the caller sees. A condition is for the database.
			let stays = |(index, item)| is_about(part, index) && self.stays(item, path);
			return self.may == May::Sometimes || !gone.any(stays);
		}
		said.extend(gone.map(|(_, item)| item.clone()));
		true
	}

	/// Whether `stored`, in which the column is at `path`, stays when the client leaves it out.
	fn stays(&self, stored: &Value, path: &[Part]) -> bool {
		if stored.is_none() {
			return false;
		}
		if path.is_empty() {
			// A condition is for the database, and there is nothing around the value.
			return self.may != May::Sometimes;
		}
		// Whether there is a value may depend on what is in the record only if the caller sees it.
		self.may != May::Always || self.is_hidden || has(stored, path)
	}
}

/// What `value` has under `key`.
fn entry<'a>(value: &'a Value, key: &str) -> &'a Value {
	if let Value::Object(object) = value {
		object.get(key).unwrap_or(&NOTHING)
	} else {
		&NOTHING
	}
}

/// Whether there is something at `path` in `value`.
fn has(value: &Value, path: &[Part]) -> bool {
	let mut is_there = false;
	value.walk_ref(path, &mut |value| is_there |= !value.is_none());
	is_there
}

/// Whether `object` has a list on the way that `path` goes, or what could take the place of one.
fn has_list_in(object: &SurObject, path: &[Part]) -> bool {
	let Some((Part::Field(key), rest)) = path.split_first() else {
		// What is about each entry of an object is about each item of a list as well.
		return !path.is_empty();
	};
	match object.get(key.as_str()) {
		Some(Value::Object(object)) => has_list_in(object, rest),
		Some(value) => !rest.is_empty() && is_list(value),
		None => false,
	}
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// Where `record` breaks the types of its table. One that is not there breaks none.
fn misfits(rules: &[Rule], record: &Value) -> Vec<Idiom> {
	let mut misfits = Vec::new();
	if record.is_none() {
		return misfits;
	}
	// What is in an object that need not be there need not be there either. The definition of the
	// object comes before those of what is in it.
	let mut absent: HashSet<Vec<Part>> = HashSet::new();
	for rule in rules {
		let Some(kind) = &rule.kind else {
			continue;
		};
		for (path, value) in record.walk(&rule.path) {
			if (1..path.len()).any(|end| absent.contains(&path[..end])) {
				continue;
			}
			if value.is_none() && kind.can_be_none() {
				absent.insert(path.0);
			} else if !value.can_coerce_to_kind(kind) {
				misfits.push(path);
			}
		}
	}
	misfits
}

#[cfg(test)]
mod tests {
	use std::time::{Duration, Instant};

	use super::*;

	/// The rule for a column with a `path` as in its definition: `rooms.*.beds`.
	fn rule(path: &str, kind: Kind) -> Rule {
		let part = |part: &str| {
			if part == "*" {
				Part::All
			} else {
				Part::Field(part.into())
			}
		};
		Rule {
			path: path.split('.').map(part).collect(),
			kind: Some(kind),
			create: May::Always,
			update: May::Never,
			is_readonly: false,
			is_hidden: false,
		}
	}

	fn maybe(kind: Kind) -> Kind {
		Kind::Either(vec![Kind::None, kind])
	}

	/// There is room for hundreds of thousands of empty objects in one request. What is missing in
	/// one of them must not be compared with what is missing in all the others.
	#[test]
	fn the_types_in_a_long_list_are_checked_in_time() {
		let rules = [
			rule("rooms", Kind::Array(Box::new(Kind::Object), None)),
			rule("rooms.*.bath", maybe(Kind::Object)),
			rule("rooms.*.bath.size", Kind::Int),
			rule("rooms.*.beds", maybe(Kind::Int)),
			rule("rooms.*.name", maybe(Kind::String)),
		];
		let mut record = SurObject::default();
		record.insert("rooms", Value::from(vec![Value::Object(SurObject::default()); 10_000]));
		let start = Instant::now();
		assert_eq!(misfits(&rules, &Value::Object(record)), []);
		let took = start.elapsed();
		assert!(took < Duration::from_secs(3), "{took:?}");
	}
}
