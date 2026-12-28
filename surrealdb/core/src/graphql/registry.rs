//! Who gets which name in the generated schema.
//!
//! Every type and field of the API is named after something in the database, so two definitions can
//! ask for one name: `room_number` beside `roomNumber`, or a table `home_price` beside a nested
//! object `price` of `home`. GraphQL has no room for both, and `async_graphql` either panics,
//! drops one silently or rejects the whole schema.
//!
//! [`Registry`] therefore hands out each name once. Whoever asks second is left out of the API, the
//! rest of the schema builds, and [`Registry::report`] says what is missing and why. A definition
//! GraphQL cannot express is left out and reported the same way.
//!
//! The order of asking is the order of precedence: what the API itself defines, then tables, then
//! what tables hold. Within one kind, a definition with a `GRAPHQL_ALIAS` goes first, since its
//! name was chosen.
//!
//! [`Tables`] is what remains of this at run time: the tables the schema exposes and the columns
//! it shows of each, which is all a resolver may translate a name to.

use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{ResolverContext, Type, TypeRef};

use super::closed::ClosedColumn;
use super::columns::Column;
use super::error::{GraphqlError, internal_error, resolver_error, schema_error};
use super::naming;
use super::tables::RelationFieldInfo;
use crate::expr::Kind;
use crate::val::TableName;

/// The owner of the names the API defines for every database.
const BUILT_IN: &str = "the API itself";

/// Collects the types of a schema and keeps every name unique.
pub(crate) struct Registry {
	/// The types to register by their names, in order.
	types: IndexMap<String, Type>,
	/// Who owns each type name.
	type_names: IndexMap<String, String>,
	/// Who owns each field name, by the type the field is on.
	field_names: IndexMap<(String, String), String>,
	/// The name of the object type of each table.
	table_types: HashMap<TableName, String>,
	/// What is not in the schema, and why.
	left_out: Vec<String>,
}

/// A point to return to with [`Registry::attempt`].
struct Mark {
	types: usize,
	type_names: usize,
	field_names: usize,
	left_out: usize,
}

impl Registry {
	/// An empty registry in which GraphQL's own scalars and the three root types have their names.
	pub(crate) fn new() -> Self {
		let mut registry = Self {
			types: IndexMap::new(),
			type_names: IndexMap::new(),
			field_names: IndexMap::new(),
			table_types: HashMap::new(),
			left_out: Vec::new(),
		};
		for name in [
			TypeRef::STRING,
			TypeRef::INT,
			TypeRef::FLOAT,
			TypeRef::BOOLEAN,
			TypeRef::ID,
			"Query",
			"Mutation",
			"Subscription",
		] {
			registry.type_names.insert(name.to_owned(), BUILT_IN.to_owned());
		}
		registry
	}

	/// Add a type to the schema.
	///
	/// A type whose name nobody claimed is one the API itself defines. Of two types with one name
	/// the first stays: the callers claim a name before they build a type for it, so the second is
	/// the same type again.
	pub(crate) fn push(&mut self, ty: impl Into<Type>) {
		let ty = ty.into();
		let name = type_name(&ty).to_owned();
		if !self.type_names.contains_key(&name) {
			self.type_names.insert(name.clone(), BUILT_IN.to_owned());
		}
		self.types.entry(name).or_insert(ty);
	}

	/// Whether a type called `name` has been added.
	pub(crate) fn contains(&self, name: &str) -> bool {
		self.types.contains_key(name)
	}

	/// The types of the schema.
	pub(crate) fn into_types(self) -> impl Iterator<Item = Type> {
		self.types.into_values()
	}

	/// Claim the type name `name` for `owner`.
	///
	/// Returns whether the name is new: `false` means `owner` has claimed it before. It is an error
	/// when somebody else has it, or when GraphQL allows no such name.
	pub(crate) fn claim_type(
		&mut self,
		name: &str,
		owner: impl Into<String>,
	) -> Result<bool, GraphqlError> {
		check_name(name)?;
		let owner = owner.into();
		match self.type_names.get(name) {
			None => {
				self.type_names.insert(name.to_owned(), owner);
				Ok(true)
			}
			Some(known) if *known == owner => Ok(false),
			Some(known) => Err(taken(name, known)),
		}
	}

	/// Claim the field name `name` on the type `parent` for `owner`. It is an error when the type
	/// has such a field already, or when GraphQL allows no such name.
	pub(crate) fn claim_field(
		&mut self,
		parent: &str,
		name: &str,
		owner: impl Into<String>,
	) -> Result<(), GraphqlError> {
		check_name(name)?;
		let key = (parent.to_owned(), name.to_owned());
		if let Some(known) = self.field_names.get(&key) {
			return Err(taken(name, known));
		}
		self.field_names.insert(key, owner.into());
		Ok(())
	}

	/// Record that the records of `table` have the object type `name`.
	pub(crate) fn set_table_type(&mut self, table: TableName, name: String) {
		self.table_types.insert(table, name);
	}

	/// The name of the object type of a table. `None` for a table the schema does not show.
	pub(crate) fn table_type(&self, table: &TableName) -> Option<&str> {
		self.table_types.get(table).map(String::as_str)
	}

	/// Run `build`, and when it fails, take back every type and name it added.
	pub(crate) fn attempt<T>(
		&mut self,
		build: impl FnOnce(&mut Self) -> Result<T, GraphqlError>,
	) -> Result<T, GraphqlError> {
		let mark = Mark {
			types: self.types.len(),
			type_names: self.type_names.len(),
			field_names: self.field_names.len(),
			left_out: self.left_out.len(),
		};
		let built = build(self);
		if built.is_err() {
			self.types.truncate(mark.types);
			self.type_names.truncate(mark.type_names);
			self.field_names.truncate(mark.field_names);
			self.left_out.truncate(mark.left_out);
		}
		built
	}

	/// Like [`Self::attempt`], for a part the schema can do without: when `build` fails, `what` is
	/// reported as left out and the answer is `None`.
	pub(crate) fn attempt_or_leave_out<T>(
		&mut self,
		what: &str,
		build: impl FnOnce(&mut Self) -> Result<T, GraphqlError>,
	) -> Option<T> {
		match self.attempt(build) {
			Ok(built) => Some(built),
			Err(error) => {
				self.leave_out(what, &error);
				None
			}
		}
	}

	/// Report that `what` is not part of the schema because of `why`.
	pub(crate) fn leave_out(&mut self, what: &str, why: &GraphqlError) {
		let why = if let GraphqlError::SchemaError(message) = why {
			message.clone()
		} else {
			why.to_string()
		};
		let entry = format!("{what} is left out: {why}");
		if !self.left_out.contains(&entry) {
			self.left_out.push(entry);
		}
	}

	/// What the schema is missing, as text for the people who use it. `None` when it is complete.
	pub(crate) fn report(&self) -> Option<String> {
		if self.left_out.is_empty() {
			return None;
		}
		let mut out = String::from(
			"Some of the database is not part of this API. A `GRAPHQL_ALIAS` gives a definition \
			 another name.\n",
		);
		for entry in &self.left_out {
			// Writing to a `String` cannot fail.
			let _ = write!(out, "\n- {entry}");
		}
		Some(out)
	}
}

/// The error for a name somebody else has.
fn taken(name: &str, owner: &str) -> GraphqlError {
	schema_error(format!("the name `{name}` is already used by {owner}"))
}

/// Reject the names GraphQL does not allow.
fn check_name(name: &str) -> Result<(), GraphqlError> {
	if naming::is_reserved_graphql_name(name) {
		return Err(schema_error(format!(
			"GraphQL reserves names that start with `__`, such as `{name}`"
		)));
	}
	if !super::tables::is_valid_graphql_identifier_pub(name) {
		return Err(schema_error("it has no letter or digit to make a GraphQL name of"));
	}
	Ok(())
}

/// The name of a dynamic type.
fn type_name(ty: &Type) -> &str {
	match ty {
		Type::Scalar(ty) => ty.type_name(),
		Type::Object(ty) => ty.type_name(),
		Type::InputObject(ty) => ty.type_name(),
		Type::Enum(ty) => ty.type_name(),
		Type::Interface(ty) => ty.type_name(),
		Type::Union(ty) => ty.type_name(),
		Type::Subscription(ty) => ty.type_name(),
		Type::Upload => "Upload",
	}
}

// ---------------------------------------------------------------------------
// Run time
// ---------------------------------------------------------------------------

/// One table of the API.
pub(crate) struct Table {
	pub name: TableName,
	/// The name of its object type.
	pub type_name: String,
	/// The columns the API shows.
	pub columns: Vec<Arc<Column>>,
	/// The columns only an owner or editor may write.
	pub closed: Vec<ClosedColumn>,
	/// The kind of the key of its records, when the definition of `id` names one.
	pub key_kind: Option<Kind>,
	/// The relations that start or end at its records.
	pub relations: Vec<RelationFieldInfo>,
}

/// The tables of the API, held in the data of the schema for its resolvers.
///
/// A record of any other table does not exist as far as the API goes.
#[derive(Clone, Default)]
pub(crate) struct Tables {
	tables: Arc<HashMap<TableName, Arc<Table>>>,
	/// What the filters of the tables may call.
	pub calls: Arc<Calls>,
}

impl Tables {
	pub(crate) fn new(tables: impl IntoIterator<Item = Arc<Table>>, calls: Calls) -> Self {
		let tables = tables.into_iter().map(|table| (table.name.clone(), table)).collect();
		Self {
			tables: Arc::new(tables),
			calls: Arc::new(calls),
		}
	}

	pub(crate) fn get(&self, name: &TableName) -> Option<&Arc<Table>> {
		self.tables.get(name)
	}

	pub(crate) fn contains(&self, name: &TableName) -> bool {
		self.tables.contains_key(name)
	}

	pub(crate) fn names(&self) -> impl Iterator<Item = &TableName> {
		self.tables.keys()
	}

	/// The tables the resolvers of a request work with.
	pub(crate) fn of<'a>(ctx: &ResolverContext<'a>) -> Result<&'a Self, GraphqlError> {
		ctx.data_opt::<Self>()
			.ok_or_else(|| internal_error("the schema holds no description of its tables"))
	}
}

/// The functions the filter operator `call` takes. It gets their names from the client.
#[derive(Default)]
pub(crate) enum Calls {
	/// Every function there is (`FUNCTIONS AUTO`).
	#[default]
	All,
	/// Those the config lets through: the functions of the database that have these names behind
	/// their `fn::`, and those that are built in, unless it names the functions of the API.
	Listed {
		own: HashSet<String>,
		built_in: bool,
	},
}

impl Calls {
	/// Refuse the function `name` when the API does not have it.
	///
	/// Whether the database has it is not for the caller to know, so the error does not say.
	pub(crate) fn check(&self, name: &str) -> Result<(), GraphqlError> {
		let is_there = match (self, name.strip_prefix("fn::")) {
			(Calls::All, _) => true,
			(
				Calls::Listed {
					own,
					..
				},
				Some(name),
			) => own.contains(name),
			(
				Calls::Listed {
					built_in,
					..
				},
				None,
			) => *built_in,
		};
		if is_there {
			Ok(())
		} else {
			Err(resolver_error(format!("The API has no function `{name}` for `call`")))
		}
	}
}

#[cfg(test)]
mod tests {
	use async_graphql::dynamic::{Enum, Object};

	use super::*;

	fn object(name: &str) -> Type {
		Type::Object(Object::new(name))
	}

	#[test]
	fn a_type_name_has_one_owner() {
		let mut registry = Registry::new();
		assert!(registry.claim_type("Home", "table `home`").unwrap());
		assert!(!registry.claim_type("Home", "table `home`").unwrap());
		assert_eq!(
			registry.claim_type("Home", "table `Home`").unwrap_err().to_string(),
			"Error generating schema: the name `Home` is already used by table `home`"
		);
		assert!(registry.claim_type("Query", "table `query`").is_err());
		assert!(registry.claim_type("String", "table `string`").is_err());
	}

	#[test]
	fn a_pushed_type_owns_its_name() {
		let mut registry = Registry::new();
		registry.push(object("PageInfo"));
		assert!(registry.claim_type("PageInfo", "table `page_info`").is_err());
		registry.push(Enum::new("PageInfo").item("A"));
		let types: Vec<Type> = registry.into_types().collect();
		assert_eq!(types.len(), 1);
		assert!(matches!(types[0], Type::Object(_)), "the first type stays");
	}

	#[test]
	fn names_graphql_does_not_allow_are_refused() {
		let mut registry = Registry::new();
		for name in ["", "__type", "a-b", "1st"] {
			assert!(registry.claim_type(name, "x").is_err(), "type `{name}`");
			assert!(registry.claim_field("Query", name, "x").is_err(), "field `{name}`");
		}
	}

	#[test]
	fn a_failed_attempt_leaves_nothing_behind() {
		let mut registry = Registry::new();
		registry.claim_type("Taken", "table `taken`").unwrap();
		let built = registry.attempt_or_leave_out("field `price` of table `home`", |registry| {
			registry.claim_type("HomePrice", "field `price` of table `home`")?;
			registry.claim_field("HomePrice", "euro", "field `price.euro` of table `home`")?;
			registry.push(object("HomePrice"));
			registry.claim_type("Taken", "field `price.taken` of table `home`")
		});
		assert!(built.is_none());
		assert!(!registry.contains("HomePrice"));
		assert!(registry.claim_type("HomePrice", "table `home_price`").unwrap());
		registry.claim_field("HomePrice", "euro", "field `euro` of table `home_price`").unwrap();
		let report = registry.report().unwrap();
		assert!(
			report.ends_with(
				"\n- field `price` of table `home` is left out: the name `Taken` is already used by \
				 table `taken`"
			),
			"{report}"
		);
	}

	#[test]
	fn a_complete_schema_has_no_report() {
		assert_eq!(Registry::new().report(), None);
	}
}
