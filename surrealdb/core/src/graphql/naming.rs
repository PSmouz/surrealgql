//! Naming-convention helpers for auto-generated GraphQL schema names.
//!
//! SurrealDB exposes a single, opinionated GraphQL schema style modelled on
//! [Apollo's schema-naming conventions][apollo] and on what Relay expects:
//!
//! - Types, inputs and enums are PascalCase (`Customer`, `CustomerFilterInput`), enum values
//!   SCREAMING_SNAKE_CASE (`FIRST_NAME`).
//! - Query, mutation and generated field identifiers are camelCase (`customerOrders`,
//!   `customerOrdersConnection`).
//! - Single-record fetch is the singular table name; the list query is the pluralised form (`store`
//!   / `stores`). Bulk mutations follow the same pattern (`createStore` / `createStores`).
//! - A column keeps the name it has in SurrealQL. It is changed only as far as the GraphQL grammar
//!   asks for (`my-field` becomes `my_field`).
//!
//! Per-definition aliases declared via `GRAPHQL_ALIAS` (see GitHub issue
//! #4537) always take precedence over the convention.
//!
//! Every name the generator invents is made here, so that the schema builder and the resolvers
//! that translate a name back cannot disagree. Two definitions that end up with one name are the
//! business of [`super::registry`].
//!
//! [apollo]: https://www.apollographql.com/docs/technotes/TN0002-schema-naming-conventions/

use std::fmt::Display;

use surrealdb_runtime::util::string::slug::slug;

use super::tables::is_valid_graphql_identifier_pub as is_valid_graphql_identifier;
use crate::catalog::{FieldDefinition, TableDefinition};
use crate::expr::Idiom;
use crate::expr::part::Part;

// ---------------------------------------------------------------------------
// Case and number
// ---------------------------------------------------------------------------

/// Spell every character of `text` in ASCII, so that an accented letter stays a letter (`é` is
/// `e`, `ß` is `ss`). A character with no ASCII spelling becomes `_`.
fn transliterate(text: &str) -> String {
	if text.is_ascii() {
		return text.to_owned();
	}
	let mut out = String::with_capacity(text.len());
	for c in text.chars() {
		if c.is_ascii() {
			out.push(c);
			continue;
		}
		let mut ascii = slug(c.to_string()).replace('-', "_");
		if ascii.is_empty() {
			out.push('_');
			continue;
		}
		if c.is_uppercase() {
			ascii[..1].make_ascii_uppercase();
		}
		out.push_str(&ascii);
	}
	out
}

/// Convert text to `camelCase`, starting a new word at everything that is neither a letter nor a
/// digit. Already-camelCase input is left alone.
///
/// The result is empty when `s` holds no letter and no digit, and starts with a digit when `s`
/// does.
pub(crate) fn to_camel_case(s: &str) -> String {
	let s = transliterate(s);
	let mut out = String::with_capacity(s.len());
	let mut upper_next = false;
	let mut first = true;
	for ch in s.chars() {
		if !ch.is_ascii_alphanumeric() {
			upper_next = !first;
			continue;
		}
		if first {
			out.push(ch.to_ascii_lowercase());
			first = false;
		} else if upper_next {
			out.push(ch.to_ascii_uppercase());
			upper_next = false;
		} else {
			out.push(ch);
		}
	}
	out
}

/// Convert any text to `PascalCase`.
pub(crate) fn to_pascal_case(s: &str) -> String {
	let camel = to_camel_case(s);
	let mut chars = camel.chars();
	match chars.next() {
		Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str(),
		None => String::new(),
	}
}

/// Convert text to `SCREAMING_SNAKE_CASE`, splitting at everything that is neither a letter nor a
/// digit and at camelCase boundaries. What would not start with a letter gets a leading `VALUE`.
fn to_screaming_snake_case(name: &str) -> String {
	let name = transliterate(name);
	let mut out = String::with_capacity(name.len() + 4);
	let chars = name.chars().collect::<Vec<_>>();

	for (idx, c) in chars.iter().copied().enumerate() {
		if !c.is_ascii_alphanumeric() {
			if !out.is_empty() && !out.ends_with('_') {
				out.push('_');
			}
			continue;
		}
		let prev = idx.checked_sub(1).and_then(|i| chars.get(i)).copied();
		let next = chars.get(idx + 1).copied();
		let starts_word = c.is_ascii_uppercase()
			&& prev.is_some_and(|prev| {
				prev.is_ascii_lowercase()
					|| prev.is_ascii_digit()
					|| (prev.is_ascii_uppercase() && next.is_some_and(|n| n.is_ascii_lowercase()))
			});
		if starts_word && !out.is_empty() && !out.ends_with('_') {
			out.push('_');
		}
		out.push(c.to_ascii_uppercase());
	}
	while out.ends_with('_') {
		out.pop();
	}
	if out.is_empty() {
		"VALUE".to_owned()
	} else if out.starts_with(|c: char| c.is_ascii_digit()) {
		format!("VALUE_{out}")
	} else {
		out
	}
}

/// Singular and plural of the words no suffix rule reaches, longest first so that `child` is tried
/// before a shorter word that ends it could match.
///
/// `f` and `fe` do not become `ves` by a rule: `chief`, `roof`, `belief` and `staff` all take a
/// plain `s`. The words ending in `us` and `is` are here because the plural of `menu` and `ski`
/// end that way as well. The words ending in `o` are the few that take `es`; `photo`, `logo` and
/// `memo` do not.
const IRREGULAR_PLURALS: &[(&str, &str)] = &[
	("analysis", "analyses"),
	("embargo", "embargoes"),
	("torpedo", "torpedoes"),
	("person", "people"),
	("status", "statuses"),
	("campus", "campuses"),
	("census", "censuses"),
	("crisis", "crises"),
	("potato", "potatoes"),
	("tomato", "tomatoes"),
	("child", "children"),
	("bonus", "bonuses"),
	("virus", "viruses"),
	("woman", "women"),
	("tooth", "teeth"),
	("mouse", "mice"),
	("goose", "geese"),
	("knife", "knives"),
	("thief", "thieves"),
	("shelf", "shelves"),
	("basis", "bases"),
	("foot", "feet"),
	("life", "lives"),
	("wife", "wives"),
	("leaf", "leaves"),
	("loaf", "loaves"),
	("wolf", "wolves"),
	("half", "halves"),
	("hero", "heroes"),
	("echo", "echoes"),
	("veto", "vetoes"),
	("calf", "calves"),
	("self", "selves"),
	("man", "men"),
	("bus", "buses"),
];

/// Swap the word that ends `s` when `pairs` holds it, keeping its case. The word has to be all of
/// `s` or start at `_` or at a capital, so `staffPerson` is a person and `caiman` is no man.
fn swap_last_word<'a>(
	s: &str,
	pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<String> {
	for (from, to) in pairs {
		let Some(split) = s.len().checked_sub(from.len()) else {
			continue;
		};
		if !s.is_char_boundary(split) || !s[split..].eq_ignore_ascii_case(from) {
			continue;
		}
		let (head, word) = s.split_at(split);
		let capital = word.starts_with(|c: char| c.is_ascii_uppercase());
		if !head.is_empty() && !head.ends_with('_') && !capital {
			continue;
		}
		let mut out = format!("{head}{to}");
		if capital {
			out[split..=split].make_ascii_uppercase();
		}
		return Some(out);
	}
	None
}

/// English pluralisation. Good enough for the common cases that show up in table names; users
/// with a plural it gets wrong are expected to set `GRAPHQL_ALIAS` on the table.
///
/// Rules, in order:
/// - empty → empty
/// - a handful of irregulars (`person` → `people`)
/// - `ss`, `ch`, `sh`, `x`, `z` → append `es`
/// - ends in `s` → unchanged
/// - consonant and `y` → `ies`, but `day` → `days`, and `occupiedBy` → `occupiedBys`, whose `y`
///   ends a particle and no noun
/// - otherwise → append `s`
pub(crate) fn pluralize(s: &str) -> String {
	if s.is_empty() {
		return String::new();
	}
	if let Some(plural) = swap_last_word(s, IRREGULAR_PLURALS.iter().copied()) {
		return plural;
	}
	let lower = s.to_ascii_lowercase();
	if ["ss", "ch", "sh", "x", "z"].iter().any(|end| lower.ends_with(end)) {
		return format!("{s}es");
	}
	if lower.ends_with('s') {
		return s.to_string();
	}
	let before_last = s.chars().rev().nth(1);
	let after_consonant = before_last
		.is_some_and(|c| c.is_ascii_alphabetic() && !"aeiou".contains(c.to_ascii_lowercase()));
	if lower.ends_with('y')
		&& after_consonant
		&& !before_last.is_some_and(|c| c.is_ascii_uppercase())
	{
		return format!("{}ies", &s[..s.len() - 1]);
	}
	format!("{s}s")
}

/// The inverse of [`pluralize`] for the forms it produces. Applied only to a name that already
/// looks plural, so a wrong guess costs an odd-looking field name and no collision.
fn singularize(s: &str) -> String {
	if let Some(singular) =
		swap_last_word(s, IRREGULAR_PLURALS.iter().map(|&(one, many)| (many, one)))
	{
		return singular;
	}
	let lower = s.to_ascii_lowercase();
	if lower.len() > 3 && lower.ends_with("ies") {
		return format!("{}y", &s[..s.len() - 3]);
	}
	for suffix in ["sses", "ches", "shes", "xes", "zes"] {
		if lower.len() > suffix.len() && lower.ends_with(suffix) {
			return s[..s.len() - 2].to_string();
		}
	}
	match s.strip_suffix('s') {
		Some(stripped) if !stripped.is_empty() => stripped.to_owned(),
		_ => s.to_owned(),
	}
}

// ---------------------------------------------------------------------------
// The names of tables, columns and functions
// ---------------------------------------------------------------------------

/// Whether the GraphQL specification reserves `name` for introspection. A schema that defines such
/// a name does not build.
pub(crate) fn is_reserved_graphql_name(name: &str) -> bool {
	name.starts_with("__")
}

/// The alias a definition is exposed under, when it has one GraphQL can use.
///
/// `GRAPHQL_ALIAS` is validated when it is defined, but a definition stored before that validation
/// existed may still hold anything, and the validation accepts the `__` prefix.
fn usable_alias(alias: Option<&str>) -> Option<&str> {
	alias.filter(|alias| is_valid_graphql_identifier(alias) && !is_reserved_graphql_name(alias))
}

/// Whether `tb` is exposed under a name of its user's choosing.
pub(crate) fn has_alias(tb: &TableDefinition) -> bool {
	usable_alias(tb.graphql_alias.as_deref()).is_some()
}

/// `name` with a leading `_` when it would start with a digit, which a GraphQL `Name` must not.
fn not_a_digit_first(name: String) -> String {
	if name.starts_with(|c: char| c.is_ascii_digit()) {
		format!("_{name}")
	} else {
		name
	}
}

/// Effective base name for a table — the `GRAPHQL_ALIAS` when it is usable, otherwise the raw
/// table name. The functions below shape it.
fn table_base_name(tb: &TableDefinition) -> &str {
	usable_alias(tb.graphql_alias.as_deref()).unwrap_or(tb.name.as_str())
}

/// The object type of a table (e.g. `HasImage` for `has_image`). Also the base of every type name
/// derived from the table, and of its mutation fields (`createHasImage`).
///
/// Empty when the name holds nothing a GraphQL name could be made of.
pub(crate) fn table_type_name(tb: &TableDefinition) -> String {
	not_a_digit_first(to_pascal_case(table_base_name(tb)))
}

/// Plural query field name — the table list query (e.g. `stores`).
///
/// An alias is taken for the singular form and pluralised here, so that a single alias still
/// produces a distinct pair for the single record and the list.
pub(crate) fn list_field_name(tb: &TableDefinition) -> String {
	not_a_digit_first(pluralize(&to_camel_case(table_base_name(tb))))
}

/// Singular fetch-by-id field name (e.g. `store`).
///
/// A table whose name is already plural (`likes`, `follows`) gives that name to its list, so the
/// single record is singularised.
pub(crate) fn get_field_name(tb: &TableDefinition) -> String {
	let camel = to_camel_case(table_base_name(tb));
	not_a_digit_first(if pluralize(&camel) == camel {
		singularize(&camel)
	} else {
		camel
	})
}

/// Subscription field of a table (`home`, `hasImage`): its name as it is, singular or plural.
pub(crate) fn subscription_field_name(tb: &TableDefinition) -> String {
	not_a_digit_first(to_camel_case(table_base_name(tb)))
}

/// Subscription field that tells what has happened to the records of a table (`homeChanged`).
pub(crate) fn change_field_name(subscription_field: &str) -> String {
	format!("{subscription_field}Changed")
}

/// Type of what the subscription field [`change_field_name`] sends.
pub(crate) fn change_type_name(type_name: &str) -> String {
	format!("{type_name}Change")
}

/// Suffix appended to a verb (`create`, `update`, `upsert`, `delete`) to form
/// the bulk mutation field name.
///
/// For tables whose Pascal-cased name pluralises cleanly this is just the
/// plural form (`Stores`), so the bulk mutation reads `createStores`. For
/// already-plural names like `likes` the suffix falls back to `ManyLikes`
/// (`createManyLikes`) to keep single and bulk mutation names distinct.
pub(crate) fn mutation_cap_plural_name(tb: &TableDefinition) -> String {
	let cap = table_type_name(tb);
	let plural = pluralize(&cap);
	if plural == cap {
		format!("Many{cap}")
	} else {
		plural
	}
}

/// Make a SurrealQL field name satisfy the GraphQL [Name grammar][spec].
///
/// SurrealQL identifiers are the broader of the two: backtick quoting admits `my-field`, `1st`,
/// `has space`, and `émile`. The repair is the smallest one that lands inside the grammar, so a
/// name keeps its shape (`my-field` → `my_field`) rather than being re-cased.
///
/// The `__` prefix is legal and reserved, so it is kept; see [`is_reserved_graphql_name`].
///
/// [spec]: https://spec.graphql.org/October2021/#sec-Names
pub(crate) fn graphql_safe_field_name(name: &str) -> String {
	if is_valid_graphql_identifier(name) {
		return name.to_owned();
	}
	let mut out: String = transliterate(name)
		.chars()
		.map(|c| {
			if c.is_ascii_alphanumeric() {
				c
			} else {
				'_'
			}
		})
		.collect();
	if out.is_empty() || out.starts_with(|c: char| c.is_ascii_digit()) {
		out.insert(0, '_');
	}
	out
}

/// Field name exposed on the generated GraphQL Object / input type.
///
/// The SurrealQL field name is used as it is: a column is the user's own name for their data, and
/// renaming it would make the GraphQL surface disagree with every other way of querying the
/// database. `GRAPHQL_ALIAS` (#4537) chooses a different one.
///
/// A sub-field declared as `parent.child` or `parent.*.child` is a field of its parent's type, so
/// it goes by its last segment.
///
/// The name is GraphQL-facing only. Callers keep the storage key separately
/// (`idiom_to_graphql_name`).
pub(crate) fn field_graphql_name(fd: &FieldDefinition) -> String {
	if let Some(alias) = usable_alias(fd.graphql_alias.as_deref()) {
		return alias.to_owned();
	}
	graphql_safe_field_name(match fd.name.0.last() {
		Some(Part::Field(name)) => name.as_str(),
		_ => return idiom_to_default_name(&fd.name),
	})
}

/// Whether `fd` is exposed under a name of its user's choosing.
pub(crate) fn field_has_alias(fd: &FieldDefinition) -> bool {
	usable_alias(fd.graphql_alias.as_deref()).is_some()
}

/// The query field of a user-defined function: its alias, or `fnRateHome` for `fn::rate::home`.
pub(crate) fn function_field_name(name: &str, alias: Option<&str>) -> String {
	match usable_alias(alias) {
		Some(alias) => alias.to_owned(),
		None => to_camel_case(&format!("fn_{name}")),
	}
}

/// Compose a description string for a GraphQL field by joining an optional
/// SurrealQL `COMMENT` and an optional `GRAPHQL_DEPRECATED "reason"` into a
/// single human-readable blob.
///
/// async-graphql 7.2.1's dynamic builder does not expose a public setter for
/// the `@deprecated` directive on `Field` / `InputValue` (the inner field is
/// `pub(crate)`). Until that's fixed upstream we surface the deprecation in
/// the description so it still appears under `__schema { fields { description } }`.
pub(crate) fn description_with_deprecation(
	comment: Option<&str>,
	deprecation: Option<&str>,
) -> Option<String> {
	match (comment, deprecation) {
		(Some(c), Some(r)) => Some(format!("[Deprecated: {r}]\n\n{c}")),
		(None, Some(r)) => Some(format!("[Deprecated: {r}]")),
		(Some(c), None) => Some(c.to_owned()),
		(None, None) => None,
	}
}

// ---------------------------------------------------------------------------
// The names the generator invents
// ---------------------------------------------------------------------------

/// The object type of a nested object field (e.g. `HomePricePerNight`). `owner` is the type the
/// field belongs to: a table's, an edge's, or that of another nested object.
pub(crate) fn nested_object_type_name(owner: &str, field: &str) -> String {
	format!("{owner}{}", to_pascal_case(field))
}

/// Filter input of a type: of a table's object type (`HomeFilterInput`), or shared by every field
/// of a scalar or enum type (`StringFilterInput`).
pub(crate) fn filter_input_name(type_name: impl Display) -> String {
	format!("{}FilterInput", to_pascal_case(&type_name.to_string()))
}

/// Filter input for a relation traversal, named after the type it starts from and its field.
pub(crate) fn relation_filter_input_name(owner: &str, field: &str) -> String {
	format!("{owner}{}FilterInput", to_pascal_case(field))
}

/// Order input accepted by the list and connection fields of a table.
pub(crate) fn order_input_name(type_name: &str) -> String {
	format!("{type_name}OrderInput")
}

/// Enum of the fields a query may be ordered by.
pub(crate) fn orderable_enum_name(type_name: &str) -> String {
	format!("{type_name}OrderField")
}

/// Row type returned by a table's aggregate query.
pub(crate) fn aggregate_object_type_name(type_name: &str) -> String {
	format!("{type_name}Aggregate")
}

/// Enum of the fields an aggregate query may group by.
pub(crate) fn aggregate_groupable_enum_name(type_name: &str) -> String {
	format!("{type_name}GroupByField")
}

/// Aggregate query field, named after the list field it aggregates.
pub(crate) fn aggregate_field_name(list_field: &str) -> String {
	format!("{list_field}Aggregate")
}

/// GraphQL field for one statistic of a numeric column on an aggregate row: `room_number` gives
/// `roomNumberMin`. The generator invents this field, so it follows the convention and not the
/// column's casing.
pub(crate) fn aggregate_stat_field_name(column: &str, suffix: &str) -> String {
	not_a_digit_first(format!("{}{}", to_camel_case(column), to_pascal_case(suffix)))
}

/// Enum value naming a field in an `order` or `groupBy` argument.
pub(crate) fn field_enum_value(field: &str) -> String {
	to_screaming_snake_case(field)
}

/// Union type of several object types.
pub(crate) fn union_type_name<'a>(members: impl IntoIterator<Item = &'a str>) -> String {
	members.into_iter().map(to_pascal_case).collect::<Vec<_>>().join("Or")
}

/// Connection type over the records of a table or over the elements of a nested collection.
pub(crate) fn connection_type_name(type_name: &str) -> String {
	format!("{type_name}Connection")
}

/// Edge type paired with [`connection_type_name`].
pub(crate) fn edge_type_name(type_name: &str) -> String {
	format!("{type_name}Edge")
}

/// Base of the connection and edge types of a relation traversal or an array of records: the type
/// it hangs off and the field.
///
/// Owner and field together are unique, which keeps the two directions of one relation apart, and
/// two relations from the same table to the same target.
pub(crate) fn owned_connection_base(owner: &str, field: &str) -> String {
	format!("{owner}{}", to_pascal_case(field))
}

/// Connection field placed beside a list field, at the root or on an object. Generated, so
/// camelCase: an array column `floor_plans` gets `floorPlansConnection` beside it.
pub(crate) fn connection_field_name(list_field: &str) -> String {
	not_a_digit_first(format!("{}Connection", to_camel_case(list_field)))
}

/// Field for the relations of a type that start at the record, and those that end at it.
pub(crate) fn relation_field_name(relation_type: &str, incoming: bool) -> String {
	let field = to_camel_case(relation_type);
	not_a_digit_first(if incoming {
		format!("{field}In")
	} else {
		field
	})
}

/// Input type of the `create`, `update` or `upsert` mutation of a table.
pub(crate) fn mutation_input_name(verb: &str, type_name: &str) -> String {
	format!("{}{type_name}Input", to_pascal_case(verb))
}

/// Scope that names the enum of a field's string-literal union. The schema builder registers the
/// enum under it, and the resolvers use the same one.
pub(crate) fn field_enum_scope(owner: &str, field: &str) -> String {
	format!("{owner}_{field}")
}

/// Enum type generated for a string-literal union: named after its scope, and after its values
/// when it has none.
pub(crate) fn literal_enum_type_name(scope: Option<&str>, literals: &[&str]) -> String {
	match scope {
		Some(s) if !s.is_empty() => not_a_digit_first(to_pascal_case(s)),
		_ => {
			let joined = literals
				.iter()
				.map(|literal| to_pascal_case(&literal_enum_value(literal)))
				.collect::<Vec<_>>()
				.join("Or");
			format!("Literal{joined}")
		}
	}
}

/// The enum value of each of `literals`, in the same order.
///
/// Two texts that differ only in case or punctuation come out as one name (`a-b` and `A b`), so
/// the later one is numbered: `A_B`, `A_B_2`.
pub(crate) fn literal_enum_values(literals: &[&str]) -> Vec<String> {
	let mut out: Vec<String> = Vec::with_capacity(literals.len());
	for literal in literals {
		let base = literal_enum_value(literal);
		let mut value = base.clone();
		let mut n = 2;
		while out.contains(&value) {
			value = format!("{base}_{n}");
			n += 1;
		}
		out.push(value);
	}
	out
}

/// `raw` in capitals with one `_` for every run of other characters, and a leading `V` when it
/// would not start with a letter.
fn literal_enum_value(raw: &str) -> String {
	let mut out = String::with_capacity(raw.len() + 1);
	for c in transliterate(raw).chars() {
		if c.is_ascii_alphanumeric() {
			out.push(c.to_ascii_uppercase());
		} else if !out.is_empty() && !out.ends_with('_') {
			out.push('_');
		}
	}
	while out.ends_with('_') {
		out.pop();
	}
	if !out.starts_with(|c: char| c.is_ascii_alphabetic()) {
		out.insert(0, 'V');
	}
	out
}

// ---------------------------------------------------------------------------
// Internal helpers (kept here so the `graphql::naming` module is self-contained).
// ---------------------------------------------------------------------------

/// A GraphQL name for an idiom that does not end in a field: its text with every character a
/// GraphQL name cannot hold replaced.
fn idiom_to_default_name(idiom: &Idiom) -> String {
	graphql_safe_field_name(&surrealdb_types::ToSql::to_sql(idiom))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::{DatabaseId, FromStored, NamespaceId, StoredTableDefinition, TableId};

	fn table(name: &str, alias: Option<&str>) -> TableDefinition {
		let mut tb =
			StoredTableDefinition::new(NamespaceId(1), DatabaseId(1), TableId(1), name.into());
		tb.graphql_alias = alias.map(str::to_owned);
		TableDefinition::from_stored(&tb).unwrap()
	}

	fn field(path: &[&str], alias: Option<&str>) -> FieldDefinition {
		FieldDefinition {
			name: Idiom(path.iter().map(|part| Part::Field((*part).into())).collect()),
			graphql_alias: alias.map(str::to_owned),
			..Default::default()
		}
	}

	#[test]
	fn camel_case_basics() {
		assert_eq!(to_camel_case("first_name"), "firstName");
		assert_eq!(to_camel_case("firstName"), "firstName");
		assert_eq!(to_camel_case("a_b_c"), "aBC");
		assert_eq!(to_camel_case("user-profile"), "userProfile");
		assert_eq!(to_camel_case("has space"), "hasSpace");
		assert_eq!(to_camel_case("a.b"), "aB");
		assert_eq!(to_camel_case("élan_vital"), "elanVital");
		assert_eq!(to_camel_case(""), "");
		assert_eq!(to_camel_case("_-_"), "");
	}

	#[test]
	fn pascal_case_basics() {
		assert_eq!(to_pascal_case("first_name"), "FirstName");
		assert_eq!(to_pascal_case("store"), "Store");
		assert_eq!(to_pascal_case("customer_order"), "CustomerOrder");
		assert_eq!(to_pascal_case("HomeHasImage"), "HomeHasImage");
		assert_eq!(to_pascal_case("Élan"), "Elan");
	}

	#[test]
	fn screaming_snake_case_splits_words() {
		assert_eq!(field_enum_value("room_number"), "ROOM_NUMBER");
		assert_eq!(field_enum_value("roomNumber"), "ROOM_NUMBER");
		assert_eq!(field_enum_value("HTTPServer"), "HTTP_SERVER");
		assert_eq!(field_enum_value("line2Text"), "LINE2_TEXT");
		assert_eq!(field_enum_value("_private"), "PRIVATE");
		assert_eq!(field_enum_value("_1st"), "VALUE_1ST");
		assert_eq!(field_enum_value("_"), "VALUE");
	}

	#[test]
	fn pluralization_rules() {
		for (one, many) in [
			("store", "stores"),
			("box", "boxes"),
			("watch", "watches"),
			("dish", "dishes"),
			("city", "cities"),
			("day", "days"),
			("Person", "People"),
			("staffPerson", "staffPeople"),
			("caiman", "caimans"),
			("orders", "orders"),
			("address", "addresses"),
			("homeAddress", "homeAddresses"),
			("status", "statuses"),
			("menu", "menus"),
			("occupiedBy", "occupiedBys"),
			("shelf", "shelves"),
			("chief", "chiefs"),
			("hero", "heroes"),
			("superHero", "superHeroes"),
			("photo", "photos"),
			("homePhoto", "homePhotos"),
			("logo", "logos"),
			("studio", "studios"),
			("child", "children"),
			("", ""),
		] {
			assert_eq!(pluralize(one), many, "plural of `{one}`");
		}
	}

	#[test]
	fn singularization_inverts_pluralization() {
		for plural in [
			"stores",
			"boxes",
			"watches",
			"dishes",
			"cities",
			"premises",
			"storageUnits",
			"shelves",
			"heroes",
			"photos",
			"shoes",
			"people",
			"children",
			"occupiedBys",
			"addresses",
			"statuses",
			"Buses",
		] {
			let singular = singularize(plural);
			assert_ne!(singular, plural, "{plural} has a singular");
			assert_eq!(pluralize(&singular), plural, "round trip for {plural}");
		}
		assert_eq!(singularize("s"), "s");
		assert_eq!(singularize(""), "");
	}

	#[test]
	fn table_names_follow_the_convention_and_the_alias() {
		let names = |tb: &TableDefinition| {
			(
				table_type_name(tb),
				list_field_name(tb),
				get_field_name(tb),
				mutation_cap_plural_name(tb),
			)
		};
		let expect = |a: &str, b: &str, c: &str, d: &str| {
			(a.to_owned(), b.to_owned(), c.to_owned(), d.to_owned())
		};
		assert_eq!(
			names(&table("has_image", None)),
			expect("HasImage", "hasImages", "hasImage", "HasImages")
		);
		assert_eq!(names(&table("likes", None)), expect("Likes", "likes", "like", "ManyLikes"));
		assert_eq!(
			names(&table("tbl_x", Some("shop_item"))),
			expect("ShopItem", "shopItems", "shopItem", "ShopItems")
		);
		assert_eq!(
			names(&table("2nd-hand", None)),
			expect("_2ndHand", "_2ndHands", "_2ndHand", "_2ndHands")
		);
		// An alias GraphQL cannot use is not used.
		for alias in ["My Table", "1st", "", "__widget"] {
			assert_eq!(table_type_name(&table("widget", Some(alias))), "Widget", "{alias}");
			assert!(!has_alias(&table("widget", Some(alias))));
		}
		assert_eq!(table_type_name(&table("_", None)), "");
	}

	#[test]
	fn illegal_column_names_are_repaired_minimally() {
		for legal in ["given_name", "givenName", "_private", "a1", "in", "_", "trailing_", "__meta"]
		{
			assert_eq!(graphql_safe_field_name(legal), legal);
		}
		assert_eq!(graphql_safe_field_name("my-field"), "my_field");
		assert_eq!(graphql_safe_field_name("has space"), "has_space");
		assert_eq!(graphql_safe_field_name("émile"), "emile");
		assert_eq!(graphql_safe_field_name("Émile"), "Emile");
		assert_eq!(graphql_safe_field_name("straße"), "strasse");
		assert_eq!(graphql_safe_field_name("1st"), "_1st");
	}

	#[test]
	fn every_repaired_name_is_a_legal_graphql_name() {
		for raw in [
			"",
			"_",
			"__",
			"1",
			"1st",
			"-",
			"--",
			"my-field",
			"has space",
			"__1",
			"é",
			"a.b",
			"9__x",
			"  ",
			"日本",
			"🙂",
			"\u{0}",
			"\u{e000}",
		] {
			let repaired = graphql_safe_field_name(raw);
			assert!(
				is_valid_graphql_identifier(&repaired),
				"`{raw}` repaired to `{repaired}`, which GraphQL rejects"
			);
			let value = field_enum_value(raw);
			assert!(is_valid_graphql_identifier(&value), "`{raw}` as an enum value is `{value}`");
		}
	}

	#[test]
	fn a_field_goes_by_its_alias_or_its_last_segment() {
		assert_eq!(field_graphql_name(&field(&["in_euro"], None)), "in_euro");
		assert_eq!(field_graphql_name(&field(&["price", "in_euro"], None)), "in_euro");
		assert_eq!(field_graphql_name(&field(&["price", "in_euro"], Some("inEuro"))), "inEuro");
		for alias in ["in euro", "1st", "", "__euro"] {
			assert_eq!(field_graphql_name(&field(&["in_euro"], Some(alias))), "in_euro");
		}
	}

	#[test]
	fn functions_are_camel_case_unless_aliased() {
		assert_eq!(function_field_name("rate", None), "fnRate");
		assert_eq!(function_field_name("admin::purge_all", None), "fnAdminPurgeAll");
		assert_eq!(function_field_name("rate", Some("rate_home")), "rate_home");
		assert_eq!(function_field_name("rate", Some("__rate")), "fnRate");
	}

	#[test]
	fn enum_values_of_one_union_stay_distinct() {
		assert_eq!(
			literal_enum_values(&["in stock", "sold-out", "SOLD OUT", "sold_out", "1st", "", "ß"]),
			["IN_STOCK", "SOLD_OUT", "SOLD_OUT_2", "SOLD_OUT_3", "V1ST", "V", "SS"]
		);
		assert_eq!(literal_enum_type_name(Some("Home_category"), &["a"]), "HomeCategory");
		assert_eq!(literal_enum_type_name(None, &["ok", "sad"]), "LiteralOKOrSAD");
	}
}
