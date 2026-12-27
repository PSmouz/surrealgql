//! Schema-wide naming conformance.
//!
//! Asserts that every name the generator invents follows [Apollo's schema
//! naming conventions][apollo]:
//!
//! - types (objects, interfaces, unions, enums, scalars, inputs) are `PascalCase`
//! - fields and arguments the generator *invents* are `camelCase`
//! - enum values are `SCREAMING_SNAKE_CASE`
//!
//! Fields carrying a user's own column name are exempt: a column is exposed
//! under the name it was defined with, and `GRAPHQL_ALIAS` is how a different
//! GraphQL name is chosen. The fixture below uses `snake_case` columns
//! throughout, so that exemption is exercised rather than assumed.
//!
//! It also asserts the structural rule that no generated type is empty, which
//! the GraphQL spec requires of object, interface, enum and input object types.
//!
//! This is a whole-schema check rather than a per-name unit test on purpose:
//! the naming rules only matter in aggregate, and a single generator change can
//! break a category of names that no individual test covers.
//!
//! [apollo]: https://www.apollographql.com/docs/graphos/schema-design/guides/naming-conventions

use std::sync::Arc;

use async_graphql::Request;

use super::schema::generate_schema;
use crate::catalog::{GraphQLConfig, GraphQLFunctionsConfig, GraphQLTablesConfig};
use crate::dbs::Session;
use crate::kvs::Datastore;

/// A schema wide enough to reach every naming rule: scalars of each kind, a
/// nested object, a nested collection, a literal union, record links, and
/// relations in both directions including one with several targets.
const SCHEMA: &str = r#"
	DEFINE TABLE house SCHEMAFULL;
	DEFINE FIELD street_name ON house TYPE string;
	DEFINE FIELD built_at ON house TYPE datetime;
	DEFINE FIELD heating_type ON house TYPE 'GAS' | 'ELECTRIC';
	DEFINE FIELD postal_address ON house TYPE object;
	DEFINE FIELD postal_address.postal_code ON house TYPE string;
	DEFINE FIELD postal_address.geo_point ON house TYPE object;
	DEFINE FIELD postal_address.geo_point.latitude ON house TYPE float;
	DEFINE FIELD floor_plans ON house TYPE array<object>;
	DEFINE FIELD floor_plans.*.file_name ON house TYPE string;
	DEFINE FIELD survey_meta ON house TYPE { rating_score: int, inspection: { surveyed_by: string } };

	DEFINE TABLE audit_entry SCHEMAFULL;

	DEFINE TABLE room SCHEMAFULL;
	DEFINE FIELD room_number ON room TYPE int;

	DEFINE TABLE tenant SCHEMAFULL;
	DEFINE FIELD full_name ON tenant TYPE string;
	DEFINE FIELD current_house ON tenant TYPE option<record<house>>;

	DEFINE TABLE has_room TYPE RELATION FROM house TO room SCHEMAFULL;
	DEFINE FIELD floor_number ON has_room TYPE int;

	DEFINE TABLE occupied_by TYPE RELATION FROM house TO room | tenant SCHEMAFULL;
	DEFINE FIELD start_date ON occupied_by TYPE datetime;

	-- Geometry and functions were both invisible to this check before: the
	-- fixture had no geometry column, and it built with functions disabled.
	DEFINE FIELD map_point ON house TYPE geometry<point>;
	DEFINE FUNCTION fn::rate($x: int) -> int { RETURN $x };
	DEFINE FUNCTION fn::admin::purge() -> int { RETURN 0 };
"#;

const INTROSPECTION: &str = r#"
{
  __schema {
    types {
      kind
      name
      description
      fields(includeDeprecated: true) { name args { name } }
      inputFields { name }
      enumValues(includeDeprecated: true) { name }
    }
  }
}
"#;

fn is_pascal_case(s: &str) -> bool {
	let mut chars = s.chars();
	chars.next().is_some_and(|c| c.is_ascii_uppercase()) && chars.all(|c| c.is_ascii_alphanumeric())
}

fn is_camel_case(s: &str) -> bool {
	let mut chars = s.chars();
	chars.next().is_some_and(|c| c.is_ascii_lowercase()) && chars.all(|c| c.is_ascii_alphanumeric())
}

fn is_screaming_snake_case(s: &str) -> bool {
	let mut chars = s.chars();
	chars.next().is_some_and(|c| c.is_ascii_uppercase())
		&& chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// Built-in names the spec defines and we do not get to rename.
fn is_builtin(name: &str) -> bool {
	name.starts_with("__") || matches!(name, "Int" | "Float" | "String" | "Boolean" | "ID")
}

/// Columns declared by [`SCHEMA`], which are exposed under the names they were
/// defined with.
///
/// Listed explicitly rather than derived from the schema text: adding a field to
/// the fixture without listing it here fails the test, so the exemption cannot
/// silently widen to cover a name the generator invented.
const PASSTHROUGH_FIELDS: &[&str] = &[
	"street_name",
	"built_at",
	"heating_type",
	"postal_address",
	"postal_code",
	"geo_point",
	"latitude",
	"floor_plans",
	"file_name",
	"survey_meta",
	"rating_score",
	"inspection",
	"surveyed_by",
	"room_number",
	"full_name",
	"current_house",
	"floor_number",
	"start_date",
	"map_point",
	// Relation endpoints, named by SurrealQL rather than by us.
	"in",
	"out",
];

/// Whether a field name carries a user's column name rather than being one the
/// generator invented outright.
///
/// Covers the connection beside a list, whose name begins with that of the column:
/// `floor_plans` gives `floor_plansConnection`.
fn is_passthrough_field(name: &str) -> bool {
	PASSTHROUGH_FIELDS
		.iter()
		.any(|column| name == *column || name.strip_prefix(column) == Some("Connection"))
}

async fn generated_schema_json() -> serde_json::Value {
	generated_schema_json_for(SCHEMA).await
}

async fn generated_schema_json_for(schema: &str) -> serde_json::Value {
	let ds = Arc::new(Datastore::new("memory").await.expect("datastore"));
	let session = Session::owner().with_ns("test").with_db("test");
	for definitions in ["DEFINE NAMESPACE test; DEFINE DATABASE test", schema] {
		for response in ds.execute(definitions, &session, None).await.expect("definitions") {
			response.result.expect("a definition of the schema");
		}
	}

	let config = GraphQLConfig {
		tables: GraphQLTablesConfig::Auto,
		functions: GraphQLFunctionsConfig::Auto,
		..Default::default()
	};
	let schema = generate_schema(&ds, &session, config).await.expect("schema generation");
	let response = schema.execute(Request::new(INTROSPECTION)).await;
	assert!(response.errors.is_empty(), "introspection failed: {:?}", response.errors);
	serde_json::to_value(&response.data).expect("introspection json")
}

#[tokio::test]
async fn generated_names_follow_apollo_conventions() {
	let doc = generated_schema_json().await;
	let types = doc["__schema"]["types"].as_array().expect("types").clone();

	let mut violations: Vec<String> = Vec::new();
	let mut checked_types = 0usize;
	let mut checked_fields = 0usize;
	let mut checked_values = 0usize;

	for ty in &types {
		let Some(name) = ty["name"].as_str() else {
			continue;
		};
		if is_builtin(name) {
			continue;
		}
		checked_types += 1;
		if !is_pascal_case(name) {
			violations.push(format!("type `{name}` is not PascalCase"));
		}

		for key in ["fields", "inputFields"] {
			for field in ty[key].as_array().into_iter().flatten() {
				let Some(field_name) = field["name"].as_str() else {
					continue;
				};
				if is_passthrough_field(field_name) {
					continue;
				}
				checked_fields += 1;
				if !is_camel_case(field_name) {
					violations.push(format!("field `{name}.{field_name}` is not camelCase"));
				}
				for arg in field["args"].as_array().into_iter().flatten() {
					let Some(arg_name) = arg["name"].as_str() else {
						continue;
					};
					if !is_camel_case(arg_name) {
						violations.push(format!(
							"argument `{name}.{field_name}({arg_name})` is not camelCase"
						));
					}
				}
			}
		}

		for value in ty["enumValues"].as_array().into_iter().flatten() {
			let Some(value_name) = value["name"].as_str() else {
				continue;
			};
			// RFC 7946 fixes the GeoJSON `type` member to these exact spellings
			// and the resolver emits them verbatim, so re-casing them would stop
			// the output being GeoJSON. Exempted by name so the exception cannot
			// spread to any other enum.
			if name == "GeometryType" {
				continue;
			}
			checked_values += 1;
			if !is_screaming_snake_case(value_name) {
				violations
					.push(format!("enum value `{name}.{value_name}` is not SCREAMING_SNAKE_CASE"));
			}
		}
	}

	assert!(checked_types > 20, "schema looks too small to be meaningful: {checked_types} types");

	assert!(
		violations.is_empty(),
		"{} naming violations across {checked_types} types, {checked_fields} fields, \
		 {checked_values} enum values:\n  {}",
		violations.len(),
		violations.join("\n  ")
	);
}

#[tokio::test]
async fn no_generated_type_is_empty() {
	// The spec requires object, interface, enum and input object types to
	// define at least one field or value. A table with no `DEFINE FIELD`s —
	// which is every SCHEMALESS table — used to yield an empty update input,
	// invalid for strict clients and codegen even though async-graphql builds it.
	let doc = generated_schema_json().await;
	let types = doc["__schema"]["types"].as_array().expect("types").clone();

	let mut empty: Vec<String> = Vec::new();
	for ty in &types {
		let Some(name) = ty["name"].as_str() else {
			continue;
		};
		if is_builtin(name) {
			continue;
		}
		let kind = ty["kind"].as_str().unwrap_or_default();
		let count = |key: &str| ty[key].as_array().map_or(0, |a| a.len());
		let members = match kind {
			"OBJECT" | "INTERFACE" => count("fields"),
			"INPUT_OBJECT" => count("inputFields"),
			"ENUM" => count("enumValues"),
			// Unions and scalars have no member list to check here.
			_ => continue,
		};
		if members == 0 {
			empty.push(format!("{kind} `{name}` has no fields or values"));
		}
	}

	assert!(empty.is_empty(), "{} empty types:\n  {}", empty.len(), empty.join("\n  "));
}

#[tokio::test]
async fn user_columns_are_exposed_verbatim() {
	// The convention check above *skips* passthrough columns, so on its own it
	// cannot tell a column exposed under its own name from one the generator
	// quietly renamed — both leave no violation. This asserts the other half:
	// every column [`SCHEMA`] declares appears in the schema spelled exactly as
	// it was defined. `GRAPHQL_ALIAS` is the only thing that renames a column.
	let doc = generated_schema_json().await;
	let types = doc["__schema"]["types"].as_array().expect("types").clone();

	let mut seen: Vec<&str> = Vec::new();
	for ty in &types {
		for key in ["fields", "inputFields"] {
			for field in ty[key].as_array().into_iter().flatten() {
				if let Some(name) = field["name"].as_str() {
					seen.push(name);
				}
			}
		}
	}

	let missing: Vec<&str> =
		PASSTHROUGH_FIELDS.iter().copied().filter(|c| !seen.contains(c)).collect();
	assert!(
		missing.is_empty(),
		"columns absent from the schema under their SurrealQL names: {missing:?}"
	);
}

/// Column names that are legal SurrealQL identifiers under backtick quoting but
/// are not legal GraphQL Names.
const HOSTILE_SCHEMA: &str = r#"
	DEFINE TABLE odd SCHEMAFULL;
	DEFINE FIELD `my-field` ON odd TYPE string;
	DEFINE FIELD `has space` ON odd TYPE string;
	DEFINE FIELD `1st` ON odd TYPE string;
	DEFINE FIELD `émile` ON odd TYPE string;
	DEFINE FIELD `nested-parent` ON odd TYPE object;
	DEFINE FIELD `nested-parent`.`child-key` ON odd TYPE string;
	DEFINE FIELD `inline-shape` ON odd TYPE { `key-one`: int };
"#;

#[tokio::test]
async fn illegal_column_names_do_not_break_the_schema() {
	// Exposing a column verbatim is only safe while its name is one GraphQL can
	// express. `my-field` parses as a subtraction and can never be selected;
	// worse, a `__` prefix makes async-graphql abort schema generation, which
	// fails *every* request against the database rather than just that field.
	// So the repair has to hold for names reached through a table, a nested
	// object, and an inline literal shape alike.
	let doc = generated_schema_json_for(HOSTILE_SCHEMA).await;
	let types = doc["__schema"]["types"].as_array().expect("types").clone();

	let mut illegal: Vec<String> = Vec::new();
	let mut seen: Vec<String> = Vec::new();
	for ty in &types {
		let Some(type_name) = ty["name"].as_str() else {
			continue;
		};
		for key in ["fields", "inputFields"] {
			for field in ty[key].as_array().into_iter().flatten() {
				let Some(name) = field["name"].as_str() else {
					continue;
				};
				seen.push(name.to_owned());
				let legal = !name.starts_with("__")
					&& name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
					&& name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
				if !legal {
					illegal.push(format!("{type_name}.{name}"));
				}
			}
		}
	}

	assert!(illegal.is_empty(), "fields GraphQL cannot express: {illegal:?}");

	// And the repair keeps the name recognisable rather than re-casing it.
	for expected in ["my_field", "has_space", "_1st", "emile", "child_key", "key_one"] {
		assert!(seen.iter().any(|n| n == expected), "expected a `{expected}` field, saw {seen:?}");
	}
}

/// Definitions the API has no place for, each beside one that has it.
///
/// - `__meta` has a name GraphQL reserves,
/// - `streetName` and the alias of `road` ask for one name, and so do `noise` and `NOISE` in the
///   enums,
/// - a table `house_garden` asks for the name of the type of the object `garden` of `house`,
/// - the table `node` and the alias `houses` of `house_list` ask for the names of query fields,
/// - a function takes a function, and another a range,
/// - the ends of `stay` ask for one name.
const CROWDED_SCHEMA: &str = r#"
	DEFINE TABLE house SCHEMAFULL;
	DEFINE FIELD `__meta` ON house TYPE string;
	DEFINE FIELD streetName ON house TYPE string;
	DEFINE FIELD road ON house TYPE string GRAPHQL_ALIAS 'streetName';
	DEFINE FIELD garden ON house TYPE object;
	DEFINE FIELD garden.size ON house TYPE int;
	DEFINE FIELD and ON house TYPE option<string>;
	DEFINE FIELD count ON house TYPE option<string>;
	DEFINE FIELD totally ON house TYPE regex;
	DEFINE FIELD cursor ON house TYPE option<string>;
	DEFINE TABLE house_garden SCHEMAFULL;
	DEFINE FIELD plants ON house_garden TYPE int;
	DEFINE TABLE node SCHEMAFULL;
	DEFINE FIELD label ON node TYPE string;
	DEFINE TABLE record SCHEMAFULL;
	DEFINE FIELD title ON record TYPE string;
	DEFINE TABLE house_list SCHEMAFULL GRAPHQL_ALIAS 'houses';
	DEFINE FIELD label ON house_list TYPE string;
	DEFINE TABLE guest SCHEMAFULL;
	DEFINE FIELD name ON guest TYPE string;
	DEFINE FIELD noise ON guest TYPE int;
	DEFINE FIELD NOISE ON guest TYPE int;
	DEFINE TABLE stay TYPE RELATION IN guest OUT house SCHEMAFULL;
	DEFINE FIELD OVERWRITE in ON stay TYPE record<guest> GRAPHQL_ALIAS 'party';
	DEFINE FIELD OVERWRITE out ON stay TYPE record<house> GRAPHQL_ALIAS 'party';
	DEFINE FIELD cursor ON stay TYPE option<string>;
	DEFINE FIELD node ON stay TYPE option<string>;
	DEFINE FIELD nights ON stay TYPE int;
	DEFINE FUNCTION fn::visit($guest: record<guest>, $any: record) -> record<guest> { RETURN $guest };
	DEFINE FUNCTION fn::apply($f: function) -> int { RETURN 1 };
	DEFINE FUNCTION fn::between($r: range) -> int { RETURN 1 };
	DEFINE FUNCTION fn::span() -> range { RETURN 1..2 };
"#;

/// The object, input or enum type `name` of a schema.
fn find_type<'a>(doc: &'a serde_json::Value, name: &str) -> &'a serde_json::Value {
	doc["__schema"]["types"]
		.as_array()
		.expect("types")
		.iter()
		.find(|ty| ty["name"] == name)
		.unwrap_or_else(|| panic!("no type `{name}`"))
}

/// The names of the fields or values of the type `name`.
fn members_of<'a>(doc: &'a serde_json::Value, name: &str, key: &str) -> Vec<&'a str> {
	let members = find_type(doc, name)[key].as_array().into_iter().flatten();
	members.filter_map(|member| member["name"].as_str()).collect()
}

#[tokio::test]
async fn what_has_no_place_is_left_out_and_reported() {
	let doc = generated_schema_json_for(CROWDED_SCHEMA).await;

	let house = members_of(&doc, "House", "fields");
	assert!(!house.contains(&"__meta"), "a reserved name cannot be selected");
	assert_eq!(house.iter().filter(|name| **name == "streetName").count(), 1);
	for name in ["and", "count", "totally", "cursor"] {
		assert!(house.contains(&name), "no `{name}` in {house:?}");
	}
	let guest = members_of(&doc, "Guest", "fields");
	assert!(guest.contains(&"noise") && guest.contains(&"NOISE"), "{guest:?}");
	let order = members_of(&doc, "GuestOrderField", "enumValues");
	assert_eq!(order.iter().filter(|name| **name == "NOISE").count(), 1, "{order:?}");

	// Tables have their names before the objects inside them.
	assert_eq!(members_of(&doc, "HouseGarden", "fields")[..2], ["id", "plants"]);
	assert!(!house.contains(&"garden"), "{house:?}");

	let query = members_of(&doc, "Query", "fields");
	for name in ["node", "record", "records", "house", "houses", "fnVisit", "fnSpan"] {
		assert_eq!(query.iter().filter(|field| **field == name).count(), 1, "`{name}`: {query:?}");
	}
	for name in ["fnApply", "fnBetween"] {
		assert!(!query.contains(&name), "`{name}` has a type GraphQL cannot express");
	}

	// One of the ends has the name, and nobody can relate without the other.
	let mutation = members_of(&doc, "Mutation", "fields");
	assert!(!mutation.contains(&"createStay"), "{mutation:?}");
	assert!(mutation.contains(&"updateStay"), "{mutation:?}");

	let report = find_type(&doc, "Query")["description"].as_str().expect("a report").to_owned();
	for expected in [
		"field `__meta` of table `house` is left out: GraphQL reserves names that start with `__`",
		"field `streetName` of table `house` is left out: the name `streetName` is already used by \
		 field `road` of table `house`",
		"field `garden` of table `house` is left out: the name `HouseGarden` is already used by \
		 table `house_garden`",
		"the name `houses` is already used by table `house_list`",
		"the name `party` is already used by field `in` of table `stay`",
		"creating records of table `stay` is left out",
		"function `fn::apply` is left out",
		"function `fn::between` is left out",
		"`GRAPHQL_ALIAS`",
	] {
		assert!(report.contains(expected), "expected {expected:?} in the report:\n{report}");
	}
}

#[tokio::test]
async fn a_whole_schema_has_no_report() {
	let doc = generated_schema_json().await;
	assert_eq!(find_type(&doc, "Query")["description"], serde_json::Value::Null);
}
