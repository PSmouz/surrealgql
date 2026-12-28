//! GraphQL schema generation and type conversion.
//!
//! This is the main orchestration module for the GraphQL subsystem.  The entry
//! point is [`generate_schema`], which reads database metadata (tables, fields,
//! functions, access definitions) and produces a complete
//! `async_graphql::dynamic::Schema`.
//!
//! ## Key responsibilities
//!
//! - **Schema orchestration** -- assembles Query, Mutation, and type definitions by delegating to
//!   [`super::tables`], [`super::mutations`], [`super::functions`], and [`super::auth`].
//! - **Type mapping** -- [`kind_to_type`] converts SurrealDB `Kind` descriptors to GraphQL
//!   `TypeRef`s; [`graphql_to_sql_kind`] does the reverse conversion for input values.
//! - **Value conversion** -- [`sql_value_to_graphql_value`] converts SurrealDB runtime values to
//!   GraphQL output values.
//! - **Geometry support** -- registers GeoJSON-compatible output and input types for all geometry
//!   variants.
//! - **Custom scalars** -- registers scalars like `UUID`, `Decimal`, `DateTime`, `Duration`,
//!   `Bytes`, `Object`, `Any`, `JSON`, and `Null`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{
	Enum, Field, InputObject, InputValue, Interface, InterfaceField, Object, Scalar, Schema,
	Subscription, Type, TypeRef, Union,
};
use async_graphql::{Name, Value as GraphqlValue};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde_json::Number;
use surrealdb_kvs::TransactionType;
use surrealdb_strand::Strand;
use surrealdb_types::ToSql;

use super::answers::{Answer, expect_parent, known_field};
use super::auth::add_auth_mutations;
use super::error::{GraphqlError, resolver_error};
#[cfg(debug_assertions)]
use super::ext::ValidatorExt;
use super::field_errors::FieldErrors;
use super::kinds::{enum_literals, literal_to_base_kind, simplify};
use super::registry::{Calls, Registry, Tables};
use super::{documents, ids, naming, persisted};
use crate::catalog::providers::{AuthorisationProvider, DatabaseProvider, TableProvider};
use crate::catalog::{
	DatabaseId, FieldDefinition, GraphQLConfig, GraphQLFunctionsConfig, GraphQLIntrospectionConfig,
	GraphQLTablesConfig, NamespaceId,
};
use crate::dbs::Session;
use crate::expr::kind::{GeometryKind, KindLiteral};
use crate::expr::{Expr, Kind, Literal};
use crate::graphql::error::{internal_error, schema_error, type_error};
use crate::graphql::functions::process_fns;
use crate::graphql::mutations::process_mutations;
use crate::graphql::relations::collect_relations;
use crate::graphql::subscriptions::{change_action_type, process_subscriptions};
use crate::graphql::tables::{
	Roots, add_generic_record_field, process_tbs, register_filter_helper_types,
};
use crate::kvs::{Datastore, Transaction};
use crate::val::{
	Array as SurArray, Geometry as SurGeometry, Number as SurNumber, Object as SurObject,
	RecordId as SurRecordId, RecordIdKey as SurRecordIdKey, Set as SurSet, TableName,
	Value as SurValue,
};

/// The interface of everything that has an id of its own.
pub(crate) const NODE_INTERFACE: &str = "Node";

/// Default maximum query nesting depth when `DEFINE CONFIG GRAPHQL` leaves `DEPTH` unset.
pub(crate) const DEFAULT_DEPTH_LIMIT: usize = 16;

/// Default maximum query complexity when `DEFINE CONFIG GRAPHQL` leaves `COMPLEXITY` unset.
pub(crate) const DEFAULT_COMPLEXITY_LIMIT: usize = 1000;

/// Rewrites `Kind::Record(tables)` variants so that only the tables the schema shows are retained
/// as concrete GraphQL table types.
///
/// When any referenced table is excluded from the GraphQL schema, the record
/// kind becomes nullable (wrapping in `Kind::Either` with `Kind::None`) so runtime
/// resolvers can return `null` for records belonging to excluded tables, and
/// widens to `Kind::Record(vec![])` when all target tables are excluded rather
/// than referencing an unregistered GraphQL object type.
#[allow(clippy::wildcard_enum_match_arm)]
pub(crate) fn sanitize_kind_for_exposed_tables(kind: Kind, registry: &Registry) -> Kind {
	match kind {
		Kind::Record(mut tables) => {
			if !tables.is_empty() {
				let prev_len = tables.len();
				tables.retain(|t| registry.table_type(t).is_some());
				if tables.len() < prev_len {
					return Kind::Either(vec![Kind::None, Kind::Record(tables)]);
				}
			}
			Kind::Record(tables)
		}
		Kind::Array(inner, len) => {
			Kind::Array(Box::new(sanitize_kind_for_exposed_tables(*inner, registry)), len)
		}
		Kind::Set(inner, len) => {
			Kind::Set(Box::new(sanitize_kind_for_exposed_tables(*inner, registry)), len)
		}
		Kind::Either(kinds) => {
			let mut out = Vec::with_capacity(kinds.len());
			for k in kinds {
				let sanitized = sanitize_kind_for_exposed_tables(k, registry);
				if let Kind::Either(inner) = sanitized {
					for ik in inner {
						if !out.contains(&ik) {
							out.push(ik);
						}
					}
				} else if !out.contains(&sanitized) {
					out.push(sanitized);
				}
			}
			Kind::Either(out)
		}
		other => other,
	}
}

/// Shared context for accessing table metadata during schema generation.
///
/// Groups the transaction and the namespace/database identifiers that are
/// threaded through `process_tbs`.
pub(crate) struct SchemaContext<'a> {
	pub tx: &'a Transaction,
	pub ns: NamespaceId,
	pub db: DatabaseId,
	/// The kind a value of each type of the database has, by the type's name.
	pub named_types: HashMap<String, Kind>,
}

impl SchemaContext<'_> {
	/// The field definitions of the table `tb`, each with its kind read through the types it
	/// names ([`resolve_named_kinds`]).
	pub(crate) async fn table_fields(
		&self,
		tb: &TableName,
	) -> Result<Arc<[FieldDefinition]>, GraphqlError> {
		let fds = self.tx.all_tb_fields(self.ns, self.db, tb, None).await?;
		Ok(resolve_field_kinds(fds, &self.named_types))
	}
}

/// The kind a value of each type of the database `ns`/`db` has, by the type's name.
async fn named_type_kinds(
	tx: &Transaction,
	ns: NamespaceId,
	db: DatabaseId,
) -> Result<HashMap<String, Kind>, GraphqlError> {
	use crate::catalog::providers::TypeProvider;
	let types = tx.all_db_types(ns, db, None).await?;
	Ok(types.iter().map(|definition| (definition.name.to_string(), definition.kind())).collect())
}

/// `kind` with each named type it holds replaced by the kind of its definition in `types`, read
/// the same way through the types that kind names, so that a field of a type maps to GraphQL as
/// the type's body does: an alias as what it names, and a union of string labels as the union of
/// string literals it holds. A union a replacement places in a union is merged into it. A type
/// `types` does not hold, and one past [`crate::catalog::UNION_ALIAS_DEPTH`] types deep, stays
/// named and maps to `any`.
pub(crate) fn resolve_named_kinds(kind: &Kind, types: &HashMap<String, Kind>) -> Kind {
	fn resolve(kind: &Kind, types: &HashMap<String, Kind>, depth: usize) -> Kind {
		if let Kind::Either(members) = kind {
			let mut merged = Vec::with_capacity(members.len());
			for member in members {
				let resolved = resolve(member, types, depth);
				if let Kind::Either(inner) = resolved {
					merged.extend(inner);
				} else {
					merged.push(resolved);
				}
			}
			return Kind::Either(merged);
		}
		if let Kind::Array(inner, len) = kind {
			return Kind::Array(Box::new(resolve(inner, types, depth)), *len);
		}
		if let Kind::Set(inner, len) = kind {
			return Kind::Set(Box::new(resolve(inner, types, depth)), *len);
		}
		kind.replace_named_types(&mut |name| {
			let body = types.get(name)?;
			let depth = depth.checked_sub(1)?;
			Some(resolve(body, types, depth))
		})
	}
	resolve(kind, types, crate::catalog::UNION_ALIAS_DEPTH)
}

/// `fds` with the kind of each field resolved by [`resolve_named_kinds`]. The definitions are
/// returned as they are when none of their kinds names a type.
pub(crate) fn resolve_field_kinds(
	fds: Arc<[FieldDefinition]>,
	types: &HashMap<String, Kind>,
) -> Arc<[FieldDefinition]> {
	if !fds.iter().any(|fd| fd.field_kind.as_ref().is_some_and(Kind::has_named_type)) {
		return fds;
	}
	fds.iter()
		.map(|fd| {
			let mut fd = fd.clone();
			if let Some(kind) = fd.field_kind.as_ref()
				&& kind.has_named_type()
			{
				fd.field_kind = Some(resolve_named_kinds(kind, types));
			}
			fd
		})
		.collect()
}

/// Generate a complete GraphQL schema from database metadata.
///
/// Reads table definitions, field types, function signatures, and access
/// definitions for the namespace/database specified in `session`, then builds
/// a dynamic `async_graphql::Schema` with:
///
/// - A **Query** root containing list and get fields for each table, plus custom function fields
///   and the generic `node` and `record` fields.
/// - An optional **Mutation** root containing CRUD operations for each table and authentication
///   mutations (`signIn`, `signUp`).
/// - All supporting types: table Object types, filter/order inputs, scalars, geometry types, enums,
///   unions, and interfaces.
///
/// The `graphql_config` controls which tables and functions are exposed, and
/// sets depth/complexity limits and introspection behaviour.
///
/// A definition the API has no place for is not in the schema. What is missing, and why, is the
/// description of the Query root, and a warning in the log.
pub async fn generate_schema(
	datastore: &Arc<Datastore>,
	session: &Session,
	graphql_config: GraphQLConfig,
) -> Result<Schema, GraphqlError> {
	let kvs = datastore;
	let tx = kvs.transaction(TransactionType::Read).await?;
	let ns = session.ns.as_ref().ok_or(GraphqlError::UnspecifiedNamespace)?;
	let db = session.db.as_ref().ok_or(GraphqlError::UnspecifiedDatabase)?;

	let db_def = match tx.get_db_by_name(ns, db, None).await? {
		Some(db) => db,
		None => return Err(GraphqlError::NotConfigured),
	};

	// Get all tables
	let tbs = if let GraphQLTablesConfig::None = graphql_config.tables {
		None
	} else {
		let tbs = tx.all_tb(db_def.namespace_id, db_def.database_id, None).await?;
		// Lightweight relations are skipped: their edges are record-less,
		// and the GraphQL layer's resolvers assume stored records. They
		// stay reachable through the tables they connect. The table of the
		// persisted queries is about the API, and not a part of it.
		let tbs: Arc<[_]> = tbs
			.iter()
			.filter(|t| crate::kvs::lightweight::lightweight_relation(&t.table_type).is_none())
			.filter(|t| t.name.as_str() != persisted::TABLE)
			.cloned()
			.collect::<Vec<_>>()
			.into();

		match graphql_config.tables {
			GraphQLTablesConfig::None => None,
			GraphQLTablesConfig::Auto => Some(tbs),
			GraphQLTablesConfig::Include(inc) => Some(
				tbs.iter()
					.filter(|t| inc.iter().any(|x| x.as_str() == t.name.as_str()))
					.cloned()
					.collect(),
			),
			GraphQLTablesConfig::Exclude(exc) => Some(
				tbs.iter()
					.filter(|t| !exc.iter().any(|x| x.as_str() == t.name.as_str()))
					.cloned()
					.collect(),
			),
		}
	};

	// Get all functions
	let fns = if let GraphQLFunctionsConfig::None = graphql_config.functions {
		None
	} else {
		let fns = tx.all_db_functions(db_def.namespace_id, db_def.database_id, None).await?;
		match &graphql_config.functions {
			GraphQLFunctionsConfig::None => None,
			GraphQLFunctionsConfig::Auto => Some(fns),
			GraphQLFunctionsConfig::Include(inc) => Some(
				fns.iter()
					.filter(|f| inc.iter().any(|n| n.as_str() == f.name.as_str()))
					.cloned()
					.collect(),
			),
			GraphQLFunctionsConfig::Exclude(exc) => Some(
				fns.iter()
					.filter(|f| !exc.iter().any(|n| n.as_str() == f.name.as_str()))
					.cloned()
					.collect(),
			),
		}
	};

	let calls = if let GraphQLFunctionsConfig::Auto = &graphql_config.functions {
		Calls::All
	} else {
		Calls::Listed {
			own: fns.iter().flat_map(|fns| fns.iter()).map(|f| f.name.to_string()).collect(),
			built_in: matches!(graphql_config.functions, GraphQLFunctionsConfig::Exclude(_)),
		}
	};

	trace!(ns, db, ?tbs, ?fns, "generating schema");

	let has_tables = tbs.as_ref().is_some_and(|t| !t.is_empty());
	let has_fns = fns.as_ref().is_some_and(|f| !f.is_empty());

	// Check if there's anything to expose via GraphQL
	if !has_tables && !has_fns {
		return Err(schema_error(
			"no items found in database: GraphQL requires at least one table or function",
		));
	}

	// Collect relation info from table definitions for relation field generation
	let relations = match &tbs {
		Some(tbs) => collect_relations(tbs),
		None => Vec::new(),
	};

	let named_types = named_type_kinds(&tx, db_def.namespace_id, db_def.database_id).await?;
	let schema_ctx = SchemaContext {
		tx: &tx,
		ns: db_def.namespace_id,
		db: db_def.database_id,
		named_types,
	};

	let mut registry = Registry::new();
	register_scalars(&mut registry);
	registry.push(change_action_type());
	registry.push(
		Interface::new(NODE_INTERFACE)
			.field(InterfaceField::new("id", TypeRef::named_nn(TypeRef::ID)))
			.description("An object with a globally unique identifier."),
	);
	let mut helper_types = Vec::new();
	register_geometry_types(&mut helper_types);
	// Shared helper types for the advanced filter operators
	// (`nearest`, `similarity`, `matches`, `call`) — see #7312.
	register_filter_helper_types(&mut helper_types, fns.is_some());
	for ty in helper_types {
		registry.push(ty);
	}

	let mut roots = Roots::default();
	let tables = match &tbs {
		Some(tbs) => process_tbs(tbs, &relations, &schema_ctx, &mut registry, &mut roots).await?,
		None => Vec::new(),
	};
	process_mutations(&tables, &mut registry, &mut roots);
	process_subscriptions(&tables, &mut registry, &mut roots);

	if let Some(fns) = fns {
		// A function's argument and return kinds map through the types they name, as a field's do.
		let fns: Vec<crate::catalog::FunctionDefinition> = fns
			.iter()
			.map(|fnd| {
				let mut fnd = fnd.clone();
				for (_, kind) in &mut fnd.args {
					*kind = resolve_named_kinds(kind, &schema_ctx.named_types);
				}
				if let Some(kind) = fnd.returns.as_mut() {
					*kind = resolve_named_kinds(kind, &schema_ctx.named_types);
				}
				fnd
			})
			.collect();
		process_fns(&fns, &mut registry, &mut roots);
	}
	if !tables.is_empty() {
		add_generic_record_field(&mut registry, &mut roots);
	}

	let report = registry.report();
	if let Some(report) = &report {
		warn!(ns, db, "The GraphQL schema is incomplete. {report}");
	}
	if roots.query.is_empty() {
		return Err(schema_error(report.unwrap_or_else(|| {
			"no items found in database: GraphQL requires at least one table or function".to_owned()
		})));
	}

	let mut query = Object::new("Query");
	if let Some(report) = report {
		query = query.description(report);
	}
	for field in roots.query {
		query = query.field(field);
	}
	trace!("current Query object for schema: {:?}", query);

	// Generate auth mutations (signIn/signUp) from access definitions
	let accesses = tx.all_db_accesses(db_def.namespace_id, db_def.database_id, None).await?;
	let has_auth = accesses.iter().any(|ac| ac.signin.is_some() || ac.signup.is_some());
	let mutation = (has_auth || !roots.mutation.is_empty()).then(|| {
		let mutation = roots
			.mutation
			.into_iter()
			.fold(Object::new("Mutation"), |mutation, field| mutation.field(field));
		add_auth_mutations(mutation, &accesses, ns, db, datastore)
	});
	let subscription = (!roots.subscription.is_empty()).then(|| {
		roots
			.subscription
			.into_iter()
			.fold(Subscription::new("Subscription"), |subscription, field| {
				subscription.field(field)
			})
	});

	let mut schema = Schema::build(
		"Query",
		mutation.as_ref().map(|_| "Mutation"),
		subscription.as_ref().map(|_| "Subscription"),
	)
	.register(query);

	// Apply depth and complexity limits from the GraphQL config, falling back
	// to bounded defaults when unset.
	let depth = graphql_config.depth_limit.map_or(DEFAULT_DEPTH_LIMIT, |d| d as usize);
	let complexity =
		graphql_config.complexity_limit.map_or(DEFAULT_COMPLEXITY_LIMIT, |c| c as usize);
	schema = schema
		.limit_depth(depth)
		.limit_complexity(complexity)
		// `documents::check_size` has the limit. What comes after it can add a level.
		.limit_recursive_depth(2 * documents::MAX_NESTING)
		.data(Tables::new(tables.into_iter().map(|table| table.table), calls))
		.extension(FieldErrors);
	// Disable introspection when configured to do so
	if matches!(graphql_config.introspection, GraphQLIntrospectionConfig::None) {
		schema = schema.disable_introspection();
	}

	if let Some(mutation) = mutation {
		schema = schema.register(mutation);
	}
	if let Some(subscription) = subscription {
		schema = schema.register(subscription);
	}
	for ty in registry.into_types() {
		trace!("adding type: {ty:?}");
		schema = schema.register(ty);
	}

	schema
		.finish()
		.map_err(|e| schema_error(format!("there was an error generating schema: {e:?}")))
}

/// The scalars the API adds to GraphQL's own.
fn register_scalars(registry: &mut Registry) {
	macro_rules! scalar_debug_validated {
		($name:expr_2021, $kind:expr_2021) => {
			scalar_debug_validated!($name, $kind, None::<&str>, None::<&str>)
		};
		($name:expr_2021, $kind:expr_2021, $desc:literal) => {
			scalar_debug_validated!($name, $kind, Some($desc), None::<&str>)
		};
		($name:expr_2021, $kind:expr_2021, $desc:literal, $url:literal) => {
			scalar_debug_validated!($name, $kind, Some($desc), Some($url))
		};
		($name:expr_2021, $kind:expr_2021, $desc:expr_2021, $url:expr_2021) => {{
			let mut tmp = Scalar::new($name);
			if let Some(desc) = $desc {
				tmp = tmp.description(desc);
			}
			if let Some(url) = $url {
				tmp = tmp.specified_by_url(url);
			}
			#[cfg(debug_assertions)]
			tmp.add_validator(|v| graphql_to_sql_kind(v, $kind).is_ok());
			registry.push(tmp);
		}};
	}

	scalar_debug_validated!(
		"UUID",
		Kind::Uuid,
		"String encoded UUID",
		"https://datatracker.ietf.org/doc/html/rfc4122"
	);
	// `Decimal` stands for both `decimal` and `bigdecimal`, so it admits the wider of the two;
	// the field's own kind refuses a value too wide for a `decimal` when it is converted.
	scalar_debug_validated!("Decimal", Kind::BigDecimal);
	scalar_debug_validated!("Number", Kind::Number);
	scalar_debug_validated!("U32", Kind::U32);
	scalar_debug_validated!("U64", Kind::U64);
	scalar_debug_validated!("Null", Kind::Null);
	scalar_debug_validated!("DateTime", Kind::Datetime);
	scalar_debug_validated!("Duration", Kind::Duration);
	scalar_debug_validated!("Date", Kind::Date, "ISO 8601 calendar date, YYYY-MM-DD");
	scalar_debug_validated!(
		"Time",
		Kind::Time,
		"Time of day without a zone, HH:MM:SS[.fffffffff], from 00:00:00 to 24:00:00"
	);
	scalar_debug_validated!(
		"Timestamp",
		Kind::Timestamp,
		"Date and time without a zone, YYYY-MM-DDTHH:MM:SS[.fffffffff]"
	);
	scalar_debug_validated!(
		"Interval",
		Kind::Interval,
		"Calendar interval of months, days and microseconds, in ISO 8601 or PostgreSQL text"
	);
	scalar_debug_validated!("Bytes", Kind::Bytes);
	scalar_debug_validated!("Object", Kind::Object);
	scalar_debug_validated!("Any", Kind::Any);

	// JSON scalar: accepts arbitrary JSON values (including objects and arrays)
	// as input arguments. Used for dynamic data like auth variables.
	registry.push(
		Scalar::new("JSON")
			.description("Arbitrary JSON value (object, array, string, number, or boolean)"),
	);
}

/// Convert a SurrealDB runtime value to a GraphQL output value.
///
/// Handles all common value types: booleans, numbers (int/float/decimal),
/// strings, datetimes, durations, UUIDs, arrays, objects, geometry, bytes
/// (base64-encoded), and record IDs.  Unrecognised variants fall back to
/// their string representation.
pub(crate) fn sql_value_to_graphql_value(v: SurValue) -> Result<GraphqlValue, GraphqlError> {
	let out = match v {
		SurValue::None => GraphqlValue::Null,
		SurValue::Null => GraphqlValue::Null,
		SurValue::Bool(b) => GraphqlValue::Boolean(b),
		SurValue::Number(n) => match n {
			SurNumber::Int(i) => GraphqlValue::Number(i.into()),
			SurNumber::I8(i) => GraphqlValue::Number((i as i64).into()),
			SurNumber::I16(i) => GraphqlValue::Number((i as i64).into()),
			SurNumber::I32(i) => GraphqlValue::Number((i as i64).into()),
			SurNumber::U8(i) => GraphqlValue::Number((i as i64).into()),
			SurNumber::U16(i) => GraphqlValue::Number((i as i64).into()),
			SurNumber::U32(i) => GraphqlValue::Number((i as i64).into()),
			SurNumber::U64(i) => GraphqlValue::Number(i.into()),
			// GraphQL numbers are finite, and `NaN`, `Infinity` and
			// `-Infinity` are all answers SurrealQL gives — the extremes of no
			// values, a mean of none. None of them has a number to send, so
			// they are sent as null rather than failing the whole query.
			SurNumber::Float(f) => match Number::from_f64(f) {
				Some(n) => GraphqlValue::Number(n),
				None => GraphqlValue::Null,
			},
			SurNumber::F16(f) => match Number::from_f64(f.to_f64()) {
				Some(n) => GraphqlValue::Number(n),
				None => GraphqlValue::Null,
			},
			SurNumber::F32(f) => match f
				.is_finite()
				.then(|| f.to_string().parse::<f64>().ok())
				.flatten()
				.and_then(Number::from_f64)
			{
				Some(n) => GraphqlValue::Number(n),
				None => GraphqlValue::Null,
			},
			num @ SurNumber::Decimal(_) => GraphqlValue::String(num.to_string()),
			// A bigdecimal is sent as its plain decimal text, without the literal suffix that its
			// `Display` form carries.
			SurNumber::BigDecimal(d) => GraphqlValue::String(d.to_string()),
		},
		SurValue::String(s) => GraphqlValue::String(s.into_string()),
		SurValue::Duration(d) => GraphqlValue::String(d.to_string()),
		SurValue::Datetime(d) => GraphqlValue::String(d.to_rfc3339()),
		SurValue::Date(d) => GraphqlValue::String(d.to_string()),
		SurValue::Time(d) => GraphqlValue::String(d.to_string()),
		SurValue::Timestamp(d) => GraphqlValue::String(d.to_string()),
		SurValue::Interval(d) => GraphqlValue::String(d.to_string()),
		SurValue::Uuid(uuid) => GraphqlValue::String(uuid.to_string()),
		SurValue::Array(a) => {
			let items: Result<Vec<GraphqlValue>, GraphqlError> =
				a.into_iter().map(sql_value_to_graphql_value).collect();
			GraphqlValue::List(items?)
		}
		SurValue::Object(o) => {
			let entries: Result<IndexMap<Name, GraphqlValue>, GraphqlError> =
				o.0.into_iter()
					.map(|(k, v)| sql_value_to_graphql_value(v).map(|gv| (Name::new(k), gv)))
					.collect();
			GraphqlValue::Object(entries?)
		}
		SurValue::Geometry(ref g) => return geometry_to_graphql_object(g),
		SurValue::Bytes(b) => {
			use base64::Engine;
			GraphqlValue::String(base64::engine::general_purpose::STANDARD.encode(b.into_inner()))
		}
		SurValue::RecordId(t) => ids::to_graphql(&t),
		SurValue::Set(s) => {
			let items: Result<Vec<GraphqlValue>, GraphqlError> =
				s.into_iter().map(sql_value_to_graphql_value).collect();
			GraphqlValue::List(items?)
		}
		// Fallback: convert unhandled variants to their string representation
		// rather than returning an error, to be resilient to new Value variants
		v @ (SurValue::Table(_)
		| SurValue::File(_)
		| SurValue::Regex(_)
		| SurValue::Range(_)
		| SurValue::Closure(_)) => GraphqlValue::String(v.to_raw_string()),
	};
	Ok(out)
}

/// Where a type is used, as far as its name depends on it.
pub(crate) struct TypeScope<'a> {
	/// Whether it is the type of a value the client sends.
	pub is_input: bool,
	/// What an enum in it is named after.
	pub enum_scope: Option<&'a str>,
	/// What reports call the definition it comes from.
	pub owner: &'a str,
	/// The type of the objects in it, when they have one of their own.
	pub object: Option<&'a str>,
}

/// Maximum allowed depth of nested `array<...>` types in the generated GraphQL
/// schema. Beyond this depth the inner type is replaced with the `JSON` scalar
/// so that the resulting `ofType` chain stays within the 7-level limit enforced
/// by the standard GraphQL introspection query.
///
/// Worst case for a single array layer is `NonNull(List(NonNull(T)))` which adds
/// 2 `ofType` hops; depth 3 produces a 7-hop chain (`[[[T!]!]!]!`), which is the
/// hard ceiling. Anything past depth 3 collapses to a single `JSON!` instead.
pub(crate) const MAX_ARRAY_DEPTH: usize = 3;

/// Map a SurrealDB [`Kind`] to a GraphQL [`TypeRef`].
///
/// This is the central type-mapping function: it translates SurrealDB's type
/// system (int, float, string, record, array, geometry, either/union, etc.)
/// into the corresponding `async_graphql` dynamic type references.
///
/// - [`simplify`] first finds what GraphQL can say of the kind.
/// - A record is an object on the way out and an `ID` on the way in. Geometry types produce
///   `*Input` type names on the way in.
/// - The union or enum a kind needs is registered under a name its owner claims.
/// - `option<T>` (represented as `Either([None, T])`) produces a nullable type reference.
pub(crate) fn kind_to_type(
	kind: &Kind,
	registry: &mut Registry,
	scope: &TypeScope<'_>,
) -> Result<TypeRef, GraphqlError> {
	kind_to_type_inner(kind, registry, scope, 0)
}

fn kind_to_type_inner(
	kind: &Kind,
	registry: &mut Registry,
	scope: &TypeScope<'_>,
	array_depth: usize,
) -> Result<TypeRef, GraphqlError> {
	let (kind, optional) = simplify(kind);
	let out_ty = match &kind {
		Kind::Any | Kind::Named(_) => TypeRef::named("Any"),
		Kind::None | Kind::Null => TypeRef::named("Null"),
		Kind::Bool => TypeRef::named(TypeRef::BOOLEAN),
		Kind::Bytes => TypeRef::named("Bytes"),
		Kind::Datetime => TypeRef::named("DateTime"),
		Kind::Date => TypeRef::named("Date"),
		Kind::Time => TypeRef::named("Time"),
		Kind::Timestamp => TypeRef::named("Timestamp"),
		Kind::Interval => TypeRef::named("Interval"),
		Kind::Decimal | Kind::BigDecimal => TypeRef::named("Decimal"),
		Kind::Duration => TypeRef::named("Duration"),
		Kind::Float | Kind::F16 | Kind::F32 => TypeRef::named(TypeRef::FLOAT),
		Kind::Int | Kind::I8 | Kind::I16 | Kind::I32 | Kind::U8 | Kind::U16 => {
			TypeRef::named(TypeRef::INT)
		}
		Kind::U32 => TypeRef::named("U32"),
		Kind::U64 => TypeRef::named("U64"),
		Kind::Number => TypeRef::named("Number"),
		Kind::Object => TypeRef::named(scope.object.unwrap_or("Object")),
		Kind::Uuid => TypeRef::named("UUID"),
		Kind::Enum(_) | Kind::String | Kind::Table(_) => TypeRef::named(TypeRef::STRING),
		Kind::Regex | Kind::Range | Kind::File(_) => {
			if scope.is_input {
				return Err(schema_error(format!("the API does not take a `{}`", kind.to_sql())));
			}
			TypeRef::named(TypeRef::STRING)
		}
		Kind::Record(_) if scope.is_input => TypeRef::named(TypeRef::ID),
		Kind::Record(tables) => {
			let names = tables
				.iter()
				.map(|table| {
					registry.table_type(table).map(str::to_owned).ok_or_else(|| {
						internal_error(format!("no type for the records of `{table}`"))
					})
				})
				.collect::<Result<Vec<String>, _>>()?;
			match names.as_slice() {
				[] => TypeRef::named(NODE_INTERFACE),
				[name] => TypeRef::named(name),
				names => union_of("record", names, registry)?,
			}
		}
		// GraphQL doesn't support union input types, so we use
		// the unified GeometryInput for multi-kind geometry fields
		Kind::Geometry(shapes) if scope.is_input => TypeRef::named(match shapes.as_slice() {
			[shape] => geometry_kind_to_graphql_input_type_name(shape),
			_ => "GeometryInput",
		}),
		Kind::Geometry(shapes) => match shapes.as_slice() {
			[] => TypeRef::named("Geometry"),
			[shape] => TypeRef::named(geometry_kind_to_graphql_type_name(shape)),
			shapes => {
				let names: Vec<String> = shapes
					.iter()
					.map(|shape| geometry_kind_to_graphql_type_name(shape).to_owned())
					.collect();
				union_of("geometry", &names, registry)?
			}
		},
		// The one union that is left after `simplify`.
		Kind::Either(_) => {
			let literals = enum_literals(&kind).ok_or_else(|| {
				internal_error(format!("`{}` is no choice of texts", kind.to_sql()))
			})?;
			let name = naming::literal_enum_type_name(scope.enum_scope, &literals);
			if registry.claim_type(&name, scope.owner)? {
				registry.push(Enum::new(&name).items(naming::literal_enum_values(&literals)));
			}
			TypeRef::named(name)
		}
		Kind::Array(k, _) | Kind::Set(k, _) => {
			// Cap nested-array depth so the resulting chain stays within the
			// 7-level `ofType` limit of the standard GraphQL introspection
			// query. Each `array<…>` layer adds two `ofType` hops
			// (`NonNull(List(…))`), so `MAX_ARRAY_DEPTH = 3` permits up to
			// `[[[T!]!]!]!` (7 hops to a named leaf). When the *current* layer
			// would push us past that, the entire remaining sub-tree collapses
			// to the `JSON` scalar — a single named type, contributing no
			// extra hops. The wire format is unchanged: nested numeric arrays
			// continue to be encoded as JSON arrays.
			if array_depth >= MAX_ARRAY_DEPTH {
				TypeRef::named("JSON")
			} else {
				TypeRef::List(Box::new(kind_to_type_inner(k, registry, scope, array_depth + 1)?))
			}
		}
		Kind::Function(_, _) => return Err(schema_error("GraphQL has no type for a function")),
		Kind::Literal(literal) => {
			return kind_to_type_inner(
				&literal_to_base_kind(literal),
				registry,
				scope,
				array_depth,
			);
		}
	};
	Ok(nullability(out_ty, optional))
}

/// The union of several object types, which every field that needs it shares.
fn union_of(
	what: &str,
	names: &[String],
	registry: &mut Registry,
) -> Result<TypeRef, GraphqlError> {
	let union_name = naming::union_type_name(names.iter().map(String::as_str));
	let owner = format!("the union of {}", names.join(", "));
	if registry.claim_type(&union_name, owner)? {
		let union = Union::new(&union_name)
			.description(format!("A {what} which is one of: {}", names.join(", ")));
		registry.push(names.iter().fold(union, |union, name| union.possible_type(name)));
	}
	Ok(TypeRef::named(union_name))
}

/// `ty` as nullable when the kind admits `none`, otherwise non-null.
fn nullability(ty: TypeRef, optional: bool) -> TypeRef {
	match optional {
		true => ty,
		false => TypeRef::NonNull(Box::new(ty)),
	}
}

/// Strip `NonNull` wrappers from a [`TypeRef`], making it nullable.
///
/// Used when generating update input types (all fields become optional) and
/// when simplifying `option<T>` unions.
pub fn unwrap_type(ty: TypeRef) -> TypeRef {
	if let TypeRef::NonNull(t) = ty {
		unwrap_type(*t)
	} else {
		ty
	}
}

/// Render a [`TypeRef`] as a string suitable for use in a GraphQL identifier.
///
/// `TypeRef::Display` produces shapes like `[child!]!` that contain brackets
/// and exclamation marks — invalid characters for a GraphQL Name. This helper
/// flattens nullability and list nesting into underscore-joined alphabetic
/// segments so callers can build derived type names like
/// `ListChildFilterInput` from `array<record<child>>`.
pub fn filter_type_name(ty: &TypeRef) -> String {
	match ty {
		TypeRef::Named(n) => n.to_string(),
		TypeRef::NonNull(inner) => filter_type_name(inner),
		TypeRef::List(inner) => format!("list_{}", filter_type_name(inner)),
	}
}

/// Try to convert a GraphQL value using one kind from an `Either` type list.
///
/// Special token arms:
/// - `Kind::Array` / `Array` -- iterates all `Kind::Array(_, _)` and `Kind::Set(_, _)` variants in
///   `$ks`.
/// - `Record` -- iterates all `Kind::Record(_)` variants in `$ks`.
/// - `AllNumbers` -- expands to tries for Int, Float, Decimal, Number.
/// - Any other expression -- checks containment then attempts conversion.
///
/// On success, `return Ok(out)` exits the enclosing function immediately.
macro_rules! either_try_kind {
	($ks:ident, $val:expr_2021, $depth:expr_2021, Kind::Array) => {
		for arr_kind in
			$ks.iter().filter(|k| matches!(k, Kind::Array(_, _) | Kind::Set(_, _))).cloned()
		{
			either_try_kind!($ks, $val, $depth, arr_kind);
		}
	};
	($ks:ident, $val:expr_2021, $depth:expr_2021, Array) => {
		for arr_kind in
			$ks.iter().filter(|k| matches!(k, Kind::Array(_, _) | Kind::Set(_, _))).cloned()
		{
			either_try_kind!($ks, $val, $depth, arr_kind);
		}
	};
	($ks:ident, $val:expr_2021, $depth:expr_2021, Record) => {
		for rec_kind in $ks.iter().filter(|k| matches!(k, Kind::Record(_))).cloned() {
			either_try_kind!($ks, $val, $depth, rec_kind);
		}
	};
	($ks:ident, $val:expr_2021, $depth:expr_2021, AllNumbers) => {
		either_try_kind!($ks, $val, $depth, Kind::Int);
		either_try_kind!($ks, $val, $depth, Kind::I8);
		either_try_kind!($ks, $val, $depth, Kind::I16);
		either_try_kind!($ks, $val, $depth, Kind::I32);
		either_try_kind!($ks, $val, $depth, Kind::U8);
		either_try_kind!($ks, $val, $depth, Kind::U16);
		either_try_kind!($ks, $val, $depth, Kind::U32);
		either_try_kind!($ks, $val, $depth, Kind::U64);
		either_try_kind!($ks, $val, $depth, Kind::Float);
		either_try_kind!($ks, $val, $depth, Kind::F16);
		either_try_kind!($ks, $val, $depth, Kind::F32);
		either_try_kind!($ks, $val, $depth, Kind::Decimal);
		either_try_kind!($ks, $val, $depth, Kind::Number);
	};
	($ks:ident, $val:expr_2021, $depth:expr_2021, $kind:expr_2021) => {
		if $ks.contains(&$kind) {
			if let Ok(out) = graphql_to_sql_kind_at($val, $kind, $depth) {
				return Ok(out);
			}
		}
	};
}

macro_rules! either_try_kinds {
	($ks:ident, $val:expr_2021, $depth:expr_2021, $($kind:tt),+) => {
		$(either_try_kind!($ks, $val, $depth, $kind));+
	};
}

macro_rules! any_try_kind {
	($val:expr_2021, $kind:expr_2021) => {
		if let Ok(out) = graphql_scalar_to_sql_kind($val, $kind) {
			return Ok(out);
		}
	};
}
macro_rules! any_try_kinds {
	($val:expr_2021, $($kind:tt),+) => {
		$(any_try_kind!($val, $kind));+
	};
}

fn value_too_deep() -> GraphqlError {
	GraphqlError::DbError(anyhow::Error::new(crate::expr::Error::ValueTooDeep {
		max: crate::val::MAX_VALUE_DEPTH,
	}))
}

/// Drops static literal expression subtrees on an explicit worklist so a
/// rejected expression cannot exhaust the call stack during `Drop`.
fn discard_expr_trees(mut work: Vec<Expr>) {
	use crate::expr::RecordIdKeyLit;
	while let Some(expr) = work.pop() {
		if let Expr::Literal(lit) = expr {
			match lit {
				Literal::Array(items) | Literal::Set(items) => work.extend(items),
				Literal::Object(entries) => {
					work.extend(entries.into_iter().map(|e| e.value));
				}
				Literal::RecordId(rid) => match rid.key {
					RecordIdKeyLit::Array(items) => work.extend(items),
					RecordIdKeyLit::Object(entries) => {
						work.extend(entries.into_iter().map(|e| e.value));
					}
					RecordIdKeyLit::Number(_)
					| RecordIdKeyLit::String(_)
					| RecordIdKeyLit::Uuid(_)
					| RecordIdKeyLit::Generate(_)
					| RecordIdKeyLit::Range(_) => {}
				},
				Literal::None
				| Literal::Null
				| Literal::UnboundedRange
				| Literal::Bool(_)
				| Literal::Float(_)
				| Literal::Integer(_)
				| Literal::Decimal(_)
				| Literal::BigDecimal(_)
				| Literal::String(_)
				| Literal::Bytes(_)
				| Literal::Regex(_)
				| Literal::Duration(_)
				| Literal::Datetime(_)
				| Literal::Uuid(_)
				| Literal::Geometry(_)
				| Literal::File(_)
				| Literal::I8(_)
				| Literal::U8(_)
				| Literal::I16(_)
				| Literal::U16(_)
				| Literal::I32(_)
				| Literal::U32(_)
				| Literal::U64(_)
				| Literal::F16(_)
				| Literal::F32(_)
				| Literal::Date(_)
				| Literal::Time(_)
				| Literal::Timestamp(_)
				| Literal::Interval(_) => {}
			}
		}
	}
}

fn discard_record_id_key_lit(key: crate::expr::RecordIdKeyLit) {
	use crate::expr::RecordIdKeyLit;
	match key {
		RecordIdKeyLit::Array(items) => discard_expr_trees(items),
		RecordIdKeyLit::Object(entries) => {
			discard_expr_trees(entries.into_iter().map(|e| e.value).collect());
		}
		RecordIdKeyLit::Number(_)
		| RecordIdKeyLit::String(_)
		| RecordIdKeyLit::Uuid(_)
		| RecordIdKeyLit::Generate(_)
		| RecordIdKeyLit::Range(_) => {}
	}
}

/// Convert a static RecordIdKeyLit to RecordIdKey
/// Only works for static literals (no expressions)
fn convert_static_record_id_key_at(
	key: crate::expr::RecordIdKeyLit,
	depth: usize,
) -> Result<SurRecordIdKey, GraphqlError> {
	use crate::expr::RecordIdKeyLit;
	if depth > crate::val::MAX_VALUE_DEPTH {
		discard_record_id_key_lit(key);
		return Err(value_too_deep());
	}
	match key {
		RecordIdKeyLit::Number(n) => Ok(SurRecordIdKey::Number(n)),
		RecordIdKeyLit::String(s) => Ok(SurRecordIdKey::String(s)),
		RecordIdKeyLit::Uuid(u) => Ok(SurRecordIdKey::Uuid(u)),
		RecordIdKeyLit::Array(exprs) => {
			let mut vals = Vec::with_capacity(exprs.len());
			let mut iter = exprs.into_iter();
			while let Some(item) = iter.next() {
				match convert_static_expr_at(item, depth + 1) {
					Ok(v) => vals.push(v),
					Err(e) => {
						discard_expr_trees(iter.collect());
						return Err(e);
					}
				}
			}
			Ok(SurRecordIdKey::Array(SurArray(vals)))
		}
		RecordIdKeyLit::Object(entries) => {
			// Collect into `BTreeMap<Strand, _>` directly so the
			// final `SurObject::from(map)` resolves to the zero-cost
			// `From<BTreeMap<Strand, Value>> for Object` impl
			// (a single field move). Going via
			// `BTreeMap<String, _>` would force a `Strand::into_string`
			// heap allocation per key and then re-convert every key
			// back to `Strand` inside `From<BTreeMap<String, Value>>`.
			let mut map = BTreeMap::new();
			let mut iter = entries.into_iter();
			while let Some(entry) = iter.next() {
				match convert_static_expr_at(entry.value, depth + 1) {
					Ok(v) => {
						map.insert(entry.key, v);
					}
					Err(e) => {
						discard_expr_trees(iter.map(|e| e.value).collect());
						return Err(e);
					}
				}
			}
			Ok(SurRecordIdKey::Object(SurObject::from(map)))
		}
		RecordIdKeyLit::Generate(_) => Err(resolver_error(
			"Generated RecordId keys (rand(), ulid(), uuid()) are not supported in GraphQL inputs",
		)),
		RecordIdKeyLit::Range(_) => {
			Err(resolver_error("RecordId key ranges are not supported in GraphQL"))
		}
	}
}

/// Convert a static Expr to Value
/// Only works for static literals (no parameters, idioms, function calls, etc.)
#[cfg(test)]
fn convert_static_expr(expr: Expr) -> Result<SurValue, GraphqlError> {
	convert_static_expr_at(expr, 1)
}

fn convert_static_expr_at(expr: Expr, depth: usize) -> Result<SurValue, GraphqlError> {
	if depth > crate::val::MAX_VALUE_DEPTH {
		discard_expr_trees(vec![expr]);
		return Err(value_too_deep());
	}
	if let Expr::Literal(lit) = expr {
		match lit {
			Literal::RecordId(record_id_lit) => {
				let key = convert_static_record_id_key_at(record_id_lit.key, depth + 1)?;
				Ok(SurValue::RecordId(SurRecordId {
					table: record_id_lit.table,
					key,
				}))
			}
			Literal::Array(exprs) => {
				let mut vals = Vec::with_capacity(exprs.len());
				let mut iter = exprs.into_iter();
				while let Some(item) = iter.next() {
					match convert_static_expr_at(item, depth + 1) {
						Ok(v) => vals.push(v),
						Err(e) => {
							discard_expr_trees(iter.collect());
							return Err(e);
						}
					}
				}
				Ok(SurValue::Array(SurArray(vals)))
			}
			Literal::Set(exprs) => {
				let mut vals = Vec::with_capacity(exprs.len());
				let mut iter = exprs.into_iter();
				while let Some(item) = iter.next() {
					match convert_static_expr_at(item, depth + 1) {
						Ok(v) => vals.push(v),
						Err(e) => {
							discard_expr_trees(iter.collect());
							return Err(e);
						}
					}
				}
				Ok(SurValue::Set(SurSet::from(vals)))
			}
			Literal::Object(entries) => {
				// See `convert_static_record_id_key_at` for why the
				// accumulator is `BTreeMap<Strand, _>` rather than
				// `BTreeMap<String, _>`.
				let mut map = BTreeMap::new();
				let mut iter = entries.into_iter();
				while let Some(entry) = iter.next() {
					match convert_static_expr_at(entry.value, depth + 1) {
						Ok(v) => {
							map.insert(entry.key, v);
						}
						Err(e) => {
							discard_expr_trees(iter.map(|e| e.value).collect());
							return Err(e);
						}
					}
				}
				Ok(SurValue::Object(SurObject::from(map)))
			}
			scalar_lit @ (Literal::None
			| Literal::Null
			| Literal::UnboundedRange
			| Literal::Bool(_)
			| Literal::Float(_)
			| Literal::Integer(_)
			| Literal::Decimal(_)
			| Literal::BigDecimal(_)
			| Literal::String(_)
			| Literal::Bytes(_)
			| Literal::Regex(_)
			| Literal::Duration(_)
			| Literal::Datetime(_)
			| Literal::Uuid(_)
			| Literal::Geometry(_)
			| Literal::File(_)
			| Literal::I8(_)
			| Literal::U8(_)
			| Literal::I16(_)
			| Literal::U16(_)
			| Literal::I32(_)
			| Literal::U32(_)
			| Literal::U64(_)
			| Literal::F16(_)
			| Literal::F32(_)
			| Literal::Date(_)
			| Literal::Time(_)
			| Literal::Timestamp(_)
			| Literal::Interval(_)) => convert_scalar_literal(scalar_lit),
		}
	} else if let Expr::Table(t) = expr {
		Ok(SurValue::Table(t))
	} else {
		discard_expr_trees(vec![expr]);
		Err(resolver_error("Only literal values are supported in GraphQL inputs"))
	}
}

/// Convert a non-container static [`Literal`] to [`SurValue`]. Outlined so the
/// recursive container walk in [`convert_static_expr_at`] keeps a compact stack
/// frame even in unoptimised debug builds.
#[inline(never)]
fn convert_scalar_literal(lit: Literal) -> Result<SurValue, GraphqlError> {
	match lit {
		Literal::None => Ok(SurValue::None),
		Literal::Null => Ok(SurValue::Null),
		Literal::Bool(b) => Ok(SurValue::Bool(b)),
		Literal::Float(f) => Ok(SurValue::Number(SurNumber::Float(f))),
		Literal::Integer(i) => Ok(SurValue::Number(SurNumber::Int(i))),
		Literal::Decimal(d) => Ok(SurValue::Number(SurNumber::Decimal(d))),
		Literal::BigDecimal(d) => Ok(SurValue::Number(SurNumber::BigDecimal(d))),
		Literal::I8(v) => Ok(SurValue::Number(SurNumber::I8(v))),
		Literal::I16(v) => Ok(SurValue::Number(SurNumber::I16(v))),
		Literal::I32(v) => Ok(SurValue::Number(SurNumber::I32(v))),
		Literal::U8(v) => Ok(SurValue::Number(SurNumber::U8(v))),
		Literal::U16(v) => Ok(SurValue::Number(SurNumber::U16(v))),
		Literal::U32(v) => Ok(SurValue::Number(SurNumber::U32(v))),
		Literal::U64(v) => Ok(SurValue::Number(SurNumber::U64(v))),
		Literal::F16(v) => Ok(SurValue::Number(SurNumber::F16(v))),
		Literal::F32(v) => Ok(SurValue::Number(SurNumber::F32(v))),
		Literal::String(s) => Ok(SurValue::String(s)),
		Literal::Bytes(b) => Ok(SurValue::Bytes(b)),
		Literal::Regex(r) => Ok(SurValue::Regex(r)),
		Literal::Duration(d) => Ok(SurValue::Duration(d)),
		Literal::Datetime(dt) => Ok(SurValue::Datetime(dt)),
		Literal::Date(v) => Ok(SurValue::Date(v)),
		Literal::Time(v) => Ok(SurValue::Time(v)),
		Literal::Timestamp(v) => Ok(SurValue::Timestamp(v)),
		Literal::Interval(v) => Ok(SurValue::Interval(v)),
		Literal::Uuid(u) => Ok(SurValue::Uuid(u)),
		Literal::Geometry(g) => Ok(SurValue::Geometry(g)),
		Literal::File(f) => Ok(SurValue::File(f)),
		Literal::UnboundedRange => {
			Err(resolver_error("Unbounded ranges are not supported in GraphQL"))
		}
		Literal::RecordId(_) | Literal::Array(_) | Literal::Set(_) | Literal::Object(_) => {
			Err(resolver_error("Container literals are not valid scalar literals"))
		}
	}
}

fn gql_int_input<T>(
	val: &GraphqlValue,
	kind: Kind,
	lit_extract: impl FnOnce(Literal) -> Option<T>,
	wrap: impl FnOnce(T) -> SurNumber,
) -> Result<SurValue, GraphqlError>
where
	T: TryFrom<i64> + TryFrom<u64>,
{
	use crate::syn;
	if let GraphqlValue::Number(n) = val {
		if let Some(v) = n
			.as_i64()
			.and_then(|i| T::try_from(i).ok())
			.or_else(|| n.as_u64().and_then(|u| T::try_from(u).ok()))
		{
			Ok(SurValue::Number(wrap(v)))
		} else {
			Err(type_error(kind, val))
		}
	} else if let GraphqlValue::String(s) = val {
		let Expr::Literal(lit) = syn::expr(s)? else {
			return Err(type_error(kind, val));
		};
		if let Literal::Integer(i) = lit {
			let v = T::try_from(i).map_err(|_| type_error(kind, val))?;
			Ok(SurValue::Number(wrap(v)))
		} else if let Some(v) = lit_extract(lit) {
			Ok(SurValue::Number(wrap(v)))
		} else {
			Err(type_error(kind, val))
		}
	} else {
		Err(type_error(kind, val))
	}
}

/// Convert a GraphQL input value to a SurrealDB value, guided by the expected [`Kind`].
///
/// This is the reverse of [`sql_value_to_graphql_value`]: it takes a GraphQL input
/// value (from a query argument, filter, or mutation input) and converts it to
/// the appropriate SurrealDB value type.  The `kind` parameter tells the function
/// what type to expect, enabling proper parsing of strings as datetimes, record
/// IDs, durations, etc.
///
/// For `Kind::Any`, strings are tried as datetime, duration and uuid, and are texts
/// otherwise.  For `Kind::Either`, each constituent kind is tried in turn until one
/// succeeds.  A value of an enum may arrive as a string, which is how a variable
/// carries it.
pub(crate) fn graphql_to_sql_kind(
	val: &GraphqlValue,
	kind: Kind,
) -> Result<SurValue, GraphqlError> {
	let out = graphql_to_sql_kind_at(val, kind, 1)?;
	if let Err(e) = crate::val::check_value_depth(&out) {
		crate::val::discard_value(out);
		return Err(e.into());
	}
	Ok(out)
}

fn graphql_to_sql_kind_at(
	val: &GraphqlValue,
	kind: Kind,
	depth: usize,
) -> Result<SurValue, GraphqlError> {
	if depth > crate::val::MAX_VALUE_DEPTH {
		return Err(value_too_deep());
	}
	match kind {
		Kind::Any | Kind::Named(_) => match val {
			GraphqlValue::Object(o) => {
				let mut out = BTreeMap::new();
				for (k, v) in o {
					out.insert(k.to_string(), graphql_to_sql_kind_at(v, Kind::Any, depth + 1)?);
				}
				Ok(SurValue::Object(out.into()))
			}
			GraphqlValue::List(l) => {
				let mut out = Vec::with_capacity(l.len());
				for v in l {
					out.push(graphql_to_sql_kind_at(v, Kind::Any, depth + 1)?);
				}
				Ok(out.into())
			}
			GraphqlValue::Null
			| GraphqlValue::Number(_)
			| GraphqlValue::String(_)
			| GraphqlValue::Boolean(_)
			| GraphqlValue::Binary(_)
			| GraphqlValue::Enum(_) => graphql_any_scalar_to_sql(val),
		},
		Kind::Object => {
			if let GraphqlValue::Object(o) = val {
				let mut out = BTreeMap::new();
				for (k, v) in o {
					out.insert(k.to_string(), graphql_to_sql_kind_at(v, Kind::Any, depth + 1)?);
				}
				Ok(SurValue::Object(out.into()))
			} else {
				graphql_object_non_map_to_sql_at(val, kind, depth)
			}
		}
		Kind::Array(ref k, n) => {
			if let GraphqlValue::List(l) = val {
				let mut out = Vec::with_capacity(l.len());
				for v in l {
					out.push(graphql_to_sql_kind_at(v, (**k).clone(), depth + 1)?);
				}
				if let Some(n) = n
					&& out.len() as u64 != n
				{
					return Err(type_error(kind, val));
				}
				Ok(out.into())
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Set(k, n) => set_of(graphql_to_sql_kind_at(val, Kind::Array(k, None), depth)?, n),
		Kind::Record(ts) => graphql_record_to_sql(val, ts),
		Kind::Geometry(ref geo_kinds) => {
			if let GraphqlValue::Object(obj) = val {
				let geometry = graphql_geometry_from_object_at(obj, geo_kinds, depth)?;
				Ok(SurValue::Geometry(geometry))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Either(ks) => graphql_either_to_sql_kind_at(val, ks, depth),
		Kind::Literal(literal) => {
			let base_kind = literal_to_base_kind(&literal);
			let converted = graphql_to_sql_kind_at(val, base_kind, depth)?;
			if literal.validate_value(&converted) {
				Ok(converted)
			} else {
				Err(type_error(Kind::Literal(literal), val))
			}
		}
		Kind::Enum(_) => graphql_scalar_to_sql_kind(val, Kind::String),
		scalar_kind @ (Kind::None
		| Kind::Null
		| Kind::Bool
		| Kind::Bytes
		| Kind::Datetime
		| Kind::Decimal
		| Kind::Duration
		| Kind::Float
		| Kind::Int
		| Kind::Number
		| Kind::String
		| Kind::Uuid
		| Kind::Regex
		| Kind::Table(_)
		| Kind::Function(_, _)
		| Kind::Range
		| Kind::File(_)
		| Kind::I8
		| Kind::U8
		| Kind::I16
		| Kind::U16
		| Kind::I32
		| Kind::U32
		| Kind::U64
		| Kind::F16
		| Kind::F32
		| Kind::Date
		| Kind::Time
		| Kind::Timestamp
		| Kind::Interval
		| Kind::BigDecimal) => graphql_scalar_to_sql_kind(val, scalar_kind),
	}
}

#[inline(never)]
fn graphql_any_scalar_to_sql(val: &GraphqlValue) -> Result<SurValue, GraphqlError> {
	match val {
		GraphqlValue::String(s) => {
			use Kind::*;
			// Detect the temporal/uuid formats the datastore cannot coerce
			// from a plain string, so nested `datetime`/`duration`/`uuid`
			// subfields inside `object`-typed fields still work. These
			// checks are format-guarded and never match a plain string
			// like "9000" or "10:00". Any other string is kept verbatim —
			// GraphQL input strings are data, not embedded SurrealQL, so we
			// must not re-parse them (doing so turned "9000" into the
			// integer 9000 and broke coercion against `TYPE string`).
			any_try_kinds!(val, Datetime, Duration, Uuid);
			Ok(SurValue::String(s.as_str().into()))
		}
		GraphqlValue::Null => Ok(SurValue::Null),
		num @ GraphqlValue::Number(_) => graphql_scalar_to_sql_kind(num, Kind::Number),
		GraphqlValue::Boolean(b) => Ok(SurValue::Bool(*b)),
		bin @ GraphqlValue::Binary(_) => graphql_scalar_to_sql_kind(bin, Kind::Bytes),
		GraphqlValue::Enum(s) => Ok(SurValue::String(s.as_str().into())),
		GraphqlValue::Object(_) | GraphqlValue::List(_) => {
			Err(resolver_error("Container values are not valid scalar values"))
		}
	}
}

#[inline(never)]
fn graphql_object_non_map_to_sql_at(
	val: &GraphqlValue,
	kind: Kind,
	depth: usize,
) -> Result<SurValue, GraphqlError> {
	use crate::syn;
	if let GraphqlValue::String(s) = val {
		let expr: Expr = syn::expr_legacy_strand(s.as_str())?;
		if let Expr::Literal(Literal::Object(o)) = expr {
			// See `convert_static_record_id_key_at` for why the accumulator is
			// `BTreeMap<Strand, _>`.
			let mut map = BTreeMap::new();
			let mut iter = o.into_iter();
			while let Some(entry) = iter.next() {
				match convert_static_expr_at(entry.value, depth + 1) {
					Ok(v) => {
						map.insert(entry.key, v);
					}
					Err(e) => {
						discard_expr_trees(iter.map(|e| e.value).collect());
						return Err(e);
					}
				}
			}
			Ok(SurValue::Object(SurObject::from(map)))
		} else {
			discard_expr_trees(vec![expr]);
			Err(type_error(kind, val))
		}
	} else {
		Err(type_error(kind, val))
	}
}

/// The set of the values in the list `items`, which has `len` of them when it must.
#[inline(never)]
fn set_of(items: SurValue, len: Option<u64>) -> Result<SurValue, GraphqlError> {
	let SurValue::Array(items) = items else {
		return Err(internal_error("a list was read as something else"));
	};
	let set = SurSet::from(items.0);
	if len.is_some_and(|len| set.len() as u64 != len) {
		return Err(resolver_error("The set does not have the number of values it needs"));
	}
	Ok(SurValue::Set(set))
}

#[inline(never)]
fn graphql_record_to_sql(val: &GraphqlValue, ts: Vec<TableName>) -> Result<SurValue, GraphqlError> {
	// Empty `ts` means "any record table" — accept all.
	if let GraphqlValue::String(s) = val
		&& let Some(rid) = ids::parse_exact(s)
		&& (ts.is_empty() || ts.contains(&rid.table))
	{
		Ok(SurValue::RecordId(rid))
	} else {
		Err(type_error(Kind::Record(ts), val))
	}
}

#[inline(never)]
fn graphql_either_to_sql_kind_at(
	val: &GraphqlValue,
	ks: Vec<Kind>,
	depth: usize,
) -> Result<SurValue, GraphqlError> {
	// Parser-built unions are already flat, so only pay the
	// `Kind::either` flatten + de-dupe cost when a nested variant is
	// actually present. Flattening may collapse the union to a single
	// variant; recurse in that case.
	let ks = if ks.iter().any(|k| matches!(k, Kind::Either(_))) {
		let flat = Kind::either(ks);
		let Kind::Either(ks) = flat else {
			return graphql_to_sql_kind_at(val, flat, depth);
		};
		ks
	} else {
		ks
	};
	if let GraphqlValue::String(text) = val
		&& let Some(literal) = literal_meant(&ks, text)
	{
		return Ok(SurValue::String(literal));
	}
	if let GraphqlValue::Enum(name) = val
		&& let Some(literal) = literal_meant(&ks, name)
	{
		return Ok(SurValue::String(literal));
	}
	use Kind::*;

	match val {
		GraphqlValue::Null => {
			if ks.contains(&Kind::None) {
				Ok(SurValue::None)
			} else if ks.contains(&Kind::Null) {
				Ok(SurValue::Null)
			} else {
				Err(type_error(Kind::Either(ks), val))
			}
		}
		num @ GraphqlValue::Number(_) => {
			either_try_kind!(ks, num, depth, AllNumbers);
			Err(type_error(Kind::Either(ks), val))
		}
		string @ GraphqlValue::String(_) => {
			either_try_kinds!(ks, string, depth, Datetime, Duration);
			// Where a text is welcome, a text that looks like a number is a text.
			if !ks.contains(&Kind::String) && !ks.contains(&Kind::Any) {
				either_try_kind!(ks, string, depth, AllNumbers);
			}
			either_try_kinds!(ks, string, depth, Uuid, Record, Array, Any, String);
			either_try_kind!(ks, string, depth, Kind::Object);
			Err(type_error(Kind::Either(ks), val))
		}
		bool @ GraphqlValue::Boolean(_) => {
			either_try_kind!(ks, bool, depth, Kind::Bool);
			Err(type_error(Kind::Either(ks), val))
		}
		GraphqlValue::Binary(_) => {
			Err(resolver_error("binary input for Either is not yet supported"))
		}
		GraphqlValue::Enum(n) => {
			either_try_kind!(ks, &GraphqlValue::String(n.to_string()), depth, Kind::String);
			Err(type_error(Kind::Either(ks), val))
		}
		list @ GraphqlValue::List(_) => {
			either_try_kind!(ks, list, depth, Kind::Array);
			Err(type_error(Kind::Either(ks), val))
		}
		obj @ GraphqlValue::Object(_) => {
			// Try geometry kinds first (geometry inputs are objects)
			for geo_kind in ks.iter().filter(|k| matches!(k, Kind::Geometry(_))).cloned() {
				if let Ok(out) = graphql_to_sql_kind_at(obj, geo_kind, depth) {
					return Ok(out);
				}
			}
			either_try_kind!(ks, obj, depth, Kind::Object);
			Err(type_error(Kind::Either(ks), val))
		}
	}
}

/// Convert a non-container [`Kind`] from a GraphQL input value. Outlined so
/// [`graphql_to_sql_kind_at`] keeps a small stack frame across recursive
/// container levels even in unoptimised debug builds.
#[inline(never)]
fn graphql_scalar_to_sql_kind(val: &GraphqlValue, kind: Kind) -> Result<SurValue, GraphqlError> {
	use crate::syn;
	match kind {
		Kind::None => {
			if let GraphqlValue::Null = val {
				Ok(SurValue::None)
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Null => {
			if let GraphqlValue::Null = val {
				Ok(SurValue::Null)
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Bool => {
			if let GraphqlValue::Boolean(b) = val {
				Ok(SurValue::Bool(*b))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Bytes => {
			if let GraphqlValue::Binary(b) = val {
				Ok(SurValue::Bytes(bytes::Bytes::copy_from_slice(b).into()))
			} else if let GraphqlValue::String(s) = val {
				use base64::Engine;
				let decoded = base64::engine::general_purpose::STANDARD
					.decode(s.as_bytes())
					.map_err(|_| type_error(kind, val))?;
				Ok(SurValue::Bytes(bytes::Bytes::from(decoded).into()))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Date => {
			if let GraphqlValue::String(s) = val
				&& let Ok(v) = s.parse::<surrealdb_types::Date>()
			{
				Ok(SurValue::Date(v.into()))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Time => {
			if let GraphqlValue::String(s) = val
				&& let Ok(v) = s.parse::<surrealdb_types::Time>()
			{
				Ok(SurValue::Time(v.into()))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Timestamp => {
			if let GraphqlValue::String(s) = val
				&& let Ok(v) = s.parse::<surrealdb_types::Timestamp>()
			{
				Ok(SurValue::Timestamp(v.into()))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Interval => {
			if let GraphqlValue::String(s) = val
				&& let Ok(v) = s.parse::<surrealdb_types::Interval>()
			{
				Ok(SurValue::Interval(v.into()))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Datetime => {
			if let GraphqlValue::String(s) = val {
				match syn::datetime(s) {
					Ok(dt) => Ok(SurValue::Datetime(dt.into())),
					Err(_) => Err(type_error(kind, val)),
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::BigDecimal => {
			// A bigdecimal is carried as its exact decimal text, as a decimal is.
			let text = match val {
				GraphqlValue::Number(n) => n.to_string(),
				GraphqlValue::String(s) => s.clone(),
				GraphqlValue::Null
				| GraphqlValue::Boolean(_)
				| GraphqlValue::Binary(_)
				| GraphqlValue::Enum(_)
				| GraphqlValue::List(_)
				| GraphqlValue::Object(_) => return Err(type_error(kind, val)),
			};
			match text.parse::<surrealdb_types::BigDecimal>() {
				Ok(d) => Ok(SurValue::Number(SurNumber::BigDecimal(Box::new(d)))),
				Err(_) => Err(type_error(kind, val)),
			}
		}
		Kind::Decimal => {
			if let GraphqlValue::Number(n) = val {
				if let Some(int) = n.as_i64() {
					Ok(SurValue::Number(SurNumber::Decimal(int.into())))
				} else if let Some(d) = n.as_f64().and_then(Decimal::from_f64) {
					Ok(SurValue::Number(SurNumber::Decimal(d)))
				} else if let Some(uint) = n.as_u64() {
					Ok(SurValue::Number(SurNumber::Decimal(uint.into())))
				} else {
					Err(type_error(kind, val))
				}
			} else if let GraphqlValue::String(s) = val {
				// Decimal values serialize to GraphQL as plain decimal strings
				// (see `sql_value_to_graphql_value`), so accept that format
				// directly before falling back to a SurrealQL decimal literal
				// such as `"1.5dec"`.
				if let Ok(d) = s.parse::<Decimal>() {
					return Ok(SurValue::Number(SurNumber::Decimal(d)));
				}
				let decimal_expr: Expr = syn::expr(s)?;

				if let Expr::Literal(Literal::Decimal(d)) = decimal_expr {
					Ok(SurValue::Number(SurNumber::Decimal(d)))
				} else {
					Err(type_error(kind, val))
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Duration => {
			if let GraphqlValue::String(s) = val {
				match syn::duration(s) {
					Ok(d) => Ok(SurValue::Duration(d.into())),
					Err(_) => Err(type_error(kind, val)),
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Float => {
			if let GraphqlValue::Number(n) = val {
				if let Some(i) = n.as_i64() {
					Ok(SurValue::Number(SurNumber::Float(i as f64)))
				} else if let Some(f) = n.as_f64() {
					Ok(SurValue::Number(SurNumber::Float(f)))
				} else if let Some(uint) = n.as_u64() {
					Ok(SurValue::Number(SurNumber::Float(uint as f64)))
				} else {
					unreachable!("serde_json::Number must be either i64, u64 or f64")
				}
			} else if let GraphqlValue::String(s) = val {
				let float_expr: Expr = syn::expr(s)?;

				if let Expr::Literal(Literal::Float(f)) = float_expr {
					Ok(SurValue::Number(SurNumber::Float(f)))
				} else {
					Err(type_error(kind, val))
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::F16 => {
			let f = if let GraphqlValue::Number(n) = val {
				let num = if let Some(i) = n.as_i64() {
					SurNumber::Int(i)
				} else if let Some(f) = n.as_f64() {
					SurNumber::Float(f)
				} else if let Some(uint) = n.as_u64() {
					SurNumber::U64(uint)
				} else {
					unreachable!("serde_json::Number must be either i64, u64 or f64")
				};
				num.as_f16().ok_or_else(|| type_error(kind, val))?
			} else if let GraphqlValue::String(s) = val {
				let float_expr: Expr = syn::expr(s)?;
				if let Expr::Literal(Literal::F16(f)) = float_expr {
					f
				} else if let Expr::Literal(Literal::Float(f)) = float_expr {
					SurNumber::Float(f).as_f16().ok_or_else(|| type_error(kind, val))?
				} else {
					return Err(type_error(kind, val));
				}
			} else {
				return Err(type_error(kind, val));
			};
			Ok(SurValue::Number(SurNumber::F16(f)))
		}
		Kind::F32 => {
			let f = if let GraphqlValue::Number(n) = val {
				let num = if let Some(i) = n.as_i64() {
					SurNumber::Int(i)
				} else if let Some(f) = n.as_f64() {
					SurNumber::Float(f)
				} else if let Some(uint) = n.as_u64() {
					SurNumber::U64(uint)
				} else {
					unreachable!("serde_json::Number must be either i64, u64 or f64")
				};
				num.as_f32().ok_or_else(|| type_error(kind, val))?
			} else if let GraphqlValue::String(s) = val {
				let float_expr: Expr = syn::expr(s)?;
				if let Expr::Literal(Literal::F32(f)) = float_expr {
					f
				} else if let Expr::Literal(Literal::Float(f)) = float_expr {
					SurNumber::Float(f).as_f32().ok_or_else(|| type_error(kind, val))?
				} else {
					return Err(type_error(kind, val));
				}
			} else {
				return Err(type_error(kind, val));
			};
			Ok(SurValue::Number(SurNumber::F32(f)))
		}
		Kind::I8 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::I8(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::I8,
		),
		Kind::I16 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::I16(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::I16,
		),
		Kind::I32 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::I32(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::I32,
		),
		Kind::Int => gql_int_input(val, kind, |_| None, SurNumber::Int),
		Kind::U8 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::U8(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::U8,
		),
		Kind::U16 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::U16(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::U16,
		),
		Kind::U32 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::U32(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::U32,
		),
		Kind::U64 => gql_int_input(
			val,
			kind,
			|l| {
				if let Literal::U64(v) = l {
					Some(v)
				} else {
					None
				}
			},
			SurNumber::U64,
		),
		Kind::Number => {
			if let GraphqlValue::Number(n) = val {
				if let Some(i) = n.as_i64() {
					Ok(SurValue::Number(SurNumber::Int(i)))
				} else if let Some(f) = n.as_f64() {
					Ok(SurValue::Number(SurNumber::Float(f)))
				} else if let Some(uint) = n.as_u64() {
					Ok(SurValue::Number(SurNumber::Decimal(uint.into())))
				} else {
					unreachable!("serde_json::Number must be either i64, u64 or f64")
				}
			} else if let GraphqlValue::String(s) = val {
				let number_expr: Expr = syn::expr(s)?;

				if let Expr::Literal(Literal::Integer(i)) = number_expr {
					Ok(SurValue::Number(SurNumber::Int(i)))
				} else if let Expr::Literal(Literal::Float(f)) = number_expr {
					Ok(SurValue::Number(SurNumber::Float(f)))
				} else if let Expr::Literal(Literal::Decimal(d)) = number_expr {
					Ok(SurValue::Number(SurNumber::Decimal(d)))
				} else if let Expr::Literal(Literal::I8(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::I8(v)))
				} else if let Expr::Literal(Literal::I16(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::I16(v)))
				} else if let Expr::Literal(Literal::I32(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::I32(v)))
				} else if let Expr::Literal(Literal::U8(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::U8(v)))
				} else if let Expr::Literal(Literal::U16(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::U16(v)))
				} else if let Expr::Literal(Literal::U32(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::U32(v)))
				} else if let Expr::Literal(Literal::U64(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::U64(v)))
				} else if let Expr::Literal(Literal::F16(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::F16(v)))
				} else if let Expr::Literal(Literal::F32(v)) = number_expr {
					Ok(SurValue::Number(SurNumber::F32(v)))
				} else {
					Err(type_error(kind, val))
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::String => {
			if let GraphqlValue::String(s) = val {
				Ok(SurValue::String(s.as_str().into()))
			} else if let GraphqlValue::Enum(s) = val {
				Ok(SurValue::String(s.as_str().into()))
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Uuid => {
			if let GraphqlValue::String(s) = val {
				match s.parse::<uuid::Uuid>() {
					Ok(u) => Ok(SurValue::Uuid(u.into())),
					Err(_) => Err(type_error(kind, val)),
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Table(ref ts) => {
			if let GraphqlValue::String(s) = val {
				match ts.is_empty() || ts.contains(&s.as_str().into()) {
					true => Ok(SurValue::Table(TableName::new(s.clone()))),
					false => Err(type_error(kind, val)),
				}
			} else {
				Err(type_error(kind, val))
			}
		}
		Kind::Function(_, _) => Err(resolver_error("Functions are not yet supported")),
		Kind::Range => Err(resolver_error("Ranges are not yet supported")),
		Kind::Regex => Err(resolver_error("Regexes are not yet supported")),
		Kind::File(_) => Err(resolver_error("Files are not yet supported")),
		Kind::Any
		| Kind::Named(_)
		| Kind::Object
		| Kind::Array(_, _)
		| Kind::Set(_, _)
		| Kind::Record(_)
		| Kind::Geometry(_)
		| Kind::Either(_)
		| Kind::Literal(_)
		| Kind::Enum(_) => Err(resolver_error("Composite kinds are not valid scalar kinds")),
	}
}

/// The text literal among `kinds` that a client means with `text`: the one the enum value `text`
/// stands for, or `text` itself where the kinds make no enum.
fn literal_meant(kinds: &[Kind], text: &str) -> Option<Strand> {
	let (kind, _) = simplify(&Kind::Either(kinds.to_vec()));
	if let Some(literals) = enum_literals(&kind) {
		let index = naming::literal_enum_values(&literals).iter().position(|name| name == text);
		if let Some(index) = index {
			return Some(literals[index].into());
		}
	}
	kinds.iter().find_map(|kind| {
		if let Kind::Literal(KindLiteral::String(literal)) = kind
			&& literal.as_str() == text
		{
			Some(literal.clone())
		} else {
			None
		}
	})
}

// ---------------------------------------------------------------------------
// Geometry support: helpers, type registration, and conversion
// ---------------------------------------------------------------------------

/// Map a `GeometryKind` to the corresponding GraphQL output Object type name.
fn geometry_kind_to_graphql_type_name(kind: &GeometryKind) -> &'static str {
	match kind {
		GeometryKind::Point => "GeometryPoint",
		GeometryKind::Line => "GeometryLineString",
		GeometryKind::Polygon => "GeometryPolygon",
		GeometryKind::MultiPoint => "GeometryMultiPoint",
		GeometryKind::MultiLine => "GeometryMultiLineString",
		GeometryKind::MultiPolygon => "GeometryMultiPolygon",
		GeometryKind::Collection => "GeometryCollection",
	}
}

/// Map a `GeometryKind` to the corresponding GraphQL InputObject type name.
fn geometry_kind_to_graphql_input_type_name(kind: &GeometryKind) -> &'static str {
	match kind {
		GeometryKind::Point => "GeometryPointInput",
		GeometryKind::Line => "GeometryLineStringInput",
		GeometryKind::Polygon => "GeometryPolygonInput",
		GeometryKind::MultiPoint => "GeometryMultiPointInput",
		GeometryKind::MultiLine => "GeometryMultiLineStringInput",
		GeometryKind::MultiPolygon => "GeometryMultiPolygonInput",
		GeometryKind::Collection => "GeometryCollectionInput",
	}
}

/// Map a `Geometry` value to the GraphQL Object type name for that variant.
fn geometry_graphql_type_name(g: &SurGeometry) -> &'static str {
	match g {
		SurGeometry::Point(_) => "GeometryPoint",
		SurGeometry::Line(_) => "GeometryLineString",
		SurGeometry::Polygon(_) => "GeometryPolygon",
		SurGeometry::MultiPoint(_) => "GeometryMultiPoint",
		SurGeometry::MultiLine(_) => "GeometryMultiLineString",
		SurGeometry::MultiPolygon(_) => "GeometryMultiPolygon",
		SurGeometry::Collection(_) => "GeometryCollection",
	}
}

/// Build a geometry Object type for variants that have `coordinates`.
///
/// Creates an Object type with:
/// - `type: GeometryType!` (fixed enum value)
/// - `coordinates: JSON!` — exposed as the `JSON` scalar rather than a deeply nested
///   `[[[[Float!]!]!]!]!` chain. The latter exceeds the standard 7-level introspection `ofType`
///   chain (the spec's canonical introspection query stops at 7), which causes strict clients such
///   as Postman to fail schema validation as soon as any field is typed `geometry`. Returning
///   `JSON` keeps the value shape (nested arrays of numbers) intact at runtime while keeping the
///   introspection chain at a single hop.
fn make_geometry_object_type(obj_name: &str, geojson_type: &'static str) -> Object {
	let coords_ty = TypeRef::named_nn("JSON");
	Object::new(obj_name).field(geometry_type_field(geojson_type)).field(known_field(
		"coordinates",
		coords_ty,
		|ctx| {
			let coords = expect_parent::<SurGeometry>(ctx)?.as_coordinates();
			Ok(Some(Answer::Plain(sql_value_to_graphql_value(coords)?)))
		},
	))
}

/// The field that names the shape of a geometry.
fn geometry_type_field(geojson_type: &'static str) -> Field {
	known_field("type", TypeRef::named_nn("GeometryType"), move |_| {
		Ok(Some(Answer::Plain(GraphqlValue::Enum(Name::new(geojson_type)))))
	})
}

/// A geometry as the value of a field. `tagged` when the type of the field leaves open which shape
/// it is.
pub(crate) fn geometry_answer(geometry: SurGeometry, tagged: bool) -> Answer {
	let type_name = tagged.then(|| geometry_graphql_type_name(&geometry).to_owned());
	Answer::Thing(Arc::new(geometry), type_name)
}

/// Build the `GeometryCollection` Object type, which uses `geometries` instead
/// of `coordinates`.
fn make_geometry_collection_type() -> Object {
	Object::new("GeometryCollection").field(geometry_type_field("GeometryCollection")).field(
		known_field("geometries", TypeRef::named_nn_list_nn("Geometry"), |ctx| {
			if let SurGeometry::Collection(geometries) = expect_parent(ctx)? {
				Ok(Some(Answer::List(
					geometries.iter().map(|g| geometry_answer(g.clone(), true)).collect(),
				)))
			} else {
				Err(internal_error("Expected GeometryCollection value"))
			}
		}),
	)
}

/// Register all geometry-related types into the types list and return types
/// that must be registered directly on the Schema builder (enum, union).
///
/// Types registered into `types` vec:
/// - Object types: `GeometryPoint`, `GeometryLineString`, `GeometryPolygon`, `GeometryMultiPoint`,
///   `GeometryMultiLineString`, `GeometryMultiPolygon`, `GeometryCollection`
///
/// Types that need `schema.register()`:
/// - Enum: `GeometryType`
/// - Union: `Geometry`
/// - InputObject types for each variant + unified `GeometryInput`
pub(crate) fn register_geometry_types(types: &mut Vec<Type>) {
	// GeometryType enum
	types.push(Type::Enum(
		Enum::new("GeometryType")
			.description("GeoJSON geometry type discriminator")
			.item("Point")
			.item("LineString")
			.item("Polygon")
			.item("MultiPoint")
			.item("MultiLineString")
			.item("MultiPolygon")
			.item("GeometryCollection"),
	));

	// Per-variant output Object types. `coordinates` is exposed as a `JSON` scalar
	// regardless of variant — see `make_geometry_object_type` for the rationale
	// (avoiding the 7-level introspection `ofType` chain limit).
	types.push(Type::Object(make_geometry_object_type("GeometryPoint", "Point")));
	types.push(Type::Object(make_geometry_object_type("GeometryLineString", "LineString")));
	types.push(Type::Object(make_geometry_object_type("GeometryPolygon", "Polygon")));
	types.push(Type::Object(make_geometry_object_type("GeometryMultiPoint", "MultiPoint")));
	types.push(Type::Object(make_geometry_object_type(
		"GeometryMultiLineString",
		"MultiLineString",
	)));
	types.push(Type::Object(make_geometry_object_type("GeometryMultiPolygon", "MultiPolygon")));
	types.push(Type::Object(make_geometry_collection_type()));

	// Geometry union (covers all variants)
	types.push(Type::Union(
		Union::new("Geometry")
			.description("A GeoJSON geometry – one of Point, LineString, Polygon, MultiPoint, MultiLineString, MultiPolygon, or GeometryCollection")
			.possible_type("GeometryPoint")
			.possible_type("GeometryLineString")
			.possible_type("GeometryPolygon")
			.possible_type("GeometryMultiPoint")
			.possible_type("GeometryMultiLineString")
			.possible_type("GeometryMultiPolygon")
			.possible_type("GeometryCollection"),
	));

	// Per-variant InputObject types. `coordinates` is `JSON!` rather than a deeply
	// nested float array to keep introspection within the standard 7-level chain
	// limit. The runtime parser (`graphql_coords_to_sur_value`) still walks nested
	// arrays of numbers from the JSON value, so the wire format is unchanged.
	let json_nn = || TypeRef::named_nn("JSON");
	types.push(Type::InputObject(
		InputObject::new("GeometryPointInput")
			.description("GeoJSON Point input – coordinates is [lng, lat]")
			.field(InputValue::new("coordinates", json_nn())),
	));
	types.push(Type::InputObject(
		InputObject::new("GeometryLineStringInput")
			.description("GeoJSON LineString input")
			.field(InputValue::new("coordinates", json_nn())),
	));
	types.push(Type::InputObject(
		InputObject::new("GeometryPolygonInput")
			.description("GeoJSON Polygon input")
			.field(InputValue::new("coordinates", json_nn())),
	));
	types.push(Type::InputObject(
		InputObject::new("GeometryMultiPointInput")
			.description("GeoJSON MultiPoint input")
			.field(InputValue::new("coordinates", json_nn())),
	));
	types.push(Type::InputObject(
		InputObject::new("GeometryMultiLineStringInput")
			.description("GeoJSON MultiLineString input")
			.field(InputValue::new("coordinates", json_nn())),
	));
	types.push(Type::InputObject(
		InputObject::new("GeometryMultiPolygonInput")
			.description("GeoJSON MultiPolygon input")
			.field(InputValue::new("coordinates", json_nn())),
	));
	types.push(Type::InputObject(
		InputObject::new("GeometryCollectionInput")
			.description("GeoJSON GeometryCollection input")
			.field(InputValue::new("geometries", TypeRef::named_nn_list_nn("GeometryInput"))),
	));

	// Unified GeometryInput (for fields typed as `geometry` without specific variant)
	types.push(Type::InputObject(
		InputObject::new("GeometryInput")
			.description(
				"Generic GeoJSON geometry input. Use `type` to select the variant, \
				 `coordinates` for coordinate-based types, `geometries` for GeometryCollection.",
			)
			.field(InputValue::new("type", TypeRef::named_nn("GeometryType")))
			.field(InputValue::new("coordinates", TypeRef::named("JSON")))
			.field(InputValue::new("geometries", TypeRef::named_list("GeometryInput"))),
	));
}

/// Maximum coordinate array nesting depth (`MultiPolygon` uses 4 levels:
/// `[[[[lng, lat], ...], ...], ...]`).
const MAX_GEOMETRY_COORD_DEPTH: usize = 8;

/// Convert a GraphQL coordinate value (nested arrays of numbers) to a SurrealDB
/// `Value` suitable for `Geometry::array_to_*` helpers.
fn graphql_coords_to_sur_value(val: &GraphqlValue) -> Result<SurValue, GraphqlError> {
	graphql_coords_to_sur_value_at(val, 0)
}

fn graphql_coords_to_sur_value_at(
	val: &GraphqlValue,
	depth: usize,
) -> Result<SurValue, GraphqlError> {
	if depth > MAX_GEOMETRY_COORD_DEPTH {
		return Err(resolver_error("Geometry coordinates are nested too deeply"));
	}
	if let GraphqlValue::Number(n) = val {
		let f = n
			.as_f64()
			.ok_or_else(|| resolver_error("Invalid coordinate: expected finite number"))?;
		Ok(SurValue::Number(SurNumber::Float(f)))
	} else if let GraphqlValue::List(items) = val {
		let vals: Result<Vec<SurValue>, GraphqlError> =
			items.iter().map(|item| graphql_coords_to_sur_value_at(item, depth + 1)).collect();
		Ok(vals?.into())
	} else {
		Err(resolver_error("Expected number or array in geometry coordinates"))
	}
}

/// Convert a GraphQL geometry input Object (GeoJSON format) to a SurrealDB
/// `Geometry` value.
///
/// For typed inputs (e.g. `GeometryPointInput`), the `type` field is optional
/// and the variant is inferred from `expected_kind`. For the unified
/// `GeometryInput`, the `type` field is required.
fn graphql_geometry_from_object_at(
	obj: &IndexMap<Name, GraphqlValue>,
	expected_kind: &[GeometryKind],
	depth: usize,
) -> Result<SurGeometry, GraphqlError> {
	if depth > crate::val::MAX_VALUE_DEPTH {
		return Err(value_too_deep());
	}
	// Determine the geometry type: from explicit `type` field or from expected_kind
	let geo_type: &str = if let Some(ty) = obj.get("type") {
		if let GraphqlValue::Enum(s) = ty {
			s.as_str()
		} else if let GraphqlValue::String(s) = ty {
			s.as_str()
		} else {
			return Err(resolver_error("Geometry 'type' must be a GeometryType enum value"));
		}
	} else if expected_kind.len() == 1 {
		// Infer from the single expected kind
		match &expected_kind[0] {
			GeometryKind::Point => "Point",
			GeometryKind::Line => "LineString",
			GeometryKind::Polygon => "Polygon",
			GeometryKind::MultiPoint => "MultiPoint",
			GeometryKind::MultiLine => "MultiLineString",
			GeometryKind::MultiPolygon => "MultiPolygon",
			GeometryKind::Collection => "GeometryCollection",
		}
	} else {
		return Err(resolver_error(
			"Geometry input must include a 'type' field when multiple geometry types are allowed",
		));
	};

	// Validate that the type is allowed by the expected kinds
	if !expected_kind.is_empty() {
		let kind = match geo_type {
			"Point" => GeometryKind::Point,
			"LineString" => GeometryKind::Line,
			"Polygon" => GeometryKind::Polygon,
			"MultiPoint" => GeometryKind::MultiPoint,
			"MultiLineString" => GeometryKind::MultiLine,
			"MultiPolygon" => GeometryKind::MultiPolygon,
			"GeometryCollection" => GeometryKind::Collection,
			other => return Err(resolver_error(format!("Unknown geometry type: {other}"))),
		};
		if !expected_kind.contains(&kind) {
			return Err(resolver_error(format!(
				"Geometry type '{geo_type}' is not allowed here; expected one of: {}",
				expected_kind
					.iter()
					.map(|k| geometry_kind_to_graphql_type_name(k))
					.collect::<Vec<_>>()
					.join(", ")
			)));
		}
	}

	// Parse based on type
	match geo_type {
		"Point" => {
			let coords = obj
				.get("coordinates")
				.ok_or_else(|| resolver_error("Point requires 'coordinates' field"))?;
			let sur_coords = graphql_coords_to_sur_value(coords)?;
			SurGeometry::array_to_point(&sur_coords)
				.map(SurGeometry::Point)
				.ok_or_else(|| resolver_error("Invalid Point coordinates: expected [lng, lat]"))
		}
		"LineString" => {
			let coords = obj
				.get("coordinates")
				.ok_or_else(|| resolver_error("LineString requires 'coordinates' field"))?;
			let sur_coords = graphql_coords_to_sur_value(coords)?;
			SurGeometry::array_to_line(&sur_coords).map(SurGeometry::Line).ok_or_else(|| {
				resolver_error("Invalid LineString coordinates: expected [[lng, lat], ...]")
			})
		}
		"Polygon" => {
			let coords = obj
				.get("coordinates")
				.ok_or_else(|| resolver_error("Polygon requires 'coordinates' field"))?;
			let sur_coords = graphql_coords_to_sur_value(coords)?;
			SurGeometry::array_to_polygon(&sur_coords).map(SurGeometry::Polygon).ok_or_else(|| {
				resolver_error("Invalid Polygon coordinates: expected [[[lng, lat], ...], ...]")
			})
		}
		"MultiPoint" => {
			let coords = obj
				.get("coordinates")
				.ok_or_else(|| resolver_error("MultiPoint requires 'coordinates' field"))?;
			let sur_coords = graphql_coords_to_sur_value(coords)?;
			SurGeometry::array_to_multipoint(&sur_coords).map(SurGeometry::MultiPoint).ok_or_else(
				|| resolver_error("Invalid MultiPoint coordinates: expected [[lng, lat], ...]"),
			)
		}
		"MultiLineString" => {
			let coords = obj
				.get("coordinates")
				.ok_or_else(|| resolver_error("MultiLineString requires 'coordinates' field"))?;
			let sur_coords = graphql_coords_to_sur_value(coords)?;
			SurGeometry::array_to_multiline(&sur_coords).map(SurGeometry::MultiLine).ok_or_else(
				|| {
					resolver_error(
						"Invalid MultiLineString coordinates: expected [[[lng, lat], ...], ...]",
					)
				},
			)
		}
		"MultiPolygon" => {
			let coords = obj
				.get("coordinates")
				.ok_or_else(|| resolver_error("MultiPolygon requires 'coordinates' field"))?;
			let sur_coords = graphql_coords_to_sur_value(coords)?;
			SurGeometry::array_to_multipolygon(&sur_coords)
				.map(SurGeometry::MultiPolygon)
				.ok_or_else(|| resolver_error("Invalid MultiPolygon coordinates"))
		}
		"GeometryCollection" => {
			let graphql_geometries = obj
				.get("geometries")
				.ok_or_else(|| resolver_error("GeometryCollection requires 'geometries' field"))?;
			let GraphqlValue::List(list) = graphql_geometries else {
				return Err(resolver_error("GeometryCollection 'geometries' must be an array"));
			};
			let mut geometries = Vec::with_capacity(list.len());
			for item in list {
				if let GraphqlValue::Object(sub_obj) = item {
					// Recursively parse each sub-geometry (allow any type)
					geometries.push(graphql_geometry_from_object_at(sub_obj, &[], depth + 1)?);
				} else {
					return Err(resolver_error(
						"Each item in 'geometries' must be a geometry object",
					));
				}
			}
			Ok(SurGeometry::Collection(geometries))
		}
		other => Err(resolver_error(format!("Unknown geometry type: {other}"))),
	}
}

/// Convert a SurrealDB `Geometry` value to a `GraphqlValue::Object` in GeoJSON format.
///
/// Used by `sql_value_to_graphql_value` for geometry values in arrays / nested objects
/// where we cannot use `FieldValue::owned_any`.
pub(crate) fn geometry_to_graphql_object(g: &SurGeometry) -> Result<GraphqlValue, GraphqlError> {
	let mut map = IndexMap::new();
	map.insert(Name::new("type"), GraphqlValue::Enum(Name::new(g.as_type())));

	if let SurGeometry::Collection(geometries) = g {
		let graphql_geometries: Result<Vec<GraphqlValue>, GraphqlError> =
			geometries.iter().map(geometry_to_graphql_object).collect();
		map.insert(Name::new("geometries"), GraphqlValue::List(graphql_geometries?));
	} else {
		let coords = g.as_coordinates();
		let graphql_coords = sql_value_to_graphql_value(coords)?;
		map.insert(Name::new("coordinates"), graphql_coords);
	}

	Ok(GraphqlValue::Object(map))
}

#[cfg(test)]
mod tests {
	use async_graphql::Number;

	use super::*;

	#[test]
	fn a_named_type_maps_as_its_body() {
		let mood = Kind::Either(vec![
			Kind::Literal(KindLiteral::String("sad".into())),
			Kind::Literal(KindLiteral::String("ok".into())),
		]);
		let named = |name: &str| Kind::Named(name.into());
		let types: HashMap<String, Kind> = [
			("mood".to_owned(), mood.clone()),
			("feeling".to_owned(), named("mood")),
			("maybe_mood".to_owned(), Kind::Either(vec![Kind::None, Kind::Null, named("mood")])),
			("small".to_owned(), Kind::Int),
		]
		.into_iter()
		.collect();
		// An alias of a union is the union; a domain that may be empty is the union beside NONE
		// and NULL, merged into one union.
		assert_eq!(resolve_named_kinds(&named("feeling"), &types), mood);
		let Kind::Either(members) = resolve_named_kinds(&named("maybe_mood"), &types) else {
			panic!("a domain of a union resolves to a union");
		};
		assert_eq!(members.len(), 4);
		assert_eq!(
			resolve_named_kinds(&Kind::Array(Box::new(named("small")), None), &types),
			Kind::Array(Box::new(Kind::Int), None)
		);
		assert_eq!(resolve_named_kinds(&named("unknown"), &types), named("unknown"));

		let mut registry = Registry::new();
		let mut type_of = |name: &str| {
			let scope = TypeScope {
				is_input: false,
				enum_scope: Some("T_f"),
				owner: "field `f` of table `t`",
				object: None,
			};
			let kind = resolve_named_kinds(&named(name), &types);
			kind_to_type(&kind, &mut registry, &scope).unwrap().to_string()
		};
		assert_eq!(type_of("feeling"), "TF!");
		assert_eq!(type_of("maybe_mood"), "TF");
		assert_eq!(type_of("small"), "Int!");
	}

	#[test]
	fn either_flattens_nested_variants() {
		// `Kind::Either` nested inside another `Kind::Either` must still resolve
		// correctly. The parser normally flattens these, but the runtime path
		// must also handle them defensively for programmatically built kinds.
		let kind = Kind::Either(vec![Kind::Either(vec![Kind::Int, Kind::String]), Kind::Bool]);

		let int_val = GraphqlValue::Number(Number::from(7));
		assert_eq!(graphql_to_sql_kind(&int_val, kind.clone()).unwrap(), SurValue::from(7i64));

		let str_val = GraphqlValue::String("hi".to_owned());
		assert_eq!(graphql_to_sql_kind(&str_val, kind.clone()).unwrap(), SurValue::from("hi"));

		let bool_val = GraphqlValue::Boolean(true);
		assert_eq!(graphql_to_sql_kind(&bool_val, kind).unwrap(), SurValue::from(true));
	}

	#[test]
	fn either_collapses_single_variant_after_dedup() {
		// After flattening + de-duplication, an `Either` may collapse to a
		// single variant. The runtime path should recurse and convert against
		// that bare kind rather than failing.
		let kind = Kind::Either(vec![Kind::Int, Kind::Either(vec![Kind::Int, Kind::Int])]);

		let val = GraphqlValue::Number(Number::from(42));
		assert_eq!(graphql_to_sql_kind(&val, kind).unwrap(), SurValue::from(42i64));
	}

	#[test]
	fn decimal_string_round_trips() {
		// `sql_value_to_graphql_value` serializes decimals as plain decimal
		// strings, so `graphql_to_sql_kind` must accept that exact format back —
		// the debug-build scalar validator rejects every decimal field
		// response otherwise. The SurrealQL literal form keeps working.
		let decimal = SurValue::Number(SurNumber::Decimal("19.99".parse().unwrap()));

		let serialized = sql_value_to_graphql_value(decimal.clone()).unwrap();
		assert_eq!(serialized, GraphqlValue::String("19.99".to_owned()));
		assert_eq!(graphql_to_sql_kind(&serialized, Kind::Decimal).unwrap(), decimal);

		let literal = GraphqlValue::String("19.99dec".to_owned());
		assert_eq!(graphql_to_sql_kind(&literal, Kind::Decimal).unwrap(), decimal);
	}

	#[test]
	fn bigdecimal_string_round_trips() {
		let big = SurValue::Number(SurNumber::BigDecimal(Box::new(
			"123456789012345678901234567890.5".parse().unwrap(),
		)));

		let serialized = sql_value_to_graphql_value(big.clone()).unwrap();
		assert_eq!(serialized, GraphqlValue::String("123456789012345678901234567890.5".to_owned()));
		assert_eq!(graphql_to_sql_kind(&serialized, Kind::BigDecimal).unwrap(), big);
	}

	#[test]
	fn u32_and_u64_use_custom_scalars_and_round_trip_full_range() {
		let mut registry = Registry::new();
		let mut type_of = |kind: Kind| {
			let scope = TypeScope {
				is_input: false,
				enum_scope: None,
				owner: "a test",
				object: None,
			};
			kind_to_type(&kind, &mut registry, &scope).unwrap().to_string()
		};
		assert_eq!(type_of(Kind::U32), "U32!");
		assert_eq!(type_of(Kind::U64), "U64!");

		let u32_max = SurValue::Number(SurNumber::U32(u32::MAX));
		let gql_u32 = sql_value_to_graphql_value(u32_max.clone()).unwrap();
		assert_eq!(gql_u32, GraphqlValue::Number(Number::from(u32::MAX)));
		assert_eq!(graphql_to_sql_kind(&gql_u32, Kind::U32).unwrap(), u32_max);

		let u64_max = SurValue::Number(SurNumber::U64(u64::MAX));
		let gql_u64 = sql_value_to_graphql_value(u64_max.clone()).unwrap();
		assert_eq!(gql_u64, GraphqlValue::Number(Number::from(u64::MAX)));
		assert_eq!(graphql_to_sql_kind(&gql_u64, Kind::U64).unwrap(), u64_max);
	}

	#[test]
	fn sanitize_kind_strips_unexposed_record_tables() {
		let mut exposed = Registry::new();
		exposed.set_table_type(TableName::from("public"), "Public".to_owned());

		let secret_only = Kind::Record(vec![TableName::from("secret")]);
		assert_eq!(
			sanitize_kind_for_exposed_tables(secret_only, &exposed),
			Kind::Either(vec![Kind::None, Kind::Record(vec![])]),
		);

		let mixed = Kind::Record(vec![TableName::from("public"), TableName::from("secret")]);
		assert_eq!(
			sanitize_kind_for_exposed_tables(mixed, &exposed),
			Kind::Either(vec![Kind::None, Kind::Record(vec![TableName::from("public")])]),
		);

		let option_secret =
			Kind::Either(vec![Kind::None, Kind::Record(vec![TableName::from("secret")])]);
		assert_eq!(
			sanitize_kind_for_exposed_tables(option_secret, &exposed),
			Kind::Either(vec![Kind::None, Kind::Record(vec![])]),
		);
	}

	#[tokio::test]
	async fn excluded_table_record_references_build_and_do_not_leak_at_runtime() {
		let ds = Datastore::new("memory").await.unwrap();
		let sess = Session::owner().with_ns("test").with_db("test");
		for res in ds
			.execute(
				"
				DEFINE NAMESPACE test;
				DEFINE DATABASE test;
				DEFINE TABLE secret SCHEMAFULL;
				DEFINE FIELD token ON secret TYPE string;
				DEFINE TABLE public SCHEMAFULL;
				DEFINE FIELD title ON public TYPE string;
				DEFINE FIELD secret_ref ON public TYPE option<record<secret>>;
				DEFINE FUNCTION fn::get_secret() -> record<secret> { RETURN secret:1; };
				DEFINE CONFIG GRAPHQL TABLES EXCLUDE secret FUNCTIONS AUTO;
				CREATE secret:1 SET token = 'top-secret';
				CREATE public:1 SET title = 'hello', secret_ref = secret:1;
				",
				&sess,
				None,
			)
			.await
			.unwrap()
		{
			res.result.unwrap();
		}

		let resp = crate::graphql::exec::execute_request(
			&ds,
			&sess,
			"{ public(id: \"1\") { title secret_ref { id } } record(id: \"secret:1\") { id } \
			 fnGetSecret { id } }"
				.to_string(),
			serde_json::Value::Null,
			None,
		)
		.await
		.unwrap();
		assert!(resp.get("errors").is_none(), "unexpected GraphQL errors: {resp}");
		let data = &resp["data"];
		assert_eq!(data["public"]["title"], serde_json::json!("hello"));
		assert_eq!(data["public"]["secret_ref"], serde_json::Value::Null);
		assert_eq!(data["record"], serde_json::Value::Null);
		assert_eq!(data["fnGetSecret"], serde_json::Value::Null);
	}

	#[test]
	fn object_scalar_string_and_value_depth_limits() {
		// Valid shallow object strings (including legacy strand record IDs)
		// continue to parse for both `Kind::Object` and `option<object>`.
		let shallow = GraphqlValue::String("{ tag: 'v1', owner: 'person:alice' }".to_owned());
		let parsed = graphql_to_sql_kind(&shallow, Kind::Object).unwrap();
		let SurValue::Object(ref map) = parsed else {
			panic!("expected Object, got {parsed:?}");
		};
		assert_eq!(map.get("tag"), Some(&SurValue::from("v1")));
		assert_eq!(
			map.get("owner"),
			Some(&SurValue::RecordId(SurRecordId::new("person".into(), "alice".to_owned()))),
		);

		let opt_kind = Kind::Either(vec![Kind::None, Kind::Object]);
		assert_eq!(graphql_to_sql_kind(&shallow, opt_kind.clone()).unwrap(), parsed);

		// Deeply nested `{a:{a:...}}` strings (500 and 65,000 levels) must
		// return a clean error without overflowing even a 2 MiB thread stack,
		// and synthetically deep `Expr` / `GraphqlValue` inputs must also be
		// bounded by `MAX_VALUE_DEPTH` without stack-overflowing on conversion
		// or drop.
		std::thread::Builder::new()
			.stack_size(2 * 1024 * 1024)
			.spawn(move || {
				for depth in [500, 65_000] {
					let payload = GraphqlValue::String(format!(
						"{}1{}",
						"{a:".repeat(depth),
						"}".repeat(depth),
					));
					assert!(
						graphql_to_sql_kind(&payload, Kind::Object).is_err(),
						"expected error for Kind::Object string at depth {depth}"
					);
					assert!(
						graphql_to_sql_kind(&payload, opt_kind.clone()).is_err(),
						"expected error for option<object> string at depth {depth}"
					);
				}

				// Inline GraphqlValue::Object exceeding MAX_VALUE_DEPTH is rejected.
				let over_limit = crate::val::MAX_VALUE_DEPTH + 8;
				let mut gql_obj = GraphqlValue::Number(Number::from(1));
				for _ in 0..over_limit {
					let mut m = IndexMap::new();
					m.insert(Name::new("a"), gql_obj);
					gql_obj = GraphqlValue::Object(m);
				}
				assert!(graphql_to_sql_kind(&gql_obj, Kind::Object).is_err());

				// Synthetically constructed 65,000-deep Expr::Literal(Literal::Object)
				// is rejected by convert_static_expr and torn down iteratively.
				let mut deep_expr = Expr::Literal(Literal::Integer(1));
				for _ in 0..65_000 {
					deep_expr = Expr::Literal(Literal::Object(vec![crate::expr::ObjectEntry {
						key: "a".into(),
						value: deep_expr,
					}]));
				}
				assert!(convert_static_expr(deep_expr).is_err());
			})
			.expect("spawn 2 MiB stack thread")
			.join()
			.expect("object scalar depth checks must not overflow a 2 MiB stack");
	}

	#[tokio::test]
	async fn graphql_object_scalar_string_rejects_deep_nesting_and_accepts_shallow_objects() {
		let ds = Datastore::new("memory").await.unwrap();
		let sess = Session::owner().with_ns("test").with_db("test");
		for res in ds
			.execute(
				"
				DEFINE NAMESPACE test;
				DEFINE DATABASE test;
				DEFINE TABLE item SCHEMAFULL;
				DEFINE FIELD meta ON item TYPE object FLEXIBLE;
				DEFINE FIELD extra ON item TYPE option<object> FLEXIBLE;
				DEFINE FUNCTION fn::inspect($obj: object) -> object { RETURN $obj; };
				DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO;
				",
				&sess,
				None,
			)
			.await
			.unwrap()
		{
			res.result.unwrap();
		}

		// Valid shallow object scalar strings succeed in mutations, queries, and functions.
		let create_resp = crate::graphql::exec::execute_request(
			&ds,
			&sess,
			"mutation($meta: Object!, $extra: Object) { createItem(data: { id: \"1\", meta: $meta, extra: $extra }) { id meta extra } }".to_string(),
			serde_json::json!({
				"meta": "{ count: 2, nested: { ok: true } }",
				"extra": "{ tag: 'alpha' }",
			}),
			None,
		)
		.await
		.unwrap();
		assert!(
			create_resp.get("errors").is_none(),
			"unexpected GraphQL errors for shallow object string: {create_resp}"
		);
		assert_eq!(
			create_resp["data"]["createItem"]["meta"],
			serde_json::json!({ "count": 2, "nested": { "ok": true } })
		);
		assert_eq!(
			create_resp["data"]["createItem"]["extra"],
			serde_json::json!({ "tag": "alpha" })
		);

		let fn_resp = crate::graphql::exec::execute_request(
			&ds,
			&sess,
			"query($obj: Object!) { fnInspect(obj: $obj) }".to_string(),
			serde_json::json!({ "obj": "{ hello: 'world' }" }),
			None,
		)
		.await
		.unwrap();
		assert!(fn_resp.get("errors").is_none(), "unexpected fnInspect errors: {fn_resp}");
		assert_eq!(fn_resp["data"]["fnInspect"], serde_json::json!({ "hello": "world" }));

		// 65,000-level `{a:{a:...}}` string (~260 KB, under the 1 MiB GraphQL body limit)
		// returns a clean GraphQL error in both mutations and function queries without crashing.
		let deep_str = format!("{}1{}", "{a:".repeat(65_000), "}".repeat(65_000));

		let deep_mut_resp = crate::graphql::exec::execute_request(
			&ds,
			&sess,
			"mutation($meta: Object!) { createItem(data: { id: \"deep\", meta: $meta }) { id } }"
				.to_string(),
			serde_json::json!({ "meta": deep_str }),
			None,
		)
		.await
		.unwrap();
		assert!(
			deep_mut_resp
				.get("errors")
				.is_some_and(|e| e.as_array().is_some_and(|a| !a.is_empty())),
			"expected GraphQL errors for deeply nested mutation object string: {deep_mut_resp}"
		);

		let deep_fn_resp = crate::graphql::exec::execute_request(
			&ds,
			&sess,
			"query($obj: Object!) { fnInspect(obj: $obj) }".to_string(),
			serde_json::json!({ "obj": deep_str }),
			None,
		)
		.await
		.unwrap();
		assert!(
			deep_fn_resp.get("errors").is_some_and(|e| e.as_array().is_some_and(|a| !a.is_empty())),
			"expected GraphQL errors for deeply nested fnInspect object string: {deep_fn_resp}"
		);
	}
}
