//! GraphQL table query generation and type construction.
//!
//! This module is responsible for generating the Query root fields and
//! Object types that correspond to each database table exposed via GraphQL.
//!
//! ## Generated Query fields
//!
//! For each table (e.g. `person`), the following Query fields are created:
//!
//! - `people(limit, start, order, filter/where, version)` -- list query returning `[Person!]!`
//! - `person(id, version)` -- single-record fetch returning `Person`
//! - `peopleAggregate(filter, groupBy)` -- counts and statistics
//! - `peopleConnection(first, after, last, before, …)` -- the list in pages, see
//!   [`super::connections`]
//!
//! The generic `node(id)` and `record(id, version)` fields fetch any record by
//! its ID (e.g. `"person:alice"`).
//!
//! ## Generated types
//!
//! For each table, the module generates:
//!
//! - An **Object type** (`Person`) with a field for each defined column, plus an `id` field and any
//!   relation fields.
//! - An **order enum** (`PersonOrderField`) listing sortable fields.
//! - An **order input** (`PersonOrderInput`) for specifying sort criteria. Used by the list query,
//!   the relation list fields and the connections.
//! - A **filter input** (`PersonFilterInput`) with per-field comparison operators.
//!
//! Names are made in [`super::naming`] and handed out by [`super::registry`]. The columns are built
//! and resolved in [`super::columns`].
//!
//! ## Performance: CachedRecord
//!
//! List and get queries issue `SELECT *` and wrap the full result objects in
//! [`CachedRecord`] instances.  Field resolvers then extract values directly
//! from the in-memory cache, eliminating the N+1 query problem.  Record-link
//! fields (`TYPE record<target>`) issue a single additional `SELECT *` on
//! the target and wrap it in a new `CachedRecord`.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{
	Enum, Field, InputObject, InputValue, Object, ResolverContext, SubscriptionField, Type, TypeRef,
};
use async_graphql::{Name, Value as GraphqlValue};
use futures::FutureExt;
use surrealdb_expr::parser::TopLevelExpr;

use super::answers::{self, Answer, Found, expect_parent, known_field};
use super::columns::{self, Column, ObjectShape, Owner, table_label};
use super::defer::Asked;
use super::error::{GraphqlError, resolver_error};
use super::inputs::{input_value, list_items};
use super::kinds::{element, enum_literals, linked_tables, simplify};
use super::registry::{Registry, Table, Tables};
use super::relations::RelationInfo;
use super::schema::{
	NODE_INTERFACE, SchemaContext, TypeScope, filter_type_name, graphql_to_sql_kind, kind_to_type,
	sql_value_to_graphql_value, unwrap_type,
};
use super::{closed, connections, ids, naming};
use crate::catalog::{FieldDefinition, TableDefinition, TableType};
use crate::dbs::Session;
use crate::expr::field::{Field as SelectField, Selector};
use crate::expr::group::{Group, Groups};
use crate::expr::lookup::{Lookup, LookupKind, LookupSubject};
use crate::expr::order::{Order, OrderList, Ordering};
use crate::expr::statements::SelectStatement;
use crate::expr::{
	BinaryOperator, Cond, Dir, Expr, Fields, Function, FunctionCall, Idiom, Kind, Limit, Literal,
	Part, PrefixOperator, Start,
};
use crate::graphql::error::internal_error;
use crate::graphql::utils::{GraphqlValueUtils, execute_statement};
use crate::kvs::Datastore;
use crate::val::{Datetime, Object as SurObject, RecordId, TableName, Value};

/// One filterable relation traversal exposed on a table's filter
/// input. Captures the GraphQL field name (e.g. `sent` or `sentIn`), the
/// relation table to traverse, and the SurrealQL direction. Used by
/// [`binop`] to translate a relation `count` predicate into `count(->rel) <op> N`.
#[derive(Clone, Debug)]
pub(crate) struct RelationFieldInfo {
	pub field_name: String,
	pub relation_table: TableName,
	pub dir: Dir,
}

/// Upper bound on `id: { in: [...] }` list size. Each entry adds one branch to
/// the synthesised `OR` chain, so unbounded lists could expand the query
/// expression past what the SurrealQL executor handles efficiently.
const MAX_ID_IN_LIST: usize = MAX_CONDITIONS;

/// How many conditions a filter has at most.
///
/// The engine turns them into a chain and follows that recursively, so a long one overflows the
/// stack and ends the whole server. The parser of SurrealQL has a limit against that, but a filter
/// never gets there. It also plans a long one for seconds, and no timeout reaches it there.
const MAX_CONDITIONS: usize = 1000;

/// How many conditions the count of a relation stands for.
///
/// It is a query within the query. For each of them the engine goes through the whole statement
/// again before it runs, so many of them take much longer than as many comparisons.
const CONDITIONS_PER_COUNT: usize = 20;

/// The query field that fetches any object by its id. Relay's compiler knows it by this name.
const NODE_FIELD: &str = "node";

/// The fields of the three root types, collected while the schema is built.
#[derive(Default)]
pub(crate) struct Roots {
	pub query: Vec<Field>,
	pub mutation: Vec<Field>,
	pub subscription: Vec<SubscriptionField>,
}

/// A table of the API and its definition.
pub(crate) struct ExposedTable<'a> {
	pub definition: &'a TableDefinition,
	pub table: Arc<Table>,
}

/// `true` when `s` matches the GraphQL `Name` production
/// (`/[_A-Za-z][_0-9A-Za-z]*/`). Used to validate user-supplied aliases.
pub(crate) fn is_valid_graphql_identifier_pub(s: &str) -> bool {
	is_valid_graphql_identifier(s)
}

fn is_valid_graphql_identifier(s: &str) -> bool {
	let mut chars = s.chars();
	let Some(first) = chars.next() else {
		return false;
	};
	if !(first.is_ascii_alphabetic() || first == '_') {
		return false;
	}
	chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A record with its full field data cached from a parent query.
///
/// Field resolvers extract values directly from the cached data without issuing
/// additional database queries, eliminating the N+1 query problem. When a list
/// query fetches `SELECT * FROM table`, the full objects are preserved in
/// `CachedRecord` instances and passed to field resolvers, which simply read
/// from the in-memory data instead of issuing per-field `SELECT VALUE` queries.
///
/// The version of a temporal query goes with the record, so that the links and relations of the
/// record are read as of the same time.
#[derive(Clone, Debug)]
pub(crate) struct CachedRecord {
	pub rid: RecordId,
	pub version: Option<Datetime>,
	/// The full record data. Field resolvers extract values from here
	/// instead of firing individual `SELECT VALUE` queries.
	pub data: SurObject,
}

impl CachedRecord {
	/// The record in a row of a query. `None` for a row without an id, which is what the caller
	/// gets who may not see the id of the record.
	pub(crate) fn new(data: SurObject, version: Option<Datetime>) -> Option<Self> {
		let Some(Value::RecordId(rid)) = data.get("id") else {
			return None;
		};
		Some(Self {
			rid: rid.clone(),
			version,
			data,
		})
	}
}

/// `record` as the value of a field. `tagged` when the type of the field leaves open which table
/// it is of. `None` when the API does not show its table.
pub(crate) fn record_answer(
	record: Arc<CachedRecord>,
	tagged: bool,
	tables: &Tables,
) -> Option<Answer> {
	let table = tables.get(&record.rid.table)?;
	let type_name = tagged.then(|| table.type_name.clone());
	Some(Answer::Thing(record, type_name))
}

/// The records in the rows of a query as the value of a list field.
fn record_list(rows: Vec<SurObject>, version: Option<Datetime>) -> Answer {
	Answer::List(
		rows.into_iter()
			.filter_map(|data| CachedRecord::new(data, version))
			.map(Answer::thing)
			.collect(),
	)
}

/// The table `name` as the schema of the request knows it.
pub(crate) fn table_of<'a>(
	ctx: &ResolverContext<'a>,
	name: &TableName,
) -> Result<&'a Arc<Table>, GraphqlError> {
	Tables::of(ctx)?
		.get(name)
		.ok_or_else(|| internal_error(format!("no table `{name}` in the schema")))
}

// ---------------------------------------------------------------------------
// Query argument parsing helpers
// ---------------------------------------------------------------------------

/// Parse the optional `version` argument from GraphQL query arguments.
/// Expects an ISO 8601 / RFC 3339 datetime string (e.g. `"2024-06-01T00:00:00Z"`).
pub(crate) fn parse_version_arg(
	args: &IndexMap<Name, GraphqlValue>,
) -> Result<Option<Datetime>, GraphqlError> {
	match args.get("version") {
		Some(GraphqlValue::String(s)) => {
			let dt = crate::syn::datetime(s)
				.map_err(|_| resolver_error(format!("Invalid version datetime: {s}")))?;
			Ok(Some(dt.into()))
		}
		Some(GraphqlValue::Null) | None => Ok(None),
		Some(_) => Err(resolver_error("version must be a datetime string")),
	}
}

/// Parse an optional argument that is a number of rows: `limit`, `start`, `first` or `last`.
pub(crate) fn parse_count_arg(
	args: &IndexMap<Name, GraphqlValue>,
	name: &str,
) -> Result<Option<u32>, GraphqlError> {
	let count = match args.get(name) {
		Some(GraphqlValue::Null) | None => return Ok(None),
		Some(value) => value
			.as_i64()
			.ok_or_else(|| resolver_error(format!("`{name}` must be a whole number")))?,
	};
	u32::try_from(count).map(Some).map_err(|_| {
		resolver_error(if count < 0 {
			format!("`{name}` must not be negative")
		} else {
			format!("`{name}` is too large")
		})
	})
}

/// One criterion of an `order` argument.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SortKey {
	pub idiom: Idiom,
	pub ascending: bool,
}

impl SortKey {
	/// By the id of the record, which no two records share.
	pub(crate) fn id() -> Self {
		Self {
			idiom: Idiom::field("id".to_owned()),
			ascending: true,
		}
	}
}

/// Parse the optional `order` argument from GraphQL query arguments.
///
/// The order argument is a linked-list structure:
/// ```graphql
/// { asc: NAME, then: { desc: AGE } }
/// ```
/// Each node has exactly one of `asc` or `desc` (an enum value naming the
/// field) and an optional `then` link to the next ordering criterion.
pub(crate) fn parse_order_arg(
	args: &IndexMap<Name, GraphqlValue>,
	table: &Table,
) -> Result<Vec<SortKey>, GraphqlError> {
	let mut keys = Vec::new();
	let mut current = args.get("order");
	while let Some(GraphqlValue::Object(order)) = current {
		let given = |name: &str| order.get(name).filter(|v| !matches!(v, GraphqlValue::Null));
		let (value, ascending) = match (given("asc"), given("desc")) {
			(Some(_), Some(_)) => {
				return Err(resolver_error("Found both ASC and DESC in order"));
			}
			(Some(value), None) => (Some(value), true),
			(None, Some(value)) => (Some(value), false),
			(None, None) => (None, true),
		};
		if let Some(value) = value {
			let name = enum_name(value)
				.ok_or_else(|| resolver_error("The field to order by must be an enum value"))?;
			keys.push(SortKey {
				idiom: order_idiom(name, &table.columns)
					.ok_or_else(|| resolver_error(format!("Cannot order by `{name}`")))?,
				ascending,
			});
		}
		current = order.get("then");
	}
	Ok(keys)
}

/// What the value `name` of the order enum of a table with `columns` stands for.
fn order_idiom(name: &str, columns: &[Arc<Column>]) -> Option<Idiom> {
	if name == naming::field_enum_value("id") {
		return Some(Idiom::field("id".to_owned()));
	}
	flat_columns(columns)
		.into_iter()
		.find(|flat| naming::field_enum_value(&flat.name) == name)
		.map(|flat| flat.idiom)
}

/// The `ORDER BY` clause for `keys`. `None` when there are none.
pub(crate) fn order_by<'a>(keys: impl IntoIterator<Item = &'a SortKey>) -> Option<Ordering> {
	let orders: Vec<Order> = keys
		.into_iter()
		.map(|key| Order {
			value: key.idiom.clone(),
			direction: key.ascending,
			..Default::default()
		})
		.collect();
	(!orders.is_empty()).then(|| Ordering::Order(OrderList(orders)))
}

/// The name of an enum value. A variable carries it as a string.
fn enum_name(value: &GraphqlValue) -> Option<&str> {
	if let GraphqlValue::Enum(name) = value {
		Some(name.as_str())
	} else if let GraphqlValue::String(name) = value {
		Some(name.as_str())
	} else {
		None
	}
}

/// Parse the optional `filter` and `where` arguments from GraphQL query arguments.
///
/// They mean the same, and where both are given both hold. The value must
/// be a GraphQL input object whose shape matches the generated filter type for
/// the table. A filter that is missing, `null` or empty is no condition.
///
/// # Errors
///
/// When there are more conditions than [`MAX_CONDITIONS`], among others.
pub(crate) fn parse_filter_arg(
	args: &IndexMap<Name, GraphqlValue>,
	table: &Table,
	tables: &Tables,
) -> Result<Option<Expr>, GraphqlError> {
	let mut conds = Vec::new();
	for name in ["filter", "where"] {
		if let Some(filter) = args.get(name) {
			conds.extend(cond_from_filter(filter, &FilterScope::of(table, tables))?);
		}
	}
	let cond = join(&BinaryOperator::And, conds);
	let count = cond.as_ref().map_or(0, count_conditions);
	if count > MAX_CONDITIONS {
		return Err(resolver_error(format!(
			"A filter has at most {MAX_CONDITIONS} conditions, and this one has {count}. Each id \
			 of an `in` is one, and the count of a relation is {CONDITIONS_PER_COUNT}"
		)));
	}
	Ok(cond)
}

/// How many conditions `cond` puts together.
fn count_conditions(cond: &Expr) -> usize {
	let mut count = 0;
	let mut parts = vec![cond];
	while let Some(part) = parts.pop() {
		if let Expr::Binary {
			left,
			op: BinaryOperator::And | BinaryOperator::Or,
			right,
		} = part
		{
			parts.extend([left.as_ref(), right.as_ref()]);
		} else if let Expr::Prefix {
			op: PrefixOperator::Not,
			expr,
		} = part
		{
			parts.push(expr);
		} else if counts_relation(part) {
			count += CONDITIONS_PER_COUNT;
		} else {
			count += 1;
		}
	}
	count
}

/// Whether `cond` compares the count of a relation, as [`binop_for_relation`] writes it.
fn counts_relation(cond: &Expr) -> bool {
	if let Expr::Binary {
		left,
		..
	} = cond
		&& let Expr::FunctionCall(call) = left.as_ref()
	{
		matches!(&call.receiver, Function::Normal(name) if name == "count")
	} else {
		false
	}
}

/// Narrow `stmt` down to what the arguments of a list field ask for.
fn apply_list_args(
	stmt: &mut SelectStatement,
	args: &IndexMap<Name, GraphqlValue>,
	table: &Table,
	tables: &Tables,
) -> Result<(), GraphqlError> {
	stmt.cond = parse_filter_arg(args, table, tables)?.map(Cond);
	stmt.order = order_by(&parse_order_arg(args, table)?);
	stmt.limit = parse_count_arg(args, "limit")?.map(|n| Limit(integer(n)));
	stmt.start = parse_count_arg(args, "start")?.map(|n| Start(integer(n)));
	Ok(())
}

// ---------------------------------------------------------------------------
// Statement and expression builder helpers
// ---------------------------------------------------------------------------

/// `SELECT * FROM <what>` as of `version`.
pub(crate) fn select_all(what: Vec<Expr>, version: Option<Datetime>) -> SelectStatement {
	SelectStatement {
		what,
		fields: Fields::all(),
		only: false,
		version: Expr::Literal(match version {
			Some(dt) => Literal::Datetime(dt),
			None => Literal::None,
		}),
		timeout: Expr::Literal(Literal::None),
		omit: vec![],
		with: None,
		cond: None,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		explain: None,
		tempfiles: false,
		for_update: false,
	}
}

/// `SELECT <keys>`.
pub(crate) fn columns_only<'a>(keys: impl IntoIterator<Item = &'a str>) -> Fields {
	let column = |key: &str| {
		SelectField::Single(Selector {
			expr: Expr::Idiom(Idiom::field(key.to_owned())),
			alias: None,
		})
	};
	Fields::Select(keys.into_iter().map(column).collect())
}

/// Keep the database from computing columns of `tables` that nobody asks for.
///
/// It computes every `COMPUTED` column for a `SELECT *`. So where the request does not mention one,
/// `stmt` names all the others instead. A deferred fragment that mentions it reads it on its own,
/// and what comes before the fragment does not wait for it.
pub(crate) fn skip_unasked<'a>(
	stmt: &mut SelectStatement,
	ctx: &ResolverContext<'_>,
	tables: impl IntoIterator<Item = &'a Table>,
) {
	let Some(asked) = ctx.data_opt::<Asked>() else {
		return;
	};
	let mut keys = BTreeSet::from(["id", "in", "out"]);
	let mut skipped = false;
	for column in tables.into_iter().flat_map(|table| &table.columns) {
		// What the rows are in the order of has to be in them.
		let orders = if let Some(Ordering::Order(OrderList(orders))) = &stmt.order {
			orders.as_slice()
		} else {
			&[]
		};
		let is_ordered_by = |order: &Order| matches!(order.value.0.first(), Some(Part::Field(key)) if key.as_str() == column.key);
		if column.is_computed && !asked.has(&column.name) && !orders.iter().any(is_ordered_by) {
			skipped = true;
		} else {
			keys.insert(&column.key);
		}
	}
	if skipped {
		read_only(stmt, keys);
	}
}

/// Let `stmt` read nothing but the columns `keys`.
///
/// The engine keeps one plan for all statements that only read a record by its id, and that plan
/// computes every column. One with a condition is planned for the columns it names.
pub(crate) fn read_only<'a>(stmt: &mut SelectStatement, keys: impl IntoIterator<Item = &'a str>) {
	stmt.fields = columns_only(keys);
	if let [record @ Expr::Literal(Literal::RecordId(rid))] = stmt.what.as_slice() {
		let table = Expr::Table(rid.table.clone());
		let id = Expr::Idiom(Idiom::field("id".to_owned()));
		stmt.cond = Some(Cond(binary(id, BinaryOperator::Equal, record.clone())));
		stmt.what = vec![table];
	}
}

/// `SELECT VALUE id`.
pub(crate) fn only_the_id() -> Fields {
	Fields::Value(Box::new(Selector {
		expr: Expr::Idiom(Idiom::field("id".to_owned())),
		alias: None,
	}))
}

/// The datastore a request is about, and the session of its caller.
pub(crate) fn caller<'a>(
	ctx: &ResolverContext<'a>,
) -> Result<(&'a Datastore, &'a Session), GraphqlError> {
	let (Some(ds), Some(sess)) = (ctx.data_opt::<Arc<Datastore>>(), ctx.data_opt::<Arc<Session>>())
	else {
		return Err(internal_error("the request has no datastore or no session"));
	};
	Ok((ds, sess))
}

/// Run an expression as the caller of the request.
pub(crate) async fn execute_as_caller(
	ctx: &ResolverContext<'_>,
	expr: Expr,
) -> Result<Value, GraphqlError> {
	let (ds, sess) = caller(ctx)?;
	execute_statement(ds, sess, TopLevelExpr::Expr(expr)).await
}

/// Run a `SelectStatement` as the caller of the request and return its rows.
pub(crate) async fn execute_select(
	ctx: &ResolverContext<'_>,
	stmt: SelectStatement,
) -> Result<Vec<SurObject>, GraphqlError> {
	let Value::Array(rows) = execute_as_caller(ctx, Expr::Select(Box::new(stmt))).await? else {
		return Err(internal_error("a query returned no list of rows"));
	};
	rows.0
		.into_iter()
		.map(|row| {
			if let Value::Object(row) = row {
				Ok(row)
			} else {
				Err(internal_error("a row of a query is no object"))
			}
		})
		.collect()
}

pub(crate) fn integer(number: u32) -> Expr {
	Expr::Literal(Literal::Integer(number.into()))
}

pub(crate) fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
	Expr::Binary {
		left: Box::new(left),
		op,
		right: Box::new(right),
	}
}

/// `exprs` joined by `op`, in their order. `None` when there are none.
///
/// The engine follows an expression recursively. So they are joined in pairs, and pairs of pairs: a
/// chain of a few thousand would overflow the stack.
pub(crate) fn join(op: &BinaryOperator, exprs: impl IntoIterator<Item = Expr>) -> Option<Expr> {
	let mut exprs: Vec<Expr> = exprs.into_iter().collect();
	while exprs.len() > 1 {
		let mut joined = Vec::with_capacity(exprs.len().div_ceil(2));
		let mut rest = exprs.into_iter();
		while let Some(left) = rest.next() {
			joined.push(match rest.next() {
				Some(right) => binary(left, op.clone(), right),
				None => left,
			});
		}
		exprs = joined;
	}
	exprs.pop()
}

pub(crate) fn call(function: &str, arguments: Vec<Expr>) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal(function.to_owned()),
		arguments,
	}))
}

/// `->relation` or `<-relation`.
fn lookup(relation: TableName, dir: Dir) -> Part {
	Part::Lookup(Box::new(Lookup {
		kind: LookupKind::Graph(dir),
		what: vec![LookupSubject::Table {
			table: relation,
			referencing_field: None,
		}],
		..Default::default()
	}))
}

/// The records of `relation` that start or end at the record `rid`.
fn traverse(rid: &RecordId, relation: TableName, dir: Dir) -> Expr {
	let start = Value::RecordId(rid.clone()).into_literal();
	Expr::Idiom(Idiom(vec![Part::Start(start), lookup(relation, dir)]))
}

/// Where to read the records of `relation` that start or end at `record`, and the condition that
/// finds them there.
///
/// A traversal computes every column of the relation. So where there is one nobody asks for, it
/// only gives the ids, and the records are read by those. That it cannot do for a version of the
/// past.
pub(crate) async fn relation_source(
	ctx: &ResolverContext<'_>,
	record: &CachedRecord,
	relation: &Table,
	dir: Dir,
) -> Result<(Expr, Option<Expr>), GraphqlError> {
	let through = traverse(&record.rid, relation.name.clone(), dir);
	let is_unasked = |asked: &Asked| {
		relation.columns.iter().any(|column| column.is_computed && !asked.has(&column.name))
	};
	if record.version.is_some() || !ctx.data_opt::<Asked>().is_some_and(is_unasked) {
		return Ok((through, None));
	}
	let ids = execute_as_caller(ctx, through).await?.into_literal();
	let id = Expr::Idiom(Idiom::field("id".to_owned()));
	Ok((Expr::Table(relation.name.clone()), Some(binary(id, BinaryOperator::Inside, ids))))
}

/// A column of a table, or of an object inside one of its records.
struct FlatColumn {
	/// The name of the column with those of the objects it is in: `pricePerNight` for `perNight`
	/// in `price`. A column of the table itself keeps its name.
	name: String,
	idiom: Idiom,
	column: Arc<Column>,
}

/// Every column that has one value for each record: `columns`, and after each object its fields.
/// What is inside a list is not among them.
fn flat_columns(columns: &[Arc<Column>]) -> Vec<FlatColumn> {
	fn collect(columns: &[Arc<Column>], name: &str, path: &[Part], out: &mut Vec<FlatColumn>) {
		for column in columns {
			let name = if path.is_empty() {
				column.name.clone()
			} else {
				naming::to_camel_case(&format!("{name}_{}", column.name))
			};
			let mut path = path.to_vec();
			path.push(Part::Field(column.key.as_str().into()));
			out.push(FlatColumn {
				name: name.clone(),
				idiom: Idiom(path.clone()),
				column: Arc::clone(column),
			});
			if let Some(object) = &column.object
				&& object.lists == 0
			{
				collect(&object.columns, &name, &path, out);
			}
		}
	}
	let mut out = Vec::new();
	collect(columns, "", &[], &mut out);
	out
}

// ---------------------------------------------------------------------------
// Query root field builders
// ---------------------------------------------------------------------------

/// The description of a root field: what the definition of the table says, or `otherwise`.
fn describe(tb: &TableDefinition, otherwise: String) -> String {
	naming::description_with_deprecation(tb.comment.as_deref(), tb.graphql_deprecated.as_deref())
		.unwrap_or(otherwise)
}

/// Build the query field for listing records of a table.
///
/// Creates a field like `people(limit: Int, start: Int, order: ..., filter: ...,
/// version: String): [Person!]!` that returns all matching records as
/// [`CachedRecord`] instances for efficient field resolution.
fn make_table_list_field(tb: &TableDefinition, type_name: &str, field_name: &str) -> Field {
	let tb_name = tb.name.clone();
	let filter_name = naming::filter_input_name(type_name);
	answers::field(field_name, TypeRef::named_nn_list_nn(type_name), move |ctx| {
		let tb_name = tb_name.clone();
		async move {
			let args = answers::arguments(&ctx);
			trace!("received request with args: {args:?}");
			let version = parse_version_arg(&args)?;
			let table = table_of(&ctx, &tb_name)?;
			let mut stmt = select_all(vec![Expr::Table(tb_name)], version);
			apply_list_args(&mut stmt, &args, table, Tables::of(&ctx)?)?;
			skip_unasked(&mut stmt, &ctx, [table.as_ref()]);
			Ok(Some(record_list(execute_select(&ctx, stmt).await?, version)))
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!("Generated from table `{}`\nallows querying a table with filters", tb.name),
	))
	.argument(InputValue::new("limit", TypeRef::named(TypeRef::INT)))
	.argument(InputValue::new("start", TypeRef::named(TypeRef::INT)))
	.argument(InputValue::new("order", TypeRef::named(naming::order_input_name(type_name))))
	.argument(InputValue::new("filter", TypeRef::named(&filter_name)))
	.argument(InputValue::new("where", TypeRef::named(&filter_name)))
	.argument(InputValue::new("version", TypeRef::named(TypeRef::STRING)))
}

/// The record the `id` argument names, one of `targets` or of any table when there are none.
///
/// `None` when there is no such record. The answer is the same for one the caller may not see and
/// for one of a table the API does not show.
async fn find_record(
	ctx: &ResolverContext<'_>,
	targets: &[TableName],
	version: Option<Datetime>,
) -> Found {
	let args = answers::arguments(ctx);
	let id = args.get("id").unwrap_or(&GraphqlValue::Null);
	let rid = ids::parse(id, targets, Tables::of(ctx)?)?;
	let records = columns::load_records(ctx, vec![rid.clone()], version).await?;
	Ok(records.answer(&rid, targets.len() != 1))
}

/// Build the query field for fetching a single record of a table by ID.
///
/// Returns the record as a [`CachedRecord`] for efficient field resolution,
/// or `null` if the record does not exist.
fn make_table_get_field(tb: &TableDefinition, type_name: &str, field_name: &str) -> Field {
	let tb_name = tb.name.clone();
	answers::field(field_name, TypeRef::named(type_name), move |ctx| {
		let tb_name = tb_name.clone();
		async move {
			let version = parse_version_arg(&answers::arguments(&ctx))?;
			find_record(&ctx, &[tb_name], version).await
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Generated from table `{}`\nallows querying a single record in a table by ID",
			tb.name
		),
	))
	.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)))
	.argument(InputValue::new("version", TypeRef::named(TypeRef::STRING)))
}

/// Build the `node` query field, with which Relay fetches an object it knows again.
fn make_node_field() -> Field {
	answers::field(NODE_FIELD, TypeRef::named(NODE_INTERFACE), |ctx| {
		async move { find_record(&ctx, &[], None).await }.boxed()
	})
	.description("Fetches an object given its globally unique `id`.")
	.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)))
}

/// Add the generic `record` query field for fetching any record by full ID, unless something of the
/// database has that name.
///
/// It is the `node` field with a `version`.
pub(crate) fn add_generic_record_field(registry: &mut Registry, roots: &mut Roots) {
	const RECORD_FIELD: &str = "record";
	let claimed = registry.attempt_or_leave_out("the generic field `record`", |registry| {
		registry.claim_field("Query", RECORD_FIELD, "the API itself")
	});
	if claimed.is_none() {
		return;
	}
	roots.query.push(
		answers::field(RECORD_FIELD, TypeRef::named(NODE_INTERFACE), |ctx| {
			async move {
				let version = parse_version_arg(&answers::arguments(&ctx))?;
				find_record(&ctx, &[], version).await
			}
			.boxed()
		})
		.description("Allows fetching arbitrary records")
		.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)))
		.argument(InputValue::new("version", TypeRef::named(TypeRef::STRING))),
	);
}

// ---------------------------------------------------------------------------
// Table type system builders
// ---------------------------------------------------------------------------

/// Build all GraphQL types for a single table: the Object type, order enum,
/// order input, and filter input.
///
/// This processes all field definitions to create typed fields, filter types,
/// and orderable items, then attaches relation fields for any relations that
/// connect to this table.
fn build_table_type(
	tb: &TableDefinition,
	type_name: &str,
	table_fields: &HashMap<TableName, Arc<[FieldDefinition]>>,
	relations: &[RelationInfo],
	registry: &mut Registry,
) -> Result<Table, GraphqlError> {
	let label = table_label(&tb.name);
	let fds = fields_of(table_fields, &tb.name)?;

	registry.claim_field(type_name, "id", &label)?;
	let mut object = Object::new(type_name).implement(NODE_INTERFACE).field(known_field(
		"id",
		TypeRef::named_nn(TypeRef::ID),
		|ctx| Ok(Some(Answer::Plain(ids::to_graphql(&expect_parent::<CachedRecord>(ctx)?.rid)))),
	));

	// --- Process field definitions ---

	let owner = Owner::new(type_name, type_name, label);
	let columns = columns::build(fds, &owner, &["id"], registry);
	for field in columns::fields_of(&columns, &owner, registry) {
		object = object.field(field);
	}

	// --- Add relation fields ---

	let mut rel_filters: Vec<RelationFieldInfo> = Vec::new();
	for rel in relations {
		let Some(rel_type) = registry.table_type(&rel.table_name).map(str::to_owned) else {
			continue;
		};
		for (dir, here, there) in [
			(Dir::Out, &rel.from_tables, &rel.to_tables),
			(Dir::In, &rel.to_tables, &rel.from_tables),
		] {
			if !here.contains(&tb.name) {
				continue;
			}
			let field_name = naming::relation_field_name(&rel_type, matches!(dir, Dir::In));
			let what = format!("the relation field `{field_name}` of `{type_name}`");
			let field = registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field(type_name, &field_name, &what)?;
				Ok(make_relation_field(&field_name, &rel_type, rel.table_name.clone(), dir))
			});
			let Some(field) = field else {
				continue;
			};
			object = object.field(field);
			let what = format!("the connection of {what}");
			let connection = registry.attempt_or_leave_out(&what, |registry| {
				connections::relation_connection_field(
					&connections::RelationEnd {
						owner: type_name,
						field: &field_name,
						relation: &rel.table_name,
						relation_type: &rel_type,
						dir,
						targets: there,
					},
					fields_of(table_fields, &rel.table_name)?,
					registry,
				)
			});
			if let Some(connection) = connection {
				object = object.field(connection);
			}
			rel_filters.push(RelationFieldInfo {
				field_name,
				relation_table: rel.table_name.clone(),
				dir,
			});
		}
	}
	registry.push(object);

	let table = Table {
		name: tb.name.clone(),
		type_name: type_name.to_owned(),
		columns,
		rules: closed::rules(fds, matches!(tb.table_type, TableType::Relation(_))),
		key_kind: fds.iter().find(|fd| fd.name.is_id()).and_then(|fd| fd.field_kind.clone()),
		relations: rel_filters,
	};
	register_order_types(&table, registry);
	register_filter_type(&table, registry);
	Ok(table)
}

/// The definitions of the fields of `table`.
fn fields_of<'a>(
	table_fields: &'a HashMap<TableName, Arc<[FieldDefinition]>>,
	table: &TableName,
) -> Result<&'a [FieldDefinition], GraphqlError> {
	table_fields
		.get(table)
		.map(|fds| &**fds)
		.ok_or_else(|| internal_error(format!("the fields of `{table}` were not read")))
}

/// Register the enum of what the records of a table can be ordered by, and the input that uses it.
fn register_order_types(table: &Table, registry: &mut Registry) {
	let enum_name = naming::orderable_enum_name(&table.type_name);
	let mut orderable = Enum::new(&enum_name).item(naming::field_enum_value("id")).description(
		format!("Generated from `{}` the fields which a query can be ordered by", table.name),
	);
	for value in enum_values(
		&enum_name,
		&[naming::field_enum_value("id")],
		flat_columns(&table.columns).iter(),
		"order by",
		registry,
	) {
		orderable = orderable.item(value);
	}
	registry.push(orderable);

	let order_name = naming::order_input_name(&table.type_name);
	registry.push(
		InputObject::new(&order_name)
			.description(format!(
				"Generated from `{}` an object representing a query ordering",
				table.name
			))
			.field(InputValue::new("asc", TypeRef::named(&enum_name)))
			.field(InputValue::new("desc", TypeRef::named(&enum_name)))
			.field(InputValue::new("then", TypeRef::named(&order_name))),
	);
}

/// The values of the enum `enum_name` that name `columns`, beside the `built_in` ones.
///
/// Of two columns whose names differ only in case the first has the value.
fn enum_values<'a>(
	enum_name: &str,
	built_in: &[String],
	columns: impl Iterator<Item = &'a FlatColumn>,
	purpose: &str,
	registry: &mut Registry,
) -> Vec<String> {
	for value in built_in {
		// The first claims on a new enum, so nobody else can have them.
		let _ = registry.claim_field(enum_name, value, "the API itself");
	}
	columns
		.filter_map(|flat| {
			let value = naming::field_enum_value(&flat.name);
			let what = format!("the value to {purpose} {}", flat.column.label);
			registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field(enum_name, &value, &flat.column.label)?;
				Ok(value)
			})
		})
		.collect()
}

// ---------------------------------------------------------------------------
// Top-level table processing
// ---------------------------------------------------------------------------

/// Give every table its type name, and with it all the names that are made of it, and return the
/// tables that have one.
///
/// A name somebody chose goes before a name that was derived, so tables with an alias are first.
/// A table that finds one of its names taken is not part of the API.
fn name_tables<'a>(
	tbs: &'a [TableDefinition],
	registry: &mut Registry,
) -> Vec<(&'a TableDefinition, String)> {
	let mut order: Vec<&TableDefinition> = tbs.iter().collect();
	order.sort_by_key(|tb| !naming::has_alias(tb));
	order
		.into_iter()
		.filter_map(|tb| {
			let label = table_label(&tb.name);
			let type_name = registry.attempt_or_leave_out(&label, |registry| {
				let name = naming::table_type_name(tb);
				registry.claim_type(&name, &label)?;
				for derived in [
					naming::filter_input_name(&name),
					naming::order_input_name(&name),
					naming::orderable_enum_name(&name),
					naming::connection_type_name(&name),
					naming::edge_type_name(&name),
					naming::aggregate_object_type_name(&name),
					naming::aggregate_groupable_enum_name(&name),
					naming::mutation_input_name("create", &name),
					naming::mutation_input_name("update", &name),
					naming::mutation_input_name("upsert", &name),
				] {
					registry.claim_type(&derived, &label)?;
				}
				Ok(name)
			})?;
			registry.set_table_type(tb.name.clone(), type_name.clone());
			Some((tb, type_name))
		})
		.collect()
}

/// Generate the object types of `tbs` with everything around them, and their query fields.
pub(crate) async fn process_tbs<'a>(
	tbs: &'a [TableDefinition],
	relations: &[RelationInfo],
	ctx: &SchemaContext<'_>,
	registry: &mut Registry,
	roots: &mut Roots,
) -> Result<Vec<ExposedTable<'a>>, GraphqlError> {
	let named = name_tables(tbs, registry);
	if named.is_empty() {
		return Ok(Vec::new());
	}
	let mut table_fields = HashMap::with_capacity(named.len());
	for (tb, _) in &named {
		let fds = with_relation_ends(tb, ctx.table_fields(&tb.name).await?);
		table_fields.insert(tb.name.clone(), fds);
	}

	// Relay cannot do without this one, so it is not for a table to take.
	registry.claim_field("Query", NODE_FIELD, "the API itself")?;
	roots.query.push(make_node_field());

	let mut tables = Vec::with_capacity(named.len());
	for (tb, type_name) in named {
		trace!("Adding table: {}", tb.name);
		let table = build_table_type(tb, &type_name, &table_fields, relations, registry)?;
		add_query_fields(tb, &table, registry, roots);
		tables.push(ExposedTable {
			definition: tb,
			table: Arc::new(table),
		});
	}
	Ok(tables)
}

/// The field definitions `fds` of the table `tb`, with what the table says about the ends of a
/// relation: a definition of `in` or `out` may name no type, for example when it is there for its
/// `GRAPHQL_ALIAS`. The ends of a record never change.
fn with_relation_ends(tb: &TableDefinition, fds: Arc<[FieldDefinition]>) -> Arc<[FieldDefinition]> {
	let TableType::Relation(relation) = &tb.table_type else {
		return fds;
	};
	let mut fds = fds.to_vec();
	for (end, tables) in [("in", &relation.from), ("out", &relation.to)] {
		let name = Idiom::field(end.to_owned());
		let index = fds.iter().position(|fd| fd.name == name).unwrap_or_else(|| {
			fds.push(FieldDefinition {
				name,
				table: tb.name.clone(),
				..Default::default()
			});
			fds.len() - 1
		});
		fds[index].readonly = true;
		fds[index].field_kind.get_or_insert_with(|| Kind::Record(tables.clone()));
	}
	fds.into()
}

type BuiltField = Result<Field, GraphqlError>;

/// Add the query root fields of a table: the list, the single record, the aggregate and the
/// connection.
fn add_query_fields(
	tb: &TableDefinition,
	table: &Table,
	registry: &mut Registry,
	roots: &mut Roots,
) {
	let type_name = &table.type_name;
	let list = naming::list_field_name(tb);
	let mut add = |name: String, build: &dyn Fn(&str, &mut Registry) -> BuiltField| {
		let what = format!("the query field `{name}` of {}", table_label(&tb.name));
		roots.query.extend(registry.attempt_or_leave_out(&what, |registry| {
			registry.claim_field("Query", &name, table_label(&tb.name))?;
			build(&name, registry)
		}));
	};
	add(list.clone(), &|name, _| Ok(make_table_list_field(tb, type_name, name)));
	add(naming::get_field_name(tb), &|name, _| Ok(make_table_get_field(tb, type_name, name)));
	// Aggregation query field, with count + per-numeric-field stats and
	// optional groupBy.
	add(naming::aggregate_field_name(&list), &|name, registry| {
		Ok(make_table_aggregate_field(table, name, registry))
	});
	// Cursor-paginated connection query
	add(naming::connection_field_name(&list), &|name, registry| {
		connections::table_connection_field(table, name, registry)
	});
}

// ---------------------------------------------------------------------------
// Relation fields
// ---------------------------------------------------------------------------

/// Create a relation field, which lists the records of a relation table that start or end at the
/// record.
///
/// The field returns a non-null list of the relation table's Object type, so
/// that the columns of the relation and the records at both of its ends can be selected.
fn make_relation_field(field_name: &str, rel_type: &str, rel_table: TableName, dir: Dir) -> Field {
	let filter_name = naming::filter_input_name(rel_type);
	answers::field(field_name, TypeRef::named_nn_list_nn(rel_type), move |ctx| {
		let rel_table = rel_table.clone();
		async move {
			let record: &CachedRecord = expect_parent(&ctx)?;
			let table = table_of(&ctx, &rel_table)?;
			let (what, among) = relation_source(&ctx, record, table, dir).await?;
			// The version of the record holds for its relations as well.
			let mut stmt = select_all(vec![what], record.version);
			apply_list_args(&mut stmt, &answers::arguments(&ctx), table, Tables::of(&ctx)?)?;
			let conds = among.into_iter().chain(stmt.cond.take().map(|cond| cond.0));
			stmt.cond = join(&BinaryOperator::And, conds).map(Cond);
			skip_unasked(&mut stmt, &ctx, [table.as_ref()]);
			Ok(Some(record_list(execute_select(&ctx, stmt).await?, record.version)))
		}
		.boxed()
	})
	.description(match dir {
		Dir::In => format!("Incoming `{rel_type}` relations to this record"),
		Dir::Out | Dir::Both => format!("Outgoing `{rel_type}` relations from this record"),
	})
	.argument(InputValue::new("limit", TypeRef::named(TypeRef::INT)))
	.argument(InputValue::new("start", TypeRef::named(TypeRef::INT)))
	.argument(InputValue::new("order", TypeRef::named(naming::order_input_name(rel_type))))
	.argument(InputValue::new("filter", TypeRef::named(&filter_name)))
	.argument(InputValue::new("where", TypeRef::named(&filter_name)))
}

// ---------------------------------------------------------------------------
// Filters
// ---------------------------------------------------------------------------

/// How the filter of a column is made up.
enum FilterShape<'a> {
	/// The filter of the table it links to, applied to the record at the other end.
	Link(TableName),
	/// The id of the record it links to, which is of one of several tables or of any.
	Id(Vec<TableName>),
	/// The id of a record among those it links to.
	Links(Vec<TableName>),
	/// The filters of the fields of an object.
	Object(&'a ObjectShape),
	/// Operators on its value, which is of this kind.
	Value(Kind),
}

/// How the filter of `column` is made up. `None` when there is none: for lists of objects, and for
/// values a client cannot write.
fn filter_shape(column: &Column) -> Option<FilterShape<'_>> {
	if let Some(object) = &column.object {
		return (object.lists == 0).then_some(FilterShape::Object(object));
	}
	let (kind, _) = simplify(&column.kind);
	if let Kind::Record(mut tables) = kind {
		return Some(if tables.len() == 1 {
			FilterShape::Link(tables.remove(0))
		} else {
			FilterShape::Id(tables)
		});
	}
	if let Some(tables) = linked_tables(&kind) {
		// A list of lists of links has no elements to ask for.
		return matches!(simplify(element(&kind)?).0, Kind::Record(_))
			.then_some(FilterShape::Links(tables));
	}
	(!matches!(
		kind,
		Kind::Regex
			| Kind::Range
			| Kind::File(_)
			| Kind::Table(_)
			| Kind::Null
			| Kind::Function(..)
	))
	.then_some(FilterShape::Value(kind))
}

/// Register the filter input of a table and the inputs its fields need.
fn register_filter_type(table: &Table, registry: &mut Registry) {
	let filter_name = naming::filter_input_name(&table.type_name);
	let mut filter = InputObject::new(&filter_name)
		.field(InputValue::new("id", TypeRef::named(ID_FILTER_INPUT)))
		.field(InputValue::new("and", TypeRef::named_nn_list(&filter_name)))
		.field(InputValue::new("or", TypeRef::named_nn_list(&filter_name)))
		.field(InputValue::new("not", TypeRef::named(&filter_name)));
	for name in ["id", "and", "or", "not"] {
		// The first claims on a new input, so nobody else can have them.
		let _ = registry.claim_field(&filter_name, name, "the API itself");
	}
	for field in filter_fields(&table.columns, &filter_name, registry) {
		filter = filter.field(field);
	}
	for relation in &table.relations {
		let field = &relation.field_name;
		let what = format!("the filter of the relation field `{field}` of `{}`", table.type_name);
		let relation_filter = registry.attempt_or_leave_out(&what, |registry| {
			registry.claim_field(&filter_name, field, &what)?;
			let ty = register_relation_filter(&table.type_name, field, &what, registry)?;
			Ok(InputValue::new(field, TypeRef::named(ty)))
		});
		if let Some(relation_filter) = relation_filter {
			filter = filter.field(relation_filter);
		}
	}
	registry.push(filter);
}

/// The fields of the filter input `filter_name` for `columns`.
fn filter_fields(
	columns: &[Arc<Column>],
	filter_name: &str,
	registry: &mut Registry,
) -> Vec<InputValue> {
	columns
		.iter()
		.filter_map(|column| {
			let shape = filter_shape(column)?;
			let what = format!("the filter of {}", column.label);
			registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field(filter_name, &column.name, &column.label)?;
				let filter_type = column_filter_type(column, shape, registry)?;
				Ok(InputValue::new(&column.name, TypeRef::named(filter_type)))
			})
		})
		.collect()
}

/// The name of the filter input of `column`, which is registered unless it is there already.
fn column_filter_type(
	column: &Column,
	shape: FilterShape<'_>,
	registry: &mut Registry,
) -> Result<String, GraphqlError> {
	if let FilterShape::Link(table) = &shape {
		let type_name = registry
			.table_type(table)
			.ok_or_else(|| internal_error(format!("no type for the records of `{table}`")))?;
		return Ok(naming::filter_input_name(type_name));
	}
	if let FilterShape::Object(object) = &shape {
		let name = naming::filter_input_name(&object.type_name);
		registry.claim_type(&name, &column.label)?;
		let fields = filter_fields(&object.columns, &name, registry);
		if fields.is_empty() {
			return Err(super::error::schema_error("none of its fields can be filtered"));
		}
		registry.push(fields.into_iter().fold(InputObject::new(&name), InputObject::field));
		return Ok(name);
	}
	// The filter of a value is shared by every column of its type.
	let type_name = filter_type_name(&column.ty);
	let name = naming::filter_input_name(&type_name);
	if registry.claim_type(&name, format!("the filter of `{type_name}` values"))? {
		let operators = match shape {
			FilterShape::Id(_) => {
				let id = TypeRef::named(TypeRef::ID);
				vec![("eq", id.clone()), ("ne", id), ("in", TypeRef::named_nn_list(TypeRef::ID))]
			}
			FilterShape::Links(_) => vec![("contains", TypeRef::named(TypeRef::ID))],
			FilterShape::Value(kind) => value_operators(&kind, column, registry)?,
			FilterShape::Link(_) | FilterShape::Object(_) => Vec::new(),
		};
		let mut filter = InputObject::new(&name);
		for (operator, ty) in operators {
			filter = filter.field(InputValue::new(operator, ty));
		}
		// Every field gets a generic `call` predicate (function-based filter), unless the config
		// exposes no functions.
		if registry.contains(CALL_INPUT) {
			filter = filter.field(InputValue::new("call", TypeRef::named(CALL_INPUT)));
		}
		registry.push(filter);
	}
	Ok(name)
}

/// The operators on a value of the [simplified](simplify) `kind` with the types of their operands.
///
/// All types get `eq` and `ne` operators.  Additional operators are added
/// based on the kind:
/// - **String** -- `contains`, `startsWith`, `endsWith`, `regex`, `in`, `matches`
/// - **Numeric** (Int, Float, Number, Decimal) -- `gt`, `gte`, `lt`, `lte`, `in`
/// - **Datetime**, **Date**, **Time**, **Timestamp** -- `gt`, `gte`, `lt`, `lte`
/// - **Enum** -- `in`
/// - **List** -- `contains`, and `nearest` (KNN) and `similarity` when it holds numbers
fn value_operators(
	kind: &Kind,
	column: &Column,
	registry: &mut Registry,
) -> Result<Vec<(&'static str, TypeRef)>, GraphqlError> {
	let mut type_of = |kind: &Kind| {
		let scope = TypeScope {
			is_input: true,
			enum_scope: Some(&column.enum_scope),
			owner: &column.label,
			object: None,
		};
		kind_to_type(kind, registry, &scope).map(unwrap_type)
	};
	let ty = type_of(kind)?;
	let mut operators = vec![("eq", ty.clone()), ("ne", ty.clone())];
	let is_text = matches!(kind, Kind::String | Kind::Enum(_));
	let is_temporal = matches!(kind, Kind::Datetime | Kind::Date | Kind::Time | Kind::Timestamp);
	if kind.is_numeric() || is_temporal {
		operators.extend(["gt", "gte", "lt", "lte"].map(|operator| (operator, ty.clone())));
	}
	if is_text {
		operators.extend(
			["contains", "startsWith", "endsWith", "regex"].map(|operator| (operator, ty.clone())),
		);
		operators.push(("matches", TypeRef::named(MATCHES_INPUT)));
	}
	if kind.is_numeric() || is_text || enum_literals(kind).is_some() {
		operators.push(("in", TypeRef::List(Box::new(TypeRef::NonNull(Box::new(ty))))));
	}
	if let Some(element) = element(kind) {
		operators.push(("contains", type_of(element)?));
		if simplify(element).0.is_numeric() {
			operators.push(("nearest", TypeRef::named(KNN_INPUT)));
			operators.push(("similarity", TypeRef::named(SIMILARITY_INPUT)));
		}
	}
	Ok(operators)
}

/// Register the filter input of a relation field of the type `type_name`.
fn register_relation_filter(
	type_name: &str,
	field_name: &str,
	owner: &str,
	registry: &mut Registry,
) -> Result<String, GraphqlError> {
	let name = naming::relation_filter_input_name(type_name, field_name);
	registry.claim_type(&name, owner)?;
	registry.push(
		InputObject::new(&name)
			.description(format!(
				"Filter predicates evaluated against the `{field_name}` relation traversal of \
				 `{type_name}`. Only `count` is supported."
			))
			.field(InputValue::new("count", TypeRef::named(COUNT_FILTER_INPUT))),
	);
	Ok(name)
}

/// What a filter is about.
struct FilterScope<'a> {
	tables: &'a Tables,
	/// The table whose filter it is. `None` for the filter of an object inside a record.
	table: Option<&'a Table>,
	columns: &'a [Arc<Column>],
	/// The way there from the records the query reads: links to follow, and keys of objects.
	path: Vec<Part>,
}

impl<'a> FilterScope<'a> {
	/// The filter of the records of `table` themselves.
	fn of(table: &'a Table, tables: &'a Tables) -> Self {
		Self {
			tables,
			table: Some(table),
			columns: &table.columns,
			path: Vec::new(),
		}
	}

	fn path_to(&self, part: Part) -> Vec<Part> {
		self.path.iter().cloned().chain([part]).collect()
	}
}

/// Convert a GraphQL filter input object into a SurrealQL condition.
///
/// The filter object may contain field-level comparison operators (`eq`, `gt`,
/// etc.), logical combinators (`and`, `or`, `not`), or a mix of both.
/// Multiple top-level keys are combined with implicit AND.
///
/// `null` and `{}` ask for nothing, so they are no condition at any level.
fn cond_from_filter(
	filter: &GraphqlValue,
	scope: &FilterScope<'_>,
) -> Result<Option<Expr>, GraphqlError> {
	if matches!(filter, GraphqlValue::Null) {
		return Ok(None);
	}
	let filter = filter.as_object().ok_or(resolver_error("A filter must be an object"))?;
	let mut exprs = Vec::with_capacity(filter.len());
	for (name, value) in filter {
		if matches!(value, GraphqlValue::Null) {
			continue;
		}
		let combinator = scope.table.and_then(|_| AggregateOp::named(name));
		exprs.extend(match combinator {
			Some(op) => aggregate(value, op, scope)?,
			None if scope.table.is_some() && name.as_str() == "not" => negate(value, scope)?,
			None => binop(name, value, scope)?,
		});
	}
	Ok(join(&BinaryOperator::And, exprs))
}

/// Operators that map directly to SurrealDB binary operators.
fn parse_binary_op(name: &str) -> Option<BinaryOperator> {
	match name {
		"eq" => Some(BinaryOperator::Equal),
		"ne" => Some(BinaryOperator::NotEqual),
		"gt" => Some(BinaryOperator::MoreThan),
		"gte" => Some(BinaryOperator::MoreThanEqual),
		"lt" => Some(BinaryOperator::LessThan),
		"lte" => Some(BinaryOperator::LessThanEqual),
		"in" => Some(BinaryOperator::Inside),
		_ => None,
	}
}

/// Operators that map to SurrealDB function calls.
/// Returns the fully-qualified function name.
fn parse_function_op(name: &str) -> Option<&'static str> {
	match name {
		"contains" => Some("string::contains"),
		"startsWith" => Some("string::starts_with"),
		"endsWith" => Some("string::ends_with"),
		"regex" => Some("string::matches"),
		_ => None,
	}
}

fn negate(filter: &GraphqlValue, scope: &FilterScope<'_>) -> Result<Option<Expr>, GraphqlError> {
	Ok(cond_from_filter(filter, scope)?.map(|cond| Expr::Prefix {
		op: PrefixOperator::Not,
		expr: Box::new(cond),
	}))
}

#[derive(Clone, Copy)]
enum AggregateOp {
	And,
	Or,
}

impl AggregateOp {
	fn named(name: &str) -> Option<Self> {
		match name {
			"and" => Some(AggregateOp::And),
			"or" => Some(AggregateOp::Or),
			_ => None,
		}
	}
}

fn aggregate(
	filter: &GraphqlValue,
	op: AggregateOp,
	scope: &FilterScope<'_>,
) -> Result<Option<Expr>, GraphqlError> {
	let filters = list_items(filter);
	let mut conds = Vec::with_capacity(filters.len());
	for filter in filters {
		match (cond_from_filter(filter, scope)?, op) {
			(Some(cond), _) => conds.push(cond),
			(None, AggregateOp::And) => {}
			// What asks for nothing holds for every record, and so does the whole `or`.
			(None, AggregateOp::Or) => return Ok(None),
		}
	}
	match op {
		AggregateOp::And => Ok(join(&BinaryOperator::And, conds)),
		AggregateOp::Or => join(&BinaryOperator::Or, conds)
			.map(Some)
			.ok_or_else(|| resolver_error("List of OR should contain at least one object")),
	}
}

/// Convert a single field's filter object to a SurrealQL expression.
///
/// The filter object maps operator names (`eq`, `gt`, `contains`, etc.) to
/// values.  Binary operators produce `field <op> value` expressions; function
/// operators produce `fn(field, value)` calls.  Multiple operators on the
/// same field are combined with AND.
fn binop(
	field_name: &str,
	val: &GraphqlValue,
	scope: &FilterScope<'_>,
) -> Result<Option<Expr>, GraphqlError> {
	let Some(column) = scope.columns.iter().find(|column| column.name == field_name) else {
		let Some(table) = scope.table else {
			return Err(resolver_error(format!("Field `{field_name}` not found")));
		};
		if field_name == "id" {
			// The id of a record behind a link is what the link holds.
			let idiom = if scope.path.is_empty() {
				Idiom::field("id".to_owned())
			} else {
				Idiom(scope.path.clone())
			};
			return binop_for_id(&idiom, val, std::slice::from_ref(&table.name), scope.tables);
		}
		if let Some(rel) = table.relations.iter().find(|r| r.field_name == field_name) {
			return binop_for_relation(rel, val, scope);
		}
		return Err(resolver_error(format!("Field `{field_name}` not found")));
	};

	// The SurrealQL WHERE clause must use the original storage field name —
	// the alias only exists in the GraphQL surface.
	let path = scope.path_to(Part::Field(column.key.as_str().into()));
	match filter_shape(column) {
		Some(FilterShape::Link(table)) => {
			let table = scope
				.tables
				.get(&table)
				.ok_or_else(|| internal_error(format!("no table `{table}` in the schema")))?;
			cond_from_filter(
				val,
				&FilterScope {
					path,
					..FilterScope::of(table, scope.tables)
				},
			)
		}
		Some(FilterShape::Object(object)) => cond_from_filter(
			val,
			&FilterScope {
				tables: scope.tables,
				table: None,
				columns: &object.columns,
				path,
			},
		),
		Some(FilterShape::Id(targets)) => binop_for_id(&Idiom(path), val, &targets, scope.tables),
		Some(FilterShape::Links(targets)) => each_operator(val, |op_name, operand| {
			let lhs = Expr::Idiom(Idiom(path.clone()));
			match op_name {
				// `contains` on an `array<record<T>>` field uses the SurrealQL
				// `CONTAINS` binary operator, with the RHS coerced to a record ID.
				"contains" => {
					let rid = ids::parse(operand, &targets, scope.tables)?;
					Ok(binary(lhs, BinaryOperator::Contain, Value::RecordId(rid).into_literal()))
				}
				"call" => translate_call(lhs, operand, scope.tables),
				_ => Err(unsupported(op_name)),
			}
		}),
		Some(FilterShape::Value(kind)) => each_operator(val, |op_name, operand| {
			value_operator(op_name, operand, Expr::Idiom(Idiom(path.clone())), &kind, column, scope)
		}),
		None => Err(resolver_error(format!("Field `{field_name}` cannot be filtered"))),
	}
}

/// The conditions of a filter that maps operators to operands, joined by AND.
fn each_operator(
	val: &GraphqlValue,
	mut translate: impl FnMut(&str, &GraphqlValue) -> Result<Expr, GraphqlError>,
) -> Result<Option<Expr>, GraphqlError> {
	let operators = val.as_object().ok_or(resolver_error("Field filter should be object"))?;
	let exprs = operators
		.iter()
		.map(|(op_name, operand)| translate(op_name, operand))
		.collect::<Result<Vec<_>, _>>()?;
	Ok(join(&BinaryOperator::And, exprs))
}

fn unsupported(op_name: &str) -> GraphqlError {
	resolver_error(format!("Unsupported filter operator: {op_name}"))
}

/// One operator on a value of the [simplified](simplify) `kind`.
fn value_operator(
	op_name: &str,
	operand: &GraphqlValue,
	lhs: Expr,
	kind: &Kind,
	column: &Column,
	scope: &FilterScope<'_>,
) -> Result<Expr, GraphqlError> {
	if matches!(operand, GraphqlValue::Null) {
		return null_test(op_name, lhs, simplify(&column.kind).1);
	}
	// The kind of the column may say more than the simplified one: the numbers a union allows.
	if let Some(binary_op) = parse_binary_op(op_name) {
		let rhs = if op_name == "in" {
			let items = list_items(operand)
				.iter()
				.map(|item| input_value(item, &column.kind, scope.tables))
				.collect::<Result<Vec<_>, _>>()?;
			Value::from(items)
		} else {
			input_value(operand, &column.kind, scope.tables)?
		};
		return Ok(binary(lhs, binary_op, rhs.into_literal()));
	}
	if op_name == "contains"
		&& let Some(element) = element(kind)
	{
		let rhs = input_value(operand, element, scope.tables)?;
		return Ok(binary(lhs, BinaryOperator::Contain, rhs.into_literal()));
	}
	if let Some(fn_name) = parse_function_op(op_name) {
		// Function-call operators: string::contains(field, value)
		let rhs = graphql_to_sql_kind(operand, Kind::String)?;
		let test = call(fn_name, vec![lhs.clone(), rhs.into_literal()]);
		return Ok(only_for("type::is_string", lhs, test));
	}
	match op_name {
		"nearest" => translate_nearest(lhs, operand),
		"similarity" => translate_similarity(lhs, operand),
		"matches" => translate_matches(lhs, operand),
		"call" => translate_call(lhs, operand, scope.tables),
		_ => Err(unsupported(op_name)),
	}
}

/// `test`, for the values `is_type` holds for. A function fails on a value of another type, and one
/// record without a value would fail the whole query.
fn only_for(is_type: &str, value: Expr, test: Expr) -> Expr {
	binary(call(is_type, vec![value]), BinaryOperator::And, test)
}

/// An operator whose operand is `null`: `eq` finds the records without a value, `ne` those with
/// one. SurrealQL has two ways to have none.
fn null_test(op_name: &str, lhs: Expr, optional: bool) -> Result<Expr, GraphqlError> {
	if !optional {
		return Err(resolver_error(format!(
			"`{op_name}: null` asks for a missing value, and this field always has one"
		)));
	}
	let (test, op) = match op_name {
		"eq" => (BinaryOperator::Equal, BinaryOperator::Or),
		"ne" => (BinaryOperator::NotEqual, BinaryOperator::And),
		_ => return Err(resolver_error(format!("`{op_name}` cannot be `null`"))),
	};
	Ok(binary(
		binary(lhs.clone(), test.clone(), Expr::Literal(Literal::None)),
		op,
		binary(lhs, test, Expr::Literal(Literal::Null)),
	))
}

/// Translate a relation-field filter (e.g. `{ sent: { count: { gt: 5 } } }`)
/// into a SurrealQL `WHERE` expression like `count(->sent) > 5`.
///
/// Only the `count` operator is supported. Multiple count predicates combine
/// with AND. See GitHub issue #4554.
fn binop_for_relation(
	rel: &RelationFieldInfo,
	val: &GraphqlValue,
	scope: &FilterScope<'_>,
) -> Result<Option<Expr>, GraphqlError> {
	let filter = val.as_object().ok_or(resolver_error("Relation filter should be object"))?;
	let relation = lookup(rel.relation_table.clone(), rel.dir);
	let count_lhs = call("count", vec![Expr::Idiom(Idiom(scope.path_to(relation)))]);

	let mut exprs: Vec<Expr> = Vec::new();
	for (k, v) in filter {
		if k.as_str() != "count" {
			return Err(resolver_error(format!("Unsupported relation filter operator: {k}")));
		}
		if matches!(v, GraphqlValue::Null) {
			continue;
		}
		exprs.extend(each_operator(v, |op_name, operand| {
			let Some(binary_op) =
				parse_binary_op(op_name).filter(|op| !matches!(op, BinaryOperator::Inside))
			else {
				return Err(resolver_error(format!("Unsupported count operator: {op_name}")));
			};
			let rhs = graphql_to_sql_kind(operand, Kind::Int)?;
			Ok(binary(count_lhs.clone(), binary_op, rhs.into_literal()))
		})?);
	}
	Ok(join(&BinaryOperator::And, exprs))
}

/// Translate a `range: { from, to, inclusive }` filter on an id into
/// a SurrealQL `WHERE` expression.
///
/// `from`/`to` may be omitted independently; `inclusive` defaults to `false`
/// (matching the SurrealQL `..` vs `..=` distinction). Unbounded on both sides
/// is rejected because it carries no useful selectivity.
fn translate_id_range(
	lhs: &Expr,
	val: &GraphqlValue,
	targets: &[TableName],
	tables: &Tables,
) -> Result<Expr, GraphqlError> {
	let obj = val.as_object().ok_or(resolver_error("Value of `range` must be an object"))?;
	let inclusive = matches!(obj.get("inclusive"), Some(GraphqlValue::Boolean(true)));
	let upper = if inclusive {
		BinaryOperator::LessThanEqual
	} else {
		BinaryOperator::LessThan
	};
	let mut clauses: Vec<Expr> = Vec::with_capacity(2);
	for (name, op) in [("from", BinaryOperator::MoreThanEqual), ("to", upper)] {
		if let Some(bound) = obj.get(name)
			&& !matches!(bound, GraphqlValue::Null)
		{
			let rid = ids::parse(bound, targets, tables)?;
			clauses.push(binary(lhs.clone(), op, Value::RecordId(rid).into_literal()));
		}
	}
	join(&BinaryOperator::And, clauses)
		.ok_or_else(|| resolver_error("`range` requires at least one of `from` or `to`"))
}

/// Handle the operators of an id: that of the record itself, or that of one it links to.
fn binop_for_id(
	idiom: &Idiom,
	val: &GraphqlValue,
	targets: &[TableName],
	tables: &Tables,
) -> Result<Option<Expr>, GraphqlError> {
	// Every record has an id, but a link may be missing.
	let is_link = !idiom.is_id();
	each_operator(val, |op_name, operand| {
		let lhs = Expr::Idiom(idiom.clone());
		if matches!(operand, GraphqlValue::Null) {
			return null_test(op_name, lhs, is_link);
		}
		if op_name == "in" {
			// SurrealQL's `INSIDE` operator doesn't accept a record ID on the
			// left side; expand `id: { in: [a, b, c] }` into
			// `id = a OR id = b OR id = c`.
			let ids = list_items(operand);
			// Cap list size so a request can't synthesise an unbounded `OR` chain.
			if ids.len() > MAX_ID_IN_LIST {
				return Err(resolver_error(format!(
					"`id.in` accepts at most {MAX_ID_IN_LIST} IDs (got {})",
					ids.len()
				)));
			}
			let tests = ids
				.iter()
				.map(|id| {
					let rid = ids::parse(id, targets, tables)?;
					Ok(binary(
						lhs.clone(),
						BinaryOperator::Equal,
						Value::RecordId(rid).into_literal(),
					))
				})
				.collect::<Result<Vec<_>, GraphqlError>>()?;
			return join(&BinaryOperator::Or, tests)
				.ok_or_else(|| resolver_error("`id.in` must contain at least one ID"));
		}
		if op_name == "range" {
			return translate_id_range(&lhs, operand, targets, tables);
		}
		if op_name == "call" {
			return translate_call(lhs, operand, tables);
		}
		let Some(binary_op) = parse_binary_op(op_name) else {
			return Err(resolver_error(format!("Unsupported ID filter operator: {op_name}")));
		};
		let rid = ids::parse(operand, targets, tables)?;
		Ok(binary(lhs, binary_op, Value::RecordId(rid).into_literal()))
	})
}

// ---------------------------------------------------------------------------
// Advanced filter operators (vector similarity / KNN, full-text matches,
// function-call predicates) — see GitHub issue #7312.
//
// The shared input types registered here are independent of any particular
// table, so they live in the global `types` vector and are reused across every
// filter InputObject that opts in.
// ---------------------------------------------------------------------------

const VECTOR_DISTANCE_ENUM: &str = "VectorDistance";
const NUM_OP_ENUM: &str = "NumericOperator";
const KNN_INPUT: &str = "NearestNeighborInput";
const SIMILARITY_INPUT: &str = "SimilarityInput";
const MATCHES_INPUT: &str = "MatchesInput";
const CALL_INPUT: &str = "CallInput";
const ID_RANGE_INPUT: &str = "IdRangeInput";
const COUNT_FILTER_INPUT: &str = "CountFilterInput";
const ID_FILTER_INPUT: &str = "IdFilterInput";

/// Register the shared InputObject / Enum types used by the advanced filter
/// operators (`nearest`, `similarity`, `matches`, `call`).
///
/// Registered whether a column uses them or not — async-graphql tolerates unused types, and the
/// schema is built once per `DEFINE CONFIG GRAPHQL`. Only the type of `call` depends on
/// `has_functions`: where the config says `FUNCTIONS NONE`, a filter must not call any either, and
/// without the type no filter has the operator.
pub(crate) fn register_filter_helper_types(types: &mut Vec<Type>, has_functions: bool) {
	// `Minkowski(Number)` is intentionally omitted — it takes an extra param
	// that doesn't fit a flat enum; use the `call` operator with
	// `vector::distance::minkowski` if it's needed.
	types.push(Type::Enum(
		Enum::new(VECTOR_DISTANCE_ENUM)
			.description(
				"Vector distance / similarity metric for the `nearest` and `similarity` filter \
				 operators.",
			)
			.item("COSINE")
			.item("EUCLIDEAN")
			.item("MANHATTAN")
			.item("HAMMING")
			.item("JACCARD")
			.item("CHEBYSHEV")
			.item("PEARSON"),
	));

	types.push(Type::Enum(
		Enum::new(NUM_OP_ENUM)
			.description("Comparison operator for the `similarity` and `call` filter operators.")
			.item("EQ")
			.item("NE")
			.item("GT")
			.item("GTE")
			.item("LT")
			.item("LTE"),
	));

	// `nearest` — SurrealQL `<|K, distance|>` operator.
	types.push(Type::InputObject(
		InputObject::new(KNN_INPUT)
			.description(
				"K-nearest-neighbour predicate.  Translates to SurrealQL `field <|k,distance|> to`.",
			)
			.field(InputValue::new("to", TypeRef::named_nn_list_nn(TypeRef::FLOAT)))
			.field(InputValue::new("k", TypeRef::named_nn(TypeRef::INT)))
			.field(InputValue::new("distance", TypeRef::named_nn(VECTOR_DISTANCE_ENUM))),
	));

	// `similarity` — calls `vector::similarity::*` or `vector::distance::*` on
	// the field and target, then compares the result against `value`.
	types.push(Type::InputObject(
		InputObject::new(SIMILARITY_INPUT)
			.description(
				"Vector similarity / distance predicate.  Calls the matching `vector::*` function \
				 on the field and `to`, then compares the result against `value` using `op`.",
			)
			.field(InputValue::new("to", TypeRef::named_nn_list_nn(TypeRef::FLOAT)))
			.field(InputValue::new("distance", TypeRef::named_nn(VECTOR_DISTANCE_ENUM)))
			.field(InputValue::new("op", TypeRef::named_nn(NUM_OP_ENUM)))
			.field(InputValue::new("value", TypeRef::named_nn(TypeRef::FLOAT))),
	));

	// `matches` — SurrealQL `@@` full-text-search operator.
	types.push(Type::InputObject(
		InputObject::new(MATCHES_INPUT)
			.description(
				"Full-text-search predicate.  Translates to SurrealQL `field @@ query`.  Requires \
				 a `DEFINE INDEX … SEARCH ANALYZER …` on the field.",
			)
			.field(InputValue::new("query", TypeRef::named_nn(TypeRef::STRING))),
	));

	// `call` — generic function-call predicate.
	if has_functions {
		types.push(Type::InputObject(
			InputObject::new(CALL_INPUT)
				.description(
					"Generic function-call predicate.  Translates to SurrealQL `fn(field, \
					 ...args) op value`.  Function permissions are enforced at execution time.",
				)
				.field(InputValue::new("fn", TypeRef::named_nn(TypeRef::STRING)))
				.field(InputValue::new("args", TypeRef::named_list("JSON")))
				.field(InputValue::new("op", TypeRef::named_nn(NUM_OP_ENUM)))
				.field(InputValue::new("value", TypeRef::named_nn("JSON"))),
		));
	}

	// `range` — record ID range predicate. See GitHub issue #4555.
	types.push(Type::InputObject(
		InputObject::new(ID_RANGE_INPUT)
			.description(
				"Record ID range predicate. Omitted bounds are unbounded. `inclusive` selects \
				 `..=` (inclusive end) vs the default `..` (exclusive end). At least one of \
				 `from` or `to` must be supplied.",
			)
			.field(InputValue::new("from", TypeRef::named(TypeRef::ID)))
			.field(InputValue::new("to", TypeRef::named(TypeRef::ID)))
			.field(InputValue::new("inclusive", TypeRef::named(TypeRef::BOOLEAN))),
	));

	// Id comparison input shared by every table filter.
	// Registered once globally; the per-table filter just references it by name.
	let id = || TypeRef::named(TypeRef::ID);
	types.push(Type::InputObject(
		InputObject::new(ID_FILTER_INPUT)
			.field(InputValue::new("eq", id()))
			.field(InputValue::new("ne", id()))
			.field(InputValue::new("gt", id()))
			.field(InputValue::new("gte", id()))
			.field(InputValue::new("lt", id()))
			.field(InputValue::new("lte", id()))
			.field(InputValue::new("in", TypeRef::named_nn_list(TypeRef::ID)))
			// `range` accepts a `{ from, to, inclusive }` input — see GitHub issue #4555.
			.field(InputValue::new("range", TypeRef::named(ID_RANGE_INPUT))),
	));

	// `CountFilterInput` — numeric comparison input used by relation `count`
	// predicates. See GitHub issue #4554.
	types.push(Type::InputObject(
		InputObject::new(COUNT_FILTER_INPUT)
			.description(
				"Numeric comparison applied to the count of a relation (graph) traversal in a \
				 WHERE clause. Multiple operators in one object combine with implicit AND.",
			)
			.field(InputValue::new("eq", TypeRef::named(TypeRef::INT)))
			.field(InputValue::new("ne", TypeRef::named(TypeRef::INT)))
			.field(InputValue::new("gt", TypeRef::named(TypeRef::INT)))
			.field(InputValue::new("gte", TypeRef::named(TypeRef::INT)))
			.field(InputValue::new("lt", TypeRef::named(TypeRef::INT)))
			.field(InputValue::new("lte", TypeRef::named(TypeRef::INT))),
	));

	types.push(Type::Object(connections::page_info_type()));
}

fn distance_variant(name: &str) -> Option<crate::catalog::Distance> {
	use crate::catalog::Distance;
	match name {
		"COSINE" => Some(Distance::Cosine),
		"EUCLIDEAN" => Some(Distance::Euclidean),
		"MANHATTAN" => Some(Distance::Manhattan),
		"HAMMING" => Some(Distance::Hamming),
		"JACCARD" => Some(Distance::Jaccard),
		"CHEBYSHEV" => Some(Distance::Chebyshev),
		"PEARSON" => Some(Distance::Pearson),
		_ => None,
	}
}

/// Cosine/Jaccard/Pearson have dedicated *similarity* functions
/// (higher = closer); the others fall back to the corresponding *distance*
/// function (lower = closer).
fn distance_function_name(name: &str) -> Option<&'static str> {
	match name {
		"COSINE" => Some("vector::similarity::cosine"),
		"JACCARD" => Some("vector::similarity::jaccard"),
		"PEARSON" => Some("vector::similarity::pearson"),
		"EUCLIDEAN" => Some("vector::distance::euclidean"),
		"MANHATTAN" => Some("vector::distance::manhattan"),
		"HAMMING" => Some("vector::distance::hamming"),
		"CHEBYSHEV" => Some("vector::distance::chebyshev"),
		_ => None,
	}
}

fn num_op_to_binop(name: &str) -> Option<BinaryOperator> {
	match name {
		"EQ" => Some(BinaryOperator::Equal),
		"NE" => Some(BinaryOperator::NotEqual),
		"GT" => Some(BinaryOperator::MoreThan),
		"GTE" => Some(BinaryOperator::MoreThanEqual),
		"LT" => Some(BinaryOperator::LessThan),
		"LTE" => Some(BinaryOperator::LessThanEqual),
		_ => None,
	}
}

/// Extract an enum token (`GraphqlValue::Enum` or `GraphqlValue::String`) by name from
/// an InputObject, returning a resolver error if missing or wrong-typed.
fn take_enum<'a>(
	obj: &'a IndexMap<Name, GraphqlValue>,
	key: &str,
) -> Result<&'a str, GraphqlError> {
	let Some(v) = obj.get(key) else {
		return Err(resolver_error(format!("missing `{key}` in filter operator input")));
	};
	if let GraphqlValue::Enum(n) = v {
		Ok(n.as_str())
	} else if let GraphqlValue::String(s) = v {
		Ok(s.as_str())
	} else {
		Err(resolver_error(format!("`{key}` must be an enum or string")))
	}
}

/// Translate a `NearestNeighborInput` GraphqlValue object into
/// `Expr::Binary { left: field, op: NearestNeighbor::K(k, dist), right: to }`.
fn translate_nearest(field: Expr, val: &GraphqlValue) -> Result<Expr, GraphqlError> {
	use crate::expr::operator::NearestNeighbor;
	let obj = val.as_object().ok_or(resolver_error("`nearest` value must be an object"))?;

	let k = obj
		.get("k")
		.and_then(|v| v.as_i64())
		.ok_or(resolver_error("`nearest.k` must be an integer"))?;
	let k: u32 =
		u32::try_from(k.max(0)).map_err(|_| resolver_error("`nearest.k` does not fit in a u32"))?;

	let dist_name = take_enum(obj, "distance")?;
	let dist = distance_variant(dist_name)
		.ok_or_else(|| resolver_error(format!("Unknown distance metric: {dist_name}")))?;

	let to_val = obj.get("to").ok_or(resolver_error("`nearest.to` is required"))?;
	let to = graphql_to_sql_kind(to_val, Kind::Array(Box::new(Kind::Float), None))?;

	Ok(Expr::Binary {
		left: Box::new(field),
		op: BinaryOperator::NearestNeighbor(Box::new(NearestNeighbor::K(k, dist.into()))),
		right: Box::new(to.into_literal()),
	})
}

/// Translate a `SimilarityInput` GraphqlValue into `vector::*(field, to) <op> value`, which holds
/// for no record that lacks the vector.
fn translate_similarity(field: Expr, val: &GraphqlValue) -> Result<Expr, GraphqlError> {
	let obj = val.as_object().ok_or(resolver_error("`similarity` value must be an object"))?;

	let dist_name = take_enum(obj, "distance")?;
	let fn_name = distance_function_name(dist_name)
		.ok_or_else(|| resolver_error(format!("Unknown distance metric: {dist_name}")))?;

	let op_name = take_enum(obj, "op")?;
	let op = num_op_to_binop(op_name)
		.ok_or_else(|| resolver_error(format!("Unknown comparison op: {op_name}")))?;

	let value = obj.get("value").ok_or(resolver_error("`similarity.value` is required"))?;
	let value = graphql_to_sql_kind(value, Kind::Float)?;

	let to_val = obj.get("to").ok_or(resolver_error("`similarity.to` is required"))?;
	let to = graphql_to_sql_kind(to_val, Kind::Array(Box::new(Kind::Float), None))?;

	let measure = call(fn_name, vec![field.clone(), to.into_literal()]);
	Ok(only_for("type::is_array", field, binary(measure, op, value.into_literal())))
}

/// Translate a `MatchesInput` GraphqlValue into `field @@ query`.
fn translate_matches(field: Expr, val: &GraphqlValue) -> Result<Expr, GraphqlError> {
	use crate::expr::operator::{BooleanOperator, MatchesOperator};
	let obj = val.as_object().ok_or(resolver_error("`matches` value must be an object"))?;
	let q = obj
		.get("query")
		.and_then(|v| {
			if let GraphqlValue::String(s) = v {
				Some(s.as_str())
			} else {
				None
			}
		})
		.ok_or(resolver_error("`matches.query` must be a string"))?;
	let query = graphql_to_sql_kind(&GraphqlValue::String(q.to_string()), Kind::String)?;
	Ok(Expr::Binary {
		left: Box::new(field),
		op: BinaryOperator::Matches(MatchesOperator {
			rf: None,
			operator: BooleanOperator::And,
		}),
		right: Box::new(query.into_literal()),
	})
}

/// Translate a `CallInput` GraphqlValue into `fn(field, ...args) <op> value`.
fn translate_call(field: Expr, val: &GraphqlValue, tables: &Tables) -> Result<Expr, GraphqlError> {
	let obj = val.as_object().ok_or(resolver_error("`call` value must be an object"))?;

	let fn_name = obj
		.get("fn")
		.and_then(|v| {
			if let GraphqlValue::String(s) = v {
				Some(s.as_str())
			} else {
				None
			}
		})
		.ok_or(resolver_error("`call.fn` must be a string"))?;
	tables.calls.check(fn_name)?;

	let mut args: Vec<Expr> = vec![field];
	if let Some(args_val) = obj.get("args")
		&& !matches!(args_val, GraphqlValue::Null)
	{
		let list = args_val.as_list().ok_or(resolver_error("`call.args` must be a list"))?;
		for a in list {
			let v = graphql_to_sql_kind(a, Kind::Any)?;
			args.push(v.into_literal());
		}
	}

	let op_name = take_enum(obj, "op")?;
	let op = num_op_to_binop(op_name)
		.ok_or_else(|| resolver_error(format!("Unknown comparison op: {op_name}")))?;

	let value = obj.get("value").ok_or(resolver_error("`call.value` is required"))?;
	let value = graphql_to_sql_kind(value, Kind::Any)?;

	// User-defined functions (`fn::name`) dispatch via `Function::Custom`; the
	// engine prepends the `fn::` prefix itself. Built-in functions
	// (`string::len`, `vector::*`, …) dispatch via `Function::Normal`.
	let receiver = if let Some(custom) = fn_name.strip_prefix("fn::") {
		Function::Custom(custom.to_string())
	} else {
		Function::Normal(fn_name.to_string())
	};

	let call = Expr::FunctionCall(Box::new(FunctionCall {
		receiver,
		arguments: args,
	}));

	Ok(Expr::Binary {
		left: Box::new(call),
		op,
		right: Box::new(value.into_literal()),
	})
}

// ---------------------------------------------------------------------------
// Aggregations — `{list}Aggregate(filter, groupBy): [{Type}Aggregate!]!`
// See GitHub issue #7312.
// ---------------------------------------------------------------------------

/// Wrapper for a single row of the aggregate result.  Field resolvers on the
/// generated `{Type}Aggregate` Object downcast their parent to this type
/// and pull the corresponding key: `count`, or the one [`AggregatePlan`] gave a column.
struct AggregateRow(SurObject);

impl AggregateRow {
	fn get(&self, key: &str) -> Value {
		self.0.get(key).cloned().unwrap_or(Value::None)
	}
}

/// The statistics of a numeric column: the suffix of the field, the function, and whether the
/// result has the type of the column.
///
/// `math::mean` always returns a Number, and `math::sum` widens, so these two have the tolerant
/// `Number` type and a sum of decimals is not truncated.
const STATISTICS: [(&str, &str, bool); 4] = [
	("min", "math::min", true),
	("max", "math::max", true),
	("sum", "math::sum", false),
	("avg", "math::mean", false),
];

/// The query behind an aggregate field.
struct AggregatePlan {
	/// What rows can be grouped by: the enum value, the key in the row, and the column.
	groups: Vec<(String, String, Idiom)>,
	statistics: Vec<Statistic>,
}

struct Statistic {
	/// The field that shows it.
	name: String,
	/// The key in the row.
	key: String,
	function: &'static str,
	column: Idiom,
}

/// Whether the values of a column are numbers.
fn is_numeric(column: &Column) -> bool {
	simplify(&column.kind).0.is_numeric()
}

/// Register the `{Type}Aggregate` Object type along with the
/// `{Type}GroupByField` enum.
///
/// Numeric columns have statistics. Every other column can be grouped by, and is a field that
/// holds its value for the group.
fn register_aggregate_types(table: &Table, registry: &mut Registry) -> AggregatePlan {
	let type_name = naming::aggregate_object_type_name(&table.type_name);
	let columns = flat_columns(&table.columns);
	let mut object = Object::new(&type_name).description(format!(
		"Aggregation row for `{}`. `count` is always set; numeric `{{field}}Min/Max/Sum/Avg` are \
		 filled per numeric field; group-key columns hold the value of each requested `groupBy` \
		 field for the row.",
		table.type_name
	));
	// The first claim on a new type, so nobody else can have it.
	let _ = registry.claim_field(&type_name, "count", "the API itself");
	object = object.field(known_field("count", TypeRef::named_nn(TypeRef::INT), |ctx| {
		let count = expect_parent::<AggregateRow>(ctx)?.get("count");
		Ok(Some(Answer::Plain(sql_value_to_graphql_value(count)?)))
	}));

	let mut plan = AggregatePlan {
		groups: Vec::new(),
		statistics: Vec::new(),
	};
	let mut groupable = Vec::new();
	for (index, flat) in columns.iter().enumerate() {
		if is_numeric(&flat.column) {
			continue;
		}
		let what = format!("the group key for {}", flat.column.label);
		let name = &flat.name;
		if registry
			.attempt_or_leave_out(&what, |registry| {
				registry.claim_field(&type_name, name, &flat.column.label)
			})
			.is_none()
		{
			continue;
		}
		let key = format!("g{index}");
		let column = Arc::clone(&flat.column);
		let row_key = key.clone();
		object = object.field(answers::field(name, unwrap_type(column.ty.clone()), move |ctx| {
			let column = Arc::clone(&column);
			let row_key = row_key.clone();
			async move {
				let value = expect_parent::<AggregateRow>(&ctx)?.get(&row_key);
				column.show(&ctx, value, None).await
			}
			.boxed()
		}));
		plan.groups.push((naming::field_enum_value(name), key, flat.idiom.clone()));
		groupable.push(flat);
	}
	for (index, flat) in columns.iter().enumerate() {
		if !is_numeric(&flat.column) {
			continue;
		}
		for (suffix, function, keeps_type) in STATISTICS {
			let name = naming::aggregate_stat_field_name(&flat.name, suffix);
			let what = format!("the statistic `{name}` of {}", flat.column.label);
			let key = format!("s{index}_{suffix}");
			let field = registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field(&type_name, &name, &flat.column.label)?;
				let ty = if keeps_type {
					unwrap_type(flat.column.ty.clone())
				} else {
					TypeRef::named("Number")
				};
				let row_key = key.clone();
				// A number without a GraphQL representation is null rather than failing the field:
				// the `-Infinity`, `Infinity` and `NaN` that `math::max`, `math::min` and
				// `math::mean` answer for no values, which is what every column of a `GROUP ALL`
				// over no rows holds.
				Ok(known_field(&name, ty, move |ctx| {
					let value = expect_parent::<AggregateRow>(ctx)?.get(&row_key);
					let value = sql_value_to_graphql_value(value)?;
					Ok((value != GraphqlValue::Null).then_some(Answer::Plain(value)))
				}))
			});
			if let Some(field) = field {
				object = object.field(field);
				plan.statistics.push(Statistic {
					name,
					key,
					function,
					column: flat.idiom.clone(),
				});
			}
		}
	}
	registry.push(object);

	let enum_name = naming::aggregate_groupable_enum_name(&table.type_name);
	let mut values = enum_values(&enum_name, &[], groupable.into_iter(), "group by", registry);
	if values.is_empty() {
		// async-graphql disallows empty enums — emit a single placeholder so
		// the type stays valid even for tables with only numeric fields.
		values.push(NO_GROUP.to_owned());
	}
	registry.push(Enum::new(&enum_name).items(values).description(format!(
		"Fields of `{}` that can be used as `groupBy` keys in the aggregate query.",
		table.type_name
	)));
	plan
}

/// The one value of an enum of columns to group by when there are none.
const NO_GROUP: &str = "NONE";

/// Build the `{list}Aggregate(filter, groupBy): [{Type}Aggregate!]!`
/// Query field.
fn make_table_aggregate_field(table: &Table, field_name: &str, registry: &mut Registry) -> Field {
	let plan = Arc::new(register_aggregate_types(table, registry));
	let tb_name = table.name.clone();
	let type_name = &table.type_name;
	answers::field(
		field_name,
		TypeRef::named_nn_list_nn(naming::aggregate_object_type_name(type_name)),
		move |ctx| {
			let tb_name = tb_name.clone();
			let plan = Arc::clone(&plan);
			async move {
				let args = answers::arguments(&ctx);
				let cond = parse_filter_arg(&args, table_of(&ctx, &tb_name)?, Tables::of(&ctx)?)?;
				let groups = parse_group_by_arg(&args, &plan)?;
				let mut stmt = select_all(vec![Expr::Table(tb_name)], None);
				stmt.cond = cond.map(Cond);
				// A fragment of the row that comes later finds its statistics in the row as well.
				let asked = ctx.data_opt::<Asked>();
				let statistics = plan
					.statistics
					.iter()
					.filter(|statistic| asked.is_none_or(|asked| asked.has_ever(&statistic.name)));
				stmt.fields = Fields::Select(aggregate_selection(statistics, &groups));
				// Always set a `GROUP` clause so aggregate functions like
				// `math::mean(price)` collect values across rows.  An empty
				// `Groups(vec![])` is SurrealQL's `GROUP ALL`, which collapses
				// every row into a single aggregate result.
				stmt.group = Some(Groups(
					groups.iter().map(|(key, _)| Group(Idiom::field((*key).to_owned()))).collect(),
				));
				let rows = execute_select(&ctx, stmt).await?;
				Ok(Some(Answer::List(
					rows.into_iter().map(|row| Answer::thing(AggregateRow(row))).collect(),
				)))
			}
			.boxed()
		},
	)
	.description(format!(
		"Aggregation query over `{}`. Returns `count` plus per-numeric-field `min/max/sum/avg`. \
		 Group rows by one or more non-numeric fields via the `groupBy` argument.",
		table.name
	))
	.argument(InputValue::new("filter", TypeRef::named(naming::filter_input_name(type_name))))
	.argument(InputValue::new(
		"groupBy",
		TypeRef::named_list(naming::aggregate_groupable_enum_name(type_name)),
	))
}

/// Parse the optional `groupBy` argument: the key in the row and the column of each group.
fn parse_group_by_arg<'a>(
	args: &IndexMap<Name, GraphqlValue>,
	plan: &'a AggregatePlan,
) -> Result<Vec<(&'a str, &'a Idiom)>, GraphqlError> {
	let mut groups: Vec<(&str, &Idiom)> = Vec::new();
	let Some(group_by) = args.get("groupBy").filter(|v| !matches!(v, GraphqlValue::Null)) else {
		return Ok(groups);
	};
	for value in list_items(group_by) {
		// The enum allows `null` in the list.
		if matches!(value, GraphqlValue::Null) {
			continue;
		}
		let name = enum_name(value)
			.ok_or_else(|| resolver_error("`groupBy` items must be enum values"))?;
		if let Some((_, key, idiom)) = plan.groups.iter().find(|(value, ..)| value == name) {
			if !groups.iter().any(|(known, _)| known == key) {
				groups.push((key, idiom));
			}
		} else if name != NO_GROUP {
			return Err(resolver_error(format!("Cannot group by `{name}`")));
		}
	}
	Ok(groups)
}

/// What an aggregate query selects:
/// `count() AS count, math::*(F) AS …`, plus each groupBy field.
fn aggregate_selection<'a>(
	statistics: impl Iterator<Item = &'a Statistic>,
	groups: &[(&str, &Idiom)],
) -> Vec<SelectField> {
	let select = |expr: Expr, key: &str| {
		SelectField::Single(Selector {
			expr,
			alias: Some(Idiom::field(key.to_owned())),
		})
	};
	let mut fields = vec![select(call("count", vec![]), "count")];
	for statistic in statistics {
		let value = Expr::Idiom(statistic.column.clone());
		fields.push(select(call(statistic.function, vec![value]), &statistic.key));
	}
	for (key, idiom) in groups {
		fields.push(select(Expr::Idiom((*idiom).clone()), key));
	}
	fields
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The expression the parser makes of `src`.
	fn parsed(src: &str) -> Expr {
		crate::syn::expr(src).unwrap_or_else(|error| panic!("{src}: {error}"))
	}

	#[test]
	fn many_conditions_are_joined_in_their_order_without_getting_deep() {
		fn walk(expr: &Expr, depth: usize, deepest: &mut usize, conds: &mut Vec<Expr>) {
			if let Expr::Binary {
				left,
				right,
				..
			} = expr
			{
				walk(left, depth + 1, deepest, conds);
				walk(right, depth + 1, deepest, conds);
			} else {
				*deepest = depth.max(*deepest);
				conds.push(expr.clone());
			}
		}
		assert_eq!(join(&BinaryOperator::And, []), None);
		for (count, depth) in [(1, 0), (2, 1), (3, 2), (5, 3), (100_000, 17)] {
			let conds: Vec<Expr> = (0..count).map(integer).collect();
			let joined = join(&BinaryOperator::Or, conds.clone()).unwrap();
			let (mut deepest, mut found) = (0, Vec::new());
			walk(&joined, 0, &mut deepest, &mut found);
			assert_eq!(deepest, depth, "{count} conditions");
			assert!(found == conds, "{count} conditions are in another order");
		}
	}

	#[test]
	fn expressions_are_what_the_parser_makes_of_their_text() {
		let home = |key: &str| RecordId::new("home".into(), key.to_owned());
		for (dir, src) in [(Dir::Out, "home:a->has_image"), (Dir::In, "home:a<-has_image")] {
			assert_eq!(traverse(&home("a"), "has_image".into(), dir), parsed(src), "{src}");
		}
		assert_eq!(
			only_for(
				"type::is_string",
				Expr::Idiom(Idiom::field("nick".to_owned())),
				call(
					"string::contains",
					vec![
						Expr::Idiom(Idiom::field("nick".to_owned())),
						Value::from("x").into_literal()
					]
				)
			),
			parsed("type::is_string(nick) AND string::contains(nick, 'x')")
		);
	}
}
