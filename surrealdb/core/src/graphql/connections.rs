//! Cursor connections, as the [GraphQL Cursor Connections Specification][spec] describes them and
//! Relay pages with.
//!
//! There are three, and all of them give a [`Page`]:
//!
//! - over the records of a table (`homesConnection`),
//! - over a relation, from either of its ends (`home.hasImageConnection`). The records at the other
//!   end are the nodes, and the edges have the columns of the relation,
//! - over a list inside a record, of objects or of links (`home.informationConnection`).
//!
//! The first two read one page from the database. A cursor there is the place of a row in the
//! order of the query, made of the values the query orders by, so a page starts where the last one
//! ended even when rows have come or gone since. The third has its list already, and a cursor is a
//! position in it.
//!
//! Whether there are more pages on the far side of a cursor, and how many items there are at all,
//! takes queries of its own. They run only when the client asks.
//!
//! [spec]: https://relay.dev/graphql/connections.htm

use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{Field, InputValue, Object, ResolverContext, TypeRef};
use async_graphql::{Name, Value as GraphqlValue};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::FutureExt;
use surrealdb_types::ToSql;

use super::answers::{self, Answer, Found, expect_parent, known_field, parent};
use super::columns::{self, Column, Owner, load_records, table_label};
use super::error::{GraphqlError, resolver_error, schema_error};
use super::registry::{Registry, Table, Tables};
use super::schema::{TypeScope, kind_to_type, sql_value_to_graphql_value};
use super::tables::{
	CachedRecord, SortKey, binary, call, execute_select, integer, join, order_by, parse_count_arg,
	parse_filter_arg, parse_order_arg, parse_version_arg, relation_source, select_all,
	skip_unasked, table_of,
};
use super::{ids, naming};
use crate::catalog::FieldDefinition;
use crate::expr::field::{Field as SelectField, Selector};
use crate::expr::group::Groups;
use crate::expr::statements::SelectStatement;
use crate::expr::{
	BinaryOperator, Cond, Dir, Expr, Fields, Idiom, Kind, Limit, Literal, Part, PrefixOperator,
};
use crate::val::{Array, Datetime, Object as SurObject, RecordId, TableName, Value};

/// The type of the metadata of every page.
const PAGE_INFO_TYPE: &str = "PageInfo";

/// How many edges a page has when the client does not say.
const DEFAULT_PAGE_SIZE: u32 = 20;

/// How many edges a page read from the database has at most, whatever the client says.
const MAX_PAGE_SIZE: u32 = 1000;

/// One page of a connection.
struct Page {
	edges: Vec<Arc<Edge>>,
	/// Whether there are items before the first edge, and after the last.
	before: More,
	after: More,
	/// How many items there are in all, whatever the page.
	count: Count,
}

/// What the fields of a connection read from.
struct Connection(Arc<Page>);

/// What the fields of `PageInfo` read from.
struct PageInfo(Arc<Page>);

/// One edge of a connection.
struct Edge {
	cursor: String,
	node: Answer,
	/// The record of the relation the edge stands for.
	relation: Option<CachedRecord>,
}

enum More {
	Known(bool),
	/// There are more when this query finds a row.
	Ask(Box<SelectStatement>),
}

enum Count {
	Known(usize),
	/// The one row of this query has the `count`.
	Ask(Box<SelectStatement>),
}

/// The relation the edge the field belongs to stands for.
pub(crate) fn relation_of<'a>(ctx: &ResolverContext<'a>) -> Option<&'a CachedRecord> {
	parent::<Edge>(ctx)?.relation.as_ref()
}

impl More {
	async fn resolve(&self, ctx: &ResolverContext<'_>) -> Found {
		let more = match self {
			More::Known(more) => *more,
			More::Ask(stmt) => !execute_select(ctx, (**stmt).clone()).await?.is_empty(),
		};
		Ok(Some(Answer::Plain(GraphqlValue::Boolean(more))))
	}
}

impl Count {
	async fn resolve(&self, ctx: &ResolverContext<'_>) -> Found {
		let count = match self {
			Count::Known(count) => GraphqlValue::from(*count),
			Count::Ask(stmt) => {
				let rows = execute_select(ctx, (**stmt).clone()).await?;
				let count = rows.first().and_then(|row| row.get("count")).cloned();
				sql_value_to_graphql_value(count.unwrap_or(Value::from(0)))?
			}
		};
		Ok(Some(Answer::Plain(count)))
	}
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// The `PageInfo` object.
pub(crate) fn page_info_type() -> Object {
	let boolean = || TypeRef::named_nn(TypeRef::BOOLEAN);
	let cursor = |edge: Option<&Arc<Edge>>| {
		Ok(edge.map(|edge| Answer::Plain(GraphqlValue::String(edge.cursor.clone()))))
	};
	Object::new(PAGE_INFO_TYPE)
		.description(
			"Cursor pagination metadata. `hasNextPage` / `hasPreviousPage` are computed \
			 from the over-fetch on the requested direction; the opposite-direction flag \
			 runs a small probe query when actually selected by the client.",
		)
		.field(answers::field("hasNextPage", boolean(), |ctx| {
			async move { expect_parent::<PageInfo>(&ctx)?.0.after.resolve(&ctx).await }.boxed()
		}))
		.field(answers::field("hasPreviousPage", boolean(), |ctx| {
			async move { expect_parent::<PageInfo>(&ctx)?.0.before.resolve(&ctx).await }.boxed()
		}))
		.field(known_field("startCursor", TypeRef::named(TypeRef::STRING), move |ctx| {
			cursor(expect_parent::<PageInfo>(ctx)?.0.edges.first())
		}))
		.field(known_field("endCursor", TypeRef::named(TypeRef::STRING), move |ctx| {
			cursor(expect_parent::<PageInfo>(ctx)?.0.edges.last())
		}))
}

/// The types of one connection.
struct ConnectionTypes {
	connection: String,
	edge: String,
	/// What reports call the connection.
	owner: String,
	/// What the descriptions say it is a connection of.
	of: String,
	node: TypeRef,
	node_description: &'static str,
}

impl ConnectionTypes {
	/// Register the two types. The edges have the fields `edge_fields` gives besides their own.
	fn register(
		self,
		registry: &mut Registry,
		edge_fields: impl FnOnce(&str, &mut Registry) -> Vec<Field>,
	) -> Result<(), GraphqlError> {
		registry.claim_type(&self.connection, &self.owner)?;
		registry.claim_type(&self.edge, &self.owner)?;
		let mut edge = Object::new(&self.edge)
			.description(format!("An edge in the generated `{}` connection.", self.of))
			.field(
				known_field("cursor", TypeRef::named_nn(TypeRef::STRING), |ctx| {
					let cursor = expect_parent::<Edge>(ctx)?.cursor.clone();
					Ok(Some(Answer::Plain(GraphqlValue::String(cursor))))
				})
				.description("An opaque cursor for this edge."),
			)
			.field(
				known_field("node", TypeRef::NonNull(Box::new(self.node)), |ctx| {
					Ok(Some(expect_parent::<Edge>(ctx)?.node.clone()))
				})
				.description(self.node_description),
			);
		for name in ["cursor", "node"] {
			registry.claim_field(&self.edge, name, "the API itself")?;
		}
		for field in edge_fields(&self.edge, registry) {
			edge = edge.field(field);
		}
		registry.push(edge);
		registry.push(
			Object::new(&self.connection)
				.description(format!("A Relay-style connection for `{}` records.", self.of))
				.field(
					known_field("edges", TypeRef::named_nn_list_nn(&self.edge), |ctx| {
						let page = &expect_parent::<Connection>(ctx)?.0;
						let edges = page.edges.iter().cloned();
						Ok(Some(Answer::List(
							edges.map(|edge| Answer::Thing(edge, None)).collect(),
						)))
					})
					.description("The edges in this page of the connection."),
				)
				.field(
					known_field("pageInfo", TypeRef::named_nn(PAGE_INFO_TYPE), |ctx| {
						let page = &expect_parent::<Connection>(ctx)?.0;
						Ok(Some(Answer::thing(PageInfo(Arc::clone(page)))))
					})
					.description("Pagination metadata for this connection."),
				)
				.field(
					answers::field("totalCount", TypeRef::named(TypeRef::INT), |ctx| {
						async move { expect_parent::<Connection>(&ctx)?.0.count.resolve(&ctx).await }
							.boxed()
					})
					.description(
						"The total number of matching records before pagination is applied.",
					),
				),
		);
		Ok(())
	}
}

/// Give a connection field the arguments that say which page it is about.
fn with_paging_arguments(field: Field) -> Field {
	let argument = |name: &str, ty: &str, description: &str| {
		InputValue::new(name, TypeRef::named(ty)).description(description)
	};
	field
		.argument(argument("first", TypeRef::INT, "Return the first n items from this connection."))
		.argument(argument("after", TypeRef::STRING, "Return items after the specified cursor."))
		.argument(argument("last", TypeRef::INT, "Return the last n items from this connection."))
		.argument(argument("before", TypeRef::STRING, "Return items before the specified cursor."))
}

/// Give a connection field the arguments that say which records of `type_name` it is about.
fn with_query_arguments(field: Field, type_name: &str) -> Field {
	let filter = naming::filter_input_name(type_name);
	field
		.argument(InputValue::new("order", TypeRef::named(naming::order_input_name(type_name))))
		.argument(InputValue::new("filter", TypeRef::named(&filter)))
		.argument(InputValue::new("where", TypeRef::named(filter)))
}

// ---------------------------------------------------------------------------
// The connections
// ---------------------------------------------------------------------------

/// The connection over the records of a table, as the root field `field_name`.
pub(crate) fn table_connection_field(
	table: &Table,
	field_name: &str,
	registry: &mut Registry,
) -> Result<Field, GraphqlError> {
	let connection = naming::connection_type_name(&table.type_name);
	ConnectionTypes {
		connection: connection.clone(),
		edge: naming::edge_type_name(&table.type_name),
		owner: table_label(&table.name),
		of: table.name.to_string(),
		node: TypeRef::named(&table.type_name),
		node_description: "The item exposed at the end of this edge.",
	}
	.register(registry, |_, _| Vec::new())?;

	let tb_name = table.name.clone();
	let field = answers::field(field_name, TypeRef::named_nn(connection), move |ctx| {
		let tb_name = tb_name.clone();
		async move {
			let args = answers::arguments(&ctx);
			let table = table_of(&ctx, &tb_name)?;
			let version = parse_version_arg(&args)?;
			let query = Query {
				what: Expr::Table(tb_name),
				conds: parse_filter_arg(&args, table, Tables::of(&ctx)?)?.into_iter().collect(),
				keys: sort_keys(&args, table)?,
				table,
				version,
			};
			let mut rows = query.read(&ctx, &Window::parse(&args)?).await?;
			let mut edges = Vec::with_capacity(rows.rows.len());
			for row in std::mem::take(&mut rows.rows) {
				let cursor = query.cursor(&row);
				edges.extend(CachedRecord::new(row, version).map(|record| Edge {
					cursor,
					node: Answer::thing(record),
					relation: None,
				}));
			}
			Ok(Some(rows.page(edges)))
		}
		.boxed()
	})
	.description(format!(
		"Cursor-paginated `{}` list. Forward: `first` with `after`. Backward: `last` with `before`. \
		 A page has {DEFAULT_PAGE_SIZE} edges unless the client says otherwise, and at most \
		 {MAX_PAGE_SIZE}.",
		table.name
	));
	Ok(with_query_arguments(with_paging_arguments(field), &table.type_name)
		.argument(InputValue::new("version", TypeRef::named(TypeRef::STRING))))
}

/// A relation as the records at one of its ends see it.
pub(crate) struct RelationEnd<'a> {
	/// The type of these records, and its field for the relation.
	pub owner: &'a str,
	pub field: &'a str,
	pub relation: &'a TableName,
	pub relation_type: &'a str,
	pub dir: Dir,
	/// The tables of the records at the other end. None when the relation does not say.
	pub targets: &'a [TableName],
}

/// The connection over a relation, beside the field that lists its records. `fds` are the fields of
/// the relation.
pub(crate) fn relation_connection_field(
	end: &RelationEnd<'_>,
	fds: &[FieldDefinition],
	registry: &mut Registry,
) -> Result<Field, GraphqlError> {
	let field_name = naming::connection_field_name(end.field);
	let owner = format!("the connection of the relation field `{}` of `{}`", end.field, end.owner);
	registry.claim_field(end.owner, &field_name, &owner)?;

	let targets: Vec<TableName> =
		end.targets.iter().filter(|table| registry.table_type(table).is_some()).cloned().collect();
	if targets.is_empty() && !end.targets.is_empty() {
		return Err(schema_error("the API does not show the records at its other end"));
	}
	// Whether there are edges to records of tables the API does not show.
	let partial = targets.is_empty() || targets.len() < end.targets.len();
	let tagged = targets.len() != 1;
	let node = kind_to_type(
		&Kind::Record(targets.clone()),
		registry,
		&TypeScope {
			is_input: false,
			enum_scope: None,
			owner: &owner,
			object: None,
		},
	)?;

	let base = naming::owned_connection_base(end.owner, end.field);
	let connection = naming::connection_type_name(&base);
	ConnectionTypes {
		connection: connection.clone(),
		edge: naming::edge_type_name(&base),
		owner,
		of: end.relation_type.to_owned(),
		node: super::schema::unwrap_type(node),
		node_description: "The target node connected by this relation.",
	}
	.register(registry, |edge, registry| {
		// The columns of the relation, except for what the edge itself stands for.
		let owner = Owner::new(edge, end.relation_type, table_label(end.relation));
		let columns = columns::build(fds, &owner, &["id", "in", "out"], registry);
		columns::fields_of(&columns, &owner, registry)
	})?;

	let relation = end.relation.clone();
	let dir = end.dir;
	let field = answers::field(field_name, TypeRef::named_nn(connection), move |ctx| {
		let relation = relation.clone();
		let targets = targets.clone();
		async move {
			let record: &CachedRecord = expect_parent(&ctx)?;
			let version = record.version;
			let args = answers::arguments(&ctx);
			let table = table_of(&ctx, &relation)?;
			let tables = Tables::of(&ctx)?;
			let other = if matches!(dir, Dir::In) {
				"in"
			} else {
				"out"
			};

			// An edge is there when its node is: the record exists, the caller may see it, and the
			// API shows its table. The count is that of the edges.
			let (what, among) = relation_source(&ctx, record, table, dir).await?;
			let mut conds = Vec::from_iter(among);
			conds.push(call("record::exists", vec![Expr::Idiom(Idiom::field(other.to_owned()))]));
			if partial {
				let shown: Vec<Value> = if targets.is_empty() {
					tables.names().map(|name| Value::from(name.as_str())).collect()
				} else {
					targets.iter().map(|name| Value::from(name.as_str())).collect()
				};
				conds.push(binary(
					call("record::tb", vec![Expr::Idiom(Idiom::field(other.to_owned()))]),
					BinaryOperator::Inside,
					Value::from(shown).into_literal(),
				));
			}
			conds.extend(parse_filter_arg(&args, table, tables)?);
			let query = Query {
				what,
				conds,
				keys: sort_keys(&args, table)?,
				table,
				version,
			};
			let mut rows = query.read(&ctx, &Window::parse(&args)?).await?;

			let node_of = |row: &SurObject| {
				if let Some(Value::RecordId(rid)) = row.get(other) {
					Some(rid.clone())
				} else {
					None
				}
			};
			let nodes =
				load_records(&ctx, rows.rows.iter().filter_map(node_of).collect(), version).await?;
			let mut edges = Vec::with_capacity(rows.rows.len());
			for row in std::mem::take(&mut rows.rows) {
				let node = node_of(&row).and_then(|rid| nodes.answer(&rid, tagged));
				let cursor = query.cursor(&row);
				if let (Some(node), Some(relation)) = (node, CachedRecord::new(row, version)) {
					edges.push(Edge {
						cursor,
						node,
						relation: Some(relation),
					});
				}
			}
			Ok(Some(rows.page(edges)))
		}
		.boxed()
	})
	.description(format!("Cursor-paginated view of `{}`.", end.field));
	Ok(with_query_arguments(with_paging_arguments(field), end.relation_type))
}

/// The connection over a list in a record, beside the field that shows the whole list.
pub(crate) fn list_connection_field(
	column: &Arc<Column>,
	owner: &Owner,
	registry: &mut Registry,
) -> Result<Field, GraphqlError> {
	let field_name = naming::connection_field_name(&column.name);
	let label = format!("the connection of {}", column.label);
	registry.claim_field(&owner.type_name, &field_name, &label)?;
	let base = naming::owned_connection_base(&owner.type_name, &column.name);
	let connection = naming::connection_type_name(&base);
	let node = column.node_type();
	ConnectionTypes {
		connection: connection.clone(),
		edge: naming::edge_type_name(&base),
		owner: label,
		of: node.clone(),
		node: TypeRef::named(node),
		node_description: "The item exposed at the end of this edge.",
	}
	.register(registry, |_, _| Vec::new())?;

	let nullable = !column.is_never_null();
	let ty = if nullable {
		TypeRef::named(connection)
	} else {
		TypeRef::named_nn(connection)
	};
	let description = format!("Cursor-paginated view of `{}`.", column.name);
	let column = Arc::clone(column);
	let field = answers::field(field_name, ty, move |ctx| {
		let column = Arc::clone(&column);
		async move {
			let window = Window::parse(&answers::arguments(&ctx))?;
			let (value, version) = column.value(&ctx).await?;
			if nullable && matches!(value, Value::None | Value::Null) {
				return Ok(None);
			}
			let nodes = column.nodes(&ctx, value, version).await?;
			Ok(Some(Answer::thing(Connection(Arc::new(slice(nodes, &window)?)))))
		}
		.boxed()
	})
	.description(description);
	Ok(with_paging_arguments(field))
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

/// The part of a connection the client asks for.
#[derive(Debug, Default)]
struct Window {
	first: Option<u32>,
	last: Option<u32>,
	after: Option<String>,
	before: Option<String>,
}

impl Window {
	fn parse(args: &IndexMap<Name, GraphqlValue>) -> Result<Self, GraphqlError> {
		let cursor = |name: &str| match args.get(name) {
			None | Some(GraphqlValue::Null) => Ok(None),
			Some(GraphqlValue::String(cursor)) => Ok(Some(cursor.clone())),
			Some(_) => Err(not_a_cursor(name)),
		};
		Ok(Self {
			first: parse_count_arg(args, "first")?,
			last: parse_count_arg(args, "last")?,
			after: cursor("after")?,
			before: cursor("before")?,
		})
	}

	/// Whether the page is counted from the end: that is what `last` asks for, and `before` alone
	/// asks for the items right before the cursor.
	fn is_backward(&self) -> bool {
		self.first.is_none() && (self.last.is_some() || self.before.is_some())
	}
}

fn not_a_cursor(argument: &str) -> GraphqlError {
	resolver_error(format!(
		"`{argument}` is not a cursor of this connection. Use a `cursor`, `startCursor` or \
		 `endCursor` of the same field with the same `order`"
	))
}

fn encode_cursor(text: &str) -> String {
	URL_SAFE_NO_PAD.encode(text)
}

fn decode_cursor(cursor: &str) -> Option<String> {
	String::from_utf8(URL_SAFE_NO_PAD.decode(cursor).ok()?).ok()
}

/// The page `window` of a list whose items are `nodes`, each with its position.
///
/// The position is the cursor. It is that in the stored list, so what the caller may not see has
/// one as well, and does not shift the others.
fn slice(nodes: Vec<(usize, Answer)>, window: &Window) -> Result<Page, GraphqlError> {
	let position = |cursor: &Option<String>, argument: &str| {
		cursor
			.as_deref()
			.map(|cursor| {
				decode_cursor(cursor)
					.and_then(|text| text.parse::<usize>().ok())
					.ok_or_else(|| not_a_cursor(argument))
			})
			.transpose()
	};
	let total = nodes.len();
	let mut from = match position(&window.after, "after")? {
		Some(after) => nodes.partition_point(|(position, _)| *position <= after),
		None => 0,
	};
	let mut to = match position(&window.before, "before")? {
		Some(before) => nodes.partition_point(|(position, _)| *position < before).max(from),
		None => total,
	};
	if let Some(first) = window.first {
		to = to.min(from.saturating_add(first as usize));
	}
	if let Some(last) = window.last {
		from = from.max(to.saturating_sub(last as usize));
	}
	Ok(Page {
		edges: nodes
			.into_iter()
			.skip(from)
			.take(to - from)
			.map(|(position, node)| {
				Arc::new(Edge {
					cursor: encode_cursor(&position.to_string()),
					node,
					relation: None,
				})
			})
			.collect(),
		before: More::Known(from > 0),
		after: More::Known(to < total),
		count: Count::Known(total),
	})
}

/// What a connection orders by: the `order` argument, and then the id, which makes the place of
/// every record unique.
fn sort_keys(
	args: &IndexMap<Name, GraphqlValue>,
	table: &Table,
) -> Result<Vec<SortKey>, GraphqlError> {
	let mut keys = parse_order_arg(args, table)?;
	match keys.iter().position(|key| key.idiom.is_id()) {
		// No two records share an id, so nothing after it makes a difference.
		Some(id) => keys.truncate(id + 1),
		None => keys.push(SortKey::id()),
	}
	Ok(keys)
}

/// The query a connection pages through.
struct Query<'a> {
	what: Expr,
	conds: Vec<Expr>,
	keys: Vec<SortKey>,
	/// The table of the rows.
	table: &'a Table,
	version: Option<Datetime>,
}

/// The rows of one page, and what is around them.
struct Rows {
	rows: Vec<SurObject>,
	before: More,
	after: More,
	count: Count,
}

impl Rows {
	fn page(self, edges: Vec<Edge>) -> Answer {
		Answer::thing(Connection(Arc::new(Page {
			edges: edges.into_iter().map(Arc::new).collect(),
			before: self.before,
			after: self.after,
			count: self.count,
		})))
	}
}

impl Query<'_> {
	/// `SELECT * FROM … WHERE …` with the conditions of the connection and `more`.
	fn select(&self, more: impl IntoIterator<Item = Expr>) -> SelectStatement {
		let mut stmt = select_all(vec![self.what.clone()], self.version);
		stmt.cond = join(&BinaryOperator::And, self.conds.iter().cloned().chain(more)).map(Cond);
		stmt
	}

	/// The rows of the page `window`.
	async fn read(&self, ctx: &ResolverContext<'_>, window: &Window) -> Result<Rows, GraphqlError> {
		let place = |cursor: &Option<String>, argument: &str| {
			cursor
				.as_deref()
				.map(|cursor| self.place(cursor).ok_or_else(|| not_a_cursor(argument)))
				.transpose()
		};
		let after = place(&window.after, "after")?.map(|place| beyond(&self.keys, &place, true));
		let before =
			place(&window.before, "before")?.map(|place| beyond(&self.keys, &place, false));

		let backward = window.is_backward();
		let size = if backward {
			window.last
		} else {
			window.first
		};
		let size = size.unwrap_or(DEFAULT_PAGE_SIZE).min(MAX_PAGE_SIZE);
		let mut stmt = self.select(after.iter().chain(&before).cloned());
		stmt.order = if backward {
			let reversed: Vec<SortKey> = self
				.keys
				.iter()
				.map(|key| SortKey {
					idiom: key.idiom.clone(),
					ascending: !key.ascending,
				})
				.collect();
			order_by(&reversed)
		} else {
			order_by(&self.keys)
		};
		// One more than the page has, to see whether it is the last.
		stmt.limit = Some(Limit(integer(size + 1)));
		skip_unasked(&mut stmt, ctx, [self.table]);

		let mut rows = execute_select(ctx, stmt).await?;
		let overflow = rows.len() > size as usize;
		rows.truncate(size as usize);
		let mut cut = false;
		if backward {
			rows.reverse();
		} else if let Some(last) = window.last {
			// `first` comes before `last`, says the specification.
			let excess = rows.len().saturating_sub(last as usize);
			rows.drain(..excess);
			cut = excess > 0;
		}

		// What a page leaves out on its own side is known. On the other side of a cursor somebody
		// has to look, for the item of the cursor may be gone.
		let ask = |beyond: Option<Expr>| match beyond {
			Some(beyond) => {
				let mut stmt = self.select([Expr::Prefix {
					op: PrefixOperator::Not,
					expr: Box::new(beyond),
				}]);
				stmt.fields = select_only(Expr::Idiom(Idiom::field("id".to_owned())), None);
				stmt.limit = Some(Limit(integer(1)));
				More::Ask(Box::new(stmt))
			}
			None => More::Known(false),
		};
		let (before, after) = if cut || (backward && overflow) {
			(More::Known(true), ask(before).or(!backward && overflow))
		} else {
			(ask(after), ask(before).or(!backward && overflow))
		};

		let mut stmt = self.select([]);
		stmt.fields = select_only(call("count", vec![]), Some("count"));
		stmt.group = Some(Groups(Vec::new()));
		Ok(Rows {
			rows,
			before,
			after,
			count: Count::Ask(Box::new(stmt)),
		})
	}

	/// The cursor of `row`.
	///
	/// In the order of the ids it is the id. In any other it is the order, the values of the row
	/// for it, and the id.
	fn cursor(&self, row: &SurObject) -> String {
		let mut values = self.keys.iter().map(|key| pick(row, &key.idiom));
		encode_cursor(&if self.is_by_id() {
			values.next().unwrap_or(Value::None).to_sql()
		} else {
			let signature = Value::from(self.signature());
			Value::Array(Array(std::iter::once(signature).chain(values).collect())).to_sql()
		})
	}

	/// The place in the order that `cursor` stands for: a value for each key. `None` when it is no
	/// cursor of this query.
	fn place(&self, cursor: &str) -> Option<Vec<Value>> {
		let text = decode_cursor(cursor)?;
		let (id, place) = if self.is_by_id() {
			let id = ids::parse_exact(&text)?;
			(id.clone(), vec![Value::RecordId(id)])
		} else {
			let Value::Array(Array(mut values)) = Value::from(crate::syn::value(&text).ok()?)
			else {
				return None;
			};
			if values.len() != self.keys.len() + 1 || values[0] != Value::from(self.signature()) {
				return None;
			}
			values.remove(0);
			let Some(Value::RecordId(id)) = values.last() else {
				return None;
			};
			(id.clone(), values)
		};
		(id.table == self.table.name && !is_range(&id)).then_some(place)
	}

	fn is_by_id(&self) -> bool {
		self.keys == [SortKey::id()]
	}

	/// The order of the query as text, such as `-created_at +id`.
	fn signature(&self) -> String {
		let keys: Vec<String> = self
			.keys
			.iter()
			.map(|key| {
				let sign = if key.ascending {
					'+'
				} else {
					'-'
				};
				format!("{sign}{}", key.idiom.to_sql())
			})
			.collect();
		keys.join(" ")
	}
}

impl More {
	/// `self`, unless it is certain that there is more.
	fn or(self, certain: bool) -> Self {
		if certain {
			More::Known(true)
		} else {
			self
		}
	}
}

fn is_range(rid: &RecordId) -> bool {
	matches!(rid.key, crate::val::RecordIdKey::Range(_))
}

/// `SELECT <expr> AS <alias>`.
fn select_only(expr: Expr, alias: Option<&str>) -> Fields {
	Fields::Select(vec![SelectField::Single(Selector {
		expr,
		alias: alias.map(|alias| Idiom::field(alias.to_owned())),
	})])
}

/// The value at `idiom` in `row`, which is a path of keys.
fn pick(row: &SurObject, idiom: &Idiom) -> Value {
	let mut value: Option<&Value> = None;
	for part in &idiom.0 {
		let object = match value {
			None => row,
			Some(Value::Object(object)) => object,
			Some(_) => return Value::None,
		};
		value = if let Part::Field(key) = part {
			object.get(key.as_str())
		} else {
			None
		};
		if value.is_none() {
			return Value::None;
		}
	}
	value.cloned().unwrap_or(Value::None)
}

/// The condition for the rows that come after `place` in the order of `keys`, or before it:
/// `a > 1 OR (a = 1 AND (b < 2 OR (b = 2 AND id > x:3)))`.
///
/// A missing value is part of the order. It comes before every other, for `ORDER BY` as well as
/// for `>`.
fn beyond(keys: &[SortKey], place: &[Value], after: bool) -> Expr {
	let mut cond: Option<Expr> = None;
	for (key, value) in keys.iter().zip(place).rev() {
		let compare = |op: BinaryOperator| {
			binary(Expr::Idiom(key.idiom.clone()), op, value.clone().into_literal())
		};
		let past = compare(if key.ascending == after {
			BinaryOperator::MoreThan
		} else {
			BinaryOperator::LessThan
		});
		cond = Some(match cond {
			None => past,
			Some(rest) => binary(
				past,
				BinaryOperator::Or,
				binary(compare(BinaryOperator::Equal), BinaryOperator::And, rest),
			),
		});
	}
	// There is always a key.
	cond.unwrap_or(Expr::Literal(Literal::Bool(true)))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn table(name: &str) -> Table {
		Table {
			name: name.into(),
			type_name: String::new(),
			columns: Vec::new(),
			closed: Vec::new(),
			key_kind: None,
			relations: Vec::new(),
		}
	}

	/// A query for all records of `table` in the order of `keys`, such as `-created_at`, and their
	/// id.
	fn query<'a>(table: &'a Table, keys: &[&str]) -> Query<'a> {
		let mut keys: Vec<SortKey> = keys
			.iter()
			.map(|key| SortKey {
				idiom: crate::syn::idiom(&key[1..]).unwrap(),
				ascending: key.starts_with('+'),
			})
			.collect();
		keys.push(SortKey::id());
		Query {
			what: Expr::Table(table.name.clone()),
			conds: Vec::new(),
			keys,
			table,
			version: None,
		}
	}

	fn value(src: &str) -> Value {
		crate::syn::value(src).unwrap_or_else(|error| panic!("{src}: {error}")).into()
	}

	fn row(src: &str) -> SurObject {
		let Value::Object(row) = value(src) else {
			panic!("{src} is no object")
		};
		row
	}

	/// The part of a list between the cursors of the positions `after` and `before`.
	fn window(
		first: Option<u32>,
		after: Option<usize>,
		last: Option<u32>,
		before: Option<usize>,
	) -> Window {
		let cursor = |position: usize| encode_cursor(&position.to_string());
		Window {
			first,
			last,
			after: after.map(cursor),
			before: before.map(cursor),
		}
	}

	/// The positions on the page of a list with items at `positions`, and whether there are items
	/// before and after it.
	fn page(positions: &[usize], window: &Window) -> (Vec<usize>, bool, bool) {
		let node = |position: &usize| (*position, Answer::Plain(GraphqlValue::Null));
		let page = slice(positions.iter().map(node).collect(), window).unwrap();
		assert!(matches!(page.count, Count::Known(count) if count == positions.len()));
		(
			page.edges
				.iter()
				.map(|edge| decode_cursor(&edge.cursor).unwrap().parse().unwrap())
				.collect(),
			matches!(page.before, More::Known(true)),
			matches!(page.after, More::Known(true)),
		)
	}

	#[test]
	fn a_page_of_a_list_is_what_the_specification_says() {
		let list = [0, 1, 2, 3, 4];
		for (window, items, before, after) in [
			(window(None, None, None, None), vec![0, 1, 2, 3, 4], false, false),
			(window(Some(2), None, None, None), vec![0, 1], false, true),
			(window(Some(2), Some(1), None, None), vec![2, 3], true, true),
			(window(Some(9), Some(1), None, None), vec![2, 3, 4], true, false),
			(window(Some(2), Some(4), None, None), vec![], true, false),
			(window(None, None, Some(2), None), vec![3, 4], true, false),
			(window(None, None, Some(2), Some(3)), vec![1, 2], true, true),
			(window(None, None, Some(9), Some(3)), vec![0, 1, 2], false, true),
			(window(None, None, None, Some(3)), vec![0, 1, 2], false, true),
			(window(None, Some(0), None, Some(4)), vec![1, 2, 3], true, true),
			(window(Some(0), None, None, None), vec![], false, true),
			(window(None, None, Some(0), None), vec![], true, false),
			// `first` comes before `last`.
			(window(Some(3), None, Some(2), None), vec![1, 2], true, true),
			(window(Some(2), None, None, Some(4)), vec![0, 1], false, true),
			// Cursors the wrong way round have nothing between them.
			(window(None, Some(3), None, Some(1)), vec![], true, true),
		] {
			assert_eq!(page(&list, &window), (items, before, after), "{window:?}");
		}
	}

	#[test]
	fn a_cursor_of_a_list_is_a_position_whatever_is_missing_from_it() {
		// The items at 1, 3 and 4 are not shown.
		let list = [0, 2, 5];
		assert_eq!(page(&list, &window(Some(1), Some(0), None, None)), (vec![2], true, true));
		assert_eq!(page(&list, &window(Some(9), Some(3), None, None)), (vec![5], true, false));
		assert_eq!(page(&list, &window(None, None, Some(1), Some(4))), (vec![2], true, true));
	}

	#[test]
	fn what_is_no_position_is_no_cursor_of_a_list() {
		for cursor in ["", "x", "MQ==", "-1", &encode_cursor("x"), &encode_cursor("-1")] {
			let window = Window {
				after: Some(cursor.to_owned()),
				..Default::default()
			};
			assert!(slice(Vec::new(), &window).is_err(), "{cursor}");
		}
	}

	#[test]
	fn a_cursor_reads_back_as_the_place_of_its_row() {
		let home = table("home");
		for (keys, src, place) in [
			(vec![], "{ id: home:1 }", "[home:1]"),
			(vec![], "{ id: home:`1` }", "[home:`1`]"),
			(vec![], "{ id: home:['a:b', d'2024-06-01T12:30:00Z'] }", ""),
			(vec!["+n"], "{ id: home:x, n: 'it\\'s \"x\"' }", "['it\\'s \"x\"', home:x]"),
			(vec!["-n"], "{ id: home:x, n: 1.5dec }", "[1.5dec, home:x]"),
			(vec!["-n"], "{ id: home:x, n: d'2024-06-01T12:30:00.123456789Z' }", ""),
			(vec!["+a.b", "-c"], "{ id: home:x, a: { b: 3 } }", "[3, NONE, home:x]"),
			(vec!["+link"], "{ id: home:x, link: host:`a-b` }", "[host:`a-b`, home:x]"),
			(vec!["+list"], "{ id: home:x, list: [1, [NULL]] }", "[[1, [NULL]], home:x]"),
		] {
			let query = query(&home, &keys);
			let row = row(src);
			let expected = if place.is_empty() {
				Value::from(query.keys.iter().map(|key| pick(&row, &key.idiom)).collect::<Vec<_>>())
			} else {
				value(place)
			};
			let read = query.place(&query.cursor(&row)).unwrap_or_else(|| panic!("{src}"));
			assert_eq!(Value::from(read).to_sql(), expected.to_sql(), "{src}");
		}
	}

	#[test]
	fn a_cursor_belongs_to_one_order_of_one_table() {
		let (home, host) = (table("home"), table("host"));
		let home_row = row("{ id: home:x, n: 1 }");
		let by_n = query(&home, &["+n"]);
		let cursor = by_n.cursor(&home_row);
		assert!(by_n.place(&cursor).is_some());
		assert!(query(&home, &["-n"]).place(&cursor).is_none(), "the other way round");
		assert!(query(&home, &["+m"]).place(&cursor).is_none(), "by another column");
		assert!(query(&home, &["+n", "+m"]).place(&cursor).is_none(), "by one more column");
		assert!(query(&home, &[]).place(&cursor).is_none(), "by the id");
		assert!(query(&host, &["+n"]).place(&cursor).is_none(), "of another table");
		assert!(by_n.place(&query(&home, &[]).cursor(&home_row)).is_none(), "of the id alone");
		for text in
			["", "x", "home:1..5", "[1]", "['+n +id', 1]", "['+n +id', 1, 'home:x']", "$auth"]
		{
			assert!(by_n.place(&encode_cursor(text)).is_none(), "{text}");
			assert!(query(&home, &[]).place(&encode_cursor(text)).is_none(), "{text}");
		}
	}

	#[test]
	fn what_is_beyond_a_place_goes_key_by_key() {
		let home = table("home");
		let query = query(&home, &["-created_at", "+a.b"]);
		let place = [value("2"), value("NONE"), value("home:x")];
		assert_eq!(
			beyond(&query.keys, &place, true),
			crate::syn::expr(
				"created_at < 2 OR (created_at = 2 AND (a.b > NONE OR (a.b = NONE AND id > home:x)))"
			)
			.unwrap()
		);
		assert_eq!(
			beyond(&query.keys, &place, false),
			crate::syn::expr(
				"created_at > 2 OR (created_at = 2 AND (a.b < NONE OR (a.b = NONE AND id < home:x)))"
			)
			.unwrap()
		);
	}
}
