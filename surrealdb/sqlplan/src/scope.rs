//! Scopes and name resolution for SQL binding.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::catalog::{BinderCatalog, EnumColumn};
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::error::PlanError;
use crate::ir::{
	BoundColumnRef, BoundCte, BoundExpr, BoundSelect, BoundTableSource, BoundTarget,
	BoundWindowSpec, BoundWithClause, CarriedColumn,
};

/// The most relations an unqualified column of a join may be read from. Each is a level of the
/// lowered expression, so a FROM clause cannot make the expression arbitrarily deep.
const MAX_COLUMN_HOLDERS: usize = 64;

/// The start of the name of a parameter that holds a column of an enclosing query
/// ([`BoundColumnRef::carried_as`]). A client's positional parameters are bound as `_<n>` and a
/// MySQL user variable as `user_var_<name>`, so no name a client binds starts with it.
pub const CARRIED_PREFIX: &str = "__sql_outer_";

/// The columns of the enclosing query that the queries nested in one query read, shared by every
/// copy of the query's scope.
pub type CarriedList = Arc<Mutex<Vec<CarriedColumn>>>;

/// A single relation registered in the current query scope (from a FROM clause or JOIN).
#[derive(Debug, Clone)]
pub struct RelationEntry {
	/// 0-based relation index (0 for primary, 1..N for joined tables).
	pub relation_index: usize,
	/// Table name (if a direct table).
	pub table_name: String,
	/// Optional schema namespace (e.g. `public`).
	pub schema: Option<String>,
	/// Alias given to this relation, or the table name if no alias was specified.
	pub exposed_name: String,
	/// Known column names from the catalog (if catalog has schema for this table).
	pub known_columns: Option<Vec<String>>,
	/// Whether `known_columns` is every column the relation has, so that any other name is an
	/// error: a table the datastore declares the columns of. A system catalog table's list is a
	/// subset of what a client may read, and a schemaless table has none.
	pub closed: bool,
	/// Whether this relation reads a base table, whose `id` column is the stored record id and
	/// is read as its key. False for subquery aliases and CTEs, whose `id` is a plain value.
	pub is_base_table: bool,
	/// Bound projection supplying scalar and record-link provenance for a derived relation.
	pub source_query: Option<Arc<BoundSelect>>,
	/// The names a `*` over this relation gives each of `known_columns`, position for position. A
	/// derived table or common table expression whose columns share a name holds each under a
	/// field of its own, which is not the name the column answers under. `None` when each column
	/// is named by its field.
	pub labels: Option<Vec<String>>,
}

/// Whether the select-list item `expr`, written without an alias, may be the column `column` of
/// the derived table that selects it.
///
/// PostgreSQL names a column reference by its column, a call by its function, a `CASE` `case`, a
/// cast by what it casts when that has a name, and any other expression `?column?`. MySQL names
/// an item by its source text, which a bare identifier spells only for a column reference. An
/// item whose name this does not settle (a literal, a parameter, a subquery) may be any name, so
/// that a reference the dialect accepts is never refused.
fn may_be_named(expr: &BoundExpr, column: &str, policy: &DialectPolicy) -> bool {
	let postgres = policy.dialect == SqlDialect::Postgres;
	let text_named = || !column.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$');
	match expr {
		BoundExpr::Column(col) => policy.idents_match(&col.column, column),
		BoundExpr::Access {
			field,
			..
		} if postgres => policy.idents_match(field, column),
		BoundExpr::FunctionCall {
			name,
			..
		}
		| BoundExpr::WindowFunction {
			name,
			..
		} if postgres => policy.idents_match(name, column),
		BoundExpr::Case {
			..
		} if postgres => policy.idents_match("case", column),
		BoundExpr::Exists(_) if postgres => policy.idents_match("exists", column),
		BoundExpr::ArraySubquery(_) if postgres => policy.idents_match("array", column),
		BoundExpr::Literal(_) if postgres => column == "?column?" || column == "bool",
		BoundExpr::Binary {
			..
		}
		| BoundExpr::Unary {
			..
		}
		| BoundExpr::Between {
			..
		}
		| BoundExpr::InList {
			..
		}
		| BoundExpr::IsNull {
			..
		}
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::Param {
			..
		} if postgres => column == "?column?",
		BoundExpr::Cast {
			expr: operand,
			..
		} if postgres => {
			let named = matches!(
				&**operand,
				BoundExpr::Column(_)
					| BoundExpr::Access { .. }
					| BoundExpr::FunctionCall { .. }
					| BoundExpr::WindowFunction { .. }
					| BoundExpr::Case { .. }
					| BoundExpr::Exists(_)
					| BoundExpr::ArraySubquery(_)
			);
			!named || may_be_named(operand, column, policy)
		}
		BoundExpr::Binary {
			..
		}
		| BoundExpr::Unary {
			..
		}
		| BoundExpr::Between {
			..
		}
		| BoundExpr::InList {
			..
		}
		| BoundExpr::IsNull {
			..
		}
		| BoundExpr::FunctionCall {
			..
		}
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::Case {
			..
		}
		| BoundExpr::Cast {
			..
		}
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_) => text_named(),
		BoundExpr::Literal(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => true,
	}
}

impl RelationEntry {
	/// Whether none of the columns of this relation is `column`, when the relation lists all of
	/// them: a table the datastore declares the columns of, or a derived table or common table
	/// expression whose select list names every column it has.
	fn lacks_column(&self, column: &str, policy: &DialectPolicy) -> bool {
		let listed = self
			.known_columns
			.as_ref()
			.is_some_and(|columns| columns.iter().any(|c| policy.idents_match(c, column)));
		if listed {
			return false;
		}
		if self.closed {
			return true;
		}
		// A select list with a `*` holds columns that are not listed by name, and an item
		// without an alias is named as the dialect names it ([`may_be_named`]).
		let Some(query) = &self.source_query else {
			return false;
		};
		query.targets.iter().all(|target| {
			if target.is_unlisted_wildcard() {
				return false;
			}
			match &target.alias {
				Some(alias) => !policy.idents_match(alias, column),
				None => !may_be_named(&target.expr, column, policy),
			}
		})
	}

	/// Whether two columns of this relation answer under the name `column`, so that a reference
	/// to it is ambiguous.
	fn shares_label(&self, column: &str, policy: &DialectPolicy) -> bool {
		self.labels.as_ref().is_some_and(|labels| {
			labels.iter().filter(|label| policy.idents_match(label, column)).nth(1).is_some()
		})
	}

	/// The name a `*` over this relation gives its column held under the field `column`.
	fn label(&self, column: &str) -> String {
		self.labels
			.as_ref()
			.zip(self.known_columns.as_ref())
			.and_then(|(labels, columns)| {
				columns.iter().position(|c| c == column).and_then(|index| labels.get(index))
			})
			.map_or_else(|| column.to_owned(), Clone::clone)
	}

	/// `column` as this relation reads it: a column the relation lists is read by the spelling it
	/// declares, so that a name written in another case reads the field the table holds, and any
	/// other name keeps the dialect's folded form.
	fn column_name(&self, column: &str, policy: &DialectPolicy) -> String {
		self.known_columns
			.as_ref()
			.and_then(|columns| columns.iter().find(|c| policy.idents_match(c, column)))
			.cloned()
			.unwrap_or_else(|| policy.fold_identifier(column).into_owned())
	}

	/// The target a `*` or `t.*` expands to for the declared column `column` of this closed
	/// relation: the column itself, as if the query had selected it by name, so that every column
	/// is read and named as declared.
	fn declared_target(
		&self,
		column: &str,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> BoundTarget {
		BoundTarget {
			expr: BoundExpr::Column(self.column_ref(column.to_string(), catalog, policy)),
			alias: None,
			is_wildcard: false,
			table_wildcard: None,
		}
	}

	/// A reference to column `column` (already folded) of this relation, bound at
	/// `correlation_depth` 0.
	///
	/// For a base-table relation the catalog is asked which table the column holds record links to.
	/// `id` is asked about too, but never holds links.
	fn column_ref(
		&self,
		column: String,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> BoundColumnRef {
		let pk_id_col = self
			.is_base_table
			.then(|| catalog.record_id_column(self.schema.as_deref(), &self.table_name))
			.flatten();
		let is_detached_id = self.is_base_table
			&& crate::catalog::is_detached_id(pk_id_col.as_deref())
			&& policy.idents_match(&column, "id");
		let is_record_id = self.is_base_table
			&& match pk_id_col.as_deref() {
				Some(crate::catalog::DETACHED_ID_MARKER) => false,
				Some(pk) => policy.idents_match(&column, pk),
				None => column == "id",
			};
		let id_table = is_record_id.then(|| self.table_name.clone());
		let derived = self
			.source_query
			.as_ref()
			.map(|query| projected_column(query, &column, catalog, policy));
		let enum_column = if self.is_base_table && column != "*" && !is_record_id {
			catalog.column_enum(self.schema.as_deref(), &self.table_name, &column)
		} else {
			derived.as_ref().and_then(|(_, _, held)| held.clone())
		}
		.map(Box::new);
		let composite = if self.is_base_table && column != "*" && !is_record_id {
			catalog.column_composite(self.schema.as_deref(), &self.table_name, &column)
		} else {
			None
		};
		let declared_sql = if self.is_base_table && column != "*" && !is_record_id {
			catalog.column_sql_type(self.schema.as_deref(), &self.table_name, &column).map(Box::new)
		} else {
			self.source_query
				.as_ref()
				.and_then(|query| {
					crate::result_declared::of_projected(query, &column, catalog, policy)
				})
				.map(Box::new)
		};
		let collation = if self.is_base_table && column != "*" && !is_record_id {
			catalog
				.column_collation(self.schema.as_deref(), &self.table_name, &column)
				.as_deref()
				.and_then(crate::collation::CollationId::from_stored)
		} else {
			self.source_query
				.as_ref()
				.and_then(|query| projected_collation(query, &column, catalog))
		};
		let link_table = if self.is_base_table && column != "*" {
			catalog
				.link_table(self.schema.as_deref(), &self.table_name, &column)
				.filter(|_| !is_record_id)
		} else {
			derived.as_ref().and_then(|(_, link, _)| link.clone())
		};
		let key_read = if id_table.is_some() {
			crate::ir::KeyRead::of(catalog.write_type(
				self.schema.as_deref(),
				&self.table_name,
				"id",
			))
		} else if let Some(target) = link_table.as_deref() {
			crate::ir::KeyRead::of(catalog.write_type(self.schema.as_deref(), target, "id"))
		} else {
			crate::ir::KeyRead::None
		};
		BoundColumnRef {
			relation_index: self.relation_index,
			relation_name: self.exposed_name.clone(),
			declared_type: if self.is_base_table
				|| (self.source_query.is_none()
					&& crate::catalog::system::is_system_catalog_table(
						self.schema.as_deref(),
						&self.table_name,
					)) {
				// A system relation is described by the catalog under its own name, whatever
				// alias the query gives it.
				catalog.column_type(self.schema.as_deref(), &self.table_name, &column)
			} else {
				derived.map(|(ty, _, _)| ty).unwrap_or(crate::SqlType::Unknown)
			},
			column,
			correlation_depth: 0,
			id_table,
			link_table,
			enum_column,
			composite,
			declared_sql,
			collation,
			detached_id: is_detached_id,
			aggregate_output: false,
			key_read,
			also_in: Vec::new(),
			carried_as: None,
		}
	}
}

/// The collation carried by `column` when projected from `query`, if any.
fn projected_collation(
	query: &BoundSelect,
	column: &str,
	catalog: &dyn BinderCatalog,
) -> Option<crate::collation::CollationId> {
	for target in &query.targets {
		let name = target.alias.as_deref().or_else(|| {
			if let BoundExpr::Column(col) = crate::lower::collation::strip_collate(&target.expr) {
				Some(col.column.as_str())
			} else {
				None
			}
		});
		if name == Some(column) && !target.is_unlisted_wildcard() {
			return crate::lower::collation::expr_collation(&target.expr).map(|c| c.id);
		}
	}
	if query.targets.iter().any(BoundTarget::is_unlisted_wildcard)
		&& let Some(BoundTableSource::Table {
			schema,
			name,
			..
		}) = query.from.as_ref()
	{
		return (column != "id")
			.then(|| catalog.column_collation(schema.as_deref(), name, column))
			.flatten()
			.as_deref()
			.and_then(crate::collation::CollationId::from_stored);
	}
	None
}

/// The scalar type and stored-link target of a projected column. Wildcards inherit only from
/// a single source; joins with unlisted columns do not supply unambiguous provenance. The scalar
/// type of a computed column is the type its query gives the result column, as `policy`'s dialect
/// types it.
fn projected_column(
	query: &BoundSelect,
	column: &str,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> (crate::SqlType, Option<String>, Option<EnumColumn>) {
	for (index, target) in query.targets.iter().enumerate() {
		let name = target.alias.as_deref().or(match &target.expr {
			BoundExpr::Column(col) => Some(col.column.as_str()),
			BoundExpr::Literal(_)
			| BoundExpr::Access {
				..
			}
			| BoundExpr::Param {
				..
			}
			| BoundExpr::Binary {
				..
			}
			| BoundExpr::Unary {
				..
			}
			| BoundExpr::FunctionCall {
				..
			}
			| BoundExpr::Case {
				..
			}
			| BoundExpr::Between {
				..
			}
			| BoundExpr::InList {
				..
			}
			| BoundExpr::IsNull {
				..
			}
			| BoundExpr::Cast {
				..
			}
			| BoundExpr::Collate {
				..
			}
			| BoundExpr::ScalarSubquery(_)
			| BoundExpr::Exists(_)
			| BoundExpr::InSubquery {
				..
			}
			| BoundExpr::ArraySubquery(_)
			| BoundExpr::WindowFunction {
				..
			}
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => None,
		});
		if name == Some(column) && !target.is_unlisted_wildcard() {
			return match &target.expr {
				BoundExpr::Column(col) => (
					col.declared_type,
					col.link_table.clone(),
					col.enum_column.clone().map(|held| *held),
				),
				BoundExpr::Literal(_)
				| BoundExpr::Access {
					..
				}
				| BoundExpr::Param {
					..
				}
				| BoundExpr::Binary {
					..
				}
				| BoundExpr::Unary {
					..
				}
				| BoundExpr::FunctionCall {
					..
				}
				| BoundExpr::Case {
					..
				}
				| BoundExpr::Between {
					..
				}
				| BoundExpr::InList {
					..
				}
				| BoundExpr::IsNull {
					..
				}
				| BoundExpr::Cast {
					..
				}
				| BoundExpr::Collate {
					..
				}
				| BoundExpr::ScalarSubquery(_)
				| BoundExpr::Exists(_)
				| BoundExpr::InSubquery {
					..
				}
				| BoundExpr::ArraySubquery(_)
				| BoundExpr::WindowFunction {
					..
				}
				| BoundExpr::UserVar(_)
				| BoundExpr::SystemVar {
					..
				} => (query.result_column_type(index, catalog, policy), None, None),
			};
		}
	}
	if query.targets.iter().any(BoundTarget::is_unlisted_wildcard) {
		match query.from.as_ref() {
			Some(BoundTableSource::Table {
				schema,
				name,
				..
			}) => {
				let link = (column != "id")
					.then(|| catalog.link_table(schema.as_deref(), name, column))
					.flatten();
				let held = (column != "id")
					.then(|| catalog.column_enum(schema.as_deref(), name, column))
					.flatten();
				return (catalog.column_type(schema.as_deref(), name, column), link, held);
			}
			Some(BoundTableSource::Subquery {
				query,
				..
			}) => return projected_column(query, column, catalog, policy),
			_ => {}
		}
	}
	(crate::SqlType::Unknown, None, None)
}

/// What a join states about the columns it merges into one.
#[derive(Debug, Clone, Copy)]
pub enum JoinMerge<'a> {
	/// An `ON` condition, or none: no column is merged.
	None,
	/// `USING (columns)`.
	Using(&'a [String]),
	/// `NATURAL`: the columns the two operands share.
	Natural,
}

/// A join that lays out the columns `*` stands for differently from the order its relations were
/// bound in: a `RIGHT JOIN` binds its right operand first, and a join that merges columns lists
/// them once, ahead of the others.
#[derive(Debug, Clone)]
struct JoinStar {
	/// The relations the join bound first, as indexes into the scope's relations.
	first: Range<usize>,
	/// The relations the join bound second.
	second: Range<usize>,
	/// Whether the operand bound first is the right one (`RIGHT JOIN`).
	swapped: bool,
	/// The columns the join merges, folded.
	merged: Vec<String>,
}

impl JoinStar {
	/// Lay out the columns of the relations of this join, which `items` holds as one run, as `*`
	/// lists them: the merged columns, then the rest of the left operand, then the rest of the
	/// right one. A merged column is read from the left operand, or from the right one of a
	/// `RIGHT JOIN`. MySQL lists the right operand of a `RIGHT JOIN` that merges columns ahead of
	/// the left one, and the merged columns in the order the left operand holds them;
	/// PostgreSQL keeps the order of the statement, and lists the merged columns as `USING` does.
	fn arrange(
		&self,
		items: &mut Vec<(usize, String)>,
		policy: &DialectPolicy,
	) -> Result<(), PlanError> {
		let whole = self.first.start.min(self.second.start)..self.first.end.max(self.second.end);
		let Some(start) = items.iter().position(|(relation, _)| whole.contains(relation)) else {
			return Ok(());
		};
		let length = items.iter().filter(|(relation, _)| whole.contains(relation)).count();
		let block: Vec<_> = items.drain(start..start + length).collect();
		let (first, second): (Vec<_>, Vec<_>) =
			block.into_iter().partition(|(relation, _)| self.first.contains(relation));
		let (mut left, mut right) = if self.swapped {
			(second, first)
		} else {
			(first, second)
		};
		let mysql = policy.dialect == SqlDialect::MySql;
		let mut names = self.merged.clone();
		if mysql {
			names.sort_by_key(|name| {
				left.iter().position(|(_, column)| policy.idents_match(column, name))
			});
		}
		let mut merged = Vec::new();
		for name in &names {
			let from_left = take_column(&mut left, name, policy)?;
			let from_right = take_column(&mut right, name, policy)?;
			merged.push(if self.swapped {
				from_right
			} else {
				from_left
			});
		}
		let mut block = merged;
		if mysql && self.swapped && !self.merged.is_empty() {
			block.append(&mut right);
			block.append(&mut left);
		} else {
			block.append(&mut left);
			block.append(&mut right);
		}
		items.splice(start..start, block);
		Ok(())
	}
}

/// Remove the column `name` from `side`, which a join that merges it names in each of its
/// operands: one that is missing is undefined, and one that two relations of the operand hold is
/// ambiguous.
fn take_column(
	side: &mut Vec<(usize, String)>,
	name: &str,
	policy: &DialectPolicy,
) -> Result<(usize, String), PlanError> {
	let found: Vec<usize> = side
		.iter()
		.enumerate()
		.filter(|(_, (_, column))| policy.idents_match(column, name))
		.map(|(at, _)| at)
		.collect();
	match found.as_slice() {
		[at] => Ok(side.remove(*at)),
		[] => Err(PlanError::UndefinedColumn(name.to_owned())),
		_ => Err(PlanError::AmbiguousColumn(name.to_owned())),
	}
}

/// The lexical scope of a query or subquery, maintaining available relations and target bindings.
#[derive(Debug, Clone)]
pub struct QueryScope {
	/// Optional parent scope for correlated subqueries.
	pub parent: Option<Arc<QueryScope>>,
	/// All relations available in this scope, indexed in join order.
	pub relations: Vec<RelationEntry>,
	/// Mapping from table alias or table name to relation index.
	pub name_to_relation: HashMap<String, usize>,
	/// Target projection expressions in this query, for resolving positional and alias GROUP BY /
	/// ORDER BY.
	pub targets: Vec<BoundTarget>,
	/// Common Table Expressions (CTEs) available in this query scope.
	pub ctes: HashMap<String, BoundCte>,
	/// The `ORDER BY` the aggregates of this query read their rows in. Binding an expression
	/// takes the scope by shared reference, so the ordering is noted through the cell.
	aggregate_order: Arc<Mutex<AggregateOrdering>>,
	/// Named window specifications defined in WINDOW clause.
	pub windows: HashMap<String, BoundWindowSpec>,
	/// The columns a `JOIN ... USING` merges, folded: one column each, whichever side holds it.
	using_columns: Vec<String>,
	/// The joins of the FROM clause that change the order `*` lists columns in, innermost first.
	join_stars: Vec<JoinStar>,
	/// What the scopes below this one read of its relations. Set on the copy of the scope that a
	/// `LATERAL` subquery is bound under.
	lateral_reads: Option<Arc<LateralReads>>,
	/// How many scopes enclose this one: 0 for the outermost query.
	level: usize,
	/// The columns of the enclosing query that queries nested in this one read, which this query
	/// binds to parameters when it is entered ([`BoundSelect::carried`]). The list is shared by
	/// every copy of the scope: a subquery is bound against a copy of the scope it stands in.
	carried: CarriedList,
	/// How many references the full-text searches of the statement have numbered their matches
	/// by, shared by every scope of the statement so that no two searches share one.
	match_refs: Arc<std::sync::atomic::AtomicUsize>,
}

/// The ordering the ordered aggregates of one query read their rows in, and which rows they read.
#[derive(Debug, Default)]
struct AggregateOrdering {
	/// The sort keys every ordered aggregate asks for, as written.
	keys: Vec<crate::ir::BoundOrder>,
	/// The distinct `FILTER` conditions of the ordered aggregates that have one.
	filters: Vec<BoundExpr>,
	/// Whether an ordered aggregate has no `FILTER`, so that it reads every row.
	reads_every_row: bool,
	/// Whether PostgreSQL gives the rows of an ordered aggregate to the aggregation sorted, so
	/// that every aggregate of the query evaluates its arguments for them in that order.
	presorted: bool,
	/// Whether an ordered aggregate sorts the values it has kept itself, and so is given the
	/// rows in the order they are read.
	sorts_inside: bool,
	/// Whether an aggregate without an `ORDER BY` has an argument that may answer differently
	/// each time it is evaluated.
	unordered_volatile: bool,
	/// The clause of the query being bound that has no groups of rows for an aggregate to fold
	/// (`WHERE`, a join condition, `LIMIT`), named as PostgreSQL names it in its refusal.
	refused_in: Option<&'static str>,
}

impl Default for QueryScope {
	fn default() -> Self {
		Self::new()
	}
}

impl QueryScope {
	/// Create an empty root scope.
	pub fn new() -> Self {
		Self {
			parent: None,
			relations: Vec::new(),
			name_to_relation: HashMap::new(),
			targets: Vec::new(),
			ctes: HashMap::new(),
			aggregate_order: Arc::default(),
			windows: HashMap::new(),
			using_columns: Vec::new(),
			join_stars: Vec::new(),
			lateral_reads: None,
			level: 0,
			carried: Arc::default(),
			match_refs: Arc::default(),
		}
	}

	/// Create a child scope with a parent (for subqueries).
	pub fn with_parent(parent: Arc<QueryScope>) -> Self {
		Self {
			match_refs: Arc::clone(&parent.match_refs),
			level: parent.level + 1,
			parent: Some(parent),
			relations: Vec::new(),
			name_to_relation: HashMap::new(),
			targets: Vec::new(),
			ctes: HashMap::new(),
			aggregate_order: Arc::default(),
			windows: HashMap::new(),
			using_columns: Vec::new(),
			join_stars: Vec::new(),
			lateral_reads: None,
			carried: Arc::default(),
		}
	}

	/// Number `count` matches of a full-text search for the statement: the first reference, which
	/// is above zero. The references a statement numbers are at most 255.
	pub fn next_match_refs(&self, count: usize) -> Result<i64, PlanError> {
		let first = self.match_refs.fetch_add(count, std::sync::atomic::Ordering::Relaxed) + 1;
		match first.checked_add(count) {
			Some(end) if end <= 256 => {
				i64::try_from(first).map_err(|_| PlanError::unsupported("too many MATCH searches"))
			}
			_ => Err(PlanError::unsupported(
				"MATCH ... AGAINST is used too many times in one statement",
			)),
		}
	}

	/// Record the ordering an aggregate with `ORDER BY` reads its rows in, and the `FILTER`
	/// condition that keeps rows out of the aggregate, if it has one. The aggregates of one query
	/// fold the same rows, so they share one ordering: an aggregate that asks for another is
	/// refused. Aggregates that ask for the same ordering may have different filters.
	pub fn note_aggregate_order(
		&self,
		order: Vec<crate::ir::BoundOrder>,
		filter: Option<&BoundExpr>,
	) -> Result<(), PlanError> {
		let mut noted =
			self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		if noted.keys.is_empty() {
			noted.keys = order;
		} else if noted.keys != order {
			return Err(PlanError::UnsupportedExpression(
				"aggregates with different ORDER BY clauses in one query".into(),
			));
		}
		match filter {
			Some(filter) if !noted.filters.contains(filter) => noted.filters.push(filter.clone()),
			Some(_) => {}
			None => noted.reads_every_row = true,
		}
		Ok(())
	}

	/// Set the clause being bound where an aggregate call is not allowed, `None` once the clause
	/// is bound, and return the setting it replaces so that the caller restores it. The setting
	/// is of this query alone: a subquery has a scope of its own, where aggregates are allowed.
	pub fn refuse_aggregates_in(&self, clause: Option<&'static str>) -> Option<&'static str> {
		let mut noted =
			self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		std::mem::replace(&mut noted.refused_in, clause)
	}

	/// The clause being bound where an aggregate call is not allowed, if it is one.
	pub fn aggregates_refused_in(&self) -> Option<&'static str> {
		self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).refused_in
	}

	/// Record that an aggregate of this query has an `ORDER BY` in its call, and whether PostgreSQL
	/// gives the rows of such an aggregate to the aggregation sorted.
	pub fn note_ordered_aggregate(&self, presorted: bool) {
		let mut noted =
			self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		if presorted {
			noted.presorted = true;
		} else {
			noted.sorts_inside = true;
		}
	}

	/// Record that an aggregate of this query without an `ORDER BY` in its call has an argument
	/// that may answer differently each time it is evaluated.
	pub fn note_unordered_volatile_aggregate(&self) {
		let mut noted =
			self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		noted.unordered_volatile = true;
	}

	/// Whether an aggregate of this query evaluates a volatile argument for the rows in another
	/// order than PostgreSQL does.
	///
	/// The query sorts its rows once, for all of its ordered aggregates, so an aggregate without an
	/// `ORDER BY` is evaluated for them in that order. PostgreSQL sorts the rows below the
	/// aggregation when it can, and then every aggregate sees them in that order, but when none of
	/// the ordered aggregates can be given sorted rows each of them sorts for itself, and the
	/// other aggregates see the rows in the order they were read.
	pub fn volatile_aggregate_reads_unsorted_rows(&self) -> bool {
		let noted = self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		noted.unordered_volatile && noted.sorts_inside && !noted.presorted
	}

	/// The ordering the aggregates of this query read their rows in, empty when none asks for one.
	///
	/// The rows are sorted before the aggregates fold them, so a sort key is read for every row.
	/// When every ordered aggregate has a `FILTER`, a key is read only for the rows that at least
	/// one of the filters keeps (`CASE WHEN <filter or filter> THEN <key> END`), as the aggregates
	/// read it only for the rows they fold: a key that fails for a row no aggregate folds does not
	/// fail the query. The rows no filter keeps sort together under a NULL key, and no aggregate
	/// reads them, so the order of the others is that of the keys.
	pub fn aggregate_order(&self) -> Vec<crate::ir::BoundOrder> {
		let noted = self.aggregate_order.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
		if noted.reads_every_row {
			return noted.keys.clone();
		}
		let Some(gate) = noted.filters.iter().cloned().reduce(|left, right| BoundExpr::Binary {
			left: Box::new(left),
			op: crate::ir::BoundBinaryOp::Or,
			right: Box::new(right),
		}) else {
			return noted.keys.clone();
		};
		noted
			.keys
			.iter()
			.map(|key| crate::ir::BoundOrder {
				expr: BoundExpr::Case {
					operand: None,
					branches: vec![(gate.clone(), key.expr.clone())],
					else_expr: Some(Box::new(BoundExpr::Literal(crate::ir::BoundLiteral::Null))),
				},
				direction: key.direction,
				nulls_first: key.nulls_first,
			})
			.collect()
	}

	/// Note the columns a `JOIN ... USING` merges, which name one column and are never ambiguous.
	pub fn note_using_columns(&mut self, columns: &[String], policy: &DialectPolicy) {
		self.using_columns.extend(columns.iter().map(|c| policy.fold_identifier(c).into_owned()));
	}

	/// Note a join of the FROM clause that has bound its operands: `first` and `second` are the
	/// relations of the operand it bound first and second, and `swapped` is whether the first is
	/// the right operand. The columns the join merges are those of its `USING` list or, for a
	/// `NATURAL` join, those both operands hold; they are returned.
	///
	/// A `NATURAL` join over an operand whose columns are not known is refused, unless the catalog
	/// [defers its schema checks](BinderCatalog::defers_schema_checks): the statement is then
	/// bound again once the tables are described.
	pub fn note_join(
		&mut self,
		first: Range<usize>,
		second: Range<usize>,
		swapped: bool,
		merge: JoinMerge<'_>,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> Result<Vec<String>, PlanError> {
		let merged: Vec<String> = match merge {
			JoinMerge::None => Vec::new(),
			JoinMerge::Using(columns) => {
				columns.iter().map(|column| policy.fold_identifier(column).into_owned()).collect()
			}
			JoinMerge::Natural => {
				let (left, right) = if swapped {
					(second.clone(), first.clone())
				} else {
					(first.clone(), second.clone())
				};
				match (self.star_layout(left, policy)?, self.star_layout(right, policy)?) {
					(Some(left), Some(right)) => {
						let mut common: Vec<String> = Vec::new();
						for (_, column) in &left {
							let folded = policy.fold_identifier(column).into_owned();
							let shared =
								right.iter().any(|(_, other)| policy.idents_match(other, column));
							if shared && !common.contains(&folded) {
								common.push(folded);
							}
						}
						self.using_columns.extend(common.iter().cloned());
						common
					}
					_ if catalog.defers_schema_checks() => Vec::new(),
					_ => {
						return Err(PlanError::unsupported(
							"NATURAL JOIN over a table whose columns are not known",
						));
					}
				}
			}
		};
		if swapped || !merged.is_empty() {
			self.join_stars.push(JoinStar {
				first,
				second,
				swapped,
				merged: merged.clone(),
			});
		}
		Ok(merged)
	}

	/// The columns `*` stands for over the relations in `range`, as `(relation, column)`: the
	/// columns of each relation in turn, arranged by the joins among them. `None` when a relation
	/// does not list its columns.
	fn star_layout(
		&self,
		range: Range<usize>,
		policy: &DialectPolicy,
	) -> Result<Option<Vec<(usize, String)>>, PlanError> {
		let mut items = Vec::new();
		for relation in &self.relations[range.clone()] {
			let Some(columns) = &relation.known_columns else {
				return Ok(None);
			};
			items.extend(columns.iter().map(|column| (relation.relation_index, column.clone())));
		}
		for join in &self.join_stars {
			let start = join.first.start.min(join.second.start);
			let end = join.first.end.max(join.second.end);
			if range.start <= start && end <= range.end {
				join.arrange(&mut items, policy)?;
			}
		}
		Ok(Some(items))
	}

	/// Register a named window specification.
	pub fn register_window(&mut self, name: &str, spec: BoundWindowSpec, policy: &DialectPolicy) {
		let key = policy.fold_identifier(name).into_owned();
		self.windows.insert(key, spec);
	}

	/// Resolve a named window specification, traversing parent scopes if necessary.
	pub fn resolve_window(&self, name: &str, policy: &DialectPolicy) -> Option<&BoundWindowSpec> {
		let key = policy.fold_identifier(name).into_owned();
		if let Some(spec) = self.windows.get(&key) {
			Some(spec)
		} else if let Some(parent) = &self.parent {
			parent.resolve_window(name, policy)
		} else {
			None
		}
	}

	/// Register a relation in the scope.
	pub fn register_relation(
		&mut self,
		schema: Option<String>,
		table_name: &str,
		alias: Option<String>,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> usize {
		let relation_index = self.relations.len();
		let aliased = alias.is_some();
		// An unaliased relation is exposed under its unqualified name, so `columns.*` and
		// `columns.column_name` resolve against `information_schema.columns`.
		let exposed_name = alias.unwrap_or_else(|| match schema.as_deref() {
			Some(s) => table_name
				.strip_prefix(s)
				.and_then(|rest| rest.strip_prefix('.'))
				.unwrap_or(table_name)
				.to_string(),
			None => table_name.to_string(),
		});

		// Query catalog for known columns if available
		let described = catalog.get_table(schema.as_deref(), table_name);
		let closed = described.as_ref().is_some_and(|table| table.closed);
		let known_columns = described.map(|table| table.column_names());

		let entry = RelationEntry {
			relation_index,
			table_name: table_name.to_string(),
			schema: schema.clone(),
			exposed_name: exposed_name.clone(),
			known_columns,
			closed,
			source_query: None,
			labels: None,
			is_base_table: !crate::catalog::system::is_system_catalog_table(
				schema.as_deref(),
				table_name,
			),
		};

		self.relations.push(entry);

		// Register in name lookup under folded identifier
		let key_exposed = policy.fold_identifier(&exposed_name).into_owned();
		self.name_to_relation.insert(key_exposed, relation_index);

		// An aliased relation is reachable only by its alias: the table's own name is then free to
		// mean the same table of an enclosing query, or another relation of this one. A relation
		// without an alias is also reachable by its table name and, qualified, by its schema.
		if !aliased {
			let key_table = policy.fold_identifier(table_name).into_owned();
			self.name_to_relation.entry(key_table).or_insert(relation_index);

			if let Some(s) = schema {
				let full_name = format!("{s}.{table_name}");
				let key_full = policy.fold_identifier(&full_name).into_owned();
				self.name_to_relation.entry(key_full).or_insert(relation_index);
			}
		}

		relation_index
	}

	/// Register a subquery relation with a required alias.
	pub fn register_subquery(&mut self, alias: &str, policy: &DialectPolicy) -> usize {
		let relation_index = self.relations.len();
		let entry = RelationEntry {
			relation_index,
			table_name: alias.to_string(),
			schema: None,
			exposed_name: alias.to_string(),
			known_columns: None,
			closed: false,
			is_base_table: false,
			source_query: None,
			labels: None,
		};

		self.relations.push(entry);
		let key = policy.fold_identifier(alias).into_owned();
		self.name_to_relation.insert(key, relation_index);
		relation_index
	}

	/// Register a subquery relation with optional known columns.
	pub fn register_subquery_with_columns(
		&mut self,
		alias: &str,
		columns: Option<Vec<String>>,
		policy: &DialectPolicy,
	) -> usize {
		let relation_index = self.relations.len();
		let entry = RelationEntry {
			relation_index,
			table_name: alias.to_string(),
			schema: None,
			exposed_name: alias.to_string(),
			known_columns: columns,
			closed: false,
			is_base_table: false,
			source_query: None,
			labels: None,
		};

		self.relations.push(entry);
		let key = policy.fold_identifier(alias).into_owned();
		self.name_to_relation.insert(key, relation_index);
		relation_index
	}

	/// Register a Common Table Expression in this scope.
	pub fn register_cte(&mut self, cte: BoundCte, policy: &DialectPolicy) {
		let key = policy.fold_identifier(&cte.name).into_owned();
		self.ctes.insert(key, cte);
	}

	/// Lookup a Common Table Expression by name, searching local scope and parent scopes.
	pub fn get_cte(&self, name: &str, policy: &DialectPolicy) -> Option<&BoundCte> {
		let key = policy.fold_identifier(name).into_owned();
		if let Some(cte) = self.ctes.get(&key) {
			return Some(cte);
		}
		if let Some(parent) = &self.parent {
			return parent.get_cte(name, policy);
		}
		None
	}

	/// The scope a statement's own queries are bound in when it has a `WITH` clause and no
	/// relation of its own: `parent`, or an empty scope when there is none, with the common table
	/// expressions of `with` added. It stands where `parent` stood, so a reference to a column of
	/// the queries around the statement is as many levels out as it is from the statement itself.
	pub fn with_registered_ctes(
		parent: Option<&Arc<QueryScope>>,
		with: &BoundWithClause,
		policy: &DialectPolicy,
	) -> Arc<QueryScope> {
		let mut scope = parent.map_or_else(QueryScope::new, |parent| (**parent).clone());
		for cte in &with.ctes {
			scope.register_cte(cte.clone(), policy);
		}
		Arc::new(scope)
	}

	/// The scope the operands of the set operations after a statement's first query are bound in:
	/// `parent`, the scope the statement itself is bound in, with the common table expressions of
	/// its `WITH` clause, if it has one. An operand reads what the first query reads of the
	/// queries around the statement, as many levels out, and nothing of the statement itself.
	pub fn operands_scope(
		parent: Option<Arc<QueryScope>>,
		with: Option<&BoundWithClause>,
		policy: &DialectPolicy,
	) -> Option<Arc<QueryScope>> {
		match with {
			Some(with) => Some(Self::with_registered_ctes(parent.as_ref(), with, policy)),
			None => parent,
		}
	}

	/// Resolve a column reference given identifier parts (e.g. `["col"]` or `["tbl", "col"]` or
	/// `["schema", "tbl", "col"]`). `catalog` says which columns of a base table hold record links.
	///
	/// A column of an enclosing query is read from the row of the query directly above (`$parent`)
	/// and from no row further up. The column of a query two or more levels above the reference
	/// is therefore carried: the query one level below the column's query reads it when it is
	/// entered and binds it to a parameter ([`CarriedColumn`]), and the reference reads the
	/// parameter ([`BoundColumnRef::carried_as`]).
	pub fn resolve_column(
		&self,
		parts: &[String],
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<BoundColumnRef, PlanError> {
		let mut col = self.resolve_column_in_scopes(parts, policy, catalog)?;
		if col.correlation_depth > 1 {
			col.carried_as = Some(self.carry(&col)?);
		}
		Ok(col)
	}

	/// The columns of the enclosing query that queries nested in this one read, in the order they
	/// were first read.
	pub fn carried_columns(&self) -> Vec<CarriedColumn> {
		self.carried.lock().unwrap_or_else(PoisonError::into_inner).clone()
	}

	/// The list [`Self::carried_columns`] reads, which every copy of the scope shares.
	pub fn carried_list(&self) -> CarriedList {
		Arc::clone(&self.carried)
	}

	/// Have the queries nested in this one bind the columns of the enclosing query they read in
	/// `carried`, the list of the query that holds this one, in place of a list of its own.
	///
	/// A derived table has no place to bind a parameter when it is entered, as the source of a
	/// `FROM` clause is a plan of rows and nothing else. The query that holds the derived table
	/// stands under the same enclosing query, so it reads the same row of it and binds them.
	pub fn carry_into(&mut self, carried: CarriedList) {
		self.carried = carried;
	}

	/// The scope the second query of an `INTERSECT` or an `EXCEPT` is bound in: an empty query
	/// level between that query and `parent`, the scope the set operation itself is bound in.
	///
	/// The set operation lowers to a filter over the rows of its first query, which tests each row
	/// against the answer of the second query, so the second query runs one level below the row
	/// of the query above and `$parent` names the row of the first query there. A column of the
	/// query above is therefore carried: it is read when that query is entered and bound to a
	/// parameter, as a query nested two levels below it does. `carried` is the list of the query
	/// that holds the set operation, which binds the parameters when it is entered.
	pub fn operand_frame(parent: Arc<QueryScope>, carried: CarriedList) -> Arc<QueryScope> {
		let mut scope = QueryScope::with_parent(parent);
		scope.carried = carried;
		Arc::new(scope)
	}

	/// Have the query one level below the query `col` belongs to read `col`, and answer the name
	/// of the parameter it binds the value to. `col` was resolved from this scope at a
	/// `correlation_depth` above 1.
	///
	/// A column the query reads already keeps its parameter, so each is read once however many
	/// references name it. The name holds the level of the column's query and the position of the
	/// column among those the binding query carries, so the queries on one chain of enclosing
	/// queries bind parameters of different names.
	fn carry(&self, col: &BoundColumnRef) -> Result<String, PlanError> {
		let binder = (1..col.correlation_depth)
			.try_fold(self, |scope, _| scope.parent.as_deref())
			.ok_or_else(|| {
				PlanError::Custom(format!(
					"column \"{}\" belongs to a query {} levels above a query that has fewer",
					col.column, col.correlation_depth
				))
			})?;
		let mut carried = binder.carried.lock().unwrap_or_else(PoisonError::into_inner);
		let source = BoundColumnRef {
			correlation_depth: 1,
			carried_as: None,
			..col.clone()
		};
		let same = |held: &BoundColumnRef| {
			held.relation_index == source.relation_index && held.column == source.column
		};
		if let Some(held) = carried.iter().find(|held| same(&held.column)) {
			return Ok(held.name.clone());
		}
		let name = format!("{CARRIED_PREFIX}{}_{}", binder.level.saturating_sub(1), carried.len());
		carried.push(CarriedColumn {
			name: name.clone(),
			column: source,
		});
		Ok(name)
	}

	/// Resolve a column reference through this scope and the scopes of the enclosing queries.
	fn resolve_column_in_scopes(
		&self,
		parts: &[String],
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<BoundColumnRef, PlanError> {
		match parts.len() {
			0 => Err(PlanError::Custom("empty column reference".into())),
			1 => {
				// Unqualified column name: e.g. `id`
				let col_name = parts[0].clone();
				self.resolve_unqualified_column(&col_name, policy, catalog)
			}
			2 => {
				// Qualified column name: e.g. `tbl.col` or `alias.col`
				let prefix = &parts[0];
				let col_name = &parts[1];
				self.resolve_qualified_column(prefix, col_name, policy, catalog)
			}
			3 => {
				// Schema-qualified column name: e.g. `public.users.id`
				let full_prefix = format!("{}.{}", parts[0], parts[1]);
				let col_name = &parts[2];
				match self.resolve_qualified_column(&full_prefix, col_name, policy, catalog) {
					Ok(col) => return Ok(col),
					Err(err @ PlanError::UndefinedColumn(_)) => return Err(err),
					Err(_) => {}
				}
				// A MySQL table is named by its database wherever it is read, whether or not the
				// `FROM` clause wrote the database.
				if policy.dialect == SqlDialect::MySql
					&& let Some(rel) =
						self.unaliased_relation_of(&parts[0], &parts[1], policy, catalog)
				{
					if rel.lacks_column(col_name, policy) {
						return Err(PlanError::UndefinedColumn(col_name.clone()));
					}
					return Ok(rel.column_ref(rel.column_name(col_name, policy), catalog, policy));
				}
				// If not matching a schema-qualified table, try prefix as table and parts[1..] as
				// nested field
				self.resolve_qualified_column(&parts[0], &parts[1], policy, catalog)
			}
			_ => {
				// Deeper dotted access: try parts[0] as relation, parts[1] as column
				self.resolve_qualified_column(&parts[0], &parts[1], policy, catalog)
			}
		}
	}

	/// The relation of this query that is the table `table` of the database `database`, read in a
	/// `FROM` clause without an alias: MySQL names a table by its alias alone once it has one. A
	/// table the clause wrote without a database is in the current database, and the relations of
	/// `information_schema` are in the database of that name.
	fn unaliased_relation_of(
		&self,
		database: &str,
		table: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Option<&RelationEntry> {
		self.relations.iter().find(|rel| {
			policy.idents_match(&rel.exposed_name, &rel.table_name)
				&& policy.idents_match(&rel.table_name, table)
				&& match rel.schema.as_deref() {
					Some(schema) if schema == crate::catalog::mysql_info::SCHEMA => {
						policy.idents_match(database, "information_schema")
					}
					Some(schema) if schema == crate::catalog::mysql_info::PERF_SCHEMA => {
						policy.idents_match(database, "performance_schema")
					}
					Some(schema) => policy.idents_match(schema, database),
					None => catalog
						.current_database()
						.is_some_and(|current| policy.idents_match(current, database)),
				}
		})
	}

	/// Resolve a column named without its relation.
	///
	/// A relation that does not list its columns (a schemaless table) may hold any column, so a
	/// column that no relation lists is read from the first of those relations that has a value;
	/// it is then no error when it is in none of them or in several, as nothing says it is not.
	/// Every other column is resolved by [`Self::resolve_listed_column`].
	fn resolve_unqualified_column(
		&self,
		col_name: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<BoundColumnRef, PlanError> {
		match self.resolve_open_column(col_name, policy, catalog)? {
			Some(col) => Ok(col),
			None => self.resolve_listed_column(col_name, policy, catalog),
		}
	}

	/// Resolve a column named without its relation among the relations of a join that do not list
	/// their columns.
	///
	/// The column is bound to the relation that leads and carries the others that may hold it in
	/// [`BoundColumnRef::also_in`]. A holder whose column the catalog describes (a link, a declared
	/// type) leads, and the others follow in the order of the FROM clause, as the value of a column
	/// merged by `USING` is that of whichever side has one. A relation whose columns are known and
	/// lack the column cannot hold it. The `id` of every base table is its key, so the first of
	/// these relations holds it and no other is read.
	///
	/// Returns `None` when the column is not one of these relations': a single relation or none, a
	/// relation that lists the column (it binds the column, or the column is ambiguous), or no
	/// relation that may hold it. More than `MAX_COLUMN_HOLDERS` holders is an error, as each is a
	/// level of the lowered expression.
	fn resolve_open_column(
		&self,
		col_name: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<Option<BoundColumnRef>, PlanError> {
		let lists_column = |rel: &RelationEntry| {
			rel.known_columns
				.as_ref()
				.is_some_and(|cols| cols.iter().any(|c| policy.idents_match(c, col_name)))
		};
		if self.relations.len() < 2 || self.relations.iter().any(lists_column) {
			return Ok(None);
		}

		let folded = policy.fold_identifier(col_name).into_owned();
		let limit = if folded == "id" {
			1
		} else {
			MAX_COLUMN_HOLDERS + 1
		};
		let mut holders: Vec<BoundColumnRef> = self
			.relations
			.iter()
			.filter(|rel| rel.known_columns.is_none())
			.take(limit)
			.map(|rel| rel.column_ref(folded.clone(), catalog, policy))
			.collect();
		if holders.len() > MAX_COLUMN_HOLDERS {
			return Err(PlanError::UnsupportedExpression(format!(
				"column \"{col_name}\" may be in more than {MAX_COLUMN_HOLDERS} tables of the FROM clause, qualify it with its table"
			)));
		}
		if holders.is_empty() {
			return Ok(None);
		}

		if let Some(described) = holders.iter().position(|col| {
			col.link_table.is_some()
				|| col.enum_column.is_some()
				|| col.declared_type != crate::SqlType::Unknown
		}) {
			holders.swap(0, described);
			// Each holder is a distinct relation, and `relation_index` is its position in the FROM
			// clause, so the keys are unique and the order does not depend on the sort's stability.
			holders[1..].sort_unstable_by_key(|col| col.relation_index);
		}
		let mut col = holders.remove(0);
		col.also_in = holders.iter().map(|other| other.relation_index).collect();
		Ok(Some(col))
	}

	/// Resolve a column named without its relation from the columns the relations list and from
	/// the outer queries.
	fn resolve_listed_column(
		&self,
		col_name: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<BoundColumnRef, PlanError> {
		if self.relations.is_empty() {
			if let Some(parent) = &self.parent {
				let mut col = parent.resolve_unqualified_column(col_name, policy, catalog)?;
				parent.note_read_by_child(&col);
				col.correlation_depth += 1;
				return Ok(col);
			}
			// In a query without FROM clause, unqualified columns do not exist
			return Err(PlanError::UndefinedColumn(col_name.to_string()));
		}

		// If exactly 1 relation in scope, bind directly to relation 0
		if self.relations.len() == 1 {
			let rel = &self.relations[0];
			if rel.shares_label(col_name, policy) {
				return Err(PlanError::AmbiguousColumn(col_name.to_string()));
			}
			if rel.lacks_column(col_name, policy) {
				return self.resolve_undeclared_column(col_name, policy, catalog);
			}
			return Ok(rel.column_ref(rel.column_name(col_name, policy), catalog, policy));
		}

		// Multiple relations in scope: check known columns across relations. A derived table
		// has the columns its projection names, whether or not the alias lists them.
		let mut matching_relations = Vec::new();
		for rel in &self.relations {
			if rel.shares_label(col_name, policy) {
				return Err(PlanError::AmbiguousColumn(col_name.to_string()));
			}
			let listed = rel
				.known_columns
				.as_ref()
				.is_some_and(|cols| cols.iter().any(|c| policy.idents_match(c, col_name)));
			let projected = rel.source_query.as_ref().is_some_and(|query| {
				query.targets.iter().any(|target| {
					let name = match (&target.alias, &target.expr) {
						(Some(alias), _) => Some(alias.as_str()),
						(None, BoundExpr::Column(col)) if col.column != "*" => {
							Some(col.column.as_str())
						}
						_ => None,
					};
					name.is_some_and(|name| policy.idents_match(name, col_name))
				})
			});
			if listed || projected {
				matching_relations.push(rel);
			}
		}

		if matching_relations.len() == 1 {
			let rel = matching_relations[0];
			return Ok(rel.column_ref(rel.column_name(col_name, policy), catalog, policy));
		} else if matching_relations.len() > 1 {
			// A column `JOIN ... USING` merges is one column, which the first relation reads.
			let folded = policy.fold_identifier(col_name).into_owned();
			if self.using_columns.contains(&folded) {
				return Ok(matching_relations[0].column_ref(folded, catalog, policy));
			}
			return Err(PlanError::AmbiguousColumn(col_name.to_string()));
		}

		// Every relation declares its columns and none has this one.
		if self.relations.iter().all(|rel| rel.closed) {
			return self.resolve_undeclared_column(col_name, policy, catalog);
		}

		// If relations have known columns and col was not found, check parent before fallback
		if self.relations.iter().any(|r| r.known_columns.is_some())
			&& let Some(parent) = &self.parent
			&& let Ok(mut col) = parent.resolve_unqualified_column(col_name, policy, catalog)
		{
			parent.note_read_by_child(&col);
			col.correlation_depth += 1;
			return Ok(col);
		}

		// Fallback when schema is not strictly known (schemaless tables): default to the first
		// relation whose columns are not all declared, as the name cannot be a column of one that
		// declares them.
		let rel = self.relations.iter().find(|rel| !rel.closed).unwrap_or(&self.relations[0]);
		Ok(rel.column_ref(policy.fold_identifier(col_name).into_owned(), catalog, policy))
	}

	/// Resolve `col_name`, which no relation of this scope has as a column, though each declares
	/// all of its columns.
	///
	/// The name may be an output alias of this query (`HAVING total > 1`), a column of an enclosing
	/// query, or a relation's name (a whole-row reference), in that order; an alias and a relation
	/// name read as they would from a table that declares nothing. Otherwise it is no column at
	/// all.
	fn resolve_undeclared_column(
		&self,
		col_name: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<BoundColumnRef, PlanError> {
		let folded = policy.fold_identifier(col_name).into_owned();
		let is_alias = self.targets.iter().any(|target| {
			target.alias.as_deref().is_some_and(|a| policy.idents_match(a, col_name))
		});
		if is_alias {
			return Ok(self.relations[0].column_ref(folded, catalog, policy));
		}
		if let Some(parent) = &self.parent
			&& let Ok(mut col) = parent.resolve_unqualified_column(col_name, policy, catalog)
		{
			parent.note_read_by_child(&col);
			col.correlation_depth += 1;
			return Ok(col);
		}
		if self.name_to_relation.contains_key(&folded) {
			return Ok(self.relations[0].column_ref(folded, catalog, policy));
		}
		Err(PlanError::UndefinedColumn(col_name.to_string()))
	}

	fn resolve_qualified_column(
		&self,
		prefix: &str,
		col_name: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<BoundColumnRef, PlanError> {
		let key = policy.fold_identifier(prefix).into_owned();
		if let Some(&rel_idx) = self.name_to_relation.get(&key) {
			let rel = &self.relations[rel_idx];
			if rel.shares_label(col_name, policy) {
				return Err(PlanError::AmbiguousColumn(col_name.to_string()));
			}
			if rel.lacks_column(col_name, policy) {
				return Err(PlanError::UndefinedColumn(col_name.to_string()));
			}
			return Ok(rel.column_ref(rel.column_name(col_name, policy), catalog, policy));
		}

		// Check parent scope for correlated subqueries
		if let Some(parent) = &self.parent
			&& let Ok(mut col) = parent.resolve_qualified_column(prefix, col_name, policy, catalog)
		{
			parent.note_read_by_child(&col);
			col.correlation_depth += 1;
			return Ok(col);
		}

		Err(PlanError::MissingFromClauseEntry(prefix.to_string()))
	}

	/// Resolve a `GROUP BY` positional ordinal (1-indexed).
	pub fn resolve_group_by_ordinal(&self, pos: usize) -> Result<BoundExpr, PlanError> {
		if pos == 0 || pos > self.targets.len() {
			return Err(PlanError::InvalidGroupByPosition(pos));
		}
		Ok(self.targets[pos - 1].expr.clone())
	}

	/// Resolve an `ORDER BY` positional ordinal (1-indexed).
	pub fn resolve_order_by_ordinal(&self, pos: usize) -> Result<BoundExpr, PlanError> {
		if pos == 0 || pos > self.targets.len() {
			return Err(PlanError::InvalidOrderByPosition(pos));
		}
		let target = &self.targets[pos - 1];
		if let Some(alias) = &target.alias {
			Ok(BoundExpr::Column(BoundColumnRef {
				relation_index: 0,
				relation_name: String::new(),
				column: alias.clone(),
				correlation_depth: 0,
				id_table: None,
				link_table: None,
				enum_column: None,
				composite: None,
				declared_sql: None,
				collation: None,
				declared_type: crate::SqlType::Unknown,
				detached_id: false,
				aggregate_output: false,
				key_read: crate::ir::KeyRead::None,
				also_in: Vec::new(),
				carried_as: None,
			}))
		} else if let BoundExpr::FunctionCall {
			name,
			..
		} = &target.expr
		{
			Ok(BoundExpr::Column(BoundColumnRef {
				relation_index: 0,
				relation_name: String::new(),
				column: name.clone(),
				correlation_depth: 0,
				id_table: None,
				link_table: None,
				enum_column: None,
				composite: None,
				declared_sql: None,
				collation: None,
				declared_type: crate::SqlType::Unknown,
				detached_id: false,
				aggregate_output: false,
				key_read: crate::ir::KeyRead::None,
				also_in: Vec::new(),
				carried_as: None,
			}))
		} else {
			Ok(target.expr.clone())
		}
	}

	/// Look up a target expression by its alias.
	pub fn find_target_by_alias(&self, alias: &str, policy: &DialectPolicy) -> Option<BoundExpr> {
		for target in &self.targets {
			if let Some(a) = &target.alias
				&& policy.idents_match(a, alias)
			{
				return Some(BoundExpr::Column(BoundColumnRef {
					relation_index: 0,
					relation_name: String::new(),
					column: a.clone(),
					correlation_depth: 0,
					id_table: None,
					link_table: None,
					enum_column: None,
					composite: None,
					declared_sql: None,
					collation: None,
					declared_type: crate::SqlType::Unknown,
					detached_id: false,
					aggregate_output: false,
					key_read: crate::ir::KeyRead::None,
					also_in: Vec::new(),
					carried_as: None,
				}));
			}
		}
		None
	}

	/// Expand `*` to all columns or a wildcard target.
	///
	/// The `*` over several relations that all list their columns stands for the columns of each
	/// of them, in the order of the statement, a name that two relations share included: the rows
	/// of a join keep the fields of the relations after the first under internal names, which a
	/// client would read as columns of their own. A join that merges columns (`USING`, `NATURAL`)
	/// lists each merged column once, ahead of the rest. A join that has a relation whose columns
	/// are not listed keeps the `*`, and its rows are shaped from the fields they hold.
	pub fn expand_wildcard(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> Result<Vec<BoundTarget>, PlanError> {
		let mut targets = Vec::new();
		let mut has_known = false;

		let joined = self.relations.len() > 1;
		let declared = self.relations.iter().any(|rel| rel.closed);
		let listed = self.relations.iter().all(|rel| rel.known_columns.is_some());
		let items: Vec<(usize, String)> = if joined && listed {
			self.star_layout(0..self.relations.len(), policy)?.unwrap_or_default()
		} else {
			self.relations
				.iter()
				.flat_map(|rel| {
					rel.known_columns.iter().flatten().map(|col| (rel.relation_index, col.clone()))
				})
				.collect()
		};
		for (index, col) in &items {
			let rel = &self.relations[*index];
			has_known = true;
			targets.push(if rel.closed {
				rel.declared_target(col, catalog, policy)
			} else {
				BoundTarget {
					expr: BoundExpr::Column(rel.column_ref(col.clone(), catalog, policy)),
					alias: Some(rel.label(col)),
					// A system view has no stored record to read whole: each of its
					// columns is selected by name.
					is_wildcard: rel.source_query.is_none() && rel.is_base_table,
					table_wildcard: None,
				}
			});
		}

		if has_known && !targets.is_empty() && (!joined || !declared || listed) {
			Ok(targets)
		} else {
			// Schemaless or unknown catalog: retain single wildcard
			Ok(vec![BoundTarget {
				expr: BoundExpr::Column(BoundColumnRef {
					relation_index: 0,
					relation_name: String::new(),
					column: "*".to_string(),
					correlation_depth: 0,
					id_table: None,
					link_table: None,
					enum_column: None,
					composite: None,
					declared_sql: None,
					collation: None,
					declared_type: crate::SqlType::Unknown,
					detached_id: false,
					aggregate_output: false,
					key_read: crate::ir::KeyRead::None,
					also_in: Vec::new(),
					carried_as: None,
				}),
				alias: None,
				is_wildcard: true,
				table_wildcard: None,
			}])
		}
	}

	/// Expand `tbl.*` for a specific relation.
	pub fn expand_table_wildcard(
		&self,
		table_prefix: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<Vec<BoundTarget>, PlanError> {
		self.expand_table_wildcard_in(table_prefix, policy, catalog, false)
	}

	/// Expand `tbl.*` for a specific relation, leaving the refusal for lack of columns to the
	/// schema: a catalog that [defers its schema checks](BinderCatalog::defers_schema_checks) is
	/// offered the `*` of the relation in place of its columns, and the statement is bound again
	/// once the tables are described.
	pub fn expand_table_wildcard_deferring(
		&self,
		table_prefix: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
	) -> Result<Vec<BoundTarget>, PlanError> {
		self.expand_table_wildcard_in(table_prefix, policy, catalog, true)
	}

	fn expand_table_wildcard_in(
		&self,
		table_prefix: &str,
		policy: &DialectPolicy,
		catalog: &dyn BinderCatalog,
		defer: bool,
	) -> Result<Vec<BoundTarget>, PlanError> {
		let key = policy.fold_identifier(table_prefix).into_owned();
		let rel_idx = self
			.name_to_relation
			.get(&key)
			.copied()
			.or_else(|| {
				if policy.dialect == SqlDialect::MySql
					&& let Some((db, tbl)) = table_prefix.split_once('.')
				{
					self.unaliased_relation_of(db, tbl, policy, catalog).map(|r| r.relation_index)
				} else {
					None
				}
			})
			.ok_or_else(|| PlanError::MissingFromClauseEntry(table_prefix.to_string()))?;

		let rel = &self.relations[rel_idx];
		if let Some(cols) = &rel.known_columns {
			let mut targets = Vec::new();
			for col in cols {
				targets.push(if rel.closed {
					rel.declared_target(col, catalog, policy)
				} else {
					BoundTarget {
						expr: BoundExpr::Column(rel.column_ref(col.clone(), catalog, policy)),
						alias: Some(rel.label(col)),
						is_wildcard: false,
						table_wildcard: Some(table_prefix.to_string()),
					}
				});
			}
			Ok(targets)
		} else if self.relations.len() == 1 || (defer && catalog.defers_schema_checks()) {
			// The one relation of the query, whose columns are not known: its `*` is the `*` of
			// the query. A catalog that describes no table says nothing of the columns of a
			// relation among several, and is given the same `*` to be lowered again.
			Ok(vec![BoundTarget {
				expr: BoundExpr::Column(BoundColumnRef {
					relation_index: rel.relation_index,
					relation_name: rel.exposed_name.clone(),
					column: "*".to_string(),
					correlation_depth: 0,
					id_table: None,
					link_table: None,
					enum_column: None,
					composite: None,
					declared_sql: None,
					collation: None,
					declared_type: crate::SqlType::Unknown,
					detached_id: false,
					aggregate_output: false,
					key_read: crate::ir::KeyRead::None,
					also_in: Vec::new(),
					carried_as: None,
				}),
				alias: None,
				is_wildcard: true,
				table_wildcard: Some(table_prefix.to_string()),
			}])
		} else {
			// The rows of a join keep the fields of the relations after the first under internal
			// names, so the fields of one relation cannot be selected by a wildcard.
			Err(PlanError::unsupported(format!(
				"{table_prefix}.* of a table whose columns are not known, in a query of several tables"
			)))
		}
	}
}

/// What a `LATERAL` subquery reads of the relations to its left that a correlated read cannot
/// answer: a correlated read is the field of that name of the row on the left, which is the field
/// of the first relation.
#[derive(Debug, Default)]
pub struct LateralReads {
	/// A column of a relation other than the first.
	pub later_relation: AtomicBool,
	/// A column named without its relation that more than one relation may hold, because they
	/// do not list their columns.
	pub unqualified_in_several: AtomicBool,
	/// A column of a relation of a query that encloses the one that holds the lateral join, which
	/// a correlated read two levels up cannot reach.
	pub of_an_enclosing_query: AtomicBool,
}

impl QueryScope {
	/// Have `reads` record what the scopes below this one read of its relations.
	pub fn watch_lateral_reads(&mut self, reads: Arc<LateralReads>) {
		self.lateral_reads = Some(reads);
	}

	/// Note that a scope below this one resolved `col`, to this scope's relations or, when its
	/// `correlation_depth` is above 0, to those of a scope above this one.
	fn note_read_by_child(&self, col: &BoundColumnRef) {
		let Some(reads) = &self.lateral_reads else {
			return;
		};
		if col.correlation_depth > 0 {
			// The column was found in a scope above this one, however the subquery below named it.
			reads.of_an_enclosing_query.store(true, Ordering::Relaxed);
			return;
		}
		if col.relation_index > 0 {
			reads.later_relation.store(true, Ordering::Relaxed);
		}
		if !col.also_in.is_empty() {
			reads.unqualified_in_several.store(true, Ordering::Relaxed);
		}
	}
}
