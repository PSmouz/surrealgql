//! Metadata-only binding of PostgreSQL writes. The analysis query is never executed.

use std::collections::{HashMap, HashSet};

use surrealdb_pgsql::ast::expr::{ColumnRef, Expr, QualifiedName};
use surrealdb_pgsql::ast::op::BinaryOperator;
use surrealdb_pgsql::ast::stmt::{OnConflictAction, ResTarget, SelectStmt, Statement, TableRef};

use super::{ParameterDescriptor, ResultDescriptor, SqlType};
use crate::binder::cte_write::CteMode;
use crate::binder::pgsql::{bind_expr, bind_select, bind_top_select, bind_with_clause};
use crate::ir::BoundSelect;
use crate::{BinderCatalog, BoundBinaryOp, BoundExpr, DialectPolicy, PlanError, QueryScope};

/// A SELECT-shaped analysis of a write's target, predicates and returned expressions.
/// It supplies catalog dependencies without executing or lowering the write.
pub struct PgWriteAnalysis {
	pub query: SelectStmt,
	relation: QualifiedName,
	assignments: Vec<(String, Expr)>,
	/// The values of the rows of an `INSERT ... VALUES` that lists no columns, by position: for
	/// each row, the position and the expression of its values, which are given the type of the
	/// column at that position, which only the catalog says.
	positional: Vec<Vec<(usize, Expr)>>,
	/// The `WHERE` of `ON CONFLICT DO UPDATE`, which may read `EXCLUDED`.
	conflict_condition: Option<Expr>,
	/// The alias of the target table.
	alias: Option<String>,
	/// The query an `INSERT ... SELECT` takes its rows from.
	source: Option<SelectStmt>,
	returning: bool,
}

pub struct PgWriteMetadata {
	pub parameters: ParameterDescriptor,
	pub result: Option<ResultDescriptor>,
	/// The declared types of the columns a `RETURNING *` stands for.
	pub wildcard_types: HashMap<String, SqlType>,
	/// The SQL types the columns a `RETURNING *` stands for are declared with.
	pub wildcard_declared: HashMap<String, crate::declared_type::DeclaredSqlType>,
}

impl PgWriteAnalysis {
	pub fn new(statement: &Statement) -> Option<Self> {
		let mut conflict_condition = None;
		let mut alias = None;
		let mut source = None;
		let mut positional = Vec::new();
		let (relation, with, from, predicate, returning, assignments, span) = match statement {
			Statement::Insert(insert) => {
				alias.clone_from(&insert.alias);
				let mut assignments = Vec::new();
				if let Some(rows) = &insert.values {
					for row in rows {
						assignments.extend(insert.columns.iter().cloned().zip(row.iter().cloned()));
						if insert.columns.is_empty() {
							positional.push(row.iter().cloned().enumerate().collect());
						}
					}
				}
				// A parameter that is an item of the query an `INSERT ... SELECT` reads, or of a
				// query combined with it by a set operation, is written to the column at its
				// position, and has the type of that column.
				if let Some(query) = insert.query.as_deref() {
					let mut operand = Some(query);
					while let Some(select) = operand {
						assignments.extend(
							insert
								.columns
								.iter()
								.cloned()
								.zip(select.targets.iter().map(|target| target.expr.clone()))
								.filter(|(_, value)| matches!(value, Expr::Param { .. })),
						);
						operand = select.set_op.as_ref().map(|operation| &*operation.right);
					}
					source = Some(query.clone());
				}
				if let Some(conflict) = &insert.on_conflict
					&& let OnConflictAction::DoUpdate(items) = &conflict.action
				{
					assignments
						.extend(items.iter().map(|item| (item.column.clone(), item.value.clone())));
					conflict_condition.clone_from(&conflict.where_clause);
				}
				(
					&insert.relation,
					&insert.with,
					None,
					None,
					&insert.returning,
					assignments,
					insert.span,
				)
			}
			Statement::Update(update) => {
				alias.clone_from(&update.alias);
				(
					&update.relation,
					&update.with,
					update.from.as_ref(),
					update.where_clause.clone(),
					&update.returning,
					update
						.assignments
						.iter()
						.map(|item| (item.column.clone(), item.value.clone()))
						.collect(),
					update.span,
				)
			}
			Statement::Delete(delete) => {
				alias.clone_from(&delete.alias);
				(
					&delete.relation,
					&delete.with,
					delete.using.as_ref(),
					delete.where_clause.clone(),
					&delete.returning,
					Vec::new(),
					delete.span,
				)
			}
			Statement::Copy(_)
			| Statement::Unsupported(_)
			| Statement::Select(_)
			| Statement::Truncate(_)
			| Statement::CreateTable(_)
			| Statement::CreateTableAs(_)
			| Statement::CreateIndex(_)
			| Statement::CreateView(_)
			| Statement::RefreshMaterializedView(_)
			| Statement::AlterTable(_)
			| Statement::CreateSchema(_)
			| Statement::CreateDatabase(_)
			| Statement::DropDatabase(_)
			| Statement::CreateExtension(_)
			| Statement::CreateType(_)
			| Statement::AlterType(_)
			| Statement::CreateDomain(_)
			| Statement::CreateSequence(_)
			| Statement::AlterSequence(_)
			| Statement::AlterDomain(_)
			| Statement::CreateCompositeType(_)
			| Statement::Drop(_)
			| Statement::CommentOn(_)
			| Statement::Grant(_)
			| Statement::Revoke(_)
			| Statement::CreatePolicy(_)
			| Statement::AlterPolicy(_)
			| Statement::DropPolicy(_)
			| Statement::CreateRole(_)
			| Statement::AlterRole(_)
			| Statement::DropRole(_)
			| Statement::Do(_)
			| Statement::AlterIndex(_)
			| Statement::Transaction(_)
			| Statement::Set(_)
			| Statement::Show(_)
			| Statement::Reset(_)
			| Statement::Discard(_)
			| Statement::Explain(_)
			| Statement::Prepare(_)
			| Statement::Execute(_)
			| Statement::Deallocate(_)
			| Statement::CreatePropertyGraph(_)
			| Statement::DropPropertyGraph(_)
			| Statement::Empty => return None,
		};
		let mut sources = vec![TableRef::Table {
			name: physical_name(relation, with.is_some()),
			alias: alias.clone().map(|name| surrealdb_pgsql::ast::stmt::TableAlias {
				name,
				columns: Vec::new(),
				span: relation.span,
			}),
			span: relation.span,
		}];
		sources.extend(from.into_iter().flatten().cloned());
		Some(Self {
			query: SelectStmt {
				with: with.clone(),
				distinct: None,
				targets: returning.clone().unwrap_or_default(),
				from: sources,
				where_clause: predicate,
				group_by: Vec::new(),
				having: None,
				window: Vec::new(),
				order_by: Vec::new(),
				limit: None,
				offset: None,
				locking: Vec::new(),
				set_op: None,
				group: None,
				span,
			},
			relation: relation.clone(),
			assignments,
			positional,
			conflict_condition,
			alias,
			source,
			returning: returning.is_some(),
		})
	}

	/// The query an `INSERT ... SELECT` takes its rows from, whose tables the catalog that
	/// [`Self::describe`] is given must describe as well as those of [`Self::query`].
	pub fn source(&self) -> Option<&SelectStmt> {
		self.source.as_ref()
	}

	/// Refuse an `INSERT ... VALUES` that lists no columns into a table whose declared order
	/// `catalog` does not give, as the statement is refused when it runs.
	///
	/// This is for a statement that is described on its own, where no other statement of its
	/// request can create the table. A catalog that only records what it is asked is not refused,
	/// since the statement is described again against the schema.
	pub fn check_column_order(&self, catalog: &dyn BinderCatalog) -> Result<(), PlanError> {
		if self.positional.is_empty() {
			return Ok(());
		}
		let (schema, table) = crate::resolve_pgsql_table_name(&self.relation.parts, Some(catalog))?;
		if catalog.positional_columns(schema.as_deref(), &table).is_some()
			|| catalog.defers_schema_checks()
		{
			return Ok(());
		}
		Err(PlanError::UnsupportedStatement(crate::lower::write::UNLISTED_COLUMNS_UNKNOWN.into()))
	}

	pub fn describe(
		&self,
		catalog: &dyn BinderCatalog,
		declared: &[i32],
	) -> Result<PgWriteMetadata, PlanError> {
		let policy = DialectPolicy::postgres();
		let bound = bind_top_select(&self.query, catalog, &policy)?;
		let mut enum_params: HashMap<usize, u32> = HashMap::new();
		let mut enum_arrays: HashMap<usize, u32> = HashMap::new();
		// A write that reads other relations answers with the rows of a join, whose columns are
		// each held under a key of their own.
		let joined = self.query.from.len() > 1;
		// The analysis query is typed in the order PostgreSQL analyses an `UPDATE` or a `DELETE`:
		// `WITH`, `FROM`/`USING`, `WHERE`, then `RETURNING`.
		let described = bound.describe_write_parameters(catalog);
		// The enums, and the lists of the labels of one, that the clauses the analysis query is
		// built from (`WITH`, `FROM`/`USING`, `WHERE`, `RETURNING`) compare parameters with. They
		// are read first, as their types are, and the values the statement writes give an enum
		// to a parameter they leave without one.
		let mut compared_enums = HashMap::new();
		let mut compared_arrays = HashMap::new();
		note_enum_params(described.enum_params, &mut compared_enums);
		note_enum_params(described.enum_array_params, &mut compared_arrays);
		let mut params: HashMap<usize, SqlType> =
			described.param_types.into_iter().enumerate().map(|(i, ty)| (i + 1, ty)).collect();
		if joined {
			self.collect_assigned_param_types(
				&bound,
				catalog,
				&policy,
				&mut params,
				&mut enum_params,
				&mut enum_arrays,
			)?;
		}
		let (schema, table) = crate::resolve_pgsql_table_name(&self.relation.parts, Some(catalog))?;
		let mut scope = QueryScope::new();
		// The common table expressions of the statement are in scope for the values it assigns, as
		// they are for its condition.
		if let Some(with) = &self.query.with {
			bind_with_clause(with, &mut scope, catalog, &policy, CteMode::HeldWithWrites)?;
		}
		scope.register_relation(schema.clone(), &table, self.alias.clone(), catalog, &policy);
		// EXCLUDED has the target's column types, without adding an ambiguous second relation.
		scope.name_to_relation.insert("excluded".to_string(), 0);
		// The values of an `INSERT ... VALUES` that lists no columns are written to the columns
		// of the table in the order it declares them; where the catalog does not give that order
		// their parameters are left to the rest of the statement, which is refused when it runs
		// (see `check_column_order`).
		let positional: Vec<(String, Expr)> = match catalog
			.positional_columns(schema.as_deref(), &table)
			.filter(|_| !self.positional.is_empty())
		{
			Some(columns) => self
				.positional
				.iter()
				.flatten()
				.filter_map(|(position, value)| {
					columns.get(*position).map(|column| (column.clone(), value.clone()))
				})
				.collect(),
			None => Vec::new(),
		};
		for (column, value) in self.assignments.iter().chain(&positional).filter(|_| !joined) {
			let target = BoundExpr::Column(scope.resolve_column(
				std::slice::from_ref(column),
				&policy,
				catalog,
			)?);
			if is_default_keyword(value) {
				continue;
			}
			let value = bind_expr(value, &scope, catalog, &policy)?;
			let constraint = BoundExpr::Binary {
				left: Box::new(target),
				op: BoundBinaryOp::Equal,
				right: Box::new(value),
			};
			bound.collect_param_types_from_expr(&constraint, catalog, &mut params);
			note_enum_shapes(&constraint, catalog, &mut enum_params, &mut enum_arrays);
		}
		if let Some(condition) = &self.conflict_condition {
			let condition = bind_expr(condition, &scope, catalog, &policy)?;
			bound.collect_param_types_from_expr(&condition, catalog, &mut params);
			// The condition is read after the values the statement writes, as its types are.
			note_enum_shapes(&condition, catalog, &mut enum_params, &mut enum_arrays);
		}
		if let Some(source) = &self.source {
			// The parameters the rows are read with are typed as the query types them, where the
			// columns they are written to have not typed them.
			let source = bind_select(source, catalog, &policy, None)?;
			// Each query of a set operation holds parameters of its own.
			let mut operand = Some(&source);
			while let Some(query) = operand {
				let described = query.describe_parameters(catalog);
				for (index, ty) in described.param_types.into_iter().enumerate() {
					let existing = params.entry(index + 1).or_insert(ty);
					if *existing == SqlType::Unknown {
						*existing = ty;
					}
				}
				let mut query_enums = HashMap::new();
				let mut query_arrays = HashMap::new();
				note_enum_params(described.enum_params, &mut query_enums);
				note_enum_params(described.enum_array_params, &mut query_arrays);
				collect_nested_enum_params(query, catalog, &mut query_enums, &mut query_arrays);
				fill_enum_slots(query_enums, query_arrays, &mut enum_params, &mut enum_arrays);
				operand = query.set_op.as_ref().map(|operation| &*operation.right);
			}
		}
		prefer_enum_slots(compared_enums, compared_arrays, &mut enum_params, &mut enum_arrays);
		let max = params.keys().copied().max().unwrap_or(0);
		let parameters = ParameterDescriptor {
			param_types: (1..=max)
				.map(|i| params.get(&i).copied().unwrap_or(SqlType::Unknown))
				.collect(),
			enum_params: BoundSelect::enum_param_slots(&enum_params, max),
			enum_array_params: BoundSelect::enum_param_slots(&enum_arrays, max),
		};
		let result = if self.returning {
			bound.describe_static(catalog, &policy)
		} else {
			None
		};
		let result = result.map(|mut result| {
			// The rows of a write are named by `returning_name`, whatever the analysis query
			// would have named its columns, so they are read by name. The rows of a write over
			// a join are read by key.
			if !joined {
				for column in &mut result.columns {
					column.key = None;
				}
			}
			if result.columns.len() == self.query.targets.len() {
				for (index, (column, target)) in
					result.columns.iter_mut().zip(&self.query.targets).enumerate()
				{
					column.name = returning_name(target);
					if let BoundExpr::Param {
						index,
						..
					} = &bound.targets[index].expr
					{
						column.ty = declared
							.get(index - 1)
							.and_then(|oid| SqlType::from_pg_oid(*oid))
							.or_else(|| parameters.param_types.get(index - 1).copied())
							.unwrap_or(SqlType::Unknown);
					}
				}
			}
			result
		});
		if let Some(result) = result.as_ref().filter(|_| !joined) {
			let mut names = HashSet::new();
			if result.columns.iter().any(|column| !names.insert(&column.name)) {
				return Err(PlanError::UnsupportedExpression(
					"duplicate RETURNING column names; use distinct aliases".to_string(),
				));
			}
		}
		let (wildcard_types, wildcard_declared) = if self.returning && result.is_none() {
			(bound.wildcard_column_types(catalog), bound.wildcard_declared_sql_types(catalog))
		} else {
			(HashMap::new(), HashMap::new())
		};
		Ok(PgWriteMetadata {
			parameters,
			result,
			wildcard_types,
			wildcard_declared,
		})
	}

	/// The types of the parameters that the assignments of a write over a join read: each is the
	/// type of the column it is assigned to. The assignments are bound beside the relations of the
	/// join, which they may read.
	fn collect_assigned_param_types(
		&self,
		bound: &BoundSelect,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
		enum_params: &mut HashMap<usize, u32>,
		enum_arrays: &mut HashMap<usize, u32>,
	) -> Result<(), PlanError> {
		let qualifier = match &self.alias {
			Some(alias) => alias.clone(),
			None => self.relation.parts.last().cloned().unwrap_or_default(),
		};
		let targets: Vec<ResTarget> = self
			.assignments
			.iter()
			.filter(|(_, value)| !is_default_keyword(value))
			.map(|(column, value)| ResTarget {
				expr: Expr::BinaryOp {
					left: Box::new(Expr::ColumnRef(ColumnRef {
						fields: vec![qualifier.clone(), column.clone()],
						span: value.span(),
					})),
					op: BinaryOperator::Eq,
					right: Box::new(value.clone()),
					span: value.span(),
				},
				alias: None,
				span: value.span(),
			})
			.collect();
		if targets.is_empty() {
			return Ok(());
		}
		let assigned = bind_select(
			&SelectStmt {
				targets,
				where_clause: None,
				..self.query.clone()
			},
			catalog,
			policy,
			None,
		)?;
		for target in &assigned.targets {
			bound.collect_param_types_from_expr(&target.expr, catalog, params);
			note_enum_shapes(&target.expr, catalog, enum_params, enum_arrays);
		}
		Ok(())
	}
}

/// The parameters of the data-modifying statements in the `WITH` clause of `select`, each typed as
/// [`PgWriteAnalysis::describe`] types the parameters of a write: by the column it is written to.
/// A statement reads the queries of the clause before it. One that cannot be described adds
/// nothing, which leaves its parameters to be typed by the client.
pub fn describe_write_ctes(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	declared: &[i32],
) -> ParameterDescriptor {
	let mut described = ParameterDescriptor {
		param_types: Vec::new(),
		enum_params: Vec::new(),
		enum_array_params: Vec::new(),
	};
	let Some(with) = &select.with else {
		return described;
	};
	for (index, cte) in with.ctes.iter().enumerate() {
		let mut statement = (*cte.query).clone();
		let slot = if let Statement::Insert(insert) = &mut statement {
			&mut insert.with
		} else if let Statement::Update(update) = &mut statement {
			&mut update.with
		} else if let Statement::Delete(delete) = &mut statement {
			&mut delete.with
		} else {
			continue;
		};
		if slot.is_some() {
			continue;
		}
		let before = crate::binder::cte_write::queries_before(with, index);
		*slot = (!before.ctes.is_empty()).then_some(before);
		let Some(analysis) = PgWriteAnalysis::new(&statement) else {
			continue;
		};
		let Ok(metadata) = analysis.describe(catalog, declared) else {
			continue;
		};
		let ParameterDescriptor {
			param_types,
			enum_params,
			enum_array_params,
		} = metadata.parameters;
		if described.param_types.len() < param_types.len() {
			described.param_types.resize(param_types.len(), SqlType::Unknown);
		}
		for (slot, ty) in described.param_types.iter_mut().zip(param_types) {
			if *slot == SqlType::Unknown {
				*slot = ty;
			}
		}
		if described.enum_params.len() < enum_params.len() {
			described.enum_params.resize(enum_params.len(), None);
		}
		if described.enum_array_params.len() < enum_array_params.len() {
			described.enum_array_params.resize(enum_array_params.len(), None);
		}
		// A parameter is a label or a list of labels, as the first statement that gives it either
		// says.
		for (index, id) in enum_params.into_iter().enumerate() {
			if described.enum_array_params.get(index).is_none_or(Option::is_none)
				&& described.enum_params[index].is_none()
			{
				described.enum_params[index] = id;
			}
		}
		for (index, id) in enum_array_params.into_iter().enumerate() {
			if described.enum_params.get(index).is_none_or(Option::is_none)
				&& described.enum_array_params[index].is_none()
			{
				described.enum_array_params[index] = id;
			}
		}
	}
	described
}

/// The name of the table a write is at, spelled, when `with` says the statement has common table
/// expressions, so that it names that table whatever they are called: a bare name in a `FROM` list
/// reads a common table expression of that name first, whereas the target of a write is always
/// the table.
pub(crate) fn physical_name(relation: &QualifiedName, with: bool) -> QualifiedName {
	match relation.parts.as_slice() {
		[table] if with => QualifiedName {
			parts: vec!["public".to_string(), table.clone()],
			span: relation.span,
		},
		_ => relation.clone(),
	}
}

/// Notes the parameters that `slots` gives an enum type, keeping the type already noted for a
/// parameter.
fn note_enum_params(slots: Vec<Option<u32>>, out: &mut HashMap<usize, u32>) {
	for (index, id) in slots.into_iter().enumerate() {
		if let Some(id) = id {
			out.entry(index + 1).or_insert(id);
		}
	}
}

/// Notes the enum parameters, and the parameters that are lists of the labels of an enum, of the
/// derived tables that `select` reads from, at any depth. The description of the parameters of a
/// query carries the lists of labels that its own clauses give them only.
fn collect_nested_enum_params(
	select: &BoundSelect,
	catalog: &dyn BinderCatalog,
	enums: &mut HashMap<usize, u32>,
	arrays: &mut HashMap<usize, u32>,
) {
	use crate::ir::BoundTableSource;

	fn derived_tables<'a>(source: &'a BoundTableSource, queries: &mut Vec<&'a BoundSelect>) {
		match source {
			BoundTableSource::Subquery {
				query,
				..
			}
			| BoundTableSource::LateralQuery {
				query,
				..
			} => queries.push(query),
			BoundTableSource::Join {
				left,
				right,
				..
			} => {
				derived_tables(left, queries);
				derived_tables(right, queries);
			}
			BoundTableSource::Table {
				..
			}
			| BoundTableSource::Lateral {
				..
			}
			| BoundTableSource::Values => {}
		}
	}
	let mut queries = Vec::new();
	if let Some(from) = &select.from {
		derived_tables(from, &mut queries);
	}
	for query in queries {
		let described = query.describe_parameters(catalog);
		note_enum_params(described.enum_params, enums);
		note_enum_params(described.enum_array_params, arrays);
		collect_nested_enum_params(query, catalog, enums, arrays);
	}
}

/// Whether `expr` is the `DEFAULT` keyword of a `VALUES` row or an assignment, which the parser
/// reads as a column reference of that name. It stands for the column's default and names no
/// column of the table.
pub(crate) fn is_default_keyword(expr: &Expr) -> bool {
	matches!(
		expr,
		Expr::ColumnRef(column)
			if column.fields.len() == 1 && column.fields[0].eq_ignore_ascii_case("DEFAULT")
	)
}

/// Notes the parameters that `expr` sets beside a column of an enum, or of a list of its labels,
/// as [`fill_enum_slots`] notes them: a parameter `enum_params` or `enum_arrays` already holds
/// keeps its shape, and one `expr` sets beside both is noted as a label. Each value a write
/// writes, and each of its other clauses, is read on its own, so the first that gives a parameter
/// an enum gives it its shape.
fn note_enum_shapes(
	expr: &BoundExpr,
	catalog: &dyn BinderCatalog,
	enum_params: &mut HashMap<usize, u32>,
	enum_arrays: &mut HashMap<usize, u32>,
) {
	let mut enums = HashMap::new();
	let mut arrays = HashMap::new();
	BoundSelect::collect_enum_params(expr, catalog, &mut enums);
	BoundSelect::collect_enum_array_params(expr, catalog, &mut arrays);
	fill_enum_slots(enums, arrays, enum_params, enum_arrays);
}

/// Gives each parameter that neither `enum_params` nor `enum_arrays` holds the enum `enums` names
/// for it, or else the list of the labels of the enum `arrays` names for it. A parameter is held
/// by one of the two maps at most, since the client is told one type for it.
fn fill_enum_slots(
	enums: HashMap<usize, u32>,
	arrays: HashMap<usize, u32>,
	enum_params: &mut HashMap<usize, u32>,
	enum_arrays: &mut HashMap<usize, u32>,
) {
	for (index, id) in enums {
		if !enum_arrays.contains_key(&index) {
			enum_params.entry(index).or_insert(id);
		}
	}
	for (index, id) in arrays {
		if !enum_params.contains_key(&index) {
			enum_arrays.entry(index).or_insert(id);
		}
	}
}

/// As [`fill_enum_slots`], giving each parameter that `enums` or `arrays` names the enum, or the
/// list, they name for it in place of what `enum_params` and `enum_arrays` hold. A parameter
/// both name is given the enum.
fn prefer_enum_slots(
	enums: HashMap<usize, u32>,
	arrays: HashMap<usize, u32>,
	enum_params: &mut HashMap<usize, u32>,
	enum_arrays: &mut HashMap<usize, u32>,
) {
	for index in enums.keys().chain(arrays.keys()) {
		enum_params.remove(index);
		enum_arrays.remove(index);
	}
	fill_enum_slots(enums, arrays, enum_params, enum_arrays);
}

/// The label shared by RETURNING metadata and write lowering.
pub fn returning_name(target: &ResTarget) -> String {
	fn label(expr: &Expr) -> String {
		match expr {
			Expr::ColumnRef(column) => {
				column.fields.last().cloned().unwrap_or_else(|| "?column?".into())
			}
			Expr::FunctionCall {
				name,
				..
			} => name.parts.last().cloned().unwrap_or_else(|| "?column?".into()),
			Expr::FieldSelect {
				field,
				..
			} => field.clone(),
			Expr::Grouping {
				expr,
				..
			}
			| Expr::TypeCast {
				expr,
				..
			} => label(expr),
			Expr::Literal {
				..
			}
			| Expr::Param {
				..
			}
			| Expr::UnaryOp {
				..
			}
			| Expr::BinaryOp {
				..
			}
			| Expr::Subscript {
				..
			}
			| Expr::Slice {
				..
			}
			| Expr::Between {
				..
			}
			| Expr::InList {
				..
			}
			| Expr::IsNull {
				..
			}
			| Expr::IsTrue {
				..
			}
			| Expr::IsFalse {
				..
			}
			| Expr::IsUnknown {
				..
			}
			| Expr::IsDistinctFrom {
				..
			}
			| Expr::Case {
				..
			}
			| Expr::Collate {
				..
			} => "?column?".into(),
			Expr::AtTimeZone {
				..
			} => "timezone".into(),
			Expr::ArrayConstructor {
				..
			}
			| Expr::Row {
				..
			}
			| Expr::IsBound {
				..
			}
			| Expr::JsonObject {
				..
			}
			| Expr::JsonArray {
				..
			}
			| Expr::JsonExists {
				..
			}
			| Expr::JsonValue {
				..
			}
			| Expr::JsonQuery {
				..
			}
			| Expr::Subquery {
				..
			}
			| Expr::Exists {
				..
			}
			| Expr::InSubquery {
				..
			}
			| Expr::ArraySubquery {
				..
			}
			| Expr::Quantified {
				..
			}
			| Expr::QuantifiedArray {
				..
			} => "?column?".into(),
		}
	}
	target.alias.clone().unwrap_or_else(|| label(&target.expr))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::MemoryCatalog;

	fn describe(sql: &str) -> Result<PgWriteMetadata, PlanError> {
		let catalog = MemoryCatalog::new()
			.with_column_type("people", "id", SqlType::Int8)
			.with_column_type("people", "age", SqlType::Int8)
			.with_column_type("people", "active", SqlType::Bool)
			.with_column_type("people", "name", SqlType::Text);
		let statements = surrealdb_pgsql::parse_statements(sql).unwrap();
		PgWriteAnalysis::new(&statements[0]).unwrap().describe(&catalog, &[])
	}

	#[test]
	fn the_where_of_do_update_constrains_parameters_through_a_qualified_column() {
		let metadata = describe("INSERT INTO \"public\".\"people\" (id, name, age, active) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO UPDATE SET age = $5 WHERE (\"public\".\"people\".\"id\" = $6 AND 1 = 1) RETURNING id, age").unwrap();
		assert_eq!(
			metadata.parameters.param_types,
			[
				SqlType::Int8,
				SqlType::Text,
				SqlType::Int8,
				SqlType::Bool,
				SqlType::Int8,
				SqlType::Int8
			]
		);
		let metadata = describe("INSERT INTO people AS p (id, age) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET age = EXCLUDED.age WHERE p.age < $3 AND EXCLUDED.age > $4").unwrap();
		assert_eq!(
			metadata.parameters.param_types,
			[SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8]
		);
	}

	#[test]
	fn the_parameters_of_an_insert_select_are_typed_by_the_columns_and_by_the_query() {
		// A parameter that is an item of the query has the type of the column it is written to;
		// the others have the type the query gives them.
		let metadata = describe(
			"INSERT INTO people (id, name) SELECT $1, $2 FROM people WHERE age > $3 \
			 ORDER BY id LIMIT $4 RETURNING id, name",
		)
		.unwrap();
		assert_eq!(
			metadata.parameters.param_types,
			[SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8]
		);
		let metadata =
			describe("INSERT INTO people (age, name) SELECT age, $1 AS name FROM people").unwrap();
		assert_eq!(metadata.parameters.param_types, [SqlType::Text]);
	}

	#[test]
	fn the_parameters_of_every_query_of_a_set_operation_of_an_insert_select_are_typed() {
		for (sql, expected) in [
			(
				"INSERT INTO people (id) SELECT id FROM people WHERE false \
				 UNION ALL SELECT id FROM people WHERE id = $1",
				vec![SqlType::Int8],
			),
			(
				"INSERT INTO people (id) SELECT id FROM people WHERE name = $1 \
				 UNION SELECT id FROM people WHERE age > $2 \
				 EXCEPT SELECT id FROM people WHERE name = $3",
				vec![SqlType::Text, SqlType::Int8, SqlType::Text],
			),
			(
				"INSERT INTO people (id) SELECT id FROM people WHERE age = $2 \
				 INTERSECT SELECT id FROM people WHERE name = $1 ORDER BY id LIMIT $3",
				vec![SqlType::Text, SqlType::Int8, SqlType::Int8],
			),
		] {
			let metadata = describe(sql).unwrap();
			assert_eq!(metadata.parameters.param_types, expected, "{sql}");
		}
	}

	#[test]
	fn a_parameter_that_is_an_item_of_any_query_of_a_set_operation_is_typed_by_its_column() {
		for (sql, expected) in [
			(
				"INSERT INTO people (id) SELECT id FROM people WHERE false UNION ALL SELECT $1",
				vec![SqlType::Int8],
			),
			(
				"INSERT INTO people (id, name) SELECT id, name FROM people WHERE false \
				 UNION ALL SELECT $1, $2",
				vec![SqlType::Int8, SqlType::Text],
			),
			(
				"INSERT INTO people (id) SELECT id FROM people UNION ALL SELECT $1 \
				 UNION ALL SELECT $2",
				vec![SqlType::Int8, SqlType::Int8],
			),
			(
				"INSERT INTO people (name, id) SELECT $1, $2 UNION ALL \
				 SELECT name, id FROM people WHERE id = $3 UNION SELECT $4, $5 \
				 ORDER BY 1 LIMIT $6",
				vec![
					SqlType::Text,
					SqlType::Int8,
					SqlType::Int8,
					SqlType::Text,
					SqlType::Int8,
					SqlType::Int8,
				],
			),
		] {
			let metadata = describe(sql).unwrap();
			assert_eq!(metadata.parameters.param_types, expected, "{sql}");
		}
	}

	#[test]
	fn the_enum_parameters_of_every_query_an_insert_select_reads_are_described() {
		use crate::EnumRef;

		let catalog = MemoryCatalog::new()
			.with_column_type("people", "id", SqlType::Int8)
			.with_column_type("people", "status", SqlType::Text)
			.with_enums(vec![crate::EnumType::declared(
				"mood",
				7,
				&["sad".to_owned(), "ok".to_owned()],
			)])
			.with_enum_column(
				"people",
				"status",
				crate::EnumColumn {
					reference: EnumRef::Named("mood".to_owned()),
					shape: crate::EnumShape::Scalar,
				},
			);
		let statements = surrealdb_pgsql::parse_statements(
			"INSERT INTO people (id) SELECT id FROM people WHERE status = $1 \
			 UNION ALL SELECT id FROM people WHERE id = $3 AND status = $2",
		)
		.unwrap();
		let metadata =
			PgWriteAnalysis::new(&statements[0]).unwrap().describe(&catalog, &[]).unwrap();
		assert_eq!(metadata.parameters.enum_params, [Some(7), Some(7), None]);
	}

	#[test]
	fn the_enum_parameters_of_the_derived_tables_of_an_insert_select_are_described() {
		use crate::EnumRef;

		let catalog = MemoryCatalog::new()
			.with_column_type("people", "id", SqlType::Int8)
			.with_column_type("people", "status", SqlType::Text)
			.with_enums(vec![crate::EnumType::declared(
				"mood",
				7,
				&["sad".to_owned(), "ok".to_owned()],
			)])
			.with_enum_column(
				"people",
				"status",
				crate::EnumColumn {
					reference: EnumRef::Named("mood".to_owned()),
					shape: crate::EnumShape::Scalar,
				},
			);
		for sql in [
			"INSERT INTO people (id) SELECT id FROM (SELECT id FROM people WHERE status = $1) s \
			 ORDER BY id",
			"INSERT INTO people (id) SELECT s.id FROM (SELECT id FROM people) s \
			 JOIN (SELECT id FROM people WHERE status = $1) t ON t.id = s.id",
			"INSERT INTO people (id) SELECT id FROM \
			 (SELECT id FROM (SELECT id FROM people WHERE status = $1) a) b",
			"INSERT INTO people (id) SELECT id FROM people WHERE false UNION ALL \
			 SELECT id FROM (SELECT id FROM people WHERE status = $1) s",
		] {
			let statements = surrealdb_pgsql::parse_statements(sql).unwrap();
			let metadata =
				PgWriteAnalysis::new(&statements[0]).unwrap().describe(&catalog, &[]).unwrap();
			assert_eq!(metadata.parameters.enum_params, [Some(7)], "{sql}");
		}
	}

	#[test]
	fn an_insert_select_names_the_query_that_the_catalog_must_describe() {
		let statements = surrealdb_pgsql::parse_statements(
			"INSERT INTO people (id) SELECT id FROM people ORDER BY id",
		)
		.unwrap();
		assert!(PgWriteAnalysis::new(&statements[0]).unwrap().source().is_some());
		let statements =
			surrealdb_pgsql::parse_statements("INSERT INTO people (id) VALUES ($1)").unwrap();
		assert!(PgWriteAnalysis::new(&statements[0]).unwrap().source().is_none());
	}

	#[test]
	fn multiple_values_and_conflict_assignments_constrain_parameters() {
		let metadata = describe("INSERT INTO people (id, active) VALUES ($1, $2), ($3, $4) ON CONFLICT (id) DO UPDATE SET active = $5 RETURNING active, id").unwrap();
		assert_eq!(
			metadata.parameters.param_types,
			[SqlType::Int8, SqlType::Bool, SqlType::Int8, SqlType::Bool, SqlType::Bool]
		);
		let columns = metadata.result.unwrap().columns;
		assert_eq!(
			columns.iter().map(|c| (c.name.as_str(), c.ty)).collect::<Vec<_>>(),
			[("active", SqlType::Bool), ("id", SqlType::Int8)]
		);
	}

	#[test]
	fn explicit_casts_and_sparse_parameters_keep_their_types() {
		let metadata = describe("UPDATE people SET age = $3::int4 WHERE id = $2 AND $1 IS NULL RETURNING age AS years, $3 AS input").unwrap();
		assert_eq!(
			metadata.parameters.param_types,
			[SqlType::Unknown, SqlType::Int8, SqlType::Int4]
		);
		let columns = metadata.result.unwrap().columns;
		assert_eq!(
			columns.iter().map(|c| (c.name.as_str(), c.ty)).collect::<Vec<_>>(),
			[("years", SqlType::Int8), ("input", SqlType::Int4)]
		);
	}

	#[test]
	fn the_columns_of_a_returning_list_are_read_by_name() {
		let columns = describe("DELETE FROM people RETURNING id, age::int4, name AS who")
			.unwrap()
			.result
			.unwrap()
			.columns;
		assert_eq!(
			columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
			["id", "age", "who"]
		);
		assert!(columns.iter().all(|column| column.key.is_none()));
	}

	#[test]
	fn duplicate_returning_labels_are_rejected_before_execution() {
		assert!(describe("DELETE FROM people RETURNING id, age AS id").is_err());
		assert!(describe("DELETE FROM people RETURNING id AS key, age AS years").is_ok());
	}

	#[test]
	fn wildcard_metadata_remains_dynamic_and_no_returning_has_no_result() {
		assert!(describe("DELETE FROM people RETURNING *").unwrap().result.is_none());
		let metadata = describe("UPDATE people SET active = $1 WHERE id = $2").unwrap();
		assert!(metadata.result.is_none());
		assert_eq!(metadata.parameters.param_types, [SqlType::Bool, SqlType::Int8]);
	}

	fn describe_joined(sql: &str) -> Result<PgWriteMetadata, PlanError> {
		let catalog = MemoryCatalog::new()
			.with_column_type("people", "id", SqlType::Int8)
			.with_column_type("people", "age", SqlType::Int8)
			.with_column_type("people", "name", SqlType::Text)
			.with_column_type("pets", "id", SqlType::Int8)
			.with_column_type("pets", "owner", SqlType::Int8)
			.with_column_type("pets", "name", SqlType::Text);
		let statements = surrealdb_pgsql::parse_statements(sql).unwrap();
		PgWriteAnalysis::new(&statements[0]).unwrap().describe(&catalog, &[])
	}

	#[test]
	fn a_write_over_a_join_is_described_with_a_key_for_each_column() {
		let metadata = describe_joined(
			"UPDATE people AS p SET name = $1, age = pets.id + $2 FROM pets \
			 WHERE pets.owner = p.id AND pets.name = $3 RETURNING p.id, p.name, pets.id, pets.name",
		)
		.unwrap();
		assert_eq!(metadata.parameters.param_types, [SqlType::Text, SqlType::Int8, SqlType::Text]);
		let columns = metadata.result.unwrap().columns;
		assert_eq!(
			columns.iter().map(|c| (c.name.as_str(), c.ty)).collect::<Vec<_>>(),
			[
				("id", SqlType::Int8),
				("name", SqlType::Text),
				("id", SqlType::Int8),
				("name", SqlType::Text)
			]
		);
		let keys: Vec<_> = columns.iter().map(|c| c.key.clone()).collect();
		assert!(keys.iter().all(Option::is_some), "{keys:?}");
		let distinct: HashSet<_> = keys.iter().collect();
		assert_eq!(distinct.len(), keys.len(), "{keys:?}");
	}

	#[test]
	fn a_delete_over_a_join_describes_the_columns_of_every_relation() {
		let columns = describe_joined(
			"DELETE FROM people AS p USING pets WHERE pets.owner = p.id RETURNING p.id, pets.name",
		)
		.unwrap()
		.result
		.unwrap()
		.columns;
		assert_eq!(
			columns.iter().map(|c| (c.name.as_str(), c.ty)).collect::<Vec<_>>(),
			[("id", SqlType::Int8), ("name", SqlType::Text)]
		);
	}

	fn describe_ctes(sql: &str) -> ParameterDescriptor {
		let catalog = MemoryCatalog::new()
			.with_column_type("people", "id", SqlType::Int8)
			.with_column_type("people", "age", SqlType::Int8)
			.with_column_type("people", "active", SqlType::Bool)
			.with_column_type("people", "name", SqlType::Text);
		let statements = surrealdb_pgsql::parse_statements(sql).unwrap();
		let Statement::Select(select) = &statements[0] else {
			panic!("a select was expected");
		};
		describe_write_ctes(select, &catalog, &[])
	}

	#[test]
	fn the_parameters_of_the_writes_of_a_with_clause_are_typed_by_the_columns_they_write() {
		let described = describe_ctes(
			"WITH ins AS (INSERT INTO people (id, name) VALUES ($1, $2) RETURNING id), \
			 upd AS (UPDATE people SET active = $3 WHERE id = $4 RETURNING id), \
			 del AS (DELETE FROM people WHERE age > $5 RETURNING id) \
			 SELECT id FROM ins UNION ALL SELECT id FROM upd UNION ALL SELECT id FROM del",
		);
		assert_eq!(
			described.param_types,
			[SqlType::Int8, SqlType::Text, SqlType::Bool, SqlType::Int8, SqlType::Int8]
		);
	}

	#[test]
	fn a_write_of_a_with_clause_that_has_no_parameter_describes_none() {
		assert!(
			describe_ctes("WITH d AS (DELETE FROM people RETURNING id) SELECT id FROM d")
				.param_types
				.is_empty()
		);
		assert!(describe_ctes("SELECT 1").param_types.is_empty());
	}
}
