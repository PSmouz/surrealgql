//! MySQL AST binder implementation.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use surrealdb_mysql::ast::expr::{ColumnRef, Expr, Quantifier, TruthValue};
use surrealdb_mysql::ast::literal::Literal as MyLiteral;
use surrealdb_mysql::ast::operator::{BinaryOperator, UnaryOperator};
use surrealdb_mysql::ast::stmt::{
	JoinCondition, JoinType, OrderByExpr, QualifiedName, SelectItem, SelectStmt, SetOpKind,
	SetOperation, TableRef,
};

use crate::binder::set_group::{self, Operands, Placement};
use crate::catalog::BinderCatalog;
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::error::PlanError;
use crate::functions::{FunctionRegistry, SqlFunctionKind};
use crate::ir::{
	BoundBinaryOp, BoundColumnRef, BoundCte, BoundDistinct, BoundExpr, BoundJoinCondition,
	BoundJoinType, BoundLiteral, BoundOrder, BoundOrderDirection, BoundSelect, BoundSetOpKind,
	BoundSetOperation, BoundTableSource, BoundTarget, BoundUnaryOp, BoundWindowDef,
	BoundWindowFrame, BoundWindowFrameBound, BoundWindowFrameExclusion, BoundWindowFrameUnits,
	BoundWindowSpec, BoundWithClause,
};
use crate::scope::{CarriedList, JoinMerge, LateralReads, QueryScope};

/// Bind a MySQL `WITH` clause into `scope`. When `hold` is set, each CTE is tagged with the
/// session variable that holds its materialized rows so writes can read it once.
pub(crate) fn bind_with_clause(
	with_clause: &surrealdb_mysql::ast::stmt::WithClause,
	scope: &mut QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	hold: bool,
) -> Result<BoundWithClause, PlanError> {
	let mut bound_ctes = Vec::new();
	for (index, cte) in with_clause.ctes.iter().enumerate() {
		if with_clause.recursive && select_contains_table_reference(&cte.query, &cte.name) {
			return Err(PlanError::UnsupportedStatement(
				"Recursive CTE self-reference is not supported in streaming engine".into(),
			));
		}

		let query = with_columns_named_by_text(&cte.query);
		let mut bound_query = bind_select(&query, catalog, policy, Some(Arc::new(scope.clone())))?;

		let folded_cte_name = policy.fold_identifier(&cte.name).into_owned();
		let folded_cte_columns: Vec<String> =
			cte.columns.iter().map(|c| policy.fold_identifier(c).into_owned()).collect();
		if !folded_cte_columns.is_empty() {
			if folded_cte_columns.len() != bound_query.targets.len() {
				return Err(PlanError::Custom(format!(
					"CTE '{}' specifies {} column aliases, but query returns {} columns",
					cte.name,
					folded_cte_columns.len(),
					bound_query.targets.len()
				)));
			}
			crate::binder::rename_target_aliases(&mut bound_query, &folded_cte_columns, policy);
		} else {
			for (i, t) in bound_query.targets.iter_mut().enumerate() {
				if t.alias.is_none() {
					let name = if let BoundExpr::Column(c) = &t.expr {
						c.column.clone()
					} else {
						format!("col_{}", i + 1)
					};
					t.alias = Some(name);
				}
			}
		}

		let bound_cte = BoundCte {
			name: folded_cte_name,
			columns: folded_cte_columns,
			materialized: None,
			query: Box::new(bound_query),
			variable: hold.then(|| crate::binder::cte_write::cte_variable(index)),
			labels: None,
		};

		scope.register_cte(bound_cte.clone(), policy);
		bound_ctes.push(bound_cte);
	}

	Ok(BoundWithClause {
		recursive: with_clause.recursive,
		ctes: bound_ctes,
	})
}

/// Bind a MySQL `SelectStmt` into a `BoundSelect` using the given catalog and policy.
/// Binds a nested `SELECT` subquery on the heap so recursive expression binding keeps its stack
/// frame small.
#[inline(never)]
fn bind_subquery_boxed(
	subquery: &SelectStmt,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<Box<BoundSelect>, PlanError> {
	Ok(Box::new(bind_select(subquery, catalog, policy, Some(Arc::new(scope.clone())))?))
}

pub fn bind_select(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
) -> Result<BoundSelect, PlanError> {
	bind_select_before(select, catalog, policy, parent_scope, None, None)
}

/// As [`bind_select`], for a query that stands before the set operations in `operands`, where
/// they are bound, instead of in the scope the query is bound in: the first query of a statement
/// binds them where it stands, and the second query of an `INTERSECT` or an `EXCEPT` binds the
/// operations after it where the first query does. With `carry_into`, the query is a derived table
/// and the columns of the enclosing query that queries nested in it read are bound by the query
/// that holds it, in that query's list.
fn bind_select_before(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
	operands: Option<Operands>,
	carry_into: Option<CarriedList>,
) -> Result<BoundSelect, PlanError> {
	let mut scope = if let Some(parent) = parent_scope.clone() {
		QueryScope::with_parent(parent)
	} else {
		QueryScope::new()
	};
	if let Some(carried) = &carry_into {
		scope.carry_into(Arc::clone(carried));
	}

	// 0. Bind WITH clause (CTEs) if present
	let bound_with = select
		.with
		.as_ref()
		.map(|with_clause| bind_with_clause(with_clause, &mut scope, catalog, policy, false))
		.transpose()?;

	// A statement that stands for a group has no relation of its own. Its common table
	// expressions are visible to the group and to the operations after it.
	if let Some(group) = &select.group {
		let parent_scope = QueryScope::operands_scope(parent_scope, bound_with.as_ref(), policy);
		return bind_group(
			select,
			group,
			bound_with,
			catalog,
			policy,
			parent_scope,
			Placement {
				operands,
				carry_into,
			},
		);
	}
	let operands =
		operands.unwrap_or_else(|| Operands::after(parent_scope.clone(), scope.carried_list()));

	// 1. Bind FROM clause
	let from_source = match &select.from {
		None => Some(BoundTableSource::Values),
		Some(table_ref) => Some(bind_table_ref(table_ref, &mut scope, catalog, policy)?),
	};

	// 2. Bind WINDOW clause definitions and register in scope
	let mut bound_windows = Vec::new();
	for win in &select.window {
		let spec = bind_window_spec(&win.spec, &scope, catalog, policy)?;
		scope.register_window(&win.name, spec.clone(), policy);
		bound_windows.push(BoundWindowDef {
			name: win.name.clone(),
			spec,
		});
	}

	// 3. Bind projection target list
	let mut targets = Vec::new();
	for item in &select.projection {
		match item {
			SelectItem::Wildcard(_) => {
				name_columns_of_only_derived_table(&mut scope);
				targets.extend(scope.expand_wildcard(catalog, policy)?);
			}
			SelectItem::QualifiedWildcard(parts, _) => {
				let prefix = parts.join(".");
				name_columns_of_derived_table(&mut scope, &prefix, policy);
				targets.extend(scope.expand_table_wildcard_deferring(&prefix, policy, catalog)?);
			}
			SelectItem::Expr {
				expr,
				alias,
				..
			} => {
				let bound_expr = bind_expr(expr, &scope, catalog, policy)
					.map_err(|err| err.in_mysql_clause(crate::error::MYSQL_FIELD_LIST))?;
				let folded_alias = alias.as_ref().map(|a| policy.fold_identifier(a).into_owned());
				targets.push(BoundTarget {
					expr: bound_expr,
					alias: folded_alias,
					is_wildcard: false,
					table_wildcard: None,
				});
			}
		}
	}

	scope.targets.clone_from(&targets);

	// 4. Bind WHERE clause (window functions forbidden)
	let where_clause = select
		.where_clause
		.as_ref()
		.map(|e| {
			let bound = bind_expr(e, &scope, catalog, policy)
				.map_err(|err| err.in_mysql_clause("where clause"))?;
			if bound.contains_window() {
				return Err(PlanError::WindowNotAllowed("WHERE clause".into()));
			}
			Ok(crate::lower::fulltext::as_condition(bound))
		})
		.transpose()?;

	// 5. Bind GROUP BY (window functions forbidden)
	let mut group_by = Vec::new();
	for g in &select.group_by {
		let bound = if let Expr::Literal(MyLiteral::Integer(pos), _) = g {
			if policy.group_by_ordinal {
				scope.resolve_group_by_ordinal(*pos as usize).map_err(|err| {
					if let PlanError::InvalidGroupByPosition(position) = err {
						PlanError::UnknownColumn {
							column: position.to_string(),
							clause: Some("group statement"),
						}
					} else {
						err
					}
				})?
			} else {
				return Err(PlanError::Custom("GROUP BY ordinal not allowed".into()));
			}
		} else if let Expr::ColumnRef(ColumnRef {
			fields,
			..
		}) = g && fields.len() == 1
			&& policy.group_by_alias
			&& let Some(target_expr) = scope.find_target_by_alias(&fields[0], policy)
		{
			target_expr
		} else {
			bind_expr(g, &scope, catalog, policy)
				.map_err(|err| err.in_mysql_clause("group statement"))?
		};
		if bound.contains_window() {
			return Err(PlanError::WindowNotAllowed("GROUP BY clause".into()));
		}
		group_by.push(bound);
	}

	// 6. Bind HAVING (window functions forbidden)
	let having = select
		.having
		.as_ref()
		.map(|e| {
			let bound = bind_expr(e, &scope, catalog, policy)
				.map_err(|err| err.in_mysql_clause("having clause"))?;
			if bound.contains_window() {
				return Err(PlanError::WindowNotAllowed("HAVING clause".into()));
			}
			Ok(crate::lower::fulltext::as_condition(bound))
		})
		.transpose()?;

	// 7. Bind ORDER BY
	let order_by = bind_order_by(&select.order_by, &scope, catalog, policy)?;

	// 7. Bind LIMIT / OFFSET
	let (limit, offset) = if let Some(l) = &select.limit {
		let lim = bind_expr(&l.count, &scope, catalog, policy)?;
		let off = l.offset.as_ref().map(|o| bind_expr(o, &scope, catalog, policy)).transpose()?;
		(Some(lim), off)
	} else {
		(None, None)
	};

	let distinct = if select.distinct {
		Some(BoundDistinct::All)
	} else {
		None
	};

	let for_update = select.lock.is_some();

	let set_op = bind_set_operation(
		select.set_op.as_ref(),
		catalog,
		policy,
		operands.with_ctes(bound_with.as_ref(), policy),
	)?;

	Ok(BoundSelect {
		with: bound_with,
		from: from_source,
		where_clause,
		targets,
		group_by,
		having,
		windows: bound_windows,
		order_by,
		aggregate_order: Vec::new(),
		limit,
		offset,
		distinct,
		set_op,
		group: None,
		for_update,
		user_tables: catalog.all_tables(),
		user_types: crate::catalog::UserTypes::default(),
		user_schemas: Vec::new(),
		user_roles: Vec::new(),
		user_sequences: Vec::new(),
		other_databases: catalog.other_databases(),
		database: catalog.current_database().map(str::to_owned),
		hnsw_indexes: Vec::new(),
		carried: if carry_into.is_some() {
			Vec::new()
		} else {
			scope.carried_columns()
		},
	})
}

/// Bind the ORDER BY `items` of a query against `scope`, which says what an ordinal and an alias
/// stand for.
fn bind_order_by(
	items: &[OrderByExpr],
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<Vec<BoundOrder>, PlanError> {
	let mut order_by = Vec::new();
	for item in items {
		let expr = if let Expr::Literal(MyLiteral::Integer(pos), _) = &item.expr {
			if policy.order_by_ordinal {
				scope.resolve_order_by_ordinal(*pos as usize).map_err(|err| {
					if let PlanError::InvalidOrderByPosition(position) = err {
						PlanError::UnknownColumn {
							column: position.to_string(),
							clause: Some("order clause"),
						}
					} else {
						err
					}
				})?
			} else {
				return Err(PlanError::Custom("ORDER BY ordinal not allowed".into()));
			}
		} else if let Expr::ColumnRef(ColumnRef {
			fields,
			..
		}) = &item.expr
			&& fields.len() == 1
			&& let Some(target_expr) = scope.find_target_by_alias(&fields[0], policy)
		{
			target_expr
		} else {
			bind_expr(&item.expr, scope, catalog, policy)
				.map_err(|err| err.in_mysql_clause("order clause"))?
		};

		let direction = if item.asc {
			BoundOrderDirection::Asc
		} else {
			BoundOrderDirection::Desc
		};

		// MySQL default: ASC is NULLS FIRST, DESC is NULLS LAST
		let nulls_first = match direction {
			BoundOrderDirection::Asc => true,
			BoundOrderDirection::Desc => false,
		};

		order_by.push(BoundOrder {
			expr,
			direction,
			nulls_first,
		});
	}
	Ok(order_by)
}

/// Bind the set operation that follows a query, with the operations that follow its right operand.
/// The operands are bound in the scope the query before them reads the queries around it in, so
/// each reads the same outer columns and common table expressions as that query does, and nothing
/// of the query itself. The second query of an `INTERSECT` or an `EXCEPT` reads them one level
/// further out: see [`Operands::scope_of`].
fn bind_set_operation(
	set_op: Option<&SetOperation>,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	operands: Operands,
) -> Result<Option<BoundSetOperation>, PlanError> {
	let Some(so) = set_op else {
		return Ok(None);
	};
	let op = match so.op {
		SetOpKind::Union => BoundSetOpKind::Union,
		SetOpKind::Intersect => BoundSetOpKind::Intersect,
		SetOpKind::Except => BoundSetOpKind::Except,
	};
	let bound_right = bind_select_before(
		&so.right,
		catalog,
		policy,
		operands.scope_of(op),
		Some(operands),
		None,
	)?;
	Ok(Some(BoundSetOperation {
		op,
		all: so.all,
		right: Box::new(bound_right),
	}))
}

/// Bind a statement that stands for `group`, a parenthesised query that a set operation keeps
/// whole.
///
/// The statement answers the columns of `group`. The clauses after its set operations read
/// those columns, by name or by position. `with` holds the common table expressions of the
/// statement, which `parent_scope` makes visible to `group` and to every operand of the set
/// operations that follow it.
fn bind_group(
	select: &SelectStmt,
	group: &SelectStmt,
	with: Option<BoundWithClause>,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
	placement: Placement,
) -> Result<BoundSelect, PlanError> {
	let Placement {
		operands,
		carry_into,
	} = placement;
	// The group reads the columns of the enclosing query in the list of the query that binds them
	// when it is entered: the one that holds this query as a derived table, or else the one that
	// holds the set operations this query is an operand of, or else this query.
	let own = CarriedList::default();
	let group_list = carry_into
		.as_ref()
		.or_else(|| operands.as_ref().map(|operands| &operands.carried))
		.map_or_else(|| Arc::clone(&own), Arc::clone);
	let bound_group =
		bind_select_before(group, catalog, policy, parent_scope.clone(), None, Some(group_list))?;
	let mut scope = set_group::scope(&bound_group, parent_scope.clone(), policy);
	scope.carry_into(carry_into.as_ref().map_or(own, Arc::clone));
	let operands = match operands {
		Some(operands) => operands.with_ctes(with.as_ref(), policy),
		None => Operands::after(parent_scope, scope.carried_list()),
	};
	let order_by = bind_order_by(&select.order_by, &scope, catalog, policy)?;
	let (limit, offset) = if let Some(l) = &select.limit {
		let lim = bind_expr(&l.count, &scope, catalog, policy)?;
		let off = l.offset.as_ref().map(|o| bind_expr(o, &scope, catalog, policy)).transpose()?;
		(Some(lim), off)
	} else {
		(None, None)
	};
	let set_op = bind_set_operation(select.set_op.as_ref(), catalog, policy, operands)?;
	Ok(set_group::select(
		bound_group,
		with,
		order_by,
		limit,
		offset,
		set_op,
		if carry_into.is_some() {
			Vec::new()
		} else {
			scope.carried_columns()
		},
	))
}

fn bind_table_ref(
	table: &TableRef,
	scope: &mut QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundTableSource, PlanError> {
	match table {
		TableRef::Table {
			name,
			alias,
			index_hints,
			..
		} => {
			let raw_name = name.parts.last().map(|s| s.as_str()).unwrap_or_default();
			if name.parts.len() == 1
				&& let Some(cte) = scope.get_cte(raw_name, policy).cloned()
			{
				let exposed_name = alias
					.as_ref()
					.map(|a| policy.fold_identifier(a).into_owned())
					.unwrap_or_else(|| cte.name.clone());

				let columns =
					if cte.query.targets.iter().any(crate::ir::BoundTarget::is_unlisted_wildcard) {
						None
					} else if !cte.columns.is_empty() {
						Some(cte.columns.clone())
					} else {
						Some(
							cte.query
								.targets
								.iter()
								.enumerate()
								.map(|(i, t)| {
									t.alias.clone().unwrap_or_else(|| {
										if let BoundExpr::Column(c) = &t.expr {
											c.column.clone()
										} else {
											format!("col_{}", i + 1)
										}
									})
								})
								.collect(),
						)
					};

				if cte.columns.is_empty()
					&& let Some(repeated) = repeated_column_name(&cte.query)
				{
					return Err(PlanError::DuplicateColumn(repeated));
				}
				let relation_index =
					scope.register_subquery_with_columns(&exposed_name, columns, policy);
				scope.relations[relation_index].source_query = Some(Arc::from(cte.query.clone()));

				return Ok(BoundTableSource::Subquery {
					query: cte.query,
					relation_index,
					alias: exposed_name,
					rows_from: None,
				});
			}

			let (schema, table_name) = resolve_table_qualified_name(name, policy, Some(catalog))?;
			let alias_name = alias.as_ref().map(|a| policy.fold_identifier(a).into_owned());

			if let Some(sv) = catalog.sql_view(schema.as_deref(), &table_name)
				&& sv.virtual_view
			{
				thread_local! {
					static MY_VIEW_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
				}
				const MAX_VIEW_DEPTH: usize = 16;
				let depth = MY_VIEW_DEPTH.with(|d| d.get());
				if depth >= MAX_VIEW_DEPTH {
					return Err(PlanError::Custom(format!(
						"View '{table_name}' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them"
					)));
				}
				let exposed_name = alias_name.unwrap_or_else(|| table_name.clone());
				let parsed = surrealdb_mysql::parse_statement(&sv.sql).map_err(|e| {
					PlanError::Custom(format!("failed to parse view '{table_name}': {e}"))
				})?;
				let surrealdb_mysql::ast::stmt::Statement::Select(view_sel) = parsed else {
					return Err(PlanError::Custom(format!(
						"stored view '{table_name}' does not hold a SELECT query"
					)));
				};
				MY_VIEW_DEPTH.with(|d| d.set(depth + 1));
				let bound_res = bind_select(&view_sel, catalog, policy, None);
				MY_VIEW_DEPTH.with(|d| d.set(depth));
				let mut view_query = bound_res?;
				if !sv.columns.is_empty() {
					for (target, col_name) in view_query.targets.iter_mut().zip(&sv.columns) {
						target.alias = Some(col_name.clone());
					}
				}
				let columns = if view_query
					.targets
					.iter()
					.any(crate::ir::BoundTarget::is_unlisted_wildcard)
				{
					None
				} else if !sv.columns.is_empty() {
					Some(sv.columns)
				} else {
					Some(
						view_query
							.targets
							.iter()
							.enumerate()
							.map(|(i, t)| {
								t.alias.clone().unwrap_or_else(|| {
									if let BoundExpr::Column(c) = &t.expr {
										c.column.clone()
									} else {
										format!("col_{}", i + 1)
									}
								})
							})
							.collect(),
					)
				};
				let relation_index =
					scope.register_subquery_with_columns(&exposed_name, columns, policy);
				scope.relations[relation_index].source_query = Some(Arc::from(view_query.clone()));
				return Ok(BoundTableSource::Subquery {
					query: Box::new(view_query),
					relation_index,
					alias: exposed_name,
					rows_from: None,
				});
			}

			if !index_hints.is_empty() {
				use surrealdb_mysql::ast::stmt::IndexHintType;
				let has_use = index_hints.iter().any(|h| h.hint_type == IndexHintType::Use);
				let has_force = index_hints.iter().any(|h| h.hint_type == IndexHintType::Force);
				if has_use && has_force {
					return Err(PlanError::incompatible_index_hints());
				}
				if !catalog.defers_schema_checks()
					&& let Some(tbl) = catalog.get_table(schema.as_deref(), &table_name)
				{
					let has_primary = tbl.indexes.iter().any(|idx| {
						crate::catalog::relations::role(&tbl, idx)
							== crate::catalog::relations::Role::PrimaryKey
					}) || tbl.record_id_column.as_deref() != Some("");
					for hint in index_hints {
						for idx_name in &hint.indexes {
							if idx_name.eq_ignore_ascii_case("PRIMARY") {
								if !has_primary {
									return Err(PlanError::key_does_not_exist(
										idx_name,
										&table_name,
									));
								}
								continue;
							}
							if !tbl
								.indexes
								.iter()
								.any(|idx| idx.name.eq_ignore_ascii_case(idx_name))
							{
								return Err(PlanError::key_does_not_exist(idx_name, &table_name));
							}
						}
					}
				}
			}

			let relation_index = scope.register_relation(
				schema.clone(),
				&table_name,
				alias_name.clone(),
				catalog,
				policy,
			);

			let exposed_name = alias_name.unwrap_or_else(|| table_name.clone());
			let record_id_column = catalog.record_id_column(schema.as_deref(), &table_name);
			let rows_from =
				schema.as_deref().and_then(|db| catalog.foreign_rows_param(db, &table_name));

			Ok(BoundTableSource::Table {
				schema,
				name: table_name.clone(),
				relation_index,
				alias: exposed_name,
				rows_from,
				record_id_column,
			})
		}
		TableRef::Subquery {
			subquery,
			alias,
			lateral,
			..
		} => {
			let folded_alias = policy.fold_identifier(alias).into_owned();
			let subquery = with_columns_named_by_text(subquery);
			if *lateral {
				return bind_lateral_query(&subquery, &folded_alias, scope, catalog, policy);
			}
			let bound_sub = bind_select_before(
				&subquery,
				catalog,
				policy,
				scope.parent.clone(),
				None,
				Some(scope.carried_list()),
			)?;
			if let Some(repeated) = repeated_column_name(&bound_sub) {
				return Err(PlanError::DuplicateColumn(repeated));
			}
			let relation_index = scope.register_subquery(&folded_alias, policy);
			scope.relations[relation_index].source_query = Some(Arc::new(bound_sub.clone()));

			Ok(BoundTableSource::Subquery {
				query: Box::new(bound_sub),
				relation_index,
				alias: folded_alias,
				rows_from: None,
			})
		}
		TableRef::Join {
			left,
			join_type,
			right,
			condition,
			..
		} => {
			if let Some(JoinCondition::Using(cols)) = condition {
				scope.note_using_columns(cols, policy);
			}
			let merge = match condition {
				Some(JoinCondition::Using(cols)) => JoinMerge::Using(cols),
				Some(JoinCondition::Natural) => JoinMerge::Natural,
				_ => JoinMerge::None,
			};
			if *join_type == JoinType::Right {
				let first_start = scope.relations.len();
				let bound_left = bind_table_ref(right, scope, catalog, policy)?;
				let middle = scope.relations.len();
				let bound_right = bind_table_ref(left, scope, catalog, policy)?;
				let end = scope.relations.len();
				let merged = scope.note_join(
					first_start..middle,
					middle..end,
					true,
					merge,
					catalog,
					policy,
				)?;
				let bound_condition = match condition {
					Some(JoinCondition::On(expr)) => Some(BoundJoinCondition::On(
						bind_expr(expr, scope, catalog, policy)
							.map_err(|err| err.in_mysql_clause("on clause"))?,
					)),
					Some(JoinCondition::Using(cols)) => Some(BoundJoinCondition::Using(
						cols.iter().map(|c| policy.fold_identifier(c).into_owned()).collect(),
					)),
					Some(JoinCondition::Natural) => {
						(!merged.is_empty()).then_some(BoundJoinCondition::Using(merged))
					}
					None => None,
				};
				return Ok(BoundTableSource::Join {
					left: Box::new(bound_left),
					join_type: BoundJoinType::Left,
					right: Box::new(bound_right),
					condition: bound_condition,
				});
			}

			let first_start = scope.relations.len();
			let bound_left = bind_table_ref(left, scope, catalog, policy)?;
			let middle = scope.relations.len();
			let bound_right = bind_table_ref(right, scope, catalog, policy)?;
			let end = scope.relations.len();
			let merged =
				scope.note_join(first_start..middle, middle..end, false, merge, catalog, policy)?;

			let bound_join_type = match join_type {
				JoinType::Inner => BoundJoinType::Inner,
				JoinType::Left => BoundJoinType::Left,
				JoinType::Right => BoundJoinType::Right,
				JoinType::Cross | JoinType::Straight => BoundJoinType::Cross,
			};

			let bound_condition = match condition {
				Some(JoinCondition::On(expr)) => Some(BoundJoinCondition::On(
					bind_expr(expr, scope, catalog, policy)
						.map_err(|err| err.in_mysql_clause("on clause"))?,
				)),
				Some(JoinCondition::Using(cols)) => Some(BoundJoinCondition::Using(
					cols.iter().map(|c| policy.fold_identifier(c).into_owned()).collect(),
				)),
				Some(JoinCondition::Natural) => {
					(!merged.is_empty()).then_some(BoundJoinCondition::Using(merged))
				}
				None => None,
			};

			Ok(BoundTableSource::Join {
				left: Box::new(bound_left),
				join_type: bound_join_type,
				right: Box::new(bound_right),
				condition: bound_condition,
			})
		}
	}
}

/// Bind `LATERAL (SELECT ...) AS alias`: a derived table bound as a query nested in the one that
/// holds the join, so that it reads the relations to its left as the columns of its enclosing
/// query.
///
/// The subquery may read the first relation to its left only, by a name that no other relation may
/// hold. A column of a later relation, a column named without its relation that a later one may
/// hold, and a column of a query that encloses the one that holds the join are not read from where
/// they are, so the subquery is refused.
fn bind_lateral_query(
	query: &SelectStmt,
	alias: &str,
	scope: &mut QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundTableSource, PlanError> {
	let reads = Arc::new(LateralReads::default());
	let mut left = scope.clone();
	left.watch_lateral_reads(Arc::clone(&reads));
	let bound = bind_select_before(query, catalog, policy, Some(Arc::new(left)), None, None)?;
	if reads.later_relation.load(Ordering::Relaxed) {
		return Err(PlanError::UnsupportedStatement(
			"a LATERAL subquery that reads a column of a relation to its left other than the \
			 first"
				.into(),
		));
	}
	if reads.of_an_enclosing_query.load(Ordering::Relaxed) {
		return Err(PlanError::UnsupportedStatement(
			"a LATERAL subquery that reads a column of a relation of an enclosing query".into(),
		));
	}
	if reads.unqualified_in_several.load(Ordering::Relaxed) {
		return Err(PlanError::UnsupportedStatement(
			"a LATERAL subquery that reads, without naming its relation, a column that more than \
			 one relation to its left may hold"
				.into(),
		));
	}
	if let Some(repeated) = repeated_column_name(&bound) {
		return Err(PlanError::DuplicateColumn(repeated));
	}
	let relation_index = scope.register_subquery(alias, policy);
	scope.relations[relation_index].source_query = Some(Arc::new(bound.clone()));
	Ok(BoundTableSource::LateralQuery {
		query: Box::new(bound),
		relation_index,
		alias: alias.to_owned(),
	})
}

/// `select`, a derived table or a common table expression, with each of its columns that MySQL
/// names by the text of the item given that text as its alias: the columns a client reads by name
/// (``s.`a + 1` ``, or the header of a `*` over the table) are then the ones the query answers.
fn with_columns_named_by_text(select: &SelectStmt) -> std::borrow::Cow<'_, SelectStmt> {
	let named_by_text = |item: &SelectItem| {
		matches!(
			item,
			SelectItem::Expr { expr, alias: None, text: Some(text), .. }
				if !matches!(expr, Expr::ColumnRef(_) | Expr::Literal(MyLiteral::String(_), _))
					&& text.chars().count() <= MAX_COLUMN_NAME_CHARS
		)
	};
	if !select.projection.iter().any(named_by_text) {
		return std::borrow::Cow::Borrowed(select);
	}
	let mut named = select.clone();
	for item in &mut named.projection {
		if named_by_text(item)
			&& let SelectItem::Expr {
				alias,
				text,
				..
			} = item
		{
			*alias = text.take();
		}
	}
	std::borrow::Cow::Owned(named)
}

/// The longest name MySQL gives a column, in characters.
const MAX_COLUMN_NAME_CHARS: usize = 255;

/// Gives the derived table that is the only table of a query the columns its query answers, so
/// that a bare `*` lists them in the order the derived query selects them, as MySQL does. Listed
/// by the rows alone, the columns of a derived table come in the order of their names. A table
/// whose columns are not all known (see [`derived_column_names`]) is left as it is.
fn name_columns_of_only_derived_table(scope: &mut QueryScope) {
	let [relation] = scope.relations.as_mut_slice() else {
		return;
	};
	if relation.known_columns.is_none() {
		relation.known_columns = relation.source_query.as_deref().and_then(derived_column_names);
	}
}

/// Gives the derived table `name` the columns its query answers, so that the `*` of that table
/// can be listed in a query of several tables, whose rows keep the fields of the tables after the
/// first under internal names. A query of one table, a table that lists its columns already and
/// a table whose columns are not all known (see [`derived_column_names`]) are left as they are.
fn name_columns_of_derived_table(scope: &mut QueryScope, name: &str, policy: &DialectPolicy) {
	if scope.relations.len() < 2 {
		return;
	}
	let Some(&index) = scope.name_to_relation.get(policy.fold_identifier(name).as_ref()) else {
		return;
	};
	let relation = &mut scope.relations[index];
	if relation.known_columns.is_some() {
		return;
	}
	relation.known_columns = relation.source_query.as_deref().and_then(derived_column_names);
}

/// The first name that two columns of the derived table `query` share, compared without regard
/// to letter case: MySQL refuses a derived table whose columns are not named apart. The columns
/// whose names are not known before the query runs (a wildcard, an unnamed expression) take no
/// part.
fn repeated_column_name(query: &BoundSelect) -> Option<String> {
	let mut names: Vec<&str> = Vec::with_capacity(query.targets.len());
	for target in &query.targets {
		let name = match (&target.alias, &target.expr) {
			(Some(alias), _) => alias.as_str(),
			(None, BoundExpr::Column(column)) if column.column != "*" => column.column.as_str(),
			_ => continue,
		};
		if names.iter().any(|known| known.eq_ignore_ascii_case(name)) {
			return Some(name.to_string());
		}
		names.push(name);
	}
	None
}

/// The names of the columns the derived table `query` answers, when every one is known before
/// the query runs: each selected item has an alias or reads a column, and no two share a name.
/// A wildcard that lists no columns, an unaliased expression or a repeated name leaves the
/// columns of the table unknown, so a `*` of the table in a query of several tables is refused
/// rather than answered with other columns than the table has.
fn derived_column_names(query: &BoundSelect) -> Option<Vec<String>> {
	let mut names: Vec<String> = Vec::with_capacity(query.targets.len());
	for target in &query.targets {
		let name = match (&target.alias, &target.expr) {
			(Some(alias), _) => alias.clone(),
			(None, BoundExpr::Column(column)) if column.column != "*" => column.column.clone(),
			_ => return None,
		};
		if names.iter().any(|known| known.eq_ignore_ascii_case(&name)) {
			return None;
		}
		names.push(name);
	}
	Some(names)
}

/// Whether `schema.table` names a relation of the connection's own catalogs, which is no table of
/// another database: any relation of `information_schema` and `performance_schema`, and the
/// system catalog tables of the other system schemas.
pub fn is_connection_catalog(schema: &str, table: &str) -> bool {
	let (schema, table) = (schema.to_ascii_lowercase(), table.to_ascii_lowercase());
	schema == "information_schema"
		|| schema == "performance_schema"
		|| crate::catalog::system::is_system_catalog_table(Some(&schema), &table)
}

pub fn resolve_table_qualified_name(
	name: &QualifiedName,
	policy: &DialectPolicy,
	catalog: Option<&dyn BinderCatalog>,
) -> Result<(Option<String>, String), PlanError> {
	let folded_parts: Vec<String> =
		name.parts.iter().map(|p| policy.fold_identifier(p).into_owned()).collect();
	// The catalogs are those of the connection's database, so a statement that runs in another
	// one reads none of them.
	let in_other_database = catalog.is_some_and(|catalog| catalog.requires_database_qualifier());
	if !in_other_database
		&& let [schema, relation] = folded_parts.as_slice()
		&& schema == "information_schema"
		&& crate::catalog::mysql_info::is_relation(relation)
	{
		return Ok((Some(crate::catalog::mysql_info::SCHEMA.to_string()), relation.clone()));
	}
	if !in_other_database
		&& let [schema, relation] = folded_parts.as_slice()
		&& schema == "performance_schema"
		&& crate::catalog::mysql_info::is_perf_relation(relation)
	{
		return Ok((Some(crate::catalog::mysql_info::PERF_SCHEMA.to_string()), relation.clone()));
	}
	if !in_other_database
		&& folded_parts.len() == 2
		&& crate::catalog::system::is_system_catalog_table(Some(&folded_parts[0]), &folded_parts[1])
	{
		return Ok((Some(folded_parts[0].clone()), folded_parts[1].clone()));
	}
	// A table keeps the spelling it is written with: the names of tables are case-sensitive (as
	// `lower_case_table_names = 0` makes them), and the table that `CREATE TABLE` and every write
	// name is the one written. The database qualifier is matched without regard to case.
	let (mut schema, _) = crate::namespace::resolve_mysql_table_name(&folded_parts, catalog)?;
	let table = name.parts.last().cloned().unwrap_or_default();
	// When a cross-database write executes in another database, an unqualified table in its read
	// query still belongs to the connection's active database.
	if schema.is_none()
		&& let Some(cat) = catalog
		&& let Some(conn_db) = cat.connection_database()
		&& let Some(exec_db) = cat.current_database()
		&& !conn_db.eq_ignore_ascii_case(exec_db)
		&& cat.allows_foreign_database(conn_db)
	{
		schema = Some(conn_db.to_ascii_lowercase());
	}
	Ok((schema, table))
}

pub fn bind_expr(
	expr: &Expr,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	match expr {
		Expr::Literal(lit, _) => match lit {
			MyLiteral::Integer(i) => Ok(BoundExpr::Literal(BoundLiteral::Integer(*i))),
			MyLiteral::Unsigned(u) => Ok(BoundExpr::Literal(BoundLiteral::Unsigned(*u))),
			MyLiteral::Float(f) => Ok(BoundExpr::Literal(BoundLiteral::Float(*f))),
			MyLiteral::Decimal(text) => Ok(BoundExpr::Literal(BoundLiteral::Numeric(text.clone()))),
			MyLiteral::String(s) => Ok(BoundExpr::Literal(BoundLiteral::String(s.clone()))),
			MyLiteral::IntroducedString {
				value,
				..
			} => Ok(BoundExpr::Literal(BoundLiteral::String(value.clone()))),
			MyLiteral::HexString(bytes) => Ok(BoundExpr::Literal(BoundLiteral::String(
				String::from_utf8_lossy(bytes).into_owned(),
			))),
			MyLiteral::IntroducedHexString {
				value,
				..
			} => Ok(BoundExpr::Literal(BoundLiteral::String(
				String::from_utf8_lossy(value).into_owned(),
			))),
			MyLiteral::Boolean(b) => Ok(BoundExpr::Literal(BoundLiteral::Boolean(*b))),
			MyLiteral::Null => Ok(BoundExpr::Literal(BoundLiteral::Null)),
			_ => Ok(BoundExpr::Literal(BoundLiteral::Null)),
		},
		Expr::ColumnRef(ColumnRef {
			fields,
			..
		}) => {
			// MySQL reports a column it does not find as the reference was written. A qualifier
			// that names no table of the query is left as it is: a write tells by it a subquery
			// that reads the row the write is at.
			let bound_col = scope.resolve_column(fields, policy, catalog).map_err(|err| {
				if let PlanError::UndefinedColumn(_) = err {
					PlanError::UnknownColumn {
						column: fields.join("."),
						clause: None,
					}
				} else {
					err
				}
			})?;
			Ok(BoundExpr::Column(bound_col))
		}
		Expr::Param(idx, _) => {
			let name = surrealdb_types::positional_param_name(*idx);
			Ok(BoundExpr::Param {
				index: *idx,
				name,
			})
		}
		Expr::UnaryOp {
			op,
			expr,
			..
		} => {
			let inner = bind_expr(expr, scope, catalog, policy)?;
			let bound_op = match op {
				UnaryOperator::Not => BoundUnaryOp::Not,
				UnaryOperator::Plus => BoundUnaryOp::Positive,
				UnaryOperator::Minus => BoundUnaryOp::Negate,
				// `BINARY expr` is `CAST(expr AS BINARY)`: the text compares and sorts by its
				// bytes, which is how every text value is compared here.
				UnaryOperator::Binary => {
					return Ok(BoundExpr::Cast {
						expr: Box::new(inner),
						target_type: "binary".to_owned(),
					});
				}
				UnaryOperator::BitNot => {
					return Err(PlanError::UnsupportedExpression(format!("Unary op {op:?}")));
				}
			};
			Ok(BoundExpr::Unary {
				op: bound_op,
				expr: Box::new(inner),
			})
		}
		Expr::BinaryOp {
			left,
			op,
			right,
			..
		} => {
			if let Some((date, amount, unit, subtract)) = interval_arithmetic(left, *op, right) {
				return bind_date_arithmetic(date, amount, unit, subtract, scope, catalog, policy);
			}
			let l = bind_expr(left, scope, catalog, policy)?;
			let r = bind_expr(right, scope, catalog, policy)?;
			let bound_op = match op {
				BinaryOperator::Add => BoundBinaryOp::Add,
				BinaryOperator::Sub => BoundBinaryOp::Subtract,
				BinaryOperator::Mul => BoundBinaryOp::Multiply,
				BinaryOperator::Div => BoundBinaryOp::Divide,
				BinaryOperator::Mod => BoundBinaryOp::Remainder,
				BinaryOperator::Equal => BoundBinaryOp::Equal,
				BinaryOperator::NotEqual => BoundBinaryOp::NotEqual,
				BinaryOperator::Less => BoundBinaryOp::LessThan,
				BinaryOperator::LessEqual => BoundBinaryOp::LessThanEqual,
				BinaryOperator::Greater => BoundBinaryOp::GreaterThan,
				BinaryOperator::GreaterEqual => BoundBinaryOp::GreaterThanEqual,
				BinaryOperator::And => BoundBinaryOp::And,
				BinaryOperator::Or => BoundBinaryOp::Or,
				BinaryOperator::Concat => BoundBinaryOp::Concat,
				BinaryOperator::NullSafeEqual => BoundBinaryOp::NullSafeEqual,
				BinaryOperator::IntDiv => BoundBinaryOp::IntDiv,
				BinaryOperator::Like => BoundBinaryOp::Like,
				BinaryOperator::Regexp | BinaryOperator::Rlike => BoundBinaryOp::RegexpCi,
				BinaryOperator::BitAnd
				| BinaryOperator::BitOr
				| BinaryOperator::BitXor
				| BinaryOperator::ShiftLeft
				| BinaryOperator::ShiftRight
				| BinaryOperator::Xor
				| BinaryOperator::Assign => {
					return Err(PlanError::UnsupportedExpression(format!("Binary op {op:?}")));
				}
			};
			Ok(BoundExpr::Binary {
				left: Box::new(l),
				op: bound_op,
				right: Box::new(r),
			})
		}
		Expr::FunctionCall {
			name,
			args,
			distinct,
			over,
			..
		} => {
			let fn_name = name.to_lowercase();
			// The database a function reports is the connection's active database. When a
			// cross-database write executes in another database, `connection_database()` supplies
			// the connection's database directly; single-database routing without it still refuses.
			if matches!(fn_name.as_str(), "database" | "schema" | "current_database") {
				if let Some(conn_db) = catalog.connection_database()
					&& args.is_empty()
				{
					return Ok(BoundExpr::Literal(BoundLiteral::String(conn_db.to_owned())));
				}
				if catalog.requires_database_qualifier() {
					return Err(PlanError::UnsupportedExpression(format!(
						"{fn_name}() in a statement of a database other than the connection's"
					)));
				}
			}
			if let (
				"date_add" | "date_sub" | "adddate" | "subdate",
				[
					date,
					Expr::Interval {
						expr: amount,
						unit,
						..
					},
				],
			) = (fn_name.as_str(), args.as_slice())
			{
				let subtract = matches!(fn_name.as_str(), "date_sub" | "subdate");
				return bind_date_arithmetic(date, amount, unit, subtract, scope, catalog, policy);
			}
			let func_def = FunctionRegistry::lookup(&fn_name, SqlDialect::MySql)
				.ok_or_else(|| FunctionRegistry::unregistered(&fn_name, SqlDialect::MySql))?;

			// Validate arity
			if args.len() < func_def.min_args {
				return Err(PlanError::FunctionArgumentCountMismatch {
					name: fn_name.clone(),
					expected: format!("at least {}", func_def.min_args),
					got: args.len(),
				});
			}
			if let Some(max_args) = func_def.max_args
				&& args.len() > max_args
				&& !(fn_name == "count" && *distinct)
			{
				return Err(PlanError::FunctionArgumentCountMismatch {
					name: fn_name.clone(),
					expected: format!("at most {}", max_args),
					got: args.len(),
				});
			}

			if over.is_none() && func_def.kind == SqlFunctionKind::Window {
				return Err(PlanError::WindowFunctionWithoutOver(fn_name.clone()));
			}
			if over.is_some() && func_def.kind == SqlFunctionKind::Scalar {
				return Err(PlanError::WindowNotAllowed(format!("scalar function '{fn_name}'")));
			}

			let bound_args = if fn_name == "count"
				&& args.len() == 1
				&& matches!(&args[0], Expr::ColumnRef(col) if col.fields.len() == 1 && col.fields[0] == "*")
			{
				vec![BoundExpr::Column(BoundColumnRef {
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
				})]
			} else {
				args.iter()
					.map(|a| bind_expr(a, scope, catalog, policy))
					.collect::<Result<Vec<_>, _>>()?
			};

			if let Some(spec) = over {
				if bound_args.iter().any(|a| a.contains_window()) {
					return Err(PlanError::WindowNotAllowed("window function arguments".into()));
				}
				let bound_spec = bind_window_spec(spec, scope, catalog, policy)?;
				Ok(BoundExpr::WindowFunction {
					name: fn_name,
					args: bound_args,
					distinct: *distinct,
					spec: bound_spec,
				})
			} else {
				if crate::functions::FunctionRegistry::is_bound_aggregate(&fn_name)
					&& bound_args.iter().any(|a| a.contains_window())
				{
					return Err(PlanError::WindowNotAllowed("aggregate function calls".into()));
				}
				Ok(BoundExpr::FunctionCall {
					name: fn_name,
					args: bound_args,
					distinct: *distinct,
				})
			}
		}
		Expr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			let bound_operand = operand
				.as_ref()
				.map(|op| bind_expr(op, scope, catalog, policy))
				.transpose()?
				.map(Box::new);
			let mut bound_branches = Vec::new();
			for when in branches {
				let cond = bind_expr(&when.when, scope, catalog, policy)?;
				let val = bind_expr(&when.then, scope, catalog, policy)?;
				bound_branches.push((cond, val));
			}
			let bound_else = else_expr
				.as_ref()
				.map(|el| bind_expr(el, scope, catalog, policy))
				.transpose()?
				.map(Box::new);
			Ok(BoundExpr::Case {
				operand: bound_operand,
				branches: bound_branches,
				else_expr: bound_else,
			})
		}
		Expr::Between {
			expr,
			low,
			high,
			negated,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			let l = bind_expr(low, scope, catalog, policy)?;
			let h = bind_expr(high, scope, catalog, policy)?;
			Ok(BoundExpr::Between {
				expr: Box::new(val),
				low: Box::new(l),
				high: Box::new(h),
				negated: *negated,
			})
		}
		Expr::InList {
			expr,
			list,
			negated,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			let items = list
				.iter()
				.map(|item| bind_expr(item, scope, catalog, policy))
				.collect::<Result<Vec<_>, _>>()?;
			Ok(BoundExpr::InList {
				expr: Box::new(val),
				list: items,
				negated: *negated,
			})
		}
		Expr::IsNull {
			expr,
			negated,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			Ok(BoundExpr::IsNull {
				expr: Box::new(val),
				negated: *negated,
			})
		}
		Expr::Cast {
			expr,
			target_type,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			Ok(BoundExpr::Cast {
				expr: Box::new(val),
				target_type: target_type.clone(),
			})
		}
		Expr::Subquery {
			subquery,
			..
		} => {
			let bound_subquery = bind_subquery_boxed(subquery, scope, catalog, policy)?;
			// A wildcard stands for columns that are not known until the rows are read.
			let columns_known =
				!bound_subquery.targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some());
			if columns_known && bound_subquery.targets.len() != 1 {
				return Err(PlanError::Custom("Operand should contain 1 column(s)".into()));
			}
			Ok(BoundExpr::ScalarSubquery(bound_subquery))
		}
		Expr::Exists {
			subquery,
			..
		} => {
			let bound_subquery = bind_subquery_boxed(subquery, scope, catalog, policy)?;
			Ok(BoundExpr::Exists(bound_subquery))
		}
		Expr::InSubquery {
			expr,
			subquery,
			negated,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			let bound_subquery = bind_subquery_boxed(subquery, scope, catalog, policy)?;
			Ok(BoundExpr::InSubquery {
				expr: Box::new(val),
				subquery: bound_subquery,
				negated: *negated,
			})
		}
		Expr::UserVar(name, _) => Ok(BoundExpr::UserVar(name.clone())),
		Expr::SystemVar {
			name,
			is_global,
			..
		} => {
			// Only a name MySQL does not have is refused here: the bound expression keeps no
			// record of the scope the variable was written with.
			if let Err(crate::system_vars::SystemVariableError::Unknown(shown)) =
				crate::system_vars::check_mysql_system_variable(name, false)
			{
				return Err(PlanError::UndefinedObject(shown));
			}
			// The session's own `foreign_key_checks` is the one variable of the table that a
			// session changes: the catalog carries the connection's setting.
			if !*is_global && name.eq_ignore_ascii_case("foreign_key_checks") {
				return Ok(BoundExpr::Literal(BoundLiteral::Integer(i64::from(
					catalog.foreign_key_checks(),
				))));
			}
			Ok(BoundExpr::SystemVar {
				name: name.clone(),
				is_global: *is_global,
			})
		}
		Expr::Quantified {
			expr,
			op,
			quantifier,
			subquery,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			let bound_subquery = bind_subquery_boxed(subquery, scope, catalog, policy)?;

			match (op, quantifier) {
				(BinaryOperator::Equal, Quantifier::Any | Quantifier::Some) => {
					Ok(BoundExpr::InSubquery {
						expr: Box::new(val),
						subquery: bound_subquery,
						negated: false,
					})
				}
				(BinaryOperator::NotEqual, Quantifier::All) => Ok(BoundExpr::InSubquery {
					expr: Box::new(val),
					subquery: bound_subquery,
					negated: true,
				}),
				_ => {
					let bound_op = match op {
						BinaryOperator::Less => BoundBinaryOp::LessThan,
						BinaryOperator::LessEqual => BoundBinaryOp::LessThanEqual,
						BinaryOperator::Greater => BoundBinaryOp::GreaterThan,
						BinaryOperator::GreaterEqual => BoundBinaryOp::GreaterThanEqual,
						BinaryOperator::Equal => BoundBinaryOp::Equal,
						BinaryOperator::NotEqual => BoundBinaryOp::NotEqual,
						BinaryOperator::Add
						| BinaryOperator::Sub
						| BinaryOperator::Mul
						| BinaryOperator::Div
						| BinaryOperator::IntDiv
						| BinaryOperator::Mod
						| BinaryOperator::BitAnd
						| BinaryOperator::BitOr
						| BinaryOperator::BitXor
						| BinaryOperator::ShiftLeft
						| BinaryOperator::ShiftRight
						| BinaryOperator::NullSafeEqual
						| BinaryOperator::Like
						| BinaryOperator::Regexp
						| BinaryOperator::Rlike
						| BinaryOperator::And
						| BinaryOperator::Or
						| BinaryOperator::Xor
						| BinaryOperator::Concat
						| BinaryOperator::Assign => {
							return Err(PlanError::UnsupportedExpression(format!(
								"Quantified op {op:?}"
							)));
						}
					};
					let agg_fn = match (op, quantifier) {
						(
							BinaryOperator::Greater | BinaryOperator::GreaterEqual,
							Quantifier::Any | Quantifier::Some,
						) => "min",
						(
							BinaryOperator::Greater | BinaryOperator::GreaterEqual,
							Quantifier::All,
						) => "max",
						(
							BinaryOperator::Less | BinaryOperator::LessEqual,
							Quantifier::Any | Quantifier::Some,
						) => "max",
						(BinaryOperator::Less | BinaryOperator::LessEqual, Quantifier::All) => {
							"min"
						}
						_ => {
							return Err(PlanError::UnsupportedExpression(format!(
								"Quantified comparison {op:?} {quantifier:?}"
							)));
						}
					};

					// The comparison is rewritten over one aggregate of the subquery's column,
					// which reads the same only where the subquery answers every row of its
					// source once.
					if !bound_subquery.group_by.is_empty()
						|| bound_subquery.having.is_some()
						|| bound_subquery.set_op.is_some()
						|| bound_subquery.limit.is_some()
						|| bound_subquery.offset.is_some()
					{
						return Err(PlanError::UnsupportedExpression(
							"a quantified comparison over a subquery with GROUP BY, HAVING, LIMIT, OFFSET or a set operation"
								.into(),
						));
					}
					// A `DISTINCT` or an `ORDER BY` of the subquery changes no `min` or `max` of
					// its column, so the aggregate is taken over the rows it reads.
					let mut transformed_subquery = bound_subquery;
					transformed_subquery.distinct = None;
					transformed_subquery.order_by.clear();
					if transformed_subquery.targets.len() == 1 {
						let original_expr = transformed_subquery.targets[0].expr.clone();
						transformed_subquery.targets[0].expr = BoundExpr::FunctionCall {
							name: agg_fn.to_string(),
							args: vec![original_expr],
							distinct: false,
						};
						Ok(BoundExpr::Binary {
							left: Box::new(val),
							op: bound_op,
							right: Box::new(BoundExpr::ScalarSubquery(transformed_subquery)),
						})
					} else {
						Err(PlanError::UnsupportedExpression(
							"Quantified subquery must return exactly 1 column".into(),
						))
					}
				}
			}
		}
		Expr::IsTruthValue {
			expr,
			negated,
			value,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			match value {
				TruthValue::Unknown => Ok(BoundExpr::IsNull {
					expr: Box::new(val),
					negated: *negated,
				}),
				TruthValue::True => {
					let is_not_null = BoundExpr::IsNull {
						expr: Box::new(val.clone()),
						negated: true,
					};
					let is_true = BoundExpr::Binary {
						left: Box::new(val),
						op: BoundBinaryOp::NotEqual,
						right: Box::new(BoundExpr::Literal(BoundLiteral::Integer(0))),
					};
					let condition = BoundExpr::Binary {
						left: Box::new(is_not_null),
						op: BoundBinaryOp::And,
						right: Box::new(is_true),
					};
					if *negated {
						Ok(BoundExpr::Unary {
							op: BoundUnaryOp::Not,
							expr: Box::new(condition),
						})
					} else {
						Ok(condition)
					}
				}
				TruthValue::False => {
					let is_not_null = BoundExpr::IsNull {
						expr: Box::new(val.clone()),
						negated: true,
					};
					let is_false = BoundExpr::Binary {
						left: Box::new(val),
						op: BoundBinaryOp::Equal,
						right: Box::new(BoundExpr::Literal(BoundLiteral::Integer(0))),
					};
					let condition = BoundExpr::Binary {
						left: Box::new(is_not_null),
						op: BoundBinaryOp::And,
						right: Box::new(is_false),
					};
					if *negated {
						Ok(BoundExpr::Unary {
							op: BoundUnaryOp::Not,
							expr: Box::new(condition),
						})
					} else {
						Ok(condition)
					}
				}
			}
		}
		Expr::MatchAgainst {
			columns,
			query,
			mode,
			query_expansion,
			..
		} => crate::lower::fulltext::bind(
			columns,
			query,
			*mode,
			*query_expansion,
			scope,
			catalog,
			policy,
		),
		Expr::Collate {
			expr,
			collation,
			..
		} => bind_collate(expr, collation, scope, catalog, policy),
		Expr::Interval {
			..
		} => Err(PlanError::UnsupportedExpression(format!("{expr:?}"))),
	}
}

#[inline(never)]
fn bind_collate(
	expr: &Expr,
	collation: &str,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	let Some(id) = crate::collation::resolve_mysql_collation_id(collation) else {
		return Err(PlanError::UnsupportedExpression(format!("COLLATE {collation}")));
	};
	let inner = bind_expr(expr, scope, catalog, policy)?;
	Ok(BoundExpr::Collate {
		expr: Box::new(inner),
		collation: id,
	})
}

/// `date + INTERVAL n UNIT`, `INTERVAL n UNIT + date` and `date - INTERVAL n UNIT`, as the date,
/// the amount, the unit and whether the amount is taken away.
pub(crate) fn interval_arithmetic<'a>(
	left: &'a Expr,
	op: BinaryOperator,
	right: &'a Expr,
) -> Option<(&'a Expr, &'a Expr, &'a str, bool)> {
	match (left, op, right) {
		(
			date,
			BinaryOperator::Add | BinaryOperator::Sub,
			Expr::Interval {
				expr: amount,
				unit,
				..
			},
		) => Some((date, amount, unit, op == BinaryOperator::Sub)),
		(
			Expr::Interval {
				expr: amount,
				unit,
				..
			},
			BinaryOperator::Add,
			date,
		) => Some((date, amount, unit, false)),
		_ => None,
	}
}

/// The date moved by an interval, as the call `date_add(date, amount, 'UNIT')` or
/// `date_sub(date, amount, 'UNIT')`.
fn bind_date_arithmetic(
	date: &Expr,
	amount: &Expr,
	unit: &str,
	subtract: bool,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	Ok(BoundExpr::FunctionCall {
		name: if subtract {
			"date_sub"
		} else {
			"date_add"
		}
		.to_owned(),
		args: vec![
			bind_expr(date, scope, catalog, policy)?,
			bind_expr(amount, scope, catalog, policy)?,
			BoundExpr::Literal(BoundLiteral::String(unit.to_ascii_uppercase())),
		],
		distinct: false,
	})
}

fn select_contains_table_reference(stmt: &SelectStmt, table_name: &str) -> bool {
	if let Some(from) = &stmt.from
		&& table_ref_contains(from, table_name)
	{
		return true;
	}
	if let Some(so) = &stmt.set_op
		&& select_contains_table_reference(&so.right, table_name)
	{
		return true;
	}
	if let Some(group) = &stmt.group
		&& select_contains_table_reference(group, table_name)
	{
		return true;
	}
	false
}

fn table_ref_contains(tr: &TableRef, table_name: &str) -> bool {
	match tr {
		TableRef::Table {
			name,
			..
		} => name.parts.last().map(|s| s.eq_ignore_ascii_case(table_name)).unwrap_or(false),
		TableRef::Subquery {
			subquery,
			..
		} => select_contains_table_reference(subquery, table_name),
		TableRef::Join {
			left,
			right,
			..
		} => table_ref_contains(left, table_name) || table_ref_contains(right, table_name),
	}
}

fn bind_window_spec(
	spec: &surrealdb_mysql::ast::expr::WindowSpec,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundWindowSpec, PlanError> {
	let (base_partitions, base_orders, base_frame) = if let Some(ref name) = spec.window_name {
		let base = scope
			.resolve_window(name, policy)
			.ok_or_else(|| PlanError::Custom(format!("window \"{name}\" does not exist")))?;
		super::check_inherited_window(
			name,
			base,
			!spec.partition_by.is_empty(),
			!spec.order_by.is_empty(),
			spec.frame.is_some(),
		)?;
		(base.partition_by.clone(), base.order_by.clone(), base.frame.clone())
	} else {
		(Vec::new(), Vec::new(), None)
	};

	let partition_by = if !spec.partition_by.is_empty() {
		spec.partition_by
			.iter()
			.map(|p| {
				let bound = bind_expr(p, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed("window function PARTITION BY".into()));
				}
				Ok(bound)
			})
			.collect::<Result<Vec<_>, _>>()?
	} else {
		base_partitions
	};

	let order_by = if !spec.order_by.is_empty() {
		spec.order_by
			.iter()
			.map(|item| {
				let bound = bind_expr(&item.expr, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed("window function ORDER BY".into()));
				}
				let direction = if item.asc {
					BoundOrderDirection::Asc
				} else {
					BoundOrderDirection::Desc
				};
				let nulls_first = match direction {
					BoundOrderDirection::Asc => true,
					BoundOrderDirection::Desc => false,
				};
				Ok(BoundOrder {
					expr: bound,
					direction,
					nulls_first,
				})
			})
			.collect::<Result<Vec<_>, _>>()?
	} else {
		base_orders
	};

	let frame = if let Some(ref f) = spec.frame {
		let units = match f.units {
			surrealdb_mysql::ast::expr::WindowFrameUnits::Rows => BoundWindowFrameUnits::Rows,
			surrealdb_mysql::ast::expr::WindowFrameUnits::Range => BoundWindowFrameUnits::Range,
			surrealdb_mysql::ast::expr::WindowFrameUnits::Groups => BoundWindowFrameUnits::Groups,
		};
		let start = match &f.start {
			surrealdb_mysql::ast::expr::WindowFrameBound::CurrentRow => {
				BoundWindowFrameBound::CurrentRow
			}
			surrealdb_mysql::ast::expr::WindowFrameBound::UnboundedPreceding => {
				BoundWindowFrameBound::UnboundedPreceding
			}
			surrealdb_mysql::ast::expr::WindowFrameBound::UnboundedFollowing => {
				BoundWindowFrameBound::UnboundedFollowing
			}
			surrealdb_mysql::ast::expr::WindowFrameBound::Preceding(e) => {
				let bound = bind_expr(e, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed(
						"window frame bound expression".into(),
					));
				}
				BoundWindowFrameBound::Preceding(Box::new(bound))
			}
			surrealdb_mysql::ast::expr::WindowFrameBound::Following(e) => {
				let bound = bind_expr(e, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed(
						"window frame bound expression".into(),
					));
				}
				BoundWindowFrameBound::Following(Box::new(bound))
			}
		};
		let end = match &f.end {
			Some(surrealdb_mysql::ast::expr::WindowFrameBound::CurrentRow) => {
				Some(BoundWindowFrameBound::CurrentRow)
			}
			Some(surrealdb_mysql::ast::expr::WindowFrameBound::UnboundedPreceding) => {
				Some(BoundWindowFrameBound::UnboundedPreceding)
			}
			Some(surrealdb_mysql::ast::expr::WindowFrameBound::UnboundedFollowing) => {
				Some(BoundWindowFrameBound::UnboundedFollowing)
			}
			Some(surrealdb_mysql::ast::expr::WindowFrameBound::Preceding(e)) => {
				let bound = bind_expr(e, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed(
						"window frame bound expression".into(),
					));
				}
				Some(BoundWindowFrameBound::Preceding(Box::new(bound)))
			}
			Some(surrealdb_mysql::ast::expr::WindowFrameBound::Following(e)) => {
				let bound = bind_expr(e, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed(
						"window frame bound expression".into(),
					));
				}
				Some(BoundWindowFrameBound::Following(Box::new(bound)))
			}
			None => None,
		};
		let exclusion = f.exclusion.map(|ex| match ex {
			surrealdb_mysql::ast::expr::WindowFrameExclusion::CurrentRow => {
				BoundWindowFrameExclusion::CurrentRow
			}
			surrealdb_mysql::ast::expr::WindowFrameExclusion::Group => {
				BoundWindowFrameExclusion::Group
			}
			surrealdb_mysql::ast::expr::WindowFrameExclusion::Ties => {
				BoundWindowFrameExclusion::Ties
			}
			surrealdb_mysql::ast::expr::WindowFrameExclusion::NoOthers => {
				BoundWindowFrameExclusion::NoOthers
			}
		});
		Some(BoundWindowFrame {
			units,
			start,
			end,
			exclusion,
		})
	} else {
		base_frame
	};

	Ok(BoundWindowSpec {
		window_name: spec.window_name.clone(),
		partition_by,
		order_by,
		frame,
	})
}
