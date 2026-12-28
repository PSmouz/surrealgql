//! PostgreSQL AST binder implementation.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use surrealdb_pgsql::ast::expr::{Expr, NullsOrder, OrderByItem, OrderDirection, QualifiedName};
use surrealdb_pgsql::ast::literal::Literal as PgLiteral;
use surrealdb_pgsql::ast::stmt::{
	DistinctClause, JoinCondition, JoinType, SelectStmt, SetOpKind, SetOperation, TableRef,
};

use super::cte_write::{self, CteMode};
use super::set_group::{Operands, Placement};
use super::{catalog_lookup, containment};
use crate::catalog::BinderCatalog;
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::error::PlanError;
use crate::functions::{FunctionRegistry, SqlFunctionKind};
use crate::ir::{
	BoundBinaryOp, BoundColumnRef, BoundCte, BoundDistinct, BoundExpr, BoundHnswIndex,
	BoundJoinCondition, BoundJoinType, BoundLiteral, BoundOrder, BoundOrderDirection, BoundSelect,
	BoundSetOpKind, BoundSetOperation, BoundTableSource, BoundTarget, BoundUnaryOp, BoundWindowDef,
	BoundWindowFrame, BoundWindowFrameBound, BoundWindowFrameExclusion, BoundWindowFrameUnits,
	BoundWindowSpec, BoundWithClause, HeldRows,
};
use crate::scope::{CarriedList, JoinMerge, LateralReads, QueryScope};

/// Bind the CTEs of `with_clause` in order, registering each in `scope` so the CTEs after it, and
/// the query the clause belongs to, can read it.
///
/// `mode` says whether the statement evaluates each CTE once before it runs, and whether a CTE may
/// be an `INSERT`, `UPDATE` or `DELETE`: see [`CteMode`].
pub fn bind_with_clause(
	with_clause: &surrealdb_pgsql::ast::stmt::WithClause,
	scope: &mut QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	mode: CteMode,
) -> Result<BoundWithClause, PlanError> {
	let mut bound_ctes = Vec::new();
	for (index, cte) in with_clause.ctes.iter().enumerate() {
		// A name that stands for two queries would read the later one wherever either is meant;
		// where a statement runs the queries one after the other, that is the rows of a statement
		// the name does not stand for.
		if mode == CteMode::HeldWithWrites
			&& with_clause.ctes[..index]
				.iter()
				.any(|before| policy.idents_match(&before.name, &cte.name))
		{
			return Err(PlanError::DuplicateWithQuery(cte.name.clone()));
		}
		let mut bound_query =
			if let surrealdb_pgsql::ast::stmt::Statement::Select(sub_select) = cte.query.as_ref() {
				if with_clause.recursive && select_contains_table_reference(sub_select, &cte.name) {
					return Err(PlanError::UnsupportedStatement(
						"Recursive CTE self-reference is not supported in streaming engine".into(),
					));
				}
				bind_nested_select(sub_select, catalog, policy, Some(Arc::new(scope.clone())))?
			} else {
				let Some(write) = cte_write::write_target(cte.query.as_ref()) else {
					return Err(PlanError::UnsupportedStatement(
					"Only SELECT, INSERT, UPDATE and DELETE statements are supported inside CTE \
					 definitions"
						.into(),
				));
				};
				match mode {
					CteMode::HeldWithWrites => {}
					CteMode::Inline => return Err(cte_write::not_at_top_level()),
					CteMode::Held => return Err(cte_write::not_run_before()),
				}
				cte_write::bind_write_cte(write, index, scope, catalog, policy)?
			};

		let labels = if !cte.columns.is_empty() {
			if cte.columns.len() != bound_query.targets.len() {
				return Err(PlanError::Custom(format!(
					"CTE '{}' specifies {} column aliases, but query returns {} columns",
					cte.name,
					cte.columns.len(),
					bound_query.targets.len()
				)));
			}
			crate::binder::rename_target_aliases(&mut bound_query, &cte.columns, policy);
			None
		} else if let Some(labels) = key_derived_columns(&mut bound_query, policy) {
			Some(labels)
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
			None
		};

		let bound_cte = BoundCte {
			name: cte.name.clone(),
			columns: cte.columns.clone(),
			materialized: cte.materialized,
			query: Box::new(bound_query),
			variable: mode.holds_rows().then(|| cte_write::cte_variable(index)),
			labels,
		};

		scope.register_cte(bound_cte.clone(), policy);
		bound_ctes.push(bound_cte);
	}

	Ok(BoundWithClause {
		recursive: with_clause.recursive,
		ctes: bound_ctes,
	})
}

/// Bind a PostgreSQL `SelectStmt` into a `BoundSelect` using the given catalog and policy.
///
/// A data-modifying statement in the `WITH` clause is refused: see [`bind_top_select`].
/// Binds a nested `SELECT` subquery on the heap so recursive expression binding keeps its stack
/// frame small.
#[inline(never)]
fn bind_nested_select_boxed(
	subquery: &SelectStmt,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<Box<BoundSelect>, PlanError> {
	Ok(Box::new(bind_nested_select(subquery, catalog, policy, Some(Arc::new(scope.clone())))?))
}

pub fn bind_select(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
) -> Result<BoundSelect, PlanError> {
	bind_select_in(select, catalog, policy, parent_scope, false, None, None)
}

/// Bind the `SELECT` that is the whole of a statement, as [`bind_select`] does, except that its
/// `WITH` clause may hold `INSERT`, `UPDATE` and `DELETE` statements.
///
/// The plan of a select that holds them reads the rows they wrote from variables that only
/// [`plan_pgsql_select`](crate::plan_pgsql_select) arranges to be bound. A `WITH` clause that holds
/// none binds as [`bind_select`] binds it.
pub fn bind_top_select(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundSelect, PlanError> {
	bind_select_in(select, catalog, policy, None, true, None, None)
}

/// Bind the select of a query nested in another: a subquery, a derived table, an operand of a set
/// operation or a query of a `WITH` clause.
fn bind_nested_select(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
) -> Result<BoundSelect, PlanError> {
	bind_select_in(select, catalog, policy, parent_scope, false, None, None)
}

/// As [`bind_nested_select`], for a query that stands before the set operations in `operands`,
/// where they are bound, instead of in the scope the query is bound in: the first query of a
/// statement binds them where it stands, and the second query of an `INTERSECT` or an `EXCEPT`
/// binds the operations after it where the first query does. With `carry_into`, the query is a
/// derived table and the columns of the enclosing query that queries nested in it read are bound
/// by the query that holds it, in that query's list.
fn bind_select_before(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
	operands: Option<Operands>,
	carry_into: Option<CarriedList>,
) -> Result<BoundSelect, PlanError> {
	bind_select_in(select, catalog, policy, parent_scope, false, operands, carry_into)
}

/// Bind `select`. `top_level` says whether it is the whole of a statement, whose `WITH` clause
/// may hold data-modifying statements; `operands` and `carry_into` are as for
/// [`bind_select_before`].
fn bind_select_in(
	select: &SelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
	parent_scope: Option<Arc<QueryScope>>,
	top_level: bool,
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

	// 0. Bind WITH clause (CTEs) if present. The queries of a clause that holds a data-modifying
	// statement are evaluated once each, in order, before the select runs.
	let bound_with = match &select.with {
		Some(with_clause) => {
			let mode = if top_level
				&& with_clause.ctes.iter().any(|cte| cte_write::is_data_modifying(&cte.query))
			{
				CteMode::HeldWithWrites
			} else {
				CteMode::Inline
			};
			Some(bind_with_clause(with_clause, &mut scope, catalog, policy, mode)?)
		}
		None => None,
	};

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

	// 1. Bind FROM clause and register tables in scope
	let from_source = if select.from.is_empty() {
		Some(BoundTableSource::Values)
	} else if select.from.len() == 1 {
		Some(bind_table_ref(&select.from[0], &mut scope, catalog, policy)?)
	} else {
		// Implicit comma-separated joins: t1, t2 -> t1 CROSS JOIN t2
		let mut current = bind_table_ref(&select.from[0], &mut scope, catalog, policy)?;
		for table in &select.from[1..] {
			let right = bind_table_ref(table, &mut scope, catalog, policy)?;
			current = BoundTableSource::Join {
				left: Box::new(current),
				join_type: BoundJoinType::Cross,
				right: Box::new(right),
				condition: None,
			};
		}
		Some(current)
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
	for target in &select.targets {
		if let Expr::ColumnRef(col) = &target.expr {
			if col.fields.len() == 1 && col.fields[0] == "*" {
				targets.extend(scope.expand_wildcard(catalog, policy)?);
				continue;
			} else if let [qualifier @ .., star] = col.fields.as_slice()
				&& !qualifier.is_empty()
				&& star == "*"
			{
				targets.extend(scope.expand_table_wildcard_deferring(
					&qualifier.join("."),
					policy,
					catalog,
				)?);
				continue;
			}
		}

		let bound_expr = bind_expr(&target.expr, &scope, catalog, policy)?;
		// A window function or a function call that is the call the select wrote names its own
		// column. The internal call of a catalog lookup does not: it stands for the call written.
		let names_itself = matches!(&bound_expr, BoundExpr::WindowFunction { .. })
			|| matches!(
				&bound_expr,
				BoundExpr::FunctionCall { name, .. } if !crate::functions::is_catalog_lookup(name)
			);
		let alias =
			target.alias.clone().map(|a| policy.fold_identifier(&a).into_owned()).or_else(|| {
				// A cast of a column is named after the column, as in `start_value::int8`.
				if let BoundExpr::Cast {
					expr: inner,
					..
				} = &bound_expr && let BoundExpr::Column(col) = inner.as_ref()
					&& col.column != "*"
				{
					Some(col.column.clone())
				} else if let Expr::FunctionCall {
					name,
					..
				} = &target.expr && !names_itself
				{
					// A call is named after its function, also when the binder answers it with
					// another expression or with the internal call of a catalog lookup, so that
					// the name and the row field stay those of the call whichever catalog the
					// select is bound against.
					name.parts.last().map(|part| part.to_ascii_lowercase())
				} else {
					None
				}
			});
		targets.push(BoundTarget {
			expr: bound_expr,
			alias,
			is_wildcard: false,
			table_wildcard: None,
		});
	}

	// Register targets in scope for positional GROUP BY / ORDER BY resolution
	scope.targets.clone_from(&targets);

	// 4. Bind WHERE clause (window functions forbidden)
	let where_clause = select
		.where_clause
		.as_ref()
		.map(|e| {
			let bound = bind_expr_refusing_aggregates(e, "WHERE", &scope, catalog, policy)?;
			if bound.contains_window() {
				return Err(PlanError::WindowNotAllowed("WHERE clause".into()));
			}
			Ok(bound)
		})
		.transpose()?;

	// 5. Bind GROUP BY (window functions forbidden)
	let mut group_by = Vec::new();
	for g in &select.group_by {
		let bound = if let Expr::Literal {
			lit: PgLiteral::Integer(pos),
			..
		} = g
		{
			if policy.group_by_ordinal {
				scope.resolve_group_by_ordinal(*pos as usize)?
			} else {
				return Err(PlanError::Custom("GROUP BY ordinal not allowed".into()));
			}
		} else if let Expr::ColumnRef(col) = g
			&& col.fields.len() == 1
			&& policy.group_by_alias
			&& let Some(target_expr) = scope.find_target_by_alias(&col.fields[0], policy)
		{
			target_expr
		} else {
			bind_expr_refusing_aggregates(g, "GROUP BY", &scope, catalog, policy)?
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
			let bound = bind_expr(e, &scope, catalog, policy)?;
			if bound.contains_window() {
				return Err(PlanError::WindowNotAllowed("HAVING clause".into()));
			}
			Ok(bound)
		})
		.transpose()?;

	// 7. Bind ORDER BY
	let order_by = bind_order_by(&select.order_by, &scope, catalog, policy)?;

	// 7. Bind LIMIT and OFFSET
	let limit = select
		.limit
		.as_ref()
		.map(|e| bind_expr_refusing_aggregates(e, "LIMIT", &scope, catalog, policy))
		.transpose()?;
	let offset = select
		.offset
		.as_ref()
		.map(|e| bind_expr_refusing_aggregates(e, "OFFSET", &scope, catalog, policy))
		.transpose()?;

	// 8. Bind DISTINCT
	let distinct = select
		.distinct
		.as_ref()
		.map(|d| match d {
			DistinctClause::All => Ok(BoundDistinct::All),
			DistinctClause::On(exprs) => {
				let bound_exprs = exprs
					.iter()
					.map(|e| bind_expr(e, &scope, catalog, policy))
					.collect::<Result<Vec<_>, _>>()?;
				Ok(BoundDistinct::On(bound_exprs))
			}
		})
		.transpose()?;

	validate_locking_clauses(&select.locking, from_source.as_ref(), policy)?;
	let for_update = !select.locking.is_empty();

	let hnsw_indexes = match &from_source {
		Some(BoundTableSource::Table {
			schema,
			name,
			..
		}) => catalog
			.hnsw_indexes(schema.as_deref(), name)
			.into_iter()
			.map(|(column, metric)| BoundHnswIndex {
				column,
				metric,
			})
			.collect(),
		_ => Vec::new(),
	};

	let set_op = bind_set_operation(
		select.set_op.as_ref(),
		catalog,
		policy,
		operands.with_ctes(bound_with.as_ref(), policy),
	)?;

	// Every aggregate of the query has been bound, so the rows its aggregates are read in are
	// known.
	if scope.volatile_aggregate_reads_unsorted_rows() {
		return Err(PlanError::UnsupportedExpression(
			"a volatile argument or a subquery in an aggregate without ORDER BY beside an aggregate \
			 with ORDER BY and a FILTER over an argument or sort key that is not a column, or a \
			 volatile ORDER BY"
				.into(),
		));
	}

	Ok(BoundSelect {
		with: bound_with,
		from: from_source,
		where_clause,
		targets,
		group_by,
		having,
		windows: bound_windows,
		order_by,
		aggregate_order: scope.aggregate_order(),
		limit,
		offset,
		distinct,
		set_op,
		group: None,
		for_update,
		user_tables: catalog.all_tables(),
		user_types: crate::catalog::UserTypes::of_catalog(catalog),
		user_schemas: catalog.schemas(),
		user_roles: catalog.roles(),
		user_sequences: catalog.user_sequences(),
		other_databases: catalog.other_databases(),
		database: catalog.current_database().map(str::to_owned),
		hnsw_indexes,
		carried: if carry_into.is_some() {
			Vec::new()
		} else {
			scope.carried_columns()
		},
	})
}

/// Validate PostgreSQL `FOR UPDATE` / `FOR SHARE` locking clauses against the bound `FROM` tree:
/// every named `OF` relation must exist in the `FROM` clause, and row locking cannot apply to the
/// nullable side of an outer join.
fn validate_locking_clauses(
	locking: &[surrealdb_pgsql::ast::stmt::LockingClause],
	from: Option<&BoundTableSource>,
	policy: &DialectPolicy,
) -> Result<(), PlanError> {
	if locking.is_empty() {
		return Ok(());
	}
	let mut relations = Vec::new();
	if let Some(source) = from {
		collect_locking_relations(source, false, &mut relations);
	}
	for clause in locking {
		if clause.tables.is_empty() {
			if relations.iter().any(|(_, nullable)| *nullable) {
				return Err(PlanError::UnsupportedStatement(
					"FOR UPDATE cannot be applied to the nullable side of an outer join".into(),
				));
			}
			continue;
		}
		let clause_name = match clause.strength {
			surrealdb_pgsql::ast::stmt::LockingStrength::Update => "FOR UPDATE",
			surrealdb_pgsql::ast::stmt::LockingStrength::NoKeyUpdate => "FOR NO KEY UPDATE",
			surrealdb_pgsql::ast::stmt::LockingStrength::Share => "FOR SHARE",
			surrealdb_pgsql::ast::stmt::LockingStrength::KeyShare => "FOR KEY SHARE",
		};
		for table in &clause.tables {
			let target = table.parts.last().map(String::as_str).unwrap_or("");
			let Some((_, nullable)) =
				relations.iter().find(|(alias, _)| policy.idents_match(alias, target))
			else {
				return Err(PlanError::MissingLockingClauseTable {
					table: target.to_owned(),
					clause: clause_name,
				});
			};
			if *nullable {
				return Err(PlanError::UnsupportedStatement(
					"FOR UPDATE cannot be applied to the nullable side of an outer join".into(),
				));
			}
		}
	}
	Ok(())
}

/// Collect `(exposed_alias, on_nullable_side_of_outer_join)` for each relation in `source`.
fn collect_locking_relations(
	source: &BoundTableSource,
	nullable: bool,
	out: &mut Vec<(String, bool)>,
) {
	match source {
		BoundTableSource::Table {
			alias,
			..
		}
		| BoundTableSource::Subquery {
			alias,
			..
		}
		| BoundTableSource::Lateral {
			alias,
			..
		}
		| BoundTableSource::LateralQuery {
			alias,
			..
		} => out.push((alias.clone(), nullable)),
		BoundTableSource::Join {
			left,
			join_type,
			right,
			..
		} => {
			let (left_null, right_null) = match join_type {
				BoundJoinType::Inner | BoundJoinType::Cross => (nullable, nullable),
				BoundJoinType::Left => (nullable, true),
				BoundJoinType::Right => (true, nullable),
				BoundJoinType::Full => (true, true),
			};
			collect_locking_relations(left, left_null, out);
			collect_locking_relations(right, right_null, out);
		}
		BoundTableSource::Values => {}
	}
}

/// Bind the ORDER BY `items` of a query against `scope`, which says what an ordinal and an alias
/// stand for.
fn bind_order_by(
	items: &[OrderByItem],
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<Vec<BoundOrder>, PlanError> {
	let mut order_by = Vec::new();
	for item in items {
		let expr = if let Expr::Literal {
			lit: PgLiteral::Integer(pos),
			..
		} = &item.expr
		{
			if policy.order_by_ordinal {
				scope.resolve_order_by_ordinal(*pos as usize)?
			} else {
				return Err(PlanError::Custom("ORDER BY ordinal not allowed".into()));
			}
		} else if let Expr::ColumnRef(col) = &item.expr
			&& col.fields.len() == 1
			&& let Some(target_expr) = scope.find_target_by_alias(&col.fields[0], policy)
		{
			target_expr
		} else {
			bind_expr(&item.expr, scope, catalog, policy)?
		};

		let direction = match item.direction {
			Some(OrderDirection::Desc) => BoundOrderDirection::Desc,
			_ => BoundOrderDirection::Asc,
		};

		let nulls_first = match item.nulls {
			Some(NullsOrder::First) => true,
			Some(NullsOrder::Last) => false,
			None => match direction {
				BoundOrderDirection::Asc => false, // PG ASC NULLS LAST
				BoundOrderDirection::Desc => true, // PG DESC NULLS FIRST
			},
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
	let mut scope = super::set_group::scope(&bound_group, parent_scope.clone(), policy);
	scope.carry_into(carry_into.as_ref().map_or(own, Arc::clone));
	let operands = match operands {
		Some(operands) => operands.with_ctes(with.as_ref(), policy),
		None => Operands::after(parent_scope, scope.carried_list()),
	};
	let order_by = bind_order_by(&select.order_by, &scope, catalog, policy)?;
	let limit = select.limit.as_ref().map(|e| bind_expr(e, &scope, catalog, policy)).transpose()?;
	let offset =
		select.offset.as_ref().map(|e| bind_expr(e, &scope, catalog, policy)).transpose()?;
	let set_op = bind_set_operation(select.set_op.as_ref(), catalog, policy, operands)?;
	Ok(super::set_group::select(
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

/// The name `target` gives its column: its alias, or the column it reads.
fn output_name(target: &BoundTarget) -> Option<&str> {
	match (&target.alias, &target.expr) {
		(Some(alias), _) => Some(alias),
		(
			None,
			BoundExpr::Column(BoundColumnRef {
				column,
				..
			}),
		) if column != "*" => Some(column),
		_ => None,
	}
}

/// Names the columns of a derived table as its alias lists them, `(SELECT ...) AS v(a, b)`: the
/// first columns are renamed in order, and a column the list does not reach keeps its name.
///
/// Fails where the list cannot be applied unambiguously: the query selects `*`, the list names
/// more columns than the query has, or a name is used by two columns.
fn name_derived_columns(
	query: &mut BoundSelect,
	table: &str,
	columns: &[String],
	policy: &DialectPolicy,
) -> Result<(), PlanError> {
	if columns.is_empty() {
		return Ok(());
	}
	if query.targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some()) {
		return Err(PlanError::UnsupportedStatement(format!(
			"a column alias list on \"{table}\", whose query selects `*`"
		)));
	}
	if columns.len() > query.targets.len() {
		return Err(PlanError::Custom(format!(
			"table \"{table}\" has {} columns available but {} columns specified",
			query.targets.len(),
			columns.len()
		)));
	}
	let names: Vec<String> =
		columns.iter().map(|name| policy.fold_identifier(name).into_owned()).collect();
	let mut seen = std::collections::HashSet::new();
	let unreached = query.targets[names.len()..].iter().filter_map(output_name);
	for name in names.iter().map(String::as_str).chain(unreached) {
		if !seen.insert(name) {
			return Err(PlanError::Custom(format!(
				"column name \"{name}\" is used by more than one column of table \"{table}\""
			)));
		}
	}
	crate::binder::rename_target_aliases(query, &names, policy);
	Ok(())
}

/// Hold each column of `query`, a derived table or common table expression, under a field of its
/// own, and return the names PostgreSQL gives the columns, which the fields stand for wherever a
/// `*` lists them.
///
/// A column is held under its name where no other column has it, and under `?column?N` where
/// another does (`SELECT now(), now()`, `SELECT a.k, b.k`): the rows of a query are objects, which
/// hold one value per field. `None`, leaving the query as it is, when it selects a `*` whose
/// columns are listed only once it runs.
fn key_derived_columns(query: &mut BoundSelect, policy: &DialectPolicy) -> Option<Vec<String>> {
	if query.targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some()) {
		return None;
	}
	let labels: Vec<String> = query
		.targets
		.iter()
		.map(|target| crate::descriptor::column_label(target, SqlDialect::Postgres))
		.collect();
	let names: Vec<Option<String>> = labels.iter().cloned().map(Some).collect();
	let keys = crate::output_keys::distinct_keys(&names);
	crate::binder::rename_target_aliases(query, &keys, policy);
	Some(labels)
}

/// The names of the columns `query` answers, where each is known.
fn derived_column_names(query: &BoundSelect) -> Option<Vec<String>> {
	query.targets.iter().map(|t| output_name(t).map(str::to_owned)).collect()
}

/// A type named by a constant and cast to `regtype`, as the oid of the type when it is compared
/// with a value that is one (`CASE atttypid WHEN 'int8'::regtype ...`). Any other expression is
/// returned as it is.
fn regtype_constant_as_oid(expr: BoundExpr) -> BoundExpr {
	if let BoundExpr::Cast {
		expr: inner,
		target_type,
	} = &expr
		&& target_type.eq_ignore_ascii_case("regtype")
		&& let BoundExpr::Literal(BoundLiteral::String(name)) = inner.as_ref()
		&& let Some(oid) = crate::lower::expr::regtype_oid(name)
	{
		return BoundExpr::Literal(BoundLiteral::Integer(oid));
	}
	expr
}

/// Bind `LATERAL (SELECT ... FROM ... WHERE ...) AS alias(columns)`: a subquery of any shape,
/// bound as a query nested in the one that holds the join, so that it reads the relations to its
/// left as the columns of its enclosing query.
///
/// The subquery may read the first relation to its left only, by a name that no other relation may
/// hold. A column of a later relation, a column named without its relation that a later one may
/// hold, and a column of a query that encloses the one that holds the join are not read from where
/// they are, so the subquery is refused.
fn bind_lateral_query(
	query: &SelectStmt,
	alias: &surrealdb_pgsql::ast::stmt::TableAlias,
	scope: &mut QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundTableSource, PlanError> {
	let reads = Arc::new(LateralReads::default());
	let mut left = scope.clone();
	left.watch_lateral_reads(Arc::clone(&reads));
	let mut bound = bind_nested_select(query, catalog, policy, Some(Arc::new(left)))?;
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
	name_derived_columns(&mut bound, &alias.name, &alias.columns, policy)?;
	let relation_index = if alias.columns.is_empty() {
		scope.register_subquery(&alias.name, policy)
	} else {
		scope.register_subquery_with_columns(&alias.name, derived_column_names(&bound), policy)
	};
	scope.relations[relation_index].source_query = Some(Arc::new(bound.clone()));
	Ok(BoundTableSource::LateralQuery {
		query: Box::new(bound),
		relation_index,
		alias: alias.name.clone(),
	})
}

/// Bind `LATERAL (SELECT targets) AS alias(columns)`: a subquery that has no `FROM` and no
/// clause but its targets, whose targets read the relations to its left as columns of the row they
/// extend. Each target is a column of the relation `alias`. A subquery with any other clause is
/// bound by [`bind_lateral_query`].
fn bind_lateral(
	query: &SelectStmt,
	alias: &surrealdb_pgsql::ast::stmt::TableAlias,
	scope: &mut QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundTableSource, PlanError> {
	let plain = query.with.is_none()
		&& query.distinct.is_none()
		&& query.from.is_empty()
		&& query.where_clause.is_none()
		&& query.group_by.is_empty()
		&& query.having.is_none()
		&& query.window.is_empty()
		&& query.order_by.is_empty()
		&& query.limit.is_none()
		&& query.offset.is_none()
		&& query.locking.is_empty()
		&& query.set_op.is_none();
	if !plain {
		return bind_lateral_query(query, alias, scope, catalog, policy);
	}
	if query.targets.is_empty() {
		return Err(PlanError::UnsupportedStatement(
			"a LATERAL subquery must select at least one expression".into(),
		));
	}
	if alias.columns.len() > query.targets.len() {
		return Err(PlanError::UnsupportedStatement(
			"a column alias list longer than the LATERAL subquery's targets".into(),
		));
	}
	let mut targets = Vec::with_capacity(query.targets.len());
	let mut columns = Vec::with_capacity(query.targets.len());
	for (position, target) in query.targets.iter().enumerate() {
		if matches!(&target.expr, Expr::ColumnRef(column) if column.fields.last().is_some_and(|f| f == "*"))
		{
			return Err(PlanError::UnsupportedStatement("a wildcard in a LATERAL subquery".into()));
		}
		let name = alias
			.columns
			.get(position)
			.cloned()
			.or_else(|| target.alias.clone())
			.unwrap_or_else(|| format!("column{}", position + 1));
		if columns.contains(&name) {
			return Err(PlanError::UnsupportedStatement(format!(
				"the LATERAL subquery names two columns \"{name}\""
			)));
		}
		targets.push(BoundTarget {
			expr: bind_expr(&target.expr, scope, catalog, policy)?,
			alias: Some(name.clone()),
			is_wildcard: false,
			table_wildcard: None,
		});
		columns.push(name);
	}
	let relation_index = scope.register_subquery_with_columns(&alias.name, Some(columns), policy);
	// The relation keeps the targets, so a column read from it has the type of its expression.
	scope.relations[relation_index].source_query = Some(Arc::new(BoundSelect {
		with: None,
		from: None,
		where_clause: None,
		targets: targets.clone(),
		group_by: Vec::new(),
		having: None,
		windows: Vec::new(),
		order_by: Vec::new(),
		aggregate_order: Vec::new(),
		limit: None,
		offset: None,
		distinct: None,
		set_op: None,
		group: None,
		for_update: false,
		user_tables: Vec::new(),
		user_types: crate::catalog::UserTypes::default(),
		user_schemas: Vec::new(),
		user_roles: Vec::new(),
		user_sequences: Vec::new(),
		other_databases: Vec::new(),
		database: None,
		hnsw_indexes: Vec::new(),
		carried: Vec::new(),
	}));
	Ok(BoundTableSource::Lateral {
		targets,
		relation_index,
		alias: alias.name.clone(),
	})
}

/// An `ORDER BY` item over the bound expression `expr`: its direction, and where NULLs sort when
/// it does not say (last when ascending, first when descending).
fn bound_order(expr: BoundExpr, item: &surrealdb_pgsql::ast::expr::OrderByItem) -> BoundOrder {
	let direction = match item.direction {
		Some(OrderDirection::Desc) => BoundOrderDirection::Desc,
		_ => BoundOrderDirection::Asc,
	};
	let nulls_first = match item.nulls {
		Some(NullsOrder::First) => true,
		Some(NullsOrder::Last) => false,
		None => direction == BoundOrderDirection::Desc,
	};
	BoundOrder {
		expr,
		direction,
		nulls_first,
	}
}

/// The `format_type` text of each type and modifier a column of the catalog's tables is declared
/// with, once each: `(oid, typmod, text)`. A type without a modifier is left out, since
/// `format_type` names it without the catalog.
fn declared_type_formats(catalog: &dyn BinderCatalog) -> Vec<(i64, i64, String)> {
	let mut formats: Vec<(i64, i64, String)> = Vec::new();
	for table in catalog.all_tables() {
		for column in &table.columns {
			let Some(reported) =
				column.declared.as_ref().and_then(crate::reported_type::pg_reported_type)
			else {
				continue;
			};
			let entry = (i64::from(reported.oid), i64::from(reported.typmod), reported.format);
			if entry.1 >= 0 {
				if !formats.iter().any(|(oid, typmod, _)| (*oid, *typmod) == (entry.0, entry.1)) {
					formats.push(entry.clone());
				}
				if let Some((elem_oid, elem_format)) =
					crate::reported_type::pg_element_format_type(entry.0, entry.1)
					&& !formats
						.iter()
						.any(|(oid, typmod, _)| (*oid, *typmod) == (elem_oid, entry.1))
				{
					formats.push((elem_oid, entry.1, elem_format));
				}
			}
		}
	}
	formats
}

/// The functions whose answer is a property of the catalog (`pg_get_indexdef`,
/// `pg_get_constraintdef`, `pg_get_serial_sequence`, `obj_description`, `col_description`): the
/// call becomes a lookup over what the catalog lists, or `None` when `fn_name` is no such
/// function. Kept apart from [`bind_expr`] so that its frame, which every nested expression pays
/// for, stays small.
#[inline(never)]
fn bind_catalog_function(
	fn_name: &str,
	over_is_none: bool,
	bound_args: &[BoundExpr],
	catalog: &dyn BinderCatalog,
) -> Result<Option<BoundExpr>, PlanError> {
	if fn_name == "format_type"
		&& over_is_none
		&& let [
			BoundExpr::Literal(BoundLiteral::Integer(oid)),
			BoundExpr::Literal(BoundLiteral::Integer(typmod)),
		] = bound_args
		&& *typmod >= 0
		&& let Some(text) = crate::reported_type::pg_format_type(*oid, *typmod)
	{
		return Ok(Some(BoundExpr::Literal(BoundLiteral::String(text))));
	}
	if fn_name == "format_type" && over_is_none && !bound_args.is_empty() {
		// What the catalog alone knows of a type is its enum types, by oid, and the modifiers of
		// the declared column types, by the pair of oid and modifier. Each is a lookup that reads
		// the operands once, and the first that holds the type answers; any other operand is
		// answered as the call answers it.
		let mut answers = Vec::new();
		if let [oid, typmod] = bound_args {
			let declared = declared_type_formats(catalog)
				.into_iter()
				.map(|(type_oid, modifier, text)| {
					(type_oid, catalog_lookup::integer(modifier), text)
				})
				.collect();
			answers.extend(catalog_lookup::text_of(oid.clone(), typmod.clone(), declared));
		}
		let enums = catalog
			.enum_types()
			.iter()
			.flat_map(|ty| {
				[
					(
						i64::from(crate::descriptor::enum_type_oid(ty.id)),
						catalog_lookup::integer(0),
						ty.name.clone(),
					),
					(
						i64::from(crate::descriptor::enum_array_type_oid(ty.id)),
						catalog_lookup::integer(0),
						format!("{}[]", ty.name),
					),
				]
			})
			.collect();
		answers.extend(catalog_lookup::text_of(
			bound_args[0].clone(),
			catalog_lookup::integer(0),
			enums,
		));
		if answers.is_empty() {
			return Ok(None);
		}
		let mut answer = BoundExpr::FunctionCall {
			name: fn_name.to_owned(),
			args: bound_args.to_vec(),
			distinct: false,
		};
		for found in answers.into_iter().rev() {
			answer = BoundExpr::Case {
				operand: None,
				branches: vec![(
					BoundExpr::IsNull {
						expr: Box::new(found.clone()),
						negated: true,
					},
					found,
				)],
				else_expr: Some(Box::new(answer)),
			};
		}
		return Ok(Some(answer));
	}
	if fn_name == "to_regclass" && over_is_none && bound_args.len() == 1 {
		let raw_tables = catalog.constraint_tables();
		let visible_tables = crate::catalog::relations::with_visible_sequence_names(&raw_tables);
		let database = catalog.current_database();
		let mut names: Vec<(BoundExpr, i64)> = Vec::new();
		let mut push_relation = |schema: &str, rel_name: &str, oid: i64| {
			for spelling in
				crate::catalog::relations::relation_spellings(database, schema, rel_name)
			{
				names.push((catalog_lookup::text(spelling), oid));
			}
			names.push((catalog_lookup::text(oid.to_string()), oid));
			names.push((catalog_lookup::integer(oid), oid));
		};
		for (position, table) in visible_tables.iter().enumerate() {
			let oid = crate::catalog::relations::oid_of_table(position);
			let (schema, rel_name) = crate::catalog::system::relation_display(table);
			push_relation(schema, rel_name, oid);
		}
		for index in crate::catalog::relations::user_indexes(&visible_tables) {
			let schema =
				usize::try_from(index.table_oid - crate::catalog::relations::oid_of_table(0))
					.ok()
					.and_then(|pos| visible_tables.get(pos))
					.map_or("public", |table| crate::catalog::system::relation_display(table).0);
			push_relation(schema, &index.name, index.oid);
		}
		for (pos, (schema, seq_name)) in
			crate::catalog::system::drawn_sequences(&visible_tables).into_iter().enumerate()
		{
			let oid = crate::catalog::system::SEQUENCE_OID_BASE + pos as i64;
			push_relation(schema, seq_name, oid);
		}
		for (schema, rel_name, oid) in crate::catalog::system::builtin_relation_oids() {
			push_relation(schema, rel_name, *oid);
		}
		return Ok(Some(catalog_lookup::oid_of(bound_args[0].clone(), names)));
	}
	if fn_name == "to_regtype" && over_is_none && !bound_args.is_empty() {
		// The names and oids of the enum types are known only to the catalog, so the call becomes a
		// lookup over them, and any other operand is answered as the call answers it.
		let enums = catalog.enum_types();
		if enums.is_empty() {
			return Ok(None);
		}
		let literal = |text: &str| BoundExpr::Literal(BoundLiteral::String(text.to_owned()));
		let integer = |oid: u32| BoundExpr::Literal(BoundLiteral::Integer(i64::from(oid)));
		let call = BoundExpr::FunctionCall {
			name: fn_name.to_owned(),
			args: bound_args.to_vec(),
			distinct: false,
		};
		return Ok(Some(BoundExpr::Case {
			operand: Some(Box::new(bound_args[0].clone())),
			branches: enums
				.iter()
				.map(|ty| (literal(&ty.name), integer(crate::descriptor::enum_type_oid(ty.id))))
				.collect(),
			else_expr: Some(Box::new(call)),
		}));
	}

	if fn_name == "pg_get_indexdef"
		&& over_is_none
		&& (bound_args.len() == 1 || bound_args.len() == 3)
	{
		// The definition is a property of the index the oid names, which only the catalog
		// knows: the call becomes a lookup over the indexes it lists, and an oid that
		// names none is NULL.
		if bound_args.len() == 3 {
			let entries =
				crate::catalog::relations::index_column_definitions(&catalog.constraint_tables());
			if entries.is_empty() {
				return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
			}
			return Ok(catalog_lookup::text_of(
				bound_args[0].clone(),
				bound_args[1].clone(),
				entries
					.into_iter()
					.map(|(oid, colno, text)| (oid, catalog_lookup::integer(colno), text))
					.collect(),
			));
		}
		let definitions =
			crate::catalog::relations::index_definitions(&catalog.constraint_tables());
		if definitions.is_empty() {
			return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
		}
		let Some(operand) = bound_args.first().cloned() else {
			return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
		};
		return Ok(catalog_lookup::text_of(
			operand,
			catalog_lookup::integer(0),
			definitions
				.into_iter()
				.map(|(oid, definition)| (oid, catalog_lookup::integer(0), definition))
				.collect(),
		));
	}

	if fn_name == "pg_get_viewdef" && over_is_none && (1..=2).contains(&bound_args.len()) {
		let views = crate::catalog::relations::view_definitions(&catalog.constraint_tables());
		if views.is_empty() {
			return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
		}
		let Some(operand) = bound_args.first().cloned() else {
			return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
		};
		let is_text_arg = matches!(&operand, BoundExpr::Literal(BoundLiteral::String(_)))
			|| matches!(
				&operand,
				BoundExpr::Cast { target_type, .. }
					if target_type.eq_ignore_ascii_case("text")
						|| target_type.eq_ignore_ascii_case("varchar")
						|| target_type.eq_ignore_ascii_case("name")
			);
		let is_int_arg = matches!(
			&operand,
			BoundExpr::Literal(BoundLiteral::Integer(_) | BoundLiteral::Unsigned(_))
		) || matches!(
			&operand,
			BoundExpr::Cast { target_type, .. }
				if target_type.eq_ignore_ascii_case("oid")
					|| target_type.eq_ignore_ascii_case("regclass")
					|| target_type.eq_ignore_ascii_case("int4")
					|| target_type.eq_ignore_ascii_case("int8")
					|| target_type.eq_ignore_ascii_case("integer")
					|| target_type.eq_ignore_ascii_case("bigint")
		);
		let mut branches = Vec::new();
		for (oid, schema, local_name, def) in views {
			if !is_text_arg {
				branches.push((catalog_lookup::integer(oid), catalog_lookup::text(def.clone())));
			}
			if !is_int_arg {
				let quoted = format!("\"{}\"", local_name.replace('"', "\"\""));
				let mut forms = vec![
					local_name.clone(),
					quoted.clone(),
					format!("{schema}.{local_name}"),
					format!("{schema}.{quoted}"),
					format!("\"{schema}\".{local_name}"),
					format!("\"{schema}\".{quoted}"),
					oid.to_string(),
				];
				forms.dedup();
				for form in forms {
					branches.push((catalog_lookup::text(form), catalog_lookup::text(def.clone())));
				}
			}
		}
		return Ok(Some(BoundExpr::Case {
			operand: Some(Box::new(operand)),
			branches,
			else_expr: Some(Box::new(BoundExpr::Literal(BoundLiteral::Null))),
		}));
	}

	if fn_name == "pg_get_constraintdef" && over_is_none {
		// The definition is a property of the constraint the oid names, which only the
		// catalog knows: the call becomes a lookup over the constraints it lists, and
		// an oid that names none is NULL.
		let definitions =
			crate::catalog::relations::constraint_definitions(&catalog.constraint_tables());
		if definitions.is_empty() {
			return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
		}
		let mut args = bound_args.iter().cloned();
		let operand = args.next().ok_or_else(|| PlanError::FunctionArgumentCountMismatch {
			name: fn_name.to_owned(),
			expected: "at least 1".into(),
			got: 0,
		})?;
		return Ok(catalog_lookup::text_of(
			operand,
			catalog_lookup::integer(0),
			definitions
				.into_iter()
				.map(|(oid, definition)| (oid, catalog_lookup::integer(0), definition))
				.collect(),
		));
	}

	if matches!(fn_name, "obj_description" | "col_description")
		&& over_is_none
		&& let Some(lookup) = super::comment_lookup::bind(fn_name, bound_args, catalog)
	{
		// The comment is a property of the table or the column the oid or the name selects,
		// which only the catalog knows.
		return Ok(Some(lookup));
	}

	if fn_name == "has_table_privilege" && over_is_none && matches!(bound_args.len(), 2 | 3) {
		fn lit_str(e: &BoundExpr) -> Option<&str> {
			if let BoundExpr::Literal(BoundLiteral::String(s)) = e {
				Some(s.as_str())
			} else {
				None
			}
		}
		let parsed = if bound_args.len() == 2 {
			lit_str(&bound_args[0]).zip(lit_str(&bound_args[1])).map(|(t, p)| (None, t, p))
		} else {
			lit_str(&bound_args[0])
				.and_then(|u| lit_str(&bound_args[1]).map(|t| (u, t)))
				.and_then(|(u, t)| lit_str(&bound_args[2]).map(|p| (Some(u), t, p)))
		};
		if let Some((explicit_user, raw_table, raw_privs)) = parsed {
			let listed = catalog.constraint_tables();
			if let Some(principal) = catalog.current_principal() {
				let table = raw_table
					.trim()
					.rsplit('.')
					.next()
					.unwrap_or(raw_table)
					.trim_matches('"')
					.to_ascii_lowercase();
				let sec = catalog
					.table_security(None, &table)
					.or_else(|| {
						listed
							.iter()
							.find(|t| t.name.eq_ignore_ascii_case(&table))
							.map(|t| t.security.clone())
					})
					.unwrap_or_default();
				let (check_user, is_owner, is_editor, is_viewer) = match explicit_user {
					Some(u) => {
						let same = u.eq_ignore_ascii_case(&principal.user);
						(
							u,
							same && principal.is_owner,
							same && principal.is_editor,
							same && principal.is_viewer,
						)
					}
					None => (
						principal.user.as_str(),
						principal.is_owner,
						principal.is_editor,
						principal.is_viewer,
					),
				};
				let granted = raw_privs.split(',').any(|part| {
					let p = part.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
					sec.user_has_table_privilege(check_user, is_owner, is_editor, is_viewer, &p)
				});
				return Ok(Some(BoundExpr::Literal(BoundLiteral::Boolean(granted))));
			}
		} else {
			let user = if bound_args.len() == 2 {
				PrivilegeUser::Current
			} else {
				lit_str(&bound_args[0]).map_or(PrivilegeUser::Dynamic, PrivilegeUser::Named)
			};
			refuse_unanswerable_privilege_check(fn_name, catalog, user)?;
		}
	}

	if fn_name == "has_column_privilege" && over_is_none && matches!(bound_args.len(), 3 | 4) {
		fn lit_str(e: &BoundExpr) -> Option<&str> {
			if let BoundExpr::Literal(BoundLiteral::String(s)) = e {
				Some(s.as_str())
			} else {
				None
			}
		}
		let parsed = if bound_args.len() == 3 {
			lit_str(&bound_args[0])
				.and_then(|t| lit_str(&bound_args[1]).map(|c| (t, c)))
				.and_then(|(t, c)| lit_str(&bound_args[2]).map(|p| (None, t, c, p)))
		} else {
			lit_str(&bound_args[0])
				.and_then(|u| lit_str(&bound_args[1]).map(|t| (u, t)))
				.and_then(|(u, t)| lit_str(&bound_args[2]).map(|c| (u, t, c)))
				.and_then(|(u, t, c)| lit_str(&bound_args[3]).map(|p| (Some(u), t, c, p)))
		};
		if let Some((explicit_user, raw_table, raw_col, raw_privs)) = parsed {
			let listed = catalog.constraint_tables();
			if let Some(principal) = catalog.current_principal() {
				let table = raw_table
					.trim()
					.rsplit('.')
					.next()
					.unwrap_or(raw_table)
					.trim_matches('"')
					.to_ascii_lowercase();
				let col = raw_col.trim().trim_matches('"').to_ascii_lowercase();
				let sec = catalog
					.table_security(None, &table)
					.or_else(|| {
						listed
							.iter()
							.find(|t| t.name.eq_ignore_ascii_case(&table))
							.map(|t| t.security.clone())
					})
					.unwrap_or_default();
				let (check_user, is_owner, is_editor, is_viewer) = match explicit_user {
					Some(u) => {
						let same = u.eq_ignore_ascii_case(&principal.user);
						(
							u,
							same && principal.is_owner,
							same && principal.is_editor,
							same && principal.is_viewer,
						)
					}
					None => (
						principal.user.as_str(),
						principal.is_owner,
						principal.is_editor,
						principal.is_viewer,
					),
				};
				let granted = raw_privs.split(',').any(|part| {
					let p = part.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
					sec.user_has_column_privilege(
						check_user, is_owner, is_editor, is_viewer, &col, &p,
					)
				});
				return Ok(Some(BoundExpr::Literal(BoundLiteral::Boolean(granted))));
			}
		} else {
			let user = if bound_args.len() == 3 {
				PrivilegeUser::Current
			} else {
				lit_str(&bound_args[0]).map_or(PrivilegeUser::Dynamic, PrivilegeUser::Named)
			};
			refuse_unanswerable_privilege_check(fn_name, catalog, user)?;
		}
	}

	if fn_name == "pg_get_serial_sequence" && over_is_none && bound_args.len() == 2 {
		// The sequence is a property of a column the catalog lists, so the call becomes a
		// lookup over the serial columns: a table is named as the SQL text of its name,
		// qualified or not, quoted or not, or as its oid, and a column that no sequence
		// numbers is NULL. The sequence is named as `regclass` writes it.
		let serial = crate::catalog::relations::serial_columns(&catalog.constraint_tables());
		let (Some(table), Some(column)) = (bound_args.first(), bound_args.get(1)) else {
			return Ok(Some(BoundExpr::Literal(BoundLiteral::Null)));
		};
		let mut names: Vec<(BoundExpr, i64)> = Vec::new();
		let mut sequences = Vec::new();
		for serial in &serial {
			if !names.iter().any(|(_, oid)| *oid == serial.table_oid) {
				let quoted = format!("\"{}\"", serial.table.replace('"', "\"\""));
				let mut spelled = vec![
					serial.table.clone(),
					quoted.clone(),
					format!("{}.{}", serial.schema, serial.table),
					format!("{}.{quoted}", serial.schema),
					format!("\"{}\".{}", serial.schema, serial.table),
					format!("\"{}\".{quoted}", serial.schema),
					serial.table_oid.to_string(),
				];
				spelled.dedup();
				names.extend(
					spelled.into_iter().map(|name| (catalog_lookup::text(name), serial.table_oid)),
				);
			}
			let formatted_seq = match serial.sequence.split_once('.') {
				Some((s, n)) if !s.is_empty() && !n.is_empty() => format!(
					"{}.{}",
					crate::catalog::relations::quote_ident(s),
					crate::catalog::relations::quote_ident(n)
				),
				_ if serial.schema != "public" => format!(
					"{}.{}",
					crate::catalog::relations::quote_ident(&serial.schema),
					crate::catalog::relations::quote_ident(&serial.sequence)
				),
				_ => crate::catalog::relations::quote_ident(&serial.sequence),
			};
			sequences.push((
				serial.table_oid,
				catalog_lookup::text(serial.column.clone()),
				formatted_seq,
			));
		}
		return Ok(Some(
			catalog_lookup::text_of(
				catalog_lookup::oid_of(table.clone(), names),
				column.clone(),
				sequences,
			)
			.unwrap_or(BoundExpr::Literal(BoundLiteral::Null)),
		));
	}

	if matches!(fn_name, "nextval" | "currval" | "setval") && over_is_none && !bound_args.is_empty()
	{
		let seq_map = crate::catalog::relations::visible_to_engine_sequence_names(
			&catalog.constraint_tables(),
		);
		let bounds = sequence_bounds(catalog);
		if !seq_map.is_empty() || bounds.is_some() {
			let mut rewritten = Vec::with_capacity(bound_args.len() + 1);
			if seq_map.is_empty() {
				rewritten.push(bound_args[0].clone());
			} else {
				let mut resolve_args = Vec::with_capacity(1 + seq_map.len() * 2);
				resolve_args.push(bound_args[0].clone());
				for (visible, engine) in seq_map {
					resolve_args.push(catalog_lookup::text(visible));
					resolve_args.push(catalog_lookup::text(engine));
				}
				rewritten.push(BoundExpr::FunctionCall {
					name: "__sql_resolve_sequence".to_owned(),
					args: resolve_args,
					distinct: false,
				});
			}
			rewritten.extend_from_slice(&bound_args[1..]);
			rewritten.extend(bounds);
			return Ok(Some(BoundExpr::FunctionCall {
				name: fn_name.to_owned(),
				args: rewritten,
				distinct: false,
			}));
		}
	}
	if fn_name == "lastval"
		&& over_is_none
		&& bound_args.is_empty()
		&& let Some(bounds) = sequence_bounds(catalog)
	{
		return Ok(Some(BoundExpr::FunctionCall {
			name: fn_name.to_owned(),
			args: vec![bounds],
			distinct: false,
		}));
	}
	Ok(None)
}

/// The user a privilege function checks: the session's own, one named by a literal, or one named
/// by an expression only the run evaluates.
#[derive(Clone, Copy)]
enum PrivilegeUser<'a> {
	Current,
	Named(&'a str),
	Dynamic,
}

/// The privileges a table-level privilege function can name.
const TABLE_PRIVILEGES: [&str; 7] =
	["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"];

/// Refuse `has_table_privilege` or `has_column_privilege` (`fn_name`) whose table, column or
/// privilege is not a literal, unless every answer it could give is `true`.
///
/// A call over literals is answered at plan time from the table's grants. A call over anything
/// else reaches the lowering, which answers `true`: that is the answer only when the user it
/// checks holds every table privilege on every table the catalog lists (a table privilege
/// implies the privilege on each of its columns), and only a user the plan knows can be judged.
/// Without an authenticated principal there are no grants to enforce, and the call answers
/// `true`.
fn refuse_unanswerable_privilege_check(
	fn_name: &str,
	catalog: &dyn BinderCatalog,
	user: PrivilegeUser<'_>,
) -> Result<(), PlanError> {
	let Some(principal) = catalog.current_principal() else {
		return Ok(());
	};
	let refuse = || {
		Err(PlanError::UnsupportedExpression(format!(
			"{fn_name} with an argument that is not a literal: name the user, table, column and \
			 privilege as string literals"
		)))
	};
	let (check_user, is_owner, is_editor, is_viewer) = match user {
		PrivilegeUser::Dynamic => return refuse(),
		PrivilegeUser::Current => {
			(principal.user.as_str(), principal.is_owner, principal.is_editor, principal.is_viewer)
		}
		PrivilegeUser::Named(u) => {
			let same = u.eq_ignore_ascii_case(&principal.user);
			(
				u,
				same && principal.is_owner,
				same && principal.is_editor,
				same && principal.is_viewer,
			)
		}
	};
	let all_granted = catalog.constraint_tables().iter().all(|table| {
		let sec =
			catalog.table_security(None, &table.name).unwrap_or_else(|| table.security.clone());
		TABLE_PRIVILEGES
			.iter()
			.all(|p| sec.user_has_table_privilege(check_user, is_owner, is_editor, is_viewer, p))
	});
	if all_granted {
		Ok(())
	} else {
		refuse()
	}
}

/// The bounds of the sequences `CREATE SEQUENCE` defined whose values are bounded or count down: a
/// call `__sql_sequence_bounds(name, min, max, cycle, increment, ...)` naming each by its engine
/// name, which `nextval`, `currval`, `setval` and `lastval` carry as their last argument so their
/// lowering bounds the values of the sequence they name ([`crate::catalog::SEQUENCE_BOUNDS_FN`]).
/// `None` when every sequence counts up within `bigint`'s range from 1.
pub(crate) fn sequence_bounds(catalog: &dyn BinderCatalog) -> Option<BoundExpr> {
	let mut args = Vec::new();
	for seq in catalog.user_sequences() {
		if !seq.is_bounded() {
			continue;
		}
		args.push(catalog_lookup::text(seq.name));
		args.push(BoundExpr::Literal(BoundLiteral::Integer(seq.min_value)));
		args.push(BoundExpr::Literal(BoundLiteral::Integer(seq.max_value)));
		args.push(BoundExpr::Literal(BoundLiteral::Boolean(seq.cycle)));
		args.push(BoundExpr::Literal(BoundLiteral::Integer(seq.increment)));
	}
	(!args.is_empty()).then(|| BoundExpr::FunctionCall {
		name: crate::catalog::SEQUENCE_BOUNDS_FN.to_owned(),
		args,
		distinct: false,
	})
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
			..
		} => {
			let raw_name = name.parts.last().map(|s| s.as_str()).unwrap_or_default();
			if name.parts.len() == 1
				&& let Some(cte) = scope.get_cte(raw_name, policy).cloned()
			{
				if cte.query.targets.is_empty() {
					return Err(PlanError::UnsupportedStatement(format!(
						"WITH query \"{}\" does not have a RETURNING clause",
						cte.name
					)));
				}
				let exposed_name =
					alias.as_ref().map(|a| a.name.clone()).unwrap_or_else(|| cte.name.clone());

				let mut cte_query = cte.query;
				let alias_list = alias.as_ref().map(|a| a.columns.as_slice()).unwrap_or_default();
				// The names the rows of the CTE are held under, before the list renames them.
				let held: Vec<Option<String>> =
					cte_query.targets.iter().map(|target| target.alias.clone()).collect();
				name_derived_columns(&mut cte_query, &exposed_name, alias_list, policy)?;
				// The names the list gives, then the names of the columns it does not reach.
				let labels = cte.labels.map(|labels| {
					cte_query
						.targets
						.iter()
						.zip(labels)
						.enumerate()
						.map(|(index, (target, label))| match &target.alias {
							Some(alias) if index < alias_list.len() => alias.clone(),
							_ => label,
						})
						.collect()
				});

				let columns =
					if cte_query.targets.iter().any(crate::ir::BoundTarget::is_unlisted_wildcard) {
						None
					} else if !alias_list.is_empty() {
						derived_column_names(&cte_query)
					} else if !cte.columns.is_empty() {
						Some(cte.columns)
					} else {
						Some(
							cte_query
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
				scope.relations[relation_index].source_query = Some(Arc::from(cte_query.clone()));
				scope.relations[relation_index].labels = labels;

				let rows_from = cte.variable.map(|variable| HeldRows {
					variable,
					renames: held
						.into_iter()
						.zip(&cte_query.targets)
						.filter_map(|(held, target)| match (held, &target.alias) {
							(Some(held), Some(exposed)) if held != *exposed => {
								Some((held, exposed.clone()))
							}
							_ => None,
						})
						.collect(),
				});
				return Ok(BoundTableSource::Subquery {
					query: cte_query,
					relation_index,
					alias: exposed_name,
					rows_from,
				});
			}
			if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
				return Err(PlanError::UnsupportedStatement(
					"a column alias list on a table: the table's columns have no declared order"
						.into(),
				));
			}

			let (schema, table_name) = resolve_table_qualified_name(name, policy, Some(catalog))?;
			let alias_name = alias.as_ref().map(|a| a.name.clone());

			if let Some(sv) = catalog.sql_view(schema.as_deref(), &table_name)
				&& sv.virtual_view
			{
				thread_local! {
					static PG_VIEW_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
				}
				const MAX_VIEW_DEPTH: usize = 16;
				let depth = PG_VIEW_DEPTH.with(|d| d.get());
				if depth >= MAX_VIEW_DEPTH {
					return Err(PlanError::Custom(format!(
						"infinite recursion detected in rules for relation \"{table_name}\""
					)));
				}
				let exposed_name = alias_name.unwrap_or_else(|| {
					table_name.split_once('.').map_or(table_name.as_str(), |(_, r)| r).to_owned()
				});
				let parsed = surrealdb_pgsql::parse_statement(&sv.sql).map_err(|e| {
					PlanError::Custom(format!("failed to parse view \"{table_name}\": {e}"))
				})?;
				let surrealdb_pgsql::ast::stmt::Statement::Select(view_sel) = parsed else {
					return Err(PlanError::Custom(format!(
						"stored view \"{table_name}\" does not hold a SELECT query"
					)));
				};
				PG_VIEW_DEPTH.with(|d| d.set(depth + 1));
				let bound_res = bind_select(&view_sel, catalog, policy, None);
				PG_VIEW_DEPTH.with(|d| d.set(depth));
				let mut view_query = bound_res?;
				if !sv.columns.is_empty() {
					name_derived_columns(&mut view_query, &exposed_name, &sv.columns, policy)?;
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
					derived_column_names(&view_query)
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

			let relation_index =
				scope.register_relation(schema.clone(), &table_name, alias_name, catalog, policy);

			let exposed_name = scope.relations[relation_index].exposed_name.clone();
			let record_id_column = catalog.record_id_column(schema.as_deref(), &table_name);

			Ok(BoundTableSource::Table {
				schema,
				name: table_name.clone(),
				relation_index,
				alias: exposed_name,
				rows_from: None,
				record_id_column,
			})
		}
		TableRef::Function {
			lateral: _,
			function,
			alias,
			with_ordinality,
			..
		} => {
			let Expr::FunctionCall {
				name,
				distinct: false,
				filter: None,
				over: None,
				..
			} = function.as_ref()
			else {
				return Err(PlanError::UnsupportedExpression(
					"FROM requires a function without aggregate or window decorations".into(),
				));
			};
			// In PostgreSQL, function calls in FROM are implicitly LATERAL and may read columns
			// of preceding FROM items.
			let bound = bind_expr_refusing_aggregates(
				function,
				"functions in FROM",
				scope,
				catalog,
				policy,
			)?;
			let BoundExpr::FunctionCall {
				name: function_name,
				args,
				..
			} = &bound
			else {
				return Err(PlanError::UnsupportedExpression("non-scalar function in FROM".into()));
			};
			let definition = FunctionRegistry::lookup(function_name, policy.dialect)
				.ok_or_else(|| FunctionRegistry::unregistered(function_name, policy.dialect))?;
			let is_srf = is_from_set_returning(function_name);
			if !definition.is_scalar() && !is_srf {
				return Err(PlanError::UnsupportedStatement(
					"aggregate and window functions in FROM are unsupported".into(),
				));
			}
			let is_json_each = matches!(
				function_name.as_str(),
				"jsonb_each" | "json_each" | "jsonb_each_text" | "json_each_text"
			);
			let is_json_elements = matches!(
				function_name.as_str(),
				"jsonb_array_elements"
					| "json_array_elements"
					| "jsonb_array_elements_text"
					| "json_array_elements_text"
			);
			let default_name = name
				.parts
				.last()
				.cloned()
				.ok_or_else(|| PlanError::UndefinedFunction(String::new()))?;
			let exposed = alias
				.as_ref()
				.map(|alias| alias.name.clone())
				.unwrap_or_else(|| default_name.clone());
			let base_count = if is_json_each {
				2
			} else {
				1
			};
			let count = base_count + usize::from(*with_ordinality);
			let aliases = alias.as_ref().map(|alias| alias.columns.as_slice()).unwrap_or(&[]);
			if aliases.len() > count {
				return Err(PlanError::UnsupportedExpression(
					"too many column aliases for function in FROM".into(),
				));
			}
			let mut targets = Vec::with_capacity(count);
			let mut columns = Vec::with_capacity(count);
			if is_json_each {
				let key_name = aliases.first().cloned().unwrap_or_else(|| "key".into());
				let val_name = aliases.get(1).cloned().unwrap_or_else(|| "value".into());
				if key_name == val_name {
					return Err(PlanError::UnsupportedExpression(
						"duplicate function output names; use distinct aliases".into(),
					));
				}
				let keys_fn = if function_name.starts_with("jsonb_") {
					"jsonb_object_keys"
				} else {
					"json_object_keys"
				};
				targets.push(BoundTarget {
					expr: BoundExpr::FunctionCall {
						name: keys_fn.to_owned(),
						args: args.clone(),
						distinct: false,
					},
					alias: Some(key_name.clone()),
					is_wildcard: false,
					table_wildcard: None,
				});
				columns.push(key_name);
				targets.push(BoundTarget {
					expr: bound,
					alias: Some(val_name.clone()),
					is_wildcard: false,
					table_wildcard: None,
				});
				columns.push(val_name);
			} else {
				let first_name = aliases.first().cloned().unwrap_or_else(|| {
					if alias.is_none() && is_json_elements {
						"value".into()
					} else {
						exposed.clone()
					}
				});
				targets.push(BoundTarget {
					expr: bound,
					alias: Some(first_name.clone()),
					is_wildcard: false,
					table_wildcard: None,
				});
				columns.push(first_name);
			}
			if *with_ordinality {
				let ord_name =
					aliases.get(base_count).cloned().unwrap_or_else(|| "ordinality".into());
				if columns.contains(&ord_name) {
					return Err(PlanError::UnsupportedExpression(
						"duplicate function output names; use distinct aliases".into(),
					));
				}
				columns.push(ord_name.clone());
				let ord_expr = if is_srf {
					BoundExpr::Cast {
						expr: Box::new(BoundExpr::FunctionCall {
							name: crate::functions::ORDINALITY.to_owned(),
							args: Vec::new(),
							distinct: false,
						}),
						target_type: "bigint".to_owned(),
					}
				} else {
					// The ordinality of a scalar function's single row is `1::bigint`.
					BoundExpr::Cast {
						expr: Box::new(BoundExpr::Literal(BoundLiteral::Integer(1))),
						target_type: "bigint".to_owned(),
					}
				};
				targets.push(BoundTarget {
					expr: ord_expr,
					alias: Some(ord_name),
					is_wildcard: false,
					table_wildcard: None,
				});
			}
			let has_left = !scope.relations.is_empty();
			let query = BoundSelect {
				with: None,
				from: None,
				where_clause: None,
				targets: targets.clone(),
				group_by: Vec::new(),
				having: None,
				windows: Vec::new(),
				order_by: Vec::new(),
				aggregate_order: Vec::new(),
				limit: None,
				offset: None,
				distinct: None,
				set_op: None,
				group: None,
				for_update: false,
				user_tables: Vec::new(),
				user_types: crate::catalog::UserTypes::default(),
				user_schemas: Vec::new(),
				user_roles: Vec::new(),
				user_sequences: Vec::new(),
				other_databases: Vec::new(),
				database: None,
				hnsw_indexes: Vec::new(),
				carried: Vec::new(),
			};
			let relation_index =
				scope.register_subquery_with_columns(&exposed, Some(columns), policy);
			scope.relations[relation_index].source_query = Some(Arc::new(query.clone()));
			if has_left {
				Ok(BoundTableSource::Lateral {
					targets,
					relation_index,
					alias: exposed,
				})
			} else {
				Ok(BoundTableSource::Subquery {
					query: Box::new(query),
					relation_index,
					alias: exposed,
					rows_from: None,
				})
			}
		}
		TableRef::Subquery {
			lateral: true,
			query,
			alias,
			..
		} => bind_lateral(query, alias, scope, catalog, policy),
		TableRef::Subquery {
			lateral: false,
			query,
			alias,
			..
		} => {
			let sub_alias = alias.name.clone();
			let mut bound_sub = bind_select_before(
				query,
				catalog,
				policy,
				scope.parent.clone(),
				None,
				Some(scope.carried_list()),
			)?;
			name_derived_columns(&mut bound_sub, &sub_alias, &alias.columns, policy)?;
			let labels = key_derived_columns(&mut bound_sub, policy);
			let relation_index = if labels.is_some() || !alias.columns.is_empty() {
				scope.register_subquery_with_columns(
					&sub_alias,
					derived_column_names(&bound_sub),
					policy,
				)
			} else {
				scope.register_subquery(&sub_alias, policy)
			};
			scope.relations[relation_index].source_query = Some(Arc::new(bound_sub.clone()));
			scope.relations[relation_index].labels = labels;

			Ok(BoundTableSource::Subquery {
				query: Box::new(bound_sub),
				relation_index,
				alias: sub_alias,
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
					Some(JoinCondition::On(expr)) => {
						Some(BoundJoinCondition::On(bind_expr_refusing_aggregates(
							expr,
							"JOIN conditions",
							scope,
							catalog,
							policy,
						)?))
					}
					Some(JoinCondition::Using(cols)) => {
						Some(BoundJoinCondition::Using(cols.clone()))
					}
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
				JoinType::Full => BoundJoinType::Full,
				JoinType::Cross => BoundJoinType::Cross,
			};

			let bound_condition = match condition {
				Some(JoinCondition::On(expr)) => Some(BoundJoinCondition::On(
					bind_expr_refusing_aggregates(expr, "JOIN conditions", scope, catalog, policy)?,
				)),
				Some(JoinCondition::Using(cols)) => Some(BoundJoinCondition::Using(cols.clone())),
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
		TableRef::GraphTable {
			..
		}
		| TableRef::JsonTable(_) => Err(PlanError::UnsupportedStatement(
			"GraphTable / JsonTable in FROM not supported".into(),
		)),
	}
}

/// Whether `name` is a PostgreSQL set-returning function supported in a `FROM` clause.
fn is_from_set_returning(name: &str) -> bool {
	matches!(
		name,
		"unnest"
			| "generate_series"
			| "generate_subscripts"
			| "jsonb_array_elements"
			| "json_array_elements"
			| "jsonb_array_elements_text"
			| "json_array_elements_text"
			| "jsonb_object_keys"
			| "json_object_keys"
			| "jsonb_each"
			| "json_each"
			| "jsonb_each_text"
			| "json_each_text"
	)
}

/// Resolves a QualifiedName into (schema, table_name).
///
/// In PostgreSQL:
/// - `users` -> `(None, "users")`
/// - `public.users` -> `(Some("public"), "users")` (public schema elided to plain table name)
/// - `myschema.users` -> `(Some("myschema"), "myschema.users")` (namespaced table per D4)
pub fn resolve_table_qualified_name(
	name: &QualifiedName,
	policy: &DialectPolicy,
	catalog: Option<&dyn BinderCatalog>,
) -> Result<(Option<String>, String), PlanError> {
	let folded_parts: Vec<String> =
		name.parts.iter().map(|p| policy.fold_identifier(p).into_owned()).collect();
	crate::namespace::resolve_pgsql_table_name(&folded_parts, catalog)
}

/// Bind the `ORDER BY` inside the call of an aggregate and note it as the ordering the aggregates
/// of the query read their rows in, together with the aggregate's `FILTER` if it has one. Returns
/// the sort expressions, in the order the call gives them. Kept apart from [`bind_expr`] so that
/// its frame, which every nested expression pays for, stays small.
#[inline(never)]
fn bind_aggregate_order(
	call_order: &[surrealdb_pgsql::ast::expr::OrderByItem],
	filter: Option<&Expr>,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<Vec<BoundExpr>, PlanError> {
	let order = call_order
		.iter()
		.map(|item| {
			let expr = bind_expr(&item.expr, scope, catalog, policy)?;
			if expr.contains_window() {
				return Err(PlanError::WindowNotAllowed("aggregate ORDER BY".into()));
			}
			// The sort keys are evaluated against the rows the aggregate folds, where there is no
			// aggregate value to read.
			if expr.contains_aggregate() {
				return Err(PlanError::NestedAggregate);
			}
			Ok(bound_order(expr, item))
		})
		.collect::<Result<Vec<_>, PlanError>>()?;
	// The aggregate reads the sort keys only for the rows its FILTER keeps.
	let filter =
		filter.map(|cond| bind_filter_condition(cond, scope, catalog, policy)).transpose()?;
	// The condition is evaluated for the sort key and again for the aggregate's argument, so one
	// that may answer differently each time it is evaluated could keep a row for one and drop it
	// for the other.
	if filter.as_ref().is_some_and(crate::lower::window::may_be_volatile) {
		return Err(PlanError::UnsupportedExpression(
			"FILTER with a volatile condition or a subquery on an aggregate with ORDER BY in its \
			 call"
				.into(),
		));
	}
	// The query sorts its rows once for all of its ordered aggregates, so a key that may answer
	// differently each time it is evaluated would give every aggregate the same permutation,
	// where each aggregate evaluates its keys for itself.
	let repeated = !scope.aggregate_order().is_empty();
	let volatile = order.iter().any(|key| crate::lower::window::may_be_volatile(&key.expr));
	let keys = order.iter().map(|key| key.expr.clone()).collect();
	scope.note_aggregate_order(order, filter.as_ref())?;
	if repeated && volatile {
		return Err(PlanError::UnsupportedExpression(
			"more than one aggregate with a volatile ORDER BY (a volatile function or a subquery) in \
			 one query"
				.into(),
		));
	}
	Ok(keys)
}

/// Refuse an aggregate with `DISTINCT` whose `ORDER BY` names an expression that is not one of its
/// arguments, as PostgreSQL does with SQLSTATE 42P10. The aggregate keeps one row for each
/// distinct argument value, and an expression that is not an argument has no single value for it.
///
/// The expressions are compared as bound, which is as the query writes them and not by what they
/// are worth, so `x + 1` is not `1 + x`; qualification, letter case and parentheses do not show in
/// a bound expression, and [`same_expression`] looks through the other spellings of a cast type.
/// `args` are the bound arguments of the call, which carry the aggregate's `FILTER` as the `CASE`
/// that stands for it, and the keys are held against the argument inside it. Kept apart from
/// [`bind_expr`] for the same reason as [`bind_aggregate_order`].
#[inline(never)]
fn refuse_distinct_order_by_outside_arguments(
	keys: &[BoundExpr],
	args: &[BoundExpr],
	filtered: bool,
) -> Result<(), PlanError> {
	let arguments = unfiltered_arguments(args, filtered);
	if keys.iter().all(|key| arguments.iter().any(|arg| same_expression(key, arg))) {
		Ok(())
	} else {
		Err(PlanError::DistinctAggregateOrderByNotArgument)
	}
}

/// The arguments of an aggregate call as written: `args` are the bound arguments, which carry the
/// aggregate's `FILTER` as the `CASE` that stands for it when `filtered`, and the argument is the
/// value of the `CASE`.
fn unfiltered_arguments(args: &[BoundExpr], filtered: bool) -> Vec<&BoundExpr> {
	match args {
		[
			BoundExpr::Case {
				branches,
				..
			},
		] if filtered => branches.iter().map(|(_, arg)| arg).collect(),
		_ => args.iter().collect(),
	}
}

/// Note for the query how the rows of an aggregate are read, so that a volatile argument of an
/// aggregate without an `ORDER BY` is refused where PostgreSQL evaluates it for the rows in
/// another order than this engine does (see
/// [`QueryScope::volatile_aggregate_reads_unsorted_rows`]). Kept apart from [`bind_expr`] for the
/// same reason as [`bind_aggregate_order`].
#[inline(never)]
fn note_aggregate_read_order(
	scope: &QueryScope,
	keys: &[BoundExpr],
	args: &[BoundExpr],
	filtered: bool,
) {
	if !keys.is_empty() {
		scope.note_ordered_aggregate(presorted_by_postgres(keys, args, filtered));
	} else if args.iter().any(crate::lower::window::may_be_volatile) {
		scope.note_unordered_volatile_aggregate();
	}
}

/// Whether PostgreSQL gives the rows of an aggregate with an `ORDER BY` in its call to the
/// aggregation sorted, as it does where it can, so that the aggregates of the query evaluate their
/// arguments for the rows in that order. It cannot where a sort key may answer differently each
/// time it is evaluated, and it does not where the aggregate has a `FILTER` and an argument or a
/// sort key is anything but a column, as it would evaluate them for the rows the filter drops.
/// Then the aggregate sorts the values it has kept itself, and the rows are read in their own
/// order.
fn presorted_by_postgres(keys: &[BoundExpr], args: &[BoundExpr], filtered: bool) -> bool {
	if keys.iter().any(crate::lower::window::may_be_volatile) {
		return false;
	}
	if !filtered {
		return true;
	}
	let column = |expr: &BoundExpr| matches!(without_noop_cast(expr), BoundExpr::Column(_));
	keys.iter().all(column) && unfiltered_arguments(args, filtered).into_iter().all(column)
}

/// Whether two bound expressions are the same expression as PostgreSQL compares them for the
/// `ORDER BY` of an aggregate with `DISTINCT`: the same tree, where a cast to `int` and one to
/// `integer` are the same cast, a cast of a column to the type it is declared with is not a cast,
/// and two references to a column are the same when they may read the same column (an unqualified
/// column of tables without a schema is the column of each table that may hold it). Only the
/// casts that sit under an operator, a function call, a `CASE` or another cast are looked
/// through; any other expression is compared as it is bound.
fn same_expression(left: &BoundExpr, right: &BoundExpr) -> bool {
	match (without_noop_cast(left), without_noop_cast(right)) {
		(BoundExpr::Column(left_column), BoundExpr::Column(right_column)) => {
			left_column.is_compatible_with(right_column)
		}
		(
			BoundExpr::Cast {
				expr: left_expr,
				target_type: left_type,
			},
			BoundExpr::Cast {
				expr: right_expr,
				target_type: right_type,
			},
		) => {
			canonical_type_name(left_type) == canonical_type_name(right_type)
				&& same_expression(left_expr, right_expr)
		}
		(
			BoundExpr::Binary {
				left: left_left,
				op: left_op,
				right: left_right,
			},
			BoundExpr::Binary {
				left: right_left,
				op: right_op,
				right: right_right,
			},
		) => {
			left_op == right_op
				&& same_expression(left_left, right_left)
				&& same_expression(left_right, right_right)
		}
		(
			BoundExpr::Unary {
				op: left_op,
				expr: left_expr,
			},
			BoundExpr::Unary {
				op: right_op,
				expr: right_expr,
			},
		) => left_op == right_op && same_expression(left_expr, right_expr),
		(
			BoundExpr::FunctionCall {
				name: left_name,
				args: left_args,
				distinct: left_distinct,
			},
			BoundExpr::FunctionCall {
				name: right_name,
				args: right_args,
				distinct: right_distinct,
			},
		) => {
			left_name == right_name
				&& left_distinct == right_distinct
				&& same_expressions(left_args, right_args)
		}
		(
			BoundExpr::Case {
				operand: left_operand,
				branches: left_branches,
				else_expr: left_else,
			},
			BoundExpr::Case {
				operand: right_operand,
				branches: right_branches,
				else_expr: right_else,
			},
		) => {
			same_optional_expression(left_operand, right_operand)
				&& left_branches.len() == right_branches.len()
				&& left_branches
					.iter()
					.zip(right_branches)
					.all(|((lw, lt), (rw, rt))| same_expression(lw, rw) && same_expression(lt, rt))
				&& same_optional_expression(left_else, right_else)
		}
		(left, right) => left == right,
	}
}

/// The column a cast of it to its own declared type leaves as it is, as PostgreSQL builds no cast
/// of a value to the type it has; any other expression is returned as it is. Only the types that
/// take no modifier are looked at, as a cast to one of the others may change the modifier.
fn without_noop_cast(expr: &BoundExpr) -> &BoundExpr {
	if let BoundExpr::Cast {
		expr: inner,
		target_type,
	} = expr
		&& let BoundExpr::Column(column) = inner.as_ref()
		&& let Some(declared) = declared_type_name(column)
		&& matches!(
			declared.as_str(),
			"bool" | "int2" | "int4" | "int8" | "float4" | "float8" | "text"
		) && declared == canonical_type_name(target_type)
	{
		return inner;
	}
	expr
}

/// The name of the type a column is declared with, as [`canonical_type_name`] gives it: the
/// `SQL TYPE` of the column when it has one that takes no modifier or array dimension, else the
/// type the catalog describes it with.
fn declared_type_name(column: &crate::ir::BoundColumnRef) -> Option<String> {
	match &column.declared_sql {
		Some(declared) => (declared.modifiers().is_empty()
			&& declared.array_dimensions().is_empty())
		.then(|| canonical_type_name(declared.base())),
		None => column.declared_type.udt_name(),
	}
}

fn same_expressions(left: &[BoundExpr], right: &[BoundExpr]) -> bool {
	left.len() == right.len() && left.iter().zip(right).all(|(l, r)| same_expression(l, r))
}

fn same_optional_expression(left: &Option<Box<BoundExpr>>, right: &Option<Box<BoundExpr>>) -> bool {
	match (left, right) {
		(Some(l), Some(r)) => same_expression(l, r),
		(None, None) => true,
		(Some(_), None) | (None, Some(_)) => false,
	}
}

/// The name PostgreSQL knows a type by when it is written another way (`int`, `integer` and
/// `int4` are one type), in lower case; the name of a type with one spelling is returned as it
/// is. An array keeps its brackets and a type modifier its place, so that `numeric(10,2)` stays
/// apart from `numeric`.
fn canonical_type_name(name: &str) -> String {
	let lower = name.trim().to_ascii_lowercase();
	let (base, brackets) = match lower.find('[') {
		Some(at) => lower.split_at(at),
		None => (lower.as_str(), ""),
	};
	let base = base.trim();
	let base = base.strip_prefix("pg_catalog.").unwrap_or(base);
	let base = match base {
		"int" | "integer" => "int4",
		"bigint" => "int8",
		"smallint" => "int2",
		"real" => "float4",
		"double precision" | "float" => "float8",
		"decimal" => "numeric",
		"boolean" => "bool",
		"character varying" => "varchar",
		"character" | "char" => "bpchar",
		"bit varying" => "varbit",
		"timestamp without time zone" => "timestamp",
		"timestamp with time zone" => "timestamptz",
		"time without time zone" => "time",
		"time with time zone" => "timetz",
		other => other,
	};
	format!("{base}{brackets}")
}

/// Refuse the arguments of an aggregate with an `ORDER BY` and a `FILTER` or `DISTINCT` in its
/// call if one may answer differently each time it is evaluated, or holds a subquery, which may.
///
/// The query sorts its rows once, before its aggregates evaluate their arguments, so an argument
/// is evaluated for the rows in the order of the sort. PostgreSQL sorts the input rows of an
/// aggregate with an `ORDER BY` before it aggregates them, and evaluates the arguments in that
/// order, except for an aggregate with a `FILTER` or `DISTINCT`, which sorts for itself the
/// arguments it has evaluated for the rows in the order they were read. Only for those does a
/// volatile argument belong to other rows than it does here. Kept apart from [`bind_expr`] for the
/// same reason as [`bind_aggregate_order`].
#[inline(never)]
fn refuse_volatile_ordered_arguments(args: &[BoundExpr]) -> Result<(), PlanError> {
	if args.iter().any(crate::lower::window::may_be_volatile) {
		return Err(PlanError::UnsupportedExpression(
			"a volatile argument or a subquery in an aggregate with ORDER BY and FILTER or DISTINCT \
			 in its call"
				.into(),
		));
	}
	Ok(())
}

/// Bind the condition of an aggregate's `FILTER`, which is read for each row the aggregate would
/// fold, where there is no aggregate value to read. Kept apart from [`bind_expr`] for the same
/// reason as [`bind_aggregate_order`].
#[inline(never)]
fn bind_filter_condition(
	cond: &Expr,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	let bound = bind_expr_refusing_aggregates(cond, "FILTER", scope, catalog, policy)?;
	if bound.contains_aggregate() {
		return Err(PlanError::AggregateNotAllowed("FILTER".into()));
	}
	Ok(bound)
}

/// Bind an expression of a clause of the query where an aggregate call is not allowed (`place`
/// names it as PostgreSQL does), so that a call of an aggregate in it is refused before its sort
/// keys are bound and recorded for the query. A subquery in the expression has a scope of its
/// own and may hold aggregates. Kept apart from [`bind_expr`] for the same reason as
/// [`bind_aggregate_order`].
#[inline(never)]
fn bind_expr_refusing_aggregates(
	expr: &Expr,
	place: &'static str,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	let outer = scope.refuse_aggregates_in(Some(place));
	let bound = bind_expr(expr, scope, catalog, policy);
	scope.refuse_aggregates_in(outer);
	bound
}

/// Bind a PostgreSQL expression into BoundExpr.
pub fn bind_expr(
	expr: &Expr,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	match expr {
		Expr::Literal {
			lit,
			..
		} => match lit {
			PgLiteral::Integer(i) => Ok(BoundExpr::Literal(BoundLiteral::Integer(*i))),
			PgLiteral::Float(f) => Ok(BoundExpr::Literal(BoundLiteral::Float(*f))),
			PgLiteral::Numeric(text) => Ok(BoundExpr::Literal(BoundLiteral::Numeric(text.clone()))),
			PgLiteral::String(s) => Ok(BoundExpr::Literal(BoundLiteral::String(s.clone()))),
			PgLiteral::Boolean(b) => Ok(BoundExpr::Literal(BoundLiteral::Boolean(*b))),
			PgLiteral::Null => Ok(BoundExpr::Literal(BoundLiteral::Null)),
			_ => Ok(BoundExpr::Literal(BoundLiteral::Null)),
		},
		Expr::ColumnRef(col) => {
			let bound_col = scope.resolve_column(&col.fields, policy, catalog)?;
			Ok(BoundExpr::Column(bound_col))
		}
		Expr::Param {
			id,
			..
		} => {
			let idx = *id as usize;
			let name = surrealdb_types::positional_param_name(idx);
			Ok(BoundExpr::Param {
				index: idx,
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
				surrealdb_pgsql::ast::op::UnaryOperator::Not => BoundUnaryOp::Not,
				surrealdb_pgsql::ast::op::UnaryOperator::Plus => BoundUnaryOp::Positive,
				surrealdb_pgsql::ast::op::UnaryOperator::Minus => BoundUnaryOp::Negate,
				surrealdb_pgsql::ast::op::UnaryOperator::BitNot
				| surrealdb_pgsql::ast::op::UnaryOperator::Custom(_) => {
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
		} => bind_binary_op(left, op, right, scope, catalog, policy),
		Expr::FunctionCall {
			name,
			args,
			distinct,
			order_by: call_order,
			filter,
			over,
			..
		} => bind_function_call(
			FunctionCallParts {
				name,
				args,
				distinct: *distinct,
				order_by: call_order,
				filter,
				over,
			},
			scope,
			catalog,
			policy,
		),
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
				let mut cond = bind_expr(&when.when, scope, catalog, policy)?;
				if bound_operand.is_some() {
					cond = regtype_constant_as_oid(cond);
				}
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
		Expr::TypeCast {
			expr,
			data_type,
			..
		} => bind_type_cast(expr, data_type, scope, catalog, policy),
		Expr::Grouping {
			expr,
			..
		} => bind_expr(expr, scope, catalog, policy),
		// A field of a composite value, which a column of a composite type holds as an object.
		Expr::FieldSelect {
			expr,
			field,
			..
		} => Ok(BoundExpr::Access {
			base: Box::new(bind_expr(expr, scope, catalog, policy)?),
			field: field.clone(),
		}),
		Expr::IsDistinctFrom {
			left,
			right,
			negated,
			..
		} => {
			let l = bind_expr(left, scope, catalog, policy)?;
			let r = bind_expr(right, scope, catalog, policy)?;
			let op = if *negated {
				BoundBinaryOp::NullSafeEqual
			} else {
				BoundBinaryOp::DistinctFrom
			};
			Ok(BoundExpr::Binary {
				left: Box::new(l),
				op,
				right: Box::new(r),
			})
		}
		Expr::Subquery {
			subquery,
			..
		} => {
			let bound_subquery = bind_nested_select_boxed(subquery, scope, catalog, policy)?;
			// A wildcard stands for columns that are not known until the rows are read.
			let columns_known =
				!bound_subquery.targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some());
			if columns_known && bound_subquery.targets.len() != 1 {
				return Err(PlanError::SubqueryMustReturnOneColumn);
			}
			Ok(BoundExpr::ScalarSubquery(bound_subquery))
		}
		Expr::Exists {
			subquery,
			..
		} => {
			let bound_subquery = bind_nested_select_boxed(subquery, scope, catalog, policy)?;
			Ok(BoundExpr::Exists(bound_subquery))
		}
		Expr::InSubquery {
			expr,
			subquery,
			negated,
			..
		} => {
			let val = bind_expr(expr, scope, catalog, policy)?;
			let bound_subquery = bind_nested_select_boxed(subquery, scope, catalog, policy)?;
			Ok(BoundExpr::InSubquery {
				expr: Box::new(val),
				subquery: bound_subquery,
				negated: *negated,
			})
		}
		Expr::ArraySubquery {
			subquery,
			..
		} => {
			let bound_subquery = bind_nested_select_boxed(subquery, scope, catalog, policy)?;
			// As for a scalar subquery, a wildcard stands for columns not known until the rows
			// are read.
			let columns_known =
				!bound_subquery.targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some());
			if columns_known && bound_subquery.targets.len() != 1 {
				return Err(PlanError::SubqueryMustReturnOneColumn);
			}
			Ok(BoundExpr::ArraySubquery(bound_subquery))
		}
		Expr::QuantifiedArray {
			expr,
			op,
			quantifier,
			array,
			..
		} => bind_quantified_array(expr, op, *quantifier, array, scope, catalog, policy),
		Expr::Quantified {
			expr,
			op,
			quantifier,
			subquery,
			..
		} => bind_quantified(expr, op, *quantifier, subquery, scope, catalog, policy),
		Expr::Subscript {
			expr,
			index,
			..
		} => Ok(BoundExpr::FunctionCall {
			name: crate::functions::SUBSCRIPT.to_owned(),
			args: vec![
				bind_expr(expr, scope, catalog, policy)?,
				bind_expr(index, scope, catalog, policy)?,
			],
			distinct: false,
		}),
		Expr::Collate {
			expr: inner,
			collation,
			..
		} => bind_collate(inner, &collation.parts, scope, catalog, policy),
		Expr::AtTimeZone {
			expr: inner,
			zone,
			..
		} => Ok(BoundExpr::FunctionCall {
			name: crate::functions::AT_TIME_ZONE.to_owned(),
			args: vec![
				bind_expr(inner, scope, catalog, policy)?,
				bind_expr(zone, scope, catalog, policy)?,
			],
			distinct: false,
		}),
		Expr::ArrayConstructor {
			elements,
			..
		} => {
			let args = elements
				.iter()
				.map(|el| bind_expr(el, scope, catalog, policy))
				.collect::<Result<Vec<_>, _>>()?;
			Ok(BoundExpr::FunctionCall {
				name: crate::functions::ARRAY_CONSTRUCTOR.to_owned(),
				args,
				distinct: false,
			})
		}
		Expr::Slice {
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
		} => Err(PlanError::UnsupportedExpression(format!("{expr:?}"))),
	}
}

/// A comparison quantified over a subquery, `x op ANY (SELECT ...)`. Out of line from
/// [`bind_expr`], whose frame every level of a nested expression holds, so that frame does not
/// carry this arm's temporaries.
#[inline(never)]
fn bind_quantified(
	expr: &Expr,
	op: &surrealdb_pgsql::BinaryOperator,
	quantifier: surrealdb_pgsql::Quantifier,
	subquery: &surrealdb_pgsql::ast::stmt::SelectStmt,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	use surrealdb_pgsql::Quantifier;
	use surrealdb_pgsql::ast::op::BinaryOperator;

	let val = bind_expr(expr, scope, catalog, policy)?;
	let bound_subquery =
		bind_nested_select(subquery, catalog, policy, Some(Arc::new(scope.clone())))?;

	match (op, quantifier) {
		(BinaryOperator::Eq, Quantifier::Any | Quantifier::Some) => Ok(BoundExpr::InSubquery {
			expr: Box::new(val),
			subquery: Box::new(bound_subquery),
			negated: false,
		}),
		(BinaryOperator::NotEq, Quantifier::All) => Ok(BoundExpr::InSubquery {
			expr: Box::new(val),
			subquery: Box::new(bound_subquery),
			negated: true,
		}),
		_ => {
			let bound_op = match op {
				BinaryOperator::Lt => BoundBinaryOp::LessThan,
				BinaryOperator::LtEq => BoundBinaryOp::LessThanEqual,
				BinaryOperator::Gt => BoundBinaryOp::GreaterThan,
				BinaryOperator::GtEq => BoundBinaryOp::GreaterThanEqual,
				BinaryOperator::Eq => BoundBinaryOp::Equal,
				BinaryOperator::NotEq => BoundBinaryOp::NotEqual,
				BinaryOperator::Add
				| BinaryOperator::Sub
				| BinaryOperator::Mul
				| BinaryOperator::Div
				| BinaryOperator::Mod
				| BinaryOperator::Exp
				| BinaryOperator::BitAnd
				| BinaryOperator::BitOr
				| BinaryOperator::BitXor
				| BinaryOperator::ShiftLeft
				| BinaryOperator::ShiftRight
				| BinaryOperator::And
				| BinaryOperator::Or
				| BinaryOperator::Concat
				| BinaryOperator::Like
				| BinaryOperator::NotLike
				| BinaryOperator::ILike
				| BinaryOperator::NotILike
				| BinaryOperator::SimilarTo
				| BinaryOperator::NotSimilarTo
				| BinaryOperator::RegexMatch
				| BinaryOperator::RegexMatchCi
				| BinaryOperator::RegexNotMatch
				| BinaryOperator::RegexNotMatchCi
				| BinaryOperator::Arrow
				| BinaryOperator::LongArrow
				| BinaryOperator::HashArrow
				| BinaryOperator::HashLongArrow
				| BinaryOperator::Contains
				| BinaryOperator::ContainedBy
				| BinaryOperator::JsonKeyExists
				| BinaryOperator::JsonAnyKeyExists
				| BinaryOperator::JsonAllKeysExist
				| BinaryOperator::Custom(_) => {
					return Err(PlanError::UnsupportedExpression(format!("Quantified op {op:?}")));
				}
			};
			let agg_fn = match (op, quantifier) {
				(BinaryOperator::Gt | BinaryOperator::GtEq, Quantifier::Any | Quantifier::Some) => {
					"min"
				}
				(BinaryOperator::Gt | BinaryOperator::GtEq, Quantifier::All) => "max",
				(BinaryOperator::Lt | BinaryOperator::LtEq, Quantifier::Any | Quantifier::Some) => {
					"max"
				}
				(BinaryOperator::Lt | BinaryOperator::LtEq, Quantifier::All) => "min",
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
					right: Box::new(BoundExpr::ScalarSubquery(Box::new(transformed_subquery))),
				})
			} else {
				Err(PlanError::UnsupportedExpression(
					"Quantified subquery must return exactly 1 column".into(),
				))
			}
		}
	}
}

/// A comparison quantified over an array, `x op ANY (array)`. Out of line from [`bind_expr`], whose
/// frame every level of a nested expression holds, so that frame does not carry this arm's
/// temporaries.
#[inline(never)]
fn bind_quantified_array(
	expr: &Expr,
	op: &surrealdb_pgsql::BinaryOperator,
	quantifier: surrealdb_pgsql::Quantifier,
	array: &Expr,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	use surrealdb_pgsql::Quantifier;
	use surrealdb_pgsql::ast::op::BinaryOperator;

	let (BinaryOperator::Eq | BinaryOperator::NotEq) = op else {
		return Err(PlanError::UnsupportedExpression(format!("{op:?} {quantifier:?} (array)")));
	};
	let equal = *op == BinaryOperator::Eq;
	// The comparison and the quantifier are the two literal arguments of the internal
	// function the lowering reads three-valued.
	Ok(BoundExpr::FunctionCall {
		name: crate::functions::QUANTIFIED_ARRAY.to_owned(),
		args: vec![
			bind_expr(expr, scope, catalog, policy)?,
			bind_expr(array, scope, catalog, policy)?,
			BoundExpr::Literal(BoundLiteral::Boolean(equal)),
			BoundExpr::Literal(BoundLiteral::Boolean(matches!(quantifier, Quantifier::All))),
		],
		distinct: false,
	})
}

/// The attributes of the composite type `data_type` names, each paired with the value of `expr`
/// at its position, when `expr` is a row constructor (`ROW(...)` or `(a, b, ...)`) and the type
/// is a composite type of `catalog`. A row of another number of values than the type has
/// attributes is refused.
pub(crate) fn composite_row<'e>(
	expr: &'e Expr,
	data_type: &surrealdb_pgsql::ast::expr::TypeName,
	catalog: &dyn BinderCatalog,
) -> Result<Option<Vec<(String, &'e Expr)>>, PlanError> {
	let mut inner = expr;
	while let Expr::Grouping {
		expr,
		..
	} = inner
	{
		inner = expr;
	}
	let Expr::Row {
		fields,
		..
	} = inner
	else {
		return Ok(None);
	};
	if !data_type.array_bounds.is_empty() || data_type.name.parts.len() > 2 {
		return Ok(None);
	}
	let Some(name) = data_type.name.parts.last() else {
		return Ok(None);
	};
	let engine = crate::type_name::engine_type_name(name);
	let Some(composite) =
		catalog.composite_type(&engine).or_else(|| catalog.composite_type(&engine.to_lowercase()))
	else {
		return Ok(None);
	};
	if fields.len() != composite.fields.len() {
		return Err(PlanError::DataException(format!(
			"cannot cast a row of {} values to the type {} of {} attributes",
			fields.len(),
			crate::type_name::pg_type_name(&composite.name),
			composite.fields.len()
		)));
	}
	Ok(Some(composite.fields.into_iter().map(|(field, _)| field).zip(fields.iter()).collect()))
}

/// A cast, `expr::type` or `CAST(expr AS type)`. Out of line from [`bind_expr`], whose frame every
/// level of a nested expression holds, so that frame does not carry this arm's temporaries.
#[inline(never)]
fn bind_type_cast(
	expr: &Expr,
	data_type: &surrealdb_pgsql::ast::expr::TypeName,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	if let Some(fields) = composite_row(expr, data_type, catalog)? {
		// The object of the composite value: each attribute named, with the value at its position.
		let mut args = Vec::with_capacity(fields.len() * 2);
		for (name, value) in fields {
			args.push(BoundExpr::Literal(BoundLiteral::String(name)));
			args.push(bind_expr(value, scope, catalog, policy)?);
		}
		return Ok(BoundExpr::FunctionCall {
			name: "json_build_object".to_owned(),
			args,
			distinct: false,
		});
	}
	let val = bind_expr(expr, scope, catalog, policy)?;
	let mut target_type = data_type.name.parts.join(".");
	if data_type.name.parts.last().is_some_and(|name| name.eq_ignore_ascii_case("vector")) {
		if !data_type.array_bounds.is_empty() {
			return Err(PlanError::UnsupportedExpression("a cast to an array of vector".into()));
		}
		target_type = "vector".to_string();
		if data_type.modifiers.len() > 1 {
			return Err(PlanError::InvalidParameterValue(
				"type modifier is not allowed for type \"vector\"".into(),
			));
		}
		if let Some(dimensions) = data_type.modifiers.first() {
			let dimensions = dimensions.parse::<i64>().map_err(|_| {
				PlanError::InvalidParameterValue(format!(
					"invalid type modifier for type vector: {dimensions}"
				))
			})?;
			target_type = format!("vector({})", crate::vector::check_dimensions(dimensions)?);
		}
	} else {
		// A `numeric` keeps its precision and scale, which choose a `decimal` or a `bigdecimal`.
		// An array of them is cast as the array, whose elements the modifiers do not change.
		let numeric = data_type.name.parts.last().is_some_and(|name| {
			matches!(name.to_ascii_lowercase().as_str(), "numeric" | "decimal" | "dec")
		});
		if numeric && !data_type.modifiers.is_empty() && data_type.array_bounds.is_empty() {
			target_type = format!("{target_type}({})", data_type.modifiers.join(","));
		}
		// An interval keeps its field qualifier and its precision, written as the declared type
		// (`interval hour`, `interval day to second(3)`, `interval(2)`), which the cast truncates
		// and rounds to. An array of intervals is a cast to `interval[]`.
		if let [name] = data_type.name.parts.as_slice() {
			let qualified = name.strip_prefix("interval ").is_some_and(|fields| {
				surrealdb_pgsql::ast::expr::INTERVAL_FIELD_QUALIFIERS.contains(&fields)
			});
			if qualified || name.eq_ignore_ascii_case("interval") {
				target_type = if !data_type.array_bounds.is_empty() {
					"interval".to_string()
				} else if data_type.modifiers.is_empty() {
					name.to_ascii_lowercase()
				} else {
					format!("{}({})", name.to_ascii_lowercase(), data_type.modifiers.join(","))
				};
			}
		}
		for _ in &data_type.array_bounds {
			target_type.push_str("[]");
		}
	}
	// A type that is none of the built-in ones but an enum of the database is the enum.
	// A built-in type is never asked of the catalog, which keeps the ordinary cast from
	// reading the database's enum types.
	let is_builtin = crate::SqlType::from_name(&target_type) != crate::SqlType::Unknown
		|| !matches!(
			crate::lower::expr::cast_kind(&target_type, SqlDialect::Postgres),
			surrealdb_expr::expr::Kind::Any
		);
	let enum_name = (data_type.name.parts.len() <= 2 && !is_builtin)
		.then(|| data_type.name.parts.last())
		.flatten()
		.map(|name| crate::type_name::engine_type_name(name))
		.filter(|name| catalog.enum_type(name).is_some());
	if let Some(name) = enum_name {
		target_type = format!("enum:{name}");
		for _ in &data_type.array_bounds {
			target_type.push_str("[]");
		}
	}
	if target_type.eq_ignore_ascii_case("regnamespace")
		|| target_type.eq_ignore_ascii_case("pg_catalog.regnamespace")
	{
		let visible_tables = catalog.constraint_tables();
		let types = crate::catalog::UserTypes {
			enums: catalog.enum_types(),
			domains: catalog.domain_types(),
			composites: catalog.composite_types(),
		};
		let declared_schemas = catalog.schemas();
		let user_sequences = catalog.user_sequences();
		let entries = crate::catalog::system::namespace_oid_entries(
			&visible_tables,
			&types,
			&declared_schemas,
			&user_sequences,
		);
		let mut names: Vec<(BoundExpr, i64)> = Vec::with_capacity(entries.len() * 3);
		for (nsp, oid) in entries {
			names.push((catalog_lookup::text(nsp.clone()), oid));
			names.push((catalog_lookup::text(format!("\"{nsp}\"")), oid));
			names.push((catalog_lookup::integer(oid), oid));
		}
		return Ok(catalog_lookup::oid_of(val, names));
	}
	if target_type.eq_ignore_ascii_case("regtype") {
		let enums = catalog.enum_types();
		if !enums.is_empty() && !matches!(val, BoundExpr::Literal(_)) {
			// An oid that names an enum type reads as the type's name.
			let branches = enums
				.iter()
				.flat_map(|ty| {
					[
						(
							BoundExpr::Literal(BoundLiteral::Integer(i64::from(
								crate::descriptor::enum_type_oid(ty.id),
							))),
							BoundExpr::Literal(BoundLiteral::String(
								crate::type_name::pg_type_name(&ty.name).into_owned(),
							)),
						),
						(
							BoundExpr::Literal(BoundLiteral::Integer(i64::from(
								crate::descriptor::enum_array_type_oid(ty.id),
							))),
							BoundExpr::Literal(BoundLiteral::String(format!(
								"{}[]",
								crate::type_name::pg_type_name(&ty.name)
							))),
						),
					]
				})
				.collect();
			return Ok(BoundExpr::Case {
				operand: Some(Box::new(val.clone())),
				branches,
				else_expr: Some(Box::new(BoundExpr::Cast {
					expr: Box::new(val),
					target_type,
				})),
			});
		}
	}
	Ok(BoundExpr::Cast {
		expr: Box::new(val),
		target_type,
	})
}

/// The parts of a function call expression that [`bind_function_call`] binds.
#[derive(Clone, Copy)]
struct FunctionCallParts<'a> {
	name: &'a QualifiedName,
	args: &'a [Expr],
	distinct: bool,
	order_by: &'a [surrealdb_pgsql::ast::expr::OrderByItem],
	filter: &'a Option<Box<Expr>>,
	over: &'a Option<Box<surrealdb_pgsql::ast::expr::WindowSpec>>,
}

/// A function, aggregate or window call. Out of line from [`bind_expr`], whose frame every level of
/// a nested expression holds, so that frame does not carry this arm's temporaries.
#[inline(never)]
fn bind_function_call(
	call: FunctionCallParts<'_>,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	let FunctionCallParts {
		name,
		args,
		distinct,
		order_by: call_order,
		filter,
		over,
	} = call;
	let fn_name = if name.parts.len() == 2 && name.parts[0].eq_ignore_ascii_case("pg_catalog") {
		name.parts[1].to_ascii_lowercase()
	} else {
		name.parts.last().map(|s| s.to_ascii_lowercase()).unwrap_or_default()
	};
	let func_def = FunctionRegistry::lookup(&fn_name, SqlDialect::Postgres)
		.ok_or_else(|| FunctionRegistry::unregistered(&fn_name, SqlDialect::Postgres))?;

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
	{
		return Err(PlanError::FunctionArgumentCountMismatch {
			name: fn_name.clone(),
			expected: format!("at most {}", max_args),
			got: args.len(),
		});
	}

	// An ORDER BY inside the call orders the rows an aggregate folds; no other function folds
	// rows. An aggregate used as a window function has no such rows to order.
	if !call_order.is_empty() && func_def.kind != SqlFunctionKind::Aggregate {
		return Err(PlanError::OrderByOnNonAggregate(fn_name.clone()));
	}
	if !call_order.is_empty() && over.is_some() {
		return Err(PlanError::UnsupportedExpression(
			"aggregate ORDER BY is not implemented for window functions".into(),
		));
	}
	if over.is_none() && func_def.kind == SqlFunctionKind::Window {
		return Err(PlanError::WindowFunctionWithoutOver(fn_name.clone()));
	}
	if over.is_some() && func_def.kind == SqlFunctionKind::Scalar {
		return Err(PlanError::WindowNotAllowed(format!("scalar function '{fn_name}'")));
	}
	if over.is_none()
		&& func_def.kind == SqlFunctionKind::Aggregate
		&& let Some(place) = scope.aggregates_refused_in()
	{
		return Err(PlanError::AggregateNotAllowed(place.into()));
	}
	let order_keys = if call_order.is_empty() {
		Vec::new()
	} else {
		bind_aggregate_order(call_order, filter.as_deref(), scope, catalog, policy)?
	};
	// A FILTER applies to the rows an aggregate folds; no other function folds rows.
	if filter.is_some() && func_def.kind != SqlFunctionKind::Aggregate {
		return Err(PlanError::UnsupportedExpression(if over.is_some() {
			format!("FILTER on the non-aggregate window function {fn_name}")
		} else {
			format!("FILTER on {fn_name}, which is not an aggregate function")
		}));
	}

	let bound_args = if let Some(cond) = filter {
		let bound_cond = bind_filter_condition(cond, scope, catalog, policy)?;
		if fn_name == "count"
			&& (args.is_empty()
				|| (args.len() == 1
					&& matches!(&args[0], Expr::ColumnRef(col) if col.fields.len() == 1 && col.fields[0] == "*")))
		{
			// COUNT(*) FILTER (WHERE cond) -> count(CASE WHEN cond THEN 1 ELSE NULL END)
			vec![BoundExpr::Case {
				operand: None,
				branches: vec![(bound_cond, BoundExpr::Literal(BoundLiteral::Integer(1)))],
				else_expr: Some(Box::new(BoundExpr::Literal(BoundLiteral::Null))),
			}]
		} else if args.len() == 1
			&& matches!(fn_name.as_str(), "array_agg" | "json_agg" | "jsonb_agg")
		{
			// These keep the NULLs the rewrite below would leave for every filtered row.
			return Err(PlanError::UnsupportedExpression(format!(
				"FILTER (WHERE ...) on {}",
				fn_name.to_uppercase()
			)));
		} else if args.len() == 1 {
			let bound_arg = bind_expr(&args[0], scope, catalog, policy)?;
			// AGG(arg) FILTER (WHERE cond) -> agg(CASE WHEN cond THEN arg ELSE NULL END)
			vec![BoundExpr::Case {
				operand: None,
				branches: vec![(bound_cond, bound_arg)],
				else_expr: Some(Box::new(BoundExpr::Literal(BoundLiteral::Null))),
			}]
		} else {
			return Err(PlanError::UnsupportedExpression(
				"FILTER (WHERE ...) only supported on single-argument aggregates".into(),
			));
		}
	} else if fn_name == "count"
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
	} else if fn_name == "count"
		&& distinct
		&& over.is_none()
		&& args.len() == 1
		&& let Expr::Row {
			fields,
			..
		} = &args[0]
		&& !fields.is_empty()
	{
		fields
			.iter()
			.map(|f| bind_expr(f, scope, catalog, policy))
			.collect::<Result<Vec<_>, _>>()?
	} else {
		args.iter().map(|a| bind_expr(a, scope, catalog, policy)).collect::<Result<Vec<_>, _>>()?
	};

	let bound_args = if crate::vector::is_distance_function(&fn_name) || fn_name == "inner_product"
	{
		bound_args.into_iter().map(vector_operand).collect()
	} else {
		bound_args
	};
	// `lower()` and `upper()` of a range give its bounds rather than its text in another case.
	let bound_args = if matches!(fn_name.as_str(), "lower" | "upper") {
		bound_args.into_iter().map(range_alternatives_as_range).collect()
	} else {
		bound_args
	};
	let fn_name = match (fn_name.as_str(), bound_args.as_slice()) {
		("lower", [arg]) if crate::lower::expr::is_range(arg) => {
			crate::functions::RANGE_LOWER.to_owned()
		}
		("upper", [arg]) if crate::lower::expr::is_range(arg) => {
			crate::functions::RANGE_UPPER.to_owned()
		}
		_ => fn_name,
	};
	if distinct && !order_keys.is_empty() {
		refuse_distinct_order_by_outside_arguments(&order_keys, &bound_args, filter.is_some())?;
	}
	if !call_order.is_empty() && (filter.is_some() || distinct) {
		refuse_volatile_ordered_arguments(&bound_args)?;
	}
	if over.is_none() && func_def.kind == SqlFunctionKind::Aggregate {
		note_aggregate_read_order(scope, &order_keys, &bound_args, filter.is_some());
	}
	if let Some(call) = bind_catalog_function(&fn_name, over.is_none(), &bound_args, catalog)? {
		return Ok(call);
	}

	if let Some(spec) = over {
		if bound_args.iter().any(|a| a.contains_window()) {
			return Err(PlanError::WindowNotAllowed("window function arguments".into()));
		}
		let bound_spec = bind_window_spec(spec, scope, catalog, policy)?;
		Ok(BoundExpr::WindowFunction {
			name: fn_name,
			args: bound_args,
			distinct,
			spec: bound_spec,
		})
	} else {
		if crate::functions::FunctionRegistry::is_bound_aggregate(&fn_name) {
			if bound_args.iter().any(|a| a.contains_window()) {
				return Err(PlanError::WindowNotAllowed("aggregate function calls".into()));
			}
			if bound_args.iter().any(|a| a.contains_aggregate()) {
				return Err(PlanError::NestedAggregate);
			}
		}
		Ok(BoundExpr::FunctionCall {
			name: fn_name,
			args: bound_args,
			distinct,
		})
	}
}

/// `expr` with each untyped alternative cast to the range type it resolves to, when `expr` is a
/// `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` or `CASE` one of whose results is a range: a
/// string literal, `NULL` or parameter among its results is read as a value of that range type,
/// as PostgreSQL resolves the results to a common type. Any other `expr` is returned as it is.
fn range_alternatives_as_range(expr: BoundExpr) -> BoundExpr {
	if crate::lower::expr::range_type(&expr).is_none() {
		return expr;
	}
	if let BoundExpr::FunctionCall {
		name,
		args,
		distinct,
	} = expr
	{
		let range = args.iter().find(|arg| crate::lower::expr::is_range(arg)).cloned();
		let args = match range {
			Some(range) => args.into_iter().map(|arg| range_literal_as(&range, arg)).collect(),
			None => args,
		};
		return BoundExpr::FunctionCall {
			name,
			args,
			distinct,
		};
	}
	if let BoundExpr::Case {
		operand,
		branches,
		else_expr,
	} = expr
	{
		let range = branches
			.iter()
			.map(|(_, result)| result)
			.chain(else_expr.as_deref())
			.find(|result| crate::lower::expr::is_range(result))
			.cloned();
		let Some(range) = range else {
			return BoundExpr::Case {
				operand,
				branches,
				else_expr,
			};
		};
		return BoundExpr::Case {
			operand,
			branches: branches
				.into_iter()
				.map(|(condition, result)| (condition, range_literal_as(&range, result)))
				.collect(),
			else_expr: else_expr.map(|result| Box::new(range_literal_as(&range, *result))),
		};
	}
	expr
}

/// `expr` with each untyped alternative cast to the network type it resolves to, when `expr` is a
/// `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` or `CASE` whose results are networks: a string
/// literal or parameter among its results is read as a value of that network type, as PostgreSQL
/// resolves the results to a common type. Any other `expr` is returned as it is.
pub(crate) fn network_alternatives_as_network(expr: BoundExpr) -> BoundExpr {
	let Some(target) = crate::lower::network_rank::network_type_name(&expr) else {
		return expr;
	};
	let cast = |result: BoundExpr| {
		if matches!(result, BoundExpr::Literal(BoundLiteral::String(_)) | BoundExpr::Param { .. }) {
			BoundExpr::Cast {
				expr: Box::new(result),
				target_type: target.to_owned(),
			}
		} else {
			result
		}
	};
	if let BoundExpr::FunctionCall {
		name,
		args,
		distinct,
	} = expr
	{
		let args = if matches!(name.as_str(), "coalesce" | "nullif" | "greatest" | "least") {
			args.into_iter().map(cast).collect()
		} else {
			args
		};
		return BoundExpr::FunctionCall {
			name,
			args,
			distinct,
		};
	}
	if let BoundExpr::Case {
		operand,
		branches,
		else_expr,
	} = expr
	{
		return BoundExpr::Case {
			operand,
			branches: branches
				.into_iter()
				.map(|(condition, result)| (condition, cast(result)))
				.collect(),
			else_expr: else_expr.map(|result| Box::new(cast(*result))),
		};
	}
	expr
}

/// `operand` cast to the range type of `range` when it is a string literal, `NULL` or a parameter
/// and `range` is a range, as PostgreSQL infers an untyped literal or parameter opposite a range
/// operand; `operand` itself otherwise. The cast also gives a parameter its type to describe.
fn range_literal_as(range: &BoundExpr, operand: BoundExpr) -> BoundExpr {
	if !matches!(
		operand,
		BoundExpr::Literal(BoundLiteral::String(_) | BoundLiteral::Null) | BoundExpr::Param { .. }
	) {
		return operand;
	}
	let Some(target_type) = crate::lower::expr::range_type(range).and_then(|ty| ty.name()) else {
		return operand;
	};
	BoundExpr::Cast {
		expr: Box::new(operand),
		target_type,
	}
}

/// `left || right` when an operand is an array, as the call PostgreSQL resolves the operator to
/// (see [`crate::array_concat`]); `None` when no operand is an array, where `||` joins text. A
/// parameter the client left open beside an array is typed by the call.
fn array_concatenation(
	left: &BoundExpr,
	right: &BoundExpr,
	catalog: &dyn BinderCatalog,
) -> Result<Option<BoundExpr>, PlanError> {
	let operands =
		(containment::concat_operand(left, catalog), containment::concat_operand(right, catalog));
	Ok(crate::array_concat::resolve(operands.0, operands.1)?.map(|function| {
		BoundExpr::FunctionCall {
			name: function.function().to_owned(),
			args: vec![left.clone(), right.clone()],
			distinct: false,
		}
	}))
}

/// A binary operator applied to two operands. Out of line from [`bind_expr`], whose frame every
/// level of a nested expression holds, so that frame does not carry this arm's temporaries.
#[inline(never)]
fn bind_binary_op(
	left: &Expr,
	op: &surrealdb_pgsql::BinaryOperator,
	right: &Expr,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	if let Some(pairs) = super::row_comparison::expand(left, op, right)? {
		return bind_expr(&pairs, scope, catalog, policy);
	}
	let l = bind_expr(left, scope, catalog, policy)?;
	let r = bind_expr(right, scope, catalog, policy)?;
	if let surrealdb_pgsql::ast::op::BinaryOperator::Custom(custom) = op
		&& let Some(metric) = crate::vector::VectorMetric::from_operator(custom)
	{
		return Ok(BoundExpr::Binary {
			left: Box::new(vector_operand(l)),
			op: BoundBinaryOp::VectorDistance(metric),
			right: Box::new(vector_operand(r)),
		});
	}
	let containment_op = if matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::Contains) {
		Some(containment::ContainmentOp::Contains)
	} else if matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy) {
		Some(containment::ContainmentOp::ContainedBy)
	} else if matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::Custom(custom) if custom == "&&")
	{
		Some(containment::ContainmentOp::Overlaps)
	} else {
		None
	};
	let containment = containment_op
		.map(|containment_op| containment::resolve(containment_op, &l, &r, catalog))
		.transpose()?;
	let range_call = |name: &str, args: Vec<BoundExpr>| BoundExpr::FunctionCall {
		name: name.to_owned(),
		args,
		distinct: false,
	};
	let overlaps =
		matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::Custom(custom) if custom == "&&");
	// A string literal opposite a range is read as a range of the same type, for each range
	// operator.
	let (l, r) = (range_alternatives_as_range(l), range_alternatives_as_range(r));
	let (l, r) = (network_alternatives_as_network(l), network_alternatives_as_network(r));
	let (l, r) = if overlaps
		|| matches!(
			op,
			surrealdb_pgsql::ast::op::BinaryOperator::Contains
				| surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy
		) {
		let coerced_l = range_literal_as(&r, l.clone());
		let r = range_literal_as(&l, r);
		(coerced_l, r)
	} else {
		(l, r)
	};
	// The range operators apply between two ranges of one type; PostgreSQL has no operator
	// between ranges of different element types, nor for the other overloads of `&&`.
	let both_ranges = matches!(
		(crate::lower::expr::range_type(&l), crate::lower::expr::range_type(&r)),
		(Some(left), Some(right)) if left == right
	);
	if overlaps && both_ranges {
		return Ok(range_call(crate::functions::RANGE_OVERLAPS, vec![l, r]));
	}
	if both_ranges && matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::Contains) {
		return Ok(range_call(crate::functions::RANGE_CONTAINS, vec![l, r]));
	}
	if both_ranges && matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy) {
		return Ok(range_call(crate::functions::RANGE_CONTAINS, vec![r, l]));
	}
	if matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::Concat)
		&& let Some(call) = array_concatenation(&l, &r, catalog)?
	{
		return Ok(call);
	}
	let bound_op = match op {
		surrealdb_pgsql::ast::op::BinaryOperator::Add => BoundBinaryOp::Add,
		surrealdb_pgsql::ast::op::BinaryOperator::Sub => BoundBinaryOp::Subtract,
		surrealdb_pgsql::ast::op::BinaryOperator::Mul => BoundBinaryOp::Multiply,
		surrealdb_pgsql::ast::op::BinaryOperator::Div => BoundBinaryOp::Divide,
		surrealdb_pgsql::ast::op::BinaryOperator::Mod => BoundBinaryOp::Remainder,
		surrealdb_pgsql::ast::op::BinaryOperator::Eq => BoundBinaryOp::Equal,
		surrealdb_pgsql::ast::op::BinaryOperator::NotEq => BoundBinaryOp::NotEqual,
		surrealdb_pgsql::ast::op::BinaryOperator::Lt => BoundBinaryOp::LessThan,
		surrealdb_pgsql::ast::op::BinaryOperator::LtEq => BoundBinaryOp::LessThanEqual,
		surrealdb_pgsql::ast::op::BinaryOperator::Gt => BoundBinaryOp::GreaterThan,
		surrealdb_pgsql::ast::op::BinaryOperator::GtEq => BoundBinaryOp::GreaterThanEqual,
		surrealdb_pgsql::ast::op::BinaryOperator::And => BoundBinaryOp::And,
		surrealdb_pgsql::ast::op::BinaryOperator::Or => BoundBinaryOp::Or,
		surrealdb_pgsql::ast::op::BinaryOperator::Concat => BoundBinaryOp::Concat,
		surrealdb_pgsql::ast::op::BinaryOperator::Like => BoundBinaryOp::Like,
		surrealdb_pgsql::ast::op::BinaryOperator::NotLike => {
			return Ok(BoundExpr::Unary {
				op: BoundUnaryOp::Not,
				expr: Box::new(BoundExpr::Binary {
					left: Box::new(l),
					op: BoundBinaryOp::Like,
					right: Box::new(r),
				}),
			});
		}
		surrealdb_pgsql::ast::op::BinaryOperator::ILike => BoundBinaryOp::ILike,
		surrealdb_pgsql::ast::op::BinaryOperator::NotILike => {
			return Ok(BoundExpr::Unary {
				op: BoundUnaryOp::Not,
				expr: Box::new(BoundExpr::Binary {
					left: Box::new(l),
					op: BoundBinaryOp::ILike,
					right: Box::new(r),
				}),
			});
		}
		surrealdb_pgsql::ast::op::BinaryOperator::RegexMatch => BoundBinaryOp::Regexp,
		surrealdb_pgsql::ast::op::BinaryOperator::RegexMatchCi => BoundBinaryOp::RegexpCi,
		surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatch => {
			return Ok(BoundExpr::Unary {
				op: BoundUnaryOp::Not,
				expr: Box::new(BoundExpr::Binary {
					left: Box::new(l),
					op: BoundBinaryOp::Regexp,
					right: Box::new(r),
				}),
			});
		}
		surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatchCi => {
			return Ok(BoundExpr::Unary {
				op: BoundUnaryOp::Not,
				expr: Box::new(BoundExpr::Binary {
					left: Box::new(l),
					op: BoundBinaryOp::RegexpCi,
					right: Box::new(r),
				}),
			});
		}
		surrealdb_pgsql::ast::op::BinaryOperator::Exp => BoundBinaryOp::Power,
		surrealdb_pgsql::ast::op::BinaryOperator::Arrow => BoundBinaryOp::JsonExtract,
		surrealdb_pgsql::ast::op::BinaryOperator::LongArrow => BoundBinaryOp::JsonExtractText,
		surrealdb_pgsql::ast::op::BinaryOperator::HashArrow => BoundBinaryOp::JsonPathExtract,
		surrealdb_pgsql::ast::op::BinaryOperator::HashLongArrow => {
			BoundBinaryOp::JsonPathExtractText
		}
		surrealdb_pgsql::ast::op::BinaryOperator::JsonKeyExists => BoundBinaryOp::JsonKeyExists,
		surrealdb_pgsql::ast::op::BinaryOperator::JsonAnyKeyExists => {
			BoundBinaryOp::JsonAnyKeyExists
		}
		surrealdb_pgsql::ast::op::BinaryOperator::JsonAllKeysExist => {
			BoundBinaryOp::JsonAllKeysExist
		}
		surrealdb_pgsql::ast::op::BinaryOperator::Contains
			if containment == Some(containment::Containment::Array) =>
		{
			BoundBinaryOp::ArrayContains
		}
		surrealdb_pgsql::ast::op::BinaryOperator::Contains => BoundBinaryOp::JsonContains,
		surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy
			if containment == Some(containment::Containment::Array) =>
		{
			BoundBinaryOp::ArrayContainedBy
		}
		// `a <@ b` is `b @> a`.
		surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy => {
			return Ok(BoundExpr::Binary {
				left: Box::new(r),
				op: BoundBinaryOp::JsonContains,
				right: Box::new(l),
			});
		}
		surrealdb_pgsql::ast::op::BinaryOperator::Custom(custom)
			if custom == "&&" && containment == Some(containment::Containment::Array) =>
		{
			BoundBinaryOp::ArrayOverlaps
		}
		surrealdb_pgsql::ast::op::BinaryOperator::BitAnd => {
			return Ok(BoundExpr::FunctionCall {
				name: crate::functions::BIT_AND.to_owned(),
				args: vec![l, r],
				distinct: false,
			});
		}
		surrealdb_pgsql::ast::op::BinaryOperator::BitOr
		| surrealdb_pgsql::ast::op::BinaryOperator::BitXor
		| surrealdb_pgsql::ast::op::BinaryOperator::ShiftLeft
		| surrealdb_pgsql::ast::op::BinaryOperator::ShiftRight
		| surrealdb_pgsql::ast::op::BinaryOperator::SimilarTo
		| surrealdb_pgsql::ast::op::BinaryOperator::NotSimilarTo
		| surrealdb_pgsql::ast::op::BinaryOperator::Custom(_) => {
			return Err(PlanError::UnsupportedExpression(format!("Binary op {op:?}")));
		}
	};
	let (l, r) = coerce_comparison_operands(bound_op, l, r, catalog);
	Ok(BoundExpr::Binary {
		left: Box::new(l),
		op: bound_op,
		right: Box::new(r),
	})
}

fn select_contains_table_reference(stmt: &SelectStmt, table_name: &str) -> bool {
	for from in &stmt.from {
		if table_ref_contains(from, table_name) {
			return true;
		}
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
		} => name.parts.last().map(|s| s == table_name).unwrap_or(false),
		TableRef::Subquery {
			query,
			..
		} => select_contains_table_reference(query, table_name),
		TableRef::Join {
			left,
			right,
			..
		} => table_ref_contains(left, table_name) || table_ref_contains(right, table_name),
		TableRef::Function {
			..
		}
		| TableRef::GraphTable {
			..
		}
		| TableRef::JsonTable(_) => false,
	}
}

fn bind_window_spec(
	spec: &surrealdb_pgsql::ast::expr::WindowSpec,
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
				let direction = match item.direction {
					Some(OrderDirection::Desc) => BoundOrderDirection::Desc,
					_ => BoundOrderDirection::Asc,
				};
				let nulls_first = match item.nulls {
					Some(NullsOrder::First) => true,
					Some(NullsOrder::Last) => false,
					None => match direction {
						BoundOrderDirection::Asc => false, // PG ASC NULLS LAST
						BoundOrderDirection::Desc => true, // PG DESC NULLS FIRST
					},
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
			surrealdb_pgsql::ast::expr::WindowFrameUnits::Rows => BoundWindowFrameUnits::Rows,
			surrealdb_pgsql::ast::expr::WindowFrameUnits::Range => BoundWindowFrameUnits::Range,
			surrealdb_pgsql::ast::expr::WindowFrameUnits::Groups => BoundWindowFrameUnits::Groups,
		};
		let start = match &f.start {
			surrealdb_pgsql::ast::expr::WindowFrameBound::CurrentRow => {
				BoundWindowFrameBound::CurrentRow
			}
			surrealdb_pgsql::ast::expr::WindowFrameBound::UnboundedPreceding => {
				BoundWindowFrameBound::UnboundedPreceding
			}
			surrealdb_pgsql::ast::expr::WindowFrameBound::UnboundedFollowing => {
				BoundWindowFrameBound::UnboundedFollowing
			}
			surrealdb_pgsql::ast::expr::WindowFrameBound::Preceding(e) => {
				let bound = bind_expr(e, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed(
						"window frame bound expression".into(),
					));
				}
				BoundWindowFrameBound::Preceding(Box::new(bound))
			}
			surrealdb_pgsql::ast::expr::WindowFrameBound::Following(e) => {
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
			Some(surrealdb_pgsql::ast::expr::WindowFrameBound::CurrentRow) => {
				Some(BoundWindowFrameBound::CurrentRow)
			}
			Some(surrealdb_pgsql::ast::expr::WindowFrameBound::UnboundedPreceding) => {
				Some(BoundWindowFrameBound::UnboundedPreceding)
			}
			Some(surrealdb_pgsql::ast::expr::WindowFrameBound::UnboundedFollowing) => {
				Some(BoundWindowFrameBound::UnboundedFollowing)
			}
			Some(surrealdb_pgsql::ast::expr::WindowFrameBound::Preceding(e)) => {
				let bound = bind_expr(e, scope, catalog, policy)?;
				if bound.contains_window() {
					return Err(PlanError::WindowNotAllowed(
						"window frame bound expression".into(),
					));
				}
				Some(BoundWindowFrameBound::Preceding(Box::new(bound)))
			}
			Some(surrealdb_pgsql::ast::expr::WindowFrameBound::Following(e)) => {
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
			surrealdb_pgsql::ast::expr::WindowFrameExclusion::CurrentRow => {
				BoundWindowFrameExclusion::CurrentRow
			}
			surrealdb_pgsql::ast::expr::WindowFrameExclusion::Group => {
				BoundWindowFrameExclusion::Group
			}
			surrealdb_pgsql::ast::expr::WindowFrameExclusion::Ties => {
				BoundWindowFrameExclusion::Ties
			}
			surrealdb_pgsql::ast::expr::WindowFrameExclusion::NoOthers => {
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

/// An operand of a vector function: a text literal, which PostgreSQL types as the `vector` the
/// function takes, is cast to one.
fn vector_operand(operand: BoundExpr) -> BoundExpr {
	if matches!(operand, BoundExpr::Literal(BoundLiteral::String(_))) {
		BoundExpr::Cast {
			expr: Box::new(operand),
			target_type: "vector".to_string(),
		}
	} else {
		operand
	}
}

/// The integer a text stands for when it meets an `oid` column, as the text of an `oid` constant
/// is read.
fn oid_literal(text: &str) -> Option<BoundExpr> {
	text.trim()
		.parse::<u32>()
		.ok()
		.map(|oid| BoundExpr::Literal(BoundLiteral::Integer(i64::from(oid))))
}

fn is_regclass(target_type: &str) -> bool {
	target_type.eq_ignore_ascii_case("regclass")
		|| target_type.eq_ignore_ascii_case("pg_catalog.regclass")
}

/// A `regclass` cast read as the oid it names, for a comparison with a column of oids: the name of
/// a user table, written as its SQL text qualified or not and quoted or not, or the oid itself as
/// text, answers with the oid `pg_class` lists for the table. A name that is none of them is the
/// cast's own value, which matches no oid.
fn regclass_as_oid(cast: BoundExpr, catalog: &dyn BinderCatalog) -> BoundExpr {
	let BoundExpr::Cast {
		expr,
		..
	} = cast
	else {
		return cast;
	};
	let names: Vec<(BoundExpr, i64)> = catalog
		.constraint_tables()
		.iter()
		.enumerate()
		.flat_map(|(i, table)| {
			let oid = crate::catalog::relations::oid_of_table(i);
			let quoted = format!("\"{}\"", table.name.replace('"', "\"\""));
			let schema = table.schema.as_deref().unwrap_or("public");
			[
				table.name.clone(),
				quoted.clone(),
				format!("{schema}.{}", table.name),
				format!("{schema}.{quoted}"),
				oid.to_string(),
			]
			.map(|name| (catalog_lookup::text(name), oid))
		})
		.collect();
	if names.is_empty() {
		return BoundExpr::Literal(BoundLiteral::Null);
	}
	catalog_lookup::oid_of(*expr, names)
}

/// The operands of a comparison, with a text that meets an `oid` column read as the oid and a
/// `regclass` cast that meets one read as the oid of the table it names. Kept out of
/// [`bind_expr`] so that its frame stays small for deeply nested expressions.
#[inline(never)]
fn coerce_comparison_operands(
	op: BoundBinaryOp,
	l: BoundExpr,
	r: BoundExpr,
	catalog: &dyn BinderCatalog,
) -> (BoundExpr, BoundExpr) {
	if !matches!(op, BoundBinaryOp::Equal | BoundBinaryOp::NotEqual) {
		return (l, r);
	}
	match (&l, &r) {
		(BoundExpr::Column(col), BoundExpr::Literal(BoundLiteral::String(text)))
			if col.declared_type == crate::SqlType::Oid =>
		{
			let r = oid_literal(text).unwrap_or(r);
			(l, r)
		}
		(BoundExpr::Literal(BoundLiteral::String(text)), BoundExpr::Column(col))
			if col.declared_type == crate::SqlType::Oid =>
		{
			let l = oid_literal(text).unwrap_or(l);
			(l, r)
		}
		(
			BoundExpr::Column(_),
			BoundExpr::Cast {
				target_type,
				..
			},
		) if is_regclass(target_type) => (l, regclass_as_oid(r, catalog)),
		(
			BoundExpr::Cast {
				target_type,
				..
			},
			BoundExpr::Column(_),
		) if is_regclass(target_type) => (regclass_as_oid(l, catalog), r),
		_ => (l, r),
	}
}

#[inline(never)]
fn bind_collate(
	inner: &Expr,
	parts: &[String],
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	let Some(id) = crate::collation::resolve_pg_collation_id(parts) else {
		return Err(unsupported_collation(parts));
	};
	let bound = bind_expr(inner, scope, catalog, policy)?;
	Ok(BoundExpr::Collate {
		expr: Box::new(bound),
		collation: id,
	})
}

#[inline(never)]
fn unsupported_collation(parts: &[String]) -> PlanError {
	PlanError::UnsupportedExpression(format!(
		"COLLATE {}: unsupported collation; supported collations are default, C, POSIX, C.UTF-8, \
		 ucs_basic, und-x-icu, en-US-x-icu, en_US.UTF-8, und-u-ks-level1, and und-u-ks-level2",
		parts.join(".")
	))
}
