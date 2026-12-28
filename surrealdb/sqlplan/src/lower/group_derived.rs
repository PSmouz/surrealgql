//! Selected expressions an aggregation computes from the values it groups by.
//!
//! A select list of a grouped query may hold, besides the group keys and aggregates, an expression
//! over the keys (`upper(name)` under `GROUP BY name`) or a column of the table whose `id` is
//! grouped by (`name` under `GROUP BY id`). Each has one value for every row of a group. The
//! engine reads a selected expression that is not a group key as a collection of the values the
//! rows of the group give it, so such an expression is grouped by as well: it adds no group, since
//! it is the same for every row of one, and the engine then reads it as a key.

use surrealdb_expr::expr::logical::{LogicalExpr, LogicalFields};

use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundExpr, BoundTarget};
use crate::lower::expr::bound_expr_contains_aggregate;
use crate::lower::id_key::id_column;
use crate::lower::link::lower_stored;
use crate::lower::window::may_be_volatile;

/// `group`, the lowered keys of an aggregation, followed by the lowering of the expressions
/// [`derived_group_keys`] gives for `targets`, which `fields` reads as it selects them: a `SELECT
/// VALUE` has one expression to group by, which stands for every derived one.
pub(crate) fn with_derived_group_keys(
	mut group: Vec<LogicalExpr>,
	targets: &[BoundTarget],
	group_by: &[BoundExpr],
	fields: &LogicalFields,
	policy: &DialectPolicy,
) -> Result<Vec<LogicalExpr>, PlanError> {
	let derived = derived_group_keys(targets, group_by);
	match fields {
		LogicalFields::Select(_) => {
			for expr in derived {
				group.push(lower_stored(expr, policy)?);
			}
		}
		LogicalFields::Value {
			expr,
			..
		} => {
			if !derived.is_empty() {
				group.push(expr.clone());
			}
		}
	}
	Ok(group)
}

/// The expressions of `targets` to group by besides `group_by`, each once.
///
/// A target is one when it is not a key of `group_by` already and has one value for every row of a
/// group (see [`within_group`]), reads a column of the rows, and is no aggregate, window,
/// subquery or volatile expression, none of which has one value to be grouped by.
pub(crate) fn derived_group_keys<'a>(
	targets: &'a [BoundTarget],
	group_by: &[BoundExpr],
) -> Vec<&'a BoundExpr> {
	let mut derived: Vec<&BoundExpr> = Vec::new();
	for target in targets {
		let expr = &target.expr;
		if target.is_wildcard
			|| target.table_wildcard.is_some()
			|| expr.contains_window()
			|| bound_expr_contains_aggregate(expr)
			|| may_be_volatile(expr)
			|| group_by.iter().any(|key| key.is_compatible_with(expr))
			|| derived.iter().any(|seen| seen.is_compatible_with(expr))
		{
			continue;
		}
		if within_group(expr, group_by) == Some(true) {
			derived.push(expr);
		}
	}
	derived
}

/// How `expr` varies over the rows of a group of an aggregation grouped by `keys`: `None` when it
/// may differ between them, otherwise whether it reads a column of the rows.
///
/// An expression is the same for every row of a group when it is a key or is built from keys,
/// literals and parameters, or reads a column of a table whose `id` is a key, or of an outer
/// query's row.
///
/// A key fixes the expression that reads the columns it reads, and no other: in a join of tables
/// that do not list their columns an unqualified `v` is the `v` of the first of them that holds
/// one, so `ja.v` is not fixed by `GROUP BY v`, though it may be the value the key takes.
fn within_group(expr: &BoundExpr, keys: &[BoundExpr]) -> Option<bool> {
	if keys.iter().any(|key| key == expr) {
		return Some(true);
	}
	let all = |exprs: &[&BoundExpr]| -> Option<bool> {
		let mut reads = false;
		for expr in exprs {
			reads |= within_group(expr, keys)?;
		}
		Some(reads)
	};
	match expr {
		BoundExpr::Literal(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => Some(false),
		BoundExpr::Column(column) => {
			if column.correlation_depth > 0 {
				Some(false)
			} else if is_dependent_on_a_key(column, keys) {
				Some(true)
			} else {
				None
			}
		}
		BoundExpr::Access {
			base,
			..
		} => within_group(base, keys),
		BoundExpr::Binary {
			left,
			right,
			..
		} => all(&[left, right]),
		BoundExpr::Unary {
			expr,
			..
		}
		| BoundExpr::Collate {
			expr,
			..
		}
		| BoundExpr::Cast {
			expr,
			..
		}
		| BoundExpr::IsNull {
			expr,
			..
		} => within_group(expr, keys),
		BoundExpr::FunctionCall {
			args,
			..
		} => all(&args.iter().collect::<Vec<_>>()),
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			let mut parts: Vec<&BoundExpr> = operand.as_deref().into_iter().collect();
			for (when, then) in branches {
				parts.push(when);
				parts.push(then);
			}
			parts.extend(else_expr.as_deref());
			all(&parts)
		}
		BoundExpr::Between {
			expr,
			low,
			high,
			..
		} => all(&[expr, low, high]),
		BoundExpr::InList {
			expr,
			list,
			..
		} => {
			let mut parts: Vec<&BoundExpr> = vec![expr];
			parts.extend(list);
			all(&parts)
		}
		BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		} => None,
	}
}

/// Whether `column` is a column of the table whose `id` is one of `keys`: the `id` of a base table
/// is its primary key, which fixes every other column of the row.
fn is_dependent_on_a_key(column: &crate::ir::BoundColumnRef, keys: &[BoundExpr]) -> bool {
	column.also_in.is_empty()
		&& keys.iter().filter_map(id_column).any(|(key, _)| {
			key.correlation_depth == 0
				&& key.also_in.is_empty()
				&& key.relation_index == column.relation_index
				&& key.relation_name == column.relation_name
		})
}
