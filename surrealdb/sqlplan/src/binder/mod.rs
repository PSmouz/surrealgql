//! SQL statement and expression binders.

mod catalog_lookup;
mod comment_lookup;
pub(crate) mod containment;
#[cfg(test)]
mod containment_tests;
pub mod cte_write;
pub mod mysql;
pub mod pgsql;
mod row_comparison;
mod set_group;

use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundDistinct, BoundExpr, BoundSelect, BoundWindowSpec};

/// Rename the leading target aliases of `query` to `new_names` (as for a derived table or CTE
/// column list `(SELECT ...) AS v(a, b)`), rewriting any inner `ORDER BY`, `GROUP BY`, `HAVING`,
/// or `DISTINCT ON` references that bound against the old target aliases so they keep resolving
/// after the projection is renamed.
pub(crate) fn rename_target_aliases(
	query: &mut BoundSelect,
	new_names: &[String],
	policy: &DialectPolicy,
) {
	if new_names.is_empty() {
		return;
	}
	let can_substitute = query.set_op.is_none() && query.group_by.is_empty();
	let mut rewrites: Vec<(String, String, Option<BoundExpr>)> = Vec::new();
	for (target, new_name) in query.targets.iter().zip(new_names) {
		let old_alias = if let Some(alias) = &target.alias {
			Some(alias.as_str())
		} else if let BoundExpr::Column(col) = &target.expr
			&& col.column != "*"
		{
			Some(col.column.as_str())
		} else {
			None
		};
		if let Some(old) = old_alias
			&& !policy.idents_match(old, new_name)
		{
			let direct = (can_substitute
				&& matches!(target.expr, BoundExpr::Column(_))
				&& !target.expr.contains_aggregate()
				&& !target.expr.contains_window())
			.then(|| target.expr.clone());
			rewrites.push((old.to_owned(), new_name.clone(), direct));
		}
	}
	if !rewrites.is_empty() {
		for order in &mut query.order_by {
			rewrite_target_alias_refs(&mut order.expr, &rewrites, policy);
		}
		for group_expr in &mut query.group_by {
			rewrite_target_alias_refs(group_expr, &rewrites, policy);
		}
		if let Some(having) = &mut query.having {
			rewrite_target_alias_refs(having, &rewrites, policy);
		}
		if let Some(BoundDistinct::On(exprs)) = &mut query.distinct {
			for expr in exprs {
				rewrite_target_alias_refs(expr, &rewrites, policy);
			}
		}
	}
	for (target, new_name) in query.targets.iter_mut().zip(new_names) {
		target.alias = Some(new_name.clone());
	}
}

fn rewrite_target_alias_refs(
	expr: &mut BoundExpr,
	rewrites: &[(String, String, Option<BoundExpr>)],
	policy: &DialectPolicy,
) {
	match expr {
		BoundExpr::Column(col) => {
			if col.relation_index == 0
				&& col.relation_name.is_empty()
				&& col.correlation_depth == 0
				&& let Some((_, new_name, direct)) =
					rewrites.iter().find(|(old, _, _)| policy.idents_match(&col.column, old))
			{
				if let Some(replacement) = direct {
					*expr = replacement.clone();
				} else {
					col.column = new_name.clone();
				}
			}
		}
		BoundExpr::Access {
			base,
			..
		}
		| BoundExpr::Unary {
			expr: base,
			..
		}
		| BoundExpr::IsNull {
			expr: base,
			..
		}
		| BoundExpr::Cast {
			expr: base,
			..
		}
		| BoundExpr::Collate {
			expr: base,
			..
		} => rewrite_target_alias_refs(base, rewrites, policy),
		BoundExpr::Binary {
			left,
			right,
			..
		} => {
			rewrite_target_alias_refs(left, rewrites, policy);
			rewrite_target_alias_refs(right, rewrites, policy);
		}
		BoundExpr::FunctionCall {
			args,
			..
		} => {
			for arg in args {
				rewrite_target_alias_refs(arg, rewrites, policy);
			}
		}
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			if let Some(op) = operand {
				rewrite_target_alias_refs(op, rewrites, policy);
			}
			for (cond, res) in branches {
				rewrite_target_alias_refs(cond, rewrites, policy);
				rewrite_target_alias_refs(res, rewrites, policy);
			}
			if let Some(el) = else_expr {
				rewrite_target_alias_refs(el, rewrites, policy);
			}
		}
		BoundExpr::Between {
			expr: inner,
			low,
			high,
			..
		} => {
			rewrite_target_alias_refs(inner, rewrites, policy);
			rewrite_target_alias_refs(low, rewrites, policy);
			rewrite_target_alias_refs(high, rewrites, policy);
		}
		BoundExpr::InList {
			expr: inner,
			list,
			..
		} => {
			rewrite_target_alias_refs(inner, rewrites, policy);
			for item in list {
				rewrite_target_alias_refs(item, rewrites, policy);
			}
		}
		BoundExpr::InSubquery {
			expr: inner,
			..
		} => rewrite_target_alias_refs(inner, rewrites, policy),
		BoundExpr::WindowFunction {
			args,
			spec,
			..
		} => {
			for arg in args {
				rewrite_target_alias_refs(arg, rewrites, policy);
			}
			for p in &mut spec.partition_by {
				rewrite_target_alias_refs(p, rewrites, policy);
			}
			for o in &mut spec.order_by {
				rewrite_target_alias_refs(&mut o.expr, rewrites, policy);
			}
		}
		BoundExpr::Literal(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => {}
	}
}

/// Refuse a window `spec` that changes what the window it refers to (`base`, named `name`)
/// declares: it may add an ORDER BY only to a window that has none, and may not add a PARTITION BY
/// or copy a window that has a frame. A reference that adds nothing reads the window as it is.
pub(crate) fn check_inherited_window(
	name: &str,
	base: &BoundWindowSpec,
	adds_partition: bool,
	adds_order: bool,
	adds_frame: bool,
) -> Result<(), PlanError> {
	if adds_partition {
		return Err(PlanError::WindowPartitionOverride(name.to_string()));
	}
	if adds_order && !base.order_by.is_empty() {
		return Err(PlanError::WindowOrderOverride(name.to_string()));
	}
	if (adds_order || adds_frame) && base.frame.is_some() {
		return Err(PlanError::WindowFrameCopy(name.to_string()));
	}
	Ok(())
}
