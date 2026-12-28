//! Set operations over grouped queries: a chain of operations applied from left to right, and a
//! parenthesised query that answers its own rows however the operations around it combine them.
//!
//! The parser has put standard precedence into the shape of the select, so the chain is read from
//! left to right as it stands: an `INTERSECT` that binds tighter than the operation before it is a
//! group of its own. A group is a select whose `group` holds the parenthesised query; it is lowered
//! as that query, then combined with the operations that follow it and ordered and limited by the
//! clauses after them.

use surrealdb_expr::expr::logical::{
	LogicalDistinct, LogicalLimit, LogicalOp, LogicalOrdering, LogicalSort, LogicalUnionAll,
};

use super::{
	keyed_targets, lower_bound_select_internal, lower_row_count, lower_set_operations,
	rewrite_aggregates_to_columns, target_output_name,
};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{
	BoundExpr, BoundOrder, BoundSelect, BoundSetOpKind, BoundSetOperation, BoundTarget,
};
use crate::lower::expr::lower_bound_order;
use crate::output_keys::output_keys;

/// Consecutive operations of a chain that one call of [`lower_set_operations`] answers: a run of
/// `UNION` or of `UNION ALL`, which read alike under any grouping, or a single `INTERSECT` or
/// `EXCEPT`.
struct Run {
	op: BoundSetOpKind,
	all: bool,
	operands: Vec<BoundSelect>,
}

impl Run {
	/// Whether an operation of kind `op`, with `all` as it says, is one more operation of this run.
	fn continues_with(&self, op: BoundSetOpKind, all: bool) -> bool {
		self.op == BoundSetOpKind::Union && op == self.op && all == self.all
	}

	/// The run as a chain of operations, the form [`lower_set_operations`] takes.
	fn into_chain(self) -> Option<BoundSetOperation> {
		let Run {
			op,
			all,
			operands,
		} = self;
		operands.into_iter().rev().fold(None, |following, mut operand| {
			operand.set_op = following;
			Some(BoundSetOperation {
				op,
				all,
				right: Box::new(operand),
			})
		})
	}
}

/// The runs of `chain`, in the order they apply. An operand is held without the operations that
/// follow it.
fn runs(chain: &BoundSetOperation) -> Vec<Run> {
	let mut runs: Vec<Run> = Vec::new();
	let mut next = Some(chain.clone());
	while let Some(BoundSetOperation {
		op,
		all,
		right,
	}) = next.take()
	{
		let mut operand = *right;
		next = operand.set_op.take();
		match runs.last_mut() {
			Some(run) if run.continues_with(op, all) => run.operands.push(operand),
			_ => runs.push(Run {
				op,
				all,
				operands: vec![operand],
			}),
		}
	}
	runs
}

/// Combine `left`, the lowered first query, with the operations of `chain` from left to right.
///
/// The result of one run is the first operand of the next, so `a UNION ALL b UNION c` keeps the
/// duplicates of `a` and `b` and removes them as it adds `c`. Every operand is named as the first
/// query is, and `keyed` says whether the rows are read by position.
pub(super) fn lower_chain(
	first_targets: &[BoundTarget],
	chain: &BoundSetOperation,
	left: LogicalOp,
	keyed: bool,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let mut op = left;
	for run in runs(chain) {
		let Some(run) = run.into_chain() else {
			continue;
		};
		op = splice_unions(lower_set_operations(first_targets, &run, op, keyed, policy)?);
	}
	Ok(op)
}

/// `op` with every `UNION ALL` that is an input of its `UNION ALL`, or of the `UNION ALL` it
/// removes duplicates from, replaced by its own inputs. A concatenation of concatenations is the
/// concatenation of all their inputs, and the plan holds no union directly inside another.
fn splice_unions(op: LogicalOp) -> LogicalOp {
	let spliced = |union: LogicalUnionAll| LogicalUnionAll {
		inputs: union
			.inputs
			.into_iter()
			.flat_map(|input| {
				if let LogicalOp::UnionAll(nested) = input {
					nested.inputs
				} else {
					vec![input]
				}
			})
			.collect(),
	};
	if let LogicalOp::UnionAll(union) = op {
		LogicalOp::UnionAll(spliced(union))
	} else if let LogicalOp::Distinct(LogicalDistinct {
		input,
	}) = op
	{
		LogicalOp::Distinct(LogicalDistinct {
			input: Box::new(splice_unions(*input)),
		})
	} else {
		op
	}
}

/// Lower `select`, which stands for the parenthesised query `group`: the rows of `group` with the
/// operations that follow it applied, ordered and limited by the clauses of `select`.
///
/// `group` is lowered as any query is, so a value subquery answers the values of its first column
/// and the operations and clauses after it read the rows of the queries they are applied to.
pub(super) fn lower_group(
	select: &BoundSelect,
	group: &BoundSelect,
	as_value: bool,
	keyed: bool,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let mut op = lower_bound_select_internal(group, as_value, keyed, policy)?;

	let keys = keyed.then(|| output_keys(&select.targets)).flatten();
	let keyed = keys.is_some();
	let targets = keyed_targets(&select.targets, keys);
	if let Some(first) = &select.set_op {
		op = lower_chain(&targets, first, op, keyed, policy)?;
	}
	order_and_limit(select, &targets, op, policy)
}

/// Order and limit `op`, the rows of a group and the operations after it, as the ORDER BY, LIMIT
/// and OFFSET of `select` say. A column is read under the field its target gives it.
fn order_and_limit(
	select: &BoundSelect,
	targets: &[BoundTarget],
	mut op: LogicalOp,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let columns: Vec<(BoundExpr, String)> =
		targets.iter().map(|t| (t.expr.clone(), target_output_name(t))).collect();
	let mut orders = Vec::new();
	for order in &select.order_by {
		let order = BoundOrder {
			expr: rewrite_aggregates_to_columns(&order.expr, &columns, false),
			direction: order.direction,
			nulls_first: order.nulls_first,
		};
		orders.extend(lower_bound_order(&order, policy)?);
	}
	if !orders.is_empty() {
		op = LogicalOp::Sort(LogicalSort {
			input: Box::new(op),
			ordering: LogicalOrdering::Order(orders),
			tempfiles: false,
		});
	}
	if select.limit.is_some() || select.offset.is_some() {
		let limit = select.limit.as_ref().map(|l| lower_row_count(l, policy)).transpose()?;
		let start = select.offset.as_ref().map(|o| lower_row_count(o, policy)).transpose()?;
		op = LogicalOp::Limit(LogicalLimit {
			input: Box::new(op),
			start,
			limit,
		});
	}
	Ok(op)
}

#[cfg(test)]
mod correlated_operands_tests;
#[cfg(test)]
mod group_output_names_tests;
#[cfg(test)]
mod merged_clauses_tests;
#[cfg(test)]
mod mysql_nested_clauses_tests;
#[cfg(test)]
mod renamed_group_clauses_tests;
#[cfg(test)]
mod renamed_group_names_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod with_clause_tests;
