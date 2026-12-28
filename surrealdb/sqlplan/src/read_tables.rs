//! The tables a bound query reads from storage.
//!
//! A statement whose `WITH` clause holds data-modifying statements gives every part of it the
//! tables as they were before any of the statements ran. The statements run one after the other,
//! so a part that reads a table another one wrote would see its rows: the planner finds those parts
//! by the tables they read here and refuses them.

use crate::ir::{
	BoundDistinct, BoundExpr, BoundJoinCondition, BoundOrder, BoundSelect, BoundTableSource,
	BoundWindowFrameBound, BoundWindowSpec,
};

/// A table, as the schema it is named in and its name.
pub(crate) type TableKey = (Option<String>, String);

/// Push onto `out` the tables `select` reads from storage, those that the queries nested in it
/// read included.
///
/// Rows that a variable holds are not read from storage: those of a common table expression that
/// the statement evaluated before it ran (a reference to it reads them from the variable, and the
/// query that produced them is not looked into), and those a data-modifying statement wrote.
///
/// A common table expression that the query inlines is read where a reference to it stands, so one
/// that nothing references reads nothing.
pub(crate) fn select_tables(select: &BoundSelect, out: &mut Vec<TableKey>) {
	let BoundSelect {
		with: _,
		from,
		where_clause,
		targets,
		group_by,
		having,
		windows,
		order_by,
		aggregate_order,
		limit,
		offset,
		distinct,
		set_op,
		group,
		for_update: _,
		user_tables: _,
		user_types: _,
		user_schemas: _,
		user_roles: _,
		user_sequences: _,
		other_databases: _,
		database: _,
		hnsw_indexes: _,
		carried: _,
	} = select;
	if let Some(from) = from {
		source_tables(from, out);
	}
	let exprs = where_clause
		.iter()
		.chain(targets.iter().map(|target| &target.expr))
		.chain(group_by)
		.chain(having)
		.chain(limit)
		.chain(offset);
	for expr in exprs {
		expr_tables(expr, out);
	}
	for order in order_by.iter().chain(aggregate_order) {
		order_tables(order, out);
	}
	for window in windows {
		window_tables(&window.spec, out);
	}
	if let Some(BoundDistinct::On(exprs)) = distinct {
		for expr in exprs {
			expr_tables(expr, out);
		}
	}
	if let Some(operation) = set_op {
		select_tables(&operation.right, out);
	}
	if let Some(group) = group {
		select_tables(group, out);
	}
}

/// Push onto `out` the tables `expr` reads from storage through the queries nested in it.
pub(crate) fn expr_tables(expr: &BoundExpr, out: &mut Vec<TableKey>) {
	match expr {
		BoundExpr::ScalarSubquery(select)
		| BoundExpr::Exists(select)
		| BoundExpr::ArraySubquery(select) => select_tables(select, out),
		BoundExpr::InSubquery {
			subquery,
			..
		} => select_tables(subquery, out),
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		}
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Unary {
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
		| BoundExpr::Binary {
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
		| BoundExpr::WindowFunction {
			..
		} => {}
	}
	expr.for_each_child(&mut |child| expr_tables(child, out));
}

fn order_tables(order: &BoundOrder, out: &mut Vec<TableKey>) {
	expr_tables(&order.expr, out);
}

fn window_tables(spec: &BoundWindowSpec, out: &mut Vec<TableKey>) {
	for expr in &spec.partition_by {
		expr_tables(expr, out);
	}
	for order in &spec.order_by {
		order_tables(order, out);
	}
	if let Some(frame) = &spec.frame {
		for bound in std::iter::once(&frame.start).chain(&frame.end) {
			match bound {
				BoundWindowFrameBound::Preceding(offset)
				| BoundWindowFrameBound::Following(offset) => expr_tables(offset, out),
				BoundWindowFrameBound::CurrentRow
				| BoundWindowFrameBound::UnboundedPreceding
				| BoundWindowFrameBound::UnboundedFollowing => {}
			}
		}
	}
}

fn source_tables(source: &BoundTableSource, out: &mut Vec<TableKey>) {
	match source {
		BoundTableSource::Table {
			schema,
			name,
			rows_from,
			..
		} => {
			if rows_from.is_none() {
				out.push((schema.clone(), name.clone()));
			}
		}
		BoundTableSource::Subquery {
			query,
			rows_from,
			..
		} => {
			if rows_from.is_none() {
				select_tables(query, out);
			}
		}
		BoundTableSource::LateralQuery {
			query,
			..
		} => select_tables(query, out),
		BoundTableSource::Lateral {
			targets,
			..
		} => {
			for target in targets {
				expr_tables(&target.expr, out);
			}
		}
		BoundTableSource::Join {
			left,
			right,
			condition,
			..
		} => {
			source_tables(left, out);
			source_tables(right, out);
			if let Some(BoundJoinCondition::On(on)) = condition {
				expr_tables(on, out);
			}
		}
		BoundTableSource::Values => {}
	}
}
