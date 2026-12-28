//! The sort keys of the aggregates that have an `ORDER BY` inside the call and a `FILTER`.
//!
//! The rows an ordered aggregate folds are sorted before they are grouped, so a sort key is read
//! for every row unless it is gated by the filters: it is read only for the rows that at least one
//! filter keeps.

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{
	BoundBinaryOp, BoundExpr, BoundLiteral, BoundOrder, BoundOrderDirection, BoundSelect,
};
use crate::lower_bound_select;

/// The result of binding `sql`, a PostgreSQL SELECT over `t(g, x, y)`.
fn bind(sql: &str) -> Result<BoundSelect, PlanError> {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &["g", "x", "y"]);
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
}

fn bound(sql: &str) -> BoundSelect {
	bind(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

/// The key of `order` and the condition under which it is read: the parts of
/// `CASE WHEN <condition> THEN <key> ELSE NULL END`.
fn gated(order: &BoundOrder) -> (&BoundExpr, &BoundExpr) {
	let BoundExpr::Case {
		operand: None,
		branches,
		else_expr: Some(else_expr),
	} = &order.expr
	else {
		panic!("expected a gated key, got {:?}", order.expr);
	};
	assert_eq!(**else_expr, BoundExpr::Literal(BoundLiteral::Null));
	let [(condition, key)] = branches.as_slice() else {
		panic!("expected one branch, got {branches:?}");
	};
	(condition, key)
}

/// The condition `sql` filters its one aggregate by, which the aggregate reads as
/// `CASE WHEN <condition> THEN <argument> ELSE NULL END`.
fn filter_condition(sql: &str) -> BoundExpr {
	let select = bound(sql);
	let BoundExpr::FunctionCall {
		args,
		..
	} = &select.targets[0].expr
	else {
		panic!("expected an aggregate call");
	};
	let BoundExpr::Case {
		branches,
		..
	} = &args[0]
	else {
		panic!("expected a filtered argument, got {:?}", args[0]);
	};
	branches[0].0.clone()
}

/// The key `1 / y` as written, which a select that has an ordered aggregate without a filter
/// leaves as it is.
fn written_key() -> BoundExpr {
	let select = bound("SELECT sum(x ORDER BY 1 / y), count(*) FROM t");
	assert_eq!(select.aggregate_order.len(), 1);
	select.aggregate_order[0].expr.clone()
}

fn or(left: BoundExpr, right: BoundExpr) -> BoundExpr {
	BoundExpr::Binary {
		left: Box::new(left),
		op: BoundBinaryOp::Or,
		right: Box::new(right),
	}
}

#[test]
fn a_sort_key_of_an_aggregate_with_a_filter_is_read_only_for_the_rows_the_filter_keeps() {
	let select = bound("SELECT sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0) FROM t");
	assert_eq!(select.aggregate_order.len(), 1);
	let (condition, key) = gated(&select.aggregate_order[0]);
	assert_eq!(*condition, filter_condition("SELECT sum(x) FILTER (WHERE y <> 0) FROM t"));
	assert_eq!(*key, written_key());
	// The plan has the gated key in the sort that precedes the aggregation.
	lower_bound_select(&select, &DialectPolicy::postgres()).expect("lower");
}

#[test]
fn the_direction_and_the_nulls_placement_of_a_gated_key_are_those_it_was_written_with() {
	for (order, direction, nulls_first) in [
		("1 / y", BoundOrderDirection::Asc, false),
		("1 / y NULLS FIRST", BoundOrderDirection::Asc, true),
		("1 / y DESC", BoundOrderDirection::Desc, true),
		("1 / y DESC NULLS LAST", BoundOrderDirection::Desc, false),
		("1 / y ASC NULLS LAST", BoundOrderDirection::Asc, false),
	] {
		let ungated = bound(&format!("SELECT sum(x ORDER BY {order}), count(*) FROM t"));
		let select = bound(&format!("SELECT sum(x ORDER BY {order}) FILTER (WHERE y <> 0) FROM t"));
		let (written, key) = (&ungated.aggregate_order[0], &select.aggregate_order[0]);
		assert_eq!((key.direction, key.nulls_first), (direction, nulls_first), "{order}");
		assert_eq!((key.direction, key.nulls_first), (written.direction, written.nulls_first));
		assert_eq!(*gated(key).1, written.expr, "{order}");
	}
}

#[test]
fn every_sort_key_of_a_filtered_aggregate_is_gated_alike() {
	let select = bound("SELECT sum(x ORDER BY y DESC, 1 / y, x) FILTER (WHERE y <> 0) FROM t");
	assert_eq!(select.aggregate_order.len(), 3);
	let condition = filter_condition("SELECT sum(x) FILTER (WHERE y <> 0) FROM t");
	for key in &select.aggregate_order {
		assert_eq!(*gated(key).0, condition);
	}
}

#[test]
fn aggregates_with_one_ordering_and_different_filters_read_the_rows_any_of_them_keeps() {
	let select = bound(
		"SELECT sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0), \
		 max(x ORDER BY 1 / y) FILTER (WHERE y > 3) FROM t",
	);
	assert_eq!(select.aggregate_order.len(), 1);
	let (condition, key) = gated(&select.aggregate_order[0]);
	let first = filter_condition("SELECT sum(x) FILTER (WHERE y <> 0) FROM t");
	let second = filter_condition("SELECT sum(x) FILTER (WHERE y > 3) FROM t");
	assert_eq!(*condition, or(first, second));
	assert_eq!(*key, written_key());
}

#[test]
fn aggregates_with_one_ordering_and_one_filter_read_the_rows_it_keeps() {
	let select = bound(
		"SELECT sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0), \
		 max(x ORDER BY 1 / y) FILTER (WHERE y <> 0) FROM t",
	);
	let (condition, _) = gated(&select.aggregate_order[0]);
	assert_eq!(*condition, filter_condition("SELECT sum(x) FILTER (WHERE y <> 0) FROM t"));
}

#[test]
fn an_ordered_aggregate_without_a_filter_reads_every_row_so_its_keys_are_not_gated() {
	for sql in [
		"SELECT sum(x ORDER BY 1 / y) FROM t",
		"SELECT sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0), max(x ORDER BY 1 / y) FROM t",
		"SELECT max(x ORDER BY 1 / y), sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0) FROM t",
	] {
		let select = bound(sql);
		assert_eq!(select.aggregate_order.len(), 1, "{sql}");
		assert_eq!(select.aggregate_order[0].expr, written_key(), "{sql}");
	}
}

#[test]
fn a_filter_on_an_aggregate_without_an_ordering_leaves_the_ordering_of_the_others_as_it_is() {
	let select = bound("SELECT sum(x ORDER BY 1 / y), count(*) FILTER (WHERE y <> 0) FROM t");
	assert_eq!(select.aggregate_order.len(), 1);
	assert_eq!(select.aggregate_order[0].expr, written_key());
	let select = bound("SELECT count(*) FILTER (WHERE y <> 0), sum(x) FROM t");
	assert!(select.aggregate_order.is_empty());
}

#[test]
fn an_ordered_aggregate_in_having_or_order_by_gates_the_keys_as_one_in_the_select_list_does() {
	for sql in [
		"SELECT g FROM t GROUP BY g HAVING sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0) > 5",
		"SELECT g FROM t GROUP BY g ORDER BY sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0)",
		"SELECT g, sum(x ORDER BY 1 / y) FILTER (WHERE y <> 0) FROM t GROUP BY g",
	] {
		let select = bound(sql);
		assert_eq!(select.aggregate_order.len(), 1, "{sql}");
		let (condition, key) = gated(&select.aggregate_order[0]);
		assert_eq!(*condition, filter_condition("SELECT sum(x) FILTER (WHERE y <> 0) FROM t"));
		assert_eq!(*key, written_key(), "{sql}");
		lower_bound_select(&select, &DialectPolicy::postgres()).expect(sql);
	}
}

#[test]
fn aggregates_that_ask_for_different_orderings_are_refused_whatever_their_filters() {
	for sql in [
		"SELECT sum(x ORDER BY y), max(x ORDER BY x) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y > 0), max(x ORDER BY x) FILTER (WHERE y > 3) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y > 0), max(x ORDER BY x) FILTER (WHERE y > 0) FROM t",
		"SELECT sum(x ORDER BY y) FILTER (WHERE y > 0), max(x ORDER BY x) FROM t",
		"SELECT sum(x ORDER BY y), max(x ORDER BY x) FILTER (WHERE y > 3) FROM t",
		"SELECT sum(x ORDER BY y DESC) FILTER (WHERE y > 0), max(x ORDER BY y) FILTER (WHERE y > 0) FROM t",
	] {
		let err = bind(sql).expect_err(sql);
		assert_eq!(
			err,
			PlanError::UnsupportedExpression(
				"aggregates with different ORDER BY clauses in one query".to_string()
			),
			"{sql}"
		);
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}");
	}
}

#[test]
fn an_aggregate_in_the_filter_of_an_ordered_aggregate_is_not_allowed_there() {
	let err = bind("SELECT sum(x ORDER BY y) FILTER (WHERE sum(y) > 1) FROM t")
		.expect_err("an aggregate in a FILTER");
	assert_eq!(err, PlanError::AggregateNotAllowed("FILTER".to_string()));
	assert_eq!(err.to_string(), "aggregate functions are not allowed in FILTER");
}

#[test]
fn an_aggregate_that_keeps_nulls_has_no_filter_to_gate_its_keys_by() {
	// A filtered row would be folded as a NULL, which these aggregates keep, so a FILTER on them
	// is refused and no filtered row reaches their output.
	for sql in [
		"SELECT array_agg(x ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT json_agg(x ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT jsonb_agg(x ORDER BY y) FILTER (WHERE y > 0) FROM t",
		"SELECT string_agg(g, ',' ORDER BY y) FILTER (WHERE y > 0) FROM t",
	] {
		let err = bind(sql).expect_err(sql);
		assert!(matches!(err, PlanError::UnsupportedExpression(_)), "{sql}: {err}");
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}");
	}
}
