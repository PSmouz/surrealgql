//! Predicates judged for truth alone.
//!
//! A `WHERE`, a `HAVING` and the condition of a join keep the rows whose predicate is `TRUE`: a row
//! whose predicate is `FALSE` or `NULL` is dropped alike. For such a predicate the three-valued
//! `AND` and `OR` of [`lower_bound_expr`] say more than is asked of them, and they say it by
//! repeating each operand: an `OR` of `l` and `r` tests `l` and `r` for `TRUE` and again for
//! `FALSE`, so a chain of `k` terms lowers to a tree of `2^k` nodes, which the engine compiles in
//! time and registers that grow the same way.
//!
//! [`lower_truth`] lowers the `AND` and `OR` of such a predicate to the engine's own `AND` and
//! `OR`, which return the first operand that settles them and judge each operand once, in order,
//! as the three-valued form does. What the chain returns is truthy exactly when the three-valued
//! form is `TRUE`, because every operand it joins is `TRUE`, `FALSE`, `NULL` or `NONE`
//! ([`truth_operand`]) and the engine reads the last three as false.
//!
//! Only the connectives of the predicate itself are lowered so. An operand under `NOT`, in a
//! `CASE`, in a call or in a select list is a value, and keeps the three-valued form, which
//! tells `FALSE` from `NULL`.

use surrealdb_expr::expr::BinaryOperator;
use surrealdb_expr::expr::logical::LogicalExpr;

use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundBinaryOp, BoundExpr, BoundUnaryOp};
use crate::lower::expr::{
	is_true_expr, lower_between_for_truth, lower_bound_expr, lower_comparison_for_truth,
	lower_in_list_for_truth,
};

/// The operands and the engine's operator of `expr` when it is an `AND` or an `OR`.
fn connective(expr: &BoundExpr) -> Option<(&BoundExpr, BinaryOperator, &BoundExpr)> {
	let BoundExpr::Binary {
		left,
		op,
		right,
	} = expr
	else {
		return None;
	};
	if *op == BoundBinaryOp::And {
		Some((left, BinaryOperator::And, right))
	} else if *op == BoundBinaryOp::Or {
		Some((left, BinaryOperator::Or, right))
	} else {
		None
	}
}

/// Lower `expr`, a predicate that is judged for truth alone.
///
/// An `AND` or `OR` is lowered to the engine's own, joining its operands as [`truth_operand`]
/// lowers them; any other expression is lowered as [`lower_bound_expr`] lowers it.
pub(crate) fn lower_truth(
	expr: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if let Some((left, op, right)) = connective(expr) {
		return Ok(LogicalExpr::Binary {
			left: Box::new(truth_operand(left, policy)?),
			op,
			right: Box::new(truth_operand(right, policy)?),
		});
	}
	if let BoundExpr::Binary {
		left,
		op:
			op @ (BoundBinaryOp::Equal
			| BoundBinaryOp::NotEqual
			| BoundBinaryOp::LessThan
			| BoundBinaryOp::LessThanEqual
			| BoundBinaryOp::GreaterThan
			| BoundBinaryOp::GreaterThanEqual),
		right,
	} = expr
	{
		return lower_comparison_for_truth(left, *op, right, policy);
	}
	if let BoundExpr::Between {
		expr: subject,
		low,
		high,
		negated: false,
	} = expr
	{
		return lower_between_for_truth(subject, low, high, policy);
	}
	if let BoundExpr::InList {
		expr: subject,
		list,
		negated: false,
	} = expr
	{
		return lower_in_list_for_truth(subject, list, policy);
	}
	lower_bound_expr(expr, policy)
}

/// Lower an operand of an `AND` or `OR` of a predicate judged for truth alone, to a value that is
/// `TRUE`, `FALSE`, `NULL` or `NONE`.
///
/// A comparison, a membership test, a null test, an existence test and a `NOT` answer in those
/// values already. Any other operand (a column, a parameter, a call, a `CASE`, a cast, a
/// literal) may hold a value the engine would read as true without it being `TRUE`, so it is
/// reduced to whether it is `TRUE`.
fn truth_operand(expr: &BoundExpr, policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	if connective(expr).is_some()
		|| matches!(
			expr,
			BoundExpr::Binary {
				op: BoundBinaryOp::Equal
					| BoundBinaryOp::NotEqual
					| BoundBinaryOp::LessThan
					| BoundBinaryOp::LessThanEqual
					| BoundBinaryOp::GreaterThan
					| BoundBinaryOp::GreaterThanEqual,
				..
			} | BoundExpr::Between {
				negated: false,
				..
			} | BoundExpr::InList {
				negated: false,
				..
			}
		) {
		return lower_truth(expr, policy);
	}
	let lowered = lower_bound_expr(expr, policy)?;
	Ok(if answers_in_truth_values(expr) {
		lowered
	} else {
		is_true_expr(lowered)
	})
}

/// Whether `expr` lowers to a value that is `TRUE`, `FALSE`, `NULL` or `NONE`.
fn answers_in_truth_values(expr: &BoundExpr) -> bool {
	crate::lower::fulltext::is_condition(expr)
		|| matches!(
			expr,
			BoundExpr::Binary {
				op: BoundBinaryOp::Equal
					| BoundBinaryOp::NotEqual
					| BoundBinaryOp::LessThan
					| BoundBinaryOp::LessThanEqual
					| BoundBinaryOp::GreaterThan
					| BoundBinaryOp::GreaterThanEqual
					| BoundBinaryOp::NullSafeEqual
					| BoundBinaryOp::DistinctFrom
					| BoundBinaryOp::Like
					| BoundBinaryOp::ILike,
				..
			} | BoundExpr::Unary {
				op: BoundUnaryOp::Not,
				..
			} | BoundExpr::Between { .. }
				| BoundExpr::InList { .. }
				| BoundExpr::IsNull { .. }
				| BoundExpr::Exists(_)
		)
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::*;
	use crate::catalog::MemoryCatalog;
	use crate::ir::BoundSelect;

	/// The result of binding `sql`, a PostgreSQL SELECT over `t(a, b, c)`.
	fn bind(sql: &str) -> BoundSelect {
		let mut catalog = MemoryCatalog::new();
		catalog.define_table(None, "t", &["a", "b", "c"]);
		let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		crate::binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
			.expect("bind")
	}

	/// The size of `expr`, in the characters of its text.
	fn size(expr: &LogicalExpr) -> usize {
		expr.to_sql().len()
	}

	fn where_of(sql: &str) -> BoundExpr {
		bind(sql).where_clause.expect("a WHERE clause")
	}

	fn or_chain(terms: usize) -> String {
		let conditions = (0..terms).map(|i| format!("a = {i}")).collect::<Vec<_>>().join(" OR ");
		format!("SELECT a FROM t WHERE {conditions}")
	}

	#[test]
	fn a_chain_of_ors_is_as_long_as_it_is_written() {
		let policy = DialectPolicy::postgres();
		let sizes: Vec<usize> = [4, 8, 12]
			.iter()
			.map(|terms| size(&lower_truth(&where_of(&or_chain(*terms)), &policy).unwrap()))
			.collect();
		// Four more terms at most triple the text, where the three-valued form multiplies it by
		// sixteen.
		for pair in sizes.windows(2) {
			assert!(pair[1] <= pair[0] * 3, "{sizes:?}");
		}
	}

	#[test]
	fn a_chain_of_ands_and_ors_joins_its_operands_once() {
		let policy = DialectPolicy::postgres();
		let expr = where_of("SELECT a FROM t WHERE (a = 1 AND b = 2) OR (a = 3 AND b = 4)");
		let sql = lower_truth(&expr, &policy).unwrap().to_sql();
		assert_eq!(sql.matches("a = 1").count(), 1, "{sql}");
		assert_eq!(sql.matches("a = 3").count(), 1, "{sql}");
		assert!(sql.contains(" OR "), "{sql}");
		assert!(sql.contains(" AND "), "{sql}");
	}

	#[test]
	fn an_operand_that_is_not_a_comparison_is_reduced_to_whether_it_is_true() {
		let policy = DialectPolicy::postgres();
		let sql =
			lower_truth(&where_of("SELECT a FROM t WHERE a OR b = 1"), &policy).unwrap().to_sql();
		assert!(sql.starts_with("a == true OR "), "{sql}");
	}

	#[test]
	fn simple_comparisons_between_and_in_list_flatten_for_index_analysis() {
		let policy = DialectPolicy::postgres();
		assert_eq!(
			lower_truth(&where_of("SELECT a FROM t WHERE a = 1"), &policy).unwrap().to_sql(),
			"a = 1"
		);
		assert_eq!(
			lower_truth(&where_of("SELECT a FROM t WHERE a = $1"), &policy).unwrap().to_sql(),
			"$_1 != NULL AND $_1 != NONE AND a = $_1"
		);
		assert_eq!(
			lower_truth(&where_of("SELECT a FROM t WHERE a BETWEEN 10 AND 20"), &policy)
				.unwrap()
				.to_sql(),
			"a != NULL AND a != NONE AND a >= 10 AND a <= 20"
		);
		assert_eq!(
			lower_truth(&where_of("SELECT a FROM t WHERE a IN (1, 2, 3)"), &policy)
				.unwrap()
				.to_sql(),
			"a INSIDE [1, 2, 3]"
		);
		assert_eq!(
			lower_truth(&where_of("SELECT a FROM t WHERE a IN ($1, 2)"), &policy).unwrap().to_sql(),
			"a != NULL AND a != NONE AND a INSIDE [$_1, 2]"
		);
	}

	#[test]
	fn uuid_column_and_cast_literals_lower_to_uuid_literals() {
		let mut catalog = MemoryCatalog::new();
		catalog.define_table(None, "m_uuid", &["k", "w"]);
		catalog.add_column_type("m_uuid", "w", crate::SqlType::Uuid);
		let policy = DialectPolicy::postgres();
		let bind_where = |sql: &str| {
			let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			crate::binder::pgsql::bind_select(select, &catalog, &policy, None)
				.expect("bind")
				.where_clause
				.expect("WHERE")
		};
		let u = "11111111-1111-1111-1111-111111111111";
		assert_eq!(
			lower_truth(&bind_where(&format!("SELECT k FROM m_uuid WHERE w = '{u}'")), &policy)
				.unwrap()
				.to_sql(),
			format!("w = u'{u}'")
		);
		assert_eq!(
			lower_truth(
				&bind_where(&format!("SELECT k FROM m_uuid WHERE w = '{u}'::uuid")),
				&policy
			)
			.unwrap()
			.to_sql(),
			format!("w = u'{u}'")
		);
		assert_eq!(
			lower_truth(&bind_where(&format!("SELECT k FROM m_uuid WHERE w IN ('{u}')")), &policy)
				.unwrap()
				.to_sql(),
			format!("w INSIDE [u'{u}']")
		);
		let bad = lower_truth(&bind_where("SELECT k FROM m_uuid WHERE w = 'not-a-uuid'"), &policy);
		assert!(matches!(bad, Err(PlanError::InvalidTextRepresentation(_))), "{bad:?}");
	}

	#[test]
	fn an_operand_under_not_keeps_the_three_valued_form() {
		let policy = DialectPolicy::postgres();
		let expr = where_of("SELECT a FROM t WHERE NOT (a = 1 OR b = 2) AND c = 3");
		let lowered = lower_truth(&expr, &policy).unwrap();
		let under_not =
			lower_bound_expr(&where_of("SELECT a FROM t WHERE NOT (a = 1 OR b = 2)"), &policy)
				.unwrap();
		assert!(lowered.to_sql().contains(&under_not.to_sql()), "{}", lowered.to_sql());
	}
}
