//! The comparison of two row constructors, `(a, b) = ($1, $2)` or `ROW(a, b) < ROW(1, 2)`.
//!
//! PostgreSQL compares rows of equal width pair by pair, left to right:
//!
//! - `=` is true when every pair is equal, false when some pair is definitely unequal, and NULL
//!   otherwise; `<>` is its negation.
//! - `<`, `<=`, `>` and `>=` are decided by the first pair that is not equal, which makes the whole
//!   comparison NULL when that pair is NULL.
//!
//! [`expand`] writes the comparison as the `AND` and `OR` of its pairs, which has the same
//! three-valued result: `a < x OR (a = x AND b < y)` is NULL where a pair before the deciding one
//! is NULL. The expansion is an expression of the statement's own syntax, so each pair is bound
//! and typed (a parameter takes the type of the column it is compared with) as the statement
//! would have written it.

use surrealdb_pgsql::ast::expr::Expr;
use surrealdb_pgsql::ast::op::{BinaryOperator, UnaryOperator};

use crate::error::PlanError;

/// The fields of `expr` when it is a row constructor, `ROW(..)` or a parenthesised list, however
/// many parentheses surround it.
fn row_fields(expr: &Expr) -> Option<&[Expr]> {
	let mut inner = expr;
	while let Expr::Grouping {
		expr,
		..
	} = inner
	{
		inner = expr;
	}
	if let Expr::Row {
		fields,
		..
	} = inner
	{
		Some(fields)
	} else {
		None
	}
}

/// Whether evaluating `expr` twice reads and costs what evaluating it once does: a column, a
/// literal, a parameter, or a cast or sign of one. A comparison by order repeats the operands of
/// every pair but the last.
fn repeatable(expr: &Expr) -> bool {
	if matches!(expr, Expr::Literal { .. } | Expr::ColumnRef(_) | Expr::Param { .. }) {
		return true;
	}
	if let Expr::Grouping {
		expr,
		..
	}
	| Expr::TypeCast {
		expr,
		..
	}
	| Expr::UnaryOp {
		op: UnaryOperator::Minus | UnaryOperator::Plus,
		expr,
		..
	} = expr
	{
		return repeatable(expr);
	}
	false
}

/// The comparison `left op right` of one pair.
fn pair(left: &Expr, op: &BinaryOperator, right: &Expr) -> Expr {
	let span = left.span();
	Expr::BinaryOp {
		left: Box::new(left.clone()),
		op: op.clone(),
		right: Box::new(right.clone()),
		span,
	}
}

/// `left op right` for a logical `op`.
fn logical(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
	let span = left.span();
	Expr::BinaryOp {
		left: Box::new(left),
		op,
		right: Box::new(right),
		span,
	}
}

/// The comparison `left op right` written as the comparison of its pairs, when both operands are
/// row constructors and `op` is a comparison; `None` for any other operands or operator, which
/// are bound as they are.
///
/// A row of another width than the other is refused, as is a row with no field. An ordering
/// comparison whose operands are not [`repeatable`] is refused (`0A000`): the expansion would
/// evaluate them again for each pair that follows.
pub(super) fn expand(
	left: &Expr,
	op: &BinaryOperator,
	right: &Expr,
) -> Result<Option<Expr>, PlanError> {
	let (Some(lefts), Some(rights)) = (row_fields(left), row_fields(right)) else {
		return Ok(None);
	};
	let equality = matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq);
	let ordering = matches!(
		op,
		BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq
	);
	if !equality && !ordering {
		return Ok(None);
	}
	if lefts.len() != rights.len() {
		return Err(PlanError::Custom("unequal number of entries in row expressions".into()));
	}
	let pairs: Vec<(&Expr, &Expr)> = lefts.iter().zip(rights).collect();
	let Some(((last_left, last_right), earlier)) = pairs.split_last() else {
		return Err(PlanError::unsupported("a comparison of rows with no field"));
	};
	if equality {
		// Every pair is compared once: all equal for `=`, any unequal for `<>`.
		let joiner = if *op == BinaryOperator::Eq {
			BinaryOperator::And
		} else {
			BinaryOperator::Or
		};
		return Ok(pairs
			.iter()
			.map(|(l, r)| pair(l, op, r))
			.reduce(|all, next| logical(all, joiner.clone(), next)));
	}
	// The pairs before the last decide by `<` or `>` when they differ and hand on to the next pair
	// when they are equal; the last pair keeps the operator, with its `=` for `<=` and `>=`.
	let strict = if matches!(op, BinaryOperator::Lt | BinaryOperator::LtEq) {
		BinaryOperator::Lt
	} else {
		BinaryOperator::Gt
	};
	if earlier.iter().any(|(l, r)| !repeatable(l) || !repeatable(r)) {
		return Err(PlanError::unsupported(
			"a row comparison by order (<, <=, > or >=) over an expression that is not a column, a literal or a parameter",
		));
	}
	let mut expanded = pair(last_left, op, last_right);
	for (l, r) in earlier.iter().rev() {
		expanded = logical(
			pair(l, &strict, r),
			BinaryOperator::Or,
			logical(pair(l, &BinaryOperator::Eq, r), BinaryOperator::And, expanded),
		);
	}
	Ok(Some(expanded))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::MemoryCatalog;
	use crate::dialect::DialectPolicy;
	use crate::ir::BoundExpr;
	use crate::{SqlType, binder};

	fn catalog() -> MemoryCatalog {
		let mut catalog = MemoryCatalog::new();
		catalog.define_table(None, "t", &["id", "title", "n"]);
		catalog.add_column_type("t", "id", SqlType::Int4);
		catalog.add_column_type("t", "title", SqlType::Text);
		catalog.add_column_type("t", "n", SqlType::Int4);
		catalog
	}

	/// The bound WHERE predicate of `SELECT id FROM t WHERE <predicate>`.
	fn bound_where(predicate: &str) -> Result<BoundExpr, PlanError> {
		let sql = format!("SELECT id FROM t WHERE {predicate}");
		let stmts = surrealdb_pgsql::parse_statements(&sql).unwrap();
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		binder::pgsql::bind_select(select, &catalog(), &DialectPolicy::postgres(), None)
			.map(|bound| bound.where_clause.expect("a WHERE clause"))
	}

	/// `row` binds to what `pairs` binds to, the comparison of the same pairs written one by one.
	fn assert_expands(row: &str, pairs: &str) {
		assert_eq!(
			bound_where(row).unwrap_or_else(|err| panic!("{row}: {err}")),
			bound_where(pairs).unwrap_or_else(|err| panic!("{pairs}: {err}")),
			"{row} is {pairs}"
		);
	}

	#[test]
	fn equality_is_the_and_of_the_pairs() {
		assert_expands("(id, title) = (2, 'b')", "id = 2 AND title = 'b'");
		assert_expands("ROW(id, title) = ROW(2, 'b')", "id = 2 AND title = 'b'");
		assert_expands("(id, title, n) = ($1, $2, $3)", "id = $1 AND title = $2 AND n = $3");
		assert_expands("ROW(id) = ROW(2)", "id = 2");
		assert_expands("((id, title)) = ((2, 'b'))", "id = 2 AND title = 'b'");
	}

	#[test]
	fn inequality_is_the_or_of_the_unequal_pairs() {
		assert_expands("(id, title) <> (2, 'b')", "id <> 2 OR title <> 'b'");
		assert_expands("(id, title, n) <> ($1, $2, $3)", "id <> $1 OR title <> $2 OR n <> $3");
	}

	#[test]
	fn an_ordering_is_decided_by_the_first_pair_that_differs() {
		assert_expands("(id, title) < (3, 'z')", "id < 3 OR (id = 3 AND title < 'z')");
		assert_expands("(id, title) <= (3, 'z')", "id < 3 OR (id = 3 AND title <= 'z')");
		assert_expands("(id, title) > (3, 'z')", "id > 3 OR (id = 3 AND title > 'z')");
		assert_expands("(id, title) >= (3, 'z')", "id > 3 OR (id = 3 AND title >= 'z')");
		assert_expands(
			"(id, title, n) >= ($1, $2, $3)",
			"id > $1 OR (id = $1 AND (title > $2 OR (title = $2 AND n >= $3)))",
		);
		assert_expands("ROW(id) < ROW(3)", "id < 3");
	}

	#[test]
	fn the_operands_of_a_pair_keep_the_types_the_columns_give_them() {
		// A parameter compared with a column is the column's type, as it is in the written pair.
		let catalog = catalog();
		let sql = "SELECT id FROM t WHERE (id, title) = ($1, $2)";
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		let bound =
			binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None).unwrap();
		let described = bound.describe_parameters(&catalog);
		assert_eq!(described.param_types, [SqlType::Int4, SqlType::Text]);
	}

	#[test]
	fn rows_of_unequal_width_are_refused() {
		for predicate in
			["(id, title) = (1, 'a', 2)", "(id, title, n) <> (1, 'a')", "ROW(id) < ROW(1, 2)"]
		{
			assert_eq!(
				bound_where(predicate).err(),
				Some(PlanError::Custom("unequal number of entries in row expressions".into())),
				"{predicate}"
			);
		}
	}

	#[test]
	fn an_ordering_over_an_expression_that_would_be_evaluated_twice_is_refused() {
		for predicate in [
			"(id + 1, title) < (3, 'z')",
			"(id, title) < (random()::int, 'z')",
			"(id, title) >= ((SELECT 1), 'z')",
		] {
			assert!(
				matches!(bound_where(predicate), Err(PlanError::UnsupportedExpression(_))),
				"{predicate}: {:?}",
				bound_where(predicate)
			);
		}
		// The last pair is compared once, and an equality compares every pair once.
		assert!(bound_where("(id, title + 'x') < (3, lower('z'))").is_ok());
		assert!(bound_where("(id + 1, title) = (3, lower('z'))").is_ok());
		assert!(bound_where("(id + 1, title) <> (3, lower('z'))").is_ok());
	}

	#[test]
	fn a_row_beside_anything_else_is_not_expanded() {
		// Every other use of a row is refused as it was.
		for predicate in [
			"(id, title) = (SELECT 2, 'b')",
			"(id, title) IN ((1, 'a'), (2, 'b'))",
			"(id, title) = $1",
		] {
			assert!(
				matches!(bound_where(predicate), Err(PlanError::UnsupportedExpression(_))),
				"{predicate}: {:?}",
				bound_where(predicate)
			);
		}
	}
}
