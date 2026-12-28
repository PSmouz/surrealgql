//! The `ON UPDATE CURRENT_TIMESTAMP` attribute of a MySQL column, as the `VALUE` clause of its
//! field.
//!
//! The engine has no attribute that sets a field when another one changes, so the column's
//! `VALUE` clause reads the stored row and decides. It runs on every write of the row, with
//! `$value` the value the write gave the field (or its `DEFAULT`), `$input` the value the statement
//! assigned to this field (`NONE` when it assigned none) and `$this` the row as it is being
//! written:
//!
//! 1. the row is new: the value the write gave is kept, which is the `DEFAULT` of the column;
//! 2. the statement assigned the column: the assignment wins, as it does in MySQL;
//! 3. any other column differs from the stored row: the column is the current time, cut to the
//!    fractional digits of the column;
//! 4. otherwise the row is unchanged and the column keeps the value it has.
//!
//! The clause is a function of the column's name and precision alone, so the attribute is read
//! back from a stored field by rebuilding the clause for each precision and comparing
//! ([`precision_of`]), and a field whose `VALUE` is any other expression has no such attribute.

use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::statements::{IfelseStatement, SelectStatement, SetStatement};
use surrealdb_expr::expr::{
	Block, Expr, Fields, Function, FunctionCall, Idiom, Literal, Param, Part,
};
use surrealdb_expr::val::Duration;
use surrealdb_mysql::ast::stmt::OnUpdateTimestamp;
use surrealdb_strand::Strand;

use crate::error::PlanError;

/// The most fractional digits a `DATETIME` or `TIMESTAMP` has.
const MAX_PRECISION: u8 = 6;

/// The row being written, which the clause binds before reading anything else, since `$this` names
/// the row under iteration inside a subquery.
const WRITTEN: &str = "d";

/// The row the write replaces.
const STORED: &str = "old";

fn param(name: &str) -> Expr {
	Expr::Param(Param::from(name.to_owned()))
}

fn call(name: &str, arguments: Vec<Expr>) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal(name.to_owned()),
		arguments,
	}))
}

fn compare(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
	Expr::Binary {
		left: Box::new(left),
		op,
		right: Box::new(right),
	}
}

fn none() -> Expr {
	Expr::Literal(Literal::None)
}

fn body(expr: Expr) -> Expr {
	Expr::Block(Box::new(Block(vec![expr])))
}

/// `$name.field`.
fn field_of(name: &str, field: &str) -> Expr {
	Expr::Idiom(Idiom(vec![Part::Start(param(name)), Part::Field(Strand::from(field))]))
}

/// The row `name` holds, without the column `column`.
fn without(name: &str, column: &str) -> Expr {
	let columns =
		Expr::Literal(Literal::Array(vec![Expr::Literal(Literal::String(Strand::from(column)))]));
	call("object::remove", vec![param(name), columns])
}

/// The current time cut to `precision` fractional digits, as `CURRENT_TIMESTAMP(precision)` is.
fn current_time(precision: u8) -> Expr {
	let step = Duration::from_nanos(10u64.pow(9 - u32::from(precision)));
	call("time::floor", vec![call("time::now", Vec::new()), Expr::Literal(Literal::Duration(step))])
}

/// The `VALUE` clause that gives the column `column` the attribute `ON UPDATE
/// CURRENT_TIMESTAMP(precision)`. `precision` is at most 6.
pub(crate) fn value_clause(column: &str, precision: u8) -> Expr {
	let stored = Expr::Select(Box::new(SelectStatement {
		fields: Fields::all(),
		omit: Vec::new(),
		only: true,
		what: vec![field_of(WRITTEN, "id")],
		with: None,
		cond: None,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: none(),
		timeout: none(),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let steps = vec![
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(WRITTEN),
			what: param("this"),
			kind: None,
		})),
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(STORED),
			what: stored,
			kind: None,
		})),
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![
				(compare(param(STORED), BinaryOperator::Equal, none()), body(param("value"))),
				(compare(param("input"), BinaryOperator::NotEqual, none()), body(param("input"))),
				(
					compare(
						without(WRITTEN, column),
						BinaryOperator::NotEqual,
						without(STORED, column),
					),
					body(current_time(precision)),
				),
			],
			close: Some(body(field_of(STORED, column))),
		})),
	];
	Expr::Block(Box::new(Block(steps)))
}

/// The precision of the attribute that `value`, the `VALUE` clause of the field `column`, gives
/// it, or `None` when the clause is not the one [`value_clause`] writes.
pub fn precision_of(column: &str, value: &Expr) -> Option<u8> {
	(0..=MAX_PRECISION).find(|precision| value_clause(column, *precision) == *value)
}

/// Whether `value`, the `VALUE` clause of the field `column`, is an expression of the field's own
/// rather than the attribute: a field with the attribute takes its value from its `DEFAULT` and
/// the statement like any other column.
pub fn sets_own_value(column: &str, value: Option<&Expr>) -> bool {
	value.is_some_and(|value| precision_of(column, value).is_none())
}

/// The fractional digits that a column of the MySQL type `data_type` has, and whether the type
/// admits the attribute: only `DATETIME` and `TIMESTAMP` do. `None` for any other type.
fn temporal_precision(data_type: &str) -> Option<u64> {
	let lower = data_type.to_ascii_lowercase();
	let (name, arguments) = match lower.split_once('(') {
		Some((name, rest)) => (name.trim(), Some(rest)),
		None => (lower.trim(), None),
	};
	if name != "datetime" && name != "timestamp" {
		return None;
	}
	match arguments {
		None => Some(0),
		Some(rest) => rest.split(')').next()?.trim().parse().ok(),
	}
}

/// The `VALUE` clause of the column `column` of the MySQL type `data_type` that carries
/// `attribute`.
///
/// MySQL refuses the attribute (`ER_INVALID_ON_UPDATE`) on a column that is not a `DATETIME` or a
/// `TIMESTAMP`, and where its precision is not the column's. The precision a column or the
/// attribute states beyond 6 is refused by the same error, since no column has it.
pub(crate) fn lower(
	column: &str,
	data_type: &str,
	attribute: &OnUpdateTimestamp,
) -> Result<Expr, PlanError> {
	let precision = temporal_precision(data_type)
		.filter(|precision| *precision == attribute.precision.unwrap_or(0))
		.and_then(|precision| u8::try_from(precision).ok())
		.filter(|precision| *precision <= MAX_PRECISION)
		.ok_or_else(|| {
			PlanError::Custom(format!("Invalid ON UPDATE clause for '{column}' column"))
		})?;
	Ok(value_clause(column, precision))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn attribute(precision: Option<u64>) -> OnUpdateTimestamp {
		OnUpdateTimestamp {
			precision,
			span: surrealdb_mysql::lexer::span::Span::empty(0),
		}
	}

	#[test]
	fn the_clause_of_each_precision_is_read_back_as_that_precision() {
		for precision in 0..=MAX_PRECISION {
			let clause = value_clause("ts", precision);
			assert_eq!(precision_of("ts", &clause), Some(precision));
			// The clause names its column, so another column's name does not read it.
			assert_eq!(precision_of("other", &clause), None);
		}
	}

	#[test]
	fn another_value_is_no_attribute() {
		assert_eq!(precision_of("ts", &Expr::Literal(Literal::Integer(1))), None);
		assert!(sets_own_value("ts", Some(&Expr::Literal(Literal::Integer(1)))));
		assert!(!sets_own_value("ts", Some(&value_clause("ts", 3))));
		assert!(!sets_own_value("ts", None));
	}

	#[test]
	fn the_precision_of_the_attribute_is_the_precision_of_the_column() {
		for (data_type, written, accepted) in [
			("datetime", None, true),
			("DATETIME", Some(0), true),
			("datetime(6)", Some(6), true),
			("timestamp(3)", Some(3), true),
			("TIMESTAMP (2)", Some(2), true),
			("datetime", Some(3), false),
			("datetime(3)", None, false),
			("datetime(3)", Some(6), false),
			("datetime(6)", Some(7), false),
			("datetime(7)", Some(7), false),
			("int", None, false),
			("date", None, false),
			("time", None, false),
			("varchar(20)", None, false),
		] {
			let result = lower("c", data_type, &attribute(written));
			assert_eq!(result.is_ok(), accepted, "{data_type} ON UPDATE {written:?}");
			if let Err(error) = result {
				assert_eq!(
					error.to_string(),
					"planning error: Invalid ON UPDATE clause for 'c' column"
				);
			}
		}
	}
}
