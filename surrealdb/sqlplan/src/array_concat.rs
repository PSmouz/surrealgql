//! The `||` operator when an operand is an array.
//!
//! PostgreSQL resolves `left || right` to one of three functions by the types of the operands:
//! `array_cat` between two arrays, `array_append` of an element to an array and `array_prepend` of
//! an element before one. An operand whose type the statement does not state (a parameter the
//! client left open, `NULL`) is read as an array like the one opposite it. The binder (a read) and
//! the lowering of a write each state what they know of an operand and take the decision from
//! here, so both answer a pair of operands alike.

use crate::{PlanError, SqlType};

/// The function `left || right` calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArrayConcat {
	/// `array_cat(left, right)`: the elements of both arrays.
	Cat,
	/// `array_append(left, right)`: the array on the left with the element on the right last.
	Append,
	/// `array_prepend(left, right)`: the element on the left before the array on the right.
	Prepend,
}

impl ArrayConcat {
	/// The name the function is registered by.
	pub(crate) fn function(self) -> &'static str {
		match self {
			Self::Cat => "array_cat",
			Self::Append => "array_append",
			Self::Prepend => "array_prepend",
		}
	}
}

/// What a statement says about one operand of `||`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Operand {
	/// The type the statement states for the operand: a column's, a cast's, a literal number's,
	/// the one a client declared for a parameter. `None` for what it leaves open.
	pub(crate) ty: Option<SqlType>,
	/// Whether the operand is a string literal, which PostgreSQL reads as the text of an array
	/// opposite an array operand.
	pub(crate) string_literal: bool,
}

/// The function `left || right` calls, `None` when neither operand is an array (the operator then
/// joins text).
///
/// An operand of open type opposite an array is an array of the same type, except a string
/// literal, which is refused: PostgreSQL reads it as an array literal, and this does not. Operands
/// that no operator takes together, an array of text and an integer, are refused as PostgreSQL
/// refuses them.
pub(crate) fn resolve(left: Operand, right: Operand) -> Result<Option<ArrayConcat>, PlanError> {
	let label = |operand: Operand| {
		operand.ty.and_then(|ty| ty.name()).unwrap_or_else(|| "unknown".to_owned())
	};
	let undefined = || PlanError::UndefinedOperator(format!("{} || {}", label(left), label(right)));
	let open = |operand: Operand| {
		if operand.string_literal {
			Err(PlanError::UnsupportedExpression(
				"the || operator over a text literal beside an array: pass the array as a parameter"
					.to_owned(),
			))
		} else {
			Ok(())
		}
	};
	match (left.ty, right.ty) {
		(Some(SqlType::Array(a)), Some(SqlType::Array(b))) => {
			if comparable(*a, *b) {
				Ok(Some(ArrayConcat::Cat))
			} else {
				Err(undefined())
			}
		}
		(Some(SqlType::Array(element)), Some(other)) => {
			if comparable(*element, other) {
				Ok(Some(ArrayConcat::Append))
			} else {
				Err(undefined())
			}
		}
		(Some(other), Some(SqlType::Array(element))) => {
			if comparable(*element, other) {
				Ok(Some(ArrayConcat::Prepend))
			} else {
				Err(undefined())
			}
		}
		(Some(SqlType::Array(_)), None) => open(right).map(|()| Some(ArrayConcat::Cat)),
		(None, Some(SqlType::Array(_))) => open(left).map(|()| Some(ArrayConcat::Cat)),
		(Some(_) | None, Some(_) | None) => Ok(None),
	}
}

/// Whether one operator takes the types `a` and `b` as the elements of arrays, or as an element and
/// the element type of an array: the same type, numbers (which convert to the wider one), the
/// character types, and a type that is not known.
fn comparable(a: SqlType, b: SqlType) -> bool {
	let text = |ty: SqlType| {
		matches!(
			ty,
			SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name
		)
	};
	a == b
		|| a == SqlType::Unknown
		|| b == SqlType::Unknown
		|| SqlType::common([a, b]) != SqlType::Unknown
		|| (text(a) && text(b))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn typed(ty: SqlType) -> Operand {
		Operand {
			ty: Some(ty),
			string_literal: false,
		}
	}

	const TEXTS: SqlType = SqlType::Array(&SqlType::Text);
	const INTS: SqlType = SqlType::Array(&SqlType::Int4);
	const BIGS: SqlType = SqlType::Array(&SqlType::Int8);

	#[test]
	fn two_arrays_are_joined_by_array_cat() {
		assert_eq!(resolve(typed(TEXTS), typed(TEXTS)).unwrap(), Some(ArrayConcat::Cat));
		assert_eq!(resolve(typed(INTS), typed(BIGS)).unwrap(), Some(ArrayConcat::Cat));
		assert_eq!(
			resolve(typed(TEXTS), typed(SqlType::Array(&SqlType::Varchar))).unwrap(),
			Some(ArrayConcat::Cat)
		);
	}

	#[test]
	fn an_element_is_appended_or_prepended() {
		assert_eq!(resolve(typed(INTS), typed(SqlType::Int4)).unwrap(), Some(ArrayConcat::Append));
		assert_eq!(resolve(typed(BIGS), typed(SqlType::Int4)).unwrap(), Some(ArrayConcat::Append));
		assert_eq!(
			resolve(typed(SqlType::Text), typed(TEXTS)).unwrap(),
			Some(ArrayConcat::Prepend)
		);
	}

	#[test]
	fn an_open_operand_beside_an_array_is_an_array() {
		let open = Operand::default();
		assert_eq!(resolve(typed(TEXTS), open).unwrap(), Some(ArrayConcat::Cat));
		assert_eq!(resolve(open, typed(TEXTS)).unwrap(), Some(ArrayConcat::Cat));
	}

	#[test]
	fn a_string_literal_beside_an_array_is_refused() {
		let literal = Operand {
			ty: None,
			string_literal: true,
		};
		assert!(matches!(resolve(typed(TEXTS), literal), Err(PlanError::UnsupportedExpression(_))));
		assert!(matches!(resolve(literal, typed(TEXTS)), Err(PlanError::UnsupportedExpression(_))));
	}

	#[test]
	fn operands_no_operator_takes_are_refused_as_postgresql_refuses_them() {
		for (l, r, message) in [
			(TEXTS, INTS, "operator does not exist: text[] || integer[]"),
			(TEXTS, SqlType::Int4, "operator does not exist: text[] || integer"),
			(SqlType::Bool, INTS, "operator does not exist: boolean || integer[]"),
		] {
			let error = resolve(typed(l), typed(r)).unwrap_err();
			assert!(matches!(error, PlanError::UndefinedOperator(_)));
			assert_eq!(error.to_string(), message);
		}
	}

	#[test]
	fn operands_that_are_not_arrays_join_text() {
		assert_eq!(resolve(typed(SqlType::Text), typed(SqlType::Text)).unwrap(), None);
		assert_eq!(resolve(Operand::default(), typed(SqlType::Text)).unwrap(), None);
		assert_eq!(resolve(Operand::default(), Operand::default()).unwrap(), None);
		assert_eq!(resolve(typed(SqlType::Json), typed(SqlType::Json)).unwrap(), None);
	}
}
