//! The type of the condition of a `CHECK` constraint, and of the operands of the operators in it
//! that read a `boolean`.
//!
//! PostgreSQL reads the condition of a `CHECK` as a `boolean`: a condition of another type is
//! `42804` (`argument of CHECK must be type boolean, not type integer`), and a string constant,
//! which has no type of its own until it is used, is read as a `boolean` and is `22P02` when it
//! does not read as one. The operators whose operands are booleans read them the same way, wherever
//! they stand in the condition: the operand of `NOT`, either operand of `AND` and `OR`, and the
//! operand of `IS [NOT] TRUE`, `IS [NOT] FALSE` and `IS [NOT] UNKNOWN` are refused as the condition
//! is, and the message names the operator (`argument of NOT must be type boolean, not type
//! integer`). The operands are read from left to right, so the first operand that is refused is
//! the one reported.
//!
//! This front end does not type expressions in general, so an expression is refused only when its
//! type is certain: a constant, a column whose declared type is known, an arithmetic or a cast over
//! those, and the operators that answer a `boolean` whatever their operands are. An expression
//! whose type is not certain (a function call, a `CASE`, a column of a user-defined type) is
//! accepted, and is judged by the engine when a row is written. The operators inside such an
//! expression, or inside a subquery, are not read.
//!
//! The arithmetic over the numeric types (`smallint`, `integer`, `bigint`, `numeric`, `real` and
//! `double precision`) is typed as PostgreSQL's operators type it, from the tables below: the
//! type of `+`, `-`, `*`, `/`, `%` and `^`, and `42883` for the pairs that have no operator (a
//! `real` or `double precision` operand of `%`). A string constant beside a numeric operand is of
//! the type the operator reads it as, which gives the type of the result and is `22P02` when the
//! constant cannot be an input of that type.

use surrealdb_pgsql::ast::expr::{Expr as PgExpr, TypeName};
use surrealdb_pgsql::ast::literal::Literal;
use surrealdb_pgsql::ast::op::{BinaryOperator, UnaryOperator};

use crate::SqlType;
use crate::error::PlanError;

/// The columns of the table whose type is known, by name.
pub(super) type ColumnTypes = [(String, SqlType)];

/// What is known of the type of an expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Known<'a> {
	/// `boolean`.
	Boolean,
	/// A type that is not `boolean`.
	Other(SqlType),
	/// A string constant, which is of the type it is read as.
	Constant(&'a str),
	/// A type that is not known here.
	Unknown,
}

/// Read the condition `expr` of a `CHECK`, which is refused when its type is certain not to be
/// `boolean`, or when an operator in it has an operand that is certain not to be. `columns` are
/// the columns whose type the table is known to give.
///
/// The answer is the condition with each string constant that stands where PostgreSQL reads a
/// `boolean` (as the condition, or as the operand of a `NOT`, `AND`, `OR` or `IS TRUE`, wherever
/// in the condition that operator stands) replaced by the `boolean` it names, so that it is judged
/// as one when a row is written.
pub(super) fn read_condition(expr: &PgExpr, columns: &ColumnTypes) -> Result<PgExpr, PlanError> {
	boolean_operand("CHECK", expr, columns)?;
	Ok(read_constants(expr, true))
}

/// Refuse `expr`, the operand of `operator` that is read as a `boolean`, when its type is certain
/// not to be one, or when it is a string constant that does not read as one.
fn boolean_operand(operator: &str, expr: &PgExpr, columns: &ColumnTypes) -> Result<(), PlanError> {
	match known(expr, columns)? {
		Known::Boolean | Known::Unknown => Ok(()),
		Known::Constant(text) if read_boolean(text).is_some() => Ok(()),
		Known::Constant(text) => {
			Err(PlanError::InvalidTextRepresentation(format!("boolean: \"{text}\"")))
		}
		Known::Other(found) => Err(PlanError::DatatypeMismatch(format!(
			"argument of {operator} must be type boolean, not type {}",
			found.name().unwrap_or_default()
		))),
	}
}

/// `expr` with each string constant that is read as a `boolean` (see [`read_condition`]) replaced
/// by the `boolean` it names. A constant that does not read as one is left as it is, and so is a
/// constant that stands anywhere else, which the operator it is an operand of reads as the type of
/// its other operand.
///
/// `boolean` is whether `expr` itself stands where a `boolean` is read. The expressions that
/// [`known`] reads the operands of are rebuilt, so that an operator inside one of them is found.
fn read_constants(expr: &PgExpr, boolean: bool) -> PgExpr {
	let operand = |expr: &PgExpr| Box::new(read_constants(expr, false));
	let truth = |expr: &PgExpr| Box::new(read_constants(expr, true));
	match expr {
		PgExpr::Literal {
			lit: Literal::String(text),
			span,
		} if boolean => match read_boolean(text) {
			Some(value) => PgExpr::Literal {
				lit: Literal::Boolean(value),
				span: *span,
			},
			None => expr.clone(),
		},
		PgExpr::Grouping {
			expr: inner,
			span,
		} => PgExpr::Grouping {
			expr: Box::new(read_constants(inner, boolean)),
			span: *span,
		},
		PgExpr::TypeCast {
			expr: inner,
			data_type,
			span,
		} => PgExpr::TypeCast {
			expr: operand(inner),
			data_type: data_type.clone(),
			span: *span,
		},
		PgExpr::UnaryOp {
			op,
			expr: inner,
			span,
		} => PgExpr::UnaryOp {
			op: op.clone(),
			expr: if *op == UnaryOperator::Not {
				truth(inner)
			} else {
				operand(inner)
			},
			span: *span,
		},
		PgExpr::BinaryOp {
			left,
			op,
			right,
			span,
		} => {
			let read = |expr: &PgExpr| {
				if matches!(op, BinaryOperator::And | BinaryOperator::Or) {
					truth(expr)
				} else {
					operand(expr)
				}
			};
			PgExpr::BinaryOp {
				left: read(left),
				op: op.clone(),
				right: read(right),
				span: *span,
			}
		}
		PgExpr::IsTrue {
			expr: inner,
			negated,
			span,
		} => PgExpr::IsTrue {
			expr: truth(inner),
			negated: *negated,
			span: *span,
		},
		PgExpr::IsFalse {
			expr: inner,
			negated,
			span,
		} => PgExpr::IsFalse {
			expr: truth(inner),
			negated: *negated,
			span: *span,
		},
		PgExpr::IsUnknown {
			expr: inner,
			negated,
			span,
		} => PgExpr::IsUnknown {
			expr: truth(inner),
			negated: *negated,
			span: *span,
		},
		PgExpr::IsNull {
			expr: inner,
			negated,
			span,
		} => PgExpr::IsNull {
			expr: operand(inner),
			negated: *negated,
			span: *span,
		},
		PgExpr::IsDistinctFrom {
			left,
			right,
			negated,
			span,
		} => PgExpr::IsDistinctFrom {
			left: operand(left),
			right: operand(right),
			negated: *negated,
			span: *span,
		},
		PgExpr::Between {
			expr: inner,
			low,
			high,
			negated,
			symmetric,
			span,
		} => PgExpr::Between {
			expr: operand(inner),
			low: operand(low),
			high: operand(high),
			negated: *negated,
			symmetric: *symmetric,
			span: *span,
		},
		PgExpr::InList {
			expr: inner,
			list,
			negated,
			span,
		} => PgExpr::InList {
			expr: operand(inner),
			list: list.iter().map(|item| read_constants(item, false)).collect(),
			negated: *negated,
			span: *span,
		},
		PgExpr::Literal {
			..
		}
		| PgExpr::ColumnRef(_)
		| PgExpr::Param {
			..
		}
		| PgExpr::FunctionCall {
			..
		}
		| PgExpr::Subscript {
			..
		}
		| PgExpr::Slice {
			..
		}
		| PgExpr::Case {
			..
		}
		| PgExpr::Collate {
			..
		}
		| PgExpr::AtTimeZone {
			..
		}
		| PgExpr::ArrayConstructor {
			..
		}
		| PgExpr::Row {
			..
		}
		| PgExpr::FieldSelect {
			..
		}
		| PgExpr::IsBound {
			..
		}
		| PgExpr::JsonObject {
			..
		}
		| PgExpr::JsonArray {
			..
		}
		| PgExpr::JsonExists {
			..
		}
		| PgExpr::JsonValue {
			..
		}
		| PgExpr::JsonQuery {
			..
		}
		| PgExpr::Subquery {
			..
		}
		| PgExpr::ArraySubquery {
			..
		}
		| PgExpr::Exists {
			..
		}
		| PgExpr::InSubquery {
			..
		}
		| PgExpr::Quantified {
			..
		}
		| PgExpr::QuantifiedArray {
			..
		} => expr.clone(),
	}
}

/// The `boolean` a string constant names, as PostgreSQL's `boolin` reads it: a prefix of `true`,
/// `false`, `yes` or `no` of any case, `on`, `off` or `of`, `1` or `0`, with the white space
/// around it ignored. `o` names neither `on` nor `off`.
fn read_boolean(text: &str) -> Option<bool> {
	let word =
		text.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r'));
	let word = word.to_ascii_lowercase();
	let prefix_of = |full: &str| !word.is_empty() && full.starts_with(word.as_str());
	let at_least_two = |full: &str| word.len() >= 2 && full.starts_with(word.as_str());
	if prefix_of("true") || prefix_of("yes") || at_least_two("on") || word == "1" {
		Some(true)
	} else if prefix_of("false") || prefix_of("no") || at_least_two("off") || word == "0" {
		Some(false)
	} else {
		None
	}
}

/// What is known of the type of `expr`, or the refusal of an operator inside it whose operand is
/// certain not to be a `boolean`.
fn known<'a>(expr: &'a PgExpr, columns: &ColumnTypes) -> Result<Known<'a>, PlanError> {
	Ok(match expr {
		PgExpr::Grouping {
			expr,
			..
		} => known(expr, columns)?,
		PgExpr::Literal {
			lit,
			..
		} => match lit {
			Literal::Boolean(_) => Known::Boolean,
			Literal::Integer(value) => Known::Other(integer_type(*value)),
			Literal::Numeric(_) => Known::Other(SqlType::Numeric),
			Literal::String(text) => Known::Constant(text),
			Literal::Float(_)
			| Literal::Null
			| Literal::BitString {
				..
			} => Known::Unknown,
		},
		PgExpr::ColumnRef(column) => column
			.fields
			.last()
			.and_then(|name| columns.iter().find(|(column, _)| column == name))
			.map_or(Known::Unknown, |(_, found)| of_type(*found)),
		PgExpr::TypeCast {
			expr,
			data_type,
			..
		} => {
			known(expr, columns)?;
			cast_type(data_type).map_or(Known::Unknown, of_type)
		}
		PgExpr::UnaryOp {
			op,
			expr,
			..
		} => match op {
			UnaryOperator::Not => {
				boolean_operand("NOT", expr, columns)?;
				Known::Boolean
			}
			UnaryOperator::Plus => sign(known(expr, columns)?),
			// the minus sign belongs to the integer constant it stands before
			UnaryOperator::Minus => match folded_integer(expr) {
				Some(value) => {
					Known::Other(value.checked_neg().map_or(SqlType::Numeric, integer_type))
				}
				None => sign(known(expr, columns)?),
			},
			UnaryOperator::BitNot | UnaryOperator::Custom(_) => {
				known(expr, columns)?;
				Known::Unknown
			}
		},
		PgExpr::BinaryOp {
			left,
			op,
			right,
			..
		} => match op {
			BinaryOperator::And => {
				boolean_operand("AND", left, columns)?;
				boolean_operand("AND", right, columns)?;
				Known::Boolean
			}
			BinaryOperator::Or => {
				boolean_operand("OR", left, columns)?;
				boolean_operand("OR", right, columns)?;
				Known::Boolean
			}
			BinaryOperator::Eq
			| BinaryOperator::NotEq
			| BinaryOperator::Lt
			| BinaryOperator::LtEq
			| BinaryOperator::Gt
			| BinaryOperator::GtEq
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
			| BinaryOperator::Contains
			| BinaryOperator::ContainedBy
			| BinaryOperator::JsonKeyExists
			| BinaryOperator::JsonAnyKeyExists
			| BinaryOperator::JsonAllKeysExist => {
				known(left, columns)?;
				known(right, columns)?;
				Known::Boolean
			}
			BinaryOperator::Add => {
				arithmetic(Arithmetic::Add, known(left, columns)?, known(right, columns)?)?
			}
			BinaryOperator::Sub => {
				arithmetic(Arithmetic::Subtract, known(left, columns)?, known(right, columns)?)?
			}
			BinaryOperator::Mul => {
				arithmetic(Arithmetic::Multiply, known(left, columns)?, known(right, columns)?)?
			}
			BinaryOperator::Div => {
				arithmetic(Arithmetic::Divide, known(left, columns)?, known(right, columns)?)?
			}
			BinaryOperator::Mod => {
				arithmetic(Arithmetic::Remainder, known(left, columns)?, known(right, columns)?)?
			}
			BinaryOperator::Exp => {
				arithmetic(Arithmetic::Power, known(left, columns)?, known(right, columns)?)?
			}
			BinaryOperator::Concat => concatenation(known(left, columns)?, known(right, columns)?),
			BinaryOperator::BitAnd
			| BinaryOperator::BitOr
			| BinaryOperator::BitXor
			| BinaryOperator::ShiftLeft
			| BinaryOperator::ShiftRight
			| BinaryOperator::Arrow
			| BinaryOperator::LongArrow
			| BinaryOperator::HashArrow
			| BinaryOperator::HashLongArrow
			| BinaryOperator::Custom(_) => {
				known(left, columns)?;
				known(right, columns)?;
				Known::Unknown
			}
		},
		PgExpr::IsTrue {
			expr,
			negated,
			..
		} => {
			boolean_operand(
				if *negated {
					"IS NOT TRUE"
				} else {
					"IS TRUE"
				},
				expr,
				columns,
			)?;
			Known::Boolean
		}
		PgExpr::IsFalse {
			expr,
			negated,
			..
		} => {
			boolean_operand(
				if *negated {
					"IS NOT FALSE"
				} else {
					"IS FALSE"
				},
				expr,
				columns,
			)?;
			Known::Boolean
		}
		PgExpr::IsUnknown {
			expr,
			negated,
			..
		} => {
			boolean_operand(
				if *negated {
					"IS NOT UNKNOWN"
				} else {
					"IS UNKNOWN"
				},
				expr,
				columns,
			)?;
			Known::Boolean
		}
		PgExpr::IsNull {
			expr,
			..
		} => {
			known(expr, columns)?;
			Known::Boolean
		}
		PgExpr::IsDistinctFrom {
			left,
			right,
			..
		} => {
			known(left, columns)?;
			known(right, columns)?;
			Known::Boolean
		}
		PgExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			known(expr, columns)?;
			known(low, columns)?;
			known(high, columns)?;
			Known::Boolean
		}
		PgExpr::InList {
			expr,
			list,
			..
		} => {
			known(expr, columns)?;
			for item in list {
				known(item, columns)?;
			}
			Known::Boolean
		}
		PgExpr::Exists {
			..
		}
		| PgExpr::InSubquery {
			..
		}
		| PgExpr::Quantified {
			..
		}
		| PgExpr::QuantifiedArray {
			..
		} => Known::Boolean,
		PgExpr::Param {
			..
		}
		| PgExpr::FunctionCall {
			..
		}
		| PgExpr::Subscript {
			..
		}
		| PgExpr::Slice {
			..
		}
		| PgExpr::Case {
			..
		}
		| PgExpr::Collate {
			..
		}
		| PgExpr::AtTimeZone {
			..
		}
		| PgExpr::ArrayConstructor {
			..
		}
		| PgExpr::Row {
			..
		}
		| PgExpr::FieldSelect {
			..
		}
		| PgExpr::IsBound {
			..
		}
		| PgExpr::JsonObject {
			..
		}
		| PgExpr::JsonArray {
			..
		}
		| PgExpr::JsonExists {
			..
		}
		| PgExpr::JsonValue {
			..
		}
		| PgExpr::JsonQuery {
			..
		}
		| PgExpr::Subquery {
			..
		}
		| PgExpr::ArraySubquery {
			..
		} => Known::Unknown,
	})
}

/// What `found` says of a type that an expression is known to have. A type that PostgreSQL names
/// otherwise than this front end does (`json` is held as `jsonb`), or that has no name here, is
/// not certain.
fn of_type<'a>(found: SqlType) -> Known<'a> {
	if found == SqlType::Bool {
		Known::Boolean
	} else if matches!(
		found,
		SqlType::Int2
			| SqlType::Int4
			| SqlType::Int8
			| SqlType::Numeric
			| SqlType::Float4
			| SqlType::Float8
			| SqlType::Text
			| SqlType::Varchar
			| SqlType::Bpchar
			| SqlType::Date
			| SqlType::Time
			| SqlType::Timetz
			| SqlType::Timestamp
			| SqlType::TimestampTz
			| SqlType::Interval
			| SqlType::Uuid
			| SqlType::Bytea
	) {
		Known::Other(found)
	} else {
		Known::Unknown
	}
}

/// The value of the integer constant that `expr` is, looking through parentheses, which are not
/// part of the grammar's tree, and through a minus sign that has folded into the constant it
/// stands before. A plus sign does not fold, so it is not one.
fn folded_integer(expr: &PgExpr) -> Option<i64> {
	if let PgExpr::Grouping {
		expr,
		..
	} = expr
	{
		return folded_integer(expr);
	}
	if let PgExpr::Literal {
		lit: Literal::Integer(value),
		..
	} = expr
	{
		return Some(*value);
	}
	if let PgExpr::UnaryOp {
		op: UnaryOperator::Minus,
		expr,
		..
	} = expr
	{
		return folded_integer(expr)?.checked_neg();
	}
	None
}

/// The type of the integer constant `value`: `integer` when it fits, `bigint` otherwise (a larger
/// one is a `numeric` constant, which the parser keeps as one).
fn integer_type(value: i64) -> SqlType {
	if i32::try_from(value).is_ok() {
		SqlType::Int4
	} else {
		SqlType::Int8
	}
}

/// The type of a unary `+` or `-` over `operand`: the type of the operand when it is numeric.
fn sign<'a>(operand: Known<'_>) -> Known<'a> {
	match operand {
		Known::Other(found) if position(found).is_some() => Known::Other(found),
		Known::Boolean | Known::Other(_) | Known::Constant(_) | Known::Unknown => Known::Unknown,
	}
}

/// The numeric types of PostgreSQL: the order of the rows and columns of the tables below.
const NUMERIC: [SqlType; 6] = [
	SqlType::Int2,
	SqlType::Int4,
	SqlType::Int8,
	SqlType::Numeric,
	SqlType::Float4,
	SqlType::Float8,
];

/// The place of `found` among the [`NUMERIC`] types.
fn position(found: SqlType) -> Option<usize> {
	NUMERIC.iter().position(|numeric| *numeric == found)
}

/// An arithmetic operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arithmetic {
	Add,
	Subtract,
	Multiply,
	Divide,
	Remainder,
	Power,
}

impl Arithmetic {
	fn symbol(self) -> &'static str {
		match self {
			Self::Add => "+",
			Self::Subtract => "-",
			Self::Multiply => "*",
			Self::Divide => "/",
			Self::Remainder => "%",
			Self::Power => "^",
		}
	}

	/// The type of `left op right` for each pair of numeric types, with the row of the left
	/// operand and the column of the right one.
	fn results(self) -> &'static Results {
		match self {
			Self::Add | Self::Subtract | Self::Multiply | Self::Divide => &SUM,
			Self::Remainder => &REMAINDER,
			Self::Power => &POWER,
		}
	}
}

/// The type an operator gives for each pair of [`NUMERIC`] types, `None` for a pair it has no
/// operator for.
type Results = [[Option<SqlType>; 6]; 6];

const I2: Option<SqlType> = Some(SqlType::Int2);
const I4: Option<SqlType> = Some(SqlType::Int4);
const I8: Option<SqlType> = Some(SqlType::Int8);
const NU: Option<SqlType> = Some(SqlType::Numeric);
const F4: Option<SqlType> = Some(SqlType::Float4);
const F8: Option<SqlType> = Some(SqlType::Float8);
const NO: Option<SqlType> = None;

/// `+`, `-`, `*` and `/`: the wider of two integers, `numeric` for an integer and a `numeric`,
/// `real` for two `real`, and `double precision` for any other pair that has a float.
#[rustfmt::skip]
const SUM: Results = [
	//         i2  i4  i8  nu  f4  f8
	/* i2 */ [ I2, I4, I8, NU, F8, F8 ],
	/* i4 */ [ I4, I4, I8, NU, F8, F8 ],
	/* i8 */ [ I8, I8, I8, NU, F8, F8 ],
	/* nu */ [ NU, NU, NU, NU, F8, F8 ],
	/* f4 */ [ F8, F8, F8, F8, F4, F8 ],
	/* f8 */ [ F8, F8, F8, F8, F8, F8 ],
];

/// `%`: as [`SUM`] for the integers and `numeric`, and no operator for a float.
#[rustfmt::skip]
const REMAINDER: Results = [
	//         i2  i4  i8  nu  f4  f8
	/* i2 */ [ I2, I4, I8, NU, NO, NO ],
	/* i4 */ [ I4, I4, I8, NU, NO, NO ],
	/* i8 */ [ I8, I8, I8, NU, NO, NO ],
	/* nu */ [ NU, NU, NU, NU, NO, NO ],
	/* f4 */ [ NO, NO, NO, NO, NO, NO ],
	/* f8 */ [ NO, NO, NO, NO, NO, NO ],
];

/// `^`: `numeric` for a `numeric` and an integer, and `double precision` for any other pair.
#[rustfmt::skip]
const POWER: Results = [
	//         i2  i4  i8  nu  f4  f8
	/* i2 */ [ F8, F8, F8, NU, F8, F8 ],
	/* i4 */ [ F8, F8, F8, NU, F8, F8 ],
	/* i8 */ [ F8, F8, F8, NU, F8, F8 ],
	/* nu */ [ NU, NU, NU, NU, F8, F8 ],
	/* f4 */ [ F8, F8, F8, F8, F8, F8 ],
	/* f8 */ [ F8, F8, F8, F8, F8, F8 ],
];

/// The type of `left op right` when both operands are numeric, or when one is numeric and the other
/// a string constant, which the operator reads as the type it gives (the type of the numeric
/// operand, but for `^`). An operator that has none for the pair is `42883`. Any other operands
/// (a date and an integer, an operand whose type is not certain) are not certain.
fn arithmetic<'a>(
	operator: Arithmetic,
	left: Known<'_>,
	right: Known<'_>,
) -> Result<Known<'a>, PlanError> {
	let (typed, constant) = match (left, right) {
		(Known::Other(left), Known::Other(right)) => {
			let (Some(row), Some(column)) = (position(left), position(right)) else {
				return Ok(Known::Unknown);
			};
			return match operator.results()[row][column] {
				Some(found) => Ok(Known::Other(found)),
				None => Err(no_operator(operator, left.name().as_deref(), right.name().as_deref())),
			};
		}
		(Known::Other(typed), Known::Constant(text)) => (typed, (text, false)),
		(Known::Constant(text), Known::Other(typed)) => (typed, (text, true)),
		_ => return Ok(Known::Unknown),
	};
	let Some(place) = position(typed) else {
		return Ok(Known::Unknown);
	};
	let (text, constant_first) = constant;
	let Some(found) = operator.results()[place][place] else {
		let name = typed.name();
		let (left, right) = if constant_first {
			(Some("unknown"), name.as_deref())
		} else {
			(name.as_deref(), Some("unknown"))
		};
		return Err(no_operator(operator, left, right));
	};
	if could_read(found, text) {
		Ok(Known::Other(found))
	} else {
		Err(PlanError::InvalidTextRepresentation(format!(
			"{}: \"{text}\"",
			found.name().unwrap_or_default()
		)))
	}
}

fn no_operator(operator: Arithmetic, left: Option<&str>, right: Option<&str>) -> PlanError {
	PlanError::UndefinedOperator(format!(
		"{} {} {}",
		left.unwrap_or_default(),
		operator.symbol(),
		right.unwrap_or_default()
	))
}

/// Whether the text `text` could be an input of the numeric type `found`: false only for a text
/// that PostgreSQL certainly does not read as one (`x`, an empty text, a decimal point for an
/// integer type). A text it might read is not refused here, whether it is in range or not.
///
/// The text may have spaces around it and a sign. What follows is a decimal integer, an integer
/// with a `0x`, `0o` or `0b` prefix (digits may be separated by underscores), and, for the types
/// that are not integers, a decimal with a point and an exponent, or `NaN`, `Infinity` or `inf`.
fn could_read(found: SqlType, text: &str) -> bool {
	let text =
		text.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r'));
	let text = text.strip_prefix(['+', '-']).unwrap_or(text);
	let digits = |text: &str| {
		!text.is_empty()
			&& text.chars().all(|c| c.is_ascii_digit() || c == '_')
			&& text.chars().any(|c| c.is_ascii_digit())
	};
	let prefixed =
		text.len() > 2 && matches!(text.get(..2), Some("0x" | "0X" | "0o" | "0O" | "0b" | "0B"));
	if digits(text) || prefixed {
		return true;
	}
	if matches!(found, SqlType::Int2 | SqlType::Int4 | SqlType::Int8) {
		return false;
	}
	let lower = text.to_ascii_lowercase();
	if matches!(lower.as_str(), "nan" | "inf" | "infinity") {
		return true;
	}
	let (mantissa, exponent) = match lower.split_once('e') {
		Some((mantissa, exponent)) => (mantissa, Some(exponent)),
		None => (lower.as_str(), None),
	};
	let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
	let part = |text: &str| text.chars().all(|c| c.is_ascii_digit() || c == '_');
	let mantissa_ok = part(whole)
		&& part(fraction)
		&& (whole.chars().any(|c| c.is_ascii_digit())
			|| fraction.chars().any(|c| c.is_ascii_digit()));
	mantissa_ok
		&& exponent
			.is_none_or(|exponent| digits(exponent.strip_prefix(['+', '-']).unwrap_or(exponent)))
}

/// The type of `left || right` when one operand is a character type and the other a character
/// type or a constant: `text`.
fn concatenation<'a>(left: Known<'_>, right: Known<'_>) -> Known<'a> {
	let character = |known: Known<'_>| {
		matches!(known, Known::Other(SqlType::Text | SqlType::Varchar | SqlType::Bpchar))
	};
	let either = |known: Known<'_>| character(known) || matches!(known, Known::Constant(_));
	if (character(left) && either(right)) || (either(left) && character(right)) {
		Known::Other(SqlType::Text)
	} else {
		Known::Unknown
	}
}

/// The type `data_type` names, when it is a built-in scalar type of PostgreSQL.
fn cast_type(data_type: &TypeName) -> Option<SqlType> {
	if !data_type.array_bounds.is_empty() {
		return None;
	}
	let name = data_type.name.parts.last()?.to_ascii_lowercase();
	match name.as_str() {
		"serial" | "serial4" => return Some(SqlType::Int4),
		"bigserial" | "serial8" => return Some(SqlType::Int8),
		"smallserial" | "serial2" => return Some(SqlType::Int2),
		// `float(p)` is `real` or `double precision` by its precision.
		"float" if !data_type.modifiers.is_empty() => return None,
		_ => {}
	}
	Some(SqlType::from_name(&name)).filter(|found| *found != SqlType::Unknown)
}

#[cfg(test)]
mod tests {
	use surrealdb_pgsql::ToPgSql;

	use super::*;

	fn condition(sql: &str) -> PgExpr {
		let stmt = surrealdb_pgsql::parse_statement(&format!("SELECT 1 WHERE {sql}"))
			.expect("the text parses");
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = stmt else {
			panic!("a SELECT");
		};
		select.where_clause.expect("a condition")
	}

	fn columns() -> Vec<(String, SqlType)> {
		[
			("a", SqlType::Int4),
			("b", SqlType::Int8),
			("s", SqlType::Int2),
			("n", SqlType::Numeric),
			("r", SqlType::Float4),
			("x", SqlType::Float8),
			("t", SqlType::Text),
			("v", SqlType::Varchar),
			("c", SqlType::Bpchar),
			("d", SqlType::Date),
			("f", SqlType::Bool),
			("j", SqlType::Json),
		]
		.into_iter()
		.map(|(name, found)| (name.to_owned(), found))
		.collect()
	}

	/// What `read_condition` says of `sql`: the message of its refusal, or the condition it reads.
	fn said(sql: &str) -> Result<PgExpr, String> {
		read_condition(&condition(sql), &columns())
			.map_err(|error| format!("{} {}", error.pg_sqlstate(), error))
	}

	/// `sql` as the condition it is read as, in the text of PostgreSQL, to compare with the text of
	/// the condition that is meant.
	fn read_as(sql: &str) -> String {
		said(sql).expect("the condition is accepted").to_pgsql_string()
	}

	fn parsed(sql: &str) -> String {
		condition(sql).to_pgsql_string()
	}

	fn refusal(sql: &str) -> String {
		said(sql).expect_err(sql)
	}

	#[test]
	fn a_condition_of_another_type_is_refused_with_the_name_of_the_type() {
		for (sql, found) in [
			("a", "integer"),
			("b", "bigint"),
			("s", "smallint"),
			("n", "numeric"),
			("r", "real"),
			("t", "text"),
			("v", "character varying"),
			("c", "character"),
			("d", "date"),
			("1", "integer"),
			("3000000000", "bigint"),
			("1.5", "numeric"),
			("-a", "integer"),
			("(a)", "integer"),
			("a + 1", "integer"),
			("a + b", "bigint"),
			("s + 1", "integer"),
			("s + s", "smallint"),
			("a * n", "numeric"),
			("a / 2", "integer"),
			("a % 2", "integer"),
			("r + 1.0", "double precision"),
			("r + r", "real"),
			("-r", "real"),
			("+r", "real"),
			("x * 2", "double precision"),
			("-2147483648", "integer"),
			("-2147483649", "bigint"),
			("-(2147483648)", "integer"),
			("-((2147483648))", "integer"),
			("-(-2147483648)", "bigint"),
			("- -2147483648", "bigint"),
			("-(-(-2147483648))", "integer"),
			("-(+2147483648)", "bigint"),
			("+2147483648", "bigint"),
			("-(-9223372036854775808)", "numeric"),
			("-(9223372036854775808)", "bigint"),
			("- (2147483649)", "bigint"),
			("- -a", "integer"),
			("1.5e0", "numeric"),
			("1e3", "numeric"),
			("a ^ 2", "double precision"),
			("n ^ 2", "numeric"),
			("t || 'x'", "text"),
			("v || c", "text"),
			("a::text", "text"),
			("a::bigint", "bigint"),
			("a::varchar", "character varying"),
			("a::double precision", "double precision"),
		] {
			assert_eq!(
				refusal(sql),
				format!("42804 argument of CHECK must be type boolean, not type {found}"),
				"{sql}"
			);
		}
	}

	#[test]
	fn a_condition_that_is_a_boolean_or_that_is_not_certain_is_accepted() {
		for sql in [
			"f",
			"TRUE",
			"NULL",
			"a > 0",
			"a = 1 AND NOT f",
			"t LIKE 'x%'",
			"a IN (1, 2)",
			"a BETWEEN 1 AND 2",
			"a IS NOT NULL",
			"a IS DISTINCT FROM 1",
			"EXISTS (SELECT 1)",
			"a::boolean",
			"a + 0 > 1",
			"r > 0",
			"r + 1 > 2",
			"x * 2 <> r",
			"a ^ 2 > 1",
			// not certain: a function call, a CASE, a column of an unknown or user type, a
			// type named by a user type, an array, a bit operator, a date or a string and a number
			"abs(a)",
			"CASE WHEN a > 0 THEN TRUE ELSE FALSE END",
			"nope",
			"j",
			"a::mood",
			"a::integer[]",
			"a & 1",
			"r | 1",
			"t || a",
			"d + 1",
			"nope + 1",
			"abs(r) + 1",
			"a + NULL",
			"'1' + '2'",
			"-'1'",
		] {
			assert!(said(sql).is_ok(), "{sql}");
		}
	}

	#[test]
	fn the_operand_of_an_operator_that_reads_a_boolean_is_refused_by_the_name_of_the_operator() {
		for (sql, operator, found) in [
			("NOT a", "NOT", "integer"),
			("NOT 1", "NOT", "integer"),
			("NOT 1.5", "NOT", "numeric"),
			("NOT b", "NOT", "bigint"),
			("NOT t", "NOT", "text"),
			("NOT d", "NOT", "date"),
			("NOT a::text", "NOT", "text"),
			("NOT -a", "NOT", "integer"),
			("NOT (a + 1)", "NOT", "integer"),
			("NOT (a)", "NOT", "integer"),
			("NOT ((a))", "NOT", "integer"),
			("NOT NOT a", "NOT", "integer"),
			("NOT (NOT (a))", "NOT", "integer"),
			("a AND true", "AND", "integer"),
			("true AND a", "AND", "integer"),
			("a OR true", "OR", "integer"),
			("true OR a", "OR", "integer"),
			("false OR a", "OR", "integer"),
			("a > 0 AND 1", "AND", "integer"),
			("1 AND true", "AND", "integer"),
			("1 OR 2", "OR", "integer"),
			("(a) AND f", "AND", "integer"),
			("f AND (a)", "AND", "integer"),
			("t AND f", "AND", "text"),
			("f AND t", "AND", "text"),
			("b AND f", "AND", "bigint"),
			("n OR f", "OR", "numeric"),
			("(a > 0) OR (a + 1)", "OR", "integer"),
			("a > 0 AND (f OR a)", "OR", "integer"),
			("a > 0 AND NOT a", "NOT", "integer"),
			("a IS TRUE", "IS TRUE", "integer"),
			("a IS NOT TRUE", "IS NOT TRUE", "integer"),
			("a IS FALSE", "IS FALSE", "integer"),
			("a IS NOT FALSE", "IS NOT FALSE", "integer"),
			("a IS UNKNOWN", "IS UNKNOWN", "integer"),
			("a IS NOT UNKNOWN", "IS NOT UNKNOWN", "integer"),
			("t IS TRUE", "IS TRUE", "text"),
			("a::text IS TRUE", "IS TRUE", "text"),
			// an operator inside the operand of an operator that reads no boolean
			("(NOT a) = f", "NOT", "integer"),
			("f IS NOT DISTINCT FROM (a AND f)", "AND", "integer"),
			("a IN (1, NOT 2)", "NOT", "integer"),
			("a BETWEEN 1 AND (2 AND 3)", "AND", "integer"),
			("(NOT a) IS NULL", "NOT", "integer"),
			("(NOT a)::text = 'x'", "NOT", "integer"),
			("-(NOT a) > 1", "NOT", "integer"),
			("a + (b AND f)::int > 1", "AND", "bigint"),
		] {
			assert_eq!(
				refusal(sql),
				format!("42804 argument of {operator} must be type boolean, not type {found}"),
				"{sql}"
			);
		}
	}

	#[test]
	fn the_operands_that_are_booleans_or_not_certain_are_accepted() {
		for sql in [
			"NOT f",
			"NOT (a > 1)",
			"NOT NULL",
			"NOT a::boolean",
			"NOT (a IS NULL)",
			"NOT (t LIKE 'x%')",
			"NOT (a IN (1, 2))",
			"NOT (a > 0 AND f)",
			"NOT NOT f",
			"NOT false",
			"f AND true",
			"true AND true",
			"a > 0 AND f",
			"a > 0 OR NOT f",
			"NOT f AND a > 0",
			"NULL AND f",
			"NULL OR f",
			"f IS TRUE",
			"f IS NOT FALSE",
			"f IS UNKNOWN",
			"(a > 0) IS TRUE",
			"NULL IS UNKNOWN",
			"a::boolean AND f",
			// not certain: a function call, a CASE, a column of an unknown or user type
			"NOT abs(a)",
			"abs(a) AND f",
			"NOT CASE WHEN a > 0 THEN TRUE END",
			"NOT nope",
			"j AND f",
			"NOT a::mood",
			"a & 1 IS TRUE",
			// an operator inside a function call or a subquery is not read
			"coalesce(NOT a, true)",
			"EXISTS (SELECT 1 WHERE NOT a)",
		] {
			assert!(said(sql).is_ok(), "{sql}");
		}
	}

	#[test]
	fn a_string_constant_is_the_boolean_it_names_and_is_refused_when_it_names_none() {
		// What `boolin` reads, which PostgreSQL 17 accepts: a prefix of a word, any case, with the
		// spaces around it.
		for (text, value) in [
			("t", true),
			("tr", true),
			("TRUE", true),
			("y", true),
			("yes", true),
			("ye", true),
			("on", true),
			("1", true),
			(" true ", true),
			("f", false),
			("fa", false),
			("n", false),
			("no", false),
			("of", false),
			("off", false),
			("0", false),
		] {
			assert_eq!(
				read_as(&format!("'{text}'")),
				parsed(if value {
					"TRUE"
				} else {
					"FALSE"
				}),
				"{text:?}"
			);
		}
		for text in ["x", "", "o", "2", "truee", "yess", "tru e", "y e"] {
			assert_eq!(
				refusal(&format!("'{text}'")),
				format!("22P02 invalid input syntax for type: boolean: \"{text}\""),
				"{text:?}"
			);
		}
	}

	#[test]
	fn a_string_constant_that_is_the_operand_of_an_operator_is_read_as_the_operator_reads_it() {
		for (sql, text, found) in [
			("NOT 'x'", "x", None),
			("NOT ('x')", "x", None),
			("NOT NOT 'x'", "x", None),
			("NOT ''", "", None),
			("'x' AND true", "x", None),
			("true AND 'x'", "x", None),
			("'x' OR true", "x", None),
			("true OR 'x'", "x", None),
			("a > 0 AND 'x'", "x", None),
			("'x' IS TRUE", "x", None),
			("'x' IS NOT FALSE", "x", None),
			("'x' IS UNKNOWN", "x", None),
			("(NOT 'x') = f", "x", None),
			// the operands are read from left to right
			("'x' AND a", "x", None),
			("'x' AND 1", "x", None),
			("a AND 'x'", "", Some(("AND", "integer"))),
			("1 AND 'x'", "", Some(("AND", "integer"))),
		] {
			let expected = match found {
				None => format!("22P02 invalid input syntax for type: boolean: \"{text}\""),
				Some((operator, found)) => {
					format!("42804 argument of {operator} must be type boolean, not type {found}")
				}
			};
			assert_eq!(refusal(sql), expected, "{sql}");
		}
		for (sql, meant) in [
			("NOT 'true'", "NOT TRUE"),
			("NOT 'false'", "NOT FALSE"),
			("NOT 'f'", "NOT FALSE"),
			("NOT ('no')", "NOT (FALSE)"),
			("NOT NOT 'on'", "NOT NOT TRUE"),
			("'true' AND f", "TRUE AND f"),
			("f AND 'yes'", "f AND TRUE"),
			("'false' OR f", "FALSE OR f"),
			("true AND 'false'", "true AND FALSE"),
			("'t' OR a > 5", "TRUE OR a > 5"),
			("(('t')) AND f", "((TRUE)) AND f"),
			("a > 0 AND NOT 'n'", "a > 0 AND NOT FALSE"),
			("'true' IS TRUE", "TRUE IS TRUE"),
			("'false' IS NOT UNKNOWN", "FALSE IS NOT UNKNOWN"),
			// inside the operands of an operator that reads no boolean
			("(NOT 'false') = f", "(NOT FALSE) = f"),
			("(true AND 'false') = f", "(true AND FALSE) = f"),
			("f = ('true' AND f)", "f = (TRUE AND f)"),
			("(NOT 'no')::text = 'x'", "(NOT FALSE)::text = 'x'"),
			("-(a + 1) > 0 OR 'n'", "-(a + 1) > 0 OR FALSE"),
			("a IN (1, 2) AND (NOT 'no') IS NULL", "a IN (1, 2) AND (NOT FALSE) IS NULL"),
			("f IS NOT DISTINCT FROM (NOT 'no')", "f IS NOT DISTINCT FROM (NOT FALSE)"),
			("a BETWEEN 1 AND 2 AND (NOT 'no')", "a BETWEEN 1 AND 2 AND (NOT FALSE)"),
			("a IN (1, (NOT 'no')::int)", "a IN (1, (NOT FALSE)::int)"),
		] {
			assert_eq!(read_as(sql), parsed(meant), "{sql}");
		}
		// a constant that is the operand of anything else is left as it is: the comparison reads it
		// as the type of the other operand
		for sql in [
			"t = 'true'",
			"f = 'true'",
			"t IN ('true', 'x')",
			"a BETWEEN '1' AND '2'",
			"t || 'x' = 'true'",
		] {
			assert_eq!(read_as(sql), parsed(sql), "{sql}");
		}
	}

	/// The types, with the name each is refused by and the column of the tests that has it.
	const TYPES: [(&str, SqlType, &str); 6] = [
		("smallint", SqlType::Int2, "s"),
		("integer", SqlType::Int4, "a"),
		("bigint", SqlType::Int8, "b"),
		("numeric", SqlType::Numeric, "n"),
		("real", SqlType::Float4, "r"),
		("double precision", SqlType::Float8, "x"),
	];

	/// What PostgreSQL gives for `left op right` over the numeric types, by the rules it is built
	/// on rather than by the table: an integer pair is the wider, a `numeric` with an integer is
	/// `numeric`, a `real` pair is `real`, and any other pair with a float is `double precision`;
	/// `^` over two integers is a float, and `%` has no float.
	fn by_the_rules(operator: Arithmetic, left: SqlType, right: SqlType) -> Option<SqlType> {
		let float = |found: SqlType| matches!(found, SqlType::Float4 | SqlType::Float8);
		let integer =
			|found: SqlType| matches!(found, SqlType::Int2 | SqlType::Int4 | SqlType::Int8);
		let rank = |found: SqlType| {
			if found == SqlType::Int2 {
				0
			} else if found == SqlType::Int4 {
				1
			} else {
				2
			}
		};
		if operator == Arithmetic::Remainder && (float(left) || float(right)) {
			return None;
		}
		if float(left) || float(right) {
			return Some(
				if left == SqlType::Float4
					&& right == SqlType::Float4
					&& operator != Arithmetic::Power
				{
					SqlType::Float4
				} else {
					SqlType::Float8
				},
			);
		}
		if integer(left) && integer(right) {
			return Some(if operator == Arithmetic::Power {
				SqlType::Float8
			} else if rank(left) >= rank(right) {
				left
			} else {
				right
			});
		}
		Some(SqlType::Numeric)
	}

	#[test]
	fn the_tables_are_the_types_postgresql_gives_for_every_pair_of_numeric_types() {
		for operator in [
			Arithmetic::Add,
			Arithmetic::Subtract,
			Arithmetic::Multiply,
			Arithmetic::Divide,
			Arithmetic::Remainder,
			Arithmetic::Power,
		] {
			for (_, left, _) in TYPES {
				for (_, right, _) in TYPES {
					assert_eq!(
						operator.results()[position(left).unwrap()][position(right).unwrap()],
						by_the_rules(operator, left, right),
						"{left:?} {} {right:?}",
						operator.symbol()
					);
				}
			}
		}
	}

	#[test]
	fn the_arithmetic_over_two_numeric_columns_has_the_type_postgresql_gives_it() {
		// the results PostgreSQL 17 reports by `pg_typeof` for each operator and pair
		let sums = [
			["smallint", "integer", "bigint", "numeric", "double precision", "double precision"],
			["integer", "integer", "bigint", "numeric", "double precision", "double precision"],
			["bigint", "bigint", "bigint", "numeric", "double precision", "double precision"],
			["numeric", "numeric", "numeric", "numeric", "double precision", "double precision"],
			[
				"double precision",
				"double precision",
				"double precision",
				"double precision",
				"real",
				"double precision",
			],
			["double precision"; 6],
		];
		for operator in ["+", "-", "*", "/"] {
			for (row, (_, _, left)) in TYPES.iter().enumerate() {
				for (column, (_, _, right)) in TYPES.iter().enumerate() {
					assert_eq!(
						refusal(&format!("{left} {operator} {right}")),
						format!(
							"42804 argument of CHECK must be type boolean, not type {}",
							sums[row][column]
						),
						"{left} {operator} {right}"
					);
				}
			}
		}
	}

	#[test]
	fn the_remainder_of_a_float_has_no_operator() {
		for (name, _, column) in TYPES {
			for (other, _, other_column) in TYPES {
				let floats = name.contains("real")
					|| name.contains("double")
					|| other.contains("real")
					|| other.contains("double");
				let said = refusal(&format!("{column} % {other_column}"));
				if floats {
					assert_eq!(said, format!("42883 operator does not exist: {name} % {other}"));
				} else {
					assert!(said.starts_with("42804 "), "{said}");
				}
			}
		}
		assert_eq!(refusal("r % 2"), "42883 operator does not exist: real % integer");
		assert_eq!(refusal("x % 2"), "42883 operator does not exist: double precision % integer");
		assert_eq!(
			refusal("(r + 1) % 2"),
			"42883 operator does not exist: double precision % integer"
		);
		assert_eq!(refusal("r % 1.5"), "42883 operator does not exist: real % numeric");
		assert_eq!(refusal("a % r"), "42883 operator does not exist: integer % real");
	}

	#[test]
	fn the_power_of_two_numbers_is_a_float_unless_a_numeric_is_one_of_them() {
		for (left, right, found) in [
			("a", "2", "double precision"),
			("b", "s", "double precision"),
			("a", "n", "numeric"),
			("n", "a", "numeric"),
			("n", "n", "numeric"),
			("n", "r", "double precision"),
			("r", "n", "double precision"),
			("r", "r", "double precision"),
			("r", "x", "double precision"),
			("2", "3", "double precision"),
			("2.5", "3", "numeric"),
			("2", "3.5", "numeric"),
		] {
			assert_eq!(
				refusal(&format!("{left} ^ {right}")),
				format!("42804 argument of CHECK must be type boolean, not type {found}"),
				"{left} ^ {right}"
			);
		}
	}

	#[test]
	fn a_number_and_a_literal_take_the_type_of_a_literal_by_how_it_is_written() {
		for (sql, found) in [
			("r + 1", "double precision"),
			("r + 1.5", "double precision"),
			("r + 1.5e0", "double precision"),
			("r + 1e0", "double precision"),
			("r + 3000000000", "double precision"),
			("r + 99999999999999999999", "double precision"),
			("s + 1", "integer"),
			("s + 3000000000", "bigint"),
			("s + 1.5", "numeric"),
			("s + 99999999999999999999", "numeric"),
			("a + 1e0", "numeric"),
			("n * 2", "numeric"),
			("2 * n", "numeric"),
			("1 + 1", "integer"),
			("1 + 1.5", "numeric"),
			("0x2A + 1", "integer"),
		] {
			assert_eq!(
				refusal(sql),
				format!("42804 argument of CHECK must be type boolean, not type {found}"),
				"{sql}"
			);
		}
	}

	#[test]
	fn a_string_constant_beside_a_number_is_read_as_the_type_of_the_operator() {
		for (sql, found) in [
			("s + '1'", "smallint"),
			("'1' + a", "integer"),
			("b * '2'", "bigint"),
			("n - '1.5'", "numeric"),
			("r / '2'", "real"),
			("x + '1e3'", "double precision"),
			("a % '3'", "integer"),
			("n ^ '2'", "numeric"),
			("a ^ '2'", "double precision"),
			("r ^ '2'", "double precision"),
			("a + ' 1 '", "integer"),
			("a + '+1'", "integer"),
			("a + '0x10'", "integer"),
			("n + '1_000'", "numeric"),
			("r + 'NaN'", "real"),
			("r + '-Infinity'", "real"),
			("n + '.5'", "numeric"),
			("n + '5.'", "numeric"),
		] {
			assert_eq!(
				refusal(sql),
				format!("42804 argument of CHECK must be type boolean, not type {found}"),
				"{sql}"
			);
		}
		for (sql, found, text) in [
			("r + 'x'", "real", "x"),
			("'x' + r", "real", "x"),
			("a + 'x'", "integer", "x"),
			("s + ''", "smallint", ""),
			("a + '1.5'", "integer", "1.5"),
			("b * '1e3'", "bigint", "1e3"),
			("a + '0x'", "integer", "0x"),
			("n + '1e'", "numeric", "1e"),
			("n + '.'", "numeric", "."),
			("n - '1 2'", "numeric", "1 2"),
			("a ^ 'x'", "double precision", "x"),
			("x * 'abc'", "double precision", "abc"),
		] {
			assert_eq!(
				refusal(sql),
				format!("22P02 invalid input syntax for type: {found}: \"{text}\""),
				"{sql}"
			);
		}
		// the operator is looked for before the constant is read
		assert_eq!(refusal("r % 'x'"), "42883 operator does not exist: real % unknown");
		assert_eq!(refusal("'x' % x"), "42883 operator does not exist: unknown % double precision");
	}

	#[test]
	fn the_arithmetic_of_a_type_that_is_not_certain_is_not_refused() {
		for sql in [
			"nope + 1",
			"1 + nope",
			"abs(r) + 1",
			"r + abs(a)",
			"d + 1",
			"t + 1",
			"f + 1",
			"j + 1",
			"r + NULL",
			"NULL % r",
			"'1' + '2'",
			"r & 1",
			"a << 1",
			"r % nope",
			"(r + nope) % 2",
			"-nope",
			"-t",
			"+f",
		] {
			assert!(said(sql).is_ok(), "{sql}");
		}
	}

	#[test]
	fn the_arithmetic_is_read_wherever_it_stands_in_the_condition() {
		for (sql, found) in [
			("(r + 1) * 2", "double precision"),
			("r + (x - 1)", "double precision"),
			("(r + r) + 1", "double precision"),
			("(r * 2)::text || 'x'", "text"),
			("r::float8", "double precision"),
			("r::real + r", "real"),
			("(s + s) + (s + a)", "integer"),
			("(a / 2) % 3", "integer"),
			("(n % 2) + r", "double precision"),
		] {
			assert_eq!(
				refusal(sql),
				format!("42804 argument of CHECK must be type boolean, not type {found}"),
				"{sql}"
			);
		}
		// inside an operator that reads a boolean, or one that reads no type at all
		assert_eq!(
			refusal("NOT (r + 1)"),
			"42804 argument of NOT must be type boolean, not type double precision"
		);
		assert_eq!(
			refusal("f AND r + r"),
			"42804 argument of AND must be type boolean, not type real"
		);
		assert_eq!(refusal("r % 2 > 1"), "42883 operator does not exist: real % integer");
		assert_eq!(refusal("a IN (1, r % 2)"), "42883 operator does not exist: real % integer");
		assert_eq!(
			refusal("a > 0 AND x % 2 = 1"),
			"42883 operator does not exist: double precision % integer"
		);
	}
}
