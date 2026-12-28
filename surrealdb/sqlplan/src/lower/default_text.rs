//! The value of a string literal that is the `DEFAULT` of a PostgreSQL column.
//!
//! PostgreSQL hands an untyped string literal to the input function of the column's type when the
//! table is created, so `boolean DEFAULT 'yes'` is true, `integer DEFAULT ' 0x1F '` is 31 and
//! `bytea DEFAULT '\xDEADBEEF'` is four bytes. [`read`] reads the text as those input functions do
//! for the types the engine holds as a kind of its own, and answers the value the field takes as
//! its default.
//!
//! A literal written as `'text'::type` is read as `type` reads it, and the value is then coerced
//! to the type of the column, as an assignment does: a `numeric(5,2)` column rounds the number
//! that `'1.999'::numeric` is to 2.00, and a `timestamp(0)` column rounds `'03:04:05.9'` to
//! `03:04:06`. A timestamp is taken to be in UTC where a zone is converted, as the engine reads a
//! text that names no zone.
//!
//! A text the input function rejects is rejected when the table is created, with the SQLSTATE
//! PostgreSQL answers where the planner has an error for it (see [`Rejection`]). A text that
//! PostgreSQL reads but the engine cannot hold, or that no reader here covers, is refused with
//! `0A000`: a refused default never becomes a different value.

use surrealdb_expr::expr::{Expr, Function, FunctionCall, Kind, Literal, ObjectEntry};
use surrealdb_expr::val::{Bytes, Interval};
use surrealdb_pgsql::ast::expr::TypeName;
use surrealdb_strand::Strand;

use super::ddl::map_pgsql_type;
use super::write::cast_to_kind;
use crate::error::PlanError;

/// Why a text is not the value of a type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Rejection {
	/// The text is not written as a value of the type (SQLSTATE `22P02`).
	Syntax,
	/// The text is written as a value that the type cannot hold: an integer wider than the column,
	/// a float that overflows or underflows to zero, a number with more digits than the precision
	/// of its column, a date that is not on the calendar. The planner has no error of its own for
	/// it, so it answers `22000`.
	Range,
	/// The hexadecimal text of a `bytea` is malformed (SQLSTATE `22023`), with the message of
	/// PostgreSQL.
	Hex(String),
	/// The text is a value PostgreSQL reads that the engine cannot hold or that no reader here
	/// covers (SQLSTATE `0A000`).
	Unsupported(&'static str),
}

impl Rejection {
	/// The planner error for `text` rejected as a value of the type `label`, in a column of the
	/// type `column`.
	fn into_error(self, label: &str, column: &str, text: &str) -> PlanError {
		match self {
			Self::Syntax => PlanError::InvalidTextRepresentation(format!("{label}: \"{text}\"")),
			Self::Range => PlanError::DataException(format!(
				"value \"{text}\" is out of range for type {label}"
			)),
			Self::Hex(message) => PlanError::InvalidParameterValue(message),
			Self::Unsupported(why) => {
				let article = if column == "integer" {
					"an"
				} else {
					"a"
				};
				PlanError::UnsupportedExpression(format!(
					"the default \"{text}\" of {article} {column} column: {why}"
				))
			}
		}
	}
}

/// How a column of a temporal type reads the text of a date or a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Temporal {
	/// `date`: the day, whatever time of day or zone the text carries.
	Date,
	/// `timestamp` without time zone: the wall-clock time, whatever zone the text carries.
	Timestamp,
	/// `timestamp with time zone`: the instant, in the zone the text names or else UTC.
	TimestampTz,
	/// `time` and `time with time zone`: a time of day, which has no date to read.
	TimeOfDay,
}

impl Temporal {
	/// The temporal type a column of `data_type` is, if it is one of them.
	fn of(data_type: &TypeName) -> Option<Self> {
		let name = data_type.name.parts.last()?.to_ascii_lowercase();
		if name == "date" {
			Some(Self::Date)
		} else if name == "timestamptz"
			|| (name.starts_with("timestamp") && name.contains("with time zone"))
		{
			Some(Self::TimestampTz)
		} else if name.starts_with("timestamp") {
			Some(Self::Timestamp)
		} else if name.starts_with("time") {
			Some(Self::TimeOfDay)
		} else {
			None
		}
	}

	/// The name PostgreSQL gives the type in its messages.
	fn label(self) -> &'static str {
		match self {
			Self::Date => "date",
			Self::Timestamp => "timestamp",
			Self::TimestampTz => "timestamp with time zone",
			Self::TimeOfDay => "time",
		}
	}
}

/// A temporal type as a column or a cast declares it: which one, the number of fractional-second
/// digits a timestamp or a time of day keeps, and whether it carries a time zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Declared {
	temporal: Temporal,
	/// The declared precision, at most [`MAX_TIMESTAMP_PRECISION`]; `None` keeps the microsecond.
	precision: Option<u32>,
	/// Whether the type is `timestamp with time zone` or `time with time zone`.
	zoned: bool,
}

impl Declared {
	/// The temporal type `data_type` declares, if it is one.
	fn of(data_type: &TypeName) -> Option<Self> {
		let temporal = Temporal::of(data_type)?;
		// PostgreSQL reduces a precision above the maximum to the maximum; a date has none.
		let precision = match temporal {
			Temporal::Timestamp | Temporal::TimestampTz | Temporal::TimeOfDay => data_type
				.modifiers
				.first()
				.and_then(|modifier| modifier.trim().parse::<u64>().ok())
				.map(|precision| precision.min(u64::from(MAX_TIMESTAMP_PRECISION)) as u32),
			Temporal::Date => None,
		};
		let name = data_type.name.parts.last()?.to_ascii_lowercase();
		let zoned = temporal == Temporal::TimestampTz
			|| (temporal == Temporal::TimeOfDay
				&& (name == "timetz" || name.contains("with time zone")));
		Some(Self {
			temporal,
			precision,
			zoned,
		})
	}
}

/// The default that `text`, written as a string literal for a column of `data_type`, is: the
/// literal for a boolean, bytes or an integer, and for any other type the canonical text of the
/// value cast to the kind of the column. `cast` is the type the literal is explicitly cast to, if
/// any: the text is read as that type reads it and the value is then coerced to the column's type.
/// A cast between two number types of different kinds converts the number as PostgreSQL does (see
/// [`read_number_as`]).
///
/// `None` when the text stays as it is: a column of a type that the engine holds as text, as an
/// array, as a document or as no kind of its own keeps the literal, and so does a literal cast to
/// a type of another kind than its column, unless both types are numbers.
pub(super) fn read(
	data_type: &TypeName,
	cast: Option<&TypeName>,
	text: &str,
) -> Result<Option<Expr>, PlanError> {
	let kind = map_pgsql_type(data_type);
	let source = cast.unwrap_or(data_type);
	let source_kind = map_pgsql_type(source);
	if is_money(data_type) || is_money(source) {
		return Ok(None);
	}
	if is_json_type(data_type) && (cast.is_none() || is_json_type(source)) {
		let is_jsonb =
			data_type.name.parts.last().is_some_and(|name| name.eq_ignore_ascii_case("jsonb"));
		return read_json_default(text, is_jsonb).map(Some);
	}
	if !same_reading(&source_kind, &kind) {
		return read_number_as(data_type, source, &kind, &source_kind, text);
	}
	if matches!(kind, Kind::Array(..)) {
		return read_array(source, text).map(Some);
	}
	let source_temporal = Declared::of(source).filter(|_| is_temporal_kind(&source_kind));
	let temporal = Declared::of(data_type).filter(|_| is_temporal_kind(&kind));
	let source_label = type_label(&kind, source_temporal.map(|declared| declared.temporal));
	let label = type_label(&kind, temporal.map(|declared| declared.temporal));
	let cast_text = |canonical: String| {
		cast_to_kind(kind.clone(), Expr::Literal(Literal::String(Strand::from(canonical))))
	};
	let value = if matches!(kind, Kind::Bool) {
		read_bool(text).map(|value| Expr::Literal(Literal::Bool(value)))
	} else if matches!(kind, Kind::Bytes) {
		read_bytea(text).map(|bytes| Expr::Literal(Literal::Bytes(Bytes::from(bytes))))
	} else if matches!(kind, Kind::I16) {
		read_integer(text, 16).map(|value| Expr::Literal(Literal::I16(value as i16)))
	} else if matches!(kind, Kind::I32) {
		read_integer(text, 32).map(|value| Expr::Literal(Literal::I32(value as i32)))
	} else if matches!(kind, Kind::Int) {
		read_integer(text, 64).map(|value| Expr::Literal(Literal::Integer(value)))
	} else if matches!(kind, Kind::F32) {
		read_float(text, true).map(cast_text)
	} else if matches!(kind, Kind::Float) {
		read_float(text, false).map(cast_text)
	} else if is_decimal_kind(&kind) {
		let held = Held::of(&kind);
		match read_numeric(text, &numeric_typmods(cast, data_type), held) {
			Ok(canonical) => Ok(cast_text(canonical)),
			Err(Rejection::Range) if cast.is_none() => {
				// PostgreSQL reads an uncast string literal against unconstrained `numeric` when
				// defining the column and defers the column's precision/scale check until a row
				// evaluates the default.
				read_numeric(text, &[], held).map(cast_text)
			}
			Err(err) => Err(err),
		}
	} else if matches!(kind, Kind::Uuid) {
		read_uuid(text).map(cast_text)
	} else if matches!(kind, Kind::Interval) {
		read_interval(text).map(|interval| Expr::Literal(Literal::Interval(interval)))
	} else if let (Some(source), Some(destination)) = (source_temporal, temporal) {
		if source.temporal == Temporal::TimeOfDay && destination.temporal == Temporal::TimeOfDay {
			read_time_of_day(text, source, destination)
				.map(|time| Expr::Literal(Literal::Time(time)))
		} else {
			read_temporal(text, source, destination).map(cast_text)
		}
	} else {
		return Ok(None);
	};
	value.map(Some).map_err(|rejection| rejection.into_error(source_label, label, text))
}

/// Whether `kind` is one of the two kinds that hold a `numeric`: `decimal` up to 28 digits and
/// `bigdecimal` beyond.
fn is_decimal_kind(kind: &Kind) -> bool {
	matches!(kind, Kind::Decimal | Kind::BigDecimal)
}

/// Whether `kind` holds a date, a time of day, a timestamp or a timestamp with time zone.
fn is_temporal_kind(kind: &Kind) -> bool {
	matches!(kind, Kind::Date | Kind::Time | Kind::Timestamp | Kind::Datetime)
}

/// Whether two types held as `a` and `b` are read as one type: the same kind, the two kinds of a
/// `numeric`, or two of the temporal kinds, which convert into each other as their types do.
fn same_reading(a: &Kind, b: &Kind) -> bool {
	a == b
		|| (is_decimal_kind(a) && is_decimal_kind(b))
		|| (is_temporal_kind(a) && is_temporal_kind(b))
}

/// Whether `data_type` is `money`, which is held as a decimal but reads currency text, not the
/// text of a `numeric`.
fn is_money(data_type: &TypeName) -> bool {
	data_type.name.parts.last().is_some_and(|name| name.eq_ignore_ascii_case("money"))
}

/// Whether `data_type` is a scalar `json` or `jsonb` column (not an array).
fn is_json_type(data_type: &TypeName) -> bool {
	data_type.array_bounds.is_empty()
		&& data_type.name.parts.last().is_some_and(|name| {
			name.eq_ignore_ascii_case("json") || name.eq_ignore_ascii_case("jsonb")
		})
}

/// A number as a cast of a string literal to an integer, float or numeric type reads it.
#[derive(Debug, Clone, PartialEq)]
enum Number {
	Integer(i64),
	/// A float, as the exact value of the `real` or `double precision` it is.
	Float {
		value: f64,
		single: bool,
	},
	/// A decimal: its sign, its digits and the power of ten they are multiplied by.
	Decimal {
		negative: bool,
		digits: Vec<u8>,
		exponent: i64,
	},
}

/// Whether `kind` is held by an integer, float or numeric type.
fn is_number_kind(kind: &Kind) -> bool {
	matches!(kind, Kind::I16 | Kind::I32 | Kind::Int | Kind::F32 | Kind::Float)
		|| is_decimal_kind(kind)
}

/// The default that `text`, cast to the number type `source` held as `source_kind`, is for a
/// column of the number type `data_type` held as another `kind`: the number as `source` reads it,
/// converted to the type of the column as PostgreSQL converts it when it assigns the value.
///
/// A number goes to an integer type rounded, half away from zero from a `numeric` and half to
/// even from a float, and refused when it does not fit; to a float type as the nearest value,
/// refused when it overflows, or underflows to zero from a number that is not zero; to `numeric`
/// as the digits that PostgreSQL keeps, rounded to the precision and scale of the column. A `NaN`
/// or an infinity is refused by an integer and by `numeric`, and passes from float to float.
///
/// `None` when `source` or the column is no number type.
fn read_number_as(
	data_type: &TypeName,
	source: &TypeName,
	kind: &Kind,
	source_kind: &Kind,
	text: &str,
) -> Result<Option<Expr>, PlanError> {
	if !is_number_kind(kind) || !is_number_kind(source_kind) {
		return Ok(None);
	}
	let source_label = type_label(source_kind, None);
	let label = type_label(kind, None);
	let number = read_source_number(source_kind, numeric_typmod(source), text)
		.map_err(|rejection| rejection.into_error(source_label, label, text))?;
	assign_number(&number, kind, numeric_typmod(data_type))
		.map(Some)
		.map_err(|rejection| rejection.into_error(label, label, text))
}

/// The number that `text` is for a number type held as `source_kind`, which rounds a `numeric` to
/// `typmod`, the precision and the scale it declares.
fn read_source_number(
	source_kind: &Kind,
	typmod: Option<(i64, i64)>,
	text: &str,
) -> Result<Number, Rejection> {
	if matches!(source_kind, Kind::I16) {
		read_integer(text, 16).map(Number::Integer)
	} else if matches!(source_kind, Kind::I32) {
		read_integer(text, 32).map(Number::Integer)
	} else if matches!(source_kind, Kind::Int) {
		read_integer(text, 64).map(Number::Integer)
	} else if matches!(source_kind, Kind::F32) {
		read_float_value(text, true)
	} else if matches!(source_kind, Kind::Float) {
		read_float_value(text, false)
	} else {
		let (negative, digits, exponent) = read_numeric_digits(text, typmod.as_slice())?;
		Ok(Number::Decimal {
			negative,
			digits,
			exponent,
		})
	}
}

/// The float that `text` is for `real` (`single`) or `double precision`.
fn read_float_value(text: &str, single: bool) -> Result<Number, Rejection> {
	Ok(Number::Float {
		value: float_value(text, single)?,
		single,
	})
}

/// The value of the `real` (`single`) or `double precision` that `text` is, a `real` as the
/// `double precision` that holds it exactly.
fn float_value(text: &str, single: bool) -> Result<f64, Rejection> {
	let number = read_float(text, single)?;
	if number.ends_with("NaN") {
		Ok(f64::NAN)
	} else if let Some(infinity) = number.strip_suffix("Infinity") {
		Ok(if infinity == "-" {
			f64::NEG_INFINITY
		} else {
			f64::INFINITY
		})
	} else if single {
		number.parse::<f32>().map(f64::from).map_err(|_| Rejection::Syntax)
	} else {
		number.parse::<f64>().map_err(|_| Rejection::Syntax)
	}
}

/// The value of `number` assigned to a column held as `kind`, which rounds a `numeric` to
/// `typmod`, the precision and the scale it declares.
fn assign_number(
	number: &Number,
	kind: &Kind,
	typmod: Option<(i64, i64)>,
) -> Result<Expr, Rejection> {
	let string = |text: String| Expr::Literal(Literal::String(Strand::from(text)));
	if matches!(kind, Kind::I16) {
		assign_integer(number, 16).map(|value| Expr::Literal(Literal::I16(value as i16)))
	} else if matches!(kind, Kind::I32) {
		assign_integer(number, 32).map(|value| Expr::Literal(Literal::I32(value as i32)))
	} else if matches!(kind, Kind::Int) {
		assign_integer(number, 64).map(|value| Expr::Literal(Literal::Integer(value)))
	} else if matches!(kind, Kind::F32) {
		assign_float(number, true).map(|text| cast_to_kind(kind.clone(), string(text)))
	} else if matches!(kind, Kind::Float) {
		assign_float(number, false).map(|text| cast_to_kind(kind.clone(), string(text)))
	} else {
		read_numeric(&number_text(number), typmod.as_slice(), Held::of(kind))
			.map(|text| cast_to_kind(kind.clone(), string(text)))
	}
}

/// The integer of `bits` bits (16, 32 or 64) that `number` is assigned as: a float is rounded
/// half to even and a decimal half away from zero, and what does not fit, `NaN` and the
/// infinities included, is out of range.
fn assign_integer(number: &Number, bits: u32) -> Result<i64, Rejection> {
	let limit = 1i128 << (bits - 1);
	let value = match number {
		Number::Integer(value) => i128::from(*value),
		Number::Float {
			value,
			..
		} => {
			let rounded = value.round_ties_even();
			if !(rounded >= -(limit as f64) && rounded < limit as f64) {
				return Err(Rejection::Range);
			}
			rounded as i128
		}
		Number::Decimal {
			negative,
			digits,
			exponent,
		} => {
			let (digits, exponent) = apply_typmod(digits.clone(), *exponent, i64::MAX, 0)?;
			let count = i64::try_from(digits.len()).map_err(|_| Rejection::Range)?;
			if count == 0 {
				0
			} else if count + exponent > 19 {
				return Err(Rejection::Range);
			} else {
				let magnitude =
					digits.iter().fold(0i128, |value, &digit| value * 10 + i128::from(digit))
						* 10i128.pow(exponent.max(0) as u32);
				if *negative {
					-magnitude
				} else {
					magnitude
				}
			}
		}
	};
	if value < -limit || value >= limit {
		return Err(Rejection::Range);
	}
	Ok(value as i64)
}

/// The text of the `real` (`single`) or `double precision` that `number` is assigned as: the
/// nearest value, which must not overflow, and must not underflow to zero from a number that is
/// not zero.
fn assign_float(number: &Number, single: bool) -> Result<String, Rejection> {
	let value = match number {
		Number::Integer(value) if single => f64::from(*value as f32),
		Number::Integer(value) => *value as f64,
		Number::Float {
			value,
			..
		} if single => {
			let narrowed = *value as f32;
			if (narrowed.is_infinite() && value.is_finite())
				|| (narrowed == 0.0 && *value != 0.0 && !value.is_nan())
			{
				return Err(Rejection::Range);
			}
			f64::from(narrowed)
		}
		Number::Float {
			value,
			..
		} => *value,
		Number::Decimal {
			..
		} => float_value(&number_text(number), single)?,
	};
	Ok(if value.is_nan() {
		"NaN".to_owned()
	} else if value.is_infinite() {
		format!(
			"{}Infinity",
			if value < 0.0 {
				"-"
			} else {
				""
			}
		)
	} else if single {
		format!("{:e}", value as f32)
	} else {
		format!("{value:e}")
	})
}

/// `text`, a float in exponent form such as `1.50000e3`, without the zeros that end its mantissa:
/// `1.5e3`.
fn without_trailing_zeros(text: &str) -> String {
	match text.split_once('e') {
		Some((mantissa, exponent)) if mantissa.contains('.') => {
			format!("{}e{exponent}", mantissa.trim_end_matches('0').trim_end_matches('.'))
		}
		Some(_) | None => text.to_owned(),
	}
}

/// The text of `number` as `numeric_in` reads it, with the digits that PostgreSQL keeps when it
/// converts a float to `numeric`: 6 significant digits of a `real` and 15 of a `double precision`,
/// without the zeros that end them, so the scale is that of the shortest such text.
fn number_text(number: &Number) -> String {
	match number {
		Number::Integer(value) => value.to_string(),
		Number::Float {
			value,
			..
		} if value.is_nan() => "NaN".to_owned(),
		Number::Float {
			value,
			..
		} if value.is_infinite() => {
			if *value < 0.0 {
				"-Infinity".to_owned()
			} else {
				"Infinity".to_owned()
			}
		}
		Number::Float {
			value,
			single: true,
		} => without_trailing_zeros(&format!("{:.5e}", *value as f32)),
		Number::Float {
			value,
			single: false,
		} => without_trailing_zeros(&format!("{value:.14e}")),
		Number::Decimal {
			negative,
			digits,
			exponent,
		} => {
			let digits: String = digits.iter().map(|&digit| char::from(b'0' + digit)).collect();
			let digits = digits.trim_start_matches('0');
			if digits.is_empty() {
				"0".to_owned()
			} else {
				format!(
					"{}{digits}e{exponent}",
					if *negative {
						"-"
					} else {
						""
					}
				)
			}
		}
	}
}

/// The name PostgreSQL gives, in its messages, the type that is held as `kind`.
fn type_label(kind: &Kind, temporal: Option<Temporal>) -> &'static str {
	if let Some(temporal) = temporal {
		temporal.label()
	} else if matches!(kind, Kind::Bool) {
		"boolean"
	} else if matches!(kind, Kind::Bytes) {
		"bytea"
	} else if matches!(kind, Kind::I16) {
		"smallint"
	} else if matches!(kind, Kind::I32) {
		"integer"
	} else if matches!(kind, Kind::Int) {
		"bigint"
	} else if matches!(kind, Kind::F32) {
		"real"
	} else if matches!(kind, Kind::Float) {
		"double precision"
	} else if is_decimal_kind(kind) {
		"numeric"
	} else if matches!(kind, Kind::Uuid) {
		"uuid"
	} else if matches!(kind, Kind::Interval) {
		"interval"
	} else {
		"text"
	}
}

/// The characters that PostgreSQL's input functions skip around a value (the C `isspace`).
fn is_space(byte: u8) -> bool {
	matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// `text` without the white space around it.
fn trimmed(text: &str) -> &[u8] {
	let bytes = text.as_bytes();
	let start = bytes.iter().position(|&b| !is_space(b)).unwrap_or(bytes.len());
	let end = bytes.iter().rposition(|&b| !is_space(b)).map_or(start, |last| last + 1);
	&bytes[start..end]
}

/// Whether `text` is `word`, or a prefix of it, ignoring case. The empty text is not.
fn is_prefix_of(text: &[u8], word: &str) -> bool {
	!text.is_empty()
		&& text.len() <= word.len()
		&& word.as_bytes()[..text.len()].eq_ignore_ascii_case(text)
}

/// A boolean as `boolin` reads it: `true`, `false`, `yes`, `no`, `on`, `off`, `1` and `0`, in any
/// case, with any unique prefix of `true`, `false`, `yes` and `no`, and white space around it.
pub(super) fn read_bool(text: &str) -> Result<bool, Rejection> {
	let value = trimmed(text);
	let Some(first) = value.first().map(u8::to_ascii_lowercase) else {
		return Err(Rejection::Syntax);
	};
	let is_word = |word: &str| value.eq_ignore_ascii_case(word.as_bytes());
	match first {
		b't' if is_prefix_of(value, "true") => Ok(true),
		b'f' if is_prefix_of(value, "false") => Ok(false),
		b'y' if is_prefix_of(value, "yes") => Ok(true),
		b'n' if is_prefix_of(value, "no") => Ok(false),
		b'o' if is_word("on") => Ok(true),
		b'o' if is_word("of") || is_word("off") => Ok(false),
		b'1' if value.len() == 1 => Ok(true),
		b'0' if value.len() == 1 => Ok(false),
		_ => Err(Rejection::Syntax),
	}
}

/// What `array_in` makes of the text of an array literal that is not a value.
enum ArrayText {
	/// The text is not written as an array (SQLSTATE `22P02`).
	Malformed,
	/// The text is an array PostgreSQL reads that no reader here covers: more than one dimension,
	/// or explicit bounds.
	Unsupported,
}

/// The elements of the one-dimensional array literal `text`, as `array_in` reads it: braces around
/// elements separated by commas, an element bare or in double quotes, a backslash escaping the
/// character after it, white space around a bare element skipped, and a bare `NULL` (in any case)
/// standing for NULL, which is `None`. A quoted `"NULL"` is the text.
fn array_elements(text: &str) -> Result<Vec<Option<String>>, ArrayText> {
	let body = text.trim_matches(|c: char| c.is_ascii() && is_space(c as u8));
	if body.starts_with('[') {
		return Err(ArrayText::Unsupported);
	}
	let inner = body
		.strip_prefix('{')
		.and_then(|rest| rest.strip_suffix('}'))
		.ok_or(ArrayText::Malformed)?;
	let mut elements = Vec::new();
	let mut chars = inner.chars().peekable();
	let skip_space = |chars: &mut std::iter::Peekable<std::str::Chars<'_>>| {
		while chars.next_if(|c| c.is_ascii() && is_space(*c as u8)).is_some() {}
	};
	skip_space(&mut chars);
	if chars.peek().is_none() {
		return Ok(elements);
	}
	loop {
		skip_space(&mut chars);
		let mut element = String::new();
		let mut quoted = false;
		match chars.peek() {
			Some('{') => return Err(ArrayText::Unsupported),
			Some('"') => {
				quoted = true;
				chars.next();
				loop {
					match chars.next().ok_or(ArrayText::Malformed)? {
						'"' => break,
						'\\' => element.push(chars.next().ok_or(ArrayText::Malformed)?),
						c => element.push(c),
					}
				}
			}
			_ => {
				// A bare element ends at a comma; its trailing white space is not part of it,
				// unless a backslash escaped it.
				let mut kept = 0;
				while let Some(&c) = chars.peek() {
					if c == ',' {
						break;
					}
					if matches!(c, '{' | '}' | '"') {
						return Err(ArrayText::Malformed);
					}
					chars.next();
					if c == '\\' {
						element.push(chars.next().ok_or(ArrayText::Malformed)?);
						quoted = true;
						kept = element.len();
					} else {
						element.push(c);
						if !(c.is_ascii() && is_space(c as u8)) {
							kept = element.len();
						}
					}
				}
				element.truncate(kept);
				if element.is_empty() && !quoted {
					return Err(ArrayText::Malformed);
				}
			}
		}
		skip_space(&mut chars);
		elements.push((quoted || !element.eq_ignore_ascii_case("null")).then_some(element));
		match chars.next() {
			None => return Ok(elements),
			Some(',') => {}
			Some(_) => return Err(ArrayText::Malformed),
		}
	}
}

/// The default that the array literal `text` is for a column of the array type `array`: an array of
/// the elements, each read as its own type reads it (see [`read`]). A bare text element is held as
/// it is, which is how a column of a type that no kind of its own holds (an enum) takes its label.
///
/// A literal of more than one dimension, one with explicit bounds, one with an element that is
/// NULL (a column of an array type holds none), and one of a type whose text no reader here covers
/// (`json`) is refused with `0A000`; a literal that is not an array is `22P02`.
fn read_array(array: &TypeName, text: &str) -> Result<Expr, PlanError> {
	let unsupported = |why: &str| {
		PlanError::UnsupportedExpression(format!(
			"the default \"{text}\" of an array column: {why}"
		))
	};
	let mut element_type = array.clone();
	element_type.array_bounds.pop();
	if !element_type.array_bounds.is_empty() {
		return Err(unsupported("an array of more than one dimension is not read"));
	}
	let elements = array_elements(text).map_err(|why| match why {
		ArrayText::Malformed => {
			PlanError::InvalidTextRepresentation(format!("malformed array literal: \"{text}\""))
		}
		ArrayText::Unsupported => {
			unsupported("an array of more than one dimension or with explicit bounds is not read")
		}
	})?;
	let element_kind = map_pgsql_type(&element_type);
	let is_json = element_type
		.name
		.parts
		.last()
		.is_some_and(|name| matches!(name.to_ascii_lowercase().as_str(), "json" | "jsonb"));
	let mut values = Vec::with_capacity(elements.len());
	for element in elements {
		let Some(element) = element else {
			return Err(unsupported("an array column does not hold an element that is NULL"));
		};
		if matches!(element_kind, Kind::String) || (matches!(element_kind, Kind::Any) && !is_json) {
			values.push(Expr::Literal(Literal::String(Strand::from(element.as_str()))));
		} else if is_json {
			values.push(read_json_expr(&element)?);
		} else if let Some(value) = read(&element_type, None, &element)? {
			values.push(value);
		} else {
			return Err(unsupported(
				"the elements of the array are of a type whose text is not read",
			));
		}
	}
	Ok(Expr::Literal(Literal::Array(values)))
}

/// Validate JSON text for a PostgreSQL `json` or `jsonb` column default and return
/// `encoding::json::decode(<text>)`. For `jsonb`, object keys are sorted and spacing normalized to
/// match PostgreSQL's canonical `jsonb` text form.
pub(super) fn read_json_default(text: &str, is_jsonb: bool) -> Result<Expr, PlanError> {
	let parsed = read_json_expr(text)?;
	let stored = if is_jsonb {
		format_canonical_jsonb(&parsed)
	} else {
		text.to_owned()
	};
	Ok(Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("encoding::json::decode".to_owned()),
		arguments: vec![Expr::Literal(Literal::String(Strand::from(stored)))],
	})))
}

/// Format a parsed JSON literal expression in PostgreSQL `jsonb` canonical form (object keys
/// sorted by length then lexicographically, `": "` and `", "` separators).
fn format_canonical_jsonb(expr: &Expr) -> String {
	if let Expr::Literal(lit) = expr {
		if matches!(lit, Literal::Null) {
			return "null".to_owned();
		}
		if let Literal::Bool(b) = lit {
			return b.to_string();
		}
		if let Literal::Integer(n) = lit {
			return n.to_string();
		}
		if let Literal::Float(f) = lit {
			return f.to_string();
		}
		if let Literal::Decimal(d) = lit {
			return d.to_string();
		}
		if let Literal::String(s) = lit {
			let mut out = String::with_capacity(s.len() + 2);
			out.push('"');
			for ch in s.as_str().chars() {
				match ch {
					'"' => out.push_str("\\\""),
					'\\' => out.push_str("\\\\"),
					'\n' => out.push_str("\\n"),
					'\r' => out.push_str("\\r"),
					'\t' => out.push_str("\\t"),
					'\u{08}' => out.push_str("\\b"),
					'\u{0C}' => out.push_str("\\f"),
					c if (c as u32) < 0x20 => {
						out.push_str(&format!("\\u{:04x}", c as u32));
					}
					c => out.push(c),
				}
			}
			out.push('"');
			return out;
		}
		if let Literal::Array(items) = lit {
			let inner: Vec<String> = items.iter().map(format_canonical_jsonb).collect();
			return format!("[{}]", inner.join(", "));
		}
		if let Literal::Object(entries) = lit {
			let mut sorted: Vec<&ObjectEntry> = entries.iter().collect();
			sorted.sort_by(|a, b| {
				a.key.len().cmp(&b.key.len()).then_with(|| a.key.as_str().cmp(b.key.as_str()))
			});
			let inner: Vec<String> = sorted
				.into_iter()
				.map(|e| {
					let k = format_canonical_jsonb(&Expr::Literal(Literal::String(e.key.clone())));
					let v = format_canonical_jsonb(&e.value);
					format!("{k}: {v}")
				})
				.collect();
			return format!("{{{}}}", inner.join(", "));
		}
	}
	"null".to_owned()
}

/// Parse a JSON document text into a SurrealQL literal expression, rejecting malformed JSON with
/// PostgreSQL's `22P02` (`invalid input syntax for type json`).
fn read_json_expr(text: &str) -> Result<Expr, PlanError> {
	struct JsonParser<'a> {
		bytes: &'a [u8],
		pos: usize,
	}
	impl<'a> JsonParser<'a> {
		fn skip_ws(&mut self) {
			while let Some(&b) = self.bytes.get(self.pos) {
				if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
					self.pos += 1;
				} else {
					break;
				}
			}
		}
		fn peek(&self) -> Option<u8> {
			self.bytes.get(self.pos).copied()
		}
		fn parse_value(&mut self) -> Result<Expr, ()> {
			self.skip_ws();
			match self.peek().ok_or(())? {
				b'n' => {
					if self.bytes[self.pos..].starts_with(b"null") {
						self.pos += 4;
						Ok(Expr::Literal(Literal::Null))
					} else {
						Err(())
					}
				}
				b't' => {
					if self.bytes[self.pos..].starts_with(b"true") {
						self.pos += 4;
						Ok(Expr::Literal(Literal::Bool(true)))
					} else {
						Err(())
					}
				}
				b'f' => {
					if self.bytes[self.pos..].starts_with(b"false") {
						self.pos += 5;
						Ok(Expr::Literal(Literal::Bool(false)))
					} else {
						Err(())
					}
				}
				b'"' => {
					Ok(Expr::Literal(Literal::String(Strand::from(self.parse_string()?.as_str()))))
				}
				b'[' => self.parse_array(),
				b'{' => self.parse_object(),
				b'-' | b'0'..=b'9' => self.parse_number(),
				_ => Err(()),
			}
		}
		fn parse_string(&mut self) -> Result<String, ()> {
			if self.peek() != Some(b'"') {
				return Err(());
			}
			self.pos += 1;
			let mut out = String::new();
			while let Some(&b) = self.bytes.get(self.pos) {
				if b == b'"' {
					self.pos += 1;
					return Ok(out);
				}
				if b == b'\\' {
					self.pos += 1;
					let esc = *self.bytes.get(self.pos).ok_or(())?;
					self.pos += 1;
					match esc {
						b'"' => out.push('"'),
						b'\\' => out.push('\\'),
						b'/' => out.push('/'),
						b'b' => out.push('\x08'),
						b'f' => out.push('\x0C'),
						b'n' => out.push('\n'),
						b'r' => out.push('\r'),
						b't' => out.push('\t'),
						b'u' => {
							let hex = std::str::from_utf8(
								self.bytes.get(self.pos..self.pos + 4).ok_or(())?,
							)
							.map_err(|_| ())?;
							let code = u16::from_str_radix(hex, 16).map_err(|_| ())?;
							self.pos += 4;
							if (0xD800..=0xDBFF).contains(&code) {
								if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
									return Err(());
								}
								self.pos += 2;
								let hex2 = std::str::from_utf8(
									self.bytes.get(self.pos..self.pos + 4).ok_or(())?,
								)
								.map_err(|_| ())?;
								let low = u16::from_str_radix(hex2, 16).map_err(|_| ())?;
								if !(0xDC00..=0xDFFF).contains(&low) {
									return Err(());
								}
								self.pos += 4;
								let cp = 0x10000
									+ ((u32::from(code) - 0xD800) << 10)
									+ (u32::from(low) - 0xDC00);
								out.push(char::from_u32(cp).ok_or(())?);
							} else {
								out.push(char::from_u32(u32::from(code)).ok_or(())?);
							}
						}
						_ => return Err(()),
					}
				} else if b < 0x20 {
					return Err(());
				} else {
					let rest = std::str::from_utf8(&self.bytes[self.pos..]).map_err(|_| ())?;
					let ch = rest.chars().next().ok_or(())?;
					out.push(ch);
					self.pos += ch.len_utf8();
				}
			}
			Err(())
		}
		fn parse_number(&mut self) -> Result<Expr, ()> {
			let start = self.pos;
			if self.peek() == Some(b'-') {
				self.pos += 1;
			}
			match self.peek().ok_or(())? {
				b'0' => self.pos += 1,
				b'1'..=b'9' => {
					self.pos += 1;
					while matches!(self.peek(), Some(b'0'..=b'9')) {
						self.pos += 1;
					}
				}
				_ => return Err(()),
			}
			let mut is_float = false;
			if self.peek() == Some(b'.') {
				is_float = true;
				self.pos += 1;
				if !matches!(self.peek(), Some(b'0'..=b'9')) {
					return Err(());
				}
				while matches!(self.peek(), Some(b'0'..=b'9')) {
					self.pos += 1;
				}
			}
			if matches!(self.peek(), Some(b'e' | b'E')) {
				is_float = true;
				self.pos += 1;
				if matches!(self.peek(), Some(b'+' | b'-')) {
					self.pos += 1;
				}
				if !matches!(self.peek(), Some(b'0'..=b'9')) {
					return Err(());
				}
				while matches!(self.peek(), Some(b'0'..=b'9')) {
					self.pos += 1;
				}
			}
			let slice = std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| ())?;
			if !is_float && let Ok(i) = slice.parse::<i64>() {
				return Ok(Expr::Literal(Literal::Integer(i)));
			}
			let f = slice.parse::<f64>().map_err(|_| ())?;
			if !f.is_finite() {
				return Err(());
			}
			Ok(Expr::Literal(Literal::Float(f)))
		}
		fn parse_array(&mut self) -> Result<Expr, ()> {
			self.pos += 1;
			self.skip_ws();
			let mut items = Vec::new();
			if self.peek() == Some(b']') {
				self.pos += 1;
				return Ok(Expr::Literal(Literal::Array(items)));
			}
			loop {
				items.push(self.parse_value()?);
				self.skip_ws();
				match self.peek() {
					Some(b',') => self.pos += 1,
					Some(b']') => {
						self.pos += 1;
						return Ok(Expr::Literal(Literal::Array(items)));
					}
					_ => return Err(()),
				}
			}
		}
		fn parse_object(&mut self) -> Result<Expr, ()> {
			self.pos += 1;
			self.skip_ws();
			let mut entries = Vec::new();
			if self.peek() == Some(b'}') {
				self.pos += 1;
				return Ok(Expr::Literal(Literal::Object(entries)));
			}
			loop {
				self.skip_ws();
				let key = self.parse_string()?;
				self.skip_ws();
				if self.peek() != Some(b':') {
					return Err(());
				}
				self.pos += 1;
				let value = self.parse_value()?;
				entries.push(ObjectEntry {
					key: Strand::from(key.as_str()),
					value,
				});
				self.skip_ws();
				match self.peek() {
					Some(b',') => self.pos += 1,
					Some(b'}') => {
						self.pos += 1;
						return Ok(Expr::Literal(Literal::Object(entries)));
					}
					_ => return Err(()),
				}
			}
		}
	}
	let mut parser = JsonParser {
		bytes: text.as_bytes(),
		pos: 0,
	};
	let expr = parser.parse_value().map_err(|()| {
		PlanError::InvalidTextRepresentation(format!(
			"invalid input syntax for type json: \"{text}\""
		))
	})?;
	parser.skip_ws();
	if parser.pos != parser.bytes.len() {
		return Err(PlanError::InvalidTextRepresentation(format!(
			"invalid input syntax for type json: \"{text}\""
		)));
	}
	Ok(expr)
}

/// The interval that the text of an `interval` value is, in the spellings the engine reads: the
/// PostgreSQL unit form (`1 year 2 mons 3 days 04:05:06`, with an optional `ago`), the clock form
/// (`00:00:01`) and the ISO 8601 form (`P1Y2M3DT4H5M6S`). A text that none of them reads is not a
/// value of the type.
fn read_interval(text: &str) -> Result<Interval, Rejection> {
	text.parse::<Interval>().map_err(|_| Rejection::Syntax)
}

/// The value of a digit of `base` (2, 8, 10 or 16), if `byte` is one.
fn digit_value(byte: u8, base: u128) -> Option<u128> {
	let value = char::from(byte).to_digit(16)?;
	(u128::from(value) < base).then_some(u128::from(value))
}

/// An integer of `bits` bits (16, 32 or 64) as `int2in`, `int4in` and `int8in` read it: white
/// space around an optional sign and the digits, which may be written in hexadecimal (`0x`),
/// octal (`0o`) or binary (`0b`), with a single underscore between two digits.
pub(super) fn read_integer(text: &str, bits: u32) -> Result<i64, Rejection> {
	let bytes = text.as_bytes();
	let mut at = bytes.iter().position(|&b| !is_space(b)).unwrap_or(bytes.len());
	let negative = bytes.get(at) == Some(&b'-');
	if negative || bytes.get(at) == Some(&b'+') {
		at += 1;
	}
	let (base, first) = match (bytes.get(at), bytes.get(at + 1)) {
		(Some(b'0'), Some(b'x' | b'X')) => (16, at + 2),
		(Some(b'0'), Some(b'o' | b'O')) => (8, at + 2),
		(Some(b'0'), Some(b'b' | b'B')) => (2, at + 2),
		_ => (10, at),
	};
	// The magnitude of the lowest value of the type: the most a negative number may reach.
	let limit = 1u128 << (bits - 1);
	let mut magnitude = 0u128;
	at = first;
	while let Some(&byte) = bytes.get(at) {
		if let Some(digit) = digit_value(byte, base) {
			if magnitude > limit / base {
				return Err(Rejection::Range);
			}
			magnitude = magnitude * base + digit;
			at += 1;
		} else if byte == b'_' {
			// An underscore is followed by a digit, and it may not start the digits of a decimal
			// number; it may follow a `0x`, `0o` or `0b` prefix.
			if (base == 10 && at == first)
				|| bytes.get(at + 1).and_then(|&next| digit_value(next, base)).is_none()
			{
				return Err(Rejection::Syntax);
			}
			at += 1;
		} else {
			break;
		}
	}
	if at == first {
		return Err(Rejection::Syntax);
	}
	if !bytes[at..].iter().all(|&b| is_space(b)) {
		return Err(Rejection::Syntax);
	}
	if negative {
		if magnitude > limit {
			return Err(Rejection::Range);
		}
		i64::try_from(-(magnitude as i128)).map_err(|_| Rejection::Range)
	} else {
		if magnitude >= limit {
			return Err(Rejection::Range);
		}
		i64::try_from(magnitude).map_err(|_| Rejection::Range)
	}
}

/// A floating-point number as `float4in` (`single`) and `float8in` read it, as the text that the
/// engine reads as the same number: an optional sign and decimal digits with an optional point
/// and exponent, `NaN`, `Infinity` and `inf`, with white space around it.
///
/// A number that overflows, or underflows to zero, is out of range as it is for PostgreSQL; a
/// number that rounds to a subnormal is read. The hexadecimal spelling that some C libraries read
/// is not read here.
pub(super) fn read_float(text: &str, single: bool) -> Result<String, Rejection> {
	let value = trimmed(text);
	let (negative, body) = match value.first() {
		Some(b'-') => (true, &value[1..]),
		Some(b'+') => (false, &value[1..]),
		_ => (false, value),
	};
	let sign = if negative {
		"-"
	} else {
		""
	};
	if body.eq_ignore_ascii_case(b"nan") {
		return Ok("NaN".to_owned());
	}
	if body.eq_ignore_ascii_case(b"inf") || body.eq_ignore_ascii_case(b"infinity") {
		return Ok(format!("{sign}Infinity"));
	}
	if let [b'0', b'x' | b'X', first, ..] = body
		&& (first.is_ascii_hexdigit() || *first == b'.')
	{
		return Err(Rejection::Unsupported("a hexadecimal floating-point number is not read"));
	}
	// The longest prefix that is a number, as `strtod` takes it: PostgreSQL judges that number's
	// range before it looks at what follows.
	let mut at = 0;
	let mut nonzero = false;
	let mut digits = 0;
	let mut scan_digits = |at: &mut usize| {
		while body.get(*at).is_some_and(u8::is_ascii_digit) {
			nonzero |= body[*at] != b'0';
			digits += 1;
			*at += 1;
		}
	};
	scan_digits(&mut at);
	if body.get(at) == Some(&b'.') {
		at += 1;
		scan_digits(&mut at);
	}
	if digits == 0 {
		return Err(Rejection::Syntax);
	}
	if matches!(body.get(at), Some(b'e' | b'E')) {
		let mut exponent = at + 1;
		if matches!(body.get(exponent), Some(b'+' | b'-')) {
			exponent += 1;
		}
		if body.get(exponent).is_some_and(u8::is_ascii_digit) {
			while body.get(exponent).is_some_and(u8::is_ascii_digit) {
				exponent += 1;
			}
			at = exponent;
		}
	}
	// The scan accepted ASCII only, so the prefix is text.
	let number = std::str::from_utf8(&body[..at]).map_err(|_| Rejection::Syntax)?;
	let magnitude = if single {
		number.parse::<f32>().map(f64::from)
	} else {
		number.parse::<f64>()
	}
	.map_err(|_| Rejection::Syntax)?;
	if magnitude.is_infinite() || (magnitude == 0.0 && nonzero) {
		return Err(Rejection::Range);
	}
	if at != body.len() {
		return Err(Rejection::Syntax);
	}
	Ok(format!("{sign}{number}"))
}

/// The largest mantissa the decimal kind holds (2^96 - 1), and the largest scale.
const DECIMAL_MANTISSA_MAX: u128 = (1 << 96) - 1;
const DECIMAL_SCALE_MAX: i64 = 28;
const BEYOND_DECIMAL: Rejection =
	Rejection::Unsupported("the decimal kind holds at most a 96-bit mantissa and a scale of 28");

/// The most digits before the point and the largest display scale of a PostgreSQL `numeric`, which
/// the `bigdecimal` kind holds in full: it parses up to their sum in significant digits.
const BIGDECIMAL_INTEGER_DIGITS_MAX: i64 = 131_072;
const BIGDECIMAL_SCALE_MAX: i64 = 16_383;

/// The most digits of a number written in hexadecimal, octal or binary that are read. Converting
/// the digits to decimal costs time quadratic in their number, and a number of more digits than
/// this is far beyond any column.
const RADIX_DIGITS_MAX: usize = 4_096;

/// The kind that holds the `numeric` a column declares, which decides what number can be a
/// default: a column of up to 28 digits is a `decimal`, an unconstrained one or one of more
/// digits a `bigdecimal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Held {
	/// A 96-bit mantissa and a scale of at most 28.
	Decimal,
	/// Arbitrary precision, up to the 131072 digits before the point and the display scale of
	/// 16383 that a PostgreSQL `numeric` has.
	BigDecimal,
}

impl Held {
	/// The numeric kind `kind` is: `bigdecimal` for [`Kind::BigDecimal`], else `decimal`.
	pub(super) fn of(kind: &Kind) -> Self {
		if matches!(kind, Kind::BigDecimal) {
			Self::BigDecimal
		} else {
			Self::Decimal
		}
	}
}

/// The words `numeric_in` reads as a value that is not a finite number, in the order it tries them.
const NUMERIC_SPECIALS: [&str; 7] =
	["NaN", "Infinity", "+Infinity", "-Infinity", "inf", "+inf", "-inf"];

/// The precision and the scale that a column of `data_type` declares, as in `numeric(7, 2)`; the
/// scale is 0 when only the precision is given.
fn numeric_typmod(data_type: &TypeName) -> Option<(i64, i64)> {
	let mut modifiers = data_type.modifiers.iter().map(|modifier| modifier.trim().parse::<i64>());
	let precision = modifiers.next()?.ok()?;
	let scale = modifiers.next().unwrap_or(Ok(0)).ok()?;
	Some((precision, scale))
}

/// The precisions and scales that a default read through the `numeric` type `cast` and then
/// assigned to a column of `data_type` is rounded to, in the order they apply.
fn numeric_typmods(cast: Option<&TypeName>, data_type: &TypeName) -> Vec<(i64, i64)> {
	[cast.and_then(numeric_typmod), numeric_typmod(data_type)].into_iter().flatten().collect()
}

/// A number as `numeric_in` reads it, as the plain decimal text that the engine reads as the same
/// number: an optional sign and decimal digits with an optional point and exponent, or an integer
/// in hexadecimal (`0x`), octal (`0o`) or binary (`0b`), with a single underscore between two
/// digits and white space around it. Each of `typmods`, a precision and a scale, rounds the number
/// to that scale in turn, half away from zero, and refuses one that has more digits than the
/// precision allows.
///
/// What `held` names is what the number is held as, and decides what is refused. A `decimal` holds
/// a 96-bit mantissa and a scale of at most 28, so a number that needs more is refused, where
/// PostgreSQL holds it, instead of being rounded. A `bigdecimal` holds what a PostgreSQL
/// `numeric` holds, up to 131072 digits before the point and 16383 after it, with the scale it
/// has: the scale as written, or that of the last of `typmods`, which pads a number to its digits
/// as PostgreSQL does. A number written with more digits before the point or a larger scale than
/// a `numeric` holds is out of range for either kind, whatever a typmod would round it to, as
/// `numeric_in` refuses it. Neither kind holds `NaN` or an infinity, which are refused.
pub(super) fn read_numeric(
	text: &str,
	typmods: &[(i64, i64)],
	held: Held,
) -> Result<String, Rejection> {
	let (negative, digits, exponent) = read_numeric_digits(text, typmods)?;
	decimal_text(negative, &digits, exponent, held)
}

/// A number as [`read_numeric`] reads it, as whether it is negative, its decimal digits and the
/// power of ten they are to be multiplied by, with the engine's limits on the size of a number
/// not applied.
fn read_numeric_digits(
	text: &str,
	typmods: &[(i64, i64)],
) -> Result<(bool, Vec<u8>, i64), Rejection> {
	let bytes = text.as_bytes();
	let start = bytes.iter().position(|&b| !is_space(b)).unwrap_or(bytes.len());
	let rest = &bytes[start..];
	for special in NUMERIC_SPECIALS {
		let word = special.as_bytes();
		if rest.len() >= word.len() && rest[..word.len()].eq_ignore_ascii_case(word) {
			return if rest[word.len()..].iter().all(|&b| is_space(b)) {
				Err(Rejection::Unsupported(
					"the decimal and bigdecimal kinds have no NaN or infinity",
				))
			} else {
				Err(Rejection::Syntax)
			};
		}
	}
	let mut at = 0;
	let negative = rest.first() == Some(&b'-');
	if negative || rest.first() == Some(&b'+') {
		at += 1;
	}
	let (mut digits, mut exponent) = match (rest.get(at), rest.get(at + 1)) {
		(Some(b'0'), Some(b'x' | b'X')) => read_radix_digits(rest, at + 2, 16)?,
		(Some(b'0'), Some(b'o' | b'O')) => read_radix_digits(rest, at + 2, 8)?,
		(Some(b'0'), Some(b'b' | b'B')) => read_radix_digits(rest, at + 2, 2)?,
		_ => read_decimal_digits(rest, at)?,
	};
	// A number with more digits before the point than a `numeric` holds, or a scale as written
	// above its largest, is refused whatever scale a typmod would round it to.
	let significant = digits.len() - digits.iter().position(|&d| d != 0).unwrap_or(digits.len());
	if -exponent > BIGDECIMAL_SCALE_MAX
		|| (significant > 0 && significant as i64 + exponent > BIGDECIMAL_INTEGER_DIGITS_MAX)
	{
		return Err(Rejection::Range);
	}
	for &(precision, scale) in typmods {
		(digits, exponent) = apply_typmod(digits, exponent, precision, scale)?;
	}
	if let Some(&(_, scale)) = typmods.last() {
		// The last typmod fixes the number of digits after the point: a number with fewer is
		// padded with zeros, as PostgreSQL pads it to the scale it declares.
		let scale = scale.max(0);
		if exponent > -scale {
			if !digits.is_empty() {
				let padding = usize::try_from(exponent + scale).map_err(|_| Rejection::Range)?;
				digits.resize(digits.len() + padding, 0);
			}
			exponent = -scale;
		}
	}
	Ok((negative, digits, exponent))
}

/// The digits and the power of ten of the decimal number that starts at `at` in `rest`: the value
/// is the digits, as an integer, times ten to the power.
fn read_decimal_digits(rest: &[u8], mut at: usize) -> Result<(Vec<u8>, i64), Rejection> {
	let mut have_point = false;
	if rest.get(at) == Some(&b'.') {
		have_point = true;
		at += 1;
	}
	if !rest.get(at).is_some_and(u8::is_ascii_digit) {
		return Err(Rejection::Syntax);
	}
	let mut digits = Vec::new();
	let mut scale = 0i64;
	while let Some(&byte) = rest.get(at) {
		if byte.is_ascii_digit() {
			digits.push(byte - b'0');
			if have_point {
				scale += 1;
			}
			at += 1;
		} else if byte == b'.' {
			if have_point {
				return Err(Rejection::Syntax);
			}
			have_point = true;
			at += 1;
			if rest.get(at) == Some(&b'_') {
				return Err(Rejection::Syntax);
			}
		} else if byte == b'_' {
			at += 1;
			if !rest.get(at).is_some_and(u8::is_ascii_digit) {
				return Err(Rejection::Syntax);
			}
		} else {
			break;
		}
	}
	let mut exponent = 0i64;
	if matches!(rest.get(at), Some(b'e' | b'E')) {
		at += 1;
		let negative = rest.get(at) == Some(&b'-');
		if negative || rest.get(at) == Some(&b'+') {
			at += 1;
		}
		if !rest.get(at).is_some_and(u8::is_ascii_digit) {
			return Err(Rejection::Syntax);
		}
		while let Some(&byte) = rest.get(at) {
			if byte.is_ascii_digit() {
				exponent = exponent * 10 + i64::from(byte - b'0');
				if exponent > i64::from(i32::MAX / 2) {
					return Err(Rejection::Range);
				}
				at += 1;
			} else if byte == b'_' {
				at += 1;
				if !rest.get(at).is_some_and(u8::is_ascii_digit) {
					return Err(Rejection::Syntax);
				}
			} else {
				break;
			}
		}
		if negative {
			exponent = -exponent;
		}
	}
	if !rest[at..].iter().all(|&b| is_space(b)) {
		return Err(Rejection::Syntax);
	}
	Ok((digits, exponent - scale))
}

/// The digits of the integer in `base` that starts at `at` in `rest`, as decimal digits, with the
/// power of ten 0. An integer of more than [`RADIX_DIGITS_MAX`] digits is not read.
fn read_radix_digits(rest: &[u8], mut at: usize, base: u128) -> Result<(Vec<u8>, i64), Rejection> {
	let first = at;
	// The number so far as decimal digits, the most significant first.
	let mut decimal: Vec<u8> = Vec::new();
	let mut count = 0usize;
	while let Some(&byte) = rest.get(at) {
		if let Some(digit) = digit_value(byte, base) {
			count += 1;
			if count > RADIX_DIGITS_MAX {
				return Err(Rejection::Unsupported(
					"a number written in hexadecimal, octal or binary of more than 4096 digits is not read",
				));
			}
			let mut carry = digit as u32;
			for decimal_digit in decimal.iter_mut().rev() {
				let value = u32::from(*decimal_digit) * base as u32 + carry;
				*decimal_digit = (value % 10) as u8;
				carry = value / 10;
			}
			while carry > 0 {
				decimal.insert(0, (carry % 10) as u8);
				carry /= 10;
			}
			at += 1;
		} else if byte == b'_' {
			at += 1;
			if rest.get(at).and_then(|&next| digit_value(next, base)).is_none() {
				return Err(Rejection::Syntax);
			}
		} else {
			break;
		}
	}
	if at == first || !rest[at..].iter().all(|&b| is_space(b)) {
		return Err(Rejection::Syntax);
	}
	if decimal.is_empty() {
		decimal.push(0);
	}
	Ok((decimal, 0))
}

/// The number that is `digits`, as an integer, times ten to the `exponent`, rounded to `scale`
/// digits after the point (before it when negative), half away from zero, and refused when it
/// has more than `precision` digits then.
fn apply_typmod(
	digits: Vec<u8>,
	exponent: i64,
	precision: i64,
	scale: i64,
) -> Result<(Vec<u8>, i64), Rejection> {
	let (mut digits, exponent) = if exponent >= -scale {
		(digits, exponent)
	} else {
		let dropped = usize::try_from(-scale - exponent).unwrap_or(usize::MAX);
		let kept = digits.len().saturating_sub(dropped);
		let round_up = dropped <= digits.len() && digits[kept] >= 5;
		let mut kept_digits = digits[..kept].to_vec();
		if round_up {
			let mut at = kept_digits.len();
			loop {
				if at == 0 {
					kept_digits.insert(0, 1);
					break;
				}
				at -= 1;
				if kept_digits[at] == 9 {
					kept_digits[at] = 0;
				} else {
					kept_digits[at] += 1;
					break;
				}
			}
		}
		(kept_digits, -scale)
	};
	let first = digits.iter().position(|&d| d != 0).unwrap_or(digits.len());
	digits.drain(..first);
	let count = i64::try_from(digits.len()).map_err(|_| Rejection::Range)?;
	if count > 0 && count + exponent > precision - scale {
		return Err(Rejection::Range);
	}
	Ok((digits, exponent))
}

/// The plain decimal text of the number that is `digits`, as an integer, times ten to the
/// `exponent`, if the kind that `held` names holds it exactly.
fn decimal_text(
	negative: bool,
	digits: &[u8],
	exponent: i64,
	held: Held,
) -> Result<String, Rejection> {
	match held {
		Held::Decimal => decimal_kind_text(negative, digits, exponent),
		Held::BigDecimal => bigdecimal_text(negative, digits, exponent),
	}
}

/// The text of a number for the decimal kind: its significant digits, without the zeros that end
/// them, when they fit a 96-bit mantissa and a scale of at most 28.
fn decimal_kind_text(negative: bool, digits: &[u8], exponent: i64) -> Result<String, Rejection> {
	let Some(first) = digits.iter().position(|&d| d != 0) else {
		return Ok("0".to_owned());
	};
	let mut digits = &digits[first..];
	let mut exponent = exponent;
	while let Some((0, rest)) = digits.split_last() {
		digits = rest;
		exponent += 1;
	}
	let count = i64::try_from(digits.len()).map_err(|_| BEYOND_DECIMAL)?;
	if count > 29 || !(-DECIMAL_SCALE_MAX..=29).contains(&exponent) {
		return Err(BEYOND_DECIMAL);
	}
	let mantissa = digits.iter().fold(0u128, |value, &digit| value * 10 + u128::from(digit));
	if mantissa > DECIMAL_MANTISSA_MAX
		|| (exponent > 0
			&& mantissa.saturating_mul(10u128.pow(exponent as u32)) > DECIMAL_MANTISSA_MAX)
	{
		return Err(BEYOND_DECIMAL);
	}
	let digits: String = digits.iter().map(|&d| char::from(b'0' + d)).collect();
	let sign = if negative {
		"-"
	} else {
		""
	};
	Ok(if exponent >= 0 {
		format!("{sign}{digits}{}", "0".repeat(exponent as usize))
	} else if digits.len() as i64 > -exponent {
		let point = digits.len() - (-exponent) as usize;
		format!("{sign}{}.{}", &digits[..point], &digits[point..])
	} else {
		format!("{sign}0.{}{digits}", "0".repeat((-exponent) as usize - digits.len()))
	})
}

/// The text of a number for the `bigdecimal` kind, with the scale it has as a PostgreSQL
/// `numeric`: as many digits after the point as the exponent says, the zeros that end them
/// included, and none after it for a number that is a power of ten above one. A number with more
/// than 131072 digits before the point or a scale above 16383, which a `numeric` does not hold, is
/// out of range. The text of a zero has no sign.
fn bigdecimal_text(negative: bool, digits: &[u8], exponent: i64) -> Result<String, Rejection> {
	let scale = (-exponent).max(0);
	let first = digits.iter().position(|&d| d != 0).unwrap_or(digits.len());
	let digits = &digits[first..];
	let before_point = i64::try_from(digits.len()).map_err(|_| Rejection::Range)? + exponent;
	if scale > BIGDECIMAL_SCALE_MAX
		|| (!digits.is_empty() && before_point > BIGDECIMAL_INTEGER_DIGITS_MAX)
	{
		return Err(Rejection::Range);
	}
	let scale = scale as usize;
	let digits: String = digits.iter().map(|&d| char::from(b'0' + d)).collect();
	let sign = if negative && !digits.is_empty() {
		"-"
	} else {
		""
	};
	Ok(if digits.is_empty() {
		if scale == 0 {
			"0".to_owned()
		} else {
			format!("0.{}", "0".repeat(scale))
		}
	} else if exponent >= 0 {
		format!("{sign}{digits}{}", "0".repeat(exponent as usize))
	} else if digits.len() > scale {
		let point = digits.len() - scale;
		format!("{sign}{}.{}", &digits[..point], &digits[point..])
	} else {
		format!("{sign}0.{}{digits}", "0".repeat(scale - digits.len()))
	})
}

/// A UUID as `uuid_in` reads it: 32 hexadecimal digits in any case, optionally in braces, with a
/// hyphen allowed after any group of four digits, as the canonical lower-case text.
pub(super) fn read_uuid(text: &str) -> Result<String, Rejection> {
	let bytes = text.as_bytes();
	let braced = bytes.first() == Some(&b'{');
	let mut at = usize::from(braced);
	let mut canonical = String::with_capacity(36);
	for index in 0..16 {
		let pair = bytes.get(at..at + 2).ok_or(Rejection::Syntax)?;
		if !pair.iter().all(u8::is_ascii_hexdigit) {
			return Err(Rejection::Syntax);
		}
		if matches!(index, 4 | 6 | 8 | 10) {
			canonical.push('-');
		}
		canonical.extend(pair.iter().map(|b| char::from(b.to_ascii_lowercase())));
		at += 2;
		if bytes.get(at) == Some(&b'-') && index % 2 == 1 && index < 15 {
			at += 1;
		}
	}
	if braced {
		if bytes.get(at) != Some(&b'}') {
			return Err(Rejection::Syntax);
		}
		at += 1;
	}
	if at != bytes.len() {
		return Err(Rejection::Syntax);
	}
	Ok(canonical)
}

/// Bytes as `byteain` reads them: the hexadecimal format (`\x` and pairs of digits, which white
/// space may separate), or else the escape format, where a backslash is written twice and a byte
/// of any value as a backslash and three octal digits.
pub(super) fn read_bytea(text: &str) -> Result<Vec<u8>, Rejection> {
	let bytes = text.as_bytes();
	if let Some(hex) = bytes.strip_prefix(b"\\x") {
		return read_hex(hex);
	}
	let mut out = Vec::with_capacity(bytes.len());
	let mut at = 0;
	while let Some(&byte) = bytes.get(at) {
		if byte != b'\\' {
			out.push(byte);
			at += 1;
		} else if bytes.get(at + 1) == Some(&b'\\') {
			out.push(b'\\');
			at += 2;
		} else if let (Some(&a @ b'0'..=b'3'), Some(&b @ b'0'..=b'7'), Some(&c @ b'0'..=b'7')) =
			(bytes.get(at + 1), bytes.get(at + 2), bytes.get(at + 3))
		{
			out.push(((a - b'0') << 6) | ((b - b'0') << 3) | (c - b'0'));
			at += 4;
		} else {
			return Err(Rejection::Syntax);
		}
	}
	Ok(out)
}

/// The bytes of the hexadecimal digits `hex`, which come in pairs that only a space, a tab, a
/// line feed or a carriage return may separate.
fn read_hex(hex: &[u8]) -> Result<Vec<u8>, Rejection> {
	let invalid_digit = |at: usize| {
		let rest = String::from_utf8_lossy(&hex[at..]);
		let shown = rest.chars().next().unwrap_or(' ');
		Rejection::Hex(format!("invalid hexadecimal digit: \"{shown}\""))
	};
	let mut out = Vec::with_capacity(hex.len() / 2);
	let mut at = 0;
	while at < hex.len() {
		if matches!(hex[at], b' ' | b'\n' | b'\t' | b'\r') {
			at += 1;
			continue;
		}
		let high = char::from(hex[at]).to_digit(16).ok_or_else(|| invalid_digit(at))?;
		at += 1;
		let Some(&low) = hex.get(at) else {
			return Err(Rejection::Hex(
				"invalid hexadecimal data: odd number of digits".to_owned(),
			));
		};
		let low = char::from(low).to_digit(16).ok_or_else(|| invalid_digit(at))?;
		at += 1;
		out.push((high * 16 + low) as u8);
	}
	Ok(out)
}

/// The calendar day count of `month` (1 to 12) of `year`.
fn days_in_month(year: u32, month: u32) -> u32 {
	match month {
		2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
			29
		}
		2 => 28,
		4 | 6 | 9 | 11 => 30,
		_ => 31,
	}
}

/// `count` ASCII digits of `bytes` at `at`, as a number.
fn digits_at(bytes: &[u8], at: usize, count: usize) -> Option<u32> {
	let digits = bytes.get(at..at + count)?;
	digits
		.iter()
		.all(u8::is_ascii_digit)
		.then(|| digits.iter().fold(0, |value, &digit| value * 10 + u32::from(digit - b'0')))
}

/// The most fractional-second digits a timestamp keeps.
const MAX_TIMESTAMP_PRECISION: u32 = 6;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// A point in time as PostgreSQL holds it: the microseconds of the wall clock since
/// 2000-01-01 00:00:00, and how many seconds east of UTC that clock is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Moment {
	wall: i64,
	offset: i64,
}

impl Moment {
	/// The microseconds from 2000-01-01 00:00:00 UTC to the moment.
	fn instant(self) -> i64 {
		self.wall - self.offset * MICROS_PER_SECOND
	}

	/// The moment rounded to `precision` fractional-second digits as PostgreSQL rounds a
	/// timestamp: half a unit away from 2000-01-01 00:00:00 UTC, so an exact half rounds up from
	/// that instant on and down before it.
	fn rounded(self, precision: u32) -> Self {
		let unit = 10i64.pow(MAX_TIMESTAMP_PRECISION - precision);
		let half = unit / 2;
		let instant = self.instant();
		let rounded = if instant >= 0 {
			(instant + half) / unit * unit
		} else {
			-((-instant + half) / unit * unit)
		};
		Self {
			wall: self.wall + (rounded - instant),
			offset: self.offset,
		}
	}
}

/// The number of days from 2000-01-01 to the day `day` of `month` of `year`, in the proleptic
/// Gregorian calendar.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
	let year = if month <= 2 {
		year - 1
	} else {
		year
	};
	let era = year.div_euclid(400);
	let year_of_era = year.rem_euclid(400);
	let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
	let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
	// 719468 days from 0000-03-01 to 1970-01-01, 10957 more to 2000-01-01.
	era * 146_097 + day_of_era - 719_468 - 10_957
}

/// The year, month and day of the day that is `days` after 2000-01-01.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
	let days = days + 10_957 + 719_468;
	let era = days.div_euclid(146_097);
	let day_of_era = days.rem_euclid(146_097);
	let year_of_era =
		(day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
	let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
	let shifted_month = (5 * day_of_year + 2) / 153;
	let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
	let month = if shifted_month < 10 {
		shifted_month + 3
	} else {
		shifted_month - 9
	};
	let year = year_of_era + era * 400;
	(
		if month <= 2 {
			year + 1
		} else {
			year
		},
		month,
		day,
	)
}

/// A date or a timestamp as `date_in`, `timestamp_in` and `timestamptz_in` read it, as the text
/// the engine reads as the same instant, for the ISO 8601 spelling `YYYY-MM-DD`, optionally
/// followed by a space or a `T` and `hh:mm[:ss[.f]]` with at most six fractional digits, and then
/// a zone: `Z`, `+hh`, `+hh:mm` or `+hhmm`.
///
/// The text is read as `source` reads it, with its precision, and the value is then assigned to
/// `destination`: a timestamp is rounded to the precision the destination declares, a `date` is
/// the day of the value, and a time zone that is not UTC is applied where the destination has none.
///
/// A `date` and a `timestamp` without time zone read the day and the wall-clock time and ignore
/// the zone, which the engine would apply, so those take only a zone that is no offset. Not read
/// are a fractional second beyond six digits, which PostgreSQL rounds, a leap second and
/// `24:00:00`, which PostgreSQL moves to the next day, and every other spelling (month names,
/// `today`, `infinity`, `YYYYMMDD`, a zone by name).
///
/// A time of day is read by [`read_time_of_day`]; a date or a timestamp assigned to one, and the
/// reverse, are not read.
fn read_temporal(text: &str, source: Declared, destination: Declared) -> Result<String, Rejection> {
	const SPELLING: Rejection = Rejection::Unsupported(
		"only the ISO 8601 spelling YYYY-MM-DD[ hh:mm[:ss[.ffffff]]][zone] is read",
	);
	if source.temporal == Temporal::TimeOfDay || destination.temporal == Temporal::TimeOfDay {
		return Err(Rejection::Unsupported(
			"a date or a timestamp is not assigned to a time of day here",
		));
	}
	let bytes = trimmed(text);
	let field = |at: usize, separator: Option<u8>| {
		if separator.is_some() && bytes.get(at - 1) != separator.as_ref() {
			return Err(SPELLING);
		}
		digits_at(bytes, at, 2).ok_or(SPELLING)
	};
	let year = digits_at(bytes, 0, 4).ok_or(SPELLING)?;
	let month = field(5, Some(b'-'))?;
	let day = field(8, Some(b'-'))?;
	if year == 0 || !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
		return Err(Rejection::Range);
	}
	let mut at = 10;
	let mut time_of_day = 0;
	let mut has_time = false;
	if matches!(bytes.get(at), Some(b' ' | b'T')) {
		has_time = true;
		let hour = field(at + 1, None)?;
		let minute = field(at + 4, Some(b':'))?;
		let mut second = 0;
		let mut micros = 0;
		at += 6;
		if bytes.get(at) == Some(&b':') {
			second = field(at + 1, None)?;
			at += 3;
			if bytes.get(at) == Some(&b'.') {
				let length = bytes[at + 1..].iter().take_while(|b| b.is_ascii_digit()).count();
				if length == 0 || length > 6 {
					return Err(SPELLING);
				}
				micros = digits_at(bytes, at + 1, length).ok_or(SPELLING)?
					* 10u32.pow(6 - length as u32);
				at += 1 + length;
			}
		}
		if hour > 23 || minute > 59 || second > 59 {
			return Err(Rejection::Range);
		}
		time_of_day = ((i64::from(hour) * 60 + i64::from(minute)) * 60 + i64::from(second))
			* MICROS_PER_SECOND
			+ i64::from(micros);
	}
	// The zone, as whether it is west of UTC, its hours and its minutes.
	let zone = if at == bytes.len() {
		None
	} else if has_time {
		Some(zone_at(bytes, at, &SPELLING)?)
	} else {
		return Err(SPELLING);
	};
	let offset = match zone {
		None | Some((_, 0, 0)) => 0,
		Some((west, hours, minutes)) if source.temporal == Temporal::TimestampTz => {
			let seconds = i64::from(hours) * 3600 + i64::from(minutes) * 60;
			if west {
				-seconds
			} else {
				seconds
			}
		}
		Some(_) => {
			return Err(Rejection::Unsupported(
				"the type ignores the zone of the text, which the engine would apply",
			));
		}
	};
	let day_number = days_from_civil(i64::from(year), i64::from(month), i64::from(day));
	let mut moment = Moment {
		wall: day_number * MICROS_PER_DAY
			+ if source.temporal == Temporal::Date {
				0
			} else {
				time_of_day
			},
		offset,
	};
	if let Some(precision) = source.precision {
		moment = moment.rounded(precision);
	}
	// The instant is what a type with another zone than the text's holds; the wall clock is UTC.
	if source.temporal == Temporal::TimestampTz && destination.temporal != Temporal::TimestampTz {
		moment = Moment {
			wall: moment.instant(),
			offset: 0,
		};
	}
	if destination.temporal == Temporal::Date {
		moment.wall = moment.wall.div_euclid(MICROS_PER_DAY) * MICROS_PER_DAY;
	} else if let Some(precision) = destination.precision {
		moment = moment.rounded(precision);
	}
	render_moment(moment, destination.temporal)
}

/// The zone that ends `bytes` from `at`: `Z`, `+hh`, `+hh:mm` or `+hhmm`, as whether it is west of
/// UTC, its hours and its minutes. Any other text is `spelling`, and an offset past `15:59` is
/// out of range.
fn zone_at(bytes: &[u8], at: usize, spelling: &Rejection) -> Result<(bool, u32, u32), Rejection> {
	if bytes[at..] == *b"Z" {
		return Ok((false, 0, 0));
	}
	if !matches!(bytes.get(at), Some(b'+' | b'-')) {
		return Err(spelling.clone());
	}
	let digits = |from: usize| digits_at(bytes, from, 2).ok_or_else(|| spelling.clone());
	let hours = digits(at + 1)?;
	let (minutes, end) = match bytes.get(at + 3) {
		None => (0, at + 3),
		Some(b':') => (digits(at + 4)?, at + 6),
		Some(_) => (digits(at + 3)?, at + 5),
	};
	if end != bytes.len() {
		return Err(spelling.clone());
	}
	if hours > 15 || minutes > 59 {
		return Err(Rejection::Range);
	}
	Ok((bytes[at] == b'-', hours, minutes))
}

/// A `time` or `time with time zone` text as `time_in` and `timetz_in` read it, as the time of day
/// the engine holds, for the spelling `hh:mm[:ss[.f]]` with at most six fractional digits,
/// followed by a zone (`Z`, `+hh`, `+hh:mm`, `+hhmm`, after an optional space). `24:00:00` is a
/// time of day.
///
/// A `time` ignores the zone of its text. The engine holds a `time with time zone` as the UTC time
/// of day, wrapped to the day, so its text is read to that; a text with a zone assigned to a
/// `time` is not read, as the two types would keep different clocks. The text is read as `source`
/// reads it, with its precision, and then rounded to the precision `destination` declares, a
/// half up as PostgreSQL rounds a time. Not read are a fractional second beyond six digits,
/// which PostgreSQL rounds, a text that names a date as well, and every other spelling (a
/// single-digit field, `hhmmss`, the 12-hour clock, `allballs`, a zone by name).
fn read_time_of_day(
	text: &str,
	source: Declared,
	destination: Declared,
) -> Result<surrealdb_expr::val::Time, Rejection> {
	const SPELLING: Rejection =
		Rejection::Unsupported("only the spelling hh:mm[:ss[.ffffff]][zone] is read");
	const NANOS_PER_MICRO: u64 = 1_000;
	const MICROS_PER_HOUR: i64 = 3_600 * MICROS_PER_SECOND;
	let bytes = trimmed(text);
	let field = |at: usize, separator: Option<u8>| {
		if separator.is_some() && bytes.get(at - 1) != separator.as_ref() {
			return Err(SPELLING);
		}
		digits_at(bytes, at, 2).ok_or(SPELLING)
	};
	let hour = digits_at(bytes, 0, 2).ok_or(SPELLING)?;
	let minute = field(3, Some(b':'))?;
	let mut at = 5;
	let mut second = 0;
	let mut micros = 0;
	if bytes.get(at) == Some(&b':') {
		second = field(at + 1, None)?;
		at += 3;
		if bytes.get(at) == Some(&b'.') {
			let length = bytes[at + 1..].iter().take_while(|b| b.is_ascii_digit()).count();
			if length == 0 || length > 6 {
				return Err(SPELLING);
			}
			micros =
				digits_at(bytes, at + 1, length).ok_or(SPELLING)? * 10u32.pow(6 - length as u32);
			at += 1 + length;
		}
	}
	if hour > 24
		|| minute > 59
		|| second > 59
		|| (hour == 24 && (minute, second, micros) != (0, 0, 0))
	{
		return Err(Rejection::Range);
	}
	while bytes.get(at) == Some(&b' ') {
		at += 1;
	}
	let zone = if at == bytes.len() {
		None
	} else {
		Some(zone_at(bytes, at, &SPELLING)?)
	};
	let offset = match zone {
		Some((west, hours, minutes)) if source.zoned => {
			let seconds = i64::from(hours) * 3600 + i64::from(minutes) * 60;
			if west {
				-seconds
			} else {
				seconds
			}
		}
		_ => 0,
	};
	if offset != 0 && !destination.zoned {
		return Err(Rejection::Unsupported(
			"a time with a time zone is not assigned to a time without one here",
		));
	}
	let mut time = (i64::from(hour) * 60 + i64::from(minute)) * 60 * MICROS_PER_SECOND
		+ i64::from(second) * MICROS_PER_SECOND
		+ i64::from(micros);
	let round = |time: i64, precision: Option<u32>| match precision {
		Some(precision) => {
			let unit = 10i64.pow(MAX_TIMESTAMP_PRECISION - precision);
			(time + unit / 2) / unit * unit
		}
		None => time,
	};
	time = round(time, source.precision);
	if offset != 0 {
		time = (time - offset * MICROS_PER_SECOND).rem_euclid(24 * MICROS_PER_HOUR);
	}
	time = round(time, destination.precision);
	Ok(surrealdb_expr::val::Time(time as u64 * NANOS_PER_MICRO))
}

/// The text the engine reads as `moment` held by a `temporal` type: the date, the time of day with
/// the fractional digits it needs, and the zone.
fn render_moment(moment: Moment, temporal: Temporal) -> Result<String, Rejection> {
	let (year, month, day) = civil_from_days(moment.wall.div_euclid(MICROS_PER_DAY));
	if !(1..=9999).contains(&year) {
		return Err(Rejection::Unsupported("only the years 1 to 9999 are read"));
	}
	let date = format!("{year:04}-{month:02}-{day:02}");
	if temporal == Temporal::Date {
		return Ok(format!("{date}T00:00:00Z"));
	}
	let time = moment.wall.rem_euclid(MICROS_PER_DAY);
	let seconds = time / MICROS_PER_SECOND;
	let micros = time % MICROS_PER_SECOND;
	let fraction = if micros == 0 {
		String::new()
	} else {
		format!(".{micros:06}").trim_end_matches('0').to_owned()
	};
	let zone = if temporal == Temporal::TimestampTz && moment.offset != 0 {
		let minutes = moment.offset.abs() / 60;
		format!(
			"{}{:02}:{:02}",
			if moment.offset < 0 {
				'-'
			} else {
				'+'
			},
			minutes / 60,
			minutes % 60
		)
	} else {
		"Z".to_owned()
	};
	Ok(format!(
		"{date}T{:02}:{:02}:{:02}{fraction}{zone}",
		seconds / 3600,
		seconds / 60 % 60,
		seconds % 60
	))
}

#[cfg(test)]
#[path = "default_text_tests.rs"]
mod tests;
