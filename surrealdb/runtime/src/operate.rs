//! SurrealQL's operators.
//!
//! Every operator here answers from its operands alone. The two that do
//! not — `@@` and `<|k|>`, which consult the index built for the record
//! being iterated — live one crate up, beside that index.

use anyhow::Result;
use surrealdb_expr::val::{TryAdd, TryDiv, TryMul, TryNeg, TryPow, TryRem, TrySub, Value};

pub fn neg(a: Value) -> Result<Value> {
	a.try_neg()
}

pub fn not(a: Value) -> Result<Value> {
	super::not::not((a,))
}

pub fn add(a: Value, b: Value) -> Result<Value> {
	a.try_add(b)
}

pub fn sub(a: Value, b: Value) -> Result<Value> {
	a.try_sub(b)
}

pub fn mul(a: Value, b: Value) -> Result<Value> {
	a.try_mul(b)
}

pub fn div(a: Value, b: Value) -> Result<Value> {
	// Numeric division by zero returns `NaN` when `try_div` does not produce an
	// IEEE float result; every other division error (type mismatch, duration or
	// interval validation, arithmetic/integer overflow) propagates.
	let numeric_zero_divisor =
		matches!((&a, &b), (Value::Number(_), Value::Number(d)) if d.is_zero());
	match a.try_div(b) {
		Ok(v) => Ok(v),
		Err(_) if numeric_zero_divisor => Ok(f64::NAN.into()),
		Err(e) => Err(e),
	}
}

pub fn rem(a: Value, b: Value) -> Result<Value> {
	a.try_rem(b)
}

pub fn pow(a: Value, b: Value) -> Result<Value> {
	a.try_pow(b)
}

pub fn exact(a: &Value, b: &Value) -> Result<Value> {
	Ok(Value::from(a == b))
}

pub fn equal(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.equal(b).into())
}

pub fn not_equal(a: &Value, b: &Value) -> Result<Value> {
	Ok((!a.equal(b)).into())
}

pub fn all_equal(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.all_equal(b).into())
}

pub fn any_equal(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.any_equal(b).into())
}

pub fn less_than(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.lt(b).into())
}

pub fn less_than_or_equal(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.le(b).into())
}

pub fn more_than(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.gt(b).into())
}

pub fn more_than_or_equal(a: &Value, b: &Value) -> Result<Value> {
	Ok(a.ge(b).into())
}

/// Fails where a containment or intersection test of `container` against
/// `other` would be spatial — a geometry against a geometry, or against the
/// elements of an array or set — in a build without the `geo` feature.
#[cfg(not(feature = "geo"))]
fn spatial(container: &Value, other: &Value) -> Result<()> {
	if let Value::Geometry(_) = container
		&& matches!(other, Value::Geometry(_) | Value::Array(_) | Value::Set(_))
	{
		anyhow::bail!(surrealdb_expr::expr::Error::FeatureDisabled {
			feature: "geo",
			what: "Geometry operations",
		});
	}
	Ok(())
}

#[cfg(feature = "geo")]
fn spatial(_: &Value, _: &Value) -> Result<()> {
	Ok(())
}

pub fn contain(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok(a.contains(b).into())
}

pub fn not_contain(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok((!a.contains(b)).into())
}

pub fn contain_all(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok(a.contains_all(b).into())
}

pub fn contain_any(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok(a.contains_any(b).into())
}

pub fn contain_none(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok((!a.contains_any(b)).into())
}

pub fn inside(a: &Value, b: &Value) -> Result<Value> {
	spatial(b, a)?;
	Ok(b.contains(a).into())
}

pub fn not_inside(a: &Value, b: &Value) -> Result<Value> {
	spatial(b, a)?;
	Ok((!b.contains(a)).into())
}

pub fn inside_all(a: &Value, b: &Value) -> Result<Value> {
	spatial(b, a)?;
	Ok(b.contains_all(a).into())
}

pub fn inside_any(a: &Value, b: &Value) -> Result<Value> {
	spatial(b, a)?;
	Ok(b.contains_any(a).into())
}

pub fn inside_none(a: &Value, b: &Value) -> Result<Value> {
	spatial(b, a)?;
	Ok((!b.contains_any(a)).into())
}

pub fn outside(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok((!a.intersects(b)).into())
}

pub fn intersects(a: &Value, b: &Value) -> Result<Value> {
	spatial(a, b)?;
	Ok(a.intersects(b).into())
}

#[cfg(test)]
mod tests {

	use super::*;

	#[test]
	fn add_basic() {
		let one = Value::from(5);
		let two = Value::from(4);
		let res = add(one, two);
		let out = res.unwrap();
		assert_eq!(out, Value::from(9));
	}

	#[test]
	fn sub_basic() {
		let one = Value::from(5);
		let two = Value::from(4);
		let res = sub(one, two);
		let out = res.unwrap();
		assert_eq!(out, Value::from(1));
	}

	#[test]
	fn mul_basic() {
		let one = Value::from(5);
		let two = Value::from(4);
		let res = mul(one, two);
		let out = res.unwrap();
		assert_eq!(out, Value::from(20));
	}

	#[test]
	fn div_int() {
		let one = Value::from(5);
		let two = Value::from(4);
		let res = div(one, two);
		let out = res.unwrap();
		assert_eq!(out, Value::from(1));
	}

	#[test]
	fn div_float() {
		let one = Value::from(5.0);
		let two = Value::from(4.0);
		let res = div(one, two);
		let out = res.unwrap();
		assert_eq!(out, Value::from(1.25_f64));
	}

	#[test]
	fn div_numeric_zero_returns_nan_or_ieee_infinity() {
		use rust_decimal::Decimal;
		use surrealdb_expr::val::Number;
		use surrealdb_types::BigDecimal;

		assert!(
			matches!(div(Value::from(7), Value::from(0)).unwrap(), Value::Number(Number::Float(f)) if f.is_nan())
		);
		assert!(
			matches!(div(Value::from(0), Value::from(0)).unwrap(), Value::Number(Number::Float(f)) if f.is_nan())
		);
		assert!(matches!(
			div(Value::Number(Number::U8(1)), Value::Number(Number::U8(0))).unwrap(),
			Value::Number(Number::Float(f)) if f.is_nan()
		));
		assert!(matches!(
			div(Value::Number(Number::Decimal(Decimal::ONE)), Value::Number(Number::Decimal(Decimal::ZERO))).unwrap(),
			Value::Number(Number::Float(f)) if f.is_nan()
		));
		assert!(matches!(
			div(
				Value::Number(Number::BigDecimal(Box::new(BigDecimal::from(1i64)))),
				Value::Number(Number::BigDecimal(Box::new(BigDecimal::from(0i64)))),
			)
			.unwrap(),
			Value::Number(Number::Float(f)) if f.is_nan()
		));
		assert_eq!(
			div(Value::from(1.0_f64), Value::from(0.0_f64)).unwrap(),
			Value::from(f64::INFINITY)
		);
		assert_eq!(
			div(Value::Number(Number::F32(1.0)), Value::Number(Number::F32(0.0))).unwrap(),
			Value::Number(Number::F32(f32::INFINITY))
		);
	}

	#[test]
	fn div_propagates_type_duration_and_overflow_errors() {
		use std::time::Duration as StdDuration;

		use rust_decimal::Decimal;
		use surrealdb_expr::expr::Error;
		use surrealdb_expr::val::{Duration, Interval, Number};
		use surrealdb_types::BigDecimal;

		// Type mismatches
		assert!(
			div(Value::from(1), Value::from("text")).unwrap_err().downcast_ref::<Error>().is_some()
		);
		assert!(div(Value::None, Value::from(1)).unwrap_err().downcast_ref::<Error>().is_some());
		assert!(
			div(Value::from(1), Value::Interval(Interval::new(0, 1, 0)))
				.unwrap_err()
				.downcast_ref::<Error>()
				.is_some()
		);

		// Duration validation and overflow
		let five_secs = Value::Duration(Duration(StdDuration::from_secs(5)));
		assert!(div(five_secs.clone(), Value::from(0)).is_err());
		assert!(div(five_secs.clone(), Value::from(-1)).is_err());
		assert!(
			div(five_secs, Value::Number(Number::BigDecimal(Box::new(BigDecimal::from(1i64)))))
				.is_err()
		);

		let max_dur = Value::Duration(Duration(StdDuration::MAX));
		let tiny_dec: Decimal = "0.0000000000000000000000000001".parse().unwrap();
		let overflow_err = div(max_dur, Value::Number(Number::Decimal(tiny_dec))).unwrap_err();
		assert!(matches!(overflow_err.downcast_ref::<Error>(), Some(Error::ArithmeticOverflow(_))));

		// Integer MIN / -1 overflow
		let int_overflow = div(Value::from(i64::MIN), Value::from(-1)).unwrap_err();
		assert!(matches!(int_overflow.downcast_ref::<Error>(), Some(Error::TryDiv(_, _))));

		// Decimal overflow
		let dec_overflow = div(
			Value::Number(Number::Decimal(Decimal::MAX)),
			Value::Number(Number::Decimal("0.1".parse().unwrap())),
		)
		.unwrap_err();
		assert!(matches!(dec_overflow.downcast_ref::<Error>(), Some(Error::TryDiv(_, _))));
	}
}
