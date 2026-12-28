//! Vector aggregate functions.
//!
//! Provides aggregates that fold a vector-valued expression across the rows of
//! a group.

use anyhow::Result;
use surrealdb_runtime::util::math::vector::add_assign;
use surrealdb_types::Wide;

use super::saved::{Loading, Saving};
use crate::exec::function::{Accumulator, AggregateFunction, Signature};
use crate::exec::ir::iface::Fallibility;
use crate::expr::{Error as ExprError, Kind};
use crate::val::{Number, Value};

// ============================================================================
// Sum
// ============================================================================

/// vector::sum - sums vectors elementwise across the rows of a group
#[derive(Debug, Clone, Copy, Default)]
pub struct VectorSum;

impl AggregateFunction for VectorSum {
	fn name(&self) -> &'static str {
		"vector::sum"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(Aggregate, "vector::sum", Fallibility::INFALLIBLE)
	}

	fn create_accumulator(&self) -> Box<dyn Accumulator> {
		Box::new(VectorSumAccumulator::default())
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("vector", Kind::Any).returns(Kind::Array(Box::new(Kind::Number), None))
	}
}

/// `n` with a sized integer widened to `i64` (a `u64` above `i64::MAX` to a `Decimal`), so it
/// does not wrap at its own width. A float keeps its width.
fn widen_integer(n: &Number) -> Number {
	match n {
		Number::I8(_)
		| Number::U8(_)
		| Number::I16(_)
		| Number::U16(_)
		| Number::I32(_)
		| Number::U32(_)
		| Number::U64(_) => n.widened(),
		Number::Int(_)
		| Number::Float(_)
		| Number::Decimal(_)
		| Number::F16(_)
		| Number::F32(_)
		| Number::BigDecimal(_) => n.clone(),
	}
}

/// Whether `n` is not an integer.
fn inexact_lane(n: &Number) -> bool {
	!matches!(n.wide(), Wide::Int(_))
}

/// Add `term` into the lane `total`. Where the lane has held only integers (`inexact` is false)
/// the sum is exact: both are widened ([`widen_integer`]) and two integers whose sum leaves `i64`
/// continue as a `Decimal` ([`Number::add_exact`]), so the total of a lane's integers is the same
/// whichever parts its terms were folded in. Any other lane, and a lane whose exact sum has no
/// representation, takes ordinary `Number` addition over the kinds the terms hold, as the scalar
/// `vector::sum` does.
fn fold_lane(total: &mut Number, term: &Number, inexact: bool) {
	let held = std::mem::take(total);
	*total = if inexact {
		held + term.clone()
	} else {
		match widen_integer(&held).add_exact(widen_integer(term)) {
			Ok(sum) => sum,
			Err(_) => held + term.clone(),
		}
	};
}

/// Add `other`, a vector or partial total whose lanes' integer status is `other_inexact`,
/// into `total` lane by lane ([`fold_lane`]), and fold that status into `inexact`. A dimension
/// mismatch is reported against `fnc`.
fn add_partial(
	fnc: &str,
	total: &mut [Number],
	inexact: &mut [bool],
	other: &[Number],
	other_inexact: &[bool],
) -> anyhow::Result<()> {
	if total.len() != other.len() {
		return add_assign(fnc, total, other);
	}
	for (((t, flag), v), other_flag) in total.iter_mut().zip(inexact).zip(other).zip(other_inexact)
	{
		*flag |= *other_flag;
		fold_lane(t, v, *flag);
	}
	Ok(())
}

/// Running elementwise total for [`VectorSum`].
///
/// State is a single vector of the group's dimension, so a group costs
/// O(dimension) however many rows it holds, and two partial totals combine by
/// adding one into the other.
///
/// `NONE` and `NULL` rows contribute nothing, so a sparsely populated vector
/// field still totals the rows that do have one. Any other non-vector value, or
/// a vector whose dimension disagrees with the running total, instead leaves the
/// group's total undefined: a partial sum over an inconsistent group is
/// indistinguishable from a correct one, so the group reports `NULL` rather than
/// a total that silently omits rows, keeping one bad group from failing the
/// surrounding query.
///
/// `NULL` is returned from [`Accumulator::finalize`] directly. The numeric
/// aggregates raise instead, because there the wrong outcome is the accumulator's
/// identity being mistaken for an answer; here the wrong outcome is a plausible
/// vector, and no identity is at stake.
#[derive(Debug, Clone, Default)]
struct VectorSumAccumulator {
	total: Option<Vec<Number>>,
	/// Why the group's total is undefined, if a row ruled it out. Once set, all
	/// further rows are ignored and `finalize` reports this reason.
	undefined: Option<String>,
	/// Per lane of `total`: whether a term that is not an integer was folded into it, so the lane
	/// is not held to integers.
	inexact: Vec<bool>,
}

impl VectorSumAccumulator {
	/// Handle a value without taking ownership: a missing vector to skip, or a
	/// vector already shaped like the running total to add in place. Adding from
	/// the borrowed array costs no allocation, which both the per-row GROUP BY
	/// path and the batched GROUP ALL path take for every row after the first.
	///
	/// Returns whether the value was fully handled. A first vector establishing
	/// the dimension, a differing dimension, and a non-vector all need
	/// [`Self::add_coerced`] instead.
	fn add_borrowed(&mut self, value: &Value) -> bool {
		if matches!(value, Value::None | Value::Null) {
			return true;
		}
		if let Some(total) = self.total.as_mut()
			&& let Value::Array(array) = value
			&& array.len() == total.len()
			&& array.iter().all(|v| matches!(v, Value::Number(_)))
		{
			for ((t, inexact), v) in total.iter_mut().zip(self.inexact.iter_mut()).zip(array.iter())
			{
				if let Value::Number(n) = v {
					*inexact |= inexact_lane(n);
					fold_lane(t, n, *inexact);
				}
			}
			return true;
		}
		false
	}

	/// Coerce a value to a vector and fold it into the running total,
	/// establishing the group's dimension if this is the first vector seen.
	///
	/// Coercion is exactly the scalar `vector::sum`'s, so both forms accept the
	/// same inputs. A rejection is recorded under the same
	/// `Incorrect arguments for function vector::sum()` prefix the scalar form
	/// carries; the two differ only in the argument-position detail the scalar's
	/// collection argument adds.
	fn add_coerced(&mut self, value: Value) {
		let vector = match value.coerce_to::<Vec<Number>>() {
			Ok(vector) => vector,
			Err(e) => {
				self.undefined = Some(
					ExprError::InvalidFunctionArguments {
						name: String::from("vector::sum"),
						message: e.to_string(),
					}
					.to_string(),
				);
				return;
			}
		};
		let lanes = vector.iter().map(inexact_lane).collect::<Vec<_>>();
		match &mut self.total {
			// `add_partial` reports a dimension mismatch against `vector::sum`,
			// so its message already carries the prefix.
			Some(total) => {
				if let Err(e) =
					add_partial("vector::sum", total, &mut self.inexact, &vector, &lanes)
				{
					self.undefined = Some(e.to_string());
				}
			}
			None => {
				self.total = Some(vector);
				self.inexact = lanes;
			}
		}
	}
}

impl Accumulator for VectorSumAccumulator {
	fn save(&self) -> Option<Value> {
		Some(
			Saving::default()
				.option_numbers(&self.total)
				.option_string(&self.undefined)
				.values(&self.inexact.iter().map(|&lane| Value::Bool(lane)).collect::<Vec<_>>())
				.done(),
		)
	}

	fn load(&mut self, state: Value) -> Result<()> {
		let mut state = Loading::new(state)?;
		self.total = state.option_numbers()?;
		self.undefined = state.option_string()?;
		self.inexact = state.values()?.into_iter().map(|lane| lane == Value::Bool(true)).collect();
		Ok(())
	}

	fn update(&mut self, value: Value) -> Result<()> {
		if self.undefined.is_some() {
			return Ok(());
		}
		if !self.add_borrowed(&value) {
			self.add_coerced(value);
		}
		Ok(())
	}

	#[cfg(test)]
	fn update_batch(&mut self, values: &[Value]) -> Result<()> {
		for value in values {
			if self.undefined.is_some() {
				return Ok(());
			}
			// Only a value the borrowed path cannot fold needs cloning to be
			// coerced.
			if !self.add_borrowed(value) {
				self.add_coerced(value.clone());
			}
		}
		Ok(())
	}

	fn merge(&mut self, other: Box<dyn Accumulator>) -> Result<()> {
		let other = other
			.as_any()
			.downcast_ref::<VectorSumAccumulator>()
			.ok_or_else(|| anyhow::anyhow!("Cannot merge incompatible accumulators"))?;
		if self.undefined.is_some() {
			return Ok(());
		}
		// An undefined partial total makes the combined total undefined too.
		if let Some(reason) = &other.undefined {
			self.undefined = Some(reason.clone());
			return Ok(());
		}
		if let Some(vector) = &other.total {
			match &mut self.total {
				Some(total) => {
					if let Err(e) =
						add_partial("vector::sum", total, &mut self.inexact, vector, &other.inexact)
					{
						self.undefined = Some(e.to_string());
					}
				}
				None => {
					self.total = Some(vector.clone());
					self.inexact.clone_from(&other.inexact);
				}
			}
		}
		Ok(())
	}

	fn finalize(&self) -> Result<Value> {
		// An inconsistent group has no total to report. The reason is kept for
		// the log rather than raised: unlike a numeric aggregate, there is no
		// identity here that could be mistaken for an answer, and one bad group
		// should not fail the surrounding query.
		if let Some(reason) = &self.undefined {
			tracing::debug!(reason = %reason, "vector::sum group is undefined, reporting NULL");
			return Ok(Value::Null);
		}
		match &self.total {
			// No vector was seen, so there is no dimension to return a zero
			// vector for.
			None => Ok(Value::None),
			// A total of integers is an integer where it fits an `i64`, however the integers
			// were grouped on the way.
			Some(total) => Ok(total
				.iter()
				.zip(&self.inexact)
				.map(|(n, inexact)| match n.as_int_lossless() {
					Some(int) if !inexact => Value::from(Number::Int(int)),
					Some(_) | None => Value::from(n.clone()),
				})
				.collect::<Vec<_>>()
				.into()),
		}
	}

	fn reset(&mut self) {
		self.total = None;
		self.undefined = None;
		self.inexact.clear();
	}

	fn clone_box(&self) -> Box<dyn Accumulator> {
		Box::new(self.clone())
	}

	fn as_any(&self) -> &dyn std::any::Any {
		self
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const PREFIX: &str = "Incorrect arguments for function vector::sum().";

	fn vector(values: [i64; 3]) -> Value {
		Value::Array(values.into_iter().map(|v| Value::from(Number::Int(v))).collect())
	}

	fn accumulator() -> Box<dyn Accumulator> {
		VectorSum.create_accumulator()
	}

	#[test]
	fn empty_group_has_no_dimension_to_total() {
		assert_eq!(accumulator().finalize().unwrap(), Value::None);
	}

	#[test]
	fn missing_vectors_contribute_nothing() {
		let mut acc = accumulator();
		acc.update(Value::None).unwrap();
		acc.update(vector([1, 2, 3])).unwrap();
		acc.update(Value::Null).unwrap();
		assert_eq!(acc.finalize().unwrap(), vector([1, 2, 3]));
	}

	#[test]
	fn a_group_of_only_missing_vectors_totals_to_none() {
		let mut acc = accumulator();
		acc.update(Value::None).unwrap();
		acc.update(Value::Null).unwrap();
		assert_eq!(acc.finalize().unwrap(), Value::None);
	}

	/// The per-row and batched paths take different routes into the running
	/// total — `update_batch` folds from the borrowed array where it can — so
	/// they must agree on the result.
	#[test]
	fn per_row_and_batched_updates_agree() {
		let rows = [vector([1, 0, 0]), vector([0, 2, 0]), vector([0, 0, 3])];

		let mut per_row = accumulator();
		for row in rows.clone() {
			per_row.update(row).unwrap();
		}

		let mut batched = accumulator();
		batched.update_batch(&rows).unwrap();

		assert_eq!(per_row.finalize().unwrap(), vector([1, 2, 3]));
		assert_eq!(batched.finalize().unwrap(), per_row.finalize().unwrap());
	}

	#[test]
	fn merging_partial_totals_adds_them() {
		let mut left = accumulator();
		left.update(vector([1, 2, 3])).unwrap();
		let mut right = accumulator();
		right.update(vector([10, 20, 30])).unwrap();

		left.merge(right.clone_box()).unwrap();
		assert_eq!(left.finalize().unwrap(), vector([11, 22, 33]));
	}

	#[test]
	fn merging_into_an_empty_total_adopts_the_other() {
		let mut empty = accumulator();
		let mut other = accumulator();
		other.update(vector([1, 2, 3])).unwrap();

		empty.merge(other.clone_box()).unwrap();
		assert_eq!(empty.finalize().unwrap(), vector([1, 2, 3]));
	}

	#[test]
	fn merging_an_undefined_total_makes_the_result_undefined() {
		let mut poisoned = accumulator();
		poisoned.update(vector([1, 2, 3])).unwrap();
		poisoned.update(Value::from(Number::Int(7))).unwrap();

		let mut left = accumulator();
		left.update(vector([1, 2, 3])).unwrap();
		left.merge(poisoned.clone_box()).unwrap();

		assert_eq!(left.finalize().unwrap(), Value::Null);
	}

	/// A dimension mismatch must not yield a total summed from only the rows
	/// that happened to agree.
	#[test]
	fn a_dimension_mismatch_leaves_the_total_undefined() {
		let mut acc = accumulator();
		acc.update(vector([1, 2, 3])).unwrap();
		acc.update(Value::Array(vec![Value::from(Number::Int(1))].into())).unwrap();

		// A partial sum over an inconsistent group is indistinguishable from a
		// correct one, so the group has no total to report.
		assert_eq!(acc.finalize().unwrap(), Value::Null);
	}

	/// The reason an inconsistent group has no total is only read from a log,
	/// since `finalize` reports `NULL` rather than raising. It must still name
	/// the function, as the scalar form does.
	#[test]
	fn a_non_vector_reason_carries_the_function_prefix() {
		let mut acc = VectorSumAccumulator::default();
		acc.update(Value::from(Number::Int(7))).unwrap();

		let reason = acc.undefined.as_deref().expect("a non-vector must leave a reason");
		assert!(reason.starts_with(PREFIX), "reason lost the function prefix: {reason}");
		assert_eq!(acc.finalize().unwrap(), Value::Null);
	}

	#[test]
	fn reset_clears_both_the_total_and_the_undefined_reason() {
		let mut acc = accumulator();
		acc.update(Value::from(Number::Int(7))).unwrap();
		assert_eq!(acc.finalize().unwrap(), Value::Null);

		acc.reset();
		acc.update(vector([1, 2, 3])).unwrap();
		assert_eq!(acc.finalize().unwrap(), vector([1, 2, 3]));
	}

	/// Integer components that overflow add the same whether the rows are folded in one
	/// accumulator or in parts that are merged.
	#[test]
	fn an_overflowing_total_is_the_same_whichever_parts_fold_it() {
		let rows = [vector([i64::MAX, 1, 0]), vector([1, 2, 0]), vector([5, 3, 0])];

		let mut serial = accumulator();
		for row in &rows {
			serial.update(row.clone()).unwrap();
		}
		let expected = serial.finalize().unwrap();
		assert_ne!(expected, Value::Null);

		for cut in 1..rows.len() {
			let (mut left, mut right) = (accumulator(), accumulator());
			for row in &rows[..cut] {
				left.update(row.clone()).unwrap();
			}
			for row in &rows[cut..] {
				right.update(row.clone()).unwrap();
			}
			left.merge(right.clone_box()).unwrap();
			assert_eq!(left.finalize().unwrap(), expected, "cut at {cut}");
		}
	}

	/// A sized integer is widened as it is folded, so a partial total that holds it is the same as
	/// the serial fold whichever row the group is cut at.
	#[test]
	fn a_sized_integer_does_not_wrap_at_its_own_width() {
		let sized = |v: u8| Value::Array(vec![Value::from(Number::U8(v))].into());
		let rows = [sized(255), sized(1), sized(0)];

		let mut serial = accumulator();
		for row in &rows {
			serial.update(row.clone()).unwrap();
		}
		let expected = serial.finalize().unwrap();
		assert_eq!(expected, Value::Array(vec![Value::from(Number::Int(256))].into()));

		for cut in 1..rows.len() {
			let (mut left, mut right) = (accumulator(), accumulator());
			for row in &rows[..cut] {
				left.update(row.clone()).unwrap();
			}
			for row in &rows[cut..] {
				right.update(row.clone()).unwrap();
			}
			left.merge(right.clone_box()).unwrap();
			assert_eq!(left.finalize().unwrap(), expected, "cut at {cut}");
		}
	}

	/// An integer above `i64::MAX` joins the total exactly, wherever the group is cut.
	#[test]
	fn an_integer_beyond_i64_is_the_same_whichever_parts_fold_it() {
		let big = |v: u64| Value::Array(vec![Value::from(Number::U64(v))].into());
		let int = |v: i64| Value::Array(vec![Value::from(Number::Int(v))].into());
		let rows = [int(i64::MAX), int(1), big(1 << 63)];

		let mut serial = accumulator();
		for row in &rows {
			serial.update(row.clone()).unwrap();
		}
		let expected = serial.finalize().unwrap();
		assert_ne!(expected, Value::Null);

		for cut in 1..rows.len() {
			let (mut left, mut right) = (accumulator(), accumulator());
			for row in &rows[..cut] {
				left.update(row.clone()).unwrap();
			}
			for row in &rows[cut..] {
				right.update(row.clone()).unwrap();
			}
			left.merge(right.clone_box()).unwrap();
			assert_eq!(left.finalize().unwrap(), expected, "cut at {cut}");
		}
	}

	/// A float in one lane does not stop another lane's integers from coming back as integers.
	#[test]
	fn a_lane_of_integers_stays_integer_beside_a_float_lane() {
		let row = |a: i64, b: f64| {
			Value::Array(vec![Value::from(Number::Int(a)), Value::from(Number::Float(b))].into())
		};
		let mut acc = accumulator();
		for r in [row(i64::MAX, 0.5), row(1, 0.5), row(-1, 0.0)] {
			acc.update(r).unwrap();
		}
		assert_eq!(
			acc.finalize().unwrap(),
			Value::Array(
				vec![Value::from(Number::Int(i64::MAX)), Value::from(Number::Float(1.0))].into()
			)
		);
	}

	/// A decimal lane keeps its precision when a float joins it.
	#[test]
	fn a_decimal_lane_beside_a_float_keeps_the_decimal() {
		let dec = "9007199254740993".parse::<rust_decimal::Decimal>().unwrap();
		let row = |n: Number| Value::Array(vec![Value::from(n)].into());
		let mut acc = accumulator();
		acc.update(row(Number::Decimal(dec))).unwrap();
		acc.update(row(Number::Float(0.0))).unwrap();
		assert_eq!(acc.finalize().unwrap(), row(Number::Decimal(dec) + Number::Float(0.0)));
	}

	/// A sized float keeps its width, so its lane adds as the scalar `vector::sum` adds it.
	#[test]
	fn a_sized_float_lane_adds_at_its_own_width() {
		let row = |n: Number| Value::Array(vec![Value::from(n)].into());
		let (a, b) = (Number::F32(16_777_216.0), Number::F32(1.0));
		let mut acc = accumulator();
		acc.update(row(a.clone())).unwrap();
		acc.update(row(b.clone())).unwrap();
		assert_eq!(acc.finalize().unwrap(), row(a + b));
	}

	/// A narrow float lane adds an integer as the scalar `vector::sum` does, at the float's width.
	#[test]
	fn a_narrow_float_lane_adds_a_sized_integer_as_the_scalar_does() {
		let row = |n: Number| Value::Array(vec![Value::from(n)].into());
		let (a, b) = (Number::F32(16_777_216.0), Number::U8(1));
		let mut acc = accumulator();
		acc.update(row(a.clone())).unwrap();
		acc.update(row(b.clone())).unwrap();
		assert_eq!(acc.finalize().unwrap(), row(a + b));
	}
}
