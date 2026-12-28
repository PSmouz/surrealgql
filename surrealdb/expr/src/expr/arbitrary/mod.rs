//! `Arbitrary` implementations for the expression AST, for structured fuzzing.
//!
//! Most nodes derive `Arbitrary`. The nodes here are written out by hand because a
//! derived draw would build trees the parser can never produce: a required list that
//! is empty, an idiom that starts with a part no path starts with, a clause whose
//! fields must name a selected field, and the like. [`place`] tracks where in a query
//! a node is drawn, so a draw can leave out shapes that are invalid there.

pub mod expr;
pub mod extension;
pub mod idiom;
pub mod index;
pub mod parts;
pub mod place;
pub mod statements;
pub mod utils;

#[cfg(test)]
mod tests;

use arbitrary::{Arbitrary, Result, Unstructured};
pub use idiom::*;
pub use parts::*;
use rust_decimal::Decimal;
pub use utils::*;

use crate::expr::statements::SleepStatement;

impl<'a> Arbitrary<'a> for SleepStatement {
	fn arbitrary(_u: &mut Unstructured<'a>) -> Result<Self> {
		// A fuzzed query must not stall the fuzzer, so every sleep is zero long.
		Ok(Self {
			duration: Default::default(),
		})
	}
}

/// Draws a normalized decimal from a mantissa and a scale.
pub fn arb_decimal<'a>(u: &mut Unstructured<'a>) -> Result<Decimal> {
	let mantissa = i64::arbitrary(u)?;
	let scale = u.int_in_range(0..=28)?;
	Ok(Decimal::new(mantissa, scale).normalize())
}

/// Draws a half-precision float from its bit pattern.
pub fn arb_f16<'a>(u: &mut Unstructured<'a>) -> Result<half::f16> {
	u16::arbitrary(u).map(half::f16::from_bits)
}

/// Draws a non-empty name.
pub fn arb_ident<'a>(u: &mut Unstructured<'a>) -> Result<String> {
	let name = String::arbitrary(u)?;
	if name.is_empty() {
		return Ok("a".to_string());
	}
	Ok(name)
}

/// Draws a name that is always present.
pub fn arb_some_ident<'a>(u: &mut Unstructured<'a>) -> Result<Option<String>> {
	arb_ident(u).map(Some)
}

/// Draws a name that is non-empty when present.
pub fn arb_opt_ident<'a>(u: &mut Unstructured<'a>) -> Result<Option<String>> {
	arb_opt(u, arb_ident)
}

/// Draws a compatibility level, which is 3 or 4 when present.
pub fn arb_compatibility<'a>(u: &mut Unstructured<'a>) -> Result<Option<u8>> {
	if u.arbitrary()? {
		Ok(Some(u.int_in_range(3..=4)?))
	} else {
		Ok(None)
	}
}
