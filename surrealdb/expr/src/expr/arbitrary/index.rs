//! Index and analyzer parameters, drawn within the bounds the parser checks them against.

use arbitrary::{Arbitrary, Result, Unstructured};
use surrealdb_types::Number;

use crate::expr::arbitrary::arb_decimal;
use crate::expr::index::{DiskAnnParams, Distance, HnswParams, Quantizer, VectorType};

/// Draws a numeric index parameter (`LM`, `ALPHA`, a `MINKOWSKI` order): a plain
/// integer, float or decimal, as these clauses take no typed literal such as `1i32`.
pub fn arb_index_number<'a>(u: &mut Unstructured<'a>) -> Result<Number> {
	Ok(match u.int_in_range(0u8..=3)? {
		0 => Number::Int(u.arbitrary()?),
		1 => Number::Float(u.arbitrary()?),
		2 => Number::Decimal(arb_decimal(u)?),
		3 => Number::BigDecimal(u.arbitrary()?),
		_ => unreachable!(),
	})
}

/// Draws a quantizer's `OVERSAMPLE`, which is at least one.
pub fn arb_oversample<'a>(u: &mut Unstructured<'a>) -> Result<u8> {
	u.int_in_range(1..=u8::MAX)
}

/// Draws a quantizer for a vector index whose elements are `vector_type`: binary
/// quantization keeps the sign bit, so it needs a signed type.
fn arb_quantizer<'a>(u: &mut Unstructured<'a>, vector_type: VectorType) -> Result<Quantizer> {
	if matches!(vector_type, VectorType::U8) {
		Ok(Quantizer::None)
	} else {
		u.arbitrary()
	}
}

impl<'a> Arbitrary<'a> for HnswParams {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		let vector_type = u.arbitrary()?;
		Ok(HnswParams {
			dimension: u.arbitrary()?,
			distance: u.arbitrary()?,
			vector_type,
			// `M` is at most 127.
			m: u.int_in_range(0..=127)?,
			m0: u.arbitrary()?,
			ef_construction: u.arbitrary()?,
			extend_candidates: u.arbitrary()?,
			keep_pruned_connections: u.arbitrary()?,
			ml: arb_index_number(u)?,
			use_hashed_vector: u.arbitrary()?,
			quantizer: arb_quantizer(u, vector_type)?,
		})
	}
}

impl<'a> Arbitrary<'a> for DiskAnnParams {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		// DiskANN takes the euclidean and cosine-like distances over F32, F16, I8 and
		// U8 elements; normalized cosine only over the float types.
		let distance = match u.int_in_range(0u8..=3)? {
			0 => Distance::Euclidean,
			1 => Distance::Cosine,
			2 => Distance::InnerProduct,
			3 => Distance::CosineNormalized,
			_ => unreachable!(),
		};
		let vector_type = if matches!(distance, Distance::CosineNormalized) {
			*u.choose(&[VectorType::F32, VectorType::F16])?
		} else {
			*u.choose(&[VectorType::F32, VectorType::F16, VectorType::I8, VectorType::U8])?
		};
		Ok(DiskAnnParams {
			dimension: u.arbitrary()?,
			distance,
			vector_type,
			// `DEGREE` and `L_BUILD` are at least one.
			degree: u.int_in_range(1..=u16::MAX)?,
			l_build: u.int_in_range(1..=u16::MAX)?,
			alpha: arb_index_number(u)?,
			use_hashed_vector: u.arbitrary()?,
			quantizer: arb_quantizer(u, vector_type)?,
		})
	}
}
