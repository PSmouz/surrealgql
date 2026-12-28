use std::hash::{Hash, Hasher};

use surrealdb_types::{SqlFormat, ToSql};

#[derive(Clone, Debug, PartialOrd)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum Scoring {
	Bm {
		k1: f32,
		b: f32,
	}, // BestMatching25
	// Written by no index definition the parser accepts.
	#[cfg_attr(feature = "arbitrary", arbitrary(skip))]
	Vs, // VectorSearch
}

impl Eq for Scoring {}

impl PartialEq for Scoring {
	fn eq(&self, other: &Self) -> bool {
		match (self, other) {
			(
				Scoring::Bm {
					k1,
					b,
				},
				Scoring::Bm {
					k1: other_k1,
					b: other_b,
				},
			) => k1.to_bits() == other_k1.to_bits() && b.to_bits() == other_b.to_bits(),
			(Scoring::Vs, Scoring::Vs) => true,
			_ => false,
		}
	}
}

impl Hash for Scoring {
	fn hash<H: Hasher>(&self, state: &mut H) {
		match self {
			Scoring::Bm {
				k1,
				b,
			} => {
				k1.to_bits().hash(state);
				b.to_bits().hash(state);
			}
			Scoring::Vs => 0.hash(state),
		}
	}
}

impl Default for Scoring {
	fn default() -> Self {
		Self::Bm {
			k1: 1.2,
			b: 0.75,
		}
	}
}

impl ToSql for Scoring {
	fn fmt_sql(&self, f: &mut String, _fmt: SqlFormat) {
		match self {
			Self::Bm {
				k1,
				b,
			} => {
				f.push_str("BM25(");
				fmt_bm25_param(f, *k1);
				f.push(',');
				fmt_bm25_param(f, *b);
				f.push(')');
			}
			Self::Vs => f.push_str("VS"),
		}
	}
}

/// Writes a `BM25` parameter as a float literal that reads back to the same `f32`.
///
/// The clause takes a number or `Infinity`, each with an optional sign, or `NaN`. A
/// value too large for a 64-bit integer is written with an exponent, as its plain
/// digits would read as an overflowing integer.
fn fmt_bm25_param(f: &mut String, v: f32) {
	use std::fmt::Write;
	if v.is_nan() {
		f.push_str("NaN");
	} else if v == f32::INFINITY {
		f.push_str("Infinity");
	} else if v == f32::NEG_INFINITY {
		f.push_str("-Infinity");
	} else if v.abs() >= 1e18 {
		let _ = write!(f, "{v:e}");
	} else {
		let _ = write!(f, "{v}");
	}
}
