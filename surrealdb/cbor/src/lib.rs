//! CBOR (RFC 8949) primitives for SurrealDB's `cbor` and `cbor.2` wire formats.
//!
//! [`Encoder`] writes items in the form SurrealDB writes them: every head in its shortest form,
//! every length definite, every float in the narrowest of half, single and double precision
//! that holds it exactly. [`Decoder`] reads items from a byte slice in place, borrowing text and
//! bytes from it, and reads only definite-length forms: an indefinite length or a reserved
//! argument is not read, and a caller reads such an item another way.
//!
//! [`parse`] reads a whole item into an [`Item`] tree, in any well-formed form.
//!
//! None of these knows how a SurrealDB value maps to CBOR; that mapping is built on them.

mod decode;
mod encode;
mod item;

pub use decode::Decoder;
pub use encode::Encoder;
pub use item::{Error, ErrorKind, Item, TAG_BIGNEG, TAG_BIGPOS, parse};

/// Major type 0: an unsigned integer.
pub const UNSIGNED: u8 = 0;
/// Major type 1: a negative integer, `-1 - argument`.
pub const NEGATIVE: u8 = 1;
/// Major type 2: a byte string.
pub const BYTES: u8 = 2;
/// Major type 3: a UTF-8 text string.
pub const TEXT: u8 = 3;
/// Major type 4: an array.
pub const ARRAY: u8 = 4;
/// Major type 5: a map.
pub const MAP: u8 = 5;
/// Major type 6: a tagged item.
pub const TAG: u8 = 6;
/// Major type 7: a simple value or a float.
pub const SIMPLE: u8 = 7;

/// The simple value `false`.
pub const FALSE: u8 = 20;
/// The simple value `true`.
pub const TRUE: u8 = 21;
/// The simple value `null`.
pub const NULL: u8 = 22;
/// The simple value `undefined`.
pub const UNDEFINED: u8 = 23;

/// A CBOR head: its major type, its additional information, and the argument that follows.
///
/// For major types 0 to 6 the argument is the integer, length, count or tag number. For major
/// type 7 it is the simple value (additional information below 24) or the bits of a float
/// (25, 26 and 27: half, single and double precision).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
	pub major: u8,
	pub info: u8,
	pub arg: u64,
}

impl Head {
	/// The float this head carries, widened to `f64`; `None` where it is not a float.
	#[inline]
	pub fn float(self) -> Option<f64> {
		if self.major != SIMPLE {
			return None;
		}
		match self.info {
			25 => Some(f64::from(half::f16::from_bits(self.arg as u16))),
			26 => Some(f64::from(f32::from_bits(self.arg as u32))),
			27 => Some(f64::from_bits(self.arg)),
			_ => None,
		}
	}

	/// The integer this head carries, where it is an integer an `i64` holds.
	#[inline]
	pub fn int(self) -> Option<i64> {
		match self.major {
			UNSIGNED => i64::try_from(self.arg).ok(),
			NEGATIVE => i64::try_from(self.arg).ok().map(|n| -1 - n),
			_ => None,
		}
	}

	/// The integer this head carries, as an `i128`, which holds every CBOR integer.
	#[inline]
	pub fn wide_int(self) -> Option<i128> {
		match self.major {
			UNSIGNED => Some(i128::from(self.arg)),
			NEGATIVE => Some(-1 - i128::from(self.arg)),
			_ => None,
		}
	}
}
