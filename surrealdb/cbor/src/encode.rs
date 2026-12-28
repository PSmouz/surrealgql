use crate::{
	ARRAY, BYTES, FALSE, MAP, NEGATIVE, NULL, SIMPLE, TAG, TEXT, TRUE, UNDEFINED, UNSIGNED,
};

/// Appends CBOR items to a byte vector, each head in its shortest form and each length
/// definite.
#[derive(Debug)]
pub struct Encoder<'a> {
	out: &'a mut Vec<u8>,
}

impl<'a> Encoder<'a> {
	/// An encoder that appends to `out`.
	#[inline]
	pub fn new(out: &'a mut Vec<u8>) -> Self {
		Self {
			out,
		}
	}

	/// The bytes written so far, including any `out` held before.
	#[inline]
	pub fn out(&mut self) -> &mut Vec<u8> {
		self.out
	}

	/// A head of major type `major` with argument `n`, in its shortest form.
	#[inline]
	pub fn head(&mut self, major: u8, n: u64) {
		let major = major << 5;
		if n <= 23 {
			self.out.push(major | n as u8);
		} else if n <= u64::from(u8::MAX) {
			self.out.extend_from_slice(&[major | 24, n as u8]);
		} else if n <= u64::from(u16::MAX) {
			self.out.push(major | 25);
			self.out.extend_from_slice(&(n as u16).to_be_bytes());
		} else if n <= u64::from(u32::MAX) {
			self.out.push(major | 26);
			self.out.extend_from_slice(&(n as u32).to_be_bytes());
		} else {
			self.out.push(major | 27);
			self.out.extend_from_slice(&n.to_be_bytes());
		}
	}

	/// An unsigned integer.
	#[inline]
	pub fn uint(&mut self, n: u64) {
		self.head(UNSIGNED, n);
	}

	/// A signed integer.
	#[inline]
	pub fn int(&mut self, n: i64) {
		if n < 0 {
			self.head(NEGATIVE, !(n as u64));
		} else {
			self.head(UNSIGNED, n as u64);
		}
	}

	/// A float, in the narrowest of half, single and double precision that holds its bits
	/// exactly.
	#[inline]
	pub fn float(&mut self, n: f64) {
		let n16 = half::f16::from_f64(n);
		let n32 = n as f32;
		if f64::from(n16).to_bits() == n.to_bits() {
			self.out.push(SIMPLE << 5 | 25);
			self.out.extend_from_slice(&n16.to_be_bytes());
		} else if f64::from(n32).to_bits() == n.to_bits() {
			self.out.push(SIMPLE << 5 | 26);
			self.out.extend_from_slice(&n32.to_be_bytes());
		} else {
			self.out.push(SIMPLE << 5 | 27);
			self.out.extend_from_slice(&n.to_be_bytes());
		}
	}

	/// A text string.
	#[inline]
	pub fn text(&mut self, s: &str) {
		self.head(TEXT, s.len() as u64);
		self.out.extend_from_slice(s.as_bytes());
	}

	/// A byte string.
	#[inline]
	pub fn bytes(&mut self, b: &[u8]) {
		self.head(BYTES, b.len() as u64);
		self.out.extend_from_slice(b);
	}

	/// The head of an array of `len` items.
	#[inline]
	pub fn array(&mut self, len: usize) {
		self.head(ARRAY, len as u64);
	}

	/// The head of a map of `len` entries.
	#[inline]
	pub fn map(&mut self, len: usize) {
		self.head(MAP, len as u64);
	}

	/// A tag, which the next item written is the content of.
	#[inline]
	pub fn tag(&mut self, tag: u64) {
		self.head(TAG, tag);
	}

	/// `true` or `false`.
	#[inline]
	pub fn bool(&mut self, b: bool) {
		self.out.push(
			SIMPLE << 5
				| if b {
					TRUE
				} else {
					FALSE
				},
		);
	}

	/// `null`.
	#[inline]
	pub fn null(&mut self) {
		self.out.push(SIMPLE << 5 | NULL);
	}

	/// `undefined`.
	#[inline]
	pub fn undefined(&mut self) {
		self.out.push(SIMPLE << 5 | UNDEFINED);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::Decoder;

	fn float_bytes(n: f64) -> Vec<u8> {
		let mut out = Vec::new();
		Encoder::new(&mut out).float(n);
		out
	}

	#[test]
	fn a_float_takes_the_narrowest_exact_width() {
		assert_eq!(float_bytes(1.5), [0xf9, 0x3e, 0x00]);
		assert_eq!(float_bytes(65504.0).len(), 3);
		assert_eq!(float_bytes(0.1f32 as f64).len(), 5);
		assert_eq!(float_bytes(0.1).len(), 9);
		assert_eq!(float_bytes(-0.0), [0xf9, 0x80, 0x00]);
		assert_eq!(float_bytes(f64::INFINITY), [0xf9, 0x7c, 0x00]);
	}

	#[test]
	fn a_float_reads_back_with_its_bits() {
		for n in [0.0, -0.0, 1.5, 0.1, 1e-310, f64::MAX, f64::MIN_POSITIVE, f64::NEG_INFINITY] {
			let bytes = float_bytes(n);
			assert_eq!(Decoder::new(&bytes).float().map(f64::to_bits), Some(n.to_bits()));
		}
	}

	#[test]
	fn an_int_reads_back() {
		for n in [0, 1, 23, 24, -1, -24, -25, -256, -257, i64::MIN, i64::MAX] {
			let mut out = Vec::new();
			Encoder::new(&mut out).int(n);
			assert_eq!(Decoder::new(&out).int(), Some(n));
		}
	}
}
