use crate::{ARRAY, BYTES, Head, MAP, NEGATIVE, SIMPLE, TAG, TEXT, UNSIGNED};

/// Reads CBOR items from a byte slice in place.
///
/// Every read returns `None` where the input does not hold what was asked for in a
/// definite-length form: the input ends inside it, it uses a reserved or indefinite argument,
/// or it is of another type. After a `None` the position is wherever the read stopped; a caller
/// that reads the item another way returns to its start with [`Decoder::set_position`].
#[derive(Clone, Debug)]
pub struct Decoder<'a> {
	bytes: &'a [u8],
	pos: usize,
}

impl<'a> Decoder<'a> {
	/// A decoder at the start of `bytes`.
	#[inline]
	pub fn new(bytes: &'a [u8]) -> Self {
		Self {
			bytes,
			pos: 0,
		}
	}

	/// The whole input.
	#[inline]
	pub fn bytes(&self) -> &'a [u8] {
		self.bytes
	}

	/// How many bytes have been read.
	#[inline]
	pub fn position(&self) -> usize {
		self.pos
	}

	/// Move to `pos`, a position this decoder reported; past the end, every read is `None`.
	#[inline]
	pub fn set_position(&mut self, pos: usize) {
		self.pos = pos;
	}

	/// The input not yet read.
	#[inline]
	pub fn rest(&self) -> &'a [u8] {
		self.bytes.get(self.pos..).unwrap_or_default()
	}

	/// The head at the read position, without moving past it.
	#[inline]
	pub fn peek(&self) -> Option<Head> {
		self.clone().head()
	}

	/// The head at the read position, moving past it.
	#[inline]
	pub fn head(&mut self) -> Option<Head> {
		let first = *self.bytes.get(self.pos)?;
		let major = first >> 5;
		let info = first & 0x1f;
		let (arg, len) = match info {
			0..=23 => (u64::from(info), 0),
			24 => (u64::from(*self.bytes.get(self.pos + 1)?), 1),
			25 => (u64::from(u16::from_be_bytes(self.array_at(self.pos + 1)?)), 2),
			26 => (u64::from(u32::from_be_bytes(self.array_at(self.pos + 1)?)), 4),
			27 => (u64::from_be_bytes(self.array_at(self.pos + 1)?), 8),
			// Reserved forms and indefinite lengths.
			_ => return None,
		};
		self.pos += 1 + len;
		Some(Head {
			major,
			info,
			arg,
		})
	}

	/// The head at the read position where its major type is `major`, moving past it.
	#[inline]
	pub fn head_of(&mut self, major: u8) -> Option<Head> {
		let head = self.peek().filter(|h| h.major == major)?;
		self.head();
		Some(head)
	}

	#[inline]
	fn array_at<const N: usize>(&self, at: usize) -> Option<[u8; N]> {
		self.bytes.get(at..at.checked_add(N)?)?.try_into().ok()
	}

	/// The next `len` bytes, moving past them.
	#[inline]
	pub fn take(&mut self, len: u64) -> Option<&'a [u8]> {
		let len = usize::try_from(len).ok()?;
		let end = self.pos.checked_add(len)?;
		let slice = self.bytes.get(self.pos..end)?;
		self.pos = end;
		Some(slice)
	}

	/// The `len` bytes of a text string whose head was read, as UTF-8 text.
	#[inline]
	pub fn text_of(&mut self, len: u64) -> Option<&'a str> {
		std::str::from_utf8(self.take(len)?).ok()
	}

	/// The text string at the read position.
	#[inline]
	pub fn text(&mut self) -> Option<&'a str> {
		let head = self.head_of(TEXT)?;
		self.text_of(head.arg)
	}

	/// The byte string at the read position.
	#[inline]
	pub fn byte_string(&mut self) -> Option<&'a [u8]> {
		let head = self.head_of(BYTES)?;
		self.take(head.arg)
	}

	/// The count of the array at the read position.
	#[inline]
	pub fn array(&mut self) -> Option<u64> {
		self.head_of(ARRAY).map(|h| h.arg)
	}

	/// The count of entries of the map at the read position.
	#[inline]
	pub fn map(&mut self) -> Option<u64> {
		self.head_of(MAP).map(|h| h.arg)
	}

	/// The tag number at the read position.
	#[inline]
	pub fn tag(&mut self) -> Option<u64> {
		self.head_of(TAG).map(|h| h.arg)
	}

	/// The integer at the read position, where an `i64` holds it.
	#[inline]
	pub fn int(&mut self) -> Option<i64> {
		let start = self.pos;
		let int = self.head().and_then(Head::int);
		if int.is_none() {
			self.pos = start;
		}
		int
	}

	/// The float at the read position, in any precision, widened to `f64`.
	#[inline]
	pub fn float(&mut self) -> Option<f64> {
		let start = self.pos;
		let float = self.head().and_then(Head::float);
		if float.is_none() {
			self.pos = start;
		}
		float
	}

	/// Move past the item at the read position without reading it, where it nests within
	/// `budget` levels of arrays, maps and tags and every part of it is in a definite-length
	/// form.
	pub fn skip(&mut self, budget: usize) -> Option<()> {
		let mut pending: u64 = 1;
		// The items left to skip at each enclosing level, and the levels left there, innermost
		// last.
		let mut stack: Vec<(u64, usize)> = Vec::new();
		let mut budget = budget;
		loop {
			while pending == 0 {
				match stack.pop() {
					Some(outer) => (pending, budget) = outer,
					None => return Some(()),
				}
			}
			pending -= 1;
			let head = self.head()?;
			let (nested, count) = match head.major {
				UNSIGNED | NEGATIVE | SIMPLE => (false, 0),
				BYTES | TEXT => {
					self.take(head.arg)?;
					(false, 0)
				}
				ARRAY => (true, head.arg),
				MAP => (true, head.arg.checked_mul(2)?),
				TAG => (true, 1),
				_ => return None,
			};
			if nested {
				stack.push((pending, budget));
				budget = budget.checked_sub(1)?;
				pending = count;
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::Encoder;

	#[test]
	fn a_head_reads_each_argument_width() {
		for n in
			[0, 23, 24, 255, 256, 65_535, 65_536, u32::MAX as u64, u32::MAX as u64 + 1, u64::MAX]
		{
			let mut out = Vec::new();
			Encoder::new(&mut out).uint(n);
			let mut d = Decoder::new(&out);
			assert_eq!(d.head().map(|h| (h.major, h.arg)), Some((UNSIGNED, n)));
			assert_eq!(d.position(), out.len());
		}
	}

	#[test]
	fn reserved_and_indefinite_forms_are_not_read() {
		for first in [0x1c, 0x1d, 0x1e, 0x5f, 0x7f, 0x9f, 0xbf] {
			assert_eq!(Decoder::new(&[first, 0, 0]).head(), None, "{first:#x}");
		}
	}

	#[test]
	fn a_truncated_item_is_not_read() {
		let mut out = Vec::new();
		Encoder::new(&mut out).text("hello");
		for len in 0..out.len() {
			assert_eq!(Decoder::new(&out[..len]).text(), None);
		}
		assert_eq!(Decoder::new(&out).text(), Some("hello"));
	}

	#[test]
	fn a_skip_stops_at_its_budget() {
		// [[[1]]]
		let bytes = [0x81, 0x81, 0x81, 0x01];
		assert_eq!(Decoder::new(&bytes).skip(2), None);
		let mut d = Decoder::new(&bytes);
		assert_eq!(d.skip(3), Some(()));
		assert_eq!(d.position(), bytes.len());
	}

	#[test]
	fn a_skip_does_not_trust_a_count_past_the_input() {
		// An array claiming u64::MAX items.
		let bytes = [0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
		assert_eq!(Decoder::new(&bytes).skip(8), None);
	}

	#[test]
	fn an_int_read_of_another_type_leaves_the_position() {
		let mut d = Decoder::new(&[0x61, b'a']);
		assert_eq!(d.int(), None);
		assert_eq!(d.position(), 0);
		assert_eq!(d.text(), Some("a"));
	}
}
