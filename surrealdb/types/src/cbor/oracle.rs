//! [`surrealdb_cbor::parse`] checked against `ciborium`, the reference it replaces: for every
//! input, both accept it or both refuse it, and where they accept it they read the same tree from
//! the same number of bytes, at every recursion limit.

use surrealdb_cbor::Item;

/// `ciborium`'s tree as an [`Item`].
fn from_ciborium(value: ciborium::Value) -> Item {
	match value {
		ciborium::Value::Integer(i) => Item::Integer(i128::from(i)),
		ciborium::Value::Bytes(b) => Item::Bytes(b),
		ciborium::Value::Float(f) => Item::Float(f),
		ciborium::Value::Text(t) => Item::Text(t),
		ciborium::Value::Bool(b) => Item::Bool(b),
		ciborium::Value::Null => Item::Null,
		ciborium::Value::Tag(t, v) => Item::Tag(t, Box::new(from_ciborium(*v))),
		ciborium::Value::Array(a) => Item::Array(a.into_iter().map(from_ciborium).collect()),
		ciborium::Value::Map(m) => {
			Item::Map(m.into_iter().map(|(k, v)| (from_ciborium(k), from_ciborium(v))).collect())
		}
		other => panic!("ciborium read a value this module does not map: {other:?}"),
	}
}

/// An [`Item`] as `ciborium`'s tree, for writing with `ciborium`.
pub(super) fn to_ciborium(item: Item) -> ciborium::Value {
	match item {
		Item::Integer(i) => ciborium::Value::Integer(
			ciborium::value::Integer::try_from(i).expect("an item's integer is a CBOR integer"),
		),
		Item::Bytes(b) => ciborium::Value::Bytes(b),
		Item::Float(f) => ciborium::Value::Float(f),
		Item::Text(t) => ciborium::Value::Text(t),
		Item::Bool(b) => ciborium::Value::Bool(b),
		Item::Null => ciborium::Value::Null,
		Item::Tag(t, v) => ciborium::Value::Tag(t, Box::new(to_ciborium(*v))),
		Item::Array(a) => ciborium::Value::Array(a.into_iter().map(to_ciborium).collect()),
		Item::Map(m) => ciborium::Value::Map(
			m.into_iter().map(|(k, v)| (to_ciborium(k), to_ciborium(v))).collect(),
		),
	}
}

/// What a parse answers, comparable: the tree's debug form (so a NaN equals itself) and the
/// bytes it took, or that it refused.
fn outcome(result: Option<(Item, usize)>) -> Option<(String, usize)> {
	result.map(|(item, read)| (format!("{item:?}"), read))
}

fn agree(bytes: &[u8]) {
	for limit in 0..=8 {
		let ours = surrealdb_cbor::parse(bytes, limit).ok();
		let mut rest = bytes;
		let theirs =
			ciborium::de::from_reader_with_recursion_limit::<ciborium::Value, _>(&mut rest, limit)
				.ok()
				.map(|v| (from_ciborium(v), bytes.len() - rest.len()));
		assert_eq!(outcome(ours), outcome(theirs), "limit {limit}, bytes {bytes:02x?}");
	}
}

/// A small deterministic generator, so a failure names its seed.
struct XorShift(u64);

impl XorShift {
	fn next(&mut self) -> u64 {
		self.0 ^= self.0 << 13;
		self.0 ^= self.0 >> 7;
		self.0 ^= self.0 << 17;
		self.0
	}

	fn below(&mut self, n: u64) -> u64 {
		self.next() % n
	}
}

/// A head of major type `major` with argument `n`, in the form `width` picks: 0 the shortest,
/// 1 to 4 a one, two, four or eight byte argument, where it fits.
fn head(out: &mut Vec<u8>, major: u8, n: u64, width: u64) {
	let m = major << 5;
	match width {
		1 if n <= 0xff => out.extend_from_slice(&[m | 24, n as u8]),
		2 if n <= 0xffff => {
			out.push(m | 25);
			out.extend_from_slice(&(n as u16).to_be_bytes());
		}
		3 if n <= 0xffff_ffff => {
			out.push(m | 26);
			out.extend_from_slice(&(n as u32).to_be_bytes());
		}
		4 => {
			out.push(m | 27);
			out.extend_from_slice(&n.to_be_bytes());
		}
		_ => surrealdb_cbor::Encoder::new(out).head(major, n),
	}
}

/// A random well-formed item, at most `depth` deep, in any of the forms the format allows:
/// non-minimal heads, indefinite and chunked strings, every tag and simple value.
fn random_item(rng: &mut XorShift, out: &mut Vec<u8>, depth: u32) {
	let width = rng.below(6);
	match rng.below(if depth == 0 {
		6
	} else {
		9
	}) {
		0 => head(out, 0, rng.next() >> rng.below(64), width),
		1 => head(out, 1, rng.next() >> rng.below(64), width),
		2 | 3 => {
			let major = if rng.below(2) == 0 {
				2
			} else {
				3
			};
			let text = ["", "a", "é", "日本", "🦀x", "\u{7ff}"];
			let chunk = |rng: &mut XorShift, out: &mut Vec<u8>| {
				let s = text[rng.below(text.len() as u64) as usize];
				let mut bytes = s.as_bytes().to_vec();
				if rng.below(16) == 0 && !bytes.is_empty() {
					// Cut a character in two.
					bytes.pop();
				}
				head(out, major, bytes.len() as u64, rng.below(6));
				out.extend_from_slice(&bytes);
			};
			if rng.below(3) == 0 {
				out.push(major << 5 | 31);
				for _ in 0..rng.below(4) {
					if rng.below(8) == 0 {
						// A nested indefinite chunk.
						out.push(major << 5 | 31);
						chunk(rng, out);
						out.push(0xff);
					} else {
						chunk(rng, out);
					}
				}
				out.push(0xff);
			} else {
				chunk(rng, out);
			}
		}
		4 => {
			// A simple value or float, in every form.
			match rng.below(5) {
				0 => out.push(0xe0 | rng.below(24) as u8),
				1 => out.extend_from_slice(&[0xf8, rng.next() as u8]),
				2 => {
					out.push(0xf9);
					out.extend_from_slice(&(rng.next() as u16).to_be_bytes());
				}
				3 => {
					out.push(0xfa);
					out.extend_from_slice(&(rng.next() as u32).to_be_bytes());
				}
				_ => {
					out.push(0xfb);
					out.extend_from_slice(&rng.next().to_be_bytes());
				}
			}
		}
		5 => {
			// A bignum, of any length.
			head(out, 6, 2 + rng.below(2), width);
			let len = rng.below(20);
			head(out, 2, len, rng.below(6));
			for _ in 0..len {
				out.push(if rng.below(3) == 0 {
					0
				} else {
					rng.next() as u8
				});
			}
		}
		6 => {
			let count = rng.below(4);
			if rng.below(3) == 0 {
				out.push(0x9f);
				for _ in 0..count {
					random_item(rng, out, depth - 1);
				}
				out.push(0xff);
			} else {
				head(out, 4, count, width);
				for _ in 0..count {
					random_item(rng, out, depth - 1);
				}
			}
		}
		7 => {
			let count = rng.below(4);
			let indefinite = rng.below(3) == 0;
			if indefinite {
				out.push(0xbf);
			} else {
				head(out, 5, count, width);
			}
			for _ in 0..count {
				random_item(rng, out, depth - 1);
				random_item(rng, out, depth - 1);
			}
			if indefinite {
				out.push(0xff);
			}
		}
		_ => {
			let tags = [0, 2, 3, 6, 7, 8, 12, 14, 37, 49, 57, 88, 180, 193, 0xffff, u64::MAX];
			head(out, 6, tags[rng.below(tags.len() as u64) as usize], width);
			random_item(rng, out, depth - 1);
		}
	}
}

#[test]
fn random_items_parse_as_ciborium_parses_them() {
	let mut rng = XorShift(0x2545_f491_4f6c_dd1d);
	for _ in 0..20_000 {
		let mut bytes = Vec::new();
		random_item(&mut rng, &mut bytes, 4);
		agree(&bytes);
		// The same bytes damaged: a byte changed, or cut short.
		let mut damaged = bytes.clone();
		if !damaged.is_empty() {
			let at = rng.below(damaged.len() as u64) as usize;
			damaged[at] = rng.next() as u8;
			agree(&damaged);
			damaged.truncate(at);
			agree(&damaged);
		}
	}
}

#[test]
fn random_bytes_parse_as_ciborium_parses_them() {
	let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
	for _ in 0..50_000 {
		let len = rng.below(24) as usize;
		let bytes: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
		agree(&bytes);
	}
}

#[test]
fn every_one_and_two_byte_head_parses_as_ciborium_parses_it() {
	for first in 0..=255u8 {
		for second in [0x00, 0x01, 0x14, 0x17, 0x18, 0x20, 0x61, 0x80, 0xa0, 0xf6, 0xff] {
			agree(&[first]);
			agree(&[first, second]);
			agree(&[first, second, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
		}
	}
}

#[test]
fn bignums_parse_as_ciborium_parses_them() {
	for tag in [0xc2u8, 0xc3] {
		for len in 0..=20usize {
			for fill in [0x00u8, 0x01, 0x7f, 0x80, 0xff] {
				let mut bytes = vec![tag];
				head(&mut bytes, 2, len as u64, 0);
				bytes.extend(std::iter::repeat_n(fill, len));
				agree(&bytes);
				// A leading zero before the magnitude.
				let mut padded = vec![tag];
				head(&mut padded, 2, len as u64 + 1, 0);
				padded.push(0);
				padded.extend(std::iter::repeat_n(fill, len));
				agree(&padded);
			}
		}
		// Bytes written in chunks, and something other than bytes.
		agree(&[tag, 0x5f, 0x41, 0x01, 0xff]);
		agree(&[tag, 0x01]);
		agree(&[tag, 0x61, b'a']);
	}
}

#[test]
fn long_and_chunked_text_parses_as_ciborium_parses_it() {
	// Longer than ciborium's 4096-byte scratch buffer, with a character across each boundary.
	for len in [4095usize, 4096, 4097, 8191, 8193] {
		for split in [0usize, 1, 2, 3] {
			let mut text = "a".repeat(len - split);
			text.push_str(&"é".repeat(split.div_ceil(2)));
			let mut bytes = Vec::new();
			head(&mut bytes, 3, text.len() as u64, 0);
			bytes.extend_from_slice(text.as_bytes());
			agree(&bytes);
			// Invalid UTF-8 at the end, and inside.
			let mut bad = bytes.clone();
			*bad.last_mut().unwrap() = 0xff;
			agree(&bad);
			let mid = bad.len() / 2;
			bad[mid] = 0xc3;
			agree(&bad);
		}
	}
	// A character split across two chunks of an indefinite-length text.
	agree(&[0x7f, 0x61, 0xc3, 0x61, 0xa9, 0xff]);
	agree(&[0x7f, 0x62, 0xc3, 0xa9, 0xff]);
	// A chunk of the wrong type.
	agree(&[0x7f, 0x41, b'a', 0xff]);
	agree(&[0x5f, 0x61, b'a', 0xff]);
}

#[test]
fn encoded_values_parse_as_ciborium_parses_them() {
	for value in super::read::tests::corpus() {
		for bytes in
			[super::encode(value.clone()).unwrap_or_default(), super::encode_v2(value).unwrap()]
		{
			agree(&bytes);
		}
	}
}
