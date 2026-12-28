use std::fmt;

use crate::{ARRAY, BYTES, Decoder, MAP, NEGATIVE, SIMPLE, TAG, TEXT, UNSIGNED};

/// Tag 2: an unsigned bignum, over the big-endian bytes of its magnitude.
pub const TAG_BIGPOS: u64 = 2;
/// Tag 3: a negative bignum, `-1 - n`, over the big-endian bytes of `n`.
pub const TAG_BIGNEG: u64 = 3;

/// A CBOR item read whole into a tree.
///
/// An integer holds any CBOR integer, from `-2^64` to `2^64 - 1`, and a bignum (tag 2 or 3 over
/// at most 16 bytes) whose value lies in that range; a larger bignum is kept as its tag, over the
/// bytes of its magnitude without leading zeros. `undefined` reads as [`Item::Null`]. A text or
/// byte string written in chunks reads as one.
#[derive(Clone, Debug, PartialEq)]
pub enum Item {
	Integer(i128),
	Bytes(Vec<u8>),
	Float(f64),
	Text(String),
	Bool(bool),
	Null,
	Tag(u64, Box<Item>),
	Array(Vec<Item>),
	Map(Vec<(Item, Item)>),
}

/// Why an item could not be read, and at which byte.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
	pub kind: ErrorKind,
	pub offset: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
	/// The input ends inside the item.
	Truncated,
	/// A reserved argument form, an indefinite length where none is allowed, or a chunk of an
	/// indefinite-length string of another type.
	Malformed,
	/// A text string, or a chunk of one, that is not valid UTF-8.
	InvalidUtf8,
	/// A break where an item was expected.
	UnexpectedBreak,
	/// A simple value other than `false`, `true`, `null` and `undefined`.
	UnknownSimple(u8),
	/// Arrays, maps and tags nested past the limit.
	RecursionLimit,
	/// A negative bignum below `-2^127`.
	IntegerTooLarge,
}

impl fmt::Display for Error {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		let what = match self.kind {
			ErrorKind::Truncated => "the input ends inside a CBOR item".to_owned(),
			ErrorKind::Malformed => "malformed CBOR".to_owned(),
			ErrorKind::InvalidUtf8 => "a CBOR text string that is not valid UTF-8".to_owned(),
			ErrorKind::UnexpectedBreak => "a CBOR break where an item was expected".to_owned(),
			ErrorKind::UnknownSimple(x) => format!("the unknown CBOR simple value {x}"),
			ErrorKind::RecursionLimit => "CBOR nested past the recursion limit".to_owned(),
			ErrorKind::IntegerTooLarge => "a CBOR integer too large to read".to_owned(),
		};
		write!(f, "{what} at byte {}", self.offset)
	}
}

impl std::error::Error for Error {}

/// The item at the start of `bytes`, and how many bytes it took; bytes after it are not read.
///
/// `recursion_limit` bounds how many arrays, maps and tags may enclose an item: an item inside
/// that many is read, one inside more is refused. A bignum's tag does not count.
pub fn parse(bytes: &[u8], recursion_limit: usize) -> Result<(Item, usize), Error> {
	let mut parser = Parser {
		d: Decoder::new(bytes),
	};
	let item = parser.item(recursion_limit)?;
	Ok((item, parser.d.position()))
}

/// A head as written: its major type, and its argument, or `None` for an indefinite length (or,
/// in major type 7, a break).
struct Raw {
	major: u8,
	info: u8,
	arg: Option<u64>,
}

struct Parser<'a> {
	d: Decoder<'a>,
}

impl Parser<'_> {
	fn error(&self, kind: ErrorKind) -> Error {
		Error {
			kind,
			offset: self.d.position(),
		}
	}

	fn raw(&mut self) -> Result<Raw, Error> {
		let at = self.d.position();
		let Some(&first) = self.d.rest().first() else {
			return Err(self.error(ErrorKind::Truncated));
		};
		let (major, info) = (first >> 5, first & 0x1f);
		if info == 31 {
			self.d.set_position(at + 1);
			return Ok(Raw {
				major,
				info,
				arg: None,
			});
		}
		if (28..=30).contains(&info) {
			return Err(Error {
				kind: ErrorKind::Malformed,
				offset: at,
			});
		}
		match self.d.head() {
			Some(head) => Ok(Raw {
				major,
				info,
				arg: Some(head.arg),
			}),
			None => Err(Error {
				kind: ErrorKind::Truncated,
				offset: at,
			}),
		}
	}

	fn take(&mut self, len: u64) -> Result<&[u8], Error> {
		let at = self.d.position();
		self.d.take(len).ok_or(Error {
			kind: ErrorKind::Truncated,
			offset: at,
		})
	}

	/// The chunks of a string of major type `major` written with an indefinite length, joined.
	/// A chunk of indefinite length is itself read as chunks.
	fn chunks(
		&mut self,
		major: u8,
		mut f: impl FnMut(&[u8]) -> Result<(), ErrorKind>,
	) -> Result<(), Error> {
		let mut depth = 1usize;
		loop {
			let at = self.d.position();
			let raw = self.raw()?;
			match (raw.major, raw.arg) {
				(SIMPLE, None) => {
					depth -= 1;
					if depth == 0 {
						return Ok(());
					}
				}
				(m, None) if m == major => depth += 1,
				(m, Some(len)) if m == major => {
					let chunk = self.take(len)?;
					f(chunk).map_err(|kind| Error {
						kind,
						offset: at,
					})?;
				}
				_ => {
					return Err(Error {
						kind: ErrorKind::Malformed,
						offset: at,
					});
				}
			}
		}
	}

	fn bytes(&mut self, arg: Option<u64>) -> Result<Vec<u8>, Error> {
		match arg {
			Some(len) => Ok(self.take(len)?.to_vec()),
			None => {
				let mut out = Vec::new();
				self.chunks(BYTES, |chunk| {
					out.extend_from_slice(chunk);
					Ok(())
				})?;
				Ok(out)
			}
		}
	}

	fn text(&mut self, arg: Option<u64>) -> Result<String, Error> {
		match arg {
			Some(len) => {
				let at = self.d.position();
				let bytes = self.take(len)?;
				std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| Error {
					kind: ErrorKind::InvalidUtf8,
					offset: at,
				})
			}
			None => {
				let mut out = String::new();
				self.chunks(TEXT, |chunk| {
					out.push_str(std::str::from_utf8(chunk).map_err(|_| ErrorKind::InvalidUtf8)?);
					Ok(())
				})?;
				Ok(out)
			}
		}
	}

	/// The items of an array, or the keys and values of a map, up to its count or its break.
	fn items(&mut self, arg: Option<u64>, budget: usize) -> Result<Vec<Item>, Error> {
		let mut items = Vec::new();
		match arg {
			Some(count) => {
				// A count is not trusted to size the vector beyond what the input could hold.
				items.reserve(count.min(self.d.rest().len() as u64) as usize);
				for _ in 0..count {
					items.push(self.item(budget)?);
				}
			}
			None => loop {
				if self.d.rest().first() == Some(&0xff) {
					self.d.set_position(self.d.position() + 1);
					break;
				}
				items.push(self.item(budget)?);
			},
		}
		Ok(items)
	}

	fn item(&mut self, budget: usize) -> Result<Item, Error> {
		let at = self.d.position();
		let raw = self.raw()?;
		let malformed = Error {
			kind: ErrorKind::Malformed,
			offset: at,
		};
		let nested = |budget: usize| {
			budget.checked_sub(1).ok_or(Error {
				kind: ErrorKind::RecursionLimit,
				offset: at,
			})
		};
		Ok(match raw.major {
			UNSIGNED => Item::Integer(i128::from(raw.arg.ok_or(malformed)?)),
			NEGATIVE => Item::Integer(-1 - i128::from(raw.arg.ok_or(malformed)?)),
			BYTES => Item::Bytes(self.bytes(raw.arg)?),
			TEXT => Item::Text(self.text(raw.arg)?),
			ARRAY => Item::Array(self.items(raw.arg, nested(budget)?)?),
			MAP => {
				let budget = nested(budget)?;
				let mut entries = Vec::new();
				match raw.arg {
					Some(count) => {
						entries.reserve(count.min(self.d.rest().len() as u64 / 2) as usize);
						for _ in 0..count {
							let key = self.item(budget)?;
							entries.push((key, self.item(budget)?));
						}
					}
					None => loop {
						if self.d.rest().first() == Some(&0xff) {
							self.d.set_position(self.d.position() + 1);
							break;
						}
						let key = self.item(budget)?;
						entries.push((key, self.item(budget)?));
					},
				}
				Item::Map(entries)
			}
			TAG => {
				let tag = raw.arg.ok_or(malformed)?;
				if let Some(item) = self.bignum(tag)? {
					return Ok(item);
				}
				Item::Tag(tag, Box::new(self.item(nested(budget)?)?))
			}
			_ => match (raw.info, raw.arg) {
				(_, None) => {
					return Err(Error {
						kind: ErrorKind::UnexpectedBreak,
						offset: at,
					});
				}
				(25..=27, Some(bits)) => Item::Float(
					crate::Head {
						major: SIMPLE,
						info: raw.info,
						arg: bits,
					}
					.float()
					.ok_or(malformed)?,
				),
				(_, Some(simple)) => match simple as u8 {
					crate::FALSE => Item::Bool(false),
					crate::TRUE => Item::Bool(true),
					crate::NULL | crate::UNDEFINED => Item::Null,
					other => {
						return Err(Error {
							kind: ErrorKind::UnknownSimple(other),
							offset: at,
						});
					}
				},
			},
		})
	}

	/// A bignum whose tag `tag` was just read, where the tag is 2 or 3 and its content is a
	/// definite-length byte string of at most 16 bytes; `None` otherwise, with nothing more read.
	fn bignum(&mut self, tag: u64) -> Result<Option<Item>, Error> {
		if tag != TAG_BIGPOS && tag != TAG_BIGNEG {
			return Ok(None);
		}
		let Some(head) = self.d.peek().filter(|h| h.major == BYTES && h.arg <= 16) else {
			return Ok(None);
		};
		let at = self.d.position();
		self.d.head();
		let bytes = self.take(head.arg)?;
		let mut be = [0u8; 16];
		be[16 - bytes.len()..].copy_from_slice(bytes);
		let magnitude = u128::from_be_bytes(be);
		let fits = magnitude <= u128::from(u64::MAX);
		Ok(Some(match tag {
			TAG_BIGPOS if fits => Item::Integer(magnitude as i128),
			TAG_BIGPOS => Item::Tag(TAG_BIGPOS, Box::new(Item::Bytes(stripped(magnitude)))),
			_ => {
				if magnitude > i128::MAX as u128 {
					return Err(Error {
						kind: ErrorKind::IntegerTooLarge,
						offset: at,
					});
				}
				if fits {
					Item::Integer(-1 - magnitude as i128)
				} else {
					Item::Tag(TAG_BIGNEG, Box::new(Item::Bytes(stripped(magnitude))))
				}
			}
		}))
	}
}

/// The big-endian bytes of `n` without leading zeros.
fn stripped(n: u128) -> Vec<u8> {
	let be = n.to_be_bytes();
	let first = (n.leading_zeros() / 8) as usize;
	be[first..].to_vec()
}
