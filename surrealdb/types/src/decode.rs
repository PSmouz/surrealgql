//! Reading values that borrow from the result they are read from.

use std::borrow::Cow;
use std::collections::BTreeMap;

use surrealdb_cbor::{ARRAY, BYTES, MAP, SIMPLE, TAG, TEXT};

use crate::{
	Array, Bytes, CborReader, ConversionError, Datetime, Duration, Error, Number, Object, RecordId,
	RecordIdKey, SurrealValue, Table, Uuid, Value,
};

/// The tag under which `cbor` writes `NONE`, as `null`.
const TAG_NONE: u64 = 6;
/// The tag under which `cbor` writes a record id, as an array of its table and its key.
const TAG_RECORDID: u64 = 8;

/// A type read from a query's result that may borrow from it.
///
/// A result is read from the CBOR it arrived in ([`SurrealDecode::decode`], over the bytes of the
/// response) or from the [`Value`] it was decoded into ([`SurrealDecode::decode_value`]), and both
/// answer alike for the same result. `&str`, `&[u8]`, `Cow<str>`, [`ValueRef`] and
/// [`RecordIdRef`] borrow their text and bytes from what they are read from, so reading them
/// copies none of it; every [`SurrealValue`] type listed here is read as
/// [`SurrealValue::from_cbor`] and [`SurrealValue::from_value`] read it. A struct whose named
/// fields are all `SurrealDecode` derives it with `#[derive(SurrealDecode)]`.
pub trait SurrealDecode<'de>: Sized {
	/// Reads `Self` from the CBOR item at the reader's position, leaving the reader past it.
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error>;

	/// Reads `Self` from `value`.
	fn decode_value(value: &'de Value) -> Result<Self, Error>;

	/// `Self` for a field an object does not hold: what reading `NONE` answers.
	fn missing() -> Result<Self, Error> {
		Self::decode_value(&NONE)
	}
}

/// `NONE`, which a missing field is read as.
static NONE: Value = Value::None;

/// The error converting the CBOR item at the reader's position into a `T` gives: the item is
/// decoded into a [`Value`], so that it is refused as [`SurrealValue::from_value`] refuses it.
fn refused<T: SurrealValue, R>(reader: &mut CborReader<'_>) -> Result<R, Error> {
	let value = reader.value()?;
	Err(ConversionError::from_value(T::kind_of(), &value).into())
}

/// Whether the item at the reader's position has the major type `major`.
fn peeks(reader: &mut CborReader<'_>, major: u8) -> bool {
	reader.decoder().peek().is_some_and(|head| head.major == major)
}

/// Reads `NONE` (`null` or `undefined` under tag 6, in either form of a simple value, as decoding
/// reads it) at the reader's position, leaving the reader past it; where the item is anything
/// else, leaves the reader where it was and answers `false`.
fn none(reader: &mut CborReader<'_>) -> bool {
	let start = reader.checkpoint();
	// The tag is a level of nesting, as it is for decoding.
	if reader.decoder().head_of(TAG).is_some_and(|head| head.arg == TAG_NONE)
		&& reader.enter().is_some()
		&& reader.decoder().head_of(SIMPLE).is_some_and(|head| {
			// A float is a simple value too: its bits are no simple value's number.
			head.info <= 24
				&& (head.arg == u64::from(surrealdb_cbor::NULL)
					|| head.arg == u64::from(surrealdb_cbor::UNDEFINED))
		}) {
		reader.leave();
		return true;
	}
	reader.restore(start);
	false
}

macro_rules! owned {
	($($ty:ty),* $(,)?) => {$(
		impl<'de> SurrealDecode<'de> for $ty {
			#[inline]
			fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
				<$ty as SurrealValue>::from_cbor(reader)
			}

			#[inline]
			fn decode_value(value: &'de Value) -> Result<Self, Error> {
				<$ty as SurrealValue>::from_value(value.clone())
			}
		}
	)*};
}

owned!(
	bool, i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64, String, Value, Number,
	Datetime, Duration, Uuid, RecordId, Table, Object, Array, Bytes,
);

impl<'de: 'a, 'a> SurrealDecode<'de> for &'a str {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		let start = reader.checkpoint();
		if peeks(reader, TEXT)
			&& let Some(text) = reader.decoder().text()
		{
			return Ok(text);
		}
		reader.restore(start);
		refused::<String, _>(reader)
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		let Value::String(text) = value else {
			return Err(ConversionError::from_value(String::kind_of(), value).into());
		};
		Ok(text.as_str())
	}
}

impl<'de: 'a, 'a> SurrealDecode<'de> for &'a [u8] {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		let start = reader.checkpoint();
		if let Some(head) = reader.decoder().peek().filter(|head| head.major == BYTES) {
			reader.decoder().head();
			if let Some(bytes) = reader.decoder().take(head.arg) {
				return Ok(bytes);
			}
		}
		reader.restore(start);
		refused::<Bytes, _>(reader)
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		let Value::Bytes(bytes) = value else {
			return Err(ConversionError::from_value(Bytes::kind_of(), value).into());
		};
		Ok(&bytes[..])
	}
}

impl<'de: 'a, 'a> SurrealDecode<'de> for Cow<'a, str> {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		let start = reader.checkpoint();
		if peeks(reader, TEXT)
			&& let Some(text) = reader.decoder().text()
		{
			return Ok(Cow::Borrowed(text));
		}
		reader.restore(start);
		String::from_cbor(reader).map(Cow::Owned)
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		if let Value::String(text) = value {
			return Ok(Cow::Borrowed(text.as_str()));
		}
		String::from_value(value.clone()).map(Cow::Owned)
	}
}

impl<'de, T: SurrealDecode<'de>> SurrealDecode<'de> for Option<T> {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		if none(reader) {
			return Ok(None);
		}
		T::decode(reader).map(Some)
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		if let Value::None = value {
			return Ok(None);
		}
		T::decode_value(value).map(Some)
	}
}

impl<'de, T: SurrealDecode<'de>> SurrealDecode<'de> for Vec<T> {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		let Some(count) = reader.array() else {
			return refused::<Vec<Value>, _>(reader);
		};
		let mut items = Vec::with_capacity(count.min(1024) as usize);
		for _ in 0..count {
			items.push(T::decode(reader)?);
		}
		reader.leave();
		Ok(items)
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		let Value::Array(items) = value else {
			return Err(ConversionError::from_value(Vec::<Value>::kind_of(), value).into());
		};
		items.iter().map(T::decode_value).collect()
	}
}

/// A record id that borrows its table, and its key where the key is text.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordIdRef<'a> {
	/// The table the record is in.
	pub table: Cow<'a, str>,
	/// The key of the record in its table.
	pub key: RecordIdKeyRef<'a>,
}

/// The key of a [`RecordIdRef`].
#[derive(Clone, Debug, PartialEq)]
pub enum RecordIdKeyRef<'a> {
	/// A numeric key.
	Number(i64),
	/// A text key.
	String(Cow<'a, str>),
	/// Any other key.
	Other(Cow<'a, RecordIdKey>),
}

impl RecordIdRef<'_> {
	/// The record id, owned.
	pub fn to_record_id(&self) -> RecordId {
		RecordId {
			table: Table::new(self.table.as_ref()),
			key: match &self.key {
				RecordIdKeyRef::Number(n) => RecordIdKey::Number(*n),
				RecordIdKeyRef::String(s) => RecordIdKey::String(s.as_ref().to_owned()),
				RecordIdKeyRef::Other(key) => key.as_ref().clone(),
			},
		}
	}

	fn borrowed(id: &RecordId) -> RecordIdRef<'_> {
		RecordIdRef {
			table: Cow::Borrowed(id.table.as_str()),
			key: match &id.key {
				RecordIdKey::Number(n) => RecordIdKeyRef::Number(*n),
				RecordIdKey::String(s) => RecordIdKeyRef::String(Cow::Borrowed(s)),
				key @ (RecordIdKey::Uuid(_)
				| RecordIdKey::Array(_)
				| RecordIdKey::Object(_)
				| RecordIdKey::Range(_)) => RecordIdKeyRef::Other(Cow::Borrowed(key)),
			},
		}
	}

	fn owned(id: RecordId) -> RecordIdRef<'static> {
		RecordIdRef {
			table: Cow::Owned(id.table.into_string()),
			key: match id.key {
				RecordIdKey::Number(n) => RecordIdKeyRef::Number(n),
				RecordIdKey::String(s) => RecordIdKeyRef::String(Cow::Owned(s)),
				key @ (RecordIdKey::Uuid(_)
				| RecordIdKey::Array(_)
				| RecordIdKey::Object(_)
				| RecordIdKey::Range(_)) => RecordIdKeyRef::Other(Cow::Owned(key)),
			},
		}
	}

	/// The record id `cbor` writes at the reader's position, as a table and an integer or text
	/// key, borrowed; `None` for any other item, with the reader anywhere.
	fn read<'de: 'a, 'a>(reader: &mut CborReader<'de>) -> Option<RecordIdRef<'a>> {
		reader.decoder().head_of(TAG).filter(|head| head.arg == TAG_RECORDID)?;
		reader.enter()?;
		let count = reader.array();
		if count != Some(2) {
			return None;
		}
		let table = reader.decoder().text()?;
		let key = reader.decoder().head()?;
		let key = match key.major {
			0 => RecordIdKeyRef::Number(i64::try_from(key.arg).ok()?),
			1 => RecordIdKeyRef::Number(i64::try_from(key.arg).ok().map(|n| -1 - n)?),
			TEXT => RecordIdKeyRef::String(Cow::Borrowed(
				std::str::from_utf8(reader.decoder().take(key.arg)?).ok()?,
			)),
			_ => return None,
		};
		reader.leave();
		reader.leave();
		Some(RecordIdRef {
			table: Cow::Borrowed(table),
			key,
		})
	}
}

impl<'de: 'a, 'a> SurrealDecode<'de> for RecordIdRef<'a> {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		let start = reader.checkpoint();
		if let Some(id) = RecordIdRef::read(reader) {
			return Ok(id);
		}
		reader.restore(start);
		RecordId::from_cbor(reader).map(RecordIdRef::owned)
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		if let Value::RecordId(id) = value {
			return Ok(RecordIdRef::borrowed(id));
		}
		RecordId::from_value(value.clone()).map(RecordIdRef::owned)
	}
}

/// A value that borrows its text, its bytes and the record ids it holds from what it was read
/// from; every other value is held as [`Value`] holds it.
///
/// [`ValueRef::to_value`] is the [`Value`] decoding the same result answers.
#[derive(Clone, Debug, PartialEq)]
pub enum ValueRef<'a> {
	/// `NONE`.
	None,
	/// `NULL`.
	Null,
	/// A boolean.
	Bool(bool),
	/// A number.
	Number(Number),
	/// A string.
	String(Cow<'a, str>),
	/// Bytes.
	Bytes(&'a [u8]),
	/// A record id.
	RecordId(RecordIdRef<'a>),
	/// An array.
	Array(Vec<ValueRef<'a>>),
	/// An object: its entries, in ascending order of their distinct keys.
	Object(Vec<(Cow<'a, str>, ValueRef<'a>)>),
	/// Any other value.
	Other(Cow<'a, Value>),
}

impl<'a> ValueRef<'a> {
	/// The value of the entry `key` of an object; `None` for a missing key or any other value.
	pub fn get(&self, key: &str) -> Option<&ValueRef<'a>> {
		let ValueRef::Object(entries) = self else {
			return None;
		};
		entries.binary_search_by(|(k, _)| k.as_ref().cmp(key)).ok().map(|at| &entries[at].1)
	}

	/// The value, owned.
	pub fn to_value(&self) -> Value {
		match self {
			ValueRef::None => Value::None,
			ValueRef::Null => Value::Null,
			ValueRef::Bool(b) => Value::Bool(*b),
			ValueRef::Number(n) => Value::Number(n.clone()),
			ValueRef::String(s) => Value::String(s.as_ref().to_owned()),
			ValueRef::Bytes(b) => Value::Bytes(Bytes::from(b.to_vec())),
			ValueRef::RecordId(id) => Value::RecordId(id.to_record_id()),
			ValueRef::Array(items) => {
				Value::Array(Array::from(items.iter().map(ValueRef::to_value).collect::<Vec<_>>()))
			}
			ValueRef::Object(entries) => Value::Object(Object::from(
				entries
					.iter()
					.map(|(k, v)| (k.as_ref().to_owned(), v.to_value()))
					.collect::<BTreeMap<_, _>>(),
			)),
			ValueRef::Other(value) => value.as_ref().clone(),
		}
	}

	/// The value of the item at the reader's position where every part of it is a form read
	/// here; `None` otherwise, with the reader anywhere.
	fn read<'de: 'a>(reader: &mut CborReader<'de>) -> Option<ValueRef<'a>> {
		let head = reader.decoder().peek()?;
		match head.major {
			0 => {
				reader.decoder().head();
				Some(ValueRef::Number(Number::Int(i64::try_from(head.arg).ok()?)))
			}
			1 => {
				reader.decoder().head();
				let n = i64::try_from(head.arg).ok()?;
				Some(ValueRef::Number(Number::Int(-1 - n)))
			}
			BYTES => {
				reader.decoder().head();
				Some(ValueRef::Bytes(reader.decoder().take(head.arg)?))
			}
			TEXT => Some(ValueRef::String(Cow::Borrowed(reader.decoder().text()?))),
			ARRAY => {
				let count = reader.array()?;
				let mut items = Vec::with_capacity(count.min(1024) as usize);
				for _ in 0..count {
					items.push(ValueRef::nested(reader)?);
				}
				reader.leave();
				Some(ValueRef::Array(items))
			}
			MAP => {
				let count = reader.map()?;
				let mut entries: Vec<(Cow<'a, str>, ValueRef<'a>)> =
					Vec::with_capacity(count.min(1024) as usize);
				let mut ascending = true;
				for _ in 0..count {
					let key = reader.decoder().text()?;
					let value = ValueRef::nested(reader)?;
					if let Some((last, _)) = entries.last() {
						ascending &= key > last.as_ref();
					}
					entries.push((Cow::Borrowed(key), value));
				}
				reader.leave();
				if !ascending {
					entries.sort_by(|(a, _), (b, _)| a.cmp(b));
					// A duplicate key is refused, as decoding refuses it.
					if entries.windows(2).any(|pair| pair[0].0 == pair[1].0) {
						return None;
					}
				}
				Some(ValueRef::Object(entries))
			}
			TAG => match head.arg {
				TAG_NONE => none(reader).then_some(ValueRef::None),
				TAG_RECORDID => RecordIdRef::read(reader).map(ValueRef::RecordId),
				_ => None,
			},
			SIMPLE => {
				let value = match head.info {
					surrealdb_cbor::FALSE => ValueRef::Bool(false),
					surrealdb_cbor::TRUE => ValueRef::Bool(true),
					// `null` and `undefined` both read as `null`.
					surrealdb_cbor::NULL | surrealdb_cbor::UNDEFINED => ValueRef::Null,
					_ => return None,
				};
				reader.decoder().head();
				Some(value)
			}
			_ => None,
		}
	}

	/// An item inside an array or an object: read in place where it can be, and otherwise
	/// decoded into a [`Value`], so that one unusual item does not decode its whole container.
	/// `None` where the decoding refuses it.
	fn nested<'de: 'a>(reader: &mut CborReader<'de>) -> Option<ValueRef<'a>> {
		let start = reader.checkpoint();
		if let Some(value) = ValueRef::read(reader) {
			return Some(value);
		}
		reader.restore(start);
		reader.value().ok().map(|value| ValueRef::from(Cow::Owned(value)))
	}
}

impl<'a> From<Cow<'a, Value>> for ValueRef<'a> {
	fn from(value: Cow<'a, Value>) -> Self {
		match value {
			Cow::Borrowed(value) => ValueRef::borrowed(value),
			Cow::Owned(value) => match value {
				Value::None => ValueRef::None,
				Value::Null => ValueRef::Null,
				Value::Bool(b) => ValueRef::Bool(b),
				Value::Number(n) => ValueRef::Number(n),
				Value::String(s) => ValueRef::String(Cow::Owned(s)),
				Value::RecordId(id) => ValueRef::RecordId(RecordIdRef::owned(id)),
				Value::Array(items) => ValueRef::Array(
					items.into_iter().map(|item| ValueRef::from(Cow::Owned(item))).collect(),
				),
				Value::Object(object) => ValueRef::Object(
					object
						.into_iter()
						.map(|(k, v)| (Cow::Owned(k), ValueRef::from(Cow::Owned(v))))
						.collect(),
				),
				value @ (Value::Bytes(_)
				| Value::Duration(_)
				| Value::Datetime(_)
				| Value::Uuid(_)
				| Value::Geometry(_)
				| Value::Table(_)
				| Value::File(_)
				| Value::Range(_)
				| Value::Regex(_)
				| Value::Set(_)
				| Value::Date(_)
				| Value::Time(_)
				| Value::Timestamp(_)
				| Value::Interval(_)) => ValueRef::Other(Cow::Owned(value)),
			},
		}
	}
}

impl ValueRef<'_> {
	fn borrowed(value: &Value) -> ValueRef<'_> {
		match value {
			Value::None => ValueRef::None,
			Value::Null => ValueRef::Null,
			Value::Bool(b) => ValueRef::Bool(*b),
			Value::Number(n) => ValueRef::Number(n.clone()),
			Value::String(s) => ValueRef::String(Cow::Borrowed(s)),
			Value::Bytes(b) => ValueRef::Bytes(&b[..]),
			Value::RecordId(id) => ValueRef::RecordId(RecordIdRef::borrowed(id)),
			Value::Array(items) => ValueRef::Array(items.iter().map(ValueRef::borrowed).collect()),
			Value::Object(object) => ValueRef::Object(
				object
					.iter()
					.map(|(k, v)| (Cow::Borrowed(k.as_str()), ValueRef::borrowed(v)))
					.collect(),
			),
			value @ (Value::Duration(_)
			| Value::Datetime(_)
			| Value::Uuid(_)
			| Value::Geometry(_)
			| Value::Table(_)
			| Value::File(_)
			| Value::Range(_)
			| Value::Regex(_)
			| Value::Set(_)
			| Value::Date(_)
			| Value::Time(_)
			| Value::Timestamp(_)
			| Value::Interval(_)) => ValueRef::Other(Cow::Borrowed(value)),
		}
	}
}

impl<'de: 'a, 'a> SurrealDecode<'de> for ValueRef<'a> {
	fn decode(reader: &mut CborReader<'de>) -> Result<Self, Error> {
		let start = reader.checkpoint();
		if let Some(value) = ValueRef::read(reader) {
			return Ok(value);
		}
		reader.restore(start);
		reader.value().map(|value| ValueRef::from(Cow::Owned(value)))
	}

	fn decode_value(value: &'de Value) -> Result<Self, Error> {
		Ok(ValueRef::borrowed(value))
	}
}

#[cfg(test)]
mod tests {
	use std::borrow::Cow;

	use super::*;

	/// A reader over `bytes`, in `cbor.2`, as a response's result is read.
	fn reader(bytes: &[u8]) -> CborReader<'_> {
		CborReader::new(bytes, true, 64, None)
	}

	/// Every value reads, from its bytes and from itself, as the value decoding it answers, and
	/// the reader ends past it.
	#[test]
	fn a_value_ref_is_the_value_decoding_answers() {
		for value in crate::cbor::read::tests::corpus() {
			let Ok(bytes) = crate::cbor::encode_v2(value.clone()) else {
				continue;
			};
			let decoded = crate::cbor::decode_v2(&bytes, 64, None).expect("the bytes decode");
			let mut r = reader(&bytes);
			let read = ValueRef::decode(&mut r).expect("the bytes read");
			assert_eq!(read.to_value(), decoded, "{value:?}");
			assert_eq!(r.position(), bytes.len(), "{value:?}");
			let from_value = ValueRef::decode_value(&decoded).expect("the value reads");
			assert_eq!(from_value.to_value(), decoded, "{value:?}");
		}
	}

	/// Text and bytes are borrowed from the bytes they are read from.
	#[test]
	fn text_and_bytes_borrow_from_the_result() {
		let value = Value::Object(Object::from(BTreeMap::from([
			("name", Value::String("a name long enough to matter".to_owned())),
			("blob", Value::Bytes(Bytes::from(vec![1u8, 2, 3]))),
			("id", Value::RecordId(RecordId::new("person", "tobie"))),
		])));
		let bytes = crate::cbor::encode_v2(value).unwrap();
		let range = bytes.as_ptr_range();
		let within = |s: &[u8]| range.contains(&s.as_ptr());
		let read = ValueRef::decode(&mut reader(&bytes)).unwrap();
		let Some(ValueRef::String(Cow::Borrowed(name))) = read.get("name") else {
			panic!("a borrowed string: {read:?}");
		};
		assert!(within(name.as_bytes()));
		let Some(ValueRef::Bytes(blob)) = read.get("blob") else {
			panic!("bytes: {read:?}");
		};
		assert!(within(blob));
		let Some(ValueRef::RecordId(RecordIdRef {
			table: Cow::Borrowed(table),
			key: RecordIdKeyRef::String(Cow::Borrowed(key)),
		})) = read.get("id")
		else {
			panic!("a borrowed record id: {read:?}");
		};
		assert!(within(table.as_bytes()) && within(key.as_bytes()));
	}

	/// A borrowed type refuses what its owned counterpart refuses, with the same error.
	#[test]
	fn a_borrowed_type_refuses_as_its_owned_counterpart_refuses() {
		for value in [Value::Number(Number::Int(1)), Value::Null, Value::Bool(true)] {
			let bytes = crate::cbor::encode_v2(value.clone()).unwrap();
			let borrowed = <&str>::decode(&mut reader(&bytes)).unwrap_err();
			let owned = String::from_value(value.clone()).unwrap_err();
			assert_eq!(borrowed.to_string(), owned.to_string());
			let borrowed = <&str>::decode_value(&value).unwrap_err();
			assert_eq!(borrowed.to_string(), owned.to_string());
		}
	}

	/// `NONE` reads as no value, and anything else as a value of the inner type.
	#[test]
	fn an_option_reads_none_as_no_value() {
		let none = crate::cbor::encode_v2(Value::None).unwrap();
		assert_eq!(<Option<&str>>::decode(&mut reader(&none)).unwrap(), None);
		assert_eq!(<Option<&str>>::decode_value(&Value::None).unwrap(), None);
		let text = crate::cbor::encode_v2(Value::String("x".to_owned())).unwrap();
		assert_eq!(<Option<&str>>::decode(&mut reader(&text)).unwrap(), Some("x"));
		let list = crate::cbor::encode_v2(Value::Array(Array::from(vec![
			Value::String("a".to_owned()),
			Value::None,
		])))
		.unwrap();
		assert_eq!(<Vec<Option<&str>>>::decode(&mut reader(&list)).unwrap(), vec![Some("a"), None]);
	}
}
