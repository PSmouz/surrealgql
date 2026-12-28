//! Reading a [`SurrealValue`] straight from CBOR bytes.

use surrealdb_cbor::{Decoder, MAP};

use crate::{Error, RecordId, SurrealValue, Value};

/// Parses a record id written as text, such as `person:tobie`.
pub type RecordIdParser = fn(&str) -> anyhow::Result<RecordId>;

/// Reads CBOR items into values of any [`SurrealValue`] type, through
/// [`SurrealValue::from_cbor`].
///
/// Reading an item into `T` answers exactly what decoding the item into a [`Value`], with the
/// same format, nesting limit and record id parser, and converting it with
/// [`SurrealValue::from_value`] answers, value or error. A type that reads an item directly
/// reads only the forms whose conversion it knows; on any other form, and on any error, it
/// returns to the start of the item and decodes and converts it ([`CborReader::read_with`]).
pub struct CborReader<'a> {
	decoder: Decoder<'a>,
	/// The levels of arrays, maps and tags that may still enclose an item.
	budget: usize,
	v2: bool,
	record_id: Option<RecordIdParser>,
}

/// A place a [`CborReader`] can return to.
#[derive(Clone, Copy, Debug)]
pub struct Checkpoint {
	position: usize,
	budget: usize,
}

impl<'a> CborReader<'a> {
	/// A reader at the start of `bytes`, in `cbor.2` when `v2` and `cbor` otherwise, where
	/// `recursion_limit` bounds how many arrays, maps and tags may enclose an item, and
	/// `record_id` parses a record id written as text.
	pub fn new(
		bytes: &'a [u8],
		v2: bool,
		recursion_limit: usize,
		record_id: Option<RecordIdParser>,
	) -> Self {
		Self {
			decoder: Decoder::new(bytes),
			budget: recursion_limit,
			v2,
			record_id,
		}
	}

	/// The decoder at the read position.
	#[inline]
	pub fn decoder(&mut self) -> &mut Decoder<'a> {
		&mut self.decoder
	}

	/// Whether the format is `cbor.2`.
	#[inline]
	pub fn is_v2(&self) -> bool {
		self.v2
	}

	/// How many bytes have been read.
	#[inline]
	pub fn position(&self) -> usize {
		self.decoder.position()
	}

	/// The place the reader is at.
	#[inline]
	pub fn checkpoint(&self) -> Checkpoint {
		Checkpoint {
			position: self.decoder.position(),
			budget: self.budget,
		}
	}

	/// Return to `checkpoint`.
	#[inline]
	pub fn restore(&mut self, checkpoint: Checkpoint) {
		self.decoder.set_position(checkpoint.position);
		self.budget = checkpoint.budget;
	}

	/// Enter an array, map or tag: one level fewer may enclose the items inside it. `None`
	/// where none may.
	#[inline]
	pub fn enter(&mut self) -> Option<()> {
		self.budget = self.budget.checked_sub(1)?;
		Some(())
	}

	/// Leave what [`CborReader::enter`] entered.
	#[inline]
	pub fn leave(&mut self) {
		self.budget += 1;
	}

	/// The count of entries of the map at the read position, entering it.
	#[inline]
	pub fn map(&mut self) -> Option<u64> {
		let head = self.decoder.peek().filter(|h| h.major == MAP)?;
		self.enter()?;
		self.decoder.head();
		Some(head.arg)
	}

	/// The count of items of the array at the read position, entering it.
	#[inline]
	pub fn array(&mut self) -> Option<u64> {
		let count = self.decoder.peek().filter(|h| h.major == surrealdb_cbor::ARRAY)?.arg;
		self.enter()?;
		self.decoder.head();
		Some(count)
	}

	/// The item at the read position, decoded into a [`Value`].
	pub fn value(&mut self) -> Result<Value, Error> {
		let (value, read) =
			crate::cbor::read_item(self.decoder.rest(), self.budget, self.v2, self.record_id)
				.map_err(|e| Error::internal(e.to_string()))?;
		self.decoder.set_position(self.decoder.position() + read);
		Ok(value)
	}

	/// The item at the read position as a `T`: read by `direct` where it answers, and
	/// otherwise, from the start of the item, decoded into a [`Value`] and converted with
	/// [`SurrealValue::from_value`].
	///
	/// `direct` must answer only what decoding and converting the item would answer, and
	/// `None` for any item it does not read so.
	#[inline]
	pub fn read_with<T: SurrealValue>(
		&mut self,
		direct: impl FnOnce(&mut Self) -> Option<T>,
	) -> Result<T, Error> {
		let checkpoint = self.checkpoint();
		if let Some(value) = direct(self) {
			return Ok(value);
		}
		self.restore(checkpoint);
		T::from_value(self.value()?)
	}

	/// The item at the read position as a `T`, for a `direct` read: `None` where `T` cannot
	/// read it, leaving the caller to read its enclosing item another way.
	#[inline]
	pub fn item<T: SurrealValue>(&mut self) -> Option<T> {
		T::from_cbor(self).ok()
	}

	/// Move past the item at the read position, checking only that it is well formed and nests
	/// within the limit; nothing in it is decoded. `None` where it is not.
	#[inline]
	pub fn skip(&mut self) -> Option<()> {
		self.decoder.skip(self.budget)
	}

	/// Move past the item at the read position, for a `direct` read, decoding it as the
	/// conversion of its enclosing item would, so that an item the decode refuses is refused
	/// here too.
	#[inline]
	pub fn skip_value(&mut self) -> Option<()> {
		self.value().ok().map(drop)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{Array, Datetime, Number, Object, Uuid};

	/// Reading an item leaves the nesting budget as it found it, so that reading many items in
	/// a row does not exhaust it.
	fn balanced<T: SurrealValue>(value: Value) {
		let bytes = crate::cbor::encode_v2(value).expect("a value encodes in cbor.2");
		let mut reader = CborReader::new(&bytes, true, 8, None);
		T::from_cbor(&mut reader).expect("the value reads back");
		assert_eq!(reader.budget, 8, "{}", std::any::type_name::<T>());
		assert_eq!(reader.position(), bytes.len());
	}

	#[test]
	fn a_read_leaves_the_budget_as_it_found_it() {
		let datetime = Value::Datetime(Datetime::from_timestamp(1, 2).unwrap());
		let uuid = Value::Uuid(Uuid::from(uuid::Uuid::from_u128(3)));
		balanced::<Datetime>(datetime.clone());
		balanced::<Uuid>(uuid.clone());
		balanced::<Option<String>>(Value::None);
		balanced::<Option<String>>(Value::String("x".to_owned()));
		balanced::<Vec<Datetime>>(Value::Array(Array::from(vec![datetime.clone(), datetime])));
		balanced::<Vec<Option<Uuid>>>(Value::Array(Array::from(vec![uuid, Value::None])));
		balanced::<i64>(Value::Number(Number::Int(4)));
		balanced::<Value>(Value::Object(Object::new()));
	}
}
