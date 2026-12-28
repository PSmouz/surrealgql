use surrealdb_cbor::ARRAY;

use crate::conn::Single;
use crate::method::query::Lead;
use crate::types::{SurrealDecode, Value};
use crate::{Error, Result};

/// The result of a query of one statement, held as it arrived, to be read into types that
/// borrow from it.
///
/// Returned by awaiting [`Surreal::select_raw`](crate::Surreal::select_raw). A
/// remote engine holds the result in the encoding it arrived in, and [`RawResult::opt`],
/// [`RawResult::vec`] and [`RawResult::get`] read it from there, so that a type whose fields
/// are `&str`, `&[u8]` or [`ValueRef`](crate::types::ValueRef) copies none of its text or bytes;
/// an engine that answers with values is read from those values the same way. Each reads the
/// result as the matching typed `select` reads it into an owned type.
///
/// ```no_run
/// # use surrealdb::types::{RecordIdRef, SurrealDecode};
/// # use surrealdb::method::RawResult;
/// #[derive(SurrealDecode)]
/// struct Person<'a> {
///     id: RecordIdRef<'a>,
///     name: &'a str,
/// }
///
/// # async fn run() -> surrealdb::Result<()> {
/// # let db = surrealdb::Surreal::<surrealdb::engine::any::Any>::init();
/// let raw: RawResult = db.select_raw(("person", "tobie")).await?;
/// if let Some(person) = raw.opt::<Person<'_>>()? {
///     println!("{}", person.name);
/// }
/// # Ok(())
/// # }
/// ```
pub struct RawResult(pub(crate) Single);

impl std::fmt::Debug for RawResult {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match &self.0 {
			Single::Value(value) => f.debug_tuple("RawResult").field(value).finish(),
			Single::Raw(_) => f.write_str("RawResult(..)"),
		}
	}
}

impl RawResult {
	/// The result read as an optional record, as a `select` into an `Option<R>` reads it:
	/// `NONE`, `null` and an empty array are no record, and a one-item array is its item.
	pub fn opt<'a, R: SurrealDecode<'a>>(&'a self) -> Result<Option<R>> {
		match &self.0 {
			Single::Raw(raw) => match Lead::of(raw) {
				Lead::Array(0) => Ok(None),
				Lead::Array(1) => {
					let mut reader = raw.reader();
					reader.array();
					R::decode(&mut reader).map(Some).map_err(deserialization_error)
				}
				Lead::Array(_) | Lead::Plain => {
					R::decode(&mut raw.reader()).map(Some).map_err(deserialization_error)
				}
				Lead::Decode => nothing(&raw.value()?).map(|()| None),
			},
			Single::Value(value) => {
				if matches!(value, Value::None | Value::Null) {
					return Ok(None);
				}
				// An empty array is no record, and a one-item array is its item.
				let value = if let Value::Array(items) = value
					&& items.len() <= 1
				{
					let Some(item) = items.first() else {
						return Ok(None);
					};
					item
				} else {
					value
				};
				R::decode_value(value).map(Some).map_err(deserialization_error)
			}
		}
	}

	/// The result read as a list of records, as a `select` into a `Vec<R>` reads it: `NONE`
	/// and `null` are no records, an array is its items, and anything else is one record.
	pub fn vec<'a, R: SurrealDecode<'a>>(&'a self) -> Result<Vec<R>> {
		match &self.0 {
			Single::Raw(raw) => match Lead::of(raw) {
				Lead::Array(_) => {
					<Vec<R>>::decode(&mut raw.reader()).map_err(deserialization_error)
				}
				Lead::Plain => {
					R::decode(&mut raw.reader()).map(|r| vec![r]).map_err(deserialization_error)
				}
				Lead::Decode => nothing(&raw.value()?).map(|()| Vec::new()),
			},
			Single::Value(value) => {
				if matches!(value, Value::None | Value::Null) {
					Ok(Vec::new())
				} else if let Value::Array(_) = value {
					<Vec<R>>::decode_value(value).map_err(deserialization_error)
				} else {
					R::decode_value(value).map(|r| vec![r]).map_err(deserialization_error)
				}
			}
		}
	}

	/// The whole result read as a `T`.
	pub fn get<'a, T: SurrealDecode<'a>>(&'a self) -> Result<T> {
		match &self.0 {
			Single::Raw(raw) => T::decode(&mut raw.reader()).map_err(deserialization_error),
			Single::Value(value) => T::decode_value(value).map_err(deserialization_error),
		}
	}

	/// Whether the result is an array, and how many items it holds.
	pub fn array_len(&self) -> Option<usize> {
		match &self.0 {
			Single::Raw(raw) => {
				let head = raw.reader().decoder().peek()?;
				(head.major == ARRAY).then(|| usize::try_from(head.arg).ok()).flatten()
			}
			Single::Value(Value::Array(items)) => Some(items.len()),
			Single::Value(_) => None,
		}
	}
}

/// `Ok` where `value`, a result that begins with `NONE`, `null` or `undefined`, is one of them.
fn nothing(value: &Value) -> Result<()> {
	if matches!(value, Value::None | Value::Null) {
		return Ok(());
	}
	Err(deserialization_error(format!("expected no value, found {value:?}")))
}

fn deserialization_error(error: impl std::fmt::Display) -> Error {
	Error::serialization(error.to_string(), crate::types::SerializationError::Deserialization)
}

#[cfg(test)]
mod tests {
	use surrealdb_rpc::{DbResponse, DbResult, QueryResultBuilder, RawQueryResults};

	use super::*;
	use crate::conn::{opt_of_single, vec_of_single};
	use crate::types::{Array, Number, Object, RecordId, SurrealValue, ValueRef};

	#[derive(Debug, PartialEq, crate::types::SurrealDecode)]
	#[surreal(crate = "crate::types")]
	struct Borrowed<'a> {
		name: &'a str,
		n: i64,
	}

	#[derive(Debug, PartialEq, SurrealValue)]
	#[surreal(crate = "crate::types")]
	struct Owned {
		name: String,
		n: i64,
	}

	fn row(n: i64) -> Value {
		Value::Object(Object::from_iter([
			("id".to_owned(), Value::RecordId(RecordId::new("t", n))),
			("n".to_owned(), Value::Number(Number::Int(n))),
			("name".to_owned(), Value::String(format!("row number {n}"))),
		]))
	}

	/// `result` as a query response's one statement, held as it arrived.
	fn raw(result: &Value) -> Single {
		let result = QueryResultBuilder::started_now().finish_with_result(Ok(result.clone()));
		let response = DbResponse::success(
			Some(Value::Number(Number::Int(1))),
			None,
			DbResult::Query(vec![result]),
		);
		let bytes = surrealdb_rpc::wire::encode(&response.into_value()).unwrap();
		let raw = RawQueryResults::new(&bytes.into()).expect("a response held as it arrived");
		Single::Raw(raw.into_statements().pop().unwrap())
	}

	fn shapes() -> Vec<Value> {
		vec![
			Value::None,
			Value::Null,
			Value::Array(Array::new()),
			Value::Array(vec![row(1)].into()),
			Value::Array(vec![row(1), row(2)].into()),
			row(3),
		]
	}

	fn as_owned(read: Result<Option<Borrowed<'_>>>) -> Option<Option<Owned>> {
		read.ok().map(|read| {
			read.map(|b| Owned {
				name: b.name.to_owned(),
				n: b.n,
			})
		})
	}

	/// A result read into a borrowing type, from the bytes it arrived in or from the value it
	/// was decoded into, answers as a `select` into the owned type answers.
	#[test]
	fn a_raw_result_reads_as_a_typed_select_reads() {
		for shape in shapes() {
			let owned_opt = opt_of_single::<Owned>(Single::Value(shape.clone())).ok();
			let owned_vec = vec_of_single::<Owned>(Single::Value(shape.clone())).ok();
			for result in [RawResult(raw(&shape)), RawResult(Single::Value(shape.clone()))] {
				assert_eq!(
					as_owned(result.opt::<Borrowed<'_>>()),
					owned_opt,
					"{shape:?} {result:?}"
				);
				let vec = result.vec::<Borrowed<'_>>().ok().map(|rows| {
					rows.into_iter()
						.map(|b| Owned {
							name: b.name.to_owned(),
							n: b.n,
						})
						.collect::<Vec<_>>()
				});
				assert_eq!(vec, owned_vec, "{shape:?} {result:?}");
				assert_eq!(result.get::<ValueRef<'_>>().unwrap().to_value(), shape);
			}
		}
	}

	/// Text read from a result held as it arrived is borrowed from it.
	#[test]
	fn a_raw_result_lends_its_text() {
		let result = RawResult(raw(&Value::Array(vec![row(7)].into())));
		let Single::Raw(statement) = &result.0 else {
			unreachable!()
		};
		let bytes = statement.reader().decoder().rest().as_ptr_range();
		let read = result.opt::<Borrowed<'_>>().unwrap().unwrap();
		assert!(bytes.contains(&read.name.as_ptr()));
		assert_eq!(
			read,
			Borrowed {
				name: "row number 7",
				n: 7
			}
		);
	}
}
