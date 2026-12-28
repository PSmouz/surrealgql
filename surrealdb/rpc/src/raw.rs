//! A query response whose statement results are read when they are taken, not when it arrives.

use std::time::Duration;

pub use bytes::Bytes;
use surrealdb_cbor::{ARRAY, Decoder, MAP};
use surrealdb_types::{CborReader, Error as TypesError, SerializationError, Value};

use crate::response::{DbResult, db_response_from_bytes};
use crate::{QueryResult, QueryType};

/// How many arrays and maps enclose a statement's result in a response: the envelope, its
/// `result` array, and the statement's map.
const RESULT_DEPTH: usize = 3;

/// The statements of a query response, each holding its result as the CBOR it arrived in.
///
/// A response is held this way only where every statement succeeded and is neither a `LIVE`
/// nor a `KILL`, and the response is written as a server writes one ([`RawQueryResults::new`]).
/// [`RawQueryResults::decode`] answers what decoding the response whole answers.
#[derive(Clone, Debug)]
pub struct RawQueryResults {
	frame: Bytes,
	statements: Vec<RawStatement>,
}

/// One statement of a [`RawQueryResults`]: how long it took, and its result undecoded.
#[derive(Clone, Debug)]
pub struct RawStatement {
	pub time: Duration,
	result: Bytes,
}

impl RawStatement {
	/// A reader of the statement's result, in the format, nesting limit and record id parser
	/// that decoding the whole response reads it with.
	pub fn reader(&self) -> CborReader<'_> {
		CborReader::new(&self.result, true, crate::wire::RECURSION_LIMIT - RESULT_DEPTH, None)
	}

	/// The statement's result, as decoding the whole response reads it.
	pub fn value(&self) -> Result<Value, TypesError> {
		self.reader().value()
	}
}

impl RawQueryResults {
	/// The statements of the query response `frame`, holding each result as written; `None`
	/// where the response is anything else, or is not written as a server writes one, which is
	/// then decoded whole.
	///
	/// The response must be a map of distinct text keys in ascending order holding a `result`
	/// array and no `error`, every entry in definite-length form. Each statement must be such a
	/// map of exactly `result`, `status` (`OK`), `time` (text a duration parses from) and,
	/// optionally, `type` (`NONE`, a statement that is neither `LIVE` nor `KILL`). Each result
	/// must nest within the limit decoding the response allows it.
	pub fn new(frame: &Bytes) -> Option<Self> {
		let mut d = Decoder::new(frame);
		let entries = d.head_of(MAP)?.arg;
		let mut last: Option<&str> = None;
		let mut statements = None;
		for _ in 0..entries {
			let key = d.text()?;
			if last.is_some_and(|last| key <= last) {
				return None;
			}
			last = Some(key);
			match key {
				"result" => statements = Some(Self::statements(frame, &mut d)?),
				"id" | "session" => d.skip(crate::wire::RECURSION_LIMIT - 1)?,
				_ => return None,
			}
		}
		Some(Self {
			frame: frame.clone(),
			statements: statements?,
		})
	}

	fn statements(frame: &Bytes, d: &mut Decoder<'_>) -> Option<Vec<RawStatement>> {
		let count = d.head_of(ARRAY)?.arg;
		let mut statements = Vec::with_capacity(count.min(1024) as usize);
		for _ in 0..count {
			let fields = d.head_of(MAP)?.arg;
			if fields > 4 {
				return None;
			}
			let (mut result, mut status, mut time, mut last) = (None, false, None, None);
			for _ in 0..fields {
				let key = d.text()?;
				if last.is_some_and(|last: &str| key <= last) {
					return None;
				}
				last = Some(key);
				match key {
					"result" => {
						let start = d.position();
						d.skip(crate::wire::RECURSION_LIMIT - RESULT_DEPTH)?;
						result = Some(frame.slice(start..d.position()));
					}
					"status" => {
						status = d.text()? == "OK";
						if !status {
							return None;
						}
					}
					"time" => {
						time = Some(humantime::parse_duration(d.text()?).ok()?);
					}
					// `NONE`: a statement that is neither `LIVE` nor `KILL`.
					"type" => {
						(d.take(2)? == [0xc6, 0xf6]).then_some(())?;
					}
					_ => return None,
				}
			}
			if !status {
				return None;
			}
			statements.push(RawStatement {
				time: time?,
				result: result?,
			});
		}
		Some(statements)
	}

	/// How many statements the response holds.
	pub fn len(&self) -> usize {
		self.statements.len()
	}

	/// Whether the response holds no statement.
	pub fn is_empty(&self) -> bool {
		self.statements.is_empty()
	}

	/// The statements, in order.
	pub fn into_statements(self) -> Vec<RawStatement> {
		self.statements
	}

	/// The statements' results, decoded: what decoding the whole response answers.
	pub fn decode(&self) -> Result<Vec<QueryResult>, TypesError> {
		match db_response_from_bytes(&self.frame) {
			Ok(response) => match response.result? {
				DbResult::Query(results) => Ok(results),
				DbResult::Other(_) | DbResult::Encoded(_) | DbResult::Live(_) => {
					Err(TypesError::internal("a query response holds statements".to_owned()))
				}
			},
			Err(error) => Err(TypesError::serialization(
				error.to_string(),
				SerializationError::Deserialization,
			)),
		}
	}
}

impl RawStatement {
	/// The statement as a decoded result, with its result decoded as the whole response decodes
	/// it.
	pub fn into_query_result(self) -> Result<QueryResult, TypesError> {
		Ok(QueryResult {
			time: self.time,
			result: Ok(self.value()?),
			query_type: QueryType::Other,
		})
	}
}
