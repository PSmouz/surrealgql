//! `T::from_cbor` answers what decoding the item into a `Value` and converting it with
//! `T::from_value` answers, value or error, for every input.
#![cfg(feature = "cbor")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fmt::Debug;

use surrealdb_types::{
	Array, CborReader, Datetime, Error, Number, Object, RecordId, SurrealValue, Uuid, Value, cbor,
};

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct Geo {
	code: String,
	text: String,
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct Record {
	name: String,
	age: i64,
	score: f64,
	active: bool,
	created_at: Datetime,
	request_id: Uuid,
	tags: Vec<String>,
	nickname: Option<String>,
	geography: Geo,
	extra: Value,
}

#[derive(SurrealValue, Debug, PartialEq, Default)]
#[surreal(crate = "surrealdb_types", default)]
struct Defaults {
	name: String,
	age: i64,
}

fn fallback_name() -> String {
	"fallback".to_owned()
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types", rename_all = "camelCase")]
struct Renamed {
	first_name: String,
	#[surreal(rename = "years")]
	age: i64,
	#[surreal(default)]
	count: i64,
	#[surreal(default = "fallback_name")]
	label: String,
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct Generic<T: SurrealValue> {
	inner: T,
	list: Vec<T>,
}

/// What a read answers, comparable: the value's debug form (so a NaN equals itself), or the
/// error's message.
fn outcome<T: Debug>(result: Result<T, Error>) -> Result<String, String> {
	result.map(|v| format!("{v:?}")).map_err(|e| e.to_string())
}

/// Reading `bytes` into `T` directly answers what decoding and converting them answers, in
/// both formats and at each nesting limit.
fn agree<T: SurrealValue + Debug>(bytes: &[u8]) {
	for v2 in [false, true] {
		for limit in [1, 2, 3, 4, 6, 64] {
			let direct = T::from_cbor(&mut CborReader::new(bytes, v2, limit, None));
			let decoded = match v2 {
				true => cbor::decode_v2(bytes, limit, None),
				false => cbor::decode(bytes, limit, None),
			};
			let through =
				decoded.map_err(|e| Error::internal(e.to_string())).and_then(T::from_value);
			assert_eq!(
				outcome(direct),
				outcome(through),
				"{} v2 {v2} limit {limit} bytes {bytes:02x?}",
				std::any::type_name::<T>()
			);
		}
	}
}

/// Every target type agrees on `bytes`.
fn agree_all(bytes: &[u8]) {
	agree::<Value>(bytes);
	agree::<String>(bytes);
	agree::<i64>(bytes);
	agree::<f64>(bytes);
	agree::<bool>(bytes);
	agree::<Datetime>(bytes);
	agree::<Uuid>(bytes);
	agree::<Vec<String>>(bytes);
	agree::<Vec<i64>>(bytes);
	agree::<Option<String>>(bytes);
	agree::<Option<i64>>(bytes);
	agree::<Box<String>>(bytes);
	agree::<Geo>(bytes);
	agree::<Record>(bytes);
	agree::<Vec<Record>>(bytes);
	agree::<Option<Record>>(bytes);
	agree::<Defaults>(bytes);
	agree::<Renamed>(bytes);
	agree::<Generic<i64>>(bytes);
	agree::<Generic<Option<String>>>(bytes);
}

fn obj(entries: Vec<(&str, Value)>) -> Value {
	Value::Object(Object::from(
		entries.into_iter().map(|(k, v)| (k.to_owned(), v)).collect::<BTreeMap<_, _>>(),
	))
}

fn s(text: &str) -> Value {
	Value::String(text.to_owned())
}

fn int(n: i64) -> Value {
	Value::Number(Number::Int(n))
}

fn record(i: i64) -> Value {
	obj(vec![
		("name", s(&format!("name {i}"))),
		("age", int(i % 100)),
		("score", Value::Number(Number::Float(i as f64 * 0.37))),
		("active", Value::Bool(i % 2 == 0)),
		("created_at", Value::Datetime(Datetime::from_timestamp(1_700_000_000 + i, 7).unwrap())),
		("request_id", Value::Uuid(Uuid::from(uuid::Uuid::from_u128(i as u128 * 7919)))),
		("tags", Value::Array(Array::from(vec![s("alpha"), s("theta")]))),
		(
			"nickname",
			if i % 3 == 0 {
				Value::None
			} else {
				s("nick")
			},
		),
		("geography", obj(vec![("code", s("GB")), ("text", s("Europe"))])),
		("extra", obj(vec![("deep", Value::Array(Array::from(vec![int(i), Value::Null])))])),
	])
}

fn corpus() -> Vec<Value> {
	let mut values = vec![
		Value::None,
		Value::Null,
		Value::Bool(true),
		s(""),
		s("text"),
		int(0),
		int(-1),
		int(i64::MAX),
		int(i64::MIN),
		Value::Number(Number::Float(1.5)),
		Value::Number(Number::Float(f64::NAN)),
		Value::Number(Number::I32(7)),
		Value::Number(Number::U64(u64::MAX)),
		Value::Number(Number::F32(0.25)),
		Value::Datetime(Datetime::from_timestamp(0, 0).unwrap()),
		Value::Uuid(Uuid::from(uuid::Uuid::from_u128(1))),
		Value::RecordId(RecordId::new("person", "tobie")),
		Value::Array(Array::from(vec![s("a"), s("b")])),
		Value::Array(Array::from(vec![int(1), int(2)])),
		Value::Array(Array::from(vec![s("a"), int(2)])),
		Value::Array(Array::new()),
		obj(vec![("code", s("GB")), ("text", s("Europe"))]),
		obj(vec![("code", s("GB"))]),
		obj(vec![("code", int(1)), ("text", s("Europe"))]),
		obj(vec![("code", s("GB")), ("text", s("Europe")), ("unknown", s("x"))]),
		obj(vec![("name", s("n")), ("age", int(3))]),
		obj(vec![("name", s("n"))]),
		obj(vec![("firstName", s("f")), ("years", int(9))]),
		obj(vec![("firstName", s("f")), ("years", int(9)), ("count", int(2)), ("label", s("l"))]),
		obj(vec![("first_name", s("f")), ("age", int(9))]),
		obj(vec![("inner", int(1)), ("list", Value::Array(Array::from(vec![int(2), int(3)])))]),
		obj(vec![
			("inner", Value::None),
			("list", Value::Array(Array::from(vec![Value::None, s("x")]))),
		]),
	];
	for i in 0..6 {
		values.push(record(i));
	}
	values.push(Value::Array(Array::from((0..5).map(record).collect::<Vec<_>>())));
	let mut wrong = record(1);
	if let Value::Object(o) = &mut wrong {
		o.insert("age", s("not a number"));
		o.insert("name", int(4));
	}
	values.push(wrong.clone());
	values.push(Value::Array(Array::from(vec![record(1), wrong])));
	let mut short = record(2);
	if let Value::Object(o) = &mut short {
		o.remove("nickname");
		o.remove("geography");
	}
	values.push(short);
	values
}

fn encodings(value: &Value) -> Vec<Vec<u8>> {
	vec![cbor::encode_v2(value.clone()).unwrap(), cbor::encode(value.clone()).unwrap_or_default()]
}

#[test]
fn every_value_reads_as_it_decodes_and_converts() {
	for value in corpus() {
		for bytes in encodings(&value) {
			if !bytes.is_empty() {
				agree_all(&bytes);
			}
		}
	}
}

/// Keys out of order, repeated, or with an entry the decode refuses, and items in forms the
/// encoder never writes.
#[test]
fn unusual_maps_read_as_they_decode_and_convert() {
	let text = |t: &str| {
		let mut out = vec![0x60 | t.len() as u8];
		out.extend_from_slice(t.as_bytes());
		out
	};
	let map = |entries: &[(&str, Vec<u8>)]| {
		let mut out = vec![0xa0 | entries.len() as u8];
		for (k, v) in entries {
			out.extend(text(k));
			out.extend_from_slice(v);
		}
		out
	};
	let cases = vec![
		// Out of order.
		map(&[("text", text("Europe")), ("code", text("GB"))]),
		// Repeated.
		map(&[("code", text("GB")), ("code", text("FR")), ("text", text("Europe"))]),
		// Repeated unknown key.
		map(&[("code", text("GB")), ("text", text("E")), ("x", vec![0x01]), ("x", vec![0x02])]),
		// An unknown entry under a tag the decode refuses.
		map(&[("code", text("GB")), ("text", text("E")), ("z", vec![0xd8, 0xfa, 0x01])]),
		// An unknown entry of an indefinite-length array.
		map(&[("code", text("GB")), ("text", text("E")), ("z", vec![0x9f, 0x01, 0xff])]),
		// A field in a non-minimal integer form.
		map(&[("inner", vec![0x18, 0x01]), ("list", vec![0x80])]),
		// An indefinite-length text.
		map(&[("code", vec![0x7f, 0x61, b'G', 0xff]), ("text", text("E"))]),
		// `undefined` and `null` for an optional field.
		map(&[("inner", vec![0xf7]), ("list", vec![0x81, 0xf6])]),
		// A datetime with a tag wrapped around it twice.
		vec![0xcc, 0xcc, 0x82, 0x00, 0x00],
		// A datetime whose nanoseconds overflow.
		vec![0xcc, 0x82, 0x00, 0x1a, 0xff, 0xff, 0xff, 0xff],
		// A uuid of 15 bytes.
		[vec![0xd8, 0x25, 0x4f], vec![0; 15]].concat(),
		// Invalid UTF-8.
		vec![0x62, 0xff, 0xfe],
		// Trailing bytes after the item.
		vec![0x01, 0x02],
		// Empty input.
		vec![],
	];
	for bytes in cases {
		agree_all(&bytes);
	}
}

/// `T::from_cbor` reads `bytes` whole: it answers a value, and leaves the reader past the item.
fn reads_whole<T: SurrealValue + Debug>(bytes: &[u8]) {
	for v2 in [false, true] {
		let mut reader = CborReader::new(bytes, v2, 64, None);
		T::from_cbor(&mut reader).unwrap();
		assert_eq!(
			reader.position(),
			bytes.len(),
			"{} v2 {v2} bytes {bytes:02x?}",
			std::any::type_name::<T>()
		);
	}
}

/// A collection in indefinite-length form, of any number of entries (31 among them, the
/// number additional information 31 would read as), alone and followed by another item: reading
/// it takes its break, and the item after it reads as decoding reads it.
#[test]
fn an_indefinite_length_collection_is_read_through_its_break() {
	let text = |t: &str| {
		let mut out = vec![0x60 | t.len() as u8];
		out.extend_from_slice(t.as_bytes());
		out
	};
	for n in [0u8, 1, 2, 23, 30, 31, 32] {
		// `[[_ 0, 1, ...], 7]`
		let mut array = vec![0x82, 0x9f];
		array.extend(0..n.min(23));
		array.extend((23..n).flat_map(|i| [0x18, i]));
		array.extend([0xff, 0x07]);
		reads_whole::<Vec<i64>>(&array[1..array.len() - 1]);
		agree::<Vec<Vec<i64>>>(&array);
		agree::<Vec<Value>>(&array);
		// `[{_ "code": "GB", "text": "E", "x00": 0, ...}, {"code": "FR", "text": "E"}]`
		let mut map = vec![0x82, 0xbf];
		map.extend(text("code"));
		map.extend(text("GB"));
		map.extend(text("text"));
		map.extend(text("E"));
		for i in 2..n {
			map.extend(text(&format!("x{i:02}")));
			map.push(0x00);
		}
		map.push(0xff);
		reads_whole::<Geo>(&map[1..]);
		map.push(0xa2);
		map.extend(text("code"));
		map.extend(text("FR"));
		map.extend(text("text"));
		map.extend(text("E"));
		agree::<Vec<Geo>>(&map);
		agree::<Vec<Value>>(&map);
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
}

#[test]
fn mutated_records_read_as_they_decode_and_convert() {
	let value = Value::Array(Array::from((0..3).map(record).collect::<Vec<_>>()));
	let bytes = cbor::encode_v2(value).unwrap();
	let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
	for _ in 0..3000 {
		let mut mutated = bytes.clone();
		for _ in 0..=(rng.next() % 3) {
			let at = (rng.next() as usize) % mutated.len();
			mutated[at] = rng.next() as u8;
		}
		if rng.next().is_multiple_of(4) {
			mutated.truncate((rng.next() as usize) % mutated.len());
		}
		agree::<Vec<Record>>(&mutated);
		agree::<Value>(&mutated);
		agree::<Vec<Geo>>(&mutated);
	}
}
