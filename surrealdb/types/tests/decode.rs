//! `#[derive(SurrealDecode)]`: a struct read from a result, borrowing its text from it.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use surrealdb_types::cbor::encode_v2;
use surrealdb_types::{
	CborReader, Number, Object, RecordId, RecordIdKeyRef, RecordIdRef, SurrealDecode, SurrealValue,
	Value,
};

#[derive(Debug, PartialEq, SurrealDecode)]
#[surreal(crate = "surrealdb_types")]
struct Person<'a> {
	id: RecordIdRef<'a>,
	name: &'a str,
	age: i64,
	#[surreal(rename = "nick")]
	nickname: Option<&'a str>,
	tags: Vec<&'a str>,
}

#[derive(Debug, PartialEq, SurrealValue)]
#[surreal(crate = "surrealdb_types")]
struct OwnedPerson {
	id: RecordId,
	name: String,
	age: i64,
	#[surreal(rename = "nick")]
	nickname: Option<String>,
	tags: Vec<String>,
}

fn person(extra: Option<(&str, Value)>) -> Value {
	let mut fields = BTreeMap::from([
		("id".to_owned(), Value::RecordId(RecordId::new("person", "tobie"))),
		("name".to_owned(), Value::String("Tobie Morgan Hitchcock".to_owned())),
		("age".to_owned(), Value::Number(Number::Int(40))),
		(
			"tags".to_owned(),
			Value::Array(vec![Value::String("a".to_owned()), Value::String("b".to_owned())].into()),
		),
	]);
	if let Some((key, value)) = extra {
		fields.insert(key.to_owned(), value);
	}
	Value::Object(Object::from(fields))
}

fn read<'a, T: SurrealDecode<'a>>(bytes: &'a [u8]) -> Result<T, surrealdb_types::Error> {
	let mut reader = CborReader::new(bytes, true, 64, None);
	let read = T::decode(&mut reader)?;
	assert_eq!(reader.position(), bytes.len());
	Ok(read)
}

#[test]
fn a_struct_borrows_its_fields_from_the_result() {
	let value = person(Some(("unknown", Value::Array(vec![Value::Null].into()))));
	let bytes = encode_v2(value.clone()).unwrap();
	let read: Person<'_> = read(&bytes).unwrap();
	let range = bytes.as_ptr_range();
	assert!(range.contains(&read.name.as_ptr()), "the name is borrowed");
	assert!(matches!(read.id.key, RecordIdKeyRef::String(std::borrow::Cow::Borrowed(_))));
	assert_eq!(read.name, "Tobie Morgan Hitchcock");
	assert_eq!((read.age, read.nickname, read.tags.as_slice()), (40, None, &["a", "b"][..]));

	let from_value = Person::decode_value(&value).unwrap();
	assert_eq!(from_value, read);

	let owned = OwnedPerson::from_value(value).unwrap();
	assert_eq!(owned.name, read.name);
	assert_eq!(owned.id, read.id.to_record_id());
}

#[test]
fn a_renamed_field_is_read_from_its_key() {
	let value = person(Some(("nick", Value::String("tobie".to_owned()))));
	let bytes = encode_v2(value.clone()).unwrap();
	let read: Person<'_> = read(&bytes).unwrap();
	assert_eq!(read.nickname, Some("tobie"));
	assert_eq!(Person::decode_value(&value).unwrap().nickname, Some("tobie"));
}

#[test]
fn a_missing_field_is_refused_as_the_owned_struct_refuses_it() {
	let Value::Object(mut fields) = person(None) else {
		unreachable!()
	};
	fields.remove("name");
	let value = Value::Object(fields);
	let bytes = encode_v2(value.clone()).unwrap();
	assert!(read::<Person<'_>>(&bytes).is_err());
	assert!(Person::decode_value(&value).is_err());
	assert!(OwnedPerson::from_value(value).is_err());
}

#[test]
fn anything_but_an_object_is_refused() {
	let value = Value::String("not a person".to_owned());
	let bytes = encode_v2(value.clone()).unwrap();
	let borrowed = read::<Person<'_>>(&bytes).unwrap_err();
	let from_value = Person::decode_value(&value).unwrap_err();
	assert_eq!(borrowed.to_string(), from_value.to_string());
}

#[derive(Debug, SurrealDecode)]
#[surreal(crate = "surrealdb_types")]
struct Named<'a> {
	name: &'a str,
}

/// A CBOR map of `{ name: "x" }` followed by `rest`, the encoded entries of `extra` more keys.
fn named_with(extra: u8, rest: &[u8]) -> Vec<u8> {
	let mut bytes = vec![0xa0 + 1 + extra, 0x64, b'n', b'a', b'm', b'e', 0x61, b'x'];
	bytes.extend_from_slice(rest);
	bytes
}

/// Whatever decoding the item into a [`Value`] answers for `bytes`.
fn as_value(bytes: &[u8]) -> Result<Value, surrealdb_types::Error> {
	CborReader::new(bytes, true, 64, None).value()
}

#[test]
fn an_undeclared_key_held_twice_is_refused_as_decoding_refuses_it() {
	let extra = [0x65, b'e', b'x', b't', b'r', b'a'];
	let bytes = named_with(2, &[&extra[..], &[0x01], &extra[..], &[0x02]].concat());
	assert!(as_value(&bytes).is_err());
	let err = read::<Named<'_>>(&bytes).unwrap_err();
	assert!(err.to_string().contains("`extra` twice"), "{err}");
}

#[test]
fn an_undeclared_value_decoding_refuses_is_refused() {
	// `extra` holds text that is not UTF-8.
	let bytes = named_with(1, &[0x65, b'e', b'x', b't', b'r', b'a', 0x62, 0xff, 0xfe]);
	assert!(as_value(&bytes).is_err());
	assert!(read::<Named<'_>>(&bytes).is_err());
}

#[test]
fn an_undeclared_key_is_read_past() {
	let bytes = named_with(1, &[0x65, b'e', b'x', b't', b'r', b'a', 0x01]);
	assert_eq!(read::<Named<'_>>(&bytes).unwrap().name, "x");
}

#[test]
fn none_is_read_in_every_form_decoding_reads() {
	// `null`, `undefined`, and both in the two-byte form of a simple value, under tag 6.
	for bytes in [&[0xc6, 0xf6][..], &[0xc6, 0xf7], &[0xc6, 0xf8, 22], &[0xc6, 0xf8, 23]] {
		assert_eq!(as_value(bytes).unwrap(), Value::None, "{bytes:02x?}");
		assert_eq!(read::<Option<&str>>(bytes).unwrap(), None, "{bytes:02x?}");
	}
}
