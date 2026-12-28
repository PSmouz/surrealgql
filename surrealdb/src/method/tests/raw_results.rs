//! A query response held as it arrived ([`RawQueryResults`]) answers every take exactly as the
//! same response decoded on arrival answers it.

use std::collections::{BTreeMap, HashSet, LinkedList};
use std::fmt::Debug;
use std::time::Duration;

use surrealdb_rpc::raw::Bytes;
use surrealdb_rpc::{
	DbResponse, DbResult, DbResultStats, QueryResult, QueryType, RawQueryResults, wire,
};
use surrealdb_types::{Error as TypesError, SurrealValue};

use crate::conn::{Single, opt_of_single, single_result, vec_of_single};
use crate::method::query::{IndexedResults, Payload};
use crate::opt::QueryResult as Take;
use crate::types::{Array, Number, Object, Value};

#[derive(SurrealValue, Debug, PartialEq, Eq, Hash)]
#[surreal(crate = "crate::types")]
struct Record {
	name: String,
	age: i64,
	tags: Vec<String>,
	nick: Option<String>,
}

fn s(text: &str) -> Value {
	Value::String(text.to_owned())
}

fn int(n: i64) -> Value {
	Value::Number(Number::Int(n))
}

fn obj(entries: Vec<(&str, Value)>) -> Value {
	Value::Object(Object::from(
		entries.into_iter().map(|(k, v)| (k.to_owned(), v)).collect::<BTreeMap<_, _>>(),
	))
}

fn arr(items: Vec<Value>) -> Value {
	Value::Array(Array::from(items))
}

fn record(i: i64) -> Value {
	obj(vec![
		("name", s(&format!("n{i}"))),
		("age", int(i)),
		("tags", arr(vec![s("a"), s("b")])),
		(
			"nick",
			if i % 2 == 0 {
				Value::None
			} else {
				s("k")
			},
		),
	])
}

/// A response to a query whose statements answered `results`, as a server writes it.
fn frame(results: Vec<Result<Value, TypesError>>) -> Bytes {
	let results = results
		.into_iter()
		.enumerate()
		.map(|(i, result)| QueryResult {
			time: Duration::from_micros(1234 + i as u64),
			result,
			query_type: QueryType::Other,
		})
		.collect();
	let response =
		DbResponse::success(Some(int(7)), Some(uuid::Uuid::from_u128(9)), DbResult::Query(results));
	Bytes::from(wire::encode(&response.into_value()).unwrap())
}

/// The response decoded on arrival, held as a query holds it.
fn decoded(bytes: &Bytes) -> IndexedResults {
	let DbResult::Query(results) =
		surrealdb_rpc::db_response_from_bytes(bytes).unwrap().result.unwrap()
	else {
		panic!("a query response");
	};
	let mut indexed = IndexedResults::new();
	for (index, result) in results.into_iter().enumerate() {
		let stats = DbResultStats::default()
			.with_execution_time(result.time)
			.with_query_type(result.query_type);
		indexed.results.insert(index, (stats, result.result.map(Payload::from)));
	}
	indexed
}

/// The response held as it arrived.
fn raw(bytes: &Bytes) -> IndexedResults {
	IndexedResults::from_raw(RawQueryResults::new(bytes).expect("held as it arrived"))
}

fn outcome<T: Debug>(result: crate::Result<T>) -> Result<String, String> {
	result.map(|v| format!("{v:?}")).map_err(|e| e.to_string())
}

/// Taking `index` as `T`, then checking what is left, answers the same either way.
fn agree<T, I>(bytes: &Bytes, index: I)
where
	T: SurrealValue + Debug,
	I: Take<T> + Copy + Debug,
{
	let mut old = decoded(bytes);
	let mut new = raw(bytes);
	let took = (outcome(old.take::<T>(index)), outcome(new.take::<T>(index)));
	assert_eq!(took.0, took.1, "take {index:?} as {}", std::any::type_name::<T>());
	assert_eq!(
		(old.num_statements(), outcome(old.check().map(|r| r.num_statements()))),
		(new.num_statements(), outcome(new.check().map(|r| r.num_statements()))),
		"left after take {index:?} as {}",
		std::any::type_name::<T>()
	);
}

/// Taking `index` as a set answers the same either way, compared in order.
fn agree_set(bytes: &Bytes, index: usize) {
	let sorted = |set: crate::Result<HashSet<String>>| {
		outcome(set.map(|set| set.into_iter().collect::<std::collections::BTreeSet<_>>()))
	};
	assert_eq!(
		sorted(decoded(bytes).take(index)),
		sorted(raw(bytes).take(index)),
		"take {index} as a set"
	);
}

fn agree_all(bytes: &Bytes, statements: usize) {
	for index in 0..statements {
		agree::<Value, _>(bytes, index);
		agree::<Vec<Value>, _>(bytes, index);
		agree::<Option<Value>, _>(bytes, index);
		agree::<Vec<Record>, _>(bytes, index);
		agree::<Option<Record>, _>(bytes, index);
		agree::<LinkedList<Record>, _>(bytes, index);
		agree::<Vec<String>, _>(bytes, index);
		agree::<Option<String>, _>(bytes, index);
		agree_set(bytes, index);
		agree::<Vec<i64>, _>(bytes, index);
		agree::<Option<i64>, _>(bytes, index);
		agree::<Value, _>(bytes, (index, "name"));
		agree::<Vec<String>, _>(bytes, (index, "name"));
		agree::<Option<String>, _>(bytes, (index, "name"));
		agree::<Vec<i64>, _>(bytes, (index, "age"));
	}
	// Past the last statement.
	agree::<Vec<Record>, _>(bytes, statements);
	agree::<Option<Record>, _>(bytes, statements);
}

fn results() -> Vec<Value> {
	let wrong =
		obj(vec![("name", int(1)), ("age", s("x")), ("tags", arr(vec![])), ("nick", Value::Null)]);
	let missing = obj(vec![("age", int(1)), ("tags", arr(vec![]))]);
	vec![
		arr((0..3).map(record).collect()),
		arr(vec![record(1)]),
		arr(vec![record(2)]),
		arr(vec![]),
		record(3),
		Value::None,
		Value::Null,
		arr(vec![Value::None]),
		arr(vec![Value::Null]),
		arr(vec![record(1), Value::None]),
		arr(vec![s("a"), s("b")]),
		s("a"),
		int(4),
		arr(vec![int(1), int(2)]),
		arr(vec![wrong.clone()]),
		arr(vec![record(1), wrong.clone(), record(2)]),
		wrong,
		arr(vec![missing.clone()]),
		missing,
		arr(vec![arr(vec![record(1)])]),
		obj(vec![("name", s("only"))]),
		Value::Bool(true),
		Value::Uuid(uuid::Uuid::from_u128(3).into()),
	]
}

#[test]
fn a_raw_statement_is_taken_as_a_decoded_one() {
	for result in results() {
		let bytes = frame(vec![Ok(result.clone())]);
		agree_all(&bytes, 1);
	}
}

#[test]
fn raw_statements_are_taken_as_decoded_ones() {
	let results = results();
	for window in results.windows(3) {
		let bytes = frame(window.iter().cloned().map(Ok).collect());
		agree_all(&bytes, 3);
	}
}

#[test]
fn a_raw_reply_decodes_as_the_response_decodes() {
	for result in results() {
		let bytes = frame(vec![Ok(result), Ok(int(1))]);
		let eager = format!("{:?}", decoded(&bytes).results);
		let reply = RawQueryResults::new(&bytes).unwrap().decode().unwrap();
		let mut indexed = IndexedResults::new();
		for (index, result) in reply.into_iter().enumerate() {
			let stats = DbResultStats::default()
				.with_execution_time(result.time)
				.with_query_type(result.query_type);
			indexed.results.insert(index, (stats, result.result.map(Payload::from)));
		}
		assert_eq!(eager, format!("{:?}", indexed.results));
	}
}

/// The result of a CRUD method's one statement reads the same either way.
fn agree_single<R: SurrealValue + Debug>(bytes: &Bytes) {
	let DbResult::Query(results) =
		surrealdb_rpc::db_response_from_bytes(bytes).unwrap().result.unwrap()
	else {
		panic!("a query response");
	};
	let value = || Single::Value(single_result(results.clone()).unwrap());
	let held = || {
		Single::Raw(
			RawQueryResults::new(bytes).unwrap().into_statements().pop().expect("one statement"),
		)
	};
	assert_eq!(
		outcome(opt_of_single::<R>(value())),
		outcome(opt_of_single::<R>(held())),
		"opt as {}",
		std::any::type_name::<R>()
	);
	assert_eq!(
		outcome(vec_of_single::<R>(value())),
		outcome(vec_of_single::<R>(held())),
		"vec as {}",
		std::any::type_name::<R>()
	);
}

#[test]
fn a_crud_result_is_read_as_a_decoded_one() {
	for result in results() {
		let bytes = frame(vec![Ok(result)]);
		agree_single::<Record>(&bytes);
		agree_single::<Value>(&bytes);
		agree_single::<String>(&bytes);
		agree_single::<i64>(&bytes);
		agree_single::<Vec<Record>>(&bytes);
	}
}

/// A response that is not every statement succeeding as a plain query is decoded on arrival.
#[test]
fn only_a_plain_successful_query_response_is_held_as_it_arrived() {
	assert!(RawQueryResults::new(&frame(vec![Ok(int(1))])).is_some());
	// A statement that failed.
	assert!(
		RawQueryResults::new(&frame(vec![Ok(int(1)), Err(TypesError::internal("no".to_owned()))]))
			.is_none()
	);
	// A LIVE statement.
	let live = DbResponse::success(
		Some(int(7)),
		None,
		DbResult::Query(vec![QueryResult {
			time: Duration::from_micros(1),
			result: Ok(Value::Uuid(uuid::Uuid::from_u128(1).into())),
			query_type: QueryType::Live,
		}]),
	);
	assert!(
		RawQueryResults::new(&Bytes::from(wire::encode(&live.into_value()).unwrap())).is_none()
	);
	// An error response.
	let failure = DbResponse::failure(Some(int(7)), None, TypesError::internal("no".to_owned()));
	assert!(
		RawQueryResults::new(&Bytes::from(wire::encode(&failure.into_value()).unwrap())).is_none()
	);
	// Not a query response.
	let other = DbResponse::success(Some(int(7)), None, DbResult::Other(int(1)));
	assert!(
		RawQueryResults::new(&Bytes::from(wire::encode(&other.into_value()).unwrap())).is_none()
	);
	// A result in an indefinite-length form.
	let mut bytes = frame(vec![Ok(arr(vec![int(1)]))]).to_vec();
	let at = bytes.windows(2).position(|w| w == [0x81, 0x01]).unwrap();
	bytes.splice(at..at + 2, [0x9f, 0x01, 0xff]);
	assert!(RawQueryResults::new(&Bytes::from(bytes)).is_none());
}

/// A response held as it arrived formats as the same response decoded on arrival.
#[test]
fn raw_results_format_as_decoded_ones() {
	for result in results() {
		let bytes = frame(vec![Ok(result), Ok(int(1))]);
		assert_eq!(format!("{:?}", decoded(&bytes)), format!("{:?}", raw(&bytes)));
	}
}
