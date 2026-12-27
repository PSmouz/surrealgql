//! Shared helpers for executing GraphQL (`.graphql`) test cases.
//!
//! GraphQL tests don't go through the SurrealQL parser/executor: the source is
//! sent to the [`Api`] that surrealdb-core generates from the database catalog,
//! in the body a client would POST to the `/graphql` HTTP endpoint, which hands
//! it to the same `Api`. Used by both the test runner (`cmd::run`) and the bench
//! runner (`cmd::bench`).

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_graphql::Executor;
use futures::StreamExt;
use serde::Serialize;
use surrealdb_core::dbs::Session;
use surrealdb_core::graphql::{Api, exec};
use surrealdb_core::kvs::Datastore;
use surrealdb_types::{Number, Value as SurValue};

use crate::tests::case::TestCase;
use crate::tests::schema::GraphQlGrade;

/// Returns the GraphQL source of a test case with the `/** ... */` config
/// comment blanked out.
///
/// The config comment is valid SurrealQL but not valid GraphQL (GraphQL only
/// has `#` line comments), so it must be removed before execution. Every
/// non-newline character in the comment span is replaced with a space so that
/// the line/column positions of the remaining source — and therefore of any
/// GraphQL error locations — are unchanged.
pub fn case_source(case: &TestCase) -> String {
	let Some(range) = case.config.range.clone() else {
		return case.source.clone();
	};
	// `range` covers the config body; widen it to include the surrounding
	// `/**` and `*/` delimiters (see `CaseConfig::parse`).
	let range = range.start - 3..range.end + 2;
	let mut source = String::with_capacity(case.source.len());
	for (idx, c) in case.source.char_indices() {
		if range.contains(&idx) && c != '\n' {
			source.push(' ');
		} else {
			source.push(c);
		}
	}
	source
}

/// The body of the request for a test case, as a client sends it to `/graphql`: the blanked source
/// and what the `[graphql]` config section adds to it.
pub fn request_body(case: &TestCase) -> Result<serde_json::Value> {
	let options = &case.config.parsed.graphql;
	let source = case_source(case);
	let mut body = serde_json::Map::new();
	if let Some(id) = &options.persisted {
		body.insert("documentId".to_owned(), id.as_str().into());
	}
	if options.persisted.is_none() || !source.trim().is_empty() {
		body.insert("query".to_owned(), source.into());
	}
	if let Some(variables) = &options.variables {
		let variables = serde_json::to_value(variables)
			.context("Could not convert [graphql] variables to JSON")?;
		body.insert("variables".to_owned(), variables);
	}
	if let Some(operation) = &options.operation {
		body.insert("operationName".to_owned(), operation.as_str().into());
	}
	Ok(body.into())
}

/// Reads the body of a request the way the server does.
pub fn read_request(body: &serde_json::Value) -> Result<async_graphql::Request> {
	Ok(exec::read_body(&serde_json::to_vec(body)?)?.into_single()?)
}

/// The GraphQL API for the session's namespace/database.
///
/// Schema-generation failures (e.g. `DEFINE CONFIG GRAPHQL` missing) are part
/// of the testable surface, so they are returned as the error string a test
/// can match on rather than as a harness error.
pub async fn api(dbs: &Arc<Datastore>, session: &Session) -> Result<Api, String> {
	Api::new(dbs, session.clone()).await.map_err(|e| e.to_string())
}

/// Runs a request and gives the results `grade` asks for.
pub async fn respond(
	api: &Api,
	request: async_graphql::Request,
	grade: GraphQlGrade,
) -> Result<Vec<Result<SurValue, String>>> {
	match grade {
		GraphQlGrade::Data => Ok(vec![response_to_result(api.execute(request).await)]),
		GraphQlGrade::Response => Ok(vec![Ok(whole_response(&api.execute(request).await)?)]),
		GraphQlGrade::Parts => match api.prepare(request).await {
			Ok(operation) => {
				let parts: Vec<_> = operation.respond_in_parts().collect().await;
				parts.iter().map(|part| Ok(Ok(whole_response(part)?))).collect()
			}
			Err(response) => Ok(vec![Ok(whole_response(&response)?)]),
		},
	}
}

/// Converts a response, or a part of one, into a value with all that a client reads in it, except
/// for the places in the source its errors come from.
pub fn whole_response(response: &impl Serialize) -> Result<SurValue> {
	let mut response = serde_json::to_value(response)?;
	if let Some(serde_json::Value::Array(errors)) = response.get_mut("errors") {
		for error in errors.iter_mut().filter_map(serde_json::Value::as_object_mut) {
			error.remove("locations");
		}
	}
	Ok(graphql_value_to_value(serde_json::from_value(response)?))
}

/// Converts an executed GraphQL response into a test result: the response
/// `data` as a value, or the response errors joined into an error string.
pub fn response_to_result(response: async_graphql::Response) -> Result<SurValue, String> {
	if response.errors.is_empty() {
		Ok(graphql_value_to_value(response.data))
	} else {
		Err(response.errors.iter().map(|e| e.message.as_str()).collect::<Vec<_>>().join("\n"))
	}
}

/// Converts an `async_graphql` value into a SurrealDB value for result
/// matching.
///
/// GraphQL responses are plain JSON-shaped data, so only the JSON-like
/// variants occur. Object key order is not preserved (SurrealDB objects sort
/// their keys), matching the documented behaviour of the GraphQL endpoint.
fn graphql_value_to_value(value: async_graphql::Value) -> SurValue {
	match value {
		async_graphql::Value::Null => SurValue::Null,
		async_graphql::Value::Boolean(x) => SurValue::Bool(x),
		async_graphql::Value::Number(x) => {
			if let Some(i) = x.as_i64() {
				SurValue::Number(Number::Int(i))
			} else {
				// A JSON number that doesn't fit i64; `as_f64` only returns
				// `None` for a u64 above i64::MAX, which f64 approximates.
				SurValue::Number(Number::Float(
					x.as_f64().or_else(|| x.as_u64().map(|x| x as f64)).unwrap_or(f64::NAN),
				))
			}
		}
		async_graphql::Value::String(x) => SurValue::String(x),
		async_graphql::Value::Enum(x) => SurValue::String(x.to_string()),
		async_graphql::Value::Binary(x) => SurValue::Bytes(x.to_vec().into()),
		async_graphql::Value::List(x) => {
			SurValue::Array(x.into_iter().map(graphql_value_to_value).collect())
		}
		async_graphql::Value::Object(x) => {
			let map: BTreeMap<String, SurValue> =
				x.into_iter().map(|(k, v)| (k.to_string(), graphql_value_to_value(v))).collect();
			SurValue::Object(map.into())
		}
	}
}
