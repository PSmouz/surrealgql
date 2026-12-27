//! Persisted queries: a client sends an id, and the text of the query comes from the database.
//!
//! They are the records of the table [`TABLE`]. The key of a record is the id, and its field
//! [`TEXT`] has the text. So they belong to one database, they are part of what an export writes,
//! and who may change them is a matter of the permissions of a table. The API never shows it.
//!
//! A database that defines the parameter [`ONLY_PERSISTED`] answers no other query, unless it comes
//! from somebody who could define one. A server can refuse all queries its callers make up, in
//! every language (`--deny-arbitrary-query`). A persisted one is still answered then: somebody who
//! may edit the database has written it, as they would a `DEFINE API`.
//!
//! An id only stands for the text. The query runs as the caller, whatever the caller may do.

use async_graphql::{ErrorExtensionValues, Request, ServerError, Value as GraphqlValue};
use serde_json::{Map as JsonMap, Value as JsonValue};
use surrealdb_kvs::TransactionType;

use super::error::GraphqlError;
use crate::catalog::providers::{DatabaseProvider, TableProvider};
use crate::dbs::Session;
use crate::iam::{Action, ResourceKind};
use crate::kvs::Datastore;
use crate::val::{RecordIdKey, TableName, Value};

/// The table with the queries.
pub(crate) const TABLE: &str = "graphql_query";
const TEXT: &str = "text";

/// The parameter that makes a database refuse all other queries. Any value but `false` does, so
/// that a mistake in it does not open the database.
const ONLY_PERSISTED: &str = "graphql_persisted_only";

/// Under which names clients send the id, the one from the GraphQL over HTTP specification first.
const ID_KEYS: [&str; 3] = ["documentId", "id", "doc_id"];

/// Where [`accept_id`] leaves the id: `async_graphql` has no place of its own for it.
const ID_EXTENSION: &str = "documentId";

/// Prepare a request as the client sent it for `async_graphql`, which would forget the id and does
/// not accept that the query is null.
pub(super) fn accept_id(request: &mut JsonMap<String, JsonValue>) {
	request.retain(|_, value| !value.is_null());
	let mut ids = ID_KEYS.iter().filter_map(|key| request.get(*key));
	let Some(id) = ids.find(|id| id.is_string()).cloned() else {
		return;
	};
	let extensions = request.entry("extensions").or_insert_with(|| JsonMap::new().into());
	if let JsonValue::Object(extensions) = extensions {
		extensions.insert(ID_EXTENSION.to_owned(), id);
	}
}

/// The id a client sent, also where Apollo's clients put it.
fn id_of(request: &Request) -> Option<&str> {
	let id = request.extensions.get(ID_EXTENSION).or_else(|| {
		if let GraphqlValue::Object(persisted) = request.extensions.get("persistedQuery")? {
			persisted.get("sha256Hash")
		} else {
			None
		}
	})?;
	if let GraphqlValue::String(id) = id {
		Some(id)
	} else {
		None
	}
}

/// Give a request that has an id the text the id stands for.
///
/// # Errors
///
/// When there is no text for it, and when the caller may not send a text of their own.
pub(super) async fn resolve(
	datastore: &Datastore,
	session: &Session,
	request: &mut Request,
) -> Result<(), ServerError> {
	let found = Persisted::read(datastore, session, id_of(request))
		.await
		.map_err(|error| ServerError::new(error.to_string(), None))?;
	if let Some(text) = found.text {
		request.query = text;
		return Ok(());
	}
	if request.query.is_empty()
		&& let Some(id) = id_of(request)
	{
		return Err(refusal(
			"PERSISTED_QUERY_NOT_FOUND",
			format!("This database has no persisted query with the id \"{id}\""),
		));
	}
	let reason = if !datastore.allows_query_by_subject(session.au.as_ref()) {
		"This server only takes persisted queries from you"
	} else if found.is_required && !may_define_queries(datastore, session) {
		"This database only answers persisted queries"
	} else {
		return Ok(());
	};
	Err(refusal(
		"PERSISTED_QUERY_REQUIRED",
		format!("{reason}: send the id of one as `documentId`"),
	))
}

/// What a database has to say about a request.
#[derive(Default)]
struct Persisted {
	/// The text the id of the request stands for.
	text: Option<String>,
	/// Whether the database answers no other text. Not known when there is a text for the id.
	is_required: bool,
}

impl Persisted {
	/// Read what the table and the parameter say. Nobody else gets to see it, so it is read as it
	/// is stored, whatever the caller may read.
	async fn read(
		datastore: &Datastore,
		session: &Session,
		id: Option<&str>,
	) -> Result<Self, GraphqlError> {
		let ns = session.ns.as_ref().ok_or(GraphqlError::UnspecifiedNamespace)?;
		let db = session.db.as_ref().ok_or(GraphqlError::UnspecifiedDatabase)?;
		let tx = datastore.transaction(TransactionType::Read).await?;
		let Some(db) = tx.get_db_by_name(ns, db, None).await? else {
			return Ok(Self::default());
		};
		let (ns, db) = (db.namespace_id, db.database_id);
		if let Some(id) = id {
			let key = RecordIdKey::String(id.into());
			let record = tx.get_record(ns, db, &TableName::from(TABLE), &key, None).await?;
			if let Value::Object(query) = &record.data
				&& let Some(Value::String(text)) = query.get(TEXT)
			{
				return Ok(Self {
					text: Some(text.to_string()),
					is_required: false,
				});
			}
		}
		let is_required = match tx.get_db_param(ns, db, ONLY_PERSISTED, None).await {
			Ok(param) => param.value != Value::Bool(false),
			Err(error) if is_missing(&error) => false,
			Err(error) => return Err(error.into()),
		};
		Ok(Self {
			text: None,
			is_required,
		})
	}
}

fn is_missing(error: &anyhow::Error) -> bool {
	matches!(error.downcast_ref(), Some(crate::catalog::Error::PaNotFound { .. }))
}

/// Whether the caller could make a query of their own a persisted one.
fn may_define_queries(datastore: &Datastore, session: &Session) -> bool {
	let (Some(ns), Some(db)) = (&session.ns, &session.db) else {
		return false;
	};
	datastore.check(session, Action::Edit, ResourceKind::Table.on_db(ns, db)).is_ok()
}

fn refusal(code: &str, message: impl Into<String>) -> ServerError {
	let mut error = ServerError::new(message, None);
	let mut extensions = ErrorExtensionValues::default();
	extensions.set("code", code);
	error.extensions = Some(extensions);
	error
}
