//! Writes that know whether they happened.
//!
//! The database answers a write it denies with nothing. It also answers with nothing when it has
//! written a record the caller may not see. The transaction knows the difference: a write that was
//! denied has left nothing in it. The database asks for every permission before it stores a
//! record, and no clause of a schema that runs before that may write. Only a table that keeps no
//! records (`DROP`) may leave nothing either way.
//!
//! Nobody looks for the record to find out. An event may have moved it on by then, and a look with
//! more rights than the caller has would be one more place that must not say what it saw.
//!
//! The statements therefore run in a transaction of the API ([`in_transaction`]), which has to do
//! what the database does for a statement on its own: keep to the timeouts, and start over when
//! another writer was faster. Before it is over, the records in it have to be whole
//! ([`Closed::check_records`]).

use std::sync::Arc;
use std::time::Duration;

use async_graphql::dynamic::ResolverContext;
use common::time::{Instant, sleep, timeout_at};
use rand::Rng;
use surrealdb_expr::parser::TopLevelExpr;
use surrealdb_types::{AlreadyExistsError, Error as TypesError, QueryError, ToSql};

use super::closed::Closed;
use super::error::{GraphqlError, resolver_error};
use super::tables::{caller, read_only, select_all};
use super::utils::{run_statement, statement_error};
use crate::catalog::providers::{DatabaseProvider, TableProvider};
use crate::catalog::{DatabaseId, NamespaceId};
use crate::dbs::Session;
use crate::expr::Expr;
use crate::kvs::{Datastore, DatastoreError, Transaction, TransactionType};
use crate::rpc::{query_timeout_error, types_error_from_anyhow};
use crate::val::{RecordId, TableName, Value};

/// How many times the steps of a transaction run when others keep changing what they read, and how
/// long they wait before the second time and at most. These are the numbers of the database for a
/// statement on its own.
const ATTEMPTS: u32 = 10;
const FIRST_WAIT: Duration = Duration::from_millis(1);
const LONGEST_WAIT: Duration = Duration::from_millis(32);

/// Runs statements as the caller of a request, all in one transaction.
#[derive(Clone)]
pub(crate) struct Writer<'a> {
	datastore: &'a Datastore,
	session: &'a Session,
	transaction: Arc<Transaction>,
}

impl Writer<'_> {
	/// The value of an expression.
	pub(crate) async fn run(&self, expr: Expr) -> Result<Value, Failure> {
		let transaction = Some(Arc::clone(&self.transaction));
		let stmt = TopLevelExpr::Expr(expr);
		run_statement(self.datastore, self.session, stmt, transaction)
			.await?
			.map_err(Failure::Statement)
	}

	/// The answer of `steps` that have to write something. It holds nothing when the caller may not
	/// see what was written. When nothing was written, that is an error which says `denied`, unless
	/// the steps cannot be denied.
	pub(crate) async fn write(
		&self,
		steps: impl Future<Output = Result<Value, Failure>>,
		denied: Option<&str>,
	) -> Result<Value, Failure> {
		let written = self.transaction.bytes_written();
		let answer = steps.await?;
		// A write that changes nothing leaves nothing either, but it answers with the record.
		if let Some(denied) = denied
			&& is_empty(&answer)
			&& self.transaction.bytes_written() == written
		{
			return Err(resolver_error(denied).into());
		}
		Ok(answer)
	}

	/// What the caller sees in the columns `keys` of the record `rid`.
	pub(crate) async fn seen(&self, rid: &RecordId, keys: Vec<&str>) -> Result<Value, Failure> {
		if keys.is_empty() {
			return Ok(Value::None);
		}
		let mut stmt = select_all(vec![Value::RecordId(rid.clone()).into_literal()], None);
		read_only(&mut stmt, keys);
		let rows = self.run(Expr::Select(Box::new(stmt))).await?;
		Ok(if let Value::Array(rows) = rows {
			rows.0.into_iter().next().unwrap_or_default()
		} else {
			rows
		})
	}

	/// What there is of the record `rid`, whoever may see that. It is for what the caller cannot
	/// change, and not for the caller.
	pub(crate) async fn stored(&self, rid: &RecordId) -> Result<Value, Failure> {
		self.stored_in(&self.transaction, rid).await
	}

	/// What there was of the record `rid` before the transaction, as [`Writer::stored`] gives it.
	pub(crate) async fn committed(&self, rid: &RecordId) -> Result<Value, Failure> {
		let before = self.datastore.transaction(TransactionType::Read).await?;
		self.stored_in(&before, rid).await
	}

	async fn stored_in(&self, transaction: &Transaction, rid: &RecordId) -> Result<Value, Failure> {
		let (ns, db) = self.database(transaction).await?;
		let record = transaction.get_record(ns, db, &rid.table, &rid.key, None).await?;
		Ok(record.data.clone())
	}

	/// The records of `table` that the transaction has written, as they are now. One that is gone
	/// has no value.
	pub(crate) async fn written(
		&self,
		table: &TableName,
	) -> Result<Vec<(RecordId, Value)>, Failure> {
		let (ns, db) = self.database(&self.transaction).await?;
		let mut written = Vec::new();
		for key in self.transaction.written_record_ids(ns, db, table)? {
			let rid = RecordId::new(table.clone(), key);
			let record = self.stored(&rid).await?;
			written.push((rid, record));
		}
		Ok(written)
	}

	async fn database(
		&self,
		transaction: &Transaction,
	) -> Result<(NamespaceId, DatabaseId), Failure> {
		let ns = self.session.ns.as_ref().ok_or(GraphqlError::UnspecifiedNamespace)?;
		let db = self.session.db.as_ref().ok_or(GraphqlError::UnspecifiedDatabase)?;
		let db = transaction.get_db_by_name(ns, db, None).await?;
		let db = db.ok_or(GraphqlError::NotConfigured)?;
		Ok((db.namespace_id, db.database_id))
	}
}

fn is_empty(answer: &Value) -> bool {
	if let Value::Array(rows) = answer {
		rows.0.iter().all(Value::is_nullish)
	} else {
		answer.is_nullish()
	}
}

/// Why the steps of a transaction stopped.
pub(crate) enum Failure {
	/// What the database says about a statement or about the transaction.
	Statement(TypesError),
	/// Something the API itself objects to.
	Api(GraphqlError),
}

impl Failure {
	/// Whether another writer was faster, so that the same steps may succeed the next time.
	fn is_conflict(&self) -> bool {
		self.statement().and_then(TypesError::query_details)
			== Some(&QueryError::TransactionConflict)
	}

	/// Whether the record `rid` was to be created, and there is one already.
	pub(crate) fn already_exists(&self, rid: &RecordId) -> bool {
		let details = self.statement().and_then(TypesError::already_exists_details);
		matches!(details, Some(AlreadyExistsError::Record { id }) if *id == rid.to_sql())
	}

	fn statement(&self) -> Option<&TypesError> {
		match self {
			Failure::Statement(error) => Some(error),
			Failure::Api(_) => None,
		}
	}

	/// What the client gets to read, when the caller may not see and write everything.
	fn tell(self, closed: &Closed<'_>) -> GraphqlError {
		match self {
			Failure::Statement(error) => {
				let error = match closed.conceal(error.message()) {
					Some(message) if !error.is_thrown() => TypesError::internal(message),
					_ => error,
				};
				statement_error(&error)
			}
			Failure::Api(error) => error,
		}
	}
}

impl From<GraphqlError> for Failure {
	fn from(error: GraphqlError) -> Self {
		Failure::Api(error)
	}
}

impl From<anyhow::Error> for Failure {
	fn from(error: anyhow::Error) -> Self {
		Failure::Statement(types_error_from_anyhow(error))
	}
}

/// Run `steps` in one transaction, as the caller of the request, who may not write to what is
/// `closed`. Everything they write is there afterwards when they succeed, and nothing of it
/// otherwise.
///
/// `steps` run again from the start when they lose to another writer. The timeouts of the server
/// are about all of it together, except that nothing cuts a commit short: nobody would know then
/// whether it happened.
pub(crate) async fn in_transaction<'a, T, F>(
	ctx: &ResolverContext<'a>,
	closed: &Closed<'_>,
	steps: impl Fn(Writer<'a>) -> F,
) -> Result<T, GraphqlError>
where
	F: Future<Output = Result<T, Failure>>,
{
	let (datastore, session) = caller(ctx)?;
	let limit = Limit::of(datastore);
	let mut attempt = 1;
	loop {
		let transaction = datastore.transaction(TransactionType::Write).await?;
		if closed.checks_records() {
			transaction.keep_written_record_ids();
		}
		let writer = Writer {
			datastore,
			session,
			transaction: Arc::clone(&transaction),
		};
		let steps = async {
			let done = steps(writer.clone()).await?;
			closed.check_records(&writer).await?;
			Ok(done)
		};
		let result = match &limit {
			Some(limit) => limit.hold(steps).await,
			None => steps.await,
		};
		let failure = match result {
			Ok(done) => match transaction.commit().await {
				Ok(()) => return Ok(done),
				Err(error) => error.into(),
			},
			Err(failure) => {
				// Without a commit nothing stays, whatever becomes of this.
				let _ = transaction.cancel().await;
				failure
			}
		};
		// What reached somebody outside must not reach them twice.
		let may_run_again = failure.is_conflict() && !transaction.performed_external_effect();
		if !may_run_again || attempt == ATTEMPTS {
			return Err(failure.tell(closed));
		}
		sleep(wait_after(attempt)).await;
		attempt += 1;
	}
}

/// How long the steps wait before they run again. Those that lost together must not come back
/// together.
fn wait_after(attempt: u32) -> Duration {
	let wait = (FIRST_WAIT * 2_u32.pow(attempt - 1)).min(LONGEST_WAIT);
	wait.mul_f64(rand::rng().random_range(0.5..=1.5))
}

/// The timeout of the server that ends first.
struct Limit {
	until: Instant,
	error: TypesError,
}

impl Limit {
	fn of(datastore: &Datastore) -> Option<Self> {
		let transaction = datastore.transaction_timeout().map(|timeout| {
			let error = DatastoreError::TransactionTimedout(timeout.into());
			(timeout, types_error_from_anyhow(error.into()))
		});
		let query =
			datastore.query_timeout().map(|timeout| (timeout, query_timeout_error(timeout)));
		let (timeout, error) =
			transaction.into_iter().chain(query).min_by_key(|(timeout, _)| *timeout)?;
		// A timeout beyond the end of time is none.
		Some(Self {
			until: Instant::now().checked_add(timeout)?,
			error,
		})
	}

	async fn hold<T>(&self, steps: impl Future<Output = Result<T, Failure>>) -> Result<T, Failure> {
		timeout_at(self.until, steps)
			.await
			.unwrap_or_else(|_| Err(Failure::Statement(self.error.clone())))
	}
}
