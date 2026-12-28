use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::Result;
use bytes::BytesMut;
use common::time::timeout;
use surrealdb_catalog::providers::DatabaseProvider;
use surrealdb_core::ctx::CancelHandle;
use surrealdb_core::dbs::{Session, TempOnCommit, TempTableEntry};
use surrealdb_core::iam::verify::{self, ScramAuth, basic};
use surrealdb_core::kvs::{
	Datastore, Dialect, Isolation, QueryRequest, QuerySource, ReadOnlyOptions,
	is_isolation_not_supported,
};
use surrealdb_core::pgsql::temp_tables::{
	rewrite_pgsql_select_for_describe, rewrite_pgsql_statement_for_describe,
};
use surrealdb_core::syn;
use surrealdb_datastore::Transaction;
use surrealdb_datastore::close::AfterCommitWaits;
use surrealdb_datastore::out_of_line::OutOfLine;
use surrealdb_iam::{Actor, Auth, Level, Role};
use surrealdb_kvs::TransactionType;
use surrealdb_pgsql::ast::stmt::{
	CommentObjectType, CopyDirection, CopyFormat, CopyStmt, CopyTarget, CreateViewStmt,
	DiscardTarget, DropObjectType, LockingStrength, SelectStmt, Statement as PgStatement, TableRef,
};
use surrealdb_pgsql::printer::{print_ident, print_string_literal};
use surrealdb_rpc::QueryResult;
use surrealdb_rpc::capabilities::RouteTarget;
use surrealdb_sqlplan::binder::pgsql::bind_top_select;
use surrealdb_sqlplan::catalog::MemoryCatalog;
use surrealdb_sqlplan::catalog::metadata::is_temp_backing_table;
use surrealdb_sqlplan::descriptor::pgsql::{PgWriteAnalysis, PgWriteMetadata, describe_write_ctes};
use surrealdb_sqlplan::dialect::DialectPolicy;
use surrealdb_sqlplan::ir::BoundSelect;
use surrealdb_sqlplan::observability::global_metrics;
use surrealdb_sqlplan::{ParameterDescriptor, PlanError, SqlDialect, plan_pgsql_select};
use surrealdb_types::{RecordIdKey, SurrealValue, ToSql, Value, Variables};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
#[cfg(feature = "listener")]
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::sleep;
use tokio_util::either::Either;
use tokio_util::sync::CancellationToken;

use super::advisory::{
	self, AdvisoryArg, AdvisoryCall, AdvisoryKey, AdvisoryLocks, AdvisoryOp, AdvisorySession,
	Interrupted, XactHolds,
};
use super::backend_ctl::{self, BackendCtlCall, BackendCtlKind};
use super::copy::{
	BATCH_BYTES, BATCH_ROWS, DataError, Format, Ingest, MAX_FIELDS, MAX_RECORD_BYTES, Row,
	SLICE_BYTES, Scan, row_cost,
};
use super::cursor::{CursorOp, SqlCursor, parse_cursor_op, row_estimated_size};
use super::error::{PgError, unsupported_construct};
use super::explain::{self, ExplainExecute};
use super::guc::{
	GucStore, ShowResult, TransactionMode, boolean_setting, is_identity_setting,
	is_jwt_claim_setting, normalize_name,
};
use super::msg::{self, DescribeTarget, Frontend, StartupMessage};
use super::notify::{
	self, ListenAction, Notification, NotifyBroker, NotifyOp, PendingListens, PendingNotifications,
	parse_notify_op,
};
use super::set_config::{self, SetConfigCall};
use super::sqlprepare::{Argument, BindError, PrepareError, SqlPrepared};
use super::typing::{
	PgColumn, PgType, ResultShape, WildcardTypes, shape_result, shape_result_declared,
	shape_result_jsonb, shape_result_with_descriptor,
};
use super::{
	AuthRequest, Authenticator, BackendEntry, BackendRegistry, BoxedIo, Io, LOG, Start, encode,
	sasl, statements,
};
use crate::tls::{TlsAcceptor, TlsStream};

mod block_rule;
mod snapshot;

use snapshot::{Snapshot, Stage};

/// A single leading byte already read from an underlying [`BoxedIo`] (such as
/// `0x16` identifying a direct TLS `ClientHello` for PostgreSQL 17+ `sslnegotiation=direct`),
/// replayed before delegating to the inner stream.
struct PrefixedIo {
	prefix: u8,
	consumed: bool,
	inner: BoxedIo,
}

impl PrefixedIo {
	fn new(prefix: u8, inner: BoxedIo) -> Self {
		Self {
			prefix,
			consumed: false,
			inner,
		}
	}
}

impl AsyncRead for PrefixedIo {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		if !self.consumed {
			if buf.remaining() == 0 {
				return Poll::Ready(Ok(()));
			}
			buf.put_slice(&[self.prefix]);
			self.consumed = true;
			return Poll::Ready(Ok(()));
		}
		self.inner.as_mut().poll_read(cx, buf)
	}
}

impl AsyncWrite for PrefixedIo {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		self.inner.as_mut().poll_write(cx, buf)
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		self.inner.as_mut().poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		self.inner.as_mut().poll_shutdown(cx)
	}
}

impl Io for PrefixedIo {
	#[cfg(not(target_arch = "wasm32"))]
	fn peer_closed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
		self.inner.as_ref().get_ref().peer_closed()
	}

	#[cfg(target_arch = "wasm32")]
	fn peer_closed(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
		self.inner.as_ref().get_ref().peer_closed()
	}
}

/// TLS record `ContentType::Handshake` (22), the first byte of a direct TLS `ClientHello`
/// (`sslnegotiation=direct`). Valid PostgreSQL v3 startup packet lengths are at most 10,000,
/// so their big-endian leading byte is always `0x00` and never collides with `0x16`.
const TLS_HANDSHAKE_RECORD: u8 = 0x16;

/// A client connection stream: plaintext, or upgraded to TLS after an accepted
/// SSLRequest or direct TLS handshake. `Either` forwards `AsyncRead`/`AsyncWrite` to whichever it
/// is, so the rest of the connection code is transport-agnostic.
type PgStream = Either<BoxedIo, TlsStream<BoxedIo>>;

/// Result-format codes are jsonb-single-column for driver-prepared statements
/// and typed for portal-described flows. `PROTOCOL 3.0` binary result flag.
const FORMAT_TEXT: i16 = 0;

/// 11-byte header signature required at the start of every PostgreSQL binary `COPY` stream.
const PG_COPY_BINARY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

const FORMAT_BINARY: i16 = 1;

/// Upper bound on live prepared statements per connection.
const MAX_PREPARED: usize = 1024;

/// Upper memory bound (32 MiB) on total live prepared statements per connection.
const MAX_PREPARED_BYTES: usize = 32 * 1024 * 1024;

/// Upper bound on live portals per connection, and, separately, on its open SQL cursors.
const MAX_PORTALS: usize = 1024;

/// Upper memory bound (64 MiB) on the results a connection holds in its live portals and its
/// SQL cursors together.
const MAX_PORTAL_BYTES: usize = 64 * 1024 * 1024;

/// Upper bound on the parameters a prepared statement may reference. The client
/// controls the positional index in the query text (`$n`), so without a cap a
/// value like `$999999999` would force a multi-gigabyte ParameterDescription
/// allocation; `i16::MAX` also keeps the on-wire parameter count in range.
pub(crate) const MAX_PARAMS: usize = i16::MAX as usize;

/// Refuse a statement that references more than [`MAX_PARAMS`] parameters, with `08P01`. Every
/// Parse path calls this before it sizes anything by the parameter count.
pub(crate) fn check_param_count(count: usize) -> Result<(), PgError> {
	if count > MAX_PARAMS {
		return Err(PgError::protocol(format!(
			"statement references {count} parameters, exceeding the maximum of {MAX_PARAMS}"
		)));
	}
	Ok(())
}

/// Pre-parsed execution artifact cached on a [`PreparedStatement`] at `Parse`.
///
/// `PgParsed` holds the already-parsed PostgreSQL AST, so a repeated `Execute` skips lexing and
/// parsing. It is never a lowered plan: every `Execute` lowers it against the current catalog and
/// through the same SQL privilege and row-security checks as the simple protocol, with the
/// session as it is when the statement runs.
#[derive(Clone)]
enum CachedPlan {
	PgParsed(Arc<[PgStatement]>),
}

/// Syntactic category of a prepared statement for command tag generation and row expectations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StatementKind {
	Select,
	Insert,
	Update,
	Delete,
	CreateTable,
	DropTable,
	DropIndex,
	DropSchema,
	AlterTable,
	CreateIndex,
	CreateView,
	CreateMaterializedView,
	RefreshMaterializedView,
	DropMaterializedView,
	CreateSchema,
	CreateDatabase,
	DropDatabase,
	CreateExtension,
	CreateType,
	AlterType,
	CreateDomain,
	AlterDomain,
	CreateSequence,
	AlterSequence,
	DropType,
	DropDomain,
	DropSequence,
	Comment,
	Grant,
	Revoke,
	CreatePolicy,
	AlterPolicy,
	DropPolicy,
	CreateRole,
	AlterRole,
	DropRole,
	Do,
	AlterIndex,
	Truncate,
	Explain,
	Other,
}

impl StatementKind {
	/// The kind of a parsed PostgreSQL command and whether it answers with
	/// rows (a `RETURNING` clause), or `None` for a statement that is not a
	/// command: a query, or a statement the connection answers on its own terms.
	fn of_pg_command(stmt: &PgStatement) -> Option<(Self, bool)> {
		match stmt {
			PgStatement::Insert(insert) => Some((Self::Insert, insert.returning.is_some())),
			PgStatement::Update(update) => Some((Self::Update, update.returning.is_some())),
			PgStatement::Delete(delete) => Some((Self::Delete, delete.returning.is_some())),
			PgStatement::Truncate(_) => Some((Self::Truncate, false)),
			PgStatement::CreateTable(_) | PgStatement::CreateTableAs(_) => {
				Some((Self::CreateTable, false))
			}
			PgStatement::CreateIndex(_) => Some((Self::CreateIndex, false)),
			PgStatement::CreateView(view) => Some((Self::of_create_view(view), false)),
			PgStatement::RefreshMaterializedView(_) => Some((Self::RefreshMaterializedView, false)),
			PgStatement::CreateSchema(_) => Some((Self::CreateSchema, false)),
			PgStatement::CreateDatabase(_) => Some((Self::CreateDatabase, false)),
			PgStatement::DropDatabase(_) => Some((Self::DropDatabase, false)),
			PgStatement::CreateExtension(_) => Some((Self::CreateExtension, false)),
			PgStatement::AlterTable(_) => Some((Self::AlterTable, false)),
			PgStatement::CreateType(_) | PgStatement::CreateCompositeType(_) => {
				Some((Self::CreateType, false))
			}
			PgStatement::AlterType(_) => Some((Self::AlterType, false)),
			PgStatement::CreateDomain(_) => Some((Self::CreateDomain, false)),
			PgStatement::CreateSequence(_) => Some((Self::CreateSequence, false)),
			PgStatement::AlterSequence(_) => Some((Self::AlterSequence, false)),
			PgStatement::AlterDomain(_) => Some((Self::AlterDomain, false)),
			PgStatement::Drop(drop) => Some((Self::of_drop(drop.object_type), false)),
			PgStatement::CommentOn(_) => Some((Self::Comment, false)),
			PgStatement::Grant(_) => Some((Self::Grant, false)),
			PgStatement::Revoke(_) => Some((Self::Revoke, false)),
			PgStatement::CreatePolicy(_) => Some((Self::CreatePolicy, false)),
			PgStatement::AlterPolicy(_) => Some((Self::AlterPolicy, false)),
			PgStatement::DropPolicy(_) => Some((Self::DropPolicy, false)),
			PgStatement::CreateRole(_) => Some((Self::CreateRole, false)),
			PgStatement::AlterRole(_) => Some((Self::AlterRole, false)),
			PgStatement::DropRole(_) => Some((Self::DropRole, false)),
			PgStatement::Do(_) => Some((Self::Do, false)),
			PgStatement::AlterIndex(_) => Some((Self::AlterIndex, false)),
			PgStatement::Select(_)
			| PgStatement::Copy(_)
			| PgStatement::Transaction(_)
			| PgStatement::Set(_)
			| PgStatement::Show(_)
			| PgStatement::Reset(_)
			| PgStatement::Discard(_)
			| PgStatement::Explain(_)
			| PgStatement::Prepare(_)
			| PgStatement::Execute(_)
			| PgStatement::Deallocate(_)
			| PgStatement::CreatePropertyGraph(_)
			| PgStatement::DropPropertyGraph(_)
			| PgStatement::Unsupported(_)
			| PgStatement::Empty => None,
		}
	}

	/// The kind of a `CREATE VIEW` or `CREATE MATERIALIZED VIEW`.
	fn of_create_view(view: &CreateViewStmt) -> Self {
		if view.materialized.is_some() {
			Self::CreateMaterializedView
		} else {
			Self::CreateView
		}
	}

	/// The kind of a `DROP` of `object`: a schema, a type, a domain, an index and a materialized
	/// view have tags of their own, and every other object answers as a table.
	fn of_drop(object: DropObjectType) -> Self {
		if matches!(object, DropObjectType::MaterializedView) {
			Self::DropMaterializedView
		} else if matches!(object, DropObjectType::Type) {
			Self::DropType
		} else if matches!(object, DropObjectType::Domain) {
			Self::DropDomain
		} else if matches!(object, DropObjectType::Sequence) {
			Self::DropSequence
		} else if matches!(object, DropObjectType::Schema) {
			Self::DropSchema
		} else if matches!(object, DropObjectType::Index) {
			Self::DropIndex
		} else {
			Self::DropTable
		}
	}

	fn command_tag(self, count: usize) -> String {
		match self {
			Self::Select => format!("SELECT {count}"),
			Self::Insert => format!("INSERT 0 {count}"),
			Self::Update => format!("UPDATE {count}"),
			Self::Delete => format!("DELETE {count}"),
			Self::CreateTable => "CREATE TABLE".to_string(),
			Self::DropTable => "DROP TABLE".to_string(),
			Self::DropIndex => "DROP INDEX".to_string(),
			Self::DropSchema => "DROP SCHEMA".to_string(),
			Self::AlterTable => "ALTER TABLE".to_string(),
			Self::CreateIndex => "CREATE INDEX".to_string(),
			Self::CreateView => "CREATE VIEW".to_string(),
			Self::CreateMaterializedView => "CREATE MATERIALIZED VIEW".to_string(),
			Self::RefreshMaterializedView => "REFRESH MATERIALIZED VIEW".to_string(),
			Self::DropMaterializedView => "DROP MATERIALIZED VIEW".to_string(),
			Self::CreateSchema => "CREATE SCHEMA".to_string(),
			Self::CreateDatabase => "CREATE DATABASE".to_string(),
			Self::DropDatabase => "DROP DATABASE".to_string(),
			Self::CreateExtension => "CREATE EXTENSION".to_string(),
			Self::CreateType => "CREATE TYPE".to_string(),
			Self::AlterType => "ALTER TYPE".to_string(),
			Self::CreateDomain => "CREATE DOMAIN".to_string(),
			Self::CreateSequence => "CREATE SEQUENCE".to_string(),
			Self::AlterSequence => "ALTER SEQUENCE".to_string(),
			Self::AlterDomain => "ALTER DOMAIN".to_string(),
			Self::DropType => "DROP TYPE".to_string(),
			Self::DropDomain => "DROP DOMAIN".to_string(),
			Self::DropSequence => "DROP SEQUENCE".to_string(),
			Self::Comment => "COMMENT".to_string(),
			Self::Grant => "GRANT".to_string(),
			Self::Revoke => "REVOKE".to_string(),
			Self::CreatePolicy => "CREATE POLICY".to_string(),
			Self::AlterPolicy => "ALTER POLICY".to_string(),
			Self::DropPolicy => "DROP POLICY".to_string(),
			Self::CreateRole => "CREATE ROLE".to_string(),
			Self::AlterRole => "ALTER ROLE".to_string(),
			Self::DropRole => "DROP ROLE".to_string(),
			Self::Do => "DO".to_string(),
			Self::AlterIndex => "ALTER INDEX".to_string(),
			Self::Truncate => "TRUNCATE TABLE".to_string(),
			Self::Explain => "EXPLAIN".to_string(),
			Self::Other => format!("SELECT {count}"),
		}
	}
}

/// The type OID of a parameter type the planner inferred, `0` for one it could not.
fn inferred_oid(ty: &surrealdb_sqlplan::SqlType) -> i32 {
	if *ty == surrealdb_sqlplan::SqlType::Unknown {
		0
	} else {
		PgType::from_sql_type(*ty).oid()
	}
}

/// A parsed, not-yet-bound prepared statement.
struct PreparedStatement {
	/// The (positional-rewritten) query text; used for GQL, and as the source
	/// for error messages.
	query: String,
	/// Pre-parsed query (a SurrealQL AST, or the AST of a PostgreSQL DDL
	/// statement), cached at Parse so repeated Execute does not re-parse it.
	cached_plan: Option<CachedPlan>,
	/// Client-declared parameter type OIDs (`0` = unspecified); may be shorter
	/// than the number of `$n` placeholders in the query.
	param_types: Vec<i32>,
	/// The parameter type OIDs exactly as the client declared them at Parse, for the lowering of
	/// the statement when it runs: it resolves an operator that depends on the type of a
	/// parameter as the analysis answering `Describe` did. Empty when the client declared no type,
	/// so that a statement whose parameters are all left to the server runs as it always has.
	declared_param_types: Vec<i32>,
	/// The type OID the planner infers for each parameter from the column or expression it is
	/// compared with or stored into (`0` = none), so a bound temporal parameter can take that
	/// type. May be shorter than `param_count`.
	inferred_param_types: Vec<i32>,
	/// Highest positional parameter index (`$n`) referenced by the query, so
	/// ParameterDescription reports the true parameter count.
	param_count: usize,
	/// Whether the query is empty (no statements) — its portal answers with
	/// EmptyQueryResponse instead of a result set.
	empty: bool,
	/// Whether `Describe(statement)` was issued — pins this statement's
	/// results to the single-`jsonb`-column shape for consistency.
	described: bool,
	/// Set for a standalone transaction-control or `SET` statement, which is
	/// intercepted at Execute rather than run through the executor (mirroring
	/// the simple-query path); `None` for an ordinary query.
	control: Option<Control>,
	/// Static result descriptor from the query planner if available.
	descriptor: Option<surrealdb_sqlplan::ResultDescriptor>,
	/// The wire types the schema declares for the columns a `*` result of this statement holds,
	/// for a statement over one base table whose columns the planner cannot list. Resolved when
	/// the statement is parsed; a declaration that no longer holds the values is ignored when
	/// the result is shaped.
	wildcard_types: Arc<WildcardTypes>,
	/// Syntactic kind of statement (Select, Insert, Update, CreateTable, etc.)
	kind: StatementKind,
	/// Whether this statement produces result rows (e.g. SELECT, or INSERT/UPDATE with RETURNING).
	returns_rows: bool,
	/// When this statement gives its transaction a snapshot, decided once at Parse by
	/// [`Snapshot`] for the Bind and Execute that follow.
	snapshot: Snapshot,
}

impl PreparedStatement {
	fn estimated_size(&self) -> usize {
		std::mem::size_of::<Self>()
			+ self.query.capacity()
			+ self.param_types.capacity() * std::mem::size_of::<i32>()
			+ self.declared_param_types.capacity() * std::mem::size_of::<i32>()
			+ self
				.wildcard_types
				.names()
				.map(|name| name.capacity() + std::mem::size_of::<(String, PgType)>())
				.sum::<usize>()
			+ if self.cached_plan.is_some() {
				1024
			} else {
				0
			} + if self.descriptor.is_some() {
			512
		} else {
			0
		}
	}
}

/// What a statement made of SQL-level prepared-statement commands asks of the caller.
enum SqlPreparedStep {
	/// The statement is not one of them.
	NotOurs,
	/// The statement has been answered.
	Done,
	/// The statement to run in place of an `EXECUTE`.
	Run(String),
}

/// The error PostgreSQL reports when it analyses a statement in which an operator has no overload
/// for its operands, or more than one for them, as a failed bind of the statement says.
fn operator_refusal(bound: &Result<BoundSelect, PlanError>) -> Option<PgError> {
	match bound {
		Err(err @ (PlanError::UndefinedOperator(_) | PlanError::AmbiguousOperator(_))) => {
			Some(PgError::new(err.pg_sqlstate(), err.to_string()))
		}
		Err(_) | Ok(_) => None,
	}
}

/// Give the parameters of a statement the types its analysis found for them, in the places the
/// client left open with an OID of zero. A parameter the client declared keeps its type, an
/// enum column gives its parameter the enum's type, and a column of an array of an enum gives its
/// parameter the type of that array. `param_count` grows to hold every parameter
/// the analysis found, and `inferred_param_types` takes the type it found for each one that no
/// earlier analysis of the statement typed.
fn settle_parameter_types(
	param_types: &mut Vec<i32>,
	param_count: &mut usize,
	inferred_param_types: &mut Vec<i32>,
	described: &ParameterDescriptor,
) {
	*param_count = (*param_count).max(described.param_types.len());
	param_types.resize(*param_count, 0);
	if inferred_param_types.len() < described.param_types.len() {
		inferred_param_types.resize(described.param_types.len(), 0);
	}
	for (slot, ty) in inferred_param_types.iter_mut().zip(&described.param_types) {
		if *slot == 0 {
			*slot = inferred_oid(ty);
		}
	}
	for (slot, id) in param_types.iter_mut().zip(&described.enum_params) {
		if *slot == 0
			&& let Some(id) = id
		{
			*slot = PgType::Enum(*id).oid();
		}
	}
	for (slot, id) in param_types.iter_mut().zip(&described.enum_array_params) {
		if *slot == 0
			&& let Some(id) = id
		{
			*slot = PgType::Array(Box::new(PgType::Enum(*id))).oid();
		}
	}
	for (slot, ty) in param_types.iter_mut().zip(&described.param_types) {
		if *slot == 0 && *ty != surrealdb_sqlplan::SqlType::Unknown {
			*slot = PgType::from_sql_type(*ty).oid();
		}
	}
}

/// The refusal of a SQL-level prepared statement name that was never prepared.
fn missing_sql_statement(name: &str) -> PgError {
	PgError::new("26000", format!("prepared statement \"{name}\" does not exist"))
}

/// An extended-protocol statement that is intercepted rather than executed. The
/// simple-query path intercepts standalone `BEGIN`/`COMMIT`/`ROLLBACK` and
/// `SET`; classifying them at Parse lets the extended protocol do the same, so
/// drivers using server-side prepared statements get interactive transactions
/// and dialect switching too.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Control {
	Transaction(TxnOp),
	Set(SetStatement),
	/// `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }`.
	SetConstraints {
		names: Option<Vec<String>>,
		deferred: bool,
	},
	Show(String),
	Reset(String),
	/// `DISCARD { ALL | PLANS | SEQUENCES | TEMP | TEMPORARY }`.
	Discard(DiscardTarget),
	/// `DEALLOCATE [PREPARE] { name | ALL }`.
	Deallocate(Option<String>),
	/// A whole-statement call of an advisory lock function; see [`advisory`].
	Advisory(AdvisoryCall),
	/// A whole-statement call of `SELECT set_config(...)`; see [`set_config`].
	SetConfig(SetConfigCall),
	/// A whole-statement call of `SELECT pg_{cancel,terminate}_backend(pid)`.
	BackendCtl(BackendCtlCall),
	/// `EXPLAIN (..) EXECUTE name`, the plan of a statement the connection holds prepared; see
	/// [`explain`].
	Explain(ExplainExecute),
	/// `LISTEN`, `UNLISTEN`, `NOTIFY`, or standalone `SELECT pg_notify(...)`.
	Notify(NotifyOp),
	/// `DECLARE`, `FETCH`, `MOVE`, or `CLOSE` SQL cursor operations.
	Cursor(CursorOp),
}

impl Control {
	/// The Postgres command tag reported for this control statement's
	/// CommandComplete.
	fn command_tag(&self) -> &'static str {
		match self {
			Control::Transaction(TxnOp::Begin {
				..
			}) => "BEGIN",
			Control::Transaction(TxnOp::SetTransaction {
				..
			}) => "SET",
			Control::Transaction(TxnOp::Commit) => "COMMIT",
			Control::Transaction(TxnOp::Rollback) => "ROLLBACK",
			Control::Transaction(TxnOp::Savepoint(_)) => "SAVEPOINT",
			Control::Transaction(TxnOp::ReleaseSavepoint(_)) => "RELEASE",
			Control::Transaction(TxnOp::RollbackSavepoint(_)) => "ROLLBACK",
			Control::Set(_) => "SET",
			Control::SetConstraints {
				..
			} => "SET CONSTRAINTS",
			Control::Show(_) => "SHOW",
			Control::Reset(_) => "RESET",
			Control::Discard(DiscardTarget::All) => "DISCARD ALL",
			Control::Discard(DiscardTarget::Plans) => "DISCARD PLANS",
			Control::Discard(DiscardTarget::Sequences) => "DISCARD SEQUENCES",
			Control::Discard(DiscardTarget::Temp) => "DISCARD TEMP",
			Control::Deallocate(None) => "DEALLOCATE ALL",
			Control::Deallocate(Some(_)) => "DEALLOCATE",
			// The tag of a portal that has already delivered its row.
			Control::Advisory(_) | Control::SetConfig(_) | Control::BackendCtl(_) => "SELECT 0",
			Control::Explain(_) => "EXPLAIN",
			Control::Notify(NotifyOp::Listen(_)) => "LISTEN",
			Control::Notify(NotifyOp::Unlisten(_)) => "UNLISTEN",
			Control::Notify(NotifyOp::Notify {
				..
			}) => "NOTIFY",
			Control::Notify(NotifyOp::PgNotify(_)) => "SELECT 0",
			Control::Cursor(CursorOp::Declare {
				..
			}) => "DECLARE CURSOR",
			Control::Cursor(CursorOp::Fetch {
				..
			}) => "FETCH 0",
			Control::Cursor(CursorOp::Move {
				..
			}) => "MOVE 0",
			Control::Cursor(CursorOp::Close(_)) => "CLOSE CURSOR",
		}
	}
}

/// A bound portal: a statement plus its parameter values and result formats.
struct Portal {
	statement: String,
	params: Variables,
	result_formats: Vec<i16>,
	/// Populated when the portal is first described or executed.
	executed: Option<Executed>,
	/// For a control-statement portal: whether its side effect has already run,
	/// so a re-Execute before Sync does not repeat `BEGIN`/`COMMIT`/etc.
	control_ran: bool,
}

impl Portal {
	fn estimated_size(&self) -> usize {
		let mut size = std::mem::size_of::<Self>()
			+ self.statement.capacity()
			+ self.result_formats.capacity() * std::mem::size_of::<i16>();
		if let Some(executed) = &self.executed {
			size += std::mem::size_of::<Executed>()
				+ executed.columns.capacity() * std::mem::size_of::<PgColumn>();
			size += executed.rows.iter().map(row_estimated_size).sum::<usize>();
		}
		size
	}
}

/// A portal's materialized result, drained across one or more Execute calls.
struct Executed {
	columns: Vec<PgColumn>,
	rows: VecDeque<Vec<Option<Value>>>,
	affected_rows: usize,
}

/// Flush the response buffer to the socket once it grows past this size, so
/// large result sets stream instead of accumulating a full wire copy.
const FLUSH_THRESHOLD: usize = 64 * 1024;

/// Deadline for a connection to complete startup and authentication.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum size of a message read before authentication completes (the
/// password message). Kept small so an unauthenticated peer cannot force a
/// large allocation.
const MAX_AUTH_MESSAGE_SIZE: usize = 4096;

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle(
	stream: BoxedIo,
	peer: SocketAddr,
	ds: Arc<Datastore>,
	ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	permit: Option<OwnedSemaphorePermit>,
	registry: Arc<BackendRegistry>,
	advisory_locks: Arc<AdvisoryLocks>,
	notify_broker: Arc<NotifyBroker>,
	pid: i32,
	secret: i32,
	acceptor: Option<Arc<TlsAcceptor>>,
	channel_binding: Option<Arc<[u8]>>,
	start: Start,
	authenticator: Option<Arc<dyn Authenticator>>,
	dialect: Dialect,
) {
	let cancel = CancelHandle::new();
	let terminate = CancellationToken::new();
	registry.insert(
		pid,
		BackendEntry {
			secret,
			cancel: cancel.clone(),
			terminate: terminate.clone(),
			auth: std::sync::Mutex::new(None),
		},
	);
	// Negotiate an optional TLS upgrade before the startup exchange. A
	// CancelRequest is fully handled here (it carries no post-handshake work).
	// Bound the whole negotiation (reads + TLS handshake) by the startup
	// deadline so an unauthenticated peer cannot hold a connection permit
	// open indefinitely (slow-loris).
	let negotiated = timeout(
		STARTUP_TIMEOUT,
		negotiate_tls(stream, acceptor.as_deref(), start, &registry, &shutdown),
	)
	.await;
	let Some((stream, prelude)) = negotiated.ok().flatten() else {
		registry.remove(&pid);
		return;
	};
	let (notify_tx, notify_rx) = mpsc::channel(notify::LISTENER_QUEUE);
	let mut conn = Connection {
		stream,
		secured: start == Start::Secured,
		channel_binding,
		prelude,
		peer,
		ds,
		ready,
		shutdown,
		terminate,
		session: Session::default(),
		base_session: None,
		txn_session_snapshot: None,
		txn_has_local_session_override: false,
		statements: HashMap::new(),
		sql_prepared: SqlPrepared::default(),
		portals: HashMap::new(),
		sql_cursors: HashMap::new(),
		cursors_declared: 0,
		prepared_bytes: 0,
		portal_bytes: 0,
		dialect,
		gucs: GucStore::new(),
		transaction: None,
		txn_after_commit: None,
		savepoints: Vec::new(),
		savepoint_sessions: Vec::new(),
		txn_temp_snapshot: None,
		savepoint_temps: Vec::new(),
		savepoint_notify: Vec::new(),
		savepoint_cursors: Vec::new(),
		savepoint_advisory: Vec::new(),
		savepoint_row_locks: Vec::new(),
		txn_failed: false,
		txn_lets: Vec::new(),
		txn_isolation: None,
		txn_read_only: false,
		txn_deferrable: false,
		txn_snapshot: false,
		txn_queried: false,
		cancel,
		registry: Arc::clone(&registry),
		pid,
		secret,
		advisory: AdvisorySession::new(advisory_locks, pid),
		notify_broker,
		notify_tx,
		notify_rx,
		pending_notifications: PendingNotifications::default(),
		pending_listens: PendingListens::default(),
		_permit: permit,
		authenticator,
	};
	if let Err(err) = conn.run().await {
		debug!(target: LOG, "postgres connection from {peer} ended: {err}");
	}
	// Roll back any transaction the client left open, drop session-scoped temporary tables,
	// release cluster advisory leases, then deregister.
	if let Some(tx) = conn.transaction.take() {
		let _ = tx.cancel().await;
	}
	// The cancelled transaction gives back the backing tables it dropped, so the registry it
	// began with names every table the cleanup must drop.
	if let Some(snap) = conn.txn_temp_snapshot.take() {
		conn.session.temp_tables.restore(snap);
	}
	// The client is gone, so a table whose cleanup failed has no one to report it to.
	let _ = conn.drop_all_temp_tables().await;
	conn.advisory.release_all().await;
	conn.notify_broker.unlisten_all(pid);
	registry.remove(&pid);
}

/// Handle the optional leading direct TLS ClientHello (`sslnegotiation=direct`),
/// `SSLRequest`/`GSSENCRequest`, and plaintext `CancelRequest`, upgrading to TLS
/// when an acceptor is configured and the client asks.
///
/// Returns the ready stream plus an optional already-read StartupMessage
/// (plaintext path); on the TLS path the message is read afresh over the
/// encrypted stream so the prelude is `None`. Returns `None` to close (a
/// CancelRequest, a declined-then-abandoned handshake, or an I/O error).
async fn negotiate_tls(
	mut tcp: BoxedIo,
	acceptor: Option<&TlsAcceptor>,
	start: Start,
	registry: &BackendRegistry,
	shutdown: &CancellationToken,
) -> Option<(PgStream, Option<Vec<u8>>)> {
	if start == Start::Secured {
		return Some((Either::Left(tcp), None));
	}
	if start == Start::Tls {
		// The SSLRequest was answered before this connection was handed over: the TLS handshake
		// is the next thing on the stream.
		let acceptor = acceptor?;
		return match acceptor.accept(tcp).await {
			Ok(tls) => Some((Either::Right(tls), None)),
			Err(err) => {
				debug!(target: LOG, "postgres TLS handshake failed: {err}");
				None
			}
		};
	}
	let mut first_packet = true;
	loop {
		let first = tokio::select! {
			biased;
			_ = shutdown.cancelled() => return None,
			b = tcp.read_u8() => b.ok()?,
		};
		// PostgreSQL 17+ `sslnegotiation=direct`: the client opens immediately with a TLS
		// ClientHello record (`0x16`) without sending `SSLRequest`.
		if first_packet && first == TLS_HANDSHAKE_RECORD {
			let acceptor = acceptor?;
			let prefixed: BoxedIo = Box::pin(PrefixedIo::new(first, tcp));
			return match acceptor.accept(prefixed).await {
				Ok(tls) => Some((Either::Right(tls), None)),
				Err(err) => {
					debug!(target: LOG, "postgres direct TLS handshake failed: {err}");
					None
				}
			};
		}
		first_packet = false;
		let mut rest = [0u8; 3];
		tokio::select! {
			biased;
			_ = shutdown.cancelled() => return None,
			res = tcp.read_exact(&mut rest) => res.ok()?,
		};
		let len = i32::from_be_bytes([first, rest[0], rest[1], rest[2]]);
		let payload = read_startup_payload(&mut tcp, len).await.ok().flatten()?;
		match msg::parse_startup(&payload) {
			Ok(StartupMessage::SslRequest) => match acceptor {
				Some(acceptor) => {
					tcp.write_all(b"S").await.ok()?;
					match acceptor.accept(tcp).await {
						Ok(tls) => return Some((Either::Right(tls), None)),
						Err(err) => {
							debug!(target: LOG, "postgres TLS handshake failed: {err}");
							return None;
						}
					}
				}
				None => tcp.write_all(b"N").await.ok()?,
			},
			// GSSAPI encryption is not supported; decline and await startup.
			Ok(StartupMessage::GssEncRequest) => tcp.write_all(b"N").await.ok()?,
			Ok(StartupMessage::CancelRequest {
				pid,
				secret,
			}) => {
				if let Some(entry) = registry.get(&pid)
					&& entry.secret == secret
				{
					entry.cancel.trip();
				}
				return None;
			}
			Ok(StartupMessage::Startup {
				..
			}) => return Some((Either::Left(tcp), Some(payload))),
			Err(_) => return None,
		}
	}
}

/// Validate an already-read startup-phase length prefix and read the remaining
/// payload. `Ok(None)` means the length was outside the accepted range; the
/// caller decides how to react (each startup reader handles the bad-length case
/// differently). Shared by all three startup-phase framing readers.
async fn read_startup_payload<R>(reader: &mut R, len: i32) -> Result<Option<Vec<u8>>>
where
	R: AsyncReadExt + Unpin,
{
	let len = usize::try_from(len).unwrap_or(0);
	if !(8..=msg::MAX_STARTUP_PACKET_SIZE).contains(&len) {
		return Ok(None);
	}
	let mut payload = vec![0u8; len - 4];
	reader.read_exact(&mut payload).await?;
	Ok(Some(payload))
}

/// Complete just enough of the handshake to tell an over-the-limit client the
/// server is full, then close. Runs without a connection permit.
#[cfg(feature = "listener")]
pub(super) async fn reject_overloaded(mut stream: TcpStream) {
	let _ = reject_overloaded_inner(&mut stream).await;
}

#[cfg(feature = "listener")]
async fn reject_overloaded_inner(stream: &mut TcpStream) -> Result<()> {
	// Answer SSL/GSS probes with 'N' until the startup packet arrives, so the
	// client reaches the point where an ErrorResponse is understood. A direct TLS
	// ClientHello (`0x16`) cannot read a plaintext ErrorResponse, so close cleanly.
	let mut first_packet = true;
	loop {
		let first = stream.read_u8().await?;
		if first_packet && first == TLS_HANDSHAKE_RECORD {
			return Ok(());
		}
		first_packet = false;
		let mut rest = [0u8; 3];
		stream.read_exact(&mut rest).await?;
		let len = i32::from_be_bytes([first, rest[0], rest[1], rest[2]]);
		let Some(payload) = read_startup_payload(stream, len).await? else {
			return Ok(());
		};
		match msg::parse_startup(&payload) {
			Ok(StartupMessage::SslRequest) | Ok(StartupMessage::GssEncRequest) => {
				let mut buf = BytesMut::new();
				msg::write_ssl_response(&mut buf, false);
				stream.write_all(&buf).await?;
			}
			_ => break,
		}
	}
	let mut buf = BytesMut::new();
	msg::write_error_response(&mut buf, &PgError::too_many_connections());
	stream.write_all(&buf).await?;
	stream.flush().await?;
	Ok(())
}

struct Connection {
	stream: PgStream,
	/// The stream is not TLS but the host that handed it over ended the client's TLS
	/// ([`Start::Secured`]).
	secured: bool,
	/// RFC 5929 `tls-server-end-point` channel-binding data for the listener's TLS leaf cert,
	/// when configured; enables `SCRAM-SHA-256-PLUS` over TLS.
	channel_binding: Option<Arc<[u8]>>,
	/// A StartupMessage packet already read during TLS negotiation (plaintext
	/// path), consumed on the first startup read.
	prelude: Option<Vec<u8>>,
	peer: SocketAddr,
	ds: Arc<Datastore>,
	ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	/// Cancelled by `pg_terminate_backend(pid)` to close this session with `57P01`.
	terminate: CancellationToken,
	session: Session,
	/// The baseline session identity established at connection / authentication time.
	base_session: Option<Session>,
	/// Session snapshot taken at transaction begin.
	txn_session_snapshot: Option<Session>,
	/// Whether a transaction-local session identity override is active.
	txn_has_local_session_override: bool,
	statements: HashMap<String, PreparedStatement>,
	sql_prepared: SqlPrepared,
	portals: HashMap<String, Portal>,
	/// SQL-level cursors opened via `DECLARE <name> CURSOR FOR <query>`.
	sql_cursors: HashMap<String, SqlCursor>,
	/// How many SQL-level cursors the connection has declared, which numbers each cursor
	/// ([`SqlCursor::declared`]).
	cursors_declared: u64,
	prepared_bytes: usize,
	portal_bytes: usize,
	/// The query language this connection speaks. Chosen at startup via
	/// `options=-c dialect=...` and switchable in-session with `SET dialect`.
	/// Only ever assigned through [`Connection::select_dialect`], which applies
	/// the per-dialect capability gate.
	dialect: Dialect,
	/// grand unified configuration (GUC) parameter store for this session.
	gucs: GucStore,
	/// The active interactive transaction opened by a standalone `BEGIN`.
	transaction: Option<Arc<Transaction>>,
	/// After-commit waits queued by deferred index builds inside `transaction`,
	/// awaited immediately once `COMMIT` finishes.
	txn_after_commit: Option<AfterCommitWaits>,
	/// Active savepoint stack for the current transaction.
	savepoints: Vec<String>,
	/// Savepoint snapshots of the session: stack of `(savepoint_name,
	/// session_snapshot, number of captured LETs)`.
	savepoint_sessions: Vec<(String, Session, usize)>,
	/// Snapshot of session temporary tables taken at `BEGIN` so `ROLLBACK` restores the map.
	txn_temp_snapshot: Option<HashMap<String, TempTableEntry>>,
	/// Per-savepoint snapshots of session temporary tables.
	savepoint_temps: Vec<(String, HashMap<String, TempTableEntry>)>,
	/// Per-savepoint lengths of `pending_listens` and `pending_notifications`: a rollback to the
	/// savepoint drops the `LISTEN`, `UNLISTEN` and `NOTIFY` commands run after it.
	savepoint_notify: Vec<(String, usize, usize)>,
	/// Per-savepoint `cursors_declared`: a rollback to the savepoint closes the cursors declared
	/// after it, as in PostgreSQL. A cursor's position and a `CLOSE` are not rolled back.
	savepoint_cursors: Vec<(String, u64)>,
	/// Per-savepoint transaction-level advisory lock counts: a rollback to the savepoint
	/// releases the transaction-level advisory locks taken after it, as in PostgreSQL.
	savepoint_advisory: Vec<(String, XactHolds)>,
	/// Per-savepoint row-lock marks: a rollback to the savepoint releases the row locks taken
	/// after it, as in PostgreSQL.
	savepoint_row_locks: Vec<(String, u64)>,
	/// Set when a statement fails inside an interactive transaction; further
	/// queries are refused (SQLSTATE 25P02) until `COMMIT`/`ROLLBACK`.
	txn_failed: bool,
	/// Values of the top-level `LET` statements that succeeded inside the open
	/// interactive transaction, in execution order. They are applied to the
	/// session variables when the transaction commits and discarded when it
	/// ends any other way.
	txn_lets: Vec<(String, Value)>,
	/// The isolation level the open interactive transaction began with, `None` for the
	/// datastore's default, and whether it is read-only.
	txn_isolation: Option<RequestedIsolation>,
	txn_read_only: bool,
	/// Whether the open interactive transaction is `DEFERRABLE`, which `transaction_deferrable`
	/// reports. It is only recorded: the datastore holds no wait for a snapshot that cannot fail
	/// serialization, which is all the mode asks of a serializable read-only transaction.
	txn_deferrable: bool,
	/// Whether the open interactive transaction has taken its snapshot, which a statement does
	/// when [`Snapshot`] says it does and every statement that reaches the datastore does. Once
	/// it has, `SET TRANSACTION` may no longer change the isolation level, return to read-write
	/// or set `DEFERRABLE`, as in PostgreSQL. Written only by [`Connection::note_snapshot`] and
	/// [`Connection::note_engine_use`], and by `BEGIN`.
	txn_snapshot: bool,
	/// Whether the datastore transaction `BEGIN` opened has run a statement. `SET TRANSACTION`
	/// replaces that transaction to change how it runs, which it cannot do after a statement
	/// without losing what the statement did. Written only by [`Connection::note_engine_use`]
	/// and by `BEGIN`.
	txn_queried: bool,
	/// Cancellation handle for the in-flight query, tripped by a matching
	/// CancelRequest on a side connection.
	cancel: CancelHandle,
	/// Shared pid -> backend control map, consulted for CancelRequest,
	/// `pg_cancel_backend`, and `pg_terminate_backend`.
	registry: Arc<BackendRegistry>,
	pid: i32,
	secret: i32,
	/// The advisory locks this connection holds, released when it ends.
	advisory: AdvisorySession,
	/// Shared `LISTEN`/`NOTIFY` broker across connections.
	notify_broker: Arc<NotifyBroker>,
	notify_tx: mpsc::Sender<Notification>,
	notify_rx: mpsc::Receiver<Notification>,
	/// Notifications queued inside an active transaction, dispatched on `COMMIT`.
	pending_notifications: PendingNotifications,
	/// The `LISTEN` and `UNLISTEN` actions run inside the active transaction, in order, applied
	/// to the broker on `COMMIT` and dropped when the transaction ends any other way.
	pending_listens: PendingListens,
	/// Held for the connection's lifetime to bound concurrent connections.
	_permit: Option<OwnedSemaphorePermit>,
	/// Judges credentials in place of the datastore's own users; `None` uses the datastore.
	authenticator: Option<Arc<dyn Authenticator>>,
}

impl Connection {
	async fn run(&mut self) -> Result<()> {
		// Bound the pre-command phase so an idle or slow-loris client cannot
		// hold a connection (and its resources) open indefinitely before
		// authenticating.
		let authed = match timeout(STARTUP_TIMEOUT, self.startup_and_auth()).await {
			Ok(res) => res?,
			Err(_) => {
				let _ = self.report(&PgError::auth_timeout()).await;
				return Ok(());
			}
		};
		if !authed {
			return Ok(());
		}
		self.command_loop().await
	}

	async fn startup_and_auth(&mut self) -> Result<bool> {
		let Some(params) = self.startup().await? else {
			return Ok(false);
		};
		self.authenticate(params).await
	}

	/// Read and process the StartupMessage (TLS/SSL/Cancel were handled during
	/// negotiation). Returns the startup parameters, or `None` to close.
	async fn startup(&mut self) -> Result<Option<Vec<(String, String)>>> {
		// The plaintext path already read the StartupMessage during
		// negotiation; the TLS path reads it fresh over the encrypted stream.
		let payload = match self.prelude.take() {
			Some(payload) => payload,
			None => match self.read_startup_packet().await? {
				Some(payload) => payload,
				None => return Ok(None),
			},
		};
		match msg::parse_startup(&payload) {
			Ok(StartupMessage::Startup {
				version,
				params,
			}) => {
				let major = version >> 16;
				let minor = version & 0xffff;
				if major != 3 {
					self.report(
						&PgError::protocol(format!(
							"unsupported protocol version {major}.{minor} (only 3.x is supported)"
						))
						.fatal(),
					)
					.await?;
					return Ok(None);
				}
				// A 3.x client newer than 3.0 (or one that sent `_pq_.*`
				// protocol options) must be told exactly which version and
				// options this server supports before proceeding.
				if minor > 0 || params.iter().any(|(k, _)| k.starts_with("_pq_.")) {
					let unsupported: Vec<String> = params
						.iter()
						.filter(|(k, _)| k.starts_with("_pq_."))
						.map(|(k, _)| k.clone())
						.collect();
					let mut buf = BytesMut::new();
					msg::write_negotiate_protocol_version(&mut buf, &unsupported);
					self.stream.write_all(&buf).await?;
				}
				Ok(Some(params))
			}
			// Encrypted CancelRequest (PostgreSQL 17+ sends CancelRequest over a TLS
			// connection, either after SSLRequest or direct TLS, as well as Start::Secured).
			Ok(StartupMessage::CancelRequest {
				pid,
				secret,
			}) => {
				if let Some(entry) = self.registry.get(&pid)
					&& entry.secret == secret
				{
					entry.cancel.trip();
				}
				Ok(None)
			}
			// A second SSL/GSS request here is a protocol violation.
			Ok(_) => {
				self.report(&PgError::protocol("unexpected request during startup").fatal())
					.await?;
				Ok(None)
			}
			Err(err) => {
				self.report(&err).await?;
				Ok(None)
			}
		}
	}

	/// Authenticate the connection, returning `false` when it must close.
	async fn authenticate(&mut self, params: Vec<(String, String)>) -> Result<bool> {
		if !self.ds.allows_http_route(&RouteTarget::Postgres) {
			warn!(
				target: LOG,
				"Capabilities denied postgres connection attempt from {}", self.peer
			);
			self.report(
				&PgError::insufficient_privilege(
					"Forbidden: the postgres protocol is not allowed on this server",
				)
				.fatal(),
			)
			.await?;
			return Ok(false);
		}
		if !self.ready.load(Ordering::SeqCst) {
			self.report(&PgError::cannot_connect_now("the database system is starting up").fatal())
				.await?;
			return Ok(false);
		}
		let mut user = None;
		let mut database = None;
		let mut options = None;
		let mut startup_gucs: Vec<(String, String)> = Vec::new();
		for (key, value) in params {
			match key.as_str() {
				"user" => user = Some(value),
				"database" => database = Some(value),
				"options" => options = Some(value),
				"replication" => {
					self.report(
						&PgError::feature_not_supported("replication is not supported").fatal(),
					)
					.await?;
					return Ok(false);
				}
				_ if !key.starts_with("_pq_.") => {
					startup_gucs.push((key, value));
				}
				_ => {}
			}
		}

		let Some(user) = user else {
			self.report(&PgError::protocol("no user specified in startup packet").fatal()).await?;
			return Ok(false);
		};
		// Apply a connect-time `options=-c dialect=...` selection. A dialect the
		// deployment denies closes the connection rather than leaving it in
		// SurrealQL, which would answer the client's queries with parse errors
		// instead of the reason they were refused.
		if let Some(options) = options.as_deref()
			&& let Some(dialect) = dialect_from_options(options)
			&& let Err(err) = self.select_dialect(dialect)
		{
			self.report(&err.fatal()).await?;
			return Ok(false);
		}
		let namespace = options.as_deref().and_then(|options| option_setting(options, "namespace"));
		let (ns, db) = match parse_database_param(&user, database.as_deref(), namespace) {
			Ok(selection) => selection,
			Err(err) => {
				self.report(&err.fatal()).await?;
				return Ok(false);
			}
		};
		self.session = Session::default();
		self.session.ip = Some(self.peer.ip().to_string());
		self.session.id = Some(uuid::Uuid::new_v4());
		if !self.ds.is_auth_enabled() && self.authenticator.is_none() {
			self.session.au =
				Arc::new(Auth::new(Actor::new(user.clone(), vec![Role::Owner], Level::Root)));
		}
		if self.ds.is_auth_enabled() || self.authenticator.is_some() {
			// Prefer SASL/SCRAM-SHA-256 when the target user has SCRAM verifier
			// material; fall back to cleartext-password (over TLS) for users
			// that only carry a legacy Argon2 hash.
			// An external authenticator holds no SCRAM verifier, so the password is asked for in
			// cleartext, over TLS only.
			let scram: Result<Option<ScramAuth>> = if self.authenticator.is_some() {
				Ok(None)
			} else {
				verify::scram_lookup(&self.ds, &user, ns.as_deref(), db.as_deref()).await
			};
			let scram = match scram {
				Ok(scram) => scram,
				Err(err) => {
					// A lookup failure is not disclosed to the client; it is
					// reported as a generic authentication failure.
					debug!(target: LOG, "postgres SCRAM lookup failed for user '{user}': {err}");
					self.report(&auth_failed(&user)).await?;
					return Ok(false);
				}
			};
			let authenticated = match scram {
				Some(scram) => self.authenticate_scram(&user, &scram).await?,
				None => {
					if self.is_tls()
						|| (self.authenticator.is_none() && self.peer.ip().is_loopback())
					{
						self.authenticate_cleartext(&user, ns.as_deref(), db.as_deref()).await?
					} else if self.authenticator.is_some() {
						// A cleartext password is never solicited outside TLS.
						self.report(&auth_failed(&user)).await?;
						false
					} else {
						self.authenticate_scram_mock(&user).await?
					}
				}
			};
			if !authenticated {
				return Ok(false);
			}
		}
		// Enforce the query-capability gate BEFORE selecting the namespace and
		// database: `process_use` can materialize a namespace/database as a
		// side effect, so a caller that is not permitted to query must never
		// reach it.
		if !self.ds.allows_query_by_subject(self.session.au.as_ref()) {
			self.report(
				&PgError::insufficient_privilege(
					"Forbidden: this user is not allowed to query the database",
				)
				.fatal(),
			)
			.await?;
			return Ok(false);
		}
		let target_ns = ns.clone().or_else(|| self.session.ns.clone());
		let target_db = db.clone().or_else(|| self.session.db.clone());
		if let (Some(ns_name), Some(db_name)) = (target_ns.as_deref(), target_db.as_deref()) {
			let tx = self
				.ds
				.transaction(TransactionType::Read)
				.await
				.map_err(|err| PgError::internal(err.to_string()))?;
			let exists = tx
				.get_db_by_name(ns_name, db_name, None)
				.await
				.map_err(|err| PgError::internal(err.to_string()))?
				.is_some();
			let can_materialize = self
				.ds
				.should_materialize_db_on_use(&tx, &self.session.au, ns_name, db_name)
				.await
				.unwrap_or(false);
			let _ = tx.cancel().await;
			if !exists && !can_materialize {
				self.report(
					&PgError::invalid_catalog_name(format!(
						"database \"{db_name}\" does not exist"
					))
					.fatal(),
				)
				.await?;
				return Ok(false);
			}
		}
		if ns.is_some() || db.is_some() {
			// Select (and, when authorized, materialize) the namespace and
			// database exactly as a `USE` statement would.
			if let Err(err) =
				self.ds.process_use(None, &mut self.session, ns.clone(), db.clone()).await
			{
				self.report(&PgError::from(&err).fatal()).await?;
				return Ok(false);
			}
		}
		self.gucs.set_initial_session_authorization(&user);
		// The identity the connection authenticated as, before any startup parameter narrows
		// it: `RESET ROLE`, `RESET ALL` and `DISCARD ALL` return to it.
		self.base_session = Some(self.session.clone());
		for (key, value) in startup_gucs {
			if let Err(err) = self.apply_startup_setting(&key, &value) {
				self.report(&err.fatal()).await?;
				return Ok(false);
			}
		}
		self.sync_session_vars();
		if let Some(entry) = self.registry.get(&self.pid)
			&& let Ok(mut slot) = entry.auth.lock()
		{
			*slot = self.base_session.as_ref().map(|base| Arc::clone(&base.au));
		}
		let mut buf = BytesMut::new();
		msg::write_authentication_ok(&mut buf);
		for (key, value) in self.gucs.startup_status_params() {
			msg::write_parameter_status(&mut buf, key, value);
		}
		msg::write_backend_key_data(&mut buf, self.pid, self.secret);
		msg::write_ready_for_query(&mut buf, b'I');
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		debug!(target: LOG, "postgres connection established from {} for user '{user}'", self.peer);
		Ok(true)
	}

	/// Verify credentials against the levels the `database` startup parameter
	/// makes possible, most specific first: database, then namespace, then
	/// root. The Postgres startup message has no separate "authentication
	/// level" field (unlike the HTTP auth headers), so a database-scoped
	/// connection string must still let namespace and root users in.
	async fn verify_credentials(
		&mut self,
		user: &str,
		pass: &str,
		ns: Option<&str>,
		db: Option<&str>,
	) -> bool {
		let clean_session = self.session.clone();
		if let Some(authenticator) = self.authenticator.clone() {
			let request = AuthRequest {
				user,
				password: pass,
				namespace: ns,
				database: db,
			};
			return match authenticator.authenticate(&clean_session, request).await {
				Some(session) => {
					self.session = session;
					true
				}
				None => {
					debug!(target: LOG, "postgres authentication failed for user '{user}'");
					false
				}
			};
		}
		if let (Some(ns), Some(db)) = (ns, db) {
			let mut sess = clean_session.clone();
			if basic(&self.ds, &mut sess, user, pass, Some(ns), Some(db)).await.is_ok() {
				self.session = sess;
				return true;
			}
		}
		if let Some(ns) = ns {
			let mut sess = clean_session.clone();
			if basic(&self.ds, &mut sess, user, pass, Some(ns), None).await.is_ok() {
				self.session = sess;
				return true;
			}
		}
		let mut sess = clean_session.clone();
		if basic(&self.ds, &mut sess, user, pass, None, None).await.is_ok() {
			self.session = sess;
			return true;
		}
		// Password-as-JWT through verify::token so record-access sessions can exist on the wire
		// (P-02 / D6)
		let mut sess = clean_session.clone();
		if verify::token(&self.ds, &mut sess, pass).await.is_ok() {
			self.session = sess;
			return true;
		}
		let mut sess = clean_session.clone();
		if verify::token(&self.ds, &mut sess, user).await.is_ok() {
			self.session = sess;
			return true;
		}
		debug!(target: LOG, "postgres authentication failed for user '{user}'");
		false
	}

	/// Cleartext-password authentication: request a password, then verify it
	/// against the credential levels the connection permits. Returns whether
	/// the client authenticated; on failure it has already reported the error.
	async fn authenticate_cleartext(
		&mut self,
		user: &str,
		ns: Option<&str>,
		db: Option<&str>,
	) -> Result<bool> {
		// Never ask for a cleartext password over an unencrypted connection (except loopback for
		// local dev/testing). Report the standard generic authentication failure to avoid user
		// enumeration.
		if !self.is_tls() && (self.authenticator.is_some() || !self.peer.ip().is_loopback()) {
			self.report(&auth_failed(user)).await?;
			return Ok(false);
		}
		let mut buf = BytesMut::new();
		msg::write_authentication_cleartext_password(&mut buf);
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		// A password message is tiny; cap it well below the regular message
		// ceiling so an unauthenticated peer cannot force a large allocation.
		let Some((tag, payload)) = self.read_message(MAX_AUTH_MESSAGE_SIZE).await? else {
			return Ok(false);
		};
		let Frontend::Password(pass) = msg::parse_frontend(tag, &payload)? else {
			self.report(&PgError::protocol("expected a password message").fatal()).await?;
			return Ok(false);
		};
		if !self.verify_credentials(user, &pass, ns, db).await {
			self.report(&auth_failed(user)).await?;
			return Ok(false);
		}
		Ok(true)
	}

	/// Run a SCRAM-SHA-256 (or SCRAM-SHA-256-PLUS over TLS) SASL exchange against
	/// the user's resolved verifier. The two client messages both arrive on the
	/// frontend `p` tag: a SASLInitialResponse (mechanism + client-first) then a
	/// SASLResponse (the bare client-final). On success the session is established
	/// from the resolved user and level.
	async fn authenticate_scram(&mut self, user: &str, scram: &ScramAuth) -> Result<bool> {
		let cb = self.is_tls().then(|| self.channel_binding.clone()).flatten();
		let mut buf = BytesMut::new();
		if cb.is_some() {
			msg::write_authentication_sasl(&mut buf, &[sasl::MECHANISM_PLUS, sasl::MECHANISM]);
		} else {
			msg::write_authentication_sasl(&mut buf, &[sasl::MECHANISM]);
		}
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		// Client-first, carried in a SASLInitialResponse.
		let Some((tag, payload)) = self.read_message(MAX_AUTH_MESSAGE_SIZE).await? else {
			return Ok(false);
		};
		if tag != b'p' {
			self.report(&PgError::protocol("expected a SASL response message").fatal()).await?;
			return Ok(false);
		}
		let (mechanism, client_first) = match msg::parse_sasl_initial(&payload) {
			Ok(parsed) => parsed,
			Err(err) => {
				self.report(&err.fatal()).await?;
				return Ok(false);
			}
		};
		let used_plus = if mechanism == sasl::MECHANISM_PLUS && cb.is_some() {
			true
		} else if mechanism == sasl::MECHANISM {
			false
		} else {
			self.report(
				&PgError::protocol(format!("unsupported SASL mechanism \"{mechanism}\"")).fatal(),
			)
			.await?;
			return Ok(false);
		};
		let (exchange, server_first) = match sasl::ScramExchange::start(
			&client_first,
			scram.salt(),
			scram.iterations(),
			cb.as_deref(),
			used_plus,
		) {
			Ok(started) => started,
			Err(err) => {
				self.report(&err.fatal()).await?;
				return Ok(false);
			}
		};
		let mut buf = BytesMut::new();
		msg::write_authentication_sasl_continue(&mut buf, server_first.as_bytes());
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		// Client-final, carried in a SASLResponse (its whole payload is the
		// SCRAM client-final message).
		let Some((tag, payload)) = self.read_message(MAX_AUTH_MESSAGE_SIZE).await? else {
			return Ok(false);
		};
		if tag != b'p' {
			self.report(&PgError::protocol("expected a SASL response message").fatal()).await?;
			return Ok(false);
		}
		let server_final = match exchange.finish(&payload, scram) {
			Ok(final_message) => final_message,
			Err(_) => {
				self.report(&auth_failed(user)).await?;
				return Ok(false);
			}
		};
		let mut buf = BytesMut::new();
		msg::write_authentication_sasl_final(&mut buf, server_final.as_bytes());
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		// The client proof verified, so establish the session for the resolved
		// user and level.
		if let Err(err) = scram.apply(&mut self.session) {
			self.report(&PgError::internal(err.to_string()).fatal()).await?;
			return Ok(false);
		}
		Ok(true)
	}

	/// Run a mock SCRAM exchange for unknown users over unencrypted connections,
	/// ensuring unknown and known-bad users are indistinguishable.
	async fn authenticate_scram_mock(&mut self, user: &str) -> Result<bool> {
		let cb = self.is_tls().then(|| self.channel_binding.clone()).flatten();
		let mut buf = BytesMut::new();
		if cb.is_some() {
			msg::write_authentication_sasl(&mut buf, &[sasl::MECHANISM_PLUS, sasl::MECHANISM]);
		} else {
			msg::write_authentication_sasl(&mut buf, &[sasl::MECHANISM]);
		}
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		let Some((tag, payload)) = self.read_message(MAX_AUTH_MESSAGE_SIZE).await? else {
			return Ok(false);
		};
		if tag != b'p' {
			self.report(&PgError::protocol("expected a SASL response message").fatal()).await?;
			return Ok(false);
		}
		let (mechanism, client_first) = match msg::parse_sasl_initial(&payload) {
			Ok(parsed) => parsed,
			Err(err) => {
				self.report(&err.fatal()).await?;
				return Ok(false);
			}
		};
		let used_plus = if mechanism == sasl::MECHANISM_PLUS && cb.is_some() {
			true
		} else if mechanism == sasl::MECHANISM {
			false
		} else {
			self.report(
				&PgError::protocol(format!("unsupported SASL mechanism \"{mechanism}\"")).fatal(),
			)
			.await?;
			return Ok(false);
		};
		use sha2::{Digest, Sha256};
		let mut hasher = Sha256::new();
		hasher.update(b"mock_salt_pgwire:");
		hasher.update(user.as_bytes());
		let mock_salt = &hasher.finalize()[..16];

		let (_exchange, server_first) = match sasl::ScramExchange::start(
			&client_first,
			mock_salt,
			4096,
			cb.as_deref(),
			used_plus,
		) {
			Ok(started) => started,
			Err(err) => {
				self.report(&err.fatal()).await?;
				return Ok(false);
			}
		};
		let mut buf = BytesMut::new();
		msg::write_authentication_sasl_continue(&mut buf, server_first.as_bytes());
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;

		let Some((tag, _payload)) = self.read_message(MAX_AUTH_MESSAGE_SIZE).await? else {
			return Ok(false);
		};
		if tag != b'p' {
			self.report(&PgError::protocol("expected a SASL response message").fatal()).await?;
			return Ok(false);
		}
		self.report(&auth_failed(user)).await?;
		Ok(false)
	}

	/// The message loop of an established connection.
	///
	/// Simple queries run in the loop. Each extended-protocol message and each message that ends
	/// the connection is handled by a function of its own, awaited through [`OutOfLine`], so the
	/// loop compiles to a small dispatcher and a connection compiles only the handlers its
	/// messages reach.
	async fn command_loop(&mut self) -> Result<()> {
		// Backend replies to extended-protocol messages accumulate here and are
		// flushed on Sync (with a trailing ReadyForQuery) or Flush.
		let mut out = BytesMut::new();
		// Once an extended-protocol message errors, later Parse/Bind/Describe/
		// Execute/Close are ignored until the next Sync (Postgres semantics).
		let mut skip_until_sync = false;
		loop {
			let Some((tag, payload)) = (if out.is_empty() {
				self.read_message_idle(msg::MAX_MESSAGE_SIZE).await?
			} else {
				self.read_message(msg::MAX_MESSAGE_SIZE).await?
			}) else {
				return Ok(());
			};
			let message = match msg::parse_frontend(tag, &payload) {
				Ok(message) => message,
				Err(err) => {
					msg::write_error_response(&mut out, &err);
					skip_until_sync = true;
					continue;
				}
			};
			match message {
				Frontend::Query(sql) => {
					self.flush(&mut out).await?;
					skip_until_sync = false;
					self.simple_query(&sql).await?;
				}
				Frontend::Parse {
					name,
					query,
					param_types,
				} => {
					if skip_until_sync {
						continue;
					}
					OutOfLine::new(self.extended_parse(
						name,
						query,
						param_types,
						&mut out,
						&mut skip_until_sync,
					))
					.await;
				}
				Frontend::Bind {
					portal,
					statement,
					param_formats,
					params,
					result_formats,
				} => {
					if skip_until_sync {
						continue;
					}
					self.extended_bind(
						portal,
						statement,
						&param_formats,
						&params,
						result_formats,
						&mut out,
						&mut skip_until_sync,
					);
				}
				Frontend::Describe {
					target,
					name,
				} => {
					if skip_until_sync {
						continue;
					}
					OutOfLine::new(self.extended_describe(
						target,
						name,
						&mut out,
						&mut skip_until_sync,
					))
					.await;
				}
				Frontend::Execute {
					portal,
					max_rows,
				} => {
					if skip_until_sync {
						continue;
					}
					OutOfLine::new(self.extended_execute(
						portal,
						max_rows,
						&mut out,
						&mut skip_until_sync,
					))
					.await?;
				}
				Frontend::Close {
					target,
					name,
				} => {
					if skip_until_sync {
						continue;
					}
					self.handle_close(target, &name, &mut out);
				}
				Frontend::Sync => {
					skip_until_sync = false;
					// Portals survive Sync inside an active transaction.
					// At the end of an implicit transaction (no active transaction),
					// portals are cleared.
					if self.transaction.is_none() {
						self.portals.clear();
						self.portal_bytes = 0;
					}
					self.drain_notifications(&mut out);
					let status = self.ready_status();
					msg::write_ready_for_query(&mut out, status);
					self.flush(&mut out).await?;
				}
				Frontend::Flush => self.flush(&mut out).await?,
				Frontend::Terminate => return Ok(()),
				Frontend::FunctionCall => {
					if skip_until_sync {
						continue;
					}
					msg::write_error_response(
						&mut out,
						&PgError::feature_not_supported("FunctionCall is not supported"),
					);
					skip_until_sync = true;
				}
				Frontend::Password(_) => {
					OutOfLine::new(
						self.report_fatal(PgError::protocol("unexpected password message")),
					)
					.await?;
					return Ok(());
				}
				Frontend::CopyData(_) | Frontend::CopyDone | Frontend::CopyFail(_) => {
					OutOfLine::new(self.report_fatal(PgError::protocol(
						"unexpected copy message outside of copy mode",
					)))
					.await?;
					return Ok(());
				}
				Frontend::Unknown(tag) => {
					OutOfLine::new(self.report_fatal(PgError::protocol(format!(
						"unexpected message type '{}'",
						char::from(tag)
					))))
					.await?;
					return Ok(());
				}
			}
		}
	}

	/// Handles a Parse message: runs the aborted-transaction guard, then prepares the statement.
	/// A failure is written to `out` and sets `skip_until_sync`.
	async fn extended_parse(
		&mut self,
		name: String,
		query: String,
		param_types: Vec<i32>,
		out: &mut BytesMut,
		skip_until_sync: &mut bool,
	) {
		// Transaction-control statements (BEGIN/COMMIT/ROLLBACK) run
		// even in a failed transaction so the client can end the block
		// over the extended protocol, matching the simple-query path.
		if self.transaction_control(&query).is_none()
			&& let Some(err) = self.aborted_txn_guard()
		{
			msg::write_error_response(out, &err);
			*skip_until_sync = true;
			return;
		}
		if let Err(err) = self.handle_parse(name, &query, param_types, out).await {
			self.note_extended_error(&err, out);
			*skip_until_sync = true;
		}
	}

	/// Handles a Bind message: runs the aborted-transaction guard, then binds the portal. A
	/// failure is written to `out` and sets `skip_until_sync`.
	#[inline(never)]
	#[allow(clippy::too_many_arguments)]
	fn extended_bind(
		&mut self,
		portal: String,
		statement: String,
		param_formats: &[i16],
		params: &[Option<Vec<u8>>],
		result_formats: Vec<i16>,
		out: &mut BytesMut,
		skip_until_sync: &mut bool,
	) {
		if !self.statement_is_txn_control(&statement)
			&& let Some(err) = self.aborted_txn_guard()
		{
			msg::write_error_response(out, &err);
			*skip_until_sync = true;
			return;
		}
		if let Err(err) =
			self.handle_bind(portal, statement, param_formats, params, result_formats, out)
		{
			self.note_extended_error(&err, out);
			*skip_until_sync = true;
		}
	}

	/// Handles a Describe message: runs the aborted-transaction guard, then describes the
	/// statement or portal. A failure is written to `out` and sets `skip_until_sync`.
	async fn extended_describe(
		&mut self,
		target: DescribeTarget,
		name: String,
		out: &mut BytesMut,
		skip_until_sync: &mut bool,
	) {
		let is_txn_control = match target {
			DescribeTarget::Statement => self.statement_is_txn_control(&name),
			DescribeTarget::Portal => self.portal_is_txn_control(&name),
		};
		if !is_txn_control && let Some(err) = self.aborted_txn_guard() {
			msg::write_error_response(out, &err);
			*skip_until_sync = true;
			return;
		}
		if let Err(err) = self.handle_describe(target, &name, out).await {
			self.note_extended_error(&err, out);
			*skip_until_sync = true;
		}
	}

	/// Handles an Execute message: runs the aborted-transaction guard, then executes the portal.
	/// A statement failure is written to `out` and sets `skip_until_sync`; an error of the
	/// connection itself is returned.
	async fn extended_execute(
		&mut self,
		portal: String,
		max_rows: i32,
		out: &mut BytesMut,
		skip_until_sync: &mut bool,
	) -> Result<()> {
		if !self.portal_is_txn_control(&portal)
			&& let Some(err) = self.aborted_txn_guard()
		{
			msg::write_error_response(out, &err);
			*skip_until_sync = true;
			return Ok(());
		}
		if let Err(err) = self.handle_execute(&portal, max_rows, out).await? {
			self.note_extended_error(&err, out);
			*skip_until_sync = true;
		}
		Ok(())
	}

	/// Reports `err` to the client as fatal, for a message that is invalid in command mode.
	async fn report_fatal(&mut self, err: PgError) -> Result<()> {
		self.report(&err.fatal()).await
	}

	/// Write and drain the pending backend buffer to the socket.
	async fn flush(&mut self, out: &mut BytesMut) -> Result<()> {
		if !out.is_empty() {
			self.stream.write_all(out).await?;
			out.clear();
		}
		self.stream.flush().await?;
		Ok(())
	}

	fn insert_statement(&mut self, name: String, stmt: PreparedStatement) -> Result<(), PgError> {
		let size = stmt.estimated_size();
		let old_size = self.statements.get(&name).map(|s| s.estimated_size()).unwrap_or(0);
		let new_total = (self.prepared_bytes + size).saturating_sub(old_size);
		if new_total > MAX_PREPARED_BYTES {
			return Err(PgError::too_many_prepared("prepared statement cache byte limit exceeded"));
		}
		self.prepared_bytes = new_total;
		global_metrics().record_prepared_stmt(size);
		if old_size > 0 {
			global_metrics().record_closed_stmt(old_size);
		}
		self.statements.insert(name, stmt);
		Ok(())
	}

	fn remove_statement(&mut self, name: &str) -> Option<PreparedStatement> {
		if let Some(stmt) = self.statements.remove(name) {
			let size = stmt.estimated_size();
			self.prepared_bytes = self.prepared_bytes.saturating_sub(size);
			global_metrics().record_closed_stmt(size);
			Some(stmt)
		} else {
			None
		}
	}

	/// The memory the connection's SQL cursors hold. It shares [`MAX_PORTAL_BYTES`] with the
	/// portals, so neither kind of result can be held past it.
	fn cursor_bytes(&self) -> usize {
		self.sql_cursors.values().map(SqlCursor::estimated_size).sum()
	}

	fn insert_portal(&mut self, name: String, portal: Portal) -> Result<(), PgError> {
		let size = portal.estimated_size();
		let old_size = self.portals.get(&name).map(|p| p.estimated_size()).unwrap_or(0);
		let new_total = (self.portal_bytes + size).saturating_sub(old_size);
		if new_total.saturating_add(self.cursor_bytes()) > MAX_PORTAL_BYTES {
			return Err(PgError::too_many_prepared("portal memory limit exceeded"));
		}
		self.portal_bytes = new_total;
		self.portals.insert(name, portal);
		Ok(())
	}

	fn remove_portal(&mut self, name: &str) -> Option<Portal> {
		if let Some(portal) = self.portals.remove(name) {
			let size = portal.estimated_size();
			self.portal_bytes = self.portal_bytes.saturating_sub(size);
			Some(portal)
		} else {
			None
		}
	}

	/// Clear all SQL-level and extended-protocol prepared statements and portals on this
	/// connection, releasing their memory accounting and metrics.
	fn clear_all_prepared_statements(&mut self) {
		self.sql_prepared.deallocate_all();
		for (_, stmt) in self.statements.drain() {
			global_metrics().record_closed_stmt(stmt.estimated_size());
		}
		self.prepared_bytes = 0;
		self.portals.clear();
		self.portal_bytes = 0;
	}

	/// Bind `select` as PostgreSQL analyses it: against the types the catalog declares for the
	/// columns it reads and the client declares, as `declared`, for its parameters. Every analysis
	/// of a SELECT on this connection goes through here, and the analysis of a write through
	/// [`Self::describe_pgsql_write`], so the declared types reach all of them.
	async fn analyse_pgsql_select(
		&self,
		select: &SelectStmt,
		declared: &[i32],
	) -> Result<(MemoryCatalog, Result<BoundSelect, PlanError>), PgError> {
		let mut rewritten = select.clone();
		rewrite_pgsql_select_for_describe(&mut rewritten, &self.session)
			.map_err(|err| PgError::from(&err))?;
		let catalog = self
			.ds
			.pgsql_catalog(&self.session, self.transaction.as_ref(), &rewritten)
			.await
			.map_err(|err| PgError::from(&err))?
			.with_parameter_types(declared);
		let bound = bind_top_select(&rewritten, &catalog, &DialectPolicy::postgres());
		Ok((catalog, bound))
	}

	/// Analyse the SELECT a statement carries that its own analysis does not read, as PostgreSQL
	/// does when it analyses the statement: the source of an `INSERT`, the statement an `EXPLAIN`
	/// explains, the query of a `COPY` and of a `CREATE VIEW`. A statement that carries none is
	/// `None`.
	async fn analyse_carried_select(
		&self,
		statement: &PgStatement,
		declared: &[i32],
	) -> Result<Option<(MemoryCatalog, Result<BoundSelect, PlanError>)>, PgError> {
		let select: Option<&SelectStmt> = if let PgStatement::Insert(insert) = statement {
			insert.query.as_deref()
		} else if let PgStatement::Explain(explain) = statement
			&& let PgStatement::Select(select) = explain.statement.as_ref()
		{
			Some(select)
		} else if let PgStatement::Copy(copy) = statement
			&& let CopyTarget::Query(query) = &copy.target
		{
			Some(query.as_ref())
		} else if let PgStatement::CreateView(view) = statement {
			Some(view.query.as_ref())
		} else {
			None
		};
		match select {
			Some(select) => self.analyse_pgsql_select(select, declared).await.map(Some),
			None => Ok(None),
		}
	}

	/// Refuse the SELECT a statement carries when an operator in it has no overload for its
	/// operands; any other failure is left to the statement's execution, which reports it.
	async fn check_pgsql_operators(
		&self,
		statement: &PgStatement,
		declared: &[i32],
	) -> Result<(), PgError> {
		if let Some((_, bound)) = self.analyse_carried_select(statement, declared).await?
			&& let Some(refusal) = operator_refusal(&bound)
		{
			return Err(refusal);
		}
		Ok(())
	}

	/// `refuse_unordered` refuses an `INSERT ... VALUES` that lists no columns into a table whose
	/// declared column order is not known, as its execution does; it is for a statement that no
	/// other statement of its request can precede, since one that creates the table gives the
	/// order.
	async fn describe_pgsql_write(
		&self,
		statement: &PgStatement,
		declared: &[i32],
		refuse_unordered: bool,
	) -> Result<Option<PgWriteMetadata>, PgError> {
		let mut rewritten = statement.clone();
		rewrite_pgsql_statement_for_describe(&mut rewritten, &self.session)
			.map_err(|err| PgError::from(&err))?;
		let Some(analysis) = PgWriteAnalysis::new(&rewritten) else {
			return Ok(None);
		};
		let queries: Vec<_> = std::iter::once(&analysis.query).chain(analysis.source()).collect();
		let catalog = self
			.ds
			.pgsql_catalog_for(&self.session, self.transaction.as_ref(), &queries)
			.await
			.map_err(|error| PgError::from(&error))?;
		// The statement is described with the types its client declared for its parameters.
		let catalog = catalog.with_parameter_types(declared);
		if refuse_unordered {
			analysis
				.check_column_order(&catalog)
				.map_err(|error| PgError::new(error.pg_sqlstate(), error.to_string()))?;
		}
		analysis
			.describe(&catalog, declared)
			.map(Some)
			.map_err(|error| PgError::new(error.pg_sqlstate(), error.to_string()))
	}

	async fn handle_parse(
		&mut self,
		name: String,
		query: &str,
		param_types: Vec<i32>,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		// A named statement may not be redefined while it exists; the unnamed
		// statement ("") is always replaceable.
		if !name.is_empty() && self.statements.contains_key(&name) {
			return Err(PgError::duplicate_statement(&name));
		}
		if !self.statements.contains_key(&name) && self.statements.len() >= MAX_PREPARED {
			return Err(PgError::too_many_prepared("prepared statements"));
		}
		// Standalone transaction-control and `SET` statements are intercepted in
		// the extended protocol just as in the simple-query path — before the
		// SurrealQL parser, which rejects `SET` and would run a bare `BEGIN` as an
		// ordinary executor statement. Transaction control is dialect-independent;
		// `SET` interception is gated by `should_intercept_set` so that in the GQL
		// dialect a `SET` mutation clause still reaches the GQL executor.
		if let Some(control) = self.classify_control(query) {
			let returns_rows = matches!(
				control,
				Control::Show(_)
					| Control::Advisory(_)
					| Control::SetConfig(_)
					| Control::BackendCtl(_)
					| Control::Explain(_)
					| Control::Notify(NotifyOp::PgNotify(_))
					| Control::Cursor(CursorOp::Fetch { .. })
			);
			let snapshot = Snapshot::of_control(&control);
			let (param_count, param_types) = match &control {
				Control::Advisory(call) => advisory_parameters(call, &param_types)?,
				Control::SetConfig(call) => {
					let oids = call.parameter_oids(&param_types)?;
					(call.param_count(), oids)
				}
				Control::BackendCtl(call) => {
					let oids = call.parameter_oids(&param_types)?;
					(call.param_count(), oids)
				}
				Control::Explain(explain) => {
					explain.settings()?;
					(0, Vec::new())
				}
				Control::Notify(NotifyOp::PgNotify(call)) => {
					(call.param_count(), call.parameter_oids(&param_types)?)
				}
				Control::Transaction(_)
				| Control::Set(_)
				| Control::SetConstraints {
					..
				}
				| Control::Show(_)
				| Control::Reset(_)
				| Control::Discard(_)
				| Control::Deallocate(_)
				| Control::Notify(_)
				| Control::Cursor(_) => (0, Vec::new()),
			};
			self.insert_statement(
				name,
				PreparedStatement {
					query: query.to_string(),
					cached_plan: None,
					param_types,
					declared_param_types: Vec::new(),
					inferred_param_types: Vec::new(),
					param_count,
					empty: false,
					described: false,
					control: Some(control),
					descriptor: None,
					wildcard_types: Arc::default(),
					kind: StatementKind::Other,
					returns_rows,
					snapshot,
				},
			)?;
			self.note_snapshot(snapshot, Stage::Prepare);
			msg::write_parse_complete(out);
			return Ok(());
		}
		let mut wildcard_types = WildcardTypes::default();
		let mut inferred_param_types = Vec::new();
		let declared_param_types = if param_types.iter().any(|oid| *oid != 0) {
			param_types.clone()
		} else {
			Vec::new()
		};
		// What the statement takes of its transaction is read from the statements the parser
		// reads; text of another dialect is not read.
		let mut snapshot = Snapshot::UNREAD;
		let (query, cached_plan, param_count, param_types, empty, descriptor, kind, returns_rows) =
			match self.dialect {
				Dialect::SurrealQl => return Err(not_over_pgwire(Dialect::SurrealQl)),
				Dialect::PgSql => {
					global_metrics().record_query(SqlDialect::Postgres);
					let stmts = surrealdb_pgsql::parse_statements(query)
						.map_err(|err| PgError::parse(&err).with_position(err.span.start + 1))?;
					if stmts.len() > 1 {
						return Err(PgError::syntax(
							"cannot insert multiple commands into a prepared statement",
						));
					}

					snapshot = Snapshot::of_statements(&stmts);
					let empty = stmts.is_empty();
					let (_, positional) = rewrite_positional_params(query);
					let mut param_types = param_types;
					let mut param_count = param_types.len().max(positional);
					check_param_count(param_count)?;

					let mut descriptor = None;
					let mut cached_plan = None;
					let mut kind = StatementKind::Other;
					let mut returns_rows = false;
					if !empty {
						match &stmts[0] {
							PgStatement::Select(select) => {
								kind = StatementKind::Select;
								returns_rows = true;
								// The statement is analysed with the types the client declared
								// for its parameters, where an OID of zero leaves one open.
								let policy = DialectPolicy::postgres();
								let (catalog, described) =
									self.analyse_pgsql_select(select, &param_types).await?;
								// An operator that has no operands of these types, or none that
								// two parameters of unknown type could choose, is refused as
								// PostgreSQL refuses it when it analyses the statement, by the
								// types the catalog declares for the columns and the client
								// declares for the parameters.
								if let Some(refusal) = operator_refusal(&described) {
									return Err(refusal);
								}
								if let Ok(bound) = described {
									settle_parameter_types(
										&mut param_types,
										&mut param_count,
										&mut inferred_param_types,
										&bound.describe_parameters(&catalog),
									);
									// A parameter of an `INSERT`, `UPDATE` or `DELETE` in the
									// `WITH` clause is typed by the column it is written to.
									let written =
										describe_write_ctes(select, &catalog, &param_types);
									settle_parameter_types(
										&mut param_types,
										&mut param_count,
										&mut inferred_param_types,
										&written,
									);
									descriptor = bound.describe_static(&catalog, &policy);
									wildcard_types = WildcardTypes::of(
										&bound.wildcard_column_types(&catalog),
										&bound.wildcard_declared_sql_types(&catalog),
									);
								}
								// The statement is lowered here only to report what the planner
								// refuses; the plan is not kept, because how a statement lowers
								// depends on the schema when it runs.
								// A feature the planner does not lower, a text it cannot read as
								// the value it must be, or an operator that does not exist for
								// its operands fails every Execute of this statement, so it is
								// reported here as PostgreSQL reports a statement it cannot
								// analyse. A refusal that rests on what the schema holds is not
								// reported: the catalog defers it to the Execute, which is lowered
								// against the tables.
								if let Err(
									err @ (PlanError::UnsupportedExpression(_)
									| PlanError::UnsupportedStatement(_)
									| PlanError::InvalidTextRepresentation(_)
									| PlanError::UndefinedOperator(_)
									| PlanError::AmbiguousOperator(_)),
								) = plan_pgsql_select(
									select,
									&catalog.without_parameter_types().deferring_schema_checks(),
								) {
									return Err(PgError::new(err.pg_sqlstate(), err.to_string()));
								}
							}
							PgStatement::Insert(insert) => {
								kind = StatementKind::Insert;
								returns_rows = insert.returning.is_some();
							}
							PgStatement::Update(update) => {
								kind = StatementKind::Update;
								returns_rows = update.returning.is_some();
							}
							PgStatement::Delete(delete) => {
								kind = StatementKind::Delete;
								returns_rows = delete.returning.is_some();
							}
							PgStatement::Truncate(_) => {
								kind = StatementKind::Truncate;
								returns_rows = false;
							}
							PgStatement::CreateTableAs(_) => {
								kind = StatementKind::CreateTable;
								returns_rows = false;
							}
							PgStatement::CreateTable(_) => {
								kind = StatementKind::CreateTable;
								returns_rows = false;
							}
							PgStatement::CreateIndex(_) => {
								kind = StatementKind::CreateIndex;
								returns_rows = false;
							}
							// The plan is not kept: the filter of a view compares the link columns
							// of its table by key, so it lowers against the schema when the
							// statement runs.
							PgStatement::CreateView(view) => {
								kind = StatementKind::of_create_view(view);
								returns_rows = false;
							}
							// The plan is not kept: a refresh checks the view against the schema
							// when the statement runs.
							PgStatement::RefreshMaterializedView(_) => {
								kind = StatementKind::RefreshMaterializedView;
								returns_rows = false;
							}
							// The plan is not kept: `DROP CONSTRAINT` and `ADD FOREIGN KEY`
							// lower against the schema when the statement runs.
							PgStatement::AlterTable(_) => {
								kind = StatementKind::AlterTable;
								returns_rows = false;
							}
							// The plan is not kept: a comment checks its table and column against
							// the schema when the statement runs.
							PgStatement::CommentOn(_) => {
								kind = StatementKind::Comment;
								returns_rows = false;
							}
							PgStatement::Grant(_) => {
								kind = StatementKind::Grant;
								returns_rows = false;
							}
							PgStatement::Revoke(_) => {
								kind = StatementKind::Revoke;
								returns_rows = false;
							}
							PgStatement::CreatePolicy(_) => {
								kind = StatementKind::CreatePolicy;
								returns_rows = false;
							}
							PgStatement::AlterPolicy(_) => {
								kind = StatementKind::AlterPolicy;
								returns_rows = false;
							}
							PgStatement::DropPolicy(_) => {
								kind = StatementKind::DropPolicy;
								returns_rows = false;
							}
							PgStatement::CreateRole(_) => {
								kind = StatementKind::CreateRole;
								returns_rows = false;
							}
							PgStatement::AlterRole(_) => {
								kind = StatementKind::AlterRole;
								returns_rows = false;
							}
							PgStatement::DropRole(_) => {
								kind = StatementKind::DropRole;
								returns_rows = false;
							}
							PgStatement::Do(_) => {
								kind = StatementKind::Do;
								returns_rows = false;
							}
							PgStatement::AlterIndex(_) => {
								kind = StatementKind::AlterIndex;
								returns_rows = false;
							}
							PgStatement::Drop(drop) => {
								kind = StatementKind::of_drop(drop.object_type);
								returns_rows = false;
							}
							PgStatement::Explain(_) => {
								kind = StatementKind::Explain;
								returns_rows = true;
							}
							PgStatement::Copy(_)
							| PgStatement::CreateSchema(_)
							| PgStatement::Transaction(_)
							| PgStatement::Set(_)
							| PgStatement::Show(_)
							| PgStatement::Reset(_)
							| PgStatement::Discard(_)
							| PgStatement::Prepare(_)
							| PgStatement::Execute(_)
							| PgStatement::Deallocate(_)
							| PgStatement::CreatePropertyGraph(_)
							| PgStatement::DropPropertyGraph(_)
							| PgStatement::Unsupported(_)
							| PgStatement::Empty => {
								kind = StatementKind::Other;
								returns_rows = false;
							}
							PgStatement::CreateExtension(_) => {
								kind = StatementKind::CreateExtension;
								returns_rows = false;
							}
							PgStatement::CreateDatabase(_) => {
								kind = StatementKind::CreateDatabase;
								returns_rows = false;
							}
							PgStatement::DropDatabase(_) => {
								kind = StatementKind::DropDatabase;
								returns_rows = false;
							}
							PgStatement::CreateType(_) => {
								kind = StatementKind::CreateType;
								returns_rows = false;
							}
							PgStatement::AlterType(_) => {
								kind = StatementKind::AlterType;
								returns_rows = false;
							}
							PgStatement::CreateDomain(_) => {
								kind = StatementKind::CreateDomain;
								returns_rows = false;
							}
							PgStatement::AlterDomain(_) => {
								kind = StatementKind::AlterDomain;
								returns_rows = false;
							}
							PgStatement::CreateSequence(_) => {
								kind = StatementKind::CreateSequence;
								returns_rows = false;
							}
							PgStatement::AlterSequence(_) => {
								kind = StatementKind::AlterSequence;
								returns_rows = false;
							}
							PgStatement::CreateCompositeType(_) => {
								kind = StatementKind::CreateType;
								returns_rows = false;
							}
						}
					}
					// The analysis of a write reads its parameters as the client declared them, not
					// as the analysis of the SELECT it carries typed them.
					let declared = param_types.clone();
					if let Some(statement) = stmts.first()
						&& let Some((catalog, bound)) =
							self.analyse_carried_select(statement, &declared).await?
					{
						if let Some(refusal) = operator_refusal(&bound) {
							return Err(refusal);
						}
						// The parameters of the SELECT a statement carries are typed as those of a
						// SELECT are.
						if let Ok(bound) = &bound {
							settle_parameter_types(
								&mut param_types,
								&mut param_count,
								&mut inferred_param_types,
								&bound.describe_parameters(&catalog),
							);
						}
					}
					if let Some(statement) = stmts.first()
						&& let Some(metadata) = self
							.describe_pgsql_write(statement, &declared, stmts.len() == 1)
							.await?
					{
						settle_parameter_types(
							&mut param_types,
							&mut param_count,
							&mut inferred_param_types,
							&metadata.parameters,
						);
						descriptor = metadata.result;
						wildcard_types = WildcardTypes::of(
							&metadata.wildcard_types,
							&metadata.wildcard_declared,
						);
					}

					if matches!(
						stmts.first(),
						Some(
							PgStatement::Select(_)
								| PgStatement::Insert(_) | PgStatement::Update(_)
								| PgStatement::Delete(_) | PgStatement::Truncate(_)
								| PgStatement::CreateTable(_)
								| PgStatement::CreateIndex(_)
								| PgStatement::Drop(_)
						)
					) {
						cached_plan = Some(CachedPlan::PgParsed(Arc::from(stmts)));
					}

					param_types.resize(param_count, 0);
					for oid in &mut param_types {
						if *oid == 0 {
							*oid = PgType::Text.oid();
						}
					}

					(
						query.to_string(),
						cached_plan,
						param_count,
						param_types,
						empty,
						descriptor,
						kind,
						returns_rows,
					)
				}
				Dialect::Gql | Dialect::MySql => {
					let (_, positional) = rewrite_positional_params(query);
					let param_count = param_types.len().max(positional);
					let empty = query.trim().is_empty();
					if empty {
						snapshot = Snapshot::Never;
					}
					(
						query.to_string(),
						None,
						param_count,
						param_types,
						empty,
						None,
						StatementKind::Other,
						!empty,
					)
				}
			};
		// Reject an absurd parameter count before it reaches the
		// ParameterDescription allocation or the i16 wire count.
		check_param_count(param_count)?;
		self.insert_statement(
			name,
			PreparedStatement {
				query,
				cached_plan,
				param_count,
				param_types,
				declared_param_types,
				inferred_param_types,
				empty,
				described: false,
				control: None,
				descriptor,
				wildcard_types: Arc::new(wildcard_types),
				kind,
				returns_rows,
				snapshot,
			},
		)?;
		self.note_snapshot(snapshot, Stage::Prepare);

		msg::write_parse_complete(out);
		Ok(())
	}

	fn handle_bind(
		&mut self,
		portal: String,
		statement: String,
		param_formats: &[i16],
		params: &[Option<Vec<u8>>],
		result_formats: Vec<i16>,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		let Some(stmt) = self.statements.get(&statement) else {
			return Err(PgError::invalid_statement(&statement));
		};
		let snapshot = stmt.snapshot;
		// Postgres rejects an under-supplied Bind at Bind time, not later.
		if params.len() < stmt.param_count {
			return Err(PgError::protocol(format!(
				"bind message supplies {} parameters, but prepared statement \"{statement}\" requires {}",
				params.len(),
				stmt.param_count
			)));
		}
		if !self.portals.contains_key(&portal) && self.portals.len() >= MAX_PORTALS {
			return Err(PgError::too_many_prepared("portals"));
		}
		// Decode only the parameters the statement actually references (bounded by
		// param_count, guaranteed <= params.len() above). Extra client-supplied
		// params are ignored, and a control statement (param_count 0) decodes
		// none — so binding a stray value to `BEGIN`/`SET` can't spuriously fail.
		let mut vars = Variables::new();
		let zone = self.gucs.session_zone();
		for (i, raw) in params.iter().enumerate().take(stmt.param_count) {
			let oid = stmt.param_types.get(i).copied().unwrap_or(0);
			let format = format_at(param_formats, i);
			let value = encode::decode_param_in(raw.as_deref(), oid, format, zone)?;
			let inferred = stmt.inferred_param_types.get(i).copied().unwrap_or(0);
			let value = encode::coerce_temporal_param(value, oid, inferred, zone);
			// Positional `$1..$n` were rewritten to `$_1..$_n`, so bind to the
			// matching `_1.._n` variable names.
			let param_num = i + 1;
			vars.insert(surrealdb_types::positional_param_name(param_num), value.clone());
			vars.insert(format!("param_{param_num}"), value);
		}
		self.insert_portal(
			portal,
			Portal {
				statement,
				params: vars,
				result_formats,
				executed: None,
				control_ran: false,
			},
		)?;
		self.note_snapshot(snapshot, Stage::Prepare);
		msg::write_bind_complete(out);
		Ok(())
	}

	async fn handle_describe(
		&mut self,
		target: DescribeTarget,
		name: &str,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		match target {
			DescribeTarget::Statement => {
				let control = self.statements.get(name).map(|s| s.control.clone());
				if let Some(Some(control)) = control {
					if let Control::Advisory(call) = control {
						let oids = self
							.statements
							.get(name)
							.map(|s| s.param_types.clone())
							.unwrap_or_default();
						msg::write_parameter_description(out, &oids);
						msg::write_row_description(out, &advisory_columns(&call), |_| FORMAT_TEXT);
						return Ok(());
					}
					if let Control::SetConfig(call) = control {
						let oids = self
							.statements
							.get(name)
							.map(|s| s.param_types.clone())
							.unwrap_or_default();
						msg::write_parameter_description(out, &oids);
						msg::write_row_description(out, &call.columns(), |_| FORMAT_TEXT);
						return Ok(());
					}
					if let Control::BackendCtl(call) = control {
						let oids = self
							.statements
							.get(name)
							.map(|s| s.param_types.clone())
							.unwrap_or_default();
						msg::write_parameter_description(out, &oids);
						msg::write_row_description(out, &call.columns(), |_| FORMAT_TEXT);
						return Ok(());
					}
					if let Control::Explain(_) = control {
						msg::write_parameter_description(out, &[]);
						msg::write_row_description(out, &explain_columns(), |_| FORMAT_TEXT);
						return Ok(());
					}
					if let Control::Notify(NotifyOp::PgNotify(call)) = control {
						let oids = self
							.statements
							.get(name)
							.map(|s| s.param_types.clone())
							.unwrap_or_default();
						msg::write_parameter_description(out, &oids);
						msg::write_row_description(out, &call.columns(), |_| FORMAT_TEXT);
						return Ok(());
					}
					if let Control::Cursor(CursorOp::Fetch {
						name: cursor_name,
						..
					}) = &control
					{
						msg::write_parameter_description(out, &[]);
						// A statement's result formats are chosen when it is bound, so its
						// description reports text, as PostgreSQL's does.
						if let Some(cur) = self.sql_cursors.get(cursor_name) {
							msg::write_row_description(out, &cur.columns, |_| FORMAT_TEXT);
						} else {
							msg::write_no_data(out);
						}
						return Ok(());
					}
					msg::write_parameter_description(out, &[]);
					if let Control::Show(param) = control {
						self.describe_show(&param, out)?;
					} else {
						msg::write_no_data(out);
					}
					return Ok(());
				}
				let Some(stmt) = self.statements.get_mut(name) else {
					return Err(PgError::invalid_statement(name));
				};
				// If a static descriptor is available, report true columns and types;
				// otherwise pin this statement to the single-`jsonb`-column shape.
				stmt.described = true;
				let empty = stmt.empty;
				let returns_rows = stmt.returns_rows;
				// Report one OID per referenced parameter, using the declared
				// type where given and unspecified (0) otherwise.
				let oids: Vec<i32> = (0..stmt.param_count)
					.map(|i| stmt.param_types.get(i).copied().unwrap_or(0))
					.collect();
				msg::write_parameter_description(out, &oids);
				if empty || !returns_rows {
					msg::write_no_data(out);
				} else if let Some(desc) = &stmt.descriptor {
					let columns: Vec<PgColumn> =
						desc.columns.iter().map(PgColumn::of_result_column).collect();
					msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
				} else {
					let columns = [PgColumn {
						typmod: -1,
						name: "result".to_string(),
						ty: PgType::Jsonb,
					}];
					// Bind has not happened yet, so the format is nominal (text);
					// the actual DataRow format follows the eventual Bind.
					msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
				}
			}
			DescribeTarget::Portal => {
				// Control statements produce no result rows, except SHOW.
				if let Some(control) = self.portal_control(name) {
					if let Control::Show(param) = control {
						self.describe_show(&param, out)?;
					} else if let Control::Advisory(call) = control {
						let formats = self
							.portals
							.get(name)
							.map(|p| p.result_formats.clone())
							.unwrap_or_default();
						msg::write_row_description(out, &advisory_columns(&call), |i| {
							format_at(&formats, i)
						});
					} else if let Control::SetConfig(call) = control {
						let formats = self
							.portals
							.get(name)
							.map(|p| p.result_formats.clone())
							.unwrap_or_default();
						msg::write_row_description(out, &call.columns(), |i| {
							format_at(&formats, i)
						});
					} else if let Control::BackendCtl(call) = control {
						let formats = self
							.portals
							.get(name)
							.map(|p| p.result_formats.clone())
							.unwrap_or_default();
						msg::write_row_description(out, &call.columns(), |i| {
							format_at(&formats, i)
						});
					} else if let Control::Explain(_) = control {
						let formats = self
							.portals
							.get(name)
							.map(|p| p.result_formats.clone())
							.unwrap_or_default();
						msg::write_row_description(out, &explain_columns(), |i| {
							format_at(&formats, i)
						});
					} else if let Control::Notify(NotifyOp::PgNotify(call)) = control {
						let formats = self
							.portals
							.get(name)
							.map(|p| p.result_formats.clone())
							.unwrap_or_default();
						msg::write_row_description(out, &call.columns(), |i| {
							format_at(&formats, i)
						});
					} else if let Control::Cursor(CursorOp::Fetch {
						name: cursor_name,
						..
					}) = control
					{
						let formats = self
							.portals
							.get(name)
							.map(|p| p.result_formats.clone())
							.unwrap_or_default();
						// The portal's Bind chose its formats, which override the cursor's
						// `BINARY`.
						if let Some(cur) = self.sql_cursors.get(&cursor_name) {
							msg::write_row_description(out, &cur.columns, |i| {
								format_at(&formats, i)
							});
						} else {
							msg::write_no_data(out);
						}
					} else {
						msg::write_no_data(out);
					}
					return Ok(());
				}
				if self.portal_is_empty(name)? {
					msg::write_no_data(out);
					return Ok(());
				}
				let portal = self.portals.get(name).ok_or_else(|| PgError::invalid_cursor(name))?;
				let stmt = self
					.statements
					.get(&portal.statement)
					.ok_or_else(|| PgError::invalid_statement(&portal.statement))?;
				if !stmt.returns_rows {
					msg::write_no_data(out);
					return Ok(());
				}
				let formats = portal.result_formats.clone();
				if let Some(executed) = &portal.executed {
					msg::write_row_description(out, &executed.columns, |i| format_at(&formats, i));
				} else if let Some(desc) = &stmt.descriptor {
					let columns: Vec<PgColumn> =
						desc.columns.iter().map(PgColumn::of_result_column).collect();
					msg::write_row_description(out, &columns, |i| format_at(&formats, i));
				} else if stmt.described {
					let columns = [PgColumn {
						typmod: -1,
						name: "result".to_string(),
						ty: PgType::Jsonb,
					}];
					msg::write_row_description(out, &columns, |i| format_at(&formats, i));
				} else {
					self.ensure_executed(name).await?;
					let portal = self.portals.get(name).expect("ensured above");
					let columns = &portal.executed.as_ref().expect("ensured above").columns;
					msg::write_row_description(out, columns, |i| format_at(&formats, i));
				}
			}
		}
		Ok(())
	}

	/// Stream a portal's rows. The outer `Result` is I/O (a flush failure
	/// terminates the connection); the inner `Result<(), PgError>` is a
	/// query-level error to report as an ErrorResponse. Rows are drained one at
	/// a time and flushed past `FLUSH_THRESHOLD`, so a large fetch-all Execute
	/// does not buffer the whole encoded result set in memory.
	async fn handle_execute(
		&mut self,
		portal_name: &str,
		max_rows: i32,
		out: &mut BytesMut,
	) -> Result<Result<(), PgError>> {
		// A control statement (transaction op / SET) is run by its handler rather
		// than the query executor; it produces a CommandComplete, not rows.
		if let Some(control) = self.portal_control(portal_name) {
			// Run the side effect at most once per portal: a re-Execute before
			// Sync must not repeat BEGIN/COMMIT/etc. A completed control portal
			// re-reports its command tag with no further effect (as Postgres does
			// for an exhausted non-row portal).
			if self.portals.get(portal_name).is_some_and(|p| p.control_ran) {
				msg::write_command_complete(out, control.command_tag());
				return Ok(Ok(()));
			}
			if let Some(portal) = self.portals.get_mut(portal_name) {
				portal.control_ran = true;
			}
			self.note_snapshot(Snapshot::of_control(&control), Stage::Run);
			// Propagate a handler error as the inner Result so the dispatch loop
			// reports it and poisons the batch (skip-until-Sync), matching how an
			// ordinary statement error is handled.
			let result = match control {
				Control::Transaction(op) => self.handle_transaction_control(op, out).await,
				Control::Set(set) => match self.handle_set(set, out) {
					Ok(Some(op)) => self.handle_transaction_control(op, out).await,
					Ok(None) => Ok(()),
					Err(err) => Err(err),
				},
				Control::SetConstraints {
					names,
					deferred,
				} => self.handle_set_constraints(names, deferred, out).await,
				Control::Show(param) => self.handle_show(&param, out),
				Control::Reset(param) => self.handle_reset(&param, out),
				Control::Discard(target) => self.handle_discard(target, out).await,
				Control::Deallocate(name) => self.handle_deallocate(name.as_deref(), out),
				Control::Advisory(call) => {
					let (vars, formats) = self
						.portals
						.get(portal_name)
						.map(|p| (p.params.clone(), p.result_formats.clone()))
						.unwrap_or_default();
					self.handle_advisory(call, &vars, &formats, false, out).await
				}
				Control::SetConfig(call) => {
					let (vars, formats) = self
						.portals
						.get(portal_name)
						.map(|p| (p.params.clone(), p.result_formats.clone()))
						.unwrap_or_default();
					self.handle_set_config(&call, &vars, &formats, false, out)
				}
				Control::BackendCtl(call) => {
					let (vars, formats) = self
						.portals
						.get(portal_name)
						.map(|p| (p.params.clone(), p.result_formats.clone()))
						.unwrap_or_default();
					self.handle_backend_ctl(&call, &vars, &formats, false, out)
				}
				Control::Explain(explain) => self.handle_explain_execute(&explain, false, out),
				Control::Notify(op) => {
					let vars =
						self.portals.get(portal_name).map(|p| p.params.clone()).unwrap_or_default();
					self.handle_notify(op, &vars, false, out).await
				}
				Control::Cursor(op) => {
					let formats = self
						.portals
						.get(portal_name)
						.map(|p| p.result_formats.clone())
						.unwrap_or_default();
					self.handle_cursor(op, Some(&formats), false, out).await
				}
			};
			return Ok(result);
		}
		match self.portal_is_empty(portal_name) {
			Ok(true) => {
				msg::write_empty_query_response(out);
				return Ok(Ok(()));
			}
			Ok(false) => {}
			Err(err) => return Ok(Err(err)),
		}
		if let Err(err) = self.ensure_executed(portal_name).await {
			return Ok(Err(err));
		}
		let (returns_rows, stmt_kind) = {
			let portal = self.portals.get(portal_name).expect("ensured above");
			if let Some(stmt) = self.statements.get(&portal.statement) {
				(stmt.returns_rows, stmt.kind)
			} else {
				(true, StatementKind::Select)
			}
		};
		if !returns_rows {
			let count = {
				let portal = self.portals.get_mut(portal_name).expect("ensured above");
				let count = portal.executed.as_ref().map(|e| e.affected_rows).unwrap_or(0);
				if let Some(executed) = portal.executed.as_mut() {
					executed.affected_rows = 0;
					executed.rows.clear();
				}
				count
			};
			msg::write_command_complete(out, &stmt_kind.command_tag(count));
			return Ok(Ok(()));
		}
		// Snapshot the (small) column + format metadata so the per-row loop can
		// hold the portal borrow only briefly, freeing `self.stream` for flushes.
		let (columns, formats) = {
			let portal = self.portals.get(portal_name).expect("ensured above");
			let executed = portal.executed.as_ref().expect("ensured above");
			(executed.columns.clone(), portal.result_formats.clone())
		};
		let limit = if max_rows <= 0 {
			usize::MAX
		} else {
			max_rows as usize
		};
		let opts = self.text_format_options();
		let mut sent = 0usize;
		while sent < limit {
			let row = {
				let portal = self.portals.get_mut(portal_name).expect("ensured above");
				portal.executed.as_mut().expect("ensured above").rows.pop_front()
			};
			let Some(row) = row else {
				break;
			};
			let cells = match encode_row(row, &columns, &formats, opts) {
				Ok(cells) => cells,
				Err(err) => return Ok(Err(err)),
			};
			msg::write_data_row(out, &cells);
			sent += 1;
			if out.len() >= FLUSH_THRESHOLD {
				self.stream.write_all(out).await?;
				out.clear();
			}
		}
		let remaining = {
			let portal = self.portals.get(portal_name).expect("ensured above");
			!portal.executed.as_ref().expect("ensured above").rows.is_empty()
		};
		if remaining {
			// More rows remain for a subsequent Execute on this portal.
			msg::write_portal_suspended(out);
		} else {
			msg::write_command_complete(out, &stmt_kind.command_tag(sent));
		}

		Ok(Ok(()))
	}

	/// Whether the portal's prepared statement has an empty query. Errors if
	/// the portal or its statement is missing.
	fn portal_is_empty(&self, portal_name: &str) -> Result<bool, PgError> {
		let portal =
			self.portals.get(portal_name).ok_or_else(|| PgError::invalid_cursor(portal_name))?;
		let stmt = self
			.statements
			.get(&portal.statement)
			.ok_or_else(|| PgError::invalid_statement(&portal.statement))?;
		Ok(stmt.empty)
	}

	/// The intercepted control action for a prepared statement, if any (borrowed).
	/// Sole `statements -> control` accessor, so the predicates below cannot drift.
	fn statement_control(&self, name: &str) -> Option<&Control> {
		self.statements.get(name)?.control.as_ref()
	}

	/// The intercepted control action for a portal's statement, if any (borrowed).
	fn portal_control_ref(&self, portal_name: &str) -> Option<&Control> {
		self.statement_control(&self.portals.get(portal_name)?.statement)
	}

	/// Owned clone of a portal's control action, for callers that need to run it
	/// after releasing the `&self` borrow (e.g. [`Self::handle_execute`]).
	fn portal_control(&self, portal_name: &str) -> Option<Control> {
		self.portal_control_ref(portal_name).cloned()
	}

	/// Whether a prepared statement is a standalone transaction-control op.
	/// These may run even inside a failed transaction (like the simple-query
	/// path) so the client can end the block over the extended protocol.
	fn statement_is_txn_control(&self, name: &str) -> bool {
		matches!(self.statement_control(name), Some(Control::Transaction(_)))
	}

	/// Whether a portal's statement is a standalone transaction-control op.
	fn portal_is_txn_control(&self, portal_name: &str) -> bool {
		matches!(self.portal_control_ref(portal_name), Some(Control::Transaction(_)))
	}

	fn handle_close(&mut self, target: DescribeTarget, name: &str, out: &mut BytesMut) {
		match target {
			DescribeTarget::Statement => {
				self.remove_statement(name);
				// Drop any portals bound to the closed statement.
				let doomed: Vec<String> = self
					.portals
					.iter()
					.filter(|(_, p)| p.statement == name)
					.map(|(k, _)| k.clone())
					.collect();
				for p in doomed {
					self.remove_portal(&p);
				}
			}
			DescribeTarget::Portal => {
				self.remove_portal(name);
			}
		}
		// Closing a non-existent statement/portal is not an error in Postgres.
		msg::write_close_complete(out);
	}

	/// Execute a bound portal's query (once) and buffer its result rows in the
	/// portal, choosing the wire shape from whether the statement was described.
	async fn ensure_executed(&mut self, portal_name: &str) -> Result<(), PgError> {
		if self.portals.get(portal_name).is_some_and(|p| p.executed.is_some()) {
			return Ok(());
		}
		let Some(portal) = self.portals.get(portal_name) else {
			return Err(PgError::invalid_cursor(portal_name));
		};
		let statement = portal.statement.clone();
		let params = portal.params.clone();
		let Some(stmt) = self.statements.get(&statement) else {
			return Err(PgError::invalid_statement(&statement));
		};
		let returns_rows = stmt.returns_rows;
		let jsonb_shape = stmt.described && stmt.descriptor.is_none();
		let descriptor = stmt.descriptor.clone();
		let declared = Arc::clone(&stmt.wildcard_types);
		let cached_plan = stmt.cached_plan.clone();
		let query = stmt.query.clone();
		let declared_types = stmt.declared_param_types.clone();
		let bound_types = stmt.param_types.clone();
		let value =
			self.execute_query(cached_plan, &query, params, declared_types, bound_types).await?;
		let executed = if !returns_rows {
			Executed {
				columns: Vec::new(),
				rows: VecDeque::new(),
				affected_rows: affected_rows(&value),
			}
		} else {
			let shape = if let Some(desc) = &descriptor {
				shape_result_with_descriptor(desc, value)
			} else if jsonb_shape {
				shape_result_jsonb(value)
			} else {
				shape_result_declared(value, &declared)
			};
			if shape.columns.len() > msg::MAX_COLUMNS {
				return Err(PgError::feature_not_supported(format!(
					"result has {} columns, exceeding the maximum of {}",
					shape.columns.len(),
					msg::MAX_COLUMNS
				)));
			}
			let affected_rows = shape.rows.len();
			Executed {
				columns: shape.columns,
				rows: shape.rows.into(),
				affected_rows,
			}
		};
		let old_portal_size = {
			let portal = self.portals.get(portal_name).expect("checked above");
			portal.estimated_size()
		};
		let cursor_bytes = self.cursor_bytes();
		let portal = self.portals.get_mut(portal_name).expect("checked above");
		portal.executed = Some(executed);
		let new_portal_size = portal.estimated_size();
		let new_total = (self.portal_bytes + new_portal_size).saturating_sub(old_portal_size);
		if new_total.saturating_add(cursor_bytes) > MAX_PORTAL_BYTES {
			portal.executed = None;
			return Err(PgError::too_many_prepared("portal memory limit exceeded"));
		}
		self.portal_bytes = new_total;
		Ok(())
	}

	/// Run a bound extended-protocol query with its parameters, returning the
	/// value of its last statement. The first statement error aborts the whole
	/// query. Honors the connection dialect and any open interactive
	/// transaction. SurrealQL executes the AST cached at Parse (no re-parse);
	/// GQL executes its query text through the GQL executor. PostgreSQL text is
	/// lowered with the parameter types the client declared at Parse
	/// (`declared_types`, empty when it declared none).
	async fn execute_query(
		&mut self,
		cached_plan: Option<CachedPlan>,
		query: &str,
		params: Variables,
		declared_types: Vec<i32>,
		bound_types: Vec<i32>,
	) -> Result<Value, PgError> {
		self.check_current_dialect()?;
		// A cached plan is the one statement that Parse read, which is a statement of its own
		// text; any other text reaches the engine as it is, so it is read statement by statement.
		if self.dialect == Dialect::PgSql {
			let refusal = match cached_plan {
				Some(CachedPlan::PgParsed(_)) => self.block_rule_refusal(query, false),
				None => self.block_rule_text_refusal(query, false),
			};
			if let Some(refusal) = refusal {
				return Err(refusal);
			}
		}
		if self.dialect == Dialect::Gql && self.transaction.is_some() {
			return Err(PgError::feature_not_supported(
				"GQL queries cannot run inside an interactive transaction",
			));
		}
		self.note_engine_use();
		self.refresh_statement_snapshot().await?;
		let cancel = self.arm_cancel();
		let results = match (self.dialect, self.transaction.clone(), cached_plan) {
			// GQL is never parsed at Parse time (different parser, different
			// parameter syntax), so it reaches here as text. It cannot be in a
			// transaction: the guard above refused that.
			(Dialect::Gql, _, _) => {
				let request = QueryRequest::new(QuerySource::gql(query), &self.session)
					.with_variables(Some(params))
					.with_cancel(cancel.clone());
				self.run_request(request, cancel).await
			}
			(Dialect::PgSql, transaction, Some(CachedPlan::PgParsed(stmts))) => {
				let mut request = QueryRequest::new(QuerySource::pgsql_ast(stmts), &self.session)
					.with_variables(Some(params))
					.with_optional_transaction(transaction)
					.with_cancel(cancel.clone());
				if !declared_types.is_empty() {
					request = request.with_parameter_types(declared_types);
				}
				if !bound_types.is_empty() {
					request = request.with_bound_parameter_types(bound_types);
				}
				self.run_request(request, cancel).await
			}
			(Dialect::PgSql, transaction, _) => {
				let mut request = QueryRequest::new(QuerySource::pgsql(query), &self.session)
					.with_variables(Some(params))
					.with_optional_transaction(transaction)
					.with_cancel(cancel.clone());
				if !declared_types.is_empty() {
					request = request.with_parameter_types(declared_types);
				}
				if !bound_types.is_empty() {
					request = request.with_bound_parameter_types(bound_types);
				}
				self.run_request(request, cancel).await
			}
			(Dialect::MySql, transaction, _) => {
				let request = QueryRequest::new(QuerySource::mysql(query), &self.session)
					.with_variables(Some(params))
					.with_optional_transaction(transaction)
					.with_cancel(cancel.clone());
				self.run_request(request, cancel).await
			}
			(Dialect::SurrealQl, ..) => Err(not_over_pgwire(Dialect::SurrealQl)),
		}?;
		let mut last = Value::None;
		for result in results {
			match result.result {
				Ok(value) => last = value,
				Err(err) => return Err(PgError::from(&err)),
			}
		}
		Ok(self.present(last))
	}

	/// A result as the connection's dialect shows it: the SQL dialects show a
	/// record id as its bare key, since SQL values carry no table.
	fn present(&self, value: Value) -> Value {
		match self.dialect {
			Dialect::PgSql | Dialect::MySql => surrealdb_sqlplan::show_record_ids_as_keys(value),
			Dialect::SurrealQl | Dialect::Gql => value,
		}
	}

	/// Whether the commands `parts` of one simple query run in a transaction block of their own:
	/// the connection is in none, no command is a transaction control that makes its own, and one
	/// of them may write. A block of commands that only read has nothing to roll back.
	fn opens_implicit_block(&self, parts: &[&str]) -> bool {
		if self.transaction.is_some() || self.txn_failed {
			return false;
		}
		let mut writes = false;
		for part in parts {
			let part = part.trim();
			if matches!(self.classify_control(part), Some(Control::Transaction(_))) {
				return false;
			}
			let first = part.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
			if !["select", "show", "values", "table"]
				.iter()
				.any(|kw| first.eq_ignore_ascii_case(kw))
			{
				writes = true;
			}
		}
		writes
	}

	/// Ends the block [`Self::opens_implicit_block`] opened: committed when every command ran,
	/// rolled back after the first that failed. The `COMMIT` or `ROLLBACK` is no command of the
	/// string and answers nothing, but the parameter changes a rollback undoes are reported,
	/// including those of a commit the engine refuses, which then answers its error.
	async fn close_implicit_block(&mut self, out: &mut BytesMut) {
		let op = if self.txn_failed {
			TxnOp::Rollback
		} else {
			TxnOp::Commit
		};
		let mut ended = BytesMut::new();
		let result = self.handle_transaction_control(op, &mut ended).await;
		let mut rest = &ended[..];
		while let [tag, a, b, c, d, ..] = rest {
			let len = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
			let Some((message, tail)) = rest.split_at_checked(1 + len) else {
				break;
			};
			if *tag == b'S' {
				out.extend_from_slice(message);
			}
			rest = tail;
		}
		if let Err(err) = result {
			msg::write_error_response(out, &err);
		}
	}

	async fn simple_query(&mut self, sql: &str) -> Result<()> {
		let mut out = BytesMut::new();
		let mut remaining = sql;

		// Intercept leading control statements (e.g. `SET client_encoding = 'UTF8'; <rest>`).
		// A `BEGIN` ahead of further statements is not intercepted when the active dialect
		// is run by the executor as one batch: the block is SurrealQL and its closing
		// `COMMIT`/`CANCEL` must reach the executor together with it.
		let mut controls = 0usize;
		while !remaining.trim_start().is_empty() {
			let (first, rest) = match self.dialect {
				Dialect::PgSql => statements::split_first(remaining),
				Dialect::SurrealQl | Dialect::MySql | Dialect::Gql => {
					split_first_statement(remaining)
				}
			};
			let trimmed_first = first.trim();
			if let Some(control) = self.classify_control(trimmed_first) {
				if matches!(control, Control::Transaction(TxnOp::Begin { .. }))
					&& matches!(self.dialect, Dialect::SurrealQl | Dialect::Gql)
					&& !rest.trim().is_empty()
				{
					break;
				}
				if let Err(err) = self.execute_control(control, &mut out).await {
					self.note_simple_error(&err, &mut out);
					return self.finish_query(out).await;
				}
				remaining = rest;
				controls += 1;
			} else {
				break;
			}
		}

		let trimmed = remaining.trim();
		if trimmed.is_empty() {
			if out.is_empty() {
				msg::write_empty_query_response(&mut out);
			}
			return self.finish_query(out).await;
		}

		// Control statements are intercepted (they manage the connection's
		// interactive transaction or session configuration rather than run in the executor).
		if let Some(control) = self.classify_control(trimmed) {
			if let Err(err) = self.execute_control(control, &mut out).await {
				msg::write_error_response(&mut out, &err);
			}
			return self.finish_query(out).await;
		}

		// Inside a failed transaction, everything but COMMIT/ROLLBACK is refused.
		if self.txn_failed {
			msg::write_error_response(
				&mut out,
				&PgError::in_failed_transaction(
					"current transaction is aborted, commands ignored until end of transaction block",
				),
			);
			return self.finish_query(out).await;
		}

		if let Err(err) = self.check_current_dialect() {
			self.note_simple_error(&err, &mut out);
			return self.finish_query(out).await;
		}

		match self.dialect {
			Dialect::SurrealQl => {
				self.note_simple_error(&not_over_pgwire(Dialect::SurrealQl), &mut out);
			}
			Dialect::PgSql => {
				// The statements are the ones the parser reads, so no statement is hidden from what
				// is decided of each by another reading of where it ends.
				let parts = statements::split(remaining);
				// A string of several commands runs as one transaction block, the control
				// statements that opened this one included.
				let multi_command = controls + parts.len() > 1;
				let has_statement = !parts.is_empty();
				// The block is the one transaction the commands run in: the first error ends
				// it, and nothing the commands before it wrote is kept.
				let implicit_block = multi_command && self.opens_implicit_block(&parts);
				if implicit_block {
					let begin = TxnOp::Begin {
						read_only: false,
						isolation: None,
						deferrable: None,
					};
					if let Err(err) =
						self.handle_transaction_control(begin, &mut BytesMut::new()).await
					{
						self.note_simple_error(&err, &mut out);
						return self.finish_query(out).await;
					}
				}
				for stmt in parts {
					let trimmed_stmt = stmt.trim();
					let expanded;
					// An `EXECUTE` runs the text its arguments make, which no split has read.
					let mut unsplit = false;
					let trimmed_stmt = match self.sql_prepared_step(trimmed_stmt, &mut out) {
						Ok(SqlPreparedStep::NotOurs) => trimmed_stmt,
						Ok(SqlPreparedStep::Done) => continue,
						Ok(SqlPreparedStep::Run(sql)) => {
							expanded = sql;
							unsplit = true;
							expanded.as_str()
						}
						Err(err) => {
							self.note_simple_error(&err, &mut out);
							break;
						}
					};
					if let Some(control) = self.classify_control(trimmed_stmt) {
						// A control statement that fails ends the transaction like any other
						// statement of the string, so nothing written before it is kept.
						if let Err(err) = self.execute_control(control, &mut out).await {
							self.note_simple_error(&err, &mut out);
							break;
						}
						continue;
					}
					if self.txn_failed {
						msg::write_error_response(
							&mut out,
							&PgError::in_failed_transaction(
								"current transaction is aborted, commands ignored until end of transaction block",
							),
						);
						break;
					}
					// A command PostgreSQL refuses in a transaction block is refused here as a
					// statement of this string, which is a block when it holds several.
					let refusal = if unsplit {
						self.block_rule_text_refusal(trimmed_stmt, multi_command)
					} else {
						self.block_rule_refusal(trimmed_stmt, multi_command)
					};
					if let Some(refusal) = refusal {
						self.note_simple_error(&refusal, &mut out);
						break;
					}
					// `VACUUM` and `ANALYZE` have nothing to do here.
					if let Some(tag) = crate::maintenance::command_tag(trimmed_stmt) {
						self.note_snapshot(Snapshot::of_maintenance(), Stage::Run);
						msg::write_command_complete(&mut out, tag);
						continue;
					}
					let answered_up_to = out.len();
					let res = self.run_pgsql(trimmed_stmt, &mut out).await;
					// An error the statement answered ends the block even where it was not noted
					// as the error of a transaction.
					if implicit_block && holds_error_response(&out[answered_up_to.min(out.len())..])
					{
						self.txn_failed = true;
					}
					if res.is_err() || self.txn_failed {
						break;
					}
				}
				if implicit_block {
					self.close_implicit_block(&mut out).await;
				}
				// A string of only `;` and comments holds no statement.
				if !has_statement && out.is_empty() {
					msg::write_empty_query_response(&mut out);
				}
			}
			Dialect::MySql => {
				for stmt in split_statements(remaining) {
					let trimmed_stmt = stmt.trim();
					if trimmed_stmt.is_empty() {
						continue;
					}
					if let Some(control) = self.classify_control(trimmed_stmt) {
						// A control statement that fails ends the transaction like any other
						// statement of the string, so nothing written before it is kept.
						if let Err(err) = self.execute_control(control, &mut out).await {
							self.note_simple_error(&err, &mut out);
							break;
						}
						continue;
					}
					if self.txn_failed {
						msg::write_error_response(
							&mut out,
							&PgError::in_failed_transaction(
								"current transaction is aborted, commands ignored until end of transaction block",
							),
						);
						break;
					}
					let res = self.run_mysql(trimmed_stmt, &mut out).await;
					if res.is_err() || self.txn_failed {
						break;
					}
				}
			}
			Dialect::Gql => {
				if self.transaction.is_some() {
					self.note_simple_error(
						&PgError::feature_not_supported(
							"GQL queries cannot run inside an interactive transaction",
						),
						&mut out,
					);
				} else {
					let _ = self.run_gql(trimmed, &mut out).await;
				}
			}
		}
		self.finish_query(out).await
	}

	/// Runs `PREPARE`, `DEALLOCATE` and the first half of `EXECUTE` against the connection's
	/// SQL-level prepared statements. An `EXECUTE` answers with the statement its arguments make,
	/// for the caller to run in its place.
	fn sql_prepared_step(
		&mut self,
		stmt: &str,
		out: &mut BytesMut,
	) -> Result<SqlPreparedStep, PgError> {
		let first = statements::first_word(stmt);
		if !["prepare", "execute", "deallocate"].iter().any(|kw| first.eq_ignore_ascii_case(kw)) {
			return Ok(SqlPreparedStep::NotOurs);
		}
		let Ok(parsed) = surrealdb_pgsql::parse_statement(stmt) else {
			return Ok(SqlPreparedStep::NotOurs);
		};
		self.note_snapshot(Snapshot::of_statement(&parsed), Stage::Run);
		let source = |span: surrealdb_pgsql::Span| stmt.get(span.start as usize..span.end as usize);
		if let PgStatement::Prepare(prepare) = &parsed {
			let Some(text) = source(prepare.statement.span()) else {
				return Ok(SqlPreparedStep::NotOurs);
			};
			let preparable = matches!(
				prepare.statement.as_ref(),
				PgStatement::Select(_)
					| PgStatement::Insert(_)
					| PgStatement::Update(_)
					| PgStatement::Delete(_)
			);
			if !preparable {
				return Err(PgError::new(
					"42601",
					"a prepared statement is a SELECT, INSERT, UPDATE or DELETE",
				));
			}
			let types: Vec<String> = prepare
				.param_types
				.iter()
				.filter_map(|ty| source(ty.span).map(str::to_string))
				.collect();
			match self.sql_prepared.prepare(&prepare.name, text.to_string(), types) {
				Ok(()) => {}
				Err(PrepareError::Exists) => {
					return Err(PgError::new(
						"42P05",
						format!("prepared statement \"{}\" already exists", prepare.name),
					));
				}
				Err(PrepareError::Full) => {
					return Err(PgError::new("54000", "too many prepared statements"));
				}
				Err(PrepareError::TooManyParameters) => {
					return Err(PgError::new(
						"54000",
						"too many parameters in a prepared statement",
					));
				}
			}
			msg::write_command_complete(out, "PREPARE");
			Ok(SqlPreparedStep::Done)
		} else if let PgStatement::Deallocate(dealloc) = &parsed {
			self.handle_deallocate(dealloc.name.as_deref(), out)?;
			Ok(SqlPreparedStep::Done)
		} else if let PgStatement::Execute(execute) = &parsed {
			let arguments: Vec<Argument> = execute
				.params
				.iter()
				.filter_map(|param| source(param.span()).map(Argument::new))
				.collect();
			match self.sql_prepared.bind(&execute.name, &arguments) {
				None => Err(missing_sql_statement(&execute.name)),
				Some(Ok(bound)) => Ok(SqlPreparedStep::Run(bound)),
				Some(Err(BindError::WrongCount)) => Err(PgError::new(
					"42601",
					format!(
						"wrong number of parameters for prepared statement \"{}\"",
						execute.name
					),
				)),
				Some(Err(BindError::Unbound(name))) => {
					Err(PgError::new("42703", format!("column \"{name}\" does not exist")))
				}
				Some(Err(BindError::TooLarge)) => {
					Err(PgError::new("54000", "the statement an EXECUTE makes is too large"))
				}
				Some(Err(BindError::Reused(n))) => Err(PgError::feature_not_supported(format!(
					"the argument for parameter ${n} must be a single value, as the statement reads it more than once"
				))),
			}
		} else {
			Ok(SqlPreparedStep::NotOurs)
		}
	}

	async fn run_pgsql(&mut self, sql: &str, out: &mut BytesMut) -> Result<()> {
		self.note_engine_use();
		global_metrics().record_query(SqlDialect::Postgres);
		if let Err(err) = self.refresh_statement_snapshot().await {
			self.note_simple_error(&err, out);
			return Ok(());
		}
		let mut descriptor = None;
		let mut wildcard_types = WildcardTypes::default();
		let mut write_kind = None;
		let mut returns_rows = true;
		let mut parsed_stmts: Option<Arc<[PgStatement]>> = None;
		if let Ok(stmts) = surrealdb_pgsql::parse_statements(sql) {
			if let Some(PgStatement::Copy(copy)) = stmts.first() {
				if let Err(error) = self.check_pgsql_operators(&stmts[0], &[]).await {
					self.note_simple_error(&error, out);
					return Ok(());
				}
				return self.run_copy(copy, out).await;
			}
			// Results are matched to statements only for a lone statement; a text that holds
			// several is answered as a query.
			if let [stmt] = stmts.as_slice()
				&& let Some((kind, rows)) = StatementKind::of_pg_command(stmt)
			{
				write_kind = Some(kind);
				returns_rows = rows;
			}
			let lone = stmts.len() == 1;
			let mut catalog = MemoryCatalog::new();
			if let Some(db) = &self.session.db {
				catalog.set_database(Some(db.clone()));
			}
			let policy = DialectPolicy::postgres();
			for stmt in &stmts {
				if let Err(error) = self.check_pgsql_operators(stmt, &[]).await {
					self.note_simple_error(&error, out);
					return Ok(());
				}
				match self.describe_pgsql_write(stmt, &[], false).await {
					Ok(Some(metadata)) => {
						descriptor = metadata.result;
						wildcard_types = WildcardTypes::of(
							&metadata.wildcard_types,
							&metadata.wildcard_declared,
						);
					}
					Ok(None) => {}
					Err(error) => {
						self.note_simple_error(&error, out);
						return Ok(());
					}
				}
				match stmt {
					PgStatement::Select(select) => {
						let (catalog, bound) = match self.analyse_pgsql_select(select, &[]).await {
							Ok(analysis) => analysis,
							Err(err) => {
								self.note_simple_error(&err, out);
								return Ok(());
							}
						};

						match bound {
							Ok(bound) => {
								if descriptor.is_none() {
									descriptor = bound.describe_static(&catalog, &policy);
									wildcard_types = WildcardTypes::of(
										&bound.wildcard_column_types(&catalog),
										&bound.wildcard_declared_sql_types(&catalog),
									);
								}
							}
							Err(e) => {
								self.note_simple_error(
									&PgError::new(e.pg_sqlstate(), e.to_string()),
									out,
								);
								return Ok(());
							}
						}
					}
					PgStatement::Insert(insert) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&insert.relation.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::Update(update) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&update.relation.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::Delete(delete) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&delete.relation.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::Truncate(truncate) => {
						for table in &truncate.tables {
							if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
								&table.parts,
								Some(&catalog),
							) {
								self.note_simple_error(&PgError::unresolved_table(&e), out);
								return Ok(());
							}
						}
					}
					PgStatement::CreateTableAs(ctas) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&ctas.name.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::CreateTable(create) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&create.name.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::Drop(drop) => {
						for name in &drop.names {
							if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
								&name.parts,
								Some(&catalog),
							) {
								self.note_simple_error(&PgError::unresolved_table(&e), out);
								return Ok(());
							}
						}
					}
					PgStatement::CreateIndex(idx) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&idx.table.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::RefreshMaterializedView(refresh) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&refresh.name.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::CreateView(view) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&view.name.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
						for tr in &view.query.from {
							if let TableRef::Table {
								name,
								..
							} = tr && let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
								&name.parts,
								Some(&catalog),
							) {
								self.note_simple_error(&PgError::unresolved_table(&e), out);
								return Ok(());
							}
						}
					}
					PgStatement::AlterTable(alter) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&alter.name.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					// The table of a column is named by the parts before the column.
					PgStatement::CommentOn(comment) => {
						let table = match comment.object_type {
							CommentObjectType::Table
							| CommentObjectType::View
							| CommentObjectType::MaterializedView => Some(comment.name.parts.as_slice()),
							CommentObjectType::Column => {
								comment.name.parts.split_last().map(|(_, table)| table)
							}
							CommentObjectType::Index
							| CommentObjectType::Schema
							| CommentObjectType::Type
							| CommentObjectType::Domain
							| CommentObjectType::Sequence => None,
						};
						if let Some(table) = table
							&& let Err(e) =
								surrealdb_sqlplan::resolve_pgsql_table_name(table, Some(&catalog))
						{
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::Grant(grant) => {
						for table in &grant.tables {
							if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
								&table.parts,
								Some(&catalog),
							) {
								self.note_simple_error(&PgError::unresolved_table(&e), out);
								return Ok(());
							}
						}
					}
					PgStatement::Revoke(revoke) => {
						for table in &revoke.tables {
							if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
								&table.parts,
								Some(&catalog),
							) {
								self.note_simple_error(&PgError::unresolved_table(&e), out);
								return Ok(());
							}
						}
					}
					PgStatement::CreatePolicy(policy) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&policy.table.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::AlterPolicy(policy) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&policy.table.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::DropPolicy(policy) => {
						if let Err(e) = surrealdb_sqlplan::resolve_pgsql_table_name(
							&policy.table.parts,
							Some(&catalog),
						) {
							self.note_simple_error(&PgError::unresolved_table(&e), out);
							return Ok(());
						}
					}
					PgStatement::CreateRole(_)
					| PgStatement::AlterRole(_)
					| PgStatement::DropRole(_)
					| PgStatement::Do(_)
					| PgStatement::AlterIndex(_) => {}
					PgStatement::Copy(_)
					| PgStatement::CreateSchema(_)
					| PgStatement::CreateDatabase(_)
					| PgStatement::DropDatabase(_)
					| PgStatement::CreateExtension(_)
					| PgStatement::CreateType(_)
					| PgStatement::AlterType(_)
					| PgStatement::CreateDomain(_)
					| PgStatement::CreateSequence(_)
					| PgStatement::AlterSequence(_)
					| PgStatement::AlterDomain(_)
					| PgStatement::CreateCompositeType(_)
					| PgStatement::Transaction(_)
					| PgStatement::Set(_)
					| PgStatement::Show(_)
					| PgStatement::Reset(_)
					| PgStatement::Discard(_)
					| PgStatement::Explain(_)
					| PgStatement::Prepare(_)
					| PgStatement::Execute(_)
					| PgStatement::Deallocate(_)
					| PgStatement::CreatePropertyGraph(_)
					| PgStatement::DropPropertyGraph(_)
					| PgStatement::Unsupported(_)
					| PgStatement::Empty => {}
				}
			}
			// The declared types of one statement's `*` columns say nothing of another's, and the
			// results of several are not matched to their statements, so only a lone statement's
			// result is typed from its declarations.
			if !lone {
				wildcard_types.clear();
			}
			parsed_stmts = Some(Arc::from(stmts));
		}
		let cancel = self.arm_cancel();
		let source = match parsed_stmts {
			Some(stmts) => QuerySource::pgsql_ast(stmts),
			None => QuerySource::pgsql(sql),
		};
		let req = QueryRequest::new(source, &self.session)
			.with_optional_transaction(self.transaction.clone())
			.with_cancel(cancel.clone());
		match self.run_request(req, cancel).await {
			Ok(results) => {
				// A command that returns no rows answers with one CommandComplete,
				// however many statements it lowers to (none, for one the engine
				// has nothing to run): the records its lowering answers with are an
				// implementation detail, and a driver reads the affected-row count
				// from the tag. Only INSERT, UPDATE and DELETE carry a count, and each
				// lowers to one statement whose records are the rows written; the
				// statements a DDL command lowers to change the schema and no tag
				// counts them, so the counts of several statements are never added
				// up. A statement that fails answers with its error alone.
				if let Some(kind) = write_kind
					&& !returns_rows
				{
					let mut affected = 0;
					for result in results {
						match result.result {
							Ok(value) => affected = affected_rows(&value),
							Err(err) => {
								self.note_simple_error(&PgError::from(&err), out);
								return Ok(());
							}
						}
					}
					if self.transaction.is_none() {
						self.apply_temp_on_commit_autocommit(out).await;
					}
					msg::write_command_complete(out, &kind.command_tag(affected));
					return Ok(());
				}
				let mut any_err = false;
				for result in results {
					match result.result {
						Ok(value) => {
							let value = self.present(value);
							if let Some(kind) = write_kind {
								let shape = if let Some(desc) = &descriptor {
									shape_result_with_descriptor(desc, value)
								} else {
									shape_result_declared(value, &wildcard_types)
								};
								if !self.emit_shape_with_kind(shape, kind, out).await? {
									break;
								}
								continue;
							}
							let ok = if let Some(desc) = &descriptor {
								self.emit_result_with_descriptor(desc, value, out).await?
							} else {
								let shape = shape_result_declared(value, &wildcard_types);
								self.emit_shape(shape, out).await?
							};
							if !ok {
								break;
							}
						}
						Err(err) => {
							any_err = true;
							self.note_simple_error(&PgError::from(&err), out);
							break;
						}
					}
				}
				if !any_err && self.transaction.is_none() {
					self.apply_temp_on_commit_autocommit(out).await;
				}
			}
			Err(err) => self.note_simple_error(&err, out),
		}
		Ok(())
	}

	async fn run_copy(&mut self, copy: &CopyStmt, out: &mut BytesMut) -> Result<()> {
		match copy.direction {
			CopyDirection::FromStdin => self.run_copy_in(copy, out).await,
			CopyDirection::ToStdout => self.run_copy_out(copy, out).await,
		}
	}

	/// Runs `COPY ... FROM STDIN`. The data is cut into records as it arrives and
	/// inserted a batch at a time, each batch its own statement, so what is held
	/// in memory does not grow with the amount sent. Inside an explicit
	/// transaction the batches belong to it and roll back with it; otherwise the
	/// COPY runs in a transaction of its own that commits at CopyDone, so a COPY
	/// that fails or is aborted leaves no batch behind, and the temporary tables'
	/// `ON COMMIT` actions follow that commit.
	///
	/// The target is resolved against the session's temporary tables as any other
	/// statement's is: an unqualified name or a `pg_temp` one that names one of them
	/// is its backing table.
	async fn run_copy_in(&mut self, copy: &CopyStmt, out: &mut BytesMut) -> Result<()> {
		let mut resolved = PgStatement::Copy(Box::new(copy.clone()));
		if let Err(err) = rewrite_pgsql_statement_for_describe(&mut resolved, &self.session) {
			self.note_simple_error(&PgError::from(&err), out);
			return Ok(());
		}
		let PgStatement::Copy(copy) = &resolved else {
			unreachable!("the temporary-table rewrite keeps a COPY a COPY");
		};
		let (table_name, columns) = match &copy.target {
			CopyTarget::Table {
				table,
				columns,
			} => {
				let name = table.parts.last().cloned().unwrap_or_default();
				(name, columns.clone())
			}
			CopyTarget::Query(_) => {
				self.note_simple_error(
					&PgError::syntax("cannot COPY FROM STDIN into a query"),
					out,
				);
				return Ok(());
			}
		};

		if let Err(err) = self
			.ds
			.check_pgsql_copy_in_security(
				&self.session,
				self.transaction.as_ref(),
				&table_name,
				&columns,
			)
			.await
		{
			self.note_simple_error(&PgError::from(&err), out);
			return Ok(());
		}

		if matches!(copy.options.format, CopyFormat::Binary) {
			return self.run_copy_in_binary(table_name, columns, out).await;
		}

		let is_csv = matches!(copy.options.format, CopyFormat::Csv);
		let format = Format {
			csv: is_csv,
			delimiter: copy.options.delimiter.unwrap_or(if is_csv {
				b','
			} else {
				b'\t'
			}),
			quote: copy.options.quote.unwrap_or(b'"'),
			escape: copy.options.escape.unwrap_or(if is_csv {
				b'"'
			} else {
				b'\\'
			}),
			null: copy.options.null.clone().unwrap_or_else(|| {
				if is_csv {
					String::new()
				} else {
					"\\N".to_string()
				}
			}),
		};
		let has_header = copy.options.header.unwrap_or(false);

		if let Some(err) = copy_options_error(&format) {
			self.note_simple_error(&err, out);
			return Ok(());
		}

		// Wrap autocommit COPY FROM STDIN in a single datastore transaction so mid-stream parse,
		// constraint, CopyFail, or disconnect errors leave zero partial batches committed.
		let owned_txn = self.transaction.is_none();
		if owned_txn {
			match self.ds.transaction(TransactionType::Write).await {
				Ok(tx) => self.transaction = Some(tx),
				Err(err) => {
					self.note_simple_error(&PgError::internal(err.to_string()), out);
					return Ok(());
				}
			}
		}

		let table = surrealdb_types::EscapeSqonIdent(&table_name).to_sql();
		let mut ingest = Ingest::new(format, table_name, table, columns, has_header);

		let result = self.run_copy_in_stream(&mut ingest, owned_txn, out).await;
		if owned_txn && let Some(tx) = self.transaction.take() {
			let _ = tx.cancel().await;
		}
		result
	}

	async fn run_copy_in_stream(
		&mut self,
		ingest: &mut Ingest,
		owned_txn: bool,
		out: &mut BytesMut,
	) -> Result<()> {
		// Send CopyInResponse to client
		msg::write_copy_in_response(out, 0, ingest.columns.len() as i16);
		self.flush(out).await?;

		// The data is cut into records as it arrives and inserted in batches, so
		// what is held in memory does not grow with the amount sent. Once the COPY
		// has failed the rest of the stream is still read, and discarded, up to
		// CopyDone or CopyFail so the connection stays in step.
		let mut pending: Vec<u8> = Vec::new();
		let mut failed = false;
		loop {
			let Some((tag, payload)) = self.read_message(msg::MAX_MESSAGE_SIZE).await? else {
				return Ok(());
			};
			match msg::parse_frontend(tag, &payload)? {
				Frontend::CopyData(data) => {
					if failed || ingest.ended {
						continue;
					}
					pending.extend_from_slice(&data);
					if let Some(err) = self.copy_consume(ingest, &mut pending, false).await {
						failed = true;
						pending = Vec::new();
						if owned_txn && let Some(tx) = self.transaction.take() {
							let _ = tx.cancel().await;
						}
						self.note_simple_error(&err, out);
						self.flush(out).await?;
					}
				}
				Frontend::CopyDone => {
					if !failed {
						let mut err = self.copy_consume(ingest, &mut pending, true).await;
						if err.is_none() {
							err = self.copy_flush_batch(ingest).await;
						}
						if err.is_none() && owned_txn {
							if let Some(tx) = self.transaction.take()
								&& let Err(commit_err) = tx.commit().await
							{
								err = Some(PgError::internal(commit_err.to_string()));
							}
						} else if err.is_some()
							&& owned_txn && let Some(tx) = self.transaction.take()
						{
							let _ = tx.cancel().await;
						}
						match err {
							Some(err) => self.note_simple_error(&err, out),
							None => {
								// A COPY outside a transaction commits its own, so the
								// temporary tables' `ON COMMIT` actions follow it as they
								// follow any other autocommit statement.
								if owned_txn {
									self.apply_temp_on_commit_autocommit(out).await;
								}
								msg::write_command_complete(out, &format!("COPY {}", ingest.total))
							}
						}
					}
					return Ok(());
				}
				Frontend::CopyFail(err_msg) => {
					if owned_txn && let Some(tx) = self.transaction.take() {
						let _ = tx.cancel().await;
					}
					if !failed {
						self.note_simple_error(
							&PgError::new("57014", format!("COPY aborted by client: {err_msg}")),
							out,
						);
					}
					return Ok(());
				}
				Frontend::Sync => {}
				Frontend::Terminate => return Ok(()),
				other @ (Frontend::Query(_)
				| Frontend::Password(_)
				| Frontend::Parse {
					..
				}
				| Frontend::Bind {
					..
				}
				| Frontend::Describe {
					..
				}
				| Frontend::Execute {
					..
				}
				| Frontend::Close {
					..
				}
				| Frontend::Flush
				| Frontend::FunctionCall
				| Frontend::Unknown(_)) => {
					if owned_txn && let Some(tx) = self.transaction.take() {
						let _ = tx.cancel().await;
					}
					if !failed {
						self.note_simple_error(
							&PgError::protocol(format!("unexpected message {other:?} during COPY")),
							out,
						);
					}
					return Ok(());
				}
			}
		}
	}

	/// Parses and inserts the complete records in `pending`, dropping them from
	/// it. Unless `finish` is set, input stops being consumed once fewer than
	/// [`SLICE_BYTES`] of complete records remain, so records are handled in
	/// slices; `finish` takes everything, including a final record that has no
	/// newline. Returns the error that ends the COPY, if any.
	async fn copy_consume(
		&mut self,
		ingest: &mut Ingest,
		pending: &mut Vec<u8>,
		finish: bool,
	) -> Option<PgError> {
		let min = if finish {
			usize::MAX
		} else {
			SLICE_BYTES
		};
		let mut consumed = 0;
		let outcome = loop {
			if ingest.ended {
				consumed = pending.len();
				break None;
			}
			let rest = &pending[consumed..];
			if rest.is_empty() {
				break None;
			}
			let end = match ingest.format.scan(rest, min, &mut ingest.scan) {
				Scan::Boundary(end) => end,
				Scan::NeedMore if finish => rest.len(),
				Scan::NeedMore => break None,
				Scan::TooLong {
					complete,
				} => {
					// The records ahead of the overlong one are whole: take them first, since one
					// may be the end marker, which makes whatever follows it irrelevant.
					if complete > 0 {
						match ingest.format.parse_records(&rest[..complete], &mut ingest.ended) {
							Ok(rows) => {
								consumed += complete;
								if let Some(err) = self.copy_add_rows(ingest, rows).await {
									break Some(err);
								}
							}
							Err(err) => break Some(err.into_pg()),
						}
						if ingest.ended {
							continue;
						}
					}
					break Some(PgError::new(
						"54000",
						format!("COPY record exceeds the limit of {MAX_RECORD_BYTES} bytes"),
					));
				}
			};
			let rows = match ingest.format.parse_records(&rest[..end], &mut ingest.ended) {
				Ok(rows) => rows,
				Err(err) => break Some(err.into_pg()),
			};
			consumed += end;
			if let Some(err) = self.copy_add_rows(ingest, rows).await {
				break Some(err);
			}
		};
		pending.drain(..consumed);
		// A large message leaves its room behind; give it back once it is not needed.
		if pending.capacity() > 4 * (SLICE_BYTES + MAX_RECORD_BYTES) {
			pending.shrink_to(SLICE_BYTES + MAX_RECORD_BYTES);
		}
		outcome
	}

	/// Adds parsed rows to the batch, inserting a batch each time one fills up.
	async fn copy_add_rows(&mut self, ingest: &mut Ingest, rows: Vec<Row>) -> Option<PgError> {
		for row in rows {
			if ingest.header_pending {
				ingest.header_pending = false;
				if ingest.columns.is_empty() {
					ingest.columns = row.into_iter().map(|c| c.unwrap_or_default()).collect();
				}
				continue;
			}
			if !ingest.columns_settled {
				ingest.columns_settled = true;
				if ingest.columns.is_empty()
					&& let Some(err) = self.copy_discover_columns(ingest).await
				{
					return Some(err);
				}
				while ingest.columns.len() < row.len() {
					ingest.columns.push(format!("col_{}", ingest.columns.len() + 1));
				}
				ingest.key_lens =
					ingest.columns.iter().map(|c| surql_object_key(c).len()).collect();
				let links = match self
					.ds
					.record_link_columns(
						&self.session,
						self.transaction.as_ref(),
						&ingest.table_name,
					)
					.await
				{
					Ok(links) => links,
					Err(err) => return Some(PgError::from(&err)),
				};
				ingest.links = ingest
					.columns
					.iter()
					.map(|column| {
						links
							.iter()
							.find(|(name, _, _)| name == column)
							.map(|(_, to, admits_none)| (to.clone(), *admits_none))
					})
					.collect();
				let (col_types, record_id_column) = match self
					.ds
					.table_column_types(
						&self.session,
						self.transaction.as_ref(),
						&ingest.table_name,
					)
					.await
				{
					Ok(col_types) => col_types,
					Err(err) => return Some(PgError::from(&err)),
				};
				ingest.record_id_column = record_id_column;
				ingest.col_types = ingest
					.columns
					.iter()
					.map(|column| {
						col_types.iter().find(|(name, _)| name == column).map(|(_, ty)| *ty)
					})
					.collect();
			}
			ingest.batch_bytes += row_cost(&row, &ingest.key_lens);
			ingest.batch.push(row);
			if (ingest.batch.len() >= BATCH_ROWS || ingest.batch_bytes >= BATCH_BYTES)
				&& let Some(err) = self.copy_flush_batch(ingest).await
			{
				return Some(err);
			}
		}
		None
	}

	/// Looks up the target table's column names, for a COPY that names none. A
	/// table with no columns on record leaves the names to be generated.
	async fn copy_discover_columns(&mut self, ingest: &mut Ingest) -> Option<PgError> {
		let col_query = match ingest.table_name.split_once('.') {
			Some((schema, local)) if !schema.is_empty() && schema != "public" => format!(
				"SELECT column_name FROM information_schema.columns WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position;",
				pg_string_literal(schema),
				pg_string_literal(local)
			),
			_ => copy_column_lookup_query(&ingest.table_name),
		};
		let req = QueryRequest::new(QuerySource::pgsql(&col_query), &self.session)
			.with_optional_transaction(self.transaction.clone());
		let mut results = match self.ds.run(req).await {
			Ok(results) => results,
			Err(err) => return Some(PgError::from(&err)),
		};
		match results.pop().map(|r| r.result) {
			Some(Ok(Value::Array(arr))) => {
				for item in arr {
					if let Value::Object(obj) = item
						&& let Some(Value::String(c)) = obj.get("column_name")
					{
						ingest.columns.push(c.clone());
					}
				}
				None
			}
			Some(Err(err)) => Some(PgError::from(&err)),
			_ => None,
		}
	}

	/// Inserts the batched rows, as one statement, and empties the batch.
	///
	/// Builds native `surrealdb_types::Value` row objects directly and binds them to a constant
	/// parameterised `INSERT INTO <table> $__bulk_rows RETURN NONE;` query so SurrealDB's parser
	/// and IR plan cache are reused across batches. Falls back to text-SQL rendering if any cell
	/// cannot be parsed natively so malformed-input diagnostics remain unchanged.
	async fn copy_flush_batch(&mut self, ingest: &mut Ingest) -> Option<PgError> {
		if ingest.batch.is_empty() {
			return None;
		}
		let rows = std::mem::take(&mut ingest.batch);
		ingest.batch_bytes = 0;

		if let Some(objects) = copy_rows_to_values(&rows, ingest) {
			let q = format!("INSERT INTO {} $__bulk_rows RETURN NONE;", ingest.table);
			let mut vars = surrealdb_types::Variables::new();
			vars.insert(
				"__bulk_rows",
				surrealdb_types::Value::Array(surrealdb_types::Array::from(objects)),
			);
			let cancel = self.arm_cancel();
			let req = QueryRequest::new(QuerySource::text(&q), &self.session)
				.with_variables(Some(vars))
				.with_optional_transaction(self.transaction.clone())
				.with_cancel(cancel.clone());
			match self.run_request(req, cancel).await {
				Ok(results) => {
					for res in results {
						if let Err(err) = res.result {
							return Some(PgError::from(&err));
						}
					}
				}
				Err(err) => return Some(err),
			}
			ingest.total += rows.len();
			return None;
		}

		let mut q = format!("INSERT INTO {} [", ingest.table);
		for (i, row) in rows.iter().enumerate() {
			if i > 0 {
				q.push_str(", ");
			}
			q.push('{');
			for (j, val) in row.iter().enumerate() {
				if j > 0 {
					q.push_str(", ");
				}
				let col = ingest.columns.get(j).map(|s| s.as_str()).unwrap_or("col");
				let stored_col = if ingest.record_id_column.as_deref() == Some(col) {
					"id"
				} else {
					col
				};
				let literal = match ingest.links.get(j) {
					Some(Some((target, admits_none))) => {
						link_to_surrealql(val, target, *admits_none)
					}
					_ => match ingest.col_types.get(j) {
						Some(Some(sql_type)) => typed_value_to_surrealql(val, *sql_type),
						_ => value_to_surrealql(val),
					},
				};
				q.push_str(&format!("{}: {}", surql_object_key(stored_col), literal));
			}
			q.push('}');
		}
		q.push_str("] RETURN NONE;");
		let cancel = self.arm_cancel();
		let req = QueryRequest::new(QuerySource::text(&q), &self.session)
			.with_optional_transaction(self.transaction.clone())
			.with_cancel(cancel.clone());
		match self.run_request(req, cancel).await {
			Ok(results) => {
				for res in results {
					if let Err(err) = res.result {
						return Some(PgError::from(&err));
					}
				}
			}
			Err(err) => return Some(err),
		}
		ingest.total += rows.len();
		None
	}

	/// Runs `COPY ... FROM STDIN WITH (FORMAT binary)`.
	async fn run_copy_in_binary(
		&mut self,
		table_name: String,
		columns: Vec<String>,
		out: &mut BytesMut,
	) -> Result<()> {
		let owned_txn = self.transaction.is_none();
		if owned_txn {
			match self.ds.transaction(TransactionType::Write).await {
				Ok(tx) => self.transaction = Some(tx),
				Err(err) => {
					self.note_simple_error(&PgError::internal(err.to_string()), out);
					return Ok(());
				}
			}
		}

		let table = surrealdb_types::EscapeSqonIdent(&table_name).to_sql();
		let format = Format {
			csv: false,
			delimiter: b'\t',
			quote: b'"',
			escape: b'\\',
			null: "\\N".to_string(),
		};
		let mut ingest = Ingest::new(format, table_name, table, columns, false);
		let result = self.run_copy_in_binary_stream(&mut ingest, owned_txn, out).await;
		if owned_txn && let Some(tx) = self.transaction.take() {
			let _ = tx.cancel().await;
		}
		result
	}

	async fn run_copy_in_binary_stream(
		&mut self,
		ingest: &mut Ingest,
		owned_txn: bool,
		out: &mut BytesMut,
	) -> Result<()> {
		if ingest.columns.is_empty()
			&& let Some(err) = self.copy_discover_columns(ingest).await
		{
			if owned_txn && let Some(tx) = self.transaction.take() {
				let _ = tx.cancel().await;
			}
			self.note_simple_error(&err, out);
			return Ok(());
		}
		if let Some(err) = self.copy_settle_metadata(ingest).await {
			if owned_txn && let Some(tx) = self.transaction.take() {
				let _ = tx.cancel().await;
			}
			self.note_simple_error(&err, out);
			return Ok(());
		}
		ingest.columns_settled = true;

		msg::write_copy_in_response(out, 1, ingest.columns.len() as i16);
		self.flush(out).await?;

		let mut pending: Vec<u8> = Vec::new();
		let mut header_parsed = false;
		let mut failed = false;
		loop {
			let Some((tag, payload)) = self.read_message(msg::MAX_MESSAGE_SIZE).await? else {
				return Ok(());
			};
			match msg::parse_frontend(tag, &payload)? {
				Frontend::CopyData(data) => {
					if failed || ingest.ended {
						continue;
					}
					pending.extend_from_slice(&data);
					if let Some(err) = self
						.copy_consume_binary(ingest, &mut pending, &mut header_parsed, false)
						.await
					{
						failed = true;
						pending.clear();
						if owned_txn && let Some(tx) = self.transaction.take() {
							let _ = tx.cancel().await;
						}
						self.note_simple_error(&err, out);
						self.flush(out).await?;
					}
				}
				Frontend::CopyDone => {
					if !failed {
						let mut err = self
							.copy_consume_binary(ingest, &mut pending, &mut header_parsed, true)
							.await;
						if err.is_none() {
							err = self.copy_flush_batch(ingest).await;
						}
						if err.is_none() && owned_txn {
							if let Some(tx) = self.transaction.take()
								&& let Err(commit_err) = tx.commit().await
							{
								err = Some(PgError::internal(commit_err.to_string()));
							}
						} else if err.is_some()
							&& owned_txn && let Some(tx) = self.transaction.take()
						{
							let _ = tx.cancel().await;
						}
						match err {
							Some(err) => self.note_simple_error(&err, out),
							None => {
								// A COPY outside a transaction commits its own, so the
								// temporary tables' `ON COMMIT` actions follow it as they
								// follow any other autocommit statement.
								if owned_txn {
									self.apply_temp_on_commit_autocommit(out).await;
								}
								msg::write_command_complete(out, &format!("COPY {}", ingest.total))
							}
						}
					}
					return Ok(());
				}
				Frontend::CopyFail(err_msg) => {
					if owned_txn && let Some(tx) = self.transaction.take() {
						let _ = tx.cancel().await;
					}
					if !failed {
						self.note_simple_error(
							&PgError::new("57014", format!("COPY aborted by client: {err_msg}")),
							out,
						);
					}
					return Ok(());
				}
				Frontend::Sync => {}
				Frontend::Terminate => return Ok(()),
				other @ (Frontend::Query(_)
				| Frontend::Password(_)
				| Frontend::Parse {
					..
				}
				| Frontend::Bind {
					..
				}
				| Frontend::Describe {
					..
				}
				| Frontend::Execute {
					..
				}
				| Frontend::Close {
					..
				}
				| Frontend::Flush
				| Frontend::FunctionCall
				| Frontend::Unknown(_)) => {
					if owned_txn && let Some(tx) = self.transaction.take() {
						let _ = tx.cancel().await;
					}
					if !failed {
						self.note_simple_error(
							&PgError::protocol(format!("unexpected message {other:?} during COPY")),
							out,
						);
					}
					return Ok(());
				}
			}
		}
	}

	async fn copy_settle_metadata(&mut self, ingest: &mut Ingest) -> Option<PgError> {
		ingest.key_lens = ingest.columns.iter().map(|c| surql_object_key(c).len()).collect();
		let links = match self
			.ds
			.record_link_columns(&self.session, self.transaction.as_ref(), &ingest.table_name)
			.await
		{
			Ok(links) => links,
			Err(err) => return Some(PgError::from(&err)),
		};
		ingest.links = ingest
			.columns
			.iter()
			.map(|column| {
				links
					.iter()
					.find(|(name, _, _)| name == column)
					.map(|(_, to, admits_none)| (to.clone(), *admits_none))
			})
			.collect();
		let (col_types, record_id_column) = match self
			.ds
			.table_column_types(&self.session, self.transaction.as_ref(), &ingest.table_name)
			.await
		{
			Ok(col_types) => col_types,
			Err(err) => return Some(PgError::from(&err)),
		};
		ingest.record_id_column = record_id_column;
		ingest.col_types = ingest
			.columns
			.iter()
			.map(|column| col_types.iter().find(|(name, _)| name == column).map(|(_, ty)| *ty))
			.collect();
		None
	}

	async fn copy_consume_binary(
		&mut self,
		ingest: &mut Ingest,
		pending: &mut Vec<u8>,
		header_parsed: &mut bool,
		finish: bool,
	) -> Option<PgError> {
		let mut pos = 0usize;
		if !*header_parsed {
			if pending.len() < 19 {
				if finish {
					return Some(PgError::new("22P04", "COPY file signature not recognized"));
				}
				return None;
			}
			if &pending[..11] != PG_COPY_BINARY_SIGNATURE {
				return Some(PgError::new("22P04", "COPY file signature not recognized"));
			}
			let flags = u32::from_be_bytes([pending[11], pending[12], pending[13], pending[14]]);
			if (flags & 0xffff_0000) != 0 {
				return Some(PgError::feature_not_supported(
					"unrecognized critical flags in COPY file header",
				));
			}
			let ext_len = i32::from_be_bytes([pending[15], pending[16], pending[17], pending[18]]);
			if ext_len < 0 {
				return Some(PgError::new("22P04", "invalid COPY header extension length"));
			}
			if ext_len as usize > MAX_RECORD_BYTES {
				return Some(PgError::new(
					"54000",
					format!("COPY header extension exceeds the limit of {MAX_RECORD_BYTES} bytes"),
				));
			}
			let header_total = 19usize.saturating_add(ext_len as usize);
			if pending.len() < header_total {
				if finish {
					return Some(PgError::new("22P04", "unexpected EOF in COPY header"));
				}
				return None;
			}
			pos = header_total;
			*header_parsed = true;
		}

		let mut rows: Vec<Row> = Vec::new();
		while !ingest.ended {
			if pending.len() - pos < 2 {
				if finish && pending.len() > pos {
					return Some(PgError::new("22P04", "unexpected EOF in COPY binary data"));
				}
				break;
			}
			let field_count = i16::from_be_bytes([pending[pos], pending[pos + 1]]);
			if field_count == -1 {
				pos += 2;
				ingest.ended = true;
				break;
			}
			if field_count < 0 {
				return Some(PgError::new("22P04", "invalid COPY tuple field count"));
			}
			let nfields = field_count as usize;
			if nfields > MAX_FIELDS {
				return Some(DataError::TooManyFields.into_pg());
			}
			if !ingest.columns.is_empty() && nfields != ingest.columns.len() {
				return Some(PgError::new(
					"22P04",
					format!("row field count is {nfields}, expected {}", ingest.columns.len()),
				));
			}
			// Check whether the complete tuple has arrived before consuming it.
			let mut scan = pos + 2;
			let mut complete = true;
			let mut field_spans: Vec<Option<(usize, usize)>> = Vec::with_capacity(nfields);
			for _ in 0..nfields {
				if pending.len() - scan < 4 {
					complete = false;
					break;
				}
				let flen = i32::from_be_bytes([
					pending[scan],
					pending[scan + 1],
					pending[scan + 2],
					pending[scan + 3],
				]);
				scan += 4;
				if flen == -1 {
					field_spans.push(None);
				} else if flen < 0 {
					return Some(PgError::new("22P04", "invalid COPY field length"));
				} else {
					let ulen = flen as usize;
					// The tuple is refused as soon as its length is known to pass the limit, so
					// `pending` never waits for more than one tuple of at most that length.
					if (scan - pos).saturating_add(ulen) > MAX_RECORD_BYTES {
						return Some(PgError::new(
							"54000",
							format!("COPY record exceeds the limit of {MAX_RECORD_BYTES} bytes"),
						));
					}
					if pending.len() - scan < ulen {
						complete = false;
						break;
					}
					field_spans.push(Some((scan, scan + ulen)));
					scan += ulen;
				}
			}
			if !complete {
				if finish {
					return Some(PgError::new("22P04", "unexpected EOF in COPY binary data"));
				}
				break;
			}
			let mut row: Row = Vec::with_capacity(nfields);
			for (idx, span) in field_spans.into_iter().enumerate() {
				match span {
					None => row.push(None),
					Some((start, end)) => {
						let pg_ty = ingest
							.col_types
							.get(idx)
							.and_then(|t| *t)
							.map(PgType::from_sql_type)
							.unwrap_or(PgType::Text);
						let decoded = match encode::decode_binary(&pending[start..end], pg_ty.oid())
						{
							Ok(v) => v,
							Err(err) => return Some(err),
						};
						let text_bytes = match encode::encode_text_in(
							decoded,
							&pg_ty,
							crate::time_zone::Zone::UTC,
						) {
							Ok(b) => b,
							Err(err) => return Some(err),
						};
						row.push(Some(String::from_utf8_lossy(&text_bytes).into_owned()));
					}
				}
			}
			pos = scan;
			rows.push(row);
		}

		pending.drain(..pos);
		// A large message leaves its room behind; give it back once it is not needed.
		if pending.capacity() > 4 * (SLICE_BYTES + MAX_RECORD_BYTES) {
			pending.shrink_to(SLICE_BYTES + MAX_RECORD_BYTES);
		}
		if !rows.is_empty()
			&& let Some(err) = self.copy_add_rows(ingest, rows).await
		{
			return Some(err);
		}
		if finish && !ingest.ended {
			return Some(PgError::new("22P04", "unexpected EOF in COPY binary data"));
		}
		None
	}

	async fn run_copy_out(&mut self, copy: &CopyStmt, out: &mut BytesMut) -> Result<()> {
		let is_binary = matches!(copy.options.format, CopyFormat::Binary);
		let (sql, select_stmt) = match &copy.target {
			CopyTarget::Query(query) => (format!("{query};"), Some(query.clone())),
			CopyTarget::Table {
				table,
				columns,
			} => {
				let tbl_name = pg_ident(table.parts.last().map(String::as_str).unwrap_or_default());
				let sql = if columns.is_empty() {
					format!("SELECT * FROM {tbl_name};")
				} else {
					let cols = columns.iter().map(|c| pg_ident(c)).collect::<Vec<_>>().join(", ");
					format!("SELECT {cols} FROM {tbl_name};")
				};
				let stmt = if let Ok(stmts) = surrealdb_pgsql::parse_statements(&sql) {
					if let Some(PgStatement::Select(s)) = stmts.into_iter().next() {
						Some(s)
					} else {
						None
					}
				} else {
					None
				};
				(sql, stmt)
			}
		};

		let is_csv = matches!(copy.options.format, CopyFormat::Csv);
		let delimiter = copy.options.delimiter.unwrap_or(if is_csv {
			b','
		} else {
			b'\t'
		});
		let quote = copy.options.quote.unwrap_or(b'"');
		let escape = copy.options.escape.unwrap_or(if is_csv {
			b'"'
		} else {
			b'\\'
		});
		let null_str = copy.options.null.as_deref().unwrap_or(if is_csv {
			""
		} else {
			"\\N"
		});
		let has_header = copy.options.header.unwrap_or(false);

		if let Err(err) = self.refresh_statement_snapshot().await {
			self.note_simple_error(&err, out);
			return Ok(());
		}
		let cancel = self.arm_cancel();
		let req = QueryRequest::new(QuerySource::pgsql(&sql), &self.session)
			.with_optional_transaction(self.transaction.clone())
			.with_cancel(cancel.clone());

		let results = match self.run_request(req, cancel).await {
			Ok(r) => r,
			Err(err) => {
				self.note_simple_error(&err, out);
				return Ok(());
			}
		};

		let Some(first_res) = results.into_iter().next() else {
			msg::write_copy_out_response(out, u8::from(is_binary), 0);
			if is_binary {
				let mut hdr = Vec::with_capacity(21);
				hdr.extend_from_slice(PG_COPY_BINARY_SIGNATURE);
				hdr.extend_from_slice(&0i32.to_be_bytes());
				hdr.extend_from_slice(&0i32.to_be_bytes());
				hdr.extend_from_slice(&(-1i16).to_be_bytes());
				msg::write_copy_data(out, &hdr);
			}
			msg::write_copy_done(out);
			msg::write_command_complete(out, "COPY 0");
			return Ok(());
		};

		// The query is lowered by the PostgreSQL front end whatever the connection's dialect, so
		// its record ids are shown as keys throughout.
		let value = match first_res.result {
			Ok(v) => surrealdb_sqlplan::show_record_ids_as_keys(v),
			Err(err) => {
				self.note_simple_error(&PgError::from(&err), out);
				return Ok(());
			}
		};

		let mut descriptor = None;
		let mut wildcard_types = WildcardTypes::default();
		if let Some(s) = &select_stmt
			&& let Ok((catalog, Ok(bound))) = self.analyse_pgsql_select(s, &[]).await
		{
			let policy = DialectPolicy::postgres();
			descriptor = bound.describe_static(&catalog, &policy);
			wildcard_types = WildcardTypes::of(
				&bound.wildcard_column_types(&catalog),
				&bound.wildcard_declared_sql_types(&catalog),
			);
		}

		let shape = if let Some(desc) = &descriptor {
			shape_result_with_descriptor(desc, value)
		} else {
			shape_result_declared(value, &wildcard_types)
		};

		let num_cols = shape.columns.len() as i16;
		if is_binary {
			msg::write_copy_out_response(out, 1, num_cols);
			let mut header = Vec::with_capacity(19);
			header.extend_from_slice(PG_COPY_BINARY_SIGNATURE);
			header.extend_from_slice(&0i32.to_be_bytes());
			header.extend_from_slice(&0i32.to_be_bytes());
			msg::write_copy_data(out, &header);

			let row_count = shape.rows.len();
			for row in shape.rows {
				let mut tuple = Vec::with_capacity(2 + row.len() * 8);
				tuple.extend_from_slice(&(row.len() as i16).to_be_bytes());
				for (i, cell) in row.into_iter().enumerate() {
					let ty = shape.columns.get(i).map(|c| &c.ty).unwrap_or(&PgType::Text);
					match cell {
						None => tuple.extend_from_slice(&(-1i32).to_be_bytes()),
						Some(v) => match encode::encode_binary(v, ty) {
							Ok(bytes) => {
								tuple.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
								tuple.extend_from_slice(&bytes);
							}
							Err(err) => {
								self.note_simple_error(&err, out);
								return Ok(());
							}
						},
					}
				}
				msg::write_copy_data(out, &tuple);
				if out.len() >= FLUSH_THRESHOLD {
					self.flush(out).await?;
				}
			}
			msg::write_copy_data(out, &(-1i16).to_be_bytes());
			msg::write_copy_done(out);
			msg::write_command_complete(out, &format!("COPY {row_count}"));
			return Ok(());
		}

		msg::write_copy_out_response(out, 0, num_cols);

		// Header row
		if is_csv && has_header {
			let header_line = shape
				.columns
				.iter()
				.map(|col| format_csv_cell(&col.name, delimiter, quote, escape, null_str))
				.collect::<Vec<_>>()
				.join(&(delimiter as char).to_string())
				+ "\n";
			msg::write_copy_data(out, header_line.as_bytes());
		}

		// Data rows
		let row_count = shape.rows.len();
		let opts = self.text_format_options();
		for row in shape.rows {
			let line = if is_csv {
				let mut cells = Vec::with_capacity(row.len());
				for (i, cell) in row.into_iter().enumerate() {
					let ty = shape.columns.get(i).map(|c| &c.ty).unwrap_or(&PgType::Text);
					match cell {
						None => cells.push(null_str.to_string()),
						Some(v) => {
							let raw = crate::encode::encode_text_with(v, ty, opts)
								.map(|b| String::from_utf8_lossy(&b).into_owned())
								.unwrap_or_default();
							cells.push(format_csv_cell(&raw, delimiter, quote, escape, null_str));
						}
					}
				}
				cells.join(&(delimiter as char).to_string()) + "\n"
			} else {
				let mut cells = Vec::with_capacity(row.len());
				for (i, cell) in row.into_iter().enumerate() {
					let ty = shape.columns.get(i).map(|c| &c.ty).unwrap_or(&PgType::Text);
					match cell {
						None => cells.push(null_str.to_string()),
						Some(v) => {
							let raw = crate::encode::encode_text_with(v, ty, opts)
								.map(|b| String::from_utf8_lossy(&b).into_owned())
								.unwrap_or_default();
							cells.push(format_text_cell(&raw, delimiter));
						}
					}
				}
				cells.join(&(delimiter as char).to_string()) + "\n"
			};
			msg::write_copy_data(out, line.as_bytes());
			if out.len() >= FLUSH_THRESHOLD {
				self.flush(out).await?;
			}
		}

		msg::write_copy_done(out);
		msg::write_command_complete(out, &format!("COPY {row_count}"));
		Ok(())
	}

	async fn run_mysql(&mut self, sql: &str, out: &mut BytesMut) -> Result<()> {
		global_metrics().record_query(SqlDialect::MySql);
		self.note_engine_use();
		if let Err(err) = self.refresh_statement_snapshot().await {
			self.note_simple_error(&err, out);
			return Ok(());
		}
		let cancel = self.arm_cancel();
		let req = QueryRequest::new(QuerySource::mysql(sql), &self.session)
			.with_optional_transaction(self.transaction.clone())
			.with_cancel(cancel.clone());
		match self.run_request(req, cancel).await {
			Ok(results) => {
				for result in results {
					match result.result {
						Ok(value) => {
							let value = self.present(value);
							if !self.emit_result(value, out).await? {
								break;
							}
						}
						Err(err) => {
							self.note_simple_error(&PgError::from(&err), out);
							break;
						}
					}
				}
			}
			Err(err) => self.note_simple_error(&err, out),
		}
		Ok(())
	}

	/// Execute a GQL query and stream its results (as typed columns, like the
	/// SurrealQL simple path). GQL runs against the current namespace/database.
	async fn run_gql(&mut self, sql: &str, out: &mut BytesMut) -> Result<()> {
		let cancel = self.arm_cancel();
		let req =
			QueryRequest::new(QuerySource::gql(sql), &self.session).with_cancel(cancel.clone());
		match self.run_request(req, cancel).await {
			Ok(results) => {
				for result in results {
					match result.result {
						Ok(value) => {
							if !self.emit_result(value, out).await? {
								break;
							}
						}
						Err(err) => {
							msg::write_error_response(out, &PgError::from(&err));
							break;
						}
					}
				}
			}
			Err(err) => msg::write_error_response(out, &err),
		}
		Ok(())
	}

	/// Begin the datastore transaction behind an interactive transaction, at `isolation` (the
	/// datastore's default for `None`) and read-only or not.
	async fn begin_engine_transaction(
		&self,
		isolation: Option<Isolation>,
		read_only: bool,
	) -> Result<(Arc<Transaction>, Option<AfterCommitWaits>), PgError> {
		let (tx, _) = self
			.ds
			.begin_transaction(
				isolation,
				read_only.then_some(ReadOnlyOptions {
					max_staleness: std::time::Duration::ZERO,
					strict: false,
				}),
			)
			.await
			.map_err(|err| {
				if is_isolation_not_supported(&err) {
					PgError::feature_not_supported(err.to_string())
				} else {
					PgError::internal(err.to_string())
				}
			})?;
		if read_only {
			Ok((tx, None))
		} else {
			let waits = AfterCommitWaits::default();
			let tx = tx.with_conditional_after_commit_waits(&waits);
			Ok((tx, Some(waits)))
		}
	}

	/// Handle `SET TRANSACTION`: the modes it names replace the isolation level and read-only
	/// mode of the open transaction.
	///
	/// The datastore fixes both when a transaction begins, so a change replaces the
	/// transaction `BEGIN` opened, which no statement has run in yet (`txn_queried`) and no
	/// savepoint belongs to: a replacement holds none of the savepoints the connection lists.
	/// Once the transaction has its snapshot (`txn_snapshot`, which [`Snapshot`] decides), a
	/// different isolation level is refused as PostgreSQL refuses it (25001), and so is a
	/// return to read-write. A switch to read-only, which PostgreSQL allows after a statement
	/// and inside a subtransaction, cannot be made once a statement has run in the datastore
	/// transaction or while a savepoint exists, and is refused as unsupported (0A000), leaving
	/// the transaction and its savepoints as they were. `[NOT] DEFERRABLE` is accepted
	/// whatever the isolation level and read mode of the transaction, as PostgreSQL accepts
	/// it, and is recorded for `transaction_deferrable` to report. It changes nothing else:
	/// PostgreSQL acts on it only for a serializable read-only transaction, which it holds
	/// back until its snapshot cannot fail serialization, and the datastore gives that
	/// transaction its snapshot at once. It is refused as PostgreSQL refuses it: in a
	/// subtransaction and once the transaction has its snapshot (25001), whichever value it
	/// names. A read or isolation mode the transaction already has is accepted at any time.
	/// Outside a transaction block PostgreSQL warns and changes nothing.
	async fn set_transaction(
		&mut self,
		read_only: Option<bool>,
		isolation: Option<RequestedIsolation>,
		deferrable: Option<bool>,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		let Some(current) = self.transaction.clone() else {
			msg::write_notice(
				out,
				"25P01",
				"SET TRANSACTION can only be used in transaction blocks",
			);
			msg::write_command_complete(out, "SET");
			return Ok(());
		};
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		let held = self.txn_isolation.unwrap_or(RequestedIsolation::RepeatableRead);
		let wanted = isolation.unwrap_or(held);
		let wanted_read_only = read_only.unwrap_or(self.txn_read_only);
		if wanted != held {
			if self.txn_snapshot {
				return Err(PgError::new(
					"25001",
					"SET TRANSACTION ISOLATION LEVEL must be called before any query",
				));
			}
			if !self.savepoints.is_empty() {
				return Err(PgError::new(
					"25001",
					"SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction",
				));
			}
		}
		if wanted_read_only != self.txn_read_only {
			if !self.savepoints.is_empty() {
				return Err(if wanted_read_only {
					PgError::feature_not_supported(
						"SET TRANSACTION READ ONLY in a subtransaction is not supported: the \
						 read-only mode of a transaction cannot change once a savepoint exists",
					)
				} else {
					PgError::new(
						"25001",
						"cannot set transaction read-write mode inside a read-only transaction",
					)
				});
			}
			if wanted_read_only {
				if self.txn_queried {
					return Err(PgError::feature_not_supported(
						"SET TRANSACTION READ ONLY after a statement of the transaction is not supported",
					));
				}
			} else if self.txn_snapshot {
				return Err(PgError::new(
					"25001",
					"transaction read-write mode must be set before any query",
				));
			}
		}
		if deferrable.is_some() {
			if !self.savepoints.is_empty() {
				return Err(PgError::new(
					"25001",
					"SET TRANSACTION [NOT] DEFERRABLE cannot be called within a subtransaction",
				));
			}
			if self.txn_snapshot {
				return Err(PgError::new(
					"25001",
					"SET TRANSACTION [NOT] DEFERRABLE must be called before any query",
				));
			}
		}
		if wanted.engine() != held.engine() || wanted_read_only != self.txn_read_only {
			let (replacement, waits) =
				self.begin_engine_transaction(Some(wanted.engine()), wanted_read_only).await?;
			let _ = current.cancel().await;
			self.transaction = Some(replacement);
			self.txn_after_commit = waits;
			self.txn_isolation = Some(wanted);
			self.txn_read_only = wanted_read_only;
			self.record_transaction_modes();
		} else if wanted != held {
			self.txn_isolation = Some(wanted);
			self.record_transaction_modes();
		}
		if let Some(deferrable) = deferrable {
			self.txn_deferrable = deferrable;
			self.record_transaction_modes();
		}
		msg::write_command_complete(out, "SET");
		Ok(())
	}

	/// Make the settings `transaction_isolation`, `transaction_read_only` and
	/// `transaction_deferrable` report the modes the open interactive transaction runs with. A
	/// transaction that names no level runs at the datastore's, a snapshot, which PostgreSQL
	/// calls `repeatable read`.
	fn record_transaction_modes(&mut self) {
		let isolation = self.txn_isolation.unwrap_or(RequestedIsolation::RepeatableRead);
		self.gucs.set_transaction_modes(isolation.label(), self.txn_read_only);
		self.gucs.set_transaction_deferrable(self.txn_deferrable);
	}

	/// Handle an intercepted `BEGIN`/`COMMIT`/`ROLLBACK`. Notices and the success
	/// CommandComplete are written to `out`; an actual failure (a transaction
	/// that could not begin or commit) is returned so the caller can report it
	/// and, in the extended protocol, poison the batch.
	async fn handle_transaction_control(
		&mut self,
		op: TxnOp,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		match op {
			TxnOp::Begin {
				read_only,
				isolation,
				deferrable,
			} => {
				if self.transaction.is_some() {
					msg::write_notice(out, "25001", "there is already a transaction in progress");
				} else {
					// A `BEGIN` that names no level takes the session's default.
					let isolation = match isolation {
						Some(isolation) => Some(isolation),
						None => match self.gucs.get("default_transaction_isolation") {
							Some(setting) => Some(isolation_setting(setting)?),
							None => None,
						},
					};
					let (tx, waits) = self
						.begin_engine_transaction(
							isolation.map(RequestedIsolation::engine),
							read_only,
						)
						.await?;
					self.transaction = Some(tx);
					self.txn_after_commit = waits;
					self.txn_isolation = isolation;
					self.txn_read_only = read_only;
					// A `BEGIN` that names no `DEFERRABLE` mode takes the session's default.
					self.txn_deferrable = deferrable.unwrap_or_else(|| {
						self.gucs
							.get("default_transaction_deferrable")
							.and_then(boolean_setting)
							.unwrap_or(false)
					});
					self.txn_snapshot = false;
					self.txn_queried = false;
					self.txn_failed = false;
					self.txn_session_snapshot = Some(self.session.clone());
					self.txn_has_local_session_override = false;
					self.txn_lets.clear();
					self.savepoints.clear();
					self.savepoint_sessions.clear();
					self.txn_temp_snapshot = Some(self.session.temp_tables.snapshot());
					self.savepoint_temps.clear();
					self.pending_listens.clear();
					self.savepoint_notify.clear();
					self.savepoint_cursors.clear();
					self.savepoint_advisory.clear();
					self.savepoint_row_locks.clear();
					self.gucs.begin_transaction();
					self.record_transaction_modes();
				}
				msg::write_command_complete(out, "BEGIN");
			}
			TxnOp::SetTransaction {
				read_only,
				isolation,
				deferrable,
			} => {
				self.set_transaction(read_only, isolation, deferrable, out).await?;
			}
			TxnOp::Commit => {
				self.savepoints.clear();
				self.savepoint_sessions.clear();
				self.savepoint_temps.clear();
				self.savepoint_notify.clear();
				self.savepoint_cursors.clear();
				self.savepoint_advisory.clear();
				self.savepoint_row_locks.clear();
				self.portals.clear();
				self.portal_bytes = 0;
				let had_txn = self.transaction.is_some();
				let after_commit = self.txn_after_commit.take();
				let result = match self.transaction.take() {
					// Committing an aborted transaction rolls it back; report so.
					Some(tx) if self.txn_failed => {
						self.txn_failed = false;
						self.txn_lets.clear();
						if let Some(snap) = self.txn_session_snapshot.take() {
							self.session = snap;
						}
						if let Some(temp_snap) = self.txn_temp_snapshot.take() {
							self.session.temp_tables.restore(temp_snap);
						}
						self.txn_has_local_session_override = false;
						let _ = tx.cancel().await;
						self.sql_cursors.clear();
						self.pending_notifications.clear();
						self.pending_listens.clear();
						let changed = self.gucs.rollback_transaction();
						for (canon, val) in changed {
							msg::write_parameter_status(out, canon, &val);
						}
						msg::write_command_complete(out, "ROLLBACK");
						Ok(())
					}
					Some(tx) => {
						// The transaction was already taken, so on failure
						// ready_status() reports 'I' and the caller emits only the
						// error (no trailing CommandComplete), keeping the sequence valid.
						// The block's settings, identity, LETs, LISTENs and NOTIFYs are
						// applied only once the engine has committed; a refused commit is
						// a rollback and discards them.
						let session_snap = self.txn_session_snapshot.take();
						let local_session_override =
							std::mem::take(&mut self.txn_has_local_session_override);
						let lets = std::mem::take(&mut self.txn_lets);
						let queued_notifications = self.pending_notifications.take();
						let listens = self.pending_listens.take();
						let pending_waits = match after_commit {
							Some(waits) => waits.take().await,
							None => Vec::new(),
						};
						let temp_snap = self.txn_temp_snapshot.take();
						// The block's notifications get a place in the queue of every listener
						// before the engine commits, so a committed notification is never dropped:
						// a block whose notifications do not fit is refused and rolled back, as
						// PostgreSQL fails the commit of a transaction whose notifications its
						// queue cannot hold. They go to the namespace and database the session is
						// in once the block ends.
						let notify_session = match (&session_snap, local_session_override) {
							(Some(snap), true) => snap,
							_ => &self.session,
						};
						// A block that notifies or listens holds the broker's commit order from
						// reserving its notifications' recipients until they are sent and its
						// `LISTEN`s applied, so blocks take effect in the order they commit.
						let commit_order = if queued_notifications.is_empty() && listens.is_empty()
						{
							None
						} else {
							Some(self.notify_broker.commit_order().await)
						};
						let reserved = self.notify_broker.reserve(
							notify_session.ns.as_deref(),
							notify_session.db.as_deref(),
							self.pid,
							&queued_notifications,
							&self.notify_tx,
							&listens,
						);
						let committed = match reserved {
							Ok(delivery) => match tx.commit().await {
								Ok(()) => Ok(delivery),
								Err(err) => Err(PgError::from_commit_error(&err)),
							},
							Err(err) => {
								let _ = tx.cancel().await;
								Err(err)
							}
						};
						match committed {
							Ok(delivery) => {
								// The block's `LISTEN`s take effect before its notifications
								// are sent, so a block that listens and notifies hears itself.
								for action in &listens {
									self.notify_broker.apply(action, self.pid, &self.notify_tx);
								}
								delivery.send();
								drop(commit_order);
								// A block that ran a `SET LOCAL` of the session identity
								// leaves the session as it was at `BEGIN`.
								if local_session_override && let Some(snap) = session_snap {
									self.session = snap;
								}
								self.gucs.commit_transaction();
								// Apply PostgreSQL temporary-table `ON COMMIT DELETE ROWS` and
								// `ON COMMIT DROP` before acknowledging `COMMIT`. Because
								// `__sql_tmp_*` backing tables are invisible to every other
								// connection, running this cleanup immediately after commit is
								// atomic with respect to the session and works even for
								// `READ ONLY` transactions and tables created in the same tx.
								self.apply_temp_on_commit_autocommit(out).await;
								for wait in pending_waits {
									wait.wait(None)
										.await
										.map_err(|err| PgError::from_commit_error(&err))?;
								}
								self.sql_cursors.retain(|_, c| c.with_hold);
								// Captured LETs become session variables only once the
								// transaction that bound them is durable.
								for (name, value) in lets {
									self.session.variables.insert(name, value);
								}
								msg::write_command_complete(out, "COMMIT");
								Ok(())
							}
							Err(err) => {
								drop(commit_order);
								if let Some(snap) = session_snap {
									self.session = snap;
								}
								if let Some(snap) = temp_snap {
									self.session.temp_tables.restore(snap);
								}
								self.sql_cursors.clear();
								let changed = self.gucs.rollback_transaction();
								for (canon, val) in changed {
									msg::write_parameter_status(out, canon, &val);
								}
								Err(err)
							}
						}
					}
					None => {
						msg::write_notice(out, "25P01", "there is no transaction in progress");
						msg::write_command_complete(out, "COMMIT");
						Ok(())
					}
				};
				if had_txn {
					self.advisory.unlock_xact().await;
				}
				result?;
			}
			TxnOp::Rollback => {
				self.savepoints.clear();
				self.savepoint_sessions.clear();
				self.savepoint_temps.clear();
				self.savepoint_notify.clear();
				self.savepoint_cursors.clear();
				self.savepoint_advisory.clear();
				self.savepoint_row_locks.clear();
				self.portals.clear();
				self.portal_bytes = 0;
				if let Some(snap) = self.txn_session_snapshot.take() {
					self.session = snap;
				}
				if let Some(temp_snap) = self.txn_temp_snapshot.take() {
					self.session.temp_tables.restore(temp_snap);
				}
				self.txn_has_local_session_override = false;
				self.txn_lets.clear();
				self.sql_cursors.clear();
				self.pending_notifications.clear();
				self.pending_listens.clear();
				let had_txn = self.transaction.is_some();
				self.txn_after_commit = None;
				match self.transaction.take() {
					Some(tx) => {
						let _ = tx.cancel().await;
						let changed = self.gucs.rollback_transaction();
						for (canon, val) in changed {
							msg::write_parameter_status(out, canon, &val);
						}
					}
					None => {
						msg::write_notice(out, "25P01", "there is no transaction in progress");
					}
				}
				if had_txn {
					self.advisory.unlock_xact().await;
				}
				self.txn_failed = false;
				msg::write_command_complete(out, "ROLLBACK");
			}

			TxnOp::Savepoint(name) => {
				let Some(tx) = self.transaction.as_ref() else {
					return Err(PgError::no_active_transaction(
						"SAVEPOINT can only be used in transaction blocks",
					));
				};
				if self.txn_failed {
					return Err(PgError::in_failed_transaction(
						"current transaction is aborted, commands ignored until end of transaction block",
					));
				}
				tx.new_statement_save_point()
					.await
					.map_err(|err| PgError::internal(err.to_string()))?;
				self.gucs.savepoint(&name);
				self.savepoints.push(name.clone());
				self.savepoint_sessions.push((
					name.clone(),
					self.session.clone(),
					self.txn_lets.len(),
				));
				self.savepoint_temps.push((name.clone(), self.session.temp_tables.snapshot()));
				self.savepoint_cursors.push((name.clone(), self.cursors_declared));
				self.savepoint_advisory.push((name.clone(), self.advisory.xact_holds()));
				self.savepoint_row_locks.push((name.clone(), tx.row_lock_mark()));
				self.savepoint_notify.push((
					name,
					self.pending_listens.len(),
					self.pending_notifications.len(),
				));
				msg::write_command_complete(out, "SAVEPOINT");
			}
			TxnOp::ReleaseSavepoint(name) => {
				let Some(tx) = self.transaction.as_ref() else {
					return Err(PgError::no_active_transaction(
						"RELEASE SAVEPOINT can only be used in transaction blocks",
					));
				};
				if self.txn_failed {
					return Err(PgError::in_failed_transaction(
						"current transaction is aborted, commands ignored until end of transaction block",
					));
				}
				let pos = self.savepoints.iter().rposition(|s| *s == name);
				let Some(idx) = pos else {
					return Err(PgError::invalid_savepoint(format!(
						"savepoint \"{name}\" does not exist"
					)));
				};
				while self.savepoints.len() > idx {
					tx.release_last_save_point()
						.await
						.map_err(|err| PgError::internal(err.to_string()))?;
					self.savepoints.pop();
				}
				if let Some(s_idx) =
					self.savepoint_sessions.iter().rposition(|(s, _, _)| *s == name)
				{
					self.savepoint_sessions.truncate(s_idx);
				}
				if let Some(t_idx) = self.savepoint_temps.iter().rposition(|(s, _)| *s == name) {
					self.savepoint_temps.truncate(t_idx);
				}
				if let Some(l_idx) = self.savepoint_notify.iter().rposition(|(s, _, _)| *s == name)
				{
					self.savepoint_notify.truncate(l_idx);
				}
				if let Some(c_idx) = self.savepoint_cursors.iter().rposition(|(s, _)| *s == name) {
					self.savepoint_cursors.truncate(c_idx);
				}
				if let Some(a_idx) = self.savepoint_advisory.iter().rposition(|(s, _)| *s == name) {
					self.savepoint_advisory.truncate(a_idx);
				}
				if let Some(r_idx) = self.savepoint_row_locks.iter().rposition(|(s, _)| *s == name)
				{
					self.savepoint_row_locks.truncate(r_idx);
				}
				let _ = self.gucs.release_savepoint(&name);
				msg::write_command_complete(out, "RELEASE");
			}
			TxnOp::RollbackSavepoint(name) => {
				let Some(tx) = self.transaction.as_ref() else {
					return Err(PgError::no_active_transaction(
						"ROLLBACK TO SAVEPOINT can only be used in transaction blocks",
					));
				};
				let pos = self.savepoints.iter().rposition(|s| *s == name);
				let Some(idx) = pos else {
					return Err(PgError::invalid_savepoint(format!(
						"savepoint \"{name}\" does not exist"
					)));
				};
				while self.savepoints.len() > idx + 1 {
					tx.rollback_to_save_point()
						.await
						.map_err(|err| PgError::internal(err.to_string()))?;
					self.savepoints.pop();
				}
				tx.rollback_to_save_point()
					.await
					.map_err(|err| PgError::internal(err.to_string()))?;
				tx.new_statement_save_point()
					.await
					.map_err(|err| PgError::internal(err.to_string()))?;
				if let Some(s_idx) =
					self.savepoint_sessions.iter().rposition(|(s, _, _)| *s == name)
				{
					self.session = self.savepoint_sessions[s_idx].1.clone();
					// The LETs made after the savepoint are undone along with its writes.
					self.txn_lets.truncate(self.savepoint_sessions[s_idx].2);
					self.savepoint_sessions.truncate(s_idx + 1);
				}
				if let Some(t_idx) = self.savepoint_temps.iter().rposition(|(s, _)| *s == name) {
					let snap = self.savepoint_temps[t_idx].1.clone();
					self.session.temp_tables.restore(snap);
					self.savepoint_temps.truncate(t_idx + 1);
				}
				if let Some(l_idx) = self.savepoint_notify.iter().rposition(|(s, _, _)| *s == name)
				{
					let (_, listens, notifications) = self.savepoint_notify[l_idx];
					self.pending_listens.truncate(listens);
					self.pending_notifications.truncate(notifications);
					self.savepoint_notify.truncate(l_idx + 1);
				}
				if let Some(c_idx) = self.savepoint_cursors.iter().rposition(|(s, _)| *s == name) {
					let mark = self.savepoint_cursors[c_idx].1;
					self.sql_cursors.retain(|_, cursor| cursor.declared < mark);
					self.savepoint_cursors.truncate(c_idx + 1);
				}
				if let Some(a_idx) = self.savepoint_advisory.iter().rposition(|(s, _)| *s == name) {
					self.savepoint_advisory.truncate(a_idx + 1);
					self.advisory.rollback_xact_to(&self.savepoint_advisory[a_idx].1).await;
				}
				if let Some(r_idx) = self.savepoint_row_locks.iter().rposition(|(s, _)| *s == name)
				{
					tx.release_row_locks_since(self.savepoint_row_locks[r_idx].1);
					self.savepoint_row_locks.truncate(r_idx + 1);
				}
				if let Ok(changed) = self.gucs.rollback_to_savepoint(&name) {
					for (canon, val) in changed {
						msg::write_parameter_status(out, canon, &val);
					}
				}
				self.txn_failed = false;
				msg::write_command_complete(out, "ROLLBACK");
			}
		}
		self.sync_session_vars();
		Ok(())
	}

	/// Publish connection identity (`current_user`, `session_user`, `pg_backend_pid`) and effective
	/// GUC settings into `self.session.variables` so lowered SQL expressions read live session
	/// state.
	fn text_format_options(&self) -> encode::TextFormatOptions {
		let bytea_output = match self.gucs.get("bytea_output") {
			Some(v) if v.eq_ignore_ascii_case("escape") => encode::ByteaOutput::Escape,
			_ => encode::ByteaOutput::Hex,
		};
		let date_style = self
			.gucs
			.get("datestyle")
			.and_then(|v| encode::DateStyle::parse(v, encode::DateStyle::default()))
			.unwrap_or_default();
		let interval_style = self
			.gucs
			.get("intervalstyle")
			.and_then(encode::IntervalStyle::parse)
			.unwrap_or_default();
		let extra_float_digits = self
			.gucs
			.get("extra_float_digits")
			.and_then(|v| v.trim().parse::<i32>().ok())
			.unwrap_or(1);
		encode::TextFormatOptions {
			zone: self.gucs.session_zone(),
			bytea_output,
			date_style,
			interval_style,
			extra_float_digits,
		}
	}

	fn sync_session_vars(&mut self) {
		use surrealdb_sqlplan::session_vars;
		use surrealdb_types::{Number, Object};

		let session_user = self.gucs.get("session_authorization").unwrap_or("root").to_owned();
		let current_user = match self.gucs.get("role") {
			Some(role) if !role.is_empty() && !role.eq_ignore_ascii_case("none") => role.to_owned(),
			_ => session_user.clone(),
		};
		let gucs_obj: Object =
			self.gucs.effective_map().into_iter().map(|(k, v)| (k, Value::String(v))).collect();
		self.session
			.variables
			.insert(session_vars::PG_SESSION_USER.to_owned(), Value::String(session_user));
		self.session
			.variables
			.insert(session_vars::PG_CURRENT_USER.to_owned(), Value::String(current_user));
		self.session.variables.insert(
			session_vars::PG_BACKEND_PID.to_owned(),
			Value::Number(Number::Int(i64::from(self.pid))),
		);
		self.session.variables.insert(session_vars::PG_GUCS.to_owned(), Value::Object(gucs_obj));
	}

	/// Switch the connection to `dialect`, enforcing the capability that gates
	/// it. Every assignment to `self.dialect` goes through here, so a dialect a
	///
	/// This protocol speaks PostgreSQL SQL, and GQL on request; SurrealQL and
	/// MySQL are reachable over their own endpoints and are refused here.
	fn select_dialect(&mut self, dialect: Dialect) -> Result<(), PgError> {
		if matches!(dialect, Dialect::SurrealQl | Dialect::MySql) {
			return Err(not_over_pgwire(dialect));
		}
		self.check_dialect(dialect)?;
		self.dialect = dialect;
		Ok(())
	}

	/// Re-check the dialect the connection already speaks, before running a
	/// query in it.
	///
	/// Capabilities are swapped atomically at runtime, so the gate is evaluated
	/// per query and not only when the dialect was chosen: denying `gql` must
	/// stop an established connection from issuing more GQL, the way it
	/// immediately stops `/gql` (checked per request) and the `gql` RPC method
	/// (checked per dispatch). The connection is not stranded — `SET dialect`
	/// is intercepted before this runs, so a client can switch back to
	/// PostgreSQL. `RouteTarget::Postgres` stays connection-scoped by contrast,
	/// matching `RouteTarget::Rpc` on a WebSocket, which is checked once at
	/// upgrade.
	fn check_current_dialect(&self) -> Result<(), PgError> {
		self.check_dialect(self.dialect)
	}

	/// The dialect gate itself. The match is exhaustive so that a new dialect
	/// cannot be added without deciding what gates it.
	fn check_dialect(&self, dialect: Dialect) -> Result<(), PgError> {
		let allowed = match dialect {
			Dialect::PgSql | Dialect::SurrealQl => {
				self.ds.allows_http_route(&RouteTarget::Postgres)
			}
			Dialect::MySql => self.ds.allows_http_route(&RouteTarget::MySql),
			Dialect::Gql => self.ds.allows_http_route(&RouteTarget::Gql),
		};
		if !allowed {
			let name = dialect_name(dialect);
			warn!(
				target: LOG,
				"Capabilities denied postgres {name} dialect request from {}", self.peer
			);
			return Err(PgError::insufficient_privilege(format!(
				"Forbidden: the {name} dialect is not allowed on this server"
			)));
		}
		Ok(())
	}

	/// Whether a `SET` should be intercepted rather than executed. In the
	/// PostgreSQL and MySQL dialects every `SET` is intercepted
	/// (top-level `SET` is configuration). In the GQL dialect `SET` is a mutation
	/// clause, so only what a driver means as configuration is intercepted — the
	/// `dialect` control knob, the known GUC allowlist, and unmodelled `SET` syntax
	/// (empty name, e.g. `SET TIME ZONE ...`); a real `property = value` mutation reaches the
	/// executor.
	fn should_intercept_set(&self, set: &SetStatement) -> bool {
		self.dialect == Dialect::PgSql
			|| self.dialect == Dialect::MySql
			|| set.name.is_empty()
			|| set.name.eq_ignore_ascii_case("dialect")
			|| is_identity_setting(&normalize_name(&set.name))
			|| is_no_op_guc(&set.name)
	}

	/// Execute any control statement.
	async fn execute_control(
		&mut self,
		control: Control,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		self.note_snapshot(Snapshot::of_control(&control), Stage::Run);
		match control {
			Control::Transaction(op) => self.handle_transaction_control(op, out).await,
			Control::Set(set) => match self.handle_set(set, out)? {
				Some(op) => self.handle_transaction_control(op, out).await,
				None => Ok(()),
			},
			Control::SetConstraints {
				names,
				deferred,
			} => self.handle_set_constraints(names, deferred, out).await,
			Control::Show(param) => self.handle_show(&param, out),
			Control::Reset(param) => self.handle_reset(&param, out),
			Control::Discard(target) => self.handle_discard(target, out).await,
			Control::Deallocate(name) => self.handle_deallocate(name.as_deref(), out),
			Control::Advisory(call) => {
				self.handle_advisory(call, &Variables::new(), &[], true, out).await
			}
			Control::SetConfig(call) => {
				self.handle_set_config(&call, &Variables::new(), &[], true, out)
			}
			Control::BackendCtl(call) => {
				self.handle_backend_ctl(&call, &Variables::new(), &[], true, out)
			}
			Control::Explain(explain) => self.handle_explain_execute(&explain, true, out),
			Control::Notify(op) => self.handle_notify(op, &Variables::new(), true, out).await,
			Control::Cursor(op) => self.handle_cursor(op, None, true, out).await,
		}
	}

	/// `query` with its comments taken out, which is what the readers of control statements are
	/// given. A PostgreSQL statement has its comments taken out as the lexer reads them (they
	/// nest, `#` is an operator, and a string or a name that holds `--` holds it); the other
	/// dialects as they write theirs. `None` for a PostgreSQL text the lexer cannot read, which
	/// is no control statement, and which the engine refuses as it does any text it cannot read.
	fn control_text<'a>(&self, query: &'a str) -> Option<Cow<'a, str>> {
		match self.dialect {
			Dialect::PgSql => statements::without_comments(query),
			Dialect::SurrealQl | Dialect::MySql | Dialect::Gql => {
				Some(Cow::Owned(strip_sql_comments(query)))
			}
		}
	}

	/// The transaction-control statement `query` is, `None` for any other statement.
	fn transaction_control(&self, query: &str) -> Option<TxnOp> {
		transaction_op(&self.control_text(query)?)
	}

	/// Classify a query into a control statement if applicable.
	fn classify_control(&self, query: &str) -> Option<Control> {
		let text = self.control_text(query)?;
		if let Some(op) = transaction_op(&text) {
			// `SET TRANSACTION` has PostgreSQL's meaning only in the PostgreSQL dialect; in
			// another it is a `SET` form that [`Connection::handle_set`] refuses.
			let foreign_set =
				matches!(op, TxnOp::SetTransaction { .. }) && self.dialect != Dialect::PgSql;
			if !foreign_set {
				return Some(Control::Transaction(op));
			}
		}
		if let Some(param) = show_param(&text) {
			return Some(Control::Show(param));
		}
		if let Some(param) = reset_param(&text) {
			return Some(Control::Reset(param));
		}
		if self.dialect == Dialect::PgSql {
			let head = statements::first_word(&text);
			if head.eq_ignore_ascii_case("discard")
				&& let Ok(PgStatement::Discard(discard)) = surrealdb_pgsql::parse_statement(&text)
			{
				return Some(Control::Discard(discard.target));
			}
			if head.eq_ignore_ascii_case("deallocate")
				&& let Ok(PgStatement::Deallocate(dealloc)) =
					surrealdb_pgsql::parse_statement(&text)
			{
				return Some(Control::Deallocate(dealloc.name));
			}
		}
		if self.dialect == Dialect::PgSql
			&& let Some(op) = parse_notify_op(&text)
		{
			return Some(Control::Notify(op));
		}
		if self.dialect == Dialect::PgSql
			&& let Some(op) = parse_cursor_op(&text)
		{
			return Some(Control::Cursor(op));
		}
		if self.dialect == Dialect::PgSql
			&& let Some(call) = advisory::parse_call(&text)
		{
			return Some(Control::Advisory(call));
		}
		if self.dialect == Dialect::PgSql
			&& let Some(call) = set_config::parse_call(&text)
		{
			return Some(Control::SetConfig(call));
		}
		if self.dialect == Dialect::PgSql
			&& let Some(call) = backend_ctl::parse_call(&text)
		{
			return Some(Control::BackendCtl(call));
		}
		if self.dialect == Dialect::PgSql
			&& let Some(explain) = ExplainExecute::parse(query)
		{
			return Some(Control::Explain(explain));
		}
		if self.dialect == Dialect::PgSql
			&& let Some((names, deferred)) = set_constraints_statement(&text)
		{
			return Some(Control::SetConstraints {
				names,
				deferred,
			});
		}
		if let Some(set) = set_statement(&text)
			&& self.should_intercept_set(&set)
		{
			return Some(Control::Set(set));
		}
		None
	}

	/// Run an advisory lock function as a whole statement and answer with its one-row result.
	///
	/// `vars` are the statement's bound parameters and `formats` the result formats;
	/// `describe` is whether to precede the row with its RowDescription, as the simple
	/// protocol does. Taking a lock waits for other sessions without holding any datastore
	/// transaction; the wait ends, without the lock, on a CancelRequest, on server shutdown
	/// and when the client closes the connection. A NULL key returns NULL and takes nothing,
	/// as the strict PostgreSQL functions do.
	async fn handle_advisory(
		&mut self,
		call: AdvisoryCall,
		vars: &Variables,
		formats: &[i16],
		describe: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		self.check_current_dialect()?;
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		let key = advisory_key(&call, vars)?;
		let session = self.advisory.id();
		let locks = self.advisory.locks();
		let scope =
			advisory::advisory_scope(self.session.ns.as_deref(), self.session.db.as_deref());
		let in_txn = self.transaction.is_some();
		let mode = call.op.mode();
		let xact = call.op.is_xact();
		let outcome = match (call.op, key) {
			(AdvisoryOp::UnlockAll, _) => {
				locks.unlock_all(session).await;
				Some(false)
			}
			(_, None) => None,
			(
				AdvisoryOp::Lock
				| AdvisoryOp::XactLock
				| AdvisoryOp::LockShared
				| AdvisoryOp::XactLockShared,
				Some(key),
			) => {
				let cancel_handle = self.arm_cancel();
				let cancel = cancel_handle.token();
				let shutdown = self.shutdown.clone();
				let stream = &self.stream;
				let timer = self.gucs.statement_timeout().map(|limit| {
					let handle = cancel_handle.clone();
					tokio::spawn(async move {
						sleep(limit).await;
						handle.trip_timeout(limit);
					})
				});
				let abort = async {
					tokio::select! {
						() = cancel.cancelled() => {}
						() = shutdown.cancelled() => {}
						() = peer_closed(stream) => {}
					}
				};
				let waited = locks.lock_with_scoped(session, &scope, key, mode, xact, abort).await;
				if let Some(timer) = timer {
					timer.abort();
				}
				match waited? {
					Ok(()) => {
						// Outside an explicit transaction block, a transaction-level advisory lock
						// belongs to the implicit single-statement transaction and releases at
						// statement end.
						if xact && !in_txn {
							locks.unlock_xact(session).await;
						}
						Some(false)
					}
					Err(Interrupted::Aborted) => {
						if in_txn {
							self.txn_failed = true;
						}
						return Err(if shutdown.is_cancelled() {
							PgError::new(
								"57P01",
								"terminating connection due to administrator command",
							)
							.fatal()
						} else if cancel_handle.timeout().is_some() {
							PgError::query_canceled("canceling statement due to statement timeout")
						} else {
							PgError::query_canceled("canceling statement due to user request")
						});
					}
				}
			}
			(
				AdvisoryOp::TryLock
				| AdvisoryOp::TryXactLock
				| AdvisoryOp::TryLockShared
				| AdvisoryOp::TryXactLockShared,
				Some(key),
			) => {
				let acquired = locks.try_lock_with_scoped(session, &scope, key, mode, xact).await?;
				if acquired && xact && !in_txn {
					locks.unlock_xact(session).await;
				}
				Some(acquired)
			}
			(AdvisoryOp::Unlock | AdvisoryOp::UnlockShared, Some(key)) => {
				Some(locks.unlock_mode_scoped(session, &scope, key, mode).await)
			}
		};
		let column = advisory_columns(&call);
		if describe {
			msg::write_row_description(out, &column, |_| FORMAT_TEXT);
		}
		let cell = match (outcome, call.op.returns_void()) {
			// A void result is the empty string, but a NULL key makes it NULL.
			(Some(_), true) => Some(encode_cell(
				Value::None,
				&PgType::Void,
				format_at(formats, 0),
				encode::TextFormatOptions::default(),
			)?),
			(Some(value), false) => Some(encode_cell(
				Value::Bool(value),
				&PgType::Bool,
				format_at(formats, 0),
				encode::TextFormatOptions::default(),
			)?),
			(None, _) => None,
		};
		msg::write_data_row(out, &[cell]);
		msg::write_command_complete(out, "SELECT 1");
		Ok(())
	}

	/// Run a whole-statement `SELECT set_config(name, value, is_local)` call, mutating the
	/// connection's `GucStore` (and auth state for `role` / `request.jwt.claim*`) and returning
	/// the new effective value as a one-row text result.
	fn handle_set_config(
		&mut self,
		call: &SetConfigCall,
		vars: &Variables,
		formats: &[i16],
		describe: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		self.check_current_dialect()?;
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		let crate::set_config::ResolvedSetConfig {
			name,
			value,
			is_local,
		} = call.resolve(vars)?;
		let effective: Option<String> = match name {
			None => None,
			Some(name) => {
				let is_local = is_local.unwrap_or(false);
				let in_txn = self.transaction.is_some();
				// The parameter is identified by the name the store keys on.
				let norm = normalize_name(&name);
				if norm == "role" {
					let role_val = value.as_deref().unwrap_or("none");
					self.apply_role_setting(role_val, is_local)?;
					Some(self.gucs.get("role").unwrap_or("none").to_owned())
				} else if is_jwt_claim_setting(&norm) {
					let claim_val = value.as_deref().unwrap_or("");
					self.apply_claims_setting(&norm, claim_val, is_local)?;
					Some(self.gucs.get(&norm).unwrap_or("").to_owned())
				} else {
					let value = if norm == "default_transaction_isolation"
						&& let Some(ref v) = value
					{
						Some(isolation_setting(v)?.label().to_owned())
					} else {
						value
					};
					let (effective, changed) =
						self.gucs.set_raw(&name, value.as_deref(), is_local, in_txn)?;
					if let Some((canon, new_val)) = changed {
						msg::write_parameter_status(out, canon, &new_val);
					}
					Some(effective)
				}
			}
		};
		self.sync_session_vars();
		let columns = call.columns();
		if describe {
			msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
		}
		let cell = match effective {
			Some(val) => Some(encode_cell(
				Value::String(val),
				&PgType::Text,
				format_at(formats, 0),
				encode::TextFormatOptions::default(),
			)?),
			None => None,
		};
		msg::write_data_row(out, &[cell]);
		msg::write_command_complete(out, "SELECT 1");
		Ok(())
	}

	/// Run a whole-statement `SELECT pg_cancel_backend(pid)` or `SELECT pg_terminate_backend(pid)`.
	fn handle_backend_ctl(
		&mut self,
		call: &BackendCtlCall,
		vars: &Variables,
		formats: &[i16],
		describe: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		self.check_current_dialect()?;
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		let target_pid = call.resolve_pid(vars)?;
		let signaled: Option<bool> = match target_pid {
			None => None,
			Some(pid) => {
				if let Some(entry) = self.registry.get(&pid) {
					// Without authentication every session is a root owner, which may signal any
					// backend.
					let target = entry.auth.lock().ok().and_then(|auth| auth.clone());
					let base = self.base_session.as_ref().map_or(&self.session.au, |base| &base.au);
					if !backend_ctl::may_signal(&self.session.au, base, target.as_deref()) {
						return Err(PgError::insufficient_privilege(
							"must be an owner of the backend's namespace or database, or the same user, to signal another backend",
						));
					}
					entry.cancel.trip();
					if call.kind == BackendCtlKind::Terminate {
						entry.terminate.cancel();
					}
					Some(true)
				} else {
					Some(false)
				}
			}
		};
		let columns = call.columns();
		if describe {
			msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
		}
		let cell = match signaled {
			Some(val) => Some(encode_cell(
				Value::Bool(val),
				&PgType::Bool,
				format_at(formats, 0),
				encode::TextFormatOptions::default(),
			)?),
			None => None,
		};
		msg::write_data_row(out, &[cell]);
		msg::write_command_complete(out, "SELECT 1");
		Ok(())
	}

	/// Answer an `EXPLAIN (..) EXECUTE name(..)` with the plan of the statement `name` the
	/// connection holds prepared, as [`explain`] describes it; `describe` is whether to precede
	/// the row with its RowDescription, as the simple protocol does.
	fn handle_explain_execute(
		&mut self,
		explain: &ExplainExecute,
		describe: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		self.check_current_dialect()?;
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		let settings = explain.settings()?;
		let Some(statement) = self.statements.get(&explain.name) else {
			return Err(if self.sql_prepared.contains(&explain.name) {
				PgError::feature_not_supported(
					"EXPLAIN EXECUTE of a statement made with PREPARE is not supported",
				)
			} else {
				PgError::invalid_statement(&explain.name)
			});
		};
		if explain.arguments != statement.param_count {
			return Err(PgError::new(
				"42601",
				format!("wrong number of parameters for prepared statement \"{}\"", explain.name),
			)
			.with_detail(format!(
				"Expected {} parameters but got {}.",
				statement.param_count, explain.arguments
			)));
		}
		let columns: Vec<String> = match &statement.descriptor {
			Some(descriptor) if descriptor.columns.iter().any(|column| column.dynamic) => {
				return Err(PgError::feature_not_supported(
					"EXPLAIN EXECUTE of a statement whose output columns are known only when it runs",
				));
			}
			Some(descriptor) => descriptor.columns.iter().map(|c| c.name.clone()).collect(),
			None if statement.returns_rows => vec!["result".to_string()],
			None => Vec::new(),
		};
		if describe {
			msg::write_row_description(out, &explain_columns(), |_| FORMAT_TEXT);
		}
		let plan = explain::plan_json(&columns, settings);
		msg::write_data_row(out, &[Some(plan.into_bytes())]);
		msg::write_command_complete(out, "EXPLAIN");
		Ok(())
	}

	/// Handle an intercepted `SET`: switch dialect, update GucStore, and emit ParameterStatus if
	/// needed. A `SET` of a mode of the transaction in progress is the `SET TRANSACTION` of that
	/// mode, which the caller runs as the returned operation.
	fn handle_set(
		&mut self,
		set: SetStatement,
		out: &mut BytesMut,
	) -> Result<Option<TxnOp>, PgError> {
		let SetStatement {
			name,
			mut value,
			is_local,
		} = set;
		if let Some(mode) = TransactionMode::of(&name) {
			return self.set_transaction_mode(mode, &value, is_local, out);
		}
		// The parameter is identified by the name the store keys on.
		let norm = normalize_name(&name);
		if norm == "default_transaction_isolation" {
			// Validate and canonicalise to PostgreSQL's lowercase label (`read uncommitted`, …).
			let iso = isolation_setting(&value)?;
			iso.label().clone_into(&mut value);
		}
		if name.is_empty() {
			// The message is the key the unsupported-feature counter and the log line carry, so it
			// holds none of the client's statement.
			return Err(PgError::feature_not_supported(
				"this form of SET statement is not supported",
			));
		}
		if name.eq_ignore_ascii_case("dialect") {
			let dialect = parse_dialect(&value)
				.ok_or_else(|| PgError::invalid_text(format!("unrecognized dialect: {value}")))?;
			self.select_dialect(dialect)?;
			msg::write_command_complete(out, "SET");
			return Ok(None);
		}

		if norm == "role" {
			let in_txn = self.transaction.is_some();
			self.apply_role_setting(&value, is_local)?;
			self.sync_session_vars();
			if is_local && !in_txn {
				msg::write_notice(out, "01000", "SET LOCAL will only have effect in transactions");
			}
			msg::write_command_complete(out, "SET");
			return Ok(None);
		}

		if is_jwt_claim_setting(&norm) {
			let in_txn = self.transaction.is_some();
			self.apply_claims_setting(&norm, &value, is_local)?;
			self.sync_session_vars();
			if is_local && !in_txn {
				msg::write_notice(out, "01000", "SET LOCAL will only have effect in transactions");
			}
			msg::write_command_complete(out, "SET");
			return Ok(None);
		}

		let in_txn = self.transaction.is_some();
		if is_local && !in_txn {
			msg::write_notice(out, "01000", "SET LOCAL will only have effect in transactions");
		}
		if self.gucs.is_ignored(&name) {
			msg::write_notice(out, "01000", &format!("parameter \"{name}\" is ignored"));
		}
		let changed_status = self.gucs.set(&name, &value, is_local, in_txn)?;
		self.sync_session_vars();
		if let Some((canon, new_val)) = changed_status {
			msg::write_parameter_status(out, canon, &new_val);
		}
		msg::write_command_complete(out, "SET");
		Ok(None)
	}

	/// Handle `SET [LOCAL | SESSION] transaction_isolation | transaction_read_only`, which
	/// PostgreSQL gives the effect of `SET TRANSACTION` with that mode: the transaction in
	/// progress holds the mode and the value does not outlast it, whichever scope the statement
	/// names. In a transaction block the statement is returned as the `SET TRANSACTION` it is,
	/// so the checks and the replacement of the datastore transaction are the one's. Outside a
	/// block the value is checked and nothing else happens, as the transaction it was set for
	/// has already ended. The value `DEFAULT` is refused: the mode has none to return to.
	fn set_transaction_mode(
		&mut self,
		mode: TransactionMode,
		value: &str,
		is_local: bool,
		out: &mut BytesMut,
	) -> Result<Option<TxnOp>, PgError> {
		let text = value.trim();
		if text.eq_ignore_ascii_case("DEFAULT") {
			return Err(mode.cannot_reset());
		}
		let (read_only, isolation, deferrable) = match mode {
			TransactionMode::Isolation => {
				// The text `'default'` names no level, as it does not in PostgreSQL.
				let level = text.trim_matches(|c| c == '\'' || c == '"').trim();
				if level.eq_ignore_ascii_case("default") {
					return Err(PgError::invalid_parameter_value(format!(
						"invalid value for parameter \"{}\": \"{level}\"",
						mode.name()
					)));
				}
				(None, Some(isolation_setting(text)?), None)
			}
			TransactionMode::ReadOnly => (Some(boolean_mode(mode, text)?), None, None),
			TransactionMode::Deferrable => (None, None, Some(boolean_mode(mode, text)?)),
		};
		if self.transaction.is_some() {
			return Ok(Some(TxnOp::SetTransaction {
				read_only,
				isolation,
				deferrable,
			}));
		}
		if is_local {
			msg::write_notice(out, "01000", "SET LOCAL will only have effect in transactions");
		}
		msg::write_command_complete(out, "SET");
		Ok(None)
	}

	/// Handle `SHOW <param>` and `SHOW ALL`.
	fn handle_show(&mut self, param: &str, out: &mut BytesMut) -> Result<(), PgError> {
		let result = self.gucs.show(param)?;
		match result {
			ShowResult::Single {
				name: _,
				value,
			} => {
				self.describe_show(param, out)?;
				msg::write_data_row(out, &[Some(value.into_bytes())]);
				msg::write_command_complete(out, "SHOW");
			}
			ShowResult::All(entries) => {
				self.describe_show(param, out)?;
				for entry in entries {
					msg::write_data_row(
						out,
						&[
							Some(entry.name.into_bytes()),
							Some(entry.current_value.into_bytes()),
							Some(entry.description.into_bytes()),
						],
					);
				}
				msg::write_command_complete(out, "SHOW");
			}
		}
		Ok(())
	}

	/// Describe the row format of a `SHOW` statement.
	fn describe_show(&self, param: &str, out: &mut BytesMut) -> Result<(), PgError> {
		if param.eq_ignore_ascii_case("ALL") {
			let columns = vec![
				PgColumn {
					typmod: -1,
					name: "name".to_string(),
					ty: PgType::Text,
				},
				PgColumn {
					typmod: -1,
					name: "setting".to_string(),
					ty: PgType::Text,
				},
				PgColumn {
					typmod: -1,
					name: "description".to_string(),
					ty: PgType::Text,
				},
			];
			msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
		} else {
			let columns = vec![PgColumn {
				typmod: -1,
				name: self.gucs.show_label(param),
				ty: PgType::Text,
			}];
			msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
		}
		Ok(())
	}

	/// Handle `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }`.
	async fn handle_set_constraints(
		&mut self,
		names: Option<Vec<String>>,
		deferred: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		self.check_current_dialect()?;
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		let Some(tx) = self.transaction.clone() else {
			msg::write_notice(
				out,
				"25P01",
				"SET CONSTRAINTS can only be used in transaction blocks",
			);
			msg::write_command_complete(out, "SET CONSTRAINTS");
			return Ok(());
		};
		tx.set_constraints_deferred(names.as_deref(), deferred);
		if !deferred {
			tx.run_pre_commit_checks(names.as_deref())
				.await
				.map_err(|err| PgError::from_commit_error(&err))?;
		}
		msg::write_command_complete(out, "SET CONSTRAINTS");
		Ok(())
	}

	/// Handle `RESET <param>` and `RESET ALL`.
	fn handle_reset(&mut self, param: &str, out: &mut BytesMut) -> Result<(), PgError> {
		let changed_status = self.gucs.reset(param)?;
		// The session follows the setting the store has just reset, named as the store names it.
		let norm = normalize_name(param);
		if norm == "role" {
			self.apply_role_setting("none", false)?;
		} else if param.eq_ignore_ascii_case("ALL")
			&& let Some(base) = &self.base_session
		{
			self.session.tk = base.tk.clone();
			self.session.rd = base.rd.clone();
			self.session.au = Arc::clone(&base.au);
		} else if is_jwt_claim_setting(&norm)
			&& let Some(base) = &self.base_session
		{
			self.session.tk = base.tk.clone();
			self.session.rd = base.rd.clone();
			self.session.au = auth_for_active_role(&base.au, self.gucs.get("role"));
		}
		self.sync_session_vars();
		for (canon, new_val) in changed_status {
			msg::write_parameter_status(out, canon, &new_val);
		}
		msg::write_command_complete(out, "RESET");
		Ok(())
	}

	/// Handle `DISCARD { ALL | PLANS | SEQUENCES | TEMP | TEMPORARY }`.
	async fn handle_discard(
		&mut self,
		target: DiscardTarget,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		if matches!(target, DiscardTarget::All) && self.transaction.is_some() {
			self.txn_failed = true;
			return Err(PgError::new("25001", "DISCARD ALL cannot run inside a transaction block"));
		}
		match target {
			DiscardTarget::Plans => {
				self.clear_all_prepared_statements();
				msg::write_command_complete(out, "DISCARD PLANS");
			}
			DiscardTarget::Sequences => {
				self.session.sequences.reset();
				msg::write_command_complete(out, "DISCARD SEQUENCES");
			}
			DiscardTarget::Temp => {
				self.drop_all_temp_tables().await?;
				msg::write_command_complete(out, "DISCARD TEMP");
			}
			DiscardTarget::All => {
				self.drop_all_temp_tables().await?;
				self.clear_all_prepared_statements();
				self.sql_cursors.clear();
				self.pending_notifications.clear();
				self.notify_broker.unlisten_all(self.pid);
				self.session.sequences.reset();
				self.advisory.locks().unlock_all(self.advisory.id()).await;
				let changed_status = self.gucs.reset("ALL")?;
				if let Some(base) = &self.base_session {
					self.session.tk.clone_from(&base.tk);
					self.session.rd.clone_from(&base.rd);
					self.session.au = Arc::clone(&base.au);
				}
				self.sync_session_vars();
				for (canon, new_val) in changed_status {
					msg::write_parameter_status(out, canon, &new_val);
				}
				msg::write_command_complete(out, "DISCARD ALL");
			}
		}
		Ok(())
	}

	/// Handle `DEALLOCATE [PREPARE] { name | ALL }` across both SQL-level and extended-protocol
	/// prepared statements.
	fn handle_deallocate(&mut self, name: Option<&str>, out: &mut BytesMut) -> Result<(), PgError> {
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		match name {
			Some(name) => {
				let removed_sql = self.sql_prepared.deallocate(name);
				let removed_ext = self.remove_statement(name).is_some();
				if !removed_sql && !removed_ext {
					if self.transaction.is_some() {
						self.txn_failed = true;
					}
					return Err(missing_sql_statement(name));
				}
				msg::write_command_complete(out, "DEALLOCATE");
			}
			None => {
				self.clear_all_prepared_statements();
				msg::write_command_complete(out, "DEALLOCATE ALL");
			}
		}
		Ok(())
	}

	/// Refresh the read snapshot at statement start for `READ COMMITTED` transactions.
	async fn refresh_statement_snapshot(&self) -> Result<(), PgError> {
		if let Some(tx) = &self.transaction {
			tx.refresh_read_snapshot().await.map_err(|e| PgError::new("XX000", e.to_string()))?;
		}
		Ok(())
	}

	/// The cleanup SurrealQL that removes one session-owned physical temporary backing table and
	/// its `__sql_metadata` rows, as [`TEMP_DROP_STATEMENTS`] statements, or `None` for a name that
	/// is not a `__sql_tmp_*` backing table. Both statements succeed again on a table already
	/// removed, so a cleanup that failed part way can be run again.
	fn temp_drop_statements(phys: &str) -> Option<String> {
		// SECURITY: Only ever emit cleanup statements for verified `__sql_tmp_*` backing
		// tables.
		if !is_temp_backing_table(phys) {
			return None;
		}
		let escaped = phys.replace('\'', "''");
		Some(format!(
			"REMOVE TABLE IF EXISTS `{phys}`; \
			 IF (INFO FOR DB).tables['__sql_metadata'] != NONE {{ \
			   DELETE __sql_metadata WHERE `table` = '{escaped}' RETURN NONE; \
			 }}; "
		))
	}

	/// Apply `ON COMMIT DELETE ROWS` and `ON COMMIT DROP` after a transaction commits (both
	/// explicit `COMMIT` and autocommit statements).
	///
	/// Each table's cleanup statements run in one request, each statement on its own. A table is
	/// unregistered only when every statement of its `ON COMMIT DROP` succeeded, so a table whose
	/// backing table could not be removed stays reachable and its cleanup runs again at the next
	/// commit. The transaction is durable when this runs, so a failed cleanup does not fail the
	/// statement or the `COMMIT`: it is reported to the client as a `WARNING` notice.
	async fn apply_temp_on_commit_autocommit(&self, out: &mut BytesMut) {
		let entries = self.session.temp_tables.all_entries();
		if entries.is_empty() {
			return;
		}
		let mut sql = String::new();
		let mut cleanups = Vec::new();
		for (logical, entry) in entries {
			match entry.on_commit {
				TempOnCommit::PreserveRows => {}
				TempOnCommit::DeleteRows => {
					if is_temp_backing_table(&entry.physical_name) {
						sql.push_str(&format!("DELETE `{}` RETURN NONE; ", entry.physical_name));
						cleanups.push(TempCleanup {
							logical,
							drop: false,
							statements: 1,
						});
					}
				}
				TempOnCommit::Drop => {
					let statements = match Self::temp_drop_statements(&entry.physical_name) {
						Some(drop) => {
							sql.push_str(&drop);
							TEMP_DROP_STATEMENTS
						}
						None => 0,
					};
					cleanups.push(TempCleanup {
						logical,
						drop: true,
						statements,
					});
				}
			}
		}
		if cleanups.is_empty() {
			return;
		}
		let mut cleanup_session = Session::owner();
		cleanup_session.ns = self.session.ns.clone();
		cleanup_session.db = self.session.db.clone();
		let succeeded: Vec<bool> = if sql.is_empty() {
			Vec::new()
		} else {
			let req = QueryRequest::new(sql.as_str(), &cleanup_session);
			match self.ds.run(req).await {
				Ok(results) => results.iter().map(|r| r.result.is_ok()).collect(),
				Err(err) => {
					debug!(target: LOG, "temporary table cleanup at commit failed: {err}");
					Vec::new()
				}
			}
		};
		for (cleanup, done) in cleanups.iter().zip(temp_cleanup_outcomes(&cleanups, &succeeded)) {
			match (done, cleanup.drop) {
				(true, true) => {
					self.session.temp_tables.unregister(&cleanup.logical);
				}
				(true, false) => {}
				(false, drop) => {
					let action = if drop {
						"drop"
					} else {
						"delete the rows of"
					};
					msg::write_notice(
						out,
						"01000",
						&format!(
							"could not {action} temporary table \"{}\" at commit; it is retried at the next commit",
							cleanup.logical
						),
					);
				}
			}
		}
	}

	/// Drop all temporary tables owned by this connection (on `DISCARD TEMP`, `DISCARD ALL`, or
	/// connection close).
	///
	/// Each table's cleanup statements run in one request, each statement on its own. A table is
	/// unregistered only when every statement of its cleanup succeeded, so a table whose cleanup
	/// did not complete stays registered and a later `DISCARD` runs its cleanup again. Fails with
	/// `XX000` naming the tables that were not dropped.
	async fn drop_all_temp_tables(&self) -> Result<(), PgError> {
		let entries = self.session.temp_tables.all_entries();
		if entries.is_empty() {
			return Ok(());
		}
		let mut sql = String::new();
		let mut cleanups = Vec::with_capacity(entries.len());
		for (logical, entry) in entries {
			let statements = match Self::temp_drop_statements(&entry.physical_name) {
				Some(drop) => {
					sql.push_str(&drop);
					TEMP_DROP_STATEMENTS
				}
				None => 0,
			};
			cleanups.push(TempCleanup {
				logical,
				drop: true,
				statements,
			});
		}
		let succeeded: Vec<bool> = if sql.is_empty() {
			Vec::new()
		} else {
			// SECURITY: Cleanup is restricted strictly to this session's `__sql_tmp_*` backing
			// tables.
			let mut cleanup_session = Session::owner();
			cleanup_session.ns = self.session.ns.clone();
			cleanup_session.db = self.session.db.clone();
			let req = QueryRequest::new(sql.as_str(), &cleanup_session)
				.with_optional_transaction(self.transaction.clone());
			match self.ds.run(req).await {
				Ok(results) => results.iter().map(|r| r.result.is_ok()).collect(),
				Err(err) => {
					debug!(target: LOG, "temporary table cleanup failed: {err}");
					Vec::new()
				}
			}
		};
		let mut kept = Vec::new();
		for (cleanup, done) in cleanups.iter().zip(temp_cleanup_outcomes(&cleanups, &succeeded)) {
			if done {
				self.session.temp_tables.unregister(&cleanup.logical);
			} else {
				kept.push(format!("\"{}\"", cleanup.logical));
			}
		}
		if kept.is_empty() {
			Ok(())
		} else {
			Err(PgError::internal(format!("could not drop temporary table {}", kept.join(", "))))
		}
	}

	/// Run a datastore query request while enforcing the connection's active `statement_timeout`
	/// via cooperative query cancellation (`CancelHandle`) so open transactions are never dropped
	/// mid-flight.
	async fn run_request(
		&self,
		req: QueryRequest<'_>,
		cancel: CancelHandle,
	) -> Result<Vec<QueryResult>, PgError> {
		let Some(limit) = self.gucs.statement_timeout() else {
			return self.ds.run(req).await.map_err(|e| PgError::from(&e));
		};
		let timer_cancel = cancel.clone();
		let timer = tokio::spawn(async move {
			sleep(limit).await;
			timer_cancel.trip_timeout(limit);
		});
		let res = self.ds.run(req).await;
		timer.abort();
		let hit_timeout = cancel.timeout().is_some();
		match res {
			Ok(results) => {
				if hit_timeout && results.iter().any(|r| r.result.is_err()) {
					Err(PgError::query_canceled("canceling statement due to statement timeout"))
				} else {
					Ok(results)
				}
			}
			Err(err) => {
				if hit_timeout {
					Err(PgError::query_canceled("canceling statement due to statement timeout"))
				} else {
					Err(PgError::from(&err))
				}
			}
		}
	}

	/// Apply one startup-packet parameter as a session-level `SET` of it would be applied, so a
	/// startup parameter can set nothing a `SET` on the open session could not.
	///
	/// `role` and `request.jwt.claim*`, under any spelling the store normalises to those names,
	/// go through the checks of `SET ROLE` and of the claim settings, and a refusal of either, or
	/// of a parameter that cannot be changed (`session_authorization`, `server_version`, ...), is
	/// returned, which ends the connection. A value any other parameter refuses is not applied,
	/// and the connection goes on with the parameter at its default: drivers send settings this
	/// server does not keep, and none of them decides an identity.
	fn apply_startup_setting(&mut self, name: &str, value: &str) -> Result<(), PgError> {
		let norm = normalize_name(name);
		if norm == "role" {
			return self.apply_role_setting(value, false);
		}
		if is_jwt_claim_setting(&norm) {
			return self.apply_claims_setting(&norm, value, false);
		}
		match self.gucs.set(name, value, false, false) {
			Err(err) if err.code == "55P02" || err.code == "42501" => Err(err),
			Ok(_) | Err(_) => Ok(()),
		}
	}

	fn apply_role_setting(&mut self, role_val: &str, is_local: bool) -> Result<(), PgError> {
		let in_txn = self.transaction.is_some();
		apply_role_setting_to_session(
			&mut self.session,
			self.base_session.as_ref(),
			&mut self.gucs,
			&mut self.txn_has_local_session_override,
			in_txn,
			role_val,
			is_local,
		)
	}

	fn apply_claims_setting(
		&mut self,
		name: &str,
		val: &str,
		is_local: bool,
	) -> Result<(), PgError> {
		let in_txn = self.transaction.is_some();
		apply_claims_setting_to_session(
			&mut self.session,
			self.base_session.as_ref(),
			&mut self.gucs,
			&mut self.txn_has_local_session_override,
			in_txn,
			name,
			val,
			is_local,
		)
	}

	/// Install a fresh cancellation handle for the next query and register it
	/// so a CancelRequest can find it. A handle is single-shot (trip is
	/// irreversible), so each query gets its own.
	fn arm_cancel(&mut self) -> CancelHandle {
		let cancel = CancelHandle::new();
		self.cancel = cancel.clone();
		if let Some(mut entry) = self.registry.get_mut(&self.pid) {
			entry.cancel = cancel.clone();
		}
		cancel
	}

	/// Whether the connection stream has been upgraded to TLS.
	fn is_tls(&self) -> bool {
		self.secured || matches!(self.stream, Either::Right(_))
	}

	/// The ReadyForQuery transaction-status byte.
	fn ready_status(&self) -> u8 {
		if self.transaction.is_none() {
			b'I'
		} else if self.txn_failed {
			b'E'
		} else {
			b'T'
		}
	}

	/// When an interactive transaction is aborted, extended-protocol messages
	/// are refused with 25P02 until the client ends the block.
	fn aborted_txn_guard(&self) -> Option<PgError> {
		self.txn_failed.then(|| {
			PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			)
		})
	}

	/// Report an extended-protocol handler error and, if it happened inside an
	/// interactive transaction, poison the transaction so the next Sync reports
	/// status 'E' — matching the simple-protocol path and Postgres semantics.
	fn note_extended_error(&mut self, err: &PgError, out: &mut BytesMut) {
		record_unsupported(err);
		msg::write_error_response(out, err);
		if self.transaction.is_some() {
			self.txn_failed = true;
		}
	}

	/// Report a simple-protocol error raised by a statement the connection
	/// intercepted rather than executed, poisoning an open transaction the same
	/// way an executor error does. Any error inside a transaction block aborts
	/// it, so the next statement must be refused with 25P02 until
	/// `COMMIT`/`ROLLBACK` — an intercepted statement is not an exception.
	fn note_simple_error(&mut self, err: &PgError, out: &mut BytesMut) {
		record_unsupported(err);
		msg::write_error_response(out, err);
		if self.transaction.is_some() {
			self.txn_failed = true;
		}
	}

	/// Encode and stream one statement result as RowDescription + DataRows +
	/// CommandComplete. Returns `false` (after writing an ErrorResponse) when a
	/// value could not be encoded. Rows are encoded and flushed as they go
	/// (past `FLUSH_THRESHOLD`) rather than buffered whole, so a large result
	/// set does not hold a second full copy in memory. An encode error after
	/// some rows have streamed yields a partial result then an ErrorResponse —
	/// a valid Postgres sequence — but such errors are internal invariant
	/// failures that inferred column types make unreachable in practice.
	async fn emit_shape(&mut self, shape: ResultShape, out: &mut BytesMut) -> Result<bool> {
		self.emit_shape_with_kind(shape, StatementKind::Select, out).await
	}

	async fn emit_shape_with_kind(
		&mut self,
		shape: ResultShape,
		kind: StatementKind,
		out: &mut BytesMut,
	) -> Result<bool> {
		let ResultShape {
			columns,
			rows,
		} = shape;
		if columns.len() > msg::MAX_COLUMNS {
			msg::write_error_response(
				out,
				&PgError::feature_not_supported(format!(
					"result has {} columns, exceeding the maximum of {}",
					columns.len(),
					msg::MAX_COLUMNS
				)),
			);
			return Ok(false);
		}
		msg::write_row_description(out, &columns, |_| FORMAT_TEXT);
		let mut count = 0usize;
		let opts = self.text_format_options();
		for row in rows {
			let cells = match encode_row(row, &columns, &[], opts) {
				Ok(cells) => cells,
				Err(err) => {
					msg::write_error_response(out, &err);
					return Ok(false);
				}
			};
			msg::write_data_row(out, &cells);
			count += 1;
			if out.len() >= FLUSH_THRESHOLD {
				self.stream.write_all(out).await?;
				out.clear();
			}
		}
		msg::write_command_complete(out, &kind.command_tag(count));
		Ok(true)
	}

	async fn emit_result(&mut self, value: Value, out: &mut BytesMut) -> Result<bool> {
		self.emit_shape(shape_result(value), out).await
	}

	async fn emit_result_with_descriptor(
		&mut self,
		descriptor: &surrealdb_sqlplan::ResultDescriptor,
		value: Value,
		out: &mut BytesMut,
	) -> Result<bool> {
		self.emit_shape(shape_result_with_descriptor(descriptor, value), out).await
	}

	/// Apply a `LISTEN` or `UNLISTEN` outside a transaction block, or hold it inside one until
	/// the block commits.
	async fn listen_action(&mut self, action: ListenAction) -> Result<(), PgError> {
		if self.transaction.is_some() {
			self.pending_listens.push(action)?;
		} else {
			let _commit_order = self.notify_broker.commit_order().await;
			self.notify_broker.apply(&action, self.pid, &self.notify_tx);
		}
		Ok(())
	}

	/// Handle `LISTEN`, `UNLISTEN`, `NOTIFY`, and standalone `SELECT pg_notify(...)`.
	async fn handle_notify(
		&mut self,
		op: NotifyOp,
		vars: &Variables,
		include_row_description: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		match op {
			NotifyOp::Listen(channel) => {
				self.listen_action(ListenAction::Listen {
					ns: self.session.ns.clone(),
					db: self.session.db.clone(),
					channel,
				})
				.await?;
				msg::write_command_complete(out, "LISTEN");
			}
			NotifyOp::Unlisten(Some(channel)) => {
				self.listen_action(ListenAction::Unlisten {
					ns: self.session.ns.clone(),
					db: self.session.db.clone(),
					channel,
				})
				.await?;
				msg::write_command_complete(out, "UNLISTEN");
			}
			NotifyOp::Unlisten(None) => {
				self.listen_action(ListenAction::UnlistenAll).await?;
				msg::write_command_complete(out, "UNLISTEN");
			}
			NotifyOp::Notify {
				channel,
				payload,
			} => {
				notify::check_notification(&channel, &payload)?;
				if self.transaction.is_some() {
					self.pending_notifications.push(channel, payload)?;
				} else {
					let _commit_order = self.notify_broker.commit_order().await;
					self.notify_broker
						.reserve(
							self.session.ns.as_deref(),
							self.session.db.as_deref(),
							self.pid,
							&[(channel, payload)],
							&self.notify_tx,
							&[],
						)?
						.send();
				}
				msg::write_command_complete(out, "NOTIFY");
			}
			NotifyOp::PgNotify(call) => {
				let (channel, payload) = call.resolve(vars)?;
				notify::check_notification(&channel, &payload)?;
				if self.transaction.is_some() {
					self.pending_notifications.push(channel, payload)?;
				} else {
					let _commit_order = self.notify_broker.commit_order().await;
					self.notify_broker
						.reserve(
							self.session.ns.as_deref(),
							self.session.db.as_deref(),
							self.pid,
							&[(channel, payload)],
							&self.notify_tx,
							&[],
						)?
						.send();
				}
				if include_row_description {
					msg::write_row_description(out, &call.columns(), |_| FORMAT_TEXT);
				}
				msg::write_data_row(out, &[Some(Vec::new())]);
				msg::write_command_complete(out, "SELECT 1");
			}
		}
		Ok(())
	}

	/// Handle SQL-level `DECLARE`, `FETCH`, `MOVE`, and `CLOSE` cursor commands.
	///
	/// `result_formats` is the format choice of the Bind of an extended-protocol portal, which
	/// overrides a cursor's `BINARY` as it does in PostgreSQL; `None` for a simple query, whose
	/// `FETCH` answers in the format the cursor was declared with.
	async fn handle_cursor(
		&mut self,
		op: CursorOp,
		result_formats: Option<&[i16]>,
		include_row_description: bool,
		out: &mut BytesMut,
	) -> Result<(), PgError> {
		if self.txn_failed {
			return Err(PgError::in_failed_transaction(
				"current transaction is aborted, commands ignored until end of transaction block",
			));
		}
		match op {
			CursorOp::Declare {
				name,
				binary,
				scroll,
				with_hold,
				query,
			} => {
				if !with_hold && self.transaction.is_none() {
					return Err(PgError::no_active_transaction(
						"DECLARE CURSOR can only be used in transaction blocks",
					));
				}
				if self.sql_cursors.contains_key(&name) {
					return Err(PgError::new("42P03", format!("cursor \"{name}\" already exists")));
				}
				if self.sql_cursors.len() >= MAX_PORTALS {
					return Err(PgError::new(
						"54000",
						format!("too many cursors on this connection (the limit is {MAX_PORTALS})"),
					));
				}
				let shape =
					self.execute_cursor_query(&query, with_hold, scroll == Some(true)).await?;
				let mut cursor =
					SqlCursor::new(shape.columns, shape.rows, binary, scroll, with_hold);
				let held = self.portal_bytes.saturating_add(self.cursor_bytes());
				if held.saturating_add(cursor.estimated_size()) > MAX_PORTAL_BYTES {
					return Err(PgError::new(
						"54000",
						format!(
							"cursor \"{name}\" would hold more than the {MAX_PORTAL_BYTES} bytes a connection may keep in portals and cursors"
						),
					));
				}
				cursor.declared = self.cursors_declared;
				self.cursors_declared += 1;
				self.sql_cursors.insert(name, cursor);
				msg::write_command_complete(out, "DECLARE CURSOR");
			}
			CursorOp::Fetch {
				direction,
				name,
			} => {
				let (columns, binary, rows) = {
					let cursor = self
						.sql_cursors
						.get_mut(&name)
						.ok_or_else(|| PgError::invalid_cursor(&name))?;
					let rows = cursor.fetch(direction)?;
					(cursor.columns.clone(), cursor.binary, rows)
				};
				let formats: Vec<i16> = match result_formats {
					Some(formats) => formats.to_vec(),
					None if binary => vec![FORMAT_BINARY],
					None => Vec::new(),
				};
				if include_row_description {
					msg::write_row_description(out, &columns, |i| format_at(&formats, i));
				}
				let opts = self.text_format_options();
				let count = rows.len();
				for row in rows {
					let cells = encode_row(row, &columns, &formats, opts)?;
					msg::write_data_row(out, &cells);
				}
				msg::write_command_complete(out, &format!("FETCH {count}"));
			}
			CursorOp::Move {
				direction,
				name,
			} => {
				let cursor = self
					.sql_cursors
					.get_mut(&name)
					.ok_or_else(|| PgError::invalid_cursor(&name))?;
				let moved = cursor.move_cursor(direction)?;
				msg::write_command_complete(out, &format!("MOVE {moved}"));
			}
			CursorOp::Close(Some(name)) => {
				if self.sql_cursors.remove(&name).is_none() {
					return Err(PgError::invalid_cursor(&name));
				}
				msg::write_command_complete(out, "CLOSE CURSOR");
			}
			CursorOp::Close(None) => {
				self.sql_cursors.clear();
				msg::write_command_complete(out, "CLOSE CURSOR");
			}
		}
		Ok(())
	}

	/// Run the query a `DECLARE CURSOR` names and gather its rows. As in PostgreSQL the query is
	/// one `SELECT` or `VALUES` whose `WITH` holds no data-modifying statement; any other text,
	/// including several statements, is refused before anything runs, so declaring a cursor
	/// never writes.
	/// Run the query of a cursor declared `WITH HOLD` (`with_hold`) or `SCROLL` (`scroll`). Such a
	/// cursor must be read-only, as in PostgreSQL, so a query with a locking clause is refused
	/// before it runs: a held cursor outlives the transaction that would hold its row locks.
	async fn execute_cursor_query(
		&mut self,
		sql: &str,
		with_hold: bool,
		scroll: bool,
	) -> Result<ResultShape, PgError> {
		self.check_current_dialect()?;
		let stmts = surrealdb_pgsql::parse_statements(sql).map_err(|err| PgError::parse(&err))?;
		let [PgStatement::Select(select)] = stmts.as_slice() else {
			return Err(PgError::syntax("DECLARE CURSOR takes a single SELECT or VALUES query"));
		};
		// A cursor's query runs whole when the cursor is declared, so a locking clause would lock
		// every row the query reads, where PostgreSQL locks only the rows fetched or stepped
		// past; a `SKIP LOCKED` would then hide from other sessions rows this one never takes.
		if let Some(lock) = select.locking.first() {
			let clause = match lock.strength {
				LockingStrength::Update => "FOR UPDATE",
				LockingStrength::NoKeyUpdate => "FOR NO KEY UPDATE",
				LockingStrength::Share => "FOR SHARE",
				LockingStrength::KeyShare => "FOR KEY SHARE",
			};
			let (kind, detail) = if with_hold {
				("CURSOR WITH HOLD", "Holdable cursors must be READ ONLY.")
			} else if scroll {
				("SCROLL CURSOR", "Scrollable cursors must be READ ONLY.")
			} else {
				(
					"CURSOR",
					"A cursor's query runs whole when it is declared, so it would lock every row \
					 it reads rather than the rows fetched.",
				)
			};
			return Err(PgError::new(
				"0A000",
				format!("DECLARE {kind} ... {clause} is not supported"),
			)
			.with_detail(detail));
		}
		if select.with.as_ref().is_some_and(|with| {
			with.ctes.iter().any(|cte| !matches!(cte.query.as_ref(), PgStatement::Select(_)))
		}) {
			return Err(PgError::new(
				"0A000",
				"DECLARE CURSOR must not contain data-modifying statements in WITH",
			));
		}
		self.note_engine_use();
		self.refresh_statement_snapshot().await?;
		let (catalog, bound) = self.analyse_pgsql_select(select, &[]).await?;
		let bound = bound.map_err(|e| PgError::new(e.pg_sqlstate(), e.to_string()))?;
		let policy = DialectPolicy::postgres();
		let descriptor = bound.describe_static(&catalog, &policy);
		let wildcard_types = WildcardTypes::of(
			&bound.wildcard_column_types(&catalog),
			&bound.wildcard_declared_sql_types(&catalog),
		);
		let cancel = self.arm_cancel();
		let req = QueryRequest::new(QuerySource::pgsql(sql), &self.session)
			.with_optional_transaction(self.transaction.clone())
			.with_cancel(cancel.clone());
		let mut results = self.run_request(req, cancel).await?;
		let Some(first) = results.pop() else {
			return Ok(ResultShape {
				columns: Vec::new(),
				rows: Vec::new(),
			});
		};
		let value = self.present(first.result.map_err(|e| PgError::from(&e))?);
		let shape = if let Some(desc) = &descriptor {
			shape_result_with_descriptor(desc, value)
		} else {
			shape_result_declared(value, &wildcard_types)
		};
		Ok(shape)
	}

	/// Write the notifications waiting for this connection to `out`, unless a transaction block
	/// is open: as in PostgreSQL, a listener receives its notifications only between
	/// transactions, so they stay in the listener queue, bounded by [`notify::LISTENER_QUEUE`],
	/// until the block ends by commit or rollback. A notification on a channel the connection no
	/// longer listens to is dropped.
	fn drain_notifications(&mut self, out: &mut BytesMut) {
		if self.transaction.is_some() {
			return;
		}
		while let Ok(notification) = self.notify_rx.try_recv() {
			self.write_notification(&notification, out);
		}
	}

	/// Write `notification` to `out` if the connection listens to its channel.
	fn write_notification(&self, notification: &Notification, out: &mut BytesMut) {
		if self.notify_broker.is_listening(notification, self.pid) {
			msg::write_notification_response(
				out,
				notification.pid,
				&notification.channel,
				&notification.payload,
			);
		}
	}

	/// Read the next frontend message while idle, asynchronously delivering any incoming
	/// `NotificationResponse` (`A`) messages immediately onto the socket. Idle inside a
	/// transaction block, the connection delivers none; see [`Self::drain_notifications`].
	async fn read_message_idle(&mut self, max: usize) -> Result<Option<(u8, Vec<u8>)>> {
		let in_transaction = self.transaction.is_some();
		let tag = loop {
			tokio::select! {
				biased;
				_ = self.shutdown.cancelled() => return Ok(None),
				_ = self.terminate.cancelled() => {
					let _ = self.report(
						&PgError::new("57P01", "terminating connection due to administrator command").fatal(),
					)
					.await;
					return Ok(None);
				}
				Some(notification) = self.notify_rx.recv(), if !in_transaction => {
					let mut nbuf = BytesMut::new();
					self.write_notification(&notification, &mut nbuf);
					self.drain_notifications(&mut nbuf);
					if !nbuf.is_empty() {
						self.stream.write_all(&nbuf).await?;
						self.stream.flush().await?;
					}
				}
				tag = self.stream.read_u8() => match tag {
					Ok(tag) => break tag,
					Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
					Err(err) => return Err(err.into()),
				},
			}
		};
		self.read_message_after_tag(tag, max).await
	}

	async fn finish_query(&mut self, mut out: BytesMut) -> Result<()> {
		self.drain_notifications(&mut out);
		let status = self.ready_status();
		msg::write_ready_for_query(&mut out, status);
		self.stream.write_all(&out).await?;
		self.stream.flush().await?;
		Ok(())
	}

	/// Send an ErrorResponse without closing the stream; the caller decides
	/// whether the connection survives.
	async fn report(&mut self, err: &PgError) -> Result<()> {
		let mut buf = BytesMut::new();
		msg::write_error_response(&mut buf, err);
		self.stream.write_all(&buf).await?;
		self.stream.flush().await?;
		Ok(())
	}

	/// Read one startup-phase packet payload. Returns `None` on shutdown or
	/// clean disconnect.
	async fn read_startup_packet(&mut self) -> Result<Option<Vec<u8>>> {
		let len = tokio::select! {
			biased;
			_ = self.shutdown.cancelled() => return Ok(None),
			len = self.stream.read_i32() => match len {
				Ok(len) => len,
				Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
				Err(err) => return Err(err.into()),
			},
		};
		match read_startup_payload(&mut self.stream, len).await? {
			Some(payload) => Ok(Some(payload)),
			None => {
				let _ =
					self.report(&PgError::protocol("invalid startup packet length").fatal()).await;
				Ok(None)
			}
		}
	}

	/// Read one tagged message, rejecting anything larger than `max`. Returns
	/// `None` on shutdown or clean disconnect at a message boundary.
	async fn read_message(&mut self, max: usize) -> Result<Option<(u8, Vec<u8>)>> {
		let tag = tokio::select! {
			biased;
			_ = self.shutdown.cancelled() => return Ok(None),
			_ = self.terminate.cancelled() => {
				let _ = self.report(
					&PgError::new("57P01", "terminating connection due to administrator command").fatal(),
				)
				.await;
				return Ok(None);
			}
			tag = self.stream.read_u8() => match tag {
				Ok(tag) => tag,
				Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
				Err(err) => return Err(err.into()),
			},
		};
		self.read_message_after_tag(tag, max).await
	}

	async fn read_message_after_tag(
		&mut self,
		tag: u8,
		max: usize,
	) -> Result<Option<(u8, Vec<u8>)>> {
		let len = self.stream.read_i32().await?;
		let len = usize::try_from(len).unwrap_or(0);
		if !(4..=max).contains(&len) {
			// Report before closing so the client sees a diagnostic rather
			// than a bare dropped socket. A framing error cannot be recovered, so
			// the connection terminates.
			let _ = self.report(&PgError::protocol("invalid message length").fatal()).await;
			return Ok(None);
		}
		let mut payload = vec![0u8; len - 4];
		self.stream.read_exact(&mut payload).await?;
		Ok(Some((tag, payload)))
	}
}

/// The parameter count and type oids of a prepared advisory call: the oid the client declared
/// where it declared one, and the key's type otherwise.
fn advisory_parameters(
	call: &AdvisoryCall,
	declared: &[i32],
) -> Result<(usize, Vec<i32>), PgError> {
	let count = call.param_count().max(declared.len());
	check_param_count(count)?;
	let mut types = vec![0; count];
	for (slot, oid) in types.iter_mut().zip(declared) {
		*slot = *oid;
	}
	for arg in &call.args {
		if let AdvisoryArg::Param(n) = arg
			&& types[*n - 1] == 0
		{
			types[*n - 1] = call.arg_oid();
		}
	}
	Ok((count, types))
}

/// The single column an advisory call returns.
fn advisory_columns(call: &AdvisoryCall) -> [PgColumn; 1] {
	[PgColumn {
		typmod: -1,
		name: call.column.clone(),
		ty: if call.op.returns_void() {
			PgType::Void
		} else {
			PgType::Bool
		},
	}]
}

/// The one column an `EXPLAIN (FORMAT JSON)` answers: its plan as `json`.
fn explain_columns() -> [PgColumn; 1] {
	[PgColumn {
		typmod: -1,
		name: "QUERY PLAN".to_string(),
		ty: PgType::Json,
	}]
}

/// The lock key an advisory call names, with `$n` read from `vars`, or `None` when an argument
/// is NULL (or for the call that takes no key). The two-key form takes two `int4`s.
fn advisory_key(call: &AdvisoryCall, vars: &Variables) -> Result<Option<AdvisoryKey>, PgError> {
	let mut values = Vec::with_capacity(call.args.len());
	for arg in &call.args {
		let value = match arg {
			AdvisoryArg::Literal(value) => *value,
			AdvisoryArg::Null => return Ok(None),
			AdvisoryArg::Param(n) => match vars.get(&surrealdb_types::positional_param_name(*n)) {
				Some(Value::Number(surrealdb_types::Number::Int(value))) => *value,
				Some(Value::Null | Value::None) => return Ok(None),
				Some(_) => {
					return Err(PgError::invalid_parameter_value(format!(
						"parameter ${n} is not an integer"
					)));
				}
				None => {
					return Err(PgError::new("42P02", format!("there is no parameter ${n}")));
				}
			},
		};
		values.push(value);
	}
	let out_of_range = || PgError::new("22003", "integer out of range");
	Ok(match values.as_slice() {
		[] => None,
		[key] => Some(AdvisoryKey::Big(*key)),
		[high, low] => Some(AdvisoryKey::Pair(
			i32::try_from(*high).map_err(|_| out_of_range())?,
			i32::try_from(*low).map_err(|_| out_of_range())?,
		)),
		[..] => None,
	})
}

/// Resolves when the peer has closed its end of the connection. It resolves only on a close
/// seen before any further bytes: a client that has already sent its next message cannot be told
/// from one that has gone, so the wait for a lock does not end for it.
async fn peer_closed(stream: &PgStream) {
	match stream {
		Either::Left(io) => io.as_ref().peer_closed().await,
		Either::Right(tls) => tls.get_ref().0.as_ref().peer_closed().await,
	}
}

/// The number of rows a command reports in its command tag: the records its
/// lowering answers with.
fn affected_rows(value: &Value) -> usize {
	match value {
		Value::Array(rows) => rows.len(),
		Value::None | Value::Null => 0,
		Value::Bool(_)
		| Value::Number(_)
		| Value::String(_)
		| Value::Bytes(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_)
		| Value::Uuid(_)
		| Value::Geometry(_)
		| Value::Table(_)
		| Value::RecordId(_)
		| Value::File(_)
		| Value::Range(_)
		| Value::Regex(_)
		| Value::Object(_)
		| Value::Set(_) => 1,
	}
}

fn format_csv_cell(s: &str, delimiter: u8, quote: u8, escape: u8, null_str: &str) -> String {
	let delim = delimiter as char;
	let q = quote as char;
	let esc = escape as char;
	let needs_quotes = s.is_empty()
		|| s == null_str
		|| s.contains(delim)
		|| s.contains(q)
		|| s.contains('\n')
		|| s.contains('\r');

	if needs_quotes {
		let mut res = String::with_capacity(s.len() + 2);
		res.push(q);
		for c in s.chars() {
			if c == q {
				if esc == q {
					res.push(q);
					res.push(q);
				} else {
					res.push(esc);
					res.push(q);
				}
			} else {
				res.push(c);
			}
		}
		res.push(q);
		res
	} else {
		s.to_string()
	}
}

fn format_text_cell(s: &str, delimiter: u8) -> String {
	let delim = delimiter as char;
	let mut res = String::with_capacity(s.len());
	for c in s.chars() {
		match c {
			'\\' => res.push_str("\\\\"),
			'\n' => res.push_str("\\n"),
			'\r' => res.push_str("\\r"),
			'\t' if delim != '\t' => res.push_str("\\t"),
			c if c == delim => {
				res.push('\\');
				res.push(c);
			}
			c => res.push(c),
		}
	}
	res
}

fn auth_for_active_role(base_au: &Arc<Auth>, role_guc: Option<&str>) -> Arc<Auth> {
	let Some(role_str) = role_guc else {
		return Arc::clone(base_au);
	};
	if role_str.eq_ignore_ascii_case("anon") || role_str.eq_ignore_ascii_case("anonymous") {
		return Arc::new(Auth::new(Actor::new("anon".to_string(), vec![], Level::No)));
	}
	if let Ok(target_role) = role_str.parse::<Role>() {
		return Arc::new(Auth::new(Actor::new(
			base_au.id().to_string(),
			vec![target_role],
			base_au.level().clone(),
		)));
	}
	Arc::clone(base_au)
}

fn apply_role_setting_to_session(
	session: &mut Session,
	base_session: Option<&Session>,
	gucs: &mut GucStore,
	txn_has_local_session_override: &mut bool,
	in_txn: bool,
	role_val: &str,
	is_local: bool,
) -> Result<(), PgError> {
	let clean = role_val.trim().trim_matches('\'').trim_matches('"').trim();
	let persist = !is_local || in_txn;

	let base_au =
		base_session.map(|b| Arc::clone(&b.au)).unwrap_or_else(|| Arc::clone(&session.au));
	let base_rd = base_session.map(|b| b.rd.clone()).unwrap_or_else(|| session.rd.clone());
	let base_tk = base_session.map(|b| b.tk.clone()).unwrap_or_else(|| session.tk.clone());

	if clean.eq_ignore_ascii_case("NONE")
		|| clean.eq_ignore_ascii_case("DEFAULT")
		|| clean.eq_ignore_ascii_case("RESET")
		|| clean.is_empty()
	{
		let _ = gucs.set_identity("role", "none", is_local, in_txn)?;
		if persist {
			if is_local {
				*txn_has_local_session_override = true;
			}
			session.au = base_au;
			session.rd = base_rd;
			session.tk = base_tk;
		}
		return Ok(());
	}

	if clean.eq_ignore_ascii_case("anon") || clean.eq_ignore_ascii_case("anonymous") {
		let _ = gucs.set_identity("role", "anon", is_local, in_txn)?;
		if persist {
			if is_local {
				*txn_has_local_session_override = true;
			}
			session.au = Arc::new(Auth::new(Actor::new("anon".to_string(), vec![], Level::No)));
			session.rd = None;
			session.tk = None;
		}
		return Ok(());
	}

	if clean.eq_ignore_ascii_case("authenticated") {
		if matches!(session.au.level(), Level::No) || matches!(base_au.level(), Level::No) {
			return Err(PgError::insufficient_privilege(
				"permission denied to set role \"authenticated\": cannot elevate unauthenticated session",
			));
		}
		let _ = gucs.set_identity("role", "authenticated", is_local, in_txn)?;
		if persist {
			if is_local {
				*txn_has_local_session_override = true;
			}
			if !matches!(session.au.level(), Level::Record(..)) {
				session.au = base_au;
			}
		}
		return Ok(());
	}

	if let Ok(target_role) = clean.parse::<Role>() {
		if matches!(session.au.level(), Level::No)
			|| matches!(base_au.level(), Level::No | Level::Record(..))
		{
			return Err(PgError::insufficient_privilege(format!(
				"permission denied to set role \"{clean}\": privilege elevation not permitted",
			)));
		}
		if let Some(max_role) = base_au.max_role()
			&& target_role <= max_role
		{
			let canon_role = clean.to_ascii_lowercase();
			let _ = gucs.set_identity("role", &canon_role, is_local, in_txn)?;
			if persist {
				if is_local {
					*txn_has_local_session_override = true;
				}
				session.au = Arc::new(Auth::new(Actor::new(
					base_au.id().to_string(),
					vec![target_role],
					base_au.level().clone(),
				)));
				session.rd = base_rd;
				session.tk = base_tk;
			}
			return Ok(());
		}
		return Err(PgError::insufficient_privilege(format!(
			"permission denied to set role \"{clean}\": privilege elevation not permitted",
		)));
	}

	Err(PgError::insufficient_privilege(format!("permission denied to set role \"{clean}\"")))
}

fn minted_record_auth(
	session: &Session,
	base_au: &Auth,
	subject: &str,
) -> Result<(Value, Arc<Auth>), PgError> {
	let default_ns_db = match base_au.level() {
		Level::Namespace(n) => (Some(n.as_str()), None),
		Level::Database(n, d) => (Some(n.as_str()), Some(d.as_str())),
		Level::Root | Level::Record(..) | Level::No => (None, None),
	};
	let ns = session
		.ns
		.clone()
		.or_else(|| default_ns_db.0.map(str::to_owned))
		.unwrap_or_else(|| "test".to_string());
	let db = session
		.db
		.clone()
		.or_else(|| default_ns_db.1.map(str::to_owned))
		.unwrap_or_else(|| "test".to_string());
	if !base_au.can_access_ns_db(&ns, &db) {
		return Err(PgError::insufficient_privilege(
			"permission denied: cannot mint record identity outside authorized namespace/database",
		));
	}
	let ac = session.ac.clone().unwrap_or_else(|| "jwt".to_string());
	let rid = match syn::record_id(subject) {
		Ok(rid) => rid,
		Err(_) => surrealdb_types::RecordId::new("user", subject.to_string()),
	};
	let rd = Value::RecordId(rid.clone());
	let au = Arc::new(Auth::for_record(rid.to_sql(), &ns, &db, &ac));
	Ok((rd, au))
}

fn claim_json_scalar_str(val: &serde_json::Value) -> String {
	match val {
		serde_json::Value::String(s) => s.clone(),
		other @ (serde_json::Value::Null
		| serde_json::Value::Bool(_)
		| serde_json::Value::Number(_)
		| serde_json::Value::Array(_)
		| serde_json::Value::Object(_)) => other.to_string(),
	}
}

#[expect(clippy::too_many_arguments)]
fn apply_claims_setting_to_session(
	session: &mut Session,
	base_session: Option<&Session>,
	gucs: &mut GucStore,
	txn_has_local_session_override: &mut bool,
	in_txn: bool,
	name: &str,
	val: &str,
	is_local: bool,
) -> Result<(), PgError> {
	let clean = val.trim().trim_matches('\'').trim_matches('"').trim();
	// The claim checks below match the name as the store keys on it: trimmed and lower-cased.
	let name = normalize_name(name);
	let name = name.as_str();
	let persist = !is_local || in_txn;

	let base_au =
		base_session.map(|b| Arc::clone(&b.au)).unwrap_or_else(|| Arc::clone(&session.au));
	let base_rd = base_session.map(|b| b.rd.clone()).unwrap_or_else(|| session.rd.clone());

	let base_is_system_level =
		matches!(base_au.level(), Level::Root | Level::Namespace(..) | Level::Database(..));
	let active_is_viewer_system =
		matches!(session.au.level(), Level::Root | Level::Namespace(..) | Level::Database(..))
			&& !session.au.has_editor_role();

	// Read-only system principals (e.g. Role::Viewer or roleless system principals, or an
	// Editor/Owner session narrowed via `SET [LOCAL] ROLE viewer`) may never mint record
	// identities, JWT claims, or switch to anonymous auth via `request.jwt.*`.
	if (base_is_system_level && !base_au.has_editor_role()) || active_is_viewer_system {
		return Err(PgError::insufficient_privilege(
			"permission denied: viewer role cannot set JWT claims",
		));
	}

	let active_allows_system = match session.au.level() {
		Level::Root | Level::Namespace(..) | Level::Database(..) => session.au.has_editor_role(),
		Level::Record(..) => true,
		Level::No => false,
	};
	let is_system_session =
		base_is_system_level && base_au.has_editor_role() && active_allows_system;

	if name == "request.jwt.claims" {
		let parsed_val: serde_json::Value = serde_json::from_str(clean).map_err(|err| {
			PgError::invalid_parameter_value(format!("invalid JSON in request.jwt.claims: {err}"))
		})?;

		let serde_json::Value::Object(claims_obj) = &parsed_val else {
			return Err(PgError::invalid_parameter_value(
				"request.jwt.claims must be a JSON object",
			));
		};

		if !is_system_session {
			for key in claims_obj.keys() {
				if key != "role" && key != "sub" && key != "id" {
					return Err(PgError::insufficient_privilege(format!(
						"permission denied: non-system session cannot set JWT claim \"{key}\""
					)));
				}
			}
		}

		let mut narrowed_to_anon = false;
		let mut new_au: Option<Arc<Auth>> = None;
		let mut new_rd: Option<Option<Value>> = None;
		let mut new_tk: Option<Option<Value>> = None;

		// Role claim check
		if let Some(role_val) = claims_obj.get("role") {
			let Some(role) = role_val.as_str() else {
				return Err(PgError::insufficient_privilege(
					"permission denied: invalid role claim in request.jwt.claims",
				));
			};
			if role.eq_ignore_ascii_case("anon") || role.eq_ignore_ascii_case("anonymous") {
				narrowed_to_anon = true;
				new_au =
					Some(Arc::new(Auth::new(Actor::new("anon".to_string(), vec![], Level::No))));
				new_rd = Some(None);
				new_tk = Some(None);
			} else if !is_system_session {
				return Err(PgError::insufficient_privilege(
					"permission denied: non-system session cannot elevate via request.jwt.claims",
				));
			}
		}

		// Subject claim check (`sub` and `id`).
		let effective_is_anon = narrowed_to_anon
			|| matches!(session.au.level(), Level::No)
			|| matches!(base_au.level(), Level::No);
		if !is_system_session {
			for key in ["sub", "id"] {
				if let Some(val) = claims_obj.get(key) {
					if effective_is_anon {
						return Err(PgError::insufficient_privilege(
							"permission denied: unauthenticated session cannot set identity via request.jwt.claims",
						));
					}
					let claimed = claim_json_scalar_str(val);
					if let Some(current_rd) = &base_rd {
						if !subject_names_record(current_rd, &claimed) {
							return Err(PgError::insufficient_privilege(
								"permission denied: cannot impersonate a different user via request.jwt.claims",
							));
						}
					} else {
						return Err(PgError::insufficient_privilege(
							"permission denied: non-system session cannot mint identity via request.jwt.claims",
						));
					}
				}
			}
		} else if let Some(sub_val) = claims_obj.get("sub").or_else(|| claims_obj.get("id")) {
			if effective_is_anon {
				return Err(PgError::insufficient_privilege(
					"permission denied: unauthenticated session cannot set identity via request.jwt.claims",
				));
			}
			let sub_str = claim_json_scalar_str(sub_val);
			let (rd, au) = minted_record_auth(session, &base_au, &sub_str)?;
			new_rd = Some(Some(rd));
			new_au = Some(au);
		}

		if is_system_session && !narrowed_to_anon {
			new_tk = Some(Some(parsed_val.into_value()));
		}

		let _ = gucs.set_identity(name, clean, is_local, in_txn)?;
		if persist {
			if is_local {
				*txn_has_local_session_override = true;
			}
			if let Some(au) = new_au {
				session.au = au;
			}
			if let Some(rd) = new_rd {
				session.rd = rd;
			}
			if let Some(tk) = new_tk {
				session.tk = tk;
			}
		}
		return Ok(());
	}

	if let Some(claim_key) = name.strip_prefix("request.jwt.claim.") {
		if claim_key.is_empty() {
			return Err(PgError::invalid_parameter_value("JWT claim name cannot be empty"));
		}

		let mut narrowed_to_anon = false;
		let mut new_au: Option<Arc<Auth>> = None;
		let mut new_rd: Option<Option<Value>> = None;
		let mut clear_tk = false;

		if claim_key.eq_ignore_ascii_case("role") {
			if clean.eq_ignore_ascii_case("anon") || clean.eq_ignore_ascii_case("anonymous") {
				narrowed_to_anon = true;
				new_au =
					Some(Arc::new(Auth::new(Actor::new("anon".to_string(), vec![], Level::No))));
				new_rd = Some(None);
				clear_tk = true;
			} else if !is_system_session {
				return Err(PgError::insufficient_privilege(
					"permission denied: non-system session cannot elevate via request.jwt.claim.role",
				));
			}
		} else if claim_key.eq_ignore_ascii_case("sub") || claim_key.eq_ignore_ascii_case("id") {
			if matches!(session.au.level(), Level::No) || matches!(base_au.level(), Level::No) {
				return Err(PgError::insufficient_privilege(
					"permission denied: unauthenticated session cannot set identity via request.jwt.claim.sub",
				));
			}
			if let Some(current_rd) = &base_rd {
				if !subject_names_record(current_rd, clean) {
					return Err(PgError::insufficient_privilege(
						"permission denied: cannot impersonate a different user via request.jwt.claim.sub",
					));
				}
			} else if is_system_session {
				let (rd, au) = minted_record_auth(session, &base_au, clean)?;
				new_rd = Some(Some(rd));
				new_au = Some(au);
			} else {
				return Err(PgError::insufficient_privilege(
					"permission denied: non-system session cannot mint identity via request.jwt.claim.sub",
				));
			}
		} else if !is_system_session {
			return Err(PgError::insufficient_privilege(format!(
				"permission denied: non-system session cannot set request.jwt.claim.{claim_key}"
			)));
		}

		let _ = gucs.set_identity(name, clean, is_local, in_txn)?;
		if persist {
			if is_local {
				*txn_has_local_session_override = true;
			}
			if let Some(au) = new_au {
				session.au = au;
			}
			if let Some(rd) = new_rd {
				session.rd = rd;
			}
			if clear_tk {
				session.tk = None;
			} else if is_system_session && !narrowed_to_anon {
				let mut obj = match session.tk.take() {
					Some(Value::Object(map)) => map,
					_ => surrealdb_types::Object::default(),
				};
				obj.insert(claim_key.to_string(), Value::String(clean.to_string()));
				session.tk = Some(Value::Object(obj));
			}
		}
		return Ok(());
	}

	let _ = gucs.set(name, clean, is_local, in_txn)?;
	Ok(())
}

/// Whether a claimed subject names exactly the record `rd`: its full record id
/// (`user:alice`) or its key alone (`alice`, `42`, a UUID). The whole claim must
/// be that spelling, so a subject that is only the tail of the record id
/// (`alice` against `user:malice`) or that merely starts with it
/// (`user:malice garbage`) never matches.
fn subject_names_record(rd: &Value, claimed: &str) -> bool {
	if claimed == rd.to_sql() {
		return true;
	}
	let Value::RecordId(rid) = rd else {
		return false;
	};
	match &rid.key {
		RecordIdKey::String(key) => claimed == key,
		RecordIdKey::Number(key) => claimed == key.to_string(),
		RecordIdKey::Uuid(key) => claimed == key.to_string(),
		RecordIdKey::Array(_) | RecordIdKey::Object(_) | RecordIdKey::Range(_) => false,
	}
}

/// Count a `0A000` refusal in the unsupported-feature metrics, and log it.
///
/// A refusal by the SQL planner is counted under the kind of construct it refused and not under
/// its message, which describes the client's statement: the counter and the log line carry no
/// client text.
fn record_unsupported(err: &PgError) {
	if err.code != "0A000" {
		return;
	}
	let construct = unsupported_construct(&err.message).unwrap_or(&err.message);
	global_metrics().record_unsupported_feature(construct);
}

/// The error for a COPY option that the record scanner cannot honour: the
/// delimiter, and for CSV the quote and escape, must each be one ASCII byte, and
/// the delimiter cannot be a line end.
fn copy_options_error(format: &Format) -> Option<PgError> {
	if !format.delimiter.is_ascii()
		|| (format.csv && !(format.quote.is_ascii() && format.escape.is_ascii()))
	{
		return Some(PgError::feature_not_supported(
			"COPY delimiter, quote and escape must be single one-byte characters",
		));
	}
	if format.delimiter == b'\n' || format.delimiter == b'\r' {
		return Some(PgError::invalid_parameter_value(
			"COPY delimiter cannot be newline or carriage return",
		));
	}
	None
}

/// Renders `name` as a PostgreSQL identifier, quoting it unless it is a plain
/// one. A name of `*` is quoted: it names a column, not a wildcard.
fn pg_ident(name: &str) -> String {
	if name == "*" {
		return "\"*\"".to_string();
	}
	struct Ident<'a>(&'a str);
	impl std::fmt::Display for Ident<'_> {
		fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
			print_ident(f, self.0)
		}
	}
	Ident(name).to_string()
}

/// The query that lists a table's column names in order.
fn copy_column_lookup_query(table: &str) -> String {
	format!(
		"SELECT column_name FROM information_schema.columns WHERE table_name = {} ORDER BY ordinal_position;",
		pg_string_literal(table)
	)
}

/// Renders `value` as a PostgreSQL string literal.
fn pg_string_literal(value: &str) -> String {
	struct Literal<'a>(&'a str);
	impl std::fmt::Display for Literal<'_> {
		fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
			print_string_literal(f, self.0)
		}
	}
	Literal(value).to_string()
}

/// Renders `key` as a SurrealQL object key: bare when it is a plain identifier,
/// otherwise as a double-quoted string.
fn surql_object_key(key: &str) -> String {
	let plain = key.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
		&& key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
	if plain {
		key.to_string()
	} else {
		format!("\"{}\"", key.replace('\\', "\\\\").replace('"', "\\\""))
	}
}

/// Converts a batch of COPY rows into native [`surrealdb_types::Value::Object`] values.
///
/// Returns `None` if any cell cannot be parsed directly, allowing `copy_flush_batch` to fall back
/// to the text-SQL path so malformed-input diagnostics stay identical.
fn copy_rows_to_values(
	rows: &[super::copy::Row],
	ingest: &Ingest,
) -> Option<Vec<surrealdb_types::Value>> {
	let mut out = Vec::with_capacity(rows.len());
	for row in rows {
		let mut obj = surrealdb_types::Object::new();
		for (j, val) in row.iter().enumerate() {
			let col = ingest.columns.get(j).map(|s| s.as_str()).unwrap_or("col");
			let stored_col = if ingest.record_id_column.as_deref() == Some(col) {
				"id"
			} else {
				col
			};
			let parsed = match ingest.links.get(j) {
				Some(Some((target, admits_none))) => link_to_value(val, target, *admits_none)?,
				_ => match ingest.col_types.get(j) {
					Some(Some(sql_type)) => typed_value_to_value(val, *sql_type)?,
					_ => untyped_copy_value(val),
				},
			};
			obj.insert(stored_col.to_owned(), parsed);
		}
		out.push(surrealdb_types::Value::Object(obj));
	}
	Some(out)
}

fn link_to_value(
	val: &Option<String>,
	target: &str,
	admits_none: bool,
) -> Option<surrealdb_types::Value> {
	let Some(text) = val else {
		return Some(if admits_none {
			surrealdb_types::Value::None
		} else {
			surrealdb_types::Value::Null
		});
	};
	if text.is_empty() {
		return None;
	}
	let key = if !(text.len() > 1 && text.starts_with('0'))
		&& let Ok(i) = text.parse::<i64>()
	{
		surrealdb_types::RecordIdKey::Number(i)
	} else {
		surrealdb_types::RecordIdKey::String(text.clone())
	};
	Some(surrealdb_types::Value::RecordId(surrealdb_types::RecordId::new(target, key)))
}

fn typed_value_to_value(
	val: &Option<String>,
	sql_type: surrealdb_sqlplan::SqlType,
) -> Option<surrealdb_types::Value> {
	use std::str::FromStr;

	use surrealdb_sqlplan::SqlType;
	use surrealdb_types::{Bytes, Date, Datetime, Number, Time, Timestamp, Uuid, Value};

	let Some(s) = val else {
		return Some(Value::Null);
	};
	match sql_type {
		SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name => {
			Some(Value::String(s.clone()))
		}
		SqlType::Bool => {
			let t = s.trim();
			if t.eq_ignore_ascii_case("t")
				|| t.eq_ignore_ascii_case("true")
				|| t.eq_ignore_ascii_case("y")
				|| t.eq_ignore_ascii_case("yes")
				|| t.eq_ignore_ascii_case("on")
				|| t == "1"
			{
				Some(Value::Bool(true))
			} else if t.eq_ignore_ascii_case("f")
				|| t.eq_ignore_ascii_case("false")
				|| t.eq_ignore_ascii_case("n")
				|| t.eq_ignore_ascii_case("no")
				|| t.eq_ignore_ascii_case("off")
				|| t == "0"
			{
				Some(Value::Bool(false))
			} else {
				None
			}
		}
		SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => {
			s.trim().parse::<i64>().ok().map(|i| Value::Number(Number::Int(i)))
		}
		SqlType::Float4 | SqlType::Float8 => s
			.trim()
			.parse::<f64>()
			.ok()
			.filter(|f| f.is_finite())
			.map(|f| Value::Number(Number::Float(f))),
		SqlType::Numeric => s
			.trim()
			.parse::<rust_decimal::Decimal>()
			.ok()
			.map(|d| Value::Number(Number::Decimal(d))),
		SqlType::Uuid => uuid::Uuid::parse_str(s.trim()).ok().map(|u| Value::Uuid(Uuid::from(u))),
		SqlType::Date => Date::from_str(s.trim()).ok().map(Value::Date),
		SqlType::Time | SqlType::Timetz => Time::from_str(s.trim()).ok().map(Value::Time),
		SqlType::Timestamp => {
			let iso = normalize_pg_copy_timestamp(s.trim(), false);
			Timestamp::from_str(&iso).ok().map(Value::Timestamp)
		}
		SqlType::TimestampTz => {
			let iso = normalize_pg_copy_timestamp(s.trim(), true);
			Datetime::from_str(&iso).ok().map(Value::Datetime)
		}
		SqlType::Json => {
			serde_json::from_str::<serde_json::Value>(s).ok().map(super::encode::json_to_value)
		}
		SqlType::Bytea => decode_pg_copy_bytea(s).map(|b| Value::Bytes(Bytes::from(b))),
		SqlType::Unknown
		| SqlType::UInt8
		| SqlType::Interval
		| SqlType::Array(_)
		| SqlType::Inet
		| SqlType::Cidr
		| SqlType::MacAddr
		| SqlType::Oid
		| SqlType::Regclass
		| SqlType::Record
		| SqlType::Int2Vector
		| SqlType::OidVector
		| SqlType::Vector
		| SqlType::Money
		| SqlType::PgLsn
		| SqlType::MacAddr8
		| SqlType::Bit
		| SqlType::Varbit
		| SqlType::Point
		| SqlType::Lseg
		| SqlType::Path
		| SqlType::PgBox
		| SqlType::Polygon
		| SqlType::Line
		| SqlType::Circle
		| SqlType::Range(_)
		| SqlType::Multirange(_)
		| SqlType::Year
		| SqlType::MySqlBit(_)
		| SqlType::Geometry(_) => Some(untyped_copy_value(val)),
	}
}

fn untyped_copy_value(val: &Option<String>) -> surrealdb_types::Value {
	use surrealdb_types::{Number, Value};

	match val {
		None => Value::Null,
		Some(s) => {
			if s.eq_ignore_ascii_case("t") || s.eq_ignore_ascii_case("true") {
				return Value::Bool(true);
			}
			if s.eq_ignore_ascii_case("f") || s.eq_ignore_ascii_case("false") {
				return Value::Bool(false);
			}
			if s.len() > 1 && s.starts_with('0') && !s.contains('.') {
				return Value::String(s.clone());
			}
			if let Ok(i) = s.parse::<i64>() {
				return Value::Number(Number::Int(i));
			}
			if let Ok(f) = s.parse::<f64>()
				&& f.is_finite()
				&& (s.contains('.') || s.contains('e') || s.contains('E'))
			{
				return Value::Number(Number::Float(f));
			}
			Value::String(s.clone())
		}
	}
}

/// A COPY field for a column declared as a link to `target`: text that reads as an integer names
/// an integer key, and any other non-empty text, `true` and `1.5` included, names the string key
/// it spells. NULL is NONE where the column admits that (`admits_none`) and stays NULL, which the
/// type check of the column refuses, where it does not. The empty text stays the empty string,
/// which the type check of the column refuses.
fn link_to_surrealql(val: &Option<String>, target: &str, admits_none: bool) -> String {
	let Some(text) = val else {
		return if admits_none {
			"NONE"
		} else {
			"NULL"
		}
		.to_string();
	};
	if text.is_empty() {
		return "''".to_string();
	}
	let literal = value_to_surrealql(val);
	let key = if literal.parse::<i64>().is_ok() {
		literal
	} else {
		string_literal(text)
	};
	format!("type::record({}, {key})", string_literal(target))
}

/// `text` as a quoted SurrealQL string.
fn string_literal(text: &str) -> String {
	format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Renders a `COPY FROM STDIN` field using the target column's declared SQL type so strings like
/// `'true'` or `'007'` are never coerced to booleans or integers, and typed values (`uuid`,
/// `numeric`, `jsonb`, `bytea`, `date`, `timestamp`, `timestamptz`, `time`) land with the exact
/// SurrealDB value kind expected by `SCHEMAFULL` tables.
fn typed_value_to_surrealql(val: &Option<String>, sql_type: surrealdb_sqlplan::SqlType) -> String {
	use base64::Engine as _;
	use surrealdb_sqlplan::SqlType;

	let Some(s) = val else {
		return "NULL".to_string();
	};
	match sql_type {
		SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name => {
			string_literal(s)
		}
		SqlType::Bool => {
			let t = s.trim();
			if t.eq_ignore_ascii_case("t")
				|| t.eq_ignore_ascii_case("true")
				|| t.eq_ignore_ascii_case("y")
				|| t.eq_ignore_ascii_case("yes")
				|| t.eq_ignore_ascii_case("on")
				|| t == "1"
			{
				"true".to_string()
			} else if t.eq_ignore_ascii_case("f")
				|| t.eq_ignore_ascii_case("false")
				|| t.eq_ignore_ascii_case("n")
				|| t.eq_ignore_ascii_case("no")
				|| t.eq_ignore_ascii_case("off")
				|| t == "0"
			{
				"false".to_string()
			} else {
				string_literal(s)
			}
		}
		SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => match s.trim().parse::<i64>() {
			Ok(i) => i.to_string(),
			Err(_) => string_literal(s),
		},
		SqlType::Float4 | SqlType::Float8 => match s.trim().parse::<f64>() {
			Ok(f) if f.is_finite() => {
				let txt = f.to_string();
				if txt.contains('.') || txt.contains('e') || txt.contains('E') {
					txt
				} else {
					format!("{txt}.0")
				}
			}
			_ => string_literal(s),
		},
		SqlType::Numeric => {
			let trimmed = s.trim();
			if trimmed.parse::<rust_decimal::Decimal>().is_ok() {
				format!("{trimmed}dec")
			} else {
				string_literal(s)
			}
		}
		SqlType::Uuid => {
			let trimmed = s.trim();
			if uuid::Uuid::parse_str(trimmed).is_ok() {
				format!("u{}", string_literal(trimmed))
			} else {
				string_literal(s)
			}
		}
		SqlType::Date => format!("<date>{}", string_literal(s.trim())),
		SqlType::Time | SqlType::Timetz => format!("<time>{}", string_literal(s.trim())),
		SqlType::Timestamp => {
			let iso = normalize_pg_copy_timestamp(s.trim(), false);
			format!("<timestamp>{}", string_literal(&iso))
		}
		SqlType::TimestampTz => {
			let iso = normalize_pg_copy_timestamp(s.trim(), true);
			format!("<datetime>{}", string_literal(&iso))
		}
		SqlType::Json => format!("encoding::json::decode({})", string_literal(s)),
		SqlType::Bytea => match decode_pg_copy_bytea(s) {
			Some(bytes) => {
				use base64::engine::general_purpose::STANDARD;
				let b64 = STANDARD.encode(bytes);
				format!("encoding::base64::decode({})", string_literal(&b64))
			}
			None => string_literal(s),
		},
		SqlType::Unknown
		| SqlType::UInt8
		| SqlType::Interval
		| SqlType::Array(_)
		| SqlType::Inet
		| SqlType::Cidr
		| SqlType::MacAddr
		| SqlType::Oid
		| SqlType::Regclass
		| SqlType::Record
		| SqlType::Int2Vector
		| SqlType::OidVector
		| SqlType::Vector
		| SqlType::Money
		| SqlType::PgLsn
		| SqlType::MacAddr8
		| SqlType::Bit
		| SqlType::Varbit
		| SqlType::Point
		| SqlType::Lseg
		| SqlType::Path
		| SqlType::PgBox
		| SqlType::Polygon
		| SqlType::Line
		| SqlType::Circle
		| SqlType::Range(_)
		| SqlType::Multirange(_)
		| SqlType::Year
		| SqlType::MySqlBit(_)
		| SqlType::Geometry(_) => value_to_surrealql(val),
	}
}

/// Normalizes PostgreSQL COPY timestamp text (such as `2025-01-02 03:04:05+00`) into ISO-8601 form
/// accepted by SurrealQL `<timestamp>` / `<datetime>` casts.
fn normalize_pg_copy_timestamp(text: &str, with_tz: bool) -> String {
	let mut out = text.replacen(' ', "T", 1);
	if with_tz {
		// Expand short PG offsets like `+00` or `-05` to `+00:00` / `-05:00`.
		let bytes = out.as_bytes();
		if bytes.len() >= 3
			&& (bytes[bytes.len() - 3] == b'+' || bytes[bytes.len() - 3] == b'-')
			&& bytes[bytes.len() - 2].is_ascii_digit()
			&& bytes[bytes.len() - 1].is_ascii_digit()
		{
			out.push_str(":00");
		} else if !out.ends_with('Z')
			&& !out.ends_with('z')
			&& !out
				.rsplit_once('T')
				.is_some_and(|(_, time)| time.contains('+') || time.contains('-'))
		{
			out.push('Z');
		}
	}
	out
}

/// Decodes PostgreSQL COPY `bytea` text (`\xHEX` hex format or escape format) into raw bytes.
fn decode_pg_copy_bytea(text: &str) -> Option<Vec<u8>> {
	if let Some(hex_str) = text.strip_prefix("\\x").or_else(|| text.strip_prefix("\\X")) {
		let bytes = hex_str.as_bytes();
		if !bytes.len().is_multiple_of(2) {
			return None;
		}
		let mut out = Vec::with_capacity(bytes.len() / 2);
		for pair in bytes.chunks_exact(2) {
			let hi = hex_nibble(pair[0])?;
			let lo = hex_nibble(pair[1])?;
			out.push((hi << 4) | lo);
		}
		return Some(out);
	}
	// Escape format
	let raw = text.as_bytes();
	let mut out = Vec::with_capacity(raw.len());
	let mut i = 0;
	while i < raw.len() {
		if raw[i] != b'\\' {
			out.push(raw[i]);
			i += 1;
			continue;
		}
		if i + 1 >= raw.len() {
			return None;
		}
		if raw[i + 1] == b'\\' {
			out.push(b'\\');
			i += 2;
		} else if i + 3 < raw.len()
			&& (b'0'..=b'3').contains(&raw[i + 1])
			&& (b'0'..=b'7').contains(&raw[i + 2])
			&& (b'0'..=b'7').contains(&raw[i + 3])
		{
			let val = ((raw[i + 1] - b'0') << 6) | ((raw[i + 2] - b'0') << 3) | (raw[i + 3] - b'0');
			out.push(val);
			i += 4;
		} else {
			return None;
		}
	}
	Some(out)
}

fn value_to_surrealql(val: &Option<String>) -> String {
	match val {
		None => "NULL".to_string(),
		Some(s) => {
			if s.eq_ignore_ascii_case("t") || s.eq_ignore_ascii_case("true") {
				return "true".to_string();
			}
			if s.eq_ignore_ascii_case("f") || s.eq_ignore_ascii_case("false") {
				return "false".to_string();
			}
			if s.len() > 1 && s.starts_with('0') && !s.contains('.') {
				return string_literal(s);
			}
			if let Ok(i) = s.parse::<i64>() {
				return i.to_string();
			}
			if let Ok(f) = s.parse::<f64>()
				&& f.is_finite()
				&& (s.contains('.') || s.contains('e') || s.contains('E'))
			{
				return f.to_string();
			}
			string_literal(s)
		}
	}
}

/// Rewrite Postgres positional parameters (`$1`, `$2`, …) into SurrealQL
/// parameters (`$_1`, `$_2`, …), skipping string literals and comments, and
/// return the rewritten query plus the highest positional index seen.
///
/// SurrealQL only accepts a parameter name that begins with a letter or
/// underscore, so a bare `$1` fails to parse; prefixing the digits with `_`
/// makes it a valid name that binds to the `_N` variable set in
/// [`Connection::handle_bind`].
fn rewrite_positional_params(query: &str) -> (String, usize) {
	#[derive(PartialEq)]
	enum State {
		Normal,
		Single,
		Double,
		Backtick,
		/// A `⟨…⟩`-delimited SurrealQL identifier/record-id.
		Angle,
		Line,
		Block,
	}
	let chars: Vec<char> = query.chars().collect();
	let mut out = String::with_capacity(query.len() + 8);
	let mut state = State::Normal;
	let mut max_index = 0usize;
	let mut i = 0;
	while i < chars.len() {
		let c = chars[i];
		let peek = chars.get(i + 1).copied();
		match state {
			State::Normal => match c {
				'\'' => {
					state = State::Single;
					out.push(c);
					i += 1;
				}
				'"' => {
					state = State::Double;
					out.push(c);
					i += 1;
				}
				'`' => {
					state = State::Backtick;
					out.push(c);
					i += 1;
				}
				'\u{27e8}' => {
					state = State::Angle;
					out.push(c);
					i += 1;
				}
				'-' if peek == Some('-') => {
					state = State::Line;
					out.push_str("--");
					i += 2;
				}
				'#' => {
					state = State::Line;
					out.push('#');
					i += 1;
				}
				'/' if peek == Some('*') => {
					state = State::Block;
					out.push_str("/*");
					i += 2;
				}
				'$' if peek.is_some_and(|p| p.is_ascii_digit()) => {
					out.push_str("$_");
					i += 1;
					let mut digits = String::new();
					while i < chars.len() && chars[i].is_ascii_digit() {
						digits.push(chars[i]);
						out.push(chars[i]);
						i += 1;
					}
					if let Ok(index) = digits.parse::<usize>() {
						max_index = max_index.max(index);
					}
				}
				_ => {
					out.push(c);
					i += 1;
				}
			},
			State::Single | State::Double => {
				out.push(c);
				i += 1;
				if c == '\\' {
					if let Some(next) = chars.get(i) {
						out.push(*next);
						i += 1;
					}
				} else if (state == State::Single && c == '\'')
					|| (state == State::Double && c == '"')
				{
					state = State::Normal;
				}
			}
			State::Backtick => {
				out.push(c);
				i += 1;
				if c == '`' {
					state = State::Normal;
				}
			}
			State::Angle => {
				out.push(c);
				i += 1;
				if c == '\u{27e9}' {
					state = State::Normal;
				}
			}
			State::Line => {
				out.push(c);
				i += 1;
				if c == '\n' {
					state = State::Normal;
				}
			}
			State::Block => {
				out.push(c);
				i += 1;
				if c == '*' && chars.get(i) == Some(&'/') {
					out.push('/');
					i += 1;
					state = State::Normal;
				}
			}
		}
	}
	(out, max_index)
}

/// The wire format code (text/binary) for column/parameter `i`, following the
/// Postgres convention: an empty list means all-text, a single entry applies
/// to every position, otherwise it is indexed per position.
fn format_at(formats: &[i16], i: usize) -> i16 {
	match formats.len() {
		0 => FORMAT_TEXT,
		1 => formats[0],
		_ => formats.get(i).copied().unwrap_or(FORMAT_TEXT),
	}
}

/// Whether an encoded DataRow fits the wire's `i32` length fields. The message
/// length and every field length are `i32`, so a row (or single cell) beyond
/// `i32::MAX` bytes would wrap negative and desync framing — reject it instead.
fn row_within_wire_limit(cells: &[Option<Vec<u8>>]) -> bool {
	wire_row_fits(cells.iter().map(|c| c.as_ref().map_or(0, Vec::len)))
}

/// Length-only core of [`row_within_wire_limit`], so the overflow boundary can
/// be tested without allocating multi-gigabyte buffers.
fn wire_row_fits(cell_lengths: impl Iterator<Item = usize>) -> bool {
	// DataRow overhead: 4-byte message length + 2-byte field count.
	let mut total: u64 = 6;
	for len in cell_lengths {
		// Each field is a 4-byte length prefix plus its data.
		total += 4 + len as u64;
		if total > i32::MAX as u64 {
			return false;
		}
	}
	true
}

/// Encode one cell in the requested wire format.
///
/// A `timestamptz` or `bytea` in the text format honours the session's `TextFormatOptions`
/// (`TimeZone`, `bytea_output`); the binary format does not depend on them.
fn encode_cell(
	value: Value,
	ty: &PgType,
	format: i16,
	opts: encode::TextFormatOptions,
) -> Result<Vec<u8>, PgError> {
	if format == FORMAT_BINARY {
		encode::encode_binary(value, ty)
	} else {
		encode::encode_text_with(value, ty, opts)
	}
}

/// Encode one result row's cells to wire bytes in the given per-column formats
/// (an empty `formats` slice means all-text), rejecting a row that would exceed
/// the i32 wire-length limit. Shared by the simple- and extended-protocol
/// result paths so the per-cell encoding and the wire-size guard live in one
/// place.
fn encode_row(
	row: Vec<Option<Value>>,
	columns: &[PgColumn],
	formats: &[i16],
	opts: encode::TextFormatOptions,
) -> Result<Vec<Option<Vec<u8>>>, PgError> {
	let mut cells = Vec::with_capacity(row.len());
	for (i, (cell, column)) in row.into_iter().zip(columns).enumerate() {
		match cell {
			Some(value) => {
				cells.push(Some(encode_cell(value, &column.ty, format_at(formats, i), opts)?))
			}
			None => cells.push(None),
		}
	}
	if !row_within_wire_limit(&cells) {
		return Err(PgError::feature_not_supported(
			"result row exceeds the maximum Postgres wire size",
		));
	}
	Ok(cells)
}

/// Percent-decode a single startup parameter value (for example `ns%2Fdb` sent
/// by URL-based PostgreSQL drivers whose path parser encodes `/`). Invalid `%`
/// sequences are kept verbatim so literal `%` characters in names stay intact.
fn percent_decode(input: &str) -> std::borrow::Cow<'_, str> {
	if !input.contains('%') {
		return std::borrow::Cow::Borrowed(input);
	}
	let bytes = input.as_bytes();
	let mut out = Vec::with_capacity(bytes.len());
	let mut i = 0;
	while i < bytes.len() {
		if bytes[i] == b'%'
			&& i + 2 < bytes.len()
			&& let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
		{
			out.push((hi << 4) | lo);
			i += 3;
		} else {
			out.push(bytes[i]);
			i += 1;
		}
	}
	match String::from_utf8(out) {
		Ok(decoded) => std::borrow::Cow::Owned(decoded),
		Err(_) => std::borrow::Cow::Borrowed(input),
	}
}

fn hex_nibble(b: u8) -> Option<u8> {
	match b {
		b'0'..=b'9' => Some(b - b'0'),
		b'a'..=b'f' => Some(b - b'a' + 10),
		b'A'..=b'F' => Some(b - b'A' + 10),
		_ => None,
	}
}

/// Interpret the startup `database` parameter as a `namespace/database`
/// selection.
///
/// A bare value with no `/` selects a namespace only — unless it equals the
/// username, in which case it is ignored: libpq defaults the database name to
/// the username, so `psql -U root` would otherwise silently select a
/// namespace called `root`. Percent-encoded separators such as `ns%2Fdb` are
/// decoded before splitting.
///
/// With `namespace`, from an `options=-c namespace=<ns>` setting, the
/// `database` parameter is the database name alone, so a client whose
/// connection-string parser keeps only the first path segment can still select
/// both. A `database` that names a namespace too (`ns/db`) is refused rather
/// than reconciled with it.
fn parse_database_param(
	user: &str,
	database: Option<&str>,
	namespace: Option<&str>,
) -> Result<(Option<String>, Option<String>), PgError> {
	let decoded_db = database.map(percent_decode);
	let database = decoded_db.as_deref();
	let non_empty = |s: &str| {
		if s.is_empty() {
			None
		} else {
			Some(s.to_string())
		}
	};
	if let Some(namespace) = namespace.and_then(non_empty) {
		return match database {
			Some(database) if database.contains('/') => {
				Err(PgError::invalid_parameter_value(format!(
					"database \"{database}\" names a namespace, and options names namespace \"{namespace}\""
				)))
			}
			None => Ok((Some(namespace), None)),
			Some(database) if database == user => Ok((Some(namespace), None)),
			Some(database) => Ok((Some(namespace), non_empty(database))),
		};
	}
	Ok(match database {
		None => (None, None),
		Some(database) => match database.split_once('/') {
			Some((ns, db)) => (non_empty(ns), non_empty(db)),
			None if database == user => (None, None),
			None => (non_empty(database), None),
		},
	})
}

/// The connection-terminating error for any failed authentication. Kept uniform
/// across cleartext and SCRAM so the failure reveals nothing about which
/// mechanism was attempted or why it failed.
fn auth_failed(user: &str) -> PgError {
	PgError::invalid_password(format!("password authentication failed for user \"{user}\"")).fatal()
}

/// The PostgreSQL isolation level a client requested, kept separately from the datastore's
/// [`Isolation`] so `READ UNCOMMITTED` can execute at `Isolation::ReadCommitted` (as PostgreSQL
/// itself does: dirty reads are never exposed) while `SHOW transaction_isolation` still echoes
/// `"read uncommitted"`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RequestedIsolation {
	ReadUncommitted,
	ReadCommitted,
	RepeatableRead,
	Serializable,
}

impl RequestedIsolation {
	/// The storage-engine isolation level this request executes at.
	fn engine(self) -> Isolation {
		match self {
			Self::ReadUncommitted | Self::ReadCommitted => Isolation::ReadCommitted,
			Self::RepeatableRead => Isolation::Snapshot,
			Self::Serializable => Isolation::Serializable,
		}
	}

	/// The canonical lowercase name PostgreSQL reports for this level.
	fn label(self) -> &'static str {
		match self {
			Self::ReadUncommitted => "read uncommitted",
			Self::ReadCommitted => "read committed",
			Self::RepeatableRead => "repeatable read",
			Self::Serializable => "serializable",
		}
	}
}

/// The isolation level a `default_transaction_isolation` or `transaction_isolation`
/// setting names. `read uncommitted` is accepted and executes as `read committed`
/// (matching PostgreSQL, which never permits dirty reads); `read committed` refreshes
/// its read snapshot per statement; `repeatable read` is transaction-scoped snapshot
/// isolation; and `serializable` is serializable snapshot isolation.
fn isolation_setting(value: &str) -> Result<RequestedIsolation, PgError> {
	let level = value.trim().trim_matches(|c| c == '\'' || c == '"').trim();
	let normalised = level.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
	match normalised.as_str() {
		"serializable" => Ok(RequestedIsolation::Serializable),
		"repeatable read" | "default" => Ok(RequestedIsolation::RepeatableRead),
		"read committed" => Ok(RequestedIsolation::ReadCommitted),
		"read uncommitted" => Ok(RequestedIsolation::ReadUncommitted),
		_ => Err(PgError::invalid_parameter_value(format!(
			"invalid value for isolation level: \"{level}\""
		))),
	}
}

/// The value of the Boolean setting `mode` as `SET` states it, or the refusal PostgreSQL gives
/// for text that is no Boolean.
fn boolean_mode(mode: TransactionMode, text: &str) -> Result<bool, PgError> {
	boolean_setting(text).ok_or_else(|| {
		PgError::invalid_parameter_value(format!(
			"parameter \"{}\" requires a Boolean value",
			mode.name()
		))
	})
}

/// The modes of a `BEGIN` or `START TRANSACTION`, after its keywords: whether it
/// is read-only, the isolation level it asks for and the `DEFERRABLE` mode it names, if any.
///
/// Every SQL standard isolation level is accepted: `SERIALIZABLE` runs as `Serializable`,
/// `REPEATABLE READ` as `Snapshot`, and `READ COMMITTED` and `READ UNCOMMITTED` both run as
/// `ReadCommitted` (matching PostgreSQL, which treats `READ UNCOMMITTED` as `READ COMMITTED`).
/// `[NOT] DEFERRABLE` is accepted with any other modes, as PostgreSQL accepts it; see
/// [`Connection::set_transaction`] for what it does. `None` means a token that is not a mode,
/// so the statement is not intercepted and the dialect parser reports it.
fn begin_modes(tokens: &[String]) -> Option<(bool, Option<RequestedIsolation>, Option<bool>)> {
	let (read_only, isolation, deferrable) = transaction_modes(tokens)?;
	Some((read_only.unwrap_or(false), isolation, deferrable))
}

/// The modes of a transaction statement, as [`begin_modes`] reads them, with a read mode that
/// the statement leaves out kept apart from `READ WRITE`: a `SET TRANSACTION` changes only the
/// modes it names. The third is the `DEFERRABLE` mode the statement names, if any.
fn transaction_modes(
	tokens: &[String],
) -> Option<(Option<bool>, Option<RequestedIsolation>, Option<bool>)> {
	let at = |i: usize| tokens.get(i).map(String::as_str);
	let mut read_only = None;
	let mut isolation = None;
	let mut deferrable = None;
	let mut i = 0;
	while i < tokens.len() {
		match tokens[i].as_str() {
			"TRANSACTION" | "WORK" => i += 1,
			"ISOLATION" => {
				if at(i + 1) != Some("LEVEL") {
					return None;
				}
				match (at(i + 2), at(i + 3)) {
					(Some("SERIALIZABLE"), _) => {
						isolation = Some(RequestedIsolation::Serializable);
						i += 3;
					}
					(Some("REPEATABLE"), Some("READ")) => {
						isolation = Some(RequestedIsolation::RepeatableRead);
						i += 4;
					}
					(Some("READ"), Some("COMMITTED")) => {
						isolation = Some(RequestedIsolation::ReadCommitted);
						i += 4;
					}
					(Some("READ"), Some("UNCOMMITTED")) => {
						isolation = Some(RequestedIsolation::ReadUncommitted);
						i += 4;
					}
					_ => return None,
				}
			}
			"READ" => {
				match at(i + 1) {
					Some("ONLY") => read_only = Some(true),
					Some("WRITE") => read_only = Some(false),
					_ => return None,
				}
				i += 2;
			}
			"NOT" => {
				if at(i + 1) != Some("DEFERRABLE") {
					return None;
				}
				deferrable = Some(false);
				i += 2;
			}
			"DEFERRABLE" => {
				deferrable = Some(true);
				i += 1;
			}
			_ => return None,
		}
	}
	Some((read_only, isolation, deferrable))
}

/// An intercepted transaction-control statement.
#[derive(Clone, PartialEq, Eq, Debug)]
enum TxnOp {
	Begin {
		read_only: bool,
		isolation: Option<RequestedIsolation>,
		/// The `DEFERRABLE` mode the statement names, `None` for the session's default.
		deferrable: Option<bool>,
	},
	/// `SET TRANSACTION modes`, the modes it names; see [`Connection::set_transaction`].
	SetTransaction {
		read_only: Option<bool>,
		isolation: Option<RequestedIsolation>,
		deferrable: Option<bool>,
	},
	Commit,
	Rollback,
	Savepoint(String),
	ReleaseSavepoint(String),
	RollbackSavepoint(String),
}

/// Recognise a standalone transaction-control statement, tolerating the
/// modifier clauses drivers and ORMs emit (`BEGIN ISOLATION LEVEL ...`,
/// `START TRANSACTION READ WRITE`, `COMMIT WORK`, ...). `stripped` is the
/// statement with its comments taken out. Only a single statement is matched
/// — a script with a second `;`-separated statement passes through to the
/// executor unchanged.
/// The name a savepoint token stands for, resolved as PostgreSQL resolves an identifier: a
/// double-quoted name is taken exactly, `""` standing for one quote, and any other is folded to
/// lower case. Savepoint names are then compared exactly.
fn savepoint_ident(token: &str) -> Option<String> {
	let name = match token.strip_prefix('"').and_then(|rest| rest.strip_suffix('"')) {
		Some(inner) => inner.replace("\"\"", "\""),
		None if token.contains('"') => return None,
		None => token.trim_matches('`').to_ascii_lowercase(),
	};
	(!name.is_empty()).then_some(name)
}

/// The words of a transaction-control statement: runs of text between ASCII whitespace, a
/// double-quoted identifier being part of its word whatever it holds, `""` included. `None` when
/// a quote is left open or a `;` stands outside quotes, since a second statement in the same
/// string is no standalone control statement.
fn control_words(text: &str) -> Option<Vec<&str>> {
	let bytes = text.as_bytes();
	let mut words = Vec::new();
	let mut pos = 0;
	while pos < bytes.len() {
		if bytes[pos].is_ascii_whitespace() {
			pos += 1;
			continue;
		}
		let start = pos;
		let mut quoted = false;
		while pos < bytes.len() {
			match bytes[pos] {
				b'"' if quoted && bytes.get(pos + 1) == Some(&b'"') => pos += 2,
				b'"' => {
					quoted = !quoted;
					pos += 1;
				}
				b';' if !quoted => return None,
				b if !quoted && b.is_ascii_whitespace() => break,
				_ => pos += 1,
			}
		}
		if quoted {
			return None;
		}
		words.push(&text[start..pos]);
	}
	Some(words)
}

fn transaction_op(stripped: &str) -> Option<TxnOp> {
	let stripped = stripped.trim().trim_end_matches(';').trim();
	let mut tokens_raw = control_words(stripped)?.into_iter();
	let first = tokens_raw.next()?;
	let first_upper = first.to_ascii_uppercase();

	if first_upper == "SAVEPOINT" {
		let name = tokens_raw.next()?;
		if tokens_raw.next().is_none()
			&& let Some(name) = savepoint_ident(name)
		{
			return Some(TxnOp::Savepoint(name));
		}
		return None;
	}

	if first_upper == "RELEASE" {
		let mut next = tokens_raw.next()?;
		if next.eq_ignore_ascii_case("SAVEPOINT") {
			next = tokens_raw.next()?;
		}
		if tokens_raw.next().is_none()
			&& let Some(name) = savepoint_ident(next)
		{
			return Some(TxnOp::ReleaseSavepoint(name));
		}
		return None;
	}

	if first_upper == "ROLLBACK" || first_upper == "ABORT" {
		let mut next_opt = tokens_raw.next();
		if let Some(t) = next_opt
			&& (t.eq_ignore_ascii_case("WORK") || t.eq_ignore_ascii_case("TRANSACTION"))
		{
			next_opt = tokens_raw.next();
		}
		if let Some(t) = next_opt
			&& t.eq_ignore_ascii_case("TO")
		{
			let mut name_opt = tokens_raw.next()?;
			if name_opt.eq_ignore_ascii_case("SAVEPOINT") {
				name_opt = tokens_raw.next()?;
			}
			if tokens_raw.next().is_none()
				&& let Some(name) = savepoint_ident(name_opt)
			{
				return Some(TxnOp::RollbackSavepoint(name));
			}
			return None;
		}
	}

	const MODIFIERS: &[&str] = &[
		"TRANSACTION",
		"WORK",
		"ISOLATION",
		"LEVEL",
		"SERIALIZABLE",
		"REPEATABLE",
		"READ",
		"WRITE",
		"ONLY",
		"COMMITTED",
		"UNCOMMITTED",
		"DEFERRABLE",
		"NOT",
		"AND",
		"NO",
		"CHAIN",
	];

	// Modes may be separated by commas, as in `BEGIN ISOLATION LEVEL READ
	// COMMITTED, READ ONLY`.
	let spaced = stripped.replace(',', " ");
	let mut tokens = spaced.split_whitespace().map(str::to_ascii_uppercase);
	let first = tokens.next()?;
	match first.as_str() {
		"BEGIN" => {
			let remaining: Vec<String> = tokens.collect();
			let (read_only, isolation, deferrable) = begin_modes(&remaining)?;
			Some(TxnOp::Begin {
				read_only,
				isolation,
				deferrable,
			})
		}
		"START" => {
			if tokens.next().as_deref() != Some("TRANSACTION") {
				return None;
			}
			let remaining: Vec<String> = tokens.collect();
			let (read_only, isolation, deferrable) = begin_modes(&remaining)?;
			Some(TxnOp::Begin {
				read_only,
				isolation,
				deferrable,
			})
		}
		"SET" => {
			if tokens.next().as_deref() != Some("TRANSACTION") {
				return None;
			}
			let remaining: Vec<String> = tokens.collect();
			// The modes alone: `SET TRANSACTION` needs one, and `SNAPSHOT` is no mode.
			if remaining.is_empty()
				|| remaining.iter().any(|t| matches!(t.as_str(), "TRANSACTION" | "WORK"))
			{
				return None;
			}
			let (read_only, isolation, deferrable) = transaction_modes(&remaining)?;
			Some(TxnOp::SetTransaction {
				read_only,
				isolation,
				deferrable,
			})
		}
		"COMMIT" | "END" => {
			let remaining: Vec<String> = tokens.collect();
			if remaining.iter().all(|t| MODIFIERS.contains(&t.as_str())) {
				Some(TxnOp::Commit)
			} else {
				None
			}
		}
		"ROLLBACK" | "ABORT" => {
			let remaining: Vec<String> = tokens.collect();
			if remaining.iter().all(|t| MODIFIERS.contains(&t.as_str())) {
				Some(TxnOp::Rollback)
			} else {
				None
			}
		}
		_ => None,
	}
}

/// Remove SQL comments (`-- …`, `# …` to EOL and `/* … */`) as the MySQL and GQL dialects write
/// them, so lexical statement matching is not fooled by an embedded comment. PostgreSQL text has
/// its comments taken out by [`statements::without_comments`].
fn strip_sql_comments(sql: &str) -> String {
	let bytes = sql.as_bytes();
	let mut out = String::with_capacity(sql.len());
	let mut i = 0;
	while i < bytes.len() {
		match bytes[i] {
			b'-' if bytes.get(i + 1) == Some(&b'-') => {
				while i < bytes.len() && bytes[i] != b'\n' {
					i += 1;
				}
			}
			b'#' => {
				while i < bytes.len() && bytes[i] != b'\n' {
					i += 1;
				}
			}
			b'/' if bytes.get(i + 1) == Some(&b'*') => {
				i += 2;
				while i < bytes.len() && !(bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/')) {
					i += 1;
				}
				i += 2;
				out.push(' ');
			}
			_ => {
				// Copy one full UTF-8 char.
				let ch = sql[i..].chars().next().expect("valid char boundary");
				out.push(ch);
				i += ch.len_utf8();
			}
		}
	}
	out
}

/// An intercepted `SET` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SetStatement {
	name: String,
	value: String,
	is_local: bool,
}

/// GUCs that drivers set on connect; accepted as silent no-ops (their effect is
/// either irrelevant to SurrealDB or already the fixed server default). Matched
/// in any dialect, since these are never valid GQL mutation property names.
const NO_OP_GUCS: &[&str] = &[
	"extra_float_digits",
	"application_name",
	"client_encoding",
	"datestyle",
	"timezone",
	"statement_timeout",
	"search_path",
	"standard_conforming_strings",
	"client_min_messages",
	"bytea_output",
	"intervalstyle",
];

/// Whether a GUC name is in the connect-time no-op allowlist (case-insensitive).
fn is_no_op_guc(name: &str) -> bool {
	NO_OP_GUCS.iter().any(|g| name.eq_ignore_ascii_case(g))
}

/// `s` without a leading `prefix`, compared ASCII case-insensitively. The comparison is on
/// bytes, so a multi-byte character that spans the end of the prefix is a mismatch, never a
/// slice inside a character.
fn strip_prefix_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
	let n = prefix.len();
	if s.as_bytes().get(..n).is_some_and(|b| b.eq_ignore_ascii_case(prefix.as_bytes())) {
		s.get(n..)
	} else {
		None
	}
}

/// Recognise a `SET [LOCAL|SESSION] name = value` / `SET name TO value` statement, given with
/// its comments taken out.
/// Parse `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }` into
/// `(names_or_all, deferred)`. Returns `None` for any other statement.
fn set_constraints_statement(stripped: &str) -> Option<(Option<Vec<String>>, bool)> {
	let body = stripped.trim().trim_end_matches(';').trim();
	let mut chars = body.chars().peekable();
	let read_word = |it: &mut std::iter::Peekable<std::str::Chars<'_>>| -> Option<String> {
		while it.peek().is_some_and(|c| c.is_whitespace()) {
			it.next();
		}
		if it.peek() == Some(&'"') {
			it.next();
			let mut out = String::new();
			while let Some(c) = it.next() {
				if c == '"' {
					if it.peek() == Some(&'"') {
						it.next();
						out.push('"');
					} else {
						break;
					}
				} else {
					out.push(c);
				}
			}
			return Some(out);
		}
		let mut out = String::new();
		while let Some(&c) = it.peek() {
			if c.is_whitespace() || c == ',' {
				break;
			}
			out.push(c);
			it.next();
		}
		(!out.is_empty()).then_some(out)
	};
	if !read_word(&mut chars)?.eq_ignore_ascii_case("set") {
		return None;
	}
	if !read_word(&mut chars)?.eq_ignore_ascii_case("constraints") {
		return None;
	}
	let mut items = Vec::new();
	let deferred;
	loop {
		while chars.peek().is_some_and(|c| c.is_whitespace()) {
			chars.next();
		}
		let word = read_word(&mut chars)?;
		if items.is_empty() && word.eq_ignore_ascii_case("all") {
			let mode = read_word(&mut chars)?;
			deferred = if mode.eq_ignore_ascii_case("deferred") {
				true
			} else if mode.eq_ignore_ascii_case("immediate") {
				false
			} else {
				return None;
			};
			if read_word(&mut chars).is_some() {
				return None;
			}
			return Some((None, deferred));
		}
		// Strip optional `public.` qualifier from constraint name.
		let clean = match strip_prefix_case(&word, "public.") {
			Some(rest) if !rest.is_empty() => rest.trim_matches('"').to_owned(),
			_ => word,
		};
		items.push(clean);
		while chars.peek().is_some_and(|c| c.is_whitespace()) {
			chars.next();
		}
		if chars.peek() == Some(&',') {
			chars.next();
			continue;
		}
		let mode = read_word(&mut chars)?;
		deferred = if mode.eq_ignore_ascii_case("deferred") {
			true
		} else if mode.eq_ignore_ascii_case("immediate") {
			false
		} else {
			return None;
		};
		if read_word(&mut chars).is_some() {
			return None;
		}
		break;
	}
	(!items.is_empty()).then_some((Some(items), deferred))
}

fn set_statement(stripped: &str) -> Option<SetStatement> {
	let rest = stripped.trim().trim_end_matches(';').trim();
	if rest.contains(';') {
		return None;
	}
	let mut words = rest.splitn(2, char::is_whitespace);
	if !words.next()?.eq_ignore_ascii_case("SET") {
		return None;
	}
	let mut assignment = words.next().unwrap_or("").trim();
	let mut is_local = false;

	if let Some(after) = strip_prefix_case(assignment, "LOCAL ") {
		is_local = true;
		assignment = after.trim();
	} else if let Some(after) = strip_prefix_case(assignment, "SESSION ") {
		assignment = after.trim();
	}

	// SET [LOCAL] TIME ZONE ...
	if let Some(after) = strip_prefix_case(assignment, "TIME ZONE") {
		let val = after.trim();
		let val = val.strip_prefix('=').unwrap_or(val).trim();
		let val = if let Some(after_to) = strip_prefix_case(val, "TO ") {
			after_to.trim()
		} else {
			val
		};
		return Some(SetStatement {
			name: "timezone".to_string(),
			value: val.to_string(),
			is_local,
		});
	}

	// SET NAMES ...
	if let Some(after) = strip_prefix_case(assignment, "NAMES ") {
		let val = after.trim();
		return Some(SetStatement {
			name: "client_encoding".to_string(),
			value: val.to_string(),
			is_local,
		});
	}

	let first_word = assignment.split_whitespace().next().unwrap_or("");
	if first_word.eq_ignore_ascii_case("ROLE") {
		let after = assignment[first_word.len()..].trim();
		let val = if let Some(after_to) = strip_prefix_case(after, "TO ") {
			after_to.trim()
		} else if let Some(after_eq) = after.strip_prefix('=') {
			after_eq.trim()
		} else {
			after
		};
		return Some(SetStatement {
			name: "role".to_string(),
			value: val.to_string(),
			is_local,
		});
	}
	if first_word.eq_ignore_ascii_case("TRANSACTION") {
		return Some(SetStatement {
			name: String::new(),
			value: assignment.to_string(),
			is_local,
		});
	}

	// Split on the first `=` or a ` TO ` keyword.
	let split = assignment.find('=').map(|i| (assignment[..i].trim(), assignment[i + 1..].trim()));
	let split = split.or_else(|| {
		assignment
			.to_ascii_uppercase()
			.find(" TO ")
			.map(|i| (assignment[..i].trim(), assignment[i + 4..].trim()))
	});
	Some(match split {
		Some((name, value)) => {
			let clean_name = name.trim_matches('"').trim_matches('`').to_string();
			SetStatement {
				name: clean_name,
				value: value.to_string(),
				is_local,
			}
		}
		None => SetStatement {
			name: String::new(),
			value: assignment.to_string(),
			is_local,
		},
	})
}

/// Recognise a `SHOW <param>` or `SHOW ALL` statement, given with its comments taken out.
fn show_param(stripped: &str) -> Option<String> {
	let rest = stripped.trim().trim_end_matches(';').trim();
	if rest.contains(';') {
		return None;
	}
	let mut words = rest.split_whitespace();
	if !words.next()?.eq_ignore_ascii_case("SHOW") {
		return None;
	}
	let first = words.next()?;
	if first.eq_ignore_ascii_case("TIME") {
		if let Some(second) = words.next()
			&& second.eq_ignore_ascii_case("ZONE")
		{
			return Some("timezone".to_string());
		}
		return Some("time".to_string());
	}
	if first.eq_ignore_ascii_case("ALL") {
		return Some("ALL".to_string());
	}
	// `SHOW TRANSACTION ISOLATION LEVEL`, as drivers ask for the level, reads the setting
	// `transaction_isolation`.
	if first.eq_ignore_ascii_case("TRANSACTION") {
		let rest: Vec<&str> = words.collect();
		if let [isolation, level] = rest.as_slice()
			&& isolation.eq_ignore_ascii_case("ISOLATION")
			&& level.eq_ignore_ascii_case("LEVEL")
		{
			return Some("transaction_isolation".to_string());
		}
	}
	Some(first.trim_matches('"').trim_matches('`').to_string())
}

/// Recognise a `RESET <param>` or `RESET ALL` statement, given with its comments taken out.
fn reset_param(stripped: &str) -> Option<String> {
	let rest = stripped.trim().trim_end_matches(';').trim();
	if rest.contains(';') {
		return None;
	}
	let mut words = rest.split_whitespace();
	if !words.next()?.eq_ignore_ascii_case("RESET") {
		return None;
	}
	let first = words.next()?;
	if first.eq_ignore_ascii_case("TIME") {
		if let Some(second) = words.next()
			&& second.eq_ignore_ascii_case("ZONE")
		{
			return Some("timezone".to_string());
		}
		return Some("time".to_string());
	}
	if first.eq_ignore_ascii_case("ALL") {
		return Some("ALL".to_string());
	}
	Some(first.trim_matches('"').trim_matches('`').to_string())
}

/// Split the first statement before the first unquoted semicolon, returning
/// `(first_stmt, remainder)`. If no semicolon is found, returns `(sql, "")`.
///
/// This reads text as the MySQL and GQL dialects write it (`#` starts a comment, a backslash
/// escapes a quote); PostgreSQL text is split by [`statements::split_first`], which reads it as
/// the PostgreSQL parser does.
fn split_first_statement(sql: &str) -> (&str, &str) {
	let bytes = sql.as_bytes();
	let mut i = 0;
	let len = bytes.len();

	while i < len {
		match bytes[i] {
			b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
				i += 2;
				while i < len && bytes[i] != b'\n' {
					i += 1;
				}
			}
			b'#' => {
				i += 1;
				while i < len && bytes[i] != b'\n' {
					i += 1;
				}
			}
			b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
				i += 2;
				while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
					i += 1;
				}
				if i + 1 < len {
					i += 2;
				} else {
					i = len;
				}
			}
			b'\'' => {
				i += 1;
				while i < len {
					if bytes[i] == b'\'' {
						if i + 1 < len && bytes[i + 1] == b'\'' {
							i += 2;
						} else {
							i += 1;
							break;
						}
					} else if bytes[i] == b'\\' {
						i += 2;
					} else {
						i += 1;
					}
				}
			}
			b'"' => {
				i += 1;
				while i < len {
					if bytes[i] == b'"' {
						if i + 1 < len && bytes[i + 1] == b'"' {
							i += 2;
						} else {
							i += 1;
							break;
						}
					} else {
						i += 1;
					}
				}
			}
			b'$' => {
				let tag_start = i;
				let mut j = i + 1;
				while j < len && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
					j += 1;
				}
				if j < len && bytes[j] == b'$' {
					let tag = &sql[tag_start..=j];
					i = j + 1;
					if let Some(pos) = sql[i..].find(tag) {
						i += pos + tag.len();
					} else {
						i = len;
					}
				} else {
					i += 1;
				}
			}
			b';' => {
				return (&sql[..i], &sql[i + 1..]);
			}
			_ => {
				i += 1;
			}
		}
	}
	(sql, "")
}

/// Split a SQL string containing multiple statements separated by semicolons into individual
/// statement slices, respecting single quotes, double quotes, dollar quotes, and SQL comments.
///
/// This reads text as the MySQL dialect writes it (`#` starts a comment, a backslash escapes a
/// quote); PostgreSQL text is split by [`statements::split`], which reads it as the PostgreSQL
/// parser does.
fn split_statements(sql: &str) -> Vec<&str> {
	let bytes = sql.as_bytes();
	let mut stmts = Vec::new();
	let mut start = 0;
	let mut i = 0;
	let len = bytes.len();

	while i < len {
		match bytes[i] {
			b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
				i += 2;
				while i < len && bytes[i] != b'\n' {
					i += 1;
				}
			}
			b'#' => {
				i += 1;
				while i < len && bytes[i] != b'\n' {
					i += 1;
				}
			}
			b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
				i += 2;
				while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
					i += 1;
				}
				if i + 1 < len {
					i += 2;
				}
			}
			b'\'' => {
				i += 1;
				while i < len {
					if bytes[i] == b'\'' {
						if i + 1 < len && bytes[i + 1] == b'\'' {
							i += 2;
						} else {
							i += 1;
							break;
						}
					} else if bytes[i] == b'\\' {
						i += 2;
					} else {
						i += 1;
					}
				}
			}
			b'"' => {
				i += 1;
				while i < len {
					if bytes[i] == b'"' {
						if i + 1 < len && bytes[i + 1] == b'"' {
							i += 2;
						} else {
							i += 1;
							break;
						}
					} else {
						i += 1;
					}
				}
			}
			b'$' => {
				let tag_start = i;
				let mut j = i + 1;
				while j < len && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
					j += 1;
				}
				if j < len && bytes[j] == b'$' {
					let tag = &sql[tag_start..=j];
					i = j + 1;
					if let Some(pos) = sql[i..].find(tag) {
						i += pos + tag.len();
					} else {
						i = len;
					}
				} else {
					i += 1;
				}
			}
			b';' => {
				let stmt = sql[start..i].trim();
				if !stmt.is_empty() {
					stmts.push(stmt);
				}
				i += 1;
				start = i;
			}
			_ => {
				i += 1;
			}
		}
	}
	let trailing = sql[start..].trim();
	if !trailing.is_empty() {
		stmts.push(trailing);
	}
	stmts
}

/// The value of the setting `name` in a Postgres `options` startup string,
/// given as `-c name=value`, `-cname=value` or a bare `name=value`; the first
/// occurrence wins.
fn option_setting<'a>(options: &'a str, name: &str) -> Option<&'a str> {
	let mut tokens = options.split_whitespace();
	while let Some(token) = tokens.next() {
		let setting = if token == "-c" {
			tokens.next()?
		} else {
			token.strip_prefix("-c").unwrap_or(token)
		};
		if let Some((key, value)) = setting.split_once('=')
			&& key == name
		{
			return Some(value);
		}
	}
	None
}

/// Parse a Postgres `options` startup string for a `-c dialect=<name>` (or
/// bare `dialect=<name>`) setting.
fn dialect_from_options(options: &str) -> Option<Dialect> {
	option_setting(options, "dialect").and_then(parse_dialect)
}

/// The refusal of a dialect that belongs to another protocol.
fn not_over_pgwire(dialect: Dialect) -> PgError {
	PgError::feature_not_supported(format!(
		"the {} dialect is not available over the PostgreSQL protocol",
		dialect_name(dialect)
	))
}

/// Parse a dialect name (case-insensitive) as used by `options` and `SET`.
fn parse_dialect(value: &str) -> Option<Dialect> {
	match value.trim().trim_matches('\'').trim_matches('"').to_ascii_lowercase().as_str() {
		"surrealql" | "surql" => Some(Dialect::SurrealQl),
		"postgres" | "postgresql" | "pgsql" | "sql" => Some(Dialect::PgSql),
		"mysql" => Some(Dialect::MySql),
		"gql" => Some(Dialect::Gql),
		_ => None,
	}
}

/// The canonical name of a dialect, as [`parse_dialect`] accepts it. Used in the
/// messages a client sees when a dialect is refused.
fn dialect_name(dialect: Dialect) -> &'static str {
	match dialect {
		Dialect::SurrealQl => "surrealql",
		Dialect::Gql => "gql",
		Dialect::PgSql => "pgsql",
		Dialect::MySql => "mysql",
	}
}

/// Whether `messages`, backend messages as they are written to the client, hold an
/// `ErrorResponse`.
fn holds_error_response(messages: &[u8]) -> bool {
	let mut rest = messages;
	while let [tag, a, b, c, d, ..] = rest {
		if *tag == b'E' {
			return true;
		}
		let len = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
		let Some((_, tail)) = rest.split_at_checked(1 + len) else {
			return false;
		};
		rest = tail;
	}
	false
}

/// The number of statements [`Connection::temp_drop_statements`] emits for one table.
const TEMP_DROP_STATEMENTS: usize = 2;

/// One temporary table's share of the `ON COMMIT` cleanup request: `statements` consecutive
/// statements of it, which remove the table when `drop` and delete its rows otherwise.
struct TempCleanup {
	logical: String,
	drop: bool,
	statements: usize,
}

/// Whether each cleanup in `cleanups` succeeded, given whether each statement of the request
/// they make up in order succeeded. A cleanup succeeded only if every one of its statements
/// returned a result and none of them failed; a cleanup of no statements succeeded.
fn temp_cleanup_outcomes(cleanups: &[TempCleanup], succeeded: &[bool]) -> Vec<bool> {
	let mut at = 0;
	cleanups
		.iter()
		.map(|cleanup| {
			let end = at + cleanup.statements;
			let done = cleanup.statements == 0
				|| succeeded.get(at..end).is_some_and(|results| results.iter().all(|ok| *ok));
			at = end;
			done
		})
		.collect()
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use surrealdb_core::dbs::Session;
	use surrealdb_iam::{Actor, Auth, Level, Role};
	use surrealdb_types::{RecordId, RecordIdKey, Value};

	use super::{
		Dialect, GucStore, RequestedIsolation, SetStatement, TxnOp,
		apply_claims_setting_to_session, apply_role_setting_to_session, copy_column_lookup_query,
		dialect_from_options, dialect_name, isolation_setting, option_setting,
		parse_database_param, parse_dialect, pg_ident, pg_string_literal,
		rewrite_positional_params, row_within_wire_limit, split_first_statement, split_statements,
		subject_names_record, surql_object_key, wire_row_fits,
	};

	#[test]
	fn a_temp_cleanup_succeeds_only_if_each_of_its_statements_does() {
		let cleanup = |logical: &str, drop: bool, statements: usize| super::TempCleanup {
			logical: logical.to_owned(),
			drop,
			statements,
		};
		let cleanups = [
			cleanup("rows", false, 1),
			cleanup("dropped", true, super::TEMP_DROP_STATEMENTS),
			cleanup("kept", true, super::TEMP_DROP_STATEMENTS),
			cleanup("unchecked", true, 0),
		];
		// The `REMOVE TABLE` of `kept` failed although the request as a whole returned results.
		let succeeded = [true, true, true, false, true];
		assert_eq!(super::temp_cleanup_outcomes(&cleanups, &succeeded), [true, true, false, true]);
		// A statement that returned no result did not succeed.
		assert_eq!(
			super::temp_cleanup_outcomes(&cleanups, &[true, true]),
			[true, false, false, true]
		);
		// A request that failed as a whole leaves every table that has statements.
		assert_eq!(super::temp_cleanup_outcomes(&cleanups, &[]), [false, false, false, true]);
	}

	/// The readers of control statements, given the text of `sql` as the MySQL and GQL dialects
	/// strip its comments.
	fn transaction_control(sql: &str) -> Option<TxnOp> {
		super::transaction_op(&super::strip_sql_comments(sql))
	}

	fn parse_set(sql: &str) -> Option<SetStatement> {
		super::set_statement(&super::strip_sql_comments(sql))
	}

	fn parse_show(sql: &str) -> Option<String> {
		super::show_param(&super::strip_sql_comments(sql))
	}

	fn rewrite(query: &str) -> String {
		rewrite_positional_params(query).0
	}

	#[test]
	fn control_readers_do_not_slice_inside_a_multi_byte_character() {
		assert_eq!(
			super::set_constraints_statement("SET CONSTRAINTS publicé DEFERRED"),
			Some((Some(vec!["publicé".to_owned()]), true))
		);
		assert_eq!(
			super::set_constraints_statement("SET CONSTRAINTS public.c1 IMMEDIATE"),
			Some((Some(vec!["c1".to_owned()]), false))
		);
		// The keyword is not there: the word is the name of a parameter.
		for sql in ["SET LOCALé = 1", "SET SESSIOé = 1", "SET TIME ZONé = 'UTC'"] {
			assert!(parse_set(sql).is_none_or(|set| !set.is_local), "{sql}");
		}
		assert_eq!(super::strip_prefix_case("abcé", "abcd"), None);
		assert_eq!(super::strip_prefix_case("ABCé", "abc"), Some("é"));
		assert_eq!(super::strip_prefix_case("ab", "abc"), None);
	}

	#[test]
	fn recognises_transaction_control() {
		assert_eq!(
			transaction_control("BEGIN"),
			Some(TxnOp::Begin {
				read_only: false,
				isolation: None,
				deferrable: None,
			})
		);
		assert_eq!(
			transaction_control("begin;"),
			Some(TxnOp::Begin {
				read_only: false,
				isolation: None,
				deferrable: None,
			})
		);
		assert_eq!(
			transaction_control("START TRANSACTION"),
			Some(TxnOp::Begin {
				read_only: false,
				isolation: None,
				deferrable: None,
			})
		);
		assert_eq!(transaction_control("COMMIT"), Some(TxnOp::Commit));
		assert_eq!(transaction_control("End Transaction ;"), Some(TxnOp::Commit));
		assert_eq!(transaction_control("ROLLBACK"), Some(TxnOp::Rollback));
		assert_eq!(transaction_control("ABORT"), Some(TxnOp::Rollback));
		assert_eq!(transaction_control("SAVEPOINT sp1"), Some(TxnOp::Savepoint("sp1".to_string())));
		assert_eq!(
			transaction_control("savepoint \"sp1\";"),
			Some(TxnOp::Savepoint("sp1".to_string()))
		);
		assert_eq!(
			transaction_control("RELEASE SAVEPOINT sp1"),
			Some(TxnOp::ReleaseSavepoint("sp1".to_string()))
		);
		assert_eq!(
			transaction_control("RELEASE sp1;"),
			Some(TxnOp::ReleaseSavepoint("sp1".to_string()))
		);
		assert_eq!(
			transaction_control("ROLLBACK TO SAVEPOINT sp1"),
			Some(TxnOp::RollbackSavepoint("sp1".to_string()))
		);
		assert_eq!(
			transaction_control("ROLLBACK WORK TO sp1;"),
			Some(TxnOp::RollbackSavepoint("sp1".to_string()))
		);
		// An unquoted name folds to lower case; a quoted one is exact.
		assert_eq!(transaction_control("SAVEPOINT Sp1"), Some(TxnOp::Savepoint("sp1".to_string())));
		assert_eq!(
			transaction_control("RELEASE \"Sp1\""),
			Some(TxnOp::ReleaseSavepoint("Sp1".to_string()))
		);
		assert_eq!(
			transaction_control("ROLLBACK TO \"a\"\"b\""),
			Some(TxnOp::RollbackSavepoint("a\"b".to_string()))
		);
		assert_eq!(transaction_control("SAVEPOINT \""), None);
		// A quoted name is one word, whatever it holds.
		assert_eq!(
			transaction_control("SAVEPOINT \"before import\""),
			Some(TxnOp::Savepoint("before import".to_string()))
		);
		assert_eq!(
			transaction_control("ROLLBACK TO SAVEPOINT \"before  import\";"),
			Some(TxnOp::RollbackSavepoint("before  import".to_string()))
		);
		assert_eq!(
			transaction_control("RELEASE \"a; b\""),
			Some(TxnOp::ReleaseSavepoint("a; b".to_string()))
		);
		assert_eq!(transaction_control("SAVEPOINT \"open"), None);
		assert_eq!(transaction_control("SAVEPOINT a; SELECT 1"), None);
		// A multi-statement script is not intercepted.
		assert_eq!(transaction_control("BEGIN; RETURN 1; COMMIT"), None);
		assert_eq!(transaction_control("RETURN 1"), None);
	}

	#[test]
	fn an_isolation_setting_names_a_level_the_connection_can_give() {
		for (value, expected) in [
			("serializable", RequestedIsolation::Serializable),
			("'SERIALIZABLE'", RequestedIsolation::Serializable),
			("repeatable read", RequestedIsolation::RepeatableRead),
			("\"Repeatable   Read\"", RequestedIsolation::RepeatableRead),
			("read committed", RequestedIsolation::ReadCommitted),
			("'READ   COMMITTED'", RequestedIsolation::ReadCommitted),
			("read uncommitted", RequestedIsolation::ReadUncommitted),
			("'READ   UNCOMMITTED'", RequestedIsolation::ReadUncommitted),
			("default", RequestedIsolation::RepeatableRead),
		] {
			assert_eq!(isolation_setting(value).ok(), Some(expected), "{value}");
		}
		for value in ["snapshot", "", "chaos"] {
			assert!(isolation_setting(value).is_err(), "{value}");
		}
	}

	#[test]
	fn recognises_transaction_preambles() {
		// Comment stripping still allows clean transaction control.
		assert_eq!(
			transaction_control("BEGIN /* jdbc */"),
			Some(TxnOp::Begin {
				read_only: false,
				isolation: None,
				deferrable: None,
			})
		);
		assert_eq!(transaction_control("COMMIT -- done"), Some(TxnOp::Commit));
		// Modifiers like isolation levels, read only, chain are recognised.
		assert_eq!(
			transaction_control("BEGIN ISOLATION LEVEL SERIALIZABLE"),
			Some(TxnOp::Begin {
				read_only: false,
				isolation: Some(RequestedIsolation::Serializable),
				deferrable: None,
			})
		);
		assert_eq!(
			transaction_control("START TRANSACTION READ WRITE"),
			Some(TxnOp::Begin {
				read_only: false,
				isolation: None,
				deferrable: None,
			})
		);
		assert_eq!(
			transaction_control("BEGIN READ ONLY"),
			Some(TxnOp::Begin {
				read_only: true,
				isolation: None,
				deferrable: None,
			})
		);
		for (sql, read_only, isolation, deferrable) in [
			(
				"BEGIN ISOLATION LEVEL REPEATABLE READ",
				false,
				Some(RequestedIsolation::RepeatableRead),
				None,
			),
			(
				"BEGIN ISOLATION LEVEL READ COMMITTED",
				false,
				Some(RequestedIsolation::ReadCommitted),
				None,
			),
			(
				"BEGIN ISOLATION LEVEL READ UNCOMMITTED READ ONLY",
				true,
				Some(RequestedIsolation::ReadUncommitted),
				None,
			),
			(
				"START TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE",
				true,
				Some(RequestedIsolation::Serializable),
				Some(true),
			),
			("BEGIN NOT DEFERRABLE", false, None, Some(false)),
			(
				"BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
				true,
				Some(RequestedIsolation::RepeatableRead),
				None,
			),
			(
				"BEGIN ISOLATION LEVEL SERIALIZABLE,READ ONLY , DEFERRABLE",
				true,
				Some(RequestedIsolation::Serializable),
				Some(true),
			),
			// PostgreSQL accepts `DEFERRABLE` whatever the other modes are.
			("BEGIN DEFERRABLE", false, None, Some(true)),
			("START TRANSACTION DEFERRABLE", false, None, Some(true)),
			(
				"BEGIN ISOLATION LEVEL SERIALIZABLE DEFERRABLE",
				false,
				Some(RequestedIsolation::Serializable),
				Some(true),
			),
			(
				"BEGIN ISOLATION LEVEL REPEATABLE READ DEFERRABLE",
				false,
				Some(RequestedIsolation::RepeatableRead),
				Some(true),
			),
			("BEGIN READ WRITE, DEFERRABLE", false, None, Some(true)),
		] {
			assert_eq!(
				transaction_control(sql),
				Some(TxnOp::Begin {
					read_only,
					isolation,
					deferrable
				}),
				"{sql}"
			);
		}
		// Malformed or unknown modes are not intercepted, so the dialect parser
		// reports them rather than the connection ignoring them.
		for sql in [
			"BEGIN ISOLATION LEVEL SNAPSHOT",
			"BEGIN NOT",
			"BEGIN ISOLATION LEVEL",
			"BEGIN ISOLATION LEVEL REPEATABLE",
			"BEGIN READ",
		] {
			assert_eq!(transaction_control(sql), None, "{sql}");
		}
		assert_eq!(transaction_control("ROLLBACK AND NO CHAIN"), Some(TxnOp::Rollback));
		// `START` without `TRANSACTION` is not a transaction statement.
		assert_eq!(transaction_control("START"), None);
		// A real query that merely begins with a keyword-like token is not one.
		assert_eq!(transaction_control("BEGIN something weird"), None);
		// `COMMIT; SELECT 1` is multi-statement — not intercepted here.
		assert_eq!(transaction_control("COMMIT; SELECT 1"), None);
	}

	#[test]
	fn set_transaction_names_the_modes_it_changes() {
		let set = |read_only, isolation, deferrable| {
			Some(TxnOp::SetTransaction {
				read_only,
				isolation,
				deferrable,
			})
		};
		assert_eq!(
			transaction_control("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
			set(None, Some(RequestedIsolation::Serializable), None)
		);
		assert_eq!(
			transaction_control("set transaction isolation level repeatable read;"),
			set(None, Some(RequestedIsolation::RepeatableRead), None)
		);
		assert_eq!(
			transaction_control("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"),
			set(Some(true), Some(RequestedIsolation::RepeatableRead), None)
		);
		assert_eq!(
			transaction_control(
				"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE"
			),
			set(Some(true), Some(RequestedIsolation::Serializable), Some(true))
		);
		assert_eq!(transaction_control("SET TRANSACTION READ WRITE"), set(Some(false), None, None));
		assert_eq!(transaction_control("SET TRANSACTION READ ONLY"), set(Some(true), None, None));
		assert_eq!(
			transaction_control("SET TRANSACTION NOT DEFERRABLE"),
			set(None, None, Some(false))
		);
		// `DEFERRABLE` stands alone: PostgreSQL does not look at the other modes of the
		// transaction to accept it.
		assert_eq!(transaction_control("SET TRANSACTION DEFERRABLE"), set(None, None, Some(true)));
		assert_eq!(
			transaction_control("SET TRANSACTION READ WRITE, DEFERRABLE"),
			set(Some(false), None, Some(true))
		);
		assert_eq!(
			transaction_control("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ DEFERRABLE"),
			set(None, Some(RequestedIsolation::RepeatableRead), Some(true))
		);
		assert_eq!(
			transaction_control("SET TRANSACTION READ ONLY, NOT DEFERRABLE"),
			set(Some(true), None, Some(false))
		);
		assert_eq!(
			transaction_control("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"),
			set(None, Some(RequestedIsolation::ReadCommitted), None)
		);
		assert_eq!(
			transaction_control("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"),
			set(None, Some(RequestedIsolation::ReadUncommitted), None)
		);
		// An unsupported mode or malformed list of modes is not intercepted: `SET` reports it.
		for sql in [
			"SET TRANSACTION ISOLATION LEVEL BOGUS",
			"SET TRANSACTION NOT",
			"SET TRANSACTION SNAPSHOT '00000003-0000001B-1'",
			"SET TRANSACTION",
			"SET TRANSACTION TRANSACTION READ ONLY",
			"SET transaction_isolation = 'serializable'",
			"SET TRANSACTION READ ONLY; SELECT 1",
		] {
			assert_eq!(transaction_control(sql), None, "{sql}");
		}
	}

	#[test]
	fn test_split_statements() {
		assert_eq!(split_statements("SELECT 1;"), vec!["SELECT 1"]);
		assert_eq!(
			split_statements("SET client_encoding = 'UTF8'; SELECT 1;"),
			vec!["SET client_encoding = 'UTF8'", "SELECT 1"]
		);
		assert_eq!(
			split_statements("SELECT 'hello;world'; SELECT $$semi;colon$$;"),
			vec!["SELECT 'hello;world'", "SELECT $$semi;colon$$"]
		);
		assert_eq!(
			split_statements("BEGIN; INSERT INTO t VALUES (1); COMMIT;"),
			vec!["BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"]
		);
		assert!(split_statements("; ; ; ").is_empty());
	}

	/// A block comment that is never closed hides the rest of the text, however it ends, and the
	/// scan stops at the end of the text.
	#[test]
	fn an_unterminated_block_comment_ends_the_scan_at_the_end_of_the_text() {
		for sql in
			["/*", "/* x", "/* x *", "SELECT 1 /* x *", "SELECT 1 /* x * ; y", "SELECT 1 /*/"]
		{
			assert_eq!(split_first_statement(sql), (sql, ""), "{sql}");
			assert_eq!(split_statements(sql), vec![sql], "{sql}");
		}
		assert_eq!(split_first_statement("SELECT 1 /* x */; y"), ("SELECT 1 /* x */", " y"));
	}

	#[test]
	fn row_wire_limit() {
		// Ordinary rows are within the limit.
		assert!(row_within_wire_limit(&[Some(vec![1, 2, 3]), None]));
		// Overflow boundary is checked from lengths alone (no huge allocation):
		// a single ~2.1 GiB cell, or several cells summing past i32::MAX.
		assert!(wire_row_fits(std::iter::once(i32::MAX as usize - 16)));
		assert!(!wire_row_fits(std::iter::once(i32::MAX as usize)));
		assert!(!wire_row_fits(std::iter::repeat_n(1_000_000_000, 3)));
	}

	#[test]
	fn parses_set_statements() {
		let set = parse_set("SET dialect = 'gql'").unwrap();
		assert_eq!(set.name, "dialect");
		assert_eq!(set.value, "'gql'");
		assert!(!set.is_local);
		let set = parse_set("SET extra_float_digits TO 3").unwrap();
		assert_eq!(set.name, "extra_float_digits");
		assert_eq!(set.value, "3");
		assert!(!set.is_local);
		// SET TIME ZONE models the timezone GUC.
		let set = parse_set("SET TIME ZONE 'UTC'").unwrap();
		assert_eq!(set.name, "timezone");
		assert_eq!(set.value, "'UTC'");
		assert!(!set.is_local);
		let set = parse_set("SET LOCAL timezone = 'Asia/Tokyo'").unwrap();
		assert_eq!(set.name, "timezone");
		assert_eq!(set.value, "'Asia/Tokyo'");
		// SET ROLE models the role GUC (P-02).
		let set = parse_set("SET ROLE admin").unwrap();
		assert_eq!(set.name, "role");
		assert_eq!(set.value, "admin");
		// Unmodelled SET syntax parses with an empty name (rejected by handle_set).
		let set = parse_set("SET TRANSACTION SNAPSHOT '00000003-0000001B-1'").unwrap();
		assert_eq!(set.name, "");
		assert_eq!(set.value, "TRANSACTION SNAPSHOT '00000003-0000001B-1'");
		// Multi-statement SET is not a standalone SET statement.
		assert!(parse_set("SET a = 1; SELECT 1").is_none());
		// Not a SET statement.
		assert!(parse_set("SELECT 1").is_none());
	}

	#[test]
	fn parses_dialects() {
		assert_eq!(parse_dialect("gql"), Some(Dialect::Gql));
		assert_eq!(parse_dialect("'GQL'"), Some(Dialect::Gql));
		assert_eq!(parse_dialect("surrealql"), Some(Dialect::SurrealQl));
		assert_eq!(parse_dialect("postgres"), Some(Dialect::PgSql));
		assert_eq!(parse_dialect("pgsql"), Some(Dialect::PgSql));
		assert_eq!(parse_dialect("mysql"), Some(Dialect::MySql));
		assert_eq!(parse_dialect("nope"), None);
	}

	#[test]
	fn dialect_names_round_trip() {
		// The name a refusal reports must be one a client can actually select,
		// so it names the setting to change.
		for dialect in [Dialect::SurrealQl, Dialect::Gql, Dialect::PgSql, Dialect::MySql] {
			assert_eq!(parse_dialect(dialect_name(dialect)), Some(dialect));
		}
	}

	#[test]
	fn parses_dialect_from_options() {
		assert_eq!(dialect_from_options("-c dialect=gql"), Some(Dialect::Gql));
		assert_eq!(dialect_from_options("-cdialect=gql"), Some(Dialect::Gql));
		assert_eq!(dialect_from_options("dialect=surrealql"), Some(Dialect::SurrealQl));
		assert_eq!(dialect_from_options("-c statement_timeout=5000"), None);
	}

	#[test]
	fn rewrites_positional_params() {
		assert_eq!(rewrite("RETURN $1 + $2"), "RETURN $_1 + $_2");
		assert_eq!(rewrite("SELECT * FROM t WHERE id = $10"), "SELECT * FROM t WHERE id = $_10");
	}

	#[test]
	fn reports_highest_positional_index() {
		assert_eq!(rewrite_positional_params("RETURN $1 + $3").1, 3);
		assert_eq!(rewrite_positional_params("RETURN 'no $9 here'").1, 0);
		assert_eq!(rewrite_positional_params("RETURN $name").1, 0);
	}

	#[test]
	fn leaves_named_params_untouched() {
		assert_eq!(rewrite("RETURN $name"), "RETURN $name");
		assert_eq!(rewrite("RETURN $_1"), "RETURN $_1");
	}

	#[test]
	fn does_not_rewrite_inside_strings() {
		assert_eq!(rewrite("RETURN 'price $1'"), "RETURN 'price $1'");
		assert_eq!(rewrite(r#"RETURN "cost $2""#), r#"RETURN "cost $2""#);
		// An escaped quote does not end the string early.
		assert_eq!(rewrite(r#"RETURN 'a\'b $1' + $2"#), r#"RETURN 'a\'b $1' + $_2"#);
	}

	#[test]
	fn does_not_rewrite_inside_angle_identifiers() {
		// `⟨…⟩` delimits a SurrealQL identifier/record-id; a `$1` inside it is
		// literal text and must not be rewritten.
		assert_eq!(
			rewrite("SELECT * FROM ⟨tbl$1⟩ WHERE x = $2"),
			"SELECT * FROM ⟨tbl$1⟩ WHERE x = $_2"
		);
		// A parameter with a delimited name (`$⟨name⟩`) is already valid and is
		// left untouched.
		assert_eq!(rewrite("RETURN $⟨name⟩"), "RETURN $⟨name⟩");
	}

	#[test]
	fn does_not_rewrite_inside_comments() {
		assert_eq!(rewrite("RETURN 1 -- $1\n+ $2"), "RETURN 1 -- $1\n+ $_2");
		assert_eq!(rewrite("RETURN /* $1 */ $2"), "RETURN /* $1 */ $_2");
	}

	#[test]
	fn database_param_parsing() {
		let s = |v: &str| Some(v.to_string());
		assert_eq!(parse_database_param("root", None, None).unwrap(), (None, None));
		assert_eq!(parse_database_param("root", Some("root"), None).unwrap(), (None, None));
		assert_eq!(parse_database_param("root", Some(""), None).unwrap(), (None, None));
		assert_eq!(parse_database_param("root", Some("ns"), None).unwrap(), (s("ns"), None));
		assert_eq!(parse_database_param("root", Some("ns/"), None).unwrap(), (s("ns"), None));
		assert_eq!(parse_database_param("root", Some("ns/db"), None).unwrap(), (s("ns"), s("db")));
		assert_eq!(
			parse_database_param("root", Some("ns%2Fdb"), None).unwrap(),
			(s("ns"), s("db"))
		);
		assert_eq!(
			parse_database_param("root", Some("ns%2fdb"), None).unwrap(),
			(s("ns"), s("db"))
		);
		assert_eq!(
			parse_database_param("root", Some("my%20ns%2Fmy%20db"), None).unwrap(),
			(s("my ns"), s("my db"))
		);
		assert_eq!(
			parse_database_param("root", Some("100%ZZ"), None).unwrap(),
			(s("100%ZZ"), None)
		);
		assert!(parse_database_param("root", Some("other%2Fdb"), Some("orm")).is_err());
		assert_eq!(parse_database_param("root", Some("/db"), None).unwrap(), (None, s("db")));
		assert_eq!(
			parse_database_param("root", Some("root/db"), None).unwrap(),
			(s("root"), s("db"))
		);
		// `options=-c namespace=<ns>` names the namespace, and `database` is the database alone.
		let ns = Some("orm");
		assert_eq!(
			parse_database_param("root", Some("prisma"), ns).unwrap(),
			(s("orm"), s("prisma"))
		);
		assert_eq!(parse_database_param("root", None, ns).unwrap(), (s("orm"), None));
		assert_eq!(parse_database_param("root", Some("root"), ns).unwrap(), (s("orm"), None));
		assert_eq!(parse_database_param("root", Some(""), ns).unwrap(), (s("orm"), None));
		assert_eq!(parse_database_param("root", Some("db"), Some("")).unwrap(), (s("db"), None));
		assert!(parse_database_param("root", Some("other/db"), ns).is_err());
	}

	#[test]
	fn reads_settings_from_options() {
		assert_eq!(option_setting("-c namespace=orm -c dialect=pgsql", "namespace"), Some("orm"));
		assert_eq!(option_setting("-cnamespace=orm", "namespace"), Some("orm"));
		assert_eq!(option_setting("dialect=pgsql namespace=orm", "namespace"), Some("orm"));
		assert_eq!(option_setting("-c dialect=pgsql", "namespace"), None);
		assert_eq!(option_setting("-c namespaces=orm", "namespace"), None);
	}

	#[test]
	fn subject_names_record_matches_whole_identities_only() {
		let malice = Value::RecordId(RecordId::new("user", "malice"));
		for claimed in ["user:malice", "malice"] {
			assert!(subject_names_record(&malice, claimed), "{claimed}");
		}
		for claimed in [
			"alice",
			"user:alice",
			"ser:malice",
			"post:malice",
			"user:malice garbage",
			"user:malice:x",
			"user:malice;x",
			"user:malice/*x*/",
			" malice",
			"MALICE",
			"",
		] {
			assert!(!subject_names_record(&malice, claimed), "{claimed:?}");
		}

		let eleven = Value::RecordId(RecordId::new("user", RecordIdKey::Number(11)));
		for claimed in ["user:11", "11"] {
			assert!(subject_names_record(&eleven, claimed), "{claimed}");
		}
		for claimed in ["1", "user:1", "111", "user:11 "] {
			assert!(!subject_names_record(&eleven, claimed), "{claimed:?}");
		}

		// Only a record id has a key to name.
		assert!(!subject_names_record(&Value::String("alice".into()), "alice"));
	}

	#[test]
	fn pg_ident_quotes_names_that_are_not_plain() {
		assert_eq!(pg_ident("users"), "users");
		assert_eq!(pg_ident("a b"), "\"a b\"");
		assert_eq!(pg_ident("a\"b"), "\"a\"\"b\"");
		assert_eq!(pg_ident("x; DROP TABLE y"), "\"x; DROP TABLE y\"");
		assert_eq!(pg_ident("*"), "\"*\"");
	}

	#[test]
	fn pg_string_literal_doubles_embedded_quotes() {
		assert_eq!(pg_string_literal("o'brien"), "'o''brien'");
		assert_eq!(pg_string_literal("x' OR 'a'='a"), "'x'' OR ''a''=''a'");
		assert_eq!(pg_string_literal("a\\b"), "'a\\b'");
	}

	#[test]
	fn copy_column_lookup_query_keeps_the_table_name_inside_its_literal() {
		assert_eq!(
			copy_column_lookup_query("people"),
			"SELECT column_name FROM information_schema.columns WHERE table_name = 'people' ORDER BY ordinal_position;"
		);
		assert_eq!(
			copy_column_lookup_query("x' OR 'a'='a"),
			"SELECT column_name FROM information_schema.columns WHERE table_name = 'x'' OR ''a''=''a' ORDER BY ordinal_position;"
		);
	}

	#[test]
	fn surql_object_key_quotes_names_that_are_not_plain() {
		assert_eq!(surql_object_key("col_1"), "col_1");
		assert_eq!(surql_object_key("_x"), "_x");
		assert_eq!(surql_object_key("a b"), "\"a b\"");
		assert_eq!(surql_object_key("1abc"), "\"1abc\"");
		assert_eq!(surql_object_key(""), "\"\"");
		assert_eq!(surql_object_key("a\"b\\c"), "\"a\\\"b\\\\c\"");
		assert_eq!(surql_object_key("x: 1}]; DELETE v; {y"), "\"x: 1}]; DELETE v; {y\"");
	}

	#[test]
	fn show_transaction_isolation_level_asks_for_the_transaction_isolation_setting() {
		for sql in [
			"SHOW TRANSACTION ISOLATION LEVEL",
			"show transaction isolation level;",
			"SHOW  Transaction\tIsolation Level",
		] {
			assert_eq!(parse_show(sql).as_deref(), Some("transaction_isolation"), "{sql}");
		}
		// Anything else that starts with the word names the setting it spells.
		for sql in ["SHOW TRANSACTION", "SHOW TRANSACTION READ ONLY", "SHOW TRANSACTION ISOLATION"]
		{
			assert_eq!(parse_show(sql).as_deref(), Some("TRANSACTION"), "{sql}");
		}
		assert_eq!(
			parse_show("SHOW transaction_isolation").as_deref(),
			Some("transaction_isolation")
		);
	}

	#[test]
	fn viewer_system_principals_cannot_set_jwt_claims_or_elevate_role() {
		let principals = [
			Auth::for_root(Role::Viewer),
			Auth::for_ns(Role::Viewer, "test"),
			Auth::for_db(Role::Viewer, "test", "test"),
			Auth::new(Actor::new("roleless_root".into(), vec![], Level::Root)),
		];
		let claim_attempts = [
			("request.jwt.claims", r#"{"sub": "user:alice", "role": "admin"}"#),
			("request.jwt.claims", r#"{"sub": "user:alice"}"#),
			("request.jwt.claims", r#"{"id": "user:alice"}"#),
			("request.jwt.claims", r#"{"role": "anon"}"#),
			("request.jwt.claims", r#"{"tenant": "acme"}"#),
			("request.jwt.claims", r#"{}"#),
			("REQUEST.JWT.CLAIMS", r#"{"sub": "user:alice"}"#),
			("request.jwt.claim.sub", "user:alice"),
			("request.jwt.claim.id", "user:alice"),
			("request.jwt.claim.role", "admin"),
			("request.jwt.claim.role", "anon"),
			("request.jwt.claim.tenant", "acme"),
			("Request.JWT.Claim.Sub", "alice"),
		];

		for auth in principals {
			let mut base = Session::default().with_ns("test").with_db("test");
			base.au = Arc::new(auth);

			for (is_local, in_txn) in [(false, false), (true, true), (true, false)] {
				for (name, val) in claim_attempts {
					let mut session = base.clone();
					let mut gucs = GucStore::new();
					let mut local_override = false;
					let err = apply_claims_setting_to_session(
						&mut session,
						Some(&base),
						&mut gucs,
						&mut local_override,
						in_txn,
						name,
						val,
						is_local,
					)
					.expect_err("viewer must be denied setting JWT claims");
					assert_eq!(err.code, "42501", "{name}={val}");
					assert_eq!(session.au, base.au);
					assert!(session.rd.is_none());
					assert!(session.tk.is_none());
					assert!(!local_override);
				}

				for escalated_role in ["editor", "owner"] {
					let mut session = base.clone();
					let mut gucs = GucStore::new();
					let mut local_override = false;
					let err = apply_role_setting_to_session(
						&mut session,
						Some(&base),
						&mut gucs,
						&mut local_override,
						in_txn,
						escalated_role,
						is_local,
					)
					.expect_err("viewer must be denied escalating role");
					assert_eq!(err.code, "42501", "role={escalated_role}");
					assert_eq!(session.au, base.au);
					assert!(session.rd.is_none());
					assert!(session.tk.is_none());
					assert!(!local_override);
				}
			}
		}
	}

	#[test]
	fn editor_and_owner_system_principals_mint_claims_unless_narrowed_to_viewer() {
		let principals = [
			Auth::for_root(Role::Editor),
			Auth::for_root(Role::Owner),
			Auth::for_ns(Role::Editor, "test"),
			Auth::for_ns(Role::Owner, "test"),
			Auth::for_db(Role::Editor, "test", "test"),
			Auth::for_db(Role::Owner, "test", "test"),
		];

		for auth in principals {
			let mut base = Session::default().with_ns("test").with_db("test");
			base.au = Arc::new(auth);

			let mut session = base.clone();
			let mut gucs = GucStore::new();
			gucs.begin_transaction();
			let mut local_override = false;

			apply_claims_setting_to_session(
				&mut session,
				Some(&base),
				&mut gucs,
				&mut local_override,
				true,
				"request.jwt.claims",
				r#"{"sub": "user:alice", "role": "authenticated"}"#,
				true,
			)
			.expect("editor/owner should mint record identity");
			assert!(local_override);
			assert_eq!(session.rd, Some(Value::RecordId(RecordId::new("user", "alice"))));
			assert!(
				matches!(session.au.level(), Level::Record(ns, db, _) if ns == "test" && db == "test")
			);
			assert!(session.tk.is_some());

			// Follow-up claim setting while active auth is the minted Level::Record still works.
			apply_claims_setting_to_session(
				&mut session,
				Some(&base),
				&mut gucs,
				&mut local_override,
				true,
				"request.jwt.claim.tenant",
				"acme",
				true,
			)
			.expect("editor/owner follow-up claim should succeed");

			// Narrowing active role to `viewer` clears minted record/token and blocks further
			// claims.
			apply_role_setting_to_session(
				&mut session,
				Some(&base),
				&mut gucs,
				&mut local_override,
				true,
				"viewer",
				true,
			)
			.expect("editor/owner can narrow active role to viewer");
			assert!(session.rd.is_none());
			assert!(session.tk.is_none());
			assert!(session.au.has_viewer_role() && !session.au.has_editor_role());
			assert_eq!(session.au.level(), base.au.level());

			for (name, val) in [
				("request.jwt.claims", r#"{"sub": "user:alice"}"#),
				("request.jwt.claim.sub", "user:alice"),
				("request.jwt.claim.tenant", "acme"),
			] {
				let err = apply_claims_setting_to_session(
					&mut session,
					Some(&base),
					&mut gucs,
					&mut local_override,
					true,
					name,
					val,
					true,
				)
				.expect_err("narrowed viewer role must not mint claims");
				assert_eq!(err.code, "42501", "{name}={val}");
				assert!(session.rd.is_none());
				assert!(session.tk.is_none());
				assert!(!session.au.has_editor_role());
			}
		}

		// Namespace/Database Editor cannot mint a record identity outside its authorized scope.
		let mut ns_base = Session::default().with_ns("other_ns").with_db("test");
		ns_base.au = Arc::new(Auth::for_ns(Role::Editor, "test"));
		let mut ns_sess = ns_base.clone();
		let mut gucs = GucStore::new();
		let mut local_override = false;
		let err = apply_claims_setting_to_session(
			&mut ns_sess,
			Some(&ns_base),
			&mut gucs,
			&mut local_override,
			false,
			"request.jwt.claim.sub",
			"user:alice",
			false,
		)
		.expect_err("cross-namespace minting must fail");
		assert_eq!(err.code, "42501");
		assert!(ns_sess.rd.is_none());

		let mut db_base = Session::default().with_ns("test").with_db("other_db");
		db_base.au = Arc::new(Auth::for_db(Role::Editor, "test", "test"));
		let mut db_sess = db_base.clone();
		let err = apply_claims_setting_to_session(
			&mut db_sess,
			Some(&db_base),
			&mut gucs,
			&mut local_override,
			false,
			"request.jwt.claim.sub",
			"user:alice",
			false,
		)
		.expect_err("cross-database minting must fail");
		assert_eq!(err.code, "42501");
		assert!(db_sess.rd.is_none());
	}
}
