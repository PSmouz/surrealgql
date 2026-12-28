//! MySQL client connection handler.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use anyhow::Result;
use common::time::timeout;
use surrealdb_core::ctx::CancelHandle;
use surrealdb_core::dbs::{Session, TempTableEntry};
use surrealdb_core::iam::verify::basic;
use surrealdb_core::kvs::{Datastore, Dialect, QueryRequest, QuerySource};
use surrealdb_core::mysql::cross_db::is_cross_db_statement;
use surrealdb_core::mysql::temp_tables::rewrite_mysql_select_for_describe;
use surrealdb_core::mysql::{FOREIGN_KEY_CHECKS_VAR, other_database_of};
use surrealdb_datastore::Transaction;
use surrealdb_datastore::close::AfterCommitWaits;
use surrealdb_kvs::{Isolation, TransactionType};
use surrealdb_mysql::ast::stmt::{
	AlterTableAction, SelectStmt, Statement as MyStatement, TableRef, VariableTarget,
};
use surrealdb_mysql::lexer::keyword::Keyword;
use surrealdb_mysql::system_vars::{SystemVariableError, mysql_integer_variable_range};
use surrealdb_mysql::{ParserSettings, SqlMode};
use surrealdb_rpc::capabilities::RouteTarget;
use surrealdb_sqlplan::binder::mysql::bind_select;
use surrealdb_sqlplan::catalog::MemoryCatalog;
use surrealdb_sqlplan::catalog::metadata::is_temp_backing_table;
use surrealdb_sqlplan::dialect::DialectPolicy;
use surrealdb_sqlplan::lower::ddl::mysql_view_and_index_table_names;
use surrealdb_sqlplan::observability::global_metrics;
use surrealdb_sqlplan::{BinderCatalog, SqlDialect, session_vars};
use tokio::io::{ReadHalf, WriteHalf, split};
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::either::Either;
use tokio_util::sync::CancellationToken;

use crate::auth::*;
use crate::codec::*;
use crate::constants::*;
use crate::load_data::{self, LoadDataMode, LoadDataSpec};
use crate::locks::{NamedLockCall, NamedLockOp, NamedLockSession, NamedLocks};
use crate::msg::*;
use crate::sql_text::{expand_executable_comments, first_word, statement_head, statement_words};
use crate::tls::{TlsAcceptor, TlsStream};
use crate::typing::*;
use crate::uservars::{UserState, UserValue, bind_placeholders};
use crate::{
	AuthRequest, Authenticator, BoxedIo, KillOutcome, LOG, ProcessOwner, ProcessRegistry, Start,
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
static NEXT_CONN_ID: AtomicU32 = AtomicU32::new(1);

pub(crate) type MyStream = Either<BoxedIo, TlsStream<BoxedIo>>;

/// State of a prepared statement on this connection.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
	pub id: u32,
	pub query: String,
	pub param_count: u16,
	pub param_types: Vec<(u8, u8)>,
	pub column_defs: Vec<ColumnDefinition41>,
	pub long_data: HashMap<u16, Vec<u8>>,
	/// Set when `COM_STMT_SEND_LONG_DATA` overran [`MAX_LONG_DATA_BYTES`]: the statement's long
	/// data is dropped and its next `COM_STMT_EXECUTE` fails, until `COM_STMT_RESET` clears it.
	long_data_overflow: bool,
	/// Parsed MySQL AST paired with the session `sql_mode` string it was parsed under.
	parsed: Option<(String, Arc<[MyStatement]>)>,
	/// Encoded binary rows buffered for an open `CURSOR_TYPE_READ_ONLY` cursor (`COM_STMT_FETCH`).
	cursor: Option<CursorRows>,
}

/// The statements of one backing table's cleanup in [`Connection::drop_all_temp_tables`].
const TEMP_DROP_STATEMENTS: usize = 2;

/// Upper memory bound on the `COM_STMT_SEND_LONG_DATA` bytes one connection holds, across every
/// parameter of every prepared statement. One parameter alone is bounded the same way, as MySQL
/// bounds it by `max_allowed_packet`.
const MAX_LONG_DATA_BYTES: usize = crate::codec::MAX_ALLOWED_PACKET;

/// Upper memory bound (64 MiB) on the rows the open cursors of one connection hold together.
const MAX_CURSOR_BYTES: usize = 64 * 1024 * 1024;

/// The encoded rows an open cursor has yet to send, and the memory they hold.
#[derive(Debug, Clone, Default)]
struct CursorRows {
	rows: VecDeque<Vec<u8>>,
	bytes: usize,
}

impl CursorRows {
	/// The memory one encoded row holds in a cursor.
	fn row_bytes(row: &[u8]) -> usize {
		row.len() + std::mem::size_of::<Vec<u8>>()
	}

	fn push(&mut self, row: Vec<u8>) {
		self.bytes += Self::row_bytes(&row);
		self.rows.push_back(row);
	}

	fn pop(&mut self) -> Option<Vec<u8>> {
		let row = self.rows.pop_front()?;
		self.bytes -= Self::row_bytes(&row);
		Some(row)
	}
}

pub struct Connection {
	reader: PacketReader<ReadHalf<MyStream>>,
	writer: PacketWriter<WriteHalf<MyStream>>,
	peer: SocketAddr,
	ds: Arc<Datastore>,
	_ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	/// Cancelled when another session issues `KILL <connection_id>` or `COM_PROCESS_KILL`.
	kill_conn: CancellationToken,
	/// Shared active-connection registry supporting `KILL [CONNECTION | QUERY]`.
	processes: Arc<ProcessRegistry>,
	session: Session,
	connection_id: u32,
	auth_salt: [u8; 20],
	client_capabilities: u32,
	current_ns: Option<String>,
	current_db: Option<String>,
	is_tls: bool,
	authenticator: Option<Arc<dyn Authenticator>>,
	username: String,
	dialect: Dialect,
	transaction: Option<Arc<Transaction>>,
	txn_after_commit: Option<AfterCommitWaits>,
	txn_read_only: bool,
	savepoints: Vec<String>,
	txn_temp_snapshot: Option<HashMap<String, TempTableEntry>>,
	/// The backing tables of temporary tables the connection no longer names, whose cleanup did
	/// not complete. Each reset and the connection's end run their cleanup again. They are kept
	/// out of the session's registry, so a session that follows a reset, including another user's
	/// after `COM_CHANGE_USER`, never reaches them.
	orphaned_temp_tables: Vec<String>,
	/// The isolation the connection's transactions are opened at, set by
	/// `SET SESSION TRANSACTION ISOLATION LEVEL`.
	session_isolation: Isolation,
	/// Label of `session_isolation` (e.g. `"REPEATABLE READ"`, `"READ COMMITTED"`).
	session_isolation_label: &'static str,
	/// The isolation of the next transaction alone, set by `SET TRANSACTION ISOLATION LEVEL`.
	next_isolation: Option<Isolation>,
	/// Label of `next_isolation`.
	next_isolation_label: Option<&'static str>,
	autocommit: bool,
	/// Active session `sql_mode`, threaded into both `mywire` and `core` MySQL parsing.
	sql_mode: SqlMode,
	/// Formatted string representation of `sql_mode`, mirrored to `@@sql_mode`.
	sql_mode_str: String,
	/// Last generated auto-increment ID on this connection (`LAST_INSERT_ID()`).
	last_insert_id: u64,
	/// Affected row count of the previous statement (`ROW_COUNT()`).
	last_row_count: i64,
	/// Row count of the previous `SELECT` (`FOUND_ROWS()`).
	last_found_rows: u64,
	/// Whether the statement being answered is followed by another of the same request, so that
	/// what it answers says more results follow.
	more_results: bool,
	_permit: Option<OwnedSemaphorePermit>,
	auth_cache: Arc<FastAuthCache>,
	prepared_statements: HashMap<u32, PreparedStatement>,
	next_statement_id: u32,
	user: UserState,
	named_locks: NamedLockSession,
}

/// Handle a single incoming MySQL client connection.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle(
	stream: BoxedIo,
	peer: SocketAddr,
	ds: Arc<Datastore>,
	ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	permit: Option<OwnedSemaphorePermit>,
	acceptor: Option<Arc<TlsAcceptor>>,
	auth_cache: Arc<FastAuthCache>,
	named_locks: Arc<NamedLocks>,
	processes: Arc<ProcessRegistry>,
	start: Start,
	authenticator: Option<Arc<dyn Authenticator>>,
) {
	// 1. Check capability: RouteTarget::MySql
	if !ds.allows_http_route(&RouteTarget::MySql) {
		let mut writer = PacketWriter::new(stream);
		let err = ErrPacket::general(
			1045,
			b"28000",
			"MySQL wire protocol connections are disabled by capability configuration",
		);
		let _ = writer.write_packet(2, &err.serialize()).await;
		return;
	}

	// 2. Check readiness
	if !ready.load(Ordering::SeqCst) {
		let mut writer = PacketWriter::new(stream);
		let err = ErrPacket::general(1045, b"08S01", "The database system is starting up");
		let _ = writer.write_packet(2, &err.serialize()).await;
		return;
	}

	// 3. Run handshake with timeout
	let conn_res = timeout(
		STARTUP_TIMEOUT,
		perform_handshake(
			stream,
			peer,
			ds,
			ready,
			shutdown.clone(),
			permit,
			acceptor,
			auth_cache,
			named_locks,
			Arc::clone(&processes),
			start,
			authenticator,
		),
	)
	.await;

	match conn_res {
		Ok(Ok(Some(mut conn))) => {
			let conn_id = conn.connection_id;
			if let Err(err) = conn.command_loop().await {
				debug!(target: LOG, "MySQL connection from {peer} ended with error: {err}");
			}
			conn.named_locks.release_all().await;
			if let Some(tx) = conn.transaction.take() {
				let _ = tx.cancel().await;
			}
			// The cancelled transaction gives back the backing tables it dropped.
			if let Some(snap) = conn.txn_temp_snapshot.take() {
				conn.session.temp_tables.restore(snap);
			}
			conn.drop_all_temp_tables().await;
			processes.unregister(conn_id);
		}
		Ok(Ok(None)) => {
			// Handshake ended cleanly (e.g. auth failed, error packet already sent)
		}
		Ok(Err(err)) => {
			debug!(target: LOG, "MySQL connection handshake from {peer} failed: {err}");
		}
		Err(_) => {
			debug!(target: LOG, "MySQL connection handshake from {peer} timed out");
		}
	}
}

fn clean_password(payload: &[u8]) -> String {
	let clean = if payload.ends_with(&[0]) {
		&payload[..payload.len() - 1]
	} else {
		payload
	};
	std::str::from_utf8(clean).unwrap_or("").to_string()
}

async fn verify_credentials(
	ds: &Datastore,
	authenticator: Option<&Arc<dyn Authenticator>>,
	session: &mut Session,
	username: &str,
	password: &str,
	ns_opt: Option<&str>,
	db_opt: Option<&str>,
) -> bool {
	if let Some(authenticator) = authenticator {
		let request = AuthRequest {
			user: username,
			password,
			namespace: ns_opt,
			database: db_opt,
		};
		return match authenticator.authenticate(session, request).await {
			Some(authenticated) => {
				*session = authenticated;
				true
			}
			None => false,
		};
	}
	if let (Some(ns), Some(db)) = (ns_opt, db_opt)
		&& basic(ds, session, username, password, Some(ns), Some(db)).await.is_ok()
	{
		return true;
	}
	basic(ds, session, username, password, None, None).await.is_ok()
}

/// Apply a matched [`CachedCredential`] to `session`, re-verifying against `ds` when a
/// plaintext password was cached so dropped users, changed passwords, and updated grants
/// take effect immediately without requiring an extra wire round-trip.
async fn verify_fast_auth_entry(
	ds: &Datastore,
	session: &mut Session,
	auth_cache: &FastAuthCache,
	cached: &CachedCredential,
	ns_opt: Option<&str>,
	db_opt: Option<&str>,
) -> bool {
	if let Some(ref password) = cached.password {
		if verify_credentials(ds, None, session, &cached.username, password, ns_opt, db_opt).await {
			auth_cache.insert(
				&cached.username,
				password,
				Some(Arc::clone(&session.au)),
				session.exp,
			);
			true
		} else {
			auth_cache.invalidate(&cached.username);
			false
		}
	} else if cached.session_exp.is_none_or(|exp| exp > crate::auth::unix_timestamp_secs()) {
		if let Some(ref au) = cached.session_auth {
			session.au = Arc::clone(au);
		}
		session.exp = cached.session_exp;
		true
	} else {
		auth_cache.invalidate(&cached.username);
		false
	}
}

#[allow(clippy::too_many_arguments)]
async fn perform_handshake(
	mut stream: BoxedIo,
	peer: SocketAddr,
	ds: Arc<Datastore>,
	ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	permit: Option<OwnedSemaphorePermit>,
	acceptor: Option<Arc<TlsAcceptor>>,
	auth_cache: Arc<FastAuthCache>,
	named_locks: Arc<NamedLocks>,
	processes: Arc<ProcessRegistry>,
	start: Start,
	authenticator: Option<Arc<dyn Authenticator>>,
) -> Result<Option<Connection>> {
	// A greeting sent elsewhere carries a nonce the server did not pick, so scramble-based
	// authentication against it would rest on a static salt: only an external authenticator, which
	// asks for the password in clear over TLS, may take such a connection.
	if matches!(start, Start::Greeted { .. } | Start::Secured { .. }) && authenticator.is_none() {
		anyhow::bail!(
			"a connection handed over after its greeting needs an external authenticator"
		);
	}
	let (connection_id, auth_salt) = match start {
		Start::Greet => (NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed), generate_auth_salt()),
		// The greeting was sent before the stream was handed over; the salt is not needed because a
		// connection with an authenticator only authenticates by full (cleartext, over TLS)
		// exchange.
		Start::Greeted {
			connection_id,
		}
		| Start::Secured {
			connection_id,
		} => (connection_id, crate::GREETING_NONCE),
	};

	let server_capabilities = if acceptor.is_some() {
		DEFAULT_SERVER_CAPABILITIES | CLIENT_SSL
	} else {
		DEFAULT_SERVER_CAPABILITIES
	};

	// 1. Send HandshakeV10 packet (seq 0)
	let handshake = HandshakeV10 {
		server_version: surrealdb_sqlplan::MYSQL_SERVER_VERSION.to_string(),
		connection_id,
		auth_plugin_data: auth_salt,
		capabilities: server_capabilities,
		character_set: CHARSET_UTF8MB4_GENERAL_CI as u8,
		status_flags: SERVER_STATUS_AUTOCOMMIT,
		auth_plugin_name: AUTH_PLUGIN_CACHING_SHA2_PASSWORD.to_string(),
	};

	if matches!(start, Start::Greet) {
		let mut writer = PacketWriter::new(&mut stream);
		writer.write_packet(0, &handshake.serialize()).await?;
	}

	// 2. Read first response packet (seq 1)
	let (first_seq, payload) = {
		let mut reader = PacketReader::new(&mut stream);
		reader.read_handshake_packet().await?
	};

	// 3. Negotiate TLS upgrade if SSL requested
	let (mut reader, mut writer, hs_payload, hs_seq, is_tls) =
		if !matches!(start, Start::Secured { .. }) && SslRequest::is_ssl_request(&payload) {
			let Some(acceptor) = acceptor.as_ref() else {
				let mut writer = PacketWriter::new(stream);
				let err = ErrPacket::general(
					1045,
					b"28000",
					"SSL/TLS requested but not configured on this server",
				);
				let _ = writer.write_packet(first_seq.wrapping_add(1), &err.serialize()).await;
				return Ok(None);
			};
			let tls_stream = acceptor.accept(stream).await?;
			let my_stream = Either::Right(tls_stream);
			let (read_half, write_half) = split(my_stream);
			let mut reader = PacketReader::new(read_half);
			let writer = PacketWriter::new(write_half);
			let (hs_seq, hs_payload) = reader.read_handshake_packet().await?;
			(reader, writer, hs_payload, hs_seq, true)
		} else {
			let my_stream = Either::Left(stream);
			let (read_half, write_half) = split(my_stream);
			let reader = PacketReader::new(read_half);
			let writer = PacketWriter::new(write_half);
			(reader, writer, payload, first_seq, matches!(start, Start::Secured { .. }))
		};

	let mut cur_seq = hs_seq.wrapping_add(1);

	// 4. Parse HandshakeResponse41
	let response = match HandshakeResponse41::deserialize(&hs_payload) {
		Ok(resp) => resp,
		Err(e) => {
			let err = ErrPacket::general(1045, b"28000", format!("Malformed handshake: {e}"));
			let _ = writer.write_packet(cur_seq, &err.serialize()).await;
			return Ok(None);
		}
	};

	// 5. Authenticate
	let username = response.username.trim().to_string();
	let mut session = Session {
		ip: Some(peer.ip().to_string()),
		id: Some(uuid::Uuid::new_v4()),
		..Default::default()
	};

	let is_secure = is_tls || (authenticator.is_none() && peer.ip().is_loopback());
	let external = authenticator.is_some();

	// Parse namespace/database from response.database if present
	let (ns_opt, db_opt) = match response.database.as_deref() {
		Some(db_name) => {
			let parts: Vec<&str> = db_name.split('/').collect();
			if parts.len() >= 2 {
				(Some(parts[0]), Some(parts[1]))
			} else {
				(None, Some(db_name))
			}
		}
		None => (None, None),
	};

	let client_plugin =
		response.auth_plugin_name.as_deref().unwrap_or(AUTH_PLUGIN_CACHING_SHA2_PASSWORD);

	if username.is_empty() {
		// Guest
		if external {
			let err = ErrPacket::access_denied("Access denied for user ''".to_string());
			let _ = writer.write_packet(cur_seq, &err.serialize()).await;
			return Ok(None);
		}
		if !ds.allows_query_by_subject(session.au.as_ref()) {
			let err = ErrPacket::access_denied("Access denied for user ''".to_string());
			let _ = writer.write_packet(cur_seq, &err.serialize()).await;
			return Ok(None);
		}
		let ok = OkPacket::new(0, 0);
		writer.write_packet(cur_seq, &ok.serialize()).await?;
	} else if client_plugin == AUTH_PLUGIN_CACHING_SHA2_PASSWORD {
		let mut fast_auth_succeeded = false;
		if response.auth_response.len() == 32
			&& !external
			&& let Some(cached) = auth_cache.get(&username)
			&& verify_caching_sha2_password_fast_auth(
				&response.auth_response,
				&auth_salt,
				&cached.sha2_stage2,
			) {
			fast_auth_succeeded =
				verify_fast_auth_entry(&ds, &mut session, &auth_cache, &cached, ns_opt, db_opt)
					.await;
		}

		if fast_auth_succeeded {
			if !ds.allows_query_by_subject(session.au.as_ref()) {
				let err =
					ErrPacket::access_denied(format!("Access denied for user '{}'", username));
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}
			let more_data = AuthMoreData::fast_auth_success();
			writer.write_packet(cur_seq, &more_data.serialize()).await?;
			cur_seq = cur_seq.wrapping_add(1);

			let ok = OkPacket::new(0, 0);
			writer.write_packet(cur_seq, &ok.serialize()).await?;
		} else {
			let more_data = AuthMoreData::perform_full_authentication();
			writer.write_packet(cur_seq, &more_data.serialize()).await?;

			let (resp_seq, first_payload) = reader.read_handshake_packet().await?;
			cur_seq = resp_seq.wrapping_add(1);

			let password = if !external && first_payload == [crate::rsa_auth::REQUEST_PUBLIC_KEY] {
				let Some(pem) = crate::rsa_auth::public_key_pem().await else {
					let err = ErrPacket::general(
						1045,
						b"28000",
						"Authentication requires an encrypted (TLS) connection",
					);
					let _ = writer.write_packet(cur_seq, &err.serialize()).await;
					return Ok(None);
				};
				let key = AuthMoreData {
					data: pem,
				};
				writer.write_packet(cur_seq, &key.serialize()).await?;
				let (enc_seq, encrypted) = reader.read_handshake_packet().await?;
				cur_seq = enc_seq.wrapping_add(1);
				crate::rsa_auth::decrypt_password(&encrypted, &auth_salt)
					.await
					.map(|plain| clean_password(&plain))
			} else if is_secure {
				Some(clean_password(&first_payload))
			} else {
				let err = ErrPacket::general(
					1045,
					b"28000",
					"Authentication requires an encrypted (TLS) connection or loopback",
				);
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			};

			let ok = match password.as_deref() {
				Some(password) => {
					verify_credentials(
						&ds,
						authenticator.as_ref(),
						&mut session,
						&username,
						password,
						ns_opt,
						db_opt,
					)
					.await
				}
				None => false,
			};

			if !ok || !ds.allows_query_by_subject(session.au.as_ref()) {
				let err =
					ErrPacket::access_denied(format!("Access denied for user '{}'", username));
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}

			if !external {
				auth_cache.insert(
					&username,
					password.as_deref().unwrap_or_default(),
					Some(Arc::clone(&session.au)),
					session.exp,
				);
			}

			let ok = OkPacket::new(0, 0);
			writer.write_packet(cur_seq, &ok.serialize()).await?;
		}
	} else if client_plugin == AUTH_PLUGIN_MYSQL_NATIVE_PASSWORD && !external {
		let mut fast_auth_succeeded = false;
		if response.auth_response.len() == 20
			&& let Some(cached) = auth_cache.get(&username)
			&& verify_mysql_native_password_fast_auth(
				&response.auth_response,
				&auth_salt,
				&cached.native_stage2,
			) {
			fast_auth_succeeded =
				verify_fast_auth_entry(&ds, &mut session, &auth_cache, &cached, ns_opt, db_opt)
					.await;
		}

		if fast_auth_succeeded {
			if !ds.allows_query_by_subject(session.au.as_ref()) {
				let err =
					ErrPacket::access_denied(format!("Access denied for user '{}'", username));
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}
			let ok = OkPacket::new(0, 0);
			writer.write_packet(cur_seq, &ok.serialize()).await?;
		} else {
			if !is_secure {
				let err = ErrPacket::general(
					1045,
					b"28000",
					"Authentication requires an encrypted (TLS) connection or loopback",
				);
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}

			let auth_switch = AuthSwitchRequest::clear_password();
			writer.write_packet(cur_seq, &auth_switch.serialize()).await?;

			let (resp_seq, pass_payload) = reader.read_handshake_packet().await?;
			cur_seq = resp_seq.wrapping_add(1);

			let password = clean_password(&pass_payload);
			let ok = verify_credentials(
				&ds,
				authenticator.as_ref(),
				&mut session,
				&username,
				&password,
				ns_opt,
				db_opt,
			)
			.await;

			if !ok || !ds.allows_query_by_subject(session.au.as_ref()) {
				let err =
					ErrPacket::access_denied(format!("Access denied for user '{}'", username));
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}

			if !external {
				auth_cache.insert(&username, &password, Some(Arc::clone(&session.au)), session.exp);
			}

			let ok = OkPacket::new(0, 0);
			writer.write_packet(cur_seq, &ok.serialize()).await?;
		}
	} else if client_plugin == AUTH_PLUGIN_MYSQL_CLEAR_PASSWORD {
		if !is_secure {
			let err = ErrPacket::general(
				1045,
				b"28000",
				"Authentication requires an encrypted (TLS) connection or loopback",
			);
			let _ = writer.write_packet(cur_seq, &err.serialize()).await;
			return Ok(None);
		}

		let password = if !response.auth_response.is_empty() {
			clean_password(&response.auth_response)
		} else {
			let auth_switch = AuthSwitchRequest::clear_password();
			writer.write_packet(cur_seq, &auth_switch.serialize()).await?;

			let (resp_seq, pass_payload) = reader.read_handshake_packet().await?;
			cur_seq = resp_seq.wrapping_add(1);
			clean_password(&pass_payload)
		};

		let ok = verify_credentials(
			&ds,
			authenticator.as_ref(),
			&mut session,
			&username,
			&password,
			ns_opt,
			db_opt,
		)
		.await;
		if !ok || !ds.allows_query_by_subject(session.au.as_ref()) {
			let err = ErrPacket::access_denied(format!("Access denied for user '{}'", username));
			let _ = writer.write_packet(cur_seq, &err.serialize()).await;
			return Ok(None);
		}

		if !external {
			auth_cache.insert(&username, &password, Some(Arc::clone(&session.au)), session.exp);
		}
		let ok = OkPacket::new(0, 0);
		writer.write_packet(cur_seq, &ok.serialize()).await?;
	} else {
		// Switch to caching_sha2_password
		let auth_switch = AuthSwitchRequest::caching_sha2_password(&auth_salt);
		writer.write_packet(cur_seq, &auth_switch.serialize()).await?;

		let (resp_seq, switch_resp) = reader.read_handshake_packet().await?;
		cur_seq = resp_seq.wrapping_add(1);

		let mut fast_auth_succeeded = false;
		if switch_resp.len() == 32
			&& !external
			&& let Some(cached) = auth_cache.get(&username)
			&& verify_caching_sha2_password_fast_auth(&switch_resp, &auth_salt, &cached.sha2_stage2)
		{
			fast_auth_succeeded =
				verify_fast_auth_entry(&ds, &mut session, &auth_cache, &cached, ns_opt, db_opt)
					.await;
		}

		if fast_auth_succeeded {
			if !ds.allows_query_by_subject(session.au.as_ref()) {
				let err =
					ErrPacket::access_denied(format!("Access denied for user '{}'", username));
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}
			let more_data = AuthMoreData::fast_auth_success();
			writer.write_packet(cur_seq, &more_data.serialize()).await?;
			cur_seq = cur_seq.wrapping_add(1);

			let ok = OkPacket::new(0, 0);
			writer.write_packet(cur_seq, &ok.serialize()).await?;
		} else {
			if !is_secure {
				let err = ErrPacket::general(
					1045,
					b"28000",
					"Authentication requires an encrypted (TLS) connection or loopback",
				);
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}

			let more_data = AuthMoreData::perform_full_authentication();
			writer.write_packet(cur_seq, &more_data.serialize()).await?;

			let (resp_seq, pass_payload) = reader.read_handshake_packet().await?;
			cur_seq = resp_seq.wrapping_add(1);

			let password = clean_password(&pass_payload);
			let ok = verify_credentials(
				&ds,
				authenticator.as_ref(),
				&mut session,
				&username,
				&password,
				ns_opt,
				db_opt,
			)
			.await;

			if !ok || !ds.allows_query_by_subject(session.au.as_ref()) {
				let err =
					ErrPacket::access_denied(format!("Access denied for user '{}'", username));
				let _ = writer.write_packet(cur_seq, &err.serialize()).await;
				return Ok(None);
			}

			if !external {
				auth_cache.insert(&username, &password, Some(Arc::clone(&session.au)), session.exp);
			}
			let ok = OkPacket::new(0, 0);
			writer.write_packet(cur_seq, &ok.serialize()).await?;
		}
	}

	let default_sql_mode = SqlMode::default_mysql_8();
	let kill_conn = CancellationToken::new();
	processes.register(
		connection_id,
		CancelHandle::new(),
		kill_conn.clone(),
		ProcessOwner::of(&session),
	);
	let mut conn = Connection {
		reader,
		writer,
		peer,
		ds,
		_ready: ready,
		shutdown,
		kill_conn,
		processes,
		session,
		connection_id,
		auth_salt,
		client_capabilities: response.capabilities,
		current_ns: None,
		current_db: None,
		is_tls,
		authenticator,
		username: if username.is_empty() {
			"unauthenticated".to_string()
		} else {
			username
		},
		dialect: Dialect::MySql,
		transaction: None,
		txn_after_commit: None,
		txn_read_only: false,
		savepoints: Vec::new(),
		txn_temp_snapshot: None,
		orphaned_temp_tables: Vec::new(),
		session_isolation: Isolation::Snapshot,
		session_isolation_label: "REPEATABLE READ",
		next_isolation: None,
		next_isolation_label: None,
		autocommit: true,
		sql_mode: default_sql_mode,
		sql_mode_str: default_sql_mode.format(),
		last_insert_id: 0,
		last_row_count: -1,
		last_found_rows: 0,
		more_results: false,
		_permit: permit,
		auth_cache,
		prepared_statements: HashMap::new(),
		next_statement_id: 1,
		user: UserState::default(),
		named_locks: NamedLockSession::new(named_locks, connection_id),
	};
	conn.sync_session_vars();

	// 6. Set initial database if requested, or default namespace when connecting without a database
	if let Some(ref db) = response.database
		&& !db.is_empty()
	{
		conn.set_current_db(db).await?;
	} else {
		let default_ns = conn.current_ns.clone().unwrap_or_else(|| "test".to_string());
		if conn
			.ds
			.process_use(None, &mut conn.session, Some(default_ns.clone()), None)
			.await
			.is_ok()
		{
			conn.current_ns = Some(default_ns);
		}
	}

	Ok(Some(conn))
}

impl Connection {
	/// Results as the connection's dialect shows them: the SQL dialects show a
	/// record id as its bare key, since SQL values carry no table.
	fn present_all(
		&self,
		results: Vec<surrealdb_rpc::QueryResult>,
	) -> Vec<surrealdb_rpc::QueryResult> {
		match self.dialect {
			Dialect::MySql | Dialect::PgSql => results
				.into_iter()
				.map(|mut result| {
					result.result = result.result.map(surrealdb_sqlplan::show_record_ids_as_keys);
					result
				})
				.collect(),
			Dialect::SurrealQl | Dialect::Gql => results,
		}
	}

	/// The columns a `SHOW` or `DESCRIBE` statement answers with, in MySQL's order, for the MySQL
	/// dialect. They are named for the database the session runs in, which is the database the
	/// statement's own rows are named for.
	fn show_descriptor(&self, sql: &str) -> Option<surrealdb_sqlplan::ResultDescriptor> {
		if self.dialect != Dialect::MySql {
			return None;
		}
		crate::show::describe(sql, self.session.db.as_deref().unwrap_or("test"))
	}

	pub fn client_capabilities(&self) -> u32 {
		self.client_capabilities
	}

	pub fn deprecate_eof(&self) -> bool {
		(self.client_capabilities & CLIENT_DEPRECATE_EOF) != 0
	}

	pub fn session_track_enabled(&self) -> bool {
		(self.client_capabilities & CLIENT_SESSION_TRACK) != 0
	}

	fn arm_cancel(&self) -> CancelHandle {
		let cancel = CancelHandle::new();
		self.processes.update_cancel(self.connection_id, cancel.clone());
		cancel
	}

	/// Drop all temporary tables owned by this connection (on `COM_RESET_CONNECTION` or
	/// disconnect).
	/// Drop every temporary table of the session, and every backing table whose cleanup an
	/// earlier call left incomplete. Each backing table's cleanup statements run in one request,
	/// each statement on its own; a backing table whose cleanup did not complete is kept in
	/// `orphaned_temp_tables` for the next call, never in the session's registry.
	async fn drop_all_temp_tables(&mut self) {
		let mut physical: Vec<String> = std::mem::take(&mut self.orphaned_temp_tables);
		physical.extend(
			self.session.temp_tables.take_all().into_iter().map(|(_, entry)| entry.physical_name),
		);
		// SECURITY: Only ever drop verified `__sql_tmp_*` backing tables owned by this session.
		physical.retain(|name| is_temp_backing_table(name));
		if physical.is_empty() {
			return;
		}
		let mut sql = String::new();
		for name in &physical {
			let escaped = name.replace('\'', "''");
			sql.push_str(&format!(
				"REMOVE TABLE IF EXISTS `{name}`; \
				 IF (INFO FOR DB).tables['__sql_metadata'] != NONE {{ \
				   DELETE __sql_metadata WHERE `table` = '{escaped}' RETURN NONE; \
				 }}; "
			));
		}
		let mut cleanup_session = Session::owner();
		cleanup_session.ns = self.session.ns.clone();
		cleanup_session.db = self.session.db.clone();
		let succeeded: Vec<bool> =
			match self.ds.run(QueryRequest::new(sql.as_str(), &cleanup_session)).await {
				Ok(results) => results.iter().map(|r| r.result.is_ok()).collect(),
				Err(err) => {
					debug!(target: LOG, "temporary table cleanup failed: {err}");
					Vec::new()
				}
			};
		for (at, name) in physical.into_iter().enumerate() {
			let statements =
				succeeded.get(at * TEMP_DROP_STATEMENTS..(at + 1) * TEMP_DROP_STATEMENTS);
			if !statements.is_some_and(|results| results.iter().all(|ok| *ok)) {
				self.orphaned_temp_tables.push(name);
			}
		}
	}

	async fn reset_session_state(&mut self) {
		self.prepared_statements.clear();
		self.user.clear();
		self.session.variables.remove(FOREIGN_KEY_CHECKS_VAR);
		self.session.variables.remove(session_vars::MYSQL_LOCK_WAIT_TIMEOUT);
		self.session.variables.remove(session_vars::MYSQL_TX_ISOLATION);
		self.next_statement_id = 1;
		self.autocommit = true;
		self.txn_read_only = false;
		self.session_isolation = Isolation::Snapshot;
		self.session_isolation_label = "REPEATABLE READ";
		self.next_isolation = None;
		self.next_isolation_label = None;
		let default_sql_mode = SqlMode::default_mysql_8();
		self.sql_mode = default_sql_mode;
		self.sql_mode_str = default_sql_mode.format();
		self.last_insert_id = 0;
		self.last_row_count = -1;
		self.last_found_rows = 0;
		self.named_locks.locks().release_all_locks(self.connection_id).await;
		self.txn_after_commit = None;
		// The cancelled transaction gives back the backing tables it dropped, so the registry
		// it began with names every table the cleanup must drop.
		if let Some(tx) = self.transaction.take() {
			let _ = tx.cancel().await;
		}
		if let Some(snap) = self.txn_temp_snapshot.take() {
			self.session.temp_tables.restore(snap);
		}
		self.drop_all_temp_tables().await;
		self.savepoints.clear();
		self.sync_session_vars();
	}

	fn status_flags(&self) -> u16 {
		let mut flags = 0;
		if self.autocommit {
			flags |= SERVER_STATUS_AUTOCOMMIT;
		}
		if self.transaction.is_some() {
			flags |= SERVER_STATUS_IN_TRANS;
		}
		if self.more_results {
			flags |= SERVER_MORE_RESULTS_EXISTS;
		}
		flags
	}

	fn ok_packet(&self, affected_rows: u64, last_insert_id: u64) -> OkPacket {
		OkPacket::new(affected_rows, last_insert_id).with_status_flags(self.status_flags())
	}

	fn check_dialect(&self, dialect: Dialect) -> Result<()> {
		if !self.ds.allows_query_by_subject(self.session.au.as_ref()) {
			anyhow::bail!("Forbidden: this user is not allowed to query the database");
		}
		let allowed = match dialect {
			Dialect::MySql => self.ds.allows_http_route(&RouteTarget::MySql),
			Dialect::Gql => self.ds.allows_http_route(&RouteTarget::Gql),
			Dialect::SurrealQl | Dialect::PgSql => return Err(not_over_mywire(dialect)),
		};
		if !allowed {
			anyhow::bail!("Forbidden: the {dialect:?} dialect is not allowed on this server");
		}
		Ok(())
	}

	/// This protocol speaks MySQL SQL, and GQL on request; SurrealQL and
	/// PostgreSQL are reachable over their own endpoints and are refused here.
	fn select_dialect(&mut self, dialect: Dialect) -> Result<()> {
		self.check_dialect(dialect)?;
		self.dialect = dialect;
		Ok(())
	}

	/// Answer `KILL [CONNECTION | QUERY] <thread_id>` or `COM_PROCESS_KILL`: signal the connection
	/// when this session may (see [`crate::may_kill`]), otherwise reply 1094 for an unknown id and
	/// 1095 for a connection this session does not own.
	async fn answer_kill(&mut self, thread_id: u32, query_only: bool, seq: u8) -> Result<()> {
		let outcome =
			self.processes.kill(thread_id, query_only, &self.session.au, self.ds.is_auth_enabled());
		let packet = match outcome {
			KillOutcome::Killed => self.ok_packet(0, 0).serialize(),
			KillOutcome::UnknownThread => {
				ErrPacket::general(1094, b"HY000", format!("Unknown thread id: {thread_id}"))
					.serialize()
			}
			KillOutcome::NotOwner => ErrPacket::general(
				1095,
				b"HY000",
				format!("You are not owner of thread {thread_id}"),
			)
			.serialize(),
		};
		self.writer.write_packet(seq.wrapping_add(1), &packet).await?;
		Ok(())
	}

	async fn set_current_db(&mut self, db_name: &str) -> Result<()> {
		let parts: Vec<&str> = db_name.split('/').collect();
		let (ns, db) = if parts.len() >= 2 {
			(parts[0].to_string(), parts[1].to_string())
		} else {
			(self.current_ns.clone().unwrap_or_else(|| "test".to_string()), db_name.to_string())
		};

		self.ds.process_use(None, &mut self.session, Some(ns.clone()), Some(db.clone())).await?;
		self.current_ns = Some(ns);
		self.current_db = Some(db);
		self.processes.update_owner(self.connection_id, ProcessOwner::of(&self.session));
		Ok(())
	}

	async fn command_loop(&mut self) -> Result<()> {
		loop {
			tokio::select! {
				_ = self.shutdown.cancelled() => return Ok(()),
				_ = self.kill_conn.cancelled() => return Ok(()),
				res = self.reader.read_packet() => {
					let (seq, payload) = match res {
						Ok(val) => val,
						Err(err) => {
							if let Some(too_large) = err.downcast_ref::<PacketTooLarge>() {
								let err_pkt = ErrPacket::general(
									1153,
									b"08S01",
									"Got a packet bigger than 'max_allowed_packet' bytes",
								);
								self.writer
									.write_packet(too_large.seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
							}
							return Ok(()); // EOF, disconnect or an oversized packet
						}
					};

					if payload.is_empty() {
						continue;
					}

					let cmd = payload[0];
					let data = &payload[1..];

					match cmd {
						COM_QUIT => return Ok(()),
						COM_STATISTICS => {
							// The reply is one bare text packet, not an OK or result set.
							let stats = format!(
								"Uptime: {}  Threads: 1  Questions: 0  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 0.000",
								crate::uptime().as_secs()
							);
							self.writer.write_packet(seq.wrapping_add(1), stats.as_bytes()).await?;
						}
						COM_PING => {
							let ok = self.ok_packet(0, 0);
							self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
						}
						COM_INIT_DB => {
							let db_name = String::from_utf8_lossy(data);
							let target = db_name.trim();
							if let Err(e) = self.set_current_db(target).await {
								let err_pkt = ErrPacket::bad_db(format!("Unknown database '{target}': {e}"));
								self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
							} else {
								let mut ok = self.ok_packet(0, 0);
								if self.session_track_enabled()
									&& let Some(db) = self.current_db.as_deref()
								{
									ok = ok.with_session_track(encode_session_track_schema(db));
								}
								self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
							}
						}
						COM_PROCESS_KILL => {
							if data.len() < 4 {
								let err_pkt = ErrPacket::general(1064, b"42000", "Malformed COM_PROCESS_KILL payload");
								self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
							} else {
								let thread_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
								self.answer_kill(thread_id, false, seq).await?;
							}
						}
						COM_CHANGE_USER => {
							if !self.handle_change_user(data, seq).await? {
								return Ok(());
							}
						}
						COM_QUERY => {
							let sql = String::from_utf8_lossy(data);
							self.handle_query(&sql, seq).await?;
						}
						COM_STMT_PREPARE => {
							self.handle_stmt_prepare(data, seq).await?;
						}
						COM_STMT_EXECUTE => {
							self.handle_stmt_execute(data, seq).await?;
						}
						COM_STMT_SEND_LONG_DATA => {
							self.handle_stmt_send_long_data(data).await?;
						}
						COM_STMT_CLOSE => {
							self.handle_stmt_close(data).await?;
						}
						COM_STMT_RESET => {
							self.handle_stmt_reset(data, seq).await?;
						}
						COM_STMT_FETCH => {
							self.handle_stmt_fetch(data, seq).await?;
						}
						COM_RESET_CONNECTION => {
							self.reset_session_state().await;
							let ok = self.ok_packet(0, 0);
							self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
						}
						_ => {
							let err = ErrPacket::general(1047, b"08S01", format!("Unknown MySQL command: 0x{cmd:02x}"));
							self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
						}
					}
				}
			}
		}
	}

	/// Runs `SET @a = ...`, `PREPARE`, `EXECUTE` and `DEALLOCATE PREPARE`, which act on the
	/// connection's user state. A `SET` that also assigns system variables is answered with the
	/// `SET` of those assignments alone, for the ordinary `SET` handling to run.
	async fn handle_user_statement(
		&mut self,
		trimmed: &str,
		seq: u8,
		reply: bool,
	) -> Result<UserStatement> {
		let first = first_keyword(trimmed);
		if !["set", "prepare", "execute", "deallocate", "drop"]
			.iter()
			.any(|kw| first.eq_ignore_ascii_case(kw))
		{
			return Ok(UserStatement::NotOurs);
		}
		let Ok(stmt) =
			surrealdb_mysql::parse_statement_with_settings(trimmed, self.parser_settings())
		else {
			return Ok(UserStatement::NotOurs);
		};
		let outcome = if let MyStatement::Set(set) = &stmt {
			if !set.assignments.iter().any(|(t, _)| matches!(t, VariableTarget::User(_))) {
				return Ok(UserStatement::NotOurs);
			}
			if let Some(err_pkt) = crate::query::system_variable_refusal(trimmed) {
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(UserStatement::Failed);
			}
			let Some(parts) = split_set_assignments(trimmed) else {
				return Ok(UserStatement::NotOurs);
			};
			let before = self.user.variables();
			let mut system: Vec<String> = Vec::new();
			for part in parts {
				let Some((name, expr)) = user_assignment(part) else {
					system.push(self.user.substitute(part).unwrap_or_else(|| part.to_string()));
					continue;
				};
				match self.evaluate_user_expression(expr).await {
					Ok(value) => self.user.set(&name, value),
					Err(err_pkt) => {
						self.user.restore_variables(before);
						self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
						return Ok(UserStatement::Failed);
					}
				}
			}
			if !system.is_empty() {
				return Ok(UserStatement::Rewritten(format!("SET {}", system.join(", "))));
			}
			Ok(())
		} else if let MyStatement::Prepare(prepare) = &stmt {
			// A name in use is released before the replacement is read, so a replacement that is
			// refused leaves no statement under the name.
			self.user.deallocate(&prepare.name);
			let sql = if let Some(var) = prepare.query.strip_prefix('@') {
				self.user.get(var).as_statement_text()
			} else {
				Some(prepare.query.clone())
			};
			match sql {
				Some(sql) if split_statements(&sql).is_some_and(|parts| parts.len() > 1) => {
					Err(ErrPacket::general(
						1064,
						b"42000",
						"You have an error in your SQL syntax; a prepared statement holds one statement",
					))
				}
				Some(sql) if surrealdb_mysql::parse_statement(&sql).is_err() => {
					let message = surrealdb_mysql::parse_statement(&sql)
						.err()
						.map(|e| format!("You have an error in your SQL syntax: {e}"))
						.unwrap_or_default();
					Err(ErrPacket::general(1064, b"42000", message))
				}
				Some(sql) if !is_preparable(&sql) => Err(ErrPacket::general(
					1295,
					b"HY000",
					"This command is not supported in the prepared statement protocol yet",
				)),
				Some(sql) => {
					self.user.prepare(&prepare.name, sql);
					Ok(())
				}
				None => Err(ErrPacket::general(
					1064,
					b"42000",
					"PREPARE FROM a user variable needs a string value",
				)),
			}
		} else if let MyStatement::Deallocate(dealloc) = &stmt {
			if self.user.deallocate(&dealloc.name) {
				Ok(())
			} else {
				Err(unknown_statement_handler(&dealloc.name, "DEALLOCATE PREPARE"))
			}
		} else if let MyStatement::Execute(execute) = &stmt {
			let Some(sql) = self.user.statement(&execute.name).map(str::to_string) else {
				let err_pkt = unknown_statement_handler(&execute.name, "EXECUTE");
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(UserStatement::Failed);
			};
			let mut literals = Vec::with_capacity(execute.using.len());
			for expr in &execute.using {
				let span = expr.span();
				let text = &trimmed[span.start..span.end];
				match self.evaluate_user_expression(text).await {
					Ok(value) => literals.push(value.literal().to_string()),
					Err(err_pkt) => {
						self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
						return Ok(UserStatement::Failed);
					}
				}
			}
			let Some(bound) = bind_placeholders(&sql, &literals) else {
				let err_pkt = ErrPacket::general(1210, b"HY000", "Incorrect arguments to EXECUTE");
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(UserStatement::Failed);
			};
			Box::pin(self.handle_query(&bound, seq)).await?;
			return Ok(UserStatement::Answered);
		} else {
			return Ok(UserStatement::NotOurs);
		};
		match outcome {
			Ok(()) => {
				if reply {
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
				}
				Ok(UserStatement::Answered)
			}
			Err(err_pkt) => {
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				Ok(UserStatement::Failed)
			}
		}
	}

	/// Runs the user-state statements of a request that holds several statements. Those ahead of
	/// the last one must be assignments, `PREPARE` or `DEALLOCATE`, which answer with no rows, and
	/// are made in order; the last one is then answered like a request of its own. A request with
	/// no user-state statement is left to the ordinary path.
	async fn handle_user_request(&mut self, trimmed: &str, seq: u8) -> Result<UserStatement> {
		let Some(parts) = split_statements(trimmed) else {
			return self.handle_user_statement(trimmed, seq, true).await;
		};
		let Some((last, leading)) = parts.split_last() else {
			return Ok(UserStatement::NotOurs);
		};
		if leading.is_empty() {
			return self.handle_user_statement(trimmed, seq, true).await;
		}
		if !parts.iter().any(|part| acts_on_user_state(part)) {
			return Ok(UserStatement::NotOurs);
		}
		for part in leading {
			let outcome = if acts_on_user_state(part)
				&& !first_keyword(part).eq_ignore_ascii_case("execute")
			{
				self.handle_user_statement(part, seq, false).await?
			} else {
				UserStatement::NotOurs
			};
			match outcome {
				UserStatement::Answered => {}
				UserStatement::Failed => return Ok(UserStatement::Failed),
				UserStatement::NotOurs | UserStatement::Rewritten(_) => {
					let err_pkt = ErrPacket::general(
						1064,
						b"42000",
						"user variables and prepared statements can only be followed by other statements as the last of a request",
					);
					self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
					return Ok(UserStatement::Failed);
				}
			}
		}
		match self.handle_user_statement(last, seq, true).await? {
			UserStatement::NotOurs => Ok(UserStatement::Rewritten((*last).to_string())),
			other @ (UserStatement::Answered
			| UserStatement::Failed
			| UserStatement::Rewritten(_)) => Ok(other),
		}
	}

	/// Evaluates the expression of a user-variable assignment or an `EXECUTE ... USING` argument
	/// as the single value of `SELECT <expr>`.
	async fn evaluate_user_expression(
		&mut self,
		expr: &str,
	) -> std::result::Result<UserValue, ErrPacket> {
		let scalar = self.evaluate_scalar(expr).await?;
		Ok(UserValue::from_result(&scalar.raw, scalar.text.as_deref()))
	}

	/// Evaluates `expr` as the single value of `SELECT <expr>`: the value the engine returned and
	/// the MySQL text of it. A statement that returns no row, and a NULL, are the NULL value with
	/// no text.
	///
	/// A session that has selected no database has none for the engine to evaluate in, so the
	/// system variables of a `SELECT` are read from the table of them, as the same `SELECT` is
	/// answered ([`crate::query::system_variable_answer`]): a dump file saves the settings of its
	/// session before it selects a database. Any other expression has the engine's own answer.
	async fn evaluate_scalar(&mut self, expr: &str) -> std::result::Result<Scalar, ErrPacket> {
		let expr = self.user.substitute(expr).unwrap_or_else(|| expr.to_string());
		let sql = format!("SELECT {expr}");
		if let Some(err_pkt) = crate::query::system_variable_refusal(&sql) {
			return Err(err_pkt);
		}
		let table_answer = if self.session.db.is_none() && sql.contains("@@") {
			crate::query::system_variable_answer(
				&sql,
				self.current_db.as_deref().unwrap_or("test"),
				self.foreign_key_checks_on(),
				&self.sql_mode_str,
				self.autocommit,
				self.lock_wait_timeout(),
			)
		} else {
			None
		};
		let shape = if let Some(shape) = table_answer {
			shape
		} else {
			let req = QueryRequest::new(QuerySource::mysql(&sql), &self.session)
				.with_optional_transaction(self.transaction.clone());
			let results = match self.ds.run(req).await {
				Ok(results) => self.present_all(results),
				Err(err) => return Err(ErrPacket::from(&err)),
			};
			let Some(first) = results.into_iter().next() else {
				return Ok(Scalar::null());
			};
			match first.result {
				Ok(value) => shape_result("", "", value),
				Err(err) => return Err(ErrPacket::from(&err)),
			}
		};
		let (Some(raw), Some(text)) = (
			shape.raw_rows.first().and_then(|r| r.first()),
			shape.rows.first().and_then(|r| r.first()),
		) else {
			return Ok(Scalar::null());
		};
		Ok(Scalar {
			raw: raw.clone(),
			text: text.clone(),
		})
	}

	/// Parser settings carrying the connection's active `SqlMode`.
	fn parser_settings(&self) -> ParserSettings {
		ParserSettings::default().with_sql_mode(self.sql_mode)
	}

	/// Publish connection-scoped session variables (`CONNECTION_ID()`, `LAST_INSERT_ID()`,
	/// `ROW_COUNT()`, `FOUND_ROWS()`, `@@sql_mode`, `@@autocommit`, `USER()`) into
	/// `self.session.variables`.
	fn sync_session_vars(&mut self) {
		use surrealdb_types::{Number, Value};

		self.session.variables.insert(
			session_vars::MYSQL_CONNECTION_ID.to_owned(),
			Value::Number(Number::Int(i64::from(self.connection_id))),
		);
		self.session.variables.insert(
			session_vars::MYSQL_LAST_INSERT_ID.to_owned(),
			Value::Number(Number::Int(self.last_insert_id as i64)),
		);
		self.session.variables.insert(
			session_vars::MYSQL_ROW_COUNT.to_owned(),
			Value::Number(Number::Int(self.last_row_count)),
		);
		self.session.variables.insert(
			session_vars::MYSQL_FOUND_ROWS.to_owned(),
			Value::Number(Number::Int(self.last_found_rows as i64)),
		);
		self.session.variables.insert(
			session_vars::MYSQL_SQL_MODE.to_owned(),
			Value::String(self.sql_mode_str.clone()),
		);
		self.session
			.variables
			.insert(session_vars::MYSQL_AUTOCOMMIT.to_owned(), Value::Bool(self.autocommit));
		self.session.variables.insert(
			session_vars::MYSQL_CURRENT_USER.to_owned(),
			Value::String(format!("{}@{}", self.username, self.peer.ip())),
		);
	}

	fn record_dml_state(&mut self, is_insert: bool, affected: u64, last_id: u64) {
		self.last_row_count = affected as i64;
		if is_insert && last_id > 0 {
			self.last_insert_id = last_id;
		}
		self.sync_session_vars();
	}

	fn record_select_state(&mut self, rows: u64) {
		self.last_found_rows = rows;
		self.last_row_count = -1;
		self.sync_session_vars();
	}

	/// Look up a non-`id` `AUTO_INCREMENT` column on `table` (a field whose default invokes
	/// `sequence::nextval`). Only called on `INSERT`/`REPLACE` when `id` is not an integer.
	async fn auto_increment_column(&self, table: &str) -> Option<String> {
		use surrealdb_types::{EscapeSqonIdent, ToSql, Value};

		let sql = format!("INFO FOR TABLE {};", EscapeSqonIdent(table).to_sql());
		let req = QueryRequest::new(QuerySource::text(&sql), &self.session)
			.with_optional_transaction(self.transaction.clone());
		let mut results = self.ds.run(req).await.ok()?;
		let Value::Object(info) = results.pop()?.result.ok()? else {
			return None;
		};
		let Value::Object(fields) = info.get("fields")? else {
			return None;
		};
		fields.iter().find_map(|(name, def)| {
			if name == "id" {
				return None;
			}
			let Value::String(def_str) = def else {
				return None;
			};
			def_str.contains("::nextval(").then(|| name.clone())
		})
	}

	/// Parse and apply any `sql_mode` assignment in a `SET` statement, refusing unknown modes with
	/// MySQL error `1231` (`ER_WRONG_VALUE_FOR_VAR`).
	async fn keep_sql_mode(&mut self, set: &str) -> std::result::Result<(), ErrPacket> {
		let Some(parts) = split_set_assignments(set) else {
			return Ok(());
		};
		let mut updated: Option<SqlMode> = None;
		for part in parts {
			let Some((name, value)) = system_assignment(part) else {
				continue;
			};
			if !name.eq_ignore_ascii_case("sql_mode") {
				continue;
			}
			let trimmed = value.trim();
			if trimmed.eq_ignore_ascii_case("default") {
				updated = Some(SqlMode::default_mysql_8());
				continue;
			}
			let text = if let Some(unquoted) =
				unquote_mysql_string(trimmed, self.sql_mode.ansi_quotes)
			{
				unquoted
			} else {
				let scalar = self.evaluate_scalar(trimmed).await?;
				match scalar.text {
					Some(t) => t,
					None => {
						return Err(ErrPacket::general(
							1231,
							b"42000",
							"Variable 'sql_mode' can't be set to the value of 'NULL'".to_owned(),
						));
					}
				}
			};
			match SqlMode::parse_strict(&text) {
				Ok(mode) => updated = Some(mode),
				Err(bad) => {
					return Err(ErrPacket::general(
						1231,
						b"42000",
						format!("Variable 'sql_mode' can't be set to the value of '{bad}'"),
					));
				}
			}
		}
		if let Some(mode) = updated {
			self.sql_mode = mode;
			self.sql_mode_str = mode.format();
			self.sync_session_vars();
		}
		Ok(())
	}

	/// Whether the session enforces foreign keys: it does until a `SET` turns `foreign_key_checks`
	/// off.
	/// The `innodb_lock_wait_timeout` the session has set, in seconds, or `None` when it has set
	/// none and waits by the default of the variable.
	fn lock_wait_timeout(&self) -> Option<i64> {
		match self.session.variables.get(session_vars::MYSQL_LOCK_WAIT_TIMEOUT) {
			Some(surrealdb_types::Value::Number(surrealdb_types::Number::Int(seconds))) => {
				Some(*seconds)
			}
			_ => None,
		}
	}

	fn foreign_key_checks_on(&self) -> bool {
		!matches!(
			self.session.variables.get(FOREIGN_KEY_CHECKS_VAR),
			Some(surrealdb_types::Value::Bool(false))
		)
	}

	/// Keeps the value a `SET` gives `foreign_key_checks`, which the lowering of `DROP TABLE` reads
	/// from the session, and refuses a value MySQL refuses ([`foreign_key_checks_value`]). Nothing
	/// is kept when any value of the statement is refused. A value that is not a literal, such as
	/// an expression or a variable, is left alone.
	fn keep_foreign_key_checks(&mut self, set: &str) -> std::result::Result<(), ErrPacket> {
		let Some(parts) = split_set_assignments(set) else {
			return Ok(());
		};
		let mut enforced = None;
		for part in parts {
			let Some((name, value)) = system_assignment(part) else {
				continue;
			};
			if !name.eq_ignore_ascii_case("foreign_key_checks") {
				continue;
			}
			if let Some(value) = foreign_key_checks_value(value)? {
				enforced = Some(value);
			}
		}
		if let Some(enforced) = enforced {
			self.session
				.variables
				.insert(FOREIGN_KEY_CHECKS_VAR.to_owned(), surrealdb_types::Value::Bool(enforced));
		}
		Ok(())
	}

	/// Checks the values a `SET` gives the numeric system variables the server checks
	/// ([`mysql_integer_variable_range`]) as MySQL does: a value that is not an integer is refused
	/// with error 1232, and an integer outside the range of the variable is taken as the nearest
	/// end of it. `DEFAULT` is a value of every variable. The result is the number of values the
	/// range took, which MySQL answers with that many warnings, or the refusal.
	///
	/// The session keeps the value a `SET` or `SET SESSION` gives `innodb_lock_wait_timeout`
	/// ([`session_vars::MYSQL_LOCK_WAIT_TIMEOUT`]): it bounds the row-lock waits of the session's
	/// statements and is what the session reads of the variable. `DEFAULT` returns the session to
	/// the default of the variable. Nothing is kept when any value of the statement is refused,
	/// and a `SET GLOBAL` leaves the session's value alone, as in MySQL. The server holds no other
	/// of these values.
	async fn check_integer_settings(&mut self, set: &str) -> std::result::Result<u16, ErrPacket> {
		use surrealdb_types::{Number, Value};

		let Some(parts) = split_set_assignments(set) else {
			return Ok(0);
		};
		let mut clamped = 0;
		// `Some(None)` is a return to the default, `Some(Some(seconds))` a value to keep.
		let mut lock_wait_timeout: Option<Option<i64>> = None;
		for part in parts {
			let Some((name, expr)) = system_assignment(part) else {
				continue;
			};
			let Some(range) = mysql_integer_variable_range(&name) else {
				continue;
			};
			let keeps_lock_wait_timeout = name.eq_ignore_ascii_case("innodb_lock_wait_timeout")
				&& !assigns_global_variable(part);
			if expr.eq_ignore_ascii_case("default") {
				if keeps_lock_wait_timeout {
					lock_wait_timeout = Some(None);
				}
				continue;
			}
			// MySQL reads an unquoted word as the text it spells, which is not a number. A literal
			// is read as it stands, so a session that has no database, where the engine has none
			// to evaluate an expression in, sets the variable to a constant as MySQL does.
			let value = if is_unquoted_word(expr) {
				None
			} else {
				let substituted = self.user.substitute(expr);
				match literal_integer(substituted.as_deref().unwrap_or(expr)) {
					Some(literal) => literal,
					None => integer_value(&self.evaluate_scalar(expr).await?.raw),
				}
			};
			match value {
				None => {
					let error = SystemVariableError::WrongType(name.to_ascii_lowercase());
					return Err(ErrPacket::general(
						error.mysql_error_code(),
						&error.sqlstate(),
						error.to_string(),
					));
				}
				Some(value) => {
					if !range.contains(value) {
						clamped += 1;
					}
					if keeps_lock_wait_timeout {
						let value = value.clamp(i128::from(range.min), i128::from(range.max));
						lock_wait_timeout = i64::try_from(value).ok().map(Some);
					}
				}
			}
		}
		match lock_wait_timeout {
			None => {}
			Some(None) => {
				self.session.variables.remove(session_vars::MYSQL_LOCK_WAIT_TIMEOUT);
			}
			Some(Some(seconds)) => {
				self.session.variables.insert(
					session_vars::MYSQL_LOCK_WAIT_TIMEOUT.to_owned(),
					Value::Number(Number::Int(seconds)),
				);
			}
		}
		Ok(clamped)
	}

	/// Opens the transaction of a `START TRANSACTION`, at the isolation the next transaction was
	/// given or else the connection's. The next-transaction level is spent by it.
	async fn open_transaction(&mut self, txn_type: TransactionType) -> Result<Arc<Transaction>> {
		let isolation = self.next_isolation.take().unwrap_or(self.session_isolation);
		let label = self.next_isolation_label.take().unwrap_or(self.session_isolation_label);
		self.session.variables.insert(
			session_vars::MYSQL_TX_ISOLATION.to_owned(),
			surrealdb_types::Value::String(label.to_owned()),
		);
		let tx = self
			.ds
			.transaction_at(txn_type, isolation)
			.await
			.map_err(|e| anyhow::anyhow!("{e}"))?;
		if matches!(txn_type, TransactionType::Write) {
			let waits = AfterCommitWaits::default();
			let tx = tx.with_conditional_after_commit_waits(&waits);
			self.txn_after_commit = Some(waits);
			Ok(tx)
		} else {
			self.txn_after_commit = None;
			Ok(tx)
		}
	}

	/// Opens the transaction a statement starts when autocommit is off and none is open. It stays
	/// open after the statement, until a `COMMIT`, `ROLLBACK` or implicit commit ends it.
	async fn begin_implicit_transaction(&mut self) -> Result<()> {
		let waits = AfterCommitWaits::default();
		let tx = self
			.ds
			.transaction(TransactionType::Write)
			.await
			.map_err(|e| anyhow::anyhow!("{e}"))?
			.with_conditional_after_commit_waits(&waits);
		self.transaction = Some(tx);
		self.txn_after_commit = Some(waits);
		self.savepoints.clear();
		Ok(())
	}

	/// Carries out `SET [SESSION] TRANSACTION ISOLATION LEVEL level`. `READ COMMITTED` (and
	/// `READ UNCOMMITTED`, upgraded to `READ COMMITTED` so dirty reads are never exposed) run with
	/// per-statement read snapshots, `REPEATABLE READ` runs as transaction-scoped snapshot
	/// isolation, and `SERIALIZABLE` uses serializable snapshot isolation where the storage engine
	/// offers it. A level without `SESSION` applies to the next transaction alone and cannot be
	/// set inside an active transaction.
	async fn set_isolation_level(&mut self, set: &IsolationSet) -> Result<(), ErrPacket> {
		let (isolation, label) = match set.level.as_str() {
			"READ COMMITTED" => (Isolation::ReadCommitted, "READ COMMITTED"),
			"REPEATABLE READ" => (Isolation::Snapshot, "REPEATABLE READ"),
			"READ UNCOMMITTED" => (Isolation::ReadCommitted, "READ UNCOMMITTED"),
			"SERIALIZABLE" => {
				match self.ds.transaction_at(TransactionType::Read, Isolation::Serializable).await {
					Ok(tx) => {
						let _ = tx.cancel().await;
					}
					Err(err) => {
						return Err(ErrPacket::general(
							1235,
							b"42000",
							format!("Isolation level SERIALIZABLE is not supported: {err}"),
						));
					}
				}
				(Isolation::Serializable, "SERIALIZABLE")
			}
			other => {
				return Err(ErrPacket::general(
					1064,
					b"42000",
					format!(
						"You have an error in your SQL syntax; check the manual that corresponds \
						 to your MySQL server version for the right syntax to use near '{other}'"
					),
				));
			}
		};
		if set.session {
			self.session_isolation = isolation;
			self.session_isolation_label = label;
			if self.transaction.is_none() {
				self.session.variables.insert(
					session_vars::MYSQL_TX_ISOLATION.to_owned(),
					surrealdb_types::Value::String(label.to_owned()),
				);
			}
		} else if self.transaction.is_some() {
			return Err(ErrPacket::general(
				1568,
				b"25001",
				"Transaction characteristics can't be changed while a transaction is in progress"
					.to_owned(),
			));
		} else {
			self.next_isolation = Some(isolation);
			self.next_isolation_label = Some(label);
		}
		Ok(())
	}

	/// Roll back the open transaction as a whole, as `ROLLBACK` does: its writes are discarded,
	/// its row locks are released, its temporary-table changes are undone, and the connection
	/// leaves the transaction. A statement chosen as a deadlock victim ends its transaction this
	/// way, so a client that retries from `START TRANSACTION` never commits the victim's earlier
	/// work, and the transaction that waited on it gets its locks at once.
	async fn rollback_open_transaction(&mut self) {
		self.savepoints.clear();
		self.txn_read_only = false;
		self.txn_after_commit = None;
		self.session.variables.insert(
			session_vars::MYSQL_TX_ISOLATION.to_owned(),
			surrealdb_types::Value::String(self.session_isolation_label.to_owned()),
		);
		if let Some(tx) = self.transaction.take() {
			let _ = tx.cancel().await;
		}
		if let Some(snap) = self.txn_temp_snapshot.take() {
			self.session.temp_tables.restore(snap);
		}
	}

	/// Commits the open interactive transaction, as MySQL does implicitly before
	/// DDL, `START TRANSACTION` and `SET autocommit = 1`, and for an explicit
	/// `COMMIT`. Returns whether the caller may carry on: when the commit fails the
	/// client has been sent ERR 1180 and the caller must stop without running its
	/// statement.
	async fn commit_open_transaction(&mut self, seq: u8) -> Result<bool> {
		let after_commit = self.txn_after_commit.take();
		let Some(tx) = self.transaction.take() else {
			return Ok(true);
		};
		self.session.variables.insert(
			session_vars::MYSQL_TX_ISOLATION.to_owned(),
			surrealdb_types::Value::String(self.session_isolation_label.to_owned()),
		);
		self.txn_read_only = false;
		self.savepoints.clear();
		let temp_snap = self.txn_temp_snapshot.take();
		let pending_waits = match after_commit {
			Some(waits) => waits.take().await,
			None => Vec::new(),
		};
		if let Err(e) = tx.commit().await {
			if let Some(snap) = temp_snap {
				self.session.temp_tables.restore(snap);
			}
			let err_pkt =
				ErrPacket::general(1180, b"HY000", format!("Got error during COMMIT: {e}"));
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(false);
		}
		for wait in pending_waits {
			if let Err(e) = wait.wait(None).await {
				let err_pkt =
					ErrPacket::general(1180, b"HY000", format!("Got error during COMMIT: {e}"));
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(false);
			}
		}
		Ok(true)
	}

	/// Whether `sql` commits the open interactive transaction before it runs, and then runs
	/// outside any transaction. Only MySQL does this, and only for its DDL statements.
	/// PostgreSQL's DDL is transactional, and a SurrealQL statement that starts with `CREATE`
	/// or `DROP` is a statement of the open transaction like any other.
	fn commits_implicitly(&self, sql: &str) -> bool {
		self.dialect == Dialect::MySql && is_ddl_statement(sql)
	}

	/// Runs and answers each of `statements`, the statements of one request, as the results of
	/// one reply: every answer but the last says more results follow, and their packets are
	/// numbered in one run. An answer that is an error is the last, and the statements after it
	/// are not run.
	async fn answer_statements_in_turn(&mut self, statements: &[&str], seq: u8) -> Result<()> {
		let mut next = seq.wrapping_add(1);
		for (index, statement) in statements.iter().enumerate() {
			self.more_results = index + 1 < statements.len();
			self.writer.hold();
			let made = Box::pin(self.handle_query(statement, next.wrapping_sub(1))).await;
			self.more_results = false;
			let packets = self.writer.take_held();
			made?;
			let failed = packets.last().is_some_and(|(_, packet)| packet.first() == Some(&0xff));
			for (_, packet) in &packets {
				self.writer.write_packet(next, packet).await?;
				next = next.wrapping_add(1);
			}
			if failed {
				break;
			}
		}
		Ok(())
	}

	async fn handle_query(&mut self, sql: &str, seq: u8) -> Result<()> {
		// Armed before any work on the statement, so a `KILL QUERY` that arrives while the
		// statement is still being read or planned cancels it instead of the one before it.
		let cancel = self.arm_cancel();
		// The gates below read the text as the server does, so an executable comment is the
		// statement it holds.
		let expanded = if self.dialect == Dialect::MySql {
			expand_executable_comments(sql)
		} else {
			Cow::Borrowed(sql)
		};
		let trimmed = expanded.trim().trim_end_matches(';').trim();

		// In MySQL text protocol (COM_QUERY), reject unbound '?' parameter placeholders fail-closed
		if trimmed.contains('?')
			&& let Ok(tokens) = surrealdb_mysql::tokenize(trimmed)
			&& tokens.iter().any(|t| matches!(t.kind, surrealdb_mysql::TokenKind::Param(_)))
		{
			let err_pkt = ErrPacket::general(
				1064,
				b"42000",
				"parameter placeholder '?' is not supported in simple queries without prepared statements",
			);
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		let rewritten;
		let mut trimmed = trimmed;
		if self.dialect == Dialect::MySql {
			match self.handle_user_request(trimmed, seq).await? {
				UserStatement::Answered | UserStatement::Failed => return Ok(()),
				UserStatement::Rewritten(sql) => {
					rewritten = sql;
					trimmed = rewritten.as_str();
				}
				UserStatement::NotOurs => {}
			}
		}
		// A client that reads several results has each statement of a request answered in turn
		// (below). To any other client a `SET` ahead of other statements is made first and answers
		// nothing unless it fails, so the statements after it run on what it set, in order, as
		// they do on MySQL.
		let reads_several_results =
			(self.client_capabilities & (CLIENT_MULTI_STATEMENTS | CLIENT_MULTI_RESULTS)) != 0;
		if self.dialect == Dialect::MySql
			&& !reads_several_results
			&& let Some((first, rest)) = split_first_statement(trimmed)
			&& first_word(first).eq_ignore_ascii_case("set")
		{
			self.writer.hold();
			let made = Box::pin(self.handle_query(first, seq)).await;
			let answer = self.writer.take_held();
			made?;
			if answer.first().is_some_and(|(_, packet)| packet.first() == Some(&0xff)) {
				for (seq, packet) in answer {
					self.writer.write_packet(seq, &packet).await?;
				}
				return Ok(());
			}
			return Box::pin(self.handle_query(rest, seq)).await;
		}
		// The statements of a request answer one after another, to a client that reads several
		// results, and the first that fails ends the request: those after it do not run, and those
		// before it keep what they did.
		if self.dialect == Dialect::MySql
			&& reads_several_results
			&& let Some(parts) = split_statements(trimmed)
			&& parts.len() > 1
		{
			return self.answer_statements_in_turn(&parts, seq).await;
		}
		let substituted = if self.dialect == Dialect::MySql {
			self.user.substitute(trimmed)
		} else {
			None
		};
		let trimmed = substituted.as_deref().unwrap_or(trimmed);
		// The gates below route on how the statement begins, which a comment in front of it does
		// not change. A statement that is not MySQL's is read as it is written.
		let head = if self.dialect == Dialect::MySql {
			statement_head(trimmed)
		} else {
			trimmed
		};

		if self.dialect == Dialect::MySql && head.is_empty() {
			let err_pkt = ErrPacket::general(1065, b"42000", "Query was empty");
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		// Handle whole-statement named-lock functions (`GET_LOCK`, `RELEASE_LOCK`, etc.)
		if self.dialect == Dialect::MySql
			&& let Some(call) = crate::locks::parse_call(head)
		{
			return self.handle_named_lock(call, &[], false, seq).await;
		}

		// Handle `KILL [CONNECTION | QUERY] <thread_id>`.
		if self.dialect == Dialect::MySql
			&& let Some(kill_op) = load_data::parse_kill(head)
		{
			return self.answer_kill(kill_op.thread_id, kill_op.query_only, seq).await;
		}

		// Handle `LOAD DATA [LOCAL] INFILE ...`.
		if self.dialect == Dialect::MySql
			&& let Some(spec) = load_data::parse_load_data(head)
		{
			return self.handle_load_data(spec, seq).await;
		}

		// Handle transaction control statements
		if let Some(op) = mysql_transaction_control(trimmed) {
			match op {
				MyTxnOp::Begin {
					read_only,
				} => {
					// In MySQL, BEGIN/START TRANSACTION implicitly commits any active transaction
					if !self.commit_open_transaction(seq).await? {
						return Ok(());
					}
					let txn_type = if read_only {
						TransactionType::Read
					} else {
						TransactionType::Write
					};
					let tx = self.open_transaction(txn_type).await?;
					self.transaction = Some(tx);
					self.txn_read_only = read_only;
					self.txn_temp_snapshot = Some(self.session.temp_tables.snapshot());
					self.savepoints.clear();
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
				MyTxnOp::Commit => {
					if !self.commit_open_transaction(seq).await? {
						return Ok(());
					}
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
				MyTxnOp::Rollback => {
					self.rollback_open_transaction().await;
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
				MyTxnOp::Savepoint(name) => {
					// In autocommit mode outside an explicit transaction, MySQL accepts
					// `SAVEPOINT` as a no-op that immediately releases without opening a
					// transaction.
					if let Some(tx) = &self.transaction {
						tx.new_statement_save_point().await.map_err(|e| anyhow::anyhow!("{e}"))?;
						self.savepoints.push(name);
					}
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
				MyTxnOp::ReleaseSavepoint(name) => {
					let pos = self.savepoints.iter().rposition(|s| s.eq_ignore_ascii_case(&name));
					let Some(idx) = pos else {
						let err_pkt = ErrPacket::general(
							1305,
							b"42000",
							format!("SAVEPOINT {name} does not exist"),
						);
						self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
						return Ok(());
					};
					if let Some(tx) = &self.transaction {
						while self.savepoints.len() > idx {
							tx.release_last_save_point()
								.await
								.map_err(|e| anyhow::anyhow!("{e}"))?;
							self.savepoints.pop();
						}
					}
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
				MyTxnOp::RollbackSavepoint(name) => {
					let pos = self.savepoints.iter().rposition(|s| s.eq_ignore_ascii_case(&name));
					let Some(idx) = pos else {
						let err_pkt = ErrPacket::general(
							1305,
							b"42000",
							format!("SAVEPOINT {name} does not exist"),
						);
						self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
						return Ok(());
					};
					if let Some(tx) = &self.transaction {
						while self.savepoints.len() > idx + 1 {
							tx.rollback_to_save_point()
								.await
								.map_err(|e| anyhow::anyhow!("{e}"))?;
							self.savepoints.pop();
						}
						tx.rollback_to_save_point().await.map_err(|e| anyhow::anyhow!("{e}"))?;
						tx.new_statement_save_point().await.map_err(|e| anyhow::anyhow!("{e}"))?;
					}
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
			}
		}

		if let Some(val) = parse_autocommit_setting(head) {
			if self.autocommit != val {
				// Turning autocommit ON implicitly commits any active transaction
				if val && !self.commit_open_transaction(seq).await? {
					return Ok(());
				}
				self.autocommit = val;
				self.sync_session_vars();
			}
			let mut ok = self.ok_packet(0, 0);
			if self.session_track_enabled() {
				let flag_str = if self.autocommit {
					"ON"
				} else {
					"OFF"
				};
				ok = ok
					.with_session_track(encode_session_track_sysvars(&[("autocommit", flag_str)]));
			}
			self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
			return Ok(());
		}

		// Handle connection configuration / variable inspection queries
		if head.eq_ignore_ascii_case("SELECT 1") {
			let mut res_seq = seq.wrapping_add(1);
			self.emit_scalar_result("1", "1", &mut res_seq).await?;
			return Ok(());
		}

		if let Some(res) = parse_mywire_set_dialect(head) {
			match res {
				Ok(dialect) => {
					if let Err(e) = self.select_dialect(dialect) {
						let err_pkt = ErrPacket::general(1045, b"28000", e.to_string());
						self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
						return Ok(());
					}
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					return Ok(());
				}
				Err(err_msg) => {
					let err_pkt = ErrPacket::general(1238, b"42000", err_msg);
					self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
					return Ok(());
				}
			}
		}

		if head.starts_with("SET ")
			|| head.starts_with("set ")
			|| (self.dialect == Dialect::MySql
				&& first_word(head).eq_ignore_ascii_case("set")
				&& split_statements(trimmed).is_none_or(|s| s.len() <= 1))
		{
			if self.dialect == Dialect::MySql
				&& let Some(err_pkt) = crate::query::system_variable_refusal(trimmed)
			{
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
			if self.dialect == Dialect::MySql
				&& let Some(set) = parse_isolation_level(head)
			{
				let answer = match self.set_isolation_level(&set).await {
					Ok(()) => self.ok_packet(0, 0).serialize(),
					Err(err_pkt) => err_pkt.serialize(),
				};
				self.writer.write_packet(seq.wrapping_add(1), &answer).await?;
				return Ok(());
			}
			if is_mysql_driver_noise_set(head) {
				let prev_fk = self.foreign_key_checks_on();
				let prev_mode = self.sql_mode_str.clone();
				if self.dialect == Dialect::MySql
					&& let Err(err_pkt) = self.keep_foreign_key_checks(head)
				{
					self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
					return Ok(());
				}
				if self.dialect == Dialect::MySql
					&& let Err(err_pkt) = self.keep_sql_mode(head).await
				{
					self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
					return Ok(());
				}
				let warnings = if self.dialect == Dialect::MySql {
					match self.check_integer_settings(head).await {
						Ok(warnings) => warnings,
						Err(err_pkt) => {
							self.writer
								.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
								.await?;
							return Ok(());
						}
					}
				} else {
					0
				};
				let mut ok = self.ok_packet(0, 0).with_warnings(warnings);
				if self.session_track_enabled() {
					let mut tracked: Vec<(&str, String)> = Vec::new();
					let new_fk = self.foreign_key_checks_on();
					if new_fk != prev_fk {
						tracked.push((
							"foreign_key_checks",
							if new_fk {
								"ON".to_owned()
							} else {
								"OFF".to_owned()
							},
						));
					}
					if self.sql_mode_str != prev_mode {
						tracked.push(("sql_mode", self.sql_mode_str.clone()));
					}
					if !tracked.is_empty() {
						let refs: Vec<(&str, &str)> =
							tracked.iter().map(|(k, v)| (*k, v.as_str())).collect();
						ok = ok.with_session_track(encode_session_track_sysvars(&refs));
					}
				}
				self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
				return Ok(());
			} else {
				let err_pkt = ErrPacket::general(
					1235,
					b"42000",
					format!("SET statement is not supported: {trimmed}"),
				);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
		}

		// Handle common introspection queries from drivers
		let lower = head.to_ascii_lowercase();
		if self.dialect == Dialect::MySql
			&& lower.trim_end_matches(';').trim_end()
				== "select policy_name from performance_schema.column_masking_policy"
		{
			// No column masking policy exists, which a dump tool asks before dumping a table.
			let descriptor = surrealdb_sqlplan::ResultDescriptor {
				columns: vec![surrealdb_sqlplan::ResultColumn {
					name: "policy_name".to_string(),
					ty: surrealdb_sqlplan::SqlType::Text,
					..surrealdb_sqlplan::ResultColumn::default()
				}],
			};
			let mut res_seq = seq.wrapping_add(1);
			let none = surrealdb_types::Value::Array(surrealdb_types::Array::new());
			self.emit_value_result(Some(&descriptor), none, &mut res_seq).await?;
			return Ok(());
		}
		if self.dialect == Dialect::MySql
			&& lower.starts_with("update")
			&& lower.contains("performance_schema")
		{
			let host = self.peer.ip().to_string();
			let requester = crate::performance_schema::Requester {
				user: &self.username,
				host: &host,
				may_update: self.session.au.is_root() && self.session.au.has_editor_role(),
			};
			if let Some(answer) = crate::performance_schema::setup_update(trimmed, &requester) {
				match answer {
					Ok(()) => {
						let ok = self.ok_packet(0, 0);
						self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
					}
					Err(err_pkt) => {
						self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
					}
				}
				return Ok(());
			}
		}
		if lower == "select database()" {
			let db_name = self.current_db.clone().unwrap_or_else(|| "test".to_string());
			let mut res_seq = seq.wrapping_add(1);
			self.emit_scalar_result("DATABASE()", &db_name, &mut res_seq).await?;
			return Ok(());
		}

		if lower == "select user()" || lower == "select current_user()" {
			let user = format!("{}@{}", self.username, self.peer.ip());
			let mut res_seq = seq.wrapping_add(1);
			self.emit_scalar_result("USER()", &user, &mut res_seq).await?;
			return Ok(());
		}

		if lower == "select version()" {
			let ver = surrealdb_sqlplan::MYSQL_SERVER_VERSION;
			let mut res_seq = seq.wrapping_add(1);
			self.emit_scalar_result("VERSION()", ver, &mut res_seq).await?;
			return Ok(());
		}

		if self.session.db.is_none() {
			if lower == "select connection_id()" {
				let val = self.connection_id.to_string();
				let mut res_seq = seq.wrapping_add(1);
				self.emit_scalar_result("CONNECTION_ID()", &val, &mut res_seq).await?;
				return Ok(());
			}
			if lower == "select last_insert_id()" {
				let val = self.last_insert_id.to_string();
				let mut res_seq = seq.wrapping_add(1);
				self.emit_scalar_result("LAST_INSERT_ID()", &val, &mut res_seq).await?;
				return Ok(());
			}
			if lower == "select row_count()" {
				let val = self.last_row_count.to_string();
				let mut res_seq = seq.wrapping_add(1);
				self.emit_scalar_result("ROW_COUNT()", &val, &mut res_seq).await?;
				self.record_select_state(1);
				return Ok(());
			}
			if lower == "select found_rows()" {
				let val = self.last_found_rows.to_string();
				let mut res_seq = seq.wrapping_add(1);
				self.emit_scalar_result("FOUND_ROWS()", &val, &mut res_seq).await?;
				self.record_select_state(1);
				return Ok(());
			}
		}

		// Handle USE <db>
		if lower.starts_with("use ")
			&& let Ok(MyStatement::Use(use_stmt)) = surrealdb_mysql::parse_statement(trimmed)
		{
			if let Err(e) = self.set_current_db(&use_stmt.database).await {
				let err_pkt = ErrPacket::general(
					1049,
					b"42000",
					format!("Unknown database '{}': {e}", use_stmt.database),
				);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
			let mut ok = self.ok_packet(0, 0);
			if self.session_track_enabled()
				&& let Some(db) = self.current_db.as_deref()
			{
				ok = ok.with_session_track(encode_session_track_schema(db));
			}
			self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
			return Ok(());
		}

		// Check dialect capability before execution
		if let Err(e) = self.check_dialect(self.dialect) {
			let err_pkt = ErrPacket::general(1045, b"28000", e.to_string());
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		// MySQL refuses a system variable it does not have as it reads the statement.
		if self.dialect == Dialect::MySql
			&& let Some(err_pkt) = crate::query::system_variable_refusal(trimmed)
		{
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		// With no database selected the engine has none to run a statement in, yet a driver reads
		// its settings, with a `SELECT` of system variables, before it selects one.
		if self.session.db.is_none()
			&& self.dialect == Dialect::MySql
			&& trimmed.contains("@@")
			&& let Some(shape) = crate::query::system_variable_answer(
				trimmed,
				self.current_db.as_deref().unwrap_or("test"),
				self.foreign_key_checks_on(),
				&self.sql_mode_str,
				self.autocommit,
				self.lock_wait_timeout(),
			) {
			let mut res_seq = seq.wrapping_add(1);
			let status = self.status_flags();
			self.emit_shape_result(&shape, &mut res_seq, status).await?;
			return Ok(());
		}

		// Parse MySQL statements once and reuse the AST for validation, description, execution,
		// and DML response framing.
		let parsed_mysql: Option<Arc<[MyStatement]>> = if self.dialect == Dialect::MySql {
			surrealdb_mysql::parse_statements_with_settings(trimmed, self.parser_settings())
				.ok()
				.map(Arc::from)
		} else {
			None
		};

		// Cross-database and namespace validation for MySQL dialect
		if self.dialect == Dialect::MySql {
			let cur_db = self.current_db.clone().unwrap_or_else(|| "test".to_string());
			let mut catalog = MemoryCatalog::new().with_database(&cur_db).deferring_schema_checks();
			if let Some(stmts) = parsed_mysql.as_deref() {
				// Statements routed to another database or spanning multiple databases are
				// validated and authorized by the datastore before execution.
				let routed = other_database_of(stmts, Some(&cur_db)).ok().flatten().is_some()
					|| is_cross_db_statement(stmts, &cur_db);
				for stmt in stmts.iter().filter(|_| !routed) {
					// ALTER TABLE, CREATE and DROP INDEX, and CREATE and DROP VIEW refuse a table
					// or view that belongs to another database.
					for parts in mysql_view_and_index_table_names(stmt) {
						if let Err(e) =
							surrealdb_sqlplan::resolve_mysql_table_name(parts, Some(&catalog))
						{
							let err_pkt = crate::error::unresolved_table(&e);
							self.writer
								.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
								.await?;
							return Ok(());
						}
					}
					match stmt {
						MyStatement::Select(select) => {
							let policy = DialectPolicy::mysql();
							if let Err(e) = bind_select(select, &catalog, &policy, None) {
								let err_pkt = ErrPacket::from(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::Insert(insert) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&insert.table.parts,
								Some(&catalog),
							) {
								let err_pkt = ErrPacket::from(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::Replace(replace) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&replace.table.parts,
								Some(&catalog),
							) {
								let err_pkt = ErrPacket::from(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::Update(update) => {
							fn check_tref(
								t: &TableRef,
								cat: &MemoryCatalog,
							) -> Result<(), surrealdb_sqlplan::PlanError> {
								match t {
									TableRef::Table {
										name,
										..
									} => {
										surrealdb_sqlplan::resolve_mysql_table_name(
											&name.parts,
											Some(cat),
										)?;
									}
									TableRef::Join {
										left,
										right,
										..
									} => {
										check_tref(left, cat)?;
										check_tref(right, cat)?;
									}
									_ => {}
								}
								Ok(())
							}
							if let Err(e) = check_tref(&update.table, &catalog) {
								let err_pkt = ErrPacket::from(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::Delete(delete) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&delete.table.parts,
								Some(&catalog),
							) {
								let err_pkt = ErrPacket::from(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::Truncate(truncate) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&truncate.table.parts,
								Some(&catalog),
							) {
								let err_pkt = ErrPacket::from(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						// A table or view of another database is created or dropped in that
						// database, which the datastore checks: the session must be allowed into it
						// and it must exist.
						MyStatement::CreateTable(_)
						| MyStatement::DropTable(_)
						| MyStatement::CreateView(_)
						| MyStatement::DropView(_) => {}
						MyStatement::CreateIndex(idx) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&idx.table.parts,
								Some(&catalog),
							) {
								let err_pkt = crate::error::unresolved_table(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::DropIndex(drop) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&drop.table.parts,
								Some(&catalog),
							) {
								let err_pkt = crate::error::unresolved_table(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						}
						MyStatement::AlterTable(alter) => {
							if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
								&alter.table.parts,
								Some(&catalog),
							) {
								let err_pkt = crate::error::unresolved_table(&e);
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
							for action in &alter.actions {
								if let AlterTableAction::RenameTable {
									new_name,
								} = action && let Err(e) =
									surrealdb_sqlplan::resolve_mysql_table_name(
										&new_name.parts,
										Some(&catalog),
									) {
									let err_pkt = crate::error::unresolved_table(&e);
									self.writer
										.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
										.await?;
									return Ok(());
								}
							}
						}
						MyStatement::Use(use_stmt) => {
							if !use_stmt.database.trim().is_empty() {
								catalog.set_database(Some(use_stmt.database.clone()));
							}
						}
						MyStatement::Explain(explain) => {
							if let MyStatement::Select(select) = &*explain.statement {
								let policy = DialectPolicy::mysql();
								if let Err(e) = bind_select(select, &catalog, &policy, None) {
									let err_pkt = ErrPacket::from(&e);
									self.writer
										.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
										.await?;
									return Ok(());
								}
							}
						}
						MyStatement::RenameTable {
							pairs,
							..
						} => {
							for (old_name, new_name) in pairs {
								for parts in [&old_name.parts, &new_name.parts] {
									if let Err(e) = surrealdb_sqlplan::resolve_mysql_table_name(
										parts,
										Some(&catalog),
									) {
										let err_pkt = crate::error::unresolved_table(&e);
										self.writer
											.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
											.await?;
										return Ok(());
									}
								}
							}
						}
						MyStatement::CreateDatabase(_)
						| MyStatement::DropDatabase(_)
						| MyStatement::CreateUser(_)
						| MyStatement::DropUser(_)
						| MyStatement::Grant(_)
						| MyStatement::Revoke(_)
						| MyStatement::LockTables(_)
						| MyStatement::UnlockTables(_)
						| MyStatement::Prepare(_)
						| MyStatement::Execute(_)
						| MyStatement::Deallocate(_)
						| MyStatement::Set(_)
						| MyStatement::Show(_)
						| MyStatement::Describe(_)
						| MyStatement::Transaction(_) => {}
					}
				}
			}
		}

		// Execute against datastore with the selected dialect.
		// Fail-closed execution: NEVER fall back to SurrealQL on error!
		let descriptor = if self.dialect == Dialect::MySql {
			if let Some(stmts) = parsed_mysql.as_deref() {
				if let Some(MyStatement::Select(select)) = stmts.first() {
					let mut rewritten_select = select.as_ref().clone();
					let _ = rewrite_mysql_select_for_describe(&mut rewritten_select, &self.session);
					let current = self.current_db.clone().unwrap_or_else(|| "test".to_string());
					let cross_db = is_cross_db_statement(stmts, &current);
					let other = if cross_db {
						None
					} else {
						other_database_rows(stmts, &current)
					};
					let catalog =
						match self.select_catalog(&rewritten_select, other.as_deref()).await {
							Ok(catalog) => catalog,
							// The request is refused as it runs, with the refusal it has.
							Err(_) if other.is_some() || cross_db => MemoryCatalog::new(),
							Err(err_pkt) => {
								self.writer
									.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
									.await?;
								return Ok(());
							}
						};
					let policy = DialectPolicy::mysql();
					bind_select(&rewritten_select, &catalog, &policy, None)
						.ok()
						.map(|bound| bound.describe(&catalog, &policy))
						.map(|descriptor| {
							name_result_columns(descriptor, &rewritten_select, trimmed)
						})
				} else {
					None
				}
			} else {
				None
			}
		} else {
			None
		};
		let descriptor = descriptor.or_else(|| self.show_descriptor(trimmed));

		match self.dialect {
			Dialect::MySql => global_metrics().record_query(SqlDialect::MySql),
			Dialect::SurrealQl | Dialect::PgSql | Dialect::Gql => {}
		}

		// A statement that commits implicitly ends any active interactive transaction first
		let implicit_commit = self.commits_implicitly(trimmed);
		if implicit_commit && !self.commit_open_transaction(seq).await? {
			return Ok(());
		}

		// When autocommit is disabled and no transaction is active, start one. A statement that
		// commits implicitly does not run in it: it commits on its own, and one whose definitions
		// fail after some were written would leave a transaction that cannot commit.
		if !self.autocommit && self.transaction.is_none() && !implicit_commit {
			self.begin_implicit_transaction().await?;
		}

		let req = match self.dialect {
			Dialect::MySql => match parsed_mysql.as_ref() {
				Some(stmts) => {
					QueryRequest::new(QuerySource::mysql_ast(Arc::clone(stmts)), &self.session)
				}
				None => QueryRequest::new(QuerySource::mysql(trimmed), &self.session),
			},
			Dialect::SurrealQl | Dialect::PgSql => return Err(not_over_mywire(self.dialect)),
			Dialect::Gql => QueryRequest::new(QuerySource::gql(trimmed), &self.session),
		}
		.with_optional_transaction(self.transaction.clone());
		if let Some(tx) = &self.transaction {
			tx.refresh_read_snapshot().await.map_err(|e| anyhow::anyhow!("{e}"))?;
		}

		// Wrap statements running inside an explicit transaction in an implicit
		// savepoint so a failing statement (e.g. a duplicate key error mid-INSERT)
		// rolls back only its own writes and leaves the transaction healthy and
		// committable, matching MySQL InnoDB statement-level atomicity.
		let implicit_sp = if !self.txn_read_only
			&& let Some(tx) = &self.transaction
		{
			tx.new_statement_save_point().await.map_err(|e| anyhow::anyhow!("{e}"))?;
			true
		} else {
			false
		};
		let req = req.with_cancel(cancel);
		let res = self.ds.run(req).await.map(|results| self.present_all(results));
		if implicit_sp && let Some(tx) = &self.transaction {
			let failed = match &res {
				Err(_) => true,
				Ok(results) => results.iter().any(|r| r.result.is_err()),
			};
			if failed {
				let _ = tx.rollback_to_save_point().await;
			} else {
				let _ = tx.release_last_save_point().await;
			}
		}
		if self.transaction.is_some() && chose_as_deadlock_victim(&res) {
			self.rollback_open_transaction().await;
		}
		if may_mutate_credentials(trimmed) {
			self.auth_cache.clear();
		}
		match res {
			Ok(results) => {
				let mut res_seq = seq.wrapping_add(1);
				if results.is_empty() {
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(res_seq, &ok.serialize()).await?;
					return Ok(());
				}

				// Check for errors first across all execution results
				for r in &results {
					if let Err(e) = &r.result {
						let err_pkt = if let Some([MyStatement::DropDatabase(_)]) =
							parsed_mysql.as_deref()
							&& let surrealdb_types::ErrorDetails::NotFound(Some(
								surrealdb_types::NotFoundError::Database {
									name,
								},
							)) = e.details()
						{
							ErrPacket::general(
								1008,
								b"HY000",
								format!("Can't drop database '{name}'; database doesn't exist"),
							)
						} else {
							ErrPacket::from(e)
						};
						self.writer.write_packet(res_seq, &err_pkt.serialize()).await?;
						return Ok(());
					}
				}

				let supports_multi = (self.client_capabilities
					& (CLIENT_MULTI_STATEMENTS | CLIENT_MULTI_RESULTS))
					!= 0;

				let schema = self.current_db.clone().unwrap_or_else(|| "test".to_string());

				if results.len() > 1 && supports_multi {
					let num_results = results.len();
					for (idx, r) in results.into_iter().enumerate() {
						let has_more = idx + 1 < num_results;
						let mut status = self.status_flags();
						if has_more {
							status |= SERVER_MORE_RESULTS_EXISTS;
						}

						if let Ok(val) = r.result {
							let shape = if idx == 0 {
								if let Some(desc) = descriptor.as_ref() {
									shape_result_with_descriptor(desc, &schema, "", val.clone())
								} else {
									shape_result(&schema, "", val.clone())
								}
							} else {
								shape_result(&schema, "", val.clone())
							};

							if shape.columns.is_empty() {
								let (aff, last_id) = extract_dml_counts(&val);
								let ok = self.ok_packet(aff, last_id).with_status_flags(status);
								self.writer.write_packet(res_seq, &ok.serialize()).await?;
								res_seq = res_seq.wrapping_add(1);
							} else {
								self.emit_shape_result(&shape, &mut res_seq, status).await?;
							}
						}
					}
					return Ok(());
				}

				// If there's a result with tabular columns (e.g. SELECT), emit that,
				// otherwise emit the last result (e.g. from DDL/DML multi-statements).
				let target = results
					.iter()
					.rev()
					.find(|r| {
						if let Ok(val) = &r.result {
							let shape = shape_result(&schema, "", val.clone());
							!shape.columns.is_empty()
						} else {
							false
						}
					})
					.or_else(|| results.last());

				if let Some(r) = target {
					if let Ok(val) = &r.result {
						// Check if single statement in MySQL dialect is DML
						let dml_info = if let Some([stmt]) = parsed_mysql.as_deref() {
							if let MyStatement::Insert(ins) = stmt {
								Some((true, false, ins.table.parts.last().cloned()))
							} else if let MyStatement::Replace(rep) = stmt {
								Some((true, false, rep.table.parts.last().cloned()))
							} else if matches!(stmt, MyStatement::Update(_)) {
								Some((false, true, None))
							} else if matches!(stmt, MyStatement::Delete(_)) {
								Some((false, false, None))
							} else {
								None
							}
						} else {
							None
						};

						if let Some((is_insert, is_update, insert_table)) = dml_info {
							let (aff, mut last_id) = extract_dml_counts(val);
							if is_insert
								&& last_id == 0 && let Some(table) = insert_table.as_deref()
								&& let Some(auto_col) = self.auto_increment_column(table).await
							{
								last_id = extract_column_u64(val, &auto_col).unwrap_or(0);
							}
							self.record_dml_state(is_insert, aff, last_id);
							let mut ok = self.ok_packet(aff, last_id);
							if is_update {
								ok = ok.with_info(format!(
									"Rows matched: {aff}  Changed: {aff}  Warnings: 0"
								));
							}
							self.writer.write_packet(res_seq, &ok.serialize()).await?;
						} else {
							let row_count = value_row_count(val);
							self.emit_value_result(descriptor.as_ref(), val.clone(), &mut res_seq)
								.await?;
							self.record_select_state(row_count);
						}
					}
				} else {
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(res_seq, &ok.serialize()).await?;
				}
				Ok(())
			}
			Err(err) => {
				let err_pkt = ErrPacket::from(&err);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				Ok(())
			}
		}
	}

	async fn emit_shape_result(
		&mut self,
		shape: &ResultShape,
		seq: &mut u8,
		status_flags: u16,
	) -> Result<()> {
		if shape.columns.is_empty() {
			let ok = self.ok_packet(0, 0).with_status_flags(status_flags);
			self.writer.write_packet(*seq, &ok.serialize()).await?;
			*seq = seq.wrapping_add(1);
			return Ok(());
		}

		// 1. Column count packet
		let mut count_buf = Vec::new();
		write_lenenc_int(&mut count_buf, shape.columns.len() as u64);
		self.writer.write_packet(*seq, &count_buf).await?;
		*seq = seq.wrapping_add(1);

		// 2. Column definitions
		for col in &shape.columns {
			self.writer.write_packet(*seq, &col.serialize()).await?;
			*seq = seq.wrapping_add(1);
		}

		// 3. Intermediate EOF packet (only if EOF not deprecated)
		if !self.deprecate_eof() {
			let eof = EofPacket::default().with_status_flags(status_flags);
			self.writer.write_packet(*seq, &eof.serialize()).await?;
			*seq = seq.wrapping_add(1);
		}

		// 4. Rows
		for (index, row) in shape.rows.iter().enumerate() {
			let raw_row = shape.raw_rows.get(index).map_or(&[][..], Vec::as_slice);
			let row_buf = encode_shape_text_row(&shape.columns, row, raw_row);
			self.writer.write_packet(*seq, &row_buf).await?;
			*seq = seq.wrapping_add(1);
		}

		// 5. Final terminating packet (OK starting with 0xfe if deprecated, else legacy EOF)
		if self.deprecate_eof() {
			let ok = OkPacket::new(0, 0).with_status_flags(status_flags);
			self.writer.write_packet(*seq, &ok.serialize_eof_ok()).await?;
		} else {
			let eof = EofPacket::default().with_status_flags(status_flags);
			self.writer.write_packet(*seq, &eof.serialize()).await?;
		}
		*seq = seq.wrapping_add(1);

		Ok(())
	}

	async fn emit_scalar_result_with_status(
		&mut self,
		col_name: &str,
		val: &str,
		seq: &mut u8,
		status_flags: u16,
	) -> Result<()> {
		let schema = self.current_db.as_deref().unwrap_or("test");
		let col = ColumnDefinition41::new(schema, "", col_name, MYSQL_TYPE_VAR_STRING);

		// 1. Column count packet
		let mut count_buf = Vec::new();
		write_lenenc_int(&mut count_buf, 1);
		self.writer.write_packet(*seq, &count_buf).await?;
		*seq = seq.wrapping_add(1);

		// 2. Column definition packet
		self.writer.write_packet(*seq, &col.serialize()).await?;
		*seq = seq.wrapping_add(1);

		// 3. Intermediate EOF packet separating columns and rows (only if EOF not deprecated)
		if !self.deprecate_eof() {
			let eof = EofPacket::default().with_status_flags(status_flags);
			self.writer.write_packet(*seq, &eof.serialize()).await?;
			*seq = seq.wrapping_add(1);
		}

		// 4. Text row packet
		let row_buf = encode_text_row(&[Some(val.to_string())]);
		self.writer.write_packet(*seq, &row_buf).await?;
		*seq = seq.wrapping_add(1);

		// 5. Final terminating packet
		if self.deprecate_eof() {
			let ok = OkPacket::new(0, 0).with_status_flags(status_flags);
			self.writer.write_packet(*seq, &ok.serialize_eof_ok()).await?;
		} else {
			let eof = EofPacket::default().with_status_flags(status_flags);
			self.writer.write_packet(*seq, &eof.serialize()).await?;
		}
		*seq = seq.wrapping_add(1);

		Ok(())
	}

	async fn emit_scalar_result(&mut self, col_name: &str, val: &str, seq: &mut u8) -> Result<()> {
		let status = self.status_flags();
		self.emit_scalar_result_with_status(col_name, val, seq, status).await
	}

	async fn emit_value_result_with_status(
		&mut self,
		descriptor: Option<&surrealdb_sqlplan::ResultDescriptor>,
		val: surrealdb_types::Value,
		seq: &mut u8,
		status_flags: u16,
	) -> Result<()> {
		let schema = self.current_db.as_deref().unwrap_or("test");
		let shape = if let Some(desc) = descriptor {
			shape_result_with_descriptor(desc, schema, "", val)
		} else {
			shape_result(schema, "", val)
		};

		self.emit_shape_result(&shape, seq, status_flags).await
	}

	async fn emit_value_result(
		&mut self,
		descriptor: Option<&surrealdb_sqlplan::ResultDescriptor>,
		val: surrealdb_types::Value,
		seq: &mut u8,
	) -> Result<()> {
		let status = self.status_flags();
		self.emit_value_result_with_status(descriptor, val, seq, status).await
	}

	async fn emit_binary_shape_result(
		&mut self,
		shape: &ResultShape,
		seq: &mut u8,
		status_flags: u16,
	) -> Result<()> {
		if shape.columns.is_empty() {
			let ok = self.ok_packet(0, 0).with_status_flags(status_flags);
			self.writer.write_packet(*seq, &ok.serialize()).await?;
			*seq = seq.wrapping_add(1);
			return Ok(());
		}

		// 1. Column count packet
		let mut count_buf = Vec::new();
		write_lenenc_int(&mut count_buf, shape.columns.len() as u64);
		self.writer.write_packet(*seq, &count_buf).await?;
		*seq = seq.wrapping_add(1);

		// 2. Column definitions
		for col in &shape.columns {
			self.writer.write_packet(*seq, &col.serialize()).await?;
			*seq = seq.wrapping_add(1);
		}

		// 3. Intermediate EOF packet (only if EOF not deprecated)
		if !self.deprecate_eof() {
			let eof = EofPacket::default().with_status_flags(status_flags);
			self.writer.write_packet(*seq, &eof.serialize()).await?;
			*seq = seq.wrapping_add(1);
		}

		// 4. Binary Rows
		for raw_row in &shape.raw_rows {
			let row_buf = serialize_binary_row(&shape.columns, raw_row);
			self.writer.write_packet(*seq, &row_buf).await?;
			*seq = seq.wrapping_add(1);
		}

		// 5. Final terminating packet
		if self.deprecate_eof() {
			let ok = OkPacket::new(0, 0).with_status_flags(status_flags);
			self.writer.write_packet(*seq, &ok.serialize_eof_ok()).await?;
		} else {
			let eof = EofPacket::default().with_status_flags(status_flags);
			self.writer.write_packet(*seq, &eof.serialize()).await?;
		}
		*seq = seq.wrapping_add(1);

		Ok(())
	}

	async fn emit_binary_value_result_with_status(
		&mut self,
		descriptor: Option<&surrealdb_sqlplan::ResultDescriptor>,
		val: surrealdb_types::Value,
		seq: &mut u8,
		status_flags: u16,
	) -> Result<()> {
		let schema = self.current_db.as_deref().unwrap_or("test");
		let shape = if let Some(desc) = descriptor {
			shape_result_with_descriptor(desc, schema, "", val)
		} else {
			shape_result(schema, "", val)
		};

		self.emit_binary_shape_result(&shape, seq, status_flags).await
	}

	async fn emit_binary_value_result(
		&mut self,
		descriptor: Option<&surrealdb_sqlplan::ResultDescriptor>,
		val: surrealdb_types::Value,
		seq: &mut u8,
	) -> Result<()> {
		let status = self.status_flags();
		self.emit_binary_value_result_with_status(descriptor, val, seq, status).await
	}

	/// The catalog a SELECT is bound against to describe its result, or the packet that refuses
	/// the request: the tables of the current database the session may see, with the columns
	/// they declare.
	///
	/// A SELECT over the tables of `other`, a database that is not the connection's own, is
	/// described by the tables of that database instead.
	async fn select_catalog(
		&self,
		select: &SelectStmt,
		other: Option<&str>,
	) -> std::result::Result<MemoryCatalog, ErrPacket> {
		if let Some(other) = other {
			return self
				.ds
				.mysql_catalog_in(&self.session, self.transaction.as_ref(), select, other)
				.await
				.map_err(|err| ErrPacket::general(1064, b"42000", err.to_string()));
		}
		let mut catalog = self
			.ds
			.mysql_catalog(&self.session, self.transaction.as_ref(), select)
			.await
			.map_err(|err| ErrPacket::general(1064, b"42000", err.to_string()))?;
		if catalog.current_database().is_none() {
			catalog
				.set_database(Some(self.current_db.clone().unwrap_or_else(|| "test".to_string())));
		}
		Ok(catalog)
	}

	async fn handle_stmt_prepare(&mut self, data: &[u8], seq: u8) -> Result<()> {
		let query_str = String::from_utf8_lossy(data);
		let trimmed = query_str.trim().trim_end_matches(';').trim();

		let param_count = if let Ok(tokens) = surrealdb_mysql::tokenize(trimmed) {
			tokens.iter().filter(|t| matches!(t.kind, surrealdb_mysql::TokenKind::Param(_))).count()
				as u16
		} else {
			0
		};

		if self.dialect == Dialect::MySql
			&& let Some(err_pkt) = crate::query::system_variable_refusal(trimmed)
		{
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		let parsed_stmts: Option<Arc<[MyStatement]>> = if self.dialect == Dialect::MySql {
			surrealdb_mysql::parse_statements_with_settings(trimmed, self.parser_settings())
				.ok()
				.map(Arc::from)
		} else {
			None
		};
		let descriptor = if self.dialect == Dialect::MySql {
			if let Some(call) = crate::locks::parse_call(trimmed) {
				Some(surrealdb_sqlplan::ResultDescriptor {
					columns: vec![surrealdb_sqlplan::ResultColumn {
						name: call.column,
						ty: surrealdb_sqlplan::SqlType::Int8,
						..surrealdb_sqlplan::ResultColumn::default()
					}],
				})
			} else if let Some(stmts) = parsed_stmts.as_deref() {
				if let Some(MyStatement::Select(select)) = stmts.first() {
					let mut rewritten_select = select.as_ref().clone();
					let _ = rewrite_mysql_select_for_describe(&mut rewritten_select, &self.session);
					let catalog = match self.select_catalog(&rewritten_select, None).await {
						Ok(catalog) => catalog,
						Err(err_pkt) => {
							self.writer
								.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
								.await?;
							return Ok(());
						}
					};
					let policy = DialectPolicy::mysql();
					bind_select(&rewritten_select, &catalog, &policy, None)
						.ok()
						.and_then(|bound| bound.describe_static(&catalog, &policy))
						.map(|descriptor| {
							name_result_columns(descriptor, &rewritten_select, trimmed)
						})
				} else {
					None
				}
			} else {
				None
			}
		} else {
			None
		};
		let descriptor = descriptor.or_else(|| self.show_descriptor(trimmed));

		let schema = self.current_db.clone().unwrap_or_else(|| "test".to_string());
		// The columns are shaped exactly as an execution shapes them, so that what a client reads
		// at prepare time is what the result set it executes announces.
		let column_defs: Vec<ColumnDefinition41> = if let Some(desc) = descriptor {
			crate::typing::shape_result_with_descriptor(
				&desc,
				&schema,
				"",
				surrealdb_types::Value::Array(surrealdb_types::Array::new()),
			)
			.columns
		} else {
			Vec::new()
		};

		let stmt_id = self.next_statement_id;
		self.next_statement_id = if self.next_statement_id == u32::MAX {
			1
		} else {
			self.next_statement_id + 1
		};

		let stmt = PreparedStatement {
			id: stmt_id,
			query: trimmed.to_string(),
			param_count,
			param_types: Vec::new(),
			column_defs: column_defs.clone(),
			long_data: HashMap::new(),
			long_data_overflow: false,
			parsed: parsed_stmts.map(|stmts| (self.sql_mode_str.clone(), stmts)),
			cursor: None,
		};
		self.prepared_statements.insert(stmt_id, stmt);

		let mut res_seq = seq.wrapping_add(1);
		let ok_pkt = StmtPrepareOk::new(stmt_id, column_defs.len() as u16, param_count);
		self.writer.write_packet(res_seq, &ok_pkt.serialize()).await?;
		res_seq = res_seq.wrapping_add(1);

		if param_count > 0 {
			for _ in 0..param_count {
				let p_def = ColumnDefinition41::param("?");
				self.writer.write_packet(res_seq, &p_def.serialize()).await?;
				res_seq = res_seq.wrapping_add(1);
			}
			if !self.deprecate_eof() {
				let eof = EofPacket::default().with_status_flags(self.status_flags());
				self.writer.write_packet(res_seq, &eof.serialize()).await?;
				res_seq = res_seq.wrapping_add(1);
			}
		}

		if !column_defs.is_empty() {
			for col in &column_defs {
				self.writer.write_packet(res_seq, &col.serialize()).await?;
				res_seq = res_seq.wrapping_add(1);
			}
			if !self.deprecate_eof() {
				let eof = EofPacket::default().with_status_flags(self.status_flags());
				self.writer.write_packet(res_seq, &eof.serialize()).await?;
				let _ = res_seq.wrapping_add(1);
			}
		}

		Ok(())
	}

	async fn handle_stmt_send_long_data(&mut self, data: &[u8]) -> Result<()> {
		if data.len() < 6 {
			return Ok(());
		}
		let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
		let param_id = u16::from_le_bytes([data[4], data[5]]);
		let chunk = &data[6..];

		// The command has no response, so an overrun is recorded on the statement and reported
		// by its next execution, as MySQL does.
		let held: usize = self
			.prepared_statements
			.values()
			.flat_map(|stmt| stmt.long_data.values())
			.map(Vec::len)
			.sum();
		if let Some(stmt) = self.prepared_statements.get_mut(&stmt_id) {
			if stmt.long_data_overflow {
				return Ok(());
			}
			if held.saturating_add(chunk.len()) > MAX_LONG_DATA_BYTES {
				stmt.long_data.clear();
				stmt.long_data_overflow = true;
				return Ok(());
			}
			stmt.long_data.entry(param_id).or_default().extend_from_slice(chunk);
		}
		Ok(())
	}

	async fn handle_stmt_reset(&mut self, data: &[u8], seq: u8) -> Result<()> {
		if data.len() < 4 {
			let err = ErrPacket::general(1064, b"42000", "Malformed COM_STMT_RESET payload");
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}
		let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
		if let Some(stmt) = self.prepared_statements.get_mut(&stmt_id) {
			stmt.long_data.clear();
			stmt.long_data_overflow = false;
			stmt.cursor = None;
			let ok = self.ok_packet(0, 0);
			self.writer.write_packet(seq.wrapping_add(1), &ok.serialize()).await?;
		} else {
			let err = ErrPacket::general(
				1243,
				b"HY000",
				format!(
					"Unknown prepared statement handler ({stmt_id}) given to mysqld_stmt_reset"
				),
			);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
		}
		Ok(())
	}

	async fn handle_stmt_close(&mut self, data: &[u8]) -> Result<()> {
		if data.len() >= 4 {
			let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
			self.prepared_statements.remove(&stmt_id);
		}
		Ok(())
	}

	async fn handle_stmt_fetch(&mut self, data: &[u8], seq: u8) -> Result<()> {
		if data.len() < 8 {
			let err = ErrPacket::general(1064, b"42000", "Malformed COM_STMT_FETCH payload");
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}
		let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
		let num_rows = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
		let Some(stmt) = self.prepared_statements.get_mut(&stmt_id) else {
			let err = ErrPacket::general(
				1243,
				b"HY000",
				format!(
					"Unknown prepared statement handler ({stmt_id}) given to mysqld_stmt_fetch"
				),
			);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		};
		let Some(cursor) = stmt.cursor.as_mut() else {
			let err = ErrPacket::general(
				1323,
				b"HY000",
				format!("Cursor not open for prepared statement ({stmt_id})"),
			);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		};
		let mut batch = Vec::with_capacity(num_rows.min(cursor.rows.len()));
		for _ in 0..num_rows {
			let Some(row_buf) = cursor.pop() else {
				break;
			};
			batch.push(row_buf);
		}
		let exhausted = cursor.rows.is_empty();
		if exhausted {
			stmt.cursor = None;
		}
		let mut res_seq = seq.wrapping_add(1);
		for row_buf in batch {
			self.writer.write_packet(res_seq, &row_buf).await?;
			res_seq = res_seq.wrapping_add(1);
		}
		let mut status = self.status_flags();
		if exhausted {
			status |= SERVER_STATUS_LAST_ROW_SENT;
		} else {
			status |= SERVER_STATUS_CURSOR_EXISTS;
		}
		if self.deprecate_eof() {
			let ok = OkPacket::new(0, 0).with_status_flags(status);
			self.writer.write_packet(res_seq, &ok.serialize_eof_ok()).await?;
		} else {
			let eof = EofPacket::default().with_status_flags(status);
			self.writer.write_packet(res_seq, &eof.serialize()).await?;
		}
		Ok(())
	}

	async fn handle_stmt_execute(&mut self, data: &[u8], seq: u8) -> Result<()> {
		if data.len() < 9 {
			let err_pkt = ErrPacket::general(1064, b"42000", "Malformed COM_STMT_EXECUTE packet");
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
		let flags = data[4];
		let use_cursor = (flags & CURSOR_TYPE_READ_ONLY) != 0;
		let _ = u32::from_le_bytes([data[5], data[6], data[7], data[8]]);

		let (query, param_count, cached_stmts) = match self.prepared_statements.get_mut(&stmt_id) {
			Some(stmt) if stmt.long_data_overflow => {
				stmt.long_data.clear();
				let err_pkt = ErrPacket::general(
					1105,
					b"HY000",
					"Parameter of prepared statement which is set through mysql_send_long_data() is longer than 'max_allowed_packet' bytes",
				);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
			Some(stmt) => {
				let cached = stmt
					.parsed
					.as_ref()
					.filter(|(mode, _)| mode == &self.sql_mode_str)
					.map(|(_, stmts)| Arc::clone(stmts));
				(stmt.query.clone(), stmt.param_count, cached)
			}
			None => {
				let err_pkt = ErrPacket::general(
					1243,
					b"HY000",
					format!(
						"Unknown prepared statement handler ({stmt_id}) given to mysqld_stmt_execute"
					),
				);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
		};

		let mut cursor = &data[9..];
		let mut params = Vec::with_capacity(param_count as usize);

		if param_count > 0 {
			let null_bitmap_len = (param_count as usize).div_ceil(8);
			if cursor.len() < null_bitmap_len {
				let err_pkt =
					ErrPacket::general(1064, b"42000", "Malformed null bitmap in COM_STMT_EXECUTE");
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
			let null_bitmap = &cursor[..null_bitmap_len];
			cursor = &cursor[null_bitmap_len..];

			if cursor.is_empty() {
				let err_pkt = ErrPacket::general(
					1064,
					b"42000",
					"Missing new_params_bound_flag in COM_STMT_EXECUTE",
				);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
			let new_params_bound = cursor[0];
			cursor = &cursor[1..];

			if new_params_bound == 1 {
				let types_len = (param_count as usize) * 2;
				if cursor.len() < types_len {
					let err_pkt = ErrPacket::general(
						1064,
						b"42000",
						"Malformed param types in COM_STMT_EXECUTE",
					);
					self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
					return Ok(());
				}
				let mut types = Vec::with_capacity(param_count as usize);
				for _ in 0..param_count {
					let ty = cursor[0];
					let fl = cursor[1];
					cursor = &cursor[2..];
					types.push((ty, fl));
				}
				if let Some(stmt) = self.prepared_statements.get_mut(&stmt_id) {
					stmt.param_types = types;
				}
			}

			let stmt = match self.prepared_statements.get_mut(&stmt_id) {
				Some(stmt) => stmt,
				None => unreachable!(),
			};

			for i in 0..param_count as usize {
				let is_null = (null_bitmap[i / 8] & (1 << (i % 8))) != 0;
				if is_null {
					params.push(surrealdb_types::Value::Null);
				} else if let Some(long_bytes) = stmt.long_data.remove(&(i as u16)) {
					let ty = stmt.param_types.get(i).map_or(MYSQL_TYPE_VAR_STRING, |(ty, _)| *ty);
					match decode_string_param(&long_bytes, ty) {
						Ok(val) => params.push(val),
						Err(e) => {
							let err_pkt = ErrPacket::general(
								1064,
								b"42000",
								format!("Failed to decode parameter {i}: {e}"),
							);
							self.writer
								.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
								.await?;
							return Ok(());
						}
					}
				} else {
					let (ty, fl) =
						stmt.param_types.get(i).copied().unwrap_or((MYSQL_TYPE_VAR_STRING, 0));
					let unsigned = (fl & 0x80) != 0;
					match decode_binary_param(&mut cursor, ty, unsigned) {
						Ok(val) => params.push(val),
						Err(e) => {
							let err_pkt = ErrPacket::general(
								1064,
								b"42000",
								format!("Failed to decode parameter {i}: {e}"),
							);
							self.writer
								.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
								.await?;
							return Ok(());
						}
					}
				}
			}
		}

		let mut vars = surrealdb_types::Variables::new();
		for (idx, val) in params.iter().enumerate() {
			let param_num = idx + 1;
			let var_name = surrealdb_types::positional_param_name(param_num);
			vars.insert(var_name, val.clone());
			vars.insert(format!("param_{param_num}"), val.clone());
		}

		if self.dialect == Dialect::MySql
			&& let Some(call) = crate::locks::parse_call(&query)
		{
			return self.handle_named_lock(call, &params, true, seq).await;
		}

		self.execute_prepared_query(stmt_id, use_cursor, &query, cached_stmts, vars, seq).await
	}

	async fn handle_named_lock(
		&mut self,
		call: NamedLockCall,
		params: &[surrealdb_types::Value],
		binary: bool,
		seq: u8,
	) -> Result<()> {
		if let Err(e) = self.check_dialect(self.dialect) {
			let err_pkt = ErrPacket::general(1045, b"28000", e.to_string());
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}
		let conn_id = self.named_locks.connection_id();
		let locks = self.named_locks.locks();
		let scope = crate::locks::lock_scope(self.session.ns.as_deref());
		let answer: std::result::Result<Option<i64>, ErrPacket> = match call.op {
			NamedLockOp::GetLock => match call.resolve_name(params) {
				Err(err) => Err(err),
				Ok(None) => Ok(None),
				Ok(Some(name)) => match call.resolve_timeout(params) {
					Err(err) => Err(err),
					Ok(timeout) => {
						let shutdown = self.shutdown.clone();
						let abort = async move {
							shutdown.cancelled().await;
						};
						locks.get_lock_scoped(conn_id, &scope, &name, timeout, abort).await
					}
				},
			},
			NamedLockOp::ReleaseLock => match call.resolve_name(params) {
				Err(err) => Err(err),
				Ok(None) => Ok(None),
				Ok(Some(name)) => locks.release_lock_scoped(conn_id, &scope, &name).await,
			},
			NamedLockOp::IsFreeLock => match call.resolve_name(params) {
				Err(err) => Err(err),
				Ok(None) => Ok(None),
				Ok(Some(name)) => locks.is_free_lock_scoped(&scope, &name).await.map(Some),
			},
			NamedLockOp::IsUsedLock => match call.resolve_name(params) {
				Err(err) => Err(err),
				Ok(None) => Ok(None),
				Ok(Some(name)) => locks.is_used_lock_scoped(&scope, &name).await,
			},
			NamedLockOp::ReleaseAllLocks => Ok(Some(locks.release_all_locks(conn_id).await)),
		};
		let result_val = match answer {
			Ok(Some(n)) => surrealdb_types::Value::Number(surrealdb_types::Number::Int(n)),
			Ok(None) => surrealdb_types::Value::Null,
			Err(err_pkt) => {
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				return Ok(());
			}
		};
		let descriptor = surrealdb_sqlplan::ResultDescriptor {
			columns: vec![surrealdb_sqlplan::ResultColumn {
				name: call.column.clone(),
				ty: surrealdb_sqlplan::SqlType::Int8,
				..surrealdb_sqlplan::ResultColumn::default()
			}],
		};
		let mut row = surrealdb_types::Object::new();
		row.insert(call.column, result_val);
		let rows = surrealdb_types::Value::Array(surrealdb_types::Array::from(vec![
			surrealdb_types::Value::Object(row),
		]));
		let mut res_seq = seq.wrapping_add(1);
		if binary {
			self.emit_binary_value_result(Some(&descriptor), rows, &mut res_seq).await?;
		} else {
			self.emit_value_result(Some(&descriptor), rows, &mut res_seq).await?;
		}
		self.record_select_state(1);
		Ok(())
	}

	async fn execute_prepared_query(
		&mut self,
		stmt_id: u32,
		use_cursor: bool,
		trimmed: &str,
		cached_stmts: Option<Arc<[MyStatement]>>,
		vars: surrealdb_types::Variables,
		seq: u8,
	) -> Result<()> {
		// Armed before any work on the statement, as in `handle_query`.
		let cancel = self.arm_cancel();
		if let Err(e) = self.check_dialect(self.dialect) {
			let err_pkt = ErrPacket::general(1045, b"28000", e.to_string());
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		if self.dialect == Dialect::MySql
			&& let Some(set) = parse_isolation_level(trimmed)
		{
			let answer = match self.set_isolation_level(&set).await {
				Ok(()) => self.ok_packet(0, 0).serialize(),
				Err(err_pkt) => err_pkt.serialize(),
			};
			self.writer.write_packet(seq.wrapping_add(1), &answer).await?;
			return Ok(());
		}

		// A `SET` of the session's settings with no parameter is made as a text query makes it,
		// so the session keeps what it sets; its OK packet answers the execution as well.
		if self.dialect == Dialect::MySql && vars.is_empty() && is_mysql_driver_noise_set(trimmed) {
			return Box::pin(self.handle_query(trimmed, seq)).await;
		}

		let parsed_mysql: Option<Arc<[MyStatement]>> = if self.dialect == Dialect::MySql {
			cached_stmts.or_else(|| {
				surrealdb_mysql::parse_statements_with_settings(trimmed, self.parser_settings())
					.ok()
					.map(Arc::from)
			})
		} else {
			None
		};

		let descriptor = if self.dialect == Dialect::MySql {
			if let Some(stmts) = parsed_mysql.as_deref() {
				if let Some(MyStatement::Select(select)) = stmts.first() {
					let mut rewritten_select = select.as_ref().clone();
					let _ = rewrite_mysql_select_for_describe(&mut rewritten_select, &self.session);
					let catalog = match self.select_catalog(&rewritten_select, None).await {
						Ok(catalog) => catalog,
						Err(err_pkt) => {
							self.writer
								.write_packet(seq.wrapping_add(1), &err_pkt.serialize())
								.await?;
							return Ok(());
						}
					};
					let policy = DialectPolicy::mysql();
					bind_select(&rewritten_select, &catalog, &policy, None)
						.ok()
						.map(|bound| bound.describe(&catalog, &policy))
						.map(|descriptor| {
							name_result_columns(descriptor, &rewritten_select, trimmed)
						})
				} else {
					None
				}
			} else {
				None
			}
		} else {
			None
		};
		let descriptor = descriptor.or_else(|| self.show_descriptor(trimmed));

		if self.dialect == Dialect::MySql
			&& let Some(e) =
				truncate_scope_error(trimmed, self.current_db.as_deref().unwrap_or("test"))
		{
			let err_pkt = crate::error::unresolved_table(&e);
			self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
			return Ok(());
		}

		match self.dialect {
			Dialect::MySql => global_metrics().record_query(SqlDialect::MySql),
			Dialect::SurrealQl | Dialect::PgSql | Dialect::Gql => {}
		}

		let implicit_commit = self.commits_implicitly(trimmed);
		if implicit_commit && !self.commit_open_transaction(seq).await? {
			return Ok(());
		}

		if !self.autocommit && self.transaction.is_none() && !implicit_commit {
			self.begin_implicit_transaction().await?;
		}

		let req = match self.dialect {
			Dialect::MySql => match parsed_mysql.as_ref() {
				Some(stmts) => {
					QueryRequest::new(QuerySource::mysql_ast(Arc::clone(stmts)), &self.session)
				}
				None => QueryRequest::new(QuerySource::mysql(trimmed), &self.session),
			},
			Dialect::SurrealQl | Dialect::PgSql => return Err(not_over_mywire(self.dialect)),
			Dialect::Gql => QueryRequest::new(QuerySource::gql(trimmed), &self.session),
		}
		.with_variables(Some(vars))
		.with_optional_transaction(self.transaction.clone());

		if let Some(tx) = &self.transaction {
			tx.refresh_read_snapshot().await.map_err(|e| anyhow::anyhow!("{e}"))?;
		}

		// Wrap statements running inside an explicit transaction in an implicit
		// savepoint so a failing statement (e.g. a duplicate key error mid-INSERT)
		// rolls back only its own writes and leaves the transaction healthy and
		// committable, matching MySQL InnoDB statement-level atomicity.
		let implicit_sp = if !self.txn_read_only
			&& let Some(tx) = &self.transaction
		{
			tx.new_statement_save_point().await.map_err(|e| anyhow::anyhow!("{e}"))?;
			true
		} else {
			false
		};
		let req = req.with_cancel(cancel);
		let res = self.ds.run(req).await.map(|results| self.present_all(results));
		if implicit_sp && let Some(tx) = &self.transaction {
			let failed = match &res {
				Err(_) => true,
				Ok(results) => results.iter().any(|r| r.result.is_err()),
			};
			if failed {
				let _ = tx.rollback_to_save_point().await;
			} else {
				let _ = tx.release_last_save_point().await;
			}
		}
		if self.transaction.is_some() && chose_as_deadlock_victim(&res) {
			self.rollback_open_transaction().await;
		}
		if may_mutate_credentials(trimmed) {
			self.auth_cache.clear();
		}
		match res {
			Ok(results) => {
				let mut res_seq = seq.wrapping_add(1);
				if results.is_empty() {
					let ok = self.ok_packet(0, 0);
					self.writer.write_packet(res_seq, &ok.serialize()).await?;
					return Ok(());
				}

				for r in &results {
					if let Err(e) = &r.result {
						let err_pkt = ErrPacket::from(e);
						self.writer.write_packet(res_seq, &err_pkt.serialize()).await?;
						return Ok(());
					}
				}

				let schema = self.current_db.clone().unwrap_or_else(|| "test".to_string());
				let target = results
					.iter()
					.rev()
					.find(|r| {
						if let Ok(val) = &r.result {
							let shape = shape_result(&schema, "", val.clone());
							!shape.columns.is_empty()
						} else {
							false
						}
					})
					.or_else(|| results.last());

				if let Some(r) = target
					&& let Ok(val) = &r.result
				{
					let dml_info = if let Some([stmt]) = parsed_mysql.as_deref() {
						if let MyStatement::Insert(ins) = stmt {
							Some((true, false, ins.table.parts.last().cloned()))
						} else if let MyStatement::Replace(rep) = stmt {
							Some((true, false, rep.table.parts.last().cloned()))
						} else if matches!(stmt, MyStatement::Update(_)) {
							Some((false, true, None))
						} else if matches!(stmt, MyStatement::Delete(_)) {
							Some((false, false, None))
						} else {
							None
						}
					} else {
						None
					};

					if let Some((is_insert, is_update, insert_table)) = dml_info {
						let (aff, mut last_id) = extract_dml_counts(val);
						if is_insert
							&& last_id == 0 && let Some(table) = insert_table.as_deref()
							&& let Some(auto_col) = self.auto_increment_column(table).await
						{
							last_id = extract_column_u64(val, &auto_col).unwrap_or(0);
						}
						self.record_dml_state(is_insert, aff, last_id);
						let mut ok = self.ok_packet(aff, last_id);
						if is_update {
							ok = ok.with_info(format!(
								"Rows matched: {aff}  Changed: {aff}  Warnings: 0"
							));
						}
						self.writer.write_packet(res_seq, &ok.serialize()).await?;
					} else if use_cursor {
						let schema = self.current_db.as_deref().unwrap_or("test");
						let shape = if let Some(desc) = descriptor.as_ref() {
							shape_result_with_descriptor(desc, schema, "", val.clone())
						} else {
							shape_result(schema, "", val.clone())
						};
						let row_count = shape.raw_rows.len() as u64;
						if shape.columns.is_empty() {
							let ok = self.ok_packet(0, 0);
							self.writer.write_packet(res_seq, &ok.serialize()).await?;
						} else {
							// The statement's earlier cursor closes; the new one may hold what the
							// connection's other cursors leave of `MAX_CURSOR_BYTES`.
							if let Some(stmt) = self.prepared_statements.get_mut(&stmt_id) {
								stmt.cursor = None;
							}
							let held: usize = self
								.prepared_statements
								.values()
								.filter_map(|stmt| stmt.cursor.as_ref().map(|c| c.bytes))
								.sum();
							let budget = MAX_CURSOR_BYTES.saturating_sub(held);
							let mut encoded = CursorRows::default();
							for raw_row in &shape.raw_rows {
								encoded.push(serialize_binary_row(&shape.columns, raw_row));
								if encoded.bytes > budget {
									break;
								}
							}
							if encoded.bytes > budget {
								let err = ErrPacket::general(
									1041,
									b"HY000",
									format!(
										"Out of memory; the open cursors of this connection would hold more than {MAX_CURSOR_BYTES} bytes"
									),
								);
								self.writer.write_packet(res_seq, &err.serialize()).await?;
								return Ok(());
							}
							if let Some(stmt) = self.prepared_statements.get_mut(&stmt_id) {
								stmt.cursor = Some(encoded);
							}
							let mut count_buf = Vec::new();
							write_lenenc_int(&mut count_buf, shape.columns.len() as u64);
							self.writer.write_packet(res_seq, &count_buf).await?;
							res_seq = res_seq.wrapping_add(1);
							for col in &shape.columns {
								self.writer.write_packet(res_seq, &col.serialize()).await?;
								res_seq = res_seq.wrapping_add(1);
							}
							let status = self.status_flags() | SERVER_STATUS_CURSOR_EXISTS;
							if self.deprecate_eof() {
								let ok = OkPacket::new(0, 0).with_status_flags(status);
								self.writer.write_packet(res_seq, &ok.serialize_eof_ok()).await?;
							} else {
								let eof = EofPacket::default().with_status_flags(status);
								self.writer.write_packet(res_seq, &eof.serialize()).await?;
							}
						}
						self.record_select_state(row_count);
					} else {
						let row_count = value_row_count(val);
						self.emit_binary_value_result(
							descriptor.as_ref(),
							val.clone(),
							&mut res_seq,
						)
						.await?;
						self.record_select_state(row_count);
					}
				}
				Ok(())
			}
			Err(err) => {
				let err_pkt = ErrPacket::from(&err);
				self.writer.write_packet(seq.wrapping_add(1), &err_pkt.serialize()).await?;
				Ok(())
			}
		}
	}

	/// Handle `COM_CHANGE_USER` (`0x11`): re-authenticate as a new user, reset connection state,
	/// and switch database if requested. Returns `Ok(false)` when authentication fails and the
	/// connection must close.
	async fn handle_change_user(&mut self, data: &[u8], seq: u8) -> Result<bool> {
		let mut cursor = data;
		let username =
			read_null_terminated_str(&mut cursor).map(|s| s.to_owned()).unwrap_or_default();
		let auth_response = if (self.client_capabilities & CLIENT_SECURE_CONNECTION) != 0 {
			if let Some(&len) = cursor.first() {
				cursor = &cursor[1..];
				let len = (len as usize).min(cursor.len());
				let bytes = cursor[..len].to_vec();
				cursor = &cursor[len..];
				bytes
			} else {
				Vec::new()
			}
		} else {
			read_null_terminated_bytes(&mut cursor).unwrap_or(&[]).to_vec()
		};
		let database =
			read_null_terminated_str(&mut cursor).map(|s| s.to_owned()).filter(|s| !s.is_empty());
		if cursor.len() >= 2 {
			cursor = &cursor[2..]; // character_set
		}
		let client_plugin = read_null_terminated_str(&mut cursor)
			.map(|s| s.to_owned())
			.unwrap_or_else(|| AUTH_PLUGIN_CACHING_SHA2_PASSWORD.to_owned());

		let (ns_opt, db_opt): (Option<String>, Option<String>) = match database.as_deref() {
			Some(db) => {
				let parts: Vec<&str> = db.split('/').collect();
				if parts.len() >= 2 {
					(Some(parts[0].to_owned()), Some(parts[1].to_owned()))
				} else {
					(
						Some(self.current_ns.clone().unwrap_or_else(|| "test".to_owned())),
						Some(db.to_owned()),
					)
				}
			}
			None => (self.current_ns.clone(), self.current_db.clone()),
		};

		let mut new_session = Session {
			ip: self.session.ip.clone(),
			id: Some(uuid::Uuid::new_v4()),
			..Default::default()
		};
		let mut cur_seq = seq.wrapping_add(1);
		let external = self.authenticator.is_some();
		let is_secure = self.is_tls || (!external && self.peer.ip().is_loopback());

		if !self.ds.is_auth_enabled() && !external {
			new_session.au = Arc::new(surrealdb_iam::Auth::new(surrealdb_iam::Actor::new(
				username.clone(),
				vec![surrealdb_iam::Role::Owner],
				surrealdb_iam::Level::Root,
			)));
		} else {
			let mut authed = false;
			if !external {
				if client_plugin == AUTH_PLUGIN_CACHING_SHA2_PASSWORD
					&& auth_response.len() == 32
					&& let Some(cached) = self.auth_cache.get(&username)
					&& verify_caching_sha2_password_fast_auth(
						&auth_response,
						&self.auth_salt,
						&cached.sha2_stage2,
					) {
					authed = verify_fast_auth_entry(
						&self.ds,
						&mut new_session,
						&self.auth_cache,
						&cached,
						ns_opt.as_deref(),
						db_opt.as_deref(),
					)
					.await;
				} else if client_plugin == AUTH_PLUGIN_MYSQL_NATIVE_PASSWORD
					&& auth_response.len() == 20
					&& let Some(cached) = self.auth_cache.get(&username)
					&& verify_mysql_native_password_fast_auth(
						&auth_response,
						&self.auth_salt,
						&cached.native_stage2,
					) {
					authed = verify_fast_auth_entry(
						&self.ds,
						&mut new_session,
						&self.auth_cache,
						&cached,
						ns_opt.as_deref(),
						db_opt.as_deref(),
					)
					.await;
				}
			}
			if !authed {
				let password = if client_plugin == AUTH_PLUGIN_MYSQL_CLEAR_PASSWORD && is_secure {
					Some(clean_password(&auth_response))
				} else if is_secure {
					let sw = AuthSwitchRequest::clear_password();
					self.writer.write_packet(cur_seq, &sw.serialize()).await?;
					let (resp_seq, pw_payload) = self.reader.read_handshake_packet().await?;
					cur_seq = resp_seq.wrapping_add(1);
					Some(clean_password(&pw_payload))
				} else {
					None
				};
				if let Some(ref pw) = password {
					authed = verify_credentials(
						&self.ds,
						self.authenticator.as_ref(),
						&mut new_session,
						&username,
						pw,
						ns_opt.as_deref(),
						db_opt.as_deref(),
					)
					.await;
					if authed && !external {
						self.auth_cache.insert(
							&username,
							pw,
							Some(Arc::clone(&new_session.au)),
							new_session.exp,
						);
					}
				}
			}
			if !authed || !self.ds.allows_query_by_subject(new_session.au.as_ref()) {
				let err = ErrPacket::access_denied(format!("Access denied for user '{username}'"));
				self.writer.write_packet(cur_seq, &err.serialize()).await?;
				return Ok(false);
			}
		}

		self.reset_session_state().await;
		self.session = new_session;
		self.processes.update_owner(self.connection_id, ProcessOwner::of(&self.session));
		self.username = if username.is_empty() {
			"unauthenticated".to_owned()
		} else {
			username
		};
		self.current_ns = None;
		self.current_db = None;
		if let Some(ref db) = database
			&& let Err(e) = self.set_current_db(db).await
		{
			let err = ErrPacket::bad_db(format!("Unknown database '{db}': {e}"));
			self.writer.write_packet(cur_seq, &err.serialize()).await?;
			return Ok(false);
		}
		self.sync_session_vars();

		let mut ok = self.ok_packet(0, 0);
		if self.session_track_enabled()
			&& let Some(db) = self.current_db.as_deref()
		{
			ok = ok.with_session_track(encode_session_track_schema(db));
		}
		self.writer.write_packet(cur_seq, &ok.serialize()).await?;
		Ok(true)
	}

	/// Whether this session's role lets it write records in `database`, or in its selected
	/// database when `None`, judged as the engine judges a write by a system user (`ROOT`,
	/// `NAMESPACE` or `DATABASE` principal): it needs `Edit` on the database's records. A record
	/// user or an anonymous session is judged by the table's `PERMISSIONS` as each row is
	/// written, and a session with no database selected fails at the write.
	fn may_insert_rows(&self, database: Option<&str>) -> bool {
		let au = &self.session.au;
		if au.is_record() || au.is_anon() {
			return true;
		}
		let (Some(ns), Some(db)) =
			(self.session.ns.as_deref(), database.or(self.session.db.as_deref()))
		else {
			return true;
		};
		self.ds
			.check(
				&self.session,
				surrealdb_iam::Action::Edit,
				surrealdb_iam::ResourceKind::Record.on_db(ns, db),
			)
			.is_ok()
	}

	/// Handle `LOAD DATA LOCAL INFILE ...` via MySQL's `0xfb` LOCAL INFILE Request exchange.
	async fn handle_load_data(&mut self, spec: LoadDataSpec, seq: u8) -> Result<()> {
		const MAX_LOAD_DATA_BYTES: usize = 64 << 20;
		const BATCH_SIZE: usize = 200;

		// The file is read as UTF-8, so a statement declaring any other character set is refused
		// before the file is asked for.
		let charset_err =
			spec.charset.as_deref().and_then(|name| match load_data::file_charset(Some(name)) {
				load_data::FileCharset::Utf8 => None,
				load_data::FileCharset::Unsupported => Some(ErrPacket::general(
					1235,
					b"42000",
					format!(
						"LOAD DATA from a file in character set '{name}' is not supported; use utf8mb4"
					),
				)),
				load_data::FileCharset::Unknown => Some(ErrPacket::general(
					1115,
					b"42000",
					format!("Unknown character set: '{name}'"),
				)),
			});
		if let Some(err) = charset_err {
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}
		if !spec.local {
			let err = ErrPacket::general(
				1290,
				b"HY000",
				"The MySQL server is running with the --secure-file-priv option so it cannot execute this statement",
			);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}
		if (self.client_capabilities & CLIENT_LOCAL_FILES) == 0 {
			let err = ErrPacket::general(
				3948,
				b"42000",
				"Loading local data is disabled; this must be enabled on both the client and server sides",
			);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}

		// The target and the right to write it are settled before the file is asked for, so a
		// session that may not insert is refused without the client sending, or the server
		// holding, any of it. A target named `db.tbl` is resolved, checked and written in `db`.
		let target_db = spec.database.as_deref();
		let target_name = match target_db {
			Some(db) => format!("{db}.{}", spec.table),
			None => spec.table.clone(),
		};
		let (table_cols, _) = match self
			.ds
			.table_column_types_in(&self.session, target_db, self.transaction.as_ref(), &spec.table)
			.await
		{
			Ok(meta) => meta,
			Err(e) => {
				let err = ErrPacket::from(&e);
				self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
				return Ok(());
			}
		};
		let columns: Vec<String> = if spec.columns.is_empty() {
			table_cols.iter().map(|(c, _)| c.clone()).collect()
		} else {
			spec.columns.clone()
		};
		if columns.is_empty() {
			let err =
				ErrPacket::general(1146, b"42S02", format!("Table '{target_name}' doesn't exist"));
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}
		if !self.may_insert_rows(target_db) {
			let err = ErrPacket::general(
				1142,
				b"42000",
				format!(
					"INSERT command denied to user '{}' for table '{}'",
					self.username, spec.table
				),
			);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}
		if let Err(e) = self
			.ds
			.check_mysql_load_data_security(
				&self.session,
				self.transaction.as_ref(),
				target_db,
				&spec.table,
				&columns,
				spec.mode == LoadDataMode::Replace,
			)
			.await
		{
			let err = ErrPacket::from(&e);
			self.writer.write_packet(seq.wrapping_add(1), &err.serialize()).await?;
			return Ok(());
		}

		// Send LOCAL INFILE Request (`0xfb` + filename).
		let mut req_pkt = Vec::with_capacity(1 + spec.filename.len());
		req_pkt.push(LOCAL_INFILE_HEADER);
		req_pkt.extend_from_slice(spec.filename.as_bytes());
		self.writer.write_packet(seq.wrapping_add(1), &req_pkt).await?;

		let mut raw = Vec::new();
		let mut last_seq;
		let mut too_large = false;
		loop {
			let (pkt_seq, payload) = self.reader.read_packet().await?;
			last_seq = pkt_seq;
			if payload.is_empty() {
				break;
			}
			if raw.len().saturating_add(payload.len()) > MAX_LOAD_DATA_BYTES {
				too_large = true;
				raw = Vec::new();
			} else if !too_large {
				raw.extend_from_slice(&payload);
			}
		}
		let res_seq = last_seq.wrapping_add(1);
		if too_large {
			let err = ErrPacket::general(
				1153,
				b"08S01",
				"LOAD DATA LOCAL INFILE payload exceeds maximum allowed size",
			);
			self.writer.write_packet(res_seq, &err.serialize()).await?;
			return Ok(());
		}

		let mut rows = load_data::LoadDataRows::new(&raw, &spec, columns.len()).peekable();
		if rows.peek().is_none() {
			self.record_dml_state(true, 0, 0);
			let ok =
				self.ok_packet(0, 0).with_info("Records: 0  Deleted: 0  Skipped: 0  Warnings: 0");
			self.writer.write_packet(res_seq, &ok.serialize()).await?;
			return Ok(());
		}

		let col_types: Vec<Option<surrealdb_sqlplan::SqlType>> = columns
			.iter()
			.map(|c| {
				table_cols.iter().find(|(name, _)| name.eq_ignore_ascii_case(c)).map(|(_, ty)| *ty)
			})
			.collect();

		// With autocommit off the load runs in the session's transaction, opening it as any
		// statement does, so it is kept or undone by the `COMMIT` or `ROLLBACK` that ends it.
		// With autocommit on and no transaction open, the load commits on its own.
		if !self.autocommit && self.transaction.is_none() {
			self.begin_implicit_transaction().await?;
		}
		let owned_txn = self.transaction.is_none();
		let tx = if let Some(tx) = self.transaction.clone() {
			tx
		} else {
			self.open_transaction(TransactionType::Write).await?
		};

		let verb = match spec.mode {
			LoadDataMode::Default => "INSERT INTO",
			LoadDataMode::Ignore => "INSERT IGNORE INTO",
			LoadDataMode::Replace => "REPLACE INTO",
		};
		let quote = |ident: &str| format!("`{}`", ident.replace('`', "``"));
		let tbl_quoted = match target_db {
			Some(db) => format!("{}.{}", quote(db), quote(&spec.table)),
			None => quote(&spec.table),
		};
		let cols_quoted = columns.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ");

		// In the session's transaction the load is one statement of it, under one implicit
		// savepoint: a failing batch undoes every batch of the load and leaves the transaction's
		// earlier work in place, as a failing statement does, and a deadlock ends the whole
		// transaction.
		let statement_sp = !owned_txn && !self.txn_read_only;
		if statement_sp {
			tx.new_statement_save_point().await.map_err(|e| anyhow::anyhow!("{e}"))?;
		}

		let mut total_records = 0u64;
		let mut inserted = 0u64;
		let mut batch: Vec<Vec<Option<String>>> = Vec::with_capacity(BATCH_SIZE);
		loop {
			batch.clear();
			let mut invalid = None;
			for row in rows.by_ref() {
				match row {
					Ok(row) => batch.push(row),
					Err(bad) => {
						invalid = Some(bad);
						break;
					}
				}
				if batch.len() == BATCH_SIZE {
					break;
				}
			}
			// A field that is not valid UTF-8 fails the load, which keeps none of its rows.
			if let Some(bad) = invalid {
				self.fail_load_data(&tx, owned_txn, statement_sp, false).await;
				let column = columns.get(bad.field).map_or("", String::as_str);
				let err_pkt = ErrPacket::general(
					1366,
					b"HY000",
					format!(
						"Incorrect string value: '{}' for column '{column}' at row {}",
						bad.value, bad.row
					),
				);
				self.writer.write_packet(res_seq, &err_pkt.serialize()).await?;
				return Ok(());
			}
			if batch.is_empty() {
				break;
			}
			total_records += batch.len() as u64;
			let mut sql = format!("{verb} {tbl_quoted} ({cols_quoted}) VALUES ");
			for (r_idx, row) in batch.iter().enumerate() {
				if r_idx > 0 {
					sql.push_str(", ");
				}
				sql.push('(');
				for (c_idx, col_ty) in col_types.iter().enumerate() {
					if c_idx > 0 {
						sql.push_str(", ");
					}
					// A field the line does not hold takes the column's default; `\N` is NULL.
					match row.get(c_idx) {
						None => sql.push_str("DEFAULT"),
						Some(cell) => {
							sql.push_str(&format_load_data_literal(cell.as_deref(), *col_ty))
						}
					}
				}
				sql.push(')');
			}
			let cancel = self.arm_cancel();
			let req = QueryRequest::new(QuerySource::mysql(&sql), &self.session)
				.with_optional_transaction(Some(Arc::clone(&tx)))
				.with_cancel(cancel);
			let run_res = self.ds.run(req).await;
			let batch_err = match run_res {
				Err(e) => Some(e),
				Ok(results) => results.into_iter().find_map(|r| match r.result {
					Ok(val) => {
						inserted += extract_dml_counts(&val).0;
						None
					}
					Err(e) => Some(e),
				}),
			};
			if let Some(err) = batch_err {
				self.fail_load_data(
					&tx,
					owned_txn,
					statement_sp,
					crate::error::ends_transaction(&err),
				)
				.await;
				let err_pkt = ErrPacket::from(&err);
				self.writer.write_packet(res_seq, &err_pkt.serialize()).await?;
				return Ok(());
			}
		}
		if statement_sp {
			let _ = tx.release_last_save_point().await;
		}

		if owned_txn && let Err(e) = tx.commit().await {
			let err = ErrPacket::general(1180, b"HY000", format!("Commit failed: {e}"));
			self.writer.write_packet(res_seq, &err.serialize()).await?;
			return Ok(());
		}

		let skipped = total_records.saturating_sub(inserted);
		self.record_dml_state(true, inserted, 0);
		let ok = self.ok_packet(inserted, 0).with_info(format!(
			"Records: {total_records}  Deleted: 0  Skipped: {skipped}  Warnings: 0"
		));
		self.writer.write_packet(res_seq, &ok.serialize()).await?;
		Ok(())
	}

	/// Undo a `LOAD DATA` that failed part way: a transaction the load opened for itself is
	/// cancelled; in the session's transaction the load's savepoint is rolled back to, keeping
	/// the transaction's earlier work, and the whole transaction is rolled back when
	/// `ends_transaction` says the failure ends it.
	async fn fail_load_data(
		&mut self,
		tx: &Arc<Transaction>,
		owned_txn: bool,
		statement_sp: bool,
		ends_transaction: bool,
	) {
		if owned_txn {
			let _ = tx.cancel().await;
		} else {
			if statement_sp {
				let _ = tx.rollback_to_save_point().await;
			}
			if ends_transaction {
				self.rollback_open_transaction().await;
			}
		}
	}
}

fn format_load_data_literal(cell: Option<&str>, ty: Option<surrealdb_sqlplan::SqlType>) -> String {
	use surrealdb_sqlplan::SqlType;

	let Some(s) = cell else {
		return "NULL".to_owned();
	};
	match ty {
		Some(SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::UInt8) => {
			let t = s.trim();
			if t.parse::<i64>().is_ok() || t.parse::<u64>().is_ok() {
				return t.to_owned();
			}
		}
		Some(SqlType::Float4 | SqlType::Float8 | SqlType::Numeric) => {
			let t = s.trim();
			if t.parse::<f64>().is_ok_and(f64::is_finite) {
				return t.to_owned();
			}
		}
		Some(SqlType::Bool) => {
			let t = s.trim();
			if t == "1" || t.eq_ignore_ascii_case("true") {
				return "TRUE".to_owned();
			}
			if t == "0" || t.eq_ignore_ascii_case("false") {
				return "FALSE".to_owned();
			}
		}
		_ => {}
	}
	format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// What the connection's user state made of a statement.
enum UserStatement {
	/// The statement does not act on user state.
	NotOurs,
	/// The statement has been answered.
	Answered,
	/// The statement failed and the client has been sent the error.
	Failed,
	/// The statement that remains once its user-variable assignments were made.
	Rewritten(String),
}

/// The value of an expression the engine evaluated, with its MySQL text; the text is `None` for
/// NULL.
struct Scalar {
	raw: surrealdb_types::Value,
	text: Option<String>,
}

impl Scalar {
	fn null() -> Self {
		Self {
			raw: surrealdb_types::Value::Null,
			text: None,
		}
	}
}

/// The first word of `sql` past whitespace and comments, which is its keyword.
/// The database a request's statement over rows runs in, when it is the only statement of its
/// request and the database is not `current`; see [`other_database_of`].
fn other_database_rows(stmts: &[MyStatement], current: &str) -> Option<String> {
	other_database_of(stmts, Some(current))
		.ok()
		.flatten()
		.filter(|other| other.rows_of.is_some())
		.map(|other| other.name)
}

fn first_keyword(sql: &str) -> &str {
	statement_head(sql).split(|c: char| c.is_whitespace() || c == ';').next().unwrap_or("")
}

/// The word after the keyword of `sql`.
fn second_keyword(sql: &str) -> &str {
	let rest = statement_head(sql);
	let after = rest.find(|c: char| c.is_whitespace()).map_or("", |at| &rest[at..]);
	first_keyword(after)
}

/// The first statement of `sql` and the text after its semicolon, when a statement follows; the
/// semicolon is the one outside parentheses and strings.
fn split_first_statement(sql: &str) -> Option<(&str, &str)> {
	let tokens = surrealdb_mysql::tokenize(sql).ok()?;
	let mut depth = 0usize;
	for token in &tokens {
		if matches!(token.kind, surrealdb_mysql::TokenKind::Eof) {
			break;
		}
		if matches!(token.kind, surrealdb_mysql::TokenKind::LParen) {
			depth += 1;
		} else if matches!(token.kind, surrealdb_mysql::TokenKind::RParen) {
			depth = depth.saturating_sub(1);
		} else if depth == 0 && matches!(token.kind, surrealdb_mysql::TokenKind::Semicolon) {
			let first = sql.get(..token.span.start)?.trim();
			let rest = sql
				.get(token.span.end..)?
				.trim_start_matches(|c: char| c == ';' || c.is_whitespace());
			return (!first.is_empty() && !rest.is_empty()).then_some((first, rest));
		}
	}
	None
}

/// The statements of `sql`, split at the semicolons outside parentheses and strings, as written.
fn split_statements(sql: &str) -> Option<Vec<&str>> {
	let tokens = surrealdb_mysql::tokenize(sql).ok()?;
	let mut parts = Vec::new();
	let mut depth = 0usize;
	let mut start = None;
	for token in &tokens {
		if matches!(token.kind, surrealdb_mysql::TokenKind::Eof) {
			break;
		}
		if matches!(token.kind, surrealdb_mysql::TokenKind::LParen) {
			depth += 1;
		} else if matches!(token.kind, surrealdb_mysql::TokenKind::RParen) {
			depth = depth.saturating_sub(1);
		} else if matches!(token.kind, surrealdb_mysql::TokenKind::Semicolon) && depth == 0 {
			if let Some(from) = start.take() {
				parts.push(sql.get(from..token.span.start)?.trim());
			}
			continue;
		}
		start.get_or_insert(token.span.start);
	}
	if let Some(from) = start {
		parts.push(sql.get(from..)?.trim());
	}
	Some(parts)
}

/// Whether `statement` is a `SET` of a user variable, `PREPARE`, `EXECUTE` or `DEALLOCATE`.
fn acts_on_user_state(statement: &str) -> bool {
	let first = first_keyword(statement);
	if ["prepare", "execute", "deallocate"].iter().any(|kw| first.eq_ignore_ascii_case(kw)) {
		return true;
	}
	if first.eq_ignore_ascii_case("drop") {
		return second_keyword(statement).eq_ignore_ascii_case("prepare");
	}
	first.eq_ignore_ascii_case("set")
		&& surrealdb_mysql::tokenize(statement).is_ok_and(|tokens| {
			tokens.iter().any(|t| matches!(t.kind, surrealdb_mysql::TokenKind::UserVar(_)))
		})
}

/// Whether MySQL accepts `sql` in `PREPARE`: the statements that act on prepared statements
/// themselves, under any of their spellings, and the ones MySQL leaves out (`LOCK TABLES`,
/// `UNLOCK TABLES`, `USE` and transaction control) are refused. Refusing `PREPARE` and `EXECUTE`
/// also keeps `EXECUTE` from running itself. Text that does not parse is refused where it is read.
fn is_preparable(sql: &str) -> bool {
	let Ok(statement) = surrealdb_mysql::parse_statement(sql) else {
		return true;
	};
	!matches!(
		statement,
		MyStatement::Prepare(_)
			| MyStatement::Execute(_)
			| MyStatement::Deallocate(_)
			| MyStatement::LockTables(_)
			| MyStatement::UnlockTables(_)
			| MyStatement::Use(_)
			| MyStatement::Transaction(_)
	)
}

/// The comma-separated assignments of a `SET`, as written.
fn split_set_assignments(sql: &str) -> Option<Vec<&str>> {
	let tokens = surrealdb_mysql::tokenize(sql).ok()?;
	let mut parts = Vec::new();
	let mut depth = 0usize;
	let mut start = None;
	let mut end = sql.len();
	for (index, token) in tokens.iter().enumerate() {
		if matches!(token.kind, surrealdb_mysql::TokenKind::Eof) {
			break;
		}
		if index == 0 {
			if !matches!(token.kind, surrealdb_mysql::TokenKind::Keyword(Keyword::Set)) {
				return None;
			}
			continue;
		}
		if matches!(token.kind, surrealdb_mysql::TokenKind::LParen) {
			depth += 1;
		} else if matches!(token.kind, surrealdb_mysql::TokenKind::RParen) {
			depth = depth.saturating_sub(1);
		} else if matches!(token.kind, surrealdb_mysql::TokenKind::Semicolon) {
			if tokens[index + 1..].iter().any(|next| {
				!matches!(
					next.kind,
					surrealdb_mysql::TokenKind::Semicolon | surrealdb_mysql::TokenKind::Eof
				)
			}) {
				return None;
			}
			end = token.span.start;
			break;
		} else if matches!(token.kind, surrealdb_mysql::TokenKind::Comma) && depth == 0 {
			parts.push(sql.get(start.take()?..token.span.start)?.trim());
			continue;
		}
		start.get_or_insert(token.span.start);
	}
	parts.push(sql.get(start?..end)?.trim());
	Some(parts)
}

/// The variable, as the lexer reads its name, and the expression of a `@name = expr` or
/// `@name := expr` assignment.
fn user_assignment(part: &str) -> Option<(String, &str)> {
	let tokens = surrealdb_mysql::tokenize(part).ok()?;
	let [name, operator, expr, ..] = tokens.as_slice() else {
		return None;
	};
	let surrealdb_mysql::TokenKind::UserVar(name) = &name.kind else {
		return None;
	};
	if !matches!(
		operator.kind,
		surrealdb_mysql::TokenKind::Equal | surrealdb_mysql::TokenKind::ColonEqual
	) {
		return None;
	}
	Some((name.clone(), part.get(expr.span.start..)?.trim()))
}

/// Whether the assignment `part` of a `SET` names the global value of its variable:
/// `GLOBAL name = ...` or `@@global.name = ...`.
fn assigns_global_variable(part: &str) -> bool {
	let Ok(tokens) = surrealdb_mysql::tokenize(part) else {
		return false;
	};
	matches!(
		tokens.first().map(|token| &token.kind),
		Some(
			surrealdb_mysql::TokenKind::Keyword(Keyword::Global)
				| surrealdb_mysql::TokenKind::SystemVar {
					is_global: true,
					..
				}
		)
	)
}

/// The system variable, as the lexer reads its name, and the text of the value of a
/// `[GLOBAL | SESSION | LOCAL] name = value` or `@@[scope.]name = value` assignment, with `=` or
/// `:=`. `None` for anything else, a user variable among it.
fn system_assignment(part: &str) -> Option<(String, &str)> {
	let tokens = surrealdb_mysql::tokenize(part).ok()?;
	let name_of = |token: &surrealdb_mysql::Token| {
		if let surrealdb_mysql::TokenKind::Ident(name) = &token.kind {
			Some(name.clone())
		} else if let surrealdb_mysql::TokenKind::Keyword(keyword) = &token.kind {
			Some(keyword.as_str().to_string())
		} else {
			None
		}
	};
	let first = tokens.first()?;
	let (name, operator_at) = if let surrealdb_mysql::TokenKind::SystemVar {
		name,
		..
	} = &first.kind
	{
		(name.clone(), 1)
	} else if matches!(
		first.kind,
		surrealdb_mysql::TokenKind::Keyword(Keyword::Global | Keyword::Session | Keyword::Local)
	) {
		(name_of(tokens.get(1)?)?, 2)
	} else {
		(name_of(first)?, 1)
	};
	if !matches!(
		tokens.get(operator_at)?.kind,
		surrealdb_mysql::TokenKind::Equal | surrealdb_mysql::TokenKind::ColonEqual
	) {
		return None;
	}
	let value = tokens.get(operator_at + 1)?;
	if matches!(value.kind, surrealdb_mysql::TokenKind::Eof) {
		return None;
	}
	Some((name, part.get(value.span.start..)?.trim()))
}

/// What the literal `value` of a `SET foreign_key_checks` gives the variable, as MySQL reads it:
/// `Some(true)` for `1`, `ON`, `TRUE` and `DEFAULT`, `Some(false)` for `0`, `OFF` and `FALSE`, and
/// `None` for anything that is not a literal. A quoted text is a value only as `'on'` or `'off'`;
/// any other literal is refused with error 1231, or 1232 for a number with a fraction. The refusal
/// names the value as written, without quotes.
fn foreign_key_checks_value(value: &str) -> std::result::Result<Option<bool>, ErrPacket> {
	let refusal = |shown: &str| {
		ErrPacket::general(
			1231,
			b"42000",
			format!("Variable 'foreign_key_checks' can't be set to the value of '{shown}'"),
		)
	};
	let quote = ['\'', '"'].into_iter().find(|quote| {
		value.len() >= 2
			&& value.starts_with(*quote)
			&& value.ends_with(*quote)
			&& !value[1..value.len() - 1].contains(*quote)
	});
	if quote.is_some() {
		let text = &value[1..value.len() - 1];
		return match text.to_ascii_lowercase().as_str() {
			"on" => Ok(Some(true)),
			"off" => Ok(Some(false)),
			_ => Err(refusal(text)),
		};
	}
	let literal = !value.is_empty()
		&& value.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '+' | '-'));
	if !literal {
		return Ok(None);
	}
	match value.to_ascii_lowercase().as_str() {
		"0" | "off" | "false" => Ok(Some(false)),
		"1" | "on" | "true" | "default" => Ok(Some(true)),
		_ if value.contains('.') && value.chars().any(|c| c.is_ascii_digit()) => {
			let error = SystemVariableError::WrongType("foreign_key_checks".to_owned());
			Err(ErrPacket::general(error.mysql_error_code(), &error.sqlstate(), error.to_string()))
		}
		_ => Err(refusal(value)),
	}
}

/// Whether `expr` is one word that is neither quoted nor a literal. MySQL reads such a word in a
/// `SET` as the text it spells.
fn is_unquoted_word(expr: &str) -> bool {
	if expr.starts_with('`') {
		return false;
	}
	let Ok(tokens) = surrealdb_mysql::tokenize(expr) else {
		return false;
	};
	let [word, end] = tokens.as_slice() else {
		return false;
	};
	if !matches!(end.kind, surrealdb_mysql::TokenKind::Eof) {
		return false;
	}
	if let surrealdb_mysql::TokenKind::Keyword(keyword) = &word.kind {
		!matches!(keyword, Keyword::True | Keyword::False | Keyword::Null | Keyword::Default)
	} else {
		matches!(word.kind, surrealdb_mysql::TokenKind::Ident(_))
	}
}

/// What the one literal `expr` is to a numeric system variable, without the engine: `Some(Some(n))`
/// for an integer, `Some(None)` for a literal that is not one (a text, a number with a fraction or
/// an exponent, a hexadecimal or bit value, NULL) and `None` for anything the literal reading does
/// not settle, such as an expression or a call, which the engine evaluates. A sign before a literal
/// is read as MySQL reads it: `+` leaves the value, and `-` negates an integer that is not
/// negative. MySQL negates a negative integer into a decimal, which is not an integer, so `- -1`
/// is none; a sign before any other literal leaves it none.
fn literal_integer(expr: &str) -> Option<Option<i128>> {
	use surrealdb_mysql::TokenKind;
	let tokens = surrealdb_mysql::tokenize(expr).ok()?;
	let mut signs = Vec::new();
	let mut rest = tokens.iter().peekable();
	while let Some(sign) =
		rest.next_if(|token| matches!(token.kind, TokenKind::Plus | TokenKind::Minus))
	{
		signs.push(matches!(sign.kind, TokenKind::Minus));
	}
	let literal = rest.next()?;
	if !matches!(rest.next()?.kind, TokenKind::Eof) || rest.next().is_some() {
		return None;
	}
	let kind = &literal.kind;
	let mut value = if let TokenKind::IntLiteral(value) = kind {
		i128::from(*value)
	} else if let TokenKind::UnsignedIntLiteral(value) = kind {
		i128::from(*value)
	} else if matches!(
		kind,
		TokenKind::WideIntLiteral {
			int8_minimum_magnitude: true,
			..
		}
	) {
		i128::from(i64::MAX) + 1
	} else if matches!(kind, TokenKind::Keyword(Keyword::True)) {
		1
	} else if matches!(kind, TokenKind::Keyword(Keyword::False)) {
		0
	} else if matches!(
		kind,
		TokenKind::FloatLiteral(_)
			| TokenKind::DecimalLiteral(_)
			| TokenKind::StringLiteral(_)
			| TokenKind::HexLiteral(_)
			| TokenKind::BitLiteral(_)
			| TokenKind::Keyword(Keyword::Null)
	) {
		return Some(None);
	} else {
		return None;
	};
	for negates in signs.into_iter().rev() {
		if negates {
			if value < 0 {
				return Some(None);
			}
			value = -value;
		}
	}
	Some(Some(value))
}

/// The integer a value is to a numeric system variable: an integer of any width, or a boolean as
/// 0 or 1. A float, a decimal, a text, a byte string and NULL are none, as MySQL takes none of
/// them for an integer variable.
fn integer_value(value: &surrealdb_types::Value) -> Option<i128> {
	use surrealdb_types::{Number, Value};
	if let Value::Bool(flag) = value {
		return Some(i128::from(*flag));
	}
	let Value::Number(number) = value else {
		return None;
	};
	match number {
		Number::Int(v) => Some(i128::from(*v)),
		Number::I8(v) => Some(i128::from(*v)),
		Number::U8(v) => Some(i128::from(*v)),
		Number::I16(v) => Some(i128::from(*v)),
		Number::U16(v) => Some(i128::from(*v)),
		Number::I32(v) => Some(i128::from(*v)),
		Number::U32(v) => Some(i128::from(*v)),
		Number::U64(v) => Some(i128::from(*v)),
		Number::Float(_)
		| Number::Decimal(_)
		| Number::F16(_)
		| Number::F32(_)
		| Number::BigDecimal(_) => None,
	}
}

/// MySQL's refusal of a prepared statement name that was never prepared.
fn unknown_statement_handler(name: &str, command: &str) -> ErrPacket {
	ErrPacket::general(
		1243,
		b"HY000",
		format!("Unknown prepared statement handler ({name}) given to {command}"),
	)
}

/// The refusal of a dialect that belongs to another protocol.
fn not_over_mywire(dialect: Dialect) -> anyhow::Error {
	anyhow::anyhow!("the {dialect:?} dialect is not available over the MySQL protocol")
}

/// Parse a `SET dialect = ...` or `SET dialect TO ...` statement.
fn parse_mywire_set_dialect(trimmed: &str) -> Option<std::result::Result<Dialect, String>> {
	let lower = trimmed.to_ascii_lowercase();
	let rest = lower.strip_prefix("set")?.trim();
	if !rest.starts_with("dialect") {
		return None;
	}
	let after = rest.strip_prefix("dialect")?.trim();
	let after = after.strip_prefix('=').or_else(|| after.strip_prefix("to"))?.trim();
	let val = after.trim_matches('\'').trim_matches('"').trim();
	match val {
		"mysql" | "sql" => Some(Ok(Dialect::MySql)),
		"surrealql" | "surql" => Some(Ok(Dialect::SurrealQl)),
		"postgres" | "postgresql" | "pgsql" => Some(Ok(Dialect::PgSql)),
		"gql" => Some(Ok(Dialect::Gql)),
		other => Some(Err(format!("Variable 'dialect' cannot be set to the value of '{other}'"))),
	}
}

/// Returns true if a MySQL SET statement is setting only allowed driver-noise variables.
///
/// The assignments are read through the lexer, so a comma, a quote or a parenthesis in a value
/// does not end or start one; the values themselves are not read. A variable of
/// [`mysql_integer_variable_range`] is allowed as well, for the value to be checked
/// ([`Connection::check_integer_settings`]).
fn is_mysql_driver_noise_set(sql: &str) -> bool {
	const ALLOWED_VARS: &[&str] = &[
		"autocommit",
		"character_set_client",
		"character_set_connection",
		"character_set_results",
		"character_set_server",
		"collation_connection",
		"collation_server",
		"sql_mode",
		"time_zone",
		"max_allowed_packet",
		"net_read_timeout",
		"net_write_timeout",
		"wait_timeout",
		"interactive_timeout",
		"sql_quote_show_create",
		"unique_checks",
		"foreign_key_checks",
		"innodb_lock_wait_timeout",
		"sql_notes",
	];

	let Ok(tokens) = surrealdb_mysql::tokenize(sql) else {
		return false;
	};
	if !matches!(
		tokens.first().map(|token| &token.kind),
		Some(surrealdb_mysql::TokenKind::Keyword(Keyword::Set))
	) {
		return false;
	}
	if let Some(semi) =
		tokens.iter().position(|token| matches!(token.kind, surrealdb_mysql::TokenKind::Semicolon))
		&& tokens[semi + 1..].iter().any(|token| {
			!matches!(
				token.kind,
				surrealdb_mysql::TokenKind::Semicolon | surrealdb_mysql::TokenKind::Eof
			)
		}) {
		return false;
	}
	if matches!(
		tokens.get(1).map(|token| &token.kind),
		Some(surrealdb_mysql::TokenKind::Ident(word)) if word.eq_ignore_ascii_case("names")
	) {
		return true;
	}
	let Some(parts) = split_set_assignments(sql) else {
		return false;
	};
	parts.into_iter().all(|part| {
		system_assignment(part).is_some_and(|(name, _)| {
			ALLOWED_VARS.iter().any(|allowed| name.eq_ignore_ascii_case(allowed))
				|| mysql_integer_variable_range(&name).is_some()
		})
	})
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum MyTxnOp {
	Begin {
		read_only: bool,
	},
	Commit,
	Rollback,
	Savepoint(String),
	ReleaseSavepoint(String),
	RollbackSavepoint(String),
}

/// The transaction statement `trimmed` is, read as the server reads it: past comments, an
/// executable comment being the statement it holds. A request of several statements, and text the
/// lexer refuses, is none.
fn mysql_transaction_control(trimmed: &str) -> Option<MyTxnOp> {
	use surrealdb_mysql::ast::stmt::TransactionStmt;

	let opens = first_word(trimmed);
	if !["BEGIN", "START", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"]
		.iter()
		.any(|keyword| opens.eq_ignore_ascii_case(keyword))
	{
		return None;
	}

	let expanded = expand_executable_comments(trimmed);
	if let Ok(stmts) = surrealdb_mysql::parse_statements(&expanded)
		&& let [MyStatement::Transaction(tx)] = stmts.as_slice()
	{
		match tx {
			TransactionStmt::Savepoint {
				name,
				..
			} if !name.is_empty() => return Some(MyTxnOp::Savepoint(name.clone())),
			TransactionStmt::ReleaseSavepoint {
				name,
				..
			} if !name.is_empty() => return Some(MyTxnOp::ReleaseSavepoint(name.clone())),
			TransactionStmt::RollbackToSavepoint {
				name,
				..
			} if !name.is_empty() => return Some(MyTxnOp::RollbackSavepoint(name.clone())),
			TransactionStmt::Begin(_)
			| TransactionStmt::StartTransaction {
				..
			}
			| TransactionStmt::Commit(_)
			| TransactionStmt::Rollback(_)
			| TransactionStmt::Savepoint {
				..
			}
			| TransactionStmt::ReleaseSavepoint {
				..
			}
			| TransactionStmt::RollbackToSavepoint {
				..
			} => {}
		}
	}
	let mut statements = statement_words(trimmed)?;
	while statements.last().is_some_and(|words| words.is_empty()) {
		statements.pop();
	}
	let [words] = statements.as_slice() else {
		return None;
	};
	let mut tokens_raw = words.iter().copied();
	let first = tokens_raw.next()?;
	let first_upper = first.to_ascii_uppercase();

	if first_upper == "SAVEPOINT" {
		let name = tokens_raw.next()?;
		if tokens_raw.next().is_none() {
			let clean = name.trim_matches('`').trim_matches('\'').trim_matches('"').to_string();
			if !clean.is_empty() {
				return Some(MyTxnOp::Savepoint(clean));
			}
		}
		return None;
	}

	if first_upper == "RELEASE" {
		let mut next = tokens_raw.next()?;
		if next.eq_ignore_ascii_case("SAVEPOINT") {
			next = tokens_raw.next()?;
		}
		if tokens_raw.next().is_none() {
			let clean = next.trim_matches('`').trim_matches('\'').trim_matches('"').to_string();
			if !clean.is_empty() {
				return Some(MyTxnOp::ReleaseSavepoint(clean));
			}
		}
		return None;
	}

	if first_upper == "ROLLBACK" {
		let mut next_opt = tokens_raw.next();
		if let Some(t) = next_opt
			&& t.eq_ignore_ascii_case("WORK")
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
			if tokens_raw.next().is_none() {
				let clean =
					name_opt.trim_matches('`').trim_matches('\'').trim_matches('"').to_string();
				if !clean.is_empty() {
					return Some(MyTxnOp::RollbackSavepoint(clean));
				}
			}
			return None;
		}
	}

	let mut tokens = words.iter().map(|word| word.to_ascii_uppercase());
	let first = tokens.next()?;
	match first.as_str() {
		"BEGIN" => {
			let remaining: Vec<String> = tokens.collect();
			if remaining.is_empty() || (remaining.len() == 1 && remaining[0] == "WORK") {
				Some(MyTxnOp::Begin {
					read_only: false,
				})
			} else {
				None
			}
		}
		"START" => {
			if tokens.next().as_deref() != Some("TRANSACTION") {
				return None;
			}
			let mut read_only = false;
			let remaining: Vec<String> = tokens.collect();
			for w in remaining.windows(2) {
				if w[0] == "READ" && w[1] == "ONLY" {
					read_only = true;
				}
			}
			Some(MyTxnOp::Begin {
				read_only,
			})
		}
		"COMMIT" => {
			let remaining: Vec<String> = tokens.collect();
			if remaining.iter().all(|t| ["WORK", "AND", "NO", "CHAIN"].contains(&t.as_str())) {
				Some(MyTxnOp::Commit)
			} else {
				None
			}
		}
		"ROLLBACK" => {
			let remaining: Vec<String> = tokens.collect();
			if remaining.iter().all(|t| ["WORK", "AND", "NO", "CHAIN"].contains(&t.as_str())) {
				Some(MyTxnOp::Rollback)
			} else {
				None
			}
		}
		_ => None,
	}
}

/// A `SET [SESSION] TRANSACTION ISOLATION LEVEL <level>` statement.
struct IsolationSet {
	/// The level is the connection's from now on rather than the next transaction's alone.
	session: bool,
	/// The level in capitals with single spaces.
	level: String,
}

/// What `SET [SESSION] TRANSACTION ISOLATION LEVEL <level>` asks for, `None` for any other
/// statement. `SET GLOBAL TRANSACTION ...` is another statement: it changes the level of
/// connections that are not this one.
fn parse_isolation_level(sql: &str) -> Option<IsolationSet> {
	let lower = sql.to_ascii_lowercase();
	let mut words = lower.trim().trim_end_matches(';').split_whitespace().peekable();
	if words.next()? != "set" {
		return None;
	}
	let session = words.peek() == Some(&"session");
	if session {
		words.next();
	}
	if [words.next()?, words.next()?, words.next()?] != ["transaction", "isolation", "level"] {
		return None;
	}
	let level: Vec<&str> = words.collect();
	(!level.is_empty()).then(|| IsolationSet {
		session,
		level: level.join(" ").to_ascii_uppercase(),
	})
}

fn parse_autocommit_setting(sql: &str) -> Option<bool> {
	let lower = sql.to_ascii_lowercase();
	let rest = lower.strip_prefix("set ")?.trim().trim_end_matches(';').trim();
	let rest = rest
		.strip_prefix("session ")
		.or_else(|| rest.strip_prefix("global "))
		.unwrap_or(rest)
		.trim();
	let rest = rest
		.strip_prefix("@@session.")
		.or_else(|| rest.strip_prefix("@@global."))
		.or_else(|| rest.strip_prefix("@@"))
		.unwrap_or(rest)
		.trim();
	let (var, val) = rest.split_once('=')?;
	let var = var.trim().trim_matches('`').trim();
	if var != "autocommit" {
		return None;
	}
	let val = val.trim().trim_matches('\'').trim_matches('"').trim();
	match val {
		"1" | "on" | "true" => Some(true),
		"0" | "off" | "false" => Some(false),
		_ => None,
	}
}

/// Whether the first statement of `sql`, read as the server reads it (past comments, an
/// executable comment being the statement it holds), is one that commits implicitly.
fn is_ddl_statement(sql: &str) -> bool {
	let head = statement_head(sql);
	let mut words = head.split_whitespace();
	let first = words.next().unwrap_or("");
	let second = words.next().unwrap_or("");
	// In MySQL 8.4, `CREATE TEMPORARY TABLE` and `DROP TEMPORARY TABLE` do not trigger an
	// implicit commit of an open transaction.
	if (first.eq_ignore_ascii_case("CREATE") || first.eq_ignore_ascii_case("DROP"))
		&& second.eq_ignore_ascii_case("TEMPORARY")
	{
		return false;
	}
	["CREATE", "ALTER", "DROP", "TRUNCATE", "RENAME"]
		.iter()
		.any(|keyword| first.eq_ignore_ascii_case(keyword))
}

/// Returns `true` when `sql` may create, modify, or remove user credentials or access grants,
/// requiring the fast-auth cache to be invalidated.
///
/// The text is read as the server reads it: past comments, an executable comment being the
/// statements it holds, and a comment mark inside a string being part of the string. A
/// credential statement is looked for at every word of every statement, not only at the start of
/// one, so that text this reader splits differently from the engine that runs it cannot hide one;
/// `SET PASSWORD` is the exception, as `SET password = ...` is how an `UPDATE` names a column.
/// Text the lexer refuses answers `true`. The cache is only ever cleared too often, which costs a
/// verification, and never too rarely, which would leave a credential that no longer holds.
fn may_mutate_credentials(sql: &str) -> bool {
	let Some(statements) = statement_words(sql) else {
		return true;
	};
	let is = |word: &str, expected: &str| word.eq_ignore_ascii_case(expected);
	let names_credential = |rest: &[&str]| {
		let object = match rest {
			[or, _, object, ..] if is(or, "OR") => object,
			[object, ..] => object,
			[] => return false,
		};
		is(object, "USER") || is(object, "ROLE") || is(object, "ACCESS")
	};
	statements.iter().any(|words| {
		words.iter().enumerate().any(|(at, word)| {
			let rest = &words[at + 1..];
			if is(word, "GRANT") || is(word, "REVOKE") {
				return true;
			}
			if ["CREATE", "DROP", "ALTER", "DEFINE", "REMOVE", "OVERWRITE"]
				.iter()
				.any(|verb| is(word, verb))
			{
				return names_credential(rest);
			}
			if is(word, "RENAME") {
				return rest.first().is_some_and(|object| is(object, "USER"));
			}
			at == 0 && is(word, "SET") && rest.first().is_some_and(|object| is(object, "PASSWORD"))
		})
	})
}

fn extract_id_u64(id_val: &surrealdb_types::Value) -> Option<u64> {
	if let surrealdb_types::Value::Number(n) = id_val {
		let int_val = n.to_int()?;
		if int_val >= 0 {
			Some(int_val as u64)
		} else {
			None
		}
	} else if let surrealdb_types::Value::RecordId(r) = id_val {
		if let surrealdb_types::RecordIdKey::Number(n) = &r.key {
			if *n >= 0 {
				Some(*n as u64)
			} else {
				None
			}
		} else {
			None
		}
	} else {
		None
	}
}

/// The refusal of a `TRUNCATE` of a table qualified with a database other than `database`, the
/// connection's; `None` when `sql` holds no such statement.
///
/// The text protocol checks the tables a statement names before it runs; this applies the same
/// check, with the same error, to a prepared statement, so that a `TRUNCATE` is refused in both
/// forms and never empties a table it did not name.
fn truncate_scope_error(sql: &str, database: &str) -> Option<surrealdb_sqlplan::PlanError> {
	// Only a statement that spells the keyword can be a TRUNCATE; skip parsing the others.
	if !sql.as_bytes().windows(8).any(|word| word.eq_ignore_ascii_case(b"truncate")) {
		return None;
	}
	let stmts = surrealdb_mysql::parse_statements(sql).ok()?;
	let catalog = MemoryCatalog::new().with_database(database);
	stmts.iter().find_map(|stmt| {
		let MyStatement::Truncate(truncate) = stmt else {
			return None;
		};
		surrealdb_sqlplan::resolve_mysql_table_name(&truncate.table.parts, Some(&catalog)).err()
	})
}

fn extract_dml_counts(val: &surrealdb_types::Value) -> (u64, u64) {
	if let surrealdb_types::Value::Array(items) = val {
		let affected = items.len() as u64;
		let mut last_id = 0;
		if let Some(surrealdb_types::Value::Object(obj)) = items.first()
			&& let Some(id_val) = obj.get("id")
		{
			last_id = extract_id_u64(id_val).unwrap_or(0);
		}
		(affected, last_id)
	} else if let surrealdb_types::Value::Object(obj) = val {
		let mut last_id = 0;
		if let Some(id_val) = obj.get("id") {
			last_id = extract_id_u64(id_val).unwrap_or(0);
		}
		(1, last_id)
	} else {
		(0, 0)
	}
}

fn extract_column_u64(val: &surrealdb_types::Value, column: &str) -> Option<u64> {
	let obj = if let surrealdb_types::Value::Array(items) = val {
		let Some(surrealdb_types::Value::Object(obj)) = items.first() else {
			return None;
		};
		obj
	} else if let surrealdb_types::Value::Object(obj) = val {
		obj
	} else {
		return None;
	};
	obj.get(column).and_then(extract_id_u64)
}

fn value_row_count(val: &surrealdb_types::Value) -> u64 {
	if let surrealdb_types::Value::Array(items) = val {
		items.len() as u64
	} else if matches!(val, surrealdb_types::Value::Object(_)) {
		1
	} else {
		0
	}
}

/// Unquote a single-quoted (or, when `!ansi_quotes`, double-quoted) MySQL string literal.
fn unquote_mysql_string(raw: &str, ansi_quotes: bool) -> Option<String> {
	let bytes = raw.as_bytes();
	if bytes.len() < 2 {
		return None;
	}
	let quote = bytes[0];
	if quote != b'\'' && (ansi_quotes || quote != b'"') {
		return None;
	}
	if *bytes.last()? != quote {
		return None;
	}
	let inner = &raw[1..raw.len() - 1];
	let qchar = quote as char;
	let mut out = String::with_capacity(inner.len());
	let mut chars = inner.chars().peekable();
	while let Some(c) = chars.next() {
		if c == qchar {
			if chars.peek() == Some(&qchar) {
				chars.next();
				out.push(qchar);
			} else {
				// Unescaped closing quote before end of token -> compound expression like `'a' ||
				// 'b'`.
				return None;
			}
		} else if c == '\\' {
			match chars.next() {
				Some('n') => out.push('\n'),
				Some('r') => out.push('\r'),
				Some('t') => out.push('\t'),
				Some('\\') => out.push('\\'),
				Some(other) => out.push(other),
				None => out.push('\\'),
			}
		} else {
			out.push(c);
		}
	}
	Some(out)
}

/// Whether a statement's answer reports `ER_LOCK_DEADLOCK` (1213): a row-lock deadlock or a
/// transaction conflict. MySQL rolls back the whole transaction of the statement it reports this
/// for. A lock-wait timeout (1205) is not one: like InnoDB with `innodb_rollback_on_timeout=OFF`,
/// it rolls back only the statement.
fn chose_as_deadlock_victim(
	res: &std::result::Result<Vec<surrealdb_rpc::QueryResult>, surrealdb_types::Error>,
) -> bool {
	match res {
		Err(e) => crate::error::ends_transaction(e),
		Ok(results) => {
			results.iter().any(|r| r.result.as_ref().is_err_and(crate::error::ends_transaction))
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_request_is_split_into_its_statements() {
		assert_eq!(
			split_statements("set @a = 1; select f(1;2), ';'; ").unwrap_or_default().len(),
			2
		);
		assert_eq!(split_statements("select 1").unwrap(), vec!["select 1"]);
		assert_eq!(split_statements("select 1; drop table t").unwrap().len(), 2);
	}

	#[test]
	fn user_state_statements_are_recognised() {
		assert!(acts_on_user_state("SET @a = 1"));
		assert!(acts_on_user_state("prepare s from 'select 1'"));
		assert!(acts_on_user_state(" /* c */ DROP  PREPARE s"));
		assert!(!acts_on_user_state("drop table t"));
		assert!(!acts_on_user_state("SET autocommit = 1"));
		assert!(!acts_on_user_state("select @a"));
	}

	#[test]
	fn the_first_statement_ends_at_the_first_semicolon_outside_parentheses_and_strings() {
		assert_eq!(
			split_first_statement("SET NAMES utf8mb4; SELECT 1"),
			Some(("SET NAMES utf8mb4", "SELECT 1"))
		);
		assert_eq!(
			split_first_statement("set @a = f(1;2), b = ';'; ; select 2"),
			Some(("set @a = f(1;2), b = ';'", "select 2"))
		);
		assert_eq!(
			split_first_statement("/* c; */ SET x = 1;SELECT 1").map(|(f, _)| f),
			Some("/* c; */ SET x = 1")
		);
		assert_eq!(split_first_statement("SET x = 1"), None);
		assert_eq!(split_first_statement("SET x = 1;"), None);
		assert_eq!(split_first_statement("SET x = 1;  ;"), None);
		assert_eq!(split_first_statement("; SELECT 1"), None);
	}

	#[test]
	fn first_keyword_skips_comments() {
		assert_eq!(first_keyword("  /* c */ -- x\n PREPARE s FROM 'x'"), "PREPARE");
		assert_eq!(first_keyword("# note\nset @a = 1"), "set");
		assert_eq!(first_keyword("execute;"), "execute");
		assert_eq!(first_keyword("/* open"), "");
	}

	#[test]
	fn the_words_that_classify_a_statement_are_read_past_comments() {
		assert_eq!(second_keyword("/* c */ DROP PREPARE s"), "PREPARE");
		assert_eq!(first_keyword("/* x /*! y */ SET @a = 1"), "SET");
		assert_eq!(first_keyword("-- c /*! d\n SET @a = 1"), "SET");
		assert_eq!(first_keyword("# c /*! d\n PREPARE s FROM 'x'"), "PREPARE");
		assert_eq!(second_keyword("/* /*! */ DROP PREPARE s"), "PREPARE");
		// An executable comment holds its statement once expanded, as `handle_query` does.
		let expanded = expand_executable_comments("/*!80000 SET @a = 1 */");
		assert_eq!(first_keyword(&expanded), "SET");
		assert!(acts_on_user_state(&expanded));
		let expanded = expand_executable_comments("/*!80000 PREPARE s FROM 'x' */");
		assert_eq!(first_keyword(&expanded), "PREPARE");
	}

	#[test]
	fn statements_that_prepare_are_not_preparable() {
		assert!(is_preparable("select 1"));
		assert!(!is_preparable("EXECUTE s"));
		assert!(!is_preparable(" /* c */ prepare t from 'select 1'"));
		assert!(!is_preparable("deallocate prepare s"));
		assert!(!is_preparable("DROP PREPARE s"));
		assert!(is_preparable("drop table t"));
		assert!(!is_preparable("LOCK TABLES t READ"));
		assert!(!is_preparable("use d"));
		assert!(!is_preparable("begin"));
	}

	#[test]
	fn set_assignments_are_split_at_top_level_commas() {
		assert_eq!(
			split_set_assignments("SET @a = f(1, 2), autocommit = 0, @b := 'x,y'").unwrap(),
			vec!["@a = f(1, 2)", "autocommit = 0", "@b := 'x,y'"]
		);
		assert_eq!(
			split_set_assignments("SET GLOBAL x = 1, @b = 2").unwrap(),
			vec!["GLOBAL x = 1", "@b = 2"]
		);
		assert_eq!(user_assignment("@a = 5 + 1"), Some(("a".to_string(), "5 + 1")));
		assert_eq!(user_assignment("@b:=7"), Some(("b".to_string(), "7")));
		assert_eq!(user_assignment("@'x y' = 5"), Some(("x y".to_string(), "5")));
		assert_eq!(user_assignment("@`q` = 'v'"), Some(("q".to_string(), "'v'")));
		assert_eq!(user_assignment("autocommit = 0"), None);
	}

	#[test]
	fn test_parse_mywire_set_dialect() {
		assert_eq!(parse_mywire_set_dialect("SET dialect = 'mysql'"), Some(Ok(Dialect::MySql)));
		assert_eq!(
			parse_mywire_set_dialect("set dialect='surrealql'"),
			Some(Ok(Dialect::SurrealQl))
		);
		assert_eq!(parse_mywire_set_dialect("SET dialect TO \"pgsql\""), Some(Ok(Dialect::PgSql)));
		assert_eq!(parse_mywire_set_dialect("SET dialect = gql"), Some(Ok(Dialect::Gql)));
		assert!(parse_mywire_set_dialect("SET dialect = unknown").unwrap().is_err());
		assert!(parse_mywire_set_dialect("SET autocommit = 1").is_none());
	}

	#[test]
	fn test_is_mysql_driver_noise_set() {
		assert!(is_mysql_driver_noise_set("SET autocommit = 1"));
		assert!(is_mysql_driver_noise_set("SET NAMES utf8mb4"));
		assert!(is_mysql_driver_noise_set("SET NAMES 'utf8mb4'"));
		assert!(is_mysql_driver_noise_set("SET SESSION sql_mode = 'TRADITIONAL'"));
		assert!(is_mysql_driver_noise_set("SET @@session.time_zone = 'UTC'"));
		assert!(is_mysql_driver_noise_set(
			"SET `character_set_client` = utf8mb4, `character_set_connection` = utf8mb4"
		));
		// Unmodelled/unhonoured settings return false
		assert!(is_mysql_driver_noise_set(
			"SET SESSION NET_READ_TIMEOUT= 86400, SESSION NET_WRITE_TIMEOUT= 86400"
		));
		assert!(!is_mysql_driver_noise_set("SET ROLE admin"));
		assert!(!is_mysql_driver_noise_set("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"));
		assert!(!is_mysql_driver_noise_set("SET arbitrary_setting = 1"));
		assert!(!is_mysql_driver_noise_set("SET autocommit = 1; CREATE pwned:1"));
		assert!(is_mysql_driver_noise_set("/* comment */ sEt\tautocommit = 1"));
	}

	/// The assignments of a `SET` are the ones the lexer reads: a comma, a quote or a parenthesis
	/// inside a value neither ends nor opens one.
	#[test]
	fn a_set_is_read_by_its_assignments_whatever_its_values_hold() {
		for sql in [
			"SET sql_mode = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES'",
			"SET sql_mode              = 'A,B,C'",
			"SET SQL_MODE='A,B', time_zone='+00:00'",
			"SET sql_mode = (SELECT CONCAT(@@sql_mode, ',PAD_CHAR_TO_FULL_LENGTH'))",
			"SET SESSION sql_mode = CONCAT('A', ',', 'B'), autocommit = 1",
			"SET information_schema_stats_expiry = 0",
			"SET SESSION information_schema_stats_expiry=default",
			"SET @@global.information_schema_stats_expiry = 5",
			"SET @@information_schema_stats_expiry := 5",
			"SET LOCAL INFORMATION_SCHEMA_STATS_EXPIRY = 5",
			"SET GLOBAL information_schema_stats_expiry = 5, SESSION sql_notes = 0",
		] {
			assert!(is_mysql_driver_noise_set(sql), "{sql:?}");
		}
		for sql in [
			"SET sql_mode = 'A,B', arbitrary_setting = 1",
			"SET 'a,b' = 1",
			"SET information_schema_stats_expiry",
			"SET information_schema_stats_expiry =",
			"SET SESSION GLOBAL information_schema_stats_expiry = 5",
			"SET sql_mode = 'open",
			"SET GLOBAL",
			"SET",
		] {
			assert!(!is_mysql_driver_noise_set(sql), "{sql:?}");
		}
	}

	#[test]
	fn the_variable_and_value_of_a_system_assignment_are_read_through_the_lexer() {
		fn read(part: &str) -> Option<(String, &str)> {
			system_assignment(part).map(|(name, value)| (name.to_ascii_lowercase(), value))
		}
		assert_eq!(read("sql_mode = 'A,B'"), Some(("sql_mode".to_owned(), "'A,B'")));
		assert_eq!(read("SESSION sql_mode := 1 + 2"), Some(("sql_mode".to_owned(), "1 + 2")));
		assert_eq!(read("LOCAL x=1"), Some(("x".to_owned(), "1")));
		assert_eq!(read("GLOBAL x = DEFAULT"), Some(("x".to_owned(), "DEFAULT")));
		assert_eq!(
			read("@@global.max_allowed_packet = 5"),
			Some(("max_allowed_packet".to_owned(), "5"))
		);
		assert_eq!(read("@@x=(SELECT 1)"), Some(("x".to_owned(), "(SELECT 1)")));
		assert_eq!(read("`x y` = 1"), Some(("x y".to_owned(), "1")));
		assert_eq!(read("autocommit = 0"), Some(("autocommit".to_owned(), "0")));
		for part in [
			"@a = 1",
			"x",
			"x =",
			"= 1",
			"SESSION",
			"SESSION x",
			"SESSION GLOBAL x = 1",
			"'x' = 1",
			"x = 'open",
			"",
		] {
			assert_eq!(read(part), None, "{part:?}");
		}
	}

	#[test]
	fn a_value_is_an_unquoted_word_when_mysql_reads_it_as_text() {
		for expr in ["ON", "off", "foo", "Fast", "STRICT", "x_1"] {
			assert!(is_unquoted_word(expr), "{expr:?}");
		}
		for expr in [
			"`x`", "'x'", "\"x\"", "5", "1.5", "TRUE", "false", "NULL", "default", "1 + 2", "a b",
			"@u", "@@x", "(x)", "",
		] {
			assert!(!is_unquoted_word(expr), "{expr:?}");
		}
	}

	#[test]
	fn a_literal_is_read_for_an_integer_variable_as_mysql_reads_it() {
		for (expr, expected) in [
			("0", Some(0)),
			("86400", Some(86_400)),
			(" 5 ", Some(5)),
			("-0", Some(0)),
			("+5", Some(5)),
			("-1", Some(-1)),
			("- 1", Some(-1)),
			("+ +5", Some(5)),
			("+-5", Some(-5)),
			("- +1", Some(-1)),
			("- -0", Some(0)),
			("TRUE", Some(1)),
			("false", Some(0)),
			("-TRUE", Some(-1)),
			("+TRUE", Some(1)),
			("-FALSE", Some(0)),
			("9223372036854775807", Some(i128::from(i64::MAX))),
			("9223372036854775808", Some(i128::from(i64::MAX) + 1)),
			("-9223372036854775808", Some(i128::from(i64::MIN))),
			("18446744073709551615", Some(i128::from(u64::MAX))),
			("-18446744073709551615", Some(-i128::from(u64::MAX))),
		] {
			assert_eq!(literal_integer(expr), Some(expected), "{expr}");
		}
		// A literal that is not an integer, and a negated negative integer, which is a decimal.
		for expr in [
			"1.5",
			"1.0",
			"-1.5",
			"+1.5",
			"1e3",
			"'5'",
			"-'5'",
			"''",
			"NULL",
			"-NULL",
			"0x10",
			"-0x10",
			"b'1'",
			"99999999999999999999",
			"- -1",
			"- - 1",
		] {
			assert_eq!(literal_integer(expr), Some(None), "{expr}");
		}
		// Anything else is for the engine to evaluate.
		for expr in ["1+1", "(5)", "-(1)", "LEAST(5,3)", "abc", "@x", "@@sql_mode", "DEFAULT", ""] {
			assert_eq!(literal_integer(expr), None, "{expr}");
		}
	}

	#[test]
	fn a_value_is_an_integer_to_a_variable_when_it_is_a_whole_number_or_a_boolean() {
		use surrealdb_types::{Number, Value};
		for (value, expected) in [
			(Value::Bool(true), 1),
			(Value::Bool(false), 0),
			(Value::Number(Number::Int(5)), 5),
			(Value::Number(Number::Int(-1)), -1),
			(Value::Number(Number::Int(i64::MIN)), i128::from(i64::MIN)),
			(Value::Number(Number::U64(u64::MAX)), i128::from(u64::MAX)),
			(Value::Number(Number::U8(7)), 7),
			(Value::Number(Number::I32(-7)), -7),
		] {
			assert_eq!(integer_value(&value), Some(expected), "{value:?}");
		}
		for value in [
			Value::Number(Number::Float(1.0)),
			Value::Number(Number::F32(1.0)),
			Value::String("5".to_owned()),
			Value::Null,
			Value::None,
		] {
			assert_eq!(integer_value(&value), None, "{value:?}");
		}
	}

	#[test]
	fn test_mysql_transaction_control() {
		assert_eq!(
			mysql_transaction_control("BEGIN"),
			Some(MyTxnOp::Begin {
				read_only: false,
			})
		);
		assert_eq!(
			mysql_transaction_control("BEGIN WORK;"),
			Some(MyTxnOp::Begin {
				read_only: false,
			})
		);
		assert_eq!(
			mysql_transaction_control("START TRANSACTION"),
			Some(MyTxnOp::Begin {
				read_only: false,
			})
		);
		assert_eq!(
			mysql_transaction_control("START TRANSACTION READ ONLY"),
			Some(MyTxnOp::Begin {
				read_only: true,
			})
		);
		assert_eq!(mysql_transaction_control("COMMIT"), Some(MyTxnOp::Commit));
		assert_eq!(mysql_transaction_control("COMMIT AND NO CHAIN"), Some(MyTxnOp::Commit));
		assert_eq!(mysql_transaction_control("ROLLBACK"), Some(MyTxnOp::Rollback));
		assert_eq!(mysql_transaction_control("ROLLBACK WORK"), Some(MyTxnOp::Rollback));
		assert_eq!(
			mysql_transaction_control("SAVEPOINT sp1"),
			Some(MyTxnOp::Savepoint("sp1".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("SAVEPOINT `sp_2`"),
			Some(MyTxnOp::Savepoint("sp_2".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("RELEASE SAVEPOINT sp1"),
			Some(MyTxnOp::ReleaseSavepoint("sp1".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("RELEASE sp1"),
			Some(MyTxnOp::ReleaseSavepoint("sp1".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("ROLLBACK TO SAVEPOINT sp1"),
			Some(MyTxnOp::RollbackSavepoint("sp1".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("ROLLBACK WORK TO sp1"),
			Some(MyTxnOp::RollbackSavepoint("sp1".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("/* comment */ SAVEPOINT sp1;"),
			Some(MyTxnOp::Savepoint("sp1".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("SAVEPOINT `a b`"),
			Some(MyTxnOp::Savepoint("a b".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("SAVEPOINT `sp\nCREATE pwned:1;`"),
			Some(MyTxnOp::Savepoint("sp\nCREATE pwned:1;".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("RELEASE SAVEPOINT `sp``2; --`"),
			Some(MyTxnOp::ReleaseSavepoint("sp`2; --".to_string()))
		);
		assert_eq!(
			mysql_transaction_control("ROLLBACK TO SAVEPOINT `sp\r\nCREATE pwned:2;`"),
			Some(MyTxnOp::RollbackSavepoint("sp\r\nCREATE pwned:2;".to_string()))
		);
		// Not a transaction control statement
		assert_eq!(mysql_transaction_control("SELECT 1"), None);
		assert_eq!(mysql_transaction_control("COMMIT; SELECT 1"), None);
		assert_eq!(mysql_transaction_control("SELECT 'BEGIN'"), None);
		assert_eq!(mysql_transaction_control("SELECT '/*'; BEGIN; SELECT '*/'"), None);
		assert_eq!(mysql_transaction_control("/* open BEGIN"), None);
	}

	#[test]
	fn a_transaction_statement_is_read_past_whatever_comments_hold() {
		let begin = Some(MyTxnOp::Begin {
			read_only: false,
		});
		for sql in [
			"/* /*! */ BEGIN",
			"/* x /*! y */ /* z */ BEGIN",
			"-- c /*! d\n BEGIN",
			"# c /*! d\n BEGIN",
			"BEGIN /* c */ WORK",
			"/* a */ BEGIN;",
			// An executable comment is the statement it holds, from either marker.
			"/*! BEGIN */",
			"/*!80000 BEGIN */",
			"/* a */ /*!80000 BEGIN WORK */;",
		] {
			assert_eq!(mysql_transaction_control(sql), begin, "{sql:?}");
		}
		// A version past the server's is a comment, so nothing is left.
		assert_eq!(mysql_transaction_control("/*!99999 BEGIN */"), None);
		for (sql, expected) in [
			("/* /*! */ COMMIT", MyTxnOp::Commit),
			("/*! COMMIT */", MyTxnOp::Commit),
			("-- c /*! d\n ROLLBACK", MyTxnOp::Rollback),
			("/*!80000 ROLLBACK */", MyTxnOp::Rollback),
			("/* /*! */ SAVEPOINT s", MyTxnOp::Savepoint("s".to_string())),
			("/*! RELEASE SAVEPOINT s */", MyTxnOp::ReleaseSavepoint("s".to_string())),
			("/*! ROLLBACK TO s */", MyTxnOp::RollbackSavepoint("s".to_string())),
		] {
			assert_eq!(mysql_transaction_control(sql), Some(expected), "{sql:?}");
		}
	}

	#[test]
	fn test_parse_autocommit_setting() {
		assert_eq!(parse_autocommit_setting("SET autocommit = 1"), Some(true));
		assert_eq!(parse_autocommit_setting("SET autocommit = 0"), Some(false));
		assert_eq!(parse_autocommit_setting("SET @@autocommit = 1"), Some(true));
		assert_eq!(parse_autocommit_setting("SET @@session.autocommit = 'OFF'"), Some(false));
		assert_eq!(parse_autocommit_setting("SET SESSION autocommit = ON"), Some(true));
		assert_eq!(parse_autocommit_setting("SET names utf8mb4"), None);
	}

	#[test]
	fn test_is_ddl_statement() {
		assert!(is_ddl_statement("CREATE TABLE users (id int)"));
		assert!(is_ddl_statement("DROP TABLE users"));
		assert!(is_ddl_statement("ALTER TABLE users ADD COLUMN age int"));
		assert!(is_ddl_statement("TRUNCATE TABLE users"));
		assert!(is_ddl_statement("/* comment */ CREATE TABLE t1 (id int)"));
		assert!(!is_ddl_statement("SELECT * FROM users"));
		assert!(!is_ddl_statement("INSERT INTO users VALUES (1)"));
	}

	#[test]
	fn a_ddl_statement_is_read_past_whatever_comments_hold() {
		for sql in [
			"/* /*! */ CREATE TABLE t (a int)",
			"-- c /*! d\nDROP TABLE t",
			"# c /*! d\nALTER TABLE t ADD COLUMN b int",
			"/*! CREATE TABLE t (a int) */",
			"/*!80000 TRUNCATE TABLE t */",
		] {
			assert!(is_ddl_statement(sql), "{sql:?}");
		}
		for sql in [
			"/* CREATE TABLE t (a int) */ SELECT 1",
			"SELECT 'CREATE'",
			"-- CREATE\nSELECT 1",
			"/*!99999 CREATE TABLE t (a int) */ SELECT 1",
			"/*! SELECT 1 */",
			"/* open CREATE TABLE t (a int)",
			"",
		] {
			assert!(!is_ddl_statement(sql), "{sql:?}");
		}
	}

	#[test]
	fn test_may_mutate_credentials() {
		assert!(may_mutate_credentials("CREATE USER 'alice'@'%' IDENTIFIED BY 'pw'"));
		assert!(may_mutate_credentials("DROP USER 'alice'@'%'"));
		assert!(may_mutate_credentials("ALTER USER 'alice'@'%' IDENTIFIED BY 'newpw'"));
		assert!(may_mutate_credentials("GRANT ALL ON *.* TO 'alice'@'%'"));
		assert!(may_mutate_credentials("REVOKE ALL ON *.* FROM 'alice'@'%'"));
		assert!(may_mutate_credentials("DEFINE USER alice ON ROOT PASSWORD 'pw' ROLES OWNER"));
		assert!(may_mutate_credentials("REMOVE USER alice ON ROOT"));
		assert!(!may_mutate_credentials("CREATE TABLE users (id int)"));
		assert!(!may_mutate_credentials("SELECT * FROM users"));
	}

	/// A statement that can change credentials is never read as harmless because of the text
	/// around it: what a comment, a string or an executable comment holds decides nothing but
	/// which statements there are.
	#[test]
	fn a_credential_statement_is_found_whatever_the_comments_around_it() {
		for sql in [
			"/* x /*! y */ ALTER USER bob IDENTIFIED BY 'x'",
			"/* /*! */ GRANT ALL ON db.* TO bob",
			"-- c /*! d\nCREATE USER bob",
			"# c /*! d\nDROP USER bob",
			"/*! ALTER USER bob IDENTIFIED BY 'x' */",
			"/*!80000 DROP USER bob */",
			"/*!80000 GRANT ALL ON db.* TO bob */",
			"/* a */ /*! SET PASSWORD = 'x' */",
			"SET PASSWORD = 'x'",
			"SET PASSWORD FOR bob = 'x'",
			"RENAME USER bob TO alice",
			"CREATE ROLE r",
			"CREATE OR REPLACE USER bob",
			"SELECT 1; /*! GRANT ALL ON db.* TO bob */",
			"SELECT 1;\n-- c\nREVOKE ALL ON db.* FROM bob",
			// A comment mark in a string, or a `--` that no space follows, hides nothing.
			"SELECT '/*'; GRANT ALL ON db.* TO bob; SELECT '*/'",
			"SELECT '--'; GRANT ALL ON db.* TO bob",
			"SELECT 1--1; GRANT ALL ON db.* TO bob",
			"SELECT '#'; ALTER USER bob IDENTIFIED BY 'x'",
			// Text that is not MySQL's, which the lexer splits differently from the engine that
			// runs it, hides nothing.
			"--c\nDEFINE USER bob ON ROOT PASSWORD 'x'",
			"//c\nDEFINE USER bob ON ROOT PASSWORD 'x'",
			"IF true { DEFINE USER bob ON ROOT PASSWORD 'x' }",
			"{ GRANT ALL ON db.* TO bob }",
			"LET $a = 1; DEFINE ACCESS a ON DATABASE TYPE RECORD",
			"(REMOVE USER bob ON ROOT)",
			// Text the lexer refuses is answered as if it could.
			"/* open",
			"/*! GRANT ALL ON db.* TO bob",
			"SELECT 'open",
		] {
			assert!(may_mutate_credentials(sql), "{sql:?}");
		}
		for sql in [
			"/* GRANT ALL ON db.* TO bob */ SELECT 1",
			"-- ALTER USER bob\nSELECT 1",
			"# DROP USER bob\nSELECT 1",
			"SELECT 'GRANT ALL ON db.* TO bob'",
			"/*!99999 GRANT ALL ON db.* TO bob */ SELECT 1",
			"SET @password = 1",
			"SET autocommit = 0",
			"UPDATE users SET password = 'x' WHERE id = 1",
			"UPDATE users SET name = 'x', password = 'y'",
			"SELECT user, role, access FROM t",
			"SHOW GRANTS FOR bob",
			"ALTER TABLE users ADD COLUMN user int",
			"ALTER TABLE users ADD COLUMN age int",
			"CREATE TABLE role (id int)",
			"",
		] {
			assert!(!may_mutate_credentials(sql), "{sql:?}");
		}
	}

	#[test]
	fn test_extract_dml_counts() {
		// Empty array
		let empty = surrealdb_types::Value::Array(surrealdb_types::Array::new());
		assert_eq!(extract_dml_counts(&empty), (0, 0));

		// Object with integer ID
		let mut obj = surrealdb_types::Object::new();
		obj.insert(
			"id".to_string(),
			surrealdb_types::Value::Number(surrealdb_types::Number::Int(42)),
		);
		let (aff, id) = extract_dml_counts(&surrealdb_types::Value::Object(obj.clone()));
		assert_eq!(aff, 1);
		assert_eq!(id, 42);

		// Array of objects
		let arr = surrealdb_types::Value::Array(
			vec![
				surrealdb_types::Value::Object(obj),
				surrealdb_types::Value::Object(surrealdb_types::Object::new()),
			]
			.into(),
		);
		let (aff, id) = extract_dml_counts(&arr);
		assert_eq!(aff, 2);
		assert_eq!(id, 42);
	}
}
