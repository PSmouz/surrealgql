//! MySQL wire protocol server implementation for SurrealDB.
//!
//! Lets any standard MySQL client (mysql CLI, JDBC, Python, Go, Node.js, PHP drivers)
//! connect to SurrealDB and execute queries over the MySQL client/server protocol.

#![recursion_limit = "512"]

#[macro_use]
extern crate tracing;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock, Mutex};

use common::time::Instant;
use surrealdb_core::ctx::CancelHandle;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_iam::{Auth, Level};
use tls::TlsAcceptor;
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(feature = "tls")]
pub use tokio_rustls;
use tokio_util::sync::CancellationToken;
#[cfg(feature = "listener")]
use {
	anyhow::{Context as _, Result},
	axum_server::tls_rustls::RustlsConfig,
	std::path::PathBuf,
	std::time::Duration,
	tokio::net::{TcpListener, TcpStream},
	tokio::sync::Semaphore,
	tokio::time::sleep,
	tokio_rustls::rustls::ServerConfig,
};

pub mod auth;
mod cells;
pub mod codec;
pub mod conn;
pub mod constants;
mod error;
mod load_data;
mod locks;
pub mod msg;
mod performance_schema;
pub mod query;
mod rsa_auth;
mod show;
mod sql_text;
pub mod tls;
pub mod typing;
mod uservars;

pub use conn::Connection;

pub const LOG: &str = "surrealdb::mywire";

/// Start of the listener, forced by `start`; `COM_STATISTICS` reports its elapsed time as the
/// server uptime.
static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);

pub(crate) fn uptime() -> std::time::Duration {
	STARTED.elapsed()
}

/// A bidirectional byte stream a connection is served over.
///
/// On native targets the stream is `Send` so a connection can run on a multi-threaded runtime; on
/// `wasm32` it need not be, because the host's sockets are bound to one thread.
#[cfg(not(target_arch = "wasm32"))]
pub trait Io: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static {}
/// A bidirectional byte stream a connection is served over (single-threaded targets).
#[cfg(target_arch = "wasm32")]
pub trait Io: AsyncRead + AsyncWrite + Unpin + 'static {}

#[cfg(feature = "listener")]
impl Io for TcpStream {}

/// The type-erased stream a connection runs on.
pub type BoxedIo = Pin<Box<dyn Io>>;

/// The future an [`Authenticator`] returns.
#[cfg(not(target_arch = "wasm32"))]
pub type AuthFuture<'a> = Pin<Box<dyn Future<Output = Option<Session>> + Send + 'a>>;
/// The future an [`Authenticator`] returns (single-threaded targets).
#[cfg(target_arch = "wasm32")]
pub type AuthFuture<'a> = Pin<Box<dyn Future<Output = Option<Session>> + 'a>>;

/// What a client presented in the authentication exchange.
pub struct AuthRequest<'a> {
	/// The user name from the handshake response.
	pub user: &'a str,
	/// The password the client sent in clear, which is only asked for over TLS.
	pub password: &'a str,
	/// The namespace the handshake selected, if any.
	pub namespace: Option<&'a str>,
	/// The database the handshake selected, if any.
	pub database: Option<&'a str>,
}

/// Judges the credentials of a connection in place of the datastore's own users.
///
/// `authenticate` receives the session the connection built so far (address and id set, no
/// authentication) and returns it with the authenticated subject, or `None` to refuse. A connection
/// with an authenticator authenticates only by the full exchange, with the password sent in clear
/// over TLS (`caching_sha2_password` full authentication, or `mysql_clear_password`), accepts no
/// loopback exception, never consults or fills the fast-authentication cache, and refuses the
/// anonymous user.
#[cfg(not(target_arch = "wasm32"))]
pub trait Authenticator: Send + Sync {
	fn authenticate<'a>(&'a self, base: &'a Session, request: AuthRequest<'a>) -> AuthFuture<'a>;
}
/// Judges the credentials of a connection in place of the datastore's own users (single-threaded
/// targets).
#[cfg(target_arch = "wasm32")]
pub trait Authenticator {
	fn authenticate<'a>(&'a self, base: &'a Session, request: AuthRequest<'a>) -> AuthFuture<'a>;
}

/// How the stream a connection is served over begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
	/// A fresh connection: the server sends the initial handshake packet.
	Greet,
	/// The initial handshake packet was already sent, with this connection id, before the stream
	/// was handed over; the next bytes are the client's first response (usually an `SSLRequest`).
	Greeted {
		connection_id: u32,
	},
	/// The greeting was sent and the client's TLS was ended before the stream was handed over: the
	/// next bytes are the client's handshake response in clear, which the connection treats as
	/// encrypted. For a host that terminates TLS itself.
	Secured {
		connection_id: u32,
	},
}

/// State a host shares among the connections it serves with [`serve`]: the process list that
/// `KILL` and `COM_PROCESS_KILL` reach, the named locks of `GET_LOCK`, and the cache of fast
/// authentications. Connections given different `Shared` cannot signal one another.
pub struct Shared {
	processes: Arc<ProcessRegistry>,
	named_locks: Arc<locks::NamedLocks>,
	auth_cache: Arc<auth::FastAuthCache>,
}

impl Shared {
	/// Build shared state whose named locks coordinate cluster-wide via `ds`, renewing their
	/// leases until `shutdown` fires.
	pub fn with_datastore(ds: Arc<Datastore>, shutdown: CancellationToken) -> Self {
		Self {
			processes: Arc::new(ProcessRegistry::default()),
			named_locks: locks::NamedLocks::with_datastore(ds, shutdown),
			auth_cache: Arc::new(auth::FastAuthCache::new()),
		}
	}
}

/// What `serve` needs beyond the stream and the datastore.
pub struct ServeOptions {
	/// The client's address, used for the session and for logging.
	pub peer: SocketAddr,
	/// The TLS acceptor, or `None` to refuse `SSLRequest`.
	pub tls: Option<Arc<TlsAcceptor>>,
	/// How the stream begins.
	pub start: Start,
	/// Whether the datastore accepts connections.
	pub ready: Arc<AtomicBool>,
	/// Closes the connection when cancelled.
	pub shutdown: CancellationToken,
	/// Judges credentials; `None` uses the datastore's users.
	pub authenticator: Option<Arc<dyn Authenticator>>,
	/// State shared with the other connections of this process.
	pub shared: Arc<Shared>,
}

/// The authentication nonce of a greeting built by [`greeting_packet`]. A connection handed over
/// with [`Start::Greeted`] never verifies a scramble against it, so it carries no secret.
pub const GREETING_NONCE: [u8; 20] = *b"earth-sql-greeting-1";

/// The initial handshake packet, header included (sequence 0), that a front end sends to the client
/// before handing the connection over with [`Start::Greeted`]. It advertises TLS support, so the
/// client answers with an `SSLRequest`.
pub fn greeting_packet(connection_id: u32) -> Vec<u8> {
	// Keep the externally-replicated Earth SQL-front greeting capabilities pinned byte-for-byte.
	const GREETED_CAPABILITIES: u32 = (constants::DEFAULT_SERVER_CAPABILITIES
		& !(constants::CLIENT_LOCAL_FILES | constants::CLIENT_SESSION_TRACK))
		| constants::CLIENT_SSL;
	let handshake = msg::HandshakeV10 {
		server_version: surrealdb_sqlplan::MYSQL_SERVER_VERSION.to_string(),
		connection_id,
		auth_plugin_data: GREETING_NONCE,
		capabilities: GREETED_CAPABILITIES,
		character_set: constants::CHARSET_UTF8MB4_GENERAL_CI as u8,
		status_flags: constants::SERVER_STATUS_AUTOCOMMIT,
		auth_plugin_name: auth::AUTH_PLUGIN_CACHING_SHA2_PASSWORD.to_string(),
	};
	let payload = handshake.serialize();
	let mut packet = Vec::with_capacity(payload.len() + 4);
	packet.extend_from_slice(&(payload.len() as u32).to_le_bytes()[..3]);
	packet.push(0);
	packet.extend_from_slice(&payload);
	packet
}

/// Shared registry of active MySQL connections supporting `KILL [CONNECTION | QUERY] <id>` and
/// `COM_PROCESS_KILL`.
///
/// Every entry records who its connection acts as, and [`ProcessRegistry::kill`] signals a
/// connection only for a caller allowed to (see [`may_kill`]). Connection ids are sequential, so
/// the id of a connection grants nothing.
#[derive(Default)]
pub(crate) struct ProcessRegistry {
	entries: Mutex<HashMap<u32, ProcessEntry>>,
}

struct ProcessEntry {
	cancel: CancelHandle,
	kill_conn: CancellationToken,
	owner: ProcessOwner,
}

/// Who a registered connection acts as: its authenticated principal and its selected
/// namespace and database.
pub(crate) struct ProcessOwner {
	pub(crate) auth: Arc<Auth>,
	pub(crate) ns: Option<String>,
	pub(crate) db: Option<String>,
}

impl ProcessOwner {
	pub(crate) fn of(session: &Session) -> Self {
		Self {
			auth: Arc::clone(&session.au),
			ns: session.ns.clone(),
			db: session.db.clone(),
		}
	}

	/// The level a connection's work is confined to. An authenticated principal is confined to
	/// its own level whatever it selects; an anonymous one, which has no level of its own, to the
	/// namespace and database it selected, or to the root when it selected none.
	fn scope(&self) -> Level {
		match self.auth.level() {
			Level::No => match (&self.ns, &self.db) {
				(Some(ns), Some(db)) => Level::Database(ns.clone(), db.clone()),
				(Some(ns), None) => Level::Namespace(ns.clone()),
				(None, _) => Level::Root,
			},
			level @ (Level::Root
			| Level::Namespace(_)
			| Level::Database(..)
			| Level::Record(..)) => level.clone(),
		}
	}
}

/// The answer of [`ProcessRegistry::kill`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KillOutcome {
	/// The connection was signalled.
	Killed,
	/// No connection with that id is active (`ER_NO_SUCH_THREAD`, 1094).
	UnknownThread,
	/// The caller may not signal that connection (`ER_KILL_DENIED_ERROR`, 1095).
	NotOwner,
}

/// Whether `caller` may cancel the query of, or end, a connection owned by `target`.
///
/// - With authentication disabled, an anonymous caller holds every right, as it does for queries.
/// - Any principal may signal its own connections: the same user id at the same level. A user of
///   the same name at another level is another user.
/// - An `OWNER` may signal any connection confined to its level or below it: a root owner every
///   connection, a namespace owner the connections in its namespace, a database owner those in its
///   database. A connection of a principal at a higher level is never inside a lower level,
///   whatever namespace or database it selected.
/// - Nothing else may: an anonymous caller with authentication enabled, an `EDITOR` or `VIEWER` on
///   another user's connection, and a record user on another record's.
pub(crate) fn may_kill(caller: &Auth, target: &ProcessOwner, auth_enabled: bool) -> bool {
	if caller.is_anon() {
		return !auth_enabled;
	}
	if caller.id() == target.auth.id() && caller.level() == target.auth.level() {
		return true;
	}
	caller.has_owner_role() && target.scope().sublevel_of(caller.level())
}

impl ProcessRegistry {
	pub(crate) fn register(
		&self,
		connection_id: u32,
		cancel: CancelHandle,
		kill_conn: CancellationToken,
		owner: ProcessOwner,
	) {
		self.entries.lock().unwrap_or_else(|e| e.into_inner()).insert(
			connection_id,
			ProcessEntry {
				cancel,
				kill_conn,
				owner,
			},
		);
	}

	pub(crate) fn update_cancel(&self, connection_id: u32, cancel: CancelHandle) {
		if let Some(entry) =
			self.entries.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&connection_id)
		{
			entry.cancel = cancel;
		}
	}

	/// Record who `connection_id` acts as after it re-authenticates or selects a database.
	pub(crate) fn update_owner(&self, connection_id: u32, owner: ProcessOwner) {
		if let Some(entry) =
			self.entries.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&connection_id)
		{
			entry.owner = owner;
		}
	}

	pub(crate) fn unregister(&self, connection_id: u32) {
		self.entries.lock().unwrap_or_else(|e| e.into_inner()).remove(&connection_id);
	}

	/// Cancel the active query (and unless `query_only`, end the connection) of `connection_id`
	/// on behalf of `caller`. The owner is judged under the same lock that signals the
	/// connection, so a target that re-authenticates concurrently is judged as one principal.
	pub(crate) fn kill(
		&self,
		connection_id: u32,
		query_only: bool,
		caller: &Auth,
		auth_enabled: bool,
	) -> KillOutcome {
		let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
		let Some(entry) = guard.get(&connection_id) else {
			return KillOutcome::UnknownThread;
		};
		if !may_kill(caller, &entry.owner, auth_enabled) {
			return KillOutcome::NotOwner;
		}
		entry.cancel.trip();
		if !query_only {
			entry.kill_conn.cancel();
		}
		KillOutcome::Killed
	}
}

/// Serve one MySQL connection over `stream` until it ends.
///
/// The caller owns admission (connection limits) and accepting; this runs the protocol: handshake,
/// TLS upgrade, authentication and the command loop, against `ds`.
#[tracing::instrument(level = "debug", skip_all, fields(peer = %options.peer))]
pub async fn serve<S: Io>(stream: S, ds: Arc<Datastore>, options: ServeOptions) {
	conn::handle(
		Box::pin(stream),
		options.peer,
		ds,
		options.ready,
		options.shutdown,
		None,
		options.tls,
		Arc::clone(&options.shared.auth_cache),
		Arc::clone(&options.shared.named_locks),
		Arc::clone(&options.shared.processes),
		options.start,
		options.authenticator,
	)
	.await;
}

#[cfg(feature = "listener")]
const MAX_CONNECTIONS: usize = 1024;

/// Build the TLS acceptor for the MySQL listener from the server certificate
/// configuration.
///
/// MySQL has no ALPN protocol, so the listener advertises none rather than
/// inheriting the HTTP server's defaults. A TLS server that advertises ALPN
/// protocols aborts the handshake with `no_application_protocol` when the
/// client offers a list sharing none of them; with an empty list the client's
/// ALPN offer is ignored and the handshake completes with no protocol selected.
#[cfg(feature = "listener")]
fn mysql_tls_acceptor(config: &RustlsConfig) -> TlsAcceptor {
	let mut server = ServerConfig::clone(&config.get_inner());
	server.alpn_protocols.clear();
	TlsAcceptor::from(Arc::new(server))
}

/// Bind the MySQL wire protocol listener and spawn its accept loop.
///
/// Binding happens before returning so startup fails loudly if the address
/// is unavailable; the accept loop then runs until `shutdown` fires.
#[cfg(feature = "listener")]
pub async fn start(
	addr: SocketAddr,
	ds: Arc<Datastore>,
	ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	crt: Option<PathBuf>,
	key: Option<PathBuf>,
) -> Result<SocketAddr> {
	start_with_max_connections(addr, ds, ready, shutdown, crt, key, MAX_CONNECTIONS).await
}

/// Bind the MySQL wire protocol listener with a custom connection limit.
#[cfg(feature = "listener")]
pub async fn start_with_max_connections(
	addr: SocketAddr,
	ds: Arc<Datastore>,
	ready: Arc<AtomicBool>,
	shutdown: CancellationToken,
	crt: Option<PathBuf>,
	key: Option<PathBuf>,
	max_connections: usize,
) -> Result<SocketAddr> {
	let acceptor = match (crt, key) {
		(Some(crt), Some(key)) => {
			let config = RustlsConfig::from_pem_file(&crt, &key)
				.await
				.with_context(|| "Failed to load the MySQL TLS certificate and key")?;
			Some(Arc::new(mysql_tls_acceptor(&config)))
		}
		_ => {
			warn!(
				target: LOG,
				"The MySQL wire protocol is serving plaintext connections; \
				 configure --web-crt/--web-key to enable TLS"
			);
			None
		}
	};

	let listener = TcpListener::bind(addr)
		.await
		.with_context(|| format!("Failed to bind the MySQL listener on {addr}"))?;

	LazyLock::force(&STARTED);
	let bound_addr = listener.local_addr()?;
	info!(target: LOG, "Started MySQL wire protocol server on {bound_addr}");

	let semaphore = Arc::new(Semaphore::new(max_connections));
	let shared = Shared::with_datastore(Arc::clone(&ds), shutdown.clone());

	tokio::spawn(async move {
		let mut backoff = std::time::Duration::from_millis(5);
		loop {
			tokio::select! {
				biased;
				_ = shutdown.cancelled() => {
					info!(target: LOG, "MySQL listener on {bound_addr} shutting down");
					break;
				}
				accept_res = listener.accept() => {
					match accept_res {
						Ok((stream, peer)) => {
							backoff = std::time::Duration::from_millis(5);
							let _ = stream.set_nodelay(true);

							let permit = match Arc::clone(&semaphore).try_acquire_owned() {
								Ok(p) => p,
								Err(_) => {
									warn!(target: LOG, "Max MySQL connections reached ({max_connections}); rejecting {peer}");
									let mut stream = stream;
									let err_pkt = msg::ErrPacket::general(1040, b"08004", "Too many connections");
									let mut writer = codec::PacketWriter::new(&mut stream);
									let _ = writer.write_packet(0, &err_pkt.serialize()).await;
									continue;
								}
							};

							let conn_ds = Arc::clone(&ds);
							let conn_ready = Arc::clone(&ready);
							let conn_shutdown = shutdown.clone();
							let conn_acceptor = acceptor.clone();
							let conn_auth_cache = Arc::clone(&shared.auth_cache);
							let conn_named_locks = Arc::clone(&shared.named_locks);
							let conn_processes = Arc::clone(&shared.processes);

							tokio::spawn(async move {
								debug!(target: LOG, "Accepted MySQL connection from {peer}");
								conn::handle(
									Box::pin(stream),
									peer,
									conn_ds,
									conn_ready,
									conn_shutdown,
									Some(permit),
									conn_acceptor,
									conn_auth_cache,
									conn_named_locks,
									conn_processes,
									Start::Greet,
									None,
								)
								.await;
							});
						}
						Err(err) => {
							warn!(target: LOG, "Failed to accept MySQL connection on {bound_addr}: {err}");
							backoff = (backoff * 2).min(Duration::from_millis(1000));
							sleep(backoff).await;
						}
					}
				}
			}
		}
	});

	Ok(bound_addr)
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use surrealdb_iam::{Actor, Auth, Level, Role};

	use super::{ProcessOwner, may_kill};

	fn user(id: &str, role: Role, level: Level) -> Auth {
		Auth::new(Actor::new(id.to_owned(), vec![role], level))
	}

	fn owner(auth: Auth, ns: Option<&str>, db: Option<&str>) -> ProcessOwner {
		ProcessOwner {
			auth: Arc::new(auth),
			ns: ns.map(str::to_owned),
			db: db.map(str::to_owned),
		}
	}

	fn db(ns: &str, db: &str) -> Level {
		Level::Database(ns.to_owned(), db.to_owned())
	}

	#[test]
	fn a_user_of_the_same_name_at_another_level_is_another_user() {
		let root_alice = user("alice", Role::Viewer, Level::Root);
		let db_alice = owner(user("alice", Role::Viewer, db("t", "t")), Some("t"), Some("t"));
		assert!(!may_kill(&root_alice, &db_alice, true));
		let same = owner(user("alice", Role::Viewer, Level::Root), None, None);
		assert!(may_kill(&root_alice, &same, true));
	}

	#[test]
	fn an_owner_reaches_only_its_own_level_and_below() {
		let ns_owner = user("o", Role::Owner, Level::Namespace("t".to_owned()));
		let in_ns = owner(user("v", Role::Viewer, db("t", "x")), Some("t"), Some("x"));
		let other_ns = owner(user("v", Role::Viewer, db("u", "x")), Some("u"), Some("x"));
		// A root principal that selected the owner's namespace is still outside it.
		let root = owner(user("root", Role::Owner, Level::Root), Some("t"), Some("x"));
		assert!(may_kill(&ns_owner, &in_ns, true));
		assert!(!may_kill(&ns_owner, &other_ns, true));
		assert!(!may_kill(&ns_owner, &root, true));
		let ns_editor = user("e", Role::Editor, Level::Namespace("t".to_owned()));
		assert!(!may_kill(&ns_editor, &in_ns, true));
	}

	#[test]
	fn an_anonymous_connection_is_scoped_by_its_selection() {
		let db_owner = user("o", Role::Owner, db("t", "t"));
		let anon_in = owner(Auth::default(), Some("t"), Some("t"));
		let anon_none = owner(Auth::default(), None, None);
		assert!(may_kill(&db_owner, &anon_in, true));
		assert!(!may_kill(&db_owner, &anon_none, true));
		// An anonymous caller holds every right only while authentication is disabled.
		assert!(!may_kill(&Auth::default(), &anon_in, true));
		assert!(may_kill(&Auth::default(), &anon_none, false));
	}
}
