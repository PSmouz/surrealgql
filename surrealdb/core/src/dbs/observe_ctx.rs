//! Core-side glue building observability event context from a [`Session`].
//!
//! The observability event types live in the leaf `surrealdb-observe` crate,
//! which cannot depend on [`Session`] (a `dbs` type). These `From<&Session>`
//! conversions therefore live here, in core, next to the type they read.
//!
//! All three conversions enforce the same tenant-attribution rules:
//! - Anonymous sessions (`Level::No`) map `namespace`, `database`, and `user` to `None` so
//!   unauthenticated callers cannot forge tenant attribution or widen metric-label cardinality via
//!   client-supplied `Surreal-NS` / `Surreal-DB` headers, `/ns/{ns}/db/{db}` paths, or pre-signin
//!   `USE` calls.
//! - Record-access principals collapse `user` to a fixed `<record>` sentinel (record ids are
//!   unbounded and must never widen metric-label cardinality) while preserving the authenticated
//!   `namespace` and `database`.
//! - Everything else carries the authenticated `namespace`, `database`, and actor id.

use std::net::IpAddr;

use super::Session;
use crate::observe::{HttpRequestEventCtx, NetworkBytesEventCtx, TenantIdentity};

/// Extract `(namespace, database)` only when the session carries an
/// authenticated principal. Anonymous (`Level::No`) sessions may hold
/// unvalidated client-supplied `Surreal-NS` / `Surreal-DB` header, path scope,
/// or `USE` values and must never surface them as tenant labels.
pub(crate) fn session_ns_db(sess: &Session) -> (Option<String>, Option<String>) {
	if sess.au.is_anon() {
		(None, None)
	} else {
		(sess.ns.clone(), sess.db.clone())
	}
}

/// Collapse a session's authenticated principal into a bounded `user` label.
fn session_user(sess: &Session) -> Option<String> {
	if sess.au.is_anon() {
		None
	} else if sess.au.is_record() {
		Some("<record>".to_owned())
	} else {
		Some(sess.au.id().to_owned())
	}
}

/// Parse the session's stored client IP, if it parses cleanly. Proxy headers
/// can include trailing port specifiers; a parse failure leaves the field
/// `None` rather than corrupting it.
fn session_client_ip(sess: &Session) -> Option<IpAddr> {
	sess.ip.as_deref().and_then(|raw| raw.parse::<IpAddr>().ok())
}

impl From<&Session> for TenantIdentity {
	/// Build a [`TenantIdentity`] from a [`Session`], omitting tenant fields
	/// when the session is anonymous.
	fn from(sess: &Session) -> Self {
		let (namespace, database) = session_ns_db(sess);
		Self {
			namespace,
			database,
			user: session_user(sess),
			session_id: sess.id,
			client_ip: session_client_ip(sess),
		}
	}
}

impl From<&Session> for NetworkBytesEventCtx {
	/// Build a ctx from a [`Session`], omitting tenant fields when the session
	/// is anonymous.
	fn from(sess: &Session) -> Self {
		let (namespace, database) = session_ns_db(sess);
		Self {
			namespace,
			database,
			user: session_user(sess),
		}
	}
}

impl From<&Session> for HttpRequestEventCtx {
	/// Build a ctx from a [`Session`], carrying the session id and client IP
	/// alongside the authenticated tenant fields (omitted when anonymous).
	fn from(sess: &Session) -> Self {
		let (namespace, database) = session_ns_db(sess);
		Self {
			namespace,
			database,
			user: session_user(sess),
			session_id: sess.id,
			client_ip: session_client_ip(sess),
		}
	}
}

#[cfg(test)]
mod network_ctx_from_session {
	use std::sync::Arc;

	use crate::dbs::Session;
	use crate::iam::{Auth, Role};
	use crate::observe::{HttpRequestEventCtx, NetworkBytesEventCtx};

	#[test]
	fn root_user_populates_user() {
		let sess = Session {
			au: Arc::new(Auth::for_root(Role::Owner)),
			..Session::default()
		}
		.with_ns("acme")
		.with_db("prod");
		let ctx = NetworkBytesEventCtx::from(&sess);
		assert_eq!(ctx.namespace.as_deref(), Some("acme"));
		assert_eq!(ctx.database.as_deref(), Some("prod"));
		// `Auth::for_root` sets the actor id to `system_auth`.
		assert_eq!(ctx.user.as_deref(), Some("system_auth"));
	}

	#[test]
	fn record_principal_collapses_to_sentinel() {
		// Use a record-shaped principal id; the helper MUST NOT
		// surface it verbatim because record ids are unbounded.
		let sess = Session {
			au: Arc::new(Auth::for_record("user:abc123".to_owned(), "acme", "prod", "web")),
			..Session::default()
		};
		let ctx = NetworkBytesEventCtx::from(&sess);
		assert_eq!(ctx.user.as_deref(), Some("<record>"));
		assert!(
			!ctx.user.as_ref().unwrap().contains("abc123"),
			"record id leaked into ctx.user: {:?}",
			ctx.user
		);
	}

	#[test]
	fn anonymous_session_drops_tenant_fields() {
		let sess = Session::default().with_ns("forged-ns").with_db("forged-db");

		let net = NetworkBytesEventCtx::from(&sess);
		assert!(net.namespace.is_none());
		assert!(net.database.is_none());
		assert!(net.user.is_none());

		let http = HttpRequestEventCtx::from(&sess);
		assert!(http.namespace.is_none());
		assert!(http.database.is_none());
		assert!(http.user.is_none());
	}

	#[test]
	fn ns_db_carry_through_verbatim_for_authenticated_session() {
		let sess = Session {
			au: Arc::new(Auth::for_db(Role::Viewer, "a-ns", "a-db")),
			..Session::default()
		}
		.with_ns("a-ns")
		.with_db("a-db");
		let ctx = NetworkBytesEventCtx::from(&sess);
		assert_eq!(ctx.namespace.as_deref(), Some("a-ns"));
		assert_eq!(ctx.database.as_deref(), Some("a-db"));
	}
}

#[cfg(test)]
mod tenant_identity_projections {
	//! Coverage for the `TenantIdentity::to_{rpc,auth}_ctx`
	//! projections used by the RPC dispatch site.
	//!
	//! These projections preserve the `From<&Session>` collapsing rule
	//! (anonymous -> `None`, record-access -> `<record>` sentinel, else ->
	//! actor id) so per-tenant dimensional dashboards and audit destinations
	//! never receive raw record-access principal ids and never see synthetic
	//! empty-string users for unauthenticated traffic.

	use std::sync::Arc;

	use crate::dbs::Session;
	use crate::iam::{Auth, Role};
	use crate::observe::TenantIdentity;

	#[test]
	fn rpc_ctx_collapses_record_principal() {
		let sess = Session {
			au: Arc::new(Auth::for_record("user:abc123".to_owned(), "acme", "prod", "web")),
			..Session::default()
		};
		let identity = TenantIdentity::from(&sess);
		let rpc = identity.to_rpc_ctx();
		assert_eq!(rpc.user.as_deref(), Some("<record>"));
		assert!(
			!rpc.user.as_ref().unwrap().contains("abc123"),
			"record id leaked into rpc ctx.user: {:?}",
			rpc.user
		);
	}

	#[test]
	fn auth_ctx_collapses_record_principal() {
		let sess = Session {
			au: Arc::new(Auth::for_record("user:abc123".to_owned(), "acme", "prod", "web")),
			..Session::default()
		};
		let identity = TenantIdentity::from(&sess);
		let auth = identity.to_auth_ctx();
		assert_eq!(auth.user.as_deref(), Some("<record>"));
		assert!(
			!auth.user.as_ref().unwrap().contains("abc123"),
			"record id leaked into auth ctx.user: {:?}",
			auth.user
		);
	}

	#[test]
	fn projections_drop_tenant_fields_for_anonymous() {
		let sess = Session::default().with_ns("forged-ns").with_db("forged-db");
		let identity = TenantIdentity::from(&sess);
		assert!(identity.namespace.is_none(), "anonymous session must not surface namespace");
		assert!(identity.database.is_none(), "anonymous session must not surface database");
		assert!(identity.user.is_none(), "anonymous session must not surface user");

		let stmt = identity.to_statement_ctx(None);
		let query = identity.to_query_ctx();
		let txn = identity.to_transaction_ctx();
		let rpc = identity.to_rpc_ctx();
		let auth = identity.to_auth_ctx();
		for (name, ns, db, user) in [
			("statement", stmt.namespace, stmt.database, stmt.user),
			("query", query.namespace, query.database, query.user),
			("transaction", txn.namespace, txn.database, txn.user),
			("rpc", rpc.namespace, rpc.database, rpc.user),
			("auth", auth.namespace, auth.database, auth.user),
		] {
			assert!(ns.is_none(), "{name} ctx leaked anonymous namespace: {ns:?}");
			assert!(db.is_none(), "{name} ctx leaked anonymous database: {db:?}");
			assert!(user.is_none(), "{name} ctx leaked anonymous user: {user:?}");
		}
	}

	#[test]
	fn projections_carry_root_user_id() {
		let sess = Session {
			au: Arc::new(Auth::for_root(Role::Owner)),
			..Session::default()
		}
		.with_ns("acme")
		.with_db("prod");
		let identity = TenantIdentity::from(&sess);
		let rpc = identity.to_rpc_ctx();
		let auth = identity.to_auth_ctx();
		assert_eq!(rpc.namespace.as_deref(), Some("acme"));
		assert_eq!(rpc.database.as_deref(), Some("prod"));
		assert_eq!(rpc.user.as_deref(), Some("system_auth"));
		assert_eq!(auth.user.as_deref(), Some("system_auth"));
	}
}
