//! End-to-end HTTP authentication tests under transient storage unavailability.
//!
//! Serves the community router over a fault-injecting storage backend to verify
//! that KVS refusals during authentication (transaction open, user lookup,
//! `AUTHENTICATE` / `CONTEXT` evaluation, signin, and cookie refresh) return
//! `503 Service Unavailable` without clearing `surreal_token` cookies, while
//! genuine credential failures continue to return `401 Unauthorized` and clear
//! dead cookies.

#![allow(clippy::absolute_paths)]
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use common::future::BoxFut;
use reqwest::{Client, Method, Response, StatusCode};
use surrealdb_cnf::ConfigMap;
use surrealdb_core::CommunityComposer;
use surrealdb_core::kvs::{Datastore, TransactionBuilderFactory, TransactionBuilderParts};
use surrealdb_kvs::{
	Error as KvsError, Key, KeyRange, KeysResult, Metrics, Result as KvsResult, ScanResult,
	Transactable, TransactionBuilder, TransactionType, Val,
};
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_server::RouterFactory;
use surrealdb_server::ntw::{RouterOptions, SurrealRouter};
use surrealdb_server::rpc::RpcState;
use tokio_util::sync::CancellationToken;

const USER: &str = "root";
const PASS: &str = "root";
const APP: &str = "http://app.test";

#[derive(Clone, Copy)]
enum Fault {
	None,
	RefuseOpen,
	FailOpenAt(usize),
	FailReadAt(usize),
	FailCommit,
	Readonly,
	IndeterminateCommit,
}

struct FaultState {
	mode: Mutex<Fault>,
	opens: AtomicUsize,
	reads: AtomicUsize,
}

impl FaultState {
	fn new() -> Arc<Self> {
		Arc::new(Self {
			mode: Mutex::new(Fault::None),
			opens: AtomicUsize::new(0),
			reads: AtomicUsize::new(0),
		})
	}

	fn set(&self, fault: Fault) {
		self.opens.store(0, Ordering::SeqCst);
		self.reads.store(0, Ordering::SeqCst);
		*self.mode.lock().expect("fault mutex") = fault;
	}

	fn check_open(&self) -> KvsResult<()> {
		match *self.mode.lock().expect("fault mutex") {
			Fault::RefuseOpen => Err(KvsError::Datastore(
				"surrealds: node 1 does not serve transactions: a recovery driver owns the log"
					.to_string(),
			)),
			Fault::FailOpenAt(target) => {
				let idx = self.opens.fetch_add(1, Ordering::SeqCst);
				if idx >= target {
					Err(KvsError::Datastore(
						"surrealds: node 1 does not serve transactions: a recovery driver owns the log"
							.to_string(),
					))
				} else {
					Ok(())
				}
			}
			Fault::Readonly => Err(KvsError::TransactionReadonly),
			Fault::IndeterminateCommit => {
				Err(KvsError::CommitOutcomeUnknown("surrealds: fate unknown".to_string()))
			}
			Fault::None | Fault::FailReadAt(_) | Fault::FailCommit => Ok(()),
		}
	}

	fn check_commit(&self) -> KvsResult<()> {
		if matches!(*self.mode.lock().expect("fault mutex"), Fault::FailCommit) {
			return Err(KvsError::Datastore(
				"surrealds: the sequencer refused a routed request: epoch changed".to_string(),
			));
		}
		Ok(())
	}

	fn check_read(&self) -> KvsResult<()> {
		if let Fault::FailReadAt(target) = *self.mode.lock().expect("fault mutex") {
			let idx = self.reads.fetch_add(1, Ordering::SeqCst);
			if idx >= target {
				return Err(KvsError::Datastore(
					"surrealds: the sequencer refused a routed request: epoch changed".to_string(),
				));
			}
		}
		Ok(())
	}
}

struct FaultyBuilder {
	inner: Box<dyn TransactionBuilder>,
	state: Arc<FaultState>,
}

struct FaultyTx {
	inner: Box<dyn Transactable>,
	state: Arc<FaultState>,
}

impl TransactionBuilder for FaultyBuilder {
	fn name(&self) -> &'static str {
		self.inner.name()
	}

	fn new_transaction(
		&self,
		write: TransactionType,
	) -> BoxFut<'_, KvsResult<(Box<dyn Transactable>, bool)>> {
		Box::pin(async move {
			self.state.check_open()?;
			let (inner, local) = self.inner.new_transaction(write).await?;
			let tx: Box<dyn Transactable> = Box::new(FaultyTx {
				inner,
				state: Arc::clone(&self.state),
			});
			Ok((tx, local))
		})
	}

	fn shutdown(&self) -> BoxFut<'_, KvsResult<()>> {
		self.inner.shutdown()
	}

	fn register_metrics(&self) -> Option<Metrics> {
		self.inner.register_metrics()
	}

	fn collect_u64_metric(&self, metric: &str) -> Option<u64> {
		self.inner.collect_u64_metric(metric)
	}
}

impl Transactable for FaultyTx {
	fn kind(&self) -> &'static str {
		self.inner.kind()
	}
	fn sole_writer(&self) -> bool {
		self.inner.sole_writer()
	}
	fn closed(&self) -> bool {
		self.inner.closed()
	}
	fn writeable(&self) -> bool {
		self.inner.writeable()
	}
	fn cancel<'a>(&'a self) -> BoxFut<'a, KvsResult<()>> {
		self.inner.cancel()
	}
	fn commit<'a>(&'a self) -> BoxFut<'a, KvsResult<()>> {
		Box::pin(async move {
			if self.inner.writeable() {
				self.state.check_commit()?;
			}
			self.inner.commit().await
		})
	}
	fn exists<'a>(&'a self, key: Key<'a>, version: Option<u64>) -> BoxFut<'a, KvsResult<bool>> {
		Box::pin(async move {
			self.state.check_read()?;
			self.inner.exists(key, version).await
		})
	}
	fn get<'a>(&'a self, key: Key<'a>, version: Option<u64>) -> BoxFut<'a, KvsResult<Option<Val>>> {
		Box::pin(async move {
			self.state.check_read()?;
			self.inner.get(key, version).await
		})
	}
	fn getu<'a>(&'a self, key: Key<'a>) -> BoxFut<'a, KvsResult<Option<Val>>> {
		Box::pin(async move {
			self.state.check_read()?;
			self.inner.getu(key).await
		})
	}
	fn shared_locked_reads(&self) -> bool {
		self.inner.shared_locked_reads()
	}
	fn set<'a>(&'a self, key: Key<'a>, val: Val) -> BoxFut<'a, KvsResult<()>> {
		self.inner.set(key, val)
	}
	fn put<'a>(&'a self, key: Key<'a>, val: Val) -> BoxFut<'a, KvsResult<()>> {
		self.inner.put(key, val)
	}
	fn putc<'a>(&'a self, key: Key<'a>, val: Val, chk: Option<Val>) -> BoxFut<'a, KvsResult<()>> {
		self.inner.putc(key, val, chk)
	}
	fn del<'a>(&'a self, key: Key<'a>) -> BoxFut<'a, KvsResult<()>> {
		self.inner.del(key)
	}
	fn delc<'a>(&'a self, key: Key<'a>, chk: Option<&'a [u8]>) -> BoxFut<'a, KvsResult<()>> {
		self.inner.delc(key, chk)
	}
	fn delr<'a>(&'a self, rng: KeyRange<'a>) -> BoxFut<'a, KvsResult<()>> {
		self.inner.delr(rng)
	}
	fn clrr<'a>(&'a self, rng: KeyRange<'a>) -> BoxFut<'a, KvsResult<()>> {
		self.inner.clrr(rng)
	}
	fn keys<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, KvsResult<KeysResult>> {
		self.inner.keys(rng, limit, skip, version)
	}
	fn keysr<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, KvsResult<KeysResult>> {
		self.inner.keysr(rng, limit, skip, version)
	}
	fn scan<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, KvsResult<ScanResult>> {
		Box::pin(async move {
			self.state.check_read()?;
			self.inner.scan(rng, limit, skip, version).await
		})
	}
	fn scanr<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, KvsResult<ScanResult>> {
		Box::pin(async move {
			self.state.check_read()?;
			self.inner.scanr(rng, limit, skip, version).await
		})
	}
	fn new_save_point(&self) -> BoxFut<'_, KvsResult<()>> {
		self.inner.new_save_point()
	}
	fn release_last_save_point(&self) -> BoxFut<'_, KvsResult<()>> {
		self.inner.release_last_save_point()
	}
	fn rollback_to_save_point(&self) -> BoxFut<'_, KvsResult<()>> {
		self.inner.rollback_to_save_point()
	}
}

struct FaultyComposer(Arc<FaultState>);

impl TransactionBuilderFactory for FaultyComposer {
	type RouterState = ();

	async fn new_transaction_builder(
		&self,
		path: &str,
		canceller: CancellationToken,
		config: ConfigMap,
	) -> anyhow::Result<TransactionBuilderParts<Self::RouterState>> {
		let parts = CommunityComposer().new_transaction_builder(path, canceller, config).await?;
		Ok(TransactionBuilderParts::without_router_state(Box::new(FaultyBuilder {
			inner: parts.builder,
			state: Arc::clone(&self.0),
		})))
	}

	fn path_valid(&self, v: &str) -> anyhow::Result<String> {
		CommunityComposer().path_valid(v)
	}
}

impl RouterFactory for FaultyComposer {
	fn configure_router(_router_state: Self::RouterState) -> Router<Arc<RpcState>> {
		CommunityComposer::configure_router(())
	}
}

struct TestServer {
	address: SocketAddr,
	faults: Arc<FaultState>,
	canceller: CancellationToken,
	handle: axum_server::Handle<SocketAddr>,
}

impl Drop for TestServer {
	fn drop(&mut self) {
		self.canceller.cancel();
		self.handle.shutdown();
	}
}

impl TestServer {
	async fn start() -> Self {
		let faults = FaultState::new();
		let (send, recv) = surrealdb_core::channel::bounded(128);
		let datastore = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_notify(send)
			.with_auth(true)
			.build_with_factory_path("memory", FaultyComposer(Arc::clone(&faults)))
			.await
			.expect("datastore");
		datastore.initialise_credentials(USER, PASS).await.expect("root credentials");

		let canceller = CancellationToken::new();
		let options = RouterOptions {
			cookie_auth: true,
			allow_origin: vec![APP.to_string()],
			..RouterOptions::default()
		};
		let router =
			SurrealRouter::build::<FaultyComposer>(options, datastore, recv, canceller.clone(), ())
				.await
				.expect("router");
		router.spawn_notifications();
		let handle = axum_server::Handle::new();
		let app = router.into_router();
		tokio::spawn({
			let handle = handle.clone();
			async move {
				axum_server::bind("127.0.0.1:0".parse().expect("address"))
					.handle(handle)
					.serve(app.into_make_service_with_connect_info::<SocketAddr>())
					.await
					.ok();
			}
		});
		let address = handle.listening().await.expect("server bound");
		Self {
			address,
			faults,
			canceller,
			handle,
		}
	}

	fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
		Client::new().request(method, format!("http://{}{path}", self.address))
	}

	fn sql(&self) -> reqwest::RequestBuilder {
		self.request(Method::POST, "/sql")
			.header("Content-Type", "text/plain")
			.header("Accept", "application/json")
			.body("INFO FOR ROOT;")
	}

	async fn signin_bearer(&self, body: &str) -> String {
		let res = self
			.request(Method::POST, "/signin")
			.header("Accept", "application/json")
			.body(body.to_string())
			.send()
			.await
			.expect("signin");
		assert_eq!(res.status(), StatusCode::OK);
		let json: serde_json::Value = res.json().await.expect("json");
		json["token"].as_str().expect("token").to_string()
	}

	async fn signin_cookie(&self) -> String {
		let res = self
			.request(Method::POST, "/signin/cookie")
			.header("Origin", APP)
			.header("Accept", "application/json")
			.body(format!(r#"{{"user":"{USER}","pass":"{PASS}"}}"#))
			.send()
			.await
			.expect("signin cookie");
		assert_eq!(res.status(), StatusCode::OK);
		let set = set_cookies(&res);
		assert_eq!(set.len(), 1, "{set:?}");
		set[0].split(';').next().expect("cookie pair").to_string()
	}
}

fn set_cookies(res: &Response) -> Vec<String> {
	res.headers()
		.get_all("set-cookie")
		.iter()
		.map(|v| v.to_str().expect("ascii cookie").to_string())
		.collect()
}

fn with_big_stack<F, Fut>(body: F)
where
	F: FnOnce() -> Fut + Send + 'static,
	Fut: std::future::Future<Output = ()>,
{
	std::thread::Builder::new()
		.stack_size(24 * 1024 * 1024)
		.spawn(move || {
			let runtime = tokio::runtime::Builder::new_multi_thread()
				.enable_all()
				.worker_threads(2)
				.thread_stack_size(24 * 1024 * 1024)
				.build()
				.expect("test runtime");
			runtime.block_on(body());
		})
		.expect("spawn test thread")
		.join()
		.expect("test thread");
}

#[test]
fn bearer_and_basic_auth_return_503_when_kvs_unavailable_and_401_on_invalid_auth() {
	with_big_stack(|| async {
		let server = TestServer::start().await;

		// Set up namespace, database, and record-access principals alongside root.
		let setup = server
			.request(Method::POST, "/sql")
			.basic_auth(USER, Some(PASS))
			.header("Content-Type", "text/plain")
			.header("Accept", "application/json")
			.body(
				"DEFINE NAMESPACE ns1; USE NS ns1; \
				 DEFINE USER ns_u ON NAMESPACE PASSWORD 'secret' ROLES OWNER; \
				 DEFINE DATABASE db1; USE DB db1; \
				 DEFINE USER db_u ON DATABASE PASSWORD 'secret' ROLES OWNER; \
				 DEFINE TABLE acct SCHEMALESS PERMISSIONS FULL; \
				 CREATE acct:1 SET active = true; \
				 DEFINE ACCESS rec_ac ON DATABASE TYPE RECORD \
				 SIGNIN (SELECT * FROM acct WHERE id = acct:1) \
				 AUTHENTICATE (IF $auth.active { RETURN $auth.id }) \
				 DURATION FOR TOKEN 1h, FOR SESSION 1h;",
			)
			.send()
			.await
			.expect("setup");
		assert_eq!(setup.status(), StatusCode::OK);

		let root_jwt =
			server.signin_bearer(&format!(r#"{{"user":"{USER}","pass":"{PASS}"}}"#)).await;
		let ns_jwt = server.signin_bearer(r#"{"ns":"ns1","user":"ns_u","pass":"secret"}"#).await;
		let db_jwt =
			server.signin_bearer(r#"{"ns":"ns1","db":"db1","user":"db_u","pass":"secret"}"#).await;
		let rec_jwt = server.signin_bearer(r#"{"ns":"ns1","db":"db1","ac":"rec_ac"}"#).await;

		// Healthy baseline: root bearer JWT executes `INFO FOR ROOT` with 200 OK.
		let ok_res = server.sql().bearer_auth(&root_jwt).send().await.expect("healthy bearer");
		assert_eq!(ok_res.status(), StatusCode::OK);

		// Transient KVS failures during Bearer JWT verification return 503 with Retry-After,
		// without leaking raw storage engine text in the body.
		for fault in [
			Fault::RefuseOpen,
			Fault::Readonly,
			Fault::FailReadAt(0),
			Fault::FailReadAt(1),
			Fault::FailReadAt(2),
		] {
			for (label, jwt, ns, db) in [
				("root", &root_jwt, None, None),
				("ns", &ns_jwt, Some("ns1"), None),
				("db", &db_jwt, Some("ns1"), Some("db1")),
				("rec", &rec_jwt, Some("ns1"), Some("db1")),
			] {
				server.faults.set(fault);
				let mut req = server
					.request(Method::POST, "/sql")
					.header("Content-Type", "text/plain")
					.header("Accept", "application/json")
					.bearer_auth(jwt)
					.body("RETURN 1;");
				if let Some(ns) = ns {
					req = req.header("Surreal-NS", ns);
				}
				if let Some(db) = db {
					req = req.header("Surreal-DB", db);
				}
				let res = req.send().await.expect("bearer under fault");
				if res.status() != StatusCode::OK {
					assert_eq!(
						res.status(),
						StatusCode::SERVICE_UNAVAILABLE,
						"{label} bearer under fault must return 503, not {}",
						res.status()
					);
					assert_eq!(
						res.headers().get("retry-after").and_then(|v| v.to_str().ok()),
						Some("1"),
						"{label} retryable 503 must advertise Retry-After: 1"
					);
					let body = res.text().await.expect("body");
					assert!(
						!body.contains("surrealds:"),
						"503 response body must not leak internal storage details: {body}"
					);
				}
			}
		}

		// Basic auth and POST /signin likewise return 503 when storage is unavailable.
		server.faults.set(Fault::RefuseOpen);
		let basic_res = server.sql().basic_auth(USER, Some(PASS)).send().await.expect("basic");
		assert_eq!(basic_res.status(), StatusCode::SERVICE_UNAVAILABLE);

		let signin_res = server
			.request(Method::POST, "/signin")
			.header("Accept", "application/json")
			.body(format!(r#"{{"user":"{USER}","pass":"{PASS}"}}"#))
			.send()
			.await
			.expect("signin under fault");
		assert_eq!(signin_res.status(), StatusCode::SERVICE_UNAVAILABLE);

		// Indeterminate commit outcome returns 503 without Retry-After.
		server.faults.set(Fault::IndeterminateCommit);
		let unknown_res = server.sql().bearer_auth(&root_jwt).send().await.expect("unknown");
		assert_eq!(unknown_res.status(), StatusCode::SERVICE_UNAVAILABLE);
		assert!(unknown_res.headers().get("retry-after").is_none());

		// Malformed JWT is rejected before touching KVS and still returns 401 even during a fault.
		server.faults.set(Fault::RefuseOpen);
		let malformed = server.sql().bearer_auth("garbage").send().await.expect("malformed");
		assert_eq!(malformed.status(), StatusCode::UNAUTHORIZED);

		// Recovery: once storage is healthy again, the existing JWT immediately succeeds.
		server.faults.set(Fault::None);
		let recovered = server.sql().bearer_auth(&root_jwt).send().await.expect("recovered");
		assert_eq!(recovered.status(), StatusCode::OK);
		let body: serde_json::Value = recovered.json().await.expect("json");
		assert_eq!(body[0]["status"], "OK");

		// Genuine auth failures when healthy still return 401 Unauthorized.
		let bad_basic = server.sql().basic_auth(USER, Some("wrong")).send().await.expect("bad");
		assert_eq!(bad_basic.status(), StatusCode::UNAUTHORIZED);

		// Removing `db_u` makes its previously issued JWT fail with 401 Unauthorized.
		let drop_user = server
			.request(Method::POST, "/sql")
			.basic_auth(USER, Some(PASS))
			.header("Surreal-NS", "ns1")
			.header("Surreal-DB", "db1")
			.body("REMOVE USER db_u ON DATABASE;")
			.send()
			.await
			.expect("drop db_u");
		assert_eq!(drop_user.status(), StatusCode::OK);

		let removed_jwt_res = server
			.request(Method::POST, "/sql")
			.header("Surreal-NS", "ns1")
			.header("Surreal-DB", "db1")
			.bearer_auth(&db_jwt)
			.body("RETURN 1;")
			.send()
			.await
			.expect("removed user bearer");
		assert_eq!(removed_jwt_res.status(), StatusCode::UNAUTHORIZED);
	});
}

#[test]
fn cookie_auth_returns_503_without_clearing_cookie_when_kvs_unavailable() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let cookie = server.signin_cookie().await;

		// Healthy baseline: cookie authenticates as root.
		let ok_res = server
			.sql()
			.header("Origin", APP)
			.header("Cookie", &cookie)
			.send()
			.await
			.expect("healthy cookie");
		assert_eq!(ok_res.status(), StatusCode::OK);
		assert!(set_cookies(&ok_res).is_empty());

		// Under KVS unavailability (both transaction-open refusal and mid-transaction read
		// refusal), cookie verification returns 503 and emits NO Set-Cookie header so the
		// session survives.
		for fault in [Fault::RefuseOpen, Fault::FailReadAt(0), Fault::Readonly] {
			server.faults.set(fault);
			let res = server
				.sql()
				.header("Origin", APP)
				.header("Cookie", &cookie)
				.send()
				.await
				.expect("cookie under fault");
			assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
			assert!(
				set_cookies(&res).is_empty(),
				"transient KVS failure must never clear surreal_token: {:?}",
				set_cookies(&res)
			);
		}

		// Recovery: the preserved cookie authenticates as root once KVS is healthy again.
		server.faults.set(Fault::None);
		let recovered = server
			.sql()
			.header("Origin", APP)
			.header("Cookie", &cookie)
			.send()
			.await
			.expect("recovered cookie");
		assert_eq!(recovered.status(), StatusCode::OK);
		let body: serde_json::Value = recovered.json().await.expect("json");
		assert_eq!(body[0]["status"], "OK");

		// Genuine invalid cookie when healthy still yields anonymous session and clears the cookie.
		let invalid_cookie = server
			.sql()
			.header("Origin", APP)
			.header("Cookie", "surreal_token=garbage")
			.send()
			.await
			.expect("invalid cookie");
		assert_eq!(invalid_cookie.status(), StatusCode::OK);
		let cleared = set_cookies(&invalid_cookie);
		assert_eq!(cleared.len(), 1, "{cleared:?}");
		assert!(cleared[0].starts_with("surreal_token=;"), "{cleared:?}");
		assert!(cleared[0].contains("Max-Age=0"), "{cleared:?}");
		let anon_body: serde_json::Value = invalid_cookie.json().await.expect("json");
		assert_eq!(anon_body[0]["status"], "ERR");
	});
}

#[test]
fn cookie_refresh_returns_503_when_kvs_unavailable_and_preserves_refresh_grant() {
	with_big_stack(|| async {
		let server = TestServer::start().await;

		let setup = server
			.request(Method::POST, "/sql")
			.basic_auth(USER, Some(PASS))
			.header("Content-Type", "text/plain")
			.header("Accept", "application/json")
			.body(
				"DEFINE NAMESPACE t; USE NS t; DEFINE DATABASE t; USE DB t; \
				 DEFINE ACCESS acc ON DATABASE TYPE RECORD \
				 SIGNUP (CREATE user SET email = $email) WITH REFRESH \
				 DURATION FOR GRANT 1h, FOR TOKEN 1h, FOR SESSION 1h;",
			)
			.send()
			.await
			.expect("setup refresh access");
		assert_eq!(setup.status(), StatusCode::OK);

		let signup_res = server
			.request(Method::POST, "/signup/cookie")
			.header("Origin", APP)
			.header("Accept", "application/json")
			.body(r#"{"ns":"t","db":"t","ac":"acc","email":"a@b.test"}"#)
			.send()
			.await
			.expect("signup cookie");
		assert_eq!(signup_res.status(), StatusCode::OK);
		let initial = set_cookies(&signup_res);
		assert_eq!(initial.len(), 2, "{initial:?}");
		let refresh_pair = initial[1].split(';').next().expect("refresh pair").to_string();

		// During storage unavailability, POST /signup and POST /signup/cookie return sanitized 503.
		server.faults.set(Fault::RefuseOpen);
		let signup_fault = server
			.request(Method::POST, "/signup")
			.header("Accept", "application/json")
			.body(r#"{"ns":"t","db":"t","ac":"acc","email":"fault@b.test"}"#)
			.send()
			.await
			.expect("signup under fault");
		assert_eq!(signup_fault.status(), StatusCode::SERVICE_UNAVAILABLE);
		assert_eq!(
			signup_fault.headers().get("retry-after").and_then(|v| v.to_str().ok()),
			Some("1")
		);
		let signup_fault_body = signup_fault.text().await.expect("signup fault text");
		assert!(
			!signup_fault_body.contains("surrealds:"),
			"signup 503 leaked raw storage detail: {signup_fault_body}"
		);

		let signup_cookie_fault = server
			.request(Method::POST, "/signup/cookie")
			.header("Origin", APP)
			.header("Accept", "application/json")
			.body(r#"{"ns":"t","db":"t","ac":"acc","email":"fault2@b.test"}"#)
			.send()
			.await
			.expect("signup cookie under fault");
		assert_eq!(signup_cookie_fault.status(), StatusCode::SERVICE_UNAVAILABLE);
		assert!(set_cookies(&signup_cookie_fault).is_empty());

		// If SIGNUP commits its record write (tx 0 = catalog read, tx 1 = SIGNUP write) and
		// storage fails in the post-signup refresh-grant write (tx 2), 503 omits Retry-After
		// so non-idempotent signup is not auto-replayed.
		server.faults.set(Fault::FailOpenAt(2));
		let post_signup_fault = server
			.request(Method::POST, "/signup")
			.header("Accept", "application/json")
			.body(r#"{"ns":"t","db":"t","ac":"acc","email":"partial@b.test"}"#)
			.send()
			.await
			.expect("post-signup fault");
		assert_eq!(post_signup_fault.status(), StatusCode::SERVICE_UNAVAILABLE);
		assert!(post_signup_fault.headers().get("retry-after").is_none());

		// If /signup/cookie commits both SIGNUP and its grant (txs 0..=2) and storage fails on
		// the post-commit catalog read in token_cookies (tx 3), the response still succeeds and
		// delivers the access cookie rather than discarding an already-committed signup.
		server.faults.set(Fault::FailOpenAt(3));
		let post_commit_cookie = server
			.request(Method::POST, "/signup/cookie")
			.header("Origin", APP)
			.header("Accept", "application/json")
			.body(r#"{"ns":"t","db":"t","ac":"acc","email":"besteffort@b.test"}"#)
			.send()
			.await
			.expect("post-commit cookie lookup fault");
		assert_eq!(post_commit_cookie.status(), StatusCode::OK);
		let best_effort_cookies = set_cookies(&post_commit_cookie);
		assert_eq!(best_effort_cookies.len(), 1, "{best_effort_cookies:?}");
		assert!(best_effort_cookies[0].starts_with("surreal_token="), "{best_effort_cookies:?}");

		// During storage unavailability (both open refusal and rotation write-commit refusal),
		// POST /refresh/cookie returns 503 with no Set-Cookie and leaves the grant unspent.
		for fault in [Fault::RefuseOpen, Fault::FailCommit] {
			server.faults.set(fault);
			let fault_res = server
				.request(Method::POST, "/refresh/cookie")
				.header("Origin", APP)
				.header("Accept", "application/json")
				.header("Cookie", &refresh_pair)
				.send()
				.await
				.expect("refresh under fault");
			assert_eq!(fault_res.status(), StatusCode::SERVICE_UNAVAILABLE);
			assert!(set_cookies(&fault_res).is_empty());
		}

		// Once storage recovers, the same refresh cookie rotates cleanly.
		server.faults.set(Fault::None);
		let ok_res = server
			.request(Method::POST, "/refresh/cookie")
			.header("Origin", APP)
			.header("Accept", "application/json")
			.header("Cookie", &refresh_pair)
			.send()
			.await
			.expect("refresh after recovery");
		assert_eq!(ok_res.status(), StatusCode::OK);
		assert_eq!(set_cookies(&ok_res).len(), 2);
	});
}
