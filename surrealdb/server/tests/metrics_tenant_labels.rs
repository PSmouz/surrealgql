//! Regression tests for issue #2754: unauthenticated `Surreal-NS` /
//! `Surreal-DB` headers and `/ns/{ns}/db/{db}` path parameters must never flow
//! into HTTP, network, RPC, query, or GraphQL metric labels, while
//! authenticated sessions continue emitting their `namespace` and `database`
//! labels.

#![allow(clippy::absolute_paths)]
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use opentelemetry_prometheus_text_exporter::PrometheusExporter;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use reqwest::{Client, Method, StatusCode};
use serde_json::json;
use surrealdb_core::CommunityComposer;
use surrealdb_core::kvs::Datastore;
use surrealdb_observe::{
	ExecutionObserver, FanOutObserver, HttpRequestEvent, HttpRequestEventCtx, NetworkBytesEvent,
	NetworkBytesEventCtx, QueryEvent, QueryEventCtx, RpcEvent, RpcEventCtx, StatementEvent,
	StatementEventCtx, TransactionEvent, TransactionEventCtx,
};
use surrealdb_rpc::capabilities::{Capabilities, Targets};
use surrealdb_server::ntw::{Readiness, RouterOptions, SurrealRouter};
use surrealdb_server::observe::{MetricsObserver, MetricsState, ObservabilityRuntime};
use tokio_util::sync::CancellationToken;

const ROOT_USER: &str = "root";
const ROOT_PASS: &str = "root";

#[derive(Default)]
struct CapturingObserver {
	http_events: Mutex<Vec<HttpRequestEventCtx>>,
	network_events: Mutex<Vec<NetworkBytesEventCtx>>,
	rpc_events: Mutex<Vec<RpcEventCtx>>,
	query_events: Mutex<Vec<QueryEventCtx>>,
	statement_events: Mutex<Vec<StatementEventCtx>>,
	transaction_events: Mutex<Vec<TransactionEventCtx>>,
}

impl CapturingObserver {
	fn clear(&self) {
		self.http_events.lock().expect("lock").clear();
		self.network_events.lock().expect("lock").clear();
		self.rpc_events.lock().expect("lock").clear();
		self.query_events.lock().expect("lock").clear();
		self.statement_events.lock().expect("lock").clear();
		self.transaction_events.lock().expect("lock").clear();
	}
}

impl ExecutionObserver for CapturingObserver {
	fn on_http_request_complete(&self, event: &HttpRequestEvent) {
		self.http_events.lock().expect("lock").push(event.ctx.clone());
	}

	fn on_network_bytes(&self, event: &NetworkBytesEvent) {
		self.network_events.lock().expect("lock").push(event.ctx.clone());
	}

	fn on_rpc_complete(&self, event: &RpcEvent) {
		self.rpc_events.lock().expect("lock").push(event.ctx.clone());
	}

	fn on_query_complete(&self, event: &QueryEvent) {
		self.query_events.lock().expect("lock").push(event.ctx.clone());
	}

	fn on_statement_complete(&self, event: &StatementEvent) {
		self.statement_events.lock().expect("lock").push(event.ctx.clone());
	}

	fn on_transaction_complete(&self, event: &TransactionEvent) {
		self.transaction_events.lock().expect("lock").push(event.ctx.clone());
	}
}

struct MetricsTestServer {
	address: SocketAddr,
	exporter: PrometheusExporter,
	provider: SdkMeterProvider,
	captured: Arc<CapturingObserver>,
	canceller: CancellationToken,
	handle: axum_server::Handle<SocketAddr>,
}

impl Drop for MetricsTestServer {
	fn drop(&mut self) {
		self.canceller.cancel();
		self.handle.shutdown();
		let _ = self.provider.shutdown();
	}
}

impl MetricsTestServer {
	async fn start(guest_access: bool) -> Self {
		let exporter = PrometheusExporter::builder().build();
		let provider = SdkMeterProvider::builder().with_reader(exporter.clone()).build();
		let runtime = ObservabilityRuntime::builder(provider.clone())
			.with_prometheus_exporter(exporter.clone())
			.build();
		let metrics_obs = Arc::new(MetricsObserver::new(&runtime).expect("metrics observer"));
		let captured = Arc::new(CapturingObserver::default());
		let fan_out = Arc::new(FanOutObserver::new(vec![
			Arc::clone(&metrics_obs) as Arc<dyn ExecutionObserver>,
			Arc::clone(&captured) as Arc<dyn ExecutionObserver>,
		]));

		let (send, recv) = surrealdb_core::channel::bounded(128);
		let capabilities =
			Capabilities::all().with_experimental(Targets::All).with_guest_access(guest_access);
		let datastore = Datastore::builder()
			.with_capabilities(capabilities)
			.with_observer(fan_out)
			.without_maintenance_tasks()
			.with_notify(send)
			.with_auth(true)
			.build_with_path("memory")
			.await
			.expect("datastore");
		datastore.initialise_credentials(ROOT_USER, ROOT_PASS).await.expect("root credentials");
		captured.clear();

		let canceller = CancellationToken::new();
		let readiness = Readiness {
			ready: Arc::new(AtomicBool::new(true)),
			max_heartbeat_age: None,
		};
		let metrics_state = MetricsState {
			exporter: exporter.clone(),
			observer: Arc::clone(&metrics_obs),
		};
		let router = SurrealRouter::build_with_metrics::<CommunityComposer>(
			RouterOptions::default(),
			datastore,
			recv,
			canceller.clone(),
			(),
			Some(metrics_state),
			readiness,
		)
		.await
		.unwrap_or_else(|e| panic!("router: {e}"));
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
		let address = handle.listening().await.expect("the server to bind");
		Self {
			address,
			exporter,
			provider,
			captured,
			canceller,
			handle,
		}
	}

	fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
		Client::new().request(method, format!("http://{}{path}", self.address))
	}

	fn dump_raw_prometheus(&self) -> String {
		let mut buf = Vec::with_capacity(8192);
		self.exporter.export(&mut buf).expect("prometheus export");
		String::from_utf8(buf).expect("valid utf-8")
	}

	async fn scrape_operator_metrics(&self) -> String {
		let resp = self
			.request(Method::GET, "/metrics")
			.basic_auth(ROOT_USER, Some(ROOT_PASS))
			.send()
			.await
			.expect("scrape /metrics");
		assert_eq!(resp.status(), StatusCode::OK);
		resp.text().await.expect("metrics body")
	}
}

fn assert_all_captured_events_lack_tenant_fields(captured: &CapturingObserver) {
	let http_events = captured.http_events.lock().expect("lock").clone();
	assert!(!http_events.is_empty(), "expected at least one HttpRequestEvent");
	for ctx in &http_events {
		assert!(ctx.namespace.is_none(), "HttpRequestEvent leaked namespace: {ctx:?}");
		assert!(ctx.database.is_none(), "HttpRequestEvent leaked database: {ctx:?}");
		assert!(ctx.user.is_none(), "HttpRequestEvent leaked user: {ctx:?}");
	}

	let network_events = captured.network_events.lock().expect("lock").clone();
	assert!(!network_events.is_empty(), "expected at least one NetworkBytesEvent");
	for ctx in &network_events {
		assert!(ctx.namespace.is_none(), "NetworkBytesEvent leaked namespace: {ctx:?}");
		assert!(ctx.database.is_none(), "NetworkBytesEvent leaked database: {ctx:?}");
		assert!(ctx.user.is_none(), "NetworkBytesEvent leaked user: {ctx:?}");
	}

	for ctx in captured.rpc_events.lock().expect("lock").iter() {
		assert!(ctx.namespace.is_none(), "RpcEvent leaked namespace: {ctx:?}");
		assert!(ctx.database.is_none(), "RpcEvent leaked database: {ctx:?}");
		assert!(ctx.user.is_none(), "RpcEvent leaked user: {ctx:?}");
	}

	for ctx in captured.query_events.lock().expect("lock").iter() {
		assert!(ctx.namespace.is_none(), "QueryEvent leaked namespace: {ctx:?}");
		assert!(ctx.database.is_none(), "QueryEvent leaked database: {ctx:?}");
		assert!(ctx.user.is_none(), "QueryEvent leaked user: {ctx:?}");
	}

	for ctx in captured.statement_events.lock().expect("lock").iter() {
		assert!(ctx.namespace.is_none(), "StatementEvent leaked namespace: {ctx:?}");
		assert!(ctx.database.is_none(), "StatementEvent leaked database: {ctx:?}");
		assert!(ctx.user.is_none(), "StatementEvent leaked user: {ctx:?}");
	}

	for ctx in captured.transaction_events.lock().expect("lock").iter() {
		assert!(ctx.namespace.is_none(), "TransactionEvent leaked namespace: {ctx:?}");
		assert!(ctx.database.is_none(), "TransactionEvent leaked database: {ctx:?}");
		assert!(ctx.user.is_none(), "TransactionEvent leaked user: {ctx:?}");
	}
}

#[tokio::test]
async fn unauthenticated_headers_and_paths_do_not_leak_into_http_or_network_metrics() {
	let server = MetricsTestServer::start(false).await;

	// 1. Unauthenticated GET /health and GET /version with forged Surreal-NS / Surreal-DB headers.
	let resp = server
		.request(Method::GET, "/health")
		.header("Surreal-NS", "forged-health-ns")
		.header("Surreal-DB", "forged-health-db")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	let resp = server
		.request(Method::GET, "/version")
		.header("Surreal-NS", "forged-version-ns")
		.header("Surreal-DB", "forged-version-db")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	// 2. Unauthenticated POST /sql with forged Surreal-NS / Surreal-DB headers.
	let resp = server
		.request(Method::POST, "/sql")
		.header("Surreal-NS", "forged-sql-ns")
		.header("Surreal-DB", "forged-sql-db")
		.header("Accept", "application/json")
		.body("RETURN 1;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::FORBIDDEN);

	// 3. Unauthenticated POST /rpc (`use` + `version`) with forged headers and RPC params.
	let resp = server
		.request(Method::POST, "/rpc")
		.header("Surreal-NS", "forged-rpchdr-ns")
		.header("Surreal-DB", "forged-rpchdr-db")
		.header("Content-Type", "application/json")
		.header("Accept", "application/json")
		.body(
			json!({"id": 1, "method": "use", "params": ["forged-rpc-ns", "forged-rpc-db"]})
				.to_string(),
		)
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	// 4. Unauthenticated scoped routes `/ns/{ns}/db/{db}/sql` and `/ns/{ns}/sql`.
	let resp = server
		.request(Method::POST, "/ns/forged-path-ns/db/forged-path-db/sql")
		.header("Accept", "application/json")
		.body("RETURN 1;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::FORBIDDEN);

	let resp = server
		.request(Method::POST, "/ns/forged-ns-only/sql")
		.header("Accept", "application/json")
		.body("RETURN 1;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::FORBIDDEN);

	// 5. Failed Basic authentication with forged headers and scoped path.
	let resp = server
		.request(Method::POST, "/sql")
		.basic_auth("attacker", Some("wrong-password"))
		.header("Surreal-NS", "forged-badauth-ns")
		.header("Surreal-DB", "forged-badauth-db")
		.header("Accept", "application/json")
		.body("RETURN 1;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

	let resp = server
		.request(Method::POST, "/ns/forged-badpath-ns/db/forged-badpath-db/sql")
		.basic_auth("attacker", Some("wrong-password"))
		.header("Accept", "application/json")
		.body("RETURN 1;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

	// Verify none of the observer events carry forged tenant fields.
	assert_all_captured_events_lack_tenant_fields(&server.captured);

	// Verify neither the raw exporter nor the operator `/metrics` scrape contains
	// any forged namespace or database label values.
	let raw = server.dump_raw_prometheus();
	let scraped = server.scrape_operator_metrics().await;
	for forged in [
		"forged-health-ns",
		"forged-health-db",
		"forged-version-ns",
		"forged-version-db",
		"forged-sql-ns",
		"forged-sql-db",
		"forged-rpchdr-ns",
		"forged-rpchdr-db",
		"forged-rpc-ns",
		"forged-rpc-db",
		"forged-path-ns",
		"forged-path-db",
		"forged-ns-only",
		"forged-badauth-ns",
		"forged-badauth-db",
		"forged-badpath-ns",
		"forged-badpath-db",
	] {
		assert!(
			!raw.contains(forged),
			"raw Prometheus export leaked unauthenticated tenant value `{forged}`:\n{raw}"
		);
		assert!(
			!scraped.contains(forged),
			"operator /metrics output leaked unauthenticated tenant value `{forged}`:\n{scraped}"
		);
	}
	assert!(
		raw.contains("surrealdb_http_request_total{"),
		"expected surrealdb_http_request_total series in Prometheus export:\n{raw}"
	);
	assert!(
		raw.contains("surrealdb_network_sent_bytes_total{"),
		"expected surrealdb_network_sent_bytes_total series in Prometheus export:\n{raw}"
	);
}

#[tokio::test]
async fn anonymous_guest_queries_do_not_leak_forged_ns_db_labels() {
	let server = MetricsTestServer::start(true).await;

	// Bootstrap a public table as root so we can also exercise anonymous GraphQL
	// and SQL reads, then clear the captured event buffer before the guest calls.
	let setup = server
		.request(Method::POST, "/sql")
		.basic_auth(ROOT_USER, Some(ROOT_PASS))
		.header("Accept", "application/json")
		.body(
			"DEFINE NAMESPACE guest_real_ns; \
			 USE NS guest_real_ns; \
			 DEFINE DATABASE guest_real_db; \
			 USE DB guest_real_db; \
			 DEFINE CONFIG GRAPHQL AUTO; \
			 DEFINE TABLE item SCHEMAFULL PERMISSIONS FOR select FULL; \
			 DEFINE FIELD name ON item TYPE string; \
			 CREATE item:1 SET name = 'hello';",
		)
		.send()
		.await
		.unwrap();
	assert_eq!(setup.status(), StatusCode::OK);
	server.captured.clear();

	// Anonymous guest SQL query with arbitrary nonexistent Surreal-NS / Surreal-DB headers.
	let resp = server
		.request(Method::POST, "/sql")
		.header("Surreal-NS", "forged-guest-ns")
		.header("Surreal-DB", "forged-guest-db")
		.header("Accept", "application/json")
		.body("RETURN 42;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	// Anonymous guest scoped SQL query on `/ns/{ns}/db/{db}/sql`.
	let resp = server
		.request(Method::POST, "/ns/forged-guest-path-ns/db/forged-guest-path-db/sql")
		.header("Accept", "application/json")
		.body("RETURN 42;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	#[cfg(feature = "graphql")]
	{
		// Anonymous guest GraphQL query against the existing database: even when
		// GraphQL executes for an anonymous guest, `surrealdb.graphql.operation`
		// must emit `-` sentinels rather than client-supplied namespace/database.
		let resp = server
			.request(Method::POST, "/graphql")
			.header("Surreal-NS", "guest_real_ns")
			.header("Surreal-DB", "guest_real_db")
			.header("Content-Type", "application/json")
			.body(json!({"query": "{ item { name } }"}).to_string())
			.send()
			.await
			.unwrap();
		assert_eq!(resp.status(), StatusCode::OK);
	}

	assert_all_captured_events_lack_tenant_fields(&server.captured);

	let raw = server.dump_raw_prometheus();
	for forged in
		["forged-guest-ns", "forged-guest-db", "forged-guest-path-ns", "forged-guest-path-db"]
	{
		assert!(
			!raw.contains(forged),
			"guest request leaked forged tenant value `{forged}` into Prometheus metrics:\n{raw}"
		);
	}

	#[cfg(feature = "graphql")]
	{
		let graphql_lines: Vec<&str> = raw
			.lines()
			.filter(|line| line.starts_with("surrealdb_graphql_operation_total{"))
			.collect();
		assert!(
			!graphql_lines.is_empty(),
			"expected surrealdb_graphql_operation_total series:\n{raw}"
		);
		for line in graphql_lines {
			assert!(
				!line.contains("guest_real_ns") && !line.contains("guest_real_db"),
				"anonymous GraphQL metric leaked tenant labels: {line}"
			);
			assert!(
				line.contains("namespace=\"-\"") && line.contains("database=\"-\""),
				"anonymous GraphQL metric should carry `-` sentinel labels: {line}"
			);
		}
	}
}

#[tokio::test]
async fn authenticated_sessions_continue_emitting_namespace_and_database_labels() {
	let server = MetricsTestServer::start(false).await;

	// 1. Authenticated header-scoped request (`Surreal-NS` + `Surreal-DB`).
	let resp = server
		.request(Method::POST, "/sql")
		.basic_auth(ROOT_USER, Some(ROOT_PASS))
		.header("Surreal-NS", "legit_hdr_ns")
		.header("Surreal-DB", "legit_hdr_db")
		.header("Accept", "application/json")
		.body(
			"DEFINE NAMESPACE legit_hdr_ns; \
			 DEFINE DATABASE legit_hdr_db; \
			 DEFINE USER alice ON DATABASE PASSWORD 'StrongPass!123' ROLES OWNER; \
			 RETURN 1;",
		)
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	// 2. Authenticated path-scoped request (`/ns/{ns}/db/{db}/sql`) as root.
	let resp = server
		.request(Method::POST, "/ns/legit_path_ns/db/legit_path_db/sql")
		.basic_auth(ROOT_USER, Some(ROOT_PASS))
		.header("Accept", "application/json")
		.body("RETURN 2;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	// 3. Authenticated database-level user request.
	let resp = server
		.request(Method::POST, "/sql")
		.basic_auth("alice", Some("StrongPass!123"))
		.header("Surreal-NS", "legit_hdr_ns")
		.header("Surreal-DB", "legit_hdr_db")
		.header("Surreal-Auth-NS", "legit_hdr_ns")
		.header("Surreal-Auth-DB", "legit_hdr_db")
		.header("Accept", "application/json")
		.body("RETURN 3;")
		.send()
		.await
		.unwrap();
	assert_eq!(resp.status(), StatusCode::OK);

	let http_events = server.captured.http_events.lock().unwrap().clone();
	assert!(
		http_events.iter().any(|ctx| {
			ctx.namespace.as_deref() == Some("legit_hdr_ns")
				&& ctx.database.as_deref() == Some("legit_hdr_db")
				&& ctx.user.as_deref() == Some(ROOT_USER)
		}),
		"expected root header-scoped HttpRequestEventCtx, got: {http_events:?}"
	);
	assert!(
		http_events.iter().any(|ctx| {
			ctx.namespace.as_deref() == Some("legit_path_ns")
				&& ctx.database.as_deref() == Some("legit_path_db")
				&& ctx.user.as_deref() == Some(ROOT_USER)
		}),
		"expected root path-scoped HttpRequestEventCtx, got: {http_events:?}"
	);
	assert!(
		http_events.iter().any(|ctx| {
			ctx.namespace.as_deref() == Some("legit_hdr_ns")
				&& ctx.database.as_deref() == Some("legit_hdr_db")
				&& ctx.user.as_deref() == Some("alice")
		}),
		"expected db-user HttpRequestEventCtx, got: {http_events:?}"
	);

	let network_events = server.captured.network_events.lock().unwrap().clone();
	assert!(
		network_events.iter().any(|ctx| {
			ctx.namespace.as_deref() == Some("legit_hdr_ns")
				&& ctx.database.as_deref() == Some("legit_hdr_db")
		}),
		"expected authenticated NetworkBytesEventCtx for legit_hdr_ns/legit_hdr_db, got: {network_events:?}"
	);
	assert!(
		network_events.iter().any(|ctx| {
			ctx.namespace.as_deref() == Some("legit_path_ns")
				&& ctx.database.as_deref() == Some("legit_path_db")
		}),
		"expected authenticated NetworkBytesEventCtx for legit_path_ns/legit_path_db, got: {network_events:?}"
	);

	// Verify the Prometheus `/metrics` output scraped by an operator carries
	// the authenticated `namespace` and `database` labels on both HTTP and
	// network byte counters.
	let scraped = server.scrape_operator_metrics().await;
	let has_labelled_series = |family_prefix: &str, ns: &str, db: &str| {
		scraped.lines().any(|line| {
			line.starts_with(family_prefix)
				&& line.contains(&format!("namespace=\"{ns}\""))
				&& line.contains(&format!("database=\"{db}\""))
		})
	};
	assert!(
		has_labelled_series("surrealdb_http_request_total{", "legit_hdr_ns", "legit_hdr_db"),
		"missing legit_hdr_ns/legit_hdr_db on surrealdb_http_request_total:\n{scraped}"
	);
	assert!(
		has_labelled_series("surrealdb_http_request_total{", "legit_path_ns", "legit_path_db"),
		"missing legit_path_ns/legit_path_db on surrealdb_http_request_total:\n{scraped}"
	);
	assert!(
		has_labelled_series(
			"surrealdb_network_received_bytes_total{",
			"legit_hdr_ns",
			"legit_hdr_db",
		),
		"missing legit_hdr_ns/legit_hdr_db on surrealdb_network_received_bytes_total:\n{scraped}"
	);
	assert!(
		has_labelled_series("surrealdb_network_sent_bytes_total{", "legit_hdr_ns", "legit_hdr_db"),
		"missing legit_hdr_ns/legit_hdr_db on surrealdb_network_sent_bytes_total:\n{scraped}"
	);
}
