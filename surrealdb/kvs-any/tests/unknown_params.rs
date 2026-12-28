//! Verifies that unrecognised or malformed connection-string query parameters
//! emit a startup warning naming each unread parameter, while valid shared and
//! backend-specific parameters (including case-insensitive boolean values) are
//! accepted silently.
#![allow(clippy::unwrap_used)]

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};

use surrealdb_cnf::ConfigMap;
use surrealdb_kvs::TransactionBuilder;
use surrealdb_kvs::api::BoxFut;
use surrealdb_kvs::err::Result;
use surrealdb_kvs_any::{BackendProvider, Backends, ConnectContext};
use tokio_util::sync::CancellationToken;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::span::{Attributes, Id, Record};
use tracing::{Dispatch, Event, Level, Metadata, Subscriber};

/// Minimal `tracing::Subscriber` that captures formatted `WARN` messages on the
/// instrumented future without requiring global subscriber installation.
struct WarnCapture {
	warnings: Arc<Mutex<Vec<String>>>,
}

#[derive(Default)]
struct MessageVisitor {
	message: String,
}

impl Visit for MessageVisitor {
	fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
		if field.name() == "message" {
			self.message = format!("{value:?}");
		}
	}

	fn record_str(&mut self, field: &Field, value: &str) {
		if field.name() == "message" {
			value.clone_into(&mut self.message);
		}
	}
}

impl Subscriber for WarnCapture {
	fn enabled(&self, metadata: &Metadata<'_>) -> bool {
		*metadata.level() <= Level::WARN
	}

	fn new_span(&self, _span: &Attributes<'_>) -> Id {
		Id::from_u64(1)
	}

	fn record(&self, _span: &Id, _values: &Record<'_>) {}

	fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

	fn event(&self, event: &Event<'_>) {
		if *event.metadata().level() == Level::WARN {
			let mut visitor = MessageVisitor::default();
			event.record(&mut visitor);
			self.warnings.lock().unwrap().push(visitor.message);
		}
	}

	fn enter(&self, _span: &Id) {}

	fn exit(&self, _span: &Id) {}
}

async fn capture_warnings<F, T>(fut: F) -> (T, Vec<String>)
where
	F: Future<Output = T>,
{
	let warnings = Arc::new(Mutex::new(Vec::new()));
	let dispatch = Dispatch::new(WarnCapture {
		warnings: Arc::clone(&warnings),
	});
	let out = fut.with_subscriber(dispatch).await;
	let captured = warnings.lock().unwrap().clone();
	(out, captured)
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_warns_on_typo_and_lists_expected_params() {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!("surrealkv://{}?versiond=true", dir.path().display());
	let backends = Backends::community();

	let (res, warnings) = capture_warnings(backends.new_transaction_builder(
		&path,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	let ds = res.unwrap();
	ds.shutdown().await.unwrap();

	assert_eq!(warnings.len(), 1, "expected 1 warning, got: {warnings:?}");
	assert!(
		warnings[0].contains("Unknown datastore parameter 'versiond' for surrealkv"),
		"unexpected warning: {}",
		warnings[0]
	);
	assert!(
		warnings[0].contains("expected one of: versioned, retention, sync"),
		"unexpected warning: {}",
		warnings[0]
	);
	assert!(
		warnings[0].contains("block_size"),
		"expected engine-specific params in hint, got: {}",
		warnings[0]
	);
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_accepts_valid_params_and_case_insensitive_booleans_without_warning() {
	use surrealdb_kvs::TransactionType::{Read, Write};

	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!(
		"surrealkv://{}?Versioned=TRUE&retention=1h&sync=every&block_size=65536&Enable_Vlog=FALSE",
		dir.path().display()
	);
	// Caller-supplied runtime keys must not be flagged as unknown path params.
	let caller = ConfigMap::empty()
		.with_key_value("datastore_cache_size", "500")
		.with_key_value("memory_limit", "1073741824");
	let backends = Backends::community();

	let (res, warnings) =
		capture_warnings(backends.new_transaction_builder(&path, CancellationToken::new(), caller))
			.await;
	let ds = res.unwrap();
	assert!(warnings.is_empty(), "expected no warnings, got: {warnings:?}");

	// Verify `Versioned=TRUE` actually enabled MVCC versioned reads.
	let (tx, _) = ds.new_transaction(Write).await.unwrap();
	tx.set(b"k".to_vec().into(), b"v1".to_vec()).await.unwrap();
	tx.commit().await.unwrap();

	let (tx, _) = ds.new_transaction(Read).await.unwrap();
	let val = tx.get(b"k".to_vec().into(), Some(u64::MAX)).await.unwrap();
	assert_eq!(val.as_deref(), Some(&b"v1"[..]));
	tx.cancel().await.unwrap();
	ds.shutdown().await.unwrap();
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_bad_value_logs_parse_warning_without_unknown_param_warning() {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!("surrealkv://{}?sync=often", dir.path().display());
	let backends = Backends::community();

	let (res, warnings) = capture_warnings(backends.new_transaction_builder(
		&path,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	let ds = res.unwrap();
	ds.shutdown().await.unwrap();

	assert_eq!(warnings.len(), 1, "expected only parse warning, got: {warnings:?}");
	assert!(
		warnings[0].contains("Could not parse configuration value for key `DATASTORE_SYNC`"),
		"unexpected warning: {}",
		warnings[0]
	);
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_warns_on_parameter_without_equals_value() {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!("surrealkv://{}?versioned", dir.path().display());
	let backends = Backends::community();

	let (res, warnings) = capture_warnings(backends.new_transaction_builder(
		&path,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	let ds = res.unwrap();
	ds.shutdown().await.unwrap();

	assert_eq!(warnings.len(), 1, "expected 1 warning, got: {warnings:?}");
	assert!(
		warnings[0].contains(
			"Datastore parameter 'versioned' for surrealkv has no '=value' and is ignored"
		),
		"unexpected warning: {}",
		warnings[0]
	);
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn rocksdb_scheme_warns_on_unknown_and_avoids_duplicate_for_removed_rocksdb_keys() {
	let backends = Backends::community();

	// A typo on `rocksdb://` gets the unknown-parameter warning (alongside the scheme deprecation
	// warning).
	let dir1 = temp_dir::TempDir::new().unwrap();
	let path1 = format!("rocksdb://{}?versiond=true", dir1.path().display());
	let (res1, warnings1) = capture_warnings(backends.new_transaction_builder(
		&path1,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	res1.unwrap().shutdown().await.unwrap();
	assert!(
		warnings1.iter().any(|w| w.contains(
			"Unknown datastore parameter 'versiond' for rocksdb (expected one of: versioned, retention, sync)"
		)),
		"expected unknown-param warning on rocksdb, got: {warnings1:?}"
	);

	// A removed RocksDB tuning key (`block_size`) already logs its targeted migration hint, so no
	// duplicate "Unknown datastore parameter" warning is emitted.
	let dir2 = temp_dir::TempDir::new().unwrap();
	let path2 = format!("rocksdb://{}?block_size=65536", dir2.path().display());
	let (res2, warnings2) = capture_warnings(backends.new_transaction_builder(
		&path2,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	res2.unwrap().shutdown().await.unwrap();
	assert!(
		warnings2.iter().any(|w| w.contains("rocksdb_block_size")),
		"expected removed-RocksDB warning, got: {warnings2:?}"
	);
	assert!(
		!warnings2.iter().any(|w| w.contains("Unknown datastore parameter")),
		"must not emit duplicate unknown-param warning, got: {warnings2:?}"
	);
}

#[cfg(feature = "kv-mem")]
#[tokio::test]
async fn mem_warns_on_unknown_params_and_accepts_valid_ones() {
	use surrealdb_kvs::err::Error;

	let backends = Backends::community();

	// Valid persistence parameters on `mem://<dir>` produce no warnings.
	let dir = temp_dir::TempDir::new().unwrap();
	let ok_path = format!("mem://{}?aol=sync&snapshot=60s&sync=5s", dir.path().display());
	let (res, warnings) = capture_warnings(backends.new_transaction_builder(
		&ok_path,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	res.unwrap().shutdown().await.unwrap();
	assert!(warnings.is_empty(), "expected no warnings for valid mem params, got: {warnings:?}");

	// Unknown / SurrealKV-only parameters on `mem://<dir>` warn and name valid mem params.
	let dir2 = temp_dir::TempDir::new().unwrap();
	let bad_path = format!("mem://{}?block_size=65536&versiond=true", dir2.path().display());
	let (res2, warnings2) = capture_warnings(backends.new_transaction_builder(
		&bad_path,
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	res2.unwrap().shutdown().await.unwrap();
	assert_eq!(warnings2.len(), 2, "expected 2 warnings, got: {warnings2:?}");
	assert!(
		warnings2[0].contains(
			"Unknown datastore parameter 'block_size' for mem (expected one of: aol, snapshot, sync)"
		),
		"got: {}",
		warnings2[0]
	);
	assert!(
		warnings2[1].contains(
			"Unknown datastore parameter 'versiond' for mem (expected one of: aol, snapshot, sync)"
		),
		"got: {}",
		warnings2[1]
	);

	// Case-insensitive `Versioned=TRUE` on `memory` is parsed as true and refused up front.
	let err = backends
		.new_transaction_builder(
			"memory?Versioned=TRUE",
			CancellationToken::new(),
			ConfigMap::empty(),
		)
		.await;
	assert!(matches!(err, Err(Error::UnsupportedVersionedQueries)));
}

#[tokio::test]
async fn external_provider_tracks_read_keys_automatically() {
	use surrealdb_kvs::api::Transactable;
	use surrealdb_kvs::{Metrics, TransactionType};

	struct DummyBuilder;

	impl TransactionBuilder for DummyBuilder {
		fn name(&self) -> &'static str {
			"ext"
		}

		fn new_transaction(
			&self,
			_write: TransactionType,
		) -> BoxFut<'_, Result<(Box<dyn Transactable>, bool)>> {
			unimplemented!("not exercised")
		}

		fn shutdown(&self) -> BoxFut<'_, Result<()>> {
			Box::pin(async { Ok(()) })
		}

		fn register_metrics(&self) -> Option<Metrics> {
			None
		}

		fn collect_u64_metric(&self, _metric: &str) -> Option<u64> {
			None
		}
	}

	struct CustomProvider;

	impl BackendProvider for CustomProvider {
		fn schemes(&self) -> &[&'static str] {
			&["ext"]
		}

		fn connect<'a>(
			&'a self,
			ctx: ConnectContext<'a>,
		) -> BoxFut<'a, Result<Box<dyn TransactionBuilder>>> {
			Box::pin(async move {
				let mut timeout = 0u64;
				ctx.config.parse_key("ext_request_timeout", &mut timeout);
				assert_eq!(timeout, 10);
				Ok(Box::new(DummyBuilder) as Box<dyn TransactionBuilder>)
			})
		}
	}

	struct NoParamsProvider;

	impl BackendProvider for NoParamsProvider {
		fn schemes(&self) -> &[&'static str] {
			&["noparam"]
		}

		fn accepted_params(&self, _scheme: &str) -> Option<&'static [&'static str]> {
			Some(&[])
		}

		fn connect<'a>(
			&'a self,
			_ctx: ConnectContext<'a>,
		) -> BoxFut<'a, Result<Box<dyn TransactionBuilder>>> {
			Box::pin(async { Ok(Box::new(DummyBuilder) as Box<dyn TransactionBuilder>) })
		}
	}

	let mut backends = Backends::empty();
	backends.register(CustomProvider);
	backends.register(NoParamsProvider);

	let (res, warnings) = capture_warnings(backends.new_transaction_builder(
		"ext://cluster?request_timeout=10&typo=1",
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	res.unwrap().shutdown().await.unwrap();

	assert_eq!(warnings, vec!["Unknown datastore parameter 'typo' for ext"]);

	let (res2, warnings2) = capture_warnings(backends.new_transaction_builder(
		"noparam://cluster?foo=bar",
		CancellationToken::new(),
		ConfigMap::empty(),
	))
	.await;
	res2.unwrap().shutdown().await.unwrap();

	assert_eq!(
		warnings2,
		vec!["Unknown datastore parameter 'foo' for noparam (this backend accepts no parameters)"]
	);
}
