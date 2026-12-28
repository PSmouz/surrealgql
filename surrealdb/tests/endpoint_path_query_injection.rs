//! Filesystem `Path` / `PathBuf` endpoints treat `?` as a literal filename
//! character rather than splitting it into backend configuration parameters,
//! while string / URL endpoints and `Connect` builder methods continue to pass
//! explicit query parameters through.

#![cfg(all(not(target_os = "windows"), any(feature = "kv-mem", feature = "kv-surrealkv")))]
// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths, clippy::unwrap_used)]

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_path_and_pathbuf_do_not_inject_query_params_or_truncate_paths() {
	use surrealdb::Surreal;
	use surrealdb::engine::local::SurrealKv;
	use surrealdb::opt::{Config, SyncMode};

	let root = temp_dir::TempDir::new().unwrap();
	let base = root.path();

	// If `?` were parsed as a query string:
	// 1. `versioned=true` would enable MVCC versioned reads on an unversioned store;
	// 2. the opened directory would be truncated to `base/tenant` instead of the literal path.
	let path_buf =
		base.join("tenant?versioned=true&sync=never&block_cache_capacity=1099511627776.db");
	let config = Config::new().datastore_option("surrealkv_block_cache_capacity", 32 * 1024 * 1024);

	// Test `&PathBuf` endpoint with `Config::datastore_option`.
	let db = Surreal::new::<SurrealKv>((&path_buf, config)).await.unwrap();
	assert!(path_buf.exists(), "literal directory containing `?` should be created");
	assert!(!base.join("tenant").exists(), "path must not be truncated at `?`");

	db.use_ns("ns").use_db("db").await.unwrap();
	db.query("CREATE item:1 SET v = 1").await.unwrap().check().unwrap();

	// `versioned=true` in the filename must NOT have enabled versioning.
	let versioned_res =
		db.query("SELECT * FROM item VERSION d'2099-01-01T00:00:00Z'").await.unwrap().check();
	assert!(
		versioned_res.is_err(),
		"`?versioned=true` inside a `PathBuf` must not enable MVCC versioning"
	);

	// A second `Path` sharing the same prefix before `?` must open a distinct
	// directory concurrently without lock conflict or data collision.
	let sibling_path = base.join("tenant?other=1.db");
	let sibling_db = Surreal::new::<SurrealKv>(sibling_path.as_path()).await.unwrap();
	assert!(sibling_path.exists());
	sibling_db.use_ns("ns").use_db("db").await.unwrap();
	sibling_db.query("DEFINE TABLE item").await.unwrap().check().unwrap();
	let rows: Vec<surrealdb::types::Value> =
		sibling_db.query("SELECT * FROM item").await.unwrap().take(0).unwrap();
	assert!(rows.is_empty(), "distinct `?` suffixes must not collide on the same directory");

	drop(sibling_db);
	drop(db);

	// Combining a literal `PathBuf` containing `?versioned=false&sync=never`
	// with explicit `.versioned()` and `.sync(SyncMode::Every)` applies the
	// explicit builder options without mutating or truncating the literal path.
	let explicit_path = base.join("explicit?versioned=false&sync=never.db");
	let explicit_config =
		Config::new().datastore_option("surrealkv_block_cache_capacity", 32 * 1024 * 1024);
	let explicit_db = Surreal::new::<SurrealKv>((explicit_path.clone(), explicit_config))
		.versioned()
		.sync(SyncMode::Every)
		.await
		.unwrap();
	assert!(explicit_path.exists());
	assert!(!base.join("explicit").exists());
	explicit_db.use_ns("ns").use_db("db").await.unwrap();
	explicit_db.query("CREATE item:1 SET v = 42").await.unwrap().check().unwrap();
	explicit_db
		.query("SELECT * FROM item VERSION d'2099-01-01T00:00:00Z'")
		.await
		.unwrap()
		.check()
		.expect("explicit `.versioned()` must enable versioned queries on a `?` path");
	drop(explicit_db);
}

#[cfg(feature = "kv-surrealkv")]
#[tokio::test]
async fn surrealkv_string_and_any_url_query_params_still_apply() {
	use surrealdb::Surreal;
	use surrealdb::engine::local::SurrealKv;

	let root = temp_dir::TempDir::new().unwrap();
	let base = root.path();

	// String connection path to `Surreal::new::<SurrealKv>` continues to parse `?`.
	let str_dir = base.join("str_versioned");
	let str_endpoint = format!("{}?versioned=true&sync=never", str_dir.display());
	let db = Surreal::new::<SurrealKv>(str_endpoint.as_str()).await.unwrap();
	assert!(str_dir.exists());
	db.use_ns("ns").use_db("db").await.unwrap();
	db.query("CREATE item:1 SET v = 1").await.unwrap().check().unwrap();
	db.query("SELECT * FROM item VERSION d'2099-01-01T00:00:00Z'")
		.await
		.unwrap()
		.check()
		.expect("string endpoint `?versioned=true` should enable versioning");
	drop(db);

	// `any::connect` URL continues to parse `?`.
	let any_dir = base.join("any_versioned");
	let any_endpoint = format!("surrealkv://{}?versioned=true&sync=never", any_dir.display());
	let any_db = surrealdb::engine::any::connect(any_endpoint).await.unwrap();
	assert!(any_dir.exists());
	any_db.use_ns("ns").use_db("db").await.unwrap();
	any_db.query("CREATE item:1 SET v = 1").await.unwrap().check().unwrap();
	any_db
		.query("SELECT * FROM item VERSION d'2099-01-01T00:00:00Z'")
		.await
		.unwrap()
		.check()
		.expect("`any::connect` URL `?versioned=true` should enable versioning");
	drop(any_db);
}

#[cfg(feature = "kv-mem")]
#[tokio::test]
async fn mem_path_and_pathbuf_do_not_inject_query_params_or_truncate_paths() {
	use surrealdb::Surreal;
	use surrealdb::engine::local::Mem;
	use surrealdb::opt::{AolMode, SyncMode};

	let root = temp_dir::TempDir::new().unwrap();
	let base = root.path();

	// `Mem` rejects `versioned=true` at startup; if `?versioned=true` were
	// parsed from a `PathBuf`, opening this persist path would fail outright.
	let mem_path = base.join("mem_tenant?versioned=true&aol=never&sync=never.db");
	let db = Surreal::new::<Mem>(&mem_path)
		.aol(AolMode::Sync)
		.sync(SyncMode::Never)
		.await
		.expect("`?versioned=true` in a `PathBuf` must not be parsed as a query parameter");
	assert!(mem_path.exists(), "literal persist path containing `?` should be created");
	assert!(!base.join("mem_tenant").exists(), "persist path must not be truncated at `?`");

	db.use_ns("ns").use_db("db").await.unwrap();
	db.query("CREATE item:1 SET v = 7").await.unwrap().check().unwrap();
	drop(db);
}
