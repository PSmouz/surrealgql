#![recursion_limit = "256"]
#![deny(clippy::wildcard_enum_match_arm)]
//! Verifies that `surrealdb_core::obs::{put, get, del, stream}` return clean
//! `Err` values without panicking when the default `store` / `cache`
//! directories cannot be created, and recover once the obstruction is removed
//! without permanently poisoning the lazy `OnceLock` state.
//!
//! Because `STORE` and `CACHE` are process-wide statics, this integration test
//! runs in its own test binary and configures the working directory and
//! environment before touching `obs`.

use std::{env, fs};

use futures::StreamExt;
use surrealdb_core::obs;
use temp_dir::TempDir;

#[tokio::test]
async fn obs_entry_points_return_err_without_panicking_and_recover() {
	let original_cwd = env::current_dir().expect("original cwd");
	let tmp = TempDir::new().expect("temp dir");

	// Place regular files where `default_store` attempts to create `./store`
	// and `./cache`, deterministically failing `create_dir_all` under any UID.
	let blocked_store = tmp.path().join("store");
	let blocked_cache = tmp.path().join("cache");
	fs::write(&blocked_store, b"not a directory").expect("write blocking store file");
	fs::write(&blocked_cache, b"not a directory").expect("write blocking cache file");

	// SAFETY: single test in this binary, executed before any other thread
	// accesses the environment or `obs` statics.
	unsafe {
		env::remove_var("SURREAL_OBJECT_STORE");
		env::remove_var("SURREAL_CACHE_STORE");
	}
	env::set_current_dir(tmp.path()).expect("switch cwd to temp dir");

	let key = "ml/ml_ns/ml_db/fresh_model-1.2.3-abcdef.surml";

	// Every public entry point returns `Err` instead of panicking.
	let put_err = obs::put(key, b"model".to_vec()).await.expect_err("put must fail cleanly");
	assert!(put_err.to_string().contains("Failed to create directory"), "{put_err:#}");

	let get_err = obs::get(key).await.expect_err("get must fail cleanly");
	assert!(get_err.to_string().contains("Failed to create directory"), "{get_err:#}");

	let del_err = obs::del(key).await.expect_err("del must fail cleanly");
	assert!(del_err.to_string().contains("Failed to create directory"), "{del_err:#}");

	let stream_err = obs::stream(key.to_string()).await.err().expect("stream must fail cleanly");
	assert!(stream_err.to_string().contains("Failed to create directory"), "{stream_err:#}");

	// A second attempt while still obstructed continues returning `Err` deterministically.
	assert!(obs::put(key, b"model".to_vec()).await.is_err());

	// Clear the obstruction and verify `OnceLock` was not poisoned: operations now succeed.
	fs::remove_file(&blocked_store).expect("remove blocking store file");
	fs::remove_file(&blocked_cache).expect("remove blocking cache file");

	obs::put(key, b"model".to_vec()).await.expect("put succeeds after recovery");
	assert_eq!(obs::get(key).await.expect("get succeeds after recovery"), b"model");

	let mut stream = obs::stream(key.to_string()).await.expect("stream succeeds after recovery");
	let mut streamed = Vec::new();
	while let Some(chunk) = stream.next().await {
		streamed.extend_from_slice(&chunk.expect("stream chunk"));
	}
	assert_eq!(streamed, b"model");

	obs::del(key).await.expect("del succeeds after recovery");
	assert!(obs::get(key).await.is_err());

	let _ = env::set_current_dir(original_cwd);
}
