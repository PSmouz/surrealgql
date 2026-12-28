//! This module defines the operations for object storage using the [object_store](https://docs.rs/object_store/latest/object_store/)
//! crate. This will enable the user to store objects using local file storage,
//! memory, or cloud storage such as S3 or GCS.

use std::env::VarError;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
#[cfg(not(target_family = "wasm"))]
use std::{env, fs, path::Path as FsPath};

#[cfg(not(target_family = "wasm"))]
use anyhow::anyhow;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures::stream::BoxStream;
#[cfg(not(target_family = "wasm"))]
use object_store::local::LocalFileSystem;
#[cfg(target_family = "wasm")]
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{Error as ObjectStoreError, ObjectStore, ObjectStoreExt, parse_url};
use sha1::{Digest, Sha1};
use url::Url;

#[cfg(not(target_family = "wasm"))]
pub(crate) mod connector;

/// Builds the store `url` names, as [`parse_url`] does, except that a cloud
/// client (S3, GCS, Azure) is built through
/// [`connector::BundledRootsConnector`] so it trusts the same roots as a
/// bucket backend.
fn store_for_url(url: &Url) -> object_store::Result<Box<dyn ObjectStore>> {
	#[cfg(not(target_family = "wasm"))]
	{
		use object_store::ObjectStoreScheme;
		use object_store::aws::AmazonS3Builder;
		use object_store::azure::MicrosoftAzureBuilder;
		use object_store::gcp::GoogleCloudStorageBuilder;

		use self::connector::BundledRootsConnector;

		let (scheme, path) = ObjectStoreScheme::parse(url)?;
		Path::parse(path)?;
		let url = url.to_string();
		match scheme {
			ObjectStoreScheme::AmazonS3 => {
				return Ok(Box::new(
					AmazonS3Builder::new()
						.with_url(url)
						.with_http_connector(BundledRootsConnector)
						.build()?,
				));
			}
			ObjectStoreScheme::GoogleCloudStorage => {
				return Ok(Box::new(
					GoogleCloudStorageBuilder::new()
						.with_url(url)
						.with_http_connector(BundledRootsConnector)
						.build()?,
				));
			}
			ObjectStoreScheme::MicrosoftAzure => {
				return Ok(Box::new(
					MicrosoftAzureBuilder::new()
						.with_url(url)
						.with_http_connector(BundledRootsConnector)
						.build()?,
				));
			}
			ObjectStoreScheme::Local | ObjectStoreScheme::Memory | ObjectStoreScheme::Http | _ => {}
		}
	}
	parse_url(url).map(|(store, _)| store)
}

fn store_from_env_url(env_var: &str, raw_url: &str) -> Result<Arc<dyn ObjectStore>> {
	let url = Url::parse(raw_url).with_context(|| format!("Invalid URL in {env_var}"))?;
	if url.scheme() == "file" {
		#[cfg(not(target_family = "wasm"))]
		{
			let path_buf = url
				.to_file_path()
				.map_err(|()| anyhow!("Invalid file path in {env_var}: {url}"))?;
			local_store(&path_buf)
		}

		#[cfg(target_family = "wasm")]
		{
			Ok(Arc::new(InMemory::new()))
		}
	} else {
		let store = store_for_url(&url)
			.with_context(|| format!("Invalid store configuration in {env_var}"))?;
		Ok(Arc::new(store))
	}
}

#[cfg(not(target_family = "wasm"))]
fn local_store(path: &FsPath) -> Result<Arc<dyn ObjectStore>> {
	if !path.is_dir() {
		fs::create_dir_all(path)
			.with_context(|| format!("Failed to create directory {}", path.display()))?;
	}
	let store = LocalFileSystem::new_with_prefix(path).with_context(|| {
		format!("Failed to initialize local object store at {}", path.display())
	})?;
	Ok(Arc::new(store))
}

fn initialize_store(env_var: &str, default_dir: &str) -> Result<Arc<dyn ObjectStore>> {
	match std::env::var(env_var) {
		Ok(raw_url) => store_from_env_url(env_var, &raw_url),
		Err(VarError::NotPresent) => {
			info!(
				"No {} environment variable found, using default directory {}",
				env_var, default_dir
			);
			default_store(default_dir)
		}
		Err(VarError::NotUnicode(_)) => {
			bail!("Environment variable {env_var} does not contain valid UTF-8")
		}
	}
}

/// The store used when no URL is configured: a local file system store rooted
/// at `default_dir`, resolved against the current directory and created if
/// absent.
#[cfg(not(target_family = "wasm"))]
fn default_store(default_dir: &str) -> Result<Arc<dyn ObjectStore>> {
	let current_dir =
		env::current_dir().context("Failed to determine current working directory")?;
	local_store(&current_dir.join(default_dir))
}

/// The store used when no URL is configured: an in-memory store. A browser has
/// no file system and no current directory, so `default_dir` is not resolved.
#[cfg(target_family = "wasm")]
fn default_store(_default_dir: &str) -> Result<Arc<dyn ObjectStore>> {
	Ok(Arc::new(InMemory::new()))
}

struct LazyStore<'a> {
	env_var: &'a str,
	default_dir: &'a str,
	store: OnceLock<Arc<dyn ObjectStore>>,
	/// Set once the optional default directory proved uncreatable, so later
	/// calls skip the filesystem probe and the warning.
	bypassed: OnceLock<()>,
	init_lock: Mutex<()>,
}

impl<'a> LazyStore<'a> {
	const fn new(env_var: &'a str, default_dir: &'a str) -> Self {
		Self {
			env_var,
			default_dir,
			store: OnceLock::new(),
			bypassed: OnceLock::new(),
			init_lock: Mutex::new(()),
		}
	}

	/// Resolves the backing object store, initializing it on first successful
	/// access.
	///
	/// Failed attempts are not cached, so a transient error or uncreatable
	/// default directory returns an `Err` on every call without panicking or
	/// poisoning subsequent attempts.
	fn get(&self) -> Result<Arc<dyn ObjectStore>> {
		if let Some(store) = self.store.get() {
			return Ok(Arc::clone(store));
		}
		let _guard = self.init_lock.lock().unwrap_or_else(PoisonError::into_inner);
		if let Some(store) = self.store.get() {
			return Ok(Arc::clone(store));
		}
		let store = initialize_store(self.env_var, self.default_dir)?;
		let _ = self.store.set(Arc::clone(&store));
		Ok(store)
	}

	/// Resolves the optional cache store.
	///
	/// When `self.env_var` is explicitly set and invalid or uncreatable, the
	/// error is returned to the caller. When `self.env_var` is unset and the
	/// default cache directory cannot be created (for example in a read-only
	/// container where only `SURREAL_OBJECT_STORE` was configured), caching is
	/// bypassed with a warning rather than failing object-store reads or
	/// deletes.
	fn get_optional(&self) -> Result<Option<Arc<dyn ObjectStore>>> {
		if let Some(store) = self.store.get() {
			return Ok(Some(Arc::clone(store)));
		}
		if self.bypassed.get().is_some() {
			return Ok(None);
		}
		let _guard = self.init_lock.lock().unwrap_or_else(PoisonError::into_inner);
		if let Some(store) = self.store.get() {
			return Ok(Some(Arc::clone(store)));
		}
		if self.bypassed.get().is_some() {
			return Ok(None);
		}
		match std::env::var(self.env_var) {
			Ok(raw_url) => {
				let store = store_from_env_url(self.env_var, &raw_url)?;
				let _ = self.store.set(Arc::clone(&store));
				Ok(Some(store))
			}
			Err(VarError::NotPresent) => {
				info!(
					"No {} environment variable found, using default directory {}",
					self.env_var, self.default_dir
				);
				match default_store(self.default_dir) {
					Ok(store) => {
						let _ = self.store.set(Arc::clone(&store));
						Ok(Some(store))
					}
					Err(e) => {
						warn!(
							"Disabling default {} directory {:?}: {e}",
							self.env_var, self.default_dir
						);
						let _ = self.bypassed.set(());
						Ok(None)
					}
				}
			}
			Err(VarError::NotUnicode(_)) => {
				bail!("Environment variable {} does not contain valid UTF-8", self.env_var)
			}
		}
	}
}

static STORE: LazyStore = LazyStore::new("SURREAL_OBJECT_STORE", "store");

static CACHE: LazyStore = LazyStore::new("SURREAL_CACHE_STORE", "cache");

/// Streams the file from the local system or memory object storage.
pub async fn stream(file: String) -> Result<BoxStream<'static, Result<Bytes, ObjectStoreError>>> {
	let path = Path::from(file.as_str());
	let store = STORE.get()?;
	if let Some(cache) = CACHE.get_optional()?
		&& let Ok(data) = cache.get(&path).await
	{
		return Ok(data.into_stream());
	}
	Ok(store.get(&path).await?.into_stream())
}

/// Gets the file from the local file system or memory object storage.
pub async fn get(file: &str) -> Result<Vec<u8>> {
	let path = Path::from(file);
	let store = STORE.get()?;
	let cache = CACHE.get_optional()?;
	if let Some(ref cache) = cache
		&& let Ok(data) = cache.get(&path).await
	{
		return Ok(data.bytes().await?.to_vec());
	}
	let data = store.get(&path).await?;
	let bytes = data.bytes().await?;
	if let Some(cache) = cache
		&& let Err(e) = cache.put(&path, bytes.clone().into()).await
	{
		warn!("Failed to cache object `{file}`: {e}");
	}
	Ok(bytes.to_vec())
}

/// Puts the file into the local file system or memory object storage.
pub async fn put(file: &str, data: Vec<u8>) -> Result<()> {
	let store = STORE.get()?;
	let _ = store.put(&Path::from(file), Bytes::from(data).into()).await?;
	Ok(())
}

/// Deletes the file from the backing object store and invalidates any cached
/// copy. Treats a missing file as success so callers can use it to ensure a
/// path is gone without racing against concurrent deletes.
pub async fn del(file: &str) -> Result<()> {
	let path = Path::from(file);
	let store = STORE.get()?;
	swallow_not_found(store.delete(&path).await)?;
	if let Some(cache) = CACHE.get_optional()? {
		swallow_not_found(cache.delete(&path).await)?;
	}
	Ok(())
}

fn swallow_not_found(r: std::result::Result<(), ObjectStoreError>) -> Result<()> {
	match r {
		Ok(())
		| Err(ObjectStoreError::NotFound {
			..
		}) => Ok(()),
		Err(e) => Err(e.into()),
	}
}

/// Hashes the bytes of a file to a string for the storage of a file.
pub fn hash(data: &[u8]) -> String {
	let mut hasher = Sha1::new();
	hasher.update(data);
	let result = hasher.finalize();
	let mut output = hex::encode(result);
	output.truncate(6);
	output
}

#[cfg(test)]
mod tests {
	use std::env;

	use temp_dir::TempDir;

	use super::*;

	#[test]
	fn test_initialize_store_env_var() {
		const ENV_VAR: &str = "SURREAL_TEST_OBS_INIT_ENV";
		let tmp = TempDir::new().unwrap();
		let env_dir = tmp.path().join("env_store");
		let url = Url::from_file_path(&env_dir).unwrap();
		unsafe { env::set_var(ENV_VAR, url.as_str()) };
		let store = initialize_store(ENV_VAR, "store").unwrap();
		assert!(env_dir.is_dir());
		assert!(store.to_string().contains("LocalFileSystem"));

		unsafe { env::remove_var(ENV_VAR) };
		assert!(env::var(ENV_VAR).is_err());
		let fallback_dir = tmp.path().join("default_store");
		let store = initialize_store(ENV_VAR, fallback_dir.to_str().unwrap()).unwrap();
		debug!("{store:?}");
		assert!(fallback_dir.is_dir());
	}

	#[tokio::test]
	async fn default_store_writes_under_the_default_dir() {
		let tmp = TempDir::new().unwrap();
		// An absolute `default_dir` replaces the current directory in the join.
		let root = tmp.path().join("store");
		let store = default_store(root.to_str().unwrap()).unwrap();
		assert!(root.is_dir());
		store.put(&Path::from("model.surml"), Bytes::from_static(b"model").into()).await.unwrap();
		assert_eq!(fs::read(root.join("model.surml")).unwrap(), b"model");
	}

	#[test]
	fn local_store_returns_err_when_path_cannot_be_created() {
		let tmp = TempDir::new().unwrap();
		let blocker = tmp.path().join("blocker_file");
		fs::write(&blocker, b"not a directory").unwrap();

		// Target itself is an existing regular file.
		let err = local_store(&blocker).unwrap_err();
		assert!(err.to_string().contains("Failed to create directory"), "{err:#}");

		// Parent component is a regular file, so subdirectory creation fails.
		let nested = blocker.join("store");
		let err = local_store(&nested).unwrap_err();
		assert!(err.to_string().contains("Failed to create directory"), "{err:#}");

		// Same path via `default_store` returns `Err` instead of panicking.
		let err = default_store(nested.to_str().unwrap()).unwrap_err();
		assert!(err.to_string().contains("Failed to create directory"), "{err:#}");
	}

	#[cfg(unix)]
	#[test]
	fn local_store_returns_err_when_parent_directory_is_read_only() {
		use std::os::unix::fs::PermissionsExt;

		let tmp = TempDir::new().unwrap();
		let readonly_parent = tmp.path().join("readonly");
		fs::create_dir(&readonly_parent).unwrap();
		fs::set_permissions(&readonly_parent, fs::Permissions::from_mode(0o555)).unwrap();

		// When running as root (UID 0), the kernel bypasses 0555 directory permissions.
		let probe = readonly_parent.join("probe");
		if fs::create_dir(&probe).is_ok() {
			let _ = fs::remove_dir(&probe);
			fs::set_permissions(&readonly_parent, fs::Permissions::from_mode(0o755)).unwrap();
			return;
		}

		let uncreatable = readonly_parent.join("store");
		let result = local_store(&uncreatable);
		fs::set_permissions(&readonly_parent, fs::Permissions::from_mode(0o755)).unwrap();

		let err = result.unwrap_err();
		assert!(err.to_string().contains("Failed to create directory"), "{err:#}");
	}

	#[test]
	fn store_from_env_url_rejects_invalid_and_uncreatable_urls() {
		const ENV_VAR: &str = "SURREAL_OBJECT_STORE";

		let err = store_from_env_url(ENV_VAR, "not a valid url").unwrap_err();
		assert!(err.to_string().contains("Invalid URL in SURREAL_OBJECT_STORE"), "{err:#}");

		let err = store_from_env_url(ENV_VAR, "unknown://bucket/path").unwrap_err();
		assert!(
			err.to_string().contains("Invalid store configuration in SURREAL_OBJECT_STORE"),
			"{err:#}"
		);

		let err = store_from_env_url(ENV_VAR, "file://remote-host/store").unwrap_err();
		assert!(err.to_string().contains("Invalid file path in SURREAL_OBJECT_STORE"), "{err:#}");

		let tmp = TempDir::new().unwrap();
		let blocker = tmp.path().join("regular_file");
		fs::write(&blocker, b"data").unwrap();
		let uncreatable_url = Url::from_file_path(blocker.join("store")).unwrap();
		let err = store_from_env_url(ENV_VAR, uncreatable_url.as_str()).unwrap_err();
		assert!(err.to_string().contains("Failed to create directory"), "{err:#}");
	}

	#[tokio::test]
	async fn lazy_store_does_not_poison_after_failed_initialization() {
		const ENV_VAR: &str = "SURREAL_TEST_OBS_LAZY_RECOVERY";
		let tmp = TempDir::new().unwrap();
		let store_path = tmp.path().join("store");
		// Block directory creation with a regular file at the target path.
		fs::write(&store_path, b"blocking file").unwrap();

		let url = Url::from_file_path(&store_path).unwrap();
		unsafe { env::set_var(ENV_VAR, url.as_str()) };

		let lazy = LazyStore::new(ENV_VAR, "store");

		// Repeated calls while uncreatable deterministically return `Err` without panicking.
		assert!(lazy.get().is_err());
		assert!(lazy.get().is_err());

		// Once the transient obstruction is cleared, initialization succeeds without
		// having poisoned the `OnceLock`.
		fs::remove_file(&store_path).unwrap();
		let store = lazy.get().expect("store initializes after obstruction is removed");
		store.put(&Path::from("ok.surml"), Bytes::from_static(b"payload").into()).await.unwrap();
		assert_eq!(fs::read(store_path.join("ok.surml")).unwrap(), b"payload");

		unsafe { env::remove_var(ENV_VAR) };
	}

	#[test]
	fn optional_cache_store_bypasses_uncreatable_default_but_rejects_invalid_env() {
		const ENV_VAR: &str = "SURREAL_TEST_OBS_OPTIONAL_CACHE";
		let tmp = TempDir::new().unwrap();
		let blocked_cache = tmp.path().join("cache_blocker");
		fs::write(&blocked_cache, b"blocking file").unwrap();

		unsafe { env::remove_var(ENV_VAR) };
		let lazy = LazyStore::new(ENV_VAR, blocked_cache.to_str().unwrap());
		assert!(lazy.get_optional().expect("uncreatable default cache is bypassed").is_none());

		unsafe { env::set_var(ENV_VAR, "invalid-url") };
		let lazy = LazyStore::new(ENV_VAR, blocked_cache.to_str().unwrap());
		let err = match lazy.get_optional() {
			Ok(_) => panic!("explicit invalid cache env var must fail"),
			Err(err) => err,
		};
		assert!(err.to_string().contains("Invalid URL"), "{err:#}");
		unsafe { env::remove_var(ENV_VAR) };
	}
}
