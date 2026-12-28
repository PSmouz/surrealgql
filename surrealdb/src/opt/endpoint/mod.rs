#[cfg(all(feature = "protocol-grpc", not(target_family = "wasm")))]
mod grpc;
#[cfg(http_engine)]
mod http;
#[cfg(ws_engine)]
mod ws;

#[cfg(feature = "kv-mem")]
mod mem;
#[cfg(feature = "kv-surrealkv")]
mod surrealkv;

#[cfg(any(feature = "kv-mem", feature = "kv-surrealkv"))]
mod local;

use url::Url;

use super::Config;
use crate::{Connection, Error, Result};

/// A server address used to connect to the server
#[derive(Debug, Clone)]
pub struct Endpoint {
	#[doc(hidden)]
	pub url: Url,
	#[doc(hidden)]
	pub path: String,
	#[cfg_attr(not(any(feature = "kv-mem", feature = "kv-surrealkv")), allow(dead_code))]
	pub(crate) query: Option<String>,
	#[cfg_attr(not(any(feature = "kv-mem", feature = "kv-surrealkv")), allow(dead_code))]
	pub(crate) literal_path: bool,
	pub(crate) config: Config,
}

impl Endpoint {
	pub(crate) fn new(url: Url) -> Self {
		Self {
			url,
			path: String::new(),
			query: None,
			literal_path: false,
			config: Default::default(),
		}
	}

	#[doc(hidden)]
	pub fn parse_kind(&self) -> Result<EndpointKind> {
		let kind = EndpointKind::from(self.url.scheme());
		if let EndpointKind::Unsupported(s) = kind {
			Err(Error::configuration(format!("Unsupported scheme: {s}"), None))
		} else {
			Ok(kind)
		}
	}

	/// Append a query parameter for the local storage engine without mutating
	/// `self.path` (which may hold a literal `?` when constructed from a
	/// filesystem [`std::path::Path`] / [`std::path::PathBuf`]).
	/// Only used when a local engine (e.g. `kv-mem`, `kv-surrealkv`) is enabled.
	#[cfg_attr(not(any(feature = "kv-mem", feature = "kv-surrealkv")), allow(dead_code))]
	pub(crate) fn append_query_param(&mut self, key: &str, value: &str) {
		match &mut self.query {
			Some(query) => {
				query.push('&');
				query.push_str(key);
				query.push('=');
				query.push_str(value);
			}
			None => {
				self.query = Some(format!("{key}={value}"));
			}
		}
	}
}

/// A trait for converting inputs to a server address object
pub trait IntoEndpoint<Scheme>: into_endpoint::Sealed<Scheme> {}

pub(crate) mod into_endpoint {
	pub trait Sealed<Scheme> {
		/// The client implied by this scheme and address combination
		type Client: super::Connection;
		/// Converts an input into a server address object
		fn into_endpoint(self) -> super::Result<super::Endpoint>;
	}
}

fn replace_tilde(path: &str) -> String {
	if path.starts_with("~/") {
		let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_owned());
		path.replacen("~/", &format!("{home}/"), 1)
	} else if path.starts_with("~\\") {
		let home = std::env::var("HOMEPATH").unwrap_or_else(|_| ".".to_owned());
		path.replacen("~\\", &format!("{home}\\"), 1)
	} else {
		path.to_owned()
	}
}

pub(crate) fn path_to_string(protocol: &str, path: impl AsRef<std::path::Path>) -> String {
	use std::path::Path;

	use path_clean::PathClean;

	let path = path.as_ref().display().to_string();
	let expanded = replace_tilde(&path);
	let cleaned = Path::new(&expanded).clean();
	format!("{protocol}{}", cleaned.display())
}

/// Formats a connection string (`"path/to/db"` or `"path/to/db?key=value"`)
/// with `protocol`, cleaning only the path portion before `?` so query
/// parameters are preserved without path normalization altering them.
pub(crate) fn connection_str_to_string(protocol: &str, input: &str) -> String {
	match input.split_once('?') {
		Some((path_part, query_part)) => {
			format!("{}?{query_part}", path_to_string(protocol, path_part))
		}
		None => path_to_string(protocol, input),
	}
}

#[cfg(test)]
mod tests {
	use std::path::{Path, PathBuf};

	use super::*;

	#[test]
	fn test_path_to_string() {
		let paths = [
			// Unix-like paths
			"path/to/db",
			"/path/to/db",
			// Windows paths
			"path\\to\\db",
			"\\path\\to\\db",
			"c:path\\to\\db",
			"c:\\path\\to\\db",
		];

		let scheme = "scheme://";

		for path in paths {
			let expanded = replace_tilde(path);
			assert_eq!(expanded, path, "failed to replace `{path}`");

			let converted = path_to_string(scheme, path);
			assert_eq!(converted, format!("{scheme}{path}"), "failed to convert `{path}`");
		}
	}

	#[test]
	fn test_path_to_string_preserves_question_mark_in_filesystem_paths() {
		let scheme = "surrealkv://";
		let raw = PathBuf::from("/srv/data/sub/../tenant?sync=never&block_cache_capacity=999.db");
		let converted = path_to_string(scheme, &raw);
		assert_eq!(
			converted,
			"surrealkv:///srv/data/tenant?sync=never&block_cache_capacity=999.db"
		);

		let path_ref = Path::new("/srv/data/a?b/c/../d?e=1");
		assert_eq!(path_to_string(scheme, path_ref), "surrealkv:///srv/data/a?b/d?e=1");
	}

	#[test]
	fn test_connection_str_to_string_preserves_query_params() {
		let scheme = "surrealkv://";
		assert_eq!(
			connection_str_to_string(scheme, "/srv/data/sub/../db?sync=never&dir=/a/../b"),
			"surrealkv:///srv/data/db?sync=never&dir=/a/../b"
		);
	}

	#[test]
	#[allow(clippy::unwrap_used)]
	fn test_append_query_param_keeps_literal_path_intact() {
		let mut endpoint = Endpoint::new(Url::parse("surrealkv://").unwrap());
		endpoint.path = "surrealkv:///tmp/tenant?sync=never.db".to_owned();
		endpoint.literal_path = true;
		endpoint.append_query_param("versioned", "true");
		endpoint.append_query_param("sync", "every");

		assert_eq!(endpoint.path, "surrealkv:///tmp/tenant?sync=never.db");
		assert_eq!(endpoint.query.as_deref(), Some("versioned=true&sync=every"));
	}

	#[test]
	fn test_deprecated_schemes_map_to_surrealkv() {
		// The deprecated spellings still open the SurrealKV datastore
		for scheme in ["surrealkv", "rocksdb", "indxdb"] {
			assert!(
				matches!(EndpointKind::from(scheme), EndpointKind::SurrealKv),
				"`{scheme}` should map to SurrealKv"
			);
		}
	}
}

#[derive(Debug)]
#[doc(hidden)]
pub enum EndpointKind {
	Http,
	Https,
	Ws,
	Wss,
	#[cfg(not(target_family = "wasm"))]
	Grpc,
	#[cfg(not(target_family = "wasm"))]
	Grpcs,
	Memory,
	TiKv,
	Unsupported(String),
	SurrealKv,
}

impl From<&str> for EndpointKind {
	fn from(s: &str) -> Self {
		match s {
			"http" => Self::Http,
			"https" => Self::Https,
			"ws" => Self::Ws,
			"wss" => Self::Wss,
			#[cfg(not(target_family = "wasm"))]
			"grpc" => Self::Grpc,
			#[cfg(not(target_family = "wasm"))]
			"grpcs" => Self::Grpcs,
			"mem" => Self::Memory,
			"tikv" => Self::TiKv,
			"surrealkv" => Self::SurrealKv,
			// `rocksdb` and `indxdb` are deprecated spellings of `surrealkv`. They still open
			// the SurrealKV datastore, and are logged so that the connection string can change.
			// Only the scheme is named, never the path.
			"rocksdb" | "indxdb" => {
				tracing::warn!(
					"The `{s}://` scheme is deprecated and will be removed. Use `surrealkv://` \
					 instead: the database is opened as SurrealKV"
				);
				Self::SurrealKv
			}
			_ => Self::Unsupported(s.to_owned()),
		}
	}
}

#[doc(hidden)]
impl EndpointKind {
	pub fn is_remote(&self) -> bool {
		matches!(
			self,
			EndpointKind::Http | EndpointKind::Https | EndpointKind::Ws | EndpointKind::Wss
		) || self.is_grpc()
	}

	#[cfg(not(target_family = "wasm"))]
	fn is_grpc(&self) -> bool {
		matches!(self, EndpointKind::Grpc | EndpointKind::Grpcs)
	}

	#[cfg(target_family = "wasm")]
	fn is_grpc(&self) -> bool {
		false
	}

	pub fn is_local(&self) -> bool {
		!self.is_remote()
	}
}
