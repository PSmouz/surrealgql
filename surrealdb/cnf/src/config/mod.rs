//! Generic string-pair configuration map used to configure subsystems from
//! environment variables, connection-string query parameters, or code.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use tracing::warn;

mod duration;
pub use duration::{format_duration, parse_duration};

/// Tracks which keys have been queried on a [`ConfigMap`] (and any maps cloned,
/// key-mapped, or joined from it) via [`ConfigMap::parse_key_with`] or
/// [`ConfigMap::has_key`].
#[derive(Clone, Debug, Default)]
pub struct ReadTracker {
	keys: Arc<Mutex<HashSet<String>>>,
}

impl ReadTracker {
	/// Creates a new empty tracker.
	pub fn new() -> Self {
		Self::default()
	}

	/// Returns `true` if `key` was queried on any [`ConfigMap`] carrying this tracker.
	pub fn was_read(&self, key: &str) -> bool {
		self.keys.lock().unwrap_or_else(|e| e.into_inner()).contains(key)
	}

	fn record(&self, key: &str) {
		let mut guard = self.keys.lock().unwrap_or_else(|e| e.into_inner());
		if !guard.contains(key) {
			guard.insert(key.to_owned());
		}
	}
}

/// A map with a set of configuration values stored as pairs of strings.
#[derive(Clone, Debug)]
pub struct ConfigMap {
	values: HashMap<String, String>,
	read_trackers: Vec<ReadTracker>,
}

impl Default for ConfigMap {
	fn default() -> Self {
		Self::empty()
	}
}

impl ConfigMap {
	/// Returns an empty map.
	pub fn empty() -> Self {
		ConfigMap {
			values: HashMap::new(),
			read_trackers: Vec::new(),
		}
	}

	/// Attach a [`ReadTracker`] that records every key queried on this map (and
	/// on maps cloned, key-mapped, or joined with it).
	pub fn with_read_tracker(mut self, tracker: ReadTracker) -> Self {
		self.read_trackers.push(tracker);
		self
	}

	/// Adds a new key and value into the config map, will overwrite existing values.
	pub fn with_key_value<K, V>(mut self, key: K, value: V) -> Self
	where
		String: From<K>,
		String: From<V>,
	{
		self.values.insert(key.into(), value.into());
		self
	}

	/// Creates a config map from all the environment variables prefixed with `SURREAL_`
	pub fn from_env() -> Self {
		Self::from_env_prefix("SURREAL_")
	}

	/// Creates a config map from all the environment variables prefixed with the specific prefix.
	pub fn from_env_prefix(prefix: &str) -> Self {
		let mut values = HashMap::new();
		for (k, v) in std::env::vars() {
			let Some(x) = k.strip_prefix(prefix) else {
				continue;
			};

			let key_name = x.to_lowercase();
			values.insert(key_name, v);
		}
		ConfigMap {
			values,
			read_trackers: Vec::new(),
		}
	}

	/// Map all the keys in the config map with the given closure.
	pub fn map_keys<F: FnMut(String) -> String>(self, mut f: F) -> Self {
		Self {
			values: self.values.into_iter().map(|(k, v)| (f(k), v)).collect(),
			read_trackers: self.read_trackers,
		}
	}

	/// Creates a config map from all the environment variables
	pub fn from_config_string(s: &str) -> Self {
		let values = s
			.split('&')
			.filter_map(|x| {
				let (k, v) = x.split_once('=')?;
				Some((k.to_lowercase(), v.to_string()))
			})
			.collect();

		ConfigMap {
			values,
			read_trackers: Vec::new(),
		}
	}

	/// Join two config maps together prefering the values not in self.
	pub fn join(mut self, other: ConfigMap) -> Self {
		for (k, v) in other.values {
			self.values.insert(k, v);
		}
		self.read_trackers.extend(other.read_trackers);
		self
	}

	/// Load a config type from the map.
	pub fn load<C: Config>(&self) -> C {
		let mut def = C::default();
		def.parse(self);
		def
	}

	/// Parse a value out of the map if it exists.
	///
	/// If either the key does not exist or the parsing values the value is unaltered.
	pub fn parse_key<S: FromStr>(&self, key: &str, value: &mut S) -> &Self {
		self.parse_key_with(key, value, |x| S::from_str(x).ok())
	}

	pub fn parse_key_option<S: FromStr>(&self, key: &str, value: &mut Option<S>) -> &Self {
		self.parse_key_with(key, value, |x| S::from_str(x).ok().map(Some))
	}

	/// Parse a boolean out of the map if it exists.
	///
	/// If either the key does not exist or the parsing values the value is unaltered.
	pub fn parse_key_bool(&self, key: &str, value: &mut bool) -> &Self {
		self.parse_key_with(key, value, |x| {
			if x.eq_ignore_ascii_case("true") || x == "1" {
				Some(true)
			} else if x.eq_ignore_ascii_case("false") || x == "0" {
				Some(false)
			} else {
				None
			}
		})
	}

	/// Parse a value out of the map if it exists.
	/// Takes a closure which can be used to define how to parse the string
	///
	/// If either the key does not exist or the parsing closure returns `None` the value is
	/// unaltered.
	pub fn parse_key_with<R, F: FnOnce(&str) -> Option<R>>(
		&self,
		key: &str,
		value: &mut R,
		f: F,
	) -> &Self {
		for tracker in &self.read_trackers {
			tracker.record(key);
		}

		let Some(v) = self.values.get(key) else {
			return self;
		};

		let Some(v) = f(v) else {
			warn!("Could not parse configuration value for key `{}`", key.to_uppercase());
			return self;
		};

		*value = v;
		self
	}

	pub fn has_key(&self, key: &str) -> bool {
		for tracker in &self.read_trackers {
			tracker.record(key);
		}
		self.values.contains_key(key)
	}
}

/// Trait for types which contain configureation information.
pub trait Config: Default {
	fn parse(&mut self, map: &ConfigMap);
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn read_tracker_records_queries_across_join_map_and_clone() {
		let tracker = ReadTracker::new();
		let params = ConfigMap::from_config_string("known=42&typo=7")
			.map_keys(|k| format!("datastore_{k}"))
			.with_read_tracker(tracker.clone());
		let merged = ConfigMap::empty()
			.with_key_value("unrelated", "1")
			.join(params)
			.with_key_value("x", "2");

		let mut known = 0u32;
		let mut absent = 0u32;
		let cloned = merged.clone().with_key_value("extra", "3");
		cloned.parse_key("datastore_known", &mut known).parse_key("datastore_absent", &mut absent);
		let _ = merged.has_key("datastore_probed");

		assert_eq!(known, 42);
		assert!(tracker.was_read("datastore_known"));
		assert!(tracker.was_read("datastore_absent"));
		assert!(tracker.was_read("datastore_probed"));
		assert!(!tracker.was_read("datastore_typo"));
	}

	#[test]
	fn parse_key_bool_is_case_insensitive() {
		for raw in ["true", "TRUE", "True", "1"] {
			let mut val = false;
			ConfigMap::empty().with_key_value("k", raw).parse_key_bool("k", &mut val);
			assert!(val, "{raw} should parse as true");
		}
		for raw in ["false", "FALSE", "False", "0"] {
			let mut val = true;
			ConfigMap::empty().with_key_value("k", raw).parse_key_bool("k", &mut val);
			assert!(!val, "{raw} should parse as false");
		}
		// Invalid spellings leave the existing value untouched.
		let mut val = false;
		ConfigMap::empty().with_key_value("k", "yes").parse_key_bool("k", &mut val);
		assert!(!val);
	}
}
