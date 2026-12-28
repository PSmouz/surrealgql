//! Connection-scoped Grand Unified Configuration (GUC) parameter store.
//!
//! Implements PostgreSQL runtime configuration parameters, `SET [LOCAL|SESSION]`,
//! `SHOW`, `RESET [ALL]`, savepoint snapshotting, transaction rollback, and
//! status parameter change reporting.

use std::collections::HashMap;
use std::time::Duration;

use super::error::PgError;

/// A single GUC parameter entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GucEntry {
	pub name: String,
	pub default_value: String,
	pub current_value: String,
	pub description: String,
	pub is_status_param: bool,
	pub is_readonly: bool,
	pub is_ignored: bool,
}

/// Result of evaluating a `SHOW` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShowResult {
	Single {
		name: String,
		value: String,
	},
	All(Vec<GucEntry>),
}

/// A setting that names a mode of the transaction in progress. The transaction holds the mode,
/// so only `BEGIN` and `SET TRANSACTION` change it, and the setting reports it for as long as
/// the transaction lasts: between transactions it is the session's default for the mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransactionMode {
	/// `transaction_isolation`.
	Isolation,
	/// `transaction_read_only`.
	ReadOnly,
	/// `transaction_deferrable`.
	Deferrable,
}

impl TransactionMode {
	/// The mode the setting `name` reports, if it is one of them.
	pub(crate) fn of(name: &str) -> Option<Self> {
		Self::of_normalized(&normalize_name(name))
	}

	/// The mode the setting reports, for a name that [`normalize_name`] has already normalised.
	fn of_normalized(norm: &str) -> Option<Self> {
		match norm {
			"transaction_isolation" => Some(Self::Isolation),
			"transaction_read_only" => Some(Self::ReadOnly),
			"transaction_deferrable" => Some(Self::Deferrable),
			_ => None,
		}
	}

	/// The registered name of the setting.
	pub(crate) fn name(self) -> &'static str {
		match self {
			Self::Isolation => "transaction_isolation",
			Self::ReadOnly => "transaction_read_only",
			Self::Deferrable => "transaction_deferrable",
		}
	}

	/// The name of the setting that holds the default of the mode for the next transaction.
	fn default_name(self) -> &'static str {
		match self {
			Self::Isolation => "default_transaction_isolation",
			Self::ReadOnly => "default_transaction_read_only",
			Self::Deferrable => "default_transaction_deferrable",
		}
	}

	/// The refusal of a change to the setting that is not `SET TRANSACTION`, nor `SET` of a
	/// transaction in progress, and of a reset, which has no value to return to.
	pub(crate) fn cannot_reset(self) -> PgError {
		PgError::feature_not_supported(format!("parameter \"{}\" cannot be reset", self.name()))
	}
}

#[derive(Debug, Clone)]
struct SavepointSnapshot {
	name: String,
	locals: Option<HashMap<String, String>>,
	entries: HashMap<String, GucEntry>,
	session_overrides: HashMap<String, String>,
}

/// Canonical GUC parameter store for a client connection.
#[derive(Debug, Clone)]
pub(crate) struct GucStore {
	/// Known configuration parameters (keyed by canonical lowercase name).
	entries: HashMap<String, GucEntry>,
	/// Session-level overrides for custom placeholder parameters (e.g. `myapp.user_id`).
	session_overrides: HashMap<String, String>,
	/// Transaction-local overrides (active during an interactive transaction block).
	txn_locals: Option<HashMap<String, String>>,
	/// Savepoint snapshots: stack of `SavepointSnapshot`.
	savepoint_snapshots: Vec<SavepointSnapshot>,
	/// Snapshot of session state taken at transaction begin.
	txn_begin_snapshot: Option<(HashMap<String, GucEntry>, HashMap<String, String>)>,
}

impl Default for GucStore {
	fn default() -> Self {
		Self::new()
	}
}

impl GucStore {
	/// Create a new `GucStore` preloaded with standard PostgreSQL configuration parameters.
	pub(crate) fn new() -> Self {
		let mut store = Self {
			entries: HashMap::new(),
			session_overrides: HashMap::new(),
			txn_locals: None,
			savepoint_snapshots: Vec::new(),
			txn_begin_snapshot: None,
		};
		store.populate_defaults();
		store
	}

	fn register_full(
		&mut self,
		name: &str,
		default: &str,
		description: &str,
		is_status: bool,
		is_readonly: bool,
		is_ignored: bool,
	) {
		let norm = normalize_name(name);
		self.entries.insert(
			norm,
			GucEntry {
				name: name.to_string(),
				default_value: default.to_string(),
				current_value: default.to_string(),
				description: description.to_string(),
				is_status_param: is_status,
				is_readonly,
				is_ignored,
			},
		);
	}

	fn register(
		&mut self,
		name: &str,
		default: &str,
		description: &str,
		is_status: bool,
		is_readonly: bool,
	) {
		self.register_full(name, default, description, is_status, is_readonly, false);
	}

	fn register_ignored(&mut self, name: &str, default: &str, description: &str) {
		self.register_full(name, default, description, false, false, true);
	}

	fn populate_defaults(&mut self) {
		// Read-only parameters (55P02 on attempt to change)
		self.register("server_version", "16.0-surrealdb", "Shows the server version.", true, true);
		self.register(
			"server_version_num",
			"160000",
			"Shows the numeric server version.",
			false,
			true,
		);
		self.register(
			"server_encoding",
			"UTF8",
			"Shows the server (database) character set encoding.",
			true,
			true,
		);
		self.register(
			"integer_datetimes",
			"on",
			"Shows whether datetimes are 64-bit integer based.",
			true,
			true,
		);
		self.register(
			"is_superuser",
			"on",
			"Shows whether current user is a superuser.",
			true,
			true,
		);

		// Status parameters reported during startup and upon changes
		self.register(
			"client_encoding",
			"UTF8",
			"Sets the client's character set encoding.",
			true,
			false,
		);
		self.register(
			"DateStyle",
			"ISO, MDY",
			"Sets the display format for date and time values.",
			true,
			false,
		);
		self.register(
			"standard_conforming_strings",
			"on",
			"Causes '...' to treat backslashes literally in strings.",
			true,
			false,
		);
		self.register(
			"TimeZone",
			"UTC",
			"Sets the time zone for displaying and interpreting time stamps.",
			true,
			false,
		);
		self.register(
			"application_name",
			"",
			"Sets the application name to be reported in statistics and logs.",
			true,
			false,
		);
		// The user the connection authenticated as, which SQL privileges and `current_user` are
		// resolved against. Only the connection sets it, at startup
		// (`set_initial_session_authorization`): a client cannot name another user.
		self.register("session_authorization", "root", "Sets the session user name.", true, true);

		// Other common standard PostgreSQL parameters
		self.register(
			"search_path",
			"\"$user\", public",
			"Sets the schema search order for names that are not schema-qualified.",
			false,
			false,
		);
		self.register(
			"extra_float_digits",
			"1",
			"Sets the number of digits displayed for floating-point values.",
			false,
			false,
		);
		self.register(
			"statement_timeout",
			"0",
			"Sets the maximum allowed duration of any statement.",
			false,
			false,
		);
		self.register(
			"client_min_messages",
			"notice",
			"Sets the message levels that are sent to the client.",
			false,
			false,
		);
		self.register("bytea_output", "hex", "Sets the output format for bytea.", false, false);
		self.register(
			"intervalstyle",
			"postgres",
			"Sets the display format for interval values.",
			false,
			false,
		);
		self.register(
			"max_connections",
			"100",
			"Sets the maximum number of concurrent connections.",
			false,
			true,
		);
		self.register(
			"transaction_isolation",
			"repeatable read",
			"Sets the current transaction's isolation level.",
			false,
			false,
		);
		self.register(
			"transaction_read_only",
			"off",
			"Sets the current transaction's read-only status.",
			false,
			false,
		);
		self.register(
			"default_transaction_isolation",
			"repeatable read",
			"Sets the default isolation level for transactions.",
			false,
			false,
		);
		self.register(
			"default_transaction_read_only",
			"off",
			"Sets the default read-only status for transactions.",
			false,
			false,
		);
		self.register(
			"transaction_deferrable",
			"off",
			"Whether to defer a read-only serializable transaction until it can be executed with no \
			 possible serialization failures.",
			false,
			false,
		);
		self.register(
			"default_transaction_deferrable",
			"off",
			"Sets the default deferrable status of new transactions.",
			false,
			false,
		);
		self.register(
			"session_replication_role",
			"origin",
			"Sets the session's behavior for triggers and rewrite rules.",
			false,
			false,
		);
		self.register(
			"idle_in_transaction_session_timeout",
			"0",
			"Sets the maximum allowed duration of any idling transaction.",
			false,
			false,
		);
		self.register(
			"lock_timeout",
			"0",
			"Sets the maximum allowed duration of any wait for a lock.",
			false,
			false,
		);
		self.register("row_security", "on", "Enables row security.", false, false);
		self.register_ignored(
			"check_function_bodies",
			"on",
			"Check function bodies during CREATE FUNCTION.",
		);
		self.register_ignored(
			"default_tablespace",
			"",
			"Sets the default tablespace to create tables and indexes in.",
		);
		self.register_ignored(
			"gin_fuzzy_search_limit",
			"0",
			"Sets the maximum allowed result for exact match by GIN index.",
		);
		self.register_ignored(
			"session_replication_role",
			"origin",
			"Sets the session's behavior for triggers and rewrite rules.",
		);
		self.register_ignored(
			"synchronize_seqscans",
			"on",
			"Enable synchronized sequential scans.",
		);
		self.register_ignored("geqo", "on", "Enable genetic query optimization.");
		self.register_ignored(
			"cursor_tuple_fraction",
			"0.1",
			"Sets the planner's estimate of the fraction of a cursor's rows that will be retrieved.",
		);
		self.register("role", "none", "Sets the current role.", false, false);
	}

	/// Return whether the parameter is recognised as an ignored compatibility parameter.
	pub fn is_ignored(&self, name: &str) -> bool {
		let norm = normalize_name(name);
		self.entries.get(&norm).is_some_and(|e| e.is_ignored)
	}

	/// Retrieve the active effective value for a parameter (taking transaction-local
	/// overrides into account). A [`TransactionMode`] setting is the mode the transaction in
	/// progress holds, and the session's default for the mode when there is none.
	pub fn get(&self, name: &str) -> Option<&str> {
		let norm = normalize_name(name);
		if let Some(locals) = &self.txn_locals
			&& let Some(val) = locals.get(&norm)
		{
			return Some(val.as_str());
		}
		if let Some(mode) = TransactionMode::of_normalized(&norm) {
			return self.get(mode.default_name());
		}
		if let Some(val) = self.session_overrides.get(&norm) {
			return Some(val.as_str());
		}
		if let Some(entry) = self.entries.get(&norm) {
			return Some(entry.current_value.as_str());
		}
		None
	}

	/// Record the modes the interactive transaction in progress runs with, which the settings
	/// `transaction_isolation` and `transaction_read_only` report until the transaction ends.
	/// The modes are transaction-local values, so a savepoint restores them with the rest and
	/// the end of the transaction drops them. Nothing is recorded outside a transaction block.
	pub(crate) fn set_transaction_modes(&mut self, isolation: &str, read_only: bool) {
		if let Some(locals) = &mut self.txn_locals {
			locals.insert(TransactionMode::Isolation.name().to_owned(), isolation.to_owned());
			locals.insert(
				TransactionMode::ReadOnly.name().to_owned(),
				if read_only {
					"on"
				} else {
					"off"
				}
				.to_owned(),
			);
		}
	}

	/// Record whether the interactive transaction in progress is `DEFERRABLE`, which the setting
	/// `transaction_deferrable` reports until the transaction ends; see
	/// [`Self::set_transaction_modes`], whose modes it is one of.
	pub(crate) fn set_transaction_deferrable(&mut self, deferrable: bool) {
		if let Some(locals) = &mut self.txn_locals {
			locals.insert(
				TransactionMode::Deferrable.name().to_owned(),
				if deferrable {
					"on"
				} else {
					"off"
				}
				.to_owned(),
			);
		}
	}

	/// The zone that the effective `TimeZone` names: the clocks the text of a `timestamptz` is read
	/// and written in. The setting is validated when it is set, so a value that names no zone is
	/// one that was never set, and the zone is UTC.
	pub fn session_zone(&self) -> crate::time_zone::Zone {
		self.get("timezone")
			.and_then(crate::time_zone::zone_of)
			.unwrap_or(crate::time_zone::Zone::UTC)
	}

	/// Set the authenticated session user as the initial and default value of
	/// `session_authorization`.
	pub(crate) fn set_initial_session_authorization(&mut self, user: &str) {
		if let Some(entry) = self.entries.get_mut("session_authorization") {
			user.clone_into(&mut entry.default_value);
			user.clone_into(&mut entry.current_value);
		}
	}

	/// Return every effective GUC setting (built-in, session placeholder, and transaction-local)
	/// keyed by normalised lowercase parameter name, for exposure to `current_setting()`.
	pub(crate) fn effective_map(&self) -> HashMap<String, String> {
		let mut out = HashMap::with_capacity(
			self.entries.len()
				+ self.session_overrides.len()
				+ self.txn_locals.as_ref().map_or(0, HashMap::len),
		);
		for key in self.entries.keys() {
			if let Some(val) = self.get(key) {
				out.insert(key.clone(), val.to_owned());
			}
		}
		for key in self.session_overrides.keys() {
			if let Some(val) = self.get(key) {
				out.insert(key.clone(), val.to_owned());
			}
		}
		if let Some(locals) = &self.txn_locals {
			for key in locals.keys() {
				if let Some(val) = self.get(key) {
					out.insert(key.clone(), val.to_owned());
				}
			}
		}
		out
	}

	/// Set a configuration parameter from SQL `SET` syntax (stripping outer quotes and honouring
	/// unquoted `DEFAULT`).
	///
	/// If the parameter is a status parameter and its effective value changes, returns
	/// `Some((canonical_name, new_value))` so the caller can emit a `ParameterStatus` packet.
	///
	/// An identity setting ([`is_identity_setting`]) is refused with `42501`: it is written only
	/// through [`GucStore::set_identity`].
	pub fn set(
		&mut self,
		name: &str,
		value: &str,
		is_local: bool,
		in_transaction: bool,
	) -> Result<Option<(&'static str, String)>, PgError> {
		self.set_parsed(name, value, is_local, in_transaction, false)
	}

	/// Set an identity setting ([`is_identity_setting`]) as [`GucStore::set`] sets any other.
	/// The caller has already decided that the session may take the identity `value` names:
	/// the store keeps the value and checks nothing about it.
	pub(crate) fn set_identity(
		&mut self,
		name: &str,
		value: &str,
		is_local: bool,
		in_transaction: bool,
	) -> Result<Option<(&'static str, String)>, PgError> {
		self.set_parsed(name, value, is_local, in_transaction, true)
	}

	fn set_parsed(
		&mut self,
		name: &str,
		value: &str,
		is_local: bool,
		in_transaction: bool,
		identity_checked: bool,
	) -> Result<Option<(&'static str, String)>, PgError> {
		let trimmed = value.trim();
		let is_default = trimmed.eq_ignore_ascii_case("DEFAULT");
		let clean_val = strip_quotes(trimmed);
		let is_default = is_default || clean_val.eq_ignore_ascii_case("DEFAULT");
		self.set_value(name, clean_val, is_default, is_local, in_transaction, identity_checked)
	}

	/// Set a configuration parameter from `set_config(name, value, is_local)`.
	///
	/// Unlike SQL `SET`, `value` is taken literally (quotes are not stripped) and `None` resets the
	/// parameter to its default. Returns `(effective_value, optional_status_update)`. An identity
	/// setting is refused as [`GucStore::set`] refuses it.
	#[allow(clippy::type_complexity)]
	pub(crate) fn set_raw(
		&mut self,
		name: &str,
		value: Option<&str>,
		is_local: bool,
		in_transaction: bool,
	) -> Result<(String, Option<(&'static str, String)>), PgError> {
		let norm = normalize_name(name);
		let changed = match value {
			Some(raw) => self.set_value(name, raw, false, is_local, in_transaction, false)?,
			None => self.set_value(name, "", true, is_local, in_transaction, false)?,
		};
		let effective = self.get(&norm).unwrap_or("").to_owned();
		Ok((effective, changed))
	}

	fn set_value(
		&mut self,
		name: &str,
		clean_val: &str,
		is_default: bool,
		is_local: bool,
		in_transaction: bool,
		identity_checked: bool,
	) -> Result<Option<(&'static str, String)>, PgError> {
		let norm = normalize_name(name);

		// The check is made on the normalised name the store keys on, so no spelling of an
		// identity setting is written by a caller that has not checked the identity.
		if is_identity_setting(&norm) && !identity_checked {
			return Err(PgError::insufficient_privilege(format!(
				"permission denied to set parameter \"{norm}\""
			)));
		}

		// A mode of the transaction in progress is the transaction's to change: a value stored
		// here would be reported without being what the transaction runs with.
		if let Some(mode) = TransactionMode::of_normalized(&norm) {
			return Err(PgError::feature_not_supported(format!(
				"parameter \"{}\" can be changed only by SET TRANSACTION or by SET inside a \
				 transaction block",
				mode.name()
			)));
		}

		// Previous effective value for detecting status packet emission
		let prev_val = self.get(&norm).map(str::to_string);

		// Handle DEFAULT value reset
		if is_default {
			if let Some(entry) = self.entries.get(&norm)
				&& entry.is_readonly
			{
				return Err(PgError::cant_change_runtime_param(format!(
					"parameter \"{}\" cannot be changed",
					entry.name
				)));
			} else if !self.entries.contains_key(&norm) && !norm.contains('.') {
				return Err(PgError::undefined_object(format!(
					"unrecognized configuration parameter \"{name}\""
				)));
			}
			if is_local && in_transaction {
				if let Some(locals) = &mut self.txn_locals {
					locals.remove(&norm);
				}
			} else {
				self.session_overrides.remove(&norm);
				if let Some(entry) = self.entries.get_mut(&norm) {
					entry.current_value = entry.default_value.clone();
				}
			}
			let new_val = self.get(&norm).unwrap_or("").to_string();
			if let Some(canonical) = canonical_status_param(&norm)
				&& prev_val.as_deref() != Some(&new_val)
			{
				return Ok(Some((canonical, new_val)));
			}
			return Ok(None);
		}

		// Validate parameter and value
		if let Some(entry) = self.entries.get(&norm) {
			if entry.is_readonly {
				return Err(PgError::cant_change_runtime_param(format!(
					"parameter \"{}\" cannot be changed",
					entry.name
				)));
			}
			// Value validation
			match norm.as_str() {
				"bytea_output"
					if !clean_val.eq_ignore_ascii_case("hex")
						&& !clean_val.eq_ignore_ascii_case("escape") =>
				{
					return Err(PgError::invalid_parameter_value(format!(
						"invalid value for parameter \"bytea_output\": \"{clean_val}\""
					)));
				}
				"intervalstyle" if crate::encode::IntervalStyle::parse(clean_val).is_none() => {
					return Err(PgError::invalid_parameter_value(format!(
						"invalid value for parameter \"IntervalStyle\": \"{clean_val}\""
					)));
				}
				"datestyle" => {
					let current = self
						.get("datestyle")
						.and_then(|v| {
							crate::encode::DateStyle::parse(v, crate::encode::DateStyle::default())
						})
						.unwrap_or_default();
					if crate::encode::DateStyle::parse(clean_val, current).is_none() {
						return Err(PgError::invalid_parameter_value(format!(
							"invalid value for parameter \"DateStyle\": \"{clean_val}\""
						)));
					}
				}
				"extra_float_digits" => {
					let valid =
						clean_val.trim().parse::<i32>().is_ok_and(|n| (-15..=3).contains(&n));
					if !valid {
						return Err(PgError::invalid_parameter_value(format!(
							"invalid value for parameter \"extra_float_digits\": \"{clean_val}\""
						)));
					}
				}
				"standard_conforming_strings"
				| "row_security"
				| "check_function_bodies"
				| "default_transaction_read_only"
				| "default_transaction_deferrable"
					if !is_boolean_str(clean_val) =>
				{
					return Err(PgError::invalid_parameter_value(format!(
						"parameter \"{}\" requires a Boolean value",
						entry.name
					)));
				}
				// Statements outside a transaction block run read-write whatever the setting
				// says, so the setting cannot be turned on without being reported as something
				// that is not enforced.
				"default_transaction_read_only" if normalize_boolean_if_bool(clean_val) == "on" => {
					return Err(PgError::feature_not_supported(
						"default_transaction_read_only = on is not supported: a statement outside \
						 a transaction block cannot be made read-only",
					));
				}
				"statement_timeout" | "lock_timeout" | "idle_in_transaction_session_timeout"
					if parse_pg_timeout_ms(clean_val).is_err() =>
				{
					return Err(PgError::invalid_parameter_value(format!(
						"invalid value for parameter \"{}\": \"{clean_val}\"",
						entry.name
					)));
				}
				_ => {}
			}
		} else if !norm.contains('.') {
			// Unrecognized parameter that is not a placeholder
			return Err(PgError::undefined_object(format!(
				"unrecognized configuration parameter \"{name}\""
			)));
		}

		let normalized_val = if norm == "timezone" {
			crate::time_zone::canonical(clean_val)?
		} else if norm == "datestyle" {
			let current = self
				.get("datestyle")
				.and_then(|v| {
					crate::encode::DateStyle::parse(v, crate::encode::DateStyle::default())
				})
				.unwrap_or_default();
			crate::encode::DateStyle::parse(clean_val, current)
				.map(crate::encode::DateStyle::canonical)
				.ok_or_else(|| {
					PgError::invalid_parameter_value(format!(
						"invalid value for parameter \"DateStyle\": \"{clean_val}\""
					))
				})?
		} else if norm == "intervalstyle" {
			crate::encode::IntervalStyle::parse(clean_val)
				.map(|s| s.as_str().to_owned())
				.ok_or_else(|| {
					PgError::invalid_parameter_value(format!(
						"invalid value for parameter \"IntervalStyle\": \"{clean_val}\""
					))
				})?
		} else if norm == "extra_float_digits" {
			clean_val.trim().parse::<i32>().map(|n| n.to_string()).map_err(|_| {
				PgError::invalid_parameter_value(format!(
					"invalid value for parameter \"extra_float_digits\": \"{clean_val}\""
				))
			})?
		} else if matches!(
			norm.as_str(),
			"statement_timeout" | "lock_timeout" | "idle_in_transaction_session_timeout"
		) {
			let ms = parse_pg_timeout_ms(clean_val).map_err(|()| {
				PgError::invalid_parameter_value(format!(
					"invalid value for parameter \"{norm}\": \"{clean_val}\""
				))
			})?;
			format_pg_timeout_ms(ms)
		} else {
			normalize_boolean_if_bool(clean_val)
		};

		// Apply value according to scope
		if is_local {
			if in_transaction {
				let locals = self.txn_locals.get_or_insert_with(HashMap::new);
				locals.insert(norm.clone(), normalized_val);
			}
			// When run outside a transaction, SET LOCAL has no lasting effect in PostgreSQL.
		} else {
			// Session-wide setting clears transaction-local override for this parameter
			if let Some(locals) = &mut self.txn_locals {
				locals.remove(&norm);
			}
			if let Some(entry) = self.entries.get_mut(&norm) {
				entry.current_value = normalized_val;
			} else {
				self.session_overrides.insert(norm.clone(), normalized_val);
			}
		}

		let new_val = self.get(&norm).unwrap_or("").to_string();
		if let Some(canonical) = canonical_status_param(&norm)
			&& prev_val.as_deref() != Some(&new_val)
		{
			return Ok(Some((canonical, new_val)));
		}

		Ok(None)
	}

	/// Active `statement_timeout` duration, or `None` when disabled (`0`).
	pub fn statement_timeout(&self) -> Option<Duration> {
		let val = self.get("statement_timeout")?;
		let ms = parse_pg_timeout_ms(val).ok()?;
		(ms > 0).then(|| Duration::from_millis(ms))
	}

	/// Reset a configuration parameter to its default value, or reset all parameters.
	///
	/// Returns any status parameter updates that occurred as a result.
	pub fn reset(&mut self, name: &str) -> Result<Vec<(&'static str, String)>, PgError> {
		if name.eq_ignore_ascii_case("ALL") {
			let mut changed = Vec::new();
			let previous_status: Vec<(&'static str, Option<String>)> = STATUS_PARAMS
				.iter()
				.map(|&(canon, norm)| (canon, self.get(norm).map(str::to_string)))
				.collect();

			self.session_overrides.clear();
			// `RESET ALL` leaves the modes of the transaction in progress as they are.
			if let Some(locals) = &mut self.txn_locals {
				locals.retain(|name, _| TransactionMode::of_normalized(name).is_some());
			}
			for entry in self.entries.values_mut() {
				if !entry.is_readonly {
					entry.current_value = entry.default_value.clone();
				}
			}

			for (canon, old_val) in previous_status {
				let new_val = self.get(canon).unwrap_or("");
				if old_val.as_deref() != Some(new_val) {
					changed.push((canon, new_val.to_string()));
				}
			}
			return Ok(changed);
		}

		let norm = normalize_name(name);
		if let Some(mode) = TransactionMode::of_normalized(&norm) {
			return Err(mode.cannot_reset());
		}
		let prev_val = self.get(&norm).map(str::to_string);

		if let Some(entry) = self.entries.get_mut(&norm) {
			if entry.is_readonly {
				return Err(PgError::cant_change_runtime_param(format!(
					"parameter \"{}\" cannot be changed",
					entry.name
				)));
			}
			if let Some(locals) = &mut self.txn_locals {
				locals.remove(&norm);
			}
			self.session_overrides.remove(&norm);
			entry.current_value = entry.default_value.clone();

			let new_val = entry.current_value.clone();
			if let Some(canonical) = canonical_status_param(&norm)
				&& prev_val.as_deref() != Some(&new_val)
			{
				return Ok(vec![(canonical, new_val)]);
			}
			return Ok(vec![]);
		}

		if norm.contains('.') {
			if let Some(locals) = &mut self.txn_locals {
				locals.remove(&norm);
			}
			self.session_overrides.remove(&norm);
			return Ok(vec![]);
		}

		Err(PgError::undefined_object(format!("unrecognized configuration parameter \"{name}\"")))
	}

	/// Show current setting for a parameter, or all parameters (`SHOW ALL`).
	pub fn show(&self, name: &str) -> Result<ShowResult, PgError> {
		if name.eq_ignore_ascii_case("ALL") {
			let mut list = Vec::new();
			for entry in self.entries.values() {
				let current = self.get(&entry.name).unwrap_or(&entry.current_value);
				let mut e = entry.clone();
				e.current_value = current.to_string();
				list.push(e);
			}
			for (k, v) in &self.session_overrides {
				if !self.entries.contains_key(k) {
					list.push(GucEntry {
						name: k.clone(),
						default_value: String::new(),
						current_value: self.get(k).unwrap_or(v).to_string(),
						description: "Custom session variable.".to_string(),
						is_status_param: false,
						is_readonly: false,
						is_ignored: false,
					});
				}
			}
			list.sort_by(|a, b| a.name.cmp(&b.name));
			Ok(ShowResult::All(list))
		} else {
			let norm = normalize_name(name);
			if let Some(val) = self.get(&norm) {
				Ok(ShowResult::Single {
					name: norm,
					value: val.to_string(),
				})
			} else {
				Err(PgError::undefined_object(format!(
					"unrecognized configuration parameter \"{name}\""
				)))
			}
		}
	}

	/// The label `SHOW name` gives the column of its answer: the name the parameter is registered
	/// under (`TimeZone`, `DateStyle`), whatever case and spelling it was asked for in, which is
	/// the field name a client reads the value by. A name that is no registered parameter is
	/// labelled as normalised.
	pub fn show_label(&self, name: &str) -> String {
		let norm = normalize_name(name);
		self.entries.get(&norm).map_or(norm, |entry| entry.name.clone())
	}

	/// Notify that an interactive transaction block has begun (`BEGIN`).
	pub(crate) fn begin_transaction(&mut self) {
		self.txn_locals = Some(HashMap::new());
		self.savepoint_snapshots.clear();
		self.txn_begin_snapshot = Some((self.entries.clone(), self.session_overrides.clone()));
	}

	/// Notify that an interactive transaction block has committed (`COMMIT`).
	pub(crate) fn commit_transaction(&mut self) {
		self.txn_locals = None;
		self.savepoint_snapshots.clear();
		self.txn_begin_snapshot = None;
	}

	/// Notify that an interactive transaction block has aborted (`ROLLBACK`).
	///
	/// Reverts all transaction-local GUC overrides and session changes made inside
	/// the transaction block, and returns any status parameters that reverted.
	pub(crate) fn rollback_transaction(&mut self) -> Vec<(&'static str, String)> {
		let prev_status: Vec<(&'static str, Option<String>)> = STATUS_PARAMS
			.iter()
			.map(|&(canon, norm)| (canon, self.get(norm).map(str::to_string)))
			.collect();

		self.txn_locals = None;
		self.savepoint_snapshots.clear();
		if let Some((entries_snap, session_snap)) = self.txn_begin_snapshot.take() {
			self.entries = entries_snap;
			self.session_overrides = session_snap;
		}

		let mut changed = Vec::new();
		for (canon, old_val) in prev_status {
			let new_val = self.get(canon).unwrap_or("").to_string();
			if old_val.as_deref() != Some(&new_val) {
				changed.push((canon, new_val));
			}
		}

		changed
	}

	/// Snapshot current transaction-local GUC overrides and session entries at savepoint creation.
	pub(crate) fn savepoint(&mut self, name: &str) {
		let snap_locals = self.txn_locals.clone();
		self.savepoint_snapshots.push(SavepointSnapshot {
			name: name.to_owned(),
			locals: snap_locals,
			entries: self.entries.clone(),
			session_overrides: self.session_overrides.clone(),
		});
	}

	/// Rollback transaction-local GUC overrides and session changes to a previous savepoint
	/// snapshot.
	pub(crate) fn rollback_to_savepoint(
		&mut self,
		name: &str,
	) -> Result<Vec<(&'static str, String)>, PgError> {
		if let Some(pos) = self.savepoint_snapshots.iter().rposition(|s| s.name == name) {
			let prev_status: Vec<(&'static str, Option<String>)> = STATUS_PARAMS
				.iter()
				.map(|&(canon, norm)| (canon, self.get(norm).map(str::to_string)))
				.collect();

			let snap = self.savepoint_snapshots[pos].clone();
			self.savepoint_snapshots.truncate(pos + 1);

			self.txn_locals = snap.locals;
			self.entries = snap.entries;
			self.session_overrides = snap.session_overrides;

			let mut changed = Vec::new();
			for (canon, old_val) in prev_status {
				let new_val = self.get(canon).unwrap_or("").to_string();
				if old_val.as_deref() != Some(&new_val) {
					changed.push((canon, new_val));
				}
			}

			Ok(changed)
		} else {
			Err(PgError::invalid_savepoint(format!("savepoint \"{name}\" does not exist")))
		}
	}

	/// Release a savepoint and discard its snapshot.
	pub(crate) fn release_savepoint(&mut self, name: &str) -> Result<(), PgError> {
		if let Some(pos) = self.savepoint_snapshots.iter().rposition(|s| s.name == name) {
			self.savepoint_snapshots.truncate(pos);
			Ok(())
		} else {
			Err(PgError::invalid_savepoint(format!("savepoint \"{name}\" does not exist")))
		}
	}

	/// List of standard status parameters to emit during connection startup.
	pub fn startup_status_params(&self) -> Vec<(&'static str, &str)> {
		STATUS_PARAMS.iter().map(|&(canon, norm)| (canon, self.get(norm).unwrap_or(""))).collect()
	}
}

/// Whether `norm`, a name [`normalize_name`] has normalised, is a setting that decides the
/// identity a session acts with: `role`, which is `current_user`, or a JWT claim
/// ([`is_jwt_claim_setting`]), which row-level security policies read. The store writes such a
/// setting only through [`GucStore::set_identity`], which the checks of `SET ROLE` and of the
/// claim settings call, so any other way of setting it fails closed.
pub(crate) fn is_identity_setting(norm: &str) -> bool {
	norm == "role" || is_jwt_claim_setting(norm)
}

/// Whether `norm`, a name [`normalize_name`] has normalised, is `request.jwt.claims` or a
/// `request.jwt.claim.*` setting.
pub(crate) fn is_jwt_claim_setting(norm: &str) -> bool {
	norm == "request.jwt.claims" || norm.starts_with("request.jwt.claim.")
}

/// Normalize a parameter name: surrounding white space dropped, ASCII lower-cased, and an alias
/// replaced by the name it stands for. Every lookup and write of the store keys on this form, so
/// a caller that decides what a parameter is decides it on this form too.
pub fn normalize_name(name: &str) -> String {
	let lower = name.trim().to_ascii_lowercase();
	match lower.as_str() {
		"timezone" | "time zone" => "timezone".to_string(),
		"names" => "client_encoding".to_string(),
		other => other.to_string(),
	}
}

fn strip_quotes(s: &str) -> &str {
	if (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
		|| (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
	{
		&s[1..s.len() - 1]
	} else {
		s
	}
}

fn is_boolean_str(s: &str) -> bool {
	matches!(
		s.to_ascii_lowercase().as_str(),
		"on" | "off" | "true" | "false" | "yes" | "no" | "1" | "0"
	)
}

/// The Boolean a setting's text spells, in the spellings PostgreSQL accepts for the settings
/// here: `on`, `true`, `yes` and `1`, and `off`, `false`, `no` and `0`, in any case and quoted
/// or not. `None` for any other text.
pub(crate) fn boolean_setting(text: &str) -> Option<bool> {
	match strip_quotes(text.trim()).to_ascii_lowercase().as_str() {
		"on" | "true" | "yes" | "1" => Some(true),
		"off" | "false" | "no" | "0" => Some(false),
		_ => None,
	}
}

fn normalize_boolean_if_bool(s: &str) -> String {
	match s.to_ascii_lowercase().as_str() {
		"on" | "true" | "yes" | "1" => "on".to_string(),
		"off" | "false" | "no" | "0" => "off".to_string(),
		_ => s.to_string(),
	}
}

const STATUS_PARAMS: &[(&str, &str)] = &[
	("server_version", "server_version"),
	("server_encoding", "server_encoding"),
	("client_encoding", "client_encoding"),
	("DateStyle", "datestyle"),
	("integer_datetimes", "integer_datetimes"),
	("standard_conforming_strings", "standard_conforming_strings"),
	("TimeZone", "timezone"),
	("application_name", "application_name"),
	("is_superuser", "is_superuser"),
	("session_authorization", "session_authorization"),
];

fn canonical_status_param(norm: &str) -> Option<&'static str> {
	STATUS_PARAMS.iter().find(|&&(_, n)| n == norm).map(|&(canon, _)| canon)
}

/// Parse a PostgreSQL millisecond-based GUC timeout value (`statement_timeout`, `lock_timeout`,
/// `idle_in_transaction_session_timeout`) into milliseconds (`0` disables the timeout).
///
/// Accepts plain non-negative integers (interpreted as milliseconds) or a number followed by an
/// optional unit (`us`, `ms`, `s`, `min`, `h`, `d`). Rejects negative values and unknown units.
pub(crate) fn parse_pg_timeout_ms(raw: &str) -> Result<u64, ()> {
	let s = raw.trim();
	if s.is_empty() || s.starts_with('-') {
		return Err(());
	}
	let s = s.strip_prefix('+').unwrap_or(s);
	let num_end = s.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(s.len());
	let num_str = &s[..num_end];
	let unit = s[num_end..].trim().to_ascii_lowercase();
	if num_str.is_empty() || num_str == "." {
		return Err(());
	}
	let multiplier_us: u128 = match unit.as_str() {
		"" | "ms" => 1_000,
		"us" => 1,
		"s" => 1_000_000,
		"min" => 60_000_000,
		"h" => 3_600_000_000,
		"d" => 86_400_000_000,
		_ => return Err(()),
	};
	let total_us: u128 = if let Some((whole, frac)) = num_str.split_once('.') {
		if frac.contains('.') {
			return Err(());
		}
		let whole_val: u128 = if whole.is_empty() {
			0
		} else {
			whole.parse().map_err(|_| ())?
		};
		let mut acc = whole_val.checked_mul(multiplier_us).ok_or(())?;
		if !frac.is_empty() {
			let trimmed = &frac[..frac.len().min(9)];
			let frac_val: u128 = trimmed.parse().map_err(|_| ())?;
			let scale = 10u128.pow(trimmed.len() as u32);
			let frac_us = frac_val.checked_mul(multiplier_us).ok_or(())? / scale;
			acc = acc.checked_add(frac_us).ok_or(())?;
		}
		acc
	} else {
		let val: u128 = num_str.parse().map_err(|_| ())?;
		val.checked_mul(multiplier_us).ok_or(())?
	};
	if total_us == 0 {
		return Ok(0);
	}
	// Round sub-millisecond non-zero timeouts up to 1ms so they remain active.
	let ms = total_us.div_ceil(1_000);
	u64::try_from(ms).map_err(|_| ())
}

fn format_pg_timeout_ms(ms: u64) -> String {
	if ms == 0 {
		"0".to_string()
	} else if ms.is_multiple_of(86_400_000) {
		format!("{}d", ms / 86_400_000)
	} else if ms.is_multiple_of(3_600_000) {
		format!("{}h", ms / 3_600_000)
	} else if ms.is_multiple_of(60_000) {
		format!("{}min", ms / 60_000)
	} else if ms.is_multiple_of(1_000) {
		format!("{}s", ms / 1_000)
	} else {
		format!("{ms}ms")
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn test_guc_defaults_and_get() {
		let store = GucStore::new();
		assert_eq!(store.get("timezone"), Some("UTC"));
		assert_eq!(store.get("TIME ZONE"), Some("UTC"));
		assert_eq!(store.get("client_encoding"), Some("UTF8"));
		assert_eq!(store.get("server_version"), Some("16.0-surrealdb"));
	}

	#[test]
	fn test_guc_set_and_readonly() {
		let mut store = GucStore::new();
		let changed = store.set("timezone", "'Asia/Tokyo'", false, false).unwrap();
		assert_eq!(changed, Some(("TimeZone", "Asia/Tokyo".to_string())));
		assert_eq!(store.get("timezone"), Some("Asia/Tokyo"));

		// Readonly rejection
		let err = store.set("server_version", "15.0", false, false).unwrap_err();
		assert_eq!(err.code, "55P02");
	}

	#[test]
	fn show_labels_its_answer_with_the_registered_name_of_the_parameter() {
		let store = GucStore::new();
		for (asked, label) in [
			("timezone", "TimeZone"),
			("TIMEZONE", "TimeZone"),
			("TimeZone", "TimeZone"),
			("time zone", "TimeZone"),
			("TIME ZONE", "TimeZone"),
			("datestyle", "DateStyle"),
			("server_version", "server_version"),
			("SERVER_VERSION", "server_version"),
			("application_name", "application_name"),
			// A name that is no registered parameter is labelled as normalised.
			("My.Setting", "my.setting"),
		] {
			assert_eq!(store.show_label(asked), label, "{asked}");
		}
	}

	#[test]
	fn the_session_zone_follows_the_time_zone_setting() {
		use crate::time_zone::Zone;

		let mut store = GucStore::new();
		assert_eq!(store.session_zone(), Zone::UTC);
		let changed = store.set("timezone", "asia/tokyo", false, false).unwrap();
		assert_eq!(changed, Some(("TimeZone", "Asia/Tokyo".to_string())));
		assert!(matches!(store.session_zone(), Zone::Named(_)));

		// A value that names no zone is refused and the zone is kept.
		let err = store.set("timezone", "Asia/Tokio", false, false).unwrap_err();
		assert_eq!(err.code, "22023");
		assert_eq!(store.get("timezone"), Some("Asia/Tokyo"));
		assert!(matches!(store.session_zone(), Zone::Named(_)));

		store.reset("timezone").unwrap();
		assert_eq!(store.session_zone(), Zone::UTC);
	}

	#[test]
	fn test_guc_transaction_local_rollback() {
		let mut store = GucStore::new();
		store.set("timezone", "UTC", false, false).unwrap();

		// Begin transaction
		store.begin_transaction();
		let changed = store.set("timezone", "America/New_York", true, true).unwrap();
		assert_eq!(changed, Some(("TimeZone", "America/New_York".to_string())));
		assert_eq!(store.get("timezone"), Some("America/New_York"));

		// Rollback transaction restores session value and reports status param update
		let reverted = store.rollback_transaction();
		assert_eq!(reverted, vec![("TimeZone", "UTC".to_string())]);
		assert_eq!(store.get("timezone"), Some("UTC"));
	}

	#[test]
	fn test_guc_savepoint_rollback() {
		let mut store = GucStore::new();
		store.set("timezone", "UTC", false, false).unwrap();

		store.begin_transaction();
		store.savepoint("sp1");

		store.set("timezone", "Europe/London", true, true).unwrap();
		assert_eq!(store.get("timezone"), Some("Europe/London"));

		let reverted = store.rollback_to_savepoint("sp1").unwrap();
		assert_eq!(reverted, vec![("TimeZone", "UTC".to_string())]);
		assert_eq!(store.get("timezone"), Some("UTC"));

		store.commit_transaction();
	}

	#[test]
	fn the_transaction_modes_are_the_defaults_between_transactions_and_the_transactions_own_in_one()
	{
		let mut store = GucStore::new();
		assert_eq!(store.get("transaction_isolation"), Some("repeatable read"));
		assert_eq!(store.get("transaction_read_only"), Some("off"));

		// Between transactions they follow the session's defaults.
		store.set("default_transaction_isolation", "serializable", false, false).unwrap();
		assert_eq!(store.get("transaction_isolation"), Some("serializable"));

		// A transaction holds its own, and nothing is recorded outside one.
		store.set_transaction_modes("repeatable read", true);
		assert_eq!(store.get("transaction_isolation"), Some("serializable"));
		store.begin_transaction();
		store.set_transaction_modes("repeatable read", true);
		assert_eq!(store.get("transaction_isolation"), Some("repeatable read"));
		assert_eq!(store.get("transaction_read_only"), Some("on"));
		assert_eq!(store.get("default_transaction_isolation"), Some("serializable"));

		// A savepoint restores the modes it was taken with.
		store.savepoint("sp");
		store.set_transaction_modes("serializable", false);
		assert_eq!(store.get("transaction_read_only"), Some("off"));
		store.rollback_to_savepoint("sp").unwrap();
		assert_eq!(store.get("transaction_isolation"), Some("repeatable read"));
		assert_eq!(store.get("transaction_read_only"), Some("on"));

		// The end of the transaction drops them, by either way of ending it.
		store.commit_transaction();
		assert_eq!(store.get("transaction_isolation"), Some("serializable"));
		assert_eq!(store.get("transaction_read_only"), Some("off"));
		store.begin_transaction();
		store.set_transaction_modes("repeatable read", true);
		store.rollback_transaction();
		assert_eq!(store.get("transaction_isolation"), Some("serializable"));
		assert_eq!(store.get("transaction_read_only"), Some("off"));
	}

	#[test]
	fn a_transaction_mode_is_neither_set_nor_reset_as_a_setting() {
		let mut store = GucStore::new();
		for name in ["transaction_isolation", "TRANSACTION_READ_ONLY"] {
			for is_local in [false, true] {
				let err = store.set(name, "on", is_local, true).unwrap_err();
				assert_eq!(err.code, "0A000", "{name}");
			}
			let err = store.reset(name).unwrap_err();
			assert_eq!(err.code, "0A000", "{name}");
			assert_eq!(
				err.message,
				format!("parameter \"{}\" cannot be reset", name.to_ascii_lowercase())
			);
		}
		assert_eq!(store.get("transaction_isolation"), Some("repeatable read"));
		assert_eq!(store.get("transaction_read_only"), Some("off"));

		// `RESET ALL` drops what else the transaction set and keeps its modes.
		store.begin_transaction();
		store.set_transaction_modes("serializable", true);
		store.set("timezone", "Asia/Tokyo", true, true).unwrap();
		store.reset("ALL").unwrap();
		assert_eq!(store.get("timezone"), Some("UTC"));
		assert_eq!(store.get("transaction_isolation"), Some("serializable"));
		assert_eq!(store.get("transaction_read_only"), Some("on"));
	}

	#[test]
	fn a_default_read_only_mode_is_a_boolean_that_cannot_be_turned_on() {
		let mut store = GucStore::new();
		for on in ["on", "'ON'", "true", "yes", "1"] {
			let err = store.set("default_transaction_read_only", on, false, false).unwrap_err();
			assert_eq!(err.code, "0A000", "{on}");
		}
		let err = store.set("default_transaction_read_only", "maybe", false, false).unwrap_err();
		assert_eq!(err.code, "22023");
		for off in ["off", "'FALSE'", "no", "0", "default"] {
			store.set("default_transaction_read_only", off, false, false).unwrap();
			assert_eq!(store.get("default_transaction_read_only"), Some("off"), "{off}");
		}
	}

	#[test]
	fn a_boolean_setting_is_read_in_the_spellings_postgresql_accepts() {
		for (text, expected) in [
			("on", Some(true)),
			(" 'On' ", Some(true)),
			("TRUE", Some(true)),
			("yes", Some(true)),
			("1", Some(true)),
			("off", Some(false)),
			("\"false\"", Some(false)),
			("No", Some(false)),
			("0", Some(false)),
			("maybe", None),
			("2", None),
			("", None),
		] {
			assert_eq!(boolean_setting(text), expected, "{text:?}");
		}
	}

	#[test]
	fn test_guc_show_and_reset() {
		let mut store = GucStore::new();
		match store.show("timezone").unwrap() {
			ShowResult::Single {
				name,
				value,
			} => {
				assert_eq!(name, "timezone");
				assert_eq!(value, "UTC");
			}
			_ => panic!("expected single show result"),
		}

		match store.show("ALL").unwrap() {
			ShowResult::All(entries) => {
				assert!(entries.len() > 10);
			}
			_ => panic!("expected all show result"),
		}

		store.set("timezone", "Asia/Tokyo", false, false).unwrap();
		let reset_status = store.reset("timezone").unwrap();
		assert_eq!(reset_status, vec![("TimeZone", "UTC".to_string())]);
		assert_eq!(store.get("timezone"), Some("UTC"));
	}
	#[test]
	fn the_deferrable_mode_is_the_default_between_transactions_and_the_transactions_own_in_one() {
		let mut store = GucStore::new();
		assert_eq!(store.get("transaction_deferrable"), Some("off"));
		assert_eq!(store.get("default_transaction_deferrable"), Some("off"));

		// Between transactions it follows the session's default, and nothing is recorded
		// outside a transaction block.
		store.set("default_transaction_deferrable", "on", false, false).unwrap();
		assert_eq!(store.get("transaction_deferrable"), Some("on"));
		store.set_transaction_deferrable(false);
		assert_eq!(store.get("transaction_deferrable"), Some("on"));

		// A transaction holds its own, which ends with it.
		store.begin_transaction();
		store.set_transaction_deferrable(false);
		assert_eq!(store.get("transaction_deferrable"), Some("off"));
		assert_eq!(store.get("default_transaction_deferrable"), Some("on"));
		store.commit_transaction();
		assert_eq!(store.get("transaction_deferrable"), Some("on"));
		store.begin_transaction();
		store.set_transaction_deferrable(false);
		store.rollback_transaction();
		assert_eq!(store.get("transaction_deferrable"), Some("on"));

		// The default is a Boolean, which only `SET TRANSACTION` changes for the transaction.
		let err = store.set("default_transaction_deferrable", "maybe", false, false).unwrap_err();
		assert_eq!(err.code, "22023");
		assert_eq!(
			store.set("transaction_deferrable", "on", false, false).unwrap_err().code,
			"0A000"
		);
		assert_eq!(store.reset("transaction_deferrable").unwrap_err().code, "0A000");
	}

	#[test]
	fn statement_timeout_parses_units_and_rejects_invalid_values() {
		let mut store = GucStore::new();
		assert_eq!(store.statement_timeout(), None);

		store.set("statement_timeout", "500", false, false).unwrap();
		assert_eq!(store.get("statement_timeout"), Some("500ms"));
		assert_eq!(store.statement_timeout(), Some(Duration::from_millis(500)));

		store.set("statement_timeout", "2s", false, false).unwrap();
		assert_eq!(store.get("statement_timeout"), Some("2s"));
		assert_eq!(store.statement_timeout(), Some(Duration::from_secs(2)));

		store.set("statement_timeout", "1.5s", false, false).unwrap();
		assert_eq!(store.get("statement_timeout"), Some("1500ms"));
		assert_eq!(store.statement_timeout(), Some(Duration::from_millis(1500)));

		store.set("statement_timeout", "1min", false, false).unwrap();
		assert_eq!(store.get("statement_timeout"), Some("1min"));
		assert_eq!(store.statement_timeout(), Some(Duration::from_secs(60)));

		store.set("statement_timeout", "0", false, false).unwrap();
		assert_eq!(store.get("statement_timeout"), Some("0"));
		assert_eq!(store.statement_timeout(), None);

		assert_eq!(store.set("statement_timeout", "-10", false, false).unwrap_err().code, "22023");
		assert_eq!(
			store.set("statement_timeout", "10fortnights", false, false).unwrap_err().code,
			"22023"
		);
	}

	#[test]
	fn an_identity_setting_is_written_only_through_its_checked_setter() {
		let mut store = GucStore::new();
		for name in [
			"role",
			" role",
			"ROLE\t",
			"request.jwt.claims",
			" request.jwt.claim.sub",
			"Request.JWT.Claim.Tenant ",
		] {
			assert_eq!(
				store.set(name, "'alice'", false, false).unwrap_err().code,
				"42501",
				"{name:?}"
			);
			assert_eq!(
				store.set(name, "DEFAULT", false, false).unwrap_err().code,
				"42501",
				"{name:?}"
			);
			assert_eq!(
				store.set_raw(name, Some("alice"), true, true).unwrap_err().code,
				"42501",
				"{name:?}"
			);
			assert_eq!(
				store.set_raw(name, None, false, false).unwrap_err().code,
				"42501",
				"{name:?}"
			);
		}
		assert_eq!(store.get("role"), Some("none"));
		assert_eq!(store.get("request.jwt.claim.sub"), None);

		store.set_identity("role", "viewer", false, false).expect("a checked role is kept");
		assert_eq!(store.get(" ROLE "), Some("viewer"));
		store
			.set_identity("request.jwt.claim.sub", "user:alice", false, false)
			.expect("a checked claim is kept");
		assert_eq!(store.get("request.jwt.claim.sub"), Some("user:alice"));
		// A name that only begins like a claim setting is an ordinary placeholder.
		store.set("request.jwt.claimsx", "x", false, false).expect("a placeholder is set");
		assert_eq!(store.get("request.jwt.claimsx"), Some("x"));
	}
}
