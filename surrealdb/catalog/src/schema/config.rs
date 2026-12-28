use anyhow::{Context as _, Result};
use common::fail;
use common::fmt::EscapeKwFreeIdent;
use revision::revisioned;
use surrealdb_types::{SqlFormat, ToSql, write_sql};

use crate::catalog::{ApiConfig, FromStored, StoredApiConfigDefinition};
pub use crate::expr::graphql_config::{
	GraphQLConfig, GraphQLFunctionsConfig, GraphQLIntrospectionConfig, GraphQLTablesConfig,
};
use crate::expr::statements::info::InfoStructure;
use crate::iam::ConfigKind;
use crate::impl_kv_value_catalog;
use crate::stored::Stored;
use crate::val::Value;

/// The config struct as it is stored on disk.
///
/// Only `Api` has a `Stored` twin. `DefaultConfig` and `GraphQLConfig` contain no
/// SurrealQL — they bottom out in `String`, `Strand`, `TableName` and `u32` — so
/// their stored and runtime forms are the same type, and [`FromStored`] clones
/// them through unchanged. `GraphQLConfig` is additionally the payload of the
/// expr-layer `ConfigInner::GraphQL` and a component of the GraphQL schema cache
/// key, so a `Stored` prefix would misdescribe it in most of its uses.
#[revisioned(revision = 1)]
#[derive(Clone, Debug, Eq, PartialEq, Hash, Stored)]
#[stored(since = "4.0")]
pub enum StoredConfigDefinition {
	#[stored(n = 1)]
	Default(DefaultConfig),
	#[stored(n = 2)]
	GraphQL(GraphQLConfig),
	#[stored(n = 3)]
	Api(StoredApiConfigDefinition),
}
impl_kv_value_catalog!(StoredConfigDefinition);

impl StoredConfigDefinition {
	/// Convert the config definition into a graphql config.
	#[allow(unused)]
	pub fn try_into_graphql(self) -> Result<GraphQLConfig> {
		match self {
			StoredConfigDefinition::GraphQL(g) => Ok(g),
			c @ (StoredConfigDefinition::Default(_) | StoredConfigDefinition::Api(_)) => {
				fail!("found {} when a graphql config was expected", c.to_sql())
			}
		}
	}

	/// Format the clause body (`DEFAULT ...`, `GRAPHQL ...`, `API ...`) without
	/// the leading `DEFINE CONFIG` header.
	pub fn fmt_clause_sql(&self, f: &mut String, fmt: SqlFormat) {
		match self {
			StoredConfigDefinition::Default(v) => v.fmt_sql(f, fmt),
			StoredConfigDefinition::GraphQL(v) => v.fmt_sql(f, fmt),
			StoredConfigDefinition::Api(v) => v.fmt_sql(f, fmt),
		}
	}
}

impl ToSql for StoredConfigDefinition {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		f.push_str("DEFINE CONFIG ");
		self.fmt_clause_sql(f, fmt);
	}
}

impl ConfigDefinition {
	/// See [`StoredConfigDefinition::name`]; same name derivation on the compiled
	/// form.
	pub fn name(&self) -> String {
		match self {
			ConfigDefinition::Default(_) => ConfigKind::Default.to_string(),
			ConfigDefinition::GraphQL(_) => ConfigKind::GraphQL.to_string(),
			ConfigDefinition::Api(_) => ConfigKind::Api.to_string(),
		}
	}

	/// Format the clause body (`DEFAULT ...`, `GRAPHQL ...`, `API ...`) without
	/// the leading `DEFINE CONFIG` header, so callers such as export can supply
	/// their own header (e.g. `DEFINE CONFIG OVERWRITE `).
	pub fn fmt_clause_sql(&self, f: &mut String, fmt: SqlFormat) {
		match self {
			ConfigDefinition::Default(v) => v.fmt_sql(f, fmt),
			ConfigDefinition::GraphQL(v) => v.fmt_sql(f, fmt),
			ConfigDefinition::Api(v) => v.fmt_sql(f, fmt),
		}
	}
}

impl ToSql for ConfigDefinition {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		f.push_str("DEFINE CONFIG ");
		self.fmt_clause_sql(f, fmt);
	}
}

impl InfoStructure for ConfigDefinition {
	fn structure(self) -> Value {
		match self {
			ConfigDefinition::Default(v) => Value::from(map!(
				"defaults" => v.structure()
			)),
			ConfigDefinition::GraphQL(v) => Value::from(map!(
				"graphql" => v.structure()
			)),
			ConfigDefinition::Api(v) => Value::from(map!(
				"api" => v.structure()
			)),
		}
	}
}

#[revisioned(revision = 1)]
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash, Stored)]
#[stored(since = "4.0")]
pub struct DefaultConfig {
	#[stored(n = 2)]
	pub namespace: Option<String>,
	#[stored(n = 4)]
	pub database: Option<String>,
}

impl ToSql for DefaultConfig {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		write_sql!(f, fmt, "DEFAULT");
		if let Some(namespace) = &self.namespace {
			write_sql!(f, fmt, " NAMESPACE {}", EscapeKwFreeIdent(namespace));
		}
		if let Some(database) = &self.database {
			write_sql!(f, fmt, " DATABASE {}", EscapeKwFreeIdent(database));
		}
	}
}

impl InfoStructure for DefaultConfig {
	fn structure(self) -> Value {
		Value::from(map!(
			"namespace", if let Some(x) = self.namespace => Value::String(x.into()),
			"database", if let Some(x) = self.database => Value::String(x.into()),
		))
	}
}

/// Runtime form of [`StoredConfigDefinition`]: the API config's permissions parsed;
/// the GraphQL and default configs are plain data and carry over unchanged.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigDefinition {
	Default(DefaultConfig),
	GraphQL(GraphQLConfig),
	Api(ApiConfig),
}

impl FromStored for ConfigDefinition {
	type Stored = StoredConfigDefinition;

	fn from_stored(stored: &StoredConfigDefinition) -> anyhow::Result<ConfigDefinition> {
		fn build(stored: &StoredConfigDefinition) -> anyhow::Result<ConfigDefinition> {
			Ok(match stored {
				StoredConfigDefinition::Default(c) => ConfigDefinition::Default(c.clone()),
				StoredConfigDefinition::GraphQL(c) => ConfigDefinition::GraphQL(c.clone()),
				StoredConfigDefinition::Api(c) => ConfigDefinition::Api(ApiConfig::from_stored(c)?),
			})
		}
		build(stored).with_context(|| {
			format!(
				"the stored `{}` config definition no longer compiles",
				match stored {
					StoredConfigDefinition::Default(_) => "default",
					StoredConfigDefinition::GraphQL(_) => "GraphQL",
					StoredConfigDefinition::Api(_) => "API",
				}
			)
		})
	}
}

impl ConfigDefinition {
	/// See [`StoredConfigDefinition::try_into_graphql`]; same conversion on
	/// the compiled form. Only the GraphQL schema builder consumes this, so it
	/// is gated to the same feature to stay dead-code-free on builds without it.
	#[cfg(feature = "graphql")]
	pub fn try_into_graphql(self) -> anyhow::Result<GraphQLConfig> {
		match self {
			ConfigDefinition::GraphQL(g) => Ok(g),
			c @ (ConfigDefinition::Default(_) | ConfigDefinition::Api(_)) => fail!(
				"found {} when a graphql config was expected",
				surrealdb_types::ToSql::to_sql(&c.to_stored())
			),
		}
	}

	/// Returns the API configuration, or an error naming the config kind
	/// actually found.
	pub fn try_as_api(&self) -> anyhow::Result<&ApiConfig> {
		match self {
			ConfigDefinition::Api(a) => Ok(a),
			c @ (ConfigDefinition::Default(_) | ConfigDefinition::GraphQL(_)) => fail!(
				"found {} when a api config was expected",
				surrealdb_types::ToSql::to_sql(&c.to_stored())
			),
		}
	}

	pub fn to_stored(&self) -> StoredConfigDefinition {
		match self {
			ConfigDefinition::Default(c) => StoredConfigDefinition::Default(c.clone()),
			ConfigDefinition::GraphQL(c) => StoredConfigDefinition::GraphQL(c.clone()),
			ConfigDefinition::Api(c) => StoredConfigDefinition::Api(c.to_stored()),
		}
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_types::{SqlFormat, ToSql};

	use super::{
		ApiConfig, ConfigDefinition, DefaultConfig, FromStored, GraphQLConfig,
		GraphQLFunctionsConfig, GraphQLIntrospectionConfig, GraphQLTablesConfig,
		StoredConfigDefinition,
	};
	use crate::catalog::{MiddlewareDefinition, Permission};
	use crate::val::{Duration, TableName, Value};

	#[test]
	fn to_sql_includes_define_config_prefix_and_clause_sql_omits_it() {
		let cases = [
			(
				ConfigDefinition::Default(DefaultConfig {
					namespace: Some("my_ns".to_owned()),
					database: Some("my_db".to_owned()),
				}),
				"DEFAULT NAMESPACE my_ns DATABASE my_db",
			),
			(
				ConfigDefinition::GraphQL(GraphQLConfig {
					tables: GraphQLTablesConfig::Exclude(vec![TableName::from("audit_log")]),
					functions: GraphQLFunctionsConfig::None,
					depth_limit: None,
					complexity_limit: None,
					introspection: GraphQLIntrospectionConfig::Auto,
				}),
				"GRAPHQL TABLES EXCLUDE audit_log FUNCTIONS NONE",
			),
			(
				ConfigDefinition::Api(ApiConfig {
					middleware: vec![MiddlewareDefinition {
						name: "api::timeout".into(),
						args: vec![Value::Duration(Duration::from_secs(1))],
					}],
					permissions: Permission::Full,
				}),
				"API MIDDLEWARE api::timeout(1s) PERMISSIONS FULL",
			),
		];

		for (cfg, expected_clause) in cases {
			let expected_stmt = format!("DEFINE CONFIG {expected_clause}");
			assert_eq!(cfg.to_sql(), expected_stmt);

			let mut clause = String::new();
			cfg.fmt_clause_sql(&mut clause, SqlFormat::SingleLine);
			assert_eq!(clause, expected_clause);

			let stored: StoredConfigDefinition = cfg.to_stored();
			assert_eq!(stored.to_sql(), expected_stmt);

			let mut stored_clause = String::new();
			stored.fmt_clause_sql(&mut stored_clause, SqlFormat::SingleLine);
			assert_eq!(stored_clause, expected_clause);

			let round_tripped = ConfigDefinition::from_stored(&stored).unwrap();
			assert_eq!(round_tripped.to_sql(), expected_stmt);
		}
	}
}
