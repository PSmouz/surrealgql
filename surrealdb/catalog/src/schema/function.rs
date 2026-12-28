use anyhow::Context as _;
use revision::revisioned;
use surrealdb_strand::Strand;
use surrealdb_types::{SqlFormat, ToSql};

use crate::catalog::auth::AuthLimit;
use crate::catalog::{
	BlockText, FromStored, KindText, LogicalBlockBody, LogicalPermissionBody, Permission,
	StoredPermission,
};
use crate::expr::logical::{LogicalOp, LogicalPermission};
use crate::expr::statements::DefineFunctionStatement;
use crate::expr::statements::define::DefineKind;
use crate::expr::statements::info::InfoStructure;
use crate::expr::{Block, Kind};
use crate::stored::Stored;
use crate::val::Value;
use crate::{expr as runtime, impl_kv_value_catalog};

/// Whose permissions the body of a function runs with.
///
/// The stored twin of [`runtime::statements::define::FunctionSecurity`]: this
/// form is persisted inside function definitions, so it owns the revision
/// encoding and must not change shape or variant order without a revision bump.
#[revisioned(revision = 1)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Stored)]
#[stored(since = "4.1")]
pub enum FunctionSecurity {
	/// The body runs with table and field permissions lifted, bounded by the
	/// function's `AUTH LIMIT`.
	#[stored(n = 1)]
	Definer,
	/// The body runs under the permissions of the caller, bounded by the
	/// function's `AUTH LIMIT`.
	#[default]
	#[stored(n = 2)]
	Invoker,
}

impl From<runtime::statements::define::FunctionSecurity> for FunctionSecurity {
	fn from(v: runtime::statements::define::FunctionSecurity) -> Self {
		match v {
			runtime::statements::define::FunctionSecurity::Definer => Self::Definer,
			runtime::statements::define::FunctionSecurity::Invoker => Self::Invoker,
		}
	}
}

impl From<FunctionSecurity> for runtime::statements::define::FunctionSecurity {
	fn from(v: FunctionSecurity) -> Self {
		match v {
			FunctionSecurity::Definer => Self::Definer,
			FunctionSecurity::Invoker => Self::Invoker,
		}
	}
}

impl InfoStructure for FunctionSecurity {
	fn structure(self) -> Value {
		Value::from(
			runtime::statements::define::FunctionSecurity::from(self).to_string().to_lowercase(),
		)
	}
}

#[revisioned(revision = 5)]
#[derive(Clone, Debug, Eq, PartialEq, Hash, Stored)]
#[stored(since = "4.0")]
pub struct StoredFunctionDefinition {
	#[stored(n = 2)]
	pub name: Strand,
	/// Canonical SurrealQL kind-grammar text for each argument's declared type.
	#[revision(end = 4, convert_fn = "convert_args")]
	pub old_args: Vec<(String, Kind)>,
	#[revision(start = 4)]
	#[stored(n = 4)]
	pub args: Vec<(String, KindText)>,
	/// Canonical SurrealQL text of the function's `{ ... }` body block.
	#[stored(n = 6)]
	pub block: BlockText,
	#[stored(
		n = 1,
		ignorable,
		independent = "a comment is text for people and no other field reads it"
	)]
	pub comment: Option<String>,
	#[stored(n = 8)]
	pub permissions: StoredPermission,
	/// Canonical SurrealQL kind-grammar text of the `RETURNS` clause.
	#[revision(end = 4, convert_fn = "convert_returns")]
	pub old_returns: Option<Kind>,
	#[revision(start = 4)]
	#[stored(n = 10)]
	pub returns: Option<KindText>,
	/// The auth limit of the API.
	#[revision(start = 2, default_fn = "default_auth_limit")]
	#[stored(n = 12)]
	pub auth_limit: AuthLimit,
	/// Optional alias used as the GraphQL Query field name. See GitHub issue
	/// #4537. `Option<String>::default()` already returns `None`.
	#[revision(start = 3)]
	#[stored(n = 14)]
	pub graphql_alias: Option<String>,

	/// Reason emitted on the GraphQL `@deprecated` directive of the
	/// auto-generated Query field for this function.
	#[revision(start = 3)]
	#[stored(n = 16)]
	pub graphql_deprecated: Option<String>,
	/// Whose permissions the body runs with.
	#[revision(start = 5, default_fn = "default_security")]
	#[stored(n = 18, since = "4.1", default = "FunctionSecurity::default")]
	pub security: FunctionSecurity,
}

// This was pushed in after the first beta, so we need to add auth_limit to structs in a
// non-breaking way
impl StoredFunctionDefinition {
	fn default_auth_limit(_revision: u16) -> Result<AuthLimit, revision::Error> {
		Ok(AuthLimit::new_no_limit())
	}

	fn default_security(_revision: u16) -> Result<FunctionSecurity, revision::Error> {
		Ok(FunctionSecurity::Invoker)
	}

	/// Renders each argument's old structured `Kind` to canonical SurrealQL
	/// kind-grammar text, matching what `Kind::to_sql()` already produces.
	fn convert_args(
		&mut self,
		_rev: u16,
		value: Vec<(String, Kind)>,
	) -> Result<(), revision::Error> {
		self.args = value.into_iter().map(|(n, k)| (n, KindText::new(&k))).collect();
		Ok(())
	}

	/// Renders the old structured `RETURNS` `Kind` to canonical SurrealQL
	/// kind-grammar text.
	fn convert_returns(&mut self, _rev: u16, value: Option<Kind>) -> Result<(), revision::Error> {
		self.returns = value.map(|k| KindText::new(&k));
		Ok(())
	}
}

impl_kv_value_catalog!(StoredFunctionDefinition);

impl FunctionDefinition {
	fn to_runtime_definition(&self) -> DefineFunctionStatement {
		DefineFunctionStatement {
			kind: DefineKind::Default,
			name: self.name.clone(),
			args: self.args.iter().map(|(n, k)| (n.clone(), k.clone())).collect(),
			block: self.block.clone(),
			permissions: self.permissions.clone(),
			returns: self.returns.clone(),
			comment: self
				.comment
				.clone()
				.map(|x| runtime::Expr::Literal(runtime::Literal::String(x.into())))
				.unwrap_or(runtime::Expr::Literal(runtime::Literal::None)),
			graphql_alias: self.graphql_alias.clone(),
			graphql_deprecated: self.graphql_deprecated.clone(),
			security: self.security.into(),
		}
	}
}

impl InfoStructure for FunctionDefinition {
	fn structure(self) -> Value {
		Value::from(map! {
			"name" => self.name.into(),
			"args" => self.args
				.into_iter()
				.map(|(n, k)| vec![n.into(), Value::from(k.to_sql())].into())
				.collect::<Vec<Value>>()
				.into(),
			"block" => Value::from(self.block.to_sql()),
			"permissions" => self.permissions.structure(),
			"comment", if let Some(v) = self.comment => v.to_sql().into(),
			"returns", if let Some(v) = self.returns => Value::from(v.to_sql()),
			"graphql_alias", if let Some(v) = self.graphql_alias => v.into(),
			"graphql_deprecated", if let Some(v) = self.graphql_deprecated => v.into(),
			"security", if self.security != FunctionSecurity::Invoker => self.security.structure(),
		})
	}
}

impl ToSql for FunctionDefinition {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		self.to_runtime_definition().fmt_sql(f, fmt)
	}
}

/// Runtime form of [`StoredFunctionDefinition`].
///
/// The body and the `PERMISSIONS` clause are carried twice: as the [`Block`]
/// and [`Permission`] the legacy engine evaluates and as lazily compiled
/// logical bodies for the streaming engine. Both halves come from the stored
/// text, so a constructor that sets one half sets the other from the same
/// source ([`LogicalBlockBody::of`], [`LogicalPermissionBody::of`]).
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct FunctionDefinition {
	pub name: Strand,
	pub args: Vec<(String, Kind)>,
	pub block: Block,
	/// The body in logical form; see [`Self::logical_body`].
	pub body: LogicalBlockBody,
	pub returns: Option<Kind>,
	pub permissions: Permission,
	/// The `PERMISSIONS` clause in logical form; see
	/// [`Self::permissions_logical`].
	pub permissions_body: LogicalPermissionBody,
	pub auth_limit: AuthLimit,
	pub comment: Option<String>,
	pub graphql_alias: Option<String>,
	pub graphql_deprecated: Option<String>,
	pub security: FunctionSecurity,
}

impl FunctionDefinition {
	/// The `PERMISSIONS` clause in logical form, compiling its guard on first
	/// call.
	pub fn permissions_logical(&self) -> anyhow::Result<LogicalPermission> {
		self.permissions_body.logical()
	}

	/// The body in logical form, compiled on first call. `Err` when the body
	/// has no logical form — it writes — in which case the caller runs the
	/// stored [`Self::block`] on the legacy engine.
	pub fn logical_body(&self) -> anyhow::Result<&LogicalOp> {
		self.body.logical()
	}

	/// Cached [`FunctionFacts`](crate::expr::function_facts::FunctionFacts) for
	/// [`Self::block`], scanned once for the life of this definition.
	pub fn function_facts(&self) -> &crate::expr::function_facts::FunctionFacts {
		self.body.block_facts(&self.block).without_closures()
	}

	/// Cached [`FunctionFacts`](crate::expr::function_facts::FunctionFacts) for
	/// [`Self::block`], with dynamic closure positions evaluated against
	/// `closures`.
	pub fn function_facts_with(
		&self,
		closures: Option<&dyn crate::expr::function_facts::ClosurePositions>,
	) -> std::borrow::Cow<'_, crate::expr::function_facts::FunctionFacts> {
		self.body.block_facts(&self.block).with_closures(closures)
	}

	/// Cached set of tables directly referenced inside [`Self::block`].
	pub fn referenced_tables(&self) -> &std::collections::BTreeSet<crate::val::TableName> {
		self.body.block_facts(&self.block).tables()
	}
}

impl FromStored for FunctionDefinition {
	type Stored = StoredFunctionDefinition;

	fn from_stored(stored: &StoredFunctionDefinition) -> anyhow::Result<FunctionDefinition> {
		fn build(stored: &StoredFunctionDefinition) -> anyhow::Result<FunctionDefinition> {
			Ok(FunctionDefinition {
				name: stored.name.clone(),
				args: stored
					.args
					.iter()
					.map(|(n, t)| Ok((n.clone(), t.compile()?)))
					.collect::<anyhow::Result<_>>()?,
				block: stored.block.compile()?,
				body: LogicalBlockBody::new(&stored.block),
				returns: stored.returns.as_ref().map(|t| t.compile()).transpose()?,
				permissions: Permission::from_stored(&stored.permissions)?,
				permissions_body: LogicalPermissionBody::from_stored(&stored.permissions),
				auth_limit: stored.auth_limit.clone(),
				comment: stored.comment.clone(),
				graphql_alias: stored.graphql_alias.clone(),
				graphql_deprecated: stored.graphql_deprecated.clone(),
				security: stored.security,
			})
		}
		build(stored).with_context(|| {
			format!("the stored definition of function `fn::{}` no longer compiles", stored.name)
		})
	}
}

impl FunctionDefinition {
	pub fn to_stored(&self) -> StoredFunctionDefinition {
		StoredFunctionDefinition {
			name: self.name.clone(),
			args: self.args.iter().map(|(n, k)| (n.clone(), KindText::new(k))).collect(),
			block: BlockText::new(&self.block),
			comment: self.comment.clone(),
			permissions: crate::catalog::StoredPermission::from_runtime(&self.permissions),
			returns: self.returns.as_ref().map(KindText::new),
			auth_limit: self.auth_limit.clone(),
			graphql_alias: self.graphql_alias.clone(),
			graphql_deprecated: self.graphql_deprecated.clone(),
			security: self.security,
		}
	}
}
