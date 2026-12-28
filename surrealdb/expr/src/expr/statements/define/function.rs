use std::fmt::{self, Display};

use common::fmt::EscapeKwFreeIdent;
use surrealdb_strand::Strand;
use surrealdb_types::{SqlFormat, ToSql, write_sql};

use super::DefineKind;
use crate::expr::permission::Permission;
use crate::expr::{Block, CoverStmts, Expr, Kind, Literal};

/// Whose permissions the body of a user-defined function runs with.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum FunctionSecurity {
	/// The body runs with table and field permissions lifted, bounded by the
	/// function's `AUTH LIMIT`.
	Definer,
	/// The body runs under the permissions of the caller, bounded by the
	/// function's `AUTH LIMIT`.
	#[default]
	Invoker,
}

impl Display for FunctionSecurity {
	fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
		match self {
			Self::Definer => write!(f, "DEFINER"),
			Self::Invoker => write!(f, "INVOKER"),
		}
	}
}

impl ToSql for FunctionSecurity {
	fn fmt_sql(&self, f: &mut String, _fmt: SqlFormat) {
		f.push_str(match self {
			Self::Definer => "DEFINER",
			Self::Invoker => "INVOKER",
		});
	}
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct DefineFunctionStatement {
	pub kind: DefineKind,
	pub name: Strand,
	pub args: Vec<(String, Kind)>,
	pub block: Block,
	pub comment: Expr,
	pub permissions: Permission,
	pub returns: Option<Kind>,
	pub graphql_alias: Option<String>,
	pub graphql_deprecated: Option<String>,
	pub security: FunctionSecurity,
}

impl ToSql for DefineFunctionStatement {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		write_sql!(f, fmt, "DEFINE FUNCTION");
		match self.kind {
			DefineKind::Default => {}
			DefineKind::Overwrite => write_sql!(f, fmt, " OVERWRITE"),
			DefineKind::IfNotExists => write_sql!(f, fmt, " IF NOT EXISTS"),
		}
		write_sql!(f, fmt, " fn");
		for s in self.name.as_str().split("::") {
			write_sql!(f, fmt, "::");
			EscapeKwFreeIdent(s).fmt_sql(f, fmt);
		}
		write_sql!(f, fmt, "(");
		for (i, (name, kind)) in self.args.iter().enumerate() {
			if i > 0 {
				f.push_str(", ");
			}
			write_sql!(f, fmt, "${}: {kind}", EscapeKwFreeIdent(name));
		}
		f.push_str(") ");
		if let Some(ref v) = self.returns {
			write_sql!(f, fmt, "-> {v} ");
		}
		self.block.fmt_sql(f, fmt);
		if !matches!(self.comment, Expr::Literal(Literal::None)) {
			write_sql!(f, fmt, " COMMENT {}", CoverStmts(&self.comment));
		}
		if let Some(ref alias) = self.graphql_alias {
			write_sql!(f, fmt, " GRAPHQL_ALIAS {}", common::fmt::QuoteStr(alias));
		}
		if let Some(ref reason) = self.graphql_deprecated {
			write_sql!(f, fmt, " GRAPHQL_DEPRECATED {}", common::fmt::QuoteStr(reason));
		}
		// The default is left unwritten.
		if self.security != FunctionSecurity::Invoker {
			write_sql!(f, fmt, " SECURITY {}", self.security);
		}
		let fmt = fmt.increment();
		write_sql!(f, fmt, " PERMISSIONS {}", self.permissions);
	}
}
