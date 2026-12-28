use common::fmt::{Fmt, QuoteStr};
use surrealdb_types::{SqlFormat, ToSql, write_sql};

use super::AlterKind;
use crate::expr::statements::define::ApiAction;
use crate::expr::statements::define::config::api::ApiConfig;
use crate::expr::{ApiMethod, ApiSecurity, CoverStmts, Expr, Literal};

/// A single `FOR` clause within an `ALTER API` statement.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum AlterApiClause {
	/// `FOR any [config] [THEN expr | DROP THEN]`
	ForAny {
		config: Option<ApiConfig>,
		fallback: AlterKind<Expr>,
	},
	/// `FOR method1, method2 [config] THEN expr`
	SetAction(ApiAction),
	/// `FOR method1, method2 DROP THEN`
	DropAction {
		#[cfg_attr(feature = "arbitrary", arbitrary(with = crate::expr::arbitrary::atleast_one))]
		methods: Vec<ApiMethod>,
	},
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct AlterApiStatement {
	pub path: Expr,
	pub if_exists: bool,
	pub clauses: Vec<AlterApiClause>,
	pub security: Option<ApiSecurity>,
	pub comment: AlterKind<String>,
}

impl Default for AlterApiStatement {
	fn default() -> Self {
		Self {
			path: Expr::Literal(Literal::None),
			if_exists: false,
			clauses: Vec::new(),
			security: None,
			comment: AlterKind::None,
		}
	}
}

impl ToSql for AlterApiStatement {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		write_sql!(f, fmt, "ALTER API");
		if self.if_exists {
			write_sql!(f, fmt, " IF EXISTS");
		}
		write_sql!(f, fmt, " {}", CoverStmts(&self.path));

		// `DROP` after a `FOR` clause reads as that clause's `DROP THEN`, so a dropped
		// comment is written before the clauses.
		if let AlterKind::Drop = self.comment {
			f.push_str(" DROP COMMENT");
		}

		for clause in &self.clauses {
			clause.fmt_sql(f, fmt);
		}

		if let Some(security) = self.security {
			write_sql!(f, fmt, " SECURITY {}", security);
		}

		match self.comment {
			AlterKind::Set(ref v) => write_sql!(f, fmt, " COMMENT {}", QuoteStr(v)),
			AlterKind::Drop | AlterKind::None => {}
		}
	}
}

impl ToSql for AlterApiClause {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		match self {
			AlterApiClause::ForAny {
				config,
				fallback,
			} => {
				f.push_str(" FOR any");
				if let Some(c) = config {
					write_sql!(f, fmt, "{}", c);
				}
				match fallback {
					AlterKind::Set(v) => write_sql!(f, fmt, " THEN {}", CoverStmts(v)),
					AlterKind::Drop => f.push_str(" DROP THEN"),
					AlterKind::None => {}
				}
			}
			AlterApiClause::SetAction(action) => {
				write_sql!(f, fmt, " {}", action);
			}
			AlterApiClause::DropAction {
				methods,
			} => {
				f.push_str(" FOR ");
				f.push_str(&Fmt::comma_separated(methods.iter()).to_sql());
				f.push_str(" DROP THEN");
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use crate::parser::{ParserConfig, ParserSettings, query_with_settings};

	/// A dropped comment reads back as the statement's own clause, also when the
	/// statement alters a method.
	#[test]
	fn drop_comment_with_method_clauses_round_trips() {
		let settings = || ParserSettings::all_features(&ParserConfig::default());
		for src in [
			"ALTER API '/a' DROP COMMENT",
			"ALTER API '/a' DROP COMMENT FOR any PERMISSIONS NONE",
			"ALTER API '/a' DROP COMMENT FOR get THEN {} FOR post DROP THEN",
			"ALTER API '/a' FOR any PERMISSIONS NONE COMMENT 'x'",
		] {
			let parsed = query_with_settings(src, settings())
				.unwrap_or_else(|e| panic!("failed to parse `{src}`: {e}"));
			let sql = parsed.to_sql();
			let reparsed = query_with_settings(&sql, settings())
				.unwrap_or_else(|e| panic!("failed to re-parse `{sql}`: {e}"));
			assert_eq!(reparsed, parsed, "AST mismatch after round-trip of `{src}`");
		}
	}
}
