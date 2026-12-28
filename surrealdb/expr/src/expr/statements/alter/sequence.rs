use surrealdb_types::{SqlFormat, ToSql, write_sql};

use crate::expr::{CoverStmts, Expr, Literal};

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct AlterSequenceStatement {
	pub name: Expr,
	pub if_exists: bool,
	/// The new step between two values the sequence issues, at least 1.
	pub increment: Option<Expr>,
	pub timeout: Option<Expr>,
}

impl Default for AlterSequenceStatement {
	fn default() -> Self {
		Self {
			name: Expr::Literal(Literal::None),
			if_exists: false,
			increment: None,
			timeout: None,
		}
	}
}

impl ToSql for AlterSequenceStatement {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		write_sql!(f, fmt, "ALTER SEQUENCE");
		if self.if_exists {
			write_sql!(f, fmt, " IF EXISTS");
		}
		write_sql!(f, fmt, " {}", CoverStmts(&self.name));
		if let Some(increment) = &self.increment {
			write_sql!(f, fmt, " INCREMENT {}", CoverStmts(increment));
		}
		if let Some(timeout) = &self.timeout {
			write_sql!(f, fmt, " TIMEOUT {}", CoverStmts(timeout));
		}
	}
}
