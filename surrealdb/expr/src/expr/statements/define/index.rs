use surrealdb_types::{SqlFormat, ToSql, write_sql};

use super::DefineKind;
use crate::expr::index_kind::Index;
use crate::expr::{Cond, CoverStmts, Expr, Literal};

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct DefineIndexStatement {
	pub kind: DefineKind,
	pub name: Expr,
	pub what: Expr,
	pub cols: Vec<Expr>,
	/// Optional per-column expression index keys (`EXPRESSION (<expr>)`).
	/// When empty, every entry of `cols` is a plain field path or DDL-evaluated field path.
	/// When non-empty, `key_exprs.len() == cols.len()` and `key_exprs[i] = Some(e)` marks slot `i`
	/// as an expression index key evaluated per row.
	pub key_exprs: Vec<Option<Expr>>,
	pub index: Index,
	/// Optional partial-index filter predicate (`DEFINE INDEX ... WHERE <cond>`).
	pub where_cond: Option<Cond>,
	pub comment: Expr,
	pub concurrently: bool,
}

impl Default for DefineIndexStatement {
	fn default() -> Self {
		Self {
			kind: DefineKind::Default,
			name: Expr::Literal(Literal::None),
			what: Expr::Literal(Literal::None),
			cols: Vec::new(),
			key_exprs: Vec::new(),
			index: Index::Idx,
			where_cond: None,
			comment: Expr::Literal(Literal::None),
			concurrently: false,
		}
	}
}

impl ToSql for DefineIndexStatement {
	fn fmt_sql(&self, f: &mut String, sql_fmt: SqlFormat) {
		write_sql!(f, sql_fmt, "DEFINE INDEX");
		match self.kind {
			DefineKind::Default => {}
			DefineKind::Overwrite => write_sql!(f, sql_fmt, " OVERWRITE"),
			DefineKind::IfNotExists => write_sql!(f, sql_fmt, " IF NOT EXISTS"),
		}
		write_sql!(f, sql_fmt, " {} ON {}", CoverStmts(&self.name), CoverStmts(&self.what));
		if !self.cols.is_empty() {
			write_sql!(f, sql_fmt, " FIELDS ");
			for (i, col) in self.cols.iter().enumerate() {
				if i > 0 {
					f.push_str(", ");
				}
				if let Some(expr) = self.key_exprs.get(i).and_then(Option::as_ref) {
					write_sql!(f, sql_fmt, "EXPRESSION ({})", CoverStmts(expr));
				} else {
					write_sql!(f, sql_fmt, "{}", CoverStmts(col));
				}
			}
		}
		if Index::Idx != self.index {
			write_sql!(f, sql_fmt, " {}", self.index);
		}
		if let Some(cond) = &self.where_cond {
			write_sql!(f, sql_fmt, " WHERE {}", CoverStmts(&cond.0));
		}
		if !matches!(self.comment, Expr::Literal(Literal::None)) {
			write_sql!(f, sql_fmt, " COMMENT {}", CoverStmts(&self.comment));
		}
		if self.concurrently {
			write_sql!(f, sql_fmt, " CONCURRENTLY");
		}
	}
}
