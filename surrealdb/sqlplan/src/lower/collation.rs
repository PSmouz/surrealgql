//! Collation resolution and sort-key wrapping for SQL expressions and indexes.
//!
//! Non-binary collations compare, order, group, and index by `string::collation_key(value, mode)`.
//! NO PAD binary collations (`C`, `POSIX`, `default`, `utf8mb4_0900_bin`, `binary`) compare
//! natively without a wrapper so uncollated queries pay zero overhead. PAD SPACE binary collations
//! (`utf8mb4_bin` and the other legacy `_bin` collations) are keyed like any other.

use surrealdb_expr::expr::logical::{LogicalCall, LogicalExpr, LogicalLiteral};
use surrealdb_expr::expr::{Expr, Function, FunctionCall, Idiom, Literal};
use surrealdb_strand::Strand;

use crate::collation::{CollationId, CollationMode};
use crate::error::PlanError;
use crate::ir::BoundExpr;

/// Whether a collation came from an explicit `COLLATE` clause or implicitly from a column's type
/// or declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CollationPrecedence {
	/// Explicit `expr COLLATE <name>` overrides implicit column collations.
	Explicit,
	/// Implicit from column metadata (`COLLATE <name>`) or type (`citext`).
	Implicit,
}

/// Effective collation attached to a bound expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedCollation {
	pub id: CollationId,
	pub precedence: CollationPrecedence,
}

impl ResolvedCollation {
	pub(crate) const fn mode(self) -> CollationMode {
		self.id.mode()
	}

	pub(crate) const fn name(self) -> &'static str {
		self.id.as_str()
	}
}

/// Unwrap outer `BoundExpr::Collate` annotations to reach the underlying expression.
pub(crate) fn strip_collate(mut expr: &BoundExpr) -> &BoundExpr {
	while let BoundExpr::Collate {
		expr: inner,
		..
	} = expr
	{
		expr = inner;
	}
	expr
}

/// The collation carried by `expr`, if any.
pub(crate) fn expr_collation(expr: &BoundExpr) -> Option<ResolvedCollation> {
	match expr {
		BoundExpr::Collate {
			collation,
			..
		} => Some(ResolvedCollation {
			id: *collation,
			precedence: CollationPrecedence::Explicit,
		}),
		BoundExpr::Column(col) => {
			if let Some(id) = col.collation {
				return Some(ResolvedCollation {
					id,
					precedence: CollationPrecedence::Implicit,
				});
			}
			if col
				.declared_sql
				.as_deref()
				.is_some_and(|d| d.canonical_text().eq_ignore_ascii_case("citext"))
			{
				return Some(ResolvedCollation {
					id: CollationId::PgCitext,
					precedence: CollationPrecedence::Implicit,
				});
			}
			None
		}
		BoundExpr::Cast {
			target_type,
			..
		} if target_type.eq_ignore_ascii_case("citext") => Some(ResolvedCollation {
			id: CollationId::PgCitext,
			precedence: CollationPrecedence::Implicit,
		}),
		BoundExpr::Literal(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
			..
		}
		| BoundExpr::Binary {
			..
		}
		| BoundExpr::Unary {
			..
		}
		| BoundExpr::FunctionCall {
			..
		}
		| BoundExpr::Case {
			..
		}
		| BoundExpr::Between {
			..
		}
		| BoundExpr::InList {
			..
		}
		| BoundExpr::IsNull {
			..
		}
		| BoundExpr::Cast {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => None,
	}
}

/// Resolve the effective non-binary [`CollationMode`] across a set of comparison operands.
///
/// Explicit `COLLATE` clauses take precedence over implicit column collations; conflicting
/// explicit collations or conflicting implicit collations raise an error. Returns `Ok(None)` when
/// the winning collation is binary or no operand carries a collation.
pub(crate) fn resolve_collation<'a>(
	operands: impl IntoIterator<Item = &'a BoundExpr>,
) -> Result<Option<CollationMode>, PlanError> {
	let mut explicit: Option<ResolvedCollation> = None;
	let mut implicit: Option<ResolvedCollation> = None;

	for expr in operands {
		let Some(resolved) = expr_collation(expr) else {
			continue;
		};
		match resolved.precedence {
			CollationPrecedence::Explicit => {
				if let Some(prev) = explicit {
					if prev.mode() != resolved.mode() {
						return Err(PlanError::Custom(format!(
							"collation mismatch between explicit collations \"{}\" and \"{}\"",
							prev.name(),
							resolved.name()
						)));
					}
				} else {
					explicit = Some(resolved);
				}
			}
			CollationPrecedence::Implicit => {
				if let Some(prev) = implicit {
					if prev.mode() != resolved.mode() {
						return Err(PlanError::Custom(format!(
							"collation mismatch between implicit collations \"{}\" and \"{}\"",
							prev.name(),
							resolved.name()
						)));
					}
				} else {
					implicit = Some(resolved);
				}
			}
		}
	}

	let winner = explicit.or(implicit);
	Ok(winner.filter(|c| !c.mode().is_binary()).map(ResolvedCollation::mode))
}

/// Wrap `value` in `string::collation_key(value, '<mode>')`.
pub(crate) fn wrap_key(mode: CollationMode, value: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("string::collation_key".to_owned()),
		args: vec![
			value,
			LogicalExpr::Literal(LogicalLiteral::String(Strand::from(mode.key_arg()))),
		],
	}))
}

/// Build the SurrealQL AST `string::collation_key(<field>, '<mode>')` for an index expression.
pub(crate) fn index_key_expr(mode: CollationMode, field: &str) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("string::collation_key".to_owned()),
		arguments: vec![
			Expr::Idiom(Idiom::field(field)),
			Expr::Literal(Literal::String(Strand::from(mode.key_arg()))),
		],
	}))
}

/// Build `string::collation_min(array::group(values), '<mode>')` or `string::collation_max(...)`
/// so `MIN`/`MAX` over a collated column returns the original string spelling.
pub(crate) fn extreme(mode: CollationMode, values: LogicalExpr, max: bool) -> LogicalExpr {
	let collected = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("array::group".to_owned()),
		args: vec![values],
	}));
	LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal(
			if max {
				"string::collation_max"
			} else {
				"string::collation_min"
			}
			.to_owned(),
		),
		args: vec![
			collected,
			LogicalExpr::Literal(LogicalLiteral::String(Strand::from(mode.key_arg()))),
		],
	}))
}
