//! Lowering of the two lookups that a function answering from the catalog binds to
//! ([`crate::functions::CATALOG_OID`] and [`crate::functions::CATALOG_TEXT`]).
//!
//! A lookup reads each expression the caller wrote once, and holds what it looks them up in as a
//! constant array. Its size is that of the expressions added to that of the arrays, so it does not
//! grow with the number of objects the catalog lists times the length of the expressions, and the
//! engine finds the answer where it lies instead of comparing the expressions with each object in
//! turn. A value that is not found is `NULL`, and values compare as `=` does: an integer is the
//! oid it is, and a text is the name it spells.

use surrealdb_expr::expr::logical::{LogicalExpr, LogicalLiteral};
use surrealdb_strand::Strand;

use super::{
	bind, call, int, integer_literal, is_null_expr, lower_bound_expr, null, string_literal, when,
};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::functions::CATALOG_OID;
use crate::ir::BoundExpr;

/// Whether this module lowers `name`.
pub(super) fn handles(name: &str) -> bool {
	crate::functions::is_catalog_lookup(name)
}

fn malformed(name: &str) -> PlanError {
	PlanError::UnsupportedExpression(format!("{name} called with the wrong constants"))
}

fn text_literal(text: &str) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::String(Strand::from(text)))
}

/// A text or an integer literal.
fn value_literal(arg: &BoundExpr) -> Option<LogicalExpr> {
	string_literal(arg).map(text_literal).or_else(|| integer_literal(arg).map(int))
}

/// The element of the constant array `array` at the place the search `found` answers, `NULL` when
/// it answers none.
fn element(array: Vec<LogicalExpr>, found: LogicalExpr) -> LogicalExpr {
	bind(vec![found], |at| {
		when(
			is_null_expr(at[0].clone()),
			null(),
			call("array::at", vec![LogicalExpr::Array(array), at[0].clone()]),
		)
	})
}

/// The text held for the oid `oid` evaluates to among `entries` (the first of an oid answers),
/// and `NULL` for an oid that none holds. The expression is read once, however many entries there
/// are.
pub(crate) fn text_of_oid(oid: LogicalExpr, entries: &[(i64, &str)]) -> LogicalExpr {
	let keys = entries.iter().map(|(held, _)| int(*held)).collect();
	let texts = entries.iter().map(|(_, held)| text_literal(held)).collect();
	let found = call("array::find_index", vec![LogicalExpr::Array(keys), oid]);
	element(texts, found)
}

/// The lowering of a call of one of the two lookups, or an error for a call whose arguments do not
/// have the layout the function documents.
pub(super) fn lower(
	name: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if name == CATALOG_OID {
		lower_oid(name, args, policy)
	} else {
		lower_text(name, args, policy)
	}
}

/// `(table, name, oid, ...)`: the oid of the first pair whose name is the table.
fn lower_oid(
	name: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let [table, pairs @ ..] = args else {
		return Err(malformed(name));
	};
	if pairs.len() % 2 != 0 {
		return Err(malformed(name));
	}
	let (mut names, mut oids) = (Vec::new(), Vec::new());
	for pair in pairs.chunks_exact(2) {
		names.push(value_literal(&pair[0]).ok_or_else(|| malformed(name))?);
		oids.push(int(integer_literal(&pair[1]).ok_or_else(|| malformed(name))?));
	}
	let found = call(
		"array::find_index",
		vec![LogicalExpr::Array(names), lower_bound_expr(table, policy)?],
	);
	Ok(element(oids, found))
}

/// `(oid, selector, oid, selector, text, ...)`: the text of the first triple that holds the oid and
/// the selector.
fn lower_text(
	name: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let [oid, selector, entries @ ..] = args else {
		return Err(malformed(name));
	};
	if entries.len() % 3 != 0 {
		return Err(malformed(name));
	}
	let (mut keys, mut texts) = (Vec::new(), Vec::new());
	for entry in entries.chunks_exact(3) {
		let held_oid = integer_literal(&entry[0]).ok_or_else(|| malformed(name))?;
		let held_selector = value_literal(&entry[1]).ok_or_else(|| malformed(name))?;
		keys.push(LogicalExpr::Array(vec![int(held_oid), held_selector]));
		texts.push(string_literal(&entry[2]).map(text_literal).ok_or_else(|| malformed(name))?);
	}
	let found = call(
		"array::find_index",
		vec![
			LogicalExpr::Array(keys),
			LogicalExpr::Array(vec![
				lower_bound_expr(oid, policy)?,
				lower_bound_expr(selector, policy)?,
			]),
		],
	);
	Ok(element(texts, found))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::functions::CATALOG_TEXT;
	use crate::ir::BoundLiteral;

	fn integer(value: i64) -> BoundExpr {
		BoundExpr::Literal(BoundLiteral::Integer(value))
	}

	fn text(value: &str) -> BoundExpr {
		BoundExpr::Literal(BoundLiteral::String(value.to_owned()))
	}

	fn lowered(name: &str, args: Vec<BoundExpr>) -> Result<LogicalExpr, PlanError> {
		lower_bound_expr(
			&BoundExpr::FunctionCall {
				name: name.to_owned(),
				args,
				distinct: false,
			},
			&DialectPolicy::postgres(),
		)
	}

	#[test]
	fn a_call_with_the_layout_of_each_function_is_lowered() {
		assert!(
			lowered(
				CATALOG_OID,
				vec![text("note"), text("note"), integer(16384), integer(16384), integer(16384)]
			)
			.is_ok()
		);
		assert!(
			lowered(CATALOG_OID, vec![text("note")]).is_ok(),
			"no name is a table that none names"
		);
		assert!(
			lowered(
				CATALOG_TEXT,
				vec![integer(16384), integer(2), integer(16384), integer(2), text("the body")]
			)
			.is_ok()
		);
		assert!(
			lowered(
				CATALOG_TEXT,
				vec![integer(16384), text("id"), integer(16384), text("id"), text("the sequence")]
			)
			.is_ok(),
			"a selector is a number or a text"
		);
	}

	#[test]
	fn a_call_that_does_not_have_the_layout_of_the_function_is_refused() {
		let null = || BoundExpr::Literal(BoundLiteral::Null);
		for (name, args) in [
			(CATALOG_OID, vec![]),
			// A name without its oid, a name that is neither a text nor an integer, and an oid
			// that is not an integer.
			(CATALOG_OID, vec![text("note"), text("note")]),
			(CATALOG_OID, vec![text("note"), null(), integer(16384)]),
			(CATALOG_OID, vec![text("note"), text("note"), text("16384")]),
			(CATALOG_TEXT, vec![integer(16384)]),
			// A triple that is not whole, an oid that is not an integer, a selector that is
			// neither a text nor an integer, and a comment that is not a text.
			(CATALOG_TEXT, vec![integer(16384), integer(2), integer(16384), integer(2)]),
			(CATALOG_TEXT, vec![integer(16384), integer(2), text("16384"), integer(2), text("c")]),
			(CATALOG_TEXT, vec![integer(16384), integer(2), integer(16384), null(), text("c")]),
			(
				CATALOG_TEXT,
				vec![integer(16384), integer(2), integer(16384), integer(2), integer(7)],
			),
		] {
			assert!(
				matches!(lowered(name, args.clone()), Err(PlanError::UnsupportedExpression(_))),
				"{name} {args:?}"
			);
		}
	}
}
