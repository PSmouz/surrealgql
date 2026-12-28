//! The two lookups every function that answers from the catalog binds to.
//!
//! A function such as `col_description` or `pg_get_constraintdef` answers with what the catalog
//! lists for the object its argument names, so its call is a lookup over a table of constants. The
//! arguments are expressions of the caller's, and every copy of one is compiled and evaluated, so
//! a lookup holds each argument once and the constants after them: its size is that of the
//! arguments added to that of the table, not their product, and the engine looks the answer up
//! instead of comparing the arguments with each row of the table in turn.
//!
//! - [`oid_of`] finds the table a name or an oid stands for;
//! - [`text_of`] reads the text the catalog lists for an oid and a selector, such as the position
//!   of a column or the name of one.

use crate::functions::{CATALOG_OID, CATALOG_TEXT};
use crate::ir::{BoundExpr, BoundLiteral};

pub(super) fn text(value: impl Into<String>) -> BoundExpr {
	BoundExpr::Literal(BoundLiteral::String(value.into()))
}

pub(super) fn integer(value: i64) -> BoundExpr {
	BoundExpr::Literal(BoundLiteral::Integer(value))
}

/// The oid of the table `table` names, and `NULL` for anything that none of `names` is: each name
/// is a text or an integer literal, paired with the oid it stands for, and the first pair that
/// holds the value answers for it.
pub(super) fn oid_of(table: BoundExpr, names: Vec<(BoundExpr, i64)>) -> BoundExpr {
	let mut args = vec![table];
	args.extend(names.into_iter().flat_map(|(name, oid)| [name, integer(oid)]));
	BoundExpr::FunctionCall {
		name: CATALOG_OID.to_owned(),
		args,
		distinct: false,
	}
}

/// The text the catalog lists for the object whose oid `oid` evaluates to and that `selector`
/// selects, and `NULL` for any other: each entry is an oid, a selector literal and the text, and
/// the first that holds both answers. `None` when there is no entry, so that the call is `NULL`.
pub(super) fn text_of(
	oid: BoundExpr,
	selector: BoundExpr,
	entries: Vec<(i64, BoundExpr, String)>,
) -> Option<BoundExpr> {
	if entries.is_empty() {
		return None;
	}
	let mut args = vec![oid, selector];
	args.extend(
		entries.into_iter().flat_map(|(oid, selector, held)| [integer(oid), selector, text(held)]),
	);
	Some(BoundExpr::FunctionCall {
		name: CATALOG_TEXT.to_owned(),
		args,
		distinct: false,
	})
}
