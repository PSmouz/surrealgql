//! Where in a query the node being drawn stands.
//!
//! Some shapes are drawn only in certain places. The draws below read the place
//! they stand in to keep to these rules:
//!
//! - `LET` stands only where a statement does: the top level or a block's list.
//! - `BREAK` and `CONTINUE` stand only as statements of a `FOR` body.
//! - A `WHERE` condition or path filter, a `PERMISSIONS` expression and a field's `VALUE`,
//!   `ASSERT`, `COMPUTED` and `DEFAULT` hold no write, no schema statement and no `SLEEP`.
//! - `.@` stands only in the path a recursion part continues with, or a destructure in that path.
//!
//! - An expression nested [`MAX_DEPTH`] deep is a leaf, so the parser's recursion limits accept the
//!   formatted query.
//! - An expression that would open more query levels than [`QUERY_BUDGET`] leaves is not drawn, so
//!   the parser's query recursion limit accepts the formatted query. See [`Place::query`].
//!
//! The place is thread-local, so a draw needs no extra argument, and every
//! change is undone when the draw that made it returns, by error or not.

use std::cell::Cell;

/// The place of the node being drawn.
#[derive(Clone, Copy, Debug)]
pub struct Place {
	/// The node is a statement of a list: the top level or a block.
	pub statement: bool,
	/// The node is inside the body of a `FOR` and not inside a closure there.
	pub in_loop: bool,
	/// The node is inside a clause that must have no effects: a `WHERE` condition or path
	/// filter, a `PERMISSIONS` expression, or a field's `VALUE`, `ASSERT`, `COMPUTED` or
	/// `DEFAULT`.
	pub no_effects: bool,
	/// The node is a part of the path that follows a recursion part, or of a destructure in it.
	pub in_recursion: bool,
	/// How many expressions the node is nested in.
	pub depth: u8,
	/// At most how many query levels the parser has charged where the node starts, not counting
	/// the parentheses the formatter may put around the node itself.
	///
	/// The parser charges its query recursion limit, not the expression depth, for each
	/// statement clause, parenthesised expression, argument list, index or filter part, block
	/// and closure body it enters. A statement nested in another costs two levels: the clause
	/// that holds it and the parentheses around it. Operators charge no query level.
	pub query: u8,
}

/// The nesting depth from which an expression is drawn as a leaf.
pub const MAX_DEPTH: u8 = 10;

/// The query levels an expression may charge in all: the parser's default query recursion
/// limit, less the parentheses the formatter may put around a leaf.
pub const QUERY_BUDGET: u8 = 19;

/// The place of a statement at the top level of a query. A top-level statement that is not an
/// expression, such as `LIVE SELECT`, holds its expressions in clauses, which charge a query level.
const TOP: Place = Place {
	statement: true,
	in_loop: false,
	no_effects: false,
	in_recursion: false,
	depth: 0,
	query: 1,
};

thread_local! {
	static PLACE: Cell<Place> = const { Cell::new(TOP) };
}

/// The place of the node being drawn.
pub fn place() -> Place {
	PLACE.get()
}

/// Runs `draw` in the place `change` makes of the current one, and restores the
/// current place when `draw` returns.
pub fn within<R>(change: impl FnOnce(&mut Place), draw: impl FnOnce() -> R) -> R {
	struct Restore(Place);
	impl Drop for Restore {
		fn drop(&mut self) {
			PLACE.set(self.0);
		}
	}

	let saved = place();
	let mut next = saved;
	change(&mut next);
	PLACE.set(next);
	let _restore = Restore(saved);
	draw()
}
