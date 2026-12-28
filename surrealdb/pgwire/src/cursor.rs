//! PostgreSQL SQL-level cursors (`DECLARE`, `FETCH`, `MOVE`, `CLOSE`).

use std::ops::Bound;

use surrealdb_types::{Object, RecordIdKey, Value};

use super::error::PgError;
use super::notify::parse_pg_ident;
use super::typing::PgColumn;

/// Direction and row count for PostgreSQL `FETCH` and `MOVE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FetchDirection {
	Next,
	Prior,
	First,
	Last,
	Absolute(i64),
	Relative(i64),
	Forward(i64),
	ForwardAll,
	Backward(i64),
	BackwardAll,
}

impl FetchDirection {
	fn is_backward(self) -> bool {
		matches!(
			self,
			Self::Prior
				| Self::First
				| Self::Last | Self::Absolute(_)
				| Self::Backward(_)
				| Self::BackwardAll
		) || matches!(self, Self::Relative(n) if n < 0)
			|| matches!(self, Self::Forward(n) if n < 0)
	}
}

/// A parsed `DECLARE`, `FETCH`, `MOVE`, or `CLOSE` SQL cursor statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CursorOp {
	Declare {
		name: String,
		binary: bool,
		scroll: Option<bool>,
		with_hold: bool,
		query: String,
	},
	Fetch {
		direction: FetchDirection,
		name: String,
	},
	Move {
		direction: FetchDirection,
		name: String,
	},
	/// `Some(name)` closes one cursor; `None` implements `CLOSE ALL`.
	Close(Option<String>),
}

/// An estimate of the memory one materialised result row holds, shared by the accounting of
/// portals and of SQL cursors. Text, bytes and names count by length; an array, object, set,
/// range or record id counts a slot for every value inside it and those values in turn, to any
/// depth; every other value counts a fixed allowance. The walk visits each value once on a stack
/// of its own, so its cost is linear in the size of the row and no depth of nesting exhausts the
/// thread's stack.
pub(crate) fn row_estimated_size(row: &Vec<Option<Value>>) -> usize {
	let mut size = std::mem::size_of::<Vec<Option<Value>>>()
		+ row.capacity() * std::mem::size_of::<Option<Value>>();
	let mut pending = Vec::new();
	for value in row.iter().flatten() {
		size = size.saturating_add(value_heap_size(Inner::Value(value), &mut pending));
		while let Some(inner) = pending.pop() {
			size = size
				.saturating_add(std::mem::size_of::<Value>())
				.saturating_add(value_heap_size(inner, &mut pending));
		}
	}
	size
}

/// A value inside another one, waiting to be counted by [`row_estimated_size`].
#[derive(Clone, Copy)]
enum Inner<'a> {
	Value(&'a Value),
	Key(&'a RecordIdKey),
}

/// The memory `inner` holds besides the values inside it, which are pushed onto `pending` to be
/// counted in turn.
fn value_heap_size<'a>(inner: Inner<'a>, pending: &mut Vec<Inner<'a>>) -> usize {
	const ALLOWANCE: usize = 16;
	let value = match inner {
		Inner::Value(value) => value,
		Inner::Key(key) => {
			return match key {
				RecordIdKey::Number(_) | RecordIdKey::Uuid(_) => ALLOWANCE,
				RecordIdKey::String(s) => s.len(),
				RecordIdKey::Array(a) => {
					pending.extend(a.iter().map(Inner::Value));
					ALLOWANCE
				}
				RecordIdKey::Object(o) => object_keys_size(o, pending),
				RecordIdKey::Range(r) => {
					pending.extend(bound_value(&r.start).map(Inner::Key));
					pending.extend(bound_value(&r.end).map(Inner::Key));
					ALLOWANCE
				}
			};
		}
	};
	match value {
		Value::String(s) => s.len(),
		Value::Bytes(b) => b.len(),
		Value::Table(t) => t.as_str().len(),
		Value::RecordId(rid) => {
			pending.push(Inner::Key(&rid.key));
			rid.table.as_str().len()
		}
		Value::Array(a) => {
			pending.extend(a.iter().map(Inner::Value));
			ALLOWANCE
		}
		Value::Set(s) => {
			pending.extend(s.iter().map(Inner::Value));
			ALLOWANCE
		}
		Value::Object(o) => object_keys_size(o, pending),
		Value::Range(r) => {
			pending.extend(bound_value(&r.start).map(Inner::Value));
			pending.extend(bound_value(&r.end).map(Inner::Value));
			ALLOWANCE
		}
		Value::None
		| Value::Null
		| Value::Bool(_)
		| Value::Number(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_)
		| Value::Uuid(_)
		| Value::Geometry(_)
		| Value::File(_)
		| Value::Regex(_) => ALLOWANCE,
	}
}

/// The memory the keys of `object` hold; its values are pushed onto `pending`.
fn object_keys_size<'a>(object: &'a Object, pending: &mut Vec<Inner<'a>>) -> usize {
	let mut size = 0usize;
	for (key, value) in object.iter() {
		size = size.saturating_add(std::mem::size_of::<String>() + key.len());
		pending.push(Inner::Value(value));
	}
	size
}

fn bound_value<T>(bound: &Bound<T>) -> Option<&T> {
	match bound {
		Bound::Included(v) | Bound::Excluded(v) => Some(v),
		Bound::Unbounded => None,
	}
}

/// Materialised SQL cursor state stored on a connection.
pub(crate) struct SqlCursor {
	pub columns: Vec<PgColumn>,
	rows: Vec<Vec<Option<Value>>>,
	/// The memory the rows hold, by [`row_estimated_size`], computed once: the rows never
	/// change after the cursor is declared.
	size: usize,
	/// Cursor position: `-1` = before first row, `0..rows.len()` = on that row, `rows.len()` =
	/// after last row.
	pos: isize,
	pub binary: bool,
	scroll: bool,
	pub with_hold: bool,
	/// The connection's count of cursors declared before this one. A rollback to a savepoint
	/// closes the cursors whose count is at least the one the savepoint recorded.
	pub declared: u64,
}

impl SqlCursor {
	pub(crate) fn new(
		columns: Vec<PgColumn>,
		rows: Vec<Vec<Option<Value>>>,
		binary: bool,
		scroll: Option<bool>,
		with_hold: bool,
	) -> Self {
		let size = std::mem::size_of::<Self>()
			+ columns.capacity() * std::mem::size_of::<PgColumn>()
			+ rows.iter().map(row_estimated_size).sum::<usize>();
		Self {
			columns,
			rows,
			size,
			pos: -1,
			binary,
			scroll: scroll.unwrap_or(true),
			with_hold,
			declared: 0,
		}
	}

	/// The memory the cursor holds, counted against the connection's portal budget.
	pub(crate) fn estimated_size(&self) -> usize {
		self.size
	}

	/// Fetch rows from the cursor in `direction`, advancing cursor position.
	pub(crate) fn fetch(
		&mut self,
		dir: FetchDirection,
	) -> Result<Vec<Vec<Option<Value>>>, PgError> {
		let mut out = Vec::new();
		self.walk(dir, |row| out.push(row.clone()))?;
		Ok(out)
	}

	/// Reposition the cursor as `FETCH` in `direction` would, returning the number of rows the
	/// fetch would answer, for `MOVE <n>`. No row is copied.
	pub(crate) fn move_cursor(&mut self, dir: FetchDirection) -> Result<usize, PgError> {
		let mut count = 0;
		self.walk(dir, |_| count += 1)?;
		Ok(count)
	}

	/// Move the cursor in `direction`, handing `emit` each row it lands on, in order.
	fn walk(
		&mut self,
		dir: FetchDirection,
		mut emit: impl FnMut(&Vec<Option<Value>>),
	) -> Result<(), PgError> {
		if !self.scroll && dir.is_backward() {
			return Err(PgError::new("55000", "cursor can only scan forward"));
		}
		let len = self.rows.len() as isize;
		match dir {
			FetchDirection::Next => self.step_forward(1, &mut emit),
			FetchDirection::Forward(n) if n >= 0 => {
				if n == 0 {
					self.emit_current(&mut emit);
				} else {
					self.step_forward(n as usize, &mut emit);
				}
			}
			FetchDirection::Forward(n) => {
				self.step_backward(n.unsigned_abs() as usize, &mut emit);
			}
			FetchDirection::ForwardAll => self.step_forward(usize::MAX, &mut emit),
			FetchDirection::Prior => self.step_backward(1, &mut emit),
			FetchDirection::Backward(n) if n >= 0 => {
				if n == 0 {
					self.emit_current(&mut emit);
				} else {
					self.step_backward(n as usize, &mut emit);
				}
			}
			FetchDirection::Backward(n) => {
				self.step_forward(n.unsigned_abs() as usize, &mut emit);
			}
			FetchDirection::BackwardAll => self.step_backward(usize::MAX, &mut emit),
			FetchDirection::First => {
				self.pos = 0;
				self.emit_current(&mut emit);
			}
			FetchDirection::Last => {
				self.pos = if len > 0 {
					len - 1
				} else {
					0
				};
				self.emit_current(&mut emit);
			}
			FetchDirection::Absolute(n) => {
				if n == 0 {
					self.pos = -1;
				} else if n > 0 {
					let target = (n as isize).saturating_sub(1);
					self.pos = target.min(len);
					self.emit_current(&mut emit);
				} else {
					let target = len.saturating_add(n as isize);
					self.pos = if target >= 0 {
						target
					} else {
						-1
					};
					self.emit_current(&mut emit);
				}
			}
			FetchDirection::Relative(n) => {
				if n == 0 {
					self.emit_current(&mut emit);
				} else {
					self.pos = self.pos.saturating_add(n as isize).clamp(-1, len);
					self.emit_current(&mut emit);
				}
			}
		}
		Ok(())
	}

	/// Hand `emit` the row the cursor is on, if it is on one.
	fn emit_current(&self, emit: &mut impl FnMut(&Vec<Option<Value>>)) {
		if let Some(row) = usize::try_from(self.pos).ok().and_then(|pos| self.rows.get(pos)) {
			emit(row);
		}
	}

	fn step_forward(&mut self, count: usize, emit: &mut impl FnMut(&Vec<Option<Value>>)) {
		let len = self.rows.len() as isize;
		for _ in 0..count {
			if self.pos >= len {
				break;
			}
			self.pos += 1;
			if self.pos < len {
				self.emit_current(emit);
			} else {
				break;
			}
		}
	}

	fn step_backward(&mut self, count: usize, emit: &mut impl FnMut(&Vec<Option<Value>>)) {
		for _ in 0..count {
			if self.pos <= -1 {
				break;
			}
			self.pos -= 1;
			if self.pos >= 0 {
				self.emit_current(emit);
			} else {
				break;
			}
		}
	}
}

/// Parse a comment-stripped PostgreSQL statement into a [`CursorOp`] if it is `DECLARE`, `FETCH`,
/// `MOVE`, or `CLOSE`.
pub(crate) fn parse_cursor_op(text: &str) -> Option<CursorOp> {
	let trimmed = text.trim().trim_end_matches(';').trim();
	if trimmed.is_empty() {
		return None;
	}
	let (head, rest) = next_word(trimmed)?;
	if head.eq_ignore_ascii_case("DECLARE") {
		return parse_declare(rest.trim());
	}
	if head.eq_ignore_ascii_case("FETCH") {
		let (direction, name) = parse_fetch_or_move(rest.trim())?;
		return Some(CursorOp::Fetch {
			direction,
			name,
		});
	}
	if head.eq_ignore_ascii_case("MOVE") {
		let (direction, name) = parse_fetch_or_move(rest.trim())?;
		return Some(CursorOp::Move {
			direction,
			name,
		});
	}
	if head.eq_ignore_ascii_case("CLOSE") {
		let rest = rest.trim();
		if rest.eq_ignore_ascii_case("ALL") {
			return Some(CursorOp::Close(None));
		}
		let (name, tail) = parse_pg_ident(rest)?;
		if tail.trim().is_empty() {
			return Some(CursorOp::Close(Some(name)));
		}
	}
	None
}

fn parse_declare(s: &str) -> Option<CursorOp> {
	let (name, mut rest) = parse_pg_ident(s)?;
	let mut binary = false;
	let mut scroll = None;
	let mut with_hold = false;

	loop {
		rest = rest.trim_start();
		let (word, after) = next_word(rest)?;
		if word.eq_ignore_ascii_case("BINARY") {
			binary = true;
			rest = after;
		} else if word.eq_ignore_ascii_case("ASENSITIVE")
			|| word.eq_ignore_ascii_case("INSENSITIVE")
		{
			rest = after;
		} else if word.eq_ignore_ascii_case("NO") {
			let (next, after2) = next_word(after.trim_start())?;
			if !next.eq_ignore_ascii_case("SCROLL") {
				return None;
			}
			scroll = Some(false);
			rest = after2;
		} else if word.eq_ignore_ascii_case("SCROLL") {
			scroll = Some(true);
			rest = after;
		} else if word.eq_ignore_ascii_case("CURSOR") {
			rest = after;
			break;
		} else {
			return None;
		}
	}
	rest = rest.trim_start();
	let (word, after) = next_word(rest)?;
	if word.eq_ignore_ascii_case("WITH") {
		let (hold, after2) = next_word(after.trim_start())?;
		if !hold.eq_ignore_ascii_case("HOLD") {
			return None;
		}
		with_hold = true;
		rest = after2.trim_start();
	} else if word.eq_ignore_ascii_case("WITHOUT") {
		let (hold, after2) = next_word(after.trim_start())?;
		if !hold.eq_ignore_ascii_case("HOLD") {
			return None;
		}
		with_hold = false;
		rest = after2.trim_start();
	}
	let (for_kw, query_rest) = next_word(rest)?;
	if !for_kw.eq_ignore_ascii_case("FOR") {
		return None;
	}
	let query = query_rest.trim();
	if query.is_empty() {
		return None;
	}
	Some(CursorOp::Declare {
		name,
		binary,
		scroll,
		with_hold,
		query: query.to_owned(),
	})
}

fn parse_fetch_or_move(s: &str) -> Option<(FetchDirection, String)> {
	// Collect tokens before the cursor name (supporting optional FROM/IN).
	let rest = s.trim();
	if rest.is_empty() {
		return None;
	}
	// Bare `FETCH cursor_name` -> Next.
	if let Some((name, tail)) = parse_pg_ident(rest)
		&& tail.trim().is_empty()
	{
		return Some((FetchDirection::Next, name));
	}
	// `FETCH FROM cursor_name` / `FETCH IN cursor_name` -> Next.
	if let Some((kw, after)) = next_word(rest)
		&& (kw.eq_ignore_ascii_case("FROM") || kw.eq_ignore_ascii_case("IN"))
	{
		let (name, tail) = parse_pg_ident(after.trim())?;
		if tail.trim().is_empty() {
			return Some((FetchDirection::Next, name));
		}
		return None;
	}

	let (direction, after_dir) = parse_direction(rest)?;
	let mut after_dir = after_dir.trim();
	if let Some((kw, after_kw)) = next_word(after_dir)
		&& (kw.eq_ignore_ascii_case("FROM") || kw.eq_ignore_ascii_case("IN"))
		&& !after_kw.trim().is_empty()
	{
		after_dir = after_kw.trim();
	}
	let (name, tail) = parse_pg_ident(after_dir)?;
	if tail.trim().is_empty() {
		Some((direction, name))
	} else {
		None
	}
}

fn parse_direction(s: &str) -> Option<(FetchDirection, &str)> {
	if let Some((num, rest)) = parse_signed_i64(s) {
		return Some((FetchDirection::Forward(num), rest));
	}
	let (word, after) = next_word(s)?;
	let after = after.trim_start();
	if word.eq_ignore_ascii_case("NEXT") {
		Some((FetchDirection::Next, after))
	} else if word.eq_ignore_ascii_case("PRIOR") {
		Some((FetchDirection::Prior, after))
	} else if word.eq_ignore_ascii_case("FIRST") {
		Some((FetchDirection::First, after))
	} else if word.eq_ignore_ascii_case("LAST") {
		Some((FetchDirection::Last, after))
	} else if word.eq_ignore_ascii_case("ALL") {
		Some((FetchDirection::ForwardAll, after))
	} else if word.eq_ignore_ascii_case("ABSOLUTE") {
		let (n, rest) = parse_signed_i64(after)?;
		Some((FetchDirection::Absolute(n), rest))
	} else if word.eq_ignore_ascii_case("RELATIVE") {
		let (n, rest) = parse_signed_i64(after)?;
		Some((FetchDirection::Relative(n), rest))
	} else if word.eq_ignore_ascii_case("FORWARD") {
		if let Some((n, rest)) = parse_signed_i64(after) {
			Some((FetchDirection::Forward(n), rest))
		} else if let Some((w2, rest2)) = next_word(after)
			&& w2.eq_ignore_ascii_case("ALL")
			&& !rest2.trim().is_empty()
		{
			Some((FetchDirection::ForwardAll, rest2))
		} else {
			Some((FetchDirection::Next, after))
		}
	} else if word.eq_ignore_ascii_case("BACKWARD") {
		if let Some((n, rest)) = parse_signed_i64(after) {
			Some((FetchDirection::Backward(n), rest))
		} else if let Some((w2, rest2)) = next_word(after)
			&& w2.eq_ignore_ascii_case("ALL")
			&& !rest2.trim().is_empty()
		{
			Some((FetchDirection::BackwardAll, rest2))
		} else {
			Some((FetchDirection::Prior, after))
		}
	} else {
		None
	}
}

fn next_word(s: &str) -> Option<(&str, &str)> {
	let end = s.find(|c: char| !c.is_ascii_alphanumeric() && c != '_').unwrap_or(s.len());
	if end == 0 {
		return None;
	}
	Some((&s[..end], &s[end..]))
}

fn parse_signed_i64(s: &str) -> Option<(i64, &str)> {
	let mut idx = 0;
	let bytes = s.as_bytes();
	if matches!(bytes.first(), Some(b'+' | b'-')) {
		idx += 1;
	}
	let start_digits = idx;
	while idx < bytes.len() && bytes[idx].is_ascii_digit() {
		idx += 1;
	}
	if idx == start_digits {
		return None;
	}
	let n = s[..idx].parse::<i64>().ok()?;
	Some((n, &s[idx..]))
}

#[cfg(test)]
mod tests {
	use surrealdb_types::Number;

	use super::*;
	use crate::typing::PgType;

	/// `MOVE` lands where `FETCH` lands and counts the rows `FETCH` answers, in every direction
	/// and from every position of the cursor.
	#[test]
	fn move_repositions_as_fetch_does() {
		use FetchDirection::*;
		let rows: Vec<Vec<Option<Value>>> =
			(0..4).map(|i| vec![Some(Value::Number(Number::Int(i)))]).collect();
		let directions = [
			Next,
			Prior,
			First,
			Last,
			ForwardAll,
			BackwardAll,
			Absolute(0),
			Absolute(2),
			Absolute(9),
			Absolute(-1),
			Absolute(-9),
			Relative(0),
			Relative(2),
			Relative(-2),
			Relative(9),
			Relative(-9),
			Forward(0),
			Forward(2),
			Forward(-2),
			Forward(9),
			Backward(0),
			Backward(2),
			Backward(-2),
			Backward(9),
		];
		for len in [0, 4] {
			for start in -1..=len as isize {
				for dir in directions {
					let cursor = || {
						let mut cursor = SqlCursor::new(
							Vec::new(),
							rows[..len].to_vec(),
							false,
							Some(true),
							false,
						);
						cursor.pos = start;
						cursor
					};
					let (mut fetched, mut moved) = (cursor(), cursor());
					let rows = fetched.fetch(dir).unwrap();
					assert_eq!(moved.move_cursor(dir).unwrap(), rows.len(), "{dir:?} from {start}");
					assert_eq!(moved.pos, fetched.pos, "{dir:?} from {start} of {len}");
				}
			}
		}
	}

	#[test]
	fn parses_declare_fetch_move_close() {
		assert_eq!(
			parse_cursor_op("DECLARE c1 NO SCROLL CURSOR WITH HOLD FOR SELECT id FROM t;"),
			Some(CursorOp::Declare {
				name: "c1".into(),
				binary: false,
				scroll: Some(false),
				with_hold: true,
				query: "SELECT id FROM t".into(),
			})
		);
		assert_eq!(
			parse_cursor_op("DECLARE c2 BINARY SCROLL CURSOR FOR SELECT 1"),
			Some(CursorOp::Declare {
				name: "c2".into(),
				binary: true,
				scroll: Some(true),
				with_hold: false,
				query: "SELECT 1".into(),
			})
		);
		assert_eq!(
			parse_cursor_op("FETCH 10 FROM c1"),
			Some(CursorOp::Fetch {
				direction: FetchDirection::Forward(10),
				name: "c1".into(),
			})
		);
		assert_eq!(
			parse_cursor_op("FETCH FORWARD ALL IN c1"),
			Some(CursorOp::Fetch {
				direction: FetchDirection::ForwardAll,
				name: "c1".into(),
			})
		);
		assert_eq!(
			parse_cursor_op("FETCH c1"),
			Some(CursorOp::Fetch {
				direction: FetchDirection::Next,
				name: "c1".into(),
			})
		);
		assert_eq!(
			parse_cursor_op("MOVE BACKWARD 2 FROM c1"),
			Some(CursorOp::Move {
				direction: FetchDirection::Backward(2),
				name: "c1".into(),
			})
		);
		assert_eq!(parse_cursor_op("CLOSE ALL"), Some(CursorOp::Close(None)));
		assert_eq!(parse_cursor_op("CLOSE c1"), Some(CursorOp::Close(Some("c1".into()))));
	}

	#[test]
	fn cursor_navigation_and_no_scroll_enforcement() {
		let cols = vec![PgColumn {
			name: "v".into(),
			ty: PgType::Int4,
			typmod: -1,
		}];
		let rows: Vec<Vec<Option<Value>>> =
			(1..=4).map(|i| vec![Some(Value::Number(Number::Int(i)))]).collect();
		let mut c = SqlCursor::new(cols.clone(), rows.clone(), false, Some(true), false);

		assert_eq!(c.fetch(FetchDirection::Forward(2)).unwrap().len(), 2);
		assert_eq!(c.pos, 1);
		assert_eq!(c.fetch(FetchDirection::Prior).unwrap(), vec![rows[0].clone()]);
		assert_eq!(c.fetch(FetchDirection::Last).unwrap(), vec![rows[3].clone()]);
		assert_eq!(c.fetch(FetchDirection::Absolute(2)).unwrap(), vec![rows[1].clone()]);
		assert_eq!(c.fetch(FetchDirection::Relative(1)).unwrap(), vec![rows[2].clone()]);
		assert_eq!(c.fetch(FetchDirection::ForwardAll).unwrap(), vec![rows[3].clone()]);
		assert!(c.fetch(FetchDirection::Next).unwrap().is_empty());

		let mut no_scroll = SqlCursor::new(cols, rows, false, Some(false), false);
		assert_eq!(no_scroll.fetch(FetchDirection::Next).unwrap().len(), 1);
		let err = no_scroll.fetch(FetchDirection::Prior).unwrap_err();
		assert_eq!(err.code, "55000");
	}

	#[test]
	fn a_row_counts_the_values_inside_its_arrays_and_objects() {
		const MIB: usize = 1024 * 1024;
		let text = || Value::String("x".repeat(MIB));
		let size = |value: Value| row_estimated_size(&vec![Some(value)]);

		assert!(size(text()) >= MIB);
		assert!(size(Value::Array(vec![text(), text()].into())) >= 2 * MIB);
		let mut object = Object::new();
		object.insert("a", text());
		object.insert("k".repeat(MIB), Value::Null);
		assert!(size(Value::Object(object)) >= 2 * MIB);

		// The values inside nested containers count at every depth.
		let mut nested = text();
		for _ in 0..1_000 {
			nested = Value::Array(vec![nested].into());
		}
		assert!(size(nested) >= MIB);
		let mut object = Object::new();
		object.insert("inner", Value::Array(vec![Value::Bytes(vec![0u8; MIB].into())].into()));
		assert!(size(Value::Array(vec![Value::Object(object)].into())) >= MIB);
	}
}
