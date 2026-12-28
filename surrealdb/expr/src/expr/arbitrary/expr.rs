use std::ops::Bound;

use arbitrary::{Arbitrary, Result, Unstructured};
use common::range::TypedRange;

use crate::expr::arbitrary::place::{MAX_DEPTH, Place, QUERY_BUDGET, place, within};
use crate::expr::part::Recurse;
use crate::expr::permission::Permission;
use crate::expr::statements::ForeachStatement;
use crate::expr::{Block, Cond, Constant, Expr, Literal, Mock};

/// Largest record count a mock draws, and the widest span of a mock range.
const MAX_MOCK: i64 = 8;

/// Largest bound a recursion part draws. Recursion bounds start at 1.
const MAX_RECURSE: u32 = 8;

/// The variants of [`Expr`], each drawn only where [`Tag::allowed`] admits it.
#[derive(Clone, Copy)]
enum Tag {
	Literal,
	Param,
	Idiom,
	Table,
	Mock,
	Block,
	Constant,
	Prefix,
	Postfix,
	Binary,
	FunctionCall,
	Closure,
	Break,
	Continue,
	Throw,
	Return,
	IfElse,
	Select,
	Create,
	Update,
	Delete,
	Relate,
	Insert,
	Define,
	Remove,
	Rebuild,
	Upsert,
	Alter,
	Info,
	Foreach,
	Let,
	Sleep,
	Explain,
}

const TAGS: &[Tag] = &[
	Tag::Literal,
	Tag::Param,
	Tag::Idiom,
	Tag::Table,
	Tag::Mock,
	Tag::Block,
	Tag::Constant,
	Tag::Prefix,
	Tag::Postfix,
	Tag::Binary,
	Tag::FunctionCall,
	Tag::Closure,
	Tag::Break,
	Tag::Continue,
	Tag::Throw,
	Tag::Return,
	Tag::IfElse,
	Tag::Select,
	Tag::Create,
	Tag::Update,
	Tag::Delete,
	Tag::Relate,
	Tag::Insert,
	Tag::Define,
	Tag::Remove,
	Tag::Rebuild,
	Tag::Upsert,
	Tag::Alter,
	Tag::Info,
	Tag::Foreach,
	Tag::Let,
	Tag::Sleep,
	Tag::Explain,
];

impl Tag {
	fn allowed(self, at: Place) -> bool {
		match self {
			Tag::Let => at.statement,
			Tag::Break | Tag::Continue => at.statement && at.in_loop,
			Tag::Create
			| Tag::Update
			| Tag::Delete
			| Tag::Relate
			| Tag::Insert
			| Tag::Upsert
			| Tag::Define
			| Tag::Remove
			| Tag::Rebuild
			| Tag::Alter
			| Tag::Sleep => !at.no_effects,
			Tag::Literal
			| Tag::Param
			| Tag::Idiom
			| Tag::Table
			| Tag::Mock
			| Tag::Block
			| Tag::Constant
			| Tag::Prefix
			| Tag::Postfix
			| Tag::Binary
			| Tag::FunctionCall
			| Tag::Closure
			| Tag::Throw
			| Tag::Return
			| Tag::IfElse
			| Tag::Select
			| Tag::Info
			| Tag::Foreach
			| Tag::Explain => true,
		}
	}
}

impl Tag {
	/// At most how many query levels the parser charges between the start of this expression and
	/// the start of an expression it holds: a statement clause, an argument list, a block, a
	/// closure body, or the first element of a set. An idiom's parts count their own.
	fn opens(self) -> u8 {
		match self {
			Tag::Param
			| Tag::Table
			| Tag::Mock
			| Tag::Constant
			| Tag::Break
			| Tag::Continue
			| Tag::Sleep
			| Tag::Prefix
			| Tag::Binary
			| Tag::Idiom => 0,
			Tag::Literal
			| Tag::Block
			| Tag::Postfix
			| Tag::FunctionCall
			| Tag::Closure
			| Tag::Throw
			| Tag::Return
			| Tag::IfElse
			| Tag::Select
			| Tag::Create
			| Tag::Update
			| Tag::Delete
			| Tag::Relate
			| Tag::Insert
			| Tag::Define
			| Tag::Remove
			| Tag::Rebuild
			| Tag::Upsert
			| Tag::Alter
			| Tag::Info
			| Tag::Foreach
			| Tag::Let
			| Tag::Explain => 1,
		}
	}

	/// The query levels this expression takes from the place `at`: the ones it opens, and one
	/// for the parentheses the formatter may put around it. A statement at the top level stands
	/// bare.
	fn query_cost(self, at: Place) -> u8 {
		let covered = !(at.statement && at.depth == 0);
		self.opens() + u8::from(covered)
	}
}

impl<'a> Arbitrary<'a> for Expr {
	fn size_hint(_depth: usize) -> (usize, Option<usize>) {
		(1, None)
	}

	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		let at = place();
		if at.depth >= MAX_DEPTH {
			return leaf(u);
		}
		let allowed = |tag: &&Tag| tag.allowed(at) && at.query + tag.query_cost(at) <= QUERY_BUDGET;
		let count = TAGS.iter().filter(allowed).count();
		if count == 0 {
			return leaf(u);
		}
		let pick = u.choose_index(count)?;
		let tag = *TAGS.iter().filter(allowed).nth(pick).expect("pick is below the count");
		let query = at.query + tag.query_cost(at);
		// Every node an expression holds stands in a value's place; a block puts
		// its own statements back in a statement's place. A recursion continues
		// through the paths of the idiom that holds it, and through the paths of
		// a destructure there, but not into an expression held in those paths.
		within(
			|place| {
				place.statement = false;
				place.in_recursion = false;
				place.depth += 1;
				place.query = query;
			},
			|| {
				Ok(match tag {
					Tag::Literal => Expr::Literal(u.arbitrary()?),
					Tag::Param => Expr::Param(u.arbitrary()?),
					Tag::Idiom => Expr::Idiom(u.arbitrary()?),
					Tag::Table => Expr::Table(u.arbitrary()?),
					Tag::Mock => Expr::Mock(u.arbitrary()?),
					Tag::Block => Expr::Block(u.arbitrary()?),
					Tag::Constant => Expr::Constant(u.arbitrary()?),
					Tag::Prefix => Expr::Prefix {
						op: u.arbitrary()?,
						expr: u.arbitrary()?,
					},
					Tag::Postfix => Expr::Postfix {
						expr: u.arbitrary()?,
						op: u.arbitrary()?,
					},
					Tag::Binary => Expr::Binary {
						left: u.arbitrary()?,
						op: u.arbitrary()?,
						right: u.arbitrary()?,
					},
					Tag::FunctionCall => Expr::FunctionCall(u.arbitrary()?),
					Tag::Closure => Expr::Closure(u.arbitrary()?),
					Tag::Break => Expr::Break,
					Tag::Continue => Expr::Continue,
					Tag::Throw => Expr::Throw(u.arbitrary()?),
					Tag::Return => Expr::Return(u.arbitrary()?),
					Tag::IfElse => Expr::IfElse(u.arbitrary()?),
					Tag::Select => Expr::Select(u.arbitrary()?),
					Tag::Create => Expr::Create(u.arbitrary()?),
					Tag::Update => Expr::Update(u.arbitrary()?),
					Tag::Delete => Expr::Delete(u.arbitrary()?),
					Tag::Relate => Expr::Relate(u.arbitrary()?),
					Tag::Insert => Expr::Insert(u.arbitrary()?),
					Tag::Define => Expr::Define(u.arbitrary()?),
					Tag::Remove => Expr::Remove(u.arbitrary()?),
					Tag::Rebuild => Expr::Rebuild(u.arbitrary()?),
					Tag::Upsert => Expr::Upsert(u.arbitrary()?),
					Tag::Alter => Expr::Alter(u.arbitrary()?),
					Tag::Info => Expr::Info(u.arbitrary()?),
					Tag::Foreach => Expr::Foreach(u.arbitrary()?),
					Tag::Let => Expr::Let(u.arbitrary()?),
					Tag::Sleep => Expr::Sleep(u.arbitrary()?),
					Tag::Explain => Expr::Explain {
						format: u.arbitrary()?,
						analyze: u.arbitrary()?,
						statement: u.arbitrary()?,
					},
				})
			},
		)
	}
}

/// An expression that holds no other expression.
fn leaf(u: &mut Unstructured<'_>) -> Result<Expr> {
	Ok(match u.int_in_range(0u8..=8)? {
		0 => Expr::Param(u.arbitrary()?),
		1 => Expr::Table(u.arbitrary()?),
		2 => Expr::Constant(u.arbitrary::<Constant>()?),
		3 => Expr::Literal(Literal::None),
		4 => Expr::Literal(Literal::Null),
		5 => Expr::Literal(Literal::Bool(u.arbitrary()?)),
		6 => Expr::Literal(Literal::Integer(u.arbitrary()?)),
		7 => Expr::Literal(Literal::Float(u.arbitrary()?)),
		_ => Expr::Literal(Literal::String(u.arbitrary()?)),
	})
}

impl<'a> Arbitrary<'a> for Block {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		within(|place| place.statement = true, || u.arbitrary().map(Block))
	}
}

impl<'a> Arbitrary<'a> for ForeachStatement {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		let param = u.arbitrary()?;
		let range = u.arbitrary()?;
		let block = within(|place| place.in_loop = true, || u.arbitrary())?;
		Ok(ForeachStatement {
			param,
			range,
			block,
		})
	}
}

impl<'a> Arbitrary<'a> for Cond {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		within(|place| place.no_effects = true, || u.arbitrary().map(Cond))
	}
}

impl<'a> Arbitrary<'a> for Permission {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		Ok(match u.int_in_range(0u8..=2)? {
			0 => Permission::None,
			1 => Permission::Full,
			_ => Permission::Specific(within(|place| place.no_effects = true, || u.arbitrary())?),
		})
	}
}

/// A mock of at most [`MAX_MOCK`] records, with bounded ends.
impl<'a> Arbitrary<'a> for Mock {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		let table = u.arbitrary()?;
		if u.arbitrary()? {
			return Ok(Mock::Count(table, u.int_in_range(0..=MAX_MOCK)?));
		}
		let start = u.int_in_range(0..=MAX_MOCK)?;
		let end = start + u.int_in_range(0..=MAX_MOCK)?;
		let start = if u.arbitrary()? {
			Bound::Included(start)
		} else {
			Bound::Excluded(start)
		};
		let end = if u.arbitrary()? {
			Bound::Included(end)
		} else {
			Bound::Excluded(end)
		};
		Ok(Mock::Range(
			table,
			TypedRange {
				start,
				end,
			},
		))
	}
}

/// A recursion whose bounds lie in `1..=MAX_RECURSE`, the end no lower than the
/// start.
impl<'a> Arbitrary<'a> for Recurse {
	fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
		if u.arbitrary()? {
			return Ok(Recurse::Fixed(u.int_in_range(1..=MAX_RECURSE)?));
		}
		let start = if u.arbitrary()? {
			Some(u.int_in_range(1..=MAX_RECURSE)?)
		} else {
			None
		};
		let end = if u.arbitrary()? {
			Some(u.int_in_range(start.unwrap_or(1)..=MAX_RECURSE)?)
		} else {
			None
		};
		Ok(Recurse::Range(start, end))
	}
}
