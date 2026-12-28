use arbitrary::Arbitrary;
use rust_decimal::Decimal;

use crate::expr::arbitrary::place::{MAX_DEPTH, QUERY_BUDGET, place, within};
use crate::expr::arbitrary::{arb_opt, arb_vec1, atleast_one, record_id_key_no_range};
use crate::expr::part::{DestructurePart, RecurseInstruction};
use crate::expr::{Expr, Idiom, Literal, Part, RecordIdLit};

/// Most parts an idiom draws after its first. The parser charges its expression
/// recursion limit for every part of a path.
const MAX_PARTS: usize = 8;

impl<'a> Arbitrary<'a> for Idiom {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let res = match u.int_in_range(0..=2)? {
			0 => Part::Start(u.arbitrary()?),
			1 => Part::Field(u.arbitrary()?),
			2 if place().query < QUERY_BUDGET => {
				Part::Lookup(within(|place| place.query += 1, || u.arbitrary())?)
			}
			2 => Part::Field(u.arbitrary()?),
			_ => unreachable!(),
		};
		let mut res = vec![res];
		if matches!(res[0], Part::Start(_)) {
			res.push(u.arbitrary()?);
		}

		let len = u.arbitrary_len::<Part>()?.min(MAX_PARTS);
		push_parts(u, &mut res, len)?;

		Ok(Idiom(res))
	}
}

/// A part that holds an expression: an index or filter, a method call or a lookup. The parser
/// reads the expression inside brackets, an argument list or a lookup's clauses, which charges a
/// query level, so the part is drawn only while the place's query budget has one left, and its
/// expressions are drawn in a place that counts it.
impl<'a> Arbitrary<'a> for Part {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let opens = place().query < QUERY_BUDGET;
		let res = match u.int_in_range(0..=12)? {
			0 => Part::All,
			1 => Part::Flatten,
			2 => Part::Last,
			3 => Part::First,
			4 => Part::Field(u.arbitrary()?),
			5 if opens => Part::Where(within(
				|place| {
					place.no_effects = true;
					place.query += 1;
				},
				|| u.arbitrary(),
			)?),
			6 if opens => Part::Lookup(within(|place| place.query += 1, || u.arbitrary())?),
			7 if opens => {
				let name = u.arbitrary()?;
				Part::Method(name, within(|place| place.query += 1, || atleast_one(u))?)
			}
			5..=7 => Part::All,
			8 => Part::Destructure(arb_destructure(u)?),
			9 => Part::Optional,
			10 => Part::Recurse(u.arbitrary()?, recursion_path(u)?, u.arbitrary()?),
			11 if place().in_recursion => Part::RepeatRecurse,
			11 => Part::Optional,
			12 if opens => Part::Value(within(|place| place.query += 1, || u.arbitrary())?),
			12 => Part::Field(u.arbitrary()?),
			_ => unreachable!(),
		};
		Ok(res)
	}
}

pub fn plain_idiom<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Idiom> {
	let res = match u.int_in_range(0..=1)? {
		0 => Part::Field(u.arbitrary()?),
		1 if place().query < QUERY_BUDGET => {
			Part::Lookup(within(|place| place.query += 1, || u.arbitrary())?)
		}
		1 => Part::Field(u.arbitrary()?),
		_ => unreachable!(),
	};
	let mut res = vec![res];
	let len = u.arbitrary_len::<Part>()?.min(MAX_PARTS);
	push_parts(u, &mut res, len)?;

	Ok(Idiom(res))
}

/// Draws the path a recursion part continues with, if any. A recursion part in that path nests
/// one level deeper, and one [`MAX_DEPTH`] deep a recursion part continues with no path, so the
/// draw ends on any input.
fn recursion_path<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Option<Idiom>> {
	if place().depth >= MAX_DEPTH {
		return Ok(None);
	}
	within(
		|place| {
			place.in_recursion = true;
			place.depth += 1;
		},
		|| arb_opt(u, continued_idiom),
	)
}

/// Draws `len` parts onto `res`. The parts after a recursion part continue it,
/// so they are drawn in a recursion's place, where `.@` may stand.
fn push_parts<'a>(
	u: &mut arbitrary::Unstructured<'a>,
	res: &mut Vec<Part>,
	len: usize,
) -> arbitrary::Result<()> {
	res.reserve(len);
	let mut recursing = res.iter().any(|part| matches!(part, Part::Recurse(..)));
	for _ in 0..len {
		let part: Part = within(|place| place.in_recursion |= recursing, || u.arbitrary())?;
		recursing |= matches!(part, Part::Recurse(..));
		res.push(part);
	}
	Ok(())
}

pub fn basic_idiom<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Idiom> {
	let mut res = vec![Part::Field(u.arbitrary()?)];

	for _ in 0..u.arbitrary_len::<Part>()?.min(MAX_PARTS) {
		match u.int_in_range(0u8..=2)? {
			0 => res.push(Part::Field(u.arbitrary()?)),
			1 => res.push(Part::All),
			2 => {
				let number = match u.int_in_range(0u8..=2)? {
					0 => {
						let n = u.arbitrary::<i64>()?;
						let n = if n < 0 {
							n.saturating_neg()
						} else {
							n
						};
						Literal::Integer(n)
					}
					1 => {
						let n = u.arbitrary::<f64>()?;
						let n = if !n.is_finite() {
							0.0
						} else if n.is_sign_negative() {
							-n
						} else {
							n
						};
						Literal::Float(n)
					}
					2 => {
						let mut n = u.arbitrary::<Decimal>()?;
						n.set_sign_positive(true);
						Literal::Decimal(n)
					}
					_ => unreachable!(),
				};

				res.push(Part::Value(Expr::Literal(number)));
			}
			_ => unreachable!(),
		}
	}

	Ok(Idiom(res))
}

pub fn continued_idiom<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Idiom> {
	let mut res = vec![u.arbitrary()?];
	let len = u.arbitrary_len::<Part>()?.min(MAX_PARTS);
	push_parts(u, &mut res, len)?;
	Ok(Idiom(res))
}

impl<'a> Arbitrary<'a> for RecurseInstruction {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let r = match u.int_in_range(0u8..=2)? {
			0 => RecurseInstruction::Path {
				inclusive: u.arbitrary()?,
			},
			1 => RecurseInstruction::Collect {
				inclusive: u.arbitrary()?,
			},
			2 => {
				let expects = if u.arbitrary()? {
					Expr::Param(u.arbitrary()?)
				} else {
					Expr::Literal(Literal::RecordId(RecordIdLit {
						table: u.arbitrary()?,
						key: record_id_key_no_range(u)?,
					}))
				};
				RecurseInstruction::Shortest {
					expects,
					inclusive: u.arbitrary()?,
				}
			}
			_ => unreachable!(),
		};
		Ok(r)
	}
}

/// Draws the entries of a destructure: at least one, and a `...` only as the last.
///
/// A destructure nested in a destructure, directly or through an entry's idiom, counts as one
/// more level of nesting, and one [`MAX_DEPTH`] deep names fields only, so the parser's
/// expression recursion limit, which it charges for every level, accepts the formatted query.
pub fn arb_destructure<'a>(
	u: &mut arbitrary::Unstructured<'a>,
) -> arbitrary::Result<Vec<DestructurePart>> {
	let mut parts: Vec<DestructurePart> = if place().depth >= MAX_DEPTH {
		arb_vec1(u, |u| {
			Ok(if u.arbitrary()? {
				DestructurePart::Field(u.arbitrary()?)
			} else {
				DestructurePart::All(u.arbitrary()?)
			})
		})?
	} else {
		within(|place| place.depth += 1, || atleast_one(u))?
	};
	if u.arbitrary()? {
		parts.push(DestructurePart::Rest);
	}
	Ok(parts)
}

/// The field of a `MATERIALIZE INTO table.field` clause: one top-level field, the only idiom
/// the clause's grammar can name.
pub fn arb_field_idiom<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Idiom> {
	Ok(Idiom(vec![Part::Field(u.arbitrary()?)]))
}

/// The idiom of a destructure entry `name: idiom`. The parser reads the idiom as an expression,
/// which charges a query level that no drawn expression accounts for, so the draw counts it in
/// the place's query budget, and draws a bare field once the budget is spent.
/// Past [`MAX_DEPTH`] the idiom is a bare field as well, for the reason [`arb_destructure`] gives.
pub fn arb_aliased_idiom<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Idiom> {
	let at = place();
	if at.query >= QUERY_BUDGET || at.depth >= MAX_DEPTH {
		return Ok(Idiom(vec![Part::Field(u.arbitrary()?)]));
	}
	within(
		|place| {
			place.query += 1;
			place.depth += 1;
		},
		|| u.arbitrary(),
	)
}
