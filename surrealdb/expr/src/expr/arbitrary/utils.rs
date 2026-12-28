use arbitrary::{Arbitrary, Unstructured};

use crate::expr::statements::alter::AlterKind;

pub fn atleast_one<'a, T: Arbitrary<'a>>(
	u: &mut arbitrary::Unstructured<'a>,
) -> arbitrary::Result<Vec<T>> {
	arb_vec1(u, Arbitrary::arbitrary)
}

/// Generates an arbitrary vector with at least one element generated from the given closure.
pub fn arb_vec1<'a, R, F>(
	u: &mut arbitrary::Unstructured<'a>,
	mut f: F,
) -> arbitrary::Result<Vec<R>>
where
	R: Arbitrary<'a>,
	F: FnMut(&mut Unstructured<'a>) -> arbitrary::Result<R>,
{
	let mut res = vec![f(u)?];
	let more = u.arbitrary_len::<R>()?;
	res.reserve_exact(more);
	for _ in 0..more {
		res.push(f(u)?);
	}
	Ok(res)
}

/// Generates an arbitrary vector with at least two elements generated from the given closure.
pub fn arb_vec2<'a, R, F>(
	u: &mut arbitrary::Unstructured<'a>,
	mut f: F,
) -> arbitrary::Result<Vec<R>>
where
	R: Arbitrary<'a>,
	F: FnMut(&mut Unstructured<'a>) -> arbitrary::Result<R>,
{
	let mut res = vec![f(u)?, f(u)?];
	let more = u.arbitrary_len::<R>()?;
	res.reserve_exact(more);
	for _ in 0..more {
		res.push(f(u)?);
	}
	Ok(res)
}

pub fn arb_opt<'a, R, F>(u: &mut arbitrary::Unstructured<'a>, f: F) -> arbitrary::Result<Option<R>>
where
	R: Arbitrary<'a>,
	F: FnOnce(&mut Unstructured<'a>) -> arbitrary::Result<R>,
{
	if u.arbitrary()? {
		Ok(Some(f(u)?))
	} else {
		Ok(None)
	}
}

/// Draws an `ALTER` change whose `Set` list holds at least one element, as every
/// list clause of an `ALTER` statement names one or more.
pub fn arb_alter_vec1<'a, T: Arbitrary<'a>>(
	u: &mut Unstructured<'a>,
) -> arbitrary::Result<AlterKind<Vec<T>>> {
	Ok(match u.int_in_range(0..=2u8)? {
		0 => AlterKind::None,
		1 => AlterKind::Set(atleast_one(u)?),
		_ => AlterKind::Drop,
	})
}

/// Draws an `ALTER` change that leaves the clause alone or sets it, for a clause
/// with no `DROP` form.
pub fn arb_alter_no_drop<'a, T: Arbitrary<'a>>(
	u: &mut Unstructured<'a>,
) -> arbitrary::Result<AlterKind<T>> {
	Ok(if u.arbitrary()? {
		AlterKind::Set(u.arbitrary()?)
	} else {
		AlterKind::None
	})
}
