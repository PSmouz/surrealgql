//! A range parameterised by a concrete element type.
//!
//! Lives below the value layer because the sql AST embeds `TypedRange<i64>`
//! in `Mock::Range`, and the parser constructs one directly.

use std::cmp::Ordering;
use std::ops::{Bound, RangeBounds};

/// A range of a specific type, can be converted back into a general range and
/// coerced from a general range.
#[derive(Debug, Eq, PartialEq, Clone, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct TypedRange<T> {
	pub start: Bound<T>,
	pub end: Bound<T>,
}

impl<T: PartialOrd> PartialOrd for TypedRange<T> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		fn compare_bounds<T: PartialOrd>(a: &Bound<T>, b: &Bound<T>) -> Option<Ordering> {
			match a {
				Bound::Unbounded => match b {
					Bound::Unbounded => Some(Ordering::Equal),
					Bound::Included(_) | Bound::Excluded(_) => Some(Ordering::Less),
				},
				Bound::Included(a) => match b {
					Bound::Unbounded => Some(Ordering::Greater),
					Bound::Included(b) => a.partial_cmp(b),
					Bound::Excluded(_) => Some(Ordering::Less),
				},
				Bound::Excluded(a) => match b {
					Bound::Excluded(b) => a.partial_cmp(b),
					Bound::Included(_) | Bound::Unbounded => Some(Ordering::Greater),
				},
			}
		}

		match compare_bounds(&self.start, &other.start) {
			Some(Ordering::Equal) => compare_bounds(&self.end, &other.end),
			x => x,
		}
	}
}

impl<T: Clone> TypedRange<T> {
	pub fn from_range<R: RangeBounds<T>>(r: R) -> Self {
		TypedRange {
			start: r.start_bound().map(|x| x.clone()),
			end: r.end_bound().map(|x| x.clone()),
		}
	}
}

impl TypedRange<i64> {
	/// Returns an iterator over this range.
	pub fn iter(self) -> IntegerRangeIter {
		let cur = match self.start {
			Bound::Included(x) => x,
			Bound::Excluded(x) => match x.checked_add(1) {
				Some(x) => x,
				// i64::MAX is excluded so the iterator will never return anything.
				None => {
					return IntegerRangeIter {
						cur: i64::MAX,
						end: Some(i64::MIN),
					};
				}
			},
			Bound::Unbounded => i64::MIN,
		};

		match self.end {
			Bound::Included(x) => IntegerRangeIter {
				cur,
				end: x.checked_add(1),
			},
			Bound::Excluded(x) => IntegerRangeIter {
				cur,
				end: Some(x),
			},
			Bound::Unbounded => IntegerRangeIter {
				cur,
				end: None,
			},
		}
	}

	/// The `start..end` positions the range selects in a slice of `len` elements. A bound past
	/// the end selects up to the end, so a range wider than the slice yields what the slice
	/// has. Returns `None` for a range with a negative bound or whose start lies after its end.
	fn clamp(&self, len: usize) -> Option<(usize, usize)> {
		// Compared as `i64` so a reversed range is judged the same on every target; only the
		// positions that survive the comparison narrow to `usize`.
		let start = match self.start {
			Bound::Included(x) if x >= 0 => x,
			Bound::Excluded(x) if x >= 0 => x.saturating_add(1),
			Bound::Unbounded => 0,
			Bound::Included(_) | Bound::Excluded(_) => return None,
		};
		let end = match self.end {
			Bound::Included(x) if x >= 0 => x.saturating_add(1),
			Bound::Excluded(x) if x >= 0 => x,
			Bound::Unbounded => i64::MAX,
			Bound::Included(_) | Bound::Excluded(_) => return None,
		};
		if start > end {
			return None;
		}
		let end = usize::try_from(end).unwrap_or(usize::MAX).min(len);
		let start = usize::try_from(start).unwrap_or(usize::MAX).min(end);
		Some((start, end))
	}

	/// The elements of `s` the range selects, as [`Self::clamp`] bounds them.
	pub fn slice<'a, T>(&self, s: &'a [T]) -> Option<&'a [T]> {
		let (start, end) = self.clamp(s.len())?;
		Some(&s[start..end])
	}

	/// The elements of `s` the range selects, as [`Self::clamp`] bounds them.
	pub fn slice_mut<'a, T>(&self, s: &'a mut [T]) -> Option<&'a mut [T]> {
		let (start, end) = self.clamp(s.len())?;
		Some(&mut s[start..end])
	}

	/// Returns the length of this range, or `None` when the range is unbounded
	/// on either side or its length does not fit in a `usize`.
	#[allow(clippy::len_without_is_empty)]
	pub fn len(&self) -> Option<usize> {
		let end = match self.end {
			Bound::Unbounded => return None,
			Bound::Included(x) => x,
			Bound::Excluded(x) => match x.checked_sub(1) {
				Some(x) => x,
				None => return Some(0),
			},
		};

		let start = match self.start {
			Bound::Unbounded => return None,
			Bound::Included(x) => x,
			Bound::Excluded(x) => match x.checked_add(1) {
				Some(x) => x,
				None => return Some(0),
			},
		};

		if start > end {
			return Some(0);
		}

		usize::try_from(start.abs_diff(end)).ok()
	}
}

/// Iterator over `TypedRange<i64>`.
pub struct IntegerRangeIter {
	cur: i64,
	// Signifies the end of the iterator.
	// The iterator will stop returning if self.cur >= self.end
	// If end is None then i64::MAX is included.
	end: Option<i64>,
}

impl Iterator for IntegerRangeIter {
	type Item = i64;

	fn next(&mut self) -> Option<i64> {
		let cur = self.cur;
		if let Some(end) = self.end
			&& cur >= end
		{
			return None;
		}
		if let Some(x) = cur.checked_add(1) {
			self.cur = x
		} else {
			// we have reached i64::MAX so after this we need to avoid returning anything.
			self.end = Some(i64::MIN)
		}

		Some(cur)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let len: Option<u64> = if let Some(x) = self.end {
			if self.cur >= x {
				return (0, Some(0));
			}
			Some(self.cur.abs_diff(x))
		} else {
			self.cur.abs_diff(i64::MAX).checked_add(1)
		};
		// Handle counts exceeding `usize::MAX` (2^64 elements or 32-bit targets).
		let upper: Option<usize> = len.and_then(|n| usize::try_from(n).ok());
		(upper.unwrap_or(usize::MAX), upper)
	}
}

#[cfg(test)]
mod tests {
	use std::ops::Bound;

	use super::TypedRange;

	fn expected_hint_u64(len: u64) -> (usize, Option<usize>) {
		let upper = usize::try_from(len).ok();
		(upper.unwrap_or(usize::MAX), upper)
	}

	fn assert_exact_size_hints(range: TypedRange<i64>, expected: &[i64]) {
		let mut iter = range.iter();
		for (idx, &want) in expected.iter().enumerate() {
			let remaining = expected.len() - idx;
			assert_eq!(iter.size_hint(), (remaining, Some(remaining)), "before step {idx}");
			assert_eq!(iter.next(), Some(want), "at step {idx}");
		}
		assert_eq!(iter.size_hint(), (0, Some(0)), "after yielding final element");
		assert_eq!(iter.next(), None);
		assert_eq!(iter.size_hint(), (0, Some(0)), "after exhaustion");
		assert_eq!(iter.next(), None);
		assert_eq!(iter.size_hint(), (0, Some(0)), "fused exhaustion");
	}

	#[test]
	fn integer_range_iter_size_hint_empty_ranges() {
		assert_exact_size_hints(TypedRange::from_range(1..1), &[]);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Included(3),
				end: Bound::Excluded(1),
			},
			&[],
		);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Included(3),
				end: Bound::Included(2),
			},
			&[],
		);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Excluded(1),
				end: Bound::Excluded(2),
			},
			&[],
		);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Excluded(i64::MAX),
				end: Bound::Unbounded,
			},
			&[],
		);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Excluded(i64::MAX),
				end: Bound::Included(i64::MAX),
			},
			&[],
		);
		assert_exact_size_hints(TypedRange::from_range(..i64::MIN), &[]);
	}

	#[test]
	fn integer_range_iter_size_hint_bounded_and_near_max() {
		assert_exact_size_hints(TypedRange::from_range(1..3), &[1, 2]);
		assert_exact_size_hints(TypedRange::from_range(1..=3), &[1, 2, 3]);
		assert_exact_size_hints(TypedRange::from_range(-2..=2), &[-2, -1, 0, 1, 2]);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Excluded(1),
				end: Bound::Included(4),
			},
			&[2, 3, 4],
		);
		assert_exact_size_hints(TypedRange::from_range(..=i64::MIN), &[i64::MIN]);
		assert_exact_size_hints(TypedRange::from_range(i64::MAX..=i64::MAX), &[i64::MAX]);
		assert_exact_size_hints(TypedRange::from_range(i64::MAX..), &[i64::MAX]);
		assert_exact_size_hints(
			TypedRange::from_range((i64::MAX - 2)..),
			&[i64::MAX - 2, i64::MAX - 1, i64::MAX],
		);
		assert_exact_size_hints(
			TypedRange {
				start: Bound::Excluded(i64::MAX - 2),
				end: Bound::Unbounded,
			},
			&[i64::MAX - 1, i64::MAX],
		);
	}

	#[test]
	fn integer_range_iter_size_hint_large_and_full_width_ranges() {
		let mut from_zero = TypedRange::from_range(0..).iter();
		assert_eq!(from_zero.size_hint(), expected_hint_u64((i64::MAX as u64) + 1));
		assert_eq!(from_zero.next(), Some(0));
		assert_eq!(from_zero.size_hint(), expected_hint_u64(i64::MAX as u64));
		assert_eq!(from_zero.next(), Some(1));
		assert_eq!(from_zero.size_hint(), expected_hint_u64((i64::MAX as u64) - 1));

		let mut min_to_max_excl = TypedRange::from_range(i64::MIN..i64::MAX).iter();
		assert_eq!(min_to_max_excl.size_hint(), expected_hint_u64(u64::MAX));
		assert_eq!(min_to_max_excl.next(), Some(i64::MIN));
		assert_eq!(min_to_max_excl.size_hint(), expected_hint_u64(u64::MAX - 1));
		assert_eq!(min_to_max_excl.next(), Some(i64::MIN + 1));
		assert_eq!(min_to_max_excl.size_hint(), expected_hint_u64(u64::MAX - 2));

		for range in [
			TypedRange::from_range(i64::MIN..=i64::MAX),
			TypedRange::from_range(i64::MIN..),
			TypedRange::from_range(..),
		] {
			let mut iter = range.iter();
			assert_eq!(iter.size_hint(), (usize::MAX, None));
			assert_eq!(iter.next(), Some(i64::MIN));
			assert_eq!(iter.size_hint(), expected_hint_u64(u64::MAX));
			assert_eq!(iter.next(), Some(i64::MIN + 1));
			assert_eq!(iter.size_hint(), expected_hint_u64(u64::MAX - 1));
		}
	}
}
