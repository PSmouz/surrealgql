//! The parameters of the frame bounds of a window (`$1 PRECEDING`, `$1 FOLLOWING`).

use std::collections::HashMap;

use super::SqlType;
use crate::catalog::BinderCatalog;
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::ir::{
	BoundExpr, BoundOrder, BoundSelect, BoundWindowFrameBound, BoundWindowFrameUnits,
	BoundWindowSpec,
};

impl BoundSelect {
	/// Takes the parameter types the frame bounds of the window `spec` give, for the parameters
	/// nothing has typed yet: the start bound, then the end bound, each its offset expression as
	/// [`Self::collect_param_types`] reads it and then, under PostgreSQL, a parameter that is the
	/// whole offset as PostgreSQL coerces it: `bigint` under `ROWS` and `GROUPS`, and under
	/// `RANGE` the type [`Self::range_offset_type`] gives.
	///
	/// The caller reads the frame right after the partition and sort keys of the same window and
	/// before the next window, as PostgreSQL analyses each window of a select in full in turn, so
	/// the frame of one window types a parameter before the keys of the windows that follow it. A
	/// MySQL frame offset that is a parameter takes no type here, since MySQL types its offsets by
	/// other rules (a temporal `RANGE` offset is written `INTERVAL ? unit`).
	pub(super) fn collect_frame_parameters(
		&self,
		spec: &BoundWindowSpec,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		let Some(frame) = &spec.frame else {
			return;
		};
		let coerced = if policy.dialect != SqlDialect::Postgres {
			SqlType::Unknown
		} else {
			match frame.units {
				BoundWindowFrameUnits::Rows | BoundWindowFrameUnits::Groups => SqlType::Int8,
				BoundWindowFrameUnits::Range => {
					self.range_offset_type(&spec.order_by, catalog, policy)
				}
			}
		};
		for bound in std::iter::once(&frame.start).chain(frame.end.as_ref()) {
			let (BoundWindowFrameBound::Preceding(offset)
			| BoundWindowFrameBound::Following(offset)) = bound
			else {
				continue;
			};
			self.collect_param_types(offset, catalog, policy, params);
			if coerced == SqlType::Unknown {
				continue;
			}
			if let BoundExpr::Param {
				index,
				..
			} = &**offset
			{
				let existing = params.entry(*index).or_insert(coerced);
				if *existing == SqlType::Unknown {
					*existing = coerced;
				}
			}
		}
	}

	/// The type PostgreSQL gives the offset of a `RANGE` frame ordered by `order_by`: the type of
	/// the one sort key for an integer or `numeric` one, `double precision` for a floating-point
	/// one, and `interval` for a date, time, timestamp or interval one. Any other key, a key whose
	/// type is not known here, and an order of other than one key (which PostgreSQL refuses) give
	/// `Unknown`, so the parameter is described as it would be without the frame.
	fn range_offset_type(
		&self,
		order_by: &[BoundOrder],
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> SqlType {
		let [order] = order_by else {
			return SqlType::Unknown;
		};
		let key = self.infer_expr_type(&order.expr, catalog, policy);
		if matches!(key, SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Numeric) {
			key
		} else if matches!(key, SqlType::Float4 | SqlType::Float8) {
			SqlType::Float8
		} else if matches!(
			key,
			SqlType::Date
				| SqlType::Time
				| SqlType::Timetz
				| SqlType::Timestamp
				| SqlType::TimestampTz
				| SqlType::Interval
		) {
			SqlType::Interval
		} else {
			SqlType::Unknown
		}
	}
}
