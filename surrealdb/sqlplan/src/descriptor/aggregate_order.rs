//! The parameters in the sort keys of the aggregates that have an `ORDER BY` inside the call.
//!
//! The keys are held apart from the clauses of the select (`BoundSelect::aggregate_order`), so
//! the scan of those clauses does not reach them.

use std::collections::HashMap;

use super::SqlType;
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::ir::{BoundSelect, BoundTableSource};

#[cfg(test)]
mod enum_tests;

#[cfg(test)]
mod subquery_tests;

impl BoundSelect {
	/// Infer the types of the parameters in the sort keys of the aggregates of this select, and of
	/// the selects of its common table expressions, from how the keys use them, typing the
	/// constants a parameter is compared with as `policy`'s dialect does.
	pub(super) fn collect_aggregate_order_parameters(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		for key in &self.aggregate_order {
			self.collect_param_types(&key.expr, catalog, policy, params);
		}
		if let Some(with) = &self.with {
			for cte in &with.ctes {
				cte.query.collect_aggregate_order_parameters(catalog, policy, params);
			}
		}
	}

	/// Note the parameters that a sort key of an aggregate of this select compares with a column
	/// holding the labels of a named enum, as [`Self::collect_enum_params`] does for the clauses
	/// of the select, by the id of the enum's type. The selects of its common table expressions
	/// and of its derived tables are scanned too, as their keys are the select's own to type.
	pub(super) fn collect_aggregate_order_enum_params(
		&self,
		catalog: &dyn BinderCatalog,
		enum_params: &mut HashMap<usize, u32>,
	) {
		for key in &self.aggregate_order {
			Self::collect_enum_params(&key.expr, catalog, enum_params);
		}
		if let Some(with) = &self.with {
			for cte in &with.ctes {
				cte.query.collect_aggregate_order_enum_params(catalog, enum_params);
			}
		}
		if let Some(source) = &self.from {
			Self::collect_source_aggregate_order_enum_params(source, catalog, enum_params);
		}
	}

	fn collect_source_aggregate_order_enum_params(
		source: &BoundTableSource,
		catalog: &dyn BinderCatalog,
		enum_params: &mut HashMap<usize, u32>,
	) {
		match source {
			BoundTableSource::Subquery {
				query,
				..
			}
			| BoundTableSource::LateralQuery {
				query,
				..
			} => query.collect_aggregate_order_enum_params(catalog, enum_params),
			BoundTableSource::Join {
				left,
				right,
				..
			} => {
				Self::collect_source_aggregate_order_enum_params(left, catalog, enum_params);
				Self::collect_source_aggregate_order_enum_params(right, catalog, enum_params);
			}
			BoundTableSource::Table {
				..
			}
			| BoundTableSource::Lateral {
				..
			}
			| BoundTableSource::Values => {}
		}
	}
}
