//! The parameter types of the queries of a select's `WITH` clause.

use std::collections::HashMap;

use super::SqlType;
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::ir::BoundSelect;

impl BoundSelect {
	/// Takes the parameter types of the queries of this select's `WITH` clause, each described in
	/// full and in the order they are written, for the parameters nothing else has typed yet, and
	/// adds each query to `described` once it is described. The caller runs this before any other
	/// part of the select, as PostgreSQL analyses the `WITH` clause of a query before the rest of
	/// it, so a parameter a query of the clause uses keeps the type that use gives it wherever the
	/// select uses it again. A query is described under the queries before it, and under those
	/// `described` holds on entry (the common table expressions of the selects around this one),
	/// so a derived table or a set operand that refers to one of them, bound as a copy of its
	/// query, is not described again. A reference inside an expression subquery is described
	/// there once more, which gives its parameters the types they already have. The enums each
	/// query compares parameters with are noted in `enum_params`, in the same order, for the
	/// parameters nothing else has given one.
	///
	/// A MySQL placeholder is a parameter of its own each time it is written, so the order the
	/// queries are typed in leaves each the type of its one use.
	pub(super) fn collect_with_query_parameters<'s>(
		&'s self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
		enum_params: &mut HashMap<usize, u32>,
		described: &mut Vec<&'s BoundSelect>,
	) {
		let Some(with) = &self.with else {
			return;
		};
		for cte in &with.ctes {
			// Parameters are numbered across the whole statement, so the types of a query's
			// parameters are those of the same positions of the select that holds it.
			let query = cte.query.describe_parameters_within(catalog, policy, described);
			for (index, ty) in query.param_types.into_iter().enumerate() {
				let existing = params.entry(index + 1).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
			for (index, id) in query.enum_params.into_iter().enumerate() {
				if let Some(id) = id {
					enum_params.entry(index + 1).or_insert(id);
				}
			}
			described.push(&cte.query);
		}
	}
}
