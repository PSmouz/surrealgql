//! The parameter types of a subquery inside an expression.

use std::collections::HashMap;

use super::SqlType;
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::ir::{BoundExpr, BoundSelect};

impl BoundSelect {
	/// Takes the parameter types the subquery that `expr` is infers from its own predicates and
	/// targets, for the parameters nothing else has typed yet. A parameter used outside the
	/// subquery is typed by that use first. An expression that is not a subquery (a scalar,
	/// `EXISTS`, `IN` or `ARRAY` one) adds nothing. The constants a parameter is compared with
	/// are typed as `policy`'s dialect does.
	pub(super) fn collect_subquery_parameters(
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		let (BoundExpr::InSubquery {
			subquery,
			..
		}
		| BoundExpr::ScalarSubquery(subquery)
		| BoundExpr::Exists(subquery)
		| BoundExpr::ArraySubquery(subquery)) = expr
		else {
			return;
		};
		for (index, ty) in
			subquery.describe_parameters_with(catalog, policy).param_types.into_iter().enumerate()
		{
			let existing = params.entry(index + 1).or_insert(ty);
			if *existing == SqlType::Unknown {
				*existing = ty;
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::binder;
	use crate::catalog::MemoryCatalog;
	use crate::dialect::DialectPolicy;

	#[test]
	fn a_parameter_in_a_subquery_is_described_by_the_way_the_subquery_uses_it() {
		let catalog = MemoryCatalog::new()
			.with_column_type("t", "id", SqlType::Int4)
			.with_column_type("t", "name", SqlType::Text);
		let policy = DialectPolicy::postgres();
		for (sql, expected) in [
			("SELECT (SELECT count(*) FROM t WHERE t.id > $1) FROM t", vec![SqlType::Int4]),
			(
				"SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t c WHERE c.id = $1)",
				vec![SqlType::Int4],
			),
			(
				"SELECT id FROM t WHERE id IN (SELECT c.id FROM t c WHERE c.id > $1)",
				vec![SqlType::Int4],
			),
			(
				"SELECT id FROM t WHERE id = (SELECT max(c.id) FROM t c WHERE c.name = $1)",
				vec![SqlType::Text],
			),
			("SELECT (SELECT count(*) + $1 FROM t)", vec![SqlType::Int8]),
			("SELECT (SELECT (SELECT count(*) FROM t WHERE t.id > $1))", vec![SqlType::Int4]),
			(
				"SELECT 1 FROM t WHERE id > $1 AND EXISTS (SELECT 1 FROM t c WHERE c.name = $2)",
				vec![SqlType::Int4, SqlType::Text],
			),
			(
				"SELECT 1 FROM t WHERE id > $1 AND EXISTS (SELECT 1 FROM t c WHERE c.name = $1)",
				vec![SqlType::Int4],
			),
			("SELECT ARRAY(SELECT c.id FROM t c WHERE c.name = $1)", vec![SqlType::Text]),
			// A subquery nested two levels below the query it reads a column of.
			(
				"SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE EXISTS \
				 (SELECT 1 FROM t c WHERE c.id = t.id AND c.name = $1))",
				vec![SqlType::Text],
			),
			(
				"SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE EXISTS \
				 (SELECT 1 FROM t c WHERE t.id = $1))",
				vec![SqlType::Int4],
			),
		] {
			let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			let bound = binder::pgsql::bind_select(select, &catalog, &policy, None).expect(sql);
			assert_eq!(bound.describe_parameters(&catalog).param_types, expected, "{sql}");
		}
	}
}
