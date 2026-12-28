//! The type of an integer constant, and of a result column that several queries of a set
//! operation project.

use super::SqlType;
use super::common_type::is_null_literal;
use crate::catalog::BinderCatalog;
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::ir::BoundSelect;

impl BoundSelect {
	/// The type of column `index` of this select's result: the type of the expression it projects
	/// or, when a set operation chains further queries to this one, the type that holds the values
	/// each of them projects at `index`, since the column of a `UNION`, `INTERSECT` or `EXCEPT`
	/// has one type. The type of this select's own expression is kept when the alternatives share
	/// none.
	pub(crate) fn result_column_type(
		&self,
		index: usize,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> SqlType {
		self.column_alternative(index, catalog, policy).unwrap_or(SqlType::Unknown)
	}

	/// Whether a set operation gives column `index` a wider type than this select's own expression
	/// has: the queries chained to it project values of a type that holds the values of the
	/// first, as `bigint` holds those of `integer`. The first query's declared SQL type, which
	/// types the column on the wire, is then not the type of the column.
	///
	/// Where the queries have one type between them, or none that holds them all, the column has
	/// the first query's type, as PostgreSQL gives it when the types convert to each other
	/// implicitly (`varchar` and `text`).
	pub(crate) fn widened_by_set_operation(
		&self,
		index: usize,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> bool {
		let Some(target) = self.targets.get(index) else {
			return false;
		};
		self.set_op.is_some()
			&& !is_null_literal(&target.expr)
			&& self.result_column_type(index, catalog, policy)
				!= self.infer_expr_type(&target.expr, catalog, policy)
	}

	/// The type of column `index` of this select and of the queries chained to it, or `None` when
	/// each of them projects the literal `NULL` there, which has no type of its own.
	fn column_alternative(
		&self,
		index: usize,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> Option<SqlType> {
		let target = self.targets.get(index)?;
		let own = (!is_null_literal(&target.expr))
			.then(|| self.infer_expr_type(&target.expr, catalog, policy));
		// A wildcard stands for an unknown number of columns, so the columns of the queries
		// around it cannot be matched by position.
		let chained = self
			.set_op
			.as_ref()
			.filter(|op| !self.has_dynamic_columns() && !op.right.has_dynamic_columns())
			.and_then(|op| op.right.column_alternative(index, catalog, policy));
		match (own, chained) {
			(Some(own), Some(chained)) => {
				let shared = SqlType::common([own, chained]);
				Some(if shared == SqlType::Unknown {
					own
				} else {
					shared
				})
			}
			(own, chained) => own.or(chained),
		}
	}
}

/// The type of an integer constant: PostgreSQL gives it the type `integer` when it fits one and
/// `bigint` otherwise, MySQL gives every integer constant the type `BIGINT`.
pub(super) fn integer_constant_type(value: i64, policy: &DialectPolicy) -> SqlType {
	if policy.dialect == SqlDialect::Postgres && i32::try_from(value).is_ok() {
		SqlType::Int4
	} else {
		SqlType::Int8
	}
}

#[cfg(test)]
mod tests {
	use SqlType::{Float4, Float8, Int2, Int4, Int8, Unknown};

	use super::*;
	use crate::catalog::{BinderCatalog, MemoryCatalog};

	fn bind(
		dialect: SqlDialect,
		sql: &str,
		catalog: &MemoryCatalog,
	) -> (BoundSelect, DialectPolicy) {
		match dialect {
			SqlDialect::Postgres => {
				let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
				let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
					panic!("expected SELECT");
				};
				let policy = DialectPolicy::postgres();
				let bound = crate::binder::pgsql::bind_select(select, catalog, &policy, None)
					.expect("bind");
				(bound, policy)
			}
			SqlDialect::MySql => {
				let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
				let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
					panic!("expected SELECT");
				};
				let policy = DialectPolicy::mysql();
				let bound = crate::binder::mysql::bind_select(select, catalog, &policy, None)
					.expect("bind");
				(bound, policy)
			}
		}
	}

	fn types_over(dialect: SqlDialect, sql: &str, catalog: &MemoryCatalog) -> Vec<SqlType> {
		let (bound, policy) = bind(dialect, sql, catalog);
		bound.describe(catalog, &policy).columns.iter().map(|column| column.ty).collect()
	}

	fn pg(sql: &str) -> Vec<SqlType> {
		types_over(SqlDialect::Postgres, sql, &MemoryCatalog::new())
	}

	fn my(sql: &str) -> Vec<SqlType> {
		types_over(SqlDialect::MySql, sql, &MemoryCatalog::new())
	}

	#[test]
	fn an_integer_constant_is_an_integer_when_it_fits_one() {
		assert_eq!(
			pg("SELECT 1, 2147483647, 2147483648, -1, +1, -2147483648, -2147483649, \
			    9223372036854775807, -9223372036854775808"),
			[Int4, Int4, Int8, Int4, Int4, Int4, Int8, Int8, Int8]
		);
	}

	#[test]
	fn an_integer_constant_is_a_bigint_in_mysql() {
		assert_eq!(
			my("SELECT 1, 2147483647, 2147483648, -1, -2147483648, 9223372036854775807"),
			[Int8; 6]
		);
		assert_eq!(my("SELECT x.id FROM (SELECT 1 AS id) x"), [Int8]);
		assert_eq!(my("SELECT length('ab'), abs(-1), coalesce(1, 2)"), [Int8; 3]);
		assert_eq!(my("SELECT 1 AS a UNION ALL SELECT 2"), [Int8]);
	}

	#[test]
	fn arithmetic_over_integer_constants_keeps_the_widest_operand() {
		assert_eq!(
			pg(
				"SELECT 1 + 1, 7 / 2, 7 % 2, -(1 + 1), 2147483648 + 1, 1 + 2147483648, 1::int8 + 1, \
			    1::int2 + 1, 1::int2 + 1::int2, 1::float4 + 1, 1.5 + 1"
			),
			[Int4, Int4, Int4, Int4, Int8, Int8, Int8, Int4, Int2, Float8, SqlType::Numeric]
		);
	}

	#[test]
	fn a_column_of_a_derived_table_has_the_type_of_the_constant_it_projects() {
		assert_eq!(pg("SELECT x.id FROM (SELECT 1 AS id) x"), [Int4]);
		assert_eq!(pg("SELECT id FROM (SELECT 1 AS id) x"), [Int4]);
		assert_eq!(
			pg("SELECT * FROM (SELECT 1, 2147483648, 'a') x(id, big, t)"),
			[Int4, Int8, SqlType::Text]
		);
		assert_eq!(
			pg("SELECT x.id + 1, x.id + x.id, -x.id FROM (SELECT 1 AS id) x"),
			[Int4, Int4, Int4]
		);
		assert_eq!(pg("SELECT x.id + 1 FROM (SELECT 2147483648 AS id) x"), [Int8]);
		assert_eq!(pg("SELECT y.id FROM (SELECT x.id FROM (SELECT 1 AS id) x) y"), [Int4]);
		assert_eq!(pg("SELECT 1 FROM (SELECT 1) q"), [Int4]);
		assert_eq!(
			pg("SELECT a.id, b.id FROM (SELECT 1 AS id) a LEFT JOIN (SELECT 2 AS id) b ON true"),
			[Int4, Int4]
		);
	}

	#[test]
	fn a_column_of_a_common_table_expression_has_the_type_of_the_constant_it_projects() {
		assert_eq!(pg("WITH c AS (SELECT 1 AS id) SELECT id FROM c"), [Int4]);
		assert_eq!(
			pg("WITH c AS (SELECT 1 AS id, 2147483648 AS big) SELECT * FROM c"),
			[Int4, Int8]
		);
		assert_eq!(pg("WITH c(a) AS (SELECT 1) SELECT a FROM c"), [Int4]);
		assert_eq!(
			pg("WITH c AS (SELECT 1 AS id), d AS (SELECT id + 1 AS id FROM c) SELECT id FROM d"),
			[Int4]
		);
	}

	#[test]
	fn a_column_of_a_function_in_a_from_clause_has_the_type_of_its_result() {
		assert_eq!(pg("SELECT * FROM abs(-2) WITH ORDINALITY AS a(n, ord)"), [Int4, Int8]);
	}

	#[test]
	fn a_set_operation_has_the_widest_type_of_its_queries() {
		assert_eq!(pg("SELECT 1 AS a UNION ALL SELECT 2"), [Int4]);
		assert_eq!(pg("SELECT 1 AS a UNION SELECT 2"), [Int4]);
		assert_eq!(pg("SELECT 1 AS a INTERSECT SELECT 2"), [Int4]);
		assert_eq!(pg("SELECT 1 AS a EXCEPT SELECT 2"), [Int4]);
		assert_eq!(pg("SELECT 1 AS a UNION ALL SELECT 2147483648"), [Int8]);
		assert_eq!(pg("SELECT 2147483648 AS a UNION ALL SELECT 1"), [Int8]);
		assert_eq!(pg("SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 2147483648"), [Int8]);
		assert_eq!(pg("SELECT 1 AS a UNION ALL SELECT 2::int2"), [Int4]);
		assert_eq!(pg("SELECT 1::int2 AS a UNION ALL SELECT 2::int2"), [Int2]);
		assert_eq!(
			pg("SELECT 1 AS a, 2147483648 AS b UNION ALL SELECT 2147483648, 2"),
			[Int8, Int8]
		);
		assert_eq!(pg("SELECT 1 AS a, 2 AS b UNION ALL SELECT 3, 2147483648"), [Int4, Int8]);
		assert_eq!(pg("SELECT x.a FROM (SELECT 1 AS a UNION ALL SELECT 2) x"), [Int4]);
		assert_eq!(pg("SELECT x.a FROM (SELECT 1 AS a UNION ALL SELECT 2147483648) x"), [Int8]);
		assert_eq!(
			pg("WITH c AS (SELECT 1 AS a UNION ALL SELECT 2147483648) SELECT a FROM c"),
			[Int8]
		);
	}

	#[test]
	fn a_scalar_subquery_has_the_type_of_its_column() {
		assert_eq!(
			pg("SELECT (SELECT 1), (SELECT 2147483648), (SELECT 1) + 1"),
			[Int4, Int8, Int4]
		);
		assert_eq!(pg("SELECT (SELECT 1 UNION ALL SELECT 2147483648 LIMIT 1)"), [Int8]);
	}

	#[test]
	fn a_null_in_a_set_operation_takes_the_type_of_the_other_queries() {
		assert_eq!(pg("SELECT 1 AS a UNION ALL SELECT NULL"), [Int4]);
		assert_eq!(pg("SELECT NULL AS a UNION ALL SELECT 1"), [Int4]);
		assert_eq!(
			pg("SELECT NULL AS a UNION ALL SELECT NULL UNION ALL SELECT 2147483648"),
			[Int8]
		);
		assert_eq!(pg("SELECT NULL AS a UNION ALL SELECT NULL"), [Unknown]);
	}

	#[test]
	fn a_set_operation_keeps_the_type_of_its_first_query_when_the_others_share_none() {
		let catalog = MemoryCatalog::new().with_column_type("t", "n", SqlType::Int8);
		assert_eq!(
			types_over(SqlDialect::Postgres, "SELECT n FROM t UNION ALL SELECT 'x'", &catalog),
			[Int8]
		);
		assert_eq!(
			types_over(SqlDialect::Postgres, "SELECT 'x' UNION ALL SELECT n FROM t", &catalog),
			[SqlType::Text]
		);
	}

	#[test]
	fn a_function_that_counts_returns_an_integer_in_postgresql_and_a_bigint_in_mysql() {
		let sql = "SELECT length('ab'), char_length('ab'), character_length('ab'), \
		           octet_length('ab'), bit_length('ab'), position('a' IN 'ab'), ascii('a')";
		assert_eq!(pg(sql), [Int4; 7]);
		assert_eq!(my(sql), [Int8; 7]);
		assert_eq!(pg("SELECT strpos('ab', 'b'), pg_backend_pid()"), [Int4, Int4]);
		assert_eq!(
			pg("SELECT ntile(2) OVER (), row_number() OVER (), rank() OVER ()"),
			[Int4, Int8, Int8]
		);
		assert_eq!(my("SELECT ntile(2) OVER (), row_number() OVER ()"), [Int8, Int8]);
	}

	#[test]
	fn a_function_over_integer_constants_returns_the_type_its_arguments_share() {
		assert_eq!(
			pg("SELECT abs(-1), abs(2147483648), coalesce(1, 2), coalesce(NULL, 1), \
			    coalesce(1, 3000000000), greatest(1, 2), least(1, 2), nullif(1, 2), mod(7, 2), \
			    max(1), min(1), first_value(1) OVER ()"),
			[Int4, Int8, Int4, Int4, Int8, Int4, Int4, Int4, Int4, Int4, Int4, Int4]
		);
		assert_eq!(pg("SELECT count(*), sum(1)"), [Int8, Int8]);
		assert_eq!(
			pg("SELECT CASE WHEN true THEN 1 ELSE NULL END, CASE WHEN true THEN 1 END"),
			[Int4, Int4]
		);
		assert_eq!(pg("SELECT CASE WHEN true THEN 1 ELSE 2147483648 END"), [Int8]);
	}

	#[test]
	fn single_precision_values_add_up_to_a_real_in_postgresql_only() {
		let catalog = MemoryCatalog::new().with_column_type("t", "r", Float4);
		let sql = "SELECT r + r, r * 2, r + 1.5 FROM t";
		assert_eq!(types_over(SqlDialect::Postgres, sql, &catalog), [Float4, Float8, Float8]);
		assert_eq!(types_over(SqlDialect::MySql, sql, &catalog), [Float8, Float8, Float8]);
	}

	#[test]
	fn a_parameter_compared_with_an_integer_constant_is_an_integer_when_the_constant_is() {
		let catalog = MemoryCatalog::new();
		let parameters = |dialect, sql| {
			let (bound, policy) = bind(dialect, sql, &catalog);
			bound.describe_parameters_with(&catalog, &policy).param_types
		};
		assert_eq!(parameters(SqlDialect::Postgres, "SELECT 1 WHERE $1 = 1"), [Int4]);
		assert_eq!(parameters(SqlDialect::Postgres, "SELECT 1 WHERE $1 = 2147483648"), [Int8]);
		assert_eq!(parameters(SqlDialect::Postgres, "SELECT 1 WHERE $1 + 1 = 3"), [Int4]);
		assert_eq!(
			parameters(SqlDialect::Postgres, "SELECT x.id FROM (SELECT 1 AS id) x WHERE x.id = $1"),
			[Int4]
		);
		assert_eq!(parameters(SqlDialect::MySql, "SELECT 1 WHERE ? = 1"), [Int8]);
	}

	#[test]
	fn the_declared_type_of_a_column_wins_over_a_constant_compared_with_it() {
		let catalog = MemoryCatalog::new().with_column_type("t", "n", Int8);
		let (bound, policy) =
			bind(SqlDialect::Postgres, "SELECT n + 1, n FROM t WHERE n = $1 AND 1 = $2", &catalog);
		assert_eq!(
			bound.describe(&catalog, &policy).columns.iter().map(|c| c.ty).collect::<Vec<_>>(),
			[Int8, Int8]
		);
		assert_eq!(bound.describe_parameters_with(&catalog, &policy).param_types, [Int8, Int4]);
		assert!(catalog.get_table(None, "t").is_none());
	}
}
