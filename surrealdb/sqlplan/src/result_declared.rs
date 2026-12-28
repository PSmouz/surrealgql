//! The SQL type a column of a subquery or a common table expression keeps from the column it
//! selects.
//!
//! A result column read from a column that declares a SQL type is announced with that type, and a
//! `character(n)` value is padded with spaces to `n` on the wire, as PostgreSQL returns it.
//! PostgreSQL keeps the type of a column through a subquery or a common table expression that
//! selects it, so a column read through one is announced with the type too.

use crate::catalog::BinderCatalog;
use crate::declared_type::DeclaredSqlType;
use crate::dialect::DialectPolicy;
use crate::ir::{BoundExpr, BoundSelect, BoundTableSource, BoundTarget};

/// The declared type of column `column` of the relation that `query` selects, when `query` selects
/// it as a column of a table that declares one, directly or through the relations it selects from
/// in turn. An expression over a column, such as a cast or a call, keeps no declared type.
pub(crate) fn of_projected(
	query: &BoundSelect,
	column: &str,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Option<DeclaredSqlType> {
	if let Some(index) = query.targets.iter().position(|target| names(target, column)) {
		return if let BoundExpr::Column(col) = &query.targets[index].expr {
			col.declared_sql
				.as_deref()
				.filter(|_| !query.widened_by_set_operation(index, catalog, policy))
				.cloned()
		} else {
			None
		};
	}
	if !query.targets.iter().any(BoundTarget::is_unlisted_wildcard) {
		return None;
	}
	match query.from.as_ref()? {
		BoundTableSource::Table {
			schema,
			name,
			..
		} if column != "id" => catalog.column_sql_type(schema.as_deref(), name, column),
		BoundTableSource::Subquery {
			query,
			..
		}
		| BoundTableSource::LateralQuery {
			query,
			..
		} => of_projected(query, column, catalog, policy),
		BoundTableSource::Table {
			..
		}
		| BoundTableSource::Lateral {
			..
		}
		| BoundTableSource::Join {
			..
		}
		| BoundTableSource::Values => None,
	}
}

/// Whether `target` is the column `column` of the relation: a listed column of that name, or an
/// expression given that name.
fn names(target: &BoundTarget, column: &str) -> bool {
	if target.is_unlisted_wildcard() {
		return false;
	}
	match (&target.alias, &target.expr) {
		(Some(alias), _) => alias == column,
		(None, BoundExpr::Column(col)) => col.column == column,
		(None, _) => false,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
	use crate::dialect::DialectPolicy;
	use crate::{SqlTypeDialect, binder};

	fn pg_declared(text: &str) -> DeclaredSqlType {
		DeclaredSqlType::parse(SqlTypeDialect::PostgreSql, text).expect("a PostgreSQL type")
	}

	fn catalog() -> MemoryCatalog {
		let mut catalog = MemoryCatalog::new()
			.with_sql_type("p", "c", pg_declared("char(5)"))
			.with_sql_type("p", "v", pg_declared("varchar(5)"));
		catalog.add_table(
			TableSchema::new(
				"p",
				vec![
					ColumnInfo::new("id", 0),
					ColumnInfo::new("c", 1).with_declared(pg_declared("char(5)")),
					ColumnInfo::new("v", 2).with_declared(pg_declared("varchar(5)")),
				],
			)
			.with_schema("public"),
		);
		catalog
	}

	/// The declared type each result column of the PostgreSQL query `sql` is described with.
	fn described(sql: &str) -> Vec<Option<String>> {
		let catalog = catalog();
		let stmts = surrealdb_pgsql::parse_statements(sql).expect("parses");
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected a SELECT");
		};
		let policy = DialectPolicy::postgres();
		let bound = binder::pgsql::bind_select(select, &catalog, &policy, None).expect("binds");
		bound
			.describe(&catalog, &policy)
			.columns
			.into_iter()
			.map(|column| column.declared.map(|declared| declared.canonical_text()))
			.collect()
	}

	fn some(text: &str) -> Option<String> {
		Some(text.to_owned())
	}

	#[test]
	fn a_column_read_through_a_subquery_keeps_its_declared_type() {
		assert_eq!(described("SELECT c, v FROM p"), vec![some("char(5)"), some("varchar(5)")]);
		assert_eq!(
			described("SELECT c, v FROM (SELECT c, v FROM p) AS s"),
			vec![some("char(5)"), some("varchar(5)")]
		);
		assert_eq!(
			described("SELECT s.c FROM (SELECT c FROM (SELECT c FROM p) AS i) AS s"),
			vec![some("char(5)")]
		);
		assert_eq!(
			described("WITH w AS (SELECT c AS renamed FROM p) SELECT renamed FROM w"),
			vec![some("char(5)")]
		);
	}

	#[test]
	fn a_column_of_a_selected_star_keeps_its_declared_type() {
		assert_eq!(described("SELECT c FROM (SELECT * FROM p) AS s"), vec![some("char(5)")]);
		assert_eq!(
			described("SELECT c FROM (SELECT * FROM (SELECT * FROM p) AS i) AS s"),
			vec![some("char(5)")]
		);
	}

	/// The tables `p` of the catalog above, and `w`, whose columns are an `integer`, a `bigint` and
	/// a `numeric(10,2)`.
	fn numbers_catalog() -> MemoryCatalog {
		let mut catalog = catalog();
		catalog.add_table(
			TableSchema::new(
				"w",
				vec![
					ColumnInfo::new("id", 0),
					ColumnInfo::new("a", 1).with_type("int4").with_declared(pg_declared("integer")),
					ColumnInfo::new("b", 2).with_type("int8").with_declared(pg_declared("bigint")),
					ColumnInfo::new("d", 3)
						.with_type("numeric")
						.with_declared(pg_declared("numeric(10,2)")),
				],
			)
			.with_schema("public"),
		);
		catalog
			.with_sql_type("w", "a", pg_declared("integer"))
			.with_sql_type("w", "b", pg_declared("bigint"))
			.with_sql_type("w", "d", pg_declared("numeric(10,2)"))
	}

	/// The declared type each result column of the PostgreSQL query `sql` is described with, over
	/// `numbers_catalog`.
	fn described_numbers(sql: &str) -> Vec<Option<String>> {
		let catalog = numbers_catalog();
		let stmts = surrealdb_pgsql::parse_statements(sql).expect("parses");
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected a SELECT");
		};
		let policy = DialectPolicy::postgres();
		let bound = binder::pgsql::bind_select(select, &catalog, &policy, None).expect("binds");
		bound
			.describe(&catalog, &policy)
			.columns
			.into_iter()
			.map(|column| column.declared.map(|declared| declared.canonical_text()))
			.collect()
	}

	#[test]
	fn a_column_of_a_set_operation_keeps_the_declared_type_of_its_first_query_when_no_query_widens_it()
	 {
		for (sql, declared) in [
			("SELECT a FROM w UNION ALL SELECT a FROM w", "integer"),
			("SELECT a FROM w INTERSECT SELECT a FROM w WHERE false", "integer"),
			("SELECT a FROM w EXCEPT ALL SELECT a FROM w EXCEPT ALL SELECT a FROM w", "integer"),
			("SELECT a FROM w UNION ALL SELECT NULL", "integer"),
			// The first query already has the widest type of the queries.
			("SELECT b FROM w UNION ALL SELECT a FROM w", "bigint"),
			("SELECT d FROM w INTERSECT ALL SELECT a FROM w", "numeric(10,2)"),
			// Two types that convert to each other are the type of the first query.
			("SELECT v FROM p EXCEPT ALL SELECT c FROM p", "varchar(5)"),
			("SELECT s.a FROM (SELECT a FROM w EXCEPT SELECT a FROM w) AS s", "integer"),
		] {
			assert_eq!(described_numbers(sql), vec![some(declared)], "{sql}");
		}
	}

	#[test]
	fn a_column_of_a_set_operation_has_no_declared_type_when_a_later_query_widens_it() {
		for sql in [
			"SELECT a FROM w UNION ALL SELECT b FROM w",
			"SELECT a FROM w INTERSECT SELECT d FROM w",
			"SELECT a FROM w EXCEPT ALL SELECT a FROM w EXCEPT ALL SELECT b FROM w",
			"SELECT a FROM w UNION ALL SELECT 2147483648",
			"SELECT s.a FROM (SELECT a FROM w UNION ALL SELECT b FROM w) AS s",
			"WITH c AS (SELECT a FROM w INTERSECT ALL SELECT b FROM w) SELECT a FROM c",
		] {
			assert_eq!(described_numbers(sql), vec![None], "{sql}");
		}
	}

	#[test]
	fn an_expression_over_a_column_keeps_no_declared_type() {
		assert_eq!(
			described(
				"SELECT x, y, z FROM (SELECT c || 'x' AS x, coalesce(c, 'q') AS y, CAST(c AS text) AS z FROM p) AS s"
			),
			vec![None, None, None]
		);
		assert_eq!(described("SELECT x FROM (SELECT 'a' AS x) AS s"), vec![None]);
	}
}
