//! A parameter in the frame bounds of a window, named in a `WINDOW` clause or written inline, is
//! described with the parameters of the select, whether a window function refers to it or not.

use crate::binder;
use crate::catalog::MemoryCatalog;
use crate::descriptor::{ParameterDescriptor, SqlType};
use crate::dialect::DialectPolicy;

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t", &["id", "x"]);
	catalog
}

fn described_pg(sql: &str) -> ParameterDescriptor {
	let catalog = catalog();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("{sql}: expected SELECT");
	};
	binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters(&catalog)
}

fn described_my(sql: &str) -> ParameterDescriptor {
	let catalog = catalog();
	let policy = DialectPolicy::mysql();
	let stmts = surrealdb_mysql::parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("{sql}: expected SELECT");
	};
	binder::mysql::bind_select(select, &catalog, &policy, None)
		.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
		.describe_parameters_with(&catalog, &policy)
}

#[test]
fn a_parameter_in_the_frame_of_a_window_is_described() {
	for sql in [
		"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t",
		"SELECT id, sum(x) OVER w FROM t \
		 WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW)",
		"SELECT id, sum(x) OVER w FROM t \
		 WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND $1 FOLLOWING)",
		"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW)",
		"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND $1 FOLLOWING)",
	] {
		assert_eq!(described_pg(sql).param_types.len(), 1, "{sql}");
	}
	// Each bound of the frame of a window nothing refers to, and a parameter after them.
	let described = described_pg(
		"SELECT id FROM t WHERE id = $3 \
		 WINDOW w AS (ORDER BY id ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING)",
	);
	assert_eq!(described.param_types.len(), 3);
	// A bound compared with an integer constant is typed as the comparison types it.
	let described = described_pg(
		"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN \
		 CASE WHEN $1 = 1 THEN 1 ELSE 2 END PRECEDING AND CURRENT ROW)",
	);
	assert_eq!(described.param_types, [SqlType::Int4]);
}

#[test]
fn a_mysql_parameter_in_the_frame_of_a_window_is_described() {
	for sql in [
		"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN ? PRECEDING AND CURRENT ROW) FROM t",
		"SELECT id, sum(x) OVER w FROM t \
		 WINDOW w AS (ORDER BY id ROWS BETWEEN ? PRECEDING AND CURRENT ROW)",
		"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN ? PRECEDING AND CURRENT ROW)",
	] {
		assert_eq!(described_my(sql).param_types.len(), 1, "{sql}");
	}
}
