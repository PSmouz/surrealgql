//! A view over groups folds a column of a domain as the domain's base type is folded.

use surrealdb_expr::expr::{Expr, Kind};
use surrealdb_types::ToSql;

use crate::lower::ddl::{lower_pgsql_ddl_definitions_with, lower_pgsql_ddl_with};
use crate::{BinderCatalog, ColumnShape, DomainType, MemoryCatalog, PlanError, StagedCatalog};

fn domain(name: &str, base: Kind, base_type: &str) -> DomainType {
	DomainType {
		name: name.to_owned(),
		id: 1,
		base,
		base_type: base_type.to_owned(),
		not_null: false,
		default: None,
		checks: Vec::new(),
	}
}

/// A catalog where `t.p` is a column of the domain `pos` over `integer`, `t.l` one of the domain
/// `label` over `text`, and `t.u` one of `unknown`, which is no domain.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new().with_domains(vec![
		domain("pos", Kind::I32, "integer"),
		domain("label", Kind::String, "text"),
	]);
	for (column, name) in [("p", "pos"), ("l", "label"), ("u", "unknown")] {
		catalog = catalog.with_column_shape(
			"t",
			column,
			ColumnShape::new(Some(Kind::Named(name.to_owned())), None, false),
		);
	}
	catalog
}

/// The definitions `sql` lowers to against `catalog`, as SurrealQL text.
fn lowered(sql: &str, catalog: &dyn BinderCatalog) -> Result<Vec<String>, PlanError> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	lower_pgsql_ddl_definitions_with(&stmt, catalog)
		.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
}

#[test]
fn an_aggregate_over_a_column_of_a_numeric_domain_is_folded() {
	for call in ["sum", "avg", "min", "max"] {
		let sql = format!("CREATE VIEW v AS SELECT {call}(p) AS s FROM t");
		let definitions = lowered(&sql, &catalog()).expect(&sql);
		assert!(definitions.iter().any(|definition| definition.contains("(p)")), "{definitions:?}");
	}
}

#[test]
fn an_aggregate_over_a_column_of_a_domain_that_holds_other_than_numbers_is_refused() {
	for column in ["l", "u"] {
		let sql = format!("CREATE VIEW v AS SELECT sum({column}) AS s FROM t");
		let err = lowered(&sql, &catalog()).expect_err(&sql);
		assert!(err.to_string().contains("over a column that holds other than numbers"), "{err}");
	}
}

/// A domain and a table created earlier in the request are read as stored ones are.
#[test]
fn an_aggregate_over_a_column_of_a_domain_created_in_the_request_is_judged_by_its_base() {
	for (base, folded) in [("integer", true), ("text", false)] {
		let base_catalog = MemoryCatalog::new();
		let mut staged = StagedCatalog::new(&base_catalog);
		for sql in
			[&format!("CREATE DOMAIN d AS {base}"), "CREATE TABLE t (id int PRIMARY KEY, p d)"]
		{
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
			staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).expect(sql));
		}
		let result = lowered("CREATE VIEW v AS SELECT sum(p) AS s FROM t", &staged);
		assert_eq!(result.is_ok(), folded, "{base}: {result:?}");
	}
}
