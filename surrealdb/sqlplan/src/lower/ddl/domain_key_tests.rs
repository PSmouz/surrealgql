//! A primary key added by `ALTER TABLE` over a column of a domain makes the column `NOT NULL`
//! itself, whatever the domain says of `NULL`.

use surrealdb_expr::expr::{Expr, Kind};
use surrealdb_types::ToSql;

use super::{lower_pgsql_ddl_definitions_with, lower_pgsql_ddl_with};
use crate::{BinderCatalog, ColumnAssert, ColumnShape, DomainType, MemoryCatalog, StagedCatalog};

const ADD_KEY: &str = "ALTER TABLE t ADD PRIMARY KEY (p)";

fn domain(name: &str, not_null: bool) -> DomainType {
	DomainType {
		name: name.to_owned(),
		id: 1,
		base: Kind::I32,
		base_type: "integer".to_owned(),
		not_null,
		default: None,
		checks: Vec::new(),
	}
}

/// A catalog where `t.p` is declared as `kind` with `assert`, and that holds the nullable domain
/// `maybe_int` and the `NOT NULL` domain `sure_int`.
fn catalog(kind: Kind, assert: ColumnAssert) -> MemoryCatalog {
	MemoryCatalog::new()
		.with_column_shape(
			"t",
			"p",
			ColumnShape {
				kind: Some(kind),
				assert,
				has_default: false,
				default: None,
				on_update: None,
				has_reference: false,
			},
		)
		.with_domains(vec![domain("maybe_int", false), domain("sure_int", true)])
}

/// The definitions `sql` lowers to against `catalog`, as SurrealQL text.
fn lowered(sql: &str, catalog: &dyn BinderCatalog) -> Vec<String> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	lower_pgsql_ddl_definitions_with(&stmt, catalog).expect(sql).iter().map(Expr::to_sql).collect()
}

/// Whether the definitions refuse a column that holds `NULL` and then assert `NOT NULL` on `p`.
fn makes_not_null(definitions: &[String]) -> bool {
	let guarded = definitions.iter().any(|definition| {
		definition.contains("column \"p\" of relation \"t\" contains null values")
			&& definition.contains("ALTER FIELD p ON t ASSERT")
	});
	let index = definitions.iter().any(|definition| definition.starts_with("DEFINE INDEX t_p_pk"));
	assert!(index, "the key is defined: {definitions:?}");
	guarded
}

fn named(name: &str) -> Kind {
	Kind::Named(name.to_owned())
}

#[test]
fn a_column_of_a_domain_is_made_not_null_whatever_the_domain_says() {
	for name in ["maybe_int", "sure_int"] {
		let definitions = lowered(ADD_KEY, &catalog(named(name), ColumnAssert::None));
		assert!(makes_not_null(&definitions), "{name}: {definitions:?}");
	}
}

#[test]
fn a_column_that_is_not_of_a_domain_is_made_not_null_only_when_its_type_takes_null() {
	let nullable = Kind::either(vec![Kind::None, Kind::Null, Kind::Int]);
	let definitions = lowered(ADD_KEY, &catalog(nullable, ColumnAssert::None));
	assert_eq!(
		definitions,
		[
			"{ IF array::len((SELECT VALUE id FROM t WHERE p = NONE OR p = NULL LIMIT 1)) > 0 THEN \
			 THROW 'column \"p\" of relation \"t\" contains null values' END; ALTER FIELD p ON t \
			 ASSERT $value != NONE AND $value != NULL; }",
			"DEFINE INDEX t_p_pk ON t FIELDS p UNIQUE",
		]
	);
	for kind in [Kind::Int, named("not_a_domain")] {
		let definitions = lowered(ADD_KEY, &catalog(kind.clone(), ColumnAssert::None));
		assert!(!makes_not_null(&definitions), "{kind:?}: {definitions:?}");
		assert!(
			definitions.iter().all(|definition| !definition.contains("ALTER FIELD")),
			"{kind:?}: {definitions:?}"
		);
	}
}

#[test]
fn a_column_of_a_domain_with_its_own_assertion_keeps_it() {
	for assert in [ColumnAssert::NotNull, ColumnAssert::Other] {
		let definitions = lowered(ADD_KEY, &catalog(named("maybe_int"), assert));
		assert!(!makes_not_null(&definitions), "{assert:?}: {definitions:?}");
	}
}

/// A table created in the request over a domain created in it has a column the key makes
/// `NOT NULL`, for a `NOT NULL` domain too, so that an `ALTER DOMAIN ... DROP NOT NULL` after it
/// does not let `NULL` into the key.
#[test]
fn a_column_of_a_domain_created_in_the_request_is_made_not_null() {
	for not_null in ["", " NOT NULL"] {
		let base = MemoryCatalog::new();
		let mut staged = StagedCatalog::new(&base);
		for sql in
			[&format!("CREATE DOMAIN d AS integer{not_null}"), "CREATE TABLE t (id int, p d)"]
		{
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
			staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).expect(sql));
		}
		let definitions = lowered(ADD_KEY, &staged);
		assert!(makes_not_null(&definitions), "{not_null}: {definitions:?}");
	}
}
