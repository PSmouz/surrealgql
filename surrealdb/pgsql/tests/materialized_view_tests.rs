//! `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW` and `DROP MATERIALIZED VIEW`: what the
//! parser reads of each clause, what it rejects as PostgreSQL does, and that the printer's text
//! reads back as the same statement.

use surrealdb_pgsql::ast::stmt::{
	CreateViewStmt, DropObjectType, RefreshMaterializedViewStmt, Statement,
};
use surrealdb_pgsql::{ToPgSql, parse_statement};

fn assert_stmt_roundtrip(sql: &str) {
	let mut ast1 =
		parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse statement '{sql}': {e}"));
	let printed1 = ast1.to_pgsql_string();
	let mut ast2 = parse_statement(&printed1).unwrap_or_else(|e| {
		panic!("failed to reparse printed stmt '{printed1}' (original: '{sql}'): {e}")
	});
	let printed2 = ast2.to_pgsql_string();
	assert_eq!(printed1, printed2, "idempotent printing failed for statement: {sql}");
	ast1.normalize_spans();
	ast2.normalize_spans();
	assert_eq!(ast1, ast2, "AST round-trip equality failed for statement: {sql}");
}

fn create(sql: &str) -> CreateViewStmt {
	let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	let Statement::CreateView(view) = stmt else {
		panic!("expected CreateView for '{sql}'");
	};
	*view
}

fn refresh(sql: &str) -> RefreshMaterializedViewStmt {
	let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	let Statement::RefreshMaterializedView(refresh) = stmt else {
		panic!("expected RefreshMaterializedView for '{sql}'");
	};
	*refresh
}

#[test]
fn a_materialized_view_is_a_view_with_the_clauses_only_it_takes() {
	let plain = create("CREATE VIEW v AS SELECT id FROM t");
	assert!(plain.materialized.is_none());

	let view = create("CREATE MATERIALIZED VIEW v AS SELECT id FROM t WHERE id > 1");
	let clauses = view.materialized.as_ref().expect("a materialized view");
	assert!(!view.or_replace && !view.temporary && !view.recursive);
	assert!(!clauses.if_not_exists);
	assert_eq!(clauses.access_method, None);
	assert!(clauses.options.is_empty());
	assert_eq!(clauses.tablespace, None);
	assert_eq!(clauses.with_data, None);
	assert_eq!(view.name.parts, ["v"]);
	assert_stmt_roundtrip("CREATE MATERIALIZED VIEW v AS SELECT id FROM t WHERE id > 1");
}

#[test]
fn every_clause_of_create_materialized_view_is_read() {
	let sql = "CREATE MATERIALIZED VIEW IF NOT EXISTS s.v (a, b) USING heap WITH (fillfactor = 70, \
	           autovacuum_enabled = false) TABLESPACE pg_default AS SELECT id, name FROM s.t WITH NO \
	           DATA";
	let view = create(sql);
	let clauses = view.materialized.as_ref().expect("a materialized view");
	assert!(clauses.if_not_exists);
	assert_eq!(view.name.parts, ["s", "v"]);
	assert_eq!(view.columns, ["a", "b"]);
	assert_eq!(clauses.access_method.as_deref(), Some("heap"));
	let options: Vec<_> = clauses.options.iter().map(|option| option.name.as_str()).collect();
	assert_eq!(options, ["fillfactor", "autovacuum_enabled"]);
	assert_eq!(clauses.tablespace.as_deref(), Some("pg_default"));
	assert_eq!(clauses.with_data, Some(false));
	assert_stmt_roundtrip(sql);
}

#[test]
fn with_data_and_with_no_data_are_told_apart_from_neither() {
	for (sql, expected) in [
		("CREATE MATERIALIZED VIEW v AS SELECT 1", None),
		("CREATE MATERIALIZED VIEW v AS SELECT 1 WITH DATA", Some(true)),
		("CREATE MATERIALIZED VIEW v AS SELECT 1 WITH NO DATA", Some(false)),
	] {
		let view = create(sql);
		assert_eq!(view.materialized.expect("a materialized view").with_data, expected, "{sql}");
		assert_stmt_roundtrip(sql);
	}
}

#[test]
fn the_form_drizzle_kit_writes_is_read() {
	let sql = r#"CREATE MATERIALIZED VIEW "public"."view" USING "heap" AS (select distinct "id" from "test") WITH NO DATA;"#;
	let view = create(sql);
	let clauses = view.materialized.as_ref().expect("a materialized view");
	assert_eq!(view.name.parts, ["public", "view"]);
	assert_eq!(clauses.access_method.as_deref(), Some("heap"));
	assert_eq!(clauses.with_data, Some(false));
	assert_stmt_roundtrip(sql);
}

#[test]
fn a_materialized_view_takes_neither_or_replace_nor_temporary_nor_recursive() {
	for sql in [
		"CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT 1",
		"CREATE TEMP MATERIALIZED VIEW v AS SELECT 1",
		"CREATE TEMPORARY MATERIALIZED VIEW v AS SELECT 1",
		"CREATE RECURSIVE MATERIALIZED VIEW v AS SELECT 1",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn a_materialized_view_needs_its_query() {
	for sql in [
		"CREATE MATERIALIZED VIEW v",
		"CREATE MATERIALIZED v AS SELECT 1",
		"CREATE MATERIALIZED VIEW AS SELECT 1",
		"CREATE MATERIALIZED VIEW v AS SELECT 1 WITH",
		"CREATE MATERIALIZED VIEW v AS SELECT 1 WITH NO",
		"CREATE MATERIALIZED VIEW v AS SELECT 1 WITH ROWS",
		"CREATE MATERIALIZED VIEW IF EXISTS v AS SELECT 1",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn refresh_materialized_view_reads_its_name_and_its_options() {
	let plain = refresh("REFRESH MATERIALIZED VIEW v");
	assert!(!plain.concurrently);
	assert_eq!(plain.name.parts, ["v"]);
	assert_eq!(plain.with_data, None);
	assert_stmt_roundtrip("REFRESH MATERIALIZED VIEW v");

	let full = refresh("REFRESH MATERIALIZED VIEW CONCURRENTLY s.v WITH NO DATA");
	assert!(full.concurrently);
	assert_eq!(full.name.parts, ["s", "v"]);
	assert_eq!(full.with_data, Some(false));
	assert_stmt_roundtrip("REFRESH MATERIALIZED VIEW CONCURRENTLY s.v WITH NO DATA");

	assert_eq!(refresh("REFRESH MATERIALIZED VIEW \"V\" WITH DATA").with_data, Some(true));
	assert_stmt_roundtrip("REFRESH MATERIALIZED VIEW \"V\" WITH DATA");
}

#[test]
fn refresh_materialized_view_takes_exactly_one_name() {
	for sql in [
		"REFRESH MATERIALIZED VIEW",
		"REFRESH MATERIALIZED VIEW a, b",
		"REFRESH VIEW v",
		"REFRESH v",
		"REFRESH MATERIALIZED VIEW v NO DATA",
		"REFRESH MATERIALIZED VIEW v WITH",
		"REFRESH MATERIALIZED VIEW v WITH NO",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn drop_materialized_view_is_a_drop_of_its_own_kind() {
	let sql = "DROP MATERIALIZED VIEW IF EXISTS a, s.b CASCADE";
	let Statement::Drop(drop) = parse_statement(sql).expect("parse drop materialized view") else {
		panic!("expected Drop");
	};
	assert_eq!(drop.object_type, DropObjectType::MaterializedView);
	assert!(drop.if_exists);
	assert!(drop.cascade);
	assert_eq!(drop.names.len(), 2);
	assert_stmt_roundtrip(sql);
	assert_stmt_roundtrip("DROP MATERIALIZED VIEW v");

	let Statement::Drop(drop) =
		parse_statement("DROP MATERIALIZED VIEW v RESTRICT").expect("parse")
	else {
		panic!("expected Drop");
	};
	assert!(!drop.cascade);
	assert!(parse_statement("DROP MATERIALIZED v").is_err());
}
