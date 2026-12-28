//! `COMMENT ON`: what the parser reads of each object kind and of the text, what it rejects as
//! PostgreSQL does, and that the printer's text reads back as the same statement.

use surrealdb_pgsql::ast::stmt::{CommentObjectType, CommentOnStmt, Statement};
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

fn comment(sql: &str) -> CommentOnStmt {
	let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	let Statement::CommentOn(comment) = stmt else {
		panic!("expected CommentOn for '{sql}'");
	};
	*comment
}

#[test]
fn every_object_kind_is_read_with_its_name_and_text() {
	let cases = [
		("COMMENT ON TABLE t IS 'x'", CommentObjectType::Table, vec!["t"]),
		("COMMENT ON VIEW s.v IS 'x'", CommentObjectType::View, vec!["s", "v"]),
		("COMMENT ON MATERIALIZED VIEW v IS 'x'", CommentObjectType::MaterializedView, vec!["v"]),
		("COMMENT ON COLUMN t.c IS 'x'", CommentObjectType::Column, vec!["t", "c"]),
		("COMMENT ON COLUMN s.t.c IS 'x'", CommentObjectType::Column, vec!["s", "t", "c"]),
		("COMMENT ON INDEX t_pkey IS 'x'", CommentObjectType::Index, vec!["t_pkey"]),
		("COMMENT ON SCHEMA public IS 'x'", CommentObjectType::Schema, vec!["public"]),
		("COMMENT ON TYPE mood IS 'x'", CommentObjectType::Type, vec!["mood"]),
		("COMMENT ON DOMAIN posint IS 'x'", CommentObjectType::Domain, vec!["posint"]),
		("COMMENT ON SEQUENCE t_id_seq IS 'x'", CommentObjectType::Sequence, vec!["t_id_seq"]),
	];
	for (sql, object_type, parts) in cases {
		let parsed = comment(sql);
		assert_eq!(parsed.object_type, object_type, "{sql}");
		assert_eq!(parsed.name.parts, parts, "{sql}");
		assert_eq!(parsed.comment.as_deref(), Some("x"), "{sql}");
		assert_stmt_roundtrip(sql);
	}
}

#[test]
fn a_quoted_name_keeps_its_case_and_a_keyword_may_name_a_column() {
	let parsed = comment(r#"COMMENT ON COLUMN "Company"."Name" IS 'x'"#);
	assert_eq!(parsed.name.parts, ["Company", "Name"]);
	assert_stmt_roundtrip(r#"COMMENT ON COLUMN "Company"."Name" IS 'x'"#);
	let parsed = comment("COMMENT ON COLUMN t.comment IS 'x'");
	assert_eq!(parsed.name.parts, ["t", "comment"]);
}

#[test]
fn the_text_is_a_string_constant_of_any_spelling_or_null() {
	assert_eq!(comment("COMMENT ON TABLE t IS 'it''s'").comment.as_deref(), Some("it's"));
	assert_eq!(comment(r"COMMENT ON TABLE t IS E'a\nb'").comment.as_deref(), Some("a\nb"));
	assert_eq!(comment("COMMENT ON TABLE t IS $$a'b$$").comment.as_deref(), Some("a'b"));
	assert_eq!(comment("COMMENT ON TABLE t IS $tag$a$$b$tag$").comment.as_deref(), Some("a$$b"));
	assert_eq!(comment("COMMENT ON TABLE t IS ''").comment.as_deref(), Some(""));
	assert_eq!(comment("COMMENT ON TABLE t IS NULL").comment, None);
	assert_eq!(comment("comment on table t is null").comment, None);
	assert_stmt_roundtrip("COMMENT ON TABLE t IS 'it''s'");
	assert_stmt_roundtrip("COMMENT ON TABLE t IS NULL");
	assert_stmt_roundtrip("COMMENT ON TABLE t IS ''");
}

#[test]
fn what_postgresql_rejects_is_rejected() {
	for sql in [
		"COMMENT ON TABLE t IS 1",
		"COMMENT ON TABLE t IS 'a' || 'b'",
		"COMMENT ON TABLE t IS",
		"COMMENT ON TABLE t",
		"COMMENT ON TABLE IF EXISTS t IS 'x'",
		"COMMENT ON TABLE IS 'x'",
		"COMMENT ON t IS 'x'",
		"COMMENT TABLE t IS 'x'",
		"COMMENT ON MATERIALIZED t IS 'x'",
		"COMMENT ON TABLE t IS 'x' 'y'",
		"COMMENT ON TABLE t, u IS 'x'",
		"COMMENT ON COLUMN c IS 'x'",
	] {
		assert!(parse_statement(sql).is_err(), "accepted: {sql}");
	}
}

#[test]
fn a_comment_is_a_statement_of_a_script() {
	let stmts = surrealdb_pgsql::parse_statements(
		"CREATE TABLE t (id integer); COMMENT ON COLUMN t.id IS 'key'; SELECT 1",
	)
	.expect("a script");
	assert!(matches!(stmts[1], Statement::CommentOn(_)));
	assert_eq!(stmts.len(), 3);
}
