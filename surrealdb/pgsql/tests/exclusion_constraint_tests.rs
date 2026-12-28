//! `EXCLUDE` constraints: where the parser reads one (a table constraint of `CREATE TABLE`,
//! `ALTER TABLE ... ADD`), what it keeps, what it rejects, and that the printer's text reads back
//! as the same statement.

use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, CreateTableStmt, ExclusionElement, Statement, TableConstraint,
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

fn create_table(sql: &str) -> CreateTableStmt {
	let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
	let Statement::CreateTable(create) = stmt else {
		panic!("expected CreateTable for '{sql}'");
	};
	*create
}

fn element(column: &str, operator: &str) -> ExclusionElement {
	ExclusionElement {
		column: column.to_owned(),
		operator: operator.to_owned(),
	}
}

/// The name, the method and the elements of an exclusion constraint.
fn exclusion(constraint: &TableConstraint) -> (Option<&str>, Option<&str>, &[ExclusionElement]) {
	let TableConstraint::Exclude {
		name,
		method,
		elements,
		..
	} = constraint
	else {
		panic!("expected an EXCLUDE constraint, got {constraint:?}");
	};
	(name.as_deref(), method.as_deref(), elements)
}

#[test]
fn an_exclusion_keeps_its_name_method_and_elements() {
	let sql = r#"CREATE TABLE post (id integer, name text, CONSTRAINT "XCL_1" EXCLUDE USING gist ("name" WITH =))"#;
	let create = create_table(sql);
	assert_eq!(create.constraints.len(), 1);
	assert_eq!(
		exclusion(&create.constraints[0]),
		(Some("XCL_1"), Some("gist"), [element("name", "=")].as_slice())
	);
	assert_stmt_roundtrip(sql);
}

#[test]
fn an_exclusion_may_omit_the_name_and_the_method_and_list_several_elements() {
	let create = create_table(
		"CREATE TABLE t (a integer, b integer, EXCLUDE (a WITH =), EXCLUDE USING btree (a WITH =, b WITH <>))",
	);
	assert_eq!(create.constraints.len(), 2);
	assert_eq!(exclusion(&create.constraints[0]), (None, None, [element("a", "=")].as_slice()));
	assert_eq!(
		exclusion(&create.constraints[1]),
		(None, Some("btree"), [element("a", "="), element("b", "<>")].as_slice())
	);
	assert_stmt_roundtrip("CREATE TABLE t (a integer, b integer, EXCLUDE (a WITH =))");
	assert_stmt_roundtrip(
		"CREATE TABLE t (a integer, b integer, EXCLUDE USING gist (a WITH =, b WITH &&))",
	);
}

#[test]
fn an_exclusion_may_sit_among_the_columns_and_the_other_constraints() {
	let create = create_table(
		"CREATE TABLE t (a integer, EXCLUDE (a WITH =), b integer, UNIQUE (a, b), CONSTRAINT c EXCLUDE USING gist (b WITH =), PRIMARY KEY (a))",
	);
	assert_eq!(create.columns.len(), 2);
	assert_eq!(create.constraints.len(), 4);
	assert!(matches!(create.constraints[0], TableConstraint::Exclude { .. }));
	assert!(matches!(create.constraints[1], TableConstraint::Unique { .. }));
	assert_eq!(exclusion(&create.constraints[2]).0, Some("c"));
	assert!(matches!(create.constraints[3], TableConstraint::PrimaryKey { .. }));
}

#[test]
fn alter_table_adds_an_exclusion_named_or_not() {
	for sql in [
		r#"ALTER TABLE post ADD CONSTRAINT "XCL_2" EXCLUDE USING gist ("name" WITH =)"#,
		"ALTER TABLE post ADD EXCLUDE (name WITH =)",
	] {
		let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
		let Statement::AlterTable(alter) = stmt else {
			panic!("expected AlterTable for '{sql}'");
		};
		let [AlterTableAction::AddConstraint(constraint)] = alter.actions.as_slice() else {
			panic!("expected one added constraint for '{sql}'");
		};
		assert!(matches!(constraint, TableConstraint::Exclude { .. }), "{sql}");
		assert_stmt_roundtrip(sql);
	}
}

#[test]
fn what_an_exclusion_cannot_read_is_a_parse_error() {
	for sql in [
		// An element has a column and an operator.
		"CREATE TABLE t (a integer, EXCLUDE USING gist (a))",
		"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH))",
		"CREATE TABLE t (a integer, EXCLUDE USING gist (WITH =))",
		"CREATE TABLE t (a integer, EXCLUDE USING gist ())",
		"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH =",
		"CREATE TABLE t (a integer, EXCLUDE USING (a WITH =))",
		// An expression is not a column.
		"CREATE TABLE t (a text, EXCLUDE USING gist (lower(a) WITH =))",
		// What follows the element list, other than when the constraint is checked, is not read.
		"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH =) WHERE (a > 0))",
		"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH =) DEFERRABLE NOT DEFERRABLE)",
		"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH =) INCLUDE (a))",
		// CONSTRAINT names a constraint, not a column.
		"CREATE TABLE t (a integer, CONSTRAINT EXCLUDE USING gist (a WITH =))",
	] {
		assert!(parse_statement(sql).is_err(), "{sql} parsed");
	}
}
