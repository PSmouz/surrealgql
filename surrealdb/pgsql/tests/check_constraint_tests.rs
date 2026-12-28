//! `CHECK` constraints: where the parser reads one (a column constraint, a table constraint of
//! `CREATE TABLE`, `ALTER TABLE ... ADD`), what name it keeps, what it rejects as PostgreSQL does,
//! and that the printer's text reads back as the same statement.

use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, ColumnConstraint, CreateTableStmt, Statement, TableConstraint,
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

/// The name of a table `CHECK` and the text of its condition, as the printer words it.
fn table_check(constraint: &TableConstraint) -> (Option<&str>, String) {
	let TableConstraint::Check {
		name,
		expr,
	} = constraint
	else {
		panic!("expected a CHECK constraint, got {constraint:?}");
	};
	(name.as_deref(), expr.to_pgsql_string())
}

#[test]
fn a_table_check_keeps_its_name_and_condition() {
	let create = create_table(
		r#"CREATE TABLE post (id integer, version integer, CONSTRAINT "CHK_a" CHECK ("version" < 999), CHECK (id > 0 AND version <> 5))"#,
	);
	assert_eq!(create.columns.len(), 2);
	assert_eq!(create.constraints.len(), 2);
	assert_eq!(table_check(&create.constraints[0]), (Some("CHK_a"), "version < 999".to_owned()));
	assert_eq!(table_check(&create.constraints[1]), (None, "id > 0 AND version <> 5".to_owned()));
	assert_stmt_roundtrip(
		r#"CREATE TABLE post (id integer, version integer, CONSTRAINT "CHK_a" CHECK ("version" < 999), CHECK (id > 0 AND version <> 5))"#,
	);
}

#[test]
fn a_table_check_may_sit_among_the_columns_and_the_other_constraints() {
	let create = create_table(
		"CREATE TABLE t (a integer, CHECK (a > 0), b integer, UNIQUE (a, b), CONSTRAINT c CHECK (b > a), PRIMARY KEY (a))",
	);
	assert_eq!(create.columns.len(), 2);
	assert_eq!(create.constraints.len(), 4);
	assert!(matches!(create.constraints[0], TableConstraint::Check { .. }));
	assert!(matches!(create.constraints[1], TableConstraint::Unique { .. }));
	assert!(matches!(create.constraints[2], TableConstraint::Check { .. }));
	assert!(matches!(create.constraints[3], TableConstraint::PrimaryKey { .. }));
	// The printer lists the columns before the constraints, so the type spans move and only the
	// text is compared.
	let printed = parse_statement(
		"CREATE TABLE t (a integer, CHECK (a > 0), b integer, UNIQUE (a, b), CONSTRAINT c CHECK (b > a), PRIMARY KEY (a))",
	)
	.expect("parse")
	.to_pgsql_string();
	assert_eq!(
		printed,
		"CREATE TABLE t (a integer, b integer, CHECK (a > 0), UNIQUE (a, b), CONSTRAINT c CHECK (b > a), PRIMARY KEY (a))"
	);
	assert_stmt_roundtrip(&printed);
}

#[test]
fn a_column_check_keeps_its_name_and_may_follow_other_constraints() {
	let create = create_table(
		"CREATE TABLE t (a integer NOT NULL CHECK (a > 0) DEFAULT 1, b text CONSTRAINT b_len CHECK (length(b) < 9) UNIQUE)",
	);
	assert_eq!(create.columns.len(), 2);
	let [not_null, check, default] = create.columns[0].constraints.as_slice() else {
		panic!("expected three constraints, got {:?}", create.columns[0].constraints);
	};
	assert!(matches!(not_null, ColumnConstraint::NotNull));
	let ColumnConstraint::Check {
		name,
		expr,
	} = check
	else {
		panic!("expected a CHECK, got {check:?}");
	};
	assert_eq!((name.as_deref(), expr.to_pgsql_string().as_str()), (None, "a > 0"));
	assert!(matches!(default, ColumnConstraint::Default(_)));
	let [check, unique] = create.columns[1].constraints.as_slice() else {
		panic!("expected two constraints, got {:?}", create.columns[1].constraints);
	};
	let ColumnConstraint::Check {
		name,
		expr,
	} = check
	else {
		panic!("expected a CHECK, got {check:?}");
	};
	assert_eq!(
		(name.as_deref(), expr.to_pgsql_string().as_str()),
		(Some("b_len"), "length(b) < 9")
	);
	assert!(matches!(unique, ColumnConstraint::Unique { .. }));
	assert_stmt_roundtrip(
		"CREATE TABLE t (a integer NOT NULL CHECK (a > 0) DEFAULT 1, b text CONSTRAINT b_len CHECK (length(b) < 9) UNIQUE)",
	);
}

#[test]
fn alter_table_adds_a_check_named_or_not() {
	for (sql, name, condition) in [
		(r#"ALTER TABLE t ADD CONSTRAINT "CHK_x" CHECK ("b" < 15)"#, Some("CHK_x"), "b < 15"),
		("ALTER TABLE t ADD CHECK (b < 15)", None, "b < 15"),
		(
			"ALTER TABLE t ADD CONSTRAINT c CHECK (b < 15 OR b IS NULL)",
			Some("c"),
			"b < 15 OR b IS NULL",
		),
	] {
		let stmt = parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"));
		let Statement::AlterTable(alter) = stmt else {
			panic!("expected AlterTable for '{sql}'");
		};
		let [AlterTableAction::AddConstraint(constraint)] = alter.actions.as_slice() else {
			panic!("expected one ADD CONSTRAINT for '{sql}', got {:?}", alter.actions);
		};
		assert_eq!(table_check(constraint), (name, condition.to_owned()), "{sql}");
		assert_stmt_roundtrip(sql);
	}
}

#[test]
fn alter_table_adds_a_column_with_a_check() {
	let sql = "ALTER TABLE t ADD COLUMN z integer CONSTRAINT z_big CHECK (z > 10)";
	let stmt = parse_statement(sql).expect("parse");
	let Statement::AlterTable(alter) = stmt else {
		panic!("expected AlterTable");
	};
	let [
		AlterTableAction::AddColumn {
			column,
			..
		},
	] = alter.actions.as_slice()
	else {
		panic!("expected one ADD COLUMN, got {:?}", alter.actions);
	};
	assert!(matches!(
		column.constraints.as_slice(),
		[ColumnConstraint::Check { name: Some(name), .. }] if name == "z_big"
	));
	assert_stmt_roundtrip(sql);
}

#[test]
fn drop_constraint_names_a_check_like_any_other_constraint() {
	let stmt =
		parse_statement(r#"ALTER TABLE t DROP CONSTRAINT IF EXISTS "CHK_x""#).expect("parse");
	let Statement::AlterTable(alter) = stmt else {
		panic!("expected AlterTable");
	};
	assert!(matches!(
		alter.actions.as_slice(),
		[AlterTableAction::DropConstraint { if_exists: true, name, .. }] if name == "CHK_x"
	));
}

#[test]
fn what_postgresql_rejects_is_rejected() {
	for sql in [
		// The condition is a parenthesised expression.
		"CREATE TABLE t (a integer, CHECK a > 0)",
		"CREATE TABLE t (a integer CHECK a > 0)",
		"CREATE TABLE t (a integer, CHECK ())",
		"CREATE TABLE t (a integer, CHECK)",
		"CREATE TABLE t (a integer CHECK)",
		"CREATE TABLE t (a integer, CHECK (a > 0",
		"ALTER TABLE t ADD CHECK a > 0",
		"ALTER TABLE t ADD CONSTRAINT c CHECK",
		// A name is an identifier, and CONSTRAINT needs an element after it.
		"CREATE TABLE t (a integer, CONSTRAINT CHECK (a > 0))",
		"CREATE TABLE t (a integer, CONSTRAINT c)",
		"CREATE TABLE t (a integer CONSTRAINT c)",
		"ALTER TABLE t ADD CONSTRAINT CHECK (a > 0)",
		// The constraint attributes are not read.
		"CREATE TABLE t (a integer, CHECK (a > 0) NOT VALID)",
		"CREATE TABLE t (a integer, CHECK (a > 0) NO INHERIT)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0) NOT VALID",
		// Two commas leave an element out.
		"CREATE TABLE t (a integer, , CHECK (a > 0))",
	] {
		assert!(parse_statement(sql).is_err(), "accepted: {sql}");
	}
}

#[test]
fn a_check_is_part_of_a_script() {
	let stmts = surrealdb_pgsql::parse_statements(
		"CREATE TABLE t (a integer CHECK (a > 0)); ALTER TABLE t ADD CHECK (a < 9); SELECT 1",
	)
	.expect("a script");
	assert_eq!(stmts.len(), 3);
	assert!(matches!(stmts[0], Statement::CreateTable(_)));
	assert!(matches!(stmts[1], Statement::AlterTable(_)));
}
