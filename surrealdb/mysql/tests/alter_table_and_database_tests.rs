//! The parsing of the `ALTER TABLE` forms that add an index and of the options of `CREATE
//! DATABASE`.

use surrealdb_mysql::ast::stmt::{AlterTableAction, Statement, TableConstraint};
use surrealdb_mysql::parser::parse_statement;

#[test]
fn add_index_and_add_key_are_parsed_as_an_index_and_not_read_as_a_column() {
	for sql in [
		"ALTER TABLE t ADD INDEX idx (a)",
		"ALTER TABLE t ADD KEY idx (a, b)",
		"ALTER TABLE t ADD COLUMN c INT, ADD INDEX idx (a)",
	] {
		let Statement::AlterTable(alter) = parse_statement(sql).expect(sql) else {
			panic!("expected AlterTable for {sql}");
		};
		let index = alter
			.actions
			.iter()
			.find_map(|action| {
				if let AlterTableAction::AddIndex(index) = action {
					Some(index)
				} else {
					None
				}
			})
			.unwrap_or_else(|| panic!("{sql}: no index among {:?}", alter.actions));
		assert_eq!(index.name.as_deref(), Some("idx"), "{sql}");
		assert!(
			!alter.actions.iter().any(
				|action| matches!(action, AlterTableAction::AddColumn(col) if col.name == "idx")
			),
			"{sql}: read as a column"
		);
	}
}

#[test]
fn add_unique_key_and_add_column_are_parsed() {
	let Statement::AlterTable(alter) =
		parse_statement("ALTER TABLE t ADD UNIQUE KEY u (a), ADD COLUMN index_no INT").unwrap()
	else {
		panic!("expected AlterTable");
	};
	assert!(matches!(
		&alter.actions[0],
		AlterTableAction::AddConstraint(TableConstraint::Unique { name: Some(name), .. }) if name == "u"
	));
	assert!(
		matches!(&alter.actions[1], AlterTableAction::AddColumn(col) if col.name == "index_no")
	);
}

#[test]
fn create_database_accepts_its_options_in_any_order() {
	for sql in [
		"CREATE DATABASE d",
		"CREATE DATABASE IF NOT EXISTS d",
		"CREATE DATABASE d CHARACTER SET utf8mb4",
		"CREATE DATABASE d CHARACTER SET = utf8mb4",
		"CREATE DATABASE d DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
		"CREATE DATABASE d CHARSET utf8mb4",
		"CREATE DATABASE d DEFAULT CHARSET = utf8mb4",
		"CREATE DATABASE d COLLATE utf8mb4_bin DEFAULT CHARACTER SET utf8mb4",
		"CREATE SCHEMA d DEFAULT COLLATE utf8mb4_bin",
	] {
		let Statement::CreateDatabase(db) = parse_statement(sql).expect(sql) else {
			panic!("{sql} is a CREATE DATABASE");
		};
		assert_eq!(db.name, "d", "{sql}");
		assert_eq!(db.if_not_exists, sql.contains("IF NOT EXISTS"), "{sql}");
	}
}

#[test]
fn create_database_refuses_an_option_it_does_not_know() {
	for sql in [
		"CREATE DATABASE d CHARACTER utf8mb4",
		"CREATE DATABASE d DEFAULT",
		"CREATE DATABASE d DEFAULT ENCRYPTION 'N'",
		"CREATE DATABASE d CHARSET",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}
