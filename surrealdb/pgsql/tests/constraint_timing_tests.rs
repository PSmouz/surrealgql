//! `[NOT] DEFERRABLE [INITIALLY {IMMEDIATE | DEFERRED}]` on a key, a foreign key and an exclusion
//! constraint: which constraints take it (a column constraint, a table constraint of `CREATE
//! TABLE`, `ALTER TABLE ... ADD CONSTRAINT`), the timing it reads as, what it rejects as
//! PostgreSQL does, and that the printer's text reads back as the same statement.

use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, ColumnConstraint, ConstraintTiming, CreateTableStmt, Statement,
	TableConstraint,
};
use surrealdb_pgsql::{ToPgSql, parse_statement};

const IMMEDIATE: ConstraintTiming = ConstraintTiming {
	deferrable: false,
	initially_deferred: false,
};
const DEFERRABLE: ConstraintTiming = ConstraintTiming {
	deferrable: true,
	initially_deferred: false,
};
const DEFERRED: ConstraintTiming = ConstraintTiming {
	deferrable: true,
	initially_deferred: true,
};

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

/// The timing of the foreign key that follows `REFERENCES t (id)` in a table constraint.
fn foreign_key_timing(attributes: &str) -> ConstraintTiming {
	let sql = format!(
		"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id){}{attributes})",
		if attributes.is_empty() {
			""
		} else {
			" "
		}
	);
	let create = create_table(&sql);
	let TableConstraint::ForeignKey {
		timing,
		..
	} = &create.constraints[0]
	else {
		panic!("expected a foreign key for '{sql}'");
	};
	*timing
}

fn refusal(sql: &str) -> String {
	parse_statement(sql).expect_err(&format!("'{sql}' is refused")).to_string()
}

#[test]
fn a_constraint_is_not_deferrable_unless_it_says_it_is() {
	assert_eq!(foreign_key_timing(""), IMMEDIATE);
	assert_eq!(foreign_key_timing("NOT DEFERRABLE"), IMMEDIATE);
	assert_eq!(foreign_key_timing("INITIALLY IMMEDIATE"), IMMEDIATE);
	assert_eq!(foreign_key_timing("NOT DEFERRABLE INITIALLY IMMEDIATE"), IMMEDIATE);
	assert_eq!(foreign_key_timing("DEFERRABLE"), DEFERRABLE);
	assert_eq!(foreign_key_timing("DEFERRABLE INITIALLY IMMEDIATE"), DEFERRABLE);
	assert_eq!(foreign_key_timing("DEFERRABLE INITIALLY DEFERRED"), DEFERRED);
}

#[test]
fn initially_deferred_alone_makes_the_constraint_deferrable() {
	assert_eq!(foreign_key_timing("INITIALLY DEFERRED"), DEFERRED);
}

#[test]
fn the_attributes_may_come_in_either_order_and_be_stated_twice() {
	assert_eq!(foreign_key_timing("INITIALLY IMMEDIATE DEFERRABLE"), DEFERRABLE);
	assert_eq!(foreign_key_timing("INITIALLY DEFERRED DEFERRABLE"), DEFERRED);
	assert_eq!(foreign_key_timing("DEFERRABLE DEFERRABLE"), DEFERRABLE);
	assert_eq!(foreign_key_timing("NOT DEFERRABLE NOT DEFERRABLE"), IMMEDIATE);
	assert_eq!(foreign_key_timing("INITIALLY DEFERRED INITIALLY DEFERRED"), DEFERRED);
}

#[test]
fn contradictory_attributes_are_refused_as_postgresql_refuses_them() {
	for attributes in [
		"DEFERRABLE NOT DEFERRABLE",
		"NOT DEFERRABLE DEFERRABLE",
		"INITIALLY DEFERRED INITIALLY IMMEDIATE",
		"INITIALLY IMMEDIATE INITIALLY DEFERRED",
	] {
		let message = refusal(&format!(
			"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) {attributes})"
		));
		assert!(message.contains("conflicting constraint properties"), "{attributes}: {message}");
	}
	for attributes in ["NOT DEFERRABLE INITIALLY DEFERRED", "INITIALLY DEFERRED NOT DEFERRABLE"] {
		let message = refusal(&format!(
			"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) {attributes})"
		));
		assert!(
			message.contains("INITIALLY DEFERRED must be DEFERRABLE"),
			"{attributes}: {message}"
		);
	}
	refusal("CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) INITIALLY)");
	refusal("CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) INITIALLY LATER)");
}

#[test]
fn the_attributes_follow_the_referential_actions() {
	let create = create_table(
		"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) ON UPDATE CASCADE ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED)",
	);
	let TableConstraint::ForeignKey {
		timing,
		..
	} = &create.constraints[0]
	else {
		panic!("expected a foreign key");
	};
	assert_eq!(*timing, DEFERRED);
	// An action after the attributes is not part of the grammar.
	refusal(
		"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) DEFERRABLE ON DELETE CASCADE)",
	);
}

#[test]
fn a_key_and_an_exclusion_constraint_take_the_attributes_too() {
	let create = create_table(
		"CREATE TABLE t (a int, b int, UNIQUE (a) DEFERRABLE, PRIMARY KEY (b) DEFERRABLE INITIALLY DEFERRED, EXCLUDE USING gist (b WITH =) INITIALLY DEFERRED)",
	);
	let timings: Vec<ConstraintTiming> = create
		.constraints
		.iter()
		.map(|constraint| {
			let (TableConstraint::Unique {
				timing,
				..
			}
			| TableConstraint::PrimaryKey {
				timing,
				..
			}
			| TableConstraint::Exclude {
				timing,
				..
			}) = constraint
			else {
				panic!("unexpected {constraint:?}");
			};
			*timing
		})
		.collect();
	// The exclusion constraint is listed first, as the parser keeps the order the elements were
	// declared in.
	assert_eq!(timings.len(), 3);
	assert!(timings.contains(&DEFERRABLE));
	assert_eq!(timings.iter().filter(|timing| **timing == DEFERRED).count(), 2);
}

#[test]
fn a_column_constraint_takes_the_attributes() {
	let create = create_table(
		"CREATE TABLE c (id int PRIMARY KEY NOT DEFERRABLE, p int REFERENCES t (id) DEFERRABLE INITIALLY IMMEDIATE, q int UNIQUE INITIALLY DEFERRED, r int NOT NULL)",
	);
	let timing_of = |column: usize| {
		create.columns[column].constraints.iter().find_map(|constraint| match constraint {
			ColumnConstraint::PrimaryKey {
				timing,
				..
			}
			| ColumnConstraint::Unique {
				timing,
				..
			}
			| ColumnConstraint::References {
				timing,
				..
			} => Some(*timing),
			ColumnConstraint::NotNull
			| ColumnConstraint::Null
			| ColumnConstraint::Default(_)
			| ColumnConstraint::Check {
				..
			}
			| ColumnConstraint::Identity {
				..
			}
			| ColumnConstraint::Generated {
				..
			}
			| ColumnConstraint::Collate(_)
			| ColumnConstraint::Unsupported {
				..
			} => None,
		})
	};
	assert_eq!(timing_of(0), Some(IMMEDIATE));
	assert_eq!(timing_of(1), Some(DEFERRABLE));
	assert_eq!(timing_of(2), Some(DEFERRED));
	assert_eq!(timing_of(3), None);
}

#[test]
fn an_attribute_that_follows_no_constraint_that_takes_one_is_refused() {
	for declaration in
		["r int NOT NULL DEFERRABLE", "r int DEFAULT 1 DEFERRABLE", "r int DEFERRABLE"]
	{
		refusal(&format!("CREATE TABLE c ({declaration})"));
	}
}

#[test]
fn a_check_cannot_be_deferrable() {
	for sql in [
		"CREATE TABLE c (a int, CHECK (a > 0) DEFERRABLE)",
		"CREATE TABLE c (a int, CONSTRAINT k CHECK (a > 0) DEFERRABLE INITIALLY IMMEDIATE)",
		"CREATE TABLE c (a int, CHECK (a > 0) INITIALLY DEFERRED)",
		"CREATE TABLE c (a int CHECK (a > 0) DEFERRABLE)",
		"ALTER TABLE c ADD CONSTRAINT k CHECK (a > 0) DEFERRABLE",
	] {
		let message = refusal(sql);
		assert!(
			message.contains("CHECK constraints cannot be marked DEFERRABLE"),
			"{sql}: {message}"
		);
	}
	// Stating what a check is changes nothing.
	for sql in [
		"CREATE TABLE c (a int, CHECK (a > 0) NOT DEFERRABLE)",
		"CREATE TABLE c (a int, CHECK (a > 0) INITIALLY IMMEDIATE)",
		"CREATE TABLE c (a int CHECK (a > 0) NOT DEFERRABLE INITIALLY IMMEDIATE)",
		"ALTER TABLE c ADD CONSTRAINT k CHECK (a > 0) NOT DEFERRABLE",
	] {
		parse_statement(sql).unwrap_or_else(|e| panic!("'{sql}': {e}"));
	}
}

#[test]
fn alter_table_add_constraint_takes_the_attributes() {
	let stmt = parse_statement(
		"ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES t (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED, ADD CONSTRAINT u UNIQUE (a) DEFERRABLE, ADD PRIMARY KEY (b) NOT DEFERRABLE",
	)
	.expect("parse");
	let Statement::AlterTable(alter) = stmt else {
		panic!("expected AlterTable");
	};
	let timings: Vec<ConstraintTiming> = alter
		.actions
		.iter()
		.map(|action| {
			let AlterTableAction::AddConstraint(
				TableConstraint::ForeignKey {
					timing,
					..
				}
				| TableConstraint::Unique {
					timing,
					..
				}
				| TableConstraint::PrimaryKey {
					timing,
					..
				},
			) = action
			else {
				panic!("unexpected {action:?}");
			};
			*timing
		})
		.collect();
	assert_eq!(timings, [DEFERRED, DEFERRABLE, IMMEDIATE]);
}

#[test]
fn an_exclusion_constraint_added_by_alter_table_takes_the_attributes() {
	let stmt = parse_statement(
		"ALTER TABLE c ADD CONSTRAINT x EXCLUDE USING gist (a WITH =) DEFERRABLE INITIALLY IMMEDIATE",
	)
	.expect("parse");
	let Statement::AlterTable(alter) = stmt else {
		panic!("expected AlterTable");
	};
	let [
		AlterTableAction::AddConstraint(TableConstraint::Exclude {
			timing,
			..
		}),
	] = alter.actions.as_slice()
	else {
		panic!("expected an exclusion constraint, got {:?}", alter.actions);
	};
	assert_eq!(*timing, DEFERRABLE);
}

#[test]
fn the_printed_column_attributes_read_back_as_the_same_text() {
	// The type of a column keeps the span it had in the text it was read from, which the printer
	// moves, so the text is compared and not the tree.
	let sql = "CREATE TABLE c (id int PRIMARY KEY DEFERRABLE, p int REFERENCES t (id) DEFERRABLE INITIALLY DEFERRED, q int UNIQUE DEFERRABLE)";
	let printed = parse_statement(sql).expect("parse").to_pgsql_string();
	assert_eq!(
		printed,
		"CREATE TABLE c (id int PRIMARY KEY DEFERRABLE, p int REFERENCES t(id) DEFERRABLE INITIALLY DEFERRED, q int UNIQUE DEFERRABLE)"
	);
	assert_eq!(parse_statement(&printed).expect("reparse").to_pgsql_string(), printed);

	// The same holds for a foreign key that `ALTER TABLE` adds, whose constraint name the printer
	// does not write.
	let sql = "ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES t (id) DEFERRABLE INITIALLY DEFERRED";
	let printed = parse_statement(sql).expect("parse").to_pgsql_string();
	assert!(printed.ends_with("DEFERRABLE INITIALLY DEFERRED"), "{printed}");
	assert_eq!(parse_statement(&printed).expect("reparse").to_pgsql_string(), printed);
}

#[test]
fn the_printed_attributes_read_back_as_the_same_statement() {
	for sql in [
		"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED)",
		"CREATE TABLE c (p int, FOREIGN KEY (p) REFERENCES t (id) DEFERRABLE)",
		"CREATE TABLE c (p int, UNIQUE (p) DEFERRABLE INITIALLY DEFERRED, PRIMARY KEY (p) DEFERRABLE)",
		"CREATE TABLE c (p int, EXCLUDE USING gist (p WITH =) DEFERRABLE INITIALLY DEFERRED)",
		"ALTER TABLE c ADD CONSTRAINT u UNIQUE (a) DEFERRABLE",
	] {
		assert_stmt_roundtrip(sql);
	}
}
