//! The names of the constraints of one table.
//!
//! In PostgreSQL the checks, the foreign keys and the constraints an index enforces (the primary
//! key, the `UNIQUE` constraints and the exclusions) of a table share one name space, and an index
//! holds its name against every other relation of its schema. A `CHECK` or an `EXCLUDE` that is
//! named like something the table already holds is refused, with the code and the words of the
//! object it collides with:
//!
//! - a check named like any constraint of the table is `42710`, `constraint "n" for relation "t"
//!   already exists`; named like another check of the same `CREATE TABLE` it is `42710`, `check
//!   constraint "n" already exists`. An index that enforces no constraint holds no name of a check;
//! - an exclusion named like an index of the table, whether the index enforces a constraint or not,
//!   is `42P07`, `relation "n" already exists`; named like a check or a foreign key it is `42710`,
//!   `constraint "n" for relation "t" already exists`.
//!
//! The engine keeps the events that carry the checks and the indexes that carry the exclusions
//! apart, so it refuses only two events or two indexes of one name, with words of its own. The
//! lowerings of checks and exclusions therefore claim their names here, against the names of
//! every kind, before they define anything. Only a name the statement gives can collide: a name
//! that is generated avoids those held.

use crate::catalog::TableSchema;
use crate::catalog::relations::user_constraints;
use crate::error::PlanError;

/// What holds a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Held {
	/// A check that the statement being lowered creates with its table.
	NewCheck,
	/// A check of a table that exists.
	Check,
	/// A foreign key.
	ForeignKey,
	/// An index that enforces a constraint: the primary key, a `UNIQUE` constraint or an
	/// exclusion.
	Enforcing,
	/// An index that enforces no constraint.
	Plain,
}

/// The names a table holds, and what holds each.
#[derive(Debug, Clone)]
pub(super) struct Names {
	/// The table as PostgreSQL words it in a message: its own name, without its schema.
	table: String,
	/// Whether the checks claimed are those of the `CREATE TABLE` being lowered.
	creating: bool,
	held: Vec<(String, Held)>,
}

/// The name of the table `table` in the schema `schema` as PostgreSQL words it in a message: the
/// engine spells a table outside `public` with its schema (`schema.table`).
pub(super) fn relation_name<'a>(schema: Option<&str>, table: &'a str) -> &'a str {
	match schema {
		Some(schema) if schema != "public" => {
			table.strip_prefix(schema).and_then(|rest| rest.strip_prefix('.')).unwrap_or(table)
		}
		Some(_) | None => table,
	}
}

impl Names {
	/// The names of a table that `CREATE TABLE` creates, which holds none until its checks and
	/// exclusions are claimed.
	pub(super) fn of_new_table(table: &str) -> Self {
		Self {
			table: table.to_owned(),
			creating: true,
			held: Vec::new(),
		}
	}

	/// The names of the table `listed`, which exists, called `table` in messages.
	pub(super) fn of_table(listed: &TableSchema, table: &str) -> Self {
		let mut held: Vec<(String, Held)> = user_constraints(std::slice::from_ref(listed))
			.into_iter()
			.map(|constraint| {
				let held = match constraint.kind {
					'c' => Held::Check,
					'f' => Held::ForeignKey,
					_ => Held::Enforcing,
				};
				(constraint.name, held)
			})
			.collect();
		let unlisted = listed.unlisted_indexes.iter().map(|index| &index.name);
		for name in listed.indexes.iter().map(|index| &index.name).chain(unlisted) {
			if !held.iter().any(|(held, _)| held == name) {
				held.push((name.clone(), Held::Plain));
			}
		}
		Self {
			table: table.to_owned(),
			creating: false,
			held,
		}
	}

	/// The names of the constraints, which a generated name of a check avoids.
	pub(super) fn constraints(&self) -> Vec<String> {
		self.held
			.iter()
			.filter(|(_, held)| *held != Held::Plain)
			.map(|(name, _)| name.clone())
			.collect()
	}

	/// The names of the constraints and of the indexes, which a generated name of an exclusion
	/// avoids.
	pub(super) fn all(&self) -> Vec<String> {
		self.held.iter().map(|(name, _)| name.clone()).collect()
	}

	/// Claim `name` for a check, or refuse it when a constraint of the table has it.
	pub(super) fn claim_check(&mut self, name: &str) -> Result<(), PlanError> {
		let holder = self
			.held
			.iter()
			.find(|(held, kind)| held == name && *kind != Held::Plain)
			.map(|(_, kind)| *kind);
		if let Some(holder) = holder {
			return Err(PlanError::DuplicateObject(if holder == Held::NewCheck {
				format!("check constraint \"{name}\" already exists")
			} else {
				self.constraint_exists(name)
			}));
		}
		self.held.push((
			name.to_owned(),
			if self.creating {
				Held::NewCheck
			} else {
				Held::Check
			},
		));
		Ok(())
	}

	/// Claim `name` for an exclusion, or refuse it when the table holds it as an index or as a
	/// constraint.
	pub(super) fn claim_exclusion(&mut self, name: &str) -> Result<(), PlanError> {
		match self.held.iter().find(|(held, _)| held == name).map(|(_, kind)| *kind) {
			Some(Held::Enforcing | Held::Plain) => {
				return Err(PlanError::DuplicateTable(name.to_owned()));
			}
			Some(Held::NewCheck | Held::Check | Held::ForeignKey) => {
				return Err(PlanError::DuplicateObject(self.constraint_exists(name)));
			}
			None => {}
		}
		self.held.push((name.to_owned(), Held::Enforcing));
		Ok(())
	}

	fn constraint_exists(&self, name: &str) -> String {
		format!("constraint \"{name}\" for relation \"{}\" already exists", self.table)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::checks::CheckInfo;
	use crate::catalog::{ColumnInfo, IndexInfo};

	fn refused(result: Result<(), PlanError>) -> (String, &'static str) {
		let error = result.expect_err("the name is held");
		(error.to_string(), error.pg_sqlstate())
	}

	fn table() -> TableSchema {
		TableSchema::new(
			"t",
			vec![ColumnInfo::new("id", 0), ColumnInfo::new("a", 1), ColumnInfo::new("b", 2)],
		)
		.with_schema("public")
		.with_indexes(vec![
			IndexInfo {
				name: "t_a_uniq".to_owned(),
				columns: vec!["a".to_owned()],
				unique: true,
				..Default::default()
			},
			IndexInfo {
				name: "t_b_idx".to_owned(),
				columns: vec!["b".to_owned()],
				unique: false,
				..Default::default()
			},
		])
		.with_checks(vec![CheckInfo {
			name: "t_a_check".to_owned(),
			definition: "CHECK (a > 0)".to_owned(),
			columns: vec!["a".to_owned()],
		}])
	}

	#[test]
	fn a_check_is_refused_when_any_constraint_of_the_table_has_its_name() {
		let mut names = Names::of_table(&table(), "t");
		assert_eq!(
			refused(names.claim_check("t_a_check")),
			("constraint \"t_a_check\" for relation \"t\" already exists".to_owned(), "42710")
		);
		for held in ["t_a_uniq", "t_pkey"] {
			assert_eq!(
				refused(names.claim_check(held)),
				(format!("constraint \"{held}\" for relation \"t\" already exists"), "42710"),
				"the constraint an index enforces holds the name its listing gives it"
			);
		}
		assert!(names.claim_check("fresh").is_ok());
		assert!(names.claim_check("fresh").is_err(), "a name claimed is held");
	}

	#[test]
	fn an_index_that_enforces_no_constraint_does_not_hold_the_name_of_a_check() {
		let mut names = Names::of_table(&table(), "t");
		assert!(names.claim_check("t_b_idx").is_ok());
	}

	#[test]
	fn an_exclusion_is_refused_as_a_relation_when_an_index_has_its_name() {
		let mut names = Names::of_table(&table(), "t");
		for name in ["t_a_uniq", "t_pkey", "t_b_idx"] {
			assert_eq!(
				refused(names.claim_exclusion(name)),
				(format!("relation \"{name}\" already exists"), "42P07")
			);
		}
	}

	#[test]
	fn an_exclusion_is_refused_as_a_constraint_when_a_check_has_its_name() {
		let mut names = Names::of_table(&table(), "t");
		assert_eq!(
			refused(names.claim_exclusion("t_a_check")),
			("constraint \"t_a_check\" for relation \"t\" already exists".to_owned(), "42710")
		);
	}

	#[test]
	fn the_checks_of_a_new_table_are_refused_as_checks_and_its_exclusions_by_the_kind_they_meet() {
		let mut names = Names::of_new_table("t");
		assert!(names.claim_check("c").is_ok());
		assert_eq!(
			refused(names.claim_check("c")),
			("check constraint \"c\" already exists".to_owned(), "42710")
		);
		assert_eq!(
			refused(names.claim_exclusion("c")),
			("constraint \"c\" for relation \"t\" already exists".to_owned(), "42710")
		);
		assert!(names.claim_exclusion("x").is_ok());
		assert_eq!(
			refused(names.claim_exclusion("x")),
			("relation \"x\" already exists".to_owned(), "42P07")
		);
		assert_eq!(
			refused(names.claim_check("x")),
			("constraint \"x\" for relation \"t\" already exists".to_owned(), "42710")
		);
	}

	#[test]
	fn a_generated_name_avoids_what_the_kind_of_object_it_names_collides_with() {
		let names = Names::of_table(&table(), "t");
		assert!(names.constraints().contains(&"t_a_check".to_owned()));
		assert!(names.constraints().contains(&"t_a_uniq".to_owned()));
		assert!(names.constraints().contains(&"t_pkey".to_owned()));
		assert!(!names.constraints().contains(&"t_b_idx".to_owned()));
		assert!(names.all().contains(&"t_b_idx".to_owned()));
	}

	#[test]
	fn a_table_outside_public_is_named_without_its_schema() {
		assert_eq!(relation_name(Some("shop"), "shop.orders"), "orders");
		assert_eq!(relation_name(Some("public"), "orders"), "orders");
		assert_eq!(relation_name(None, "orders"), "orders");
		assert_eq!(relation_name(Some("shop"), "orders"), "orders");
	}
}
