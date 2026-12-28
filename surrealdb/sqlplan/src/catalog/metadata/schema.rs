//! The definition of the table of the rows, and how a database whose table was defined by an
//! earlier release catches up with it.
//!
//! The block of DDL that first writes a row runs [`definitions`] ahead of its own statements, and
//! so does every later block that writes a row. The statements are idempotent, and each is one of
//!
//! - the definition of the table, `DEFINE TABLE IF NOT EXISTS`, which does nothing once the table
//!   is there, so a table keeps the definition its first block gave it;
//! - an addition (`DEFINE INDEX` or `DEFINE FIELD`, always `IF NOT EXISTS`), which a table defined
//!   by an earlier release gains the first time a release that has it writes a row;
//! - a migration, a step that changes what an addition cannot (permissions, the type of a field),
//!   guarded by the revision the marker holds, which it moves forward when it has run.
//!
//! A database converges to the newest definition at the next block that writes a row, and not
//! before: a database whose blocks write no row keeps the definition it has, and the readers of the
//! rows do not depend on any definition.
//!
//! # The revision
//!
//! A table that holds no marker is at revision 1, the revision [`define_table`] defines. Revision
//! `n + 1` is what [`MIGRATIONS`]`[n - 1]` leaves behind, so [`current_revision`] is one more than
//! the number of migrations. A guarded migration runs only while the marker is below its revision,
//! and the marker only ever moves up: a block of a release whose revision is below the marker's
//! changes nothing, so a patch line older than the one that migrated can keep writing rows. That
//! is the reason a migration must leave a table that the previous line can still write to.
//!
//! The marker is not a row. It is the document `{ kind: 'schema', revision }` under the key
//! `['schema']`, which no row of any kind has, so [`super::remove_table`] never reaches it and
//! no reader of the rows sees it. The DDL block reads `revision` itself, in SurrealQL, so the field
//! keeps that name and place in every release.

use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::permission::{Permission, Permissions};
use surrealdb_expr::expr::statements::define::{DefineKind, DefineStatement, DefineTableStatement};
use surrealdb_expr::expr::statements::{IfelseStatement, UpsertStatement};
use surrealdb_expr::expr::table_type::TableType;
use surrealdb_expr::expr::{Block, Data, Expr, Idiom, Literal, Output, Part};
use surrealdb_strand::Strand;

use super::{Datum, record_id_of, table_name};

/// A step that changes the table in a way an addition cannot, as the statements that do it. It
/// must be idempotent, and it must leave a table that the previous release can still write to.
pub type Migration = fn() -> Vec<Expr>;

/// The migrations of the table, in order. The first brings a table from revision 1 to revision 2.
pub const MIGRATIONS: &[Migration] = &[];

/// The revision of the table that a release with `migrations` leaves a database at.
pub fn current_revision(migrations: &[Migration]) -> i64 {
	1 + i64::try_from(migrations.len()).unwrap_or(i64::MAX - 1)
}

/// The definition of [`super::TABLE`] at revision 1, which does nothing when the table is there.
///
/// The table is `SCHEMALESS` and closed to every record user. It defines no field: a typed field
/// or an assertion would constrain the rows another release writes, and a definition that is
/// `IF NOT EXISTS` could never relax it.
pub fn define_table() -> Expr {
	Expr::Define(Box::new(DefineStatement::Table(DefineTableStatement {
		kind: DefineKind::IfNotExists,
		name: Expr::Table(table_name()),
		full: false,
		table_type: TableType::Normal,
		permissions: Permissions {
			select: Permission::None,
			create: Permission::None,
			update: Permission::None,
			delete: Permission::None,
		},
		..Default::default()
	})))
}

/// The definitions of the table added after revision 1, each `IF NOT EXISTS`. There is none.
fn additions() -> Vec<Expr> {
	Vec::new()
}

/// The statements a block that writes a row runs ahead of its own, for this release.
pub fn definitions() -> Vec<Expr> {
	definitions_with(additions(), MIGRATIONS)
}

/// The statements a block that writes a row runs ahead of its own, for a release with `additions`
/// and `migrations`: the definition of the table, the additions, and each migration behind a guard.
pub fn definitions_with(additions: Vec<Expr>, migrations: &[Migration]) -> Vec<Expr> {
	let mut statements = vec![define_table()];
	statements.extend(additions);
	for (at, migration) in migrations.iter().enumerate() {
		let revision = 2 + i64::try_from(at).unwrap_or(i64::MAX - 2);
		let mut steps = migration();
		steps.push(set_revision(revision));
		statements.push(Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(revision_is_below(revision), Expr::Block(Box::new(Block(steps))))],
			close: None,
		})));
	}
	statements
}

/// The record id of the marker.
fn marker_id() -> Expr {
	record_id_of(&["schema"])
}

/// `(marker.revision ?? 1) < revision`: the table has not been taken to `revision`.
fn revision_is_below(revision: i64) -> Expr {
	Expr::Binary {
		left: Box::new(Expr::Binary {
			left: Box::new(Expr::Idiom(Idiom(vec![
				Part::Start(marker_id()),
				Part::Field(Strand::from("revision")),
			]))),
			op: BinaryOperator::NullCoalescing,
			right: Box::new(Expr::Literal(Literal::Integer(1))),
		}),
		op: BinaryOperator::LessThan,
		right: Box::new(Expr::Literal(Literal::Integer(revision))),
	}
}

/// The statement that records that the table is at `revision`.
fn set_revision(revision: i64) -> Expr {
	Expr::Upsert(Box::new(UpsertStatement {
		what: vec![marker_id()],
		data: Some(Data::ContentExpression(
			Datum::object([
				("kind", Datum::Text("schema".to_owned())),
				("revision", Datum::Int(revision)),
			])
			.to_expr(),
		)),
		output: Some(Output::None),
		..Default::default()
	}))
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::*;

	#[test]
	fn the_table_of_the_rows_is_closed_to_record_users() {
		let text = define_table().to_sql();
		assert!(
			text.starts_with("DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL"),
			"{text}"
		);
		assert!(text.contains("PERMISSIONS NONE"), "{text}");
		assert!(!text.contains("SCHEMAFULL"), "{text}");
	}

	#[test]
	fn this_release_has_the_table_and_nothing_else_to_catch_a_database_up_to() {
		assert_eq!(definitions().len(), 1 + additions().len() + MIGRATIONS.len());
		assert_eq!(current_revision(MIGRATIONS), 1 + i64::try_from(MIGRATIONS.len()).unwrap_or(0));
	}

	#[test]
	fn every_addition_defines_only_what_is_not_there() {
		for addition in additions() {
			let Expr::Define(define) = &addition else {
				panic!("an addition is a definition: {}", addition.to_sql());
			};
			let kind = if let DefineStatement::Index(index) = define.as_ref() {
				&index.kind
			} else if let DefineStatement::Field(field) = define.as_ref() {
				&field.kind
			} else {
				panic!("an addition is an index or a field: {}", addition.to_sql());
			};
			assert_eq!(*kind, DefineKind::IfNotExists, "{}", addition.to_sql());
		}
	}

	fn alter() -> Vec<Expr> {
		vec![Expr::Literal(Literal::Integer(7))]
	}

	#[test]
	fn a_migration_runs_only_while_the_marker_is_below_its_revision_and_moves_the_marker_up() {
		let statements: Vec<String> =
			definitions_with(Vec::new(), &[alter, alter]).iter().map(ToSql::to_sql).collect();
		assert_eq!(
			statements[1..],
			[
				"IF ((__sql_metadata:['schema']).revision ?? 1) < 2 {\n7;\nUPSERT \
				 __sql_metadata:['schema'] CONTENT { kind: 'schema', revision: 2 } RETURN NONE;\n}"
					.to_owned(),
				"IF ((__sql_metadata:['schema']).revision ?? 1) < 3 {\n7;\nUPSERT \
				 __sql_metadata:['schema'] CONTENT { kind: 'schema', revision: 3 } RETURN NONE;\n}"
					.to_owned(),
			]
		);
		assert_eq!(current_revision(&[alter, alter]), 3);
	}
}
