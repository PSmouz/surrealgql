//! SQL `DROP INDEX`.
//!
//! PostgreSQL names an index by itself, in the schema of its table. The engine removes an index
//! by its name and its table (`REMOVE INDEX name ON table`), so the lowering finds the table that
//! owns the index among the tables the catalog lists.
//!
//! The names are those of the `pg_indexes` view: a plain index and a unique index that no
//! constraint owns are named as the engine names them, and the primary key of a table is
//! `<table>_pkey`. An index the views do not list (full-text, vector, count and spatial indexes,
//! and those over a computed or nested path) is found by name too, from
//! [`TableSchema::unlisted_indexes`].
//!
//! As in PostgreSQL:
//!
//! - an index that a constraint owns (the ones [`constraint_target`] names an index for: the
//!   primary key and the `UNIQUE` constraints) is refused (`2BP01`), with or without `CASCADE` or
//!   `IF EXISTS`: the constraint is dropped by `ALTER TABLE ... DROP CONSTRAINT`;
//! - a name that is a table or a view is `42809`, with or without `IF EXISTS`;
//! - an index that does not exist is `42704`, or skipped under `IF EXISTS`, and so is an index of a
//!   schema that does not exist (`3F000`);
//! - a list of names is one request: it removes every index or none.
//!
//! A name that is the index of more than one table has no PostgreSQL counterpart (the engine
//! keeps index names per table) and is refused (`0A000`) instead of guessed.
//!
//! A catalog that lists no table describes nothing, so the index is neither found nor missing:
//! when the catalog defers its checks to the schema ([`BinderCatalog::defers_schema_checks`]) the
//! statement lowers to nothing and is lowered again once the tables are known.

use surrealdb_expr::expr::statements::remove::{RemoveIndexStatement, RemoveStatement};
use surrealdb_expr::expr::{Expr, Idiom};
use surrealdb_pgsql::ast::stmt::DropStmt as PgDropStmt;
use surrealdb_strand::TableName;

use crate::catalog::relations::{ConstraintTarget, Role, constraint_target, role};
use crate::catalog::{BinderCatalog, Relation, TableSchema};
use crate::error::PlanError;
use crate::lower::quote_ident::quote_ident_str;

/// The PostgreSQL schema of the table `table`: the part of its name before the first dot, and
/// `public` for a name with none.
fn schema_of(table: &TableSchema) -> &str {
	table.name.split_once('.').map_or("public", |(schema, _)| schema)
}

/// What the name `name` is to the table `table`.
enum Owned {
	/// The table has no index of that name.
	No,
	/// An index that a constraint of the same name owns.
	Constraint,
	/// An index that no constraint owns.
	Plain,
}

fn owned(table: &TableSchema, name: &str) -> Owned {
	// The constraints of a table are named as `pg_constraint` names them. One whose name is the
	// name of an index (or, for the primary key of a table with no index, of its record key) is the
	// owner of that index.
	if matches!(
		constraint_target(table, name),
		Some(ConstraintTarget::Index { .. } | ConstraintTarget::RecordId)
	) {
		return Owned::Constraint;
	}
	if let Some(index) = table.indexes.iter().find(|index| index.name == name) {
		return match role(table, index) {
			// The engine's name of a primary key index is not a name PostgreSQL knows.
			Role::PrimaryKey => Owned::No,
			Role::Unique => Owned::Constraint,
			Role::Plain => Owned::Plain,
		};
	}
	if table.unlisted_indexes.iter().any(|unlisted| unlisted.name == name) {
		Owned::Plain
	} else {
		Owned::No
	}
}

/// The name of `table` as PostgreSQL words it in a message: the table alone in `public`, and
/// `schema.table` elsewhere, each part quoted when `quote_ident` quotes it.
fn shown(table: &TableSchema) -> String {
	match table.name.split_once('.') {
		Some((schema, name)) => format!("{}.{}", quote_ident_str(schema), quote_ident_str(name)),
		None => quote_ident_str(&table.name),
	}
}

/// Lower `DROP INDEX` against `catalog`, one `REMOVE INDEX` for each index named.
pub(super) fn lower(
	drop: &PgDropStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let tables = catalog.constraint_tables();
	// Asked on every path, so a catalog that records what it is asked lowers the statement again
	// once it knows the tables.
	let deferred = catalog.defers_schema_checks();
	let mut exprs = Vec::new();
	for qualified in &drop.names {
		let (schema, _) =
			crate::namespace::resolve_pgsql_table_name(&qualified.parts, Some(catalog))?;
		let schema = schema.unwrap_or_else(|| "public".to_owned());
		let Some(name) = qualified.parts.last() else {
			continue;
		};
		let owners: Vec<(&TableSchema, Owned)> = tables
			.iter()
			.filter(|table| schema_of(table) == schema)
			.map(|table| (table, owned(table, name)))
			.filter(|(_, owned)| !matches!(owned, Owned::No))
			.collect();
		match owners.as_slice() {
			[] => {
				if deferred {
					continue;
				}
				let engine_name = if schema == "public" {
					name.clone()
				} else {
					format!("{schema}.{name}")
				};
				if matches!(catalog.relation(&engine_name), Relation::Is(_)) {
					return Err(PlanError::WrongObjectType(format!("\"{name}\" is not an index")));
				}
				if drop.if_exists {
					continue;
				}
				if schema != "public" && !tables.iter().any(|table| schema_of(table) == schema) {
					return Err(PlanError::WrongObjectType(format!(
						"schema \"{schema}\" does not exist"
					)));
				}
				return Err(PlanError::WrongObjectType(format!("index \"{name}\" does not exist")));
			}
			[(table, Owned::Constraint)] => {
				let name = quote_ident_str(name);
				return Err(PlanError::WrongObjectType(format!(
					"cannot drop index {name} because constraint {name} on table {} requires it",
					shown(table)
				)));
			}
			[(table, _)] => {
				exprs.push(Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
					name: Expr::Idiom(Idiom::field(name.as_str())),
					what: Expr::Table(TableName::from(table.name.as_str())),
					if_exists: drop.if_exists,
				}))));
				if table.index_meta.contains_key(name.as_str()) {
					exprs.push(crate::catalog::metadata::remove(
						&crate::catalog::metadata::Key::index_meta(&table.name, name),
					));
				}
			}
			[_, _, ..] => {
				let held: Vec<&str> = owners.iter().map(|(table, _)| table.name.as_str()).collect();
				return Err(PlanError::UnsupportedStatement(format!(
					"DROP INDEX \"{name}\": the name is an index of more than one table ({})",
					held.join(", ")
				)));
			}
		}
	}
	Ok(exprs)
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::super::ddl::lower_pgsql_ddl_definitions_with;
	use crate::catalog::{ColumnInfo, IndexInfo, MemoryCatalog, TableSchema, UnlistedIndex};
	use crate::error::PlanError;

	fn table(name: &str, columns: &[&str]) -> TableSchema {
		TableSchema::new(
			name,
			columns
				.iter()
				.enumerate()
				.map(|(ordinal, column)| ColumnInfo::new(*column, ordinal))
				.collect(),
		)
	}

	fn index(name: &str, columns: &[&str], unique: bool) -> IndexInfo {
		IndexInfo {
			name: name.to_owned(),
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
			unique,
			..Default::default()
		}
	}

	/// `post` has a primary key index, a unique constraint, a plain index, a unique index no
	/// constraint owns and a vector index; `other` has an index of the name `by_slug` too;
	/// `another-schema.comment` has a plain index; `plain` has only the record id.
	fn database() -> MemoryCatalog {
		let post = table("post", &["id", "email", "slug", "author"])
			.with_indexes(vec![
				index("post_id_pk", &["id"], true),
				index("post_email_uniq", &["email"], true),
				index("by_slug", &["slug"], false),
				index("by_author_slug", &["author", "slug"], true),
			])
			.with_unlisted_indexes(vec![UnlistedIndex::unread("post_embedding")]);
		let other =
			table("other", &["id", "slug"]).with_indexes(vec![index("by_slug", &["slug"], false)]);
		let comment = table("another-schema.comment", &["id", "text"]).with_indexes(vec![index(
			"IDX_text",
			&["text"],
			false,
		)]);
		let plain = table("plain", &["id", "n"]);
		MemoryCatalog::new().with_listed_tables(vec![post, other, comment, plain])
	}

	fn lower(catalog: &MemoryCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(surrealdb_expr::expr::Expr::to_sql).collect())
	}

	fn refusal(sql: &str) -> String {
		lower(&database(), sql).expect_err("refused").to_string()
	}

	#[test]
	fn a_plain_index_is_removed_from_the_table_that_owns_it() {
		assert_eq!(
			lower(&database(), "DROP INDEX by_author_slug").unwrap(),
			["REMOVE INDEX by_author_slug ON post"],
			"a unique index no constraint owns is a plain index"
		);
		assert_eq!(
			lower(&database(), "DROP INDEX public.\"by_author_slug\" CASCADE").unwrap(),
			["REMOVE INDEX by_author_slug ON post"]
		);
		assert_eq!(
			lower(&database(), "DROP INDEX IF EXISTS \"by_author_slug\"").unwrap(),
			["REMOVE INDEX IF EXISTS by_author_slug ON post"]
		);
		assert_eq!(
			lower(&database(), "DROP INDEX \"another-schema\".\"IDX_text\"").unwrap(),
			["REMOVE INDEX IDX_text ON `another-schema.comment`"],
			"a schema other than public names the tables whose names it prefixes"
		);
	}

	#[test]
	fn an_index_the_views_do_not_list_is_found_by_name() {
		assert_eq!(
			lower(&database(), "DROP INDEX post_embedding").unwrap(),
			["REMOVE INDEX post_embedding ON post"]
		);
	}

	#[test]
	fn the_index_of_a_constraint_is_refused_with_or_without_cascade_and_if_exists() {
		for sql in [
			"DROP INDEX post_email_uniq",
			"DROP INDEX post_email_uniq CASCADE",
			"DROP INDEX IF EXISTS post_email_uniq",
		] {
			assert_eq!(
				refusal(sql),
				"cannot drop index post_email_uniq because constraint post_email_uniq on table post requires it",
				"{sql}"
			);
		}
		assert_eq!(
			refusal("DROP INDEX post_pkey"),
			"cannot drop index post_pkey because constraint post_pkey on table post requires it",
			"the primary key is named as the views name it"
		);
		assert_eq!(
			refusal("DROP INDEX plain_pkey"),
			"cannot drop index plain_pkey because constraint plain_pkey on table plain requires it",
			"a table whose primary key is its record id"
		);
	}

	#[test]
	fn the_engines_name_of_a_primary_key_index_is_no_index() {
		assert_eq!(refusal("DROP INDEX post_id_pk"), "index \"post_id_pk\" does not exist");
	}

	#[test]
	fn a_table_is_no_index_with_or_without_if_exists() {
		for sql in ["DROP INDEX post", "DROP INDEX IF EXISTS post"] {
			assert_eq!(refusal(sql), "\"post\" is not an index", "{sql}");
		}
	}

	#[test]
	fn a_missing_index_is_an_error_or_nothing_under_if_exists() {
		assert_eq!(refusal("DROP INDEX nope"), "index \"nope\" does not exist");
		assert_eq!(lower(&database(), "DROP INDEX IF EXISTS nope").unwrap(), Vec::<String>::new());
		assert_eq!(
			refusal("DROP INDEX other_schema.by_slug"),
			"schema \"other_schema\" does not exist"
		);
		assert_eq!(
			lower(&database(), "DROP INDEX IF EXISTS other_schema.by_slug").unwrap(),
			Vec::<String>::new()
		);
		assert_eq!(
			refusal("DROP INDEX \"another-schema\".by_slug"),
			"index \"by_slug\" does not exist",
			"the index of a table of another schema is not found"
		);
	}

	#[test]
	fn a_name_that_two_tables_hold_is_refused_and_not_guessed() {
		let message = refusal("DROP INDEX by_slug");
		assert!(
			message.contains("the name is an index of more than one table (post, other)"),
			"{message}"
		);
	}

	#[test]
	fn a_list_removes_every_index_or_none() {
		assert_eq!(
			lower(&database(), "DROP INDEX by_author_slug, post_embedding").unwrap(),
			["REMOVE INDEX by_author_slug ON post", "REMOVE INDEX post_embedding ON post"]
		);
		assert_eq!(
			refusal("DROP INDEX by_author_slug, nope"),
			"index \"nope\" does not exist",
			"no statement is returned for the first name"
		);
		assert_eq!(
			lower(&database(), "DROP INDEX IF EXISTS nope, by_author_slug").unwrap(),
			["REMOVE INDEX IF EXISTS by_author_slug ON post"]
		);
	}

	#[test]
	fn the_refusals_carry_the_sqlstate_postgresql_gives_them() {
		let state = |sql: &str| lower(&database(), sql).expect_err("refused").pg_sqlstate();
		assert_eq!(state("DROP INDEX post_email_uniq"), "2BP01");
		assert_eq!(state("DROP INDEX post"), "42809");
		assert_eq!(state("DROP INDEX nope"), "42704");
		assert_eq!(state("DROP INDEX other_schema.by_slug"), "3F000");
		assert_eq!(state("DROP INDEX by_slug"), "0A000");
	}

	#[test]
	fn a_catalog_that_lists_no_table_finds_no_index() {
		let empty = MemoryCatalog::new();
		assert_eq!(
			lower(&empty, "DROP INDEX x").expect_err("refused").to_string(),
			"index \"x\" does not exist"
		);
		assert_eq!(lower(&empty, "DROP INDEX IF EXISTS x").unwrap(), Vec::<String>::new());
	}
}
