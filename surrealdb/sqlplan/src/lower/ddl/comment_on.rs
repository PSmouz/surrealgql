//! `COMMENT ON TABLE`, `COMMENT ON VIEW`, `COMMENT ON MATERIALIZED VIEW` and `COMMENT ON COLUMN`.
//!
//! The text is kept in the comment of the definition it describes: the comment of the table of a
//! table, a view or a materialized view (`ALTER TABLE ... COMMENT`) and a column's (`ALTER FIELD
//! ... COMMENT`). A text that is `NULL` or empty removes the comment, as it does in PostgreSQL.
//! `obj_description`, `col_description` and `pg_description` read the comments back from the tables
//! the catalog lists. Every text is a comment as written: the SQL front end keeps nothing it reads
//! back in a comment, so no text stands for anything but itself.
//!
//! The object is checked as PostgreSQL checks it, against the relations the catalog lists:
//!
//! - a relation that is not listed is `42P01`;
//! - `TABLE` names a table, `VIEW` a view that is not materialized and `MATERIALIZED VIEW` a
//!   materialized view; any other relation is `42809`;
//! - the column of a table whose columns are all listed must be one of them, or it is `42703`.
//!
//! A catalog that lists no table (a session that may not view definitions, or a database that
//! holds none) cannot be checked against, and the statement is left to the engine, which refuses
//! a table or a column it does not have.
//!
//! What cannot be kept is refused (`0A000`) and changes nothing:
//!
//! - A column of a view or of a materialized view, whose columns are not fields that keep a
//!   comment.
//! - An index, a schema, a type, a domain or a sequence, which carry no comment.

use surrealdb_expr::expr::Expr;
use surrealdb_expr::expr::statements::AlterStatement;
use surrealdb_expr::expr::statements::alter::{AlterKind, AlterTableStatement};
use surrealdb_pgsql::ast::stmt::{CommentObjectType, CommentOnStmt};
use surrealdb_strand::TableName;

use crate::catalog::{BinderCatalog, Relation, RelationKind};
use crate::error::PlanError;
use crate::lower::foreign_key::{alter, alter_column};

/// Lower a `COMMENT ON` statement against the relations `catalog` lists.
pub(super) fn lower(
	stmt: &CommentOnStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let comment = match stmt.comment.as_deref() {
		Some(text) if !text.is_empty() => AlterKind::Set(text.to_owned()),
		Some(_) | None => AlterKind::Drop,
	};
	match stmt.object_type {
		CommentObjectType::Table
		| CommentObjectType::View
		| CommentObjectType::MaterializedView => {
			let (table, _) = relation(stmt, &stmt.name.parts, catalog)?;
			Ok(vec![Expr::Alter(Box::new(AlterStatement::Table(AlterTableStatement {
				name: Expr::Table(TableName::from(table.as_str())),
				if_exists: false,
				schemafull: AlterKind::None,
				permissions: None,
				changefeed: AlterKind::None,
				comment,
				compact: false,
				kind: None,
				inline_edges_cap: AlterKind::None,
				inline_refs_cap: AlterKind::None,
				migrate: None,
			})))])
		}
		CommentObjectType::Column => {
			let Some((column, relation_parts)) = stmt.name.parts.split_last() else {
				return Err(PlanError::UndefinedColumn(String::new()));
			};
			let (table, kind) = self::relation(stmt, relation_parts, catalog)?;
			if matches!(kind, Some(RelationKind::View | RelationKind::MaterializedView)) {
				return Err(PlanError::UnsupportedStatement(format!(
					"COMMENT ON COLUMN of a column of the view \"{table}\" is not supported: the \
					 columns of a view are not fields that keep a comment"
				)));
			}
			if let Some(listed) = super::listed_table(catalog, None, &table)
				&& listed.closed
				&& listed.find_column(column, false).is_none()
			{
				return Err(PlanError::UndefinedColumn(column.clone()));
			}
			let mut field = alter_column(&table, column);
			field.comment = comment;
			Ok(vec![alter(field)])
		}
		CommentObjectType::Index
		| CommentObjectType::Schema
		| CommentObjectType::Type
		| CommentObjectType::Domain
		| CommentObjectType::Sequence => {
			let kind = object_kind(stmt.object_type).to_ascii_lowercase();
			let name = stmt.name.parts.join(".");
			let key = crate::catalog::metadata::Key::object_comment(&kind, &name);
			match stmt.comment.as_deref() {
				Some(text) if !text.is_empty() => Ok(vec![crate::catalog::metadata::put(
					&key,
					&crate::catalog::metadata::Row::ObjectComment {
						comment: text.to_owned(),
					},
				)]),
				Some(_) | None => Ok(vec![crate::catalog::metadata::remove(&key)]),
			}
		}
	}
}

/// The name of the relation that `parts` name, with its kind when the catalog says, once it is
/// known to be a relation `stmt` may comment: the kind of relation that `TABLE`, `VIEW` or
/// `MATERIALIZED VIEW` names, or any kind for the table of a column.
fn relation(
	stmt: &CommentOnStmt,
	parts: &[String],
	catalog: &dyn BinderCatalog,
) -> Result<(String, Option<RelationKind>), PlanError> {
	let (_, table) = crate::namespace::resolve_pgsql_table_name(parts, Some(catalog))?;
	let shown = parts.last().map_or(table.as_str(), String::as_str);
	match catalog.relation(&table) {
		Relation::Absent => Err(PlanError::UndefinedTable(table)),
		Relation::Unknown => Ok((table, None)),
		Relation::Is(kind) => match named_kind(stmt.object_type) {
			Some(named) if named != kind => Err(PlanError::WrongObjectType(format!(
				"\"{shown}\" is not a {}",
				object_kind(stmt.object_type).to_lowercase()
			))),
			Some(_) | None => Ok((table, Some(kind))),
		},
	}
}

/// The kind of relation that `object_type` names, or `None` for an object that is not a relation
/// of one kind.
fn named_kind(object_type: CommentObjectType) -> Option<RelationKind> {
	match object_type {
		CommentObjectType::Table => Some(RelationKind::Table),
		CommentObjectType::View => Some(RelationKind::View),
		CommentObjectType::MaterializedView => Some(RelationKind::MaterializedView),
		CommentObjectType::Column
		| CommentObjectType::Index
		| CommentObjectType::Schema
		| CommentObjectType::Type
		| CommentObjectType::Domain
		| CommentObjectType::Sequence => None,
	}
}

/// The words that name `object_type` in the statement.
fn object_kind(object_type: CommentObjectType) -> &'static str {
	match object_type {
		CommentObjectType::Table => "TABLE",
		CommentObjectType::View => "VIEW",
		CommentObjectType::MaterializedView => "MATERIALIZED VIEW",
		CommentObjectType::Column => "COLUMN",
		CommentObjectType::Index => "INDEX",
		CommentObjectType::Schema => "SCHEMA",
		CommentObjectType::Type => "TYPE",
		CommentObjectType::Domain => "DOMAIN",
		CommentObjectType::Sequence => "SEQUENCE",
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::super::lower_pgsql_ddl_with;
	use crate::{BinderCatalog, ColumnInfo, MemoryCatalog, PlanError, TableSchema};

	fn table(name: &str, columns: &[&str]) -> TableSchema {
		TableSchema::new(
			name,
			columns
				.iter()
				.enumerate()
				.map(|(ordinal, column)| ColumnInfo::new(*column, ordinal))
				.collect(),
		)
		.with_schema("public")
	}

	/// `person`, a table of declared columns; `loose`, a table that declares only some of its
	/// columns; `pv`, a view; and `mv`, a materialized view.
	fn database() -> MemoryCatalog {
		MemoryCatalog::new().with_listed_tables(vec![
			table("person", &["id", "name"]).as_closed(),
			table("loose", &["id"]),
			table("pv", &["name"]).with_view_over(vec!["person".to_owned()]),
			table("mv", &["name"]).with_view_over(vec!["person".to_owned()]).as_materialized(),
		])
	}

	fn lowered(sql: &str, catalog: &dyn BinderCatalog) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		lower_pgsql_ddl_with(&stmt, catalog).map(|exprs| exprs.iter().map(ToSql::to_sql).collect())
	}

	fn one(sql: &str) -> String {
		let mut exprs = lowered(sql, &database()).expect(sql);
		assert_eq!(exprs.len(), 1, "{sql}");
		exprs.remove(0)
	}

	fn refusal(sql: &str) -> PlanError {
		match lowered(sql, &database()) {
			Err(err) => err,
			Ok(exprs) => panic!("{sql} lowered to {exprs:?}"),
		}
	}

	#[test]
	fn the_comment_of_a_table_or_a_view_is_the_comment_of_its_definition() {
		assert_eq!(
			one("COMMENT ON TABLE person IS 'a person'"),
			"ALTER TABLE person COMMENT 'a person'"
		);
		assert_eq!(one("COMMENT ON VIEW pv IS 'a view'"), "ALTER TABLE pv COMMENT 'a view'");
		assert_eq!(
			one("COMMENT ON MATERIALIZED VIEW mv IS 'a snapshot'"),
			"ALTER TABLE mv COMMENT 'a snapshot'"
		);
		assert_eq!(
			one("COMMENT ON MATERIALIZED VIEW public.mv IS NULL"),
			"ALTER TABLE mv DROP COMMENT"
		);
		assert_eq!(
			one("COMMENT ON TABLE public.\"person\" IS 'qualified'"),
			"ALTER TABLE person COMMENT 'qualified'"
		);
	}

	#[test]
	fn the_text_of_a_comment_is_kept_as_written() {
		assert_eq!(
			one("COMMENT ON TABLE person IS 'it''s ok'"),
			"ALTER TABLE person COMMENT \"it's ok\""
		);
		assert_eq!(
			one("COMMENT ON TABLE person IS E'two\\nlines'"),
			"ALTER TABLE person COMMENT 'two\\nlines'"
		);
		assert_eq!(
			one("COMMENT ON TABLE person IS $$a $ b$$"),
			"ALTER TABLE person COMMENT 'a $ b'"
		);
	}

	#[test]
	fn a_null_or_empty_text_removes_the_comment() {
		assert_eq!(one("COMMENT ON TABLE person IS NULL"), "ALTER TABLE person DROP COMMENT");
		assert_eq!(one("COMMENT ON TABLE person IS ''"), "ALTER TABLE person DROP COMMENT");
		assert_eq!(
			one("COMMENT ON COLUMN person.name IS NULL"),
			"ALTER FIELD name ON person DROP COMMENT"
		);
	}

	#[test]
	fn a_text_of_white_space_only_is_a_comment() {
		assert_eq!(one("COMMENT ON TABLE person IS ' '"), "ALTER TABLE person COMMENT ' '");
		assert_eq!(one("COMMENT ON TABLE person IS E'\\n'"), "ALTER TABLE person COMMENT '\\n'");
		assert_eq!(
			one("COMMENT ON COLUMN person.name IS '  '"),
			"ALTER FIELD name ON person COMMENT '  '"
		);
	}

	#[test]
	fn the_comment_of_a_column_is_the_comment_of_its_field() {
		assert_eq!(
			one("COMMENT ON COLUMN person.name IS 'the name'"),
			"ALTER FIELD name ON person COMMENT 'the name'"
		);
		assert_eq!(
			one("COMMENT ON COLUMN public.person.id IS 'the key'"),
			"ALTER FIELD id ON person COMMENT 'the key'"
		);
	}

	#[test]
	fn a_column_a_table_may_not_list_is_left_to_the_engine() {
		assert_eq!(
			one("COMMENT ON COLUMN loose.other IS 'x'"),
			"ALTER FIELD other ON loose COMMENT 'x'"
		);
		let empty = MemoryCatalog::new();
		let lowered = lowered("COMMENT ON COLUMN anything.at_all IS 'x'", &empty).expect("lowers");
		assert_eq!(lowered, ["ALTER FIELD at_all ON anything COMMENT 'x'"]);
	}

	#[test]
	fn a_relation_the_database_does_not_have_is_an_undefined_table() {
		let missing = |sql| {
			let err = refusal(sql);
			let PlanError::UndefinedTable(table) = err else {
				panic!("{sql}: {err:?}");
			};
			table
		};
		assert_eq!(missing("COMMENT ON TABLE nope IS 'x'"), "nope");
		assert_eq!(missing("COMMENT ON VIEW nope IS 'x'"), "nope");
		assert_eq!(missing("COMMENT ON MATERIALIZED VIEW nope IS 'x'"), "nope");
		assert_eq!(missing("COMMENT ON COLUMN nope.name IS 'x'"), "nope");
	}

	#[test]
	fn a_column_the_table_does_not_have_is_an_undefined_column() {
		let err = refusal("COMMENT ON COLUMN person.nope IS 'x'");
		let PlanError::UndefinedColumn(column) = err else {
			panic!("{err:?}");
		};
		assert_eq!(column, "nope");
	}

	#[test]
	fn a_relation_of_another_kind_than_the_one_named_is_the_wrong_object_type() {
		let wrong = |sql| {
			let err = refusal(sql);
			let PlanError::WrongObjectType(message) = err else {
				panic!("{sql}: {err:?}");
			};
			message
		};
		assert_eq!(wrong("COMMENT ON TABLE pv IS 'x'"), "\"pv\" is not a table");
		assert_eq!(wrong("COMMENT ON TABLE mv IS 'x'"), "\"mv\" is not a table");
		assert_eq!(wrong("COMMENT ON VIEW person IS 'x'"), "\"person\" is not a view");
		assert_eq!(wrong("COMMENT ON VIEW mv IS 'x'"), "\"mv\" is not a view");
		assert_eq!(
			wrong("COMMENT ON MATERIALIZED VIEW person IS 'x'"),
			"\"person\" is not a materialized view"
		);
		assert_eq!(
			wrong("COMMENT ON MATERIALIZED VIEW pv IS 'x'"),
			"\"pv\" is not a materialized view"
		);
	}

	#[test]
	fn what_cannot_be_kept_is_refused_as_unsupported() {
		let unsupported = |sql| {
			let err = refusal(sql);
			let PlanError::UnsupportedStatement(message) = err else {
				panic!("{sql}: {err:?}");
			};
			message
		};
		assert!(
			unsupported("COMMENT ON COLUMN pv.name IS 'x'")
				.starts_with("COMMENT ON COLUMN of a column of the view \"pv\"")
		);
		assert!(
			unsupported("COMMENT ON COLUMN mv.name IS 'x'")
				.starts_with("COMMENT ON COLUMN of a column of the view \"mv\"")
		);
	}

	#[test]
	fn non_table_object_comments_are_stored_in_metadata_rows() {
		for sql in [
			"COMMENT ON INDEX person_pkey IS 'x'",
			"COMMENT ON SCHEMA public IS 'x'",
			"COMMENT ON TYPE mood IS 'x'",
			"COMMENT ON DOMAIN pos IS 'x'",
			"COMMENT ON SEQUENCE s IS 'x'",
		] {
			let out = lowered(sql, &database()).expect(sql);
			let joined = out.join(";");
			assert!(joined.contains("UPSERT __sql_metadata:['comment'"), "{sql}: {joined}");
		}
		let clear = lowered("COMMENT ON SCHEMA public IS NULL", &database()).expect("clear");
		let joined = clear.join(";");
		assert!(
			joined.contains("DELETE __sql_metadata:['comment', 'schema', 'public']"),
			"{joined}"
		);
	}

	#[test]
	fn a_text_is_a_comment_as_written_whatever_it_looks_like() {
		for text in [
			"surrealdb",
			"surrealdb:pg",
			"surrealdb:pg-matview:2",
			"surrealdb:pg-check:1 CHECK (age > 0)",
			"surrealdb:pg-exclude:1 gist",
			"surrealdb:sql-fk:1 parent",
			"surrealdb:my-fulltext:1 ft 0",
			"SURREALDB:PG-MATVIEW:1",
			" surrealdb:pg-matview:1",
			"see surrealdb:pg-matview:1",
		] {
			for (object, name, table) in [
				("TABLE", "person", "person"),
				("VIEW", "pv", "pv"),
				("MATERIALIZED VIEW", "mv", "mv"),
			] {
				let sql = format!("COMMENT ON {object} {name} IS '{text}'");
				assert_eq!(one(&sql), format!("ALTER TABLE {table} COMMENT '{text}'"), "{sql}");
			}
			let sql = format!("COMMENT ON COLUMN person.name IS '{text}'");
			let lowered = one(&sql);
			assert!(
				lowered.starts_with("ALTER FIELD name ON person") && lowered.contains(text),
				"{sql}: {lowered}"
			);
		}
	}

	#[test]
	fn removing_the_comment_of_a_view_drops_it() {
		assert_eq!(one("COMMENT ON VIEW pv IS NULL"), "ALTER TABLE pv DROP COMMENT");
		assert_eq!(one("COMMENT ON VIEW pv IS ''"), "ALTER TABLE pv DROP COMMENT");
	}
}
