//! `DROP TYPE` and `DROP DOMAIN` with `CASCADE`.
//!
//! PostgreSQL drops with a type what depends on it: the columns that hold it (as the type, as an
//! array of it, or through a domain over it), the indexes over those columns, the `CHECK`
//! constraints that read those columns, the views and materialized views that read those columns
//! and the views over those, and the domains over it, which take their own columns with them. The
//! statement lowers to the removal of each of those, dependents first (the views, then each table's
//! indexes, checks and columns), and then the removal of the types, a domain before the types it is
//! over. The removals run in the one transaction of the request, so the statement succeeds or fails
//! as a whole.
//!
//! A view depends on the columns its query names, and on the views it reads. PostgreSQL records
//! the columns of a `SELECT *` as they stand when the view is created, which the engine does not
//! keep: such a view reads whatever fields its table has, so it is not known whether it depends on
//! a column that is dropped, and the statement is refused.
//!
//! What the statement cannot do it refuses (`0A000`) and changes nothing:
//!
//! - A composite type with an attribute of a dropped type. PostgreSQL drops the attribute and keeps
//!   the type, which the engine has no statement for.
//! - A column called `id` that holds a dropped type. It is the key of the row, which cannot be
//!   removed.
//! - A table that loses a column and has an index whose columns the catalog cannot tell. Such an
//!   index could read a dropped column or not, and both removing it and keeping it can be wrong, so
//!   nothing changes.
//! - A view over a table that loses a column that reads the table without naming every field it
//!   reads (a `SELECT *`, an expression whose reads cannot be told): whether it depends on a
//!   dropped column cannot be told, and both removing it and keeping it can be wrong.
//!
//! The columns, their indexes and the checks that read them come from the tables the catalog
//! lists, which are the tables and views as they stand when the request starts: a table, view or
//! type that an earlier statement of the same request creates is not among them. The indexes are
//! the ones the table lists and the ones it carries apart because they have no PostgreSQL
//! counterpart (full-text, vector, spatial and count indexes, and those over a nested path), each
//! with the columns it reads. A session that may not view table definitions lists none, and the
//! statement then lowers to the removal of the types alone, which the engine refuses while a field
//! names one of them.

use std::collections::HashMap;

use surrealdb_expr::expr::statements::remove::{
	RemoveFieldStatement, RemoveIndexStatement, RemoveStatement, RemoveTableStatement,
	RemoveTypeStatement, SqlTypeObject,
};
use surrealdb_expr::expr::{Expr, Idiom};
use surrealdb_pgsql::ast::stmt::{DropObjectType, DropStmt as PgDropStmt};
use surrealdb_strand::{Strand, TableName};

use crate::catalog::{BinderCatalog, ColumnInfo, DomainType, EnumRef, RelationKind, TableSchema};
use crate::error::PlanError;
use crate::type_name::{engine_type_name, pg_type_name};

/// The kind of object `drop` removes when it is a `DROP TYPE` or a `DROP DOMAIN` with `CASCADE`.
pub(super) fn cascading_object(drop: &PgDropStmt) -> Option<SqlTypeObject> {
	if !drop.cascade {
		return None;
	}
	match drop.object_type {
		DropObjectType::Type => Some(SqlTypeObject::Type),
		DropObjectType::Domain => Some(SqlTypeObject::Domain),
		DropObjectType::Table
		| DropObjectType::View
		| DropObjectType::MaterializedView
		| DropObjectType::Index
		| DropObjectType::Schema
		| DropObjectType::Sequence => None,
	}
}

/// Whether `column` holds a value of the type `name`: the enum, an array of it, the composite
/// type or the domain.
fn holds(column: &ColumnInfo, name: &str) -> bool {
	matches!(&column.enum_held, Some(held) if held.reference == EnumRef::Named(name.to_owned()))
		|| column.domain.as_deref() == Some(name)
		|| column.composite.as_deref() == Some(name)
}

/// Whether `domain` is a domain over the type `name`, however deeply its base names it.
fn is_over(domain: &DomainType, name: &str) -> bool {
	domain.name != name && domain.base.references_type(name)
}

/// The types removed along with the types `named`, which are the types themselves and, however
/// deep, the domains over them. A domain comes before the types it is over, and the names that
/// no domain orders keep the order they are first met in.
fn removal_order(named: &[String], domains: &[DomainType]) -> Vec<String> {
	let mut pending: Vec<String> = named.to_vec();
	let mut next = 0;
	while let Some(current) = pending.get(next).cloned() {
		next += 1;
		for domain in domains {
			if is_over(domain, &current) && !pending.contains(&domain.name) {
				pending.push(domain.name.clone());
			}
		}
	}
	let mut order = Vec::with_capacity(pending.len());
	while !pending.is_empty() {
		// A type that no pending domain is over has nothing left that names it. Domains cannot
		// name one another in a cycle, so one always exists; the first is taken if one did not.
		let at = pending
			.iter()
			.position(|name| {
				!domains
					.iter()
					.any(|domain| is_over(domain, name) && pending.contains(&domain.name))
			})
			.unwrap_or(0);
		order.push(pending.remove(at));
	}
	order
}

/// The removal of the index `name` of `table`.
fn remove_index(table: &str, name: &str) -> Expr {
	Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
		name: Expr::Idiom(Idiom::field(name)),
		what: Expr::Table(TableName::from(table)),
		if_exists: false,
	})))
}

/// The removal of the view `name`, which is a table to the engine.
fn remove_view(name: &str) -> Expr {
	Expr::Remove(Box::new(RemoveStatement::Table(RemoveTableStatement {
		name: Expr::Table(TableName::from(name)),
		if_exists: false,
		expunge: false,
	})))
}

/// Whether `view` depends on a column dropped from a table it reads (`dropped` holds the columns
/// dropped from each table by the name of the table), or on a view in `removed`.
///
/// `Ok(true)` when it names a dropped column or reads a removed view, `Ok(false)` when it reads
/// neither, and an error when it reads a table that loses a column without naming all it reads,
/// so that it may depend on it.
fn depends(
	view: &TableSchema,
	dropped: &HashMap<&str, Vec<&str>>,
	removed: &[String],
) -> Result<bool, PlanError> {
	if view.view_over.iter().any(|source| removed.contains(source)) {
		return Ok(true);
	}
	let reads = view.view_reads.as_ref();
	for source in &view.view_over {
		let Some(lost) = dropped.get(source.as_str()) else {
			continue;
		};
		if reads.is_some_and(|reads| reads.columns.iter().any(|read| lost.contains(&read.as_str())))
		{
			return Ok(true);
		}
		if !reads.is_some_and(|reads| reads.complete) {
			return Err(PlanError::UnsupportedStatement(format!(
				"DROP TYPE ... CASCADE: the view {} reads the table {source}, which has a column \
				 that holds the type, and the columns the view reads cannot be told, so whether \
				 the view is dropped with them cannot be told",
				view.name
			)));
		}
	}
	Ok(false)
}

/// The views to remove with the columns `dropped`, dependents first: each view that depends on a
/// dropped column, and each view over one of those, however long the chain.
fn removed_views(
	tables: &[TableSchema],
	dropped: &HashMap<&str, Vec<&str>>,
) -> Result<Vec<String>, PlanError> {
	let views: Vec<&TableSchema> =
		tables.iter().filter(|table| table.kind() != RelationKind::Table).collect();
	let mut removed: Vec<String> = Vec::new();
	loop {
		let mut grew = false;
		for view in &views {
			if !removed.contains(&view.name) && depends(view, dropped, &removed)? {
				removed.push(view.name.clone());
				grew = true;
			}
		}
		if !grew {
			break;
		}
	}
	let gone: Vec<TableSchema> =
		views.into_iter().filter(|view| removed.contains(&view.name)).cloned().collect();
	Ok(super::removal_order(gone))
}

/// Lower `drop`, a `DROP TYPE` or a `DROP DOMAIN` (`object`) with `CASCADE`, against `catalog`.
///
/// A name that is no type is an error when the removal runs, or nothing to do under `IF EXISTS`,
/// as it is without `CASCADE`.
pub(super) fn lower(
	drop: &PgDropStmt,
	object: SqlTypeObject,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let mut named: Vec<String> = Vec::new();
	for name in &drop.names {
		let (_, name) = crate::namespace::resolve_pgsql_table_name(&name.parts, None)?;
		// The catalog holds a type under the engine's name for it.
		let name = engine_type_name(name.as_str()).into_owned();
		if !named.contains(&name) {
			named.push(name);
		}
	}
	let domains = catalog.domain_types();
	let removed = removal_order(&named, &domains);
	for composite in catalog.composite_types() {
		let Some(dropped) = removed.iter().find(|name| {
			**name != composite.name
				&& composite.fields.iter().any(|(_, kind)| kind.references_type(name))
		}) else {
			continue;
		};
		return Err(PlanError::UnsupportedStatement(format!(
			"DROP TYPE {} ... CASCADE: an attribute of the composite type {} has that \
			 type, and dropping an attribute is not supported",
			pg_type_name(dropped),
			pg_type_name(&composite.name)
		)));
	}

	let tables = catalog.constraint_tables();
	let mut affected: Vec<(&TableSchema, Vec<&ColumnInfo>)> = Vec::new();
	for table in &tables {
		if table.kind() != RelationKind::Table {
			continue;
		}
		let columns: Vec<&ColumnInfo> = table
			.columns
			.iter()
			.filter(|column| removed.iter().any(|name| holds(column, name)))
			.collect();
		if columns.is_empty() {
			continue;
		}
		if let Some(key) = columns.iter().find(|column| column.name == "id") {
			return Err(PlanError::UnsupportedStatement(format!(
				"DROP TYPE ... CASCADE: the column {} of the table {} holds the type and is the \
				 key of its rows, which cannot be dropped",
				key.name, table.name
			)));
		}
		affected.push((table, columns));
	}

	// The views go first: the engine removes no column a view reads, nor a table a view reads.
	let lost: HashMap<&str, Vec<&str>> = affected
		.iter()
		.map(|(table, columns)| {
			(table.name.as_str(), columns.iter().map(|column| column.name.as_str()).collect())
		})
		.collect();
	let mut exprs: Vec<Expr> = Vec::new();
	for view in removed_views(&tables, &lost)? {
		exprs.push(remove_view(&view));
		// A materialized view is filled by a stored function, which goes with it.
		if tables
			.iter()
			.any(|table| table.name == view && table.kind() == RelationKind::MaterializedView)
		{
			exprs.push(super::materialized::remove_refresh_function(&view));
		}
	}
	for (table, columns) in affected {
		let dropped = |read: &String| columns.iter().any(|column| column.name == *read);
		for index in &table.indexes {
			if index.columns.iter().any(dropped) {
				exprs.push(remove_index(&table.name, &index.name));
			}
		}
		for index in &table.unlisted_indexes {
			let Some(read) = &index.columns else {
				return Err(PlanError::UnsupportedStatement(format!(
					"DROP TYPE ... CASCADE: the table {} has a column that holds the type, and the \
					 columns its index {} reads cannot be told, so whether the index is dropped \
					 with them cannot be told",
					table.name, index.name
				)));
			};
			if read.iter().any(dropped) {
				exprs.push(remove_index(&table.name, &index.name));
			}
		}
		// A check that reads a dropped column goes with it, once, however many of them it reads.
		for check in &table.checks {
			if check.columns.iter().any(|read| columns.iter().any(|column| column.name == *read)) {
				exprs.push(super::check::remove_event(&table.name, &check.name, false));
			}
		}
		for column in columns {
			exprs.push(Expr::Remove(Box::new(RemoveStatement::Field(RemoveFieldStatement {
				name: Expr::Idiom(Idiom::field(column.name.as_str())),
				table_name: Expr::Table(TableName::from(table.name.as_str())),
				if_exists: false,
			}))));
		}
	}
	for name in &removed {
		let is_named = named.contains(name);
		exprs.push(Expr::Remove(Box::new(RemoveStatement::Type(RemoveTypeStatement {
			name: Strand::new(name),
			if_exists: is_named && drop.if_exists,
			object: Some(if is_named {
				object
			} else {
				SqlTypeObject::Domain
			}),
		}))));
	}
	Ok(exprs)
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::statements::remove::{RemoveStatement, SqlTypeObject};
	use surrealdb_expr::expr::{Expr, Kind};
	use surrealdb_types::ToSql;

	use super::super::lower_pgsql_ddl_definitions_with;
	use crate::{
		BinderCatalog, CheckInfo, ColumnInfo, CompositeType, DomainType, EnumColumn, EnumRef,
		EnumShape, IndexInfo, MemoryCatalog, PlanError, TableSchema, UnlistedIndex, ViewReads,
	};

	fn held(name: &str, shape: EnumShape) -> EnumColumn {
		EnumColumn {
			reference: EnumRef::Named(name.to_owned()),
			shape,
		}
	}

	fn index(name: &str, columns: &[&str]) -> IndexInfo {
		IndexInfo {
			name: name.to_owned(),
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
			unique: false,
			..Default::default()
		}
	}

	fn domain(name: &str, base: Kind) -> DomainType {
		DomainType {
			name: name.to_owned(),
			id: 0,
			base,
			base_type: String::new(),
			not_null: false,
			default: None,
			checks: Vec::new(),
		}
	}

	fn check(name: &str, columns: &[&str]) -> CheckInfo {
		CheckInfo {
			name: name.to_owned(),
			definition: "CHECK (true)".to_owned(),
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
		}
	}

	/// `person`, with a column of the enum `mood`, one of an array of it, one of the domain
	/// `moody` over it and three indexes, and `unrelated`, which holds none of them.
	fn catalog() -> MemoryCatalog {
		let person = TableSchema::new(
			"person",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("name", 1),
				ColumnInfo::new("feeling", 2).with_enum(held("mood", EnumShape::Scalar)),
				ColumnInfo::new("past", 3).with_enum(held("mood", EnumShape::Array)),
				ColumnInfo::new("tone", 4).with_domain("moody"),
				ColumnInfo::new("note", 5),
			],
		)
		.with_schema("public")
		.with_indexes(vec![
			index("person_feeling_idx", &["feeling"]),
			index("person_feeling_name_idx", &["name", "feeling"]),
			index("person_name_idx", &["name"]),
		]);
		let unrelated = TableSchema::new(
			"unrelated",
			vec![ColumnInfo::new("id", 0), ColumnInfo::new("label", 1)],
		)
		.with_schema("public");
		MemoryCatalog::new().with_listed_tables(vec![person, unrelated]).with_domains(vec![
			domain("moody", Kind::Named("mood".to_owned())),
			domain("moodier", Kind::Named("moody".to_owned())),
			domain("plain", Kind::String),
		])
	}

	/// The statement as text, followed by the kind of object a removal of a type names.
	fn describe(expr: &Expr) -> String {
		if let Expr::Remove(remove) = expr
			&& let RemoveStatement::Type(removal) = remove.as_ref()
		{
			let object = match removal.object {
				Some(SqlTypeObject::Type) => "type",
				Some(SqlTypeObject::Domain) => "domain",
				None => "any",
			};
			return format!("{} ({object})", expr.to_sql());
		}
		expr.to_sql()
	}

	fn lower(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(describe).collect())
	}

	#[test]
	fn dropping_an_enum_removes_its_columns_their_indexes_and_the_domains_over_it() {
		assert_eq!(
			lower(&catalog(), "DROP TYPE mood CASCADE").unwrap(),
			[
				"REMOVE INDEX person_feeling_idx ON person",
				"REMOVE INDEX person_feeling_name_idx ON person",
				"REMOVE FIELD feeling ON person",
				"REMOVE FIELD past ON person",
				"REMOVE FIELD tone ON person",
				"REMOVE TYPE moodier (domain)",
				"REMOVE TYPE moody (domain)",
				"REMOVE TYPE mood (type)",
			]
		);
	}

	#[test]
	fn a_check_that_reads_a_dropped_column_is_dropped_with_it() {
		let person = TableSchema::new(
			"person",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("name", 1),
				ColumnInfo::new("feeling", 2).with_enum(held("mood", EnumShape::Scalar)),
				ColumnInfo::new("tone", 3).with_domain("moody"),
				ColumnInfo::new("note", 4),
			],
		)
		.with_schema("public")
		.with_indexes(vec![index("person_feeling_idx", &["feeling"])])
		.with_checks(vec![
			check("person_feeling_check", &["feeling"]),
			check("person_name_check", &["name"]),
			check("person_both_check", &["feeling", "tone"]),
			check("person_mixed_check", &["name", "tone"]),
		]);
		let catalog = MemoryCatalog::new()
			.with_listed_tables(vec![person])
			.with_domains(vec![domain("moody", Kind::Named("mood".to_owned()))]);
		assert_eq!(
			lower(&catalog, "DROP TYPE mood CASCADE").unwrap(),
			[
				"REMOVE INDEX person_feeling_idx ON person",
				"REMOVE EVENT person_feeling_check ON person",
				"REMOVE EVENT person_both_check ON person",
				"REMOVE EVENT person_mixed_check ON person",
				"REMOVE FIELD feeling ON person",
				"REMOVE FIELD tone ON person",
				"REMOVE TYPE moody (domain)",
				"REMOVE TYPE mood (type)",
			],
			"a check is removed once, however many dropped columns it reads, and one that reads \
			 none of them stays"
		);
		assert_eq!(
			lower(&catalog, "DROP DOMAIN moody CASCADE").unwrap(),
			[
				"REMOVE EVENT person_both_check ON person",
				"REMOVE EVENT person_mixed_check ON person",
				"REMOVE FIELD tone ON person",
				"REMOVE TYPE moody (domain)",
			]
		);
	}

	/// `person`, with a column `feeling` of the enum `mood` and the indexes that the system views
	/// do not list: one over `feeling`, one over a path inside it, one over `name` and one over
	/// no column.
	fn person_with_unlisted(unlisted: Vec<UnlistedIndex>) -> MemoryCatalog {
		let person = TableSchema::new(
			"person",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("name", 1),
				ColumnInfo::new("feeling", 2).with_enum(held("mood", EnumShape::Scalar)),
			],
		)
		.with_schema("public")
		.with_indexes(vec![index("person_feeling_idx", &["feeling"])])
		.with_unlisted_indexes(unlisted);
		MemoryCatalog::new().with_listed_tables(vec![person])
	}

	#[test]
	fn the_indexes_the_system_views_do_not_list_go_with_the_column_they_read() {
		let catalog = person_with_unlisted(vec![
			UnlistedIndex::reading("person_feeling_text", &["feeling"]),
			UnlistedIndex::reading("person_feeling_inner", &["feeling", "name"]),
			UnlistedIndex::reading("person_name_vector", &["name"]),
			UnlistedIndex::reading("person_count", &[]),
		]);
		assert_eq!(
			lower(&catalog, "DROP TYPE mood CASCADE").unwrap(),
			[
				"REMOVE INDEX person_feeling_idx ON person",
				"REMOVE INDEX person_feeling_text ON person",
				"REMOVE INDEX person_feeling_inner ON person",
				"REMOVE FIELD feeling ON person",
				"REMOVE TYPE mood (type)",
			],
			"an index over a dropped column goes whatever its kind, and one over other columns or \
			 none stays"
		);
	}

	#[test]
	fn an_index_whose_columns_cannot_be_told_stops_the_cascade_of_a_table_that_loses_a_column() {
		let catalog = person_with_unlisted(vec![
			UnlistedIndex::reading("person_feeling_text", &["feeling"]),
			UnlistedIndex::unread("person_opaque"),
		]);
		let error = lower(&catalog, "DROP TYPE mood CASCADE").unwrap_err();
		assert_eq!(error.pg_sqlstate(), "0A000");
		let message = error.to_string();
		assert!(message.contains("person_opaque") && message.contains("person"), "{message}");
		assert_eq!(
			lower(&catalog, "DROP TYPE other CASCADE").unwrap(),
			["REMOVE TYPE other (type)"],
			"a type no column of the table holds loses it nothing, so its indexes are not asked"
		);
	}

	#[test]
	fn an_index_whose_columns_cannot_be_told_is_no_obstacle_on_another_table() {
		let kept =
			TableSchema::new("kept", vec![ColumnInfo::new("id", 0), ColumnInfo::new("v", 1)])
				.with_schema("public")
				.with_unlisted_indexes(vec![UnlistedIndex::unread("kept_opaque")]);
		let person = TableSchema::new(
			"person",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("feeling", 1).with_enum(held("mood", EnumShape::Scalar)),
			],
		)
		.with_schema("public");
		let catalog = MemoryCatalog::new().with_listed_tables(vec![kept, person]);
		assert_eq!(
			lower(&catalog, "DROP TYPE mood CASCADE").unwrap(),
			["REMOVE FIELD feeling ON person", "REMOVE TYPE mood (type)"]
		);
	}

	#[test]
	fn dropping_a_domain_removes_the_columns_of_the_domains_over_it_and_keeps_the_enum() {
		assert_eq!(
			lower(&catalog(), "DROP DOMAIN moody CASCADE").unwrap(),
			[
				"REMOVE FIELD tone ON person",
				"REMOVE TYPE moodier (domain)",
				"REMOVE TYPE moody (domain)",
			]
		);
	}

	#[test]
	fn a_type_named_like_a_builtin_kind_is_dropped_under_the_name_the_engine_holds_it_by() {
		let held_by_engine = TableSchema::new(
			"tagged",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("kind", 1).with_enum(held("Enum$", EnumShape::Scalar)),
			],
		)
		.with_schema("public");
		let catalog = MemoryCatalog::new().with_listed_tables(vec![held_by_engine]);
		assert_eq!(
			lower(&catalog, "DROP TYPE \"Enum\" CASCADE").unwrap(),
			["REMOVE FIELD kind ON tagged", "REMOVE TYPE `Enum$` (type)"]
		);
	}

	#[test]
	fn a_type_no_column_holds_is_removed_alone() {
		assert_eq!(
			lower(&catalog(), "DROP DOMAIN plain CASCADE").unwrap(),
			["REMOVE TYPE plain (domain)"]
		);
	}

	#[test]
	fn a_type_that_does_not_exist_is_the_removal_of_it() {
		assert_eq!(
			lower(&catalog(), "DROP TYPE nosuch CASCADE").unwrap(),
			["REMOVE TYPE nosuch (type)"],
			"the engine answers that it does not exist when the removal runs"
		);
		assert_eq!(
			lower(&catalog(), "DROP TYPE IF EXISTS nosuch, mood CASCADE").unwrap(),
			[
				"REMOVE INDEX person_feeling_idx ON person",
				"REMOVE INDEX person_feeling_name_idx ON person",
				"REMOVE FIELD feeling ON person",
				"REMOVE FIELD past ON person",
				"REMOVE FIELD tone ON person",
				"REMOVE TYPE IF EXISTS nosuch (type)",
				"REMOVE TYPE moodier (domain)",
				"REMOVE TYPE moody (domain)",
				"REMOVE TYPE IF EXISTS mood (type)",
			],
			"IF EXISTS is kept for the types the statement names, not for the domains it adds"
		);
	}

	#[test]
	fn a_name_spelled_twice_is_removed_once_and_schema_and_quotes_are_read() {
		assert_eq!(
			lower(&catalog(), "DROP TYPE public.mood, \"mood\" CASCADE").unwrap(),
			lower(&catalog(), "DROP TYPE mood CASCADE").unwrap()
		);
	}

	#[test]
	fn a_catalog_that_lists_no_table_lowers_to_the_removal_of_the_types_alone() {
		assert_eq!(
			lower(&MemoryCatalog::new(), "DROP TYPE mood CASCADE").unwrap(),
			["REMOVE TYPE mood (type)"]
		);
	}

	#[test]
	fn a_composite_type_with_an_attribute_of_the_dropped_type_is_refused() {
		let composite = |name: &str, attribute: &str| CompositeType {
			name: name.to_owned(),
			id: 0,
			fields: vec![
				("a".to_owned(), Kind::Named(attribute.to_owned())),
				("b".to_owned(), Kind::Int),
			],
			declared: Vec::new(),
		};
		let catalog = catalog()
			.with_composites(vec![composite("pair", "mood"), composite("wrapper", "moody")]);
		let error = lower(&catalog, "DROP TYPE mood CASCADE").unwrap_err();
		assert_eq!(error.pg_sqlstate(), "0A000");
		assert!(error.to_string().contains("pair"), "{error}");
		let error = lower(&catalog, "DROP DOMAIN moody CASCADE").unwrap_err();
		assert_eq!(error.pg_sqlstate(), "0A000");
		assert!(error.to_string().contains("wrapper"), "{error}");
		assert_eq!(
			lower(&catalog, "DROP DOMAIN plain CASCADE").unwrap(),
			["REMOVE TYPE plain (domain)"],
			"a type the composite type does not name is not in the way"
		);
		assert_eq!(
			lower(&catalog, "DROP TYPE pair CASCADE").unwrap(),
			["REMOVE TYPE pair (type)"],
			"the composite type itself goes when it is the one dropped"
		);
	}

	#[test]
	fn a_column_of_a_dropped_composite_type_is_removed() {
		let table = TableSchema::new(
			"shape",
			vec![ColumnInfo::new("id", 0), ColumnInfo::new("at", 1).with_composite("pair")],
		)
		.with_schema("public");
		let catalog = MemoryCatalog::new().with_listed_tables(vec![table]);
		assert_eq!(
			lower(&catalog, "DROP TYPE pair CASCADE").unwrap(),
			["REMOVE FIELD at ON shape", "REMOVE TYPE pair (type)"]
		);
	}

	#[test]
	fn the_key_column_of_a_table_cannot_be_dropped() {
		let table = TableSchema::new(
			"keyed",
			vec![ColumnInfo::new("id", 0).with_enum(held("mood", EnumShape::Scalar))],
		)
		.with_schema("public");
		let catalog = MemoryCatalog::new().with_listed_tables(vec![table]);
		let error = lower(&catalog, "DROP TYPE mood CASCADE").unwrap_err();
		assert_eq!(error.pg_sqlstate(), "0A000");
		assert!(error.to_string().contains("keyed"), "{error}");
	}

	/// `person` with the column `feeling` of the enum `mood`, and the views over it that `views`
	/// name.
	fn person_with_views(views: Vec<TableSchema>) -> MemoryCatalog {
		let person = TableSchema::new(
			"person",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("name", 1),
				ColumnInfo::new("feeling", 2).with_enum(held("mood", EnumShape::Scalar)),
			],
		)
		.with_schema("public");
		let mut tables = vec![person];
		tables.extend(views);
		MemoryCatalog::new().with_listed_tables(tables)
	}

	fn view(name: &str, over: &str, reads: ViewReads) -> TableSchema {
		TableSchema::new(name, vec![ColumnInfo::new("id", 0)])
			.with_schema("public")
			.with_view_over(vec![over.to_owned()])
			.with_view_reads(reads)
	}

	#[test]
	fn a_view_that_names_a_dropped_column_is_dropped_with_it_and_one_that_does_not_stays() {
		let catalog = person_with_views(vec![
			view("by_feeling", "person", ViewReads::of(&["id", "feeling"])),
			view("by_name", "person", ViewReads::of(&["id", "name"])),
			view("filtered", "person", ViewReads::of(&["id", "name", "feeling"])),
			view("grouped_by_name", "person", ViewReads::of(&["name"])),
			view("opaque_but_naming", "person", ViewReads::of_at_least(&["feeling"])),
		]);
		assert_eq!(
			lower(&catalog, "DROP TYPE mood CASCADE").unwrap(),
			[
				"REMOVE TABLE by_feeling",
				"REMOVE TABLE filtered",
				"REMOVE TABLE opaque_but_naming",
				"REMOVE FIELD feeling ON person",
				"REMOVE TYPE mood (type)",
			],
			"a view reads a column by its projection, its filter or an expression, and one that \
			 reads others stays"
		);
	}

	#[test]
	fn the_views_over_a_dropped_view_go_before_it_and_a_view_over_a_kept_view_stays() {
		let materialized = view("snapshot", "by_feeling", ViewReads::of(&["id"])).as_materialized();
		let catalog = person_with_views(vec![
			view("by_feeling", "person", ViewReads::of(&["id", "feeling"])),
			view("ids", "by_feeling", ViewReads::of(&["id"])),
			view("ids_again", "ids", ViewReads::of(&["id"])),
			materialized,
			view("by_name", "person", ViewReads::of(&["id", "name"])),
			view("names", "by_name", ViewReads::of(&["id"])),
		]);
		assert_eq!(
			lower(&catalog, "DROP TYPE mood CASCADE").unwrap(),
			[
				"REMOVE TABLE ids_again",
				"REMOVE TABLE ids",
				"REMOVE TABLE snapshot",
				"REMOVE FUNCTION IF EXISTS fn::`pg_matview::snapshot`",
				"REMOVE TABLE by_feeling",
				"REMOVE FIELD feeling ON person",
				"REMOVE TYPE mood (type)",
			],
			"dependents first, whichever the chain, the function that fills a materialized view goes \
			 with it, and the views of a view that stays are kept"
		);
	}

	#[test]
	fn a_view_over_a_table_that_keeps_its_columns_is_untouched() {
		let other = TableSchema::new("other", vec![ColumnInfo::new("id", 0)]).with_schema("public");
		let catalog = person_with_views(vec![
			other,
			view("everything", "other", ViewReads::of_at_least(&[])),
		]);
		assert_eq!(
			lower(&catalog, "DROP TYPE mood CASCADE").unwrap(),
			["REMOVE FIELD feeling ON person", "REMOVE TYPE mood (type)"],
			"what a view over another table reads is of no concern, however little is known of it"
		);
	}

	#[test]
	fn a_view_whose_reads_cannot_be_told_stops_the_cascade_of_a_table_it_reads() {
		for reads in [ViewReads::of_at_least(&["id", "name"]), ViewReads::of_at_least(&[])] {
			let catalog = person_with_views(vec![view("everything", "person", reads)]);
			let error = lower(&catalog, "DROP TYPE mood CASCADE").unwrap_err();
			assert_eq!(error.pg_sqlstate(), "0A000");
			let message = error.to_string();
			assert!(message.contains("everything") && message.contains("person"), "{message}");
		}
		let mut unknown = view("unknown", "person", ViewReads::of(&["id"]));
		unknown.view_reads = None;
		let error = lower(&person_with_views(vec![unknown]), "DROP TYPE mood CASCADE").unwrap_err();
		assert_eq!(error.pg_sqlstate(), "0A000");
		assert_eq!(
			lower(
				&person_with_views(vec![view("everything", "person", ViewReads::of_at_least(&[]))]),
				"DROP TYPE other CASCADE"
			)
			.unwrap(),
			["REMOVE TYPE other (type)"],
			"a type no column holds loses a table nothing, so its views are not asked"
		);
	}

	#[test]
	fn a_view_is_left_to_the_engine() {
		let view = TableSchema::new(
			"moods",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("feeling", 1).with_enum(held("mood", EnumShape::Scalar)),
			],
		)
		.with_schema("public")
		.with_view_over(vec!["person".to_owned()]);
		let catalog = MemoryCatalog::new().with_listed_tables(vec![view]);
		assert_eq!(lower(&catalog, "DROP TYPE mood CASCADE").unwrap(), ["REMOVE TYPE mood (type)"]);
	}

	#[test]
	fn without_cascade_the_type_alone_is_removed() {
		assert_eq!(lower(&catalog(), "DROP TYPE mood").unwrap(), ["REMOVE TYPE mood (type)"]);
		assert_eq!(lower(&catalog(), "DROP DOMAIN moody").unwrap(), ["REMOVE TYPE moody (domain)"]);
	}
}
