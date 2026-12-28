//! SQL `EXCLUDE` constraints.
//!
//! An exclusion whose elements all conflict by `=` refuses the rows a `UNIQUE` constraint over
//! the same columns refuses, so it is lowered to the unique index of the same name:
//!
//! ```text
//! DEFINE INDEX name ON t FIELDS a, b UNIQUE
//! UPSERT __sql_metadata:['index', 't', 'name'] CONTENT { kind: 'exclusion', ... }
//! ```
//!
//! The row of the metadata table ([`Row::Exclusion`]) marks the index as the one an exclusion
//! constraint defines and keeps the access method the constraint names;
//! [`crate::catalog::exclusions`] reads the constraints back from the unique indexes of a table
//! that have one.
//!
//! An exclusion over another operator needs an index the engine does not have, and is refused
//! (`0A000`) with the constraint not defined.

use surrealdb_expr::expr::index_kind::Index;
use surrealdb_expr::expr::statements::define::{DefineIndexStatement, DefineKind, DefineStatement};
use surrealdb_expr::expr::statements::remove::{RemoveIndexStatement, RemoveStatement};
use surrealdb_expr::expr::{Expr, Idiom, Part};
use surrealdb_pgsql::ast::stmt::{
	CreateTableStmt, ExclusionElement, TableConstraint as PgTableConstraint,
};
use surrealdb_strand::{Strand, TableName};

use super::constraint_names::{Names, relation_name};
use crate::catalog::BinderCatalog;
use crate::catalog::exclusions::EXCLUSION_METHODS;
use crate::catalog::metadata::{self, Key, Row};
use crate::error::PlanError;

/// The index that enforces the exclusion `name` over `columns` of `table`.
fn define_index(table: &str, name: &str, columns: &[String], if_not_exists: bool) -> Expr {
	Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(name)),
		what: Expr::Table(TableName::from(table)),
		cols: columns
			.iter()
			.map(|column| Expr::Idiom(Idiom(vec![Part::Field(Strand::from(column.as_str()))])))
			.collect(),
		index: Index::Uniq {
			nulls_not_distinct: false,
		},
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		..Default::default()
	})))
}

/// The statement that writes the row that says the index `name` of `table` enforces an exclusion
/// that names the access method `method`. It follows the definition of the index.
fn put_row(table: &str, name: &str, method: &str) -> Expr {
	metadata::put(
		&Key::index(table, name),
		&Row::Exclusion {
			method: method.to_owned(),
		},
	)
}

/// Remove the index that enforces the exclusion `name`.
fn remove_index(table: &str, name: &str) -> Expr {
	Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
		name: Expr::Idiom(Idiom::field(name)),
		what: Expr::Table(TableName::from(table)),
		if_exists: false,
	})))
}

/// The name PostgreSQL gives an exclusion that is not named: `<table>_<columns>_excl`, the columns
/// joined by `_`, with the smallest number appended after `excl` that makes it differ from
/// `taken`, the names of the constraints and indexes the table has.
fn generated_name(table: &str, columns: &[String], taken: &[String]) -> String {
	let stem = format!("{}_{}_excl", table.replace('.', "_"), columns.join("_"));
	let mut name = stem.clone();
	let mut number = 0;
	while taken.contains(&name) {
		number += 1;
		name = format!("{stem}{number}");
	}
	name
}

/// An exclusion that is lowered: the name it has, the access method and columns that define it,
/// and the statement that defines it.
struct Defined {
	name: String,
	method: String,
	columns: Vec<String>,
	index: Expr,
}

/// Lower the exclusion `[CONSTRAINT name] EXCLUDE [USING method] (elements)` of `table`. `known`
/// lists the columns the table has, when they are all known: a column outside it is `42703`.
fn define(
	table: &str,
	known: Option<&[String]>,
	taken: &[String],
	name: Option<&str>,
	method: Option<&str>,
	elements: &[ExclusionElement],
	if_not_exists: bool,
) -> Result<Defined, PlanError> {
	let method = method.unwrap_or("btree");
	if !EXCLUSION_METHODS.contains(&method) {
		return Err(PlanError::UnsupportedStatement(format!(
			"EXCLUDE USING {method}: the access methods an exclusion may use are gist, btree and hash"
		)));
	}
	if let Some(element) = elements.iter().find(|element| element.operator != "=") {
		return Err(PlanError::UnsupportedStatement(format!(
			"EXCLUDE (\"{}\" WITH {}): an exclusion over an operator other than = needs an index \
			 that refuses overlapping values, which the engine does not have",
			element.column, element.operator
		)));
	}
	let columns: Vec<String> = elements.iter().map(|element| element.column.clone()).collect();
	if let Some(known) = known
		&& let Some(unknown) = columns.iter().find(|column| !known.contains(column))
	{
		return Err(PlanError::UndefinedColumn(unknown.clone()));
	}
	let name = match name {
		Some(name) => name.to_owned(),
		None => generated_name(table, &columns, taken),
	};
	let index = define_index(table, &name, &columns, if_not_exists);
	Ok(Defined {
		name,
		method: method.to_owned(),
		columns,
		index,
	})
}

/// The exclusions of `CREATE TABLE`, each as its name and the statements that define it (the index
/// and its row), in the order they are written. `checks` are the names the statement gives to
/// checks, which a name that is generated avoids.
///
/// As in PostgreSQL, an exclusion of the access method and the columns of an earlier one is not
/// defined again, whatever its name: the earlier one is the exclusion, and it takes the name of
/// the later one when it was not given a name of its own.
pub(super) fn lower_create(
	create: &CreateTableStmt,
	table: &str,
	checks: &[String],
) -> Result<Vec<(String, Vec<Expr>)>, PlanError> {
	let known: Vec<String> = create.columns.iter().map(|column| column.name.clone()).collect();
	let mut taken: Vec<String> = checks.to_vec();
	// What is defined, with whether the name of each was given by the statement.
	let mut kept: Vec<(Defined, bool)> = Vec::new();
	for constraint in &create.constraints {
		let PgTableConstraint::Exclude {
			name,
			method,
			elements,
			..
		} = constraint
		else {
			continue;
		};
		let defined = define(
			table,
			Some(&known),
			&taken,
			name.as_deref(),
			method.as_deref(),
			elements,
			create.if_not_exists,
		)?;
		if let Some((prior, given)) = kept
			.iter_mut()
			.find(|(prior, _)| prior.method == defined.method && prior.columns == defined.columns)
		{
			if !*given && name.is_some() {
				prior.name.clone_from(&defined.name);
				prior.index = defined.index;
				*given = true;
				taken.push(defined.name);
			}
			continue;
		}
		taken.push(defined.name.clone());
		kept.push((defined, name.is_some()));
	}
	Ok(kept
		.into_iter()
		.map(|(defined, _)| {
			let row = put_row(table, &defined.name, &defined.method);
			(defined.name, vec![defined.index, row])
		})
		.collect())
}

/// The statement for `ALTER TABLE ... ADD [CONSTRAINT name] EXCLUDE ...`: the unique index, which
/// the engine builds over the rows the table has.
pub(super) fn lower_add(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	name: Option<&str>,
	method: Option<&str>,
	elements: &[ExclusionElement],
) -> Result<Vec<Expr>, PlanError> {
	let listed = super::listed_table(catalog, schema, table);
	let known: Option<Vec<String>> =
		listed.as_ref().map(|t| t.columns.iter().map(|c| c.name.clone()).collect());
	let mut names =
		listed.as_ref().map(|listed| Names::of_table(listed, relation_name(schema, table)));
	let taken = names.as_ref().map(Names::all).unwrap_or_default();
	let defined = define(table, known.as_deref(), &taken, name, method, elements, false)?;
	if let Some(names) = &mut names {
		names.claim_exclusion(&defined.name)?;
	}
	let row = put_row(table, &defined.name, &defined.method);
	Ok(vec![defined.index, row])
}

/// The statements that remove the exclusions of `table` that read `column`, which `DROP COLUMN`
/// drops with the column. A table the catalog does not list has none to remove.
pub(super) fn remove_reading(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	column: &str,
) -> Vec<Expr> {
	let Some(listed) = super::listed_table(catalog, schema, table) else {
		return Vec::new();
	};
	listed
		.exclusions
		.iter()
		.filter(|exclusion| exclusion.columns.iter().any(|read| read == column))
		.map(|exclusion| remove_index(table, &exclusion.name))
		.collect()
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::super::lower_pgsql_ddl_with;
	use super::*;
	use crate::catalog::exclusions::ExclusionInfo;
	use crate::catalog::{ColumnInfo, IndexInfo, MemoryCatalog, TableSchema};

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

	fn exclusion(name: &str, method: &str, columns: &[&str]) -> ExclusionInfo {
		ExclusionInfo {
			name: name.to_owned(),
			method: method.to_owned(),
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
		}
	}

	/// `post` holds an exclusion over `name` and one over `a` and `b`; `bare` holds none.
	fn database() -> MemoryCatalog {
		MemoryCatalog::new().with_listed_tables(vec![
			table("post", &["id", "name", "a", "b"])
				.as_closed()
				.with_indexes(vec![
					IndexInfo {
						name: "XCL_name".to_owned(),
						columns: vec!["name".to_owned()],
						unique: true,
						..Default::default()
					},
					IndexInfo {
						name: "post_a_b_excl".to_owned(),
						columns: vec!["a".to_owned(), "b".to_owned()],
						unique: true,
						..Default::default()
					},
				])
				.with_exclusions(vec![
					exclusion("XCL_name", "gist", &["name"]),
					exclusion("post_a_b_excl", "btree", &["a", "b"]),
				]),
			table("bare", &["id", "a"]).as_closed(),
		])
	}

	fn lowered(sql: &str) -> Vec<String> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		let exprs =
			lower_pgsql_ddl_with(&stmt, &database()).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
		without_rows(&exprs)
	}

	/// The text of each definition `exprs` holds, without the statements that keep the rows of the
	/// metadata table.
	fn without_rows(exprs: &[Expr]) -> Vec<String> {
		exprs
			.iter()
			.flat_map(|expr| {
				if let Expr::Block(block) = expr {
					block.0.iter().map(ToSql::to_sql).collect::<Vec<_>>()
				} else {
					vec![expr.to_sql()]
				}
			})
			.filter(|text| !text.contains("__sql_metadata") && text != "NONE")
			.collect()
	}

	fn refusal(sql: &str) -> PlanError {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		match lower_pgsql_ddl_with(&stmt, &database()) {
			Err(err) => err,
			Ok(exprs) => panic!("{sql} lowered to {exprs:?}"),
		}
	}

	/// The rows the statement writes, as text.
	fn rows_of(sql: &str) -> Vec<String> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		let exprs =
			lower_pgsql_ddl_with(&stmt, &database()).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
		let Some(Expr::Block(block)) = exprs.first() else {
			return Vec::new();
		};
		block
			.0
			.iter()
			.map(ToSql::to_sql)
			.filter(|text| {
				text.starts_with("UPSERT __sql_metadata") && !text.contains("'column-order'")
			})
			.collect()
	}

	fn indexes(statements: &[String]) -> Vec<&String> {
		statements.iter().filter(|text| text.starts_with("DEFINE INDEX")).collect()
	}

	#[test]
	fn an_exclusion_is_the_unique_index_of_its_name_that_has_a_row() {
		let sql = "CREATE TABLE t (id integer, name text, CONSTRAINT \"XCL_1\" EXCLUDE USING gist (name WITH =))";
		let statements = lowered(sql);
		let defined = indexes(&statements);
		let [index] = defined.as_slice() else {
			panic!("one index expected: {statements:?}");
		};
		assert_eq!(index.as_str(), "DEFINE INDEX XCL_1 ON t FIELDS name UNIQUE");
		let excl_rows: Vec<String> =
			rows_of(sql).into_iter().filter(|r| r.contains("kind: 'exclusion'")).collect();
		assert_eq!(
			excl_rows,
			["UPSERT __sql_metadata:['index', 't', 'XCL_1'] CONTENT { kind: 'exclusion', \
				 table: 't', name: 'XCL_1', version: 1, payload: { method: 'gist' } } RETURN NONE"]
		);
	}

	#[test]
	fn an_exclusion_not_named_takes_the_name_postgresql_gives_it() {
		let statements = lowered(
			"CREATE TABLE t (id integer, a integer, b integer, EXCLUDE (a WITH =, b WITH =), \
			 EXCLUDE USING btree (a WITH =), EXCLUDE USING hash (a WITH =))",
		);
		let names: Vec<&str> =
			indexes(&statements).iter().filter_map(|text| text.split(' ').nth(2)).collect();
		assert_eq!(names, ["t_a_b_excl", "t_a_excl", "t_a_excl1"]);
		let rows: Vec<String> = rows_of(
			"CREATE TABLE t (id integer, a integer, b integer, EXCLUDE (a WITH =, b WITH =), \
			 EXCLUDE USING btree (a WITH =), EXCLUDE USING hash (a WITH =))",
		)
		.into_iter()
		.filter(|r| r.contains("kind: 'exclusion'"))
		.collect();
		assert!(rows[0].contains("method: 'btree'"), "the access method defaults to btree");
		assert!(rows[2].contains("method: 'hash'"), "{rows:?}");
	}

	#[test]
	fn an_exclusion_that_repeats_an_earlier_one_is_defined_once_under_the_name_it_was_given() {
		let names_of = |sql: &str| -> Vec<String> {
			indexes(&lowered(sql))
				.iter()
				.filter_map(|text| text.split(' ').nth(2).map(str::to_owned))
				.collect()
		};
		assert_eq!(
			names_of("CREATE TABLE t (a integer, EXCLUDE (a WITH =), EXCLUDE (a WITH =))"),
			["t_a_excl"]
		);
		assert_eq!(
			names_of(
				"CREATE TABLE t (a integer, CONSTRAINT c1 EXCLUDE (a WITH =), \
				 CONSTRAINT c2 EXCLUDE (a WITH =))"
			),
			["c1"],
			"the later one is not defined"
		);
		assert_eq!(
			names_of(
				"CREATE TABLE t (a integer, EXCLUDE (a WITH =), CONSTRAINT c2 EXCLUDE (a WITH =))"
			),
			["c2"],
			"an earlier one without a name takes the name the later one gives"
		);
		assert_eq!(
			names_of(
				"CREATE TABLE t (a integer, CONSTRAINT c1 EXCLUDE (a WITH =), EXCLUDE (a WITH =))"
			),
			["c1"]
		);
		assert_eq!(
			names_of(
				"CREATE TABLE t (a integer, CONSTRAINT c EXCLUDE (a WITH =), \
				 CONSTRAINT c EXCLUDE (a WITH =))"
			),
			["c"],
			"two exclusions of one definition are one, so there is no name taken twice"
		);
	}

	#[test]
	fn an_added_exclusion_avoids_the_names_the_table_holds() {
		let statements = lowered("ALTER TABLE post ADD EXCLUDE USING gist (a WITH =, b WITH =)");
		assert!(
			statements[0].starts_with("DEFINE INDEX post_a_b_excl1 ON post FIELDS a, b UNIQUE")
		);
		let statements =
			lowered("ALTER TABLE post ADD CONSTRAINT \"XCL_late\" EXCLUDE (id WITH =)");
		assert!(statements[0].starts_with("DEFINE INDEX XCL_late ON post FIELDS id UNIQUE"));
	}

	#[test]
	fn drop_constraint_removes_the_index_of_an_exclusion() {
		assert_eq!(
			lowered("ALTER TABLE post DROP CONSTRAINT \"XCL_name\""),
			["REMOVE INDEX XCL_name ON post"]
		);
	}

	#[test]
	fn drop_column_removes_the_exclusions_that_read_the_column_first() {
		assert_eq!(
			lowered("ALTER TABLE post DROP COLUMN a"),
			["REMOVE INDEX post_a_b_excl ON post", "REMOVE FIELD a ON post"]
		);
		assert_eq!(lowered("ALTER TABLE bare DROP COLUMN a"), ["REMOVE FIELD a ON bare"]);
	}

	#[test]
	fn what_an_exclusion_cannot_hold_is_refused_and_nothing_is_defined() {
		for sql in [
			"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH <>))",
			"CREATE TABLE t (a integer, EXCLUDE USING gist (a WITH &&))",
			"CREATE TABLE t (a integer, EXCLUDE USING spgist (a WITH =))",
			"ALTER TABLE post ADD EXCLUDE USING gist (a WITH <)",
		] {
			let err = refusal(sql);
			assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err:?}");
		}
		for sql in [
			"CREATE TABLE t (a integer, EXCLUDE (nope WITH =))",
			"ALTER TABLE post ADD EXCLUDE (nope WITH =)",
		] {
			let err = refusal(sql);
			assert!(
				matches!(&err, PlanError::UndefinedColumn(column) if column == "nope"),
				"{err:?}"
			);
		}
	}

	fn said(error: &PlanError) -> (String, &'static str) {
		(error.to_string(), error.pg_sqlstate())
	}

	#[test]
	fn two_exclusions_of_a_new_table_with_one_name_are_a_duplicate_relation() {
		let error = refusal(
			"CREATE TABLE t (a integer, b integer, CONSTRAINT c EXCLUDE (a WITH =), \
			 CONSTRAINT c EXCLUDE (b WITH =))",
		);
		assert_eq!(said(&error), ("relation \"c\" already exists".to_owned(), "42P07"));
	}

	#[test]
	fn an_exclusion_added_with_the_name_of_an_index_or_a_constraint_of_the_table_is_refused() {
		for (sql, expected) in [
			(
				"ALTER TABLE post ADD CONSTRAINT \"XCL_name\" EXCLUDE (a WITH =)",
				("relation \"XCL_name\" already exists", "42P07"),
			),
			(
				"ALTER TABLE post ADD CONSTRAINT post_pkey EXCLUDE (a WITH =)",
				("relation \"post_pkey\" already exists", "42P07"),
			),
			(
				"ALTER TABLE post ADD CONSTRAINT x EXCLUDE (a WITH =), ADD CONSTRAINT x EXCLUDE (b WITH =)",
				("relation \"x\" already exists", "42P07"),
			),
		] {
			let (message, code) = said(&refusal(sql));
			assert_eq!((message.as_str(), code), expected, "{sql}");
		}
		let held = MemoryCatalog::new().with_listed_tables(vec![
			table("t", &["id", "a"]).as_closed().with_checks(vec![crate::catalog::CheckInfo {
				name: "c".to_owned(),
				definition: "CHECK (a > 0)".to_owned(),
				columns: vec!["a".to_owned()],
			}]),
		]);
		let stmt =
			surrealdb_pgsql::parse_statement("ALTER TABLE t ADD CONSTRAINT c EXCLUDE (a WITH =)")
				.expect("the text parses");
		let error = lower_pgsql_ddl_with(&stmt, &held).expect_err("a check holds the name");
		assert_eq!(
			said(&error),
			("constraint \"c\" for relation \"t\" already exists".to_owned(), "42710")
		);
	}

	#[test]
	fn an_unnamed_exclusion_avoids_the_names_of_the_indexes_of_the_table() {
		let held = MemoryCatalog::new().with_listed_tables(vec![
			table("t", &["id", "a"]).as_closed().with_indexes(vec![IndexInfo {
				name: "t_a_excl".to_owned(),
				columns: vec!["a".to_owned()],
				unique: false,
				..Default::default()
			}]),
		]);
		let stmt = surrealdb_pgsql::parse_statement("ALTER TABLE t ADD EXCLUDE (a WITH =)")
			.expect("the text parses");
		let exprs = lower_pgsql_ddl_with(&stmt, &held).expect("lowers");
		let text = without_rows(&exprs);
		assert!(text[0].starts_with("DEFINE INDEX t_a_excl1 ON t"), "{text:?}");
	}
}
