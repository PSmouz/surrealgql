//! SQL `CHECK` constraints.
//!
//! A check is an event of its table, named after the constraint, that runs after every `CREATE`
//! and `UPDATE` of a row and refuses the write when the condition is false (`23514`):
//!
//! ```text
//! DEFINE EVENT name ON t WHEN $event != 'DELETE'
//!     THEN { IF (condition) = false { THROW 'new row for relation "t" violates check constraint "name"' } }
//! UPSERT __sql_metadata:['event', 't', 'name'] CONTENT { kind: 'check', ..., payload: { definition: 'CHECK (condition)' } }
//! ```
//!
//! The condition is read as PostgreSQL reads it: a row passes when the condition is true or
//! NULL, so only a false condition refuses the write. An event judges the row a statement
//! wrote, which the engine then rolls back with the rest of the statement, so a refused row of a
//! multi-row `INSERT` leaves none of the rows.
//!
//! The row ([`put_row`]) marks the event as a constraint and keeps the text that
//! `pg_get_constraintdef` answers; [`crate::catalog::checks`] reads the constraints back from the
//! events of a table and their rows ([`crate::catalog::metadata`]).
//!
//! The condition is lowered as the expressions of a write are, which is what limits it: an
//! operator or function a write cannot lower (`LIKE`, a subquery) is refused (`0A000`) and the
//! constraint is not defined.
//!
//! A constraint over existing rows is validated before it is defined: `ADD CONSTRAINT` fails
//! (`23514`) when some row is false under it.

use surrealdb_expr::expr::event_kind::EventKind;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::statements::define::DefineKind;
use surrealdb_expr::expr::statements::{
	DefineEventStatement, DefineStatement, IfelseStatement, RemoveEventStatement, RemoveStatement,
	SelectStatement,
};
use surrealdb_expr::expr::{Cond, Expr, Fields, Idiom, Limit, Literal};
use surrealdb_pgsql::ToPgSql;
use surrealdb_pgsql::ast::expr::{Expr as PgExpr, QualifiedName};
use surrealdb_pgsql::ast::stmt::{
	ColumnConstraint, ColumnDef, CreateTableStmt, TableConstraint as PgTableConstraint,
};
use surrealdb_strand::{Strand, TableName};

use super::check_type::{ColumnTypes, read_condition};
use super::constraint_names::{Names, relation_name};
use crate::SqlType;
use crate::catalog::checks::fields_read;
use crate::catalog::metadata::{self, Key, Row};
use crate::catalog::staged::StagedCatalog;
use crate::catalog::{BinderCatalog, TableSchema};
use crate::error::PlanError;
use crate::lower::foreign_key::{binary, call, param};
use crate::lower::write::lower_pgsql_check_condition;

/// A check, lowered: what defines it and what judges a row against it.
pub(super) struct Check {
	/// The constraint name.
	pub name: String,
	/// What `pg_get_constraintdef` answers.
	definition: String,
	/// The condition over the row's fields.
	condition: Expr,
}

/// The table a check constrains and what the lowering of its condition needs of the catalog.
pub(super) struct Target<'a> {
	/// The relation as the statement names it.
	pub relation: &'a QualifiedName,
	/// The schema it is named in, if any.
	pub schema: Option<&'a str>,
	/// The resolved table name.
	pub table: &'a str,
	/// The columns the table has, when they are all known: a column the condition reads outside
	/// them is `42703`.
	pub columns: Option<&'a [String]>,
	/// The columns whose type is known, which decide whether the condition is a `boolean`; `None`
	/// for a statement that defines nothing, whose condition PostgreSQL does not read.
	pub types: Option<&'a ColumnTypes>,
}

/// The types of the columns of `table` that are certain: a column that a built-in type is
/// declared for, or that the table lists a built-in type for, and no column of a user-defined type.
fn column_types_of(table: &TableSchema) -> Vec<(String, SqlType)> {
	table
		.columns
		.iter()
		.filter(|column| {
			column.enum_held.is_none() && column.composite.is_none() && column.domain.is_none()
		})
		.filter_map(|column| {
			let found = column
				.declared
				.as_ref()
				.and_then(crate::reported_type::pg_wire_type)
				.or_else(|| column.data_type.as_deref().map(SqlType::from_name))?;
			(found != SqlType::Unknown).then(|| (column.name.clone(), found))
		})
		.collect()
}

/// Lower the check `CONSTRAINT name CHECK (expr)` of `target`. An unnamed check takes the name
/// PostgreSQL gives it, `<table>_<column>_check` when it reads one column and `<table>_check`
/// otherwise, with the smallest number appended that makes it differ from `taken`, the names of
/// the constraints the table has already. A name that is given is kept, and is refused by
/// [`Names::claim_check`] when the table already holds it.
pub(super) fn lower(
	catalog: &dyn BinderCatalog,
	target: &Target<'_>,
	name: Option<&str>,
	expr: &PgExpr,
	taken: &[String],
) -> Result<Check, PlanError> {
	// A string constant where a `boolean` is read is the `boolean` it names, and is judged as one.
	let read = match target.types {
		Some(types) => Some(read_condition(expr, types)?),
		None => None,
	};
	let condition = lower_pgsql_check_condition(
		read.as_ref().unwrap_or(expr),
		target.relation,
		target.schema.map(str::to_owned),
		target.table,
		catalog,
	)?;
	let rid = catalog.record_id_column(target.schema, target.table);
	let reads: Vec<String> = fields_read(std::slice::from_ref(&condition))
		.into_iter()
		.map(|field| crate::catalog::sql_field_name(&field, rid.as_deref()).to_owned())
		.collect();
	if let Some(columns) = target.columns
		&& let Some(unknown) =
			reads.iter().find(|read| *read != "id" && !columns.iter().any(|c| c == *read))
	{
		return Err(PlanError::UndefinedColumn(unknown.clone()));
	}
	let name = match name {
		Some(name) => name.to_owned(),
		None => generated_name(target.table, &reads, taken),
	};
	Ok(Check {
		definition: format!("CHECK ({})", expr.to_pgsql_string()),
		name,
		condition,
	})
}

/// The checks of `CREATE TABLE`, as `(name, condition)`: those of the columns in the order of the
/// columns, then those of the table.
fn checks_of(create: &CreateTableStmt) -> Vec<(Option<&str>, &PgExpr)> {
	let column_checks = create.columns.iter().flat_map(|column| {
		column.constraints.iter().filter_map(|constraint| match constraint {
			ColumnConstraint::Check {
				name,
				expr,
			} => Some((name.as_deref(), expr)),
			ColumnConstraint::PrimaryKey {
				..
			}
			| ColumnConstraint::NotNull
			| ColumnConstraint::Null
			| ColumnConstraint::Default(_)
			| ColumnConstraint::Unique {
				..
			}
			| ColumnConstraint::Unsupported {
				..
			}
			| ColumnConstraint::References {
				..
			}
			| ColumnConstraint::Identity {
				..
			}
			| ColumnConstraint::Generated {
				..
			}
			| ColumnConstraint::Collate(_) => None,
		})
	});
	let table_checks = create.constraints.iter().filter_map(|constraint| {
		if let PgTableConstraint::Check {
			name,
			expr,
		} = constraint
		{
			Some((name.as_deref(), expr))
		} else {
			None
		}
	});
	column_checks.chain(table_checks).collect()
}

/// The names that the checks of `CREATE TABLE` are given, in the order of the checks.
pub(super) fn given_names(create: &CreateTableStmt) -> Vec<String> {
	checks_of(create).into_iter().filter_map(|(name, _)| name.map(str::to_owned)).collect()
}

/// The checks of `CREATE TABLE`, each as its name and the statements that define it (the event and
/// its row), in the order of [`checks_of`]. `defined` is what the statement has lowered so far,
/// which declares the columns the conditions read.
pub(super) fn lower_create(
	create: &CreateTableStmt,
	schema: Option<&str>,
	table: &str,
	catalog: &dyn BinderCatalog,
	defined: &[Expr],
) -> Result<Vec<(String, Vec<Expr>)>, PlanError> {
	let checks = checks_of(create);
	if checks.is_empty() {
		return Ok(Vec::new());
	}
	let mut staged = StagedCatalog::new(catalog);
	staged.stage(defined);
	let columns: Vec<String> = create.columns.iter().map(|column| column.name.clone()).collect();
	let types: Vec<(String, SqlType)> = create
		.columns
		.iter()
		.filter_map(|column| {
			column_def_type(&staged, column).map(|found| (column.name.clone(), found))
		})
		.collect();
	let target = Target {
		relation: &create.name,
		schema,
		table,
		columns: Some(&columns),
		types: Some(types.as_slice()),
	};
	let mut taken = Vec::new();
	let mut events = Vec::new();
	for (name, expr) in checks {
		let check = lower(&staged, &target, name, expr, &taken)?;
		taken.push(check.name.clone());
		let definition =
			vec![define_event(table, &check, create.if_not_exists), put_row(table, &check)];
		events.push((check.name, definition));
	}
	Ok(events)
}

/// The type the definition `column` gives its column, when it is a built-in type. A column of a
/// domain, an enum or a composite type has no type that is certain here.
fn column_def_type(catalog: &dyn BinderCatalog, column: &ColumnDef) -> Option<SqlType> {
	if matches!(super::domain_of(&column.data_type, catalog), Ok(Some(_)) | Err(_)) {
		return None;
	}
	let declared = super::pgsql_column_declared_type(&column.data_type, catalog).ok()?;
	let declared =
		crate::declared_type::DeclaredSqlType::parse(declared.dialect, &declared.text).ok()?;
	crate::reported_type::pg_wire_type(&declared).filter(|found| *found != SqlType::Unknown)
}

/// The statements that define the checks of a column added by `ALTER TABLE ... ADD COLUMN`, each
/// validated against the rows the table has.
///
/// A column with a `DEFAULT` and a check is refused (`0A000`): PostgreSQL judges every existing
/// row with the default, which the rows do not hold here.
///
/// The caller does not lower an action that PostgreSQL skips (`ADD COLUMN IF NOT EXISTS` over a
/// column that is there, any action of `ALTER TABLE IF EXISTS` over a table that is not), so
/// nothing of the column is refused for a statement that skips it.
pub(super) fn lower_added_column(
	catalog: &dyn BinderCatalog,
	relation: &QualifiedName,
	schema: Option<&str>,
	table: &str,
	column: &ColumnDef,
) -> Result<Vec<Expr>, PlanError> {
	let mut conditions = column.constraints.iter().filter_map(|constraint| match constraint {
		ColumnConstraint::Check {
			name,
			expr,
		} => Some((name.as_deref(), expr)),
		ColumnConstraint::PrimaryKey {
			..
		}
		| ColumnConstraint::NotNull
		| ColumnConstraint::Null
		| ColumnConstraint::Default(_)
		| ColumnConstraint::Unique {
			..
		}
		| ColumnConstraint::Unsupported {
			..
		}
		| ColumnConstraint::References {
			..
		}
		| ColumnConstraint::Identity {
			..
		}
		| ColumnConstraint::Generated {
			..
		}
		| ColumnConstraint::Collate(_) => None,
	});
	let Some(first) = conditions.next() else {
		return Ok(Vec::new());
	};
	if column
		.constraints
		.iter()
		.any(|constraint| matches!(constraint, ColumnConstraint::Default(_)))
	{
		return Err(PlanError::UnsupportedStatement(format!(
			"ADD COLUMN \"{}\" with a CHECK and a DEFAULT: the check cannot judge the rows that \
			 the default would fill",
			column.name
		)));
	}
	let listed = super::listed_table(catalog, schema, table);
	let mut columns: Option<Vec<String>> = listed.as_ref().map(TableSchema::column_names);
	if let Some(columns) = &mut columns {
		columns.push(column.name.clone());
	}
	let mut names =
		listed.as_ref().map(|listed| Names::of_table(listed, relation_name(schema, table)));
	let mut taken = names.as_ref().map(Names::constraints).unwrap_or_default();
	let mut types = listed.as_ref().map(column_types_of).unwrap_or_default();
	if let Some(found) = column_def_type(catalog, column) {
		types.push((column.name.clone(), found));
	}
	let target = Target {
		relation,
		schema,
		table,
		columns: columns.as_deref(),
		types: Some(types.as_slice()),
	};
	let mut statements = Vec::new();
	for (name, expr) in std::iter::once(first).chain(conditions) {
		let check = lower(catalog, &target, name, expr, &taken)?;
		if let Some(names) = &mut names {
			names.claim_check(&check.name)?;
		}
		taken.push(check.name.clone());
		statements.push(validate_rows(table, &check));
		statements.push(define_event(table, &check, false));
		statements.push(put_row(table, &check));
	}
	Ok(statements)
}

/// The statements for `ALTER TABLE ... ADD [CONSTRAINT name] CHECK (expr)`: the validation of the
/// rows the table has, then the event and its row.
pub(super) fn lower_add(
	catalog: &dyn BinderCatalog,
	relation: &QualifiedName,
	schema: Option<&str>,
	table: &str,
	name: Option<&str>,
	expr: &PgExpr,
) -> Result<Vec<Expr>, PlanError> {
	let listed = super::listed_table(catalog, schema, table);
	let columns = listed.as_ref().map(TableSchema::column_names);
	let mut names =
		listed.as_ref().map(|listed| Names::of_table(listed, relation_name(schema, table)));
	let taken = names.as_ref().map(Names::constraints).unwrap_or_default();
	let types = listed.as_ref().map(column_types_of).unwrap_or_default();
	let target = Target {
		relation,
		schema,
		table,
		columns: columns.as_deref(),
		types: Some(types.as_slice()),
	};
	let check = lower(catalog, &target, name, expr, &taken)?;
	if let Some(names) = &mut names {
		names.claim_check(&check.name)?;
	}
	Ok(vec![
		validate_rows(table, &check),
		define_event(table, &check, false),
		put_row(table, &check),
	])
}

/// Re-lower an existing PostgreSQL `CHECK` constraint after a column rename, keeping its exact
/// constraint `name` and validating against the post-rename `table` schema.
pub(super) fn lower_renamed_pg(
	catalog: &dyn BinderCatalog,
	relation: &QualifiedName,
	schema: Option<&str>,
	table: &TableSchema,
	name: &str,
	expr: &PgExpr,
) -> Result<Check, PlanError> {
	let columns = table.column_names();
	let types = column_types_of(table);
	let target = Target {
		relation,
		schema,
		table: &table.name,
		columns: Some(&columns),
		types: Some(&types),
	};
	lower(catalog, &target, Some(name), expr, &[])
}

/// The statements that remove the checks of `table` that read `column`, which `DROP COLUMN` drops
/// with the column. A table the catalog does not list has none to remove.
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
		.checks
		.iter()
		.filter(|check| check.columns.iter().any(|read| read == column))
		.map(|check| remove_event(table, &check.name, false))
		.collect()
}

/// The name PostgreSQL gives a check that is not named: `<table>_<column>_check` when the
/// condition reads exactly one column, `<table>_check` otherwise, and the first of that name with
/// `1`, `2`, ... after `check` that `taken` does not hold.
fn generated_name(table: &str, reads: &[String], taken: &[String]) -> String {
	let stem = match reads {
		[column] => format!("{table}_{column}"),
		_ => table.to_owned(),
	};
	let mut name = format!("{stem}_check");
	let mut number = 0;
	while taken.contains(&name) {
		number += 1;
		name = format!("{stem}_check{number}");
	}
	name
}

/// The statement that refuses a write that makes the condition false: the event of the check.
pub(super) fn define_event(table: &str, check: &Check, if_not_exists: bool) -> Expr {
	let violation = Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(
		format!("new row for relation \"{table}\" violates check constraint \"{}\"", check.name)
			.as_str(),
	)))));
	let refused =
		binary(check.condition.clone(), BinaryOperator::Equal, Expr::Literal(Literal::Bool(false)));
	let body = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(refused, violation)],
		close: None,
	}));
	Expr::Define(Box::new(DefineStatement::Event(DefineEventStatement {
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		name: Expr::Idiom(Idiom::field(check.name.as_str())),
		target_table: Expr::Table(TableName::from(table)),
		when: binary(
			param("event"),
			BinaryOperator::NotEqual,
			Expr::Literal(Literal::String(Strand::from("DELETE"))),
		),
		then: vec![body],
		comment: Expr::Literal(Literal::None),
		event_kind: EventKind::Sync,
	})))
}

/// The statement that writes the row that says the event of `check` enforces a constraint. It
/// follows the definition of the event.
pub(super) fn put_row(table: &str, check: &Check) -> Expr {
	metadata::put(
		&Key::event(table, &check.name),
		&Row::Check {
			definition: check.definition.clone(),
		},
	)
}

/// The statement that removes the check `name` of `table`.
pub(super) fn remove_event(table: &str, name: &str, if_exists: bool) -> Expr {
	Expr::Remove(Box::new(RemoveStatement::Event(RemoveEventStatement {
		name: Expr::Idiom(Idiom::field(name)),
		table_name: Expr::Table(TableName::from(table)),
		if_exists,
	})))
}

/// Lower a MySQL `CHECK` constraint (inline column check, table check, or `ALTER TABLE ADD CHECK`)
/// into its enforcement event and `__sql_metadata` check row.
pub(super) fn lower_mysql_check(
	table: &str,
	name: Option<&str>,
	expr: &surrealdb_mysql::ast::expr::Expr,
	taken: &[String],
) -> Result<Check, PlanError> {
	use surrealdb_mysql::ToMySql;
	let condition = crate::lower::write::lower_mysql_expr(expr)?;
	let name = match name {
		Some(n) => n.to_owned(),
		None => {
			let mut num = 1usize;
			loop {
				let candidate = format!("{table}_chk_{num}");
				if !taken.iter().any(|t| t.eq_ignore_ascii_case(&candidate)) {
					break candidate;
				}
				num += 1;
			}
		}
	};
	Ok(Check {
		definition: format!("CHECK ({})", expr.to_mysql_string()),
		name,
		condition,
	})
}

/// The enforcement event for a MySQL `CHECK` constraint, throwing MySQL's error wording
/// (`Check constraint '<name>' is violated.`) so `mywire` maps it to errno 3819.
pub(super) fn define_mysql_event(table: &str, check: &Check, if_not_exists: bool) -> Expr {
	let violation = Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(
		format!("Check constraint '{}' is violated.", check.name).as_str(),
	)))));
	let refused =
		binary(check.condition.clone(), BinaryOperator::Equal, Expr::Literal(Literal::Bool(false)));
	let body = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(refused, violation)],
		close: None,
	}));
	Expr::Define(Box::new(DefineStatement::Event(DefineEventStatement {
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		name: Expr::Idiom(Idiom::field(check.name.as_str())),
		target_table: Expr::Table(TableName::from(table)),
		when: binary(
			param("event"),
			BinaryOperator::NotEqual,
			Expr::Literal(Literal::String(Strand::from("DELETE"))),
		),
		then: vec![body],
		comment: Expr::Literal(Literal::None),
		event_kind: EventKind::Sync,
	})))
}

/// Validate existing rows of `table` against a MySQL `CHECK` constraint before adding it.
pub(super) fn validate_mysql_rows(table: &str, check: &Check) -> Expr {
	let refused =
		binary(check.condition.clone(), BinaryOperator::Equal, Expr::Literal(Literal::Bool(false)));
	let offenders = Expr::Select(Box::new(SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: Expr::Idiom(Idiom::field("id")),
			alias: None,
		})),
		omit: Vec::new(),
		only: false,
		what: vec![Expr::Table(TableName::from(table))],
		with: None,
		cond: Some(Cond(refused)),
		split: None,
		group: None,
		order: None,
		limit: Some(Limit(Expr::Literal(Literal::Integer(1)))),
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let violated = Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(
		format!("Check constraint '{}' is violated.", check.name).as_str(),
	)))));
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			binary(
				call("array::len", vec![offenders]),
				BinaryOperator::MoreThan,
				Expr::Literal(Literal::Integer(0)),
			),
			violated,
		)],
		close: None,
	}))
}

/// A statement that fails as PostgreSQL fails `ADD CONSTRAINT` when a row of `table` is false
/// under the check: `check constraint "name" of relation "t" is violated by some row`.
pub(super) fn validate_rows(table: &str, check: &Check) -> Expr {
	let refused =
		binary(check.condition.clone(), BinaryOperator::Equal, Expr::Literal(Literal::Bool(false)));
	let offenders = Expr::Select(Box::new(SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: Expr::Idiom(Idiom::field("id")),
			alias: None,
		})),
		omit: Vec::new(),
		only: false,
		what: vec![Expr::Table(TableName::from(table))],
		with: None,
		cond: Some(Cond(refused)),
		split: None,
		group: None,
		order: None,
		limit: Some(Limit(Expr::Literal(Literal::Integer(1)))),
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let violated = Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(
		format!(
			"check constraint \"{}\" of relation \"{table}\" is violated by some row",
			check.name
		)
		.as_str(),
	)))));
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			binary(
				call("array::len", vec![offenders]),
				BinaryOperator::MoreThan,
				Expr::Literal(Literal::Integer(0)),
			),
			violated,
		)],
		close: None,
	}))
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::super::lower_pgsql_ddl_with;
	use super::*;
	use crate::catalog::exclusions::ExclusionInfo;
	use crate::catalog::{CheckInfo, ColumnInfo, IndexInfo, MemoryCatalog};

	fn names(taken: &[&str]) -> Vec<String> {
		taken.iter().map(|name| (*name).to_owned()).collect()
	}

	fn reads(columns: &[&str]) -> Vec<String> {
		columns.iter().map(|name| (*name).to_owned()).collect()
	}

	#[test]
	fn an_unnamed_check_is_named_after_the_one_column_it_reads_or_after_the_table() {
		assert_eq!(generated_name("t", &reads(&["a"]), &[]), "t_a_check");
		assert_eq!(generated_name("t", &reads(&["a", "b"]), &[]), "t_check");
		assert_eq!(generated_name("t", &reads(&[]), &[]), "t_check");
	}

	#[test]
	fn a_generated_name_takes_the_smallest_number_that_makes_it_differ() {
		let taken = names(&["t_a_check", "t_a_check1", "t_a_check3"]);
		assert_eq!(generated_name("t", &reads(&["a"]), &taken), "t_a_check2");
		assert_eq!(generated_name("t", &reads(&["b"]), &taken), "t_b_check");
	}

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

	fn held_check(name: &str, columns: &[&str]) -> CheckInfo {
		CheckInfo {
			name: name.to_owned(),
			definition: format!("CHECK ({})", columns.join(" + ")),
			columns: columns.iter().map(|column| (*column).to_owned()).collect(),
		}
	}

	/// `post`, a table that holds two checks, one of them over two columns; and `bare`, a table
	/// that holds none.
	fn database() -> MemoryCatalog {
		MemoryCatalog::new().with_listed_tables(vec![
			table("post", &["id", "version", "likes"]).as_closed().with_checks(vec![
				held_check("CHK_version", &["version"]),
				held_check("CHK_pair", &["version", "likes"]),
			]),
			table("bare", &["id", "a"]).as_closed(),
		])
	}

	fn lowered_exprs(sql: &str, catalog: &dyn BinderCatalog) -> Result<Vec<Expr>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		lower_pgsql_ddl_with(&stmt, catalog)
	}

	/// The text of each statement `exprs` holds, in order: a statement that lowers to several
	/// definitions lowers to one block of them.
	fn statements_of(exprs: &[Expr]) -> Vec<String> {
		exprs
			.iter()
			.flat_map(|expr| {
				if let Expr::Block(block) = expr {
					block.0.iter().map(ToSql::to_sql).collect::<Vec<_>>()
				} else {
					vec![expr.to_sql()]
				}
			})
			.collect()
	}

	/// Whether `text` only keeps the rows of the metadata table, or is the answer that follows
	/// them: no definition of the statement.
	fn keeps_rows(text: &str) -> bool {
		text.contains("__sql_metadata") || text == "NONE"
	}

	/// The text of each definition `exprs` holds, without the statements that keep rows.
	fn definitions(exprs: &[Expr]) -> Vec<String> {
		statements_of(exprs).into_iter().filter(|text| !keeps_rows(text)).collect()
	}

	/// The statements that keep the rows of the metadata table, which `exprs` holds.
	fn row_statements(exprs: &[Expr]) -> Vec<String> {
		statements_of(exprs).into_iter().filter(|text| keeps_rows(text)).collect()
	}

	fn lowered(sql: &str) -> Vec<String> {
		definitions(&lowered_exprs(sql, &database()).unwrap_or_else(|err| panic!("{sql}: {err:?}")))
	}

	/// The statements that keep rows of the metadata table, which `sql` lowers to.
	fn lowered_rows(sql: &str) -> Vec<String> {
		row_statements(
			&lowered_exprs(sql, &database()).unwrap_or_else(|err| panic!("{sql}: {err:?}")),
		)
	}

	fn refusal(sql: &str) -> PlanError {
		match lowered_exprs(sql, &database()) {
			Err(err) => err,
			Ok(exprs) => panic!("{sql} lowered to {exprs:?}"),
		}
	}

	/// The events of `statements`, each as its name and its text.
	fn events(statements: &[String]) -> Vec<(&str, &String)> {
		statements
			.iter()
			.filter_map(|text| {
				let rest = text.strip_prefix("DEFINE EVENT ")?;
				Some((rest.split(' ').next()?, text))
			})
			.collect()
	}

	#[test]
	fn a_check_is_an_event_that_refuses_a_false_condition_after_a_write() {
		let statements =
			lowered("CREATE TABLE t (id integer, v integer, CONSTRAINT c CHECK (v < 9))");
		let events = events(&statements);
		let [(name, text)] = events.as_slice() else {
			panic!("one event expected: {statements:?}");
		};
		assert_eq!(*name, "c");
		assert!(
			text.starts_with("DEFINE EVENT c ON t WHEN $event != 'DELETE' THEN (IF "),
			"{text}"
		);
		assert!(
			text.ends_with(
				"= false THEN THROW 'new row for relation \"t\" violates check constraint \"c\"' \
				 END)"
			),
			"{text}"
		);
	}

	const META: &str = "IF (INFO FOR DATABASE).tables['__sql_metadata'] != NONE";

	#[test]
	fn the_row_of_a_check_follows_its_event_and_the_table_of_rows_is_defined_first() {
		let sql = "CREATE TABLE t (id integer, v integer, CONSTRAINT c CHECK (v < 9))";
		let statements = statements_of(
			&lowered_exprs(sql, &database()).unwrap_or_else(|err| panic!("{sql}: {err:?}")),
		);
		assert_eq!(
			statements[0],
			"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE"
		);
		assert_eq!(
			statements[1],
			format!("{META} {{ {} }}", crate::catalog::metadata::remove_table("t").to_sql())
		);
		let [.., event, row, order, answer] = statements.as_slice() else {
			panic!("{statements:?}");
		};
		assert!(event.starts_with("DEFINE EVENT c ON t "), "{event}");
		assert_eq!(
			row,
			"UPSERT __sql_metadata:['event', 't', 'c'] CONTENT { kind: 'check', table: 't', name: \
			 'c', version: 1, payload: { definition: 'CHECK (v < 9)' } } RETURN NONE"
		);
		assert!(order.starts_with("UPSERT __sql_metadata:['column-order', 't', 't']"), "{order}");
		assert_eq!(answer, "NONE");
	}

	#[test]
	fn a_constraint_added_to_a_table_writes_its_row_and_clears_no_other() {
		let rows = lowered_rows("ALTER TABLE post ADD CONSTRAINT \"CHK_new\" CHECK (likes < 10)");
		assert_eq!(
			rows,
			[
				"DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE",
				"UPSERT __sql_metadata:['event', 'post', 'CHK_new'] CONTENT { kind: 'check', table: \
				 'post', name: 'CHK_new', version: 1, payload: { definition: 'CHECK (likes < 10)' } } \
				 RETURN NONE",
				"NONE"
			]
		);
	}

	#[test]
	fn dropping_a_constraint_removes_its_row_when_the_table_of_rows_is_there() {
		assert_eq!(
			lowered_rows("ALTER TABLE post DROP CONSTRAINT \"CHK_version\""),
			[
				format!(
					"{META} {{ DELETE __sql_metadata:['event', 'post', 'CHK_version'] RETURN NONE }}"
				),
				"NONE".to_owned()
			]
		);
	}

	#[test]
	fn dropping_a_column_removes_the_rows_of_the_checks_that_read_it() {
		let rows = lowered_rows("ALTER TABLE post DROP COLUMN likes");
		assert_eq!(
			rows,
			[
				format!(
					"{META} {{ DELETE __sql_metadata:['event', 'post', 'CHK_pair'] RETURN NONE }}"
				),
				format!(
					"{META} {{ DELETE __sql_metadata:['field', 'post', 'likes'] RETURN NONE }}"
				),
				format!(
					"{META} {{ DELETE __sql_metadata:['collation', 'post', 'likes'] RETURN NONE }}"
				),
				"NONE".to_owned(),
			]
		);
	}

	#[test]
	fn a_check_not_named_takes_the_name_postgresql_gives_it() {
		let statements = lowered(
			"CREATE TABLE t (a integer CHECK (a > 0), b integer, CHECK (a < b), CHECK (a <> 5), \
			 CHECK (b IS NOT NULL))",
		);
		let names: Vec<&str> = events(&statements).iter().map(|(name, _)| *name).collect();
		assert_eq!(names, ["t_a_check", "t_check", "t_a_check1", "t_b_check"]);
	}

	#[test]
	fn the_checks_of_the_columns_are_defined_before_those_of_the_table() {
		let statements = lowered(
			"CREATE TABLE t (a integer, CHECK (a < 9), b integer CHECK (b < 9), CHECK (a > b))",
		);
		let names: Vec<&str> = events(&statements).iter().map(|(name, _)| *name).collect();
		assert_eq!(names, ["t_b_check", "t_a_check", "t_check"]);
	}

	#[test]
	fn if_not_exists_defines_the_event_only_when_the_name_is_free() {
		let statements = lowered("CREATE TABLE IF NOT EXISTS t (a integer, CHECK (a > 0))");
		let events = events(&statements);
		assert!(
			events[0].1.starts_with("DEFINE EVENT IF NOT EXISTS t_a_check ON t "),
			"{statements:?}"
		);
	}

	#[test]
	fn a_check_reads_the_key_even_when_the_table_declares_no_such_column() {
		let statements = lowered("CREATE TABLE t (a integer, CHECK (id > 0))");
		assert_eq!(events(&statements).len(), 1, "{statements:?}");
	}

	#[test]
	fn a_check_that_reads_a_column_the_table_does_not_have_is_an_undefined_column() {
		for sql in [
			"CREATE TABLE t (a integer, CHECK (nope > 0))",
			"CREATE TABLE t (a integer CHECK (a > nope))",
			"ALTER TABLE post ADD CONSTRAINT c CHECK (nope > 0)",
			"ALTER TABLE post ADD COLUMN z integer CHECK (nope > 0)",
		] {
			let err = refusal(sql);
			assert!(
				matches!(&err, PlanError::UndefinedColumn(column) if column == "nope"),
				"{sql}: {err:?}"
			);
		}
	}

	#[test]
	fn what_a_write_cannot_lower_is_refused_and_nothing_is_defined() {
		for sql in [
			"CREATE TABLE t (a text CHECK (a ~ '^x'))",
			"CREATE TABLE t (a integer CHECK (a IN (SELECT 1)))",
			"CREATE TABLE t (a integer, CHECK (EXISTS (SELECT 1)))",
		] {
			let err = refusal(sql);
			assert_eq!(err.pg_sqlstate(), "0A000", "{sql}: {err:?}");
		}
	}

	#[test]
	fn add_constraint_validates_the_rows_and_then_defines_the_event() {
		let statements = lowered("ALTER TABLE post ADD CONSTRAINT \"CHK_new\" CHECK (likes < 10)");
		let [validation, event] = statements.as_slice() else {
			panic!("two statements expected: {statements:?}");
		};
		assert!(
			validation.starts_with("IF array::len((SELECT VALUE id FROM post WHERE "),
			"{validation}"
		);
		assert!(
			validation.ends_with(
				"= false LIMIT 1)) > 0 THEN THROW 'check constraint \"CHK_new\" of relation \"post\" is violated by some row' END"
			),
			"{validation}"
		);
		assert!(event.starts_with("DEFINE EVENT CHK_new ON post WHEN "), "{event}");
	}

	#[test]
	fn add_constraint_over_a_table_the_catalog_does_not_list_is_left_to_the_engine() {
		let empty = MemoryCatalog::new();
		let exprs =
			lowered_exprs("ALTER TABLE anything ADD CHECK (whatever > 0)", &empty).expect("lowers");
		let statements = definitions(&exprs);
		assert_eq!(events(&statements)[0].0, "anything_whatever_check", "{statements:?}");
	}

	#[test]
	fn an_added_check_not_named_avoids_the_names_the_table_holds() {
		let statements = lowered("ALTER TABLE post ADD CHECK (version < 10)");
		assert_eq!(events(&statements)[0].0, "post_version_check");
		let statements = lowered("ALTER TABLE post ADD CHECK (version < likes)");
		assert_eq!(events(&statements)[0].0, "post_check");
	}

	#[test]
	fn a_column_added_with_a_check_defines_the_check_after_the_column() {
		let statements =
			lowered("ALTER TABLE bare ADD COLUMN z integer CONSTRAINT \"CHK_z\" CHECK (z < 5)");
		assert!(statements[0].starts_with("DEFINE FIELD z ON bare "), "{statements:?}");
		assert_eq!(events(&statements)[0].0, "CHK_z");
		assert!(
			statements
				.iter()
				.any(|text| text.starts_with("IF array::len((SELECT VALUE id FROM bare")),
			"{statements:?}"
		);
	}

	#[test]
	fn a_column_added_with_a_check_and_a_default_is_refused() {
		let err = refusal("ALTER TABLE bare ADD COLUMN z integer DEFAULT 1 CHECK (z < 5)");
		assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{err:?}");
	}

	#[test]
	fn drop_constraint_removes_the_event_of_a_check() {
		assert_eq!(
			lowered("ALTER TABLE post DROP CONSTRAINT \"CHK_version\""),
			["REMOVE EVENT CHK_version ON post"]
		);
		assert_eq!(
			lowered("ALTER TABLE post DROP CONSTRAINT IF EXISTS \"CHK_version\""),
			["REMOVE EVENT IF EXISTS CHK_version ON post"]
		);
		assert!(lowered("ALTER TABLE post DROP CONSTRAINT IF EXISTS nope").is_empty());
		let err = refusal("ALTER TABLE post DROP CONSTRAINT nope");
		assert!(matches!(err, PlanError::UndefinedConstraint { .. }), "{err:?}");
	}

	#[test]
	fn drop_column_removes_the_checks_that_read_the_column() {
		let statements = lowered("ALTER TABLE post DROP COLUMN likes");
		assert_eq!(statements, ["REMOVE EVENT CHK_pair ON post", "REMOVE FIELD likes ON post"]);
		let statements = lowered("ALTER TABLE post DROP COLUMN version");
		assert_eq!(
			statements,
			[
				"REMOVE EVENT CHK_version ON post",
				"REMOVE EVENT CHK_pair ON post",
				"REMOVE FIELD version ON post"
			]
		);
		assert_eq!(lowered("ALTER TABLE bare DROP COLUMN a"), ["REMOVE FIELD a ON bare"]);
	}

	#[test]
	fn the_statements_after_a_create_table_of_the_request_see_its_checks() {
		let empty = MemoryCatalog::new().with_listed_tables(vec![table("other", &["id"])]);
		let mut staged = StagedCatalog::new(&empty);
		let created =
			lowered_exprs("CREATE TABLE t (a integer, CONSTRAINT c CHECK (a > 0))", &staged)
				.expect("lowers");
		staged.stage(&created);
		let listed = staged.constraint_tables();
		let t = listed.iter().find(|table| table.name == "t").expect("t is listed");
		assert_eq!(t.checks.len(), 1);
		assert_eq!(
			(t.checks[0].name.as_str(), t.checks[0].columns.as_slice()),
			("c", ["a".to_owned()].as_slice())
		);
		let dropped = lowered_exprs("ALTER TABLE t DROP CONSTRAINT c", &staged).expect("lowers");
		assert_eq!(definitions(&dropped), ["REMOVE EVENT c ON t"]);
		staged.stage(&dropped);
		let listed = staged.constraint_tables();
		assert!(listed.iter().find(|table| table.name == "t").is_some_and(|t| t.checks.is_empty()));
	}

	#[test]
	fn a_check_defined_over_a_table_the_catalog_lists_joins_its_checks() {
		let catalog = database();
		let mut staged = StagedCatalog::new(&catalog);
		let added = lowered_exprs(
			"ALTER TABLE post ADD CONSTRAINT \"CHK_new\" CHECK (likes < 10)",
			&staged,
		)
		.expect("lowers");
		staged.stage(&added);
		let removed = lowered_exprs("ALTER TABLE post DROP CONSTRAINT \"CHK_version\"", &staged)
			.expect("lowers");
		staged.stage(&removed);
		let listed = staged.constraint_tables();
		let post = listed.iter().find(|table| table.name == "post").expect("post is listed");
		let mut names: Vec<&str> = post.checks.iter().map(|check| check.name.as_str()).collect();
		names.sort_unstable();
		assert_eq!(names, ["CHK_new", "CHK_pair"]);
	}

	fn refusal_of(sql: &str, catalog: &dyn BinderCatalog) -> PlanError {
		match lowered_exprs(sql, catalog) {
			Err(err) => err,
			Ok(exprs) => panic!("{sql} lowered to {exprs:?}"),
		}
	}

	/// What a refusal says and the SQLSTATE it carries.
	fn said(error: &PlanError) -> (String, &'static str) {
		(error.to_string(), error.pg_sqlstate())
	}

	#[test]
	fn two_checks_of_a_new_table_with_one_name_are_one_duplicate_check() {
		let error = refusal(
			"CREATE TABLE t (id integer, CONSTRAINT c CHECK (id > 0), CONSTRAINT c CHECK (id < 9))",
		);
		assert_eq!(said(&error), ("check constraint \"c\" already exists".to_owned(), "42710"));
		let error = refusal(
			"CREATE TABLE t (id integer CONSTRAINT c CHECK (id > 0), CONSTRAINT c CHECK (id < 9))",
		);
		assert_eq!(said(&error), ("check constraint \"c\" already exists".to_owned(), "42710"));
	}

	#[test]
	fn a_check_and_an_exclusion_of_a_new_table_with_one_name_are_a_duplicate_constraint() {
		for sql in [
			"CREATE TABLE t (a integer, CONSTRAINT c EXCLUDE (a WITH =), CONSTRAINT c CHECK (a > 0))",
			"CREATE TABLE t (a integer, CONSTRAINT c CHECK (a > 0), CONSTRAINT c EXCLUDE (a WITH =))",
		] {
			assert_eq!(
				said(&refusal(sql)),
				("constraint \"c\" for relation \"t\" already exists".to_owned(), "42710"),
				"{sql}"
			);
		}
	}

	#[test]
	fn a_constraint_of_a_table_in_another_schema_is_named_without_the_schema() {
		let error = refusal(
			"CREATE TABLE shop.t (a integer, CONSTRAINT c CHECK (a > 0), CONSTRAINT c EXCLUDE (a WITH =))",
		);
		assert_eq!(
			said(&error),
			("constraint \"c\" for relation \"t\" already exists".to_owned(), "42710")
		);
	}

	#[test]
	fn an_unnamed_exclusion_avoids_the_name_a_check_is_given() {
		let statements = lowered(
			"CREATE TABLE t (a integer, CONSTRAINT t_a_excl CHECK (a > 0), EXCLUDE (a WITH =))",
		);
		let indexes: Vec<&String> =
			statements.iter().filter(|text| text.starts_with("DEFINE INDEX ")).collect();
		assert!(
			indexes.iter().any(|text| text.starts_with("DEFINE INDEX t_a_excl1 ON t")),
			"{statements:?}"
		);
	}

	#[test]
	fn a_statement_that_creates_a_table_that_is_there_defines_nothing_and_names_nothing_twice() {
		let catalog = database();
		let sql = "CREATE TABLE IF NOT EXISTS post (id integer, a integer, CONSTRAINT c CHECK (a > 0), \
		           CONSTRAINT c CHECK (a < 9))";
		assert!(lowered_exprs(sql, &catalog).is_ok(), "{sql}");
		let error = refusal_of(
			"CREATE TABLE IF NOT EXISTS fresh (id integer, a integer, CONSTRAINT c CHECK (a > 0), \
			 CONSTRAINT c CHECK (a < 9))",
			&catalog,
		);
		assert_eq!(said(&error), ("check constraint \"c\" already exists".to_owned(), "42710"));
	}

	#[test]
	fn a_check_added_with_the_name_of_a_constraint_of_the_table_is_a_duplicate_constraint() {
		let held = MemoryCatalog::new().with_listed_tables(vec![
			table("t", &["id", "a", "b"])
				.as_closed()
				.with_checks(vec![held_check("c", &["a"])])
				.with_indexes(vec![IndexInfo {
					name: "x".to_owned(),
					columns: vec!["b".to_owned()],
					unique: true,
					..Default::default()
				}])
				.with_exclusions(vec![ExclusionInfo {
					name: "x".to_owned(),
					method: "btree".to_owned(),
					columns: vec!["b".to_owned()],
				}]),
		]);
		for (sql, name) in [
			("ALTER TABLE t ADD CONSTRAINT c CHECK (b > 0)", "c"),
			("ALTER TABLE t ADD CONSTRAINT x CHECK (a > 0)", "x"),
			("ALTER TABLE t ADD CONSTRAINT t_pkey CHECK (a > 0)", "t_pkey"),
			("ALTER TABLE t ADD COLUMN d integer CONSTRAINT c CHECK (d > 0)", "c"),
		] {
			assert_eq!(
				said(&refusal_of(sql, &held)),
				(format!("constraint \"{name}\" for relation \"t\" already exists"), "42710"),
				"{sql}"
			);
		}
		let error = refusal_of(
			"ALTER TABLE t ADD CONSTRAINT n CHECK (a > 0), ADD CONSTRAINT n CHECK (b > 0)",
			&held,
		);
		assert_eq!(
			said(&error),
			("constraint \"n\" for relation \"t\" already exists".to_owned(), "42710"),
			"the checks of one statement see each other"
		);
	}

	#[test]
	fn an_index_that_enforces_no_constraint_does_not_hold_the_name_of_a_check() {
		let held = MemoryCatalog::new().with_listed_tables(vec![
			table("t", &["id", "a"]).as_closed().with_indexes(vec![IndexInfo {
				name: "t_a_idx".to_owned(),
				columns: vec!["a".to_owned()],
				unique: false,
				..Default::default()
			}]),
		]);
		assert!(lowered_exprs("ALTER TABLE t ADD CONSTRAINT t_a_idx CHECK (a > 0)", &held).is_ok());
	}

	#[test]
	fn a_condition_that_is_not_a_boolean_is_refused_by_each_statement_that_defines_a_check() {
		let mut typed = ColumnInfo::new("n", 1);
		typed.data_type = Some("integer".to_owned());
		let held = MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new("t", vec![ColumnInfo::new("id", 0), typed])
				.with_schema("public")
				.as_closed(),
		]);
		for sql in [
			"CREATE TABLE u (a integer CHECK (a))",
			"CREATE TABLE u (a INT CHECK (a))",
			"CREATE TABLE u (a integer, CHECK (a + 1))",
			"CREATE TABLE u (a serial, CONSTRAINT c CHECK (a))",
			"ALTER TABLE t ADD CONSTRAINT k CHECK (n)",
			"ALTER TABLE t ADD CHECK (n * 2)",
			"ALTER TABLE t ADD COLUMN x integer CHECK (x)",
		] {
			assert_eq!(
				said(&refusal_of(sql, &held)),
				("argument of CHECK must be type boolean, not type integer".to_owned(), "42804"),
				"{sql}"
			);
		}
		for sql in [
			"CREATE TABLE u (a boolean CHECK (a))",
			"CREATE TABLE u (a integer CHECK (a > 0), b text CHECK (b <> ''))",
			"CREATE TABLE u (a posint CHECK (a))",
			"ALTER TABLE t ADD CONSTRAINT k CHECK (n > 0)",
			"ALTER TABLE t ADD COLUMN x boolean CHECK (x)",
			"ALTER TABLE t ADD COLUMN x unknown_type CHECK (x)",
		] {
			assert!(lowered_exprs(sql, &held).is_ok(), "{sql}");
		}
	}

	#[test]
	fn a_statement_or_action_that_postgresql_skips_does_not_read_the_condition() {
		let mut typed = ColumnInfo::new("n", 1);
		typed.data_type = Some("integer".to_owned());
		let held = MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new("t", vec![ColumnInfo::new("id", 0), typed])
				.with_schema("public")
				.as_closed(),
		]);
		for sql in [
			"CREATE TABLE IF NOT EXISTS t (a integer CHECK (a))",
			"CREATE TABLE IF NOT EXISTS t (a integer, CHECK (a + 1))",
			"ALTER TABLE IF EXISTS gone ADD CHECK (1)",
			"ALTER TABLE IF EXISTS gone ADD CONSTRAINT k CHECK (n)",
			"ALTER TABLE IF EXISTS gone ADD COLUMN x integer CHECK (x)",
			"ALTER TABLE t ADD COLUMN IF NOT EXISTS n boolean CHECK (n)",
			"ALTER TABLE t ADD COLUMN IF NOT EXISTS n integer CHECK (n)",
		] {
			assert!(lowered_exprs(sql, &held).is_ok(), "{sql}");
		}
		for sql in [
			"CREATE TABLE IF NOT EXISTS fresh (a integer CHECK (a))",
			"ALTER TABLE IF EXISTS t ADD CONSTRAINT k CHECK (n)",
			"ALTER TABLE IF EXISTS t ADD COLUMN x integer CHECK (x)",
			"ALTER TABLE t ADD COLUMN IF NOT EXISTS x integer CHECK (x)",
		] {
			assert_eq!(refusal_of(sql, &held).pg_sqlstate(), "42804", "{sql}");
		}
	}

	#[test]
	fn a_condition_is_judged_in_a_database_that_lists_no_table() {
		let empty = MemoryCatalog::new();
		for sql in [
			"CREATE TABLE u (a INT CHECK (a))",
			"CREATE TABLE u (a smallint, b bigint, CHECK (a + b))",
		] {
			assert_eq!(refusal_of(sql, &empty).pg_sqlstate(), "42804", "{sql}");
		}
		assert!(lowered_exprs("CREATE TABLE u (a INT CHECK (a > 0))", &empty).is_ok());
	}

	#[test]
	fn a_string_constant_condition_is_judged_as_the_boolean_it_names() {
		let always = lowered("CREATE TABLE t (a integer, CONSTRAINT c CHECK ('yes'))");
		assert!(events(&always)[0].1.contains("(IF true = false THEN"), "{always:?}");
		let never = lowered("CREATE TABLE t (a integer, CONSTRAINT c CHECK ('no'))");
		assert!(events(&never)[0].1.contains("(IF false = false THEN"), "{never:?}");
		let error = refusal("CREATE TABLE t (a integer, CHECK ('maybe'))");
		assert_eq!(
			said(&error),
			("invalid input syntax for type: boolean: \"maybe\"".to_owned(), "22P02")
		);
	}
}
