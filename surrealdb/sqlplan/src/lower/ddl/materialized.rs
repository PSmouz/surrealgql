//! `CREATE MATERIALIZED VIEW` and `REFRESH MATERIALIZED VIEW`: a materialized view is an ordinary
//! table that a stored function fills from the view's query.
//!
//! The table is `SCHEMAFULL` with a field for every column the query selects, typed as the column
//! of PostgreSQL would be, and it carries no comment: a row of the metadata table describes it
//! ([`crate::catalog::materialized`]). The stored function empties the table and inserts the rows
//! of the query into it as one statement, so a refresh that fails leaves the rows of the last fill.
//! Creating the view and refreshing it both call that function: the query is lowered once, here.
//!
//! The query is the one a view takes ([`lower_pgsql_view_query`]): the columns, the filter and the
//! groups over one table. A write to a table the query reads reaches the materialized view only
//! when it is refreshed.

use std::collections::BTreeSet;

use surrealdb_expr::expr::computed_deps::extract_computed_deps;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::permission::Permission;
use surrealdb_expr::expr::statements::alter::{AlterKind, AlterTableStatement};
use surrealdb_expr::expr::statements::define::{
	DefineDefault, DefineFieldStatement, DefineFunctionStatement, DefineKind, DefineStatement,
	DefineTableStatement, FunctionSecurity, SqlType, SqlTypeDialect,
};
use surrealdb_expr::expr::statements::remove::{RemoveFunctionStatement, RemoveStatement};
use surrealdb_expr::expr::statements::{
	AlterStatement, DeleteStatement, InsertStatement, SelectStatement,
};
use surrealdb_expr::expr::table_type::TableType;
use surrealdb_expr::expr::{
	Block, Data, Expr, Field, Fields, Function, FunctionCall, Idiom, Kind, Literal, Output, Part,
};
use surrealdb_pgsql::ast::expr::QualifiedName;
use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, AlterTableStmt, CreateViewStmt, DropObjectType, DropStmt,
	MaterializedViewClauses, RefreshMaterializedViewStmt, Statement,
};
use surrealdb_strand::{Strand, TableName};

use super::{declared_sql_type, holds_object, listed_table};
use crate::catalog::metadata::{self, Key};
use crate::catalog::{
	BinderCatalog, MaterializedViewInfo, Relation, RelationKind, TableSchema, ViewReads,
	refresh_function_name,
};
use crate::error::PlanError;
use crate::lower::foreign_key::engine_column_shape;
use crate::lower::write::{ViewQuery, lower_pgsql_view_query};

/// The kind and the declared SQL type of a column of a materialized view.
struct Typed {
	kind: Kind,
	sql_type: Option<SqlType>,
}

/// Lower `CREATE MATERIALIZED VIEW`: the table, one field for each column the query selects, the
/// function that fills it, and a call of that function unless the view is created `WITH NO DATA`.
///
/// `IF NOT EXISTS` over a relation of that name that the catalog lists changes nothing, so the
/// rows of an existing view are not replaced.
pub(super) fn lower_create(
	view: &CreateViewStmt,
	clauses: &MaterializedViewClauses,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, name) = crate::namespace::resolve_pgsql_table_name(&view.name.parts, Some(catalog))?;
	let view_name = name.as_str();
	check_clauses(clauses)?;
	// The columns of the tables the query reads are typed from the schema, which a catalog that
	// records what it is asked reads once it is asked to defer.
	catalog.defers_schema_checks();
	if clauses.if_not_exists && matches!(catalog.relation(view_name), Relation::Is(_)) {
		return Ok(Vec::new());
	}
	let query = lower_pgsql_view_query(&view.query, &view.columns, catalog)
		.map_err(|refusal| super::name_materialized_view_refusal(refusal, true))?;

	let sources: Vec<String> = query.what.iter().map(|source| source.as_str().to_owned()).collect();
	let table = DefineTableStatement {
		name: Expr::Table(TableName::from(view_name)),
		kind: if clauses.if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		full: true,
		table_type: TableType::Normal,
		..Default::default()
	};
	let row = MaterializedViewInfo {
		sources,
		reads: query_reads(&query),
		columns: output_columns(&query),
		sql: Some(surrealdb_pgsql::ToPgSql::to_pgsql_string(view.query.as_ref())),
	}
	.row();
	let mut exprs = vec![
		Expr::Define(Box::new(DefineStatement::Table(table))),
		metadata::put(&Key::table(view_name), &row),
	];
	for field in column_fields(&query, view_name, catalog) {
		exprs.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field)))));
	}
	exprs.push(define_refresh_function(view_name, &query));
	if clauses.with_data != Some(false) {
		exprs.push(call_refresh_function(view_name));
	}
	Ok(exprs)
}

/// Refuse the clauses of a `CREATE MATERIALIZED VIEW` that name a storage the database does not
/// have. The only access method is `heap` and the only tablespace `pg_default`, naming either
/// changes nothing, and the storage parameters tune a layout the engine does not have, so they are
/// read and set aside.
fn check_clauses(clauses: &MaterializedViewClauses) -> Result<(), PlanError> {
	if let Some(method) = clauses.access_method.as_deref().filter(|method| *method != "heap") {
		return Err(PlanError::UnsupportedStatement(format!(
			"CREATE MATERIALIZED VIEW ... USING {method} is not supported: heap is the access \
			 method"
		)));
	}
	if let Some(tablespace) =
		clauses.tablespace.as_deref().filter(|tablespace| *tablespace != "pg_default")
	{
		return Err(PlanError::UnsupportedStatement(format!(
			"CREATE MATERIALIZED VIEW ... TABLESPACE {tablespace} is not supported: pg_default is \
			 the tablespace"
		)));
	}
	Ok(())
}

/// Lower `REFRESH MATERIALIZED VIEW` against `catalog`: the checks PostgreSQL makes before it
/// refreshes, then a call of the function that fills the table.
///
/// A view that does not exist is `42P01`, a plain view is `42809`, and a table is `0A000`, as in
/// PostgreSQL. A catalog that does not say whether the relation exists leaves that check to the
/// engine: an `ALTER TABLE` that changes nothing fails for a table that is not there, and the
/// call fails for a table that has no such function.
///
/// `WITH NO DATA` empties the view and leaves it readable, which is the one way it differs from
/// PostgreSQL's, whose view then refuses to be read until it is refreshed. `CONCURRENTLY` does
/// not keep readers of the old rows waiting, and it takes a view with no unique index.
pub(super) fn lower_refresh(
	refresh: &RefreshMaterializedViewStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, table) =
		crate::namespace::resolve_pgsql_table_name(&refresh.name.parts, Some(catalog))?;
	let name = refresh.name.parts.last().map_or(table.as_str(), String::as_str);
	let empties = refresh.with_data == Some(false);
	match catalog.relation(&table) {
		Relation::Is(RelationKind::MaterializedView) => Ok(vec![if empties {
			empty_table(&table)
		} else {
			call_refresh_function(&table)
		}]),
		Relation::Unknown => {
			let mut exprs =
				vec![Expr::Alter(Box::new(AlterStatement::Table(AlterTableStatement {
					name: Expr::Table(TableName::from(table.as_str())),
					if_exists: false,
					schemafull: AlterKind::None,
					permissions: None,
					changefeed: AlterKind::None,
					comment: AlterKind::None,
					compact: false,
					kind: None,
					inline_edges_cap: AlterKind::None,
					inline_refs_cap: AlterKind::None,
					migrate: None,
				})))];
			exprs.push(if empties {
				empty_table(&table)
			} else {
				call_refresh_function(&table)
			});
			Ok(exprs)
		}
		Relation::Is(RelationKind::View) => Err(PlanError::WrongObjectType(format!(
			"\"{name}\" is not a table or materialized view"
		))),
		// PostgreSQL words this as a feature error, not a wrong object type.
		Relation::Is(RelationKind::Table) => {
			Err(PlanError::UnsupportedStatement(format!("\"{name}\" is not a materialized view")))
		}
		Relation::Absent => Err(PlanError::UndefinedTable(table)),
	}
}

/// Refuse a statement that writes to a materialized view, which only `REFRESH MATERIALIZED VIEW`
/// changes: `INSERT`, `UPDATE` and `DELETE` are `cannot change materialized view`, `TRUNCATE` is
/// a statement about a table, and all are `42809` as in PostgreSQL.
///
/// A catalog that does not say what the target is (`Relation::Unknown`) refuses nothing.
pub(super) fn refuse_write(stmt: &Statement, catalog: &dyn BinderCatalog) -> Result<(), PlanError> {
	let is_materialized = |name: &QualifiedName| {
		crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog)).is_ok_and(
			|(_, table)| catalog.relation(&table) == Relation::Is(RelationKind::MaterializedView),
		)
	};
	let is_virtual_view = |name: &QualifiedName| {
		crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog)).is_ok_and(
			|(_, table)| catalog.sql_view(None, &table).is_some_and(|sv| sv.virtual_view),
		)
	};
	let shown = |name: &QualifiedName| name.parts.last().cloned().unwrap_or_default();
	let check_target = |name: &QualifiedName| -> Result<(), PlanError> {
		if is_materialized(name) {
			return Err(cannot_change(&shown(name)));
		}
		if is_virtual_view(name) {
			return Err(PlanError::WrongObjectType(format!(
				"cannot change view \"{}\"",
				shown(name)
			)));
		}
		Ok(())
	};
	match stmt {
		Statement::Insert(insert) => check_target(&insert.relation),
		Statement::Update(update) => check_target(&update.relation),
		Statement::Delete(delete) => check_target(&delete.relation),
		Statement::Truncate(truncate) => {
			if let Some(name) =
				truncate.tables.iter().find(|name| is_materialized(name) || is_virtual_view(name))
			{
				return Err(PlanError::WrongObjectType(format!(
					"\"{}\" is not a table",
					shown(name)
				)));
			}
			Ok(())
		}
		Statement::Copy(_)
		| Statement::Select(_)
		| Statement::CreateTable(_)
		| Statement::CreateTableAs(_)
		| Statement::CreateIndex(_)
		| Statement::CreateView(_)
		| Statement::RefreshMaterializedView(_)
		| Statement::AlterTable(_)
		| Statement::CreateSchema(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateType(_)
		| Statement::AlterType(_)
		| Statement::CreateDomain(_)
		| Statement::CreateSequence(_)
		| Statement::AlterSequence(_)
		| Statement::AlterDomain(_)
		| Statement::CreateCompositeType(_)
		| Statement::CreateExtension(_)
		| Statement::Drop(_)
		| Statement::CommentOn(_)
		| Statement::Grant(_)
		| Statement::Revoke(_)
		| Statement::CreatePolicy(_)
		| Statement::AlterPolicy(_)
		| Statement::DropPolicy(_)
		| Statement::CreateRole(_)
		| Statement::AlterRole(_)
		| Statement::DropRole(_)
		| Statement::Do(_)
		| Statement::AlterIndex(_)
		| Statement::Transaction(_)
		| Statement::Set(_)
		| Statement::Show(_)
		| Statement::Reset(_)
		| Statement::Discard(_)
		| Statement::Explain(_)
		| Statement::Prepare(_)
		| Statement::Execute(_)
		| Statement::Deallocate(_)
		| Statement::CreatePropertyGraph(_)
		| Statement::DropPropertyGraph(_)
		| Statement::Unsupported(_)
		| Statement::Empty => Ok(()),
	}
}

fn cannot_change(name: &str) -> PlanError {
	PlanError::WrongObjectType(format!("cannot change materialized view \"{name}\""))
}

/// Refuse `ALTER TABLE` of a materialized view, whose columns are those of its query and whose
/// rows are its refresh's: PostgreSQL words each action as `ALTER action ... cannot be performed
/// on relation` (`42809`). A catalog that does not say what the target is refuses nothing.
pub(super) fn refuse_alter(
	alter: &AlterTableStmt,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	let Ok((_, table)) =
		crate::namespace::resolve_pgsql_table_name(&alter.name.parts, Some(catalog))
	else {
		return Ok(());
	};
	if catalog.relation(&table) != Relation::Is(RelationKind::MaterializedView) {
		return Ok(());
	}
	let shown = alter.name.parts.last().map_or(table.as_str(), String::as_str);
	for action in &alter.actions {
		let what = match action {
			AlterTableAction::AddColumn {
				..
			} => "ADD COLUMN",
			AlterTableAction::DropColumn {
				..
			} => "DROP COLUMN",
			AlterTableAction::AlterColumnType {
				..
			} => "ALTER COLUMN TYPE",
			AlterTableAction::SetDefault {
				..
			} => "ALTER COLUMN SET DEFAULT",
			AlterTableAction::DropDefault {
				..
			} => "ALTER COLUMN DROP DEFAULT",
			AlterTableAction::SetNotNull {
				..
			} => "ALTER COLUMN SET NOT NULL",
			AlterTableAction::DropNotNull {
				..
			} => "ALTER COLUMN DROP NOT NULL",
			AlterTableAction::AddGeneratedIdentity {
				..
			} => "ALTER COLUMN ADD GENERATED",
			AlterTableAction::SetGeneratedIdentity {
				..
			} => "ALTER COLUMN SET GENERATED",
			AlterTableAction::DropIdentity {
				..
			} => "ALTER COLUMN DROP IDENTITY",
			AlterTableAction::AddConstraint(_) => "ADD CONSTRAINT",
			AlterTableAction::DropConstraint {
				..
			} => "DROP CONSTRAINT",
			AlterTableAction::RenameColumn {
				..
			}
			| AlterTableAction::RenameConstraint {
				..
			}
			| AlterTableAction::RenameTable {
				..
			}
			| AlterTableAction::EnableRowLevelSecurity
			| AlterTableAction::DisableRowLevelSecurity
			| AlterTableAction::ForceRowLevelSecurity
			| AlterTableAction::NoForceRowLevelSecurity
			| AlterTableAction::Unsupported {
				..
			} => continue,
		};
		return Err(PlanError::WrongObjectType(format!(
			"ALTER action {what} cannot be performed on relation \"{shown}\""
		)));
	}
	Ok(())
}

/// What `DROP TABLE` does about the materialized views that read the tables it drops. PostgreSQL
/// refuses the drop (`2BP01`) while one reads a table, and with `CASCADE` it drops that view too,
/// as the statements returned here do, before the tables go.
///
/// A view that is dropped by the same statement is no dependent, and a catalog that lists no
/// table has no view to name.
pub(super) fn drop_dependents(
	drop: &DropStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	if drop.object_type != DropObjectType::Table {
		return Ok(Vec::new());
	}
	let listed = catalog.constraint_tables();
	let mut dropped = Vec::with_capacity(drop.names.len());
	for name in &drop.names {
		let (_, table) = crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
		dropped.push(table);
	}
	let mut dependents: Vec<&TableSchema> = Vec::new();
	for (name, table) in drop.names.iter().zip(&dropped) {
		for view in listed
			.iter()
			.filter(|view| view.materialized && view.view_over.contains(table))
			.filter(|view| !dropped.contains(&view.name))
		{
			if !drop.cascade {
				let shown = name.parts.last().map_or(table.as_str(), String::as_str);
				return Err(PlanError::WrongObjectType(format!(
					"cannot drop table {shown} because other objects depend on it"
				)));
			}
			if !dependents.iter().any(|seen| seen.name == view.name) {
				dependents.push(view);
			}
		}
	}
	let mut exprs = Vec::with_capacity(dependents.len() * 2);
	for view in dependents {
		exprs.push(Expr::Remove(Box::new(RemoveStatement::Table(
			surrealdb_expr::expr::statements::remove::RemoveTableStatement {
				name: Expr::Table(TableName::from(view.name.as_str())),
				if_exists: true,
				expunge: false,
			},
		))));
		exprs.push(remove_refresh_function(&view.name));
	}
	Ok(exprs)
}

/// The statement that removes the function that fills the materialized view `table`; it does
/// nothing when there is none.
pub(super) fn remove_refresh_function(table: &str) -> Expr {
	Expr::Remove(Box::new(RemoveStatement::Function(RemoveFunctionStatement {
		name: Strand::from(refresh_function_name(table)),
		if_exists: true,
	})))
}

/// The names of the columns `query` selects, in the order of its select list; none when it selects
/// `*`, whose columns the query does not name.
fn output_columns(query: &ViewQuery) -> Vec<String> {
	let Fields::Select(items) = &query.fields else {
		return Vec::new();
	};
	let mut names: Vec<String> = Vec::with_capacity(items.len());
	for item in items {
		let Field::Single(Selector {
			expr,
			alias,
		}) = item
		else {
			return Vec::new();
		};
		let Some(name) = alias.as_ref().and_then(Idiom::field_name).or_else(|| read_of(expr))
		else {
			return Vec::new();
		};
		if !names.iter().any(|existing| existing == name) {
			names.push(name.to_owned());
		}
	}
	names
}

/// What `query` reads of the rows of the tables it reads: the fields its projection, its filter
/// and its group keys name, each by the field its path starts with, and whether that is all. It is
/// not for a `*`, which takes every field a row has, and not for an expression whose reads cannot
/// be named.
fn query_reads(query: &ViewQuery) -> ViewReads {
	let mut complete = true;
	let mut exprs: Vec<&Expr> = query.cond.iter().map(|cond| &cond.0).collect();
	match &query.fields {
		Fields::Value(selector) => exprs.push(&selector.expr),
		Fields::Select(items) => {
			for item in items {
				match item {
					Field::All => complete = false,
					Field::Single(selector) => exprs.push(&selector.expr),
				}
			}
		}
	}
	let mut columns = BTreeSet::new();
	for expr in exprs {
		let reads = extract_computed_deps(expr);
		complete &= reads.is_complete;
		columns.extend(reads.fields);
	}
	for group in query.group.iter().flat_map(|groups| &groups.0) {
		if let Some(Part::Field(name)) = group.0.0.first() {
			columns.insert(name.as_str().to_owned());
		} else {
			complete = false;
		}
	}
	ViewReads {
		columns: columns.into_iter().collect(),
		complete,
	}
}

/// `DELETE table`, which returns nothing.
pub(super) fn empty_table(table: &str) -> Expr {
	Expr::Delete(Box::new(DeleteStatement {
		what: vec![Expr::Table(TableName::from(table))],
		output: Some(Output::None),
		..Default::default()
	}))
}

/// The call of the function that fills the table of the materialized view `table`.
fn call_refresh_function(table: &str) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Custom(refresh_function_name(table)),
		arguments: Vec::new(),
	}))
}

/// `DEFINE FUNCTION`: empty the table, then insert the rows of `query` into it. The function runs
/// with the permissions of its caller, and replaces one an earlier view of the same name left.
fn define_refresh_function(table: &str, query: &ViewQuery) -> Expr {
	let select = Expr::Select(Box::new(SelectStatement {
		fields: query.fields.clone(),
		omit: Vec::new(),
		only: false,
		what: query.what.iter().map(|source| Expr::Table(source.clone())).collect(),
		with: None,
		cond: query.cond.clone(),
		split: None,
		group: query.group.clone(),
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let insert = Expr::Insert(Box::new(InsertStatement {
		into: Some(Expr::Table(TableName::from(table))),
		data: Data::SingleExpression(select),
		ignore: false,
		update: None,
		output: Some(Output::None),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	}));
	Expr::Define(Box::new(DefineStatement::Function(DefineFunctionStatement {
		kind: DefineKind::Overwrite,
		name: Strand::from(refresh_function_name(table)),
		args: Vec::new(),
		block: Block(vec![empty_table(table), insert]),
		comment: Expr::Literal(Literal::None),
		permissions: Permission::Full,
		returns: None,
		graphql_alias: None,
		graphql_deprecated: None,
		security: FunctionSecurity::Invoker,
	})))
}

/// One field of the table for each column `query` selects.
///
/// A column that reads a column of the table is typed as that column is, with its declared SQL
/// type. An aggregate has the type PostgreSQL gives it: a `count` is a `bigint`, a sum an integer
/// sum a `bigint` and the sum of `bigint` values a `numeric`, a minimum and a maximum the type of
/// their column, and a mean a float. Any other item has no type of its own and holds any value.
fn column_fields(
	query: &ViewQuery,
	table: &str,
	catalog: &dyn BinderCatalog,
) -> Vec<DefineFieldStatement> {
	let Fields::Select(items) = &query.fields else {
		return Vec::new();
	};
	let [source] = query.what.as_slice() else {
		return Vec::new();
	};
	let source = source.as_str();
	let listed = listed_table(catalog, None, source);
	let typed = |column: &str| source_column(catalog, listed.as_ref(), source, column);
	let mut columns: Vec<(String, Typed)> = Vec::new();
	let mut put = |name: &str, typed: Typed| match columns
		.iter_mut()
		.find(|(existing, _)| existing == name)
	{
		Some(slot) => slot.1 = typed,
		None => columns.push((name.to_owned(), typed)),
	};
	for item in items {
		match item {
			Field::All => {
				let names = listed.as_ref().map_or_else(Vec::new, TableSchema::column_names);
				for column in names {
					if let Some(column_type) = typed(&column) {
						put(&column, column_type);
					}
				}
			}
			Field::Single(Selector {
				expr,
				alias,
			}) => {
				let Some(name) =
					alias.as_ref().and_then(Idiom::field_name).or_else(|| read_of(expr))
				else {
					continue;
				};
				let column_type = match read_of(expr) {
					Some(read) => typed(read),
					None => aggregate_type(expr, &typed),
				};
				put(
					name,
					column_type.unwrap_or(Typed {
						kind: Kind::Any,
						sql_type: None,
					}),
				);
			}
		}
	}
	columns
		.into_iter()
		.map(|(name, column_type)| DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(name.as_str())),
			what: Expr::Table(TableName::from(table)),
			flexible: holds_object(&column_type.kind),
			field_kind: Some(column_type.kind),
			sql_type: column_type.sql_type,
			kind: DefineKind::Default,
			default: DefineDefault::None,
			..Default::default()
		})
		.collect()
}

/// The type of column `column` of the table `source`, when the catalog declares it.
fn source_column(
	catalog: &dyn BinderCatalog,
	listed: Option<&TableSchema>,
	source: &str,
	column: &str,
) -> Option<Typed> {
	let kind = engine_column_shape(catalog, source, column)?.kind?;
	let sql_type = listed
		.and_then(|table| table.find_column(column, false))
		.and_then(|info| info.declared.as_ref())
		.map(|declared| SqlType {
			dialect: declared.dialect(),
			text: declared.canonical_text(),
		});
	Some(Typed {
		kind,
		sql_type,
	})
}

/// The column of the row that `expr` reads as it is: a field, or the key of the record id for
/// `record::id(id)`, which is how the view's query reads an `id` column.
fn read_of(expr: &Expr) -> Option<&str> {
	if let Expr::Idiom(idiom) = expr {
		return idiom.field_name();
	}
	let Expr::FunctionCall(call) = expr else {
		return None;
	};
	match (&call.receiver, call.arguments.as_slice()) {
		(Function::Normal(name), [Expr::Idiom(idiom)])
			if name == "record::id" && idiom.field_name() == Some("id") =>
		{
			Some("id")
		}
		_ => None,
	}
}

/// The type of the column an aggregate item of the query computes, when it is one the view's query
/// lowers: a `count`, and the sum, mean, minimum and maximum of one column, a sum optionally
/// guarded to be `NULL` over no value.
fn aggregate_type(expr: &Expr, source: &dyn Fn(&str) -> Option<Typed>) -> Option<Typed> {
	let nullable = |kind: Kind, sql_type: Option<&str>| Typed {
		kind: Kind::Either(vec![Kind::None, Kind::Null, kind]),
		sql_type: sql_type
			.and_then(|text| declared_sql_type(SqlTypeDialect::PostgreSql, text).ok()),
	};
	if let Expr::IfElse(branches) = expr {
		return aggregate_type(branches.close.as_ref()?, source);
	}
	let Expr::FunctionCall(call) = expr else {
		return None;
	};
	let Function::Normal(name) = &call.receiver else {
		return None;
	};
	if name == "count" {
		return Some(Typed {
			kind: Kind::Int,
			sql_type: declared_sql_type(SqlTypeDialect::PostgreSql, "bigint").ok(),
		});
	}
	let [argument] = call.arguments.as_slice() else {
		return None;
	};
	let from = source(read_of(argument)?)?;
	let present = present_kind(&from.kind)?.clone();
	match name.as_str() {
		"math::min" | "math::max" => Some(from),
		"math::mean" => Some(nullable(Kind::Float, None)),
		// An integer sum is a `bigint`, and a sum of `bigint` values a `numeric`, which holds what
		// a `bigint` cannot.
		"math::sum" => match present {
			Kind::I8 | Kind::I16 | Kind::I32 | Kind::U8 | Kind::U16 => {
				Some(nullable(Kind::Int, Some("bigint")))
			}
			Kind::Int | Kind::U32 | Kind::U64 | Kind::Decimal | Kind::BigDecimal => {
				Some(nullable(Kind::Decimal, Some("numeric")))
			}
			Kind::Float => Some(nullable(Kind::Float, Some("double precision"))),
			Kind::F16 | Kind::F32 => Some(nullable(Kind::F32, Some("real"))),
			Kind::Any
			| Kind::None
			| Kind::Null
			| Kind::Bool
			| Kind::Bytes
			| Kind::Datetime
			| Kind::Duration
			| Kind::Number
			| Kind::Object
			| Kind::String
			| Kind::Uuid
			| Kind::Regex
			| Kind::Table(_)
			| Kind::Record(_)
			| Kind::Geometry(_)
			| Kind::Either(_)
			| Kind::Set(..)
			| Kind::Array(..)
			| Kind::Function(..)
			| Kind::Range
			| Kind::Literal(_)
			| Kind::File(_)
			| Kind::Date
			| Kind::Time
			| Kind::Timestamp
			| Kind::Interval
			| Kind::Enum(_)
			| Kind::Named(_) => None,
		},
		_ => None,
	}
}

/// The kind of the values a column of kind `kind` holds, with the absence of a value left out:
/// `i32` for `none | null | i32`.
fn present_kind(kind: &Kind) -> Option<&Kind> {
	let Kind::Either(kinds) = kind else {
		return Some(kind);
	};
	let mut present = kinds.iter().filter(|kind| !matches!(kind, Kind::None | Kind::Null));
	let only = present.next()?;
	present.next().is_none().then(|| present_kind(only)).flatten()
}
