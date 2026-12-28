//! MySQL SQL front-end for SurrealDB.
//!
//! Provides direct AST-to-LogicalOp lowering for MySQL queries,
//! executing read operations on the engine without textual
//! serialization or re-parsing.

pub mod cross_db;
pub mod lower;
pub mod security;
mod show_create;
pub mod temp_tables;

#[cfg(test)]
mod other_database_tests;

use anyhow::Result;
/// The session variable that holds the connection's `foreign_key_checks`: `false` once the
/// client has turned it off. A session that never set it enforces foreign keys, as a new MySQL
/// session does.
pub const FOREIGN_KEY_CHECKS_VAR: &str = surrealdb_sqlplan::session_vars::MYSQL_FOREIGN_KEY_CHECKS;

/// The session variable that holds the connection's active `sql_mode` string.
pub const SQL_MODE_VAR: &str = surrealdb_sqlplan::session_vars::MYSQL_SQL_MODE;

use crate::dbs::{Capabilities, TopLevelStatement};
use crate::expr::logical::LogicalOp;
use crate::syn::{self, ParserConfig};

/// Parse MySQL SQL text into LogicalOp plans for all planned statements.
pub fn parse_to_plan(
	input: &str,
	_capabilities: &Capabilities,
	_config: &ParserConfig,
) -> Result<Vec<LogicalOp>> {
	let stmts = surrealdb_mysql::parse_statements(input)
		.map_err(|e| anyhow::anyhow!("MySQL parse error: {e}"))?;

	let mut plans = Vec::new();
	for stmt in &stmts {
		match lower::lower_stmt(stmt) {
			Ok(plan) => plans.push(plan),
			Err(e) => anyhow::bail!("Statement does not support logical planning: {e:?}"),
		}
	}
	Ok(plans)
}

/// Parse MySQL SQL text and produce TopLevelStatements.
///
/// Statements with direct logical forms (like SELECT) are lowered directly
/// to TopLevelStatement::Plan(Box<LogicalOp>), bypassing SurrealQL text translation.
/// Mutations and DDL statements are lowered to SurrealQL statements, which run on the engine.
pub(crate) fn parse_to_statements(
	input: &str,
	capabilities: &Capabilities,
	config: &ParserConfig,
) -> Result<Vec<TopLevelStatement>> {
	let stmts = parse(input)?;
	lower_statements(
		&stmts,
		&surrealdb_sqlplan::EmptyCatalog,
		capabilities,
		config,
		true,
		None,
		None,
		false,
	)
}

/// Parse MySQL SQL text into its statements, without lowering them.
pub(crate) fn parse(input: &str) -> Result<Vec<surrealdb_mysql::ast::stmt::Statement>> {
	surrealdb_mysql::parse_statements(input).map_err(|e| anyhow::anyhow!("MySQL parse error: {e}"))
}

/// Parse MySQL SQL text into its statements using the session's active `SqlMode`.
pub(crate) fn parse_with_mode(
	input: &str,
	sql_mode: surrealdb_mysql::SqlMode,
) -> Result<Vec<surrealdb_mysql::ast::stmt::Statement>> {
	surrealdb_mysql::parse_statements_with_settings(
		input,
		surrealdb_mysql::ParserSettings::default().with_sql_mode(sql_mode),
	)
	.map_err(|e| anyhow::anyhow!("MySQL parse error: {e}"))
}

/// The database a request runs its table DDL in when that is not the session's own, and what the
/// request does there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtherDatabase {
	/// The name of the database as the statement writes it.
	pub name: String,
	/// The statement is a `DROP TABLE IF EXISTS`, which does nothing where the database is
	/// missing.
	pub(crate) drop_if_exists: bool,
	/// The tables of a `DROP TABLE` as the statement writes them, joined by `,`, which MySQL
	/// reports as unknown where the database is missing; `None` for any other statement.
	pub(crate) dropped: Option<String>,
	/// For a statement that reads or writes rows (`SELECT`, `INSERT`, `UPDATE`, `DELETE`,
	/// `TRUNCATE`), the first table of the statement as it is written, which MySQL reports as
	/// missing where the database is. Every table of such a statement must be named with `name`
	/// ([`surrealdb_sqlplan::BinderCatalog::requires_database_qualifier`]); `None` for table DDL.
	pub rows_of: Option<String>,
	/// For a statement over rows, the tables it names as its source or target in `name`, as they
	/// are written. Each must exist: a write to one that does not would create it.
	pub(crate) tables: Vec<String>,
	/// The statement over rows is a `TRUNCATE TABLE`, for which MySQL reports a missing database
	/// as a missing table.
	pub(crate) truncates: bool,
}

/// The database of another name than `current` that a request's `CREATE TABLE`, `DROP TABLE` or
/// statement over rows names its tables in, `None` when every table of the request is in the
/// current database.
///
/// Such a statement runs in that database as a statement of its own, so the request holds it and
/// nothing else, and every table it drops is in the one database. A statement over rows (`SELECT`,
/// `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`) is run there when a table it names as its source or
/// target is named with the other database; that names the database to try, and the lowering
/// holds the statement to it ([`OtherDatabase::rows_of`]). A session with no database selected has
/// none to tell the others from, so every table is taken as its own. A table named by more than a
/// database and a name is left to the lowering, which refuses it.
pub fn other_database_of(
	stmts: &[surrealdb_mysql::ast::stmt::Statement],
	current: Option<&str>,
) -> Result<Option<OtherDatabase>> {
	use surrealdb_mysql::ast::stmt::{QualifiedName, Statement};

	// With no database selected there is none to tell the others from, and no table to create.
	let Some(current) = current else {
		return Ok(None);
	};
	fn in_other<'a>(name: &'a QualifiedName, current: &str) -> Option<&'a str> {
		match name.parts.as_slice() {
			// A relation of the connection's own catalogs is read from them, not from a database.
			[database, table]
				if !current.eq_ignore_ascii_case(database)
					&& !surrealdb_sqlplan::binder::mysql::is_connection_catalog(
						database, table,
					) =>
			{
				Some(database.as_str())
			}
			_ => None,
		}
	}
	let mut found: Option<OtherDatabase> = None;
	for stmt in stmts {
		let mut row_names: Vec<&QualifiedName> = Vec::new();
		let (names, drop_if_exists): (&[QualifiedName], bool) = match stmt {
			Statement::CreateTable(create) => (std::slice::from_ref(&create.name), false),
			Statement::DropTable(drop) => (drop.names.as_slice(), drop.if_exists),
			Statement::CreateView(view) => (std::slice::from_ref(&view.name), false),
			Statement::DropView(drop) => (drop.names.as_slice(), drop.if_exists),
			Statement::Select(select) => {
				if let Some(from) = &select.from {
					source_names(from, &mut row_names);
				}
				(&[], false)
			}
			Statement::Insert(insert) => {
				row_names.push(&insert.table);
				(&[], false)
			}
			Statement::Update(update) => {
				source_names(&update.table, &mut row_names);
				(&[], false)
			}
			Statement::Delete(delete) => {
				row_names.push(&delete.table);
				(&[], false)
			}
			Statement::Truncate(truncate) => {
				row_names.push(&truncate.table);
				(&[], false)
			}
			// A statement that names a table of another database in any other form is refused
			// when it is lowered.
			Statement::Replace(_)
			| Statement::CreateDatabase(_)
			| Statement::DropDatabase(_)
			| Statement::CreateIndex(_)
			| Statement::DropIndex(_)
			| Statement::AlterTable(_)
			| Statement::CreateUser(_)
			| Statement::DropUser(_)
			| Statement::Grant(_)
			| Statement::Revoke(_)
			| Statement::LockTables(_)
			| Statement::UnlockTables(_)
			| Statement::Prepare(_)
			| Statement::Execute(_)
			| Statement::Deallocate(_)
			| Statement::Use(_)
			| Statement::Set(_)
			| Statement::Show(_)
			| Statement::Describe(_)
			| Statement::Explain(_)
			| Statement::Transaction(_)
			| Statement::RenameTable {
				..
			} => continue,
		};
		if !row_names.is_empty() {
			// The first table named with another database names the database to try; the
			// lowering refuses a statement with a table that is not in it.
			let Some(first) = row_names.iter().find(|name| in_other(name, current).is_some())
			else {
				continue;
			};
			let database = in_other(first, current).unwrap_or_default().to_owned();
			let tables = row_names
				.iter()
				.filter(|name| in_other(name, current) == Some(database.as_str()))
				.filter_map(|name| name.parts.last().cloned())
				.collect();
			found = Some(OtherDatabase {
				name: database,
				drop_if_exists: false,
				dropped: None,
				rows_of: Some(first.parts.join(".")),
				tables,
				truncates: matches!(stmt, Statement::Truncate(_)),
			});
			continue;
		}
		let databases: Vec<Option<&str>> =
			names.iter().map(|name| in_other(name, current)).collect();
		if databases.iter().all(Option::is_none) {
			continue;
		}
		let first = databases.first().copied().flatten();
		let Some(first) = first.filter(|first| databases.iter().all(|d| *d == Some(*first))) else {
			anyhow::bail!(
				"MySQL DDL lowering error: unsupported statement: DROP TABLE of tables in \
				 several databases"
			);
		};
		let dropped = matches!(stmt, Statement::DropTable(_) | Statement::DropView(_)).then(|| {
			let written: Vec<String> = names.iter().map(|name| name.parts.join(".")).collect();
			written.join(",")
		});
		found = Some(OtherDatabase {
			name: first.to_owned(),
			drop_if_exists,
			dropped,
			rows_of: None,
			tables: Vec::new(),
			truncates: false,
		});
	}
	let Some(found) = found else {
		return Ok(None);
	};
	if stmts.len() != 1 {
		anyhow::bail!(
			"MySQL DDL lowering error: unsupported statement: a table of another database in a \
			 request of several statements, where a statement of one runs only as the statement \
			 of its request"
		);
	}
	Ok(Some(found))
}

/// The tables a statement names as its source or its target, joins included, pushed onto `out`.
/// The tables of a subquery are not: the lowering holds those to the database the statement runs
/// in.
fn source_names<'a>(
	table: &'a surrealdb_mysql::ast::stmt::TableRef,
	out: &mut Vec<&'a surrealdb_mysql::ast::stmt::QualifiedName>,
) {
	use surrealdb_mysql::ast::stmt::TableRef;
	match table {
		TableRef::Table {
			name,
			..
		} => out.push(name),
		TableRef::Join {
			left,
			right,
			..
		} => {
			source_names(left, out);
			source_names(right, out);
		}
		TableRef::Subquery {
			..
		} => {}
	}
}

/// Lower parsed MySQL statements to the statements the executor runs.
///
/// `catalog` describes the tables the statements name, which decides how a
/// column that holds a record link is compared and assigned; see
/// [`surrealdb_sqlplan::BinderCatalog::link_table`]. The statements are lowered before any of them
/// runs, so a statement is also described the columns, links and foreign keys that the DDL before
/// it in `stmts` declares ([`MysqlBatchCatalog`]). `foreign_key_checks` is the session's setting of
/// that name: whether the statements are held to the foreign keys of the tables they drop.
/// `sql_mode` and `lock_wait_timeout` are the session's `sql_mode` and `innodb_lock_wait_timeout`
/// when it has set them, which `SHOW VARIABLES` lists.
/// `qualified_only` holds them to a database other than the connection's, in which every table is
/// named with its database ([`surrealdb_sqlplan::BinderCatalog::requires_database_qualifier`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn lower_statements(
	stmts: &[surrealdb_mysql::ast::stmt::Statement],
	outer_catalog: &dyn surrealdb_sqlplan::BinderCatalog,
	capabilities: &Capabilities,
	config: &ParserConfig,
	foreign_key_checks: bool,
	sql_mode: Option<&str>,
	lock_wait_timeout: Option<i64>,
	qualified_only: bool,
) -> Result<Vec<TopLevelStatement>> {
	let mut statements = Vec::new();
	let mut staged = surrealdb_sqlplan::StagedCatalog::new(outer_catalog);
	for stmt in stmts {
		let batch = MysqlBatchCatalog {
			staged: &staged,
			outer: outer_catalog,
			foreign_key_checks,
			qualified_only,
		};
		let catalog: &dyn surrealdb_sqlplan::BinderCatalog = &batch;
		match stmt {
			surrealdb_mysql::ast::stmt::Statement::Select(select) => {
				let plan = lower::lower_select_with(select, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL SELECT lowering error: {e}"))?;
				statements.push(TopLevelStatement::Plan(Box::new(plan)));
			}
			surrealdb_mysql::ast::stmt::Statement::Insert(insert)
				if surrealdb_sqlplan::mysql_insert_needs_plan(insert, catalog) =>
			{
				// The rows a query that groups, orders, limits, joins or folds rows yields are
				// read by a plan, which then writes them.
				let plan = surrealdb_sqlplan::lower_mysql_insert_select(insert, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL INSERT lowering error: {e}"))?;
				statements.push(TopLevelStatement::Plan(Box::new(plan)));
			}
			surrealdb_mysql::ast::stmt::Statement::Insert(insert) => {
				let expr = surrealdb_sqlplan::lower_mysql_insert(insert, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL INSERT lowering error: {e}"))?;
				statements
					.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
			}
			surrealdb_mysql::ast::stmt::Statement::Replace(replace) => {
				let expr = surrealdb_sqlplan::lower_mysql_replace(replace, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL REPLACE lowering error: {e}"))?;
				statements
					.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
			}
			surrealdb_mysql::ast::stmt::Statement::Update(update) => {
				let write = surrealdb_sqlplan::plan_mysql_update(update, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL UPDATE lowering error: {e}"))?;
				statements.push(planned_write(write)?);
			}
			surrealdb_mysql::ast::stmt::Statement::Delete(delete) => {
				let write = surrealdb_sqlplan::plan_mysql_delete(delete, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL DELETE lowering error: {e}"))?;
				statements.push(planned_write(write)?);
			}
			surrealdb_mysql::ast::stmt::Statement::Truncate(truncate) => {
				surrealdb_sqlplan::resolve_mysql_table_name(&truncate.table.parts, Some(catalog))
					.map_err(|e| anyhow::anyhow!("MySQL TRUNCATE lowering error: {e}"))?;
				let expr = surrealdb_sqlplan::lower_mysql_truncate_with(truncate, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL TRUNCATE lowering error: {e}"))?;
				statements
					.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
			}
			surrealdb_mysql::ast::stmt::Statement::CreateTable(create)
				if create.query.is_some() =>
			{
				surrealdb_sqlplan::resolve_mysql_table_name(&create.name.parts, Some(catalog))
					.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				let (ddl_exprs, plan) =
					surrealdb_sqlplan::lower_mysql_create_table_as(create, catalog)
						.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				staged.stage(&ddl_exprs);
				if let Some(plan) = plan {
					statements.push(TopLevelStatement::Plan(Box::new(plan)));
				} else {
					statements.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(
						surrealdb_expr::expr::Expr::Block(Box::new(surrealdb_expr::expr::Block(
							Vec::new(),
						))),
					)));
				}
			}
			surrealdb_mysql::ast::stmt::Statement::CreateTable(create) => {
				surrealdb_sqlplan::resolve_mysql_table_name(&create.name.parts, Some(catalog))
					.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				let exprs = surrealdb_sqlplan::lower_mysql_ddl_with(stmt, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				staged.stage(&exprs);
				for expr in exprs {
					statements
						.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
				}
			}
			surrealdb_mysql::ast::stmt::Statement::DropTable(drop) => {
				for name in &drop.names {
					surrealdb_sqlplan::resolve_mysql_table_name(&name.parts, Some(catalog))
						.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				}
				let exprs = surrealdb_sqlplan::lower_mysql_ddl_with(stmt, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				staged.stage(&exprs);
				for expr in exprs {
					statements
						.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
				}
			}
			// DDL other than `CREATE TABLE` and `DROP TABLE` is lowered against the catalog too,
			// which says which tables and columns exist and which columns have a foreign key.
			surrealdb_mysql::ast::stmt::Statement::AlterTable(_)
			| surrealdb_mysql::ast::stmt::Statement::CreateIndex(_)
			| surrealdb_mysql::ast::stmt::Statement::DropIndex(_)
			| surrealdb_mysql::ast::stmt::Statement::CreateView(_)
			| surrealdb_mysql::ast::stmt::Statement::DropView(_)
			| surrealdb_mysql::ast::stmt::Statement::CreateDatabase(_)
			| surrealdb_mysql::ast::stmt::Statement::DropDatabase(_)
			| surrealdb_mysql::ast::stmt::Statement::Grant(_)
			| surrealdb_mysql::ast::stmt::Statement::Revoke(_)
			| surrealdb_mysql::ast::stmt::Statement::RenameTable {
				..
			} => {
				refuse_other_database_tables(stmt, catalog)?;
				let exprs = surrealdb_sqlplan::lower_mysql_ddl_with(stmt, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
				staged.stage(&exprs);
				for expr in exprs {
					statements
						.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
				}
			}
			surrealdb_mysql::ast::stmt::Statement::Use(use_stmt) => {
				let use_expr = surrealdb_sqlplan::lower_mysql_use(use_stmt)
					.map_err(|e| anyhow::anyhow!("MySQL USE lowering error: {e}"))?;
				statements
					.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Use(use_expr)));
			}
			surrealdb_mysql::ast::stmt::Statement::Explain(explain) => {
				let surrealdb_mysql::ast::stmt::Statement::Select(select) = &*explain.statement
				else {
					anyhow::bail!("MySQL EXPLAIN is only supported for SELECT statements");
				};
				let plan = lower::lower_select_with(select, catalog)
					.map_err(|e| anyhow::anyhow!("MySQL EXPLAIN SELECT lowering error: {e}"))?;
				statements.push(TopLevelStatement::Plan(Box::new(LogicalOp::Explain(
					crate::expr::logical::LogicalExplain {
						input: Box::new(plan),
						analyze: false,
						format: crate::expr::ExplainFormat::Text,
					},
				))));
			}
			surrealdb_mysql::ast::stmt::Statement::Show(show) => {
				let mut surql_text = String::new();
				if let surrealdb_mysql::ast::stmt::ShowStmt::CreateTable {
					table,
					..
				} = show
				{
					let target_name = match table.parts.as_slice() {
						[name] | [_, name] => Some(name.as_str()),
						_ => None,
					};
					let ddl = target_name.and_then(|name| {
						let all_tables = catalog.constraint_tables();
						let fulltext = catalog.fulltext_indexes(None, name);
						let schema = all_tables.iter().find(|t| t.name == name)?;
						if schema.kind() != surrealdb_sqlplan::RelationKind::Table {
							return None;
						}
						Some(show_create::render_create_table_ddl(schema, &all_tables, &fulltext))
					});
					surrealdb_mysql::translate_create_table_with_ddl(
						table,
						ddl.as_deref(),
						&mut surql_text,
					)
					.map_err(|e| anyhow::anyhow!("MySQL SHOW lowering error: {e}"))?;
				} else if let surrealdb_mysql::ast::stmt::ShowStmt::CreateView {
					view,
					..
				} = show
				{
					let target_name = match view.parts.as_slice() {
						[name] | [_, name] => Some(name.as_str()),
						_ => None,
					};
					let ddl = target_name.and_then(|name| {
						let all_tables = catalog.constraint_tables();
						let schema = all_tables.iter().find(|t| t.name == name)?;
						if schema.kind() != surrealdb_sqlplan::RelationKind::View {
							return None;
						}
						let sv = schema.sql_view.as_ref()?;
						let escaped = name.replace('`', "``");
						Some(format!(
							"CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER \
							 VIEW `{escaped}` AS {}",
							sv.sql
						))
					});
					surrealdb_mysql::translate_create_view_with_ddl(
						view,
						ddl.as_deref(),
						&mut surql_text,
					)
					.map_err(|e| anyhow::anyhow!("MySQL SHOW lowering error: {e}"))?;
				} else if let surrealdb_mysql::ast::stmt::ShowStmt::Grants {
					target,
					..
				} = show
				{
					surql_text = security::render_show_grants_surql(target.as_deref(), catalog);
				} else {
					let mut ctx = surrealdb_mysql::ShowContext::default()
						.with_foreign_key_checks(foreign_key_checks);
					if let Some(mode) = sql_mode {
						ctx = ctx.with_sql_mode(mode);
					}
					ctx = ctx.with_lock_wait_timeout(lock_wait_timeout);
					surrealdb_mysql::translate_show(show, &ctx, &mut surql_text)
						.map_err(|e| anyhow::anyhow!("MySQL SHOW lowering error: {e}"))?;
				}
				let ast = syn::parse_with_capabilities(&surql_text, capabilities, config)
					.map_err(|e| anyhow::anyhow!("Failed to parse translated SurrealQL: {e}"))?;
				validate_translated_statements(stmt, &ast.expressions)?;
				for expr in ast.expressions {
					statements.push(surface_statement(expr));
				}
			}
			surrealdb_mysql::ast::stmt::Statement::Describe(desc) => {
				let mut surql_text = String::new();
				surrealdb_mysql::translate_describe(desc, &mut surql_text)
					.map_err(|e| anyhow::anyhow!("MySQL DESCRIBE lowering error: {e}"))?;
				let ast = syn::parse_with_capabilities(&surql_text, capabilities, config)
					.map_err(|e| anyhow::anyhow!("Failed to parse translated SurrealQL: {e}"))?;
				validate_translated_statements(stmt, &ast.expressions)?;
				for expr in ast.expressions {
					statements.push(surface_statement(expr));
				}
			}
			surrealdb_mysql::ast::stmt::Statement::Transaction(tx) => {
				use surrealdb_expr::parser::{BeginOptions, ReadOnly, TopLevelExpr};
				use surrealdb_mysql::ast::stmt::TransactionStmt;
				match tx {
					TransactionStmt::Begin(_) => {
						statements
							.push(surface_statement(TopLevelExpr::Begin(BeginOptions::default())));
					}
					TransactionStmt::StartTransaction {
						read_only,
						..
					} => {
						let read_only = (*read_only).then_some(ReadOnly {
							max_staleness: None,
							strict: false,
						});
						statements.push(surface_statement(TopLevelExpr::Begin(BeginOptions {
							isolation: None,
							read_only,
						})));
					}
					TransactionStmt::Commit(_) => {
						statements.push(surface_statement(TopLevelExpr::Commit));
					}
					TransactionStmt::Rollback(_) => {
						statements.push(surface_statement(TopLevelExpr::Cancel));
					}
					TransactionStmt::Savepoint {
						..
					}
					| TransactionStmt::ReleaseSavepoint {
						..
					}
					| TransactionStmt::RollbackToSavepoint {
						..
					} => {}
				}
			}
			surrealdb_mysql::ast::stmt::Statement::Set(set) => {
				use surrealdb_expr::expr::Expr;
				use surrealdb_expr::expr::statements::SetStatement;
				use surrealdb_expr::parser::TopLevelExpr;
				use surrealdb_mysql::ast::stmt::VariableTarget;
				use surrealdb_strand::Strand;

				for (target, val) in &set.assignments {
					let VariableTarget::User(name) = target else {
						continue;
					};
					let what = surrealdb_sqlplan::lower_mysql_expr(val)
						.map_err(|e| anyhow::anyhow!("MySQL SET lowering error: {e}"))?;
					let let_stmt = SetStatement {
						name: Strand::from(name.as_str()),
						what,
						kind: None,
					};
					if !let_stmt.read_only() || let_stmt.is_protected_set() {
						anyhow::bail!("MySQL SET produced disallowed LET statement");
					}
					statements
						.push(surface_statement(TopLevelExpr::Expr(Expr::Let(Box::new(let_stmt)))));
				}
			}
			surrealdb_mysql::ast::stmt::Statement::CreateUser(_)
			| surrealdb_mysql::ast::stmt::Statement::DropUser(_)
			| surrealdb_mysql::ast::stmt::Statement::LockTables(_)
			| surrealdb_mysql::ast::stmt::Statement::UnlockTables(_)
			| surrealdb_mysql::ast::stmt::Statement::Prepare(_)
			| surrealdb_mysql::ast::stmt::Statement::Execute(_)
			| surrealdb_mysql::ast::stmt::Statement::Deallocate(_) => {
				anyhow::bail!(
					"MySQL DDL lowering error: unsupported statement: administrative or SQL \
					 prepare statement is not supported"
				);
			}
		}
	}
	Ok(statements)
}

/// Refuses a statement that names a table or view of a database other than the current one of
/// `catalog`. A table named without a database, or by the current one, is accepted, and so is every
/// name when `catalog` reports no current database.
fn refuse_other_database_tables(
	stmt: &surrealdb_mysql::ast::stmt::Statement,
	catalog: &dyn surrealdb_sqlplan::BinderCatalog,
) -> Result<()> {
	for parts in surrealdb_sqlplan::lower::ddl::mysql_view_and_index_table_names(stmt) {
		surrealdb_sqlplan::resolve_mysql_table_name(parts, Some(catalog))
			.map_err(|e| anyhow::anyhow!("MySQL DDL lowering error: {e}"))?;
	}
	Ok(())
}

fn surface_statement(stmt: impl Into<surrealdb_expr::parser::TopLevelExpr>) -> TopLevelStatement {
	TopLevelStatement::Ast(stmt.into())
}

/// The statement that runs a MySQL write together with the values its CTEs, subqueries, and
/// `ORDER BY ... LIMIT` target selection hold.
fn planned_write(write: surrealdb_sqlplan::PlannedWrite) -> Result<TopLevelStatement> {
	use crate::expr::logical::{LogicalLet, LogicalOp, LogicalSequence};

	if write.bindings.is_empty() {
		return Ok(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(write.statement)));
	}
	let mut stmts = Vec::with_capacity(write.bindings.len() + 1);
	for binding in write.bindings {
		stmts.push(LogicalOp::Let(LogicalLet {
			name: binding.name,
			kind: None,
			value: Box::new(binding.plan),
			synthetic: false,
		}));
	}
	stmts.push(crate::dbs::executor::lower_statement(write.statement)?);
	Ok(TopLevelStatement::Plan(Box::new(LogicalOp::Sequence(LogicalSequence {
		stmts,
	}))))
}

/// The catalog a statement of a batch is lowered against: what the stored schema (`outer`) says,
/// with the tables, columns, links and constraints the DDL before it in the batch declares
/// (`staged`).
///
/// What an `INSERT` takes for the columns it omits (`null_columns`, `positional_columns`,
/// `default_columns`) is answered from the stored schema alone: the batch changes which columns
/// are links and which keys exist, not what an omitted column takes.
struct MysqlBatchCatalog<'a> {
	staged: &'a surrealdb_sqlplan::StagedCatalog<'a>,
	outer: &'a dyn surrealdb_sqlplan::BinderCatalog,
	/// The session's `foreign_key_checks`.
	foreign_key_checks: bool,
	/// Every table is named with its database; see
	/// [`surrealdb_sqlplan::BinderCatalog::requires_database_qualifier`].
	qualified_only: bool,
}

impl surrealdb_sqlplan::BinderCatalog for MysqlBatchCatalog<'_> {
	fn foreign_key_checks(&self) -> bool {
		self.foreign_key_checks
	}

	fn requires_database_qualifier(&self) -> bool {
		self.qualified_only
	}

	fn allows_foreign_database(&self, db: &str) -> bool {
		self.staged.allows_foreign_database(db)
	}

	fn foreign_rows_param(&self, db: &str, table: &str) -> Option<String> {
		self.staged.foreign_rows_param(db, table)
	}

	fn has_foreign_rows(&self) -> bool {
		self.staged.has_foreign_rows()
	}

	fn connection_database(&self) -> Option<&str> {
		self.staged.connection_database()
	}

	fn allows_temp_table(&self, name: &str) -> bool {
		self.staged.allows_temp_table(name)
	}

	fn parameter_type(&self, number: usize) -> Option<surrealdb_sqlplan::ParameterType> {
		self.staged.parameter_type(number)
	}

	fn bound_parameter_type(&self, number: usize) -> Option<i32> {
		self.staged.bound_parameter_type(number)
	}

	fn enum_type(&self, name: &str) -> Option<surrealdb_sqlplan::EnumType> {
		self.staged.enum_type(name)
	}

	fn enum_types(&self) -> Vec<surrealdb_sqlplan::EnumType> {
		self.staged.enum_types()
	}

	fn domain_type(&self, name: &str) -> Option<surrealdb_sqlplan::DomainType> {
		self.staged.domain_type(name)
	}

	fn composite_type(&self, name: &str) -> Option<surrealdb_sqlplan::CompositeType> {
		self.staged.composite_type(name)
	}

	fn domain_types(&self) -> Vec<surrealdb_sqlplan::DomainType> {
		self.staged.domain_types()
	}

	fn composite_types(&self) -> Vec<surrealdb_sqlplan::CompositeType> {
		self.staged.composite_types()
	}

	fn get_table(
		&self,
		schema: Option<&str>,
		name: &str,
	) -> Option<surrealdb_sqlplan::TableSchema> {
		self.staged.get_table(schema, name)
	}

	fn table_exists(&self, schema: Option<&str>, name: &str) -> bool {
		self.staged.table_exists(schema, name)
	}

	fn current_database(&self) -> Option<&str> {
		self.staged.current_database()
	}

	fn all_tables(&self) -> Vec<surrealdb_sqlplan::TableSchema> {
		self.staged.all_tables()
	}

	fn other_databases(&self) -> Vec<(String, Vec<surrealdb_sqlplan::TableSchema>)> {
		self.staged.other_databases()
	}

	fn sql_view(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<surrealdb_sqlplan::SqlViewInfo> {
		self.staged.sql_view(schema, table)
	}

	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::GeneratedColumn> {
		self.staged.column_generated(schema, table, column)
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.staged.column_collation(schema, table, column)
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		self.staged.record_id_column(schema, table)
	}

	fn lists_every_table(&self) -> bool {
		self.staged.lists_every_table()
	}

	fn metadata_table(&self) -> Option<bool> {
		self.staged.metadata_table()
	}

	fn column_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> surrealdb_sqlplan::SqlType {
		self.staged.column_type(schema, table, column)
	}

	fn constraint_tables(&self) -> Vec<surrealdb_sqlplan::TableSchema> {
		self.staged.constraint_tables()
	}

	fn foreign_key_action(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::ReferentialAction> {
		self.staged.foreign_key_action(schema, table, column)
	}

	fn foreign_keys(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<Vec<surrealdb_sqlplan::ForeignKeyInfo>> {
		self.staged.foreign_keys(schema, table)
	}

	fn column_indexed(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		self.staged.column_indexed(schema, table, column)
	}

	fn named_index(&self, table: &str, name: &str) -> Option<surrealdb_sqlplan::IndexInfo> {
		self.staged.named_index(table, name)
	}

	fn relation(&self, table: &str) -> surrealdb_sqlplan::Relation {
		self.staged.relation(table)
	}

	fn defers_schema_checks(&self) -> bool {
		self.staged.defers_schema_checks()
	}

	fn link_table(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.staged.link_table(schema, table, column)
	}

	fn link_admits_none(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		self.staged.link_admits_none(schema, table, column)
	}

	fn column_enum(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::EnumColumn> {
		self.staged.column_enum(schema, table, column)
	}

	fn null_columns(&self, schema: Option<&str>, table: &str) -> Vec<String> {
		self.outer.null_columns(schema, table)
	}

	fn generates_key(&self, schema: Option<&str>, table: &str) -> bool {
		self.staged.generates_key(schema, table)
	}

	fn positional_columns(&self, schema: Option<&str>, table: &str) -> Option<Vec<String>> {
		self.staged.positional_columns(schema, table)
	}

	fn default_columns(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, surrealdb_expr::expr::Expr)> {
		self.outer.default_columns(schema, table)
	}

	fn column_shape(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::ColumnShape> {
		self.staged.column_shape(schema, table, column)
	}

	fn hnsw_indexes(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, surrealdb_sqlplan::vector::VectorMetric)> {
		self.staged.hnsw_indexes(schema, table)
	}

	fn vector_dimension(&self, schema: Option<&str>, table: &str, column: &str) -> Option<usize> {
		self.staged.vector_dimension(schema, table, column)
	}

	fn fulltext_indexes(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<surrealdb_sqlplan::FulltextIndexInfo> {
		self.staged.fulltext_indexes(schema, table)
	}

	fn parameter_value(&self, number: usize) -> Option<surrealdb_sqlplan::ParameterValue> {
		self.staged.parameter_value(number)
	}

	fn write_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> surrealdb_sqlplan::SqlType {
		self.staged.write_type(schema, table, column)
	}

	fn current_principal(&self) -> Option<surrealdb_sqlplan::SqlPrincipal> {
		self.staged.current_principal()
	}

	fn table_security(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<surrealdb_sqlplan::TableSecurityInfo> {
		self.staged.table_security(schema, table)
	}
}

/// Defense-in-depth invariant check on SurrealQL AST nodes produced by string translation
/// of a single MySQL statement, ensuring translation can never expand into extra statements
/// or unexpected mutating statement forms.
fn validate_translated_statements(
	stmt: &surrealdb_mysql::ast::stmt::Statement,
	exprs: &[surrealdb_expr::parser::TopLevelExpr],
) -> Result<()> {
	use surrealdb_expr::parser::TopLevelExpr;
	use surrealdb_mysql::ast::stmt::{Statement, TransactionStmt, VariableTarget};

	match stmt {
		Statement::Show(_) | Statement::Describe(_) => {
			let [expr] = exprs else {
				anyhow::bail!(
					"Translated MySQL SHOW/DESCRIBE produced {} statements (expected 1)",
					exprs.len()
				);
			};
			let TopLevelExpr::Expr(
				inner @ (crate::expr::Expr::Block(_) | crate::expr::Expr::Return(_)),
			) = expr
			else {
				anyhow::bail!("Translated MySQL SHOW/DESCRIBE produced unexpected statement kind");
			};
			if !is_read_only_show_expr(inner, &mut Vec::new()) {
				anyhow::bail!("Translated MySQL SHOW/DESCRIBE produced unexpected statement kind");
			}
			Ok(())
		}
		Statement::Set(set) => {
			let expected_lets = set
				.assignments
				.iter()
				.filter(|(target, _)| matches!(target, VariableTarget::User(_)))
				.count();
			if exprs.len() != expected_lets {
				anyhow::bail!(
					"Translated MySQL SET produced {} statements (expected {expected_lets})",
					exprs.len()
				);
			}
			for expr in exprs {
				let TopLevelExpr::Expr(crate::expr::Expr::Let(let_stmt)) = expr else {
					anyhow::bail!("Translated MySQL SET produced non-LET statement");
				};
				if !let_stmt.read_only() || let_stmt.is_protected_set() {
					anyhow::bail!("Translated MySQL SET produced disallowed LET statement");
				}
			}
			Ok(())
		}
		Statement::Transaction(tx) => match tx {
			TransactionStmt::Begin(_)
			| TransactionStmt::StartTransaction {
				..
			} => {
				if !matches!(exprs, [TopLevelExpr::Begin(_)]) {
					anyhow::bail!("Translated MySQL BEGIN produced unexpected statement list");
				}
				Ok(())
			}
			TransactionStmt::Commit(_) => {
				if !matches!(exprs, [TopLevelExpr::Commit]) {
					anyhow::bail!("Translated MySQL COMMIT produced unexpected statement list");
				}
				Ok(())
			}
			TransactionStmt::Rollback(_) => {
				if !matches!(exprs, [TopLevelExpr::Cancel]) {
					anyhow::bail!("Translated MySQL ROLLBACK produced unexpected statement list");
				}
				Ok(())
			}
			TransactionStmt::Savepoint {
				..
			}
			| TransactionStmt::ReleaseSavepoint {
				..
			}
			| TransactionStmt::RollbackToSavepoint {
				..
			} => {
				if !exprs.is_empty() {
					anyhow::bail!(
						"Translated MySQL SAVEPOINT produced unexpected executable statements"
					);
				}
				Ok(())
			}
		},
		Statement::Select(_)
		| Statement::Insert(_)
		| Statement::Update(_)
		| Statement::Delete(_)
		| Statement::Replace(_)
		| Statement::Truncate(_)
		| Statement::CreateTable(_)
		| Statement::DropTable(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateIndex(_)
		| Statement::DropIndex(_)
		| Statement::CreateView(_)
		| Statement::DropView(_)
		| Statement::AlterTable(_)
		| Statement::CreateUser(_)
		| Statement::DropUser(_)
		| Statement::Grant(_)
		| Statement::Revoke(_)
		| Statement::LockTables(_)
		| Statement::UnlockTables(_)
		| Statement::Prepare(_)
		| Statement::Execute(_)
		| Statement::Deallocate(_)
		| Statement::Use(_)
		| Statement::Explain(_)
		| Statement::RenameTable {
			..
		} => {
			anyhow::bail!("Statement variant is not permitted through string translation")
		}
	}
}

/// Checks that a translated `SHOW` / `DESCRIBE` expression performs no writes, while allowing
/// calls to locally `LET`-bound read-only closures (such as `$field_name` in `SHOW COLUMNS` /
/// `SHOW INDEX`).
fn is_read_only_show_expr<'a>(
	expr: &'a crate::expr::Expr,
	local_closures: &mut Vec<&'a str>,
) -> bool {
	use crate::expr::{Expr, Literal, Part, PostfixOperator};

	match expr {
		Expr::Param(_) | Expr::Table(_) | Expr::Constant(_) => true,
		Expr::Info(info) => info.read_only(),
		Expr::Literal(lit) => match lit {
			Literal::Array(items) | Literal::Set(items) => {
				items.iter().all(|item| is_read_only_show_expr(item, local_closures))
			}
			Literal::Object(entries) => {
				entries.iter().all(|entry| is_read_only_show_expr(&entry.value, local_closures))
			}
			Literal::None
			| Literal::Null
			| Literal::UnboundedRange
			| Literal::Bool(_)
			| Literal::Float(_)
			| Literal::Integer(_)
			| Literal::Decimal(_)
			| Literal::BigDecimal(_)
			| Literal::String(_)
			| Literal::Bytes(_)
			| Literal::Regex(_)
			| Literal::RecordId(_)
			| Literal::Duration(_)
			| Literal::Datetime(_)
			| Literal::Uuid(_)
			| Literal::Geometry(_)
			| Literal::File(_)
			| Literal::I8(_)
			| Literal::U8(_)
			| Literal::I16(_)
			| Literal::U16(_)
			| Literal::I32(_)
			| Literal::U32(_)
			| Literal::U64(_)
			| Literal::F16(_)
			| Literal::F32(_)
			| Literal::Date(_)
			| Literal::Time(_)
			| Literal::Timestamp(_)
			| Literal::Interval(_) => lit.read_only(),
		},
		Expr::Idiom(idiom) => idiom.0.iter().all(|part| match part {
			Part::Start(v) | Part::Where(v) | Part::Value(v) => {
				is_read_only_show_expr(v, local_closures)
			}
			Part::Method(name, args) => {
				Part::Method(name.clone(), Vec::new()).read_only()
					&& args.iter().all(|arg| is_read_only_show_expr(arg, local_closures))
			}
			Part::All
			| Part::Flatten
			| Part::Last
			| Part::First
			| Part::Field(_)
			| Part::Lookup(_)
			| Part::Destructure(_)
			| Part::Optional
			| Part::Recurse(..)
			| Part::Doc
			| Part::RepeatRecurse => part.read_only(),
		}),
		Expr::Block(block) => {
			let saved = local_closures.clone();
			let ok = block.0.iter().all(|stmt| {
				if !is_read_only_show_expr(stmt, local_closures) {
					return false;
				}
				if let Expr::Let(let_stmt) = stmt {
					local_closures.retain(|&name| name != let_stmt.name.as_str());
					if matches!(let_stmt.what, Expr::Closure(_)) {
						local_closures.push(let_stmt.name.as_str());
					}
				}
				true
			});
			*local_closures = saved;
			ok
		}
		Expr::Prefix {
			expr,
			..
		} => is_read_only_show_expr(expr, local_closures),
		Expr::Postfix {
			expr: inner,
			op,
		} => match op {
			PostfixOperator::Call(args) => {
				let callee_ok = if let Expr::Closure(_) = &**inner {
					is_read_only_show_expr(inner, local_closures)
				} else if let Expr::Param(param) = &**inner {
					local_closures.contains(&param.as_str())
				} else if let Expr::Idiom(idiom) = &**inner {
					matches!(
						idiom.0.as_slice(),
						[Part::Start(Expr::Param(param))] if local_closures.contains(&param.as_str())
					)
				} else {
					false
				};
				callee_ok && args.iter().all(|arg| is_read_only_show_expr(arg, local_closures))
			}
			PostfixOperator::MethodCall(name, args) => {
				Part::Method(name.as_str().into(), Vec::new()).read_only()
					&& is_read_only_show_expr(inner, local_closures)
					&& args.iter().all(|arg| is_read_only_show_expr(arg, local_closures))
			}
			PostfixOperator::Range | PostfixOperator::RangeSkip => {
				is_read_only_show_expr(inner, local_closures)
			}
		},
		Expr::Binary {
			left,
			right,
			..
		} => {
			is_read_only_show_expr(left, local_closures)
				&& is_read_only_show_expr(right, local_closures)
		}
		Expr::FunctionCall(call) => {
			call.receiver.read_only()
				&& call.arguments.iter().all(|arg| is_read_only_show_expr(arg, local_closures))
		}
		Expr::Return(ret) => {
			is_read_only_show_expr(&ret.what, local_closures)
				&& ret.fetch.as_ref().is_none_or(|f| f.read_only())
		}
		Expr::Throw(inner) => is_read_only_show_expr(inner, local_closures),
		Expr::IfElse(ifelse) => {
			ifelse.exprs.iter().all(|(cond, body)| {
				is_read_only_show_expr(cond, local_closures)
					&& is_read_only_show_expr(body, local_closures)
			}) && ifelse
				.close
				.as_ref()
				.is_none_or(|close| is_read_only_show_expr(close, local_closures))
		}
		Expr::Closure(closure) => {
			let saved = local_closures.clone();
			for (param, _) in &closure.args {
				local_closures.retain(|&name| name != param.as_str());
			}
			let ok = is_read_only_show_expr(&closure.body, local_closures);
			*local_closures = saved;
			ok
		}
		Expr::Let(let_stmt) => {
			!let_stmt.is_protected_set() && is_read_only_show_expr(&let_stmt.what, local_closures)
		}
		Expr::Select(sel) => sel.read_only(),
		Expr::Mock(_)
		| Expr::Break
		| Expr::Continue
		| Expr::Sleep(_)
		| Expr::Foreach(_)
		| Expr::Explain {
			..
		}
		| Expr::Create(_)
		| Expr::Update(_)
		| Expr::Upsert(_)
		| Expr::Delete(_)
		| Expr::Relate(_)
		| Expr::Insert(_)
		| Expr::Define(_)
		| Expr::Remove(_)
		| Expr::Rebuild(_)
		| Expr::Alter(_) => false,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn test_explain_select_lowers_to_logical_explain_without_injection() {
		let caps = Capabilities::all();
		let config = ParserConfig::default();

		let stmts = parse_to_statements(
			"EXPLAIN SELECT 1 AS `a FROM t; CREATE pwned:1; --`",
			&caps,
			&config,
		)
		.expect("EXPLAIN SELECT should lower");
		assert_eq!(stmts.len(), 1);
		assert!(
			matches!(stmts[0], TopLevelStatement::Plan(ref p) if matches!(**p, LogicalOp::Explain(_)))
		);

		assert!(
			parse_to_statements("EXPLAIN DELETE FROM t", &caps, &config).is_err(),
			"EXPLAIN of non-SELECT must be rejected"
		);
	}

	#[test]
	fn test_validate_translated_statements_blocks_breakout() {
		let caps = Capabilities::all();
		let config = ParserConfig::default();

		let savepoint = &parse("SAVEPOINT `sp\nCREATE pwned:1;`").expect("parse")[0];
		let forged =
			syn::parse_with_capabilities("CREATE pwned:1;", &caps, &config).expect("parse");
		assert!(validate_translated_statements(savepoint, &forged.expressions).is_err());

		let set_stmt = &parse("SET @a = 1").expect("parse")[0];
		let forged_multi =
			syn::parse_with_capabilities("LET $`a` = 1; CREATE pwned:2;", &caps, &config)
				.expect("parse");
		assert!(validate_translated_statements(set_stmt, &forged_multi.expressions).is_err());

		let forged_protected =
			syn::parse_with_capabilities("LET $auth = 1;", &caps, &config).expect("parse");
		assert!(validate_translated_statements(set_stmt, &forged_protected.expressions).is_err());

		for show_sql in [
			"SHOW TABLES",
			"SHOW FULL TABLES",
			"SHOW TABLE STATUS",
			"SHOW DATABASES",
			"SHOW COLUMNS FROM `t`",
			"SHOW FULL COLUMNS FROM `t`",
			"DESCRIBE `t`",
			"SHOW CREATE TABLE `t`",
			"SHOW INDEX FROM `t`",
			"SHOW VARIABLES",
			"SHOW STATUS",
			"SHOW ENGINES",
			"SHOW COLLATION",
			"SHOW CHARACTER SET",
		] {
			parse_to_statements(show_sql, &caps, &config)
				.unwrap_or_else(|e| panic!("{show_sql} should validate: {e}"));
		}

		let show_stmt = &parse("SHOW INDEX FROM `t`").expect("parse")[0];
		let forged_unbound_call =
			syn::parse_with_capabilities("{ RETURN $unbound(1); }", &caps, &config).expect("parse");
		assert!(
			validate_translated_statements(show_stmt, &forged_unbound_call.expressions).is_err()
		);
		let forged_mutating_closure = syn::parse_with_capabilities(
			"{ LET $f = |$x| { CREATE pwned:1; }; RETURN $f(1); }",
			&caps,
			&config,
		)
		.expect("parse");
		assert!(
			validate_translated_statements(show_stmt, &forged_mutating_closure.expressions)
				.is_err()
		);
	}

	#[cfg(feature = "kv-mem")]
	#[tokio::test]
	async fn test_mysql_identifier_injection_never_executes_surrealql() {
		use crate::dbs::Session;
		use crate::kvs::{Datastore, QueryRequest, QuerySource};

		let ds = Datastore::new("memory").await.expect("memory datastore");
		let session = Session::owner().with_ns("test").with_db("test");
		ds.run(QueryRequest::new(
			"DEFINE NAMESPACE test; DEFINE DATABASE test; DEFINE TABLE t SCHEMALESS; DEFINE TABLE pwned SCHEMALESS; CREATE t:1 SET x = 1;",
			&session,
		))
		.await
		.expect("seed table");

		let payloads = [
			"EXPLAIN SELECT 1 AS `a FROM t; CREATE pwned:1; --`",
			"EXPLAIN SELECT `x` AS `a; CREATE pwned:2; --` FROM `t`",
			"SAVEPOINT `sp\nCREATE pwned:3;`",
			"RELEASE SAVEPOINT `sp\r\nCREATE pwned:4;`",
			"ROLLBACK TO SAVEPOINT `sp\nCREATE pwned:5;`",
			"SET @`v = 1; CREATE pwned:6; --` = 1",
			"SET @@`sys\nCREATE pwned:7; --` = 1",
			"SET @x = CAST(1 AS `int> 1; CREATE pwned:8; --`)",
			"SET @x = INTERVAL 1 `d; CREATE pwned:9; --`",
			"SET @x = `1; CREATE pwned:10; --`(1)",
			"SHOW COLUMNS FROM `a``'; CREATE pwned:11; `",
			"DESCRIBE `a``'; CREATE pwned:12; `",
			"CREATE TABLE `fk_c; CREATE pwned:13; --` (`id` INT PRIMARY KEY, `ref_id; CREATE pwned:14; --` INT, CONSTRAINT `fk_n; CREATE pwned:15; --` FOREIGN KEY (`ref_id; CREATE pwned:14; --`) REFERENCES `t` (`id`))",
			"ALTER TABLE `t` ADD CONSTRAINT `fk_a; CREATE pwned:16; --` FOREIGN KEY (`x; CREATE pwned:17; --`) REFERENCES `t` (`id`)",
			"ALTER TABLE `t` DROP FOREIGN KEY `fk_d; CREATE pwned:18; --`",
			"ALTER TABLE `t` DROP CONSTRAINT `fk_dc; CREATE pwned:19; --`",
		];

		for sql in payloads {
			let _ = ds.run(QueryRequest::new(QuerySource::mysql(sql), &session)).await;
		}

		let check =
			ds.run(QueryRequest::new("SELECT * FROM pwned;", &session)).await.expect("check pwned");
		assert_eq!(check.len(), 1);
		let rows = check[0].result.as_ref().expect("select result");
		assert_eq!(
			rows,
			&surrealdb_types::Value::Array(surrealdb_types::Array::new()),
			"no `pwned` record may be created by any MySQL statement"
		);
	}
}
