//! PostgreSQL SQL front-end for SurrealDB.
//!
//! Provides direct AST-to-LogicalOp lowering for PostgreSQL queries,
//! executing read operations on the engine without textual
//! serialization or re-parsing.

pub mod lower;
pub mod security;
pub mod temp_tables;

use std::collections::HashMap;

use anyhow::Result;

use crate::dbs::{Capabilities, TopLevelStatement};
use crate::expr::logical::LogicalOp;
use crate::syn::ParserConfig;

/// Parse PostgreSQL SQL text into LogicalOp plans for all planned statements.
pub fn parse_to_plan(
	input: &str,
	_capabilities: &Capabilities,
	_config: &ParserConfig,
) -> Result<Vec<LogicalOp>> {
	let stmts = surrealdb_pgsql::parse_statements(input)
		.map_err(|e| anyhow::anyhow!("PostgreSQL parse error: {e}"))?;

	let mut plans = Vec::new();
	for stmt in &stmts {
		match lower::lower_stmt(stmt) {
			Ok(plan) => plans.push(plan),
			Err(e) => anyhow::bail!("Statement does not support logical planning: {e:?}"),
		}
	}
	Ok(plans)
}

/// Parse PostgreSQL SQL text and produce TopLevelStatements.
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
	lower_statements(&stmts, &surrealdb_sqlplan::EmptyCatalog, capabilities, config)
}

/// Parse PostgreSQL SQL text into its statements, without lowering them.
pub(crate) fn parse(input: &str) -> Result<Vec<surrealdb_pgsql::ast::stmt::Statement>> {
	surrealdb_pgsql::parse_statements(input)
		.map_err(|e| anyhow::anyhow!("PostgreSQL parse error: {e}"))
}

/// Lower parsed PostgreSQL statements to the statements the executor runs.
///
/// `catalog` describes the tables the statements name, which decides how a
/// column that holds a record link is compared and assigned; see
/// [`surrealdb_sqlplan::BinderCatalog::link_table`]. The statements are lowered before any of them
/// runs, so a statement is also described the columns that the DDL before it in `stmts` declares.
pub(crate) fn lower_statements(
	stmts: &[surrealdb_pgsql::ast::stmt::Statement],
	catalog: &dyn surrealdb_sqlplan::BinderCatalog,
	capabilities: &Capabilities,
	config: &ParserConfig,
) -> Result<Vec<TopLevelStatement>> {
	lower_statements_with_rls(stmts, &[], catalog, capabilities, config)
}

/// Lower parsed PostgreSQL statements, wrapping `INSERT` and `UPDATE` statements that carry an
/// active [`security::RlsWriteCheck`] with atomic `WITH CHECK` validation.
pub(crate) fn lower_statements_with_rls(
	stmts: &[surrealdb_pgsql::ast::stmt::Statement],
	rls_checks: &[Option<security::RlsWriteCheck>],
	catalog: &dyn surrealdb_sqlplan::BinderCatalog,
	_capabilities: &Capabilities,
	_config: &ParserConfig,
) -> Result<Vec<TopLevelStatement>> {
	let mut staged = surrealdb_sqlplan::StagedCatalog::new(catalog);
	let mut statements = Vec::new();
	// The vector columns that earlier statements of the request define, which the catalog, read
	// before any of them runs, does not hold.
	let mut defined = VectorColumns::default();
	for (idx, stmt) in stmts.iter().enumerate() {
		let rls_check = rls_checks.get(idx).and_then(Option::as_ref);
		let batch = BatchCatalog {
			inner: &staged,
			vectors: &defined,
		};
		let catalog: &dyn surrealdb_sqlplan::BinderCatalog = &batch;
		surrealdb_sqlplan::refuse_pgsql_materialized_view_write(stmt, catalog)
			.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
		match stmt {
			surrealdb_pgsql::ast::stmt::Statement::Select(select) => {
				let planned = surrealdb_sqlplan::plan_pgsql_select(select, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL SELECT lowering error: {e}"))?;
				statements.push(planned_query(planned)?);
			}
			surrealdb_pgsql::ast::stmt::Statement::Insert(insert)
				if surrealdb_sqlplan::pgsql_insert_needs_plan(insert, catalog) =>
			{
				// The rows a query that orders, limits, groups or joins yields are read by a
				// plan, which then writes them.
				let rls = rls_check
					.map(|check| security::build_rls_plan_check(check, catalog))
					.transpose()?;
				let plan =
					surrealdb_sqlplan::lower_pgsql_insert_select_with_rls(insert, catalog, rls)
						.map_err(|e| anyhow::anyhow!("PostgreSQL INSERT lowering error: {e}"))?;
				statements.push(TopLevelStatement::Plan(Box::new(plan)));
			}
			surrealdb_pgsql::ast::stmt::Statement::Insert(insert) => {
				let mut write = surrealdb_sqlplan::plan_pgsql_insert(insert, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL INSERT lowering error: {e}"))?;
				if let Some(check) = rls_check {
					write.statement =
						security::wrap_write_with_rls_check(write.statement, check, catalog)?;
				}
				statements.push(planned_write(write)?);
			}
			surrealdb_pgsql::ast::stmt::Statement::Update(update)
				if update.from.as_ref().is_some_and(|tables| !tables.is_empty()) =>
			{
				// The rows an `UPDATE ... FROM` writes are chosen by a join, which only a plan
				// expresses.
				let rls = rls_check
					.map(|check| security::build_rls_plan_check(check, catalog))
					.transpose()?;
				let plan = surrealdb_sqlplan::lower::lower_pgsql_update_from_with_rls(
					update, catalog, rls,
				)
				.map_err(|e| anyhow::anyhow!("PostgreSQL UPDATE lowering error: {e}"))?;
				statements.push(TopLevelStatement::Plan(Box::new(plan)));
			}
			surrealdb_pgsql::ast::stmt::Statement::Update(update) => {
				let mut write = surrealdb_sqlplan::plan_pgsql_update(update, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL UPDATE lowering error: {e}"))?;
				if let Some(check) = rls_check {
					write.statement =
						security::wrap_write_with_rls_check(write.statement, check, catalog)?;
				}
				statements.push(planned_write(write)?);
			}
			surrealdb_pgsql::ast::stmt::Statement::Delete(delete)
				if delete.using.as_ref().is_some_and(|tables| !tables.is_empty()) =>
			{
				// As for `UPDATE ... FROM`, the rows a `DELETE ... USING` removes are chosen by a
				// join.
				let plan = surrealdb_sqlplan::lower::lower_pgsql_delete_using(delete, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL DELETE lowering error: {e}"))?;
				statements.push(TopLevelStatement::Plan(Box::new(plan)));
			}
			surrealdb_pgsql::ast::stmt::Statement::Delete(delete) => {
				let write = surrealdb_sqlplan::plan_pgsql_delete(delete, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL DELETE lowering error: {e}"))?;
				statements.push(planned_write(write)?);
			}
			surrealdb_pgsql::ast::stmt::Statement::Truncate(truncate) => {
				for table in &truncate.tables {
					surrealdb_sqlplan::resolve_pgsql_table_name(&table.parts, Some(catalog))
						.map_err(|e| anyhow::anyhow!("PostgreSQL TRUNCATE lowering error: {e}"))?;
				}
				let expr = surrealdb_sqlplan::lower_pgsql_truncate_with(truncate, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL TRUNCATE lowering error: {e}"))?;
				statements
					.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
			}
			surrealdb_pgsql::ast::stmt::Statement::CreateTableAs(ctas) => {
				surrealdb_sqlplan::resolve_pgsql_table_name(&ctas.name.parts, Some(catalog))
					.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				let (ddl_exprs, plan) =
					surrealdb_sqlplan::lower_pgsql_create_table_as(ctas, catalog)
						.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				staged.stage(&ddl_exprs);
				if let Some(plan) = plan {
					statements.push(TopLevelStatement::Plan(Box::new(plan)));
				} else if ddl_exprs.is_empty() {
					statements.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(
						surrealdb_expr::expr::Expr::Block(Box::new(surrealdb_expr::expr::Block(
							Vec::new(),
						))),
					)));
				} else {
					for expr in ddl_exprs {
						statements.push(surface_statement(
							surrealdb_expr::parser::TopLevelExpr::Expr(expr),
						));
					}
				}
			}
			surrealdb_pgsql::ast::stmt::Statement::CreateView(view)
				if view.materialized.is_some() =>
			{
				let Some(clauses) = view.materialized.as_ref() else {
					unreachable!("guard checked materialized.is_some()");
				};
				surrealdb_sqlplan::resolve_pgsql_table_name(&view.name.parts, Some(catalog))
					.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				let (ddl_exprs, plan) =
					surrealdb_sqlplan::lower_pgsql_create_materialized_view(view, clauses, catalog)
						.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				staged.stage(&ddl_exprs);
				if let Some(plan) = plan {
					statements.push(TopLevelStatement::Plan(Box::new(plan)));
				} else if ddl_exprs.is_empty() {
					statements.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(
						surrealdb_expr::expr::Expr::Block(Box::new(surrealdb_expr::expr::Block(
							Vec::new(),
						))),
					)));
				} else {
					for expr in ddl_exprs {
						statements.push(surface_statement(
							surrealdb_expr::parser::TopLevelExpr::Expr(expr),
						));
					}
				}
			}
			surrealdb_pgsql::ast::stmt::Statement::RefreshMaterializedView(refresh) => {
				surrealdb_sqlplan::resolve_pgsql_table_name(&refresh.name.parts, Some(catalog))
					.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				let (ddl_exprs, plan) =
					surrealdb_sqlplan::lower_pgsql_refresh_materialized_view(refresh, catalog)
						.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				staged.stage(&ddl_exprs);
				if let Some(plan) = plan {
					statements.push(TopLevelStatement::Plan(Box::new(plan)));
				} else {
					for expr in ddl_exprs {
						statements.push(surface_statement(
							surrealdb_expr::parser::TopLevelExpr::Expr(expr),
						));
					}
				}
			}
			surrealdb_pgsql::ast::stmt::Statement::CreateTable(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateIndex(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateView(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterTable(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateType(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterType(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateDomain(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateSequence(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterSequence(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterDomain(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateCompositeType(_)
			| surrealdb_pgsql::ast::stmt::Statement::CommentOn(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateSchema(_)
			| surrealdb_pgsql::ast::stmt::Statement::Grant(_)
			| surrealdb_pgsql::ast::stmt::Statement::Revoke(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreatePolicy(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterPolicy(_)
			| surrealdb_pgsql::ast::stmt::Statement::DropPolicy(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateRole(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterRole(_)
			| surrealdb_pgsql::ast::stmt::Statement::DropRole(_)
			| surrealdb_pgsql::ast::stmt::Statement::Do(_)
			| surrealdb_pgsql::ast::stmt::Statement::AlterIndex(_)
			| surrealdb_pgsql::ast::stmt::Statement::Drop(_) => {
				let mut table = None;
				for parts in ddl_table_names(stmt) {
					let (_, name) =
						surrealdb_sqlplan::resolve_pgsql_table_name(parts, Some(catalog))
							.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
					table.get_or_insert(name);
				}
				let mut dropped = Vec::new();
				if let surrealdb_pgsql::ast::stmt::Statement::Drop(drop) = stmt
					&& matches!(drop.object_type, surrealdb_pgsql::ast::stmt::DropObjectType::Table)
				{
					for parts in ddl_table_names(stmt) {
						if let Ok((_, name)) =
							surrealdb_sqlplan::resolve_pgsql_table_name(parts, Some(catalog))
						{
							dropped.push(name);
						}
					}
				}
				let exprs = surrealdb_sqlplan::lower_pgsql_ddl_with(stmt, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				if let surrealdb_pgsql::ast::stmt::Statement::CreateTable(create) = stmt
					&& let Some(table) = &table
				{
					// With `IF NOT EXISTS` the table may already exist; the definition is taken to
					// apply, as the usual use of the clause is to create the table.
					defined.add_columns(table.as_str(), create.columns.iter());
				} else if let surrealdb_pgsql::ast::stmt::Statement::AlterTable(alter) = stmt
					&& let Some(table) = &table
				{
					for action in &alter.actions {
						defined.apply(table.as_str(), action);
					}
				}
				for name in &dropped {
					defined.drop_table(name.as_str());
				}
				staged.stage(&exprs);
				for expr in exprs {
					statements
						.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
				}
			}
			surrealdb_pgsql::ast::stmt::Statement::Explain(explain)
				if matches!(
					*explain.statement,
					surrealdb_pgsql::ast::stmt::Statement::Select(_)
				) =>
			{
				// The plan described is the one the select runs as, not a translation of it.
				let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &*explain.statement
				else {
					unreachable!("the guard matched a select");
				};
				let plan = lower::lower_select_with(select, catalog)
					.map_err(|e| anyhow::anyhow!("PostgreSQL SELECT lowering error: {e}"))?;
				// The plan is the engine's text plan: `ANALYZE` and `VERBOSE` take a boolean,
				// `FORMAT` only names `text`, and an option that has an argument and is none of
				// these is refused rather than answered as if it were absent.
				let mut analyze = false;
				for option in &explain.options {
					let name = option.name.to_ascii_lowercase();
					let supported = match name.as_str() {
						"analyze" => option.boolean().map(|on| analyze = on).is_some(),
						"verbose" => option.boolean().is_some(),
						"format" => {
							option.arg.as_deref().is_some_and(|f| f.eq_ignore_ascii_case("text"))
						}
						_ => option.arg.is_none(),
					};
					if !supported {
						return Err(anyhow::anyhow!(
							"PostgreSQL SELECT lowering error: unsupported statement: \
							 EXPLAIN option {name} is not supported with this value"
						));
					}
				}
				statements.push(TopLevelStatement::Plan(Box::new(LogicalOp::Explain(
					crate::expr::logical::LogicalExplain {
						input: Box::new(plan),
						analyze,
						format: crate::expr::ExplainFormat::Text,
					},
				))));
			}
			surrealdb_pgsql::ast::stmt::Statement::CreateExtension(_)
			| surrealdb_pgsql::ast::stmt::Statement::CreateDatabase(_)
			| surrealdb_pgsql::ast::stmt::Statement::DropDatabase(_)
			| surrealdb_pgsql::ast::stmt::Statement::Unsupported(_) => {
				let exprs = surrealdb_sqlplan::lower_pgsql_ddl(stmt)
					.map_err(|e| anyhow::anyhow!("PostgreSQL DDL lowering error: {e}"))?;
				for expr in exprs {
					statements
						.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(expr)));
				}
			}
			surrealdb_pgsql::ast::stmt::Statement::Empty => {}
			surrealdb_pgsql::ast::stmt::Statement::Transaction(tx) => {
				use surrealdb_expr::parser::{
					BeginOptions, IsolationLevel, ReadOnly, TopLevelExpr,
				};
				use surrealdb_pgsql::ast::stmt::{
					IsolationLevel as PgIsolationLevel, TransactionStmt,
				};
				match tx {
					TransactionStmt::Begin {
						read_only,
						isolation,
						..
					} => {
						let isolation = match isolation {
							None => None,
							Some(PgIsolationLevel::Serializable) => {
								Some(IsolationLevel::Serializable)
							}
							Some(PgIsolationLevel::RepeatableRead) => {
								Some(IsolationLevel::Snapshot)
							}
							Some(PgIsolationLevel::ReadCommitted) => {
								anyhow::bail!(
									"PostgreSQL DDL lowering error: unsupported statement: \
									 ISOLATION LEVEL READ COMMITTED is not supported; use \
									 REPEATABLE READ or SERIALIZABLE"
								);
							}
							Some(PgIsolationLevel::ReadUncommitted) => {
								anyhow::bail!(
									"PostgreSQL DDL lowering error: unsupported statement: \
									 ISOLATION LEVEL READ UNCOMMITTED is not supported; use \
									 REPEATABLE READ or SERIALIZABLE"
								);
							}
						};
						let read_only = (*read_only).then_some(ReadOnly {
							max_staleness: None,
							strict: false,
						});
						statements.push(surface_statement(TopLevelExpr::Begin(BeginOptions {
							isolation,
							read_only,
						})));
					}
					TransactionStmt::Commit {
						..
					} => statements.push(surface_statement(TopLevelExpr::Commit)),
					TransactionStmt::Rollback {
						..
					} => statements.push(surface_statement(TopLevelExpr::Cancel)),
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
			surrealdb_pgsql::ast::stmt::Statement::CreatePropertyGraph(graph) => {
				use surrealdb_expr::expr::Expr;
				use surrealdb_expr::expr::statements::define::{
					DefineStatement, DefineTableStatement,
				};
				use surrealdb_expr::expr::table_type::{Relation, TableType};
				use surrealdb_strand::TableName;

				for vt in &graph.vertex_tables {
					let name = vt.table_name.parts.last().map(String::as_str).unwrap_or("vertex");
					let def = DefineTableStatement {
						name: Expr::Table(TableName::from(name)),
						table_type: TableType::Normal,
						..Default::default()
					};
					statements.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(
						Expr::Define(Box::new(DefineStatement::Table(def))),
					)));
				}
				for et in &graph.edge_tables {
					let name = et.table_name.parts.last().map(String::as_str).unwrap_or("edge");
					let src = et.source_table.parts.last().map(String::as_str).unwrap_or("any");
					let tgt = et.target_table.parts.last().map(String::as_str).unwrap_or("any");
					let def = DefineTableStatement {
						name: Expr::Table(TableName::from(name)),
						table_type: TableType::Relation(Relation {
							from: vec![TableName::from(src)],
							to: vec![TableName::from(tgt)],
							enforced: false,
							lightweight: false,
						}),
						..Default::default()
					};
					statements.push(surface_statement(surrealdb_expr::parser::TopLevelExpr::Expr(
						Expr::Define(Box::new(DefineStatement::Table(def))),
					)));
				}
			}
			surrealdb_pgsql::ast::stmt::Statement::DropPropertyGraph(_) => {}
			surrealdb_pgsql::ast::stmt::Statement::Copy(_) => {
				anyhow::bail!(
					"PostgreSQL DDL lowering error: unsupported statement: COPY is a streaming \
					 wire protocol command"
				);
			}
			surrealdb_pgsql::ast::stmt::Statement::Prepare(_)
			| surrealdb_pgsql::ast::stmt::Statement::Execute(_)
			| surrealdb_pgsql::ast::stmt::Statement::Deallocate(_) => {
				anyhow::bail!(
					"PostgreSQL DDL lowering error: unsupported statement: SQL \
					 PREPARE/EXECUTE/DEALLOCATE statements are not supported; use extended query \
					 protocol"
				);
			}
			surrealdb_pgsql::ast::stmt::Statement::Set(set) => {
				anyhow::bail!(
					"PostgreSQL DDL lowering error: unsupported statement: SET {} is not supported",
					set.name
				);
			}
			surrealdb_pgsql::ast::stmt::Statement::Show(show) => {
				anyhow::bail!(
					"PostgreSQL DDL lowering error: unsupported statement: SHOW {} is not \
					 supported",
					show.name
				);
			}
			surrealdb_pgsql::ast::stmt::Statement::Reset(reset) => {
				anyhow::bail!(
					"PostgreSQL DDL lowering error: unsupported statement: RESET {} is not \
					 supported",
					reset.name
				);
			}
			surrealdb_pgsql::ast::stmt::Statement::Discard(_) => {
				anyhow::bail!(
					"PostgreSQL DDL lowering error: unsupported statement: DISCARD is a session \
					 wire protocol command"
				);
			}
			surrealdb_pgsql::ast::stmt::Statement::Explain(_) => {
				anyhow::bail!(
					"PostgreSQL EXPLAIN lowering error: unsupported statement: EXPLAIN is only \
					 supported for SELECT statements"
				);
			}
		}
	}
	Ok(statements)
}

fn surface_statement(stmt: impl Into<surrealdb_expr::parser::TopLevelExpr>) -> TopLevelStatement {
	TopLevelStatement::Ast(stmt.into())
}

/// The statement that runs a write together with the values its subqueries hold.
///
/// A write that reads no subquery runs as the statement it lowered to. One that does runs as one
/// plan: each of its bindings is bound to the value of its plan, in order, and the write runs
/// after them, in the same transaction.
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

/// The statement that runs a select together with the data-modifying statements of its `WITH`
/// clause.
///
/// A select whose clause holds none runs as its plan. One whose clause holds some runs as one
/// plan: each step binds a variable, in the order the clause lists its queries, and a
/// data-modifying statement runs as the step that binds the rows it wrote; the select runs after
/// them, in the same transaction, and reads the variables.
fn planned_query(planned: surrealdb_sqlplan::PlannedQuery) -> Result<TopLevelStatement> {
	use surrealdb_sqlplan::QueryStep;

	use crate::expr::logical::{LogicalLet, LogicalOp, LogicalSequence};

	if planned.steps.is_empty() {
		return Ok(TopLevelStatement::Plan(Box::new(planned.plan)));
	}
	let mut stmts = Vec::with_capacity(planned.steps.len() + 1);
	for step in planned.steps {
		let (name, value) = match step {
			QueryStep::Bind(binding) => (binding.name, binding.plan),
			QueryStep::Write {
				variable,
				statement,
			} => (variable, crate::dbs::executor::lower_statement(statement)?),
		};
		stmts.push(LogicalOp::Let(LogicalLet {
			name,
			kind: None,
			value: Box::new(value),
			synthetic: false,
		}));
	}
	stmts.push(planned.plan);
	Ok(TopLevelStatement::Plan(Box::new(LogicalOp::Sequence(LogicalSequence {
		stmts,
	}))))
}

/// The qualified names of the tables a DDL statement names, which are resolved against the
/// catalog before the statement is lowered.
fn ddl_table_names(stmt: &surrealdb_pgsql::ast::stmt::Statement) -> Vec<&[String]> {
	use surrealdb_pgsql::ast::stmt::{CommentObjectType, Statement, TableRef};
	match stmt {
		Statement::CreateTable(create) => vec![create.name.parts.as_slice()],
		Statement::CreateTableAs(ctas) => vec![ctas.name.parts.as_slice()],
		Statement::CreateIndex(idx) => vec![idx.table.parts.as_slice()],
		Statement::CreateView(view) => {
			let mut names = vec![view.name.parts.as_slice()];
			for table_ref in &view.query.from {
				if let TableRef::Table {
					name,
					..
				} = table_ref
				{
					names.push(name.parts.as_slice());
				}
			}
			names
		}
		Statement::RefreshMaterializedView(refresh) => vec![refresh.name.parts.as_slice()],
		Statement::AlterTable(alter) => vec![alter.name.parts.as_slice()],
		Statement::Drop(drop) => drop.names.iter().map(|name| name.parts.as_slice()).collect(),
		// The table of a column is named by the parts before the column; the objects that are
		// not tables name none.
		Statement::CommentOn(comment) => match comment.object_type {
			CommentObjectType::Table
			| CommentObjectType::View
			| CommentObjectType::MaterializedView => vec![comment.name.parts.as_slice()],
			CommentObjectType::Column => {
				comment.name.parts.split_last().map(|(_, table)| vec![table]).unwrap_or_default()
			}
			CommentObjectType::Index
			| CommentObjectType::Schema
			| CommentObjectType::Type
			| CommentObjectType::Domain
			| CommentObjectType::Sequence => Vec::new(),
		},
		Statement::CreateType(create) => vec![create.name.parts.as_slice()],
		Statement::AlterType(alter) => vec![alter.name.parts.as_slice()],
		Statement::CreateDomain(create) => vec![create.name.parts.as_slice()],
		Statement::CreateSequence(create) => vec![create.name.parts.as_slice()],
		Statement::AlterSequence(alter) => vec![alter.name.parts.as_slice()],
		Statement::AlterDomain(alter) => vec![alter.name.parts.as_slice()],
		Statement::CreateCompositeType(create) => vec![create.name.parts.as_slice()],
		Statement::Grant(grant) => grant.tables.iter().map(|t| t.parts.as_slice()).collect(),
		Statement::Revoke(revoke) => revoke.tables.iter().map(|t| t.parts.as_slice()).collect(),
		Statement::CreatePolicy(policy) => vec![policy.table.parts.as_slice()],
		Statement::AlterPolicy(policy) => vec![policy.table.parts.as_slice()],
		Statement::DropPolicy(policy) => vec![policy.table.parts.as_slice()],
		Statement::CreateRole(_)
		| Statement::AlterRole(_)
		| Statement::DropRole(_)
		| Statement::Do(_)
		| Statement::AlterIndex(_) => Vec::new(),
		Statement::Unsupported(_)
		| Statement::Select(_)
		| Statement::Insert(_)
		| Statement::Update(_)
		| Statement::Delete(_)
		| Statement::Truncate(_)
		| Statement::Copy(_)
		| Statement::CreateSchema(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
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
		| Statement::Empty
		| Statement::CreateExtension(_) => Vec::new(),
	}
}

/// What statements of a request say of the columns they define, by table and column: the
/// dimensions of a vector column, or `None` for a column that is not one, which the catalog may
/// still hold as one.
#[derive(Default)]
struct VectorColumns(HashMap<(String, String), Option<usize>>, std::collections::HashSet<String>);

impl VectorColumns {
	/// Note the columns of `columns`, which are added to `table`.
	fn add_columns<'a>(
		&mut self,
		table: &str,
		columns: impl Iterator<Item = &'a surrealdb_pgsql::ast::stmt::ColumnDef>,
	) {
		for column in columns {
			self.set(table, &column.name, &column.data_type);
		}
	}

	/// Note that `column` of `table` has the type `data_type`.
	fn set(&mut self, table: &str, column: &str, data_type: &surrealdb_pgsql::ast::expr::TypeName) {
		let kind = surrealdb_sqlplan::map_pgsql_type(data_type);
		let dimensions = if let crate::expr::Kind::Array(element, Some(count)) = kind
			&& matches!(*element, crate::expr::Kind::Float)
			&& data_type.array_bounds.is_empty()
		{
			usize::try_from(count).ok()
		} else {
			None
		};
		self.0.insert((table.to_owned(), column.to_owned()), dimensions);
	}

	/// Note what the action of an `ALTER TABLE` of `table` does to its columns.
	fn apply(&mut self, table: &str, action: &surrealdb_pgsql::ast::stmt::AlterTableAction) {
		use surrealdb_pgsql::ast::stmt::AlterTableAction;
		if let AlterTableAction::AddColumn {
			column,
			..
		} = action
		{
			self.set(table, &column.name, &column.data_type);
		} else if let AlterTableAction::AlterColumnType {
			name,
			data_type,
			..
		} = action
		{
			self.set(table, name, data_type);
		} else if let AlterTableAction::DropColumn {
			name,
			..
		} = action
		{
			self.forget(table, name);
		} else if let AlterTableAction::RenameColumn {
			old_name,
			new_name,
		} = action
		{
			if let Some(dims) = self.0.get(&(table.to_owned(), old_name.clone())).copied() {
				self.0.insert((table.to_owned(), new_name.clone()), dims);
			}
			self.forget(table, old_name);
		}
	}

	/// Note that `column` of `table` is dropped.
	fn forget(&mut self, table: &str, column: &str) {
		self.0.insert((table.to_owned(), column.to_owned()), None);
	}

	/// What the request says of `column` of `table`, if anything.
	fn get(&self, table: &str, column: &str) -> Option<Option<usize>> {
		self.0
			.get(&(table.to_owned(), column.to_owned()))
			.copied()
			.or_else(|| self.1.contains(table).then_some(None))
	}

	/// Note that `table` is dropped, with every column it had.
	fn drop_table(&mut self, table: &str) {
		self.0.retain(|(name, _), _| name != table);
		self.1.insert(table.to_owned());
	}
}

/// A catalog that describes, besides what `inner` does, the vector columns that earlier
/// statements of the request define.
struct BatchCatalog<'a> {
	inner: &'a dyn surrealdb_sqlplan::BinderCatalog,
	vectors: &'a VectorColumns,
}

impl surrealdb_sqlplan::BinderCatalog for BatchCatalog<'_> {
	fn parameter_type(&self, number: usize) -> Option<surrealdb_sqlplan::ParameterType> {
		self.inner.parameter_type(number)
	}

	fn bound_parameter_type(&self, number: usize) -> Option<i32> {
		self.inner.bound_parameter_type(number)
	}

	fn enum_type(&self, name: &str) -> Option<surrealdb_sqlplan::EnumType> {
		self.inner.enum_type(name)
	}

	fn enum_types(&self) -> Vec<surrealdb_sqlplan::EnumType> {
		self.inner.enum_types()
	}

	fn domain_type(&self, name: &str) -> Option<surrealdb_sqlplan::DomainType> {
		self.inner.domain_type(name)
	}

	fn composite_type(&self, name: &str) -> Option<surrealdb_sqlplan::CompositeType> {
		self.inner.composite_type(name)
	}

	fn domain_types(&self) -> Vec<surrealdb_sqlplan::DomainType> {
		self.inner.domain_types()
	}

	fn composite_types(&self) -> Vec<surrealdb_sqlplan::CompositeType> {
		self.inner.composite_types()
	}

	fn get_table(
		&self,
		schema: Option<&str>,
		name: &str,
	) -> Option<surrealdb_sqlplan::TableSchema> {
		self.inner.get_table(schema, name)
	}

	fn table_exists(&self, schema: Option<&str>, name: &str) -> bool {
		self.inner.table_exists(schema, name)
	}

	fn current_database(&self) -> Option<&str> {
		self.inner.current_database()
	}

	fn all_tables(&self) -> Vec<surrealdb_sqlplan::TableSchema> {
		self.inner.all_tables()
	}

	fn schemas(&self) -> Vec<String> {
		self.inner.schemas()
	}

	fn roles(&self) -> Vec<surrealdb_sqlplan::RoleInfo> {
		self.inner.roles()
	}

	fn user_sequences(&self) -> Vec<surrealdb_sqlplan::SequenceInfo> {
		self.inner.user_sequences()
	}

	fn other_databases(&self) -> Vec<(String, Vec<surrealdb_sqlplan::TableSchema>)> {
		self.inner.other_databases()
	}

	fn sql_view(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<surrealdb_sqlplan::SqlViewInfo> {
		self.inner.sql_view(schema, table)
	}

	fn column_generated(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::GeneratedColumn> {
		self.inner.column_generated(schema, table, column)
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.inner.column_collation(schema, table, column)
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		self.inner.record_id_column(schema, table)
	}

	fn lists_every_table(&self) -> bool {
		self.inner.lists_every_table()
	}

	fn metadata_table(&self) -> Option<bool> {
		self.inner.metadata_table()
	}

	fn column_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> surrealdb_sqlplan::SqlType {
		match self.vectors.get(table, column) {
			Some(Some(_)) => surrealdb_sqlplan::SqlType::Vector,
			// The batch makes the column something other than a vector, so a vector type the
			// catalog read before the batch holds for it is stale.
			Some(None) => {
				let ty = self.inner.column_type(schema, table, column);
				if ty == surrealdb_sqlplan::SqlType::Vector {
					surrealdb_sqlplan::SqlType::Unknown
				} else {
					ty
				}
			}
			None => self.inner.column_type(schema, table, column),
		}
	}

	fn constraint_tables(&self) -> Vec<surrealdb_sqlplan::TableSchema> {
		self.inner.constraint_tables()
	}

	fn foreign_key_action(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::ReferentialAction> {
		self.inner.foreign_key_action(schema, table, column)
	}

	fn column_indexed(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		self.inner.column_indexed(schema, table, column)
	}

	fn relation(&self, table: &str) -> surrealdb_sqlplan::Relation {
		self.inner.relation(table)
	}

	fn allows_temp_table(&self, name: &str) -> bool {
		self.inner.allows_temp_table(name)
	}

	fn defers_schema_checks(&self) -> bool {
		self.inner.defers_schema_checks()
	}

	fn link_table(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		self.inner.link_table(schema, table, column)
	}

	fn link_admits_none(&self, schema: Option<&str>, table: &str, column: &str) -> bool {
		self.inner.link_admits_none(schema, table, column)
	}

	fn column_enum(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::EnumColumn> {
		self.inner.column_enum(schema, table, column)
	}

	fn null_columns(&self, schema: Option<&str>, table: &str) -> Vec<String> {
		self.inner.null_columns(schema, table)
	}

	fn generates_key(&self, schema: Option<&str>, table: &str) -> bool {
		self.inner.generates_key(schema, table)
	}

	fn positional_columns(&self, schema: Option<&str>, table: &str) -> Option<Vec<String>> {
		self.inner.positional_columns(schema, table)
	}

	fn default_columns(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, surrealdb_expr::expr::Expr)> {
		self.inner.default_columns(schema, table)
	}

	fn column_shape(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> Option<surrealdb_sqlplan::ColumnShape> {
		self.inner.column_shape(schema, table, column)
	}

	fn hnsw_indexes(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Vec<(String, surrealdb_sqlplan::vector::VectorMetric)> {
		self.inner.hnsw_indexes(schema, table)
	}

	fn vector_dimension(&self, schema: Option<&str>, table: &str, column: &str) -> Option<usize> {
		match self.vectors.get(table, column) {
			Some(dimensions) => dimensions,
			None => self.inner.vector_dimension(schema, table, column),
		}
	}

	fn write_type(
		&self,
		schema: Option<&str>,
		table: &str,
		column: &str,
	) -> surrealdb_sqlplan::SqlType {
		match self.vectors.get(table, column) {
			Some(_) => surrealdb_sqlplan::SqlType::Unknown,
			None => self.inner.write_type(schema, table, column),
		}
	}

	fn current_principal(&self) -> Option<surrealdb_sqlplan::SqlPrincipal> {
		self.inner.current_principal()
	}

	fn table_security(
		&self,
		schema: Option<&str>,
		table: &str,
	) -> Option<surrealdb_sqlplan::TableSecurityInfo> {
		self.inner.table_security(schema, table)
	}
}

#[cfg(test)]
mod batch_tests {
	use surrealdb_sqlplan::BinderCatalog;

	use super::*;

	fn catalog_after(sql: &str) -> VectorColumns {
		let mut defined = VectorColumns::default();
		for stmt in surrealdb_pgsql::parse_statements(sql).expect("parse") {
			if let surrealdb_pgsql::ast::stmt::Statement::CreateTable(create) = &stmt {
				defined.add_columns("t", create.columns.iter());
			} else if let surrealdb_pgsql::ast::stmt::Statement::AlterTable(alter) = &stmt {
				for action in &alter.actions {
					defined.apply("t", action);
				}
			}
		}
		defined
	}

	#[test]
	fn a_column_type_change_in_the_batch_replaces_the_vector_it_was() {
		let defined = catalog_after(
			"CREATE TABLE t (v vector(2), w text); ALTER TABLE t ALTER COLUMN v TYPE text; ALTER TABLE t ALTER COLUMN w TYPE vector(3)",
		);
		let catalog = BatchCatalog {
			inner: &surrealdb_sqlplan::EmptyCatalog,
			vectors: &defined,
		};
		assert_eq!(catalog.vector_dimension(None, "t", "v"), None);
		assert_eq!(catalog.vector_dimension(None, "t", "w"), Some(3));
	}

	#[test]
	fn a_column_the_catalog_holds_as_a_vector_is_what_the_batch_makes_it() {
		let mut held = surrealdb_sqlplan::MemoryCatalog::new();
		held.add_vector("t", "v", 3);
		let defined = catalog_after("ALTER TABLE t ALTER COLUMN v TYPE text");
		let catalog = BatchCatalog {
			inner: &held,
			vectors: &defined,
		};
		assert_eq!(catalog.vector_dimension(None, "t", "v"), None);
		let defined = catalog_after("ALTER TABLE t ALTER COLUMN v TYPE vector(5)");
		let catalog = BatchCatalog {
			inner: &held,
			vectors: &defined,
		};
		assert_eq!(catalog.vector_dimension(None, "t", "v"), Some(5));
	}

	#[test]
	fn a_dropped_table_has_no_vector_columns_until_it_is_created_again() {
		let mut held = surrealdb_sqlplan::MemoryCatalog::new();
		held.add_vector("t", "v", 3);
		let mut defined = VectorColumns::default();
		defined.drop_table("t");
		let catalog = BatchCatalog {
			inner: &held,
			vectors: &defined,
		};
		assert_eq!(catalog.vector_dimension(None, "t", "v"), None);
		let mut defined = catalog_after("CREATE TABLE t (v vector(2))");
		defined.drop_table("t");
		defined.add_columns("t", std::iter::empty());
		assert_eq!(defined.get("t", "v"), Some(None));
	}

	#[test]
	fn a_dropped_column_is_no_longer_a_vector() {
		let defined = catalog_after("CREATE TABLE t (v vector(2)); ALTER TABLE t DROP COLUMN v");
		let catalog = BatchCatalog {
			inner: &surrealdb_sqlplan::EmptyCatalog,
			vectors: &defined,
		};
		assert_eq!(catalog.vector_dimension(None, "t", "v"), None);
	}
}
