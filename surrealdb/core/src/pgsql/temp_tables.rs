//! Session-scoped temporary table rewriting for PostgreSQL statements (Phase 5B.2).
//!
//! Temporary tables are backed by internal SurrealDB tables under each connection's unique
//! `__sql_tmp_<session_uuid>_` prefix.
//!
//! SECURITY:
//! - Any direct user SQL reference to the reserved `__sql_tmp_` prefix is rejected fail-closed
//!   before rewriting, so no session can read, write, alter, drop, or probe another session's (or
//!   its own raw) backing tables.
//! - `ALTER TABLE <temp> RENAME TO <new>` keeps the renamed backing table under the session's
//!   `__sql_tmp_<session_uuid>_` prefix so a temporary table can never escape session isolation.
//! - `ON COMMIT` clauses on non-temporary tables are rejected with SQLSTATE `42601`.

use std::collections::{HashMap, HashSet};

use surrealdb_pgsql::ast::expr::{ColumnRef, Expr, QualifiedName, WindowFrameBound};
use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, ColumnConstraint, CopyTarget, CreateTableAsStmt, CreateTableStmt,
	DropObjectType, JoinCondition, OnCommitAction, OnConflictAction, SelectStmt, Statement,
	TableAlias, TableConstraint, TableRef, WithClause,
};
use surrealdb_sqlplan::catalog::metadata::is_temp_backing_table;
use surrealdb_types::{Error as TypesError, NotFoundError};

use crate::dbs::{Session, TempOnCommit, TempTableEntry};

/// Single session-table metadata mutation triggered by a successfully executed SQL statement.
#[derive(Clone, Debug)]
pub(crate) enum TempTableOp {
	Create {
		logical: String,
		physical: String,
		on_commit: TempOnCommit,
	},
	Drop {
		logical: String,
	},
	Rename {
		old_logical: String,
		new_logical: String,
		new_physical: String,
	},
}

/// Per-statement temporary table mutations collected while rewriting a PostgreSQL request.
#[derive(Clone, Debug, Default)]
pub(crate) struct TempTableEffects {
	/// Operations per input statement index.
	pub(crate) per_statement: Vec<Vec<TempTableOp>>,
}

impl TempTableEffects {
	/// Whether any statement in the request creates, drops, or renames a temporary table.
	pub(crate) fn is_empty(&self) -> bool {
		self.per_statement.iter().all(Vec::is_empty)
	}

	/// Commit all operations whose corresponding statement succeeded into `session.temp_tables`.
	pub(crate) fn apply(&self, session: &Session, succeeded_count: usize) {
		for ops in self.per_statement.iter().take(succeeded_count) {
			for op in ops {
				match op {
					TempTableOp::Create {
						logical,
						physical,
						on_commit,
					} => {
						session.temp_tables.register(logical.clone(), physical.clone(), *on_commit);
					}
					TempTableOp::Drop {
						logical,
					} => {
						session.temp_tables.unregister(logical);
					}
					TempTableOp::Rename {
						old_logical,
						new_logical,
						new_physical,
					} => {
						let on_commit = session
							.temp_tables
							.unregister(old_logical)
							.map(|e| e.on_commit)
							.unwrap_or_default();
						session.temp_tables.register(
							new_logical.clone(),
							new_physical.clone(),
							on_commit,
						);
					}
				}
			}
		}
	}
}

fn map_on_commit(action: Option<OnCommitAction>) -> TempOnCommit {
	match action {
		None | Some(OnCommitAction::PreserveRows) => TempOnCommit::PreserveRows,
		Some(OnCommitAction::DeleteRows) => TempOnCommit::DeleteRows,
		Some(OnCommitAction::Drop) => TempOnCommit::Drop,
	}
}

/// Reject any direct user reference to an internal `__sql_tmp_*` backing table.
fn reject_raw_temp_name(name: &QualifiedName) -> Result<(), TypesError> {
	// SECURITY: Block direct references to physical temporary table backing names.
	for part in &name.parts {
		if is_temp_backing_table(part) {
			return Err(TypesError::not_allowed(
				format!("permission denied for table \"{part}\""),
				None::<surrealdb_types::NotAllowedError>,
			));
		}
	}
	Ok(())
}

fn is_pg_temp_schema(schema: &str) -> bool {
	schema.eq_ignore_ascii_case("pg_temp")
}

/// Rewrite PostgreSQL statements in-place for `session`'s temporary tables, returning the
/// mutations to apply once execution succeeds and the session's backing prefix (if any temp
/// table is active or created by this batch).
pub(crate) fn rewrite_pgsql_statements(
	stmts: &mut [Statement],
	session: &Session,
) -> Result<(TempTableEffects, Option<String>), TypesError> {
	let mut active = session.temp_tables.snapshot();
	let mut prefix = session.temp_tables.prefix_if_initialized();
	let mut effects = TempTableEffects {
		per_statement: Vec::with_capacity(stmts.len()),
	};

	for stmt in stmts.iter_mut() {
		let mut ops = Vec::new();
		rewrite_statement(stmt, &mut active, &mut prefix, session, &mut ops, true)?;
		effects.per_statement.push(ops);
	}

	Ok((effects, prefix))
}

/// Rewrite a single cloned PostgreSQL `SelectStmt` against `session`'s currently registered
/// temporary tables (for descriptor analysis in `pgwire` without mutating session state).
pub fn rewrite_pgsql_select_for_describe(
	select: &mut SelectStmt,
	session: &Session,
) -> Result<(), TypesError> {
	let active = session.temp_tables.snapshot();
	let ctes = HashSet::new();
	rewrite_select(select, &active, &ctes)
}

/// Rewrite a single cloned PostgreSQL `Statement` against `session`'s currently registered
/// temporary tables (for write/COPY descriptor analysis in `pgwire` without mutating state).
pub fn rewrite_pgsql_statement_for_describe(
	stmt: &mut Statement,
	session: &Session,
) -> Result<(), TypesError> {
	let mut active = session.temp_tables.snapshot();
	let mut prefix = session.temp_tables.prefix_if_initialized();
	let mut ops = Vec::new();
	rewrite_statement(stmt, &mut active, &mut prefix, session, &mut ops, false)
}

fn ensure_prefix<'a>(prefix: &'a mut Option<String>, session: &Session) -> &'a str {
	prefix.get_or_insert_with(|| session.temp_tables.ensure_prefix()).as_str()
}

fn lookup_read_temp(
	name: &QualifiedName,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<Option<(String, String)>, TypesError> {
	reject_raw_temp_name(name)?;
	match name.parts.as_slice() {
		[tbl] => {
			if ctes.contains(tbl) {
				return Ok(None);
			}
			Ok(active.get(tbl).map(|entry| (tbl.clone(), entry.physical_name.clone())))
		}
		[schema, tbl] if is_pg_temp_schema(schema) => {
			if let Some(entry) = active.get(tbl) {
				Ok(Some((tbl.clone(), entry.physical_name.clone())))
			} else {
				Err(TypesError::not_found(
					format!("relation \"pg_temp.{tbl}\" does not exist"),
					NotFoundError::Table {
						name: format!("pg_temp.{tbl}"),
					},
				))
			}
		}
		_ => Ok(None),
	}
}

fn rewrite_qualified_for_read(
	name: &mut QualifiedName,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<Option<String>, TypesError> {
	if let Some((logical, physical)) = lookup_read_temp(name, active, ctes)? {
		name.parts = vec![physical];
		Ok(Some(logical))
	} else {
		Ok(None)
	}
}

fn extract_temp_create_logical(name: &QualifiedName) -> Result<String, TypesError> {
	reject_raw_temp_name(name)?;
	match name.parts.as_slice() {
		[tbl] => Ok(tbl.clone()),
		[schema, tbl] if is_pg_temp_schema(schema) => Ok(tbl.clone()),
		[schema, ..] => Err(TypesError::validation(
			format!("cannot create temporary relation in non-temporary schema \"{schema}\""),
			None,
		)),
		[] => Err(TypesError::validation("empty table name".to_owned(), None)),
	}
}

fn rewrite_create_table(
	create: &mut CreateTableStmt,
	active: &mut HashMap<String, TempTableEntry>,
	prefix: &mut Option<String>,
	session: &Session,
	ops: &mut Vec<TempTableOp>,
	allow_prefix_init: bool,
) -> Result<(), TypesError> {
	reject_raw_temp_name(&create.name)?;
	let explicit_pg_temp = create.name.parts.len() == 2 && is_pg_temp_schema(&create.name.parts[0]);
	let is_temp = create.temporary || explicit_pg_temp;

	if create.on_commit.is_some() && !is_temp {
		return Err(TypesError::validation(
			"ON COMMIT can only be used on temporary tables".to_owned(),
			None,
		));
	}

	let empty_ctes = HashSet::new();
	for like in &mut create.likes {
		rewrite_qualified_for_read(&mut like.source, active, &empty_ctes)?;
	}
	for col in &mut create.columns {
		for constraint in &mut col.constraints {
			match constraint {
				ColumnConstraint::References {
					table,
					..
				} => {
					rewrite_qualified_for_read(table, active, &empty_ctes)?;
				}
				ColumnConstraint::Default(expr)
				| ColumnConstraint::Check {
					expr,
					..
				}
				| ColumnConstraint::Generated {
					expr,
					..
				} => {
					rewrite_expr(expr, active, &empty_ctes)?;
				}
				ColumnConstraint::PrimaryKey {
					..
				}
				| ColumnConstraint::NotNull
				| ColumnConstraint::Null
				| ColumnConstraint::Unique {
					..
				}
				| ColumnConstraint::Identity {
					..
				}
				| ColumnConstraint::Collate(_)
				| ColumnConstraint::Unsupported {
					..
				} => {}
			}
		}
	}
	for constraint in &mut create.constraints {
		match constraint {
			TableConstraint::ForeignKey {
				ref_table,
				..
			} => {
				rewrite_qualified_for_read(ref_table, active, &empty_ctes)?;
			}
			TableConstraint::Check {
				expr,
				..
			} => {
				rewrite_expr(expr, active, &empty_ctes)?;
			}
			TableConstraint::PrimaryKey {
				..
			}
			| TableConstraint::Unique {
				..
			}
			| TableConstraint::Exclude {
				..
			} => {}
		}
	}

	if is_temp {
		let logical = extract_temp_create_logical(&create.name)?;
		let on_commit = map_on_commit(create.on_commit);
		let pfx = if allow_prefix_init {
			ensure_prefix(prefix, session).to_owned()
		} else {
			prefix.clone().unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
		};
		let physical = format!("{pfx}{logical}");
		create.name.parts = vec![physical.clone()];
		create.temporary = false;
		create.on_commit = None;
		if !create.if_not_exists || !active.contains_key(&logical) {
			active.insert(
				logical.clone(),
				TempTableEntry {
					physical_name: physical.clone(),
					on_commit,
				},
			);
			ops.push(TempTableOp::Create {
				logical,
				physical,
				on_commit,
			});
		}
	}
	Ok(())
}

fn rewrite_create_table_as(
	ctas: &mut CreateTableAsStmt,
	active: &mut HashMap<String, TempTableEntry>,
	prefix: &mut Option<String>,
	session: &Session,
	ops: &mut Vec<TempTableOp>,
	allow_prefix_init: bool,
) -> Result<(), TypesError> {
	reject_raw_temp_name(&ctas.name)?;
	let explicit_pg_temp = ctas.name.parts.len() == 2 && is_pg_temp_schema(&ctas.name.parts[0]);
	let is_temp = ctas.temporary || explicit_pg_temp;

	if ctas.on_commit.is_some() && !is_temp {
		return Err(TypesError::validation(
			"ON COMMIT can only be used on temporary tables".to_owned(),
			None,
		));
	}

	// Rewrite the source SELECT before registering the new temp table so self-shadowing
	// `CREATE TEMP TABLE t AS SELECT * FROM t` reads the existing table `t`.
	let empty_ctes = HashSet::new();
	rewrite_select(&mut ctas.query, active, &empty_ctes)?;

	if is_temp {
		let logical = extract_temp_create_logical(&ctas.name)?;
		let on_commit = map_on_commit(ctas.on_commit);
		let pfx = if allow_prefix_init {
			ensure_prefix(prefix, session).to_owned()
		} else {
			prefix.clone().unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
		};
		let physical = format!("{pfx}{logical}");
		ctas.name.parts = vec![physical.clone()];
		ctas.temporary = false;
		ctas.on_commit = None;
		if !ctas.if_not_exists || !active.contains_key(&logical) {
			active.insert(
				logical.clone(),
				TempTableEntry {
					physical_name: physical.clone(),
					on_commit,
				},
			);
			ops.push(TempTableOp::Create {
				logical,
				physical,
				on_commit,
			});
		}
	}
	Ok(())
}

fn rewrite_statement(
	stmt: &mut Statement,
	active: &mut HashMap<String, TempTableEntry>,
	prefix: &mut Option<String>,
	session: &Session,
	ops: &mut Vec<TempTableOp>,
	allow_prefix_init: bool,
) -> Result<(), TypesError> {
	let empty_ctes = HashSet::new();
	match stmt {
		Statement::CreateTable(create) => {
			rewrite_create_table(create, active, prefix, session, ops, allow_prefix_init)?;
		}
		Statement::CreateTableAs(ctas) => {
			rewrite_create_table_as(ctas, active, prefix, session, ops, allow_prefix_init)?;
		}
		Statement::Drop(drop) => {
			for name in &mut drop.names {
				reject_raw_temp_name(name)?;
				if drop.object_type == DropObjectType::Table {
					match name.parts.as_slice() {
						[tbl] => {
							if let Some(entry) = active.remove(tbl) {
								let logical = tbl.clone();
								name.parts = vec![entry.physical_name];
								ops.push(TempTableOp::Drop {
									logical,
								});
							}
						}
						[schema, tbl] if is_pg_temp_schema(schema) => {
							if let Some(entry) = active.remove(tbl) {
								let logical = tbl.clone();
								name.parts = vec![entry.physical_name];
								ops.push(TempTableOp::Drop {
									logical,
								});
							} else if drop.if_exists {
								let pfx = if allow_prefix_init {
									ensure_prefix(prefix, session).to_owned()
								} else {
									prefix
										.clone()
										.unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
								};
								name.parts = vec![format!("{pfx}__missing_{tbl}")];
							} else {
								return Err(TypesError::not_found(
									format!("table \"pg_temp.{tbl}\" does not exist"),
									NotFoundError::Table {
										name: format!("pg_temp.{tbl}"),
									},
								));
							}
						}
						_ => {}
					}
				}
			}
		}
		Statement::Select(select) => {
			rewrite_select(select, active, &empty_ctes)?;
		}
		Statement::Insert(insert) => {
			let mut ctes = empty_ctes.clone();
			if let Some(with) = &mut insert.with {
				rewrite_with(with, active, &mut ctes)?;
			}
			if let Some(logical) =
				rewrite_qualified_for_read(&mut insert.relation, active, &empty_ctes)?
				&& insert.alias.is_none()
			{
				insert.alias = Some(logical);
			}
			if let Some(values) = &mut insert.values {
				for row in values {
					for expr in row {
						rewrite_expr(expr, active, &ctes)?;
					}
				}
			}
			if let Some(query) = &mut insert.query {
				rewrite_select(query, active, &ctes)?;
			}
			if let Some(conflict) = &mut insert.on_conflict {
				if let Some(pred) = &mut conflict.target_where {
					rewrite_expr(pred, active, &ctes)?;
				}
				if let OnConflictAction::DoUpdate(clauses) = &mut conflict.action {
					for clause in clauses {
						rewrite_expr(&mut clause.value, active, &ctes)?;
					}
				}
				if let Some(cond) = &mut conflict.where_clause {
					rewrite_expr(cond, active, &ctes)?;
				}
			}
			if let Some(returning) = &mut insert.returning {
				for target in returning {
					rewrite_expr(&mut target.expr, active, &ctes)?;
				}
			}
		}
		Statement::Update(update) => {
			let mut ctes = empty_ctes.clone();
			if let Some(with) = &mut update.with {
				rewrite_with(with, active, &mut ctes)?;
			}
			if let Some(logical) =
				rewrite_qualified_for_read(&mut update.relation, active, &empty_ctes)?
				&& update.alias.is_none()
			{
				update.alias = Some(logical);
			}
			for clause in &mut update.assignments {
				rewrite_expr(&mut clause.value, active, &ctes)?;
			}
			if let Some(from) = &mut update.from {
				for table in from {
					rewrite_table_ref(table, active, &ctes)?;
				}
			}
			if let Some(cond) = &mut update.where_clause {
				rewrite_expr(cond, active, &ctes)?;
			}
			if let Some(returning) = &mut update.returning {
				for target in returning {
					rewrite_expr(&mut target.expr, active, &ctes)?;
				}
			}
		}
		Statement::Delete(delete) => {
			let mut ctes = empty_ctes.clone();
			if let Some(with) = &mut delete.with {
				rewrite_with(with, active, &mut ctes)?;
			}
			if let Some(logical) =
				rewrite_qualified_for_read(&mut delete.relation, active, &empty_ctes)?
				&& delete.alias.is_none()
			{
				delete.alias = Some(logical);
			}
			if let Some(using) = &mut delete.using {
				for table in using {
					rewrite_table_ref(table, active, &ctes)?;
				}
			}
			if let Some(cond) = &mut delete.where_clause {
				rewrite_expr(cond, active, &ctes)?;
			}
			if let Some(returning) = &mut delete.returning {
				for target in returning {
					rewrite_expr(&mut target.expr, active, &ctes)?;
				}
			}
		}
		Statement::Truncate(truncate) => {
			for table in &mut truncate.tables {
				rewrite_qualified_for_read(table, active, &empty_ctes)?;
			}
		}
		Statement::AlterTable(alter) => {
			let renamed_temp = rewrite_qualified_for_read(&mut alter.name, active, &empty_ctes)?;
			let mut current_logical = renamed_temp;
			for action in &mut alter.actions {
				match action {
					AlterTableAction::RenameTable {
						new_name,
					} => {
						if is_temp_backing_table(new_name) {
							return Err(TypesError::not_allowed(
								format!("permission denied for table \"{new_name}\""),
								None::<surrealdb_types::NotAllowedError>,
							));
						}
						if let Some(old_logical) = current_logical.clone() {
							// SECURITY: Keep renamed temporary table under this session's
							// `__sql_tmp_<session>_` prefix so it cannot escape isolation.
							let new_logical = new_name.clone();
							let pfx = if allow_prefix_init {
								ensure_prefix(prefix, session).to_owned()
							} else {
								prefix.clone().unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
							};
							let new_physical = format!("{pfx}{new_logical}");
							let on_commit = active
								.remove(&old_logical)
								.map(|e| e.on_commit)
								.unwrap_or_default();
							active.insert(
								new_logical.clone(),
								TempTableEntry {
									physical_name: new_physical.clone(),
									on_commit,
								},
							);
							new_name.clone_from(&new_physical);
							ops.push(TempTableOp::Rename {
								old_logical,
								new_logical: new_logical.clone(),
								new_physical,
							});
							current_logical = Some(new_logical);
						}
					}
					AlterTableAction::AddColumn {
						column,
						..
					} => {
						for c in &mut column.constraints {
							if let ColumnConstraint::References {
								table,
								..
							} = c
							{
								rewrite_qualified_for_read(table, active, &empty_ctes)?;
							}
						}
					}
					AlterTableAction::AddConstraint(TableConstraint::ForeignKey {
						ref_table,
						..
					}) => {
						rewrite_qualified_for_read(ref_table, active, &empty_ctes)?;
					}
					AlterTableAction::AddConstraint(TableConstraint::Check {
						expr,
						..
					}) => {
						rewrite_expr(expr, active, &empty_ctes)?;
					}
					AlterTableAction::AlterColumnType {
						using: Some(expr),
						..
					}
					| AlterTableAction::SetDefault {
						default: expr,
						..
					} => {
						rewrite_expr(expr, active, &empty_ctes)?;
					}
					AlterTableAction::AddConstraint(
						TableConstraint::PrimaryKey {
							..
						}
						| TableConstraint::Unique {
							..
						}
						| TableConstraint::Exclude {
							..
						},
					)
					| AlterTableAction::DropColumn {
						..
					}
					| AlterTableAction::AlterColumnType {
						using: None,
						..
					}
					| AlterTableAction::SetNotNull {
						..
					}
					| AlterTableAction::DropNotNull {
						..
					}
					| AlterTableAction::DropDefault {
						..
					}
					| AlterTableAction::AddGeneratedIdentity {
						..
					}
					| AlterTableAction::SetGeneratedIdentity {
						..
					}
					| AlterTableAction::DropIdentity {
						..
					}
					| AlterTableAction::DropConstraint {
						..
					}
					| AlterTableAction::RenameColumn {
						..
					}
					| AlterTableAction::RenameConstraint {
						..
					}
					| AlterTableAction::EnableRowLevelSecurity
					| AlterTableAction::DisableRowLevelSecurity
					| AlterTableAction::ForceRowLevelSecurity
					| AlterTableAction::NoForceRowLevelSecurity
					| AlterTableAction::Unsupported {
						..
					} => {}
				}
			}
		}
		Statement::CreateIndex(idx) => {
			rewrite_qualified_for_read(&mut idx.table, active, &empty_ctes)?;
			for col in &mut idx.columns {
				rewrite_expr(&mut col.expr, active, &empty_ctes)?;
			}
			if let Some(cond) = &mut idx.predicate {
				rewrite_expr(cond, active, &empty_ctes)?;
			}
		}
		Statement::CreateView(view) => {
			reject_raw_temp_name(&view.name)?;
			rewrite_select(&mut view.query, active, &empty_ctes)?;
		}
		Statement::Explain(explain) => {
			rewrite_statement(
				&mut explain.statement,
				active,
				prefix,
				session,
				ops,
				allow_prefix_init,
			)?;
		}
		Statement::Copy(copy) => match &mut copy.target {
			CopyTarget::Table {
				table,
				..
			} => {
				rewrite_qualified_for_read(table, active, &empty_ctes)?;
			}
			CopyTarget::Query(query) => {
				rewrite_select(query, active, &empty_ctes)?;
			}
		},
		Statement::CommentOn(comment) => {
			reject_raw_temp_name(&comment.name)?;
		}
		Statement::Grant(grant) => {
			for table in &mut grant.tables {
				reject_raw_temp_name(table)?;
			}
		}
		Statement::Revoke(revoke) => {
			for table in &mut revoke.tables {
				reject_raw_temp_name(table)?;
			}
		}
		Statement::CreatePolicy(policy) => {
			reject_raw_temp_name(&policy.table)?;
		}
		Statement::AlterPolicy(policy) => {
			reject_raw_temp_name(&policy.table)?;
		}
		Statement::DropPolicy(policy) => {
			reject_raw_temp_name(&policy.table)?;
		}
		Statement::CreateRole(_)
		| Statement::AlterRole(_)
		| Statement::DropRole(_)
		| Statement::Do(_)
		| Statement::AlterIndex(_) => {}
		Statement::RefreshMaterializedView(_)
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
		| Statement::Transaction(_)
		| Statement::Set(_)
		| Statement::Show(_)
		| Statement::Reset(_)
		| Statement::Discard(_)
		| Statement::Prepare(_)
		| Statement::Execute(_)
		| Statement::Deallocate(_)
		| Statement::CreatePropertyGraph(_)
		| Statement::DropPropertyGraph(_)
		| Statement::Unsupported(_)
		| Statement::Empty => {}
	}
	Ok(())
}

fn rewrite_with(
	with: &mut WithClause,
	active: &HashMap<String, TempTableEntry>,
	ctes: &mut HashSet<String>,
) -> Result<(), TypesError> {
	for cte in &mut with.ctes {
		let mut body_ctes = ctes.clone();
		if with.recursive {
			body_ctes.insert(cte.name.clone());
		}
		match cte.query.as_mut() {
			Statement::Select(select) => rewrite_select(select, active, &body_ctes)?,
			Statement::Insert(insert) => {
				if let Some(logical) =
					rewrite_qualified_for_read(&mut insert.relation, active, &HashSet::new())?
					&& insert.alias.is_none()
				{
					insert.alias = Some(logical);
				}
				if let Some(q) = &mut insert.query {
					rewrite_select(q, active, &body_ctes)?;
				}
			}
			Statement::Update(update) => {
				if let Some(logical) =
					rewrite_qualified_for_read(&mut update.relation, active, &HashSet::new())?
					&& update.alias.is_none()
				{
					update.alias = Some(logical);
				}
				if let Some(from) = &mut update.from {
					for t in from {
						rewrite_table_ref(t, active, &body_ctes)?;
					}
				}
				if let Some(cond) = &mut update.where_clause {
					rewrite_expr(cond, active, &body_ctes)?;
				}
			}
			Statement::Delete(delete) => {
				if let Some(logical) =
					rewrite_qualified_for_read(&mut delete.relation, active, &HashSet::new())?
					&& delete.alias.is_none()
				{
					delete.alias = Some(logical);
				}
				if let Some(using) = &mut delete.using {
					for t in using {
						rewrite_table_ref(t, active, &body_ctes)?;
					}
				}
				if let Some(cond) = &mut delete.where_clause {
					rewrite_expr(cond, active, &body_ctes)?;
				}
			}
			Statement::Copy(_)
			| Statement::Truncate(_)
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
			| Statement::Empty => {}
		}
		ctes.insert(cte.name.clone());
	}
	Ok(())
}

fn rewrite_select(
	select: &mut SelectStmt,
	active: &HashMap<String, TempTableEntry>,
	outer_ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	let mut ctes = outer_ctes.clone();
	if let Some(with) = &mut select.with {
		rewrite_with(with, active, &mut ctes)?;
	}
	if let Some(group) = &mut select.group {
		rewrite_select(group, active, &ctes)?;
	}
	if let Some(surrealdb_pgsql::ast::stmt::DistinctClause::On(exprs)) = &mut select.distinct {
		for e in exprs {
			rewrite_expr(e, active, &ctes)?;
		}
	}
	for table in &mut select.from {
		rewrite_table_ref(table, active, &ctes)?;
	}
	for target in &mut select.targets {
		rewrite_expr(&mut target.expr, active, &ctes)?;
	}
	if let Some(cond) = &mut select.where_clause {
		rewrite_expr(cond, active, &ctes)?;
	}
	for g in &mut select.group_by {
		rewrite_expr(g, active, &ctes)?;
	}
	if let Some(having) = &mut select.having {
		rewrite_expr(having, active, &ctes)?;
	}
	for win in &mut select.window {
		rewrite_window_spec(&mut win.spec, active, &ctes)?;
	}
	for item in &mut select.order_by {
		rewrite_expr(&mut item.expr, active, &ctes)?;
	}
	if let Some(lim) = &mut select.limit {
		rewrite_expr(lim, active, &ctes)?;
	}
	if let Some(off) = &mut select.offset {
		rewrite_expr(off, active, &ctes)?;
	}
	if let Some(set_op) = &mut select.set_op {
		rewrite_select(&mut set_op.right, active, &ctes)?;
	}
	Ok(())
}

fn rewrite_table_ref(
	table: &mut TableRef,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	match table {
		TableRef::Table {
			name,
			alias,
			span,
		} => {
			if let Some(logical) = rewrite_qualified_for_read(name, active, ctes)?
				&& alias.is_none()
			{
				*alias = Some(TableAlias {
					name: logical,
					columns: Vec::new(),
					span: *span,
				});
			}
		}
		TableRef::Function {
			function,
			..
		} => {
			rewrite_expr(function, active, ctes)?;
		}
		TableRef::Subquery {
			query,
			..
		} => {
			rewrite_select(query, active, ctes)?;
		}
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			rewrite_table_ref(left, active, ctes)?;
			rewrite_table_ref(right, active, ctes)?;
			if let Some(JoinCondition::On(expr)) = condition {
				rewrite_expr(expr, active, ctes)?;
			}
		}
		TableRef::GraphTable {
			..
		}
		| TableRef::JsonTable(_) => {}
	}
	Ok(())
}

fn rewrite_window_spec(
	spec: &mut surrealdb_pgsql::ast::expr::WindowSpec,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	for p in &mut spec.partition_by {
		rewrite_expr(p, active, ctes)?;
	}
	for o in &mut spec.order_by {
		rewrite_expr(&mut o.expr, active, ctes)?;
	}
	if let Some(frame) = &mut spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &mut frame.start {
			rewrite_expr(e, active, ctes)?;
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) =
			&mut frame.end
		{
			rewrite_expr(e, active, ctes)?;
		}
	}
	Ok(())
}

fn rewrite_column_ref(col: &mut ColumnRef, active: &HashMap<String, TempTableEntry>) {
	// Strip `pg_temp.` qualifier from `pg_temp.t.col` so it matches alias `t`.
	if col.fields.len() == 3
		&& is_pg_temp_schema(&col.fields[0])
		&& active.contains_key(&col.fields[1])
	{
		col.fields.remove(0);
	}
}

fn rewrite_expr(
	expr: &mut Expr,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	match expr {
		Expr::Literal {
			..
		}
		| Expr::Param {
			..
		} => {}
		Expr::ColumnRef(col) => rewrite_column_ref(col, active),
		Expr::UnaryOp {
			expr,
			..
		}
		| Expr::TypeCast {
			expr,
			..
		}
		| Expr::IsNull {
			expr,
			..
		}
		| Expr::IsTrue {
			expr,
			..
		}
		| Expr::IsFalse {
			expr,
			..
		}
		| Expr::IsUnknown {
			expr,
			..
		}
		| Expr::Collate {
			expr,
			..
		}
		| Expr::Grouping {
			expr,
			..
		}
		| Expr::FieldSelect {
			expr,
			..
		}
		| Expr::IsBound {
			expr,
			..
		} => rewrite_expr(expr, active, ctes)?,
		Expr::BinaryOp {
			left,
			right,
			..
		}
		| Expr::IsDistinctFrom {
			left,
			right,
			..
		} => {
			rewrite_expr(left, active, ctes)?;
			rewrite_expr(right, active, ctes)?;
		}
		Expr::FunctionCall {
			args,
			order_by,
			filter,
			over,
			..
		} => {
			for a in args {
				rewrite_expr(a, active, ctes)?;
			}
			for o in order_by {
				rewrite_expr(&mut o.expr, active, ctes)?;
			}
			if let Some(f) = filter {
				rewrite_expr(f, active, ctes)?;
			}
			if let Some(w) = over {
				rewrite_window_spec(w, active, ctes)?;
			}
		}
		Expr::Subscript {
			expr,
			index,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			rewrite_expr(index, active, ctes)?;
		}
		Expr::Slice {
			expr,
			lower,
			upper,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			if let Some(l) = lower {
				rewrite_expr(l, active, ctes)?;
			}
			if let Some(u) = upper {
				rewrite_expr(u, active, ctes)?;
			}
		}
		Expr::Between {
			expr,
			low,
			high,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			rewrite_expr(low, active, ctes)?;
			rewrite_expr(high, active, ctes)?;
		}
		Expr::InList {
			expr,
			list,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			for e in list {
				rewrite_expr(e, active, ctes)?;
			}
		}
		Expr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				rewrite_expr(op, active, ctes)?;
			}
			for b in branches {
				rewrite_expr(&mut b.when, active, ctes)?;
				rewrite_expr(&mut b.then, active, ctes)?;
			}
			if let Some(el) = else_expr {
				rewrite_expr(el, active, ctes)?;
			}
		}
		Expr::AtTimeZone {
			expr,
			zone,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			rewrite_expr(zone, active, ctes)?;
		}
		Expr::ArrayConstructor {
			elements,
			..
		}
		| Expr::JsonArray {
			elements,
			..
		} => {
			for e in elements {
				rewrite_expr(e, active, ctes)?;
			}
		}
		Expr::Row {
			fields,
			..
		} => {
			for f in fields {
				rewrite_expr(f, active, ctes)?;
			}
		}
		Expr::JsonObject {
			fields,
			..
		} => {
			for (k, v) in fields {
				rewrite_expr(k, active, ctes)?;
				rewrite_expr(v, active, ctes)?;
			}
		}
		Expr::JsonExists {
			context,
			..
		}
		| Expr::JsonValue {
			context,
			..
		}
		| Expr::JsonQuery {
			context,
			..
		} => rewrite_expr(context, active, ctes)?,
		Expr::Subquery {
			subquery,
			..
		}
		| Expr::Exists {
			subquery,
			..
		}
		| Expr::ArraySubquery {
			subquery,
			..
		} => rewrite_select(subquery, active, ctes)?,
		Expr::InSubquery {
			expr,
			subquery,
			..
		}
		| Expr::Quantified {
			expr,
			subquery,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			rewrite_select(subquery, active, ctes)?;
		}
		Expr::QuantifiedArray {
			expr,
			array,
			..
		} => {
			rewrite_expr(expr, active, ctes)?;
			rewrite_expr(array, active, ctes)?;
		}
	}
	Ok(())
}
