//! Session-scoped temporary table rewriting for MySQL statements (Phase 5B.2).
//!
//! Temporary tables are backed by internal SurrealDB tables under each connection's unique
//! `__sql_tmp_<session_uuid>_` prefix.
//!
//! SECURITY:
//! - Any direct user SQL reference to the reserved `__sql_tmp_` prefix is rejected fail-closed
//!   before rewriting, so no session can read, write, alter, drop, or probe another session's (or
//!   its own raw) backing tables.
//! - `DROP TEMPORARY TABLE` only ever drops a temporary table owned by this session and never
//!   touches a permanent table of the same name.

use std::collections::{HashMap, HashSet};

use surrealdb_mysql::ast::expr::{ColumnRef, Expr, WindowFrameBound};
use surrealdb_mysql::ast::stmt::{
	AlterTableAction, JoinCondition, QualifiedName, SelectItem, SelectStmt, ShowStmt, Statement,
	TableConstraint, TableRef, WithClause,
};
use surrealdb_sqlplan::catalog::metadata::is_temp_backing_table;
use surrealdb_types::{Error as TypesError, NotFoundError};

use crate::dbs::{Session, TempOnCommit, TempTableEntry};

/// Single session-table metadata mutation triggered by a successfully executed MySQL statement.
#[derive(Clone, Debug)]
pub(crate) enum MyTempTableOp {
	Create {
		logical: String,
		physical: String,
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

/// Per-statement temporary table mutations collected while rewriting a MySQL request.
#[derive(Clone, Debug, Default)]
pub(crate) struct MyTempTableEffects {
	pub(crate) per_statement: Vec<Vec<MyTempTableOp>>,
}

impl MyTempTableEffects {
	pub(crate) fn is_empty(&self) -> bool {
		self.per_statement.iter().all(Vec::is_empty)
	}

	pub(crate) fn apply(&self, session: &Session, succeeded_count: usize) {
		for ops in self.per_statement.iter().take(succeeded_count) {
			for op in ops {
				match op {
					MyTempTableOp::Create {
						logical,
						physical,
					} => {
						session.temp_tables.register(
							logical.clone(),
							physical.clone(),
							TempOnCommit::PreserveRows,
						);
					}
					MyTempTableOp::Drop {
						logical,
					} => {
						session.temp_tables.unregister(logical);
					}
					MyTempTableOp::Rename {
						old_logical,
						new_logical,
						new_physical,
					} => {
						session.temp_tables.unregister(old_logical);
						session.temp_tables.register(
							new_logical.clone(),
							new_physical.clone(),
							TempOnCommit::PreserveRows,
						);
					}
				}
			}
		}
	}
}

fn reject_raw_temp_name(name: &QualifiedName) -> Result<(), TypesError> {
	// SECURITY: Block direct references to physical temporary table backing names.
	for part in &name.parts {
		if is_temp_backing_table(part) {
			return Err(TypesError::not_allowed(
				format!("SELECT command denied to user for table '{part}'"),
				None::<surrealdb_types::NotAllowedError>,
			));
		}
	}
	Ok(())
}

fn ensure_prefix<'a>(prefix: &'a mut Option<String>, session: &Session) -> &'a str {
	prefix.get_or_insert_with(|| session.temp_tables.ensure_prefix()).as_str()
}

fn matches_current_db(parts: &[String], current_db: Option<&str>) -> Option<String> {
	match parts {
		[tbl] => Some(tbl.to_ascii_lowercase()),
		[db, tbl] if current_db.is_some_and(|cur| cur.eq_ignore_ascii_case(db)) => {
			Some(tbl.to_ascii_lowercase())
		}
		_ => None,
	}
}

fn lookup_read_temp(
	name: &QualifiedName,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<Option<(String, String)>, TypesError> {
	reject_raw_temp_name(name)?;
	let Some(logical) = matches_current_db(&name.parts, current_db) else {
		return Ok(None);
	};
	if name.parts.len() == 1 && ctes.contains(&logical) {
		return Ok(None);
	}
	let original_name = name.parts.last().cloned().unwrap_or_else(|| logical.clone());
	Ok(active.get(&logical).map(|entry| (original_name, entry.physical_name.clone())))
}

fn rewrite_qualified_for_read(
	name: &mut QualifiedName,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<Option<(String, String)>, TypesError> {
	if let Some((original, physical)) = lookup_read_temp(name, current_db, active, ctes)? {
		name.parts = vec![physical.clone()];
		Ok(Some((original, physical)))
	} else {
		Ok(None)
	}
}

/// Rewrite MySQL statements in-place for `session`'s temporary tables.
pub(crate) fn rewrite_mysql_statements(
	stmts: &mut [Statement],
	session: &Session,
) -> Result<(MyTempTableEffects, Option<String>), TypesError> {
	let mut active = session.temp_tables.snapshot();
	let mut prefix = session.temp_tables.prefix_if_initialized();
	let mut current_db = session.db.clone();
	let mut effects = MyTempTableEffects {
		per_statement: Vec::with_capacity(stmts.len()),
	};

	for stmt in stmts.iter_mut() {
		let mut ops = Vec::new();
		if let Statement::Use(u) = stmt {
			current_db = Some(u.database.clone());
		} else {
			rewrite_statement(
				stmt,
				current_db.as_deref(),
				&mut active,
				&mut prefix,
				session,
				&mut ops,
				true,
			)?;
		}
		effects.per_statement.push(ops);
	}

	Ok((effects, prefix))
}

/// Rewrite a cloned MySQL `SelectStmt` against `session`'s currently registered temporary tables
/// for wire result-set description without mutating session state.
pub fn rewrite_mysql_select_for_describe(
	select: &mut SelectStmt,
	session: &Session,
) -> Result<(), TypesError> {
	let active = session.temp_tables.snapshot();
	let ctes = HashSet::new();
	rewrite_select(select, session.db.as_deref(), &active, &ctes)
}

fn rewrite_statement(
	stmt: &mut Statement,
	current_db: Option<&str>,
	active: &mut HashMap<String, TempTableEntry>,
	prefix: &mut Option<String>,
	session: &Session,
	ops: &mut Vec<MyTempTableOp>,
	allow_prefix_init: bool,
) -> Result<(), TypesError> {
	let empty_ctes = HashSet::new();
	match stmt {
		Statement::CreateTable(create) => {
			reject_raw_temp_name(&create.name)?;
			if let Some(like) = &mut create.like {
				rewrite_qualified_for_read(like, current_db, active, &empty_ctes)?;
			}
			if let Some(query) = &mut create.query {
				rewrite_select(query, current_db, active, &empty_ctes)?;
			}
			for col in &mut create.columns {
				if let Some(def) = &mut col.default {
					rewrite_expr(def, current_db, active, &empty_ctes)?;
				}
				if let Some(gen_col) = &mut col.generated {
					rewrite_expr(&mut gen_col.expr, current_db, active, &empty_ctes)?;
				}
				if let Some((_, chk)) = &mut col.check {
					rewrite_expr(chk, current_db, active, &empty_ctes)?;
				}
			}
			for c in &mut create.constraints {
				match c {
					TableConstraint::ForeignKey {
						ref_table,
						..
					} => {
						rewrite_qualified_for_read(ref_table, current_db, active, &empty_ctes)?;
					}
					TableConstraint::Check {
						expr,
						..
					} => {
						rewrite_expr(expr, current_db, active, &empty_ctes)?;
					}
					TableConstraint::PrimaryKey {
						..
					}
					| TableConstraint::Unique {
						..
					} => {}
				}
			}
			if create.temporary {
				let Some(logical) = matches_current_db(&create.name.parts, current_db) else {
					return Err(TypesError::validation(
						format!(
							"cannot create temporary table in another database: {}",
							create.name.parts.join(".")
						),
						None,
					));
				};
				let pfx = if allow_prefix_init {
					ensure_prefix(prefix, session).to_owned()
				} else {
					prefix.clone().unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
				};
				let physical = format!("{pfx}{logical}");
				create.name.parts = vec![physical.clone()];
				create.temporary = false;
				if !create.if_not_exists || !active.contains_key(&logical) {
					active.insert(
						logical.clone(),
						TempTableEntry {
							physical_name: physical.clone(),
							on_commit: TempOnCommit::PreserveRows,
						},
					);
					ops.push(MyTempTableOp::Create {
						logical,
						physical,
					});
				}
			}
		}
		Statement::DropTable(drop) => {
			let temp_only = drop.temporary;
			drop.temporary = false;
			for name in &mut drop.names {
				reject_raw_temp_name(name)?;
				let logical = matches_current_db(&name.parts, current_db);
				if let Some(logical_name) = logical {
					if let Some(entry) = active.remove(&logical_name) {
						name.parts = vec![entry.physical_name];
						ops.push(MyTempTableOp::Drop {
							logical: logical_name,
						});
					} else if temp_only {
						if drop.if_exists {
							// Rewrite to a non-existent name under this session's prefix so
							// `DROP TEMPORARY TABLE IF EXISTS` never touches a permanent table.
							let pfx = if allow_prefix_init {
								ensure_prefix(prefix, session).to_owned()
							} else {
								prefix.clone().unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
							};
							name.parts = vec![format!("{pfx}__missing_{logical_name}")];
						} else {
							return Err(TypesError::not_found(
								format!("Unknown table '{logical_name}'"),
								NotFoundError::Table {
									name: logical_name,
								},
							));
						}
					}
				} else if temp_only && !drop.if_exists {
					let joined = name.parts.join(".");
					return Err(TypesError::not_found(
						format!("Unknown table '{joined}'"),
						NotFoundError::Table {
							name: joined,
						},
					));
				}
			}
		}
		Statement::Select(select) => {
			rewrite_select(select, current_db, active, &empty_ctes)?;
		}
		Statement::Insert(insert) => {
			let rewritten =
				rewrite_qualified_for_read(&mut insert.table, current_db, active, &empty_ctes)?;
			for row in &mut insert.values {
				for e in row {
					rewrite_expr(e, current_db, active, &empty_ctes)?;
				}
			}
			if let Some(q) = &mut insert.query {
				rewrite_select(q, current_db, active, &empty_ctes)?;
			}
			for (_, e) in &mut insert.on_duplicate_key_update {
				rewrite_expr(e, current_db, active, &empty_ctes)?;
				if let Some((ref orig, ref phys)) = rewritten {
					rewrite_target_qualifier_in_expr(e, orig, phys);
				}
			}
		}
		Statement::Replace(replace) => {
			rewrite_qualified_for_read(&mut replace.table, current_db, active, &empty_ctes)?;
			for row in &mut replace.values {
				for e in row {
					rewrite_expr(e, current_db, active, &empty_ctes)?;
				}
			}
			if let Some(q) = &mut replace.query {
				rewrite_select(q, current_db, active, &empty_ctes)?;
			}
		}
		Statement::Update(update) => {
			let mut ctes = empty_ctes.clone();
			if let Some(with) = &mut update.with {
				rewrite_with(with, current_db, active, &mut ctes)?;
			}
			rewrite_table_ref(&mut update.table, current_db, active, &ctes)?;
			for (_, e) in &mut update.assignments {
				rewrite_expr(e, current_db, active, &ctes)?;
			}
			if let Some(cond) = &mut update.where_clause {
				rewrite_expr(cond, current_db, active, &ctes)?;
			}
			for o in &mut update.order_by {
				rewrite_expr(&mut o.expr, current_db, active, &ctes)?;
			}
			if let Some(l) = &mut update.limit {
				rewrite_expr(l, current_db, active, &ctes)?;
			}
		}
		Statement::Delete(delete) => {
			let mut ctes = empty_ctes.clone();
			if let Some(with) = &mut delete.with {
				rewrite_with(with, current_db, active, &mut ctes)?;
			}
			let rewritten =
				rewrite_qualified_for_read(&mut delete.table, current_db, active, &empty_ctes)?;
			if let Some(cond) = &mut delete.where_clause {
				rewrite_expr(cond, current_db, active, &ctes)?;
				if let Some((ref orig, ref phys)) = rewritten {
					rewrite_target_qualifier_in_expr(cond, orig, phys);
				}
			}
			for o in &mut delete.order_by {
				rewrite_expr(&mut o.expr, current_db, active, &ctes)?;
				if let Some((ref orig, ref phys)) = rewritten {
					rewrite_target_qualifier_in_expr(&mut o.expr, orig, phys);
				}
			}
			if let Some(l) = &mut delete.limit {
				rewrite_expr(l, current_db, active, &ctes)?;
			}
		}
		Statement::Truncate(truncate) => {
			rewrite_qualified_for_read(&mut truncate.table, current_db, active, &empty_ctes)?;
		}
		Statement::AlterTable(alter) => {
			let mut current_logical =
				rewrite_qualified_for_read(&mut alter.table, current_db, active, &empty_ctes)?
					.map(|(orig, _)| orig.to_ascii_lowercase());
			for action in &mut alter.actions {
				match action {
					AlterTableAction::RenameTable {
						new_name,
					} => {
						reject_raw_temp_name(new_name)?;
						if let Some(old_logical) = current_logical.clone() {
							// SECURITY: Keep renamed temporary table under this session's
							// `__sql_tmp_<session>_` prefix so it cannot escape isolation.
							let new_logical = new_name
								.parts
								.last()
								.map(|s| s.to_ascii_lowercase())
								.unwrap_or_default();
							let pfx = if allow_prefix_init {
								ensure_prefix(prefix, session).to_owned()
							} else {
								prefix.clone().unwrap_or_else(|| "__sql_tmp_preview_".to_owned())
							};
							let new_physical = format!("{pfx}{new_logical}");
							active.remove(&old_logical);
							active.insert(
								new_logical.clone(),
								TempTableEntry {
									physical_name: new_physical.clone(),
									on_commit: TempOnCommit::PreserveRows,
								},
							);
							new_name.parts = vec![new_physical.clone()];
							ops.push(MyTempTableOp::Rename {
								old_logical,
								new_logical: new_logical.clone(),
								new_physical,
							});
							current_logical = Some(new_logical);
						}
					}
					AlterTableAction::AddConstraint(TableConstraint::ForeignKey {
						ref_table,
						..
					}) => {
						rewrite_qualified_for_read(ref_table, current_db, active, &empty_ctes)?;
					}
					AlterTableAction::AddConstraint(TableConstraint::Check {
						expr,
						..
					}) => {
						rewrite_expr(expr, current_db, active, &empty_ctes)?;
					}
					AlterTableAction::AddColumn(_)
					| AlterTableAction::DropColumn {
						..
					}
					| AlterTableAction::ModifyColumn(_)
					| AlterTableAction::ChangeColumn {
						..
					}
					| AlterTableAction::RenameColumn {
						..
					}
					| AlterTableAction::AddIndex(_)
					| AlterTableAction::DropIndex {
						..
					}
					| AlterTableAction::DropPrimaryKey
					| AlterTableAction::AddConstraint(
						TableConstraint::PrimaryKey {
							..
						}
						| TableConstraint::Unique {
							..
						},
					)
					| AlterTableAction::DropForeignKey {
						..
					}
					| AlterTableAction::DropConstraint {
						..
					}
					| AlterTableAction::DropCheck {
						..
					}
					| AlterTableAction::TableComment(_)
					| AlterTableAction::AutoIncrement(_) => {}
				}
			}
		}
		Statement::CreateIndex(idx) => {
			rewrite_qualified_for_read(&mut idx.table, current_db, active, &empty_ctes)?;
		}
		Statement::DropIndex(idx) => {
			rewrite_qualified_for_read(&mut idx.table, current_db, active, &empty_ctes)?;
		}
		Statement::CreateView(view) => {
			reject_raw_temp_name(&view.name)?;
			rewrite_select(&mut view.query, current_db, active, &empty_ctes)?;
		}
		Statement::RenameTable {
			pairs,
			..
		} => {
			for (old, new) in pairs {
				reject_raw_temp_name(old)?;
				reject_raw_temp_name(new)?;
				if let Some(old_logical) = matches_current_db(&old.parts, current_db)
					&& active.contains_key(&old_logical)
				{
					return Err(TypesError::validation(
						format!(
							"Can't find file: '{old_logical}' (RENAME TABLE does not operate on TEMPORARY tables)"
						),
						None,
					));
				}
			}
		}
		Statement::Explain(explain) => {
			rewrite_statement(
				&mut explain.statement,
				current_db,
				active,
				prefix,
				session,
				ops,
				allow_prefix_init,
			)?;
		}
		Statement::Describe(desc) => {
			rewrite_qualified_for_read(&mut desc.table, current_db, active, &empty_ctes)?;
		}
		Statement::Show(show) => match show {
			ShowStmt::Columns {
				table,
				..
			}
			| ShowStmt::CreateTable {
				table,
				..
			}
			| ShowStmt::Index {
				table,
				..
			} => {
				rewrite_qualified_for_read(table, current_db, active, &empty_ctes)?;
			}
			ShowStmt::Tables {
				..
			}
			| ShowStmt::TableStatus {
				..
			}
			| ShowStmt::Triggers {
				..
			}
			| ShowStmt::Databases {
				..
			}
			| ShowStmt::CreateView {
				..
			}
			| ShowStmt::CreateDatabase {
				..
			}
			| ShowStmt::Variables {
				..
			}
			| ShowStmt::Status {
				..
			}
			| ShowStmt::Processlist {
				..
			}
			| ShowStmt::Warnings {
				..
			}
			| ShowStmt::Errors {
				..
			}
			| ShowStmt::Engines {
				..
			}
			| ShowStmt::Collation {
				..
			}
			| ShowStmt::Charset {
				..
			}
			| ShowStmt::Grants {
				..
			} => {}
		},
		Statement::DropView(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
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
		| Statement::Transaction(_) => {}
	}
	Ok(())
}

fn rewrite_with(
	with: &mut WithClause,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	ctes: &mut HashSet<String>,
) -> Result<(), TypesError> {
	for cte in &mut with.ctes {
		let mut body_ctes = ctes.clone();
		if with.recursive {
			body_ctes.insert(cte.name.to_ascii_lowercase());
		}
		rewrite_select(&mut cte.query, current_db, active, &body_ctes)?;
		ctes.insert(cte.name.to_ascii_lowercase());
	}
	Ok(())
}

fn rewrite_select(
	select: &mut SelectStmt,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	outer_ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	let mut ctes = outer_ctes.clone();
	if let Some(with) = &mut select.with {
		rewrite_with(with, current_db, active, &mut ctes)?;
	}
	if let Some(group) = &mut select.group {
		rewrite_select(group, current_db, active, &ctes)?;
	}
	if let Some(from) = &mut select.from {
		rewrite_table_ref(from, current_db, active, &ctes)?;
	}
	for item in &mut select.projection {
		if let SelectItem::Expr {
			expr,
			..
		} = item
		{
			rewrite_expr(expr, current_db, active, &ctes)?;
		}
	}
	if let Some(cond) = &mut select.where_clause {
		rewrite_expr(cond, current_db, active, &ctes)?;
	}
	for g in &mut select.group_by {
		rewrite_expr(g, current_db, active, &ctes)?;
	}
	if let Some(h) = &mut select.having {
		rewrite_expr(h, current_db, active, &ctes)?;
	}
	for w in &mut select.window {
		rewrite_window_spec(&mut w.spec, current_db, active, &ctes)?;
	}
	for o in &mut select.order_by {
		rewrite_expr(&mut o.expr, current_db, active, &ctes)?;
	}
	if let Some(lim) = &mut select.limit {
		rewrite_expr(&mut lim.count, current_db, active, &ctes)?;
		if let Some(off) = &mut lim.offset {
			rewrite_expr(off, current_db, active, &ctes)?;
		}
	}
	if let Some(set_op) = &mut select.set_op {
		rewrite_select(&mut set_op.right, current_db, active, &ctes)?;
	}
	Ok(())
}

fn rewrite_table_ref(
	table: &mut TableRef,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	match table {
		TableRef::Table {
			name,
			alias,
			..
		} => {
			if let Some((original, _)) = rewrite_qualified_for_read(name, current_db, active, ctes)?
				&& alias.is_none()
			{
				*alias = Some(original);
			}
		}
		TableRef::Subquery {
			subquery,
			..
		} => {
			rewrite_select(subquery, current_db, active, ctes)?;
		}
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			rewrite_table_ref(left, current_db, active, ctes)?;
			rewrite_table_ref(right, current_db, active, ctes)?;
			if let Some(JoinCondition::On(expr)) = condition {
				rewrite_expr(expr, current_db, active, ctes)?;
			}
		}
	}
	Ok(())
}

fn rewrite_window_spec(
	spec: &mut surrealdb_mysql::ast::expr::WindowSpec,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	for p in &mut spec.partition_by {
		rewrite_expr(p, current_db, active, ctes)?;
	}
	for o in &mut spec.order_by {
		rewrite_expr(&mut o.expr, current_db, active, ctes)?;
	}
	if let Some(frame) = &mut spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &mut frame.start {
			rewrite_expr(e, current_db, active, ctes)?;
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) =
			&mut frame.end
		{
			rewrite_expr(e, current_db, active, ctes)?;
		}
	}
	Ok(())
}

fn rewrite_target_qualifier_in_col(col: &mut ColumnRef, original: &str, physical: &str) {
	if col.fields.len() == 2 && col.fields[0].eq_ignore_ascii_case(original) {
		physical.clone_into(&mut col.fields[0]);
	}
}

fn rewrite_target_qualifier_in_expr(expr: &mut Expr, original: &str, physical: &str) {
	match expr {
		Expr::ColumnRef(c) => rewrite_target_qualifier_in_col(c, original, physical),
		Expr::UnaryOp {
			expr,
			..
		}
		| Expr::Cast {
			expr,
			..
		}
		| Expr::IsNull {
			expr,
			..
		}
		| Expr::IsTruthValue {
			expr,
			..
		}
		| Expr::Collate {
			expr,
			..
		}
		| Expr::Interval {
			expr,
			..
		} => rewrite_target_qualifier_in_expr(expr, original, physical),
		Expr::BinaryOp {
			left,
			right,
			..
		} => {
			rewrite_target_qualifier_in_expr(left, original, physical);
			rewrite_target_qualifier_in_expr(right, original, physical);
		}
		Expr::FunctionCall {
			args,
			..
		} => {
			for a in args {
				rewrite_target_qualifier_in_expr(a, original, physical);
			}
		}
		Expr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				rewrite_target_qualifier_in_expr(op, original, physical);
			}
			for b in branches {
				rewrite_target_qualifier_in_expr(&mut b.when, original, physical);
				rewrite_target_qualifier_in_expr(&mut b.then, original, physical);
			}
			if let Some(el) = else_expr {
				rewrite_target_qualifier_in_expr(el, original, physical);
			}
		}
		Expr::InList {
			expr,
			list,
			..
		} => {
			rewrite_target_qualifier_in_expr(expr, original, physical);
			for e in list {
				rewrite_target_qualifier_in_expr(e, original, physical);
			}
		}
		Expr::Between {
			expr,
			low,
			high,
			..
		} => {
			rewrite_target_qualifier_in_expr(expr, original, physical);
			rewrite_target_qualifier_in_expr(low, original, physical);
			rewrite_target_qualifier_in_expr(high, original, physical);
		}
		Expr::InSubquery {
			expr,
			..
		}
		| Expr::Quantified {
			expr,
			..
		} => rewrite_target_qualifier_in_expr(expr, original, physical),
		Expr::Literal(..)
		| Expr::UserVar(..)
		| Expr::SystemVar {
			..
		}
		| Expr::Param(..)
		| Expr::Exists {
			..
		}
		| Expr::Subquery {
			..
		}
		| Expr::MatchAgainst {
			..
		} => {}
	}
}

fn rewrite_expr(
	expr: &mut Expr,
	current_db: Option<&str>,
	active: &HashMap<String, TempTableEntry>,
	ctes: &HashSet<String>,
) -> Result<(), TypesError> {
	match expr {
		Expr::Literal(..)
		| Expr::ColumnRef(_)
		| Expr::UserVar(..)
		| Expr::SystemVar {
			..
		}
		| Expr::Param(..) => {}
		Expr::UnaryOp {
			expr,
			..
		}
		| Expr::Cast {
			expr,
			..
		}
		| Expr::IsNull {
			expr,
			..
		}
		| Expr::IsTruthValue {
			expr,
			..
		}
		| Expr::Collate {
			expr,
			..
		}
		| Expr::Interval {
			expr,
			..
		} => rewrite_expr(expr, current_db, active, ctes)?,
		Expr::BinaryOp {
			left,
			right,
			..
		} => {
			rewrite_expr(left, current_db, active, ctes)?;
			rewrite_expr(right, current_db, active, ctes)?;
		}
		Expr::FunctionCall {
			args,
			over,
			..
		} => {
			for a in args {
				rewrite_expr(a, current_db, active, ctes)?;
			}
			if let Some(w) = over {
				rewrite_window_spec(w, current_db, active, ctes)?;
			}
		}
		Expr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				rewrite_expr(op, current_db, active, ctes)?;
			}
			for b in branches {
				rewrite_expr(&mut b.when, current_db, active, ctes)?;
				rewrite_expr(&mut b.then, current_db, active, ctes)?;
			}
			if let Some(el) = else_expr {
				rewrite_expr(el, current_db, active, ctes)?;
			}
		}
		Expr::InList {
			expr,
			list,
			..
		} => {
			rewrite_expr(expr, current_db, active, ctes)?;
			for e in list {
				rewrite_expr(e, current_db, active, ctes)?;
			}
		}
		Expr::Between {
			expr,
			low,
			high,
			..
		} => {
			rewrite_expr(expr, current_db, active, ctes)?;
			rewrite_expr(low, current_db, active, ctes)?;
			rewrite_expr(high, current_db, active, ctes)?;
		}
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
			rewrite_expr(expr, current_db, active, ctes)?;
			rewrite_select(subquery, current_db, active, ctes)?;
		}
		Expr::Exists {
			subquery,
			..
		}
		| Expr::Subquery {
			subquery,
			..
		} => rewrite_select(subquery, current_db, active, ctes)?,
		Expr::MatchAgainst {
			query,
			..
		} => rewrite_expr(query, current_db, active, ctes)?,
	}
	Ok(())
}
