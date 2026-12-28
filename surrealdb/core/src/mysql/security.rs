//! MySQL object ACL (`GRANT`/`REVOKE`) enforcement and live `SHOW GRANTS` synthesis.
//!
//! SECURITY:
//! - `GRANT` and `REVOKE` are restricted to database owners (`principal.is_owner`); non-owners fail
//!   closed with MySQL `1142` (`ER_TABLEACCESS_DENIED_ERROR`).
//! - When `acl_enforced` is enabled on a table, every non-owner `SELECT`, `INSERT`, `REPLACE`,
//!   `UPDATE`, `DELETE`, `TRUNCATE`, or `CREATE TABLE ... AS SELECT` must hold matching table or
//!   column grants, else fails closed with MySQL `1142`.

use std::collections::{HashMap, HashSet};

use surrealdb_mysql::ast::expr::{Expr as MyExpr, WindowFrameBound, WindowSpec};
use surrealdb_mysql::ast::stmt::{
	JoinCondition, SelectItem, SelectStmt, Statement, TableRef, WithClause,
};
use surrealdb_sqlplan::catalog::metadata::is_temp_backing_table;
use surrealdb_sqlplan::{BinderCatalog, EmptyCatalog, SqlPrincipal, TableSecurityInfo};
use surrealdb_types::{Error as TypesError, NotAllowedError};

/// The distinct `(db_lowercased, table)` pairs whose declared columns the column-grant checks of
/// `stmts` need, for the caller to load from the catalog. Empty unless some table the statements
/// read has SQL ACL enforcement active for a non-owner lacking table-level `SELECT`; then it holds
/// those tables, whose closed columns serve per-relation joined `SELECT` attribution and safe
/// `GROUP BY`/`HAVING`/`ORDER BY` output-alias disambiguation, and every other user table the
/// statements read, whose columns decide whether an unqualified name in a nested query binds to
/// that query or reaches an enclosing one.
pub(crate) fn acl_select_tables(
	stmts: &[Statement],
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	default_db: Option<&str>,
) -> Vec<(String, String)> {
	if principal.is_owner || !sql_security_active(security_by_db) {
		return Vec::new();
	}
	let mut out = ColumnTables::default();
	let empty_ctes = HashSet::new();
	for stmt in stmts {
		collect_acl_tables_in_stmt(
			stmt,
			principal,
			security_by_db,
			&empty_ctes,
			default_db,
			&mut out,
		);
	}
	if out.granted.is_empty() {
		return Vec::new();
	}
	let mut tables = out.granted;
	for table in out.others {
		if !tables.contains(&table) {
			tables.push(table);
		}
	}
	tables
}

/// The tables [`acl_select_tables`] gathers, as `(db_lowercased, table)`.
#[derive(Default)]
struct ColumnTables {
	/// Tables read under an enforced ACL by a principal without table-level `SELECT`.
	granted: Vec<(String, String)>,
	/// Every other user table read.
	others: Vec<(String, String)>,
}

fn maybe_add_acl_select_table(
	parts: &[String],
	ctes: &HashSet<String>,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) {
	let Some((db, table)) = resolve_db_and_table(parts, ctes, default_db) else {
		return;
	};
	let granted =
		security_by_db.get(&db).and_then(|sec_map| sec_map.get(&table)).is_some_and(|sec| {
			sec.acl_enforced
				&& !sec.user_has_table_privilege(
					&principal.user,
					false,
					principal.is_editor,
					principal.is_viewer,
					"SELECT",
				)
		});
	let list = if granted {
		&mut out.granted
	} else {
		&mut out.others
	};
	if !list.iter().any(|(d, t)| d == &db && t.eq_ignore_ascii_case(&table)) {
		list.push((db, table));
	}
}

fn collect_acl_tables_in_stmt(
	stmt: &Statement,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	outer_ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) {
	match stmt {
		Statement::Select(select) => {
			collect_acl_tables_in_select(
				select,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				out,
			);
		}
		Statement::Insert(insert) => {
			maybe_add_acl_select_table(
				&insert.table.parts,
				&HashSet::new(),
				principal,
				security_by_db,
				default_db,
				out,
			);
			if let Some(query) = &insert.query {
				collect_acl_tables_in_select(
					query,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					out,
				);
			}
			for row in &insert.values {
				for expr in row {
					collect_acl_tables_in_expr(
						expr,
						principal,
						security_by_db,
						outer_ctes,
						default_db,
						out,
					);
				}
			}
			for (_, expr) in &insert.on_duplicate_key_update {
				collect_acl_tables_in_expr(
					expr,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					out,
				);
			}
		}
		Statement::Replace(replace) => {
			if let Some(query) = &replace.query {
				collect_acl_tables_in_select(
					query,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					out,
				);
			}
			for row in &replace.values {
				for expr in row {
					collect_acl_tables_in_expr(
						expr,
						principal,
						security_by_db,
						outer_ctes,
						default_db,
						out,
					);
				}
			}
		}
		Statement::Update(update) => {
			let ctes = collect_acl_tables_in_with(
				&update.with,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				out,
			);
			collect_acl_tables_in_tref(
				&update.table,
				true,
				principal,
				security_by_db,
				&ctes,
				default_db,
				out,
			);
			for (_, expr) in &update.assignments {
				collect_acl_tables_in_expr(expr, principal, security_by_db, &ctes, default_db, out);
			}
			if let Some(cond) = &update.where_clause {
				collect_acl_tables_in_expr(cond, principal, security_by_db, &ctes, default_db, out);
			}
			for o in &update.order_by {
				collect_acl_tables_in_expr(
					&o.expr,
					principal,
					security_by_db,
					&ctes,
					default_db,
					out,
				);
			}
			if let Some(lim) = &update.limit {
				collect_acl_tables_in_expr(lim, principal, security_by_db, &ctes, default_db, out);
			}
		}
		Statement::Delete(delete) => {
			let ctes = collect_acl_tables_in_with(
				&delete.with,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				out,
			);
			maybe_add_acl_select_table(
				&delete.table.parts,
				&HashSet::new(),
				principal,
				security_by_db,
				default_db,
				out,
			);
			if let Some(cond) = &delete.where_clause {
				collect_acl_tables_in_expr(cond, principal, security_by_db, &ctes, default_db, out);
			}
			for o in &delete.order_by {
				collect_acl_tables_in_expr(
					&o.expr,
					principal,
					security_by_db,
					&ctes,
					default_db,
					out,
				);
			}
			if let Some(lim) = &delete.limit {
				collect_acl_tables_in_expr(lim, principal, security_by_db, &ctes, default_db, out);
			}
		}
		Statement::CreateTable(create) => {
			if let Some(query) = &create.query {
				collect_acl_tables_in_select(
					query,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					out,
				);
			}
		}
		Statement::CreateView(view) => {
			collect_acl_tables_in_select(
				&view.query,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				out,
			);
		}
		Statement::Explain(explain) => {
			collect_acl_tables_in_stmt(
				&explain.statement,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				out,
			);
		}
		Statement::Set(set) => {
			for (_, expr) in &set.assignments {
				collect_acl_tables_in_expr(
					expr,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					out,
				);
			}
		}
		Statement::Execute(exec) => {
			for expr in &exec.using {
				collect_acl_tables_in_expr(
					expr,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					out,
				);
			}
		}
		Statement::Grant(_)
		| Statement::Revoke(_)
		| Statement::Truncate(_)
		| Statement::DropTable(_)
		| Statement::AlterTable(_)
		| Statement::RenameTable {
			..
		}
		| Statement::CreateIndex(_)
		| Statement::DropIndex(_)
		| Statement::DropView(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateUser(_)
		| Statement::DropUser(_)
		| Statement::LockTables(_)
		| Statement::UnlockTables(_)
		| Statement::Prepare(_)
		| Statement::Deallocate(_)
		| Statement::Use(_)
		| Statement::Show(_)
		| Statement::Describe(_)
		| Statement::Transaction(_) => {}
	}
}

fn collect_acl_tables_in_with(
	with: &Option<WithClause>,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	outer_ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) -> HashSet<String> {
	let mut ctes = outer_ctes.clone();
	if let Some(w) = with {
		for cte in &w.ctes {
			let mut body_ctes = ctes.clone();
			if w.recursive {
				body_ctes.insert(cte.name.to_ascii_lowercase());
			}
			collect_acl_tables_in_select(
				&cte.query,
				principal,
				security_by_db,
				&body_ctes,
				default_db,
				out,
			);
			ctes.insert(cte.name.to_ascii_lowercase());
		}
	}
	ctes
}

fn collect_acl_tables_in_select(
	select: &SelectStmt,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	outer_ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) {
	let ctes = collect_acl_tables_in_with(
		&select.with,
		principal,
		security_by_db,
		outer_ctes,
		default_db,
		out,
	);
	if let Some(group) = &select.group {
		collect_acl_tables_in_select(group, principal, security_by_db, &ctes, default_db, out);
	}
	if let Some(from) = &select.from {
		collect_acl_tables_in_tref(from, true, principal, security_by_db, &ctes, default_db, out);
	}
	for item in &select.projection {
		if let SelectItem::Expr {
			expr,
			..
		} = item
		{
			collect_acl_tables_in_expr(expr, principal, security_by_db, &ctes, default_db, out);
		}
	}
	if let Some(cond) = &select.where_clause {
		collect_acl_tables_in_expr(cond, principal, security_by_db, &ctes, default_db, out);
	}
	for g in &select.group_by {
		collect_acl_tables_in_expr(g, principal, security_by_db, &ctes, default_db, out);
	}
	if let Some(h) = &select.having {
		collect_acl_tables_in_expr(h, principal, security_by_db, &ctes, default_db, out);
	}
	for w in &select.window {
		collect_acl_tables_in_window_spec(
			&w.spec,
			principal,
			security_by_db,
			&ctes,
			default_db,
			out,
		);
	}
	for o in &select.order_by {
		collect_acl_tables_in_expr(&o.expr, principal, security_by_db, &ctes, default_db, out);
	}
	if let Some(lim) = &select.limit {
		collect_acl_tables_in_expr(&lim.count, principal, security_by_db, &ctes, default_db, out);
		if let Some(off) = &lim.offset {
			collect_acl_tables_in_expr(off, principal, security_by_db, &ctes, default_db, out);
		}
	}
	if let Some(set_op) = &select.set_op {
		collect_acl_tables_in_select(
			&set_op.right,
			principal,
			security_by_db,
			&ctes,
			default_db,
			out,
		);
	}
}

fn collect_acl_tables_in_tref(
	tref: &TableRef,
	collect_tables: bool,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) {
	match tref {
		TableRef::Table {
			name,
			..
		} => {
			if collect_tables {
				maybe_add_acl_select_table(
					&name.parts,
					ctes,
					principal,
					security_by_db,
					default_db,
					out,
				);
			}
		}
		TableRef::Subquery {
			subquery,
			..
		} => {
			collect_acl_tables_in_select(subquery, principal, security_by_db, ctes, default_db, out)
		}
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			collect_acl_tables_in_tref(
				left,
				collect_tables,
				principal,
				security_by_db,
				ctes,
				default_db,
				out,
			);
			collect_acl_tables_in_tref(
				right,
				collect_tables,
				principal,
				security_by_db,
				ctes,
				default_db,
				out,
			);
			if let Some(JoinCondition::On(expr)) = condition {
				collect_acl_tables_in_expr(expr, principal, security_by_db, ctes, default_db, out);
			}
		}
	}
}

fn collect_acl_tables_in_window_spec(
	spec: &WindowSpec,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) {
	for p in &spec.partition_by {
		collect_acl_tables_in_expr(p, principal, security_by_db, ctes, default_db, out);
	}
	for o in &spec.order_by {
		collect_acl_tables_in_expr(&o.expr, principal, security_by_db, ctes, default_db, out);
	}
	if let Some(frame) = &spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &frame.start {
			collect_acl_tables_in_expr(e, principal, security_by_db, ctes, default_db, out);
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) = &frame.end {
			collect_acl_tables_in_expr(e, principal, security_by_db, ctes, default_db, out);
		}
	}
}

fn collect_acl_tables_in_expr(
	expr: &MyExpr,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut ColumnTables,
) {
	match expr {
		MyExpr::Literal(..)
		| MyExpr::ColumnRef(_)
		| MyExpr::UserVar(..)
		| MyExpr::SystemVar {
			..
		}
		| MyExpr::Param(..) => {}
		MyExpr::UnaryOp {
			expr,
			..
		}
		| MyExpr::Cast {
			expr,
			..
		}
		| MyExpr::IsNull {
			expr,
			..
		}
		| MyExpr::IsTruthValue {
			expr,
			..
		}
		| MyExpr::Collate {
			expr,
			..
		}
		| MyExpr::Interval {
			expr,
			..
		} => collect_acl_tables_in_expr(expr, principal, security_by_db, ctes, default_db, out),
		MyExpr::BinaryOp {
			left,
			right,
			..
		} => {
			collect_acl_tables_in_expr(left, principal, security_by_db, ctes, default_db, out);
			collect_acl_tables_in_expr(right, principal, security_by_db, ctes, default_db, out);
		}
		MyExpr::FunctionCall {
			args,
			over,
			..
		} => {
			for a in args {
				collect_acl_tables_in_expr(a, principal, security_by_db, ctes, default_db, out);
			}
			if let Some(w) = over {
				collect_acl_tables_in_window_spec(
					w,
					principal,
					security_by_db,
					ctes,
					default_db,
					out,
				);
			}
		}
		MyExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				collect_acl_tables_in_expr(op, principal, security_by_db, ctes, default_db, out);
			}
			for b in branches {
				collect_acl_tables_in_expr(
					&b.when,
					principal,
					security_by_db,
					ctes,
					default_db,
					out,
				);
				collect_acl_tables_in_expr(
					&b.then,
					principal,
					security_by_db,
					ctes,
					default_db,
					out,
				);
			}
			if let Some(el) = else_expr {
				collect_acl_tables_in_expr(el, principal, security_by_db, ctes, default_db, out);
			}
		}
		MyExpr::InList {
			expr,
			list,
			..
		} => {
			collect_acl_tables_in_expr(expr, principal, security_by_db, ctes, default_db, out);
			for e in list {
				collect_acl_tables_in_expr(e, principal, security_by_db, ctes, default_db, out);
			}
		}
		MyExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			collect_acl_tables_in_expr(expr, principal, security_by_db, ctes, default_db, out);
			collect_acl_tables_in_expr(low, principal, security_by_db, ctes, default_db, out);
			collect_acl_tables_in_expr(high, principal, security_by_db, ctes, default_db, out);
		}
		MyExpr::InSubquery {
			expr,
			subquery,
			..
		}
		| MyExpr::Quantified {
			expr,
			subquery,
			..
		} => {
			collect_acl_tables_in_expr(expr, principal, security_by_db, ctes, default_db, out);
			collect_acl_tables_in_select(
				subquery,
				principal,
				security_by_db,
				ctes,
				default_db,
				out,
			);
		}
		MyExpr::Exists {
			subquery,
			..
		}
		| MyExpr::Subquery {
			subquery,
			..
		} => {
			collect_acl_tables_in_select(subquery, principal, security_by_db, ctes, default_db, out)
		}
		MyExpr::MatchAgainst {
			query,
			..
		} => collect_acl_tables_in_expr(query, principal, security_by_db, ctes, default_db, out),
	}
}

/// Enforce MySQL object ACLs for `stmts` against `security_by_db` (keyed by lowercased database
/// name, with `default_db` used for unqualified tables) and `target_columns` (keyed by
/// `(db_lowercased, table_lowercased)` holding the closed declared column set when available).
pub(crate) fn enforce_mysql_security(
	stmts: &[Statement],
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<(), TypesError> {
	let empty_ctes = HashSet::new();
	for stmt in stmts {
		enforce_statement(
			stmt,
			principal,
			security_by_db,
			&empty_ctes,
			default_db,
			target_columns,
		)?;
	}
	Ok(())
}

fn sql_security_active(
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
) -> bool {
	security_by_db.values().any(|map| map.values().any(|sec| sec.acl_enforced))
}

fn require_owner(principal: &SqlPrincipal, action: &str) -> Result<(), TypesError> {
	if !principal.is_owner {
		return Err(TypesError::not_allowed(
			format!("Access denied for user '{}'@'%' (must be owner to {action})", principal.user),
			None::<NotAllowedError>,
		));
	}
	Ok(())
}

fn resolve_db_and_table(
	parts: &[String],
	ctes: &HashSet<String>,
	default_db: Option<&str>,
) -> Option<(String, String)> {
	if parts.len() == 1 && ctes.contains(&parts[0].to_ascii_lowercase()) {
		return None;
	}
	let (db_name, table) = match parts {
		[table] => (default_db?.to_ascii_lowercase(), table.clone()),
		[db, table] => {
			if surrealdb_sqlplan::binder::mysql::is_connection_catalog(db, table) {
				return None;
			}
			(db.to_ascii_lowercase(), table.clone())
		}
		_ => return None,
	};
	if EmptyCatalog.get_table(None, &table).is_some() || is_temp_backing_table(&table) {
		return None;
	}
	Some((db_name, table))
}

fn check_privilege(
	db_name: &str,
	table: &str,
	priv_name: &str,
	columns: Option<&[String]>,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
) -> Result<(), TypesError> {
	let Some(sec_map) = security_by_db.get(db_name) else {
		return Ok(());
	};
	let Some(sec) = sec_map.get(table) else {
		return Ok(());
	};
	if !sec.acl_enforced || principal.is_owner {
		return Ok(());
	}
	if sec.user_has_table_privilege(
		&principal.user,
		false,
		principal.is_editor,
		principal.is_viewer,
		priv_name,
	) {
		return Ok(());
	}
	if let Some(cols) = columns
		&& !cols.is_empty()
	{
		for col in cols {
			if !sec.user_has_column_privilege(
				&principal.user,
				false,
				principal.is_editor,
				principal.is_viewer,
				col,
				priv_name,
			) {
				return Err(TypesError::not_allowed(
					format!(
						"{priv_name} command denied to user '{}'@'%' for column '{col}' in table '{table}'",
						principal.user
					),
					None::<NotAllowedError>,
				));
			}
		}
		return Ok(());
	}
	Err(TypesError::not_allowed(
		format!("{priv_name} command denied to user '{}'@'%' for table '{table}'", principal.user),
		None::<NotAllowedError>,
	))
}

fn enforce_statement(
	stmt: &Statement,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	outer_ctes: &HashSet<String>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<(), TypesError> {
	match stmt {
		Statement::Grant(_) => require_owner(principal, "GRANT"),
		Statement::Revoke(_) => require_owner(principal, "REVOKE"),
		Statement::Select(select) => enforce_select(
			select,
			principal,
			security_by_db,
			outer_ctes,
			default_db,
			target_columns,
		),
		Statement::Insert(insert) => {
			if let Some(query) = &insert.query {
				enforce_select(
					query,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					target_columns,
				)?;
			}
			for row in &insert.values {
				for expr in row {
					enforce_expr(
						expr,
						principal,
						security_by_db,
						outer_ctes,
						default_db,
						target_columns,
					)?;
				}
			}
			for (_, expr) in &insert.on_duplicate_key_update {
				enforce_expr(
					expr,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					target_columns,
				)?;
			}
			if let Some((db, table)) =
				resolve_db_and_table(&insert.table.parts, &HashSet::new(), default_db)
			{
				let cols = (!insert.columns.is_empty()).then_some(insert.columns.as_slice());
				check_privilege(&db, &table, "INSERT", cols, principal, security_by_db)?;
				if !insert.on_duplicate_key_update.is_empty() {
					let upd_cols: Vec<String> =
						insert.on_duplicate_key_update.iter().map(|(c, _)| c.clone()).collect();
					check_privilege(
						&db,
						&table,
						"UPDATE",
						Some(&upd_cols),
						principal,
						security_by_db,
					)?;
					// Columns read by ON DUPLICATE KEY UPDATE RHS expressions require SELECT
					// privilege; VALUES(col) refers to the proposed inserted row and is skipped.
					let mut read_cols = ColumnCollector::for_target(&db, &table, None, true)
						.with_relation_columns(target_columns, outer_ctes, default_db);
					read_cols.known_target_columns = target_columns
						.get(&(db.clone(), table.to_ascii_lowercase()))
						.and_then(Option::as_ref);
					for (_, expr) in &insert.on_duplicate_key_update {
						read_cols.visit_expr(expr);
					}
					if read_cols.has_wildcard {
						check_privilege(&db, &table, "SELECT", None, principal, security_by_db)?;
					} else if !read_cols.columns.is_empty() {
						check_privilege(
							&db,
							&table,
							"SELECT",
							Some(&read_cols.columns),
							principal,
							security_by_db,
						)?;
					}
				}
			}
			Ok(())
		}
		Statement::Replace(replace) => {
			if let Some(query) = &replace.query {
				enforce_select(
					query,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					target_columns,
				)?;
			}
			for row in &replace.values {
				for expr in row {
					enforce_expr(
						expr,
						principal,
						security_by_db,
						outer_ctes,
						default_db,
						target_columns,
					)?;
				}
			}
			if let Some((db, table)) =
				resolve_db_and_table(&replace.table.parts, &HashSet::new(), default_db)
			{
				let cols = (!replace.columns.is_empty()).then_some(replace.columns.as_slice());
				check_privilege(&db, &table, "INSERT", cols, principal, security_by_db)?;
				check_privilege(&db, &table, "DELETE", None, principal, security_by_db)?;
			}
			Ok(())
		}
		Statement::Update(update) => {
			let ctes = enforce_with(
				&update.with,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				target_columns,
			)?;
			for (_, expr) in &update.assignments {
				enforce_expr(expr, principal, security_by_db, &ctes, default_db, target_columns)?;
			}
			if let Some(cond) = &update.where_clause {
				enforce_expr(cond, principal, security_by_db, &ctes, default_db, target_columns)?;
			}
			for o in &update.order_by {
				enforce_expr(
					&o.expr,
					principal,
					security_by_db,
					&ctes,
					default_db,
					target_columns,
				)?;
			}
			if let Some(lim) = &update.limit {
				enforce_expr(lim, principal, security_by_db, &ctes, default_db, target_columns)?;
			}
			let assigned_cols: Vec<String> =
				update.assignments.iter().map(|(c, _)| c.clone()).collect();
			match &update.table {
				TableRef::Table {
					name,
					alias,
					..
				} => {
					if let Some((db, table)) =
						resolve_db_and_table(&name.parts, &HashSet::new(), default_db)
					{
						check_privilege(
							&db,
							&table,
							"UPDATE",
							Some(&assigned_cols),
							principal,
							security_by_db,
						)?;
						let mut read_cols =
							ColumnCollector::for_target(&db, &table, alias.as_deref(), false)
								.with_relation_columns(target_columns, &ctes, default_db);
						read_cols.known_target_columns = target_columns
							.get(&(db.clone(), table.to_ascii_lowercase()))
							.and_then(Option::as_ref);
						if let Some(cond) = &update.where_clause {
							read_cols.visit_expr(cond);
						}
						for (_, expr) in &update.assignments {
							read_cols.visit_expr(expr);
						}
						for o in &update.order_by {
							read_cols.visit_expr(&o.expr);
						}
						if let Some(lim) = &update.limit {
							read_cols.visit_expr(lim);
						}
						if read_cols.has_wildcard {
							check_privilege(
								&db,
								&table,
								"SELECT",
								None,
								principal,
								security_by_db,
							)?;
						} else if !read_cols.columns.is_empty() {
							check_privilege(
								&db,
								&table,
								"SELECT",
								Some(&read_cols.columns),
								principal,
								security_by_db,
							)?;
						}
					}
				}
				other @ (TableRef::Subquery {
					..
				}
				| TableRef::Join {
					..
				}) => enforce_table_ref(
					other,
					"UPDATE",
					true,
					principal,
					security_by_db,
					&ctes,
					default_db,
					target_columns,
				)?,
			}
			Ok(())
		}
		Statement::Delete(delete) => {
			let ctes = enforce_with(
				&delete.with,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				target_columns,
			)?;
			if let Some(cond) = &delete.where_clause {
				enforce_expr(cond, principal, security_by_db, &ctes, default_db, target_columns)?;
			}
			for o in &delete.order_by {
				enforce_expr(
					&o.expr,
					principal,
					security_by_db,
					&ctes,
					default_db,
					target_columns,
				)?;
			}
			if let Some(lim) = &delete.limit {
				enforce_expr(lim, principal, security_by_db, &ctes, default_db, target_columns)?;
			}
			if let Some((db, table)) =
				resolve_db_and_table(&delete.table.parts, &HashSet::new(), default_db)
			{
				check_privilege(&db, &table, "DELETE", None, principal, security_by_db)?;
				if delete.where_clause.is_some()
					|| !delete.order_by.is_empty()
					|| delete.limit.is_some()
				{
					let mut read_cols = ColumnCollector::for_target(&db, &table, None, false)
						.with_relation_columns(target_columns, &ctes, default_db);
					read_cols.known_target_columns = target_columns
						.get(&(db.clone(), table.to_ascii_lowercase()))
						.and_then(Option::as_ref);
					if let Some(cond) = &delete.where_clause {
						read_cols.visit_expr(cond);
					}
					for o in &delete.order_by {
						read_cols.visit_expr(&o.expr);
					}
					if let Some(lim) = &delete.limit {
						read_cols.visit_expr(lim);
					}
					if read_cols.has_wildcard {
						check_privilege(&db, &table, "SELECT", None, principal, security_by_db)?;
					} else if !read_cols.columns.is_empty() {
						check_privilege(
							&db,
							&table,
							"SELECT",
							Some(&read_cols.columns),
							principal,
							security_by_db,
						)?;
					}
				}
			}
			Ok(())
		}
		Statement::Truncate(truncate) => {
			if let Some((db, table)) =
				resolve_db_and_table(&truncate.table.parts, &HashSet::new(), default_db)
			{
				check_privilege(&db, &table, "DROP", None, principal, security_by_db)?;
			}
			Ok(())
		}
		Statement::CreateTable(create) => {
			if let Some(query) = &create.query {
				enforce_select(
					query,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					target_columns,
				)?;
			}
			let is_temp = create.temporary
				|| create.name.parts.last().is_some_and(|p| is_temp_backing_table(p));
			if !is_temp && sql_security_active(security_by_db) {
				require_owner(principal, "CREATE TABLE")?;
			}
			Ok(())
		}
		Statement::CreateView(view) => {
			if sql_security_active(security_by_db) {
				require_owner(principal, "CREATE VIEW")?;
			}
			enforce_select(
				&view.query,
				principal,
				security_by_db,
				outer_ctes,
				default_db,
				target_columns,
			)
		}
		Statement::DropTable(drop) => {
			let all_temp = drop.temporary
				|| (!drop.names.is_empty()
					&& drop
						.names
						.iter()
						.all(|n| n.parts.last().is_some_and(|p| is_temp_backing_table(p))));
			if !all_temp && sql_security_active(security_by_db) {
				require_owner(principal, "DROP TABLE")?;
			}
			Ok(())
		}
		Statement::AlterTable(alter) => {
			if !alter.table.parts.last().is_some_and(|p| is_temp_backing_table(p))
				&& sql_security_active(security_by_db)
			{
				require_owner(principal, "ALTER TABLE")?;
			}
			Ok(())
		}
		Statement::RenameTable {
			..
		} => {
			if sql_security_active(security_by_db) {
				require_owner(principal, "RENAME TABLE")?;
			}
			Ok(())
		}
		Statement::CreateIndex(idx) => {
			if !idx.table.parts.last().is_some_and(|p| is_temp_backing_table(p))
				&& sql_security_active(security_by_db)
			{
				require_owner(principal, "CREATE INDEX")?;
			}
			Ok(())
		}
		Statement::DropIndex(idx) => {
			if !idx.table.parts.last().is_some_and(|p| is_temp_backing_table(p))
				&& sql_security_active(security_by_db)
			{
				require_owner(principal, "DROP INDEX")?;
			}
			Ok(())
		}
		Statement::DropView(_) => {
			if sql_security_active(security_by_db) {
				require_owner(principal, "DROP VIEW")?;
			}
			Ok(())
		}
		Statement::CreateDatabase(_) => {
			if sql_security_active(security_by_db) {
				require_owner(principal, "CREATE DATABASE")?;
			}
			Ok(())
		}
		Statement::DropDatabase(_) => {
			if sql_security_active(security_by_db) {
				require_owner(principal, "DROP DATABASE")?;
			}
			Ok(())
		}
		Statement::CreateUser(_) => require_owner(principal, "CREATE USER"),
		Statement::DropUser(_) => require_owner(principal, "DROP USER"),
		Statement::Explain(explain) => enforce_statement(
			&explain.statement,
			principal,
			security_by_db,
			outer_ctes,
			default_db,
			target_columns,
		),
		Statement::Set(set) => {
			for (_, expr) in &set.assignments {
				enforce_expr(
					expr,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					target_columns,
				)?;
			}
			Ok(())
		}
		Statement::Execute(exec) => {
			for expr in &exec.using {
				enforce_expr(
					expr,
					principal,
					security_by_db,
					outer_ctes,
					default_db,
					target_columns,
				)?;
			}
			Ok(())
		}
		Statement::LockTables(_)
		| Statement::UnlockTables(_)
		| Statement::Prepare(_)
		| Statement::Deallocate(_)
		| Statement::Use(_)
		| Statement::Show(_)
		| Statement::Describe(_)
		| Statement::Transaction(_) => Ok(()),
	}
}

fn enforce_with(
	with: &Option<WithClause>,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	outer_ctes: &HashSet<String>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<HashSet<String>, TypesError> {
	let mut ctes = outer_ctes.clone();
	if let Some(w) = with {
		for cte in &w.ctes {
			let mut body_ctes = ctes.clone();
			if w.recursive {
				body_ctes.insert(cte.name.to_ascii_lowercase());
			}
			enforce_select(
				&cte.query,
				principal,
				security_by_db,
				&body_ctes,
				default_db,
				target_columns,
			)?;
			ctes.insert(cte.name.to_ascii_lowercase());
		}
	}
	Ok(ctes)
}

/// The `(db, table)` of each base table of `tref`'s own query block. A locking clause locks the
/// rows of its own query block only, as in MySQL: a derived table's rows are locked by a locking
/// clause of its own, which the derived table's own check covers, so its base tables are not
/// collected here.
fn collect_lockable_tables(
	tref: &TableRef,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut Vec<(String, String)>,
) {
	match tref {
		TableRef::Table {
			name,
			..
		} => out.extend(resolve_db_and_table(&name.parts, ctes, default_db)),
		TableRef::Subquery {
			..
		} => {}
		TableRef::Join {
			left,
			right,
			..
		} => {
			collect_lockable_tables(left, ctes, default_db, out);
			collect_lockable_tables(right, ctes, default_db, out);
		}
	}
}

/// A locking clause takes a row lock on each base table of its own query block, and a row lock of
/// either strength blocks the writes of other sessions: an `UPDATE` or `DELETE` waits for a `FOR
/// SHARE` holder as it waits for a `FOR UPDATE` one. A derived table's rows are locked only by a
/// locking clause of its own, which the derived table's own check covers.
///
/// - A viewer may write nothing, so it may take no row lock (`FOR UPDATE`, `FOR SHARE` or `LOCK IN
///   SHARE MODE`) whatever it is granted. MySQL lets a principal with `SELECT` alone take a shared
///   lock; a viewer is refused it here and by the row-lock gate of the executor alike.
/// - Any other principal needs, for `SELECT ... FOR UPDATE`, one of `UPDATE`, `DELETE` or `LOCK
///   TABLES` besides `SELECT` on each such table whose ACL is enforced, as MySQL requires. `FOR
///   SHARE` and `LOCK IN SHARE MODE` need the `SELECT` grant alone.
fn check_locking_privileges(
	select: &SelectStmt,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
) -> Result<(), TypesError> {
	use surrealdb_mysql::ast::stmt::LockType;

	let Some(lock) = select.lock.as_ref() else {
		return Ok(());
	};
	let viewer = principal.auth_enabled && principal.is_viewer && !principal.is_editor;
	if principal.is_owner || (lock.lock_type != LockType::ForUpdate && !viewer) {
		return Ok(());
	}
	let mut tables = Vec::new();
	if let Some(from) = &select.from {
		collect_lockable_tables(from, ctes, default_db, &mut tables);
	}
	let denied = |table: &str| {
		TypesError::not_allowed(
			format!(
				"SELECT with locking clause command denied to user '{}'@'%' for table '{table}'",
				principal.user
			),
			None::<NotAllowedError>,
		)
	};
	for (db, table) in &tables {
		if viewer {
			return Err(denied(table));
		}
		let Some(sec) = security_by_db.get(db).and_then(|map| map.get(table)) else {
			continue;
		};
		if !sec.acl_enforced {
			continue;
		}
		let may_lock = ["UPDATE", "DELETE", "LOCK TABLES"].iter().any(|privilege| {
			sec.user_has_table_privilege(
				&principal.user,
				false,
				principal.is_editor,
				principal.is_viewer,
				privilege,
			)
		});
		if !may_lock {
			return Err(denied(table));
		}
	}
	Ok(())
}

fn enforce_select(
	select: &SelectStmt,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	outer_ctes: &HashSet<String>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<(), TypesError> {
	let ctes = enforce_with(
		&select.with,
		principal,
		security_by_db,
		outer_ctes,
		default_db,
		target_columns,
	)?;
	if let Some(group) = &select.group {
		enforce_select(group, principal, security_by_db, &ctes, default_db, target_columns)?;
	}
	check_locking_privileges(select, principal, security_by_db, &ctes, default_db)?;
	if let Some(from) = &select.from {
		if let TableRef::Table {
			name,
			alias,
			..
		} = from
		{
			if let Some((db, table)) = resolve_db_and_table(&name.parts, &ctes, default_db) {
				let cols = collect_select_referenced_columns(
					select,
					&db,
					&table,
					alias.as_deref(),
					&NestedScope {
						relation_columns: target_columns,
						ctes: &ctes,
						default_db,
					},
				);
				check_privilege(&db, &table, "SELECT", cols.as_deref(), principal, security_by_db)?;
			}
		} else {
			// Joined / derived-table path: collect per-relation referenced columns across the
			// query so column-level `GRANT SELECT (col)` works across joins as well as
			// single-table queries, while failing closed on wildcards (`*` / `alias.*`),
			// `NATURAL JOIN`, or schemaless tables.
			let mut occurrences = Vec::new();
			collect_joined_base_tables(from, &ctes, default_db, &mut occurrences);
			for occ in &occurrences {
				if occ.natural_joined {
					check_privilege(
						&occ.db,
						&occ.table,
						"SELECT",
						None,
						principal,
						security_by_db,
					)?;
				} else {
					let cols = collect_joined_select_referenced_columns(
						select,
						from,
						&occ.db,
						&occ.table,
						occ.alias.as_deref(),
						&occ.using_columns,
						&NestedScope {
							relation_columns: target_columns,
							ctes: &ctes,
							default_db,
						},
					);
					check_privilege(
						&occ.db,
						&occ.table,
						"SELECT",
						cols.as_deref(),
						principal,
						security_by_db,
					)?;
				}
			}
			enforce_table_ref(
				from,
				"SELECT",
				false,
				principal,
				security_by_db,
				&ctes,
				default_db,
				target_columns,
			)?;
		}
	}
	for item in &select.projection {
		if let SelectItem::Expr {
			expr,
			..
		} = item
		{
			enforce_expr(expr, principal, security_by_db, &ctes, default_db, target_columns)?;
		}
	}
	if let Some(cond) = &select.where_clause {
		enforce_expr(cond, principal, security_by_db, &ctes, default_db, target_columns)?;
	}
	for g in &select.group_by {
		enforce_expr(g, principal, security_by_db, &ctes, default_db, target_columns)?;
	}
	if let Some(h) = &select.having {
		enforce_expr(h, principal, security_by_db, &ctes, default_db, target_columns)?;
	}
	for w in &select.window {
		enforce_window_spec(&w.spec, principal, security_by_db, &ctes, default_db, target_columns)?;
	}
	for o in &select.order_by {
		enforce_expr(&o.expr, principal, security_by_db, &ctes, default_db, target_columns)?;
	}
	if let Some(lim) = &select.limit {
		enforce_expr(&lim.count, principal, security_by_db, &ctes, default_db, target_columns)?;
		if let Some(off) = &lim.offset {
			enforce_expr(off, principal, security_by_db, &ctes, default_db, target_columns)?;
		}
	}
	if let Some(set_op) = &select.set_op {
		enforce_select(
			&set_op.right,
			principal,
			security_by_db,
			&ctes,
			default_db,
			target_columns,
		)?;
	}
	Ok(())
}

#[expect(clippy::too_many_arguments, reason = "MySQL table-ref security enforcement context")]
fn enforce_table_ref(
	tref: &TableRef,
	priv_name: &str,
	check_base_acl: bool,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<(), TypesError> {
	match tref {
		TableRef::Table {
			name,
			..
		} => {
			if check_base_acl
				&& let Some((db, table)) = resolve_db_and_table(&name.parts, ctes, default_db)
			{
				check_privilege(&db, &table, priv_name, None, principal, security_by_db)?;
			}
			Ok(())
		}
		TableRef::Subquery {
			subquery,
			..
		} => enforce_select(subquery, principal, security_by_db, ctes, default_db, target_columns),
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			enforce_table_ref(
				left,
				priv_name,
				check_base_acl,
				principal,
				security_by_db,
				ctes,
				default_db,
				target_columns,
			)?;
			enforce_table_ref(
				right,
				priv_name,
				check_base_acl,
				principal,
				security_by_db,
				ctes,
				default_db,
				target_columns,
			)?;
			if let Some(JoinCondition::On(expr)) = condition {
				enforce_expr(expr, principal, security_by_db, ctes, default_db, target_columns)?;
			}
			Ok(())
		}
	}
}

fn enforce_window_spec(
	spec: &WindowSpec,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<(), TypesError> {
	for p in &spec.partition_by {
		enforce_expr(p, principal, security_by_db, ctes, default_db, target_columns)?;
	}
	for o in &spec.order_by {
		enforce_expr(&o.expr, principal, security_by_db, ctes, default_db, target_columns)?;
	}
	if let Some(frame) = &spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &frame.start {
			enforce_expr(e, principal, security_by_db, ctes, default_db, target_columns)?;
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) = &frame.end {
			enforce_expr(e, principal, security_by_db, ctes, default_db, target_columns)?;
		}
	}
	Ok(())
}

fn enforce_expr(
	expr: &MyExpr,
	principal: &SqlPrincipal,
	security_by_db: &HashMap<String, HashMap<String, TableSecurityInfo>>,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	target_columns: &HashMap<(String, String), Option<HashSet<String>>>,
) -> Result<(), TypesError> {
	match expr {
		MyExpr::Literal(..)
		| MyExpr::ColumnRef(_)
		| MyExpr::UserVar(..)
		| MyExpr::SystemVar {
			..
		}
		| MyExpr::Param(..) => Ok(()),
		MyExpr::UnaryOp {
			expr,
			..
		}
		| MyExpr::Cast {
			expr,
			..
		}
		| MyExpr::IsNull {
			expr,
			..
		}
		| MyExpr::IsTruthValue {
			expr,
			..
		}
		| MyExpr::Collate {
			expr,
			..
		}
		| MyExpr::Interval {
			expr,
			..
		} => enforce_expr(expr, principal, security_by_db, ctes, default_db, target_columns),
		MyExpr::BinaryOp {
			left,
			right,
			..
		} => {
			enforce_expr(left, principal, security_by_db, ctes, default_db, target_columns)?;
			enforce_expr(right, principal, security_by_db, ctes, default_db, target_columns)
		}
		MyExpr::FunctionCall {
			args,
			over,
			..
		} => {
			for a in args {
				enforce_expr(a, principal, security_by_db, ctes, default_db, target_columns)?;
			}
			if let Some(w) = over {
				enforce_window_spec(
					w,
					principal,
					security_by_db,
					ctes,
					default_db,
					target_columns,
				)?;
			}
			Ok(())
		}
		MyExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				enforce_expr(op, principal, security_by_db, ctes, default_db, target_columns)?;
			}
			for b in branches {
				enforce_expr(&b.when, principal, security_by_db, ctes, default_db, target_columns)?;
				enforce_expr(&b.then, principal, security_by_db, ctes, default_db, target_columns)?;
			}
			if let Some(el) = else_expr {
				enforce_expr(el, principal, security_by_db, ctes, default_db, target_columns)?;
			}
			Ok(())
		}
		MyExpr::InList {
			expr,
			list,
			..
		} => {
			enforce_expr(expr, principal, security_by_db, ctes, default_db, target_columns)?;
			for e in list {
				enforce_expr(e, principal, security_by_db, ctes, default_db, target_columns)?;
			}
			Ok(())
		}
		MyExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			enforce_expr(expr, principal, security_by_db, ctes, default_db, target_columns)?;
			enforce_expr(low, principal, security_by_db, ctes, default_db, target_columns)?;
			enforce_expr(high, principal, security_by_db, ctes, default_db, target_columns)
		}
		MyExpr::InSubquery {
			expr,
			subquery,
			..
		}
		| MyExpr::Quantified {
			expr,
			subquery,
			..
		} => {
			enforce_expr(expr, principal, security_by_db, ctes, default_db, target_columns)?;
			enforce_select(subquery, principal, security_by_db, ctes, default_db, target_columns)
		}
		MyExpr::Exists {
			subquery,
			..
		}
		| MyExpr::Subquery {
			subquery,
			..
		} => enforce_select(subquery, principal, security_by_db, ctes, default_db, target_columns),
		MyExpr::MatchAgainst {
			query,
			..
		} => enforce_expr(query, principal, security_by_db, ctes, default_db, target_columns),
	}
}

struct ColumnCollector<'a> {
	columns: Vec<String>,
	has_wildcard: bool,
	target_db: Option<String>,
	target_qualifiers: Vec<String>,
	has_other_relations: bool,
	known_target_columns: Option<&'a HashSet<String>>,
	/// Explicit `SELECT` output aliases confirmed NOT to be real input columns of this closed
	/// table, populated only while visiting MySQL `HAVING`.
	non_input_having_aliases: HashSet<String>,
	skip_values_fn: bool,
	/// Declared lowercased columns of the user tables a nested query may read, keyed by
	/// `(db_lowercased, table_lowercased)` (`None` for a table whose columns are not closed); a
	/// table missing from the map has unknown columns. `None` when no columns are known, so
	/// every nested relation has unknown columns.
	relation_columns: Option<&'a TableColumns>,
	default_db: Option<&'a str>,
	/// Lowercased common table expression names in scope, which shadow user tables of the same
	/// name.
	ctes: HashSet<String>,
	/// The lowercased column names each enclosing nested `FROM` provably exposes, innermost last.
	scopes: Vec<HashSet<String>>,
}

/// Declared lowercased columns of user tables keyed by `(db_lowercased, table_lowercased)`,
/// `None` for a table whose columns are not closed.
type TableColumns = HashMap<(String, String), Option<HashSet<String>>>;

impl<'a> ColumnCollector<'a> {
	fn for_target(db: &str, table: &str, alias: Option<&str>, skip_values_fn: bool) -> Self {
		let target_db = alias.is_none().then(|| db.to_ascii_lowercase());
		let target_qualifiers = vec![alias.unwrap_or(table).to_ascii_lowercase()];
		Self {
			columns: Vec::new(),
			has_wildcard: false,
			target_db,
			target_qualifiers,
			has_other_relations: false,
			known_target_columns: None,
			non_input_having_aliases: HashSet::new(),
			skip_values_fn,
			relation_columns: None,
			default_db: None,
			ctes: HashSet::new(),
			scopes: Vec::new(),
		}
	}

	fn for_select(
		db: &str,
		table: &str,
		alias: Option<&str>,
		has_other_relations: bool,
		known_target_columns: Option<&'a HashSet<String>>,
	) -> Self {
		let target_db = alias.is_none().then(|| db.to_ascii_lowercase());
		let target_qualifiers = vec![alias.unwrap_or(table).to_ascii_lowercase()];
		Self {
			columns: Vec::new(),
			has_wildcard: false,
			target_db,
			target_qualifiers,
			has_other_relations,
			known_target_columns,
			non_input_having_aliases: HashSet::new(),
			skip_values_fn: false,
			relation_columns: None,
			default_db: None,
			ctes: HashSet::new(),
			scopes: Vec::new(),
		}
	}

	/// Resolve the relations of nested queries against `relation_columns`, with `ctes` the
	/// common table expressions in scope of the scanned statement and `default_db` the database
	/// of an unqualified table.
	fn with_relation_columns(
		mut self,
		relation_columns: &'a TableColumns,
		ctes: &HashSet<String>,
		default_db: Option<&'a str>,
	) -> Self {
		self.relation_columns = Some(relation_columns);
		self.ctes.clone_from(ctes);
		self.default_db = default_db;
		self
	}

	fn push_col(&mut self, name: &str) {
		if !self.columns.iter().any(|c| c.eq_ignore_ascii_case(name)) {
			self.columns.push(name.to_owned());
		}
	}

	fn matches_target_qualifier(&self, fields: &[String], shadowed: &HashSet<String>) -> bool {
		if fields.len() == 2 {
			let q = fields[0].to_ascii_lowercase();
			!shadowed.contains(&q) && self.target_qualifiers.iter().any(|tq| tq == &q)
		} else if fields.len() >= 3 {
			let db_part = fields[fields.len() - 3].to_ascii_lowercase();
			let tbl_part = fields[fields.len() - 2].to_ascii_lowercase();
			if shadowed.contains(&tbl_part) {
				return false;
			}
			self.target_db.as_deref().is_some_and(|tdb| tdb == db_part)
				&& self.target_qualifiers.iter().any(|tq| tq == &tbl_part)
		} else {
			false
		}
	}

	fn matches_qualified_wildcard(&self, parts: &[String]) -> bool {
		match parts {
			[] => true,
			[rel] => {
				let lc = rel.to_ascii_lowercase();
				self.target_qualifiers.iter().any(|tq| tq == &lc)
			}
			_ => {
				let db_part = parts[parts.len() - 2].to_ascii_lowercase();
				let tbl_part = parts[parts.len() - 1].to_ascii_lowercase();
				self.target_db.as_deref().is_some_and(|tdb| tdb == db_part)
					&& self.target_qualifiers.iter().any(|tq| tq == &tbl_part)
			}
		}
	}

	fn visit_unqualified_name(&mut self, name: &str) {
		if name == "*" {
			self.has_wildcard = true;
			return;
		}
		let lc = name.to_ascii_lowercase();
		if self.non_input_having_aliases.contains(&lc) {
			return;
		}
		if !self.has_other_relations {
			self.push_col(name);
		} else if let Some(known) = self.known_target_columns {
			if known.contains(&lc) || lc == "id" {
				self.push_col(name);
			}
		} else {
			self.push_col(name);
		}
	}

	fn visit_expr(&mut self, expr: &MyExpr) {
		let empty = HashSet::new();
		self.visit_expr_scoped(expr, &empty);
	}

	fn visit_window_spec(&mut self, spec: &WindowSpec, shadowed: &HashSet<String>) {
		for p in &spec.partition_by {
			self.visit_expr_scoped(p, shadowed);
		}
		for o in &spec.order_by {
			self.visit_expr_scoped(&o.expr, shadowed);
		}
		if let Some(frame) = &spec.frame {
			if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &frame.start {
				self.visit_expr_scoped(e, shadowed);
			}
			if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) =
				&frame.end
			{
				self.visit_expr_scoped(e, shadowed);
			}
		}
	}

	/// Visit the expressions of the `FROM` item `tref` of a nested query, which read the queries
	/// that enclose it rather than the items beside it: a join condition reads the two sides of
	/// its join, and a derived table reads only the enclosing queries. `outer_shadowed` holds the
	/// relation names those enclosing queries expose.
	fn visit_subquery_from(&mut self, tref: &TableRef, outer_shadowed: &HashSet<String>) {
		match tref {
			TableRef::Join {
				left,
				right,
				condition,
				..
			} => {
				self.visit_subquery_from(left, outer_shadowed);
				self.visit_subquery_from(right, outer_shadowed);
				if let Some(JoinCondition::On(expr)) = condition {
					let mut shadowed = outer_shadowed.clone();
					collect_mysql_exposed_qualifiers(left, &mut shadowed);
					collect_mysql_exposed_qualifiers(right, &mut shadowed);
					let mut scope = HashSet::new();
					self.collect_provable_columns(left, &mut scope);
					self.collect_provable_columns(right, &mut scope);
					self.scopes.push(scope);
					self.visit_expr_scoped(expr, &shadowed);
					self.scopes.pop();
				}
			}
			TableRef::Subquery {
				subquery,
				..
			} => self.visit_subquery(subquery, outer_shadowed),
			TableRef::Table {
				..
			} => {}
		}
	}

	/// Add to `out` the column names that the `FROM` item `tref` is known to expose: the declared
	/// columns of a user table whose columns are closed, and the output names a derived table
	/// gives by alias or by a plain column reference. An item whose columns are not known (a
	/// schemaless table, a common table expression, a catalog table) adds nothing, so a name it
	/// may expose is still taken to reach the enclosing queries.
	fn collect_provable_columns(&self, tref: &TableRef, out: &mut HashSet<String>) {
		match tref {
			TableRef::Table {
				name,
				..
			} => {
				let Some(relation_columns) = self.relation_columns else {
					return;
				};
				if let Some((db, table)) =
					resolve_db_and_table(&name.parts, &self.ctes, self.default_db)
					&& let Some(Some(columns)) =
						relation_columns.get(&(db, table.to_ascii_lowercase()))
				{
					out.extend(columns.iter().cloned());
				}
			}
			TableRef::Subquery {
				subquery,
				..
			} => {
				for item in &subquery.projection {
					if let SelectItem::Expr {
						expr,
						alias,
						..
					} = item
					{
						if let Some(name) = alias {
							out.insert(name.to_ascii_lowercase());
						} else if let MyExpr::ColumnRef(col) = expr
							&& let Some(last) = col.fields.last()
							&& last != "*"
						{
							out.insert(last.to_ascii_lowercase());
						}
					}
				}
			}
			TableRef::Join {
				left,
				right,
				..
			} => {
				self.collect_provable_columns(left, out);
				self.collect_provable_columns(right, out);
			}
		}
	}

	/// Visit a query nested in the scanned one. An unqualified name in it binds to the innermost
	/// query whose `FROM` exposes a column of that name, and reaches the scanned query only when
	/// no nested `FROM` does; the columns each nested `FROM` is known to expose are pushed on
	/// `scopes` while its clauses are visited (see [`Self::visit_column_name`]). The bodies of its
	/// common table expressions may read the enclosing queries too.
	fn visit_subquery(&mut self, subquery: &SelectStmt, outer_shadowed: &HashSet<String>) {
		let outer_ctes = subquery.with.as_ref().map(|with| {
			let saved = self.ctes.clone();
			for cte in &with.ctes {
				if with.recursive {
					self.ctes.insert(cte.name.to_ascii_lowercase());
				}
				self.visit_subquery(&cte.query, outer_shadowed);
				self.ctes.insert(cte.name.to_ascii_lowercase());
			}
			saved
		});
		if let Some(group) = &subquery.group {
			self.visit_subquery(group, outer_shadowed);
		}
		if let Some(from) = &subquery.from {
			self.visit_subquery_from(from, outer_shadowed);
		}
		let mut shadowed = outer_shadowed.clone();
		if let Some(from) = &subquery.from {
			collect_mysql_exposed_qualifiers(from, &mut shadowed);
			let mut scope = HashSet::new();
			self.collect_provable_columns(from, &mut scope);
			self.scopes.push(scope);
		}
		// A bare `GROUP BY` or `ORDER BY` name, or any `HAVING` name, that is an output alias of
		// this query binds to this query before any enclosing query is searched.
		let output_aliases: HashSet<String> = subquery
			.projection
			.iter()
			.filter_map(|item| {
				if let SelectItem::Expr {
					alias: Some(a),
					..
				} = item
				{
					Some(a.to_ascii_lowercase())
				} else {
					None
				}
			})
			.collect();
		let is_output_alias = |e: &MyExpr| {
			matches!(e, MyExpr::ColumnRef(col)
				if col.fields.len() == 1
					&& output_aliases.contains(&col.fields[0].to_ascii_lowercase()))
		};
		for item in &subquery.projection {
			if let SelectItem::Expr {
				expr,
				..
			} = item
			{
				self.visit_expr_scoped(expr, &shadowed);
			}
		}
		if let Some(cond) = &subquery.where_clause {
			self.visit_expr_scoped(cond, &shadowed);
		}
		for g in &subquery.group_by {
			if !is_output_alias(g) {
				self.visit_expr_scoped(g, &shadowed);
			}
		}
		if let Some(h) = &subquery.having {
			self.scopes.push(output_aliases.clone());
			self.visit_expr_scoped(h, &shadowed);
			self.scopes.pop();
		}
		for w in &subquery.window {
			self.visit_window_spec(&w.spec, &shadowed);
		}
		for o in &subquery.order_by {
			if !is_output_alias(&o.expr) {
				self.visit_expr_scoped(&o.expr, &shadowed);
			}
		}
		if let Some(lim) = &subquery.limit {
			self.visit_expr_scoped(&lim.count, &shadowed);
			if let Some(off) = &lim.offset {
				self.visit_expr_scoped(off, &shadowed);
			}
		}
		if subquery.from.is_some() {
			self.scopes.pop();
		}
		if let Some(set_op) = &subquery.set_op {
			self.visit_subquery(&set_op.right, outer_shadowed);
		}
		if let Some(ctes) = outer_ctes {
			self.ctes = ctes;
		}
	}

	/// Collect the unqualified column name `name`. In the scanned query it goes to
	/// [`Self::visit_unqualified_name`]. In a nested query it is skipped when a nested `FROM`
	/// provably binds it first (a column one of `scopes` holds, or a relation name `shadowed`
	/// holds), or when the target's declared columns are closed and lack it; any other name may
	/// reach the scanned query and is collected for the target.
	fn visit_column_name(&mut self, name: &str, shadowed: &HashSet<String>) {
		if self.scopes.is_empty() {
			self.visit_unqualified_name(name);
			return;
		}
		if name == "*" {
			return;
		}
		let lc = name.to_ascii_lowercase();
		if shadowed.contains(&lc) || self.scopes.iter().any(|scope| scope.contains(&lc)) {
			return;
		}
		if lc != "id" && self.known_target_columns.is_some_and(|known| !known.contains(&lc)) {
			return;
		}
		self.visit_unqualified_name(name);
	}

	fn visit_expr_scoped(&mut self, expr: &MyExpr, shadowed: &HashSet<String>) {
		match expr {
			MyExpr::ColumnRef(col) => {
				let Some(last) = col.fields.last() else {
					return;
				};
				if col.fields.len() == 1 {
					self.visit_column_name(last, shadowed);
				} else if self.target_qualifiers.is_empty()
					|| self.matches_target_qualifier(&col.fields, shadowed)
				{
					if last == "*" {
						self.has_wildcard = true;
					} else {
						self.push_col(last);
					}
				}
			}
			MyExpr::Literal(..)
			| MyExpr::UserVar(..)
			| MyExpr::SystemVar {
				..
			}
			| MyExpr::Param(..) => {}
			MyExpr::Exists {
				subquery,
				..
			}
			| MyExpr::Subquery {
				subquery,
				..
			} => {
				if !self.target_qualifiers.is_empty() {
					self.visit_subquery(subquery, shadowed);
				}
			}
			MyExpr::UnaryOp {
				expr,
				..
			}
			| MyExpr::Cast {
				expr,
				..
			}
			| MyExpr::IsNull {
				expr,
				..
			}
			| MyExpr::IsTruthValue {
				expr,
				..
			}
			| MyExpr::Collate {
				expr,
				..
			}
			| MyExpr::Interval {
				expr,
				..
			} => self.visit_expr_scoped(expr, shadowed),
			MyExpr::BinaryOp {
				left,
				right,
				..
			} => {
				self.visit_expr_scoped(left, shadowed);
				self.visit_expr_scoped(right, shadowed);
			}
			MyExpr::FunctionCall {
				name,
				args,
				over,
				..
			} => {
				if self.skip_values_fn && name.eq_ignore_ascii_case("VALUES") {
					return;
				}
				let is_count_star = name.eq_ignore_ascii_case("COUNT")
					&& matches!(
						args.as_slice(),
						[MyExpr::ColumnRef(col)]
							if col.fields.len() == 1 && col.fields[0] == "*"
					);
				if !is_count_star {
					for a in args {
						self.visit_expr_scoped(a, shadowed);
					}
				}
				if let Some(w) = over {
					self.visit_window_spec(w, shadowed);
				}
			}
			MyExpr::Case {
				operand,
				branches,
				else_expr,
				..
			} => {
				if let Some(op) = operand {
					self.visit_expr_scoped(op, shadowed);
				}
				for b in branches {
					self.visit_expr_scoped(&b.when, shadowed);
					self.visit_expr_scoped(&b.then, shadowed);
				}
				if let Some(el) = else_expr {
					self.visit_expr_scoped(el, shadowed);
				}
			}
			MyExpr::InList {
				expr,
				list,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				for e in list {
					self.visit_expr_scoped(e, shadowed);
				}
			}
			MyExpr::Between {
				expr,
				low,
				high,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				self.visit_expr_scoped(low, shadowed);
				self.visit_expr_scoped(high, shadowed);
			}
			MyExpr::InSubquery {
				expr,
				subquery,
				..
			}
			| MyExpr::Quantified {
				expr,
				subquery,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				if !self.target_qualifiers.is_empty() {
					self.visit_subquery(subquery, shadowed);
				}
			}
			MyExpr::MatchAgainst {
				columns,
				query,
				..
			} => {
				for col in columns {
					if let Some(last) = col.fields.last() {
						if col.fields.len() == 1 {
							self.visit_column_name(last, shadowed);
						} else if self.target_qualifiers.is_empty()
							|| self.matches_target_qualifier(&col.fields, shadowed)
						{
							self.push_col(last);
						}
					}
				}
				self.visit_expr_scoped(query, shadowed);
			}
		}
	}
}

fn collect_mysql_exposed_qualifiers(tref: &TableRef, out: &mut HashSet<String>) {
	match tref {
		TableRef::Table {
			name,
			alias,
			..
		} => {
			if let Some(alias) = alias {
				out.insert(alias.to_ascii_lowercase());
			} else if let Some(last) = name.parts.last() {
				out.insert(last.to_ascii_lowercase());
			}
		}
		TableRef::Subquery {
			alias,
			..
		} => {
			out.insert(alias.to_ascii_lowercase());
		}
		TableRef::Join {
			left,
			right,
			..
		} => {
			collect_mysql_exposed_qualifiers(left, out);
			collect_mysql_exposed_qualifiers(right, out);
		}
	}
}

struct JoinedTableOccurrence {
	db: String,
	table: String,
	alias: Option<String>,
	using_columns: Vec<String>,
	natural_joined: bool,
}

fn collect_joined_base_tables(
	tref: &TableRef,
	ctes: &HashSet<String>,
	default_db: Option<&str>,
	out: &mut Vec<JoinedTableOccurrence>,
) {
	match tref {
		TableRef::Table {
			name,
			alias,
			..
		} => {
			if let Some((db, table)) = resolve_db_and_table(&name.parts, ctes, default_db) {
				out.push(JoinedTableOccurrence {
					db,
					table,
					alias: alias.clone(),
					using_columns: Vec::new(),
					natural_joined: false,
				});
			}
		}
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			let start = out.len();
			collect_joined_base_tables(left, ctes, default_db, out);
			collect_joined_base_tables(right, ctes, default_db, out);
			match condition {
				Some(JoinCondition::Using(cols)) => {
					for occ in &mut out[start..] {
						for col in cols {
							if !occ.using_columns.iter().any(|c| c.eq_ignore_ascii_case(col)) {
								occ.using_columns.push(col.clone());
							}
						}
					}
				}
				Some(JoinCondition::Natural) => {
					for occ in &mut out[start..] {
						occ.natural_joined = true;
					}
				}
				Some(JoinCondition::On(_)) | None => {}
			}
		}
		TableRef::Subquery {
			..
		} => {}
	}
}

fn visit_from_clauses_for_joined_table(tref: &TableRef, c: &mut ColumnCollector<'_>) {
	match tref {
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			visit_from_clauses_for_joined_table(left, c);
			visit_from_clauses_for_joined_table(right, c);
			if let Some(JoinCondition::On(expr)) = condition {
				c.visit_expr(expr);
			}
		}
		TableRef::Subquery {
			subquery,
			lateral: true,
			..
		} => {
			let empty = HashSet::new();
			c.visit_subquery(subquery, &empty);
		}
		TableRef::Table {
			..
		}
		| TableRef::Subquery {
			lateral: false,
			..
		} => {}
	}
}

/// Return true only when `expr` is a bare unqualified `ColumnRef` naming an explicit `SELECT`
/// output alias that is confirmed not to be a real input column of this closed table.
fn is_non_input_output_alias(expr: &MyExpr, non_input_aliases: &HashSet<String>) -> bool {
	let MyExpr::ColumnRef(col) = expr else {
		return false;
	};
	if col.fields.len() != 1 || col.fields[0] == "*" {
		return false;
	}
	non_input_aliases.contains(&col.fields[0].to_ascii_lowercase())
}

fn collect_non_input_output_aliases(
	select: &SelectStmt,
	known_target_columns: Option<&HashSet<String>>,
) -> HashSet<String> {
	let Some(known) = known_target_columns else {
		return HashSet::new();
	};
	select
		.projection
		.iter()
		.filter_map(|item| match item {
			SelectItem::Expr {
				alias: Some(a),
				..
			} => {
				let lc = a.to_ascii_lowercase();
				(lc != "id" && !known.contains(&lc)).then_some(lc)
			}
			SelectItem::Wildcard(_)
			| SelectItem::QualifiedWildcard(_, _)
			| SelectItem::Expr {
				alias: None,
				..
			} => None,
		})
		.collect()
}

fn visit_select_group_having_order(
	select: &SelectStmt,
	c: &mut ColumnCollector<'_>,
	known_target_columns: Option<&HashSet<String>>,
) {
	let non_input_aliases = collect_non_input_output_aliases(select, known_target_columns);
	for g in &select.group_by {
		if !is_non_input_output_alias(g, &non_input_aliases) {
			c.visit_expr(g);
		}
	}
	if let Some(h) = &select.having {
		c.non_input_having_aliases.clone_from(&non_input_aliases);
		c.visit_expr(h);
		c.non_input_having_aliases.clear();
	}
	for o in &select.order_by {
		if !is_non_input_output_alias(&o.expr, &non_input_aliases) {
			c.visit_expr(&o.expr);
		}
	}
	if let Some(lim) = &select.limit {
		c.visit_expr(&lim.count);
		if let Some(off) = &lim.offset {
			c.visit_expr(off);
		}
	}
}

/// What a column collector resolves the relations of nested queries against.
struct NestedScope<'a> {
	relation_columns: &'a TableColumns,
	/// Lowercased common table expression names in scope of the scanned statement.
	ctes: &'a HashSet<String>,
	default_db: Option<&'a str>,
}

impl<'a> NestedScope<'a> {
	/// The declared columns of `db`.`table` when they are known and closed.
	fn known_columns(&self, db: &str, table: &str) -> Option<&'a HashSet<String>> {
		self.relation_columns
			.get(&(db.to_owned(), table.to_ascii_lowercase()))
			.and_then(Option::as_ref)
	}
}

fn collect_joined_select_referenced_columns(
	select: &SelectStmt,
	from: &TableRef,
	db: &str,
	table: &str,
	alias: Option<&str>,
	using_columns: &[String],
	scope: &NestedScope<'_>,
) -> Option<Vec<String>> {
	let known_target_columns = scope.known_columns(db, table);
	let mut c = ColumnCollector::for_select(db, table, alias, true, known_target_columns)
		.with_relation_columns(scope.relation_columns, scope.ctes, scope.default_db);
	for col in using_columns {
		c.visit_unqualified_name(col);
	}
	visit_from_clauses_for_joined_table(from, &mut c);
	for item in &select.projection {
		match item {
			SelectItem::Wildcard(_) => return None,
			SelectItem::QualifiedWildcard(parts, _) => {
				if c.matches_qualified_wildcard(parts) {
					return None;
				}
			}
			SelectItem::Expr {
				expr,
				..
			} => c.visit_expr(expr),
		}
	}
	if let Some(cond) = &select.where_clause {
		c.visit_expr(cond);
	}
	for w in &select.window {
		let empty = HashSet::new();
		c.visit_window_spec(&w.spec, &empty);
	}
	visit_select_group_having_order(select, &mut c, known_target_columns);
	if c.has_wildcard {
		None
	} else {
		Some(c.columns)
	}
}

fn collect_select_referenced_columns(
	select: &SelectStmt,
	db: &str,
	table: &str,
	alias: Option<&str>,
	scope: &NestedScope<'_>,
) -> Option<Vec<String>> {
	let known_target_columns = scope.known_columns(db, table);
	let mut c = ColumnCollector::for_select(db, table, alias, false, known_target_columns)
		.with_relation_columns(scope.relation_columns, scope.ctes, scope.default_db);
	for item in &select.projection {
		match item {
			SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => return None,
			SelectItem::Expr {
				expr,
				..
			} => c.visit_expr(expr),
		}
	}
	if let Some(cond) = &select.where_clause {
		c.visit_expr(cond);
	}
	for w in &select.window {
		let empty = HashSet::new();
		c.visit_window_spec(&w.spec, &empty);
	}
	visit_select_group_having_order(select, &mut c, known_target_columns);
	if c.has_wildcard {
		None
	} else {
		Some(c.columns)
	}
}

/// Render live `SHOW GRANTS [FOR target]` SurrealQL expression from persisted table grants in
/// `catalog`.
pub(crate) fn render_show_grants_surql(
	target: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> String {
	let principal = catalog.current_principal();
	let db_name = catalog.current_database().unwrap_or("test");

	let (col_name, display_who, lookup_user, is_root_target) = match target {
		Some(raw) => {
			let trimmed = raw.trim();
			let user_part = trimmed
				.split('@')
				.next()
				.unwrap_or(trimmed)
				.trim()
				.trim_matches('\'')
				.trim_matches('"')
				.trim_matches('`')
				.to_ascii_lowercase();
			let is_root = user_part == "root"
				|| principal
					.as_ref()
					.is_some_and(|p| p.is_owner && p.user.eq_ignore_ascii_case(&user_part));
			(format!("Grants for {trimmed}"), trimmed.to_owned(), user_part, is_root)
		}
		None => {
			let user = principal.as_ref().map(|p| p.user.as_str()).unwrap_or("root");
			let is_root = principal.as_ref().is_none_or(|p| p.is_owner);
			let display = format!("'{user}'@'%'");
			("Grants for root@%".to_owned(), display, user.to_ascii_lowercase(), is_root)
		}
	};

	let mut rows = Vec::new();
	if is_root_target {
		rows.push(format!("GRANT ALL PRIVILEGES ON *.* TO {display_who} WITH GRANT OPTION"));
	} else {
		rows.push(format!("GRANT USAGE ON *.* TO {display_who}"));
	}

	let tables = catalog.constraint_tables();
	let mut table_grants: Vec<(String, Vec<String>)> = Vec::new();
	for tbl in &tables {
		let sec = catalog.table_security(None, &tbl.name).unwrap_or_else(|| tbl.security.clone());
		let mut items = Vec::new();
		for g in &sec.grants {
			if !g.grantee.eq_ignore_ascii_case(&lookup_user)
				&& !g.grantee.eq_ignore_ascii_case("public")
			{
				continue;
			}
			for p in &g.privileges {
				let label = if p.eq_ignore_ascii_case("ALL") {
					"ALL PRIVILEGES".to_owned()
				} else {
					p.to_ascii_uppercase()
				};
				if !items.contains(&label) {
					items.push(label);
				}
			}
			let mut by_priv: HashMap<String, Vec<String>> = HashMap::new();
			for cp in &g.column_privileges {
				if let Some((priv_k, col)) = cp.split_once(':') {
					by_priv.entry(priv_k.to_ascii_uppercase()).or_default().push(col.to_owned());
				}
			}
			let mut sorted_privs: Vec<(String, Vec<String>)> = by_priv.into_iter().collect();
			sorted_privs.sort_by(|a, b| a.0.cmp(&b.0));
			for (priv_k, mut cols) in sorted_privs {
				cols.sort();
				cols.dedup();
				let col_list = cols.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ");
				let entry = format!("{priv_k} ({col_list})");
				if !items.contains(&entry) {
					items.push(entry);
				}
			}
		}
		if !items.is_empty() {
			table_grants.push((tbl.name.clone(), items));
		}
	}
	table_grants.sort_by(|a, b| a.0.cmp(&b.0));
	for (table, items) in table_grants {
		rows.push(format!("GRANT {} ON `{db_name}`.`{table}` TO {display_who}", items.join(", ")));
	}

	let esc = |s: &str| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"));
	let col_lit = esc(&col_name);
	let rendered: Vec<String> =
		rows.iter().map(|r| format!("{{ {col_lit}: {} }}", esc(r))).collect();
	format!("RETURN [{}];", rendered.join(", "))
}
