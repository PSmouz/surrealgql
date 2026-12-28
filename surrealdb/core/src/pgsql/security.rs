//! PostgreSQL object ACL (`GRANT`/`REVOKE`) and Row-Level Security (RLS) enforcement.
//!
//! SECURITY:
//! - Security DDL (`GRANT`, `REVOKE`, `CREATE POLICY`, `DROP POLICY`, and `ALTER TABLE ...
//!   {ENABLE|DISABLE|FORCE|NO FORCE} ROW LEVEL SECURITY`) is restricted to table owners
//!   (`principal.is_owner`); non-owners fail closed with SQLSTATE `42501`.
//! - When `acl_enforced` is enabled on a table (after any `GRANT`/`REVOKE`), every non-owner
//!   `SELECT`, `INSERT`, `UPDATE`, `DELETE`, or `TRUNCATE` must satisfy table-level or column-level
//!   privileges, else fails closed with SQLSTATE `42501`.
//! - When `rls_enabled` is true and either `!principal.is_owner` or `rls_forced` is true:
//!   - Default-deny applies when zero permissive policies match (`WHERE false` / `WITH CHECK
//!     false`).
//!   - Matching `PERMISSIVE` policies are OR'd; matching `RESTRICTIVE` policies are AND'd.
//!   - `USING` predicates are injected into `SELECT` (wrapping joined/aliased tables as derived
//!     subqueries so outer joins like `LEFT JOIN` filter unauthorized rows before joining),
//!     `UPDATE`, and `DELETE`.
//!   - `WITH CHECK` predicates (falling back to `USING` when omitted) are enforced atomically after
//!     `INSERT` / `UPDATE` writes by throwing `new row violates row-level security policy for table
//!     "..."` (SQLSTATE `42501`) if any written row fails to evaluate strictly to `true`.

use std::collections::{HashMap, HashSet};

use surrealdb_expr::expr::field::{Fields, Selector};
use surrealdb_expr::expr::statements::foreach::ForeachStatement;
use surrealdb_expr::expr::statements::ifelse::IfelseStatement;
use surrealdb_expr::expr::statements::output::OutputStatement;
use surrealdb_expr::expr::statements::select::SelectStatement;
use surrealdb_expr::expr::statements::set::SetStatement;
use surrealdb_expr::expr::{
	BinaryOperator, Block, Expr as SurqlExpr, Function, FunctionCall, Idiom,
	Literal as SurqlLiteral, Output, Param, Part, PrefixOperator,
};
use surrealdb_pgsql::ast::expr::{
	ColumnRef, Expr as PgExpr, QualifiedName, WindowFrameBound, WindowSpec,
};
use surrealdb_pgsql::ast::literal::Literal as PgLiteral;
use surrealdb_pgsql::ast::op::BinaryOperator as PgBinaryOp;
use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, CopyDirection, CopyTarget, DeleteStmt, DistinctClause, DropObjectType,
	InsertStmt, JoinCondition, OnConflictAction, ResTarget, SelectStmt, Statement, TableAlias,
	TableRef, UpdateStmt, WithClause,
};
use surrealdb_pgsql::span::Span;
use surrealdb_sqlplan::catalog::metadata::is_temp_backing_table;
use surrealdb_sqlplan::{
	BinderCatalog, EmptyCatalog, RlsPlanCheck, SqlPrincipal, TableSecurityInfo, project_rls_output,
	rls_before_after_output, rls_unwrap_after_stmt,
};
use surrealdb_strand::Strand;
use surrealdb_types::{Error as TypesError, NotAllowedError};

/// Additional `UPDATE` RLS policies (`USING` on pre-update row, `WITH CHECK` on post-update row)
/// evaluated for rows that take the conflict-update branch of `INSERT ... ON CONFLICT DO UPDATE`.
#[derive(Debug, Clone)]
pub(crate) struct RlsConflictUpdateCheck {
	pub(crate) using_expr: PgExpr,
	pub(crate) check_expr: PgExpr,
}

/// Row-level security `WITH CHECK` predicate that must hold for every row written by a statement.
#[derive(Debug, Clone)]
pub(crate) struct RlsWriteCheck {
	pub(crate) table: String,
	pub(crate) relation: QualifiedName,
	pub(crate) check_expr: PgExpr,
	pub(crate) conflict_update: Option<RlsConflictUpdateCheck>,
}

/// The user tables whose declared columns the column-grant checks of `stmts` need, for the caller
/// to load from the catalog. Empty unless some table the statements read has SQL ACL enforcement
/// active for a non-owner lacking table-level `SELECT`; then it holds those tables, whose columns
/// distinguish target/per-relation column reads and non-input `GROUP BY`/`ORDER BY` output
/// aliases, and every other user table the statements name, whose columns decide whether an
/// unqualified name in a nested query binds to that query or reaches an enclosing one.
pub(crate) fn acl_joined_write_targets(
	stmts: &[Statement],
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	active_db: Option<&str>,
) -> Vec<String> {
	if principal.is_owner || security_map.is_empty() {
		return Vec::new();
	}
	let mut out = ColumnTables::default();
	let empty_ctes = HashSet::new();
	for stmt in stmts {
		collect_acl_joined_tables_in_stmt(
			stmt,
			principal,
			security_map,
			&empty_ctes,
			active_db,
			&mut out,
		);
	}
	// If any table in this database has both SQL ACL enforcement and active RLS policies, also
	// scan applicable policy expressions so tables referenced inside policy subqueries have their
	// closed declared columns preloaded when lacking table-level `SELECT`.
	if security_map.values().any(|sec| sec.acl_enforced) {
		for sec in security_map.values() {
			if !rls_applies(sec, principal) {
				continue;
			}
			for policy in &sec.policies {
				if !policy.roles.is_empty()
					&& !policy.roles.iter().any(|r| principal.matches_role(r))
				{
					continue;
				}
				for raw in [policy.using_expr.as_deref(), policy.check_expr.as_deref()]
					.into_iter()
					.flatten()
				{
					if let Ok(expr) = surrealdb_pgsql::parse_expr(raw) {
						collect_acl_joined_tables_in_expr(
							&expr,
							principal,
							security_map,
							&empty_ctes,
							active_db,
							&mut out,
						);
					}
				}
			}
		}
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

/// The tables [`acl_joined_write_targets`] gathers.
#[derive(Default)]
struct ColumnTables {
	/// Tables read under an enforced ACL by a principal without table-level `SELECT`.
	granted: Vec<String>,
	/// Every other user table named.
	others: Vec<String>,
}

fn maybe_add_acl_column_table(
	relation: &QualifiedName,
	ctes: &HashSet<String>,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) {
	let Some(table) = resolve_user_table(&relation.parts, ctes, active_db) else {
		return;
	};
	let granted = security_map.get(&table).is_some_and(|sec| {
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
	if !list.contains(&table) {
		list.push(table);
	}
}

fn collect_acl_joined_tables_in_stmt(
	stmt: &Statement,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) {
	match stmt {
		Statement::Explain(explain) => collect_acl_joined_tables_in_stmt(
			&explain.statement,
			principal,
			security_map,
			outer_ctes,
			active_db,
			out,
		),
		Statement::Select(select) => {
			collect_acl_joined_tables_in_select(
				select,
				principal,
				security_map,
				outer_ctes,
				active_db,
				out,
			);
		}
		Statement::Insert(insert) => {
			let ctes = collect_acl_joined_tables_in_with(
				&insert.with,
				principal,
				security_map,
				outer_ctes,
				active_db,
				out,
			);
			maybe_add_acl_column_table(
				&insert.relation,
				&HashSet::new(),
				principal,
				security_map,
				active_db,
				out,
			);
			if let Some(values) = &insert.values {
				for row in values {
					for expr in row {
						collect_acl_joined_tables_in_expr(
							expr,
							principal,
							security_map,
							&ctes,
							active_db,
							out,
						);
					}
				}
			}
			if let Some(query) = &insert.query {
				collect_acl_joined_tables_in_select(
					query,
					principal,
					security_map,
					&ctes,
					active_db,
					out,
				);
			}
			if let Some(conflict) = &insert.on_conflict {
				if let Some(cond) = &conflict.target_where {
					collect_acl_joined_tables_in_expr(
						cond,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
				if let OnConflictAction::DoUpdate(sets) = &conflict.action {
					for s in sets {
						collect_acl_joined_tables_in_expr(
							&s.value,
							principal,
							security_map,
							&ctes,
							active_db,
							out,
						);
					}
				}
				if let Some(cond) = &conflict.where_clause {
					collect_acl_joined_tables_in_expr(
						cond,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
			}
			if let Some(ret) = &insert.returning {
				for t in ret {
					collect_acl_joined_tables_in_expr(
						&t.expr,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
			}
		}
		Statement::Update(update) => {
			let ctes = collect_acl_joined_tables_in_with(
				&update.with,
				principal,
				security_map,
				outer_ctes,
				active_db,
				out,
			);
			maybe_add_acl_column_table(
				&update.relation,
				&HashSet::new(),
				principal,
				security_map,
				active_db,
				out,
			);
			if let Some(from) = &update.from {
				for tref in from {
					collect_acl_joined_tables_in_tref(
						tref,
						false,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
			}
			for assign in &update.assignments {
				collect_acl_joined_tables_in_expr(
					&assign.value,
					principal,
					security_map,
					&ctes,
					active_db,
					out,
				);
			}
			if let Some(cond) = &update.where_clause {
				collect_acl_joined_tables_in_expr(
					cond,
					principal,
					security_map,
					&ctes,
					active_db,
					out,
				);
			}
			if let Some(ret) = &update.returning {
				for t in ret {
					collect_acl_joined_tables_in_expr(
						&t.expr,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
			}
		}
		Statement::Delete(delete) => {
			let ctes = collect_acl_joined_tables_in_with(
				&delete.with,
				principal,
				security_map,
				outer_ctes,
				active_db,
				out,
			);
			maybe_add_acl_column_table(
				&delete.relation,
				&HashSet::new(),
				principal,
				security_map,
				active_db,
				out,
			);
			if let Some(using) = &delete.using {
				for tref in using {
					collect_acl_joined_tables_in_tref(
						tref,
						false,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
			}
			if let Some(cond) = &delete.where_clause {
				collect_acl_joined_tables_in_expr(
					cond,
					principal,
					security_map,
					&ctes,
					active_db,
					out,
				);
			}
			if let Some(ret) = &delete.returning {
				for t in ret {
					collect_acl_joined_tables_in_expr(
						&t.expr,
						principal,
						security_map,
						&ctes,
						active_db,
						out,
					);
				}
			}
		}
		Statement::CreateTableAs(ctas) => {
			collect_acl_joined_tables_in_select(
				&ctas.query,
				principal,
				security_map,
				outer_ctes,
				active_db,
				out,
			);
		}
		Statement::CreateView(view) => {
			collect_acl_joined_tables_in_select(
				&view.query,
				principal,
				security_map,
				outer_ctes,
				active_db,
				out,
			);
		}
		Statement::Copy(copy) => {
			if let CopyTarget::Query(q) = &copy.target {
				collect_acl_joined_tables_in_select(
					q,
					principal,
					security_map,
					outer_ctes,
					active_db,
					out,
				);
			}
		}
		Statement::Prepare(prep) => collect_acl_joined_tables_in_stmt(
			&prep.statement,
			principal,
			security_map,
			outer_ctes,
			active_db,
			out,
		),
		Statement::Execute(exec) => {
			for param in &exec.params {
				collect_acl_joined_tables_in_expr(
					param,
					principal,
					security_map,
					outer_ctes,
					active_db,
					out,
				);
			}
		}
		Statement::Grant(_)
		| Statement::Revoke(_)
		| Statement::CreatePolicy(_)
		| Statement::AlterPolicy(_)
		| Statement::DropPolicy(_)
		| Statement::CreateRole(_)
		| Statement::AlterRole(_)
		| Statement::DropRole(_)
		| Statement::Do(_)
		| Statement::AlterIndex(_)
		| Statement::AlterTable(_)
		| Statement::Truncate(_)
		| Statement::CreateTable(_)
		| Statement::CreateIndex(_)
		| Statement::RefreshMaterializedView(_)
		| Statement::CreateSchema(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateType(_)
		| Statement::AlterType(_)
		| Statement::CreateDomain(_)
		| Statement::AlterDomain(_)
		| Statement::CreateSequence(_)
		| Statement::AlterSequence(_)
		| Statement::CreateCompositeType(_)
		| Statement::CreateExtension(_)
		| Statement::Drop(_)
		| Statement::CommentOn(_)
		| Statement::Transaction(_)
		| Statement::Set(_)
		| Statement::Show(_)
		| Statement::Reset(_)
		| Statement::Discard(_)
		| Statement::Deallocate(_)
		| Statement::CreatePropertyGraph(_)
		| Statement::DropPropertyGraph(_)
		| Statement::Unsupported(_)
		| Statement::Empty => {}
	}
}

fn collect_acl_joined_tables_in_with(
	with: &Option<WithClause>,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) -> HashSet<String> {
	let mut ctes = outer_ctes.clone();
	if let Some(w) = with {
		for cte in &w.ctes {
			let mut body_ctes = ctes.clone();
			if w.recursive {
				body_ctes.insert(cte.name.clone());
			}
			collect_acl_joined_tables_in_stmt(
				&cte.query,
				principal,
				security_map,
				&body_ctes,
				active_db,
				out,
			);
			ctes.insert(cte.name.clone());
		}
	}
	ctes
}

fn collect_acl_joined_tables_in_select(
	select: &SelectStmt,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) {
	let ctes = collect_acl_joined_tables_in_with(
		&select.with,
		principal,
		security_map,
		outer_ctes,
		active_db,
		out,
	);
	if let Some(group) = &select.group {
		collect_acl_joined_tables_in_select(group, principal, security_map, &ctes, active_db, out);
	}
	for tref in &select.from {
		collect_acl_joined_tables_in_tref(
			tref,
			true,
			principal,
			security_map,
			&ctes,
			active_db,
			out,
		);
	}
	if let Some(DistinctClause::On(exprs)) = &select.distinct {
		for e in exprs {
			collect_acl_joined_tables_in_expr(e, principal, security_map, &ctes, active_db, out);
		}
	}
	for t in &select.targets {
		collect_acl_joined_tables_in_expr(&t.expr, principal, security_map, &ctes, active_db, out);
	}
	if let Some(cond) = &select.where_clause {
		collect_acl_joined_tables_in_expr(cond, principal, security_map, &ctes, active_db, out);
	}
	for g in &select.group_by {
		collect_acl_joined_tables_in_expr(g, principal, security_map, &ctes, active_db, out);
	}
	if let Some(h) = &select.having {
		collect_acl_joined_tables_in_expr(h, principal, security_map, &ctes, active_db, out);
	}
	for w in &select.window {
		collect_acl_joined_tables_in_window_spec(
			&w.spec,
			principal,
			security_map,
			&ctes,
			active_db,
			out,
		);
	}
	for o in &select.order_by {
		collect_acl_joined_tables_in_expr(&o.expr, principal, security_map, &ctes, active_db, out);
	}
	if let Some(lim) = &select.limit {
		collect_acl_joined_tables_in_expr(lim, principal, security_map, &ctes, active_db, out);
	}
	if let Some(off) = &select.offset {
		collect_acl_joined_tables_in_expr(off, principal, security_map, &ctes, active_db, out);
	}
	if let Some(set_op) = &select.set_op {
		collect_acl_joined_tables_in_select(
			&set_op.right,
			principal,
			security_map,
			&ctes,
			active_db,
			out,
		);
	}
}

fn collect_acl_joined_tables_in_tref(
	tref: &TableRef,
	collect_tables: bool,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) {
	match tref {
		TableRef::Table {
			name,
			..
		} => {
			if collect_tables {
				maybe_add_acl_column_table(name, ctes, principal, security_map, active_db, out);
			}
		}
		TableRef::Subquery {
			query,
			..
		} => collect_acl_joined_tables_in_select(
			query,
			principal,
			security_map,
			ctes,
			active_db,
			out,
		),
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			collect_acl_joined_tables_in_tref(
				left,
				collect_tables,
				principal,
				security_map,
				ctes,
				active_db,
				out,
			);
			collect_acl_joined_tables_in_tref(
				right,
				collect_tables,
				principal,
				security_map,
				ctes,
				active_db,
				out,
			);
			if let Some(JoinCondition::On(expr)) = condition {
				collect_acl_joined_tables_in_expr(
					expr,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
			}
		}
		TableRef::Function {
			function,
			..
		} => collect_acl_joined_tables_in_expr(
			function,
			principal,
			security_map,
			ctes,
			active_db,
			out,
		),
		TableRef::JsonTable(jt) => {
			collect_acl_joined_tables_in_expr(
				&jt.context_item,
				principal,
				security_map,
				ctes,
				active_db,
				out,
			);
		}
		TableRef::GraphTable {
			..
		} => {}
	}
}

fn collect_acl_joined_tables_in_window_spec(
	spec: &WindowSpec,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) {
	for p in &spec.partition_by {
		collect_acl_joined_tables_in_expr(p, principal, security_map, ctes, active_db, out);
	}
	for o in &spec.order_by {
		collect_acl_joined_tables_in_expr(&o.expr, principal, security_map, ctes, active_db, out);
	}
	if let Some(frame) = &spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &frame.start {
			collect_acl_joined_tables_in_expr(e, principal, security_map, ctes, active_db, out);
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) = &frame.end {
			collect_acl_joined_tables_in_expr(e, principal, security_map, ctes, active_db, out);
		}
	}
}

fn collect_acl_joined_tables_in_expr(
	expr: &PgExpr,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut ColumnTables,
) {
	match expr {
		PgExpr::Subquery {
			subquery,
			..
		}
		| PgExpr::Exists {
			subquery,
			..
		}
		| PgExpr::ArraySubquery {
			subquery,
			..
		} => collect_acl_joined_tables_in_select(
			subquery,
			principal,
			security_map,
			ctes,
			active_db,
			out,
		),
		PgExpr::InSubquery {
			expr,
			subquery,
			..
		}
		| PgExpr::Quantified {
			expr,
			subquery,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_select(
				subquery,
				principal,
				security_map,
				ctes,
				active_db,
				out,
			);
		}
		PgExpr::UnaryOp {
			expr,
			..
		}
		| PgExpr::TypeCast {
			expr,
			..
		}
		| PgExpr::IsNull {
			expr,
			..
		}
		| PgExpr::IsTrue {
			expr,
			..
		}
		| PgExpr::IsFalse {
			expr,
			..
		}
		| PgExpr::IsUnknown {
			expr,
			..
		}
		| PgExpr::Collate {
			expr,
			..
		}
		| PgExpr::Grouping {
			expr,
			..
		}
		| PgExpr::FieldSelect {
			expr,
			..
		}
		| PgExpr::IsBound {
			expr,
			..
		} => collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out),
		PgExpr::BinaryOp {
			left,
			right,
			..
		}
		| PgExpr::IsDistinctFrom {
			left,
			right,
			..
		} => {
			collect_acl_joined_tables_in_expr(left, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_expr(right, principal, security_map, ctes, active_db, out);
		}
		PgExpr::FunctionCall {
			args,
			order_by,
			filter,
			over,
			..
		} => {
			for a in args {
				collect_acl_joined_tables_in_expr(a, principal, security_map, ctes, active_db, out);
			}
			for o in order_by {
				collect_acl_joined_tables_in_expr(
					&o.expr,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
			}
			if let Some(f) = filter {
				collect_acl_joined_tables_in_expr(f, principal, security_map, ctes, active_db, out);
			}
			if let Some(w) = over {
				collect_acl_joined_tables_in_window_spec(
					w,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
			}
		}
		PgExpr::Subscript {
			expr,
			index,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_expr(index, principal, security_map, ctes, active_db, out);
		}
		PgExpr::Slice {
			expr,
			lower,
			upper,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			if let Some(l) = lower {
				collect_acl_joined_tables_in_expr(l, principal, security_map, ctes, active_db, out);
			}
			if let Some(u) = upper {
				collect_acl_joined_tables_in_expr(u, principal, security_map, ctes, active_db, out);
			}
		}
		PgExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_expr(low, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_expr(high, principal, security_map, ctes, active_db, out);
		}
		PgExpr::InList {
			expr,
			list,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			for e in list {
				collect_acl_joined_tables_in_expr(e, principal, security_map, ctes, active_db, out);
			}
		}
		PgExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				collect_acl_joined_tables_in_expr(
					op,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
			}
			for b in branches {
				collect_acl_joined_tables_in_expr(
					&b.when,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
				collect_acl_joined_tables_in_expr(
					&b.then,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
			}
			if let Some(el) = else_expr {
				collect_acl_joined_tables_in_expr(
					el,
					principal,
					security_map,
					ctes,
					active_db,
					out,
				);
			}
		}
		PgExpr::AtTimeZone {
			expr,
			zone,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_expr(zone, principal, security_map, ctes, active_db, out);
		}
		PgExpr::ArrayConstructor {
			elements,
			..
		}
		| PgExpr::JsonArray {
			elements,
			..
		} => {
			for e in elements {
				collect_acl_joined_tables_in_expr(e, principal, security_map, ctes, active_db, out);
			}
		}
		PgExpr::Row {
			fields,
			..
		} => {
			for f in fields {
				collect_acl_joined_tables_in_expr(f, principal, security_map, ctes, active_db, out);
			}
		}
		PgExpr::JsonObject {
			fields,
			..
		} => {
			for (k, v) in fields {
				collect_acl_joined_tables_in_expr(k, principal, security_map, ctes, active_db, out);
				collect_acl_joined_tables_in_expr(v, principal, security_map, ctes, active_db, out);
			}
		}
		PgExpr::JsonExists {
			context,
			..
		}
		| PgExpr::JsonValue {
			context,
			..
		}
		| PgExpr::JsonQuery {
			context,
			..
		} => collect_acl_joined_tables_in_expr(
			context,
			principal,
			security_map,
			ctes,
			active_db,
			out,
		),
		PgExpr::QuantifiedArray {
			expr,
			array,
			..
		} => {
			collect_acl_joined_tables_in_expr(expr, principal, security_map, ctes, active_db, out);
			collect_acl_joined_tables_in_expr(array, principal, security_map, ctes, active_db, out);
		}
		PgExpr::Literal {
			..
		}
		| PgExpr::ColumnRef(_)
		| PgExpr::Param {
			..
		} => {}
	}
}

/// Enforce PostgreSQL object ACLs and inject RLS `USING` filters onto `stmts`, returning one
/// optional [`RlsWriteCheck`] per statement for `INSERT` / `UPDATE` `WITH CHECK` enforcement.
pub(crate) fn enforce_pgsql_security(
	stmts: &mut [Statement],
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
) -> Result<Vec<Option<RlsWriteCheck>>, TypesError> {
	let mut checks = Vec::with_capacity(stmts.len());
	let empty_ctes = HashSet::new();
	let empty_policy_tables = HashSet::new();
	for stmt in stmts {
		let check = enforce_statement(
			stmt,
			principal,
			security_map,
			&empty_ctes,
			active_db,
			target_columns,
			&empty_policy_tables,
		)?;
		checks.push(check);
	}
	Ok(checks)
}

fn require_owner(principal: &SqlPrincipal, action: &str, table: &str) -> Result<(), TypesError> {
	if !principal.is_owner {
		return Err(TypesError::not_allowed(
			format!("permission denied: must be owner of table \"{table}\" to {action}"),
			None::<NotAllowedError>,
		));
	}
	Ok(())
}

fn resolve_user_table(
	parts: &[String],
	ctes: &HashSet<String>,
	active_db: Option<&str>,
) -> Option<String> {
	if parts.len() == 1 && ctes.contains(&parts[0]) {
		return None;
	}
	let mut cat = surrealdb_sqlplan::MemoryCatalog::new();
	cat.set_database(active_db.map(str::to_owned));
	let (schema, table) = surrealdb_sqlplan::resolve_pgsql_table_name(parts, Some(&cat)).ok()?;
	if EmptyCatalog.get_table(schema.as_deref(), &table).is_some() {
		return None;
	}
	if is_temp_backing_table(&table) {
		return None;
	}
	Some(table)
}

fn sql_security_active(security_map: &HashMap<String, TableSecurityInfo>) -> bool {
	security_map.values().any(|sec| sec.acl_enforced || sec.rls_enabled)
}

fn check_privilege(
	table: &str,
	priv_name: &str,
	columns: Option<&[String]>,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
) -> Result<(), TypesError> {
	let Some(sec) = security_map.get(table) else {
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
					format!("permission denied for column \"{col}\" of relation \"{table}\""),
					None::<NotAllowedError>,
				));
			}
		}
		return Ok(());
	}
	Err(TypesError::not_allowed(
		format!("permission denied for table \"{table}\""),
		None::<NotAllowedError>,
	))
}

/// The base tables of `from` whose ACL a locking clause is checked against, each with the name the
/// statement exposes it under (see [`collect_exposed_tables`]).
fn collect_lockable_tables(
	from: &[TableRef],
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut Vec<(String, String)>,
) {
	collect_exposed_tables(from, None, &|parts| resolve_user_table(parts, ctes, active_db), out);
}

/// The stored tables the locking clauses of `select` can lock, each as `(exposed, table)`: the
/// name an `OF` list names it by (see [`collect_exposed_tables`]) and the stored table its rows
/// are read from. A common table expression of `select` locks no stored table, so it is left
/// out.
pub(crate) fn locking_targets(
	select: &SelectStmt,
	active_db: Option<&str>,
) -> Vec<(String, String)> {
	let ctes: HashSet<&str> =
		select.with.iter().flat_map(|with| with.ctes.iter().map(|cte| cte.name.as_str())).collect();
	let mut catalog = surrealdb_sqlplan::MemoryCatalog::new();
	catalog.set_database(active_db.map(str::to_owned));
	let resolve = |parts: &[String]| {
		if parts.len() == 1 && ctes.contains(parts[0].as_str()) {
			return None;
		}
		surrealdb_sqlplan::resolve_pgsql_table_name(parts, Some(&catalog)).ok().map(|(_, t)| t)
	};
	let mut out = Vec::new();
	collect_exposed_tables(&select.from, None, &resolve, &mut out);
	out
}

/// The base tables of `from`, each with the name the statement exposes it under, which is the name
/// an `OF` list of a locking clause must use: a table by its alias, or by its own unqualified name
/// when it has none, and every table read by a subquery by the subquery's alias. `resolve` gives
/// the stored table a `FROM` name reads, or `None` for a name that reads none.
fn collect_exposed_tables(
	from: &[TableRef],
	exposed_as: Option<&str>,
	resolve: &dyn Fn(&[String]) -> Option<String>,
	out: &mut Vec<(String, String)>,
) {
	for tref in from {
		match tref {
			TableRef::Table {
				name,
				alias,
				..
			} => {
				if let Some(table) = resolve(&name.parts) {
					let exposed = exposed_as
						.map(str::to_owned)
						.or_else(|| alias.as_ref().map(|a| a.name.clone()))
						.or_else(|| name.parts.last().cloned())
						.unwrap_or_else(|| table.clone());
					out.push((exposed, table));
				}
			}
			TableRef::Subquery {
				query,
				alias,
				..
			} => collect_exposed_tables(
				&query.from,
				Some(exposed_as.unwrap_or(&alias.name)),
				resolve,
				out,
			),
			TableRef::Join {
				left,
				right,
				..
			} => {
				collect_exposed_tables(std::slice::from_ref(left), exposed_as, resolve, out);
				collect_exposed_tables(std::slice::from_ref(right), exposed_as, resolve, out);
			}
			TableRef::Function {
				..
			}
			| TableRef::GraphTable {
				..
			}
			| TableRef::JsonTable(_) => {}
		}
	}
}

/// A locking clause (`FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE`, `FOR KEY SHARE`) needs the
/// `UPDATE` privilege on at least one column of each table it locks, as PostgreSQL requires: a
/// lock held on a row blocks the writes of other sessions, which a principal that may only read
/// the row must not be able to do. The tables are those the `OF` lists name, or every table of the
/// `FROM` clause.
///
/// A viewer may not update whatever it is granted, so it may not lock; any other principal needs,
/// on a table whose ACL is enforced, the table-level `UPDATE` grant or an `UPDATE` grant on one of
/// its columns.
fn check_locking_privileges(
	select: &SelectStmt,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
) -> Result<(), TypesError> {
	if select.locking.is_empty() || principal.is_owner {
		return Ok(());
	}
	let mut tables = Vec::new();
	collect_lockable_tables(&select.from, ctes, active_db, &mut tables);
	let named: Option<HashSet<&str>> =
		select.locking.iter().all(|clause| !clause.tables.is_empty()).then(|| {
			select
				.locking
				.iter()
				.flat_map(|clause| clause.tables.iter().filter_map(|qn| qn.parts.last()))
				.map(String::as_str)
				.collect()
		});
	for (exposed, table) in &tables {
		if named.as_ref().is_some_and(|named| !named.contains(exposed.as_str())) {
			continue;
		}
		if principal.auth_enabled && principal.is_viewer && !principal.is_editor {
			return Err(TypesError::not_allowed(
				format!("permission denied for table \"{table}\""),
				None::<NotAllowedError>,
			));
		}
		if !holds_update_on_some_column(table, principal, security_map) {
			return Err(TypesError::not_allowed(
				format!("permission denied for table \"{table}\""),
				None::<NotAllowedError>,
			));
		}
	}
	Ok(())
}

/// Whether `principal` may update at least one column of `table`: through a table-level `UPDATE`
/// grant, or a column-level `UPDATE` or `ALL` grant held by the principal or by `PUBLIC`. A table
/// without security metadata, or whose ACL is not enforced, falls back to the same rules as
/// `check_privilege`.
fn holds_update_on_some_column(
	table: &str,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
) -> bool {
	let Some(sec) = security_map.get(table) else {
		return true;
	};
	if !sec.acl_enforced || principal.is_owner {
		return true;
	}
	if sec.user_has_table_privilege(
		&principal.user,
		false,
		principal.is_editor,
		principal.is_viewer,
		"UPDATE",
	) {
		return true;
	}
	sec.grants.iter().any(|grant| {
		(grant.grantee.eq_ignore_ascii_case("public")
			|| grant.grantee.eq_ignore_ascii_case(&principal.user))
			&& grant.column_privileges.iter().any(|cp| {
				cp.split_once(':').is_some_and(|(privilege, _)| {
					privilege.eq_ignore_ascii_case("UPDATE")
						|| privilege.eq_ignore_ascii_case("ALL")
				})
			})
	})
}

fn rls_applies(sec: &TableSecurityInfo, principal: &SqlPrincipal) -> bool {
	sec.rls_enabled && (!principal.is_owner || sec.rls_forced)
}

/// Build the combined RLS predicate for `(table, command, is_with_check)` and enforce ACL and
/// nested RLS policies on any subqueries embedded within the policy expressions.
///
/// SECURITY:
/// - Fails closed (`WHERE false` / `WITH CHECK false`) when RLS is active and zero permissive
///   policies apply.
/// - Fails closed with an error if any stored policy expression fails to parse or forms a policy
///   recursion cycle (`42P17`).
/// - Policy expressions are enforced with empty CTE scope so caller-defined CTEs cannot shadow
///   tables referenced inside a stored policy.
#[expect(
	clippy::too_many_arguments,
	reason = "RLS predicate construction and recursive subquery security enforcement"
)]
fn build_rls_predicate(
	table: &str,
	command: &str,
	is_with_check: bool,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<Option<PgExpr>, TypesError> {
	let Some(sec) = security_map.get(table) else {
		return Ok(None);
	};
	if !rls_applies(sec, principal) {
		return Ok(None);
	}
	if active_policy_tables.contains(table) {
		return Err(TypesError::validation(
			format!("infinite recursion detected in policy for relation \"{table}\""),
			None,
		));
	}
	let mut next_active = active_policy_tables.clone();
	next_active.insert(table.to_owned());
	let empty_ctes = HashSet::new();
	let mut permissive = Vec::new();
	let mut restrictive = Vec::new();
	for policy in &sec.policies {
		if !policy.command.eq_ignore_ascii_case("ALL")
			&& !policy.command.eq_ignore_ascii_case(command)
		{
			continue;
		}
		if !policy.roles.is_empty() && !policy.roles.iter().any(|r| principal.matches_role(r)) {
			continue;
		}
		let raw_expr = if is_with_check {
			policy.check_expr.as_deref().or(policy.using_expr.as_deref()).unwrap_or("true")
		} else {
			// In PostgreSQL, an omitted USING expression on an applicable policy (e.g.
			// `FOR ALL WITH CHECK (...)` or `FOR UPDATE WITH CHECK (...)`) defaults to `true`.
			// `FOR INSERT` policies are already filtered out above when `command != "INSERT"`.
			policy.using_expr.as_deref().unwrap_or("true")
		};
		let mut parsed = surrealdb_pgsql::parse_expr(raw_expr).map_err(|err| {
			TypesError::internal(format!(
				"invalid row-level security policy \"{}\" on table \"{table}\": {err}",
				policy.name
			))
		})?;
		enforce_expr(
			&mut parsed,
			principal,
			security_map,
			&empty_ctes,
			active_db,
			target_columns,
			&next_active,
		)?;
		// Schema-qualify unqualified base user tables inside the policy expression (`public.<t>`)
		// so outer caller-defined CTEs (`WITH memberships AS (...)`) cannot shadow real tables
		// referenced by the stored policy.
		qualify_policy_expr_tables(&mut parsed, &empty_ctes, active_db);
		if policy.permissive {
			permissive.push(parsed);
		} else {
			restrictive.push(parsed);
		}
	}
	let span = Span::default();
	let mut combined = if let Some(mut iter) = Some(permissive.into_iter()) {
		match iter.next() {
			None => PgExpr::Literal {
				lit: PgLiteral::Boolean(false),
				span,
			},
			Some(first) => iter.fold(wrap_group(first), |acc, next| PgExpr::BinaryOp {
				left: Box::new(acc),
				op: PgBinaryOp::Or,
				right: Box::new(wrap_group(next)),
				span,
			}),
		}
	} else {
		PgExpr::Literal {
			lit: PgLiteral::Boolean(false),
			span,
		}
	};
	for res in restrictive {
		combined = PgExpr::BinaryOp {
			left: Box::new(wrap_group(combined)),
			op: PgBinaryOp::And,
			right: Box::new(wrap_group(res)),
			span,
		};
	}
	Ok(Some(combined))
}

fn wrap_group(expr: PgExpr) -> PgExpr {
	PgExpr::Grouping {
		expr: Box::new(expr),
		span: Span::default(),
	}
}

fn merge_where(where_clause: &mut Option<PgExpr>, pred: PgExpr) {
	let span = Span::default();
	*where_clause = match where_clause.take() {
		Some(existing) => Some(PgExpr::BinaryOp {
			left: Box::new(wrap_group(existing)),
			op: PgBinaryOp::And,
			right: Box::new(wrap_group(pred)),
			span,
		}),
		None => Some(pred),
	};
}

fn enforce_statement(
	stmt: &mut Statement,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<Option<RlsWriteCheck>, TypesError> {
	match stmt {
		Statement::Grant(grant) => {
			for tbl in &grant.tables {
				let name = tbl.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "grant privileges", name)?;
			}
			Ok(None)
		}
		Statement::Revoke(revoke) => {
			for tbl in &revoke.tables {
				let name = tbl.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "revoke privileges", name)?;
			}
			Ok(None)
		}
		Statement::CreatePolicy(policy) => {
			let name = policy.table.parts.last().map(String::as_str).unwrap_or("");
			require_owner(principal, "create policy", name)?;
			Ok(None)
		}
		Statement::AlterPolicy(policy) => {
			let name = policy.table.parts.last().map(String::as_str).unwrap_or("");
			require_owner(principal, "alter policy", name)?;
			Ok(None)
		}
		Statement::DropPolicy(policy) => {
			let name = policy.table.parts.last().map(String::as_str).unwrap_or("");
			require_owner(principal, "drop policy", name)?;
			Ok(None)
		}
		Statement::CreateRole(_) | Statement::AlterRole(_) | Statement::DropRole(_) => {
			require_owner(principal, "manage roles", "roles")?;
			Ok(None)
		}
		Statement::Do(_) => {
			require_owner(principal, "execute DO block", "do")?;
			Ok(None)
		}
		Statement::AlterIndex(idx) => {
			let name = idx.name.parts.last().map(String::as_str).unwrap_or("");
			require_owner(principal, "alter index", name)?;
			Ok(None)
		}
		Statement::AlterTable(alter) => {
			let is_temp = alter.name.parts.last().is_some_and(|n| is_temp_backing_table(n));
			let has_rls = alter.actions.iter().any(|action| {
				matches!(
					action,
					AlterTableAction::EnableRowLevelSecurity
						| AlterTableAction::DisableRowLevelSecurity
						| AlterTableAction::ForceRowLevelSecurity
						| AlterTableAction::NoForceRowLevelSecurity
				)
			});
			let name = alter.name.parts.last().map(String::as_str).unwrap_or("");
			if has_rls {
				require_owner(principal, "alter row-level security", name)?;
			} else if !is_temp && sql_security_active(security_map) {
				require_owner(principal, "alter table", name)?;
			}
			Ok(None)
		}
		Statement::Select(select) => {
			enforce_select(
				select,
				principal,
				security_map,
				outer_ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			Ok(None)
		}
		Statement::Insert(insert) => enforce_insert(
			insert,
			principal,
			security_map,
			outer_ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		Statement::Update(update) => enforce_update(
			update,
			principal,
			security_map,
			outer_ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		Statement::Delete(delete) => {
			enforce_delete(
				delete,
				principal,
				security_map,
				outer_ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			Ok(None)
		}
		Statement::Truncate(truncate) => {
			for tbl in &truncate.tables {
				if let Some(table) = resolve_user_table(&tbl.parts, outer_ctes, active_db) {
					check_privilege(&table, "TRUNCATE", None, principal, security_map)?;
				}
			}
			Ok(None)
		}
		Statement::CreateTable(create) => {
			let is_temp = create.temporary
				|| create.name.parts.last().is_some_and(|n| is_temp_backing_table(n));
			if !is_temp && sql_security_active(security_map) {
				let name = create.name.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "create table", name)?;
			}
			Ok(None)
		}
		Statement::CreateTableAs(ctas) => {
			let is_temp =
				ctas.temporary || ctas.name.parts.last().is_some_and(|n| is_temp_backing_table(n));
			if !is_temp && sql_security_active(security_map) {
				let name = ctas.name.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "create table", name)?;
			}
			enforce_select(
				&mut ctas.query,
				principal,
				security_map,
				outer_ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			Ok(None)
		}
		Statement::CreateView(view) => {
			if sql_security_active(security_map) {
				let name = view.name.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "create view", name)?;
			}
			enforce_select(
				&mut view.query,
				principal,
				security_map,
				outer_ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			Ok(None)
		}
		Statement::CreateIndex(idx) => {
			if !idx.table.parts.last().is_some_and(|n| is_temp_backing_table(n))
				&& sql_security_active(security_map)
			{
				let name = idx.table.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "create index", name)?;
			}
			Ok(None)
		}
		Statement::Drop(drop) => {
			let all_temp_tables = drop.object_type == DropObjectType::Table
				&& !drop.names.is_empty()
				&& drop
					.names
					.iter()
					.all(|n| n.parts.last().is_some_and(|p| is_temp_backing_table(p)));
			if !all_temp_tables && sql_security_active(security_map) {
				let name = drop
					.names
					.first()
					.and_then(|n| n.parts.last())
					.map(String::as_str)
					.unwrap_or("object");
				require_owner(principal, "drop object", name)?;
			}
			Ok(None)
		}
		Statement::RefreshMaterializedView(rmv) => {
			if sql_security_active(security_map) {
				let name = rmv.name.parts.last().map(String::as_str).unwrap_or("");
				require_owner(principal, "refresh materialized view", name)?;
			}
			Ok(None)
		}
		Statement::CreateSchema(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateType(_)
		| Statement::AlterType(_)
		| Statement::CreateDomain(_)
		| Statement::AlterDomain(_)
		| Statement::CreateSequence(_)
		| Statement::AlterSequence(_)
		| Statement::CreateCompositeType(_)
		| Statement::CreateExtension(_)
		| Statement::CommentOn(_)
		| Statement::CreatePropertyGraph(_)
		| Statement::DropPropertyGraph(_) => {
			if sql_security_active(security_map) {
				require_owner(principal, "execute DDL", "database")?;
			}
			Ok(None)
		}
		Statement::Copy(copy) => {
			match &mut copy.target {
				CopyTarget::Query(q) => {
					enforce_select(
						q,
						principal,
						security_map,
						outer_ctes,
						active_db,
						target_columns,
						active_policy_tables,
					)?;
				}
				CopyTarget::Table {
					table: rel,
					columns,
				} => {
					if let Some(table) = resolve_user_table(&rel.parts, outer_ctes, active_db) {
						let cols = (!columns.is_empty()).then_some(columns.as_slice());
						let priv_name = match copy.direction {
							CopyDirection::ToStdout => "SELECT",
							CopyDirection::FromStdin => "INSERT",
						};
						check_privilege(&table, priv_name, cols, principal, security_map)?;
						if security_map.get(&table).is_some_and(|sec| {
							sec.rls_enabled && (!principal.is_owner || sec.rls_forced)
						}) {
							return Err(TypesError::not_allowed(
								format!(
									"COPY is not supported with row-level security on table \"{table}\""
								),
								None::<NotAllowedError>,
							));
						}
					}
				}
			}
			Ok(None)
		}
		Statement::Explain(explain) => enforce_statement(
			&mut explain.statement,
			principal,
			security_map,
			outer_ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		Statement::Prepare(prep) => {
			enforce_statement(
				&mut prep.statement,
				principal,
				security_map,
				outer_ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			Ok(None)
		}
		Statement::Execute(exec) => {
			for param in &mut exec.params {
				enforce_expr(
					param,
					principal,
					security_map,
					outer_ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(None)
		}
		Statement::Transaction(_)
		| Statement::Set(_)
		| Statement::Show(_)
		| Statement::Reset(_)
		| Statement::Discard(_)
		| Statement::Deallocate(_)
		| Statement::Unsupported(_)
		| Statement::Empty => Ok(None),
	}
}

fn enforce_with(
	with: &mut Option<WithClause>,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<HashSet<String>, TypesError> {
	let mut ctes = outer_ctes.clone();
	if let Some(w) = with {
		for cte in &mut w.ctes {
			let mut body_ctes = ctes.clone();
			if w.recursive {
				body_ctes.insert(cte.name.clone());
			}
			if let Some(check) = enforce_statement(
				&mut cte.query,
				principal,
				security_map,
				&body_ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)? {
				// SECURITY: Data-modifying CTEs with active RLS WITH CHECK fail closed rather
				// than bypassing WITH CHECK enforcement.
				return Err(TypesError::not_allowed(
					format!(
						"new row violates row-level security policy for table \"{}\": \
						 data-modifying CTE writes are not permitted under active WITH CHECK",
						check.table
					),
					None::<NotAllowedError>,
				));
			}
			ctes.insert(cte.name.clone());
		}
	}
	Ok(ctes)
}

fn wrap_table_ref_with_rls(
	tref: &mut TableRef,
	name: QualifiedName,
	alias: Option<TableAlias>,
	span: Span,
	table: &str,
	pred: PgExpr,
) {
	let effective_alias = alias.unwrap_or_else(|| TableAlias {
		name: name.parts.last().cloned().unwrap_or_else(|| table.to_owned()),
		columns: Vec::new(),
		span,
	});
	let inner = SelectStmt {
		with: None,
		distinct: None,
		targets: vec![ResTarget {
			expr: PgExpr::ColumnRef(ColumnRef {
				fields: vec!["*".to_owned()],
				span,
			}),
			alias: None,
			span,
		}],
		from: vec![TableRef::Table {
			name,
			alias: None,
			span,
		}],
		where_clause: Some(pred),
		group_by: Vec::new(),
		having: None,
		window: Vec::new(),
		order_by: Vec::new(),
		limit: None,
		offset: None,
		locking: Vec::new(),
		set_op: None,
		group: None,
		span,
	};
	*tref = TableRef::Subquery {
		lateral: false,
		query: Box::new(inner),
		alias: effective_alias,
		span,
	};
}

fn enforce_select(
	select: &mut SelectStmt,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<(), TypesError> {
	let ctes = enforce_with(
		&mut select.with,
		principal,
		security_map,
		outer_ctes,
		active_db,
		target_columns,
		active_policy_tables,
	)?;
	check_locking_privileges(select, principal, security_map, &ctes, active_db)?;
	if let Some(group) = &mut select.group {
		enforce_select(
			group,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}

	// Single-table path (both unaliased and aliased): preserves column-level
	// `GRANT SELECT (col1, col2)` checks. Unaliased tables defer RLS `USING` injection until
	// after the user's `WHERE` clause is enforced (preventing double enforcement while preserving
	// index scans); aliased tables wrap the relation in a derived subquery so table-qualified
	// policy expressions and column aliases keep binding cleanly.
	let mut deferred_rls_where: Option<PgExpr> = None;
	let single_table = select.from.len() == 1 && matches!(&select.from[0], TableRef::Table { .. });
	if single_table {
		let info = if let TableRef::Table {
			name,
			alias,
			span,
		} = &select.from[0]
		{
			resolve_user_table(&name.parts, &ctes, active_db)
				.map(|table| (table, name.clone(), alias.clone(), *span))
		} else {
			None
		};
		if let Some((table, name, alias, span)) = info {
			if alias.as_ref().is_none_or(|a| a.columns.is_empty()) {
				let cols = collect_select_referenced_columns(
					select,
					&table,
					&name,
					alias.as_ref().map(|a| a.name.as_str()),
					&NestedScope {
						relation_columns: target_columns,
						ctes: &ctes,
						active_db,
					},
				);
				check_privilege(&table, "SELECT", cols.as_deref(), principal, security_map)?;
			} else {
				check_privilege(&table, "SELECT", None, principal, security_map)?;
			}
			if let Some(pred) = build_rls_predicate(
				&table,
				"SELECT",
				false,
				principal,
				security_map,
				active_db,
				target_columns,
				active_policy_tables,
			)? {
				if alias.is_none() {
					deferred_rls_where = Some(pred);
				} else {
					wrap_table_ref_with_rls(&mut select.from[0], name, alias, span, &table, pred);
				}
			}
		}
	} else {
		// Joined / multi-relation path: collect per-relation referenced columns across the query
		// so column-level `GRANT SELECT (col)` works across joins as well as single-table queries,
		// while failing closed on wildcards (`*` / `alias.*`), `NATURAL JOIN`, column-list
		// aliases, or schemaless tables.
		let mut occurrences = Vec::new();
		for tref in &select.from {
			collect_joined_base_tables(tref, &ctes, active_db, &mut occurrences);
		}
		for occ in &occurrences {
			if occ.natural_joined || occ.alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
				check_privilege(&occ.table, "SELECT", None, principal, security_map)?;
			} else {
				let cols = collect_joined_select_referenced_columns(
					select,
					&occ.table,
					&occ.relation,
					occ.alias.as_ref().map(|a| a.name.as_str()),
					&occ.using_columns,
					&NestedScope {
						relation_columns: target_columns,
						ctes: &ctes,
						active_db,
					},
				);
				check_privilege(&occ.table, "SELECT", cols.as_deref(), principal, security_map)?;
			}
		}
		for tref in &mut select.from {
			enforce_table_ref(
				tref,
				false,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}

	if let Some(DistinctClause::On(exprs)) = &mut select.distinct {
		for e in exprs {
			enforce_expr(
				e,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}
	for target in &mut select.targets {
		enforce_expr(
			&mut target.expr,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(cond) = &mut select.where_clause {
		enforce_expr(
			cond,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(pred) = deferred_rls_where {
		merge_where(&mut select.where_clause, pred);
	}
	for g in &mut select.group_by {
		enforce_expr(
			g,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(having) = &mut select.having {
		enforce_expr(
			having,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	for w in &mut select.window {
		enforce_window_spec(
			&mut w.spec,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	for ord in &mut select.order_by {
		enforce_expr(
			&mut ord.expr,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(lim) = &mut select.limit {
		enforce_expr(
			lim,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(off) = &mut select.offset {
		enforce_expr(
			off,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(set_op) = &mut select.set_op {
		enforce_select(
			&mut set_op.right,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	Ok(())
}

#[expect(
	clippy::too_many_arguments,
	reason = "table-ref ACL/RLS enforcement with policy recursion tracking"
)]
fn enforce_table_ref(
	tref: &mut TableRef,
	check_base_acl: bool,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<(), TypesError> {
	match tref {
		TableRef::Table {
			name,
			alias,
			span,
		} => {
			if let Some(table) = resolve_user_table(&name.parts, ctes, active_db) {
				if check_base_acl {
					check_privilege(&table, "SELECT", None, principal, security_map)?;
				}
				if let Some(pred) = build_rls_predicate(
					&table,
					"SELECT",
					false,
					principal,
					security_map,
					active_db,
					target_columns,
					active_policy_tables,
				)? {
					// Wrap in a derived subquery `(SELECT * FROM <table> WHERE <pred>) AS <alias>`
					// so outer joins (e.g. `LEFT JOIN`) filter unauthorized rows BEFORE joining
					// and aliases never conflict with policy column references.
					let name = name.clone();
					let alias = alias.clone();
					let span = *span;
					wrap_table_ref_with_rls(tref, name, alias, span, &table, pred);
				}
			}
			Ok(())
		}
		TableRef::Subquery {
			query,
			..
		} => enforce_select(
			query,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			enforce_table_ref(
				left,
				check_base_acl,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_table_ref(
				right,
				check_base_acl,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			if let Some(JoinCondition::On(expr)) = condition {
				enforce_expr(
					expr,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		TableRef::Function {
			function,
			..
		} => enforce_expr(
			function,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		TableRef::JsonTable(jt) => enforce_expr(
			&mut jt.context_item,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		TableRef::GraphTable {
			..
		} => Ok(()),
	}
}

fn enforce_insert(
	insert: &mut InsertStmt,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<Option<RlsWriteCheck>, TypesError> {
	let ctes = enforce_with(
		&mut insert.with,
		principal,
		security_map,
		outer_ctes,
		active_db,
		target_columns,
		active_policy_tables,
	)?;
	if let Some(values) = &mut insert.values {
		for row in values {
			for expr in row {
				enforce_expr(
					expr,
					principal,
					security_map,
					&ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
		}
	}
	if let Some(query) = &mut insert.query {
		enforce_select(
			query,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(conflict) = &mut insert.on_conflict {
		if let Some(cond) = &mut conflict.target_where {
			enforce_expr(
				cond,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
		if let OnConflictAction::DoUpdate(sets) = &mut conflict.action {
			for s in sets {
				enforce_expr(
					&mut s.value,
					principal,
					security_map,
					&ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
		}
		if let Some(cond) = &mut conflict.where_clause {
			enforce_expr(
				cond,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}
	if let Some(ret) = &mut insert.returning {
		for t in ret {
			enforce_expr(
				&mut t.expr,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}

	let Some(table) = resolve_user_table(&insert.relation.parts, &HashSet::new(), active_db) else {
		return Ok(None);
	};
	let cols = (!insert.columns.is_empty()).then_some(insert.columns.as_slice());
	check_privilege(&table, "INSERT", cols, principal, security_map)?;
	let scope = NestedScope {
		relation_columns: target_columns,
		ctes: &ctes,
		active_db,
	};
	let is_do_update = insert
		.on_conflict
		.as_ref()
		.is_some_and(|conflict| matches!(conflict.action, OnConflictAction::DoUpdate(_)));
	if let Some(conflict) = &insert.on_conflict
		&& let OnConflictAction::DoUpdate(sets) = &conflict.action
	{
		let upd_cols: Vec<String> = sets.iter().map(|s| s.column.clone()).collect();
		check_privilege(&table, "UPDATE", Some(&upd_cols), principal, security_map)?;
		// Any existing target-table column read by `DO UPDATE SET` RHS expressions or `WHERE`
		// requires `SELECT` privilege; `EXCLUDED.*` refers to the proposed row and is ignored by
		// `TargetColumnCollector` since `"excluded"` is not a target qualifier.
		let mut read_cols = TargetColumnCollector::new(
			&table,
			&insert.relation,
			insert.alias.as_deref(),
			false,
			scope.known_columns(&table),
		)
		.with_relation_columns(target_columns, scope.ctes, active_db);
		for s in sets {
			read_cols.visit_expr(&s.value);
		}
		if let Some(cond) = &conflict.where_clause {
			read_cols.visit_expr(cond);
		}
		if let Some(cond) = &conflict.target_where {
			read_cols.visit_expr(cond);
		}
		if read_cols.has_wildcard {
			check_privilege(&table, "SELECT", None, principal, security_map)?;
		} else if !read_cols.columns.is_empty() {
			check_privilege(&table, "SELECT", Some(&read_cols.columns), principal, security_map)?;
		}
	}
	if let Some(ret) = &insert.returning {
		let ret_cols =
			collect_targets_columns(ret, &table, &insert.relation, insert.alias.as_deref(), &scope);
		check_privilege(&table, "SELECT", ret_cols.as_deref(), principal, security_map)?;
	}
	let check_expr = build_rls_predicate(
		&table,
		"INSERT",
		true,
		principal,
		security_map,
		active_db,
		target_columns,
		active_policy_tables,
	)?;
	let conflict_update = if is_do_update {
		let using_expr = build_rls_predicate(
			&table,
			"UPDATE",
			false,
			principal,
			security_map,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
		let upd_check = build_rls_predicate(
			&table,
			"UPDATE",
			true,
			principal,
			security_map,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
		match (using_expr, upd_check) {
			(Some(using_expr), Some(check_expr)) => Some(RlsConflictUpdateCheck {
				using_expr,
				check_expr,
			}),
			_ => None,
		}
	} else {
		None
	};
	Ok(check_expr.map(|expr| RlsWriteCheck {
		table,
		relation: insert.relation.clone(),
		check_expr: expr,
		conflict_update,
	}))
}

fn enforce_update(
	update: &mut UpdateStmt,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<Option<RlsWriteCheck>, TypesError> {
	let ctes = enforce_with(
		&mut update.with,
		principal,
		security_map,
		outer_ctes,
		active_db,
		target_columns,
		active_policy_tables,
	)?;
	if let Some(from) = &mut update.from {
		for tref in from {
			enforce_table_ref(
				tref,
				true,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}
	for assign in &mut update.assignments {
		enforce_expr(
			&mut assign.value,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(cond) = &mut update.where_clause {
		enforce_expr(
			cond,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(ret) = &mut update.returning {
		for t in ret {
			enforce_expr(
				&mut t.expr,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}

	let Some(table) = resolve_user_table(&update.relation.parts, &HashSet::new(), active_db) else {
		return Ok(None);
	};
	let assigned_cols: Vec<String> = update.assignments.iter().map(|a| a.column.clone()).collect();
	check_privilege(&table, "UPDATE", Some(&assigned_cols), principal, security_map)?;

	// PostgreSQL requires SELECT privilege on target columns read in WHERE, assignment RHS, or
	// RETURNING, both for single-table UPDATE and for UPDATE ... FROM (excluding columns that
	// belong solely to the FROM relations).
	let has_from = update.from.as_ref().is_some_and(|from| !from.is_empty());
	let known_cols = target_columns.get(&table).and_then(Option::as_ref);
	let mut read_cols = TargetColumnCollector::new(
		&table,
		&update.relation,
		update.alias.as_deref(),
		has_from,
		known_cols,
	)
	.with_relation_columns(target_columns, &ctes, active_db);
	if let Some(cond) = &update.where_clause {
		read_cols.visit_expr(cond);
	}
	for assign in &update.assignments {
		read_cols.visit_expr(&assign.value);
	}
	if let Some(ret) = &update.returning {
		for t in ret {
			read_cols.visit_expr(&t.expr);
		}
	}
	if read_cols.has_wildcard || !read_cols.columns.is_empty() {
		let cols = (!read_cols.has_wildcard).then_some(read_cols.columns.as_slice());
		check_privilege(&table, "SELECT", cols, principal, security_map)?;
	}

	if let Some(mut using_pred) = build_rls_predicate(
		&table,
		"UPDATE",
		false,
		principal,
		security_map,
		active_db,
		target_columns,
		active_policy_tables,
	)? {
		if has_from || update.alias.is_some() {
			let qualifier = update
				.alias
				.as_deref()
				.or_else(|| update.relation.parts.last().map(String::as_str))
				.unwrap_or(&table);
			qualify_rls_expr(&mut using_pred, qualifier, &table, &update.relation);
		}
		merge_where(&mut update.where_clause, using_pred);
	}
	let check_expr = build_rls_predicate(
		&table,
		"UPDATE",
		true,
		principal,
		security_map,
		active_db,
		target_columns,
		active_policy_tables,
	)?;
	Ok(check_expr.map(|expr| RlsWriteCheck {
		table,
		relation: update.relation.clone(),
		check_expr: expr,
		conflict_update: None,
	}))
}

fn enforce_delete(
	delete: &mut DeleteStmt,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<(), TypesError> {
	let ctes = enforce_with(
		&mut delete.with,
		principal,
		security_map,
		outer_ctes,
		active_db,
		target_columns,
		active_policy_tables,
	)?;
	if let Some(using) = &mut delete.using {
		for tref in using {
			enforce_table_ref(
				tref,
				true,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}
	if let Some(cond) = &mut delete.where_clause {
		enforce_expr(
			cond,
			principal,
			security_map,
			&ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(ret) = &mut delete.returning {
		for t in ret {
			enforce_expr(
				&mut t.expr,
				principal,
				security_map,
				&ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}

	let Some(table) = resolve_user_table(&delete.relation.parts, &HashSet::new(), active_db) else {
		return Ok(());
	};
	check_privilege(&table, "DELETE", None, principal, security_map)?;

	let has_using = delete.using.as_ref().is_some_and(|using| !using.is_empty());
	let known_cols = target_columns.get(&table).and_then(Option::as_ref);
	let mut read_cols = TargetColumnCollector::new(
		&table,
		&delete.relation,
		delete.alias.as_deref(),
		has_using,
		known_cols,
	)
	.with_relation_columns(target_columns, &ctes, active_db);
	if let Some(cond) = &delete.where_clause {
		read_cols.visit_expr(cond);
	}
	if let Some(ret) = &delete.returning {
		for t in ret {
			read_cols.visit_expr(&t.expr);
		}
	}
	if read_cols.has_wildcard || !read_cols.columns.is_empty() {
		let cols = (!read_cols.has_wildcard).then_some(read_cols.columns.as_slice());
		check_privilege(&table, "SELECT", cols, principal, security_map)?;
	}
	if let Some(mut using_pred) = build_rls_predicate(
		&table,
		"DELETE",
		false,
		principal,
		security_map,
		active_db,
		target_columns,
		active_policy_tables,
	)? {
		if has_using || delete.alias.is_some() {
			let qualifier = delete
				.alias
				.as_deref()
				.or_else(|| delete.relation.parts.last().map(String::as_str))
				.unwrap_or(&table);
			qualify_rls_expr(&mut using_pred, qualifier, &table, &delete.relation);
		}
		merge_where(&mut delete.where_clause, using_pred);
	}
	Ok(())
}

fn enforce_window_spec(
	spec: &mut WindowSpec,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<(), TypesError> {
	for p in &mut spec.partition_by {
		enforce_expr(
			p,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	for o in &mut spec.order_by {
		enforce_expr(
			&mut o.expr,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		)?;
	}
	if let Some(frame) = &mut spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &mut frame.start {
			enforce_expr(
				e,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) =
			&mut frame.end
		{
			enforce_expr(
				e,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
		}
	}
	Ok(())
}

fn enforce_expr(
	expr: &mut PgExpr,
	principal: &SqlPrincipal,
	security_map: &HashMap<String, TableSecurityInfo>,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	target_columns: &HashMap<String, Option<HashSet<String>>>,
	active_policy_tables: &HashSet<String>,
) -> Result<(), TypesError> {
	match expr {
		PgExpr::Literal {
			..
		}
		| PgExpr::Param {
			..
		}
		| PgExpr::ColumnRef(_) => Ok(()),
		PgExpr::UnaryOp {
			expr,
			..
		}
		| PgExpr::TypeCast {
			expr,
			..
		}
		| PgExpr::IsNull {
			expr,
			..
		}
		| PgExpr::IsTrue {
			expr,
			..
		}
		| PgExpr::IsFalse {
			expr,
			..
		}
		| PgExpr::IsUnknown {
			expr,
			..
		}
		| PgExpr::Collate {
			expr,
			..
		}
		| PgExpr::Grouping {
			expr,
			..
		}
		| PgExpr::FieldSelect {
			expr,
			..
		}
		| PgExpr::IsBound {
			expr,
			..
		} => enforce_expr(
			expr,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		PgExpr::BinaryOp {
			left,
			right,
			..
		}
		| PgExpr::IsDistinctFrom {
			left,
			right,
			..
		} => {
			enforce_expr(
				left,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_expr(
				right,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)
		}
		PgExpr::FunctionCall {
			args,
			order_by,
			filter,
			over,
			..
		} => {
			for a in args {
				enforce_expr(
					a,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			for o in order_by {
				enforce_expr(
					&mut o.expr,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			if let Some(f) = filter {
				enforce_expr(
					f,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			if let Some(w) = over {
				enforce_window_spec(
					w,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::Subscript {
			expr,
			index,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_expr(
				index,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)
		}
		PgExpr::Slice {
			expr,
			lower,
			upper,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			if let Some(l) = lower {
				enforce_expr(
					l,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			if let Some(u) = upper {
				enforce_expr(
					u,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_expr(
				low,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_expr(
				high,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)
		}
		PgExpr::InList {
			expr,
			list,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			for e in list {
				enforce_expr(
					e,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				enforce_expr(
					op,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			for b in branches {
				enforce_expr(
					&mut b.when,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
				enforce_expr(
					&mut b.then,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			if let Some(el) = else_expr {
				enforce_expr(
					el,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::AtTimeZone {
			expr,
			zone,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_expr(
				zone,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)
		}
		PgExpr::ArrayConstructor {
			elements,
			..
		}
		| PgExpr::JsonArray {
			elements,
			..
		} => {
			for e in elements {
				enforce_expr(
					e,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::Row {
			fields,
			..
		} => {
			for f in fields {
				enforce_expr(
					f,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::JsonObject {
			fields,
			..
		} => {
			for (k, v) in fields {
				enforce_expr(
					k,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
				enforce_expr(
					v,
					principal,
					security_map,
					ctes,
					active_db,
					target_columns,
					active_policy_tables,
				)?;
			}
			Ok(())
		}
		PgExpr::JsonExists {
			context,
			..
		}
		| PgExpr::JsonValue {
			context,
			..
		}
		| PgExpr::JsonQuery {
			context,
			..
		} => enforce_expr(
			context,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		PgExpr::Subquery {
			subquery,
			..
		}
		| PgExpr::Exists {
			subquery,
			..
		}
		| PgExpr::ArraySubquery {
			subquery,
			..
		} => enforce_select(
			subquery,
			principal,
			security_map,
			ctes,
			active_db,
			target_columns,
			active_policy_tables,
		),
		PgExpr::InSubquery {
			expr,
			subquery,
			..
		}
		| PgExpr::Quantified {
			expr,
			subquery,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_select(
				subquery,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)
		}
		PgExpr::QuantifiedArray {
			expr,
			array,
			..
		} => {
			enforce_expr(
				expr,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)?;
			enforce_expr(
				array,
				principal,
				security_map,
				ctes,
				active_db,
				target_columns,
				active_policy_tables,
			)
		}
	}
}

/// Collect target-table column references from PostgreSQL expressions while excluding columns
/// qualified with other relations (or, in joined `UPDATE ... FROM` / `DELETE ... USING`,
/// unqualified columns known not to belong to the target table).
struct TargetColumnCollector<'a> {
	/// Relation qualifiers (lowercased) that identify the target table (its alias if aliased, else
	/// its table name).
	target_qualifiers: Vec<String>,
	/// Optional `(schema, table)` lowercased pair for 3-part `schema.table.col` references when
	/// unaliased.
	target_schema_pair: Option<(String, String)>,
	/// Whether other relations (`FROM` / `USING`) are in scope alongside the target.
	has_other_relations: bool,
	/// Declared column names of the target table when closed; `None` fails closed on
	/// unqualified column references.
	known_target_columns: Option<&'a HashSet<String>>,
	/// Declared columns, as spelled in the catalog, of the user tables a nested query may read
	/// (`None` for a table whose columns are not closed); a table missing from the map has
	/// unknown columns.
	/// `None` when no columns are known, so every nested relation has unknown columns.
	relation_columns: Option<&'a HashMap<String, Option<HashSet<String>>>>,
	active_db: Option<&'a str>,
	/// Common table expression names in scope, which shadow user tables of the same name.
	ctes: HashSet<String>,
	/// The column names, as spelled, each enclosing nested `FROM` provably exposes, innermost
	/// last.
	scopes: Vec<HashSet<String>>,
	columns: Vec<String>,
	has_wildcard: bool,
}

impl<'a> TargetColumnCollector<'a> {
	fn new(
		table: &str,
		relation: &QualifiedName,
		alias: Option<&str>,
		has_other_relations: bool,
		known_target_columns: Option<&'a HashSet<String>>,
	) -> Self {
		let mut target_qualifiers = Vec::new();
		let mut target_schema_pair = None;
		if let Some(a) = alias {
			target_qualifiers.push(a.to_ascii_lowercase());
		} else {
			let resolved = table.to_ascii_lowercase();
			target_qualifiers.push(resolved.clone());
			if let Some(last) = relation.parts.last() {
				let last_lc = last.to_ascii_lowercase();
				if last_lc != resolved {
					target_qualifiers.push(last_lc);
				}
			}
			if relation.parts.len() >= 2 {
				let schema = relation.parts[relation.parts.len() - 2].to_ascii_lowercase();
				let rel = relation.parts[relation.parts.len() - 1].to_ascii_lowercase();
				target_schema_pair = Some((schema, rel));
			}
		}
		Self {
			target_qualifiers,
			target_schema_pair,
			has_other_relations,
			known_target_columns,
			relation_columns: None,
			active_db: None,
			ctes: HashSet::new(),
			scopes: Vec::new(),
			columns: Vec::new(),
			has_wildcard: false,
		}
	}

	/// Resolve the relations of nested queries against `relation_columns`, with `ctes` the
	/// common table expressions in scope of the scanned statement and `active_db` its database.
	fn with_relation_columns(
		mut self,
		relation_columns: &'a HashMap<String, Option<HashSet<String>>>,
		ctes: &HashSet<String>,
		active_db: Option<&'a str>,
	) -> Self {
		self.relation_columns = Some(relation_columns);
		self.ctes.clone_from(ctes);
		self.active_db = active_db;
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
			!shadowed.contains(&fields[0]) && self.target_qualifiers.iter().any(|tq| tq == &q)
		} else if fields.len() >= 3 {
			let schema = fields[fields.len() - 3].to_ascii_lowercase();
			if shadowed.contains(&fields[fields.len() - 2]) {
				return false;
			}
			let tbl = fields[fields.len() - 2].to_ascii_lowercase();
			if let Some((ref ts, ref tt)) = self.target_schema_pair
				&& ts == &schema
				&& tt == &tbl
			{
				return true;
			}
			self.target_qualifiers.iter().any(|tq| tq == &tbl)
		} else {
			false
		}
	}

	fn visit_expr(&mut self, expr: &PgExpr) {
		let empty_shadowed = HashSet::new();
		self.visit_expr_scoped(expr, &empty_shadowed);
	}

	fn visit_unqualified_name(&mut self, name: &str) {
		if name == "*" {
			self.has_wildcard = true;
			return;
		}
		let lc = name.to_ascii_lowercase();
		if self.target_qualifiers.iter().any(|tq| tq == &lc)
			&& self.known_target_columns.is_none_or(|known| !has_column(known, name))
		{
			// Whole-row reference (e.g. `SELECT u FROM users AS u`) reads every column.
			self.has_wildcard = true;
			return;
		}
		if !self.has_other_relations {
			self.push_col(name);
		} else if let Some(known) = self.known_target_columns {
			if has_column(known, name) || lc == "id" {
				self.push_col(name);
			}
		} else {
			self.push_col(name);
		}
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
	/// its join, and a derived table, a table function or a `JSON_TABLE` read only the enclosing
	/// queries. `outer_shadowed` holds the relation names those enclosing queries expose.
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
					collect_exposed_qualifiers(left, &mut shadowed);
					collect_exposed_qualifiers(right, &mut shadowed);
					let mut scope = HashSet::new();
					self.collect_provable_columns(left, &mut scope);
					self.collect_provable_columns(right, &mut scope);
					self.scopes.push(scope);
					self.visit_expr_scoped(expr, &shadowed);
					self.scopes.pop();
				}
			}
			TableRef::Subquery {
				query,
				..
			} => self.visit_subquery(query, outer_shadowed),
			TableRef::Function {
				function,
				..
			} => self.visit_expr_scoped(function, outer_shadowed),
			TableRef::JsonTable(jt) => {
				self.visit_expr_scoped(&jt.context_item, outer_shadowed);
			}
			TableRef::Table {
				..
			}
			| TableRef::GraphTable {
				..
			} => {}
		}
	}

	/// Add to `out` the column names that the `FROM` item `tref` is known to expose: the column
	/// aliases it declares, the declared columns of a user table whose columns are closed, and the
	/// output names a derived table gives by alias or by a plain column reference. An item whose
	/// columns are not known (a schemaless table, a common table expression, a catalog table)
	/// adds nothing beyond its column aliases, so a name it may expose is still taken to reach
	/// the enclosing queries.
	fn collect_provable_columns(&self, tref: &TableRef, out: &mut HashSet<String>) {
		fn alias_columns(alias: Option<&TableAlias>, out: &mut HashSet<String>) -> bool {
			let columns = alias.map(|a| a.columns.as_slice()).unwrap_or_default();
			out.extend(columns.iter().cloned());
			!columns.is_empty()
		}
		match tref {
			TableRef::Table {
				name,
				alias,
				..
			} => {
				if alias_columns(alias.as_ref(), out) {
					return;
				}
				let Some(relation_columns) = self.relation_columns else {
					return;
				};
				if let Some(table) = resolve_user_table(&name.parts, &self.ctes, self.active_db)
					&& let Some(Some(columns)) = relation_columns.get(&table)
				{
					out.extend(columns.iter().cloned());
				}
			}
			TableRef::Subquery {
				query,
				alias,
				..
			} => {
				if alias_columns(Some(alias), out) {
					return;
				}
				for t in &query.targets {
					if let Some(name) = &t.alias {
						out.insert(name.clone());
					} else if let PgExpr::ColumnRef(col) = &t.expr
						&& let Some(last) = col.fields.last()
						&& last != "*"
					{
						out.insert(last.clone());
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
			TableRef::Function {
				alias,
				..
			}
			| TableRef::GraphTable {
				alias,
				..
			} => {
				alias_columns(alias.as_ref(), out);
			}
			TableRef::JsonTable(jt) => {
				alias_columns(jt.alias.as_ref(), out);
			}
		}
	}

	/// Bring the common table expressions of a nested query's `WITH` into scope, visiting their
	/// bodies, which may read the enclosing queries. Returns the names in scope before them, for
	/// the caller to restore once the nested query is visited.
	fn enter_with(
		&mut self,
		with: Option<&WithClause>,
		outer_shadowed: &HashSet<String>,
	) -> Option<HashSet<String>> {
		let with = with?;
		let saved = self.ctes.clone();
		for cte in &with.ctes {
			if with.recursive {
				self.ctes.insert(cte.name.clone());
			}
			if let Statement::Select(body) = cte.query.as_ref() {
				self.visit_subquery(body, outer_shadowed);
			}
			self.ctes.insert(cte.name.clone());
		}
		Some(saved)
	}

	/// Visit a query nested in the scanned one. An unqualified name in it binds to the innermost
	/// query whose `FROM` exposes a column of that name, and reaches the scanned query only when
	/// no nested `FROM` does; the columns each nested `FROM` is known to expose are pushed on
	/// `scopes` while its clauses are visited (see [`Self::visit_column_name`]).
	fn visit_subquery(&mut self, subquery: &SelectStmt, outer_shadowed: &HashSet<String>) {
		let outer_ctes = self.enter_with(subquery.with.as_ref(), outer_shadowed);
		if let Some(group) = &subquery.group {
			self.visit_subquery(group, outer_shadowed);
		}
		for tref in &subquery.from {
			self.visit_subquery_from(tref, outer_shadowed);
		}
		let mut shadowed = outer_shadowed.clone();
		for tref in &subquery.from {
			collect_exposed_qualifiers(tref, &mut shadowed);
		}
		let has_from = !subquery.from.is_empty();
		if has_from {
			let mut scope = HashSet::new();
			for tref in &subquery.from {
				self.collect_provable_columns(tref, &mut scope);
			}
			self.scopes.push(scope);
		}
		// A bare `GROUP BY` or `ORDER BY` name that is an output alias of this query binds to it
		// before any enclosing query is searched.
		let output_aliases: HashSet<&str> =
			subquery.targets.iter().filter_map(|t| t.alias.as_deref()).collect();
		let is_output_alias = |e: &PgExpr| {
			matches!(e, PgExpr::ColumnRef(col)
				if col.fields.len() == 1 && output_aliases.contains(col.fields[0].as_str()))
		};
		if let Some(DistinctClause::On(exprs)) = &subquery.distinct {
			for e in exprs {
				self.visit_expr_scoped(e, &shadowed);
			}
		}
		for t in &subquery.targets {
			self.visit_expr_scoped(&t.expr, &shadowed);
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
			self.visit_expr_scoped(h, &shadowed);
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
			self.visit_expr_scoped(lim, &shadowed);
		}
		if let Some(off) = &subquery.offset {
			self.visit_expr_scoped(off, &shadowed);
		}
		if has_from {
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
		if shadowed.contains(name) || self.scopes.iter().any(|scope| scope.contains(name)) {
			return;
		}
		let lc = name.to_ascii_lowercase();
		let is_target_name = self.target_qualifiers.iter().any(|tq| tq == &lc);
		if !is_target_name
			&& lc != "id"
			&& self.known_target_columns.is_some_and(|known| !has_column(known, name))
		{
			return;
		}
		self.visit_unqualified_name(name);
	}

	fn visit_expr_scoped(&mut self, expr: &PgExpr, shadowed: &HashSet<String>) {
		match expr {
			PgExpr::ColumnRef(col) => {
				let Some(last) = col.fields.last() else {
					return;
				};
				if col.fields.len() == 1 {
					self.visit_column_name(last, shadowed);
				} else if self.matches_target_qualifier(&col.fields, shadowed) {
					if last == "*" {
						self.has_wildcard = true;
					} else {
						self.push_col(last);
					}
				}
			}
			PgExpr::Literal {
				..
			}
			| PgExpr::Param {
				..
			} => {}
			PgExpr::Subquery {
				subquery,
				..
			}
			| PgExpr::Exists {
				subquery,
				..
			}
			| PgExpr::ArraySubquery {
				subquery,
				..
			} => self.visit_subquery(subquery, shadowed),
			PgExpr::UnaryOp {
				expr,
				..
			}
			| PgExpr::TypeCast {
				expr,
				..
			}
			| PgExpr::IsNull {
				expr,
				..
			}
			| PgExpr::IsTrue {
				expr,
				..
			}
			| PgExpr::IsFalse {
				expr,
				..
			}
			| PgExpr::IsUnknown {
				expr,
				..
			}
			| PgExpr::Collate {
				expr,
				..
			}
			| PgExpr::Grouping {
				expr,
				..
			}
			| PgExpr::FieldSelect {
				expr,
				..
			}
			| PgExpr::IsBound {
				expr,
				..
			} => self.visit_expr_scoped(expr, shadowed),
			PgExpr::BinaryOp {
				left,
				right,
				..
			}
			| PgExpr::IsDistinctFrom {
				left,
				right,
				..
			} => {
				self.visit_expr_scoped(left, shadowed);
				self.visit_expr_scoped(right, shadowed);
			}
			PgExpr::FunctionCall {
				name,
				args,
				order_by,
				filter,
				over,
				..
			} => {
				let is_count_name = match name.parts.as_slice() {
					[n] => n.eq_ignore_ascii_case("count"),
					[s, n] => {
						s.eq_ignore_ascii_case("pg_catalog") && n.eq_ignore_ascii_case("count")
					}
					_ => false,
				};
				let is_count_star = is_count_name
					&& matches!(
						args.as_slice(),
						[PgExpr::ColumnRef(col)]
							if col.fields.len() == 1 && col.fields[0] == "*"
					);
				if !is_count_star {
					for a in args {
						self.visit_expr_scoped(a, shadowed);
					}
				}
				for o in order_by {
					self.visit_expr_scoped(&o.expr, shadowed);
				}
				if let Some(f) = filter {
					self.visit_expr_scoped(f, shadowed);
				}
				if let Some(w) = over {
					self.visit_window_spec(w, shadowed);
				}
			}
			PgExpr::Subscript {
				expr,
				index,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				self.visit_expr_scoped(index, shadowed);
			}
			PgExpr::Slice {
				expr,
				lower,
				upper,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				if let Some(l) = lower {
					self.visit_expr_scoped(l, shadowed);
				}
				if let Some(u) = upper {
					self.visit_expr_scoped(u, shadowed);
				}
			}
			PgExpr::Between {
				expr,
				low,
				high,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				self.visit_expr_scoped(low, shadowed);
				self.visit_expr_scoped(high, shadowed);
			}
			PgExpr::InList {
				expr,
				list,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				for e in list {
					self.visit_expr_scoped(e, shadowed);
				}
			}
			PgExpr::Case {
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
			PgExpr::AtTimeZone {
				expr,
				zone,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				self.visit_expr_scoped(zone, shadowed);
			}
			PgExpr::ArrayConstructor {
				elements,
				..
			}
			| PgExpr::JsonArray {
				elements,
				..
			} => {
				for e in elements {
					self.visit_expr_scoped(e, shadowed);
				}
			}
			PgExpr::Row {
				fields,
				..
			} => {
				for f in fields {
					self.visit_expr_scoped(f, shadowed);
				}
			}
			PgExpr::JsonObject {
				fields,
				..
			} => {
				for (k, v) in fields {
					self.visit_expr_scoped(k, shadowed);
					self.visit_expr_scoped(v, shadowed);
				}
			}
			PgExpr::JsonExists {
				context,
				..
			}
			| PgExpr::JsonValue {
				context,
				..
			}
			| PgExpr::JsonQuery {
				context,
				..
			} => self.visit_expr_scoped(context, shadowed),
			PgExpr::InSubquery {
				expr,
				subquery,
				..
			}
			| PgExpr::Quantified {
				expr,
				subquery,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				self.visit_subquery(subquery, shadowed);
			}
			PgExpr::QuantifiedArray {
				expr,
				array,
				..
			} => {
				self.visit_expr_scoped(expr, shadowed);
				self.visit_expr_scoped(array, shadowed);
			}
		}
	}
}

/// Add to `out` the relation names `tref` exposes, as written: PostgreSQL matches a quoted name
/// exactly, so a nested relation hides an enclosing one only under the same spelling.
fn collect_exposed_qualifiers(tref: &TableRef, out: &mut HashSet<String>) {
	match tref {
		TableRef::Table {
			name,
			alias,
			..
		} => {
			if let Some(alias) = alias {
				out.insert(alias.name.clone());
			} else if let Some(last) = name.parts.last() {
				out.insert(last.clone());
			}
		}
		TableRef::Subquery {
			alias,
			..
		} => {
			out.insert(alias.name.clone());
		}
		TableRef::Join {
			left,
			right,
			..
		} => {
			collect_exposed_qualifiers(left, out);
			collect_exposed_qualifiers(right, out);
		}
		TableRef::Function {
			alias,
			..
		}
		| TableRef::GraphTable {
			alias,
			..
		} => {
			if let Some(alias) = alias {
				out.insert(alias.name.clone());
			}
		}
		TableRef::JsonTable(table) => {
			if let Some(alias) = &table.alias {
				out.insert(alias.name.clone());
			}
		}
	}
}

fn qualify_policy_select_tables(
	select: &mut SelectStmt,
	outer_ctes: &HashSet<String>,
	active_db: Option<&str>,
) {
	let mut ctes = outer_ctes.clone();
	if let Some(w) = &mut select.with {
		for cte in &mut w.ctes {
			let mut body_ctes = ctes.clone();
			if w.recursive {
				body_ctes.insert(cte.name.clone());
			}
			if let Statement::Select(s) = &mut *cte.query {
				qualify_policy_select_tables(s, &body_ctes, active_db);
			}
			ctes.insert(cte.name.clone());
		}
	}
	if let Some(group) = &mut select.group {
		qualify_policy_select_tables(group, &ctes, active_db);
	}
	for tref in &mut select.from {
		qualify_policy_tref_tables(tref, &ctes, active_db);
	}
	if let Some(DistinctClause::On(exprs)) = &mut select.distinct {
		for e in exprs {
			qualify_policy_expr_tables(e, &ctes, active_db);
		}
	}
	for t in &mut select.targets {
		qualify_policy_expr_tables(&mut t.expr, &ctes, active_db);
	}
	if let Some(cond) = &mut select.where_clause {
		qualify_policy_expr_tables(cond, &ctes, active_db);
	}
	for g in &mut select.group_by {
		qualify_policy_expr_tables(g, &ctes, active_db);
	}
	if let Some(h) = &mut select.having {
		qualify_policy_expr_tables(h, &ctes, active_db);
	}
	for w in &mut select.window {
		qualify_policy_window_tables(&mut w.spec, &ctes, active_db);
	}
	for o in &mut select.order_by {
		qualify_policy_expr_tables(&mut o.expr, &ctes, active_db);
	}
	if let Some(lim) = &mut select.limit {
		qualify_policy_expr_tables(lim, &ctes, active_db);
	}
	if let Some(off) = &mut select.offset {
		qualify_policy_expr_tables(off, &ctes, active_db);
	}
	if let Some(set_op) = &mut select.set_op {
		qualify_policy_select_tables(&mut set_op.right, &ctes, active_db);
	}
}

fn qualify_policy_tref_tables(
	tref: &mut TableRef,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
) {
	match tref {
		TableRef::Table {
			name,
			..
		} => {
			if name.parts.len() == 1 && resolve_user_table(&name.parts, ctes, active_db).is_some() {
				name.parts.insert(0, "public".to_owned());
			}
		}
		TableRef::Subquery {
			query,
			..
		} => qualify_policy_select_tables(query, ctes, active_db),
		TableRef::Join {
			left,
			right,
			condition,
			..
		} => {
			qualify_policy_tref_tables(left, ctes, active_db);
			qualify_policy_tref_tables(right, ctes, active_db);
			if let Some(JoinCondition::On(expr)) = condition {
				qualify_policy_expr_tables(expr, ctes, active_db);
			}
		}
		TableRef::Function {
			function,
			..
		} => qualify_policy_expr_tables(function, ctes, active_db),
		TableRef::JsonTable(jt) => {
			qualify_policy_expr_tables(&mut jt.context_item, ctes, active_db)
		}
		TableRef::GraphTable {
			..
		} => {}
	}
}

fn qualify_policy_window_tables(
	spec: &mut WindowSpec,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
) {
	for p in &mut spec.partition_by {
		qualify_policy_expr_tables(p, ctes, active_db);
	}
	for o in &mut spec.order_by {
		qualify_policy_expr_tables(&mut o.expr, ctes, active_db);
	}
	if let Some(frame) = &mut spec.frame {
		if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = &mut frame.start {
			qualify_policy_expr_tables(e, ctes, active_db);
		}
		if let Some(WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e)) =
			&mut frame.end
		{
			qualify_policy_expr_tables(e, ctes, active_db);
		}
	}
}

fn qualify_policy_expr_tables(expr: &mut PgExpr, ctes: &HashSet<String>, active_db: Option<&str>) {
	match expr {
		PgExpr::Literal {
			..
		}
		| PgExpr::Param {
			..
		}
		| PgExpr::ColumnRef(_) => {}
		PgExpr::Subquery {
			subquery,
			..
		}
		| PgExpr::Exists {
			subquery,
			..
		}
		| PgExpr::ArraySubquery {
			subquery,
			..
		} => qualify_policy_select_tables(subquery, ctes, active_db),
		PgExpr::InSubquery {
			expr,
			subquery,
			..
		}
		| PgExpr::Quantified {
			expr,
			subquery,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			qualify_policy_select_tables(subquery, ctes, active_db);
		}
		PgExpr::UnaryOp {
			expr,
			..
		}
		| PgExpr::TypeCast {
			expr,
			..
		}
		| PgExpr::IsNull {
			expr,
			..
		}
		| PgExpr::IsTrue {
			expr,
			..
		}
		| PgExpr::IsFalse {
			expr,
			..
		}
		| PgExpr::IsUnknown {
			expr,
			..
		}
		| PgExpr::Collate {
			expr,
			..
		}
		| PgExpr::Grouping {
			expr,
			..
		}
		| PgExpr::FieldSelect {
			expr,
			..
		}
		| PgExpr::IsBound {
			expr,
			..
		} => qualify_policy_expr_tables(expr, ctes, active_db),
		PgExpr::BinaryOp {
			left,
			right,
			..
		}
		| PgExpr::IsDistinctFrom {
			left,
			right,
			..
		} => {
			qualify_policy_expr_tables(left, ctes, active_db);
			qualify_policy_expr_tables(right, ctes, active_db);
		}
		PgExpr::FunctionCall {
			args,
			order_by,
			filter,
			over,
			..
		} => {
			for a in args {
				qualify_policy_expr_tables(a, ctes, active_db);
			}
			for o in order_by {
				qualify_policy_expr_tables(&mut o.expr, ctes, active_db);
			}
			if let Some(f) = filter {
				qualify_policy_expr_tables(f, ctes, active_db);
			}
			if let Some(w) = over {
				qualify_policy_window_tables(w, ctes, active_db);
			}
		}
		PgExpr::Subscript {
			expr,
			index,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			qualify_policy_expr_tables(index, ctes, active_db);
		}
		PgExpr::Slice {
			expr,
			lower,
			upper,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			if let Some(l) = lower {
				qualify_policy_expr_tables(l, ctes, active_db);
			}
			if let Some(u) = upper {
				qualify_policy_expr_tables(u, ctes, active_db);
			}
		}
		PgExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			qualify_policy_expr_tables(low, ctes, active_db);
			qualify_policy_expr_tables(high, ctes, active_db);
		}
		PgExpr::InList {
			expr,
			list,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			for e in list {
				qualify_policy_expr_tables(e, ctes, active_db);
			}
		}
		PgExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				qualify_policy_expr_tables(op, ctes, active_db);
			}
			for b in branches {
				qualify_policy_expr_tables(&mut b.when, ctes, active_db);
				qualify_policy_expr_tables(&mut b.then, ctes, active_db);
			}
			if let Some(el) = else_expr {
				qualify_policy_expr_tables(el, ctes, active_db);
			}
		}
		PgExpr::AtTimeZone {
			expr,
			zone,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			qualify_policy_expr_tables(zone, ctes, active_db);
		}
		PgExpr::ArrayConstructor {
			elements,
			..
		}
		| PgExpr::JsonArray {
			elements,
			..
		} => {
			for e in elements {
				qualify_policy_expr_tables(e, ctes, active_db);
			}
		}
		PgExpr::Row {
			fields,
			..
		} => {
			for f in fields {
				qualify_policy_expr_tables(f, ctes, active_db);
			}
		}
		PgExpr::JsonObject {
			fields,
			..
		} => {
			for (k, v) in fields {
				qualify_policy_expr_tables(k, ctes, active_db);
				qualify_policy_expr_tables(v, ctes, active_db);
			}
		}
		PgExpr::JsonExists {
			context,
			..
		}
		| PgExpr::JsonValue {
			context,
			..
		}
		| PgExpr::JsonQuery {
			context,
			..
		} => qualify_policy_expr_tables(context, ctes, active_db),
		PgExpr::QuantifiedArray {
			expr,
			array,
			..
		} => {
			qualify_policy_expr_tables(expr, ctes, active_db);
			qualify_policy_expr_tables(array, ctes, active_db);
		}
	}
}

/// Qualify unqualified (or table-qualified) column references in an RLS `USING` predicate with
/// `qualifier` so injecting it into a joined or aliased `UPDATE ... FROM` / `DELETE ... USING`
/// `WHERE` clause never collides with source-table columns or fails under a target alias.
fn qualify_rls_expr(expr: &mut PgExpr, qualifier: &str, table: &str, relation: &QualifiedName) {
	let raw_table = relation.parts.last().map(String::as_str).unwrap_or(table);
	match expr {
		PgExpr::ColumnRef(col) => {
			if col.fields.len() == 1 && col.fields[0] != "*" {
				col.fields.insert(0, qualifier.to_owned());
			} else if col.fields.len() == 2
				&& (col.fields[0].eq_ignore_ascii_case(table)
					|| col.fields[0].eq_ignore_ascii_case(raw_table))
			{
				qualifier.clone_into(&mut col.fields[0]);
			}
		}
		PgExpr::Literal {
			..
		}
		| PgExpr::Param {
			..
		}
		| PgExpr::Subquery {
			..
		}
		| PgExpr::Exists {
			..
		}
		| PgExpr::ArraySubquery {
			..
		} => {}
		PgExpr::UnaryOp {
			expr,
			..
		}
		| PgExpr::TypeCast {
			expr,
			..
		}
		| PgExpr::IsNull {
			expr,
			..
		}
		| PgExpr::IsTrue {
			expr,
			..
		}
		| PgExpr::IsFalse {
			expr,
			..
		}
		| PgExpr::IsUnknown {
			expr,
			..
		}
		| PgExpr::Collate {
			expr,
			..
		}
		| PgExpr::Grouping {
			expr,
			..
		}
		| PgExpr::FieldSelect {
			expr,
			..
		}
		| PgExpr::IsBound {
			expr,
			..
		} => qualify_rls_expr(expr, qualifier, table, relation),
		PgExpr::BinaryOp {
			left,
			right,
			..
		}
		| PgExpr::IsDistinctFrom {
			left,
			right,
			..
		} => {
			qualify_rls_expr(left, qualifier, table, relation);
			qualify_rls_expr(right, qualifier, table, relation);
		}
		PgExpr::FunctionCall {
			args,
			order_by,
			filter,
			..
		} => {
			for a in args {
				qualify_rls_expr(a, qualifier, table, relation);
			}
			for o in order_by {
				qualify_rls_expr(&mut o.expr, qualifier, table, relation);
			}
			if let Some(f) = filter {
				qualify_rls_expr(f, qualifier, table, relation);
			}
		}
		PgExpr::Subscript {
			expr,
			index,
			..
		} => {
			qualify_rls_expr(expr, qualifier, table, relation);
			qualify_rls_expr(index, qualifier, table, relation);
		}
		PgExpr::Slice {
			expr,
			lower,
			upper,
			..
		} => {
			qualify_rls_expr(expr, qualifier, table, relation);
			if let Some(l) = lower {
				qualify_rls_expr(l, qualifier, table, relation);
			}
			if let Some(u) = upper {
				qualify_rls_expr(u, qualifier, table, relation);
			}
		}
		PgExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			qualify_rls_expr(expr, qualifier, table, relation);
			qualify_rls_expr(low, qualifier, table, relation);
			qualify_rls_expr(high, qualifier, table, relation);
		}
		PgExpr::InList {
			expr,
			list,
			..
		} => {
			qualify_rls_expr(expr, qualifier, table, relation);
			for e in list {
				qualify_rls_expr(e, qualifier, table, relation);
			}
		}
		PgExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				qualify_rls_expr(op, qualifier, table, relation);
			}
			for b in branches {
				qualify_rls_expr(&mut b.when, qualifier, table, relation);
				qualify_rls_expr(&mut b.then, qualifier, table, relation);
			}
			if let Some(el) = else_expr {
				qualify_rls_expr(el, qualifier, table, relation);
			}
		}
		PgExpr::AtTimeZone {
			expr,
			zone,
			..
		} => {
			qualify_rls_expr(expr, qualifier, table, relation);
			qualify_rls_expr(zone, qualifier, table, relation);
		}
		PgExpr::ArrayConstructor {
			elements,
			..
		}
		| PgExpr::JsonArray {
			elements,
			..
		} => {
			for e in elements {
				qualify_rls_expr(e, qualifier, table, relation);
			}
		}
		PgExpr::Row {
			fields,
			..
		} => {
			for f in fields {
				qualify_rls_expr(f, qualifier, table, relation);
			}
		}
		PgExpr::JsonObject {
			fields,
			..
		} => {
			for (k, v) in fields {
				qualify_rls_expr(k, qualifier, table, relation);
				qualify_rls_expr(v, qualifier, table, relation);
			}
		}
		PgExpr::JsonExists {
			context,
			..
		}
		| PgExpr::JsonValue {
			context,
			..
		}
		| PgExpr::JsonQuery {
			context,
			..
		} => qualify_rls_expr(context, qualifier, table, relation),
		PgExpr::InSubquery {
			expr,
			..
		}
		| PgExpr::Quantified {
			expr,
			..
		} => qualify_rls_expr(expr, qualifier, table, relation),
		PgExpr::QuantifiedArray {
			expr,
			array,
			..
		} => {
			qualify_rls_expr(expr, qualifier, table, relation);
			qualify_rls_expr(array, qualifier, table, relation);
		}
	}
}

/// What a column collector resolves the relations of nested queries against.
struct NestedScope<'a> {
	/// Declared columns of user tables as spelled in the catalog, `None` for a table whose columns
	/// are not closed; a table missing from the map has unknown columns.
	relation_columns: &'a HashMap<String, Option<HashSet<String>>>,
	/// Common table expression names in scope of the scanned statement.
	ctes: &'a HashSet<String>,
	active_db: Option<&'a str>,
}

impl<'a> NestedScope<'a> {
	/// The declared columns of `table` when they are known and closed.
	fn known_columns(&self, table: &str) -> Option<&'a HashSet<String>> {
		self.relation_columns.get(table).and_then(Option::as_ref)
	}
}

fn collect_targets_columns(
	targets: &[ResTarget],
	table: &str,
	relation: &QualifiedName,
	alias: Option<&str>,
	scope: &NestedScope<'_>,
) -> Option<Vec<String>> {
	let mut c =
		TargetColumnCollector::new(table, relation, alias, false, scope.known_columns(table))
			.with_relation_columns(scope.relation_columns, scope.ctes, scope.active_db);
	for t in targets {
		c.visit_expr(&t.expr);
	}
	if c.has_wildcard || c.columns.is_empty() {
		None
	} else {
		Some(c.columns)
	}
}

struct JoinedTableOccurrence {
	table: String,
	relation: QualifiedName,
	alias: Option<TableAlias>,
	using_columns: Vec<String>,
	natural_joined: bool,
}

fn collect_joined_base_tables(
	tref: &TableRef,
	ctes: &HashSet<String>,
	active_db: Option<&str>,
	out: &mut Vec<JoinedTableOccurrence>,
) {
	match tref {
		TableRef::Table {
			name,
			alias,
			..
		} => {
			if let Some(table) = resolve_user_table(&name.parts, ctes, active_db) {
				out.push(JoinedTableOccurrence {
					table,
					relation: name.clone(),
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
			collect_joined_base_tables(left, ctes, active_db, out);
			collect_joined_base_tables(right, ctes, active_db, out);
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
		}
		| TableRef::Function {
			..
		}
		| TableRef::GraphTable {
			..
		}
		| TableRef::JsonTable(_) => {}
	}
}

fn visit_from_clauses_for_joined_table(tref: &TableRef, c: &mut TargetColumnCollector<'_>) {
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
			lateral: true,
			query,
			..
		} => {
			let empty = HashSet::new();
			c.visit_subquery(query, &empty);
		}
		TableRef::Function {
			function,
			..
		} => c.visit_expr(function),
		TableRef::JsonTable(jt) => c.visit_expr(&jt.context_item),
		TableRef::Table {
			..
		}
		| TableRef::Subquery {
			lateral: false,
			..
		}
		| TableRef::GraphTable {
			..
		} => {}
	}
}

/// Return true only when `expr` is a bare unqualified `ColumnRef` naming an explicit `SELECT`
/// output alias that is confirmed not to be a real input column of the target table.
///
/// PostgreSQL resolves ambiguous simple names in `GROUP BY` as input columns, never resolves
/// output aliases inside compound expressions, and never resolves output aliases in `HAVING`.
/// When `known_target_columns` is `None` (schemaless table), this fails closed (`false`).
fn is_non_input_output_alias(
	expr: &PgExpr,
	output_aliases: &HashSet<String>,
	known_target_columns: Option<&HashSet<String>>,
) -> bool {
	let PgExpr::ColumnRef(col) = expr else {
		return false;
	};
	if col.fields.len() != 1 || col.fields[0] == "*" {
		return false;
	}
	let lc = col.fields[0].to_ascii_lowercase();
	if !output_aliases.contains(&lc) || lc == "id" {
		return false;
	}
	known_target_columns.is_some_and(|known| !has_column(known, &lc))
}

/// Whether the declared columns `known` hold `name`, ignoring ASCII case: a check that a name may
/// be a column of the table, which errs towards yes.
fn has_column(known: &HashSet<String>, name: &str) -> bool {
	known.iter().any(|column| column.eq_ignore_ascii_case(name))
}

fn visit_select_group_having_order(
	select: &SelectStmt,
	c: &mut TargetColumnCollector<'_>,
	known_target_columns: Option<&HashSet<String>>,
) {
	let output_aliases: HashSet<String> = select
		.targets
		.iter()
		.filter_map(|t| t.alias.as_ref().map(|a| a.to_ascii_lowercase()))
		.collect();
	for g in &select.group_by {
		if !is_non_input_output_alias(g, &output_aliases, known_target_columns) {
			c.visit_expr(g);
		}
	}
	// PostgreSQL HAVING does not resolve SELECT output aliases; always visit it for input columns.
	if let Some(h) = &select.having {
		c.visit_expr(h);
	}
	for o in &select.order_by {
		if !is_non_input_output_alias(&o.expr, &output_aliases, known_target_columns) {
			c.visit_expr(&o.expr);
		}
	}
	if let Some(lim) = &select.limit {
		c.visit_expr(lim);
	}
	if let Some(off) = &select.offset {
		c.visit_expr(off);
	}
}

fn collect_joined_select_referenced_columns(
	select: &SelectStmt,
	table: &str,
	relation: &QualifiedName,
	alias: Option<&str>,
	using_columns: &[String],
	scope: &NestedScope<'_>,
) -> Option<Vec<String>> {
	let known_target_columns = scope.known_columns(table);
	let mut c = TargetColumnCollector::new(table, relation, alias, true, known_target_columns)
		.with_relation_columns(scope.relation_columns, scope.ctes, scope.active_db);
	for col in using_columns {
		c.visit_unqualified_name(col);
	}
	for tref in &select.from {
		visit_from_clauses_for_joined_table(tref, &mut c);
	}
	if let Some(DistinctClause::On(exprs)) = &select.distinct {
		for e in exprs {
			c.visit_expr(e);
		}
	}
	for t in &select.targets {
		c.visit_expr(&t.expr);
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
	table: &str,
	relation: &QualifiedName,
	alias: Option<&str>,
	scope: &NestedScope<'_>,
) -> Option<Vec<String>> {
	let known_target_columns = scope.known_columns(table);
	let mut c = TargetColumnCollector::new(table, relation, alias, false, known_target_columns)
		.with_relation_columns(scope.relation_columns, scope.ctes, scope.active_db);
	if let Some(DistinctClause::On(exprs)) = &select.distinct {
		for e in exprs {
			c.visit_expr(e);
		}
	}
	for t in &select.targets {
		c.visit_expr(&t.expr);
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

/// Build an `IF !((SELECT VALUE <pred> FROM ONLY $__rls_row) == true) { THROW <msg>; }` guard.
fn build_single_rls_guard(pred_surql: SurqlExpr, msg: &str) -> SurqlExpr {
	let select_val = SurqlExpr::Select(Box::new(SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: pred_surql,
			alias: None,
		})),
		omit: Vec::new(),
		only: true,
		what: vec![SurqlExpr::Param(Param::from("__rls_row".to_owned()))],
		with: None,
		cond: None,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: SurqlExpr::Literal(SurqlLiteral::None),
		timeout: SurqlExpr::Literal(SurqlLiteral::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let is_true = SurqlExpr::Binary {
		left: Box::new(select_val),
		op: BinaryOperator::Equal,
		right: Box::new(SurqlExpr::Literal(SurqlLiteral::Bool(true))),
	};
	let not_true = SurqlExpr::Prefix {
		op: PrefixOperator::Not,
		expr: Box::new(is_true),
	};
	let throw_expr =
		SurqlExpr::Throw(Box::new(SurqlExpr::Literal(SurqlLiteral::String(Strand::from(msg)))));
	SurqlExpr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(not_true, SurqlExpr::Block(Box::new(Block(vec![throw_expr]))))],
		close: None,
	}))
}

fn param_field(param: &str, field: &str) -> SurqlExpr {
	SurqlExpr::Idiom(Idiom(vec![
		Part::Start(SurqlExpr::Param(Param::from(param.to_owned()))),
		Part::Field(Strand::from(field)),
	]))
}

/// Build the SurrealQL `FOR ... IN $__rls_rows { ... THROW ... }` guard expression for an active
/// RLS `WITH CHECK` predicate (and, for `INSERT ... ON CONFLICT DO UPDATE`, `UPDATE USING` on
/// `$before` plus `UPDATE WITH CHECK` on `$after`).
pub(crate) fn build_rls_foreach_check(
	check: &RlsWriteCheck,
	catalog: &dyn BinderCatalog,
) -> anyhow::Result<SurqlExpr> {
	let check_surql = surrealdb_sqlplan::lower_pgsql_check_condition(
		&check.check_expr,
		&check.relation,
		None,
		&check.table,
		catalog,
	)
	.map_err(|e| anyhow::anyhow!("PostgreSQL RLS WITH CHECK lowering error: {e}"))?;
	let check_msg =
		format!("new row violates row-level security policy for table \"{}\"", check.table);

	let Some(cu) = &check.conflict_update else {
		let guard = build_single_rls_guard(check_surql, &check_msg);
		return Ok(SurqlExpr::Foreach(Box::new(ForeachStatement {
			param: Param::from("__rls_row".to_owned()),
			range: SurqlExpr::Param(Param::from("__rls_rows".to_owned())),
			block: Block(vec![guard]),
		})));
	};

	let using_surql = surrealdb_sqlplan::lower_pgsql_check_condition(
		&cu.using_expr,
		&check.relation,
		None,
		&check.table,
		catalog,
	)
	.map_err(|e| anyhow::anyhow!("PostgreSQL RLS UPDATE USING lowering error: {e}"))?;
	let upd_check_surql = surrealdb_sqlplan::lower_pgsql_check_condition(
		&cu.check_expr,
		&check.relation,
		None,
		&check.table,
		catalog,
	)
	.map_err(|e| anyhow::anyhow!("PostgreSQL RLS UPDATE WITH CHECK lowering error: {e}"))?;
	let using_msg = format!(
		"new row violates row-level security policy (USING expression) for table \"{}\"",
		check.table
	);

	// `$__rls_pair` holds `{ __rls_before: $before, __rls_after: $after }`.
	// - When `__rls_before` is `NONE`, the row took the INSERT branch -> check `INSERT WITH CHECK`.
	// - Otherwise, the row took the conflict-UPDATE branch -> check `UPDATE USING` against
	//   `__rls_before` and `UPDATE WITH CHECK` against `__rls_after`.
	let is_new_insert = SurqlExpr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("type::is_none".to_owned()),
		arguments: vec![param_field("__rls_pair", "__rls_before")],
	}));
	let let_row = |field: &str| {
		SurqlExpr::Let(Box::new(SetStatement {
			name: Strand::from("__rls_row"),
			what: param_field("__rls_pair", field),
			kind: None,
		}))
	};
	let insert_branch = SurqlExpr::Block(Box::new(Block(vec![
		let_row("__rls_after"),
		build_single_rls_guard(check_surql, &check_msg),
	])));
	let conflict_update_branch = SurqlExpr::Block(Box::new(Block(vec![
		let_row("__rls_before"),
		build_single_rls_guard(using_surql, &using_msg),
		let_row("__rls_after"),
		build_single_rls_guard(upd_check_surql, &check_msg),
	])));
	let branch = SurqlExpr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(is_new_insert, insert_branch)],
		close: Some(conflict_update_branch),
	}));
	Ok(SurqlExpr::Foreach(Box::new(ForeachStatement {
		param: Param::from("__rls_pair".to_owned()),
		range: SurqlExpr::Param(Param::from("__rls_rows".to_owned())),
		block: Block(vec![branch]),
	})))
}

/// Build an [`RlsPlanCheck`] for plan-based writes (`INSERT ... SELECT`, `UPDATE ... FROM`).
pub(crate) fn build_rls_plan_check(
	check: &RlsWriteCheck,
	catalog: &dyn BinderCatalog,
) -> anyhow::Result<RlsPlanCheck> {
	let check_stmt = build_rls_foreach_check(check, catalog)?;
	Ok(RlsPlanCheck {
		check_stmt,
		capture_before_after: check.conflict_update.is_some(),
	})
}

/// Replace the `output` clause of every target `Insert` / `Update` write inside `expr` (including
/// the `Insert` and `Update` branches of a conditional `ON CONFLICT DO UPDATE WHERE` block) with
/// `replacement`, returning the original `output` clause.
fn replace_write_outputs(expr: &mut SurqlExpr, replacement: &Output) -> Option<Output> {
	if let SurqlExpr::Insert(ins) = expr {
		ins.output.replace(replacement.clone())
	} else if let SurqlExpr::Update(upd) = expr {
		upd.output.replace(replacement.clone())
	} else if let SurqlExpr::Block(block) = expr {
		let mut orig = None;
		for stmt in &mut block.0 {
			if let Some(found) = replace_write_outputs(stmt, replacement)
				&& orig.is_none()
			{
				orig = Some(found);
			}
		}
		orig
	} else if let SurqlExpr::IfElse(ifelse) = expr {
		let mut orig = None;
		for (_, branch) in &mut ifelse.exprs {
			if let Some(found) = replace_write_outputs(branch, replacement)
				&& orig.is_none()
			{
				orig = Some(found);
			}
		}
		if let Some(close) = &mut ifelse.close
			&& let Some(found) = replace_write_outputs(close, replacement)
			&& orig.is_none()
		{
			orig = Some(found);
		}
		orig
	} else if let SurqlExpr::Let(set) = expr {
		replace_write_outputs(&mut set.what, replacement)
	} else if let SurqlExpr::FunctionCall(call) = expr {
		let mut orig = None;
		for arg in &mut call.arguments {
			if let Some(found) = replace_write_outputs(arg, replacement)
				&& orig.is_none()
			{
				orig = Some(found);
			}
		}
		orig
	} else {
		None
	}
}

/// Wrap a lowered SurrealQL `INSERT` or `UPDATE` expression with an atomic RLS `WITH CHECK` guard.
///
/// The inner write is switched to `RETURN AFTER` (or `{ __rls_before: $before, __rls_after: $after
/// }` for `INSERT ... ON CONFLICT DO UPDATE`) so every stored column of the written row is visible
/// to the policy predicate; if all written rows satisfy the policy, the original `Output`
/// projection (e.g. `RETURNING ...` or count-only) is applied over the post-write rows.
pub(crate) fn wrap_write_with_rls_check(
	mut write_expr: SurqlExpr,
	check: &RlsWriteCheck,
	catalog: &dyn BinderCatalog,
) -> anyhow::Result<SurqlExpr> {
	let capture_before_after = check.conflict_update.is_some();
	let replacement = if capture_before_after {
		rls_before_after_output()
	} else {
		Output::After
	};
	let orig_output = replace_write_outputs(&mut write_expr, &replacement);
	let let_rows = SurqlExpr::Let(Box::new(SetStatement {
		name: Strand::from("__rls_rows"),
		what: write_expr,
		kind: None,
	}));
	let foreach = build_rls_foreach_check(check, catalog)?;
	let mut stmts = vec![let_rows, foreach];
	if capture_before_after {
		stmts.push(rls_unwrap_after_stmt());
	}
	let ret = SurqlExpr::Return(Box::new(OutputStatement {
		what: project_rls_output(orig_output),
		fetch: None,
	}));
	stmts.push(ret);
	Ok(SurqlExpr::Block(Box::new(Block(stmts))))
}
