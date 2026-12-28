//! Cross-database reference analysis for single MySQL statements spanning multiple databases.
//!
//! A single MySQL `SELECT`, `EXPLAIN SELECT`, `INSERT`, `REPLACE`, `UPDATE`, `DELETE`, or
//! `CREATE TABLE ... AS SELECT` may read tables from one or more databases other than the
//! connection's active database (and write to a table in either the active database or another
//! database in the same namespace).
//!
//! Pure single-database DDL (`CREATE TABLE` without `AS SELECT`, `DROP TABLE`, `TRUNCATE TABLE`)
//! stays on [`super::other_database_of`].

use std::collections::HashSet;

use anyhow::Result;
use surrealdb_mysql::ast::expr::{Expr, WindowSpec};
use surrealdb_mysql::ast::stmt::{
	DeleteStmt, InsertStmt, JoinCondition, QualifiedName, ReplaceStmt, SelectItem, SelectStmt,
	Statement, TableRef, UpdateStmt, WithClause,
};

/// A table residing in a database other than `exec_db` whose rows are pre-read inside the same KV
/// transaction and bound to an internal parameter (`$__surreal_xdb_N`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignTableRead {
	/// Parameter name bound into query variables (without leading `$`).
	pub param: String,
	/// Database name containing `table`.
	pub database: String,
	/// Table name inside `database`.
	pub table: String,
}

/// Execution plan metadata for a single MySQL statement referencing tables in one or more
/// databases other than the connection's active database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrossDbPlan {
	/// Database in which the main lowered statement executes.
	pub exec_db: String,
	/// Connection's active database when `exec_db` differs from it, so `DATABASE()`/`SCHEMA()`
	/// and unqualified read tables still resolve against the connection's database.
	pub connection_db: Option<String>,
	/// All distinct non-system databases referenced by the statement, in first-seen order.
	pub databases: Vec<String>,
	/// All distinct `(db, table)` pairs that must exist before execution (excludes the target of
	/// `CREATE TABLE ... AS SELECT`).
	pub required_tables: Vec<(String, String)>,
	/// Read tables outside `exec_db` whose rows are pre-read in the same transaction.
	pub foreign_reads: Vec<ForeignTableRead>,
	/// Whether the statement references connection-local catalogs (`information_schema`,
	/// `performance_schema`, or system catalogs).
	pub uses_connection_catalog: bool,
	/// Whether every referenced table lives in a single foreign database (`foreign_reads` is empty
	/// and no connection-local catalogs or `DATABASE()`/`SCHEMA()` functions are referenced).
	pub single_foreign_db: bool,
}

impl CrossDbPlan {
	/// Distinct tables belonging to `database` (matched ASCII case-insensitively) referenced by
	/// this statement.
	pub fn tables_in(&self, database: &str) -> Vec<String> {
		let mut out = Vec::new();
		for (db, tbl) in &self.required_tables {
			if db.eq_ignore_ascii_case(database) && !out.iter().any(|existing| existing == tbl) {
				out.push(tbl.clone());
			}
		}
		out
	}
}

/// Returns `true` when `stmts` is a single MySQL DML/query statement handled by cross-database
/// execution relative to `current_db`.
pub fn is_cross_db_statement(stmts: &[Statement], current_db: &str) -> bool {
	analyze_cross_db(stmts, Some(current_db)).ok().flatten().is_some()
}

/// Analyze a single `SelectStmt` for cross-database table references (used by
/// `Datastore::mysql_catalog` when describing result columns for `mywire`).
pub fn analyze_select_cross_db(select: &SelectStmt, current: Option<&str>) -> Option<CrossDbPlan> {
	let current = current?;
	let mut col = Collector::new(current);
	col.visit_select(select, &HashSet::new());
	build_select_plan(current, col)
}

/// Analyze parsed MySQL statements for cross-database DML/query execution.
///
/// Returns:
/// - `Ok(None)` when the request stays within `current`, has no current database, or is pure DDL /
///   `TRUNCATE` handled by [`super::other_database_of`].
/// - `Err(_)` when a multi-statement batch mixes in another database or a write targets multiple
///   databases at once.
/// - `Ok(Some(plan))` for a single DML/query/`CREATE TABLE ... AS SELECT` statement referencing at
///   least one table in a database other than `current`.
pub fn analyze_cross_db(stmts: &[Statement], current: Option<&str>) -> Result<Option<CrossDbPlan>> {
	let Some(current) = current else {
		return Ok(None);
	};
	if stmts.is_empty() {
		return Ok(None);
	}
	if stmts.len() > 1 {
		for stmt in stmts {
			if statement_touches_other_db(stmt, current) {
				anyhow::bail!(
					"MySQL DDL lowering error: unsupported statement: a table of another \
					 database in a request of several statements, where a statement of one runs \
					 only as the statement of its request"
				);
			}
		}
		return Ok(None);
	}

	match &stmts[0] {
		Statement::Select(select) => {
			let mut col = Collector::new(current);
			col.visit_select(select, &HashSet::new());
			Ok(build_select_plan(current, col))
		}
		Statement::Explain(explain) => {
			let Statement::Select(select) = &*explain.statement else {
				return Ok(None);
			};
			let mut col = Collector::new(current);
			col.visit_select(select, &HashSet::new());
			Ok(build_select_plan(current, col))
		}
		Statement::Insert(insert) => Ok(analyze_insert(current, insert)),
		Statement::Replace(replace) => Ok(analyze_replace(current, replace)),
		Statement::Update(update) => analyze_update(current, update),
		Statement::Delete(delete) => Ok(analyze_delete(current, delete)),
		Statement::CreateTable(create) if create.query.is_some() => {
			let Some(query) = create.query.as_deref() else {
				return Ok(None);
			};
			let Some((target_db, _target_tbl)) = resolve_target(&create.name, current) else {
				return Ok(None);
			};
			let mut col = Collector::new(current);
			col.visit_select(query, &HashSet::new());
			let touches_other =
				!target_db.eq_ignore_ascii_case(current) || col.has_other_than(current);
			if !touches_other {
				return Ok(None);
			}
			Ok(Some(build_write_plan(current, target_db, None, &col)))
		}
		Statement::CreateTable(_)
		| Statement::DropTable(_)
		| Statement::Truncate(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateIndex(_)
		| Statement::DropIndex(_)
		| Statement::CreateView(_)
		| Statement::DropView(_)
		| Statement::AlterTable(_)
		| Statement::RenameTable {
			..
		}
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
		| Statement::Transaction(_) => Ok(None),
	}
}

fn statement_touches_other_db(stmt: &Statement, current: &str) -> bool {
	match stmt {
		Statement::Select(select) => {
			let mut col = Collector::new(current);
			col.visit_select(select, &HashSet::new());
			col.has_other_than(current)
		}
		Statement::Explain(explain) => statement_touches_other_db(&explain.statement, current),
		Statement::Insert(insert) => analyze_insert(current, insert).is_some(),
		Statement::Replace(replace) => analyze_replace(current, replace).is_some(),
		Statement::Update(update) => {
			matches!(analyze_update(current, update), Ok(Some(_)) | Err(_))
		}
		Statement::Delete(delete) => analyze_delete(current, delete).is_some(),
		Statement::CreateTable(create) if create.query.is_some() => {
			let target_other = resolve_target(&create.name, current)
				.is_some_and(|(db, _)| !db.eq_ignore_ascii_case(current));
			if target_other {
				return true;
			}
			let mut col = Collector::new(current);
			if let Some(q) = create.query.as_deref() {
				col.visit_select(q, &HashSet::new());
			}
			col.has_other_than(current)
		}
		Statement::CreateTable(_)
		| Statement::DropTable(_)
		| Statement::Truncate(_)
		| Statement::CreateDatabase(_)
		| Statement::DropDatabase(_)
		| Statement::CreateIndex(_)
		| Statement::DropIndex(_)
		| Statement::CreateView(_)
		| Statement::DropView(_)
		| Statement::AlterTable(_)
		| Statement::RenameTable {
			..
		}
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
		| Statement::Transaction(_) => false,
	}
}

fn analyze_insert(current: &str, insert: &InsertStmt) -> Option<CrossDbPlan> {
	let (target_db, target_tbl) = resolve_target(&insert.table, current)?;
	let mut col = Collector::new(current);
	if let Some(query) = insert.query.as_deref() {
		col.visit_select(query, &HashSet::new());
	}
	for row in &insert.values {
		for expr in row {
			col.visit_expr(expr, &HashSet::new());
		}
	}
	for (_, expr) in &insert.on_duplicate_key_update {
		col.visit_expr(expr, &HashSet::new());
	}
	let touches_other = !target_db.eq_ignore_ascii_case(current) || col.has_other_than(current);
	if !touches_other {
		return None;
	}
	Some(build_write_plan(current, target_db, Some(target_tbl), &col))
}

fn analyze_replace(current: &str, replace: &ReplaceStmt) -> Option<CrossDbPlan> {
	let (target_db, target_tbl) = resolve_target(&replace.table, current)?;
	let mut col = Collector::new(current);
	if let Some(query) = replace.query.as_deref() {
		col.visit_select(query, &HashSet::new());
	}
	for row in &replace.values {
		for expr in row {
			col.visit_expr(expr, &HashSet::new());
		}
	}
	let touches_other = !target_db.eq_ignore_ascii_case(current) || col.has_other_than(current);
	if !touches_other {
		return None;
	}
	Some(build_write_plan(current, target_db, Some(target_tbl), &col))
}

fn analyze_update(current: &str, update: &UpdateStmt) -> Result<Option<CrossDbPlan>> {
	let mut targets = Vec::new();
	collect_table_ref_names(&update.table, &mut targets);
	let mut target_dbs: Vec<(String, String)> = Vec::new();
	for name in targets {
		if let Some((db, tbl)) = resolve_target(name, current) {
			target_dbs.push((db, tbl));
		}
	}
	let Some((target_db, target_tbl)) = target_dbs.first().cloned() else {
		return Ok(None);
	};
	if target_dbs.iter().any(|(db, _)| !db.eq_ignore_ascii_case(&target_db)) {
		anyhow::bail!(
			"MySQL UPDATE lowering error: unsupported statement: updating tables across multiple \
			 databases in one UPDATE is not supported"
		);
	}
	let mut col = Collector::new(current);
	let ctes = col.visit_with(update.with.as_ref(), &HashSet::new());
	for (_, expr) in &update.assignments {
		col.visit_expr(expr, &ctes);
	}
	if let Some(w) = &update.where_clause {
		col.visit_expr(w, &ctes);
	}
	for ord in &update.order_by {
		col.visit_expr(&ord.expr, &ctes);
	}
	let touches_other = !target_db.eq_ignore_ascii_case(current) || col.has_other_than(current);
	if !touches_other {
		return Ok(None);
	}
	Ok(Some(build_write_plan(current, target_db, Some(target_tbl), &col)))
}

fn analyze_delete(current: &str, delete: &DeleteStmt) -> Option<CrossDbPlan> {
	let (target_db, target_tbl) = resolve_target(&delete.table, current)?;
	let mut col = Collector::new(current);
	let ctes = col.visit_with(delete.with.as_ref(), &HashSet::new());
	if let Some(w) = &delete.where_clause {
		col.visit_expr(w, &ctes);
	}
	for ord in &delete.order_by {
		col.visit_expr(&ord.expr, &ctes);
	}
	let touches_other = !target_db.eq_ignore_ascii_case(current) || col.has_other_than(current);
	if !touches_other {
		return None;
	}
	Some(build_write_plan(current, target_db, Some(target_tbl), &col))
}

fn build_select_plan(current: &str, col: Collector<'_>) -> Option<CrossDbPlan> {
	if !col.has_other_than(current) {
		return None;
	}
	// When every referenced table resides in one single foreign database and the query does not
	// call DATABASE()/SCHEMA() or read connection-local catalogs, run directly in that database
	// with zero row materialization so B-tree indexes apply directly.
	let distinct_dbs = distinct_databases(&col.read_tables);
	let single_foreign_db = distinct_dbs.len() == 1
		&& !distinct_dbs[0].eq_ignore_ascii_case(current)
		&& !col.uses_connection_catalog
		&& !col.uses_db_function;

	if single_foreign_db {
		let exec_db = distinct_dbs[0].clone();
		return Some(CrossDbPlan {
			exec_db,
			connection_db: Some(current.to_owned()),
			databases: distinct_dbs,
			required_tables: col.read_tables,
			foreign_reads: Vec::new(),
			uses_connection_catalog: false,
			single_foreign_db: true,
		});
	}

	let exec_db = current.to_owned();
	let mut databases = Vec::new();
	// Check foreign databases first (so an unauthorized foreign DB fails immediately on auth),
	// then ensure every distinct referenced database is listed once.
	for (db, _) in &col.read_tables {
		if !databases.iter().any(|existing: &String| existing.eq_ignore_ascii_case(db)) {
			databases.push(db.clone());
		}
	}
	let foreign_reads = build_foreign_reads(&exec_db, &col.read_tables);
	Some(CrossDbPlan {
		exec_db,
		connection_db: None,
		databases,
		required_tables: col.read_tables,
		foreign_reads,
		uses_connection_catalog: col.uses_connection_catalog,
		single_foreign_db: false,
	})
}

fn build_write_plan(
	current: &str,
	target_db: String,
	required_target_tbl: Option<String>,
	col: &Collector<'_>,
) -> CrossDbPlan {
	let mut required_tables: Vec<(String, String)> = Vec::new();
	let mut databases: Vec<String> = Vec::new();
	databases.push(target_db.clone());
	if let Some(target_tbl) = required_target_tbl {
		required_tables.push((target_db.clone(), target_tbl));
	}
	for (db, tbl) in &col.read_tables {
		if !databases.iter().any(|existing| existing.eq_ignore_ascii_case(db)) {
			databases.push(db.clone());
		}
		if !required_tables.iter().any(|(edb, etbl)| edb.eq_ignore_ascii_case(db) && etbl == tbl) {
			required_tables.push((db.clone(), tbl.clone()));
		}
	}
	let foreign_reads = build_foreign_reads(&target_db, &col.read_tables);
	let single_foreign_db = foreign_reads.is_empty()
		&& !target_db.eq_ignore_ascii_case(current)
		&& !col.uses_db_function;
	let connection_db = (!target_db.eq_ignore_ascii_case(current)).then(|| current.to_owned());

	CrossDbPlan {
		exec_db: target_db,
		connection_db,
		databases,
		required_tables,
		foreign_reads,
		uses_connection_catalog: col.uses_connection_catalog,
		single_foreign_db,
	}
}

fn build_foreign_reads(exec_db: &str, read_tables: &[(String, String)]) -> Vec<ForeignTableRead> {
	let mut reads = Vec::new();
	for (db, tbl) in read_tables {
		if db.eq_ignore_ascii_case(exec_db) {
			continue;
		}
		if reads
			.iter()
			.any(|r: &ForeignTableRead| r.database.eq_ignore_ascii_case(db) && r.table == *tbl)
		{
			continue;
		}
		let param = format!("__surreal_xdb_{}", reads.len());
		reads.push(ForeignTableRead {
			param,
			database: db.clone(),
			table: tbl.clone(),
		});
	}
	reads
}

fn distinct_databases(tables: &[(String, String)]) -> Vec<String> {
	let mut dbs: Vec<String> = Vec::new();
	for (db, _) in tables {
		if !dbs.iter().any(|existing| existing.eq_ignore_ascii_case(db)) {
			dbs.push(db.clone());
		}
	}
	dbs
}

fn resolve_target(name: &QualifiedName, current: &str) -> Option<(String, String)> {
	match name.parts.as_slice() {
		[table] => Some((current.to_owned(), table.clone())),
		[database, table]
			if !surrealdb_sqlplan::binder::mysql::is_connection_catalog(database, table) =>
		{
			Some((database.clone(), table.clone()))
		}
		_ => None,
	}
}

fn collect_table_ref_names<'a>(tr: &'a TableRef, out: &mut Vec<&'a QualifiedName>) {
	match tr {
		TableRef::Table {
			name,
			..
		} => out.push(name),
		TableRef::Join {
			left,
			right,
			..
		} => {
			collect_table_ref_names(left, out);
			collect_table_ref_names(right, out);
		}
		TableRef::Subquery {
			..
		} => {}
	}
}

struct Collector<'a> {
	current: &'a str,
	read_tables: Vec<(String, String)>,
	uses_connection_catalog: bool,
	uses_db_function: bool,
}

impl<'a> Collector<'a> {
	fn new(current: &'a str) -> Self {
		Self {
			current,
			read_tables: Vec::new(),
			uses_connection_catalog: false,
			uses_db_function: false,
		}
	}

	fn has_other_than(&self, db: &str) -> bool {
		self.read_tables.iter().any(|(found, _)| !found.eq_ignore_ascii_case(db))
	}

	fn record_table(&mut self, name: &QualifiedName, ctes: &HashSet<String>) {
		match name.parts.as_slice() {
			[table] => {
				if ctes.contains(&table.to_ascii_lowercase()) {
					return;
				}
				self.push_read(self.current.to_owned(), table.clone());
			}
			[database, table] => {
				if surrealdb_sqlplan::binder::mysql::is_connection_catalog(database, table) {
					self.uses_connection_catalog = true;
					return;
				}
				self.push_read(database.clone(), table.clone());
			}
			_ => {}
		}
	}

	fn push_read(&mut self, db: String, table: String) {
		if !self
			.read_tables
			.iter()
			.any(|(edb, etbl)| edb.eq_ignore_ascii_case(&db) && etbl == &table)
		{
			self.read_tables.push((db, table));
		}
	}

	fn visit_with(
		&mut self,
		with: Option<&WithClause>,
		outer_ctes: &HashSet<String>,
	) -> HashSet<String> {
		let mut ctes = outer_ctes.clone();
		if let Some(with) = with {
			for cte in &with.ctes {
				let folded = cte.name.to_ascii_lowercase();
				if with.recursive {
					ctes.insert(folded.clone());
				}
				self.visit_select(&cte.query, &ctes);
				ctes.insert(folded);
			}
		}
		ctes
	}

	fn visit_select(&mut self, sel: &SelectStmt, outer_ctes: &HashSet<String>) {
		let ctes = self.visit_with(sel.with.as_ref(), outer_ctes);
		if let Some(group) = sel.group.as_deref() {
			self.visit_select(group, &ctes);
		}
		for item in &sel.projection {
			match item {
				SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {}
				SelectItem::Expr {
					expr,
					..
				} => self.visit_expr(expr, &ctes),
			}
		}
		if let Some(from) = &sel.from {
			self.visit_table_ref(from, &ctes);
		}
		if let Some(w) = &sel.where_clause {
			self.visit_expr(w, &ctes);
		}
		for g in &sel.group_by {
			self.visit_expr(g, &ctes);
		}
		if let Some(h) = &sel.having {
			self.visit_expr(h, &ctes);
		}
		for win in &sel.window {
			self.visit_window_spec(&win.spec, &ctes);
		}
		for ord in &sel.order_by {
			self.visit_expr(&ord.expr, &ctes);
		}
		if let Some(set_op) = &sel.set_op {
			self.visit_select(&set_op.right, &ctes);
		}
	}

	fn visit_table_ref(&mut self, tr: &TableRef, ctes: &HashSet<String>) {
		match tr {
			TableRef::Table {
				name,
				..
			} => self.record_table(name, ctes),
			TableRef::Subquery {
				subquery,
				..
			} => self.visit_select(subquery, ctes),
			TableRef::Join {
				left,
				right,
				condition,
				..
			} => {
				self.visit_table_ref(left, ctes);
				self.visit_table_ref(right, ctes);
				if let Some(JoinCondition::On(expr)) = condition {
					self.visit_expr(expr, ctes);
				}
			}
		}
	}

	fn visit_window_spec(&mut self, spec: &WindowSpec, ctes: &HashSet<String>) {
		for e in &spec.partition_by {
			self.visit_expr(e, ctes);
		}
		for o in &spec.order_by {
			self.visit_expr(&o.expr, ctes);
		}
	}

	fn visit_expr(&mut self, expr: &Expr, ctes: &HashSet<String>) {
		match expr {
			Expr::Literal(_, _)
			| Expr::ColumnRef(_)
			| Expr::UserVar(_, _)
			| Expr::SystemVar {
				..
			}
			| Expr::Param(_, _) => {}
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
			} => self.visit_expr(expr, ctes),
			Expr::BinaryOp {
				left,
				right,
				..
			} => {
				self.visit_expr(left, ctes);
				self.visit_expr(right, ctes);
			}
			Expr::FunctionCall {
				name,
				args,
				over,
				..
			} => {
				if name.eq_ignore_ascii_case("database")
					|| name.eq_ignore_ascii_case("schema")
					|| name.eq_ignore_ascii_case("current_database")
				{
					self.uses_db_function = true;
				}
				for arg in args {
					self.visit_expr(arg, ctes);
				}
				if let Some(win) = over.as_deref() {
					self.visit_window_spec(win, ctes);
				}
			}
			Expr::Case {
				operand,
				branches,
				else_expr,
				..
			} => {
				if let Some(op) = operand.as_deref() {
					self.visit_expr(op, ctes);
				}
				for b in branches {
					self.visit_expr(&b.when, ctes);
					self.visit_expr(&b.then, ctes);
				}
				if let Some(e) = else_expr.as_deref() {
					self.visit_expr(e, ctes);
				}
			}
			Expr::InList {
				expr,
				list,
				..
			} => {
				self.visit_expr(expr, ctes);
				for item in list {
					self.visit_expr(item, ctes);
				}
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
				self.visit_expr(expr, ctes);
				self.visit_select(subquery, ctes);
			}
			Expr::Between {
				expr,
				low,
				high,
				..
			} => {
				self.visit_expr(expr, ctes);
				self.visit_expr(low, ctes);
				self.visit_expr(high, ctes);
			}
			Expr::Exists {
				subquery,
				..
			}
			| Expr::Subquery {
				subquery,
				..
			} => self.visit_select(subquery, ctes),
			Expr::MatchAgainst {
				query,
				..
			} => self.visit_expr(query, ctes),
		}
	}
}
