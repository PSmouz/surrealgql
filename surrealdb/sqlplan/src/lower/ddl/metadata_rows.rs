//! Keeping the rows of the metadata table ([`crate::catalog::metadata`]) together with the
//! objects they describe.
//!
//! The statements a DDL statement lowers to define and remove tables, events and indexes, and
//! write the rows of the objects that have one. [`settle`] completes them, so that a row never
//! outlives its object through the front ends and never reaches an object that is not the one it
//! was written for:
//!
//! - the definitions of the table of the rows ([`crate::catalog::metadata::schema`]), which are
//!   idempotent, run ahead of the first statement that writes a row;
//! - the rows of every table, event or index that a statement removes are removed with it;
//! - a statement that defines a table, event or index first removes the rows of any earlier object
//!   of that name, unless the same statements write that object's row or define its table anew. A
//!   definition that does nothing when the object exists (`IF NOT EXISTS`) clears only when the
//!   table it defines is not there.
//!
//! A statement over a table that is not there fails, and a database that never wrote a row has no
//! table of rows. What the catalog says about it
//! ([`crate::catalog::BinderCatalog::metadata_table`]) decides how the removals run: when the table
//! is there they run as written, when it is not there there is nothing to remove and they are left
//! out, and when the catalog cannot say they run only if the table is there as the statement runs.
//!
//! The statements stay in the block the lowering built, so the rows change in the transaction that
//! changes the objects, and fail or commit with it.

use std::collections::HashSet;

use surrealdb_expr::expr::statements::IfelseStatement;
use surrealdb_expr::expr::statements::define::{DefineKind, DefineStatement};
use surrealdb_expr::expr::statements::remove::RemoveStatement;
use surrealdb_expr::expr::{Block, Expr, Literal};

use super::{database_table_compared, when_table_is_there};
use crate::catalog::BinderCatalog;
use crate::catalog::metadata::{self, Key, Object, Write};

/// `definitions` with the statements that keep the rows of the objects they define and remove, as
/// the module describes. `catalog` is asked whether the table of rows is there only when a
/// statement has a row to remove. A request that touches no table, event or index and writes no
/// row is returned as it is.
pub(super) fn settle(definitions: Vec<Expr>, catalog: &dyn BinderCatalog) -> Vec<Expr> {
	let mut written = HashSet::new();
	let mut writes_rows = false;
	for definition in &definitions {
		collect_writes(definition, &mut written, &mut writes_rows);
	}
	let mut settled = Settled {
		written,
		created: HashSet::new(),
		catalog,
	};
	let mut out = settled.list(definitions);
	if writes_rows {
		out.splice(0..0, metadata::schema::definitions());
	}
	// A definition answers nothing, and the block of definitions answers what its last statement
	// does: a statement that keeps rows must not be the last, or it changes the answer.
	if out.last().is_some_and(keeps_rows) {
		out.push(Expr::Literal(Literal::None));
	}
	out
}

/// Whether `expr` answers what a statement that writes or removes rows of the metadata table
/// does: it is such a statement, or a block that ends with one, or a conditional whose branches
/// all do.
fn keeps_rows(expr: &Expr) -> bool {
	if metadata::write_of(expr).is_some() {
		return true;
	}
	if let Expr::IfElse(branches) = expr {
		return branches.exprs.iter().all(|(_, body)| keeps_rows(body))
			&& branches.close.as_ref().is_none_or(keeps_rows);
	}
	if let Expr::Block(block) = expr {
		return block.0.last().is_some_and(keeps_rows);
	}
	false
}

/// The keys of the rows `expr` writes, and whether it writes any.
fn collect_writes(expr: &Expr, written: &mut HashSet<Key>, writes_rows: &mut bool) {
	if let Some(Write::Put(key, _)) = metadata::write_of(expr) {
		written.insert(key);
		*writes_rows = true;
	} else if let Expr::Block(block) = expr {
		for inner in &block.0 {
			collect_writes(inner, written, writes_rows);
		}
	} else if let Expr::IfElse(branches) = expr {
		for (_, body) in &branches.exprs {
			collect_writes(body, written, writes_rows);
		}
		if let Some(close) = &branches.close {
			collect_writes(close, written, writes_rows);
		}
	}
}

struct Settled<'a> {
	/// The rows that some statement of the request writes.
	written: HashSet<Key>,
	/// The tables the request defines, with the rows of any earlier table of the name cleared.
	created: HashSet<String>,
	/// What is known of the table of the rows.
	catalog: &'a dyn BinderCatalog,
}

impl Settled<'_> {
	fn list(&mut self, list: Vec<Expr>) -> Vec<Expr> {
		let mut out = Vec::with_capacity(list.len());
		for expr in list {
			self.statement(expr, &mut out);
		}
		out
	}

	fn statement(&mut self, expr: Expr, out: &mut Vec<Expr>) {
		if let Expr::Define(define) = &expr {
			self.before_definition(define, out);
			out.push(expr);
		} else if let Expr::Remove(remove) = &expr {
			let rows = rows_of_removal(remove);
			out.push(expr);
			for row in rows {
				out.extend(self.removal(row));
			}
		} else if matches!(metadata::write_of(&expr), Some(Write::Remove(_))) {
			out.extend(self.removal(expr));
		} else if let Expr::Block(block) = &expr {
			let settled = self.list(block.0.clone());
			out.push(Expr::Block(Box::new(Block(settled))));
		} else if let Expr::IfElse(branches) = &expr {
			let exprs = branches
				.exprs
				.iter()
				.map(|(condition, body)| (condition.clone(), self.nested(body.clone())))
				.collect();
			let close = branches.close.clone().map(|body| self.nested(body));
			out.push(Expr::IfElse(Box::new(IfelseStatement {
				exprs,
				close,
			})));
		} else {
			out.push(expr);
		}
	}

	/// The statements that clear what an earlier object of the name defined, ahead of the
	/// definition `define`.
	fn before_definition(&mut self, define: &DefineStatement, out: &mut Vec<Expr>) {
		if let DefineStatement::Table(table) = define {
			if let Expr::Table(name) = &table.name {
				if let Some(clear) = self.removal(metadata::remove_table(name.as_str())) {
					out.push(if table.kind == DefineKind::IfNotExists {
						when_table_is_absent(name.as_str(), vec![clear])
					} else {
						clear
					});
				}
				self.created.insert(name.as_str().to_owned());
			}
		} else if let DefineStatement::Index(index) = define {
			if let (Expr::Table(table), Expr::Idiom(name)) = (&index.what, &index.name)
				&& let Some(name) = name.field_name()
			{
				self.clear(out, Object::Index, table.as_str(), name, &index.kind);
			}
		} else if let DefineStatement::Event(event) = define
			&& let (Expr::Table(table), Expr::Idiom(name)) = (&event.target_table, &event.name)
			&& let Some(name) = name.field_name()
		{
			self.clear(out, Object::Event, table.as_str(), name, &event.kind);
		}
	}

	/// The body of a branch, settled as a list of its own.
	fn nested(&mut self, body: Expr) -> Expr {
		let mut out = Vec::new();
		self.statement(body, &mut out);
		match <[Expr; 1]>::try_from(out) {
			Ok([only]) => only,
			Err(several) => Expr::Block(Box::new(Block(several))),
		}
	}

	/// Clear the row of the event or index `name` of `table`, which a definition is about to
	/// create.
	fn clear(
		&mut self,
		out: &mut Vec<Expr>,
		object: Object,
		table: &str,
		name: &str,
		kind: &DefineKind,
	) {
		let key = Key {
			object,
			table: table.to_owned(),
			name: name.to_owned(),
		};
		if self.created.contains(table) || self.written.contains(&key) {
			return;
		}
		if let Some(clear) = self.removal(metadata::remove(&key)) {
			out.push(if *kind == DefineKind::IfNotExists {
				when_table_is_absent(table, vec![clear])
			} else {
				clear
			});
		}
	}

	/// The statement `row_statement`, which removes rows, as it runs given what is known of the
	/// table of the rows: as written when it is there, not at all when it is not, and only when it
	/// is there as the statement runs when that is not known.
	fn removal(&self, row_statement: Expr) -> Option<Expr> {
		match self.catalog.metadata_table() {
			Some(true) => Some(row_statement),
			Some(false) => None,
			None => Some(guarded(row_statement)),
		}
	}
}

/// The statements that remove the rows of the table, event, index, or field that `remove` removes.
fn rows_of_removal(remove: &RemoveStatement) -> Vec<Expr> {
	if let RemoveStatement::Table(table) = remove {
		let Expr::Table(name) = &table.name else {
			return Vec::new();
		};
		vec![metadata::remove_table(name.as_str())]
	} else if let RemoveStatement::Index(index) = remove {
		let (Expr::Table(table), Expr::Idiom(name)) = (&index.what, &index.name) else {
			return Vec::new();
		};
		let Some(name) = name.field_name() else {
			return Vec::new();
		};
		vec![metadata::remove(&Key {
			object: Object::Index,
			table: table.as_str().to_owned(),
			name: name.to_owned(),
		})]
	} else if let RemoveStatement::Event(event) = remove {
		let (Expr::Table(table), Expr::Idiom(name)) = (&event.table_name, &event.name) else {
			return Vec::new();
		};
		let Some(name) = name.field_name() else {
			return Vec::new();
		};
		vec![metadata::remove(&Key::event(table.as_str(), name))]
	} else if let RemoveStatement::Field(field) = remove {
		let (Expr::Table(table), Expr::Idiom(name)) = (&field.table_name, &field.name) else {
			return Vec::new();
		};
		let Some(name) = name.field_name() else {
			return Vec::new();
		};
		vec![
			metadata::remove(&Key::field(table.as_str(), name)),
			metadata::remove(&Key::collation(table.as_str(), name)),
		]
	} else {
		Vec::new()
	}
}

/// `row_statement`, which runs only when the table of the rows is there.
fn guarded(row_statement: Expr) -> Expr {
	when_table_is_there(metadata::TABLE, vec![row_statement])
}

/// `exprs`, which run only when the table `table` is not there as the statements run.
fn when_table_is_absent(table: &str, exprs: Vec<Expr>) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			database_table_compared(table, surrealdb_expr::expr::operator::BinaryOperator::Equal),
			Expr::Block(Box::new(Block(exprs))),
		)],
		close: None,
	}))
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::Expr;
	use surrealdb_types::ToSql;

	use super::super::{lower_mysql_ddl_with, lower_pgsql_ddl_with};
	use crate::catalog::MemoryCatalog;

	fn statements_of(exprs: &[Expr]) -> Vec<String> {
		let [Expr::Block(block)] = exprs else {
			return exprs.iter().map(ToSql::to_sql).collect();
		};
		block.0.iter().map(ToSql::to_sql).collect()
	}

	fn pgsql(sql: &str) -> Vec<String> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		statements_of(&lower_pgsql_ddl_with(&stmt, &MemoryCatalog::new()).expect("lowers"))
	}

	fn mysql(sql: &str) -> Vec<String> {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("the text parses");
		statements_of(&lower_mysql_ddl_with(&stmt, &MemoryCatalog::new()).expect("lowers"))
	}

	const GUARD: &str = "IF (INFO FOR DATABASE).tables['__sql_metadata'] != NONE";

	/// The statement that removes every row of the table `table`.
	fn clear_table(table: &str) -> String {
		crate::catalog::metadata::remove_table(table).to_sql()
	}

	#[test]
	fn a_statement_that_neither_defines_nor_removes_a_table_event_or_index_is_not_touched() {
		assert_eq!(pgsql("DROP SEQUENCE s").len(), 1);
		assert_eq!(mysql("CREATE DATABASE d").len(), 1);
	}

	#[test]
	fn an_index_clears_the_row_of_an_earlier_index_of_its_name_when_the_table_of_rows_is_there() {
		assert_eq!(
			pgsql("CREATE INDEX i ON t (a)"),
			[
				format!("{GUARD} {{ DELETE __sql_metadata:['index', 't', 'i'] RETURN NONE }}"),
				"DEFINE INDEX i ON t FIELDS a".to_owned(),
			]
		);
		let statements = mysql("CREATE INDEX i ON t (a)");
		let [.., clear, define] = statements.as_slice() else {
			panic!("{statements:?}");
		};
		assert_eq!(
			clear,
			&format!("{GUARD} {{ DELETE __sql_metadata:['index', 't', 'i'] RETURN NONE }}")
		);
		assert_eq!(define, "DEFINE INDEX i ON t FIELDS a");
	}

	#[test]
	fn an_index_defined_where_it_may_exist_clears_the_row_only_when_the_table_is_not_there() {
		let statements = pgsql("CREATE INDEX IF NOT EXISTS i ON t (a)");
		assert_eq!(
			statements[0],
			format!(
				"IF (INFO FOR DATABASE).tables['t'] = NONE {{ {GUARD} {{ DELETE \
				 __sql_metadata:['index', 't', 'i'] RETURN NONE }} }}"
			)
		);
		assert!(statements[1].starts_with("DEFINE INDEX IF NOT EXISTS i ON t "), "{statements:?}");
	}

	#[test]
	fn a_table_clears_every_row_of_an_earlier_table_of_its_name_and_its_objects_need_no_more() {
		let statements = pgsql("CREATE TABLE t (id integer PRIMARY KEY, b integer UNIQUE)");
		assert!(
			statements[0].starts_with("DEFINE TABLE IF NOT EXISTS __sql_metadata"),
			"{statements:?}"
		);
		assert!(
			statements.iter().any(|text| *text == format!("{GUARD} {{ {} }}", clear_table("t"))),
			"{statements:?}"
		);
		assert!(
			statements
				.iter()
				.any(|text| text.starts_with("UPSERT __sql_metadata:['column-order', 't', 't']")),
			"{statements:?}"
		);
		assert!(
			!statements.iter().any(|text| text.contains("DELETE __sql_metadata:['index'")),
			"{statements:?}"
		);
		let statements = pgsql("CREATE TABLE IF NOT EXISTS t (a integer)");
		assert!(
			statements
				.iter()
				.any(|text| text.starts_with("IF (INFO FOR DATABASE).tables['t'] = NONE {")),
			"{statements:?}"
		);
	}

	#[test]
	fn the_rows_of_a_removed_table_event_or_index_are_removed_after_it() {
		assert_eq!(
			pgsql("DROP TABLE a"),
			[
				"REMOVE TABLE a".to_owned(),
				format!("{GUARD} {{ {} }}", clear_table("a")),
				"NONE".to_owned(),
			]
		);
	}

	#[test]
	fn a_statement_that_writes_a_row_defines_the_table_of_rows_first_and_answers_what_it_did() {
		let statements = pgsql("CREATE TABLE t (v integer, CONSTRAINT c CHECK (v < 9))");
		assert!(
			statements[0].starts_with("DEFINE TABLE IF NOT EXISTS __sql_metadata"),
			"{statements:?}"
		);
		let event =
			statements.iter().position(|s| s.starts_with("DEFINE EVENT c ")).expect("event");
		assert!(statements[event + 1].starts_with("UPSERT __sql_metadata:"), "{statements:?}");
		assert_eq!(statements.last().map(String::as_str), Some("NONE"), "{statements:?}");
		assert_eq!(
			statements.iter().filter(|s| s.starts_with("DEFINE TABLE IF NOT EXISTS __sql")).count(),
			1
		);
	}

	#[test]
	fn a_block_of_removals_that_ends_with_a_row_removal_still_answers_nothing() {
		let mut catalog = MemoryCatalog::new().with_metadata_table(true);
		catalog.add_fulltext_index(
			"t",
			crate::catalog::FulltextIndexInfo {
				name: "fbc".to_owned(),
				columns: vec!["b".to_owned(), "c".to_owned()],
				members: vec!["fbc".to_owned(), "fbc__2".to_owned()],
			},
		);
		let stmt = surrealdb_mysql::parse_statement("DROP INDEX fbc ON t").expect("parses");
		let lowered = lower_mysql_ddl_with(&stmt, &catalog).expect("lowers");
		let text = lowered[0].to_sql();
		assert!(text.contains("REMOVE INDEX fbc__2 ON t"), "{text}");
		assert!(text.ends_with("RETURN NONE; }; NONE; }"), "{text}");
	}

	fn pgsql_over(sql: &str, catalog: &MemoryCatalog) -> Vec<String> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
		statements_of(&lower_pgsql_ddl_with(&stmt, catalog).expect("lowers"))
	}

	#[test]
	fn removals_run_as_written_when_the_catalog_says_the_table_of_rows_is_there() {
		let there = MemoryCatalog::new().with_metadata_table(true);
		assert_eq!(
			pgsql_over("DROP TABLE a", &there),
			["REMOVE TABLE a".to_owned(), clear_table("a"), "NONE".to_owned(),]
		);
		assert_eq!(
			pgsql_over("CREATE INDEX i ON t (a)", &there),
			[
				"DELETE __sql_metadata:['index', 't', 'i'] RETURN NONE".to_owned(),
				"DEFINE INDEX i ON t FIELDS a".to_owned(),
			]
		);
	}

	#[test]
	fn no_removal_is_made_when_the_catalog_says_the_table_of_rows_is_not_there() {
		let absent = MemoryCatalog::new().with_metadata_table(false);
		assert_eq!(pgsql_over("DROP TABLE a", &absent), ["REMOVE TABLE a".to_owned()]);
		assert_eq!(
			pgsql_over("CREATE INDEX i ON t (a)", &absent),
			["DEFINE INDEX i ON t FIELDS a".to_owned()]
		);
		let statements = pgsql_over("CREATE TABLE t (a integer PRIMARY KEY)", &absent);
		assert!(
			statements.iter().all(|statement| !statement.starts_with("DELETE __sql_metadata")),
			"{statements:?}"
		);
		let statements =
			pgsql_over("CREATE TABLE t (v integer, CONSTRAINT c CHECK (v < 9))", &absent);
		assert!(statements[0].starts_with("DEFINE TABLE IF NOT EXISTS __sql_metadata"));
		assert!(statements.iter().any(|statement| statement.starts_with("UPSERT __sql_metadata")));
		assert!(
			statements.iter().all(|statement| !statement.starts_with("DELETE __sql_metadata")),
			"{statements:?}"
		);
	}

	#[test]
	fn a_staged_statement_that_defines_the_table_of_rows_makes_it_there_for_the_next() {
		use crate::catalog::BinderCatalog;
		use crate::catalog::staged::StagedCatalog;

		let absent = MemoryCatalog::new().with_metadata_table(false);
		let unknown = MemoryCatalog::new();
		let stmt = surrealdb_pgsql::parse_statement(
			"CREATE TABLE t (v integer, CONSTRAINT c CHECK (v < 9))",
		)
		.expect("the text parses");
		let lowered = lower_pgsql_ddl_with(&stmt, &absent).expect("lowers");
		let mut staged = StagedCatalog::new(&absent);
		assert_eq!(staged.metadata_table(), Some(false));
		staged.stage(&lowered);
		assert_eq!(staged.metadata_table(), Some(true));
		let mut staged = StagedCatalog::new(&unknown);
		staged.stage(&lowered);
		assert_eq!(staged.metadata_table(), Some(true));
		assert_eq!(StagedCatalog::new(&unknown).metadata_table(), None);
	}

	#[test]
	fn a_plan_made_without_the_schema_is_kept_only_for_a_statement_that_removes_no_row() {
		use super::super::lower_pgsql_ddl_standing;

		let standing = |sql: &str| {
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("the text parses");
			lower_pgsql_ddl_standing(&stmt).expect("lowers").is_some()
		};
		assert!(standing("CREATE SEQUENCE s"));
		assert!(!standing("CREATE TABLE t (a integer)"));
		assert!(!standing("CREATE INDEX i ON t (a)"));
		assert!(!standing("DROP TABLE t"));
	}
}
