//! MySQL `INSERT ... SELECT` over a query that is more than a read of one table: one that groups,
//! aggregates, orders, limits, joins, reads a derived table, combines queries with a set
//! operation, is `DISTINCT`, or reads no table but filters.
//!
//! The statement lowers to a plan of two steps that run in one transaction:
//!
//! 1. The source query, planned as any other `SELECT` is, under the names of the columns it is
//!    written to. The columns of the query are matched to those of the target by position, whatever
//!    the items of the query are called.
//! 2. One `INSERT` of a row for each row of step 1, built as the rows of `INSERT ... VALUES` are:
//!    each value is converted to what its column stores, and each column the statement leaves out
//!    is written as the table writes it.
//!
//! All the rows of step 1 are read before the first is written, so a source that reads the target
//! sees it as the statement found it, and the rows are written in the order the query gives them.

use std::sync::LazyLock;

use surrealdb_expr::expr::logical::LogicalOp;
use surrealdb_expr::expr::statements::SetStatement;
use surrealdb_expr::expr::{
	Block, ClosureExpr, Data, Expr, Idiom, Kind, Literal, ObjectEntry, Param, Part,
};
use surrealdb_mysql::ast::expr::{ColumnRef, Expr as MyExpr};
use surrealdb_mysql::ast::stmt::{
	CommonTableExpr, InsertStmt, QualifiedName, SelectItem, SelectStmt, Statement, TableRef,
	WithClause,
};
use surrealdb_strand::Strand;

use super::{
	IdScope, assigned_value, call, lower_mysql_insert, mysql_name_scope, mysql_select_as_values,
	mysql_value_count_error,
};
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;

/// The variable the rows of the source query are held in.
const ROWS: &str = "__sql_insert_rows";
/// The variable one of those rows is read through.
const ROW: &str = "__sql_insert_row";
/// The name of the derived table that gives the columns of the source query the names of the
/// columns they are written to.
const SOURCE: &str = "__sql_insert_source";

/// Whether `select` reads one table and only filters and projects its rows, which the source of
/// an `INSERT` lowers to a `SELECT` of the engine inside the `INSERT` for; any other source needs
/// a plan.
fn is_plain_table_read(select: &SelectStmt, catalog: &dyn BinderCatalog) -> bool {
	!catalog.has_foreign_rows()
		&& select.with.is_none()
		&& !select.distinct
		&& select.group_by.is_empty()
		&& select.having.is_none()
		&& select.window.is_empty()
		&& select.order_by.is_empty()
		&& select.limit.is_none()
		&& select.set_op.is_none()
		&& select.group.is_none()
		&& matches!(select.from, Some(TableRef::Table { .. }))
		&& !selects_over_rows(select, catalog)
}

/// Whether an item of `select` folds the rows it reads (an aggregate such as `count(*)`) or
/// reads rows around the current one (a window function). The engine's `SELECT` that a plain read
/// lowers to evaluates such an item once for each row it reads, which is not what the item
/// answers over the rows of the query, so only a plan reads the rows of a query that has one.
///
/// A query the catalog cannot bind has no such item here: binding it fails the same way when the
/// statement is lowered.
pub(super) fn selects_over_rows(select: &SelectStmt, catalog: &dyn BinderCatalog) -> bool {
	crate::binder::mysql::bind_select(select, catalog, &DialectPolicy::mysql(), None).is_ok_and(
		|bound| {
			bound.targets.iter().any(|t| t.expr.contains_aggregate() || t.expr.contains_window())
		},
	)
}

/// Whether `insert` takes its rows from a query that only a plan expresses: any `SELECT` that is
/// neither a plain read of one table nor the one row of values that a `SELECT` of no table is.
pub fn mysql_insert_needs_plan(insert: &InsertStmt, catalog: &dyn BinderCatalog) -> bool {
	insert.values.is_empty()
		&& insert.query.as_deref().is_some_and(|query| {
			!is_plain_table_read(query, catalog) && mysql_select_as_values(query, catalog).is_none()
		})
}

/// Lower a MySQL `INSERT ... SELECT` whose source query [`mysql_insert_needs_plan`] holds for to a
/// plan.
///
/// `catalog` is asked about every relation of the query, as a `SELECT` over them would be, and
/// about the target table. An `INSERT` that lists no columns writes the leading columns of the
/// target in the order the table declares them, which the catalog must know in full.
pub fn lower_mysql_insert_select(
	insert: &InsertStmt,
	catalog: &dyn BinderCatalog,
) -> Result<LogicalOp, PlanError> {
	let Some(query) = insert.query.as_deref() else {
		return Err(PlanError::UnsupportedStatement("INSERT ... SELECT without a SELECT".into()));
	};
	let (schema, table) =
		crate::namespace::resolve_mysql_table_name(&insert.table.parts, Some(catalog))?;
	let columns = target_columns(insert, query, catalog, schema.as_deref(), &table)?;
	let source = named_by_position(query, &columns)?;
	let rows = crate::bind_and_lower_mysql(&source, catalog, &DialectPolicy::mysql())?;

	// The statement lowers as an `INSERT` of no rows, which settles its target and its handling of
	// a key that is taken as it does for any `INSERT`; the rows it writes are then those of the
	// source.
	let mut empty = insert.clone();
	empty.query = None;
	empty.values = Vec::new();
	let Expr::Insert(mut write) = lower_mysql_insert(&empty, catalog)? else {
		return Err(PlanError::Custom(
			"an INSERT lowered to something other than an insert".into(),
		));
	};
	let scope = mysql_name_scope(&insert.table, schema, &table, None, catalog);
	let allow_generated_key = insert.on_duplicate_key_update.is_empty() && !insert.ignore;
	write.data = Data::SingleExpression(rows_to_write(&scope, &columns, allow_generated_key));
	let write = Expr::Insert(write);

	let program = Expr::Block(Box::new(Block(vec![
		// The value is replaced by the plan of the source once the program is lowered.
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(ROWS),
			what: Expr::Literal(Literal::None),
			kind: None,
		})),
		write,
	])));
	let mut plan = surrealdb_expr::expr::logical::lower(program)
		.map_err(|error| PlanError::Custom(error.to_string()))?;
	let LogicalOp::Sequence(sequence) = &mut plan else {
		return Err(PlanError::Custom("a block lowered to something other than a sequence".into()));
	};
	let Some(LogicalOp::Let(binding)) = sequence.stmts.first_mut() else {
		return Err(PlanError::Custom("the program of an INSERT ... SELECT has no binding".into()));
	};
	*binding.value = rows;
	Ok(plan)
}

/// The columns of the target table `table` the rows of the source are written to: the columns the
/// `INSERT` lists, or the leading columns of the table, one for each item of `query`.
fn target_columns(
	insert: &InsertStmt,
	query: &SelectStmt,
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
) -> Result<Vec<String>, PlanError> {
	if !insert.columns.is_empty() {
		return Ok(insert.columns.clone());
	}
	let declared = catalog.get_table(schema, table).filter(|declared| declared.closed);
	let Some(declared) = declared else {
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT without a column list into a table that does not declare all its \
			 columns; list the columns"
				.into(),
		));
	};
	if query.projection.len() > declared.columns.len() {
		return Err(mysql_value_count_error(0));
	}
	Ok(declared
		.columns
		.iter()
		.take(query.projection.len())
		.map(|column| column.name.clone())
		.collect())
}

/// `WITH source (c0, c1, ...) AS (query) SELECT source.c0 AS column0, source.c1 AS column1, ...
/// FROM source` over the `columns` the rows are written to: the query with its columns named by
/// those of the target, without the names reaching the clauses of the query itself, where a name
/// stands for the column the query reads under it. The common table expressions of the query come
/// first, so that the query reads them as it would on its own.
fn named_by_position(query: &SelectStmt, columns: &[String]) -> Result<SelectStmt, PlanError> {
	if query.group.is_some() {
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT over a parenthesised query; write the query without the \
			 parentheses"
				.into(),
		));
	}
	if query.projection.iter().any(|item| !matches!(item, SelectItem::Expr { .. })) {
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT of * over a query that is more than a read of one table; list the \
			 columns"
				.into(),
		));
	}
	if query.projection.len() != columns.len() {
		return Err(mysql_value_count_error(0));
	}
	let span = query.span;
	let source_columns: Vec<String> = (0..columns.len()).map(|i| format!("c{i}")).collect();

	let mut inner = query.clone();
	let own = inner.with.take();
	let source = CommonTableExpr {
		name: SOURCE.to_owned(),
		columns: source_columns.clone(),
		query: Box::new(inner),
		span,
	};
	let mut outer = blank_select()?;
	outer.with = Some(match own {
		None => WithClause {
			recursive: false,
			ctes: vec![source],
			span,
		},
		Some(own) => WithClause {
			recursive: own.recursive,
			ctes: own.ctes.into_iter().chain([source]).collect(),
			span,
		},
	});
	outer.projection = source_columns
		.into_iter()
		.zip(columns)
		.map(|(read, target)| SelectItem::Expr {
			expr: MyExpr::ColumnRef(ColumnRef {
				fields: vec![SOURCE.to_owned(), read],
				span,
			}),
			alias: Some(target.clone()),
			span,
			text: None,
		})
		.collect();
	outer.from = Some(TableRef::Table {
		name: QualifiedName::new(vec![SOURCE.to_owned()], span),
		alias: None,
		index_hints: Vec::new(),
		span,
	});
	outer.span = span;
	Ok(outer)
}

/// What the parser makes of `SELECT 1`, parsed on first use. No input reaches it, so an error can
/// only be the parser's own.
static BLANK_SELECT: LazyLock<Result<SelectStmt, String>> =
	LazyLock::new(|| match surrealdb_mysql::parse_statement("SELECT 1") {
		Ok(Statement::Select(select)) => Ok(*select),
		Ok(_) => Err("`SELECT 1` parsed as something other than a SELECT".to_owned()),
		Err(error) => Err(error.to_string()),
	});

/// A `SELECT` with no clause, which the `SELECT` over the source query starts from.
fn blank_select() -> Result<SelectStmt, PlanError> {
	BLANK_SELECT.as_ref().map(SelectStmt::clone).map_err(|error| PlanError::Custom(error.clone()))
}

/// `array::map(rows, |row| { column: <the value of the column, as the target stores it>, ... })`
/// over the rows the plan holds, with the columns the statement leaves out written as NULL where
/// the table writes them so. `columns` are the columns the rows are written to.
fn rows_to_write(scope: &IdScope<'_>, columns: &[String], allow_generated_key: bool) -> Expr {
	let policy = DialectPolicy::mysql();
	let read = |column: &str| {
		let folded = policy.fold_identifier(column);
		Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Param(Param::from(ROW.to_owned()))),
			Part::Field(Strand::from(folded.as_ref())),
		]))
	};
	let mut entries: Vec<ObjectEntry> = columns
		.iter()
		.map(|column| ObjectEntry {
			key: Strand::from(scope.stored_column(column)),
			value: assigned_value(scope, column, read(column)),
		})
		.collect();
	entries.extend(scope.omitted_null_columns(columns).into_iter().map(|column| ObjectEntry {
		key: Strand::from(column.as_str()),
		value: Expr::Literal(Literal::Null),
	}));
	if allow_generated_key && let Some((_idiom, key_expr)) = scope.generated_key(columns) {
		entries.push(ObjectEntry {
			key: Strand::from("id"),
			value: key_expr,
		});
	}
	let row = Expr::Closure(Box::new(ClosureExpr {
		args: vec![(Param::from(ROW.to_owned()), Kind::Any)],
		returns: None,
		body: Expr::Literal(Literal::Object(entries)),
	}));
	call("array::map", vec![Expr::Param(Param::from(ROWS.to_owned())), row])
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::{ColumnInfo, EmptyCatalog, MemoryCatalog, TableSchema};

	fn insert(sql: &str) -> InsertStmt {
		let Statement::Insert(insert) = surrealdb_mysql::parse_statement(sql).unwrap() else {
			panic!("expected an INSERT: {sql}");
		};
		*insert
	}

	/// `dst(id, x, y)`, whose columns are known.
	fn described() -> MemoryCatalog {
		let mut catalog = MemoryCatalog::new();
		let mut table = TableSchema::new(
			"dst",
			["id", "x", "y"]
				.iter()
				.enumerate()
				.map(|(i, name)| ColumnInfo::new(*name, i))
				.collect(),
		);
		table.closed = true;
		catalog.add_table(table);
		catalog
	}

	#[test]
	fn only_a_query_that_is_more_than_a_read_of_one_table_needs_a_plan() {
		for sql in [
			"INSERT INTO dst (x) SELECT a FROM src ORDER BY a",
			"INSERT INTO dst (x) SELECT a FROM src ORDER BY a LIMIT 2",
			"INSERT INTO dst (x) SELECT DISTINCT a FROM src",
			"INSERT INTO dst (x) SELECT a FROM src GROUP BY a",
			"INSERT INTO dst (x) SELECT count(*) FROM src",
			"INSERT INTO dst (x) SELECT a FROM src UNION ALL SELECT a FROM other",
			"INSERT INTO dst (x) SELECT s.a FROM src s JOIN other o ON o.id = s.id",
			"INSERT INTO dst (x) SELECT a FROM (SELECT 1 AS a) q",
			"INSERT INTO dst (x) SELECT 1 WHERE 1 = 0",
		] {
			assert!(mysql_insert_needs_plan(&insert(sql), &EmptyCatalog), "{sql}");
		}
		for sql in [
			"INSERT INTO dst (x) SELECT a FROM src",
			"INSERT INTO dst (x) SELECT a FROM src s WHERE s.a > 1",
			"INSERT INTO dst SELECT * FROM src",
			"INSERT INTO dst (x, y) SELECT 1, 'k'",
			"INSERT INTO dst (x) VALUES (1)",
		] {
			assert!(!mysql_insert_needs_plan(&insert(sql), &EmptyCatalog), "{sql}");
		}
	}

	#[test]
	fn the_plan_reads_the_rows_of_the_query_and_then_writes_them() {
		let insert = insert("INSERT INTO dst (x, y) SELECT a, count(*) FROM src GROUP BY a");
		let LogicalOp::Sequence(sequence) =
			lower_mysql_insert_select(&insert, &EmptyCatalog).unwrap()
		else {
			panic!("expected a sequence");
		};
		let [LogicalOp::Let(rows), _write] = sequence.stmts.as_slice() else {
			panic!("expected the rows and the write: {:?}", sequence.stmts);
		};
		assert_eq!(rows.name, ROWS);
	}

	#[test]
	fn the_columns_of_the_query_are_named_by_position() {
		let query = insert("INSERT INTO dst (y, x) SELECT b, a AS k FROM src ORDER BY a");
		let named = named_by_position(query.query.as_deref().unwrap(), &query.columns).unwrap();
		let with = named.with.as_ref().unwrap();
		let [source] = with.ctes.as_slice() else {
			panic!("expected one common table expression: {:?}", with.ctes);
		};
		assert_eq!(source.name, SOURCE);
		assert_eq!(source.columns, ["c0", "c1"]);
		let names: Vec<_> = named
			.projection
			.iter()
			.map(|item| match item {
				SelectItem::Expr {
					alias,
					..
				} => alias.as_deref(),
				SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => None,
			})
			.collect();
		assert_eq!(names, [Some("y"), Some("x")]);
	}

	#[test]
	fn the_common_table_expressions_of_the_query_come_first() {
		let Statement::Select(query) = surrealdb_mysql::parse_statement(
			"WITH w AS (SELECT 1 AS a) SELECT a FROM w ORDER BY a",
		)
		.unwrap() else {
			panic!("expected a SELECT");
		};
		let named = named_by_position(&query, &["x".to_owned()]).unwrap();
		let names: Vec<_> =
			named.with.as_ref().unwrap().ctes.iter().map(|cte| cte.name.as_str()).collect();
		assert_eq!(names, ["w", SOURCE]);
	}

	#[test]
	fn an_insert_without_a_column_list_writes_the_leading_columns_of_the_table() {
		let insert = insert("INSERT INTO dst SELECT a, b FROM src ORDER BY a");
		let columns =
			target_columns(&insert, insert.query.as_deref().unwrap(), &described(), None, "dst")
				.unwrap();
		assert_eq!(columns, ["id", "x"]);

		let error =
			target_columns(&insert, insert.query.as_deref().unwrap(), &EmptyCatalog, None, "dst")
				.unwrap_err();
		assert!(matches!(error, PlanError::UnsupportedStatement(_)), "{error:?}");
	}

	#[test]
	fn a_query_with_the_wrong_number_of_columns_is_refused() {
		for sql in [
			"INSERT INTO dst (x) SELECT a, b FROM src ORDER BY a",
			"INSERT INTO dst (x, y) SELECT a FROM src ORDER BY a",
		] {
			let error = lower_mysql_insert_select(&insert(sql), &EmptyCatalog).unwrap_err();
			assert_eq!(
				error.to_string(),
				"planning error: Column count doesn't match value count at row 1",
				"{sql}"
			);
		}
	}

	#[test]
	fn a_star_over_a_query_that_is_more_than_a_read_of_one_table_is_refused() {
		for sql in [
			"INSERT INTO dst (x, y) SELECT * FROM src ORDER BY 1",
			"INSERT INTO dst (x, y) SELECT s.* FROM src s ORDER BY 1",
		] {
			let error = lower_mysql_insert_select(&insert(sql), &EmptyCatalog).unwrap_err();
			assert!(matches!(error, PlanError::UnsupportedStatement(_)), "{sql}: {error:?}");
		}
	}
}
