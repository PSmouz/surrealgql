//! PostgreSQL `INSERT ... SELECT` over a query that is more than a read of one table: one that
//! orders, limits, groups, joins, reads a derived table, combines queries with a set operation,
//! is `DISTINCT` or reads no table at all.
//!
//! The statement lowers to a plan of two steps that run in one transaction:
//!
//! 1. The source query, planned as any other `SELECT` is, under the names of the columns it is
//!    written to and the common table expressions of the statement. The columns of the query are
//!    matched to those of the target by position, whatever the items of the query are called.
//! 2. One `INSERT` of a row for each row of step 1, built as the rows of `INSERT ... VALUES` are:
//!    each value is converted to what its column stores, each column the statement leaves out is
//!    written as the table writes it, and a table that declares no key gives each row the key those
//!    rows are given.
//!
//! All the rows of step 1 are read before the first is written, so a source that reads the target
//! sees it as the statement found it, and the rows are written in the order the query gives them.

use std::sync::LazyLock;

use surrealdb_expr::expr::logical::LogicalOp;
use surrealdb_expr::expr::statements::{OutputStatement, SetStatement};
use surrealdb_expr::expr::{
	Block, ClosureExpr, Data, Expr, Field, Fields, Idiom, Kind, Literal, ObjectEntry, Output,
	Param, Part,
};
use surrealdb_pgsql::ast::expr::{ColumnRef, Expr as PgExpr};
use surrealdb_pgsql::ast::stmt::{
	InsertStmt, ResTarget, SelectStmt, Statement, TableAlias, TableRef, WithClause,
};
use surrealdb_strand::Strand;

use super::{
	IdScope, RlsPlanCheck, assigned_pgsql_value, call, generated_row_key, is_wildcard_target,
	lower_pgsql_insert, pgsql_scope, project_rls_output, relation_star_qualifier,
	rls_before_after_output, rls_unwrap_after_stmt,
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

/// Whether `select` reads one table and only filters and projects its rows. The source of an
/// `INSERT` that does so lowers to a `SELECT` of the engine inside the `INSERT`, which names each
/// item by the column it is written to (see [`name_by_position`]); any other source needs a plan.
fn is_plain_table_read(select: &SelectStmt, catalog: &dyn BinderCatalog) -> bool {
	select.with.is_none()
		&& select.distinct.is_none()
		&& select.group_by.is_empty()
		&& select.having.is_none()
		&& select.window.is_empty()
		&& select.order_by.is_empty()
		&& select.limit.is_none()
		&& select.offset.is_none()
		&& select.set_op.is_none()
		&& matches!(select.from.as_slice(), [TableRef::Table { .. }])
		&& !selects_over_rows(select, catalog)
}

/// Whether an item of `select` folds the rows it reads (an aggregate such as `count(*)`) or
/// reads rows around the current one (a window function). The engine's `SELECT` that a plain read
/// lowers to evaluates such an item once for each row it reads, which is not what the item
/// answers over the rows of the query, so only a plan reads the rows of a query that has one.
///
/// A query the catalog cannot bind has no such item here: binding it fails the same way when the
/// statement is lowered.
fn selects_over_rows(select: &SelectStmt, catalog: &dyn BinderCatalog) -> bool {
	crate::binder::pgsql::bind_select(select, catalog, &DialectPolicy::postgres(), None).is_ok_and(
		|bound| {
			bound.targets.iter().any(|t| t.expr.contains_aggregate() || t.expr.contains_window())
		},
	)
}

/// Whether `insert` takes its rows from a query that only a plan expresses: any `SELECT` that is
/// not a plain read of one table (see [`lower_pgsql_insert_select`]). Only the plan reads the
/// common table expressions of the statement; the source of any other `INSERT` reads tables.
pub fn pgsql_insert_needs_plan(insert: &InsertStmt, catalog: &dyn BinderCatalog) -> bool {
	insert.values.is_none()
		&& insert.query.as_deref().is_some_and(|query| !is_plain_table_read(query, catalog))
}

/// Lower a PostgreSQL `INSERT ... SELECT` whose source query [`pgsql_insert_needs_plan`] holds
/// for to a plan.
///
/// `catalog` is asked about every relation of the query, as a `SELECT` over them would be, and
/// about the target table. An `INSERT` that lists no columns writes the leading columns of the
/// target in the order the table declares them, which the catalog must know in full.
pub fn lower_pgsql_insert_select(
	insert: &InsertStmt,
	catalog: &dyn BinderCatalog,
) -> Result<LogicalOp, PlanError> {
	lower_pgsql_insert_select_with_rls(insert, catalog, None)
}

/// Lower a PostgreSQL `INSERT ... SELECT` to a plan, optionally splicing an atomic row-level
/// security validation step over complete post-write rows before producing the caller-visible
/// `RETURNING` or count-only result.
pub fn lower_pgsql_insert_select_with_rls(
	insert: &InsertStmt,
	catalog: &dyn BinderCatalog,
	rls: Option<RlsPlanCheck>,
) -> Result<LogicalOp, PlanError> {
	let Some(query) = insert.query.as_deref() else {
		return Err(PlanError::UnsupportedStatement("INSERT ... SELECT without a SELECT".into()));
	};
	let (schema, table) =
		crate::namespace::resolve_pgsql_table_name(&insert.relation.parts, Some(catalog))?;
	let columns = target_columns(insert, query, catalog, schema.as_deref(), &table)?;
	let source = named_by_position(&with_statement_ctes(query, insert.with.as_ref()), &columns)?;
	let rows = crate::bind_and_lower_pgsql(&source, catalog, &DialectPolicy::postgres())?;

	// The statement lowers as an `INSERT` of no rows, which settles its target, its conflict
	// handling and its `RETURNING` as it does for any `INSERT`; the rows it writes are then those
	// of the source.
	let mut empty = insert.clone();
	empty.query = None;
	empty.values = Some(Vec::new());
	let Expr::Insert(mut write) = lower_pgsql_insert(&empty, catalog)? else {
		return Err(PlanError::Custom(
			"an INSERT lowered to something other than an insert".into(),
		));
	};
	let mut scope = pgsql_scope(&insert.relation, schema, &table, catalog);
	if let Some(alias) = &insert.alias {
		scope.qualifiers.push(alias.clone());
	}
	let key = generated_row_key(&scope, insert, &columns);
	write.data = Data::SingleExpression(rows_to_write(&scope, &columns, key)?);

	let mut block_stmts = vec![
		// The value is replaced by the plan of the source once the program is lowered.
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(ROWS),
			what: Expr::Literal(Literal::None),
			kind: None,
		})),
	];
	if let Some(rls_check) = rls {
		let replacement = if rls_check.capture_before_after {
			rls_before_after_output()
		} else {
			Output::After
		};
		let orig_output = write.output.replace(replacement);
		block_stmts.push(Expr::Let(Box::new(SetStatement {
			name: Strand::from("__rls_rows"),
			what: Expr::Insert(write),
			kind: None,
		})));
		block_stmts.push(rls_check.check_stmt);
		if rls_check.capture_before_after {
			block_stmts.push(rls_unwrap_after_stmt());
		}
		block_stmts.push(Expr::Return(Box::new(OutputStatement {
			what: project_rls_output(orig_output),
			fetch: None,
		})));
	} else {
		block_stmts.push(Expr::Insert(write));
	}

	let program = Expr::Block(Box::new(Block(block_stmts)));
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

/// `query` with the common table expressions of the statement, `with`, as its own, so that a name
/// in its `FROM` list is read as the common table expression of that name before any table. The
/// common table expressions of the statement come first: those of the query may read them and
/// take the place of any of the same name.
fn with_statement_ctes(query: &SelectStmt, with: Option<&WithClause>) -> SelectStmt {
	let mut query = query.clone();
	let Some(with) = with else {
		return query;
	};
	query.with = Some(match query.with.take() {
		None => with.clone(),
		Some(own) => WithClause {
			recursive: with.recursive || own.recursive,
			ctes: with.ctes.iter().chain(&own.ctes).cloned().collect(),
			span: with.span,
		},
	});
	query
}

/// The error of an `INSERT` whose source has `items` columns for `columns` target columns.
fn arity_error(items: usize, columns: usize) -> PlanError {
	PlanError::Custom(
		if items > columns {
			"INSERT has more expressions than target columns"
		} else {
			"INSERT has more target columns than expressions"
		}
		.to_owned(),
	)
}

/// Name the items of the projection `fields` of a plain `INSERT ... SELECT` (see
/// [`is_plain_table_read`]) by the columns they are written to: the item at a position is written
/// to the column of `columns` at that position, and is named by it whatever the item is called. A
/// projection with more or fewer items than the `INSERT` lists columns is refused. With a wildcard
/// in the projection the positions of the items are not those of the columns, and the items keep
/// the names the projection gives them.
pub(super) fn name_by_position(
	columns: &[String],
	has_wildcard: bool,
	fields: &mut Fields,
) -> Result<(), PlanError> {
	let Fields::Select(items) = fields else {
		return Ok(());
	};
	if has_wildcard || columns.is_empty() {
		return Ok(());
	}
	if items.len() != columns.len() {
		return Err(arity_error(items.len(), columns.len()));
	}
	for (item, column) in items.iter_mut().zip(columns) {
		let Field::Single(selector) = item else {
			continue;
		};
		let reads_the_column = matches!(
			&selector.expr,
			Expr::Idiom(Idiom(parts))
				if matches!(parts.as_slice(), [Part::Field(name)] if name.as_str() == column)
		);
		if selector.alias.is_none() && reads_the_column {
			continue;
		}
		selector.alias = Some(Idiom::field(column.clone()));
	}
	Ok(())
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
	if query.targets.len() > declared.columns.len() {
		return Err(arity_error(query.targets.len(), declared.columns.len()));
	}
	Ok(declared
		.columns
		.iter()
		.take(query.targets.len())
		.map(|column| column.name.clone())
		.collect())
}

/// `SELECT s.c1, s.c2, ... FROM (query) AS s (c1, c2, ...)` over the `columns` the rows are
/// written to: the query with its columns named by those of the target, without the names
/// reaching the clauses of the query itself, where a name stands for the column the query reads
/// under it.
fn named_by_position(query: &SelectStmt, columns: &[String]) -> Result<SelectStmt, PlanError> {
	if query
		.targets
		.iter()
		.any(|target| is_wildcard_target(target) || relation_star_qualifier(target).is_some())
	{
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT of * over a query that is more than a read of one table; list the \
			 columns"
				.into(),
		));
	}
	if query.targets.len() != columns.len() {
		return Err(arity_error(query.targets.len(), columns.len()));
	}
	let span = query.span;
	let mut outer = blank_select()?;
	outer.targets = columns
		.iter()
		.map(|column| ResTarget {
			expr: PgExpr::ColumnRef(ColumnRef {
				fields: vec![SOURCE.to_owned(), column.clone()],
				span,
			}),
			alias: None,
			span,
		})
		.collect();
	outer.from = vec![TableRef::Subquery {
		lateral: false,
		query: Box::new(query.clone()),
		alias: TableAlias {
			name: SOURCE.to_owned(),
			columns: columns.to_vec(),
			span,
		},
		span,
	}];
	outer.span = span;
	Ok(outer)
}

/// What the parser makes of `SELECT 1`, parsed on first use. No input reaches it, so an error can
/// only be the parser's own.
static BLANK_SELECT: LazyLock<Result<SelectStmt, String>> =
	LazyLock::new(|| match surrealdb_pgsql::parse_statement("SELECT 1") {
		Ok(Statement::Select(select)) => Ok(*select),
		Ok(_) => Err("`SELECT 1` parsed as something other than a SELECT".to_owned()),
		Err(error) => Err(error.to_string()),
	});

/// A `SELECT` with no clause, which the `SELECT` over the source query starts from. It has the
/// clauses the parser gives `SELECT 1` and none of its own, whatever clauses the AST of a
/// `SELECT` has.
fn blank_select() -> Result<SelectStmt, PlanError> {
	BLANK_SELECT.as_ref().map(SelectStmt::clone).map_err(|error| PlanError::Custom(error.clone()))
}

/// `array::map(rows, |row| { column: <the value of the column, as the target stores it>, ... })`
/// over the rows the plan holds, with the columns the statement leaves out written as NULL where
/// the table writes them so, and the key `key` names, which each call of the closure evaluates
/// anew. `columns` are the columns the rows are written to.
fn rows_to_write(
	scope: &IdScope<'_>,
	columns: &[String],
	key: Option<(Idiom, Expr)>,
) -> Result<Expr, PlanError> {
	let read = |column: &str| {
		Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Param(Param::from(ROW.to_owned()))),
			Part::Field(Strand::from(column)),
		]))
	};
	let mut entries = Vec::with_capacity(columns.len());
	for column in columns {
		entries.push(ObjectEntry {
			key: Strand::from(column.as_str()),
			value: assigned_pgsql_value(scope, column, read(column))?,
		});
	}
	entries.extend(scope.omitted_null_columns(columns).into_iter().map(|column| ObjectEntry {
		key: Strand::from(column.as_str()),
		value: Expr::Literal(Literal::Null),
	}));
	entries.extend(key.map(|(_, value)| ObjectEntry {
		key: Strand::from("id"),
		value,
	}));
	let row = Expr::Closure(Box::new(ClosureExpr {
		args: vec![(Param::from(ROW.to_owned()), Kind::Any)],
		returns: None,
		body: Expr::Literal(Literal::Object(entries)),
	}));
	Ok(call("array::map", vec![Expr::Param(Param::from(ROWS.to_owned())), row]))
}

#[cfg(test)]
mod tests {
	use surrealdb_pgsql::printer::ToPgSql;

	use super::*;
	use crate::catalog::{ColumnInfo, EmptyCatalog, MemoryCatalog, TableSchema};

	fn insert(sql: &str) -> InsertStmt {
		let Statement::Insert(insert) = surrealdb_pgsql::parse_statement(sql).unwrap() else {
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
			"INSERT INTO dst (x) SELECT a FROM src LIMIT 2",
			"INSERT INTO dst (x) SELECT a FROM src OFFSET 1",
			"INSERT INTO dst (x) SELECT DISTINCT a FROM src",
			"INSERT INTO dst (x) SELECT a FROM src GROUP BY a",
			"INSERT INTO dst (x) SELECT a FROM src UNION ALL SELECT a FROM other",
			"INSERT INTO dst (x) SELECT s.a FROM src s JOIN other o ON o.id = s.id",
			"INSERT INTO dst (x) SELECT a FROM src, other",
			"INSERT INTO dst (x) SELECT a FROM (SELECT 1 AS a) q",
			"INSERT INTO dst (x, y) SELECT 1, 'k'",
		] {
			assert!(pgsql_insert_needs_plan(&insert(sql), &EmptyCatalog), "{sql}");
		}
		for sql in [
			"INSERT INTO dst (x) SELECT a FROM src",
			"INSERT INTO dst (x) SELECT a FROM src s WHERE s.a > 1",
			"INSERT INTO dst SELECT * FROM src",
			"INSERT INTO dst (x) VALUES (1)",
			"INSERT INTO dst DEFAULT VALUES",
		] {
			assert!(!pgsql_insert_needs_plan(&insert(sql), &EmptyCatalog), "{sql}");
		}
	}

	#[test]
	fn the_plan_reads_the_rows_of_the_query_and_then_writes_them() {
		let insert =
			insert("INSERT INTO dst (x, y) SELECT a, b FROM src ORDER BY a DESC RETURNING x, y");
		let LogicalOp::Sequence(sequence) =
			lower_pgsql_insert_select(&insert, &EmptyCatalog).unwrap()
		else {
			panic!("expected a sequence");
		};
		let [LogicalOp::Let(rows), _write] = sequence.stmts.as_slice() else {
			panic!("expected the rows and the write: {:?}", sequence.stmts);
		};
		assert_eq!(rows.name, ROWS);
		assert!(
			matches!(*rows.value, LogicalOp::Project(_)),
			"the rows are those of a select: {:?}",
			rows.value
		);
	}

	#[test]
	fn the_common_table_expressions_of_the_statement_are_those_of_the_query() {
		let insert = insert(
			"WITH c AS (SELECT 1 AS a, 'x' AS b) INSERT INTO dst (x, y) \
			 SELECT a, b FROM c ORDER BY a",
		);
		assert!(insert.with.is_some());
		let LogicalOp::Sequence(sequence) =
			lower_pgsql_insert_select(&insert, &EmptyCatalog).unwrap()
		else {
			panic!("expected a sequence");
		};
		let [LogicalOp::Let(rows), _write] = sequence.stmts.as_slice() else {
			panic!("expected the rows and the write: {:?}", sequence.stmts);
		};
		let rows = format!("{:?}", rows.value);
		assert!(!rows.contains("TableName(\"c\")"), "the query reads a table: {rows}");
	}

	#[test]
	fn the_columns_of_the_query_are_named_by_position() {
		let query = insert("INSERT INTO dst (y, x) SELECT b, a FROM src ORDER BY a");
		let columns = query.columns.clone();
		let named = named_by_position(query.query.as_deref().unwrap(), &columns).unwrap();
		assert_eq!(
			named.to_pgsql_string(),
			format!(
				"SELECT {SOURCE}.y, {SOURCE}.x FROM (SELECT b, a FROM src ORDER BY a) AS \
				 {SOURCE}(y, x)"
			)
		);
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
		for (sql, message) in [
			(
				"INSERT INTO dst (x) SELECT a, b FROM src ORDER BY a",
				"INSERT has more expressions than target columns",
			),
			(
				"INSERT INTO dst (x, y) SELECT a FROM src ORDER BY a",
				"INSERT has more target columns than expressions",
			),
		] {
			let error = lower_pgsql_insert_select(&insert(sql), &EmptyCatalog).unwrap_err();
			assert_eq!(error.to_string(), format!("planning error: {message}"), "{sql}");
		}
	}

	#[test]
	fn a_star_over_a_query_that_is_more_than_a_read_of_one_table_is_refused() {
		for sql in [
			"INSERT INTO dst (x, y) SELECT * FROM src ORDER BY 1",
			"INSERT INTO dst (x, y) SELECT s.* FROM src s ORDER BY 1",
		] {
			let error = lower_pgsql_insert_select(&insert(sql), &EmptyCatalog).unwrap_err();
			assert!(matches!(error, PlanError::UnsupportedStatement(_)), "{sql}: {error:?}");
		}
	}

	#[test]
	fn the_plain_lowering_refuses_a_query_that_needs_a_plan() {
		let insert = insert("INSERT INTO dst (x) SELECT a FROM src ORDER BY a");
		let error = crate::lower_pgsql_insert(&insert, &EmptyCatalog).unwrap_err();
		assert!(matches!(error, PlanError::UnsupportedStatement(_)), "{error:?}");
	}
}
