//! Typed write lowering from PostgreSQL and MySQL AST to SurrealDB `surrealdb_expr::Expr`.

use std::cell::RefCell;
use std::ops::ControlFlow;

use surrealdb_expr::expr::data::Assignment;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::logical::{LogicalEval, LogicalExpr, LogicalOp};
use surrealdb_expr::expr::statements::{
	DeleteStatement, IfelseStatement, InsertStatement, SelectStatement, SetStatement,
	UpdateStatement,
};
use surrealdb_expr::expr::{
	AssignOperator, BinaryOperator, Block, Cond, Data, Expr, Field, Fields, Function, FunctionCall,
	Idiom, Kind, Literal, ObjectEntry, Output, Param, Part, PrefixOperator, RecordIdKeyLit,
	RecordIdLit,
};
use surrealdb_strand::{Strand, TableName};

use crate::SqlType;
use crate::binder::cte_write::{CTE_VARIABLE, CteMode, cte_variable};
use crate::binder::pgsql::{bind_expr, bind_with_clause};
use crate::catalog::BinderCatalog;
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::error::PlanError;
use crate::functions::FunctionRegistry;
use crate::ir::{BoundExpr, BoundLiteral, BoundSelect, KeyRead};
use crate::lower::expr::{lower_bound_expr, more_than_one_row_message};
use crate::lower::id_key::{KEY_KINDS, NAMING_KINDS, RECORD_KIND};
use crate::lower::plan::lower_bound_derived;
use crate::lower::write_null as sql_null;
use crate::scope::QueryScope;
use crate::semantics::{fold_expr, fold_select};

pub(crate) mod insert_select;
pub(crate) mod insert_select_mysql;

/// Row-level security validation step spliced directly inside a plan-based write
/// (`INSERT ... SELECT`, `UPDATE ... FROM`) so the `WITH CHECK` (and conflict-update `USING` /
/// `WITH CHECK`) guard sees complete post-write (and pre-write) rows before the original
/// `RETURNING` or count-only projection is produced.
#[derive(Debug, Clone)]
pub struct RlsPlanCheck {
	/// SurrealQL `FOR` statement that validates every entry in `$__rls_rows` and throws on any
	/// row-level security violation.
	pub check_stmt: Expr,
	/// When true (`INSERT ... ON CONFLICT DO UPDATE`), capture
	/// `{ __rls_before: $before, __rls_after: $after }` pairs so `check_stmt` can distinguish
	/// fresh inserts from conflict updates, then unwrap `__rls_after` before producing the
	/// caller-visible result.
	pub capture_before_after: bool,
}

/// Output projection that captures both the pre-write (`$before`) and post-write (`$after`)
/// images of every row touched by an `INSERT ... ON CONFLICT DO UPDATE` statement.
pub fn rls_before_after_output() -> Output {
	Output::Fields(Fields::Value(Box::new(Selector {
		expr: Expr::Literal(Literal::Object(vec![
			ObjectEntry {
				key: Strand::from("__rls_before"),
				value: Expr::Param(Param::from("before".to_owned())),
			},
			ObjectEntry {
				key: Strand::from("__rls_after"),
				value: Expr::Param(Param::from("after".to_owned())),
			},
		])),
		alias: None,
	})))
}

/// Statement that unwraps `$__rls_rows` from `{ __rls_before, __rls_after }` pairs back into plain
/// post-write rows (`LET $__rls_rows = (SELECT VALUE __rls_after FROM $__rls_rows)`).
pub fn rls_unwrap_after_stmt() -> Expr {
	Expr::Let(Box::new(SetStatement {
		name: Strand::from("__rls_rows"),
		what: Expr::Select(Box::new(SelectStatement {
			fields: Fields::Value(Box::new(Selector {
				expr: Expr::Idiom(Idiom::field("__rls_after")),
				alias: None,
			})),
			omit: Vec::new(),
			only: false,
			what: vec![Expr::Param(Param::from("__rls_rows".to_owned()))],
			with: None,
			cond: None,
			split: None,
			group: None,
			order: None,
			limit: None,
			start: None,
			fetch: None,
			version: Expr::Literal(Literal::None),
			timeout: Expr::Literal(Literal::None),
			explain: None,
			tempfiles: false,
			for_update: false,
		})),
		kind: None,
	}))
}

/// Project `orig_output` over the full post-write rows stored in `$__rls_rows`.
pub fn project_rls_output(orig_output: Option<Output>) -> Expr {
	match orig_output {
		Some(Output::Fields(fields)) => Expr::Select(Box::new(SelectStatement {
			fields,
			omit: Vec::new(),
			only: false,
			what: vec![Expr::Param(Param::from("__rls_rows".to_owned()))],
			with: None,
			cond: None,
			split: None,
			group: None,
			order: None,
			limit: None,
			start: None,
			fetch: None,
			version: Expr::Literal(Literal::None),
			timeout: Expr::Literal(Literal::None),
			explain: None,
			tempfiles: false,
			for_update: false,
		})),
		Some(Output::None) => Expr::Literal(Literal::None),
		Some(Output::Null) => Expr::Literal(Literal::Null),
		Some(Output::After | Output::Before | Output::Diff) | None => {
			Expr::Param(Param::from("__rls_rows".to_owned()))
		}
	}
}

// ============================================================================
// The `id` column of a statement's target table
// ============================================================================

/// The base table a write statement targets, whose `id` column its expressions read as the key of
/// the stored record id (see [`crate::lower::id_key`]), and whose link columns (see
/// [`crate::lower::link`]) its assignments and comparisons write and search by key and its other
/// expressions read as the key of the link.
///
/// The catalog is asked about each assigned column and each column of the table that an expression
/// names (a column may be asked about more than once), never about the table as a whole.
#[derive(Clone)]
struct IdScope<'a> {
	/// The resolved name of the table.
	table: String,
	/// The schema the table was named in, if any.
	schema: Option<String>,
	/// The names a column reference may qualify `id` by: the table's names and its alias.
	qualifiers: Vec<String>,
	/// Whether the expressions read the row the statement deleted rather than the row it left:
	/// the projection of a `DELETE`, whose result row is empty, reads its columns from `$before`.
	deleted_row: bool,
	/// Whether a column name matches `id` whatever its case, as a MySQL column name does. A
	/// PostgreSQL name is matched exactly: its parser has folded an unquoted `ID` to `id`, so a
	/// column spelled `ID` there is a quoted one, another column than the key.
	columns_ignore_case: bool,
	/// The variable `EXCLUDED` reads: the row an `INSERT` proposes.
	excluded: &'static str,
	/// The catalog that says which columns of the table hold record links.
	catalog: &'a dyn BinderCatalog,
	/// Whether a column reference names a column of the target table. It is false for the
	/// expressions that no row of the table is read for, the values of an `INSERT`.
	row_columns: bool,
	/// Where the subqueries of the statement's expressions are bound, when the statement is
	/// lowered with [`plan_pgsql_update`] and the others like it.
	subqueries: Option<&'a Subqueries<'a>>,
}

/// What an `INSERT` of rows that lists no columns is refused with when the catalog does not give
/// the order its target table declares its columns in. A stored table does not keep that order,
/// so the refusal names no column and says what to do instead.
pub(crate) const UNLISTED_COLUMNS_UNKNOWN: &str = "INSERT without a column list is supported only \
	into a table that the same request creates, because a table does not keep the order its \
	columns were declared in; list the columns";

impl<'a> IdScope<'a> {
	fn new(
		table: &str,
		schema: Option<String>,
		qualifiers: &[&str],
		columns_ignore_case: bool,
		catalog: &'a dyn BinderCatalog,
	) -> Self {
		Self {
			table: table.to_string(),
			schema,
			qualifiers: qualifiers.iter().map(|q| q.to_string()).collect(),
			deleted_row: false,
			columns_ignore_case,
			excluded: "input",
			catalog,
			row_columns: true,
			subqueries: None,
		}
	}

	/// This scope for the expressions no row of the target table is read for: a column reference
	/// in them names nothing of the table.
	fn without_row(&self) -> Self {
		Self {
			row_columns: false,
			..self.clone()
		}
	}

	/// The SQL column name backed directly by SurrealDB's record `id`, when not literally `"id"`,
	/// or `Some("")` ([`crate::catalog::DETACHED_ID_MARKER`]) when SQL `"id"` is detached into
	/// `"__sql_id"`.
	fn record_id_column(&self) -> Option<String> {
		self.catalog.record_id_column(self.schema.as_deref(), &self.table)
	}

	/// Whether SQL `"id"` on the target table is stored in `__sql_id` rather than record `id`.
	fn is_detached_id(&self) -> bool {
		crate::catalog::is_detached_id(self.record_id_column().as_deref())
	}

	/// Whether `col_name` is a declared nullable non-key, non-link column with no declared default
	/// on `table_schema`, so an explicit `DEFAULT` value in `INSERT ... VALUES` should store `NULL`
	/// rather than `NONE` (matching omitted columns and `UPDATE ... SET col = DEFAULT`).
	fn is_nullable_without_default(
		&self,
		table_schema: Option<&crate::catalog::TableSchema>,
		col_name: &str,
	) -> bool {
		if self.is_key_name(col_name)
			|| self.catalog.link_table(self.schema.as_deref(), &self.table, col_name).is_some()
		{
			return false;
		}
		let Some(schema) = table_schema else {
			return false;
		};
		let Some(col) = schema.columns.iter().find(|c| {
			if self.columns_ignore_case {
				c.name.eq_ignore_ascii_case(col_name)
			} else {
				c.name == col_name
			}
		}) else {
			return false;
		};
		if !col.is_nullable || col.default.is_some() || col.sequence.is_some() {
			return false;
		}
		if self
			.catalog
			.column_shape(self.schema.as_deref(), &self.table, col_name)
			.is_some_and(|s| s.has_default)
		{
			return false;
		}
		!self.catalog.default_columns(self.schema.as_deref(), &self.table).iter().any(|(c, _)| {
			if self.columns_ignore_case {
				c.eq_ignore_ascii_case(col_name)
			} else {
				c == col_name
			}
		})
	}

	/// The SQL name of the key column (`record_id_column`, or `"id"`).
	fn key_column_name(&self) -> String {
		self.record_id_column().unwrap_or_else(|| "id".to_owned())
	}

	/// Whether `column` is the name of the native record-id key column.
	fn is_key_name(&self, column: &str) -> bool {
		let target = self.record_id_column();
		if crate::catalog::is_detached_id(target.as_deref()) {
			return false;
		}
		let target = target.as_deref().unwrap_or("id");
		if self.columns_ignore_case {
			column.eq_ignore_ascii_case(target)
		} else {
			column == target
		}
	}

	/// The stored SurrealDB field name for SQL column `column` (`"__sql_id"` for a detached `"id"`,
	/// `"id"` for the record-id key column, otherwise `column` as declared).
	fn stored_column(&self, column: &str) -> String {
		let declared = self.declared_column(column);
		if self.is_detached_id() && declared == "id" {
			crate::catalog::DETACHED_ID_FIELD.to_owned()
		} else if self.is_key_name(&declared) {
			"id".to_owned()
		} else {
			declared
		}
	}

	/// The dimensions of the column `column` of the target table when it holds vectors.
	fn vector_column(&self, column: &str) -> Option<usize> {
		self.catalog.vector_dimension(self.schema.as_deref(), &self.table, column)
	}

	/// The type text written to the column `column` of the target table is read as.
	fn write_type(&self, column: &str) -> SqlType {
		self.catalog.write_type(self.schema.as_deref(), &self.table, column)
	}

	/// The type a value written to the column `column` of the target table by a MySQL statement is
	/// read as: the type the catalog gives text written to it or, for a column the request itself
	/// declares, the type it is declared with.
	fn mysql_write_type(&self, column: &str) -> SqlType {
		let ty = self.write_type(column);
		if ty == SqlType::Unknown {
			self.catalog.column_type(self.schema.as_deref(), &self.table, column)
		} else {
			ty
		}
	}

	/// The `id` a row written to a table that declares no key is given, when the statement lists no
	/// `id`: the text of a version 7 UUID, which is time-ordered and increases within the process
	/// that generates it.
	///
	/// A table is read in the order of its keys, so rows with such keys come back in the order
	/// they were written, as the heap of a PostgreSQL table returns them until a row is updated;
	/// the engine's own key for a row is random. The key is a string, as that one is, so that
	/// comparing `id` with a text keeps meaning what it meant. `None` for a table that declares
	/// its key, for a view, and for a table the catalog does not describe.
	fn generated_key(&self, listed: &[String]) -> Option<(Idiom, Expr)> {
		let key_col = self.key_column_name();
		if (!self.is_detached_id()
			&& (self.is_listed(&key_col, listed) || self.is_listed("id", listed)))
			|| !self.catalog.generates_key(self.schema.as_deref(), &self.table)
		{
			return None;
		}
		Some((
			Idiom::field("id".to_string()),
			Expr::Prefix {
				op: PrefixOperator::Cast(surrealdb_expr::expr::Kind::String),
				expr: Box::new(call("rand::uuid::v7", Vec::new())),
			},
		))
	}

	/// The columns of the target table that a row holds NULL in when the statement gives none of
	/// `listed` a value for them; see [`BinderCatalog::null_columns`].
	fn omitted_null_columns(&self, listed: &[String]) -> Vec<String> {
		let mut columns = self.catalog.null_columns(self.schema.as_deref(), &self.table);
		columns.retain(|column| !self.is_listed(column, listed));
		columns
	}

	/// The columns of the target table that take a default when the statement gives none of
	/// `listed` a value for them, with their default expressions; see
	/// [`BinderCatalog::default_columns`].
	fn omitted_default_columns(&self, listed: &[String]) -> Vec<(String, Expr)> {
		let mut columns = self.catalog.default_columns(self.schema.as_deref(), &self.table);
		columns.retain(|(column, _)| !self.is_listed(column, listed));
		columns
	}

	/// The columns of the target table that the values of an `INSERT` that lists no columns are
	/// given to, in the order the table declares them: all of them, for the caller to check the
	/// number of values against; see [`BinderCatalog::positional_columns`].
	///
	/// `width` is the number of values of a row. A catalog that only records what a lowering asks
	/// of it (see [`BinderCatalog::defers_schema_checks`]) describes no table, and the statement
	/// is lowered again against the schema, so it is answered `width` placeholder names that keep
	/// this lowering well formed and are never run. Any other catalog that does not give the
	/// order is refused.
	fn unlisted_columns(&self, width: usize) -> Result<Vec<String>, PlanError> {
		if let Some(columns) = self.catalog.positional_columns(self.schema.as_deref(), &self.table)
		{
			return Ok(columns);
		}
		if self.catalog.defers_schema_checks() {
			return Ok((0..width).map(|index| format!("_{index}")).collect());
		}
		Err(PlanError::UnsupportedStatement(UNLISTED_COLUMNS_UNKNOWN.into()))
	}

	/// Whether `column` is one of the `listed` column names, compared as the dialect compares
	/// column names.
	fn is_listed(&self, column: &str, listed: &[String]) -> bool {
		listed.iter().any(|name| {
			if self.columns_ignore_case {
				name.eq_ignore_ascii_case(column)
			} else {
				name == column
			}
		})
	}

	/// `column` as the target table declares it. A MySQL column name matches without regard to
	/// case, so a name written in another case names the field the table holds; any other name,
	/// and a table the catalog does not describe, keeps the name as written.
	fn declared_column(&self, column: &str) -> String {
		if !self.columns_ignore_case {
			return column.to_owned();
		}
		self.catalog
			.get_table(self.schema.as_deref(), &self.table)
			.and_then(|table| table.find_column(column, true).map(|found| found.name.clone()))
			.unwrap_or_else(|| column.to_owned())
	}

	/// The table the column `column` of the target table holds record links to, if it holds them.
	/// `id` never holds links.
	fn link_column(&self, column: &str) -> Option<String> {
		self.catalog
			.link_table(self.schema.as_deref(), &self.table, column)
			.filter(|_| self.row_columns && !self.is_key_name(column))
	}

	/// Whether the column `column` of the target table holds a set of enum labels.
	fn holds_label_set(&self, column: &str) -> bool {
		matches!(
			self.catalog.column_enum(self.schema.as_deref(), &self.table, column),
			Some(crate::catalog::EnumColumn {
				shape: crate::catalog::EnumShape::Set,
				..
			})
		)
	}

	/// Whether the column `column` of the target table is declared `json` or `jsonb` (MySQL
	/// `JSON`), so that text written to it is JSON text.
	fn json_column(&self, column: &str) -> bool {
		matches!(
			self.catalog.column_type(self.schema.as_deref(), &self.table, column),
			crate::SqlType::Json
		)
	}

	/// The date or time type of the column of the target table that the column reference `fields`
	/// names, or [`SqlType::Unknown`] when it names no such column.
	fn temporal_column(&self, fields: &[String], dialect: SqlDialect) -> SqlType {
		let Some((column, prefix)) = fields.split_last() else {
			return SqlType::Unknown;
		};
		if !prefix.is_empty() && !self.is_qualifier(&prefix.join(".")) {
			return SqlType::Unknown;
		}
		let declared = self.catalog.column_type(self.schema.as_deref(), &self.table, column);
		if declared.is_temporal() || dialect == SqlDialect::Postgres {
			return declared;
		}
		self.catalog
			.get_table(self.schema.as_deref(), &self.table)
			.and_then(|table| table.find_column(column, false).and_then(|c| c.data_type.clone()))
			.map_or(SqlType::Unknown, |name| crate::lower::temporal::cast_type(&name, dialect))
	}

	/// The declared type of the column of the target table that the column reference `fields`
	/// names (`col`, or `col` qualified by one of the table's names), when the statement reads a
	/// column of the row; `None` when it names none.
	fn row_column_type(&self, fields: &[String]) -> Option<SqlType> {
		let (column, prefix) = fields.split_last()?;
		if !self.row_columns || (!prefix.is_empty() && !self.is_qualifier(&prefix.join("."))) {
			return None;
		}
		Some(self.catalog.column_type(self.schema.as_deref(), &self.table, column))
	}

	/// Whether the link column `column` of the target table admits `NONE`.
	fn link_admits_none(&self, column: &str) -> bool {
		self.catalog.link_admits_none(self.schema.as_deref(), &self.table, column)
	}

	/// The column of the target table that the column reference `fields` names (`col`, or `col`
	/// qualified by one of the table's names) and the table it holds record links to, if it holds
	/// them. `None` when the reference names a column of another relation.
	fn link_of(&self, fields: &[String]) -> Option<(String, String)> {
		let (column, prefix) = fields.split_last()?;
		if !prefix.is_empty() && !self.is_qualifier(&prefix.join(".")) {
			return None;
		}
		let column = self.declared_column(column);
		self.link_column(&column).map(|table| (column, table))
	}

	/// This scope, read over the row the statement deleted.
	fn over_deleted_row(&self) -> Self {
		Self {
			deleted_row: true,
			..self.clone()
		}
	}

	/// Whether `qualifier` is one of the names the target table is read by.
	fn is_qualifier(&self, qualifier: &str) -> bool {
		self.qualifiers.iter().any(|name| {
			if self.columns_ignore_case {
				name.eq_ignore_ascii_case(qualifier)
			} else {
				name == qualifier
			}
		})
	}

	/// Whether the column reference `fields` names the `id` of the target table: `id`, or `id`
	/// qualified by one of the table's names.
	fn reads_key(&self, fields: &[String]) -> bool {
		let Some((last, prefix)) = fields.split_last() else {
			return false;
		};
		self.row_columns
			&& self.is_key_name(last)
			&& (prefix.is_empty() || self.is_qualifier(&prefix.join(".")))
	}

	/// The lowered column reference `fields` when the scope reads it other than as written: the
	/// key for `id`, a link column of the table, and a field of the deleted row over a deleted row.
	///
	/// A link column is the key of its link (see [`guarded_key`]) unless `stored`, which is how a
	/// value that stands alone is read: then it is the link itself. Either way it is the bare field
	/// of the row, whatever qualifier names it.
	fn column(&self, fields: &[String], stored: bool) -> Option<Expr> {
		if self.reads_key(fields) {
			return Some(self.key());
		}
		let is_detached_id_ref = self.is_detached_id()
			&& self.row_columns
			&& fields.split_last().is_some_and(|(last, prefix)| {
				self.declared_column(last) == "id"
					&& (prefix.is_empty() || self.is_qualifier(&prefix.join(".")))
			});
		let link = self.link_of(fields);
		if !(is_detached_id_ref
			|| link.is_some()
			|| self.deleted_row
			|| (fields.len() > 1 && self.is_qualifier(&fields[..fields.len() - 1].join("."))))
		{
			return None;
		}
		let name = match &link {
			Some((column, _)) => std::slice::from_ref(column),
			None => match fields {
				[.., name]
					if fields.len() > 1
						&& self.is_qualifier(&fields[..fields.len() - 1].join(".")) =>
				{
					std::slice::from_ref(name)
				}
				[name] => std::slice::from_ref(name),
				[qualifier, rest @ ..] if self.is_qualifier(qualifier) => rest,
				all => all,
			},
		};
		let mut parts = Vec::with_capacity(name.len() + 1);
		if self.deleted_row {
			parts.push(Part::Start(Expr::Param(Param::from("before".to_string()))));
		}
		parts.extend(name.iter().enumerate().map(|(position, f)| {
			let field = if position == 0 {
				self.stored_column(f)
			} else {
				f.clone()
			};
			Part::Field(Strand::from(field.as_str()))
		}));
		let column = Expr::Idiom(Idiom(parts));
		Some(match link {
			Some(_) if !stored => guarded_key(column),
			_ => column,
		})
	}

	/// The key of the record id of the row the expressions read.
	fn key(&self) -> Expr {
		if self.deleted_row {
			call("record::id", vec![deleted_id()])
		} else {
			record_key()
		}
	}

	/// The projection that echoes the row a statement wrote, or the row it deleted, in full with
	/// the key as its `id`.
	fn echo(&self) -> Output {
		if self.deleted_row {
			Output::Fields(deleted_row_with_key())
		} else {
			Output::Fields(row_with_key())
		}
	}

	/// Minimal per-row output for non-`RETURNING` writes whose caller only needs the affected-row
	/// count (`RETURN VALUE 1`), avoiding full-row clones and `record::id(...)` / `object::extend`
	/// materialisation on bulk DML.
	fn count_only() -> Output {
		Output::Fields(Fields::Value(Box::new(Selector {
			expr: Expr::Literal(Literal::Integer(1)),
			alias: None,
		})))
	}

	/// Minimal per-row output for MySQL `INSERT` / `REPLACE`: projects only `record::id(id) AS id`
	/// plus any non-`id` sequence-backed (`AUTO_INCREMENT`) column so `mywire` can report both
	/// affected rows and `LAST_INSERT_ID()` without copying every column of the written row.
	fn mysql_insert_echo(&self) -> Output {
		let mut fields = if self.is_detached_id() {
			Vec::new()
		} else {
			vec![Field::Single(Selector {
				expr: record_key(),
				alias: Some(Idiom::field("id".to_string())),
			})]
		};
		for (col, default) in self.catalog.default_columns(self.schema.as_deref(), &self.table) {
			if !self.is_detached_id() && col.eq_ignore_ascii_case("id") {
				continue;
			}
			if matches!(
				default,
				Expr::FunctionCall(ref call)
					if matches!(&call.receiver, Function::Normal(name) if name == "sequence::nextval")
			) {
				let stored = self.stored_column(&col);
				let alias = (stored != col).then(|| Idiom::field(col));
				fields.push(Field::Single(Selector {
					expr: Expr::Idiom(Idiom::field(stored)),
					alias,
				}));
			}
		}
		if fields.is_empty() {
			return Self::count_only();
		}
		Output::Fields(Fields::Select(fields))
	}
}

// ============================================================================
// Subqueries of a write's expressions
// ============================================================================

/// The prefix of the variables that carry the values of the subqueries of a write.
const SUBQUERY_VARIABLE: &str = "_sql_subquery_";

/// The refusal of a subquery in an expression whose statement binds no subqueries.
const SUBQUERY_WITHOUT_PLAN: &str =
	"a subquery in an expression whose statement does not plan its subqueries";

/// A variable a write reads, with the plan that computes the value it holds.
#[derive(Debug, Clone)]
pub struct WriteBinding {
	/// The name of the variable, without its `$`.
	pub name: String,
	/// The plan whose value the variable holds. It runs before the write, in the transaction the
	/// write runs in.
	pub plan: LogicalOp,
}

/// A write statement together with the variables it reads.
///
/// `statement` reads each of `bindings` as a variable, so a run binds them in order, each before
/// the statement and after the bindings before it, and then runs `statement`.
#[derive(Debug, Clone)]
pub struct PlannedWrite {
	/// The variables the statement reads, in the order they are bound. Empty when the statement
	/// holds no subquery.
	pub bindings: Vec<WriteBinding>,
	/// The write.
	pub statement: Expr,
	/// The tables the subqueries of the statement read from storage, as `(schema, table)`. A
	/// subquery that reads a common table expression reads the variable that holds its rows and
	/// no table.
	pub reads: Vec<(Option<String>, String)>,
}

/// The subqueries of the expressions of a write that is lowered with its subqueries planned.
///
/// A subquery of a write is planned as a read is, and its value is bound before the write runs: a
/// value that the whole table holds the same for every row, as the `WITH` clause and the other
/// subqueries of the statement give. A subquery sees the table as it was before the statement, as
/// it does in PostgreSQL, and is evaluated once. A subquery that reads a column of the row the
/// write is at names a column that no relation of the subquery holds, which is refused.
///
/// A common table expression is evaluated once, whatever number of subqueries read it: its rows are
/// bound to a variable, in front of the first binding that reads them, and each reference reads
/// the variable. One that nothing reads is not evaluated.
struct Subqueries<'a> {
	catalog: &'a dyn BinderCatalog,
	policy: DialectPolicy,
	/// The scope the subqueries are bound in: it holds the common table expressions of the
	/// statement and no relation, so a subquery is bound apart from the target of the write.
	scope: QueryScope,
	/// The query of each common table expression of the statement, in the order the clause lists
	/// them. The rows of the `i`-th are bound to the variable `_sql_cte_<i>`.
	ctes: Vec<BoundSelect>,
	bound: RefCell<Bound>,
}

/// What a write has bound so far.
struct Bound {
	/// The bindings, in the order they are bound.
	bindings: Vec<WriteBinding>,
	/// Whether the rows of the `i`-th common table expression are bound.
	ctes: Vec<bool>,
	/// The number of subqueries bound, which name the variables of the next.
	subqueries: usize,
	/// The tables the subqueries read from storage, as `(schema, table)`.
	reads: Vec<(Option<String>, String)>,
}

impl<'a> Subqueries<'a> {
	/// The subqueries of a statement whose `WITH` clause is `with`. Each common table expression
	/// of the clause is bound, so a subquery reads it by its name. `mode` says whether the clause
	/// may hold data-modifying statements: see [`CteMode`].
	fn new(
		with: Option<&surrealdb_pgsql::ast::stmt::WithClause>,
		catalog: &'a dyn BinderCatalog,
		mode: CteMode,
	) -> Result<Self, PlanError> {
		let policy = DialectPolicy::postgres();
		let mut scope = QueryScope::new();
		let mut ctes = Vec::new();
		if let Some(with) = with {
			// Each is registered with the variable its rows are bound to before the next is
			// bound: a reference to it, from a later one or from a subquery of the statement,
			// reads the variable.
			let bound = bind_with_clause(with, &mut scope, catalog, &policy, mode)?;
			ctes.extend(bound.ctes.into_iter().map(|cte| *cte.query));
		}
		Ok(Self {
			catalog,
			policy,
			scope,
			bound: RefCell::new(Bound {
				bindings: Vec::new(),
				ctes: vec![false; ctes.len()],
				subqueries: 0,
				reads: Vec::new(),
			}),
			ctes,
		})
	}

	/// The subqueries of a MySQL write statement whose `WITH` clause is `with`.
	fn new_mysql(
		with: Option<&surrealdb_mysql::ast::stmt::WithClause>,
		catalog: &'a dyn BinderCatalog,
	) -> Result<Self, PlanError> {
		let policy = DialectPolicy::mysql();
		let mut scope = QueryScope::new();
		let mut ctes = Vec::new();
		if let Some(with) = with {
			let bound =
				crate::binder::mysql::bind_with_clause(with, &mut scope, catalog, &policy, true)?;
			ctes.extend(bound.ctes.into_iter().map(|cte| *cte.query));
		}
		Ok(Self {
			catalog,
			policy,
			scope,
			bound: RefCell::new(Bound {
				bindings: Vec::new(),
				ctes: vec![false; ctes.len()],
				subqueries: 0,
				reads: Vec::new(),
			}),
			ctes,
		})
	}

	/// Bind a MySQL subquery expression (`(SELECT ...)` or `EXISTS (SELECT ...)`).
	fn bind_mysql(&self, subquery: &surrealdb_mysql::ast::expr::Expr) -> Result<Expr, PlanError> {
		let bound =
			crate::binder::mysql::bind_expr(subquery, &self.scope, self.catalog, &self.policy)
				.map_err(|error| {
					if let PlanError::MissingFromClauseEntry(table) = &error {
						return PlanError::UnsupportedStatement(format!(
							"a subquery that reads the row of the write it is in (table \"{table}\")"
						));
					}
					error
				})?;
		self.bind_bound_expr(&bound)
	}

	/// Bind the subquery of a MySQL `expr [NOT] IN (SELECT ...)` predicate as an array variable.
	fn bind_mysql_in_subquery(
		&self,
		subquery: &surrealdb_mysql::ast::stmt::SelectStmt,
	) -> Result<Expr, PlanError> {
		let bound = crate::binder::mysql::bind_select(
			subquery,
			self.catalog,
			&self.policy,
			Some(std::sync::Arc::new(self.scope.clone())),
		)
		.map_err(|error| {
			if let PlanError::MissingFromClauseEntry(table) = &error {
				return PlanError::UnsupportedStatement(format!(
					"a subquery that reads the row of the write it is in (table \"{table}\")"
				));
			}
			error
		})?;
		match bound.targets.len() {
			1 => {}
			0 => return Err(PlanError::SubqueryHasTooFewColumns),
			_ => return Err(PlanError::SubqueryHasTooManyColumns),
		}
		self.bind_bound_expr(&BoundExpr::ArraySubquery(Box::new(bound)))
	}

	/// Bind an already-bound single-column `BoundSelect` as a flat array variable before the write.
	fn bind_bound_array(&self, query: BoundSelect) -> Result<Expr, PlanError> {
		self.bind_bound_expr(&BoundExpr::ArraySubquery(Box::new(query)))
	}

	fn bind_bound_expr(&self, bound: &BoundExpr) -> Result<Expr, PlanError> {
		let bound = fold_expr(bound, &self.policy)?;
		let mut reads = Vec::new();
		crate::read_tables::expr_tables(&bound, &mut reads);
		let (bound, scalar) = if let BoundExpr::ScalarSubquery(mut rows) = bound {
			rows.limit.get_or_insert(BoundExpr::Literal(BoundLiteral::Integer(2)));
			(BoundExpr::ArraySubquery(rows), true)
		} else {
			(bound, false)
		};
		let value = lower_bound_expr(&bound, &self.policy)?;
		self.bind_read_ctes(&value)?;
		let mut state = self.bound.borrow_mut();
		state.reads.extend(reads);
		let name = format!("{SUBQUERY_VARIABLE}{}", state.subqueries);
		state.subqueries += 1;
		state.bindings.push(WriteBinding {
			name: name.clone(),
			plan: LogicalOp::Eval(LogicalEval {
				expr: value,
			}),
		});
		let read = Expr::Param(Param::from(name));
		Ok(if scalar {
			self.one_row_or_error(read)
		} else {
			read
		})
	}

	/// The statement `statement`, with the variables its subqueries are bound to.
	fn finish(self, statement: Expr) -> PlannedWrite {
		let bound = self.bound.into_inner();
		PlannedWrite {
			bindings: bound.bindings,
			statement,
			reads: bound.reads,
		}
	}

	/// The value of `subquery`, a subquery expression, bound before the write runs.
	///
	/// `EXISTS` answers a boolean, and `ARRAY(...)` and the subquery of an `IN` the array of the
	/// values of its rows: each is the variable it is bound to. A scalar subquery binds its rows,
	/// no more than two of them, and its value is read where it is used: NULL when it has no row,
	/// and an error when it has more than one. A subquery that is evaluated only if a branch of
	/// the statement is taken (`CASE WHEN ... THEN (SELECT ...)`) therefore fails only if the
	/// branch is taken, though its rows are read either way.
	fn bind(&self, subquery: &surrealdb_pgsql::ast::expr::Expr) -> Result<Expr, PlanError> {
		let bound =
			bind_expr(subquery, &self.scope, self.catalog, &self.policy).map_err(|error| {
				// A table the subquery names and does not read from is the one the write is at.
				if let PlanError::MissingFromClauseEntry(table) = &error {
					return PlanError::UnsupportedStatement(format!(
						"a subquery that reads the row of the write it is in (table \"{table}\")"
					));
				}
				error
			})?;
		let bound = fold_expr(&bound, &self.policy)?;
		let mut reads = Vec::new();
		crate::read_tables::expr_tables(&bound, &mut reads);
		let (bound, scalar) = if let BoundExpr::ScalarSubquery(mut rows) = bound {
			// Two rows are enough to tell more than one from one.
			rows.limit.get_or_insert(BoundExpr::Literal(BoundLiteral::Integer(2)));
			(BoundExpr::ArraySubquery(rows), true)
		} else {
			(bound, false)
		};
		let value = lower_bound_expr(&bound, &self.policy)?;
		self.bind_read_ctes(&value)?;
		let mut state = self.bound.borrow_mut();
		state.reads.extend(reads);
		let name = format!("{SUBQUERY_VARIABLE}{}", state.subqueries);
		state.subqueries += 1;
		state.bindings.push(WriteBinding {
			name: name.clone(),
			plan: LogicalOp::Eval(LogicalEval {
				expr: value,
			}),
		});
		let read = Expr::Param(Param::from(name));
		Ok(if scalar {
			self.one_row_or_error(read)
		} else {
			read
		})
	}

	/// The value of a scalar subquery whose rows the variable `rows` holds: the row when there is
	/// one, NULL when there is none, and an error when there is more than one.
	fn one_row_or_error(&self, rows: Expr) -> Expr {
		let message = more_than_one_row_message(self.policy.dialect);
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(
				sql_null::raw(
					call("array::len", vec![rows.clone()]),
					BinaryOperator::MoreThan,
					Expr::Literal(Literal::Integer(1)),
				),
				Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(message))))),
			)],
			close: Some(sql_null::raw(
				Expr::Idiom(Idiom(vec![Part::Start(rows), Part::index_int(0)])),
				BinaryOperator::NullCoalescing,
				Expr::Literal(Literal::Null),
			)),
		}))
	}

	/// Bind the common table expressions that `value`, the value of a binding, reads through
	/// their variables, each in front of the binding.
	fn bind_read_ctes(&self, value: &LogicalExpr) -> Result<(), PlanError> {
		let mut read = Vec::new();
		let _: ControlFlow<()> = value.visit_deep(&mut |expr| {
			if let LogicalExpr::Param(param) = expr
				&& let Some(index) = param
					.as_str()
					.strip_prefix(CTE_VARIABLE)
					.and_then(|index| index.parse::<usize>().ok())
			{
				read.push(index);
			}
			ControlFlow::Continue(())
		});
		for index in read {
			self.bind_cte(index)?;
		}
		Ok(())
	}

	/// Bind the rows of the common table expression `index`, behind those of the ones its query
	/// reads. Rows already bound are not bound again.
	fn bind_cte(&self, index: usize) -> Result<(), PlanError> {
		let Some(query) = self.ctes.get(index) else {
			return Ok(());
		};
		if self.bound.borrow().ctes[index] {
			return Ok(());
		}
		let mut query = query.clone();
		fold_select(&mut query, &self.policy)?;
		let rows = LogicalExpr::Subquery(Box::new(lower_bound_derived(&query, &self.policy)?));
		self.bind_read_ctes(&rows)?;
		let mut state = self.bound.borrow_mut();
		state.ctes[index] = true;
		state.bindings.push(WriteBinding {
			name: cte_variable(index),
			plan: LogicalOp::Eval(LogicalEval {
				expr: rows,
			}),
		});
		Ok(())
	}
}

/// An operand of an `id` comparison that names a record of the table: the key as an integer or
/// string literal, or a bound parameter, or the value of a column or an expression, which holds the
/// key or a record link to the row.
enum WriteKey {
	Int(i64),
	Str(String),
	Param(String),
	Value(Expr),
}

fn is_comparison(op: &BinaryOperator) -> bool {
	matches!(
		op,
		BinaryOperator::Equal
			| BinaryOperator::NotEqual
			| BinaryOperator::LessThan
			| BinaryOperator::LessThanEqual
			| BinaryOperator::MoreThan
			| BinaryOperator::MoreThanEqual
	)
}

/// Whether a call of `name` answers a date, timestamp or datetime whatever its arguments.
fn returns_instant(name: &str, dialect: SqlDialect) -> bool {
	matches!(
		FunctionRegistry::infer_return_type(&name.to_ascii_lowercase(), dialect, &[]),
		crate::SqlType::Date | crate::SqlType::Timestamp | crate::SqlType::TimestampTz
	)
}

/// A text literal beside an operand of the date or time type `other`: the literal cast to that
/// type, so that it compares as the value it spells. Any other operand is left as it is.
fn temporal_text_operand(value: Expr, other: SqlType, dialect: SqlDialect) -> (Expr, bool) {
	let name = crate::lower::temporal::cast_name(other, dialect);
	if name.is_empty()
		|| other == SqlType::Timetz
		|| !matches!(value, Expr::Literal(Literal::String(_)))
	{
		return (value, false);
	}
	let kind = crate::lower::expr::cast_kind(name, dialect);
	let value = datetime_text_literal(&kind, value);
	(
		Expr::Prefix {
			op: PrefixOperator::Cast(kind),
			expr: Box::new(value),
		},
		true,
	)
}

/// The comparison `l op r` where an operand is a date, timestamp or datetime by its syntax
/// (`instant`) or a column of the target table of a date or time type (`lt` and `rt`, `Unknown`
/// for an operand that is not one).
///
/// A text literal beside such a column is read as the column's type. Otherwise an operand of
/// another instant type, a parameter or an expression is promoted at run time by
/// [`sql_null::promoting_comparison`], since SurrealQL orders values of different kinds by kind.
fn temporal_comparison(
	(l, lt): (Expr, SqlType),
	op: BinaryOperator,
	(r, rt): (Expr, SqlType),
	instant: bool,
	dialect: SqlDialect,
) -> Expr {
	let (l, left_cast) = temporal_text_operand(l, rt, dialect);
	let (r, right_cast) = temporal_text_operand(r, lt, dialect);
	let column = lt.is_temporal() || rt.is_temporal();
	let sql_nulls = dialect == SqlDialect::Postgres;
	if instant || (column && !left_cast && !right_cast) {
		sql_null::promoting_comparison(l, op, r, sql_nulls)
	} else if sql_nulls {
		sql_null::binary(l, op, r)
	} else {
		Expr::Binary {
			left: Box::new(l),
			op,
			right: Box::new(r),
		}
	}
}

/// The date or time type of the target table's column that `expr` names, by its syntax.
fn pgsql_temporal_column(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> SqlType {
	match (expr, scope) {
		(surrealdb_pgsql::ast::expr::Expr::ColumnRef(col), Some(scope)) => {
			scope.temporal_column(&col.fields, SqlDialect::Postgres)
		}
		_ => SqlType::Unknown,
	}
}

/// What the statement says about an operand of `||` in a write: the type of a column of the target
/// table, of a number or a boolean literal and of a cast, and the type the client declared for a
/// parameter (as the binder reads it); a string literal is flagged; anything else (`NULL`, a call)
/// is left open.
fn pgsql_concat_operand(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> crate::array_concat::Operand {
	use surrealdb_pgsql::ast::expr::Expr as PgExpr;
	use surrealdb_pgsql::ast::literal::Literal as PgLiteral;
	let typed = |ty| crate::array_concat::Operand {
		ty: Some(ty),
		string_literal: false,
	};
	if let PgExpr::ColumnRef(col) = expr {
		return scope
			.row_column_type(&col.fields)
			.filter(|ty| *ty != SqlType::Unknown)
			.map_or_else(Default::default, typed);
	}
	if let PgExpr::Literal {
		lit,
		..
	} = expr
	{
		return match lit {
			PgLiteral::Integer(value) => typed(if i32::try_from(*value).is_ok() {
				SqlType::Int4
			} else {
				SqlType::Int8
			}),
			PgLiteral::Float(_) | PgLiteral::Numeric(_) => typed(SqlType::Numeric),
			PgLiteral::Boolean(_) => typed(SqlType::Bool),
			PgLiteral::String(_) => crate::array_concat::Operand {
				ty: None,
				string_literal: true,
			},
			PgLiteral::Null
			| PgLiteral::BitString {
				..
			} => Default::default(),
		};
	}
	if let PgExpr::TypeCast {
		data_type,
		..
	} = expr
	{
		let ty = SqlType::from_name(&data_type.name.parts.join("."));
		return if ty == SqlType::Unknown {
			Default::default()
		} else if data_type.array_bounds.is_empty() {
			typed(ty)
		} else {
			SqlType::array_of(ty).map_or_else(Default::default, typed)
		};
	}
	if let PgExpr::Param {
		id,
		..
	} = expr
	{
		return usize::try_from(*id).map_or_else(
			|_| Default::default(),
			|number| crate::binder::containment::parameter_concat_operand(number, scope.catalog),
		);
	}
	if let PgExpr::Grouping {
		expr,
		..
	} = expr
	{
		return pgsql_concat_operand(expr, scope);
	}
	Default::default()
}

fn mysql_temporal_column(
	expr: &surrealdb_mysql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> SqlType {
	match (expr, scope) {
		(surrealdb_mysql::ast::expr::Expr::ColumnRef(col), Some(scope)) => {
			scope.temporal_column(&col.fields, SqlDialect::MySql)
		}
		_ => SqlType::Unknown,
	}
}

/// Whether the expression is, by its syntax, a date, timestamp or datetime: a call of a function
/// that answers one, or a cast to one.
fn pgsql_is_instant(expr: &surrealdb_pgsql::ast::expr::Expr) -> bool {
	if let surrealdb_pgsql::ast::expr::Expr::FunctionCall {
		name,
		..
	} = expr
	{
		name.parts.last().is_some_and(|name| returns_instant(name, SqlDialect::Postgres))
	} else if let surrealdb_pgsql::ast::expr::Expr::TypeCast {
		data_type,
		..
	} = expr
	{
		matches!(
			crate::lower::ddl::map_pgsql_type(data_type),
			surrealdb_expr::expr::Kind::Date
				| surrealdb_expr::expr::Kind::Timestamp
				| surrealdb_expr::expr::Kind::Datetime
		)
	} else {
		false
	}
}

fn mysql_is_instant(expr: &surrealdb_mysql::ast::expr::Expr) -> bool {
	if let surrealdb_mysql::ast::expr::Expr::FunctionCall {
		name,
		..
	} = expr
	{
		returns_instant(name, SqlDialect::MySql)
	} else if let surrealdb_mysql::ast::expr::Expr::Cast {
		target_type,
		..
	} = expr
	{
		matches!(
			crate::lower::expr::cast_kind(target_type, SqlDialect::MySql),
			surrealdb_expr::expr::Kind::Date
				| surrealdb_expr::expr::Kind::Timestamp
				| surrealdb_expr::expr::Kind::Datetime
		)
	} else {
		false
	}
}

fn call(name: &str, arguments: Vec<Expr>) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal(name.to_string()),
		arguments,
	}))
}

/// The stored `id` field.
fn stored_id() -> Expr {
	Expr::Idiom(Idiom::field("id".to_string()))
}

/// `record::id(id)`: the key of the stored record id.
fn record_key() -> Expr {
	call("record::id", vec![stored_id()])
}

/// The key of the link `record`: `IF type::is_record(record) THEN record::id(record) ELSE record
/// END`. A value that is no link (`NULL`, absent) is its own key. It is spelled as the `SELECT`
/// lowering spells the key of a link column, so that one predicate lowers alike in a read and in a
/// write.
fn guarded_key(record: Expr) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			call(RECORD_KIND, vec![record.clone()]),
			call("record::id", vec![record.clone()]),
		)],
		close: Some(record),
	}))
}

/// The record of `table` that `key` names. An absent or `NULL` parameter names no record, so it
/// gives `NONE` rather than the record `type::record` would name by the string `"NONE"` or
/// `"NULL"`.
fn record_named(table: &str, key: &WriteKey) -> Expr {
	record_named_with(table, key, Literal::None)
}

/// The record of `table` that `key` names, or `no_record` when the key names none.
fn record_named_with(table: &str, key: &WriteKey, no_record: Literal) -> Expr {
	let key_lit = |key| {
		Expr::Literal(Literal::RecordId(RecordIdLit {
			table: TableName::from(table),
			key,
		}))
	};
	match key {
		WriteKey::Int(i) => key_lit(RecordIdKeyLit::Number(*i)),
		WriteKey::Str(s) => key_lit(RecordIdKeyLit::String(Strand::from(s.as_str()))),
		WriteKey::Param(name) => {
			record_named_by_value_with(table, Expr::Param(Param::from(name.clone())), no_record)
		}
		WriteKey::Value(value) => record_named_by_value_with(table, value.clone(), no_record),
	}
}

/// `IF <value is no key of one of kinds> THEN <otherwise> ELSE type::record(<table>, <value>) END`.
///
/// A value is no key when it is the empty string, which `type::record` refuses, or none of `kinds`,
/// which are [`KEY_KINDS`] or [`NAMING_KINDS`].
fn record_if_key(table: &str, value: Expr, kinds: &[&str], otherwise: Expr) -> Expr {
	let test = |name: &&str| call(name, vec![value.clone()]);
	let either = |left, right| Expr::Binary {
		left: Box::new(left),
		op: BinaryOperator::Or,
		right: Box::new(right),
	};
	let is_key = kinds.iter().map(test).reduce(either).expect("a list of key kinds");
	let empty = Expr::Binary {
		left: Box::new(value.clone()),
		op: BinaryOperator::Equal,
		right: Box::new(Expr::Literal(Literal::String(Strand::from("")))),
	};
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			either(
				empty,
				Expr::Prefix {
					op: PrefixOperator::Not,
					expr: Box::new(is_key),
				},
			),
			otherwise,
		)],
		close: Some(call(
			"type::record",
			vec![Expr::Literal(Literal::String(Strand::from(table))), value],
		)),
	}))
}

/// The record of `table` that `value` names: by its key when it is a record link, and by the value
/// itself otherwise (`type::record`). A value that is no record key (an empty string, a float, a
/// boolean, a datetime, `NULL`, absent) names no record, so it gives `no_record` rather than the
/// record `type::record` would name by its text, or the error it raises for an empty key.
fn record_named_by_value_with(table: &str, value: Expr, no_record: Literal) -> Expr {
	record_if_key(table, value, &NAMING_KINDS, Expr::Literal(no_record))
}

/// `id = <record of table named by key>` (or `!=`), the form the engine reads a record by directly.
fn id_compare(table: &str, key: &WriteKey, op: BinaryOperator) -> Expr {
	Expr::Binary {
		left: Box::new(stored_id()),
		op,
		right: Box::new(record_named(table, key)),
	}
}

/// `id IN [<records of table named by keys>]` (or `NOT IN`); of one key, the equality the engine
/// reads a record by.
fn id_in(table: &str, keys: &[WriteKey], negated: bool) -> Expr {
	if let [key] = keys {
		let op = if negated {
			BinaryOperator::NotEqual
		} else {
			BinaryOperator::Equal
		};
		return id_compare(table, key, op);
	}
	Expr::Binary {
		left: Box::new(stored_id()),
		op: if negated {
			BinaryOperator::NotInside
		} else {
			BinaryOperator::Inside
		},
		right: Box::new(Expr::Literal(Literal::Array(
			keys.iter().map(|key| record_named(table, key)).collect(),
		))),
	}
}

/// The `id` of the row a `DELETE` removed.
fn deleted_id() -> Expr {
	deleted_field("id")
}

/// The field `field` of the row a `DELETE` removed.
fn deleted_field(field: &str) -> Expr {
	Expr::Idiom(Idiom(vec![
		Part::Start(Expr::Param(Param::from("before".to_string()))),
		Part::Field(Strand::from(field)),
	]))
}

/// The row a `DELETE` removed, in full, with `id` as the record key.
fn deleted_row_with_key() -> Fields {
	let before = Expr::Param(Param::from("before".to_string()));
	let key = Expr::Literal(Literal::Object(vec![ObjectEntry {
		key: Strand::from("id"),
		value: call("record::id", vec![deleted_id()]),
	}]));
	Fields::Value(Box::new(Selector {
		expr: call("object::extend", vec![before, key]),
		alias: None,
	}))
}

/// The fields of a row echoed or returned in full: every field, with `id` as the record key.
fn row_with_key() -> Fields {
	Fields::Select(vec![
		Field::All,
		Field::Single(Selector {
			expr: record_key(),
			alias: Some(Idiom::field("id".to_string())),
		}),
	])
}

/// Make `fields`, the projection list of a statement over the target table, read a wildcard's
/// `id` as the key: the key follows the last wildcard and replaces its record id (under the
/// table's SQL key column name).
fn wildcard_id_as_key(fields: &mut Vec<Field>, key_column: &str) {
	if let Some(last_all) = fields.iter().rposition(|f| matches!(f, Field::All)) {
		fields.insert(
			last_all + 1,
			Field::Single(Selector {
				expr: record_key(),
				alias: Some(Idiom::field(key_column.to_owned())),
			}),
		);
	}
}

// ============================================================================
// Record link columns
// ============================================================================

/// `build(value)` with `value` evaluated once: a literal, a parameter or a column is used as it
/// is, and any other expression (which may be costly or volatile, a function call for one) is bound
/// by a `LET` in a block that holds the result.
fn evaluated_once(value: Expr, build: impl FnOnce(Expr) -> Expr) -> Expr {
	if matches!(value, Expr::Literal(_) | Expr::Param(_) | Expr::Idiom(_)) {
		return build(value);
	}
	let name = "_link";
	Expr::Block(Box::new(Block(vec![
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(name),
			what: value,
			kind: None,
		})),
		build(Expr::Param(Param::from(name.to_string()))),
	])))
}

/// The record literal `table:<key>` for an integer or non-empty string literal `value`.
fn record_literal(table: &str, value: &Expr) -> Option<Expr> {
	let key = match value {
		Expr::Literal(Literal::Integer(i)) => RecordIdKeyLit::Number(*i),
		Expr::Literal(Literal::String(s)) if !s.as_str().is_empty() => {
			RecordIdKeyLit::String(s.clone())
		}
		Expr::Literal(_)
		| Expr::Param(_)
		| Expr::Idiom(_)
		| Expr::Table(_)
		| Expr::Mock(_)
		| Expr::Block(_)
		| Expr::Constant(_)
		| Expr::Prefix {
			..
		}
		| Expr::Postfix {
			..
		}
		| Expr::Binary {
			..
		}
		| Expr::FunctionCall(_)
		| Expr::Closure(_)
		| Expr::Break
		| Expr::Continue
		| Expr::Return(_)
		| Expr::Throw(_)
		| Expr::IfElse(_)
		| Expr::Select(_)
		| Expr::Create(_)
		| Expr::Update(_)
		| Expr::Upsert(_)
		| Expr::Delete(_)
		| Expr::Relate(_)
		| Expr::Insert(_)
		| Expr::Define(_)
		| Expr::Remove(_)
		| Expr::Rebuild(_)
		| Expr::Alter(_)
		| Expr::Info(_)
		| Expr::Foreach(_)
		| Expr::Let(_)
		| Expr::Sleep(_)
		| Expr::Explain {
			..
		} => return None,
	};
	Some(Expr::Literal(Literal::RecordId(RecordIdLit {
		table: TableName::from(table),
		key,
	})))
}

/// `value`, written to a column that holds record links to `table`.
///
/// An integer or non-empty string literal is the record literal `table:<key>`. A value that is a
/// record when evaluated is left as it is, even a record of another table, which the column's own
/// type check judges. An integer, non-empty string, uuid, array or object is the record
/// `type::record(<table>, <value>)` names. Anything else is left as it is, for the type check of
/// the column to accept (`NONE`) or refuse: a float, a boolean, a datetime, `NULL` or the empty
/// string is no key.
pub(crate) fn link_value(table: &str, value: Expr) -> Expr {
	if let Some(record) = record_literal(table, &value) {
		return record;
	}
	if matches!(value, Expr::Literal(_)) {
		return value;
	}
	evaluated_once(value, |value| record_if_key(table, value.clone(), &KEY_KINDS, value))
}

/// The operand `lowered` of a comparison with a column that holds record links to `table`, as the
/// record it names. `column` is the column reference the operand was written as, if it was one.
///
/// A key is the record literal `table:<key>`, and a parameter, a column or an expression is the
/// record `type::record(<table>, <value>)` names, or `NULL` when it names none, which a link never
/// equals. The `id` of `table` and a link column to `table` are compared as stored, and the `id` of
/// another table is compared by its key. A literal that is no key is left as it is.
fn link_comparand(
	scope: &IdScope<'_>,
	table: &str,
	lowered: Expr,
	column: Option<&[String]>,
) -> Expr {
	link_comparand_with(scope, table, lowered, column, false)
}

fn link_comparand_with(
	scope: &IdScope<'_>,
	table: &str,
	lowered: Expr,
	column: Option<&[String]>,
	preserve_value: bool,
) -> Expr {
	if let Some(fields) = column {
		if scope.reads_key(fields) && table == scope.table {
			return stored_id();
		}
		if let Some((name, link)) = scope.link_of(fields)
			&& link == table
		{
			return Expr::Idiom(Idiom::field(name));
		}
	}
	let lowered = read_as_key(scope, table, lowered);
	if let Some(record) = record_literal(table, &lowered) {
		return record;
	}
	if preserve_value
		&& let Expr::Literal(Literal::Float(value)) = &lowered
		&& let Some(value) = surrealdb_expr::val::Number::Float(*value).as_int_lossless()
	{
		return record_named(table, &WriteKey::Int(value));
	}
	if preserve_value
		&& let Expr::Literal(Literal::Decimal(value)) = &lowered
		&& let Some(value) = surrealdb_expr::val::Number::Decimal(*value).as_int_lossless()
	{
		return record_named(table, &WriteKey::Int(value));
	}

	if matches!(lowered, Expr::Literal(_)) {
		return lowered;
	}
	evaluated_once(lowered, |value| {
		if preserve_value {
			let fallback = sql_null::raw(
				value.clone(),
				BinaryOperator::NullCoalescing,
				Expr::Literal(Literal::Null),
			);
			record_if_key(table, value, &NAMING_KINDS, fallback)
		} else {
			record_named_by_value_with(table, value, Literal::Null)
		}
	})
}

/// `<column> = <record>` (or `!=`) of the link column `column`.
fn link_compare(column: String, op: BinaryOperator, record: Expr) -> Expr {
	Expr::Binary {
		left: Box::new(Expr::Idiom(Idiom::field(column))),
		op,
		right: Box::new(record),
	}
}

/// `<column> IN [<records>]` (or `NOT IN`) of the link column `column`; of one record, the equality
/// the engine reads by an index.
fn link_in(column: String, mut records: Vec<Expr>, negated: bool) -> Expr {
	if records.len() == 1
		&& let Some(record) = records.pop()
	{
		let op = if negated {
			BinaryOperator::NotEqual
		} else {
			BinaryOperator::Equal
		};
		return link_compare(column, op, record);
	}
	Expr::Binary {
		left: Box::new(Expr::Idiom(Idiom::field(column))),
		op: if negated {
			BinaryOperator::NotInside
		} else {
			BinaryOperator::Inside
		},
		right: Box::new(Expr::Literal(Literal::Array(records))),
	}
}

/// [`link_value`] for a column that admits `NONE` (`admits_none`): SQL `NULL` is stored as `NONE`,
/// which reads back as `NULL`. A column that does not admit `NONE` keeps refusing `NULL`.
pub(crate) fn link_assignment(table: &str, value: Expr, admits_none: bool) -> Expr {
	if !admits_none {
		return link_value(table, value);
	}
	if matches!(value, Expr::Literal(Literal::Null)) {
		return Expr::Literal(Literal::None);
	}
	let converted = link_value(table, value);
	if matches!(converted, Expr::Literal(_)) {
		return converted;
	}
	evaluated_once(converted, |value| {
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(
				Expr::Binary {
					left: Box::new(value.clone()),
					op: BinaryOperator::Equal,
					right: Box::new(Expr::Literal(Literal::Null)),
				},
				Expr::Literal(Literal::None),
			)],
			close: Some(value),
		}))
	})
}

/// The `(column, NULL)` entries a row is written with for the columns of the target table that
/// hold NULL in a row that gives them no value, apart from the columns `listed`.
fn null_entries(scope: &IdScope<'_>, listed: &[String]) -> Vec<(Idiom, Expr)> {
	scope
		.omitted_null_columns(listed)
		.into_iter()
		.map(|column| (Idiom::field(scope.stored_column(&column)), Expr::Literal(Literal::Null)))
		.collect()
}

/// The assignments that make an existing row the row `REPLACE` writes when the statement lists
/// `listed`: each column it leaves out is set to `NULL`, or to its default.
fn reset_assignments(scope: &IdScope<'_>, listed: &[String]) -> Vec<Assignment> {
	let nulls = scope
		.omitted_null_columns(listed)
		.into_iter()
		.map(|column| (column, Expr::Literal(Literal::Null)));
	let defaults = scope.omitted_default_columns(listed);
	nulls
		.chain(defaults)
		.map(|(column, value)| Assignment {
			place: Idiom::field(scope.stored_column(&column)),
			operator: AssignOperator::Assign,
			value,
		})
		.collect()
}

/// A row with no value of its own, as an object of the columns that hold NULL in it.
fn null_row(scope: &IdScope<'_>) -> Expr {
	Expr::Literal(Literal::Object(
		scope
			.omitted_null_columns(&[])
			.into_iter()
			.map(|column| ObjectEntry {
				key: Strand::from(scope.stored_column(&column).as_str()),
				value: Expr::Literal(Literal::Null),
			})
			.collect(),
	))
}

/// Add `NULL AS column` to the items of the `SELECT` that is the source of an `INSERT` of the
/// columns `listed`, for each column of the target table that holds NULL in a row that gives it no
/// value. An `INSERT` that lists no columns takes every column of the target from the `SELECT`, so
/// it is left as it is.
fn append_null_fields(scope: &IdScope<'_>, listed: &[String], fields: &mut Fields) {
	let Fields::Select(items) = fields else {
		return;
	};
	if listed.is_empty() {
		return;
	}
	items.extend(null_entries(scope, listed).into_iter().map(|(column, value)| {
		Field::Single(Selector {
			expr: value,
			alias: Some(column),
		})
	}));
}

/// The `value` written to the column `column` of the target table, converted by [`link_assignment`]
/// when the column is a link column.
fn assigned_value(scope: &IdScope<'_>, column: &str, value: Expr) -> Expr {
	match scope.link_column(column) {
		Some(table) => {
			let admits_none = scope.link_admits_none(column);
			link_assignment(&table, read_as_key(scope, &table, value), admits_none)
		}
		None if scope.holds_label_set(column) => label_set_value(value),
		None if scope.json_column(column) => json_value(scope, value),
		None => text_assignment(scope.write_type(column), value),
	}
}

/// Whether `value` reads a value that is JSON already: a `json` or `jsonb` column of the target
/// table, or the same column of the proposed row `$excluded`, whose values have been written as the
/// columns hold them.
fn reads_stored_json(scope: &IdScope<'_>, value: &Expr) -> bool {
	let Expr::Idiom(Idiom(parts)) = value else {
		return false;
	};
	match parts.as_slice() {
		[Part::Field(column)] => scope.json_column(column.as_str()),
		[Part::Start(Expr::Param(param)), Part::Field(column)] => {
			scope.excluded == "excluded"
				&& *param == Param::from("excluded".to_string())
				&& scope.json_column(column.as_str())
		}
		_ => false,
	}
}

/// The `value` written to a `json` or `jsonb` column: text is JSON text, parsed into the value it
/// spells, with the last of duplicate keys kept. Any other value is a JSON value already and is
/// written as it is, for the column's declared type to judge. A value read from a stored JSON
/// value (see [`reads_stored_json`]) is written as it is whatever it holds, since a string there
/// is a JSON string, not JSON text.
fn json_value(scope: &IdScope<'_>, value: Expr) -> Expr {
	if reads_stored_json(scope, &value) {
		return value;
	}
	// A PostgreSQL wire parameter already decoded with OID `json` (114) or `jsonb` (3802) carries
	// its structured JSON value (so a `Value::String` is a JSON string, not JSON text to decode
	// again).
	if let Expr::Param(ref param) = value
		&& let Some(num) = param.as_str().strip_prefix('_').and_then(|s| s.parse::<usize>().ok())
		&& matches!(scope.catalog.bound_parameter_type(num), Some(114 | 3802))
	{
		return value;
	}
	evaluated_once(value, |value| {
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(
				call("type::is_string", vec![value.clone()]),
				call("encoding::json::decode", vec![value.clone()]),
			)],
			close: Some(value),
		}))
	})
}

/// The `value` written to a column that holds a set of enum labels (a MySQL `SET`): text is the
/// comma-separated list of the members, and the empty text is the empty set. Any other value is
/// written as it is, and the column's kind judges the members.
fn label_set_value(value: Expr) -> Expr {
	evaluated_once(value, |value| {
		let text = |s: &str| Expr::Literal(Literal::String(Strand::from(s)));
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(
				call("type::is_string", vec![value.clone()]),
				Expr::IfElse(Box::new(IfelseStatement {
					exprs: vec![(
						Expr::Binary {
							left: Box::new(value.clone()),
							op: BinaryOperator::Equal,
							right: Box::new(text("")),
						},
						Expr::Literal(Literal::Array(Vec::new())),
					)],
					close: Some(call("string::split", vec![value.clone(), text(",")])),
				})),
			)],
			close: Some(value),
		}))
	})
}

/// The key `key` an `id` comparison names, read as the type of the table's `id` when it is text: a
/// parameter or a text literal compared with an integer `id` names the record of that integer key.
fn typed_key(scope: &IdScope<'_>, key: WriteKey) -> WriteKey {
	let ty = scope.write_type("id");
	if let WriteKey::Param(name) = &key
		&& text_is_read_as(ty)
	{
		return WriteKey::Value(text_assignment(ty, Expr::Param(Param::from(name.clone()))));
	}
	if let WriteKey::Str(text) = &key
		&& KeyRead::of(ty) == KeyRead::Int
		&& let Ok(number) = text.parse::<i64>()
	{
		return WriteKey::Int(number);
	}
	key
}

/// `value`, compared with the key of `table`, read as the type of that table's `id` when it is
/// text: an integer `id` is named by `'7'` and by a parameter that holds `'7'`.
fn read_as_key(scope: &IdScope<'_>, table: &str, value: Expr) -> Expr {
	let ty = scope.catalog.write_type(scope.schema.as_deref(), table, "id");
	if let Expr::Literal(Literal::String(text)) = &value
		&& KeyRead::of(ty) == KeyRead::Int
		&& let Ok(number) = text.as_str().parse::<i64>()
	{
		return Expr::Literal(Literal::Integer(number));
	}
	if matches!(value, Expr::Param(_) | Expr::Literal(Literal::String(_)))
		&& KeyRead::of(ty) == KeyRead::Uuid
	{
		return text_assignment(ty, value);
	}
	if matches!(value, Expr::Param(_)) {
		return text_assignment(ty, value);
	}
	value
}

/// `text`, read as a value of the type `ty`; `None` for a type text is not read as.
fn read_text_as(ty: SqlType, text: Expr) -> Option<Expr> {
	if ty == SqlType::Json {
		return Some(call("encoding::json::decode", vec![text]));
	}
	let kind = if matches!(ty, SqlType::Int2 | SqlType::Int4 | SqlType::Int8) {
		Kind::Int
	} else if matches!(ty, SqlType::Float4 | SqlType::Float8) {
		Kind::Float
	} else if ty == SqlType::Numeric {
		Kind::Decimal
	} else if ty == SqlType::Bool {
		Kind::Bool
	} else if ty == SqlType::TimestampTz {
		Kind::Datetime
	} else if ty == SqlType::UInt8 {
		Kind::U64
	} else if ty == SqlType::Uuid {
		Kind::Uuid
	} else {
		return None;
	};
	Some(Expr::Prefix {
		op: PrefixOperator::Cast(kind),
		expr: Box::new(text),
	})
}

/// Whether text written to a column of type `ty` is read as that type.
fn text_is_read_as(ty: SqlType) -> bool {
	read_text_as(ty, Expr::Literal(Literal::None)).is_some()
}

/// The `value` written to a column of type `ty`, read as that type when it is text: a client that
/// sends every parameter as text writes `'42'` to an integer column, `'{"a":1}'` to a `json`
/// column. A value that is not text, a `NULL` and a column of any other type are written as they
/// are. A parameter is read as text only when the request says its parameters carry no declared
/// type.
fn text_assignment(ty: SqlType, value: Expr) -> Expr {
	read_text_assignment(ty, value, true)
}

/// [`text_assignment`], where `untyped_params_only` says whether the text of a parameter is read
/// as the type only when the request's parameters carry no declared type (`true`), or always
/// (`false`).
fn read_text_assignment(ty: SqlType, value: Expr, untyped_params_only: bool) -> Expr {
	if !matches!(value, Expr::Param(_) | Expr::Literal(Literal::String(_))) || !text_is_read_as(ty)
	{
		return value;
	}
	let is_param = matches!(value, Expr::Param(_));
	evaluated_once(value, |value| {
		let converted = read_text_as(ty, value.clone()).unwrap_or_else(|| value.clone());
		let is_text = call("type::is_string", vec![value.clone()]);
		let condition = if is_param && untyped_params_only {
			Expr::Binary {
				left: Box::new(is_text),
				op: BinaryOperator::And,
				right: Box::new(Expr::Param(Param::from(
					crate::lower::id_key::UNTYPED_PARAMS_VAR.to_string(),
				))),
			}
		} else {
			is_text
		};
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(condition, converted)],
			close: Some(value),
		}))
	})
}

/// The text literal `text`.
fn string_literal_expr(text: &str) -> Expr {
	Expr::Literal(Literal::String(Strand::from(text)))
}

/// `left = right`.
fn equals(left: Expr, right: Expr) -> Expr {
	Expr::Binary {
		left: Box::new(left),
		op: BinaryOperator::Equal,
		right: Box::new(right),
	}
}

/// `left OR right`.
fn either(left: Expr, right: Expr) -> Expr {
	Expr::Binary {
		left: Box::new(left),
		op: BinaryOperator::Or,
		right: Box::new(right),
	}
}

/// The `value` written to the column `column` of the target table by a MySQL statement: converted
/// as [`assigned_value`] converts it, except for the columns whose type MySQL reads an assigned
/// value as. Text is read as the type of the column whether or not its parameter has a declared
/// type, as a string given to a `DECIMAL`, `DATETIME` or `BIGINT UNSIGNED` column is the number
/// or the instant it spells; and `0` and `1` are the values of a `BOOLEAN` column, which MySQL
/// keeps as a `TINYINT(1)`.
fn assigned_mysql_value(scope: &IdScope<'_>, column: &str, value: Expr) -> Expr {
	if scope.link_column(column).is_some()
		|| scope.holds_label_set(column)
		|| scope.json_column(column)
	{
		return assigned_value(scope, column, value);
	}
	let ty = scope.mysql_write_type(column);
	let is_bit_col =
		scope.catalog.column_type(scope.schema.as_deref(), &scope.table, column) == SqlType::Bit;
	if is_bit_col {
		if let Expr::Literal(Literal::Bytes(b)) = &value
			&& b.0.len() <= 8
		{
			let bits = b.0.iter().fold(0u64, |acc, byte| (acc << 8) | u64::from(*byte));
			return Expr::Literal(Literal::U64(bits));
		}
		if let Expr::Literal(Literal::String(s)) = &value
			&& s.len() <= 8
			&& (s.is_empty() || s.bytes().any(|b| !b.is_ascii_digit()))
		{
			let bits = s.as_bytes().iter().fold(0u64, |acc, byte| (acc << 8) | u64::from(*byte));
			return Expr::Literal(Literal::U64(bits));
		}
	}
	if matches!(ty, SqlType::Int2 | SqlType::Int4 | SqlType::Int8)
		&& let Expr::Literal(Literal::Bool(flag)) = value
	{
		return Expr::Literal(Literal::Integer(i64::from(flag)));
	}
	if ty == SqlType::Bool {
		mysql_boolean_value(value)
	} else if matches!(ty, SqlType::Date | SqlType::Timestamp | SqlType::TimestampTz) {
		mysql_temporal_value(ty, value)
	} else if ty == SqlType::Interval {
		mysql_time_value(value)
	} else if ty == SqlType::Bytea {
		mysql_bytes_value(value)
	} else {
		read_text_assignment(ty, value, false)
	}
}

/// The boolean that the integer `1` or `0`, or the text `'1'` or `'0'`, is: `None` for any other
/// expression.
fn boolean_flag(value: &Expr) -> Option<bool> {
	if let Expr::Literal(Literal::Integer(number)) = value {
		return match number {
			1 => Some(true),
			0 => Some(false),
			_ => None,
		};
	}
	if let Expr::Literal(Literal::String(text)) = value {
		return match text.as_str() {
			"1" => Some(true),
			"0" => Some(false),
			_ => None,
		};
	}
	None
}

/// The `value` written to a `BOOLEAN` column: the integer `1` or `0`, or the text `'1'` or `'0'`,
/// is `true` or `false`, and any other text is read as the boolean it spells. A value of any other
/// kind, which is a boolean already or no value a column of booleans holds, is written as it is,
/// for the column's type to accept or refuse.
fn mysql_boolean_value(value: Expr) -> Expr {
	if let Some(flag) = boolean_flag(&value) {
		return Expr::Literal(Literal::Bool(flag));
	}
	if !matches!(value, Expr::Param(_)) {
		return read_text_assignment(SqlType::Bool, value, false);
	}
	let is_one = |value: &Expr| {
		either(
			equals(value.clone(), Expr::Literal(Literal::Integer(1))),
			equals(value.clone(), string_literal_expr("1")),
		)
	};
	let is_zero = |value: &Expr| {
		either(
			equals(value.clone(), Expr::Literal(Literal::Integer(0))),
			equals(value.clone(), string_literal_expr("0")),
		)
	};
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![
			(is_one(&value), Expr::Literal(Literal::Bool(true))),
			(is_zero(&value), Expr::Literal(Literal::Bool(false))),
		],
		close: Some(read_text_assignment(SqlType::Bool, value, false)),
	}))
}

/// The `value` written to a `DATE`, `DATETIME` or `TIMESTAMP` column of type `ty`: text, as MySQL
/// writes a date or a datetime (`2025-01-01`, `2025-01-01 10:20:30.123`), is read as the date or
/// instant it spells, in the form the engine reads. A value that is not text is written as it is.
fn mysql_temporal_value(ty: SqlType, value: Expr) -> Expr {
	let kind = crate::lower::expr::cast_kind(
		crate::lower::temporal::cast_name(ty, SqlDialect::MySql),
		SqlDialect::MySql,
	);
	let read = |text: Expr| Expr::Prefix {
		op: PrefixOperator::Cast(kind.clone()),
		expr: Box::new(text),
	};
	let is_date = ty == SqlType::Date;
	if let Expr::Literal(Literal::String(text)) = &value {
		let spelled = if is_date {
			mysql_date_part(text.as_str()).to_owned()
		} else {
			crate::lower::functions::normalize_datetime_text(text.as_str())
		};
		return read(string_literal_expr(&spelled));
	}
	if !matches!(value, Expr::Param(_)) {
		return value;
	}
	let text = if is_date {
		mysql_date_text(value.clone())
	} else {
		mysql_datetime_text(value.clone())
	};
	let is_temporal_obj = either(
		call("type::is_datetime", vec![value.clone()]),
		either(
			call("type::is_timestamp", vec![value.clone()]),
			call("type::is_date", vec![value.clone()]),
		),
	);
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![
			(call("type::is_string", vec![value.clone()]), read(text)),
			(is_temporal_obj, read(value.clone())),
		],
		close: Some(value),
	}))
}

/// The `value` written to a `BINARY`/`VARBINARY`/`BLOB` column: text is converted to its UTF-8
/// bytes (`<bytes> value`), while byte values and `NULL` are written as they are.
fn mysql_bytes_value(value: Expr) -> Expr {
	let to_bytes = |expr: Expr| Expr::Prefix {
		op: PrefixOperator::Cast(Kind::Bytes),
		expr: Box::new(expr),
	};
	if matches!(value, Expr::Literal(Literal::String(_))) {
		return to_bytes(value);
	}
	if !matches!(value, Expr::Param(_)) {
		return value;
	}
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(call("type::is_string", vec![value.clone()]), to_bytes(value.clone()))],
		close: Some(value),
	}))
}

/// The `value` written to a `TIME` column: text, as MySQL writes a time (`14:37:36`,
/// `-838:59:59`, `1 02:03:04`, `2:3`), is read as the interval it spells by the cast that
/// `CAST(text AS TIME)` is, and an integer literal as the time its digits spell
/// ([`time_text_of_number`]). A value that is neither, which is an interval already or none a
/// `TIME` column holds, is written as it is, for the column to accept or refuse. The cast refuses
/// text that is no time, and a number that is not one.
fn mysql_time_value(value: Expr) -> Expr {
	let read = |text: Expr| Expr::Prefix {
		op: PrefixOperator::Cast(Kind::Interval),
		expr: Box::new(text),
	};
	if matches!(value, Expr::Literal(Literal::String(_))) {
		return read(value);
	}
	if let Expr::Literal(Literal::Integer(number)) = &value {
		return match time_text_of_number(*number) {
			Some(text) => read(string_literal_expr(&text)),
			None => value,
		};
	}
	if !matches!(value, Expr::Param(_)) {
		return value;
	}
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(call("type::is_string", vec![value.clone()]), read(value.clone()))],
		close: Some(value),
	}))
}

/// The text `H:MM:SS` of the time that the number `HHMMSS` spells (`123456` is `12:34:56`, `5` is
/// `0:00:05`), as MySQL reads a number written to a `TIME` column; `None` for a negative number,
/// for one whose minutes or seconds are 60 or more and for one beyond the range of `TIME`, all of
/// which are left for the column to refuse.
fn time_text_of_number(number: i64) -> Option<String> {
	if number < 0 {
		return None;
	}
	let (hours, minutes, seconds) = (number / 10_000, number / 100 % 100, number % 100);
	if minutes >= 60 || seconds >= 60 || hours > 838 {
		return None;
	}
	Some(format!("{hours}:{minutes:02}:{seconds:02}"))
}

/// The date `YYYY-MM-DD` that a text `text` begins with, when a time of day follows it: MySQL
/// keeps the date of the datetime it is given for a `DATE` column. Any other text is returned as
/// it is.
fn mysql_date_part(text: &str) -> &str {
	let bytes = text.as_bytes();
	let date_then_time = bytes.len() > 10
		&& matches!(bytes[10], b' ' | b'T')
		&& crate::lower::functions::is_date_text(&text[..10]);
	if date_then_time {
		&text[..10]
	} else {
		text
	}
}

/// The run-time form of [`mysql_date_part`] for the text `text`.
fn mysql_date_text(text: Expr) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			call(
				"string::matches",
				vec![text.clone(), string_literal_expr(r"^\d{4}-\d{2}-\d{2}[ T]")],
			),
			call(
				"string::slice",
				vec![
					text.clone(),
					Expr::Literal(Literal::Integer(0)),
					Expr::Literal(Literal::Integer(10)),
				],
			),
		)],
		close: Some(text),
	}))
}

/// The text `text` of a date or datetime as MySQL writes it, in the form the engine reads: `T`
/// between the date and the time, `T00:00:00` for a date alone and a zone for a time without one.
/// Any other text is left for the engine to refuse. It is the run-time form of
/// [`crate::lower::functions::normalize_datetime_text`].
fn mysql_datetime_text(text: Expr) -> Expr {
	let spaced =
		call("string::replace", vec![text, string_literal_expr(" "), string_literal_expr("T")]);
	evaluated_once(spaced, |t| {
		let matches =
			|pattern: &str| call("string::matches", vec![t.clone(), string_literal_expr(pattern)]);
		let append =
			|suffix: &str| call("string::concat", vec![t.clone(), string_literal_expr(suffix)]);
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![
				(matches(crate::lower::functions::DATE_ONLY), append("T00:00:00Z")),
				(matches(crate::lower::functions::TIME_WITHOUT_ZONE), append("Z")),
			],
			close: Some(t.clone()),
		}))
	})
}

/// The `value` written to the column `column` of the target table by a PostgreSQL statement:
/// converted as [`assigned_value`] converts it, and read as a vector when the column holds
/// vectors.
fn assigned_pgsql_value(scope: &IdScope<'_>, column: &str, value: Expr) -> Result<Expr, PlanError> {
	match scope.vector_column(column) {
		Some(dimensions) if scope.link_column(column).is_none() => {
			vector_value(value, Some(dimensions))
		}
		Some(_) | None => Ok(assigned_value(scope, column, value)),
	}
}

/// The `value` written to a vector column of `dimensions` dimensions, where text is the text form
/// of a vector.
///
/// A text literal is read when the statement is lowered, and is refused if it is not a vector of
/// those dimensions. A parameter or a column is read when the statement runs: text is the text
/// form of a vector, and any other value is written as it is. Any other expression is written as
/// it is.
fn vector_value(value: Expr, dimensions: Option<usize>) -> Result<Expr, PlanError> {
	if let Expr::Literal(Literal::String(text)) = &value {
		let elements = crate::vector::parse_text(text.as_str())?;
		if let Some(expected) = dimensions
			&& expected != elements.len()
		{
			return Err(PlanError::DataException(format!(
				"expected {expected} dimensions, not {}",
				elements.len()
			)));
		}
		return Ok(Expr::Literal(Literal::Array(
			elements.into_iter().map(|element| Expr::Literal(Literal::Float(element))).collect(),
		)));
	}
	let is_cheap_to_read_twice = match &value {
		Expr::Param(_) => true,
		Expr::Idiom(Idiom(parts)) => parts.iter().all(|part| matches!(part, Part::Field(_))),
		Expr::Literal(_)
		| Expr::Table(_)
		| Expr::Mock(_)
		| Expr::Block(_)
		| Expr::Constant(_)
		| Expr::Prefix {
			..
		}
		| Expr::Postfix {
			..
		}
		| Expr::Binary {
			..
		}
		| Expr::FunctionCall(_)
		| Expr::Closure(_)
		| Expr::Break
		| Expr::Continue
		| Expr::Return(_)
		| Expr::Throw(_)
		| Expr::IfElse(_)
		| Expr::Select(_)
		| Expr::Create(_)
		| Expr::Update(_)
		| Expr::Upsert(_)
		| Expr::Delete(_)
		| Expr::Relate(_)
		| Expr::Insert(_)
		| Expr::Define(_)
		| Expr::Remove(_)
		| Expr::Rebuild(_)
		| Expr::Alter(_)
		| Expr::Info(_)
		| Expr::Foreach(_)
		| Expr::Let(_)
		| Expr::Sleep(_)
		| Expr::Explain {
			..
		} => false,
	};
	if is_cheap_to_read_twice {
		return text_or_value(value);
	}
	if matches!(value, Expr::Literal(_)) {
		return Ok(value);
	}
	// Any other expression is evaluated once, and its value is read as text or as it is.
	Ok(Expr::Block(Box::new(Block(vec![
		Expr::Let(Box::new(SetStatement {
			name: Strand::from("_sql_vector"),
			what: value,
			kind: None,
		})),
		text_or_value(Expr::Param(Param::from("_sql_vector".to_owned())))?,
	]))))
}

/// Convert the items of the projection `fields` of a PostgreSQL `INSERT ... SELECT` that are
/// written to vector columns of the target table, as [`wrap_positional_links`] does the links.
fn wrap_positional_vectors(
	scope: &IdScope<'_>,
	columns: &[String],
	has_wildcard: bool,
	fields: &mut Fields,
) -> Result<(), PlanError> {
	let Fields::Select(items) = fields else {
		return Ok(());
	};
	if has_wildcard {
		return Ok(());
	}
	for (idx, column) in columns.iter().enumerate() {
		let Some(dimensions) = scope.vector_column(column) else {
			continue;
		};
		if scope.link_column(column).is_some() {
			continue;
		}
		if let Some(Field::Single(selector)) = items.get_mut(idx) {
			let value = std::mem::replace(&mut selector.expr, Expr::Literal(Literal::None));
			selector.expr = vector_value(value, Some(dimensions))?;
			if selector.alias.is_none() {
				selector.alias = Some(Idiom::field(column.clone()));
			}
		}
	}
	Ok(())
}

/// `IF type::is_string(value) THEN <the vector the text spells> ELSE value END`, over a value that
/// is cheap to read twice.
///
/// The text is read as pgvector reads it, not as JSON: spaces and brackets are dropped, the rest is
/// split at the commas, and each piece is read as a float.
fn text_or_value(value: Expr) -> Result<Expr, PlanError> {
	let form = crate::vector::text_form()?;
	let text = |s: &str| Expr::Literal(Literal::String(Strand::from(s)));
	let mut inner = value.clone();
	for dropped in [" ", "\t", "\r", "\n", "[", "]"] {
		inner = call("string::replace", vec![inner, text(dropped), text("")]);
	}
	let read = Expr::Prefix {
		op: PrefixOperator::Cast(surrealdb_expr::expr::Kind::Array(
			Box::new(surrealdb_expr::expr::Kind::Float),
			None,
		)),
		expr: Box::new(call("string::split", vec![inner, text(",")])),
	};
	let checked = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			call("string::matches", vec![value.clone(), Expr::Literal(Literal::Regex(form))]),
			read,
		)],
		close: Some(Expr::Throw(Box::new(text(crate::vector::MALFORMED)))),
	}));
	Ok(Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(call("type::is_string", vec![value.clone()]), checked)],
		close: Some(value),
	})))
}

/// Convert the items of the projection `fields` of an `INSERT ... SELECT` that are written to link
/// columns of the target table: the item at a position is written to the column of `columns` at
/// that position, and keeps its alias, or is named by the column when it has none. With a wildcard
/// in the projection the positions of the items are not those of the columns, and nothing is
/// converted. The items written to other columns are written by name, as the projection names them.
fn wrap_positional_links(
	scope: &IdScope<'_>,
	columns: &[String],
	has_wildcard: bool,
	fields: &mut Fields,
) {
	let Fields::Select(items) = fields else {
		return;
	};
	for (idx, column) in columns.iter().enumerate() {
		let link = scope.link_column(column);
		if has_wildcard {
			continue;
		}
		if scope.is_key_name(column) && scope.record_id_column().is_some() {
			if let Some(Field::Single(selector)) = items.get_mut(idx) {
				selector.alias = Some(Idiom::field("id".to_string()));
			}
			continue;
		}
		let Some(table) = link else {
			continue;
		};
		if let Some(Field::Single(selector)) = items.get_mut(idx) {
			let value = std::mem::replace(&mut selector.expr, Expr::Literal(Literal::None));
			selector.expr = link_assignment(&table, value, scope.link_admits_none(column));
			if selector.alias.is_none() {
				selector.alias = Some(Idiom::field(column.clone()));
			}
		}
	}
}

// ============================================================================
// PostgreSQL Expression Lowering
// ============================================================================

/// Lower a PostgreSQL AST expression into a SurrealDB `Expr`.
pub fn lower_pgsql_expr(expr: &surrealdb_pgsql::ast::expr::Expr) -> Result<Expr, PlanError> {
	lower_pgsql_expr_in(expr, None)
}

/// Lower the condition of a `CHECK` of the table `table_name` (named `relation` in `schema`): a
/// PostgreSQL expression over the columns of a row of the table, with the key column read as the
/// key of the record id and a link column as the key of its link, as an `UPDATE` reads them.
pub fn lower_pgsql_check_condition(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	relation: &surrealdb_pgsql::ast::expr::QualifiedName,
	schema: Option<String>,
	table_name: &str,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	let scope = pgsql_scope(relation, schema, table_name, catalog);
	lower_pgsql_expr_in(expr, Some(&scope))
}

/// A text literal that is cast to `timetz`, as the UTC time of day it names (see
/// `functions::timetz_text_to_utc`). Any other operand is left as it is.
fn timetz_text_literal(target: &str, value: Expr) -> Expr {
	if matches!(target, "timetz" | "time with time zone")
		&& let Expr::Literal(Literal::String(text)) = &value
		&& let Some(utc) = crate::lower::functions::timetz_text_to_utc(text.as_str())
	{
		Expr::Literal(Literal::String(Strand::from(utc.as_str())))
	} else {
		value
	}
}

/// A text literal that is cast to a datetime, date or timestamp, in the form the engine reads (see
/// `functions::normalize_datetime_text`). Any other operand is left as it is.
fn datetime_text_literal(kind: &surrealdb_expr::expr::Kind, value: Expr) -> Expr {
	match (kind, &value) {
		(
			surrealdb_expr::expr::Kind::Datetime
			| surrealdb_expr::expr::Kind::Date
			| surrealdb_expr::expr::Kind::Timestamp,
			Expr::Literal(Literal::String(text)),
		) => Expr::Literal(Literal::String(Strand::from(
			crate::lower::functions::normalize_datetime_text(text.as_str()).as_str(),
		))),
		_ => value,
	}
}

/// `value` cast to `kind`, as a write lowers a cast: a text literal cast to a datetime is put in
/// the form the engine reads, and a cast to a kind that is `Any` leaves `value` as it is.
pub(crate) fn cast_to_kind(kind: surrealdb_expr::expr::Kind, value: Expr) -> Expr {
	let value = datetime_text_literal(&kind, value);
	if matches!(kind, surrealdb_expr::expr::Kind::Any) {
		value
	} else {
		sql_null::unary(PrefixOperator::Cast(kind), value)
	}
}

/// A call of the registered function `func_def` in an expression a write evaluates.
///
/// A call with fewer or more arguments than the registry allows is refused, as the binder refuses
/// it in a read. A scalar function is lowered as a read lowers it and converted
/// (`crate::lower::write_function`), so that it answers what it does in a read; any other kind
/// calls the engine function the registry names.
fn lower_write_function(
	dialect: SqlDialect,
	func_def: &crate::functions::SqlFunctionDef,
	fn_name: &str,
	mapped: &str,
	lowered_args: Vec<Expr>,
) -> Result<Expr, PlanError> {
	let got = lowered_args.len();
	if got < func_def.min_args {
		return Err(PlanError::FunctionArgumentCountMismatch {
			name: fn_name.to_owned(),
			expected: format!("at least {}", func_def.min_args),
			got,
		});
	}
	if let Some(max_args) = func_def.max_args
		&& got > max_args
	{
		return Err(PlanError::FunctionArgumentCountMismatch {
			name: fn_name.to_owned(),
			expected: format!("at most {max_args}"),
			got,
		});
	}
	if func_def.is_scalar() {
		return crate::lower::write_function::lower_scalar_call(dialect, fn_name, &lowered_args);
	}
	Ok(Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal(mapped.to_string()),
		arguments: lowered_args,
	})))
}

/// A text literal cast to an array of two or more dimensions, `'{{1,2},{3,4}}'::int[][]`, read
/// as the nested array it spells with each element cast to the element type, as the read path
/// lowers the same cast. A cast to one dimension, or of an operand that is not a text literal, is
/// `None`. A literal that is not a well-formed array of equal sub-arrays is refused as malformed.
fn multidim_array_literal(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	data_type: &surrealdb_pgsql::ast::expr::TypeName,
) -> Result<Option<Expr>, PlanError> {
	use crate::array_literal::{ArrayElement, parse_array_literal};
	let name = data_type.name.parts.last().map_or("", String::as_str);
	let dimensions = data_type.array_bounds.len().max(name.matches("[]").count());
	if dimensions < 2 {
		return Ok(None);
	}
	let surrealdb_pgsql::ast::expr::Expr::Literal {
		lit: surrealdb_pgsql::ast::literal::Literal::String(text),
		..
	} = expr
	else {
		return Ok(None);
	};
	let element = name.trim_end_matches("[]").to_ascii_lowercase();
	let kind = crate::lower::expr::cast_kind(&element, SqlDialect::Postgres);
	let items = parse_array_literal(text).ok_or_else(|| {
		PlanError::InvalidTextRepresentation(format!("malformed array literal: \"{text}\""))
	})?;
	fn nested(items: Vec<ArrayElement>, kind: &surrealdb_expr::expr::Kind) -> Expr {
		Expr::Literal(Literal::Array(
			items
				.into_iter()
				.map(|item| match item {
					ArrayElement::Null => Expr::Literal(Literal::Null),
					ArrayElement::Text(text) => {
						let text = Expr::Literal(Literal::String(Strand::from(text.as_str())));
						if matches!(kind, surrealdb_expr::expr::Kind::Any) {
							text
						} else {
							Expr::Prefix {
								op: PrefixOperator::Cast(kind.clone()),
								expr: Box::new(text),
							}
						}
					}
					ArrayElement::Array(items) => nested(items, kind),
				})
				.collect(),
		))
	}
	Ok(Some(nested(items, &kind)))
}

/// Lower a PostgreSQL AST expression into a SurrealDB `Expr`, reading the `id` column of the
/// statement's target table (`scope`) as the key of the record id, and a link column of it as the
/// key of its link.
fn lower_pgsql_expr_in(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	lower_pgsql_expr_as(expr, scope, false)
}

/// Lower a PostgreSQL AST expression that stands alone (an assigned value, an item of a projection,
/// the operand of `IS NULL`, an operand handed to `type::record`): as [`lower_pgsql_expr_in`],
/// except that a link column of the target table is the link itself.
/// Lower a value of a row of `INSERT ... VALUES`. A row cast to a composite type of the catalog
/// (`ROW(...)::t`) is the object of its attributes; any other value lowers as an expression that
/// reads no column, with `values_scope` binding the subqueries it holds.
fn lower_pgsql_row_value(
	value: &surrealdb_pgsql::ast::expr::Expr,
	scope: &IdScope<'_>,
	values_scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	if let surrealdb_pgsql::ast::expr::Expr::TypeCast {
		expr,
		data_type,
		..
	} = value
		&& crate::binder::pgsql::composite_row(expr, data_type, scope.catalog)?.is_some()
	{
		return lower_pgsql_expr_as(value, Some(scope), false);
	}
	lower_pgsql_expr_in(value, values_scope)
}

fn lower_pgsql_stored_in(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	lower_pgsql_expr_as(expr, scope, true)
}

/// The value a write draws from a sequence `CREATE SEQUENCE` bounded. Named by a literal, the
/// bounds are followed as `nextval` and `currval` follow them in a query, and a `setval` of such a
/// sequence, whose value the write would not check against them, is refused. Named by any other
/// expression, the call selects the bounds of the sequence the name resolves to as it does in a
/// query, `setval` included ([`dynamic_sequence_in_write`]). `lastval` selects the bounds of the
/// sequence `nextval` was last called on, as it does in a query. `None` for any other call, which
/// is lowered as it is written.
fn bounded_sequence_in_write(
	fn_name: &str,
	func_def: &crate::functions::SqlFunctionDef,
	mapped: &str,
	args: &[surrealdb_pgsql::ast::expr::Expr],
	scope: Option<&IdScope<'_>>,
) -> Result<Option<Expr>, PlanError> {
	use surrealdb_pgsql::ast::expr::Expr as PgExpr;
	use surrealdb_pgsql::ast::literal::Literal as PgLiteral;
	if !matches!(fn_name, "nextval" | "currval" | "setval" | "lastval") {
		return Ok(None);
	}
	let Some(scope) = scope else {
		return Ok(None);
	};
	if fn_name == "lastval" {
		if !args.is_empty() {
			return Ok(None);
		}
		let Some(bounds) = crate::binder::pgsql::sequence_bounds(scope.catalog) else {
			return Ok(None);
		};
		return crate::lower::write_function::lower_scalar_call_with(
			SqlDialect::Postgres,
			fn_name,
			&[],
			vec![bounds],
		)
		.map(Some);
	}
	// The name, written as text or cast to `regclass`.
	let mut first = args.first();
	if let Some(PgExpr::TypeCast {
		expr,
		..
	}) = first
	{
		first = Some(expr.as_ref());
	}
	let Some(PgExpr::Literal {
		lit: PgLiteral::String(name),
		..
	}) = first
	else {
		return dynamic_sequence_in_write(fn_name, func_def, args, scope);
	};
	let shown = crate::lower::expr::normalize_pg_sequence_literal(name);
	let Some(seq) = scope.catalog.user_sequences().into_iter().find(|seq| seq.name == shown) else {
		return Ok(None);
	};
	if fn_name == "setval" && seq.is_bounded() {
		return Err(PlanError::UnsupportedExpression(format!(
			"setval of the bounded sequence {shown} in a written value"
		)));
	}
	match crate::lower::expr::bounded_sequence_draw(mapped, &seq, &shown) {
		Some(drawn) => crate::lower::write_function::logical_to_expr(&drawn).map(Some),
		None => Ok(None),
	}
}

/// The `nextval`, `currval` or `setval` (`fn_name`) of a sequence a write names by an expression
/// that is no literal, while `CREATE SEQUENCE` bounded some sequence: the call carries the bounds
/// of every bounded sequence, as the binder passes them to a query
/// ([`crate::catalog::SEQUENCE_BOUNDS_FN`]), and follows those of the sequence the name resolves
/// to. `None` when no sequence is bounded, and for a call with the wrong number of arguments,
/// which the plain lowering refuses.
fn dynamic_sequence_in_write(
	fn_name: &str,
	func_def: &crate::functions::SqlFunctionDef,
	args: &[surrealdb_pgsql::ast::expr::Expr],
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let got = args.len();
	if got < func_def.min_args || func_def.max_args.is_some_and(|max| got > max) {
		return Ok(None);
	}
	let Some(bounds) = crate::binder::pgsql::sequence_bounds(scope.catalog) else {
		return Ok(None);
	};
	let mut lowered = Vec::with_capacity(args.len());
	for arg in args {
		lowered.push(lower_pgsql_expr_in(arg, Some(scope))?);
	}
	crate::lower::write_function::lower_scalar_call_with(
		SqlDialect::Postgres,
		fn_name,
		&lowered,
		vec![bounds],
	)
	.map(Some)
}

/// Lower a PostgreSQL AST expression. `stored` says that it stands alone, which only a column
/// reference, bare or parenthesised, reads; every operand of a larger expression is lowered as
/// [`lower_pgsql_expr_in`] does.
fn lower_pgsql_expr_as(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
	stored: bool,
) -> Result<Expr, PlanError> {
	match expr {
		surrealdb_pgsql::ast::expr::Expr::Literal {
			lit,
			..
		} => match lit {
			surrealdb_pgsql::ast::literal::Literal::Integer(i) => {
				Ok(Expr::Literal(Literal::Integer(*i)))
			}
			surrealdb_pgsql::ast::literal::Literal::Float(f) => {
				Ok(Expr::Literal(Literal::Float(*f)))
			}
			surrealdb_pgsql::ast::literal::Literal::Numeric(text) => numeric_literal(text),
			surrealdb_pgsql::ast::literal::Literal::String(s) => {
				Ok(Expr::Literal(Literal::String(Strand::from(s.as_str()))))
			}
			surrealdb_pgsql::ast::literal::Literal::Boolean(b) => {
				Ok(Expr::Literal(Literal::Bool(*b)))
			}
			surrealdb_pgsql::ast::literal::Literal::Null => Ok(Expr::Literal(Literal::Null)),
			surrealdb_pgsql::ast::literal::Literal::BitString {
				value,
				..
			} => Ok(Expr::Literal(Literal::String(Strand::from(value.as_str())))),
		},

		surrealdb_pgsql::ast::expr::Expr::ColumnRef(col) => {
			// Check for DEFAULT
			if col.fields.len() == 1 && col.fields[0].eq_ignore_ascii_case("DEFAULT") {
				return Ok(Expr::Literal(Literal::None));
			}

			// The `*` of a relation selects columns; no value is read from it.
			if let [qualifier @ .., star] = col.fields.as_slice()
				&& !qualifier.is_empty()
				&& star == "*"
			{
				return Err(PlanError::UnsupportedExpression(format!(
					"{}.* is supported only in the select list of a SELECT statement",
					qualifier.join(".")
				)));
			}

			// Check for EXCLUDED.col in ON CONFLICT DO UPDATE
			if col.fields.len() == 2 && col.fields[0].eq_ignore_ascii_case("EXCLUDED") {
				let field_name = scope
					.map_or_else(|| col.fields[1].clone(), |s| s.stored_column(&col.fields[1]));
				return Ok(Expr::Idiom(Idiom(vec![
					Part::Start(Expr::Param(Param::from(
						scope.map_or("input", |scope| scope.excluded).to_string(),
					))),
					Part::Field(Strand::from(field_name)),
				])));
			}

			if let Some(lowered) = scope.and_then(|scope| scope.column(&col.fields, stored)) {
				return Ok(lowered);
			}

			// Normal column reference: col or table.col
			let parts: Vec<Part> =
				col.fields.iter().map(|f| Part::Field(Strand::from(f.as_str()))).collect();
			Ok(Expr::Idiom(Idiom(parts)))
		}

		surrealdb_pgsql::ast::expr::Expr::Param {
			id,
			..
		} => Ok(Expr::Param(Param::from(format!("_{id}")))),

		surrealdb_pgsql::ast::expr::Expr::UnaryOp {
			op,
			expr,
			..
		} => {
			let inner = lower_pgsql_expr_in(expr, scope)?;
			let prefix_op = match op {
				surrealdb_pgsql::ast::op::UnaryOperator::Plus => PrefixOperator::Positive,
				surrealdb_pgsql::ast::op::UnaryOperator::Minus => PrefixOperator::Negate,
				surrealdb_pgsql::ast::op::UnaryOperator::Not => PrefixOperator::Not,
				surrealdb_pgsql::ast::op::UnaryOperator::BitNot
				| surrealdb_pgsql::ast::op::UnaryOperator::Custom(_) => {
					return Err(PlanError::UnsupportedExpression(format!("Unary operator {op:?}")));
				}
			};
			Ok(sql_null::unary(prefix_op, inner))
		}

		surrealdb_pgsql::ast::expr::Expr::BinaryOp {
			left,
			op,
			right,
			..
		} => {
			let (left_ast, right_ast) = (left, right);
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(comparison) = pgsql_link_comparison(left, op, right, scope)?
			{
				return Ok(sql_null::guard(comparison));
			}
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(comparison) = pgsql_id_comparison(left, op, right, scope)?
			{
				return Ok(sql_null::guard(comparison));
			}
			let l = lower_pgsql_expr_in(left, scope)?;
			let r = lower_pgsql_expr_in(right, scope)?;
			if matches!(op, surrealdb_pgsql::ast::op::BinaryOperator::Concat) {
				if let Some(scope) = scope
					&& let Some(function) = crate::array_concat::resolve(
						pgsql_concat_operand(left_ast, scope),
						pgsql_concat_operand(right_ast, scope),
					)? {
					return crate::lower::write_function::lower_scalar_call(
						SqlDialect::Postgres,
						function.function(),
						&[l, r],
					);
				}
				// String concatenation (`||`) with SQL NULL propagation (`NULL || x => NULL`).
				let l_null = Expr::Binary {
					left: Box::new(Expr::Binary {
						left: Box::new(l.clone()),
						op: BinaryOperator::Equal,
						right: Box::new(Expr::Literal(Literal::None)),
					}),
					op: BinaryOperator::Or,
					right: Box::new(Expr::Binary {
						left: Box::new(l.clone()),
						op: BinaryOperator::Equal,
						right: Box::new(Expr::Literal(Literal::Null)),
					}),
				};
				let r_null = Expr::Binary {
					left: Box::new(Expr::Binary {
						left: Box::new(r.clone()),
						op: BinaryOperator::Equal,
						right: Box::new(Expr::Literal(Literal::None)),
					}),
					op: BinaryOperator::Or,
					right: Box::new(Expr::Binary {
						left: Box::new(r.clone()),
						op: BinaryOperator::Equal,
						right: Box::new(Expr::Literal(Literal::Null)),
					}),
				};
				let either_null = Expr::Binary {
					left: Box::new(l_null),
					op: BinaryOperator::Or,
					right: Box::new(r_null),
				};
				let concat = Expr::FunctionCall(Box::new(FunctionCall {
					receiver: Function::Normal("string::concat".to_string()),
					arguments: vec![l, r],
				}));
				return Ok(Expr::IfElse(Box::new(IfelseStatement {
					exprs: vec![(either_null, Expr::Literal(Literal::Null))],
					close: Some(concat),
				})));
			}
			if matches!(
				op,
				surrealdb_pgsql::ast::op::BinaryOperator::Like
					| surrealdb_pgsql::ast::op::BinaryOperator::NotLike
					| surrealdb_pgsql::ast::op::BinaryOperator::ILike
					| surrealdb_pgsql::ast::op::BinaryOperator::NotILike
			) {
				let case_insensitive = matches!(
					op,
					surrealdb_pgsql::ast::op::BinaryOperator::ILike
						| surrealdb_pgsql::ast::op::BinaryOperator::NotILike
				);
				let negated = matches!(
					op,
					surrealdb_pgsql::ast::op::BinaryOperator::NotLike
						| surrealdb_pgsql::ast::op::BinaryOperator::NotILike
				);
				let literal_pat = if let surrealdb_pgsql::ast::expr::Expr::Literal {
					lit: surrealdb_pgsql::ast::literal::Literal::String(pat),
					..
				} = &**right_ast
				{
					Some(pat.as_str())
				} else {
					None
				};
				return lower_write_like(l, r, literal_pat, case_insensitive, negated);
			}
			let bin_op = match op {
				surrealdb_pgsql::ast::op::BinaryOperator::Add => BinaryOperator::Add,
				surrealdb_pgsql::ast::op::BinaryOperator::Sub => BinaryOperator::Subtract,
				surrealdb_pgsql::ast::op::BinaryOperator::Mul => BinaryOperator::Multiply,
				surrealdb_pgsql::ast::op::BinaryOperator::Div => BinaryOperator::Divide,
				surrealdb_pgsql::ast::op::BinaryOperator::Mod => BinaryOperator::Remainder,
				surrealdb_pgsql::ast::op::BinaryOperator::Eq => BinaryOperator::Equal,
				surrealdb_pgsql::ast::op::BinaryOperator::NotEq => BinaryOperator::NotEqual,
				surrealdb_pgsql::ast::op::BinaryOperator::Lt => BinaryOperator::LessThan,
				surrealdb_pgsql::ast::op::BinaryOperator::LtEq => BinaryOperator::LessThanEqual,
				surrealdb_pgsql::ast::op::BinaryOperator::Gt => BinaryOperator::MoreThan,
				surrealdb_pgsql::ast::op::BinaryOperator::GtEq => BinaryOperator::MoreThanEqual,
				surrealdb_pgsql::ast::op::BinaryOperator::And => BinaryOperator::And,
				surrealdb_pgsql::ast::op::BinaryOperator::Or => BinaryOperator::Or,
				surrealdb_pgsql::ast::op::BinaryOperator::Like
				| surrealdb_pgsql::ast::op::BinaryOperator::NotLike
				| surrealdb_pgsql::ast::op::BinaryOperator::ILike
				| surrealdb_pgsql::ast::op::BinaryOperator::NotILike => unreachable!(),
				surrealdb_pgsql::ast::op::BinaryOperator::Concat
				| surrealdb_pgsql::ast::op::BinaryOperator::RegexMatch
				| surrealdb_pgsql::ast::op::BinaryOperator::RegexMatchCi
				| surrealdb_pgsql::ast::op::BinaryOperator::Arrow
				| surrealdb_pgsql::ast::op::BinaryOperator::LongArrow
				| surrealdb_pgsql::ast::op::BinaryOperator::HashLongArrow
				| surrealdb_pgsql::ast::op::BinaryOperator::Contains
				| surrealdb_pgsql::ast::op::BinaryOperator::Exp
				| surrealdb_pgsql::ast::op::BinaryOperator::BitAnd
				| surrealdb_pgsql::ast::op::BinaryOperator::BitOr
				| surrealdb_pgsql::ast::op::BinaryOperator::BitXor
				| surrealdb_pgsql::ast::op::BinaryOperator::ShiftLeft
				| surrealdb_pgsql::ast::op::BinaryOperator::ShiftRight
				| surrealdb_pgsql::ast::op::BinaryOperator::SimilarTo
				| surrealdb_pgsql::ast::op::BinaryOperator::NotSimilarTo
				| surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatch
				| surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatchCi
				| surrealdb_pgsql::ast::op::BinaryOperator::HashArrow
				| surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy
				| surrealdb_pgsql::ast::op::BinaryOperator::JsonKeyExists
				| surrealdb_pgsql::ast::op::BinaryOperator::JsonAnyKeyExists
				| surrealdb_pgsql::ast::op::BinaryOperator::JsonAllKeysExist => {
					return Err(PlanError::UnsupportedExpression(format!(
						"Binary operator {op:?}"
					)));
				}
				surrealdb_pgsql::ast::op::BinaryOperator::Custom(custom)
					if crate::vector::VectorMetric::from_operator(custom).is_some() =>
				{
					return Err(PlanError::UnsupportedExpression(format!(
						"the {custom} operator in a write"
					)));
				}
				surrealdb_pgsql::ast::op::BinaryOperator::Custom(_) => {
					return Err(PlanError::UnsupportedExpression(format!(
						"Binary operator {op:?}"
					)));
				}
			};
			if is_comparison(&bin_op) {
				let (lt, rt) = (
					pgsql_temporal_column(left_ast, scope),
					pgsql_temporal_column(right_ast, scope),
				);
				let instant = pgsql_is_instant(left_ast) || pgsql_is_instant(right_ast);
				if instant || lt.is_temporal() || rt.is_temporal() {
					return Ok(temporal_comparison(
						(l, lt),
						bin_op,
						(r, rt),
						instant,
						SqlDialect::Postgres,
					));
				}
			}
			Ok(sql_null::binary(l, bin_op, r))
		}

		surrealdb_pgsql::ast::expr::Expr::TypeCast {
			expr,
			data_type,
			..
		} => {
			// A row cast to a composite type is the object of its attributes.
			if let Some(scope) = scope
				&& let Some(fields) =
					crate::binder::pgsql::composite_row(expr, data_type, scope.catalog)?
			{
				let mut entries = Vec::with_capacity(fields.len());
				for (name, value) in fields {
					entries.push(ObjectEntry {
						key: Strand::from(name.as_str()),
						value: lower_pgsql_expr_as(value, Some(scope), stored)?,
					});
				}
				return Ok(Expr::Literal(Literal::Object(entries)));
			}
			let kind = crate::lower::ddl::map_pgsql_type(data_type);
			if matches!(kind, surrealdb_expr::expr::Kind::Bytes)
				&& let surrealdb_pgsql::ast::expr::Expr::Literal {
					lit: surrealdb_pgsql::ast::literal::Literal::String(s),
					..
				} = expr.as_ref()
			{
				let bytes = crate::lower::default_text::read_bytea(s).map_err(|err| match err {
					crate::lower::default_text::Rejection::Hex(msg) => {
						PlanError::InvalidParameterValue(msg)
					}
					crate::lower::default_text::Rejection::Syntax
					| crate::lower::default_text::Rejection::Range
					| crate::lower::default_text::Rejection::Unsupported(_) => {
						PlanError::InvalidTextRepresentation(format!(
							"invalid input syntax for type bytea: \"{s}\""
						))
					}
				})?;
				return Ok(Expr::Literal(Literal::Bytes(surrealdb_expr::val::Bytes::from(bytes))));
			}
			if let Some(array) = multidim_array_literal(expr, data_type)? {
				return Ok(Expr::Prefix {
					op: PrefixOperator::Cast(kind),
					expr: Box::new(array),
				});
			}
			let value = timetz_text_literal(
				&data_type.name.parts.join(".").to_ascii_lowercase(),
				lower_pgsql_expr_in(expr, scope)?,
			);
			let value = datetime_text_literal(&kind, value);
			if let Some(dimensions) = crate::lower::vector_cast_target(data_type)? {
				return Ok(sql_null::unary(
					PrefixOperator::Cast(kind),
					vector_value(value, dimensions)?,
				));
			}
			if matches!(kind, surrealdb_expr::expr::Kind::Any) {
				Ok(value)
			} else {
				Ok(sql_null::unary(PrefixOperator::Cast(kind), value))
			}
		}

		surrealdb_pgsql::ast::expr::Expr::FunctionCall {
			name,
			args,
			order_by,
			..
		} => {
			let fn_name =
				if name.parts.len() == 2 && name.parts[0].eq_ignore_ascii_case("pg_catalog") {
					name.parts[1].to_ascii_lowercase()
				} else {
					name.parts.last().map(|s| s.to_ascii_lowercase()).unwrap_or_default()
				};
			let func_def = FunctionRegistry::lookup(&fn_name, SqlDialect::Postgres)
				.ok_or_else(|| FunctionRegistry::unregistered(&fn_name, SqlDialect::Postgres))?;
			// An ORDER BY inside a call orders the rows an aggregate folds. A function that is not
			// an aggregate folds none, and an expression that is evaluated once, outside any
			// query, has no group of rows for an aggregate to fold.
			if !order_by.is_empty() {
				return Err(if func_def.kind == crate::functions::SqlFunctionKind::Aggregate {
					PlanError::AggregateNotAllowed("a default or an index expression".into())
				} else {
					PlanError::OrderByOnNonAggregate(fn_name)
				});
			}
			if crate::vector::is_distance_function(&fn_name) || fn_name == "inner_product" {
				return Err(PlanError::UnsupportedExpression(format!(
					"the {fn_name} function in a write"
				)));
			}
			let mapped = func_def.internal_name.unwrap_or(func_def.name);
			if let Some(drawn) = bounded_sequence_in_write(&fn_name, func_def, mapped, args, scope)?
			{
				return Ok(drawn);
			}
			let mut lowered_args = Vec::with_capacity(args.len());
			for a in args {
				lowered_args.push(lower_pgsql_expr_in(a, scope)?);
			}
			lower_write_function(SqlDialect::Postgres, func_def, &fn_name, mapped, lowered_args)
		}

		surrealdb_pgsql::ast::expr::Expr::Grouping {
			expr,
			..
		} => lower_pgsql_expr_as(expr, scope, stored),

		// A field of a composite value is a field of the object that holds it.
		surrealdb_pgsql::ast::expr::Expr::FieldSelect {
			expr,
			field,
			..
		} => {
			let field = Part::Field(Strand::from(field.as_str()));
			let base = lower_pgsql_expr_as(expr, scope, stored)?;
			Ok(if let Expr::Idiom(Idiom(mut parts)) = base {
				parts.push(field);
				Expr::Idiom(Idiom(parts))
			} else {
				Expr::Idiom(Idiom(vec![Part::Start(base), field]))
			})
		}

		surrealdb_pgsql::ast::expr::Expr::IsNull {
			expr,
			negated,
			..
		} => {
			let inner = lower_pgsql_stored_in(expr, scope)?;
			Ok(sql_null::is_null(inner, *negated))
		}

		surrealdb_pgsql::ast::expr::Expr::Between {
			expr,
			low,
			high,
			negated,
			..
		} => Ok(sql_null::between(
			lower_pgsql_expr_in(expr, scope)?,
			lower_pgsql_expr_in(low, scope)?,
			lower_pgsql_expr_in(high, scope)?,
			*negated,
		)),

		surrealdb_pgsql::ast::expr::Expr::InList {
			expr,
			list,
			negated,
			..
		} => {
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(membership) = pgsql_id_membership(expr, list, *negated, scope)?
			{
				return Ok(sql_null::guard(membership));
			}
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(membership) = pgsql_link_membership(expr, list, *negated, scope)?
			{
				return Ok(sql_null::guard(membership));
			}
			let target = lower_pgsql_expr_in(expr, scope)?;
			let mut items = Vec::with_capacity(list.len());
			for item in list {
				items.push(lower_pgsql_expr_in(item, scope)?);
			}
			Ok(sql_null::membership(target, items, *negated))
		}

		surrealdb_pgsql::ast::expr::Expr::Case {
			branches,
			else_expr,
			..
		} => {
			let mut exprs = Vec::with_capacity(branches.len());
			for b in branches {
				let cond = lower_pgsql_expr_in(&b.when, scope)?;
				let then = lower_pgsql_expr_in(&b.then, scope)?;
				exprs.push((cond, then));
			}
			let close = match else_expr {
				Some(e) => Some(lower_pgsql_expr_in(e, scope)?),
				None => None,
			};
			Ok(Expr::IfElse(Box::new(IfelseStatement {
				exprs,
				close,
			})))
		}

		surrealdb_pgsql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Exists {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::ArraySubquery {
			..
		} => match scope.and_then(|scope| scope.subqueries) {
			Some(subqueries) => subqueries.bind(expr),
			None => Err(PlanError::UnsupportedStatement(SUBQUERY_WITHOUT_PLAN.into())),
		},

		surrealdb_pgsql::ast::expr::Expr::InSubquery {
			expr: value,
			subquery,
			negated,
			span,
		} => {
			let Some(subqueries) = scope.and_then(|scope| scope.subqueries) else {
				return Err(PlanError::UnsupportedStatement(SUBQUERY_WITHOUT_PLAN.into()));
			};
			match subquery.targets.len() {
				1 => {}
				0 => return Err(PlanError::SubqueryHasTooFewColumns),
				_ => return Err(PlanError::SubqueryHasTooManyColumns),
			}
			let values = subqueries.bind(&surrealdb_pgsql::ast::expr::Expr::ArraySubquery {
				subquery: subquery.clone(),
				span: *span,
			})?;
			Ok(sql_null::membership_of(lower_pgsql_expr_in(value, scope)?, values, *negated))
		}

		surrealdb_pgsql::ast::expr::Expr::AtTimeZone {
			expr: inner,
			zone,
			..
		} => Ok(Expr::FunctionCall(Box::new(FunctionCall {
			receiver: Function::Normal("sql::at_time_zone".to_string()),
			arguments: vec![lower_pgsql_expr_in(inner, scope)?, lower_pgsql_expr_in(zone, scope)?],
		}))),

		surrealdb_pgsql::ast::expr::Expr::ArrayConstructor {
			elements,
			..
		} => {
			let mut items = Vec::with_capacity(elements.len());
			for element in elements {
				items.push(lower_pgsql_expr_in(element, scope)?);
			}
			Ok(Expr::Literal(Literal::Array(items)))
		}

		surrealdb_pgsql::ast::expr::Expr::IsDistinctFrom {
			left,
			right,
			negated,
			..
		} => {
			let l = lower_pgsql_expr_in(left, scope)?;
			let r = lower_pgsql_expr_in(right, scope)?;
			let l_null = sql_null::is_null(l.clone(), false);
			let r_null = sql_null::is_null(r.clone(), false);
			let both_null = Expr::Binary {
				left: Box::new(l_null.clone()),
				op: BinaryOperator::And,
				right: Box::new(r_null.clone()),
			};
			let either_null = Expr::Binary {
				left: Box::new(l_null),
				op: BinaryOperator::Or,
				right: Box::new(r_null),
			};
			let cmp = Expr::Binary {
				left: Box::new(l),
				op: if *negated {
					BinaryOperator::Equal
				} else {
					BinaryOperator::NotEqual
				},
				right: Box::new(r),
			};
			Ok(Expr::IfElse(Box::new(IfelseStatement {
				exprs: vec![
					(both_null, Expr::Literal(Literal::Bool(*negated))),
					(either_null, Expr::Literal(Literal::Bool(!*negated))),
				],
				close: Some(cmp),
			})))
		}

		other @ (surrealdb_pgsql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::QuantifiedArray {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Subscript {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Slice {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsTrue {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsFalse {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsUnknown {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Row {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsBound {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonObject {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonArray {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonExists {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonValue {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonQuery {
			..
		}) => Err(PlanError::UnsupportedExpression(format!("{other:?}"))),
	}
}

/// Lower a WHERE predicate, retaining indexable equality conjuncts whose raw truth agrees with SQL.
fn lower_pgsql_predicate(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	use surrealdb_pgsql::ast::expr::Expr as PgExpr;
	use surrealdb_pgsql::ast::literal::Literal as PgLiteral;
	use surrealdb_pgsql::ast::op::BinaryOperator as PgOp;
	match expr {
		PgExpr::Grouping {
			expr,
			..
		} => lower_pgsql_predicate(expr, scope),
		PgExpr::BinaryOp {
			left,
			op: PgOp::And,
			right,
			..
		} => Ok(sql_null::raw(
			lower_pgsql_predicate(left, scope)?,
			BinaryOperator::And,
			lower_pgsql_predicate(right, scope)?,
		)),
		PgExpr::BinaryOp {
			left,
			op: PgOp::Eq,
			right,
			..
		} => {
			if let Some(scope) = scope
				&& let Some(comparison) = pgsql_id_comparison(left, &PgOp::Eq, right, scope)?
			{
				return Ok(comparison);
			}
			let nonnull_literal = |value: &PgExpr| matches!(value, PgExpr::Literal { lit, .. } if !matches!(lit, PgLiteral::Null));
			if nonnull_literal(left) || nonnull_literal(right) {
				if let Some(scope) = scope
					&& let Some(comparison) = pgsql_link_comparison(left, &PgOp::Eq, right, scope)?
				{
					return Ok(comparison);
				}
				return Ok(sql_null::raw(
					lower_pgsql_expr_in(left, scope)?,
					BinaryOperator::Equal,
					lower_pgsql_expr_in(right, scope)?,
				));
			}
			lower_pgsql_expr_in(expr, scope)
		}
		PgExpr::InList {
			expr: value,
			list,
			negated: false,
			..
		} => {
			if let Some(scope) = scope
				&& let Some(membership) = pgsql_id_membership(value, list, false, scope)?
			{
				return Ok(membership);
			}
			if list.iter().all(
				|item| matches!(item, PgExpr::Literal { lit, .. } if !matches!(lit, PgLiteral::Null)),
			) && let Some(scope) = scope
				&& let Some(membership) = pgsql_link_membership(value, list, false, scope)?
			{
				return Ok(membership);
			}
			lower_pgsql_expr_in(expr, scope)
		}
		PgExpr::Literal {
			..
		}
		| PgExpr::ColumnRef(_)
		| PgExpr::Param {
			..
		}
		| PgExpr::UnaryOp {
			..
		}
		| PgExpr::BinaryOp {
			..
		}
		| PgExpr::TypeCast {
			..
		}
		| PgExpr::FunctionCall {
			..
		}
		| PgExpr::Subscript {
			..
		}
		| PgExpr::Slice {
			..
		}
		| PgExpr::Between {
			..
		}
		| PgExpr::InList {
			..
		}
		| PgExpr::IsNull {
			..
		}
		| PgExpr::IsTrue {
			..
		}
		| PgExpr::IsFalse {
			..
		}
		| PgExpr::IsUnknown {
			..
		}
		| PgExpr::IsDistinctFrom {
			..
		}
		| PgExpr::Case {
			..
		}
		| PgExpr::Collate {
			..
		}
		| PgExpr::AtTimeZone {
			..
		}
		| PgExpr::ArrayConstructor {
			..
		}
		| PgExpr::Row {
			..
		}
		| PgExpr::FieldSelect {
			..
		}
		| PgExpr::IsBound {
			..
		}
		| PgExpr::JsonObject {
			..
		}
		| PgExpr::JsonArray {
			..
		}
		| PgExpr::JsonExists {
			..
		}
		| PgExpr::JsonValue {
			..
		}
		| PgExpr::JsonQuery {
			..
		}
		| PgExpr::Subquery {
			..
		}
		| PgExpr::Exists {
			..
		}
		| PgExpr::InSubquery {
			..
		}
		| PgExpr::ArraySubquery {
			..
		}
		| PgExpr::Quantified {
			..
		}
		| PgExpr::QuantifiedArray {
			..
		} => lower_pgsql_expr_in(expr, scope),
	}
}

/// The key a PostgreSQL expression names, when it is an integer or string literal or a parameter.
fn pgsql_key_operand(expr: &surrealdb_pgsql::ast::expr::Expr) -> Option<WriteKey> {
	match expr {
		surrealdb_pgsql::ast::expr::Expr::Literal {
			lit: surrealdb_pgsql::ast::literal::Literal::Integer(i),
			..
		} => Some(WriteKey::Int(*i)),
		surrealdb_pgsql::ast::expr::Expr::Literal {
			lit: surrealdb_pgsql::ast::literal::Literal::String(s),
			..
		} if !s.is_empty() => Some(WriteKey::Str(s.clone())),
		surrealdb_pgsql::ast::expr::Expr::Param {
			id,
			..
		} => Some(WriteKey::Param(format!("_{id}"))),
		surrealdb_pgsql::ast::expr::Expr::Literal {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::ColumnRef(_)
		| surrealdb_pgsql::ast::expr::Expr::UnaryOp {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::BinaryOp {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::TypeCast {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::FunctionCall {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Subscript {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Slice {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Between {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::InList {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsNull {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsTrue {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsFalse {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsUnknown {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsDistinctFrom {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Case {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::AtTimeZone {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::ArrayConstructor {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Row {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Grouping {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::FieldSelect {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsBound {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonObject {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonArray {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonExists {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonValue {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonQuery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Exists {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::InSubquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::ArraySubquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::QuantifiedArray {
			..
		} => None,
	}
}

fn pgsql_is_id(expr: &surrealdb_pgsql::ast::expr::Expr, scope: &IdScope<'_>) -> bool {
	matches!(expr, surrealdb_pgsql::ast::expr::Expr::ColumnRef(col) if scope.reads_key(&col.fields))
}

/// The record of the table that a PostgreSQL expression compared with an `id` names: by a key (an
/// integer or string literal or a parameter) or by the value of a column or an expression. `None`
/// when it is neither: a literal that is no key, or an `id` itself.
fn pgsql_id_operand(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> Result<Option<WriteKey>, PlanError> {
	if let Some(key) = pgsql_key_operand(expr) {
		return Ok(Some(typed_key(scope, key)));
	}
	if matches!(expr, surrealdb_pgsql::ast::expr::Expr::Literal { .. }) || pgsql_is_id(expr, scope)
	{
		return Ok(None);
	}
	Ok(Some(WriteKey::Value(lower_pgsql_stored_in(expr, Some(scope))?)))
}

/// Equality or inequality of the target id with a key or link, as a comparison with the record
/// the operand names. The caller adds SQL NULL handling except in a positive lookup conjunct.
fn pgsql_id_comparison(
	left: &surrealdb_pgsql::ast::expr::Expr,
	op: &surrealdb_pgsql::ast::op::BinaryOperator,
	right: &surrealdb_pgsql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let bin_op = match op {
		surrealdb_pgsql::ast::op::BinaryOperator::Eq => BinaryOperator::Equal,
		surrealdb_pgsql::ast::op::BinaryOperator::NotEq => BinaryOperator::NotEqual,
		surrealdb_pgsql::ast::op::BinaryOperator::Add
		| surrealdb_pgsql::ast::op::BinaryOperator::Sub
		| surrealdb_pgsql::ast::op::BinaryOperator::Mul
		| surrealdb_pgsql::ast::op::BinaryOperator::Div
		| surrealdb_pgsql::ast::op::BinaryOperator::Mod
		| surrealdb_pgsql::ast::op::BinaryOperator::Exp
		| surrealdb_pgsql::ast::op::BinaryOperator::BitAnd
		| surrealdb_pgsql::ast::op::BinaryOperator::BitOr
		| surrealdb_pgsql::ast::op::BinaryOperator::BitXor
		| surrealdb_pgsql::ast::op::BinaryOperator::ShiftLeft
		| surrealdb_pgsql::ast::op::BinaryOperator::ShiftRight
		| surrealdb_pgsql::ast::op::BinaryOperator::And
		| surrealdb_pgsql::ast::op::BinaryOperator::Or
		| surrealdb_pgsql::ast::op::BinaryOperator::Lt
		| surrealdb_pgsql::ast::op::BinaryOperator::LtEq
		| surrealdb_pgsql::ast::op::BinaryOperator::Gt
		| surrealdb_pgsql::ast::op::BinaryOperator::GtEq
		| surrealdb_pgsql::ast::op::BinaryOperator::Concat
		| surrealdb_pgsql::ast::op::BinaryOperator::Like
		| surrealdb_pgsql::ast::op::BinaryOperator::NotLike
		| surrealdb_pgsql::ast::op::BinaryOperator::ILike
		| surrealdb_pgsql::ast::op::BinaryOperator::NotILike
		| surrealdb_pgsql::ast::op::BinaryOperator::SimilarTo
		| surrealdb_pgsql::ast::op::BinaryOperator::NotSimilarTo
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexMatch
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexMatchCi
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatch
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatchCi
		| surrealdb_pgsql::ast::op::BinaryOperator::Arrow
		| surrealdb_pgsql::ast::op::BinaryOperator::LongArrow
		| surrealdb_pgsql::ast::op::BinaryOperator::HashArrow
		| surrealdb_pgsql::ast::op::BinaryOperator::HashLongArrow
		| surrealdb_pgsql::ast::op::BinaryOperator::Contains
		| surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy
		| surrealdb_pgsql::ast::op::BinaryOperator::JsonKeyExists
		| surrealdb_pgsql::ast::op::BinaryOperator::JsonAnyKeyExists
		| surrealdb_pgsql::ast::op::BinaryOperator::JsonAllKeysExist
		| surrealdb_pgsql::ast::op::BinaryOperator::Custom(_) => return Ok(None),
	};
	let other = match (pgsql_is_id(left, scope), pgsql_is_id(right, scope)) {
		(true, false) => right,
		(false, true) => left,
		_ => return Ok(None),
	};

	if pgsql_id_operand(other, scope)?.is_none() {
		return Ok(None);
	}
	let value = lower_pgsql_stored_in(other, Some(scope))?;
	let record = link_comparand_with(scope, &scope.table, value, pgsql_column_fields(other), true);
	Ok(Some(sql_null::raw(stored_id(), bin_op, record)))
}

/// IN or NOT IN over the target id as membership of the records the operands name. The caller
/// retains the raw form only for a positive lookup conjunct and otherwise adds SQL NULL handling.
fn pgsql_id_membership(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	list: &[surrealdb_pgsql::ast::expr::Expr],
	negated: bool,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	if !pgsql_is_id(expr, scope) || list.is_empty() {
		return Ok(None);
	}

	let mut records = Vec::with_capacity(list.len());
	for member in list {
		if pgsql_id_operand(member, scope)?.is_none() {
			return Ok(None);
		}
		let value = lower_pgsql_stored_in(member, Some(scope))?;
		records.push(link_comparand_with(
			scope,
			&scope.table,
			value,
			pgsql_column_fields(member),
			true,
		));
	}
	Ok(Some(link_in("id".to_string(), records, negated)))
}

/// The fields of the column reference `expr`, when it is one.
fn pgsql_column_fields(expr: &surrealdb_pgsql::ast::expr::Expr) -> Option<&[String]> {
	match expr {
		surrealdb_pgsql::ast::expr::Expr::ColumnRef(col) => Some(&col.fields),
		surrealdb_pgsql::ast::expr::Expr::Literal {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Param {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::UnaryOp {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::BinaryOp {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::TypeCast {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::FunctionCall {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Subscript {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Slice {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Between {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::InList {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsNull {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsTrue {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsFalse {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsUnknown {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsDistinctFrom {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Case {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::AtTimeZone {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::ArrayConstructor {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Row {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Grouping {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::FieldSelect {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::IsBound {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonObject {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonArray {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonExists {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonValue {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::JsonQuery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Exists {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::InSubquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::ArraySubquery {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_pgsql::ast::expr::Expr::QuantifiedArray {
			..
		} => None,
	}
}

/// `<link column> = <value>` or `<value> = <link column>` (and `<>`) as a comparison of the stored
/// link with the record the value names. `None` when neither side is a link column of the target
/// table, and for any other operator.
fn pgsql_link_comparison(
	left: &surrealdb_pgsql::ast::expr::Expr,
	op: &surrealdb_pgsql::ast::op::BinaryOperator,
	right: &surrealdb_pgsql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let bin_op = match op {
		surrealdb_pgsql::ast::op::BinaryOperator::Eq => BinaryOperator::Equal,
		surrealdb_pgsql::ast::op::BinaryOperator::NotEq => BinaryOperator::NotEqual,
		surrealdb_pgsql::ast::op::BinaryOperator::Add
		| surrealdb_pgsql::ast::op::BinaryOperator::Sub
		| surrealdb_pgsql::ast::op::BinaryOperator::Mul
		| surrealdb_pgsql::ast::op::BinaryOperator::Div
		| surrealdb_pgsql::ast::op::BinaryOperator::Mod
		| surrealdb_pgsql::ast::op::BinaryOperator::Exp
		| surrealdb_pgsql::ast::op::BinaryOperator::BitAnd
		| surrealdb_pgsql::ast::op::BinaryOperator::BitOr
		| surrealdb_pgsql::ast::op::BinaryOperator::BitXor
		| surrealdb_pgsql::ast::op::BinaryOperator::ShiftLeft
		| surrealdb_pgsql::ast::op::BinaryOperator::ShiftRight
		| surrealdb_pgsql::ast::op::BinaryOperator::And
		| surrealdb_pgsql::ast::op::BinaryOperator::Or
		| surrealdb_pgsql::ast::op::BinaryOperator::Lt
		| surrealdb_pgsql::ast::op::BinaryOperator::LtEq
		| surrealdb_pgsql::ast::op::BinaryOperator::Gt
		| surrealdb_pgsql::ast::op::BinaryOperator::GtEq
		| surrealdb_pgsql::ast::op::BinaryOperator::Concat
		| surrealdb_pgsql::ast::op::BinaryOperator::Like
		| surrealdb_pgsql::ast::op::BinaryOperator::NotLike
		| surrealdb_pgsql::ast::op::BinaryOperator::ILike
		| surrealdb_pgsql::ast::op::BinaryOperator::NotILike
		| surrealdb_pgsql::ast::op::BinaryOperator::SimilarTo
		| surrealdb_pgsql::ast::op::BinaryOperator::NotSimilarTo
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexMatch
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexMatchCi
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatch
		| surrealdb_pgsql::ast::op::BinaryOperator::RegexNotMatchCi
		| surrealdb_pgsql::ast::op::BinaryOperator::Arrow
		| surrealdb_pgsql::ast::op::BinaryOperator::LongArrow
		| surrealdb_pgsql::ast::op::BinaryOperator::HashArrow
		| surrealdb_pgsql::ast::op::BinaryOperator::HashLongArrow
		| surrealdb_pgsql::ast::op::BinaryOperator::Contains
		| surrealdb_pgsql::ast::op::BinaryOperator::ContainedBy
		| surrealdb_pgsql::ast::op::BinaryOperator::JsonKeyExists
		| surrealdb_pgsql::ast::op::BinaryOperator::JsonAnyKeyExists
		| surrealdb_pgsql::ast::op::BinaryOperator::JsonAllKeysExist
		| surrealdb_pgsql::ast::op::BinaryOperator::Custom(_) => return Ok(None),
	};
	let (column, table, other) = if let Some((column, table)) =
		pgsql_column_fields(left).and_then(|fields| scope.link_of(fields))
	{
		(column, table, right)
	} else if let Some((column, table)) =
		pgsql_column_fields(right).and_then(|fields| scope.link_of(fields))
	{
		(column, table, left)
	} else {
		return Ok(None);
	};
	let lowered = lower_pgsql_stored_in(other, Some(scope))?;
	let record = link_comparand_with(scope, &table, lowered, pgsql_column_fields(other), true);
	Ok(Some(link_compare(column, bin_op, record)))
}

/// `<link column> IN (<values>)` as a membership of the records the values name, and `NOT IN`.
fn pgsql_link_membership(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	list: &[surrealdb_pgsql::ast::expr::Expr],
	negated: bool,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let Some((column, table)) = pgsql_column_fields(expr).and_then(|fields| scope.link_of(fields))
	else {
		return Ok(None);
	};
	if list.is_empty() {
		return Ok(None);
	}
	let mut records = Vec::with_capacity(list.len());
	for member in list {
		let lowered = lower_pgsql_stored_in(member, Some(scope))?;
		records.push(link_comparand_with(
			scope,
			&table,
			lowered,
			pgsql_column_fields(member),
			true,
		));
	}
	Ok(Some(link_in(column, records, negated)))
}

fn is_wildcard_target(target: &surrealdb_pgsql::ast::stmt::ResTarget) -> bool {
	if let surrealdb_pgsql::ast::expr::Expr::ColumnRef(col) = &target.expr {
		col.fields.len() == 1 && col.fields[0] == "*"
	} else {
		false
	}
}

/// The qualifier of a target that is the `*` of a relation (`s.*`, `schema.s.*`), as the dotted
/// name the relation is read by.
fn relation_star_qualifier(target: &surrealdb_pgsql::ast::stmt::ResTarget) -> Option<String> {
	if let surrealdb_pgsql::ast::expr::Expr::ColumnRef(col) = &target.expr
		&& let [qualifier @ .., star] = col.fields.as_slice()
		&& !qualifier.is_empty()
		&& star == "*"
	{
		Some(qualifier.join("."))
	} else {
		None
	}
}

fn lower_pgsql_returning(
	targets: &[surrealdb_pgsql::ast::stmt::ResTarget],
	scope: &IdScope<'_>,
) -> Result<Output, PlanError> {
	if scope.deleted_row && targets.iter().any(is_wildcard_target) {
		if let [_] = targets {
			return Ok(scope.echo());
		}
		return Err(PlanError::UnsupportedExpression(
			"RETURNING * together with other expressions in DELETE".into(),
		));
	}
	let mut names = std::collections::HashSet::new();
	let mut targets = targets.to_vec();
	for target in &mut targets {
		if is_wildcard_target(target) {
			continue;
		}
		let name = crate::descriptor::pgsql::returning_name(target);
		if !names.insert(name.clone()) {
			return Err(PlanError::UnsupportedExpression(
				"duplicate RETURNING column names; use distinct aliases".to_string(),
			));
		}
		if target.alias.is_none()
			&& !matches!(target.expr, surrealdb_pgsql::ast::expr::Expr::ColumnRef(_))
		{
			target.alias = Some(name);
		}
	}

	Ok(Output::Fields(lower_pgsql_targets(&targets, Some(scope))?))
}

/// Lower a projection list. An unaliased `id` column keeps the name `id` when it is read as a
/// key, an unaliased column of a deleted row keeps its own name, and a wildcard yields the key as
/// its `id`.
fn lower_pgsql_targets(
	targets: &[surrealdb_pgsql::ast::stmt::ResTarget],
	scope: Option<&IdScope<'_>>,
) -> Result<Fields, PlanError> {
	let mut fields = Vec::with_capacity(targets.len());
	for item in targets {
		let is_star = is_wildcard_target(item)
			|| relation_star_qualifier(item)
				.is_some_and(|qualifier| scope.is_some_and(|scope| scope.is_qualifier(&qualifier)));
		if is_star
			&& let Some(scope) = scope
			&& scope.is_detached_id()
			&& let Some(tbl) = scope.catalog.get_table(scope.schema.as_deref(), &scope.table)
		{
			for col in &tbl.columns {
				let stored = scope.stored_column(&col.name);
				let expr = if scope.deleted_row {
					deleted_field(&stored)
				} else {
					Expr::Idiom(Idiom::field(stored.clone()))
				};
				let alias = (scope.deleted_row || stored != col.name)
					.then(|| Idiom::field(col.name.clone()));
				fields.push(Field::Single(Selector {
					expr,
					alias,
				}));
			}
			continue;
		}
		if is_wildcard_target(item) {
			fields.push(Field::All);
		} else if let Some(qualifier) = relation_star_qualifier(item) {
			// The one table the projection reads is read by every name it can be qualified by, and
			// its `*` selects what a bare `*` does.
			match scope {
				Some(scope) if scope.is_qualifier(&qualifier) => fields.push(Field::All),
				Some(_) => return Err(PlanError::MissingFromClauseEntry(qualifier)),
				None => {
					return Err(PlanError::UnsupportedExpression(format!(
						"{qualifier}.* in a projection that does not read one table"
					)));
				}
			}
		} else {
			let lowered_expr = lower_pgsql_stored_in(&item.expr, scope)?;
			let alias_idiom = match (&item.alias, &item.expr) {
				(Some(a), _) => Some(Idiom::field(a.clone())),
				(None, _) if scope.is_some_and(|scope| pgsql_is_id(&item.expr, scope)) => Some(
					Idiom::field(scope.map_or_else(|| "id".to_owned(), IdScope::key_column_name)),
				),
				(None, surrealdb_pgsql::ast::expr::Expr::ColumnRef(col))
					if scope.is_some_and(|scope| {
						scope.deleted_row
							|| (scope.is_detached_id()
								&& col.fields.last().is_some_and(|f| f == "id"))
					}) =>
				{
					col.fields.last().map(|name| Idiom::field(name.clone()))
				}
				(None, _) => None,
			};
			fields.push(Field::Single(Selector {
				expr: lowered_expr,
				alias: alias_idiom,
			}));
		}
	}
	if let Some(scope) = scope
		&& !scope.is_detached_id()
	{
		wildcard_id_as_key(&mut fields, &scope.key_column_name());
	}
	Ok(Fields::Select(fields))
}

/// The scope of the `id` column and the link columns of the table `relation` names, which resolves
/// to `table_name` in `schema`.
fn pgsql_scope<'a>(
	relation: &surrealdb_pgsql::ast::expr::QualifiedName,
	schema: Option<String>,
	table_name: &str,
	catalog: &'a dyn BinderCatalog,
) -> IdScope<'a> {
	let mut qualifiers = vec![table_name.to_string(), relation.parts.join(".")];
	if schema.is_none() {
		// A table named without a schema is the one of the default schema.
		qualifiers.push(format!("public.{table_name}"));
	}
	if let Some(last) = relation.parts.last() {
		qualifiers.push(last.clone());
	}
	let qualifiers: Vec<&str> = qualifiers.iter().map(String::as_str).collect();
	IdScope::new(table_name, schema, &qualifiers, false, catalog)
}

/// Lower the `SELECT` that is the source of `INSERT`. `into` is the target of the `INSERT` and its
/// columns when `select` is that source: the item at a position of the projection is written to the
/// column at that position (see [`wrap_positional_links`]).
fn lower_pgsql_select_stmt(
	select: &surrealdb_pgsql::ast::stmt::SelectStmt,
	catalog: &dyn BinderCatalog,
	into: Option<(&IdScope<'_>, &[String])>,
) -> Result<SelectStatement, PlanError> {
	if select.with.is_some()
		|| select.distinct.is_some()
		|| !select.group_by.is_empty()
		|| select.having.is_some()
		|| !select.window.is_empty()
		|| !select.order_by.is_empty()
		|| select.limit.is_some()
		|| select.offset.is_some()
		|| select.set_op.is_some()
		|| select.group.is_some()
		|| select.from.len() > 1
	{
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT with complex SELECT clauses is not supported".into(),
		));
	}

	let mut what = Vec::new();
	let mut scope = None;
	for t in &select.from {
		match t {
			surrealdb_pgsql::ast::stmt::TableRef::Table {
				name,
				alias,
				..
			} => {
				let (schema, t_name) =
					crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
				if select.from.len() == 1 {
					let mut id_scope = pgsql_scope(name, schema, &t_name, catalog);
					if let Some(alias) = alias {
						id_scope.qualifiers.push(alias.name.clone());
					}
					scope = Some(id_scope);
				}
				what.push(Expr::Table(TableName::from(t_name)));
			}
			surrealdb_pgsql::ast::stmt::TableRef::Subquery {
				..
			}
			| surrealdb_pgsql::ast::stmt::TableRef::Join {
				..
			}
			| surrealdb_pgsql::ast::stmt::TableRef::Function {
				..
			}
			| surrealdb_pgsql::ast::stmt::TableRef::GraphTable {
				..
			}
			| surrealdb_pgsql::ast::stmt::TableRef::JsonTable(_) => {
				return Err(PlanError::UnsupportedStatement(
					"INSERT ... SELECT over a join or subquery is not supported".into(),
				));
			}
		}
	}

	// The positions of the items next to a `*` are not those of the columns of the target, and the
	// columns the `*` stands for are not known.
	if select.targets.len() > 1
		&& select.targets.iter().any(|t| relation_star_qualifier(t).is_some())
	{
		return Err(PlanError::UnsupportedStatement(
			"an INSERT ... SELECT that selects the * of a table together with another item".into(),
		));
	}

	let mut fields = lower_pgsql_targets(&select.targets, scope.as_ref())?;
	if let Some((target, columns)) = into {
		let has_wildcard = select
			.targets
			.iter()
			.any(|target| is_wildcard_target(target) || relation_star_qualifier(target).is_some());
		insert_select::name_by_position(columns, has_wildcard, &mut fields)?;
		wrap_positional_links(target, columns, has_wildcard, &mut fields);
		wrap_positional_vectors(target, columns, has_wildcard, &mut fields)?;
		append_null_fields(target, columns, &mut fields);
	}

	let cond = match &select.where_clause {
		Some(w) => Some(Cond(lower_pgsql_predicate(w, scope.as_ref())?)),
		None => None,
	};

	Ok(SelectStatement {
		fields,
		omit: Vec::new(),
		only: false,
		what,
		with: None,
		cond,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	})
}

/// Refuse an `INSERT ... SELECT` whose `SELECT` reads, as its table, a common table expression of
/// the statement.
///
/// The source is lowered as a read of one plain table, so the name would be read as the table that
/// bears it, or as none: another source than the one the statement names.
fn refuse_common_table_expression_source(
	with: Option<&surrealdb_pgsql::ast::stmt::WithClause>,
	select: &surrealdb_pgsql::ast::stmt::SelectStmt,
) -> Result<(), PlanError> {
	let Some(with) = with else {
		return Ok(());
	};
	let policy = DialectPolicy::postgres();
	for table in &select.from {
		if let surrealdb_pgsql::ast::stmt::TableRef::Table {
			name,
			..
		} = table && let [only] = name.parts.as_slice()
			&& let Some(cte) = with.ctes.iter().find(|cte| policy.idents_match(&cte.name, only))
		{
			return Err(PlanError::UnsupportedStatement(format!(
				"an INSERT ... SELECT that reads the common table expression \"{}\"",
				cte.name
			)));
		}
	}
	Ok(())
}

// ============================================================================
// PostgreSQL DML Lowering
// ============================================================================

/// Lower a PostgreSQL `InsertStmt` into a SurrealDB `Expr::Insert`.
///
/// `catalog` says which columns of the target table hold record links: a value written to one is
/// converted by [`link_value`].
pub fn lower_pgsql_insert(
	insert: &surrealdb_pgsql::ast::stmt::InsertStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	lower_pgsql_insert_with(insert, catalog, None)
}

/// Lower a PostgreSQL `InsertStmt` as [`lower_pgsql_insert`] does, with its `WITH` clause bound and
/// the subqueries of its expressions planned: see [`PlannedWrite`].
pub fn plan_pgsql_insert(
	insert: &surrealdb_pgsql::ast::stmt::InsertStmt,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedWrite, PlanError> {
	let subqueries = Subqueries::new(insert.with.as_ref(), catalog, CteMode::Held)?;
	let statement = lower_pgsql_insert_with(insert, catalog, Some(&subqueries))?;
	Ok(subqueries.finish(statement))
}

fn lower_pgsql_insert_with<'a>(
	insert: &surrealdb_pgsql::ast::stmt::InsertStmt,
	catalog: &'a dyn BinderCatalog,
	subqueries: Option<&'a Subqueries<'a>>,
) -> Result<Expr, PlanError> {
	let (schema, table_name) =
		crate::namespace::resolve_pgsql_table_name(&insert.relation.parts, Some(catalog))?;
	let mut scope = pgsql_scope(&insert.relation, schema, &table_name, catalog);
	scope.subqueries = subqueries;
	if let Some(alias) = &insert.alias {
		scope.qualifiers.push(alias.clone());
	}
	let into = Some(Expr::Table(TableName::from(table_name)));
	let listed = pgsql_with_listed_columns(insert, &scope)?;
	let insert = listed.as_ref().unwrap_or(insert);

	let mut ignore = false;
	let mut update = None;

	if let Some(on_conflict) = &insert.on_conflict {
		if on_conflict.target_where.is_some() {
			return Err(PlanError::UnsupportedStatement(
				"ON CONFLICT with an index predicate".into(),
			));
		}
		if on_conflict.where_clause.is_some() {
			return lower_pgsql_conditional_upsert(insert, on_conflict, scope);
		}
		match &on_conflict.action {
			surrealdb_pgsql::ast::stmt::OnConflictAction::DoNothing => {
				ignore = true;
			}
			surrealdb_pgsql::ast::stmt::OnConflictAction::DoUpdate(assignments) => {
				let mut update_assignments = Vec::with_capacity(assignments.len());
				for assign in assignments {
					let value = lower_pgsql_set_value(&scope, &assign.column, &assign.value)?;
					update_assignments.push(Assignment {
						place: Idiom::field(scope.stored_column(&assign.column)),
						operator: AssignOperator::Assign,
						value,
					});
				}
				update = Some(Data::UpdateExpression(update_assignments));
			}
		}
	}

	let generated_key = generated_row_key(&scope, insert, &insert.columns);
	let data = match (&insert.values, &insert.query) {
		(None, None) => Data::SingleExpression(keyed_row(null_row(&scope), &generated_key)),
		(Some(rows), None) if rows.is_empty() => {
			Data::SingleExpression(keyed_row(null_row(&scope), &generated_key))
		}
		(None, Some(select_stmt)) => {
			refuse_common_table_expression_source(insert.with.as_ref(), select_stmt)?;
			let mut sel = lower_pgsql_select_stmt(
				select_stmt,
				catalog,
				Some((&scope, &insert.columns)),
			)
			.map_err(|error| {
				if matches!(&error, PlanError::UnsupportedStatement(reason) if reason == SUBQUERY_WITHOUT_PLAN)
				{
					PlanError::UnsupportedStatement(
						"an INSERT ... SELECT whose SELECT holds a subquery".into(),
					)
				} else {
					error
				}
			})?;
			append_generated_key(&generated_key, &mut sel.fields);
			Data::SingleExpression(Expr::Select(Box::new(sel)))
		}
		(Some(rows), _) => {
			let nulls = null_entries(&scope, &insert.columns);
			// Omitted columns with a DEFAULT that are referenced via `EXCLUDED.<col>` in
			// `ON CONFLICT DO UPDATE` must be materialized into the proposed VALUES row so
			// `$input.<col>` carries the default value rather than `NONE`.
			let mut excluded_defaults: Vec<(Idiom, Expr)> = Vec::new();
			if let Some(oc) = &insert.on_conflict
				&& let surrealdb_pgsql::ast::stmt::OnConflictAction::DoUpdate(assignments) =
					&oc.action
			{
				let mut excluded_cols = std::collections::HashSet::new();
				for assign in assignments {
					collect_pgsql_excluded_columns(&assign.value, &mut excluded_cols);
				}
				if !excluded_cols.is_empty() {
					for (col, default_expr) in scope.omitted_default_columns(&insert.columns) {
						if excluded_cols.contains(&col) {
							let val = assigned_pgsql_value(&scope, &col, default_expr)?;
							excluded_defaults.push((Idiom::field(scope.stored_column(&col)), val));
						}
					}
				}
			}
			// The values name no column of the table; they lower with the scope only to bind
			// their subqueries.
			let table_schema = catalog.get_table(scope.schema.as_deref(), &scope.table);
			let values_scope = scope.subqueries.map(|_| scope.without_row());
			let mut values_rows = Vec::with_capacity(rows.len());
			for row in rows {
				if row.len() > insert.columns.len() {
					return Err(more_values_than_columns());
				}
				let mut row_tuples =
					Vec::with_capacity(row.len() + nulls.len() + excluded_defaults.len());
				for (val, col_name) in row.iter().zip(&insert.columns) {
					if let Some(gen_col) =
						catalog.column_generated(scope.schema.as_deref(), &scope.table, col_name)
					{
						if matches!(
							val,
							surrealdb_pgsql::ast::expr::Expr::ColumnRef(c)
								if c.fields.len() == 1 && c.fields[0] == "DEFAULT"
						) {
							continue;
						}
						if gen_col.mode.is_generated() {
							return Err(PlanError::GeneratedColumnWrite(format!(
								"cannot insert a non-DEFAULT value into column \"{col_name}\""
							)));
						}
						if gen_col.mode.is_identity() {
							match insert.overriding {
								Some(surrealdb_pgsql::ast::stmt::InsertOverriding::User) => {
									continue;
								}
								Some(surrealdb_pgsql::ast::stmt::InsertOverriding::System) => {}
								None if gen_col.mode
									== crate::catalog::metadata::GeneratedColumnMode::IdentityAlways =>
								{
									return Err(PlanError::GeneratedColumnWrite(format!(
										"cannot insert a non-DEFAULT value into column \"{col_name}\""
									)));
								}
								None => {}
							}
						}
					}
					let col_name = col_name.clone();
					let is_default_kw = matches!(
						val,
						surrealdb_pgsql::ast::expr::Expr::ColumnRef(c)
							if c.fields.len() == 1 && c.fields[0].eq_ignore_ascii_case("DEFAULT")
					);
					let raw_val = if is_default_kw
						&& insert.on_conflict.is_some()
						&& let Some(default_expr) = catalog
							.column_shape(scope.schema.as_deref(), &scope.table, &col_name)
							.and_then(|s| s.default)
					{
						default_expr
					} else if is_default_kw
						&& scope.is_nullable_without_default(table_schema.as_ref(), &col_name)
					{
						Expr::Literal(Literal::Null)
					} else {
						lower_pgsql_row_value(val, &scope, values_scope.as_ref())?
					};
					let lowered_val = assigned_pgsql_value(&scope, &col_name, raw_val)?;
					row_tuples.push((Idiom::field(scope.stored_column(&col_name)), lowered_val));
				}
				row_tuples.extend(nulls.iter().cloned());
				row_tuples.extend(excluded_defaults.iter().cloned());
				row_tuples.extend(generated_key.iter().cloned());
				values_rows.push(row_tuples);
			}
			Data::ValuesExpression(values_rows)
		}
	};

	let output = match insert.returning.as_deref() {
		Some(targets) => lower_pgsql_returning(targets, &scope)?,
		None => IdScope::count_only(),
	};

	Ok(Expr::Insert(Box::new(InsertStatement {
		into,
		data,
		ignore,
		update,
		output: Some(output),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	})))
}

/// Collect column names referenced as `EXCLUDED.<col>` inside a PostgreSQL expression.
fn collect_pgsql_excluded_columns(
	expr: &surrealdb_pgsql::ast::expr::Expr,
	out: &mut std::collections::HashSet<String>,
) {
	use surrealdb_pgsql::ast::expr::Expr as PgExpr;
	match expr {
		PgExpr::ColumnRef(col) => {
			if col.fields.len() == 2 && col.fields[0].eq_ignore_ascii_case("excluded") {
				out.insert(col.fields[1].clone());
			}
		}
		PgExpr::UnaryOp {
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
		| PgExpr::TypeCast {
			expr,
			..
		}
		| PgExpr::Grouping {
			expr,
			..
		}
		| PgExpr::Collate {
			expr,
			..
		}
		| PgExpr::FieldSelect {
			expr,
			..
		} => collect_pgsql_excluded_columns(expr, out),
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
			collect_pgsql_excluded_columns(left, out);
			collect_pgsql_excluded_columns(right, out);
		}
		PgExpr::AtTimeZone {
			expr,
			zone,
			..
		} => {
			collect_pgsql_excluded_columns(expr, out);
			collect_pgsql_excluded_columns(zone, out);
		}
		PgExpr::FunctionCall {
			args,
			filter,
			..
		} => {
			for arg in args {
				collect_pgsql_excluded_columns(arg, out);
			}
			if let Some(f) = filter {
				collect_pgsql_excluded_columns(f, out);
			}
		}
		PgExpr::Case {
			operand,
			branches,
			else_expr,
			..
		} => {
			if let Some(op) = operand {
				collect_pgsql_excluded_columns(op, out);
			}
			for b in branches {
				collect_pgsql_excluded_columns(&b.when, out);
				collect_pgsql_excluded_columns(&b.then, out);
			}
			if let Some(el) = else_expr {
				collect_pgsql_excluded_columns(el, out);
			}
		}
		PgExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			collect_pgsql_excluded_columns(expr, out);
			collect_pgsql_excluded_columns(low, out);
			collect_pgsql_excluded_columns(high, out);
		}
		PgExpr::InList {
			expr,
			list,
			..
		} => {
			collect_pgsql_excluded_columns(expr, out);
			for item in list {
				collect_pgsql_excluded_columns(item, out);
			}
		}
		PgExpr::ArrayConstructor {
			elements,
			..
		} => {
			for el in elements {
				collect_pgsql_excluded_columns(el, out);
			}
		}
		PgExpr::Row {
			fields,
			..
		} => {
			for f in fields {
				collect_pgsql_excluded_columns(f, out);
			}
		}
		PgExpr::Subscript {
			expr,
			index,
			..
		} => {
			collect_pgsql_excluded_columns(expr, out);
			collect_pgsql_excluded_columns(index, out);
		}
		PgExpr::Slice {
			expr,
			lower,
			upper,
			..
		} => {
			collect_pgsql_excluded_columns(expr, out);
			if let Some(l) = lower {
				collect_pgsql_excluded_columns(l, out);
			}
			if let Some(u) = upper {
				collect_pgsql_excluded_columns(u, out);
			}
		}
		PgExpr::QuantifiedArray {
			expr,
			array,
			..
		} => {
			collect_pgsql_excluded_columns(expr, out);
			collect_pgsql_excluded_columns(array, out);
		}
		PgExpr::JsonObject {
			fields,
			..
		} => {
			for (k, v) in fields {
				collect_pgsql_excluded_columns(k, out);
				collect_pgsql_excluded_columns(v, out);
			}
		}
		PgExpr::JsonArray {
			elements,
			..
		} => {
			for el in elements {
				collect_pgsql_excluded_columns(el, out);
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
		}
		| PgExpr::InSubquery {
			expr: context,
			..
		}
		| PgExpr::Quantified {
			expr: context,
			..
		}
		| PgExpr::IsBound {
			expr: context,
			..
		} => collect_pgsql_excluded_columns(context, out),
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
	}
}

/// The key a row written by `insert` is given when the statement lists the columns `listed`, if
/// the table gives its rows one (see [`IdScope::generated_key`]).
///
/// A row that may conflict with a stored one is written without a key of its own: the engine
/// resolves a conflict on a unique index for a row it gives the key, and refuses a row that
/// brings one.
fn generated_row_key(
	scope: &IdScope<'_>,
	insert: &surrealdb_pgsql::ast::stmt::InsertStmt,
	listed: &[String],
) -> Option<(Idiom, Expr)> {
	if insert.on_conflict.is_some() {
		None
	} else {
		scope.generated_key(listed)
	}
}

/// Add the key `generated_key` names to the items of the `SELECT` that is the source of an
/// `INSERT`, after the others: an item that names a column twice gives it the last value, so the
/// key replaces the key of a row that a `*` reads from the source table.
fn append_generated_key(generated_key: &Option<(Idiom, Expr)>, fields: &mut Fields) {
	let (Some((column, key)), Fields::Select(items)) = (generated_key, fields) else {
		return;
	};
	items.push(Field::Single(Selector {
		expr: key.clone(),
		alias: Some(column.clone()),
	}));
}

/// `row`, an object that stands for one row, with the key `generated_key` names added to it.
fn keyed_row(row: Expr, generated_key: &Option<(Idiom, Expr)>) -> Expr {
	match (row, generated_key) {
		(Expr::Literal(Literal::Object(mut entries)), Some((_, key))) => {
			entries.push(ObjectEntry {
				key: Strand::from("id"),
				value: key.clone(),
			});
			Expr::Literal(Literal::Object(entries))
		}
		(row, _) => row,
	}
}

/// `insert` with the columns its values are given to listed, when the statement lists none: the
/// leading columns of the target table, in the order [`BinderCatalog::positional_columns`] gives,
/// one for each value of a row of `VALUES`. A row with fewer values than the table has columns
/// leaves the rest to the table, as PostgreSQL does, and one with more is refused. Rows of a
/// table whose declaration order the catalog does not give are refused: nothing says which
/// columns they are written to.
///
/// `None` when the statement lists its columns, and for the statements that give no values to
/// positions of the table: `DEFAULT VALUES`, and an `INSERT ... SELECT`, whose items keep the
/// names the `SELECT` gives them.
fn pgsql_with_listed_columns(
	insert: &surrealdb_pgsql::ast::stmt::InsertStmt,
	scope: &IdScope<'_>,
) -> Result<Option<surrealdb_pgsql::ast::stmt::InsertStmt>, PlanError> {
	if !insert.columns.is_empty() || insert.query.is_some() {
		return Ok(None);
	}
	let Some(width) = insert.values.as_ref().and_then(|rows| rows.first()).map(Vec::len) else {
		return Ok(None);
	};
	let columns = scope.unlisted_columns(width)?;
	if width > columns.len() {
		return Err(more_values_than_columns());
	}
	let mut listed = insert.clone();
	listed.columns = columns.into_iter().take(width).collect();
	Ok(Some(listed))
}

/// The error of a row that has more values than the target table has columns.
fn more_values_than_columns() -> PlanError {
	PlanError::Custom("INSERT has more expressions than target columns".into())
}

/// Lower `INSERT ... ON CONFLICT (target) DO UPDATE SET ... WHERE cond` of one `VALUES` row.
///
/// `ON DUPLICATE KEY UPDATE` cannot leave a conflicting row alone, so the statement is a block
/// that looks the conflicting record up by the conflict target and then runs one of two writes:
/// the plain `INSERT` when no record conflicts, or an `UPDATE` of that record whose `WHERE`
/// carries `cond`. A row for which `cond` is not true is neither written nor returned. The
/// proposed row is evaluated once, into `$excluded`; the lookup, the inserted row and
/// `EXCLUDED.col` all read it from there.
fn lower_pgsql_conditional_upsert(
	insert: &surrealdb_pgsql::ast::stmt::InsertStmt,
	on_conflict: &surrealdb_pgsql::ast::stmt::OnConflictClause,
	mut scope: IdScope<'_>,
) -> Result<Expr, PlanError> {
	use surrealdb_pgsql::ast::expr::{ColumnRef, Expr as PgExpr};
	use surrealdb_pgsql::ast::op::BinaryOperator as PgOp;
	use surrealdb_pgsql::ast::stmt::OnConflictAction;

	let unsupported = |what: &str| {
		Err(PlanError::UnsupportedStatement(format!("ON CONFLICT DO UPDATE ... WHERE {what}")))
	};
	let OnConflictAction::DoUpdate(assignments) = &on_conflict.action else {
		return unsupported("without DO UPDATE");
	};
	let (Some(condition), Some(target), None, Some(rows)) =
		(&on_conflict.where_clause, &on_conflict.target, &insert.query, insert.values.as_deref())
	else {
		return unsupported("needs a conflict target and VALUES rows");
	};
	if rows.is_empty() {
		return unsupported("needs at least one VALUES row");
	}
	for row in rows {
		if insert.columns.len() != row.len() {
			return unsupported("needs one value for each listed column");
		}
	}

	// The conflicting record is the one whose target columns equal the proposed ones.
	let mut matched: Option<PgExpr> = None;
	for column in target {
		if !insert.columns.contains(column) {
			return unsupported("needs every target column among the inserted columns");
		}
		let eq = PgExpr::BinaryOp {
			left: Box::new(PgExpr::ColumnRef(ColumnRef {
				fields: vec![column.clone()],
				span: on_conflict.span,
			})),
			op: PgOp::Eq,
			right: Box::new(PgExpr::ColumnRef(ColumnRef {
				fields: vec!["excluded".to_string(), column.clone()],
				span: on_conflict.span,
			})),
			span: on_conflict.span,
		};
		matched = Some(match matched {
			Some(left) => PgExpr::BinaryOp {
				left: Box::new(left),
				op: PgOp::And,
				right: Box::new(eq),
				span: on_conflict.span,
			},
			None => eq,
		});
	}
	let Some(matched) = matched else {
		return unsupported("needs a conflict target");
	};

	let table = TableName::from(scope.table.clone());
	scope.excluded = "excluded";
	let matched = lower_pgsql_predicate(&matched, Some(&scope))?;

	// A column the row leaves out holds NULL in the proposed row, as it does in the row inserted.
	let omitted = scope.omitted_null_columns(&insert.columns);
	let mut values = Vec::with_capacity(insert.columns.len() + omitted.len());
	for column in insert.columns.iter().chain(omitted.iter()) {
		let stored = scope.stored_column(column);
		let read = Expr::Idiom(Idiom(vec![
			Part::Start(Expr::Param(Param::from("excluded".to_string()))),
			Part::Field(Strand::from(stored.as_str())),
		]));
		values.push((Idiom::field(stored), read));
	}

	let mut update_assignments = Vec::with_capacity(assignments.len());
	for assign in assignments {
		let value = lower_pgsql_set_value(&scope, &assign.column, &assign.value)?;
		update_assignments.push(Assignment {
			place: Idiom::field(scope.stored_column(&assign.column)),
			operator: AssignOperator::Assign,
			value,
		});
	}
	let condition = lower_pgsql_predicate(condition, Some(&scope))?;
	let output = match insert.returning.as_deref() {
		Some(targets) => lower_pgsql_returning(targets, &scope)?,
		None => IdScope::count_only(),
	};

	let existing = Expr::Select(Box::new(SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: stored_id(),
			alias: None,
		})),
		omit: Vec::new(),
		only: false,
		what: vec![Expr::Table(table.clone())],
		with: None,
		cond: Some(Cond(matched.clone())),
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let insert_row = Expr::Insert(Box::new(InsertStatement {
		into: Some(Expr::Table(table.clone())),
		data: Data::ValuesExpression(vec![values]),
		ignore: false,
		update: None,
		output: Some(output.clone()),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	}));
	let update_row = Expr::Update(Box::new(UpdateStatement {
		what: vec![Expr::Table(table)],
		data: Some(Data::SetExpression(update_assignments)),
		cond: Some(Cond(sql_null::raw(matched, BinaryOperator::And, condition))),
		output: Some(output),
		..Default::default()
	}));

	let let_value = |name: &str, what: Expr| {
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(name),
			what,
			kind: None,
		}))
	};
	let param = |name: &str| Expr::Param(Param::from(name.to_string()));
	let values_scope = scope.subqueries.map(|_| scope.without_row());

	let build_proposed = |row: &[PgExpr]| -> Result<Vec<ObjectEntry>, PlanError> {
		let mut proposed = Vec::with_capacity(row.len() + omitted.len());
		for (column, value) in insert.columns.iter().zip(row) {
			let lowered = assigned_pgsql_value(
				&scope,
				column,
				lower_pgsql_row_value(value, &scope, values_scope.as_ref())?,
			)?;
			proposed.push(ObjectEntry {
				key: Strand::from(scope.stored_column(column)),
				value: lowered,
			});
		}
		for column in &omitted {
			proposed.push(ObjectEntry {
				key: Strand::from(scope.stored_column(column)),
				value: Expr::Literal(Literal::Null),
			});
		}
		Ok(proposed)
	};

	let step_expr = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			sql_null::raw(
				call("array::len", vec![param("conflicting")]),
				BinaryOperator::Equal,
				Expr::Literal(Literal::Integer(0)),
			),
			insert_row,
		)],
		close: Some(update_row),
	}));

	if rows.len() == 1 {
		let proposed = build_proposed(&rows[0])?;
		return Ok(Expr::Block(Box::new(Block(vec![
			let_value("excluded", Expr::Literal(Literal::Object(proposed))),
			let_value("conflicting", existing),
			step_expr,
		]))));
	}

	let mut stmts = Vec::with_capacity(rows.len() * 3 + 2);
	stmts.push(let_value("__upsert_results", Expr::Literal(Literal::Array(Vec::new()))));
	for row in rows {
		let proposed = build_proposed(row)?;
		stmts.push(let_value("excluded", Expr::Literal(Literal::Object(proposed))));
		stmts.push(let_value("conflicting", existing.clone()));
		stmts.push(let_value(
			"__upsert_results",
			call("array::concat", vec![param("__upsert_results"), step_expr.clone()]),
		));
	}
	stmts.push(param("__upsert_results"));
	Ok(Expr::Block(Box::new(Block(stmts))))
}

pub(crate) mod join;

/// Lower a PostgreSQL `UpdateStmt` into a SurrealDB `Expr::Update`.
///
/// `catalog` says which columns of the target table hold record links: a value assigned to one is
/// converted by [`link_value`], and a comparison of one in the `WHERE` clause names the record of
/// its table. Any other expression reads a link column as the key of its link.
pub fn lower_pgsql_update(
	update: &surrealdb_pgsql::ast::stmt::UpdateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	lower_pgsql_update_with(update, catalog, None)
}

/// Lower a PostgreSQL `UpdateStmt` as [`lower_pgsql_update`] does, with its `WITH` clause bound and
/// the subqueries of its expressions planned: see [`PlannedWrite`].
pub fn plan_pgsql_update(
	update: &surrealdb_pgsql::ast::stmt::UpdateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedWrite, PlanError> {
	let subqueries = Subqueries::new(update.with.as_ref(), catalog, CteMode::Held)?;
	let statement = lower_pgsql_update_with(update, catalog, Some(&subqueries))?;
	Ok(subqueries.finish(statement))
}

/// Lower the RHS of a PostgreSQL `SET column = value` assignment (in `UPDATE` or `ON CONFLICT DO
/// UPDATE`), resolving the `DEFAULT` keyword to the column's declared default expression (or `NULL`
/// when the column has no default) rather than `NONE`.
fn lower_pgsql_set_value(
	scope: &IdScope<'_>,
	column: &str,
	value: &surrealdb_pgsql::ast::expr::Expr,
) -> Result<Expr, PlanError> {
	if let surrealdb_pgsql::ast::expr::Expr::ColumnRef(col) = value
		&& col.fields.len() == 1
		&& col.fields[0].eq_ignore_ascii_case("DEFAULT")
	{
		let default = scope
			.catalog
			.default_columns(scope.schema.as_deref(), &scope.table)
			.into_iter()
			.find_map(|(name, expr)| (name == column).then_some(expr))
			.unwrap_or(Expr::Literal(Literal::Null));
		return Ok(default);
	}
	let val = lower_pgsql_stored_in(value, Some(scope))?;
	assigned_pgsql_value(scope, column, val)
}

fn lower_pgsql_update_with<'a>(
	update: &surrealdb_pgsql::ast::stmt::UpdateStmt,
	catalog: &'a dyn BinderCatalog,
	subqueries: Option<&'a Subqueries<'a>>,
) -> Result<Expr, PlanError> {
	let (schema, table_name) =
		crate::namespace::resolve_pgsql_table_name(&update.relation.parts, Some(catalog))?;
	let mut scope = pgsql_scope(&update.relation, schema, &table_name, catalog);
	scope.subqueries = subqueries;
	let what = vec![Expr::Table(TableName::from(table_name))];

	if update.from.as_ref().is_some_and(|tables| !tables.is_empty()) {
		return Err(PlanError::UnsupportedStatement(
			"UPDATE FROM requires join-based write lowering".into(),
		));
	}

	let scope = join::named_by_alias(scope, update.alias.as_deref());
	let mut assignments = Vec::with_capacity(update.assignments.len());
	for assign in &update.assignments {
		if catalog
			.column_generated(scope.schema.as_deref(), &scope.table, &assign.column)
			.is_some_and(|g| g.mode.is_generated())
		{
			return Err(PlanError::GeneratedColumnWrite(format!(
				"column \"{}\" can only be updated to DEFAULT",
				assign.column
			)));
		}
		let value = lower_pgsql_set_value(&scope, &assign.column, &assign.value)?;
		assignments.push(Assignment {
			place: Idiom::field(scope.stored_column(&assign.column)),
			operator: AssignOperator::Assign,
			value,
		});
	}

	let cond = match &update.where_clause {
		Some(w) => Some(Cond(lower_pgsql_predicate(w, Some(&scope))?)),
		None => None,
	};

	let output = match update.returning.as_deref() {
		Some(targets) => lower_pgsql_returning(targets, &scope)?,
		None => IdScope::count_only(),
	};

	Ok(Expr::Update(Box::new(UpdateStatement {
		what,
		data: Some(Data::SetExpression(assignments)),
		cond,
		output: Some(output),
		..Default::default()
	})))
}

/// Lower a PostgreSQL `DeleteStmt` into a SurrealDB `Expr::Delete`.
///
/// `catalog` says which columns of the target table hold record links: a comparison of one in the
/// `WHERE` clause names the record of its table, and any other expression reads one as the key of
/// its link.
pub fn lower_pgsql_delete(
	delete: &surrealdb_pgsql::ast::stmt::DeleteStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	lower_pgsql_delete_with(delete, catalog, None)
}

/// Lower a PostgreSQL `DeleteStmt` as [`lower_pgsql_delete`] does, with its `WITH` clause bound and
/// the subqueries of its expressions planned: see [`PlannedWrite`].
pub fn plan_pgsql_delete(
	delete: &surrealdb_pgsql::ast::stmt::DeleteStmt,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedWrite, PlanError> {
	let subqueries = Subqueries::new(delete.with.as_ref(), catalog, CteMode::Held)?;
	let statement = lower_pgsql_delete_with(delete, catalog, Some(&subqueries))?;
	Ok(subqueries.finish(statement))
}

/// Plan the data-modifying statement at position `index` of `with`, the `WITH` clause of a
/// `SELECT`, as the write it is: the queries of the clause before it are in scope for its
/// subqueries, each read from the variable that holds its rows, and the writes before it are among
/// them.
///
/// The statement is refused when it is one that lowers to a plan rather than to a statement
/// (`UPDATE ... FROM`, `DELETE ... USING`, an `INSERT ... SELECT` over a join, a grouping, an
/// ordering or a limit), or one whose statement is not the single `INSERT`, `UPDATE` or `DELETE`
/// that outputs the rows it wrote (an `INSERT ... ON CONFLICT DO UPDATE ... WHERE`).
pub(crate) fn plan_pgsql_cte_write(
	statement: &surrealdb_pgsql::ast::stmt::Statement,
	with: &surrealdb_pgsql::ast::stmt::WithClause,
	index: usize,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedWrite, PlanError> {
	use surrealdb_pgsql::ast::stmt::Statement;

	let before = crate::binder::cte_write::queries_before(with, index);
	let before = (!before.ctes.is_empty()).then_some(before);
	let refuse =
		|what: &str| Err(PlanError::UnsupportedStatement(format!("{what} in a WITH clause")));
	let nested = |with: &Option<surrealdb_pgsql::ast::stmt::WithClause>| {
		with.is_some().then(|| {
			PlanError::UnsupportedStatement(
				"a WITH clause inside a data-modifying statement of a WITH clause".into(),
			)
		})
	};
	if let Statement::Insert(insert) = statement {
		if let Some(error) = nested(&insert.with) {
			return Err(error);
		}
		if insert.on_conflict.as_ref().is_some_and(|conflict| conflict.where_clause.is_some()) {
			return refuse("INSERT ... ON CONFLICT DO UPDATE ... WHERE");
		}
		if insert_select::pgsql_insert_needs_plan(insert, catalog) {
			return refuse(
				"an INSERT ... SELECT whose SELECT is a join, a grouping, an aggregate, an ordering, a \
				 limit or anything but a read of one table",
			);
		}
		let mut insert = (**insert).clone();
		insert.with.clone_from(&before);
		let subqueries = Subqueries::new(before.as_ref(), catalog, CteMode::HeldWithWrites)?;
		let statement = lower_pgsql_insert_with(&insert, catalog, Some(&subqueries))?;
		let mut planned = subqueries.finish(statement);
		if let Some(source) = insert.query.as_deref() {
			planned.reads.extend(super::write_cte::source_reads(source, catalog)?);
		}
		return Ok(planned);
	}
	if let Statement::Update(update) = statement {
		if let Some(error) = nested(&update.with) {
			return Err(error);
		}
		if update.from.as_ref().is_some_and(|tables| !tables.is_empty()) {
			return refuse("an UPDATE ... FROM");
		}
		let subqueries = Subqueries::new(before.as_ref(), catalog, CteMode::HeldWithWrites)?;
		let statement = lower_pgsql_update_with(update, catalog, Some(&subqueries))?;
		return Ok(subqueries.finish(statement));
	}
	if let Statement::Delete(delete) = statement {
		if let Some(error) = nested(&delete.with) {
			return Err(error);
		}
		if delete.using.as_ref().is_some_and(|tables| !tables.is_empty()) {
			return refuse("a DELETE ... USING");
		}
		let subqueries = Subqueries::new(before.as_ref(), catalog, CteMode::HeldWithWrites)?;
		let statement = lower_pgsql_delete_with(delete, catalog, Some(&subqueries))?;
		return Ok(subqueries.finish(statement));
	}
	Err(PlanError::UnsupportedStatement(
		"Only SELECT, INSERT, UPDATE and DELETE statements are supported inside CTE definitions"
			.into(),
	))
}

fn lower_pgsql_delete_with<'a>(
	delete: &surrealdb_pgsql::ast::stmt::DeleteStmt,
	catalog: &'a dyn BinderCatalog,
	subqueries: Option<&'a Subqueries<'a>>,
) -> Result<Expr, PlanError> {
	let (schema, table_name) =
		crate::namespace::resolve_pgsql_table_name(&delete.relation.parts, Some(catalog))?;
	let mut scope = pgsql_scope(&delete.relation, schema, &table_name, catalog);
	scope.subqueries = subqueries;
	let what = vec![Expr::Table(TableName::from(table_name))];

	if delete.using.as_ref().is_some_and(|tables| !tables.is_empty()) {
		return Err(PlanError::UnsupportedStatement(
			"DELETE USING requires join-based write lowering".into(),
		));
	}

	let scope = join::named_by_alias(scope, delete.alias.as_deref());
	let cond = match &delete.where_clause {
		Some(w) => Some(Cond(lower_pgsql_predicate(w, Some(&scope))?)),
		None => None,
	};

	let deleted = scope.over_deleted_row();
	let output = match delete.returning.as_deref() {
		Some(targets) => lower_pgsql_returning(targets, &deleted)?,
		None => IdScope::count_only(),
	};

	Ok(Expr::Delete(Box::new(DeleteStatement {
		what,
		cond,
		output: Some(output),
		..Default::default()
	})))
}

/// Lower a PostgreSQL `TruncateStmt` into a SurrealDB `Expr::Delete`.
pub fn lower_pgsql_truncate(
	truncate: &surrealdb_pgsql::ast::stmt::TruncateStmt,
) -> Result<Expr, PlanError> {
	lower_pgsql_truncate_with(truncate, &crate::catalog::EmptyCatalog)
}

/// Lower a PostgreSQL `TruncateStmt` against `catalog` into a SurrealDB `Expr::Delete`.
pub fn lower_pgsql_truncate_with(
	truncate: &surrealdb_pgsql::ast::stmt::TruncateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	let mut what = Vec::with_capacity(truncate.tables.len());
	for table in &truncate.tables {
		let (_, table_name) =
			crate::namespace::resolve_pgsql_table_name(&table.parts, Some(catalog))?;
		what.push(Expr::Table(TableName::from(table_name)));
	}
	Ok(Expr::Delete(Box::new(DeleteStatement {
		what,
		cond: None,
		output: None,
		..Default::default()
	})))
}

// ============================================================================
// MySQL Expression Lowering
// ============================================================================

/// Lower a MySQL AST expression into a SurrealDB `Expr`.
pub fn lower_mysql_expr(expr: &surrealdb_mysql::ast::expr::Expr) -> Result<Expr, PlanError> {
	lower_mysql_expr_in(expr, None)
}

/// Lower an expression of the query of a view over `table`, which is also read as `alias`: a column
/// qualified by either name is a field of the row, and `id` is the key of its record id.
pub(crate) fn lower_mysql_view_expr(
	expr: &surrealdb_mysql::ast::expr::Expr,
	table: &str,
	qualified: Option<&str>,
	alias: Option<&str>,
) -> Result<Expr, PlanError> {
	let qualifiers: Vec<&str> = std::iter::once(table).chain(qualified).chain(alias).collect();
	let scope = IdScope::new(table, None, &qualifiers, true, &crate::catalog::EmptyCatalog);
	lower_mysql_stored_in(expr, Some(&scope))
}

/// The date moved by an interval, lowered as `date_add(date, amount, 'UNIT')` or
/// `date_sub(date, amount, 'UNIT')` is.
fn lower_mysql_date_arithmetic(
	date: &surrealdb_mysql::ast::expr::Expr,
	amount: &surrealdb_mysql::ast::expr::Expr,
	unit: &str,
	subtract: bool,
	scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	let name = if subtract {
		"date_sub"
	} else {
		"date_add"
	};
	let args = [
		lower_mysql_expr_in(date, scope)?,
		lower_mysql_expr_in(amount, scope)?,
		Expr::Literal(Literal::String(Strand::from(unit.to_ascii_uppercase()))),
	];
	crate::lower::write_function::lower_scalar_call(SqlDialect::MySql, name, &args)
}

/// Lower a MySQL AST expression into a SurrealDB `Expr`, reading the `id` column of the
/// statement's target table (`scope`) as the key of the record id, and a link column of it as the
/// key of its link.
fn lower_mysql_expr_in(
	expr: &surrealdb_mysql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	lower_mysql_expr_as(expr, scope, false)
}

/// Lower a MySQL AST expression that stands alone (an assigned value, an item of a projection, the
/// operand of `IS NULL`, an operand handed to `type::record`): as [`lower_mysql_expr_in`], except
/// that a link column of the target table is the link itself.
fn lower_mysql_stored_in(
	expr: &surrealdb_mysql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
) -> Result<Expr, PlanError> {
	lower_mysql_expr_as(expr, scope, true)
}

/// Lower a MySQL AST expression. `stored` says that it stands alone, which only a column reference
/// reads; every operand of a larger expression is lowered as [`lower_mysql_expr_in`] does.
fn lower_mysql_expr_as(
	expr: &surrealdb_mysql::ast::expr::Expr,
	scope: Option<&IdScope<'_>>,
	stored: bool,
) -> Result<Expr, PlanError> {
	match expr {
		surrealdb_mysql::ast::expr::Expr::Literal(lit, _) => match lit {
			surrealdb_mysql::ast::literal::Literal::Integer(i) => {
				Ok(Expr::Literal(Literal::Integer(*i)))
			}
			surrealdb_mysql::ast::literal::Literal::Unsigned(u) => {
				Ok(Expr::Literal(Literal::U64(*u)))
			}
			surrealdb_mysql::ast::literal::Literal::Float(f) => {
				Ok(Expr::Literal(Literal::Float(*f)))
			}
			surrealdb_mysql::ast::literal::Literal::Decimal(text) => numeric_literal(text),
			surrealdb_mysql::ast::literal::Literal::String(s) => {
				Ok(Expr::Literal(Literal::String(Strand::from(s.as_str()))))
			}
			surrealdb_mysql::ast::literal::Literal::IntroducedString {
				value,
				..
			} => Ok(Expr::Literal(Literal::String(Strand::from(value.as_str())))),
			surrealdb_mysql::ast::literal::Literal::Boolean(b) => {
				Ok(Expr::Literal(Literal::Bool(*b)))
			}
			surrealdb_mysql::ast::literal::Literal::Null => Ok(Expr::Literal(Literal::Null)),
			surrealdb_mysql::ast::literal::Literal::HexString(bytes)
			| surrealdb_mysql::ast::literal::Literal::IntroducedHexString {
				value: bytes,
				..
			}
			| surrealdb_mysql::ast::literal::Literal::BitString(bytes) => Ok(Expr::Literal(
				Literal::String(Strand::from(String::from_utf8_lossy(bytes).as_ref())),
			)),
		},

		surrealdb_mysql::ast::expr::Expr::ColumnRef(col) => {
			if col.fields.len() == 1 && col.fields[0].eq_ignore_ascii_case("DEFAULT") {
				return Ok(Expr::Literal(Literal::None));
			}
			if let Some(lowered) = scope.and_then(|scope| scope.column(&col.fields, stored)) {
				return Ok(lowered);
			}
			let parts: Vec<Part> =
				col.fields.iter().map(|f| Part::Field(Strand::from(f.as_str()))).collect();
			Ok(Expr::Idiom(Idiom(parts)))
		}

		surrealdb_mysql::ast::expr::Expr::Param(idx, _) => {
			Ok(Expr::Param(Param::from(surrealdb_types::positional_param_name(*idx))))
		}

		surrealdb_mysql::ast::expr::Expr::UserVar(name, _) => {
			Ok(Expr::Param(Param::from(name.clone())))
		}

		surrealdb_mysql::ast::expr::Expr::UnaryOp {
			op,
			expr,
			..
		} => {
			let inner = lower_mysql_expr_in(expr, scope)?;
			let prefix_op = match op {
				surrealdb_mysql::ast::operator::UnaryOperator::Plus => PrefixOperator::Positive,
				surrealdb_mysql::ast::operator::UnaryOperator::Minus => PrefixOperator::Negate,
				surrealdb_mysql::ast::operator::UnaryOperator::Not => PrefixOperator::Not,
				surrealdb_mysql::ast::operator::UnaryOperator::BitNot
				| surrealdb_mysql::ast::operator::UnaryOperator::Binary => {
					return Err(PlanError::UnsupportedExpression(format!("Unary operator {op:?}")));
				}
			};
			Ok(Expr::Prefix {
				op: prefix_op,
				expr: Box::new(inner),
			})
		}

		surrealdb_mysql::ast::expr::Expr::BinaryOp {
			left,
			op,
			right,
			..
		} => {
			if let Some((date, amount, unit, subtract)) =
				crate::binder::mysql::interval_arithmetic(left, *op, right)
			{
				return lower_mysql_date_arithmetic(date, amount, unit, subtract, scope);
			}
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(comparison) = mysql_link_comparison(left, *op, right, scope)?
			{
				return Ok(comparison);
			}
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(comparison) = mysql_id_comparison(left, *op, right, scope)?
			{
				return Ok(comparison);
			}
			let l = lower_mysql_expr_in(left, scope)?;
			let r = lower_mysql_expr_in(right, scope)?;
			if matches!(op, surrealdb_mysql::ast::operator::BinaryOperator::Like) {
				let literal_pat = if let surrealdb_mysql::ast::expr::Expr::Literal(
					surrealdb_mysql::ast::literal::Literal::String(pat),
					_,
				) = &**right
				{
					Some(pat.as_str())
				} else {
					None
				};
				return lower_write_like(l, r, literal_pat, true, false);
			}
			let bin_op = match op {
				surrealdb_mysql::ast::operator::BinaryOperator::Add => BinaryOperator::Add,
				surrealdb_mysql::ast::operator::BinaryOperator::Sub => BinaryOperator::Subtract,
				surrealdb_mysql::ast::operator::BinaryOperator::Mul => BinaryOperator::Multiply,
				surrealdb_mysql::ast::operator::BinaryOperator::Div => BinaryOperator::Divide,
				surrealdb_mysql::ast::operator::BinaryOperator::Mod => BinaryOperator::Remainder,
				surrealdb_mysql::ast::operator::BinaryOperator::Equal => BinaryOperator::Equal,
				surrealdb_mysql::ast::operator::BinaryOperator::NotEqual => {
					BinaryOperator::NotEqual
				}
				surrealdb_mysql::ast::operator::BinaryOperator::Less => BinaryOperator::LessThan,
				surrealdb_mysql::ast::operator::BinaryOperator::LessEqual => {
					BinaryOperator::LessThanEqual
				}
				surrealdb_mysql::ast::operator::BinaryOperator::Greater => BinaryOperator::MoreThan,
				surrealdb_mysql::ast::operator::BinaryOperator::GreaterEqual => {
					BinaryOperator::MoreThanEqual
				}
				surrealdb_mysql::ast::operator::BinaryOperator::And => BinaryOperator::And,
				surrealdb_mysql::ast::operator::BinaryOperator::Or => BinaryOperator::Or,
				surrealdb_mysql::ast::operator::BinaryOperator::Like => unreachable!(),
				surrealdb_mysql::ast::operator::BinaryOperator::Concat
				| surrealdb_mysql::ast::operator::BinaryOperator::NullSafeEqual
				| surrealdb_mysql::ast::operator::BinaryOperator::IntDiv
				| surrealdb_mysql::ast::operator::BinaryOperator::Regexp
				| surrealdb_mysql::ast::operator::BinaryOperator::Rlike
				| surrealdb_mysql::ast::operator::BinaryOperator::BitAnd
				| surrealdb_mysql::ast::operator::BinaryOperator::BitOr
				| surrealdb_mysql::ast::operator::BinaryOperator::BitXor
				| surrealdb_mysql::ast::operator::BinaryOperator::ShiftLeft
				| surrealdb_mysql::ast::operator::BinaryOperator::ShiftRight
				| surrealdb_mysql::ast::operator::BinaryOperator::Xor
				| surrealdb_mysql::ast::operator::BinaryOperator::Assign => {
					return Err(PlanError::UnsupportedExpression(format!(
						"Binary operator {op:?}"
					)));
				}
			};
			if is_comparison(&bin_op) {
				let (lt, rt) =
					(mysql_temporal_column(left, scope), mysql_temporal_column(right, scope));
				let instant = mysql_is_instant(left) || mysql_is_instant(right);
				if instant || lt.is_temporal() || rt.is_temporal() {
					return Ok(temporal_comparison(
						(l, lt),
						bin_op,
						(r, rt),
						instant,
						SqlDialect::MySql,
					));
				}
				let r_coerced = mysql_write_bool_numeric_peer(scope, left, &l, right, r);
				let l_coerced = mysql_write_bool_numeric_peer(scope, right, &r_coerced, left, l);
				let may_be_null_operand = |e: &surrealdb_mysql::ast::expr::Expr| {
					matches!(
						e,
						surrealdb_mysql::ast::expr::Expr::Literal(
							surrealdb_mysql::ast::literal::Literal::Null,
							_,
						) | surrealdb_mysql::ast::expr::Expr::Param(_, _)
					)
				};
				if may_be_null_operand(left) || may_be_null_operand(right) {
					return Ok(sql_null::binary(l_coerced, bin_op, r_coerced));
				}
				return Ok(Expr::Binary {
					left: Box::new(l_coerced),
					op: bin_op,
					right: Box::new(r_coerced),
				});
			}
			Ok(Expr::Binary {
				left: Box::new(l),
				op: bin_op,
				right: Box::new(r),
			})
		}

		surrealdb_mysql::ast::expr::Expr::FunctionCall {
			name,
			args,
			..
		} => {
			// Check for VALUES(col) in ON DUPLICATE KEY UPDATE
			if name.eq_ignore_ascii_case("VALUES")
				&& args.len() == 1
				&& let [surrealdb_mysql::ast::expr::Expr::ColumnRef(col)] = &args[..]
			{
				let col_name = col.fields.last().map(String::as_str).unwrap_or("");
				let field_name =
					scope.map_or_else(|| col_name.to_owned(), |s| s.stored_column(col_name));
				let var_name = scope.map_or("input", |s| s.excluded);
				return Ok(Expr::Idiom(Idiom(vec![
					Part::Start(Expr::Param(Param::from(var_name.to_string()))),
					Part::Field(Strand::from(field_name)),
				])));
			}

			let fn_name = name.to_ascii_lowercase();
			if let (
				"date_add" | "date_sub" | "adddate" | "subdate",
				[
					date,
					surrealdb_mysql::ast::expr::Expr::Interval {
						expr: amount,
						unit,
						..
					},
				],
			) = (fn_name.as_str(), args.as_slice())
			{
				let subtract = matches!(fn_name.as_str(), "date_sub" | "subdate");
				return lower_mysql_date_arithmetic(date, amount, unit, subtract, scope);
			}
			let func_def = FunctionRegistry::lookup(&fn_name, SqlDialect::MySql)
				.ok_or_else(|| FunctionRegistry::unregistered(&fn_name, SqlDialect::MySql))?;
			let mapped = func_def.internal_name.unwrap_or(func_def.name);
			let mut lowered_args = Vec::with_capacity(args.len());
			for a in args {
				lowered_args.push(lower_mysql_expr_in(a, scope)?);
			}
			lower_write_function(SqlDialect::MySql, func_def, &fn_name, mapped, lowered_args)
		}

		surrealdb_mysql::ast::expr::Expr::Cast {
			expr,
			target_type,
			..
		} => {
			let kind = crate::lower::expr::cast_kind(target_type, SqlDialect::MySql);
			let value = datetime_text_literal(&kind, lower_mysql_expr_in(expr, scope)?);
			if matches!(kind, surrealdb_expr::expr::Kind::Any) {
				Ok(value)
			} else {
				Ok(sql_null::unary(PrefixOperator::Cast(kind), value))
			}
		}

		surrealdb_mysql::ast::expr::Expr::IsNull {
			expr,
			negated,
			..
		} => {
			let inner = lower_mysql_stored_in(expr, scope)?;
			Ok(sql_null::is_null(inner, *negated))
		}

		surrealdb_mysql::ast::expr::Expr::Between {
			expr,
			low,
			high,
			negated,
			..
		} => {
			let val = lower_mysql_expr_in(expr, scope)?;
			let l = lower_mysql_expr_in(low, scope)?;
			let h = lower_mysql_expr_in(high, scope)?;
			Ok(sql_null::between(val, l, h, *negated))
		}

		surrealdb_mysql::ast::expr::Expr::InList {
			expr,
			list,
			negated,
			..
		} => {
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(membership) = mysql_id_membership(expr, list, *negated, scope)?
			{
				return Ok(membership);
			}
			if let Some(scope) = scope.filter(|scope| !scope.deleted_row)
				&& let Some(membership) = mysql_link_membership(expr, list, *negated, scope)?
			{
				return Ok(membership);
			}
			let target = lower_mysql_expr_in(expr, scope)?;
			let mut items = Vec::with_capacity(list.len());
			for item in list {
				items.push(lower_mysql_expr_in(item, scope)?);
			}
			let array_expr = Expr::Literal(Literal::Array(items));
			let op = if *negated {
				BinaryOperator::NotInside
			} else {
				BinaryOperator::Inside
			};
			Ok(Expr::Binary {
				left: Box::new(target),
				op,
				right: Box::new(array_expr),
			})
		}

		surrealdb_mysql::ast::expr::Expr::Case {
			branches,
			else_expr,
			..
		} => {
			let mut exprs = Vec::with_capacity(branches.len());
			for b in branches {
				let cond = lower_mysql_expr_in(&b.when, scope)?;
				let then = lower_mysql_expr_in(&b.then, scope)?;
				exprs.push((cond, then));
			}
			let close = match else_expr {
				Some(e) => Some(lower_mysql_expr_in(e, scope)?),
				None => None,
			};
			Ok(Expr::IfElse(Box::new(IfelseStatement {
				exprs,
				close,
			})))
		}

		surrealdb_mysql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Exists {
			..
		} => match scope.and_then(|scope| scope.subqueries) {
			Some(subqueries) => subqueries.bind_mysql(expr),
			None => Err(PlanError::UnsupportedStatement(SUBQUERY_WITHOUT_PLAN.into())),
		},

		surrealdb_mysql::ast::expr::Expr::InSubquery {
			expr: value,
			subquery,
			negated,
			..
		} => {
			let Some(subqueries) = scope.and_then(|scope| scope.subqueries) else {
				return Err(PlanError::UnsupportedStatement(SUBQUERY_WITHOUT_PLAN.into()));
			};
			let values = subqueries.bind_mysql_in_subquery(subquery)?;
			Ok(sql_null::membership_of(lower_mysql_expr_in(value, scope)?, values, *negated))
		}

		other @ (surrealdb_mysql::ast::expr::Expr::SystemVar {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsTruthValue {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Interval {
			..
		}) => Err(PlanError::UnsupportedExpression(format!("{other:?}"))),
		surrealdb_mysql::ast::expr::Expr::MatchAgainst {
			..
		} => Err(PlanError::UnsupportedExpression(
			"MATCH ... AGAINST is only supported in a SELECT".to_owned(),
		)),
	}
}

/// The key a MySQL expression names, when it is an integer or string literal or a parameter.
fn mysql_key_operand(expr: &surrealdb_mysql::ast::expr::Expr) -> Option<WriteKey> {
	match expr {
		surrealdb_mysql::ast::expr::Expr::Literal(
			surrealdb_mysql::ast::literal::Literal::Integer(i),
			_,
		) => Some(WriteKey::Int(*i)),
		surrealdb_mysql::ast::expr::Expr::Literal(
			surrealdb_mysql::ast::literal::Literal::String(s),
			_,
		) if !s.is_empty() => Some(WriteKey::Str(s.clone())),
		surrealdb_mysql::ast::expr::Expr::Param(idx, _) => {
			Some(WriteKey::Param(surrealdb_types::positional_param_name(*idx)))
		}
		surrealdb_mysql::ast::expr::Expr::Literal(..)
		| surrealdb_mysql::ast::expr::Expr::ColumnRef(_)
		| surrealdb_mysql::ast::expr::Expr::UserVar(..)
		| surrealdb_mysql::ast::expr::Expr::SystemVar {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::UnaryOp {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::BinaryOp {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::FunctionCall {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Cast {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Case {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::InList {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::InSubquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Between {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsNull {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsTruthValue {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Exists {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Interval {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::MatchAgainst {
			..
		} => None,
	}
}

fn mysql_is_id(expr: &surrealdb_mysql::ast::expr::Expr, scope: &IdScope<'_>) -> bool {
	matches!(expr, surrealdb_mysql::ast::expr::Expr::ColumnRef(col) if scope.reads_key(&col.fields))
}

/// The record of the table that a MySQL expression compared with an `id` names: by a key (an
/// integer or string literal or a parameter) or by the value of a column or an expression. `None`
/// when it is neither: a literal that is no key, or an `id` itself.
fn mysql_id_operand(
	expr: &surrealdb_mysql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> Result<Option<WriteKey>, PlanError> {
	if let Some(key) = mysql_key_operand(expr) {
		return Ok(Some(typed_key(scope, key)));
	}
	if matches!(expr, surrealdb_mysql::ast::expr::Expr::Literal(..)) || mysql_is_id(expr, scope) {
		return Ok(None);
	}
	Ok(Some(WriteKey::Value(lower_mysql_stored_in(expr, Some(scope))?)))
}

/// Equality or inequality of the target id with a key or link, as a comparison with the record
/// the operand names. The caller adds SQL NULL handling except in a positive lookup conjunct.
fn mysql_id_comparison(
	left: &surrealdb_mysql::ast::expr::Expr,
	op: surrealdb_mysql::ast::operator::BinaryOperator,
	right: &surrealdb_mysql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let bin_op = match op {
		surrealdb_mysql::ast::operator::BinaryOperator::Equal => BinaryOperator::Equal,
		surrealdb_mysql::ast::operator::BinaryOperator::NotEqual => BinaryOperator::NotEqual,
		surrealdb_mysql::ast::operator::BinaryOperator::Add
		| surrealdb_mysql::ast::operator::BinaryOperator::Sub
		| surrealdb_mysql::ast::operator::BinaryOperator::Mul
		| surrealdb_mysql::ast::operator::BinaryOperator::Div
		| surrealdb_mysql::ast::operator::BinaryOperator::IntDiv
		| surrealdb_mysql::ast::operator::BinaryOperator::Mod
		| surrealdb_mysql::ast::operator::BinaryOperator::BitAnd
		| surrealdb_mysql::ast::operator::BinaryOperator::BitOr
		| surrealdb_mysql::ast::operator::BinaryOperator::BitXor
		| surrealdb_mysql::ast::operator::BinaryOperator::ShiftLeft
		| surrealdb_mysql::ast::operator::BinaryOperator::ShiftRight
		| surrealdb_mysql::ast::operator::BinaryOperator::NullSafeEqual
		| surrealdb_mysql::ast::operator::BinaryOperator::Less
		| surrealdb_mysql::ast::operator::BinaryOperator::LessEqual
		| surrealdb_mysql::ast::operator::BinaryOperator::Greater
		| surrealdb_mysql::ast::operator::BinaryOperator::GreaterEqual
		| surrealdb_mysql::ast::operator::BinaryOperator::Like
		| surrealdb_mysql::ast::operator::BinaryOperator::Regexp
		| surrealdb_mysql::ast::operator::BinaryOperator::Rlike
		| surrealdb_mysql::ast::operator::BinaryOperator::And
		| surrealdb_mysql::ast::operator::BinaryOperator::Or
		| surrealdb_mysql::ast::operator::BinaryOperator::Xor
		| surrealdb_mysql::ast::operator::BinaryOperator::Concat
		| surrealdb_mysql::ast::operator::BinaryOperator::Assign => return Ok(None),
	};
	let other = match (mysql_is_id(left, scope), mysql_is_id(right, scope)) {
		(true, false) => right,
		(false, true) => left,
		_ => return Ok(None),
	};
	Ok(match mysql_id_operand(other, scope)? {
		Some(key @ WriteKey::Value(_)) => Some(id_compare(&scope.table, &key, bin_op)),
		Some(key) if bin_op == BinaryOperator::Equal => {
			Some(id_compare(&scope.table, &key, bin_op))
		}
		_ => None,
	})
}

/// IN or NOT IN over the target id as membership of the records the operands name. The caller
/// retains the raw form only for a positive lookup conjunct and otherwise adds SQL NULL handling.
fn mysql_id_membership(
	expr: &surrealdb_mysql::ast::expr::Expr,
	list: &[surrealdb_mysql::ast::expr::Expr],
	negated: bool,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	if !mysql_is_id(expr, scope) || list.is_empty() {
		return Ok(None);
	}
	let mut keys = Vec::with_capacity(list.len());
	for member in list {
		let Some(key) = mysql_id_operand(member, scope)? else {
			return Ok(None);
		};
		keys.push(key);
	}
	if negated && !keys.iter().any(|key| matches!(key, WriteKey::Value(_))) {
		return Ok(None);
	}
	Ok(Some(id_in(&scope.table, &keys, negated)))
}

/// The fields of the column reference `expr`, when it is one.
fn mysql_column_fields(expr: &surrealdb_mysql::ast::expr::Expr) -> Option<&[String]> {
	match expr {
		surrealdb_mysql::ast::expr::Expr::ColumnRef(col) => Some(&col.fields),
		surrealdb_mysql::ast::expr::Expr::Literal(..)
		| surrealdb_mysql::ast::expr::Expr::UserVar(..)
		| surrealdb_mysql::ast::expr::Expr::SystemVar {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Param(..)
		| surrealdb_mysql::ast::expr::Expr::UnaryOp {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::BinaryOp {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::FunctionCall {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Cast {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Case {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::InList {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::InSubquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Between {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsNull {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsTruthValue {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Exists {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Interval {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::MatchAgainst {
			..
		} => None,
	}
}

/// Coerce boolean/numeric comparison peers in MySQL write `WHERE` predicates so `tinyint_col =
/// true`, `tinyint_col = ?` (bound as bool), and `bool_col = 1` compare as MySQL does.
fn mysql_write_bool_numeric_peer(
	scope: Option<&IdScope<'_>>,
	subject_ast: &surrealdb_mysql::ast::expr::Expr,
	subject: &Expr,
	peer_ast: &surrealdb_mysql::ast::expr::Expr,
	peer: Expr,
) -> Expr {
	let subject_is_declared_bool = scope.is_some_and(|s| {
		mysql_column_fields(subject_ast)
			.and_then(|fields| fields.split_last())
			.filter(|(_, prefix)| prefix.is_empty() || s.is_qualifier(&prefix.join(".")))
			.is_some_and(|(col, _)| s.write_type(&s.declared_column(col)) == crate::SqlType::Bool)
	});
	let is_num = |e: Expr| call("type::is_number", vec![e]);
	let is_bool = |e: Expr| call("type::is_bool", vec![e]);
	let bool_to_int = |e: Expr| {
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(e, Expr::Literal(Literal::Integer(1)))],
			close: Some(Expr::Literal(Literal::Integer(0))),
		}))
	};
	let num_to_bool = |e: Expr| Expr::Binary {
		left: Box::new(e),
		op: BinaryOperator::NotEqual,
		right: Box::new(Expr::Literal(Literal::Integer(0))),
	};
	match peer_ast {
		surrealdb_mysql::ast::expr::Expr::Literal(
			surrealdb_mysql::ast::literal::Literal::Boolean(b),
			_,
		) => Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(is_num(subject.clone()), Expr::Literal(Literal::Integer(i64::from(*b))))],
			close: Some(peer),
		})),
		surrealdb_mysql::ast::expr::Expr::Literal(
			surrealdb_mysql::ast::literal::Literal::Integer(n),
			_,
		) if (*n == 0 || *n == 1) && subject_is_declared_bool => Expr::Literal(Literal::Bool(*n != 0)),
		surrealdb_mysql::ast::expr::Expr::Literal(
			surrealdb_mysql::ast::literal::Literal::Unsigned(n),
			_,
		) if *n <= 1 && subject_is_declared_bool => Expr::Literal(Literal::Bool(*n != 0)),
		surrealdb_mysql::ast::expr::Expr::Param(_, _) => Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![
				(
					Expr::Binary {
						left: Box::new(is_num(subject.clone())),
						op: BinaryOperator::And,
						right: Box::new(is_bool(peer.clone())),
					},
					bool_to_int(peer.clone()),
				),
				(
					Expr::Binary {
						left: Box::new(is_bool(subject.clone())),
						op: BinaryOperator::And,
						right: Box::new(is_num(peer.clone())),
					},
					num_to_bool(peer.clone()),
				),
			],
			close: Some(peer),
		})),
		surrealdb_mysql::ast::expr::Expr::Literal(..)
		| surrealdb_mysql::ast::expr::Expr::ColumnRef(_)
		| surrealdb_mysql::ast::expr::Expr::UserVar(..)
		| surrealdb_mysql::ast::expr::Expr::SystemVar {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::UnaryOp {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::BinaryOp {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::FunctionCall {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Cast {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Case {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::InList {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::InSubquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Quantified {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Between {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsNull {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::IsTruthValue {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Exists {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Subquery {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Collate {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::Interval {
			..
		}
		| surrealdb_mysql::ast::expr::Expr::MatchAgainst {
			..
		} => peer,
	}
}

/// `<link column> = <value>` or `<value> = <link column>` (and `<>`) as a comparison of the stored
/// link with the record the value names. `None` when neither side is a link column of the target
/// table, and for any other operator.
fn mysql_link_comparison(
	left: &surrealdb_mysql::ast::expr::Expr,
	op: surrealdb_mysql::ast::operator::BinaryOperator,
	right: &surrealdb_mysql::ast::expr::Expr,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let bin_op = match op {
		surrealdb_mysql::ast::operator::BinaryOperator::Equal => BinaryOperator::Equal,
		surrealdb_mysql::ast::operator::BinaryOperator::NotEqual => BinaryOperator::NotEqual,
		surrealdb_mysql::ast::operator::BinaryOperator::Add
		| surrealdb_mysql::ast::operator::BinaryOperator::Sub
		| surrealdb_mysql::ast::operator::BinaryOperator::Mul
		| surrealdb_mysql::ast::operator::BinaryOperator::Div
		| surrealdb_mysql::ast::operator::BinaryOperator::IntDiv
		| surrealdb_mysql::ast::operator::BinaryOperator::Mod
		| surrealdb_mysql::ast::operator::BinaryOperator::BitAnd
		| surrealdb_mysql::ast::operator::BinaryOperator::BitOr
		| surrealdb_mysql::ast::operator::BinaryOperator::BitXor
		| surrealdb_mysql::ast::operator::BinaryOperator::ShiftLeft
		| surrealdb_mysql::ast::operator::BinaryOperator::ShiftRight
		| surrealdb_mysql::ast::operator::BinaryOperator::NullSafeEqual
		| surrealdb_mysql::ast::operator::BinaryOperator::Less
		| surrealdb_mysql::ast::operator::BinaryOperator::LessEqual
		| surrealdb_mysql::ast::operator::BinaryOperator::Greater
		| surrealdb_mysql::ast::operator::BinaryOperator::GreaterEqual
		| surrealdb_mysql::ast::operator::BinaryOperator::Like
		| surrealdb_mysql::ast::operator::BinaryOperator::Regexp
		| surrealdb_mysql::ast::operator::BinaryOperator::Rlike
		| surrealdb_mysql::ast::operator::BinaryOperator::And
		| surrealdb_mysql::ast::operator::BinaryOperator::Or
		| surrealdb_mysql::ast::operator::BinaryOperator::Xor
		| surrealdb_mysql::ast::operator::BinaryOperator::Concat
		| surrealdb_mysql::ast::operator::BinaryOperator::Assign => return Ok(None),
	};
	let (column, table, other) = if let Some((column, table)) =
		mysql_column_fields(left).and_then(|fields| scope.link_of(fields))
	{
		(column, table, right)
	} else if let Some((column, table)) =
		mysql_column_fields(right).and_then(|fields| scope.link_of(fields))
	{
		(column, table, left)
	} else {
		return Ok(None);
	};
	let lowered = lower_mysql_stored_in(other, Some(scope))?;
	let record = link_comparand(scope, &table, lowered, mysql_column_fields(other));
	Ok(Some(link_compare(column, bin_op, record)))
}

/// `<link column> IN (<values>)` as a membership of the records the values name, and `NOT IN`.
fn mysql_link_membership(
	expr: &surrealdb_mysql::ast::expr::Expr,
	list: &[surrealdb_mysql::ast::expr::Expr],
	negated: bool,
	scope: &IdScope<'_>,
) -> Result<Option<Expr>, PlanError> {
	let Some((column, table)) = mysql_column_fields(expr).and_then(|fields| scope.link_of(fields))
	else {
		return Ok(None);
	};
	if list.is_empty() {
		return Ok(None);
	}
	let mut records = Vec::with_capacity(list.len());
	for member in list {
		let lowered = lower_mysql_stored_in(member, Some(scope))?;
		records.push(link_comparand(scope, &table, lowered, mysql_column_fields(member)));
	}
	Ok(Some(link_in(column, records, negated)))
}

/// The scope of the `id` column and the link columns of the table `name` resolves to in `schema`,
/// read as `alias` when it has one.
fn mysql_name_scope<'a>(
	name: &surrealdb_mysql::ast::stmt::QualifiedName,
	schema: Option<String>,
	table_name: &str,
	alias: Option<&str>,
	catalog: &'a dyn BinderCatalog,
) -> IdScope<'a> {
	let mut qualifiers = vec![table_name.to_string(), name.parts.join(".")];
	if let Some(last) = name.parts.last() {
		qualifiers.push(last.clone());
	}
	if let Some(alias) = alias {
		qualifiers.push(alias.to_string());
	}
	let qualifiers: Vec<&str> = qualifiers.iter().map(String::as_str).collect();
	IdScope::new(table_name, schema, &qualifiers, true, catalog)
}

/// Lower the `SELECT` that is the source of `INSERT` or `REPLACE`. `into` is the target of the
/// statement and its columns: the item at a position of the projection is written to the column at
/// that position (see [`wrap_positional_links`]).
fn lower_mysql_select_stmt(
	select: &surrealdb_mysql::ast::stmt::SelectStmt,
	catalog: &dyn BinderCatalog,
	into: Option<(&IdScope<'_>, &[String])>,
) -> Result<SelectStatement, PlanError> {
	if select.with.is_some()
		|| select.distinct
		|| !select.group_by.is_empty()
		|| select.having.is_some()
		|| !select.window.is_empty()
		|| !select.order_by.is_empty()
		|| select.limit.is_some()
		|| select.set_op.is_some()
		|| select.group.is_some()
	{
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT with complex SELECT clauses is not supported".into(),
		));
	}

	// The `SELECT` of the engine this lowers to evaluates an item once for each row it reads, so an
	// aggregate or a window function would answer a value for each row where MySQL answers one
	// for the rows of the query.
	if crate::binder::mysql::bind_select(select, catalog, &DialectPolicy::mysql(), None).is_ok_and(
		|bound| {
			bound.targets.iter().any(|t| t.expr.contains_aggregate() || t.expr.contains_window())
		},
	) {
		return Err(PlanError::UnsupportedStatement(
			"INSERT ... SELECT with an aggregate or window function in the SELECT".into(),
		));
	}

	let (what, scope) = match &select.from {
		None => (Vec::new(), None),
		Some(surrealdb_mysql::ast::stmt::TableRef::Table {
			name,
			alias,
			..
		}) => {
			let (schema, t_name) =
				crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
			let scope = mysql_name_scope(name, schema, &t_name, alias.as_deref(), catalog);
			(vec![Expr::Table(TableName::from(t_name))], Some(scope))
		}
		Some(
			surrealdb_mysql::ast::stmt::TableRef::Join {
				..
			}
			| surrealdb_mysql::ast::stmt::TableRef::Subquery {
				..
			},
		) => {
			return Err(PlanError::UnsupportedStatement(
				"INSERT ... SELECT over a join or subquery is not supported".into(),
			));
		}
	};

	let mut f_vec = Vec::with_capacity(select.projection.len());
	for item in &select.projection {
		match item {
			surrealdb_mysql::ast::stmt::SelectItem::Wildcard(_)
			| surrealdb_mysql::ast::stmt::SelectItem::QualifiedWildcard(..) => {
				f_vec.push(Field::All);
			}
			surrealdb_mysql::ast::stmt::SelectItem::Expr {
				expr,
				alias,
				..
			} => {
				let lowered = lower_mysql_stored_in(expr, scope.as_ref())?;
				let a = match alias {
					Some(s) => Some(Idiom::field(s.clone())),
					None if scope.as_ref().is_some_and(|scope| mysql_is_id(expr, scope)) => {
						Some(Idiom::field(
							scope
								.as_ref()
								.map_or_else(|| "id".to_owned(), IdScope::key_column_name),
						))
					}
					None => None,
				};
				f_vec.push(Field::Single(Selector {
					expr: lowered,
					alias: a,
				}));
			}
		}
	}
	if let Some(scope) = &scope {
		wildcard_id_as_key(&mut f_vec, &scope.key_column_name());
	}
	let mut fields = Fields::Select(f_vec);
	if let Some((target, columns)) = into {
		let has_wildcard = select.projection.iter().any(|item| {
			matches!(
				item,
				surrealdb_mysql::ast::stmt::SelectItem::Wildcard(_)
					| surrealdb_mysql::ast::stmt::SelectItem::QualifiedWildcard(..)
			)
		});
		if !has_wildcard {
			let target_cols: Vec<String> = if !columns.is_empty() {
				columns.to_vec()
			} else if let Fields::Select(ref items) = fields {
				target.unlisted_columns(items.len()).unwrap_or_default()
			} else {
				Vec::new()
			};
			if let Fields::Select(ref mut items) = fields {
				for (idx, col) in target_cols.iter().enumerate() {
					if let Some(Field::Single(selector)) = items.get_mut(idx) {
						let stored = target.stored_column(col);
						let already_same_field = selector.alias.is_none()
							&& matches!(
								&selector.expr,
								Expr::Idiom(Idiom(parts))
									if matches!(parts.as_slice(), [Part::Field(f)] if f.as_str() == stored)
							);
						if !already_same_field {
							selector.alias = Some(Idiom::field(stored));
						}
					}
				}
			}
			wrap_positional_links(target, &target_cols, has_wildcard, &mut fields);
			append_null_fields(target, &target_cols, &mut fields);
		} else {
			wrap_positional_links(target, columns, has_wildcard, &mut fields);
			append_null_fields(target, columns, &mut fields);
		}
	}

	let cond = match &select.where_clause {
		Some(w) => Some(Cond(lower_mysql_expr_in(w, scope.as_ref())?)),
		None => None,
	};

	Ok(SelectStatement {
		fields,
		omit: Vec::new(),
		only: false,
		what,
		with: None,
		cond,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	})
}

// ============================================================================
// MySQL DML Lowering
// ============================================================================

/// The columns the rows `rows` of a MySQL `INSERT` or `REPLACE` are given to, in order: the
/// columns the statement lists, or, when it lists none, every column of the target table in the
/// order [`BinderCatalog::positional_columns`] gives. A row of a statement that lists none must
/// have a value for each column of the table, as MySQL requires.
///
/// A statement of no values (`INSERT INTO t () VALUES ()`) lists no column. Rows of a table whose
/// declared order the catalog does not give are refused: nothing names the columns they are
/// written to.
fn mysql_value_columns(
	listed: &[String],
	rows: &[Vec<surrealdb_mysql::ast::expr::Expr>],
	scope: &IdScope<'_>,
) -> Result<Vec<String>, PlanError> {
	let width = rows.first().map_or(0, Vec::len);
	if !listed.is_empty() || width == 0 {
		return Ok(listed.to_vec());
	}
	let columns = scope.unlisted_columns(width)?;
	match rows.iter().position(|row| row.len() != columns.len()) {
		Some(index) => Err(mysql_value_count_error(index)),
		None => Ok(columns),
	}
}

/// The error of the row `index` (counted from zero) of an `INSERT` or `REPLACE` that has more
/// values than columns, or fewer than the table has when it lists none.
fn mysql_value_count_error(index: usize) -> PlanError {
	PlanError::Custom(format!("Column count doesn't match value count at row {}", index + 1))
}

/// The one row of values that `select` is when it reads no table and only lists expressions
/// (`SELECT 1, 'a'`): the source of an `INSERT` that writes that row, as `VALUES (1, 'a')` does.
/// `None` for any other `SELECT`, and for one whose items fold or look across rows, which a
/// `SELECT` with no table does not give one row of.
fn mysql_select_as_values(
	select: &surrealdb_mysql::ast::stmt::SelectStmt,
	catalog: &dyn BinderCatalog,
) -> Option<Vec<surrealdb_mysql::ast::expr::Expr>> {
	if select.from.is_some()
		|| select.with.is_some()
		|| select.distinct
		|| select.where_clause.is_some()
		|| !select.group_by.is_empty()
		|| select.having.is_some()
		|| !select.window.is_empty()
		|| !select.order_by.is_empty()
		|| select.limit.is_some()
		|| select.set_op.is_some()
		|| select.group.is_some()
	{
		return None;
	}
	let row: Vec<_> = select
		.projection
		.iter()
		.map(|item| match item {
			surrealdb_mysql::ast::stmt::SelectItem::Expr {
				expr,
				..
			} => Some(expr.clone()),
			surrealdb_mysql::ast::stmt::SelectItem::Wildcard(_)
			| surrealdb_mysql::ast::stmt::SelectItem::QualifiedWildcard(..) => None,
		})
		.collect::<Option<_>>()?;
	(!row.is_empty() && !insert_select_mysql::selects_over_rows(select, catalog)).then_some(row)
}

/// Substitute references to earlier columns of the same MySQL `INSERT ... VALUES (...)` row
/// (e.g. `INSERT INTO t (name, upper_name) VALUES ('John', UPPER(name))`) with the expressions
/// assigned to those columns.
fn substitute_mysql_insert_refs(
	expr: &surrealdb_mysql::ast::expr::Expr,
	table: &str,
	prior: &[(String, surrealdb_mysql::ast::expr::Expr)],
) -> surrealdb_mysql::ast::expr::Expr {
	use surrealdb_mysql::ast::expr::Expr as MyExpr;
	if prior.is_empty() {
		return expr.clone();
	}
	fn lookup<'a>(
		col: &surrealdb_mysql::ast::expr::ColumnRef,
		table: &str,
		prior: &'a [(String, MyExpr)],
	) -> Option<&'a MyExpr> {
		let name = match col.fields.as_slice() {
			[col_name] => col_name.as_str(),
			[tbl, col_name] if tbl.eq_ignore_ascii_case(table) => col_name.as_str(),
			_ => return None,
		};
		if name.eq_ignore_ascii_case("DEFAULT") {
			return None;
		}
		prior.iter().rev().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, e)| e)
	}
	fn rewrite(expr: &mut MyExpr, table: &str, prior: &[(String, MyExpr)]) {
		if let MyExpr::ColumnRef(col) = expr
			&& let Some(replacement) = lookup(col, table, prior)
		{
			*expr = replacement.clone();
			return;
		}
		match expr {
			MyExpr::BinaryOp {
				left,
				right,
				..
			} => {
				rewrite(left, table, prior);
				rewrite(right, table, prior);
			}
			MyExpr::UnaryOp {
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
			| MyExpr::Cast {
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
			} => rewrite(expr, table, prior),
			MyExpr::FunctionCall {
				args,
				..
			} => {
				for a in args {
					rewrite(a, table, prior);
				}
			}
			MyExpr::Case {
				operand,
				branches,
				else_expr,
				..
			} => {
				if let Some(op) = operand {
					rewrite(op, table, prior);
				}
				for branch in branches {
					rewrite(&mut branch.when, table, prior);
					rewrite(&mut branch.then, table, prior);
				}
				if let Some(el) = else_expr {
					rewrite(el, table, prior);
				}
			}
			MyExpr::Between {
				expr,
				low,
				high,
				..
			} => {
				rewrite(expr, table, prior);
				rewrite(low, table, prior);
				rewrite(high, table, prior);
			}
			MyExpr::InList {
				expr,
				list,
				..
			} => {
				rewrite(expr, table, prior);
				for item in list {
					rewrite(item, table, prior);
				}
			}
			MyExpr::InSubquery {
				expr,
				..
			}
			| MyExpr::Quantified {
				expr,
				..
			} => rewrite(expr, table, prior),
			MyExpr::MatchAgainst {
				query,
				..
			} => rewrite(query, table, prior),
			MyExpr::ColumnRef(_)
			| MyExpr::Literal(_, _)
			| MyExpr::UserVar(_, _)
			| MyExpr::SystemVar {
				..
			}
			| MyExpr::Param(_, _)
			| MyExpr::Exists {
				..
			}
			| MyExpr::Subquery {
				..
			} => {}
		}
	}
	let mut cloned = expr.clone();
	rewrite(&mut cloned, table, prior);
	cloned
}

/// Lower a MySQL assignment RHS expression for `column`, preserving raw bytes on hex/bit literals
/// when targeting a `BIT` (`u64`) or binary (`bytes`) column instead of lossy UTF-8 text.
fn lower_mysql_assigned_value(
	scope: &IdScope<'_>,
	column: &str,
	expr: &surrealdb_mysql::ast::expr::Expr,
	in_scope: bool,
) -> Result<Expr, PlanError> {
	use surrealdb_mysql::ast::literal::Literal as MyLit;
	if let surrealdb_mysql::ast::expr::Expr::Literal(
		MyLit::HexString(bytes)
		| MyLit::IntroducedHexString {
			value: bytes,
			..
		}
		| MyLit::BitString(bytes),
		_,
	) = expr
	{
		let ty = scope.mysql_write_type(column);
		let is_bit = scope.catalog.column_type(scope.schema.as_deref(), &scope.table, column)
			== SqlType::Bit;
		if (is_bit || ty == SqlType::UInt8) && bytes.len() <= 8 {
			let bits = bytes.iter().fold(0u64, |acc, byte| (acc << 8) | u64::from(*byte));
			return Ok(Expr::Literal(Literal::U64(bits)));
		}
		if ty == SqlType::Bytea {
			return Ok(Expr::Literal(Literal::Bytes(surrealdb_expr::val::Bytes::from(
				bytes.clone(),
			))));
		}
	}
	let lowered = if in_scope {
		lower_mysql_stored_in(expr, Some(scope))?
	} else {
		lower_mysql_expr(expr)?
	};
	Ok(assigned_mysql_value(scope, column, lowered))
}

/// Lower a MySQL `InsertStmt` into a SurrealDB `Expr::Insert`.
///
/// `catalog` says which columns of the target table hold record links: a value written to one is
/// converted by [`link_value`].
pub fn lower_mysql_insert(
	insert: &surrealdb_mysql::ast::stmt::InsertStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	if let Some(row) =
		insert.query.as_deref().and_then(|query| mysql_select_as_values(query, catalog))
	{
		let mut values = insert.clone();
		values.query = None;
		values.values = vec![row];
		return lower_mysql_insert(&values, catalog);
	}
	let (schema, table_name) =
		crate::namespace::resolve_mysql_table_name(&insert.table.parts, Some(catalog))?;
	let scope = mysql_name_scope(&insert.table, schema, &table_name, None, catalog);
	let into = Some(Expr::Table(TableName::from(table_name)));

	let mut update = None;
	if !insert.on_duplicate_key_update.is_empty() {
		let mut update_assignments = Vec::with_capacity(insert.on_duplicate_key_update.len());
		let mut had_key_noop = false;
		for (col, expr) in &insert.on_duplicate_key_update {
			// The key of a record never changes: assigning another value to it would change
			// nothing and answer no error, so it is refused. `id = id` and `id = VALUES(id)` keep
			// the key and are the ORM idioms for a duplicate update that leaves the key in place.
			let is_key_col_ref = matches!(
				expr,
				surrealdb_mysql::ast::expr::Expr::ColumnRef(column)
					if column.fields.last().is_some_and(|name| scope.is_key_name(name))
			);
			let is_key_values_ref = matches!(
				expr,
				surrealdb_mysql::ast::expr::Expr::FunctionCall { name, args, .. }
					if name.eq_ignore_ascii_case("VALUES")
						&& matches!(
							args.as_slice(),
							[surrealdb_mysql::ast::expr::Expr::ColumnRef(column)]
								if column.fields.last().is_some_and(|n| scope.is_key_name(n))
						)
			);
			if scope.is_key_name(col) {
				if is_key_col_ref {
					let val = lower_mysql_stored_in(expr, Some(&scope))?;
					update_assignments.push(Assignment {
						place: Idiom::field(scope.stored_column(col)),
						operator: AssignOperator::Assign,
						value: assigned_mysql_value(&scope, col, val),
					});
					continue;
				}
				if is_key_values_ref {
					had_key_noop = true;
					continue;
				}
				return Err(PlanError::UnsupportedStatement(format!(
					"ON DUPLICATE KEY UPDATE of the key column {col}: the key of a record cannot change"
				)));
			}
			let lowered = lower_mysql_assigned_value(&scope, col, expr, true)?;
			update_assignments.push(Assignment {
				place: Idiom::field(scope.stored_column(col)),
				operator: AssignOperator::Assign,
				value: lowered,
			});
		}
		if update_assignments.is_empty() && had_key_noop {
			update_assignments.push(Assignment {
				place: Idiom::field("id"),
				operator: AssignOperator::Assign,
				value: Expr::Idiom(Idiom::field("id")),
			});
		}
		update = Some(Data::UpdateExpression(update_assignments));
	}

	let table_schema = catalog.get_table(scope.schema.as_deref(), &scope.table);
	if !insert.columns.is_empty()
		&& let Some(table_schema) = &table_schema
		&& table_schema.closed
	{
		for col in &insert.columns {
			if !table_schema.columns.iter().any(|c| c.name.eq_ignore_ascii_case(col)) {
				return Err(PlanError::UnknownColumn {
					column: col.clone(),
					clause: Some(crate::error::MYSQL_FIELD_LIST),
				});
			}
		}
	}
	// SurrealDB's native `INSERT ... ON DUPLICATE KEY UPDATE` refuses to retry a secondary unique
	// index conflict when the inserted row specifies its own `id`. When a MySQL upsert supplies
	// the key column on a table with secondary unique indexes, resolve conflicts explicitly per
	// row so duplicate secondary keys update the existing record as MySQL does.
	if !insert.on_duplicate_key_update.is_empty()
		&& insert.query.is_none()
		&& !insert.values.is_empty()
		&& let Some(table_schema) = &table_schema
	{
		let columns = mysql_value_columns(&insert.columns, &insert.values, &scope)?;
		let supplies_key = columns.iter().any(|c| scope.is_key_name(c));
		let secondary_uniques: Vec<&crate::catalog::IndexInfo> = table_schema
			.indexes
			.iter()
			.filter(|idx| {
				idx.unique
					&& !idx.columns.is_empty()
					&& !(idx.columns.len() == 1 && scope.is_key_name(&idx.columns[0]))
					&& idx
						.columns
						.iter()
						.all(|ic| columns.iter().any(|c| c.eq_ignore_ascii_case(ic)))
			})
			.collect();
		if supplies_key && !secondary_uniques.is_empty() {
			let mut upsert_scope = scope.clone();
			upsert_scope.excluded = "excluded";
			let mut upsert_assignments = Vec::with_capacity(insert.on_duplicate_key_update.len());
			for (col, expr) in &insert.on_duplicate_key_update {
				if upsert_scope.is_key_name(col) {
					continue;
				}
				let lowered = lower_mysql_assigned_value(&upsert_scope, col, expr, true)?;
				upsert_assignments.push(Assignment {
					place: Idiom::field(upsert_scope.stored_column(col)),
					operator: AssignOperator::Assign,
					value: lowered,
				});
			}
			return lower_mysql_secondary_unique_upsert(
				insert,
				&upsert_scope,
				Some(table_schema),
				&columns,
				&secondary_uniques,
				upsert_assignments,
			);
		}
	}
	let allow_generated_key = insert.on_duplicate_key_update.is_empty() && !insert.ignore;
	let data = if insert.values.is_empty() && insert.query.is_none() {
		let generated_key =
			allow_generated_key.then(|| scope.generated_key(&insert.columns)).flatten();
		Data::SingleExpression(keyed_row(null_row(&scope), &generated_key))
	} else if let Some(query) = &insert.query {
		let generated_key =
			allow_generated_key.then(|| scope.generated_key(&insert.columns)).flatten();
		let mut sel = lower_mysql_select_stmt(query, catalog, Some((&scope, &insert.columns)))?;
		append_generated_key(&generated_key, &mut sel.fields);
		Data::SingleExpression(Expr::Select(Box::new(sel)))
	} else {
		let columns = mysql_value_columns(&insert.columns, &insert.values, &scope)?;
		let generated_key = allow_generated_key.then(|| scope.generated_key(&columns)).flatten();
		let nulls = null_entries(&scope, &columns);
		let mut values_rows = Vec::with_capacity(insert.values.len());
		for (index, row) in insert.values.iter().enumerate() {
			if row.len() > columns.len() {
				return Err(mysql_value_count_error(index));
			}
			let mut row_tuples =
				Vec::with_capacity(row.len() + nulls.len() + usize::from(generated_key.is_some()));
			let mut row_exprs: Vec<(String, surrealdb_mysql::ast::expr::Expr)> =
				Vec::with_capacity(row.len());
			for (val, col_name) in row.iter().zip(&columns) {
				if catalog
					.column_generated(scope.schema.as_deref(), &scope.table, col_name)
					.is_some_and(|g| g.mode.is_generated())
				{
					if matches!(
						val,
						surrealdb_mysql::ast::expr::Expr::ColumnRef(c)
							if c.fields.len() == 1 && c.fields[0] == "DEFAULT"
					) {
						continue;
					}
					return Err(PlanError::GeneratedColumnWrite(format!(
						"The value specified for generated column '{col_name}' in table '{}' is not allowed.",
						scope.table
					)));
				}
				let col_name = col_name.clone();
				let resolved_val = substitute_mysql_insert_refs(val, &scope.table, &row_exprs);
				let is_default_kw = matches!(
					&resolved_val,
					surrealdb_mysql::ast::expr::Expr::ColumnRef(c)
						if c.fields.len() == 1 && c.fields[0].eq_ignore_ascii_case("DEFAULT")
				);
				let lowered_val = if is_default_kw
					&& scope.is_nullable_without_default(table_schema.as_ref(), &col_name)
				{
					Expr::Literal(Literal::Null)
				} else {
					lower_mysql_assigned_value(&scope, &col_name, &resolved_val, false)?
				};
				row_exprs.push((col_name.clone(), resolved_val));
				row_tuples.push((Idiom::field(scope.stored_column(&col_name)), lowered_val));
			}
			row_tuples.extend(nulls.iter().cloned());
			if let Some(key) = &generated_key {
				row_tuples.push(key.clone());
			}
			values_rows.push(row_tuples);
		}
		Data::ValuesExpression(values_rows)
	};

	Ok(Expr::Insert(Box::new(InsertStatement {
		into,
		data,
		ignore: insert.ignore,
		update,
		output: Some(scope.mysql_insert_echo()),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	})))
}

/// `string::collation_key(value, '<mode>')` of a SurrealQL expression.
fn collation_key_of(mode: crate::collation::CollationMode, value: Expr) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("string::collation_key".to_owned()),
		arguments: vec![value, Expr::Literal(Literal::String(Strand::from(mode.key_arg())))],
	}))
}

/// Lower a MySQL `INSERT ... VALUES ... ON DUPLICATE KEY UPDATE` that explicitly supplies the
/// table's key column on a table with secondary unique indexes.
///
/// Each row is evaluated once into `$excluded`, checked against existing rows matching either the
/// record key or any secondary unique index (ignoring `NULL` index columns, as MySQL does), and
/// then inserted when no row conflicts or updated in place otherwise.
fn lower_mysql_secondary_unique_upsert(
	insert: &surrealdb_mysql::ast::stmt::InsertStmt,
	scope: &IdScope<'_>,
	table_schema: Option<&crate::catalog::TableSchema>,
	columns: &[String],
	secondary_uniques: &[&crate::catalog::IndexInfo],
	update_assignments: Vec<Assignment>,
) -> Result<Expr, PlanError> {
	let table = TableName::from(scope.table.clone());
	let param = |name: &str| Expr::Param(Param::from(name.to_string()));
	let let_value = |name: &str, what: Expr| {
		Expr::Let(Box::new(SetStatement {
			name: Strand::from(name),
			what,
			kind: None,
		}))
	};
	let input_field = |stored: &str| {
		Expr::Idiom(Idiom(vec![Part::Start(param("excluded")), Part::Field(Strand::from(stored))]))
	};
	let is_present = |expr: &Expr| {
		sql_null::raw(
			sql_null::raw(expr.clone(), BinaryOperator::NotEqual, Expr::Literal(Literal::None)),
			BinaryOperator::And,
			sql_null::raw(expr.clone(), BinaryOperator::NotEqual, Expr::Literal(Literal::Null)),
		)
	};

	let mut conflict_preds: Vec<Expr> = Vec::with_capacity(secondary_uniques.len() + 1);
	if !scope.is_detached_id() {
		let key_in = input_field("id");
		let key_eq = sql_null::raw(
			stored_id(),
			BinaryOperator::Equal,
			link_value(&scope.table, key_in.clone()),
		);
		conflict_preds.push(sql_null::raw(is_present(&key_in), BinaryOperator::And, key_eq));
	}
	for idx in secondary_uniques {
		let mut terms: Vec<Expr> = Vec::with_capacity(idx.columns.len());
		for col in &idx.columns {
			let stored = scope.stored_column(col);
			let in_val = input_field(&stored);
			let eq = if scope.is_key_name(col) && !scope.is_detached_id() {
				sql_null::raw(
					stored_id(),
					BinaryOperator::Equal,
					link_value(&scope.table, in_val.clone()),
				)
			} else if let Some(mode) = scope
				.catalog
				.column_collation(scope.schema.as_deref(), &scope.table, col)
				.as_deref()
				.and_then(crate::collation::mode_of_stored)
				.filter(|mode| !mode.is_binary())
			{
				// The unique index of a collated column is keyed on the collation key, so the
				// row it conflicts with is the one whose key is equal, not whose text is.
				sql_null::raw(
					super::collation::index_key_expr(mode, &stored),
					BinaryOperator::Equal,
					collation_key_of(mode, in_val.clone()),
				)
			} else {
				sql_null::raw(
					Expr::Idiom(Idiom::field(stored)),
					BinaryOperator::Equal,
					in_val.clone(),
				)
			};
			terms.push(sql_null::raw(is_present(&in_val), BinaryOperator::And, eq));
		}
		if let Some(pred) =
			terms.into_iter().reduce(|acc, next| sql_null::raw(acc, BinaryOperator::And, next))
		{
			conflict_preds.push(pred);
		}
	}
	let matched = conflict_preds
		.into_iter()
		.reduce(|acc, next| sql_null::raw(acc, BinaryOperator::Or, next))
		.unwrap_or(Expr::Literal(Literal::Bool(false)));

	let omitted = scope.omitted_null_columns(columns);
	let mut values_from_input = Vec::with_capacity(columns.len() + omitted.len());
	for col in columns {
		if scope
			.catalog
			.column_generated(scope.schema.as_deref(), &scope.table, col)
			.is_some_and(|g| g.mode.is_generated())
		{
			continue;
		}
		let stored = scope.stored_column(col);
		values_from_input.push((Idiom::field(stored.clone()), input_field(&stored)));
	}
	for col in &omitted {
		let stored = scope.stored_column(col);
		values_from_input.push((Idiom::field(stored.clone()), input_field(&stored)));
	}

	let output = scope.mysql_insert_echo();
	let existing = Expr::Select(Box::new(SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: stored_id(),
			alias: None,
		})),
		omit: Vec::new(),
		only: false,
		what: vec![Expr::Table(table.clone())],
		with: None,
		cond: Some(Cond(matched)),
		split: None,
		group: None,
		order: None,
		limit: Some(surrealdb_expr::expr::Limit(Expr::Literal(Literal::Integer(1)))),
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	let insert_row = Expr::Insert(Box::new(InsertStatement {
		into: Some(Expr::Table(table.clone())),
		data: Data::ValuesExpression(vec![values_from_input]),
		ignore: insert.ignore,
		update: None,
		output: Some(output.clone()),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	}));
	let non_key_assignments: Vec<Assignment> = update_assignments
		.into_iter()
		.filter(|a| !(a.place == Idiom::field("id") && a.value == Expr::Idiom(Idiom::field("id"))))
		.collect();
	let update_row = if non_key_assignments.is_empty() {
		Expr::Literal(Literal::Array(Vec::new()))
	} else {
		Expr::Update(Box::new(UpdateStatement {
			what: vec![Expr::Table(table)],
			data: Some(Data::SetExpression(non_key_assignments)),
			cond: Some(Cond(sql_null::raw(
				stored_id(),
				BinaryOperator::Equal,
				call("array::first", vec![param("conflicting")]),
			))),
			output: Some(output),
			..Default::default()
		}))
	};
	let step_expr = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			sql_null::raw(
				call("array::len", vec![param("conflicting")]),
				BinaryOperator::Equal,
				Expr::Literal(Literal::Integer(0)),
			),
			insert_row,
		)],
		close: Some(update_row),
	}));

	let build_proposed = |index: usize,
	                      row: &[surrealdb_mysql::ast::expr::Expr]|
	 -> Result<Vec<ObjectEntry>, PlanError> {
		if row.len() > columns.len() {
			return Err(mysql_value_count_error(index));
		}
		let mut proposed = Vec::with_capacity(row.len() + omitted.len());
		let mut row_exprs: Vec<(String, surrealdb_mysql::ast::expr::Expr)> =
			Vec::with_capacity(row.len());
		for (val, col_name) in row.iter().zip(columns) {
			if scope
				.catalog
				.column_generated(scope.schema.as_deref(), &scope.table, col_name)
				.is_some_and(|g| g.mode.is_generated())
			{
				if matches!(
					val,
					surrealdb_mysql::ast::expr::Expr::ColumnRef(c)
						if c.fields.len() == 1 && c.fields[0] == "DEFAULT"
				) {
					continue;
				}
				return Err(PlanError::GeneratedColumnWrite(format!(
					"The value specified for generated column '{col_name}' in table '{}' is not allowed.",
					scope.table
				)));
			}
			let resolved_val = substitute_mysql_insert_refs(val, &scope.table, &row_exprs);
			let is_default_kw = matches!(
				&resolved_val,
				surrealdb_mysql::ast::expr::Expr::ColumnRef(c)
					if c.fields.len() == 1 && c.fields[0].eq_ignore_ascii_case("DEFAULT")
			);
			let lowered_val =
				if is_default_kw && scope.is_nullable_without_default(table_schema, col_name) {
					Expr::Literal(Literal::Null)
				} else {
					lower_mysql_assigned_value(scope, col_name, &resolved_val, false)?
				};
			row_exprs.push((col_name.clone(), resolved_val));
			proposed.push(ObjectEntry {
				key: Strand::from(scope.stored_column(col_name)),
				value: lowered_val,
			});
		}
		for col in &omitted {
			proposed.push(ObjectEntry {
				key: Strand::from(scope.stored_column(col)),
				value: Expr::Literal(Literal::Null),
			});
		}
		Ok(proposed)
	};

	if insert.values.len() == 1 {
		let proposed = build_proposed(0, &insert.values[0])?;
		return Ok(Expr::Block(Box::new(Block(vec![
			let_value("excluded", Expr::Literal(Literal::Object(proposed))),
			let_value("conflicting", existing),
			step_expr,
		]))));
	}

	let mut stmts = Vec::with_capacity(insert.values.len() * 3 + 2);
	stmts.push(let_value("__upsert_results", Expr::Literal(Literal::Array(Vec::new()))));
	for (index, row) in insert.values.iter().enumerate() {
		let proposed = build_proposed(index, row)?;
		stmts.push(let_value("excluded", Expr::Literal(Literal::Object(proposed))));
		stmts.push(let_value("conflicting", existing.clone()));
		stmts.push(let_value(
			"__upsert_results",
			call("array::concat", vec![param("__upsert_results"), step_expr.clone()]),
		));
	}
	stmts.push(param("__upsert_results"));
	Ok(Expr::Block(Box::new(Block(stmts))))
}

/// Lower a MySQL `ReplaceStmt` into a SurrealDB `Expr::Insert` with update replacements.
///
/// `catalog` says which columns of the target table hold record links: a value written to one is
/// converted by [`link_value`].
pub fn lower_mysql_replace(
	replace: &surrealdb_mysql::ast::stmt::ReplaceStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	if let Some(row) =
		replace.query.as_deref().and_then(|query| mysql_select_as_values(query, catalog))
	{
		let mut values = replace.clone();
		values.query = None;
		values.values = vec![row];
		return lower_mysql_replace(&values, catalog);
	}
	let (schema, table_name) =
		crate::namespace::resolve_mysql_table_name(&replace.table.parts, Some(catalog))?;
	let scope = mysql_name_scope(&replace.table, schema, &table_name, None, catalog);
	// MySQL deletes the row a REPLACE finds and inserts the new one, so a foreign key to the table
	// takes the action it names for a delete (RESTRICT refuses, CASCADE removes the referring
	// rows). The write here replaces the row in place and runs none of them, so it is refused
	// while the session enforces foreign keys.
	if catalog.foreign_key_checks()
		&& let Some((constraint, holder)) = super::ddl::key_referring_to(catalog, &table_name)
	{
		return Err(PlanError::UnsupportedStatement(format!(
			"REPLACE into table '{table_name}' referenced by the foreign key constraint \
			 '{constraint}' on table '{holder}': the delete that MySQL does first is not carried out"
		)));
	}
	let into = Some(Expr::Table(TableName::from(table_name)));

	// The rows of `REPLACE ... VALUES` that list no columns are given to the columns of the table.
	let columns = if replace.query.is_none() && !replace.values.is_empty() {
		mysql_value_columns(&replace.columns, &replace.values, &scope)?
	} else {
		replace.columns.clone()
	};
	let mut update_assignments = Vec::with_capacity(columns.len());
	for col in &columns {
		let stored = scope.stored_column(col);
		update_assignments.push(Assignment {
			place: Idiom::field(stored.clone()),
			operator: AssignOperator::Assign,
			value: assigned_mysql_value(
				&scope,
				col,
				Expr::Idiom(Idiom(vec![
					Part::Start(Expr::Param(Param::from("input".to_string()))),
					Part::Field(Strand::from(stored)),
				])),
			),
		});
	}
	// A column the rows do not reach is reset to NULL, or to its default, in the row it replaces.
	if !columns.is_empty() && replace.values.iter().all(|row| row.len() <= columns.len()) {
		update_assignments.extend(reset_assignments(&scope, &columns));
	}
	let update = if update_assignments.is_empty() {
		None
	} else {
		Some(Data::UpdateExpression(update_assignments))
	};

	let data = if replace.values.is_empty() && replace.query.is_none() {
		Data::SingleExpression(null_row(&scope))
	} else if let Some(query) = &replace.query {
		let sel = lower_mysql_select_stmt(query, catalog, Some((&scope, &replace.columns)))?;
		Data::SingleExpression(Expr::Select(Box::new(sel)))
	} else {
		let nulls = null_entries(&scope, &columns);
		let mut values_rows = Vec::with_capacity(replace.values.len());
		for (index, row) in replace.values.iter().enumerate() {
			if row.len() > columns.len() {
				return Err(mysql_value_count_error(index));
			}
			let mut row_tuples = Vec::with_capacity(row.len() + nulls.len());
			let mut row_exprs: Vec<(String, surrealdb_mysql::ast::expr::Expr)> =
				Vec::with_capacity(row.len());
			for (val, col_name) in row.iter().zip(&columns) {
				if catalog
					.column_generated(scope.schema.as_deref(), &scope.table, col_name)
					.is_some_and(|g| g.mode.is_generated())
				{
					if matches!(
						val,
						surrealdb_mysql::ast::expr::Expr::ColumnRef(c)
							if c.fields.len() == 1 && c.fields[0] == "DEFAULT"
					) {
						continue;
					}
					return Err(PlanError::GeneratedColumnWrite(format!(
						"The value specified for generated column '{col_name}' in table '{}' is not allowed.",
						scope.table
					)));
				}
				let col_name = col_name.clone();
				let resolved_val = substitute_mysql_insert_refs(val, &scope.table, &row_exprs);
				let lowered_val =
					lower_mysql_assigned_value(&scope, &col_name, &resolved_val, false)?;
				row_exprs.push((col_name.clone(), resolved_val));
				row_tuples.push((Idiom::field(scope.stored_column(&col_name)), lowered_val));
			}
			row_tuples.extend(nulls.iter().cloned());
			values_rows.push(row_tuples);
		}
		Data::ValuesExpression(values_rows)
	};

	Ok(Expr::Insert(Box::new(InsertStatement {
		into,
		data,
		ignore: false,
		update,
		output: Some(scope.mysql_insert_echo()),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	})))
}

/// Lower a MySQL `UpdateStmt` into a SurrealDB `Expr::Update`.
///
/// `catalog` says which columns of the target table hold record links: a value assigned to one is
/// converted by [`link_value`], and a comparison of one in the `WHERE` clause names the record of
/// its table. Any other expression reads a link column as the key of its link. Updates over a join
/// or subquery and updates with `ORDER BY` or `LIMIT` are rejected with
/// [`PlanError::UnsupportedStatement`] unless planned through [`plan_mysql_update`].
pub fn lower_mysql_update(
	update: &surrealdb_mysql::ast::stmt::UpdateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	lower_mysql_update_with(update, catalog, None)
}

/// Lower a MySQL `UpdateStmt` as [`lower_mysql_update`] does, with its `WITH` clause, subqueries,
/// and `ORDER BY ... LIMIT` target selection planned: see [`PlannedWrite`].
pub fn plan_mysql_update(
	update: &surrealdb_mysql::ast::stmt::UpdateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedWrite, PlanError> {
	let subqueries = Subqueries::new_mysql(update.with.as_ref(), catalog)?;
	let statement = lower_mysql_update_with(update, catalog, Some(&subqueries))?;
	Ok(subqueries.finish(statement))
}

fn lower_mysql_update_with<'a>(
	update: &surrealdb_mysql::ast::stmt::UpdateStmt,
	catalog: &'a dyn BinderCatalog,
	subqueries: Option<&'a Subqueries<'a>>,
) -> Result<Expr, PlanError> {
	let surrealdb_mysql::ast::stmt::TableRef::Table {
		name,
		alias,
		..
	} = &update.table
	else {
		return Err(PlanError::UnsupportedStatement(
			"UPDATE over a join or subquery requires join-based write lowering".into(),
		));
	};

	let (schema, table_name) =
		crate::namespace::resolve_mysql_table_name(&name.parts, Some(catalog))?;
	let mut scope = mysql_name_scope(name, schema, &table_name, alias.as_deref(), catalog);
	scope.subqueries = subqueries;

	let values: Vec<&surrealdb_mysql::ast::expr::Expr> =
		update.assignments.iter().map(|(_, value)| value).collect();
	let targets: Vec<&str> = update.assignments.iter().map(|(column, _)| column.as_str()).collect();
	check_mysql_write_columns(
		&update.table,
		update.where_clause.as_ref(),
		&targets,
		&values,
		update.span,
		&scope,
		catalog,
	)?;

	let ordered_or_limited = !update.order_by.is_empty() || update.limit.is_some();
	let (what, cond) = if ordered_or_limited {
		let Some(subqueries) = subqueries else {
			return Err(PlanError::UnsupportedStatement(
				"UPDATE with ORDER BY or LIMIT is not supported".into(),
			));
		};
		let ids_var = bind_mysql_target_ids(
			&table_name,
			&update.table,
			update.where_clause.as_ref(),
			&update.order_by,
			update.limit.as_ref(),
			update.span,
			subqueries,
		)?;
		(vec![ids_var], None)
	} else {
		let cond = match &update.where_clause {
			Some(w) => Some(Cond(lower_mysql_expr_in(w, Some(&scope))?)),
			None => None,
		};
		(vec![Expr::Table(TableName::from(table_name))], cond)
	};

	let mut assignments = Vec::with_capacity(update.assignments.len());
	for (col, expr) in &update.assignments {
		if catalog
			.column_generated(scope.schema.as_deref(), &scope.table, col)
			.is_some_and(|g| g.mode.is_generated())
		{
			return Err(PlanError::GeneratedColumnWrite(format!(
				"The value specified for generated column '{col}' in table '{}' is not allowed.",
				scope.table
			)));
		}
		let val = lower_mysql_stored_in(expr, Some(&scope))?;
		let value = assigned_mysql_value(&scope, col, val);
		assignments.push(Assignment {
			place: Idiom::field(scope.stored_column(col)),
			operator: AssignOperator::Assign,
			value,
		});
	}

	Ok(Expr::Update(Box::new(UpdateStatement {
		what,
		data: Some(Data::SetExpression(assignments)),
		cond,
		output: Some(IdScope::count_only()),
		..Default::default()
	})))
}

/// Lower a MySQL `DeleteStmt` into a SurrealDB `Expr::Delete`.
///
/// `catalog` says which columns of the target table hold record links: a comparison of one in the
/// `WHERE` clause names the record of its table, and any other expression reads one as the key of
/// its link. Deletes with `ORDER BY` or `LIMIT` are rejected with
/// [`PlanError::UnsupportedStatement`] unless planned through [`plan_mysql_delete`].
pub fn lower_mysql_delete(
	delete: &surrealdb_mysql::ast::stmt::DeleteStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	lower_mysql_delete_with(delete, catalog, None)
}

/// Lower a MySQL `DeleteStmt` as [`lower_mysql_delete`] does, with its `WITH` clause, subqueries,
/// and `ORDER BY ... LIMIT` target selection planned: see [`PlannedWrite`].
pub fn plan_mysql_delete(
	delete: &surrealdb_mysql::ast::stmt::DeleteStmt,
	catalog: &dyn BinderCatalog,
) -> Result<PlannedWrite, PlanError> {
	let subqueries = Subqueries::new_mysql(delete.with.as_ref(), catalog)?;
	let statement = lower_mysql_delete_with(delete, catalog, Some(&subqueries))?;
	Ok(subqueries.finish(statement))
}

fn lower_mysql_delete_with<'a>(
	delete: &surrealdb_mysql::ast::stmt::DeleteStmt,
	catalog: &'a dyn BinderCatalog,
	subqueries: Option<&'a Subqueries<'a>>,
) -> Result<Expr, PlanError> {
	let (schema, table_name) =
		crate::namespace::resolve_mysql_table_name(&delete.table.parts, Some(catalog))?;
	let mut scope = mysql_name_scope(&delete.table, schema, &table_name, None, catalog);
	scope.subqueries = subqueries;

	let table_ref = surrealdb_mysql::ast::stmt::TableRef::Table {
		name: delete.table.clone(),
		alias: None,
		index_hints: Vec::new(),
		span: delete.span,
	};
	check_mysql_write_columns(
		&table_ref,
		delete.where_clause.as_ref(),
		&[],
		&[],
		delete.span,
		&scope,
		catalog,
	)?;

	let ordered_or_limited = !delete.order_by.is_empty() || delete.limit.is_some();
	let (what, cond) = if ordered_or_limited {
		let Some(subqueries) = subqueries else {
			return Err(PlanError::UnsupportedStatement(
				"DELETE with ORDER BY or LIMIT is not supported".into(),
			));
		};
		let ids_var = bind_mysql_target_ids(
			&table_name,
			&table_ref,
			delete.where_clause.as_ref(),
			&delete.order_by,
			delete.limit.as_ref(),
			delete.span,
			subqueries,
		)?;
		(vec![ids_var], None)
	} else {
		let cond = match &delete.where_clause {
			Some(w) => Some(Cond(lower_mysql_expr_in(w, Some(&scope))?)),
			None => None,
		};
		(vec![Expr::Table(TableName::from(table_name))], cond)
	};

	Ok(Expr::Delete(Box::new(DeleteStatement {
		what,
		cond,
		output: Some(IdScope::count_only()),
		..Default::default()
	})))
}

/// Refuse a column that the `WHERE` clause of a MySQL `UPDATE` or `DELETE`, a column its `SET`
/// assigns (`targets`) or a value it assigns (`values`) names and that the target table `table`
/// does not have, as MySQL refuses it ([`PlanError::UnknownColumn`]): an assigned column is
/// refused in the select list. The clause and the values are bound as the `WHERE` clause and
/// the select list of a `SELECT` over the table, so a column is found as a query finds it,
/// subqueries and their tables included. Only the refusal of a column is taken from that binding:
/// the statement itself is lowered apart from it.
///
/// A table that does not declare every column it has (see [`crate::TableSchema::closed`]) may
/// hold any column, so nothing is checked over one; nor is a value that is `DEFAULT`.
fn check_mysql_write_columns(
	table: &surrealdb_mysql::ast::stmt::TableRef,
	where_clause: Option<&surrealdb_mysql::ast::expr::Expr>,
	targets: &[&str],
	values: &[&surrealdb_mysql::ast::expr::Expr],
	span: surrealdb_mysql::lexer::span::Span,
	scope: &IdScope<'_>,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	use surrealdb_mysql::ast::expr::Expr as MyExpr;
	use surrealdb_mysql::ast::literal::Literal as MyLit;
	use surrealdb_mysql::ast::stmt::{SelectItem, SelectStmt};

	let Some(described) = catalog
		.get_table(scope.schema.as_deref(), &scope.table)
		.filter(|described| described.closed)
	else {
		return Ok(());
	};
	if let Some(missing) = targets.iter().find(|target| {
		!described.columns.iter().any(|column| column.name.eq_ignore_ascii_case(target))
	}) {
		return Err(PlanError::UnknownColumn {
			column: (*missing).to_owned(),
			clause: Some(crate::error::MYSQL_FIELD_LIST),
		});
	}
	let is_default = |value: &MyExpr| {
		matches!(value, MyExpr::ColumnRef(col)
			if col.fields.len() == 1 && col.fields[0].eq_ignore_ascii_case("DEFAULT"))
	};
	let mut projection: Vec<SelectItem> = values
		.iter()
		.filter(|value| !is_default(value))
		.map(|value| SelectItem::Expr {
			expr: (*value).clone(),
			alias: None,
			span,
			text: None,
		})
		.collect();
	if projection.is_empty() && where_clause.is_none() {
		return Ok(());
	}
	if projection.is_empty() {
		projection.push(SelectItem::Expr {
			expr: MyExpr::Literal(MyLit::Integer(1), span),
			alias: None,
			span,
			text: None,
		});
	}
	let select = SelectStmt {
		with: None,
		distinct: false,
		projection,
		from: Some(table.clone()),
		where_clause: where_clause.cloned(),
		group_by: Vec::new(),
		with_rollup: false,
		having: None,
		window: Vec::new(),
		order_by: Vec::new(),
		limit: None,
		lock: None,
		set_op: None,
		group: None,
		span,
	};
	let parent = scope.subqueries.map(|subqueries| std::sync::Arc::new(subqueries.scope.clone()));
	match crate::binder::mysql::bind_select(
		&select,
		catalog,
		&crate::DialectPolicy::mysql(),
		parent,
	) {
		Err(
			err @ PlanError::UnknownColumn {
				..
			},
		) => Err(err),
		Ok(_) | Err(_) => Ok(()),
	}
}

/// Bind a MySQL `SELECT` yielding target row keys under `WHERE`, `ORDER BY`, and `LIMIT`,
/// returning an expression that reconstructs the `Array<RecordId>` of `table_name`.
fn bind_mysql_target_ids(
	table_name: &str,
	table: &surrealdb_mysql::ast::stmt::TableRef,
	where_clause: Option<&surrealdb_mysql::ast::expr::Expr>,
	order_by: &[surrealdb_mysql::ast::stmt::OrderByExpr],
	limit: Option<&surrealdb_mysql::ast::expr::Expr>,
	span: surrealdb_mysql::lexer::span::Span,
	subqueries: &Subqueries<'_>,
) -> Result<Expr, PlanError> {
	use surrealdb_expr::expr::ClosureExpr;
	use surrealdb_mysql::ast::expr::Expr as MyExpr;
	use surrealdb_mysql::ast::literal::Literal as MyLit;
	use surrealdb_mysql::ast::stmt::{LimitClause, SelectItem, SelectStmt};

	let select = SelectStmt {
		with: None,
		distinct: false,
		projection: vec![SelectItem::Expr {
			expr: MyExpr::Literal(MyLit::Integer(1), span),
			alias: Some("__sql_write_id".to_string()),
			span,
			text: None,
		}],
		from: Some(table.clone()),
		where_clause: where_clause.cloned(),
		group_by: Vec::new(),
		with_rollup: false,
		having: None,
		window: Vec::new(),
		order_by: order_by.to_vec(),
		limit: limit.map(|count| LimitClause {
			offset: None,
			count: count.clone(),
			span,
		}),
		lock: None,
		set_op: None,
		group: None,
		span,
	};
	let mut bound = crate::binder::mysql::bind_select(
		&select,
		subqueries.catalog,
		&subqueries.policy,
		Some(std::sync::Arc::new(subqueries.scope.clone())),
	)?;
	let relation_name = match &bound.from {
		Some(crate::ir::BoundTableSource::Table {
			alias,
			..
		}) => alias.clone(),
		_ => String::new(),
	};
	bound.targets = vec![crate::ir::BoundTarget {
		expr: BoundExpr::Column(crate::ir::BoundColumnRef {
			relation_index: 0,
			relation_name,
			column: "id".to_string(),
			declared_type: crate::SqlType::Unknown,
			correlation_depth: 0,
			id_table: None,
			link_table: None,
			enum_column: None,
			composite: None,
			declared_sql: None,
			collation: None,
			detached_id: false,
			aggregate_output: false,
			key_read: crate::ir::KeyRead::None,
			also_in: Vec::new(),
			carried_as: None,
		}),
		alias: Some("__sql_write_id".to_string()),
		is_wildcard: false,
		table_wildcard: None,
	}];
	let keys_var = subqueries.bind_bound_array(bound)?;
	Ok(call(
		"array::map",
		vec![
			keys_var,
			Expr::Closure(Box::new(ClosureExpr {
				args: vec![(Param::from("k".to_string()), Kind::Any)],
				returns: None,
				body: call(
					"type::record",
					vec![
						Expr::Literal(Literal::String(Strand::from(table_name))),
						Expr::Param(Param::from("k".to_string())),
					],
				),
			})),
		],
	))
}

/// Lower a SQL `LIKE` / `NOT LIKE` / `ILIKE` / `NOT ILIKE` predicate inside a write expression
/// with SQL 3-valued NULL propagation.
fn lower_write_like(
	left: Expr,
	right: Expr,
	literal_pat: Option<&str>,
	case_insensitive: bool,
	negated: bool,
) -> Result<Expr, PlanError> {
	let regex = if let Some(pat) = literal_pat {
		let regex_str = crate::semantics::sql_like_to_regex(pat, case_insensitive);
		Expr::Literal(Literal::String(Strand::from(regex_str.as_str())))
	} else {
		write_like_pattern_regex(right.clone(), case_insensitive)
	};
	let matched = call("string::matches", vec![left.clone(), regex]);
	let result = if negated {
		Expr::Prefix {
			op: PrefixOperator::Not,
			expr: Box::new(matched),
		}
	} else {
		matched
	};
	let is_null = |expr: Expr| {
		sql_null::raw(
			sql_null::raw(expr.clone(), BinaryOperator::Equal, Expr::Literal(Literal::Null)),
			BinaryOperator::Or,
			sql_null::raw(expr, BinaryOperator::Equal, Expr::Literal(Literal::None)),
		)
	};
	let null_check = sql_null::raw(is_null(left), BinaryOperator::Or, is_null(right));
	Ok(Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(null_check, Expr::Literal(Literal::Null))],
		close: Some(result),
	})))
}

/// Convert a runtime SQL `LIKE` pattern `Expr` to an anchored regular expression string `Expr`,
/// matching [`crate::semantics::sql_like_to_regex`].
fn write_like_pattern_regex(pattern: Expr, case_insensitive: bool) -> Expr {
	const MARK: &str = "\u{fdd0}";
	const ESCAPED_MARK: &str = "\u{fdd0}0";
	const BACKSLASH: &str = "\u{fdd0}1";
	const PERCENT: &str = "\u{fdd0}2";
	const UNDERSCORE: &str = "\u{fdd0}3";
	const REGEX_SYNTAX: [&str; 13] =
		[".", "^", "$", "*", "+", "?", "(", ")", "[", "]", "{", "}", "|"];

	let s = |text: &str| Expr::Literal(Literal::String(Strand::from(text)));
	let replace = |subject: Expr, search: &str, replacement: &str| {
		call("string::replace", vec![subject, s(search), s(replacement)])
	};

	let mut chain = replace(pattern, MARK, ESCAPED_MARK);
	chain = replace(chain, "\\\\", BACKSLASH);
	chain = replace(chain, "\\%", PERCENT);
	chain = replace(chain, "\\_", UNDERSCORE);
	// Trailing backslash has nothing to escape and stands for a literal backslash.
	let trailing = call("string::ends_with", vec![chain.clone(), s("\\")]);
	let stripped_tail = call(
		"string::concat",
		vec![
			call(
				"string::slice",
				vec![
					chain.clone(),
					Expr::Literal(Literal::Integer(0)),
					sql_null::raw(
						call("string::len", vec![chain.clone()]),
						BinaryOperator::Subtract,
						Expr::Literal(Literal::Integer(1)),
					),
				],
			),
			s(BACKSLASH),
		],
	);
	chain = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(trailing, stripped_tail)],
		close: Some(chain),
	}));
	chain = replace(chain, "\\", "");
	for syntax in REGEX_SYNTAX {
		chain = replace(chain, syntax, &format!("\\{syntax}"));
	}
	chain = replace(chain, "%", ".*");
	chain = replace(chain, "_", ".");
	chain = replace(chain, PERCENT, "%");
	chain = replace(chain, UNDERSCORE, "_");
	chain = replace(chain, BACKSLASH, "\\\\");
	chain = replace(chain, ESCAPED_MARK, MARK);
	let opening = if case_insensitive {
		"(?is)^"
	} else {
		"(?s)^"
	};
	call("string::concat", vec![s(opening), chain, s("$")])
}

/// Lower a MySQL `TruncateStmt` into a SurrealDB `Expr::Delete`.
///
/// The statement returns nothing: MySQL answers `TRUNCATE` with an OK packet that reports no
/// affected rows, so the rows it removes are neither collected nor sent.
pub fn lower_mysql_truncate(
	truncate: &surrealdb_mysql::ast::stmt::TruncateStmt,
) -> Result<Expr, PlanError> {
	lower_mysql_truncate_with(truncate, &crate::catalog::EmptyCatalog)
}

/// Lower a MySQL `TruncateStmt` against `catalog` into a SurrealDB `Expr::Delete`.
pub fn lower_mysql_truncate_with(
	truncate: &surrealdb_mysql::ast::stmt::TruncateStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Expr, PlanError> {
	let (_, table_name) =
		crate::namespace::resolve_mysql_table_name(&truncate.table.parts, Some(catalog))?;
	Ok(Expr::Delete(Box::new(DeleteStatement {
		what: vec![Expr::Table(TableName::from(table_name))],
		cond: None,
		output: None,
		..Default::default()
	})))
}

mod view;
pub(crate) use view::{ViewQuery, lower_pgsql_view_query};

/// The literal of a numeric constant written to a column: a decimal or a bigdecimal, so that its
/// digits reach the column exactly.
fn numeric_literal(text: &str) -> Result<Expr, PlanError> {
	Ok(Expr::Literal(match crate::lower::expr::numeric_value(text)? {
		crate::lower::expr::NumericValue::Decimal(decimal) => Literal::Decimal(decimal),
		crate::lower::expr::NumericValue::BigDecimal(big) => Literal::BigDecimal(Box::new(big)),
	}))
}
