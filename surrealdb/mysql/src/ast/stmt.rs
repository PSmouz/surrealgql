use crate::ast::expr::Expr;
pub use crate::ast::expr::{OrderByExpr, WindowSpec};
use crate::lexer::span::Span;

/// A qualified identifier name (e.g. `col`, `tbl.col`, `db.tbl`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualifiedName {
	pub parts: Vec<String>,
	pub span: Span,
}

impl QualifiedName {
	pub fn new(parts: Vec<String>, span: Span) -> Self {
		Self {
			parts,
			span,
		}
	}

	pub fn simple(name: String, span: Span) -> Self {
		Self {
			parts: vec![name],
			span,
		}
	}

	pub fn to_mysql_string(&self) -> String {
		self.parts
			.iter()
			.map(|p| {
				if p.contains('`') || p.chars().any(|c| !c.is_ascii_alphanumeric() && c != '_') {
					format!("`{}`", p.replace('`', "``"))
				} else {
					p.clone()
				}
			})
			.collect::<Vec<_>>()
			.join(".")
	}
}

/// Selected item in a SELECT projection list.
#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
	Wildcard(Span),
	/// `t.*` or `db.t.*`: the parts of the qualified name of the relation.
	QualifiedWildcard(Vec<String>, Span),
	Expr {
		expr: Expr,
		alias: Option<String>,
		/// The source text of the expression as written, parentheses included and the alias
		/// left out.
		span: Span,
		/// That text, when the statement was parsed from text: the name MySQL gives a column
		/// that has no alias and does not read a column.
		text: Option<String>,
	},
}

impl SelectItem {
	pub fn normalize_spans(&mut self) {
		let zero = Span::empty(0);
		match self {
			Self::Wildcard(s) => *s = zero,
			Self::QualifiedWildcard(_, s) => *s = zero,
			Self::Expr {
				expr,
				span,
				text,
				..
			} => {
				*span = zero;
				*text = None;
				expr.normalize_spans();
			}
		}
	}
}

/// Named window definition in a `SELECT` statement (`WINDOW name AS (spec)`).
#[derive(Debug, Clone, PartialEq)]
pub struct WindowDef {
	pub name: String,
	pub spec: WindowSpec,
	pub span: Span,
}

impl WindowDef {
	pub fn normalize_spans(&mut self) {
		self.span = Span::empty(0);
		self.spec.normalize_spans();
	}
}

/// A LIMIT clause in MySQL (`LIMIT count`, `LIMIT offset, count`, or `LIMIT count OFFSET offset`).
#[derive(Debug, Clone, PartialEq)]
pub struct LimitClause {
	pub offset: Option<Expr>,
	pub count: Expr,
	pub span: Span,
}

impl LimitClause {
	pub fn normalize_spans(&mut self) {
		self.span = Span::empty(0);
		if let Some(off) = &mut self.offset {
			off.normalize_spans();
		}
		self.count.normalize_spans();
	}
}

/// Row locking clause in MySQL SELECT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockType {
	ForUpdate,
	ForShare,
	LockInShareMode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockClause {
	pub lock_type: LockType,
	pub nowait: bool,
	pub skip_locked: bool,
	pub span: Span,
}

/// Join type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
	Inner,
	Left,
	Right,
	Cross,
	Straight,
}

/// Join condition.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinCondition {
	On(Expr),
	Using(Vec<String>),
	/// `NATURAL JOIN`: the columns both operands hold are the ones joined on.
	Natural,
}

/// An index hint type in MySQL (`USE`, `FORCE`, `IGNORE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHintType {
	Use,
	Force,
	Ignore,
}

/// An index hint on a table factor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexHint {
	pub hint_type: IndexHintType,
	pub indexes: Vec<String>,
	pub span: Span,
}

/// Table reference in a FROM clause.
#[derive(Debug, Clone, PartialEq)]
pub enum TableRef {
	Table {
		name: QualifiedName,
		alias: Option<String>,
		index_hints: Vec<IndexHint>,
		span: Span,
	},
	Subquery {
		subquery: Box<SelectStmt>,
		alias: String,
		/// Whether the subquery may read the relations to its left (`LATERAL`).
		lateral: bool,
		span: Span,
	},
	Join {
		left: Box<TableRef>,
		join_type: JoinType,
		right: Box<TableRef>,
		condition: Option<JoinCondition>,
		span: Span,
	},
}

impl TableRef {
	pub fn normalize_spans(&mut self) {
		let zero = Span::empty(0);
		match self {
			Self::Table {
				name,
				index_hints,
				span,
				..
			} => {
				*span = zero;
				name.span = zero;
				for h in index_hints {
					h.span = zero;
				}
			}
			Self::Subquery {
				subquery,
				span,
				..
			} => {
				*span = zero;
				subquery.normalize_spans();
			}
			Self::Join {
				left,
				right,
				condition,
				span,
				..
			} => {
				*span = zero;
				left.normalize_spans();
				right.normalize_spans();
				if let Some(JoinCondition::On(expr)) = condition {
					expr.normalize_spans();
				}
			}
		}
	}
}

/// A set operation kind in MySQL (e.g. `UNION`, `INTERSECT`, `EXCEPT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpKind {
	Union,
	Intersect,
	Except,
}

/// A set operation chaining two queries in MySQL.
///
/// The operations of a chain apply from left to right: `a UNION b EXCEPT c` is
/// `(a UNION b) EXCEPT c`. `right` is the operand that follows the operator, and its own `set_op`
/// is the next operation of the chain. An operand is a plain query or a [`SelectStmt::group`]: the
/// parser nests an `INTERSECT` run that follows another operator in a group, as `INTERSECT` binds
/// tighter than `UNION` and `EXCEPT`, and a parenthesised operand with a set operation or an ORDER
/// BY or LIMIT of its own is a group.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOperation {
	pub op: SetOpKind,
	pub all: bool,
	pub right: Box<SelectStmt>,
}

impl SetOperation {
	pub fn normalize_spans(&mut self) {
		self.right.normalize_spans();
	}
}

/// A `WITH` clause (Common Table Expression list) in MySQL.
#[derive(Debug, Clone, PartialEq)]
pub struct WithClause {
	pub recursive: bool,
	pub ctes: Vec<CommonTableExpr>,
	pub span: Span,
}

impl WithClause {
	pub fn normalize_spans(&mut self) {
		let zero = Span::empty(0);
		self.span = zero;
		for cte in &mut self.ctes {
			cte.normalize_spans();
		}
	}
}

/// A single Common Table Expression (CTE) in MySQL.
#[derive(Debug, Clone, PartialEq)]
pub struct CommonTableExpr {
	pub name: String,
	pub columns: Vec<String>,
	pub query: Box<SelectStmt>,
	pub span: Span,
}

impl CommonTableExpr {
	pub fn normalize_spans(&mut self) {
		let zero = Span::empty(0);
		self.span = zero;
		self.query.normalize_spans();
	}
}

/// A MySQL `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectStmt {
	pub with: Option<WithClause>,
	pub distinct: bool,
	pub projection: Vec<SelectItem>,
	pub from: Option<TableRef>,
	pub where_clause: Option<Expr>,
	pub group_by: Vec<Expr>,
	pub with_rollup: bool,
	pub having: Option<Expr>,
	pub window: Vec<WindowDef>,
	pub order_by: Vec<OrderByExpr>,
	pub limit: Option<LimitClause>,
	pub lock: Option<LockClause>,
	/// The set operations that follow this query, which is their first operand. The `ORDER BY` and
	/// `LIMIT` of a statement that has them order and limit the result of all of its operations.
	pub set_op: Option<SetOperation>,
	/// The parenthesised query this statement stands for as an operand of a set operation: one
	/// with an `ORDER BY` or `LIMIT` of its own, a `WITH` clause of its own, or one that is itself
	/// a set operation. Every other field is empty except `with`, the common table expressions
	/// the group and the operations after it can read, `set_op`, the operations that follow the
	/// group, and the clauses after them. A statement with a group has a `set_op` unless it is
	/// itself an operand.
	pub group: Option<Box<SelectStmt>>,
	pub span: Span,
}

impl SelectStmt {
	/// A statement that stands for `query` as an operand of a set operation.
	#[must_use]
	pub fn grouping(query: SelectStmt) -> Self {
		let span = query.span;
		Self {
			with: None,
			distinct: false,
			projection: Vec::new(),
			from: None,
			where_clause: None,
			group_by: Vec::new(),
			with_rollup: false,
			having: None,
			window: Vec::new(),
			order_by: Vec::new(),
			limit: None,
			lock: None,
			set_op: None,
			group: Some(Box::new(query)),
			span,
		}
	}

	/// The statement that the common table expressions of `with` are visible in, from its first
	/// query to every operand of its set operations: this statement, or a group of it when it has
	/// common table expressions of its own, which only its query can read.
	#[must_use]
	pub fn with_ctes(self, with: WithClause) -> Self {
		let mut statement = if self.with.is_some() {
			Self::grouping(self)
		} else {
			self
		};
		statement.with = Some(with);
		statement
	}

	/// Whether the statement has an `ORDER BY` or `LIMIT`.
	#[must_use]
	pub fn has_row_clauses(&self) -> bool {
		!self.order_by.is_empty() || self.limit.is_some()
	}

	pub fn normalize_spans(&mut self) {
		let zero = Span::empty(0);
		self.span = zero;
		if let Some(w) = &mut self.with {
			w.normalize_spans();
		}
		for p in &mut self.projection {
			p.normalize_spans();
		}
		if let Some(f) = &mut self.from {
			f.normalize_spans();
		}
		if let Some(w) = &mut self.where_clause {
			w.normalize_spans();
		}
		for g in &mut self.group_by {
			g.normalize_spans();
		}
		if let Some(h) = &mut self.having {
			h.normalize_spans();
		}
		for w in &mut self.window {
			w.normalize_spans();
		}
		for o in &mut self.order_by {
			o.normalize_spans();
		}
		if let Some(l) = &mut self.limit {
			l.normalize_spans();
		}
		if let Some(lk) = &mut self.lock {
			lk.span = zero;
		}
		if let Some(s) = &mut self.set_op {
			s.normalize_spans();
		}
		if let Some(g) = &mut self.group {
			g.normalize_spans();
		}
	}
}

/// A MySQL `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertStmt {
	pub ignore: bool,
	pub table: QualifiedName,
	pub columns: Vec<String>,
	pub values: Vec<Vec<Expr>>,
	pub query: Option<Box<SelectStmt>>,
	pub on_duplicate_key_update: Vec<(String, Expr)>,
	pub span: Span,
}

/// A MySQL `REPLACE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplaceStmt {
	pub table: QualifiedName,
	pub columns: Vec<String>,
	pub values: Vec<Vec<Expr>>,
	pub query: Option<Box<SelectStmt>>,
	pub span: Span,
}

/// A MySQL `TRUNCATE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct TruncateStmt {
	pub table: QualifiedName,
	pub span: Span,
}

/// A MySQL `UPDATE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateStmt {
	pub with: Option<WithClause>,
	pub table: TableRef,
	pub assignments: Vec<(String, Expr)>,
	pub where_clause: Option<Expr>,
	pub order_by: Vec<OrderByExpr>,
	pub limit: Option<Expr>,
	pub span: Span,
}

/// A MySQL `DELETE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteStmt {
	pub with: Option<WithClause>,
	pub table: QualifiedName,
	pub where_clause: Option<Expr>,
	pub order_by: Vec<OrderByExpr>,
	pub limit: Option<Expr>,
	pub span: Span,
}

/// Storage mode of a MySQL generated column (`[GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeneratedStorage {
	Stored,
	Virtual,
}

/// Generated column definition on a MySQL column.
#[derive(Debug, Clone, PartialEq)]
pub struct GeneratedColumn {
	pub expr: Expr,
	pub storage: GeneratedStorage,
	pub span: Span,
}

/// Column definition in `CREATE TABLE`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
	pub name: String,
	pub data_type: String,
	pub not_null: bool,
	/// The column carries the `NULL` attribute, which says it may hold NULL. MySQL refuses it on a
	/// column of a primary key, and so does a lowering of the statement.
	pub explicit_null: bool,
	pub default: Option<Expr>,
	/// Whether the `DEFAULT` expression was wrapped in parentheses (`DEFAULT (now())`), which
	/// MySQL 8.4 stores as an expression default rather than normalizing `NOW()` to
	/// `CURRENT_TIMESTAMP`.
	pub default_parenthesized: bool,
	/// The `ON UPDATE` attribute, which sets the column to the current time whenever a write
	/// changes another column of the row.
	pub on_update: Option<OnUpdateTimestamp>,
	pub auto_increment: bool,
	pub primary_key: bool,
	pub unique: bool,
	/// `[GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED]`.
	pub generated: Option<GeneratedColumn>,
	/// `COMMENT 'text'`.
	pub comment: Option<String>,
	/// Inline `[CONSTRAINT name] CHECK (expr)`.
	pub check: Option<(Option<String>, Expr)>,
	/// Optional column character set (`CHARACTER SET <name>` / `CHARSET <name>`).
	pub charset: Option<String>,
	/// Optional column collation (`COLLATE <name>`).
	pub collate: Option<String>,
	pub span: Span,
}

/// The `ON UPDATE` attribute of a column: `ON UPDATE {CURRENT_TIMESTAMP | NOW() | LOCALTIME |
/// LOCALTIMESTAMP | LOCALTIME() | LOCALTIMESTAMP()}[(precision)]`. The function is the current time
/// whichever of the words is written; what a column accepts is checked when the statement is
/// lowered, so a precision the column does not have is carried as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnUpdateTimestamp {
	/// The fractional-seconds precision written in the parentheses, or `None` when the word is
	/// written without them or with empty ones.
	pub precision: Option<u64>,
	pub span: Span,
}

/// Table-level constraint in `CREATE TABLE`.
#[derive(Debug, Clone, PartialEq)]
pub enum TableConstraint {
	PrimaryKey {
		name: Option<String>,
		columns: Vec<String>,
		span: Span,
	},
	Unique {
		name: Option<String>,
		columns: Vec<String>,
		span: Span,
	},
	ForeignKey {
		name: Option<String>,
		columns: Vec<String>,
		ref_table: QualifiedName,
		ref_columns: Vec<String>,
		on_delete: Option<String>,
		on_update: Option<String>,
		span: Span,
	},
	Check {
		name: Option<String>,
		expr: Expr,
		span: Span,
	},
}

/// The kind of a `CREATE TABLE` index that is not a key or a unique constraint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexKind {
	/// `INDEX` or `KEY`.
	Plain,
	/// `FULLTEXT [INDEX | KEY]`.
	Fulltext,
	/// `SPATIAL [INDEX | KEY]`.
	Spatial,
}

/// A column of an index and how the index covers it: `column [(prefix_length)] [ASC | DESC]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexKeyPart {
	pub column: String,
	/// The number of leading characters or bytes the index covers, when the column is indexed by a
	/// prefix.
	pub prefix_length: Option<u64>,
	pub descending: bool,
}

/// An index that a `CREATE TABLE` declares, other than a primary key or a unique constraint:
/// `{INDEX | KEY} [name] [USING {BTREE | HASH}] (key_part, ...)`, or a `FULLTEXT` or `SPATIAL` one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableIndex {
	pub name: Option<String>,
	pub kind: IndexKind,
	/// The index type as written, `BTREE` or `HASH`, upper-cased.
	pub using: Option<String>,
	pub columns: Vec<IndexKeyPart>,
	pub span: Span,
}

/// A MySQL `CREATE TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTableStmt {
	pub if_not_exists: bool,
	pub temporary: bool,
	pub name: QualifiedName,
	pub columns: Vec<ColumnDef>,
	pub constraints: Vec<TableConstraint>,
	/// The indexes the statement declares, in the order it writes them.
	pub indexes: Vec<TableIndex>,
	/// Table option `AUTO_INCREMENT [=] N`, when specified.
	pub auto_increment: Option<u64>,
	/// Table option `COMMENT [=] 'text'`, when specified.
	pub comment: Option<String>,
	/// Table option `[DEFAULT] CHARACTER SET [=] <name>` / `CHARSET [=] <name>`, when specified.
	pub charset: Option<String>,
	/// Table option `[DEFAULT] COLLATE [=] <name>`, when specified.
	pub collate: Option<String>,
	/// `CREATE TABLE name LIKE other` / `CREATE TABLE name (LIKE other)`.
	pub like: Option<QualifiedName>,
	/// `CREATE TABLE name [(...)] [AS] SELECT ...`.
	pub query: Option<Box<SelectStmt>>,
	pub span: Span,
}

/// A MySQL `DROP TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DropTableStmt {
	pub if_exists: bool,
	pub temporary: bool,
	pub names: Vec<QualifiedName>,
	pub span: Span,
}

/// A MySQL `USE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UseStmt {
	pub database: String,
	pub span: Span,
}

/// Target variable in a `SET` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VariableTarget {
	User(String),
	System {
		name: String,
		is_global: bool,
	},
}

/// A MySQL `SET` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SetStmt {
	pub assignments: Vec<(VariableTarget, Expr)>,
	pub span: Span,
}

/// A MySQL `SHOW` statement variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShowStmt {
	Tables {
		full: bool,
		database: Option<String>,
		like: Option<String>,
		span: Span,
	},
	TableStatus {
		database: Option<String>,
		like: Option<String>,
		span: Span,
	},
	Triggers {
		database: Option<String>,
		like: Option<String>,
		span: Span,
	},
	Databases {
		like: Option<String>,
		span: Span,
	},
	Columns {
		full: bool,
		table: QualifiedName,
		like: Option<String>,
		span: Span,
	},
	CreateTable {
		table: QualifiedName,
		span: Span,
	},
	CreateView {
		view: QualifiedName,
		span: Span,
	},
	CreateDatabase {
		if_not_exists: bool,
		database: String,
		span: Span,
	},
	Variables {
		is_global: bool,
		like: Option<String>,
		span: Span,
	},
	Status {
		is_global: bool,
		like: Option<String>,
		span: Span,
	},
	Processlist {
		full: bool,
		span: Span,
	},
	Warnings {
		span: Span,
	},
	Errors {
		span: Span,
	},
	Index {
		table: QualifiedName,
		span: Span,
	},
	Engines {
		span: Span,
	},
	Collation {
		like: Option<String>,
		span: Span,
	},
	Charset {
		like: Option<String>,
		span: Span,
	},
	Grants {
		target: Option<String>,
		span: Span,
	},
}

/// A MySQL `DESCRIBE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeStmt {
	pub table: QualifiedName,
	pub column: Option<String>,
	pub span: Span,
}

/// A MySQL `EXPLAIN` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ExplainStmt {
	pub statement: Box<Statement>,
	pub span: Span,
}

/// Transaction control statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionStmt {
	Begin(Span),
	StartTransaction {
		read_only: bool,
		span: Span,
	},
	Commit(Span),
	Rollback(Span),
	Savepoint {
		name: String,
		span: Span,
	},
	ReleaseSavepoint {
		name: String,
		span: Span,
	},
	RollbackToSavepoint {
		name: String,
		span: Span,
	},
}

/// A MySQL `CREATE DATABASE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateDatabaseStmt {
	pub if_not_exists: bool,
	pub name: String,
	pub span: Span,
}

/// A MySQL `DROP DATABASE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropDatabaseStmt {
	pub if_exists: bool,
	pub name: String,
	pub span: Span,
}

/// A MySQL `CREATE INDEX` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexStmt {
	pub unique: bool,
	/// `CREATE FULLTEXT INDEX`.
	pub fulltext: bool,
	/// `CREATE SPATIAL INDEX`.
	pub spatial: bool,
	pub name: String,
	pub table: QualifiedName,
	pub columns: Vec<String>,
	/// Optional per-column functional index expressions (`CREATE INDEX i ON t ((LOWER(email)))`).
	/// Empty when all key parts are plain columns; otherwise aligns 1:1 with `columns`.
	pub key_exprs: Vec<Option<Expr>>,
	pub span: Span,
}

/// A MySQL `DROP INDEX` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropIndexStmt {
	pub name: String,
	pub table: QualifiedName,
	pub span: Span,
}

/// A MySQL `CREATE VIEW` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateViewStmt {
	pub or_replace: bool,
	pub name: QualifiedName,
	pub columns: Vec<String>,
	pub query: Box<SelectStmt>,
	pub span: Span,
}

/// A MySQL `DROP VIEW` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropViewStmt {
	pub if_exists: bool,
	pub names: Vec<QualifiedName>,
	pub span: Span,
}

/// Action in an `ALTER TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterTableAction {
	AddColumn(ColumnDef),
	DropColumn {
		name: String,
	},
	ModifyColumn(ColumnDef),
	ChangeColumn {
		old_name: String,
		new_def: ColumnDef,
	},
	/// `RENAME COLUMN old_name TO new_name` (MySQL 8.0+).
	RenameColumn {
		old_name: String,
		new_name: String,
	},
	AddConstraint(TableConstraint),
	/// `ADD {INDEX | KEY} [name] [USING {BTREE | HASH}] (key_part, ...)`.
	AddIndex(TableIndex),
	DropPrimaryKey,
	/// `DROP FOREIGN KEY name`.
	DropForeignKey {
		name: String,
	},
	/// `DROP CONSTRAINT name`, which drops a foreign key, a unique key or a check by the name it
	/// was declared with.
	DropConstraint {
		name: String,
	},
	/// `DROP CHECK name`.
	DropCheck {
		name: String,
	},
	DropIndex {
		name: String,
	},
	/// `COMMENT [=] 'text'` table option.
	TableComment(String),
	/// `AUTO_INCREMENT [=] N` table option.
	AutoIncrement(u64),
	RenameTable {
		new_name: QualifiedName,
	},
}

/// A MySQL `ALTER TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct AlterTableStmt {
	pub table: QualifiedName,
	pub actions: Vec<AlterTableAction>,
	pub span: Span,
}

/// A MySQL `CREATE USER` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateUserStmt {
	pub if_not_exists: bool,
	pub user: String,
	pub host: Option<String>,
	pub identified_by: Option<String>,
	pub span: Span,
}

/// A MySQL `DROP USER` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropUserStmt {
	pub if_exists: bool,
	pub users: Vec<(String, Option<String>)>,
	pub span: Span,
}

/// A MySQL `GRANT` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantStmt {
	pub privileges: Vec<String>,
	pub object: Option<String>,
	pub user: String,
	pub host: Option<String>,
	pub span: Span,
}

/// A MySQL `REVOKE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeStmt {
	pub privileges: Vec<String>,
	pub object: Option<String>,
	pub user: String,
	pub host: Option<String>,
	pub span: Span,
}

/// Lock type for `LOCK TABLES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableLockType {
	Read,
	Write,
}

/// Table lock entry in `LOCK TABLES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLock {
	pub table: QualifiedName,
	pub lock_type: TableLockType,
}

/// A MySQL `LOCK TABLES` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockTablesStmt {
	pub locks: Vec<TableLock>,
	pub span: Span,
}

/// A MySQL `UNLOCK TABLES` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnlockTablesStmt {
	pub span: Span,
}

/// A MySQL `PREPARE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareStmt {
	pub name: String,
	pub query: String,
	pub span: Span,
}

/// A MySQL `EXECUTE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecuteStmt {
	pub name: String,
	pub using: Vec<Expr>,
	pub span: Span,
}

/// A MySQL `DEALLOCATE PREPARE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeallocateStmt {
	pub name: String,
	pub span: Span,
}

/// Top-level MySQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
	Select(Box<SelectStmt>),
	Insert(Box<InsertStmt>),
	Update(Box<UpdateStmt>),
	Delete(Box<DeleteStmt>),
	Replace(Box<ReplaceStmt>),
	Truncate(Box<TruncateStmt>),
	CreateTable(Box<CreateTableStmt>),
	DropTable(Box<DropTableStmt>),
	CreateDatabase(CreateDatabaseStmt),
	DropDatabase(DropDatabaseStmt),
	CreateIndex(Box<CreateIndexStmt>),
	DropIndex(DropIndexStmt),
	CreateView(Box<CreateViewStmt>),
	DropView(DropViewStmt),
	AlterTable(Box<AlterTableStmt>),
	RenameTable {
		pairs: Vec<(QualifiedName, QualifiedName)>,
		span: Span,
	},
	CreateUser(CreateUserStmt),
	DropUser(DropUserStmt),
	Grant(GrantStmt),
	Revoke(RevokeStmt),
	LockTables(LockTablesStmt),
	UnlockTables(UnlockTablesStmt),
	Prepare(PrepareStmt),
	Execute(ExecuteStmt),
	Deallocate(DeallocateStmt),
	Use(UseStmt),
	Set(SetStmt),
	Show(ShowStmt),
	Describe(DescribeStmt),
	Explain(Box<ExplainStmt>),
	Transaction(TransactionStmt),
}

impl Statement {
	/// Return source span covering this statement.
	pub fn span(&self) -> Span {
		match self {
			Self::Select(s) => s.span,
			Self::Insert(s) => s.span,
			Self::Update(s) => s.span,
			Self::Delete(s) => s.span,
			Self::Replace(s) => s.span,
			Self::Truncate(s) => s.span,
			Self::CreateTable(s) => s.span,
			Self::DropTable(s) => s.span,
			Self::CreateDatabase(s) => s.span,
			Self::DropDatabase(s) => s.span,
			Self::CreateIndex(s) => s.span,
			Self::DropIndex(s) => s.span,
			Self::CreateView(s) => s.span,
			Self::DropView(s) => s.span,
			Self::AlterTable(s) => s.span,
			Self::RenameTable {
				span,
				..
			} => *span,
			Self::CreateUser(s) => s.span,
			Self::DropUser(s) => s.span,
			Self::Grant(s) => s.span,
			Self::Revoke(s) => s.span,
			Self::LockTables(s) => s.span,
			Self::UnlockTables(s) => s.span,
			Self::Prepare(s) => s.span,
			Self::Execute(s) => s.span,
			Self::Deallocate(s) => s.span,
			Self::Use(s) => s.span,
			Self::Set(s) => s.span,
			Self::Show(s) => match s {
				ShowStmt::Tables {
					span,
					..
				}
				| ShowStmt::TableStatus {
					span,
					..
				}
				| ShowStmt::Triggers {
					span,
					..
				}
				| ShowStmt::Databases {
					span,
					..
				}
				| ShowStmt::Columns {
					span,
					..
				}
				| ShowStmt::CreateTable {
					span,
					..
				}
				| ShowStmt::CreateView {
					span,
					..
				}
				| ShowStmt::CreateDatabase {
					span,
					..
				}
				| ShowStmt::Variables {
					span,
					..
				}
				| ShowStmt::Status {
					span,
					..
				}
				| ShowStmt::Processlist {
					span,
					..
				}
				| ShowStmt::Warnings {
					span,
				}
				| ShowStmt::Errors {
					span,
				}
				| ShowStmt::Index {
					span,
					..
				}
				| ShowStmt::Engines {
					span,
				}
				| ShowStmt::Collation {
					span,
					..
				}
				| ShowStmt::Charset {
					span,
					..
				}
				| ShowStmt::Grants {
					span,
					..
				} => *span,
			},
			Self::Describe(s) => s.span,
			Self::Explain(s) => s.span,
			Self::Transaction(s) => match s {
				TransactionStmt::Begin(span)
				| TransactionStmt::StartTransaction {
					span,
					..
				}
				| TransactionStmt::Commit(span)
				| TransactionStmt::Rollback(span)
				| TransactionStmt::Savepoint {
					span,
					..
				}
				| TransactionStmt::ReleaseSavepoint {
					span,
					..
				}
				| TransactionStmt::RollbackToSavepoint {
					span,
					..
				} => *span,
			},
		}
	}

	/// Recursively set all spans to zero.
	pub fn normalize_spans(&mut self) {
		let zero = Span::empty(0);
		match self {
			Self::Select(s) => s.normalize_spans(),
			Self::Insert(s) => {
				s.span = zero;
				s.table.span = zero;
				for row in &mut s.values {
					for v in row {
						v.normalize_spans();
					}
				}
				if let Some(q) = &mut s.query {
					q.normalize_spans();
				}
				for (_, v) in &mut s.on_duplicate_key_update {
					v.normalize_spans();
				}
			}
			Self::Update(s) => {
				s.span = zero;
				s.table.normalize_spans();
				for (_, v) in &mut s.assignments {
					v.normalize_spans();
				}
				if let Some(w) = &mut s.where_clause {
					w.normalize_spans();
				}
				for o in &mut s.order_by {
					o.normalize_spans();
				}
				if let Some(l) = &mut s.limit {
					l.normalize_spans();
				}
			}
			Self::Delete(s) => {
				s.span = zero;
				s.table.span = zero;
				if let Some(w) = &mut s.where_clause {
					w.normalize_spans();
				}
				for o in &mut s.order_by {
					o.normalize_spans();
				}
				if let Some(l) = &mut s.limit {
					l.normalize_spans();
				}
			}
			Self::Replace(s) => {
				s.span = zero;
				s.table.span = zero;
				for row in &mut s.values {
					for v in row {
						v.normalize_spans();
					}
				}
				if let Some(q) = &mut s.query {
					q.normalize_spans();
				}
			}
			Self::Truncate(s) => {
				s.span = zero;
				s.table.span = zero;
			}
			Self::CreateTable(s) => {
				s.span = zero;
				s.name.span = zero;
				if let Some(like) = &mut s.like {
					like.span = zero;
				}
				if let Some(query) = &mut s.query {
					query.normalize_spans();
				}
				for c in &mut s.columns {
					c.span = zero;
					if let Some(d) = &mut c.default {
						d.normalize_spans();
					}
					if let Some(on_update) = &mut c.on_update {
						on_update.span = zero;
					}
					if let Some(gen_col) = &mut c.generated {
						gen_col.span = zero;
						gen_col.expr.normalize_spans();
					}
					if let Some((_, expr)) = &mut c.check {
						expr.normalize_spans();
					}
				}
				for t in &mut s.constraints {
					match t {
						TableConstraint::PrimaryKey {
							span,
							..
						}
						| TableConstraint::Unique {
							span,
							..
						} => *span = zero,
						TableConstraint::ForeignKey {
							ref_table,
							span,
							..
						} => {
							*span = zero;
							ref_table.span = zero;
						}
						TableConstraint::Check {
							expr,
							span,
							..
						} => {
							*span = zero;
							expr.normalize_spans();
						}
					}
				}
				for index in &mut s.indexes {
					index.span = zero;
				}
			}
			Self::DropTable(s) => {
				s.span = zero;
				for n in &mut s.names {
					n.span = zero;
				}
			}
			Self::CreateDatabase(s) => s.span = zero,
			Self::DropDatabase(s) => s.span = zero,
			Self::CreateIndex(s) => {
				s.span = zero;
				s.table.span = zero;
			}
			Self::DropIndex(s) => {
				s.span = zero;
				s.table.span = zero;
			}
			Self::CreateView(s) => {
				s.span = zero;
				s.name.span = zero;
				s.query.normalize_spans();
			}
			Self::DropView(s) => {
				s.span = zero;
				for n in &mut s.names {
					n.span = zero;
				}
			}
			Self::AlterTable(s) => {
				s.span = zero;
				s.table.span = zero;
				for action in &mut s.actions {
					match action {
						AlterTableAction::AddColumn(c) | AlterTableAction::ModifyColumn(c) => {
							c.span = zero;
							if let Some(d) = &mut c.default {
								d.normalize_spans();
							}
							if let Some(on_update) = &mut c.on_update {
								on_update.span = zero;
							}
							if let Some(gen_col) = &mut c.generated {
								gen_col.span = zero;
								gen_col.expr.normalize_spans();
							}
							if let Some((_, expr)) = &mut c.check {
								expr.normalize_spans();
							}
						}
						AlterTableAction::ChangeColumn {
							new_def,
							..
						} => {
							new_def.span = zero;
							if let Some(d) = &mut new_def.default {
								d.normalize_spans();
							}
							if let Some(on_update) = &mut new_def.on_update {
								on_update.span = zero;
							}
							if let Some(gen_col) = &mut new_def.generated {
								gen_col.span = zero;
								gen_col.expr.normalize_spans();
							}
							if let Some((_, expr)) = &mut new_def.check {
								expr.normalize_spans();
							}
						}
						AlterTableAction::AddConstraint(c) => match c {
							TableConstraint::PrimaryKey {
								span,
								..
							}
							| TableConstraint::Unique {
								span,
								..
							} => *span = zero,
							TableConstraint::ForeignKey {
								ref_table,
								span,
								..
							} => {
								*span = zero;
								ref_table.span = zero;
							}
							TableConstraint::Check {
								expr,
								span,
								..
							} => {
								*span = zero;
								expr.normalize_spans();
							}
						},
						AlterTableAction::AddIndex(index) => index.span = zero,
						AlterTableAction::RenameTable {
							new_name,
						} => {
							new_name.span = zero;
						}
						AlterTableAction::DropColumn {
							..
						}
						| AlterTableAction::RenameColumn {
							..
						}
						| AlterTableAction::DropPrimaryKey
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
						| AlterTableAction::AutoIncrement(_)
						| AlterTableAction::DropIndex {
							..
						} => {}
					}
				}
			}
			Self::RenameTable {
				pairs,
				span,
			} => {
				*span = zero;
				for (old, new) in pairs {
					old.span = zero;
					new.span = zero;
				}
			}
			Self::CreateUser(s) => s.span = zero,
			Self::DropUser(s) => s.span = zero,
			Self::Grant(s) => s.span = zero,
			Self::Revoke(s) => s.span = zero,
			Self::LockTables(s) => {
				s.span = zero;
				for lock in &mut s.locks {
					lock.table.span = zero;
				}
			}
			Self::UnlockTables(s) => s.span = zero,
			Self::Prepare(s) => s.span = zero,
			Self::Execute(s) => {
				s.span = zero;
				for e in &mut s.using {
					e.normalize_spans();
				}
			}
			Self::Deallocate(s) => s.span = zero,
			Self::Use(s) => s.span = zero,
			Self::Set(s) => {
				s.span = zero;
				for (_, e) in &mut s.assignments {
					e.normalize_spans();
				}
			}
			Self::Show(s) => match s {
				ShowStmt::Columns {
					table,
					span,
					..
				} => {
					*span = zero;
					table.span = zero;
				}
				ShowStmt::CreateTable {
					table,
					span,
					..
				} => {
					*span = zero;
					table.span = zero;
				}
				ShowStmt::CreateView {
					view,
					span,
					..
				} => {
					*span = zero;
					view.span = zero;
				}
				ShowStmt::CreateDatabase {
					span,
					..
				} => *span = zero,
				ShowStmt::Index {
					table,
					span,
					..
				} => {
					*span = zero;
					table.span = zero;
				}
				ShowStmt::Tables {
					span,
					..
				}
				| ShowStmt::TableStatus {
					span,
					..
				}
				| ShowStmt::Triggers {
					span,
					..
				}
				| ShowStmt::Databases {
					span,
					..
				}
				| ShowStmt::Variables {
					span,
					..
				}
				| ShowStmt::Status {
					span,
					..
				}
				| ShowStmt::Processlist {
					span,
					..
				}
				| ShowStmt::Warnings {
					span,
				}
				| ShowStmt::Errors {
					span,
				}
				| ShowStmt::Engines {
					span,
				}
				| ShowStmt::Collation {
					span,
					..
				}
				| ShowStmt::Charset {
					span,
					..
				}
				| ShowStmt::Grants {
					span,
					..
				} => *span = zero,
			},
			Self::Describe(s) => {
				s.span = zero;
				s.table.span = zero;
			}
			Self::Explain(s) => {
				s.span = zero;
				s.statement.normalize_spans();
			}
			Self::Transaction(s) => match s {
				TransactionStmt::Begin(span)
				| TransactionStmt::StartTransaction {
					span,
					..
				}
				| TransactionStmt::Commit(span)
				| TransactionStmt::Rollback(span)
				| TransactionStmt::Savepoint {
					span,
					..
				}
				| TransactionStmt::ReleaseSavepoint {
					span,
					..
				}
				| TransactionStmt::RollbackToSavepoint {
					span,
					..
				} => *span = zero,
			},
		}
	}
}
