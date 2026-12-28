//! `SHOW` and `DESCRIBE`, answered as the result sets MySQL gives.
//!
//! Each statement translates to one SurrealQL expression that evaluates to an array of objects,
//! one object per row, keyed by MySQL's column names. An object's keys are sorted, so
//! [`show_columns`] gives the order and the types of the columns a result set is laid out in.
//!
//! What a statement lists is what `INFO FOR DB`, `INFO FOR NS` and `INFO FOR TABLE` report to
//! the session that runs it: they check the session's view of the database or namespace before
//! they read anything, so a session that may not view it gets their refusal and no listing.
//! Nothing here reads the catalog any other way, and every name a statement mentions reaches the
//! expression as a quoted identifier or string literal.
//!
//! The answers of `SHOW` statements about the server itself (`VARIABLES`, `ENGINES`, `COLLATION`,
//! `CHARACTER SET`) are fixed rows; `SHOW VARIABLES` lists the table of
//! [`system_vars`](crate::system_vars), which is also what `SELECT @@name` answers.
//! `STATUS`, `PROCESSLIST`, `WARNINGS` and `ERRORS` have no rows to report and answer with their
//! columns alone.

use std::fmt::{self, Write};

use crate::ast::stmt::{DescribeStmt, QualifiedName, ShowStmt, Statement};
use crate::index_names::PRIMARY;
use crate::system_vars::{MYSQL_DEFAULT_COLLATION, mysql_system_variables};

/// Error returned when rendering a MySQL `SHOW` or `DESCRIBE` statement to SurrealQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShowError {
	Invalid(String),
	Unsupported(String),
	Fmt(String),
}

impl fmt::Display for ShowError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Invalid(msg) => write!(f, "Invalid SHOW statement: {msg}"),
			Self::Unsupported(msg) => write!(f, "Unsupported SHOW statement: {msg}"),
			Self::Fmt(msg) => write!(f, "Formatting error: {msg}"),
		}
	}
}

impl std::error::Error for ShowError {}

impl From<fmt::Error> for ShowError {
	fn from(e: fmt::Error) -> Self {
		Self::Fmt(e.to_string())
	}
}

/// Session settings that `SHOW VARIABLES` reflects.
#[derive(Debug, Clone)]
pub struct ShowContext {
	pub foreign_key_checks: bool,
	pub sql_mode: Option<String>,
	/// The `innodb_lock_wait_timeout` the session has set, in seconds, or `None` for one that has
	/// set none and reads the default.
	pub lock_wait_timeout: Option<i64>,
}

impl Default for ShowContext {
	fn default() -> Self {
		Self {
			foreign_key_checks: true,
			sql_mode: None,
			lock_wait_timeout: None,
		}
	}
}

impl ShowContext {
	pub fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
		self.foreign_key_checks = enabled;
		self
	}

	pub fn with_sql_mode(mut self, mode: impl Into<String>) -> Self {
		self.sql_mode = Some(mode.into());
		self
	}

	pub fn with_lock_wait_timeout(mut self, seconds: Option<i64>) -> Self {
		self.lock_wait_timeout = seconds;
		self
	}
}

fn push_surql_escaped(out: &mut String, text: &str, quote: char) {
	for c in text.chars() {
		match c {
			'\\' => out.push_str("\\\\"),
			'\0' => out.push_str("\\0"),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			'\t' => out.push_str("\\t"),
			'\x08' => out.push_str("\\b"),
			'\x0c' => out.push_str("\\f"),
			c if c == quote => {
				out.push('\\');
				out.push(c);
			}
			c => out.push(c),
		}
	}
}

fn surql_string(text: &str) -> String {
	let mut literal = String::with_capacity(text.len() + 2);
	literal.push('\'');
	push_surql_escaped(&mut literal, text, '\'');
	literal.push('\'');
	literal
}

fn surql_ident(name: &str) -> String {
	let mut ident = String::with_capacity(name.len() + 2);
	ident.push('`');
	push_surql_escaped(&mut ident, name, '`');
	ident.push('`');
	ident
}

/// The longest `LIKE` pattern, in characters, that `SHOW` accepts. The pattern becomes a regular
/// expression the engine compiles and runs against every name, so its length bounds that work.
const MAX_LIKE_PATTERN_CHARS: usize = 512;

/// The kind of value a column of a `SHOW` result holds, which decides its MySQL type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShowColumnKind {
	/// Text (`VAR_STRING`).
	Text,
	/// A 32-bit integer (`LONG`).
	Int,
	/// A 64-bit integer (`LONGLONG`).
	BigInt,
}

/// A column of a `SHOW` result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShowColumn {
	/// The column's name, which is also the key of its cell in each row object.
	pub name: String,
	pub kind: ShowColumnKind,
}

/// The columns of the result of `SHOW COLUMNS` and `DESCRIBE`.
const COLUMNS: &[&str] = &["Field", "Type", "Null", "Key", "Default", "Extra"];

/// The columns of the result of `SHOW FULL COLUMNS`.
const FULL_COLUMNS: &[&str] =
	&["Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"];

/// The columns of the result of `SHOW INDEX`, with the kind of each.
const INDEX_COLUMNS: &[(&str, ShowColumnKind)] = &[
	("Table", ShowColumnKind::Text),
	("Non_unique", ShowColumnKind::Int),
	("Key_name", ShowColumnKind::Text),
	("Seq_in_index", ShowColumnKind::Int),
	("Column_name", ShowColumnKind::Text),
	("Collation", ShowColumnKind::Text),
	("Cardinality", ShowColumnKind::BigInt),
	("Sub_part", ShowColumnKind::BigInt),
	("Packed", ShowColumnKind::Text),
	("Null", ShowColumnKind::Text),
	("Index_type", ShowColumnKind::Text),
	("Comment", ShowColumnKind::Text),
	("Index_comment", ShowColumnKind::Text),
	("Visible", ShowColumnKind::Text),
	("Expression", ShowColumnKind::Text),
];

/// The columns of the result of `SHOW PROCESSLIST`, with the kind of each.
const PROCESSLIST_COLUMNS: &[(&str, ShowColumnKind)] = &[
	("Id", ShowColumnKind::BigInt),
	("User", ShowColumnKind::Text),
	("Host", ShowColumnKind::Text),
	("db", ShowColumnKind::Text),
	("Command", ShowColumnKind::Text),
	("Time", ShowColumnKind::Int),
	("State", ShowColumnKind::Text),
	("Info", ShowColumnKind::Text),
];

/// The columns of the result of `SHOW WARNINGS` and `SHOW ERRORS`, with the kind of each.
const DIAGNOSTICS_COLUMNS: &[(&str, ShowColumnKind)] = &[
	("Level", ShowColumnKind::Text),
	("Code", ShowColumnKind::Int),
	("Message", ShowColumnKind::Text),
];

/// The columns of the result of `SHOW COLLATION`, with the kind of each.
const COLLATION_COLUMNS: &[(&str, ShowColumnKind)] = &[
	("Collation", ShowColumnKind::Text),
	("Charset", ShowColumnKind::Text),
	("Id", ShowColumnKind::BigInt),
	("Default", ShowColumnKind::Text),
	("Compiled", ShowColumnKind::Text),
	("Sortlen", ShowColumnKind::Int),
	("Pad_attribute", ShowColumnKind::Text),
];

/// The columns of the result of `SHOW TABLE STATUS`, with the kind of each.
const TABLE_STATUS_COLUMNS: &[(&str, ShowColumnKind)] = &[
	("Name", ShowColumnKind::Text),
	("Engine", ShowColumnKind::Text),
	("Version", ShowColumnKind::Int),
	("Row_format", ShowColumnKind::Text),
	("Rows", ShowColumnKind::BigInt),
	("Avg_row_length", ShowColumnKind::BigInt),
	("Data_length", ShowColumnKind::BigInt),
	("Max_data_length", ShowColumnKind::BigInt),
	("Index_length", ShowColumnKind::BigInt),
	("Data_free", ShowColumnKind::BigInt),
	("Auto_increment", ShowColumnKind::BigInt),
	("Create_time", ShowColumnKind::Text),
	("Update_time", ShowColumnKind::Text),
	("Check_time", ShowColumnKind::Text),
	("Collation", ShowColumnKind::Text),
	("Checksum", ShowColumnKind::BigInt),
	("Create_options", ShowColumnKind::Text),
	("Comment", ShowColumnKind::Text),
];

/// The columns of the result of `SHOW CHARACTER SET`, with the kind of each.
const CHARSET_COLUMNS: &[(&str, ShowColumnKind)] = &[
	("Charset", ShowColumnKind::Text),
	("Description", ShowColumnKind::Text),
	("Default collation", ShowColumnKind::Text),
	("Maxlen", ShowColumnKind::Int),
];

/// The columns of the result of a `SHOW` or `DESCRIBE` statement, in the order MySQL lists them,
/// and `None` for any other statement, whose columns are those of the rows it returns.
/// `database` completes the `Tables_in_<database>` column of `SHOW TABLES`.
pub fn show_columns(stmt: &Statement, database: &str) -> Option<Vec<ShowColumn>> {
	if let Statement::Describe(_) = stmt {
		return Some(text_columns(COLUMNS));
	}
	let Statement::Show(show) = stmt else {
		return None;
	};
	Some(match show {
		ShowStmt::Tables {
			full,
			..
		} => {
			let mut columns = vec![text(format!("Tables_in_{database}"))];
			if *full {
				columns.push(text("Table_type".to_string()));
			}
			columns
		}
		ShowStmt::TableStatus {
			..
		} => typed_columns(TABLE_STATUS_COLUMNS),
		ShowStmt::Triggers {
			..
		} => text_columns(&[
			"Trigger",
			"Event",
			"Table",
			"Statement",
			"Timing",
			"Created",
			"sql_mode",
			"Definer",
			"character_set_client",
			"collation_connection",
			"Database Collation",
		]),
		ShowStmt::Databases {
			..
		} => text_columns(&["Database"]),
		ShowStmt::Columns {
			full,
			..
		} => text_columns(if *full {
			FULL_COLUMNS
		} else {
			COLUMNS
		}),
		ShowStmt::CreateTable {
			..
		} => text_columns(&["Table", "Create Table"]),
		ShowStmt::CreateView {
			..
		} => text_columns(&["View", "Create View", "character_set_client", "collation_connection"]),
		ShowStmt::CreateDatabase {
			..
		} => text_columns(&["Database", "Create Database"]),
		ShowStmt::Variables {
			..
		}
		| ShowStmt::Status {
			..
		} => text_columns(&["Variable_name", "Value"]),
		ShowStmt::Processlist {
			..
		} => typed_columns(PROCESSLIST_COLUMNS),
		ShowStmt::Warnings {
			..
		}
		| ShowStmt::Errors {
			..
		} => typed_columns(DIAGNOSTICS_COLUMNS),
		ShowStmt::Index {
			..
		} => typed_columns(INDEX_COLUMNS),
		ShowStmt::Engines {
			..
		} => text_columns(&["Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"]),
		ShowStmt::Collation {
			..
		} => typed_columns(COLLATION_COLUMNS),
		ShowStmt::Charset {
			..
		} => typed_columns(CHARSET_COLUMNS),
		ShowStmt::Grants {
			target,
			..
		} => {
			let col = match target {
				Some(t) => format!("Grants for {t}"),
				None => "Grants for root@%".to_owned(),
			};
			vec![text(col)]
		}
	})
}

fn text(name: String) -> ShowColumn {
	ShowColumn {
		name,
		kind: ShowColumnKind::Text,
	}
}

fn text_columns(names: &[&str]) -> Vec<ShowColumn> {
	names.iter().map(|name| text((*name).to_string())).collect()
}

fn typed_columns(columns: &[(&str, ShowColumnKind)]) -> Vec<ShowColumn> {
	columns
		.iter()
		.map(|(name, kind)| ShowColumn {
			name: (*name).to_string(),
			kind: *kind,
		})
		.collect()
}

/// Translate a `SHOW` statement to the SurrealQL expression that answers it.
pub fn translate_show(
	show: &ShowStmt,
	ctx: &ShowContext,
	out: &mut String,
) -> Result<(), ShowError> {
	match show {
		ShowStmt::Tables {
			full,
			database,
			like,
			..
		} => translate_tables(*full, database.as_deref(), like.as_deref(), out),
		ShowStmt::TableStatus {
			database,
			like,
			..
		} => translate_table_status(database.as_deref(), like.as_deref(), out),
		ShowStmt::Databases {
			like,
			..
		} => {
			out.push_str("RETURN object::keys((INFO FOR NS).databases)");
			push_like_filter(out, "$d", "$d", like.as_deref(), false)?;
			out.push_str(".map(|$d| { Database: $d });");
			Ok(())
		}
		ShowStmt::Columns {
			full,
			table,
			like,
			..
		} => translate_columns(table, *full, like.as_deref(), out),
		ShowStmt::CreateTable {
			table,
			..
		} => translate_create_table(table, out),
		ShowStmt::CreateView {
			view,
			..
		} => translate_create_view(view, out),
		ShowStmt::CreateDatabase {
			if_not_exists,
			database,
			..
		} => translate_create_database(*if_not_exists, database, out),
		ShowStmt::Index {
			table,
			..
		} => translate_index(table, out),
		ShowStmt::Variables {
			is_global,
			like,
			..
		} => {
			push_variables(
				out,
				!*is_global && !ctx.foreign_key_checks,
				if *is_global {
					None
				} else {
					ctx.sql_mode.as_deref()
				},
				if *is_global {
					None
				} else {
					ctx.lock_wait_timeout
				},
			)?;
			push_like_filter(out, "$r", "$r.Variable_name", like.as_deref(), true)?;
			out.push(';');
			Ok(())
		}
		ShowStmt::Status {
			..
		}
		| ShowStmt::Triggers {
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
		} => {
			out.push_str("RETURN [];");
			Ok(())
		}
		ShowStmt::Engines {
			..
		} => {
			out.push_str(
				"RETURN [{ Engine: 'InnoDB', Support: 'DEFAULT', Comment: 'Supports \
				 transactions, row-level locking, and foreign keys', Transactions: 'YES', XA: \
				 'NO', Savepoints: 'YES' }];",
			);
			Ok(())
		}
		ShowStmt::Collation {
			like,
			..
		} => {
			write!(
				out,
				"RETURN [\
				 {{ Collation: {}, Charset: 'utf8mb4', Id: 255, Default: 'Yes', Compiled: 'Yes', \
				 Sortlen: 0, Pad_attribute: 'NO PAD' }}, \
				 {{ Collation: 'utf8mb4_0900_as_ci', Charset: 'utf8mb4', Id: 305, Default: '', \
				 Compiled: 'Yes', Sortlen: 0, Pad_attribute: 'NO PAD' }}, \
				 {{ Collation: 'utf8mb4_0900_as_cs', Charset: 'utf8mb4', Id: 278, Default: '', \
				 Compiled: 'Yes', Sortlen: 0, Pad_attribute: 'NO PAD' }}, \
				 {{ Collation: 'utf8mb4_unicode_ci', Charset: 'utf8mb4', Id: 224, Default: '', \
				 Compiled: 'Yes', Sortlen: 8, Pad_attribute: 'PAD SPACE' }}, \
				 {{ Collation: 'utf8mb4_general_ci', Charset: 'utf8mb4', Id: 45, Default: '', \
				 Compiled: 'Yes', Sortlen: 1, Pad_attribute: 'PAD SPACE' }}, \
				 {{ Collation: 'utf8mb4_bin', Charset: 'utf8mb4', Id: 46, Default: '', \
				 Compiled: 'Yes', Sortlen: 1, Pad_attribute: 'PAD SPACE' }}, \
				 {{ Collation: 'binary', Charset: 'binary', Id: 63, Default: 'Yes', \
				 Compiled: 'Yes', Sortlen: 1, Pad_attribute: 'NO PAD' }}\
				]",
				surql_string(MYSQL_DEFAULT_COLLATION)
			)?;
			push_like_filter(out, "$r", "$r.Collation", like.as_deref(), true)?;
			out.push(';');
			Ok(())
		}
		ShowStmt::Charset {
			like,
			..
		} => {
			write!(
				out,
				"RETURN [{{ Charset: 'utf8mb4', Description: 'UTF-8 Unicode', 'Default collation': \
				 {}, Maxlen: 4 }}]",
				surql_string(MYSQL_DEFAULT_COLLATION)
			)?;
			push_like_filter(out, "$r", "$r.Charset", like.as_deref(), true)?;
			out.push(';');
			Ok(())
		}
		ShowStmt::Grants {
			target,
			..
		} => {
			let who = target.as_deref().unwrap_or("'root'@'%'");
			let col = match target {
				Some(t) => format!("Grants for {t}"),
				None => "Grants for root@%".to_owned(),
			};
			let grant = format!("GRANT ALL PRIVILEGES ON *.* TO {who} WITH GRANT OPTION");
			write!(out, "RETURN [{{ {}: {} }}];", surql_string(&col), surql_string(&grant),)?;
			Ok(())
		}
	}
}

/// Translate `DESCRIBE <table> [<column pattern>]`, which is `SHOW COLUMNS`.
pub fn translate_describe(desc: &DescribeStmt, out: &mut String) -> Result<(), ShowError> {
	translate_columns(&desc.table, false, desc.column.as_deref(), out)
}

/// `SHOW [FULL] TABLES`: a row per table of the database, under `Tables_in_<database>`. A table
/// is a view when its definition reads `AS SELECT`; the definition is read as text because the
/// structured form of `INFO FOR DB` also loads every module of the database.
fn translate_tables(
	full: bool,
	database: Option<&str>,
	like: Option<&str>,
	out: &mut String,
) -> Result<(), ShowError> {
	out.push_str("{ ");
	if let Some(database) = database {
		push_database_guard(out, database, database)?;
	}
	if full {
		out.push_str("RETURN object::entries((INFO FOR DB).tables)");
		push_unlisted_filter(out, "$e", "$e[0]")?;
		push_like_filter(out, "$e", "$e[0]", like, false)?;
		out.push_str(
			".map(|$e| object::from_entries([['Tables_in_' + session::db(), $e[0]], \
			 ['Table_type', IF string::contains($e[1], ' AS SELECT ') { 'VIEW' } ELSE { 'BASE \
			 TABLE' }]]));",
		);
	} else {
		out.push_str("RETURN object::keys((INFO FOR DB).tables)");
		push_unlisted_filter(out, "$t", "$t")?;
		push_like_filter(out, "$t", "$t", like, false)?;
		out.push_str(".map(|$t| object::from_entries([['Tables_in_' + session::db(), $t]]));");
	}
	out.push_str(" }");
	Ok(())
}

/// `SHOW TABLE STATUS`: a row per table of the database. The storage figures and the times are
/// not tracked, so the sizes are zero and the rest `NULL`; `Comment` is `VIEW` for a view, as
/// MySQL reports it, which is how a dump tool tells a view from a table.
fn translate_table_status(
	database: Option<&str>,
	like: Option<&str>,
	out: &mut String,
) -> Result<(), ShowError> {
	out.push_str("{ ");
	if let Some(database) = database {
		push_database_guard(out, database, database)?;
	}
	out.push_str("RETURN object::entries((INFO FOR DB).tables)");
	push_unlisted_filter(out, "$e", "$e[0]")?;
	push_like_filter(out, "$e", "$e[0]", like, false)?;
	write!(
		out,
		".map(|$e| {{ Name: $e[0], Engine: 'InnoDB', Version: 10, Row_format: 'Dynamic', Rows: \
		 0, Avg_row_length: 0, Data_length: 0, Max_data_length: 0, Index_length: 0, Data_free: 0, \
		 Auto_increment: NULL, Create_time: NULL, Update_time: NULL, Check_time: NULL, \
		 Collation: {}, Checksum: NULL, Create_options: '', Comment: IF string::contains($e[1], ' \
		 AS SELECT ') {{ 'VIEW' }} ELSE {{ '' }} }});",
		surql_string(MYSQL_DEFAULT_COLLATION)
	)?;
	out.push_str(" }");
	Ok(())
}

/// `SHOW [FULL] COLUMNS` and `DESCRIBE`: a row per field the table defines at its top level, with
/// the type MySQL would show for the field's kind, whether it may be `NULL`, whether an index
/// makes it a key (`PRI` when it is a column of the index MySQL calls `PRIMARY`, `UNI` when a
/// unique index covers it alone, `MUL` when it starts any other index), its default and what is
/// generated. A field of a nested object or an array element is not a column.
fn translate_columns(
	table: &QualifiedName,
	full: bool,
	like: Option<&str>,
	out: &mut String,
) -> Result<(), ShowError> {
	let name = begin_table_block(table, out)?;
	push_field_name_reader(out);
	push_collation_col_reader(out)?;
	write!(out, "LET $info = INFO FOR TABLE {} STRUCTURE; ", surql_ident(name))?;
	write!(
		out,
		"LET $holds = (INFO FOR DB).tables[{metadata}] != NONE; \
		 LET $rid_row = IF $holds {{ (SELECT * FROM type::record({metadata}, ['table', {text}, \
		 {text}]))[0] }} ELSE {{ NONE }}; \
		 LET $raw_rid = IF $rid_row != NONE AND $rid_row.kind = 'record-id-column' AND \
		 $rid_row.version = 1 AND $rid_row.table = {text} AND \
		 type::is_string($rid_row.payload.column) {{ $rid_row.payload.column }} ELSE {{ NONE }}; \
		 LET $detached = $raw_rid = ''; \
		 LET $rid_col = IF $detached {{ NONE }} ELSE {{ $raw_rid }}; \
		 LET $ord_row = IF $holds {{ (SELECT * FROM type::record({metadata}, ['column-order', \
		 {text}, {text}]))[0] }} ELSE {{ NONE }}; \
		 LET $ord_cols = IF $ord_row != NONE AND $ord_row.kind = 'column-order' AND \
		 $ord_row.version = 1 AND $ord_row.table = {text} AND \
		 type::is_array($ord_row.payload.columns) {{ $ord_row.payload.columns }} ELSE {{ [] }}; ",
		metadata = surql_string(crate::metadata_table::NAME),
		text = surql_string(name),
	)?;
	write!(out, "LET $pk = $info.indexes.filter(|$i| {}); ", is_primary_index(name))?;
	out.push_str(
		"LET $rows = $info.fields.filter(|$f| $field_name($f.name) != NONE).map(|$f| { \
		 LET $raw_name = $field_name($f.name); \
		 LET $name = IF $detached AND $raw_name = '__sql_id' { 'id' } ELSE IF $raw_name = 'id' \
		 AND $rid_col != NONE { $rid_col } ELSE { $raw_name }; \
		 LET $kinds = string::split($f.kind ?? 'any', ' | '); \
		 LET $core = $kinds.filter(|$k| $k != 'none' AND $k != 'null'); \
		 LET $base = string::split($core[0] ?? 'any', '<')[0]; \
		 LET $d = $f.default; \
		 LET $seq = $d != NONE AND string::contains($d, '::nextval('); \
		 LET $str = $d != NONE AND string::len($d) >= 2 AND (string::starts_with($d, \"'\") OR \
		 string::starts_with($d, '\"')) AND string::ends_with($d, string::slice($d, 0, 1)); \
		 LET $num = $d != NONE AND string::matches($d, <regex> \
		 '^-?[0-9]+(\\\\.[0-9]+)?(f|dec)?$'); \
		 LET $bool = $d IN ['true', 'false']; \
		 LET $digits = { '1s': 0, '100ms': 1, '10ms': 2, '1ms': 3, '100\u{b5}s': 4, \
		 '10\u{b5}s': 5, '1\u{b5}s': 6 }; \
		 LET $now = $d != NONE AND string::starts_with($d, 'time::floor(time::now(), '); \
		 LET $now_digits = IF $now { $digits[string::split(string::split($d, \
		 'time::floor(time::now(), ')[1], ')')[0]] } ELSE { NONE }; \
		 LET $v = $f.value ?? ''; \
		 LET $on_update = string::starts_with($v, '{ LET $d = $this; LET $old = (SELECT * FROM \
		 ONLY $d.id); IF $old = NONE { $value } ELSE IF $input != NONE { $input } ELSE IF \
		 object::remove($d, [') AND string::contains($v, 'time::floor(time::now(), '); \
		 LET $on_update_digits = IF $on_update { $digits[string::split(string::split($v, \
		 'time::floor(time::now(), ')[1], ')')[0]] } ELSE { NONE }; \
		 LET $extra = IF $seq { 'auto_increment' } ELSE IF $f.computed != NONE { 'VIRTUAL \
		 GENERATED' } ELSE IF $d != NONE AND !($str OR $num OR $bool) { 'DEFAULT_GENERATED' } \
		 ELSE { '' }; \
		 RETURN { Field: $name, \
		 Type: IF array::len($core) = 1 { { int: 'bigint', float: 'double', number: 'double', \
		 decimal: 'decimal(65,30)', string: 'text', bool: 'tinyint(1)', datetime: 'datetime', \
		 duration: 'time', uuid: 'char(36)', bytes: 'blob', object: 'json', array: 'json', set: \
		 'json', geometry: 'json', point: 'json', line: 'json', polygon: 'json', multipoint: \
		 'json', multiline: 'json', multipolygon: 'json', collection: 'json' }[$base] ?? 'text' \
		 } ELSE { 'text' }, \
		 Null: IF array::len($core) < array::len($kinds) OR $base = 'any' { 'YES' } ELSE { 'NO' \
		 }, \
		 Key: IF ($raw_name = 'id' AND $rid_col != NONE AND array::len($pk) = 0) OR \
		 array::any($pk, |$i| $f.name IN $i.cols.map(|$c| $collation_col($c) ?? $c)) { 'PRI' } \
		 ELSE IF array::any($info.indexes, |$i| $i.index = 'UNIQUE' AND $i.cols.map(|$c| \
		 $collation_col($c) ?? $c) = [$f.name]) { 'UNI' } ELSE IF array::any($info.indexes, \
		 |$i| ($collation_col($i.cols[0]) ?? $i.cols[0]) = $f.name) { 'MUL' } ELSE { '' }, \
		 Default: IF $d = NONE OR $seq { NULL } ELSE IF $str { string::slice($d, 1, \
		 string::len($d) - 1) } ELSE IF $num { string::replace($d, <regex> '(f|dec)$', '') } \
		 ELSE IF $bool { IF $d = 'true' { '1' } ELSE { '0' } } ELSE IF $d = 'time::now()' { \
		 'CURRENT_TIMESTAMP' } ELSE IF $now_digits != NONE { IF $now_digits = 0 { \
		 'CURRENT_TIMESTAMP' } ELSE { 'CURRENT_TIMESTAMP(' + <string>$now_digits + ')' } } ELSE \
		 { $d }, \
		 Extra: IF $on_update_digits = NONE { $extra } ELSE { string::trim($extra + ' on update \
		 CURRENT_TIMESTAMP' + IF $on_update_digits > 0 { '(' + <string>$on_update_digits + ')' } \
		 ELSE { '' }) }",
	);
	if full {
		write!(
			out,
			", Collation: IF array::len($core) = 1 AND $base = 'string' {{ \
			 (IF $holds {{ (SELECT VALUE IF kind = 'column-collation' AND version = 1 AND table = \
			 {text} AND type::is_string(payload.collation) {{ payload.collation }} ELSE {{ NONE }} \
			 FROM type::record({metadata}, ['collation', {text}, $name]))[0] }} ELSE {{ NONE }}) \
			 ?? {default_collation} }} ELSE {{ NULL }}, \
			 Privileges: 'select,insert,update,references', Comment: $f.comment ?? ''",
			metadata = surql_string(crate::metadata_table::NAME),
			text = surql_string(name),
			default_collation = surql_string(MYSQL_DEFAULT_COLLATION),
		)?;
	}
	out.push_str(
		" }; }); \
		 LET $ordered = IF array::len($ord_cols) > 0 { \
		 array::concat($ord_cols.map(|$c| $rows.filter(|$r| $r.Field = $c)[0]).filter(|$r| $r != \
		 NONE), $rows.filter(|$r| $r.Field NOT IN $ord_cols)) \
		 } ELSE { $rows }; \
		 RETURN $ordered",
	);
	push_like_filter(out, "$r", "$r.Field", like, true)?;
	out.push_str("; }");
	Ok(())
}

/// `SHOW CREATE TABLE`: one row holding the table's name and its definition. When `ddl` is
/// supplied (rendered from the loaded table schema), it is returned as the MySQL `CREATE TABLE`
/// statement while still enforcing the database guard, hidden-metadata refusal, and runtime
/// `INFO FOR TABLE` existence and permission checks.
pub fn translate_create_table_with_ddl(
	table: &QualifiedName,
	ddl: Option<&str>,
	out: &mut String,
) -> Result<(), ShowError> {
	let name = begin_table_block(table, out)?;
	if let Some(ddl) = ddl {
		write!(
			out,
			"LET $_info = INFO FOR TABLE {ident}; RETURN [{{ Table: {text}, 'Create Table': \
			 {ddl_text} }}]; }}",
			ident = surql_ident(name),
			text = surql_string(name),
			ddl_text = surql_string(ddl),
		)?;
	} else {
		write!(
			out,
			"LET $info = INFO FOR TABLE {ident}; RETURN [{{ Table: {text}, 'Create Table': \
			 array::join(array::concat([(INFO FOR DB).tables[{text}]], \
			 object::values($info.fields), object::values($info.indexes), \
			 object::values($info.events)), ';\\n') }}]; }}",
			ident = surql_ident(name),
			text = surql_string(name),
		)?;
	}
	Ok(())
}

/// `SHOW CREATE TABLE` fallback when no rendered MySQL DDL is supplied.
fn translate_create_table(table: &QualifiedName, out: &mut String) -> Result<(), ShowError> {
	translate_create_table_with_ddl(table, None, out)
}

/// `SHOW CREATE VIEW`: verifies the relation exists and is a view (throwing `'<name>' is not VIEW`
/// otherwise), then returns the four MySQL `SHOW CREATE VIEW` columns.
pub fn translate_create_view_with_ddl(
	view: &QualifiedName,
	ddl: Option<&str>,
	out: &mut String,
) -> Result<(), ShowError> {
	let name = begin_table_block(view, out)?;
	let backtick_name = format!("`{}`", name.replace('`', "``"));
	if let Some(ddl) = ddl {
		write!(
			out,
			"LET $def = (INFO FOR DB).tables[{text}]; \
			 IF $def = NONE {{ THROW {not_view} }}; \
			 RETURN [{{ View: {text}, 'Create View': {ddl_text}, character_set_client: 'utf8mb4', \
			 collation_connection: {collation} }}]; }}",
			text = surql_string(name),
			not_view = surql_string(&format!("'{name}' is not VIEW")),
			ddl_text = surql_string(ddl),
			collation = surql_string(MYSQL_DEFAULT_COLLATION),
		)?;
	} else {
		write!(
			out,
			"LET $def = (INFO FOR DB).tables[{text}]; \
			 IF !string::contains($def, ' AS SELECT ') {{ THROW {not_view} }}; \
			 LET $_info = INFO FOR TABLE {ident}; \
			 LET $raw_body = string::slice($def, string::len(string::split($def, ' AS SELECT ')[0]) \
			 + 4); \
			 LET $body = string::split($raw_body, ' PERMISSIONS ')[0]; \
			 RETURN [{{ View: {text}, 'Create View': {prefix} + $body, character_set_client: \
			 'utf8mb4', collation_connection: {collation} }}]; }}",
			text = surql_string(name),
			not_view = surql_string(&format!("'{name}' is not VIEW")),
			ident = surql_ident(name),
			prefix = surql_string(&format!(
				"CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW \
				 {backtick_name} AS "
			)),
			collation = surql_string(MYSQL_DEFAULT_COLLATION),
		)?;
	}
	Ok(())
}

fn translate_create_view(view: &QualifiedName, out: &mut String) -> Result<(), ShowError> {
	translate_create_view_with_ddl(view, None, out)
}

/// `SHOW CREATE DATABASE [IF NOT EXISTS] <db>`: checks that `<db>` exists in the namespace and
/// returns the standard MySQL `CREATE DATABASE` DDL string.
fn translate_create_database(
	if_not_exists: bool,
	database: &str,
	out: &mut String,
) -> Result<(), ShowError> {
	let escaped_db = database.replace('`', "``");
	let if_clause = if if_not_exists {
		"/*!32312 IF NOT EXISTS*/ "
	} else {
		""
	};
	let ddl = format!(
		"CREATE DATABASE {if_clause}`{escaped_db}` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE \
		 {MYSQL_DEFAULT_COLLATION} */ /*!80016 DEFAULT ENCRYPTION='N' */"
	);
	write!(
		out,
		"{{ IF (INFO FOR NS).databases[{db}] = NONE {{ THROW {missing} }}; RETURN [{{ Database: \
		 {db}, 'Create Database': {ddl_text} }}]; }}",
		db = surql_string(database),
		missing = surql_string(&format!("Unknown database '{database}'")),
		ddl_text = surql_string(&ddl),
	)?;
	Ok(())
}

/// The escapes the printer of a field's name writes inside a quoted name besides the escaped
/// backslash: the quote and the characters that have a spelling of their own. SurrealQL reads each
/// of them back into the character it stands for.
const NAME_ESCAPES: [&str; 7] = ["\\`", "\\0", "\\r", "\\t", "\\n", "\\u{8}", "\\f"];

/// The SurrealQL closure that gives the name of a column from the text `INFO FOR TABLE ...
/// STRUCTURE` writes for a field, or for a column of an index, and `NONE` for the text of a path
/// that is not a top-level field (`a.b`, `a[*]`, `` `a b`.c ``).
///
/// The text is the printer's: a name made of letters, digits and underscores that cannot begin
/// with a digit or be taken for a keyword is written as it is, and any other is written between
/// backticks with the backslash, the backtick and the characters of [`NAME_ESCAPES`] escaped.
/// The closure reads it back exactly, so a name compares equal to the one the `CREATE TABLE`
/// lowering holds (the one a client wrote), whichever characters it has. The escaped backslashes
/// are told apart before any other escape is read, so `\\n` is a backslash and an `n`, and
/// `\n` is a line feed.
///
/// Every place that reads a name out of that text goes through this one reader. Two texts of the
/// same catalog are equal exactly when the names are, so a comparison of texts with each other
/// needs no reading.
pub fn field_name_reader() -> String {
	let mut unescaped = String::from("$p");
	for escape in NAME_ESCAPES {
		unescaped = format!("string::replace({unescaped}, {}, '{escape}')", surql_string(escape));
	}
	format!(
		"|$t| IF string::matches($t, <regex> '^[A-Za-z_][A-Za-z0-9_]*$') {{ $t }} ELSE IF \
		 string::matches($t, <regex> {quoted}) {{ array::join(array::map(string::split(\
		 string::slice($t, 1, string::len($t) - 1), {pair}), |$p| {unescaped}), {single}) }} ELSE \
		 {{ NONE }}",
		quoted = surql_string(r"^`([^`\\]|\\.)*`$"),
		pair = surql_string("\\\\"),
		single = surql_string("\\"),
	)
}

/// Bind [`field_name_reader`] to `$field_name` for the statements that follow.
fn push_field_name_reader(out: &mut String) {
	out.push_str("LET $field_name = ");
	out.push_str(&field_name_reader());
	out.push_str("; ");
}

/// Bind `$collation_col`, which extracts the raw field text out of a collation sort-key index
/// entry `EXPRESSION (string::collation_key(<field>, '<mode>'))`, and returns `NONE` for any
/// other column or expression entry.
fn push_collation_col_reader(out: &mut String) -> Result<(), ShowError> {
	write!(
		out,
		"LET $collation_col = |$c| IF string::starts_with($c, 'EXPRESSION (') AND \
		 string::ends_with($c, ')') AND string::matches(string::slice($c, 12, string::len($c) - \
		 1), <regex> {pat}) {{ string::replace(string::slice($c, 34, string::len($c) - 2), \
		 <regex> {tail}, '') }} ELSE {{ NONE }}; ",
		pat = surql_string(r"^string::collation_key\(.+, '(ai_ci|as_ci|as_cs|binary)(_pad)?'\)$"),
		tail = surql_string(r", '(ai_ci|as_ci|as_cs|binary)(_pad)?'$"),
	)?;
	Ok(())
}

/// The condition, on the index `$i` of `INFO FOR TABLE ... STRUCTURE`, that holds when `$i` is the
/// primary key of `table`: [`is_primary_key_index`](crate::index_names::is_primary_key_index)
/// written in SurrealQL. The columns of an index are listed as SurrealQL writes a field, so each
/// is read back into the name the `CREATE TABLE` lowering builds the index's name from
/// ([`push_field_name_reader`]); an index that holds anything but plain fields is not the primary
/// key. It reads `$field_name` and `$collation_col`.
fn is_primary_index(table: &str) -> String {
	format!(
		"($i.index = 'UNIQUE' AND array::all($i.cols, |$c| $field_name($collation_col($c) ?? $c) \
		 != NONE) AND $i.name = {prefix} + array::join($i.cols.map(|$c| \
		 $field_name($collation_col($c) ?? $c)), '_') + '_pk')",
		prefix = surql_string(&format!("{table}_")),
	)
}

/// `SHOW INDEX`: a row per column of each index, `PRIMARY` first. The primary key is the index
/// `CREATE TABLE ... PRIMARY KEY` makes for it ([`index_names`](crate::index_names)). The engine
/// indexes that hold the columns of one `FULLTEXT` index are listed as that index: a row of the
/// table of the SQL metadata rows, read by the key of each index, says which index an engine index
/// is a member of and at which position, and a database without that table has no such index.
fn translate_index(table: &QualifiedName, out: &mut String) -> Result<(), ShowError> {
	let name = begin_table_block(table, out)?;
	push_field_name_reader(out);
	push_collation_col_reader(out)?;
	write!(out, "LET $info = INFO FOR TABLE {} STRUCTURE; ", surql_ident(name))?;
	write!(
		out,
		"LET $holds = (INFO FOR DB).tables[{metadata}] != NONE; \
		 LET $rid_row = IF $holds {{ (SELECT * FROM type::record({metadata}, ['table', {text}, \
		 {text}]))[0] }} ELSE {{ NONE }}; \
		 LET $raw_rid = IF $rid_row != NONE AND $rid_row.kind = 'record-id-column' AND \
		 $rid_row.version = 1 AND $rid_row.table = {text} AND \
		 type::is_string($rid_row.payload.column) {{ $rid_row.payload.column }} ELSE {{ NONE }}; \
		 LET $detached = $raw_rid = ''; \
		 LET $rid_col = IF $detached {{ NONE }} ELSE {{ $raw_rid }}; \
		 LET $nullable = $info.fields.filter(|$f| array::any(string::split($f.kind ?? 'any', ' | \
		 '), |$k| $k IN ['none', 'null', 'any'])).map(|$f| $f.name); \
		 LET $rows = array::flatten($info.indexes.map(|$i| {{ \
		 LET $r = IF $holds {{ (SELECT * FROM type::record({metadata}, ['index', {text}, \
		 $i.name]))[0] }} ELSE {{ NONE }}; \
		 LET $m = IF $r != NONE AND $r.kind = 'fulltext-member' AND $r.version = 1 AND \
		 $r.table = {text} AND $r.name = $i.name AND type::is_string($r.payload.index) AND \
		 type::is_int($r.payload.position) AND $r.payload.position >= 0 {{ $r.payload }} ELSE \
		 {{ NONE }}; \
		 RETURN $i.cols.map(|$c| {{ \
		 LET $is_expr = string::starts_with($c, 'EXPRESSION (') AND string::ends_with($c, ')'); \
		 LET $coll_raw = $collation_col($c); \
		 LET $effective = $coll_raw ?? $c; \
		 LET $expr_inner = IF $is_expr AND $coll_raw = NONE {{ string::slice($c, 12, \
		 string::len($c) - 1) }} ELSE {{ NONE }}; \
		 RETURN {{ Table: {text}, \
		 Non_unique: IF $i.index = 'UNIQUE' {{ 0 }} ELSE {{ 1 }}, \
		 Key_name: IF {primary_index} {{ {primary} }} ELSE IF $m != NONE {{ $m.index }} ELSE {{ \
		 $i.name }}, \
		 Seq_in_index: IF $m != NONE {{ $m.position + 1 }} ELSE {{ \
		 array::find_index($i.cols, $c) + 1 }}, \
		 Column_name: IF $expr_inner != NONE {{ NULL }} ELSE IF $detached AND \
		 ($field_name($effective) ?? $effective) = '__sql_id' {{ 'id' }} ELSE IF \
		 ($field_name($effective) ?? $effective) = 'id' AND $rid_col != NONE {{ $rid_col }} ELSE \
		 {{ $field_name($effective) ?? $effective }}, \
		 Collation: IF $m != NONE {{ NULL }} ELSE {{ 'A' }}, \
		 Cardinality: NULL, Sub_part: NULL, Packed: NULL, \
		 Null: IF $effective IN $nullable {{ 'YES' }} ELSE {{ '' }}, \
		 Index_type: IF $i.index = '' OR $i.index = 'UNIQUE' {{ 'BTREE' }} ELSE {{ \
		 string::uppercase(string::split($i.index, ' ')[0]) }}, \
		 Comment: '', Index_comment: IF $m != NONE {{ '' }} ELSE {{ $i.comment ?? '' }}, \
		 Visible: 'YES', \
		 Expression: IF $expr_inner != NONE {{ $expr_inner }} ELSE {{ NULL }} }}; }}); }})); \
		 LET $pk_rows = $rows.filter(|$r| $r.Key_name = {primary}); \
		 LET $rid_pk = IF array::len($pk_rows) = 0 AND $rid_col != NONE {{ [{{ Table: {text}, \
		 Non_unique: 0, Key_name: {primary}, Seq_in_index: 1, Column_name: $rid_col, Collation: \
		 'A', Cardinality: NULL, Sub_part: NULL, Packed: NULL, Null: '', Index_type: 'BTREE', \
		 Comment: '', Index_comment: '', Visible: 'YES', Expression: NULL }}] }} ELSE {{ [] }}; \
		 RETURN array::concat(array::concat($rid_pk, $pk_rows), \
		 $rows.filter(|$r| $r.Key_name != {primary})); }}",
		metadata = surql_string(crate::metadata_table::NAME),
		text = surql_string(name),
		primary_index = is_primary_index(name),
		primary = surql_string(PRIMARY),
	)?;
	Ok(())
}

/// Open a block that reads the catalog for `table`, and return the table's name. The block
/// refuses, as MySQL does, a table that does not exist or that a database other than the
/// session's qualifies; the caller finishes the block.
fn begin_table_block<'a>(table: &'a QualifiedName, out: &mut String) -> Result<&'a str, ShowError> {
	let (database, name) = match table.parts.as_slice() {
		[name] => (None, name.as_str()),
		[database, name] => (Some(database.as_str()), name.as_str()),
		[] => return Err(ShowError::Invalid("empty table name".to_string())),
		parts => {
			return Err(ShowError::Unsupported(format!(
				"database qualification depth not supported: {}",
				parts.join(".")
			)));
		}
	};
	out.push_str("{ ");
	if let Some(database) = database {
		push_database_guard(out, database, &table.parts.join("."))?;
	}
	// The table of the SQL metadata rows is answered for as a table that is not there.
	let missing = if name == crate::metadata_table::NAME {
		"true".to_owned()
	} else {
		format!("(INFO FOR DB).tables[{}] = NONE", surql_string(name))
	};
	write!(
		out,
		"IF {missing} {{ THROW {message} }}; ",
		message = surql_string(&format!("Table '{name}' doesn't exist")),
	)?;
	Ok(name)
}

/// Make the block refuse unless the session's database is `database`, whose name matches in
/// any case. `qualified` is what the statement wrote, for the refusal.
fn push_database_guard(out: &mut String, database: &str, qualified: &str) -> Result<(), ShowError> {
	write!(
		out,
		"IF string::lowercase(session::db() ?? '') != string::lowercase({database}) {{ THROW \
		 {message} }}; ",
		database = surql_string(database),
		message = surql_string(&format!("cross-database queries not supported: {qualified}")),
	)?;
	Ok(())
}

/// `RETURN [{ Variable_name: <name>, Value: <value> }, ...]` over the variables of the server, in
/// ascending order of name. A value is listed as MySQL lists it: a switch as `ON` or `OFF` and a
/// number as its text. `foreign_key_checks_off` lists the session's `foreign_key_checks` as `OFF`,
/// and `sql_mode` and `lock_wait_timeout` are the session's `sql_mode` and
/// `innodb_lock_wait_timeout`, which are listed in place of the server's when given.
fn push_variables(
	out: &mut String,
	foreign_key_checks_off: bool,
	sql_mode: Option<&str>,
	lock_wait_timeout: Option<i64>,
) -> Result<(), ShowError> {
	out.push_str("RETURN [");
	for (i, (name, variable)) in mysql_system_variables().iter().enumerate() {
		if i > 0 {
			out.push_str(", ");
		}
		let listed = if foreign_key_checks_off && *name == "foreign_key_checks" {
			"OFF".to_owned()
		} else if let Some(seconds) = lock_wait_timeout
			&& *name == "innodb_lock_wait_timeout"
		{
			seconds.to_string()
		} else if let Some(mode) = sql_mode
			&& *name == "sql_mode"
		{
			mode.to_owned()
		} else {
			variable.listed()
		};
		write!(
			out,
			"{{ Variable_name: {}, Value: {} }}",
			surql_string(name),
			surql_string(&listed)
		)?;
	}
	out.push(']');
	Ok(())
}

/// Drop from a listing of the tables of the database, whose element named `subject` is the table
/// the variable `var` stands for, the SQL metadata table ([`crate::metadata_table::NAME`]) and
/// session temporary backing tables ([`crate::metadata_table::TEMP_TABLE_PREFIX`]), neither of
/// which is listed by MySQL `SHOW TABLES` / `SHOW TABLE STATUS`.
fn push_unlisted_filter(out: &mut String, var: &str, subject: &str) -> Result<(), ShowError> {
	write!(
		out,
		".filter(|{var}| {subject} != {} AND !string::starts_with({subject}, {}))",
		surql_string(crate::metadata_table::NAME),
		surql_string(crate::metadata_table::TEMP_TABLE_PREFIX),
	)?;
	Ok(())
}

/// `.filter(|<var>| string::matches(<subject>, <pattern>))` for a `LIKE` pattern, ignoring case
/// where `insensitive` is set, and nothing without a pattern. `subject` is the text of `var` that
/// the pattern is matched against.
fn push_like_filter(
	out: &mut String,
	var: &str,
	subject: &str,
	like: Option<&str>,
	insensitive: bool,
) -> Result<(), ShowError> {
	if let Some(pattern) = like {
		let regex = like_to_regex(pattern, insensitive)?;
		write!(
			out,
			".filter(|{var}| string::matches({subject}, <regex> {}))",
			surql_string(&regex)
		)?;
	}
	Ok(())
}

/// The regular expression that matches exactly what a MySQL `LIKE` pattern matches: `%` is any
/// run of characters, `_` any one, a backslash makes the next character literal, a backslash that
/// ends the pattern has nothing to escape and stands for itself, and every other character
/// stands for itself. A pattern is refused beyond [`MAX_LIKE_PATTERN_CHARS`].
fn like_to_regex(pattern: &str, insensitive: bool) -> Result<String, ShowError> {
	if pattern.chars().count() > MAX_LIKE_PATTERN_CHARS {
		return Err(ShowError::Unsupported(format!(
			"LIKE pattern longer than {MAX_LIKE_PATTERN_CHARS} characters"
		)));
	}
	let mut regex = String::from(if insensitive {
		"(?is)^"
	} else {
		"(?s)^"
	});
	let mut chars = pattern.chars().peekable();
	while let Some(c) = chars.next() {
		match c {
			'%' => {
				while chars.peek() == Some(&'%') {
					chars.next();
				}
				regex.push_str(".*");
			}
			'_' => regex.push('.'),
			'\\' => push_literal(&mut regex, chars.next().unwrap_or('\\')),
			c => push_literal(&mut regex, c),
		}
	}
	regex.push('$');
	Ok(regex)
}

fn push_literal(regex: &mut String, c: char) {
	if "\\.+*?()|[]{}^$#&-~".contains(c) {
		regex.push('\\');
	}
	regex.push(c);
}
