//! The relations of MySQL's `information_schema` that a statement of the MySQL dialect reads.
//!
//! PostgreSQL and MySQL both have `information_schema.tables`, `.views`, `.schemata`, `.columns`
//! and `.table_constraints`, with different columns and different rows, so the MySQL binder
//! resolves these relations (and the ones only MySQL has: `statistics`, `key_column_usage`,
//! `referential_constraints`, `check_constraints`, `routines`) to the schema [`SCHEMA`] instead of
//! `information_schema`, and the system relations of PostgreSQL stay as they are. A client of
//! MySQL reads these to find out what a database holds: whether a schema exists, which tables and
//! views it has, which columns, keys and indexes each has, and which of them to drop.
//!
//! Every relation is described by the facts the planner holds of the database the statement runs
//! in: the tables and views
//! [`BinderCatalog::all_tables`](crate::catalog::BinderCatalog::all_tables) lists, which are the
//! ones a session may read with `INFO FOR DB`. The rows say nothing of any other database, so
//! `TABLE_SCHEMA` is always the name of the database the statement runs in, which is also what
//! `SELECT DATABASE()` answers.
//!
//! What the engine does not keep is not invented. `VIEW_DEFINITION` is `NULL`, because MySQL
//! words it as its own normalised `SELECT` and the engine keeps the definition of a view as
//! SurrealQL. `CREATE_TIME`, `UPDATE_TIME`, `CHECK_TIME`, `AUTO_INCREMENT` and `CHECKSUM` are
//! `NULL` and the sizes and the row count are `0`, as `SHOW TABLE STATUS` answers them. A column's
//! `COLUMN_DEFAULT` is `NULL` and its `COLUMN_COMMENT` and `GENERATION_EXPRESSION` are empty: the
//! planner's description of a column holds neither. An index has no `CARDINALITY`, `SUB_PART` or
//! `COMMENT`, as `SHOW INDEX` answers.
//!
//! Column names are lower case here, as the planner folds every identifier of this dialect. The
//! names a client sees are upper case, as MySQL 8 names the columns of the information schema;
//! the wire layer applies them through [`column_name`].

use surrealdb_expr::expr::logical::{LogicalExpr, LogicalLiteral};
use surrealdb_mysql::index_names::{PRIMARY, is_primary_key_index};
use surrealdb_mysql::system_vars::{MYSQL_DEFAULT_COLLATION, mysql_system_variables};
use surrealdb_strand::Strand;

use super::{
	ColumnInfo, EnumRef, EnumShape, IndexInfo, ReferentialAction, RelationKind, TableSchema,
};
use crate::reported_type::mysql_reported_type;

/// The schema the MySQL binder resolves `information_schema.<relation>` to for the relations of
/// this module. The name cannot be mistaken for a database a client creates, and a statement that
/// names it gets the same relations.
pub const SCHEMA: &str = "information_schema (mysql)";

/// The schema the MySQL binder resolves `performance_schema.<relation>` to.
pub const PERF_SCHEMA: &str = "performance_schema (mysql)";

/// The name MySQL gives its information schema.
const INFORMATION_SCHEMA: &str = "information_schema";

/// The character set and collation of the information schema in MySQL 8.
const INFORMATION_SCHEMA_CHARSET: &str = "utf8mb3";
const INFORMATION_SCHEMA_COLLATION: &str = "utf8mb3_general_ci";

/// The collation a string column declared with none compares by: its text, byte for byte.
const BINARY_COLLATION: &str = "utf8mb4_bin";

/// The character set that goes with [`MYSQL_DEFAULT_COLLATION`].
const DEFAULT_CHARSET: &str = "utf8mb4";

/// A column of a relation: its name and the SQL type the wire reports it as.
type Column = (&'static str, &'static str);

const SCHEMATA: &[Column] = &[
	("catalog_name", "varchar"),
	("schema_name", "varchar"),
	("default_character_set_name", "varchar"),
	("default_collation_name", "varchar"),
	("sql_path", "varchar"),
	("default_encryption", "varchar"),
];

const TABLES: &[Column] = &[
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("table_type", "varchar"),
	("engine", "varchar"),
	("version", "int4"),
	("row_format", "varchar"),
	("table_rows", "int8"),
	("avg_row_length", "int8"),
	("data_length", "int8"),
	("max_data_length", "int8"),
	("index_length", "int8"),
	("data_free", "int8"),
	("auto_increment", "int8"),
	("create_time", "timestamp"),
	("update_time", "timestamp"),
	("check_time", "timestamp"),
	("table_collation", "varchar"),
	("checksum", "int8"),
	("create_options", "varchar"),
	("table_comment", "varchar"),
];

const VIEWS: &[Column] = &[
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("view_definition", "text"),
	("check_option", "varchar"),
	("is_updatable", "varchar"),
	("definer", "varchar"),
	("security_type", "varchar"),
	("character_set_client", "varchar"),
	("collation_connection", "varchar"),
];

const COLUMNS: &[Column] = &[
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("column_name", "varchar"),
	("ordinal_position", "int4"),
	("column_default", "text"),
	("is_nullable", "varchar"),
	("data_type", "text"),
	("character_maximum_length", "int8"),
	("character_octet_length", "int8"),
	("numeric_precision", "int8"),
	("numeric_scale", "int8"),
	("datetime_precision", "int4"),
	("character_set_name", "varchar"),
	("collation_name", "varchar"),
	("column_type", "text"),
	("column_key", "varchar"),
	("extra", "varchar"),
	("privileges", "varchar"),
	("column_comment", "text"),
	("generation_expression", "text"),
	("srs_id", "int4"),
];

const STATISTICS: &[Column] = &[
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("non_unique", "int4"),
	("index_schema", "varchar"),
	("index_name", "varchar"),
	("seq_in_index", "int4"),
	("column_name", "varchar"),
	("collation", "varchar"),
	("cardinality", "int8"),
	("sub_part", "int8"),
	("packed", "varchar"),
	("nullable", "varchar"),
	("index_type", "varchar"),
	("comment", "varchar"),
	("index_comment", "varchar"),
	("is_visible", "varchar"),
	("expression", "text"),
];

const KEY_COLUMN_USAGE: &[Column] = &[
	("constraint_catalog", "varchar"),
	("constraint_schema", "varchar"),
	("constraint_name", "varchar"),
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("column_name", "varchar"),
	("ordinal_position", "int4"),
	("position_in_unique_constraint", "int4"),
	("referenced_table_schema", "varchar"),
	("referenced_table_name", "varchar"),
	("referenced_column_name", "varchar"),
];

const REFERENTIAL_CONSTRAINTS: &[Column] = &[
	("constraint_catalog", "varchar"),
	("constraint_schema", "varchar"),
	("constraint_name", "varchar"),
	("unique_constraint_catalog", "varchar"),
	("unique_constraint_schema", "varchar"),
	("unique_constraint_name", "varchar"),
	("match_option", "varchar"),
	("update_rule", "varchar"),
	("delete_rule", "varchar"),
	("table_name", "varchar"),
	("referenced_table_name", "varchar"),
];

const TABLE_CONSTRAINTS: &[Column] = &[
	("constraint_catalog", "varchar"),
	("constraint_schema", "varchar"),
	("constraint_name", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("constraint_type", "varchar"),
	("enforced", "varchar"),
];

const CHECK_CONSTRAINTS: &[Column] = &[
	("constraint_catalog", "varchar"),
	("constraint_schema", "varchar"),
	("constraint_name", "varchar"),
	("check_clause", "text"),
];

/// `information_schema.ROUTINES`, which lists no row: a database made over the wire holds no stored
/// routine, and the engine's functions are not MySQL's.
const ROUTINES: &[Column] = &[
	("specific_name", "varchar"),
	("routine_catalog", "varchar"),
	("routine_schema", "varchar"),
	("routine_name", "varchar"),
	("routine_type", "varchar"),
	("data_type", "text"),
	("character_maximum_length", "int8"),
	("character_octet_length", "int8"),
	("numeric_precision", "int8"),
	("numeric_scale", "int8"),
	("datetime_precision", "int4"),
	("character_set_name", "varchar"),
	("collation_name", "varchar"),
	("dtd_identifier", "text"),
	("routine_body", "varchar"),
	("routine_definition", "text"),
	("external_name", "varchar"),
	("external_language", "varchar"),
	("parameter_style", "varchar"),
	("is_deterministic", "varchar"),
	("sql_data_access", "varchar"),
	("sql_path", "varchar"),
	("security_type", "varchar"),
	("created", "timestamp"),
	("last_altered", "timestamp"),
	("sql_mode", "varchar"),
	("routine_comment", "text"),
	("definer", "varchar"),
	("character_set_client", "varchar"),
	("collation_connection", "varchar"),
	("database_collation", "varchar"),
];

const FILES: &[Column] = &[
	("file_id", "int8"),
	("file_name", "varchar"),
	("file_type", "varchar"),
	("tablespace_name", "varchar"),
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("logfile_group_name", "varchar"),
	("logfile_group_number", "int8"),
	("engine", "varchar"),
	("fulltext_keys", "varchar"),
	("deleted_rows", "int8"),
	("update_count", "int8"),
	("free_extents", "int8"),
	("total_extents", "int8"),
	("extent_size", "int8"),
	("initial_size", "int8"),
	("maximum_size", "int8"),
	("autoextend_size", "int8"),
	("creation_time", "timestamp"),
	("last_update_time", "timestamp"),
	("last_access_time", "timestamp"),
	("recover_time", "int8"),
	("transaction_counter", "int8"),
	("version", "int8"),
	("row_format", "varchar"),
	("table_rows", "int8"),
	("avg_row_length", "int8"),
	("data_length", "int8"),
	("max_data_length", "int8"),
	("index_length", "int8"),
	("data_free", "int8"),
	("create_time", "timestamp"),
	("update_time", "timestamp"),
	("check_time", "timestamp"),
	("checksum", "int8"),
	("status", "varchar"),
	("extra", "varchar"),
];

const PARTITIONS: &[Column] = &[
	("table_catalog", "varchar"),
	("table_schema", "varchar"),
	("table_name", "varchar"),
	("partition_name", "varchar"),
	("subpartition_name", "varchar"),
	("partition_ordinal_position", "int4"),
	("subpartition_ordinal_position", "int4"),
	("partition_method", "varchar"),
	("subpartition_method", "varchar"),
	("partition_expression", "text"),
	("subpartition_expression", "text"),
	("partition_description", "text"),
	("table_rows", "int8"),
	("avg_row_length", "int8"),
	("data_length", "int8"),
	("max_data_length", "int8"),
	("index_length", "int8"),
	("data_free", "int8"),
	("create_time", "timestamp"),
	("update_time", "timestamp"),
	("check_time", "timestamp"),
	("checksum", "int8"),
	("partition_comment", "text"),
	("nodegroup", "varchar"),
	("tablespace_name", "varchar"),
];

const TRIGGERS: &[Column] = &[
	("trigger_catalog", "varchar"),
	("trigger_schema", "varchar"),
	("trigger_name", "varchar"),
	("event_manipulation", "varchar"),
	("event_object_catalog", "varchar"),
	("event_object_schema", "varchar"),
	("event_object_table", "varchar"),
	("action_order", "int4"),
	("action_condition", "text"),
	("action_statement", "text"),
	("action_orientation", "varchar"),
	("action_timing", "varchar"),
	("action_reference_old_table", "varchar"),
	("action_reference_new_table", "varchar"),
	("action_reference_old_row", "varchar"),
	("action_reference_new_row", "varchar"),
	("created", "timestamp"),
	("sql_mode", "varchar"),
	("definer", "varchar"),
	("character_set_client", "varchar"),
	("collation_connection", "varchar"),
	("database_collation", "varchar"),
];

const ENGINES: &[Column] = &[
	("engine", "varchar"),
	("support", "varchar"),
	("comment", "varchar"),
	("transactions", "varchar"),
	("xa", "varchar"),
	("savepoints", "varchar"),
];

const COLLATIONS: &[Column] = &[
	("collation_name", "varchar"),
	("character_set_name", "varchar"),
	("id", "int8"),
	("is_default", "varchar"),
	("is_compiled", "varchar"),
	("sortlen", "int4"),
	("pad_attribute", "varchar"),
];

const CHARACTER_SETS: &[Column] = &[
	("character_set_name", "varchar"),
	("default_collate_name", "varchar"),
	("description", "varchar"),
	("maxlen", "int4"),
];

const PERF_VARIABLES: &[Column] = &[("variable_name", "varchar"), ("variable_value", "varchar")];

const PERF_THREADS: &[Column] = &[
	("thread_id", "int8"),
	("name", "varchar"),
	("type", "varchar"),
	("processlist_id", "int8"),
	("processlist_user", "varchar"),
	("processlist_host", "varchar"),
	("processlist_db", "varchar"),
	("processlist_command", "varchar"),
	("processlist_time", "int8"),
	("processlist_state", "varchar"),
	("processlist_info", "text"),
	("connection_type", "varchar"),
];

const PERF_EVENTS_TRANSACTIONS_CURRENT: &[Column] = &[
	("thread_id", "int8"),
	("event_id", "int8"),
	("end_event_id", "int8"),
	("event_name", "varchar"),
	("state", "varchar"),
	("trx_id", "int8"),
	("gtid", "varchar"),
	("xid_format_id", "int4"),
	("xid_gtrid", "varchar"),
	("xid_bqual", "varchar"),
	("xa_state", "varchar"),
	("source", "varchar"),
	("timer_start", "int8"),
	("timer_end", "int8"),
	("timer_wait", "int8"),
	("access_mode", "varchar"),
	("isolation_level", "varchar"),
	("autocommit", "varchar"),
	("number_of_savepoints", "int8"),
	("number_of_rollback_to_savepoint", "int8"),
	("number_of_release_savepoint", "int8"),
	("object_instance_begin", "int8"),
	("nesting_event_id", "int8"),
	("nesting_event_type", "varchar"),
];

fn columns_of(relation: &str) -> Option<&'static [Column]> {
	match relation {
		"schemata" => Some(SCHEMATA),
		"tables" => Some(TABLES),
		"views" => Some(VIEWS),
		"columns" => Some(COLUMNS),
		"statistics" => Some(STATISTICS),
		"key_column_usage" => Some(KEY_COLUMN_USAGE),
		"referential_constraints" => Some(REFERENTIAL_CONSTRAINTS),
		"table_constraints" => Some(TABLE_CONSTRAINTS),
		"check_constraints" => Some(CHECK_CONSTRAINTS),
		"routines" => Some(ROUTINES),
		"files" => Some(FILES),
		"partitions" => Some(PARTITIONS),
		"triggers" => Some(TRIGGERS),
		"engines" => Some(ENGINES),
		"collations" => Some(COLLATIONS),
		"character_sets" => Some(CHARACTER_SETS),
		_ => None,
	}
}

fn perf_columns_of(relation: &str) -> Option<&'static [Column]> {
	match relation {
		"session_variables" | "global_variables" | "session_status" | "global_status" => {
			Some(PERF_VARIABLES)
		}
		"threads" => Some(PERF_THREADS),
		"events_transactions_current" => Some(PERF_EVENTS_TRANSACTIONS_CURRENT),
		_ => None,
	}
}

/// Whether `relation` is one of the relations of the information schema that this module holds.
/// The relation is named as the planner folds it, in lower case.
pub fn is_relation(relation: &str) -> bool {
	columns_of(relation).is_some()
}

/// Whether `relation` is one of the supported `performance_schema` tables.
pub fn is_perf_relation(relation: &str) -> bool {
	perf_columns_of(relation).is_some()
}

/// Whether the rows of `relation` list the tables and views of the database, which the planner
/// reads for the statement only when it knows this.
pub fn lists_user_tables(relation: &str) -> bool {
	matches!(
		relation,
		"tables"
			| "views" | "columns"
			| "statistics"
			| "key_column_usage"
			| "referential_constraints"
			| "table_constraints"
			| "check_constraints"
	)
}

/// The columns of `relation`, which is closed: a name outside them is an error, as in MySQL.
pub fn schema(relation: &str) -> Option<TableSchema> {
	let columns = columns_of(relation)?;
	let table = TableSchema::new(
		relation,
		columns
			.iter()
			.enumerate()
			.map(|(ordinal, (name, ty))| ColumnInfo::new(*name, ordinal).with_type(*ty))
			.collect(),
	)
	.with_schema(SCHEMA)
	.as_closed();
	Some(table)
}

/// The columns of a `performance_schema` table.
pub fn perf_schema(relation: &str) -> Option<TableSchema> {
	let columns = perf_columns_of(relation)?;
	let table = TableSchema::new(
		relation,
		columns
			.iter()
			.enumerate()
			.map(|(ordinal, (name, ty))| ColumnInfo::new(*name, ordinal).with_type(*ty))
			.collect(),
	)
	.with_schema(PERF_SCHEMA)
	.as_closed();
	Some(table)
}

/// The name a client sees for the column `column` of `relation`: MySQL 8 names the columns of the
/// information schema in upper case whatever the statement writes. `None` when `relation` is not
/// one of this module's or has no such column.
pub fn column_name(relation: &str, column: &str) -> Option<String> {
	columns_of(relation)?
		.iter()
		.find(|(name, _)| name.eq_ignore_ascii_case(column))
		.map(|(name, _)| name.to_ascii_uppercase())
}

/// The rows of `relation` for a statement that runs in `database`, over the tables `user_tables`
/// of that database. `None` when `relation` is not one of this module's.
pub fn rows(
	relation: &str,
	user_tables: &[TableSchema],
	database: &str,
) -> Option<Vec<LogicalExpr>> {
	rows_with_other_databases(relation, user_tables, &[], database)
}

/// Like [`rows`], also including accessible sibling databases in the same namespace and their
/// tables so multi-database `INFORMATION_SCHEMA` introspection reflects every database the session
/// may view.
pub fn rows_with_other_databases(
	relation: &str,
	user_tables: &[TableSchema],
	other_databases: &[(String, Vec<TableSchema>)],
	database: &str,
) -> Option<Vec<LogicalExpr>> {
	let collect = |f: fn(&[TableSchema], &str) -> Vec<LogicalExpr>| -> Vec<LogicalExpr> {
		let mut out = f(user_tables, database);
		for (other_db, other_tables) in other_databases {
			if !other_db.eq_ignore_ascii_case(database) {
				out.extend(f(other_tables, other_db));
			}
		}
		out
	};
	match relation {
		"schemata" => Some(schemata_rows(database, other_databases)),
		"tables" => Some(collect(tables_rows)),
		"views" => Some(collect(views_rows)),
		"columns" => Some(collect(columns_rows)),
		"statistics" => Some(collect(statistics_rows)),
		"key_column_usage" => Some(collect(key_column_usage_rows)),
		"referential_constraints" => Some(collect(referential_constraints_rows)),
		"table_constraints" => Some(collect(table_constraints_rows)),
		"check_constraints" => Some(collect(check_constraints_rows)),
		"routines" | "files" | "partitions" | "triggers" => Some(Vec::new()),
		"engines" => Some(engines_rows()),
		"collations" => Some(collations_rows()),
		"character_sets" => Some(character_sets_rows()),
		_ => None,
	}
}

/// The rows of a `performance_schema` table.
pub fn perf_rows(relation: &str, database: &str) -> Option<Vec<LogicalExpr>> {
	match relation {
		"session_variables" | "global_variables" => Some(
			mysql_system_variables()
				.iter()
				.map(|(name, var)| {
					row(vec![
						("variable_name", text(name)),
						("variable_value", text(&var.listed())),
					])
				})
				.collect(),
		),
		"session_status" | "global_status" => Some(Vec::new()),
		"threads" => Some(vec![row(vec![
			("thread_id", int(1)),
			("name", text("thread/sql/one_connection")),
			("type", text("FOREGROUND")),
			("processlist_id", int(1)),
			("processlist_user", text("root")),
			("processlist_host", text("localhost")),
			("processlist_db", text(database)),
			("processlist_command", text("Query")),
			("processlist_time", int(0)),
			("processlist_state", text("executing")),
			("processlist_info", null()),
			("connection_type", text("TCP/IP")),
		])]),
		"events_transactions_current" => {
			use surrealdb_expr::expr::operator::BinaryOperator;
			use surrealdb_expr::expr::param::Param;

			let iso_expr = LogicalExpr::Binary {
				left: Box::new(LogicalExpr::Param(Param::from(
					crate::session_vars::MYSQL_TX_ISOLATION.to_owned(),
				))),
				op: BinaryOperator::Or,
				right: Box::new(text("REPEATABLE READ")),
			};
			Some(vec![row(vec![
				("thread_id", int(1)),
				("event_id", int(1)),
				("end_event_id", null()),
				("event_name", text("transaction")),
				("state", text("ACTIVE")),
				("trx_id", null()),
				("gtid", text("AUTOMATIC")),
				("xid_format_id", null()),
				("xid_gtrid", null()),
				("xid_bqual", null()),
				("xa_state", null()),
				("source", text("")),
				("timer_start", int(0)),
				("timer_end", int(0)),
				("timer_wait", int(0)),
				("access_mode", text("READ WRITE")),
				("isolation_level", iso_expr),
				("autocommit", text("NO")),
				("number_of_savepoints", int(0)),
				("number_of_rollback_to_savepoint", int(0)),
				("number_of_release_savepoint", int(0)),
				("object_instance_begin", int(0)),
				("nesting_event_id", null()),
				("nesting_event_type", null()),
			])])
		}
		_ => None,
	}
}

fn engines_rows() -> Vec<LogicalExpr> {
	vec![row(vec![
		("engine", text("InnoDB")),
		("support", text("DEFAULT")),
		("comment", text("Supports transactions, row-level locking, and foreign keys")),
		("transactions", text("YES")),
		("xa", text("NO")),
		("savepoints", text("YES")),
	])]
}

fn collations_rows() -> Vec<LogicalExpr> {
	[
		(MYSQL_DEFAULT_COLLATION, DEFAULT_CHARSET, 255, "Yes", "Yes", 0, "NO PAD"),
		("utf8mb4_0900_as_ci", DEFAULT_CHARSET, 305, "", "Yes", 0, "NO PAD"),
		("utf8mb4_0900_as_cs", DEFAULT_CHARSET, 278, "", "Yes", 0, "NO PAD"),
		("utf8mb4_unicode_ci", DEFAULT_CHARSET, 224, "", "Yes", 8, "PAD SPACE"),
		("utf8mb4_general_ci", DEFAULT_CHARSET, 45, "", "Yes", 1, "PAD SPACE"),
		("utf8mb4_bin", DEFAULT_CHARSET, 46, "", "Yes", 1, "PAD SPACE"),
		("binary", "binary", 63, "Yes", "Yes", 1, "NO PAD"),
	]
	.into_iter()
	.map(|(name, charset, id, is_default, is_compiled, sortlen, pad)| {
		row(vec![
			("collation_name", text(name)),
			("character_set_name", text(charset)),
			("id", int(id)),
			("is_default", text(is_default)),
			("is_compiled", text(is_compiled)),
			("sortlen", int(sortlen)),
			("pad_attribute", text(pad)),
		])
	})
	.collect()
}

fn character_sets_rows() -> Vec<LogicalExpr> {
	vec![
		row(vec![
			("character_set_name", text(DEFAULT_CHARSET)),
			("default_collate_name", text(MYSQL_DEFAULT_COLLATION)),
			("description", text("UTF-8 Unicode")),
			("maxlen", int(4)),
		]),
		row(vec![
			("character_set_name", text("binary")),
			("default_collate_name", text("binary")),
			("description", text("Binary pseudo charset")),
			("maxlen", int(1)),
		]),
	]
}

fn text(value: &str) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::String(Strand::from(value)))
}

fn int(value: i64) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Integer(value))
}

fn null() -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Null)
}

fn row(fields: Vec<(&'static str, LogicalExpr)>) -> LogicalExpr {
	LogicalExpr::Object(fields.into_iter().map(|(name, value)| (name.to_string(), value)).collect())
}

/// The information schema, the database the statement runs in, and any other accessible databases
/// in the same namespace.
fn schemata_rows(
	database: &str,
	other_databases: &[(String, Vec<TableSchema>)],
) -> Vec<LogicalExpr> {
	let schema = |name: &str, charset: &str, collation: &str| {
		row(vec![
			("catalog_name", text("def")),
			("schema_name", text(name)),
			("default_character_set_name", text(charset)),
			("default_collation_name", text(collation)),
			("sql_path", null()),
			("default_encryption", text("NO")),
		])
	};
	let mut rows =
		vec![schema(INFORMATION_SCHEMA, INFORMATION_SCHEMA_CHARSET, INFORMATION_SCHEMA_COLLATION)];
	if !database.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
		rows.push(schema(database, DEFAULT_CHARSET, MYSQL_DEFAULT_COLLATION));
	}
	for (other_db, _) in other_databases {
		if !other_db.eq_ignore_ascii_case(INFORMATION_SCHEMA)
			&& !other_db.eq_ignore_ascii_case(database)
		{
			rows.push(schema(other_db, DEFAULT_CHARSET, MYSQL_DEFAULT_COLLATION));
		}
	}
	rows
}

fn is_view(table: &TableSchema) -> bool {
	matches!(table.kind(), RelationKind::View | RelationKind::MaterializedView)
}

/// A row per table and view of the database, with the facts `SHOW TABLE STATUS` answers.
fn tables_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	user_tables
		.iter()
		.map(|table| {
			let view = is_view(table);
			let stored = |value: LogicalExpr| {
				if view {
					null()
				} else {
					value
				}
			};
			row(vec![
				("table_catalog", text("def")),
				("table_schema", text(database)),
				("table_name", text(&table.name)),
				(
					"table_type",
					text(if view {
						"VIEW"
					} else {
						"BASE TABLE"
					}),
				),
				("engine", stored(text("InnoDB"))),
				("version", stored(int(10))),
				("row_format", stored(text("Dynamic"))),
				("table_rows", stored(int(0))),
				("avg_row_length", stored(int(0))),
				("data_length", stored(int(0))),
				("max_data_length", stored(int(0))),
				("index_length", stored(int(0))),
				("data_free", stored(int(0))),
				("auto_increment", null()),
				("create_time", null()),
				("update_time", null()),
				("check_time", null()),
				("table_collation", stored(text(MYSQL_DEFAULT_COLLATION))),
				("checksum", null()),
				("create_options", stored(text(""))),
				(
					"table_comment",
					text(if view {
						"VIEW"
					} else {
						table.comment.as_deref().unwrap_or("")
					}),
				),
			])
		})
		.collect()
}

/// A row per view of the database.
fn views_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	user_tables
		.iter()
		.filter(|table| is_view(table))
		.map(|table| {
			let definition = if let Some(sv) = &table.sql_view {
				sv.sql.clone()
			} else {
				let cols = if table.columns.is_empty() {
					"*".to_owned()
				} else {
					table
						.columns
						.iter()
						.map(|c| format!("`{}`", c.name))
						.collect::<Vec<_>>()
						.join(",")
				};
				let from = if table.view_over.is_empty() {
					String::new()
				} else {
					let srcs = table
						.view_over
						.iter()
						.map(|s| format!("`{database}`.`{s}`"))
						.collect::<Vec<_>>()
						.join(",");
					format!(" from {srcs}")
				};
				format!("select {cols}{from}")
			};
			row(vec![
				("table_catalog", text("def")),
				("table_schema", text(database)),
				("table_name", text(&table.name)),
				("view_definition", text(&definition)),
				("check_option", text("NONE")),
				("is_updatable", text("NO")),
				("definer", text("root@%")),
				("security_type", text("DEFINER")),
				("character_set_client", text(DEFAULT_CHARSET)),
				("collation_connection", text(MYSQL_DEFAULT_COLLATION)),
			])
		})
		.collect()
}

fn count(value: Option<i64>) -> LogicalExpr {
	value.map_or_else(null, int)
}

/// Whether `index` is the primary key of `table`: the unique index `CREATE TABLE ... PRIMARY KEY`
/// makes for it, which [`surrealdb_mysql::index_names`] names after the table and the columns of
/// the key. An index of any other name, or a plain index, is not, whatever its name ends with.
///
/// The name is all that tells: the catalog records no primary key, so a unique index defined in
/// SurrealQL under exactly that name over exactly those columns is read as the primary key too.
fn is_primary(table: &TableSchema, index: &IndexInfo) -> bool {
	!index.is_partial()
		&& !index.has_exprs()
		&& is_primary_key_index(&table.name, &index.name, index.unique, &index.columns)
}

/// The name a client sees for `index` of `table`.
fn index_name<'a>(table: &TableSchema, index: &'a IndexInfo) -> &'a str {
	if is_primary(table, index) {
		PRIMARY
	} else {
		&index.name
	}
}

/// The MySQL type text of a column that has no declared SQL type, from the type name the
/// planner describes it by.
fn kind_type_text(data_type: Option<&str>) -> &'static str {
	match data_type.map(str::to_ascii_lowercase).as_deref() {
		Some("bool" | "boolean") => "tinyint(1)",
		Some("int2" | "smallint") => "smallint",
		Some("int4" | "int" | "integer") => "int",
		Some("int8" | "bigint") => "bigint",
		Some("float4" | "real") => "float",
		Some("float8" | "double" | "float" | "double precision") => "double",
		Some("numeric" | "decimal") => "decimal(65,30)",
		Some("bytea" | "blob" | "bytes") => "blob",
		Some("date") => "date",
		Some("time" | "duration") => "time",
		Some("timestamp" | "timestamptz" | "datetime") => "datetime",
		Some("uuid") => "char(36)",
		Some("json" | "jsonb" | "object" | "array") => "json",
		Some(_) | None => "text",
	}
}

/// What `information_schema.COLUMNS` lists for the type of a column.
struct TypeFacts {
	data_type: String,
	column_type: String,
	character_maximum_length: Option<i64>,
	character_octet_length: Option<i64>,
	numeric_precision: Option<i64>,
	numeric_scale: Option<i64>,
	datetime_precision: Option<i64>,
}

impl TypeFacts {
	fn plain(type_text: &str) -> Self {
		Self {
			data_type: type_text.to_string(),
			column_type: type_text.to_string(),
			character_maximum_length: None,
			character_octet_length: None,
			numeric_precision: None,
			numeric_scale: None,
			datetime_precision: None,
		}
	}

	/// The facts of `column`: the type it is declared with, the labels of the enum or the set it
	/// holds, or the MySQL type that stands for the kind it has.
	fn of(column: &ColumnInfo) -> Self {
		if let Some(held) = &column.enum_held
			&& let EnumRef::Inline(labels) = &held.reference
		{
			let list = labels
				.iter()
				.map(|label| format!("'{}'", label.replace('\'', "''")))
				.collect::<Vec<_>>()
				.join(",");
			// The longest value of an `ENUM` is its longest label. The longest value of a `SET`
			// holds every label, with a comma between each two of them.
			let (data_type, longest) = match held.shape {
				EnumShape::Set => {
					let characters: usize = labels.iter().map(|l| l.chars().count()).sum();
					("set", characters + labels.len().saturating_sub(1))
				}
				EnumShape::Scalar | EnumShape::Array => {
					("enum", labels.iter().map(|l| l.chars().count()).max().unwrap_or(0))
				}
			};
			let length = i64::try_from(longest).ok();
			return Self {
				data_type: data_type.to_string(),
				column_type: format!("{data_type}({list})"),
				character_maximum_length: length,
				character_octet_length: length.map(|length| length * 4),
				..Self::plain(data_type)
			};
		}
		let Some(declared) = column.declared.as_ref() else {
			// A column that declares no SQL type has the kind's own MySQL type, whose length,
			// precision and scale the column does not state: they are NULL.
			let type_text = kind_type_text(column.data_type.as_deref());
			return Self {
				column_type: type_text.to_string(),
				..Self::plain(type_text.split('(').next().unwrap_or(type_text))
			};
		};
		match mysql_reported_type(declared) {
			Some(reported) => Self {
				data_type: reported.data_type,
				column_type: reported.column_type,
				character_maximum_length: reported.character_maximum_length,
				character_octet_length: reported.character_octet_length,
				numeric_precision: reported.numeric_precision,
				numeric_scale: reported.numeric_scale,
				datetime_precision: reported.datetime_precision,
			},
			None => Self::plain("text"),
		}
	}

	/// Whether the column holds text, which has a character set and a collation.
	fn is_textual(&self) -> bool {
		matches!(
			self.data_type.as_str(),
			"char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
		)
	}
}

/// The SQL column name backed directly by SurrealDB's record `id` when no `_pk` index covers the
/// primary key of `table`.
fn record_id_primary_column(table: &TableSchema) -> Option<&str> {
	if table.indexes.iter().any(|index| is_primary(table, index)) {
		None
	} else {
		table
			.record_id_column
			.as_deref()
			.filter(|s| !s.is_empty() && !super::is_detached_id(Some(s)))
	}
}

/// What the keys of the table say of the column `name`: `PRI` when it is a column of the primary
/// key, `UNI` when a unique index covers it alone, `MUL` when any other index starts with it.
fn column_key(table: &TableSchema, name: &str) -> &'static str {
	if record_id_primary_column(table).is_some_and(|pk| pk == name)
		|| table
			.indexes
			.iter()
			.any(|index| is_primary(table, index) && index.columns.iter().any(|c| c == name))
	{
		"PRI"
	} else if table
		.indexes
		.iter()
		.any(|index| index.unique && index.columns.len() == 1 && index.columns[0] == name)
	{
		"UNI"
	} else if table.indexes.iter().any(|index| index.columns.first().is_some_and(|c| c == name)) {
		"MUL"
	} else {
		""
	}
}

/// What `information_schema.columns.extra` says of `column`: `auto_increment` for a column a
/// sequence numbers, `DEFAULT_GENERATED` for one whose default (`generated_default`) is an
/// expression, followed by `on update CURRENT_TIMESTAMP` with the digits of the column's
/// precision for a column with the `ON UPDATE` attribute.
fn column_extra(column: &ColumnInfo, generated_default: bool) -> String {
	if let Some(generated) = &column.generated {
		return match generated.mode {
			crate::catalog::metadata::GeneratedColumnMode::Stored => "STORED GENERATED".to_owned(),
			crate::catalog::metadata::GeneratedColumnMode::Virtual => {
				"VIRTUAL GENERATED".to_owned()
			}
			crate::catalog::metadata::GeneratedColumnMode::IdentityAlways
			| crate::catalog::metadata::GeneratedColumnMode::IdentityByDefault => {
				"auto_increment".to_owned()
			}
		};
	}
	let mut extra = if column.sequence.is_some() {
		"auto_increment".to_owned()
	} else if generated_default {
		"DEFAULT_GENERATED".to_owned()
	} else {
		String::new()
	};
	if let Some(precision) = column.on_update {
		if !extra.is_empty() {
			extra.push(' ');
		}
		extra.push_str("on update CURRENT_TIMESTAMP");
		if precision > 0 {
			extra.push_str(&format!("({precision})"));
		}
	}
	extra
}

/// A row per column of each table and view of the database.
fn columns_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	let mut rows = Vec::new();
	for table in user_tables {
		for (position, column) in table.columns.iter().enumerate() {
			let facts = TypeFacts::of(column);
			let scale = facts.numeric_scale.and_then(|scale| u32::try_from(scale).ok());
			let expr_only_default_type = matches!(
				facts.data_type.as_str(),
				"tinytext"
					| "text" | "mediumtext"
					| "longtext" | "tinyblob"
					| "blob" | "mediumblob"
					| "longblob" | "json"
			);
			let default = column.default.as_ref().map(|default| {
				if expr_only_default_type
					&& let crate::column_default::ColumnDefault::String(s)
					| crate::column_default::ColumnDefault::Json(s) = default
				{
					let escaped = s.replace('\\', "\\\\").replace('\'', "\\'");
					(format!("_{DEFAULT_CHARSET}'{escaped}'"), true)
				} else {
					default.mysql_text(scale)
				}
			});
			let textual = facts.is_textual();
			let text_or_null = |value: &str| {
				if textual {
					text(value)
				} else {
					null()
				}
			};
			rows.push(row(vec![
				("table_catalog", text("def")),
				("table_schema", text(database)),
				("table_name", text(&table.name)),
				("column_name", text(&column.name)),
				("ordinal_position", int(i64::try_from(position + 1).unwrap_or(i64::MAX))),
				("column_default", default.as_ref().map_or_else(null, |(value, _)| text(value))),
				(
					"is_nullable",
					text(if column.is_nullable {
						"YES"
					} else {
						"NO"
					}),
				),
				("data_type", text(&facts.data_type)),
				("character_maximum_length", count(facts.character_maximum_length)),
				("character_octet_length", count(facts.character_octet_length)),
				("numeric_precision", count(facts.numeric_precision)),
				("numeric_scale", count(facts.numeric_scale)),
				("datetime_precision", count(facts.datetime_precision)),
				("character_set_name", text_or_null(DEFAULT_CHARSET)),
				(
					"collation_name",
					text_or_null(column.collation.as_deref().unwrap_or(BINARY_COLLATION)),
				),
				("column_type", text(&facts.column_type)),
				("column_key", text(column_key(table, &column.name))),
				(
					"extra",
					text(&column_extra(
						column,
						default.as_ref().is_some_and(|(_, generated)| *generated),
					)),
				),
				("privileges", text("select,insert,update,references")),
				("column_comment", text(column.comment.as_deref().unwrap_or(""))),
				(
					"generation_expression",
					text(
						column
							.generated
							.as_ref()
							.filter(|g| g.mode.is_generated())
							.and_then(|g| g.expression.as_deref())
							.unwrap_or(""),
					),
				),
				("srs_id", null()),
			]));
		}
	}
	rows
}

/// A row per column of each index of each table of the database, the primary key named PRIMARY.
fn statistics_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	let mut rows = Vec::new();
	for table in user_tables {
		if let Some(pk_col) = record_id_primary_column(table) {
			rows.push(row(vec![
				("table_catalog", text("def")),
				("table_schema", text(database)),
				("table_name", text(&table.name)),
				("non_unique", int(0)),
				("index_schema", text(database)),
				("index_name", text(PRIMARY)),
				("seq_in_index", int(1)),
				("column_name", text(pk_col)),
				("collation", text("A")),
				("cardinality", null()),
				("sub_part", null()),
				("packed", null()),
				("nullable", text("")),
				("index_type", text("BTREE")),
				("comment", text("")),
				("index_comment", text("")),
				("is_visible", text("YES")),
				("expression", null()),
			]));
		}
		for index in &table.indexes {
			for (position, name) in index.columns.iter().enumerate() {
				let key_expr = index.key_exprs.get(position).and_then(Option::as_deref);
				let nullable = if key_expr.is_some() {
					true
				} else {
					table
						.columns
						.iter()
						.find(|column| column.name == *name)
						.is_some_and(|column| column.is_nullable)
				};
				rows.push(row(vec![
					("table_catalog", text("def")),
					("table_schema", text(database)),
					("table_name", text(&table.name)),
					(
						"non_unique",
						int(if index.unique {
							0
						} else {
							1
						}),
					),
					("index_schema", text(database)),
					("index_name", text(index_name(table, index))),
					("seq_in_index", int(i64::try_from(position + 1).unwrap_or(i64::MAX))),
					(
						"column_name",
						match key_expr {
							Some(_) => null(),
							None => text(name),
						},
					),
					("collation", text("A")),
					("cardinality", null()),
					("sub_part", null()),
					("packed", null()),
					(
						"nullable",
						text(if nullable {
							"YES"
						} else {
							""
						}),
					),
					("index_type", text("BTREE")),
					("comment", text("")),
					("index_comment", text("")),
					("is_visible", text("YES")),
					(
						"expression",
						match key_expr {
							Some(expr) => text(expr),
							None => null(),
						},
					),
				]));
			}
		}
		for ft in &table.fulltext_indexes {
			for (position, name) in ft.columns.iter().enumerate() {
				let nullable = table
					.columns
					.iter()
					.find(|column| column.name == *name)
					.is_some_and(|column| column.is_nullable);
				rows.push(row(vec![
					("table_catalog", text("def")),
					("table_schema", text(database)),
					("table_name", text(&table.name)),
					("non_unique", int(1)),
					("index_schema", text(database)),
					("index_name", text(&ft.name)),
					("seq_in_index", int(i64::try_from(position + 1).unwrap_or(i64::MAX))),
					("column_name", text(name)),
					("collation", null()),
					("cardinality", null()),
					("sub_part", null()),
					("packed", null()),
					(
						"nullable",
						text(if nullable {
							"YES"
						} else {
							""
						}),
					),
					("index_type", text("FULLTEXT")),
					("comment", text("")),
					("index_comment", text("")),
					("is_visible", text("YES")),
					("expression", null()),
				]));
			}
		}
		for sp in &table.spatial_indexes {
			let nullable = table
				.columns
				.iter()
				.find(|column| column.name == sp.column)
				.is_some_and(|column| column.is_nullable);
			rows.push(row(vec![
				("table_catalog", text("def")),
				("table_schema", text(database)),
				("table_name", text(&table.name)),
				("non_unique", int(1)),
				("index_schema", text(database)),
				("index_name", text(&sp.name)),
				("seq_in_index", int(1)),
				("column_name", text(&sp.column)),
				("collation", text("A")),
				("cardinality", null()),
				("sub_part", null()),
				("packed", null()),
				(
					"nullable",
					text(if nullable {
						"YES"
					} else {
						""
					}),
				),
				("index_type", text("SPATIAL")),
				("comment", text("")),
				("index_comment", text("")),
				("is_visible", text("YES")),
				("expression", null()),
			]));
		}
	}
	rows
}

/// A row per column of each primary key and unique index, and of each foreign key.
fn key_column_usage_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	let mut rows = Vec::new();
	let key = |constraint: &str, table: &TableSchema, column: &str, position: usize| {
		vec![
			("constraint_catalog", text("def")),
			("constraint_schema", text(database)),
			("constraint_name", text(constraint)),
			("table_catalog", text("def")),
			("table_schema", text(database)),
			("table_name", text(&table.name)),
			("column_name", text(column)),
			("ordinal_position", int(i64::try_from(position).unwrap_or(i64::MAX))),
		]
	};
	for table in user_tables {
		if let Some(pk_col) = record_id_primary_column(table) {
			let mut fields = key(PRIMARY, table, pk_col, 1);
			fields.extend([
				("position_in_unique_constraint", null()),
				("referenced_table_schema", null()),
				("referenced_table_name", null()),
				("referenced_column_name", null()),
			]);
			rows.push(row(fields));
		}
		for index in table.indexes.iter().filter(|index| index.unique) {
			for (position, column) in index.columns.iter().enumerate() {
				let mut fields = key(index_name(table, index), table, column, position + 1);
				fields.extend([
					("position_in_unique_constraint", null()),
					("referenced_table_schema", null()),
					("referenced_table_name", null()),
					("referenced_column_name", null()),
				]);
				rows.push(row(fields));
			}
		}
		for foreign_key in &table.foreign_keys {
			let name = foreign_key.constraint_name(&table.name);
			let referenced: Vec<&str> = if foreign_key.is_emulated() {
				foreign_key.referenced_columns()
			} else {
				let target_pk = user_tables
					.iter()
					.find(|t| t.name == foreign_key.target_table)
					.and_then(|t| t.record_id_column.as_deref())
					.filter(|s| !s.is_empty() && !super::is_detached_id(Some(s)))
					.unwrap_or("id");
				vec![target_pk]
			};
			for (position, (column, referenced)) in
				foreign_key.columns.iter().zip(referenced).enumerate()
			{
				let mut fields = key(&name, table, column, position + 1);
				fields.extend([
					(
						"position_in_unique_constraint",
						int(i64::try_from(position + 1).unwrap_or(i64::MAX)),
					),
					("referenced_table_schema", text(database)),
					("referenced_table_name", text(&foreign_key.target_table)),
					("referenced_column_name", text(referenced)),
				]);
				rows.push(row(fields));
			}
		}
	}
	rows
}

/// The word MySQL gives the action a foreign key takes when the row it references is deleted.
fn rule(action: ReferentialAction) -> &'static str {
	match action {
		ReferentialAction::NoAction => "NO ACTION",
		ReferentialAction::Restrict => "RESTRICT",
		ReferentialAction::Cascade => "CASCADE",
		ReferentialAction::SetNull => "SET NULL",
		ReferentialAction::SetDefault => "SET DEFAULT",
	}
}

/// The name of the unique key of its target that the foreign key `key` references: the primary
/// key for a record link, and the unique index over the referenced columns for any other key.
fn referenced_key_name<'a>(user_tables: &'a [TableSchema], key: &crate::ForeignKeyInfo) -> &'a str {
	if key.is_emulated()
		&& let Some(target) = user_tables.iter().find(|table| table.name == key.target_table)
		&& let Some(index) =
			target.indexes.iter().find(|index| index.unique && index.columns == key.target_columns)
	{
		return index_name(target, index);
	}
	PRIMARY
}

/// A row per foreign key of each table of the database.
fn referential_constraints_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	let mut rows = Vec::new();
	for table in user_tables {
		for foreign_key in &table.foreign_keys {
			rows.push(row(vec![
				("constraint_catalog", text("def")),
				("constraint_schema", text(database)),
				("constraint_name", text(&foreign_key.constraint_name(&table.name))),
				("unique_constraint_catalog", text("def")),
				("unique_constraint_schema", text(database)),
				("unique_constraint_name", text(referenced_key_name(user_tables, foreign_key))),
				("match_option", text("NONE")),
				("update_rule", text(rule(foreign_key.on_update))),
				("delete_rule", text(rule(foreign_key.on_delete))),
				("table_name", text(&table.name)),
				("referenced_table_name", text(&foreign_key.target_table)),
			]));
		}
	}
	rows
}

/// A row per primary key, unique index and foreign key of each table of the database.
fn table_constraints_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	let mut rows = Vec::new();
	let constraint = |name: &str, table: &TableSchema, kind: &str| {
		row(vec![
			("constraint_catalog", text("def")),
			("constraint_schema", text(database)),
			("constraint_name", text(name)),
			("table_schema", text(database)),
			("table_name", text(&table.name)),
			("constraint_type", text(kind)),
			("enforced", text("YES")),
		])
	};
	for table in user_tables {
		if record_id_primary_column(table).is_some() {
			rows.push(constraint(PRIMARY, table, "PRIMARY KEY"));
		}
		for index in table.indexes.iter().filter(|index| index.unique) {
			let kind = if is_primary(table, index) {
				"PRIMARY KEY"
			} else {
				"UNIQUE"
			};
			rows.push(constraint(index_name(table, index), table, kind));
		}
		for foreign_key in &table.foreign_keys {
			let name = foreign_key.constraint_name(&table.name);
			rows.push(constraint(&name, table, "FOREIGN KEY"));
		}
		for check in &table.checks {
			rows.push(constraint(&check.name, table, "CHECK"));
		}
	}
	rows
}

/// A row per `CHECK` constraint of each table of the database.
fn check_constraints_rows(user_tables: &[TableSchema], database: &str) -> Vec<LogicalExpr> {
	let mut rows = Vec::new();
	for table in user_tables {
		for check in &table.checks {
			let clause = check
				.definition
				.strip_prefix("CHECK ")
				.or_else(|| check.definition.strip_prefix("check "))
				.unwrap_or(&check.definition);
			rows.push(row(vec![
				("constraint_catalog", text("def")),
				("constraint_schema", text(database)),
				("constraint_name", text(&check.name)),
				("check_clause", text(clause)),
			]));
		}
	}
	rows
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::statements::define::SqlTypeDialect;

	use super::*;
	use crate::catalog::UserTypes;
	use crate::declared_type::DeclaredSqlType;
	use crate::dialect::SqlDialect;

	fn field<'a>(row: &'a LogicalExpr, name: &str) -> &'a LogicalExpr {
		let LogicalExpr::Object(fields) = row else {
			panic!("a row is an object: {row:?}");
		};
		&fields.iter().find(|(key, _)| key == name).unwrap_or_else(|| panic!("{name}: {row:?}")).1
	}

	fn is_text(value: &LogicalExpr, expected: &str) -> bool {
		matches!(value, LogicalExpr::Literal(LogicalLiteral::String(s)) if s.as_str() == expected)
	}

	fn is_null(value: &LogicalExpr) -> bool {
		matches!(value, LogicalExpr::Literal(LogicalLiteral::Null))
	}

	fn declared(text: &str) -> DeclaredSqlType {
		DeclaredSqlType::parse(SqlTypeDialect::MySql, text).expect("a MySQL type")
	}

	fn column(name: &str, ordinal: usize, type_text: &str, nullable: bool) -> ColumnInfo {
		let mut column = ColumnInfo::new(name, ordinal).with_declared(declared(type_text));
		column.is_nullable = nullable;
		column
	}

	fn index(name: &str, columns: &[&str], unique: bool) -> IndexInfo {
		IndexInfo {
			name: name.to_string(),
			columns: columns.iter().map(|column| column.to_string()).collect(),
			unique,
			..Default::default()
		}
	}

	fn fixture() -> Vec<TableSchema> {
		vec![
			TableSchema::new(
				"author",
				vec![
					column("id", 0, "int unsigned", false).with_sequence("author_id_seq"),
					column("name", 1, "varchar(255)", false),
					column("email", 2, "varchar(40)", true),
					column("born", 3, "datetime(6)", true),
					column("score", 4, "decimal(10,2)", true),
					column("city", 5, "int", true),
				],
			)
			.with_indexes(vec![
				index("author_id_pk", &["id"], true),
				index("author_email_uniq", &["email"], true),
				index("by_city", &["city", "name"], false),
			]),
			TableSchema::new("post_v", vec![ColumnInfo::new("id", 0)])
				.with_view_over(vec!["author".to_string()]),
		]
	}

	const HELD: [&str; 16] = [
		"schemata",
		"tables",
		"views",
		"columns",
		"statistics",
		"key_column_usage",
		"referential_constraints",
		"table_constraints",
		"check_constraints",
		"routines",
		"files",
		"partitions",
		"triggers",
		"engines",
		"collations",
		"character_sets",
	];

	const PERF_HELD: [&str; 5] =
		["session_variables", "global_variables", "session_status", "global_status", "threads"];

	#[test]
	fn exactly_the_relations_of_this_module_are_held_and_each_is_closed() {
		for relation in HELD {
			assert!(is_relation(relation), "{relation}");
			let table = schema(relation).expect("described");
			assert!(table.closed, "{relation}");
			assert_eq!(table.schema.as_deref(), Some(SCHEMA));
		}
		for relation in ["sequences", "events", "tablespaces", ""] {
			assert!(!is_relation(relation), "{relation}");
			assert!(schema(relation).is_none());
		}
		for relation in PERF_HELD {
			assert!(is_perf_relation(relation), "{relation}");
			let table = perf_schema(relation).expect("described");
			assert!(table.closed, "{relation}");
			assert_eq!(table.schema.as_deref(), Some(PERF_SCHEMA));
			let described: Vec<_> = table.column_names().into_iter().collect();
			for row in perf_rows(relation, "shop").expect("rows") {
				let LogicalExpr::Object(fields) = &row else {
					panic!("an object");
				};
				let mut keys: Vec<_> = fields.iter().map(|(key, _)| key.clone()).collect();
				let mut expected = described.clone();
				keys.sort();
				expected.sort();
				assert_eq!(keys, expected, "{relation}");
			}
		}
		assert!(!is_perf_relation("events_statements_current"));
		assert!(perf_schema("events_statements_current").is_none());
	}

	#[test]
	fn each_row_has_the_columns_of_its_relation_in_order() {
		let tables = fixture();
		for relation in HELD {
			let described: Vec<_> =
				schema(relation).expect("described").column_names().into_iter().collect();
			for row in rows(relation, &tables, "shop").expect("rows") {
				let LogicalExpr::Object(fields) = &row else {
					panic!("an object");
				};
				let mut keys: Vec<_> = fields.iter().map(|(key, _)| key.clone()).collect();
				let mut expected = described.clone();
				keys.sort();
				expected.sort();
				assert_eq!(keys, expected, "{relation}");
			}
		}
	}

	#[test]
	fn the_columns_are_named_in_upper_case_for_a_client() {
		assert_eq!(column_name("tables", "table_name").as_deref(), Some("TABLE_NAME"));
		assert_eq!(column_name("tables", "TABLE_Name").as_deref(), Some("TABLE_NAME"));
		assert_eq!(column_name("schemata", "schema_name").as_deref(), Some("SCHEMA_NAME"));
		assert_eq!(column_name("tables", "nope"), None);
		assert_eq!(column_name("columns", "table_name").as_deref(), Some("TABLE_NAME"));
		assert_eq!(column_name("statistics", "index_name").as_deref(), Some("INDEX_NAME"));
		assert_eq!(column_name("routines", "table_name"), None);
	}

	#[test]
	fn the_schemata_are_the_information_schema_and_the_database() {
		let rows = rows("schemata", &[], "shop").expect("rows");
		assert_eq!(rows.len(), 2);
		assert!(is_text(field(&rows[0], "schema_name"), "information_schema"));
		assert!(is_text(field(&rows[0], "default_collation_name"), "utf8mb3_general_ci"));
		assert!(is_text(field(&rows[1], "schema_name"), "shop"));
		assert!(is_text(field(&rows[1], "default_character_set_name"), "utf8mb4"));
		assert!(is_text(field(&rows[1], "default_collation_name"), MYSQL_DEFAULT_COLLATION));
		assert_eq!(rows_of_database("information_schema"), 1);
	}

	fn rows_of_database(database: &str) -> usize {
		rows("schemata", &[], database).expect("rows").len()
	}

	#[test]
	fn the_tables_are_the_tables_and_views_of_the_database_named_by_it() {
		let rows = rows("tables", &fixture(), "shop").expect("rows");
		assert_eq!(rows.len(), 2);
		for row in &rows {
			assert!(is_text(field(row, "table_schema"), "shop"));
			assert!(is_text(field(row, "table_catalog"), "def"));
		}
		assert!(is_text(field(&rows[0], "table_name"), "author"));
		assert!(is_text(field(&rows[0], "table_type"), "BASE TABLE"));
		assert!(is_text(field(&rows[0], "engine"), "InnoDB"));
		assert!(is_text(field(&rows[0], "table_comment"), ""));
		assert!(is_text(field(&rows[1], "table_name"), "post_v"));
		assert!(is_text(field(&rows[1], "table_type"), "VIEW"));
		assert!(is_null(field(&rows[1], "engine")));
		assert!(is_text(field(&rows[1], "table_comment"), "VIEW"));
	}

	#[test]
	fn a_view_is_listed_by_the_views_and_a_table_is_not() {
		let rows = rows("views", &fixture(), "shop").expect("rows");
		assert_eq!(rows.len(), 1);
		assert!(is_text(field(&rows[0], "table_name"), "post_v"));
		assert!(is_text(field(&rows[0], "check_option"), "NONE"));
		assert!(is_text(field(&rows[0], "is_updatable"), "NO"));
		assert!(matches!(
			field(&rows[0], "view_definition"),
			LogicalExpr::Literal(LogicalLiteral::String(s))
				if s.as_str().starts_with("select ") && s.as_str().contains(" from `shop`.")
		));
		assert!(super::rows("views", &[], "shop").expect("rows").is_empty());
	}

	#[test]
	fn only_the_relations_that_list_tables_ask_for_them() {
		for relation in [
			"tables",
			"views",
			"columns",
			"statistics",
			"key_column_usage",
			"referential_constraints",
			"table_constraints",
			"check_constraints",
		] {
			assert!(lists_user_tables(relation), "{relation}");
		}
		assert!(!lists_user_tables("schemata"));
		assert!(!lists_user_tables("routines"));
	}

	#[test]
	fn the_system_relations_answer_for_the_schema_and_leave_that_of_postgresql_alone() {
		use super::super::system;

		for relation in HELD {
			assert!(system::is_system_catalog_table(Some(SCHEMA), relation), "{relation}");
			assert!(system::get_system_table_schema(Some(SCHEMA), relation).is_some());
			let rows = system::get_system_table_rows_in(
				Some(SCHEMA),
				relation,
				&fixture(),
				&UserTypes::default(),
				"shop",
				SqlDialect::MySql,
			);
			assert!(rows.is_some(), "{relation}");
		}
		assert!(!system::is_system_catalog_table(Some(SCHEMA), "events"));
		for relation in PERF_HELD {
			assert!(system::is_system_catalog_table(Some(PERF_SCHEMA), relation), "{relation}");
			assert!(system::get_system_table_schema(Some(PERF_SCHEMA), relation).is_some());
			let rows = system::get_system_table_rows_in(
				Some(PERF_SCHEMA),
				relation,
				&fixture(),
				&UserTypes::default(),
				"shop",
				SqlDialect::MySql,
			);
			assert!(rows.is_some(), "{relation}");
		}
		assert!(system::lists_user_tables(Some(SCHEMA), "tables"));
		assert!(!system::lists_user_tables(Some(SCHEMA), "schemata"));
		// The relations of PostgreSQL keep their columns.
		let tables = system::get_system_table_schema(Some("information_schema"), "tables")
			.expect("described");
		assert!(tables.column_names().iter().any(|name| name == "is_insertable_into"));
		assert!(!tables.column_names().iter().any(|name| name == "table_comment"));
	}

	fn bind(sql: &str) -> Result<crate::ir::BoundSelect, crate::PlanError> {
		let surrealdb_mysql::ast::stmt::Statement::Select(select) =
			surrealdb_mysql::parse_statement(sql).expect("parses")
		else {
			panic!("a select");
		};
		crate::binder::mysql::bind_select(
			&select,
			&crate::catalog::MemoryCatalog::new(),
			&crate::dialect::DialectPolicy::mysql(),
			None,
		)
	}

	#[test]
	fn the_mysql_binder_resolves_the_relations_in_any_letter_case_and_describes_their_types() {
		let catalog = crate::catalog::MemoryCatalog::new();
		let policy = crate::dialect::DialectPolicy::mysql();
		let bound = bind("SELECT TABLE_NAME, Table_Rows, VERSION FROM INFORMATION_SCHEMA.TABLES")
			.expect("binds");
		let described: Vec<_> = bound
			.describe(&catalog, &policy)
			.columns
			.into_iter()
			.map(|column| (column.name, column.ty))
			.collect();
		assert_eq!(
			described,
			[
				("table_name".to_string(), crate::SqlType::Varchar),
				("table_rows".to_string(), crate::SqlType::Int8),
				("version".to_string(), crate::SqlType::Int4),
			]
		);
		let star = bind("SELECT * FROM information_schema.schemata").expect("binds");
		assert_eq!(star.describe(&catalog, &policy).columns.len(), 6);
	}

	#[test]
	fn extra_says_the_default_is_generated_and_the_attribute_a_column_has() {
		let numbered = ColumnInfo::new("n", 0).with_sequence("t_n_seq");
		let attribute = |precision| ColumnInfo::new("ts", 1).with_on_update(precision);
		assert_eq!(column_extra(&numbered, false), "auto_increment");
		assert_eq!(column_extra(&ColumnInfo::new("a", 2), false), "");
		assert_eq!(column_extra(&ColumnInfo::new("a", 2), true), "DEFAULT_GENERATED");
		assert_eq!(column_extra(&attribute(0), false), "on update CURRENT_TIMESTAMP");
		assert_eq!(column_extra(&attribute(6), false), "on update CURRENT_TIMESTAMP(6)");
		assert_eq!(
			column_extra(&attribute(3), true),
			"DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)"
		);
	}

	fn only(relation: &str, table: &str) -> Vec<LogicalExpr> {
		rows(relation, &fixture(), "shop")
			.expect("rows")
			.into_iter()
			.filter(|row| is_text(field(row, "table_name"), table))
			.collect()
	}

	fn is_int(value: &LogicalExpr, expected: i64) -> bool {
		matches!(value, LogicalExpr::Literal(LogicalLiteral::Integer(n)) if *n == expected)
	}

	fn column_row(name: &str) -> LogicalExpr {
		only("columns", "author")
			.into_iter()
			.find(|row| is_text(field(row, "column_name"), name))
			.unwrap_or_else(|| panic!("no column {name}"))
	}

	#[test]
	fn a_column_is_listed_with_the_facts_of_its_declared_type() {
		let id = column_row("id");
		assert!(is_int(field(&id, "ordinal_position"), 1));
		assert!(is_text(field(&id, "is_nullable"), "NO"));
		assert!(is_text(field(&id, "data_type"), "int"));
		assert!(is_text(field(&id, "column_type"), "int unsigned"));
		assert!(is_int(field(&id, "numeric_precision"), 10));
		assert!(is_int(field(&id, "numeric_scale"), 0));
		assert!(is_text(field(&id, "column_key"), "PRI"));
		assert!(is_text(field(&id, "extra"), "auto_increment"));
		assert!(is_null(field(&id, "character_set_name")));
		assert!(is_null(field(&id, "column_default")));

		let name = column_row("name");
		assert!(is_text(field(&name, "column_type"), "varchar(255)"));
		assert!(is_int(field(&name, "character_maximum_length"), 255));
		assert!(is_int(field(&name, "character_octet_length"), 1020));
		assert!(is_text(field(&name, "character_set_name"), "utf8mb4"));
		assert!(is_text(field(&name, "collation_name"), BINARY_COLLATION));
		assert!(is_text(field(&name, "column_key"), ""));

		let email = column_row("email");
		assert!(is_text(field(&email, "is_nullable"), "YES"));
		assert!(is_text(field(&email, "column_key"), "UNI"));

		let born = column_row("born");
		assert!(is_text(field(&born, "data_type"), "datetime"));
		assert!(is_int(field(&born, "datetime_precision"), 6));
		assert!(is_null(field(&born, "numeric_precision")));

		let score = column_row("score");
		assert!(is_text(field(&score, "column_type"), "decimal(10,2)"));
		assert!(is_int(field(&score, "numeric_precision"), 10));
		assert!(is_int(field(&score, "numeric_scale"), 2));

		// The first column of an index that is neither the primary key nor unique alone.
		assert!(is_text(field(&column_row("city"), "column_key"), "MUL"));
		assert!(is_text(field(&column_row("name"), "column_key"), ""));
	}

	#[test]
	fn a_column_without_a_declared_type_is_the_mysql_type_of_its_kind() {
		let tables = vec![TableSchema::new(
			"loose",
			vec![
				ColumnInfo::new("a", 0).with_type("int8"),
				ColumnInfo::new("b", 1).with_type("bool"),
				ColumnInfo::new("c", 2),
			],
		)];
		let rows = rows("columns", &tables, "shop").expect("rows");
		let types: Vec<_> = rows
			.iter()
			.map(|row| {
				let LogicalExpr::Literal(LogicalLiteral::String(text)) = field(row, "column_type")
				else {
					panic!("a text");
				};
				text.as_str().to_string()
			})
			.collect();
		assert_eq!(types, ["bigint", "tinyint(1)", "text"]);
		assert!(is_text(field(&rows[1], "data_type"), "tinyint"));
		// The column states no length, precision or scale, so none is listed.
		for row in &rows {
			for key in [
				"character_maximum_length",
				"character_octet_length",
				"numeric_precision",
				"numeric_scale",
			] {
				assert!(is_null(field(row, key)), "{key}");
			}
		}
	}

	#[test]
	fn an_enum_and_a_set_column_list_their_labels() {
		use crate::catalog::EnumColumn;

		let held = |shape| EnumColumn {
			reference: EnumRef::Inline(vec!["a".to_string(), "it's".to_string()]),
			shape,
		};
		let tables = vec![TableSchema::new(
			"shirts",
			vec![
				ColumnInfo::new("size", 0).with_enum(held(EnumShape::Scalar)),
				ColumnInfo::new("tags", 1).with_enum(held(EnumShape::Set)),
			],
		)];
		let rows = rows("columns", &tables, "shop").expect("rows");
		assert!(is_text(field(&rows[0], "data_type"), "enum"));
		assert!(is_text(field(&rows[0], "column_type"), "enum('a','it''s')"));
		assert!(is_int(field(&rows[0], "character_maximum_length"), 4));
		assert!(is_text(field(&rows[1], "data_type"), "set"));
		assert!(is_text(field(&rows[1], "column_type"), "set('a','it''s')"));
		assert!(is_int(field(&rows[1], "character_maximum_length"), 6));
	}

	#[test]
	fn the_longest_value_of_a_set_counts_its_commas_and_that_of_an_enum_is_its_longest_label() {
		use crate::catalog::EnumColumn;

		// Characters, not bytes, and a label's quote is one character. The octet length is four
		// bytes to a character, as the character set of the column has it.
		let cases: [(&[&str], i64); 7] = [
			(&["x"], 1),
			(&["a", "it's"], 6),
			(&["ab", "cde"], 6),
			(&["a", "bb", "ccc"], 8),
			(&["a", "b", "c", "d", "e"], 9),
			(&["\u{e9}", "\u{65e5}\u{672c}"], 4),
			(&["long label", "\u{e9}"], 12),
		];
		for (labels, set_length) in cases {
			let labels: Vec<String> = labels.iter().map(|label| label.to_string()).collect();
			let longest_label = labels.iter().map(|label| label.chars().count()).max().unwrap_or(0);
			for (shape, expected) in [
				(EnumShape::Set, set_length),
				(EnumShape::Scalar, i64::try_from(longest_label).expect("a small length")),
			] {
				let tables = vec![TableSchema::new(
					"shirts",
					vec![ColumnInfo::new("c", 0).with_enum(EnumColumn {
						reference: EnumRef::Inline(labels.clone()),
						shape,
					})],
				)];
				let rows = rows("columns", &tables, "shop").expect("rows");
				assert!(
					is_int(field(&rows[0], "character_maximum_length"), expected),
					"{shape:?} {labels:?}"
				);
				assert!(
					is_int(field(&rows[0], "character_octet_length"), expected * 4),
					"{shape:?} {labels:?}"
				);
			}
		}
	}

	#[test]
	fn a_row_per_column_of_each_index_is_listed_with_the_primary_key_named_primary() {
		let rows = only("statistics", "author");
		let shape: Vec<_> = rows
			.iter()
			.map(|row| {
				let name = |key: &str| {
					let LogicalExpr::Literal(LogicalLiteral::String(s)) = field(row, key) else {
						panic!("{key} is not a text");
					};
					s.as_str().to_string()
				};
				let number = |key: &str| {
					let LogicalExpr::Literal(LogicalLiteral::Integer(n)) = field(row, key) else {
						panic!("{key} is not an integer");
					};
					*n
				};
				(
					name("index_name"),
					number("seq_in_index"),
					name("column_name"),
					number("non_unique"),
					name("nullable"),
				)
			})
			.collect();
		let row = |a: &str, b: i64, c: &str, d: i64, e: &str| {
			(a.to_string(), b, c.to_string(), d, e.to_string())
		};
		assert_eq!(
			shape,
			[
				row("PRIMARY", 1, "id", 0, ""),
				row("author_email_uniq", 1, "email", 0, "YES"),
				row("by_city", 1, "city", 1, "YES"),
				row("by_city", 2, "name", 1, ""),
			]
		);
		assert!(is_text(field(&rows[0], "index_type"), "BTREE"));
		assert!(is_text(field(&rows[0], "collation"), "A"));
		assert!(is_text(field(&rows[0], "is_visible"), "YES"));
		assert!(is_null(field(&rows[0], "cardinality")));
		assert!(only("statistics", "post_v").is_empty());
	}

	fn audit_table() -> Vec<TableSchema> {
		vec![
			TableSchema::new(
				"audit",
				vec![
					column("id", 0, "int", false),
					column("a", 1, "int", false),
					column("b", 2, "int", false),
					column("created_at", 3, "int", true),
					column("note", 4, "int", true),
				],
			)
			.with_indexes(vec![
				index("audit_a_b_pk", &["a", "b"], true),
				// A name that ends in `_pk`, a plain index over the columns of the key, a unique
				// index named for another table, and one named for another column.
				index("audit_pk", &["created_at"], false),
				index("audit_a_b_pk_2", &["a", "b"], false),
				index("other_id_pk", &["id"], true),
				index("audit_b_a_pk", &["id"], true),
			]),
		]
	}

	fn text_of(value: &LogicalExpr) -> String {
		let LogicalExpr::Literal(LogicalLiteral::String(text)) = value else {
			panic!("a text: {value:?}");
		};
		text.as_str().to_string()
	}

	#[test]
	fn only_the_unique_index_named_for_its_table_and_columns_is_listed_as_the_primary_key() {
		let tables = audit_table();
		let statistics = rows("statistics", &tables, "shop").expect("rows");
		let names: Vec<_> =
			statistics.iter().map(|row| text_of(field(row, "index_name"))).collect();
		assert_eq!(
			names,
			[
				"PRIMARY",
				"PRIMARY",
				"audit_pk",
				"audit_a_b_pk_2",
				"audit_a_b_pk_2",
				"other_id_pk",
				"audit_b_a_pk"
			]
		);

		let constraints = rows("table_constraints", &tables, "shop").expect("rows");
		let listed: Vec<_> = constraints
			.iter()
			.map(|row| {
				(text_of(field(row, "constraint_name")), text_of(field(row, "constraint_type")))
			})
			.collect();
		let pair = |name: &str, kind: &str| (name.to_string(), kind.to_string());
		assert_eq!(
			listed,
			[
				pair("PRIMARY", "PRIMARY KEY"),
				pair("other_id_pk", "UNIQUE"),
				pair("audit_b_a_pk", "UNIQUE")
			]
		);

		// `PRI` for each column of the key only; the others are what their indexes make them.
		let keys: Vec<_> = rows("columns", &tables, "shop")
			.expect("rows")
			.iter()
			.map(|row| (text_of(field(row, "column_name")), text_of(field(row, "column_key"))))
			.collect();
		assert_eq!(
			keys,
			[
				pair("id", "UNI"),
				pair("a", "PRI"),
				pair("b", "PRI"),
				pair("created_at", "MUL"),
				pair("note", "")
			]
		);
	}

	#[test]
	fn the_primary_key_and_the_unique_indexes_are_the_constraints_and_their_key_columns() {
		let constraints = only("table_constraints", "author");
		assert_eq!(constraints.len(), 2);
		assert!(is_text(field(&constraints[0], "constraint_name"), "PRIMARY"));
		assert!(is_text(field(&constraints[0], "constraint_type"), "PRIMARY KEY"));
		assert!(is_text(field(&constraints[1], "constraint_name"), "author_email_uniq"));
		assert!(is_text(field(&constraints[1], "constraint_type"), "UNIQUE"));
		assert!(is_text(field(&constraints[1], "enforced"), "YES"));

		let keys = only("key_column_usage", "author");
		assert_eq!(keys.len(), 2);
		assert!(is_text(field(&keys[0], "constraint_name"), "PRIMARY"));
		assert!(is_text(field(&keys[0], "column_name"), "id"));
		assert!(is_int(field(&keys[0], "ordinal_position"), 1));
		assert!(is_null(field(&keys[0], "referenced_table_name")));
		assert!(is_null(field(&keys[0], "position_in_unique_constraint")));
		assert!(rows("referential_constraints", &fixture(), "shop").expect("rows").is_empty());
		assert!(rows("check_constraints", &fixture(), "shop").expect("rows").is_empty());
		assert!(rows("routines", &fixture(), "shop").expect("rows").is_empty());
	}

	#[test]
	fn a_foreign_key_is_a_constraint_a_key_column_and_a_referential_constraint() {
		use crate::catalog::ForeignKeyInfo;

		let mut table = TableSchema::new("post", vec![ColumnInfo::new("author_id", 0)]);
		table.foreign_keys.push(ForeignKeyInfo::link(
			None,
			"author_id".to_string(),
			"author".to_string(),
			ReferentialAction::Cascade,
		));
		let tables = vec![table];
		let referential = rows("referential_constraints", &tables, "shop").expect("rows");
		assert_eq!(referential.len(), 1);
		assert!(is_text(field(&referential[0], "constraint_name"), "post_author_id_fkey"));
		assert!(is_text(field(&referential[0], "delete_rule"), "CASCADE"));
		assert!(is_text(field(&referential[0], "update_rule"), "NO ACTION"));
		assert!(is_text(field(&referential[0], "referenced_table_name"), "author"));
		let keys = rows("key_column_usage", &tables, "shop").expect("rows");
		assert_eq!(keys.len(), 1);
		assert!(is_text(field(&keys[0], "referenced_table_name"), "author"));
		assert!(is_text(field(&keys[0], "referenced_column_name"), "id"));
		assert!(is_int(field(&keys[0], "position_in_unique_constraint"), 1));
		let constraints = rows("table_constraints", &tables, "shop").expect("rows");
		assert!(is_text(field(&constraints[0], "constraint_type"), "FOREIGN KEY"));
	}

	#[test]
	fn the_delete_rule_of_a_foreign_key_names_each_action_the_engine_takes() {
		use crate::catalog::ForeignKeyInfo;

		for (action, rule) in [
			(ReferentialAction::NoAction, "NO ACTION"),
			(ReferentialAction::Cascade, "CASCADE"),
			(ReferentialAction::SetNull, "SET NULL"),
			(ReferentialAction::SetDefault, "SET DEFAULT"),
		] {
			let mut table = TableSchema::new("post", vec![ColumnInfo::new("author_id", 0)]);
			table.foreign_keys.push(ForeignKeyInfo::link(
				None,
				"author_id".to_string(),
				"author".to_string(),
				action,
			));
			let referential = rows("referential_constraints", &[table], "shop").expect("rows");
			assert!(is_text(field(&referential[0], "delete_rule"), rule), "{rule}");
		}
	}

	#[test]
	fn a_column_the_relation_does_not_have_is_an_error() {
		assert!(bind("SELECT nope FROM information_schema.tables").is_err());
		assert!(bind("SELECT table_name FROM information_schema.views WHERE nope = 1").is_err());
		assert!(bind("SELECT nope FROM information_schema.columns").is_err());
		assert!(bind("SELECT index_name FROM information_schema.statistics").is_ok());
	}
}
