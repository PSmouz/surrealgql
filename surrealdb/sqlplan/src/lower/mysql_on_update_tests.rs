//! The lowering of the `ON UPDATE CURRENT_TIMESTAMP` attribute of a MySQL column.

use surrealdb_types::ToSql;

use super::ddl::{lower_mysql_ddl_definitions, lower_mysql_ddl_definitions_with};
use crate::{BinderCatalog, EmptyCatalog, MemoryCatalog, StagedCatalog};

fn lower(sql: &str) -> Result<Vec<String>, String> {
	let stmts = surrealdb_mysql::parse_statements(sql).map_err(|e| format!("parse: {e}"))?;
	let [stmt] = stmts.as_slice() else {
		panic!("{sql} is one statement");
	};
	lower_mysql_ddl_definitions(stmt)
		.map(|exprs| exprs.iter().map(ToSql::to_sql).collect())
		.map_err(|e| e.to_string())
}

fn lowered(sql: &str) -> Vec<String> {
	lower(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn refused(sql: &str) -> String {
	lower(sql).expect_err(sql)
}

/// The `VALUE` clause the attribute of a column `ts` of the given precision lowers to.
fn clause(precision_step: &str) -> String {
	format!(
		"VALUE {{ LET $d = $this; LET $old = (SELECT * FROM ONLY $d.id); IF $old = NONE {{ $value }} \
		 ELSE IF $input != NONE {{ $input }} ELSE IF object::remove($d, ['ts']) != \
		 object::remove($old, ['ts']) {{ time::floor(time::now(), {precision_step}) }} ELSE \
		 {{ $old.ts }}; }}"
	)
}

#[test]
fn the_attribute_is_the_value_clause_of_the_field() {
	let lowered = lowered(
		"CREATE TABLE t (id INT PRIMARY KEY, ts DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) \
		 ON UPDATE CURRENT_TIMESTAMP(6))",
	);
	let field = lowered.iter().find(|statement| statement.starts_with("DEFINE FIELD ts")).unwrap();
	assert!(field.contains(&clause("1µs")), "{field}");
	assert!(field.contains("DEFAULT time::floor(time::now(), 1µs)"), "{field}");
}

#[test]
fn the_time_is_cut_to_the_precision_of_the_column() {
	for (precision, step) in
		[(0, "1s"), (1, "100ms"), (2, "10ms"), (3, "1ms"), (4, "100µs"), (5, "10µs"), (6, "1µs")]
	{
		let data_type = if precision == 0 {
			"DATETIME".to_owned()
		} else {
			format!("DATETIME({precision})")
		};
		let lowered = lowered(&format!(
			"CREATE TABLE t (id INT PRIMARY KEY, ts {data_type} ON UPDATE CURRENT_TIMESTAMP({precision}))"
		));
		let field =
			lowered.iter().find(|statement| statement.starts_with("DEFINE FIELD ts")).unwrap();
		assert!(field.contains(&clause(step)), "{field}");
	}
}

#[test]
fn every_spelling_of_the_function_is_the_same_attribute() {
	let spellings = [
		"ON UPDATE CURRENT_TIMESTAMP",
		"ON UPDATE CURRENT_TIMESTAMP()",
		"ON UPDATE NOW()",
		"ON UPDATE NOW(0)",
		"ON UPDATE LOCALTIME",
		"ON UPDATE LOCALTIME()",
		"ON UPDATE LOCALTIMESTAMP",
		"ON UPDATE LOCALTIMESTAMP()",
		"on update localtimestamp(0)",
	];
	let expected = lowered("CREATE TABLE t (ts DATETIME ON UPDATE CURRENT_TIMESTAMP(0))");
	for spelling in spellings {
		assert_eq!(lowered(&format!("CREATE TABLE t (ts DATETIME {spelling})")), expected);
	}
	for column in ["TIMESTAMP", "DATETIME"] {
		let both = lowered(&format!(
			"CREATE TABLE t (ts {column} ON UPDATE NOW() DEFAULT CURRENT_TIMESTAMP)"
		));
		let default_first = lowered(&format!(
			"CREATE TABLE t (ts {column} DEFAULT CURRENT_TIMESTAMP ON UPDATE NOW())"
		));
		assert_eq!(both, default_first);
	}
}

#[test]
fn the_attribute_is_kept_when_another_is_written_after_it() {
	assert_eq!(
		lowered("CREATE TABLE t (ts DATETIME(3) ON UPDATE NOW() ON UPDATE NOW(3))"),
		lowered("CREATE TABLE t (ts DATETIME(3) ON UPDATE NOW(3))"),
	);
}

#[test]
fn only_a_datetime_or_timestamp_of_the_precision_of_the_attribute_has_it() {
	for sql in [
		"CREATE TABLE t (ts DATETIME(6) ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE t (ts DATETIME ON UPDATE CURRENT_TIMESTAMP(3))",
		"CREATE TABLE t (ts DATETIME(3) ON UPDATE CURRENT_TIMESTAMP(6))",
		"CREATE TABLE t (ts DATETIME ON UPDATE NOW(7))",
		"CREATE TABLE t (ts DATETIME(6) ON UPDATE NOW(61))",
		"CREATE TABLE t (ts INT ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE t (ts DATE ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE t (ts TIME ON UPDATE CURRENT_TIMESTAMP)",
		"CREATE TABLE t (ts VARCHAR(20) ON UPDATE CURRENT_TIMESTAMP)",
		"ALTER TABLE t ADD COLUMN ts DATETIME ON UPDATE CURRENT_TIMESTAMP(3)",
		"ALTER TABLE t MODIFY COLUMN ts INT ON UPDATE CURRENT_TIMESTAMP",
		"ALTER TABLE t CHANGE COLUMN ts ts DATETIME(6) ON UPDATE CURRENT_TIMESTAMP(1)",
	] {
		assert_eq!(
			refused(sql),
			"planning error: Invalid ON UPDATE clause for 'ts' column",
			"{sql}"
		);
	}
}

#[test]
fn the_id_of_the_rows_and_a_link_are_refused_and_a_column_of_a_primary_key_is_not() {
	let sql = "ALTER TABLE t MODIFY COLUMN id DATETIME ON UPDATE CURRENT_TIMESTAMP";
	assert_eq!(
		refused(sql),
		"unsupported statement: ON UPDATE on the column 'id', which is the id of the rows or \
		 a foreign key",
		"{sql}"
	);
	let detached = lowered("CREATE TABLE t (id DATETIME ON UPDATE CURRENT_TIMESTAMP PRIMARY KEY)");
	assert!(
		detached.iter().any(|statement| statement.starts_with("DEFINE FIELD __sql_id")
			&& statement.contains("object::remove($d, ['__sql_id'])")),
		"detached id column carries ON UPDATE on __sql_id: {detached:?}"
	);
	for sql in [
		"CREATE TABLE t (ts DATETIME ON UPDATE CURRENT_TIMESTAMP PRIMARY KEY)",
		"CREATE TABLE t (ts DATETIME NOT NULL ON UPDATE CURRENT_TIMESTAMP, PRIMARY KEY (ts))",
		"CREATE TABLE t (id INT, ts DATETIME NOT NULL ON UPDATE CURRENT_TIMESTAMP, PRIMARY KEY (id, ts))",
	] {
		let lowered = lowered(sql);
		assert!(
			lowered.iter().any(|statement| statement.starts_with("DEFINE FIELD ts")
				&& statement.contains("VALUE { LET $d = $this;")),
			"{sql}: {lowered:?}"
		);
	}
}

#[test]
fn alter_table_adds_modifies_and_changes_the_attribute() {
	let attribute = clause("1ms");
	for sql in [
		"ALTER TABLE t ADD COLUMN ts DATETIME(3) ON UPDATE CURRENT_TIMESTAMP(3)",
		"ALTER TABLE t MODIFY COLUMN ts DATETIME(3) ON UPDATE NOW(3)",
		"ALTER TABLE t CHANGE COLUMN ts ts DATETIME(3) ON UPDATE LOCALTIME(3)",
	] {
		let lowered = lowered(sql);
		let field = lowered.iter().find(|statement| statement.starts_with("DEFINE FIELD")).unwrap();
		assert!(field.contains(&attribute), "{sql}: {field}");
	}
}

#[test]
fn modify_without_the_attribute_removes_it() {
	let kept = lowered("ALTER TABLE t MODIFY COLUMN ts DATETIME(3) ON UPDATE CURRENT_TIMESTAMP(3)");
	let removed = lowered("ALTER TABLE t MODIFY COLUMN ts DATETIME(3)");
	assert!(kept.iter().any(|statement| statement.contains("VALUE")));
	assert!(removed.iter().all(|statement| !statement.contains("VALUE")), "{removed:?}");
}

#[test]
fn a_table_created_in_the_request_lists_the_attribute() {
	let statements = surrealdb_mysql::parse_statements(
		"CREATE TABLE t (id INT PRIMARY KEY, ts DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE \
		 CURRENT_TIMESTAMP(3), plain DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3))",
	)
	.unwrap();
	let empty = MemoryCatalog::new().with_listed_tables(Vec::new());
	let exprs = lower_mysql_ddl_definitions_with(&statements[0], &EmptyCatalog).unwrap();
	let mut staged = StagedCatalog::new(&empty);
	staged.stage(&exprs);
	let listed = staged.constraint_tables();
	let table = listed.iter().find(|table| table.name == "t").expect("t is listed");
	let on_update = |name: &str| {
		table.columns.iter().find(|column| column.name == name).map(|column| column.on_update)
	};
	assert_eq!(on_update("ts"), Some(Some(3)));
	assert_eq!(on_update("plain"), Some(None));
	assert_eq!(on_update("id"), Some(None));
}
