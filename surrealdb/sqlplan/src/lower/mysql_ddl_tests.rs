//! The lowering of the MySQL DDL statements that alter, index, view and define databases.

use surrealdb_types::ToSql;

use super::ddl::{lower_mysql_ddl_definitions, lower_mysql_ddl_definitions_with};
use crate::{
	BinderCatalog, ColumnInfo, EmptyCatalog, IndexInfo, MemoryCatalog, PlanError, StagedCatalog,
	TableSchema,
};

/// The statements `sql` lowers to, as SurrealQL, or the refusal.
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

#[test]
fn alter_table_checks_that_the_table_exists_before_it_changes_it() {
	assert_eq!(
		lowered("ALTER TABLE t ADD COLUMN c INT, DROP COLUMN d"),
		[
			"ALTER TABLE t",
			"DEFINE FIELD c ON t TYPE none | null | i32 SQL TYPE MYSQL 'int' PERMISSIONS FULL",
			"REMOVE FIELD d ON t",
		]
	);
}

#[test]
fn create_index_checks_that_the_table_exists_before_it_defines_the_index() {
	assert_eq!(
		lowered("CREATE UNIQUE INDEX i ON t (a, b)"),
		["ALTER TABLE t", "DEFINE INDEX i ON t FIELDS a, b UNIQUE"]
	);
	assert_eq!(
		lowered("CREATE INDEX i ON t (a)"),
		["ALTER TABLE t", "DEFINE INDEX i ON t FIELDS a"]
	);
}

#[test]
fn a_unique_column_defines_its_index_and_a_primary_key_column_is_refused() {
	assert_eq!(
		lowered("ALTER TABLE t ADD COLUMN g INT UNIQUE"),
		[
			"ALTER TABLE t",
			"DEFINE FIELD g ON t TYPE none | null | i32 SQL TYPE MYSQL 'int' PERMISSIONS FULL",
			"DEFINE INDEX t_g_uniq ON t FIELDS g UNIQUE",
		]
	);
	assert_eq!(
		refused("ALTER TABLE t ADD COLUMN h INT NOT NULL PRIMARY KEY"),
		"unsupported statement: ALTER TABLE with a PRIMARY KEY column: add the key with ADD PRIMARY KEY"
	);
}

#[test]
fn a_json_column_keeps_the_keys_of_its_documents() {
	assert_eq!(
		lowered("ALTER TABLE t ADD COLUMN doc JSON"),
		["ALTER TABLE t", "DEFINE FIELD doc ON t TYPE any SQL TYPE MYSQL 'json' PERMISSIONS FULL",]
	);
}

#[test]
fn modify_and_change_replace_a_column_that_exists() {
	let expected = [
		"ALTER TABLE t",
		"ALTER FIELD a ON t",
		"DEFINE FIELD OVERWRITE a ON t TYPE none | null | string SQL TYPE MYSQL 'varchar(5)' DEFAULT 'x' PERMISSIONS FULL",
	];
	assert_eq!(lowered("ALTER TABLE t MODIFY COLUMN a VARCHAR(5) DEFAULT 'x'"), expected);
	assert_eq!(lowered("ALTER TABLE t CHANGE COLUMN a a VARCHAR(5) DEFAULT 'x'"), expected);
}

#[test]
fn a_constraint_is_named_as_create_table_names_it() {
	assert_eq!(
		lowered("ALTER TABLE t ADD PRIMARY KEY (a, b)"),
		["ALTER TABLE t", "DEFINE INDEX t_a_b_pk ON t FIELDS a, b UNIQUE"]
	);
	assert_eq!(
		lowered("ALTER TABLE t ADD UNIQUE (a, b)"),
		["ALTER TABLE t", "DEFINE INDEX t_a_b_uniq ON t FIELDS a, b UNIQUE"]
	);
	assert_eq!(
		lowered("ALTER TABLE t ADD UNIQUE KEY u (a)"),
		["ALTER TABLE t", "DEFINE INDEX u ON t FIELDS a UNIQUE"]
	);
}

#[test]
fn dropping_a_column_or_an_index_that_does_not_exist_is_an_error() {
	assert_eq!(
		lowered("ALTER TABLE t DROP COLUMN a, DROP INDEX i, DROP KEY k"),
		["ALTER TABLE t", "REMOVE FIELD a ON t", "REMOVE INDEX i ON t", "REMOVE INDEX k ON t"]
	);
	assert_eq!(lowered("DROP INDEX i ON t"), ["REMOVE INDEX i ON t"]);
}

#[test]
fn an_alter_table_action_that_the_definitions_cannot_carry_out_is_refused() {
	for (sql, what) in [
		(
			"ALTER TABLE t DROP PRIMARY KEY",
			"DROP PRIMARY KEY: the index of the primary key is named after the columns it covers, \
			 which the statement does not give",
		),
		(
			"ALTER TABLE t ADD COLUMN k INT AUTO_INCREMENT",
			"ALTER TABLE with an AUTO_INCREMENT column",
		),
	] {
		assert_eq!(refused(sql), format!("unsupported statement: {what}"), "{sql}");
	}
	// An action that cannot be carried out refuses the statement, not only the action.
	assert_eq!(
		refused("ALTER TABLE t ADD COLUMN a INT, DROP PRIMARY KEY"),
		"unsupported statement: DROP PRIMARY KEY: the index of the primary key is named after \
		 the columns it covers, which the statement does not give"
	);
}

#[test]
fn a_view_over_one_table_is_defined_as_a_view_of_that_table() {
	assert_eq!(
		lowered("CREATE VIEW v AS SELECT a, b AS c FROM t WHERE a > 1 AND b IS NOT NULL"),
		[
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT a, b AS c FROM t WHERE a > 1 AND !(b = NULL OR b = NONE) PERMISSIONS FULL"
		]
	);
	assert_eq!(
		lowered("CREATE OR REPLACE VIEW v AS SELECT * FROM t"),
		["DEFINE TABLE OVERWRITE v TYPE ANY SCHEMALESS AS SELECT * FROM t PERMISSIONS FULL"]
	);
	assert_eq!(
		lowered("CREATE VIEW v AS SELECT *, a * 2 AS d FROM t"),
		["DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT *, a * 2 AS d FROM t PERMISSIONS FULL"]
	);
}

#[test]
fn a_view_reads_the_key_and_the_qualified_columns_of_its_table() {
	// `id` is the key of the record id in a condition and in a column of its own name, which is
	// the key the view's own record id has already.
	assert_eq!(
		lowered("CREATE VIEW v AS SELECT id, name FROM t WHERE id > 1"),
		[
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT id, name FROM t WHERE record::id(id) > 1 PERMISSIONS FULL"
		]
	);
	assert_eq!(
		lowered("CREATE VIEW v AS SELECT x.id AS k, x.name FROM t AS x WHERE x.a > 1 AND t.b = 2"),
		[
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT record::id(id) AS k, name FROM t WHERE a > 1 AND b = 2 PERMISSIONS FULL"
		]
	);
	assert_eq!(
		lowered("CREATE VIEW v AS SELECT x.* FROM t x"),
		["DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT * FROM t PERMISSIONS FULL"]
	);
}

#[test]
fn a_view_over_a_query_that_the_definition_cannot_express_is_refused() {
	for sql in [
		"CREATE VIEW v (x) AS SELECT a FROM t",
		"CREATE VIEW v AS WITH c AS (SELECT a FROM t) SELECT a FROM c",
		"CREATE VIEW v AS SELECT DISTINCT a FROM t",
		"CREATE VIEW v AS SELECT a FROM t GROUP BY a",
		"CREATE VIEW v AS SELECT a FROM t GROUP BY a WITH ROLLUP",
		"CREATE VIEW v AS SELECT a FROM t HAVING a > 1",
		"CREATE VIEW v AS SELECT a FROM t ORDER BY a",
		"CREATE VIEW v AS SELECT a FROM t LIMIT 1",
		"CREATE VIEW v AS SELECT a FROM t UNION SELECT b FROM u",
		"CREATE VIEW v AS SELECT a FROM t JOIN u ON t.id = u.id",
		"CREATE VIEW v AS SELECT a FROM (SELECT a FROM t) s",
		"CREATE VIEW v AS SELECT 1",
		"CREATE VIEW v AS SELECT a * 2 FROM t",
		"CREATE VIEW v AS SELECT a AS id FROM t",
		"CREATE VIEW v AS SELECT COUNT(*) AS n FROM t",
		"CREATE VIEW v AS SELECT SUM(a) + 1 AS n FROM t",
		"CREATE VIEW v AS SELECT ROW_NUMBER() OVER () AS n FROM t",
		"CREATE VIEW v AS SELECT CAST(a AS CHAR) AS c FROM t",
		"CREATE VIEW v AS SELECT CASE a WHEN 1 THEN 'x' END AS c FROM t",
		"CREATE VIEW v AS SELECT a FROM t WHERE a IN (SELECT a FROM u)",
	] {
		let defs = lowered(sql);
		assert!(
			defs.iter().any(|d| d.contains("'sql-view'") && d.contains("virtualView: true")),
			"{sql}: {defs:?}"
		);
	}
	for sql in [
		"CREATE VIEW v AS SELECT a FROM t WHERE a > ?",
		"CREATE VIEW v AS SELECT a FROM t WHERE a > @x",
		"CREATE VIEW v AS SELECT other.a FROM t",
		"CREATE VIEW v AS SELECT other.* FROM t",
		"CREATE VIEW v AS SELECT a FROM t WHERE other.a > 1",
	] {
		assert!(!refused(sql).is_empty(), "{sql}");
	}
}

#[test]
fn drop_view_removes_each_view_it_names() {
	assert_eq!(lowered("DROP VIEW v, w"), ["REMOVE TABLE v", "REMOVE TABLE w"]);
	assert_eq!(lowered("DROP VIEW IF EXISTS v"), ["REMOVE TABLE IF EXISTS v"]);
}

#[test]
fn a_database_is_defined_and_removed_by_the_name_it_is_written_with() {
	assert_eq!(lowered("CREATE DATABASE d"), ["DEFINE DATABASE d"]);
	assert_eq!(lowered("CREATE SCHEMA IF NOT EXISTS d"), ["DEFINE DATABASE IF NOT EXISTS d"]);
	assert_eq!(lowered("DROP DATABASE d"), ["REMOVE DATABASE d"]);
	assert_eq!(lowered("DROP SCHEMA IF EXISTS d"), ["REMOVE DATABASE IF EXISTS d"]);
	// A name is a name, whatever characters it holds: it is not read as SurrealQL.
	assert_eq!(lowered("CREATE DATABASE `a``b`"), ["DEFINE DATABASE `a\\`b`"]);
	assert_eq!(
		lowered("DROP DATABASE `x; REMOVE NAMESPACE y`"),
		["REMOVE DATABASE `x; REMOVE NAMESPACE y`"]
	);
}

/// The statements `sql` lowers to against `catalog`, or the refusal.
fn lower_in(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
	let [stmt] = stmts.as_slice() else {
		panic!("{sql} is one statement");
	};
	lower_mysql_ddl_definitions_with(stmt, catalog)
		.map(|exprs| exprs.iter().map(ToSql::to_sql).collect())
}

/// Database `db`, holding the base table `t`, with the indexes `indexes`, and the view `v` over it.
fn catalog_of(indexes: Vec<IndexInfo>) -> MemoryCatalog {
	let t = TableSchema::new("t", vec![ColumnInfo::new("id", 0), ColumnInfo::new("c", 1)])
		.with_indexes(indexes);
	let v =
		TableSchema::new("v", vec![ColumnInfo::new("c", 0)]).with_view_over(vec!["t".to_owned()]);
	MemoryCatalog::new().with_listed_tables(vec![t, v]).with_database("db")
}

#[test]
fn drop_view_refuses_a_base_table_as_mysql_does() {
	let catalog = catalog_of(Vec::new());
	for sql in ["DROP VIEW t", "DROP VIEW v, t", "DROP VIEW db.t"] {
		let err = lower_in(&catalog, sql).expect_err(sql);
		assert_eq!(err.to_string(), "'db.t' is not VIEW", "{sql}");
		assert_eq!(err.mysql_error_code(), 1347, "{sql}");
	}
}

#[test]
fn drop_view_if_exists_skips_a_base_table_and_drops_the_views_beside_it() {
	let catalog = catalog_of(Vec::new());
	assert!(lower_in(&catalog, "DROP VIEW IF EXISTS t").unwrap().is_empty());
	assert_eq!(
		lower_in(&catalog, "DROP VIEW IF EXISTS v, t").unwrap(),
		["REMOVE TABLE IF EXISTS v"]
	);
}

#[test]
fn drop_view_drops_a_view_and_leaves_a_relation_the_catalog_does_not_list_to_the_datastore() {
	let catalog = catalog_of(Vec::new());
	assert_eq!(lower_in(&catalog, "DROP VIEW v").unwrap(), ["REMOVE TABLE v"]);
	assert_eq!(lower_in(&catalog, "DROP VIEW absent").unwrap(), ["REMOVE TABLE absent"]);
}

#[test]
fn create_or_replace_view_refuses_a_base_table_as_mysql_does() {
	let catalog = catalog_of(Vec::new());
	let err = lower_in(&catalog, "CREATE OR REPLACE VIEW t AS SELECT c FROM t").unwrap_err();
	assert_eq!(err.to_string(), "'db.t' is not VIEW");
	assert_eq!(err.mysql_error_code(), 1347);
	// A view is replaced, and a plain CREATE VIEW over a table is left to the datastore, which
	// refuses a name that is taken.
	assert!(lower_in(&catalog, "CREATE OR REPLACE VIEW v AS SELECT c FROM t").is_ok());
	assert!(lower_in(&catalog, "CREATE VIEW t AS SELECT c FROM t").is_ok());
}

#[test]
fn a_unique_column_whose_index_exists_with_another_definition_is_refused() {
	let sql = "ALTER TABLE t ADD COLUMN g INT UNIQUE";
	let held = IndexInfo {
		name: "t_g_uniq".to_owned(),
		columns: vec!["g".to_owned()],
		unique: true,
		..Default::default()
	};
	// The index that stands for the column's UNIQUE is already there: nothing defines it again.
	assert_eq!(
		lower_in(&catalog_of(vec![held.clone()]), sql).unwrap(),
		[
			"ALTER TABLE t",
			"DEFINE FIELD g ON t TYPE none | null | i32 SQL TYPE MYSQL 'int' PERMISSIONS FULL",
		]
	);
	for other in [
		IndexInfo {
			unique: false,
			..held.clone()
		},
		IndexInfo {
			columns: vec!["c".to_owned()],
			..held.clone()
		},
		IndexInfo {
			columns: vec!["g".to_owned(), "c".to_owned()],
			..held
		},
	] {
		assert_eq!(
			lower_in(&catalog_of(vec![other.clone()]), sql).unwrap_err().to_string(),
			"unsupported statement: ALTER TABLE with UNIQUE on column 'g': the index 't_g_uniq' \
			 already exists with another definition",
			"{other:?}"
		);
	}
	// An index of another name does not stand in the way.
	let unrelated = IndexInfo {
		name: "t_other".to_owned(),
		columns: vec!["g".to_owned()],
		unique: true,
		..Default::default()
	};
	assert_eq!(lower_in(&catalog_of(vec![unrelated]), sql).unwrap().len(), 3);
}

#[test]
fn a_unique_index_that_an_earlier_statement_of_the_request_defines_is_taken_into_account() {
	let modify = "ALTER TABLE t MODIFY COLUMN code INT UNIQUE";
	let defines_index = |exprs: &[String]| exprs.iter().any(|e| e.starts_with("DEFINE INDEX"));
	// The stored schema lists no table: the request creates it, so only what the statements
	// before the one lowered define is known.
	let stage = |staged: &mut StagedCatalog<'_>, sql: &str| {
		let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
		for stmt in &stmts {
			let exprs = lower_mysql_ddl_definitions_with(stmt, staged).expect(sql);
			staged.stage(&exprs);
		}
	};
	let mut staged = StagedCatalog::new(&EmptyCatalog);
	stage(&mut staged, "CREATE TABLE t (id INT PRIMARY KEY, code INT)");
	assert!(defines_index(&lower_in(&staged, modify).unwrap()));

	// The same unique index defined by an earlier ADD UNIQUE is not defined a second time.
	stage(&mut staged, "ALTER TABLE t ADD UNIQUE (code)");
	assert!(!defines_index(&lower_in(&staged, modify).unwrap()));

	// Once it is dropped it is defined again.
	stage(&mut staged, "ALTER TABLE t DROP INDEX t_code_uniq");
	assert!(defines_index(&lower_in(&staged, modify).unwrap()));

	// An index of that name with another definition is refused.
	stage(&mut staged, "CREATE INDEX t_code_uniq ON t (id)");
	assert_eq!(
		lower_in(&staged, modify).unwrap_err().to_string(),
		"unsupported statement: ALTER TABLE with UNIQUE on column 'code': the index \
		 't_code_uniq' already exists with another definition"
	);
}
