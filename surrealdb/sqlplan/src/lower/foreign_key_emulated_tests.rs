//! Foreign keys over several columns, and to a column other than the `id`, in both dialects.

use surrealdb_expr::expr::{Expr, Kind};
use surrealdb_types::ToSql;

use super::ddl::{lower_mysql_ddl_definitions_with, lower_pgsql_ddl_definitions_with};
use crate::{
	BinderCatalog, ColumnInfo, ColumnShape, ForeignKeyInfo, IndexInfo, MemoryCatalog, PlanError,
	ReferentialAction, StagedCatalog, TableSchema,
};

fn columns(names: &[&str]) -> Vec<ColumnInfo> {
	names.iter().enumerate().map(|(i, n)| ColumnInfo::new(*n, i)).collect()
}

fn index(name: &str, columns: &[&str], unique: bool) -> IndexInfo {
	IndexInfo {
		name: name.to_owned(),
		columns: columns.iter().map(|c| (*c).to_owned()).collect(),
		unique,
		..Default::default()
	}
}

/// `parent` has a primary key over `(a, b)` and a unique key over `code`; `child` has the
/// columns `x`, `y` and `z` and no key; `solo` has a column `p` and no key.
fn database() -> MemoryCatalog {
	let parent = TableSchema::new("parent", columns(&["id", "a", "b", "code"]))
		.with_schema("public")
		.with_indexes(vec![
			index("parent_a_b_pk", &["a", "b"], true),
			index("parent_code_uniq", &["code"], true),
			index("parent_loose", &["b"], false),
		]);
	let child = TableSchema::new("child", columns(&["id", "x", "y", "z"])).with_schema("public");
	let solo = TableSchema::new("solo", columns(&["id", "p"])).with_schema("public");
	let plain = TableSchema::new("plain", columns(&["id"])).with_schema("public");
	MemoryCatalog::new().with_listed_tables(vec![parent, child, solo, plain])
}

fn pg(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	lower_pgsql_ddl_definitions_with(&stmt, catalog)
		.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
}

fn my(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	lower_mysql_ddl_definitions_with(&stmt, catalog)
		.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
}

fn refusal(result: Result<Vec<String>, PlanError>) -> PlanError {
	result.expect_err("the statement is refused")
}

#[test]
fn a_key_over_several_columns_keeps_the_columns_as_they_are_and_is_enforced_by_two_events() {
	let sql = pg(
		&database(),
		"ALTER TABLE child ADD CONSTRAINT fk_child FOREIGN KEY (x, y) REFERENCES parent (a, b) \
		 ON DELETE CASCADE ON UPDATE RESTRICT",
	)
	.unwrap();
	assert_eq!(sql.len(), 1, "{sql:#?}");
	let block = &sql[0];
	// The rows already written are checked before anything is defined.
	assert!(
		block.contains(
			"THROW 'insert or update on table \"child\" violates foreign key constraint \"fk_child\"'"
		),
		"{block}"
	);
	// The columns are no links: no field is altered.
	assert!(!block.contains("ALTER FIELD"), "{block}");
	// The lookups are served by an index of the key's columns, which PostgreSQL does not list.
	assert!(block.contains("DEFINE INDEX `fk_idx:fk_child` ON child FIELDS x, y"), "{block}");
	assert!(
		block.contains(
			"UPSERT __sql_metadata:['index', 'child', 'fk_idx:fk_child'] CONTENT { kind: \
			 'hidden-index', table: 'child', name: 'fk_idx:fk_child', version: 1, payload: {  } } \
			 RETURN NONE"
		),
		"{block}"
	);
	// The event of the table that holds the key looks the values up in the target.
	assert!(block.contains("DEFINE EVENT fk_child ON child"), "{block}");
	assert!(
		block.contains(
			"UPSERT __sql_metadata:['event', 'child', 'fk_child'] CONTENT { kind: 'foreign-key', \
			 table: 'child', name: 'fk_child', version: 1, payload: { columns: ['x', 'y'], target: \
			 'parent', targetColumns: ['a', 'b'], onDelete: 'c', onUpdate: 'r' } } RETURN NONE"
		),
		"{block}"
	);
	assert!(block.contains("FROM parent WHERE a = $after.x AND b = $after.y LIMIT 1"), "{block}");
	// The event of the target carries out the actions.
	assert!(block.contains("ON parent"), "{block}");
	// No definition carries a comment: nothing is kept in one.
	assert!(!block.contains("COMMENT"), "{block}");
	assert!(!block.contains("surrealdb:"), "{block}");
	assert!(block.contains("DELETE child WHERE x = $before.a AND y = $before.b"), "{block}");
	assert!(
		block.contains("violates foreign key constraint \"fk_child\" on table \"child\""),
		"{block}"
	);
}

#[test]
fn a_key_to_a_column_other_than_the_id_is_enforced_the_same_way() {
	let sql =
		pg(&database(), "ALTER TABLE solo ADD FOREIGN KEY (p) REFERENCES parent (code)").unwrap();
	let block = &sql[0];
	assert!(block.contains("DEFINE EVENT solo_p_fkey ON solo"), "{block}");
	assert!(block.contains("FROM parent WHERE code = $after.p LIMIT 1"), "{block}");
	assert!(!block.contains("ALTER FIELD"), "{block}");
}

#[test]
fn a_key_over_the_id_alone_is_a_record_link_and_defines_no_event() {
	let sql = pg(&database(), "CREATE TABLE t2 (id INT PRIMARY KEY, p INT REFERENCES plain (id))")
		.unwrap()
		.join("\n");
	assert!(sql.contains("REFERENCE"), "{sql}");
	assert!(!sql.contains("DEFINE EVENT"), "{sql}");
}

#[test]
fn a_key_is_refused_unless_a_unique_key_of_the_target_covers_the_columns_it_references() {
	// PostgreSQL asks for the columns of a unique key in any order, and no others.
	let ok = pg(&database(), "ALTER TABLE child ADD FOREIGN KEY (y, x) REFERENCES parent (b, a)");
	assert!(ok.is_ok(), "{ok:?}");
	for sql in [
		"ALTER TABLE child ADD FOREIGN KEY (x) REFERENCES parent (a)",
		"ALTER TABLE child ADD FOREIGN KEY (x) REFERENCES parent (b)",
		"ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, code)",
	] {
		let error = refusal(pg(&database(), sql));
		assert_eq!(error.pg_sqlstate(), "42830", "{sql}: {error}");
		assert_eq!(
			error.to_string(),
			"there is no unique constraint matching given keys for referenced table \"parent\"",
			"{sql}"
		);
	}
	// MySQL asks for the columns of a unique key in the order the key lists them.
	let ok = my(&database(), "ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, b)");
	assert!(ok.is_ok(), "{ok:?}");
	for sql in [
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (y, x) REFERENCES parent (b, a)",
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (b)",
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (a)",
	] {
		let error = refusal(my(&database(), sql));
		assert_eq!(error.mysql_error_code(), 6125, "{sql}: {error}");
		assert_eq!(
			error.to_string(),
			"Failed to add the foreign key constraint. Missing unique key for constraint 'fk' in \
			 the referenced table 'parent'",
			"{sql}"
		);
	}
}

#[test]
fn a_key_that_names_more_or_fewer_referenced_columns_than_it_has_is_refused() {
	let error =
		refusal(pg(&database(), "ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a)"));
	assert_eq!(error.pg_sqlstate(), "42830", "{error}");
	let error = refusal(my(
		&database(),
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x, y) REFERENCES parent (a)",
	));
	assert_eq!(error.mysql_error_code(), 1239, "{error}");
	let error = refusal(pg(
		&database(),
		"ALTER TABLE child ADD FOREIGN KEY (nope) REFERENCES parent (code)",
	));
	assert_eq!(error.pg_sqlstate(), "42703", "{error}");
}

#[test]
fn an_action_that_is_not_carried_out_is_refused() {
	for sql in [
		"ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, b) ON DELETE SET DEFAULT",
		"ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, b) ON UPDATE SET DEFAULT",
	] {
		let error = refusal(pg(&database(), sql));
		assert_eq!(error.pg_sqlstate(), "0A000", "{sql}: {error}");
	}
	let error = refusal(my(
		&database(),
		"ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, b) ON UPDATE SET DEFAULT",
	));
	assert_eq!(error.mysql_error_code(), 1235, "{error}");
}

#[test]
fn a_key_on_the_id_column_that_is_not_a_reference_to_an_id_is_refused() {
	let error = refusal(pg(
		&database(),
		"ALTER TABLE child ADD FOREIGN KEY (id, x) REFERENCES parent (a, b)",
	));
	assert_eq!(error.pg_sqlstate(), "0A000", "{error}");
}

#[test]
fn a_create_table_defines_the_events_after_its_fields_and_indexes() {
	let sql = pg(
		&database(),
		"CREATE TABLE link (id INT PRIMARY KEY, x INT, y INT, \
		 CONSTRAINT fk_link FOREIGN KEY (x, y) REFERENCES parent (a, b) ON DELETE SET NULL)",
	)
	.unwrap();
	let at = |needle: &str| {
		sql.iter()
			.position(|statement| statement.contains(needle))
			.unwrap_or_else(|| panic!("{needle}: {sql:#?}"))
	};
	assert!(at("DEFINE TABLE link") < at("DEFINE FIELD x ON link"), "{sql:#?}");
	assert!(at("DEFINE FIELD y ON link") < at("DEFINE INDEX `fk_idx:fk_link` ON link"), "{sql:#?}");
	assert!(
		at("DEFINE INDEX `fk_idx:fk_link` ON link") < at("DEFINE EVENT fk_link ON link"),
		"{sql:#?}"
	);
	assert!(at("DEFINE EVENT fk_link ON link") < at("ON parent"), "{sql:#?}");
	// The columns hold their own values: no field is a link.
	assert!(sql.iter().all(|statement| !statement.contains("REFERENCE")), "{sql:#?}");
	assert!(sql[at("DEFINE FIELD x ON link")].contains("TYPE none | null | i32"), "{sql:#?}");
	assert!(
		sql.iter()
			.any(|s| s.contains("UPDATE child SET")
				|| s.contains("UPDATE link SET x = NONE, y = NONE")),
		"{sql:#?}"
	);
}

#[test]
fn a_key_of_a_new_table_to_its_own_columns_is_judged_against_the_keys_the_statement_declares() {
	let ok = pg(
		&MemoryCatalog::new(),
		"CREATE TABLE node (col INT, rw INT, pcol INT, prw INT, PRIMARY KEY (col, rw), \
		 FOREIGN KEY (pcol, prw) REFERENCES node (col, rw) ON DELETE CASCADE)",
	)
	.unwrap();
	assert!(ok.iter().any(|s| s.contains("DEFINE EVENT node_pcol_prw_fkey ON node")), "{ok:#?}");
	let error = refusal(pg(
		&MemoryCatalog::new(),
		"CREATE TABLE node (col INT, rw INT, pcol INT, prw INT, PRIMARY KEY (col), \
		 FOREIGN KEY (pcol, prw) REFERENCES node (col, rw))",
	));
	assert_eq!(error.pg_sqlstate(), "42830", "{error}");
	let ok = my(
		&MemoryCatalog::new(),
		"CREATE TABLE node (col INT, rw INT, pcol INT, prw INT, PRIMARY KEY (col, rw), \
		 CONSTRAINT fk_node FOREIGN KEY (pcol, prw) REFERENCES node (col, rw) ON DELETE CASCADE \
		 ON UPDATE CASCADE)",
	)
	.unwrap();
	assert!(ok.iter().any(|s| s.contains("DEFINE EVENT fk_node ON node")), "{ok:#?}");
	// MySQL lists the index of the key's columns under the name of the constraint.
	assert!(
		ok.iter().any(|s| s.contains("DEFINE INDEX fk_node ON node FIELDS pcol, prw")),
		"{ok:#?}"
	);
	assert!(ok.iter().all(|s| !s.contains("fk_idx:")), "{ok:#?}");
}

#[test]
fn an_index_that_serves_the_columns_of_the_key_is_used_and_no_other_is_defined() {
	let catalog = MemoryCatalog::new().with_listed_tables(vec![
		TableSchema::new("parent", columns(&["id", "a", "b"]))
			.with_schema("public")
			.with_indexes(vec![index("parent_a_b_pk", &["a", "b"], true)]),
		TableSchema::new("child", columns(&["id", "x", "y"]))
			.with_schema("public")
			.with_indexes(vec![index("child_x_y_idx", &["x", "y", "id"], false)]),
	]);
	let sql =
		my(&catalog, "ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, b)").unwrap();
	assert!(!sql[0].contains("DEFINE INDEX"), "{sql:#?}");
}

#[test]
fn a_key_set_to_null_over_a_column_that_cannot_hold_null_is_refused_by_mysql() {
	let mut child = ColumnInfo::new("x", 1);
	child.is_nullable = false;
	let catalog = MemoryCatalog::new().with_listed_tables(vec![
		TableSchema::new("parent", columns(&["id", "a"]))
			.with_schema("public")
			.with_indexes(vec![index("parent_a_uniq", &["a"], true)]),
		TableSchema::new("child", vec![ColumnInfo::new("id", 0), child]).with_schema("public"),
	]);
	let error = refusal(my(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (a) ON DELETE SET NULL",
	));
	assert_eq!(error.mysql_error_code(), 1830, "{error}");
	assert_eq!(
		error.to_string(),
		"Column 'x' cannot be NOT NULL: needed in a foreign key constraint 'fk' SET NULL"
	);
}

/// The catalog after the MySQL statements `statements` have run, as one request sees it.
fn after(statements: &[&str]) -> StagedCatalog<'static> {
	let base: &'static MemoryCatalog = Box::leak(Box::new(database()));
	let mut staged = StagedCatalog::new(base);
	for sql in statements {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		let exprs = lower_mysql_ddl_definitions_with(&stmt, &staged).expect("lowers");
		staged.stage(&exprs);
	}
	staged
}

/// The same, for PostgreSQL statements.
fn after_pg(statements: &[&str]) -> StagedCatalog<'static> {
	after_pg_over(database(), statements)
}

/// The same, over the database `base`.
fn after_pg_over(base: MemoryCatalog, statements: &[&str]) -> StagedCatalog<'static> {
	let base: &'static MemoryCatalog = Box::leak(Box::new(base));
	let mut staged = StagedCatalog::new(base);
	for sql in statements {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = lower_pgsql_ddl_definitions_with(&stmt, &staged).expect("lowers");
		staged.stage(&exprs);
	}
	staged
}

#[test]
fn a_name_a_key_of_the_table_has_is_refused() {
	let staged =
		after(&["ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (code)"]);
	let error = refusal(my(
		&staged,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (y) REFERENCES parent (code)",
	));
	// The wire layer reads the number (1826) off this wording.
	assert_eq!(error.to_string(), "planning error: Duplicate foreign key constraint name 'fk'");
	let staged =
		after_pg(&["ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (code)"]);
	let error = refusal(pg(
		&staged,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (y) REFERENCES parent (code)",
	));
	assert_eq!(error.pg_sqlstate(), "42710", "{error}");
}

fn keys(catalog: &dyn BinderCatalog, table: &str) -> Vec<ForeignKeyInfo> {
	catalog.foreign_keys(None, table).unwrap_or_default()
}

#[test]
fn a_key_is_listed_with_its_columns_target_and_actions_once_its_events_are_defined() {
	let catalog = after(&[
		"ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b) \
		 ON DELETE CASCADE ON UPDATE RESTRICT",
	]);
	let listed = keys(&catalog, "child");
	assert_eq!(listed.len(), 1, "{listed:#?}");
	let key = &listed[0];
	assert_eq!(key.constraint_name("child"), "fk_two");
	assert_eq!(key.columns, ["x", "y"]);
	assert_eq!(key.target_table, "parent");
	assert_eq!(key.target_columns, ["a", "b"]);
	assert_eq!(key.on_delete, ReferentialAction::Cascade);
	assert_eq!(key.on_update, ReferentialAction::Restrict);
	// The index MySQL creates for the key's columns is listed under the constraint's name.
	let table = catalog.constraint_tables().into_iter().find(|t| t.name == "child").unwrap();
	assert!(table.indexes.iter().any(|i| i.name == "fk_two" && i.columns == ["x", "y"]));
}

#[test]
fn a_key_is_dropped_by_its_name_with_its_events_and_the_index_stays() {
	let catalog = after(&[
		"ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	]);
	for sql in
		["ALTER TABLE child DROP FOREIGN KEY fk_two", "ALTER TABLE child DROP CONSTRAINT fk_two"]
	{
		let dropped = my(&catalog, sql).unwrap();
		assert_eq!(dropped.len(), 3, "{dropped:#?}");
		assert!(dropped[0].starts_with("REMOVE EVENT fk_two ON child"), "{dropped:#?}");
		assert!(dropped[1].contains("ON parent"), "{dropped:#?}");
		assert!(dropped.iter().all(|s| !s.contains("REMOVE FIELD") && !s.contains("ALTER FIELD")));
	}
	let mut staged = StagedCatalog::new(&catalog);
	let stmt = surrealdb_mysql::parse_statement("ALTER TABLE child DROP FOREIGN KEY fk_two")
		.expect("parse");
	staged.stage(&lower_mysql_ddl_definitions_with(&stmt, &catalog).unwrap());
	assert!(keys(&staged, "child").is_empty());
	// PostgreSQL drops it by name too.
	let dropped = pg(&catalog, "ALTER TABLE child DROP CONSTRAINT fk_two").unwrap();
	assert!(dropped[0].starts_with("REMOVE EVENT fk_two ON child"), "{dropped:#?}");
}

#[test]
fn a_table_that_holds_a_key_lets_go_of_its_target_when_it_is_dropped() {
	let catalog = after(&[
		"ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	]);
	let dropped = my(&catalog, "DROP TABLE child").unwrap();
	assert!(dropped[0].starts_with("REMOVE EVENT"), "{dropped:#?}");
	assert!(dropped[0].contains("ON parent"), "{dropped:#?}");
	assert!(dropped.last().unwrap().starts_with("REMOVE TABLE child"), "{dropped:#?}");
	// PostgreSQL lets go of the target without CASCADE too: the key is the dropped table's own.
	let dropped = pg(&catalog, "DROP TABLE child").unwrap();
	assert!(dropped[0].starts_with("REMOVE EVENT"), "{dropped:#?}");
	assert!(dropped[0].contains("ON parent"), "{dropped:#?}");
	assert!(dropped.last().unwrap().starts_with("REMOVE TABLE child"), "{dropped:#?}");
	// The target of a key cannot be dropped while the key exists.
	let error = refusal(my(&catalog, "DROP TABLE parent"));
	assert_eq!(error.mysql_error_code(), 3730, "{error}");
	let error = refusal(pg(&catalog, "DROP TABLE parent"));
	assert_eq!(error.pg_sqlstate(), "2BP01", "{error}");
	// With CASCADE, PostgreSQL drops the key with it.
	let dropped = pg(&catalog, "DROP TABLE parent CASCADE").unwrap();
	assert!(dropped[0].starts_with("REMOVE EVENT fk_two ON child"), "{dropped:#?}");
}

#[test]
fn the_name_a_key_is_given_is_the_name_of_its_constraint_in_both_dialects() {
	// MySQL numbers the unnamed keys of a table from 1, links and keys over columns alike.
	let sql = my(
		&MemoryCatalog::new(),
		"CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT, \
		 FOREIGN KEY (a) REFERENCES m (id), \
		 FOREIGN KEY (b, c) REFERENCES m (x, y), \
		 FOREIGN KEY (c) REFERENCES m (z))",
	)
	.unwrap();
	assert!(sql.iter().any(|s| s.contains("DEFINE EVENT t_ibfk_2 ON t")), "{sql:#?}");
	assert!(sql.iter().any(|s| s.contains("DEFINE EVENT t_ibfk_3 ON t")), "{sql:#?}");
	// PostgreSQL names the key of several columns after all of them.
	let sql = pg(
		&MemoryCatalog::new(),
		"CREATE TABLE t (id INT PRIMARY KEY, b INT, c INT, FOREIGN KEY (b, c) REFERENCES m (x, y))",
	)
	.unwrap();
	assert!(sql.iter().any(|s| s.contains("DEFINE EVENT t_b_c_fkey ON t")), "{sql:#?}");
}

#[test]
fn a_name_that_holds_a_control_character_is_carried_by_the_row_as_it_is() {
	let staged = after_pg(&[
		"ALTER TABLE child ADD CONSTRAINT \"a\u{1f}b\u{1e}c\" FOREIGN KEY (x) REFERENCES parent \
		 (code)",
	]);
	let listed = keys(&staged, "child");
	assert_eq!(listed.len(), 1, "{listed:#?}");
	assert_eq!(listed[0].constraint_name("child"), "a\u{1f}b\u{1e}c");
	assert_eq!(listed[0].columns, ["x"]);
	assert_eq!(listed[0].target_columns, ["code"]);
}

/// `database()` with the kinds of the columns the compatibility of a key is judged on:
/// `parent.a` and `parent.b` hold integers, `parent.code` text, `child.x` text and `child.y` an
/// integer.
fn typed_database() -> MemoryCatalog {
	let shape = |kind: Kind| ColumnShape::new(Some(kind), None, false);
	database()
		.with_column_shape("parent", "a", shape(Kind::I32))
		.with_column_shape("parent", "b", shape(Kind::I32))
		.with_column_shape("parent", "code", shape(Kind::String))
		.with_column_shape("child", "x", shape(Kind::String))
		.with_column_shape(
			"child",
			"y",
			shape(Kind::Either(vec![Kind::None, Kind::Null, Kind::I32])),
		)
}

#[test]
fn columns_whose_values_cannot_be_compared_are_refused_in_the_order_each_dialect_judges() {
	let catalog = typed_database();
	// `x` holds text and `a` integers.
	let error = refusal(my(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (a)",
	));
	assert_eq!(error.mysql_error_code(), 3780, "{error}");
	assert_eq!(
		error.to_string(),
		"Referencing column 'x' and referenced column 'a' in foreign key constraint 'fk' are \
		 incompatible."
	);
	// MySQL judges the types before it looks for the unique key, PostgreSQL after.
	let error = refusal(my(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (b)",
	));
	assert_eq!(error.mysql_error_code(), 3780, "{error}");
	let error = refusal(pg(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (b)",
	));
	assert_eq!(error.pg_sqlstate(), "42830", "{error}");
	let error = refusal(pg(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (a)",
	));
	assert_eq!(error.pg_sqlstate(), "42830", "{error}");
	// A nullable integer column holds integers, which `a` alone has no unique key to serve.
	let error =
		refusal(my(&catalog, "ALTER TABLE child ADD FOREIGN KEY (y) REFERENCES parent (a)"));
	assert_eq!(error.mysql_error_code(), 6125, "{error}");
	let ok = my(&catalog, "ALTER TABLE child ADD FOREIGN KEY (x) REFERENCES parent (code)");
	assert!(ok.is_ok(), "{ok:?}");
	// The columns of a table that is being created are typed by what it declares.
	let error = refusal(pg(
		&catalog,
		"CREATE TABLE t (n INT, CONSTRAINT fk FOREIGN KEY (n) REFERENCES parent (code))",
	));
	assert_eq!(error.pg_sqlstate(), "42804", "{error}");
	assert_eq!(error.to_string(), "foreign key constraint \"fk\" cannot be implemented");
	let error = refusal(my(
		&catalog,
		"CREATE TABLE t (n INT, CONSTRAINT fk FOREIGN KEY (n) REFERENCES parent (code))",
	));
	assert_eq!(error.mysql_error_code(), 3780, "{error}");
	let ok = my(
		&catalog,
		"CREATE TABLE t (n VARCHAR(5), CONSTRAINT fk FOREIGN KEY (n) REFERENCES parent (code))",
	);
	assert!(ok.is_ok(), "{ok:?}");
}

#[test]
fn a_referenced_column_the_target_lacks_is_a_missing_column() {
	let error = refusal(my(
		&database(),
		"ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES parent (zz)",
	));
	assert_eq!(error.mysql_error_code(), 3734, "{error}");
	assert_eq!(
		error.to_string(),
		"Failed to add the foreign key constraint. Missing column 'zz' for constraint 'fk' in the \
		 referenced table 'parent'"
	);
}

#[test]
fn a_referenced_column_named_twice_is_refused_by_postgresql() {
	let error = refusal(pg(
		&database(),
		"ALTER TABLE child ADD FOREIGN KEY (x, y) REFERENCES parent (a, a)",
	));
	assert_eq!(error.pg_sqlstate(), "42701", "{error}");
	assert_eq!(
		error.to_string(),
		"foreign key referenced-columns list must not contain duplicates"
	);
}

/// `parent` has a unique key over `(a, b)` and an index over `b`; `child` has the columns `x`,
/// `y` and `z`; the columns of the key hold integers.
fn guarded() -> MemoryCatalog {
	let shape = |kind: Kind| ColumnShape::new(Some(kind), None, false);
	let nullable = || Kind::Either(vec![Kind::None, Kind::Null, Kind::I32]);
	let parent =
		TableSchema::new("parent", columns(&["id", "a", "b"])).with_schema("public").with_indexes(
			vec![index("parent_a_b_pk", &["a", "b"], true), index("parent_loose", &["b"], false)],
		);
	let child = TableSchema::new("child", columns(&["id", "x", "y", "z"])).with_schema("public");
	MemoryCatalog::new()
		.with_listed_tables(vec![parent, child])
		.with_column_shape("parent", "a", shape(Kind::I32))
		.with_column_shape("parent", "b", shape(Kind::I32))
		.with_column_shape("child", "x", shape(nullable()))
		.with_column_shape("child", "y", shape(nullable()))
}

fn keyed_my() -> StagedCatalog<'static> {
	let base: &'static MemoryCatalog = Box::leak(Box::new(guarded()));
	let mut staged = StagedCatalog::new(base);
	let sql = "ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)";
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	let exprs = lower_mysql_ddl_definitions_with(&stmt, &staged).expect("lowers");
	staged.stage(&exprs);
	staged
}

fn keyed_pg() -> StagedCatalog<'static> {
	let base: &'static MemoryCatalog = Box::leak(Box::new(guarded()));
	let mut staged = StagedCatalog::new(base);
	let sql = "ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)";
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let exprs = lower_pgsql_ddl_definitions_with(&stmt, &staged).expect("lowers");
	staged.stage(&exprs);
	staged
}

#[test]
fn a_column_a_key_holds_or_refers_to_is_not_dropped_in_mysql() {
	let catalog = keyed_my();
	let error = refusal(my(&catalog, "ALTER TABLE child DROP COLUMN y"));
	assert_eq!(error.mysql_error_code(), 1828, "{error}");
	assert_eq!(
		error.to_string(),
		"Cannot drop column 'y': needed in a foreign key constraint 'fk_two'"
	);
	let error = refusal(my(&catalog, "ALTER TABLE parent DROP COLUMN a"));
	assert_eq!(error.mysql_error_code(), 1829, "{error}");
	assert_eq!(
		error.to_string(),
		"Cannot drop column 'a': needed in a foreign key constraint 'fk_two' of table 'child'"
	);
	// A column no key uses is dropped as before.
	let sql = my(&catalog, "ALTER TABLE child DROP COLUMN z").unwrap();
	assert_eq!(sql.last().map(String::as_str), Some("REMOVE FIELD z ON child"), "{sql:#?}");
}

#[test]
fn a_column_a_key_holds_is_dropped_with_the_key_in_postgresql_and_one_it_refers_to_is_not() {
	let catalog = keyed_pg();
	let sql = pg(&catalog, "ALTER TABLE child DROP COLUMN x").unwrap();
	assert!(sql[0].starts_with("REMOVE EVENT"), "{sql:#?}");
	assert!(sql.iter().any(|statement| statement.contains("fk_two")), "{sql:#?}");
	assert!(sql.last().unwrap().starts_with("REMOVE FIELD x ON child"), "{sql:#?}");
	let error = refusal(pg(&catalog, "ALTER TABLE parent DROP COLUMN a"));
	assert_eq!(error.pg_sqlstate(), "2BP01", "{error}");
	assert_eq!(
		error.to_string(),
		"cannot drop column a of table parent because other objects depend on it"
	);
}

#[test]
fn the_index_a_key_needs_is_not_dropped() {
	let catalog = keyed_my();
	// The only unique key over the referenced columns, and the index MySQL creates for the key.
	let error = refusal(my(&catalog, "ALTER TABLE parent DROP INDEX parent_a_b_pk"));
	assert_eq!(error.mysql_error_code(), 1553, "{error}");
	assert_eq!(
		error.to_string(),
		"Cannot drop index 'parent_a_b_pk': needed in a foreign key constraint"
	);
	let error = refusal(my(&catalog, "ALTER TABLE child DROP INDEX fk_two"));
	assert_eq!(error.mysql_error_code(), 1553, "{error}");
	let error = refusal(pg(&keyed_pg(), "ALTER TABLE parent DROP CONSTRAINT parent_pkey"));
	assert_eq!(error.pg_sqlstate(), "2BP01", "{error}");
	assert_eq!(
		error.to_string(),
		"cannot drop constraint parent_pkey on table parent because other objects depend on it"
	);
	// An index no key needs is dropped.
	let sql = my(&catalog, "ALTER TABLE parent DROP INDEX parent_loose").unwrap();
	assert_eq!(
		sql.last().map(String::as_str),
		Some("REMOVE INDEX parent_loose ON parent"),
		"{sql:#?}"
	);
}

#[test]
fn a_fulltext_index_and_a_key_of_one_table_are_each_dropped_by_their_own_rules() {
	let mut catalog = keyed_my();
	for sql in
		["ALTER TABLE child ADD COLUMN t TEXT", "ALTER TABLE child ADD FULLTEXT KEY ft_zt (z, t)"]
	{
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		let exprs = lower_mysql_ddl_definitions_with(&stmt, &catalog).expect("lowers");
		catalog.stage(&exprs);
	}
	// The FULLTEXT index goes with every engine index that holds it, by either statement.
	for sql in ["DROP INDEX ft_zt ON child", "ALTER TABLE child DROP INDEX ft_zt"] {
		let removed = my(&catalog, sql).unwrap().join("\n");
		assert_eq!(removed.matches("REMOVE INDEX").count(), 2, "{sql}: {removed}");
		assert!(removed.contains("REMOVE INDEX ft_zt ON child"), "{sql}: {removed}");
		assert!(removed.contains("REMOVE INDEX ft_zt__2 ON child"), "{sql}: {removed}");
	}
	// The index the key needs is refused although the table has a FULLTEXT index.
	for sql in ["DROP INDEX fk_two ON child", "ALTER TABLE child DROP INDEX fk_two"] {
		let error = refusal(my(&catalog, sql));
		assert_eq!(error.mysql_error_code(), 1553, "{sql}: {error}");
	}
	// The key still holds its columns, whichever index the table has.
	let error = refusal(my(&catalog, "ALTER TABLE child DROP COLUMN y"));
	assert_eq!(error.mysql_error_code(), 1828, "{error}");
}

#[test]
fn a_column_a_key_holds_is_not_redeclared_with_values_that_cannot_be_compared() {
	let catalog = keyed_my();
	let error = refusal(my(&catalog, "ALTER TABLE child MODIFY COLUMN y VARCHAR(5)"));
	assert_eq!(error.mysql_error_code(), 3780, "{error}");
	let error = refusal(my(&catalog, "ALTER TABLE parent MODIFY COLUMN a VARCHAR(5) NOT NULL"));
	assert_eq!(error.mysql_error_code(), 3780, "{error}");
	let ok = my(&catalog, "ALTER TABLE child MODIFY COLUMN y BIGINT");
	assert!(ok.is_ok(), "{ok:?}");
	let error = refusal(pg(&keyed_pg(), "ALTER TABLE child ALTER COLUMN y TYPE text"));
	assert_eq!(error.pg_sqlstate(), "42804", "{error}");
	let ok = pg(&keyed_pg(), "ALTER TABLE child ALTER COLUMN y TYPE bigint");
	assert!(ok.is_ok(), "{ok:?}");
}

#[test]
fn a_key_named_with_a_double_quote_is_refused_because_its_violations_could_not_be_worded() {
	let error = refusal(pg(
		&database(),
		"ALTER TABLE child ADD CONSTRAINT \"a\"\"b\" FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	));
	assert_eq!(error.pg_sqlstate(), "0A000", "{error}");
	let error = refusal(my(
		&database(),
		"ALTER TABLE child ADD CONSTRAINT `a\"b` FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	));
	assert_eq!(error.mysql_error_code(), 1235, "{error}");
}

#[test]
fn a_key_over_a_column_that_is_itself_a_link_normalizes_record_links() {
	let shape = |kind: Kind| ColumnShape::new(Some(kind), None, false);
	let catalog = database()
		.with_column_shape("parent", "a", shape(Kind::Record(vec!["other".into()])))
		.with_column_shape("parent", "b", shape(Kind::I32));
	let pg_sql = pg(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk_child FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	)
	.expect("fk-over-fk lowers in PostgreSQL");
	assert!(pg_sql.iter().any(|s| s.contains("a = type::record('other', $after.x)")), "{pg_sql:?}");
	assert!(pg_sql.iter().any(|s| s.contains("record::id($before.a)")), "{pg_sql:?}");
	let my_sql = my(
		&catalog,
		"ALTER TABLE child ADD CONSTRAINT fk_child FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	)
	.expect("fk-over-fk lowers in MySQL");
	assert!(my_sql.iter().any(|s| s.contains("a = type::record('other', $after.x)")), "{my_sql:?}");
}

#[test]
fn a_create_table_that_declares_a_link_and_a_key_over_the_same_column_lowers() {
	let pg_sql = pg(
		&database(),
		"CREATE TABLE t (id INT PRIMARY KEY, x INT REFERENCES solo (id), y INT, \
		 FOREIGN KEY (x, y) REFERENCES parent (a, b))",
	)
	.expect("combined link + emulated fk lowers in PostgreSQL");
	assert!(pg_sql.iter().any(|s| s.contains("record::id($after.x)")), "{pg_sql:?}");
	assert!(pg_sql.iter().any(|s| s.contains("x = type::record('solo', $before.a)")), "{pg_sql:?}");
	let my_sql = my(
		&database(),
		"CREATE TABLE t (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x) REFERENCES solo (id), \
		 FOREIGN KEY (x, y) REFERENCES parent (a, b))",
	)
	.expect("combined link + emulated fk lowers in MySQL");
	assert!(my_sql.iter().any(|s| s.contains("record::id($after.x)")), "{my_sql:?}");
}

/// The block `sql` lowers to over `catalog`, with the rows of the metadata table settled, as text.
fn settled_pg(catalog: &dyn BinderCatalog, sql: &str) -> String {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	super::ddl::lower_pgsql_ddl_with(&stmt, catalog).expect("lowers")[0].to_sql()
}

#[test]
fn the_index_that_only_serves_a_key_is_no_index_of_the_table_once_its_row_says_so() {
	let staged = after_pg(&[
		"ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	]);
	let table = staged.constraint_tables().into_iter().find(|t| t.name == "child").unwrap();
	assert!(table.indexes.is_empty(), "{:#?}", table.indexes);
	assert_eq!(keys(&staged, "child").len(), 1);
}

#[test]
fn a_key_is_forgotten_with_its_event_and_its_row_is_removed_with_it() {
	let catalog = after_pg_over(
		database().with_metadata_table(true),
		&["ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)"],
	);
	let sql = settled_pg(&catalog, "ALTER TABLE child DROP CONSTRAINT fk_two");
	for removed in [
		"DELETE __sql_metadata:['event', 'child', 'fk_two'] RETURN NONE",
		"DELETE __sql_metadata:['index', 'child', 'fk_idx:fk_two'] RETURN NONE",
	] {
		assert!(sql.contains(removed), "{sql}");
	}
	let sql = settled_pg(&catalog, "DROP TABLE child");
	assert!(sql.contains(&crate::catalog::metadata::remove_table("child").to_sql()), "{sql}");
}

#[test]
fn a_key_that_replaces_another_of_its_name_writes_its_own_row_and_clears_none() {
	let sql = settled_pg(
		&database().with_metadata_table(true),
		"ALTER TABLE child ADD CONSTRAINT fk_two FOREIGN KEY (x, y) REFERENCES parent (a, b)",
	);
	// The rows of the key are written, not cleared first: the same block replaces them.
	assert!(sql.contains("UPSERT __sql_metadata:['event', 'child', 'fk_two']"), "{sql}");
	assert!(sql.contains("UPSERT __sql_metadata:['index', 'child', 'fk_idx:fk_two']"), "{sql}");
	assert!(!sql.contains("DELETE __sql_metadata:['event', 'child', 'fk_two']"), "{sql}");
	assert!(!sql.contains("surrealdb:"), "{sql}");
}
