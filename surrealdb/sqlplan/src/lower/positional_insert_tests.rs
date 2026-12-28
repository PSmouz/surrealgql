//! An `INSERT ... VALUES` that lists no columns gives its values to the columns of the table by
//! position, in the order [`BinderCatalog::positional_columns`] gives: it lowers as the `INSERT`
//! that lists those columns does. A catalog that does not give the order, as the datastore's does
//! not for a stored table, has the statement refused.

use surrealdb_types::ToSql;

use crate::catalog::{BinderCatalog, ColumnInfo, MemoryCatalog, TableSchema};
use crate::lower::write::*;
use crate::{PlanError, lower_pgsql_insert_select, pgsql_insert_needs_plan};

/// A table `t` that declares the columns `id`, `a` and `b` in that order, of which `a` and `b` hold
/// NULL when they are left out, a table `u` that declares `a` and `b` and no `id`, and a table `w`
/// that declares `v` and then `id`.
fn catalog() -> MemoryCatalog {
	MemoryCatalog::new()
		.with_positional_columns("t", &["id", "a", "b"])
		.with_null_columns("t", &["a", "b"])
		.with_positional_columns("u", &["a", "b"])
		.with_positional_columns("w", &["v", "id"])
}

fn insert_of(sql: &str) -> surrealdb_pgsql::ast::stmt::InsertStmt {
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Insert(insert) = &stmts[0] else {
		panic!("expected an INSERT: {sql}");
	};
	(**insert).clone()
}

fn pg_result(sql: &str, catalog: &dyn BinderCatalog) -> Result<String, PlanError> {
	lower_pgsql_insert(&insert_of(sql), catalog).map(|lowered| lowered.to_sql())
}

fn pg(sql: &str, catalog: &dyn BinderCatalog) -> String {
	pg_result(sql, catalog).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn my_result(sql: &str, catalog: &dyn BinderCatalog) -> Result<String, PlanError> {
	use surrealdb_mysql::ast::stmt::Statement;
	let stmts = surrealdb_mysql::parse_statements(sql).unwrap();
	if let Statement::Insert(insert) = &stmts[0] {
		return lower_mysql_insert(insert, catalog).map(|lowered| lowered.to_sql());
	}
	if let Statement::Replace(replace) = &stmts[0] {
		return lower_mysql_replace(replace, catalog).map(|lowered| lowered.to_sql());
	}
	panic!("expected an INSERT or a REPLACE: {sql}")
}

fn my(sql: &str, catalog: &dyn BinderCatalog) -> String {
	my_result(sql, catalog).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// `unlisted` and `listed` lower to one statement.
fn same_as_listed(unlisted: &str, listed: &str, catalog: &dyn BinderCatalog) {
	assert_eq!(pg(unlisted, catalog), pg(listed, catalog), "{unlisted}");
}

fn custom(message: &str) -> PlanError {
	PlanError::Custom(message.to_owned())
}

/// A catalog that only records what it is asked, as the datastore's does before it reads the
/// tables: it describes nothing and defers the refusals that rest on the schema.
struct Recording;

impl BinderCatalog for Recording {
	fn get_table(&self, _schema: Option<&str>, _name: &str) -> Option<TableSchema> {
		None
	}

	fn defers_schema_checks(&self) -> bool {
		true
	}
}

#[test]
fn values_are_given_to_the_columns_in_order() {
	same_as_listed(
		"INSERT INTO t VALUES (1, 5, 'x')",
		"INSERT INTO t (id, a, b) VALUES (1, 5, 'x')",
		&catalog(),
	);
	let lowered = pg("INSERT INTO t VALUES (1, 5, 'x')", &catalog());
	assert!(lowered.contains("(id, a, b) VALUES (1, 5, 'x')"), "{lowered}");
}

#[test]
fn every_row_of_a_multi_row_insert_is_given_to_the_columns() {
	same_as_listed(
		"INSERT INTO t VALUES (1, 5, 'x'), (2, 6, 'y'), (3, 7, 'z')",
		"INSERT INTO t (id, a, b) VALUES (1, 5, 'x'), (2, 6, 'y'), (3, 7, 'z')",
		&catalog(),
	);
}

#[test]
fn default_in_a_position_is_the_default_of_that_column() {
	same_as_listed(
		"INSERT INTO t VALUES (1, DEFAULT, 'x')",
		"INSERT INTO t (id, a, b) VALUES (1, DEFAULT, 'x')",
		&catalog(),
	);
}

#[test]
fn fewer_values_than_columns_leave_the_rest_to_the_table() {
	same_as_listed(
		"INSERT INTO t VALUES (1, 5)",
		"INSERT INTO t (id, a) VALUES (1, 5)",
		&catalog(),
	);
	same_as_listed("INSERT INTO t VALUES (1)", "INSERT INTO t (id) VALUES (1)", &catalog());
	let lowered = pg("INSERT INTO t VALUES (1, 5)", &catalog());
	assert!(lowered.contains("(id, a, b) VALUES (1, 5, NULL)"), "{lowered}");
}

#[test]
fn more_values_than_columns_are_refused() {
	let refused = custom("INSERT has more expressions than target columns");
	assert_eq!(pg_result("INSERT INTO t VALUES (1, 2, 3, 4)", &catalog()), Err(refused.clone()));
	assert_eq!(
		pg_result("INSERT INTO t VALUES (1, 2, 3, 4), (5, 6, 7, 8)", &catalog()),
		Err(refused.clone())
	);
	// The values of a statement that lists columns are not given to columns it does not list.
	assert_eq!(pg_result("INSERT INTO t (id, a) VALUES (1, 2, 3)", &catalog()), Err(refused));
}

#[test]
fn a_table_whose_declared_order_is_not_given_is_refused() {
	// A table the catalog describes in full is refused too: it lists its columns, and does not say
	// the order it declares them in.
	let mut described = MemoryCatalog::new();
	let columns = ["id", "a"].iter().enumerate().map(|(i, name)| ColumnInfo::new(*name, i));
	described.add_table(TableSchema::new("t", columns.collect()).as_closed());
	for catalog in
		[MemoryCatalog::new(), MemoryCatalog::new().with_null_columns("t", &["a"]), described]
	{
		let refused = pg_result("INSERT INTO t VALUES (1, 5)", &catalog);
		assert_eq!(
			refused,
			Err(PlanError::UnsupportedStatement(UNLISTED_COLUMNS_UNKNOWN.into())),
			"{refused:?}"
		);
	}
	// The refusal names no column and says what to do.
	assert!(UNLISTED_COLUMNS_UNKNOWN.ends_with("list the columns"));
	// A statement that lists its columns needs no order.
	assert!(pg_result("INSERT INTO t (id, a) VALUES (1, 5)", &MemoryCatalog::new()).is_ok());
}

#[test]
fn the_columns_are_taken_in_the_order_the_table_declares_them() {
	// `w` declares `v` and then `id`, which is neither the order of the names nor `id` first.
	same_as_listed(
		"INSERT INTO w VALUES (7, 8)",
		"INSERT INTO w (v, id) VALUES (7, 8)",
		&catalog(),
	);
	let lowered = pg("INSERT INTO w VALUES (7, 8)", &catalog());
	assert!(lowered.contains("(v, id) VALUES (7, 8)"), "{lowered}");
}

#[test]
fn a_catalog_that_only_records_is_not_refused() {
	// The statement is lowered again against the schema; what the first lowering gives is not run.
	let lowered = pg("INSERT INTO t VALUES (1, 5)", &Recording);
	assert!(lowered.contains("(_0, _1) VALUES (1, 5)"), "{lowered}");
	let lowered = my("INSERT INTO t VALUES (1, 5)", &Recording);
	assert!(lowered.contains("(_0, _1) VALUES (1, 5)"), "{lowered}");
}

#[test]
fn a_table_without_an_id_column_gives_no_value_to_the_id() {
	same_as_listed(
		"INSERT INTO u VALUES (1, 'x')",
		"INSERT INTO u (a, b) VALUES (1, 'x')",
		&catalog(),
	);
	assert_eq!(
		pg_result("INSERT INTO u VALUES (1, 'x', 3)", &catalog()),
		Err(custom("INSERT has more expressions than target columns"))
	);
}

#[test]
fn on_conflict_reads_the_values_by_position() {
	for tail in [
		"ON CONFLICT DO NOTHING",
		"ON CONFLICT (id) DO NOTHING",
		"ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
		"ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a, b = EXCLUDED.b",
		"ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a WHERE t.a < 9",
	] {
		same_as_listed(
			&format!("INSERT INTO t VALUES (1, 5, 'x') {tail}"),
			&format!("INSERT INTO t (id, a, b) VALUES (1, 5, 'x') {tail}"),
			&catalog(),
		);
	}
}

#[test]
fn returning_reads_the_row_that_was_written() {
	for tail in ["RETURNING id, a", "RETURNING *", "RETURNING b AS bee"] {
		same_as_listed(
			&format!("INSERT INTO t VALUES (1, 5, 'x') {tail}"),
			&format!("INSERT INTO t (id, a, b) VALUES (1, 5, 'x') {tail}"),
			&catalog(),
		);
	}
}

#[test]
fn a_select_without_a_column_list_keeps_the_names_of_the_query() {
	// An `INSERT ... SELECT` is not given positions, whatever the catalog says of the table.
	for sql in [
		"INSERT INTO t SELECT x, y, z FROM s",
		"INSERT INTO t SELECT x FROM s",
		"INSERT INTO t SELECT a, id FROM s",
		"INSERT INTO t SELECT * FROM s",
		"INSERT INTO u SELECT x, y FROM s",
	] {
		assert_eq!(pg(sql, &catalog()), pg(sql, &MemoryCatalog::new()), "{sql}");
	}
	let plan = |sql: &str, catalog: &MemoryCatalog| {
		let insert = insert_of(sql);
		assert!(pgsql_insert_needs_plan(&insert, catalog), "{sql}");
		format!("{:?}", lower_pgsql_insert_select(&insert, catalog))
	};
	let sql = "INSERT INTO t SELECT x FROM s ORDER BY x";
	assert_eq!(plan(sql, &catalog()), plan(sql, &MemoryCatalog::new()));
}

#[test]
fn the_columns_of_a_table_a_request_creates_are_given_in_the_order_it_declares_them() {
	use crate::lower::ddl::lower_pgsql_ddl_with;
	let stage = |staged: &mut crate::StagedCatalog<'_>, sql: &str| {
		let statement = surrealdb_pgsql::parse_statement(sql).unwrap();
		let exprs = lower_pgsql_ddl_with(&statement, staged).unwrap();
		staged.stage(&exprs);
	};
	let columns = |staged: &crate::StagedCatalog<'_>, table: &str| {
		staged.positional_columns(None, table).map(|columns| columns.join(" "))
	};
	let mut staged = crate::StagedCatalog::new(&crate::EmptyCatalog);
	stage(&mut staged, "CREATE TABLE sg (id INT PRIMARY KEY, b TEXT, a INT)");
	assert_eq!(columns(&staged, "sg").as_deref(), Some("id b a"));
	assert_eq!(
		pg("INSERT INTO sg VALUES (1, 'x', 5)", &staged),
		pg("INSERT INTO sg (id, b, a) VALUES (1, 'x', 5)", &staged)
	);
	// The declared order is neither the order of the names nor `id` first.
	stage(&mut staged, "CREATE TABLE sh (z TEXT, y INT)");
	assert_eq!(columns(&staged, "sh").as_deref(), Some("z y"));
	stage(&mut staged, "CREATE TABLE si (v INT, id INT PRIMARY KEY)");
	assert_eq!(columns(&staged, "si").as_deref(), Some("v id"));
	let lowered = pg("INSERT INTO si VALUES (7, 8)", &staged);
	assert!(lowered.contains("(v, id) VALUES (7, 8)"), "{lowered}");
	// A column added later comes last and a column dropped leaves its place.
	stage(&mut staged, "ALTER TABLE sg ADD COLUMN c TEXT");
	assert_eq!(columns(&staged, "sg").as_deref(), Some("id b a c"));
	stage(&mut staged, "ALTER TABLE sg DROP COLUMN b");
	assert_eq!(columns(&staged, "sg").as_deref(), Some("id a c"));
	stage(&mut staged, "ALTER TABLE sg ALTER COLUMN a TYPE BIGINT");
	assert_eq!(columns(&staged, "sg").as_deref(), Some("id a c"));
	// A table dropped and created again has the order of its new declaration.
	stage(&mut staged, "DROP TABLE sh");
	assert_eq!(columns(&staged, "sh"), None);
	stage(&mut staged, "CREATE TABLE sh (y INT, z TEXT)");
	assert_eq!(columns(&staged, "sh").as_deref(), Some("y z"));
	stage(&mut staged, "DROP TABLE sg");
	assert_eq!(staged.positional_columns(None, "sg"), None);
	assert!(matches!(
		pg_result("INSERT INTO sg VALUES (1, 'x')", &staged),
		Err(PlanError::UnsupportedStatement(_))
	));
	// More values than the table declares columns are refused, as for any other table.
	assert_eq!(
		pg_result("INSERT INTO si VALUES (1, 2, 3)", &staged),
		Err(custom("INSERT has more expressions than target columns"))
	);
}

#[test]
fn a_table_of_the_wrapped_catalog_updates_its_columns_when_a_request_changes_them() {
	let inner = catalog();
	let mut staged = crate::StagedCatalog::new(&inner);
	assert_eq!(staged.positional_columns(None, "t"), inner.positional_columns(None, "t"));
	let statement = surrealdb_pgsql::parse_statement("ALTER TABLE t ADD COLUMN c TEXT").unwrap();
	let exprs = crate::lower::ddl::lower_pgsql_ddl_with(&statement, &staged).unwrap();
	staged.stage(&exprs);
	assert_eq!(
		staged.positional_columns(None, "t"),
		Some(vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned()])
	);
}

#[test]
fn a_table_created_only_if_it_does_not_exist_has_no_declared_order_unless_it_is_known_to_be_new() {
	use crate::lower::ddl::lower_pgsql_ddl_with;
	let statement =
		surrealdb_pgsql::parse_statement("CREATE TABLE IF NOT EXISTS sj (b TEXT, a INT)").unwrap();
	// A catalog that lists no table cannot say whether `sj` exists, so the columns may be the
	// ones the existing table has.
	let mut staged = crate::StagedCatalog::new(&crate::EmptyCatalog);
	let exprs = lower_pgsql_ddl_with(&statement, &staged).unwrap();
	staged.stage(&exprs);
	assert_eq!(staged.positional_columns(None, "sj"), None);
}

#[test]
fn the_parameters_of_the_values_are_typed_as_the_columns_they_are_given_to() {
	use crate::SqlType;
	let mut catalog = catalog();
	catalog.add_column_type("t", "id", SqlType::Int8);
	catalog.add_column_type("t", "a", SqlType::Int4);
	catalog.add_column_type("t", "b", SqlType::Text);
	let types = |sql: &str| {
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
		let analysis = crate::descriptor::pgsql::PgWriteAnalysis::new(&stmts[0]).expect("a write");
		analysis.describe(&catalog, &[]).unwrap().parameters.param_types
	};
	assert_eq!(
		types("INSERT INTO t VALUES ($1, $2, $3)"),
		types("INSERT INTO t (id, a, b) VALUES ($1, $2, $3)")
	);
	assert_eq!(
		types("INSERT INTO t VALUES ($1, $2, $3)"),
		[SqlType::Int8, SqlType::Int4, SqlType::Text]
	);
	assert_eq!(types("INSERT INTO t VALUES ($1, $2)"), [SqlType::Int8, SqlType::Int4]);
	assert_eq!(
		types("INSERT INTO t VALUES ($1, 5), ($2, $3)"),
		[SqlType::Int8, SqlType::Int8, SqlType::Int4]
	);
	assert_eq!(
		types("INSERT INTO w VALUES ($1, $2)"),
		types("INSERT INTO w (v, id) VALUES ($1, $2)")
	);
}

#[test]
fn a_statement_described_on_its_own_is_refused_for_a_table_whose_declared_order_is_not_given() {
	let analysis = |sql: &str| {
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
		crate::descriptor::pgsql::PgWriteAnalysis::new(&stmts[0]).expect("a write")
	};
	let check = |sql: &str, catalog: &dyn BinderCatalog| analysis(sql).check_column_order(catalog);
	let refused = Err(PlanError::UnsupportedStatement(UNLISTED_COLUMNS_UNKNOWN.into()));
	assert_eq!(check("INSERT INTO other VALUES ($1, $2)", &catalog()), refused);
	// A catalog that gives the order, or that only records what it is asked and is asked again
	// against the schema, does not refuse.
	assert!(check("INSERT INTO t VALUES ($1, $2)", &catalog()).is_ok());
	assert!(check("INSERT INTO other VALUES ($1, $2)", &Recording).is_ok());
	// A statement that lists its columns, and one that selects its rows, is not refused.
	assert!(check("INSERT INTO other (a, b) VALUES ($1, $2)", &catalog()).is_ok());
	assert!(check("INSERT INTO other SELECT $1, $2 FROM s", &catalog()).is_ok());
	// Describing the statement leaves the parameters of such a table to the rest of the statement,
	// since a statement of a request that creates the table is described without that request.
	let described = analysis("INSERT INTO other VALUES ($1, $2)").describe(&catalog(), &[]);
	assert!(described.is_ok(), "{:?}", described.err());
}

#[test]
fn mysql_gives_the_values_to_the_columns_in_order() {
	let unlisted = my("INSERT INTO t VALUES (1, 5, 'x'), (2, 6, 'y')", &catalog());
	assert_eq!(
		unlisted,
		my("INSERT INTO t (id, a, b) VALUES (1, 5, 'x'), (2, 6, 'y')", &catalog())
	);
	let unlisted = my("REPLACE INTO t VALUES (1, 5, 'x')", &catalog());
	assert_eq!(unlisted, my("REPLACE INTO t (id, a, b) VALUES (1, 5, 'x')", &catalog()));
	assert_eq!(
		my("INSERT INTO u VALUES (1, 'x')", &catalog()),
		my("INSERT INTO u (a, b) VALUES (1, 'x')", &catalog())
	);
	assert_eq!(
		my("INSERT INTO t VALUES (1, 5, 'x') ON DUPLICATE KEY UPDATE a = 9", &catalog()),
		my("INSERT INTO t (id, a, b) VALUES (1, 5, 'x') ON DUPLICATE KEY UPDATE a = 9", &catalog())
	);
}

#[test]
fn mysql_refuses_a_row_of_a_different_number_of_values_than_the_table_has_columns() {
	let wrong =
		|row: usize| custom(&format!("Column count doesn't match value count at row {row}"));
	assert_eq!(my_result("INSERT INTO t VALUES (1, 2)", &catalog()), Err(wrong(1)));
	assert_eq!(my_result("INSERT INTO t VALUES (1, 2, 3, 4)", &catalog()), Err(wrong(1)));
	assert_eq!(
		my_result("INSERT INTO t VALUES (1, 2, 3), (4, 5, 6, 7)", &catalog()),
		Err(wrong(2))
	);
	assert_eq!(my_result("REPLACE INTO t VALUES (1, 2)", &catalog()), Err(wrong(1)));
	assert_eq!(my_result("INSERT INTO t (id, a) VALUES (1, 2, 3)", &catalog()), Err(wrong(1)));
}

#[test]
fn mysql_refuses_a_table_whose_declared_order_is_not_given() {
	for sql in ["INSERT INTO t VALUES (1, 5)", "REPLACE INTO t VALUES (1, 5)"] {
		assert_eq!(
			my_result(sql, &MemoryCatalog::new()),
			Err(PlanError::UnsupportedStatement(UNLISTED_COLUMNS_UNKNOWN.into())),
			"{sql}"
		);
	}
	assert!(my_result("INSERT INTO t (id, a) VALUES (1, 5)", &MemoryCatalog::new()).is_ok());
}
