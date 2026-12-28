//! `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW` and `DROP MATERIALIZED VIEW`: the table
//! and the stored function a materialized view lowers to, what a refresh checks, which writes to
//! the view and to the tables it reads are refused, and which relations a `DROP` refuses.

use surrealdb_expr::expr::Kind;
use surrealdb_pgsql::ast::stmt::Statement;
use surrealdb_types::ToSql;

use super::ddl::{
	lower_pgsql_ddl_definitions_with, lower_pgsql_ddl_with, refuse_pgsql_materialized_view_write,
};
use crate::catalog::staged::StagedCatalog;
use crate::catalog::{
	BinderCatalog, ColumnInfo, ColumnShape, EmptyCatalog, MemoryCatalog, Relation, RelationKind,
	TableSchema,
};
use crate::declared_type::DeclaredSqlType;
use crate::error::PlanError;

fn lowered(sql: &str, catalog: &dyn BinderCatalog) -> Result<Vec<String>, PlanError> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	lower_pgsql_ddl_definitions_with(&stmt, catalog)
		.map(|exprs| exprs.iter().map(ToSql::to_sql).collect())
}

fn refusal(sql: &str, catalog: &dyn BinderCatalog) -> String {
	match lowered(sql, catalog) {
		Err(err) => err.to_string(),
		Ok(exprs) => panic!("{sql} lowered to {exprs:?}"),
	}
}

fn table(name: &str) -> TableSchema {
	TableSchema::new(name, vec![ColumnInfo::new("id", 0)]).with_schema("public")
}

fn view(name: &str) -> TableSchema {
	table(name).with_view_over(vec!["base".to_owned()])
}

/// A database holding the table `t`, the view `pv`, the materialized view `mv` over `base`, and the
/// materialized view `mv2` over `t`.
fn database() -> MemoryCatalog {
	MemoryCatalog::new().with_listed_tables(vec![
		table("t"),
		view("pv"),
		view("mv").as_materialized(),
		table("t_reader").with_view_over(vec!["t".to_owned()]).as_materialized(),
		table("base"),
		table("lonely"),
	])
}

/// A database whose table `users2` declares `id integer`, `city_id integer`, `name text` and
/// `qty integer`, which the typed columns of a materialized view are read from.
fn typed() -> MemoryCatalog {
	let column = |name: &str, ordinal: usize, sql: &str| {
		let mut column = ColumnInfo::new(name, ordinal);
		column.declared = Some(
			DeclaredSqlType::parse(
				surrealdb_expr::expr::statements::define::SqlTypeDialect::PostgreSql,
				sql,
			)
			.expect("type"),
		);
		column
	};
	let users = TableSchema::new(
		"users2",
		vec![
			column("id", 0, "integer"),
			column("city_id", 1, "integer"),
			column("name", 2, "text"),
			column("qty", 3, "integer"),
		],
	)
	.with_schema("public");
	let nullable = |kind: Kind| Kind::Either(vec![Kind::None, Kind::Null, kind]);
	MemoryCatalog::new()
		.with_listed_tables(vec![users])
		.with_column_shape("users2", "id", ColumnShape::new(Some(Kind::I32), None, false))
		.with_column_shape(
			"users2",
			"city_id",
			ColumnShape::new(Some(nullable(Kind::I32)), None, false),
		)
		.with_column_shape(
			"users2",
			"name",
			ColumnShape::new(Some(nullable(Kind::String)), None, false),
		)
		.with_column_shape(
			"users2",
			"qty",
			ColumnShape::new(Some(nullable(Kind::I32)), None, false),
		)
}

#[test]
fn a_materialized_view_is_a_table_a_function_that_fills_it_and_a_call_of_that_function() {
	let exprs = lowered(
		"CREATE MATERIALIZED VIEW v AS SELECT id, name FROM users2 WHERE city_id = 1",
		&EmptyCatalog,
	)
	.expect("lowers");
	assert_eq!(
		exprs,
		[
			"DEFINE TABLE v TYPE NORMAL SCHEMAFULL PERMISSIONS FULL".to_owned(),
			"UPSERT __sql_metadata:['table', 'v', 'v'] CONTENT { kind: 'materialized-view', \
			 table: 'v', name: 'v', version: 1, payload: { sources: ['users2'], reads: \
			 ['city_id', 'id', 'name'], readsComplete: true, columns: ['id', 'name'], sql: \
			 'SELECT id, name FROM users2 WHERE city_id = 1' } } \
			 RETURN NONE"
				.to_owned(),
			"DEFINE FIELD id ON v TYPE any PERMISSIONS FULL".to_owned(),
			"DEFINE FIELD name ON v TYPE any PERMISSIONS FULL".to_owned(),
			"DEFINE FUNCTION OVERWRITE fn::pg_matview::v() { DELETE v RETURN NONE; INSERT INTO v \
			 (SELECT id, name FROM users2 WHERE city_id = 1) RETURN NONE; } PERMISSIONS FULL"
				.to_owned(),
			"fn::pg_matview::v()".to_owned(),
		]
	);
}

#[test]
fn the_columns_of_a_materialized_view_are_typed_as_those_it_reads_and_the_aggregates_it_computes() {
	let exprs = lowered(
		"CREATE MATERIALIZED VIEW v AS SELECT id, name AS who FROM users2 WHERE city_id = 1",
		&typed(),
	)
	.expect("lowers");
	assert_eq!(
		exprs[2],
		"DEFINE FIELD id ON v TYPE i32 SQL TYPE POSTGRESQL 'integer' PERMISSIONS FULL"
	);
	assert_eq!(
		exprs[3],
		"DEFINE FIELD who ON v TYPE none | null | string SQL TYPE POSTGRESQL 'text' PERMISSIONS FULL"
	);
	let exprs = lowered(
		"CREATE MATERIALIZED VIEW v AS SELECT city_id, count(*) AS n, sum(qty) AS total FROM users2 GROUP BY city_id",
		&typed(),
	)
	.expect("lowers");
	let fields: Vec<&String> =
		exprs.iter().filter(|expr| expr.starts_with("DEFINE FIELD")).collect();
	assert_eq!(fields.len(), 3, "{exprs:?}");
	assert!(fields[0].contains("city_id ON v TYPE none | null | i32"), "{}", fields[0]);
	assert!(fields[1].contains("n ON v TYPE int SQL TYPE POSTGRESQL 'bigint'"), "{}", fields[1]);
	assert!(
		fields[2].contains("total ON v TYPE none | null | int SQL TYPE POSTGRESQL 'bigint'"),
		"{}",
		fields[2]
	);
}

#[test]
fn a_materialized_view_over_every_column_has_a_field_for_each_column_of_its_table() {
	let exprs =
		lowered("CREATE MATERIALIZED VIEW v AS SELECT * FROM users2", &typed()).expect("lowers");
	let fields: Vec<String> = exprs
		.iter()
		.filter(|expr| expr.starts_with("DEFINE FIELD"))
		.map(|expr| expr.split(" ON ").next().expect("a name").to_owned())
		.collect();
	assert_eq!(
		fields,
		["DEFINE FIELD id", "DEFINE FIELD city_id", "DEFINE FIELD name", "DEFINE FIELD qty"]
	);
}

#[test]
fn if_not_exists_creates_the_view_only_when_there_is_none() {
	let sql = "CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT id FROM t";
	let created = lowered(sql, &database()).expect("absent");
	assert!(created[0].starts_with("DEFINE TABLE IF NOT EXISTS v "), "{created:?}");
	assert_eq!(created.last().map(String::as_str), Some("fn::pg_matview::v()"));
	for existing in ["mv", "t", "pv"] {
		let sql = format!("CREATE MATERIALIZED VIEW IF NOT EXISTS {existing} AS SELECT id FROM t");
		assert_eq!(
			lowered(&sql, &database()).expect("exists"),
			Vec::<String>::new(),
			"the rows of {existing} are left as they are"
		);
	}
	let plain =
		lowered("CREATE MATERIALIZED VIEW v AS SELECT id FROM t", &EmptyCatalog).expect("lowers");
	assert!(plain[0].starts_with("DEFINE TABLE v "), "{plain:?}");
}

#[test]
fn with_no_data_creates_the_view_empty() {
	let exprs =
		lowered("CREATE MATERIALIZED VIEW v AS SELECT id FROM t WITH NO DATA", &EmptyCatalog)
			.expect("lowers");
	assert!(
		exprs.iter().any(|expr| expr.starts_with("DEFINE FUNCTION OVERWRITE fn::pg_matview::v"))
	);
	assert!(!exprs.iter().any(|expr| expr == "fn::pg_matview::v()"), "{exprs:?}");
	assert_eq!(
		lowered("CREATE MATERIALIZED VIEW v AS SELECT id FROM t WITH DATA", &EmptyCatalog),
		lowered("CREATE MATERIALIZED VIEW v AS SELECT id FROM t", &EmptyCatalog)
	);
}

#[test]
fn the_columns_of_a_materialized_view_are_named_as_those_of_a_view_are() {
	let exprs =
		lowered("CREATE MATERIALIZED VIEW v (a, b) AS SELECT id, name FROM t", &EmptyCatalog)
			.expect("lowers");
	assert!(exprs[2].starts_with("DEFINE FIELD a ON v"), "{exprs:?}");
	assert!(exprs[3].starts_with("DEFINE FIELD b ON v"), "{exprs:?}");
	assert!(exprs[4].contains("(SELECT record::id(id) AS a, name AS b FROM t)"), "{}", exprs[4]);
	assert_eq!(
		refusal("CREATE MATERIALIZED VIEW v (a, b, c) AS SELECT id, name FROM t", &EmptyCatalog),
		"planning error: too many column names were specified"
	);
}

#[test]
fn a_materialized_view_is_refused_for_the_query_a_view_is_refused_for_and_says_so() {
	for (sql, clause) in [
		("CREATE MATERIALIZED VIEW v AS SELECT DISTINCT ON (id) id FROM t", "DISTINCT ON"),
		("CREATE MATERIALIZED VIEW v AS SELECT id FROM t LIMIT 1", "LIMIT"),
		("CREATE MATERIALIZED VIEW v AS SELECT id FROM t ORDER BY id", "ORDER BY"),
	] {
		let message = refusal(sql, &EmptyCatalog);
		assert!(
			message.starts_with(&format!(
				"unsupported statement: CREATE MATERIALIZED VIEW with {clause} is not supported"
			)),
			"{message}"
		);
	}
	let distinct_key =
		lowered("CREATE MATERIALIZED VIEW v AS SELECT DISTINCT id FROM t", &EmptyCatalog)
			.expect("DISTINCT including key lowers as projection");
	assert!(distinct_key[3].contains("(SELECT id FROM t)"), "{}", distinct_key[3]);
	let message = refusal(
		"CREATE MATERIALIZED VIEW v AS SELECT a.id FROM t a JOIN t b ON a.id = b.id",
		&EmptyCatalog,
	);
	assert!(
		message.starts_with("unsupported statement: CREATE MATERIALIZED VIEW is supported over")
	);
}

#[test]
fn a_materialized_view_over_groups_selects_the_groups_into_its_table() {
	let exprs = lowered(
		"CREATE MATERIALIZED VIEW v AS SELECT city_id, count(*) AS n FROM users2 GROUP BY city_id",
		&EmptyCatalog,
	)
	.expect("lowers");
	assert!(
		exprs[4].contains("(SELECT city_id, count() AS n FROM users2 GROUP BY city_id)"),
		"{}",
		exprs[4]
	);
	let exprs = lowered(
		"CREATE MATERIALIZED VIEW v AS SELECT DISTINCT city_id, name FROM users2",
		&EmptyCatalog,
	)
	.expect("lowers");
	assert!(
		exprs[4].contains("(SELECT city_id, name FROM users2 GROUP BY city_id, name)"),
		"{}",
		exprs[4]
	);
}

#[test]
fn the_storage_clauses_that_name_what_the_database_has_change_nothing() {
	let plain = lowered("CREATE MATERIALIZED VIEW v AS SELECT id FROM t", &EmptyCatalog);
	for sql in [
		"CREATE MATERIALIZED VIEW v USING heap AS SELECT id FROM t",
		"CREATE MATERIALIZED VIEW v USING \"heap\" AS SELECT id FROM t",
		"CREATE MATERIALIZED VIEW v TABLESPACE pg_default AS SELECT id FROM t",
		"CREATE MATERIALIZED VIEW v WITH (fillfactor = 70, autovacuum_enabled = false) AS SELECT id FROM t",
	] {
		assert_eq!(lowered(sql, &EmptyCatalog), plain, "{sql}");
	}
}

#[test]
fn a_storage_clause_naming_something_the_database_lacks_is_refused() {
	assert_eq!(
		refusal("CREATE MATERIALIZED VIEW v USING btree AS SELECT id FROM t", &EmptyCatalog),
		"unsupported statement: CREATE MATERIALIZED VIEW ... USING btree is not supported: heap \
		 is the access method"
	);
	assert_eq!(
		refusal("CREATE MATERIALIZED VIEW v TABLESPACE fast AS SELECT id FROM t", &EmptyCatalog),
		"unsupported statement: CREATE MATERIALIZED VIEW ... TABLESPACE fast is not supported: \
		 pg_default is the tablespace"
	);
}

#[test]
fn a_refresh_of_a_materialized_view_calls_the_function_that_fills_it() {
	for sql in [
		"REFRESH MATERIALIZED VIEW mv",
		"REFRESH MATERIALIZED VIEW CONCURRENTLY mv",
		"REFRESH MATERIALIZED VIEW public.mv WITH DATA",
	] {
		assert_eq!(lowered(sql, &database()).expect(sql), ["fn::pg_matview::mv()"], "{sql}");
	}
}

#[test]
fn a_refresh_with_no_data_empties_the_view() {
	assert_eq!(
		lowered("REFRESH MATERIALIZED VIEW mv WITH NO DATA", &database()).expect("lowers"),
		["DELETE mv RETURN NONE"]
	);
}

#[test]
fn a_refresh_is_refused_for_a_relation_that_is_no_materialized_view() {
	let plain_view = lowered("REFRESH MATERIALIZED VIEW pv", &database()).expect_err("a view");
	assert_eq!(plain_view.to_string(), "\"pv\" is not a table or materialized view");
	assert_eq!(plain_view.pg_sqlstate(), "42809");
	// PostgreSQL words a table as a feature error, not a wrong object type.
	let table = lowered("REFRESH MATERIALIZED VIEW t", &database()).expect_err("a table");
	assert_eq!(table.to_string(), "unsupported statement: \"t\" is not a materialized view");
	assert_eq!(table.pg_sqlstate(), "0A000");
}

#[test]
fn a_refresh_of_a_relation_the_database_lacks_is_a_missing_table() {
	let err = lowered("REFRESH MATERIALIZED VIEW nope", &database()).expect_err("no such view");
	assert_eq!(err, PlanError::UndefinedTable("nope".to_owned()));
	assert_eq!(err.pg_sqlstate(), "42P01");
}

#[test]
fn a_refresh_against_a_catalog_that_lists_nothing_leaves_the_existence_check_to_the_engine() {
	let nothing = MemoryCatalog::new();
	assert_eq!(
		lowered("REFRESH MATERIALIZED VIEW anything", &nothing).expect("nothing to check against"),
		["ALTER TABLE anything", "fn::pg_matview::anything()"]
	);
	assert_eq!(
		lowered("REFRESH MATERIALIZED VIEW CONCURRENTLY public.anything", &nothing)
			.expect("nothing to check against"),
		["ALTER TABLE anything", "fn::pg_matview::anything()"]
	);
}

#[test]
fn a_refresh_reads_a_view_the_same_request_creates_by_what_that_request_made_it() {
	let nothing = MemoryCatalog::new();
	let mut staged = StagedCatalog::new(&nothing);
	for (create, kind) in [
		("CREATE MATERIALIZED VIEW m AS SELECT id FROM t", RelationKind::MaterializedView),
		("CREATE VIEW p AS SELECT id FROM t", RelationKind::View),
		("CREATE TABLE r (id int)", RelationKind::Table),
	] {
		let stmt = surrealdb_pgsql::parse_statement(create).expect("parse");
		staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).expect(create));
		let name = create.split_whitespace().nth(if create.contains("MATERIALIZED") {
			3
		} else {
			2
		});
		assert_eq!(staged.relation(name.expect("a name")), Relation::Is(kind), "{create}");
	}
	assert!(lowered("REFRESH MATERIALIZED VIEW m", &staged).is_ok());
	assert!(lowered("REFRESH MATERIALIZED VIEW p", &staged).is_err());
	assert!(lowered("REFRESH MATERIALIZED VIEW r", &staged).is_err());
}

#[test]
fn a_view_dropped_by_the_request_is_gone_for_the_statements_after_it() {
	let base = database();
	let mut staged = StagedCatalog::new(&base);
	assert_eq!(staged.relation("mv"), Relation::Is(RelationKind::MaterializedView));
	let drop = surrealdb_pgsql::parse_statement("DROP MATERIALIZED VIEW mv").expect("parse");
	staged.stage(&lower_pgsql_ddl_with(&drop, &staged).expect("drop"));
	assert_eq!(staged.relation("mv"), Relation::Absent);
	let err = lowered("REFRESH MATERIALIZED VIEW mv", &staged).expect_err("dropped");
	assert_eq!(err, PlanError::UndefinedTable("mv".to_owned()));
}

#[test]
fn drop_materialized_view_removes_the_table_and_the_function_that_fills_it() {
	for sql in [
		"DROP MATERIALIZED VIEW mv",
		"DROP MATERIALIZED VIEW IF EXISTS mv CASCADE",
		"DROP MATERIALIZED VIEW public.mv RESTRICT",
	] {
		let removed = lowered(sql, &database()).expect(sql);
		assert_eq!(removed.len(), 2, "{sql}");
		assert!(removed[0].starts_with("REMOVE TABLE "), "{sql}: {removed:?}");
		assert!(removed[0].ends_with(" mv"), "{sql}: {removed:?}");
		assert!(removed[1].starts_with("REMOVE FUNCTION IF EXISTS "), "{sql}: {removed:?}");
	}
	assert_eq!(
		lowered("DROP MATERIALIZED VIEW IF EXISTS mv", &database()).expect("drop")[0],
		"REMOVE TABLE IF EXISTS mv"
	);
}

#[test]
fn a_drop_of_one_kind_refuses_a_relation_of_another_kind_that_is_a_materialized_view_or_not() {
	for (sql, message) in [
		("DROP TABLE mv", "\"mv\" is not a table"),
		("DROP TABLE IF EXISTS mv", "\"mv\" is not a table"),
		("DROP VIEW mv", "\"mv\" is not a view"),
		("DROP VIEW IF EXISTS mv", "\"mv\" is not a view"),
		("DROP MATERIALIZED VIEW t", "\"t\" is not a materialized view"),
		("DROP MATERIALIZED VIEW pv", "\"pv\" is not a materialized view"),
		("DROP MATERIALIZED VIEW IF EXISTS pv", "\"pv\" is not a materialized view"),
		("DROP TABLE t, mv", "\"mv\" is not a table"),
		("DROP MATERIALIZED VIEW mv, t", "\"t\" is not a materialized view"),
		("DROP TABLE public.mv", "\"mv\" is not a table"),
	] {
		let err = lowered(sql, &database()).expect_err(sql);
		assert_eq!(err.to_string(), message, "{sql}");
		assert_eq!(err.pg_sqlstate(), "42809", "{sql}");
	}
}

#[test]
fn a_drop_of_a_relation_the_database_does_not_list_is_left_to_the_engine() {
	for (sql, statements) in [
		("DROP MATERIALIZED VIEW nope", 2),
		("DROP MATERIALIZED VIEW IF EXISTS nope", 2),
		("DROP TABLE nope", 1),
		("DROP VIEW nope", 1),
	] {
		assert_eq!(lowered(sql, &database()).expect(sql).len(), statements, "{sql}");
		assert_eq!(lowered(sql, &MemoryCatalog::new()).expect(sql).len(), statements, "{sql}");
	}
}

#[test]
fn a_table_and_a_plain_view_are_still_told_apart_by_neither_drop_table_nor_drop_view() {
	for sql in ["DROP TABLE pv", "DROP VIEW pv", "DROP TABLE lonely", "DROP VIEW lonely"] {
		assert_eq!(lowered(sql, &database()).expect(sql).len(), 1, "{sql}");
	}
}

#[test]
fn a_table_a_materialized_view_reads_is_dropped_only_with_cascade() {
	let err = lowered("DROP TABLE t", &database()).expect_err("read by t_reader");
	assert_eq!(err.to_string(), "cannot drop table t because other objects depend on it");
	assert_eq!(err.pg_sqlstate(), "2BP01");
	let cascaded = lowered("DROP TABLE t CASCADE", &database()).expect("cascades");
	assert_eq!(cascaded.len(), 3, "{cascaded:?}");
	assert!(cascaded[0].starts_with("REMOVE TABLE IF EXISTS t_reader"), "{cascaded:?}");
	assert!(cascaded[1].starts_with("REMOVE FUNCTION IF EXISTS"), "{cascaded:?}");
	assert_eq!(cascaded[2], "REMOVE TABLE t");
	// A view the statement drops itself reads nothing that is left.
	assert!(lowered("DROP TABLE base", &database()).is_err(), "mv reads base");
	assert!(lowered("DROP TABLE t, t_reader", &database()).is_err(), "t_reader is no table");
	assert!(lowered("DROP TABLE nope", &database()).is_ok());
}

#[test]
fn a_materialized_view_is_refused_by_drop_table_in_the_request_that_creates_it() {
	let nothing = MemoryCatalog::new();
	let mut staged = StagedCatalog::new(&nothing);
	let create =
		surrealdb_pgsql::parse_statement("CREATE MATERIALIZED VIEW m AS SELECT id FROM t").unwrap();
	staged.stage(&lower_pgsql_ddl_with(&create, &staged).expect("create"));
	assert_eq!(refusal("DROP TABLE m", &staged), "\"m\" is not a table");
	assert!(lowered("DROP MATERIALIZED VIEW m", &staged).is_ok());
}

#[test]
fn only_a_refresh_changes_the_rows_of_a_materialized_view() {
	let refused = |sql: &str| {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		refuse_pgsql_materialized_view_write(&stmt, &database()).expect_err(sql)
	};
	for sql in [
		"INSERT INTO mv (id) VALUES (1)",
		"INSERT INTO public.mv VALUES (1)",
		"UPDATE mv SET id = 2",
		"DELETE FROM mv",
		"DELETE FROM mv WHERE id = 1",
	] {
		let err = refused(sql);
		assert_eq!(err.to_string(), "cannot change materialized view \"mv\"", "{sql}");
		assert_eq!(err.pg_sqlstate(), "42809", "{sql}");
	}
	for sql in ["TRUNCATE mv", "TRUNCATE t, mv"] {
		let err = refused(sql);
		assert_eq!(err.to_string(), "\"mv\" is not a table", "{sql}");
		assert_eq!(err.pg_sqlstate(), "42809", "{sql}");
	}
}

#[test]
fn a_write_to_any_other_relation_is_not_refused_as_a_write_to_a_materialized_view() {
	for sql in [
		"INSERT INTO t (id) VALUES (1)",
		"UPDATE pv SET id = 2",
		"DELETE FROM nope",
		"TRUNCATE t",
		"SELECT * FROM mv",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		assert_eq!(refuse_pgsql_materialized_view_write(&stmt, &database()), Ok(()), "{sql}");
	}
	// A catalog that lists nothing cannot say what a relation is.
	let stmt: Statement = surrealdb_pgsql::parse_statement("DELETE FROM mv").expect("parse");
	assert_eq!(refuse_pgsql_materialized_view_write(&stmt, &MemoryCatalog::new()), Ok(()));
}

#[test]
fn the_columns_of_a_materialized_view_are_not_altered() {
	for (sql, action) in [
		("ALTER TABLE mv ADD COLUMN x int", "ADD COLUMN"),
		("ALTER TABLE mv DROP COLUMN id", "DROP COLUMN"),
		("ALTER TABLE mv ALTER COLUMN id TYPE bigint", "ALTER COLUMN TYPE"),
		("ALTER TABLE mv ALTER COLUMN id SET NOT NULL", "ALTER COLUMN SET NOT NULL"),
	] {
		let err = lowered(sql, &database()).expect_err(sql);
		assert_eq!(
			err.to_string(),
			format!("ALTER action {action} cannot be performed on relation \"mv\""),
			"{sql}"
		);
		assert_eq!(err.pg_sqlstate(), "42809", "{sql}");
	}
	assert!(lowered("ALTER TABLE t ADD COLUMN x int", &database()).is_ok());
}
