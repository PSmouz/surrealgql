use super::ddl::lower_pgsql_ddl_definitions;

#[test]
fn an_order_by_in_a_function_call_of_a_default_is_refused() {
	for (sql, code) in [
		("CREATE TABLE t (a text DEFAULT lower('ABC' ORDER BY x))", "42809"),
		("CREATE TABLE t (a text DEFAULT lower('ABC' ORDER BY 'x'))", "42809"),
		("CREATE TABLE t (a text DEFAULT coalesce(upper('ABC' ORDER BY 'x'), 'z'))", "42809"),
		("ALTER TABLE t ADD COLUMN a text DEFAULT lower('ABC' ORDER BY x)", "42809"),
		("CREATE TABLE t (a text DEFAULT string_agg('ABC', ',' ORDER BY 'x'))", "42803"),
		("ALTER TABLE t ADD COLUMN a text DEFAULT max('ABC' ORDER BY 'x')", "42803"),
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions(&stmt).expect_err(sql);
		assert_eq!(err.pg_sqlstate(), code, "{sql}: {err}");
	}
	let stmt = surrealdb_pgsql::parse_statement("CREATE TABLE t (a text DEFAULT lower('ABC'))")
		.expect("parse");
	assert!(lower_pgsql_ddl_definitions(&stmt).is_ok());
}
