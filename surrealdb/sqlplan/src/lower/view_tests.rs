//! The definition a PostgreSQL `CREATE VIEW` lowers to: a table view that keeps the projection and
//! the filter of the query over the one table it reads, or the groups and the aggregates of the
//! rows that pass the filter.

use surrealdb_expr::expr::Kind;
use surrealdb_types::ToSql;

use super::ddl::lower_pgsql_ddl_definitions_with;
use crate::catalog::{BinderCatalog, ColumnShape, EmptyCatalog, MemoryCatalog};
use crate::error::PlanError;

/// The definition `sql` lowers to against `catalog`, as SurrealQL text.
fn lowered(sql: &str, catalog: &dyn BinderCatalog) -> Result<String, PlanError> {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let exprs = lower_pgsql_ddl_definitions_with(&stmt, catalog)?;
	assert_eq!(exprs.len(), 1, "one definition: {sql}");
	Ok(exprs[0].to_sql())
}

fn definition(sql: &str) -> String {
	lowered(sql, &EmptyCatalog).expect(sql)
}

/// A catalog where `users2.city_id` links to `cities`.
fn links() -> MemoryCatalog {
	MemoryCatalog::new().with_link("users2", "city_id", "cities")
}

fn refusal(sql: &str) -> String {
	match lowered(sql, &EmptyCatalog) {
		Err(err) => err.to_string(),
		Ok(definition) => panic!("{sql} lowered to {definition}"),
	}
}

/// A catalog where `users2` declares `amount` as an `int`, `big` as a `bigint`, `price` as a
/// `numeric` and `f` as a `double precision`: the columns a view over groups folds the numbers of.
/// `name` is text, which it does not fold.
fn typed() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	for (column, kind) in [
		("id", Kind::I32),
		("amount", Kind::I32),
		("big", Kind::Int),
		("price", Kind::Decimal),
		("f", Kind::Float),
		("name", Kind::String),
	] {
		let nullable = Kind::Either(vec![Kind::None, Kind::Null, kind]);
		catalog = catalog.with_column_shape(
			"users2",
			column,
			ColumnShape::new(Some(nullable), None, false),
		);
	}
	catalog
}

#[test]
fn a_filter_names_the_column_of_the_table_whatever_qualifies_it() {
	let filter = |sql: &str| definition(sql).split(" WHERE ").nth(1).map(str::to_owned);
	let expected = Some("name = 'x' PERMISSIONS FULL".to_owned());
	for sql in [
		"CREATE VIEW v AS SELECT name FROM users2 WHERE name = 'x'",
		"CREATE VIEW v AS SELECT name FROM users2 WHERE users2.name = 'x'",
		"CREATE VIEW v AS SELECT name FROM users2 WHERE \"users2\".\"name\" = 'x'",
		"CREATE VIEW v AS SELECT name FROM public.users2 WHERE users2.name = 'x'",
		"CREATE VIEW v AS SELECT name FROM users2 u WHERE u.name = 'x'",
	] {
		assert_eq!(filter(sql), expected, "{sql}");
	}
}

#[test]
fn the_projection_names_the_columns_of_the_table_whatever_qualifies_them() {
	for sql in [
		"CREATE VIEW v AS SELECT users2.id, \"users2\".\"name\", users2.city_id AS c FROM users2",
		"CREATE VIEW v AS SELECT u.id, \"u\".\"name\", u.city_id AS c FROM users2 u",
	] {
		assert_eq!(
			definition(sql),
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT id, name, city_id AS c FROM users2 \
			 PERMISSIONS FULL",
			"{sql}"
		);
	}
}

#[test]
fn a_table_given_an_alias_is_reachable_only_by_the_alias() {
	for sql in [
		"CREATE VIEW v AS SELECT users2.id FROM users2 u",
		"CREATE VIEW v AS SELECT id FROM users2 u WHERE users2.name = 'x'",
	] {
		assert_eq!(refusal(sql), "missing FROM-clause entry for table \"users2\"", "{sql}");
	}
}

#[test]
fn a_column_of_a_table_in_another_schema_is_read_by_the_dotted_name_of_the_table() {
	assert_eq!(
		definition(
			"CREATE VIEW \"mySchema\".\"v\" AS SELECT \"id\", \"name\" FROM \"mySchema\".\"users2\" \
			 WHERE \"mySchema\".\"users2\".\"name\" = 'x'"
		),
		"DEFINE TABLE `mySchema.v` TYPE ANY SCHEMALESS AS SELECT id, name FROM `mySchema.users2` \
		 WHERE name = 'x' PERMISSIONS FULL"
	);
}

#[test]
fn a_link_column_is_compared_by_its_key() {
	let sql = "CREATE VIEW v AS SELECT \"id\", \"name\", \"city_id\" FROM \"users2\" \
	           WHERE \"users2\".\"city_id\" = 1";
	assert_eq!(
		lowered(sql, &links()).expect(sql),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT id, name, city_id FROM users2 WHERE \
		 city_id = (cities:1) PERMISSIONS FULL"
	);
}

#[test]
fn the_id_column_is_the_key_of_the_record() {
	let definition = definition("CREATE VIEW v AS SELECT id AS uid, name FROM users2 WHERE id > 1");
	assert!(
		definition.starts_with(
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT record::id(id) AS uid, name FROM users2 \
			 WHERE "
		),
		"{definition}"
	);
	assert!(definition.contains("$_sql_left = record::id(id)"), "{definition}");
}

#[test]
fn an_unaliased_id_column_is_the_record_id_the_view_row_keeps() {
	assert_eq!(
		definition("CREATE VIEW v AS SELECT users2.id, name FROM users2"),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT id, name FROM users2 PERMISSIONS FULL"
	);
}

#[test]
fn a_star_stays_a_star() {
	assert_eq!(
		definition("CREATE VIEW v AS SELECT * FROM users2 WHERE name = 'x'"),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT * FROM users2 WHERE name = 'x' PERMISSIONS \
		 FULL"
	);
}

#[test]
fn a_column_list_names_the_first_columns_and_the_rest_keep_their_names() {
	assert_eq!(
		definition("CREATE VIEW v (a, b) AS SELECT name, city_id, id FROM users2"),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT name AS a, city_id AS b, id FROM users2 \
		 PERMISSIONS FULL"
	);
}

#[test]
fn a_column_with_no_name_is_named_as_postgresql_names_it() {
	let definition = definition("CREATE VIEW v AS SELECT upper(name), id + 1 FROM users2");
	assert!(definition.contains(") AS upper, "), "{definition}");
	assert!(definition.contains("} AS `?column?` FROM users2"), "{definition}");
}

#[test]
fn a_column_list_longer_than_the_projection_or_over_a_star_is_refused() {
	assert!(
		refusal("CREATE VIEW v (a, b, c) AS SELECT name, id FROM users2")
			.ends_with("CREATE VIEW specifies more column names than columns")
	);
	// A column list over a `*` is refused as that, whatever its length.
	for sql in [
		"CREATE VIEW v (a) AS SELECT * FROM users2",
		"CREATE VIEW v (a, b) AS SELECT * FROM users2",
		"CREATE VIEW v (a, b, c) AS SELECT *, name FROM users2",
	] {
		let message = refusal(sql);
		assert!(message.contains("column list over a * is not supported"), "{sql}: {message}");
	}
}

#[test]
fn a_locking_clause_is_accepted_without_effect() {
	let plain = definition("CREATE VIEW v AS SELECT name FROM users2 WHERE id > 0");
	for clause in ["FOR UPDATE", "FOR SHARE", "FOR UPDATE OF users2 NOWAIT"] {
		assert_eq!(
			definition(&format!("CREATE VIEW v AS SELECT name FROM users2 WHERE id > 0 {clause}")),
			plain,
			"{clause}"
		);
	}
}

#[test]
fn a_column_named_twice_is_refused() {
	assert!(
		refusal("CREATE VIEW v AS SELECT name, name FROM users2")
			.ends_with("column \"name\" specified more than once")
	);
	assert!(
		refusal("CREATE VIEW v AS SELECT id, name AS id FROM users2")
			.ends_with("column \"id\" specified more than once")
	);
}

/// Asserts that `sql` lowers to a virtual SQL view (`Row::SqlView { virtualView: true }`).
fn assert_virtual_view(sql: &str, catalog: &dyn BinderCatalog) {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let exprs = lower_pgsql_ddl_definitions_with(&stmt, catalog).expect(sql);
	let rendered: Vec<String> = exprs.iter().map(ToSql::to_sql).collect();
	assert!(
		rendered.iter().any(|s| s.contains("'sql-view'") && s.contains("virtualView: true")),
		"{sql}: {rendered:?}"
	);
}

#[test]
fn a_query_the_view_cannot_keep_is_refused() {
	for sql in [
		"SELECT name FROM users2 ORDER BY name",
		"SELECT name FROM users2 LIMIT 1",
		"SELECT name FROM users2 OFFSET 1",
		"SELECT name FROM users2 UNION SELECT name FROM users2",
		"WITH w AS (SELECT 1) SELECT name FROM users2",
		"SELECT DISTINCT ON (name) name FROM users2",
		"SELECT name, count(*) FROM users2 GROUP BY name HAVING count(*) > 1",
		"SELECT name FROM users2 HAVING name = 'x'",
		"SELECT name, row_number() OVER () FROM users2",
		"SELECT name FROM users2 WINDOW w AS (ORDER BY name)",
		"SELECT a.name FROM users2 a JOIN users2 b ON a.id = b.id",
		"SELECT a.name FROM users2 a, users2 b",
		"SELECT name FROM (SELECT name FROM users2) s",
		"SELECT 1",
	] {
		assert_virtual_view(&format!("CREATE VIEW v AS {sql}"), &EmptyCatalog);
	}
}

#[test]
fn a_star_the_catalog_could_list_but_was_not_expanded_is_refused() {
	for sql in [
		"CREATE VIEW v AS SELECT DISTINCT * FROM users2",
		"CREATE VIEW v AS SELECT * FROM users2 ORDER BY name",
		"CREATE VIEW v AS SELECT * FROM users2 a JOIN users2 b ON a.id = b.id",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions_with(&stmt, &typed()).expect_err(sql);
		assert!(err.to_string().contains("CREATE VIEW over *"), "{sql}: {err}");
	}
}

#[test]
fn a_star_left_to_expand_when_read_is_kept_as_no_column() {
	struct Deferring;
	impl BinderCatalog for Deferring {
		fn get_table(&self, _: Option<&str>, _: &str) -> Option<crate::catalog::TableSchema> {
			None
		}
		fn defers_schema_checks(&self) -> bool {
			true
		}
	}
	for sql in [
		"CREATE VIEW v AS SELECT DISTINCT * FROM users2",
		"CREATE VIEW v AS SELECT * FROM users2 a JOIN users2 b ON a.id = b.id",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = lower_pgsql_ddl_definitions_with(&stmt, &Deferring).expect(sql);
		let rendered: Vec<String> = exprs.iter().map(ToSql::to_sql).collect();
		assert!(
			rendered.iter().any(|s| s.contains("'sql-view'") && s.contains("columns: []")),
			"{sql}: {rendered:?}"
		);
		assert!(!rendered.iter().any(|s| s.contains("DEFINE FIELD")), "{sql}: {rendered:?}");
	}
}

#[test]
fn a_column_the_query_could_not_read_is_refused_as_it_is_in_a_select() {
	assert_eq!(
		refusal("CREATE VIEW v AS SELECT other.name FROM users2"),
		"missing FROM-clause entry for table \"other\""
	);
	assert_eq!(
		refusal("CREATE VIEW v AS SELECT name FROM users2 u WHERE other.name = 'x'"),
		"missing FROM-clause entry for table \"other\""
	);
	assert_eq!(
		refusal("CREATE VIEW v AS SELECT no_such_function(name) FROM users2"),
		"function \"no_such_function\" does not exist"
	);
}

/// `fold` over `column` as a view keeps it: `NULL` for a group with no value in the column, which a
/// table view would fold to `0`, to not-a-number or to an infinity.
fn folded(fold: &str, column: &str) -> String {
	format!(
		"(IF count({column} != NONE AND {column} != NULL) = 0 THEN NULL ELSE {fold}({column}) END)"
	)
}

fn grouped(sql: &str) -> String {
	lowered(sql, &typed()).expect(sql)
}

fn grouped_refusal(sql: &str) -> String {
	match lowered(sql, &typed()) {
		Err(err) => err.to_string(),
		Ok(definition) => panic!("{sql} lowered to {definition}"),
	}
}

#[test]
fn a_group_by_keeps_its_group_columns_and_the_aggregates_of_each_group() {
	assert_eq!(
		grouped(
			"CREATE VIEW v AS SELECT city_id, count(*) AS n, max(amount) AS top FROM users2 \
			 GROUP BY city_id"
		),
		format!(
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id, count() AS n, {} AS top FROM \
			 users2 GROUP BY city_id PERMISSIONS FULL",
			folded("math::max", "amount")
		)
	);
}

#[test]
fn an_aggregate_without_group_by_keeps_one_group_of_every_row() {
	assert_eq!(
		grouped("CREATE VIEW v AS SELECT count(*) AS n, avg(price) AS a FROM users2"),
		format!(
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT count() AS n, {} AS a FROM users2 GROUP \
			 ALL PERMISSIONS FULL",
			folded("math::mean", "price")
		)
	);
}

#[test]
fn the_filter_of_a_grouped_view_selects_the_rows_before_they_are_grouped() {
	assert_eq!(
		grouped(
			"CREATE VIEW v AS SELECT city_id, count(*) AS n FROM users2 WHERE name = 'x' GROUP BY \
			 city_id"
		),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id, count() AS n FROM users2 WHERE \
		 name = 'x' GROUP BY city_id PERMISSIONS FULL"
	);
}

#[test]
fn a_distinct_view_groups_by_every_selected_column() {
	assert_eq!(
		grouped("CREATE VIEW v AS SELECT DISTINCT city_id, name FROM users2"),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id, name FROM users2 GROUP BY city_id, \
		 name PERMISSIONS FULL"
	);
}

#[test]
fn a_group_column_is_read_as_the_column_of_the_table_whatever_qualifies_it() {
	let expected = "DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id, count() AS n FROM users2 \
	                GROUP BY city_id PERMISSIONS FULL";
	for sql in [
		"CREATE VIEW v AS SELECT users2.city_id, count(*) AS n FROM users2 GROUP BY users2.city_id",
		"CREATE VIEW v AS SELECT u.city_id, count(*) AS n FROM users2 u GROUP BY u.city_id",
		"CREATE VIEW v AS SELECT city_id, count(*) AS n FROM public.users2 GROUP BY city_id",
		"CREATE VIEW v AS SELECT city_id, count(*) AS n FROM users2 GROUP BY 1",
	] {
		assert_eq!(grouped(sql), expected, "{sql}");
	}
}

#[test]
fn a_group_column_is_named_by_its_alias_and_grouped_by_the_name_of_either() {
	let expected = "DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id AS c, count() AS n FROM \
	                users2 GROUP BY city_id PERMISSIONS FULL";
	for sql in [
		"CREATE VIEW v AS SELECT city_id AS c, count(*) AS n FROM users2 GROUP BY city_id",
		"CREATE VIEW v AS SELECT city_id AS c, count(*) AS n FROM users2 GROUP BY c",
		"CREATE VIEW v (c, n) AS SELECT city_id, count(*) FROM users2 GROUP BY city_id",
	] {
		assert_eq!(grouped(sql), expected, "{sql}");
	}
}

#[test]
fn an_aggregate_with_no_alias_is_named_as_postgresql_names_it() {
	let definition = grouped(
		"CREATE VIEW v AS SELECT city_id, count(*), sum(amount), avg(big), min(price), max(f) FROM \
		 users2 GROUP BY city_id",
	);
	for name in ["AS count,", "AS sum,", "AS avg,", "AS min,", "AS max FROM"] {
		assert!(definition.contains(name), "{name}: {definition}");
	}
}

#[test]
fn count_of_a_column_counts_the_rows_that_hold_a_value() {
	let definition =
		grouped("CREATE VIEW v AS SELECT count(amount) AS n, count(1) AS m FROM users2");
	assert_eq!(
		definition,
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT count(amount != NONE AND amount != NULL) AS \
		 n, count() AS m FROM users2 GROUP ALL PERMISSIONS FULL"
	);
}

#[test]
fn count_of_a_constant_counts_every_row_and_count_of_null_is_refused() {
	// PostgreSQL counts every row for a constant that is not NULL, whatever its type.
	for literal in ["1", "'x'", "true", "1.5", "1e3"] {
		assert_eq!(
			grouped(&format!("CREATE VIEW v AS SELECT count({literal}) AS n FROM users2")),
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT count() AS n FROM users2 GROUP ALL \
			 PERMISSIONS FULL",
			"{literal}"
		);
	}
	// PostgreSQL answers 0 for count(NULL), so it falls back to a virtual SQL view instead of a
	// native table view.
	assert_virtual_view("CREATE VIEW v AS SELECT count(NULL) AS n FROM users2", &typed());
}

#[test]
fn an_aggregate_over_a_column_that_is_a_union_of_numbers_is_kept() {
	let numbers = Kind::Either(vec![Kind::None, Kind::Null, Kind::Int, Kind::Float]);
	let mixed = Kind::Either(vec![Kind::None, Kind::Null, Kind::Int, Kind::String]);
	let catalog = typed()
		.with_column_shape("users2", "either", ColumnShape::new(Some(numbers), None, false))
		.with_column_shape("users2", "mixed", ColumnShape::new(Some(mixed), None, false));
	let definition = lowered("CREATE VIEW v AS SELECT sum(either) AS s FROM users2", &catalog)
		.expect("a union of numbers is folded as numbers are");
	assert!(definition.contains("math::sum(either)"), "{definition}");
	let err = lowered("CREATE VIEW v AS SELECT sum(mixed) AS s FROM users2", &catalog)
		.expect_err("a union that holds text is not folded");
	assert!(err.to_string().contains("over a column that holds other than numbers"), "{err}");
}

#[test]
fn an_aggregate_over_no_value_is_null() {
	for (call, fold) in
		[("sum", "math::sum"), ("avg", "math::mean"), ("min", "math::min"), ("max", "math::max")]
	{
		assert_eq!(
			grouped(&format!("CREATE VIEW v AS SELECT {call}(amount) AS s FROM users2")),
			format!(
				"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT {} AS s FROM users2 GROUP ALL \
				 PERMISSIONS FULL",
				folded(fold, "amount")
			),
			"{call}"
		);
	}
}

#[test]
fn the_key_is_counted_and_folded_as_the_value_it_is() {
	let definition = grouped("CREATE VIEW v AS SELECT count(id) AS c, max(id) AS m FROM users2");
	assert_eq!(
		definition,
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT count() AS c, (IF count(record::id(id) != \
		 NONE AND record::id(id) != NULL) = 0 THEN NULL ELSE math::max(record::id(id)) END) AS m \
		 FROM users2 GROUP ALL PERMISSIONS FULL"
	);
}

#[test]
fn an_aggregate_over_a_column_that_holds_other_than_numbers_is_refused() {
	for sql in [
		"SELECT max(name) AS m FROM users2",
		"SELECT sum(undeclared) AS m FROM users2",
		"SELECT avg(name) AS m FROM users2",
	] {
		let message = grouped_refusal(&format!("CREATE VIEW v AS {sql}"));
		assert!(
			message.contains("over a column that holds other than numbers"),
			"{sql}: {message}"
		);
	}
	// Counting needs no number.
	grouped("CREATE VIEW v AS SELECT count(name) AS m FROM users2");
}

#[test]
fn a_catalog_that_defers_its_checks_to_the_schema_accepts_the_columns_it_cannot_type() {
	struct Deferring;
	impl BinderCatalog for Deferring {
		fn get_table(&self, _: Option<&str>, _: &str) -> Option<crate::catalog::TableSchema> {
			None
		}
		fn defers_schema_checks(&self) -> bool {
			true
		}
	}
	let stmt =
		surrealdb_pgsql::parse_statement("CREATE VIEW v AS SELECT max(name) AS m FROM users2")
			.expect("parse");
	let exprs = lower_pgsql_ddl_definitions_with(&stmt, &Deferring).expect("lowers");
	assert!(exprs[0].to_sql().contains("math::max(name)"));
}

#[test]
fn an_aggregate_a_table_view_cannot_keep_is_refused_by_name() {
	for sql in [
		"SELECT stddev(amount) AS s FROM users2",
		"SELECT variance(amount) AS s FROM users2",
		"SELECT array_agg(amount) AS s FROM users2",
		"SELECT string_agg(name, ',') AS s FROM users2",
		"SELECT bool_and(amount > 1) AS s FROM users2",
		"SELECT count(DISTINCT city_id) AS s FROM users2",
		"SELECT sum(DISTINCT amount) AS s FROM users2",
		"SELECT count(*) FILTER (WHERE amount > 1) AS s FROM users2",
		"SELECT sum(amount ORDER BY amount) AS s FROM users2",
		"SELECT sum(amount * 2) AS s FROM users2",
		"SELECT count(*) + 1 AS s FROM users2",
		"SELECT upper(name) AS s, count(*) FROM users2 GROUP BY name",
	] {
		assert_virtual_view(&format!("CREATE VIEW v AS {sql}"), &typed());
	}
}

#[test]
fn a_grouped_view_selects_what_it_groups_by_and_nothing_else() {
	for (sql, message) in [
		(
			"SELECT name, count(*) AS n FROM users2 GROUP BY city_id",
			"column \"users2.name\" must appear in the GROUP BY clause or be used in an aggregate function",
		),
		(
			"SELECT city_id, name FROM users2 GROUP BY city_id",
			"column \"users2.name\" must appear in the GROUP BY clause or be used in an aggregate function",
		),
		(
			"SELECT city_id, count(*) AS n FROM users2",
			"column \"users2.city_id\" must appear in the GROUP BY clause or be used in an aggregate function",
		),
	] {
		assert_eq!(grouped_refusal(&format!("CREATE VIEW v AS {sql}")), message, "{sql}");
	}
	assert_virtual_view(
		"CREATE VIEW v AS SELECT count(*) AS n FROM users2 GROUP BY city_id",
		&typed(),
	);
}

#[test]
fn a_group_by_the_key_or_an_expression_is_refused() {
	// `SELECT DISTINCT id FROM users2` includes the unique key so it lowers as a native projection.
	assert_eq!(
		grouped("CREATE VIEW v AS SELECT DISTINCT id FROM users2"),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT id FROM users2 PERMISSIONS FULL"
	);
	for sql in [
		"SELECT id, count(*) AS n FROM users2 GROUP BY id",
		"SELECT amount + 1 AS a, count(*) AS n FROM users2 GROUP BY amount + 1",
		"SELECT DISTINCT upper(name) AS u FROM users2",
	] {
		assert_virtual_view(&format!("CREATE VIEW v AS {sql}"), &typed());
	}
}

#[test]
fn a_view_over_groups_has_no_column_named_id_nor_a_star() {
	assert_virtual_view(
		"CREATE VIEW v AS SELECT city_id AS id, count(*) AS n FROM users2 GROUP BY city_id",
		&typed(),
	);
}

#[test]
fn distinct_and_groups_are_not_kept_together() {
	for sql in [
		"SELECT DISTINCT city_id FROM users2 GROUP BY city_id",
		"SELECT DISTINCT count(*) AS n FROM users2",
		"SELECT DISTINCT city_id, count(*) AS n FROM users2 GROUP BY city_id",
	] {
		assert_virtual_view(&format!("CREATE VIEW v AS {sql}"), &typed());
	}
}

#[test]
fn a_column_list_names_the_columns_of_a_grouped_view_by_position() {
	assert_eq!(
		grouped(
			"CREATE VIEW v (c, total) AS SELECT city_id, sum(amount) FROM users2 GROUP BY city_id"
		),
		format!(
			"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id AS c, {} AS total FROM users2 \
			 GROUP BY city_id PERMISSIONS FULL",
			folded("math::sum", "amount")
		)
	);
	assert!(
		grouped_refusal("CREATE VIEW v (a, b, c) AS SELECT count(*) FROM users2")
			.ends_with("CREATE VIEW specifies more column names than columns")
	);
	assert!(
		grouped_refusal("CREATE VIEW v AS SELECT count(*), count(*) FROM users2")
			.ends_with("column \"count\" specified more than once")
	);
}

#[test]
fn a_link_column_is_a_group_column_as_the_link_it_holds() {
	let sql = "CREATE VIEW v AS SELECT city_id, count(*) AS n FROM users2 GROUP BY city_id";
	assert_eq!(
		lowered(sql, &links()).expect(sql),
		"DEFINE TABLE v TYPE ANY SCHEMALESS AS SELECT city_id, count() AS n FROM users2 GROUP BY \
		 city_id PERMISSIONS FULL"
	);
}

/// A view kept as its query has the columns its `*` stands for when it is created, written into
/// the query it stores, and a `*` the catalog cannot list the columns of is refused rather than
/// kept as one column named `*`.
#[test]
fn a_star_of_a_view_kept_as_its_query_is_its_columns_when_it_is_created() {
	let mut listed = MemoryCatalog::new();
	listed.add_positional_columns("w", vec!["id".to_owned(), "a".to_owned(), "b".to_owned()]);
	let stmt = surrealdb_pgsql::parse_statement("CREATE VIEW wv AS SELECT * FROM w ORDER BY id")
		.expect("parse");
	let rendered: Vec<String> = lower_pgsql_ddl_definitions_with(&stmt, &listed)
		.expect("lowered")
		.iter()
		.map(ToSql::to_sql)
		.collect();
	assert!(
		rendered.iter().any(|s| s.contains("SELECT id, a, b FROM w ORDER BY id")
			&& s.contains("columns: ['id', 'a', 'b']")),
		"{rendered:?}"
	);
	let typed = typed();
	for catalog in [&EmptyCatalog as &dyn BinderCatalog, &typed] {
		for sql in [
			"CREATE VIEW v AS SELECT DISTINCT * FROM users2",
			"CREATE VIEW v AS SELECT users2.*, count(*) FROM users2 GROUP BY id",
		] {
			let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
			let refusal = lower_pgsql_ddl_definitions_with(&stmt, catalog).expect_err(sql);
			assert!(refusal.to_string().contains("CREATE VIEW over *"), "{sql}: {refusal}");
		}
	}
}
