//! What a `LATERAL` subquery may read of the relations to its left, and what the lowering of one
//! writes to the rows it extends.

use surrealdb_expr::expr::logical::LogicalOp;

use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::{binder, lower_bound_select};

/// `ct(k)` and `ct2(j)` declare all their columns, so a name that is not theirs is not read from
/// them. The tables `a`, `b` and `c` are not described, as a schemaless table is not, so each may
/// hold any column. `listed(id, x)` lists its columns without declaring all of them.
fn catalog() -> MemoryCatalog {
	let columns = |names: &[&str]| -> Vec<ColumnInfo> {
		names.iter().enumerate().map(|(i, name)| ColumnInfo::new(*name, i)).collect()
	};
	let mut catalog = MemoryCatalog::new();
	catalog.add_table(TableSchema::new("ct", columns(&["k"])).as_closed());
	catalog.add_table(TableSchema::new("ct2", columns(&["j"])).as_closed());
	catalog.define_table(None, "listed", &["id", "x"]);
	catalog
}

fn lower_pgsql_select(catalog: &MemoryCatalog, sql: &str) -> Result<LogicalOp, PlanError> {
	let policy = DialectPolicy::postgres();
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let bound = binder::pgsql::bind_select(select, catalog, &policy, None)?;
	lower_bound_select(&bound, &policy)
}

/// A lateral subquery over a relation that declares all its columns and has none named `x`,
/// reading the column `x` by the name alone, so that `x` is read from the relations to its left.
const READING_X: &str = "(SELECT count(*) AS n FROM ct WHERE k = x) AS d";

fn left_join_reading_x(left: &str) -> String {
	format!("SELECT d.n FROM {left} LEFT JOIN LATERAL {READING_X} ON true")
}

fn cross_join_reading_x(left: &str) -> String {
	format!("SELECT d.n FROM {left} CROSS JOIN LATERAL {READING_X}")
}

#[test]
fn a_lateral_subquery_reading_a_name_that_several_relations_to_its_left_may_hold_is_refused() {
	let catalog = catalog();
	for sql in [
		left_join_reading_x("a JOIN b ON true"),
		cross_join_reading_x("a JOIN b ON true"),
		left_join_reading_x("a JOIN b ON true JOIN c ON true"),
		// Beneath a subquery of the lateral subquery.
		"SELECT d.n FROM a JOIN b ON true CROSS JOIN LATERAL \
		 (SELECT count(*) AS n FROM ct WHERE EXISTS \
		 (SELECT 1 FROM ct2 WHERE j = x)) AS d"
			.to_owned(),
		// In the targets of the lateral subquery.
		"SELECT d.y FROM a JOIN b ON true CROSS JOIN LATERAL \
		 (SELECT x AS y FROM ct) AS d"
			.to_owned(),
	] {
		let err = lower_pgsql_select(&catalog, &sql)
			.err()
			.unwrap_or_else(|| panic!("{sql} is not refused"));
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}");
		assert!(err.to_string().contains("more than one relation to its left"), "{sql}: {err}");
	}
}

#[test]
fn a_lateral_subquery_reading_a_name_that_one_relation_to_its_left_holds_is_bound() {
	let catalog = catalog();
	for sql in [
		// One relation to the left.
		cross_join_reading_x("a"),
		left_join_reading_x("a"),
		// The relation that lists the column is the only one that holds it.
		left_join_reading_x("listed JOIN b ON true"),
		// The key of a base table is the first relation's alone.
		"SELECT d.n FROM a JOIN b ON true CROSS JOIN LATERAL \
		 (SELECT count(*) AS n FROM ct WHERE k = id) AS d"
			.to_owned(),
		// A name the relation to the left holds, qualified.
		"SELECT d.n FROM a JOIN b ON true CROSS JOIN LATERAL \
		 (SELECT count(*) AS n FROM ct WHERE k = a.x) AS d"
			.to_owned(),
	] {
		assert!(
			lower_pgsql_select(&catalog, &sql).is_ok(),
			"{sql}: {:?}",
			lower_pgsql_select(&catalog, &sql).err()
		);
	}
}

#[test]
fn a_lateral_subquery_reading_a_name_that_a_later_relation_lists_is_refused_as_a_later_relation() {
	let catalog = catalog();
	let sql = left_join_reading_x("b JOIN listed ON true");
	let err = lower_pgsql_select(&catalog, &sql).err().unwrap_or_else(|| panic!("{sql}"));
	assert_eq!(err.pg_sqlstate(), "0A000", "{sql}");
	assert!(err.to_string().contains("other than the first"), "{sql}: {err}");
}

#[test]
fn a_lateral_subquery_adds_no_scratch_field_to_the_rows_it_extends() {
	let catalog = catalog();
	for (sql, slots) in [
		("SELECT k.a FROM a CROSS JOIN LATERAL (SELECT unnest(a.arr)) AS k(a)", 1),
		(
			"SELECT k.a, k.b FROM a CROSS JOIN LATERAL \
			 (SELECT unnest(a.arr), generate_subscripts(a.arr, 1) + 1) AS k(a, b)",
			2,
		),
		(
			"SELECT d.n FROM a LEFT JOIN LATERAL \
			 (SELECT count(*) AS n FROM ct WHERE k = a.id) AS d ON true",
			0,
		),
		("SELECT d.n FROM a JOIN LATERAL (SELECT k AS n FROM ct WHERE k = a.id) AS d ON true", 0),
	] {
		let plan = format!("{:?}", lower_pgsql_select(&catalog, sql).unwrap());
		// The rows of the relation are the field of its join, which every join adds, and its
		// slots are keys of the object that field holds.
		assert!(plan.contains("_join0"), "{sql}: {plan}");
		assert!(!plan.contains("__lateral"), "{sql}: {plan}");
		for slot in 0..2 {
			assert_eq!(plan.contains(&format!("slot{slot}")), slot < slots, "{sql}: {plan}");
		}
	}
}

/// A lateral subquery that reads `reads` of the relations to its left, whatever they are, and
/// counts the rows of `ct` that match it.
fn counting(reads: &str) -> String {
	format!("LATERAL (SELECT count(*) AS n FROM ct WHERE k = {reads}) AS d")
}

#[test]
fn a_lateral_subquery_reading_a_relation_of_an_enclosing_query_is_refused() {
	let catalog = catalog();
	let around_b = counting("b.x");
	let around_a = counting("a.x");
	let around_x = counting("x");
	for sql in [
		// Under an ordinary subquery of the select that holds the relation, by a qualified name
		// of its first relation and of a later one.
		format!(
			"SELECT (SELECT d.n FROM (SELECT 1) c CROSS JOIN {around_b}) FROM a JOIN b ON true"
		),
		format!(
			"SELECT (SELECT d.n FROM (SELECT 1) c CROSS JOIN {around_a}) FROM a JOIN b ON true"
		),
		format!("SELECT (SELECT d.n FROM (SELECT 1) c CROSS JOIN {around_a}) FROM a"),
		// By a name that no relation to its left holds, so that an enclosing query supplies it.
		format!("SELECT (SELECT d.n FROM ct t0 CROSS JOIN {around_x}) FROM a JOIN b ON true"),
		// Through two and through three subqueries.
		format!(
			"SELECT (SELECT (SELECT d.n FROM (SELECT 1) c CROSS JOIN {around_b})) \
			 FROM a JOIN b ON true"
		),
		format!(
			"SELECT (SELECT (SELECT (SELECT d.n FROM (SELECT 1) c CROSS JOIN {around_b}))) \
			 FROM a JOIN b ON true"
		),
		// Through a derived table of the subquery.
		format!(
			"SELECT (SELECT m.n FROM (SELECT d.n FROM (SELECT 1) c CROSS JOIN {around_b}) m) \
			 FROM a JOIN b ON true"
		),
		// In a condition and a target of the enclosing query.
		format!(
			"SELECT 1 FROM a JOIN b ON true WHERE EXISTS \
			 (SELECT 1 FROM (SELECT 1) c CROSS JOIN {around_b})"
		),
		// From a lateral subquery nested in another, to the relations left of the outer one.
		"SELECT 1 FROM a JOIN LATERAL (SELECT count(*) AS m FROM ct JOIN LATERAL \
		 (SELECT count(*) AS n FROM ct2 WHERE j = a.x) e ON true) d ON true"
			.to_owned(),
	] {
		let err = lower_pgsql_select(&catalog, &sql)
			.err()
			.unwrap_or_else(|| panic!("{sql} is not refused"));
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}");
		assert!(err.to_string().contains("of an enclosing query"), "{sql}: {err}");
	}
}

#[test]
fn a_lateral_subquery_reading_only_what_is_to_its_left_stays_bound_beneath_a_subquery() {
	let catalog = catalog();
	let around_c = counting("c.k");
	for sql in [
		// The relation on its left is read, and a relation of the enclosing query is not.
		format!("SELECT (SELECT d.n FROM ct c CROSS JOIN {around_c}) FROM a JOIN b ON true"),
		format!("SELECT (SELECT d.n FROM ct c CROSS JOIN {around_c}) FROM a"),
		// A lateral subquery that holds a subquery reading the relation on its left.
		"SELECT (SELECT d.n FROM ct c CROSS JOIN LATERAL (SELECT count(*) AS n FROM ct2 \
		 WHERE EXISTS (SELECT 1 FROM ct WHERE k = c.k)) AS d) FROM a"
			.to_owned(),
		// An enclosing query read by a subquery that is not a lateral one.
		"SELECT (SELECT count(*) FROM ct WHERE k = b.x) FROM a JOIN b ON true".to_owned(),
	] {
		assert!(
			lower_pgsql_select(&catalog, &sql).is_ok(),
			"{sql}: {:?}",
			lower_pgsql_select(&catalog, &sql).err()
		);
	}
}
