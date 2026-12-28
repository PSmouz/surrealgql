//! Every operand of a set operation reads the columns of the queries around it, as the first
//! operand does: a subquery or a lateral item that is a set operation can name a column of the
//! query it is in in any of its operands, however many there are, and whether an operand is a
//! plain query or a group.

use std::sync::Arc;

use surrealdb_expr::expr::logical::LogicalOp;

use crate::catalog::MemoryCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::BoundSelect;
use crate::lower::plan::lower_bound_subquery;
use crate::scope::QueryScope;
use crate::{bind_and_lower_mysql, bind_and_lower_pgsql, binder};

#[derive(Clone, Copy, Debug)]
enum Dialect {
	Postgres,
	MySql,
}

const DIALECTS: [Dialect; 2] = [Dialect::Postgres, Dialect::MySql];

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.define_table(None, "t1", &["a"]);
	catalog.define_table(None, "t2", &["b"]);
	catalog
}

fn policy(dialect: Dialect) -> DialectPolicy {
	match dialect {
		Dialect::Postgres => DialectPolicy::postgres(),
		Dialect::MySql => DialectPolicy::mysql(),
	}
}

/// The scope of a query that reads `t1` as `u`, which a subquery or a lateral item sees as its
/// parent.
fn outer(dialect: Dialect) -> Arc<QueryScope> {
	let mut scope = QueryScope::new();
	scope.register_relation(None, "t1", Some("u".to_owned()), &catalog(), &policy(dialect));
	Arc::new(scope)
}

/// Bind `sql` as a query inside a query that reads `t1` as `u`.
fn bind_inside(dialect: Dialect, sql: &str) -> Result<BoundSelect, PlanError> {
	let catalog = catalog();
	let parent = Some(outer(dialect));
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			binder::pgsql::bind_select(select, &catalog, &policy(dialect), parent)
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			binder::mysql::bind_select(select, &catalog, &policy(dialect), parent)
		}
	}
}

fn lower(dialect: Dialect, sql: &str) -> Result<LogicalOp, PlanError> {
	let catalog = catalog();
	match dialect {
		Dialect::Postgres => {
			let stmts = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_pgsql(select, &catalog, &policy(dialect))
		}
		Dialect::MySql => {
			let stmts = surrealdb_mysql::parse_statements(sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e}"));
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			bind_and_lower_mysql(select, &catalog, &policy(dialect))
		}
	}
}

/// What each query of `select` projects, in the order the operations apply them, a group read as
/// the queries inside it, as the text of its targets.
fn operand_targets(select: &BoundSelect) -> Vec<String> {
	let head = |query: &BoundSelect| match &query.group {
		Some(group) => operand_targets(group),
		None => vec![format!("{:?}", query.targets)],
	};
	let mut targets = head(select);
	let mut link = select.set_op.as_ref();
	while let Some(operation) = link {
		targets.extend(head(&operation.right));
		link = operation.right.set_op.as_ref();
	}
	targets
}

#[test]
fn every_operand_reads_the_columns_of_the_query_around_it() {
	// The second query of an `INTERSECT` or an `EXCEPT` runs one level below the query around it,
	// so it reads that query's columns one level further out.
	for dialect in DIALECTS {
		for (sql, depths) in [
			("SELECT u.a AS x UNION ALL SELECT u.a + 1", vec![1, 1]),
			("SELECT u.a AS x UNION SELECT u.a", vec![1, 1]),
			("SELECT u.a AS x INTERSECT SELECT u.a", vec![1, 2]),
			("SELECT u.a AS x EXCEPT SELECT u.a", vec![1, 2]),
			("SELECT u.a AS x INTERSECT ALL SELECT u.a", vec![1, 2]),
			("SELECT u.a AS x EXCEPT ALL SELECT u.a", vec![1, 2]),
			("SELECT u.a AS x UNION ALL SELECT u.a + 1 UNION ALL SELECT u.a + 2", vec![1, 1, 1]),
			("SELECT u.a AS x UNION SELECT u.a INTERSECT SELECT u.a", vec![1, 1, 2]),
			("SELECT u.a AS x EXCEPT SELECT u.a EXCEPT SELECT u.a", vec![1, 2, 2]),
			("SELECT u.a AS x INTERSECT SELECT u.a UNION SELECT u.a", vec![1, 2, 1]),
			("SELECT u.a AS x UNION ALL (SELECT u.a LIMIT 1)", vec![1, 1]),
			("SELECT u.a AS x EXCEPT (SELECT u.a LIMIT 1)", vec![1, 2]),
			("(SELECT u.a AS x LIMIT 1) UNION ALL SELECT u.a", vec![1, 1]),
			("(SELECT u.a AS x LIMIT 1) INTERSECT ALL SELECT u.a", vec![1, 2]),
			("SELECT u.a AS x UNION ALL (SELECT u.a UNION SELECT u.a)", vec![1, 1, 1]),
			("SELECT u.a AS x UNION ALL (SELECT u.a EXCEPT SELECT u.a)", vec![1, 1, 2]),
			("(SELECT u.a AS x UNION SELECT u.a LIMIT 1) UNION ALL SELECT u.a", vec![1, 1, 1]),
		] {
			let bound =
				bind_inside(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"));
			let targets = operand_targets(&bound);
			assert_eq!(targets.len(), depths.len(), "{dialect:?}: {sql}");
			for (target, depth) in targets.iter().zip(depths) {
				assert!(
					target.contains(&format!("correlation_depth: {depth}"))
						&& target.contains("\"u\""),
					"{dialect:?}: {sql}: {target}"
				);
				assert_eq!(
					target.contains("carried_as: Some(\"__sql_outer_"),
					depth == 2,
					"{dialect:?}: {sql}: {target}"
				);
			}
		}
	}
}

#[test]
fn an_operand_reads_the_outer_query_as_far_out_as_the_first_operand_does() {
	for dialect in DIALECTS {
		let sql = "SELECT u.a AS x UNION ALL SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE b \
		           = u.a)";
		let bound = bind_inside(dialect, sql).expect("bind");
		let second = &bound.set_op.as_ref().expect("a set operation").right;
		let text = format!("{:?}", second.where_clause);
		assert!(text.contains("correlation_depth: 2"), "{dialect:?}: {text}");
		assert!(!text.contains("correlation_depth: 3"), "{dialect:?}: {text}");
	}
}

#[test]
fn an_operand_reads_no_relation_of_the_query_before_it() {
	for dialect in DIALECTS {
		for sql in [
			"SELECT t2.b FROM t2 UNION ALL SELECT t2.b",
			"SELECT b FROM t2 UNION ALL SELECT t2.b UNION ALL SELECT 1",
			"SELECT b FROM t2 UNION ALL (SELECT t2.b LIMIT 1)",
		] {
			assert!(bind_inside(dialect, sql).is_err(), "{dialect:?}: {sql}");
		}
	}
}

#[test]
fn an_operand_cannot_read_a_column_of_an_outer_query_that_is_not_there() {
	for dialect in DIALECTS {
		for sql in
			["SELECT 1 UNION ALL SELECT 2", "SELECT u.a UNION ALL SELECT 2 UNION ALL SELECT v.a"]
		{
			let bound = bind_inside(dialect, sql);
			if sql.contains("v.a") {
				assert!(bound.is_err(), "{dialect:?}: {sql}");
			} else {
				assert!(bound.is_ok(), "{dialect:?}: {sql}");
			}
		}
		// Outside any query there is no outer column to read.
		assert!(
			lower(dialect, "SELECT 1 AS x UNION ALL SELECT u.a").is_err(),
			"{dialect:?}: no outer query"
		);
	}
}

#[test]
fn every_operand_of_a_subquery_reads_the_outer_row_in_the_plan() {
	const OUTER_ROW: &str = "Access { base: Param(Param(\"parent\")), field: \"a\" }";
	for dialect in DIALECTS {
		let sql = "SELECT u.a AS x UNION ALL SELECT u.a + 1 UNION ALL SELECT u.a + 2";
		let bound = bind_inside(dialect, sql).expect("bind");
		let plan = lower_bound_subquery(&bound, &policy(dialect)).expect("lower");
		let LogicalOp::UnionAll(union) = &plan else {
			panic!("{dialect:?}: expected a union, got {plan:?}");
		};
		assert_eq!(union.inputs.len(), 3, "{dialect:?}");
		for input in &union.inputs {
			let text = format!("{input:?}");
			assert!(
				text.contains(OUTER_ROW),
				"{dialect:?}: an operand reads the outer row: {text}"
			);
			assert!(!text.contains("field: \"parent\""), "{dialect:?}: one level out: {text}");
		}
	}
}

#[test]
fn a_set_operation_in_a_subquery_of_a_query_is_planned() {
	for dialect in DIALECTS {
		for sql in [
			"SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE b = t1.a UNION ALL SELECT 1 FROM \
			 t2 WHERE b = t1.a + 1)",
			"SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE false UNION SELECT 1 FROM t2 WHERE \
			 b = t1.a)",
			"SELECT a FROM t1 WHERE a IN (SELECT b FROM t2 WHERE b = t1.a UNION SELECT b FROM t2 \
			 WHERE b = t1.a)",
			"SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE false UNION ALL (SELECT 1 FROM t2 \
			 WHERE b = t1.a LIMIT 1))",
			"SELECT a, (SELECT b FROM t2 WHERE false UNION ALL SELECT t1.a) AS v FROM t1",
		] {
			lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"));
		}
	}
}

#[test]
fn a_common_table_expression_and_an_outer_column_are_both_read_by_every_operand() {
	for dialect in DIALECTS {
		let sql = "WITH c AS (SELECT b FROM t2) SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE \
		           false UNION ALL SELECT 1 FROM c WHERE c.b = t1.a)";
		lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {e:?}"));
	}
}

#[test]
fn a_column_two_levels_up_read_in_a_clause_after_a_group_is_bound_by_the_statement_of_the_group() {
	// `t1.a` belongs to the outermost query. The statement that stands for the group is the query
	// one level below it, so it binds the column to a parameter, which the query nested in its
	// ORDER BY reads by name.
	for dialect in DIALECTS {
		for sql in [
			"SELECT a FROM t1 WHERE EXISTS ((SELECT b FROM t2 ORDER BY b LIMIT 1) UNION ALL (SELECT b \
			 FROM t2) ORDER BY (SELECT t1.a))",
			"SELECT a FROM t1 WHERE EXISTS ((SELECT b FROM t2 ORDER BY b LIMIT 1) UNION ALL (SELECT b \
			 FROM t2) ORDER BY b LIMIT (SELECT t1.a))",
		] {
			let plan = lower(dialect, sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"))
				.to_string();
			assert_eq!(
				plan.matches("Let[$__sql_outer_0_0]").count(),
				1,
				"{dialect:?}: {sql}: {plan}"
			);
			assert!(plan.contains("$__sql_outer_0_0"), "{dialect:?}: {sql}: {plan}");
		}
	}
}

/// The plan of `a` and the operation `op` over `b`, each filtered on the column of the query around
/// them, as the query inside a derived table of an `EXISTS`.
fn plan_of_second_query_reading_outer_column(dialect: Dialect, op: &str) -> String {
	let sql = format!(
		"SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM (SELECT b FROM t2 WHERE b = t1.a {op} SELECT b \
		 FROM t2 WHERE b = t1.a) d)"
	);
	lower(dialect, &sql).unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}")).to_string()
}

#[test]
fn the_second_query_of_an_intersect_or_an_except_reads_the_outer_row_from_a_parameter() {
	// The set operation lowers to a filter over the rows of the first query, which tests each row
	// against the answer of the second, so `$parent` names a row of the first query there.
	for dialect in DIALECTS {
		for op in ["INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL"] {
			let plan = plan_of_second_query_reading_outer_column(dialect, op);
			assert_eq!(
				plan.matches("Let[$__sql_outer_0_0]").count(),
				1,
				"{dialect:?}: {op}: {plan}"
			);
			let (first, second) = plan.rsplit_once("Subquery").expect("a second query");
			assert!(first.contains("$parent.a"), "{dialect:?}: {op}: {plan}");
			assert!(second.contains("$__sql_outer_0_0"), "{dialect:?}: {op}: {plan}");
			assert!(!second.contains("$parent"), "{dialect:?}: {op}: {plan}");
		}
	}
}

#[test]
fn every_later_query_of_an_intersect_or_an_except_chain_reads_the_one_parameter() {
	for dialect in DIALECTS {
		let sql = "SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM (SELECT b FROM t2 WHERE b = t1.a \
		           EXCEPT SELECT b FROM t2 WHERE b = t1.a INTERSECT SELECT b FROM t2 WHERE b = t1.a + 1 \
		           EXCEPT ALL SELECT b FROM t2 WHERE b < t1.a) d)";
		let plan = lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {e:?}")).to_string();
		assert_eq!(plan.matches("Let[$__sql_outer_0_0]").count(), 1, "{dialect:?}: {plan}");
		assert_eq!(plan.matches("Let[").count(), 1, "{dialect:?}: {plan}");
		assert!(plan.matches("$__sql_outer_0_0").count() >= 4, "{dialect:?}: {plan}");
	}
}

#[test]
fn a_union_reads_the_outer_row_of_every_query_from_the_row_above() {
	for dialect in DIALECTS {
		for op in ["UNION", "UNION ALL"] {
			let plan = plan_of_second_query_reading_outer_column(dialect, op);
			assert!(!plan.contains("Let["), "{dialect:?}: {op}: {plan}");
			assert!(!plan.contains("__sql_outer"), "{dialect:?}: {op}: {plan}");
		}
	}
}

#[test]
fn a_column_two_levels_up_read_in_a_derived_table_is_bound_by_the_query_that_holds_it() {
	// A derived table is the source of a `FROM` clause, so the parameter its nested query reads
	// is bound where the query that holds it is entered.
	for dialect in DIALECTS {
		let sql = "SELECT (SELECT count(*) FROM (SELECT b FROM t2 WHERE EXISTS (SELECT 1 FROM t2 x \
		           WHERE x.b = t1.a)) d) FROM t1";
		let plan = lower(dialect, sql).unwrap_or_else(|e| panic!("{dialect:?}: {e:?}")).to_string();
		assert_eq!(plan.matches("Let[$__sql_outer_0_0]").count(), 1, "{dialect:?}: {plan}");
		let (held_by, derived) = plan.split_once("Subquery").expect("a derived table");
		assert!(held_by.contains("Let[$__sql_outer_0_0]"), "{dialect:?}: {plan}");
		assert!(!derived.contains("Sequence") && !derived.contains("Let["), "{dialect:?}: {plan}");
		assert!(derived.contains("$__sql_outer_0_0"), "{dialect:?}: {plan}");
	}
}

#[test]
fn a_lateral_item_that_is_an_intersect_or_an_except_binds_the_outer_row_when_it_is_entered() {
	let sql = "SELECT t1.a, d.b FROM t1, LATERAL (SELECT b FROM t2 EXCEPT SELECT b FROM t2 WHERE b = \
	           t1.a) d";
	let plan = lower(Dialect::Postgres, sql).expect("lower").to_string();
	assert_eq!(plan.matches("Let[$__sql_outer_0_0]").count(), 1, "{plan}");
	let (_, second) = plan.rsplit_once("Subquery").expect("a second query");
	assert!(second.contains("$__sql_outer_0_0") && !second.contains("$parent"), "{plan}");
}

#[test]
fn a_column_read_by_an_intersect_that_a_union_precedes_is_bound_by_the_query_that_holds_the_chain()
{
	// `a UNION ALL b INTERSECT c` is `a UNION ALL (b INTERSECT c)`: the parameter `c` reads is
	// bound where the query that holds the derived table is entered, not by the branch of the
	// union that holds the intersection.
	for dialect in DIALECTS {
		for union in ["UNION", "UNION ALL"] {
			let sql = format!(
				"SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM (SELECT b FROM t2 {union} SELECT b FROM \
				 t2 INTERSECT SELECT b FROM t2 WHERE b = t1.a) d)"
			);
			let plan = lower(dialect, &sql)
				.unwrap_or_else(|e| panic!("{dialect:?}: {sql}: {e:?}"))
				.to_string();
			assert_eq!(plan.matches("Let[").count(), 1, "{dialect:?}: {sql}: {plan}");
			assert_eq!(plan.matches("Sequence").count(), 1, "{dialect:?}: {sql}: {plan}");
			let (bound, rest) = plan.split_once("Let[$__sql_outer_0_0]").expect("a parameter");
			assert!(rest.contains("$__sql_outer_0_0"), "{dialect:?}: {sql}: {plan}");
			assert!(!bound.contains("Union"), "{dialect:?}: {sql}: {plan}");
			assert!(
				!bound.contains("Intersect") && !bound.contains("Semi"),
				"{dialect:?}: {sql}: {plan}"
			);
		}
	}
}
