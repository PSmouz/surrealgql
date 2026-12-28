//! The plan of `INTERSECT` and `EXCEPT`, and what it refuses.

use surrealdb_expr::expr::logical::{
	JoinKind, LogicalDistinct, LogicalExpr, LogicalFields, LogicalJoin, LogicalLiteral, LogicalOp,
	LogicalProject, LogicalValues, WindowFunction,
};
use surrealdb_types::ToSql;

use crate::catalog::EmptyCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::{binder, lower_bound_select};

fn pg_lower(sql: &str) -> Result<LogicalOp, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let policy = DialectPolicy::postgres();
	let bound = binder::pgsql::bind_select(select, &EmptyCatalog, &policy, None).expect("bind");
	lower_bound_select(&bound, &policy)
}

fn my_lower(sql: &str) -> Result<LogicalOp, PlanError> {
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let policy = DialectPolicy::mysql();
	let bound = binder::mysql::bind_select(select, &EmptyCatalog, &policy, None).expect("bind");
	lower_bound_select(&bound, &policy)
}

/// The join an `INTERSECT` or an `EXCEPT` of `sql` is answered by, under the `Distinct` that
/// answers each row once.
fn join_of(plan: LogicalOp) -> LogicalJoin {
	let LogicalOp::Distinct(distinct) = plan else {
		panic!("expected Distinct, got {plan:?}");
	};
	let LogicalOp::Join(join) = *distinct.input else {
		panic!("expected Join, got {:?}", distinct.input);
	};
	join
}

fn refusal(result: Result<LogicalOp, PlanError>) -> String {
	match result {
		Err(PlanError::UnsupportedExpression(message)) => message,
		other => panic!("expected a refusal, got {other:?}"),
	}
}

#[test]
fn a_set_operation_is_a_join_of_two_subqueries() {
	for (sql, kind) in [
		("SELECT a FROM t INTERSECT SELECT b FROM u", JoinKind::Semi),
		("SELECT a FROM t EXCEPT SELECT b FROM u", JoinKind::Anti),
	] {
		for plan in [pg_lower(sql), my_lower(sql)] {
			let join = join_of(plan.expect("lower"));
			assert_eq!(join.kind, kind, "{sql}");
			assert!(join.filter.is_none(), "{sql}");
			assert!(
				join.inputs.iter().all(|input| matches!(input, LogicalOp::Subquery(_))),
				"{sql}: {:?}",
				join.inputs
			);
		}
	}
}

#[test]
fn a_column_is_the_key_and_reads_an_absent_field_as_null() {
	let join = join_of(pg_lower("SELECT a FROM t INTERSECT SELECT b FROM u").expect("lower"));
	let [(left, right)] = join.on.as_slice() else {
		panic!("expected one key, got {:?}", join.on);
	};
	assert_eq!(left.to_sql(), "a ?? NULL");
	assert!(right.to_sql().ends_with(".a ?? NULL"), "{}", right.to_sql());
}

#[test]
fn the_columns_of_a_query_are_one_array_key() {
	let join =
		join_of(pg_lower("SELECT a, b, c FROM t EXCEPT SELECT x, y, z FROM u").expect("lower"));
	let [(left, right)] = join.on.as_slice() else {
		panic!("expected one key, got {:?}", join.on);
	};
	for key in [left, right] {
		let LogicalExpr::Array(columns) = key else {
			panic!("expected an array key, got {key:?}");
		};
		assert_eq!(columns.len(), 3);
	}
	// The second query is read under the names of the first.
	assert!(right.to_sql().contains(".b ?? NULL") && right.to_sql().contains(".c ?? NULL"));
}

/// The join an `INTERSECT ALL` or an `EXCEPT ALL` of `sql` is answered by, under the projection
/// that omits the column numbering the copies of a row.
fn all_join_of(plan: LogicalOp) -> (LogicalJoin, Vec<LogicalExpr>) {
	let LogicalOp::Project(project) = plan else {
		panic!("expected Project, got {plan:?}");
	};
	let LogicalOp::Join(join) = *project.input else {
		panic!("expected Join, got {:?}", project.input);
	};
	(join, project.omit)
}

#[test]
fn an_all_form_numbers_the_copies_of_a_row_and_joins_on_the_number_too() {
	for (sql, kind) in [
		("SELECT a, b FROM t INTERSECT ALL SELECT a, b FROM u", JoinKind::Semi),
		("SELECT a, b FROM t EXCEPT ALL SELECT a, b FROM u", JoinKind::Anti),
	] {
		for plan in [pg_lower(sql), my_lower(sql)] {
			let (join, omit) = all_join_of(plan.expect("lower"));
			assert_eq!(join.kind, kind, "{sql}");
			assert_eq!(omit, [LogicalExpr::Field("__sql_copy".into())], "{sql}");
			// Both queries are numbered per distinct row, so that a row's copies line up.
			for input in join.inputs.iter() {
				let LogicalOp::Subquery(subquery) = input else {
					panic!("expected a Subquery, got {input:?}");
				};
				let LogicalOp::Window(window) = &*subquery.input else {
					panic!("expected a Window, got {:?}", subquery.input);
				};
				assert_eq!(window.partition.len(), 2, "{sql}");
				assert!(window.order.is_empty(), "{sql}");
				let [call] = window.calls.as_slice() else {
					panic!("expected one call, got {:?}", window.calls);
				};
				assert_eq!(call.function, WindowFunction::RowNumber, "{sql}");
				assert_eq!(call.output.as_str(), "__sql_copy", "{sql}");
			}
			// The key is the columns and the copy number.
			let [(left, right)] = join.on.as_slice() else {
				panic!("expected one key, got {:?}", join.on);
			};
			for (key, copy) in [(left, "__sql_copy"), (right, ".__sql_copy")] {
				let LogicalExpr::Array(columns) = key else {
					panic!("expected an array key, got {key:?}");
				};
				assert_eq!(columns.len(), 3, "{sql}");
				assert!(columns[2].to_sql().ends_with(copy), "{sql}: {}", columns[2].to_sql());
			}
		}
	}
}

#[test]
fn the_column_numbering_the_copies_does_not_take_the_name_of_a_selected_column() {
	let sql = "SELECT a AS __sql_copy FROM t INTERSECT ALL SELECT a FROM u";
	for plan in [pg_lower(sql), my_lower(sql)] {
		let (_, omit) = all_join_of(plan.expect("lower"));
		assert_eq!(omit, [LogicalExpr::Field("__sql_copy_".into())]);
	}
}

#[test]
fn an_all_form_refuses_what_the_distinct_form_refuses() {
	for sql in [
		"SELECT * FROM t INTERSECT ALL SELECT a FROM u",
		"SELECT a FROM t EXCEPT ALL SELECT * FROM u",
		"SELECT (SELECT a FROM t EXCEPT ALL SELECT a FROM u)",
	] {
		for result in [pg_lower(sql), my_lower(sql)] {
			assert!(matches!(result, Err(PlanError::UnsupportedExpression(_))), "{sql}");
		}
	}
}

#[test]
fn a_wildcard_in_either_query_is_refused() {
	for sql in [
		"SELECT * FROM t INTERSECT SELECT a FROM u",
		"SELECT a FROM t EXCEPT SELECT * FROM u",
		"SELECT t.* FROM t EXCEPT SELECT a FROM u",
	] {
		for result in [pg_lower(sql), my_lower(sql)] {
			assert!(refusal(result).contains("with * in either query"), "{sql}");
		}
	}
}

#[test]
fn a_column_without_a_name_in_a_derived_table() {
	// PostgreSQL names the column `?column?`, which the derived table holds it under.
	for sql in [
		"SELECT * FROM (SELECT 'x' FROM t EXCEPT SELECT 'y' FROM u) s",
		"SELECT * FROM (SELECT 'x' FROM t EXCEPT ALL SELECT 'y' FROM u) s",
		"SELECT * FROM (SELECT a + 1 FROM t EXCEPT SELECT b + 1 FROM u) s",
	] {
		assert!(pg_lower(sql).is_ok(), "{sql}");
	}
	// MySQL names an expression by the text it was written as, which a literal shares with no
	// column of the other query.
	let sql = "SELECT * FROM (SELECT 'x' FROM t EXCEPT SELECT 'y' FROM u) s";
	assert!(refusal(my_lower(sql)).contains("needs a name for every column"), "{sql}");
	let sql = "SELECT * FROM (SELECT a + 1 FROM t EXCEPT SELECT b + 1 FROM u) s";
	assert!(my_lower(sql).is_ok(), "{sql}");
	// An alias names it.
	let sql = "SELECT s.x FROM (SELECT a + 1 AS x FROM t EXCEPT SELECT b + 1 FROM u) s";
	assert!(pg_lower(sql).is_ok());
	assert!(my_lower(sql).is_ok());
}

#[test]
fn two_columns_of_one_name_in_a_derived_table() {
	// PostgreSQL holds each under a field of its own, and a reference to the name is ambiguous.
	let sql = "SELECT * FROM (SELECT a AS x, b AS x FROM t INTERSECT SELECT c, d FROM u) s";
	assert!(pg_lower(sql).is_ok(), "{sql}");
	let sql = "SELECT s.x FROM (SELECT a AS x, b AS x FROM t INTERSECT SELECT c, d FROM u) s";
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let error = binder::pgsql::bind_select(select, &EmptyCatalog, &DialectPolicy::postgres(), None)
		.unwrap_err();
	assert_eq!(error, PlanError::AmbiguousColumn("x".into()));
	// MySQL refuses the derived table before its set operation is planned.
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let error = binder::mysql::bind_select(select, &EmptyCatalog, &DialectPolicy::mysql(), None)
		.unwrap_err();
	assert_eq!(error, PlanError::DuplicateColumn("x".into()));
}

#[test]
fn a_subquery_that_answers_a_single_value_is_refused() {
	for sql in [
		"SELECT a FROM t WHERE a IN (SELECT a FROM t INTERSECT SELECT a FROM u)",
		"SELECT a FROM t WHERE EXISTS (SELECT a FROM t EXCEPT SELECT a FROM u)",
		"SELECT (SELECT a FROM t EXCEPT SELECT a FROM u)",
	] {
		for result in [pg_lower(sql), my_lower(sql)] {
			assert!(
				refusal(result).ends_with("in a subquery that answers a single value"),
				"{sql}"
			);
		}
	}
}

#[test]
fn a_subquery_in_the_from_clause_is_a_set_operation_of_rows() {
	let sql = "SELECT s.a FROM (SELECT a FROM t INTERSECT SELECT a FROM u) s";
	assert!(pg_lower(sql).is_ok());
	assert!(my_lower(sql).is_ok());
}

#[test]
fn rows_are_objects_when_the_query_projects_fields_and_not_when_it_projects_a_value() {
	let values = || {
		Box::new(LogicalOp::Values(LogicalValues {
			expr: LogicalExpr::Array(Vec::new()),
			for_update: false,
			written: false,
		}))
	};
	let project = |fields| {
		LogicalOp::Project(LogicalProject {
			input: values(),
			fields,
			omit: Vec::new(),
		})
	};
	let distinct = |op| {
		LogicalOp::Distinct(LogicalDistinct {
			input: Box::new(op),
		})
	};
	assert!(super::answers_objects(&project(LogicalFields::all())));
	assert!(super::answers_objects(&distinct(project(LogicalFields::all()))));
	let value = LogicalFields::Value {
		expr: LogicalExpr::Literal(LogicalLiteral::Null),
		alias: None,
	};
	assert!(!super::answers_objects(&project(value.clone())));
	assert!(!super::answers_objects(&distinct(project(value))));
	assert!(!super::answers_objects(&values()));
}

#[test]
fn rows_are_objects_through_the_operators_that_keep_the_rows_of_a_query() {
	for sql in [
		"SELECT a FROM t INTERSECT SELECT a FROM u INTERSECT SELECT a FROM u",
		"SELECT a FROM t EXCEPT SELECT a FROM u EXCEPT SELECT a FROM u",
		"SELECT a FROM t INTERSECT SELECT a FROM u INTERSECT SELECT a FROM u INTERSECT SELECT a FROM t",
		"SELECT a FROM t EXCEPT SELECT a FROM u EXCEPT SELECT a FROM u EXCEPT SELECT a FROM t",
		"SELECT a FROM t INTERSECT ALL SELECT a FROM u INTERSECT ALL SELECT a FROM u",
		"SELECT a FROM t EXCEPT ALL SELECT a FROM u EXCEPT ALL SELECT a FROM u",
		"(SELECT a FROM t LIMIT 1) INTERSECT (SELECT a FROM u)",
		"(SELECT a FROM t ORDER BY a) EXCEPT ALL (SELECT a FROM u)",
		"((SELECT a FROM t) INTERSECT (SELECT a FROM u)) INTERSECT (SELECT a FROM u)",
		"((SELECT a FROM t) EXCEPT ALL (SELECT a FROM u)) EXCEPT ALL (SELECT a FROM u)",
		"((SELECT a FROM t) UNION ALL (SELECT a FROM u)) EXCEPT (SELECT a FROM u)",
		"((SELECT a FROM t) UNION (SELECT a FROM u)) INTERSECT ALL (SELECT a FROM u)",
	] {
		assert!(pg_lower(sql).is_ok(), "{sql}");
		assert!(my_lower(sql).is_ok(), "{sql}");
	}
}
