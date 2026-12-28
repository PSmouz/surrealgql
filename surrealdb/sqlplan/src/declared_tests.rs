//! Name resolution against tables whose columns the catalog declares.
//!
//! `emp(id, dept, name)` and `dept(id, label)` declare all their columns. `loose` is not described,
//! as a schemaless table is not, and `open` is described without being closed.

use crate::catalog::{BinderCatalog, ColumnInfo, MemoryCatalog, TableSchema};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundExpr, BoundSelect, BoundTarget};

fn columns(names: &[&str]) -> Vec<ColumnInfo> {
	names.iter().enumerate().map(|(i, name)| ColumnInfo::new(*name, i)).collect()
}

fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.add_table(TableSchema::new("emp", columns(&["id", "dept", "name"])).as_closed());
	catalog.add_table(TableSchema::new("dept", columns(&["id", "label"])).as_closed());
	catalog.define_table(None, "open", &["id", "a"]);
	catalog
}

fn pg(sql: &str) -> Result<BoundSelect, PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::pgsql::bind_select(select, &catalog(), &DialectPolicy::postgres(), None)
}

fn my(sql: &str) -> Result<BoundSelect, PlanError> {
	let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
	let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	crate::binder::mysql::bind_select(select, &catalog(), &DialectPolicy::mysql(), None)
}

/// Both dialects bind `sql` to the same result, which is returned as PostgreSQL words it. A column
/// PostgreSQL does not find MySQL reports as the reference that names it
/// ([`PlanError::UnknownColumn`]).
fn both(sql: &str) -> Result<(), PlanError> {
	let pg = pg(sql).map(|_| ());
	let my = my(sql).map(|_| ());
	let same = match (&pg, &my) {
		(
			Err(PlanError::UndefinedColumn(name)),
			Err(PlanError::UnknownColumn {
				column,
				..
			}),
		) => column == name || column.ends_with(&format!(".{name}")),
		_ => pg == my,
	};
	assert!(same, "{sql}: {pg:?} and {my:?}");
	pg
}

fn undefined(name: &str) -> Result<(), PlanError> {
	Err(PlanError::UndefinedColumn(name.to_string()))
}

fn column_of(target: &BoundTarget) -> (usize, &str, usize) {
	let BoundExpr::Column(col) = &target.expr else {
		panic!("expected a column, got {:?}", target.expr);
	};
	(col.relation_index, col.column.as_str(), col.correlation_depth)
}

/// MySQL's refusal of the column written `written`, named in `clause`.
fn unknown(written: &str, clause: &'static str) -> Result<(), PlanError> {
	Err(PlanError::UnknownColumn {
		column: written.to_string(),
		clause: Some(clause),
	})
}

/// Each dialect refuses a name a closed table lacks in its own words: PostgreSQL names the column,
/// MySQL the reference as written and the clause that holds it.
#[test]
fn a_name_a_closed_table_lacks_is_an_error() {
	for (sql, column, written, clause) in [
		("SELECT nosuch FROM emp", "nosuch", "nosuch", "field list"),
		("SELECT emp.nosuch FROM emp", "nosuch", "emp.nosuch", "field list"),
		("SELECT e.nosuch FROM emp e", "nosuch", "e.nosuch", "field list"),
		("SELECT name FROM emp WHERE nosuch = 1", "nosuch", "nosuch", "where clause"),
		("SELECT name FROM emp ORDER BY nosuch", "nosuch", "nosuch", "order clause"),
		("SELECT count(nosuch) FROM emp", "nosuch", "nosuch", "field list"),
		("SELECT name FROM emp GROUP BY nosuch", "nosuch", "nosuch", "group statement"),
		(
			"SELECT name FROM emp GROUP BY name HAVING max(nosuch) > 1",
			"nosuch",
			"nosuch",
			"having clause",
		),
		(
			"SELECT emp.name FROM emp JOIN dept ON dept.nosuch = emp.dept",
			"nosuch",
			"dept.nosuch",
			"on clause",
		),
		// The innermost query that names the column names the clause.
		(
			"SELECT name FROM emp WHERE dept IN (SELECT nosuch FROM dept)",
			"nosuch",
			"nosuch",
			"field list",
		),
	] {
		assert_eq!(pg(sql).map(|_| ()), undefined(column), "{sql}");
		assert_eq!(my(sql).map(|_| ()), unknown(written, clause), "{sql}");
	}
	// A position past the select list is a column MySQL does not find.
	assert_eq!(my("SELECT name FROM emp ORDER BY 9").map(|_| ()), unknown("9", "order clause"));
	assert_eq!(my("SELECT name FROM emp GROUP BY 9").map(|_| ()), unknown("9", "group statement"));
	assert_eq!(
		my("SELECT nope.name FROM emp").map(|_| ()),
		Err(PlanError::MissingFromClauseEntry("nope".to_owned()))
	);
}

#[test]
fn a_qualifier_does_not_hide_a_missing_column() {
	assert_eq!(pg("SELECT public.emp.nosuch FROM public.emp").map(|_| ()), undefined("nosuch"));
	assert_eq!(
		my("SELECT public.emp.nosuch FROM public.emp").map(|_| ()),
		unknown("public.emp.nosuch", "field list")
	);
	assert_eq!(both("SELECT emp.name FROM public.emp"), Ok(()));
}

#[test]
fn the_declared_columns_bind() {
	assert_eq!(both("SELECT id, dept, name FROM emp WHERE dept = 1 ORDER BY name"), Ok(()));
	assert_eq!(both("SELECT e.id, e.name FROM emp e"), Ok(()));
	assert_eq!(both("SELECT count(*) FROM emp"), Ok(()));
}

#[test]
fn a_table_that_does_not_declare_all_its_columns_reads_any_name() {
	assert_eq!(both("SELECT nosuch FROM loose"), Ok(()));
	assert_eq!(both("SELECT loose.nosuch FROM loose"), Ok(()));
	assert_eq!(both("SELECT nosuch FROM open"), Ok(()));
	assert_eq!(both("SELECT open.nosuch FROM open"), Ok(()));
}

#[test]
fn a_dialect_compares_a_column_as_it_names_identifiers() {
	assert_eq!(my("SELECT NAME FROM emp").map(|_| ()), Ok(()));
	assert_eq!(pg("SELECT \"NAME\" FROM emp").map(|_| ()), undefined("NAME"));
}

#[test]
fn an_output_alias_is_not_a_missing_column() {
	assert_eq!(both("SELECT name AS n, count(*) AS c FROM emp GROUP BY name HAVING c > 1"), Ok(()));
	assert_eq!(both("SELECT dept AS d FROM emp GROUP BY d ORDER BY d"), Ok(()));
}

#[test]
fn a_relation_name_is_not_a_missing_column() {
	assert_eq!(both("SELECT emp FROM emp"), Ok(()));
	assert_eq!(both("SELECT e FROM emp e"), Ok(()));
}

#[test]
fn a_column_a_subquery_table_lacks_belongs_to_the_enclosing_query() {
	for sql in [
		"SELECT name, (SELECT label FROM dept WHERE dept.id = dept) FROM emp",
		"SELECT name FROM emp WHERE EXISTS (SELECT 1 FROM dept WHERE dept.id = emp.dept)",
		"SELECT name FROM emp WHERE dept IN (SELECT id FROM dept WHERE label = name)",
	] {
		assert_eq!(both(sql), Ok(()), "{sql}");
	}

	let bound =
		pg("SELECT name, (SELECT label FROM dept WHERE dept.id = dept) FROM emp").expect("bind");
	let BoundExpr::ScalarSubquery(sub) = &bound.targets[1].expr else {
		panic!("expected a scalar subquery");
	};
	let Some(BoundExpr::Binary {
		right,
		..
	}) = &sub.where_clause
	else {
		panic!("expected a comparison, got {:?}", sub.where_clause);
	};
	let BoundExpr::Column(col) = right.as_ref() else {
		panic!("expected a column, got {right:?}");
	};
	assert_eq!(
		(col.relation_name.as_str(), col.column.as_str(), col.correlation_depth),
		("emp", "dept", 1)
	);
}

#[test]
fn an_alias_hides_the_name_of_its_table() {
	for sql in [
		"SELECT emp.id FROM emp e",
		"SELECT e.id FROM emp e WHERE emp.dept = 1",
		"SELECT e.id FROM emp e ORDER BY emp.name",
		"SELECT e.id FROM emp e JOIN dept d ON emp.dept = d.id",
		"SELECT e.id FROM public.emp e WHERE public.emp.dept = 1",
	] {
		assert_eq!(
			both(sql).map_err(|err| matches!(err, PlanError::MissingFromClauseEntry(_))),
			Err(true),
			"{sql}"
		);
	}
	assert_eq!(
		both("SELECT e.id FROM emp e JOIN dept d ON e.dept = d.id WHERE e.dept = 1"),
		Ok(())
	);
}

#[test]
fn a_table_name_an_alias_frees_names_the_other_relation_that_has_it() {
	let bound = pg("SELECT emp.name, e.name FROM emp e JOIN emp ON emp.id = e.dept").expect("bind");
	assert_eq!(column_of(&bound.targets[0]), (1, "name", 0));
	assert_eq!(column_of(&bound.targets[1]), (0, "name", 0));
}

/// The depth at which each column `expr` reads is bound, in the order the columns appear in a
/// comparison tree of `AND`s.
fn comparison_columns(expr: &BoundExpr, out: &mut Vec<(usize, String, usize)>) {
	if let BoundExpr::Binary {
		left,
		right,
		..
	} = expr
	{
		comparison_columns(left, out);
		comparison_columns(right, out);
	} else if let BoundExpr::Column(col) = expr {
		out.push((col.relation_index, col.column.clone(), col.correlation_depth));
	}
}

#[test]
fn a_subquery_alias_leaves_the_table_name_to_the_enclosing_query() {
	let bound = pg("SELECT name FROM emp WHERE EXISTS \
		(SELECT 1 FROM emp e2 WHERE emp.name = 'x' AND e2.id = emp.id)")
	.expect("bind");
	let Some(BoundExpr::Exists(sub)) = &bound.where_clause else {
		panic!("expected EXISTS, got {:?}", bound.where_clause);
	};
	let mut columns = Vec::new();
	comparison_columns(sub.where_clause.as_ref().expect("a WHERE clause"), &mut columns);
	assert_eq!(
		columns,
		[(0, "name".to_string(), 1), (0, "id".to_string(), 0), (0, "id".to_string(), 1)]
	);

	let bound =
		pg("SELECT (SELECT count(*) FROM emp e2 WHERE e2.name = emp.name) FROM emp").expect("bind");
	let BoundExpr::ScalarSubquery(sub) = &bound.targets[0].expr else {
		panic!("expected a scalar subquery");
	};
	let mut columns = Vec::new();
	comparison_columns(sub.where_clause.as_ref().expect("a WHERE clause"), &mut columns);
	assert_eq!(columns, [(0, "name".to_string(), 0), (0, "name".to_string(), 1)]);
}

#[test]
fn a_column_that_no_query_has_is_an_error_whatever_the_nesting() {
	assert_eq!(both("SELECT (SELECT nosuch FROM dept) FROM emp"), undefined("nosuch"));
	assert_eq!(
		both("SELECT name FROM emp WHERE EXISTS (SELECT 1 FROM dept WHERE label = nosuch)"),
		undefined("nosuch")
	);
}

#[test]
fn a_column_a_closed_table_lacks_may_belong_to_an_open_enclosing_query() {
	assert_eq!(both("SELECT (SELECT label FROM dept WHERE id = other) FROM loose"), Ok(()));
	let bound = pg("SELECT (SELECT label FROM dept WHERE id = other) FROM loose").expect("bind");
	let BoundExpr::ScalarSubquery(sub) = &bound.targets[0].expr else {
		panic!("expected a scalar subquery");
	};
	let Some(BoundExpr::Binary {
		right,
		..
	}) = &sub.where_clause
	else {
		panic!("expected a comparison");
	};
	let BoundExpr::Column(col) = right.as_ref() else {
		panic!("expected a column");
	};
	assert_eq!(col.correlation_depth, 1);
}

#[test]
fn a_join_reads_each_name_from_the_table_that_declares_it() {
	let bound = pg("SELECT dept, label FROM emp JOIN dept ON dept = dept.id").expect("bind");
	assert_eq!(column_of(&bound.targets[0]), (0, "dept", 0));
	assert_eq!(column_of(&bound.targets[1]), (1, "label", 0));

	assert_eq!(both("SELECT nosuch FROM emp JOIN dept ON dept = dept.id"), undefined("nosuch"));
	assert_eq!(
		both("SELECT id FROM emp JOIN dept ON dept = dept.id"),
		Err(PlanError::AmbiguousColumn("id".into()))
	);
}

#[test]
fn a_column_using_merges_is_not_ambiguous() {
	assert_eq!(both("SELECT id FROM emp JOIN dept USING (id)"), Ok(()));
	assert_eq!(
		both("SELECT id FROM emp JOIN dept ON emp.dept = dept.id"),
		Err(PlanError::AmbiguousColumn("id".into()))
	);
}

#[test]
fn a_mysql_using_column_merges_whatever_its_case() {
	assert_eq!(my("SELECT ID FROM emp JOIN dept USING (Id)").map(|_| ()), Ok(()));
	assert_eq!(my("SELECT id FROM emp RIGHT JOIN dept USING (ID)").map(|_| ()), Ok(()));
	assert_eq!(my("SELECT Id FROM emp LEFT JOIN dept USING (id)").map(|_| ()), Ok(()));
}

#[test]
fn a_name_no_declaring_table_has_belongs_to_the_one_that_does_not() {
	let bound = pg("SELECT extra FROM emp JOIN loose ON emp.id = loose.id").expect("bind");
	assert_eq!(column_of(&bound.targets[0]), (1, "extra", 0));
	let bound = pg("SELECT extra FROM loose JOIN emp ON emp.id = loose.id").expect("bind");
	assert_eq!(column_of(&bound.targets[0]), (0, "extra", 0));
	assert_eq!(
		both("SELECT emp.nosuch FROM emp JOIN loose ON emp.id = loose.id"),
		undefined("nosuch")
	);
}

#[test]
fn star_is_the_declared_columns() {
	for bound in [pg("SELECT * FROM emp"), my("SELECT * FROM emp")] {
		let bound = bound.expect("bind");
		let names: Vec<_> = bound.targets.iter().map(|t| column_of(t).1).collect();
		assert_eq!(names, ["id", "dept", "name"]);
		for target in &bound.targets {
			assert!(!target.is_wildcard && target.table_wildcard.is_none());
			assert!(!target.is_unlisted_wildcard());
			assert_eq!(target.alias, None);
		}
		assert!(!bound.targets.iter().any(BoundTarget::is_unlisted_wildcard));
	}

	let bound = my("SELECT e.* FROM emp e").expect("bind");
	let names: Vec<_> = bound.targets.iter().map(|t| column_of(t).1).collect();
	assert_eq!(names, ["id", "dept", "name"]);
	assert!(bound.targets.iter().all(|t| t.table_wildcard.is_none()));
}

#[test]
fn star_stays_one_wildcard_where_a_table_does_not_declare_its_columns() {
	let bound = pg("SELECT * FROM loose").expect("bind");
	assert_eq!(bound.targets.len(), 1);
	assert!(bound.targets[0].is_unlisted_wildcard());
	let bound = pg("SELECT * FROM emp JOIN loose ON emp.id = loose.id").expect("bind");
	assert_eq!(bound.targets.len(), 1);
	assert!(bound.targets[0].is_unlisted_wildcard());
}

#[test]
fn star_over_a_join_of_declared_tables_is_the_columns_of_each_in_order() {
	for bound in [
		pg("SELECT * FROM emp JOIN dept ON dept = dept.id"),
		my("SELECT * FROM emp JOIN dept ON dept = dept.id"),
	] {
		let bound = bound.expect("bind");
		let columns: Vec<_> =
			bound.targets.iter().map(|t| (column_of(t).0, column_of(t).1)).collect();
		assert_eq!(columns, [(0, "id"), (0, "dept"), (0, "name"), (1, "id"), (1, "label")]);
		assert!(!bound.targets.iter().any(BoundTarget::is_unlisted_wildcard));
	}
}

/// The `(relation, column)` of each target of `bound`.
fn star_columns(bound: Result<BoundSelect, PlanError>) -> Vec<(usize, String)> {
	let bound = bound.expect("bind");
	assert!(!bound.targets.iter().any(BoundTarget::is_unlisted_wildcard));
	bound.targets.iter().map(|t| (column_of(t).0, column_of(t).1.to_owned())).collect()
}

fn named(columns: &[(usize, &str)]) -> Vec<(usize, String)> {
	columns.iter().map(|(relation, column)| (*relation, (*column).to_owned())).collect()
}

#[test]
fn star_over_a_join_that_merges_columns_lists_each_once_ahead_of_the_rest() {
	// `emp` is relation 0 and `dept` relation 1, except under a RIGHT JOIN, which binds `dept`
	// first: there `dept` is relation 0.
	let merged_left = named(&[(0, "id"), (0, "dept"), (0, "name"), (1, "label")]);
	for sql in
		["SELECT * FROM emp JOIN dept USING (id)", "SELECT * FROM emp LEFT JOIN dept USING (id)"]
	{
		assert_eq!(star_columns(pg(sql)), merged_left, "{sql}");
		assert_eq!(star_columns(my(sql)), merged_left, "{sql}");
	}
	// The merged column of a RIGHT JOIN is the right table's. PostgreSQL then lists the rest of the
	// left table before the rest of the right one, and MySQL the other way round.
	let sql = "SELECT * FROM emp RIGHT JOIN dept USING (id)";
	assert_eq!(
		star_columns(pg(sql)),
		named(&[(0, "id"), (1, "dept"), (1, "name"), (0, "label")]),
		"{sql}"
	);
	assert_eq!(
		star_columns(my(sql)),
		named(&[(0, "id"), (0, "label"), (1, "dept"), (1, "name")]),
		"{sql}"
	);
	// A RIGHT JOIN with a condition lists the tables in the order of the statement.
	let sql = "SELECT * FROM emp RIGHT JOIN dept ON emp.id = dept.id";
	let written = named(&[(1, "id"), (1, "dept"), (1, "name"), (0, "id"), (0, "label")]);
	assert_eq!(star_columns(pg(sql)), written, "{sql}");
	assert_eq!(star_columns(my(sql)), written, "{sql}");
	// PostgreSQL lists the merged columns as USING lists them, and MySQL as the left table does.
	let two = "SELECT * FROM emp a JOIN emp b USING (name, id)";
	assert_eq!(
		star_columns(pg(two)),
		named(&[(0, "name"), (0, "id"), (0, "dept"), (1, "dept")]),
		"{two}"
	);
	assert_eq!(
		star_columns(my(two)),
		named(&[(0, "id"), (0, "name"), (0, "dept"), (1, "dept")]),
		"{two}"
	);
	// A column the join names that a side lacks is undefined.
	assert_eq!(both("SELECT * FROM emp JOIN dept USING (nosuch)"), undefined("nosuch"));
	// A column that two relations of one side hold is ambiguous once a later join names it.
	assert_eq!(
		both("SELECT * FROM emp a JOIN emp b USING (name) JOIN dept USING (dept)"),
		Err(PlanError::AmbiguousColumn("dept".to_owned()))
	);
	// A join over a later join merges by that join's own columns.
	let nested = "SELECT * FROM emp JOIN dept USING (id) JOIN dept d2 USING (id)";
	assert_eq!(
		star_columns(pg(nested)),
		named(&[(0, "id"), (0, "dept"), (0, "name"), (1, "label"), (2, "label")]),
		"{nested}"
	);
}

#[test]
fn a_natural_join_merges_the_columns_both_sides_hold() {
	for sql in ["SELECT * FROM emp NATURAL JOIN dept", "SELECT * FROM emp NATURAL LEFT JOIN dept"] {
		let merged = named(&[(0, "id"), (0, "dept"), (0, "name"), (1, "label")]);
		assert_eq!(star_columns(my(sql)), merged, "{sql}");
		assert_eq!(star_columns(pg(sql)), merged, "{sql}");
	}
	// A NATURAL join over a table whose columns are not known is refused, not a cross join.
	assert!(matches!(
		my("SELECT * FROM emp NATURAL JOIN loose"),
		Err(PlanError::UnsupportedStatement(_) | PlanError::UnsupportedExpression(_))
	));
	assert!(matches!(
		pg("SELECT * FROM emp NATURAL JOIN loose"),
		Err(PlanError::UnsupportedStatement(_) | PlanError::UnsupportedExpression(_))
	));
}

#[test]
fn a_derived_table_whose_columns_share_a_name_is_refused_by_mysql() {
	let repeated = |name: &str| Err(PlanError::DuplicateColumn(name.to_owned()));
	for (sql, name) in [
		("SELECT * FROM (SELECT id, id FROM emp) d", "id"),
		("SELECT * FROM (SELECT id, ID FROM emp) d", "id"),
		("SELECT * FROM (SELECT dept AS a, name AS a FROM emp) d", "a"),
		("SELECT * FROM (SELECT e.id, d.id FROM emp e JOIN dept d ON e.id = d.id) s", "id"),
		("SELECT * FROM (SELECT 1, 1) d", "1"),
		("WITH c AS (SELECT id, id FROM emp) SELECT * FROM c", "id"),
	] {
		assert_eq!(my(sql).map(|_| ()), repeated(name), "{sql}");
	}
	// Names that differ, a wildcard, and a common table expression nothing reads are accepted.
	for sql in [
		"SELECT * FROM (SELECT id, dept FROM emp) d",
		"SELECT * FROM (SELECT id AS a, id AS b FROM emp) d",
		"SELECT * FROM (SELECT * FROM emp) d",
		"WITH c AS (SELECT id, id FROM emp) SELECT 1",
	] {
		assert!(my(sql).is_ok(), "{sql}");
	}
	// PostgreSQL accepts a derived table of repeated names until one is read.
	assert!(pg("SELECT 1 FROM (SELECT id, id FROM emp) d").is_ok());
}

#[test]
fn a_closed_table_is_found_by_its_exact_name_under_any_qualifier() {
	let catalog = catalog();
	for schema in [None, Some("public"), Some("test")] {
		let table = catalog.get_table(schema, "emp").expect("emp");
		assert!(table.closed);
		assert_eq!(table.column_names(), ["id", "dept", "name"]);
	}
	assert!(catalog.get_table(None, "EMP").is_none(), "the names the datastore holds are exact");
	assert!(
		catalog.get_table(None, "OPEN").is_some(),
		"a table that is not closed matches any case"
	);
}

fn write_metadata(sql: &str) -> Result<(), PlanError> {
	let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
	let analysis = crate::descriptor::pgsql::PgWriteAnalysis::new(&stmts[0]).expect("a write");
	analysis.describe(&catalog(), &[]).map(|_| ())
}

#[test]
fn a_write_names_the_columns_the_table_declares() {
	assert_eq!(
		write_metadata("INSERT INTO emp (id, name) VALUES (1, 'x') RETURNING id, name"),
		Ok(())
	);
	assert_eq!(write_metadata("UPDATE emp SET name = 'x' WHERE dept = 1 RETURNING id"), Ok(()));
	assert_eq!(write_metadata("INSERT INTO emp (id, nosuch) VALUES (1, 'x')"), undefined("nosuch"));
	assert_eq!(write_metadata("UPDATE emp SET name = 'x' WHERE nosuch = 1"), undefined("nosuch"));
}

#[test]
fn the_default_keyword_is_not_a_column() {
	for sql in [
		"INSERT INTO emp (id, name) VALUES (DEFAULT, 'x') RETURNING id, name",
		"INSERT INTO emp (id, name) VALUES (1, default)",
		"UPDATE emp SET name = DEFAULT WHERE id = 1",
		"INSERT INTO emp (id, name) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET name = DEFAULT",
	] {
		assert_eq!(write_metadata(sql), Ok(()), "{sql}");
	}
}
