//! Unit and integration tests for PostgreSQL statement parser.

use surrealdb_pgsql::ast::stmt::{
	AlterTableAction, DistinctClause, DropObjectType, JoinCondition, JoinType, NullsOrder,
	OnConflictAction, OrderDirection, Statement, TableConstraint, TableRef, TransactionStmt,
};
use surrealdb_pgsql::printer::ToPgSql;
use surrealdb_pgsql::{parse_statement, parse_statements};

#[test]
fn test_parse_select_comprehensive() {
	let sql = "SELECT id, name AS user_name, age FROM users WHERE age >= 18 GROUP BY id, name HAVING count(*) > 1 ORDER BY age DESC NULLS LAST LIMIT 10 OFFSET 5";
	let stmt = parse_statement(sql).expect("parse select");

	let Statement::Select(select) = stmt else {
		panic!("expected Select statement, got {:?}", stmt);
	};
	assert_eq!(select.targets.len(), 3);
	assert_eq!(select.targets[1].alias.as_deref(), Some("user_name"));
	assert!(select.from.len() == 1);
	assert!(select.where_clause.is_some());
	assert_eq!(select.group_by.len(), 2);
	assert!(select.having.is_some());
	assert_eq!(select.order_by.len(), 1);
	assert_eq!(select.order_by[0].direction, Some(OrderDirection::Desc));
	assert_eq!(select.order_by[0].nulls, Some(NullsOrder::Last));
	assert!(select.limit.is_some());
	assert!(select.offset.is_some());
}

#[test]
fn test_parse_select_distinct_on() {
	let sql = "SELECT DISTINCT ON (dept) dept, salary FROM emp";
	let stmt = parse_statement(sql).expect("parse distinct on");

	let Statement::Select(select) = stmt else {
		panic!("expected Select statement, got {:?}", stmt);
	};
	let Some(DistinctClause::On(exprs)) = select.distinct else {
		panic!("expected Distinct ON, got {:?}", select.distinct);
	};
	assert_eq!(exprs.len(), 1);
}

#[test]
fn test_parse_select_joins() {
	let sql = "SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.id LEFT JOIN t3 USING (dept_id)";
	let stmt = parse_statement(sql).expect("parse joins");

	let Statement::Select(select) = stmt else {
		panic!("expected Select statement, got {:?}", stmt);
	};
	assert_eq!(select.from.len(), 1);
	let TableRef::Join {
		join_type: JoinType::Left,
		condition: Some(JoinCondition::Using(cols)),
		left,
		..
	} = &select.from[0]
	else {
		panic!("expected left join, got {:?}", select.from[0]);
	};
	assert_eq!(cols, &vec!["dept_id"]);
	assert!(matches!(
		**left,
		TableRef::Join {
			join_type: JoinType::Inner,
			..
		}
	));
}

#[test]
fn test_parse_select_subquery() {
	let sql = "SELECT * FROM (SELECT id FROM users) AS u";
	let stmt = parse_statement(sql).expect("parse subquery");

	let Statement::Select(select) = stmt else {
		panic!("expected Select statement, got {:?}", stmt);
	};
	assert_eq!(select.from.len(), 1);
	let TableRef::Subquery {
		alias,
		..
	} = &select.from[0]
	else {
		panic!("expected Subquery in from, got {:?}", select.from[0]);
	};
	assert_eq!(alias.name, "u");
}

#[test]
fn test_parse_select_values_in_from() {
	let sql = "SELECT n FROM (VALUES (1, 'a'), (2, 'b')) AS v(n, l)";
	let stmt = parse_statement(sql).expect("parse VALUES in FROM");

	let Statement::Select(select) = stmt else {
		panic!("expected Select statement, got {:?}", stmt);
	};
	let TableRef::Subquery {
		query,
		alias,
		..
	} = &select.from[0]
	else {
		panic!("expected Subquery in from, got {:?}", select.from[0]);
	};
	assert_eq!(alias.name, "v");
	assert_eq!(alias.columns, vec!["n".to_string(), "l".to_string()]);
	assert!(query.set_op.is_some());
}

#[test]
fn test_values_rows_must_have_the_same_number_of_columns() {
	for sql in [
		"SELECT * FROM (VALUES (1), (2, 3)) AS v",
		"SELECT * FROM (VALUES (1, 2), (3)) AS v",
		"SELECT * FROM (VALUES ()) AS v",
		"SELECT * FROM (VALUES (1), ()) AS v",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn test_parse_select_union() {
	let sql = "SELECT 1 UNION ALL SELECT 2";
	let stmt = parse_statement(sql).expect("parse union");

	let Statement::Select(select) = stmt else {
		panic!("expected Select statement, got {:?}", stmt);
	};
	assert!(select.set_op.is_some());
	let op = select.set_op.unwrap();
	assert!(op.all);
}

#[test]
fn test_parse_insert_comprehensive() {
	let sql = "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob') ON CONFLICT (id) DO UPDATE SET name = 'alice_new' RETURNING id, name";
	let stmt = parse_statement(sql).expect("parse insert");

	let Statement::Insert(insert) = stmt else {
		panic!("expected Insert statement, got {:?}", stmt);
	};
	assert_eq!(insert.relation.parts, vec!["users"]);
	assert_eq!(insert.columns, vec!["id", "name"]);
	assert_eq!(insert.values.as_ref().map(|v| v.len()), Some(2));
	assert!(insert.returning.is_some());

	let conflict = insert.on_conflict.expect("expected on conflict");
	assert_eq!(conflict.target, Some(vec!["id".to_string()]));
	let OnConflictAction::DoUpdate(assignments) = conflict.action else {
		panic!("expected DoUpdate, got {:?}", conflict.action);
	};
	assert_eq!(assignments.len(), 1);
	assert_eq!(assignments[0].column, "name");
}

#[test]
fn test_parse_update_comprehensive() {
	let sql = "UPDATE users SET name = 'bob', updated_at = 123 WHERE id = 1 RETURNING *";
	let stmt = parse_statement(sql).expect("parse update");

	let Statement::Update(update) = stmt else {
		panic!("expected Update statement, got {:?}", stmt);
	};
	assert_eq!(update.relation.parts, vec!["users"]);
	assert_eq!(update.assignments.len(), 2);
	assert_eq!(update.assignments[0].column, "name");
	assert_eq!(update.assignments[1].column, "updated_at");
	assert!(update.where_clause.is_some());
	assert!(update.returning.is_some());
}

#[test]
fn test_parse_delete_comprehensive() {
	let sql = "DELETE FROM users USING blacklisted WHERE users.email = blacklisted.email RETURNING users.id";
	let stmt = parse_statement(sql).expect("parse delete");

	let Statement::Delete(delete) = stmt else {
		panic!("expected Delete statement, got {:?}", stmt);
	};
	assert_eq!(delete.relation.parts, vec!["users"]);
	assert!(delete.using.is_some());
	assert!(delete.where_clause.is_some());
	assert!(delete.returning.is_some());
}

#[test]
fn test_parse_update_and_delete_target_alias() {
	for sql in [
		"UPDATE users u SET name = 'bob' FROM cities c WHERE u.city_id = c.id",
		"UPDATE users AS u SET name = 'bob' FROM cities AS c WHERE u.city_id = c.id",
		r#"UPDATE "users" "u" SET name = 'bob'"#,
	] {
		let Statement::Update(update) = parse_statement(sql).expect("parse update") else {
			panic!("expected Update statement for {sql}");
		};
		assert_eq!(update.relation.parts.last().map(String::as_str), Some("users"), "{sql}");
		assert_eq!(update.alias.as_deref(), Some("u"), "{sql}");
		assert_eq!(update.assignments[0].column, "name", "{sql}");
	}
	for sql in [
		"DELETE FROM users u USING cities c WHERE u.city_id = c.id",
		"DELETE FROM users AS u USING cities c WHERE u.city_id = c.id",
		"DELETE FROM users u WHERE u.id = 1",
	] {
		let Statement::Delete(delete) = parse_statement(sql).expect("parse delete") else {
			panic!("expected Delete statement for {sql}");
		};
		assert_eq!(delete.alias.as_deref(), Some("u"), "{sql}");
	}
	// Without an alias, the keyword that follows the table is not taken for one.
	let Statement::Update(update) = parse_statement("UPDATE users SET name = 'bob'").unwrap()
	else {
		panic!("expected Update statement");
	};
	assert_eq!(update.alias, None);
	let Statement::Delete(delete) =
		parse_statement("DELETE FROM users USING cities WHERE true").unwrap()
	else {
		panic!("expected Delete statement");
	};
	assert_eq!(delete.alias, None);
	assert!(delete.using.is_some());
}

#[test]
fn test_parse_create_table_comprehensive() {
	let sql = "CREATE TEMPORARY TABLE IF NOT EXISTS users ( id INT PRIMARY KEY, email VARCHAR(255) NOT NULL UNIQUE, created_at INT DEFAULT 0, org_id INT REFERENCES orgs(id), CONSTRAINT fk_org FOREIGN KEY (org_id) REFERENCES orgs (id) )";
	let stmt = parse_statement(sql).expect("parse create table");

	let Statement::CreateTable(create) = stmt else {
		panic!("expected CreateTable statement, got {:?}", stmt);
	};
	assert!(create.temporary);
	assert!(create.if_not_exists);
	assert_eq!(create.name.parts, vec!["users"]);
	assert_eq!(create.columns.len(), 4);
	assert_eq!(create.constraints.len(), 1);
	let TableConstraint::ForeignKey {
		columns,
		ref_table,
		ref_columns,
		..
	} = &create.constraints[0]
	else {
		panic!("expected ForeignKey table constraint, got {:?}", create.constraints[0]);
	};
	assert_eq!(columns, &vec!["org_id"]);
	assert_eq!(ref_table.parts, vec!["orgs"]);
	assert_eq!(ref_columns, &vec!["id"]);
}

#[test]
fn test_parse_drop_comprehensive() {
	let sql = "DROP TABLE IF EXISTS users, profiles CASCADE";
	let stmt = parse_statement(sql).expect("parse drop");

	let Statement::Drop(drop) = stmt else {
		panic!("expected Drop statement, got {:?}", stmt);
	};
	assert_eq!(drop.object_type, DropObjectType::Table);
	assert!(drop.if_exists);
	assert_eq!(drop.names.len(), 2);
	assert!(drop.cascade);
}

#[test]
fn test_parse_transactions() {
	let begin = parse_statement("BEGIN").expect("parse begin");
	assert!(matches!(begin, Statement::Transaction(TransactionStmt::Begin { .. })));

	let sp = parse_statement("SAVEPOINT sp1").expect("parse savepoint");
	assert!(
		matches!(sp, Statement::Transaction(TransactionStmt::Savepoint { ref name, .. }) if name == "sp1")
	);

	let rollback_to =
		parse_statement("ROLLBACK TO SAVEPOINT sp1").expect("parse rollback to savepoint");
	assert!(
		matches!(rollback_to, Statement::Transaction(TransactionStmt::RollbackToSavepoint { ref name, .. }) if name == "sp1")
	);

	let commit = parse_statement("COMMIT").expect("parse commit");
	assert!(matches!(commit, Statement::Transaction(TransactionStmt::Commit { .. })));
}

#[test]
fn test_parse_misc_statements() {
	let set = parse_statement("SET timezone TO 'UTC'").expect("parse set");
	let Statement::Set(s) = set else {
		panic!("expected Set statement, got {:?}", set);
	};
	assert_eq!(s.name, "timezone");
	assert_eq!(s.value, "'UTC'");

	let show = parse_statement("SHOW client_encoding").expect("parse show");
	let Statement::Show(s) = show else {
		panic!("expected Show statement, got {:?}", show);
	};
	assert_eq!(s.name, "client_encoding");

	let reset = parse_statement("RESET ALL").expect("parse reset");
	let Statement::Reset(s) = reset else {
		panic!("expected Reset statement, got {:?}", reset);
	};
	assert_eq!(s.name, "ALL");

	for (sql, expected_print) in [
		("DISCARD ALL", "DISCARD ALL"),
		("DISCARD PLANS", "DISCARD PLANS"),
		("DISCARD SEQUENCES", "DISCARD SEQUENCES"),
		("DISCARD TEMP", "DISCARD TEMP"),
		("DISCARD TEMPORARY", "DISCARD TEMP"),
	] {
		let parsed = parse_statement(sql).expect("parse discard");
		assert!(matches!(parsed, Statement::Discard(_)), "expected Discard for {sql}");
		assert_eq!(parsed.to_pgsql_string(), expected_print);
	}
	assert!(parse_statement("DISCARD UNKNOWN").is_err());

	let explain = parse_statement("EXPLAIN (ANALYZE, VERBOSE) SELECT 1").expect("parse explain");
	let Statement::Explain(e) = explain else {
		panic!("expected Explain statement, got {:?}", explain);
	};
	let names: Vec<&str> = e.options.iter().map(|o| o.name.as_str()).collect();
	assert_eq!(names, ["analyze", "verbose"]);
	assert!(e.options.iter().all(|o| o.arg.is_none()));
	assert!(matches!(*e.statement, Statement::Select(_)));
}

#[test]
fn test_parse_explain_options_with_arguments() {
	let mut explain = parse_statement(
		"EXPLAIN (VERBOSE, FORMAT JSON, ANALYZE false, BUFFERS 'on', COSTS 0) EXECUTE s2(NULL)",
	)
	.expect("parse explain with option arguments");
	let printed = explain.to_pgsql_string();
	let mut reparsed = parse_statement(&printed).expect("reparse the printed text");
	explain.normalize_spans();
	reparsed.normalize_spans();
	assert_eq!(explain, reparsed, "printed as: {printed}");
	let Statement::Explain(e) = explain else {
		panic!("expected Explain statement, got {:?}", explain);
	};
	let options: Vec<(&str, Option<&str>)> =
		e.options.iter().map(|o| (o.name.as_str(), o.arg.as_deref())).collect();
	assert_eq!(
		options,
		[
			("verbose", None),
			("format", Some("json")),
			("analyze", Some("false")),
			("buffers", Some("on")),
			("costs", Some("0")),
		]
	);
	assert!(matches!(*e.statement, Statement::Execute(_)));
	let booleans: Vec<Option<bool>> = e.options.iter().map(|o| o.boolean()).collect();
	assert_eq!(booleans, [Some(true), None, Some(false), Some(true), Some(false)]);
	assert!(parse_statement("EXPLAIN (FORMAT) SELECT 1").is_ok(), "an option may have no argument");
	assert!(parse_statement("EXPLAIN (FORMAT JSON JSON) SELECT 1").is_err());
	assert!(parse_statement("EXPLAIN (FORMAT +) SELECT 1").is_err());
}

#[test]
fn test_parse_multiple_statements() {
	let sql = "SELECT 1; INSERT INTO t VALUES (2); DELETE FROM t;";
	let stmts = parse_statements(sql).expect("parse statements");
	assert_eq!(stmts.len(), 3);
	assert!(matches!(stmts[0], Statement::Select(_)));
	assert!(matches!(stmts[1], Statement::Insert(_)));
	assert!(matches!(stmts[2], Statement::Delete(_)));
}

#[test]
fn test_parse_insert_on_conflict_do_update_where() {
	let sql = "INSERT INTO t AS a (id, age) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET age = $3 WHERE (\"public\".\"t\".\"id\" = $4 AND 1 = 1) RETURNING id";
	let Statement::Insert(insert) = parse_statement(sql).expect("parse insert") else {
		panic!("expected Insert statement");
	};
	assert_eq!(insert.alias.as_deref(), Some("a"));
	let conflict = insert.on_conflict.as_ref().expect("expected on conflict");
	assert_eq!(conflict.target, Some(vec!["id".to_string()]));
	assert!(conflict.target_where.is_none());
	assert!(matches!(&conflict.action, OnConflictAction::DoUpdate(sets) if sets.len() == 1));
	assert!(conflict.where_clause.is_some());
	assert_eq!(insert.returning.as_ref().map(Vec::len), Some(1));

	for sql in [sql, "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) WHERE id > 0 DO NOTHING"] {
		let mut ast = parse_statement(sql).expect("parse insert");
		ast.normalize_spans();
		let printed = ast.to_pgsql_string();
		let mut reparsed = parse_statement(&printed).expect("reparse insert");
		reparsed.normalize_spans();
		assert_eq!(ast, reparsed, "printed as: {printed}");
	}
}

#[test]
fn test_parse_insert_on_conflict_target_where_and_do_nothing() {
	let sql = "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) WHERE id > 0 DO NOTHING";
	let Statement::Insert(insert) = parse_statement(sql).expect("parse insert") else {
		panic!("expected Insert statement");
	};
	let conflict = insert.on_conflict.expect("expected on conflict");
	assert!(conflict.target_where.is_some());
	assert!(conflict.where_clause.is_none());
	assert!(matches!(conflict.action, OnConflictAction::DoNothing));
}

#[test]
fn test_parse_foreign_key_referential_actions() {
	use surrealdb_pgsql::ast::stmt::{ColumnConstraint, ReferentialAction};

	let stmt = parse_statement(
		"CREATE TABLE posts (author_id INT REFERENCES users(id) ON UPDATE CASCADE ON DELETE SET \
		 NULL, org_id INT, FOREIGN KEY (org_id) REFERENCES orgs(id) ON DELETE RESTRICT ON UPDATE \
		 SET DEFAULT)",
	)
	.expect("parse actions");
	let Statement::CreateTable(create) = stmt else {
		panic!("expected CreateTable");
	};
	let ColumnConstraint::References {
		on_delete,
		..
	} = &create.columns[0].constraints[0]
	else {
		panic!("expected a REFERENCES constraint");
	};
	assert_eq!(*on_delete, ReferentialAction::SetNull);
	let TableConstraint::ForeignKey {
		on_delete,
		..
	} = &create.constraints[0]
	else {
		panic!("expected a foreign key");
	};
	assert_eq!(*on_delete, ReferentialAction::Restrict);

	let stmt = parse_statement(
		"ALTER TABLE \"CompatPost\" ADD CONSTRAINT \"fk\" FOREIGN KEY (\"authorId\") REFERENCES \
		 \"public\".\"CompatUser\"(\"id\") ON DELETE no action ON UPDATE no action",
	)
	.expect("parse drizzle's foreign key");
	let Statement::AlterTable(alter) = stmt else {
		panic!("expected AlterTable");
	};
	let AlterTableAction::AddConstraint(TableConstraint::ForeignKey {
		name,
		on_delete,
		on_update,
		..
	}) = &alter.actions[0]
	else {
		panic!("expected an added foreign key");
	};
	assert_eq!(name.as_deref(), Some("fk"));
	assert_eq!(*on_delete, ReferentialAction::NoAction);
	assert_eq!(*on_update, ReferentialAction::NoAction);

	// A foreign key over several columns keeps its name and both actions, and prints them back.
	let sql = "ALTER TABLE t ADD CONSTRAINT \"fk_2\" FOREIGN KEY (a, b) REFERENCES u (c, d) ON DELETE \
		 CASCADE ON UPDATE SET NULL";
	let stmt = parse_statement(sql).expect("parse a composite foreign key");
	let Statement::AlterTable(alter) = &stmt else {
		panic!("expected AlterTable");
	};
	let AlterTableAction::AddConstraint(TableConstraint::ForeignKey {
		name,
		columns,
		ref_columns,
		on_delete,
		on_update,
		..
	}) = &alter.actions[0]
	else {
		panic!("expected an added foreign key");
	};
	assert_eq!(name.as_deref(), Some("fk_2"));
	assert_eq!(columns, &vec!["a", "b"]);
	assert_eq!(ref_columns, &vec!["c", "d"]);
	assert_eq!(*on_delete, ReferentialAction::Cascade);
	assert_eq!(*on_update, ReferentialAction::SetNull);
	assert_eq!(
		stmt.to_string(),
		"ALTER TABLE t ADD CONSTRAINT fk_2 FOREIGN KEY (a, b) REFERENCES u (c, d) ON DELETE CASCADE ON UPDATE SET NULL"
	);

	// An action prints back, so the statement survives a round trip.
	let sql = "CREATE TABLE t (a INT REFERENCES u(id) ON DELETE CASCADE)";
	let printed = parse_statement(sql).unwrap().to_string();
	assert!(printed.contains("ON DELETE CASCADE"), "{printed}");
	assert_eq!(parse_statement(&printed).unwrap().to_string(), printed);

	assert!(parse_statement("CREATE TABLE t (a INT REFERENCES u(id) ON DELETE").is_err());
	assert!(
		parse_statement("CREATE TABLE t (a INT REFERENCES u(id) ON TRUNCATE CASCADE)").is_err()
	);
	assert!(parse_statement("CREATE TABLE t (a INT REFERENCES u(id) ON DELETE SET)").is_err());
}

#[test]
fn test_parse_lateral_subquery() {
	let stmt =
		parse_statement("SELECT k.a FROM t CROSS JOIN LATERAL (SELECT unnest(t.xs)) AS k(a)")
			.expect("parse LATERAL");
	let Statement::Select(select) = stmt else {
		panic!("expected Select");
	};
	let TableRef::Join {
		right,
		..
	} = &select.from[0]
	else {
		panic!("expected a join");
	};
	assert!(matches!(
		right.as_ref(),
		TableRef::Subquery {
			lateral: true,
			..
		}
	));
	let printed = Statement::Select(select).to_string();
	assert!(printed.contains("LATERAL ("), "{printed}");

	let stmt = parse_statement("SELECT 1 FROM t, LATERAL generate_series(1, 2) AS g")
		.expect("LATERAL function call in FROM");
	let Statement::Select(select) = stmt else {
		panic!("expected Select");
	};
	assert!(matches!(
		&select.from[1],
		TableRef::Function {
			lateral: true,
			..
		}
	));
	assert!(Statement::Select(select).to_string().contains("LATERAL generate_series("));
	assert!(parse_statement("SELECT 1 FROM t, LATERAL (t2 JOIN t3 ON true)").is_err());
}

#[test]
fn test_parse_empty_select_list_and_keyword_aliases() {
	let stmt = parse_statement("SELECT FROM t WHERE true").expect("parse an empty list");
	let Statement::Select(select) = stmt else {
		panic!("expected Select");
	};
	assert!(select.targets.is_empty());
	assert!(parse_statement("SELECT EXISTS (SELECT FROM t)").is_ok());

	let stmt = parse_statement("SELECT a AS to, b AS for, c AS using, d AS with FROM t")
		.expect("parse keyword aliases");
	let Statement::Select(select) = stmt else {
		panic!("expected Select");
	};
	let aliases: Vec<_> = select.targets.iter().map(|t| t.alias.as_deref()).collect();
	assert_eq!(aliases, [Some("to"), Some("for"), Some("using"), Some("with")]);
	// Without `AS`, a reserved keyword is no alias.
	assert!(parse_statement("SELECT a to FROM t").is_err());
}

#[test]
fn create_type_as_enum_parses_its_labels() {
	use surrealdb_pgsql::ast::stmt::Statement;
	let Statement::CreateType(create) =
		parse_statement("CREATE TYPE mood AS ENUM ('sad', 'it''s ok', 'happy')").expect("parse")
	else {
		panic!("expected CreateType");
	};
	assert_eq!(create.name.parts, ["mood"]);
	assert_eq!(create.labels, ["sad", "it's ok", "happy"]);
}

#[test]
fn alter_type_parses_add_value_and_rename_value() {
	use surrealdb_pgsql::ast::stmt::{AlterTypeAction, EnumValuePlacement, Statement};
	let Statement::AlterType(alter) =
		parse_statement("ALTER TYPE mood ADD VALUE IF NOT EXISTS 'meh' BEFORE 'ok'")
			.expect("parse")
	else {
		panic!("expected AlterType");
	};
	assert_eq!(
		alter.action,
		AlterTypeAction::AddValue {
			if_not_exists: true,
			value: "meh".to_owned(),
			placement: Some(EnumValuePlacement::Before("ok".to_owned())),
		}
	);
	let Statement::AlterType(alter) =
		parse_statement("ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'").expect("parse")
	else {
		panic!("expected AlterType");
	};
	assert_eq!(
		alter.action,
		AlterTypeAction::RenameValue {
			from: "ok".to_owned(),
			to: "fine".to_owned()
		}
	);
	assert!(parse_statement("ALTER TYPE mood DROP VALUE 'ok'").is_err());
}

#[test]
fn enum_type_statements_round_trip() {
	for sql in [
		"CREATE TYPE mood AS ENUM ('sad', 'ok')",
		"CREATE TYPE public.mood AS ENUM ('it''s')",
		"ALTER TYPE mood ADD VALUE 'x'",
		"ALTER TYPE mood ADD VALUE IF NOT EXISTS 'x' AFTER 'ok'",
		"ALTER TYPE mood RENAME VALUE 'a' TO 'b'",
		"DROP TYPE IF EXISTS mood",
	] {
		let stmt = parse_statement(sql).expect("parse");
		assert_eq!(stmt.to_pgsql_string(), sql);
	}
}

#[test]
fn test_parse_schema_qualified_operator() {
	for sql in [
		"SELECT a FROM t WHERE a OPERATOR(pg_catalog.~) '^(x)$'",
		"SELECT a OPERATOR(pg_catalog.=) b, a OPERATOR(+) 1 FROM t",
		"SELECT a FROM t WHERE a OPERATOR(pg_catalog.~) '^(x)$' COLLATE pg_catalog.default",
	] {
		parse_statement(sql).unwrap_or_else(|e| panic!("`{sql}` did not parse: {e}"));
	}
	let plain = parse_statement("SELECT a FROM t WHERE a ~ 'x'").expect("plain");
	let qualified =
		parse_statement("SELECT a FROM t WHERE a OPERATOR(pg_catalog.~) 'x'").expect("qualified");
	assert_eq!(plain.to_pgsql_string(), qualified.to_pgsql_string());
	parse_statement("SELECT a operator FROM t").expect("operator as an alias");
	for sql in
		["SELECT a OPERATOR pg_catalog.~ b FROM t", "SELECT a OPERATOR(pg_catalog.) b FROM t"]
	{
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn create_domain_parses_base_type_and_constraints_in_order() {
	use surrealdb_pgsql::ast::stmt::{DomainConstraintKind, Statement};
	let Statement::CreateDomain(create) = parse_statement(
		"CREATE DOMAIN posint AS integer DEFAULT 1 CONSTRAINT positive CHECK (VALUE > 0) NOT NULL",
	)
	.expect("parse") else {
		panic!("expected CreateDomain");
	};
	assert_eq!(create.name.parts, ["posint"]);
	assert_eq!(create.data_type.name.parts, ["integer"]);
	assert_eq!(create.constraints.len(), 3);
	assert!(matches!(create.constraints[0].kind, DomainConstraintKind::Default(_)));
	assert_eq!(create.constraints[0].name, None);
	assert_eq!(create.constraints[1].name.as_deref(), Some("positive"));
	assert!(matches!(create.constraints[1].kind, DomainConstraintKind::Check(_)));
	assert!(matches!(create.constraints[2].kind, DomainConstraintKind::NotNull));
	// `AS` is optional, and NULL names the nullable domain.
	let Statement::CreateDomain(create) =
		parse_statement("CREATE DOMAIN name_text text NULL").expect("parse")
	else {
		panic!("expected CreateDomain");
	};
	assert_eq!(create.constraints.len(), 1);
	assert!(matches!(create.constraints[0].kind, DomainConstraintKind::Null));
}

#[test]
fn create_sequence_parses_the_start_value() {
	use surrealdb_pgsql::ast::stmt::Statement;
	for (sql, if_not_exists, start) in [
		("CREATE SEQUENCE s", false, None),
		("CREATE SEQUENCE IF NOT EXISTS s", true, None),
		("CREATE SEQUENCE s START 5", false, Some(5)),
		("create sequence s start with 7", false, Some(7)),
		("CREATE SEQUENCE IF NOT EXISTS s START WITH -3", true, Some(-3)),
	] {
		let Statement::CreateSequence(create) =
			parse_statement(sql).unwrap_or_else(|e| panic!("failed to parse '{sql}': {e}"))
		else {
			panic!("expected CreateSequence for '{sql}'");
		};
		assert_eq!(create.name.parts, ["s"], "{sql}");
		assert_eq!(create.if_not_exists, if_not_exists, "{sql}");
		assert_eq!(create.start, start, "{sql}");
	}
	let Statement::CreateSequence(create) =
		parse_statement("CREATE SEQUENCE app.counter START 2;").expect("parse")
	else {
		panic!("expected CreateSequence");
	};
	assert_eq!(create.name.parts, ["app", "counter"]);
	assert_eq!(create.to_string(), "CREATE SEQUENCE app.counter START 2");
}

#[test]
fn create_sequence_with_a_malformed_or_repeated_start_is_a_syntax_error() {
	for sql in [
		"CREATE SEQUENCE s START",
		"CREATE SEQUENCE s START (1)",
		"CREATE SEQUENCE s START 'one'",
		"CREATE SEQUENCE s START 1 START 2",
		"CREATE SEQUENCE",
	] {
		assert!(parse_statement(sql).is_err(), "{sql}");
	}
}

#[test]
fn drop_sequence_parses_like_the_other_objects() {
	use surrealdb_pgsql::ast::stmt::{DropObjectType, Statement};
	let Statement::Drop(drop) =
		parse_statement("DROP SEQUENCE IF EXISTS s, app.t CASCADE").expect("parse")
	else {
		panic!("expected Drop");
	};
	assert_eq!(drop.object_type, DropObjectType::Sequence);
	assert!(drop.if_exists && drop.cascade);
	assert_eq!(drop.names.len(), 2);
}

#[test]
fn alter_domain_parses_each_action() {
	use surrealdb_pgsql::ast::stmt::{AlterDomainAction, Statement};
	type ActionCheck = fn(&AlterDomainAction) -> bool;
	let cases: [(&str, ActionCheck); 7] = [
		("ALTER DOMAIN posint SET DEFAULT 2", |a| matches!(a, AlterDomainAction::SetDefault(_))),
		("ALTER DOMAIN posint DROP DEFAULT", |a| matches!(a, AlterDomainAction::DropDefault)),
		("ALTER DOMAIN posint SET NOT NULL", |a| matches!(a, AlterDomainAction::SetNotNull)),
		("ALTER DOMAIN posint DROP NOT NULL", |a| matches!(a, AlterDomainAction::DropNotNull)),
		("ALTER DOMAIN posint ADD CONSTRAINT c CHECK (VALUE < 10)", |a| {
			matches!(
				a,
				AlterDomainAction::AddConstraint {
					name: Some(_),
					..
				}
			)
		}),
		("ALTER DOMAIN posint DROP CONSTRAINT IF EXISTS c CASCADE", |a| {
			matches!(
				a,
				AlterDomainAction::DropConstraint {
					if_exists: true,
					..
				}
			)
		}),
		("ALTER DOMAIN posint VALIDATE CONSTRAINT c", |a| {
			matches!(a, AlterDomainAction::ValidateConstraint { .. })
		}),
	];
	for (sql, check) in cases {
		let Statement::AlterDomain(alter) = parse_statement(sql).expect(sql) else {
			panic!("expected AlterDomain for {sql}");
		};
		assert!(check(&alter.action), "wrong action for {sql}: {:?}", alter.action);
	}
	assert!(parse_statement("ALTER DOMAIN posint RENAME TO other").is_err());
	assert!(parse_statement("ALTER DOMAIN posint OWNER TO me").is_err());
}

#[test]
fn create_composite_type_parses_attributes() {
	use surrealdb_pgsql::ast::stmt::Statement;
	let Statement::CreateCompositeType(create) =
		parse_statement("CREATE TYPE address AS (street text, zip integer)").expect("parse")
	else {
		panic!("expected CreateCompositeType");
	};
	assert_eq!(create.name.parts, ["address"]);
	let names: Vec<&str> = create.attributes.iter().map(|a| a.name.as_str()).collect();
	assert_eq!(names, ["street", "zip"]);
	assert_eq!(create.attributes[1].data_type.name.parts, ["integer"]);
	let Statement::CreateCompositeType(empty) =
		parse_statement("CREATE TYPE nothing AS ()").expect("parse")
	else {
		panic!("expected CreateCompositeType");
	};
	assert!(empty.attributes.is_empty());
}

#[test]
fn drop_domain_and_composite_type_parse() {
	use surrealdb_pgsql::ast::stmt::Statement;
	let Statement::Drop(drop) =
		parse_statement("DROP DOMAIN IF EXISTS posint, other CASCADE").expect("parse")
	else {
		panic!("expected Drop");
	};
	assert_eq!(drop.object_type, DropObjectType::Domain);
	assert!(drop.if_exists);
	assert_eq!(drop.names.len(), 2);
	let Statement::Drop(drop) = parse_statement("DROP TYPE address").expect("parse") else {
		panic!("expected Drop");
	};
	assert_eq!(drop.object_type, DropObjectType::Type);
}

#[test]
fn domain_and_composite_statements_reject_unsupported_forms() {
	for sql in [
		// Two defaults; the second is an error in the analysis, refused here.
		"CREATE DOMAIN d AS int DEFAULT 1 DEFAULT 2",
		// A named DEFAULT is not a domain constraint.
		"CREATE DOMAIN d AS int CONSTRAINT c DEFAULT 1",
		// COLLATE is not supported, so the statement does not end where it should.
		"CREATE DOMAIN d AS text COLLATE \"C\"",
		"CREATE DOMAIN d AS int CHECK VALUE > 0",
		"CREATE DOMAIN d AS int CONSTRAINT c",
		"CREATE TYPE t AS (a int CHECK (a > 0))",
		"CREATE TYPE t AS (a int NOT NULL)",
	] {
		assert!(parse_statement(sql).is_err(), "expected a refusal for {sql}");
	}
}

#[test]
fn domain_and_composite_statements_round_trip() {
	for sql in [
		"CREATE DOMAIN posint AS integer DEFAULT 1 CONSTRAINT positive CHECK (value > 0) NOT NULL",
		"CREATE DOMAIN public.name_text AS text NULL",
		"ALTER DOMAIN posint SET DEFAULT 2",
		"ALTER DOMAIN posint DROP DEFAULT",
		"ALTER DOMAIN posint SET NOT NULL",
		"ALTER DOMAIN posint DROP NOT NULL",
		"ALTER DOMAIN posint ADD CONSTRAINT c CHECK (value < 10)",
		"ALTER DOMAIN posint DROP CONSTRAINT IF EXISTS c",
		"ALTER DOMAIN posint VALIDATE CONSTRAINT c",
		"CREATE TYPE address AS (street text, zip integer)",
		"CREATE TYPE nothing AS ()",
		"DROP DOMAIN IF EXISTS posint",
	] {
		let stmt = parse_statement(sql).expect("parse");
		assert_eq!(stmt.to_pgsql_string(), sql);
	}
}

#[test]
fn test_parse_create_table_with_storage_parameters() {
	let stmt = parse_statement("CREATE TABLE t (a int not null, b char(84)) WITH (fillfactor=100)")
		.expect("storage parameters after the column list");
	let Statement::CreateTable(create) = stmt else {
		panic!("expected CREATE TABLE");
	};
	assert_eq!(create.columns.len(), 2);
	assert!(parse_statement("CREATE TABLE t (a int) WITH (fillfactor)").is_ok());
	assert!(parse_statement("CREATE TABLE t (a int) WITH fillfactor").is_err());
}

/// The name and modifiers of the type of the only column of `CREATE TABLE t (a <type>)`.
fn column_type(type_text: &str) -> (Vec<String>, Vec<String>) {
	let sql = format!("CREATE TABLE t (a {type_text})");
	let stmt = parse_statement(&sql).unwrap_or_else(|e| panic!("failed to parse {sql}: {e}"));
	let Statement::CreateTable(create) = stmt else {
		panic!("expected CREATE TABLE for {sql}");
	};
	let column = &create.columns[0];
	(column.data_type.name.parts.clone(), column.data_type.modifiers.clone())
}

#[test]
fn test_an_interval_field_qualifier_is_part_of_the_type_name() {
	// gram.y: opt_interval, interval_second.
	for (written, name, modifiers) in [
		("INTERVAL", "interval", &[][..]),
		("INTERVAL(3)", "interval", &["3"][..]),
		("INTERVAL YEAR", "interval year", &[]),
		("INTERVAL MONTH", "interval month", &[]),
		("INTERVAL DAY", "interval day", &[]),
		("INTERVAL HOUR", "interval hour", &[]),
		("INTERVAL MINUTE", "interval minute", &[]),
		("INTERVAL SECOND", "interval second", &[]),
		("INTERVAL SECOND(3)", "interval second", &["3"]),
		("interval year to month", "interval year to month", &[]),
		("INTERVAL DAY TO HOUR", "interval day to hour", &[]),
		("INTERVAL DAY TO MINUTE", "interval day to minute", &[]),
		("INTERVAL DAY TO SECOND", "interval day to second", &[]),
		("INTERVAL DAY TO SECOND(3)", "interval day to second", &["3"]),
		("INTERVAL HOUR TO MINUTE", "interval hour to minute", &[]),
		("INTERVAL HOUR TO SECOND(0)", "interval hour to second", &["0"]),
		("INTERVAL MINUTE TO SECOND", "interval minute to second", &[]),
		("INTERVAL DAY TO SECOND[]", "interval day to second", &[]),
	] {
		let (parts, mods) = column_type(written);
		assert_eq!(parts, vec![name.to_string()], "{written}");
		assert_eq!(mods, modifiers.iter().map(|m| m.to_string()).collect::<Vec<_>>(), "{written}");
	}
	// The qualifier is read in a cast too.
	let printed =
		parse_statement("SELECT CAST('1 day' AS INTERVAL HOUR), x::interval minute to second(2)")
			.unwrap()
			.to_string();
	assert!(printed.contains("interval hour"), "{printed}");
	assert!(printed.contains("interval minute to second(2)"), "{printed}");
}

#[test]
fn test_an_interval_field_qualifier_outside_the_grammar_is_refused() {
	for written in [
		"INTERVAL MONTH TO YEAR",
		"INTERVAL YEAR TO DAY",
		"INTERVAL DAY TO YEAR",
		"INTERVAL HOUR TO DAY",
		"INTERVAL MINUTE TO HOUR",
		"INTERVAL SECOND TO MINUTE",
		"INTERVAL MONTH TO SECOND",
		"INTERVAL DAY TO",
		"INTERVAL DAY(3)",
		"INTERVAL DAY TO MINUTE(3)",
		"INTERVAL SECOND()",
		"INTERVAL SECOND(x)",
		"INTERVAL SECOND(3",
		"INTERVAL(3) DAY",
		"pg_catalog.interval DAY",
	] {
		let sql = format!("CREATE TABLE t (a {written})");
		assert!(parse_statement(&sql).is_err(), "{sql} should be refused");
	}
}

#[test]
fn test_an_interval_field_qualifier_prints_back() {
	for sql in [
		"CREATE TABLE t (a INTERVAL DAY TO SECOND(3), b INTERVAL YEAR TO MONTH, c INTERVAL HOUR, d INTERVAL SECOND(2)[])",
		"SELECT x::interval day to minute",
	] {
		let printed = parse_statement(sql).unwrap().to_string();
		assert!(!printed.contains('"'), "{printed}");
		assert_eq!(parse_statement(&printed).unwrap().to_string(), printed);
	}
}
