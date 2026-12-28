// A catch-all arm in these tests reports the value a lowering produced instead of the one
// expected; naming every other variant would add nothing to that report.
#![allow(clippy::wildcard_enum_match_arm)]

use surrealdb_expr::expr::reference::ReferenceDeleteStrategy;
use surrealdb_expr::expr::statements::alter::{AlterKind, AlterStatement};
use surrealdb_expr::expr::statements::define::{
	DefineDefault, DefineFieldStatement, DefineKind, DefineStatement,
};
use surrealdb_expr::expr::statements::remove::{RemoveStatement, SqlTypeObject};
use surrealdb_expr::expr::{Expr, Kind};
use surrealdb_types::ToSql;

use super::ddl::{
	lower_mysql_ddl_definitions, lower_mysql_ddl_definitions_with, lower_pgsql_ddl_definitions,
	map_mysql_type, map_pgsql_type,
};
use crate::catalog::{BinderCatalog, EmptyCatalog, MemoryCatalog};
use crate::error::PlanError;

#[test]
fn test_pgsql_type_map() {
	let parse = |sql: &str| -> surrealdb_pgsql::ast::stmt::Statement {
		surrealdb_pgsql::parse_statement(sql).expect("parse pgsql")
	};

	let stmt = parse(
		"CREATE TABLE t (
		a INT,
		b SMALLINT,
		c BIGINT,
		d SERIAL,
		e REAL,
		f DOUBLE PRECISION,
		g NUMERIC,
		h TEXT,
		i VARCHAR(255),
		j CHAR(10),
		k BOOL,
		l DATE,
		m TIME,
		n TIMESTAMP,
		o TIMESTAMPTZ,
		p UUID,
		q JSON,
		r JSONB,
		s BYTEA,
		t INT[],
		u TEXT[]
	);",
	);

	if let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt {
		assert_eq!(map_pgsql_type(&ct.columns[0].data_type), Kind::I32);
		assert_eq!(map_pgsql_type(&ct.columns[1].data_type), Kind::I16);
		assert_eq!(map_pgsql_type(&ct.columns[2].data_type), Kind::Int);
		assert_eq!(map_pgsql_type(&ct.columns[3].data_type), Kind::I32);
		assert_eq!(map_pgsql_type(&ct.columns[4].data_type), Kind::F32);
		assert_eq!(map_pgsql_type(&ct.columns[5].data_type), Kind::Float);
		// A `numeric` without a precision holds any number of digits.
		assert_eq!(map_pgsql_type(&ct.columns[6].data_type), Kind::BigDecimal);
		assert_eq!(map_pgsql_type(&ct.columns[7].data_type), Kind::String);
		assert_eq!(map_pgsql_type(&ct.columns[8].data_type), Kind::String);
		assert_eq!(map_pgsql_type(&ct.columns[9].data_type), Kind::String);
		assert_eq!(map_pgsql_type(&ct.columns[10].data_type), Kind::Bool);
		assert_eq!(map_pgsql_type(&ct.columns[11].data_type), Kind::Date);
		assert_eq!(map_pgsql_type(&ct.columns[12].data_type), Kind::Time);
		assert_eq!(map_pgsql_type(&ct.columns[13].data_type), Kind::Timestamp);
		assert_eq!(map_pgsql_type(&ct.columns[14].data_type), Kind::Datetime);
		assert_eq!(map_pgsql_type(&ct.columns[15].data_type), Kind::Uuid);
		assert_eq!(map_pgsql_type(&ct.columns[16].data_type), Kind::Any);
		assert_eq!(map_pgsql_type(&ct.columns[17].data_type), Kind::Any);
		assert_eq!(map_pgsql_type(&ct.columns[18].data_type), Kind::Bytes);
		assert_eq!(
			map_pgsql_type(&ct.columns[19].data_type),
			Kind::Array(Box::new(Kind::I32), None)
		);
		assert_eq!(
			map_pgsql_type(&ct.columns[20].data_type),
			Kind::Array(Box::new(Kind::String), None)
		);
	} else {
		panic!("Expected CreateTable");
	}
}

#[test]
fn test_mysql_type_map() {
	assert_eq!(map_mysql_type("int"), Kind::I32);
	assert_eq!(map_mysql_type("integer"), Kind::I32);
	assert_eq!(map_mysql_type("int(10) UNSIGNED"), Kind::U32);
	assert_eq!(map_mysql_type("tinyint(3) ZEROFILL"), Kind::U8);
	assert_eq!(map_mysql_type("int zerofill"), Kind::U32);
	assert_eq!(map_mysql_type("tinyint(1)"), Kind::I8);
	assert_eq!(map_mysql_type("tinyint UNSIGNED"), Kind::U8);
	assert_eq!(map_mysql_type("smallint"), Kind::I16);
	assert_eq!(map_mysql_type("smallint(5) UNSIGNED"), Kind::U16);
	assert_eq!(map_mysql_type("mediumint"), Kind::I32);
	assert_eq!(map_mysql_type("mediumint UNSIGNED"), Kind::U32);
	assert_eq!(map_mysql_type("bigint"), Kind::Int);
	assert_eq!(map_mysql_type("bigint unsigned"), Kind::U64);
	assert_eq!(map_mysql_type("float"), Kind::F32);
	assert_eq!(map_mysql_type("float(24)"), Kind::F32);
	assert_eq!(map_mysql_type("float(25)"), Kind::Float);
	assert_eq!(map_mysql_type("FLOAT(53) UNSIGNED"), Kind::Float);
	assert_eq!(map_mysql_type("float(7,4)"), Kind::F32);
	assert_eq!(map_mysql_type("double"), Kind::Float);
	assert_eq!(map_mysql_type("double precision"), Kind::Float);
	assert_eq!(map_mysql_type("decimal(10,2)"), Kind::Decimal);
	assert_eq!(map_mysql_type("decimal"), Kind::Decimal);
	assert_eq!(map_mysql_type("DECIMAL(28,10)"), Kind::Decimal);
	assert_eq!(map_mysql_type("DECIMAL(29,10)"), Kind::BigDecimal);
	assert_eq!(map_mysql_type("decimal(65,30)"), Kind::BigDecimal);
	assert_eq!(map_mysql_type("numeric(40)"), Kind::BigDecimal);
	assert_eq!(map_mysql_type("fixed(65,0) unsigned"), Kind::BigDecimal);
	assert_eq!(map_mysql_type("varchar(100)"), Kind::String);
	assert_eq!(map_mysql_type("char(2)"), Kind::String);
	assert_eq!(map_mysql_type("text"), Kind::String);
	assert_eq!(map_mysql_type("longtext"), Kind::String);
	assert_eq!(map_mysql_type("bool"), Kind::Bool);
	assert_eq!(map_mysql_type("boolean"), Kind::Bool);
	assert_eq!(map_mysql_type("date"), Kind::Date);
	assert_eq!(map_mysql_type("time"), Kind::Interval);
	assert_eq!(map_mysql_type("time(3)"), Kind::Interval);
	assert_eq!(map_mysql_type("datetime"), Kind::Timestamp);
	assert_eq!(map_mysql_type("datetime(6)"), Kind::Timestamp);
	assert_eq!(map_mysql_type("timestamp"), Kind::Datetime);
	assert_eq!(map_mysql_type("year"), Kind::Either(vec![Kind::U16, Kind::String]));
	assert_eq!(map_mysql_type("json"), Kind::Any);
	assert_eq!(map_mysql_type("blob"), Kind::Bytes);
	assert_eq!(map_mysql_type("bit(8)"), Kind::U64);
	assert_eq!(map_mysql_type("bit"), Kind::U64);
	assert_eq!(map_mysql_type("bit(64)"), Kind::U64);
	assert_eq!(map_mysql_type("enum"), Kind::String);
	assert_eq!(map_mysql_type("set()"), Kind::String);
}

#[test]
fn test_mysql_type_map_unsigned_bigint_serial_and_aliases() {
	assert_eq!(map_mysql_type("bigint UNSIGNED"), Kind::U64);
	assert_eq!(map_mysql_type("BIGINT(20) unsigned"), Kind::U64);
	assert_eq!(map_mysql_type("int8 unsigned"), Kind::U64);
	assert_eq!(map_mysql_type("bigint"), Kind::Int);
	assert_eq!(map_mysql_type("int8"), Kind::Int);
	assert_eq!(map_mysql_type("serial"), Kind::U64);
	assert_eq!(map_mysql_type("int1"), Kind::I8);
	assert_eq!(map_mysql_type("int1 unsigned"), Kind::U8);
	assert_eq!(map_mysql_type("int2"), Kind::I16);
	assert_eq!(map_mysql_type("int3"), Kind::I32);
	assert_eq!(map_mysql_type("int3 unsigned"), Kind::U32);
	assert_eq!(map_mysql_type("int4"), Kind::I32);
	assert_eq!(map_mysql_type("middleint"), Kind::I32);
	assert_eq!(map_mysql_type("middleint unsigned"), Kind::U32);
	assert_eq!(map_mysql_type("float4"), Kind::F32);
	assert_eq!(map_mysql_type("float8"), Kind::Float);
	assert_eq!(map_mysql_type("double precision"), Kind::Float);
}

#[test]
fn test_mysql_type_map_string_and_binary_aliases() {
	assert_eq!(map_mysql_type("nchar(5)"), Kind::String);
	assert_eq!(map_mysql_type("NVARCHAR(5)"), Kind::String);
	assert_eq!(map_mysql_type("national char(5)"), Kind::String);
	assert_eq!(map_mysql_type("NATIONAL VARCHAR(5)"), Kind::String);
	assert_eq!(map_mysql_type("national character varying(5)"), Kind::String);
	assert_eq!(map_mysql_type("character varying(5)"), Kind::String);
	assert_eq!(map_mysql_type("long"), Kind::String);
	assert_eq!(map_mysql_type("long varchar"), Kind::String);
	assert_eq!(map_mysql_type("long varbinary"), Kind::Bytes);
}

#[test]
fn test_mysql_type_map_vector() {
	assert_eq!(map_mysql_type("vector(768)"), Kind::Array(Box::new(Kind::Float), Some(768)));
	assert_eq!(map_mysql_type("VECTOR(3)"), Kind::Array(Box::new(Kind::Float), Some(3)));
	assert_eq!(map_mysql_type("vector(0)"), Kind::Array(Box::new(Kind::Float), None));
}

#[test]
fn test_pgsql_text_shaped_types_map_to_string() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE t (
		a INET,
		b CIDR,
		c MACADDR,
		d MACADDR8,
		e BIT(8),
		f BIT VARYING(4),
		g VARBIT,
		h XML,
		i TSVECTOR,
		j TSQUERY,
		k JSONPATH,
		l TID,
		m PG_SNAPSHOT,
		n TXID_SNAPSHOT
	);",
	)
	.expect("parse pgsql");
	let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
		panic!("Expected CreateTable");
	};
	for column in &ct.columns {
		assert_eq!(map_pgsql_type(&column.data_type), Kind::String, "{}", column.name);
	}
}

#[test]
fn test_pgsql_text_type_names_map_to_string() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE t (a name, b \"char\", c citext, d VARCHAR(10));",
	)
	.expect("parse pgsql");
	let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
		panic!("Expected CreateTable");
	};
	for column in &ct.columns {
		assert_eq!(map_pgsql_type(&column.data_type), Kind::String);
	}
}

#[test]
fn test_lower_mysql_serial_column_is_unsigned_unique_and_sequenced() {
	let stmt = surrealdb_mysql::parse_statement("CREATE TABLE orders (id SERIAL, note TEXT);")
		.expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 1 RecordIdColumn(detached) + 1 DefineSequence (id) + 2 DefineField
	// + 1 DefineIndex (__sql_id UNIQUE) + 1 column-order metadata row
	assert_eq!(exprs.len(), 7);

	let id_field = exprs.iter().find_map(|expr| match expr {
		Expr::Define(d) => match &**d {
			DefineStatement::Field(f) if f.name.to_sql() == "__sql_id" => Some(f),
			_ => None,
		},
		_ => None,
	});
	let id_field = id_field.expect("a field definition for detached __sql_id");
	assert_eq!(id_field.field_kind, Some(Kind::U64));
	let sql_type = id_field.sql_type.as_ref().expect("a declared SQL type");
	assert!(sql_type.text.to_ascii_lowercase().contains("serial"), "{}", sql_type.text);
	assert!(id_field.assert.is_some(), "SERIAL is NOT NULL");
	assert!(
		!matches!(id_field.default, DefineDefault::None),
		"SERIAL is AUTO_INCREMENT, so the column has a sequence default"
	);
}

#[test]
fn test_lower_pgsql_create_table_simple() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, email VARCHAR(100) UNIQUE, age INT DEFAULT 18);"
	).expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 4 DefineField + 2 DefineIndex (id PK + email UNIQUE) + 1 column-order = 8
	assert_eq!(exprs.len(), 8);

	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Table(t) = &**d else {
		panic!("Expected DefineTable");
	};
	assert_eq!(t.full, true);
	assert_eq!(t.kind, DefineKind::Default);

	// Field id
	let Expr::Define(d) = &exprs[1] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Field(f) = &**d else {
		panic!("Expected DefineField id");
	};
	assert_eq!(f.field_kind, Some(Kind::I32));

	// Field name (NOT NULL)
	let Expr::Define(d) = &exprs[2] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Field(f) = &**d else {
		panic!("Expected DefineField name");
	};
	assert_eq!(f.field_kind, Some(Kind::String));
	assert!(f.assert.is_some());

	// Field email
	let Expr::Define(d) = &exprs[3] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Field(f) = &**d else {
		panic!("Expected DefineField email");
	};
	assert_eq!(f.field_kind, Some(Kind::either(vec![Kind::None, Kind::Null, Kind::String])));

	// Field age with default 18
	let Expr::Define(d) = &exprs[4] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Field(f) = &**d else {
		panic!("Expected DefineField age");
	};
	assert_eq!(f.field_kind, Some(Kind::either(vec![Kind::None, Kind::Null, Kind::I32])));
	assert!(matches!(f.default, surrealdb_expr::expr::statements::define::DefineDefault::Set(_)));

	// Index 1: id primary key index
	let Expr::Define(d) = &exprs[5] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex for primary key");
	};
	assert_eq!(
		idx.index,
		surrealdb_expr::expr::index_kind::Index::Uniq {
			nulls_not_distinct: false
		}
	);

	// Index 2: email unique index
	let Expr::Define(d) = &exprs[6] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex for unique");
	};
	assert_eq!(
		idx.index,
		surrealdb_expr::expr::index_kind::Index::Uniq {
			nulls_not_distinct: false
		}
	);
}

#[test]
fn test_lower_pgsql_create_table_composite_keys() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE IF NOT EXISTS order_items (
			order_id INT,
			item_id INT,
			quantity INT NOT NULL,
			PRIMARY KEY (order_id, item_id),
			UNIQUE (order_id, quantity)
		);",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 3 DefineField + 2 TableConstraint indexes + 1 column-order = 7
	assert_eq!(exprs.len(), 7);

	// DefineTable with IF NOT EXISTS
	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Table(t) = &**d else {
		panic!("Expected DefineTable");
	};
	assert_eq!(t.kind, DefineKind::IfNotExists);
}

#[test]
fn test_lower_pgsql_create_index() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email ON users (email);",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 1);

	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex");
	};
	assert_eq!(
		idx.index,
		surrealdb_expr::expr::index_kind::Index::Uniq {
			nulls_not_distinct: false
		}
	);
	assert_eq!(idx.kind, DefineKind::IfNotExists);
	assert_eq!(idx.cols.len(), 1);

	let multi_idx = surrealdb_pgsql::parse_statement(
		"CREATE INDEX idx_orders_customer_status ON orders (customer_id, status);",
	)
	.expect("parse");

	let exprs_multi = lower_pgsql_ddl_definitions(&multi_idx).expect("lower");
	assert_eq!(exprs_multi.len(), 1);
	let Expr::Define(d) = &exprs_multi[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex");
	};
	assert_eq!(idx.index, surrealdb_expr::expr::index_kind::Index::Idx);
	assert_eq!(idx.cols.len(), 2);
}

#[test]
fn test_lower_pgsql_create_view() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE OR REPLACE VIEW active_users AS SELECT id, name FROM users WHERE active = true;",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 1);

	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Table(t) = &**d else {
		panic!("Expected DefineTable for view");
	};
	assert_eq!(t.kind, DefineKind::Overwrite);
	assert!(t.view.is_some());
	let v = t.view.as_ref().unwrap();
	assert_eq!(v.what.len(), 1);
	assert!(v.cond.is_some());
}

#[test]
fn test_lower_pgsql_alter_table() {
	let stmt = surrealdb_pgsql::parse_statement("ALTER TABLE users ADD COLUMN phone VARCHAR(20);")
		.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 1);
	assert!(matches!(&exprs[0], Expr::Define(d) if matches!(&**d, DefineStatement::Field(_))));

	let drop_col =
		surrealdb_pgsql::parse_statement("ALTER TABLE users DROP COLUMN IF EXISTS phone;")
			.expect("parse");
	let exprs_drop = lower_pgsql_ddl_definitions(&drop_col).expect("lower");
	assert_eq!(exprs_drop.len(), 1);
	assert!(matches!(&exprs_drop[0], Expr::Remove(r) if matches!(&**r, RemoveStatement::Field(_))));

	let alter_type =
		surrealdb_pgsql::parse_statement("ALTER TABLE users ALTER COLUMN age TYPE BIGINT;")
			.expect("parse");
	let exprs_type = lower_pgsql_ddl_definitions(&alter_type).expect("lower");
	assert_eq!(exprs_type.len(), 1);

	let set_def =
		surrealdb_pgsql::parse_statement("ALTER TABLE users ALTER COLUMN age SET DEFAULT 21;")
			.expect("parse");
	let exprs_def = lower_pgsql_ddl_definitions(&set_def).expect("lower");
	assert_eq!(exprs_def.len(), 1);

	let drop_def =
		surrealdb_pgsql::parse_statement("ALTER TABLE users ALTER COLUMN age DROP DEFAULT;")
			.expect("parse");
	let exprs_drop_def = lower_pgsql_ddl_definitions(&drop_def).expect("lower");
	assert_eq!(exprs_drop_def.len(), 1);

	let set_nn =
		surrealdb_pgsql::parse_statement("ALTER TABLE users ALTER COLUMN age SET NOT NULL;")
			.expect("parse");
	let exprs_nn = lower_pgsql_ddl_definitions(&set_nn).expect("lower");
	assert_eq!(exprs_nn.len(), 1);

	let drop_nn =
		surrealdb_pgsql::parse_statement("ALTER TABLE users ALTER COLUMN age DROP NOT NULL;")
			.expect("parse");
	let exprs_drop_nn = lower_pgsql_ddl_definitions(&drop_nn).expect("lower");
	assert_eq!(exprs_drop_nn.len(), 1);
}

#[test]
fn test_lower_pgsql_drop() {
	let stmt =
		surrealdb_pgsql::parse_statement("DROP TABLE IF EXISTS users, profiles;").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 2);
	for e in &exprs {
		assert!(
			matches!(e, Expr::Remove(r) if matches!(&**r, RemoveStatement::Table(t) if t.if_exists))
		);
	}

	let drop_idx =
		surrealdb_pgsql::parse_statement("DROP INDEX IF EXISTS idx_users_email;").expect("parse");
	let exprs_idx = lower_pgsql_ddl_definitions(&drop_idx).expect("lower");
	assert!(exprs_idx.is_empty(), "a catalog that lists no table has no index to remove");
	let surrealdb_pgsql::ast::stmt::Statement::Drop(drop) = &drop_idx else {
		panic!("not a DROP: {drop_idx:?}");
	};
	assert!(
		super::ddl::lower_pgsql_drop(drop).is_err(),
		"without a catalog the table of an index is not known"
	);

	let drop_view = surrealdb_pgsql::parse_statement("DROP VIEW active_users;").expect("parse");
	let exprs_view = lower_pgsql_ddl_definitions(&drop_view).expect("lower");
	assert_eq!(exprs_view.len(), 1);
	assert!(matches!(&exprs_view[0], Expr::Remove(r) if matches!(&**r, RemoveStatement::Table(_))));
}

#[test]
fn test_lower_mysql_create_table() {
	let stmt = surrealdb_mysql::parse_statement(
		"CREATE TABLE IF NOT EXISTS products (
			id INT AUTO_INCREMENT PRIMARY KEY,
			sku VARCHAR(50) NOT NULL UNIQUE,
			name VARCHAR(255) NOT NULL,
			price DECIMAL(10,2) NOT NULL DEFAULT 0.0,
			description TEXT,
			is_active BOOL DEFAULT true,
			created_at DATETIME
		);",
	)
	.expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	// 1 sequence restart (id) + 1 DefineTable + 1 DefineSequence (id) + 7 DefineField
	// + 2 DefineIndex (id PK + sku UNIQUE) + 1 column-order
	assert_eq!(exprs.len(), 13);
	assert!(
		matches!(&exprs[0], Expr::IfElse(_)),
		"the restart of the numbering comes before the table's definition"
	);

	let Expr::Define(d) = &exprs[1] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Table(t) = &**d else {
		panic!("Expected DefineTable");
	};
	assert_eq!(t.full, true);
	assert_eq!(t.kind, DefineKind::IfNotExists);
}

#[test]
fn test_lower_mysql_create_table_with_constraints() {
	let stmt = surrealdb_mysql::parse_statement(
		"CREATE TABLE order_details (
			order_id INT,
			item_id INT,
			qty INT NOT NULL,
			PRIMARY KEY (order_id, item_id),
			UNIQUE KEY uq_order_qty (order_id, qty)
		);",
	)
	.expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 3 DefineField + 2 TableConstraint indexes + 1 column-order = 7
	assert_eq!(exprs.len(), 7);
}

fn mysql_index_definitions(sql: &str) -> Vec<String> {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	lower_mysql_ddl_definitions(&stmt)
		.expect("lower")
		.iter()
		.map(ToSql::to_sql)
		.filter(|definition| definition.starts_with("DEFINE INDEX"))
		.collect()
}

fn mysql_table_refusal(sql: &str) -> String {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	lower_mysql_ddl_definitions(&stmt).expect_err("a refusal").to_string()
}

/// The definitions of the fields that the MySQL statement `sql` makes, as SurrealQL.
fn mysql_field_definitions(sql: &str) -> Vec<String> {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	lower_mysql_ddl_definitions(&stmt)
		.expect("lower")
		.iter()
		.map(ToSql::to_sql)
		.filter(|definition| definition.starts_with("DEFINE FIELD"))
		.collect()
}

/// Whether the field `column` that the MySQL statement `sql` defines accepts NULL: its kind says
/// `none | null | ...` when it does.
fn mysql_column_accepts_null(sql: &str, column: &str) -> bool {
	let prefix = format!("DEFINE FIELD {column} ON ");
	let definitions = mysql_field_definitions(sql);
	let definition = definitions
		.iter()
		.find(|definition| definition.starts_with(&prefix))
		.unwrap_or_else(|| panic!("{sql}: no field {column} in {definitions:?}"));
	definition.contains(" TYPE none | null | ")
}

#[test]
fn every_column_of_a_mysql_primary_key_is_not_null_whichever_clause_names_it() {
	// A key of the table's list makes its columns not nullable, as a key of the column does; a
	// column the key does not name, or a unique key does, stays nullable.
	for (sql, not_null, nullable) in [
		("CREATE TABLE t (a INT, b INT, PRIMARY KEY (a))", vec!["id"], vec!["b"]),
		("CREATE TABLE t (id INT, a INT, b INT, PRIMARY KEY (a))", vec!["a"], vec!["b"]),
		("CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a, b))", vec!["a", "b"], vec!["c"]),
		("CREATE TABLE t (a INT PRIMARY KEY, b INT)", vec!["id"], vec!["b"]),
		("CREATE TABLE t (a INT, b INT, PRIMARY KEY (a), UNIQUE (b))", vec!["id"], vec!["b"]),
		("CREATE TABLE t (a INT, b INT, PRIMARY KEY (b, a))", vec!["a", "b"], vec![]),
		("CREATE TABLE t (a INT NULL, b INT, PRIMARY KEY (b), UNIQUE (a))", vec!["id"], vec!["a"]),
		("CREATE TABLE t (Id INT, v INT, PRIMARY KEY (ID))", vec!["Id"], vec!["v"]),
	] {
		for column in not_null {
			assert!(!mysql_column_accepts_null(sql, column), "{sql}: {column}");
		}
		for column in nullable {
			assert!(mysql_column_accepts_null(sql, column), "{sql}: {column}");
		}
	}
}

#[test]
fn a_mysql_primary_key_over_a_column_declared_null_is_refused() {
	let sentence = "All parts of a PRIMARY KEY must be NOT NULL; if you need NULL in a key, use \
	                UNIQUE instead";
	for sql in [
		"CREATE TABLE t (a INT NULL, PRIMARY KEY (a))",
		"CREATE TABLE t (a INT NULL PRIMARY KEY)",
		"CREATE TABLE t (a INT, b INT NULL, PRIMARY KEY (a, b))",
		"CREATE TABLE t (a INT NULL, PRIMARY KEY (A))",
		"CREATE TABLE t (a INT NOT NULL NULL PRIMARY KEY)",
		"CREATE TABLE t (a INT NULL NOT NULL PRIMARY KEY)",
		"CREATE TABLE t (a INT NULL AUTO_INCREMENT PRIMARY KEY)",
		"CREATE TABLE t (a INT DEFAULT NULL, PRIMARY KEY (a))",
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.ends_with(sentence), "{sql}: {refusal}");
	}
	// A column that is nullable and not in the key, or in a unique key, is as it was declared.
	for sql in [
		"CREATE TABLE t (a INT NULL, b INT, PRIMARY KEY (b), UNIQUE (a))",
		"CREATE TABLE t (a INT, b INT NULL, PRIMARY KEY (a))",
		"CREATE TABLE t (a INT DEFAULT NULL, b INT PRIMARY KEY)",
	] {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		lower_mysql_ddl_definitions(&stmt).unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
}

#[test]
fn the_key_parts_of_a_mysql_key_are_matched_to_the_columns_without_regard_to_letter_case() {
	// The index covers the column as the table declares it, and is named for it.
	let definitions = mysql_index_definitions(
		"CREATE TABLE t (Id INT, Name INT, Ref INT, PRIMARY KEY (ID), UNIQUE (NAME), \
		 FOREIGN KEY (REF) REFERENCES other (id))",
	);
	assert_eq!(definitions.len(), 2);
	assert!(
		definitions[0].starts_with("DEFINE INDEX t_Id_pk ON t FIELDS Id UNIQUE"),
		"{definitions:?}"
	);
	assert!(
		definitions[1].starts_with("DEFINE INDEX t_Name_uniq ON t FIELDS Name UNIQUE"),
		"{definitions:?}"
	);
	let stmt = surrealdb_mysql::parse_statement(
		"CREATE TABLE t (Id INT, Ref INT, FOREIGN KEY (REF) REFERENCES other (id))",
	)
	.expect("parse");
	let sql = statements_sql(&lower_mysql_ddl_definitions(&stmt).expect("lower")).join("\n");
	assert!(sql.contains("DEFINE FIELD Ref ON t"), "{sql}");
	assert!(sql.contains("TYPE none | record<other>"), "{sql}");
}

#[test]
fn a_mysql_key_part_that_names_no_column_or_names_one_twice_is_refused() {
	for (sql, reason) in [
		("CREATE TABLE t (a INT, PRIMARY KEY (zz))", "Key column 'zz' doesn't exist in table"),
		("CREATE TABLE t (a INT, UNIQUE (zz))", "Key column 'zz' doesn't exist in table"),
		(
			"CREATE TABLE t (a INT, FOREIGN KEY (zz) REFERENCES other (x))",
			"Key column 'zz' doesn't exist in table",
		),
		("CREATE TABLE t (a INT, PRIMARY KEY (a, a))", "Duplicate column name 'a'"),
		("CREATE TABLE t (a INT, PRIMARY KEY (a, A))", "Duplicate column name 'A'"),
		("CREATE TABLE t (a INT, UNIQUE (a, A))", "Duplicate column name 'A'"),
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.ends_with(reason), "{sql}: {refusal}");
	}
}

#[test]
fn a_mysql_index_is_an_index_of_the_table_named_as_mysql_names_it() {
	let definitions = mysql_index_definitions(
		"CREATE TABLE t (a INT, B INT, INDEX (a), KEY (b), INDEX (a, B), INDEX named (A), \
		 KEY USING HASH (B), INDEX (A))",
	);
	let names: Vec<_> = definitions
		.iter()
		.map(|definition| definition.split_whitespace().nth(2).expect("a name").to_owned())
		.collect();
	// An index with no name takes its first column's name, then `_2`, `_3`, and so on.
	assert_eq!(names, ["a", "B", "a_2", "named", "B_2", "a_3"]);
	// The index covers the column as the table declares it, whatever the key part writes.
	assert!(definitions[1].contains("FIELDS B"), "{}", definitions[1]);
	assert!(definitions[3].contains("FIELDS a"), "{}", definitions[3]);
	assert!(definitions[2].contains("FIELDS a, B"), "{}", definitions[2]);
	assert!(definitions.iter().all(|definition| !definition.contains("UNIQUE")));
}

#[test]
fn a_mysql_index_of_a_table_that_may_exist_is_defined_if_it_does_not_exist() {
	let definitions = mysql_index_definitions("CREATE TABLE IF NOT EXISTS t (a INT, INDEX (a))");
	assert_eq!(definitions.len(), 1);
	assert!(definitions[0].starts_with("DEFINE INDEX IF NOT EXISTS"), "{}", definitions[0]);
}

#[test]
fn a_mysql_index_that_names_no_declared_column_is_refused() {
	let refusal = mysql_table_refusal("CREATE TABLE t (a INT, INDEX (nosuch))");
	assert!(refusal.ends_with("Key column 'nosuch' doesn't exist in table"), "{refusal}");
}

#[test]
fn two_mysql_indexes_of_one_name_are_refused_without_regard_to_letter_case() {
	for sql in [
		"CREATE TABLE t (a INT, b INT, INDEX dup (a), INDEX DUP (b))",
		"CREATE TABLE t (a INT, b INT, UNIQUE KEY u (a), INDEX U (b))",
		"CREATE TABLE t (a INT, b INT, INDEX (a), INDEX a (b))",
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.contains("Duplicate key name '"), "{sql}: {refusal}");
	}
}

#[test]
fn a_mysql_index_that_covers_a_column_twice_is_refused() {
	let refusal = mysql_table_refusal("CREATE TABLE t (a INT, INDEX (a, A))");
	assert!(refusal.ends_with("Duplicate column name 'A'"), "{refusal}");
}

#[test]
fn a_mysql_index_the_engine_cannot_hold_is_refused() {
	for (sql, reason) in [
		(
			"CREATE TABLE t (g POINT, SPATIAL INDEX (g))",
			"All parts of a SPATIAL index must be NOT NULL",
		),
		(
			"CREATE TABLE t (a INT NOT NULL, SPATIAL INDEX (a))",
			"Column 'a' cannot be part of a SPATIAL index",
		),
		(
			"CREATE TABLE t (g POINT NOT NULL, h POINT NOT NULL, SPATIAL INDEX (g, h))",
			"A SPATIAL index may only contain a single geometry column",
		),
		(
			"CREATE TABLE t (a VARCHAR(20), INDEX (a(5)))",
			"an index on a prefix of the column 'a' is not supported",
		),
		(
			"CREATE TABLE t (a INT, INDEX (a DESC))",
			"a descending index column ('a') is not supported",
		),
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.ends_with(reason), "{sql}: {refusal}");
	}
}

#[test]
fn mysql_spatial_index_lowers_to_native_spatial_index() {
	let lower = |sql: &str| -> Vec<String> {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse mysql");
		lower_mysql_ddl_definitions(&stmt).expect("lower mysql").iter().map(ToSql::to_sql).collect()
	};

	let rendered = lower(
		"CREATE TABLE person (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, loc POINT NOT NULL, SPATIAL INDEX idx_loc (loc))",
	);
	assert!(
		rendered.iter().any(|s| s == "DEFINE INDEX idx_loc ON person FIELDS loc SPATIAL"),
		"expected native SPATIAL index definition: {rendered:?}"
	);

	let rendered_create = lower("CREATE SPATIAL INDEX idx_loc2 ON person (loc)");
	assert!(
		rendered_create.iter().any(|s| s == "DEFINE INDEX idx_loc2 ON person FIELDS loc SPATIAL"),
		"expected CREATE SPATIAL INDEX lowering: {rendered_create:?}"
	);

	let rendered_alter = lower("ALTER TABLE person ADD SPATIAL INDEX idx_loc3 (loc)");
	assert!(
		rendered_alter.iter().any(|s| s == "DEFINE INDEX idx_loc3 ON person FIELDS loc SPATIAL"),
		"expected ALTER TABLE ADD SPATIAL INDEX lowering: {rendered_alter:?}"
	);
}

fn mysql_index_names(sql: &str) -> Vec<String> {
	mysql_index_definitions(sql)
		.iter()
		.map(|definition| definition.split_whitespace().nth(2).expect("a name").to_owned())
		.collect()
}

#[test]
fn the_index_of_a_mysql_primary_key_is_named_for_the_table_and_the_columns_of_the_key() {
	// A single-column primary key backed by the record id needs no secondary `_pk` index; a table
	// that already uses `id` or has a composite primary key creates a `_pk` index.
	assert_eq!(mysql_index_names("CREATE TABLE t (a INT PRIMARY KEY, b INT UNIQUE)"), ["t_b_uniq"]);
	assert_eq!(
		mysql_index_names("CREATE TABLE t (id INT, a INT PRIMARY KEY, b INT UNIQUE)"),
		["t_a_pk", "t_b_uniq"]
	);
	assert_eq!(
		mysql_index_names("CREATE TABLE t (a INT, b INT, PRIMARY KEY (a, b), UNIQUE (b, a))"),
		["t_a_b_pk", "t_b_a_uniq"]
	);
	// What a listing of keys reads as the primary key is exactly the index the lowering made.
	let definitions = mysql_index_definitions("CREATE TABLE t (a INT, b INT, PRIMARY KEY (b, a))");
	assert!(definitions[0].contains("FIELDS b, a UNIQUE"), "{}", definitions[0]);
	assert!(surrealdb_mysql::index_names::is_primary_key_index("t", "t_b_a_pk", true, &["b", "a"]));
}

#[test]
fn a_mysql_index_may_end_in_pk_when_it_is_not_the_one_the_primary_key_has() {
	for sql in [
		"CREATE TABLE t (a INT, INDEX audit_pk (a))",
		"CREATE TABLE t (a INT, KEY t_a_pk (a))",
		"CREATE TABLE t (a INT, b INT, UNIQUE KEY t_a_pk (b))",
		"CREATE TABLE t (a INT, b INT, UNIQUE KEY t_a_b_pk (a))",
		"CREATE TABLE t (a INT, b INT, UNIQUE KEY t_b_a_pk (a, b))",
	] {
		assert_eq!(mysql_index_definitions(sql).len(), 1, "{sql}");
	}
}

#[test]
fn a_mysql_key_that_could_not_be_told_from_the_primary_key_is_refused() {
	for (sql, reason) in [
		("CREATE TABLE t (a INT, INDEX `PRIMARY` (a))", "Incorrect index name 'PRIMARY'"),
		("CREATE TABLE t (a INT, UNIQUE KEY `primary` (a))", "Incorrect index name 'primary'"),
		(
			"CREATE TABLE t (a INT, CONSTRAINT `Primary` UNIQUE (a))",
			"Incorrect index name 'Primary'",
		),
		(
			"CREATE TABLE t (a INT PRIMARY KEY, b INT, PRIMARY KEY (b))",
			"Multiple primary key defined",
		),
		("CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY)", "Multiple primary key defined"),
		("CREATE TABLE t (a INT PRIMARY KEY, PRIMARY KEY (a))", "Multiple primary key defined"),
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.ends_with(reason), "{sql}: {refusal}");
	}
	for sql in [
		"CREATE TABLE t (a INT, UNIQUE KEY t_a_pk (a))",
		"CREATE TABLE t (a INT PRIMARY KEY, UNIQUE KEY t_a_pk (a))",
		"CREATE TABLE t (a INT, b INT, CONSTRAINT t_a_b_pk UNIQUE (a, b))",
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(
			refusal.starts_with("unsupported statement: a UNIQUE key named 't_a")
				&& refusal.ends_with("the index of a PRIMARY KEY over them"),
			"{sql}: {refusal}"
		);
	}
}

#[test]
fn an_index_named_as_the_index_of_a_key_of_the_table_is_refused_and_says_why() {
	let refused = |sql: &str, later: &str, name: &str, earlier: &str| {
		let refusal = mysql_table_refusal(sql);
		assert_eq!(
			refusal,
			format!(
				"unsupported statement: {later} cannot be created: its index would be named \
				 '{name}', as the index of {earlier} is, and a table cannot have two indexes of \
				 one name"
			),
			"{sql}"
		);
	};
	// An index beside each of the four indexes the lowering names for a key.
	refused(
		"CREATE TABLE t (id INT, a INT PRIMARY KEY, INDEX t_a_pk (a))",
		"INDEX 't_a_pk' (a)",
		"t_a_pk",
		"PRIMARY KEY (a)",
	);
	refused(
		"CREATE TABLE t (a INT UNIQUE, KEY t_a_uniq (a))",
		"INDEX 't_a_uniq' (a)",
		"t_a_uniq",
		"UNIQUE (a)",
	);
	refused(
		"CREATE TABLE t (a INT, b INT, PRIMARY KEY (a, b), INDEX t_a_b_pk (b))",
		"INDEX 't_a_b_pk' (b)",
		"t_a_b_pk",
		"PRIMARY KEY (a, b)",
	);
	refused(
		"CREATE TABLE t (a INT, UNIQUE (a), INDEX t_a_uniq (a))",
		"INDEX 't_a_uniq' (a)",
		"t_a_uniq",
		"UNIQUE (a)",
	);
	// The name of an index that has none is its first column's.
	refused(
		"CREATE TABLE t (id INT, a INT, t_a_pk INT, PRIMARY KEY (a), INDEX (t_a_pk))",
		"INDEX 't_a_pk' (t_a_pk)",
		"t_a_pk",
		"PRIMARY KEY (a)",
	);
	// Two keys that would share a name, one of them named by the statement.
	refused("CREATE TABLE t (a INT UNIQUE, UNIQUE (a))", "UNIQUE (a)", "t_a_uniq", "UNIQUE (a)");
	refused(
		"CREATE TABLE t (a INT UNIQUE, b INT, UNIQUE KEY t_a_uniq (b))",
		"UNIQUE KEY 't_a_uniq' (b)",
		"t_a_uniq",
		"UNIQUE (a)",
	);
	// Two keys the statement names alike are as MySQL refuses them, without regard to letter case.
	for sql in [
		"CREATE TABLE t (a INT, b INT, UNIQUE KEY u (a), UNIQUE KEY U (b))",
		"CREATE TABLE t (a INT, b INT, UNIQUE KEY u (a), CONSTRAINT u UNIQUE (b))",
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.starts_with("planning error: Duplicate key name '"), "{sql}: {refusal}");
	}
}

#[test]
fn an_index_that_only_resembles_the_name_of_a_key_index_is_not_refused() {
	for (sql, indexes) in [
		// Another table, another column, another suffix, another letter case.
		("CREATE TABLE u (a INT PRIMARY KEY, INDEX t_a_pk (a))", 1),
		("CREATE TABLE u (id INT, a INT PRIMARY KEY, INDEX t_a_pk (a))", 2),
		("CREATE TABLE t (a INT PRIMARY KEY, b INT, INDEX t_b_pk (b))", 1),
		("CREATE TABLE t (a INT PRIMARY KEY, INDEX t_a_pk_2 (a), INDEX T_A_PK (a))", 2),
		("CREATE TABLE t (a INT UNIQUE, INDEX t_a (a), INDEX t_a_pk (a))", 3),
		// Without the key, the name is free.
		("CREATE TABLE t (a INT, INDEX t_a_pk (a), INDEX t_a_uniq (a))", 2),
		("CREATE TABLE t (a INT, b INT, UNIQUE (a), UNIQUE (b), UNIQUE (a, b))", 3),
	] {
		assert_eq!(mysql_index_definitions(sql).len(), indexes, "{sql}");
	}
}

/// The names of the indexes the MySQL statement `sql` defines, in the order it defines them.
fn mysql_statement_index_names(sql: &str) -> Vec<String> {
	mysql_index_names(sql)
}

#[test]
fn an_index_that_has_no_name_is_never_named_primary() {
	// MySQL 8.4 names the index of a column called PRIMARY, in any letter case, PRIMARY_2: the
	// reserved name counts as taken.
	for (sql, names) in [
		("CREATE TABLE t (`PRIMARY` INT, INDEX (`PRIMARY`))", vec!["PRIMARY_2"]),
		("CREATE TABLE t (`PRIMARY` INT, KEY (`PRIMARY`))", vec!["PRIMARY_2"]),
		("CREATE TABLE t (`primary` INT, KEY (`primary`))", vec!["primary_2"]),
		("CREATE TABLE t (`Primary` INT, KEY (`Primary`))", vec!["Primary_2"]),
		("CREATE TABLE t (`PRIMARY` INT, a INT, INDEX (`PRIMARY`, a))", vec!["PRIMARY_2"]),
		// The index is named for its first column only.
		("CREATE TABLE t (`PRIMARY` INT, a INT, INDEX (a, `PRIMARY`))", vec!["a"]),
		// Each index after it takes the next number.
		(
			"CREATE TABLE t (`PRIMARY` INT, INDEX (`PRIMARY`), INDEX (`PRIMARY`))",
			vec!["PRIMARY_2", "PRIMARY_3"],
		),
		(
			"CREATE TABLE t (`PRIMARY` INT, INDEX (`PRIMARY`), INDEX (`PRIMARY`), INDEX (`PRIMARY`))",
			vec!["PRIMARY_2", "PRIMARY_3", "PRIMARY_4"],
		),
		// Names are compared without regard to letter case: `primary_2` is taken by PRIMARY_2.
		(
			"CREATE TABLE t (`PRIMARY` INT, INDEX `primary_2` (`PRIMARY`), INDEX (`PRIMARY`))",
			vec!["primary_2", "PRIMARY_3"],
		),
		(
			"CREATE TABLE t (`PRIMARY` INT, primary_2 INT, INDEX (`PRIMARY`), INDEX (primary_2))",
			vec!["PRIMARY_2", "primary_2_2"],
		),
		// A real primary key, or a unique key, beside it.
		(
			"CREATE TABLE t (`PRIMARY` INT, a INT, PRIMARY KEY (a), INDEX (`PRIMARY`))",
			vec!["PRIMARY_2"],
		),
		(
			"CREATE TABLE t (`PRIMARY` INT, id INT, a INT, PRIMARY KEY (a), INDEX (`PRIMARY`))",
			vec!["t_a_pk", "PRIMARY_2"],
		),
		(
			"CREATE TABLE t (`PRIMARY` INT, PRIMARY KEY (`PRIMARY`), INDEX (`PRIMARY`))",
			vec!["PRIMARY_2"],
		),
		(
			"CREATE TABLE t (`PRIMARY` INT UNIQUE, INDEX (`PRIMARY`))",
			vec!["t_PRIMARY_uniq", "PRIMARY_2"],
		),
		(
			"CREATE TABLE t (`PRIMARY` INT, UNIQUE (`PRIMARY`), INDEX (`PRIMARY`))",
			vec!["t_PRIMARY_uniq", "PRIMARY_2"],
		),
	] {
		assert_eq!(mysql_statement_index_names(sql), names, "{sql}");
	}
}

#[test]
fn no_index_a_mysql_create_table_defines_is_named_primary_in_any_letter_case() {
	// Whatever the columns and the keys, a name the lowering makes is not the reserved one.
	let columns = ["PRIMARY", "primary", "Primary", "pk", "uniq", "a", "primary_2", "t_a_pk"];
	for first in columns {
		for second in columns {
			if first.eq_ignore_ascii_case(second) {
				continue;
			}
			for keys in [
				"INDEX (`F`)",
				"KEY (`S`), INDEX (`F`), INDEX (`F`)",
				"PRIMARY KEY (`F`), INDEX (`F`), INDEX (`S`)",
				"UNIQUE (`F`), INDEX (`F`), KEY (`S`, `F`)",
				"PRIMARY KEY (`S`, `F`), UNIQUE (`F`), INDEX (`F`)",
			] {
				let keys = keys.replace('F', first).replace('S', second);
				let sql = format!("CREATE TABLE t (`{first}` INT, `{second}` INT, {keys})");
				let stmt = surrealdb_mysql::parse_statement(&sql).expect("parse");
				let Ok(definitions) = lower_mysql_ddl_definitions(&stmt) else {
					continue;
				};
				for name in mysql_statement_index_names(&sql) {
					assert!(
						!surrealdb_mysql::index_names::is_reserved_index_name(&name),
						"{sql}: {name} of {definitions:?}"
					);
				}
			}
		}
	}
}

#[test]
fn an_index_without_a_name_does_not_avoid_a_name_the_statement_writes_after_it() {
	// MySQL 8.4 names the keys in the order the statement writes them: the later name is the
	// duplicate (errno 1061), and a name written before is avoided.
	for sql in [
		"CREATE TABLE t (a INT, INDEX (a), INDEX a (a))",
		"CREATE TABLE t (a INT, INDEX (a), INDEX A (a))",
		"CREATE TABLE t (a INT, INDEX (a), UNIQUE KEY a (a))",
		"CREATE TABLE t (a INT, INDEX (a), CONSTRAINT a UNIQUE (a))",
		"CREATE TABLE t (a INT, INDEX (a), INDEX (a), INDEX a_2 (a))",
		"CREATE TABLE t (`PRIMARY` INT, INDEX (`PRIMARY`), INDEX PRIMARY_2 (`PRIMARY`))",
		"CREATE TABLE t (`PRIMARY` INT, INDEX (`PRIMARY`), INDEX (`PRIMARY`), INDEX PRIMARY_3 (`PRIMARY`))",
	] {
		let refusal = mysql_table_refusal(sql);
		assert!(refusal.starts_with("planning error: Duplicate key name '"), "{sql}: {refusal}");
	}
	for (sql, names) in [
		("CREATE TABLE t (a INT, INDEX a (a), INDEX (a))", vec!["a", "a_2"]),
		("CREATE TABLE t (a INT, INDEX a_2 (a), INDEX (a), INDEX (a))", vec!["a_2", "a", "a_3"]),
		(
			"CREATE TABLE t (`PRIMARY` INT, INDEX PRIMARY_2 (`PRIMARY`), INDEX (`PRIMARY`))",
			vec!["PRIMARY_2", "PRIMARY_3"],
		),
		("CREATE TABLE t (a INT, CONSTRAINT a UNIQUE (a), INDEX (a))", vec!["a", "a_2"]),
	] {
		assert_eq!(mysql_statement_index_names(sql), names, "{sql}");
	}
}

/// The refusal of the MySQL statement `sql`, which names an index that a statement other than
/// `CREATE TABLE` defines, or `None` when it lowers.
fn mysql_index_statement_refusal(sql: &str) -> Option<String> {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	lower_mysql_ddl_definitions(&stmt).err().map(|refusal| refusal.to_string())
}

#[test]
fn a_statement_that_names_an_index_after_the_fact_refuses_the_names_a_create_table_refuses() {
	for (sql, name) in [
		("CREATE INDEX `PRIMARY` ON t (a)", "PRIMARY"),
		("CREATE UNIQUE INDEX `primary` ON t (a)", "primary"),
		("CREATE INDEX `Primary` ON t (a, b)", "Primary"),
		("ALTER TABLE t ADD UNIQUE KEY `PRIMARY` (a)", "PRIMARY"),
		("ALTER TABLE t ADD UNIQUE `primary` (a)", "primary"),
	] {
		assert_eq!(
			mysql_index_statement_refusal(sql),
			Some(format!("planning error: Incorrect index name '{name}'")),
			"{sql}"
		);
	}
	for sql in [
		"CREATE UNIQUE INDEX t_a_pk ON t (a)",
		"CREATE UNIQUE INDEX t_a_b_pk ON t (a, b)",
		"ALTER TABLE t ADD UNIQUE KEY t_a_pk (a)",
	] {
		let refusal = mysql_index_statement_refusal(sql).expect("a refusal");
		assert!(
			refusal.starts_with("unsupported statement: a UNIQUE key named 't_a")
				&& refusal.ends_with("the index of a PRIMARY KEY over them"),
			"{sql}: {refusal}"
		);
	}
	// A plain index may have that name, and a unique one over other columns.
	for sql in [
		"CREATE INDEX t_a_pk ON t (a)",
		"CREATE INDEX t_a_b_pk ON t (a, b)",
		"CREATE UNIQUE INDEX t_a_pk ON t (b)",
		"CREATE UNIQUE INDEX t_b_a_pk ON t (a, b)",
		"CREATE UNIQUE INDEX primary_2 ON t (a)",
		"ALTER TABLE t ADD UNIQUE KEY t_a_pk (b)",
	] {
		assert_eq!(mysql_index_statement_refusal(sql), None, "{sql}");
	}
}

#[test]
fn a_primary_key_added_by_alter_table_is_named_as_a_create_table_names_it() {
	for (alter, create, name) in [
		(
			"ALTER TABLE t ADD PRIMARY KEY (a)",
			"CREATE TABLE t (id INT, a INT, PRIMARY KEY (a))",
			"t_a_pk",
		),
		(
			"ALTER TABLE t ADD PRIMARY KEY (b, a)",
			"CREATE TABLE t (a INT, b INT, PRIMARY KEY (b, a))",
			"t_b_a_pk",
		),
	] {
		assert_eq!(mysql_index_names(alter), [name], "{alter}");
		assert_eq!(mysql_index_names(create), [name], "{create}");
	}
	let definitions = mysql_index_definitions("ALTER TABLE t ADD PRIMARY KEY (b, a)");
	assert!(definitions[0].starts_with("DEFINE INDEX t_b_a_pk ON t FIELDS b, a UNIQUE"));
	assert!(surrealdb_mysql::index_names::is_primary_key_index("t", "t_b_a_pk", true, &["b", "a"]));
}

#[test]
fn dropping_a_primary_key_is_refused_where_the_index_cannot_be_named() {
	let refusal = mysql_table_refusal("ALTER TABLE t DROP PRIMARY KEY");
	assert!(
		refusal
			.starts_with("unsupported statement: DROP PRIMARY KEY: the index of the primary key"),
		"{refusal}"
	);
}

#[test]
fn a_unique_key_added_without_a_name_is_named_as_a_create_table_names_it() {
	for (sql, name) in [
		("ALTER TABLE t ADD UNIQUE (a)", "t_a_uniq"),
		("ALTER TABLE t ADD UNIQUE (b, a)", "t_b_a_uniq"),
		("ALTER TABLE t ADD UNIQUE (`PRIMARY`)", "t_PRIMARY_uniq"),
	] {
		let definitions = mysql_index_definitions(sql);
		assert_eq!(definitions.len(), 1, "{sql}");
		assert_eq!(definitions[0].split_whitespace().nth(2), Some(name), "{sql}");
	}
}

#[test]
fn test_lower_mysql_drop_table() {
	let stmt =
		surrealdb_mysql::parse_statement("DROP TABLE IF EXISTS orders, items;").expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 2);
	for e in &exprs {
		assert!(
			matches!(e, Expr::Remove(r) if matches!(&**r, RemoveStatement::Table(t) if t.if_exists))
		);
	}
}

#[test]
fn test_lower_pgsql_foreign_key_column_constraint() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE posts (
			id SERIAL PRIMARY KEY,
			author_id INT REFERENCES users(id),
			content TEXT
		);",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 1 DefineSequence (id) + 3 DefineField + 1 PK Index + 1 column-order = 7
	assert_eq!(exprs.len(), 7);

	// Find the author_id field
	let author_field = exprs
		.iter()
		.find(|e| {
			if let Expr::Define(d) = e
				&& let DefineStatement::Field(f) = &**d
			{
				f.name.to_sql() == "author_id"
			} else {
				false
			}
		})
		.expect("found author_id field");

	if let Expr::Define(d) = author_field
		&& let DefineStatement::Field(f) = &**d
	{
		assert!(f.reference.is_some(), "author_id should have a reference constraint");
		// The column is a link to the referenced table, nullable as the column is.
		assert_eq!(
			f.field_kind.as_ref().map(ToSql::to_sql).as_deref(),
			Some("none | record<users>")
		);
		let assert = f.assert.as_ref().expect("the link is asserted to name a row").to_sql();
		assert!(assert.contains("record::exists($value)"), "{assert}");
		assert!(assert.contains("= NONE"), "{assert}");
	}
}

#[test]
fn test_lower_pgsql_not_null_foreign_key_is_a_required_link() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE posts (id INT PRIMARY KEY, author_id INT NOT NULL REFERENCES users)",
	)
	.expect("parse");
	let sql: Vec<String> =
		lower_pgsql_ddl_definitions(&stmt).expect("lower").iter().map(ToSql::to_sql).collect();
	let field = sql.iter().find(|s| s.contains("FIELD author_id")).expect("the field");
	assert!(field.contains("TYPE record<users> "), "{field}");
	assert!(field.contains("REFERENCE ON DELETE REJECT"), "{field}");
	assert!(!field.contains("$value != NONE"), "{field}");
	assert!(field.contains(r#"violates foreign key constraint "posts_author_id_fkey""#), "{field}");
}

#[test]
fn test_lower_pgsql_foreign_key_to_its_own_table_accepts_the_row_itself() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE node (id INT PRIMARY KEY, parent INT REFERENCES node(id))",
	)
	.expect("parse");
	let sql: Vec<String> =
		lower_pgsql_ddl_definitions(&stmt).expect("lower").iter().map(ToSql::to_sql).collect();
	let field = sql.iter().find(|s| s.contains("FIELD parent")).expect("the field");
	assert!(field.contains("$value = id"), "{field}");
}

#[test]
fn test_lower_pgsql_foreign_key_refusals() {
	let sql = "CREATE TABLE p (id INT PRIMARY KEY, ref_id SERIAL REFERENCES u(id))";
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let err = lower_pgsql_ddl_definitions(&stmt).unwrap_err();
	assert_eq!(err.pg_sqlstate(), "0A000", "{sql}: {err}");
	assert!(err.to_string().contains("foreign key on the serial column"), "{sql}: {err}");
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE p (id INT PRIMARY KEY, a INT, FOREIGN KEY (zz) REFERENCES u(id))",
	)
	.expect("parse");
	assert_eq!(lower_pgsql_ddl_definitions(&stmt).unwrap_err().pg_sqlstate(), "42703");
}

#[test]
fn test_lower_pgsql_foreign_key_table_constraint() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE comments (
			id SERIAL PRIMARY KEY,
			post_id INT,
			user_id INT,
			body TEXT,
			FOREIGN KEY (post_id) REFERENCES posts(id),
			FOREIGN KEY (user_id) REFERENCES users(id)
		);",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 1 DefineSequence (id) + 4 DefineField + 1 PK Index + 1 column-order: the
	// foreign keys are part of the definitions of their columns.
	assert_eq!(exprs.len(), 8);
	for column in ["post_id", "user_id"] {
		let field = exprs
			.iter()
			.find_map(|e| match e {
				Expr::Define(d) => match &**d {
					DefineStatement::Field(f) if f.name.to_sql() == column => Some(f),
					_ => None,
				},
				_ => None,
			})
			.expect("the column is defined");
		assert!(field.reference.is_some(), "{column}");
		assert!(
			field.field_kind.as_ref().is_some_and(|k| k.to_sql().starts_with("none | record<")),
			"{column}"
		);
	}
}

#[test]
fn test_lower_pgsql_complex_defaults() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE configs (
			id INT PRIMARY KEY,
			is_enabled BOOL DEFAULT true,
			counter INT DEFAULT 0,
			rate FLOAT DEFAULT 1.5,
			tag TEXT DEFAULT 'general'
		);",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 8);

	for expr in &exprs {
		if let Expr::Define(d) = expr
			&& let DefineStatement::Field(f) = &**d
		{
			match f.name.to_sql().as_str() {
				"is_enabled" | "counter" | "rate" | "tag" => {
					assert!(matches!(
						f.default,
						surrealdb_expr::expr::statements::define::DefineDefault::Set(_)
					));
				}
				_ => {}
			}
		}
	}
}

#[test]
fn test_lower_pgsql_add_column_is_nullable_unless_not_null() {
	let field_kind = |sql: &str| {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
		let Expr::Define(d) = &exprs[0] else {
			panic!("Expected Expr::Define");
		};
		let DefineStatement::Field(f) = &**d else {
			panic!("Expected DefineField");
		};
		f.field_kind.clone()
	};
	assert_eq!(
		field_kind("ALTER TABLE users ADD COLUMN phone TEXT;"),
		Some(Kind::either(vec![Kind::None, Kind::Null, Kind::String]))
	);
	assert_eq!(field_kind("ALTER TABLE users ADD COLUMN phone TEXT NOT NULL;"), Some(Kind::String));
}

#[test]
fn test_lower_pgsql_alter_table_multiple_actions() {
	let stmt = surrealdb_pgsql::parse_statement(
		"ALTER TABLE accounts
			ADD COLUMN status VARCHAR(20) DEFAULT 'pending',
			DROP COLUMN IF EXISTS old_status,
			ALTER COLUMN balance TYPE NUMERIC,
			ALTER COLUMN balance SET DEFAULT 0.00,
			ALTER COLUMN user_id SET NOT NULL;",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 5);

	// Action 1: Add column status (DefineField)
	assert!(matches!(&exprs[0], Expr::Define(d) if matches!(&**d, DefineStatement::Field(_))));
	// Action 2: Drop column old_status (RemoveField)
	assert!(matches!(&exprs[1], Expr::Remove(r) if matches!(&**r, RemoveStatement::Field(_))));
	// Action 3: Alter balance type (AlterField: the rest of the field is kept)
	assert!(matches!(&exprs[2], Expr::Alter(_)));
	// Action 4: Set balance default (AlterField: the rest of the field is kept)
	assert!(matches!(&exprs[3], Expr::Alter(_)));
	// Action 5: Set user_id NOT NULL (a check that no row holds NULL, then the AlterField)
	assert!(
		matches!(&exprs[4], Expr::Block(block) if matches!(block.0.last(), Some(Expr::Alter(_))))
	);
}

#[test]
fn test_lower_pgsql_alter_table_constraints() {
	let add_pk = surrealdb_pgsql::parse_statement(
		"ALTER TABLE memberships ADD PRIMARY KEY (user_id, team_id);",
	)
	.expect("parse");
	let exprs_pk = lower_pgsql_ddl_definitions(&add_pk).expect("lower");
	assert_eq!(exprs_pk.len(), 1);
	let Expr::Define(d) = &exprs_pk[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex");
	};
	assert_eq!(
		idx.index,
		surrealdb_expr::expr::index_kind::Index::Uniq {
			nulls_not_distinct: false
		}
	);
	assert_eq!(idx.cols.len(), 2);

	let add_uq =
		surrealdb_pgsql::parse_statement("ALTER TABLE memberships ADD UNIQUE (user_id, role);")
			.expect("parse");
	let exprs_uq = lower_pgsql_ddl_definitions(&add_uq).expect("lower");
	assert_eq!(exprs_uq.len(), 1);
	let Expr::Define(d) = &exprs_uq[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex");
	};
	assert_eq!(
		idx.index,
		surrealdb_expr::expr::index_kind::Index::Uniq {
			nulls_not_distinct: false
		}
	);
	assert_eq!(idx.cols.len(), 2);

	let drop_con = surrealdb_pgsql::parse_statement(
		"ALTER TABLE memberships DROP CONSTRAINT IF EXISTS uq_user_role;",
	)
	.expect("parse");
	let exprs_drop_con = lower_pgsql_ddl_definitions(&drop_con).expect("lower");
	assert_eq!(exprs_drop_con.len(), 1);
	assert!(
		matches!(&exprs_drop_con[0], Expr::Remove(r) if matches!(&**r, RemoveStatement::Index(_)))
	);
}

#[test]
fn test_lower_pgsql_create_index_concurrently() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE INDEX CONCURRENTLY idx_audit_created ON audit_logs (created_at);",
	)
	.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 1);
	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex");
	};
	assert!(idx.concurrently);
	assert_eq!(idx.index, surrealdb_expr::expr::index_kind::Index::Idx);
}

#[test]
fn test_lower_pgsql_create_view_wildcard() {
	let stmt = surrealdb_pgsql::parse_statement("CREATE VIEW v_all_users AS SELECT * FROM users;")
		.expect("parse");

	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 1);
	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Table(t) = &**d else {
		panic!("Expected DefineTable");
	};
	assert!(t.view.is_some());
	let v = t.view.as_ref().unwrap();
	assert_eq!(v.expr, surrealdb_expr::expr::Fields::all());
}

#[test]
fn test_lower_mysql_table_all_datatypes() {
	let stmt = surrealdb_mysql::parse_statement(
		"CREATE TABLE everything (
			c_tiny TINYINT NOT NULL,
			c_small SMALLINT,
			c_med MEDIUMINT,
			c_int INT,
			c_big BIGINT,
			c_float FLOAT,
			c_double DOUBLE,
			c_dec DECIMAL(12,4),
			c_char CHAR(10),
			c_vchar VARCHAR(255),
			c_text TEXT,
			c_ltext LONGTEXT,
			c_bool BOOLEAN,
			c_date DATE,
			c_time TIME,
			c_datetime DATETIME,
			c_ts TIMESTAMP,
			c_year YEAR,
			c_json JSON,
			c_blob BLOB,
			c_bit BIT(1),
			c_enum ENUM('yes', 'no'),
			c_set SET('a', 'b', 'c')
		);",
	)
	.expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 23 DefineField + 1 column-order = 25
	assert_eq!(exprs.len(), 25);
}

#[test]
fn test_lower_mysql_foreign_keys() {
	let stmt = surrealdb_mysql::parse_statement(
		"CREATE TABLE order_entries (
			entry_id INT PRIMARY KEY,
			order_id INT,
			product_id INT NOT NULL,
			CONSTRAINT fk_order FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE CASCADE,
			FOREIGN KEY (product_id) REFERENCES products (id)
		);",
	)
	.expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	// 1 DefineTable + 3 DefineField + 1 PK Index + 1 column-order: a key is declared with its
	// column.
	assert_eq!(exprs.len(), 6);
	let fields = mysql_field_definitions(
		"CREATE TABLE order_entries (entry_id INT PRIMARY KEY, order_id INT, product_id INT NOT NULL, \
		 CONSTRAINT fk_order FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE CASCADE, \
		 FOREIGN KEY (product_id) REFERENCES products (id))",
	);
	let order = fields.iter().find(|f| f.contains("FIELD order_id")).expect("order_id");
	assert!(order.contains("TYPE none | record<orders>"), "{order}");
	assert!(order.contains("REFERENCE ON DELETE CASCADE"), "{order}");
	assert!(order.contains("record::exists"), "{order}");
	assert!(order.contains("violates foreign key constraint \"fk_order\""), "{order}");
	let product = fields.iter().find(|f| f.contains("FIELD product_id")).expect("product_id");
	assert!(product.contains("TYPE record<products>"), "{product}");
	assert!(product.contains("REFERENCE ON DELETE REJECT"), "{product}");
}

#[test]
fn test_lower_mysql_drop_multiple_tables() {
	let stmt =
		surrealdb_mysql::parse_statement("DROP TABLE IF EXISTS t1, t2, t3, t4;").expect("parse");

	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(exprs.len(), 4);
	for (i, expr) in exprs.iter().enumerate() {
		let Expr::Remove(r) = expr else {
			panic!("Expected Expr::Remove");
		};
		let RemoveStatement::Table(t) = &**r else {
			panic!("Expected RemoveTable");
		};
		assert!(t.if_exists);
		assert_eq!(t.name.to_sql(), format!("t{}", i + 1));
	}
}

#[test]
fn test_lower_mysql_database_ddl() {
	let create_stmt =
		surrealdb_mysql::parse_statement("CREATE DATABASE IF NOT EXISTS my_db;").expect("parse");
	let exprs = lower_mysql_ddl_definitions(&create_stmt).expect("lower create db");
	assert_eq!(exprs.len(), 1);
	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Database(db) = &**d else {
		panic!("Expected DefineDatabase");
	};
	assert_eq!(db.name.to_sql(), "my_db");
	assert_eq!(db.kind, DefineKind::IfNotExists);

	let drop_stmt =
		surrealdb_mysql::parse_statement("DROP DATABASE IF EXISTS my_db;").expect("parse");
	let exprs = lower_mysql_ddl_definitions(&drop_stmt).expect("lower drop db");
	assert_eq!(exprs.len(), 1);
	let Expr::Remove(r) = &exprs[0] else {
		panic!("Expected Expr::Remove");
	};
	let RemoveStatement::Database(db) = &**r else {
		panic!("Expected RemoveDatabase");
	};
	assert_eq!(db.name.to_sql(), "my_db");
	assert!(db.if_exists);
}

#[test]
fn a_postgresql_database_is_defined_and_removed_by_name() {
	let lower = |sql: &str| {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions(&stmt)
	};

	let exprs = lower(r#"CREATE DATABASE "tests-migrate-shadowdb""#).expect("lower create db");
	assert_eq!(exprs.len(), 1);
	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Database(db) = &**d else {
		panic!("Expected DefineDatabase");
	};
	assert!(db.name.to_sql().contains("tests-migrate-shadowdb"), "{}", db.name.to_sql());
	assert_eq!(db.kind, DefineKind::Default);

	for (sql, if_exists) in
		[("DROP DATABASE tests", false), ("DROP DATABASE IF EXISTS tests", true)]
	{
		let exprs = lower(sql).expect("lower drop db");
		assert_eq!(exprs.len(), 1);
		let Expr::Remove(r) = &exprs[0] else {
			panic!("Expected Expr::Remove");
		};
		let RemoveStatement::Database(db) = &**r else {
			panic!("Expected RemoveDatabase");
		};
		assert_eq!(db.name.to_sql(), "tests");
		assert_eq!(db.if_exists, if_exists, "{sql}");
	}
}

#[test]
fn a_postgresql_database_option_the_engine_cannot_keep_is_refused() {
	for (sql, refused) in [
		("CREATE DATABASE d ENCODING 'UTF8'", "CREATE DATABASE option ENCODING"),
		("CREATE DATABASE d WITH OWNER = alice", "CREATE DATABASE option OWNER"),
		("CREATE DATABASE d TEMPLATE template0", "CREATE DATABASE option TEMPLATE"),
		("DROP DATABASE d WITH (FORCE)", "DROP DATABASE WITH (FORCE)"),
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions(&stmt).expect_err(sql);
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}");
		assert!(err.to_string().contains(refused), "{sql}: {err}");
	}
}

#[test]
fn test_lower_mysql_index_ddl() {
	let create_idx =
		surrealdb_mysql::parse_statement("CREATE UNIQUE INDEX idx_email ON users (email);")
			.expect("parse");
	let exprs = lower_mysql_ddl_definitions(&create_idx).expect("lower create index");
	assert_eq!(exprs.len(), 2);
	// The table must exist, which the definition of the index does not check.
	assert!(matches!(&exprs[0], Expr::Alter(_)));
	let Expr::Define(d) = &exprs[1] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Index(idx) = &**d else {
		panic!("Expected DefineIndex");
	};
	assert_eq!(idx.name.to_sql(), "idx_email");
	assert_eq!(idx.what.to_sql(), "users");
	assert_eq!(idx.cols.len(), 1);

	let drop_idx =
		surrealdb_mysql::parse_statement("DROP INDEX idx_email ON users;").expect("parse");
	let exprs = lower_mysql_ddl_definitions(&drop_idx).expect("lower drop index");
	assert_eq!(exprs.len(), 1);
	let Expr::Remove(r) = &exprs[0] else {
		panic!("Expected Expr::Remove");
	};
	let RemoveStatement::Index(idx) = &**r else {
		panic!("Expected RemoveIndex");
	};
	assert_eq!(idx.name.to_sql(), "idx_email");
	assert_eq!(idx.what.to_sql(), "users");
}

#[test]
fn test_lower_mysql_view_ddl() {
	let create_view = surrealdb_mysql::parse_statement(
		"CREATE OR REPLACE VIEW active_users AS SELECT id, name FROM users WHERE active = 1;",
	)
	.expect("parse");
	let exprs = lower_mysql_ddl_definitions(&create_view).expect("lower create view");
	assert_eq!(exprs.len(), 1);
	let Expr::Define(d) = &exprs[0] else {
		panic!("Expected Expr::Define");
	};
	let DefineStatement::Table(tbl) = &**d else {
		panic!("Expected DefineTable for view");
	};
	assert_eq!(tbl.name.to_sql(), "active_users");
	assert_eq!(tbl.kind, DefineKind::Overwrite);
	assert!(tbl.view.is_some());

	let drop_view =
		surrealdb_mysql::parse_statement("DROP VIEW IF EXISTS active_users, old_users;")
			.expect("parse");
	let exprs = lower_mysql_ddl_definitions(&drop_view).expect("lower drop view");
	assert_eq!(exprs.len(), 2);
	let Expr::Remove(r) = &exprs[0] else {
		panic!("Expected Expr::Remove");
	};
	let RemoveStatement::Table(tbl) = &**r else {
		panic!("Expected RemoveTable");
	};
	assert_eq!(tbl.name.to_sql(), "active_users");
	assert!(tbl.if_exists);
}

#[test]
fn test_lower_mysql_alter_table() {
	let alter = surrealdb_mysql::parse_statement(
		"ALTER TABLE users ADD COLUMN age INT, DROP COLUMN legacy;",
	)
	.expect("parse");
	let exprs = lower_mysql_ddl_definitions(&alter).expect("lower alter table");
	assert_eq!(exprs.len(), 3);
	// 1: AlterTable (the table must exist)
	assert!(matches!(&exprs[0], Expr::Alter(_)));
	// 2: DefineField (ADD age)
	assert!(matches!(&exprs[1], Expr::Define(d) if matches!(&**d, DefineStatement::Field(_))));
	// 3: RemoveField (DROP legacy)
	assert!(matches!(&exprs[2], Expr::Remove(r) if matches!(&**r, RemoveStatement::Field(_))));
}

/// The `DEFAULT` of the field that the last definition `sql` (a MySQL statement) makes, as
/// SurrealQL.
fn mysql_field_default(sql: &str) -> String {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	let definitions = statements_sql(&lower_mysql_ddl_definitions(&stmt).expect("lower"));
	let field = definitions
		.iter()
		.rfind(|def| def.starts_with("DEFINE FIELD "))
		.expect("a field definition");
	let (_, rest) = field.split_once(" DEFAULT ").unwrap_or_else(|| panic!("{sql}: {field}"));
	rest.split_once(" PERMISSIONS").unwrap_or_else(|| panic!("{sql}: {field}")).0.to_owned()
}

/// The statements that declare the column `c` of `data_type` with the default `default`, in every
/// form MySQL has for it.
fn mysql_column_declarations(data_type: &str, default: &str) -> [String; 4] {
	let column = format!("c {data_type} DEFAULT {default}");
	[
		format!("CREATE TABLE t ({column})"),
		format!("ALTER TABLE t ADD COLUMN {column}"),
		format!("ALTER TABLE t MODIFY COLUMN {column}"),
		format!("ALTER TABLE t CHANGE COLUMN c {column}"),
	]
}

#[test]
fn a_string_default_of_a_mysql_column_is_cast_to_the_kind_the_column_is_declared_as() {
	for (data_type, cast) in [
		("TINYINT", "<i8>"),
		("TINYINT UNSIGNED", "<u8>"),
		("SMALLINT", "<i16>"),
		("MEDIUMINT", "<i32>"),
		("INT", "<i32>"),
		("INT UNSIGNED", "<u32>"),
		("BIGINT", "<int>"),
		("DECIMAL(10,2)", "<decimal>"),
		("FIXED(10,2)", "<decimal>"),
		("NUMERIC(10,2)", "<decimal>"),
		("DOUBLE", "<float>"),
		("FLOAT", "<f32>"),
	] {
		for sql in mysql_column_declarations(data_type, "'1'") {
			let default = mysql_field_default(&sql);
			assert!(default.contains(&format!("{cast} '1'")), "{sql}: {default}");
		}
	}
}

#[test]
fn a_string_default_of_a_mysql_column_that_no_cast_reads_is_kept_as_it_is() {
	for data_type in ["VARCHAR(3)", "TEXT", "ENUM('1','2')", "JSON", "YEAR"] {
		for sql in mysql_column_declarations(data_type, "'1'") {
			assert_eq!(mysql_field_default(&sql), "'1'", "{sql}");
		}
	}
}

#[test]
fn a_default_of_a_mysql_column_that_is_not_a_string_literal_is_not_cast() {
	for sql in mysql_column_declarations("TINYINT", "7") {
		assert_eq!(mysql_field_default(&sql), "7", "{sql}");
	}
}

/// The `(name, flexible)` of every field `exprs` defines.
fn field_flexibility(exprs: &[Expr]) -> Vec<(String, bool)> {
	exprs
		.iter()
		.filter_map(|expr| match expr {
			Expr::Define(define) => match &**define {
				DefineStatement::Field(field) => Some((field.name.to_sql(), field.flexible)),
				DefineStatement::Namespace(_)
				| DefineStatement::Database(_)
				| DefineStatement::Function(_)
				| DefineStatement::Analyzer(_)
				| DefineStatement::Param(_)
				| DefineStatement::Table(_)
				| DefineStatement::Event(_)
				| DefineStatement::Index(_)
				| DefineStatement::User(_)
				| DefineStatement::Model(_)
				| DefineStatement::Access(_)
				| DefineStatement::Config(_)
				| DefineStatement::Api(_)
				| DefineStatement::Bucket(_)
				| DefineStatement::Sequence(_)
				| DefineStatement::Type(_)
				| DefineStatement::Module(_) => None,
			},
			Expr::Literal(_)
			| Expr::Param(_)
			| Expr::Idiom(_)
			| Expr::Table(_)
			| Expr::Mock(_)
			| Expr::Block(_)
			| Expr::Constant(_)
			| Expr::Prefix {
				..
			}
			| Expr::Postfix {
				..
			}
			| Expr::Binary {
				..
			}
			| Expr::FunctionCall(_)
			| Expr::Closure(_)
			| Expr::Break
			| Expr::Continue
			| Expr::Return(_)
			| Expr::Throw(_)
			| Expr::IfElse(_)
			| Expr::Select(_)
			| Expr::Create(_)
			| Expr::Update(_)
			| Expr::Upsert(_)
			| Expr::Delete(_)
			| Expr::Relate(_)
			| Expr::Insert(_)
			| Expr::Remove(_)
			| Expr::Rebuild(_)
			| Expr::Alter(_)
			| Expr::Info(_)
			| Expr::Foreach(_)
			| Expr::Let(_)
			| Expr::Sleep(_)
			| Expr::Explain {
				..
			} => None,
		})
		.collect()
}

#[test]
fn json_columns_of_a_created_table_hold_any_json_value_and_are_not_flexible() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE docs (id INT PRIMARY KEY, a JSONB NOT NULL, b JSON, c JSONB[], d TEXT, e TEXT[]);",
	)
	.expect("parse");
	assert_eq!(
		field_flexibility(&lower_pgsql_ddl_definitions(&stmt).expect("lower")),
		[
			("id".to_string(), false),
			("a".to_string(), false),
			("b".to_string(), false),
			("c".to_string(), false),
			("d".to_string(), false),
			("e".to_string(), false),
		]
	);
	let stmt =
		surrealdb_mysql::parse_statement("CREATE TABLE docs (id INT PRIMARY KEY, a JSON, b TEXT);")
			.expect("parse");
	assert_eq!(
		field_flexibility(&lower_mysql_ddl_definitions(&stmt).expect("lower")),
		[("id".to_string(), false), ("a".to_string(), false), ("b".to_string(), false)]
	);
}

/// The SurrealQL of every statement `exprs` holds.
/// The name and declared `SQL TYPE` text of every field the statement defines, in order.
fn declared_sql_types(exprs: &[Expr]) -> Vec<(String, Option<String>)> {
	exprs
		.iter()
		.filter_map(|expr| match expr {
			Expr::Define(define) => {
				let DefineStatement::Field(field) = &**define else {
					return None;
				};
				Some((field.name.to_sql(), field.sql_type.as_ref().map(|t| t.text.clone())))
			}
			Expr::Alter(alter) => {
				let AlterStatement::Field(field) = &**alter else {
					return None;
				};
				let AlterKind::Set(sql_type) = &field.sql_type else {
					return None;
				};
				Some((field.name.to_sql(), Some(sql_type.text.clone())))
			}
			_ => None,
		})
		.collect()
}

fn declared(name: &str, text: &str) -> (String, Option<String>) {
	(name.to_string(), Some(text.to_string()))
}

#[test]
fn pgsql_columns_carry_their_canonical_declared_type() {
	let create = surrealdb_pgsql::parse_statement(
		"CREATE TABLE t (
			a INT,
			b VARCHAR(255),
			c NUMERIC(10, 2),
			d TIMESTAMP(3) WITH TIME ZONE,
			e INT[][],
			f CHARACTER VARYING(7)
		);",
	)
	.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&create).expect("lower");
	assert_eq!(
		declared_sql_types(&exprs),
		vec![
			declared("a", "int"),
			declared("b", "varchar(255)"),
			declared("c", "numeric(10,2)"),
			declared("d", "timestamp(3) with time zone"),
			declared("e", "int[][]"),
			declared("f", "character varying(7)"),
		]
	);

	let add = surrealdb_pgsql::parse_statement("ALTER TABLE t ADD COLUMN g NUMERIC(5,1);")
		.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&add).expect("lower");
	assert_eq!(declared_sql_types(&exprs), vec![declared("g", "numeric(5,1)")]);

	let retype = surrealdb_pgsql::parse_statement("ALTER TABLE t ALTER COLUMN b TYPE VARCHAR(40);")
		.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&retype).expect("lower");
	assert_eq!(declared_sql_types(&exprs), vec![declared("b", "varchar(40)")]);
}

#[test]
fn mysql_columns_carry_their_canonical_declared_type() {
	let create = surrealdb_mysql::parse_statement(
		"CREATE TABLE m (
			a VARCHAR(20),
			b INT UNSIGNED,
			c DECIMAL(10,2),
			d ENUM('x,y', 'z')
		);",
	)
	.expect("parse");
	let exprs = lower_mysql_ddl_definitions(&create).expect("lower");
	assert_eq!(
		declared_sql_types(&exprs),
		vec![
			declared("a", "varchar(20)"),
			declared("b", "int unsigned"),
			declared("c", "decimal(10,2)"),
			declared("d", "enum('x,y','z')"),
		]
	);

	let modify = surrealdb_mysql::parse_statement("ALTER TABLE m MODIFY COLUMN a VARCHAR(30);")
		.expect("parse");
	let exprs = lower_mysql_ddl_definitions(&modify).expect("lower");
	assert_eq!(declared_sql_types(&exprs), vec![declared("a", "varchar(30)")]);
}

#[test]
fn a_declared_type_that_cannot_be_spelt_is_refused() {
	assert!(super::ddl::mysql_declared_type("varchar(").is_err());
	assert!(super::ddl::mysql_declared_type("   ").is_err());
}

fn statements_sql(exprs: &[Expr]) -> Vec<String> {
	exprs.iter().map(|expr| expr.to_sql()).collect()
}

#[test]
fn serial_and_auto_increment_columns_draw_from_a_sequence_of_their_own() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE gen (id SERIAL PRIMARY KEY, n BIGSERIAL, m INT, d SERIAL DEFAULT 7);",
	)
	.expect("parse");
	let sql = statements_sql(&lower_pgsql_ddl_definitions(&stmt).expect("lower"));
	let defines = |name: &str| sql.iter().filter(|s| s.contains(name)).cloned().collect::<Vec<_>>();
	for column in ["id", "n"] {
		let sequence = format!("gen.{column}");
		let lines = defines(&sequence);
		assert_eq!(lines.len(), 2, "{lines:?}");
		assert!(lines[0].starts_with("DEFINE SEQUENCE OVERWRITE"), "{lines:?}");
		assert!(lines[0].contains("START 1"), "{lines:?}");
		assert!(lines[1].starts_with("DEFINE FIELD"), "{lines:?}");
		assert!(lines[1].contains(&format!("::nextval('{sequence}')")), "{lines:?}");
		assert!(!lines[1].contains("option<"), "a serial column is NOT NULL: {lines:?}");
	}
	assert!(defines("gen.m").is_empty());
	assert!(defines("gen.d").is_empty(), "an explicit DEFAULT is kept");

	let stmt = surrealdb_mysql::parse_statement(
		"CREATE TABLE gen (id INT AUTO_INCREMENT PRIMARY KEY, name TEXT);",
	)
	.expect("parse");
	let sql = statements_sql(&lower_mysql_ddl_definitions(&stmt).expect("lower"));
	assert_eq!(sql.iter().filter(|s| s.contains("gen.id")).count(), 2, "{sql:?}");
	assert!(!sql.iter().any(|s| s.contains("gen.name")), "{sql:?}");
}

fn delete_strategy_of(sql: &str, column: &str) -> ReferenceDeleteStrategy {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	exprs
		.iter()
		.rev()
		.find_map(|e| {
			let Expr::Define(d) = e else {
				return None;
			};
			let DefineStatement::Field(f) = &**d else {
				return None;
			};
			(f.name.to_sql() == column)
				.then(|| f.reference.as_ref().map(|r| r.on_delete.clone()))?
		})
		.expect("the column has a reference")
}

#[test]
fn test_lower_pgsql_foreign_key_on_delete_actions() {
	for (action, expected) in [
		("CASCADE", ReferenceDeleteStrategy::Cascade),
		("SET NULL", ReferenceDeleteStrategy::Unset),
		("NO ACTION", ReferenceDeleteStrategy::Reject),
		("RESTRICT", ReferenceDeleteStrategy::Reject),
	] {
		let column = format!(
			"CREATE TABLE posts (id INT PRIMARY KEY, author_id INT REFERENCES users(id) ON DELETE \
			 {action} ON UPDATE CASCADE)"
		);
		assert_eq!(delete_strategy_of(&column, "author_id"), expected, "{action}");
		let table = format!(
			"CREATE TABLE posts (id INT PRIMARY KEY, author_id INT, FOREIGN KEY (author_id) \
			 REFERENCES users(id) ON UPDATE NO ACTION ON DELETE {action})"
		);
		assert_eq!(delete_strategy_of(&table, "author_id"), expected, "{action}");
	}
	let default = "CREATE TABLE posts (id INT PRIMARY KEY, author_id INT REFERENCES users(id))";
	assert_eq!(delete_strategy_of(default, "author_id"), ReferenceDeleteStrategy::Reject);
}

fn defined_field(sql: &str, column: &str) -> DefineFieldStatement {
	let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	exprs
		.iter()
		.rev()
		.find_map(|e| {
			let Expr::Define(d) = e else {
				return None;
			};
			let DefineStatement::Field(f) = &**d else {
				return None;
			};
			(f.name.to_sql() == column).then(|| (**f).clone())
		})
		.expect("the column is defined")
}

#[test]
fn on_delete_set_default_writes_the_default_of_the_column_when_the_row_it_links_to_goes() {
	for (sql, default) in [
		(
			"CREATE TABLE posts (id INT PRIMARY KEY, author_id INT NOT NULL DEFAULT 2 REFERENCES users(id) ON DELETE SET DEFAULT)",
			true,
		),
		(
			"CREATE TABLE posts (id INT PRIMARY KEY, author_id INT NOT NULL DEFAULT 2, FOREIGN KEY (author_id) REFERENCES users(id) ON DELETE SET DEFAULT)",
			true,
		),
		(
			"ALTER TABLE posts ADD COLUMN author_id INT DEFAULT 2 REFERENCES users(id) ON DELETE SET DEFAULT",
			true,
		),
		(
			"CREATE TABLE posts (id INT PRIMARY KEY, author_id INT REFERENCES users(id) ON DELETE SET DEFAULT)",
			false,
		),
	] {
		let field = defined_field(sql, "author_id");
		let strategy = field.reference.as_ref().expect("a reference").on_delete.clone();
		assert!(
			matches!(strategy, ReferenceDeleteStrategy::Custom(_)),
			"{sql}: {}",
			strategy.to_sql()
		);
		assert_eq!(
			crate::ReferentialAction::of_strategy(&strategy, "author_id"),
			crate::ReferentialAction::SetDefault,
			"{sql}"
		);
		let then = strategy.to_sql();
		let expected = match &field.default {
			DefineDefault::Set(default_expr) => default_expr.to_sql(),
			DefineDefault::Always(_) | DefineDefault::None => "NONE".to_owned(),
		};
		assert_eq!(default, expected != "NONE", "{sql}: {expected}");
		// The default is read once, bound, and the check and the write use the binding.
		if default {
			assert!(then.contains(&format!("LET $assigned = {expected};")), "{sql}: {then}");
			assert!(then.contains("UPDATE $this SET author_id = $assigned"), "{sql}: {then}");
			assert_eq!(then.matches(&expected).count(), 1, "{sql}: {then}");
		} else {
			assert!(then.contains("UPDATE $this SET author_id = NONE"), "{sql}: {then}");
		}
		// A default that is the row being deleted is refused, as PostgreSQL refuses the delete.
		if default {
			let refusal = "THROW 'update or delete on table \"users\" violates foreign key \
			               constraint \"posts_author_id_fkey\" on table \"posts\"'";
			assert!(
				then.contains(&format!("IF $assigned = $reference THEN {refusal}")),
				"{sql}: {then}"
			);
		} else {
			assert!(!then.contains("$reference"), "{sql}: {then}");
		}
	}
}

mod constraints {
	use surrealdb_expr::expr::{Expr, Kind};
	use surrealdb_types::ToSql;

	use super::super::ddl::{lower_pgsql_ddl_definitions_with, lower_pgsql_ddl_with};
	use crate::{
		BinderCatalog, ColumnAssert, ColumnInfo, ColumnShape, EmptyCatalog, ForeignKeyInfo,
		IndexInfo, MemoryCatalog, PlanError, ReferentialAction, StagedCatalog, TableSchema,
	};

	fn index(name: &str, columns: &[&str]) -> IndexInfo {
		IndexInfo {
			name: name.to_owned(),
			columns: columns.iter().map(|c| (*c).to_owned()).collect(),
			unique: true,
			..Default::default()
		}
	}

	fn columns(names: &[&str]) -> Vec<ColumnInfo> {
		names.iter().enumerate().map(|(i, n)| ColumnInfo::new(*n, i)).collect()
	}

	/// `post` has a primary key index, a unique constraint, a plain unique index and a foreign
	/// key; `plain` has only the record id.
	fn catalog() -> MemoryCatalog {
		let post = TableSchema::new("post", columns(&["id", "email", "slug", "author"]))
			.with_schema("public")
			.with_indexes(vec![
				index("post_id_pk", &["id"]),
				index("post_email_uniq", &["email"]),
				index("by_slug", &["slug"]),
			])
			.with_foreign_keys(vec![ForeignKeyInfo::link(
				None,
				"author".to_owned(),
				"user".to_owned(),
				ReferentialAction::NoAction,
			)]);
		let plain = TableSchema::new("plain", columns(&["id", "n"])).with_schema("public");
		MemoryCatalog::new().with_listed_tables(vec![post, plain])
	}

	fn lower(catalog: &MemoryCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
	}

	#[test]
	fn drop_constraint_of_a_unique_constraint_removes_its_index() {
		let sql = lower(&catalog(), "ALTER TABLE post DROP CONSTRAINT post_email_uniq").unwrap();
		assert_eq!(sql, ["REMOVE INDEX post_email_uniq ON post"]);
	}

	#[test]
	fn drop_constraint_of_a_foreign_key_drops_the_reference_and_keeps_the_type() {
		let sql = lower(&catalog(), "ALTER TABLE post DROP CONSTRAINT post_author_fkey").unwrap();
		assert_eq!(sql, ["ALTER FIELD author ON post DROP ASSERT DROP REFERENCE"]);
	}

	#[test]
	fn drop_constraint_of_the_primary_key_removes_the_pk_index_or_is_refused() {
		let sql = lower(&catalog(), "ALTER TABLE post DROP CONSTRAINT post_pkey").unwrap();
		assert_eq!(sql, ["REMOVE INDEX post_id_pk ON post"]);
		let err = lower(&catalog(), "ALTER TABLE plain DROP CONSTRAINT plain_pkey").unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
		assert!(err.to_string().contains("record id"), "{err}");
	}

	#[test]
	fn drop_constraint_of_an_unknown_name_is_undefined_unless_if_exists() {
		for name in ["nope", "by_slug", "post_id_pk"] {
			let err =
				lower(&catalog(), &format!("ALTER TABLE post DROP CONSTRAINT {name}")).unwrap_err();
			assert_eq!(err.pg_sqlstate(), "42704", "{name}: {err}");
			assert_eq!(
				err.to_string(),
				format!("constraint \"{name}\" of relation \"post\" does not exist")
			);
			let sql =
				lower(&catalog(), &format!("ALTER TABLE post DROP CONSTRAINT IF EXISTS {name}"))
					.unwrap();
			assert!(sql.is_empty(), "{name}: {sql:?}");
		}
	}

	#[test]
	fn drop_constraint_of_a_table_the_catalog_does_not_list_names_an_index() {
		let sql = lower(&catalog(), "ALTER TABLE other DROP CONSTRAINT IF EXISTS x").unwrap();
		assert_eq!(sql, ["REMOVE INDEX IF EXISTS x ON other"]);
		let stmt = surrealdb_pgsql::parse_statement("ALTER TABLE post DROP CONSTRAINT x").unwrap();
		let exprs = lower_pgsql_ddl_with(&stmt, &EmptyCatalog).unwrap();
		assert_eq!(
			exprs[0].to_sql(),
			"{ REMOVE INDEX x ON post; IF (INFO FOR DATABASE).tables['__sql_metadata'] != NONE { \
			 DELETE __sql_metadata:['index', 'post', 'x'] RETURN NONE }; NONE; }"
		);
	}

	/// The steps of the one statement that `sql` lowers to.
	fn steps(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = lower_pgsql_ddl_with(&stmt, catalog)?;
		let [Expr::Block(block)] = exprs.as_slice() else {
			panic!("one block was expected: {exprs:?}");
		};
		Ok(block.0.iter().map(Expr::to_sql).collect())
	}

	fn shaped(table: &str, column: &str, kind: Kind, assert: ColumnAssert) -> MemoryCatalog {
		MemoryCatalog::new().with_column_shape(
			table,
			column,
			ColumnShape {
				kind: Some(kind),
				assert,
				has_default: false,
				default: None,
				on_update: None,
				has_reference: false,
			},
		)
	}

	fn nullable(kind: Kind) -> Kind {
		Kind::either(vec![Kind::None, Kind::Null, kind])
	}

	#[test]
	fn add_foreign_key_references_an_existing_link_column() {
		let catalog = MemoryCatalog::new().with_link("post", "author", "user");
		let sql = steps(
			&catalog,
			"ALTER TABLE post ADD CONSTRAINT fk FOREIGN KEY (author) REFERENCES \"user\"(id) ON DELETE CASCADE",
		)
		.unwrap();
		// The rows are checked, then the column is given its reference and assertion.
		assert_eq!(sql.len(), 2, "{sql:?}");
		assert!(sql[0].starts_with("IF array::len((SELECT VALUE id FROM post WHERE"), "{sql:?}");
		assert!(sql[0].contains("THROW"), "{sql:?}");
		assert!(sql[1].starts_with("ALTER FIELD author ON post"), "{sql:?}");
		assert!(sql[1].contains("REFERENCE ON DELETE CASCADE"), "{sql:?}");
		assert!(sql[1].contains("ASSERT $value = NONE OR"), "{sql:?}");
		assert!(!sql[1].contains("TYPE"), "{sql:?}");
	}

	#[test]
	fn add_foreign_key_on_a_scalar_column_converts_the_column_and_its_rows() {
		let catalog = shaped("post", "author", nullable(Kind::Int), ColumnAssert::None);
		let sql = steps(
			&catalog,
			"ALTER TABLE post ADD CONSTRAINT fk FOREIGN KEY (author) REFERENCES \"user\"(id) ON DELETE SET NULL",
		)
		.unwrap();
		assert_eq!(sql.len(), 5, "{sql:#?}");
		// 1. A value that names no row fails the statement before anything changes.
		assert!(sql[0].starts_with("IF array::len((SELECT VALUE id FROM post WHERE"), "{sql:#?}");
		assert!(sql[0].contains("record::exists"), "{sql:#?}");
		assert!(sql[0].contains(r#"violates foreign key constraint "fk""#), "{sql:#?}");
		// 2. The type takes links as well as the column's own values.
		assert_eq!(sql[1], "ALTER FIELD author ON post TYPE none | null | int | record<user>");
		// 3. The rows hold links, and `NULL` is absent.
		assert!(
			sql[2].starts_with("UPDATE post SET author = (IF author = NULL THEN NONE ELSE"),
			"{sql:#?}"
		);
		assert!(sql[2].contains("type::record('user', author)"), "{sql:#?}");
		assert!(sql[2].ends_with("WHERE author != NONE RETURN NONE"), "{sql:#?}");
		// 4. The type narrows to the link, keeping what the rows hold.
		assert!(
			sql[3].starts_with(
				"ALTER FIELD author ON post TYPE none | record<user> MIGRATE EXISTING ROWS AS __sql_fk_author_"
			),
			"{sql:#?}"
		);
		assert!(sql[3].contains(" USING "), "{sql:#?}");
		assert!(sql[3].ends_with("FALLBACK NONE"), "{sql:#?}");
		// 5. The reference and the assertion.
		assert!(
			sql[4].starts_with("ALTER FIELD author ON post ASSERT $value = NONE OR"),
			"{sql:#?}"
		);
		assert!(sql[4].contains("REFERENCE ON DELETE UNSET"), "{sql:#?}");
	}

	#[test]
	fn add_foreign_key_set_default_over_a_link_column_writes_the_default_it_has() {
		let default = Expr::Literal(surrealdb_expr::expr::Literal::Integer(2));
		let catalog = MemoryCatalog::new().with_link("post", "author", "user").with_column_shape(
			"post",
			"author",
			ColumnShape::new(
				Some(Kind::Record(vec![surrealdb_strand::TableName::from("user")])),
				None,
				false,
			)
			.with_default(default),
		);
		let sql = steps(
			&catalog,
			"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id) ON DELETE SET DEFAULT",
		)
		.unwrap();
		assert_eq!(sql.len(), 2, "{sql:#?}");
		assert!(sql[1].contains("REFERENCE ON DELETE THEN"), "{sql:#?}");
		assert!(sql[1].contains("LET $assigned = 2;"), "{sql:#?}");
		assert!(sql[1].contains("UPDATE $this SET author = $assigned"), "{sql:#?}");
		// The default of the column is not stated again: it already is the link.
		assert!(!sql[1].contains("DEFAULT"), "{sql:#?}");

		let without = MemoryCatalog::new().with_link("post", "author", "user");
		let sql = steps(
			&without,
			"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id) ON DELETE SET DEFAULT",
		)
		.unwrap();
		assert!(sql[1].contains("UPDATE $this SET author = NONE"), "{sql:#?}");
	}

	#[test]
	fn add_foreign_key_over_a_scalar_column_with_a_default_keeps_the_default_as_a_link() {
		let catalog = MemoryCatalog::new().with_column_shape(
			"post",
			"author",
			ColumnShape {
				kind: Some(Kind::Int),
				assert: ColumnAssert::NotNull,
				has_default: true,
				default: Some(Expr::Literal(surrealdb_expr::expr::Literal::Integer(2))),
				on_update: None,
				has_reference: false,
			},
		);
		for action in ["SET DEFAULT", "NO ACTION"] {
			let sql = steps(
				&catalog,
				&format!(
					"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id) ON DELETE {action}"
				),
			)
			.unwrap();
			assert_eq!(sql.len(), 5, "{action}: {sql:#?}");
			// The widened type takes the default as the link it names, which the narrowed type
			// keeps.
			assert!(
				sql[1].starts_with("ALTER FIELD author ON post TYPE int | record<user>"),
				"{action}: {sql:#?}"
			);
			assert!(sql[1].ends_with("DEFAULT user:2"), "{action}: {sql:#?}");
			assert!(!sql[3].contains("DEFAULT"), "{action}: {sql:#?}");
			assert_eq!(
				sql[4].contains("REFERENCE ON DELETE THEN"),
				action == "SET DEFAULT",
				"{action}: {sql:#?}"
			);
		}
	}

	#[test]
	fn changing_the_default_of_a_column_whose_foreign_key_sets_it_states_the_action_again() {
		let table = |action| {
			MemoryCatalog::new().with_link("post", "author", "user").with_listed_tables(vec![
				TableSchema::new("post", columns(&["id", "author"]))
					.with_schema("public")
					.with_foreign_keys(vec![ForeignKeyInfo::link(
						None,
						"author".to_owned(),
						"user".to_owned(),
						action,
					)]),
			])
		};
		let set = lower(
			&table(ReferentialAction::SetDefault),
			"ALTER TABLE post ALTER COLUMN author SET DEFAULT 3",
		)
		.unwrap();
		assert_eq!(set.len(), 1, "{set:?}");
		assert!(set[0].contains("REFERENCE ON DELETE THEN"), "{set:?}");
		assert!(set[0].contains("UPDATE $this SET author = "), "{set:?}");
		assert!(set[0].contains("DEFAULT"), "{set:?}");
		let dropped = lower(
			&table(ReferentialAction::SetDefault),
			"ALTER TABLE post ALTER COLUMN author DROP DEFAULT",
		)
		.unwrap();
		assert!(dropped[0].contains("UPDATE $this SET author = NONE"), "{dropped:?}");
		assert!(dropped[0].contains("DROP DEFAULT"), "{dropped:?}");
		// Any other action has nothing to state again.
		for action in
			[ReferentialAction::NoAction, ReferentialAction::Cascade, ReferentialAction::SetNull]
		{
			let sql = lower(&table(action), "ALTER TABLE post ALTER COLUMN author SET DEFAULT 3")
				.unwrap();
			assert!(!sql[0].contains("REFERENCE"), "{action:?}: {sql:?}");
		}
	}

	#[test]
	fn changing_the_default_of_a_column_a_key_of_the_request_sets_states_the_action_again() {
		// The request creates the tables and the key on a database that has no table, so the
		// catalog lists none and only the staged statements know the key.
		let mut staged = StagedCatalog::new(&EmptyCatalog);
		for sql in [
			"CREATE TABLE \"user\" (id integer NOT NULL, PRIMARY KEY (id))",
			"CREATE TABLE post (id integer NOT NULL, author integer NOT NULL DEFAULT 2, PRIMARY KEY (id))",
			"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id) ON DELETE SET DEFAULT",
		] {
			let stmt = surrealdb_pgsql::parse_statement(sql).unwrap();
			staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).unwrap());
		}
		assert_eq!(
			staged.foreign_key_action(None, "post", "author"),
			Some(ReferentialAction::SetDefault)
		);
		assert_eq!(staged.foreign_key_action(None, "post", "id"), None);
		assert_eq!(staged.foreign_key_action(None, "user", "id"), None);
		let stmt =
			surrealdb_pgsql::parse_statement("ALTER TABLE post ALTER COLUMN author SET DEFAULT 3")
				.unwrap();
		let set: Vec<String> = lower_pgsql_ddl_definitions_with(&stmt, &staged)
			.unwrap()
			.iter()
			.map(Expr::to_sql)
			.collect();
		assert_eq!(set.len(), 1, "{set:?}");
		assert!(set[0].contains("REFERENCE ON DELETE THEN"), "{set:?}");
		assert!(set[0].contains("LET $assigned = user:3;"), "{set:?}");
		assert!(set[0].contains("IF $assigned = $reference THEN THROW"), "{set:?}");
		assert!(set[0].contains("UPDATE $this SET author = $assigned"), "{set:?}");
		assert!(set[0].contains("DEFAULT user:3"), "{set:?}");
	}

	#[test]
	fn add_foreign_key_on_a_column_an_index_reads_narrows_without_a_migration() {
		let table = TableSchema::new("post", columns(&["id", "author", "title"]));
		for indexes in [
			vec![index("post_author_key", &["author"])],
			vec![index("post_author_title_key", &["author", "title"])],
			vec![IndexInfo {
				unique: false,
				..index("post_author_idx", &["author"])
			}],
		] {
			let catalog = shaped("post", "author", nullable(Kind::Int), ColumnAssert::None)
				.with_listed_tables(vec![
					table.clone().with_indexes(indexes.clone()),
					TableSchema::new("user", columns(&["id"])),
				]);
			let sql = steps(
				&catalog,
				"ALTER TABLE post ADD CONSTRAINT fk FOREIGN KEY (author) REFERENCES \"user\"(id)",
			)
			.unwrap();
			// The conversion keeps its five steps, and the narrowing migrates nothing.
			assert_eq!(sql.len(), 5, "{indexes:?}: {sql:#?}");
			assert_eq!(sql[3], "ALTER FIELD author ON post TYPE none | record<user>");
			assert!(sql.iter().all(|step| !step.contains("MIGRATE")), "{indexes:?}: {sql:#?}");
		}
	}

	#[test]
	fn add_foreign_key_over_an_index_an_earlier_statement_creates_migrates_nothing() {
		// The request creates the tables and their indexes, on a database that has no table, so
		// the catalog lists none and only the staged statements know the indexes.
		let mut staged = StagedCatalog::new(&EmptyCatalog);
		for sql in [
			"CREATE TABLE badge (id integer NOT NULL, owner_id integer NOT NULL, note integer, PRIMARY KEY (id))",
			"CREATE TABLE pair (a integer NOT NULL, b integer NOT NULL, PRIMARY KEY (a, b))",
			"CREATE UNIQUE INDEX badge_owner_id_key ON badge (owner_id)",
		] {
			let stmt = surrealdb_pgsql::parse_statement(sql).unwrap();
			staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).unwrap());
		}
		for alter in [
			"ALTER TABLE badge ADD FOREIGN KEY (owner_id) REFERENCES \"user\"(id)",
			"ALTER TABLE pair ADD FOREIGN KEY (b) REFERENCES \"user\"(id)",
		] {
			let sql = steps(&staged, alter).unwrap();
			assert_eq!(sql.len(), 5, "{alter}: {sql:#?}");
			assert!(sql.iter().all(|step| !step.contains("MIGRATE")), "{alter}: {sql:#?}");
		}
		// A column no index reads is migrated.
		assert!(!staged.column_indexed(None, "badge", "note"));
		let sql =
			steps(&staged, "ALTER TABLE badge ADD FOREIGN KEY (note) REFERENCES \"user\"(id)")
				.unwrap();
		assert!(sql[3].contains("MIGRATE EXISTING ROWS"), "{sql:#?}");
	}

	#[test]
	fn add_foreign_key_on_a_column_no_index_reads_migrates_its_rows() {
		let table = TableSchema::new("post", columns(&["id", "author", "title"]))
			.with_indexes(vec![index("post_title_key", &["title"])]);
		let catalog = shaped("post", "author", nullable(Kind::Int), ColumnAssert::None)
			.with_listed_tables(vec![table, TableSchema::new("user", columns(&["id"]))]);
		let sql = steps(
			&catalog,
			"ALTER TABLE post ADD CONSTRAINT fk FOREIGN KEY (author) REFERENCES \"user\"(id)",
		)
		.unwrap();
		assert!(sql[3].contains("MIGRATE EXISTING ROWS AS __sql_fk_author_"), "{sql:#?}");
	}

	#[test]
	fn add_foreign_key_on_a_not_null_column_makes_a_required_link() {
		for assert in [ColumnAssert::NotNull, ColumnAssert::None] {
			let kind = if assert == ColumnAssert::NotNull {
				Kind::Int
			} else {
				nullable(Kind::Int)
			};
			let catalog = shaped("post", "author", kind.clone(), assert);
			let sql = steps(
				&catalog,
				"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id)",
			)
			.unwrap();
			assert_eq!(sql.len(), 5, "{sql:#?}");
			// The assertion reads `$value`, so the engine refuses to keep it over a new type.
			assert!(!sql[1].contains("ASSERT $value != NONE"), "{sql:#?}");
			assert!(sql[2].contains("type::record('user', author)"), "{sql:#?}");
			let required = assert == ColumnAssert::NotNull;
			assert_eq!(sql[3].contains("TYPE record<user>"), required, "{sql:#?}");
			assert_eq!(sql[3].contains("FALLBACK user:0"), required, "{sql:#?}");
		}
	}

	#[test]
	fn add_foreign_key_on_a_column_that_cannot_become_a_link_is_refused() {
		let refused = |catalog: MemoryCatalog, reason: &str| {
			let err = lower(
				&catalog,
				"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id)",
			)
			.unwrap_err();
			assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
			assert!(err.to_string().contains(reason), "{err}");
		};
		refused(shaped("post", "author", Kind::Bool, ColumnAssert::None), "integer, text or uuid");
		refused(shaped("post", "author", Kind::Int, ColumnAssert::Other), "assertion of its own");
		refused(
			MemoryCatalog::new().with_column_shape(
				"post",
				"author",
				ColumnShape {
					kind: Some(Kind::Int),
					assert: ColumnAssert::None,
					has_default: true,
					default: None,
					on_update: None,
					has_reference: false,
				},
			),
			"default",
		);
		let err = lower(
			&MemoryCatalog::new(),
			"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id)",
		)
		.unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42703", "{err}");
	}

	#[test]
	fn add_foreign_key_to_the_wrong_table_or_column_is_refused() {
		let catalog = MemoryCatalog::new().with_link("post", "author", "user");
		let err = lower(&catalog, "ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES team(id)")
			.unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
	}

	#[test]
	fn a_table_created_if_not_exists_keeps_the_declaration_of_the_table_that_exists() {
		let create = surrealdb_pgsql::parse_statement(
			"CREATE TABLE IF NOT EXISTS post (id integer PRIMARY KEY, author integer NOT NULL, note text)",
		)
		.unwrap();
		let alter = "ALTER TABLE post ADD FOREIGN KEY (note) REFERENCES \"user\"(id)";
		// The table exists, and its column is a link already.
		let existing = MemoryCatalog::new().with_link("post", "author", "user");
		let mut staged = StagedCatalog::new(&existing);
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		assert_eq!(staged.link_table(None, "post", "author"), Some("user".to_owned()));
		// The table is new: the statement declares the column.
		let mut staged = StagedCatalog::new(&EmptyCatalog);
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		assert_eq!(staged.link_table(None, "post", "author"), None);
		assert!(staged.column_shape(None, "post", "author").is_some());
		assert_eq!(steps(&staged, alter).unwrap().len(), 5);
		staged.stage(
			&lower_pgsql_ddl_with(&surrealdb_pgsql::parse_statement(alter).unwrap(), &staged)
				.unwrap(),
		);
		assert_eq!(staged.link_table(None, "post", "note"), Some("user".to_owned()));
	}

	#[test]
	fn add_foreign_key_over_a_column_of_an_earlier_statement_sees_its_declaration() {
		let create = surrealdb_pgsql::parse_statement(
			"CREATE TABLE post (id integer PRIMARY KEY, author integer NOT NULL)",
		)
		.unwrap();
		let alter = surrealdb_pgsql::parse_statement(
			"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id)",
		)
		.unwrap();
		let mut staged = StagedCatalog::new(&EmptyCatalog);
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		let sql =
			steps(&staged, "ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id)")
				.unwrap();
		assert_eq!(sql.len(), 5, "{sql:#?}");
		assert!(sql[3].contains("TYPE record<user>"), "{sql:#?}");
		// The conversion is itself staged: the column is a link now.
		staged.stage(&lower_pgsql_ddl_with(&alter, &staged).unwrap());
		assert_eq!(staged.link_table(None, "post", "author"), Some("user".to_owned()));
		// A table created again forgets the columns of the one before it.
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		assert_eq!(staged.link_table(None, "post", "author"), None);
	}

	/// `post` and `user` listed, `post.author` already a foreign key to `user`.
	fn listed_with_user() -> MemoryCatalog {
		let tables = vec![
			TableSchema::new("post", columns(&["id", "author", "editor"]))
				.with_schema("public")
				.with_foreign_keys(vec![ForeignKeyInfo::link(
					None,
					"author".to_owned(),
					"user".to_owned(),
					ReferentialAction::NoAction,
				)]),
			TableSchema::new("user", columns(&["id"])).with_schema("public"),
		];
		MemoryCatalog::new().with_listed_tables(tables)
	}

	#[test]
	fn add_foreign_key_over_a_column_of_a_table_outside_the_public_schema_converts_it() {
		// The engine stores the table as `shop.post`, and the catalog describes it by that name.
		let catalog = shaped("shop.post", "author", nullable(Kind::Int), ColumnAssert::None);
		let sql = steps(
			&catalog,
			"ALTER TABLE shop.post ADD CONSTRAINT fk FOREIGN KEY (author) REFERENCES shop.\"user\"(id)",
		)
		.unwrap();
		assert_eq!(sql.len(), 5, "{sql:#?}");
		assert!(sql[3].contains("MIGRATE EXISTING ROWS"), "{sql:#?}");
		assert!(sql[3].contains("shop.user"), "{sql:#?}");
		// A column the catalog does not describe is still undefined there.
		let err = steps(
			&catalog,
			"ALTER TABLE shop.post ADD FOREIGN KEY (editor) REFERENCES shop.\"user\"(id)",
		)
		.unwrap_err();
		assert_eq!(err.to_string(), "column \"shop.post.editor\" does not exist");
	}

	#[test]
	fn add_foreign_key_over_a_column_of_an_earlier_statement_outside_the_public_schema() {
		let mut staged = StagedCatalog::new(&EmptyCatalog);
		let create = surrealdb_pgsql::parse_statement(
			"CREATE TABLE shop.badge (id integer NOT NULL, owner_id integer NOT NULL, PRIMARY KEY (id))",
		)
		.unwrap();
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		let sql = "ALTER TABLE shop.badge ADD FOREIGN KEY (owner_id) REFERENCES shop.\"user\"(id)";
		assert_eq!(steps(&staged, sql).unwrap().len(), 5);
		// The statements after it read the column as the link it now is, and only in its own table.
		let alter = surrealdb_pgsql::parse_statement(sql).unwrap();
		staged.stage(&lower_pgsql_ddl_with(&alter, &staged).unwrap());
		assert_eq!(
			staged.link_table(Some("shop"), "shop.badge", "owner_id").as_deref(),
			Some("shop.user")
		);
		assert_eq!(staged.link_table(None, "badge", "owner_id"), None);
	}

	#[test]
	fn add_foreign_key_to_a_table_that_is_not_listed_is_undefined() {
		let err = lower(
			&listed_with_user(),
			"ALTER TABLE post ADD FOREIGN KEY (editor) REFERENCES missing(id)",
		)
		.unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42P01", "{err}");
	}

	#[test]
	fn add_foreign_key_to_a_column_that_has_one_is_refused() {
		let err = lower(
			&listed_with_user(),
			"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES \"user\"(id)",
		)
		.unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
		assert!(err.to_string().contains("already has a foreign key"), "{err}");
	}

	#[test]
	fn a_column_added_by_the_statement_can_take_its_foreign_key() {
		let sql = lower(
			&MemoryCatalog::new(),
			"ALTER TABLE child ADD COLUMN parent_id INT, \
			 ADD FOREIGN KEY (parent_id) REFERENCES parent(id)",
		)
		.unwrap();
		assert!(sql.len() >= 2, "{sql:#?}");
	}

	#[test]
	fn create_table_foreign_keys_must_name_a_listed_table() {
		let catalog = listed_with_user();
		let err = lower(
			&catalog,
			"CREATE TABLE note (id INT PRIMARY KEY, author INT REFERENCES missing(id))",
		)
		.unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42P01", "{err}");
		for sql in [
			"CREATE TABLE note (id INT PRIMARY KEY, author INT REFERENCES \"user\"(id))",
			"CREATE TABLE node (id INT PRIMARY KEY, parent INT REFERENCES node(id))",
		] {
			assert!(lower(&catalog, sql).is_ok(), "{sql}");
		}
		// A catalog that lists no table accepts every target.
		assert!(
			lower(
				&MemoryCatalog::new(),
				"CREATE TABLE note (id INT PRIMARY KEY, author INT REFERENCES missing(id))"
			)
			.is_ok()
		);
	}

	#[test]
	fn add_column_foreign_keys_must_name_a_listed_table() {
		let err = lower(
			&listed_with_user(),
			"ALTER TABLE post ADD COLUMN reviewer INT REFERENCES missing(id)",
		)
		.unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42P01", "{err}");
		assert!(
			lower(
				&listed_with_user(),
				"ALTER TABLE post ADD COLUMN reviewer INT REFERENCES \"user\"(id)"
			)
			.is_ok()
		);
	}

	#[test]
	fn a_default_set_on_a_link_column_names_the_row_it_links_to() {
		let catalog = MemoryCatalog::new().with_link("post", "author", "user");
		let sql = lower(&catalog, "ALTER TABLE post ALTER COLUMN author SET DEFAULT 1").unwrap();
		assert_eq!(sql.len(), 1);
		assert!(sql[0].contains("user"), "{sql:?}");
		let plain =
			lower(&MemoryCatalog::new(), "ALTER TABLE post ALTER COLUMN n SET DEFAULT 1").unwrap();
		assert!(!plain[0].contains("user"), "{plain:?}");
	}

	#[test]
	fn the_listing_of_an_existing_table_takes_the_constraints_the_request_adds() {
		let base = catalog();
		let mut staged = StagedCatalog::new(&base);
		let alter = surrealdb_pgsql::parse_statement(
			"ALTER TABLE plain ADD COLUMN owner INT REFERENCES post(id)",
		)
		.unwrap();
		staged.stage(&lower_pgsql_ddl_with(&alter, &staged).unwrap());
		let plain = staged.all_tables().into_iter().find(|t| t.name == "plain").unwrap();
		assert_eq!(plain.foreign_keys.len(), 1, "{plain:?}");
		assert_eq!(plain.foreign_keys[0].column, "owner");
		// What the catalog lists for another table is unchanged.
		let post = staged.all_tables().into_iter().find(|t| t.name == "post").unwrap();
		assert_eq!(post.foreign_keys.len(), 1);
	}

	#[test]
	fn an_existing_column_altered_in_a_request_keeps_its_declared_type() {
		let declared = crate::declared_type::DeclaredSqlType::parse(
			surrealdb_expr::expr::statements::define::SqlTypeDialect::PostgreSql,
			"char(5)",
		)
		.unwrap();
		let mut base = shaped("fixed", "code", nullable(Kind::String), ColumnAssert::None)
			.with_column_type("fixed", "code", crate::SqlType::Bpchar);
		base.add_table(TableSchema::new(
			"fixed",
			vec![
				ColumnInfo::new("id", 0),
				ColumnInfo::new("code", 1).with_declared(declared.clone()),
			],
		));
		let mut staged = StagedCatalog::new(&base);
		let alter =
			surrealdb_pgsql::parse_statement("ALTER TABLE fixed ALTER COLUMN code SET NOT NULL")
				.unwrap();
		staged.stage(&lower_pgsql_ddl_with(&alter, &staged).unwrap());
		assert_eq!(staged.column_sql_type(None, "fixed", "code"), Some(declared.clone()));
		assert_eq!(staged.column_type(None, "fixed", "code"), crate::SqlType::Bpchar);
		let fixed = staged.all_tables().into_iter().find(|t| t.name == "fixed").unwrap();
		assert_eq!(fixed.columns[1].declared, Some(declared));
		assert!(!fixed.columns[1].is_nullable);
	}

	#[test]
	fn a_column_dropped_in_a_request_no_longer_names_its_domain() {
		let domain = crate::catalog::DomainType {
			name: "pos".to_owned(),
			id: 1,
			base: Kind::I32,
			base_type: "integer".to_owned(),
			not_null: false,
			default: None,
			checks: Vec::new(),
		};
		let mut base =
			shaped("held", "x", nullable(Kind::Named("pos".to_owned())), ColumnAssert::None)
				.with_domains(vec![domain]);
		base.add_table(TableSchema::new(
			"held",
			vec![ColumnInfo::new("id", 0), ColumnInfo::new("x", 1).with_domain("pos")],
		));
		let stage = |sqls: &[&str]| {
			let mut staged = StagedCatalog::new(&base);
			for sql in sqls {
				let stmt = surrealdb_pgsql::parse_statement(sql).unwrap();
				staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).unwrap());
			}
			staged.domain_type("pos").is_some()
		};
		// A column that names the domain keeps it: the removal is refused when it runs.
		assert!(stage(&["DROP DOMAIN pos"]));
		// Once the column is dropped, nothing names the domain, and the removal takes it.
		assert!(!stage(&["ALTER TABLE held DROP COLUMN x", "DROP DOMAIN pos"]));
		let mut staged = StagedCatalog::new(&base);
		let drop = surrealdb_pgsql::parse_statement("ALTER TABLE held DROP COLUMN x").unwrap();
		staged.stage(&lower_pgsql_ddl_with(&drop, &staged).unwrap());
		assert!(staged.column_shape(None, "held", "x").is_none());
		assert_eq!(staged.column_type(None, "held", "x"), crate::SqlType::Unknown);
		assert_eq!(staged.column_sql_type(None, "held", "x"), None);
	}

	#[test]
	fn the_columns_of_an_existing_table_follow_the_request_that_adds_and_drops_them() {
		let base = catalog();
		let mut staged = StagedCatalog::new(&base);
		for sql in ["ALTER TABLE plain ADD COLUMN extra TEXT", "ALTER TABLE plain DROP COLUMN n"] {
			let stmt = surrealdb_pgsql::parse_statement(sql).unwrap();
			staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).unwrap());
		}
		let plain = staged.all_tables().into_iter().find(|t| t.name == "plain").unwrap();
		assert_eq!(plain.column_names(), ["id", "extra"]);
		assert_eq!(plain.columns[1].ordinal, 1);
		assert_eq!(plain.columns[1].data_type.as_deref(), Some("text"));
	}

	#[test]
	fn dropping_not_null_widens_a_scalar_column_that_refused_null() {
		let catalog = shaped("t", "n", Kind::Int, ColumnAssert::None);
		let sql = lower(&catalog, "ALTER TABLE t ALTER COLUMN n DROP NOT NULL").unwrap();
		assert_eq!(sql.len(), 1);
		assert!(sql[0].contains("TYPE none | null | int"), "{sql:?}");
		let optional = shaped("t", "n", nullable(Kind::Int), ColumnAssert::NotNull);
		let sql = lower(&optional, "ALTER TABLE t ALTER COLUMN n DROP NOT NULL").unwrap();
		assert!(!sql[0].contains("TYPE"), "{sql:?}");
	}

	#[test]
	fn altering_a_column_of_a_table_outside_the_public_schema_reads_its_declaration() {
		// The engine stores the table as `shop.t`, and the catalog describes it by that name.
		let catalog = shaped("shop.t", "n", Kind::Int, ColumnAssert::None);
		let sql = lower(&catalog, "ALTER TABLE shop.t ALTER COLUMN n DROP NOT NULL").unwrap();
		assert_eq!(sql.len(), 1);
		assert!(sql[0].contains("TYPE none | null | int"), "{sql:?}");
		// A column that refuses NULL still refuses it after its type changes.
		let sql = lower(&catalog, "ALTER TABLE shop.t ALTER COLUMN n TYPE BIGINT").unwrap();
		assert_eq!(sql.len(), 1);
		assert!(sql[0].contains("TYPE int"), "{sql:?}");
		assert!(!sql[0].contains("none | null"), "{sql:?}");
	}

	#[test]
	fn a_foreign_key_that_would_not_name_the_id_or_would_repeat_is_refused() {
		let others = MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new("parent", columns(&["id", "code"]))
				.with_schema("public")
				.with_indexes(vec![index("parent_code_pk", &["code"])]),
			TableSchema::new("child", columns(&["id", "p"])).with_schema("public"),
		]);
		let err =
			lower(&others, "ALTER TABLE child ADD FOREIGN KEY (p) REFERENCES parent").unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
		let stmt = surrealdb_pgsql::parse_statement(
			"CREATE TABLE t (id INT PRIMARY KEY, x INT REFERENCES a(id) REFERENCES b(id))",
		)
		.unwrap();
		let err = lower_pgsql_ddl_definitions_with(&stmt, &MemoryCatalog::new()).unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
	}

	#[test]
	fn a_self_reference_to_a_renamed_record_id_primary_key_uses_a_link_and_composite_is_refused() {
		let stmt = surrealdb_pgsql::parse_statement(
			"CREATE TABLE node (code INT PRIMARY KEY, parent INT REFERENCES node)",
		)
		.unwrap();
		let lowered = lower_pgsql_ddl_definitions_with(&stmt, &listed_with_user()).unwrap();
		let sql: Vec<String> = lowered.iter().map(ToSql::to_sql).collect();
		assert!(sql.iter().any(|s| s.contains("record<node>")), "{sql:?}");

		let composite = surrealdb_pgsql::parse_statement(
			"CREATE TABLE node (a INT, b INT, PRIMARY KEY (a, b), parent INT REFERENCES node)",
		)
		.unwrap();
		let err = lower_pgsql_ddl_definitions_with(&composite, &listed_with_user()).unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
	}

	#[test]
	fn conditional_creations_stage_what_the_catalog_proves_absent() {
		let base = listed_with_user();
		let mut staged = StagedCatalog::new(&base);
		for sql in [
			"CREATE TABLE IF NOT EXISTS fresh (id INT PRIMARY KEY)",
			"CREATE TABLE IF NOT EXISTS post (id INT PRIMARY KEY, other TEXT)",
		] {
			let stmt = surrealdb_pgsql::parse_statement(sql).unwrap();
			staged.stage(&lower_pgsql_ddl_with(&stmt, &staged).unwrap());
		}
		let names: Vec<String> = staged.all_tables().into_iter().map(|t| t.name).collect();
		assert!(names.contains(&"fresh".to_owned()), "{names:?}");
		let post = staged.all_tables().into_iter().find(|t| t.name == "post").unwrap();
		// The existing table keeps its columns; a column the conditional definition adds joins
		// them.
		assert_eq!(post.column_names()[..3], ["id", "author", "editor"]);
	}

	#[test]
	fn an_altered_foreign_key_reaches_the_listing_of_the_next_statement() {
		let base = listed_with_user();
		let mut staged = StagedCatalog::new(&base);
		let drop =
			surrealdb_pgsql::parse_statement("ALTER TABLE post DROP CONSTRAINT post_author_fkey")
				.unwrap();
		staged.stage(&lower_pgsql_ddl_with(&drop, &staged).unwrap());
		let post = staged.all_tables().into_iter().find(|t| t.name == "post").unwrap();
		assert!(post.foreign_keys.is_empty(), "{:?}", post.foreign_keys);
	}

	#[test]
	fn the_listing_of_a_table_the_request_creates_carries_its_constraints() {
		let create = surrealdb_pgsql::parse_statement(
			"CREATE TABLE fresh (id serial PRIMARY KEY, email TEXT UNIQUE, author INT REFERENCES \"user\"(id) ON DELETE CASCADE)",
		)
		.unwrap();
		let base = listed_with_user();
		let mut staged = StagedCatalog::new(&base);
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		let fresh = staged.all_tables().into_iter().find(|t| t.name == "fresh").unwrap();
		assert_eq!(
			fresh.foreign_keys,
			[ForeignKeyInfo::link(
				None,
				"author".to_owned(),
				"user".to_owned(),
				ReferentialAction::Cascade
			)]
		);
		assert!(fresh.indexes.iter().any(|index| index.unique && index.columns == ["email"]));
		assert!(fresh.columns[0].sequence.is_some(), "{:?}", fresh.columns);
	}

	#[test]
	fn the_listings_follow_the_tables_the_request_creates_and_removes() {
		let create =
			surrealdb_pgsql::parse_statement("CREATE TABLE fresh (id INT, n INT)").unwrap();
		let drop = surrealdb_pgsql::parse_statement("DROP TABLE plain").unwrap();
		let base = catalog();
		let mut staged = StagedCatalog::new(&base);
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		staged.stage(&lower_pgsql_ddl_with(&drop, &staged).unwrap());
		let names: Vec<String> = staged.all_tables().into_iter().map(|t| t.name).collect();
		assert_eq!(names, ["post", "fresh"]);
		let fresh = staged.all_tables().into_iter().find(|t| t.name == "fresh").unwrap();
		assert_eq!(fresh.column_names(), ["id", "n"]);
	}

	#[test]
	fn an_alteration_of_the_assertion_keeps_the_rest_of_the_column_for_the_next_statement() {
		let base = shaped("post", "author", Kind::Int, ColumnAssert::None);
		let mut staged = StagedCatalog::new(&base);
		let alter =
			surrealdb_pgsql::parse_statement("ALTER TABLE post ALTER COLUMN author SET NOT NULL")
				.unwrap();
		staged.stage(&lower_pgsql_ddl_with(&alter, &staged).unwrap());
		let shape = staged.column_shape(None, "post", "author").unwrap();
		assert_eq!(shape.assert, ColumnAssert::NotNull);
		assert_eq!(shape.kind, Some(Kind::Int));
	}
}
#[test]
fn test_pgsql_time_zone_suffix_names_the_type() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE t (a TIMESTAMP(3) WITH TIME ZONE, b TIME WITHOUT TIME ZONE, c TIMESTAMP WITH TIME ZONE[])",
	)
	.expect("parse pgsql");
	let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
		panic!("Expected CreateTable");
	};
	assert_eq!(map_pgsql_type(&ct.columns[0].data_type), Kind::Datetime);
	assert_eq!(map_pgsql_type(&ct.columns[1].data_type), Kind::Time);
	assert_eq!(
		map_pgsql_type(&ct.columns[2].data_type),
		Kind::Array(Box::new(Kind::Datetime), None)
	);
	assert!(
		surrealdb_pgsql::parse_statement("CREATE TABLE t (a TIMESTAMP WITH TIMEZONE)").is_err()
	);
}

#[test]
fn test_pgsql_temporal_type_map() {
	let kind_of = |ty: &str| -> Kind {
		let stmt = surrealdb_pgsql::parse_statement(&format!("CREATE TABLE t (a {ty})"))
			.expect("parse pgsql");
		let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
			panic!("Expected CreateTable");
		};
		map_pgsql_type(&ct.columns[0].data_type)
	};
	for (ty, want) in [
		("date", Kind::Date),
		("time", Kind::Time),
		("time without time zone", Kind::Time),
		("timetz", Kind::Time),
		("time with time zone", Kind::Time),
		("timestamp", Kind::Timestamp),
		("timestamp without time zone", Kind::Timestamp),
		("timestamp(3)", Kind::Timestamp),
		("timestamptz", Kind::Datetime),
		("timestamp with time zone", Kind::Datetime),
		("interval", Kind::Interval),
		("interval[]", Kind::Array(Box::new(Kind::Interval), None)),
	] {
		assert_eq!(kind_of(ty), want, "{ty}");
	}
}

#[test]
fn test_pgsql_sized_type_map() {
	let kind_of = |ty: &str| -> Kind {
		let stmt = surrealdb_pgsql::parse_statement(&format!("CREATE TABLE t (a {ty})"))
			.expect("parse pgsql");
		let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
			panic!("Expected CreateTable");
		};
		map_pgsql_type(&ct.columns[0].data_type)
	};
	for (ty, want) in [
		("smallint", Kind::I16),
		("int2", Kind::I16),
		("smallserial", Kind::I16),
		("serial2", Kind::I16),
		("integer", Kind::I32),
		("int", Kind::I32),
		("int4", Kind::I32),
		("serial", Kind::I32),
		("serial4", Kind::I32),
		("bigint", Kind::Int),
		("int8", Kind::Int),
		("bigserial", Kind::Int),
		("serial8", Kind::Int),
		("real", Kind::F32),
		("float4", Kind::F32),
		("float8", Kind::Float),
		("double precision", Kind::Float),
		("float", Kind::Float),
		("float(24)", Kind::F32),
		("float(53)", Kind::Float),
		("integer[]", Kind::Array(Box::new(Kind::I32), None)),
		("real[]", Kind::Array(Box::new(Kind::F32), None)),
	] {
		assert_eq!(kind_of(ty), want, "{ty}");
	}
}

#[test]
fn test_pgsql_multidimensional_array_map() {
	let kind_of = |ty: &str| -> Kind {
		let stmt = surrealdb_pgsql::parse_statement(&format!("CREATE TABLE t (a {ty})"))
			.expect("parse pgsql");
		let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
			panic!("Expected CreateTable");
		};
		map_pgsql_type(&ct.columns[0].data_type)
	};
	let array = |kind: Kind| Kind::Array(Box::new(kind), None);
	// One array level per dimension, and a bound in the brackets does not change the kind.
	assert_eq!(kind_of("int[][]"), array(array(Kind::I32)));
	assert_eq!(kind_of("int[3][]"), array(array(Kind::I32)));
	assert_eq!(kind_of("int[2][3][]"), array(array(array(Kind::I32))));
	assert_eq!(kind_of("text[][]"), array(array(Kind::String)));
	assert_eq!(kind_of("int[]"), array(Kind::I32));
	assert_eq!(kind_of("int[3]"), array(Kind::I32));
	assert_eq!(kind_of("int"), Kind::I32);
}

#[test]
fn a_column_with_two_foreign_keys_is_refused() {
	for sql in [
		"CREATE TABLE t (id INT PRIMARY KEY, x INT REFERENCES a(id), FOREIGN KEY (x) REFERENCES b(id))",
		"CREATE TABLE t (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES a(id), FOREIGN KEY (x) REFERENCES b(id))",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions(&stmt).unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}: {err}");
	}
}

#[test]
fn lowers_enum_type_statements() {
	use surrealdb_expr::expr::statements::AlterStatement;
	use surrealdb_expr::expr::statements::alter::{AlterTypeAction, EnumPosition};
	use surrealdb_expr::expr::statements::define::union_labels;

	let create =
		surrealdb_pgsql::parse_statement("CREATE TYPE mood AS ENUM ('sad', 'ok')").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&create).expect("lower create type");
	let define = defined_type(&exprs);
	assert_eq!(define.name.as_str(), "mood");
	assert_eq!(union_labels(&define.body), Some(vec!["sad".to_owned(), "ok".to_owned()]));

	let alter = surrealdb_pgsql::parse_statement("ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'")
		.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&alter).expect("lower alter type");
	let [Expr::Alter(alter)] = exprs.as_slice() else {
		panic!("expected one alteration, got {exprs:?}");
	};
	let AlterStatement::Type(alter) = &**alter else {
		panic!("expected ALTER TYPE");
	};
	assert_eq!(
		alter.actions,
		[AlterTypeAction::AddValue {
			value: "meh".to_owned(),
			position: Some(EnumPosition::Before("ok".to_owned())),
			if_not_exists: false,
		}]
	);

	let drop = surrealdb_pgsql::parse_statement("DROP TYPE IF EXISTS mood").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&drop).expect("lower drop type");
	assert!(matches!(
		exprs.as_slice(),
		[Expr::Remove(r)] if matches!(&**r, RemoveStatement::Type(e) if e.if_exists)
	));
}

/// The type a lowering defines, from its only definition.
fn defined_type(exprs: &[Expr]) -> &surrealdb_expr::expr::statements::define::DefineTypeStatement {
	exprs
		.iter()
		.find_map(|expr| match expr {
			Expr::Define(define) => match &**define {
				DefineStatement::Type(ty) => Some(ty),
				_ => None,
			},
			_ => None,
		})
		.unwrap_or_else(|| panic!("no type defined in {exprs:?}"))
}

#[test]
fn lowers_create_domain_to_a_type_definition() {
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE DOMAIN posint AS integer NOT NULL DEFAULT 1 CHECK (value > 0) CONSTRAINT small CHECK (VALUE < 100) CHECK (value <> 7)",
	)
	.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	let ty = defined_type(&exprs);
	assert_eq!(ty.name.as_str(), "posint");
	assert_eq!(ty.kind, DefineKind::Default);
	assert_eq!(ty.body, Kind::I32);
	assert_eq!(ty.default, Some(Expr::Literal(surrealdb_expr::expr::Literal::Integer(1))));
	assert_eq!(ty.sql_type.as_deref(), Some("integer"));
	let names: Vec<_> = ty.asserts.iter().map(|c| c.name.as_deref()).collect();
	// A check declared with no name takes PostgreSQL's `<domain>_check`, numbered once taken.
	assert_eq!(names, [Some("posint_check"), Some("small"), Some("posint_check1")]);
	assert!(ty.asserts[1].check.to_sql().contains("$value < 100"));

	// A domain that is not NOT NULL admits NONE and NULL.
	let stmt = surrealdb_pgsql::parse_statement("CREATE DOMAIN maybe AS text").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert_eq!(defined_type(&exprs).body, Kind::either(vec![Kind::None, Kind::Null, Kind::String]));
}

#[test]
fn a_domain_constant_default_is_stored_as_the_value_its_base_type_is_assigned() {
	for (sql, default) in [
		("CREATE DOMAIN d AS text DEFAULT 1", "'1'"),
		("CREATE DOMAIN d AS text DEFAULT true", "'true'"),
		("CREATE DOMAIN d AS integer DEFAULT 2.5", "3"),
		("CREATE DOMAIN d AS integer DEFAULT -2.5", "-3"),
		("CREATE DOMAIN d AS smallint DEFAULT '7'", "7"),
		("CREATE DOMAIN d AS boolean DEFAULT 'yes'", "true"),
		("CREATE DOMAIN d AS numeric(5,2) DEFAULT -1.235", "-1.24dec"),
		("CREATE DOMAIN d AS double precision DEFAULT 1", "1f"),
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
		let lowered = defined_type(&exprs).default.as_ref().map(ToSql::to_sql);
		assert_eq!(lowered.as_deref(), Some(default), "{sql}");
	}
	for (sql, code, message) in [
		("CREATE DOMAIN d AS smallint DEFAULT 100000", "22003", "smallint out of range"),
		("CREATE DOMAIN d AS integer DEFAULT -3000000000", "22003", "integer out of range"),
		(
			"CREATE DOMAIN d AS smallint DEFAULT '100000'",
			"22003",
			"value \"100000\" is out of range for type smallint",
		),
		("CREATE DOMAIN d AS numeric(3,1) DEFAULT 100", "22003", "numeric field overflow"),
		("CREATE DOMAIN d AS real DEFAULT 1e100", "22003", "value out of range: overflow"),
		(
			"CREATE DOMAIN d AS boolean DEFAULT -1",
			"42804",
			"column \"d\" is of type boolean but default expression is of type integer",
		),
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions(&stmt).unwrap_err();
		assert_eq!((err.pg_sqlstate(), err.to_string().as_str()), (code, message), "{sql}");
	}
}

#[test]
fn a_domain_expression_default_of_another_type_family_is_refused() {
	for (sql, found) in [
		("CREATE DOMAIN d AS integer DEFAULT now()", "timestamp with time zone"),
		("CREATE DOMAIN d AS boolean DEFAULT 1 + 2", "integer"),
		("CREATE DOMAIN d AS timestamptz DEFAULT 1 + 2", "integer"),
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions(&stmt).unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42804", "{sql}");
		assert!(
			err.to_string().ends_with(&format!("default expression is of type {found}")),
			"{sql}: {err}"
		);
	}
	for sql in [
		"CREATE DOMAIN d AS timestamptz DEFAULT now()",
		"CREATE DOMAIN d AS text DEFAULT now()",
		"CREATE DOMAIN d AS numeric DEFAULT 1 + 2",
		"CREATE DOMAIN d AS date DEFAULT now()",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions(&stmt).expect(sql);
	}
}

#[test]
fn refuses_a_domain_over_a_user_type_and_a_composite_attribute_of_a_domain() {
	let catalog = crate::catalog::MemoryCatalog::new().with_domains(vec![posint_domain()]);
	for (sql, code) in [
		("CREATE DOMAIN d AS posint", "0A000"),
		("CREATE TYPE pair AS (a posint, b text)", "0A000"),
		("CREATE TYPE pair AS (a int, a text)", "42701"),
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog).unwrap_err();
		assert_eq!(err.pg_sqlstate(), code, "{sql}: {err}");
	}
}

#[test]
fn lowers_create_type_of_a_composite_to_an_object_of_nullable_attributes() {
	use std::collections::BTreeMap;

	use surrealdb_expr::expr::KindLiteral;
	use surrealdb_strand::Strand;

	let stmt = surrealdb_pgsql::parse_statement("CREATE TYPE address AS (street text, zip int)")
		.expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	let ty = defined_type(&exprs);
	assert_eq!(
		ty.body,
		Kind::Literal(KindLiteral::Object(BTreeMap::from([
			(Strand::from("street"), Kind::either(vec![Kind::None, Kind::Null, Kind::String])),
			(Strand::from("zip"), Kind::either(vec![Kind::None, Kind::Null, Kind::I32])),
		])))
	);
	// The declared types keep the attributes' order, which an object does not.
	let sql_type = ty.sql_type.as_deref().expect("sql type");
	assert!(sql_type.starts_with("(street "), "{sql_type}");
}

#[test]
fn alter_domain_redefines_the_type() {
	let lower = |sql: &str| {
		let catalog = crate::catalog::MemoryCatalog::new().with_domains(vec![posint_domain()]);
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog)
	};

	// A new check overwrites the definition, and no column is restated.
	let exprs =
		lower("ALTER DOMAIN posint ADD CONSTRAINT not_seven CHECK (VALUE <> 7)").expect("lower");
	assert_eq!(exprs.len(), 1, "{exprs:?}");
	let ty = defined_type(&exprs);
	assert_eq!(ty.kind, DefineKind::Overwrite);
	assert_eq!(ty.asserts.len(), 2);

	let exprs = lower("ALTER DOMAIN posint SET DEFAULT 3").expect("lower");
	assert_eq!(
		defined_type(&exprs).default,
		Some(Expr::Literal(surrealdb_expr::expr::Literal::Integer(3)))
	);

	let exprs = lower("ALTER DOMAIN posint DROP NOT NULL").expect("lower");
	assert_eq!(defined_type(&exprs).body, Kind::either(vec![Kind::None, Kind::Null, Kind::I32]));

	// Errors are PostgreSQL's.
	for (sql, code) in [
		("ALTER DOMAIN nope SET NOT NULL", "42704"),
		("ALTER DOMAIN posint DROP CONSTRAINT nope", "42704"),
		("ALTER DOMAIN posint ADD CONSTRAINT positive CHECK (VALUE > 1)", "42710"),
	] {
		let err = lower(sql).unwrap_err();
		assert_eq!(err.pg_sqlstate(), code, "{sql}: {err}");
	}
	assert!(lower("ALTER DOMAIN posint DROP CONSTRAINT IF EXISTS nope").expect("lower").is_empty());
}

#[test]
fn drop_domain_removes_the_type() {
	let stmt = surrealdb_pgsql::parse_statement("DROP DOMAIN IF EXISTS posint").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&stmt).expect("lower");
	assert!(matches!(
		exprs.as_slice(),
		[Expr::Remove(r)] if matches!(&**r, RemoveStatement::Type(t)
			if t.if_exists && t.name.as_str() == "posint" && t.object == Some(SqlTypeObject::Domain))
	));
}

#[test]
fn a_column_of_an_enum_type_names_the_type() {
	let catalog = crate::MemoryCatalog::new().with_enums(vec![crate::EnumType::declared(
		"mood",
		0,
		&["sad".to_owned(), "ok".to_owned()],
	)]);
	let create = surrealdb_pgsql::parse_statement("CREATE TABLE p (id int, m mood NOT NULL)")
		.expect("parse");
	let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&create, &catalog).expect("lower");
	assert_eq!(field_named(&exprs, "m").field_kind, Some(Kind::Named("mood".to_owned())));
}

#[test]
fn a_type_named_like_a_builtin_kind_is_held_under_a_name_that_reads_back_as_the_type() {
	use surrealdb_expr::expr::statements::alter::AlterTypeAction;
	use surrealdb_types::ToSql;

	let create =
		surrealdb_pgsql::parse_statement("CREATE TYPE \"Enum\" AS ENUM ('A', 'B')").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&create).expect("lower create type");
	assert_eq!(defined_type(&exprs).name.as_str(), "Enum$");

	let catalog = crate::MemoryCatalog::new().with_enums(vec![crate::EnumType::declared(
		"Enum$",
		0,
		&["A".to_owned(), "B".to_owned()],
	)]);
	let table = surrealdb_pgsql::parse_statement(
		"CREATE TABLE p (id int, m \"Enum\" NOT NULL, n \"Enum\"[])",
	)
	.expect("parse");
	let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&table, &catalog).expect("lower");
	assert_eq!(field_named(&exprs, "m").field_kind, Some(Kind::Named("Enum$".to_owned())));
	for column in ["m", "n"] {
		let kind = field_named(&exprs, column).field_kind.clone().expect("a kind");
		let text = kind.to_sql();
		assert_eq!(
			surrealdb_expr::parser::kind_for_definition(&text).expect(&text),
			kind,
			"{column}: {text}"
		);
	}

	let alter =
		surrealdb_pgsql::parse_statement("ALTER TYPE \"Enum\" ADD VALUE 'C'").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&alter).expect("lower alter type");
	let [Expr::Alter(alter)] = exprs.as_slice() else {
		panic!("expected one alteration, got {exprs:?}");
	};
	let surrealdb_expr::expr::statements::AlterStatement::Type(alter) = &**alter else {
		panic!("expected ALTER TYPE");
	};
	assert_eq!(alter.name.as_str(), "Enum$");
	assert!(matches!(alter.actions.as_slice(), [AlterTypeAction::AddValue { .. }]));

	let drop = surrealdb_pgsql::parse_statement("DROP TYPE \"Enum\"").expect("parse");
	let exprs = lower_pgsql_ddl_definitions(&drop).expect("lower drop type");
	assert!(matches!(
		exprs.as_slice(),
		[Expr::Remove(r)] if matches!(&**r, RemoveStatement::Type(t) if t.name.as_str() == "Enum$")
	));
}

#[test]
fn a_column_of_a_multidimensional_enum_array_holds_the_enum_at_every_level() {
	let catalog = crate::MemoryCatalog::new().with_enums(vec![crate::EnumType::declared(
		"mood",
		0,
		&["sad".to_owned(), "ok".to_owned()],
	)]);
	let create =
		surrealdb_pgsql::parse_statement("CREATE TABLE p (id int, m mood[][])").expect("parse");
	let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&create, &catalog).expect("lower");
	let kind = field_named(&exprs, "m").field_kind.clone();
	let element = Kind::Named("mood".to_owned());
	let nested = Kind::Array(Box::new(Kind::Array(Box::new(element), None)), None);
	let Some(Kind::Either(members)) = kind else {
		panic!("expected an optional kind, found {kind:?}");
	};
	assert!(members.contains(&nested), "{members:?}");
}

#[test]
fn mysql_enum_and_set_columns_keep_their_members() {
	let labels = vec!["a".to_owned(), "it's".to_owned()];
	assert_eq!(map_mysql_type("enum('a', 'it''s')"), Kind::Enum(labels.clone()));
	assert_eq!(map_mysql_type("set('a', 'it''s')"), Kind::Set(Box::new(Kind::Enum(labels)), None));
	let members = (0..65).map(|i| format!("'m{i}'")).collect::<Vec<_>>().join(", ");
	assert!(super::ddl::check_mysql_set_limit(&format!("set({members})")).is_err());
	assert!(super::ddl::check_mysql_set_limit("set('a', 'b')").is_ok());
}

/// The field definition `name` in `exprs`, the statements a lowering runs.
fn field_named<'a>(
	exprs: &'a [Expr],
	name: &str,
) -> &'a surrealdb_expr::expr::statements::define::DefineFieldStatement {
	exprs
		.iter()
		.find_map(|expr| match expr {
			Expr::Define(define) => match &**define {
				DefineStatement::Field(field) if field.name.to_sql() == name => Some(&**field),
				_ => None,
			},
			_ => None,
		})
		.unwrap_or_else(|| panic!("no field {name} in {exprs:?}"))
}

/// The domain `posint`: an integer that refuses NULL, defaults to 1, and must be positive.
fn posint_domain() -> crate::catalog::DomainType {
	crate::catalog::DomainType {
		name: "posint".to_owned(),
		id: 1,
		base: Kind::I32,
		base_type: "integer".to_owned(),
		not_null: true,
		default: Some(Expr::Literal(surrealdb_expr::expr::Literal::Integer(1))),
		checks: vec![crate::catalog::DomainCheck {
			name: Some("positive".to_owned()),
			check: super::ddl::lower_pgsql_domain_check(
				&surrealdb_pgsql::parse_expr("VALUE > 0").expect("parse"),
			)
			.expect("lower"),
		}],
	}
}

#[test]
fn lowers_a_domain_check_over_the_bound_value() {
	let check = super::ddl::lower_pgsql_domain_check(
		&surrealdb_pgsql::parse_expr("value > 0").expect("parse"),
	)
	.expect("lower");
	assert!(check.to_sql().contains("$value > 0"), "{}", check.to_sql());
}

#[test]
fn a_domain_column_names_the_domain() {
	let catalog = crate::catalog::MemoryCatalog::new().with_domains(vec![posint_domain()]);
	let stmt = surrealdb_pgsql::parse_statement(
		"CREATE TABLE t (id INT PRIMARY KEY, n posint, m posint DEFAULT 5)",
	)
	.expect("parse");
	let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog).expect("lower");

	// The type holds the domain's constraints and default, so the column states none of them.
	let n = field_named(&exprs, "n");
	assert_eq!(n.field_kind, Some(Kind::Named("posint".to_owned())));
	assert_eq!(n.assert, None);
	assert_eq!(n.default, DefineDefault::None);

	// A column's own DEFAULT is its own.
	let m = field_named(&exprs, "m");
	assert_eq!(
		m.default,
		DefineDefault::Set(Expr::Literal(surrealdb_expr::expr::Literal::Integer(5)))
	);

	// ALTER TABLE ADD COLUMN names the domain too, and a column's own NOT NULL is its assertion.
	let stmt = surrealdb_pgsql::parse_statement("ALTER TABLE t ADD COLUMN k posint NOT NULL")
		.expect("parse");
	let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog).expect("lower");
	let k = field_named(&exprs, "k");
	assert_eq!(k.field_kind, Some(Kind::Named("posint".to_owned())));
}

#[test]
fn a_composite_column_names_the_composite_type() {
	let catalog =
		crate::catalog::MemoryCatalog::new().with_composites(vec![crate::catalog::CompositeType {
			name: "address".to_owned(),
			id: 1,
			fields: vec![("street".to_owned(), Kind::String), ("zip".to_owned(), Kind::I32)],
			declared: Vec::new(),
		}]);
	let stmt =
		surrealdb_pgsql::parse_statement("CREATE TABLE t (id INT PRIMARY KEY, a address NOT NULL)")
			.expect("parse");
	let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog).expect("lower");
	assert_eq!(field_named(&exprs, "a").field_kind, Some(Kind::Named("address".to_owned())));
}

#[test]
fn refuses_domain_arrays_and_foreign_keys() {
	let catalog = crate::catalog::MemoryCatalog::new().with_domains(vec![posint_domain()]);
	for sql in [
		"CREATE TABLE t (id INT PRIMARY KEY, n posint[])",
		"CREATE TABLE t (id INT PRIMARY KEY, n posint REFERENCES u(id))",
		"ALTER TABLE t ADD COLUMN n posint[]",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog).unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{sql}: {err}");
	}
}

#[test]
fn drop_type_removes_the_type_of_any_kind() {
	let catalog =
		crate::catalog::MemoryCatalog::new().with_composites(vec![crate::catalog::CompositeType {
			name: "address".to_owned(),
			id: 1,
			fields: vec![("street".to_owned(), Kind::String)],
			declared: Vec::new(),
		}]);
	for sql in ["DROP TYPE address", "DROP TYPE mood"] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = super::ddl::lower_pgsql_ddl_definitions_with(&stmt, &catalog).expect("lower");
		assert!(
			matches!(exprs.as_slice(), [Expr::Remove(r)] if matches!(&**r, RemoveStatement::Type(t)
				if t.object == Some(SqlTypeObject::Type))),
			"{sql}: {exprs:?}"
		);
	}
}

#[test]
fn test_pgsql_number_shaped_type_map() {
	let kind_of = |type_name: &str| -> Kind {
		let sql = format!("CREATE TABLE t (c {type_name})");
		let stmt = surrealdb_pgsql::parse_statement(&sql).expect("parse pgsql");
		let surrealdb_pgsql::ast::stmt::Statement::CreateTable(ct) = stmt else {
			panic!("expected CREATE TABLE for {type_name}");
		};
		map_pgsql_type(&ct.columns[0].data_type)
	};
	assert_eq!(kind_of("money"), Kind::Decimal);
	assert_eq!(kind_of("numeric"), Kind::BigDecimal);
	assert_eq!(kind_of("numeric(28)"), Kind::Decimal);
	assert_eq!(kind_of("numeric(28,28)"), Kind::Decimal);
	assert_eq!(kind_of("numeric(29,2)"), Kind::BigDecimal);
	assert_eq!(kind_of("decimal(40,10)"), Kind::BigDecimal);
	assert_eq!(kind_of("numeric(40,10)[]"), Kind::Array(Box::new(Kind::BigDecimal), None));
	for name in [
		"oid",
		"regclass",
		"regproc",
		"regprocedure",
		"regoper",
		"regoperator",
		"regtype",
		"regnamespace",
		"regrole",
		"regconfig",
		"regdictionary",
		"regcollation",
		"xid",
		"cid",
	] {
		assert_eq!(kind_of(name), Kind::U32, "{name}");
	}
	assert_eq!(kind_of("xid8"), Kind::U64);
	assert_eq!(kind_of("pg_lsn"), Kind::U64);
}

#[test]
fn test_lower_mysql_serial_column_other_than_the_key_is_u64() {
	let stmt =
		surrealdb_mysql::parse_statement("CREATE TABLE orders (id INT, n SERIAL);").expect("parse");
	let exprs = lower_mysql_ddl_definitions(&stmt).expect("lower");
	let n_field = exprs.iter().find_map(|expr| match expr {
		Expr::Define(d) => match &**d {
			DefineStatement::Field(f) if f.name.to_sql() == "n" => Some(f),
			_ => None,
		},
		_ => None,
	});
	assert_eq!(n_field.expect("a field definition for n").field_kind, Some(Kind::U64));
}

mod drop_schema {
	use surrealdb_expr::expr::Expr;
	use surrealdb_types::ToSql;

	use super::super::ddl::{lower_pgsql_ddl_definitions_with, lower_pgsql_ddl_with};
	use crate::{BinderCatalog, ColumnInfo, MemoryCatalog, PlanError, StagedCatalog, TableSchema};

	/// A database holding `post` and `plain`, listed out of name order.
	fn catalog() -> MemoryCatalog {
		let table = |name: &str| {
			TableSchema::new(name, vec![ColumnInfo::new("id", 0)]).with_schema("public")
		};
		MemoryCatalog::new().with_listed_tables(vec![table("post"), table("plain")])
	}

	/// A catalog that lists no table and leaves its refusals to the schema, as the recorder the
	/// datastore lowers with first does.
	struct Deferring;

	impl BinderCatalog for Deferring {
		fn get_table(&self, _schema: Option<&str>, _name: &str) -> Option<TableSchema> {
			None
		}

		fn defers_schema_checks(&self) -> bool {
			true
		}
	}

	fn lower(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
	}

	const PUBLIC_DROPPED_UPSERT: &str = "UPSERT __sql_metadata:['namespace', '', '__public_dropped'] CONTENT { kind: 'schema', table: '', name: '__public_dropped', version: 1, payload: {  } } RETURN NONE";

	#[test]
	fn cascade_removes_every_table_in_name_order() {
		for sql in ["DROP SCHEMA public CASCADE", "DROP SCHEMA IF EXISTS public CASCADE"] {
			assert_eq!(
				lower(&catalog(), sql).unwrap(),
				[
					"REMOVE TABLE IF EXISTS plain",
					"REMOVE TABLE IF EXISTS post",
					PUBLIC_DROPPED_UPSERT,
				],
				"{sql}"
			);
		}
	}

	#[test]
	fn a_view_is_removed_before_the_tables_it_reads() {
		let table = |name: &str, over: &[&str]| {
			TableSchema::new(name, vec![ColumnInfo::new("id", 0)])
				.with_schema("public")
				.with_view_over(over.iter().map(|source| (*source).to_owned()).collect())
		};
		let catalog = MemoryCatalog::new().with_listed_tables(vec![
			table("a_base", &[]),
			table("m_view", &["a_base"]),
			table("z_view_of_view", &["m_view"]),
			table("b_plain", &[]),
		]);
		assert_eq!(
			lower(&catalog, "DROP SCHEMA public CASCADE").unwrap(),
			[
				"REMOVE TABLE IF EXISTS b_plain",
				"REMOVE TABLE IF EXISTS z_view_of_view",
				"REMOVE TABLE IF EXISTS m_view",
				"REMOVE TABLE IF EXISTS a_base",
				PUBLIC_DROPPED_UPSERT,
			]
		);
	}

	#[test]
	fn a_view_created_in_the_same_request_is_removed_before_its_source() {
		let base = MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new("a_base", vec![ColumnInfo::new("id", 0)]).with_schema("public"),
		]);
		let mut staged = StagedCatalog::new(&base);
		let create =
			surrealdb_pgsql::parse_statement("CREATE VIEW z_view AS SELECT * FROM a_base").unwrap();
		staged.stage(&lower_pgsql_ddl_with(&create, &staged).unwrap());
		assert_eq!(
			lower(&staged, "DROP SCHEMA public CASCADE").unwrap(),
			[
				"REMOVE TABLE IF EXISTS z_view",
				"REMOVE TABLE IF EXISTS a_base",
				PUBLIC_DROPPED_UPSERT,
			]
		);
	}

	#[test]
	fn cascade_removes_the_sequences_the_tables_draw_from() {
		let table = |name: &str, sequence: Option<&str>| {
			let mut id = ColumnInfo::new("id", 0);
			id.sequence = sequence.map(str::to_owned);
			TableSchema::new(name, vec![id]).with_schema("public")
		};
		let catalog = MemoryCatalog::new().with_listed_tables(vec![
			table("post", Some("post_id_seq")),
			table("plain", None),
			table("author", Some("author_id_seq")),
		]);
		assert_eq!(
			lower(&catalog, "DROP SCHEMA public CASCADE").unwrap(),
			[
				"REMOVE TABLE IF EXISTS author",
				"REMOVE TABLE IF EXISTS plain",
				"REMOVE TABLE IF EXISTS post",
				"REMOVE SEQUENCE IF EXISTS author_id_seq",
				"REMOVE SEQUENCE IF EXISTS post_id_seq",
				PUBLIC_DROPPED_UPSERT,
			]
		);
	}

	#[test]
	fn views_over_many_tables_are_removed_before_their_sources() {
		const PAIRS: usize = 3_000;
		let table = |name: String, over: Vec<String>| {
			TableSchema::new(name, vec![ColumnInfo::new("id", 0)])
				.with_schema("public")
				.with_view_over(over)
		};
		// Sources sort before the views that read them, so a removal that went by name alone would
		// take every source first. Each view also reads the previous source, and a source is listed
		// twice.
		let mut listed = Vec::new();
		for at in 0..PAIRS {
			let mut over = vec![format!("a_{at:05}")];
			if at > 0 {
				over.push(format!("a_{:05}", at - 1));
			}
			listed.push(table(format!("v_{at:05}"), over));
			listed.push(table(format!("a_{at:05}"), Vec::new()));
		}
		listed.push(table("a_00000".to_owned(), Vec::new()));
		let catalog = MemoryCatalog::new().with_listed_tables(listed);
		let removed = lower(&catalog, "DROP SCHEMA public CASCADE").unwrap();
		assert_eq!(removed.len(), 2 * PAIRS + 1);
		let removed_at = |name: &str| {
			removed.iter().position(|sql| sql == &format!("REMOVE TABLE IF EXISTS {name}")).unwrap()
		};
		for at in 0..PAIRS {
			assert!(removed_at(&format!("v_{at:05}")) < removed_at(&format!("a_{at:05}")), "{at}");
			if at > 0 {
				assert!(
					removed_at(&format!("v_{at:05}")) < removed_at(&format!("a_{:05}", at - 1)),
					"{at}"
				);
			}
		}
		// Of the tables nothing reads, the first name goes first, and a source is ready as soon as
		// the last view reading it is gone.
		assert_eq!(
			removed[..3],
			[
				"REMOVE TABLE IF EXISTS v_00000",
				"REMOVE TABLE IF EXISTS v_00001",
				"REMOVE TABLE IF EXISTS a_00000"
			]
		);
		assert_eq!(removed.last().map(String::as_str), Some(PUBLIC_DROPPED_UPSERT));
	}

	#[test]
	fn a_view_over_a_table_the_database_does_not_list_is_still_removed() {
		let table = |name: &str, over: &[&str]| {
			TableSchema::new(name, vec![ColumnInfo::new("id", 0)])
				.with_schema("public")
				.with_view_over(over.iter().map(|source| (*source).to_owned()).collect())
		};
		let catalog = MemoryCatalog::new()
			.with_listed_tables(vec![table("view", &["elsewhere", "base"]), table("base", &[])]);
		assert_eq!(
			lower(&catalog, "DROP SCHEMA public CASCADE").unwrap(),
			["REMOVE TABLE IF EXISTS view", "REMOVE TABLE IF EXISTS base", PUBLIC_DROPPED_UPSERT,]
		);
	}

	/// A database holding an enum `mood`, a domain `posint`, a composite type `address` whose
	/// attribute is of the enum, and a domain `moody` over the composite type.
	fn typed_catalog() -> MemoryCatalog {
		use surrealdb_expr::expr::Kind;

		use crate::{CompositeType, DomainType, EnumType};

		let domain = |name: &str, id: u32, base: Kind| DomainType {
			name: name.to_owned(),
			id,
			base,
			base_type: "integer".to_owned(),
			not_null: false,
			default: None,
			checks: Vec::new(),
		};
		MemoryCatalog::new()
			.with_enums(vec![EnumType::declared("mood", 1, &["sad".to_owned(), "ok".to_owned()])])
			.with_domains(vec![
				domain("posint", 2, Kind::I32),
				domain("moody", 4, Kind::Named("address".to_owned())),
			])
			.with_composites(vec![CompositeType {
				name: "address".to_owned(),
				id: 3,
				fields: vec![("feeling".to_owned(), Kind::Named("mood".to_owned()))],
				declared: Vec::new(),
			}])
	}

	#[test]
	fn cascade_removes_the_types_after_the_tables_and_each_before_the_types_it_names() {
		assert_eq!(
			lower(&typed_catalog().with_listed_tables(vec![]), "DROP SCHEMA public CASCADE")
				.unwrap(),
			[
				"REMOVE TYPE IF EXISTS moody",
				"REMOVE TYPE IF EXISTS address",
				"REMOVE TYPE IF EXISTS mood",
				"REMOVE TYPE IF EXISTS posint",
				PUBLIC_DROPPED_UPSERT,
			]
		);
		let table = TableSchema::new("post", vec![ColumnInfo::new("id", 0)]).with_schema("public");
		let with_table = typed_catalog().with_listed_tables(vec![table]);
		let removed = lower(&with_table, "DROP SCHEMA public CASCADE").unwrap();
		assert_eq!(removed[0], "REMOVE TABLE IF EXISTS post");
		assert_eq!(removed.len(), 6, "{removed:?}");
	}

	#[test]
	fn restrict_is_refused_while_the_database_holds_a_type() {
		let err = lower(&typed_catalog(), "DROP SCHEMA public").unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
		assert!(err.to_string().contains("types"), "{err}");
		assert!(err.to_string().contains("CASCADE"), "{err}");
		assert!(lower(&typed_catalog(), "DROP SCHEMA IF EXISTS public").is_err());
	}

	#[test]
	fn restrict_is_refused_while_the_database_holds_a_table() {
		let err = lower(&catalog(), "DROP SCHEMA public").unwrap_err();
		assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
		assert!(err.to_string().contains("CASCADE"), "{err}");
		assert_eq!(
			lower(&MemoryCatalog::new(), "DROP SCHEMA public").unwrap(),
			[PUBLIC_DROPPED_UPSERT]
		);
	}

	#[test]
	fn a_database_without_tables_has_nothing_to_remove() {
		assert_eq!(
			lower(&MemoryCatalog::new(), "DROP SCHEMA public CASCADE").unwrap(),
			[PUBLIC_DROPPED_UPSERT]
		);
	}

	#[test]
	fn dropped_public_schema_can_be_recreated_and_duplicate_create_fails() {
		let base = MemoryCatalog::new();
		let err = lower(&base, "CREATE SCHEMA public").unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42P06", "{err}");

		let mut staged = StagedCatalog::new(&base);
		let drop = surrealdb_pgsql::parse_statement("DROP SCHEMA public CASCADE").unwrap();
		staged.stage(&lower_pgsql_ddl_with(&drop, &staged).unwrap());
		let create = surrealdb_pgsql::parse_statement("CREATE SCHEMA public").unwrap();
		let recreated = lower_pgsql_ddl_definitions_with(&create, &staged)
			.unwrap()
			.iter()
			.map(Expr::to_sql)
			.collect::<Vec<_>>();
		assert_eq!(
			recreated,
			["DELETE __sql_metadata:['namespace', '', '__public_dropped'] RETURN NONE"]
		);
	}

	#[test]
	fn a_name_that_is_not_public_is_no_schema() {
		let err = lower(&catalog(), "DROP SCHEMA nosuch CASCADE").unwrap_err();
		assert_eq!(err.pg_sqlstate(), "42P01", "{err}");
		assert!(lower(&catalog(), "DROP SCHEMA IF EXISTS nosuch CASCADE").unwrap().is_empty());
	}

	#[test]
	fn the_system_schemas_are_refused_even_under_if_exists() {
		for name in ["pg_catalog", "information_schema", "pg_toast"] {
			for sql in [
				format!("DROP SCHEMA {name} CASCADE"),
				format!("DROP SCHEMA IF EXISTS {name} CASCADE"),
			] {
				let err = lower(&catalog(), &sql).unwrap_err();
				assert_eq!(err.pg_sqlstate(), "0A000", "{sql}: {err}");
			}
		}
	}

	#[test]
	fn a_catalog_that_defers_to_the_schema_is_not_refused() {
		assert!(lower(&Deferring, "DROP SCHEMA public").unwrap().is_empty());
		assert!(lower(&Deferring, "DROP SCHEMA public CASCADE").unwrap().is_empty());
	}
}

#[test]
fn a_repeated_enum_label_or_domain_constraint_name_is_refused() {
	let create = surrealdb_pgsql::parse_statement("CREATE TYPE mood AS ENUM ('ok', 'sad', 'ok')")
		.expect("parse");
	let err = lower_pgsql_ddl_definitions(&create).expect_err("a repeated label");
	assert_eq!(err, crate::PlanError::DuplicateEnumLabel("ok".to_owned()));
	assert_eq!(err.pg_sqlstate(), "42710");

	let create = surrealdb_pgsql::parse_statement(
		"CREATE DOMAIN d AS integer CONSTRAINT c CHECK (VALUE > 0) CONSTRAINT c CHECK (VALUE < 9)",
	)
	.expect("parse");
	let err = lower_pgsql_ddl_definitions(&create).expect_err("a repeated constraint name");
	assert_eq!(
		err,
		crate::PlanError::DuplicateDomainConstraint {
			constraint: "c".to_owned(),
			domain: "d".to_owned(),
		}
	);
}

#[test]
fn an_enum_with_no_labels_is_refused() {
	let create = surrealdb_pgsql::parse_statement("CREATE TYPE e AS ENUM ()").expect("parse");
	let err = lower_pgsql_ddl_definitions(&create).expect_err("an empty enum");
	assert_eq!(err.pg_sqlstate(), "0A000", "{err}");
}

/// What a statement that PostgreSQL skips because of `IF NOT EXISTS` or `IF EXISTS` lowers to:
/// nothing, whatever it declares.
mod skipped_statements {
	use surrealdb_expr::expr::Expr;
	use surrealdb_types::ToSql;

	use super::super::ddl::lower_pgsql_ddl_definitions_with;
	use crate::{BinderCatalog, ColumnInfo, MemoryCatalog, PlanError, StagedCatalog, TableSchema};

	fn table(name: &str, schema: &str, columns: &[&str]) -> TableSchema {
		TableSchema::new(
			name,
			columns
				.iter()
				.enumerate()
				.map(|(ordinal, column)| ColumnInfo::new(*column, ordinal))
				.collect(),
		)
		.with_schema(schema)
	}

	/// `t`, a table with the columns `id` and `a`; `v`, a view over it; and `shop.t`, a table of
	/// another schema, which the engine stores under the name `shop.t`.
	fn database() -> MemoryCatalog {
		MemoryCatalog::new().with_listed_tables(vec![
			table("t", "public", &["id", "a"]),
			table("v", "public", &["a"]).with_view_over(vec!["t".to_owned()]),
			table("shop.t", "shop", &["id", "a"]),
		])
	}

	fn lower(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
	}

	/// Declarations that define columns, defaults, a sequence, indexes, checks and exclusions,
	/// and a foreign key to a table that is not there: none of them is read.
	const DECLARATIONS: [&str; 4] = [
		"(id serial PRIMARY KEY, a integer NOT NULL DEFAULT 7 UNIQUE, b text, \
		 c integer REFERENCES missing (id), CHECK (a > 0), EXCLUDE (b WITH =))",
		"(x uuid, UNIQUE (x), CONSTRAINT dup CHECK (x IS NOT NULL), CONSTRAINT dup CHECK (x IS NULL))",
		"(a text CHECK (a))",
		"(a integer, a text)",
	];

	#[test]
	fn create_table_if_not_exists_over_a_relation_that_is_there_defines_nothing() {
		for name in ["t", "v", "shop.t"] {
			for declaration in DECLARATIONS {
				let sql = format!("CREATE TABLE IF NOT EXISTS {name} {declaration}");
				assert_eq!(lower(&database(), &sql).expect(&sql), Vec::<String>::new(), "{sql}");
			}
		}
	}

	#[test]
	fn create_table_if_not_exists_defines_a_relation_that_is_not_there() {
		for catalog in [database(), MemoryCatalog::new()] {
			let sql = "CREATE TABLE IF NOT EXISTS fresh (id serial PRIMARY KEY, a integer UNIQUE, \
			           CHECK (a > 0))";
			let defined = lower(&catalog, sql).expect(sql);
			for prefix in [
				"DEFINE TABLE IF NOT EXISTS fresh ",
				"DEFINE FIELD IF NOT EXISTS a ON fresh ",
				"DEFINE INDEX IF NOT EXISTS fresh_a_uniq ON fresh ",
				"DEFINE EVENT IF NOT EXISTS fresh_a_check ON fresh ",
			] {
				assert!(
					defined.iter().any(|text| text.starts_with(prefix)),
					"{prefix}: {defined:?}"
				);
			}
		}
	}

	#[test]
	fn create_table_over_a_table_that_is_there_is_left_to_the_engine_to_refuse() {
		let defined = lower(&database(), "CREATE TABLE t (id integer, a integer)").expect("lowers");
		assert!(defined[0].starts_with("DEFINE TABLE t TYPE NORMAL SCHEMAFULL"), "{defined:?}");
	}

	#[test]
	fn the_statements_of_a_request_see_the_relations_the_ones_before_define() {
		let catalog = database();
		let mut staged = StagedCatalog::new(&catalog);
		let create = |staged: &StagedCatalog<'_>, name: &str| {
			let sql = format!("CREATE TABLE IF NOT EXISTS {name} (id integer, extra text UNIQUE)");
			let stmt = surrealdb_pgsql::parse_statement(&sql).expect("parse");
			lower_pgsql_ddl_definitions_with(&stmt, staged).expect(&sql)
		};
		let first = create(&staged, "fresh");
		assert!(!first.is_empty());
		staged.stage(&first);
		assert!(create(&staged, "fresh").is_empty(), "the table the request created is there");
		let drop = surrealdb_pgsql::parse_statement("DROP TABLE t").expect("parse");
		staged.stage(&lower_pgsql_ddl_definitions_with(&drop, &staged).expect("lowers"));
		assert!(!create(&staged, "t").is_empty(), "the table the request dropped is not there");
	}

	/// The actions of `ALTER TABLE`, each as it is written after the table's name: declarations
	/// PostgreSQL does not read for a table that is not there, whatever they say.
	const ACTIONS: [&str; 17] = [
		"ADD COLUMN a integer DEFAULT 1 CHECK (a > 0)",
		"ADD COLUMN IF NOT EXISTS b integer REFERENCES nowhere (id)",
		"ADD PRIMARY KEY (a)",
		"ADD CONSTRAINT uq UNIQUE (a)",
		"ADD CONSTRAINT ck CHECK (nope > 0)",
		"ADD CONSTRAINT ex EXCLUDE (a WITH =)",
		"ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES nowhere (id)",
		"ALTER COLUMN a TYPE text",
		"ALTER COLUMN a SET DEFAULT 5",
		"ALTER COLUMN a DROP DEFAULT",
		"ALTER COLUMN a SET NOT NULL",
		"ALTER COLUMN a DROP NOT NULL",
		"DROP COLUMN a",
		"DROP COLUMN IF EXISTS a",
		"DROP CONSTRAINT c",
		"RENAME COLUMN a TO b",
		"ADD COLUMN x integer, DROP COLUMN y",
	];

	#[test]
	fn alter_table_if_exists_over_a_table_that_is_not_there_does_nothing() {
		for action in ACTIONS {
			let sql = format!("ALTER TABLE IF EXISTS missing {action}");
			assert_eq!(lower(&database(), &sql).expect(&sql), Vec::<String>::new(), "{sql}");
		}
	}

	#[test]
	fn alter_table_if_exists_over_a_table_that_is_there_applies_its_actions() {
		for name in ["t", "shop.t"] {
			let sql = format!("ALTER TABLE IF EXISTS {name} ADD COLUMN b integer");
			let defined = lower(&database(), &sql).expect(&sql);
			assert!(defined[0].starts_with("DEFINE FIELD b ON "), "{defined:?}");
			assert!(defined[0].contains(name), "{defined:?}");
		}
	}

	#[test]
	fn alter_table_if_exists_over_a_catalog_that_lists_nothing_runs_when_the_table_is_there() {
		let sql = "ALTER TABLE IF EXISTS t ADD COLUMN b integer, DROP COLUMN IF EXISTS c";
		let lowered = lower(&MemoryCatalog::new(), sql).expect(sql);
		let [guarded] = lowered.as_slice() else {
			panic!("one statement expected: {lowered:?}");
		};
		assert!(guarded.starts_with("IF (INFO FOR DATABASE).tables['t'] != NONE {"), "{guarded}");
		assert!(guarded.contains("DEFINE FIELD b ON t "), "{guarded}");
		assert!(guarded.contains("REMOVE FIELD IF EXISTS c ON t"), "{guarded}");
	}

	#[test]
	fn a_refusal_of_an_action_over_a_catalog_that_lists_nothing_waits_for_the_table() {
		for action in ACTIONS {
			let sql = format!("ALTER TABLE IF EXISTS missing {action}");
			let lowered = lower(&MemoryCatalog::new(), &sql).expect(&sql);
			let [guarded] = lowered.as_slice() else {
				panic!("{sql}: one statement expected: {lowered:?}");
			};
			assert!(
				guarded.starts_with("IF (INFO FOR DATABASE).tables['missing'] != NONE {"),
				"{sql}: {guarded}"
			);
		}
		let sql = "ALTER TABLE IF EXISTS t ADD COLUMN a integer DEFAULT 1 CHECK (a > 0)";
		let lowered = lower(&MemoryCatalog::new(), sql).expect(sql);
		assert!(lowered[0].contains("THROW 'unsupported statement: ADD COLUMN"), "{lowered:?}");
	}

	#[test]
	fn add_column_if_not_exists_over_a_column_that_is_there_is_skipped_whole() {
		for column in [
			"a integer DEFAULT 1 CHECK (a > 0)",
			"a integer REFERENCES nowhere (id)",
			"a text PRIMARY KEY",
			"a text UNIQUE",
			"a integer DEFAULT 1 CONSTRAINT c CHECK (a > 0) CONSTRAINT c CHECK (a < 9)",
		] {
			let sql = format!("ALTER TABLE t ADD COLUMN IF NOT EXISTS {column}");
			assert_eq!(lower(&database(), &sql).expect(&sql), Vec::<String>::new(), "{sql}");
		}
		let sql = "ALTER TABLE t ADD COLUMN IF NOT EXISTS a integer DEFAULT 1 CHECK (a > 0), \
		           ADD COLUMN b integer";
		let defined = lower(&database(), sql).expect(sql);
		assert_eq!(defined.len(), 1, "{defined:?}");
		assert!(defined[0].starts_with("DEFINE FIELD b ON t "), "{defined:?}");
		let sql = "ALTER TABLE t ADD COLUMN c integer, ADD COLUMN IF NOT EXISTS c integer \
		           DEFAULT 1 CHECK (c > 0)";
		assert_eq!(lower(&database(), sql).expect(sql).len(), 1, "a column the statement adds");
	}

	#[test]
	fn add_column_if_not_exists_of_the_record_id_is_skipped_only_when_the_table_declares_it() {
		// The catalog lists `id` for every table, so it does not say the table declares one.
		let sql = "ALTER TABLE t ADD COLUMN IF NOT EXISTS id integer";
		let defined = lower(&database(), sql).expect(sql);
		assert!(defined[0].starts_with("DEFINE FIELD IF NOT EXISTS id ON t "), "{defined:?}");
		let catalog = MemoryCatalog::new();
		let mut staged = StagedCatalog::new(&catalog);
		let create =
			surrealdb_pgsql::parse_statement("CREATE TABLE d (id integer)").expect("parse");
		staged.stage(&lower_pgsql_ddl_definitions_with(&create, &staged).expect("lowers"));
		let sql = "ALTER TABLE d ADD COLUMN IF NOT EXISTS id integer";
		assert!(lower(&staged, sql).expect(sql).is_empty(), "a table that declares its id");
	}

	#[test]
	fn add_column_over_a_column_that_is_there_or_a_new_one_with_a_default_and_a_check_is_refused() {
		for sql in [
			"ALTER TABLE t ADD COLUMN IF NOT EXISTS b integer DEFAULT 1 CHECK (b > 0)",
			"ALTER TABLE t ADD COLUMN a integer DEFAULT 1 CHECK (a > 0)",
		] {
			let defined = lower(&database(), sql);
			assert!(
				matches!(defined, Err(PlanError::UnsupportedStatement(_))),
				"{sql}: {defined:?}"
			);
		}
	}

	#[test]
	fn the_alter_table_of_a_request_sees_the_table_the_ones_before_define() {
		let catalog = MemoryCatalog::new();
		let mut staged = StagedCatalog::new(&catalog);
		let create = surrealdb_pgsql::parse_statement("CREATE TABLE t (a integer)").expect("parse");
		staged.stage(&lower_pgsql_ddl_definitions_with(&create, &staged).expect("lowers"));
		let skipped = "ALTER TABLE t ADD COLUMN IF NOT EXISTS a integer DEFAULT 1 CHECK (a > 0)";
		assert!(lower(&staged, skipped).expect(skipped).is_empty());
		let applied = "ALTER TABLE IF EXISTS t ADD COLUMN b text";
		let defined = lower(&staged, applied).expect(applied);
		assert!(defined[0].starts_with("DEFINE FIELD b ON t "), "{defined:?}");
		let drop = surrealdb_pgsql::parse_statement("DROP TABLE t").expect("parse");
		staged.stage(&lower_pgsql_ddl_definitions_with(&drop, &staged).expect("lowers"));
		assert!(lower(&staged, applied).expect(applied).is_empty(), "t is dropped");
	}
}

mod mysql_foreign_keys {
	use surrealdb_expr::expr::{Expr, Kind};
	use surrealdb_types::ToSql;

	use super::super::ddl::lower_mysql_ddl_definitions_with;
	use crate::{
		BinderCatalog, ColumnAssert, ColumnInfo, ColumnShape, EmptyCatalog, ForeignKeyInfo,
		IndexInfo, MemoryCatalog, PlanError, ReferentialAction, StagedCatalog, TableSchema,
	};

	fn columns(names: &[&str]) -> Vec<ColumnInfo> {
		names.iter().enumerate().map(|(i, n)| ColumnInfo::new(*n, i)).collect()
	}

	/// `post` has a foreign key on `author`, and `plain` has none; `member` is their target.
	fn catalog() -> MemoryCatalog {
		let post = TableSchema::new("post", columns(&["id", "author", "editor"]))
			.with_indexes(vec![IndexInfo {
				name: "post_id_pk".to_owned(),
				columns: vec!["id".to_owned()],
				unique: true,
				..Default::default()
			}])
			.with_foreign_keys(vec![ForeignKeyInfo::link(
				None,
				"author".to_owned(),
				"member".to_owned(),
				ReferentialAction::NoAction,
			)]);
		let plain = TableSchema::new("plain", columns(&["id", "n"]));
		let member = TableSchema::new("member", columns(&["id"]));
		MemoryCatalog::new().with_listed_tables(vec![post, plain, member])
	}

	fn lower(catalog: &dyn BinderCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		lower_mysql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
	}

	#[test]
	fn a_key_is_dropped_by_the_name_the_catalog_lists_for_it() {
		let by_key = lower(&catalog(), "ALTER TABLE post DROP FOREIGN KEY post_author_fkey")
			.expect("drop foreign key");
		let by_constraint = lower(&catalog(), "ALTER TABLE post DROP CONSTRAINT post_author_fkey")
			.expect("drop constraint");
		assert_eq!(by_key.len(), 1, "{by_key:?}");
		assert!(by_key[0].contains("FIELD author ON post"), "{by_key:?}");
		assert_eq!(by_key, by_constraint);
	}

	#[test]
	fn a_name_that_is_no_key_of_the_table_is_not_dropped() {
		for name in ["fk_declared", "post_editor_fkey", "post_id_pk"] {
			let err = lower(&catalog(), &format!("ALTER TABLE post DROP FOREIGN KEY {name}"))
				.expect_err(name);
			assert!(
				matches!(&err, PlanError::UndefinedConstraint { constraint, table }
					if constraint == name && table == "post"),
				"{name}: {err:?}"
			);
			let err = lower(&catalog(), &format!("ALTER TABLE post DROP CONSTRAINT {name}"))
				.expect_err(name);
			if name == "post_id_pk" {
				// A name that is another constraint of the table is not a key to drop.
				assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{name}: {err:?}");
			} else {
				assert!(
					matches!(&err, PlanError::WrongObjectType(message)
						if *message == format!("Constraint '{name}' does not exist.")),
					"{name}: {err:?}"
				);
			}
		}
	}

	#[test]
	fn a_statement_over_a_table_the_catalog_does_not_list_is_refused() {
		for sql in [
			"ALTER TABLE nowhere DROP FOREIGN KEY nowhere_x_fkey",
			"ALTER TABLE nowhere DROP CONSTRAINT nowhere_x_fkey",
			"ALTER TABLE nowhere ADD FOREIGN KEY (x) REFERENCES member (id)",
		] {
			let err = lower(&catalog(), sql).expect_err(sql);
			assert!(
				matches!(&err, PlanError::UndefinedTable(table) if table == "nowhere"),
				"{err:?}"
			);
		}
		// A catalog that lists no table cannot tell a missing table from one not created yet.
		let named =
			lower(&EmptyCatalog, "ALTER TABLE t DROP FOREIGN KEY t_x_fkey").expect("not refused");
		assert_eq!(named.len(), 1, "{named:?}");
	}

	#[test]
	fn a_column_has_one_key() {
		let err =
			lower(&catalog(), "ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES member (id)")
				.expect_err("a second key");
		assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{err:?}");
		let err = lower(
			&EmptyCatalog,
			"CREATE TABLE t (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES member (id), \
			 FOREIGN KEY (x) REFERENCES member (id))",
		)
		.expect_err("two keys on a column");
		assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{err:?}");
	}

	#[test]
	fn a_key_on_the_id_or_on_an_auto_increment_column_is_refused() {
		for sql in [
			"CREATE TABLE t (id INT PRIMARY KEY, FOREIGN KEY (id) REFERENCES member (id))",
			"CREATE TABLE t (id INT PRIMARY KEY, n INT AUTO_INCREMENT UNIQUE, FOREIGN KEY (n) REFERENCES member (id))",
		] {
			let err = lower(&catalog(), sql).expect_err(sql);
			assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err:?}");
		}
	}

	#[test]
	fn a_constraint_named_by_its_statement_is_listed_and_dropped_by_that_name() {
		let catalog = catalog();
		let mut staged = StagedCatalog::new(&catalog);
		let create = surrealdb_mysql::parse_statement(
			"CREATE TABLE child (id INT PRIMARY KEY, x INT, y INT, \
			 CONSTRAINT FK_declared FOREIGN KEY (x) REFERENCES member (id), \
			 CONSTRAINT child_y_fkey FOREIGN KEY index_only (y) REFERENCES member (id))",
		)
		.expect("parse");
		let defined = lower_mysql_ddl_definitions_with(&create, &staged).expect("lowers");
		let sql: Vec<String> = defined.iter().map(Expr::to_sql).collect();
		assert!(
			sql.iter()
				.any(|definition| definition
					.contains("violates foreign key constraint \"FK_declared\"")),
			"{sql:?}"
		);
		assert!(
			sql.iter().any(|definition| definition
				.contains("violates foreign key constraint \"child_y_fkey\"")),
			"{sql:?}"
		);
		staged.stage(&defined);
		// The name the statement gave is the one the key is listed under, and the default name of
		// that column is no key.
		let listed = staged.constraint_tables();
		let child = listed.iter().find(|table| table.name == "child").expect("child is listed");
		let names: Vec<_> =
			child.foreign_keys.iter().map(|key| key.constraint_name("child")).collect();
		assert_eq!(names, ["FK_declared", "child_y_fkey"]);
		let err = lower(&staged, "ALTER TABLE child DROP FOREIGN KEY child_x_fkey")
			.expect_err("the key is not listed under its default name");
		assert!(matches!(err, PlanError::UndefinedConstraint { .. }), "{err:?}");
		let drop = lower(&staged, "ALTER TABLE child DROP FOREIGN KEY FK_declared")
			.expect("dropped by the name it was given");
		assert!(drop[0].contains("FIELD x ON child"), "{drop:?}");
		let drop =
			lower(&staged, "ALTER TABLE child DROP CONSTRAINT child_y_fkey").expect("default");
		assert!(drop[0].contains("FIELD y ON child"), "{drop:?}");
	}

	#[test]
	fn a_key_of_the_request_is_dropped_by_its_declared_name_on_a_database_with_no_table() {
		let empty = crate::EmptyCatalog;
		let mut staged = StagedCatalog::new(&empty);
		let create = surrealdb_mysql::parse_statement(
			"CREATE TABLE child (id INT PRIMARY KEY, x INT, \
			 CONSTRAINT FK_declared FOREIGN KEY (x) REFERENCES member (id))",
		)
		.expect("parse");
		let defined = lower_mysql_ddl_definitions_with(&create, &staged).expect("lowers");
		staged.stage(&defined);
		let err = lower(&staged, "ALTER TABLE child DROP FOREIGN KEY child_x_fkey")
			.expect_err("the key is not named so");
		assert!(matches!(err, PlanError::UndefinedConstraint { .. }), "{err:?}");
		let drop = lower(&staged, "ALTER TABLE child DROP FOREIGN KEY FK_declared").expect("named");
		assert!(drop[0].contains("FIELD x ON child"), "{drop:?}");
	}

	/// The names the keys of `table` are listed under, in the order of their columns.
	fn listed_names(staged: &StagedCatalog<'_>, table: &str) -> Vec<String> {
		let mut keys = staged.foreign_keys(None, table).expect("the table is known");
		keys.sort_by(|a, b| a.column.cmp(&b.column));
		keys.iter().map(|key| key.constraint_name(table)).collect()
	}

	fn stage_statement(staged: &mut StagedCatalog<'_>, sql: &str) {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		let defined = lower_mysql_ddl_definitions_with(&stmt, staged).expect(sql);
		staged.stage(&defined);
	}

	#[test]
	fn an_unnamed_key_is_named_as_mysql_generates_it() {
		let empty = EmptyCatalog;
		let mut staged = StagedCatalog::new(&empty);
		// CREATE TABLE numbers its unnamed keys from 1 in declaration order; a name a statement
		// gave, even one of the generated pattern, takes no number.
		stage_statement(
			&mut staged,
			"CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, c INT, d INT, e INT, \
			 FOREIGN KEY (a) REFERENCES member (id), \
			 CONSTRAINT mine FOREIGN KEY (b) REFERENCES member (id), \
			 FOREIGN KEY index_only (c) REFERENCES member (id), \
			 CONSTRAINT c_ibfk_5 FOREIGN KEY (d) REFERENCES member (id), \
			 FOREIGN KEY (e) REFERENCES member (id))",
		);
		assert_eq!(
			listed_names(&staged, "c"),
			["c_ibfk_1", "mine", "c_ibfk_2", "c_ibfk_5", "c_ibfk_3"]
		);
	}

	#[test]
	fn an_added_key_takes_the_number_after_the_highest_the_table_has() {
		let empty = EmptyCatalog;
		let mut staged = StagedCatalog::new(&empty);
		stage_statement(
			&mut staged,
			"CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, x INT, y INT, \
			 FOREIGN KEY (a) REFERENCES member (id), FOREIGN KEY (b) REFERENCES member (id))",
		);
		stage_statement(&mut staged, "ALTER TABLE c ADD FOREIGN KEY (x) REFERENCES member (id)");
		assert_eq!(listed_names(&staged, "c"), ["c_ibfk_1", "c_ibfk_2", "c_ibfk_3"]);
		// The highest number is free again once its key is dropped.
		stage_statement(&mut staged, "ALTER TABLE c DROP FOREIGN KEY c_ibfk_3");
		stage_statement(&mut staged, "ALTER TABLE c ADD FOREIGN KEY (y) REFERENCES member (id)");
		assert_eq!(listed_names(&staged, "c"), ["c_ibfk_1", "c_ibfk_2", "c_ibfk_3"]);
		// A number below the highest is not reused.
		stage_statement(&mut staged, "ALTER TABLE c DROP FOREIGN KEY c_ibfk_1");
		stage_statement(&mut staged, "ALTER TABLE c ADD FOREIGN KEY (x) REFERENCES member (id)");
		// By column: b, x, y.
		assert_eq!(listed_names(&staged, "c"), ["c_ibfk_2", "c_ibfk_4", "c_ibfk_3"]);
	}

	#[test]
	fn a_name_with_a_double_quote_is_refused() {
		for sql in [
			"CREATE TABLE t (id INT PRIMARY KEY, x INT, CONSTRAINT `a\"b` FOREIGN KEY (x) REFERENCES member (id))",
			"ALTER TABLE post ADD CONSTRAINT `a\"b` FOREIGN KEY (editor) REFERENCES member (id)",
		] {
			let err = lower(&catalog(), sql).expect_err(sql);
			assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err:?}");
		}
	}

	#[test]
	fn every_on_update_action_is_accepted() {
		for action in ["NO ACTION", "RESTRICT", "CASCADE", "SET NULL", "SET DEFAULT"] {
			let create = format!(
				"CREATE TABLE t (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES member (id) ON DELETE CASCADE ON UPDATE {action})"
			);
			lower(&EmptyCatalog, &create).expect(&create);
			let empty = EmptyCatalog;
			let mut staged = StagedCatalog::new(&empty);
			stage_statement(&mut staged, "CREATE TABLE t (id INT PRIMARY KEY, x INT)");
			let alter = format!(
				"ALTER TABLE t ADD FOREIGN KEY (x) REFERENCES member (id) ON UPDATE {action}"
			);
			lower(&staged, &alter).expect(&alter);
		}
	}

	fn lower_write(catalog: &dyn BinderCatalog, sql: &str) -> Result<String, PlanError> {
		use surrealdb_mysql::ast::stmt::Statement;

		match surrealdb_mysql::parse_statement(sql).expect("parse") {
			Statement::Replace(replace) => {
				super::super::write::lower_mysql_replace(&replace, catalog).map(|e| e.to_sql())
			}
			Statement::Insert(insert) => {
				super::super::write::lower_mysql_insert(&insert, catalog).map(|e| e.to_sql())
			}
			other => panic!("expected an INSERT or a REPLACE: {other:?}"),
		}
	}

	#[test]
	fn a_replace_of_a_table_a_key_refers_to_is_refused() {
		let sql = "REPLACE INTO member (id) VALUES (1)";
		let err = lower_write(&catalog(), sql).expect_err(sql);
		assert!(
			matches!(&err, PlanError::UnsupportedStatement(message)
				if message.contains("post_author_fkey") && message.contains("'post'")),
			"{err:?}"
		);
		// A table no key refers to is replaced, and so is the referred-to one when the session
		// does not enforce its keys.
		lower_write(&catalog(), "REPLACE INTO plain (id, n) VALUES (1, 2)").expect("no key");
		lower_write(&catalog().without_foreign_key_checks(), sql).expect("checks off");
	}

	#[test]
	fn an_assignment_to_the_key_column_on_a_duplicate_key_is_refused() {
		for sql in [
			"INSERT INTO plain (id, n) VALUES (1, 2) ON DUPLICATE KEY UPDATE id = 5",
			"INSERT INTO plain (id, n) VALUES (1, 2) ON DUPLICATE KEY UPDATE n = 3, id = VALUES(n)",
		] {
			let err = lower_write(&catalog(), sql).expect_err(sql);
			assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err:?}");
		}
		// Keeping the key is the idiom for a duplicate that leaves the key in place.
		for sql in [
			"INSERT INTO plain (id, n) VALUES (1, 2) ON DUPLICATE KEY UPDATE id = id",
			"INSERT INTO plain (id, n) VALUES (1, 2) ON DUPLICATE KEY UPDATE n = 3, id = VALUES(id)",
			"INSERT INTO plain (id, n) VALUES (1, 2) ON DUPLICATE KEY UPDATE n = 3",
		] {
			lower_write(&catalog(), sql).expect(sql);
		}
	}

	#[test]
	fn a_key_to_a_table_the_catalog_does_not_list_is_refused() {
		for sql in [
			"CREATE TABLE t (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES nowhere (id))",
			"ALTER TABLE post ADD FOREIGN KEY (editor) REFERENCES nowhere (id)",
		] {
			let err = lower(&catalog(), sql).expect_err(sql);
			assert!(
				matches!(&err, PlanError::WrongObjectType(message)
					if message == "Failed to open the referenced table 'nowhere'"),
				"{err:?}"
			);
		}
	}

	#[test]
	fn a_key_on_an_undeclared_column_is_refused() {
		let err = lower(
			&catalog(),
			"CREATE TABLE t (id INT PRIMARY KEY, FOREIGN KEY (z) REFERENCES member (id))",
		)
		.expect_err("undeclared column");
		assert!(
			matches!(&err, PlanError::Custom(message) if message.contains("Key column 'z'")),
			"{err:?}"
		);
		let err = lower(&catalog(), "ALTER TABLE post ADD FOREIGN KEY (z) REFERENCES member (id)")
			.expect_err("undeclared column");
		assert!(
			matches!(&err, PlanError::Custom(message) if message.contains("Key column 'z'")),
			"{err:?}"
		);
	}

	#[test]
	fn the_column_of_a_key_is_named_without_regard_to_letter_case() {
		let catalog = catalog().with_column_shape(
			"post",
			"editor",
			ColumnShape {
				kind: Some(Kind::either(vec![Kind::None, Kind::Null, Kind::Int])),
				assert: ColumnAssert::None,
				has_default: false,
				default: None,
				on_update: None,
				has_reference: false,
			},
		);
		let sql =
			lower(&catalog, "ALTER TABLE post ADD FOREIGN KEY (EDITOR) REFERENCES member (id)")
				.expect("lowers");
		assert!(
			sql.iter().any(|definition| definition.contains("FIELD editor ON post")),
			"{sql:?}"
		);
	}

	#[test]
	fn the_statements_of_a_request_see_the_keys_the_ones_before_define() {
		let catalog = catalog();
		let mut staged = StagedCatalog::new(&catalog);
		let create = surrealdb_mysql::parse_statement(
			"CREATE TABLE child (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES member (id))",
		)
		.expect("parse");
		staged.stage(&lower_mysql_ddl_definitions_with(&create, &staged).expect("lowers"));
		let drop = lower(&staged, "ALTER TABLE child DROP FOREIGN KEY child_ibfk_1")
			.expect("the key of the table created before");
		assert!(drop[0].contains("FIELD x ON child"), "{drop:?}");
		let err = lower(&staged, "ALTER TABLE child ADD FOREIGN KEY (x) REFERENCES member (id)")
			.expect_err("the column has a key");
		assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{err:?}");
	}
}

mod answers_the_reference_gives {
	use surrealdb_expr::expr::Expr;
	use surrealdb_types::ToSql;

	use super::super::ddl::{lower_mysql_ddl_definitions_with, lower_pgsql_ddl_definitions_with};
	use crate::{
		ColumnAssert, ColumnInfo, ForeignKeyInfo, MemoryCatalog, PlanError, ReferentialAction,
		TableSchema,
	};

	fn columns(names: &[&str]) -> Vec<ColumnInfo> {
		names.iter().enumerate().map(|(i, n)| ColumnInfo::new(*n, i)).collect()
	}

	/// `child` holds a foreign key on `pid` to `parent`; `other` has none.
	fn catalog() -> MemoryCatalog {
		let child = TableSchema::new("child", columns(&["id", "pid"]))
			.with_schema("public")
			.with_foreign_keys(vec![ForeignKeyInfo::link(
				None,
				"pid".to_owned(),
				"parent".to_owned(),
				ReferentialAction::NoAction,
			)]);
		MemoryCatalog::new().with_listed_tables(vec![
			child,
			TableSchema::new("parent", columns(&["id"])).with_schema("public"),
			TableSchema::new("other", columns(&["id"])).with_schema("public"),
		])
	}

	fn pg(catalog: &MemoryCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
	}

	fn my(catalog: &MemoryCatalog, sql: &str) -> Result<Vec<String>, PlanError> {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		lower_mysql_ddl_definitions_with(&stmt, catalog)
			.map(|exprs| exprs.iter().map(Expr::to_sql).collect())
	}

	#[test]
	fn a_pg_rename_lowers_with_existence_checks() {
		let lowered =
			pg(&MemoryCatalog::new(), "ALTER TABLE t RENAME TO u").expect("RENAME TO lowers");
		assert!(lowered.iter().any(|s| s.contains("ALTER TABLE t")), "{lowered:?}");
		let lowered = pg(&MemoryCatalog::new(), "ALTER TABLE t RENAME COLUMN a TO b")
			.expect("RENAME COLUMN lowers");
		assert!(lowered.iter().any(|s| s.contains("ALTER FIELD a ON t")), "{lowered:?}");
	}

	#[test]
	fn set_not_null_refuses_rows_that_hold_null_and_then_asserts() {
		let lowered =
			pg(&MemoryCatalog::new(), "ALTER TABLE t ALTER COLUMN a SET NOT NULL").expect("lowers");
		let [one] = lowered.as_slice() else {
			panic!("one statement expected: {lowered:?}");
		};
		let guard = one.find("contains null values").expect("a guard");
		let alter = one.find("ALTER FIELD a ON t").expect("the alteration");
		assert!(guard < alter, "the guard runs first: {one}");
		assert!(
			one.contains("THROW 'column \"a\" of relation \"t\" contains null values'"),
			"{one}"
		);
		assert!(one.contains("ASSERT"), "{one}");
	}

	#[test]
	fn a_pg_table_that_a_key_refers_to_is_dropped_only_with_cascade_or_with_its_holder() {
		let err = pg(&catalog(), "DROP TABLE parent").expect_err("refused");
		assert!(
			matches!(&err, PlanError::WrongObjectType(message)
				if message == "cannot drop table parent because other objects depend on it"),
			"{err:?}"
		);
		let cascade = pg(&catalog(), "DROP TABLE parent CASCADE").expect("cascade");
		assert_eq!(cascade.len(), 2, "{cascade:?}");
		assert!(cascade[0].contains("ALTER FIELD pid ON child"), "{cascade:?}");
		assert!(cascade[1].starts_with("REMOVE TABLE parent"), "{cascade:?}");
		let together = pg(&catalog(), "DROP TABLE child, parent").expect("together");
		assert_eq!(together.len(), 2, "{together:?}");
		assert!(together.iter().all(|sql| sql.starts_with("REMOVE TABLE")), "{together:?}");
		assert!(pg(&catalog(), "DROP TABLE other").is_ok());
	}

	#[test]
	fn a_pg_sequence_that_a_default_draws_from_is_dropped_only_with_cascade() {
		let catalog = MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new(
				"t",
				vec![ColumnInfo::new("id", 0), ColumnInfo::new("n", 1).with_sequence("s")],
			)
			.with_schema("public"),
		]);
		let err = pg(&catalog, "DROP SEQUENCE s").expect_err("refused");
		assert!(
			matches!(&err, PlanError::WrongObjectType(message)
				if message == "cannot drop sequence s because other objects depend on it"),
			"{err:?}"
		);
		let cascade = pg(&catalog, "DROP SEQUENCE s CASCADE").expect("cascade");
		assert_eq!(cascade.len(), 2, "{cascade:?}");
		assert!(cascade[0].contains("ALTER FIELD n ON t") && cascade[0].contains("DROP DEFAULT"));
		assert_eq!(cascade[1], "REMOVE SEQUENCE 's'");
		// A sequence nothing draws from, or one that is not there under IF EXISTS, drops alone.
		for sql in ["DROP SEQUENCE free", "DROP SEQUENCE IF EXISTS gone"] {
			assert_eq!(pg(&catalog, sql).expect(sql).len(), 1, "{sql}");
		}
	}

	#[test]
	fn a_mysql_table_that_a_key_refers_to_is_dropped_only_with_its_holder_or_unchecked() {
		let err = my(&catalog(), "DROP TABLE parent").expect_err("refused");
		assert!(
			matches!(&err, PlanError::WrongObjectType(message)
				if message.starts_with("Cannot drop table 'parent' referenced by a foreign key constraint '")
					&& message.ends_with("' on table 'child'.")),
			"{err:?}"
		);
		assert_eq!(my(&catalog(), "DROP TABLE child, parent").expect("together").len(), 2);
		assert!(my(&catalog(), "DROP TABLE other").is_ok());
		let unchecked =
			my(&catalog().without_foreign_key_checks(), "DROP TABLE parent").expect("unchecked");
		assert_eq!(unchecked.len(), 1, "{unchecked:?}");
	}

	#[test]
	fn a_mysql_key_to_a_missing_table_and_an_unknown_constraint_have_their_own_errors() {
		let err = my(
			&catalog(),
			"CREATE TABLE t (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES nowhere (id))",
		)
		.expect_err("refused");
		assert!(
			matches!(&err, PlanError::WrongObjectType(message)
				if message == "Failed to open the referenced table 'nowhere'"),
			"{err:?}"
		);
		let err = my(&catalog(), "ALTER TABLE other DROP CONSTRAINT no_such").expect_err("refused");
		assert!(
			matches!(&err, PlanError::WrongObjectType(message)
				if message == "Constraint 'no_such' does not exist."),
			"{err:?}"
		);
	}

	#[test]
	fn a_listing_of_every_table_that_is_empty_proves_a_table_missing() {
		let key =
			"CREATE TABLE t (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES nowhere (id))";
		let empty = MemoryCatalog::new().with_listed_tables(Vec::new());
		let err = my(&empty, key).expect_err("refused");
		assert!(
			matches!(&err, PlanError::WrongObjectType(message)
				if message == "Failed to open the referenced table 'nowhere'"),
			"{err:?}"
		);
		let err = my(&empty, "ALTER TABLE other DROP CONSTRAINT no_such").expect_err("refused");
		assert!(matches!(&err, PlanError::UndefinedTable(table) if table == "other"), "{err:?}");
		let err = pg(&empty, "ALTER TABLE post ADD FOREIGN KEY (editor) REFERENCES nowhere (id)")
			.expect_err("refused");
		assert!(matches!(&err, PlanError::UndefinedTable(table) if table == "nowhere"), "{err:?}");
		// A catalog that lists nothing without saying it lists every table proves nothing.
		assert!(my(&MemoryCatalog::new(), key).is_ok());
	}

	#[test]
	fn a_mysql_index_is_added_named_as_a_create_index_would_name_it() {
		let named = my(&catalog(), "ALTER TABLE other ADD INDEX by_n (id)").expect("named");
		assert!(named.iter().any(|sql| sql.starts_with("DEFINE INDEX by_n ON other")), "{named:?}");
		let key = my(&catalog(), "ALTER TABLE other ADD KEY (id)").expect("key");
		assert!(key.iter().any(|sql| sql.starts_with("DEFINE INDEX id ON other")), "{key:?}");
		let err = my(&catalog(), "ALTER TABLE other ADD INDEX (id(4))").expect_err("a prefix");
		assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{err:?}");
	}

	#[test]
	fn a_mysql_primary_key_asserts_not_null_after_checking_the_rows() {
		use surrealdb_expr::expr::Kind;

		let shape = |kind: Kind, assert: ColumnAssert| crate::ColumnShape {
			kind: Some(kind),
			assert,
			has_default: false,
			default: None,
			on_update: None,
			has_reference: false,
		};
		let nullable = Kind::either(vec![Kind::None, Kind::Null, Kind::I32]);
		let table = || TableSchema::new("other", columns(&["id", "n"])).with_schema("public");
		let catalog = MemoryCatalog::new().with_listed_tables(vec![table()]).with_column_shape(
			"other",
			"n",
			shape(nullable.clone(), ColumnAssert::None),
		);
		let lowered = my(&catalog, "ALTER TABLE other ADD PRIMARY KEY (n)").expect("lowers");
		let primary = lowered.iter().find(|sql| sql.contains("Invalid use of NULL value"));
		let primary = primary.expect("a guard");
		assert!(
			primary.find("Invalid use").unwrap() < primary.find("ALTER FIELD n ON other").unwrap()
		);
		// A column that is already NOT NULL, or whose assertion says more, is left as it is.
		for (kind, assert) in [(Kind::I32, ColumnAssert::None), (nullable, ColumnAssert::Other)] {
			let catalog = MemoryCatalog::new().with_listed_tables(vec![table()]).with_column_shape(
				"other",
				"n",
				shape(kind, assert),
			);
			let lowered = my(&catalog, "ALTER TABLE other ADD PRIMARY KEY (n)").expect("lowers");
			assert!(
				!lowered.iter().any(|sql| sql.contains("Invalid use of NULL value")),
				"{lowered:?}"
			);
		}
	}
	#[test]
	fn a_pgsql_primary_key_asserts_not_null_after_checking_the_rows() {
		use surrealdb_expr::expr::Kind;

		let shape = |kind: Kind, assert: ColumnAssert| crate::ColumnShape {
			kind: Some(kind),
			assert,
			has_default: false,
			default: None,
			on_update: None,
			has_reference: false,
		};
		let nullable = Kind::either(vec![Kind::None, Kind::Null, Kind::I32]);
		let table = || TableSchema::new("other", columns(&["id", "n"])).with_schema("public");
		let catalog = MemoryCatalog::new().with_listed_tables(vec![table()]).with_column_shape(
			"other",
			"n",
			shape(nullable.clone(), ColumnAssert::None),
		);
		let lowered = pg(&catalog, "ALTER TABLE other ADD PRIMARY KEY (n)").expect("lowers");
		let guard = "column \"n\" of relation \"other\" contains null values";
		let primary = lowered.iter().find(|sql| sql.contains(guard)).expect("a guard");
		assert!(primary.find(guard).unwrap() < primary.find("ALTER FIELD n ON other").unwrap());
		// A column that is already NOT NULL, or whose assertion says more, is left as it is.
		for (kind, assert) in [(Kind::I32, ColumnAssert::None), (nullable, ColumnAssert::Other)] {
			let catalog = MemoryCatalog::new().with_listed_tables(vec![table()]).with_column_shape(
				"other",
				"n",
				shape(kind, assert),
			);
			let lowered = pg(&catalog, "ALTER TABLE other ADD PRIMARY KEY (n)").expect("lowers");
			assert!(!lowered.iter().any(|sql| sql.contains(guard)), "{lowered:?}");
		}
	}

	#[test]
	fn a_sequence_is_defined_one_value_at_a_time_from_its_start() {
		let none = MemoryCatalog::new();
		// The definition and its row are one block, so a refused definition writes no row.
		let created = pg(&none, "CREATE SEQUENCE orders_seq").expect("lowers");
		let [created] = created.as_slice() else {
			panic!("one block: {created:?}");
		};
		assert!(
			created.starts_with("{ DEFINE SEQUENCE 'orders_seq' BATCH 1 START 1; "),
			"{created}"
		);
		assert!(created.contains("sequence-meta"), "{created}");
		// `IF NOT EXISTS` returns from the block first when the engine has the sequence.
		let created_start =
			pg(&none, "CREATE SEQUENCE IF NOT EXISTS public.orders_seq START WITH 40")
				.expect("lowers");
		let [created_start] = created_start.as_slice() else {
			panic!("one block: {created_start:?}");
		};
		assert!(created_start.starts_with("{ IF "), "{created_start}");
		assert!(
			created_start
				.contains("; DEFINE SEQUENCE IF NOT EXISTS 'orders_seq' BATCH 1 START 40; "),
			"{created_start}"
		);
		assert!(created_start.contains("start: 40"), "{created_start}");
		assert_eq!(
			pg(&none, "DROP SEQUENCE IF EXISTS a, public.b").expect("lowers"),
			["REMOVE SEQUENCE IF EXISTS 'a'", "REMOVE SEQUENCE IF EXISTS 'b'"]
		);
		assert_eq!(pg(&none, "DROP SEQUENCE a").expect("lowers"), ["REMOVE SEQUENCE 'a'"]);
	}

	#[test]
	fn a_sequence_is_refused_where_it_would_share_a_count_or_never_start() {
		let none = MemoryCatalog::new();
		let qualified = pg(&none, "CREATE SEQUENCE app.counter").expect("lowers");
		assert!(
			qualified[0].starts_with("{ DEFINE SEQUENCE 'app.counter' BATCH 1 START 1; "),
			"{qualified:?}"
		);
		assert!(qualified[0].contains("schema: 'app'"), "{qualified:?}");
		assert_eq!(
			pg(&none, "DROP SEQUENCE app.counter").expect("lowers"),
			["REMOVE SEQUENCE 'app.counter'"]
		);
		for start in [0, -5] {
			let err = pg(&none, &format!("CREATE SEQUENCE s START {start}")).expect_err("refused");
			assert!(
				matches!(&err, PlanError::InvalidParameterValue(message)
					if message == &format!("START value ({start}) cannot be less than MINVALUE (1)")),
				"{err:?}"
			);
		}
	}

	#[test]
	fn temporary_tables_are_refused_in_postgresql_and_mysql() {
		let none = MemoryCatalog::new();
		for sql in [
			"CREATE TEMPORARY TABLE tmp (id int PRIMARY KEY)",
			"CREATE TEMP TABLE IF NOT EXISTS tmp (id int)",
		] {
			let err = pg(&none, sql).expect_err(sql);
			assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err:?}");
		}
		for sql in ["CREATE TEMPORARY TABLE tmp (id INT PRIMARY KEY)", "DROP TEMPORARY TABLE tmp"] {
			let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
			let err = crate::lower_mysql_ddl_with(&stmt, &none).expect_err(sql);
			assert!(matches!(err, PlanError::UnsupportedStatement(_)), "{sql}: {err:?}");
		}
	}

	#[test]
	fn partial_and_expression_indexes_lower_to_define_index() {
		let none = MemoryCatalog::new();
		let partial = pg(
			&none,
			"CREATE UNIQUE INDEX idx_active_email ON users (email) WHERE deleted_at IS NULL",
		)
		.expect("partial index lowers")
		.join("\n");
		assert!(
			partial.contains("DEFINE INDEX idx_active_email ON users FIELDS email UNIQUE WHERE"),
			"{partial}"
		);

		let expr = pg(&none, "CREATE INDEX idx_lower_email ON users (lower(email))")
			.expect("expression index lowers")
			.join("\n");
		assert!(
			expr.contains("EXPRESSION (") && expr.contains("string::lowercase(email)"),
			"{expr}"
		);

		let mixed =
			pg(&none, "CREATE INDEX idx_expr_mix ON users (id, lower(email)) WHERE active = true")
				.expect("mixed compound expression+partial index lowers")
				.join("\n");
		assert!(mixed.contains("FIELDS id, EXPRESSION (") && mixed.contains("WHERE"), "{mixed}");

		// Subqueries in index predicates/expressions are still refused.
		let err =
			pg(&none, "CREATE INDEX idx_subq ON users (email) WHERE EXISTS (SELECT 1 FROM other)")
				.expect_err("subquery in index predicate must fail");
		assert!(err.to_string().contains("subquery"), "{err:?}");

		// MySQL 8.4 functional key parts lower to EXPRESSION (...).
		let stmt = surrealdb_mysql::parse_statement(
			"CREATE UNIQUE INDEX idx_my_lower ON users ((LOWER(email)))",
		)
		.expect("mysql parse");
		let my_sql = crate::lower_mysql_ddl_with(&stmt, &none)
			.expect("mysql functional index lowers")
			.iter()
			.map(ToSql::to_sql)
			.collect::<Vec<_>>()
			.join("\n");
		assert!(
			my_sql.contains("EXPRESSION (") && my_sql.contains("string::lowercase(email)"),
			"{my_sql}"
		);
	}

	#[test]
	fn pgsql_constraint_names_and_add_column_constraints_are_honoured() {
		let none = MemoryCatalog::new();
		let create = pg(
			&none,
			"CREATE TABLE items (
				id int CONSTRAINT items_custom_pk PRIMARY KEY,
				sku text CONSTRAINT items_custom_sku_uq UNIQUE,
				a int,
				b int,
				CONSTRAINT items_ab_uq UNIQUE (a, b)
			)",
		)
		.expect("lowers")
		.join("\n");
		assert!(create.contains("DEFINE INDEX items_id_pk ON items"), "{create}");
		assert!(create.contains("DEFINE INDEX items_custom_sku_uq ON items"), "{create}");
		assert!(create.contains("DEFINE INDEX items_ab_uq ON items"), "{create}");

		let alter_con = pg(&none, "ALTER TABLE items ADD CONSTRAINT items_code_uq UNIQUE (code)")
			.expect("lowers")
			.join("\n");
		assert!(alter_con.contains("DEFINE INDEX items_code_uq ON items"), "{alter_con}");

		let alter_col =
			pg(&none, "ALTER TABLE items ADD COLUMN code text CONSTRAINT items_inline_uq UNIQUE")
				.expect("lowers")
				.join("\n");
		assert!(alter_col.contains("DEFINE FIELD code ON items"), "{alter_col}");
		assert!(
			alter_col.contains("DEFINE INDEX items_inline_uq ON items FIELDS code UNIQUE"),
			"{alter_col}"
		);

		let alter_pk = pg(&none, "ALTER TABLE items ADD COLUMN pk int PRIMARY KEY")
			.expect("lowers")
			.join("\n");
		assert!(
			alter_pk.contains("DEFINE INDEX items_pk_pk ON items FIELDS pk UNIQUE"),
			"{alter_pk}"
		);
		assert!(alter_pk.contains("ASSERT $value != NONE AND $value != NULL"), "{alter_pk}");
	}

	#[test]
	fn mysql_auto_increment_table_option_sets_sequence_start() {
		let none = MemoryCatalog::new();
		let ok_stmt = surrealdb_mysql::parse_statement(
			"CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 1",
		)
		.expect("parse");
		assert!(crate::lower_mysql_ddl_with(&ok_stmt, &none).is_ok());
		let seeded = surrealdb_mysql::parse_statement(
			"CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 100",
		)
		.expect("parse");
		let sql = crate::lower_mysql_ddl_with(&seeded, &none)
			.expect("lower")
			.iter()
			.map(ToSql::to_sql)
			.collect::<Vec<_>>()
			.join("; ");
		assert!(sql.contains("START 100"), "expected START 100 in {sql}");
	}
}

/// The definitions the MySQL statement `sql` lowers to against `catalog`, as SurrealQL.
fn mysql_statement_sql(sql: &str, catalog: &dyn BinderCatalog) -> Vec<String> {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	lower_mysql_ddl_definitions_with(&stmt, catalog)
		.expect("lower")
		.iter()
		.map(ToSql::to_sql)
		.collect()
}

/// The refusal of the MySQL statement `sql` against `catalog`, as the message a client reads.
fn mysql_statement_refusal(sql: &str, catalog: &dyn BinderCatalog) -> (u16, String) {
	let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
	match lower_mysql_ddl_definitions_with(&stmt, catalog).expect_err("a refusal") {
		PlanError::Mysql {
			number,
			message,
			..
		} => (number, message),
		other => (0, other.to_string()),
	}
}

#[test]
fn a_mysql_fulltext_index_is_one_engine_index_for_each_column_over_a_shared_analyzer() {
	let definitions = mysql_statement_sql(
		"CREATE TABLE t (id INT, a TEXT, b VARCHAR(20), FULLTEXT KEY ft (a, b), FULLTEXT (b))",
		&EmptyCatalog,
	);
	let analyzers: Vec<_> =
		definitions.iter().filter(|definition| definition.starts_with("DEFINE ANALYZER")).collect();
	assert_eq!(analyzers.len(), 1, "{definitions:#?}");
	assert!(analyzers[0].contains("IF NOT EXISTS mysql_fulltext"), "{}", analyzers[0]);
	let text = definitions.join("\n");
	for member in ["INDEX ft ON t FIELDS a", "INDEX ft__2 ON t FIELDS b", "INDEX b ON t FIELDS b"] {
		assert!(text.contains(member), "{member}: {text}");
	}
	assert!(text.contains("FULLTEXT ANALYZER mysql_fulltext BM25"), "{text}");
	// Each engine index is described by a row that names the index it is a member of and the
	// position of its column; none of them carries a comment.
	for (member, position) in [("ft", 0), ("ft__2", 1)] {
		let row = format!(
			"UPSERT __sql_metadata:['index', 't', '{member}'] CONTENT {{ kind: 'fulltext-member', \
			 table: 't', name: '{member}', version: 1, payload: {{ index: 'ft', position: \
			 {position} }} }} RETURN NONE"
		);
		assert!(text.contains(&row), "{row}: {text}");
	}
	assert!(!text.contains("COMMENT"), "{text}");
	assert!(!text.contains("surrealdb:"), "{text}");
}

#[test]
fn a_mysql_fulltext_index_takes_a_prefix_length_and_refuses_what_it_cannot_hold() {
	assert!(
		mysql_statement_sql("CREATE TABLE t (a TEXT, FULLTEXT (a(10)))", &EmptyCatalog)
			.iter()
			.any(|definition| definition.contains("FULLTEXT ANALYZER"))
	);
	for (sql, number, message) in [
		(
			"CREATE TABLE t (a INT, b TEXT, FULLTEXT (a))",
			1283,
			"Column 'a' cannot be part of FULLTEXT index",
		),
		(
			"CREATE TABLE t (a DATETIME, FULLTEXT (a))",
			1283,
			"Column 'a' cannot be part of FULLTEXT index",
		),
		(
			"CREATE TABLE t (a TEXT, FULLTEXT (a DESC))",
			1221,
			"Incorrect usage of spatial/fulltext/hash index and explicit index order",
		),
		(
			"CREATE TABLE t (j JSON, FULLTEXT (j))",
			3152,
			"JSON column 'j' supports indexing only via generated columns on a specified JSON path.",
		),
		(
			"ALTER TABLE t ADD FULLTEXT (a DESC)",
			1221,
			"Incorrect usage of spatial/fulltext/hash index and explicit index order",
		),
	] {
		assert_eq!(
			mysql_statement_refusal(sql, &EmptyCatalog),
			(number, message.to_owned()),
			"{sql}"
		);
	}
	assert!(
		mysql_statement_refusal("CREATE TABLE t (a TEXT, FULLTEXT (a, A))", &EmptyCatalog)
			.1
			.ends_with("Duplicate column name 'A'")
	);
}

#[test]
fn a_mysql_fulltext_index_added_later_is_named_after_its_first_column_unless_that_is_taken() {
	let mut catalog = MemoryCatalog::new();
	catalog.add_fulltext_index(
		"t",
		crate::catalog::FulltextIndexInfo {
			name: "c".to_owned(),
			columns: vec!["c".to_owned()],
			members: vec!["c".to_owned()],
		},
	);
	let definitions = mysql_statement_sql("ALTER TABLE t ADD FULLTEXT (c, b)", &catalog);
	assert!(
		definitions.iter().any(|definition| definition.contains("INDEX c_2 ON t")),
		"{definitions:#?}"
	);
	let definitions = mysql_statement_sql("ALTER TABLE t ADD FULLTEXT KEY fk (b)", &catalog);
	assert!(
		definitions.iter().any(|definition| definition.contains("INDEX fk ON t")),
		"{definitions:#?}"
	);
	let definitions = mysql_statement_sql("CREATE FULLTEXT INDEX fb ON t (b, c)", &catalog);
	assert!(
		definitions.iter().any(|definition| definition.contains("DEFINE ANALYZER")),
		"{definitions:#?}"
	);
	assert!(
		definitions.iter().any(|definition| definition.contains("INDEX fb__2 ON t")),
		"{definitions:#?}"
	);
}

#[test]
fn dropping_a_mysql_fulltext_index_removes_every_engine_index_that_holds_a_column_of_it() {
	let mut catalog = MemoryCatalog::new();
	catalog.add_fulltext_index(
		"t",
		crate::catalog::FulltextIndexInfo {
			name: "fbc".to_owned(),
			columns: vec!["b".to_owned(), "c".to_owned()],
			members: vec!["fbc".to_owned(), "fbc__2".to_owned()],
		},
	);
	for sql in ["DROP INDEX fbc ON t", "ALTER TABLE t DROP INDEX fbc"] {
		let removed = mysql_statement_sql(sql, &catalog).join("\n");
		assert!(removed.contains("REMOVE INDEX fbc ON t"), "{sql}: {removed}");
		assert!(removed.contains("REMOVE INDEX fbc__2 ON t"), "{sql}: {removed}");
	}
	// An index the catalog does not know as a full-text one is removed by its name alone.
	let removed = mysql_statement_sql("DROP INDEX other ON t", &catalog).join("\n");
	assert_eq!(removed.matches("REMOVE INDEX").count(), 1, "{removed}");
}

#[test]
fn a_mysql_fulltext_index_over_a_column_the_catalog_describes_as_not_text_is_refused() {
	use crate::catalog::{ColumnAssert, ColumnShape};
	let described = |kind: Kind| {
		MemoryCatalog::new().with_column_shape(
			"d",
			"n",
			ColumnShape {
				kind: Some(kind),
				assert: ColumnAssert::None,
				has_default: false,
				default: None,
				on_update: None,
				has_reference: false,
			},
		)
	};
	for kind in [Kind::I32, Kind::Either(vec![Kind::None, Kind::Null, Kind::I32]), Kind::Datetime] {
		for sql in ["CREATE FULLTEXT INDEX fi ON d (n)", "ALTER TABLE d ADD FULLTEXT (n)"] {
			assert_eq!(
				mysql_statement_refusal(sql, &described(kind.clone())),
				(1283, "Column 'n' cannot be part of FULLTEXT index".to_owned()),
				"{sql}: {kind:?}"
			);
		}
	}
	let text = described(Kind::Either(vec![Kind::None, Kind::Null, Kind::String]));
	assert!(!mysql_statement_sql("CREATE FULLTEXT INDEX fi ON d (n)", &text).is_empty());
}

mod bounded_sequence_default {
	use super::super::ddl::lower_pgsql_ddl_definitions_with;
	use crate::catalog::{MemoryCatalog, SequenceInfo};
	use crate::error::PlanError;

	fn sequence(name: &str, data_type: &str, max_value: i64) -> SequenceInfo {
		SequenceInfo {
			name: name.to_owned(),
			schema: "public".to_owned(),
			data_type: data_type.to_owned(),
			start: 1,
			increment: 1,
			min_value: 1,
			max_value,
			cache: 1,
			cycle: false,
		}
	}

	/// `bq` has a `MAXVALUE` of its own; `si` is bounded only by its `AS integer` type.
	fn catalog() -> MemoryCatalog {
		MemoryCatalog::new().with_user_sequences(vec![
			sequence("bq", "bigint", 2),
			sequence("si", "integer", i64::from(i32::MAX)),
		])
	}

	fn create_with_default(catalog: &MemoryCatalog, default: &str) -> Result<(), PlanError> {
		let sql = format!("CREATE TABLE t (id int DEFAULT {default} PRIMARY KEY, v text)");
		let stmt = surrealdb_pgsql::parse_statement(&sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog).map(|_| ())
	}

	#[test]
	fn a_default_that_draws_a_bounded_sequence_is_refused_however_the_name_is_written() {
		for default in [
			"nextval('bq')",
			"nextval('\"bq\"')",
			"nextval('public.bq')",
			"nextval('\"public\".\"bq\"')",
			"nextval('BQ'::regclass)",
			"nextval(('\"bq\"')::regclass)",
			"coalesce(nextval('\"bq\"'), 0)",
			"(nextval('\"bq\"') + 0)",
			"nextval(lower('BQ'))",
		] {
			let err = create_with_default(&catalog(), default).expect_err(default);
			assert_eq!(err.pg_sqlstate(), "0A000", "{default}: {err}");
			assert!(
				err.to_string().contains("MINVALUE, MAXVALUE, CYCLE or a negative INCREMENT"),
				"{default}: {err}"
			);
		}
	}

	#[test]
	fn a_default_that_draws_a_sequence_bounded_only_by_its_type_is_accepted() {
		for default in [
			"nextval('si')",
			"nextval('\"si\"'::regclass)",
			"coalesce(nextval('si'), length('bq'))",
		] {
			create_with_default(&catalog(), default)
				.unwrap_or_else(|err| panic!("{default}: {err}"));
		}
		let unbounded = MemoryCatalog::new().with_user_sequences(vec![sequence(
			"si",
			"integer",
			i64::from(i32::MAX),
		)]);
		create_with_default(&unbounded, "nextval(lower('SI'))")
			.unwrap_or_else(|err| panic!("a dynamic name: {err}"));
	}
}

mod identity_type_bounds {
	use super::super::ddl::lower_pgsql_ddl_definitions_with;
	use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
	use crate::error::PlanError;

	fn lower(catalog: &MemoryCatalog, sql: &str) -> Result<(), PlanError> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		lower_pgsql_ddl_definitions_with(&stmt, catalog).map(|_| ())
	}

	/// The identity options drizzle-kit writes, which spell out the defaults with `MAXVALUE max`.
	fn drizzle_options(max: &str) -> String {
		format!(
			"(sequence name \"t_id_seq\" INCREMENT BY 1 MINVALUE 1 MAXVALUE {max} START WITH 1 \
			 CACHE 1)"
		)
	}

	#[test]
	fn an_identity_column_accepts_the_bounds_of_its_type() {
		for (data_type, max) in [
			("integer", "2147483647"),
			("int4", "2147483647"),
			("smallint", "32767"),
			("bigint", "9223372036854775807"),
		] {
			let sql = format!(
				"CREATE TABLE t (\"id\" {data_type} PRIMARY KEY NOT NULL GENERATED ALWAYS AS \
				 IDENTITY {}, \"name\" text)",
				drizzle_options(max)
			);
			lower(&MemoryCatalog::new(), &sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
		}
		let sql = format!(
			"ALTER TABLE t ADD COLUMN n integer GENERATED BY DEFAULT AS IDENTITY {}",
			drizzle_options("2147483647")
		);
		lower(&MemoryCatalog::new(), &sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
	}

	#[test]
	fn an_identity_column_refuses_bounds_its_type_does_not_set() {
		for (data_type, options) in [
			("bigint", drizzle_options("2147483647")),
			("integer", drizzle_options("100")),
			("integer", "(MINVALUE 2)".to_owned()),
			("smallint", drizzle_options("2147483647")),
		] {
			let sql = format!(
				"CREATE TABLE t (id {data_type} GENERATED ALWAYS AS IDENTITY {options} PRIMARY KEY)"
			);
			let err = lower(&MemoryCatalog::new(), &sql).expect_err(&sql);
			assert_eq!(err.pg_sqlstate(), "0A000", "{sql}: {err}");
			assert!(err.to_string().contains("identity column with M"), "{sql}: {err}");
		}
	}

	#[test]
	fn adding_identity_to_a_column_reads_the_bounds_of_its_type_from_the_catalog() {
		let mut id = ColumnInfo::new("id", 0);
		id.data_type = Some("integer".to_owned());
		id.is_nullable = false;
		let catalog = MemoryCatalog::new()
			.with_listed_tables(vec![TableSchema::new("t", vec![id]).with_schema("public")]);
		let accepted = format!(
			"ALTER TABLE t ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY {}",
			drizzle_options("2147483647")
		);
		lower(&catalog, &accepted).unwrap_or_else(|err| panic!("{accepted}: {err}"));
		let refused = format!(
			"ALTER TABLE t ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY {}",
			drizzle_options("9223372036854775807")
		);
		let err = lower(&catalog, &refused).expect_err(&refused);
		assert!(err.to_string().contains("identity column with MAXVALUE"), "{err}");
	}
}

#[test]
fn a_mysql_column_named_by_the_empty_string_is_refused() {
	for sql in [
		"CREATE TABLE c (id INT PRIMARY KEY, `` VARCHAR(10))",
		"ALTER TABLE c ADD COLUMN `` VARCHAR(10) COLLATE utf8mb4_bin",
		"ALTER TABLE c MODIFY COLUMN `` VARCHAR(10)",
		"ALTER TABLE c CHANGE COLUMN n `` VARCHAR(10)",
		"ALTER TABLE c RENAME COLUMN n TO ``",
	] {
		assert_eq!(
			mysql_statement_refusal(sql, &EmptyCatalog),
			(1166, "Incorrect column name ''".to_owned()),
			"{sql}"
		);
	}
	assert!(
		!mysql_statement_sql("ALTER TABLE c ADD COLUMN m VARCHAR(10)", &EmptyCatalog).is_empty()
	);
}

#[test]
fn a_pgsql_column_named_by_the_empty_string_is_refused() {
	for sql in [
		"CREATE TABLE c (id int PRIMARY KEY, \"\" text COLLATE \"C\")",
		"ALTER TABLE c ADD COLUMN \"\" text",
		"ALTER TABLE c RENAME COLUMN n TO \"\"",
	] {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let err = lower_pgsql_ddl_definitions(&stmt).expect_err(sql);
		assert!(err.to_string().contains("zero-length delimited identifier"), "{sql}: {err}");
	}
}
