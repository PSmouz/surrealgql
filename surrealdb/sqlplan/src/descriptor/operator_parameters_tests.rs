//! The types of the parameters that sit beside an operand or a parameter of a known type, as
//! PostgreSQL 18.4 announces them for the same statements.

use surrealdb_expr::expr::statements::define::SqlTypeDialect;

use crate::binder;
use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
use crate::declared_type::DeclaredSqlType;
use crate::dialect::DialectPolicy;

fn catalog(declared: &[i32]) -> MemoryCatalog {
	let columns = [
		("id", "int4"),
		("n", "int4"),
		("nm", "text"),
		("ts", "timestamptz"),
		("i4", "int4[]"),
		("tx", "text[]"),
		("r", "int4range"),
	]
	.iter()
	.enumerate()
	.map(|(ordinal, (name, declared))| {
		let sql = DeclaredSqlType::parse(SqlTypeDialect::PostgreSql, declared).unwrap();
		ColumnInfo::new(*name, ordinal).with_type(*declared).with_declared(sql)
	})
	.collect();
	let mut catalog = MemoryCatalog::new();
	catalog.add_table(TableSchema::new("ae", columns).with_schema("public"));
	catalog.with_parameter_types(declared)
}

/// The OIDs of the parameters of `sql` as a statement announces them, for a client that declares
/// `declared` (an OID of zero leaves a parameter open): a parameter the client declared keeps its
/// type and the description types the others.
fn described(sql: &str, declared: &[i32]) -> Vec<i32> {
	let catalog = catalog(declared);
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	let bound = binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
		.unwrap_or_else(|error| panic!("{sql} {declared:?}: {error:?}"));
	bound
		.describe_parameters(&catalog)
		.param_types
		.iter()
		.enumerate()
		.map(|(index, ty)| match declared.get(index) {
			Some(oid) if *oid != 0 => *oid,
			Some(_) | None => ty.to_pg_oid(),
		})
		.collect()
}

/// Each statement with the OIDs its client declares and the OIDs PostgreSQL announces for it.
fn check(cases: &[(&str, &[i32], &[i32])]) {
	for (sql, declared, expected) in cases {
		let sql = format!("SELECT 1 FROM ae WHERE {sql}");
		assert_eq!(described(&sql, declared), *expected, "{sql} {declared:?}");
	}
}

#[test]
fn a_parameter_beside_a_declared_array_or_range_takes_its_type() {
	check(&[
		("$1 @> $2", &[1007, 0], &[1007, 1007]),
		("$1 @> $2", &[0, 1007], &[1007, 1007]),
		("$2 @> $1", &[1007, 0], &[1007, 1007]),
		("$1 <@ $2", &[1009, 0], &[1009, 1009]),
		("$1 <@ $2", &[0, 1009], &[1009, 1009]),
		("$1 && $2", &[1007, 0], &[1007, 1007]),
		("$1 && $2", &[0, 1009], &[1009, 1009]),
		("$1 @> $2", &[3904, 0], &[3904, 3904]),
		("$1 <@ $2", &[0, 3904], &[3904, 3904]),
		("$1 @> $2", &[1007], &[1007, 1007]),
	]);
}

#[test]
fn a_parameter_beside_a_declared_parameter_takes_its_type_in_every_predicate() {
	check(&[
		("$1 = $2", &[23, 0], &[23, 23]),
		("$1 < $2", &[0, 1184], &[1184, 1184]),
		("$1 IS DISTINCT FROM $2", &[2950, 0], &[2950, 2950]),
		("$1 IN ($2, $3)", &[0, 0, 20], &[20, 20, 20]),
		("$1 IN ($2, $3)", &[1007, 0, 0], &[1007, 1007, 1007]),
		("$1 BETWEEN $2 AND $3", &[23, 0, 0], &[23, 23, 23]),
		("$1 BETWEEN $2 AND $3", &[0, 701, 0], &[701, 701, 701]),
		("$1 = ANY($2)", &[23, 0], &[23, 1007]),
		("$1 = ANY($2)", &[25, 0], &[25, 1009]),
		("$1 = ANY($2)", &[0, 1007], &[23, 1007]),
		("$1 = ANY($2)", &[0, 1009], &[25, 1009]),
		("coalesce($1, $2) IS NULL", &[0, 1184], &[1184, 1184]),
		("coalesce($1, $2) IS NULL", &[1007, 0], &[1007, 1007]),
		("nullif($1, $2) IS NULL", &[0, 23], &[23, 23]),
		("greatest($1, $2) IS NULL", &[701, 0], &[701, 701]),
		("(CASE WHEN true THEN $1 ELSE $2 END) IS NULL", &[20, 0], &[20, 20]),
		("(CASE WHEN true THEN $1 ELSE $2 END) IS NULL", &[0, 1009], &[1009, 1009]),
	]);
}

#[test]
fn a_parameter_beside_a_column_takes_its_type_in_every_function_and_case() {
	check(&[
		("coalesce(n, $1) IS NULL", &[], &[23]),
		("coalesce($1, ts) IS NULL", &[], &[1184]),
		("coalesce(i4, $1) IS NULL", &[], &[1007]),
		("nullif(nm, $1) IS NULL", &[], &[25]),
		("greatest(n, $1) IS NULL", &[], &[23]),
		("least($1, n) IS NULL", &[], &[23]),
		("(CASE WHEN true THEN nm ELSE $1 END) IS NULL", &[], &[25]),
		("(CASE WHEN true THEN $1 ELSE r END) IS NULL", &[], &[3904]),
		("(CASE n WHEN $1 THEN 1 ELSE 2 END) = 1", &[], &[23]),
		("(CASE WHEN true THEN $1 ELSE $2 END) = n", &[], &[0, 0]),
	]);
}

#[test]
fn a_concatenation_reads_a_parameter_as_text_unless_the_operand_beside_it_is_an_array() {
	check(&[
		("(n || $1) IS NULL", &[], &[25]),
		("($1 || ts) IS NULL", &[], &[25]),
		("(nm || $1) IS NULL", &[], &[25]),
		("(i4 || $1) IS NULL", &[], &[1007]),
		("($1 || tx) IS NULL", &[], &[1009]),
		("($1 || $2) IS NULL", &[1007, 0], &[1007, 1007]),
		("($1 || $2) IS NULL", &[0, 1009], &[1009, 1009]),
		("($1 || $2) IS NULL", &[23, 0], &[23, 25]),
		("($1 || $2) IS NULL", &[0, 1184], &[25, 1184]),
	]);
}

#[test]
fn an_addition_reads_a_parameter_beside_a_time_or_timestamp_as_an_interval() {
	check(&[
		("(ts + $1) IS NULL", &[], &[1186]),
		("($1 + ts) IS NULL", &[], &[1186]),
		("(ts - $1) IS NULL", &[], &[1184]),
		("(n + $1) IS NULL", &[], &[23]),
		("($1 + $2) IS NULL", &[1184, 0], &[1184, 1186]),
		("($1 + $2) IS NULL", &[0, 1184], &[1186, 1184]),
		("($1 + $2) IS NULL", &[23, 0], &[23, 23]),
	]);
}
