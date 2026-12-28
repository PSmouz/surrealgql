//! Every pair of 66 kinds of operand of `@>`, `<@` and `&&`, as PostgreSQL 18.4 answers it, which
//! is recorded in `containment_matrix.txt`: the operator is chosen (`o`), is not defined for the
//! types (`e`, `42883`), or is not unique (`a`, `42725`).

use crate::binder;
use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
use crate::declared_type::DeclaredSqlType;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundBinaryOp, BoundExpr, BoundSelect};

/// The kinds of operand, in the order of the rows and columns of the matrix: its name, its SQL
/// where `$#` is the number of its parameter, the name PostgreSQL gives its type, and the OID a
/// client declares for the parameter in place of the cast the SQL writes.
const OPERANDS: &[(&str, &str, &str, Option<i32>)] = &[
	("col int4[]", "i4", "integer[]", None),
	("col text[]", "tx", "text[]", None),
	("col jsonb[]", "jb", "jsonb[]", None),
	("tparam int[]", "$#::int[]", "integer[]", Some(1007)),
	("tparam text[]", "$#::text[]", "text[]", Some(1009)),
	("cast int[]", "'{1}'::int[]", "integer[]", None),
	("nullcast int[]", "NULL::int[]", "integer[]", None),
	("nullcast text[]", "NULL::text[]", "text[]", None),
	("subq int[]", "(SELECT i4 FROM ae LIMIT 1)", "integer[]", None),
	("subq text[]", "(SELECT tx FROM ae LIMIT 1)", "text[]", None),
	("NULL", "NULL", "unknown", None),
	("uparam", "$#", "unknown", None),
	("ulit", "'{1}'", "unknown", None),
	("lit 1", "1", "integer", None),
	("lit big", "2147483648", "bigint", None),
	("lit 1.5", "1.5", "numeric", None),
	("lit true", "true", "boolean", None),
	("cast text", "'x'::text", "text", None),
	("cast int", "'1'::int", "integer", None),
	("cast smallint", "'1'::smallint", "smallint", None),
	("cast float8", "'1'::float8", "double precision", None),
	("cast varchar", "'x'::varchar", "character varying", None),
	("cast date", "'2020-01-01'::date", "date", None),
	("cast uuid", "'00000000-0000-0000-0000-000000000000'::uuid", "uuid", None),
	("tparam int", "$#::int", "integer", Some(23)),
	("tparam text", "$#::text", "text", Some(25)),
	("col int", "n", "integer", None),
	("col text", "nm", "text", None),
	("subq int", "(SELECT n FROM ae LIMIT 1)", "integer", None),
	("expr 1+1", "(1+1)", "integer", None),
	("expr 1+1.5", "(1+1.5)", "numeric", None),
	("expr 1=1", "(1=1)", "boolean", None),
	("expr ||", "('a'||'b')", "text", None),
	("fn now", "now()", "timestamp with time zone", None),
	("fn lower", "lower('X')", "text", None),
	("cast jsonb", "'{}'::jsonb", "jsonb", None),
	("cast json", "'{}'::json", "json", None),
	("tparam jsonb", "$#::jsonb", "jsonb", Some(3802)),
	("col jsonb", "j", "jsonb", None),
	("col json", "j2", "json", None),
	("subq jsonb", "(SELECT j FROM ae LIMIT 1)", "jsonb", None),
	("cast int4range", "'[1,2)'::int4range", "int4range", None),
	("cast int8range", "'[1,2)'::int8range", "int8range", None),
	("cast daterange", "'[2020-01-01,2020-02-01)'::daterange", "daterange", None),
	("tparam int4range", "$#::int4range", "int4range", Some(3904)),
	("col int4range", "r", "int4range", None),
	("cast int4multirange", "'{[1,2)}'::int4multirange", "int4multirange", None),
	("cast point", "'(1,1)'::point", "point", None),
	("cast box", "'((0,0),(1,1))'::box", "box", None),
	("cast circle", "'<(0,0),1>'::circle", "circle", None),
	("cast polygon", "'((0,0),(1,1),(1,0))'::polygon", "polygon", None),
	("cast tsquery", "'a'::tsquery", "tsquery", None),
	("cast inet", "'1.2.3.4'::inet", "inet", None),
	("cast cidr", "'1.2.3.0/24'::cidr", "cidr", None),
	("cast tsvector", "'a'::tsvector", "tsvector", None),
	("cast bytea", "'x'::bytea", "bytea", None),
	("cast interval", "'1 day'::interval", "interval", None),
	("cast time", "'01:02'::time", "time without time zone", None),
	("cast timestamptz", "'2020-01-01'::timestamptz", "timestamp with time zone", None),
	("cast bit", "'1'::bit", "bit", None),
	("cast money", "'1'::money", "money", None),
	("cast oid", "'1'::oid", "oid", None),
	("cast macaddr", "'08:00:2b:01:02:03'::macaddr", "macaddr", None),
	("cast name", "'x'::name", "name", None),
	("cast regclass", "'pg_class'::regclass", "regclass", None),
	("cast xml", "'<a/>'::xml", "xml", None),
];

/// The kinds of operand the binder does not model, which it never refuses: the text search types
/// and `xml`.
const UNMODELLED: &[&str] = &["cast tsquery", "cast tsvector", "cast xml"];

/// The operators, as written and as the matrix names them.
const OPERATORS: [&str; 3] = ["@>", "<@", "&&"];

fn catalog() -> MemoryCatalog {
	use surrealdb_expr::expr::statements::define::SqlTypeDialect;

	let columns = [
		("id", "int4"),
		("n", "int4"),
		("nm", "text"),
		("i4", "int4[]"),
		("tx", "text[]"),
		("jb", "jsonb[]"),
		("j", "jsonb"),
		("j2", "json"),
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
	catalog
}

/// The matrix of PostgreSQL's answers: for each operator, the answer of each pair.
fn matrix() -> Vec<Vec<Vec<char>>> {
	let text = include_str!("containment_matrix.txt");
	let mut blocks: Vec<Vec<Vec<char>>> = Vec::new();
	for line in text.lines().filter(|line| !line.starts_with('#')) {
		if line.starts_with("== ") {
			blocks.push(Vec::new());
			continue;
		}
		let (name, cells) = line.rsplit_once(' ').expect("a row of the matrix");
		let row = blocks.len() - 1;
		assert_eq!(name.trim_end(), OPERANDS[blocks[row].len()].0, "the rows are in order");
		blocks[row].push(cells.chars().collect());
	}
	assert_eq!(blocks.len(), OPERATORS.len());
	for block in &blocks {
		assert_eq!(block.len(), OPERANDS.len());
		assert!(block.iter().all(|row| row.len() == OPERANDS.len()));
	}
	blocks
}

/// The statement that asks the operator of two kinds of operand, and the OIDs of its parameters
/// as the client declares them: the casts of typed parameters stay when `declare` is false, and
/// when it is true they are left out and the type is declared.
fn statement(left: usize, symbol: &str, right: usize, declare: bool) -> (String, Vec<i32>) {
	let mut oids = Vec::new();
	let mut operand = |index: usize| {
		let (_, sql, _, declared) = OPERANDS[index];
		if !sql.contains("$#") {
			return sql.to_owned();
		}
		oids.push(match declared {
			Some(oid) if declare => oid,
			Some(_) | None => 0,
		});
		let sql = match declared {
			Some(_) if declare => "$#",
			Some(_) | None => sql,
		};
		sql.replace("$#", &format!("${}", oids.len()))
	};
	let (left, right) = (operand(left), operand(right));
	(format!("SELECT count(*) FROM ae WHERE {left} {symbol} {right}"), oids)
}

fn bind(sql: &str, parameters: Option<&[i32]>) -> Result<BoundSelect, PlanError> {
	let mut catalog = catalog();
	if let Some(oids) = parameters {
		catalog.set_parameter_types(oids);
	}
	let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
	let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
		panic!("expected SELECT");
	};
	binder::pgsql::bind_select(select, &catalog, &DialectPolicy::postgres(), None)
}

/// What the binder is expected to answer for a pair: PostgreSQL's answer, except that a kind of
/// operand the binder does not model is never refused.
fn expected(answer: char, left: usize, right: usize) -> char {
	let unmodelled = |index: usize| UNMODELLED.contains(&OPERANDS[index].0);
	if unmodelled(left) || unmodelled(right) {
		'o'
	} else {
		answer
	}
}

/// The error a statement is refused with.
fn refusal(bound: Result<BoundSelect, PlanError>, cell: &str) -> PlanError {
	match bound {
		Err(error) => error,
		Ok(_) => panic!("{cell}: accepted"),
	}
}

fn check_every_pair(declare: bool) {
	let matrix = matrix();
	let mut counts = [0usize; 3];
	for (symbol, block) in OPERATORS.iter().zip(&matrix) {
		for (left, row) in block.iter().enumerate() {
			for (right, answer) in row.iter().enumerate() {
				let (sql, oids) = statement(left, symbol, right, declare);
				let cell =
					format!("{} {symbol} {}: {sql} {oids:?}", OPERANDS[left].0, OPERANDS[right].0);
				let bound = bind(&sql, Some(&oids));
				let (left_type, right_type) = (OPERANDS[left].2, OPERANDS[right].2);
				match expected(*answer, left, right) {
					'o' => {
						counts[0] += 1;
						// A pair in which no operand is typed as something other than an array is
						// the array operator; any other pair is the operator of its own type,
						// which the plan carries as the JSON containment, and which `&&` has no
						// plan operator for: the binder refuses that as unsupported (`0A000`),
						// where PostgreSQL has the operator.
						let typed_otherwise = |index: usize| {
							let (name, _, kind, _) = OPERANDS[index];
							let computed =
								["lit ", "expr ", "fn "].iter().any(|p| name.starts_with(p));
							!UNMODELLED.contains(&name)
								&& !computed && !kind.ends_with("[]")
								&& kind != "unknown"
						};
						let arrays = !typed_otherwise(left) && !typed_otherwise(right);
						// Two ranges of one type, or a range beside an operand of unknown type
						// that reads as one, are the range operators of the engine.
						let range_call = matches!(
							bound.as_ref().ok().and_then(|bound| bound.where_clause.as_ref()),
							Some(BoundExpr::FunctionCall { name, .. })
								if name == crate::functions::RANGE_OVERLAPS
									|| name == crate::functions::RANGE_CONTAINS
						);
						if range_call {
							continue;
						}
						if *symbol == "&&" && !arrays {
							assert_eq!(
								refusal(bound, &cell),
								PlanError::UnsupportedExpression(
									"Binary op Custom(\"&&\")".to_owned()
								),
								"{cell}"
							);
							continue;
						}
						let bound = bound.unwrap_or_else(|error| panic!("{cell}: {error}"));
						let Some(BoundExpr::Binary {
							op,
							..
						}) = &bound.where_clause
						else {
							panic!("{cell}: no operator in the WHERE clause");
						};
						let array_op = matches!(
							op,
							BoundBinaryOp::ArrayContains
								| BoundBinaryOp::ArrayContainedBy
								| BoundBinaryOp::ArrayOverlaps
						);
						assert_eq!(array_op, arrays, "{cell}: lowered as {op:?}");
						if !array_op {
							assert_eq!(*op, BoundBinaryOp::JsonContains, "{cell}");
						}
					}
					'e' => {
						counts[1] += 1;
						assert_eq!(
							refusal(bound, &cell),
							PlanError::UndefinedOperator(format!(
								"{left_type} {symbol} {right_type}"
							)),
							"{cell}"
						);
					}
					'a' => {
						counts[2] += 1;
						assert_eq!(
							refusal(bound, &cell),
							PlanError::AmbiguousOperator(format!(
								"{left_type} {symbol} {right_type}"
							)),
							"{cell}"
						);
					}
					other => panic!("{cell}: unknown answer {other}"),
				}
			}
		}
	}
	assert_eq!(counts.iter().sum::<usize>(), 3 * OPERANDS.len() * OPERANDS.len());
	assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
}

#[test]
fn every_pair_of_operands_is_accepted_or_refused_as_postgresql_does() {
	check_every_pair(false);
}

#[test]
fn a_parameter_the_client_declared_is_typed_as_a_cast_to_the_type_is() {
	check_every_pair(true);
}

#[test]
fn the_parameters_of_a_statement_that_is_not_analysed_have_no_claimed_type() {
	// A statement lowered to run is not analysed again: its parameters were typed when it was
	// prepared, so a pair of them is neither unknown nor typed here.
	for sql in [
		"SELECT count(*) FROM ae WHERE $1 @> $2",
		"SELECT count(*) FROM ae WHERE $1 <@ NULL",
		"SELECT count(*) FROM ae WHERE i4 && $1",
	] {
		bind(sql, None).unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
	// A pair that PostgreSQL types without a parameter is refused all the same.
	assert!(bind("SELECT NULL @> NULL", None).is_err());
}
