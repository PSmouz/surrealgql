//! The table of the SQL metadata rows on a datastore: how a database whose table an earlier
//! release defined catches up with the definition of this one, and how the rows of a removed table
//! are removed.

use std::sync::Arc;

use surrealdb_sqlplan::catalog::metadata::schema::{Migration, definitions_with};
use surrealdb_sqlplan::catalog::metadata::{Key, Row, put, remove_table};
use surrealdb_types::{ToSql, Value};

use crate::dbs::Session;
use crate::expr::{Block, Expr};
use crate::kvs::Datastore;

fn session() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

async fn datastore() -> Arc<Datastore> {
	let ds = Datastore::new("memory").await.expect("the datastore opens");
	run(&ds, "DEFINE NAMESPACE test; DEFINE DATABASE test;").await;
	ds
}

/// Run `sql` as the owner of the database, and answer what its last statement answered.
async fn run(ds: &Datastore, sql: &str) -> Value {
	let mut last = Value::None;
	for response in ds.execute(sql, &session(), None).await.expect("the request runs") {
		last = response.result.unwrap_or_else(|error| panic!("{sql}: {error}"));
	}
	last
}

fn parse_one(source: &str) -> Expr {
	let ast = crate::syn::parse(source).expect("the statement parses");
	let mut expressions = ast.expressions;
	assert_eq!(expressions.len(), 1, "{source}");
	let surrealdb_expr::parser::TopLevelExpr::Expr(expr) = expressions.remove(0) else {
		panic!("a plain statement: {source}");
	};
	expr
}

/// Run the statements a block that writes a row runs first, as one block.
async fn run_definitions(ds: &Datastore, additions: Vec<Expr>, migrations: &[Migration]) {
	let block = Expr::Block(Box::new(Block(definitions_with(additions, migrations))));
	run(ds, &block.to_sql()).await;
}

fn first_migration() -> Vec<Expr> {
	vec![parse_one("ALTER TABLE __sql_metadata COMMENT 'first'")]
}

fn second_migration() -> Vec<Expr> {
	vec![parse_one("ALTER TABLE __sql_metadata COMMENT 'second'")]
}

/// The revision the marker holds, as SurrealQL writes it: `NONE` when there is no marker.
async fn marker_revision(ds: &Datastore) -> String {
	run(ds, "RETURN __sql_metadata:['schema'].revision").await.to_sql()
}

async fn table_comment(ds: &Datastore) -> Value {
	run(ds, "RETURN (INFO FOR DB).tables.__sql_metadata").await
}

#[tokio::test]
async fn a_database_with_no_table_is_taken_to_the_newest_revision_and_not_again() {
	let ds = datastore().await;
	run_definitions(&ds, Vec::new(), &[first_migration, second_migration]).await;
	assert_eq!(marker_revision(&ds).await, "3");
	let defined = table_comment(&ds).await.to_sql();
	assert!(defined.contains("COMMENT 'second'"), "{defined}");

	run(&ds, "ALTER TABLE __sql_metadata COMMENT 'edited'").await;
	run_definitions(&ds, Vec::new(), &[first_migration, second_migration]).await;
	let kept = table_comment(&ds).await.to_sql();
	assert!(
		kept.contains("COMMENT 'edited'"),
		"a revision that is reached is not migrated to again: {kept}"
	);
	assert_eq!(marker_revision(&ds).await, "3");
}

#[tokio::test]
async fn a_table_with_no_marker_is_at_the_first_revision() {
	let ds = datastore().await;
	run(&ds, "DEFINE TABLE __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE").await;
	assert_eq!(marker_revision(&ds).await, "NONE");
	run_definitions(&ds, Vec::new(), &[first_migration]).await;
	assert_eq!(marker_revision(&ds).await, "2");
	let defined = table_comment(&ds).await.to_sql();
	assert!(defined.contains("COMMENT 'first'"), "{defined}");
}

#[tokio::test]
async fn a_release_behind_the_marker_changes_nothing_and_never_moves_it_back() {
	let ds = datastore().await;
	run_definitions(&ds, Vec::new(), &[first_migration, second_migration]).await;
	run(&ds, "ALTER TABLE __sql_metadata COMMENT 'edited'").await;
	run_definitions(&ds, Vec::new(), &[first_migration]).await;
	run_definitions(&ds, Vec::new(), &[]).await;
	assert_eq!(marker_revision(&ds).await, "3");
	let kept = table_comment(&ds).await.to_sql();
	assert!(kept.contains("COMMENT 'edited'"), "{kept}");
}

#[tokio::test]
async fn an_addition_is_made_where_it_is_missing_and_replaces_nothing() {
	let ds = datastore().await;
	run(&ds, "DEFINE TABLE __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE").await;
	let additions = || {
		vec![
			parse_one("DEFINE FIELD IF NOT EXISTS probe ON __sql_metadata COMMENT 'added'"),
			parse_one("DEFINE INDEX IF NOT EXISTS probe_index ON __sql_metadata FIELDS probe"),
		]
	};
	run_definitions(&ds, additions(), &[]).await;
	let info = run(&ds, "RETURN INFO FOR TABLE __sql_metadata").await.to_sql();
	assert!(info.contains("probe"), "{info}");
	assert!(info.contains("probe_index"), "{info}");

	run(&ds, "DEFINE FIELD OVERWRITE probe ON __sql_metadata COMMENT 'theirs'").await;
	run_definitions(&ds, additions(), &[]).await;
	let info = run(&ds, "RETURN INFO FOR TABLE __sql_metadata").await.to_sql();
	assert!(
		info.contains("COMMENT 'theirs'"),
		"an addition does not replace what is there: {info}"
	);
}

/// The text of a string, and the SurrealQL of anything else.
fn text_of(value: &Value) -> String {
	if let Value::String(text) = value {
		text.clone()
	} else {
		value.to_sql()
	}
}

async fn ids(ds: &Datastore) -> Vec<String> {
	let Value::Array(ids) =
		run(ds, "SELECT VALUE <string>id FROM __sql_metadata ORDER BY id").await
	else {
		panic!("the ids are a list");
	};
	ids.iter().map(text_of).collect()
}

/// The names that a name of an object, or a table, may be, at the edges of how strings sort.
const NAMES: [&str; 7] = ["a", "ab", "a b", "é", "😀", "\u{7f}", "\u{10FFFF}"];

#[tokio::test]
async fn the_rows_of_a_removed_table_are_removed_and_no_row_of_another_table() {
	let ds = datastore().await;
	run(&ds, "DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE")
		.await;
	let row = Row::Check {
		definition: "CHECK (v < 9)".to_owned(),
	};
	for table in NAMES {
		let mut keys = vec![Key::table(table)];
		keys.extend(NAMES.iter().map(|name| Key::event(table, name)));
		keys.extend(NAMES.iter().map(|name| Key::index(table, name)));
		for key in keys {
			// The kind of a row does not matter to the removal, which goes by key alone.
			run(&ds, &put(&key, &row).to_sql()).await;
		}
	}
	run(
		&ds,
		"UPSERT __sql_metadata:['schema'] CONTENT { kind: 'schema', revision: 2 } RETURN NONE",
	)
	.await;
	let all = ids(&ds).await;
	assert_eq!(all.len(), NAMES.len() * (1 + 2 * NAMES.len()) + 1);

	for (at, table) in NAMES.iter().enumerate() {
		run(&ds, &remove_table(table).to_sql()).await;
		let left = ids(&ds).await;
		let per_table = 1 + 2 * NAMES.len();
		assert_eq!(
			left.len(),
			all.len() - (at + 1) * per_table,
			"removing the rows of `{table}` removed the rows of another table or left some"
		);
		let first = format!("__sql_metadata:['table', '{table}'");
		assert!(!left.iter().any(|id| id.contains(&first)), "{table}: {left:?}");
	}
	assert_eq!(
		ids(&ds).await,
		["__sql_metadata:['schema']"],
		"the marker of the revision is the row of no table"
	);
}

#[tokio::test]
async fn the_rows_of_a_removed_table_are_found_by_key_ranges_and_never_by_scanning_the_table() {
	let ds = datastore().await;
	run(&ds, "DEFINE TABLE IF NOT EXISTS __sql_metadata TYPE NORMAL SCHEMALESS PERMISSIONS NONE")
		.await;
	let plan = run(&ds, &format!("EXPLAIN {}", remove_table("t").to_sql())).await;
	let plan = text_of(&plan);
	let expected_scans = surrealdb_sqlplan::catalog::metadata::Object::ALL
		.into_iter()
		.filter(|object| object.in_a_table())
		.count();
	assert_eq!(plan.matches("RecordIdScan").count(), expected_scans, "{plan}");
	assert!(!plan.contains("TableScan") && !plan.contains("Scan [table"), "{plan}");
	// The plan of a scan of the table, for contrast: the words above are what a scan is called.
	let scan = run(&ds, "EXPLAIN SELECT * FROM __sql_metadata WHERE `table` = 't'").await;
	let scan = text_of(&scan);
	assert!(!scan.contains("RecordIdScan"), "{scan}");
}
