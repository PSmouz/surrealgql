//! `MATCH ... AGAINST`: how a search is bound and lowered, and what it refuses.

use crate::catalog::{FulltextIndexInfo, MemoryCatalog, ParameterValue};
use crate::error::PlanError;
use crate::lower::ddl::lower_mysql_ddl_definitions_with;
use crate::{BinderCatalog, DialectPolicy};

fn index(name: &str, columns: &[&str]) -> FulltextIndexInfo {
	FulltextIndexInfo {
		name: name.to_owned(),
		columns: columns.iter().map(|column| (*column).to_owned()).collect(),
		members: crate::fulltext::member_names(name, columns.len()),
	}
}

/// A catalog whose table `docs` has a `FULLTEXT` index on `title`, one on `body` and one on both.
fn catalog() -> MemoryCatalog {
	let mut catalog = MemoryCatalog::new();
	catalog.add_fulltext_index("docs", index("ft_title", &["title"]));
	catalog.add_fulltext_index("docs", index("ft_body", &["body"]));
	catalog.add_fulltext_index("docs", index("ft_both", &["title", "body"]));
	catalog
}

fn plan_over(sql: &str, catalog: &dyn BinderCatalog) -> Result<String, PlanError> {
	let surrealdb_mysql::ast::stmt::Statement::Select(select) =
		surrealdb_mysql::parse_statement(sql).expect("parse")
	else {
		panic!("expected a select");
	};
	crate::bind_and_lower_mysql(&select, catalog, &DialectPolicy::mysql())
		.map(|plan| format!("{plan:?}"))
}

fn plan(sql: &str) -> Result<String, PlanError> {
	plan_over(sql, &catalog())
}

fn refusal(sql: &str) -> (u16, String) {
	let refusal = plan(sql).expect_err("a refusal");
	if let PlanError::Mysql {
		number,
		message,
		..
	} = refusal
	{
		(number, message)
	} else {
		(0, refusal.to_string())
	}
}

fn matches(plan: &str, word: &str) -> usize {
	plan.matches(&format!("Literal(String(\"{word}\"))")).count()
}

#[test]
fn a_condition_is_the_words_of_its_units_matched_in_every_column_of_the_index() {
	let plan = plan(
		"SELECT id FROM docs WHERE MATCH (title, body) AGAINST ('+fox -dog cat' IN BOOLEAN MODE)",
	)
	.unwrap();
	// The required unit and the excluded one are found in either column; the optional unit
	// decides nothing while one is required.
	assert_eq!(matches(&plan, "fox"), 2, "{plan}");
	assert_eq!(matches(&plan, "dog"), 2, "{plan}");
	assert_eq!(matches(&plan, "cat"), 0, "{plan}");
	assert!(plan.contains("Prefix { op: Not"), "{plan}");
	assert!(!plan.contains("search::score"), "{plan}");
}

#[test]
fn the_words_of_a_unit_with_punctuation_inside_each_take_its_modifier() {
	let plan_of = |search: &str| {
		plan(&format!(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('{search}' IN BOOLEAN MODE)"
		))
		.unwrap()
	};
	// Required: both words are needed. Optional: either is enough.
	assert!(plan_of("+baz.qux").contains("op: And"));
	let optional = plan_of("baz.qux");
	assert!(!optional.contains("op: And") && optional.contains("op: Or"), "{optional}");
	// Excluded: a row that has either word is out.
	let excluded = plan_of("-baz.qux words");
	assert!(excluded.contains("Prefix { op: Not") && excluded.contains("op: Or"), "{excluded}");
}

#[test]
fn a_natural_language_search_wants_any_of_its_words() {
	let plan =
		plan("SELECT id FROM docs WHERE MATCH (body) AGAINST ('database tutorial')").unwrap();
	assert_eq!(matches(&plan, "database"), 1, "{plan}");
	assert_eq!(matches(&plan, "tutorial"), 1, "{plan}");
	assert!(plan.contains("op: Or"), "{plan}");
}

#[test]
fn a_word_the_index_leaves_out_cannot_be_found() {
	// A stopword, and a word shorter than the index holds, in a required unit: no row matches.
	for search in ["+the +fox", "+fox +ab"] {
		let plan = plan(&format!(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('{search}' IN BOOLEAN MODE)"
		))
		.unwrap();
		assert!(plan.contains("Literal(Bool(false))"), "{search}: {plan}");
	}
	// The same words in an optional unit are left out of the search.
	let plan =
		plan("SELECT id FROM docs WHERE MATCH (body) AGAINST ('the fox' IN BOOLEAN MODE)").unwrap();
	assert_eq!(matches(&plan, "the"), 0, "{plan}");
	assert_eq!(matches(&plan, "fox"), 1, "{plan}");
}

#[test]
fn a_relevance_is_the_sum_of_the_scores_of_its_columns_and_keeps_every_row() {
	let plan = plan("SELECT id, MATCH (title, body) AGAINST ('fox') FROM docs").unwrap();
	assert_eq!(plan.matches("search::score").count(), 2, "{plan}");
	// The scoring matches are in the `WHERE`, `OR`ed with `TRUE` so that no row is lost.
	assert!(plan.contains("Filter"), "{plan}");
	assert!(plan.contains("right: Literal(Bool(true))"), "{plan}");
	assert!(plan.contains("rf: Some(1)") && plan.contains("rf: Some(2)"), "{plan}");
	// A select that reads no relevance has no such clause.
	let plain = plan_over("SELECT id FROM docs", &catalog()).unwrap();
	assert!(!plain.contains("Filter"), "{plain}");
}

#[test]
fn two_searches_of_one_statement_number_their_matches_apart() {
	let plan =
		plan("SELECT id, MATCH (body) AGAINST ('fox'), MATCH (title) AGAINST ('dog') FROM docs")
			.unwrap();
	assert!(plan.contains("rf: Some(1)") && plan.contains("rf: Some(2)"), "{plan}");
}

#[test]
fn a_search_is_refused_with_the_number_and_the_text_mysql_gives_it() {
	for (sql, number, message) in [
		(
			"SELECT id FROM docs WHERE MATCH (n) AGAINST ('x')",
			1191,
			"Can't find FULLTEXT index matching the column list",
		),
		(
			"SELECT id FROM other WHERE MATCH (body) AGAINST ('x')",
			1191,
			"Can't find FULLTEXT index matching the column list",
		),
		(
			"SELECT id FROM docs WHERE MATCH (body, id) AGAINST ('x')",
			1191,
			"Can't find FULLTEXT index matching the column list",
		),
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST (title)",
			1210,
			"Incorrect arguments to AGAINST",
		),
		(
			"SELECT id FROM docs WHERE MATCH (body) AGAINST ('+-x' IN BOOLEAN MODE)",
			1064,
			"syntax error, unexpected '-'",
		),
	] {
		assert_eq!(refusal(sql), (number, message.to_owned()), "{sql}");
	}
}

#[test]
fn what_the_engines_matcher_cannot_do_is_refused_as_unsupported() {
	for sql in [
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('x' WITH QUERY EXPANSION)",
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('x*' IN BOOLEAN MODE)",
		"SELECT id FROM docs WHERE MATCH (body) AGAINST ('\"a phrase\"' IN BOOLEAN MODE)",
		"SELECT id FROM docs WHERE NOT MATCH (body) AGAINST ('x')",
		"SELECT id FROM docs d JOIN docs e ON d.id = e.id WHERE MATCH (d.body) AGAINST ('x')",
		"SELECT COUNT(*), MATCH (body) AGAINST ('x') FROM docs GROUP BY id",
	] {
		match plan(sql) {
			Err(PlanError::UnsupportedExpression(_)) => {}
			other => panic!("{sql}: {other:?}"),
		}
	}
	// Under a doubled `NOT` the search is a condition again.
	assert!(plan("SELECT id FROM docs WHERE NOT NOT MATCH (body) AGAINST ('x')").is_ok());
}

#[test]
fn a_search_that_is_a_parameter_is_read_from_the_value_the_catalog_was_told() {
	let sql = "SELECT id FROM docs WHERE MATCH (body) AGAINST (? IN BOOLEAN MODE)";
	let mut told = catalog();
	told.set_parameter_values(&[Some(ParameterValue::Text("+fox".to_owned()))]);
	let plan = plan_over(sql, &told).unwrap();
	assert_eq!(matches(&plan, "fox"), 1, "{plan}");

	let mut told = catalog();
	told.set_parameter_values(&[Some(ParameterValue::Text("+-fox".to_owned()))]);
	let refusal = plan_over(sql, &told).expect_err("a refusal");
	let PlanError::Mysql {
		number,
		message,
		..
	} = refusal
	else {
		panic!("{refusal:?}");
	};
	assert_eq!((number, message.as_str()), (1064, "syntax error, unexpected '-'"));

	// A catalog that was told nothing binds the statement, as a client's description of it
	// does, and refuses to lower it.
	let surrealdb_mysql::ast::stmt::Statement::Select(select) =
		surrealdb_mysql::parse_statement(sql).expect("parse")
	else {
		panic!("expected a select");
	};
	assert!(
		crate::binder::mysql::bind_select(&select, &catalog(), &DialectPolicy::mysql(), None)
			.is_ok()
	);
	assert!(matches!(plan_over(sql, &catalog()), Err(PlanError::UnsupportedExpression(_))));
}

#[test]
fn a_catalog_that_defers_the_schema_checks_is_not_told_that_no_index_covers_the_columns() {
	let surrealdb_mysql::ast::stmt::Statement::Select(select) =
		surrealdb_mysql::parse_statement("SELECT id FROM docs WHERE MATCH (body) AGAINST ('x')")
			.expect("parse")
	else {
		panic!("expected a select");
	};
	let deferring = MemoryCatalog::new().deferring_schema_checks();
	assert!(
		crate::binder::mysql::bind_select(&select, &deferring, &DialectPolicy::mysql(), None)
			.is_ok()
	);
}

#[test]
fn the_indexes_a_request_defines_and_removes_are_the_ones_its_later_statements_see() {
	let outer = MemoryCatalog::new();
	let mut staged = crate::StagedCatalog::new(&outer);
	let define = |sql: &str, staged: &mut crate::StagedCatalog<'_>| {
		let statement = surrealdb_mysql::parse_statement(sql).expect("parse");
		let exprs = lower_mysql_ddl_definitions_with(&statement, &*staged).expect("lower");
		staged.stage(&exprs);
	};
	define(
		"CREATE TABLE t (id INT, a TEXT, b TEXT, FULLTEXT KEY f (a, b), FULLTEXT KEY g (b))",
		&mut staged,
	);
	let names = |staged: &crate::StagedCatalog<'_>| {
		let mut names: Vec<_> = staged
			.fulltext_indexes(None, "t")
			.into_iter()
			.map(|index| (index.name, index.columns, index.members))
			.collect();
		names.sort();
		names
	};
	assert_eq!(
		names(&staged),
		[
			(
				"f".to_owned(),
				vec!["a".to_owned(), "b".to_owned()],
				vec!["f".to_owned(), "f__2".to_owned()]
			),
			("g".to_owned(), vec!["b".to_owned()], vec!["g".to_owned()]),
		]
	);
	define("ALTER TABLE t ADD FULLTEXT (a)", &mut staged);
	define("DROP INDEX f ON t", &mut staged);
	let listed = names(&staged);
	assert_eq!(listed.iter().map(|index| index.0.as_str()).collect::<Vec<_>>(), ["a", "g"]);
	define("DROP TABLE t", &mut staged);
	assert!(names(&staged).is_empty());
}
