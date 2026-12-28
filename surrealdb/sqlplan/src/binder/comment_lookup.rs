//! `obj_description` and `col_description`: the comment a table or a column carries.
//!
//! A comment is a property of the table or the column that the catalog lists, so a call becomes a
//! lookup over the comments the catalog lists, and a table or a column with none is `NULL`. The
//! table is named by the text of its name or by its oid, as the argument of `obj_description`
//! and `col_description` is a `regclass` or an `oid`:
//!
//! - a name is the bare name, or the name qualified by its schema and by the database, each part
//!   bare or in double quotes ([`relation_spellings`]), which is how a client writes
//!   `(quote_ident(table_schema) || '.' || quote_ident(table_name))::regclass`;
//! - an oid is the number `pg_class` lists for the table, as a number or as the text of one.
//!
//! `obj_description(table, catalog)` answers only for the catalog `pg_class`: the comments of
//! the other catalogs' objects are not kept, and so are `NULL`. `col_description(table, number)`
//! answers for the column at that 1-based position, and for position `0`, which names the table,
//! with the table's own comment, as the position of a comment in `pg_description` does.
//!
//! The arguments are expressions of the caller's, which can be long (a name built by joining the
//! parts of a qualified name). The call is the two lookups of [`catalog_lookup`]: the oid the table
//! argument names, and the text at that oid and the position. Each argument is held once, so the
//! size of the lookup is that of the arguments and the comments, not their product.

use std::collections::BTreeMap;

use super::catalog_lookup::{self, integer, text};
use crate::catalog::BinderCatalog;
use crate::catalog::relations::{ObjectComment, object_comments, relation_spellings};
use crate::ir::{BoundBinaryOp, BoundExpr, BoundLiteral};

/// The comments of one table: the table's own at position `0`, then its columns', each at the
/// 1-based position of the column.
struct Commented {
	table_oid: i64,
	table: String,
	schema: String,
	comments: Vec<(i64, String)>,
}

/// The comments of `comments` grouped by the table that holds them: one entry for each table, in
/// the order of the table oids, with the table's comments in the order of their positions. The
/// grouping does not depend on the order `comments` come in, so a table's comments are one entry
/// wherever they are among those of other tables.
fn commented_tables(comments: Vec<ObjectComment>) -> Vec<Commented> {
	let mut tables: BTreeMap<i64, Commented> = BTreeMap::new();
	for comment in comments {
		tables
			.entry(comment.table_oid)
			.or_insert_with(|| Commented {
				table_oid: comment.table_oid,
				table: comment.table,
				schema: comment.schema,
				comments: Vec::new(),
			})
			.comments
			.push((comment.subid, comment.text));
	}
	let mut tables: Vec<Commented> = tables.into_values().collect();
	for table in &mut tables {
		table.comments.sort_by_key(|(position, _)| *position);
	}
	tables
}

/// The positions a lookup answers for.
#[derive(Clone, Copy)]
enum Positions {
	/// The table's own comment, at position `0`.
	Table,
	/// Every comment, at the position the caller gives.
	Any,
}

/// The lookup that `fn_name` (`obj_description` or `col_description`) called with `args` is, or
/// `None` when the catalog lists no comment for it, so the call is answered as `NULL`, or when
/// `args` does not have the shape of either function.
pub(super) fn bind(
	fn_name: &str,
	args: &[BoundExpr],
	catalog: &dyn BinderCatalog,
) -> Option<BoundExpr> {
	let database = catalog.current_database();
	let tables = commented_tables(object_comments(&catalog.constraint_tables()));
	match (fn_name, args) {
		("obj_description", [table]) => {
			lookup(table, &integer(0), &tables, database, Positions::Table)
		}
		("obj_description", [table, catalogue]) => {
			let comment = lookup(table, &integer(0), &tables, database, Positions::Table)?;
			Some(case(vec![(equal(catalogue.clone(), text("pg_class")), comment)]))
		}
		("col_description", [table, number]) => {
			lookup(table, number, &tables, database, Positions::Any)
		}
		_ => None,
	}
}

/// The lookup of the comment of the table `table` names at `position`, over the comments `tables`
/// hold at the `positions` it answers for; `None` when there is none.
fn lookup(
	table: &BoundExpr,
	position: &BoundExpr,
	tables: &[Commented],
	database: Option<&str>,
	positions: Positions,
) -> Option<BoundExpr> {
	let mut names = Vec::new();
	let mut comments = Vec::new();
	for held in tables {
		let answered: Vec<_> = held
			.comments
			.iter()
			.filter(|(at, _)| matches!(positions, Positions::Any) || *at == 0)
			.collect();
		if answered.is_empty() {
			continue;
		}
		for spelling in relation_spellings(database, &held.schema, &held.table)
			.into_iter()
			.chain([held.table_oid.to_string()])
			.map(text)
			.chain([integer(held.table_oid)])
		{
			names.push((spelling, held.table_oid));
		}
		for (at, comment) in answered {
			comments.push((held.table_oid, integer(*at), comment.clone()));
		}
	}
	catalog_lookup::text_of(
		catalog_lookup::oid_of(table.clone(), names),
		position.clone(),
		comments,
	)
}

/// The first of `branches` whose condition holds, and `NULL` when none does.
fn case(branches: Vec<(BoundExpr, BoundExpr)>) -> BoundExpr {
	BoundExpr::Case {
		operand: None,
		branches,
		else_expr: Some(Box::new(BoundExpr::Literal(BoundLiteral::Null))),
	}
}

fn equal(left: BoundExpr, right: BoundExpr) -> BoundExpr {
	BoundExpr::Binary {
		left: Box::new(left),
		op: BoundBinaryOp::Equal,
		right: Box::new(right),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
	use crate::functions::{CATALOG_OID, CATALOG_TEXT};

	/// `note`, a table with a comment and a column with one, `plain`, which has none, and `zed`,
	/// the third table, with a comment.
	fn catalog() -> MemoryCatalog {
		MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new(
				"note",
				vec![
					ColumnInfo::new("id", 0),
					ColumnInfo::new("body", 1).with_comment("the body text"),
				],
			)
			.with_schema("public")
			.with_comment("the table of notes"),
			TableSchema::new("plain", vec![ColumnInfo::new("id", 0)]).with_schema("public"),
			TableSchema::new("zed", vec![ColumnInfo::new("id", 0)])
				.with_schema("public")
				.with_comment("the last table"),
		])
	}

	/// `count` tables, each with a comment and a column with one.
	fn many_commented(count: usize) -> MemoryCatalog {
		MemoryCatalog::new().with_listed_tables(
			(0..count)
				.map(|i| {
					TableSchema::new(
						format!("table_{i}"),
						vec![
							ColumnInfo::new("id", 0),
							ColumnInfo::new("body", 1).with_comment("c"),
						],
					)
					.with_schema("public")
					.with_comment("t")
				})
				.collect(),
		)
	}

	/// What a lookup holds: its two arguments, the names with the oid each stands for, and the
	/// comments as `(oid, position, text)`.
	struct Lookup {
		table: BoundExpr,
		position: BoundExpr,
		names: Vec<(BoundExpr, i64)>,
		comments: Vec<(i64, i64, String)>,
	}

	fn int_of(expr: &BoundExpr) -> i64 {
		let BoundExpr::Literal(BoundLiteral::Integer(value)) = expr else {
			panic!("an integer literal: {expr:?}");
		};
		*value
	}

	fn lookup_of(lookup: Option<BoundExpr>) -> Lookup {
		let Some(BoundExpr::FunctionCall {
			name,
			args,
			distinct: false,
		}) = lookup
		else {
			panic!("the lookup is a call of the text function: {lookup:?}");
		};
		assert_eq!(name, CATALOG_TEXT);
		let BoundExpr::FunctionCall {
			name,
			args: named,
			..
		} = &args[0]
		else {
			panic!("the oid is the oid the table names: {:?}", args[0]);
		};
		assert_eq!(name, CATALOG_OID);
		Lookup {
			table: named[0].clone(),
			position: args[1].clone(),
			names: named[1..].chunks(2).map(|pair| (pair[0].clone(), int_of(&pair[1]))).collect(),
			comments: args[2..]
				.chunks(3)
				.map(|triple| {
					let BoundExpr::Literal(BoundLiteral::String(comment)) = &triple[2] else {
						panic!("a text: {:?}", triple[2]);
					};
					(int_of(&triple[0]), int_of(&triple[1]), comment.clone())
				})
				.collect(),
		}
	}

	/// The names that stand for the table of `oid`: the texts, then the numbers.
	fn names_of(lookup: &Lookup, oid: i64) -> Vec<&BoundExpr> {
		lookup.names.iter().filter(|(_, of)| *of == oid).map(|(name, _)| name).collect()
	}

	fn comment(table_oid: i64, table: &str, subid: i64, text: &str) -> ObjectComment {
		ObjectComment {
			table_oid,
			table: table.to_owned(),
			schema: "public".to_owned(),
			subid,
			text: text.to_owned(),
		}
	}

	#[test]
	fn the_comments_of_a_table_are_one_entry_in_whatever_order_they_come() {
		let tables = commented_tables(vec![
			comment(16386, "zed", 0, "the last table"),
			comment(16384, "note", 1, "the body text"),
			comment(16386, "zed", 2, "the second column"),
			comment(16384, "note", 0, "the table of notes"),
		]);
		let held: Vec<(&str, Vec<(i64, &str)>)> = tables
			.iter()
			.map(|table| {
				(
					table.table.as_str(),
					table.comments.iter().map(|(at, text)| (*at, text.as_str())).collect(),
				)
			})
			.collect();
		assert_eq!(
			held,
			[
				("note", vec![(0, "the table of notes"), (1, "the body text")]),
				("zed", vec![(0, "the last table"), (2, "the second column")]),
			]
		);
	}

	#[test]
	fn a_table_comment_is_found_by_each_spelling_of_the_name_and_by_the_oid() {
		let named = text("anything".to_owned());
		let found = lookup_of(bind("obj_description", std::slice::from_ref(&named), &catalog()));
		assert_eq!(found.table, named, "the argument is held as it was written");
		assert_eq!(found.position, integer(0), "the comment of the table is at position 0");
		assert_eq!(
			found.comments,
			[(16384, 0, "the table of notes".to_owned()), (16386, 0, "the last table".to_owned()),],
			"the comments of the tables that have one, in the order of their oids"
		);
		let names = names_of(&found, 16384);
		for spelling in ["note", "\"note\"", "public.note", "public.\"note\"", "16384"] {
			assert!(names.contains(&&text(spelling.to_owned())), "{spelling}: {names:?}");
		}
		assert!(names.contains(&&integer(16384)), "a number is the oid itself: {names:?}");
		// The third table of the listing has the third oid, whatever tables before it carry.
		assert!(names_of(&found, 16386).contains(&&integer(16386)));
		assert!(names_of(&found, 16385).is_empty(), "a table with no comment is not named");
	}

	#[test]
	fn a_catalog_other_than_pg_class_has_no_comment() {
		let kinds = BoundExpr::Param {
			index: 2,
			name: "$2".to_owned(),
		};
		let guarded =
			bind("obj_description", &[text("note".to_owned()), kinds.clone()], &catalog());
		let Some(BoundExpr::Case {
			operand: None,
			branches,
			else_expr: Some(else_expr),
		}) = guarded
		else {
			panic!("the lookup is guarded by the catalog: {guarded:?}");
		};
		assert_eq!(*else_expr, BoundExpr::Literal(BoundLiteral::Null));
		assert_eq!(branches.len(), 1);
		assert_eq!(branches[0].0, equal(kinds, text("pg_class".to_owned())));
		assert_eq!(lookup_of(Some(branches[0].1.clone())).comments.len(), 2);
	}

	#[test]
	fn the_database_the_catalog_names_qualifies_a_spelling() {
		let mut named = catalog();
		named.set_database(Some("app".to_owned()));
		let found = lookup_of(bind("obj_description", &[text("x".to_owned())], &named));
		assert!(
			names_of(&found, 16384).contains(&&text("app.public.note".to_owned())),
			"{:?}",
			found.names
		);
	}

	#[test]
	fn a_column_comment_is_selected_by_its_position_and_position_zero_is_the_table() {
		let number = BoundExpr::Param {
			index: 1,
			name: "$1".to_owned(),
		};
		let found = lookup_of(bind(
			"col_description",
			&[text("note".to_owned()), number.clone()],
			&catalog(),
		));
		assert_eq!(found.position, number, "the position is held as it was written");
		assert_eq!(
			found.comments,
			[
				(16384, 0, "the table of notes".to_owned()),
				(16384, 2, "the body text".to_owned()),
				(16386, 0, "the last table".to_owned()),
			]
		);
	}

	#[test]
	fn a_catalog_that_lists_no_comment_has_nothing_to_look_up() {
		let uncommented = MemoryCatalog::new().with_listed_tables(vec![
			TableSchema::new("plain", vec![ColumnInfo::new("id", 0)]).with_schema("public"),
		]);
		let named = text("plain".to_owned());
		for catalog in [&uncommented, &MemoryCatalog::new()] {
			assert_eq!(bind("obj_description", std::slice::from_ref(&named), catalog), None);
			assert_eq!(bind("col_description", &[named.clone(), integer(1)], catalog), None);
		}
	}

	/// The size of a lookup is the arguments it was given, once each, and the comments added.
	#[test]
	fn the_arguments_that_name_the_comment_are_held_once_however_many_tables_have_one() {
		let marker = |marker: &str| BoundExpr::Cast {
			expr: Box::new(text(marker.to_owned())),
			target_type: "regclass".to_owned(),
		};
		let (table, number) = (marker("the-table-argument"), marker("the-position-argument"));
		for commented in [1, 2, 20, 200] {
			let catalog = many_commented(commented);
			for lookup in [
				bind("obj_description", std::slice::from_ref(&table), &catalog),
				bind("obj_description", &[table.clone(), text("pg_class".to_owned())], &catalog),
				bind("col_description", &[table.clone(), number.clone()], &catalog),
			] {
				let lookup = lookup.expect("a lookup");
				let shown = format!("{lookup:?}");
				assert_eq!(shown.matches("the-table-argument").count(), 1, "{commented} tables");
				assert!(shown.matches("the-position-argument").count() <= 1, "{commented} tables");
			}
			let held =
				lookup_of(bind("col_description", &[table.clone(), number.clone()], &catalog));
			assert_eq!(held.comments.len(), 2 * commented, "a table and a column each");
			assert!(
				held.names.len() <= 16 * commented,
				"{} names for {commented} tables: the names of a table are a constant number",
				held.names.len()
			);
		}
	}

	#[test]
	fn a_call_that_has_the_shape_of_neither_function_is_not_a_lookup() {
		let named = text("note".to_owned());
		assert_eq!(bind("obj_description", &[], &catalog()), None);
		assert_eq!(
			bind("obj_description", &[named.clone(), named.clone(), named.clone()], &catalog()),
			None
		);
		assert_eq!(bind("col_description", std::slice::from_ref(&named), &catalog()), None);
		assert_eq!(bind("shobj_description", &[named.clone(), named], &catalog()), None);
	}
}
