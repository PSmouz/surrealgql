//! A PostgreSQL materialized view, as the ordinary table and the stored function that stand for it.
//!
//! The table holds the rows of the view's query as of the last fill, and no later write to the
//! tables the query reads reaches it. The stored function [`refresh_function_name`] empties the
//! table and fills it again from the query, in one transaction: it runs when the view is created
//! and on every `REFRESH MATERIALIZED VIEW`, so the query is written once, in the one place that
//! reads it.
//!
//! The row of the metadata table that describes the table ([`Row::MaterializedView`]) is what
//! tells the view from a table: it names the tables the query reads and the columns of them it
//! reads, so that neither a table nor a column the query reads can be removed behind its back, and
//! the columns the query selects in the order it selects them. The comment of the table is the
//! comment a session gave it.

use super::ViewReads;
use super::metadata::Row;

/// What the row of a materialized view's table says of its query: the tables it reads, the columns
/// of those tables it reads, which keep a column a view depends on from being dropped from under
/// it, and the columns it selects in the order it selects them, which a table's fields do not
/// keep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewInfo {
	/// The tables the query reads.
	pub sources: Vec<String>,
	/// What the query reads of them.
	pub reads: ViewReads,
	/// The names of the columns the query selects, in the order of its select list; empty when the
	/// query selects `*`, whose columns the query does not name.
	pub columns: Vec<String>,
	/// Optional SQL `SELECT` text of a materialized view lowered via the general query path.
	pub sql: Option<String>,
}

impl MaterializedViewInfo {
	/// The row of the table of a materialized view with this query.
	pub fn row(&self) -> Row {
		Row::MaterializedView {
			sources: self.sources.clone(),
			reads: self.reads.columns.clone(),
			complete: self.reads.complete,
			columns: self.columns.clone(),
			sql: self.sql.clone(),
		}
	}

	/// The query `row` describes, when it is the row of a materialized view.
	pub fn of_row(row: &Row) -> Option<Self> {
		let Row::MaterializedView {
			sources,
			reads,
			complete,
			columns,
			sql,
		} = row
		else {
			return None;
		};
		Some(Self {
			sources: sources.clone(),
			reads: ViewReads {
				columns: reads.clone(),
				complete: *complete,
			},
			columns: columns.clone(),
			sql: sql.clone(),
		})
	}
}

/// The name of the stored function that empties and fills the table `table` of a materialized
/// view, without its `fn::` prefix. The table name follows a fixed prefix unchanged, so no two
/// tables share a function.
pub fn refresh_function_name(table: &str) -> String {
	format!("pg_matview::{table}")
}

#[cfg(test)]
mod tests {
	use super::*;

	fn info(sources: &[&str], columns: &[&str], complete: bool) -> MaterializedViewInfo {
		MaterializedViewInfo {
			sources: sources.iter().map(|source| (*source).to_owned()).collect(),
			reads: ViewReads {
				columns: columns.iter().map(|column| (*column).to_owned()).collect(),
				complete,
			},
			columns: columns.iter().rev().map(|column| (*column).to_owned()).collect(),
			sql: None,
		}
	}

	#[test]
	fn the_row_names_the_tables_and_the_columns_the_query_reads() {
		for info in [
			info(&["a", "b c"], &["x", "y z"], true),
			info(&["a"], &[], false),
			info(&[], &[], true),
		] {
			assert_eq!(MaterializedViewInfo::of_row(&info.row()), Some(info));
		}
	}

	#[test]
	fn a_row_of_another_object_is_no_materialized_view() {
		assert_eq!(MaterializedViewInfo::of_row(&Row::HiddenIndex), None);
	}

	#[test]
	fn a_function_is_named_for_its_table_alone() {
		assert_eq!(refresh_function_name("mv"), "pg_matview::mv");
		assert_ne!(refresh_function_name("a::b"), refresh_function_name("a"));
	}
}
