//! `EXCLUDE` constraints, which the tables keep as unique indexes.
//!
//! An exclusion whose elements all use `=` refuses the rows that a `UNIQUE` constraint over the
//! same columns refuses: two rows conflict when every column is equal, and a `NULL` is equal to
//! nothing. It is therefore kept as the unique index of the same name, and a row of the metadata
//! table ([`super::metadata::Row::Exclusion`]) names the access method of the constraint and tells
//! the index from the unique indexes that no exclusion defines. The constraint is read back from
//! the unique indexes of a table that have such a row; an index without one is not a constraint.

use super::metadata::Row;

/// The access methods an exclusion may name, which the constraint's definition repeats.
pub const EXCLUSION_METHODS: [&str; 3] = ["gist", "btree", "hash"];

/// An exclusion constraint of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExclusionInfo {
	/// The constraint name, which is also the name of the index that enforces it.
	pub name: String,
	/// The access method the constraint names (`gist`, `btree` or `hash`).
	pub method: String,
	/// The constrained columns, in the order of the elements; each conflicts by `=`.
	pub columns: Vec<String>,
}

/// The oid of the access method of the index `index`, as `pg_am` lists it: the method an exclusion
/// names for the index that enforces it, and btree for any other index. `tables` are the tables
/// the index entries were read from.
pub(crate) fn index_access_method(
	tables: &[super::TableSchema],
	index: &super::relations::IndexEntry,
) -> i64 {
	let exclusion = usize::try_from(index.table_oid - super::relations::oid_of_table(0))
		.ok()
		.and_then(|at| tables.get(at))
		.and_then(|table| table.exclusions.iter().find(|e| e.name == index.name));
	match exclusion.map(|e| e.method.as_str()) {
		Some("gist") => 783,
		Some("hash") => 405,
		_ => 403,
	}
}

/// The exclusion the unique index `name` over `columns` enforces, given the row `row` of the
/// metadata table that describes the index, when it names an access method an exclusion may use.
pub fn exclusion_of_index(
	name: &str,
	columns: &[String],
	row: Option<&Row>,
) -> Option<ExclusionInfo> {
	let Some(Row::Exclusion {
		method,
	}) = row
	else {
		return None;
	};
	EXCLUSION_METHODS.contains(&method.as_str()).then(|| ExclusionInfo {
		name: name.to_owned(),
		method: method.clone(),
		columns: columns.to_vec(),
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	fn columns(names: &[&str]) -> Vec<String> {
		names.iter().map(|name| (*name).to_owned()).collect()
	}

	fn row(method: &str) -> Row {
		Row::Exclusion {
			method: method.to_owned(),
		}
	}

	#[test]
	fn a_row_and_an_access_method_make_an_exclusion() {
		let found = exclusion_of_index("XCL_1", &columns(&["a", "b"]), Some(&row("gist")));
		assert_eq!(
			found,
			Some(ExclusionInfo {
				name: "XCL_1".to_owned(),
				method: "gist".to_owned(),
				columns: columns(&["a", "b"]),
			})
		);
	}

	#[test]
	fn the_index_of_an_exclusion_has_the_access_method_the_constraint_names() {
		use crate::catalog::relations::user_indexes;
		use crate::catalog::{ColumnInfo, IndexInfo, TableSchema};

		let index = |name: &str, column: &str| IndexInfo {
			name: name.to_owned(),
			columns: columns(&[column]),
			unique: true,
			..Default::default()
		};
		let exclusion = |name: &str, method: &str, column: &str| ExclusionInfo {
			name: name.to_owned(),
			method: method.to_owned(),
			columns: columns(&[column]),
		};
		let tables = [TableSchema::new(
			"t",
			["id", "a", "b", "c", "d"]
				.iter()
				.enumerate()
				.map(|(at, name)| ColumnInfo::new(*name, at))
				.collect(),
		)
		.with_indexes(vec![
			index("x_gist", "a"),
			index("x_hash", "b"),
			index("x_btree", "c"),
			index("plain", "d"),
		])
		.with_exclusions(vec![
			exclusion("x_gist", "gist", "a"),
			exclusion("x_hash", "hash", "b"),
			exclusion("x_btree", "btree", "c"),
		])];
		let methods: Vec<(String, i64)> = user_indexes(&tables)
			.iter()
			.map(|entry| (entry.name.clone(), index_access_method(&tables, entry)))
			.collect();
		assert_eq!(
			methods,
			[
				("t_pkey".to_owned(), 403),
				("x_gist".to_owned(), 783),
				("x_hash".to_owned(), 405),
				("x_btree".to_owned(), 403),
				("plain".to_owned(), 403),
			]
		);
	}

	#[test]
	fn an_index_without_a_row_or_with_another_method_is_no_exclusion() {
		let check = Row::Check {
			definition: "CHECK (a > 0)".to_owned(),
		};
		assert_eq!(exclusion_of_index("i", &columns(&["a"]), None), None);
		assert_eq!(exclusion_of_index("i", &columns(&["a"]), Some(&check)), None);
		assert_eq!(exclusion_of_index("i", &columns(&["a"]), Some(&row("spgist"))), None);
		assert_eq!(exclusion_of_index("i", &columns(&["a"]), Some(&row(""))), None);
	}
}
