//! The foreign keys that are not record links, as the table events that enforce them.
//!
//! A key over several columns, or to a column other than the `id` of its target, leaves its
//! columns holding the values they are written with, so no `REFERENCE` can enforce it. Two events
//! do:
//!
//! - the event of the table that holds the key, named after the constraint, refuses a write that
//!   names no row of the target. The row of the metadata table that describes it
//!   ([`Row::ForeignKey`]) is where the catalog reads the key from, so only an event the SQL front
//!   end defined for a key is read as one;
//! - the event of the target table, named by [`parent_event_name`], carries out the `ON DELETE` and
//!   `ON UPDATE` actions. Nothing reads it: it is found again by its name, to remove it.
//!
//! The index that makes the lookup of the first event an index lookup, when no index of the table
//! serves it, is described by a [`Row::HiddenIndex`] when the SQL dialect lists no such index, and
//! is not listed. It is named by [`hidden_index_name`].

use super::metadata::Row;
use super::{ForeignKeyInfo, ReferentialAction};

/// A foreign key, as the row of the event of its own table holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyDescriptor {
	/// The name of the constraint.
	pub name: String,
	/// The referencing columns, in order.
	pub columns: Vec<String>,
	/// The referenced table.
	pub target: String,
	/// The referenced columns, in order.
	pub target_columns: Vec<String>,
	/// The action of a delete of the referenced row.
	pub on_delete: ReferentialAction,
	/// The action of a change of the referenced key.
	pub on_update: ReferentialAction,
	/// Whether the foreign key is declared `DEFERRABLE`.
	pub deferrable: bool,
	/// Whether the foreign key is declared `INITIALLY DEFERRED`.
	pub initially_deferred: bool,
}

impl KeyDescriptor {
	/// The row of the event of the table that holds the key, which is named after the constraint.
	pub fn row(&self) -> Row {
		Row::ForeignKey {
			columns: self.columns.clone(),
			target: self.target.clone(),
			target_columns: self.target_columns.clone(),
			on_delete: self.on_delete,
			on_update: self.on_update,
			deferrable: self.deferrable,
			initially_deferred: self.initially_deferred,
		}
	}

	/// The key the row `row` of the event `name` holds, when it is the row of a key.
	pub fn of_row(name: &str, row: &Row) -> Option<Self> {
		let Row::ForeignKey {
			columns,
			target,
			target_columns,
			on_delete,
			on_update,
			deferrable,
			initially_deferred,
		} = row
		else {
			return None;
		};
		Some(Self {
			name: name.to_owned(),
			columns: columns.clone(),
			target: target.clone(),
			target_columns: target_columns.clone(),
			on_delete: *on_delete,
			on_update: *on_update,
			deferrable: *deferrable,
			initially_deferred: *initially_deferred,
		})
	}

	/// The key as the catalog lists it, of a key of the table `table`. The name is the one the
	/// statement gave, unless it is the default name, which the listing derives.
	pub fn info(&self, table: &str) -> ForeignKeyInfo {
		let mut info = ForeignKeyInfo {
			name: None,
			column: self.columns.first().cloned().unwrap_or_default(),
			columns: self.columns.clone(),
			target_table: self.target.clone(),
			target_columns: self.target_columns.clone(),
			on_delete: self.on_delete,
			on_update: self.on_update,
			deferrable: self.deferrable,
			initially_deferred: self.initially_deferred,
		};
		if info.constraint_name(table) != self.name {
			info.name = Some(self.name.clone());
		}
		info
	}
}

/// The key that the event `name` of the table `table` enforces, when `row` is the row of the event
/// and describes a key.
pub fn key_of_event(table: &str, name: &str, row: Option<&Row>) -> Option<ForeignKeyInfo> {
	Some(KeyDescriptor::of_row(name, row?)?.info(table))
}

/// The name of the event of the target table that carries out the actions of the key `name` of
/// the table `table`. The length of the table name keeps two keys from sharing a name.
pub fn parent_event_name(table: &str, name: &str) -> String {
	format!("fk_ref:{}:{table}:{name}", table.chars().count())
}

/// The name of the index that serves the lookups of the key `name` where no index of the table
/// does and the SQL dialect lists none.
pub fn hidden_index_name(name: &str) -> String {
	format!("{HIDDEN_INDEX_PREFIX}{name}")
}

/// What the name of every index that [`hidden_index_name`] names starts with: the indexes whose
/// rows may be a [`Row::HiddenIndex`].
pub const HIDDEN_INDEX_PREFIX: &str = "fk_idx:";

#[cfg(test)]
mod tests {
	use super::*;

	fn descriptor() -> KeyDescriptor {
		KeyDescriptor {
			name: "FK_post_tag".to_owned(),
			columns: vec!["tagOtherId".to_owned(), "tagPostId".to_owned()],
			target: "post".to_owned(),
			target_columns: vec!["otherId".to_owned(), "postId".to_owned()],
			on_delete: ReferentialAction::Cascade,
			on_update: ReferentialAction::Restrict,
			deferrable: false,
			initially_deferred: false,
		}
	}

	#[test]
	fn a_key_is_read_back_from_the_row_it_was_written_as() {
		let key = descriptor();
		assert_eq!(KeyDescriptor::of_row(&key.name, &key.row()), Some(key));
	}

	#[test]
	fn a_row_that_is_not_a_key_describes_none() {
		assert_eq!(KeyDescriptor::of_row("c", &Row::HiddenIndex), None);
		assert_eq!(
			KeyDescriptor::of_row(
				"c",
				&Row::Check {
					definition: "CHECK (a)".to_owned()
				}
			),
			None
		);
		assert_eq!(key_of_event("t", "c", None), None);
	}

	#[test]
	fn a_listed_key_names_its_constraint_only_when_the_name_is_not_the_default() {
		let mut key = descriptor();
		assert_eq!(key.info("post_tag").name.as_deref(), Some("FK_post_tag"));
		key.name = "post_tag_tagOtherId_tagPostId_fkey".to_owned();
		let info = key.info("post_tag");
		assert_eq!(info.name, None);
		assert_eq!(info.constraint_name("post_tag"), key.name);
		assert!(info.is_emulated());
		assert_eq!(info.referenced_columns(), ["otherId", "postId"]);
	}

	#[test]
	fn the_event_of_a_target_is_named_after_the_table_and_the_name_of_its_key() {
		assert_ne!(parent_event_name("a:b", "c"), parent_event_name("a", "b:c"));
	}

	#[test]
	fn a_hidden_index_is_named_after_its_key() {
		assert!(hidden_index_name("FK_a").starts_with(HIDDEN_INDEX_PREFIX));
		assert_eq!(hidden_index_name("FK_a"), "fk_idx:FK_a");
	}
}
