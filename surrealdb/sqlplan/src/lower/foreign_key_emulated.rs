//! SQL foreign keys that are not record links, which two table events enforce.
//!
//! A key over several columns, or to a column other than the `id` of its target, leaves its
//! columns holding the values a client writes, so nothing in the engine knows the columns are a
//! reference. The events defined here do ([`crate::catalog::foreign_keys`] describes how the
//! catalog reads them back):
//!
//! - the event of the table that holds the key looks the written values up in the target after
//!   every write that changes them, and fails the write as a foreign key violation when no row of
//!   the target holds them. A key with a `NULL` column is not checked (`MATCH SIMPLE`), and a write
//!   that leaves the columns as they were costs no lookup;
//! - the event of the target table carries out the `ON DELETE` action when a row goes, and the `ON
//!   UPDATE` action when a row's referenced values change: `RESTRICT` and `NO ACTION` fail the
//!   statement while a row refers to the old values, `CASCADE` deletes or rewrites the rows that
//!   do, and `SET NULL` sets their key columns to `NULL`.
//!
//! Both events look rows up by the key's columns, which an index serves: the target's unique key
//! the key references, and an index over the key's columns in the table that holds it
//! ([`lookup_index`]). The failure of an event rolls back the statement, and the transaction it
//! runs in with it.
//!
//! A column named `id` is the record id of its table, so it is read as the key of that record
//! (`record::id`) and looked up as the record the key names (`type::record`).

use surrealdb_expr::expr::event_kind::EventKind;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::index_kind::Index;
use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::statements::define::DefineKind;
use surrealdb_expr::expr::statements::{
	DefineEventStatement, DefineIndexStatement, DefineStatement, DeleteStatement, IfelseStatement,
	RemoveEventStatement, RemoveIndexStatement, RemoveStatement, SelectStatement, UpdateStatement,
};
use surrealdb_expr::expr::{
	AssignOperator, Cond, Data, Expr, Fields, Idiom, Kind, Limit, Literal, Output, Part,
};
use surrealdb_pgsql::ast::stmt::ReferentialAction as PgReferentialAction;
use surrealdb_strand::{Strand, TableName};

use super::foreign_key::{binary, call, param, unsupported};
use crate::catalog::foreign_keys::{KeyDescriptor, hidden_index_name, parent_event_name};
use crate::catalog::metadata::{self, Key, Row};
use crate::catalog::{ForeignKeyInfo, IndexInfo, ReferentialAction};
use crate::error::PlanError;

/// A foreign key of the table `table` that its events enforce.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EmulatedKey {
	/// The table that holds the key.
	pub(crate) table: String,
	/// The name of the constraint, which the messages of its violations give.
	pub(crate) name: String,
	/// The referencing columns.
	pub(crate) columns: Vec<String>,
	/// The referenced table.
	pub(crate) target: String,
	/// The referenced columns, one for each referencing column.
	pub(crate) target_columns: Vec<String>,
	/// What deleting a referenced row does to a row that refers to it.
	pub(crate) on_delete: ReferentialAction,
	/// What changing the referenced values of a row does to a row that refers to them.
	pub(crate) on_update: ReferentialAction,
	/// SQL column name stored in `id` on `table`, when not literally `"id"`.
	pub(crate) child_record_id: Option<String>,
	/// SQL column name stored in `id` on `target`, when not literally `"id"`.
	pub(crate) target_record_id: Option<String>,
	/// Record-link columns of `table` (`(column, linked_table)`).
	pub(crate) child_links: Vec<(String, String)>,
	/// Record-link columns of `target` (`(column, linked_table)`).
	pub(crate) target_links: Vec<(String, String)>,
	/// Whether the foreign key is declared `DEFERRABLE`.
	pub(crate) deferrable: bool,
	/// Whether the foreign key is declared `INITIALLY DEFERRED`.
	pub(crate) initially_deferred: bool,
	/// Whether the events skip enforcement when `$sql_foreign_key_checks = false` (MySQL
	/// `SET FOREIGN_KEY_CHECKS = 0`).
	pub(crate) respect_fk_checks: bool,
}

/// A foreign key as a statement declares it: the table it refers to is named as the engine names
/// it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KeyDecl<'a> {
	/// The name the statement gave the constraint.
	pub(crate) name: Option<&'a str>,
	/// The referencing columns.
	pub(crate) columns: &'a [String],
	/// The referenced table.
	pub(crate) target: &'a str,
	/// The referenced columns.
	pub(crate) target_columns: &'a [String],
	/// What deleting a referenced row does.
	pub(crate) on_delete: ReferentialAction,
	/// What changing referenced values does.
	pub(crate) on_update: ReferentialAction,
	/// Whether the foreign key is declared `DEFERRABLE`.
	pub(crate) deferrable: bool,
	/// Whether the foreign key is declared `INITIALLY DEFERRED`.
	pub(crate) initially_deferred: bool,
}

impl KeyDecl<'_> {
	/// The key of the table `table`, called `name` where the declaration gave no name.
	pub(crate) fn key(&self, table: &str, default_name: impl FnOnce() -> String) -> EmulatedKey {
		EmulatedKey {
			table: table.to_owned(),
			name: self.name.map_or_else(default_name, str::to_owned),
			columns: self.columns.to_vec(),
			target: self.target.to_owned(),
			target_columns: self.target_columns.to_vec(),
			on_delete: self.on_delete,
			on_update: self.on_update,
			child_record_id: None,
			target_record_id: None,
			child_links: Vec::new(),
			target_links: Vec::new(),
			deferrable: self.deferrable,
			initially_deferred: self.initially_deferred,
			respect_fk_checks: false,
		}
	}
}

/// The action `action` of a PostgreSQL statement.
pub(crate) fn action_of_pg(action: PgReferentialAction) -> ReferentialAction {
	match action {
		PgReferentialAction::NoAction => ReferentialAction::NoAction,
		PgReferentialAction::Restrict => ReferentialAction::Restrict,
		PgReferentialAction::Cascade => ReferentialAction::Cascade,
		PgReferentialAction::SetNull => ReferentialAction::SetNull,
		PgReferentialAction::SetDefault => ReferentialAction::SetDefault,
	}
}

fn string(text: &str) -> Expr {
	Expr::Literal(Literal::String(Strand::from(text)))
}

fn none() -> Expr {
	Expr::Literal(Literal::None)
}

fn integer(value: i64) -> Expr {
	Expr::Literal(Literal::Integer(value))
}

fn throw(text: &str) -> Expr {
	Expr::Throw(Box::new(string(text)))
}

/// The field `column` of the document that the parameter `$document` holds.
fn field_of(document: &str, column: &str) -> Expr {
	Expr::Idiom(Idiom(vec![Part::Start(param(document)), Part::Field(Strand::from(column))]))
}

/// Extract the scalar key when `expr` holds a record link, leaving scalar values and `NULL`/`NONE`
/// unchanged.
fn unwrap_link(expr: Expr) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			call("type::is_record", vec![expr.clone()]),
			call("record::id", vec![expr.clone()]),
		)],
		close: Some(expr),
	}))
}

/// The value the column `column` of `document` holds, normalized to its scalar key value.
fn value_of_col(document: &str, column: &str, is_record_id: bool, is_link: bool) -> Expr {
	if is_record_id {
		call("record::id", vec![field_of(document, "id")])
	} else if is_link {
		unwrap_link(field_of(document, column))
	} else {
		field_of(document, column)
	}
}

/// The condition that the column `column` of a row of `table` holds scalar key `value`.
fn holds_col(
	table: &str,
	column: &str,
	is_record_id: bool,
	link_target: Option<&str>,
	value: Expr,
) -> Expr {
	if is_record_id {
		binary(
			Expr::Idiom(Idiom::field("id")),
			BinaryOperator::Equal,
			call("type::record", vec![string(table), value]),
		)
	} else if let Some(link_tbl) = link_target {
		binary(
			Expr::Idiom(Idiom::field(column)),
			BinaryOperator::Equal,
			call("type::record", vec![string(link_tbl), value]),
		)
	} else {
		binary(Expr::Idiom(Idiom::field(column)), BinaryOperator::Equal, value)
	}
}

fn and(left: Expr, right: Expr) -> Expr {
	binary(left, BinaryOperator::And, right)
}

fn or(left: Expr, right: Expr) -> Expr {
	binary(left, BinaryOperator::Or, right)
}

/// `value` holds a value: it is neither `NONE` nor `NULL`.
fn present(value: Expr) -> Expr {
	and(
		binary(value.clone(), BinaryOperator::NotEqual, none()),
		binary(value, BinaryOperator::NotEqual, Expr::Literal(Literal::Null)),
	)
}

fn all(conditions: impl IntoIterator<Item = Expr>, join: fn(Expr, Expr) -> Expr) -> Option<Expr> {
	conditions.into_iter().reduce(join)
}

/// The rows of `table` that satisfy `cond`, as `SELECT VALUE id`, at most one.
fn first_row(table: &str, cond: Expr) -> Expr {
	Expr::Select(Box::new(SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: Expr::Idiom(Idiom::field("id")),
			alias: None,
		})),
		omit: Vec::new(),
		only: false,
		what: vec![Expr::Table(TableName::from(table))],
		with: None,
		cond: Some(Cond(cond)),
		split: None,
		group: None,
		order: None,
		limit: Some(Limit(integer(1))),
		start: None,
		fetch: None,
		version: none(),
		timeout: none(),
		explain: None,
		tempfiles: false,
		for_update: false,
	}))
}

fn rows_exist(table: &str, cond: Expr) -> Expr {
	binary(call("array::len", vec![first_row(table, cond)]), BinaryOperator::MoreThan, integer(0))
}

fn rows_missing(table: &str, cond: Expr) -> Expr {
	binary(call("array::len", vec![first_row(table, cond)]), BinaryOperator::Equal, integer(0))
}

fn if_then(cond: Expr, then: Expr) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(cond, then)],
		close: None,
	}))
}

/// The refusal of a write that names no row of the target, worded as PostgreSQL words it. The wire
/// layer maps it to `23503` and to `1452`.
fn missing_row_message(key: &EmulatedKey) -> String {
	format!(
		"insert or update on table \"{}\" violates foreign key constraint \"{}\"",
		key.table, key.name
	)
}

/// The refusal of a delete or update that would leave a row referring to the row it changes,
/// worded as PostgreSQL words it. The wire layer maps it to `23503` and to `1451`.
fn referenced_row_message(key: &EmulatedKey) -> String {
	format!(
		"update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
		key.target, key.name, key.table
	)
}

impl EmulatedKey {
	/// The key `info` lists for the table `table`.
	pub(crate) fn of_info(table: &str, info: &ForeignKeyInfo) -> Self {
		Self {
			table: table.to_owned(),
			name: info.constraint_name(table),
			columns: info.columns.clone(),
			target: info.target_table.clone(),
			target_columns: info.target_columns.clone(),
			on_delete: info.on_delete,
			on_update: info.on_update,
			child_record_id: None,
			target_record_id: None,
			child_links: Vec::new(),
			target_links: Vec::new(),
			deferrable: info.deferrable,
			initially_deferred: info.initially_deferred,
			respect_fk_checks: false,
		}
	}

	/// Bind record-id and record-link metadata from `own` and `target` so generated events
	/// normalize link columns and `record_id_column` primary keys transparently.
	pub(crate) fn bind_tables(&mut self, own: Option<&TableInfo>, target: Option<&TableInfo>) {
		if let Some(own) = own {
			self.child_record_id.clone_from(&own.record_id_column);
			self.child_links.clone_from(&own.links);
		}
		if let Some(target) = target {
			self.target_record_id.clone_from(&target.record_id_column);
			self.target_links.clone_from(&target.links);
		}
	}

	pub(crate) fn is_child_record_id(&self, column: &str) -> bool {
		!crate::catalog::is_detached_id(self.child_record_id.as_deref())
			&& column == self.child_record_id.as_deref().unwrap_or("id")
	}

	pub(crate) fn is_target_record_id(&self, column: &str) -> bool {
		!crate::catalog::is_detached_id(self.target_record_id.as_deref())
			&& column == self.target_record_id.as_deref().unwrap_or("id")
	}

	fn child_stored_field<'a>(&self, column: &'a str) -> &'a str {
		crate::catalog::stored_field_name(column, self.child_record_id.as_deref())
	}

	fn target_stored_field<'a>(&self, column: &'a str) -> &'a str {
		crate::catalog::stored_field_name(column, self.target_record_id.as_deref())
	}

	fn child_link_target(&self, column: &str) -> Option<&str> {
		self.child_links.iter().find(|(col, _)| col == column).map(|(_, tbl)| tbl.as_str())
	}

	fn target_link_target(&self, column: &str) -> Option<&str> {
		self.target_links.iter().find(|(col, _)| col == column).map(|(_, tbl)| tbl.as_str())
	}

	fn read_child_value(&self, document: &str, column: &str) -> Expr {
		value_of_col(
			document,
			self.child_stored_field(column),
			self.is_child_record_id(column),
			self.child_link_target(column).is_some(),
		)
	}

	fn read_target_value(&self, document: &str, column: &str) -> Expr {
		value_of_col(
			document,
			self.target_stored_field(column),
			self.is_target_record_id(column),
			self.target_link_target(column).is_some(),
		)
	}

	/// The statement that removes the event of the target table that carries out the key's
	/// actions, which the table that holds the key does not take with it when it is dropped.
	pub(crate) fn release_target(&self) -> Expr {
		Expr::Remove(Box::new(RemoveStatement::Event(RemoveEventStatement {
			name: Expr::Idiom(Idiom::field(parent_event_name(&self.table, &self.name))),
			table_name: Expr::Table(TableName::from(self.target.as_str())),
			if_exists: true,
		})))
	}

	/// Refuse a key whose violations could not be worded: the message of a violation puts the table
	/// and the constraint between double quotes, which a client reads them back from.
	pub(crate) fn check_encodable(&self) -> Result<(), PlanError> {
		if self.name.contains('"') || self.table.contains('"') {
			return Err(unsupported(format!(
				"foreign key {} of table {}: a name that holds a double quote cannot be worded in a violation",
				self.name, self.table
			)));
		}
		Ok(())
	}

	/// The condition that a row of the table that holds the key has the values `document` holds in
	/// the key's columns, which a row of the target holds in the referenced ones.
	fn child_matches(&self, document: &str) -> Expr {
		let conditions =
			self.columns.iter().zip(&self.target_columns).map(|(column, referenced)| {
				holds_col(
					&self.table,
					self.child_stored_field(column),
					self.is_child_record_id(column),
					self.child_link_target(column),
					self.read_target_value(document, referenced),
				)
			});
		all(conditions, and).unwrap_or_else(|| Expr::Literal(Literal::Bool(false)))
	}

	/// The condition that a row of the target has the values that `document`, a row of the table
	/// that holds the key, refers to.
	fn target_matches(&self, document: &str) -> Expr {
		let conditions =
			self.columns.iter().zip(&self.target_columns).map(|(column, referenced)| {
				holds_col(
					&self.target,
					self.target_stored_field(referenced),
					self.is_target_record_id(referenced),
					self.target_link_target(referenced),
					self.read_child_value(document, column),
				)
			});
		all(conditions, and).unwrap_or_else(|| Expr::Literal(Literal::Bool(false)))
	}

	fn columns_present(&self, document: &str) -> Expr {
		all(
			self.columns
				.iter()
				.map(|column| present(field_of(document, self.child_stored_field(column)))),
			and,
		)
		.unwrap_or_else(|| Expr::Literal(Literal::Bool(false)))
	}

	fn referenced_present(&self, document: &str) -> Expr {
		all(
			self.target_columns
				.iter()
				.map(|column| present(self.read_target_value(document, column))),
			and,
		)
		.unwrap_or_else(|| Expr::Literal(Literal::Bool(false)))
	}

	/// The event of the table that holds the key: it fails a write that names no row of the target.
	/// The row [`Self::row`] describes it.
	fn child_event(&self, if_not_exists: bool) -> Expr {
		let changed = all(
			self.columns.iter().map(|column| {
				let stored = self.child_stored_field(column);
				binary(
					field_of("before", stored),
					BinaryOperator::NotEqual,
					field_of("after", stored),
				)
			}),
			or,
		)
		.unwrap_or_else(|| Expr::Literal(Literal::Bool(true)));
		let mut when = and(
			binary(param("event"), BinaryOperator::NotEqual, string("DELETE")),
			or(binary(param("event"), BinaryOperator::Equal, string("CREATE")), changed),
		);
		if self.respect_fk_checks {
			when = and(call("sql::foreign_key_checks", Vec::new()), when);
		}
		let then = if self.deferrable {
			let child_cols = Expr::Literal(Literal::Array(
				self.columns.iter().map(|c| string(self.child_stored_field(c))).collect(),
			));
			let target_cols = Expr::Literal(Literal::Array(
				self.target_columns.iter().map(|c| string(self.target_stored_field(c))).collect(),
			));
			if_then(
				self.columns_present("after"),
				call(
					"sql::check_fk_tuple",
					vec![
						string(&self.name),
						Expr::Literal(Literal::Bool(self.initially_deferred)),
						field_of("after", "id"),
						child_cols,
						string(&self.target),
						target_cols,
						string(&missing_row_message(self)),
					],
				),
			)
		} else {
			let violated = and(
				self.columns_present("after"),
				rows_missing(&self.target, self.target_matches("after")),
			);
			if_then(violated, throw(&missing_row_message(self)))
		};
		event(&self.table, &self.name, when, then, if_not_exists)
	}

	/// The statement that writes the row that says the event of the key's table enforces the key.
	fn row(&self) -> Expr {
		let descriptor = KeyDescriptor {
			name: self.name.clone(),
			columns: self.columns.clone(),
			target: self.target.clone(),
			target_columns: self.target_columns.clone(),
			on_delete: self.on_delete,
			on_update: self.on_update,
			deferrable: self.deferrable,
			initially_deferred: self.initially_deferred,
		};
		metadata::put(&Key::event(&self.table, &self.name), &descriptor.row())
	}

	/// What `action` does to the rows of the key's table that refer to the values `old` holds in
	/// the referenced columns, once the referenced values are `new` (`None` where they are gone).
	fn act(&self, action: ReferentialAction, new: Option<&str>) -> Option<Expr> {
		let affected = || self.child_matches("before");
		let table = || vec![Expr::Table(TableName::from(self.table.as_str()))];
		match action {
			ReferentialAction::NoAction if self.deferrable => {
				let tables =
					Expr::Literal(Literal::Array(vec![string(&self.target), string(&self.table)]));
				let parent_vals = Expr::Literal(Literal::Array(
					self.target_columns
						.iter()
						.map(|c| self.read_target_value("before", c))
						.collect(),
				));
				let parent_cols = Expr::Literal(Literal::Array(
					self.target_columns
						.iter()
						.map(|c| string(self.target_stored_field(c)))
						.collect(),
				));
				let child_cols = Expr::Literal(Literal::Array(
					self.columns.iter().map(|c| string(self.child_stored_field(c))).collect(),
				));
				Some(call(
					"sql::check_fk_tuple_delete",
					vec![
						string(&self.name),
						Expr::Literal(Literal::Bool(self.initially_deferred)),
						tables,
						parent_vals,
						parent_cols,
						child_cols,
						string(&referenced_row_message(self)),
					],
				))
			}
			ReferentialAction::NoAction | ReferentialAction::Restrict => Some(if_then(
				rows_exist(&self.table, affected()),
				throw(&referenced_row_message(self)),
			)),
			ReferentialAction::Cascade => match new {
				None => Some(Expr::Delete(Box::new(DeleteStatement {
					what: table(),
					cond: Some(Cond(affected())),
					output: Some(Output::None),
					..Default::default()
				}))),
				Some(new) => {
					let assignments: Vec<_> = self
						.columns
						.iter()
						.zip(&self.target_columns)
						.filter(|(_, referenced)| !self.is_target_record_id(referenced))
						.map(|(column, referenced)| {
							let raw_val = self.read_target_value(new, referenced);
							let value = match self.child_link_target(column) {
								Some(link_tbl) => {
									call("type::record", vec![string(link_tbl), raw_val])
								}
								None => raw_val,
							};
							surrealdb_expr::expr::data::Assignment {
								place: Idiom::field(self.child_stored_field(column)),
								operator: AssignOperator::Assign,
								value,
							}
						})
						.collect();
					Some(Expr::Update(Box::new(UpdateStatement {
						what: table(),
						data: Some(Data::SetExpression(assignments)),
						cond: Some(Cond(affected())),
						output: Some(Output::None),
						..Default::default()
					})))
				}
			},
			ReferentialAction::SetNull => {
				let assignments = self
					.columns
					.iter()
					.map(|column| surrealdb_expr::expr::data::Assignment {
						place: Idiom::field(self.child_stored_field(column)),
						operator: AssignOperator::Assign,
						value: none(),
					})
					.collect();
				Some(Expr::Update(Box::new(UpdateStatement {
					what: table(),
					data: Some(Data::SetExpression(assignments)),
					cond: Some(Cond(affected())),
					output: Some(Output::None),
					..Default::default()
				})))
			}
			// A key with this action is refused when it is declared.
			ReferentialAction::SetDefault => None,
		}
	}

	/// The event of the target table: it carries out the actions of the key.
	fn parent_event(&self, if_not_exists: bool) -> Expr {
		let changed = all(
			self.target_columns.iter().filter(|column| !self.is_target_record_id(column)).map(
				|column| {
					let stored = self.target_stored_field(column);
					binary(
						field_of("before", stored),
						BinaryOperator::NotEqual,
						field_of("after", stored),
					)
				},
			),
			or,
		);
		let on_delete = self
			.act(self.on_delete, None)
			.map(|body| if_then(self.referenced_present("before"), body));
		let on_update = changed
			.zip(self.act(self.on_update, Some("after")))
			.map(|(changed, body)| if_then(and(self.referenced_present("before"), changed), body));
		let mut branches = Vec::new();
		if let Some(body) = on_delete {
			branches.push((binary(param("event"), BinaryOperator::Equal, string("DELETE")), body));
		}
		if let Some(body) = on_update {
			branches.push((binary(param("event"), BinaryOperator::Equal, string("UPDATE")), body));
		}
		let mut when = binary(param("event"), BinaryOperator::NotEqual, string("CREATE"));
		if self.respect_fk_checks {
			when = and(call("sql::foreign_key_checks", Vec::new()), when);
		}
		event(
			&self.target,
			&parent_event_name(&self.table, &self.name),
			when,
			if branches.is_empty() {
				none()
			} else {
				Expr::IfElse(Box::new(IfelseStatement {
					exprs: branches,
					close: None,
				}))
			},
			if_not_exists,
		)
	}

	/// The definitions that enforce the key: the event of its table, the row that says what the
	/// event is, and the event of its target. The target table must exist when they run.
	pub(crate) fn definitions(&self, if_not_exists: bool) -> Vec<Expr> {
		vec![self.child_event(if_not_exists), self.row(), self.parent_event(if_not_exists)]
	}

	/// A statement that fails as a foreign key violation when a row of the key's table refers to
	/// values no row of the target holds.
	pub(crate) fn orphan_guard(&self) -> Expr {
		// The target is searched for each row of the key's table, which the subquery reads as
		// `$parent`.
		let own_columns_present = all(
			self.columns
				.iter()
				.map(|column| present(Expr::Idiom(Idiom::field(self.child_stored_field(column))))),
			and,
		)
		.unwrap_or_else(|| Expr::Literal(Literal::Bool(false)));
		let orphan =
			and(own_columns_present, rows_missing(&self.target, self.target_matches("parent")));
		if_then(
			binary(
				call("array::len", vec![first_row(&self.table, orphan)]),
				BinaryOperator::MoreThan,
				integer(0),
			),
			throw(&missing_row_message(self)),
		)
	}

	/// The statements that remove what [`Self::definitions`] defines, and the index
	/// [`lookup_index`] hid.
	pub(crate) fn removal(&self, if_exists: bool) -> Vec<Expr> {
		let event = |table: &str, name: &str| {
			Expr::Remove(Box::new(RemoveStatement::Event(RemoveEventStatement {
				name: Expr::Idiom(Idiom::field(name)),
				table_name: Expr::Table(TableName::from(table)),
				if_exists,
			})))
		};
		vec![
			event(&self.table, &self.name),
			event(&self.target, &parent_event_name(&self.table, &self.name)),
			Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
				name: Expr::Idiom(Idiom::field(hidden_index_name(&self.name))),
				what: Expr::Table(TableName::from(self.table.as_str())),
				if_exists: true,
			}))),
		]
	}
}

fn event(table: &str, name: &str, when: Expr, then: Expr, if_not_exists: bool) -> Expr {
	Expr::Define(Box::new(DefineStatement::Event(DefineEventStatement {
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		name: Expr::Idiom(Idiom::field(name)),
		target_table: Expr::Table(TableName::from(table)),
		when,
		then: vec![then],
		comment: none(),
		event_kind: EventKind::Sync,
	})))
}

/// Whether one of `indexes` has `columns` as its leading columns, in order: a lookup by those
/// columns is an index lookup.
pub(crate) fn serves(indexes: &[IndexInfo], columns: &[String]) -> bool {
	indexes.iter().any(|index| index.columns.starts_with(columns))
}

/// The definition of the index over `key`'s columns that makes the lookups of the target's event
/// index lookups, and for an index hidden from the dialect's listings the row that says so; nothing
/// when one of `indexes` serves them. `listed` is the name of the index where the SQL dialect lists
/// it (MySQL names it after the constraint); without it the index is hidden.
pub(crate) fn lookup_index(
	key: &EmulatedKey,
	indexes: &[IndexInfo],
	listed: Option<&str>,
	if_not_exists: bool,
) -> Vec<Expr> {
	if serves(indexes, &key.columns) {
		return Vec::new();
	}
	let name = match listed {
		Some(name) if indexes.iter().all(|index| index.name != name) => name.to_owned(),
		Some(_) => return Vec::new(),
		None => hidden_index_name(&key.name),
	};
	let definition = Expr::Define(Box::new(DefineStatement::Index(DefineIndexStatement {
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		name: Expr::Idiom(Idiom::field(name.as_str())),
		what: Expr::Table(TableName::from(key.table.as_str())),
		cols: key
			.columns
			.iter()
			.map(|column| {
				Expr::Idiom(Idiom(vec![Part::Field(Strand::from(key.child_stored_field(column)))]))
			})
			.collect(),
		index: Index::Idx,
		comment: none(),
		concurrently: false,
		..Default::default()
	})));
	let mut statements = vec![definition];
	if listed.is_none() {
		statements.push(metadata::put(&Key::index(&key.table, &name), &Row::HiddenIndex));
	}
	statements
}

/// The SQL dialect whose rules a key is judged by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dialect {
	PostgreSql,
	MySql,
}

/// The kind of values a column holds, as far as it decides whether two columns can be compared by
/// a key: a key over columns of different families cannot be implemented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Family {
	Integer,
	Number,
	Text,
	Uuid,
	Bool,
	Bytes,
	Time,
}

/// The family of the values `kind` admits, ignoring the absence a nullable column also admits.
/// `None` for a kind that no family describes, which no rule is judged on.
pub(crate) fn family_of(kind: &Kind) -> Option<Family> {
	if matches!(
		kind,
		Kind::Int | Kind::I8 | Kind::U8 | Kind::I16 | Kind::U16 | Kind::I32 | Kind::U32 | Kind::U64
	) {
		Some(Family::Integer)
	} else if matches!(
		kind,
		Kind::Float | Kind::F16 | Kind::F32 | Kind::Decimal | Kind::BigDecimal | Kind::Number
	) {
		Some(Family::Number)
	} else if matches!(kind, Kind::String) {
		Some(Family::Text)
	} else if matches!(kind, Kind::Uuid) {
		Some(Family::Uuid)
	} else if matches!(kind, Kind::Bool) {
		Some(Family::Bool)
	} else if matches!(kind, Kind::Bytes) {
		Some(Family::Bytes)
	} else if matches!(kind, Kind::Datetime | Kind::Date | Kind::Time | Kind::Timestamp) {
		Some(Family::Time)
	} else if let Kind::Either(kinds) = kind {
		let mut present = kinds.iter().filter(|kind| !matches!(kind, Kind::None | Kind::Null));
		let only = present.next()?;
		if present.next().is_some() {
			None
		} else {
			family_of(only)
		}
	} else {
		None
	}
}

/// What a lowering knows of a table a key refers to or is held by: its columns, the family of the
/// values of those it knows, its record-link columns (`(column, linked_table)`), its
/// `record_id_column` when its record `id` backs a differently named SQL primary key, and its
/// indexes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct TableInfo {
	pub(crate) columns: Vec<String>,
	pub(crate) families: Vec<(String, Family)>,
	/// Record-link columns of the table as `(column_name, linked_table_name)`.
	pub(crate) links: Vec<(String, String)>,
	/// SQL column name backed directly by SurrealDB record `id`, when not literally `"id"`.
	pub(crate) record_id_column: Option<String>,
	pub(crate) indexes: Vec<IndexInfo>,
}

impl TableInfo {
	/// What the catalog lists of the table `table`, or `None` where it does not list it or lists
	/// no table at all: a lowering over such a catalog cannot judge the key against the table.
	pub(crate) fn listed(catalog: &dyn crate::catalog::BinderCatalog, table: &str) -> Option<Self> {
		// The families of the columns come from how the schema declares them. A catalog that only
		// records what a lowering asks of it reads the declarations of the tables it was asked
		// about, for a lowering that defers its judgement to the schema.
		catalog.defers_schema_checks();
		let _ = catalog.column_shape(None, table, "id");
		let tables = catalog.constraint_tables();
		if tables.is_empty() && !catalog.lists_every_table() {
			return None;
		}
		let listed = tables.into_iter().find(|listed| listed.name == table)?;
		let record_id_column =
			listed.record_id_column.clone().or_else(|| catalog.record_id_column(None, table));
		let mut columns: Vec<String> = listed.columns.iter().map(|c| c.name.clone()).collect();
		let id_col = record_id_column.as_deref().unwrap_or("id");
		if !columns.iter().any(|column| column == id_col) {
			columns.push(id_col.to_owned());
		}
		let families = columns
			.iter()
			.filter_map(|column| {
				let kind = catalog
					.column_shape(None, table, column)
					.or_else(|| {
						(column == id_col)
							.then(|| catalog.column_shape(None, table, "id"))
							.flatten()
					})?
					.kind?;
				let base = if let Some(target_tbl) = crate::catalog::link_target(&kind) {
					catalog
						.column_shape(None, target_tbl, "id")
						.and_then(|s| s.kind)
						.unwrap_or(kind)
				} else {
					kind
				};
				Some((column.clone(), family_of(&base)?))
			})
			.collect();
		let links = columns
			.iter()
			.filter_map(|column| {
				let target_tbl = catalog
					.column_shape(None, table, column)
					.and_then(|shape| shape.kind)
					.and_then(|kind| crate::catalog::link_target(&kind).map(str::to_owned))?;
				Some((column.clone(), target_tbl))
			})
			.collect();
		Some(Self {
			columns,
			families,
			links,
			record_id_column,
			indexes: listed.indexes,
		})
	}

	fn has_column(&self, column: &str) -> bool {
		self.columns.iter().any(|held| held == column)
	}

	fn family(&self, column: &str) -> Option<Family> {
		self.families.iter().find(|(held, _)| held == column).map(|(_, family)| *family)
	}
}

/// The refusal of a key `name` whose column `column` and referenced column `referenced` hold
/// values that cannot be compared.
fn incompatible_columns(dialect: Dialect, name: &str, column: &str, referenced: &str) -> PlanError {
	match dialect {
		Dialect::PostgreSql => PlanError::WrongObjectType(format!(
			"foreign key constraint \"{name}\" cannot be implemented"
		)),
		Dialect::MySql => PlanError::WrongObjectType(format!(
			"Referencing column '{column}' and referenced column '{referenced}' in foreign key \
			 constraint '{name}' are incompatible."
		)),
	}
}

/// What a statement does to a column of a table that foreign keys hold or refer to.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ColumnChange {
	/// The column is dropped.
	Drop,
	/// The column is declared again with values of the family given, which is `None` where it
	/// is unknown.
	Retype(Option<Family>),
}

/// Judge the change `change` of the column `column` of the table `table` against the foreign keys
/// that events enforce, and give the statements it needs besides its own.
///
/// A column of a key that its table holds is dropped by PostgreSQL with the key, which is what
/// this returns; MySQL refuses it (`1828`). A column a key refers to is refused (`1829`, `2BP01`).
/// A column declared again with values that cannot be compared with those of the column on the
/// other side of a key is refused as a key whose columns are not comparable is.
pub(crate) fn lower_column_change(
	catalog: &dyn crate::catalog::BinderCatalog,
	dialect: Dialect,
	table: &str,
	column: &str,
	change: ColumnChange,
) -> Result<Vec<Expr>, PlanError> {
	let mut released = Vec::new();
	// The family the column holds now. It is read before anything decides whether a key is
	// involved, so that a catalog that records what a lowering asks of it notes the table.
	let current = match change {
		ColumnChange::Retype(_) => {
			TableInfo::listed(catalog, table).and_then(|info| info.family(column))
		}
		ColumnChange::Drop => None,
	};
	if let Some(keys) = catalog.foreign_keys(None, table) {
		for key in keys.iter().filter(|key| key.is_emulated() && key.holds_column(column)) {
			let name = key.constraint_name(table);
			match (change, dialect) {
				(ColumnChange::Drop, Dialect::MySql) => {
					return Err(PlanError::WrongObjectType(format!(
						"Cannot drop column '{column}': needed in a foreign key constraint '{name}'"
					)));
				}
				(ColumnChange::Drop, Dialect::PostgreSql) => {
					released.extend(super::foreign_key::drop_key(table, key));
				}
				(ColumnChange::Retype(new), _) => {
					let position = key.columns.iter().position(|held| held == column);
					let referenced = position.and_then(|at| key.target_columns.get(at));
					if let (true, Some(referenced)) = (changes_family(current, new), referenced) {
						return Err(incompatible_columns(dialect, &name, column, referenced));
					}
				}
			}
		}
	}
	for held in catalog.constraint_tables() {
		for key in held.foreign_keys.iter().filter(|key| {
			key.is_emulated()
				&& key.target_table == table
				&& key.target_columns.iter().any(|referenced| referenced == column)
		}) {
			let name = key.constraint_name(&held.name);
			match change {
				ColumnChange::Drop => {
					return Err(PlanError::WrongObjectType(match dialect {
						Dialect::MySql => format!(
							"Cannot drop column '{column}': needed in a foreign key constraint \
							 '{name}' of table '{}'",
							held.name
						),
						Dialect::PostgreSql => format!(
							"cannot drop column {column} of table {table} because other objects \
							 depend on it"
						),
					}));
				}
				ColumnChange::Retype(new) => {
					let position = key.target_columns.iter().position(|held| held == column);
					let own_column = position.and_then(|at| key.columns.get(at));
					if let (true, Some(own)) = (changes_family(current, new), own_column) {
						return Err(incompatible_columns(dialect, &name, own, column));
					}
				}
			}
		}
	}
	Ok(released)
}

/// Whether declaring a column that holds values of the family `current` again with those of the
/// family `new` changes the family, when both are known. A key joins columns of one family, so a
/// column of a key cannot take another.
fn changes_family(current: Option<Family>, new: Option<Family>) -> bool {
	matches!((current, new), (Some(current), Some(new)) if current != new)
}

/// Refuse the removal of the index `index` of the table `table`, which a foreign key that events
/// enforce needs: the unique key of its target that is the only one over the referenced columns,
/// and, in MySQL, the index named after a key that holds it. `constraint` names the constraint
/// that owns the index in PostgreSQL.
pub(crate) fn check_index_kept(
	catalog: &dyn crate::catalog::BinderCatalog,
	dialect: Dialect,
	table: &str,
	index: &str,
	constraint: Option<&str>,
) -> Result<(), PlanError> {
	let tables = catalog.constraint_tables();
	let Some(listed) = tables.iter().find(|listed| listed.name == table) else {
		return Ok(());
	};
	let Some(dropped) = listed.indexes.iter().find(|held| held.name == index) else {
		return Ok(());
	};
	let refuse = || match dialect {
		Dialect::MySql => PlanError::WrongObjectType(format!(
			"Cannot drop index '{index}': needed in a foreign key constraint"
		)),
		Dialect::PostgreSql => PlanError::WrongObjectType(format!(
			"cannot drop constraint {} on table {table} because other objects depend on it",
			constraint.unwrap_or(index)
		)),
	};
	if dialect == Dialect::MySql
		&& listed
			.foreign_keys
			.iter()
			.any(|key| key.is_emulated() && key.constraint_name(table) == index)
	{
		return Err(refuse());
	}
	let same = |columns: &[String], referenced: &[String]| match dialect {
		Dialect::MySql => columns == referenced,
		Dialect::PostgreSql => {
			columns.len() == referenced.len() && referenced.iter().all(|c| columns.contains(c))
		}
	};
	if !dropped.unique {
		return Ok(());
	}
	let needed = tables.iter().flat_map(|held| &held.foreign_keys).any(|key| {
		key.is_emulated()
			&& key.target_table == table
			&& same(&dropped.columns, &key.target_columns)
			&& !listed.indexes.iter().any(|other| {
				other.unique
					&& other.name != dropped.name
					&& same(&other.columns, &key.target_columns)
			})
	});
	if needed {
		return Err(refuse());
	}
	Ok(())
}

/// Refuse the key `key` as its dialect refuses it: a referenced column the target lacks, a
/// number of referenced columns that is not the number of referencing ones, referenced columns no
/// unique key of the target covers, columns whose values cannot be compared, and an action the
/// emulation does not carry out. `own` and `target` are `None` where nothing is known of the table
/// that holds the key and of its target, and then no rule about them is judged.
pub(crate) fn check_key(
	dialect: Dialect,
	key: &EmulatedKey,
	own: Option<&TableInfo>,
	target: Option<&TableInfo>,
) -> Result<(), PlanError> {
	key.check_encodable()?;
	if key.columns.len() != key.target_columns.len() {
		return Err(match dialect {
			Dialect::PostgreSql => PlanError::WrongObjectType(
				"number of referencing and referenced columns for foreign key disagree".to_owned(),
			),
			Dialect::MySql => PlanError::WrongObjectType(format!(
				"Incorrect foreign key definition for '{}': Key reference and table reference \
				 don't match",
				key.name
			)),
		});
	}
	if dialect == Dialect::PostgreSql
		&& key
			.target_columns
			.iter()
			.enumerate()
			.any(|(at, column)| key.target_columns[..at].contains(column))
	{
		return Err(PlanError::WrongObjectType(
			crate::error::DUPLICATE_REFERENCED_COLUMNS.to_owned(),
		));
	}
	for action in [key.on_delete, key.on_update] {
		if action == ReferentialAction::SetDefault {
			return Err(unsupported(
				"ON DELETE SET DEFAULT and ON UPDATE SET DEFAULT over a foreign key over several \
				 columns or to a column other than the id",
			));
		}
	}
	if let Some(column) = key.columns.iter().find(|column| column.as_str() == "id") {
		return Err(unsupported(format!(
			"a foreign key on the id column \"{column}\" of \"{}\" that is not a reference to the \
			 id of its target",
			key.table
		)));
	}
	let Some(target) = target else {
		return Ok(());
	};
	if let Some(missing) = key.target_columns.iter().find(|column| !target.has_column(column)) {
		return Err(match dialect {
			Dialect::PostgreSql => PlanError::UndefinedColumn(missing.clone()),
			Dialect::MySql => PlanError::WrongObjectType(format!(
				"Failed to add the foreign key constraint. Missing column '{missing}' for \
				 constraint '{}' in the referenced table '{}'",
				key.name, key.target
			)),
		});
	}
	// MySQL judges the types of the columns before it looks for the unique key, and PostgreSQL
	// after.
	let incomparable = || {
		let own = own?;
		key.columns.iter().zip(&key.target_columns).find_map(|(column, referenced)| {
			let held = own.family(column)?;
			(target.family(referenced)? != held).then(|| (column.clone(), referenced.clone()))
		})
	};
	let incompatible = |(column, referenced): (String, String)| {
		incompatible_columns(dialect, &key.name, &column, &referenced)
	};
	if dialect == Dialect::MySql
		&& let Some(columns) = incomparable()
	{
		return Err(incompatible(columns));
	}
	let covered = key.target_columns == [target.record_id_column.as_deref().unwrap_or("id")]
		|| target.indexes.iter().filter(|index| index.unique).any(|index| match dialect {
			Dialect::MySql => index.columns == key.target_columns,
			Dialect::PostgreSql => {
				index.columns.len() == key.target_columns.len()
					&& key.target_columns.iter().all(|column| index.columns.contains(column))
			}
		});
	if !covered {
		return Err(match dialect {
			Dialect::PostgreSql => PlanError::WrongObjectType(format!(
				"there is no unique constraint matching given keys for referenced table \"{}\"",
				key.target
			)),
			Dialect::MySql => PlanError::WrongObjectType(format!(
				"Failed to add the foreign key constraint. Missing unique key for constraint '{}' \
				 in the referenced table '{}'",
				key.name, key.target
			)),
		});
	}
	if let Some(columns) = incomparable()
		&& dialect == Dialect::PostgreSql
	{
		return Err(incompatible(columns));
	}
	Ok(())
}
