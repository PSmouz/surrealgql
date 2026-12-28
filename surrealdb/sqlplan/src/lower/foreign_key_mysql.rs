//! MySQL foreign keys, which make their column a record link as [`super::foreign_key`] describes.
//!
//! Only a table-level `FOREIGN KEY` declares a key: MySQL reads a column's own `REFERENCES` clause
//! and keeps nothing of it, and so does the parser. A key that is the reference of one column to
//! the `id` of another table is a record link. A key over several columns, or to another column,
//! leaves its columns holding values and two events enforce it ([`super::foreign_key_emulated`]);
//! it must refer to the columns of a unique key of the target, in the order the key lists them
//! (`6125`).
//!
//! The engine keeps no name for a foreign key as such. The name of a key is kept in the message
//! of its violations, which the existence `ASSERT` throws and the catalog reads back
//! ([`crate::foreign_key_constraint_name`]). A statement that names the constraint gives the key
//! that name. One that does not gets the name MySQL generates, `{table}_ibfk_{n}`: `CREATE TABLE`
//! numbers its unnamed keys from 1 in the order it declares them, and `ALTER TABLE ADD` takes one
//! past the highest `{table}_ibfk_{n}` the table has. A name that a statement gave never takes a
//! number. `DROP FOREIGN KEY` finds a key by the name the catalog lists, and a name that is not
//! one is `1091`. The index name of `FOREIGN KEY index_name (...)` is not a name of the
//! constraint, as in MySQL.
//!
//! A record link refers to the `id` of a record, which never changes: an update of it is refused
//! (`1105`). No `ON UPDATE` action can therefore run, so every one is accepted and none is kept;
//! the catalog reports `NO ACTION` as the update rule of every record link. A key that events
//! enforce takes every action but `SET DEFAULT`, on delete and on update.

use std::collections::HashMap;

use surrealdb_expr::expr::Expr;
use surrealdb_mysql::ast::stmt::{
	CreateTableStmt as MyCreateTableStmt, IndexKind as MyIndexKind,
	QualifiedName as MyQualifiedName, TableConstraint as MyTableConstraint,
};
use surrealdb_pgsql::ast::stmt::{ConstraintTiming, ReferentialAction};

use super::foreign_key::{
	atomically, check_listed_target, check_target_exists, drop_key,
	lower_add_link_foreign_key_mysql, unsupported,
};
use super::foreign_key_emulated::{
	Dialect, EmulatedKey, KeyDecl, TableInfo, action_of_pg, check_key, family_of, lookup_index,
};
use crate::catalog::{BinderCatalog, ForeignKeyInfo, IndexInfo};
use crate::error::PlanError;

/// The action of the `clause` (`ON DELETE` or `ON UPDATE`) a MySQL statement names, `NO ACTION`
/// where it names none.
fn referential_action(clause: &str, action: Option<&str>) -> Result<ReferentialAction, PlanError> {
	match action {
		None => Ok(ReferentialAction::NoAction),
		Some(action) if action.eq_ignore_ascii_case("NO ACTION") => Ok(ReferentialAction::NoAction),
		Some(action) if action.eq_ignore_ascii_case("RESTRICT") => Ok(ReferentialAction::Restrict),
		Some(action) if action.eq_ignore_ascii_case("CASCADE") => Ok(ReferentialAction::Cascade),
		Some(action) if action.eq_ignore_ascii_case("SET NULL") => Ok(ReferentialAction::SetNull),
		Some(action) if action.eq_ignore_ascii_case("SET DEFAULT") => {
			Ok(ReferentialAction::SetDefault)
		}
		Some(action) => Err(unsupported(format!("{clause} {action}"))),
	}
}

/// The `ON DELETE` action a MySQL statement names, `NO ACTION` where it names none.
fn on_delete_action(action: Option<&str>) -> Result<ReferentialAction, PlanError> {
	referential_action("ON DELETE", action)
}

/// Accept an `ON UPDATE` action. A record link refers to the `id` of a record, which never
/// changes, so no action ever runs and every one has the effect of `NO ACTION`; the catalog reports
/// that rule for all of them.
fn check_on_update(action: Option<&str>) -> Result<(), PlanError> {
	match action {
		None => Ok(()),
		Some(action)
			if ["NO ACTION", "RESTRICT", "CASCADE", "SET NULL", "SET DEFAULT"]
				.iter()
				.any(|known| action.eq_ignore_ascii_case(known)) =>
		{
			Ok(())
		}
		Some(action) => Err(unsupported(format!("ON UPDATE {action}"))),
	}
}

/// The foreign key of a column of a table: the table it links to, its `ON DELETE` action, and the
/// name of its constraint.
pub(crate) type MysqlForeignKey = (String, ReferentialAction, String);

/// The name a statement gave a foreign key, `None` for none. The name is kept in the message of
/// the key's violations, which words it between double quotes, so a name that has one is refused
/// (`1235`).
fn declared_name(name: Option<&str>) -> Result<Option<String>, PlanError> {
	match name {
		Some(name) if name.contains('"') => Err(unsupported(format!(
			"CONSTRAINT {name}: the name of a foreign key cannot hold a double quote"
		))),
		Some(name) => Ok(Some(name.to_owned())),
		None => Ok(None),
	}
}

/// The name MySQL generates for the `number`th unnamed foreign key of `table`.
fn generated_name(table: &str, number: usize) -> String {
	format!("{table}_ibfk_{number}")
}

/// The number of the name MySQL generates for a key added to `table`: one past the highest
/// `{table}_ibfk_{n}` among the keys the catalog knows, or 1 where it knows none.
fn next_generated_number(catalog: &dyn BinderCatalog, table: &str) -> usize {
	let prefix = format!("{table}_ibfk_");
	catalog
		.foreign_keys(None, table)
		.unwrap_or_default()
		.iter()
		.filter_map(|key| {
			let name = key.constraint_name(table);
			let digits = name.strip_prefix(&prefix)?;
			if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
				return None;
			}
			digits.parse::<usize>().ok()
		})
		.max()
		.map_or(1, |highest| highest + 1)
}

/// The table `ref_table` names, which a key references through its record `id`.
fn referenced_table(
	ref_table: &MyQualifiedName,
	ref_columns: &[String],
	target_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<String, PlanError> {
	let expected = target_record_id.unwrap_or("id");
	if !matches!(ref_columns, [] | [_]) || ref_columns.iter().any(|column| column != expected) {
		return Err(unsupported("a foreign key must reference the id column of the target table"));
	}
	let (_, target) = crate::namespace::resolve_mysql_table_name(&ref_table.parts, Some(catalog))?;
	Ok(target)
}

/// The record-id column of `target` (`own_record_id` when self-referencing, else from `catalog`).
fn target_record_id_col(
	catalog: &dyn BinderCatalog,
	target: &str,
	own: &str,
	own_record_id: Option<&str>,
) -> Option<String> {
	if target == own {
		own_record_id.map(str::to_owned)
	} else {
		catalog.record_id_column(None, target)
	}
}

/// The foreign keys a `CREATE TABLE` declares.
pub(crate) struct MysqlKeys {
	/// The record links, by column.
	pub(crate) links: HashMap<String, MysqlForeignKey>,
	/// The keys that events enforce, each with the indexes the new table declares.
	pub(crate) emulated: Vec<(EmulatedKey, Vec<IndexInfo>)>,
}

/// What a `CREATE TABLE` declares of its own table that a key over it needs: its columns, and
/// the indexes it declares.
fn own_table_info(
	create: &MyCreateTableStmt,
	own: &str,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> TableInfo {
	let mut columns: Vec<String> =
		create.columns.iter().map(|column| column.name.clone()).collect();
	let id_col = own_record_id.unwrap_or("id");
	if !id_col.is_empty() && !columns.iter().any(|column| column == id_col) {
		columns.push(id_col.to_owned());
	}
	let index = |columns: Vec<String>, unique: bool| IndexInfo {
		name: String::new(),
		columns,
		unique,
		..Default::default()
	};
	let mut indexes = Vec::new();
	let mut links: Vec<(String, String)> = Vec::new();
	for column in &create.columns {
		if column.primary_key || column.unique {
			indexes.push(index(vec![column.name.clone()], true));
		}
	}
	for constraint in &create.constraints {
		match constraint {
			MyTableConstraint::PrimaryKey {
				columns,
				..
			}
			| MyTableConstraint::Unique {
				columns,
				..
			} => indexes.push(index(columns.clone(), true)),
			MyTableConstraint::ForeignKey {
				columns,
				ref_table,
				ref_columns,
				..
			} => {
				if let Ok((_, target)) =
					crate::namespace::resolve_mysql_table_name(&ref_table.parts, Some(catalog))
				{
					let t_rid = target_record_id_col(catalog, &target, own, own_record_id);
					let own_id = own_record_id.unwrap_or("id");
					let child_is_rid = !own_id.is_empty()
						&& columns.len() == 1
						&& columns[0].eq_ignore_ascii_case(own_id);
					if !child_is_rid
						&& super::foreign_key::is_link_to(
							columns,
							ref_columns,
							own_record_id,
							t_rid.as_deref(),
						) {
						for col in columns {
							links.push((col.clone(), target.clone()));
						}
					}
				}
			}
			MyTableConstraint::Check {
				..
			} => {}
		}
	}
	for declared in &create.indexes {
		if declared.kind == MyIndexKind::Plain {
			let columns = declared.columns.iter().map(|part| part.column.clone()).collect();
			indexes.push(index(columns, false));
		}
	}
	let families = create
		.columns
		.iter()
		.filter_map(|column| {
			Some((column.name.clone(), family_of(&super::ddl::map_mysql_type(&column.data_type))?))
		})
		.collect();
	TableInfo {
		columns,
		families,
		links,
		record_id_column: own_record_id.map(str::to_owned),
		indexes,
	}
}

/// The foreign keys of the columns of a table: the record links by column, each with the table it
/// links to, its `ON DELETE` action and the name of its constraint, and the keys that events
/// enforce. A second link on one column is refused, as is a key over a column the table does not
/// declare.
pub(crate) fn mysql_table_foreign_keys(
	create: &MyCreateTableStmt,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<MysqlKeys, PlanError> {
	let (_, own) = crate::namespace::resolve_mysql_table_name(&create.name.parts, Some(catalog))?;
	let info = own_table_info(create, own.as_str(), own_record_id, catalog);
	let mut links = HashMap::new();
	let mut emulated: Vec<(EmulatedKey, Vec<IndexInfo>)> = Vec::new();
	let mut generated = 0;
	for constraint in &create.constraints {
		let MyTableConstraint::ForeignKey {
			name,
			columns,
			ref_table,
			ref_columns,
			on_delete,
			on_update,
			..
		} = constraint
		else {
			continue;
		};
		if let Some(missing) = columns.iter().find(|column| !info.columns.contains(column)) {
			return Err(PlanError::UndefinedColumn(missing.clone()));
		}
		let name = match declared_name(name.as_deref())? {
			Some(name) => name,
			None => {
				generated += 1;
				generated_name(own.as_str(), generated)
			}
		};
		let (_, target) =
			crate::namespace::resolve_mysql_table_name(&ref_table.parts, Some(catalog))?;
		let t_rid = target_record_id_col(catalog, &target, own.as_str(), own_record_id);
		let own_id = own_record_id.unwrap_or("id");
		let child_is_rid =
			!own_id.is_empty() && columns.len() == 1 && columns[0].eq_ignore_ascii_case(own_id);
		if child_is_rid
			|| !super::foreign_key::is_link_to(
				columns,
				ref_columns,
				own_record_id,
				t_rid.as_deref(),
			) {
			let decl = KeyDecl {
				name: Some(&name),
				columns,
				target: &target,
				target_columns: ref_columns,
				on_delete: action_of_pg(on_delete_action(on_delete.as_deref())?),
				on_update: action_of_pg(referential_action("ON UPDATE", on_update.as_deref())?),
				deferrable: false,
				initially_deferred: false,
			};
			check_listed_target(catalog, &target, own.as_str())
				.map_err(missing_referenced_table)?;
			let mut key = decl.key(own.as_str(), || name.clone());
			key.respect_fk_checks = true;
			let target_info = if target == own.as_str() {
				Some(info.clone())
			} else {
				TableInfo::listed(catalog, &target)
			};
			check_key(Dialect::MySql, &key, Some(&info), target_info.as_ref())?;
			key.bind_tables(Some(&info), target_info.as_ref());
			check_set_null_columns(&key, |column| {
				create
					.columns
					.iter()
					.find(|declared| &declared.name == column)
					.is_some_and(|declared| declared.not_null || declared.primary_key)
			})?;
			if emulated.iter().any(|(held, _)| held.name == key.name)
				|| links.values().any(|(_, _, held)| held == &key.name)
			{
				return Err(duplicate_name(&key.name));
			}
			emulated.push((key, info.indexes.clone()));
			continue;
		}
		check_on_update(on_update.as_deref())?;
		let [column] = columns.as_slice() else {
			return Err(unsupported("a foreign key over no column"));
		};
		let key = (
			referenced_table(ref_table, ref_columns, t_rid.as_deref(), catalog)?,
			on_delete_action(on_delete.as_deref())?,
			name,
		);
		if emulated.iter().any(|(held, _)| held.name == key.2)
			|| links.values().any(|(_, _, held)| held == &key.2)
		{
			return Err(duplicate_name(&key.2));
		}
		if links.insert(column.clone(), key).is_some() {
			return Err(unsupported(format!(
				"column \"{column}\" has several foreign keys: a column links to one table"
			)));
		}
	}
	Ok(MysqlKeys {
		links,
		emulated,
	})
}

/// The refusal of a key whose name another foreign key of the table or the database has
/// (`1826`).
fn duplicate_name(name: &str) -> PlanError {
	PlanError::Custom(format!("Duplicate foreign key constraint name '{name}'"))
}

/// Refuse `SET NULL` over a column that cannot hold `NULL` (`1830`). `not_null` tells which
/// columns of the table cannot.
fn check_set_null_columns(
	key: &EmulatedKey,
	not_null: impl Fn(&String) -> bool,
) -> Result<(), PlanError> {
	use crate::catalog::ReferentialAction as Action;
	if key.on_delete != Action::SetNull && key.on_update != Action::SetNull {
		return Ok(());
	}
	match key.columns.iter().find(|column| not_null(column)) {
		Some(column) => Err(PlanError::WrongObjectType(format!(
			"Column '{column}' cannot be NOT NULL: needed in a foreign key constraint '{}' SET NULL",
			key.name
		))),
		None => Ok(()),
	}
}

/// Refuse the foreign keys of `create` that name a table the catalog does not list.
pub(crate) fn check_mysql_create_targets(
	create: &MyCreateTableStmt,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	let (_, own) = crate::namespace::resolve_mysql_table_name(&create.name.parts, Some(catalog))?;
	// A reference to the table itself names its record id: a primary key on another column that is
	// not backed by record id is refused.
	let other_column_key = own_record_id.is_none()
		&& (create.columns.iter().any(|column| column.name != "id" && column.primary_key)
			|| create.constraints.iter().any(|constraint| {
				matches!(constraint, MyTableConstraint::PrimaryKey { columns, .. } if columns != &["id"])
			}));
	for (target, _, _) in mysql_table_foreign_keys(create, own_record_id, catalog)?.links.values() {
		if target == own.as_str() && other_column_key {
			return Err(unsupported(format!(
				"a foreign key must reference the id column of \"{target}\", whose primary key is another column"
			)));
		}
		check_target_exists(catalog, target, own.as_str()).map_err(missing_referenced_table)?;
	}
	Ok(())
}

/// The refusal of a key whose referenced table is not there, as MySQL words it (`1824`): the table
/// the statement alters or creates is the one that is missing for every other table (`1146`).
fn missing_referenced_table(error: PlanError) -> PlanError {
	if let PlanError::UndefinedTable(table) = error {
		PlanError::WrongObjectType(format!("Failed to open the referenced table '{table}'"))
	} else {
		error
	}
}

/// Refuse a statement over table `table` when the catalog lists tables and `table` is none of
/// them (`1146`). A catalog that lists no table and does not list every table of the database
/// cannot tell a missing table from one not created yet, so it refuses nothing.
fn check_table_exists(catalog: &dyn BinderCatalog, table: &str) -> Result<(), PlanError> {
	let listed = catalog.constraint_tables();
	if (listed.is_empty() && !catalog.lists_every_table())
		|| listed.iter().any(|listed| listed.name == table)
	{
		return Ok(());
	}
	Err(PlanError::UndefinedTable(table.to_owned()))
}

/// The spelling table `table` declares for `column`, which a MySQL statement names without regard
/// to letter case; a column the table does not declare is `1072`. A catalog that does not list
/// the table cannot be asked, so the name is taken as written.
fn declared_column(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
) -> Result<String, PlanError> {
	let listed = catalog.constraint_tables().into_iter().find(|listed| listed.name == table);
	let Some(listed) = listed.filter(|listed| !listed.columns.is_empty()) else {
		return Ok(column.to_owned());
	};
	listed
		.columns
		.iter()
		.find(|declared| declared.name.eq_ignore_ascii_case(column))
		.map(|declared| declared.name.clone())
		.ok_or_else(|| key_column_missing(column))
}

/// The error of a key over the column `column`, which the table does not declare.
fn key_column_missing(column: &str) -> PlanError {
	PlanError::Custom(format!("Key column '{column}' doesn't exist in table"))
}

/// Lower `ADD [CONSTRAINT [name]] FOREIGN KEY (columns) REFERENCES target [(columns)] ...` of
/// table `table`; see [`super::foreign_key::lower_add_foreign_key`] for what it does to the column
/// of a record link, and [`lower_add_emulated_key`] for any other key.
pub(crate) fn lower_mysql_add_foreign_key(
	catalog: &dyn BinderCatalog,
	table: &str,
	key: &MyTableConstraint,
) -> Result<Vec<Expr>, PlanError> {
	let MyTableConstraint::ForeignKey {
		name,
		columns,
		ref_table,
		ref_columns,
		on_delete,
		on_update,
		..
	} = key
	else {
		return Err(PlanError::unsupported("a foreign key was expected"));
	};
	check_table_exists(catalog, table)?;
	let (_, target_name) =
		crate::namespace::resolve_mysql_table_name(&ref_table.parts, Some(catalog))?;
	let own_rid = catalog.record_id_column(None, table);
	let own_id = own_rid.as_deref().unwrap_or("id");
	let child_is_rid = columns.len() == 1 && columns[0].eq_ignore_ascii_case(own_id);
	let t_rid = catalog.record_id_column(None, &target_name);
	if child_is_rid
		|| !super::foreign_key::is_link_to(
			columns,
			ref_columns,
			own_rid.as_deref(),
			t_rid.as_deref(),
		) {
		return lower_add_emulated_key(
			catalog,
			table,
			MysqlDecl {
				name: name.as_deref(),
				columns,
				ref_table,
				ref_columns,
				on_delete: on_delete.as_deref(),
				on_update: on_update.as_deref(),
			},
		);
	}
	let [column] = columns.as_slice() else {
		return Err(unsupported("a foreign key over no column"));
	};
	check_on_update(on_update.as_deref())?;
	let column = declared_column(catalog, table, column)?;
	let name = match declared_name(name.as_deref())? {
		Some(name) => name,
		None => generated_name(table, next_generated_number(catalog, table)),
	};
	let target = referenced_table(ref_table, ref_columns, t_rid.as_deref(), catalog)?;
	let lowered = lower_add_link_foreign_key_mysql(
		catalog,
		None,
		table,
		&column,
		Some(&name),
		&target,
		on_delete_action(on_delete.as_deref())?,
		on_delete_action(on_update.as_deref())
			.unwrap_or(surrealdb_pgsql::ast::stmt::ReferentialAction::NoAction),
		ConstraintTiming::default(),
	);
	// The column is one the table does not declare, whichever way the catalog told so.
	if matches!(lowered, Err(PlanError::UndefinedColumn(_))) {
		return Err(key_column_missing(&column));
	}
	lowered.map_err(missing_referenced_table)
}

/// The foreign key of the declaration `decl` of a MySQL statement, once it is read.
#[derive(Clone, Copy)]
struct MysqlDecl<'a> {
	name: Option<&'a str>,
	columns: &'a [String],
	ref_table: &'a MyQualifiedName,
	ref_columns: &'a [String],
	on_delete: Option<&'a str>,
	on_update: Option<&'a str>,
}

/// Lower `ADD [CONSTRAINT name] FOREIGN KEY (columns) REFERENCES target (referenced)` of table
/// `table` for a key that is not a record link: the check of the rows the table holds, the index
/// MySQL creates for the key's columns where none serves, and the events that enforce the key.
fn lower_add_emulated_key(
	catalog: &dyn BinderCatalog,
	table: &str,
	decl: MysqlDecl<'_>,
) -> Result<Vec<Expr>, PlanError> {
	let columns = decl
		.columns
		.iter()
		.map(|column| declared_column(catalog, table, column))
		.collect::<Result<Vec<_>, _>>()?;
	let name = match declared_name(decl.name)? {
		Some(name) => name,
		None => generated_name(table, next_generated_number(catalog, table)),
	};
	let (_, target) =
		crate::namespace::resolve_mysql_table_name(&decl.ref_table.parts, Some(catalog))?;
	check_listed_target(catalog, &target, table).map_err(missing_referenced_table)?;
	let declared = KeyDecl {
		name: Some(&name),
		columns: &columns,
		target: &target,
		target_columns: decl.ref_columns,
		on_delete: action_of_pg(on_delete_action(decl.on_delete)?),
		on_update: action_of_pg(referential_action("ON UPDATE", decl.on_update)?),
		deferrable: false,
		initially_deferred: false,
	};
	let mut key = declared.key(table, || name.clone());
	key.respect_fk_checks = true;
	let own = TableInfo::listed(catalog, table);
	let target_info = if target == table {
		own.clone()
	} else {
		TableInfo::listed(catalog, &target)
	};
	check_key(Dialect::MySql, &key, own.as_ref(), target_info.as_ref())?;
	key.bind_tables(own.as_ref(), target_info.as_ref());
	let listed = catalog.constraint_tables().into_iter().find(|listed| listed.name == table);
	check_set_null_columns(&key, |column| {
		listed.as_ref().is_some_and(|listed| {
			listed.columns.iter().any(|held| &held.name == column && !held.is_nullable)
		})
	})?;
	if catalog
		.foreign_keys(None, table)
		.is_some_and(|held| held.iter().any(|held| held.constraint_name(table) == name))
	{
		return Err(duplicate_name(&name));
	}
	let indexes = own.map(|own| own.indexes).unwrap_or_default();
	let mut steps = Vec::new();
	if catalog.foreign_key_checks() {
		steps.push(key.orphan_guard());
	}
	steps.extend(lookup_index(&key, &indexes, Some(&name), false));
	steps.extend(key.definitions(false));
	Ok(vec![atomically(steps)])
}

/// The foreign key named `name` in table `table`.
///
/// The name is resolved against the keys the catalog knows for the table, each under the name it
/// was given. For a table the catalog does not know, the name must be the one the engine gives a
/// key that no statement named, `{table}_{column}_fkey`, which names the column.
fn foreign_key_named(
	catalog: &dyn BinderCatalog,
	table: &str,
	name: &str,
) -> Option<ForeignKeyInfo> {
	match catalog.foreign_keys(None, table) {
		Some(keys) => keys.into_iter().find(|key| key.constraint_name(table) == name),
		None => name
			.strip_prefix(table)
			.and_then(|rest| rest.strip_prefix('_'))
			.and_then(|rest| rest.strip_suffix("_fkey"))
			.filter(|column| !column.is_empty())
			.map(|column| {
				ForeignKeyInfo::link(None, column, "", crate::catalog::ReferentialAction::NoAction)
			}),
	}
}

/// Lower `DROP FOREIGN KEY name` of table `table`: a name that is no foreign key of the table is
/// `1091`.
pub(crate) fn lower_mysql_drop_foreign_key(
	catalog: &dyn BinderCatalog,
	table: &str,
	name: &str,
) -> Result<Vec<Expr>, PlanError> {
	check_table_exists(catalog, table)?;
	match foreign_key_named(catalog, table, name) {
		Some(key) => Ok(drop_key(table, &key)),
		None => Err(PlanError::UndefinedConstraint {
			constraint: name.to_owned(),
			table: table.to_owned(),
		}),
	}
}

/// Lower `DROP CONSTRAINT name` of table `table`. It drops a foreign key; the other constraints a
/// table has are not named as MySQL names them, so any other name is refused (`1235`) instead of
/// being taken for one that is not there.
pub(crate) fn lower_mysql_drop_constraint(
	catalog: &dyn BinderCatalog,
	table: &str,
	name: &str,
) -> Result<Vec<Expr>, PlanError> {
	check_table_exists(catalog, table)?;
	if let Some(key) = foreign_key_named(catalog, table, name) {
		return Ok(drop_key(table, &key));
	}
	// If `name` names a CHECK constraint of `table`, drop its enforcement event.
	let known = catalog.constraint_tables().into_iter().find(|listed| listed.name == table);
	let named_like = |candidate: &str| candidate.eq_ignore_ascii_case(name);
	if let Some(listed) = &known
		&& let Some(check) = listed.checks.iter().find(|check| named_like(&check.name))
	{
		return Ok(vec![Expr::Remove(Box::new(
			surrealdb_expr::expr::statements::remove::RemoveStatement::Event(
				surrealdb_expr::expr::statements::remove::RemoveEventStatement {
					name: surrealdb_expr::expr::Expr::Idiom(surrealdb_expr::expr::Idiom::field(
						check.name.as_str(),
					)),
					table_name: surrealdb_expr::expr::Expr::Table(
						surrealdb_strand::TableName::from(table),
					),
					if_exists: false,
				},
			),
		))]);
	}
	// A name that is none of the constraints the table has is one MySQL answers `3940` for. A
	// catalog that lists no table cannot tell, and neither can it say what the other
	// constraints are called, so the name is refused as one it does not carry out.
	match known {
		Some(listed)
			if !listed.indexes.iter().any(|index| named_like(&index.name))
				&& !listed.checks.iter().any(|check| named_like(&check.name))
				&& !listed.exclusions.iter().any(|exclusion| named_like(&exclusion.name)) =>
		{
			Err(PlanError::WrongObjectType(format!("Constraint '{name}' does not exist.")))
		}
		_ => Err(unsupported(format!(
			"DROP CONSTRAINT \"{name}\": only a foreign key or check constraint can be dropped by \
			 the name of its constraint"
		))),
	}
}
