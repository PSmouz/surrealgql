//! SQL foreign keys, which make their column a record link.
//!
//! A column with a foreign key to table `t` is a field of type `record<t>` (`option<record<t>>`
//! when it is nullable) with a `REFERENCE` whose `ON DELETE` strategy carries out the SQL action.
//! A SQL client still reads and writes the column as the key of the target row
//! ([`crate::lower::link`]), and the catalog reports the SQL type of the target's key.
//!
//! The `REFERENCE` does not check that a link names a row, so the field's `ASSERT` does
//! ([`existence_assertion`]): a write that names no row of `t` fails as a foreign key violation
//! (`23503`). The assertion is the only assertion a foreign key column carries; its type already
//! refuses `NULL` where the column is `NOT NULL`.
//!
//! `ALTER TABLE ... ADD FOREIGN KEY` over a scalar column converts the column and its rows
//! ([`lower_add_foreign_key`]).

use std::collections::HashMap;

use surrealdb_expr::expr::event_kind::EventKind;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::reference::{Reference, ReferenceDeleteStrategy};
use surrealdb_expr::expr::statements::alter::{AlterDefault, AlterFieldStatement, AlterKind};
use surrealdb_expr::expr::statements::define::{DefineDefault, DefineKind, MigrateClause};
use surrealdb_expr::expr::statements::{
	AlterStatement, DefineEventStatement, DefineStatement, IfelseStatement, RemoveEventStatement,
	RemoveStatement, SelectStatement, UpdateStatement,
};
use surrealdb_expr::expr::{
	AssignOperator, Block, Cond, Data, Expr, Fields, Function, FunctionCall, Idiom, Kind, Limit,
	Literal, Output, Param, Part, PrefixOperator, RecordIdKeyLit, RecordIdLit,
};
use surrealdb_pgsql::ast::stmt::{
	ColumnConstraint, ColumnDef, ConstraintTiming, CreateTableStmt, ReferentialAction,
	TableConstraint as PgTableConstraint,
};
use surrealdb_strand::{Strand, TableName};

use super::ddl::not_null_assertion;
use super::foreign_key_emulated::{
	Dialect, EmulatedKey, KeyDecl, TableInfo, action_of_pg, check_key, family_of, lookup_index,
};
use super::write::{link_assignment, link_value};
use crate::catalog::foreign_keys::parent_event_name;
use crate::catalog::{BinderCatalog, ColumnAssert, ColumnShape, ForeignKeyInfo, IndexInfo};
use crate::error::PlanError;

/// A single-column record-link foreign key declaration from PostgreSQL DDL.
#[derive(Clone, Debug)]
pub(crate) struct LinkForeignKey {
	pub(crate) target: String,
	pub(crate) on_delete: ReferentialAction,
	pub(crate) on_update: ReferentialAction,
	pub(crate) name: Option<String>,
	pub(crate) timing: ConstraintTiming,
}

/// The foreign key of the column `column` of the table `table`, which links to the table
/// `target`.
#[derive(Clone, Copy)]
pub(crate) struct KeyColumn<'a> {
	pub(crate) table: &'a str,
	pub(crate) column: &'a str,
	pub(crate) target: &'a str,
	/// The name of the constraint, which the messages of its violations give.
	pub(crate) name: &'a str,
}

/// The reference strategy that carries out the `ON DELETE` action of the foreign key `key`.
/// `NO ACTION` and `RESTRICT` refuse the delete. `default` is the default of the column as a
/// link, which `SET DEFAULT` gives the referencing row ([`crate::set_default`]).
pub(crate) fn delete_strategy(
	action: ReferentialAction,
	key: KeyColumn<'_>,
	default: Option<&Expr>,
) -> ReferenceDeleteStrategy {
	match action {
		ReferentialAction::Cascade => ReferenceDeleteStrategy::Cascade,
		ReferentialAction::SetNull => ReferenceDeleteStrategy::Unset,
		ReferentialAction::SetDefault => {
			crate::set_default::strategy(key.column, default, referenced_violation(key))
		}
		ReferentialAction::NoAction | ReferentialAction::Restrict => {
			ReferenceDeleteStrategy::Reject
		}
	}
}

/// The `REFERENCE` of the foreign key `key` with the `ON DELETE` action `action`, whose `default`
/// is as [`delete_strategy`] reads it.
pub(crate) fn reference(
	action: ReferentialAction,
	key: KeyColumn<'_>,
	default: Option<&Expr>,
) -> Reference {
	Reference {
		on_delete: delete_strategy(action, key, default),
		materialize: None,
	}
}

/// [`reference`] for a column defined with `default`.
pub(crate) fn field_reference(
	action: ReferentialAction,
	key: KeyColumn<'_>,
	default: &DefineDefault,
) -> Reference {
	match default {
		DefineDefault::Set(expr) | DefineDefault::Always(expr) => {
			reference(action, key, Some(expr))
		}
		DefineDefault::None => reference(action, key, None),
	}
}

/// [`reference`] for a column defined with `default`, accounting for `DEFERRABLE` timing.
///
/// For a `DEFERRABLE` foreign key with `ON DELETE NO ACTION`, the field `REFERENCE` uses `IGNORE`
/// and a companion parent-table `DEFINE EVENT` ([`deferrable_delete_event`]) runs
/// `sql::check_fk_delete`, allowing parent deletes to be deferred to `COMMIT` or `SET CONSTRAINTS
/// ... IMMEDIATE`. `RESTRICT`, `CASCADE`, `SET NULL`, and `SET DEFAULT` remain immediate, matching
/// PostgreSQL.
pub(crate) fn field_reference_with_timing(
	action: ReferentialAction,
	key: KeyColumn<'_>,
	default: &DefineDefault,
	deferrable: bool,
) -> Reference {
	if deferrable && action == ReferentialAction::NoAction {
		return Reference {
			on_delete: ReferenceDeleteStrategy::Ignore,
			materialize: None,
		};
	}
	field_reference(action, key, default)
}

/// [`reference`] accounting for `DEFERRABLE` timing.
pub(crate) fn reference_with_timing(
	action: ReferentialAction,
	key: KeyColumn<'_>,
	default: Option<&Expr>,
	deferrable: bool,
) -> Reference {
	if deferrable && action == ReferentialAction::NoAction {
		return Reference {
			on_delete: ReferenceDeleteStrategy::Ignore,
			materialize: None,
		};
	}
	reference(action, key, default)
}

/// Companion `DEFINE EVENT` on `key.target` that enforces `ON DELETE NO ACTION` for a `DEFERRABLE`
/// single-column record-link foreign key via `sql::check_fk_delete`.
pub(crate) fn deferrable_delete_event(
	key: KeyColumn<'_>,
	initially_deferred: bool,
	if_not_exists: bool,
) -> Expr {
	let before_id =
		Expr::Idiom(Idiom(vec![Part::Start(param("before")), Part::Field(Strand::from("id"))]));
	let msg = format!(
		"update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
		key.target, key.name, key.table
	);
	let check = call(
		"sql::check_fk_delete",
		vec![
			Expr::Literal(Literal::String(Strand::from(key.name))),
			Expr::Literal(Literal::Bool(initially_deferred)),
			before_id,
			Expr::Literal(Literal::String(Strand::from(key.table))),
			Expr::Literal(Literal::String(Strand::from(key.column))),
			Expr::Literal(Literal::String(Strand::from(msg.as_str()))),
		],
	);
	Expr::Define(Box::new(DefineStatement::Event(DefineEventStatement {
		kind: if if_not_exists {
			DefineKind::IfNotExists
		} else {
			DefineKind::Default
		},
		name: Expr::Idiom(Idiom::field(parent_event_name(key.table, key.name))),
		target_table: Expr::Table(TableName::from(key.target)),
		when: binary(
			param("event"),
			BinaryOperator::Equal,
			Expr::Literal(Literal::String(Strand::from("DELETE"))),
		),
		then: vec![check],
		comment: none(),
		event_kind: EventKind::Sync,
	})))
}

/// Remove the companion `ON DELETE NO ACTION` event on `target` for a deferrable record-link FK.
pub(crate) fn remove_deferrable_delete_event(table: &str, name: &str, target: &str) -> Expr {
	Expr::Remove(Box::new(RemoveStatement::Event(RemoveEventStatement {
		name: Expr::Idiom(Idiom::field(parent_event_name(table, name))),
		table_name: Expr::Table(TableName::from(target)),
		if_exists: true,
	})))
}

/// Inspect a `sql::check_fk_ref(name, initially_deferred, ...)` call nested as the rightmost
/// branch of an `OR` chain in a field `ASSERT`.
fn deferred_fk_assert_call(expr: &Expr) -> Option<(&str, bool)> {
	if let Expr::FunctionCall(call) = expr
		&& matches!(&call.receiver, Function::Normal(n) if n == "sql::check_fk_ref")
	{
		let [
			Expr::Literal(Literal::String(name)),
			Expr::Literal(Literal::Bool(initially_deferred)),
			..,
		] = call.arguments.as_slice()
		else {
			return None;
		};
		return Some((name.as_str(), *initially_deferred));
	}
	if let Expr::Binary {
		op: BinaryOperator::Or,
		right,
		..
	} = expr
	{
		return deferred_fk_assert_call(right);
	}
	None
}

/// Read `(deferrable, initially_deferred)` from a record-link foreign key field's `ASSERT`.
pub fn foreign_key_deferrable_timing(assert: Option<&Expr>) -> (bool, bool) {
	match assert.and_then(deferred_fk_assert_call) {
		Some((_, initially_deferred)) => (true, initially_deferred),
		None => (false, false),
	}
}

/// Where the foreign key of `column` of `table` has the action `SET DEFAULT`, state its
/// `REFERENCE` again in `field` for `default`, the new default of the column as a link (`None` for
/// a column with none): the action gives the referencing row the default the column has when the
/// row it links to is deleted.
pub(crate) fn restate_set_default(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
	default: Option<&Expr>,
	field: &mut AlterFieldStatement,
) {
	if catalog.foreign_key_action(None, table, column) != Some(crate::ReferentialAction::SetDefault)
	{
		return;
	}
	if let Some(target) = catalog.link_table(None, table, column) {
		let name = key_name(catalog, table, column);
		let key = KeyColumn {
			table,
			column,
			target: &target,
			name: &name,
		};
		field.reference = AlterKind::Set(reference(ReferentialAction::SetDefault, key, default));
	}
}

/// The type of a column that links to `target`: `record<target>`, or `option<record<target>>`
/// where the column may be `NULL`. A nullable link cannot also name `NULL` as a type member: a
/// `REFERENCE` field admits only records and `NONE`.
pub(crate) fn link_kind(target: &str, nullable: bool) -> Kind {
	let link = Kind::Record(vec![TableName::from(target)]);
	if nullable {
		Kind::option(link)
	} else {
		link
	}
}

/// The default name of the foreign key of `column` in `table`, which the catalog lists unless the
/// statement that defined the key named its constraint.
pub(crate) fn constraint_name(table: &str, column: &str) -> String {
	format!("{table}_{column}_fkey")
}

/// The name the catalog lists for the foreign key of `column` in `table`: the one its statement
/// gave the constraint, or the default.
pub(crate) fn key_name(catalog: &dyn BinderCatalog, table: &str, column: &str) -> String {
	catalog
		.foreign_keys(None, table)
		.and_then(|keys| keys.into_iter().find(|key| key.column == column))
		.map_or_else(|| constraint_name(table, column), |key| key.constraint_name(table))
}

/// The name a statement gave the constraint of the foreign key of `column` in `table`, read from
/// the existence `ASSERT` of the field, which words its violation with the name
/// ([`existence_assertion_named`]); `None` when the field has no such assertion or the name is
/// the default.
pub fn foreign_key_constraint_name(
	table: &str,
	column: &str,
	assert: Option<&Expr>,
) -> Option<String> {
	let assert = assert?;
	if let Some((name, _)) = deferred_fk_assert_call(assert) {
		return (name != constraint_name(table, column)).then(|| name.to_owned());
	}
	let Expr::Binary {
		op: BinaryOperator::Or,
		right,
		..
	} = assert
	else {
		return None;
	};
	let Expr::Throw(thrown) = right.as_ref() else {
		return None;
	};
	let Expr::Literal(Literal::String(message)) = thrown.as_ref() else {
		return None;
	};
	let prefix =
		format!("insert or update on table \"{table}\" violates foreign key constraint \"");
	let name = message.as_str().strip_prefix(&prefix)?.strip_suffix('"')?;
	(name != constraint_name(table, column)).then(|| name.to_owned())
}

/// A statement that throws `text`.
fn throw(text: &str) -> Expr {
	Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(text)))))
}

/// The refusal of a write that names no row of the target, worded as PostgreSQL words it. The
/// wire layer maps it to `23503`.
fn violation(table: &str, name: &str) -> Expr {
	throw(&format!(
		"insert or update on table \"{table}\" violates foreign key constraint \"{name}\""
	))
}

/// The refusal of a delete that would leave a row linking to the row it deletes, worded as
/// PostgreSQL words it. The wire layer maps it to `23503`.
pub(crate) fn referenced_violation(key: KeyColumn<'_>) -> Expr {
	throw(&format!(
		"update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
		key.target, key.name, key.table
	))
}

pub(crate) fn call(name: &str, arguments: Vec<Expr>) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal(name.to_string()),
		arguments,
	}))
}

pub(crate) fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
	Expr::Binary {
		left: Box::new(left),
		op,
		right: Box::new(right),
	}
}

pub(crate) fn param(name: &str) -> Expr {
	Expr::Param(Param::from(name.to_string()))
}

fn none() -> Expr {
	Expr::Literal(Literal::None)
}

/// The `ASSERT` of a foreign key column: the value is absent (when the column admits that), is
/// the value the row already holds, or names a row of the target. Anything else is a foreign key
/// violation whose message names `name` (which [`foreign_key_constraint_name`] reads back).
///
/// A row that keeps its value is not judged again, so a write of other columns costs no read of
/// the target. A foreign key to the table's own rows (`target` is `table`) also accepts the row
/// itself, which does not exist yet when its own write is judged.
pub(crate) fn existence_assertion_named(
	table: &str,
	name: &str,
	target: &str,
	admits_absence: bool,
) -> Expr {
	let unchanged = binary(param("value"), BinaryOperator::Equal, param("before"));
	let exists = call("record::exists", vec![param("value")]);
	let mut expr = binary(unchanged, BinaryOperator::Or, exists);
	if target == table {
		let itself = binary(param("value"), BinaryOperator::Equal, Expr::Idiom(Idiom::field("id")));
		expr = binary(itself, BinaryOperator::Or, expr);
	}
	if admits_absence {
		expr =
			binary(binary(param("value"), BinaryOperator::Equal, none()), BinaryOperator::Or, expr);
	}
	binary(expr, BinaryOperator::Or, violation(table, name))
}

/// [`existence_assertion_named`] for a MySQL record-link foreign key, short-circuiting when
/// `sql::foreign_key_checks() = false` (`SET FOREIGN_KEY_CHECKS = 0`).
pub(crate) fn existence_assertion_mysql(
	table: &str,
	name: &str,
	target: &str,
	admits_absence: bool,
) -> Expr {
	let checks_off = binary(
		call("sql::foreign_key_checks", Vec::new()),
		BinaryOperator::Equal,
		Expr::Literal(Literal::Bool(false)),
	);
	let unchanged = binary(param("value"), BinaryOperator::Equal, param("before"));
	let exists = call("record::exists", vec![param("value")]);
	let mut expr = binary(unchanged, BinaryOperator::Or, exists);
	if target == table {
		let itself = binary(param("value"), BinaryOperator::Equal, Expr::Idiom(Idiom::field("id")));
		expr = binary(itself, BinaryOperator::Or, expr);
	}
	if admits_absence {
		expr =
			binary(binary(param("value"), BinaryOperator::Equal, none()), BinaryOperator::Or, expr);
	}
	expr = binary(checks_off, BinaryOperator::Or, expr);
	binary(expr, BinaryOperator::Or, violation(table, name))
}

/// [`existence_assertion_named`], switching to `sql::check_fk_ref` when `timing.deferrable` is
/// set so the check can be deferred to `COMMIT` or `SET CONSTRAINTS ... IMMEDIATE`.
pub(crate) fn existence_assertion_with_timing(
	table: &str,
	column: &str,
	name: &str,
	target: &str,
	admits_absence: bool,
	timing: ConstraintTiming,
) -> Expr {
	if !timing.deferrable {
		return existence_assertion_named(table, name, target, admits_absence);
	}
	let unchanged = binary(param("value"), BinaryOperator::Equal, param("before"));
	let msg =
		format!("insert or update on table \"{table}\" violates foreign key constraint \"{name}\"");
	let check = call(
		"sql::check_fk_ref",
		vec![
			Expr::Literal(Literal::String(Strand::from(name))),
			Expr::Literal(Literal::Bool(timing.initially_deferred)),
			Expr::Idiom(Idiom::field("id")),
			Expr::Literal(Literal::String(Strand::from(column))),
			param("value"),
			Expr::Literal(Literal::String(Strand::from(msg.as_str()))),
		],
	);
	let mut expr = binary(unchanged, BinaryOperator::Or, check);
	if target == table {
		let itself = binary(param("value"), BinaryOperator::Equal, Expr::Idiom(Idiom::field("id")));
		expr = binary(itself, BinaryOperator::Or, expr);
	}
	if admits_absence {
		expr =
			binary(binary(param("value"), BinaryOperator::Equal, none()), BinaryOperator::Or, expr);
	}
	expr
}

/// A statement that fails as a foreign key violation when a row of `table` holds a value in
/// `column` that names no row of `target`. `converted` is the column's value as a link: for a
/// column that does not hold links yet, the record its key names.
fn orphan_guard(table: &str, column: &str, name: &str, target: &str, converted: bool) -> Expr {
	let value = || Expr::Idiom(Idiom::field(column));
	let linked = if converted {
		link_value(target, value())
	} else {
		value()
	};
	let present = binary(
		binary(value(), BinaryOperator::NotEqual, none()),
		BinaryOperator::And,
		binary(value(), BinaryOperator::NotEqual, Expr::Literal(Literal::Null)),
	);
	let dangling = Expr::Prefix {
		op: PrefixOperator::Not,
		expr: Box::new(call("record::exists", vec![linked])),
	};
	guard_when_rows(table, binary(present, BinaryOperator::And, dangling), violation(table, name))
}

/// A statement that runs `then` when a row of `table` satisfies `cond`.
fn guard_when_rows(table: &str, cond: Expr, then: Expr) -> Expr {
	let rows = Expr::Select(Box::new(SelectStatement {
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
		limit: Some(Limit(Expr::Literal(Literal::Integer(1)))),
		start: None,
		fetch: None,
		version: none(),
		timeout: none(),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			binary(
				call("array::len", vec![rows]),
				BinaryOperator::MoreThan,
				Expr::Literal(Literal::Integer(0)),
			),
			then,
		)],
		close: None,
	}))
}

/// A statement that fails with `message` when a row of `table` holds no value in `column`: the
/// field is absent or `NULL`. It runs ahead of the assertion that makes the column `NOT NULL`,
/// which the rows already written are not checked against.
pub(crate) fn null_rows_guard(table: &str, column: &str, message: &str) -> Expr {
	let value = || Expr::Idiom(Idiom::field(column));
	let absent = binary(
		binary(value(), BinaryOperator::Equal, none()),
		BinaryOperator::Or,
		binary(value(), BinaryOperator::Equal, Expr::Literal(Literal::Null)),
	);
	guard_when_rows(table, absent, throw(message))
}

pub(crate) fn alter_column(table: &str, column: &str) -> AlterFieldStatement {
	AlterFieldStatement {
		name: Expr::Idiom(Idiom::field(column)),
		what: Expr::Table(TableName::from(table)),
		..Default::default()
	}
}

pub(crate) fn alter(field: AlterFieldStatement) -> Expr {
	Expr::Alter(Box::new(AlterStatement::Field(Box::new(field))))
}

/// `ALTER FIELD column ON table` that drops the `REFERENCE` and the existence `ASSERT` of a foreign
/// key and keeps the column's type.
pub(crate) fn drop_foreign_key(table: &str, column: &str) -> Expr {
	let mut field = alter_column(table, column);
	field.reference = AlterKind::Drop;
	field.assert = AlterKind::Drop;
	alter(field)
}

/// The statements that drop the foreign key `key` of the table `table`: the `REFERENCE` and the
/// `ASSERT` of a record link, and the events and the lookup index of any other key.
pub(crate) fn drop_key(table: &str, key: &ForeignKeyInfo) -> Vec<Expr> {
	if key.is_emulated() {
		EmulatedKey::of_info(table, key).removal(false)
	} else {
		let mut stmts = vec![drop_foreign_key(table, &key.column)];
		if key.on_delete == crate::ReferentialAction::Restrict
			|| key.on_update != crate::ReferentialAction::NoAction
		{
			stmts.push(crate::catalog::metadata::remove(
				&crate::catalog::metadata::Key::link_meta(table, &key.column),
			));
		}
		if key.deferrable && key.on_delete == crate::ReferentialAction::NoAction {
			stmts.push(remove_deferrable_delete_event(
				table,
				&key.constraint_name(table),
				&key.target_table,
			));
		}
		stmts
	}
}

/// The statements that let go of the tables that the foreign keys of `dropped` refer to, which are
/// not dropped with them: the event of each target that carries out the actions of a key that
/// events enforce (emulated FKs and deferrable `ON DELETE NO ACTION` record-link FKs).
pub(crate) fn release_targets(catalog: &dyn BinderCatalog, dropped: &[String]) -> Vec<Expr> {
	let mut released = Vec::new();
	for table in catalog.constraint_tables() {
		if !dropped.contains(&table.name) {
			continue;
		}
		for key in &table.foreign_keys {
			if dropped.contains(&key.target_table) {
				continue;
			}
			if key.is_emulated() {
				released.push(EmulatedKey::of_info(&table.name, key).release_target());
			} else if key.deferrable && key.on_delete == crate::ReferentialAction::NoAction {
				released.push(remove_deferrable_delete_event(
					&table.name,
					&key.constraint_name(&table.name),
					&key.target_table,
				));
			}
		}
	}
	released
}

/// The members of `kind` other than `NONE` and `NULL`.
fn base_members(kind: &Kind) -> Vec<&Kind> {
	if let Kind::Either(kinds) = kind {
		kinds.iter().flat_map(base_members).collect()
	} else if matches!(kind, Kind::None | Kind::Null) {
		Vec::new()
	} else {
		vec![kind]
	}
}

/// Whether a column of `kind` can hold `NONE` or `NULL`.
fn admits_absence(kind: &Kind) -> bool {
	if let Kind::Either(kinds) = kind {
		kinds.iter().any(admits_absence)
	} else {
		matches!(kind, Kind::Any | Kind::None | Kind::Null)
	}
}

pub(crate) fn unsupported(reason: impl Into<String>) -> PlanError {
	PlanError::UnsupportedStatement(reason.into())
}

/// Whether a foreign key over `columns` that references `ref_columns` is a record link to a
/// target whose record-id column is `target_record_id` (`"id"` when `None`): it is the reference
/// of one non-record-id column to the target's record id, named or by the target's primary key.
/// A key on the child table's own record-id column (`own_record_id` or `"id"`) cannot hold a
/// `record<target>` type in SurrealDB, so it is enforced by events like any other non-link key.
pub(crate) fn is_link_to(
	columns: &[String],
	ref_columns: &[String],
	own_record_id: Option<&str>,
	target_record_id: Option<&str>,
) -> bool {
	if crate::catalog::is_detached_id(target_record_id) {
		return false;
	}
	let own_id = own_record_id.unwrap_or("id");
	if columns.len() != 1 || (!own_id.is_empty() && columns[0] == own_id) {
		return false;
	}
	let expected = target_record_id.unwrap_or("id");
	ref_columns.is_empty() || ref_columns == [expected]
}

/// The record-id column of `target` (`own_record_id` when self-referencing, else from `catalog`).
fn target_record_id(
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

/// The table `target` that the foreign key `ref_table (ref_columns)` references, which must be
/// the record id column (`target_record_id` or `"id"`) of the table.
pub(crate) fn referenced_table(
	ref_table: &surrealdb_pgsql::ast::expr::QualifiedName,
	ref_columns: &[String],
	target_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<String, PlanError> {
	let expected = target_record_id.unwrap_or("id");
	if !matches!(ref_columns, [] | [_]) || ref_columns.iter().any(|c| c != expected) {
		return Err(unsupported("a foreign key must reference the id column of the target table"));
	}
	let (_, target) = crate::namespace::resolve_pgsql_table_name(&ref_table.parts, Some(catalog))?;
	Ok(target)
}

/// The foreign key of a column from its own `REFERENCES` clause: the table it links to, its
/// `ON DELETE` action, and its constraint timing.
pub(crate) fn column_foreign_key(
	column: &ColumnDef,
	own: &str,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<Option<LinkForeignKey>, PlanError> {
	let mut key = None;
	for constraint in &column.constraints {
		if let ColumnConstraint::References {
			table,
			column: referenced,
			on_delete,
			on_update,
			timing,
		} = constraint
		{
			let (_, target) =
				crate::namespace::resolve_pgsql_table_name(&table.parts, Some(catalog))?;
			let t_rid = target_record_id(catalog, &target, own, own_record_id);
			if !is_link_to(
				std::slice::from_ref(&column.name),
				referenced.as_slice(),
				own_record_id,
				t_rid.as_deref(),
			) {
				continue;
			}
			if key.is_some() {
				return Err(unsupported(format!(
					"column \"{}\" has several foreign keys: a column links to one table",
					column.name
				)));
			}
			key = Some(LinkForeignKey {
				target: referenced_table(table, referenced.as_slice(), t_rid.as_deref(), catalog)?,
				on_delete: *on_delete,
				on_update: *on_update,
				name: None,
				timing: *timing,
			});
		}
	}
	Ok(key)
}

/// The foreign keys of the columns of a table that are record links, by column: those of the
/// columns' own `REFERENCES` clauses and of the table's `FOREIGN KEY` constraints. A second
/// foreign key on one column is refused (`0A000`). A key that is not a record link
/// ([`is_link_to`]) is [`pg_emulated_keys`]'.
pub(crate) fn table_foreign_keys(
	create: &CreateTableStmt,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<HashMap<String, LinkForeignKey>, PlanError> {
	let (_, own) = crate::namespace::resolve_pgsql_table_name(&create.name.parts, Some(catalog))?;
	let mut keys = HashMap::new();
	for column in &create.columns {
		if let Some(key) = column_foreign_key(column, own.as_str(), own_record_id, catalog)? {
			keys.insert(column.name.clone(), key);
		}
	}
	let refuse_second = |column: &str| {
		unsupported(format!(
			"column \"{column}\" has several foreign keys: a column links to one table"
		))
	};
	for constraint in &create.constraints {
		let PgTableConstraint::ForeignKey {
			name,
			columns,
			ref_table,
			ref_columns,
			on_delete,
			on_update,
			timing,
			..
		} = constraint
		else {
			continue;
		};
		let (_, target) =
			crate::namespace::resolve_pgsql_table_name(&ref_table.parts, Some(catalog))?;
		let t_rid = target_record_id(catalog, &target, own.as_str(), own_record_id);
		if !is_link_to(columns, ref_columns, own_record_id, t_rid.as_deref()) {
			continue;
		}
		let [column] = columns.as_slice() else {
			continue;
		};
		if !create.columns.iter().any(|c| &c.name == column) {
			return Err(PlanError::UndefinedColumn(column.clone()));
		}
		let key = LinkForeignKey {
			target: referenced_table(ref_table, ref_columns, t_rid.as_deref(), catalog)?,
			on_delete: *on_delete,
			on_update: *on_update,
			name: name.clone(),
			timing: *timing,
		};
		if keys.insert(column.clone(), key).is_some() {
			return Err(refuse_second(column));
		}
	}
	Ok(keys)
}

/// Refuse a foreign key whose `target` is none of the tables the catalog lists, other than `own`,
/// the table being created or altered. A catalog that lists no table, and does not list every
/// table of the database (one that is not allowed to, or that only records what is asked of it),
/// accepts every target.
pub(crate) fn check_target_exists(
	catalog: &dyn BinderCatalog,
	target: &str,
	own: &str,
) -> Result<(), PlanError> {
	let listed = catalog.constraint_tables();
	if (listed.is_empty() && !catalog.lists_every_table()) || target == own {
		return Ok(());
	}
	let Some(table) = listed.iter().find(|table| table.name == target) else {
		return Err(PlanError::UndefinedTable(target.to_owned()));
	};
	// A link names the record id of its target: a target whose primary key is backed by a
	// separate `_pk` index over another column (composite PK, unsupported type, etc.) is refused
	// for a columnless `REFERENCES target`.
	let pk_index = format!("{target}_");
	let other_key = table.record_id_column.is_none()
		&& table.indexes.iter().any(|index| {
			index.unique
				&& index.name.starts_with(&pk_index)
				&& index.name.ends_with("_pk")
				&& index.columns != ["id"]
		});
	if other_key {
		return Err(unsupported(format!(
			"a foreign key must reference the id column of \"{target}\", whose primary key is another column"
		)));
	}
	Ok(())
}

/// Refuse the foreign keys of `create` that name a table the catalog does not list.
pub(crate) fn check_create_targets(
	create: &CreateTableStmt,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<(), PlanError> {
	let (_, own) = crate::namespace::resolve_pgsql_table_name(&create.name.parts, Some(catalog))?;
	// A reference to the table itself names its record id: a primary key on another column that is
	// not backed by record id is refused.
	let other_column_key = own_record_id.is_none()
		&& (create.columns.iter().any(|column| {
			column.name != "id"
				&& column
					.constraints
					.iter()
					.any(|c| matches!(c, ColumnConstraint::PrimaryKey { .. }))
		}) || create.constraints.iter().any(|constraint| {
			matches!(
				constraint,
				PgTableConstraint::PrimaryKey {
					columns,
					..
				} if columns != &["id"]
			)
		}));
	for fk in table_foreign_keys(create, own_record_id, catalog)?.values() {
		let target = fk.target.as_str();
		if target == own.as_str() && other_column_key {
			return Err(unsupported(format!(
				"a foreign key must reference the id column of \"{target}\", whose primary key is another column"
			)));
		}
		check_target_exists(catalog, target, own.as_str())?;
	}
	Ok(())
}

/// `steps` as one statement: they run in one transaction, in order, and the first to fail
/// abandons the rest and what the earlier ones did. Separate statements would each commit, and
/// the ones after a failed check would still run.
pub(crate) fn atomically(steps: Vec<Expr>) -> Expr {
	Expr::Block(Box::new(Block(steps)))
}

/// How the catalog declares column `column` of the table the engine stores as `table`.
///
/// The engine's name of a table outside the `public` schema carries its schema (`schema.table`),
/// and a catalog describes the table by that name alone: it answers nothing for a qualifier that
/// is not `public`, whose bare names it keeps for the system relations. A lookup that names the
/// table as the engine does therefore passes no schema.
pub(crate) fn engine_column_shape(
	catalog: &dyn BinderCatalog,
	table: &str,
	column: &str,
) -> Option<ColumnShape> {
	catalog.column_shape(None, table, column)
}

/// Lower `ADD FOREIGN KEY (column) REFERENCES target (id)` of table `table`.
///
/// The result is one statement ([`atomically`]). A column that already links to `target` gets the
/// `REFERENCE` and the existence `ASSERT`. A scalar column (an integer, string or uuid, which are
/// the types of a record key) becomes the link to the record its value names, and so do its
/// rows, in these steps:
///
/// 1. a check that no row holds a value that names no row of `target` (a violation fails the
///    statement before anything changes);
/// 2. the column's type widened to take links as well as its own values;
/// 3. the rows rewritten to hold links (`NULL` becomes absent, as a link column holds no `NULL`);
/// 4. the type narrowed to the link, with a migration that keeps the links the rows hold;
/// 5. the `REFERENCE` and the existence `ASSERT`.
///
/// The rows are rewritten in step 3, ahead of the narrowing, because the engine refuses to migrate
/// the field of a `REFERENCE` and keeps no backlink for a row it migrates lazily. A column whose
/// assertion is not the `NOT NULL` one, or whose `DEFAULT` reads another field, or of another
/// type, is refused (`0A000`) rather than converted: the new type would not satisfy them. The
/// `DEFAULT` of any other column is kept as the link it names.
///
/// The engine also refuses to migrate a field that an index reads, so the narrowing of such a
/// column (a column of a unique constraint, of a key of several columns or of a plain index,
/// which is where PostgreSQL clients put a foreign key) states no migration: the rows hold links
/// by step 3, and a table that has rows and enforces migrations refuses the narrowing in the
/// engine's own words, which no lowering can lift.
///
/// A key over several columns, or to a column other than the `id`, is not a link: its columns keep
/// their values and two events enforce it ([`super::foreign_key_emulated`]).
pub(crate) fn lower_add_foreign_key(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	key: &PgTableConstraint,
) -> Result<Vec<Expr>, PlanError> {
	let PgTableConstraint::ForeignKey {
		name,
		columns,
		ref_table,
		ref_columns,
		on_delete,
		on_update,
		timing,
		..
	} = key
	else {
		return Err(PlanError::unsupported("a foreign key was expected"));
	};
	let (_, target_name) =
		crate::namespace::resolve_pgsql_table_name(&ref_table.parts, Some(catalog))?;
	let own_rid = catalog.record_id_column(None, table);
	let t_rid = catalog.record_id_column(None, &target_name);
	if !is_link_to(columns, ref_columns, own_rid.as_deref(), t_rid.as_deref()) {
		let decl = KeyDecl {
			name: name.as_deref(),
			columns,
			target: &target_name,
			target_columns: ref_columns,
			on_delete: action_of_pg(*on_delete),
			on_update: action_of_pg(*on_update),
			deferrable: timing.deferrable,
			initially_deferred: timing.initially_deferred,
		};
		return lower_add_emulated_key(catalog, table, decl);
	}
	let [column] = columns.as_slice() else {
		return Err(unsupported("a foreign key over no column"));
	};
	let target = referenced_table(ref_table, ref_columns, t_rid.as_deref(), catalog)?;
	lower_add_link_foreign_key(
		catalog,
		schema,
		table,
		column,
		name.as_deref(),
		&target,
		*on_delete,
		*on_update,
		*timing,
	)
}

/// The default name PostgreSQL gives the foreign key of `columns` of `table`.
fn default_key_name(table: &str, columns: &[String]) -> String {
	format!("{table}_{}_fkey", columns.join("_"))
}

/// Refuse the table `target`, which the catalog lists tables but not it, and is not `own`, the
/// table that holds the key. A key over named columns needs no more of its target.
pub(crate) fn check_listed_target(
	catalog: &dyn BinderCatalog,
	target: &str,
	own: &str,
) -> Result<(), PlanError> {
	let listed = catalog.constraint_tables();
	if (listed.is_empty() && !catalog.lists_every_table())
		|| target == own
		|| listed.iter().any(|table| table.name == target)
	{
		Ok(())
	} else {
		Err(PlanError::UndefinedTable(target.to_owned()))
	}
}

/// Lower `ADD [CONSTRAINT name] FOREIGN KEY (columns) REFERENCES target (referenced)` of table
/// `table` for a key that is not a record link: the check of the rows the table holds, the index
/// that serves the lookups, and the two events that enforce the key.
fn lower_add_emulated_key(
	catalog: &dyn BinderCatalog,
	table: &str,
	decl: KeyDecl<'_>,
) -> Result<Vec<Expr>, PlanError> {
	check_listed_target(catalog, decl.target, table)?;
	let own = TableInfo::listed(catalog, table);
	if let Some(own) = &own
		&& let Some(missing) = decl.columns.iter().find(|column| !own.columns.contains(column))
	{
		return Err(PlanError::UndefinedColumn(missing.clone()));
	}
	let mut key = decl.key(table, || default_key_name(table, decl.columns));
	let target_info = if decl.target == table {
		own.clone()
	} else {
		TableInfo::listed(catalog, decl.target)
	};
	check_key(Dialect::PostgreSql, &key, own.as_ref(), target_info.as_ref())?;
	key.bind_tables(own.as_ref(), target_info.as_ref());
	if let Some(held) = catalog.foreign_keys(None, table)
		&& held.iter().any(|held| held.constraint_name(table) == key.name)
	{
		return Err(PlanError::DuplicateObject(format!(
			"constraint \"{}\" for relation \"{table}\" already exists",
			key.name
		)));
	}
	let indexes = own.map(|own| own.indexes).unwrap_or_default();
	let mut steps = vec![key.orphan_guard()];
	steps.extend(lookup_index(&key, &indexes, None, false));
	steps.extend(key.definitions(false));
	Ok(vec![atomically(steps)])
}

/// The foreign keys of `create` that are not record links ([`is_link_to`]), each as the events
/// that enforce it need to know it. A key over a column the table does not declare is refused.
pub(crate) fn pg_emulated_keys(
	create: &CreateTableStmt,
	own_record_id: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<(EmulatedKey, Vec<IndexInfo>)>, PlanError> {
	let (_, own) = crate::namespace::resolve_pgsql_table_name(&create.name.parts, Some(catalog))?;
	let own = own.as_str();
	let info = own_table_info(create, own, own_record_id, catalog);
	let mut keys = Vec::new();
	let mut push = |decl: KeyDecl<'_>| -> Result<(), PlanError> {
		check_listed_target(catalog, decl.target, own)?;
		if let Some(missing) = decl.columns.iter().find(|column| !info.columns.contains(column)) {
			return Err(PlanError::UndefinedColumn(missing.clone()));
		}
		let mut key = decl.key(own, || default_key_name(own, decl.columns));
		let target_info = if decl.target == own {
			Some(info.clone())
		} else {
			TableInfo::listed(catalog, decl.target)
		};
		check_key(Dialect::PostgreSql, &key, Some(&info), target_info.as_ref())?;
		key.bind_tables(Some(&info), target_info.as_ref());
		if keys.iter().any(|(held, _): &(EmulatedKey, Vec<IndexInfo>)| held.name == key.name) {
			return Err(PlanError::DuplicateObject(format!(
				"constraint \"{}\" for relation \"{own}\" already exists",
				key.name
			)));
		}
		keys.push((key, info.indexes.clone()));
		Ok(())
	};
	for column in &create.columns {
		for constraint in &column.constraints {
			if let ColumnConstraint::References {
				table,
				column: referenced,
				on_delete,
				on_update,
				timing,
			} = constraint
			{
				let (_, target) =
					crate::namespace::resolve_pgsql_table_name(&table.parts, Some(catalog))?;
				let t_rid = target_record_id(catalog, &target, own, own_record_id);
				let target_cols: Vec<String> = match referenced {
					Some(r) => vec![r.clone()],
					None => vec![t_rid.clone().unwrap_or_else(|| "id".to_owned())],
				};
				if is_link_to(
					std::slice::from_ref(&column.name),
					referenced.as_slice(),
					own_record_id,
					t_rid.as_deref(),
				) {
					continue;
				}
				push(KeyDecl {
					name: None,
					columns: std::slice::from_ref(&column.name),
					target: &target,
					target_columns: &target_cols,
					on_delete: action_of_pg(*on_delete),
					on_update: action_of_pg(*on_update),
					deferrable: timing.deferrable,
					initially_deferred: timing.initially_deferred,
				})?;
			}
		}
	}
	for constraint in &create.constraints {
		if let PgTableConstraint::ForeignKey {
			name,
			columns,
			ref_table,
			ref_columns,
			on_delete,
			on_update,
			timing,
			..
		} = constraint
		{
			let (_, target) =
				crate::namespace::resolve_pgsql_table_name(&ref_table.parts, Some(catalog))?;
			let t_rid = target_record_id(catalog, &target, own, own_record_id);
			if is_link_to(columns, ref_columns, own_record_id, t_rid.as_deref()) {
				continue;
			}
			push(KeyDecl {
				name: name.as_deref(),
				columns,
				target: &target,
				target_columns: ref_columns,
				on_delete: action_of_pg(*on_delete),
				on_update: action_of_pg(*on_update),
				deferrable: timing.deferrable,
				initially_deferred: timing.initially_deferred,
			})?;
		}
	}
	Ok(keys)
}

/// What a `CREATE TABLE` declares of its own table that a key over it needs: the columns it
/// declares, and its primary key and unique constraints.
fn own_table_info(
	create: &CreateTableStmt,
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
	let mut indexes = Vec::new();
	let unique = |columns: Vec<String>| IndexInfo {
		name: String::new(),
		columns,
		unique: true,
		..Default::default()
	};
	for column in &create.columns {
		if column.constraints.iter().any(|c| {
			matches!(c, ColumnConstraint::PrimaryKey { .. } | ColumnConstraint::Unique { .. })
		}) {
			indexes.push(unique(vec![column.name.clone()]));
		}
	}
	let mut links: Vec<(String, String)> = Vec::new();
	for column in &create.columns {
		for constraint in &column.constraints {
			if let ColumnConstraint::References {
				table,
				column: referenced,
				..
			} = constraint
				&& let Ok((_, target)) =
					crate::namespace::resolve_pgsql_table_name(&table.parts, Some(catalog))
			{
				let t_rid = target_record_id(catalog, &target, own, own_record_id);
				if is_link_to(
					std::slice::from_ref(&column.name),
					referenced.as_slice(),
					own_record_id,
					t_rid.as_deref(),
				) {
					links.push((column.name.clone(), target));
				}
			}
		}
	}
	for constraint in &create.constraints {
		if let PgTableConstraint::PrimaryKey {
			columns: cols,
			..
		}
		| PgTableConstraint::Unique {
			columns: cols,
			..
		} = constraint
		{
			indexes.push(unique(cols.clone()));
		}
		if let PgTableConstraint::ForeignKey {
			columns,
			ref_table,
			ref_columns,
			..
		} = constraint
			&& let Ok((_, target)) =
				crate::namespace::resolve_pgsql_table_name(&ref_table.parts, Some(catalog))
		{
			let t_rid = target_record_id(catalog, &target, own, own_record_id);
			if is_link_to(columns, ref_columns, own_record_id, t_rid.as_deref()) {
				for col in columns {
					links.push((col.clone(), target.clone()));
				}
			}
		}
	}
	let families = create
		.columns
		.iter()
		.filter_map(|column| {
			Some((column.name.clone(), family_of(&super::ddl::map_pgsql_type(&column.data_type))?))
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

/// Lower the addition of the foreign key of `column` of table `table` to the table `target`,
/// whichever SQL dialect spelled it; see [`lower_add_foreign_key`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn lower_add_link_foreign_key(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	column: &str,
	name: Option<&str>,
	target: &str,
	on_delete: ReferentialAction,
	on_update: ReferentialAction,
	timing: ConstraintTiming,
) -> Result<Vec<Expr>, PlanError> {
	lower_add_link_foreign_key_inner(
		catalog, schema, table, column, name, target, on_delete, on_update, timing, false,
	)
}

/// MySQL form of [`lower_add_link_foreign_key`], honouring `FOREIGN_KEY_CHECKS = 0` at both DDL
/// time (skipping the orphan guard) and DML time (via [`existence_assertion_mysql`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn lower_add_link_foreign_key_mysql(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	column: &str,
	name: Option<&str>,
	target: &str,
	on_delete: ReferentialAction,
	on_update: ReferentialAction,
	timing: ConstraintTiming,
) -> Result<Vec<Expr>, PlanError> {
	lower_add_link_foreign_key_inner(
		catalog, schema, table, column, name, target, on_delete, on_update, timing, true,
	)
}

#[allow(clippy::too_many_arguments)]
fn lower_add_link_foreign_key_inner(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	table: &str,
	column: &str,
	name: Option<&str>,
	target: &str,
	on_delete: ReferentialAction,
	on_update: ReferentialAction,
	timing: ConstraintTiming,
	respect_fk_checks: bool,
) -> Result<Vec<Expr>, PlanError> {
	let name = name.map_or_else(|| constraint_name(table, column), str::to_owned);
	// The tables the catalog lists, which is none for a lowering that reads no schema: the target
	// must be one of them, and the column must not already have a foreign key, which a second
	// would replace.
	let listed = catalog.constraint_tables();
	if !listed.is_empty() || catalog.lists_every_table() {
		check_target_exists(catalog, target, table)?;
		let has_key = listed
			.iter()
			.any(|t| t.name == table && t.foreign_keys.iter().any(|key| key.column == column));
		if has_key {
			return Err(unsupported(format!(
				"ADD FOREIGN KEY: column \"{column}\" of \"{table}\" already has a foreign key"
			)));
		}
	}
	let check_orphans = !respect_fk_checks || catalog.foreign_key_checks();
	let shape = engine_column_shape(catalog, table, column);
	let linked = catalog.link_table(schema, table, column);
	let link_meta = (on_delete == ReferentialAction::Restrict
		|| on_update != ReferentialAction::NoAction)
		.then(|| {
			crate::catalog::metadata::put(
				&crate::catalog::metadata::Key::link_meta(table, column),
				&crate::catalog::metadata::Row::LinkForeignKeyActions {
					on_delete: action_of_pg(on_delete),
					on_update: action_of_pg(on_update),
				},
			)
		});
	if let Some(linked) = linked.as_deref() {
		if linked != target {
			return Err(unsupported(format!(
				"ADD FOREIGN KEY: column \"{column}\" of \"{table}\" links to \"{linked}\", not \"{target}\""
			)));
		}
		let admits = shape.as_ref().is_none_or(|s| s.assert != ColumnAssert::NotNull);
		let default = shape.as_ref().and_then(|s| s.default.as_ref());
		let mut steps = Vec::new();
		if check_orphans {
			steps.push(orphan_guard(table, column, &name, target, false));
		}
		steps.push(set_reference(
			table,
			column,
			&name,
			target,
			on_delete,
			admits,
			default,
			timing,
			respect_fk_checks,
		));
		if timing.deferrable && on_delete == ReferentialAction::NoAction {
			let key = KeyColumn {
				table,
				column,
				target,
				name: &name,
			};
			steps.push(deferrable_delete_event(key, timing.initially_deferred, false));
		}
		if let Some(meta) = link_meta {
			steps.push(meta);
		}
		return Ok(vec![atomically(steps)]);
	}
	let Some(shape) = shape else {
		if catalog.defers_schema_checks() {
			return Ok(Vec::new());
		}
		return Err(PlanError::UndefinedColumn(format!("{table}.{column}")));
	};
	let indexed = catalog.column_indexed(schema, table, column);
	let mut res = scalar_to_link(
		table,
		column,
		&name,
		target,
		on_delete,
		&shape,
		indexed,
		timing,
		respect_fk_checks,
		check_orphans,
	)?;
	if let Some(meta) = link_meta {
		if let Some(Expr::Block(block)) = res.last_mut() {
			block.0.push(meta);
		} else {
			res.push(meta);
		}
	}
	Ok(res)
}

/// `ALTER FIELD column ON table` that sets the `REFERENCE` and the existence `ASSERT` of a
/// foreign key and nothing else. `default` is the default of the column as a link.
#[allow(clippy::too_many_arguments)]
fn set_reference(
	table: &str,
	column: &str,
	name: &str,
	target: &str,
	action: ReferentialAction,
	admits_absence: bool,
	default: Option<&Expr>,
	timing: ConstraintTiming,
	respect_fk_checks: bool,
) -> Expr {
	let mut field = alter_column(table, column);
	let key = KeyColumn {
		table,
		column,
		target,
		name,
	};
	field.reference =
		AlterKind::Set(reference_with_timing(action, key, default, timing.deferrable));
	field.assert = AlterKind::Set(if respect_fk_checks && !timing.deferrable {
		existence_assertion_mysql(table, name, target, admits_absence)
	} else {
		existence_assertion_with_timing(table, column, name, target, admits_absence, timing)
	});
	alter(field)
}

/// The statements that convert the scalar column `column` of `table` to a link to `target`.
/// A column with a default keeps it as the link it names, and one whose default cannot be written
/// again (it reads another field) is refused. `indexed` is whether an index of the table reads
/// the column, which the narrowing then migrates no rows of.
#[allow(clippy::too_many_arguments)]
fn scalar_to_link(
	table: &str,
	column: &str,
	name: &str,
	target: &str,
	action: ReferentialAction,
	shape: &ColumnShape,
	indexed: bool,
	timing: ConstraintTiming,
	respect_fk_checks: bool,
	check_orphans: bool,
) -> Result<Vec<Expr>, PlanError> {
	let refuse = |reason: &str| {
		unsupported(format!(
			"ADD FOREIGN KEY: column \"{column}\" of \"{table}\" cannot become a link: {reason}"
		))
	};
	let Some(kind) = shape.kind.as_ref() else {
		return Err(refuse("it has no declared type"));
	};
	if !matches!(
		base_members(kind).as_slice(),
		[Kind::Int
			| Kind::I8
			| Kind::I16
			| Kind::I32
			| Kind::U8
			| Kind::U16
			| Kind::U32
			| Kind::String
			| Kind::Uuid]
	) {
		return Err(refuse("only an integer, text or uuid column can hold the key of a row"));
	}
	if shape.assert == ColumnAssert::Other {
		return Err(refuse("it has an assertion of its own"));
	}
	let not_null = !admits_absence(kind) || shape.assert == ColumnAssert::NotNull;
	let default = match (shape.has_default, &shape.default) {
		(false, _) => None,
		(true, Some(default)) => Some(link_assignment(target, default.clone(), !not_null)),
		(true, None) => return Err(refuse("it has a default")),
	};

	// Widening keeps what the column accepted and adds the link, drops any prior `REFERENCE`
	// clause that cannot coexist with a union containing non-record scalar types, and restates a
	// `NOT NULL` assertion the engine would refuse to keep over a changed type.
	let mut widen = alter_column(table, column);
	widen.kind = AlterKind::Set(Kind::either(vec![kind.clone(), link_kind(target, false)]));
	if shape.has_reference {
		widen.reference = AlterKind::Drop;
	}
	if let Some(default) = &default {
		widen.default = AlterDefault::Set(default.clone());
	}
	widen.assert = match (shape.assert, admits_absence(kind)) {
		(ColumnAssert::NotNull, true) => AlterKind::Set(not_null_assertion()),
		(ColumnAssert::NotNull, false) => AlterKind::Drop,
		(ColumnAssert::None | ColumnAssert::Other, _) => AlterKind::None,
	};

	let value = || Expr::Idiom(Idiom::field(column));
	let mut converted = link_value(target, value());
	if !not_null {
		converted = Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(
				binary(value(), BinaryOperator::Equal, Expr::Literal(Literal::Null)),
				none(),
			)],
			close: Some(converted),
		}));
	}
	let rewrite = Expr::Update(Box::new(UpdateStatement {
		what: vec![Expr::Table(TableName::from(table))],
		data: Some(Data::SetExpression(vec![surrealdb_expr::expr::data::Assignment {
			place: Idiom::field(column),
			operator: AssignOperator::Assign,
			value: converted,
		}])),
		cond: Some(Cond(binary(value(), BinaryOperator::NotEqual, none()))),
		output: Some(Output::None),
		..Default::default()
	}));

	// The rows hold links by now, so the migration keeps them, and it converts a key a row
	// still holds all the same. It is the engine's way to narrow a type over stored rows; its
	// fallback is the constant the engine requires of it, which only a value that is no key
	// reaches.
	let mut narrow = alter_column(table, column);
	narrow.kind = AlterKind::Set(link_kind(target, !not_null));
	narrow.assert = match (shape.assert, admits_absence(kind)) {
		(ColumnAssert::NotNull, true) => AlterKind::Drop,
		(ColumnAssert::NotNull | ColumnAssert::None | ColumnAssert::Other, _) => AlterKind::None,
	};
	let (using, fallback) = if not_null {
		(
			link_value(target, param("value")),
			Expr::Literal(Literal::RecordId(RecordIdLit {
				table: TableName::from(target),
				key: RecordIdKeyLit::Number(0),
			})),
		)
	} else {
		(
			Expr::IfElse(Box::new(IfelseStatement {
				exprs: vec![(
					binary(param("value"), BinaryOperator::Equal, Expr::Literal(Literal::Null)),
					none(),
				)],
				close: Some(link_value(target, param("value"))),
			})),
			none(),
		)
	};
	if !indexed {
		narrow.migrate = Some(MigrateClause {
			name: super::ddl::next_sql_migration_name("fk", column),
			using,
			fallback: Some(fallback),
		});
	}

	let mut steps = Vec::new();
	if check_orphans {
		steps.push(orphan_guard(table, column, name, target, true));
	}
	steps.push(alter(widen));
	steps.push(rewrite);
	steps.push(alter(narrow));
	steps.push(set_reference(
		table,
		column,
		name,
		target,
		action,
		!not_null,
		default.as_ref(),
		timing,
		respect_fk_checks,
	));
	if timing.deferrable && action == ReferentialAction::NoAction {
		let key = KeyColumn {
			table,
			column,
			target,
			name,
		};
		steps.push(deferrable_delete_event(key, timing.initially_deferred, false));
	}
	Ok(vec![atomically(steps)])
}
