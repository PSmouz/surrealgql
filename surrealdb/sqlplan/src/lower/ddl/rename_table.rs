//! Transactional table rename lowering for PostgreSQL (`ALTER TABLE ... RENAME TO`) and MySQL
//! (`ALTER TABLE ... RENAME [TO | AS]` and multi-pair `RENAME TABLE`).
//!
//! Each table rename executes inside one atomic transaction block:
//! 1. Validates source existence, target non-existence, absence of dependent views/materialized
//!    views, and absence of unlisted indexes.
//! 2. Creates the target table and its stored fields permissively (without `DEFAULT`, `VALUE`,
//!    `ASSERT`, or `REFERENCE`) so copying rows never triggers defaults, `ON UPDATE`, or FK checks.
//! 3. Copies every row preserving exact record IDs and rewiring any self-referencing record links.
//! 4. Applies final field clauses (`COMPUTED`, `DEFAULT`, `VALUE`, `ASSERT`, `REFERENCE`) and
//!    column metadata (`ColumnGenerated`, `ColumnCollation`, `RecordIdColumn`, `ColumnOrder`).
//! 5. Rewires every incoming foreign key (record-link and emulated) from other tables to target the
//!    new table, and rewires outgoing emulated/deferrable foreign keys.
//! 6. Recreates all indexes (plain, unique, collated, functional/expression, partial `WHERE`,
//!    exclusions, fulltext) and `CHECK` constraints under the new table name.
//! 7. Drops outgoing `REFERENCE` clauses on the old table and removes the old table (which
//!    `metadata_rows::settle` pairs with removing all old table metadata rows).
//!
//! Multi-pair MySQL `RENAME TABLE a TO tmp, b TO a, tmp TO b` lowers every pair against a
//! `StagedCatalog` in sequence and wraps all steps into one atomic block so table swaps execute
//! cleanly.

use std::collections::{HashMap, HashSet};

use surrealdb_expr::expr::data::Assignment;
use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::index_kind::Index;
use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::statements::alter::AlterKind;
use surrealdb_expr::expr::statements::define::{
	DefineDefault, DefineFieldStatement, DefineIndexStatement, DefineKind, DefineStatement,
	DefineTableStatement, MigrateClause, SqlType, SqlTypeDialect,
};
use surrealdb_expr::expr::statements::remove::{
	RemoveFieldStatement, RemoveIndexStatement, RemoveStatement, RemoveTableStatement,
};
use surrealdb_expr::expr::statements::{
	DeleteStatement, IfelseStatement, InsertStatement, SelectStatement, UpdateStatement,
};
use surrealdb_expr::expr::table_type::TableType;
use surrealdb_expr::expr::{
	AssignOperator, Cond, Data, Expr, Field, Fields, Function, FunctionCall, Idiom, Kind, Literal,
	Output, Param, Part,
};
use surrealdb_mysql::ast::stmt::QualifiedName as MyQualifiedName;
use surrealdb_mysql::index_names::{is_primary_key_index, primary_key_index_name};
use surrealdb_pgsql::ast::expr::QualifiedName as PgQualifiedName;
use surrealdb_pgsql::ast::stmt::{ConstraintTiming, ReferentialAction as PgReferentialAction};
use surrealdb_strand::{Strand, TableName};

use super::{
	check, collated_index_cols_and_exprs, column_admits_none, fulltext_analyzer, fulltext_index,
	migration_fallback_for_kind, next_sql_migration_name, not_null_assertion, null_preserving_cast,
	sql_type_to_kind, strip_null_members, table_must_exist,
};
use crate::catalog::staged::StagedCatalog;
use crate::catalog::{
	BinderCatalog, ColumnAssert, ColumnInfo, ColumnShape, ForeignKeyInfo, FulltextIndexInfo,
	GeneratedColumn, IndexInfo, ReferentialAction, RelationKind, TableSchema, metadata,
};
use crate::collation::{CollationMode, mode_of_stored};
use crate::error::PlanError;
use crate::lower::foreign_key::{
	KeyColumn, alter as alter_field, alter_column, atomically, deferrable_delete_event,
	engine_column_shape, existence_assertion_mysql, existence_assertion_with_timing,
	field_reference, field_reference_with_timing, link_kind, remove_deferrable_delete_event,
};
use crate::lower::foreign_key_emulated::{Dialect, EmulatedKey, TableInfo, lookup_index};
use crate::lower::write::{lower_mysql_expr, lower_pgsql_check_condition};

/// Lower PostgreSQL `ALTER TABLE [schema.]old RENAME TO new_unqualified`.
///
/// Returns `(expressions, resolved_new_table_name)`.
pub(super) fn lower_pgsql_rename_table(
	catalog: &dyn BinderCatalog,
	schema: Option<&str>,
	old_tbl: &str,
	new_unqualified: &str,
) -> Result<(Vec<Expr>, String), PlanError> {
	let new_tbl = match schema {
		Some(s) if s != "public" => format!("{s}.{new_unqualified}"),
		Some(_) | None => new_unqualified.to_owned(),
	};
	if metadata::is_reserved_table(&new_tbl) {
		return Err(PlanError::InsufficientPrivilege(metadata::TABLE.to_owned()));
	}
	let outcome = lower_one_rename(
		catalog,
		&RenameTableCtx {
			dialect: Dialect::PostgreSql,
			schema,
			old_tbl,
			new_tbl: &new_tbl,
			stage_as_intermediate: false,
			clear_old_in_place: false,
			target_cleared_in_place: false,
		},
		None,
	)?;
	if outcome.steps.is_empty() {
		return Ok((Vec::new(), new_tbl));
	}
	Ok((vec![atomically(outcome.steps)], new_tbl))
}

/// Lower MySQL `ALTER TABLE old RENAME [TO | AS] new_name`.
///
/// Returns `(expressions, resolved_new_table_name)`.
pub(super) fn lower_mysql_rename_table(
	catalog: &dyn BinderCatalog,
	old_tbl: &str,
	new_name: &MyQualifiedName,
) -> Result<(Vec<Expr>, String), PlanError> {
	let (_, new_tbl) = crate::namespace::resolve_mysql_table_name(&new_name.parts, Some(catalog))?;
	let outcome = lower_one_rename(
		catalog,
		&RenameTableCtx {
			dialect: Dialect::MySql,
			schema: None,
			old_tbl,
			new_tbl: &new_tbl,
			stage_as_intermediate: false,
			clear_old_in_place: false,
			target_cleared_in_place: false,
		},
		None,
	)?;
	if outcome.steps.is_empty() {
		return Ok((Vec::new(), new_tbl));
	}
	Ok((vec![atomically(outcome.steps)], new_tbl))
}

/// Lower MySQL `RENAME TABLE old1 TO new1 [, old2 TO new2 ...]` as a single atomic transaction.
pub(super) fn lower_mysql_rename_tables(
	catalog: &dyn BinderCatalog,
	pairs: &[(MyQualifiedName, MyQualifiedName)],
) -> Result<Vec<Expr>, PlanError> {
	if pairs.is_empty() {
		return Ok(Vec::new());
	}
	let mut resolved = Vec::with_capacity(pairs.len());
	for (old, new) in pairs {
		let (_, old_tbl) = crate::namespace::resolve_mysql_table_name(&old.parts, Some(catalog))?;
		let (_, new_tbl) = crate::namespace::resolve_mysql_table_name(&new.parts, Some(catalog))?;
		resolved.push((old_tbl, new_tbl));
	}

	// Touch every catalog surface for every pair before checking `defers_schema_checks()` so the
	// recording pass loads all tables, field shapes, metadata, and fulltext indexes in one shot.
	let _ = catalog.constraint_tables();
	for (old_tbl, new_tbl) in &resolved {
		let _ = catalog.get_table(None, old_tbl);
		let _ = catalog.get_table(None, new_tbl);
		let _ = catalog.column_shape(None, old_tbl, "id");
		let _ = catalog.record_id_column(None, old_tbl);
		let _ = catalog.positional_columns(None, old_tbl);
		let _ = catalog.fulltext_indexes(None, old_tbl);
	}
	if catalog.defers_schema_checks() {
		return Ok(resolved.iter().map(|(old_tbl, _)| table_must_exist(old_tbl)).collect());
	}

	let mut staged = StagedCatalog::new(catalog);
	let mut all_steps = Vec::new();
	// Intermediate staging tables hold their original SQL metadata in memory until a later pair
	// moves them to their final table name, avoiding transient index builds and `REMOVE TABLE`
	// build-state conflicts inside a swap transaction.
	let mut held: HashMap<String, HeldTable> = HashMap::new();
	// Source tables whose name is reused as the target of a later pair are cleared in place
	// instead of removed so fresh indexes on the reused table never conflict with a table-wide
	// build-state range delete in the same transaction.
	let mut cleared_in_place: HashSet<String> = HashSet::new();

	for (i, (old_tbl, new_tbl)) in resolved.iter().enumerate() {
		let later = &resolved[i + 1..];
		let stage_as_intermediate =
			later.iter().any(|(later_old, _)| same_name(Dialect::MySql, later_old, new_tbl));
		let clear_old_in_place =
			later.iter().any(|(_, later_new)| same_name(Dialect::MySql, later_new, old_tbl));
		let old_key = norm_key(Dialect::MySql, old_tbl);
		let new_key = norm_key(Dialect::MySql, new_tbl);
		let target_cleared_in_place = cleared_in_place.remove(&new_key);
		let held_source = held.remove(&old_key);

		let outcome = lower_one_rename(
			&staged,
			&RenameTableCtx {
				dialect: Dialect::MySql,
				schema: None,
				old_tbl,
				new_tbl,
				stage_as_intermediate,
				clear_old_in_place,
				target_cleared_in_place,
			},
			held_source.as_ref(),
		)?;

		let mut extra_held_updates = Vec::new();
		if !same_name(Dialect::MySql, old_tbl, new_tbl) {
			for ht in held.values_mut() {
				let mut link_updates = Vec::new();
				for fk in &mut ht.schema.foreign_keys {
					if same_name(Dialect::MySql, &fk.target_table, old_tbl) {
						new_tbl.clone_into(&mut fk.target_table);
						if !fk.is_emulated() {
							link_updates.push(Assignment {
								place: Idiom::field(fk.column.as_str()),
								operator: AssignOperator::Assign,
								value: rewrite_nullable_link_expr(new_tbl, &fk.column),
							});
						}
					}
				}
				if !link_updates.is_empty() {
					extra_held_updates.push(Expr::Update(Box::new(UpdateStatement {
						what: vec![Expr::Table(TableName::from(ht.schema.name.as_str()))],
						data: Some(Data::SetExpression(link_updates)),
						output: Some(Output::None),
						..Default::default()
					})));
				}
			}
		}

		staged.stage(&outcome.steps);
		staged.stage(&outcome.staged_extra);
		all_steps.extend(outcome.steps);
		all_steps.extend(extra_held_updates);

		if clear_old_in_place && outcome.cleared_old {
			cleared_in_place.insert(old_key);
		}
		if let Some(ht) = outcome.held_target {
			held.insert(new_key, ht);
		}
	}
	if all_steps.is_empty() {
		return Ok(Vec::new());
	}
	Ok(vec![atomically(all_steps)])
}

struct RenameTableCtx<'a> {
	dialect: Dialect,
	schema: Option<&'a str>,
	old_tbl: &'a str,
	new_tbl: &'a str,
	stage_as_intermediate: bool,
	clear_old_in_place: bool,
	target_cleared_in_place: bool,
}

/// Metadata carried in memory for an intermediate staging table inside a multi-pair MySQL
/// `RENAME TABLE` (such as `swap_tmp` in `RENAME TABLE blue TO swap_tmp, green TO blue, swap_tmp
/// TO green`).
struct HeldTable {
	schema: TableSchema,
	shapes: HashMap<String, ColumnShape>,
	fulltext_indexes: Vec<FulltextIndexInfo>,
	pos_cols: Option<Vec<String>>,
}

struct RenameStepOutcome {
	steps: Vec<Expr>,
	/// Synthetic catalog-staging statements (not emitted into the transaction) that keep
	/// `StagedCatalog` consistent when an old table is cleared in place instead of removed.
	staged_extra: Vec<Expr>,
	/// Set when `stage_as_intermediate` is true so a later pair can materialize the full schema.
	held_target: Option<HeldTable>,
	/// True when `old_tbl` was actually cleared in place by this step.
	cleared_old: bool,
}

fn norm_key(dialect: Dialect, name: &str) -> String {
	match dialect {
		Dialect::PostgreSql => name.to_owned(),
		Dialect::MySql => name.to_ascii_lowercase(),
	}
}

fn same_name(dialect: Dialect, a: &str, b: &str) -> bool {
	match dialect {
		Dialect::PostgreSql => a == b,
		Dialect::MySql => a.eq_ignore_ascii_case(b),
	}
}

fn pg_action(action: ReferentialAction) -> PgReferentialAction {
	match action {
		ReferentialAction::NoAction => PgReferentialAction::NoAction,
		ReferentialAction::Restrict => PgReferentialAction::Restrict,
		ReferentialAction::Cascade => PgReferentialAction::Cascade,
		ReferentialAction::SetNull => PgReferentialAction::SetNull,
		ReferentialAction::SetDefault => PgReferentialAction::SetDefault,
	}
}

/// Build the raw statements (without an outer `atomically(...)` wrapper) for renaming one table.
fn lower_one_rename(
	catalog: &dyn BinderCatalog,
	ctx: &RenameTableCtx<'_>,
	held_source: Option<&HeldTable>,
) -> Result<RenameStepOutcome, PlanError> {
	let all_tables = catalog.constraint_tables();
	let _ = catalog.get_table(ctx.schema, ctx.old_tbl);
	let _ = catalog.get_table(ctx.schema, ctx.new_tbl);
	let _ = catalog.column_shape(ctx.schema, ctx.old_tbl, "id");
	let _ = catalog.record_id_column(ctx.schema, ctx.old_tbl);
	let _ = catalog.positional_columns(ctx.schema, ctx.old_tbl);
	let fulltext_indexes = match held_source {
		Some(ht) => ht.fulltext_indexes.clone(),
		None => catalog.fulltext_indexes(ctx.schema, ctx.old_tbl),
	};

	if catalog.defers_schema_checks() {
		return Ok(RenameStepOutcome {
			steps: vec![table_must_exist(ctx.old_tbl)],
			staged_extra: Vec::new(),
			held_target: None,
			cleared_old: false,
		});
	}

	let Some(listed) = held_source
		.map(|ht| ht.schema.clone())
		.or_else(|| {
			all_tables.iter().find(|t| same_name(ctx.dialect, &t.name, ctx.old_tbl)).cloned()
		})
		.or_else(|| catalog.get_table(ctx.schema, ctx.old_tbl))
	else {
		return Ok(RenameStepOutcome {
			steps: vec![table_must_exist(ctx.old_tbl)],
			staged_extra: Vec::new(),
			held_target: None,
			cleared_old: false,
		});
	};
	let old_tbl = listed.name.as_str();
	let new_tbl = ctx.new_tbl;

	if listed.kind() != RelationKind::Table {
		return Err(PlanError::WrongObjectType(format!("\"{old_tbl}\" is not a table")));
	}

	// Identity rename: PostgreSQL refuses with 42P07; MySQL treats it as a no-op once table
	// existence is verified.
	if same_name(ctx.dialect, old_tbl, new_tbl) {
		return match ctx.dialect {
			Dialect::PostgreSql => Err(PlanError::DuplicateTable(new_tbl.to_owned())),
			Dialect::MySql => Ok(RenameStepOutcome {
				steps: vec![table_must_exist(old_tbl)],
				staged_extra: Vec::new(),
				held_target: None,
				cleared_old: false,
			}),
		};
	}

	// Refuse renaming onto an existing relation.
	if all_tables.iter().any(|t| same_name(ctx.dialect, &t.name, new_tbl)) {
		return Err(PlanError::DuplicateTable(new_tbl.to_owned()));
	}

	// Refuse renaming a table that a view or materialized view depends on.
	for other in &all_tables {
		if other.view_over.iter().any(|src| same_name(ctx.dialect, src, old_tbl)) {
			return Err(PlanError::UnsupportedStatement(format!(
				"cannot rename table \"{old_tbl}\" because view \"{}\" depends on it",
				other.name
			)));
		}
	}

	// Refuse when an unlisted index (such as an HNSW vector or spatial index) cannot be
	// reconstructed from SQL catalog metadata.
	if let Some(unlisted) = listed.unlisted_indexes.first() {
		return Err(PlanError::UnsupportedStatement(format!(
			"cannot rename table \"{old_tbl}\": drop index \"{}\" first",
			unlisted.name
		)));
	}

	let current_rid =
		listed.record_id_column.clone().or_else(|| catalog.record_id_column(ctx.schema, old_tbl));
	let pos_cols = match held_source {
		Some(ht) => ht.pos_cols.clone(),
		None => catalog.positional_columns(ctx.schema, old_tbl),
	};

	let mut steps = Vec::new();
	steps.push(table_must_exist(old_tbl));

	// Build a post-rename `TableSchema` for re-lowering generated expressions and CHECKs (and for
	// passing forward in `HeldTable` when staging an intermediate swap target).
	let mut renamed_schema = listed.clone();
	new_tbl.clone_into(&mut renamed_schema.name);
	for fk in &mut renamed_schema.foreign_keys {
		if same_name(ctx.dialect, &fk.target_table, old_tbl) {
			new_tbl.clone_into(&mut fk.target_table);
		}
	}

	let define_kind = || {
		if ctx.target_cleared_in_place {
			DefineKind::Overwrite
		} else {
			DefineKind::Default
		}
	};

	// Fast path for intermediate staging targets inside a multi-pair MySQL `RENAME TABLE`
	// (e.g. `blue TO swap_tmp` before `swap_tmp TO green`): create `new_tbl` as a bare SCHEMALESS
	// table with zero indexes, copy rows, rewire incoming FKs, clear/remove `old_tbl`, and carry
	// the full SQL metadata in memory to the pair that materializes the final table.
	if ctx.stage_as_intermediate {
		let mut shapes = HashMap::new();
		let mut virtual_stored_names = Vec::new();
		let mut self_link_stored_names = Vec::new();

		for col in &listed.columns {
			let is_rid = match current_rid.as_deref() {
				Some(pk) => same_name(ctx.dialect, pk, &col.name),
				None => same_name(ctx.dialect, &col.name, "id"),
			};
			let stored_name = if is_rid {
				"id"
			} else {
				col.name.as_str()
			};
			if let Some(shape) = held_source
				.and_then(|ht| ht.shapes.get(stored_name).cloned())
				.or_else(|| engine_column_shape(catalog, old_tbl, stored_name))
			{
				shapes.insert(stored_name.to_owned(), shape);
			}
			let is_virtual = col
				.generated
				.as_ref()
				.or_else(|| {
					held_source.and_then(|ht| {
						ht.schema
							.columns
							.iter()
							.find(|c| same_name(ctx.dialect, &c.name, &col.name))
							.and_then(|c| c.generated.as_ref())
					})
				})
				.is_some_and(|m| m.mode == metadata::GeneratedColumnMode::Virtual)
				|| catalog
					.column_generated(ctx.schema, old_tbl, &col.name)
					.is_some_and(|m| m.mode == metadata::GeneratedColumnMode::Virtual);
			if is_virtual {
				virtual_stored_names.push(stored_name.to_owned());
			} else if listed.foreign_keys.iter().any(|fk| {
				!fk.is_emulated()
					&& same_name(ctx.dialect, &fk.column, &col.name)
					&& same_name(ctx.dialect, &fk.target_table, old_tbl)
			}) {
				self_link_stored_names.push(stored_name.to_owned());
			}
		}

		// Carry composite PK index renames into `renamed_schema` so the final pair still recognizes
		// the primary key index name.
		let renamed_index_infos: Vec<IndexInfo> = listed
			.indexes
			.iter()
			.map(|idx| IndexInfo {
				name: renamed_index_name(ctx.dialect, old_tbl, new_tbl, idx),
				columns: idx.columns.clone(),
				unique: idx.unique,
				key_exprs: idx.key_exprs.clone(),
				predicate: idx.predicate.clone(),
			})
			.collect();
		renamed_schema.indexes.clone_from(&renamed_index_infos);

		steps.push(Expr::Define(Box::new(DefineStatement::Table(DefineTableStatement {
			name: Expr::Table(TableName::from(new_tbl)),
			full: false,
			table_type: TableType::Normal,
			kind: define_kind(),
			..Default::default()
		}))));
		steps.push(build_row_copy_insert(
			old_tbl,
			new_tbl,
			&virtual_stored_names,
			&self_link_stored_names,
		));

		let new_table_info = build_table_info(
			catalog,
			old_tbl,
			&renamed_schema,
			current_rid.as_deref(),
			&renamed_index_infos,
		);
		for other in &all_tables {
			if same_name(ctx.dialect, &other.name, old_tbl) {
				continue;
			}
			let incoming_links: Vec<&ForeignKeyInfo> = other
				.foreign_keys
				.iter()
				.filter(|fk| !fk.is_emulated() && same_name(ctx.dialect, &fk.target_table, old_tbl))
				.collect();
			if !incoming_links.is_empty() {
				steps.extend(rewire_incoming_record_links(
					catalog,
					ctx,
					other,
					&incoming_links,
					old_tbl,
					new_tbl,
				));
			}
			for fk in other
				.foreign_keys
				.iter()
				.filter(|fk| fk.is_emulated() && same_name(ctx.dialect, &fk.target_table, old_tbl))
			{
				steps.extend(EmulatedKey::of_info(&other.name, fk).removal(true));
				let mut updated = EmulatedKey::of_info(&other.name, fk);
				new_tbl.clone_into(&mut updated.target);
				updated.respect_fk_checks = ctx.dialect == Dialect::MySql;
				let child_info = TableInfo::listed(catalog, &other.name);
				updated.bind_tables(child_info.as_ref(), Some(&new_table_info));
				steps.extend(updated.definitions(false));
			}
		}

		if held_source.is_none() {
			for fk in listed.foreign_keys.iter().filter(|fk| fk.is_emulated()) {
				steps.extend(EmulatedKey::of_info(old_tbl, fk).removal(true));
			}
			for fk in listed.foreign_keys.iter().filter(|fk| !fk.is_emulated()) {
				if fk.deferrable && fk.on_delete == ReferentialAction::NoAction {
					steps.push(remove_deferrable_delete_event(
						old_tbl,
						&fk.constraint_name(old_tbl),
						&fk.target_table,
					));
				}
				let mut drop_ref = alter_column(old_tbl, &fk.column);
				drop_ref.reference = AlterKind::Drop;
				drop_ref.assert = AlterKind::Drop;
				steps.push(alter_field(drop_ref));
			}
		}

		let (staged_extra, cleared_old) = finalize_old_table(
			&mut steps,
			ctx,
			old_tbl,
			&listed,
			current_rid.as_deref(),
			&fulltext_indexes,
			held_source.is_none(),
		);
		return Ok(RenameStepOutcome {
			steps,
			staged_extra,
			held_target: Some(HeldTable {
				schema: renamed_schema,
				shapes,
				fulltext_indexes,
				pos_cols,
			}),
			cleared_old,
		});
	}

	// 1. Define the target table and its table-level SQL metadata (`RecordIdColumn`,
	//    `ColumnOrder`).
	let tbl_comment = listed
		.comment
		.as_ref()
		.filter(|c| !c.is_empty())
		.map_or(Expr::Literal(Literal::None), |c| {
			Expr::Literal(Literal::String(Strand::from(c.as_str())))
		});
	let define_table = DefineTableStatement {
		name: Expr::Table(TableName::from(new_tbl)),
		full: true,
		table_type: TableType::Normal,
		comment: tbl_comment,
		kind: define_kind(),
		..Default::default()
	};
	steps.push(Expr::Define(Box::new(DefineStatement::Table(define_table))));

	if let Some(rid_col) = &current_rid {
		steps.push(metadata::put(
			&metadata::Key::table(new_tbl),
			&metadata::Row::RecordIdColumn {
				column: rid_col.clone(),
			},
		));
	}
	if let Some(cols) = pos_cols {
		steps.push(metadata::put(
			&metadata::Key::column_order(new_tbl),
			&metadata::Row::ColumnOrder {
				columns: cols,
			},
		));
	}
	if let Some(pk_name) = &listed.primary_key_name {
		steps.push(metadata::put(
			&metadata::Key::primary_key(new_tbl),
			&metadata::Row::PrimaryKeyName {
				name: pk_name.clone(),
			},
		));
	}
	let sec = &listed.security;
	if sec.rls_enabled || sec.rls_forced || sec.acl_enforced {
		steps.push(metadata::put(
			&metadata::Key::rls(new_tbl),
			&metadata::Row::TableRls {
				enabled: sec.rls_enabled,
				forced: sec.rls_forced,
				acl_enforced: sec.acl_enforced,
			},
		));
	}
	for g in &sec.grants {
		steps.push(metadata::put(
			&metadata::Key::grant(new_tbl, &g.grantee),
			&metadata::Row::TableGrant {
				privileges: g.privileges.clone(),
				column_privileges: g.column_privileges.clone(),
			},
		));
	}
	for p in &sec.policies {
		steps.push(metadata::put(
			&metadata::Key::policy(new_tbl, &p.name),
			&metadata::Row::RlsPolicy {
				permissive: p.permissive,
				command: p.command.clone(),
				roles: p.roles.clone(),
				using_expr: p.using_expr.clone(),
				check_expr: p.check_expr.clone(),
			},
		));
	}

	// 2. Phase A: plan each column and emit permissive `DEFINE FIELD` definitions for stored
	//    columns (type/sql_type/comment only — no DEFAULT/VALUE/ASSERT/REFERENCE yet so row copy
	//    cannot trigger defaults, ON UPDATE timestamps, or FK/self-FK assertions).
	let mut column_plans: Vec<ColumnCopyPlan<'_>> = Vec::with_capacity(listed.columns.len());
	let mut virtual_stored_names: Vec<String> = Vec::new();
	let mut self_link_stored_names: Vec<String> = Vec::new();

	for col in &listed.columns {
		let is_rid = match current_rid.as_deref() {
			Some(pk) => same_name(ctx.dialect, pk, &col.name),
			None => same_name(ctx.dialect, &col.name, "id"),
		};
		let stored_name = if is_rid {
			"id"
		} else {
			col.name.as_str()
		};
		let shape = held_source
			.and_then(|ht| ht.shapes.get(stored_name).cloned())
			.or_else(|| engine_column_shape(catalog, old_tbl, stored_name));
		let gen_meta = col
			.generated
			.clone()
			.or_else(|| catalog.column_generated(ctx.schema, old_tbl, &col.name));
		let collation = col
			.collation
			.clone()
			.or_else(|| catalog.column_collation(ctx.schema, old_tbl, &col.name));
		let link_fk = listed
			.foreign_keys
			.iter()
			.find(|fk| !fk.is_emulated() && same_name(ctx.dialect, &fk.column, &col.name));
		let is_self_link =
			link_fk.is_some_and(|fk| same_name(ctx.dialect, &fk.target_table, old_tbl));
		let is_virtual =
			gen_meta.as_ref().is_some_and(|m| m.mode == metadata::GeneratedColumnMode::Virtual);

		let final_kind = if let Some(fk) = link_fk {
			let target = if is_self_link {
				new_tbl
			} else {
				fk.target_table.as_str()
			};
			let nullable = shape
				.as_ref()
				.and_then(|s| s.kind.as_ref())
				.map_or(col.is_nullable, |k| column_admits_none(k, catalog));
			Some(link_kind(target, nullable))
		} else {
			shape.as_ref().and_then(|s| s.kind.clone()).or_else(|| {
				col.data_type.as_deref().map(|dt| {
					let base = sql_type_to_kind(crate::SqlType::from_name(dt));
					if col.is_nullable && !matches!(base, Kind::Any) {
						Kind::either(vec![Kind::None, Kind::Null, base])
					} else {
						base
					}
				})
			})
		};

		let sql_type = col.declared.as_ref().map(|d| SqlType {
			dialect: match ctx.dialect {
				Dialect::PostgreSql => SqlTypeDialect::PostgreSql,
				Dialect::MySql => SqlTypeDialect::MySql,
			},
			text: d.canonical_text(),
		});

		let comment = col
			.comment
			.as_ref()
			.filter(|c| !c.is_empty())
			.map_or(Expr::Literal(Literal::None), |c| {
				Expr::Literal(Literal::String(Strand::from(c.as_str())))
			});

		if is_virtual {
			virtual_stored_names.push(stored_name.to_owned());
		} else {
			if is_self_link {
				self_link_stored_names.push(stored_name.to_owned());
			}
			// Emit Phase A field definition without DEFAULT/VALUE/ASSERT/REFERENCE.
			let phase_a_def = DefineFieldStatement {
				name: Expr::Idiom(Idiom::field(stored_name)),
				what: Expr::Table(TableName::from(new_tbl)),
				field_kind: final_kind.clone(),
				kind: define_kind(),
				sql_type: sql_type.clone(),
				comment: comment.clone(),
				..Default::default()
			};
			steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(phase_a_def)))));
		}

		column_plans.push(ColumnCopyPlan {
			col,
			stored_name,
			shape,
			gen_meta,
			collation,
			link_fk,
			is_self_link,
			is_virtual,
			final_kind,
			sql_type,
			comment,
		});
	}

	// Build renamed `IndexInfo` list (with composite PK index renamed) so emulated FKs, CHECK
	// re-lowering, and index recreation agree on index names.
	let renamed_indexes: Vec<(String, &IndexInfo)> = listed
		.indexes
		.iter()
		.map(|idx| (renamed_index_name(ctx.dialect, old_tbl, new_tbl, idx), idx))
		.collect();
	let renamed_index_infos: Vec<IndexInfo> = renamed_indexes
		.iter()
		.map(|(new_name, idx)| IndexInfo {
			name: new_name.clone(),
			columns: idx.columns.clone(),
			unique: idx.unique,
			key_exprs: idx.key_exprs.clone(),
			predicate: idx.predicate.clone(),
		})
		.collect();
	renamed_schema.indexes.clone_from(&renamed_index_infos);

	// Define all indexes (plain, unique, collated, expression, partial, exclusions, fulltext)
	// before the row copy so brand-new tables build them inline and reused tables schedule a fresh
	// post-commit build with a new index id.
	for (new_idx_name, idx) in &renamed_indexes {
		let def = recreate_index_statement(
			new_tbl,
			new_idx_name,
			idx,
			&listed,
			current_rid.as_deref(),
			ctx.dialect,
		)?;
		steps.push(Expr::Define(Box::new(DefineStatement::Index(def))));
		if let Some(excl) = listed.exclusions.iter().find(|e| e.name == idx.name) {
			steps.push(metadata::put(
				&metadata::Key::index(new_tbl, new_idx_name),
				&metadata::Row::Exclusion {
					method: excl.method.clone(),
				},
			));
		}
		if let Some(meta) = listed.index_meta.get(&idx.name) {
			steps.push(metadata::put(
				&metadata::Key::index_meta(new_tbl, new_idx_name),
				&metadata::Row::IndexMeta {
					method: meta.method.clone(),
					options: meta.options.clone(),
					column_options: meta.column_options.clone(),
					opclasses: meta.opclasses.clone(),
					key_sql: meta.key_sql.clone(),
					where_sql: meta.where_sql.clone(),
					is_unique_constraint: meta.is_unique_constraint,
				},
			));
		}
	}
	if !fulltext_indexes.is_empty() {
		steps.extend(recreate_fulltext_indexes(new_tbl, &fulltext_indexes));
	}
	for sp in &listed.spatial_indexes {
		steps.push(super::spatial_index(
			new_tbl,
			&sp.name,
			&sp.column,
			current_rid.as_deref(),
			&DefineKind::Default,
		));
	}

	// 3. Phase B: copy every row from `old_tbl` into `new_tbl`, preserving exact record IDs and
	//    rewriting any self-referencing record-link columns to point at `new_tbl`.
	steps.push(build_row_copy_insert(
		old_tbl,
		new_tbl,
		&virtual_stored_names,
		&self_link_stored_names,
	));

	// 4. Phase C: apply final `COMPUTED` / `DEFAULT` / `VALUE` / `ASSERT` / `REFERENCE` clauses and
	//    persist column-level generated and collation metadata on `new_tbl`.
	let renamed_cat = RenamedTableCatalog {
		inner: catalog,
		old_name: old_tbl,
		table: &renamed_schema,
		held_shapes: held_source.map(|ht| &ht.shapes),
	};
	// The default collation a MySQL table declared for its string columns goes with it.
	if let Some(collation) =
		catalog.column_collation(ctx.schema, old_tbl, metadata::TABLE_COLLATION_COLUMN)
	{
		steps.push(metadata::put(
			&metadata::Key::table_collation(new_tbl),
			&metadata::Row::ColumnCollation {
				collation,
			},
		));
	}
	for plan in &column_plans {
		if plan.is_virtual {
			if let Some(meta) = &plan.gen_meta
				&& let Some(expr_sql) = &meta.expression
			{
				let lowered = lower_generated_expr(&renamed_cat, ctx, new_tbl, expr_sql)?;
				let base_kind = plan.final_kind.as_ref().map(strip_null_members);
				let typed = match base_kind {
					Some(k) if !matches!(k, Kind::Any) => null_preserving_cast(k, lowered, false),
					Some(_) | None => lowered,
				};
				let def = DefineFieldStatement {
					name: Expr::Idiom(Idiom::field(plan.stored_name)),
					what: Expr::Table(TableName::from(new_tbl)),
					field_kind: plan.final_kind.clone(),
					kind: define_kind(),
					computed: Some(typed),
					sql_type: plan.sql_type.clone(),
					comment: plan.comment.clone(),
					..Default::default()
				};
				steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(def)))));
			}
		} else {
			let stored_gen_value = if let Some(meta) = &plan.gen_meta
				&& meta.mode == metadata::GeneratedColumnMode::Stored
				&& let Some(expr_sql) = &meta.expression
			{
				let lowered = lower_generated_expr(&renamed_cat, ctx, new_tbl, expr_sql)?;
				let base_kind = plan.final_kind.as_ref().map(strip_null_members);
				Some(match base_kind {
					Some(k) if !matches!(k, Kind::Any) => null_preserving_cast(k, lowered, false),
					Some(_) | None => lowered,
				})
			} else {
				None
			};

			let default = match plan.shape.as_ref().and_then(|s| s.default.clone()) {
				Some(expr) => DefineDefault::Set(expr),
				None => {
					if let Some(ref seq) = plan.col.sequence {
						DefineDefault::Set(Expr::FunctionCall(Box::new(FunctionCall {
							receiver: Function::Normal("sequence::nextval".to_owned()),
							arguments: vec![Expr::Literal(Literal::String(Strand::from(
								seq.as_str(),
							)))],
						})))
					} else {
						match &plan.col.default {
							Some(crate::column_default::ColumnDefault::RandomUuid) => {
								DefineDefault::Set(Expr::FunctionCall(Box::new(FunctionCall {
									receiver: Function::Normal("rand::uuid::v4".to_owned()),
									arguments: Vec::new(),
								})))
							}
							Some(crate::column_default::ColumnDefault::OsspRandomUuid) => {
								DefineDefault::Set(crate::column_default::ossp_uuid_v4_default())
							}
							_ => DefineDefault::None,
						}
					}
				}
			};

			let on_update_value = plan
				.shape
				.as_ref()
				.and_then(|s| s.on_update)
				.or(plan.col.on_update)
				.map(|precision| crate::on_update::value_clause(plan.stored_name, precision));

			let final_value = stored_gen_value.or(on_update_value);

			let final_reference = plan.link_fk.map(|fk| {
				let target = if plan.is_self_link {
					new_tbl
				} else {
					fk.target_table.as_str()
				};
				let name = fk.constraint_name(new_tbl);
				let key = KeyColumn {
					table: new_tbl,
					column: plan.stored_name,
					target,
					name: &name,
				};
				match ctx.dialect {
					Dialect::PostgreSql => field_reference_with_timing(
						pg_action(fk.on_delete),
						key,
						&default,
						fk.deferrable,
					),
					Dialect::MySql => field_reference(pg_action(fk.on_delete), key, &default),
				}
			});

			let final_assert = if let Some(fk) = plan.link_fk {
				let target = if plan.is_self_link {
					new_tbl
				} else {
					fk.target_table.as_str()
				};
				let name = fk.constraint_name(new_tbl);
				let nullable = plan
					.final_kind
					.as_ref()
					.map_or(plan.col.is_nullable, |k| column_admits_none(k, catalog));
				let timing = ConstraintTiming {
					deferrable: fk.deferrable,
					initially_deferred: fk.initially_deferred,
				};
				Some(match ctx.dialect {
					Dialect::PostgreSql => existence_assertion_with_timing(
						new_tbl,
						plan.stored_name,
						&name,
						target,
						nullable,
						timing,
					),
					Dialect::MySql => existence_assertion_mysql(new_tbl, &name, target, nullable),
				})
			} else if plan.shape.as_ref().is_some_and(|s| s.assert == ColumnAssert::NotNull) {
				Some(not_null_assertion())
			} else {
				None
			};

			let needs_overwrite = !matches!(default, DefineDefault::None)
				|| final_value.is_some()
				|| final_reference.is_some()
				|| final_assert.is_some();
			if needs_overwrite {
				let overwrite = DefineFieldStatement {
					name: Expr::Idiom(Idiom::field(plan.stored_name)),
					what: Expr::Table(TableName::from(new_tbl)),
					field_kind: plan.final_kind.clone(),
					kind: DefineKind::Overwrite,
					default,
					value: final_value,
					assert: final_assert,
					reference: final_reference,
					sql_type: plan.sql_type.clone(),
					comment: plan.comment.clone(),
					..Default::default()
				};
				steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(overwrite)))));
			}

			if let Some(fk) = plan.link_fk
				&& fk.deferrable
				&& fk.on_delete == ReferentialAction::NoAction
			{
				let target = if plan.is_self_link {
					new_tbl
				} else {
					fk.target_table.as_str()
				};
				let name = fk.constraint_name(new_tbl);
				let key = KeyColumn {
					table: new_tbl,
					column: plan.stored_name,
					target,
					name: &name,
				};
				steps.push(deferrable_delete_event(key, fk.initially_deferred, false));
			}
		}

		if let Some(meta) = &plan.gen_meta {
			steps.push(metadata::put(
				&metadata::Key::field(new_tbl, &plan.col.name),
				&metadata::Row::ColumnGenerated {
					mode: meta.mode,
					expression: meta.expression.clone(),
					identity: meta.identity.clone(),
				},
			));
		}
		if let Some(collation) = &plan.collation {
			steps.push(metadata::put(
				&metadata::Key::collation(new_tbl, &plan.col.name),
				&metadata::Row::ColumnCollation {
					collation: collation.clone(),
				},
			));
		}
	}

	let new_table_info = build_table_info(
		catalog,
		old_tbl,
		&renamed_schema,
		current_rid.as_deref(),
		&renamed_index_infos,
	);

	// 5. Phase D: rewire every incoming FK from other tables pointing at `old_tbl` to target
	//    `new_tbl`.
	for other in &all_tables {
		if same_name(ctx.dialect, &other.name, old_tbl) {
			continue;
		}
		let incoming_links: Vec<&ForeignKeyInfo> = other
			.foreign_keys
			.iter()
			.filter(|fk| !fk.is_emulated() && same_name(ctx.dialect, &fk.target_table, old_tbl))
			.collect();
		if !incoming_links.is_empty() {
			steps.extend(rewire_incoming_record_links(
				catalog,
				ctx,
				other,
				&incoming_links,
				old_tbl,
				new_tbl,
			));
		}
		for fk in other
			.foreign_keys
			.iter()
			.filter(|fk| fk.is_emulated() && same_name(ctx.dialect, &fk.target_table, old_tbl))
		{
			steps.extend(EmulatedKey::of_info(&other.name, fk).removal(true));
			let mut updated = EmulatedKey::of_info(&other.name, fk);
			new_tbl.clone_into(&mut updated.target);
			updated.respect_fk_checks = ctx.dialect == Dialect::MySql;
			let child_info = TableInfo::listed(catalog, &other.name);
			updated.bind_tables(child_info.as_ref(), Some(&new_table_info));
			steps.extend(updated.definitions(false));
		}
	}

	// 6. Phase E: drop old outgoing emulated FKs, old deferrable delete events, and old outgoing
	//    `REFERENCE` clauses on `old_tbl`; recreate outgoing emulated FKs on `new_tbl`.
	for fk in listed.foreign_keys.iter().filter(|fk| fk.is_emulated()) {
		if held_source.is_none() {
			steps.extend(EmulatedKey::of_info(old_tbl, fk).removal(true));
		}
		let mut updated = EmulatedKey::of_info(old_tbl, fk);
		new_tbl.clone_into(&mut updated.table);
		if same_name(ctx.dialect, &updated.target, old_tbl) {
			new_tbl.clone_into(&mut updated.target);
		}
		updated.respect_fk_checks = ctx.dialect == Dialect::MySql;
		let target_info = if same_name(ctx.dialect, &updated.target, new_tbl) {
			Some(new_table_info.clone())
		} else {
			TableInfo::listed(catalog, &updated.target)
		};
		updated.bind_tables(Some(&new_table_info), target_info.as_ref());
		let listed_idx = (ctx.dialect == Dialect::MySql).then_some(updated.name.as_str());
		steps.extend(lookup_index(&updated, &renamed_index_infos, listed_idx, false));
		steps.extend(updated.definitions(false));
	}
	if held_source.is_none() {
		for fk in listed.foreign_keys.iter().filter(|fk| !fk.is_emulated()) {
			if fk.deferrable && fk.on_delete == ReferentialAction::NoAction {
				steps.push(remove_deferrable_delete_event(
					old_tbl,
					&fk.constraint_name(old_tbl),
					&fk.target_table,
				));
			}
			let mut drop_ref = alter_column(old_tbl, &fk.column);
			drop_ref.reference = AlterKind::Drop;
			drop_ref.assert = AlterKind::Drop;
			steps.push(alter_field(drop_ref));
		}
	}

	// 7. Phase F: recreate CHECK constraints on `new_tbl`.
	steps.extend(recreate_checks(&renamed_cat, ctx, &renamed_schema)?);

	// 8. Phase G: remove or clear `old_tbl`.
	let (staged_extra, cleared_old) = finalize_old_table(
		&mut steps,
		ctx,
		old_tbl,
		&listed,
		current_rid.as_deref(),
		&fulltext_indexes,
		held_source.is_none(),
	);

	Ok(RenameStepOutcome {
		steps,
		staged_extra,
		held_target: None,
		cleared_old,
	})
}

/// Either `REMOVE TABLE old_tbl` (when the name is not reused by a later pair) or clear it in
/// place (dropping CHECK events, indexes, rows, fields, and SQL metadata while leaving the table
/// definition intact for a later `DEFINE TABLE OVERWRITE` in the same transaction).
fn finalize_old_table(
	steps: &mut Vec<Expr>,
	ctx: &RenameTableCtx<'_>,
	old_tbl: &str,
	listed: &TableSchema,
	current_rid: Option<&str>,
	fulltext_indexes: &[FulltextIndexInfo],
	had_schema: bool,
) -> (Vec<Expr>, bool) {
	let remove_stmt = Expr::Remove(Box::new(RemoveStatement::Table(RemoveTableStatement {
		name: Expr::Table(TableName::from(old_tbl)),
		if_exists: false,
		expunge: false,
	})));
	if !ctx.clear_old_in_place {
		steps.push(remove_stmt);
		return (Vec::new(), false);
	}

	if had_schema {
		for chk in &listed.checks {
			steps.push(check::remove_event(old_tbl, &chk.name, true));
		}
		for idx in &listed.indexes {
			steps.push(Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
				name: Expr::Idiom(Idiom::field(idx.name.as_str())),
				what: Expr::Table(TableName::from(old_tbl)),
				if_exists: true,
			}))));
		}
		for ft in fulltext_indexes {
			for member in &ft.members {
				steps.push(Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
					name: Expr::Idiom(Idiom::field(member.as_str())),
					what: Expr::Table(TableName::from(old_tbl)),
					if_exists: true,
				}))));
			}
		}
	}

	steps.push(Expr::Delete(Box::new(DeleteStatement {
		what: vec![Expr::Table(TableName::from(old_tbl))],
		output: Some(Output::None),
		..Default::default()
	})));

	if had_schema {
		for col in &listed.columns {
			let is_rid = match current_rid {
				Some(pk) => same_name(ctx.dialect, pk, &col.name),
				None => same_name(ctx.dialect, &col.name, "id"),
			};
			if !is_rid {
				steps.push(Expr::Remove(Box::new(RemoveStatement::Field(RemoveFieldStatement {
					name: Expr::Idiom(Idiom::field(col.name.as_str())),
					table_name: Expr::Table(TableName::from(old_tbl)),
					if_exists: true,
				}))));
			}
		}
		// Reset `id` permissively so a later pair reusing `old_tbl` can redefine it with any type.
		steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(
			DefineFieldStatement {
				name: Expr::Idiom(Idiom::field("id")),
				what: Expr::Table(TableName::from(old_tbl)),
				field_kind: Some(Kind::Any),
				kind: DefineKind::Overwrite,
				..Default::default()
			},
		)))));
		steps.push(metadata::remove_table(old_tbl));
	}

	// Tell `StagedCatalog` that `old_tbl` is logically free for subsequent pairs without emitting
	// `REMOVE TABLE` into the live transaction.
	(vec![remove_stmt], true)
}

struct ColumnCopyPlan<'a> {
	col: &'a ColumnInfo,
	stored_name: &'a str,
	shape: Option<ColumnShape>,
	gen_meta: Option<GeneratedColumn>,
	collation: Option<String>,
	link_fk: Option<&'a ForeignKeyInfo>,
	is_self_link: bool,
	is_virtual: bool,
	final_kind: Option<Kind>,
	sql_type: Option<SqlType>,
	comment: Expr,
}

/// Build `INSERT INTO new_tbl (SELECT * [OMIT virtuals], type::record('new_tbl', record::id(id))
/// AS id [, ...] FROM old_tbl) RETURN NONE`.
fn build_row_copy_insert(
	old_tbl: &str,
	new_tbl: &str,
	virtual_stored_names: &[String],
	self_link_stored_names: &[String],
) -> Expr {
	let mut fields = vec![
		Field::All,
		Field::Single(Selector {
			expr: rewrite_record_id_expr(new_tbl, Expr::Idiom(Idiom::field("id"))),
			alias: Some(Idiom::field("id")),
		}),
	];
	for col in self_link_stored_names {
		fields.push(Field::Single(Selector {
			expr: rewrite_nullable_link_expr(new_tbl, col),
			alias: Some(Idiom::field(col.as_str())),
		}));
	}
	let omit: Vec<Expr> =
		virtual_stored_names.iter().map(|c| Expr::Idiom(Idiom::field(c.as_str()))).collect();
	let select = Expr::Select(Box::new(SelectStatement {
		fields: Fields::Select(fields),
		omit,
		only: false,
		what: vec![Expr::Table(TableName::from(old_tbl))],
		with: None,
		cond: None,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	}));
	Expr::Insert(Box::new(InsertStatement {
		into: Some(Expr::Table(TableName::from(new_tbl))),
		data: Data::SingleExpression(select),
		ignore: false,
		update: None,
		output: Some(Output::None),
		timeout: Expr::Literal(Literal::None),
		relation: false,
	}))
}

/// `type::record(<target>, record::id(<expr>))`
fn rewrite_record_id_expr(target: &str, expr: Expr) -> Expr {
	let rec_id = Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("record::id".to_owned()),
		arguments: vec![expr],
	}));
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal("type::record".to_owned()),
		arguments: vec![Expr::Literal(Literal::String(Strand::from(target))), rec_id],
	}))
}

/// `IF <col> != NONE AND <col> != NULL THEN type::record(<target>, record::id(<col>)) ELSE <col>
/// END`
fn rewrite_nullable_link_expr(target: &str, col: &str) -> Expr {
	let field = || Expr::Idiom(Idiom::field(col));
	let present = Expr::Binary {
		left: Box::new(Expr::Binary {
			left: Box::new(field()),
			op: BinaryOperator::NotEqual,
			right: Box::new(Expr::Literal(Literal::None)),
		}),
		op: BinaryOperator::And,
		right: Box::new(Expr::Binary {
			left: Box::new(field()),
			op: BinaryOperator::NotEqual,
			right: Box::new(Expr::Literal(Literal::Null)),
		}),
	};
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(present, rewrite_record_id_expr(target, field()))],
		close: Some(field()),
	}))
}

/// Rewire incoming record-link FKs on `child` targeting `old_tbl` so they reference `new_tbl`.
fn rewire_incoming_record_links(
	catalog: &dyn BinderCatalog,
	ctx: &RenameTableCtx<'_>,
	child: &TableSchema,
	incoming_links: &[&ForeignKeyInfo],
	old_tbl: &str,
	new_tbl: &str,
) -> Vec<Expr> {
	let child_tbl = child.name.as_str();
	let mut steps = Vec::new();

	// 1. Remove old deferrable delete events and widen each incoming link field.
	for fk in incoming_links {
		if fk.deferrable && fk.on_delete == ReferentialAction::NoAction {
			steps.push(remove_deferrable_delete_event(
				child_tbl,
				&fk.constraint_name(child_tbl),
				old_tbl,
			));
		}
		let mut widen = alter_column(child_tbl, &fk.column);
		widen.kind = AlterKind::Set(Kind::Any);
		widen.reference = AlterKind::Drop;
		widen.assert = AlterKind::Drop;
		steps.push(alter_field(widen));
	}

	// 2. Suspend any `ON UPDATE CURRENT_TIMESTAMP` clauses on `child` while rewriting link values.
	let on_update_cols: Vec<(String, u8)> = child
		.columns
		.iter()
		.filter_map(|col| {
			let precision = col.on_update.or_else(|| {
				engine_column_shape(catalog, child_tbl, &col.name).and_then(|s| s.on_update)
			})?;
			Some((col.name.clone(), precision))
		})
		.collect();
	for (col_name, _) in &on_update_cols {
		let mut drop_val = alter_column(child_tbl, col_name);
		drop_val.value = AlterKind::Drop;
		steps.push(alter_field(drop_val));
	}

	// 3. Rewrite all incoming link columns on `child` in one `UPDATE`.
	let assignments: Vec<Assignment> = incoming_links
		.iter()
		.map(|fk| Assignment {
			place: Idiom::field(fk.column.as_str()),
			operator: AssignOperator::Assign,
			value: rewrite_nullable_link_expr(new_tbl, &fk.column),
		})
		.collect();
	steps.push(Expr::Update(Box::new(UpdateStatement {
		what: vec![Expr::Table(TableName::from(child_tbl))],
		data: Some(Data::SetExpression(assignments)),
		output: Some(Output::None),
		..Default::default()
	})));

	// 4. Restore any suspended `ON UPDATE` clauses on `child`.
	for (col_name, precision) in &on_update_cols {
		let mut restore_val = alter_column(child_tbl, col_name);
		restore_val.value = AlterKind::Set(crate::on_update::value_clause(col_name, *precision));
		steps.push(alter_field(restore_val));
	}

	// 5. Narrow each incoming link column to `record<new_tbl>` (or nullable) and attach the rewired
	//    `REFERENCE` + `ASSERT` + optional deferrable delete event.
	for fk in incoming_links {
		let col_info = child.columns.iter().find(|c| same_name(ctx.dialect, &c.name, &fk.column));
		let nullable = col_info.is_none_or(|c| c.is_nullable);
		let new_kind = link_kind(new_tbl, nullable);
		let indexed = child
			.indexes
			.iter()
			.any(|idx| idx.columns.iter().any(|c| same_name(ctx.dialect, c, &fk.column)));
		let mut narrow = alter_column(child_tbl, &fk.column);
		narrow.kind = AlterKind::Set(new_kind.clone());
		if !indexed {
			narrow.migrate = Some(MigrateClause {
				name: next_sql_migration_name("rename_tbl", &fk.column),
				using: Expr::Param(Param::from(Strand::from("value"))),
				fallback: Some(migration_fallback_for_kind(&new_kind, catalog)),
			});
		}
		steps.push(alter_field(narrow));

		let name = fk.constraint_name(child_tbl);
		let key = KeyColumn {
			table: child_tbl,
			column: &fk.column,
			target: new_tbl,
			name: &name,
		};
		let default = engine_column_shape(catalog, child_tbl, &fk.column)
			.and_then(|s| s.default)
			.map_or(DefineDefault::None, DefineDefault::Set);
		let reference = match ctx.dialect {
			Dialect::PostgreSql => {
				field_reference_with_timing(pg_action(fk.on_delete), key, &default, fk.deferrable)
			}
			Dialect::MySql => field_reference(pg_action(fk.on_delete), key, &default),
		};
		let timing = ConstraintTiming {
			deferrable: fk.deferrable,
			initially_deferred: fk.initially_deferred,
		};
		let assert = match ctx.dialect {
			Dialect::PostgreSql => existence_assertion_with_timing(
				child_tbl, &fk.column, &name, new_tbl, nullable, timing,
			),
			Dialect::MySql => existence_assertion_mysql(child_tbl, &name, new_tbl, nullable),
		};
		let mut attach = alter_column(child_tbl, &fk.column);
		attach.reference = AlterKind::Set(reference);
		attach.assert = AlterKind::Set(assert);
		steps.push(alter_field(attach));

		if fk.deferrable && fk.on_delete == ReferentialAction::NoAction {
			steps.push(deferrable_delete_event(key, fk.initially_deferred, false));
		}
	}

	steps
}

/// Rename composite primary-key index names (`{old}_{cols}_pk` -> `{new}_{cols}_pk`) so PG
/// `pg_constraint` and MySQL `SHOW INDEX` continue to recognize the primary key on `new_tbl`; keep
/// all other index names intact.
fn renamed_index_name(dialect: Dialect, old_tbl: &str, new_tbl: &str, idx: &IndexInfo) -> String {
	if idx.unique && !idx.has_exprs() && !idx.is_partial() && !idx.columns.is_empty() {
		match dialect {
			Dialect::MySql
				if is_primary_key_index(old_tbl, &idx.name, idx.unique, &idx.columns) =>
			{
				return primary_key_index_name(new_tbl, &idx.columns);
			}
			Dialect::PostgreSql => {
				let old_prefix = old_tbl.replace('.', "_");
				let stem = idx.columns.join("_");
				if idx.name == format!("{old_prefix}_{stem}_pk") {
					let new_prefix = new_tbl.replace('.', "_");
					return format!("{new_prefix}_{stem}_pk");
				}
			}
			Dialect::MySql => {}
		}
	}
	idx.name.clone()
}

fn column_collation_mode(
	listed: &TableSchema,
	dialect: Dialect,
	col_name: &str,
) -> Option<CollationMode> {
	let col = listed.columns.iter().find(|c| same_name(dialect, &c.name, col_name))?;
	col.collation.as_deref().and_then(mode_of_stored).or_else(|| {
		col.declared
			.as_ref()
			.is_some_and(|d| d.canonical_text().eq_ignore_ascii_case("citext"))
			.then_some(CollationMode::AsCi)
	})
}

pub(super) fn recreate_index_statement(
	new_tbl: &str,
	new_idx_name: &str,
	idx: &IndexInfo,
	listed: &TableSchema,
	current_rid: Option<&str>,
	dialect: Dialect,
) -> Result<DefineIndexStatement, PlanError> {
	let (cols, key_exprs) = if idx.has_exprs() {
		let mut cols = Vec::with_capacity(idx.columns.len());
		let mut exprs = Vec::with_capacity(idx.columns.len());
		for (i, col) in idx.columns.iter().enumerate() {
			if let Some(expr_text) = idx.key_exprs.get(i).and_then(Option::as_ref) {
				let parsed = surrealdb_expr::parser::expr(expr_text).map_err(|e| {
					PlanError::Custom(format!(
						"failed to parse index expression '{expr_text}' during table rename: {e}"
					))
				})?;
				cols.push(Expr::Idiom(Idiom(vec![Part::Field(Strand::from("_"))])));
				exprs.push(Some(parsed));
			} else {
				let (mut c, mut ke) =
					collated_index_cols_and_exprs(&[col.as_str()], current_rid, |c_name| {
						column_collation_mode(listed, dialect, c_name)
					});
				if let Some(col_expr) = c.pop() {
					cols.push(col_expr);
				}
				exprs.push(ke.pop().flatten());
			}
		}
		if !exprs.iter().any(Option::is_some) {
			exprs.clear();
		}
		(cols, exprs)
	} else {
		let col_refs: Vec<&str> = idx.columns.iter().map(String::as_str).collect();
		collated_index_cols_and_exprs(&col_refs, current_rid, |c_name| {
			column_collation_mode(listed, dialect, c_name)
		})
	};

	let where_cond = match &idx.predicate {
		Some(pred_text) => {
			let parsed = surrealdb_expr::parser::expr(pred_text).map_err(|e| {
				PlanError::Custom(format!(
					"failed to parse partial index predicate '{pred_text}' during table rename: {e}"
				))
			})?;
			Some(Cond(parsed))
		}
		None => None,
	};

	Ok(DefineIndexStatement {
		name: Expr::Idiom(Idiom::field(new_idx_name)),
		what: Expr::Table(TableName::from(new_tbl)),
		cols,
		key_exprs,
		where_cond,
		index: if idx.unique {
			Index::Uniq {
				nulls_not_distinct: false,
			}
		} else {
			Index::Idx
		},
		kind: DefineKind::Default,
		..Default::default()
	})
}

fn recreate_fulltext_indexes(new_tbl: &str, fulltext_indexes: &[FulltextIndexInfo]) -> Vec<Expr> {
	let mut steps = vec![fulltext_analyzer()];
	for ft in fulltext_indexes {
		let refs: Vec<&str> = ft.columns.iter().map(String::as_str).collect();
		steps.push(fulltext_index(new_tbl, &ft.name, &refs, &DefineKind::Default));
	}
	steps
}

fn recreate_checks(
	renamed_cat: &dyn BinderCatalog,
	ctx: &RenameTableCtx<'_>,
	renamed_schema: &TableSchema,
) -> Result<Vec<Expr>, PlanError> {
	if renamed_schema.checks.is_empty() {
		return Ok(Vec::new());
	}
	let new_tbl = renamed_schema.name.as_str();
	let mut stmts = Vec::new();
	for chk in &renamed_schema.checks {
		let body_sql = chk
			.definition
			.strip_prefix("CHECK (")
			.and_then(|s| s.strip_suffix(')'))
			.unwrap_or(&chk.definition);
		match ctx.dialect {
			Dialect::PostgreSql => {
				let expr = surrealdb_pgsql::parse_expr(body_sql).map_err(|e| {
					PlanError::Custom(format!(
						"failed to parse CHECK constraint '{}' during table rename: {e}",
						chk.name
					))
				})?;
				let rel =
					PgQualifiedName::single(new_tbl.to_owned(), surrealdb_pgsql::Span::empty(0));
				let lowered = check::lower_renamed_pg(
					renamed_cat,
					&rel,
					ctx.schema,
					renamed_schema,
					&chk.name,
					&expr,
				)?;
				stmts.push(check::define_event(new_tbl, &lowered, false));
				stmts.push(check::put_row(new_tbl, &lowered));
			}
			Dialect::MySql => {
				let expr = surrealdb_mysql::parse_expr(body_sql).map_err(|e| {
					PlanError::Custom(format!(
						"failed to parse CHECK constraint '{}' during table rename: {e}",
						chk.name
					))
				})?;
				let lowered = check::lower_mysql_check(new_tbl, Some(&chk.name), &expr, &[])?;
				stmts.push(check::define_mysql_event(new_tbl, &lowered, false));
				stmts.push(check::put_row(new_tbl, &lowered));
			}
		}
	}
	Ok(stmts)
}

fn lower_generated_expr(
	renamed_cat: &dyn BinderCatalog,
	ctx: &RenameTableCtx<'_>,
	new_tbl: &str,
	expr_sql: &str,
) -> Result<Expr, PlanError> {
	match ctx.dialect {
		Dialect::PostgreSql => {
			let expr = surrealdb_pgsql::parse_expr(expr_sql).map_err(|e| {
				PlanError::Custom(format!(
					"failed to parse generated expression '{expr_sql}' during table rename: {e}"
				))
			})?;
			let rel = PgQualifiedName::single(new_tbl.to_owned(), surrealdb_pgsql::Span::empty(0));
			lower_pgsql_check_condition(
				&expr,
				&rel,
				ctx.schema.map(str::to_owned),
				new_tbl,
				renamed_cat,
			)
		}
		Dialect::MySql => {
			let expr = surrealdb_mysql::parse_expr(expr_sql).map_err(|e| {
				PlanError::Custom(format!(
					"failed to parse generated expression '{expr_sql}' during table rename: {e}"
				))
			})?;
			lower_mysql_expr(&expr)
		}
	}
}

fn build_table_info(
	catalog: &dyn BinderCatalog,
	old_tbl: &str,
	schema: &TableSchema,
	record_id_col: Option<&str>,
	indexes: &[IndexInfo],
) -> TableInfo {
	let families =
		TableInfo::listed(catalog, old_tbl).map(|info| info.families).unwrap_or_default();
	let columns = schema.columns.iter().map(|c| c.name.clone()).collect();
	let links = schema
		.foreign_keys
		.iter()
		.filter(|fk| !fk.is_emulated())
		.map(|fk| (fk.column.clone(), fk.target_table.clone()))
		.collect();
	TableInfo {
		columns,
		families,
		links,
		indexes: indexes.to_vec(),
		record_id_column: record_id_col.map(str::to_owned),
	}
}

/// Overlay catalog presenting `table` under its new name (and hiding `old_name`) while re-lowering
/// `CHECK` constraints and generated expressions for the renamed table.
struct RenamedTableCatalog<'a> {
	inner: &'a dyn BinderCatalog,
	old_name: &'a str,
	table: &'a TableSchema,
	held_shapes: Option<&'a HashMap<String, ColumnShape>>,
}

impl BinderCatalog for RenamedTableCatalog<'_> {
	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		if name == self.table.name {
			Some(self.table.clone())
		} else if name == self.old_name {
			None
		} else {
			self.inner.get_table(schema, name)
		}
	}

	fn record_id_column(&self, schema: Option<&str>, table: &str) -> Option<String> {
		if table == self.table.name {
			self.table.record_id_column.clone()
		} else {
			self.inner.record_id_column(schema, table)
		}
	}

	fn column_shape(&self, schema: Option<&str>, table: &str, column: &str) -> Option<ColumnShape> {
		if table == self.table.name {
			self.held_shapes
				.and_then(|shapes| shapes.get(column).cloned())
				.or_else(|| self.inner.column_shape(schema, self.old_name, column))
		} else {
			self.inner.column_shape(schema, table, column)
		}
	}

	fn column_collation(&self, schema: Option<&str>, table: &str, column: &str) -> Option<String> {
		if table == self.table.name {
			self.table
				.find_column(column, false)
				.or_else(|| self.table.find_column(column, true))
				.and_then(|c| c.collation.clone())
		} else {
			self.inner.column_collation(schema, table, column)
		}
	}

	fn enum_type(&self, name: &str) -> Option<crate::catalog::EnumType> {
		self.inner.enum_type(name)
	}

	fn domain_type(&self, name: &str) -> Option<crate::catalog::DomainType> {
		self.inner.domain_type(name)
	}

	fn composite_type(&self, name: &str) -> Option<crate::catalog::CompositeType> {
		self.inner.composite_type(name)
	}
}
