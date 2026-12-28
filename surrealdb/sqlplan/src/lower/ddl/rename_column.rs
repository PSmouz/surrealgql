//! Column rename lowering for PostgreSQL (`ALTER TABLE ... RENAME COLUMN`) and MySQL
//! (`ALTER TABLE ... RENAME COLUMN` and `ALTER TABLE ... CHANGE [COLUMN]`).
//!
//! Renaming the record-ID primary key column (`record_id_column` or `"id"`) is an O(1)
//! metadata-only update on `Row::RecordIdColumn` plus constraint/metadata rewiring with zero row
//! rewrites. Renaming a regular stored column executes transactionally inside one atomic block:
//! drops dependent constraints and indexes, defines the new column permissively, copies existing
//! row values while clearing the old field, removes the old field, tightens the new column to its
//! target type/constraints, and recreates every affected index, exclusion, fulltext index,
//! `CHECK` constraint, and foreign key (outgoing and incoming) over the new column name.

use surrealdb_expr::expr::data::Assignment;
use surrealdb_expr::expr::index_kind::Index;
use surrealdb_expr::expr::statements::UpdateStatement;
use surrealdb_expr::expr::statements::alter::{AlterDefault, AlterFieldStatement, AlterKind};
use surrealdb_expr::expr::statements::define::{
	DefineDefault, DefineFieldStatement, DefineIndexStatement, DefineKind, DefineStatement,
	MigrateClause, SqlType, SqlTypeDialect,
};
use surrealdb_expr::expr::statements::remove::{
	RemoveFieldStatement, RemoveIndexStatement, RemoveStatement,
};
use surrealdb_expr::expr::{AssignOperator, Data, Expr, Idiom, Kind, Literal, Output, Param};
use surrealdb_mysql::ToMySql;
use surrealdb_mysql::ast::stmt::{
	ColumnDef as MyColumnDef, GeneratedStorage as MyGeneratedStorage,
};
use surrealdb_pgsql::ToPgSql;
use surrealdb_pgsql::ast::expr::QualifiedName;
use surrealdb_pgsql::ast::stmt::{ConstraintTiming, ReferentialAction as PgReferentialAction};
use surrealdb_strand::{Strand, TableName};

use super::{
	check, check_mysql_set_limit, column_admits_none, column_must_exist, fulltext_analyzer,
	fulltext_index, key_column_kind, lower_mysql_default, map_mysql_type,
	migration_fallback_for_kind, mysql_alter_column_unique, mysql_declared_type,
	mysql_on_update_value, next_sql_migration_name, not_null_assertion, null_preserving_cast,
	strip_null_members, table_must_exist, unsupported_ddl,
};
use crate::catalog::checks::CheckInfo;
use crate::catalog::{
	BinderCatalog, ColumnAssert, ColumnInfo, ColumnShape, ForeignKeyInfo, GeneratedColumn,
	IndexInfo, ReferentialAction, TableSchema, metadata,
};
use crate::error::PlanError;
use crate::lower::foreign_key::{
	KeyColumn, alter as alter_field, alter_column, atomically, deferrable_delete_event,
	engine_column_shape, existence_assertion_mysql, existence_assertion_with_timing,
	field_reference, field_reference_with_timing, link_kind, null_rows_guard,
	remove_deferrable_delete_event,
};
use crate::lower::foreign_key_emulated::{
	ColumnChange, Dialect, EmulatedKey, TableInfo, family_of, lookup_index, lower_column_change,
};
use crate::lower::write::{lower_mysql_expr, lower_pgsql_check_condition};

/// Lower PostgreSQL `ALTER TABLE <table> RENAME [COLUMN] <old_name> TO <new_name>`.
pub(super) fn lower_pgsql_rename_column(
	catalog: &dyn BinderCatalog,
	relation: &QualifiedName,
	schema: Option<&str>,
	tbl_name: &str,
	old_name: &str,
	new_name: &str,
) -> Result<Vec<Expr>, PlanError> {
	let ctx = RenameContext {
		dialect: Dialect::PostgreSql,
		relation: Some(relation),
		schema,
		tbl_name,
		old_name,
		new_name,
		mysql_new_def: None,
	};
	lower_rename(catalog, &ctx)
}

/// Lower MySQL `ALTER TABLE <table> RENAME COLUMN <old_name> TO <new_name>` (`mysql_new_def` is
/// `None`) or `ALTER TABLE <table> CHANGE [COLUMN] <old_name> <new_def>` (`mysql_new_def` is
/// `Some(new_def)` when renaming to a different column name).
pub(super) fn lower_mysql_rename_column(
	catalog: &dyn BinderCatalog,
	tbl_name: &str,
	old_name: &str,
	new_name: &str,
	mysql_new_def: Option<&MyColumnDef>,
) -> Result<Vec<Expr>, PlanError> {
	let ctx = RenameContext {
		dialect: Dialect::MySql,
		relation: None,
		schema: None,
		tbl_name,
		old_name,
		new_name,
		mysql_new_def,
	};
	lower_rename(catalog, &ctx)
}

struct RenameContext<'a> {
	dialect: Dialect,
	relation: Option<&'a QualifiedName>,
	schema: Option<&'a str>,
	tbl_name: &'a str,
	old_name: &'a str,
	new_name: &'a str,
	mysql_new_def: Option<&'a MyColumnDef>,
}

fn same_col(dialect: Dialect, a: &str, b: &str) -> bool {
	match dialect {
		Dialect::PostgreSql => a == b,
		Dialect::MySql => a.eq_ignore_ascii_case(b),
	}
}

fn is_id_name(dialect: Dialect, name: &str) -> bool {
	same_col(dialect, name, "id")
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

fn lower_rename(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
) -> Result<Vec<Expr>, PlanError> {
	// Touch every catalog surface before inspecting `defers_schema_checks()` so a recording pass
	// loads all tables, field shapes, declared types, generated metadata, record-id columns, and
	// fulltext indexes before pass 2 runs.
	let all_tables = catalog.constraint_tables();
	let _ = catalog.column_shape(ctx.schema, ctx.tbl_name, ctx.old_name);
	let _ = catalog.column_shape(ctx.schema, ctx.tbl_name, "id");
	let _ = catalog.column_sql_type(ctx.schema, ctx.tbl_name, ctx.old_name);
	let _ = catalog.column_generated(ctx.schema, ctx.tbl_name, ctx.old_name);
	let _ = catalog.column_collation(ctx.schema, ctx.tbl_name, ctx.old_name);
	let _ = catalog.record_id_column(ctx.schema, ctx.tbl_name);
	let _ = catalog.positional_columns(ctx.schema, ctx.tbl_name);
	let _ = catalog.enum_type("");
	let fulltext_indexes = catalog.fulltext_indexes(ctx.schema, ctx.tbl_name);

	if catalog.defers_schema_checks() {
		return Ok(vec![table_must_exist(ctx.tbl_name)]);
	}

	let Some(listed) = all_tables
		.iter()
		.find(|t| t.name == ctx.tbl_name)
		.cloned()
		.or_else(|| catalog.get_table(ctx.schema, ctx.tbl_name))
	else {
		return Ok(vec![
			table_must_exist(ctx.tbl_name),
			column_must_exist(ctx.tbl_name, ctx.old_name),
		]);
	};

	let Some(old_col) =
		listed.columns.iter().find(|c| same_col(ctx.dialect, &c.name, ctx.old_name))
	else {
		return Err(PlanError::UndefinedColumn(ctx.old_name.to_owned()));
	};
	let old_col_name = old_col.name.as_str();

	// Identity rename with no MySQL column redefinition is a no-op once column existence is
	// verified.
	if same_col(ctx.dialect, old_col_name, ctx.new_name) && ctx.mysql_new_def.is_none() {
		return Ok(Vec::new());
	}

	// Refuse renaming onto an existing distinct column.
	if listed.columns.iter().any(|c| {
		!same_col(ctx.dialect, &c.name, old_col_name)
			&& same_col(ctx.dialect, &c.name, ctx.new_name)
	}) {
		return Err(PlanError::DuplicateColumn(ctx.new_name.to_owned()));
	}

	// Refuse renaming a column that a view or materialized view depends on, since SurrealDB views
	// store SurrealQL referencing the field by name.
	for other in &all_tables {
		if other.view_over.iter().any(|src| src == ctx.tbl_name) {
			let reads_col = match &other.view_reads {
				Some(reads) => {
					!reads.complete
						|| reads.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name))
				}
				None => true,
			};
			if reads_col {
				return Err(PlanError::UnsupportedStatement(format!(
					"cannot rename column \"{old_col_name}\" of table \"{}\" because view \"{}\" depends on it",
					ctx.tbl_name, other.name
				)));
			}
		}
	}

	let current_rid = listed
		.record_id_column
		.clone()
		.or_else(|| catalog.record_id_column(ctx.schema, ctx.tbl_name));
	let is_record_id_pk = match current_rid.as_deref() {
		Some(pk) => same_col(ctx.dialect, pk, old_col_name),
		None => is_id_name(ctx.dialect, old_col_name),
	};

	if !is_record_id_pk && is_id_name(ctx.dialect, ctx.new_name) {
		return Err(PlanError::UnsupportedStatement(format!(
			"cannot rename non-primary-key column \"{old_col_name}\" of \"{}\" to \"{}\": \
			 SurrealDB reserves \"id\" for the record key",
			ctx.tbl_name, ctx.new_name
		)));
	}

	// Check if any unlisted index (such as an HNSW vector index or spatial index) reads this
	// column.
	if !is_record_id_pk
		&& let Some(unlisted) = listed.unlisted_indexes.iter().find(|idx| {
			idx.columns
				.as_ref()
				.is_some_and(|cols| cols.iter().any(|c| same_col(ctx.dialect, c, old_col_name)))
		}) {
		return Err(PlanError::UnsupportedStatement(format!(
			"cannot rename column \"{old_col_name}\" of \"{}\": drop index \"{}\" first",
			ctx.tbl_name, unlisted.name
		)));
	}

	if is_record_id_pk {
		return lower_rename_record_id_pk(catalog, ctx, &listed, old_col, &all_tables);
	}

	lower_rename_stored_column(
		catalog,
		ctx,
		&listed,
		old_col,
		&all_tables,
		&fulltext_indexes,
		current_rid.as_deref(),
	)
}

/// Update the persisted `Row::ColumnOrder` in place when renaming a column.
fn rename_column_order_step(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	old_col_name: &str,
) -> Option<Expr> {
	let mut cols = catalog.positional_columns(ctx.schema, ctx.tbl_name)?;
	let slot = cols.iter_mut().find(|c| same_col(ctx.dialect, c, old_col_name))?;
	ctx.new_name.clone_into(slot);
	Some(metadata::put(
		&metadata::Key::column_order(ctx.tbl_name),
		&metadata::Row::ColumnOrder {
			columns: cols,
		},
	))
}

/// O(1) metadata-only rename for a primary-key column backed directly by SurrealDB's record `id`.
fn lower_rename_record_id_pk(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	listed: &TableSchema,
	old_col: &ColumnInfo,
	all_tables: &[TableSchema],
) -> Result<Vec<Expr>, PlanError> {
	let old_col_name = old_col.name.as_str();
	let mut steps = Vec::new();

	// If MySQL `CHANGE COLUMN` also alters the PK column definition, update the `id` field.
	if let Some(col_def) = ctx.mysql_new_def {
		steps.extend(mysql_redefine_record_id_field(catalog, ctx.tbl_name, old_col, col_def)?);
	}

	// Update `Row::RecordIdColumn` metadata: absent means `"id"`, present names the custom PK
	// column.
	if is_id_name(ctx.dialect, ctx.new_name) {
		steps.push(metadata::remove(&metadata::Key::table(ctx.tbl_name)));
	} else {
		steps.push(metadata::put(
			&metadata::Key::table(ctx.tbl_name),
			&metadata::Row::RecordIdColumn {
				column: ctx.new_name.to_owned(),
			},
		));
	}

	// Move column-level generated/identity metadata if present.
	let gen_meta = old_col
		.generated
		.clone()
		.or_else(|| catalog.column_generated(ctx.schema, ctx.tbl_name, old_col_name));
	if let Some(gen_col) = gen_meta {
		steps.push(metadata::remove(&metadata::Key::field(ctx.tbl_name, old_col_name)));
		steps.push(metadata::put(
			&metadata::Key::field(ctx.tbl_name, ctx.new_name),
			&metadata::Row::ColumnGenerated {
				mode: gen_col.mode,
				expression: gen_col.expression,
				identity: gen_col.identity,
			},
		));
	}
	let coll_meta = old_col
		.collation
		.clone()
		.or_else(|| catalog.column_collation(ctx.schema, ctx.tbl_name, old_col_name));
	if let Some(collation) = coll_meta {
		steps.push(metadata::remove(&metadata::Key::collation(ctx.tbl_name, old_col_name)));
		steps.push(metadata::put(
			&metadata::Key::collation(ctx.tbl_name, ctx.new_name),
			&metadata::Row::ColumnCollation {
				collation,
			},
		));
	}

	let new_rid = (!is_id_name(ctx.dialect, ctx.new_name)).then(|| ctx.new_name.to_owned());

	// Rewire any CHECK constraints on `tbl_name` referencing the renamed PK column.
	steps.extend(rewire_checks(catalog, ctx, listed, old_col_name, new_rid.clone(), None)?);

	// Rewire any outgoing or incoming emulated FKs referencing the renamed PK column.
	steps.extend(rewire_emulated_fks(
		catalog,
		ctx,
		listed,
		all_tables,
		old_col_name,
		new_rid.as_deref(),
		&listed.indexes,
	));

	// Rewire any sibling generated columns on `tbl_name` whose SQL expression reads `old_col_name`.
	steps.extend(rewire_dependent_generated_columns(catalog, ctx, listed, old_col_name)?);

	if let Some(step) = rename_column_order_step(catalog, ctx, old_col_name) {
		steps.push(step);
	}

	Ok(vec![atomically(steps)])
}

/// Update SurrealDB's `id` field definition when MySQL `CHANGE COLUMN` renames a record-ID PK
/// column and also supplies a new type/default/comment.
fn mysql_redefine_record_id_field(
	catalog: &dyn BinderCatalog,
	tbl_name: &str,
	old_col: &ColumnInfo,
	col_def: &MyColumnDef,
) -> Result<Vec<Expr>, PlanError> {
	check_mysql_set_limit(&col_def.data_type)?;
	let base_kind = key_column_kind("id", map_mysql_type(&col_def.data_type));
	let shape = engine_column_shape(catalog, tbl_name, "id");
	let mut field = DefineFieldStatement {
		name: Expr::Idiom(Idiom::field("id")),
		what: Expr::Table(TableName::from(tbl_name)),
		field_kind: Some(base_kind),
		kind: DefineKind::Overwrite,
		sql_type: Some(mysql_declared_type(&col_def.data_type)?),
		comment: col_def
			.comment
			.as_ref()
			.filter(|c| !c.is_empty())
			.map_or(Expr::Literal(Literal::None), |c| {
				Expr::Literal(Literal::String(Strand::from(c.as_str())))
			}),
		..Default::default()
	};
	let mut out = Vec::new();
	if col_def.auto_increment {
		if let Some(existing_default) = shape.and_then(|s| s.default) {
			field.default = DefineDefault::Set(existing_default);
		} else if old_col.sequence.is_none() {
			let (seq, def) = super::column_sequence(tbl_name, "id", true);
			out.push(seq);
			field.default = def;
		}
	} else if let Some(default) = &col_def.default {
		field.default = DefineDefault::Set(lower_mysql_default(
			default,
			col_def.default_parenthesized,
			&col_def.name,
			&col_def.data_type,
		)?);
	}
	out.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field)))));
	Ok(out)
}

/// Transactional rename for a regular stored (or generated) column.
fn lower_rename_stored_column(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	listed: &TableSchema,
	old_col: &ColumnInfo,
	all_tables: &[TableSchema],
	fulltext_indexes: &[crate::catalog::FulltextIndexInfo],
	current_rid: Option<&str>,
) -> Result<Vec<Expr>, PlanError> {
	let old_col_name = old_col.name.as_str();
	let tbl_name = ctx.tbl_name;

	// For MySQL `CHANGE COLUMN`, enforce emulated-FK column family compatibility before touching
	// anything.
	if let Some(col_def) = ctx.mysql_new_def {
		let _ = lower_column_change(
			catalog,
			Dialect::MySql,
			tbl_name,
			old_col_name,
			ColumnChange::Retype(family_of(&map_mysql_type(&col_def.data_type))),
		)?;
	}

	let shape = engine_column_shape(catalog, tbl_name, old_col_name);
	let gen_meta = old_col
		.generated
		.clone()
		.or_else(|| catalog.column_generated(ctx.schema, tbl_name, old_col_name));

	let link_fk = listed
		.foreign_keys
		.iter()
		.find(|fk| !fk.is_emulated() && same_col(ctx.dialect, &fk.column, old_col_name));

	let affected_indexes: Vec<&IndexInfo> = listed
		.indexes
		.iter()
		.filter(|idx| idx.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name)))
		.collect();

	let affected_fulltext: Vec<&crate::catalog::FulltextIndexInfo> = fulltext_indexes
		.iter()
		.filter(|ft| ft.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name)))
		.collect();

	let affected_spatial: Vec<&crate::catalog::SpatialIndexInfo> = listed
		.spatial_indexes
		.iter()
		.filter(|sp| same_col(ctx.dialect, &sp.column, old_col_name))
		.collect();

	let affected_checks: Vec<&CheckInfo> = listed
		.checks
		.iter()
		.filter(|chk| chk.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name)))
		.collect();

	let outgoing_emulated: Vec<&ForeignKeyInfo> = listed
		.foreign_keys
		.iter()
		.filter(|fk| {
			fk.is_emulated() && fk.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name))
		})
		.collect();

	let incoming_emulated: Vec<(&TableSchema, &ForeignKeyInfo)> = all_tables
		.iter()
		.flat_map(|t| {
			t.foreign_keys.iter().filter_map(move |fk| {
				(fk.is_emulated()
					&& fk.target_table == tbl_name
					&& fk.target_columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name)))
				.then_some((t, fk))
			})
		})
		.collect();

	// Build the final target definition for `new_name` and determine how to copy data from `old`.
	let plan =
		build_new_field_plan(catalog, ctx, old_col, shape.as_ref(), gen_meta.as_ref(), link_fk)?;

	let mut steps = Vec::new();
	steps.push(column_must_exist(tbl_name, old_col_name));

	// 1. Drop dependent events and indexes referencing `old_col_name` before rewriting rows or
	//    removing `old_col_name`.
	for chk in &affected_checks {
		steps.push(check::remove_event(tbl_name, &chk.name, true));
	}
	for fk in &outgoing_emulated {
		steps.extend(EmulatedKey::of_info(tbl_name, fk).removal(true));
	}
	for (child_tbl, fk) in &incoming_emulated {
		steps.extend(EmulatedKey::of_info(&child_tbl.name, fk).removal(true));
	}
	if let Some(fk) = link_fk
		&& fk.deferrable
		&& fk.on_delete == ReferentialAction::NoAction
	{
		steps.push(remove_deferrable_delete_event(
			tbl_name,
			&fk.constraint_name(tbl_name),
			&fk.target_table,
		));
	}
	for idx in &affected_indexes {
		steps.push(Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
			name: Expr::Idiom(Idiom::field(idx.name.as_str())),
			what: Expr::Table(TableName::from(tbl_name)),
			if_exists: true,
		}))));
	}
	for ft in &affected_fulltext {
		for member in &ft.members {
			steps.push(Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
				name: Expr::Idiom(Idiom::field(member.as_str())),
				what: Expr::Table(TableName::from(tbl_name)),
				if_exists: true,
			}))));
		}
	}
	for sp in &affected_spatial {
		steps.push(Expr::Remove(Box::new(RemoveStatement::Index(RemoveIndexStatement {
			name: Expr::Idiom(Idiom::field(sp.name.as_str())),
			what: Expr::Table(TableName::from(tbl_name)),
			if_exists: true,
		}))));
	}

	// 2. Define `new_name`, copy existing values from `old_col_name` while scrubbing
	//    `old_col_name`, remove `old_col_name`, and tighten `new_name` to its final constraints.
	steps.extend(plan.pre_steps);
	if plan.is_virtual {
		steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(plan.initial_define)))));
		steps.push(Expr::Remove(Box::new(RemoveStatement::Field(RemoveFieldStatement {
			name: Expr::Idiom(Idiom::field(old_col_name)),
			table_name: Expr::Table(TableName::from(tbl_name)),
			if_exists: false,
		}))));
	} else {
		steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(plan.initial_define)))));

		// Widen `old_col_name` so clearing `old_col_name = NONE` never trips its old `NOT NULL`,
		// `ASSERT`, `REFERENCE`, or `ON UPDATE` clauses.
		let mut widen_old = alter_column(tbl_name, old_col_name);
		widen_old.kind = AlterKind::Set(Kind::Any);
		widen_old.sql_type = AlterKind::Drop;
		widen_old.assert = AlterKind::Drop;
		widen_old.reference = AlterKind::Drop;
		widen_old.value = AlterKind::Drop;
		widen_old.default = AlterDefault::Drop;
		steps.push(alter_field(widen_old));

		// Suspend sibling `ON UPDATE CURRENT_TIMESTAMP` `VALUE` clauses across the schema-rewrite
		// UPDATE so renaming another column does not clobber existing timestamps.
		let sibling_on_update: Vec<(String, u8)> = listed
			.columns
			.iter()
			.filter(|col| !same_col(ctx.dialect, &col.name, old_col_name))
			.filter_map(|col| {
				let precision = col.on_update.or_else(|| {
					engine_column_shape(catalog, tbl_name, &col.name).and_then(|s| s.on_update)
				})?;
				Some((col.name.clone(), precision))
			})
			.collect();
		for (col_name, _) in &sibling_on_update {
			let mut drop_val = alter_column(tbl_name, col_name);
			drop_val.value = AlterKind::Drop;
			steps.push(alter_field(drop_val));
		}

		// Copy data from `old_col_name` into `new_name` and clear `old_col_name` on every row.
		let mut assignments = Vec::new();
		if let Some(copy_expr) = plan.copy_expr {
			assignments.push(Assignment {
				place: Idiom::field(ctx.new_name),
				operator: AssignOperator::Assign,
				value: copy_expr,
			});
		}
		assignments.push(Assignment {
			place: Idiom::field(old_col_name),
			operator: AssignOperator::Assign,
			value: Expr::Literal(Literal::None),
		});
		steps.push(Expr::Update(Box::new(UpdateStatement {
			what: vec![Expr::Table(TableName::from(tbl_name))],
			data: Some(Data::SetExpression(assignments)),
			output: Some(Output::None),
			..Default::default()
		})));

		for (col_name, precision) in &sibling_on_update {
			let mut restore_val = alter_column(tbl_name, col_name);
			restore_val.value =
				AlterKind::Set(crate::on_update::value_clause(col_name, *precision));
			steps.push(alter_field(restore_val));
		}

		// Remove the old field definition (which `metadata_rows::settle` pairs with removing its
		// `__sql_metadata` field row).
		steps.push(Expr::Remove(Box::new(RemoveStatement::Field(RemoveFieldStatement {
			name: Expr::Idiom(Idiom::field(old_col_name)),
			table_name: Expr::Table(TableName::from(tbl_name)),
			if_exists: false,
		}))));

		// If MySQL `CHANGE COLUMN` tightened a nullable column to `NOT NULL`, reject rows holding
		// NULL before applying the strict kind / assertion.
		if plan.check_null_rows {
			let msg = match ctx.dialect {
				Dialect::PostgreSql => format!(
					"column \"{}\" of relation \"{tbl_name}\" contains null values",
					ctx.new_name
				),
				Dialect::MySql => format!("Column '{}' cannot be null", ctx.new_name),
			};
			steps.push(null_rows_guard(tbl_name, ctx.new_name, &msg));
		}

		if let Some(tighten) = plan.tighten_alter {
			steps.push(alter_field(tighten));
		}
		if let Some(overwrite) = plan.overwrite_reference {
			steps.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(overwrite)))));
		}
	}

	let old_collation = old_col
		.collation
		.clone()
		.or_else(|| catalog.column_collation(ctx.schema, tbl_name, old_col_name));
	let new_collation = if let Some(col_def) = ctx.mysql_new_def {
		if let Some((coll, _)) = super::resolve_mysql_column_collation(col_def, None, None)? {
			Some(coll)
		} else if crate::collation::is_mysql_string_type(&col_def.data_type) {
			old_collation.clone()
		} else {
			None
		}
	} else {
		old_collation.clone()
	};

	// Write column-level generated/identity and collation metadata under the new column name.
	if let Some(meta) = plan.generated_meta {
		steps.push(metadata::put(
			&metadata::Key::field(tbl_name, ctx.new_name),
			&metadata::Row::ColumnGenerated {
				mode: meta.mode,
				expression: meta.expression,
				identity: meta.identity,
			},
		));
	}
	if old_collation.is_some() {
		steps.push(metadata::remove(&metadata::Key::collation(tbl_name, old_col_name)));
	}
	if let Some(collation) = &new_collation {
		steps.push(metadata::put(
			&metadata::Key::collation(tbl_name, ctx.new_name),
			&metadata::Row::ColumnCollation {
				collation: collation.clone(),
			},
		));
	}

	// Restore deferrable `ON DELETE NO ACTION` companion event for a renamed record-link FK.
	if let Some(fk) = link_fk
		&& fk.deferrable
		&& fk.on_delete == ReferentialAction::NoAction
	{
		let name = fk.constraint_name(tbl_name);
		let key = KeyColumn {
			table: tbl_name,
			column: ctx.new_name,
			target: &fk.target_table,
			name: &name,
		};
		steps.push(deferrable_delete_event(key, fk.initially_deferred, false));
	}

	// 3. Recreate affected indexes, exclusions, and fulltext indexes with `old_col_name` ->
	//    `new_name`. Synthetic unnamed `_pk` and `_uniq` indexes carry their column list in their
	//    name (as `relations::role` matches), so rename those alongside their columns while leaving
	//    explicitly named constraints intact.
	let safe_prefix = tbl_name.replace('.', "_");
	let renamed_index_name = |idx: &IndexInfo, new_cols: &[String]| -> String {
		if idx.unique && !idx.is_partial() && !idx.has_exprs() {
			let old_stem = idx.columns.join("_");
			let new_stem = new_cols.join("_");
			if idx.name == format!("{safe_prefix}_{old_stem}_pk") {
				return format!("{safe_prefix}_{new_stem}_pk");
			}
			if idx.name == format!("{safe_prefix}_{old_stem}_uniq") {
				return format!("{safe_prefix}_{new_stem}_uniq");
			}
		}
		idx.name.clone()
	};
	let mut renamed_table_indexes: Vec<IndexInfo> = listed.indexes.clone();
	for idx_info in &mut renamed_table_indexes {
		let mut changed = false;
		let new_cols: Vec<String> = idx_info
			.columns
			.iter()
			.map(|col| {
				if same_col(ctx.dialect, col, old_col_name) {
					changed = true;
					ctx.new_name.to_owned()
				} else {
					col.clone()
				}
			})
			.collect();
		if changed {
			idx_info.name = renamed_index_name(idx_info, &new_cols);
			idx_info.columns = new_cols;
		}
	}

	for idx in &affected_indexes {
		let new_cols: Vec<String> = idx
			.columns
			.iter()
			.map(|c| {
				if same_col(ctx.dialect, c, old_col_name) {
					ctx.new_name.to_owned()
				} else {
					c.clone()
				}
			})
			.collect();
		let new_idx_name = renamed_index_name(idx, &new_cols);
		let col_refs: Vec<&str> = new_cols.iter().map(String::as_str).collect();
		let (cols, key_exprs) = super::collated_index_cols_and_exprs(&col_refs, current_rid, |c| {
			let coll_name = if same_col(ctx.dialect, c, ctx.new_name) {
				new_collation.as_deref()
			} else {
				listed
					.columns
					.iter()
					.find(|col| same_col(ctx.dialect, &col.name, c))
					.and_then(|col| col.collation.as_deref())
			};
			coll_name.and_then(crate::collation::mode_of_stored).or_else(|| {
				let declared_citext = if same_col(ctx.dialect, c, ctx.new_name) {
					plan.reported_sql_type
						.as_ref()
						.is_some_and(|st| st.text.eq_ignore_ascii_case("citext"))
				} else {
					listed
						.columns
						.iter()
						.find(|col| same_col(ctx.dialect, &col.name, c))
						.and_then(|col| col.declared.as_ref())
						.is_some_and(|d| d.canonical_text().eq_ignore_ascii_case("citext"))
				};
				declared_citext.then_some(crate::collation::CollationMode::AsCi)
			})
		});
		let def = DefineIndexStatement {
			name: Expr::Idiom(Idiom::field(new_idx_name.as_str())),
			what: Expr::Table(TableName::from(tbl_name)),
			cols,
			key_exprs,
			index: if idx.unique {
				Index::Uniq {
					nulls_not_distinct: false,
				}
			} else {
				Index::Idx
			},
			kind: DefineKind::Default,
			..Default::default()
		};
		steps.push(Expr::Define(Box::new(DefineStatement::Index(def))));
		if let Some(excl) = listed.exclusions.iter().find(|e| e.name == idx.name) {
			if new_idx_name != idx.name {
				steps.push(metadata::remove(&metadata::Key::index(tbl_name, &excl.name)));
			}
			steps.push(metadata::put(
				&metadata::Key::index(tbl_name, &new_idx_name),
				&metadata::Row::Exclusion {
					method: excl.method.clone(),
				},
			));
		}
		if let Some(meta) = listed.index_meta.get(&idx.name) {
			if new_idx_name != idx.name {
				steps.push(metadata::remove(&metadata::Key::index_meta(tbl_name, &idx.name)));
			}
			steps.push(metadata::put(
				&metadata::Key::index_meta(tbl_name, &new_idx_name),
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

	if !affected_fulltext.is_empty() {
		steps.push(fulltext_analyzer());
		for ft in &affected_fulltext {
			let new_cols: Vec<String> = ft
				.columns
				.iter()
				.map(|c| {
					if same_col(ctx.dialect, c, old_col_name) {
						ctx.new_name.to_owned()
					} else {
						c.clone()
					}
				})
				.collect();
			let refs: Vec<&str> = new_cols.iter().map(String::as_str).collect();
			steps.push(fulltext_index(tbl_name, &ft.name, &refs, &DefineKind::Default));
		}
	}
	for sp in &affected_spatial {
		steps.push(super::spatial_index(
			tbl_name,
			&sp.name,
			ctx.new_name,
			current_rid,
			&DefineKind::Default,
		));
	}

	// MySQL `CHANGE COLUMN ... UNIQUE`: add a unique index if requested and not already covered.
	if let Some(col_def) = ctx.mysql_new_def
		&& col_def.unique
	{
		let already_covered = renamed_table_indexes.iter().any(|idx| {
			idx.unique
				&& matches!(idx.columns.as_slice(), [only] if only.eq_ignore_ascii_case(&col_def.name))
		});
		if !already_covered {
			steps.extend(mysql_alter_column_unique(catalog, tbl_name, col_def)?);
		}
	}

	// 4. Recreate affected CHECK constraints with the renamed column identifier.
	steps.extend(rewire_checks(
		catalog,
		ctx,
		listed,
		old_col_name,
		current_rid.map(str::to_owned),
		plan.reported_sql_type.as_ref(),
	)?);

	// 5. Recreate outgoing and incoming emulated FKs referencing the renamed column.
	steps.extend(rewire_emulated_fks(
		catalog,
		ctx,
		listed,
		all_tables,
		old_col_name,
		current_rid,
		&renamed_table_indexes,
	));

	// 6. Rewire any sibling generated columns on `tbl_name` whose SQL expression reads
	//    `old_col_name`.
	steps.extend(rewire_dependent_generated_columns(catalog, ctx, listed, old_col_name)?);

	if let Some(step) = rename_column_order_step(catalog, ctx, old_col_name) {
		steps.push(step);
	}

	Ok(vec![atomically(steps)])
}

struct NewFieldPlan {
	pre_steps: Vec<Expr>,
	initial_define: DefineFieldStatement,
	copy_expr: Option<Expr>,
	tighten_alter: Option<AlterFieldStatement>,
	/// Follow-up `DEFINE FIELD OVERWRITE` used for `REFERENCE` columns: `ALTER FIELD ... MIGRATE`
	/// cannot carry a `REFERENCE` clause, and `DEFINE FIELD OVERWRITE` rebuilds target backlinks
	/// for all copied rows once narrowing has completed.
	overwrite_reference: Option<DefineFieldStatement>,
	is_virtual: bool,
	check_null_rows: bool,
	generated_meta: Option<GeneratedColumn>,
	reported_sql_type: Option<SqlType>,
}

fn build_new_field_plan(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	old_col: &ColumnInfo,
	shape: Option<&ColumnShape>,
	gen_meta: Option<&GeneratedColumn>,
	link_fk: Option<&ForeignKeyInfo>,
) -> Result<NewFieldPlan, PlanError> {
	let tbl_name = ctx.tbl_name;
	let old_col_name = old_col.name.as_str();
	let new_name = ctx.new_name;

	if let Some(col_def) = ctx.mysql_new_def {
		return build_mysql_change_plan(catalog, tbl_name, old_col, shape, link_fk, col_def);
	}

	// Pure rename (PG or MySQL `RENAME COLUMN`): preserve the exact type, nullability, default,
	// comment, FK link, ON UPDATE, and generated/identity attributes of `old_col`.
	let final_kind = if let Some(fk) = link_fk {
		let nullable = shape
			.and_then(|s| s.kind.as_ref())
			.map_or(old_col.is_nullable, |k| column_admits_none(k, catalog));
		Some(link_kind(&fk.target_table, nullable))
	} else {
		shape.and_then(|s| s.kind.clone()).or_else(|| {
			old_col.data_type.as_deref().map(|dt| {
				let base = super::sql_type_to_kind(crate::SqlType::from_name(dt));
				if old_col.is_nullable && !matches!(base, Kind::Any) {
					Kind::either(vec![Kind::None, Kind::Null, base])
				} else {
					base
				}
			})
		})
	};

	let final_sql_type = old_col.declared.as_ref().map(|d| SqlType {
		dialect: match ctx.dialect {
			Dialect::PostgreSql => SqlTypeDialect::PostgreSql,
			Dialect::MySql => SqlTypeDialect::MySql,
		},
		text: d.canonical_text(),
	});

	let comment = old_col
		.comment
		.as_ref()
		.filter(|c| !c.is_empty())
		.map_or(Expr::Literal(Literal::None), |c| {
			Expr::Literal(Literal::String(Strand::from(c.as_str())))
		});

	let default = match shape.and_then(|s| s.default.clone()) {
		Some(expr) => DefineDefault::Set(expr),
		None => DefineDefault::None,
	};

	// Check if `old_col` is a `VIRTUAL` or `STORED` generated expression column.
	if let Some(meta) = gen_meta
		&& meta.mode.is_generated()
		&& let Some(expr_sql) = &meta.expression
	{
		let base_kind = final_kind.as_ref().map(strip_null_members).unwrap_or(Kind::Any);
		let lowered_gen = lower_generated_sql(ctx, catalog, expr_sql, old_col_name, new_name)?;
		let typed_expr = if matches!(base_kind, Kind::Any) {
			lowered_gen
		} else {
			null_preserving_cast(base_kind, lowered_gen, false)
		};
		let is_virtual = meta.mode == metadata::GeneratedColumnMode::Virtual;
		let mut initial_define = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(new_name)),
			what: Expr::Table(TableName::from(tbl_name)),
			field_kind: final_kind.clone(),
			kind: DefineKind::Default,
			sql_type: final_sql_type.clone(),
			comment,
			..Default::default()
		};
		if is_virtual {
			initial_define.computed = Some(typed_expr);
			return Ok(NewFieldPlan {
				pre_steps: Vec::new(),
				initial_define,
				copy_expr: None,
				tighten_alter: None,
				overwrite_reference: None,
				is_virtual: true,
				check_null_rows: false,
				generated_meta: Some(meta.clone()),
				reported_sql_type: final_sql_type,
			});
		}
		// STORED generated column: define permissively, copy existing value, tighten with VALUE.
		let needs_narrow = final_kind.as_ref().is_some_and(|k| !column_admits_none(k, catalog));
		if needs_narrow && let Some(ref k) = final_kind {
			initial_define.field_kind = Some(Kind::either(vec![Kind::None, Kind::Null, k.clone()]));
		}
		let mut tighten = alter_column(tbl_name, new_name);
		tighten.value = AlterKind::Set(typed_expr);
		if needs_narrow && let Some(ref k) = final_kind {
			tighten.kind = AlterKind::Set(k.clone());
			tighten.migrate = Some(MigrateClause {
				name: next_sql_migration_name("rename", new_name),
				using: Expr::Param(Param::from(Strand::from("value"))),
				fallback: Some(migration_fallback_for_kind(k, catalog)),
			});
		}
		return Ok(NewFieldPlan {
			pre_steps: Vec::new(),
			initial_define,
			copy_expr: Some(Expr::Idiom(Idiom::field(old_col_name))),
			tighten_alter: Some(tighten),
			overwrite_reference: None,
			is_virtual: false,
			check_null_rows: false,
			generated_meta: Some(meta.clone()),
			reported_sql_type: final_sql_type,
		});
	}

	let final_reference = link_fk.map(|fk| {
		let name = fk.constraint_name(tbl_name);
		let key = KeyColumn {
			table: tbl_name,
			column: new_name,
			target: &fk.target_table,
			name: &name,
		};
		match ctx.dialect {
			Dialect::PostgreSql => {
				field_reference_with_timing(pg_action(fk.on_delete), key, &default, fk.deferrable)
			}
			Dialect::MySql => field_reference(pg_action(fk.on_delete), key, &default),
		}
	});

	let final_assert = if let Some(fk) = link_fk {
		let name = fk.constraint_name(tbl_name);
		let nullable =
			final_kind.as_ref().map_or(old_col.is_nullable, |k| column_admits_none(k, catalog));
		let timing = ConstraintTiming {
			deferrable: fk.deferrable,
			initially_deferred: fk.initially_deferred,
		};
		Some(match ctx.dialect {
			Dialect::PostgreSql => existence_assertion_with_timing(
				tbl_name,
				new_name,
				&name,
				&fk.target_table,
				nullable,
				timing,
			),
			Dialect::MySql => {
				existence_assertion_mysql(tbl_name, &name, &fk.target_table, nullable)
			}
		})
	} else if shape.is_some_and(|s| s.assert == ColumnAssert::NotNull) {
		Some(not_null_assertion())
	} else {
		None
	};

	let final_on_update = shape
		.and_then(|s| s.on_update)
		.or(old_col.on_update)
		.map(|precision| crate::on_update::value_clause(new_name, precision));

	let needs_narrow = final_kind.as_ref().is_some_and(|k| !column_admits_none(k, catalog));
	let initial_kind = if needs_narrow {
		final_kind.as_ref().map(|k| Kind::either(vec![Kind::None, Kind::Null, k.clone()]))
	} else {
		final_kind.clone()
	};

	let initial_define = DefineFieldStatement {
		name: Expr::Idiom(Idiom::field(new_name)),
		what: Expr::Table(TableName::from(tbl_name)),
		field_kind: initial_kind,
		kind: DefineKind::Default,
		default: default.clone(),
		sql_type: final_sql_type.clone(),
		comment: comment.clone(),
		..Default::default()
	};

	let (tighten_alter, overwrite_reference) = if let Some(reference) = final_reference {
		let tighten = needs_narrow.then(|| {
			let k = final_kind.as_ref().expect("needs_narrow implies final_kind");
			let mut alter = alter_column(tbl_name, new_name);
			alter.kind = AlterKind::Set(k.clone());
			alter.migrate = Some(MigrateClause {
				name: next_sql_migration_name("rename", new_name),
				using: Expr::Param(Param::from(Strand::from("value"))),
				fallback: Some(migration_fallback_for_kind(k, catalog)),
			});
			alter
		});
		let overwrite = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(new_name)),
			what: Expr::Table(TableName::from(tbl_name)),
			field_kind: final_kind,
			kind: DefineKind::Overwrite,
			default,
			sql_type: final_sql_type.clone(),
			comment,
			assert: final_assert,
			reference: Some(reference),
			value: final_on_update,
			..Default::default()
		};
		(tighten, Some(overwrite))
	} else {
		let needs_tighten = needs_narrow || final_assert.is_some() || final_on_update.is_some();
		let tighten = if needs_tighten {
			let mut alter = alter_column(tbl_name, new_name);
			if needs_narrow && let Some(ref k) = final_kind {
				alter.kind = AlterKind::Set(k.clone());
				alter.migrate = Some(MigrateClause {
					name: next_sql_migration_name("rename", new_name),
					using: Expr::Param(Param::from(Strand::from("value"))),
					fallback: Some(migration_fallback_for_kind(k, catalog)),
				});
			}
			if let Some(assert_expr) = final_assert {
				alter.assert = AlterKind::Set(assert_expr);
			}
			if let Some(value) = final_on_update {
				alter.value = AlterKind::Set(value);
			}
			Some(alter)
		} else {
			None
		};
		(tighten, None)
	};

	Ok(NewFieldPlan {
		pre_steps: Vec::new(),
		initial_define,
		copy_expr: Some(Expr::Idiom(Idiom::field(old_col_name))),
		tighten_alter,
		overwrite_reference,
		is_virtual: false,
		check_null_rows: false,
		generated_meta: gen_meta.cloned(),
		reported_sql_type: final_sql_type,
	})
}

/// Build the rename + redefinition plan for MySQL `ALTER TABLE ... CHANGE [COLUMN] old new <def>`.
fn build_mysql_change_plan(
	catalog: &dyn BinderCatalog,
	tbl_name: &str,
	old_col: &ColumnInfo,
	shape: Option<&ColumnShape>,
	link_fk: Option<&ForeignKeyInfo>,
	col_def: &MyColumnDef,
) -> Result<NewFieldPlan, PlanError> {
	if col_def.primary_key {
		return Err(unsupported_ddl(
			"ALTER TABLE with a PRIMARY KEY column: add the key with ADD PRIMARY KEY",
		));
	}
	check_mysql_set_limit(&col_def.data_type)?;

	let old_col_name = old_col.name.as_str();
	let new_name = col_def.name.as_str();
	let base_kind = key_column_kind(new_name, map_mysql_type(&col_def.data_type));
	let final_sql_type = Some(mysql_declared_type(&col_def.data_type)?);
	let comment = col_def
		.comment
		.as_ref()
		.filter(|c| !c.is_empty())
		.map_or(Expr::Literal(Literal::None), |c| {
			Expr::Literal(Literal::String(Strand::from(c.as_str())))
		});

	// Generated column target.
	if let Some(gen_col) = &col_def.generated {
		let lowered = lower_mysql_expr(&gen_col.expr)?;
		let typed_expr = if matches!(base_kind, Kind::Any) {
			lowered
		} else {
			null_preserving_cast(base_kind.clone(), lowered, false)
		};
		let final_kind = if col_def.not_null || matches!(base_kind, Kind::Any) {
			base_kind
		} else {
			Kind::either(vec![Kind::None, Kind::Null, base_kind])
		};
		let mode = match gen_col.storage {
			MyGeneratedStorage::Stored => metadata::GeneratedColumnMode::Stored,
			MyGeneratedStorage::Virtual => metadata::GeneratedColumnMode::Virtual,
		};
		let meta = GeneratedColumn {
			mode,
			expression: Some(gen_col.expr.to_mysql_string()),
			identity: None,
		};
		let mut initial_define = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(new_name)),
			what: Expr::Table(TableName::from(tbl_name)),
			field_kind: Some(final_kind.clone()),
			kind: DefineKind::Default,
			sql_type: final_sql_type.clone(),
			comment,
			..Default::default()
		};
		if mode == metadata::GeneratedColumnMode::Virtual {
			initial_define.computed = Some(typed_expr);
			return Ok(NewFieldPlan {
				pre_steps: Vec::new(),
				initial_define,
				copy_expr: None,
				tighten_alter: None,
				overwrite_reference: None,
				is_virtual: true,
				check_null_rows: false,
				generated_meta: Some(meta),
				reported_sql_type: final_sql_type,
			});
		}
		let needs_narrow = !column_admits_none(&final_kind, catalog);
		if needs_narrow {
			initial_define.field_kind =
				Some(Kind::either(vec![Kind::None, Kind::Null, final_kind.clone()]));
		}
		initial_define.value = Some(typed_expr);
		let tighten_alter = needs_narrow.then(|| {
			let mut alter = alter_column(tbl_name, new_name);
			alter.kind = AlterKind::Set(final_kind.clone());
			alter.migrate = Some(MigrateClause {
				name: next_sql_migration_name("rename", new_name),
				using: Expr::Param(Param::from(Strand::from("value"))),
				fallback: Some(migration_fallback_for_kind(&final_kind, catalog)),
			});
			alter
		});
		return Ok(NewFieldPlan {
			pre_steps: Vec::new(),
			initial_define,
			copy_expr: None,
			tighten_alter,
			overwrite_reference: None,
			is_virtual: false,
			check_null_rows: col_def.not_null,
			generated_meta: Some(meta),
			reported_sql_type: final_sql_type,
		});
	}

	let mut pre_steps = Vec::new();
	let default = if col_def.auto_increment {
		if let Some(existing_default) = shape.and_then(|s| s.default.clone()) {
			DefineDefault::Set(existing_default)
		} else {
			let (seq, default) = super::column_sequence(tbl_name, new_name, true);
			pre_steps.push(seq);
			default
		}
	} else if let Some(def) = &col_def.default {
		DefineDefault::Set(lower_mysql_default(
			def,
			col_def.default_parenthesized,
			new_name,
			&col_def.data_type,
		)?)
	} else {
		DefineDefault::None
	};

	let final_on_update = if let Some(on_update) = &col_def.on_update {
		Some(mysql_on_update_value(col_def, &col_def.name, on_update, link_fk.is_some())?)
	} else {
		None
	};

	let final_kind = if let Some(fk) = link_fk {
		link_kind(&fk.target_table, !col_def.not_null)
	} else if col_def.not_null || matches!(base_kind, Kind::Any) {
		base_kind.clone()
	} else {
		Kind::either(vec![Kind::None, Kind::Null, base_kind.clone()])
	};

	let final_reference = link_fk.map(|fk| {
		let name = fk.constraint_name(tbl_name);
		let key = KeyColumn {
			table: tbl_name,
			column: new_name,
			target: &fk.target_table,
			name: &name,
		};
		field_reference(pg_action(fk.on_delete), key, &default)
	});

	let final_assert = link_fk.map(|fk| {
		let name = fk.constraint_name(tbl_name);
		existence_assertion_mysql(tbl_name, &name, &fk.target_table, !col_def.not_null)
	});

	let needs_narrow = !column_admits_none(&final_kind, catalog);
	let initial_kind = if needs_narrow {
		Kind::either(vec![Kind::None, Kind::Null, final_kind.clone()])
	} else {
		final_kind.clone()
	};

	let initial_define = DefineFieldStatement {
		name: Expr::Idiom(Idiom::field(new_name)),
		what: Expr::Table(TableName::from(tbl_name)),
		field_kind: Some(initial_kind),
		kind: DefineKind::Default,
		default: default.clone(),
		sql_type: final_sql_type.clone(),
		comment: comment.clone(),
		..Default::default()
	};

	// Determine whether copying values requires a type conversion cast.
	let copy_expr = if link_fk.is_some() || matches!(base_kind, Kind::Any) {
		Expr::Idiom(Idiom::field(old_col_name))
	} else {
		let old_base = shape.and_then(|s| s.kind.as_ref()).map(strip_null_members);
		if old_base.as_ref() == Some(&base_kind) {
			Expr::Idiom(Idiom::field(old_col_name))
		} else {
			null_preserving_cast(base_kind, Expr::Idiom(Idiom::field(old_col_name)), true)
		}
	};

	let (tighten_alter, overwrite_reference) = if let Some(reference) = final_reference {
		let tighten = needs_narrow.then(|| {
			let mut alter = alter_column(tbl_name, new_name);
			alter.kind = AlterKind::Set(final_kind.clone());
			alter.migrate = Some(MigrateClause {
				name: next_sql_migration_name("rename", new_name),
				using: Expr::Param(Param::from(Strand::from("value"))),
				fallback: Some(migration_fallback_for_kind(&final_kind, catalog)),
			});
			alter
		});
		let overwrite = DefineFieldStatement {
			name: Expr::Idiom(Idiom::field(new_name)),
			what: Expr::Table(TableName::from(tbl_name)),
			field_kind: Some(final_kind),
			kind: DefineKind::Overwrite,
			default,
			sql_type: final_sql_type.clone(),
			comment,
			assert: final_assert,
			reference: Some(reference),
			value: final_on_update,
			..Default::default()
		};
		(tighten, Some(overwrite))
	} else {
		let needs_tighten = needs_narrow || final_assert.is_some() || final_on_update.is_some();
		let tighten = if needs_tighten {
			let mut alter = alter_column(tbl_name, new_name);
			if needs_narrow {
				alter.kind = AlterKind::Set(final_kind.clone());
				alter.migrate = Some(MigrateClause {
					name: next_sql_migration_name("rename", new_name),
					using: Expr::Param(Param::from(Strand::from("value"))),
					fallback: Some(migration_fallback_for_kind(&final_kind, catalog)),
				});
			}
			if let Some(assert_expr) = final_assert {
				alter.assert = AlterKind::Set(assert_expr);
			}
			if let Some(value) = final_on_update {
				alter.value = AlterKind::Set(value);
			}
			Some(alter)
		} else {
			None
		};
		(tighten, None)
	};

	Ok(NewFieldPlan {
		pre_steps,
		initial_define,
		copy_expr: Some(copy_expr),
		tighten_alter,
		overwrite_reference,
		is_virtual: false,
		check_null_rows: col_def.not_null && old_col.is_nullable,
		generated_meta: None,
		reported_sql_type: final_sql_type,
	})
}

fn lower_generated_sql(
	ctx: &RenameContext<'_>,
	catalog: &dyn BinderCatalog,
	expr_sql: &str,
	old_col_name: &str,
	new_name: &str,
) -> Result<Expr, PlanError> {
	match ctx.dialect {
		Dialect::PostgreSql => {
			let mut expr = surrealdb_pgsql::parse_expr(expr_sql).map_err(|e| {
				PlanError::Custom(format!("failed to parse generated expression '{expr_sql}': {e}"))
			})?;
			expr.rename_column(ctx.tbl_name, old_col_name, new_name);
			let rel = ctx.relation.cloned().unwrap_or_else(|| {
				QualifiedName::single(ctx.tbl_name.to_owned(), surrealdb_pgsql::Span::empty(0))
			});
			lower_pgsql_check_condition(
				&expr,
				&rel,
				ctx.schema.map(str::to_owned),
				ctx.tbl_name,
				catalog,
			)
		}
		Dialect::MySql => {
			let mut expr = surrealdb_mysql::parse_expr(expr_sql).map_err(|e| {
				PlanError::Custom(format!("failed to parse generated expression '{expr_sql}': {e}"))
			})?;
			expr.rename_column(ctx.tbl_name, old_col_name, new_name);
			lower_mysql_expr(&expr)
		}
	}
}

/// Rewire all `CHECK` constraints on `listed` that read `old_col_name` by renaming column
/// references inside their stored SQL expression and redefining their event and metadata row.
fn rewire_checks(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	listed: &TableSchema,
	old_col_name: &str,
	new_rid: Option<String>,
	new_sql_type: Option<&SqlType>,
) -> Result<Vec<Expr>, PlanError> {
	let affected: Vec<&CheckInfo> = listed
		.checks
		.iter()
		.filter(|chk| chk.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name)))
		.collect();
	if affected.is_empty() {
		return Ok(Vec::new());
	}

	let mut renamed_table = listed.clone();
	renamed_table.record_id_column = new_rid;
	for col in &mut renamed_table.columns {
		if same_col(ctx.dialect, &col.name, old_col_name) {
			ctx.new_name.clone_into(&mut col.name);
			if let Some(sql_ty) = new_sql_type
				&& let Ok(declared) =
					crate::declared_type::DeclaredSqlType::parse(sql_ty.dialect, &sql_ty.text)
			{
				col.declared = Some(declared);
			}
		}
	}

	let mut stmts = Vec::new();
	for chk in affected {
		let body_sql = chk
			.definition
			.strip_prefix("CHECK (")
			.and_then(|s| s.strip_suffix(')'))
			.unwrap_or(&chk.definition);
		match ctx.dialect {
			Dialect::PostgreSql => {
				let mut expr = surrealdb_pgsql::parse_expr(body_sql).map_err(|e| {
					PlanError::Custom(format!(
						"failed to parse CHECK constraint '{}' during column rename: {e}",
						chk.name
					))
				})?;
				expr.rename_column(ctx.tbl_name, old_col_name, ctx.new_name);
				let rel = ctx.relation.cloned().unwrap_or_else(|| {
					QualifiedName::single(ctx.tbl_name.to_owned(), surrealdb_pgsql::Span::empty(0))
				});
				let renamed_cat = RenamedTableCatalog {
					inner: catalog,
					table: &renamed_table,
				};
				let lowered = check::lower_renamed_pg(
					&renamed_cat,
					&rel,
					ctx.schema,
					&renamed_table,
					&chk.name,
					&expr,
				)?;
				stmts.push(check::remove_event(ctx.tbl_name, &chk.name, true));
				stmts.push(check::define_event(ctx.tbl_name, &lowered, false));
				stmts.push(check::put_row(ctx.tbl_name, &lowered));
			}
			Dialect::MySql => {
				let mut expr = surrealdb_mysql::parse_expr(body_sql).map_err(|e| {
					PlanError::Custom(format!(
						"failed to parse CHECK constraint '{}' during column rename: {e}",
						chk.name
					))
				})?;
				expr.rename_column(ctx.tbl_name, old_col_name, ctx.new_name);
				let lowered = check::lower_mysql_check(ctx.tbl_name, Some(&chk.name), &expr, &[])?;
				stmts.push(check::remove_event(ctx.tbl_name, &chk.name, true));
				stmts.push(check::define_mysql_event(ctx.tbl_name, &lowered, false));
				stmts.push(check::put_row(ctx.tbl_name, &lowered));
			}
		}
	}
	Ok(stmts)
}

/// Rewire all outgoing and incoming emulated foreign keys referencing `old_col_name`.
fn rewire_emulated_fks(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	listed: &TableSchema,
	all_tables: &[TableSchema],
	old_col_name: &str,
	new_rid: Option<&str>,
	renamed_own_indexes: &[IndexInfo],
) -> Vec<Expr> {
	let tbl_name = ctx.tbl_name;
	let new_name = ctx.new_name;
	let respect_fk_checks = ctx.dialect == Dialect::MySql;

	let rename_table_info = |mut info: TableInfo| -> TableInfo {
		for col in &mut info.columns {
			if same_col(ctx.dialect, col, old_col_name) {
				new_name.clone_into(col);
			}
		}
		for (col, _) in &mut info.links {
			if same_col(ctx.dialect, col, old_col_name) {
				new_name.clone_into(col);
			}
		}
		info.record_id_column = new_rid.map(str::to_owned);
		info.indexes = renamed_own_indexes.to_vec();
		info
	};

	let own_info = TableInfo::listed(catalog, tbl_name).map(rename_table_info);

	let mut stmts = Vec::new();

	// Outgoing emulated FKs on `tbl_name`.
	for fk in listed.foreign_keys.iter().filter(|fk| {
		fk.is_emulated() && fk.columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name))
	}) {
		let mut updated = EmulatedKey::of_info(tbl_name, fk);
		for c in &mut updated.columns {
			if same_col(ctx.dialect, c, old_col_name) {
				new_name.clone_into(c);
			}
		}
		if updated.target == tbl_name {
			for c in &mut updated.target_columns {
				if same_col(ctx.dialect, c, old_col_name) {
					new_name.clone_into(c);
				}
			}
		}
		updated.respect_fk_checks = respect_fk_checks;
		let target_info = if updated.target == tbl_name {
			own_info.clone()
		} else {
			TableInfo::listed(catalog, &updated.target)
		};
		updated.bind_tables(own_info.as_ref(), target_info.as_ref());
		let listed_idx = (ctx.dialect == Dialect::MySql).then_some(updated.name.as_str());
		stmts.extend(lookup_index(&updated, renamed_own_indexes, listed_idx, false));
		stmts.extend(updated.definitions(false));
	}

	// Incoming emulated FKs from other tables targeting `tbl_name(old_col_name)`.
	for child_tbl in all_tables {
		if child_tbl.name == tbl_name {
			continue;
		}
		for fk in child_tbl.foreign_keys.iter().filter(|fk| {
			fk.is_emulated()
				&& fk.target_table == tbl_name
				&& fk.target_columns.iter().any(|c| same_col(ctx.dialect, c, old_col_name))
		}) {
			let mut updated = EmulatedKey::of_info(&child_tbl.name, fk);
			for c in &mut updated.target_columns {
				if same_col(ctx.dialect, c, old_col_name) {
					new_name.clone_into(c);
				}
			}
			updated.respect_fk_checks = respect_fk_checks;
			let child_info = TableInfo::listed(catalog, &child_tbl.name);
			updated.bind_tables(child_info.as_ref(), own_info.as_ref());
			let listed_idx = (ctx.dialect == Dialect::MySql).then_some(updated.name.as_str());
			stmts.extend(lookup_index(&updated, &child_tbl.indexes, listed_idx, false));
			stmts.extend(updated.definitions(false));
		}
	}

	stmts
}

/// Update any sibling `STORED` or `VIRTUAL` generated columns on `tbl_name` whose SQL generation
/// expression references `old_col_name`.
fn rewire_dependent_generated_columns(
	catalog: &dyn BinderCatalog,
	ctx: &RenameContext<'_>,
	listed: &TableSchema,
	old_col_name: &str,
) -> Result<Vec<Expr>, PlanError> {
	let mut stmts = Vec::new();
	for col in &listed.columns {
		if same_col(ctx.dialect, &col.name, old_col_name) {
			continue;
		}
		let Some(meta) = &col.generated else {
			continue;
		};
		if !meta.mode.is_generated() {
			continue;
		}
		let Some(expr_sql) = &meta.expression else {
			continue;
		};
		let (changed, updated_sql, lowered) = match ctx.dialect {
			Dialect::PostgreSql => {
				let Ok(mut expr) = surrealdb_pgsql::parse_expr(expr_sql) else {
					continue;
				};
				let before = expr.to_pgsql_string();
				expr.rename_column(ctx.tbl_name, old_col_name, ctx.new_name);
				let after = expr.to_pgsql_string();
				if before == after {
					continue;
				}
				let rel = ctx.relation.cloned().unwrap_or_else(|| {
					QualifiedName::single(ctx.tbl_name.to_owned(), surrealdb_pgsql::Span::empty(0))
				});
				let lowered = lower_pgsql_check_condition(
					&expr,
					&rel,
					ctx.schema.map(str::to_owned),
					ctx.tbl_name,
					catalog,
				)?;
				(true, after, lowered)
			}
			Dialect::MySql => {
				let Ok(mut expr) = surrealdb_mysql::parse_expr(expr_sql) else {
					continue;
				};
				let before = expr.to_mysql_string();
				expr.rename_column(ctx.tbl_name, old_col_name, ctx.new_name);
				let after = expr.to_mysql_string();
				if before == after {
					continue;
				}
				let lowered = lower_mysql_expr(&expr)?;
				(true, after, lowered)
			}
		};
		if !changed {
			continue;
		}
		let shape = engine_column_shape(catalog, ctx.tbl_name, &col.name);
		let base_kind = shape.as_ref().and_then(|s| s.kind.as_ref()).map(strip_null_members);
		let typed = match base_kind {
			Some(k) if !matches!(k, Kind::Any) => null_preserving_cast(k, lowered, false),
			Some(_) | None => lowered,
		};
		if meta.mode == metadata::GeneratedColumnMode::Virtual {
			let mut field = DefineFieldStatement {
				name: Expr::Idiom(Idiom::field(col.name.as_str())),
				what: Expr::Table(TableName::from(ctx.tbl_name)),
				field_kind: shape.and_then(|s| s.kind),
				kind: DefineKind::Overwrite,
				computed: Some(typed),
				sql_type: col.declared.as_ref().map(|d| SqlType {
					dialect: match ctx.dialect {
						Dialect::PostgreSql => SqlTypeDialect::PostgreSql,
						Dialect::MySql => SqlTypeDialect::MySql,
					},
					text: d.canonical_text(),
				}),
				..Default::default()
			};
			if let Some(c) = &col.comment
				&& !c.is_empty()
			{
				field.comment = Expr::Literal(Literal::String(Strand::from(c.as_str())));
			}
			stmts.push(Expr::Define(Box::new(DefineStatement::Field(Box::new(field)))));
		} else {
			let mut alter = alter_column(ctx.tbl_name, &col.name);
			alter.value = AlterKind::Set(typed);
			stmts.push(alter_field(alter));
		}
		stmts.push(metadata::put(
			&metadata::Key::field(ctx.tbl_name, &col.name),
			&metadata::Row::ColumnGenerated {
				mode: meta.mode,
				expression: Some(updated_sql),
				identity: meta.identity.clone(),
			},
		));
	}
	Ok(stmts)
}

/// Overlay catalog that presents `table` (with the column already renamed) in place of the
/// pre-rename table when re-lowering PostgreSQL `CHECK` constraints.
struct RenamedTableCatalog<'a> {
	inner: &'a dyn BinderCatalog,
	table: &'a TableSchema,
}

impl BinderCatalog for RenamedTableCatalog<'_> {
	fn get_table(&self, schema: Option<&str>, name: &str) -> Option<TableSchema> {
		if name == self.table.name {
			Some(self.table.clone())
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
		self.inner.column_shape(schema, table, column)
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
