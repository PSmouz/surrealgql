//! `surrealdb-sqlplan` - SQL planner, binder, and bound IR for SurrealDB.

#![allow(clippy::absolute_paths)]

mod array_concat;
pub mod array_literal;
pub mod binder;
pub mod catalog;
pub mod collation;
pub mod column_default;
pub mod fulltext;
pub use surrealdb_expr::expr::statements::define::{declared_type, sql_types};
pub mod descriptor;
pub mod dialect;
pub mod error;
pub mod functions;
pub mod ir;
pub mod lower;
pub mod namespace;
pub mod observability;
pub mod on_update;
mod output_keys;
pub mod presentation;
mod read_tables;
pub mod reported_type;
mod result_declared;
pub mod scope;
pub mod semantics;
pub mod session_vars;
mod set_default;
mod system_vars;
pub mod type_name;
pub mod vector;

pub use catalog::metadata::GeneratedColumnMode;
pub use catalog::staged::StagedCatalog;
pub use catalog::{
	BinderCatalog, CheckInfo, ColumnAssert, ColumnInfo, ColumnShape, CompositeType, DomainCheck,
	DomainType, EmptyCatalog, EnumColumn, EnumRef, EnumShape, EnumType, EnumTypeLabel,
	ForeignKeyInfo, FulltextIndexInfo, GeneratedColumn, IndexInfo, IndexMetaInfo,
	MaterializedViewInfo, MemoryCatalog, ParameterType, ParameterValue, ReferentialAction,
	Relation, RelationKind, RlsPolicyInfo, RoleInfo, SequenceInfo, SpatialIndexInfo, SqlPrincipal,
	SqlViewInfo, TableGrantInfo, TableSchema, TableSecurityInfo, UnlistedIndex, UserType,
	UserTypes, ViewReads, kind_admits_none, kind_admits_null, link_target, refresh_function_name,
};
pub use descriptor::{
	ParameterDescriptor, RangeElement, ResultColumn, ResultComposite, ResultDescriptor, ResultEnum,
	SqlType, StatementDescriptor,
};
pub use dialect::{DialectPolicy, NamePolicy, NullOrderPolicy, SqlDialect};
pub use error::PlanError;
pub use functions::{FunctionRegistry, ReturnTypeStrategy, SqlFunctionDef, SqlFunctionKind};
pub use ir::{
	BoundBinaryOp, BoundColumnRef, BoundDistinct, BoundExpr, BoundJoinCondition, BoundJoinType,
	BoundLiteral, BoundOrder, BoundOrderDirection, BoundSelect, BoundTableSource, BoundTarget,
	BoundUnaryOp,
};
pub use lower::ddl::{
	lower_mysql_alter_table, lower_mysql_alter_table_with, lower_mysql_create_table,
	lower_mysql_create_table_as, lower_mysql_create_table_with, lower_mysql_ddl,
	lower_mysql_ddl_with, lower_mysql_drop_table, lower_mysql_use, lower_pgsql_alter_table,
	lower_pgsql_alter_table_with, lower_pgsql_create_index, lower_pgsql_create_index_over,
	lower_pgsql_create_materialized_view, lower_pgsql_create_table, lower_pgsql_create_table_as,
	lower_pgsql_create_view, lower_pgsql_ddl, lower_pgsql_ddl_over, lower_pgsql_ddl_standing,
	lower_pgsql_ddl_with, lower_pgsql_drop, lower_pgsql_refresh_materialized_view, map_mysql_type,
	map_pgsql_type, refuse_pgsql_materialized_view_write,
};
pub use lower::ddl_truncate::{
	lower_mysql_truncate, lower_mysql_truncate_with, lower_pgsql_truncate,
	lower_pgsql_truncate_with,
};
pub use lower::id_key::UNTYPED_PARAMS_VAR;
pub use lower::write::insert_select::{
	lower_pgsql_insert_select, lower_pgsql_insert_select_with_rls, pgsql_insert_needs_plan,
};
pub use lower::write::insert_select_mysql::{lower_mysql_insert_select, mysql_insert_needs_plan};
pub use lower::write::{
	PlannedWrite, RlsPlanCheck, WriteBinding, lower_mysql_delete, lower_mysql_expr,
	lower_mysql_insert, lower_mysql_replace, lower_mysql_update, lower_pgsql_check_condition,
	lower_pgsql_delete, lower_pgsql_expr, lower_pgsql_insert, lower_pgsql_update,
	plan_mysql_delete, plan_mysql_update, plan_pgsql_delete, plan_pgsql_insert, plan_pgsql_update,
	project_rls_output, rls_before_after_output, rls_unwrap_after_stmt,
};
pub use lower::{
	PlannedQuery, QueryStep, foreign_key_constraint_name, foreign_key_deferrable_timing,
	lower_bound_select, lower_bound_subquery, plan_pgsql_select,
};
pub use namespace::{resolve_mysql_table_name, resolve_pgsql_table_name};
pub use observability::{
	SqlPlanMetrics, SqlPlanMetricsSnapshot, global_metrics, redact_sql_credentials,
};
pub use presentation::show_record_ids_as_keys;
pub use scope::{QueryScope, RelationEntry};
pub use semantics::{fold_expr, fold_select};
pub use surrealdb_expr::expr::logical::LogicalOp;
pub use surrealdb_expr::expr::statements::define::SqlTypeDialect;
use surrealdb_mysql::ast::stmt::SelectStmt as MySelectStmt;
use surrealdb_pgsql::ast::stmt::SelectStmt as PgSelectStmt;
pub use system_vars::{
	MYSQL_SERVER_VERSION, SystemVariable, SystemVariableError, check_mysql_system_variable,
	mysql_system_variable,
};

/// Bind, fold, and lower a PostgreSQL `SelectStmt` directly to a `LogicalOp`.
pub fn bind_and_lower_pgsql(
	select: &PgSelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	// The plan of a select reads the rows a data-modifying statement of its `WITH` clause wrote
	// from variables that only [`plan_pgsql_select`] arranges to be bound.
	if select.with.as_ref().is_some_and(|with| {
		with.ctes.iter().any(|cte| binder::cte_write::is_data_modifying(&cte.query))
	}) {
		return Err(binder::cte_write::not_run_before());
	}
	let mut bound = binder::pgsql::bind_select(select, catalog, policy, None)?;
	semantics::fold_select(&mut bound, policy)?;
	lower_bound_select(&bound, policy)
}

/// Bind, fold, and lower a MySQL `SelectStmt` directly to a `LogicalOp`.
pub fn bind_and_lower_mysql(
	select: &MySelectStmt,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let mut bound = binder::mysql::bind_select(select, catalog, policy, None)?;
	semantics::fold_select(&mut bound, policy)?;
	lower_bound_select(&bound, policy)
}

#[cfg(test)]
mod declared_tests;
#[cfg(test)]
mod lateral_tests;
#[cfg(test)]
mod mysql_lateral_tests;
#[cfg(test)]
mod tests;
