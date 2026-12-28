//! Lowering from Bound IR to SurrealDB `LogicalOp`.

pub(crate) mod collation;
pub mod ddl;
pub mod ddl_truncate;
mod default_text;
mod drop_index;
pub(crate) mod enum_rank;
pub mod expr;
pub(crate) mod family_cast;
mod foreign_key;
mod foreign_key_emulated;
mod foreign_key_mysql;
pub(crate) mod fulltext;
pub use foreign_key::{foreign_key_constraint_name, foreign_key_deferrable_timing};
mod functions;
mod group_derived;
pub(crate) mod id_key;
pub(crate) mod link;
pub mod network_rank;
pub mod plan;
mod quote_ident;
mod sql_like;
mod temporal;
mod vector_ddl;
mod vector_expr;
mod vector_knn;
pub(crate) mod window;
pub mod write;
mod write_cte;
mod write_function;
mod write_null;

pub use ddl::{
	lower_mysql_alter_table, lower_mysql_alter_table_with, lower_mysql_create_table,
	lower_mysql_create_table_with, lower_mysql_ddl, lower_mysql_ddl_with, lower_mysql_drop_table,
	lower_pgsql_alter_table, lower_pgsql_create_index, lower_pgsql_create_table,
	lower_pgsql_create_view, lower_pgsql_ddl, lower_pgsql_drop, map_mysql_type, map_pgsql_type,
};
pub use ddl_truncate::{
	lower_mysql_truncate, lower_mysql_truncate_with, lower_pgsql_truncate,
	lower_pgsql_truncate_with,
};
/// Whether `type_name` is a cast target that is a vector: see [`vector_ddl::cast_target`].
pub(crate) fn vector_cast_target(
	type_name: &surrealdb_pgsql::ast::expr::TypeName,
) -> Result<Option<Option<usize>>, crate::error::PlanError> {
	vector_ddl::cast_target(type_name)
}

pub use plan::{lower_bound_select, lower_bound_subquery};
pub use write::join::{
	lower_pgsql_delete_using, lower_pgsql_update_from, lower_pgsql_update_from_with_rls,
};
pub use write::{
	PlannedWrite, RlsPlanCheck, WriteBinding, lower_mysql_delete, lower_mysql_expr,
	lower_mysql_insert, lower_mysql_replace, lower_mysql_update, lower_pgsql_delete,
	lower_pgsql_expr, lower_pgsql_insert, lower_pgsql_update, plan_mysql_delete, plan_mysql_update,
	plan_pgsql_delete, plan_pgsql_insert, plan_pgsql_update, project_rls_output,
	rls_before_after_output, rls_unwrap_after_stmt,
};
pub use write_cte::{PlannedQuery, QueryStep, plan_pgsql_select};

#[cfg(test)]
mod aggregate_order_parameters_tests;
#[cfg(test)]
mod aggregate_placement_tests;
#[cfg(test)]
mod all_columns_tests;
#[cfg(test)]
mod array_concat_tests;
#[cfg(test)]
mod constraint_timing_tests;
#[cfg(test)]
mod ddl_tests;
#[cfg(test)]
mod default_order_by_tests;
#[cfg(test)]
mod distinct_aggregate_order_tests;
#[cfg(test)]
mod evaluation_order_tests;
#[cfg(test)]
mod filtered_aggregate_order_tests;
#[cfg(test)]
mod foreign_key_emulated_tests;
#[cfg(test)]
mod fulltext_tests;
#[cfg(test)]
mod generated_key_tests;
#[cfg(test)]
mod generated_row_key_tests;
#[cfg(test)]
mod group_derived_tests;
#[cfg(test)]
mod id_key_tests;
#[cfg(test)]
mod json_tests;
#[cfg(test)]
mod link_expr_tests;
#[cfg(test)]
mod link_join_columns_tests;
#[cfg(test)]
mod link_tests;
#[cfg(test)]
mod link_write_tests;
#[cfg(test)]
mod materialized_view_tests;
#[cfg(test)]
mod mysql_default_tests;
#[cfg(test)]
mod mysql_on_update_tests;
#[cfg(test)]
mod mysql_table_case_tests;
#[cfg(test)]
mod mysql_typed_write_tests;
#[cfg(test)]
mod nested_correlation_tests;
#[cfg(test)]
mod null_join_keys_tests;
#[cfg(test)]
mod omitted_column_tests;
#[cfg(test)]
mod ordered_aggregate_sibling_tests;
#[cfg(test)]
mod per_aggregate_sort_tests;
#[cfg(test)]
mod positional_insert_tests;
#[cfg(test)]
mod refused_nested_aggregate_tests;
#[cfg(test)]
mod repeated_filter_evaluation_tests;
#[cfg(test)]
mod replace_reset_tests;
#[cfg(test)]
mod scalar_subquery_tests;
#[cfg(test)]
mod vector_tests;
#[cfg(test)]
mod view_tests;
#[cfg(test)]
mod window_tests;
#[cfg(test)]
mod write_coercion_tests;
#[cfg(test)]
mod write_cte_tests;
#[cfg(test)]
mod write_subquery_tests;
#[cfg(test)]
mod write_tests;

#[cfg(test)]
mod mysql_ddl_tests;
