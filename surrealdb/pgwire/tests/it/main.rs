//! The wire-protocol integration tests that run as one test target.
//!
//! Every integration-test target links the whole engine, so the files below are modules of this
//! one target instead of a target each. A new test file of the same kind is declared here.

// Awaiting a datastore constructor lays out the sealed async bodies it reaches, which nest deeper
// than the default recursion limit.
#![recursion_limit = "256"]

mod array_concat;
mod block_rule;
mod check_constraints;
mod column_default;
mod comment_on;
mod constraint_timing;
mod database_ddl;
mod date_parameters;
mod declared_parameter_types;
mod drop_index;
mod drop_type_cascade;
mod enum_array_parameters;
mod enum_cast_operands;
mod enum_concat_operands;
mod exclusion_constraints;
mod explain_execute;
mod foreign_key_indexed_column;
mod foreign_key_rows;
mod foreign_key_schema_qualified;
mod foreign_key_set_default;
mod insert_order;
mod join_table_wildcard;
mod json_columns;
mod materialized_view;
mod materialized_view_rows;
mod metadata_versions;
mod pg_views;
mod phase1_correctness;
mod phase2a_record_id_and_fk;
mod phase2b_ddl_breadth;
mod phase2b_schema_and_copy;
mod phase2c_analytics;
mod phase3a_transactions;
mod phase3b_perf_plans;
mod phase4_catalog_interop_explain;
mod phase4_wire;
mod phase4a_wire_features;
mod phase5_rename_and_tx_migrations;
mod phase5a_collations;
mod phase5a_partial_and_expr_indexes;
mod phase5a_rename_table;
mod phase5b_acl_rls;
mod phase5b_read_committed;
mod phase5b_row_locks;
mod phase5b_temp_tables;
mod predicate_chains;
mod real_parameter_text;
mod row_comparison;
mod sequence_increment;
mod session_limits;
mod set_transaction;
mod skipped_ddl;
mod snapshot_statements;
mod table_listing;
mod temporal_parameter_text;
mod time_zone;
mod type_name_builtin_kind;
mod unsupported_statements;
mod violation_fields;
mod window_frame_offsets;
mod wrapped_enum_operands;
mod write_enum_parameters;
