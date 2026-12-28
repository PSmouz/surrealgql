//! Session variable names shared between the SQL wire listeners (`pgwire`, `mywire`),
//! the core SQL entry points, and `surrealdb-sqlplan` expression lowering.
//!
//! Listeners publish connection-scoped identity, GUC, and execution state into
//! `Session::variables` under these keys; lowered SQL expressions read them when present
//! and fall back to dialect defaults when statements run outside a wire listener.

/// Connection identifier returned by MySQL `CONNECTION_ID()`.
pub const MYSQL_CONNECTION_ID: &str = "__sql_mysql_connection_id";

/// Last generated auto-increment identifier returned by MySQL `LAST_INSERT_ID()`.
pub const MYSQL_LAST_INSERT_ID: &str = "__sql_mysql_last_insert_id";

/// Affected row count of the previous statement returned by MySQL `ROW_COUNT()`.
pub const MYSQL_ROW_COUNT: &str = "__sql_mysql_row_count";

/// Row count of the previous `SELECT` returned by MySQL `FOUND_ROWS()`.
pub const MYSQL_FOUND_ROWS: &str = "__sql_mysql_found_rows";

/// Active MySQL `sql_mode` string for the session (also read by `core` when parsing MySQL).
pub const MYSQL_SQL_MODE: &str = "__sql_mysql_sql_mode";

/// Active MySQL `autocommit` flag for the session (`bool`).
pub const MYSQL_AUTOCOMMIT: &str = "__sql_mysql_autocommit";

/// Active MySQL `foreign_key_checks` flag for the session (`bool`).
pub const MYSQL_FOREIGN_KEY_CHECKS: &str = "sql_foreign_key_checks";

/// Active MySQL `innodb_lock_wait_timeout` setting in seconds (`i64`).
pub const MYSQL_LOCK_WAIT_TIMEOUT: &str = "__sql_mysql_lock_wait_timeout";

/// Active MySQL transaction isolation level label (`READ UNCOMMITTED`, `READ COMMITTED`,
/// `REPEATABLE READ`, or `SERIALIZABLE`), exposed via
/// `performance_schema.events_transactions_current`.
pub const MYSQL_TX_ISOLATION: &str = "__sql_mysql_tx_isolation";

/// Authenticated MySQL `user@host` identity returned by `USER()` / `CURRENT_USER()`.
pub const MYSQL_CURRENT_USER: &str = "__sql_mysql_current_user";

/// Effective PostgreSQL role / user returned by `current_user` / `user`.
pub const PG_CURRENT_USER: &str = "__sql_pg_current_user";

/// Authenticated PostgreSQL session user returned by `session_user`.
pub const PG_SESSION_USER: &str = "__sql_pg_session_user";

/// Backend connection PID returned by `pg_backend_pid()` (matches `BackendKeyData`).
pub const PG_BACKEND_PID: &str = "__sql_pg_backend_pid";

/// Map (`Object` of normalised GUC name -> string value) of active PostgreSQL GUCs
/// returned by `current_setting(...)`.
pub const PG_GUCS: &str = "__sql_pg_gucs";
