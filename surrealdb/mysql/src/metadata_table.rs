//! The table the SQL front ends keep the rows of their metadata in.
//!
//! The MySQL listings that are written in SurrealQL (`SHOW TABLES`, `SHOW TABLE STATUS`, `SHOW
//! CREATE TABLE` and the others that read the definitions of a table) read the definitions of the
//! database, which hold this table, so they leave it out and answer for it as for a table that is
//! not there. The name is fixed here, below the crates that write and read the rows, so that every
//! one of them agrees on it.

/// The name of the table that holds the rows.
pub const NAME: &str = "__sql_metadata";

/// Prefix of internal backing tables used for session-scoped temporary tables.
///
/// SECURITY: Temporary backing tables are excluded from catalog listings (`SHOW TABLES`,
/// `SHOW TABLE STATUS`, `information_schema`, `pg_class`) and refused on direct SQL references.
pub const TEMP_TABLE_PREFIX: &str = "__sql_tmp_";
