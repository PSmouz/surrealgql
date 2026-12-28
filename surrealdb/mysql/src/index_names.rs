//! The names the engine's indexes have for the keys of a MySQL table.
//!
//! The engine keeps one namespace of index names for a table and records no flag that tells the
//! index of a primary key from any other unique index. A `CREATE TABLE` of the MySQL dialect
//! therefore names the index it creates for a `PRIMARY KEY` after the table and the columns of the
//! key, `<table>_<column>_<column>..._pk`, and every listing of the keys of a table (the
//! relations of `information_schema`, `SHOW INDEX`, `SHOW COLUMNS`) answers `PRIMARY` for the
//! unique index that has exactly that name over exactly those columns, and for no other.
//!
//! Every statement of this dialect that names an index reads the rules below from this module, so
//! that no index of a table that one of them creates is, or is listed as, the primary key unless it
//! is the index of a `PRIMARY KEY`:
//!
//! - the name a client gives an index is checked by [`check_given_index_name`]: [`PRIMARY`] is
//!   refused in any letter case, and so is a unique index named as the index of a primary key over
//!   the same columns;
//! - the name an index takes when the statement gives it none is made by [`generated_index_name`],
//!   which never makes [`PRIMARY`];
//! - the names the lowering makes for the indexes of a primary key and of a unique key
//!   ([`primary_key_index_name`], [`unique_index_name`]) end in `_pk` and `_uniq`, so neither can
//!   be [`PRIMARY`], and a unique key's is never a primary key's.
//!
//! For a table those statements create, the name of the index of a `PRIMARY KEY` is the only
//! thing that makes an index `PRIMARY` in a listing.
//!
//! The reading is an inference from the name, and it holds for the tables this dialect creates.
//! The lowering fills the name, the table, the columns and the uniqueness of the index and leaves
//! every other field of the definition at its default, and `DEFINE INDEX ... UNIQUE` leaves them
//! at the same defaults, so nothing in a definition tells the index of a primary key from a unique
//! index of the same name over the same columns. A table defined in SurrealQL that has such an
//! index lists it as `PRIMARY`, `PRI` and `PRIMARY KEY` although no primary key was declared; the
//! refusals above cannot reach a definition made through another interface. Telling them apart
//! takes a field of the index definition that records the primary key, which is a change to what
//! a definition persists.

/// The name MySQL gives the primary key in every listing of keys. A client cannot give an index
/// this name, in any letter case.
pub const PRIMARY: &str = "PRIMARY";

/// The name of the unique index that holds the primary key of `table` over `columns`.
pub fn primary_key_index_name<C: AsRef<str>>(table: &str, columns: &[C]) -> String {
	generated_name(table, columns, "pk")
}

/// The name of the unique index that holds a `UNIQUE` constraint of `table` over `columns` when
/// the statement gives the constraint no name.
pub fn unique_index_name<C: AsRef<str>>(table: &str, columns: &[C]) -> String {
	generated_name(table, columns, "uniq")
}

/// Whether the index of `table` named `name` over `columns` is the index of its primary key.
pub fn is_primary_key_index<C: AsRef<str>>(
	table: &str,
	name: &str,
	unique: bool,
	columns: &[C],
) -> bool {
	unique && name == primary_key_index_name(table, columns)
}

/// Whether `name`, the name a client gives an index, is the one MySQL reserves for the primary
/// key: MySQL compares it without regard to letter case.
pub fn is_reserved_index_name(name: &str) -> bool {
	name.eq_ignore_ascii_case(PRIMARY)
}

/// Why the name a client gives an index is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GivenIndexNameError {
	/// The name is [`PRIMARY`], in some letter case, which MySQL reserves (errno 1280).
	Reserved,
	/// The name is the one this server gives the index of a primary key over the same columns,
	/// and the index is unique, so that a listing of keys would name it [`PRIMARY`]. MySQL accepts
	/// the name, so the refusal is a limit of the engine's index names.
	NamedAsPrimaryKey,
}

/// Check the name `name` that a client gives an index of `table`. `unique_columns` is the columns
/// of the index when it is unique, and `None` when it is not: only a unique index can be read as
/// a primary key.
pub fn check_given_index_name<C: AsRef<str>>(
	table: &str,
	name: &str,
	unique_columns: Option<&[C]>,
) -> Result<(), GivenIndexNameError> {
	if is_reserved_index_name(name) {
		return Err(GivenIndexNameError::Reserved);
	}
	if let Some(columns) = unique_columns
		&& is_primary_key_index(table, name, true, columns)
	{
		return Err(GivenIndexNameError::NamedAsPrimaryKey);
	}
	Ok(())
}

/// The name MySQL gives an index that the statement does not name: the name of its first column,
/// or that name followed by `_2`, `_3`, ... for the first of them that `is_taken` does not hold
/// of. [`PRIMARY`] is taken in any letter case, so an index over a column of that name is named
/// `PRIMARY_2` and not `PRIMARY`.
pub fn generated_index_name(first_column: &str, mut is_taken: impl FnMut(&str) -> bool) -> String {
	let mut candidate = first_column.to_owned();
	let mut suffix = 2_u32;
	while is_reserved_index_name(&candidate) || is_taken(&candidate) {
		candidate = format!("{first_column}_{suffix}");
		suffix += 1;
	}
	candidate
}

fn generated_name<C: AsRef<str>>(table: &str, columns: &[C], suffix: &str) -> String {
	let mut name = String::from(table);
	for column in columns {
		name.push('_');
		name.push_str(column.as_ref());
	}
	name.push('_');
	name.push_str(suffix);
	name
}
