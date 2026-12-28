//! The engine's name of a PostgreSQL user type.
//!
//! The engine stores the kind of a column as text and reads it back as a kind, so the name of a
//! type that a column names is read as a type's name only when it is not the name of a built-in
//! kind: `Enum` and `Date` read back as the kinds `enum<..>` and `date`, never as a type. A
//! PostgreSQL name that reads back as something else is therefore spelled with a trailing `$` in
//! the engine, which the engine writes between backticks and reads back as the type's name. Every
//! other name is the engine's name as it is.
//!
//! The spelling is reversible: the name a statement gives a type is [`engine_type_name`]d to be
//! looked up, defined, altered or dropped, and the name the engine holds is [`pg_type_name`]d to be
//! shown to a client. A name that ends in `$` already is told apart by the `$`s it carries: only
//! a name whose `$`-free part reads back as something else gains one more.

use std::borrow::Cow;

use surrealdb_expr::expr::Kind;
use surrealdb_types::ToSql;

/// Whether `name`, written as the kind of a column, reads back as the type of that name.
fn reads_back_as_type(name: &str) -> bool {
	// A name with a character outside the plain identifier ones is written between backticks, which
	// the engine reads back as a type's name.
	if name.is_empty()
		|| name.starts_with(|c: char| c.is_ascii_digit())
		|| name.contains(|c: char| !c.is_ascii_alphanumeric() && c != '_')
	{
		return true;
	}
	let text = Kind::Named(name.to_owned()).to_sql();
	matches!(
		surrealdb_expr::parser::kind_for_definition(&text),
		Ok(Kind::Named(read)) if read == name
	)
}

/// Whether the `$`-free part of `name` is a name that reads back as something other than a type.
fn is_reserved(name: &str) -> bool {
	!reads_back_as_type(name.trim_end_matches('$'))
}

/// The name the engine holds the type `name` of a statement under.
pub fn engine_type_name(name: &str) -> Cow<'_, str> {
	if is_reserved(name) {
		Cow::Owned(format!("{name}$"))
	} else {
		Cow::Borrowed(name)
	}
}

/// The name of the type the engine holds under `name`, as a client names it.
pub fn pg_type_name(name: &str) -> Cow<'_, str> {
	match name.strip_suffix('$') {
		Some(stripped) if is_reserved(stripped) => Cow::Borrowed(stripped),
		_ => Cow::Borrowed(name),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_name_that_reads_back_as_a_kind_gains_a_dollar() {
		for name in ["Enum", "enum", "Date", "Interval", "Option", "Record", "True", "Uuid", "i32"]
		{
			assert_eq!(engine_type_name(name), format!("{name}$"), "{name}");
		}
	}

	#[test]
	fn any_other_name_is_its_own_engine_name() {
		for name in ["Color", "mood", "Role", "my type", "a.b", "Enum2", "Enums", "_Enum", "1st"] {
			assert_eq!(engine_type_name(name), name, "{name}");
			assert_eq!(pg_type_name(name), name, "{name}");
		}
	}

	#[test]
	fn the_engine_name_of_a_reserved_name_reads_back_as_the_type() {
		for name in ["Enum", "Date", "Record", "Option"] {
			let engine = engine_type_name(name);
			let text = Kind::Named(engine.to_string()).to_sql();
			assert_eq!(
				surrealdb_expr::parser::kind_for_definition(&text).unwrap(),
				Kind::Named(engine.to_string()),
				"{text}"
			);
		}
	}

	#[test]
	fn the_spelling_is_reversible_and_never_confuses_two_names() {
		let names = ["Enum", "Enum$", "Enum$$", "Color", "Color$", "$", "Date$x", "enum", "Enum_"];
		let mut engine_names = Vec::new();
		for name in names {
			let engine = engine_type_name(name).into_owned();
			assert_eq!(pg_type_name(&engine), name, "{name} -> {engine}");
			engine_names.push(engine);
		}
		engine_names.sort();
		engine_names.dedup();
		assert_eq!(engine_names.len(), names.len(), "{engine_names:?}");
	}
}
