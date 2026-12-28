//! Tests for the names the engine's indexes have for the keys of a MySQL table.

use surrealdb_mysql::index_names::{
	GivenIndexNameError, PRIMARY, check_given_index_name, generated_index_name,
	is_primary_key_index, is_reserved_index_name, primary_key_index_name, unique_index_name,
};

#[test]
fn a_generated_name_is_the_table_the_columns_in_order_and_a_suffix() {
	assert_eq!(primary_key_index_name("t", &["a"]), "t_a_pk");
	assert_eq!(primary_key_index_name("t", &["a", "b"]), "t_a_b_pk");
	assert_eq!(unique_index_name("t", &["a", "b"]), "t_a_b_uniq");
	assert_eq!(primary_key_index_name("t", &["b", "a"]), "t_b_a_pk");
}

#[test]
fn only_the_unique_index_of_that_name_over_those_columns_is_the_primary_key() {
	assert!(is_primary_key_index("t", "t_a_b_pk", true, &["a", "b"]));
	// A suffix is not enough: another name, another table, other columns, a plain index.
	assert!(!is_primary_key_index("t", "audit_pk", true, &["created_at"]));
	assert!(!is_primary_key_index("u", "t_a_pk", true, &["a"]));
	assert!(!is_primary_key_index("t", "t_a_pk", true, &["a", "b"]));
	assert!(!is_primary_key_index("t", "t_a_pk", true, &["b"]));
	assert!(!is_primary_key_index("t", "t_a_pk", false, &["a"]));
	assert!(!is_primary_key_index("t", "t_a_uniq", true, &["a"]));
}

#[test]
fn the_reserved_name_is_matched_in_any_letter_case() {
	for name in [PRIMARY, "primary", "Primary"] {
		assert!(is_reserved_index_name(name), "{name}");
	}
	for name in ["PRIMARY KEY", "primar", "primary_", ""] {
		assert!(!is_reserved_index_name(name), "{name}");
	}
}

#[test]
fn an_index_without_a_name_takes_its_first_column_and_then_a_number() {
	let taken = |names: &'static [&'static str]| {
		move |candidate: &str| names.iter().any(|name| name.eq_ignore_ascii_case(candidate))
	};
	assert_eq!(generated_index_name("a", taken(&[])), "a");
	assert_eq!(generated_index_name("a", taken(&["a"])), "a_2");
	assert_eq!(generated_index_name("a", taken(&["A", "a_2"])), "a_3");
	assert_eq!(generated_index_name("a", taken(&["a", "a_3"])), "a_2");
}

#[test]
fn the_reserved_name_is_taken_before_any_index_has_a_name() {
	let free = |_: &str| false;
	for column in [PRIMARY, "primary", "Primary", "pRiMaRy"] {
		assert_eq!(generated_index_name(column, free), format!("{column}_2"), "{column}");
	}
	let taken = |candidate: &str| candidate.eq_ignore_ascii_case("primary_2");
	assert_eq!(generated_index_name("PRIMARY", taken), "PRIMARY_3");
	// A column whose name only contains it is named as any other column is.
	for column in ["PRIMARY_KEY", "my_primary", "primary_2"] {
		assert_eq!(generated_index_name(column, free), column, "{column}");
	}
}

#[test]
fn the_name_a_client_gives_an_index_is_refused_when_a_listing_would_read_it_as_the_primary_key() {
	let given = |name: &str, unique: Option<&[&str]>| check_given_index_name("t", name, unique);
	for name in [PRIMARY, "primary", "Primary"] {
		assert_eq!(given(name, None), Err(GivenIndexNameError::Reserved), "{name}");
		assert_eq!(given(name, Some(&["a"])), Err(GivenIndexNameError::Reserved), "{name}");
	}
	// The name of the index of a primary key over the same columns, for a unique index.
	assert_eq!(given("t_a_b_pk", Some(&["a", "b"])), Err(GivenIndexNameError::NamedAsPrimaryKey));
	// Anything else is accepted: a plain index of that name, other columns, another case, and
	// another table.
	assert_eq!(given("t_a_b_pk", None), Ok(()));
	assert_eq!(given("t_a_b_pk", Some(&["a"])), Ok(()));
	assert_eq!(given("t_a_b_pk", Some(&["b", "a"])), Ok(()));
	assert_eq!(given("T_A_B_PK", Some(&["a", "b"])), Ok(()));
	assert_eq!(check_given_index_name("u", "t_a_b_pk", Some(&["a", "b"])), Ok(()));
	assert_eq!(given("primary_2", Some(&["a"])), Ok(()));
}

#[test]
fn no_name_the_lowering_makes_is_the_reserved_one() {
	let words = ["", "a", "pk", "uniq", "PRIMARY", "primary", "Primary", "primary_2", "_", "t_a"];
	for table in words {
		for first in words {
			assert!(!is_reserved_index_name(&primary_key_index_name(table, &[first])));
			assert!(!is_reserved_index_name(&unique_index_name(table, &[first])));
			assert!(!is_reserved_index_name(&generated_index_name(first, |_| false)));
			for second in words {
				let columns = [first, second];
				assert!(!is_reserved_index_name(&primary_key_index_name(table, &columns)));
				assert!(!is_reserved_index_name(&unique_index_name(table, &columns)));
				// A unique key's name is never a primary key's: the suffixes differ.
				assert_ne!(
					primary_key_index_name(table, &columns),
					unique_index_name(table, &columns)
				);
				assert!(!is_primary_key_index(
					table,
					&unique_index_name(table, &columns),
					true,
					&columns
				));
			}
		}
	}
}
