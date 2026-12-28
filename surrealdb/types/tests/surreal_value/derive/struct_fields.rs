use surrealdb_types::{SurrealValue, Value, object};

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct Pair {
	zeta: i64,
	alpha: i64,
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct WithRest {
	zeta: i64,
	#[surreal(flatten)]
	rest: Rest,
	alpha: String,
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct Rest {
	middle: bool,
}

/// Each field is read from the entry its key names, whatever the order of the object's keys.
#[test]
fn fields_are_read_by_key_not_position() {
	let value = Value::Object(object! { alpha: 1, zeta: 2, unknown: "ignored" });
	assert_eq!(
		Pair::from_value(value).unwrap(),
		Pair {
			zeta: 2,
			alpha: 1,
		}
	);
}

/// When several fields fail, the one reported is the first declared, not the first key.
#[test]
fn the_first_declared_field_to_fail_is_reported() {
	let value = Value::Object(object! { alpha: "a", zeta: "z" });
	let err = Pair::from_value(value).unwrap_err().to_string();
	assert!(err.contains("'zeta'"), "{err}");
}

/// A flattened field reads the entries no other field names, wherever it is declared.
#[test]
fn a_flattened_field_reads_the_entries_left_over() {
	let value = Value::Object(object! { alpha: "a", middle: true, zeta: 3 });
	assert_eq!(
		WithRest::from_value(value).unwrap(),
		WithRest {
			zeta: 3,
			rest: Rest {
				middle: true,
			},
			alpha: "a".to_owned(),
		}
	);
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
#[allow(non_snake_case)]
struct NamedLikeLocals {
	__surreal_rest: surrealdb_types::Object,
	__surreal_field_0: i64,
	#[surreal(flatten)]
	rest: Rest,
}

/// Fields named like the locals the derive generates neither shadow nor are shadowed by them.
#[test]
fn fields_named_like_generated_locals_are_read_as_their_own() {
	let value = Value::Object(object! {
		__surreal_rest: object! { inner: 1 },
		__surreal_field_0: 7,
		middle: true,
	});
	assert_eq!(
		NamedLikeLocals::from_value(value).unwrap(),
		NamedLikeLocals {
			__surreal_rest: object! { inner: 1 },
			__surreal_field_0: 7,
			rest: Rest {
				middle: true,
			},
		}
	);
}

#[derive(SurrealValue, Debug, PartialEq)]
#[surreal(crate = "surrealdb_types")]
struct TwoFlattened {
	#[surreal(flatten)]
	first: Rest,
	name: String,
	#[surreal(flatten)]
	second: Rest,
}

/// Every flattened field reads the same leftover entries.
#[test]
fn each_flattened_field_reads_the_leftover_entries() {
	let value = Value::Object(object! { middle: true, name: "n" });
	assert_eq!(
		TwoFlattened::from_value(value).unwrap(),
		TwoFlattened {
			first: Rest {
				middle: true,
			},
			name: "n".to_owned(),
			second: Rest {
				middle: true,
			},
		}
	);
}
