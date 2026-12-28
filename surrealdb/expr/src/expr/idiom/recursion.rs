#![deny(clippy::wildcard_enum_match_arm)]

use crate::expr::Part;
use crate::expr::part::{RecurseInstruction, RecursionPlan};
use crate::val::array::Flatten;
use crate::val::{Array, Value};

#[derive(Clone, Copy, Debug)]
pub struct Recursion<'a> {
	pub min: u32,
	pub max: Option<u32>,
	pub iterated: u32,
	pub current: &'a Value,
	pub path: &'a [Part],
	pub plan: Option<&'a RecursionPlan>,
	pub instruction: Option<&'a RecurseInstruction>,
}

impl<'a> Recursion<'a> {
	pub fn with_iterated(self, iterated: u32) -> Self {
		Self {
			iterated,
			..self
		}
	}

	pub fn with_current(self, current: &'a Value) -> Self {
		Self {
			current,
			..self
		}
	}
}

// Method used to check if the value
// inside a recursed idiom path is final
pub fn is_final(v: &Value) -> bool {
	match v {
		Value::None | Value::Null => true,
		Value::Array(v) => v.is_empty() || v.is_all_none_or_null(),
		Value::Bool(_)
		| Value::Number(_)
		| Value::String(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_)
		| Value::Uuid(_)
		| Value::Set(_)
		| Value::Object(_)
		| Value::Geometry(_)
		| Value::Bytes(_)
		| Value::Table(_)
		| Value::RecordId(_)
		| Value::File(_)
		| Value::Regex(_)
		| Value::Range(_)
		| Value::Closure(_) => false,
	}
}

pub fn get_final(v: &Value) -> Value {
	match v {
		Value::Array(_) => Value::Array(Array(vec![])),
		Value::Null => Value::Null,
		Value::None
		| Value::Bool(_)
		| Value::Number(_)
		| Value::String(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_)
		| Value::Uuid(_)
		| Value::Set(_)
		| Value::Object(_)
		| Value::Geometry(_)
		| Value::Bytes(_)
		| Value::Table(_)
		| Value::RecordId(_)
		| Value::File(_)
		| Value::Regex(_)
		| Value::Range(_)
		| Value::Closure(_) => Value::None,
	}
}

pub fn clean_iteration(v: Value) -> Value {
	if let Value::Array(v) = v {
		Value::from(v.flatten().0.into_iter().filter(|v| !is_final(v)).collect::<Vec<Value>>())
	} else {
		v
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::val::{RecordId, RecordIdKey};

	fn rid(table: &str, key: &str) -> Value {
		Value::RecordId(RecordId {
			table: table.into(),
			key: RecordIdKey::String(key.into()),
		})
	}

	#[test]
	fn clean_iteration_flattens_and_strips_dead_ends_from_branch_arrays() {
		let b = rid("p", "b");
		let c = rid("p", "c");
		let d = rid("p", "d");

		// Missing link field (`NONE`) beside a live branch `[p:b, p:c]`.
		assert_eq!(
			clean_iteration(Value::from(vec![
				Value::None,
				Value::from(vec![b.clone(), c.clone()])
			])),
			Value::from(vec![b.clone(), c.clone()]),
		);

		// Empty link array (`[]`) beside a live branch `[p:b, p:c]`.
		assert_eq!(
			clean_iteration(Value::from(vec![
				Value::from(Vec::<Value>::new()),
				Value::from(vec![b.clone(), c.clone()]),
			])),
			Value::from(vec![b, c]),
		);

		// Dead-end sibling beside a branch that itself contains a partial `NONE` / `NULL`.
		assert_eq!(
			clean_iteration(Value::from(vec![
				Value::None,
				Value::from(vec![Value::None, Value::Null, d.clone()]),
			])),
			Value::from(vec![d]),
		);

		// All branches dead ends -> empty array (which `is_final` recognizes).
		let cleaned = clean_iteration(Value::from(vec![
			Value::None,
			Value::Null,
			Value::from(Vec::<Value>::new()),
			Value::from(vec![Value::None, Value::Null]),
		]));
		assert_eq!(cleaned, Value::from(Vec::<Value>::new()));
		assert!(is_final(&cleaned));
	}
}
