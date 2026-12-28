//! The `CHECK` constraints of a table, as the table events that enforce them.
//!
//! A constraint is the event of the same name on its table, and the row of the metadata table
//! ([`Row::Check`](super::metadata::Row)) under the key of that event says that the event is a
//! constraint and what its definition is. An event with no such row enforces no constraint: it is
//! not listed as one.
//!
//! The columns a check reads are the fields its event reads, in the order they first appear.

use surrealdb_expr::expr::visit::{Visit, Visitor};
use surrealdb_expr::expr::{Expr, Idiom, Part};

use super::metadata::Row;

/// A `CHECK` constraint of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckInfo {
	/// The constraint name, which is the name of its event.
	pub name: String,
	/// What `pg_get_constraintdef` answers: `CHECK (condition)`.
	pub definition: String,
	/// The columns the condition reads, each once, in the order it first reads them.
	pub columns: Vec<String>,
}

/// The check that the event `name` enforces, given the row `row` of the metadata table that
/// describes the event, if there is one. `then` is the event's body, which holds the condition.
pub fn check_of_event(name: &str, row: Option<&Row>, then: &[Expr]) -> Option<CheckInfo> {
	let Some(Row::Check {
		definition,
	}) = row
	else {
		return None;
	};
	Some(CheckInfo {
		name: name.to_owned(),
		definition: definition.clone(),
		columns: fields_read(then),
	})
}

/// The names of the fields that `exprs` read at the start of an idiom, each once, in the order
/// they first appear.
pub fn fields_read(exprs: &[Expr]) -> Vec<String> {
	let mut reads = FieldReads(Vec::new());
	for expr in exprs {
		match expr.visit(&mut reads) {
			Ok(()) => {}
			Err(never) => match never {},
		}
	}
	reads.0
}

struct FieldReads(Vec<String>);

impl Visitor for FieldReads {
	type Error = std::convert::Infallible;

	fn visit_idiom(&mut self, idiom: &Idiom) -> Result<(), Self::Error> {
		if let Some(Part::Field(name)) = idiom.0.first()
			&& !self.0.iter().any(|read| read == name.as_str())
		{
			self.0.push(name.as_str().to_owned());
		}
		idiom.visit(self)
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::{BinaryOperator, Literal};
	use surrealdb_strand::Strand;

	use super::*;

	fn field(name: &str) -> Expr {
		Expr::Idiom(Idiom::field(name))
	}

	fn sum_of(left: Expr, right: Expr) -> Expr {
		Expr::Binary {
			left: Box::new(left),
			op: BinaryOperator::Add,
			right: Box::new(right),
		}
	}

	#[test]
	fn the_fields_a_condition_reads_are_listed_once_in_the_order_they_first_appear() {
		let body = sum_of(sum_of(field("b"), field("a")), field("b"));
		assert_eq!(fields_read(&[body]), ["b", "a"]);
	}

	#[test]
	fn a_field_is_read_by_the_start_of_its_idiom_and_a_literal_reads_none() {
		let nested = Expr::Idiom(Idiom(vec![
			Part::Field(Strand::from("address")),
			Part::Field(Strand::from("city")),
		]));
		assert_eq!(fields_read(&[nested]), ["address"]);
		assert!(fields_read(&[Expr::Literal(Literal::Integer(1))]).is_empty());
	}

	#[test]
	fn only_an_event_with_a_check_row_is_a_check() {
		let body = [field("version")];
		let row = Row::Check {
			definition: "CHECK (version < 999)".to_owned(),
		};
		let check = check_of_event("CHK_a", Some(&row), &body).expect("a check");
		assert_eq!(check.name, "CHK_a");
		assert_eq!(check.definition, "CHECK (version < 999)");
		assert_eq!(check.columns, ["version"]);
		assert_eq!(check_of_event("CHK_a", None, &body), None);
	}
}
