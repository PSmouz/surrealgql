//! The `SET DEFAULT` action of a foreign key's `ON DELETE`, as a `REFERENCE` carries it out.
//!
//! A `REFERENCE` has no strategy that assigns a default, so the action is the strategy
//! `THEN { UPDATE $this SET column = default }`: when the row a link names is deleted, the
//! referencing row, which is `$this`, is written with the default of the column as a link, or
//! with `NONE` (SQL `NULL`) where the column has none. The write goes through the assertion of
//! the field, so a default that names no row is refused as any write of it is, as a foreign key
//! violation.
//!
//! A default that names the row being deleted is refused first: the assertion lets a row that
//! already holds a value keep it, so without the check the delete would leave the row linking to
//! a row that no longer exists, where PostgreSQL refuses the delete.
//!
//! The default is read once for each referencing row, as PostgreSQL reads it, however many times
//! the strategy uses it: the block binds it (`LET $assigned = default`) and the check and the
//! write both use the binding. A default that is not a constant (a random number, the next value
//! of a sequence) would otherwise be one value for the check and another for the write, and the
//! write could name the row being deleted after the check had passed.
//!
//! The strategy holds the default the column has when it is made, so a change to the default of
//! the column states it again (`ALTER COLUMN ... SET DEFAULT`, `DROP DEFAULT`). [`is_strategy`]
//! tells the strategy by its shape, which is how the catalog lists the action of a foreign key
//! whose strategy is a `THEN`: the block is recognised only when [`strategy`] rebuilds it exactly
//! from the column and the default it holds. A `THEN` a user wrote in SurrealQL, which is any
//! other block, lists as no action and is left as it is by a change of the default of the
//! column.

use surrealdb_expr::expr::data::Assignment;
use surrealdb_expr::expr::operator::BinaryOperator;
use surrealdb_expr::expr::reference::ReferenceDeleteStrategy;
use surrealdb_expr::expr::statements::{IfelseStatement, SetStatement, UpdateStatement};
use surrealdb_expr::expr::{AssignOperator, Block, Data, Expr, Idiom, Literal, Output, Param};
use surrealdb_strand::Strand;

/// The parameter a `THEN` strategy finds the referencing record in.
const REFERENCING: &str = "this";

/// The parameter a `THEN` strategy finds the record being deleted in.
const DELETED: &str = "reference";

/// The parameter a `THEN` strategy binds the default to, for the check and the write.
const ASSIGNED: &str = "assigned";

/// The strategy of `ON DELETE SET DEFAULT` for the foreign key column `column`. `default` is the
/// default of the column as a link, `None` for a column without one. `refusal` is the statement
/// that refuses the delete of the row `default` names.
///
/// A column with a default gets a block of three statements, which read the default once: the
/// binding of the default, the check that it is not the row being deleted, and the write of the
/// binding. A column without one gets the write of `NONE` alone.
pub(crate) fn strategy(
	column: &str,
	default: Option<&Expr>,
	refusal: Expr,
) -> ReferenceDeleteStrategy {
	let assigned = Expr::Param(Param::from(ASSIGNED.to_string()));
	let update = Expr::Update(Box::new(UpdateStatement {
		what: vec![Expr::Param(Param::from(REFERENCING.to_string()))],
		data: Some(Data::SetExpression(vec![Assignment {
			place: Idiom::field(column),
			operator: AssignOperator::Assign,
			value: match default {
				Some(_) => assigned.clone(),
				None => Expr::Literal(Literal::None),
			},
		}])),
		output: Some(Output::None),
		..Default::default()
	}));
	let mut steps = Vec::with_capacity(3);
	if let Some(default) = default {
		steps.push(Expr::Let(Box::new(SetStatement {
			name: Strand::from(ASSIGNED),
			what: default.clone(),
			kind: None,
		})));
		let names_deleted = Expr::Binary {
			left: Box::new(assigned),
			op: BinaryOperator::Equal,
			right: Box::new(Expr::Param(Param::from(DELETED.to_string()))),
		};
		steps.push(Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(names_deleted, refusal)],
			close: None,
		})));
	}
	steps.push(update);
	ReferenceDeleteStrategy::Custom(Expr::Block(Box::new(Block(steps))))
}

/// Whether `strategy` is the one [`strategy`] makes for the foreign key column `column`.
///
/// The default and the refusal are read out of the block, and the block is recognised only if
/// [`strategy`] rebuilds it exactly from them: the same statements in the same order, `$this`,
/// `$assigned` and `$reference` as the parameters, the one assignment to `column`, no clause but
/// `RETURN NONE`. The refusal is any `THROW` of a text, because its wording is the one the
/// foreign key had when it was made. A block that differs in anything else, such as one that
/// assigns another field or has more statements, is not the action.
pub(crate) fn is_strategy(strategy: &ReferenceDeleteStrategy, column: &str) -> bool {
	let ReferenceDeleteStrategy::Custom(Expr::Block(block)) = strategy else {
		return false;
	};
	let (default, refusal) = match block.0.as_slice() {
		[Expr::Update(_)] => (None, Expr::Literal(Literal::None)),
		[Expr::Let(binding), Expr::IfElse(check), Expr::Update(_)] => {
			let ([(_, refusal @ Expr::Throw(text))], None) = (check.exprs.as_slice(), &check.close)
			else {
				return false;
			};
			if !matches!(text.as_ref(), Expr::Literal(Literal::String(_))) {
				return false;
			}
			(Some(&binding.what), refusal.clone())
		}
		_ => return false,
	};
	self::strategy(column, default, refusal) == *strategy
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::{Cond, Function, FunctionCall, Kind};
	use surrealdb_strand::Strand;

	use super::*;

	fn literal(n: i64) -> Expr {
		Expr::Literal(Literal::Integer(n))
	}

	fn throw(text: &str) -> Expr {
		Expr::Throw(Box::new(Expr::Literal(Literal::String(Strand::from(text)))))
	}

	fn steps(strategy: &ReferenceDeleteStrategy) -> &[Expr] {
		let ReferenceDeleteStrategy::Custom(Expr::Block(block)) = strategy else {
			panic!("a block was expected: {strategy:?}");
		};
		block.0.as_slice()
	}

	/// `strategy`, with the statements of its block changed by `change`.
	fn changed(
		strategy: &ReferenceDeleteStrategy,
		change: impl FnOnce(&mut Vec<Expr>),
	) -> ReferenceDeleteStrategy {
		let mut steps = steps(strategy).to_vec();
		change(&mut steps);
		ReferenceDeleteStrategy::Custom(Expr::Block(Box::new(Block(steps))))
	}

	/// `strategy`, with its one `UPDATE` changed by `change`.
	fn updated(
		strategy: &ReferenceDeleteStrategy,
		change: impl FnOnce(&mut UpdateStatement),
	) -> ReferenceDeleteStrategy {
		changed(strategy, |steps| {
			let Some(Expr::Update(update)) = steps.last_mut() else {
				panic!("an UPDATE was expected last");
			};
			change(update);
		})
	}

	/// `strategy`, with the condition and the refusal of its check changed by `change`.
	fn checked(
		strategy: &ReferenceDeleteStrategy,
		change: impl FnOnce(&mut IfelseStatement),
	) -> ReferenceDeleteStrategy {
		changed(strategy, |steps| {
			let Some(Expr::IfElse(check)) =
				steps.iter_mut().find(|step| matches!(step, Expr::IfElse(_)))
			else {
				panic!("a check was expected");
			};
			change(check);
		})
	}

	/// `strategy`, with the binding of its default changed by `change`.
	fn bound(
		strategy: &ReferenceDeleteStrategy,
		change: impl FnOnce(&mut SetStatement),
	) -> ReferenceDeleteStrategy {
		changed(strategy, |steps| {
			let Some(Expr::Let(binding)) = steps.first_mut() else {
				panic!("a binding was expected first");
			};
			change(binding);
		})
	}

	fn with_default() -> ReferenceDeleteStrategy {
		strategy("owner", Some(&literal(2)), throw("refused"))
	}

	fn without_default() -> ReferenceDeleteStrategy {
		strategy("owner", None, throw("refused"))
	}

	#[test]
	fn the_strategy_is_known_by_its_shape() {
		assert!(is_strategy(&without_default(), "owner"));
		assert!(is_strategy(&with_default(), "owner"));
		let link = Expr::Param(Param::from("fallback".to_string()));
		assert!(is_strategy(&strategy("owner", Some(&link), throw("refused")), "owner"));
	}

	#[test]
	fn a_default_is_checked_against_the_deleted_row_before_it_is_written() {
		let with = strategy("owner", Some(&literal(2)), literal(0));
		assert!(matches!(steps(&with), [Expr::Let(_), Expr::IfElse(_), Expr::Update(_)]));
		// A column with no default is written `NONE`, which names no row.
		let without = strategy("owner", None, literal(0));
		assert!(matches!(steps(&without), [Expr::Update(_)]));
	}

	#[test]
	fn the_default_is_read_once_whatever_it_is() {
		// A volatile default: read again for the write, it could be another row than the one the
		// check let through.
		let volatile = Expr::FunctionCall(Box::new(FunctionCall {
			receiver: Function::Normal("rand::float".to_string()),
			arguments: vec![],
		}));
		let with = strategy("owner", Some(&volatile), throw("refused"));
		assert_eq!(format!("{with:?}").matches("rand::float").count(), 1, "{with:?}");
		let [Expr::Let(binding), Expr::IfElse(check), Expr::Update(update)] = steps(&with) else {
			panic!("a binding, a check and a write were expected: {with:?}");
		};
		assert_eq!(binding.name.as_str(), ASSIGNED);
		assert_eq!(binding.what, volatile);
		let assigned = Expr::Param(Param::from(ASSIGNED.to_string()));
		assert!(matches!(
			&check.exprs[0].0,
			Expr::Binary { left, op: BinaryOperator::Equal, .. } if **left == assigned
		));
		let Some(Data::SetExpression(assignments)) = &update.data else {
			panic!("an assignment was expected: {update:?}");
		};
		assert_eq!(assignments[0].value, assigned);
		assert!(is_strategy(&with, "owner"));
	}

	#[test]
	fn the_wording_of_the_refusal_does_not_make_a_strategy_another() {
		for text in ["refused", "", "update or delete on table \"user\" violates a key"] {
			assert!(is_strategy(&strategy("owner", Some(&literal(2)), throw(text)), "owner"));
		}
	}

	#[test]
	fn no_other_strategy_is_taken_for_it() {
		for other in [
			ReferenceDeleteStrategy::Reject,
			ReferenceDeleteStrategy::Cascade,
			ReferenceDeleteStrategy::Unset,
			ReferenceDeleteStrategy::Ignore,
			// A `THEN` that is not one `UPDATE $this` of one field.
			ReferenceDeleteStrategy::Custom(literal(1)),
			ReferenceDeleteStrategy::Custom(Expr::Block(Box::new(Block(vec![literal(1)])))),
			ReferenceDeleteStrategy::Custom(Expr::Block(Box::new(Block(vec![])))),
		] {
			assert!(!is_strategy(&other, "owner"), "{other:?}");
		}
	}

	#[test]
	fn a_block_for_another_column_is_not_the_strategy_of_this_one() {
		assert!(!is_strategy(&without_default(), "note"));
		assert!(!is_strategy(&with_default(), "note"));
		assert!(!is_strategy(&with_default(), "Owner"));
	}

	#[test]
	fn a_block_that_writes_what_the_strategy_does_not_is_not_the_strategy() {
		// The default the check names is the one the update writes.
		let other_value = updated(&with_default(), |update| {
			update.data = Some(Data::SetExpression(vec![Assignment {
				place: Idiom::field("owner"),
				operator: AssignOperator::Assign,
				value: literal(3),
			}]));
		});
		assert!(!is_strategy(&other_value, "owner"));
		// The update writes the column and nothing else, and says no more than `RETURN NONE`.
		for hand_written in [
			updated(&without_default(), |update| update.output = None),
			updated(&without_default(), |update| update.output = Some(Output::After)),
			updated(&without_default(), |update| update.only = true),
			updated(&without_default(), |update| {
				update.cond = Some(Cond(Expr::Literal(Literal::Bool(true))))
			}),
			updated(&without_default(), |update| update.what = vec![literal(1)]),
			updated(&without_default(), |update| {
				update.what = vec![Expr::Param(Param::from("other".to_string()))]
			}),
			updated(&without_default(), |update| update.data = None),
			updated(&without_default(), |update| {
				update.data = Some(Data::SetExpression(vec![
					Assignment {
						place: Idiom::field("owner"),
						operator: AssignOperator::Assign,
						value: Expr::Literal(Literal::None),
					},
					Assignment {
						place: Idiom::field("note"),
						operator: AssignOperator::Assign,
						value: Expr::Literal(Literal::None),
					},
				]));
			}),
			updated(&without_default(), |update| {
				update.data = Some(Data::SetExpression(vec![Assignment {
					place: Idiom::field("owner"),
					operator: AssignOperator::Add,
					value: Expr::Literal(Literal::None),
				}]));
			}),
			// Another field than the column.
			updated(&without_default(), |update| {
				update.data = Some(Data::SetExpression(vec![Assignment {
					place: Idiom::field("note"),
					operator: AssignOperator::Assign,
					value: Expr::Literal(Literal::None),
				}]));
			}),
		] {
			assert!(!is_strategy(&hand_written, "owner"), "{hand_written:?}");
		}
	}

	#[test]
	fn a_block_whose_check_is_not_the_checks_of_a_default_is_not_the_strategy() {
		let check_with = |expr: Expr| {
			checked(&with_default(), |check| {
				check.exprs[0].0 = expr;
			})
		};
		let deleted = Expr::Param(Param::from(DELETED.to_string()));
		let compared = |op, right| Expr::Binary {
			left: Box::new(literal(2)),
			op,
			right: Box::new(right),
		};
		for strategy in [
			// The default is bound under another name, or typed, or not bound at all.
			bound(&with_default(), |binding| binding.name = Strand::from("other")),
			bound(&with_default(), |binding| binding.kind = Some(Kind::Bool)),
			changed(&with_default(), |steps| {
				steps.remove(0);
			}),
			check_with(compared(BinaryOperator::NotEqual, deleted.clone())),
			check_with(compared(BinaryOperator::Equal, literal(1))),
			check_with(literal(1)),
			// The check names a default other than the one the update writes.
			checked(&with_default(), |check| {
				check.exprs[0].0 = Expr::Binary {
					left: Box::new(literal(3)),
					op: BinaryOperator::Equal,
					right: Box::new(deleted.clone()),
				};
			}),
			checked(&with_default(), |check| check.close = Some(literal(1))),
			checked(&with_default(), |check| {
				let branch = check.exprs[0].clone();
				check.exprs.push(branch);
			}),
			checked(&with_default(), |check| check.exprs[0].1 = literal(1)),
			checked(&with_default(), |check| {
				check.exprs[0].1 = Expr::Throw(Box::new(literal(1)));
			}),
			// More statements than the strategy has, or other ones.
			changed(&with_default(), |steps| steps.push(literal(1))),
			changed(&with_default(), |steps| steps.insert(0, literal(1))),
			changed(&without_default(), |steps| steps.push(literal(1))),
			changed(&with_default(), |steps| steps.reverse()),
			// A check with no update.
			changed(&with_default(), |steps| {
				steps.pop();
			}),
		] {
			assert!(!is_strategy(&strategy, "owner"), "{strategy:?}");
		}
	}
}
