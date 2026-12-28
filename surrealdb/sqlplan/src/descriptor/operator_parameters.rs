//! The types of the parameters an operator gives them: the one the operator's overload takes where
//! the operand beside the parameter is typed, and the one the client declared for a parameter that
//! sits beside another.

use std::collections::HashMap;

use super::SqlType;
use crate::binder::containment;
use crate::catalog::BinderCatalog;
use crate::functions::QUANTIFIED_ARRAY;
use crate::ir::{BoundBinaryOp, BoundExpr, BoundSelect};

impl BoundSelect {
	/// Takes the types the operator `op` reads the parameters among `left` and `right` as, for the
	/// parameters nothing else has typed yet. `@>`, `<@` and `&&` read an operand of unknown type
	/// as the one operator resolution chooses for it: the same decision that accepts or refuses
	/// the pair, so a parameter takes the type of a peer the client declared as well as of a
	/// column. `||` reads it as the array, JSON or `bytea` operand beside it and as text beside
	/// anything else, and `+` reads it as an interval beside a time or timestamp.
	pub(super) fn type_operator_params(
		op: BoundBinaryOp,
		left: &BoundExpr,
		right: &BoundExpr,
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		let read_as = if let Some(operator) = containment::operator_of(op) {
			containment::resolved_parameter_types(operator, left, right, catalog)
		} else if matches!(op, BoundBinaryOp::Concat | BoundBinaryOp::Add) {
			[(left, right), (right, left)].map(|(operand, peer)| {
				let ty = containment::operand_type(peer, catalog).unwrap_or(SqlType::Unknown);
				let is_param = matches!(operand, BoundExpr::Param { .. });
				if !is_param || ty == SqlType::Unknown {
					return None;
				}
				match (op, ty) {
					(BoundBinaryOp::Concat, SqlType::Array(_) | SqlType::Json | SqlType::Bytea) => {
						Some(ty)
					}
					(BoundBinaryOp::Concat, _) => Some(SqlType::Text),
					(
						_,
						SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time | SqlType::Timetz,
					) => Some(SqlType::Interval),
					_ => None,
				}
			})
		} else {
			return;
		};
		for (operand, ty) in [left, right].into_iter().zip(read_as) {
			if let (
				BoundExpr::Param {
					index,
					..
				},
				Some(ty),
			) = (operand, ty)
			{
				let existing = params.entry(*index).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
		}
	}

	/// Types the parameters of `x op ANY/ALL ($n)` by the type the client declared for the other:
	/// the subject is the element of the array declared for `$n`, and `$n` is the array of the
	/// type declared for the subject. A parameter nothing has typed yet takes it.
	pub(super) fn type_quantified_element_params(
		name: &str,
		args: &[BoundExpr],
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		if name != QUANTIFIED_ARRAY {
			return;
		}
		let [subject, array, ..] = args else {
			return;
		};
		let element = match containment::declared_parameter_type(array, catalog) {
			Some(SqlType::Array(element)) => Some(*element),
			Some(_) | None => None,
		};
		let array_of =
			containment::declared_parameter_type(subject, catalog).and_then(SqlType::array_of);
		for (operand, ty) in [(subject, element), (array, array_of)] {
			if let (
				BoundExpr::Param {
					index,
					..
				},
				Some(ty),
			) = (operand, ty)
			{
				let existing = params.entry(*index).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
		}
	}

	/// Types each parameter among `peers` that nothing has typed yet as the type the client
	/// declared for the first of the peers it declared one for, as PostgreSQL resolves the operands
	/// of these predicates to one type.
	pub(super) fn type_declared_peers<'e>(
		peers: impl IntoIterator<Item = &'e BoundExpr> + Clone,
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		let Some(ty) = peers
			.clone()
			.into_iter()
			.find_map(|peer| containment::declared_parameter_type(peer, catalog))
		else {
			return;
		};
		for peer in peers {
			if let BoundExpr::Param {
				index,
				..
			} = peer
			{
				let existing = params.entry(*index).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
		}
	}

	/// Types the parameters among the arguments of `coalesce`, `nullif`, `greatest` and `least`
	/// as the type the other arguments share, and those of `array_cat` as the array type of the
	/// other argument.
	pub(super) fn type_function_peers(
		name: &str,
		args: &[BoundExpr],
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		let name = name.to_ascii_lowercase();
		if matches!(name.as_str(), "coalesce" | "nullif" | "greatest" | "least") {
			Self::type_shared_peers(args, catalog, params);
		} else if name == "array_cat" {
			Self::type_array_peers(args, catalog, params);
		}
	}

	/// Types each parameter among `peers` that nothing has typed yet as the array type of the
	/// first peer that states one (a column, a cast, a parameter the client declared), as
	/// PostgreSQL reads an operand of unknown type opposite an array. An array whose element type
	/// is not stated types nothing.
	fn type_array_peers(
		peers: &[BoundExpr],
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		let Some(ty) = peers.iter().find_map(|peer| {
			containment::concat_operand(peer, catalog)
				.ty
				.filter(|ty| matches!(ty, SqlType::Array(element) if **element != SqlType::Unknown))
		}) else {
			return;
		};
		for peer in peers {
			if let BoundExpr::Param {
				index,
				..
			} = peer
			{
				let existing = params.entry(*index).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
		}
	}

	/// Types the parameters among the results of a `CASE` as the type the other results share, and
	/// those among the values of a `CASE` with an operand as the operand's type.
	pub(super) fn type_case_peers(
		operand: Option<&BoundExpr>,
		branches: &[(BoundExpr, BoundExpr)],
		else_expr: Option<&BoundExpr>,
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		Self::type_shared_peers(
			branches.iter().map(|(_, result)| result).chain(else_expr),
			catalog,
			params,
		);
		if let Some(operand) = operand {
			Self::type_shared_peers(
				std::iter::once(operand).chain(branches.iter().map(|(value, _)| value)),
				catalog,
				params,
			);
		}
	}

	/// Types each parameter among `peers` that nothing has typed yet as the [common
	/// type](SqlType::common) of the peers whose type the statement states (a column, a cast, a
	/// literal, a parameter the client declared), as PostgreSQL resolves the operands of these
	/// calls to one type. A string literal, `NULL` and a parameter the client left open have no
	/// type of their own, and peers with no common type leave the parameters untyped.
	fn type_shared_peers<'e>(
		peers: impl IntoIterator<Item = &'e BoundExpr> + Clone,
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		let ty = SqlType::common(
			peers.clone().into_iter().filter_map(|peer| containment::operand_type(peer, catalog)),
		);
		if ty == SqlType::Unknown {
			return;
		}
		for peer in peers {
			if let BoundExpr::Param {
				index,
				..
			} = peer
			{
				let existing = params.entry(*index).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
		}
	}
}
