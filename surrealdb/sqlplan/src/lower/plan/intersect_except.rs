//! `INTERSECT` and `EXCEPT`: the rows of the first query that the second query has an equal row
//! for, or has none for, each answered once; and their `ALL` forms, which answer a row as many
//! times as the two queries' copies of it say.
//!
//! Both are a semi or an anti join of the two queries on the equality of their columns, read under
//! the names the first query gives them. Two rows are equal when every pair of their columns is
//! equal in SurrealQL, which takes `NULL` as equal to `NULL`, as the set operations of SQL do. SQL
//! has no absent value besides `NULL`, so a column a row does not have is read as `NULL`.
//!
//! The `ALL` forms number the copies of each row in both queries, the first copy 1, and join on
//! the row and its copy number as well. A row that has `m` copies in the first query and `n` in
//! the second therefore keeps its copies `1..=min(m, n)` under a semi join (`INTERSECT ALL`) and
//! its copies `n + 1..=m` under an anti join (`EXCEPT ALL`), which is the multiset semantics of
//! SQL. The copy numbers are a hidden column, omitted from the answer; numbering them sorts each
//! query on its columns.
//!
//! The join has one key, so that the engine runs it as one membership test against the second
//! query's answer. A query of several columns joins on the array of its columns: a join with
//! several keys reads each further key through a query run once per row of the first query, whose
//! cost is the product of the sizes of the two queries.
//!
//! Each query is a subquery of the join. The engine runs the join as a filter over the first
//! query's rows and reads the key of the second query by projecting its rows, and it can do neither
//! over the rows of a projection, which each query ends in.

use std::collections::HashSet;

use surrealdb_expr::expr::BinaryOperator;
use surrealdb_expr::expr::logical::{
	EvalFrame, JoinKind, LogicalAggregate, LogicalDistinct, LogicalExpr, LogicalFields,
	LogicalJoin, LogicalLimit, LogicalLiteral, LogicalOp, LogicalProject, LogicalSort,
	LogicalSubquery, LogicalWindow, LogicalWindowCall, RelationAlias, WindowFrame,
	WindowFrameBound, WindowFrameUnits, WindowFunction,
};
use surrealdb_strand::Strand;

use super::{column_name, has_wildcard};
use crate::error::PlanError;
use crate::ir::BoundTarget;

/// The rows of `left`, the first query of the set operation, that `right`, the second, has an
/// equal row for with a `Semi` `kind` (`INTERSECT`), or has none for with an `Anti` one
/// (`EXCEPT`). With `all`, a row counts once for each copy of it: see the module documentation.
///
/// `first` and `later` are the columns of the two queries; when neither holds a `*`, they are as
/// many, and `later` is named as `first` is, which the join reads the rows of `right` by.
///
/// Refuses what it cannot answer as SQL does rather than answering it differently: a `*` in either
/// query, whose columns are not known here, a first query with a column that has no name or shares
/// one, and a subquery that answers a single value, whose rows are not objects with columns to
/// read.
///
/// `collated` are the columns with the collation each compares by, when any has a non-binary one
/// ([`super::collated_set_columns`]): such a column is equal where its collation keys are, and
/// a row kept is answered in the first spelling of the rows equal to it.
pub(super) fn lower(
	kind: JoinKind,
	all: bool,
	first: &[BoundTarget],
	later: &[BoundTarget],
	collated: Option<&[super::SetColumn]>,
	left: LogicalOp,
	right: LogicalOp,
) -> Result<LogicalOp, PlanError> {
	let keyword = if kind == JoinKind::Semi {
		"INTERSECT"
	} else {
		"EXCEPT"
	};
	let names = column_names(keyword, first, later)?;
	if !answers_objects(&left) {
		return Err(PlanError::unsupported(format!(
			"{keyword} is not supported in a subquery that answers a single value"
		)));
	}

	let mode_of = |name: &str| {
		collated
			.and_then(|columns| columns.iter().find(|(column, _)| column == name))
			.and_then(|(_, mode)| *mode)
	};
	// A column of a collation compares by its collation key.
	let compared = |name: &str, value: LogicalExpr| match mode_of(name) {
		Some(mode) => crate::lower::collation::wrap_key(mode, value),
		None => value,
	};
	let copy = all.then(|| copy_column(&names));
	let (left, right) = match &copy {
		Some(copy) => (
			number_copies(left, &names, copy, &compared),
			number_copies(right, &names, copy, &compared),
		),
		None => (left, right),
	};
	let alias = RelationAlias::new(0);
	let on = (
		key(names
			.iter()
			.map(|name| compared(name, null_if_absent(LogicalExpr::Field(name.as_str().into()))))
			.chain(copy.iter().map(|copy| LogicalExpr::Field(copy.as_str().into())))),
		key(names
			.iter()
			.map(|name| compared(name, null_if_absent(alias.access(name.as_str()))))
			.chain(copy.iter().map(|copy| alias.access(copy.as_str())))),
	);
	let join = LogicalOp::Join(LogicalJoin::new(
		subquery(left),
		subquery(right),
		kind,
		vec![on],
		None,
		alias,
		EvalFrame::caller(),
	));
	Ok(match copy {
		Some(copy) => LogicalOp::Project(LogicalProject {
			input: Box::new(join),
			fields: LogicalFields::all(),
			omit: vec![LogicalExpr::Field(copy.as_str().into())],
		}),
		None => match collated {
			Some(columns) => super::distinct_by_collation(join, columns),
			None => LogicalOp::Distinct(LogicalDistinct {
				input: Box::new(join),
			}),
		},
	})
}

/// The name of the column that numbers the copies of a row, which is not the name of any of
/// `names`.
fn copy_column(names: &[String]) -> String {
	let mut name = String::from("__sql_copy");
	while names.contains(&name) {
		name.push('_');
	}
	name
}

/// `op`, the rows of one query, with each row's copy number in the column `copy`: the rows that
/// are equal on every one of `names`, each compared as `compared` reads it, are numbered 1, 2,
/// 3 ... in some order.
fn number_copies(
	op: LogicalOp,
	names: &[String],
	copy: &str,
	compared: &dyn Fn(&str, LogicalExpr) -> LogicalExpr,
) -> LogicalOp {
	LogicalOp::Window(LogicalWindow {
		input: Box::new(op),
		partition: names
			.iter()
			.map(|name| compared(name, null_if_absent(LogicalExpr::Field(name.as_str().into()))))
			.collect(),
		order: Vec::new(),
		calls: vec![LogicalWindowCall {
			output: Strand::from(copy),
			function: WindowFunction::RowNumber,
			args: Vec::new(),
			frame: WindowFrame {
				units: WindowFrameUnits::Rows,
				start: WindowFrameBound::UnboundedPreceding,
				end: WindowFrameBound::UnboundedFollowing,
			},
		}],
	})
}

/// The names of the columns the join compares: those of `first`, each of which has to be told
/// from the others.
fn column_names(
	keyword: &str,
	first: &[BoundTarget],
	later: &[BoundTarget],
) -> Result<Vec<String>, PlanError> {
	if has_wildcard(first) || has_wildcard(later) {
		return Err(PlanError::unsupported(format!(
			"{keyword} is not supported with * in either query; list the columns"
		)));
	}
	let mut seen = HashSet::with_capacity(first.len());
	let mut names = Vec::with_capacity(first.len());
	for target in first {
		let Some(name) = column_name(target) else {
			return Err(PlanError::unsupported(format!(
				"{keyword} needs a name for every column of its first query; give each computed \
				 column an alias with AS"
			)));
		};
		if !seen.insert(name.clone()) {
			return Err(PlanError::unsupported(format!(
				"{keyword} needs every column of its first query to have a different name; \
				 give the columns that share a name different aliases with AS"
			)));
		}
		names.push(name);
	}
	Ok(names)
}

/// Whether the rows `op` answers are objects, which a column is read from, and not bare values.
/// A sort, a limit and the removal of duplicates keep the rows of their input, a union answers the
/// rows of its first query, and a semi or anti join those of its left input.
fn answers_objects(mut op: &LogicalOp) -> bool {
	loop {
		op = if let LogicalOp::Distinct(LogicalDistinct {
			input,
		})
		| LogicalOp::Sort(LogicalSort {
			input,
			..
		})
		| LogicalOp::Limit(LogicalLimit {
			input,
			..
		})
		| LogicalOp::Subquery(LogicalSubquery {
			input,
		}) = op
		{
			input
		} else if let LogicalOp::UnionAll(union) = op {
			let Some(first) = union.inputs.first() else {
				return false;
			};
			first
		} else if let LogicalOp::Join(join) = op
			&& matches!(join.kind, JoinKind::Semi | JoinKind::Anti)
		{
			join.left()
		} else {
			return matches!(
				op,
				LogicalOp::Project(LogicalProject {
					fields: LogicalFields::Select(_),
					..
				}) | LogicalOp::Aggregate(LogicalAggregate {
					fields: LogicalFields::Select(_),
					..
				})
			);
		};
	}
}

/// The key of a row: its column when it has one, otherwise the array of its columns.
fn key(columns: impl Iterator<Item = LogicalExpr>) -> LogicalExpr {
	match <[LogicalExpr; 1]>::try_from(columns.collect::<Vec<_>>()) {
		Ok([column]) => column,
		Err(columns) => LogicalExpr::Array(columns),
	}
}

/// `column`, or `NULL` where the row has no such field.
fn null_if_absent(column: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(column),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
	}
}

fn subquery(op: LogicalOp) -> LogicalOp {
	LogicalOp::Subquery(LogicalSubquery {
		input: Box::new(op),
	})
}

#[cfg(test)]
mod tests;
