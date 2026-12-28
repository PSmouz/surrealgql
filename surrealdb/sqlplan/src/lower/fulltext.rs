//! `MATCH (column, ...) AGAINST (search)`: a MySQL full-text search, on the engine's full-text
//! matcher.
//!
//! The engine holds a `FULLTEXT` index as one full-text index over each column it covers
//! ([`crate::catalog::FulltextIndexInfo`]) and matches the words of a query with `AND` or `OR`
//! between them. The structure of a boolean-mode search string is built from those matches
//! ([`predicate`]): a unit is the `AND` of its words, a word is found when any column of the
//! index has it, `+` units are all required, `-` units must all be absent, and the optional
//! units decide a row only when no unit is required.
//!
//! A search is bound ([`bind`]) as a call of [`MATCH_FUNCTION`] that carries everything the
//! lowering needs, so that it is a column-reading call to every pass between the two:
//!
//! 0. whether the call is a condition (`true`) or a value (`false`), which [`as_condition`] sets on
//!    the searches a `WHERE` or `HAVING` judges for truth;
//! 1. the first of the references (`@N@`) the call numbers its matches by, one for each column;
//! 2. the search string read, or `NULL` when it is a parameter whose value is not known;
//! 3. and after them the columns of the `MATCH`.
//!
//! A condition lowers to the predicate. A value lowers to the relevance: the sum of the scores of
//! the columns' matches of the words that count, which is `0` for a row that has none of them. The
//! engine scores a match only where the statement's `WHERE` clause holds it, so a select that reads
//! a relevance adds [`carrier`] to its `WHERE`: the same matches, `OR`ed with `TRUE`, which hold
//! every row and so keep every row.

use surrealdb_expr::expr::logical::{LogicalCall, LogicalExpr, LogicalLiteral};
use surrealdb_expr::expr::operator::{BooleanOperator, MatchesOperator};
use surrealdb_expr::expr::{BinaryOperator, Function, PrefixOperator};
use surrealdb_mysql::ast::expr::{ColumnRef, Expr, SearchMode};
use surrealdb_mysql::ast::literal::Literal as MyLiteral;
use surrealdb_strand::Strand;

use crate::catalog::{BinderCatalog, ParameterValue};
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::fulltext::{self, Presence, Search, SearchError};
use crate::ir::{
	BoundBinaryOp, BoundColumnRef, BoundExpr, BoundLiteral, BoundSelect, BoundUnaryOp,
};
use crate::lower::expr::lower_bound_expr;
use crate::scope::QueryScope;

/// The name of the call a `MATCH ... AGAINST` is bound as. No SQL function has it.
pub(crate) const MATCH_FUNCTION: &str = "mysql_fulltext_match";

/// The first argument of a call that is a condition under a `NOT`.
const NEGATED: i64 = 2;

/// The number of arguments before the columns.
const LEADING_ARGUMENTS: usize = 3;

/// The statement's refusal of what the engine's matcher cannot do.
fn unsupported(what: &str) -> PlanError {
	PlanError::UnsupportedExpression(format!("MATCH ... AGAINST {what}"))
}

/// Bind `MATCH (columns) AGAINST (query mode)` of a query read from `scope`.
///
/// The columns are those of the one table the query reads, and a `FULLTEXT` index of that table
/// covers exactly those columns, in any order. The search string is a string literal or a
/// parameter whose value `catalog` knows (it is then read here, so that a string MySQL refuses is
/// refused before the statement runs); a parameter whose value is not known is bound without
/// being read, as a statement that is only described is.
pub(crate) fn bind(
	columns: &[ColumnRef],
	query: &Expr,
	mode: SearchMode,
	query_expansion: bool,
	scope: &QueryScope,
	catalog: &dyn BinderCatalog,
	policy: &DialectPolicy,
) -> Result<BoundExpr, PlanError> {
	if query_expansion {
		return Err(unsupported("WITH QUERY EXPANSION is not supported"));
	}
	if scope.relations.len() != 1 {
		return Err(unsupported("is only supported in a query that reads one table"));
	}
	let relation = &scope.relations[0];
	// The catalog is asked before anything else is checked, so that a catalog that records what a
	// lowering asks for learns that this one reads the `FULLTEXT` indexes of the table.
	let indexes = catalog.fulltext_indexes(relation.schema.as_deref(), &relation.table_name);
	let mut bound = Vec::with_capacity(columns.len());
	for column in columns {
		bound.push(scope.resolve_column(&column.fields, policy, catalog)?);
	}
	let Some(first) = bound.first() else {
		return Err(PlanError::fulltext_index_not_found());
	};
	if !relation.is_base_table {
		return Err(unsupported("is only supported over the columns of a table"));
	}
	if bound.iter().any(|column| {
		column.relation_index != first.relation_index
			|| column.correlation_depth != 0
			|| column.id_table.is_some()
			|| column.link_table.is_some()
	}) {
		return Err(PlanError::fulltext_index_not_found());
	}
	let covers = |index: &crate::catalog::FulltextIndexInfo| {
		index.columns.len() == bound.len()
			&& bound.iter().all(|column| {
				index.columns.iter().any(|covered| policy.idents_match(covered, &column.column))
			})
	};
	// A catalog that defers the refusals that rest on the schema is asked again once it holds the
	// indexes, so it is not told that none covers the columns.
	if !indexes.iter().any(covers) && !catalog.defers_schema_checks() {
		return Err(PlanError::fulltext_index_not_found());
	}

	let search = match search_text(query, catalog)? {
		Some(text) => Some(match mode {
			SearchMode::Boolean => fulltext::boolean(&text).map_err(|error| match error {
				SearchError::Syntax(message) => PlanError::search_syntax(message),
				SearchError::Unsupported(what) => {
					unsupported(&format!("IN BOOLEAN MODE with {what} is not supported"))
				}
			})?,
			SearchMode::NaturalLanguage => fulltext::natural_language(&text),
		}),
		None => None,
	};
	let base = scope.next_match_refs(bound.len())?;
	let mut args = Vec::with_capacity(LEADING_ARGUMENTS + bound.len());
	args.push(BoundExpr::Literal(BoundLiteral::Boolean(false)));
	args.push(BoundExpr::Literal(BoundLiteral::Integer(base)));
	args.push(BoundExpr::Literal(match &search {
		Some(search) => BoundLiteral::String(search.encode()),
		None => BoundLiteral::Null,
	}));
	args.extend(bound.into_iter().map(BoundExpr::Column));
	Ok(BoundExpr::FunctionCall {
		name: MATCH_FUNCTION.to_owned(),
		args,
		distinct: false,
	})
}

/// The text of the search string `query`, `Some("")` for a string that holds nothing, and `None`
/// for a parameter whose value is not known.
fn search_text(query: &Expr, catalog: &dyn BinderCatalog) -> Result<Option<String>, PlanError> {
	match query {
		Expr::Literal(literal, _) => Ok(Some(match literal {
			MyLiteral::String(text)
			| MyLiteral::IntroducedString {
				value: text,
				..
			} => text.clone(),
			MyLiteral::Integer(number) => number.to_string(),
			MyLiteral::Unsigned(number) => number.to_string(),
			MyLiteral::Decimal(text) => text.clone(),
			MyLiteral::Null => String::new(),
			MyLiteral::Float(_)
			| MyLiteral::Boolean(_)
			| MyLiteral::HexString(_)
			| MyLiteral::IntroducedHexString {
				..
			}
			| MyLiteral::BitString(_) => {
				return Err(unsupported("with this kind of literal is not supported"));
			}
		})),
		Expr::Param(number, _) => Ok(match catalog.parameter_value(*number) {
			Some(ParameterValue::Text(text)) => Some(text),
			Some(ParameterValue::Null) => Some(String::new()),
			None => None,
		}),
		Expr::ColumnRef(_) => Err(PlanError::incorrect_against_arguments()),
		Expr::UserVar(..)
		| Expr::SystemVar {
			..
		}
		| Expr::UnaryOp {
			..
		}
		| Expr::BinaryOp {
			..
		}
		| Expr::FunctionCall {
			..
		}
		| Expr::Cast {
			..
		}
		| Expr::Case {
			..
		}
		| Expr::InList {
			..
		}
		| Expr::InSubquery {
			..
		}
		| Expr::Quantified {
			..
		}
		| Expr::Between {
			..
		}
		| Expr::IsNull {
			..
		}
		| Expr::IsTruthValue {
			..
		}
		| Expr::Exists {
			..
		}
		| Expr::Subquery {
			..
		}
		| Expr::Collate {
			..
		}
		| Expr::Interval {
			..
		}
		| Expr::MatchAgainst {
			..
		} => Err(unsupported("is only supported with a string literal or a parameter")),
	}
}

/// Whether `expr` is a bound search that is a condition.
pub(crate) fn is_condition(expr: &BoundExpr) -> bool {
	matches!(
		expr,
		BoundExpr::FunctionCall { name, args, .. }
			if name == MATCH_FUNCTION
				&& matches!(args.first(), Some(BoundExpr::Literal(BoundLiteral::Boolean(true))))
	)
}

/// `expr`, a predicate judged for truth (a `WHERE` or a `HAVING`), with the searches it is made of
/// bound as conditions: the searches that stand for a whole operand of its `AND`, `OR` and `NOT`.
pub(crate) fn as_condition(expr: BoundExpr) -> BoundExpr {
	mark(expr, false)
}

/// [`as_condition`] for `expr`, which is under an odd number of `NOT`s when `negated`.
fn mark(expr: BoundExpr, negated: bool) -> BoundExpr {
	match expr {
		BoundExpr::FunctionCall {
			name,
			mut args,
			distinct,
		} if name == MATCH_FUNCTION => {
			if let Some(flag) = args.first_mut() {
				*flag = BoundExpr::Literal(if negated {
					BoundLiteral::Integer(NEGATED)
				} else {
					BoundLiteral::Boolean(true)
				});
			}
			BoundExpr::FunctionCall {
				name,
				args,
				distinct,
			}
		}
		BoundExpr::Binary {
			left,
			op: op @ (BoundBinaryOp::And | BoundBinaryOp::Or),
			right,
		} => BoundExpr::Binary {
			left: Box::new(mark(*left, negated)),
			op,
			right: Box::new(mark(*right, negated)),
		},
		BoundExpr::Unary {
			op: BoundUnaryOp::Not,
			expr,
		} => BoundExpr::Unary {
			op: BoundUnaryOp::Not,
			expr: Box::new(mark(*expr, !negated)),
		},
		other @ (BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
			..
		}
		| BoundExpr::Binary {
			..
		}
		| BoundExpr::Unary {
			..
		}
		| BoundExpr::FunctionCall {
			..
		}
		| BoundExpr::Case {
			..
		}
		| BoundExpr::Between {
			..
		}
		| BoundExpr::InList {
			..
		}
		| BoundExpr::IsNull {
			..
		}
		| BoundExpr::Cast {
			..
		}
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		}) => other,
	}
}

/// A search read back from its call.
struct Call<'a> {
	condition: bool,
	negated: bool,
	base: i64,
	search: Option<Search>,
	columns: Vec<&'a BoundColumnRef>,
}

impl<'a> Call<'a> {
	fn read(args: &'a [BoundExpr]) -> Result<Self, PlanError> {
		let malformed = || unsupported("is not a statement MySQL accepts");
		let (
			Some(BoundExpr::Literal(mode)),
			Some(BoundExpr::Literal(BoundLiteral::Integer(base))),
			Some(BoundExpr::Literal(search)),
		) = (args.first(), args.get(1), args.get(2))
		else {
			return Err(malformed());
		};
		let (condition, negated) = match mode {
			BoundLiteral::Boolean(condition) => (*condition, false),
			BoundLiteral::Integer(NEGATED) => (false, true),
			BoundLiteral::Integer(_)
			| BoundLiteral::Unsigned(_)
			| BoundLiteral::Float(_)
			| BoundLiteral::Numeric(_)
			| BoundLiteral::String(_)
			| BoundLiteral::Null => return Err(malformed()),
		};
		let search = match search {
			BoundLiteral::String(text) => Some(Search::decode(text).ok_or_else(malformed)?),
			BoundLiteral::Null => None,
			BoundLiteral::Integer(_)
			| BoundLiteral::Unsigned(_)
			| BoundLiteral::Float(_)
			| BoundLiteral::Numeric(_)
			| BoundLiteral::Boolean(_) => return Err(malformed()),
		};
		let columns = args[LEADING_ARGUMENTS..]
			.iter()
			.map(|arg| match arg {
				BoundExpr::Column(column) => Ok(column),
				BoundExpr::Literal(_)
				| BoundExpr::Access {
					..
				}
				| BoundExpr::Param {
					..
				}
				| BoundExpr::Binary {
					..
				}
				| BoundExpr::Unary {
					..
				}
				| BoundExpr::FunctionCall {
					..
				}
				| BoundExpr::Case {
					..
				}
				| BoundExpr::Between {
					..
				}
				| BoundExpr::InList {
					..
				}
				| BoundExpr::IsNull {
					..
				}
				| BoundExpr::Cast {
					..
				}
				| BoundExpr::Collate {
					..
				}
				| BoundExpr::ScalarSubquery(_)
				| BoundExpr::Exists(_)
				| BoundExpr::InSubquery {
					..
				}
				| BoundExpr::ArraySubquery(_)
				| BoundExpr::WindowFunction {
					..
				}
				| BoundExpr::UserVar(_)
				| BoundExpr::SystemVar {
					..
				} => Err(malformed()),
			})
			.collect::<Result<Vec<_>, _>>()?;
		Ok(Self {
			condition,
			negated,
			base: *base,
			search,
			columns,
		})
	}
}

fn bool_literal(value: bool) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Bool(value))
}

fn and(left: LogicalExpr, right: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(left),
		op: BinaryOperator::And,
		right: Box::new(right),
	}
}

fn or(left: LogicalExpr, right: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(left),
		op: BinaryOperator::Or,
		right: Box::new(right),
	}
}

fn matches(
	column: &LogicalExpr,
	reference: Option<u8>,
	operator: BooleanOperator,
	text: &str,
) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(column.clone()),
		op: BinaryOperator::Matches(MatchesOperator {
			rf: reference,
			operator,
		}),
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(text)))),
	}
}

/// Fold `parts` with `join`, `None` for none.
fn fold(
	parts: impl IntoIterator<Item = LogicalExpr>,
	join: fn(LogicalExpr, LogicalExpr) -> LogicalExpr,
) -> Option<LogicalExpr> {
	parts.into_iter().reduce(join)
}

/// Whether a row has the word `word`: any column of the index holds it.
fn has_word(columns: &[LogicalExpr], word: &str) -> LogicalExpr {
	fold(columns.iter().map(|column| matches(column, None, BooleanOperator::And, word)), or)
		.unwrap_or_else(|| bool_literal(false))
}

/// The predicate the units of `search` make over `columns`: a row is a match when every required
/// unit is in it, no excluded word is, and, with no required unit, some optional word is.
///
/// A unit that holds several words (`baz.qux`) gives each of them its modifier: a required unit
/// needs all of its words, and an excluded or an optional one acts on each word alone. A word the
/// index leaves out is in no row. A required unit that has one matches nothing, and an excluded or
/// an optional word of it is left out.
fn predicate(search: &Search, columns: &[LogicalExpr]) -> LogicalExpr {
	let mut required = Vec::new();
	let mut excluded = Vec::new();
	let mut optional = Vec::new();
	for unit in &search.units {
		match unit.presence {
			Presence::Required => {
				if !unit.is_satisfiable() {
					return bool_literal(false);
				}
				required.extend(unit.words.iter().map(|word| has_word(columns, word)));
			}
			Presence::Excluded => excluded.extend(
				unit.words
					.iter()
					.filter(|word| fulltext::is_indexed_word(word))
					.map(|word| has_word(columns, word)),
			),
			Presence::Optional => optional.extend(
				unit.words
					.iter()
					.filter(|word| fulltext::is_indexed_word(word))
					.map(|word| has_word(columns, word)),
			),
		}
	}
	let wanted = if required.is_empty() {
		match fold(optional, or) {
			Some(any) => any,
			None => return bool_literal(false),
		}
	} else {
		match fold(required, and) {
			Some(all) => all,
			None => return bool_literal(false),
		}
	};
	match fold(excluded, or) {
		Some(any) => and(
			wanted,
			LogicalExpr::Prefix {
				op: PrefixOperator::Not,
				expr: Box::new(any),
			},
		),
		None => wanted,
	}
}

/// The reference of the match of column `index` of a call that numbers its matches from `base`.
fn reference(base: i64, index: usize) -> Result<u8, PlanError> {
	i64::try_from(index)
		.ok()
		.and_then(|index| base.checked_add(index))
		.and_then(|reference| u8::try_from(reference).ok())
		.ok_or_else(|| unsupported("is used too many times in one statement"))
}

/// The matches that score the words that count of `search`, one for each column.
fn scoring_matches(
	call: &Call<'_>,
	search: &Search,
	columns: &[LogicalExpr],
) -> Result<Vec<LogicalExpr>, PlanError> {
	let words = search.scored_words();
	if words.is_empty() {
		return Ok(Vec::new());
	}
	let text = words.join(" ");
	columns
		.iter()
		.enumerate()
		.map(|(index, column)| {
			Ok(matches(column, Some(reference(call.base, index)?), BooleanOperator::Or, &text))
		})
		.collect()
}

/// Lower a call of [`MATCH_FUNCTION`] with `args`: the predicate for a condition, and the
/// relevance for a value.
pub(crate) fn lower_match(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let call = Call::read(args)?;
	if call.negated {
		return Err(unsupported(
			"under NOT is not supported: compare its relevance with 0 instead",
		));
	}
	let Some(search) = &call.search else {
		return Err(unsupported(
			"needs a search string that is known where the statement is lowered",
		));
	};
	let columns = call
		.columns
		.iter()
		.map(|column| lower_bound_expr(&BoundExpr::Column((*column).clone()), policy))
		.collect::<Result<Vec<_>, _>>()?;
	if call.condition {
		return Ok(predicate(search, &columns));
	}
	// The engine evaluates a match only where the statement's `WHERE` clause plans it, so the
	// relevance is read from the scores of the scoring matches ([`carrier`]) alone. A row that the
	// predicate rejects but that holds a word that counts therefore has the relevance of that
	// word, where MySQL gives such a row none.
	if scoring_matches(&call, search, &columns)?.is_empty() {
		return Ok(LogicalExpr::Literal(LogicalLiteral::Float(0.0)));
	}
	let scores = (0..columns.len())
		.map(|index| {
			Ok(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("search::score".to_owned()),
				args: vec![LogicalExpr::Literal(LogicalLiteral::Integer(i64::from(reference(
					call.base, index,
				)?)))],
			})))
		})
		.collect::<Result<Vec<_>, PlanError>>()?;
	Ok(fold(scores, |sum, score| LogicalExpr::Binary {
		left: Box::new(sum),
		op: BinaryOperator::Add,
		right: Box::new(score),
	})
	.unwrap_or(LogicalExpr::Literal(LogicalLiteral::Float(0.0))))
}

/// The calls of [`MATCH_FUNCTION`] that are values in `expr`, in the order they are read, without
/// those of subqueries.
fn value_calls(expr: &BoundExpr, found: &mut Vec<BoundExpr>) {
	if let BoundExpr::FunctionCall {
		name,
		..
	} = expr
		&& name == MATCH_FUNCTION
	{
		if !is_condition(expr) && !found.contains(expr) {
			found.push(expr.clone());
		}
		return;
	}
	expr.for_each_child(&mut |child| value_calls(child, found));
}

/// What a select that reads the relevance of a search adds to its `WHERE` clause: for each such
/// search, its scoring matches, `OR`ed with `TRUE`. `None` for a select that reads no relevance.
///
/// The engine scores a match only where the `WHERE` clause holds it. A select that groups,
/// aggregates, removes duplicates, combines queries or has a window function is refused: its rows
/// are not those of the table, so a score is not read from a row.
pub(crate) fn carrier(
	select: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	let mut calls = Vec::new();
	for target in &select.targets {
		value_calls(&target.expr, &mut calls);
	}
	if let Some(condition) = &select.where_clause {
		value_calls(condition, &mut calls);
	}
	for group in &select.group_by {
		value_calls(group, &mut calls);
	}
	if let Some(having) = &select.having {
		value_calls(having, &mut calls);
	}
	for order in &select.order_by {
		value_calls(&order.expr, &mut calls);
	}
	if calls.is_empty() {
		return Ok(None);
	}
	if select.set_op.is_some()
		|| select.distinct.is_some()
		|| select.having.is_some()
		|| select.group.is_some()
		|| !select.group_by.is_empty()
		|| select.targets.iter().any(|target| {
			target.expr.contains_window()
				|| super::expr::bound_expr_contains_aggregate(&target.expr)
		}) {
		return Err(unsupported(
			"in a select list or an ORDER BY of a query that groups, aggregates, removes \
			 duplicates or combines queries is not supported",
		));
	}
	let mut carried = Vec::new();
	for call in &calls {
		let BoundExpr::FunctionCall {
			args,
			..
		} = call
		else {
			continue;
		};
		let call = Call::read(args)?;
		let Some(search) = &call.search else {
			return Err(unsupported(
				"needs a search string that is known where the statement is lowered",
			));
		};
		let columns = call
			.columns
			.iter()
			.map(|column| lower_bound_expr(&BoundExpr::Column((*column).clone()), policy))
			.collect::<Result<Vec<_>, _>>()?;
		if let Some(scoring) = fold(scoring_matches(&call, search, &columns)?, or) {
			carried.push(or(scoring, bool_literal(true)));
		}
	}
	Ok(fold(carried, and))
}
