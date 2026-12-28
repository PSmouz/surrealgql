//! Lowering from BoundSelect to SurrealDB `LogicalOp`.

use std::borrow::Cow;

use surrealdb_expr::expr::logical::{
	EvalFrame, JoinKind, LogicalAggregate, LogicalCall, LogicalDistinct, LogicalEval, LogicalExpr,
	LogicalField, LogicalFields, LogicalFilter, LogicalIf, LogicalJoin, LogicalLet, LogicalLimit,
	LogicalLiteral, LogicalOp, LogicalOrder, LogicalOrdering, LogicalProject, LogicalRecordIdKey,
	LogicalSequence, LogicalSort, LogicalSource, LogicalSplit, LogicalSubquery, LogicalUnionAll,
	LogicalValues, LogicalWindow, LogicalWindowCall, OutputPath, RelationAlias, SourceRef,
	WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunction,
};
use surrealdb_expr::expr::{BinaryOperator, Function, Param, PrefixOperator};
use surrealdb_strand::{Strand, TableName};

use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{
	BoundBinaryOp, BoundColumnRef, BoundDistinct, BoundExpr, BoundJoinCondition, BoundJoinType,
	BoundLiteral, BoundOrder, BoundSelect, BoundSetOpKind, BoundSetOperation, BoundTableSource,
	BoundTarget,
};
use crate::lower::expr::{
	bound_expr_contains_aggregate, lower_bound_expr, lower_bound_order, lower_bound_target,
	lower_column_raw, lower_lookup_predicate, lower_parent_column, pg_bool_spelling,
};
use crate::lower::group_derived::with_derived_group_keys;
use crate::lower::id_key::{id_column, is_key_or_link, key_of, key_read_as, record_of};
use crate::lower::link::{LinkOperand, link_column, link_operand, lower_stored, same_table_pair};
use crate::lower::window::{Windows, aggregate_calls, may_be_volatile};
use crate::output_keys::{natural_name, output_keys};

mod intersect_except;

/// Lower a fully bound SQL `BoundSelect` into a SurrealDB `LogicalOp` execution plan.
///
/// The plan answers the select to a client, which reads each column by position. When the select's
/// columns are all listed, every row holds each column under its own field, the one the
/// [`ResultColumn::key`](crate::ResultColumn::key) of the select's descriptor names.
pub fn lower_bound_select(
	select: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	lower_bound_select_internal(select, false, true, policy)
}

/// Lower `select` as the derived table it is where a statement reads it as a source: its rows are
/// objects, read by the names the query that reads them gives their columns.
pub(crate) fn lower_bound_derived(
	select: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	lower_bound_select_internal(select, false, false, policy)
}

/// Lower a subquery `BoundSelect` where single-column rows should be emitted as bare values.
pub fn lower_bound_subquery(
	select: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	lower_bound_select_internal(select, true, false, policy)
}

mod grouping;
pub(crate) mod truth;

use truth::lower_truth;

/// The targets as a select's rows hold them: with `keys`, each under its field, which the target
/// then names as its alias. Without, the rows are read by the names the engine gives their fields:
/// a derived table is read by the name its enclosing query uses for a column, and a select with a
/// wildcard has columns that are known only from its rows.
fn keyed_targets(targets: &[BoundTarget], keys: Option<Vec<String>>) -> Cow<'_, [BoundTarget]> {
	let Some(keys) = keys else {
		return Cow::Borrowed(targets);
	};
	Cow::Owned(
		targets
			.iter()
			.zip(keys)
			.map(|(target, key)| BoundTarget {
				alias: Some(key),
				..target.clone()
			})
			.collect(),
	)
}

/// The hidden column a SELECT with set-returning `UNNEST` targets splits on.
const UNNEST_COLUMN: &str = "__sql_unnest";

/// What a set-returning call yields from its first argument.
#[derive(Clone, Copy)]
enum SetValues<'a> {
	/// `UNNEST(array)`: the elements of the array.
	Elements,
	/// `GENERATE_SUBSCRIPTS(array, 1)`: the positions of the elements, from one.
	Positions,
	/// `GENERATE_SERIES(start, stop [, step])`: the integers from the argument up to `stop`.
	Series(&'a BoundExpr, Option<&'a BoundExpr>),
	/// `json[b]_array_elements[_text](doc)`: elements of a JSON array.
	JsonElements {
		as_text: bool,
	},
	/// `json[b]_object_keys(doc)`: keys of a JSON object.
	JsonObjectKeys,
	/// `json[b]_each[_text](doc)`: values of a JSON object in key order.
	JsonEachValues {
		as_text: bool,
	},
	/// 1-based row number (`WITH ORDINALITY`) matching the sibling set-returning calls.
	Ordinality,
}

/// A select-list target that is a bare set-returning call: its position, its first argument and
/// the values it yields from it.
type SetReturningTarget<'a> = (usize, &'a BoundExpr, SetValues<'a>);

/// Unwrap an outer `CAST(... AS bigint)` around an internal `ORDINALITY` marker.
fn is_ordinality_expr(expr: &BoundExpr) -> bool {
	match expr {
		BoundExpr::FunctionCall {
			name,
			args,
			..
		} => name == crate::functions::ORDINALITY && args.is_empty(),
		BoundExpr::Cast {
			expr: inner,
			..
		} => is_ordinality_expr(inner),
		BoundExpr::Literal(_)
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
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => false,
	}
}

/// Classify a bare set-returning function call into its first argument and [`SetValues`].
fn classify_srf(expr: &BoundExpr) -> Option<(&BoundExpr, SetValues<'_>)> {
	if is_ordinality_expr(expr) {
		return Some((expr, SetValues::Ordinality));
	}
	let BoundExpr::FunctionCall {
		name,
		args,
		..
	} = expr
	else {
		return None;
	};
	if name == "unnest" && args.len() == 1 {
		Some((&args[0], SetValues::Elements))
	} else if name == "generate_subscripts"
		&& args.len() == 2
		&& matches!(args[1], BoundExpr::Literal(BoundLiteral::Integer(1)))
	{
		Some((&args[0], SetValues::Positions))
	} else if name == "generate_series" && args.len() == 2 {
		Some((&args[0], SetValues::Series(&args[1], None)))
	} else if name == "generate_series" && args.len() == 3 {
		Some((&args[0], SetValues::Series(&args[1], Some(&args[2]))))
	} else if matches!(name.as_str(), "jsonb_array_elements" | "json_array_elements")
		&& args.len() == 1
	{
		Some((
			&args[0],
			SetValues::JsonElements {
				as_text: false,
			},
		))
	} else if matches!(name.as_str(), "jsonb_array_elements_text" | "json_array_elements_text")
		&& args.len() == 1
	{
		Some((
			&args[0],
			SetValues::JsonElements {
				as_text: true,
			},
		))
	} else if matches!(name.as_str(), "jsonb_object_keys" | "json_object_keys") && args.len() == 1 {
		Some((&args[0], SetValues::JsonObjectKeys))
	} else if matches!(name.as_str(), "jsonb_each" | "json_each") && args.len() == 1 {
		Some((
			&args[0],
			SetValues::JsonEachValues {
				as_text: false,
			},
		))
	} else if matches!(name.as_str(), "jsonb_each_text" | "json_each_text") && args.len() == 1 {
		Some((
			&args[0],
			SetValues::JsonEachValues {
				as_text: true,
			},
		))
	} else {
		None
	}
}

/// The select-list targets that are bare set-returning calls, in order.
fn unnest_targets(select: &BoundSelect) -> Vec<SetReturningTarget<'_>> {
	select
		.targets
		.iter()
		.enumerate()
		.filter_map(|(index, target)| {
			classify_srf(&target.expr).map(|(arg, values)| (index, arg, values))
		})
		.collect()
}

/// A `LIMIT` or `OFFSET`, which is a row count: a parameter that holds text is read as the
/// integer it spells, as a client that sends every parameter as text needs.
fn lower_row_count(expr: &BoundExpr, policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	Ok(key_read_as(crate::ir::KeyRead::Int, lower_bound_expr(expr, policy)?))
}

/// Lower a JSON document argument for a set-returning JSON function: a string literal is decoded
/// as JSON, while any other value is passed as-is (or decoded if it evaluates to a string).
fn json_srf_document(arg: &BoundExpr, policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let value = lower_bound_expr(arg, policy)?;
	if matches!(arg, BoundExpr::Literal(BoundLiteral::String(_))) {
		Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("encoding::json::decode".to_string()),
			args: vec![value],
		})))
	} else {
		Ok(value)
	}
}

/// The values a set-returning call over `argument` advances through: the elements of the array,
/// their positions from one, the integers of a series, or the elements/entries of a JSON document.
fn set_returning_values(
	argument: &BoundExpr,
	values: SetValues<'_>,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if let SetValues::Series(stop, step) = values {
		let is_non_int = |bound: &BoundExpr| {
			matches!(bound, BoundExpr::Literal(BoundLiteral::Float(_) | BoundLiteral::Numeric(_)))
		};
		if is_non_int(argument) || is_non_int(stop) || step.is_some_and(is_non_int) {
			return Err(PlanError::UnsupportedExpression(
				"GENERATE_SERIES over bounds that are not integers".into(),
			));
		}
		let start = lower_bound_expr(argument, policy)?;
		let stop = lower_bound_expr(stop, policy)?;
		if let Some(step) = step {
			let step = lower_bound_expr(step, policy)?;
			return Ok(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("sql::generate_series".to_string()),
				args: vec![start, stop, step],
			})));
		}
		// An inclusive range reads each end once and holds the largest integer, and is empty when
		// `stop` is before `start`.
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::range".to_string()),
			args: vec![LogicalExpr::Binary {
				left: Box::new(start),
				op: BinaryOperator::RangeInclusive,
				right: Box::new(stop),
			}],
		})));
	}
	if let SetValues::JsonElements {
		as_text,
	} = values
	{
		let doc = json_srf_document(argument, policy)?;
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("sql::json_array_elements".to_string()),
			args: vec![doc, LogicalExpr::Literal(LogicalLiteral::Bool(as_text))],
		})));
	}
	if matches!(values, SetValues::JsonObjectKeys) {
		let doc = json_srf_document(argument, policy)?;
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("sql::json_object_keys".to_string()),
			args: vec![doc],
		})));
	}
	if let SetValues::JsonEachValues {
		as_text,
	} = values
	{
		let doc = json_srf_document(argument, policy)?;
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("sql::json_each_values".to_string()),
			args: vec![doc, LogicalExpr::Literal(LogicalLiteral::Bool(as_text))],
		})));
	}
	let array = lower_bound_expr(argument, policy)?;
	let elements = if matches!(values, SetValues::Positions) {
		// The first position of an array is one; a vector column of the catalog is numbered
		// from zero.
		let first = i64::from(!matches!(
			argument,
			BoundExpr::Column(BoundColumnRef {
				declared_type: crate::SqlType::Int2Vector | crate::SqlType::OidVector,
				..
			})
		));
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::range".to_string()),
			args: vec![
				LogicalExpr::Literal(LogicalLiteral::Integer(first)),
				LogicalExpr::Binary {
					left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
						receiver: Function::Normal("array::len".to_string()),
						args: vec![array.clone()],
					}))),
					op: BinaryOperator::Add,
					right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(first))),
				},
			],
		}))
	} else {
		array.clone()
	};
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(
			LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("type::is_array".to_string()),
				args: vec![array],
			})),
			elements,
		)],
		otherwise: Some(LogicalExpr::Array(Vec::new())),
	})))
}

/// Build the zipped row array for a set of [`SetValues`] calls, handling `WITH ORDINALITY`
/// without evaluating sibling calls twice. When `with_present_flag` is set, every emitted row is
/// prefixed with `true` (and an empty result becomes `[[false]]`) so a `LEFT JOIN LATERAL` can
/// distinguish an empty set from a set containing a `NULL` element.
fn build_zipped_srf_rows(
	items: &[(&BoundExpr, SetValues<'_>)],
	with_present_flag: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let has_ordinality = items.iter().any(|(_, v)| matches!(v, SetValues::Ordinality));
	if !has_ordinality && !with_present_flag {
		let mut arrays = Vec::with_capacity(items.len());
		for (argument, values) in items {
			arrays.push(set_returning_values(argument, *values, policy)?);
		}
		return Ok(match <[LogicalExpr; 1]>::try_from(arrays) {
			Ok([array]) => array,
			Err(arrays) => LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::transpose".to_string()),
				args: vec![LogicalExpr::Array(arrays)],
			})),
		});
	}
	let mut base_arrays = Vec::with_capacity(items.len());
	let mut slot_sources: Vec<Option<usize>> = Vec::with_capacity(items.len());
	for (argument, values) in items {
		if matches!(values, SetValues::Ordinality) {
			slot_sources.push(None);
		} else {
			let idx = base_arrays.len();
			base_arrays.push(set_returning_values(argument, *values, policy)?);
			slot_sources.push(Some(idx));
		}
	}
	let base_count = base_arrays.len();
	let base_item = |i: usize| LogicalExpr::Index {
		base: Box::new(LogicalExpr::Current),
		index: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(i as i64))),
	};
	let max_len = if base_count == 0 {
		LogicalExpr::Literal(LogicalLiteral::Integer(0))
	} else if base_count == 1 {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::len".to_string()),
			args: vec![base_item(0)],
		}))
	} else {
		let lens = (0..base_count)
			.map(|i| {
				LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("array::len".to_string()),
					args: vec![base_item(i)],
				}))
			})
			.collect();
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("math::max".to_string()),
			args: vec![LogicalExpr::Array(lens)],
		}))
	};
	let ord_array = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("array::range".to_string()),
		args: vec![LogicalExpr::Binary {
			left: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(1))),
			op: BinaryOperator::RangeInclusive,
			right: Box::new(max_len.clone()),
		}],
	}));
	let mut transposed_inputs = Vec::with_capacity(items.len() + usize::from(with_present_flag));
	if with_present_flag {
		transposed_inputs.push(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::repeat".to_string()),
			args: vec![LogicalExpr::Literal(LogicalLiteral::Bool(true)), max_len.clone()],
		})));
	}
	for src in slot_sources {
		match src {
			Some(idx) => transposed_inputs.push(base_item(idx)),
			None => transposed_inputs.push(ord_array.clone()),
		}
	}
	let zipped = if transposed_inputs.len() == 1 {
		transposed_inputs.into_iter().next().expect("checked len == 1")
	} else {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::transpose".to_string()),
			args: vec![LogicalExpr::Array(transposed_inputs)],
		}))
	};
	let body = if with_present_flag {
		let is_empty = LogicalExpr::Binary {
			left: Box::new(max_len),
			op: BinaryOperator::Equal,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
		};
		LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				is_empty,
				LogicalExpr::Array(vec![LogicalExpr::Array(vec![LogicalExpr::Literal(
					LogicalLiteral::Bool(false),
				)])]),
			)],
			otherwise: Some(zipped),
		}))
	} else {
		zipped
	};
	Ok(LogicalExpr::Optional {
		base: Box::new(LogicalExpr::Array(base_arrays)),
		then: Box::new(body),
	})
}

/// Expand each row of `op` into one row per element of the arrays `unnested` names.
///
/// Several set-returning targets of one select list advance together, as PostgreSQL evaluates
/// them: row `i` carries element `i` of every array, and a shorter array is padded with NULL up
/// to the longest. The arrays are zipped into the hidden [`UNNEST_COLUMN`] and the rows are split
/// on it. A split reads the column of the projected row it names, so the projection that carries
/// the column and the split form a pipeline of their own, and each target then reads its position
/// of the column from the rows it delivers ([`unnested_field`]). An argument that is not an array
/// has no elements.
fn split_unnested(
	op: LogicalOp,
	unnested: &[SetReturningTarget<'_>],
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let items: Vec<(&BoundExpr, SetValues<'_>)> =
		unnested.iter().map(|(_, argument, values)| (*argument, *values)).collect();
	let lone = items.len() == 1;
	let zipped = build_zipped_srf_rows(&items, false, policy)?;
	let with_column = LogicalOp::Project(LogicalProject {
		input: Box::new(op),
		fields: LogicalFields::Select(vec![
			LogicalField::All,
			LogicalField::user(zipped, Some(OutputPath::field(UNNEST_COLUMN.to_owned()))),
		]),
		omit: vec![],
	});
	// A row whose arrays are all empty splits into a row that holds an empty array instead of an
	// element, and is dropped.
	let split = LogicalOp::Subquery(LogicalSubquery {
		input: Box::new(LogicalOp::Split(LogicalSplit {
			input: Box::new(with_column),
			exprs: vec![LogicalExpr::Field(UNNEST_COLUMN.into())],
		})),
	});
	let column = || LogicalExpr::Field(UNNEST_COLUMN.into());
	let non_empty = LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::len".to_string()),
			args: vec![column()],
		}))),
		op: BinaryOperator::MoreThan,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
	};
	// An element of a lone target may be any value, and only an array can be empty.
	let predicate = if lone {
		LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("type::is_array".to_string()),
					args: vec![column()],
				})),
				non_empty,
			)],
			otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Bool(true))),
		}))
	} else {
		non_empty
	};
	Ok(LogicalOp::Filter(LogicalFilter {
		input: Box::new(split),
		predicate,
	}))
}

/// The projected field of the `slot`-th of `count` `UNNEST` targets after [`split_unnested`].
fn unnested_field(target: &BoundTarget, slot: usize, count: usize) -> LogicalField {
	let column = LogicalExpr::Field(UNNEST_COLUMN.into());
	let element = if count == 1 {
		column
	} else {
		LogicalExpr::Index {
			base: Box::new(column),
			index: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(slot as i64))),
		}
	};
	let natural = if let BoundExpr::FunctionCall {
		name,
		..
	} = &target.expr
	{
		name.clone()
	} else {
		"unnest".to_owned()
	};
	let alias = target.alias.clone().unwrap_or(natural);
	LogicalField::user(element, Some(OutputPath::field(alias)))
}

/// A set-returning call in the target of a `LATERAL` subquery or `FROM` function.
type SetReturning<'a> = (&'a BoundExpr, SetValues<'a>);

/// The key of the `slot`-th set-returning call in the object that the lateral relation `alias_idx`
/// holds while its targets are lowered. The object is the relation's own: no row of the left side
/// holds a field of it.
fn lateral_slot(slot: usize) -> String {
	format!("slot{slot}")
}

/// The key holding whether a `LEFT JOIN LATERAL` row had a real element rather than a NULL pad.
const LATERAL_PRESENT: &str = "__sql_ok";

/// `expr` with each set-returning call it holds replaced by the column of the lateral relation
/// `alias_idx` that carries the element of the call, which `calls` collects in order. Such a call
/// may stand in an expression over other values, as in `GENERATE_SUBSCRIPTS(a, 1) + 1`; it may not
/// stand under a call that is not an operator or a cast.
fn replace_set_returning<'a>(
	expr: &'a BoundExpr,
	alias_idx: usize,
	calls: &mut Vec<SetReturning<'a>>,
) -> Result<BoundExpr, PlanError> {
	let slot_column = |slot: usize| {
		BoundExpr::Column(BoundColumnRef {
			relation_index: alias_idx + 1,
			relation_name: RelationAlias::new(alias_idx).name().to_string(),
			column: lateral_slot(slot),
			declared_type: crate::SqlType::Unknown,
			correlation_depth: 0,
			id_table: None,
			link_table: None,
			enum_column: None,
			composite: None,
			declared_sql: None,
			collation: None,
			detached_id: false,
			aggregate_output: false,
			key_read: crate::ir::KeyRead::None,
			also_in: Vec::new(),
			carried_as: None,
		})
	};
	if let BoundExpr::FunctionCall {
		..
	} = expr
		&& let Some(classified) = classify_srf(expr)
	{
		calls.push(classified);
		return Ok(slot_column(calls.len() - 1));
	}
	match expr {
		BoundExpr::Binary {
			left,
			op,
			right,
		} => Ok(BoundExpr::Binary {
			left: Box::new(replace_set_returning(left, alias_idx, calls)?),
			op: *op,
			right: Box::new(replace_set_returning(right, alias_idx, calls)?),
		}),
		BoundExpr::Unary {
			op,
			expr,
		} => Ok(BoundExpr::Unary {
			op: *op,
			expr: Box::new(replace_set_returning(expr, alias_idx, calls)?),
		}),
		BoundExpr::Cast {
			expr,
			target_type,
		} => Ok(BoundExpr::Cast {
			expr: Box::new(replace_set_returning(expr, alias_idx, calls)?),
			target_type: target_type.clone(),
		}),
		other @ (BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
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
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		}) => {
			if contains_set_returning(other) {
				return Err(PlanError::UnsupportedExpression(
					"a set-returning call under a function in a LATERAL target".into(),
				));
			}
			Ok(other.clone())
		}
	}
}

/// Whether `expr` holds a set-returning function call.
fn contains_set_returning(expr: &BoundExpr) -> bool {
	match expr {
		BoundExpr::FunctionCall {
			name,
			args,
			..
		} => {
			matches!(
				name.as_str(),
				"unnest"
					| "generate_subscripts"
					| "generate_series"
					| "jsonb_array_elements"
					| "json_array_elements"
					| "jsonb_array_elements_text"
					| "json_array_elements_text"
					| "jsonb_object_keys"
					| "json_object_keys"
					| "jsonb_each" | "json_each"
					| "jsonb_each_text"
					| "json_each_text"
			) || name == crate::functions::ORDINALITY
				|| args.iter().any(contains_set_returning)
		}
		BoundExpr::Binary {
			left,
			right,
			..
		} => contains_set_returning(left) || contains_set_returning(right),
		BoundExpr::Unary {
			expr,
			..
		}
		| BoundExpr::Cast {
			expr,
			..
		}
		| BoundExpr::Collate {
			expr,
			..
		} => contains_set_returning(expr),
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			operand.as_deref().is_some_and(contains_set_returning)
				|| branches.iter().any(|(when, then)| {
					contains_set_returning(when) || contains_set_returning(then)
				}) || else_expr.as_deref().is_some_and(contains_set_returning)
		}
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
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
		} => false,
	}
}

/// Extend each row of `left` with the lateral relation `alias_idx` whose columns are `targets`.
///
/// Supports `INNER`, `CROSS`, and `LEFT` joins (`LEFT` with `ON TRUE` or no condition). For
/// `INNER` / `CROSS`, left rows whose set-returning calls produce no rows are dropped before
/// splitting; for `LEFT`, they are retained with every lateral column set to `NULL`.
fn lower_lateral(
	left: LogicalOp,
	targets: &[BoundTarget],
	alias_idx: usize,
	join_type: BoundJoinType,
	condition: Option<&BoundJoinCondition>,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let outer = match join_type {
		BoundJoinType::Inner | BoundJoinType::Cross => false,
		BoundJoinType::Left => true,
		BoundJoinType::Right | BoundJoinType::Full => {
			return Err(PlanError::UnsupportedStatement(format!(
				"{join_type:?} join of a LATERAL subquery"
			)));
		}
	};
	if let Some(BoundJoinCondition::Using(_)) = condition {
		return Err(PlanError::UnsupportedStatement(
			"USING on a join of a LATERAL subquery".into(),
		));
	}
	if outer
		&& !matches!(
			condition,
			None | Some(BoundJoinCondition::On(BoundExpr::Literal(BoundLiteral::Boolean(true))))
		) {
		return Err(PlanError::UnsupportedStatement(
			"a left join of a LATERAL subquery on a condition other than TRUE".into(),
		));
	}
	let alias = RelationAlias::new(alias_idx);
	let mut calls = Vec::new();
	let replaced = targets
		.iter()
		.map(|target| replace_set_returning(&target.expr, alias_idx, &mut calls))
		.collect::<Result<Vec<_>, _>>()?;
	let mut op = left;
	let has_srf = !calls.is_empty();
	if has_srf {
		let count = calls.len();
		let zipped = build_zipped_srf_rows(&calls, outer, policy)?;
		let with_column = LogicalOp::Subquery(LogicalSubquery {
			input: Box::new(LogicalOp::Project(LogicalProject {
				input: Box::new(op),
				fields: LogicalFields::Select(vec![
					LogicalField::All,
					LogicalField::user(zipped, Some(OutputPath::field(alias.name()))),
				]),
				omit: vec![],
			})),
		});
		// Splitting an empty array leaves the row with that array as its value, so an inner/cross
		// join drops left rows with no elements before splitting.
		let to_split = if outer {
			with_column
		} else {
			LogicalOp::Filter(LogicalFilter {
				input: Box::new(with_column),
				predicate: LogicalExpr::Binary {
					left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
						receiver: Function::Normal("array::len".to_string()),
						args: vec![alias.field()],
					}))),
					op: BinaryOperator::MoreThan,
					right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
				},
			})
		};
		let split = LogicalOp::Subquery(LogicalSubquery {
			input: Box::new(LogicalOp::Split(LogicalSplit {
				input: Box::new(to_split),
				exprs: vec![alias.field()],
			})),
		});
		// The element of the split holds a value for each call: when `outer` is set, slot 0 is
		// the presence flag and calls occupy slots `1..=count`; otherwise for one call it is the
		// value directly and for several calls a tuple of them.
		let mut slots = Vec::with_capacity(count + usize::from(outer));
		if outer {
			slots.push((
				LATERAL_PRESENT.to_owned(),
				LogicalExpr::Index {
					base: Box::new(alias.field()),
					index: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
				},
			));
		}
		for slot in 0..count {
			let element = if !outer && count == 1 {
				alias.field()
			} else {
				let idx = (slot + usize::from(outer)) as i64;
				LogicalExpr::Index {
					base: Box::new(alias.field()),
					index: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(idx))),
				}
			};
			slots.push((lateral_slot(slot), element));
		}
		// A projection does not read a projection, so each one is a subquery of its own.
		op = LogicalOp::Subquery(LogicalSubquery {
			input: Box::new(LogicalOp::Project(LogicalProject {
				input: Box::new(split),
				fields: LogicalFields::Select(vec![
					LogicalField::All,
					LogicalField::user(
						LogicalExpr::Object(slots),
						Some(OutputPath::field(alias.name())),
					),
				]),
				omit: vec![],
			})),
		});
	}
	let mut members = Vec::with_capacity(targets.len());
	let mut null_members = Vec::with_capacity(targets.len());
	for (target, expr) in targets.iter().zip(&replaced) {
		let name = target.alias.clone().unwrap_or_default();
		members.push((name.clone(), lower_bound_expr(expr, policy)?));
		if outer && has_srf {
			null_members.push((name, LogicalExpr::Literal(LogicalLiteral::Null)));
		}
	}
	let row_object = if outer && has_srf {
		let present = alias.access(LATERAL_PRESENT);
		LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(present, LogicalExpr::Object(members))],
			otherwise: Some(LogicalExpr::Object(null_members)),
		}))
	} else {
		LogicalExpr::Object(members)
	};
	let projected = LogicalOp::Subquery(LogicalSubquery {
		input: Box::new(LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields: LogicalFields::Select(vec![
				LogicalField::All,
				LogicalField::user(row_object, Some(OutputPath::field(alias.name()))),
			]),
			omit: vec![],
		})),
	});
	if !outer && let Some(BoundJoinCondition::On(expr)) = condition {
		return Ok(LogicalOp::Filter(LogicalFilter {
			input: Box::new(projected),
			predicate: lower_where(expr, policy)?,
		}));
	}
	Ok(projected)
}

/// Extend each row of `left` with the rows `query`, a `LATERAL` subquery, answers over it.
///
/// `query` is lowered as a subquery of the projection that adds its rows, an array of objects
/// keyed by the names of its columns, to the row under the alias of the join. The rows are split on
/// that array and each is the relation of the join, as a joined relation's are. A row of `left`
/// that `query` answers no row over is dropped, and in a left join kept with the relation's
/// columns NULL. An `ON` condition filters the rows of an inner join; a left join takes only
/// `ON TRUE`, since a condition would have to decide which of the rows of the subquery match.
fn lower_lateral_query(
	left: LogicalOp,
	query: &BoundSelect,
	alias_idx: usize,
	join_type: BoundJoinType,
	condition: Option<&BoundJoinCondition>,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let outer = match join_type {
		BoundJoinType::Inner | BoundJoinType::Cross => false,
		BoundJoinType::Left => true,
		BoundJoinType::Right | BoundJoinType::Full => {
			return Err(PlanError::UnsupportedStatement(format!(
				"{join_type:?} join of a LATERAL subquery"
			)));
		}
	};
	if let Some(BoundJoinCondition::Using(_)) = condition {
		return Err(PlanError::UnsupportedStatement(
			"USING on a join of a LATERAL subquery".into(),
		));
	}
	let mut rows =
		LogicalExpr::Subquery(Box::new(lower_bound_select_internal(query, false, false, policy)?));
	if outer {
		if !matches!(
			condition,
			Some(BoundJoinCondition::On(BoundExpr::Literal(BoundLiteral::Boolean(true))))
		) {
			return Err(PlanError::UnsupportedStatement(
				"a left join of a LATERAL subquery on a condition other than TRUE".into(),
			));
		}
		if query.targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some()) {
			return Err(PlanError::UnsupportedStatement(
				"a left join of a LATERAL subquery that selects `*`".into(),
			));
		}
		let absent = LogicalExpr::Array(vec![LogicalExpr::Object(
			query
				.targets
				.iter()
				.map(|t| (target_output_name(t), LogicalExpr::Literal(LogicalLiteral::Null)))
				.collect(),
		)]);
		let no_rows = LogicalExpr::Binary {
			left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::len".to_string()),
				args: vec![LogicalExpr::Current],
			}))),
			op: BinaryOperator::Equal,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
		};
		// The rows are evaluated once, as the value the check reads.
		rows = LogicalExpr::Optional {
			base: Box::new(rows),
			then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(no_rows, absent)],
				otherwise: Some(LogicalExpr::Current),
			}))),
		};
	}
	let alias = RelationAlias::new(alias_idx);
	// A filter does not read a projection, so the projection is a subquery of its own.
	let with_rows = LogicalOp::Subquery(LogicalSubquery {
		input: Box::new(LogicalOp::Project(LogicalProject {
			input: Box::new(left),
			fields: LogicalFields::Select(vec![
				LogicalField::All,
				LogicalField::user(rows, Some(OutputPath::field(alias.name()))),
			]),
			omit: vec![],
		})),
	});
	// Splitting an empty array leaves the row with that array as its value, so an inner join drops
	// the rows that have no element before it splits.
	let with_rows = if outer {
		with_rows
	} else {
		LogicalOp::Filter(LogicalFilter {
			input: Box::new(with_rows),
			predicate: LogicalExpr::Binary {
				left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("array::len".to_string()),
					args: vec![alias.field()],
				}))),
				op: BinaryOperator::MoreThan,
				right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
			},
		})
	};
	let joined = LogicalOp::Subquery(LogicalSubquery {
		input: Box::new(LogicalOp::Split(LogicalSplit {
			input: Box::new(with_rows),
			exprs: vec![alias.field()],
		})),
	});
	match condition {
		Some(BoundJoinCondition::On(expr)) if !outer => Ok(LogicalOp::Filter(LogicalFilter {
			input: Box::new(joined),
			predicate: lower_where(expr, policy)?,
		})),
		_ => Ok(joined),
	}
}

/// Lower `select`, binding first the columns of the enclosing query that queries nested in it read
/// ([`BoundSelect::carried`]).
fn lower_bound_select_internal(
	select: &BoundSelect,
	as_value: bool,
	keyed: bool,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let op = lower_bound_select_pipeline(select, as_value, keyed, policy)?;
	Ok(bind_carried_columns(select, op))
}

/// `op`, the lowering of `select`, as a block that first binds each column `select` carries to its
/// parameter. The block is evaluated where `select` is, so a column is read once from the row of
/// the query above, as `$parent` reads it, and `op` and every query nested in it read the
/// parameter.
fn bind_carried_columns(select: &BoundSelect, op: LogicalOp) -> LogicalOp {
	if select.carried.is_empty() {
		return op;
	}
	let mut stmts: Vec<LogicalOp> = select
		.carried
		.iter()
		.map(|carried| {
			LogicalOp::Let(LogicalLet {
				name: carried.name.clone(),
				kind: None,
				value: Box::new(LogicalOp::Eval(LogicalEval {
					expr: lower_parent_column(&carried.column),
				})),
				synthetic: true,
			})
		})
		.collect();
	stmts.push(op);
	LogicalOp::Sequence(LogicalSequence {
		stmts,
	})
}

/// A `SELECT DISTINCT` that selects a column of a non-binary collation, as the `GROUP BY` of its
/// columns that it is equal to, or `None` for any other select.
///
/// A `DISTINCT` compares whole rows as values, so two spellings a collation holds equal would be
/// kept apart; a `GROUP BY` groups a collated column by its collation key and answers the first
/// spelling of each group, as `=`, `ORDER BY` and a unique index compare the column. A select
/// that aggregates, groups, has windows or a set operation, or selects a wildcard is left as it is.
fn collated_distinct_as_group_by(select: &BoundSelect) -> Result<Option<BoundSelect>, PlanError> {
	if !matches!(select.distinct, Some(BoundDistinct::All))
		|| select.set_op.is_some()
		|| !select.group_by.is_empty()
		|| select.having.is_some()
		|| !select.windows.is_empty()
		|| select.targets.iter().any(|t| {
			t.is_wildcard
				|| t.table_wildcard.is_some()
				|| t.expr.contains_window()
				|| bound_expr_contains_aggregate(&t.expr)
		}) || select.order_by.iter().any(|o| bound_expr_contains_aggregate(&o.expr))
	{
		return Ok(None);
	}
	let mut collated = false;
	for target in &select.targets {
		collated |= super::collation::resolve_collation(std::iter::once(&target.expr))?.is_some();
	}
	if !collated {
		return Ok(None);
	}
	// The `DISTINCT` orders its rows only by what it selects, as it does with no collation: a key
	// that is no selected column is refused (42P10) before the `GROUP BY`, which could order its
	// groups by any column, stands in for it.
	distinct_order_keys(&select.targets, &|t| t.expr.clone(), &|_| false, &select.order_by)?;
	let mut grouped = select.clone();
	grouped.distinct = None;
	grouped.group_by = select.targets.iter().map(|t| t.expr.clone()).collect();
	Ok(Some(grouped))
}

fn lower_bound_select_pipeline(
	select: &BoundSelect,
	as_value: bool,
	keyed: bool,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	if let Some(group) = &select.group {
		return grouping::lower_group(select, group, as_value, keyed, policy);
	}
	if let Some(grouped) = collated_distinct_as_group_by(select)? {
		return lower_bound_select_pipeline(&grouped, as_value, keyed, policy);
	}
	let windows = Windows::collect(select)?;

	// 1. FROM clause
	let mut op = match &select.from {
		None | Some(BoundTableSource::Values) => LogicalOp::Values(LogicalValues {
			expr: LogicalExpr::Array(vec![LogicalExpr::Object(vec![])]),
			for_update: select.for_update,
			written: false,
		}),
		Some(source) => {
			let sys = SystemCatalogCtx {
				user_tables: &select.user_tables,
				user_types: &select.user_types,
				user_schemas: &select.user_schemas,
				user_roles: &select.user_roles,
				user_sequences: &select.user_sequences,
				other_databases: &select.other_databases,
				database: select.database.as_deref().unwrap_or("test"),
			};
			lower_table_source(source, select.for_update, 0, policy, &sys)?
		}
	};

	// 2. WHERE clause, and the nearest-neighbour search an `ORDER BY` distance asks for
	let predicate =
		select.where_clause.as_ref().map(|expr| lower_where(expr, policy)).transpose()?;
	let predicate = match (predicate, crate::lower::vector_knn::knn_predicate(select, policy)?) {
		(Some(predicate), Some(search)) => Some(LogicalExpr::Binary {
			left: Box::new(predicate),
			op: BinaryOperator::And,
			right: Box::new(search),
		}),
		(predicate, search) => predicate.or(search),
	};
	// A relevance the select reads is scored by matches its WHERE clause holds.
	let predicate = match (predicate, crate::lower::fulltext::carrier(select, policy)?) {
		(Some(predicate), Some(carried)) => Some(LogicalExpr::Binary {
			left: Box::new(predicate),
			op: BinaryOperator::And,
			right: Box::new(carried),
		}),
		(predicate, carried) => predicate.or(carried),
	};
	if let Some(predicate) = predicate {
		op = push_filter_through_join(op, predicate);
	}

	// 3. GROUP BY & Aggregation
	if select.group_by.iter().any(bound_expr_contains_aggregate) {
		return Err(PlanError::AggregateNotAllowed("GROUP BY".into()));
	}
	let grouped = !select.group_by.is_empty();
	let has_aggregates = select.targets.iter().any(|t| bound_expr_contains_aggregate(&t.expr));
	let has_having_agg = select.having.as_ref().is_some_and(bound_expr_contains_aggregate);
	let has_order_agg = select.order_by.iter().any(|o| bound_expr_contains_aggregate(&o.expr));
	let is_aggregate = grouped
		|| has_aggregates
		|| has_having_agg
		|| has_order_agg
		|| select.having.is_some()
		|| windows.read_aggregates();
	// The windows of an aggregate select are computed over its groups, above its aggregation,
	// which computes every value they read; the windows of any other select over the rows its
	// WHERE clause keeps.
	let windowed_aggregate = is_aggregate && !windows.is_empty();

	let unnested = unnest_targets(select);
	if !unnested.is_empty() {
		if is_aggregate {
			return Err(PlanError::UnsupportedExpression(
				"UNNEST in the select list of an aggregate query".into(),
			));
		}
		op = split_unnested(op, &unnested, policy)?;
	}
	if !is_aggregate && !windows.is_empty() {
		op = windows.lower(op, &BoundExpr::clone, policy)?;
	}

	// The select is read by position only if it is asked to be and its columns are all listed;
	// the queries of its set operations are read the same way.
	let keys = keyed.then(|| output_keys(&select.targets)).flatten();
	let keyed = keys.is_some();
	let targets = keyed_targets(&select.targets, keys);
	let targets = if windows.is_empty() {
		targets
	} else {
		Cow::Owned(windows.name_targets(&targets))
	};
	let mut aggregate_targets = targets.to_vec();

	// The engine recognises a projected field as a grouping key only when it is the stored path the
	// aggregation groups by. Grouping by the stored record ids of a table groups by its keys, so
	// an `id` grouped by is grouped and projected as stored, and read as its key afterwards.
	let stored_keys: Vec<&BoundExpr> = if is_aggregate {
		select
			.group_by
			.iter()
			.filter(|g| id_column(g).is_some_and(|(col, _)| col.correlation_depth == 0))
			.collect()
	} else {
		Vec::new()
	};
	let mut key_outputs: Vec<String> = Vec::new();
	for (target, original) in aggregate_targets.iter_mut().zip(targets.iter()) {
		if stored_keys.contains(&&original.expr) {
			let name = target_output_name(original);
			target.expr = as_stored(&original.expr);
			target.alias = Some(name.clone());
			key_outputs.push(name);
		}
	}

	let mut agg_mapping: Vec<(BoundExpr, String)> = Vec::new();
	// A target that reads a window is computed above the aggregation, so no clause reads it from
	// the aggregation's output.
	for t in targets.iter().filter(|t| !t.expr.contains_window()) {
		let col_name = target_output_name(t);
		agg_mapping.push((t.expr.clone(), col_name));
	}

	for (index, group) in select.group_by.iter().enumerate() {
		if !agg_mapping.iter().any(|(expr, _)| expr.is_compatible_with(group)) {
			let name = unused_name(&format!("__sql_group_{index}"), &agg_mapping, &targets);
			aggregate_targets.push(BoundTarget {
				expr: if stored_keys.contains(&group) {
					as_stored(group)
				} else {
					group.clone()
				},
				alias: Some(name.clone()),
				is_wildcard: false,
				table_wildcard: None,
			});
			agg_mapping.push((group.clone(), name));
		}
	}

	let mut synthetic_idx = 0;
	if let Some(having_expr) = &select.having {
		let mut having_aggs = Vec::new();
		collect_aggregate_exprs(having_expr, &mut having_aggs);
		for agg in having_aggs {
			if !agg_mapping.iter().any(|(e, _)| e.is_compatible_with(&agg)) {
				let syn_name =
					next_unused_name("__sql_having_", &mut synthetic_idx, &agg_mapping, &targets);
				aggregate_targets.push(BoundTarget {
					expr: agg.clone(),
					alias: Some(syn_name.clone()),
					is_wildcard: false,
					table_wildcard: None,
				});
				agg_mapping.push((agg, syn_name));
			}
		}
	}

	let mut order_syn_idx = 0;
	for o in &select.order_by {
		if windowed_aggregate && o.expr.contains_window() {
			continue;
		}
		let mut order_aggs = Vec::new();
		collect_aggregate_exprs(&o.expr, &mut order_aggs);
		for agg in order_aggs {
			if !agg_mapping.iter().any(|(e, _)| e.is_compatible_with(&agg)) {
				let syn_name =
					next_unused_name("__sql_order_", &mut order_syn_idx, &agg_mapping, &targets);
				aggregate_targets.push(BoundTarget {
					expr: agg.clone(),
					alias: Some(syn_name.clone()),
					is_wildcard: false,
					table_wildcard: None,
				});
				agg_mapping.push((agg, syn_name));
			}
		}
	}

	// The aggregation computes each aggregate a clause that reads a window reads, and the windows,
	// the targets that read them and the ORDER BY are computed above it.
	if windowed_aggregate {
		let mut window_aggs = Vec::new();
		for expr in targets
			.iter()
			.map(|t| &t.expr)
			.chain(select.order_by.iter().map(|o| &o.expr))
			.filter(|expr| expr.contains_window())
		{
			aggregate_calls(expr, &mut window_aggs);
		}
		let mut window_agg_idx = 0;
		for agg in window_aggs {
			if agg.contains_window() {
				return Err(PlanError::WindowNotAllowed("aggregate function calls".into()));
			}
			if agg_mapping.iter().any(|(e, _)| e.is_compatible_with(&agg)) {
				continue;
			}
			let name =
				next_unused_name("__sql_window_agg_", &mut window_agg_idx, &agg_mapping, &targets);
			aggregate_targets.push(BoundTarget {
				expr: agg.clone(),
				alias: Some(name.clone()),
				is_wildcard: false,
				table_wildcard: None,
			});
			agg_mapping.push((agg, name));
		}
		aggregate_targets.retain(|t| !t.expr.contains_window());
	} else if !windows.is_empty() {
		for t in &mut aggregate_targets {
			t.expr = windows.replace(&t.expr);
		}
	}

	// The projection after an aggregate that keeps its rows as objects reads each selected column
	// back by `target_output_name`. A target that lowering leaves unnamed, a computed expression,
	// is given that name so the column is found.
	let reads_columns_by_name = is_aggregate
		&& (windowed_aggregate
			|| aggregate_targets.len() > select.targets.len()
			|| (as_value
				&& select.targets.len() == 1
				&& (select.having.is_some() || !select.order_by.is_empty())));
	if reads_columns_by_name {
		for t in &mut aggregate_targets {
			if !t.is_wildcard && t.alias.is_none() && !target_names_itself(t) {
				t.alias = Some(target_output_name(t));
			}
		}
	}

	// A subquery that selects one column answers with bare values. An aggregate with a HAVING or
	// an ORDER BY keeps its rows as objects, so that those clauses read their columns, and takes
	// the values from the one column it selects after them.
	let value_column = as_value && select.targets.len() == 1 && !select.targets[0].is_wildcard;
	let as_value = as_value
		&& !windowed_aggregate
		&& (!is_aggregate || (select.having.is_none() && select.order_by.is_empty()));
	let collated_groups: Vec<(&BoundExpr, crate::collation::CollationMode)> = if is_aggregate {
		let mut cg = Vec::new();
		for g in &select.group_by {
			if let Some(mode) = super::collation::resolve_collation([g])? {
				cg.push((g, mode));
			}
		}
		cg
	} else {
		Vec::new()
	};

	let fields = if as_value && select.targets.len() == 1 && !select.targets[0].is_wildcard {
		let target = &select.targets[0].expr;
		let expr = lower_bound_expr(&windows.replace(target), policy)?;
		let expr = if collated_groups.iter().any(|(g, _)| g.is_compatible_with(target)) {
			LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::first".to_owned()),
				args: vec![LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("array::group".to_owned()),
					args: vec![expr],
				}))],
			}))
		} else if matches!(target, BoundExpr::Column(col) if col.id_table.is_none() && col.link_table.is_none())
		{
			key_of(expr, true)
		} else {
			expr
		};
		let alias = select.targets[0].alias.as_ref().map(|a| OutputPath::field(a.clone()));
		LogicalFields::Value {
			expr,
			alias,
		}
	} else {
		let mut lowered = aggregate_targets
			.iter()
			.enumerate()
			.map(|(index, t)| match unnested.iter().position(|(at, ..)| *at == index) {
				Some(slot) => Ok(unnested_field(t, slot, unnested.len())),
				None if collated_groups.iter().any(|(g, _)| g.is_compatible_with(&t.expr)) => {
					let inner = lower_bound_expr(&t.expr, policy)?;
					let first = LogicalExpr::Call(Box::new(LogicalCall {
						receiver: Function::Normal("array::first".to_owned()),
						args: vec![LogicalExpr::Call(Box::new(LogicalCall {
							receiver: Function::Normal("array::group".to_owned()),
							args: vec![inner],
						}))],
					}));
					let alias = t.alias.clone().unwrap_or_else(|| target_output_name(t));
					Ok(LogicalField::user(first, Some(OutputPath::field(alias))))
				}
				None => lower_bound_target(t, policy),
			})
			.collect::<Result<Vec<_>, _>>()?;
		if !is_aggregate && sole_base_table(select).is_some() {
			let last_wildcard =
				aggregate_targets.iter().rposition(BoundTarget::is_unlisted_wildcard);
			let pk_col = select.from.as_ref().and_then(base_record_id_of).and_then(|(_, rid)| rid);
			read_wildcard_id_as_key(&mut lowered, last_wildcard, pk_col);
		}
		LogicalFields::Select(lowered)
	};

	// A clause over the rows of an aggregation reads its stored `id` columns; one over the rows of
	// a set operation reads the keys the operands projected; any other reads the rows the query
	// reads.
	let rewritten_having =
		select.having.as_ref().map(|h| rewrite_aggregates_to_columns(h, &agg_mapping, true));

	let mut rewritten_order_by = Vec::new();
	for o in &select.order_by {
		let expr = windows.replace(&o.expr);
		let expr = if select.set_op.is_some() {
			rewrite_aggregates_to_columns(&expr, &agg_mapping, false)
		} else if is_aggregate {
			rewrite_aggregates_to_columns(&expr, &agg_mapping, true)
		} else {
			expr
		};
		rewritten_order_by.push(BoundOrder {
			expr,
			direction: o.direction,
			nulls_first: o.nulls_first,
		});
	}

	if is_aggregate {
		let group = select
			.group_by
			.iter()
			.map(|g| {
				if let Some(mode) = super::collation::resolve_collation([g])? {
					return Ok(super::collation::wrap_key(mode, lower_bound_expr(g, policy)?));
				}
				if stored_keys.contains(&g) {
					lower_bound_expr(&as_stored(g), policy)
				} else {
					// A key that is a selected expression is lowered as that expression, which
					// is how the engine knows the item is the key. The first selected expression
					// the key is compatible with is that expression.
					let selected = select
						.targets
						.iter()
						.map(|t| &t.expr)
						.find(|expr| expr.is_compatible_with(g));
					lower_stored(selected.unwrap_or(g), policy)
				}
			})
			.collect::<Result<Vec<_>, _>>()?;
		// An aggregate folds its group's rows in the order it receives them, so the rows an
		// `agg(x ORDER BY y)` reads are sorted before they are grouped.
		op = sort_by(op, &select.aggregate_order, policy)?;
		op = LogicalOp::Aggregate(LogicalAggregate {
			input: Box::new(op),
			group: with_derived_group_keys(group, &targets, &select.group_by, &fields, policy)?,
			fields: fields.clone(),
		});
	}

	// 4. HAVING clause
	if let Some(having_expr) = &rewritten_having {
		op = LogicalOp::Filter(LogicalFilter {
			input: Box::new(op),
			predicate: lower_truth(having_expr, policy)?,
		});
	}
	if windowed_aggregate {
		let rewrite = |expr: &BoundExpr| rewrite_aggregates_to_columns(expr, &agg_mapping, true);
		if let Some(column) = windows.ungrouped_column(&rewrite) {
			return Err(PlanError::ColumnNotInGroupBy(column));
		}
		op = windows.lower(op, &rewrite, policy)?;
	}

	// A `DISTINCT` compares the columns a select selects, so it is taken over the projected rows,
	// with the `ORDER BY` and `LIMIT` above it. The rows below the projection hold more than those
	// columns: an `id`, the fields the windows are computed into, and an aggregate select's group
	// keys and the aggregates only its other clauses read. Each `ORDER BY` key must be a selected
	// column, as PostgreSQL and MySQL require, and is the expression of that column.
	let projected_distinct =
		if select.set_op.is_none() && matches!(select.distinct, Some(BoundDistinct::All)) {
			let selected = |t: &BoundTarget| {
				let expr = windows.replace(&t.expr);
				if is_aggregate {
					rewrite_aggregates_to_columns(&expr, &agg_mapping, true)
				} else {
					expr
				}
			};
			Some(distinct_order_keys(
				&targets,
				&selected,
				&|column| windows.computes(column),
				&rewritten_order_by,
			)?)
		} else {
			None
		};

	// 5. DISTINCT / DISTINCT ON clause
	const DISTINCT_ON_RN: &str = "__sql_distinct_on_rn";
	let mut distinct_on_applied = false;
	if let Some(BoundDistinct::On(distinct_exprs)) = &select.distinct {
		let partition = distinct_exprs
			.iter()
			.map(|expr| {
				let expr = windows.replace(expr);
				let expr = if is_aggregate {
					rewrite_aggregates_to_columns(&expr, &agg_mapping, true)
				} else {
					expr
				};
				// Values a collation holds equal fall in one partition.
				let lowered = lower_bound_expr(&expr, policy)?;
				Ok(match super::collation::resolve_collation(std::iter::once(&expr))? {
					Some(mode) => super::collation::wrap_key(mode, lowered),
					None => lowered,
				})
			})
			.collect::<Result<Vec<_>, PlanError>>()?;
		let mut window_order: Vec<LogicalOrder> = Vec::new();
		if select.set_op.is_none() {
			for o in &rewritten_order_by {
				window_order.extend(lower_bound_order(o, policy)?);
			}
		}
		op = LogicalOp::Window(LogicalWindow {
			input: Box::new(op),
			partition,
			order: window_order,
			calls: vec![LogicalWindowCall {
				function: WindowFunction::RowNumber,
				args: Vec::new(),
				frame: WindowFrame {
					units: WindowFrameUnits::Rows,
					start: WindowFrameBound::UnboundedPreceding,
					end: WindowFrameBound::CurrentRow,
				},
				output: Strand::from(DISTINCT_ON_RN),
			}],
		});
		op = LogicalOp::Filter(LogicalFilter {
			input: Box::new(op),
			predicate: LogicalExpr::Binary {
				left: Box::new(LogicalExpr::Field(DISTINCT_ON_RN.into())),
				op: BinaryOperator::Equal,
				right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(1))),
			},
		});
		distinct_on_applied = true;
	} else if select.distinct.is_some() && projected_distinct.is_none() {
		op = LogicalOp::Distinct(LogicalDistinct {
			input: Box::new(op),
		});
	}

	// 6. ORDER BY clause (if not deferred to set_op)
	if select.set_op.is_none() && projected_distinct.is_none() {
		op = sort_by(op, &rewritten_order_by, policy)?;
	}

	// 7. LIMIT & OFFSET clause (if not deferred to set_op)
	if select.set_op.is_none() && projected_distinct.is_none() {
		op = limit_by(op, select, policy)?;
	}

	// 8. Projection. A wildcard does not read the fields the windows are computed into.
	if !is_aggregate {
		let mut omit = if has_wildcard(&targets) {
			windows.outputs()
		} else {
			Vec::new()
		};
		if has_wildcard(&targets) && distinct_on_applied {
			omit.push(LogicalExpr::Field(DISTINCT_ON_RN.into()));
		}
		if has_wildcard(&targets)
			&& select
				.from
				.as_ref()
				.and_then(base_record_id_of)
				.is_some_and(|(_, rid)| crate::catalog::is_detached_id(rid))
		{
			omit.push(LogicalExpr::Field(crate::catalog::DETACHED_ID_FIELD.into()));
		}
		op = LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields,
			omit,
		});
	} else if windowed_aggregate {
		// Each target is read from the aggregation's output, and one that reads a window is
		// computed from the window fields and the aggregation's output columns.
		let read = |t: &BoundTarget| -> Result<LogicalExpr, PlanError> {
			if t.expr.contains_window() {
				let expr =
					rewrite_aggregates_to_columns(&windows.replace(&t.expr), &agg_mapping, true);
				lower_bound_expr(&expr, policy)
			} else {
				Ok(LogicalExpr::Field(target_output_name(t).into()))
			}
		};
		let fields = if value_column {
			LogicalFields::Value {
				expr: read(&targets[0])?,
				alias: None,
			}
		} else {
			LogicalFields::Select(
				targets
					.iter()
					.map(|t| {
						let col_name = target_output_name(t);
						if !t.expr.contains_window() && key_outputs.contains(&col_name) {
							return Ok(key_output_field(col_name));
						}
						let alias = t.alias.as_ref().map(|a| OutputPath::field(a.clone()));
						Ok(LogicalField::user(read(t)?, alias))
					})
					.collect::<Result<Vec<_>, PlanError>>()?,
			)
		};
		op = LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields,
			omit: vec![],
		});
	} else if !matches!(fields, LogicalFields::Value { .. }) && value_column {
		op = LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields: LogicalFields::Value {
				expr: LogicalExpr::Field(target_output_name(&targets[0]).into()),
				alias: None,
			},
			omit: vec![],
		});
	} else if matches!(fields, LogicalFields::Value { .. }) {
		// The aggregate already answers with the value of the one column.
	} else if aggregate_targets.len() > select.targets.len() {
		let project_fields = targets
			.iter()
			.map(|t| {
				let col_name = target_output_name(t);
				if key_outputs.contains(&col_name) {
					return key_output_field(col_name);
				}
				let alias = t.alias.as_ref().map(|a| OutputPath::field(a.clone()));
				LogicalField::user(LogicalExpr::Field(col_name.into()), alias)
			})
			.collect::<Vec<_>>();
		op = LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields: LogicalFields::Select(project_fields),
			omit: vec![],
		});
	} else if key_outputs.is_empty() && !distinct_on_applied {
		// The aggregate already yields the requested projection fields.
	} else {
		let mut fields = vec![LogicalField::All];
		fields.extend(key_outputs.into_iter().map(key_output_field));
		let omit = if distinct_on_applied {
			vec![LogicalExpr::Field(DISTINCT_ON_RN.into())]
		} else {
			vec![]
		};
		op = LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields: LogicalFields::Select(fields),
			omit,
		});
	}

	if let Some(keys) = &projected_distinct {
		op = distinct_over_projection(op, keys, &targets, select, policy)?;
	}

	// 9. Set Operations (UNION, INTERSECT, EXCEPT)
	if let Some(first) = &select.set_op {
		op = grouping::lower_chain(&targets, first, op, keyed, policy)?;

		// Apply outer ORDER BY after set operation
		if !rewritten_order_by.is_empty() {
			let mut orders = Vec::new();
			for o in &rewritten_order_by {
				orders.extend(lower_bound_order(o, policy)?);
			}
			op = LogicalOp::Sort(LogicalSort {
				input: Box::new(op),
				ordering: LogicalOrdering::Order(orders),
				tempfiles: false,
			});
		}

		// Apply outer LIMIT & OFFSET after set operation
		if select.limit.is_some() || select.offset.is_some() {
			let limit = select.limit.as_ref().map(|l| lower_row_count(l, policy)).transpose()?;
			let start = select.offset.as_ref().map(|o| lower_row_count(o, policy)).transpose()?;
			op = LogicalOp::Limit(LogicalLimit {
				input: Box::new(op),
				start,
				limit,
			});
		}
	}

	Ok(op)
}

/// `input` sorted by `order`, or `input` where `order` is empty.
fn sort_by(
	input: LogicalOp,
	order: &[BoundOrder],
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	if order.is_empty() {
		return Ok(input);
	}
	let mut orders = Vec::new();
	for o in order {
		orders.extend(lower_bound_order(o, policy)?);
	}
	Ok(LogicalOp::Sort(LogicalSort {
		input: Box::new(input),
		ordering: LogicalOrdering::Order(orders),
		tempfiles: false,
	}))
}

/// `input` under the `LIMIT` and `OFFSET` of `select`, or `input` where it has neither.
fn limit_by(
	input: LogicalOp,
	select: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	if select.limit.is_none() && select.offset.is_none() {
		return Ok(input);
	}
	let limit = select.limit.as_ref().map(|l| lower_row_count(l, policy)).transpose()?;
	let start = select.offset.as_ref().map(|o| lower_row_count(o, policy)).transpose()?;
	Ok(LogicalOp::Limit(LogicalLimit {
		input: Box::new(input),
		start,
		limit,
	}))
}

/// What a `SELECT DISTINCT` orders its rows by: an `ORDER BY` key, and where its value is read.
struct DistinctKey {
	order: BoundOrder,
	/// The output column the key reads, a selected column that is named; `None` for a key the
	/// projection computes into a hidden field, a selected column the projection names itself.
	column: Option<String>,
}

/// The `ORDER BY` of a `SELECT DISTINCT`. A key that is or names a selected column whose output
/// name is known reads that column, so the rows are ordered by the very values they answer; a key
/// that is a selected column the projection names itself is computed again into a hidden field
/// (`distinct_over_projection`). A column of a relation a wildcard covers is selected: the first
/// relation's under its own name, a joined relation's computed into a hidden field. A column of a
/// relation no wildcard covers is not, nor is a window's hidden field, which no wildcard reads.
/// `selected` computes a target over the rows the projection reads. A key that is no selected
/// column is refused: the `DISTINCT` cannot order its rows by it.
fn distinct_order_keys(
	targets: &[BoundTarget],
	selected: &dyn Fn(&BoundTarget) -> BoundExpr,
	hidden: &dyn Fn(&str) -> bool,
	order: &[BoundOrder],
) -> Result<Vec<DistinctKey>, PlanError> {
	order
		.iter()
		.map(|key| {
			let column = targets.iter().filter(|t| !t.is_wildcard).find_map(|t| {
				let named = t.alias.is_some() || target_names_itself(t);
				let expr = selected(t);
				let names = named && names_output(&key.expr, &target_output_name(t));
				(names || expr.is_compatible_with(&key.expr))
					.then(|| (expr, named.then(|| target_output_name(t))))
			});
			let (expr, column) = match column {
				Some(found) => found,
				None => {
					let BoundExpr::Column(col) = &key.expr else {
						return Err(PlanError::DistinctOrderByNotSelected);
					};
					let covered = col.correlation_depth == 0
						&& !hidden(&col.column)
						&& targets.iter().any(|t| t.is_wildcard && wildcard_covers(t, col));
					if !covered {
						return Err(PlanError::DistinctOrderByNotSelected);
					}
					// The first relation's columns are fields of the row the wildcard projects; a
					// joined relation's are not, so its column is computed into a hidden field.
					(key.expr.clone(), (col.relation_index == 0).then(|| col.column.clone()))
				}
			};
			Ok(DistinctKey {
				order: BoundOrder {
					expr,
					direction: key.direction,
					nulls_first: key.nulls_first,
				},
				column,
			})
		})
		.collect()
}

/// Whether `wildcard`, a wildcard target whose columns are not known, selects `col`: a `*` selects
/// the columns of every relation, a `t.*` those of `t` alone.
fn wildcard_covers(wildcard: &BoundTarget, col: &BoundColumnRef) -> bool {
	match (&wildcard.table_wildcard, &wildcard.expr) {
		(None, _) => true,
		(Some(_), BoundExpr::Column(relation)) => relation.relation_index == col.relation_index,
		(Some(_), _) => false,
	}
}

/// The prefix of the hidden field a computed `ORDER BY` key of a `SELECT DISTINCT` is projected
/// into. A field of that name the select does not compute is answered as the row holds it, unless a
/// wildcard reads one that shares a hidden field's name.
const DISTINCT_ORDER_PREFIX: &str = "__sql_distinct_order_";

/// The field the value of a `SELECT DISTINCT` that answers bare values is projected into while
/// its rows are ordered.
const DISTINCT_VALUE: &str = "__sql_distinct_value";

/// `projected`, the projection of a `SELECT DISTINCT`, under its `DISTINCT`, `ORDER BY` and
/// `LIMIT`. With no `ORDER BY` the `DISTINCT` compares the projected rows as they are. Otherwise
/// the rows are ordered by the selected columns the keys read, and a key the projection names
/// itself is computed into a hidden field beside the selected columns, which adds nothing the
/// `DISTINCT` can tell rows apart by, as each key is a selected column; a projection above drops
/// those fields. A hidden field takes a name no selected column has, and a key that may answer
/// differently each time it is evaluated is refused there, since it would order the rows by
/// values other than those they answer. A projection that answers
/// bare values answers an object holding the value until then, which each key reads.
fn distinct_over_projection(
	projected: LogicalOp,
	keys: &[DistinctKey],
	targets: &[BoundTarget],
	select: &BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	let distinct = |input: LogicalOp| {
		LogicalOp::Distinct(LogicalDistinct {
			input: Box::new(input),
		})
	};
	if keys.is_empty() {
		return limit_by(distinct(projected), select, policy);
	}
	let LogicalOp::Project(mut project) = projected else {
		if keys.iter().all(|key| key.column.is_some()) {
			let order: Vec<BoundOrder> = keys
				.iter()
				.filter_map(|key| {
					key.column.as_deref().map(|column| BoundOrder {
						expr: output_column(column),
						direction: key.order.direction,
						nulls_first: key.order.nulls_first,
					})
				})
				.collect();
			let op = sort_by(distinct(projected), &order, policy)?;
			return limit_by(op, select, policy);
		}
		return Err(PlanError::unsupported("an ORDER BY of a SELECT DISTINCT over bare values"));
	};
	let bare = matches!(project.fields, LogicalFields::Value { .. });
	let mut hidden = Vec::new();
	let mut omit = Vec::new();
	let mut order = Vec::with_capacity(keys.len());
	let mut next = 0;
	for key in keys {
		let name = match (&key.column, bare) {
			(_, true) => DISTINCT_VALUE.to_owned(),
			(Some(column), false) => column.clone(),
			(None, false) => {
				if may_be_volatile(&key.order.expr) {
					return Err(PlanError::unsupported(
						"an ORDER BY of a SELECT DISTINCT by a volatile column with no name; name \
						 the column with AS and order by that name",
					));
				}
				let name = next_unused_name(DISTINCT_ORDER_PREFIX, &mut next, &[], targets);
				hidden.push(LogicalField::user(
					lower_bound_expr(&key.order.expr, policy)?,
					Some(OutputPath::field(name.clone())),
				));
				omit.push(LogicalExpr::Field(name.clone().into()));
				name
			}
		};
		order.push(BoundOrder {
			expr: output_column(&name),
			direction: key.order.direction,
			nulls_first: key.order.nulls_first,
		});
	}
	let value = match std::mem::replace(&mut project.fields, LogicalFields::Select(Vec::new())) {
		LogicalFields::Value {
			expr,
			alias,
		} => {
			project.fields = LogicalFields::Select(vec![LogicalField::user(
				expr,
				Some(OutputPath::field(DISTINCT_VALUE.to_string())),
			)]);
			Some(alias)
		}
		LogicalFields::Select(mut fields) => {
			fields.extend(hidden);
			project.fields = LogicalFields::Select(fields);
			None
		}
	};
	let op = sort_by(distinct(LogicalOp::Project(project)), &order, policy)?;
	let op = limit_by(op, select, policy)?;
	Ok(match value {
		Some(alias) => LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields: LogicalFields::Value {
				expr: LogicalExpr::Field(DISTINCT_VALUE.into()),
				alias,
			},
			omit: Vec::new(),
		}),
		None if omit.is_empty() => op,
		None => LogicalOp::Project(LogicalProject {
			input: Box::new(op),
			fields: LogicalFields::all(),
			omit,
		}),
	})
}

/// A read of the output column `name` of the select.
fn output_column(name: &str) -> BoundExpr {
	BoundExpr::Column(BoundColumnRef {
		relation_index: 0,
		relation_name: String::new(),
		column: name.to_string(),
		correlation_depth: 0,
		id_table: None,
		link_table: None,
		enum_column: None,
		composite: None,
		declared_sql: None,
		collation: None,
		detached_id: false,
		aggregate_output: false,
		key_read: crate::ir::KeyRead::None,
		also_in: Vec::new(),
		carried_as: None,
		declared_type: crate::SqlType::Unknown,
	})
}

/// Whether `key` is a reference the binder resolved to the output column `column` of the select,
/// as an `ORDER BY` names a column by its alias.
fn names_output(key: &BoundExpr, column: &str) -> bool {
	matches!(key, BoundExpr::Column(col)
		if col.relation_name.is_empty() && col.correlation_depth == 0 && col.column == column)
}

/// Combine `left`, the lowered first query of a set operation, with the queries chained after it
/// by one operator: a chain of `UNION` links of one kind, or one `INTERSECT` or `EXCEPT` link.
/// `grouping::lower_chain` splits a longer chain into such runs.
///
/// An operand followed by further links cannot carry its own ORDER BY, LIMIT or OFFSET: a
/// parenthesised query that has them is a group, which holds them as its own.
///
/// A set operation answers rows under the columns of its first query, and each later query is
/// lowered under the same fields. When `keyed`, those are the keys of the first query.
fn lower_set_operations(
	first_targets: &[BoundTarget],
	first: &BoundSetOperation,
	left: LogicalOp,
	keyed: bool,
	policy: &DialectPolicy,
) -> Result<LogicalOp, PlanError> {
	// The chain is cloned once and taken apart link by link, so each query is lowered without the
	// rest of the chain and the work stays linear in its length.
	let mut branches = Vec::new();
	let mut next = Some(first.clone());
	while let Some(link) = next.take() {
		let mut branch = *link.right;
		next = branch.set_op.take();
		if next.is_some()
			&& (!branch.order_by.is_empty() || branch.limit.is_some() || branch.offset.is_some())
		{
			return Err(PlanError::unsupported(
				"ORDER BY, LIMIT or OFFSET on a query that is followed by another set operation",
			));
		}
		if !has_wildcard(first_targets)
			&& !has_wildcard(&branch.targets)
			&& first_targets.len() != branch.targets.len()
		{
			return Err(PlanError::Custom(
				"each query of a set operation must have the same number of columns".into(),
			));
		}
		name_as_first_query(first_targets, &mut branch);
		branches
			.push((lower_bound_select_internal(&branch, false, keyed, policy)?, branch.targets));
	}

	let all = first.all;
	match first.op {
		BoundSetOpKind::Union => {
			let collated = if all {
				None
			} else {
				let later: Vec<&[BoundTarget]> =
					branches.iter().map(|(_, targets)| targets.as_slice()).collect();
				collated_set_columns(first_targets, &later)?
			};
			let mut inputs = vec![left];
			inputs.extend(branches.into_iter().map(|(branch_op, _)| branch_op));
			let union_all = LogicalOp::UnionAll(LogicalUnionAll {
				inputs,
			});
			Ok(if all {
				union_all
			} else {
				match collated {
					Some(columns) => distinct_by_collation(union_all, &columns),
					None => LogicalOp::Distinct(LogicalDistinct {
						input: Box::new(union_all),
					}),
				}
			})
		}
		BoundSetOpKind::Intersect | BoundSetOpKind::Except => {
			// A run of these is one link, so there is exactly one right query.
			let Some((right_op, right_targets)) = branches.pop() else {
				return Ok(left);
			};
			let kind = if first.op == BoundSetOpKind::Intersect {
				JoinKind::Semi
			} else {
				JoinKind::Anti
			};
			let collated = collated_set_columns(first_targets, &[right_targets.as_slice()])?;
			intersect_except::lower(
				kind,
				all,
				first_targets,
				&right_targets,
				collated.as_deref(),
				left,
				right_op,
			)
		}
	}
}

/// A column of a set operation, by the name its rows carry it under, with the non-binary collation
/// it compares by.
pub(super) type SetColumn = (String, Option<crate::collation::CollationMode>);

/// The columns of a set operation, each with the non-binary collation it compares by or `None`,
/// when any column has one; `None` when none does, or when a column is a wildcard or has no name
/// of its own, which the rows cannot be read by.
///
/// `first` are the columns of the first query, whose names the rows carry, and each of `later`
/// the columns of a later query. A column's collation is resolved over all the queries' columns
/// at its position, as SQL resolves the collation of a set operation's column.
pub(super) fn collated_set_columns(
	first: &[BoundTarget],
	later: &[&[BoundTarget]],
) -> Result<Option<Vec<SetColumn>>, PlanError> {
	if has_wildcard(first) || later.iter().any(|targets| has_wildcard(targets)) {
		return Ok(None);
	}
	let mut columns = Vec::with_capacity(first.len());
	let mut collated = false;
	for (index, target) in first.iter().enumerate() {
		let operands = std::iter::once(&target.expr)
			.chain(later.iter().filter_map(|targets| targets.get(index).map(|t| &t.expr)));
		let mode = super::collation::resolve_collation(operands)?;
		collated |= mode.is_some();
		let Some(name) = column_name(target) else {
			return Ok(None);
		};
		columns.push((name, mode));
	}
	Ok(collated.then_some(columns))
}

/// The rows of `op` with one row kept of each set of rows that are equal, a column of a
/// collation compared by its collation key and answered in the first spelling of its set, as a
/// `GROUP BY` of a collated column answers it. `columns` are the columns of the rows, each with
/// its collation, as [`collated_set_columns`] gives them.
pub(super) fn distinct_by_collation(op: LogicalOp, columns: &[SetColumn]) -> LogicalOp {
	let field = |name: &str| LogicalExpr::Field(name.into());
	let group = columns
		.iter()
		.map(|(name, mode)| match mode {
			Some(mode) => super::collation::wrap_key(*mode, field(name)),
			None => field(name),
		})
		.collect();
	let fields = columns
		.iter()
		.map(|(name, mode)| {
			let value = match mode {
				Some(_) => LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("array::first".to_owned()),
					args: vec![LogicalExpr::Call(Box::new(LogicalCall {
						receiver: Function::Normal("array::group".to_owned()),
						args: vec![field(name)],
					}))],
				})),
				None => field(name),
			};
			LogicalField::user(value, Some(OutputPath::field(name.clone())))
		})
		.collect();
	LogicalOp::Aggregate(LogicalAggregate {
		input: Box::new(op),
		group,
		fields: LogicalFields::Select(fields),
	})
}

/// Whether any of `targets` is a wildcard, whose columns are not known at plan time.
fn has_wildcard(targets: &[BoundTarget]) -> bool {
	targets.iter().any(|t| t.is_wildcard || t.table_wildcard.is_some())
}

/// The name a target gives its column in the rows it produces, as [`natural_name`] says: its alias,
/// or the column, field of a composite value, function, window function or variable it reads.
/// `None` where the target has no name of its own or is a wildcard.
fn column_name(target: &BoundTarget) -> Option<String> {
	if target.is_wildcard || target.table_wildcard.is_some() {
		return None;
	}
	natural_name(target)
}

/// Name the columns of `branch`, a later query of a set operation, as the columns of the first
/// query are.
///
/// A set operation answers rows under the names its first query gives its columns, whatever the
/// later queries call theirs, and a query over a UNION reads them under those names. A column is
/// left as it is where the first query's name for it cannot be told, where the later query's
/// column is a wildcard, or where the two queries do not have the same number of columns.
///
/// A query orders its rows by its own `ORDER BY`, which reads its columns under the names it
/// gave them when it was bound, so a column that is renamed is read under its new name there too,
/// in the query and in the groups it holds, however deep.
fn name_as_first_query(first: &[BoundTarget], branch: &mut BoundSelect) {
	if first.len() != branch.targets.len() {
		return;
	}
	let mut renamed = Vec::new();
	for (first, later) in first.iter().zip(&mut branch.targets) {
		let Some(name) = column_name(first) else {
			continue;
		};
		if !later.is_wildcard
			&& later.table_wildcard.is_none()
			&& column_name(later).as_deref() != Some(name.as_str())
		{
			if let Some(was) = column_name(later) {
				renamed.push((output_column(&was), name.clone()));
			}
			later.alias = Some(name);
		}
	}
	if !renamed.is_empty() {
		for order in &mut branch.order_by {
			order.expr = rewrite_aggregates_to_columns(&order.expr, &renamed, false);
		}
	}
	if let Some(group) = &mut branch.group {
		name_as_first_query(first, group);
	}
}

/// `name`, or `name` suffixed with `_` until no selected column or computed output of the
/// aggregation answers to it, so a hidden output never overwrites a column the query selects.
fn unused_name(name: &str, outputs: &[(BoundExpr, String)], targets: &[BoundTarget]) -> String {
	let mut name = name.to_owned();
	while outputs.iter().any(|(_, taken)| *taken == name)
		|| targets.iter().any(|t| !t.is_wildcard && target_output_name(t) == name)
	{
		name.push('_');
	}
	name
}

/// The next hidden output name `{prefix}{n}`, counting `n` up from `next`, that `unused_name`
/// leaves as it is or extends.
fn next_unused_name(
	prefix: &str,
	next: &mut usize,
	outputs: &[(BoundExpr, String)],
	targets: &[BoundTarget],
) -> String {
	let name = unused_name(&format!("{prefix}{next}"), outputs, targets);
	*next += 1;
	name
}

fn target_output_name(target: &BoundTarget) -> String {
	match &target.alias {
		Some(a) => a.clone(),
		None => match &target.expr {
			BoundExpr::Column(col) if col.column != "*" => col.column.clone(),
			BoundExpr::FunctionCall {
				name,
				..
			} => name.clone(),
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
			}
			| BoundExpr::Column(_) => "col".to_string(),
		},
	}
}

/// Whether `lower_bound_target` names the output of `target` when it has no alias.
fn target_names_itself(target: &BoundTarget) -> bool {
	matches!(&target.expr, BoundExpr::Column(col) if col.column != "*")
		|| matches!(
			&target.expr,
			BoundExpr::FunctionCall { .. } | BoundExpr::UserVar(_) | BoundExpr::SystemVar { .. }
		)
}

fn collect_aggregate_exprs(expr: &BoundExpr, acc: &mut Vec<BoundExpr>) {
	match expr {
		BoundExpr::FunctionCall {
			name,
			args,
			..
		} => {
			// A call that holds an aggregate is one expression of the aggregation, so that its
			// result is named once and read by a HAVING or an ORDER BY as that column.
			let aggregates = crate::functions::FunctionRegistry::is_bound_aggregate(name)
				|| args.iter().any(bound_expr_contains_aggregate);
			if aggregates && !acc.iter().any(|seen| seen.is_compatible_with(expr)) {
				acc.push(expr.clone());
			}
		}
		BoundExpr::Binary {
			left,
			right,
			..
		} => {
			collect_aggregate_exprs(left, acc);
			collect_aggregate_exprs(right, acc);
		}
		BoundExpr::Unary {
			expr,
			..
		}
		| BoundExpr::Collate {
			expr,
			..
		} => {
			collect_aggregate_exprs(expr, acc);
		}
		BoundExpr::Access {
			base,
			..
		} => {
			collect_aggregate_exprs(base, acc);
		}
		BoundExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			collect_aggregate_exprs(expr, acc);
			collect_aggregate_exprs(low, acc);
			collect_aggregate_exprs(high, acc);
		}
		BoundExpr::InList {
			expr,
			list,
			..
		} => {
			collect_aggregate_exprs(expr, acc);
			for item in list {
				collect_aggregate_exprs(item, acc);
			}
		}
		BoundExpr::IsNull {
			expr,
			..
		} => {
			collect_aggregate_exprs(expr, acc);
		}
		BoundExpr::Cast {
			expr,
			..
		} => {
			collect_aggregate_exprs(expr, acc);
		}
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			if let Some(op) = operand {
				collect_aggregate_exprs(op, acc);
			}
			for (c, v) in branches {
				collect_aggregate_exprs(c, acc);
				collect_aggregate_exprs(v, acc);
			}
			if let Some(el) = else_expr {
				collect_aggregate_exprs(el, acc);
			}
		}
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Param {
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
		} => {}
	}
}

/// Rewrite the sub-expressions of `expr` that are projected targets to references to the output
/// column of the target, for a clause evaluated over the rows a projection or aggregation
/// produced. A reference to the key of an `id` keeps reading the key when `keep_id` says the
/// output column holds the stored record id.
fn rewrite_aggregates_to_columns(
	expr: &BoundExpr,
	mapping: &[(BoundExpr, String)],
	keep_id: bool,
) -> BoundExpr {
	for (agg, col_name) in mapping {
		if agg.is_compatible_with(expr) {
			return BoundExpr::Column(BoundColumnRef {
				relation_index: 0,
				relation_name: String::new(),
				column: col_name.clone(),
				correlation_depth: 0,
				id_table: id_column(agg).filter(|_| keep_id).map(|(_, table)| table.to_string()),
				link_table: link_column(agg).map(|(_, table)| table.to_string()),
				enum_column: if let BoundExpr::Column(col) = agg {
					col.enum_column.clone()
				} else {
					None
				},
				composite: if let BoundExpr::Column(col) = agg {
					col.composite.clone()
				} else {
					None
				},
				declared_sql: if let BoundExpr::Column(col) = agg {
					col.declared_sql.clone()
				} else {
					None
				},
				collation: super::collation::expr_collation(agg).map(|c| c.id),
				detached_id: false,
				aggregate_output: keep_id,
				key_read: crate::ir::KeyRead::None,
				also_in: Vec::new(),
				carried_as: None,
				declared_type: match agg {
					BoundExpr::Column(col) => col.declared_type,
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
					} => crate::SqlType::Unknown,
				},
			});
		}
	}
	match expr {
		BoundExpr::Binary {
			left,
			op,
			right,
		} => BoundExpr::Binary {
			left: Box::new(rewrite_aggregates_to_columns(left, mapping, keep_id)),
			op: *op,
			right: Box::new(rewrite_aggregates_to_columns(right, mapping, keep_id)),
		},
		BoundExpr::FunctionCall {
			name,
			args,
			distinct,
		} => BoundExpr::FunctionCall {
			name: name.clone(),
			args: args
				.iter()
				.map(|arg| rewrite_aggregates_to_columns(arg, mapping, keep_id))
				.collect(),
			distinct: *distinct,
		},
		BoundExpr::InSubquery {
			expr,
			subquery,
			negated,
		} => BoundExpr::InSubquery {
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
			subquery: subquery.clone(),
			negated: *negated,
		},
		BoundExpr::Unary {
			op,
			expr,
		} => BoundExpr::Unary {
			op: *op,
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
		},
		BoundExpr::Collate {
			expr,
			collation,
		} => BoundExpr::Collate {
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
			collation: *collation,
		},
		BoundExpr::Access {
			base,
			field,
		} => BoundExpr::Access {
			base: Box::new(rewrite_aggregates_to_columns(base, mapping, keep_id)),
			field: field.clone(),
		},
		BoundExpr::Between {
			expr,
			low,
			high,
			negated,
		} => BoundExpr::Between {
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
			low: Box::new(rewrite_aggregates_to_columns(low, mapping, keep_id)),
			high: Box::new(rewrite_aggregates_to_columns(high, mapping, keep_id)),
			negated: *negated,
		},
		BoundExpr::InList {
			expr,
			list,
			negated,
		} => BoundExpr::InList {
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
			list: list
				.iter()
				.map(|item| rewrite_aggregates_to_columns(item, mapping, keep_id))
				.collect(),
			negated: *negated,
		},
		BoundExpr::IsNull {
			expr,
			negated,
		} => BoundExpr::IsNull {
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
			negated: *negated,
		},
		BoundExpr::Cast {
			expr,
			target_type,
		} => BoundExpr::Cast {
			expr: Box::new(rewrite_aggregates_to_columns(expr, mapping, keep_id)),
			target_type: target_type.clone(),
		},
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => BoundExpr::Case {
			operand: operand
				.as_ref()
				.map(|op| Box::new(rewrite_aggregates_to_columns(op, mapping, keep_id))),
			branches: branches
				.iter()
				.map(|(c, v)| {
					(
						rewrite_aggregates_to_columns(c, mapping, keep_id),
						rewrite_aggregates_to_columns(v, mapping, keep_id),
					)
				})
				.collect(),
			else_expr: else_expr
				.as_ref()
				.map(|el| Box::new(rewrite_aggregates_to_columns(el, mapping, keep_id))),
		},
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => expr.clone(),
	}
}

struct SystemCatalogCtx<'a> {
	user_tables: &'a [crate::catalog::TableSchema],
	user_types: &'a crate::catalog::UserTypes,
	user_schemas: &'a [String],
	user_roles: &'a [crate::catalog::RoleInfo],
	user_sequences: &'a [crate::catalog::SequenceInfo],
	other_databases: &'a [(String, Vec<crate::catalog::TableSchema>)],
	database: &'a str,
}

/// Number of base/subquery relations produced by `source`.
fn count_source_relations(source: &BoundTableSource) -> usize {
	match source {
		BoundTableSource::Join {
			left,
			right,
			..
		} => count_source_relations(left) + count_source_relations(right),
		BoundTableSource::Values => 0,
		BoundTableSource::Table {
			..
		}
		| BoundTableSource::Subquery {
			..
		}
		| BoundTableSource::Lateral {
			..
		}
		| BoundTableSource::LateralQuery {
			..
		} => 1,
	}
}

/// Shift outer-level (`correlation_depth == 0`) relation indices in `expr` down by `shift` so an
/// inner join lowered at `base_rel = shift` addresses its own local relations `0..N`.
fn shift_bound_expr_relations(expr: &BoundExpr, shift: usize) -> BoundExpr {
	if shift == 0 {
		return expr.clone();
	}
	match expr {
		BoundExpr::Column(col) => {
			let mut shifted = col.clone();
			if shifted.correlation_depth == 0 {
				shifted.relation_index = shifted.relation_index.saturating_sub(shift);
				for alt in &mut shifted.also_in {
					*alt = alt.saturating_sub(shift);
				}
			}
			BoundExpr::Column(shifted)
		}
		BoundExpr::Access {
			base,
			field,
		} => BoundExpr::Access {
			base: Box::new(shift_bound_expr_relations(base, shift)),
			field: field.clone(),
		},
		BoundExpr::Binary {
			left,
			op,
			right,
		} => BoundExpr::Binary {
			left: Box::new(shift_bound_expr_relations(left, shift)),
			op: *op,
			right: Box::new(shift_bound_expr_relations(right, shift)),
		},
		BoundExpr::Unary {
			op,
			expr,
		} => BoundExpr::Unary {
			op: *op,
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
		},
		BoundExpr::FunctionCall {
			name,
			args,
			distinct,
		} => BoundExpr::FunctionCall {
			name: name.clone(),
			args: args.iter().map(|a| shift_bound_expr_relations(a, shift)).collect(),
			distinct: *distinct,
		},
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => BoundExpr::Case {
			operand: operand.as_ref().map(|o| Box::new(shift_bound_expr_relations(o, shift))),
			branches: branches
				.iter()
				.map(|(c, r)| {
					(shift_bound_expr_relations(c, shift), shift_bound_expr_relations(r, shift))
				})
				.collect(),
			else_expr: else_expr.as_ref().map(|e| Box::new(shift_bound_expr_relations(e, shift))),
		},
		BoundExpr::Between {
			expr,
			low,
			high,
			negated,
		} => BoundExpr::Between {
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
			low: Box::new(shift_bound_expr_relations(low, shift)),
			high: Box::new(shift_bound_expr_relations(high, shift)),
			negated: *negated,
		},
		BoundExpr::InList {
			expr,
			list,
			negated,
		} => BoundExpr::InList {
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
			list: list.iter().map(|i| shift_bound_expr_relations(i, shift)).collect(),
			negated: *negated,
		},
		BoundExpr::IsNull {
			expr,
			negated,
		} => BoundExpr::IsNull {
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
			negated: *negated,
		},
		BoundExpr::Cast {
			expr,
			target_type,
		} => BoundExpr::Cast {
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
			target_type: target_type.clone(),
		},
		BoundExpr::Collate {
			expr,
			collation,
		} => BoundExpr::Collate {
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
			collation: *collation,
		},
		BoundExpr::InSubquery {
			expr,
			subquery,
			negated,
		} => BoundExpr::InSubquery {
			expr: Box::new(shift_bound_expr_relations(expr, shift)),
			subquery: subquery.clone(),
			negated: *negated,
		},
		BoundExpr::Literal(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => expr.clone(),
	}
}

/// Rewrite flat join alias references `_join{m}` with `m > local_alias_idx` (representing nested
/// right-side relations `1..R` before hoisting) into nested accesses
/// `_join{local_alias_idx}._join{m - left_count}`.
fn nest_right_join_aliases(
	expr: LogicalExpr,
	local_alias_idx: usize,
	left_count: usize,
) -> LogicalExpr {
	let rec = |e: LogicalExpr| nest_right_join_aliases(e, local_alias_idx, left_count);
	match expr {
		LogicalExpr::Field(name) => {
			if let Some(m) =
				name.as_str().strip_prefix("_join").and_then(|s| s.parse::<usize>().ok())
				&& m >= left_count
			{
				let outer = RelationAlias::new(local_alias_idx);
				let inner = RelationAlias::new(m - left_count);
				return LogicalExpr::Access {
					base: Box::new(outer.field()),
					field: inner.name().clone(),
				};
			}
			LogicalExpr::Field(name)
		}
		LogicalExpr::Access {
			base,
			field,
		} => LogicalExpr::Access {
			base: Box::new(rec(*base)),
			field,
		},
		LogicalExpr::Binary {
			left,
			op,
			right,
		} => LogicalExpr::Binary {
			left: Box::new(rec(*left)),
			op,
			right: Box::new(rec(*right)),
		},
		LogicalExpr::Prefix {
			op,
			expr,
		} => LogicalExpr::Prefix {
			op,
			expr: Box::new(rec(*expr)),
		},
		LogicalExpr::Postfix {
			op,
			expr,
		} => LogicalExpr::Postfix {
			op,
			expr: Box::new(rec(*expr)),
		},
		LogicalExpr::Call(mut call) => {
			call.args = call.args.into_iter().map(rec).collect();
			LogicalExpr::Call(call)
		}
		LogicalExpr::If(mut if_expr) => {
			if_expr.branches =
				if_expr.branches.into_iter().map(|(c, t)| (rec(c), rec(t))).collect();
			if_expr.otherwise = if_expr.otherwise.map(rec);
			LogicalExpr::If(if_expr)
		}
		LogicalExpr::Array(items) => LogicalExpr::Array(items.into_iter().map(rec).collect()),
		LogicalExpr::Set(items) => LogicalExpr::Set(items.into_iter().map(rec).collect()),
		LogicalExpr::Object(entries) => {
			LogicalExpr::Object(entries.into_iter().map(|(k, v)| (k, rec(v))).collect())
		}
		LogicalExpr::Optional {
			base,
			then,
		} => LogicalExpr::Optional {
			base: Box::new(rec(*base)),
			then: Box::new(rec(*then)),
		},
		LogicalExpr::Index {
			base,
			index,
		} => LogicalExpr::Index {
			base: Box::new(rec(*base)),
			index: Box::new(rec(*index)),
		},
		LogicalExpr::First(inner) => LogicalExpr::First(Box::new(rec(*inner))),
		LogicalExpr::Last(inner) => LogicalExpr::Last(Box::new(rec(*inner))),
		LogicalExpr::Each(inner) => LogicalExpr::Each(Box::new(rec(*inner))),
		LogicalExpr::Flatten {
			base,
			explicit,
		} => LogicalExpr::Flatten {
			base: Box::new(rec(*base)),
			explicit,
		},
		LogicalExpr::Filter {
			base,
			predicate,
		} => LogicalExpr::Filter {
			base: Box::new(rec(*base)),
			predicate: Box::new(rec(*predicate)),
		},
		LogicalExpr::Method {
			base,
			name,
			args,
		} => LogicalExpr::Method {
			base: Box::new(rec(*base)),
			name,
			args: args.into_iter().map(rec).collect(),
		},
		LogicalExpr::Broadcast {
			base,
			body,
			flatten,
		} => LogicalExpr::Broadcast {
			base: Box::new(rec(*base)),
			body: Box::new(rec(*body)),
			flatten,
		},
		LogicalExpr::Invoke {
			target,
			args,
		} => LogicalExpr::Invoke {
			target: Box::new(rec(*target)),
			args: args.into_iter().map(rec).collect(),
		},
		other @ (LogicalExpr::Literal(_)
		| LogicalExpr::Param(_)
		| LogicalExpr::Table(_)
		| LogicalExpr::Constant(_)
		| LogicalExpr::RecordId(_)
		| LogicalExpr::Mock(_)
		| LogicalExpr::Doc
		| LogicalExpr::Current
		| LogicalExpr::Destructure {
			..
		}
		| LogicalExpr::Lookup {
			..
		}
		| LogicalExpr::Recurse(_)
		| LogicalExpr::RepeatRecurse(_)
		| LogicalExpr::SetField {
			..
		}
		| LogicalExpr::Closure(_)
		| LogicalExpr::Throw(_)
		| LogicalExpr::Break
		| LogicalExpr::Continue
		| LogicalExpr::Subquery(_)) => other,
	}
}

fn lower_table_source(
	source: &BoundTableSource,
	for_update: bool,
	base_rel: usize,
	policy: &DialectPolicy,
	sys: &SystemCatalogCtx<'_>,
) -> Result<LogicalOp, PlanError> {
	match source {
		BoundTableSource::Values => Ok(LogicalOp::Values(LogicalValues {
			expr: LogicalExpr::Array(vec![LogicalExpr::Object(vec![])]),
			for_update,
			written: false,
		})),
		// The rows of the table are those a statement wrote before this read ran: a variable holds
		// them as they are stored, and they are read as the rows of the table are.
		BoundTableSource::Table {
			rows_from: Some(variable),
			..
		} => Ok(LogicalOp::Values(LogicalValues {
			expr: LogicalExpr::Param(Param::from(variable.clone())),
			for_update,
			written: false,
		})),
		BoundTableSource::Table {
			name,
			schema,
			..
		} => {
			if let Some(rows) = crate::catalog::system::get_system_table_rows_with_other_databases(
				schema.as_deref(),
				name,
				sys.user_tables,
				sys.user_types,
				sys.user_schemas,
				sys.user_roles,
				sys.user_sequences,
				sys.other_databases,
				sys.database,
				policy.dialect,
			) {
				return Ok(LogicalOp::Values(LogicalValues {
					expr: LogicalExpr::Array(rows),
					for_update,
					written: false,
				}));
			}
			Ok(LogicalOp::Source(LogicalSource {
				source: SourceRef::Table(TableName::from(name.as_str())),
				schema: None,
				with: None,
				for_update,
			}))
		}
		BoundTableSource::Lateral {
			..
		}
		| BoundTableSource::LateralQuery {
			..
		} => Err(PlanError::UnsupportedStatement(
			"a LATERAL subquery that is not joined to a relation on its left".into(),
		)),
		// The rows were evaluated before the statement ran, once, as a variable holds them. A
		// reference that names the columns otherwise than the query does reads them under its
		// names.
		BoundTableSource::Subquery {
			query,
			rows_from: Some(held),
			..
		} => {
			let rows = LogicalOp::Values(LogicalValues {
				expr: LogicalExpr::Param(Param::from(held.variable.clone())),
				for_update: false,
				written: false,
			});
			if held.renames.is_empty() {
				return Ok(rows);
			}
			let fields = query
				.targets
				.iter()
				.map(|target| {
					let exposed = target_output_name(target);
					let held_name = held
						.renames
						.iter()
						.find_map(|(held_name, name)| (*name == exposed).then_some(held_name))
						.unwrap_or(&exposed);
					LogicalField::user(
						LogicalExpr::Field(held_name.as_str().into()),
						Some(OutputPath::field(exposed.clone())),
					)
				})
				.collect();
			Ok(LogicalOp::Subquery(LogicalSubquery {
				input: Box::new(LogicalOp::Project(LogicalProject {
					input: Box::new(rows),
					fields: LogicalFields::Select(fields),
					omit: vec![],
				})),
			}))
		}
		BoundTableSource::Subquery {
			query,
			..
		} => {
			let inner = lower_bound_select_internal(query, false, false, policy)?;
			Ok(LogicalOp::Subquery(LogicalSubquery {
				input: Box::new(inner),
			}))
		}
		BoundTableSource::Join {
			left,
			join_type,
			right,
			condition,
		} => {
			let left_count = count_source_relations(left);
			let right_count = count_source_relations(right);
			let alias_idx = left_count.saturating_sub(1);
			let right_base = base_rel + left_count;

			if let BoundTableSource::LateralQuery {
				query,
				..
			} = right.as_ref()
			{
				let left_op = lower_table_source(left, for_update, base_rel, policy, sys)?;
				let shifted_cond = condition.as_ref().map(|cond| match cond {
					BoundJoinCondition::On(expr) => {
						BoundJoinCondition::On(shift_bound_expr_relations(expr, base_rel))
					}
					BoundJoinCondition::Using(cols) => BoundJoinCondition::Using(cols.clone()),
				});
				return lower_lateral_query(
					left_op,
					query,
					alias_idx,
					*join_type,
					shifted_cond.as_ref(),
					policy,
				);
			}
			if let BoundTableSource::Lateral {
				targets,
				..
			} = right.as_ref()
			{
				let left_op = lower_table_source(left, for_update, base_rel, policy, sys)?;
				let shifted_cond = condition.as_ref().map(|cond| match cond {
					BoundJoinCondition::On(expr) => {
						BoundJoinCondition::On(shift_bound_expr_relations(expr, base_rel))
					}
					BoundJoinCondition::Using(cols) => BoundJoinCondition::Using(cols.clone()),
				});
				return lower_lateral(
					left_op,
					targets,
					alias_idx,
					*join_type,
					shifted_cond.as_ref(),
					policy,
				);
			}
			let left_op = lower_table_source(left, for_update, base_rel, policy, sys)?;
			let right_op = lower_table_source(right, for_update, right_base, policy, sys)?;

			let kind = match join_type {
				BoundJoinType::Inner | BoundJoinType::Cross => JoinKind::Inner,
				BoundJoinType::Left => JoinKind::Left,
				BoundJoinType::Right | BoundJoinType::Full => {
					return Err(PlanError::UnsupportedStatement(format!(
						"Join type {join_type:?} not supported directly in streaming engine"
					)));
				}
			};

			let alias = RelationAlias::new(alias_idx);
			let nested_right = right_count > 1;

			let mut on = Vec::new();
			let mut filter = None;
			let mut key_guards = Vec::new();

			if let Some(cond) = condition {
				match cond {
					BoundJoinCondition::On(expr) => {
						let shifted = shift_bound_expr_relations(expr, base_rel);
						let mut equi_pairs = Vec::new();
						let mut residual = Vec::new();
						extract_equi_conditions(&shifted, &mut equi_pairs, &mut residual);

						// An equality that compares columns of the same side, or compares a column
						// with a constant/parameter, is a residual join condition rather than an
						// An equality that compares columns of the same side, or a MySQL
						// boolean/parameter comparison against a non-key column (which needs
						// `mysql_bool_numeric_peer` coercion), is a residual join condition rather
						// than an equi-join key.
						for (l, r) in equi_pairs {
							let is_constant = |expr: &BoundExpr| {
								matches!(expr, BoundExpr::Literal(_) | BoundExpr::Param { .. })
							};
							let is_mysql_bool_coerced = policy.dialect == crate::SqlDialect::MySql
								&& id_column(&l).is_none()
								&& id_column(&r).is_none()
								&& link_column(&l).is_none()
								&& link_column(&r).is_none()
								&& (matches!(
									&l,
									BoundExpr::Literal(BoundLiteral::Boolean(_))
										| BoundExpr::Param { .. }
								) || matches!(
									&r,
									BoundExpr::Literal(BoundLiteral::Boolean(_))
										| BoundExpr::Param { .. }
								));
							if is_mysql_bool_coerced {
								residual.push(BoundExpr::Binary {
									left: Box::new(l),
									op: BoundBinaryOp::Equal,
									right: Box::new(r),
								});
								continue;
							}
							let within_left = !is_constant(&l)
								&& !is_constant(&r) && matches!(
								(expr_max_relation_index(&l), expr_max_relation_index(&r)),
								(Some(l_max), Some(r_max)) if l_max <= alias_idx && r_max <= alias_idx
							);
							let within_right = nested_right
								&& !is_constant(&l) && !is_constant(&r)
								&& matches!(
									(expr_min_relation_index(&l), expr_min_relation_index(&r)),
									(Some(l_min), Some(r_min)) if l_min > alias_idx && r_min > alias_idx
								);
							if within_left || within_right {
								residual.push(BoundExpr::Binary {
									left: Box::new(l),
									op: BoundBinaryOp::Equal,
									right: Box::new(r),
								});
								continue;
							}
							match probe_is_right(&l, &r, alias_idx) {
								Some(swap) => {
									let (probe, build) = if swap {
										(r, l)
									} else {
										(l, r)
									};
									// Ensure mixed-side expressions (referencing both left and
									// right relations in a single operand) stay in the residual.
									let valid_sides = !nested_right
										|| (expr_max_relation_index(&probe)
											.is_none_or(|m| m <= alias_idx)
											&& expr_min_relation_index(&build)
												.is_none_or(|m| m > alias_idx));
									if !valid_sides {
										residual.push(BoundExpr::Binary {
											left: Box::new(probe),
											op: BoundBinaryOp::Equal,
											right: Box::new(build),
										});
										continue;
									}
									let (probe_key, mut build_key) =
										lower_join_key(&probe, &build, policy)?;
									if nested_right {
										build_key = nest_right_join_aliases(
											build_key, alias_idx, left_count,
										);
									}
									key_guards.push(null_key_guard(&probe_key, &build_key, &alias));
									on.push((probe_key, build_key));
								}
								None => residual.push(BoundExpr::Binary {
									left: Box::new(l),
									op: BoundBinaryOp::Equal,
									right: Box::new(r),
								}),
							}
						}

						if !residual.is_empty() {
							let mut combined: Option<LogicalExpr> = None;
							for res in residual {
								let mut lowered = lower_truth(&res, policy)?;
								if nested_right {
									lowered =
										nest_right_join_aliases(lowered, alias_idx, left_count);
								}
								combined = match combined {
									Some(c) => Some(LogicalExpr::Binary {
										left: Box::new(c),
										op: BinaryOperator::And,
										right: Box::new(lowered),
									}),
									None => Some(lowered),
								};
							}
							filter = combined;
						}
					}
					BoundJoinCondition::Using(cols) => {
						for col in cols {
							let left_rid = leftmost_base_record_id_of(left);
							let right_rid = base_record_id_of(right);
							let left_detached = col == "id"
								&& left_rid
									.is_some_and(|(_, rid)| crate::catalog::is_detached_id(rid));
							let right_detached = col == "id"
								&& right_rid
									.is_some_and(|(_, rid)| crate::catalog::is_detached_id(rid));
							let left_is_rid = !left_detached
								&& left_rid
									.is_some_and(|(_, rid)| rid.unwrap_or("id") == col.as_str());
							let right_is_rid = !right_detached
								&& right_rid
									.is_some_and(|(_, rid)| rid.unwrap_or("id") == col.as_str());
							let left_field = if left_detached {
								crate::catalog::DETACHED_ID_FIELD
							} else if left_is_rid {
								"id"
							} else {
								col.as_str()
							};
							let right_field = if right_detached {
								crate::catalog::DETACHED_ID_FIELD
							} else if right_is_rid {
								"id"
							} else {
								col.as_str()
							};
							let left_key = LogicalExpr::Field(left_field.into());
							let right_key =
								RelationAlias::new(alias_idx).access(right_field.to_owned());
							let (probe_key, build_key) = if col == "id"
								&& !left_detached && !right_detached
								&& !left_is_rid && !right_is_rid
							{
								lower_using_id_key(left, right, left_key, right_key)
							} else if left_is_rid || right_is_rid {
								let lt = left_is_rid.then(|| left_rid.map(|(t, _)| t)).flatten();
								let rt = right_is_rid.then(|| right_rid.map(|(t, _)| t)).flatten();
								let renamed = col != "id";
								match (lt, rt) {
									(Some(l_tbl), Some(r_tbl)) if l_tbl == r_tbl => {
										(left_key, right_key)
									}
									(Some(_), Some(r_tbl)) => {
										(record_of(r_tbl, key_of(left_key, false)), right_key)
									}
									(None, Some(r_tbl)) => (
										record_of(
											r_tbl,
											if renamed {
												key_of(left_key, true)
											} else {
												left_key
											},
										),
										right_key,
									),
									(Some(_), None) => (
										key_of(left_key, false),
										if renamed {
											key_of(right_key, true)
										} else {
											right_key
										},
									),
									(None, None) => (left_key, right_key),
								}
							} else {
								(left_key, right_key)
							};
							key_guards.push(null_key_guard(&probe_key, &build_key, &alias));
							on.push((probe_key, build_key));
						}
					}
				}
			}

			// The engine pairs rows whose keys are equal, a NULL key with a NULL one and a NONE key
			// with a NONE one, where in SQL a NULL equals nothing. The guards come first so that a
			// pair that cannot match is not judged by the residual.
			if let Some(guard) = key_guards.into_iter().reduce(|all, next| LogicalExpr::Binary {
				left: Box::new(all),
				op: BinaryOperator::And,
				right: Box::new(next),
			}) {
				filter = Some(match filter {
					Some(residual) => LogicalExpr::Binary {
						left: Box::new(guard),
						op: BinaryOperator::And,
						right: Box::new(residual),
					},
					None => guard,
				});
			}

			let joined = LogicalOp::Join(LogicalJoin::new(
				left_op,
				right_op,
				kind,
				on,
				filter,
				alias.clone(),
				EvalFrame::caller(),
			));
			if nested_right {
				// Hoist nested right-side relations `_join{alias_idx}._join{k-1}` to flat top-level
				// slots `_join{alias_idx + k}` so outer clauses read every relation uniformly.
				let mut fields = Vec::with_capacity(right_count);
				fields.push(LogicalField::All);
				for k in 1..right_count {
					let inner_alias = RelationAlias::new(k - 1);
					let outer_alias = RelationAlias::new(alias_idx + k);
					fields.push(LogicalField::user(
						LogicalExpr::Access {
							base: Box::new(alias.field()),
							field: inner_alias.name().clone(),
						},
						Some(OutputPath::field(outer_alias.name().clone())),
					));
				}
				Ok(LogicalOp::Subquery(LogicalSubquery {
					input: Box::new(LogicalOp::Project(LogicalProject {
						input: Box::new(joined),
						fields: LogicalFields::Select(fields),
						omit: Vec::new(),
					})),
				}))
			} else {
				Ok(joined)
			}
		}
	}
}

/// The condition that the pair of keys `probe` and `build` of a join over `alias` is not a NULL
/// key, which the engine pairs with a NULL key and a NONE key with a NONE one.
///
/// Rows are paired only by equal keys, so both keys of a pair are NULL, both NONE or neither, and
/// the test of one of them serves. It tests the build key when that reads a field of the right row
/// as it is, which is the cheapest read and is a form the engine knows to raise no error, as
/// some plans of a join (holding a single left row) require of its condition. Otherwise it tests
/// the probe key.
fn null_key_guard(probe: &LogicalExpr, build: &LogicalExpr, alias: &RelationAlias) -> LogicalExpr {
	let reads_right_field =
		matches!(build, LogicalExpr::Access { base, .. } if **base == alias.field());
	crate::lower::expr::is_not_null_expr(if reads_right_field {
		build.clone()
	} else {
		probe.clone()
	})
}

/// Which side of a [`LogicalJoin`] a `WHERE` conjunct references, for predicate pushdown.
#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinFilterSide {
	/// No column references (literals, parameters, constants).
	Constant,
	/// References only columns from the left input (never the join's right alias).
	LeftOnly,
	/// References only fields of the join's right alias (`<alias>.<col>`).
	RightOnly,
	/// References both sides, a bare alias, or an expression that must stay above the join.
	Unpushable,
}

fn combine_join_side(a: JoinFilterSide, b: JoinFilterSide) -> JoinFilterSide {
	match (a, b) {
		(JoinFilterSide::Constant, x) | (x, JoinFilterSide::Constant) => x,
		(JoinFilterSide::LeftOnly, JoinFilterSide::LeftOnly) => JoinFilterSide::LeftOnly,
		(JoinFilterSide::RightOnly, JoinFilterSide::RightOnly) => JoinFilterSide::RightOnly,
		_ => JoinFilterSide::Unpushable,
	}
}

fn is_safe_pushdown_binary_op(op: &BinaryOperator) -> bool {
	matches!(
		op,
		BinaryOperator::Equal
			| BinaryOperator::ExactEqual
			| BinaryOperator::NotEqual
			| BinaryOperator::LessThan
			| BinaryOperator::LessThanEqual
			| BinaryOperator::MoreThan
			| BinaryOperator::MoreThanEqual
			| BinaryOperator::And
			| BinaryOperator::Or
			| BinaryOperator::Inside
			| BinaryOperator::NotInside
			| BinaryOperator::Contain
			| BinaryOperator::NotContain
			| BinaryOperator::ContainAll
			| BinaryOperator::ContainAny
			| BinaryOperator::ContainNone
			| BinaryOperator::NullCoalescing
	)
}

/// Whether `expr` is a pure scalar transform over `Current` and constants (as produced by
/// `Optional { base: $param, then: type::record('t', $this) }`).
fn is_pure_current_transform(expr: &LogicalExpr) -> bool {
	match expr {
		LogicalExpr::Current
		| LogicalExpr::Literal(_)
		| LogicalExpr::Param(_)
		| LogicalExpr::Table(_)
		| LogicalExpr::Constant(_) => true,
		LogicalExpr::RecordId(rid) => matches!(
			rid.key,
			LogicalRecordIdKey::Number(_)
				| LogicalRecordIdKey::String(_)
				| LogicalRecordIdKey::Uuid(_)
		),
		LogicalExpr::Prefix {
			op: PrefixOperator::Cast(_) | PrefixOperator::Not,
			expr,
		} => is_pure_current_transform(expr),
		LogicalExpr::Call(call) => {
			let Function::Normal(name) = &call.receiver else {
				return false;
			};
			(name.starts_with("type::is_")
				|| matches!(
					name.as_str(),
					"record::id"
						| "type::record" | "type::datetime"
						| "type::uuid" | "type::string"
						| "type::int" | "type::float"
						| "type::decimal" | "type::bool"
				)) && call.args.iter().all(is_pure_current_transform)
		}
		LogicalExpr::If(if_expr) => {
			if_expr
				.branches
				.iter()
				.all(|(c, t)| is_pure_current_transform(c) && is_pure_current_transform(t))
				&& if_expr.otherwise.as_ref().is_none_or(is_pure_current_transform)
		}
		LogicalExpr::Binary {
			left,
			op,
			right,
		} if is_safe_pushdown_binary_op(op) => {
			is_pure_current_transform(left) && is_pure_current_transform(right)
		}
		LogicalExpr::Array(_)
		| LogicalExpr::Set(_)
		| LogicalExpr::Object(_)
		| LogicalExpr::Mock(_)
		| LogicalExpr::Field(_)
		| LogicalExpr::Doc
		| LogicalExpr::Access {
			..
		}
		| LogicalExpr::Index {
			..
		}
		| LogicalExpr::First(_)
		| LogicalExpr::Last(_)
		| LogicalExpr::Each(_)
		| LogicalExpr::Flatten {
			..
		}
		| LogicalExpr::Filter {
			..
		}
		| LogicalExpr::Method {
			..
		}
		| LogicalExpr::Destructure {
			..
		}
		| LogicalExpr::Optional {
			..
		}
		| LogicalExpr::Lookup {
			..
		}
		| LogicalExpr::Recurse(_)
		| LogicalExpr::RepeatRecurse(_)
		| LogicalExpr::Broadcast {
			..
		}
		| LogicalExpr::SetField {
			..
		}
		| LogicalExpr::Prefix {
			..
		}
		| LogicalExpr::Postfix {
			..
		}
		| LogicalExpr::Invoke {
			..
		}
		| LogicalExpr::Binary {
			..
		}
		| LogicalExpr::Closure(_)
		| LogicalExpr::Throw(_)
		| LogicalExpr::Break
		| LogicalExpr::Continue
		| LogicalExpr::Subquery(_) => false,
	}
}

/// Classify a `WHERE` conjunct relative to a join's right `alias`, permitting only safe,
/// non-throwing expression shapes so pushing below a join cannot trigger spurious errors on
/// unmatched rows.
fn classify_join_expr(expr: &LogicalExpr, alias: &str) -> JoinFilterSide {
	match expr {
		LogicalExpr::Literal(_)
		| LogicalExpr::Param(_)
		| LogicalExpr::Table(_)
		| LogicalExpr::Constant(_) => JoinFilterSide::Constant,
		LogicalExpr::RecordId(rid) => match rid.key {
			LogicalRecordIdKey::Number(_)
			| LogicalRecordIdKey::String(_)
			| LogicalRecordIdKey::Uuid(_) => JoinFilterSide::Constant,
			LogicalRecordIdKey::Array(_)
			| LogicalRecordIdKey::Object(_)
			| LogicalRecordIdKey::Generate(_)
			| LogicalRecordIdKey::Range(_) => JoinFilterSide::Unpushable,
		},
		LogicalExpr::Optional {
			base,
			then,
		} => {
			if classify_join_expr(base, alias) == JoinFilterSide::Constant
				&& is_pure_current_transform(then)
			{
				JoinFilterSide::Constant
			} else {
				JoinFilterSide::Unpushable
			}
		}
		LogicalExpr::Field(name) => {
			if name.as_str() == alias {
				JoinFilterSide::Unpushable
			} else {
				JoinFilterSide::LeftOnly
			}
		}
		LogicalExpr::Access {
			base,
			..
		} => {
			if matches!(base.as_ref(), LogicalExpr::Field(name) if name.as_str() == alias) {
				JoinFilterSide::RightOnly
			} else {
				classify_join_expr(base, alias)
			}
		}
		LogicalExpr::Array(items) => items.iter().fold(JoinFilterSide::Constant, |acc, item| {
			combine_join_side(acc, classify_join_expr(item, alias))
		}),
		LogicalExpr::Binary {
			left,
			op,
			right,
		} if is_safe_pushdown_binary_op(op) => {
			combine_join_side(classify_join_expr(left, alias), classify_join_expr(right, alias))
		}
		LogicalExpr::Prefix {
			op: PrefixOperator::Not,
			expr,
		} => classify_join_expr(expr, alias),
		LogicalExpr::Prefix {
			op: PrefixOperator::Cast(_),
			expr,
		} => {
			if classify_join_expr(expr, alias) == JoinFilterSide::Constant {
				JoinFilterSide::Constant
			} else {
				JoinFilterSide::Unpushable
			}
		}
		LogicalExpr::Call(call) => {
			let Function::Normal(name) = &call.receiver else {
				return JoinFilterSide::Unpushable;
			};
			let arg_side = call.args.iter().fold(JoinFilterSide::Constant, |acc, arg| {
				combine_join_side(acc, classify_join_expr(arg, alias))
			});
			match name.as_str() {
				"record::id" => arg_side,
				n if n.starts_with("type::is_") => arg_side,
				"type::record" | "type::datetime" | "type::uuid" | "type::string" | "type::int"
				| "type::float" | "type::decimal" | "type::bool"
					if arg_side == JoinFilterSide::Constant =>
				{
					JoinFilterSide::Constant
				}
				_ => JoinFilterSide::Unpushable,
			}
		}
		LogicalExpr::If(if_expr) => {
			let mut side = JoinFilterSide::Constant;
			for (cond, then) in &if_expr.branches {
				side = combine_join_side(side, classify_join_expr(cond, alias));
				side = combine_join_side(side, classify_join_expr(then, alias));
			}
			if let Some(otherwise) = &if_expr.otherwise {
				side = combine_join_side(side, classify_join_expr(otherwise, alias));
			}
			side
		}
		LogicalExpr::Set(_)
		| LogicalExpr::Object(_)
		| LogicalExpr::Mock(_)
		| LogicalExpr::Doc
		| LogicalExpr::Current
		| LogicalExpr::Index {
			..
		}
		| LogicalExpr::First(_)
		| LogicalExpr::Last(_)
		| LogicalExpr::Each(_)
		| LogicalExpr::Flatten {
			..
		}
		| LogicalExpr::Filter {
			..
		}
		| LogicalExpr::Method {
			..
		}
		| LogicalExpr::Destructure {
			..
		}
		| LogicalExpr::Lookup {
			..
		}
		| LogicalExpr::Recurse(_)
		| LogicalExpr::RepeatRecurse(_)
		| LogicalExpr::Broadcast {
			..
		}
		| LogicalExpr::SetField {
			..
		}
		| LogicalExpr::Prefix {
			..
		}
		| LogicalExpr::Postfix {
			..
		}
		| LogicalExpr::Invoke {
			..
		}
		| LogicalExpr::Binary {
			..
		}
		| LogicalExpr::Closure(_)
		| LogicalExpr::Throw(_)
		| LogicalExpr::Break
		| LogicalExpr::Continue
		| LogicalExpr::Subquery(_) => JoinFilterSide::Unpushable,
	}
}

/// Strip leading `<alias>.` accesses from a right-only predicate so it evaluates directly against
/// rows of the join's right input.
fn strip_join_alias(expr: LogicalExpr, alias: &str) -> LogicalExpr {
	match expr {
		LogicalExpr::Access {
			base,
			field,
		} => {
			if matches!(base.as_ref(), LogicalExpr::Field(name) if name.as_str() == alias) {
				LogicalExpr::Field(field)
			} else {
				LogicalExpr::Access {
					base: Box::new(strip_join_alias(*base, alias)),
					field,
				}
			}
		}
		LogicalExpr::Array(items) => {
			LogicalExpr::Array(items.into_iter().map(|i| strip_join_alias(i, alias)).collect())
		}
		LogicalExpr::Binary {
			left,
			op,
			right,
		} => LogicalExpr::Binary {
			left: Box::new(strip_join_alias(*left, alias)),
			op,
			right: Box::new(strip_join_alias(*right, alias)),
		},
		LogicalExpr::Prefix {
			op,
			expr,
		} => LogicalExpr::Prefix {
			op,
			expr: Box::new(strip_join_alias(*expr, alias)),
		},
		LogicalExpr::Call(mut call) => {
			call.args = call.args.into_iter().map(|a| strip_join_alias(a, alias)).collect();
			LogicalExpr::Call(call)
		}
		LogicalExpr::If(mut if_expr) => {
			if_expr.branches = if_expr
				.branches
				.into_iter()
				.map(|(c, t)| (strip_join_alias(c, alias), strip_join_alias(t, alias)))
				.collect();
			if_expr.otherwise = if_expr.otherwise.map(|o| strip_join_alias(o, alias));
			LogicalExpr::If(if_expr)
		}
		other @ (LogicalExpr::Literal(_)
		| LogicalExpr::Set(_)
		| LogicalExpr::Object(_)
		| LogicalExpr::RecordId(_)
		| LogicalExpr::Param(_)
		| LogicalExpr::Table(_)
		| LogicalExpr::Mock(_)
		| LogicalExpr::Constant(_)
		| LogicalExpr::Field(_)
		| LogicalExpr::Doc
		| LogicalExpr::Current
		| LogicalExpr::Index {
			..
		}
		| LogicalExpr::First(_)
		| LogicalExpr::Last(_)
		| LogicalExpr::Each(_)
		| LogicalExpr::Flatten {
			..
		}
		| LogicalExpr::Filter {
			..
		}
		| LogicalExpr::Method {
			..
		}
		| LogicalExpr::Destructure {
			..
		}
		| LogicalExpr::Optional {
			..
		}
		| LogicalExpr::Lookup {
			..
		}
		| LogicalExpr::Recurse(_)
		| LogicalExpr::RepeatRecurse(_)
		| LogicalExpr::Broadcast {
			..
		}
		| LogicalExpr::SetField {
			..
		}
		| LogicalExpr::Postfix {
			..
		}
		| LogicalExpr::Invoke {
			..
		}
		| LogicalExpr::Closure(_)
		| LogicalExpr::Throw(_)
		| LogicalExpr::Break
		| LogicalExpr::Continue
		| LogicalExpr::Subquery(_)) => other,
	}
}

fn split_and_conjuncts(expr: LogicalExpr, out: &mut Vec<LogicalExpr>) {
	if let LogicalExpr::Binary {
		left,
		op: BinaryOperator::And,
		right,
	} = expr
	{
		split_and_conjuncts(*left, out);
		split_and_conjuncts(*right, out);
	} else {
		out.push(expr);
	}
}

fn join_and_conjuncts(conjuncts: Vec<LogicalExpr>) -> Option<LogicalExpr> {
	conjuncts.into_iter().reduce(|acc, next| LogicalExpr::Binary {
		left: Box::new(acc),
		op: BinaryOperator::And,
		right: Box::new(next),
	})
}

/// Push safe single-side `WHERE` conjuncts (and inner-join equi-key constant equalities) below
/// [`LogicalOp::Join`] nodes so base table inputs can use `RecordIdScan` and `IndexScan`.
fn push_filter_through_join(op: LogicalOp, predicate: LogicalExpr) -> LogicalOp {
	let LogicalOp::Join(mut join) = op else {
		return LogicalOp::Filter(LogicalFilter {
			input: Box::new(op),
			predicate,
		});
	};

	let alias = join.alias.name().to_owned();
	let is_inner = join.kind == JoinKind::Inner;
	let mut conjuncts = Vec::new();
	split_and_conjuncts(predicate, &mut conjuncts);

	let mut left_preds = Vec::new();
	let mut right_preds = Vec::new();
	let mut remaining = Vec::new();

	for conjunct in conjuncts {
		match classify_join_expr(&conjunct, &alias) {
			JoinFilterSide::LeftOnly => {
				// Propagate inner-join equality `probe_key = const` to the right input.
				if is_inner
					&& let LogicalExpr::Binary {
						left,
						op: BinaryOperator::Equal,
						right,
					} = &conjunct
				{
					let pair = if classify_join_expr(right, &alias) == JoinFilterSide::Constant {
						Some((left.as_ref(), right.as_ref()))
					} else if classify_join_expr(left, &alias) == JoinFilterSide::Constant {
						Some((right.as_ref(), left.as_ref()))
					} else {
						None
					};
					if let Some((key_expr, const_expr)) = pair {
						for (probe_key, build_key) in &join.on {
							if probe_key == key_expr
								&& classify_join_expr(build_key, &alias)
									== JoinFilterSide::RightOnly
							{
								right_preds.push(LogicalExpr::Binary {
									left: Box::new(strip_join_alias(build_key.clone(), &alias)),
									op: BinaryOperator::Equal,
									right: Box::new(const_expr.clone()),
								});
							}
						}
					}
				}
				left_preds.push(conjunct);
			}
			JoinFilterSide::RightOnly if is_inner => {
				// Propagate inner-join equality `build_key = const` to the left input.
				if let LogicalExpr::Binary {
					left,
					op: BinaryOperator::Equal,
					right,
				} = &conjunct
				{
					let pair = if classify_join_expr(right, &alias) == JoinFilterSide::Constant {
						Some((left.as_ref(), right.as_ref()))
					} else if classify_join_expr(left, &alias) == JoinFilterSide::Constant {
						Some((right.as_ref(), left.as_ref()))
					} else {
						None
					};
					if let Some((key_expr, const_expr)) = pair {
						for (probe_key, build_key) in &join.on {
							if build_key == key_expr
								&& classify_join_expr(probe_key, &alias) == JoinFilterSide::LeftOnly
							{
								left_preds.push(LogicalExpr::Binary {
									left: Box::new(probe_key.clone()),
									op: BinaryOperator::Equal,
									right: Box::new(const_expr.clone()),
								});
							}
						}
					}
				}
				right_preds.push(strip_join_alias(conjunct, &alias));
			}
			JoinFilterSide::RightOnly | JoinFilterSide::Constant | JoinFilterSide::Unpushable => {
				remaining.push(conjunct)
			}
		}
	}

	let [mut left_input, mut right_input] = *join.inputs;
	if let Some(left_pred) = join_and_conjuncts(left_preds) {
		left_input = push_filter_through_join(left_input, left_pred);
	}
	if let Some(right_pred) = join_and_conjuncts(right_preds) {
		right_input = push_filter_through_join(right_input, right_pred);
	}
	join.inputs = Box::new([left_input, right_input]);

	let joined = LogicalOp::Join(join);
	match join_and_conjuncts(remaining) {
		Some(rem) => LogicalOp::Filter(LogicalFilter {
			input: Box::new(joined),
			predicate: rem,
		}),
		None => joined,
	}
}

/// `expr` with the key read of an `id` column undone: the stored field itself.
fn as_stored(expr: &BoundExpr) -> BoundExpr {
	match expr {
		BoundExpr::Column(col) => BoundExpr::Column(BoundColumnRef {
			id_table: None,
			detached_id: false,
			..col.clone()
		}),
		other @ BoundExpr::Literal(_)
		| other @ BoundExpr::Access {
			..
		}
		| other @ BoundExpr::Param {
			..
		}
		| other @ BoundExpr::Binary {
			..
		}
		| other @ BoundExpr::Unary {
			..
		}
		| other @ BoundExpr::FunctionCall {
			..
		}
		| other @ BoundExpr::Case {
			..
		}
		| other @ BoundExpr::Between {
			..
		}
		| other @ BoundExpr::InList {
			..
		}
		| other @ BoundExpr::IsNull {
			..
		}
		| other @ BoundExpr::Cast {
			..
		}
		| other @ BoundExpr::Collate {
			..
		}
		| other @ BoundExpr::ScalarSubquery(_)
		| other @ BoundExpr::Exists(_)
		| other @ BoundExpr::InSubquery {
			..
		}
		| other @ BoundExpr::ArraySubquery(_)
		| other @ BoundExpr::WindowFunction {
			..
		}
		| other @ BoundExpr::UserVar(_)
		| other @ BoundExpr::SystemVar {
			..
		} => other.clone(),
	}
}

/// The field that reads the stored record id an aggregation produced as the output `name` as its
/// key, under the same name. The group of the absent id an outer join leaves reads as absent.
fn key_output_field(name: String) -> LogicalField {
	LogicalField::user(
		key_of(LogicalExpr::Field(name.clone().into()), true),
		Some(OutputPath::field(name)),
	)
}

/// Lower a `WHERE` predicate.
///
/// A predicate is judged for truth alone, so its `AND` and `OR` are the engine's own
/// ([`lower_truth`]). A top-level conjunct that compares the `id` of a base table with keys is
/// lowered as the lookup of the records the keys name, and its conjuncts are joined by the
/// engine's own `AND` so the engine finds the lookup among them.
fn lower_where(expr: &BoundExpr, policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let mut conjuncts = Vec::new();
	collect_conjuncts(expr, &mut conjuncts);
	let lookups = conjuncts
		.iter()
		.map(|conjunct| lower_lookup_predicate(conjunct, policy))
		.collect::<Result<Vec<_>, _>>()?;
	if lookups.iter().all(Option::is_none) {
		return lower_truth(expr, policy);
	}
	let mut lowered = conjuncts.into_iter().zip(lookups).map(|(conjunct, lookup)| match lookup {
		Some(lookup) => Ok(lookup),
		None => lower_truth(conjunct, policy),
	});
	let Some(first) = lowered.next() else {
		return lower_truth(expr, policy);
	};
	lowered.try_fold(first?, |acc, next| {
		Ok(LogicalExpr::Binary {
			left: Box::new(acc),
			op: BinaryOperator::And,
			right: Box::new(next?),
		})
	})
}

/// The operands of the `AND` chain `expr`, left to right.
fn collect_conjuncts<'a>(expr: &'a BoundExpr, out: &mut Vec<&'a BoundExpr>) {
	match expr {
		BoundExpr::Binary {
			left,
			op: BoundBinaryOp::And,
			right,
		} => {
			collect_conjuncts(left, out);
			collect_conjuncts(right, out);
		}
		other @ BoundExpr::Literal(_)
		| other @ BoundExpr::Column(_)
		| other @ BoundExpr::Access {
			..
		}
		| other @ BoundExpr::Param {
			..
		}
		| other @ BoundExpr::Binary {
			..
		}
		| other @ BoundExpr::Unary {
			..
		}
		| other @ BoundExpr::FunctionCall {
			..
		}
		| other @ BoundExpr::Case {
			..
		}
		| other @ BoundExpr::Between {
			..
		}
		| other @ BoundExpr::InList {
			..
		}
		| other @ BoundExpr::IsNull {
			..
		}
		| other @ BoundExpr::Cast {
			..
		}
		| other @ BoundExpr::Collate {
			..
		}
		| other @ BoundExpr::ScalarSubquery(_)
		| other @ BoundExpr::Exists(_)
		| other @ BoundExpr::InSubquery {
			..
		}
		| other @ BoundExpr::ArraySubquery(_)
		| other @ BoundExpr::WindowFunction {
			..
		}
		| other @ BoundExpr::UserVar(_)
		| other @ BoundExpr::SystemVar {
			..
		} => out.push(other),
	}
}

/// The base table `source` reads when it is a single base table.
fn base_table_of(source: &BoundTableSource) -> Option<&str> {
	match source {
		BoundTableSource::Table {
			name,
			schema,
			..
		} if !crate::catalog::system::is_system_catalog_table(schema.as_deref(), name) => {
			Some(name.as_str())
		}
		BoundTableSource::Table {
			..
		}
		| BoundTableSource::Subquery {
			..
		}
		| BoundTableSource::Lateral {
			..
		}
		| BoundTableSource::LateralQuery {
			..
		}
		| BoundTableSource::Join {
			..
		}
		| BoundTableSource::Values => None,
	}
}

/// The base table `select` reads, when its only source is a single base table.
fn sole_base_table(select: &BoundSelect) -> Option<&str> {
	select.from.as_ref().and_then(base_table_of)
}

/// The base table whose row is the left row of a join over `source`: its leftmost relation.
fn leftmost_base_table(source: &BoundTableSource) -> Option<&str> {
	match source {
		BoundTableSource::Join {
			left,
			..
		} => leftmost_base_table(left),
		other @ BoundTableSource::Table {
			..
		}
		| other @ BoundTableSource::Subquery {
			..
		}
		| other @ BoundTableSource::Lateral {
			..
		}
		| other @ BoundTableSource::LateralQuery {
			..
		}
		| other @ BoundTableSource::Values => base_table_of(other),
	}
}

/// The base table and optional `record_id_column` that `source` reads when it is a single base
/// table.
fn base_record_id_of(source: &BoundTableSource) -> Option<(&str, Option<&str>)> {
	match source {
		BoundTableSource::Table {
			name,
			schema,
			record_id_column,
			..
		} if !crate::catalog::system::is_system_catalog_table(schema.as_deref(), name) => {
			Some((name.as_str(), record_id_column.as_deref()))
		}
		BoundTableSource::Table {
			..
		}
		| BoundTableSource::Subquery {
			..
		}
		| BoundTableSource::Lateral {
			..
		}
		| BoundTableSource::LateralQuery {
			..
		}
		| BoundTableSource::Join {
			..
		}
		| BoundTableSource::Values => None,
	}
}

/// The base table and optional `record_id_column` of the leftmost relation of `source`.
fn leftmost_base_record_id_of(source: &BoundTableSource) -> Option<(&str, Option<&str>)> {
	match source {
		BoundTableSource::Join {
			left,
			..
		} => leftmost_base_record_id_of(left),
		other @ BoundTableSource::Table {
			..
		}
		| other @ BoundTableSource::Subquery {
			..
		}
		| other @ BoundTableSource::Lateral {
			..
		}
		| other @ BoundTableSource::LateralQuery {
			..
		}
		| other @ BoundTableSource::Values => base_record_id_of(other),
	}
}

/// Make a wildcard over a base table yield the key of the record id as its `id` (or
/// `record_id_column`), as an explicit primary-key column does: the wildcard, `*` or `t.*`, is
/// followed by the key under that column name, which replaces the stored record id the wildcard
/// yields. `last_wildcard` is the position of the last wildcard of the projection, if there is
/// one.
fn read_wildcard_id_as_key(
	fields: &mut Vec<LogicalField>,
	last_wildcard: Option<usize>,
	record_id_column: Option<&str>,
) {
	if let Some(last_all) = last_wildcard {
		if crate::catalog::is_detached_id(record_id_column) {
			fields.insert(
				last_all + 1,
				LogicalField::user(
					LogicalExpr::Field(crate::catalog::DETACHED_ID_FIELD.into()),
					Some(OutputPath::field("id".to_owned())),
				),
			);
			return;
		}
		let name = record_id_column.unwrap_or("id");
		fields.insert(
			last_all + 1,
			LogicalField::user(
				key_of(LogicalExpr::Field("id".into()), false),
				Some(OutputPath::field(name.to_owned())),
			),
		);
	}
}

/// Lower an equality join key `probe = build`.
///
/// When the build side is the `id` of a base table, it keeps the shape of the stored column and
/// the probe side is turned into the record of that table its value names (a key, or a record link
/// to the row), unless the probe is the `id` of the same table, whose stored record id is compared
/// as it is. When the probe side is the `id` of a base table and the build side a column or an
/// expression, the stored id is compared with the record of its table the build value names, which
/// leaves a build key that is no longer a bare column for the engine to read the build table by an
/// index.
///
/// A link column is joined as stored with the `id` of its target table and with a link column to
/// the same table. A link column on either side of anything else is joined with the record of its
/// target table the other side names. Otherwise the keys are lowered as they are.
fn lower_join_key(
	probe: &BoundExpr,
	build: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<(LogicalExpr, LogicalExpr), PlanError> {
	if let Some((probe_col, build_col)) = same_table_pair(probe, build) {
		return Ok((lower_column_raw(probe_col), lower_column_raw(build_col)));
	}
	if let Some((build_col, build_table)) = id_column(build) {
		if let Some((probe_col, probe_table)) = id_column(probe)
			&& probe_table == build_table
		{
			return Ok((lower_column_raw(probe_col), lower_column_raw(build_col)));
		}
		return Ok((
			record_of(build_table, lower_stored(probe, policy)?),
			lower_column_raw(build_col),
		));
	}
	if let Some((probe_col, probe_table)) = id_column(probe)
		&& is_key_or_link(build)
	{
		return Ok((
			lower_column_raw(probe_col),
			record_of(probe_table, lower_stored(build, policy)?),
		));
	}
	if let Some((build_col, build_table)) = link_column(build)
		&& let LinkOperand::Record(record) =
			link_operand(build_table, build_col.key_read, probe, policy)?
	{
		return Ok((record, lower_column_raw(build_col)));
	}
	if let Some((probe_col, probe_table)) = link_column(probe)
		&& let LinkOperand::Record(record) =
			link_operand(probe_table, probe_col.key_read, build, policy)?
	{
		return Ok((lower_column_raw(probe_col), record));
	}
	Ok((lower_stored(probe, policy)?, lower_stored(build, policy)?))
}

/// Lower the keys of `USING (id)` between `left` and `right`, whose row is read through
/// `right_key`. The key shapes follow the rules of [`lower_join_key`].
fn lower_using_id_key(
	left: &BoundTableSource,
	right: &BoundTableSource,
	left_key: LogicalExpr,
	right_key: LogicalExpr,
) -> (LogicalExpr, LogicalExpr) {
	match (leftmost_base_table(left), base_table_of(right)) {
		(Some(left_table), Some(right_table)) if left_table == right_table => (left_key, right_key),
		(Some(_), Some(right_table)) => {
			(record_of(right_table, key_of(left_key, false)), right_key)
		}
		(None, Some(right_table)) => (record_of(right_table, left_key), right_key),
		(Some(_), None) => (key_of(left_key, false), right_key),
		(None, None) => (left_key, right_key),
	}
}

fn extract_equi_conditions(
	expr: &BoundExpr,
	on: &mut Vec<(BoundExpr, BoundExpr)>,
	residual: &mut Vec<BoundExpr>,
) {
	match expr {
		BoundExpr::Binary {
			left,
			op: BoundBinaryOp::And,
			right,
		} => {
			extract_equi_conditions(left, on, residual);
			extract_equi_conditions(right, on, residual);
		}
		// A literal that spells a boolean is read as the type of the other side, which a key
		// comparison of the two values would not do.
		BoundExpr::Binary {
			left,
			op: BoundBinaryOp::Equal,
			right,
		} if pg_bool_spelling(left).is_none() && pg_bool_spelling(right).is_none() => {
			on.push((*left.clone(), *right.clone()));
		}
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
		| BoundExpr::FunctionCall {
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
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		}) => {
			residual.push(other.clone());
		}
	}
}

/// Whether the key of the rows on the left is the right side of the equality `l = r` in the
/// condition of the join whose right relation is `alias_idx + 1`, or `None` when the equality is
/// no key of the join.
///
/// A side orients the pair by the highest relation it reads. A side that reads a column whose
/// relation the schema left open ([`BoundColumnRef::also_in`]) is the opposite of a side that
/// names a relation, as the two sides of a key are. When no side names a relation (both are open,
/// or one is open and the other a literal or a parameter) the equality is judged on the joined
/// row.
fn probe_is_right(l: &BoundExpr, r: &BoundExpr, alias_idx: usize) -> Option<bool> {
	let is_constant =
		|expr: &BoundExpr| matches!(expr, BoundExpr::Literal(_) | BoundExpr::Param { .. });
	match (expr_max_relation_index(l), expr_max_relation_index(r)) {
		(Some(l_max), Some(r_max)) => Some(l_max > r_max),
		(None, Some(r_max)) if !is_constant(r) => Some(r_max <= alias_idx),
		(Some(l_max), None) if !is_constant(l) => Some(l_max > alias_idx),
		(None, _) | (_, None) => None,
	}
}

/// The lowest relation index of the columns `expr` reads, or `None` when it reads no column or a
/// column whose relation the schema left open ([`BoundColumnRef::also_in`]).
fn expr_min_relation_index(expr: &BoundExpr) -> Option<usize> {
	match expr {
		BoundExpr::Column(col) if col.also_in.is_empty() => Some(col.relation_index),
		BoundExpr::Column(_) => None,
		BoundExpr::Access {
			base,
			..
		} => expr_min_relation_index(base),
		BoundExpr::Binary {
			left,
			right,
			..
		} => match (expr_min_relation_index(left), expr_min_relation_index(right)) {
			(Some(a), Some(b)) => Some(a.min(b)),
			(Some(a), None) | (None, Some(a)) => Some(a),
			(None, None) => None,
		},
		BoundExpr::Unary {
			expr,
			..
		}
		| BoundExpr::Collate {
			expr,
			..
		}
		| BoundExpr::Cast {
			expr,
			..
		} => expr_min_relation_index(expr),
		BoundExpr::Literal(_)
		| BoundExpr::Param {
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
		} => None,
	}
}

/// The highest relation index of the columns `expr` reads, or `None` when it reads a column whose
/// relation the schema left open ([`BoundColumnRef::also_in`]).
fn expr_max_relation_index(expr: &BoundExpr) -> Option<usize> {
	match expr {
		BoundExpr::Column(col) if col.also_in.is_empty() => Some(col.relation_index),
		BoundExpr::Column(_) => None,
		BoundExpr::Access {
			base,
			..
		} => expr_max_relation_index(base),
		BoundExpr::Binary {
			left,
			right,
			..
		} => Some(expr_max_relation_index(left)?.max(expr_max_relation_index(right)?)),
		BoundExpr::Unary {
			expr,
			..
		}
		| BoundExpr::Collate {
			expr,
			..
		} => expr_max_relation_index(expr),
		BoundExpr::Literal(_)
		| BoundExpr::Param {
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
		} => Some(0),
	}
}
