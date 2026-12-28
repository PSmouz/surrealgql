//! Lowering from BoundExpr to SurrealDB `LogicalExpr`.

use std::str::FromStr;

use surrealdb_expr::expr::logical::{
	LogicalCall, LogicalExpr, LogicalField, LogicalIf, LogicalLiteral, LogicalOrder, OutputPath,
	RelationAlias,
};
use surrealdb_expr::expr::{BinaryOperator, Function, Kind, Param, PrefixOperator};
use surrealdb_expr::val::{Bytes, Uuid};
use surrealdb_strand::Strand;

use crate::array_literal::{is_array_space, parse_text_array_literal};
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::error::PlanError;
use crate::functions::{FunctionRegistry, SqlFunctionDef};
use crate::ir::{
	BoundBinaryOp, BoundColumnRef, BoundExpr, BoundLiteral, BoundOrder, BoundOrderDirection,
	BoundTarget, BoundUnaryOp,
};
use crate::lower::enum_rank::{extreme, is_label_set, label_set_literal, rank, scalar_enum};
use crate::lower::id_key::{
	equal, id_column, is_key_or_link, key_of, key_operand, key_read_as, lower_id_key, record_of,
	record_of_operand_typed, record_or_value,
};
use crate::lower::link::{
	LinkOperand, link_column, link_comparison_operand, link_operand, lower_stored, same_table_pair,
};
use crate::lower::network_rank::{
	canonical_literal as canonical_network_literal, canonical_param as canonical_network_param,
	common_network, is_network, key as network_key,
};
use crate::lower::plan::lower_bound_subquery;
use crate::lower::quote_ident::{lower_quote_ident, quote_ident_str};
use crate::lower::sql_like::{LikeSubstring, like_pattern_regex};
use crate::semantics::sql_like_to_regex;
use crate::system_vars::{MYSQL_SERVER_VERSION, SystemVariable, mysql_system_variable};
use crate::{SqlType, session_vars};

/// The engine kind a cast to the SQL type produces, `Kind::Any` for a type the cast leaves as it
/// is.
pub(crate) fn cast_kind(target_type: &str, dialect: SqlDialect) -> Kind {
	// A type the binder resolved to an enum of the database, with one `[]` for each array level.
	if let Some(spec) = target_type.strip_prefix("enum:") {
		let mut name = spec;
		let mut levels = 0;
		while let Some(inner) = name.strip_suffix("[]") {
			name = inner;
			levels += 1;
		}
		let mut kind = Kind::Named(name.to_owned());
		for _ in 0..levels {
			kind = Kind::Array(Box::new(kind), None);
		}
		return kind;
	}
	let clean_type = target_type.to_lowercase();
	let base_type = clean_type.split('(').next().unwrap_or(&clean_type).trim();
	match base_type {
		"int" | "integer" | "int4" | "int8" | "int2" | "smallint" | "bigint" | "signed" => {
			Kind::Int
		}
		"unsigned" => Kind::U64,
		"float" | "float8" | "float4" | "double" | "real" | "double precision" => Kind::Float,
		"numeric" | "decimal" | "dec" => {
			// MySQL `DECIMAL` without a precision is `DECIMAL(10,0)`; PostgreSQL `numeric` without
			// one holds any number of digits.
			let precision = clean_type
				.split_once('(')
				.map(|(_, rest)| rest.split([',', ')']).next().unwrap_or("").trim());
			let precision = match (precision, dialect) {
				(Some(precision), _) => Some(precision),
				(None, SqlDialect::MySql) => Some("10"),
				(None, SqlDialect::Postgres) => None,
			};
			crate::lower::ddl::decimal_kind(precision)
		}
		"money" => Kind::Decimal,
		// The catalog names a relation, a type or a function by its name, which stands for its
		// OID: a cast to `oid` or a `reg*` type keeps its operand, so a name stays the name a
		// client reads back and a number stays the OID it is.
		"oid" | "regclass" | "regproc" | "regprocedure" | "regoper" | "regoperator" | "regtype"
		| "regnamespace" | "regrole" | "regconfig" | "regdictionary" | "regcollation" => Kind::Any,
		"xid" | "cid" => Kind::U32,
		"xid8" | "pg_lsn" => Kind::U64,
		"text" | "varchar" | "char" | "character varying" | "bpchar" | "string" => Kind::String,
		"bool" | "boolean" => Kind::Bool,
		"date" => Kind::Date,
		// MySQL `TIME` is a signed duration, which is an interval; PostgreSQL `TIME` and `TIMETZ`
		// are a time of day.
		"time" if dialect == SqlDialect::MySql => Kind::Interval,
		"time" | "timetz" | "time without time zone" | "time with time zone" => Kind::Time,
		"interval" => Kind::Interval,
		// A PostgreSQL interval with a field qualifier, such as `interval day to second`.
		base if dialect == SqlDialect::Postgres && base.starts_with("interval ") => Kind::Interval,
		// MySQL `DATETIME` has no zone and `TIMESTAMP` is an instant, as PostgreSQL's
		// `timestamp` and `timestamptz` are.
		"datetime" | "timestamp" | "timestamp without time zone"
			if dialect == SqlDialect::Postgres || base_type == "datetime" =>
		{
			Kind::Timestamp
		}
		"timestamp" | "timestamptz" | "timestamp with time zone" => Kind::Datetime,
		_ => Kind::Any,
	}
}

/// The value of a numeric constant: a decimal when it fits one, and a bigdecimal otherwise. Both
/// are normalised, as a SurrealQL decimal literal is, so `1.50` reads as `1.5`.
pub(crate) enum NumericValue {
	Decimal(surrealdb_types::Decimal),
	BigDecimal(surrealdb_types::BigDecimal),
}

/// Read the text of a numeric constant (`1.50`, `1e3`, `123456789012345678901234567890.5`).
pub(crate) fn numeric_value(text: &str) -> Result<NumericValue, PlanError> {
	let big = text
		.parse::<surrealdb_types::BigDecimal>()
		.map_err(|_| PlanError::InvalidTextRepresentation(format!("numeric: \"{text}\"")))?;
	Ok(match surrealdb_types::Decimal::try_from(&big) {
		Ok(decimal) => NumericValue::Decimal(decimal),
		Err(_) => NumericValue::BigDecimal(big),
	})
}

/// The declared type of a cast to `numeric(p,s)` or `decimal(p,s)`, normalised to
/// `numeric(p,s)`. A MySQL `DECIMAL` without a precision is `DECIMAL(10,0)`. `None` for a
/// PostgreSQL `numeric` without a precision, which holds any number of digits, and for every
/// other type.
fn scaled_numeric(clean_type: &str, dialect: SqlDialect) -> Option<String> {
	let is_numeric = |base: &str| matches!(base.trim(), "numeric" | "decimal" | "dec" | "fixed");
	let Some((base, modifiers)) = clean_type.split_once('(') else {
		return (dialect == SqlDialect::MySql && is_numeric(clean_type))
			.then(|| "numeric(10,0)".to_owned());
	};
	if !is_numeric(base) {
		return None;
	}
	let modifiers: String = modifiers.chars().filter(|c| !c.is_whitespace()).collect();
	Some(format!("numeric({modifiers}"))
}

/// Whether a cast to text of `expr` is SurrealQL's cast to a string: for a string literal, an
/// operand of a text type, and the key an `id` or link column reads.
fn is_text_operand(expr: &BoundExpr, dialect: SqlDialect) -> bool {
	if let BoundExpr::Literal(BoundLiteral::String(_)) = expr {
		return true;
	}
	// The key of an `id` or link column is cast as SurrealQL casts a key.
	if let BoundExpr::Column(col) = expr
		&& (col.id_table.is_some() || col.link_table.is_some())
	{
		return true;
	}
	let ty = crate::lower::temporal::static_type(expr, dialect);
	matches!(ty, SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Char)
		&& declared_text(expr).is_none()
}

/// The PostgreSQL type a value of `expr` is declared as, as text: the `SQL TYPE` of a column or the
/// network type the catalog gives it, the target of a cast to a type with a family of its own, or
/// `bpchar` for a cast to a blank-padded character type.
/// A column whose `SQL TYPE` names a domain is declared as the domain's base type, which the
/// catalog types the column by. `None` when neither says.
fn declared_text(expr: &BoundExpr) -> Option<String> {
	if let BoundExpr::Column(col) = expr {
		let declared = col
			.declared_sql
			.as_deref()
			.filter(|declared| {
				declared.dialect()
					== surrealdb_expr::expr::statements::define::SqlTypeDialect::PostgreSql
			})
			.and_then(|declared| {
				let names_a_domain = SqlType::from_name(declared.base()) == SqlType::Unknown
					&& col.declared_type != SqlType::Unknown;
				if names_a_domain {
					col.declared_type.name()
				} else {
					Some(declared.canonical_text())
				}
			});
		// A column the catalog types as a network has no `SQL TYPE` to name it by.
		return declared.or_else(|| {
			if col.declared_type == SqlType::Inet {
				Some("inet".to_owned())
			} else if col.declared_type == SqlType::Cidr {
				Some("cidr".to_owned())
			} else {
				None
			}
		});
	}
	if let BoundExpr::Cast {
		target_type,
		..
	} = expr
		&& super::family_cast::is_family_target(target_type)
	{
		return Some(target_type.clone());
	}
	// A cast to `char(n)`, `character` or `bpchar` yields a blank-padded value, whose cast to text
	// drops the padding whatever the width.
	if let BoundExpr::Cast {
		target_type,
		..
	} = expr
		&& is_blank_padded(target_type)
	{
		return Some("bpchar".to_owned());
	}
	None
}

/// Whether a cast target names PostgreSQL's blank-padded character type: `char(n)`,
/// `character(n)` or `bpchar`, with or without a width.
pub(crate) fn is_blank_padded(target_type: &str) -> bool {
	SqlType::from_name(target_type.split('(').next().unwrap_or_default().trim()) == SqlType::Bpchar
}

/// A call of the builtin `name`.
fn call(name: &str, args: Vec<LogicalExpr>) -> LogicalExpr {
	LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal(name.to_owned()),
		args,
	}))
}

fn string_literal(text: &str) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::String(Strand::from(text)))
}

/// The operand of a MySQL cast to `TIME`, which is an interval: a datetime or timestamp is its time
/// of day, and any other value is left for the cast to read. The operand is evaluated once.
fn mysql_time_operand(value: LogicalExpr) -> LogicalExpr {
	let call = |name: &str, arg: LogicalExpr| {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal(name.to_string()),
			args: vec![arg],
		}))
	};
	let time_of_day = LogicalExpr::Prefix {
		op: PrefixOperator::Cast(Kind::Time),
		expr: Box::new(LogicalExpr::Current),
	};
	LogicalExpr::Optional {
		base: Box::new(value),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				call("type::is_datetime", LogicalExpr::Current)
					.or(call("type::is_timestamp", LogicalExpr::Current)),
				call("type::interval", time_of_day),
			)],
			otherwise: Some(LogicalExpr::Current),
		}))),
	}
}
/// Lower a `BoundExpr` to a SurrealDB `LogicalExpr`. An arm that is more than a few lines is a
/// function of its own that is never inlined here, so a call compiles only the arms it reaches.
/// Lower a `BoundExpr` to a SurrealDB `LogicalExpr`.
pub fn lower_bound_expr(
	expr: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	match expr {
		BoundExpr::Literal(lit) => match lit {
			BoundLiteral::Integer(i) => Ok(LogicalExpr::Literal(LogicalLiteral::Integer(*i))),
			BoundLiteral::Unsigned(u) => Ok(LogicalExpr::Literal(LogicalLiteral::U64(*u))),
			BoundLiteral::Float(f) => Ok(LogicalExpr::Literal(LogicalLiteral::Float(*f))),
			BoundLiteral::Numeric(text) => Ok(LogicalExpr::Literal(match numeric_value(text)? {
				NumericValue::Decimal(decimal) => LogicalLiteral::Decimal(decimal),
				NumericValue::BigDecimal(big) => LogicalLiteral::BigDecimal(Box::new(big)),
			})),
			BoundLiteral::String(s) => {
				Ok(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(s.as_str()))))
			}
			BoundLiteral::Boolean(b) => Ok(LogicalExpr::Literal(LogicalLiteral::Bool(*b))),
			BoundLiteral::Null => Ok(LogicalExpr::Literal(LogicalLiteral::Null)),
		},
		BoundExpr::Column(col) => {
			if col.id_table.is_some() {
				Ok(lower_id_key(col))
			} else if col.link_table.is_some() {
				Ok(key_of(lower_column_raw(col), true))
			} else {
				Ok(lower_column_raw(col))
			}
		}
		BoundExpr::Access {
			base,
			field,
		} => {
			let base_expr = lower_bound_expr(base, policy)?;
			Ok(LogicalExpr::Access {
				base: Box::new(base_expr),
				field: Strand::from(field.as_str()),
			})
		}
		BoundExpr::Param {
			name,
			..
		} => Ok(LogicalExpr::Param(Param::from(name.clone()))),
		BoundExpr::UserVar(name) => Ok(LogicalExpr::Param(Param::from(format!("user_var_{name}")))),
		BoundExpr::SystemVar {
			name,
			is_global,
		} => lower_system_var(name, *is_global, policy),
		BoundExpr::Binary {
			left,
			op,
			right,
		} => {
			if matches!(op, BoundBinaryOp::Regexp | BoundBinaryOp::RegexpCi) {
				lower_regex_match(left, right, *op == BoundBinaryOp::RegexpCi, false, policy)
			} else if let Some((left, right)) = mysql_widened_operands(left, *op, right, policy) {
				lower_binary_op(&left, *op, &right, policy)
			} else {
				lower_binary_op(left, *op, right, policy)
			}
		}
		BoundExpr::Unary {
			op,
			expr,
		} => lower_unary(*op, expr, policy),
		BoundExpr::FunctionCall {
			name,
			args,
			distinct,
		} => lower_function_call(name, args, *distinct, policy),
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => lower_case(operand, branches, else_expr, policy),
		BoundExpr::Between {
			expr,
			low,
			high,
			negated,
		} => lower_between(expr, low, high, *negated, policy),
		BoundExpr::InList {
			expr,
			list,
			negated,
		} => lower_in_list(expr, list, *negated, policy),
		BoundExpr::IsNull {
			expr,
			negated,
		} => {
			let is_null = lower_null_test(expr, policy)?;
			if *negated {
				Ok(LogicalExpr::Prefix {
					op: PrefixOperator::Not,
					expr: Box::new(is_null),
				})
			} else {
				Ok(is_null)
			}
		}
		BoundExpr::Collate {
			expr,
			..
		} => lower_bound_expr(expr, policy),
		BoundExpr::Cast {
			expr,
			target_type,
		} => lower_cast(expr, target_type, policy),
		BoundExpr::ScalarSubquery(subquery) => lower_scalar_subquery(subquery, policy),
		BoundExpr::Exists(subquery) => lower_exists(subquery, policy),
		BoundExpr::InSubquery {
			expr,
			subquery,
			negated,
		} => lower_in_subquery(expr, subquery, *negated, policy),
		BoundExpr::ArraySubquery(subquery) => {
			let sub_op = lower_bound_subquery(subquery, policy)?;
			Ok(LogicalExpr::Subquery(Box::new(sub_op)))
		}
		// A select computes its window calls with `Window` operators and reads each from the field
		// it is computed into, so a call reaches here only from a clause that has no rows to
		// compute it over.
		BoundExpr::WindowFunction {
			..
		} => Err(PlanError::WindowNotAllowed("this context".into())),
	}
}

/// A unary operator: `NOT` of a regex match is the negated match, and the others are NULL where
/// the operand is.
#[inline(never)]
fn lower_unary(
	op: BoundUnaryOp,
	expr: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if op == BoundUnaryOp::Not
		&& let BoundExpr::Binary {
			left,
			op: regex_op @ (BoundBinaryOp::Regexp | BoundBinaryOp::RegexpCi),
			right,
		} = expr
	{
		return lower_regex_match(left, right, *regex_op == BoundBinaryOp::RegexpCi, true, policy);
	}
	let inner = lower_bound_expr(expr, policy)?;
	match op {
		BoundUnaryOp::Not => Ok(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				is_null_expr(inner.clone()),
				LogicalExpr::Literal(LogicalLiteral::Null),
			)],
			otherwise: Some(LogicalExpr::Prefix {
				op: PrefixOperator::Not,
				expr: Box::new(inner),
			}),
		}))),
		BoundUnaryOp::Positive => Ok(inner),
		BoundUnaryOp::Negate => Ok(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				is_null_expr(inner.clone()),
				LogicalExpr::Literal(LogicalLiteral::Null),
			)],
			otherwise: Some(LogicalExpr::Prefix {
				op: PrefixOperator::Negate,
				expr: Box::new(inner),
			}),
		}))),
	}
}

/// A function call: its DISTINCT form, the vector functions, the dialects' function lowerings, the
/// built-ins with a lowering of their own, and otherwise the engine function the registry names.
#[inline(never)]
fn lower_function_call(
	name: &str,
	args: &[BoundExpr],
	distinct: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if name == crate::lower::fulltext::MATCH_FUNCTION {
		return crate::lower::fulltext::lower_match(args, policy);
	}
	if distinct && let Some(lowered) = lower_distinct_call(name, args, policy)? {
		return Ok(lowered);
	}

	let func_def = FunctionRegistry::lookup(name, policy.dialect)
		.ok_or_else(|| FunctionRegistry::unregistered(name, policy.dialect))?;

	if let Some(metric) = crate::vector::VectorMetric::from_function(name)
		&& let [a, b] = args
	{
		return Ok(super::vector_expr::lower_distance(
			metric,
			lower_bound_expr(a, policy)?,
			lower_bound_expr(b, policy)?,
		));
	}
	if name == "inner_product"
		&& let [a, b] = args
	{
		return Ok(super::vector_expr::lower_inner_product(
			lower_bound_expr(a, policy)?,
			lower_bound_expr(b, policy)?,
		));
	}
	if let Some(lowered) = crate::lower::functions::lower_function(name, args, policy)? {
		return Ok(lowered);
	}
	if let Some(lowered) = lower_special_call(name, args, policy)? {
		return Ok(lowered);
	}
	lower_registry_call(args, func_def, policy)
}

/// The lowering of an aggregate called with DISTINCT, or `None` where the call lowers as it does
/// without DISTINCT (`MIN` and `MAX`) or is not one this handles.
#[inline(never)]
fn lower_distinct_call(
	name: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	match name {
		"count" => {
			// A value of a collated text is counted once for all the spellings its collation
			// holds equal, so the values compared are their collation keys.
			let lower_keyed = |arg: &BoundExpr| -> Result<LogicalExpr, PlanError> {
				let lowered = lower_bound_expr(arg, policy)?;
				Ok(match super::collation::resolve_collation(std::iter::once(arg))? {
					Some(mode) => super::collation::wrap_key(mode, lowered),
					None => lowered,
				})
			};
			let lowered_arg = if args.len() == 1 {
				lower_keyed(&args[0])?
			} else if args.len() > 1 {
				let lowered_args: Vec<LogicalExpr> =
					args.iter().map(lower_keyed).collect::<Result<Vec<_>, _>>()?;
				// MySQL `COUNT(DISTINCT e1, e2, ...)` skips rows where ANY argument is
				// NULL. PostgreSQL `COUNT(DISTINCT (e1, e2, ...))` skips rows only when
				// ALL fields of the composite row are NULL.
				let skip_row = match policy.dialect {
					SqlDialect::MySql => lowered_args
						.iter()
						.cloned()
						.map(is_null_expr)
						.reduce(LogicalExpr::or)
						.unwrap_or(LogicalExpr::Literal(LogicalLiteral::Bool(false))),
					SqlDialect::Postgres => lowered_args
						.iter()
						.cloned()
						.map(is_null_expr)
						.reduce(LogicalExpr::and)
						.unwrap_or(LogicalExpr::Literal(LogicalLiteral::Bool(false))),
				};
				// Normalize `NONE` to `NULL` inside the tuple and wrap the tuple in a
				// single-key object so `array::group` deduplicates whole tuples rather
				// than flattening nested arrays.
				let normalized: Vec<LogicalExpr> = lowered_args
					.into_iter()
					.map(|e| LogicalExpr::Binary {
						left: Box::new(e),
						op: BinaryOperator::NullCoalescing,
						right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
					})
					.collect();
				LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![(skip_row, LogicalExpr::Literal(LogicalLiteral::Null))],
					otherwise: Some(LogicalExpr::Object(vec![(
						"k".to_string(),
						LogicalExpr::Array(normalized),
					)])),
				}))
			} else {
				return Err(PlanError::UnsupportedExpression(
					"COUNT(DISTINCT) requires 1 argument".into(),
				));
			};
			// COUNT(DISTINCT x) counts the distinct values of x other than NULL, as
			// COUNT(x) counts the rows whose x is not NULL. A missing x reads as NONE,
			// which array::group keeps apart from NULL, so both are removed.
			let group_call = LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::group".to_string()),
				args: vec![lowered_arg],
			}));
			let non_null = LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::complement".to_string()),
				args: vec![
					group_call,
					LogicalExpr::Array(vec![
						LogicalExpr::Literal(LogicalLiteral::Null),
						LogicalExpr::Literal(LogicalLiteral::None),
					]),
				],
			}));
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::len".to_string()),
				args: vec![non_null],
			}))));
		}
		"sum" => {
			let lowered_arg = if args.len() == 1 {
				lower_bound_expr(&args[0], policy)?
			} else {
				return Err(PlanError::UnsupportedExpression(
					"SUM(DISTINCT) requires 1 argument".into(),
				));
			};
			// The engine's aggregate that folds each distinct number of the group
			// once, and answers NULL for a group with none.
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::sum_distinct".to_string()),
				args: vec![lowered_arg],
			}))));
		}
		"avg" => {
			let lowered_arg = if args.len() == 1 {
				lower_bound_expr(&args[0], policy)?
			} else {
				return Err(PlanError::UnsupportedExpression(
					"AVG(DISTINCT) requires 1 argument".into(),
				));
			};
			if let Some(scale) = avg_exact_scale(&args[0], policy.dialect) {
				let mean = LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("math::mean_distinct".to_string()),
					args: vec![cast_non_null_bigdecimal(lowered_arg)],
				}));
				return Ok(Some(fit_avg_decimal(mean, scale, policy.dialect)));
			}
			// The engine's aggregate that folds each distinct number of the group
			// once, and answers NULL for a group with none.
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::mean_distinct".to_string()),
				args: vec![lowered_arg],
			}))));
		}
		"min" | "max" => {
			// MIN(DISTINCT x) is identical to MIN(x)
			// MAX(DISTINCT x) is identical to MAX(x)
		}
		"string_agg" | "group_concat" | "array_agg" | "json_agg" | "jsonb_agg" | "stddev"
		| "stddev_samp" | "variance" | "var_samp" | "std" | "stddev_pop" | "var_pop"
		| "json_arrayagg" => {
			return Err(PlanError::UnsupportedExpression(format!(
				"{}(DISTINCT ...)",
				name.to_uppercase()
			)));
		}
		_ => {}
	}
	Ok(None)
}

/// The lowering of the built-in `name` that has one of its own, or `None` for a name that has none.
/// Each lowering that is more than a few lines is a function of its own, so a call compiles only
/// the ones it reaches.
#[inline(never)]
fn lower_special_call(
	name: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	match name {
		"coalesce" | "ifnull" => return lower_coalesce(args, policy).map(Some),
		"nullif" if args.len() == 2 => return lower_nullif(args, policy).map(Some),
		"unnest" => {
			return Err(PlanError::UnsupportedExpression(
				"UNNEST outside a select-list target".into(),
			));
		}
		crate::functions::ARRAY_CONSTRUCTOR => {
			let lowered = args
				.iter()
				.map(|arg| lower_bound_expr(arg, policy))
				.collect::<Result<Vec<_>, _>>()?;
			return Ok(Some(LogicalExpr::Array(lowered)));
		}
		"jsonb_array_elements"
		| "json_array_elements"
		| "jsonb_array_elements_text"
		| "json_array_elements_text"
		| "jsonb_object_keys"
		| "json_object_keys"
		| "jsonb_each"
		| "json_each"
		| "jsonb_each_text"
		| "json_each_text"
		| crate::functions::ORDINALITY => {
			return Err(PlanError::UnsupportedExpression(format!(
				"{name} outside a FROM clause or bare select-list target"
			)));
		}
		crate::functions::BIT_AND => return lower_bit_and(args, policy).map(Some),
		crate::functions::SUBSCRIPT => return lower_subscript(args, policy).map(Some),
		"generate_subscripts" => {
			return Err(PlanError::UnsupportedExpression(
				"GENERATE_SUBSCRIPTS other than as a bare select-list target".into(),
			));
		}
		crate::functions::QUANTIFIED_ARRAY => {
			return lower_quantified_array(args, policy).map(Some);
		}
		"if" if args.len() == 3 => {
			let cond = lower_bound_expr(&args[0], policy)?;
			let then_val = lower_bound_expr(&args[1], policy)?;
			let else_val = lower_bound_expr(&args[2], policy)?;
			return Ok(Some(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(cond, then_val)],
				otherwise: Some(else_val),
			}))));
		}
		"greatest" if !args.is_empty() => {
			let lowered_args =
				args.iter().map(|a| lower_bound_expr(a, policy)).collect::<Result<Vec<_>, _>>()?;
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::max".to_string()),
				args: vec![LogicalExpr::Array(lowered_args)],
			}))));
		}
		"least" if !args.is_empty() => {
			let lowered_args =
				args.iter().map(|a| lower_bound_expr(a, policy)).collect::<Result<Vec<_>, _>>()?;
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::min".to_string()),
				args: vec![LogicalExpr::Array(lowered_args)],
			}))));
		}
		"version" => {
			let ver = match policy.dialect {
				SqlDialect::MySql => MYSQL_SERVER_VERSION,
				SqlDialect::Postgres => "PostgreSQL 16.0 (SurrealDB)",
			};
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(ver)))));
		}
		"connection_id" => {
			return Ok(Some(session_var_or(
				session_vars::MYSQL_CONNECTION_ID,
				LogicalExpr::Literal(LogicalLiteral::Integer(1)),
			)));
		}
		"last_insert_id" => {
			if let Some(arg) = args.first() {
				return lower_bound_expr(arg, policy).map(Some);
			}
			return Ok(Some(session_var_or(
				session_vars::MYSQL_LAST_INSERT_ID,
				LogicalExpr::Literal(LogicalLiteral::Integer(0)),
			)));
		}
		"row_count" => {
			return Ok(Some(session_var_or(
				session_vars::MYSQL_ROW_COUNT,
				LogicalExpr::Literal(LogicalLiteral::Integer(-1)),
			)));
		}
		"found_rows" => {
			return Ok(Some(session_var_or(
				session_vars::MYSQL_FOUND_ROWS,
				LogicalExpr::Literal(LogicalLiteral::Integer(0)),
			)));
		}
		"curdate" | "curtime" | "utc_timestamp" => {
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("time::now".to_string()),
				args: vec![],
			}))));
		}
		"unix_timestamp" => return lower_unix_seconds(args, policy).map(Some),
		"from_unixtime" if !args.is_empty() => {
			let arg = lower_bound_expr(&args[0], policy)?;
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("time::from::unix".to_string()),
				args: vec![arg],
			}))));
		}
		"regexp" | "regexp_like" if args.len() >= 2 => {
			return lower_regexp_call(name, args, policy).map(Some);
		}
		"current_database" | "database" | "schema" => {
			return Ok(Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("session::db".to_string()),
				args: Vec::new(),
			}))));
		}
		"current_schema" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("public")))));
		}
		"current_schemas" => return lower_current_schemas(args).map(Some),
		"current_user" | "user" => {
			let var = match policy.dialect {
				SqlDialect::MySql => session_vars::MYSQL_CURRENT_USER,
				SqlDialect::Postgres => session_vars::PG_CURRENT_USER,
			};
			return Ok(Some(session_var_or(
				var,
				LogicalExpr::Literal(LogicalLiteral::String(Strand::from("root"))),
			)));
		}
		"session_user" => {
			return Ok(Some(session_var_or(
				session_vars::PG_SESSION_USER,
				LogicalExpr::Literal(LogicalLiteral::String(Strand::from("root"))),
			)));
		}
		"pg_backend_pid" => {
			return Ok(Some(session_var_or(
				session_vars::PG_BACKEND_PID,
				LogicalExpr::Literal(LogicalLiteral::Integer(std::process::id() as i64)),
			)));
		}
		"pg_is_in_recovery" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Bool(false))));
		}
		"to_regtype" if args.len() == 1 => return lower_to_regtype(args, policy).map(Some),
		"pg_get_userbyid" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("root")))));
		}
		"pg_get_statisticsobjdef_columns" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Null)));
		}
		"pg_relation_is_publishable" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Bool(false))));
		}
		"pg_partition_ancestors" if args.len() == 1 => {
			// No table is partitioned, so a relation's ancestors are the relation alone.
			if let BoundExpr::Literal(BoundLiteral::String(text)) = &args[0]
				&& let Ok(oid) = text.trim().parse::<i64>()
			{
				return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Integer(oid))));
			}
			return lower_bound_expr(&args[0], policy).map(Some);
		}
		"pg_encoding_to_char" if args.len() == 1 => {
			return lower_pg_encoding_to_char(args, policy).map(Some);
		}
		"format_type" if !args.is_empty() => return lower_format_type(args, policy).map(Some),
		"pg_table_is_visible"
		| "pg_type_is_visible"
		| "pg_function_is_visible"
		| "has_schema_privilege"
		| "has_table_privilege"
		| "has_database_privilege"
		| "has_column_privilege" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Bool(true))));
		}
		"quote_ident" if args.len() == 1 => return lower_quote_ident_call(args, policy).map(Some),
		"obj_description" | "col_description" | "shobj_description" | "pg_tablespace_location" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Null)));
		}
		// The catalog stores an expression as the text `pg_get_expr` answers, and lists no
		// expression it does not store that way (`indexprs` and `indpred` are NULL).
		"pg_get_expr" if !args.is_empty() => {
			return lower_bound_expr(&args[0], policy).map(Some);
		}
		// A lock waits on other sessions, which a query cannot; the wire front end runs
		// a statement that is one call and passes nothing else here.
		"pg_advisory_lock"
		| "pg_try_advisory_lock"
		| "pg_advisory_unlock"
		| "pg_advisory_unlock_all" => {
			return Err(PlanError::UnsupportedExpression(format!(
				"{name} is supported only as a whole statement, `SELECT {name}(...)`"
			)));
		}
		"nextval" | "currval" | "setval" => {
			let target_fn = match name {
				"nextval" => "sequence::nextval",
				"currval" => "sequence::currval",
				"setval" => "sequence::setval",
				_ => unreachable!(),
			};
			return lower_pg_sequence_call(target_fn, args, policy).map(Some);
		}
		"lastval" => return Ok(Some(lower_pg_lastval(args))),
		// A function listed in `pg_proc` is built in and has no source to render.
		"pg_get_functiondef" | "pg_get_viewdef" | "pg_get_function_result" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Null)));
		}
		"pg_get_function_arguments" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("")))));
		}
		"pg_cancel_backend" | "pg_terminate_backend" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Bool(false))));
		}
		// Every index is over plain columns, so no index column is an expression.
		"pg_get_indexdef" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Null)));
		}
		"pg_relation_size" | "pg_total_relation_size" => {
			return Ok(Some(LogicalExpr::Literal(LogicalLiteral::Integer(0))));
		}
		"pg_size_pretty" if args.len() == 1 => {
			return Ok(Some(lower_pg_size_pretty(lower_bound_expr(&args[0], policy)?)));
		}
		// A planned statement has no session to keep the setting in: the call answers
		// with the value it was asked to set, as the function does.
		"set_config" => {
			return lower_bound_expr(&args[1], policy).map(Some);
		}
		"current_setting" => return lower_current_setting(args, policy).map(Some),
		"jsonb_build_object" | "json_build_object" | "json_object" => {
			return lower_json_object_call(args, policy).map(Some);
		}
		"json_array" => {
			let items =
				args.iter().map(|a| lower_bound_expr(a, policy)).collect::<Result<Vec<_>, _>>()?;
			return Ok(Some(LogicalExpr::Array(items)));
		}
		_ => {}
	}
	Ok(None)
}

/// The call of the engine function the registry maps `func_def` to, with the NULL handling SQL
/// asks for and the aggregates' answers for a group that holds no value.
#[inline(never)]
fn lower_registry_call(
	args: &[BoundExpr],
	func_def: &SqlFunctionDef,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let mapped_fn = func_def.internal_name.unwrap_or(func_def.name);
	if matches!(func_def.name, "min" | "max")
		&& let [arg] = args
	{
		if let Some(reference) = scalar_enum(arg) {
			return Ok(extreme(reference, lower_bound_expr(arg, policy)?, func_def.name == "max"));
		}
		if let Some(mode) = super::collation::resolve_collation([arg])? {
			return Ok(super::collation::extreme(
				mode,
				lower_bound_expr(arg, policy)?,
				func_def.name == "max",
			));
		}
	}
	if func_def.name == "group_concat" && args.len() > 1 {
		return Err(PlanError::UnsupportedExpression(
			"GROUP_CONCAT over several expressions".into(),
		));
	}
	let lower_args = if mapped_fn == "count"
		&& (args.is_empty()
			|| (args.len() == 1
				&& (matches!(&args[0], BoundExpr::Column(col) if counts_every_row(col))
					|| matches!(&args[0], BoundExpr::Literal(BoundLiteral::Integer(_))))))
	{
		Vec::new()
	} else if mapped_fn == "count" && args.len() == 1 {
		// The engine's aggregate that counts the values that are neither NULL nor NONE,
		// folding the argument as written: a per-row test inside the fold would keep the
		// scan from running on the stored row.
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("count::present".to_string()),
			args: vec![lower_stored(&args[0], policy)?],
		})));
	} else {
		args.iter().map(|a| lower_bound_expr(a, policy)).collect::<Result<Vec<_>, _>>()?
	};
	// A string function fails on a NULL argument where SQL answers NULL. An argument that
	// is a column, a literal or a parameter is read again in the test rather than bound,
	// so that the call stays a plain call over the stored row, as an index key needs.
	let string_function =
		func_def.is_scalar()
			&& matches!(
				mapped_fn,
				"string::lowercase"
					| "crypto::md5" | "crypto::sha1"
					| "string::uppercase"
					| "string::len" | "string::reverse"
					| "string::replace"
					| "string::repeat"
			);
	let present_literals = args.iter().all(
		|arg| matches!(arg, BoundExpr::Literal(literal) if !matches!(literal, BoundLiteral::Null)),
	);
	let plain_arguments = args.iter().all(|arg| {
		matches!(arg, BoundExpr::Column(_) | BoundExpr::Literal(_) | BoundExpr::Param { .. })
	});
	if string_function && !lower_args.is_empty() && !present_literals && plain_arguments {
		let null = lower_args
			.iter()
			.cloned()
			.map(is_null_expr)
			.reduce(LogicalExpr::or)
			.unwrap_or(LogicalExpr::Literal(LogicalLiteral::Bool(false)));
		return Ok(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(null, LogicalExpr::Literal(LogicalLiteral::Null))],
			otherwise: Some(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal(mapped_fn.to_string()),
				args: lower_args,
			}))),
		})));
	}
	if func_def.is_scalar()
		&& (mapped_fn.starts_with("math::") || (string_function && !present_literals))
		&& !lower_args.is_empty()
		&& !args.iter().all(|arg| {
			matches!(arg, BoundExpr::Literal(BoundLiteral::Integer(_) | BoundLiteral::Float(_)))
		}) {
		let refs: Vec<_> = (0..lower_args.len()).map(|index| current_item(index as i64)).collect();
		let null = refs
			.iter()
			.cloned()
			.map(is_null_expr)
			.reduce(LogicalExpr::or)
			.unwrap_or(LogicalExpr::Literal(LogicalLiteral::Bool(false)));
		return Ok(LogicalExpr::Optional {
			base: Box::new(LogicalExpr::Array(lower_args)),
			then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(null, LogicalExpr::Literal(LogicalLiteral::Null))],
				otherwise: Some(LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal(mapped_fn.to_string()),
					args: refs,
				}))),
			}))),
		});
	}
	// The value that decides whether the group holds any, as written.
	let counted = (matches!(mapped_fn, "math::sum" | "math::mean" | "array::join")
		&& !lower_args.is_empty())
	.then(|| lower_args[0].clone());
	let exact_avg_scale = if mapped_fn == "math::mean" && args.len() == 1 {
		avg_exact_scale(&args[0], policy.dialect)
	} else {
		None
	};
	let lower_args = if exact_avg_scale.is_some() && lower_args.len() == 1 {
		lower_args.into_iter().map(cast_non_null_bigdecimal).collect()
	} else if mapped_fn == "array::join" && !lower_args.is_empty() {
		// The value joins as text, so that a float or a decimal carries no SurrealQL
		// suffix and NULL stays NULL, which the join skips. A NULL separator is none, and
		// `GROUP_CONCAT(x)` joins on a comma.
		let mut given = lower_args.into_iter();
		let value = given.next().into_iter().map(|value| LogicalExpr::Optional {
			base: Box::new(value),
			then: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("type::string".to_string()),
				args: vec![LogicalExpr::Current],
			}))),
		});
		let separator = match given.next() {
			Some(separator) => LogicalExpr::Binary {
				left: Box::new(separator),
				op: BinaryOperator::NullCoalescing,
				right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("")))),
			},
			None => LogicalExpr::Literal(LogicalLiteral::String(Strand::from(","))),
		};
		value.chain(std::iter::once(separator)).collect()
	} else {
		lower_args
	};
	let call = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal(mapped_fn.to_string()),
		args: lower_args,
	}));
	let call = match exact_avg_scale {
		Some(scale) => fit_avg_decimal(call, scale, policy.dialect),
		None => call,
	};
	// The engine folds no value to 0 (and 0/0 to NaN), joins none to the empty string and
	// no value to NONE for MIN and MAX; SQL answers NULL when the group holds no value at
	// all, and an array aggregate answers NULL over no row. `array::min` skips NULL and
	// NONE and answers NONE where nothing is left, so it witnesses a group with no value
	// while folding the argument as written: a per-row test inside the fold would keep
	// the scan from running on the stored row.
	let empty = match counted {
		Some(value) => Some(LogicalExpr::Binary {
			left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::min".to_string()),
				args: vec![value],
			}))),
			op: BinaryOperator::Equal,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::None)),
		}),
		None if mapped_fn == "array::collect" => Some(LogicalExpr::Binary {
			left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("count".to_string()),
				args: Vec::new(),
			}))),
			op: BinaryOperator::Equal,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
		}),
		None => None,
	};
	if let Some(empty) = empty {
		return Ok(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(empty, LogicalExpr::Literal(LogicalLiteral::Null))],
			otherwise: Some(call),
		})));
	}
	if matches!(mapped_fn, "array::min" | "array::max") {
		return Ok(LogicalExpr::Binary {
			left: Box::new(call),
			op: BinaryOperator::NullCoalescing,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
		});
	}
	Ok(call)
}

/// `coalesce(a, b, ...)` and `ifnull`: the first argument that is not NULL.
#[inline(never)]
fn lower_coalesce(args: &[BoundExpr], policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let mut iter = args.iter().rev();
	let Some(last) = iter.next() else {
		return Ok(LogicalExpr::Literal(LogicalLiteral::Null));
	};
	let mut current = lower_bound_expr(last, policy)?;
	for prev in iter {
		let prev_l = lower_bound_expr(prev, policy)?;
		current = LogicalExpr::Binary {
			left: Box::new(prev_l),
			op: BinaryOperator::NullCoalescing,
			right: Box::new(current),
		};
	}
	Ok(current)
}

/// `nullif(a, b)`: NULL when the two are equal, `a` otherwise.
#[inline(never)]
fn lower_nullif(args: &[BoundExpr], policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let l_a = lower_bound_expr(&args[0], policy)?;
	let l_b = lower_bound_expr(&args[1], policy)?;
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(
			LogicalExpr::Binary {
				left: Box::new(l_a.clone()),
				op: BinaryOperator::Equal,
				right: Box::new(l_b),
			},
			LogicalExpr::Literal(LogicalLiteral::Null),
		)],
		otherwise: Some(l_a),
	})))
}

/// `a & mask` for a mask that is a single bit: the bit, scaled back to the mask.
#[inline(never)]
fn lower_bit_and(args: &[BoundExpr], policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let [value, BoundExpr::Literal(BoundLiteral::Integer(mask))] = args else {
		return Err(PlanError::UnsupportedExpression(
			"`&` against anything but an integer constant".into(),
		));
	};
	if *mask <= 0 || mask & (mask - 1) != 0 {
		return Err(PlanError::UnsupportedExpression(
			"`&` with a mask that is not a single bit".into(),
		));
	}
	let value = lower_bound_expr(value, policy)?;
	let integer = |n: i64| LogicalExpr::Literal(LogicalLiteral::Integer(n));
	// The bit is `floor(value / mask) % 2`, scaled back to the mask. The remainder
	// takes the sign of the dividend, so a negative value (two's complement in
	// PostgreSQL) is brought to 0 or 1 by adding the divisor and taking it again.
	let remainder = LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("math::floor".to_string()),
			args: vec![LogicalExpr::Binary {
				left: Box::new(value.clone()),
				op: BinaryOperator::Divide,
				right: Box::new(integer(*mask)),
			}],
		}))),
		op: BinaryOperator::Remainder,
		right: Box::new(integer(2)),
	};
	let bit = LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Binary {
			left: Box::new(remainder),
			op: BinaryOperator::Add,
			right: Box::new(integer(2)),
		}),
		op: BinaryOperator::Remainder,
		right: Box::new(integer(2)),
	};
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(
			LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("type::is_number".to_string()),
				args: vec![value],
			})),
			LogicalExpr::Binary {
				left: Box::new(bit),
				op: BinaryOperator::Multiply,
				right: Box::new(integer(*mask)),
			},
		)],
		otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Null)),
	})))
}

/// An array subscript: the element at a one-based index, or NULL outside the array.
#[inline(never)]
fn lower_subscript(args: &[BoundExpr], policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let [array, index] = args else {
		return Err(PlanError::UnsupportedExpression("an array subscript".into()));
	};
	// Subscripts count from one, except in a vector column of the catalog, which
	// counts from zero; one outside the array is NULL.
	let first = i64::from(!matches!(
		array,
		BoundExpr::Column(BoundColumnRef {
			declared_type: crate::SqlType::Int2Vector | crate::SqlType::OidVector,
			..
		})
	));
	let index = lower_bound_expr(index, policy)?;
	let null = || LogicalExpr::Literal(LogicalLiteral::Null);
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(
			LogicalExpr::Binary {
				left: Box::new(index.clone()),
				op: BinaryOperator::MoreThanEqual,
				right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(first))),
			},
			LogicalExpr::Binary {
				left: Box::new(LogicalExpr::Index {
					base: Box::new(lower_bound_expr(array, policy)?),
					index: Box::new(LogicalExpr::Binary {
						left: Box::new(index),
						op: BinaryOperator::Subtract,
						right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(first))),
					}),
				}),
				op: BinaryOperator::NullCoalescing,
				right: Box::new(null()),
			},
		)],
		otherwise: Some(null()),
	})))
}

/// A quantified comparison against an array.
#[inline(never)]
fn lower_quantified_array(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let [
		value,
		array,
		BoundExpr::Literal(BoundLiteral::Boolean(equal)),
		BoundExpr::Literal(BoundLiteral::Boolean(all)),
	] = args
	else {
		return Err(PlanError::UnsupportedExpression(
			"a quantified comparison against an array".into(),
		));
	};
	Ok(sql_quantified(
		lower_bound_expr(value, policy)?,
		lower_bound_expr(array, policy)?,
		*equal,
		*all,
	))
}

/// `unix_timestamp([ts])`: the seconds since the epoch of `ts`, or of now.
#[inline(never)]
fn lower_unix_seconds(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if args.is_empty() {
		let now_call = LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("time::now".to_string()),
			args: vec![],
		}));
		Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("time::unix".to_string()),
			args: vec![now_call],
		})))
	} else {
		let arg = lower_bound_expr(&args[0], policy)?;
		Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("time::unix".to_string()),
			args: vec![arg],
		})))
	}
}

/// MySQL `regexp(s, pattern[, match_type])` and `regexp_like`.
#[inline(never)]
fn lower_regexp_call(
	name: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	// MySQL matches without regard to case unless a third argument says `c`.
	let case_insensitive = match args.get(2) {
		None => true,
		// A NULL argument makes the whole match NULL.
		Some(BoundExpr::Literal(BoundLiteral::Null)) => {
			return Ok(LogicalExpr::Literal(LogicalLiteral::Null));
		}
		Some(BoundExpr::Literal(BoundLiteral::String(flags))) => {
			let mut ignore_case = true;
			for flag in flags.chars() {
				match flag {
					'c' => ignore_case = false,
					'i' => ignore_case = true,
					_ => {
						return Err(PlanError::UnsupportedExpression(format!(
							"match type '{flag}' of {name}"
						)));
					}
				}
			}
			ignore_case
		}
		Some(_) => {
			return Err(PlanError::UnsupportedExpression(format!(
				"a match type of {name} that is not a string literal"
			)));
		}
	};
	lower_regex_match(&args[0], &args[1], case_insensitive, false, policy)
}

/// PostgreSQL `current_schemas(include_implicit)`.
#[inline(never)]
fn lower_current_schemas(args: &[BoundExpr]) -> Result<LogicalExpr, PlanError> {
	let include_implicit = match args.first() {
		Some(BoundExpr::Literal(BoundLiteral::Boolean(b))) => *b,
		_ => true,
	};
	let schemas = if include_implicit {
		vec![
			LogicalExpr::Literal(LogicalLiteral::String(Strand::from("pg_catalog"))),
			LogicalExpr::Literal(LogicalLiteral::String(Strand::from("public"))),
		]
	} else {
		vec![LogicalExpr::Literal(LogicalLiteral::String(Strand::from("public")))]
	};
	Ok(LogicalExpr::Array(schemas))
}

/// PostgreSQL `to_regtype(name)`: the OID of the type a name spells, or NULL.
#[inline(never)]
fn lower_to_regtype(args: &[BoundExpr], policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	// The OID of the type a name spells, or NULL for a name that is none the
	// catalog lists; a name that is known only when the statement runs is looked
	// up then.
	let name = lower_bound_expr(&args[0], policy)?;
	let mut lookup = LogicalExpr::Literal(LogicalLiteral::Null);
	for (type_name, oid) in crate::catalog::system::REGTYPE_NAMES.iter().rev() {
		lookup = LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				LogicalExpr::Binary {
					left: Box::new(LogicalExpr::Current),
					op: BinaryOperator::Equal,
					right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
						*type_name,
					)))),
				},
				LogicalExpr::Literal(LogicalLiteral::Integer(i64::from(*oid))),
			)],
			otherwise: Some(lookup),
		}));
	}
	Ok(LogicalExpr::Optional {
		base: Box::new(name),
		then: Box::new(lookup),
	})
}

/// PostgreSQL `pg_encoding_to_char(n)`: `UTF8` for 6, and the empty string for any other number.
#[inline(never)]
fn lower_pg_encoding_to_char(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	// The server encoding is UTF8, whose number is 6; an unknown number has no
	// name.
	let encoding = lower_bound_expr(&args[0], policy)?;
	let utf8 = LogicalExpr::Binary {
		left: Box::new(encoding),
		op: BinaryOperator::Equal,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(6))),
	};
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(utf8, LogicalExpr::Literal(LogicalLiteral::String(Strand::from("UTF8"))))],
		otherwise: Some(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("")))),
	})))
}

/// PostgreSQL `format_type(oid, typmod)`: the name of the type the OID names.
#[inline(never)]
fn lower_format_type(args: &[BoundExpr], policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	if let BoundExpr::Literal(BoundLiteral::Integer(oid)) = &args[0] {
		let name = PG_TYPES
			.iter()
			.find(|(type_oid, ..)| type_oid == oid)
			.map(|(_, _, name)| (*name).to_owned())
			.or_else(|| crate::reported_type::pg_format_type(*oid, -1))
			.unwrap_or_else(|| "text".to_owned());
		return Ok(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(name.as_str()))));
	}
	// A NULL or unknown oid matches no branch and yields NULL.
	let oid = lower_bound_expr(&args[0], policy)?;
	let known = PG_TYPES.iter().map(|(type_oid, _, name)| (*type_oid, *name));
	let others = other_builtin_type_names()
		.iter()
		.filter(|(type_oid, _)| PG_TYPES.iter().all(|(listed, ..)| listed != type_oid))
		.map(|(type_oid, name)| (*type_oid, name.as_str()));
	let entries: Vec<(i64, &str)> = known.chain(others).collect();
	Ok(crate::lower::functions::text_of_oid(oid, &entries))
}

/// PostgreSQL `quote_ident(s)`.
#[inline(never)]
fn lower_quote_ident_call(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	Ok(match &args[0] {
		BoundExpr::Literal(BoundLiteral::String(s)) => {
			LogicalExpr::Literal(LogicalLiteral::String(Strand::from(quote_ident_str(s).as_str())))
		}
		BoundExpr::Literal(BoundLiteral::Null) => LogicalExpr::Literal(LogicalLiteral::Null),
		arg @ BoundExpr::Literal(_)
		| arg @ BoundExpr::Column(_)
		| arg @ BoundExpr::Access {
			..
		}
		| arg @ BoundExpr::Param {
			..
		}
		| arg @ BoundExpr::Binary {
			..
		}
		| arg @ BoundExpr::Unary {
			..
		}
		| arg @ BoundExpr::FunctionCall {
			..
		}
		| arg @ BoundExpr::Case {
			..
		}
		| arg @ BoundExpr::Between {
			..
		}
		| arg @ BoundExpr::InList {
			..
		}
		| arg @ BoundExpr::IsNull {
			..
		}
		| arg @ BoundExpr::Cast {
			..
		}
		| arg @ BoundExpr::Collate {
			..
		}
		| arg @ BoundExpr::ScalarSubquery(_)
		| arg @ BoundExpr::Exists(_)
		| arg @ BoundExpr::InSubquery {
			..
		}
		| arg @ BoundExpr::ArraySubquery(_)
		| arg @ BoundExpr::WindowFunction {
			..
		}
		| arg @ BoundExpr::UserVar(_)
		| arg @ BoundExpr::SystemVar {
			..
		} => lower_quote_ident(lower_bound_expr(arg, policy)?),
	})
}

/// `json_build_object`, `jsonb_build_object` and `json_object`: an object of the key and value
/// pairs.
#[inline(never)]
fn lower_json_object_call(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let mut obj = Vec::new();
	for chunk in args.chunks(2) {
		let key = if let BoundExpr::Literal(BoundLiteral::String(s)) = &chunk[0] {
			s.clone()
		} else {
			let k_low = lower_bound_expr(&chunk[0], policy)?;
			format!("{k_low}")
		};
		let val = if chunk.len() > 1 {
			lower_bound_expr(&chunk[1], policy)?
		} else {
			LogicalExpr::Literal(LogicalLiteral::Null)
		};
		obj.push((key, val));
	}
	Ok(LogicalExpr::Object(obj))
}

/// `CASE`, searched or with an operand compared to each `WHEN`.
#[inline(never)]
fn lower_case(
	operand: &Option<Box<BoundExpr>>,
	branches: &[(BoundExpr, BoundExpr)],
	else_expr: &Option<Box<BoundExpr>>,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let mut lower_branches = Vec::new();
	for (cond, val) in branches {
		let condition = if let Some(base) = operand {
			let subject = lower_bound_expr(base, policy)?;
			let mut candidate = lower_bound_expr(cond, policy)?;
			if let Some(truth) = pg_bool_spelling(cond) {
				candidate = bool_if_boolean(&subject, truth, candidate);
			}
			LogicalExpr::Binary {
				left: Box::new(subject),
				op: BinaryOperator::Equal,
				right: Box::new(candidate),
			}
		} else {
			lower_bound_expr(cond, policy)?
		};
		let value = lower_bound_expr(val, policy)?;
		lower_branches.push((condition, value));
	}
	let otherwise = else_expr.as_ref().map(|e| lower_bound_expr(e, policy)).transpose()?;
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: lower_branches,
		otherwise,
	})))
}

/// `expr [NOT] BETWEEN low AND high`.
#[inline(never)]
fn lower_between(
	expr: &BoundExpr,
	low: &BoundExpr,
	high: &BoundExpr,
	negated: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let promoted = super::temporal::promoted_group(&[expr, low, high], policy.dialect);
	let is_uuid = policy.dialect == SqlDialect::Postgres && is_uuid_operand(expr, policy.dialect);
	let (value, low_bound, high_bound) = (
		lower_bound_expr(super::temporal::operand_at(&promoted, 0, expr), policy)?,
		lower_uuid_peer(super::temporal::operand_at(&promoted, 1, low), is_uuid, policy)?,
		lower_uuid_peer(super::temporal::operand_at(&promoted, 2, high), is_uuid, policy)?,
	);
	let reference = scalar_enum(expr).or_else(|| scalar_enum(low)).or_else(|| scalar_enum(high));
	let network = common_network([expr, low, high].into_iter());
	let collation = super::collation::resolve_collation([expr, low, high])?;
	Ok(match (reference, network, collation) {
		(Some(reference), _, _) => sql_between(
			rank(reference, value),
			rank(reference, low_bound),
			rank(reference, high_bound),
			negated,
		),
		(None, Some(network), _) => {
			refuse_non_network_peers(network, [expr, low, high], ">=")?;
			sql_between(
				network_key(network_operand(network, expr, value)?),
				network_key(network_operand(network, low, low_bound)?),
				network_key(network_operand(network, high, high_bound)?),
				negated,
			)
		}
		(None, None, Some(mode)) => sql_between(
			super::collation::wrap_key(mode, value),
			super::collation::wrap_key(mode, low_bound),
			super::collation::wrap_key(mode, high_bound),
			negated,
		),
		(None, None, None) => sql_between(value, low_bound, high_bound, negated),
	})
}

/// `expr [NOT] IN (list)`.
#[inline(never)]
fn lower_in_list(
	expr: &BoundExpr,
	list: &[BoundExpr],
	negated: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if let Some((col, table)) = id_column(expr)
		&& list.iter().any(is_key_or_link)
		&& let Some((records, true)) = id_member_records(table, col.key_read, list, policy, true)?
	{
		return Ok(sql_membership(lower_column_raw(col), LogicalExpr::Array(records), negated));
	}
	if let Some((col, table)) = link_column(expr) {
		return lower_link_membership(col, table, list, negated, policy);
	}
	let operands: Vec<&BoundExpr> = std::iter::once(expr).chain(list.iter()).collect();
	let promoted = super::temporal::promoted_group(&operands, policy.dialect);
	let operands =
		promoted.as_ref().map_or_else(|| operands.clone(), |promoted| promoted.iter().collect());
	let val = lower_bound_expr(operands[0], policy)?;
	let is_uuid = policy.dialect == SqlDialect::Postgres && is_uuid_operand(expr, policy.dialect);
	let items = operands[1..]
		.iter()
		.map(|item| {
			let lowered = lower_uuid_peer(item, is_uuid, policy)?;
			Ok(if policy.dialect == SqlDialect::MySql {
				mysql_bool_numeric_peer(operands[0], &val, item, lowered)
			} else {
				lowered
			})
		})
		.collect::<Result<Vec<_>, _>>()?;
	// The subject and the items take one network type when any of them is a network, as
	// PostgreSQL resolves an untyped subject from the items.
	if let Some(network) = common_network(std::iter::once(expr).chain(list)) {
		refuse_non_network_peers(network, std::iter::once(expr).chain(list), "=")?;
		return lower_network_membership(network, expr, val, list, items, negated);
	}
	if let Some(mode) = super::collation::resolve_collation(std::iter::once(expr).chain(list))? {
		let val = super::collation::wrap_key(mode, val);
		let items = items.into_iter().map(|item| super::collation::wrap_key(mode, item)).collect();
		return Ok(sql_membership(val, LogicalExpr::Array(items), negated));
	}
	Ok(sql_membership(val, LogicalExpr::Array(items), negated))
}

/// `CAST(expr AS target_type)`, in the dialect's reading of the type.
#[inline(never)]
fn lower_cast(
	expr: &BoundExpr,
	target_type: &str,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if policy.dialect == SqlDialect::Postgres {
		// An interval cast with a field qualifier or a precision is the cast to `interval`,
		// truncated and rounded to the declared type.
		if let Some(declared) = super::functions::interval_typmod(target_type) {
			let coerced_expr = if let BoundExpr::Literal(BoundLiteral::String(raw)) = expr
				&& let Some(unit) = single_interval_unit(target_type)
				&& is_bare_number(raw)
			{
				Box::new(BoundExpr::Literal(BoundLiteral::String(format!("{} {unit}", raw.trim()))))
			} else {
				Box::new(expr.clone())
			};
			let plain = BoundExpr::Cast {
				expr: coerced_expr,
				target_type: "interval".to_owned(),
			};
			let lowered = lower_bound_expr(&plain, policy)?;
			return Ok(super::functions::adjust_interval(lowered, &declared));
		}
		if target_type.eq_ignore_ascii_case("uuid")
			&& let BoundExpr::Literal(BoundLiteral::String(text)) = expr
		{
			return parse_uuid_literal(text);
		}
		if target_type.eq_ignore_ascii_case("bytea")
			&& let BoundExpr::Literal(BoundLiteral::String(text)) = expr
		{
			return parse_bytea_literal(text);
		}
		if let BoundExpr::Literal(BoundLiteral::String(text)) = expr
			&& let Some(lowered) = super::family_cast::lower_text_cast(text, target_type)
		{
			return lowered;
		}
		if let Some(lowered) = super::family_cast::lower_cast_to_text(expr, target_type) {
			return lowered;
		}
	}
	let lowered = lower_bound_expr(expr, policy)?;
	// The text form of an array of enum labels is read when the expression is lowered.
	let lowered = if let BoundExpr::Literal(BoundLiteral::String(text)) = expr
		&& target_type.starts_with("enum:")
		&& target_type.ends_with("[]")
	{
		let items = parse_text_array_literal(text).ok_or_else(|| {
			PlanError::InvalidTextRepresentation(format!("malformed array literal: \"{text}\""))
		})?;
		LogicalExpr::Array(
			items
				.into_iter()
				.map(|item| match item {
					Some(label) => {
						LogicalExpr::Literal(LogicalLiteral::String(Strand::from(label.as_str())))
					}
					None => LogicalExpr::Literal(LogicalLiteral::Null),
				})
				.collect(),
		)
	} else {
		lowered
	};
	let clean_type = target_type.to_lowercase();
	if clean_type == "regtype" {
		return Ok(lower_regtype(lowered));
	}
	if clean_type == "regtype[]"
		&& let BoundExpr::Literal(BoundLiteral::String(text)) = expr
	{
		return lower_regtype_array_literal(text);
	}
	if let Some(array) = lower_multidim_array_cast(expr, target_type)? {
		return Ok(array);
	}
	let base_type = clean_type.split('(').next().unwrap_or(&clean_type).trim();
	if base_type == "vector" {
		let dimensions = clean_type
			.split_once('(')
			.and_then(|(_, rest)| rest.strip_suffix(')'))
			.and_then(|count| count.trim().parse::<usize>().ok());
		return super::vector_expr::lower_cast(lowered, dimensions);
	}
	// A value read at run time is cast to a type with a family of its own as a write to a
	// column of the type reads it: its text is parsed and the value canonicalised.
	if policy.dialect == SqlDialect::Postgres && super::family_cast::is_family_target(&clean_type) {
		return Ok(call(
			"sql::fit",
			vec![lowered, string_literal(&clean_type), string_literal("postgresql")],
		));
	}
	let kind = cast_kind(target_type, policy.dialect);
	if matches!(kind, Kind::Any) {
		return Ok(lowered);
	}
	// A cast to text writes the value as PostgreSQL writes it, by its declared type when
	// the operand has one: a date as `2026-10-27`, a numeric with its scale, a range in
	// brackets, an `inet` with its prefix.
	if policy.dialect == SqlDialect::Postgres
		&& matches!(kind, Kind::String)
		&& !is_text_operand(expr, policy.dialect)
	{
		return Ok(call(
			"sql::text",
			vec![lowered, string_literal(&declared_text(expr).unwrap_or_default())],
		));
	}
	if matches!(lowered, LogicalExpr::Literal(LogicalLiteral::Null | LogicalLiteral::None)) {
		return Ok(LogicalExpr::Literal(LogicalLiteral::Null));
	}
	// An operand that is already a date, time, timestamp or interval needs no reading of
	// its text.
	let operand_type = crate::lower::temporal::static_type(expr, policy.dialect);
	// In PostgreSQL, casts between `timestamptz` and local temporal types (`timestamp`,
	// `date`, `time`) convert using the session `TimeZone` GUC.
	let lowered = if policy.dialect == SqlDialect::Postgres {
		if (operand_type == SqlType::TimestampTz && matches!(kind, Kind::Timestamp))
			|| (matches!(operand_type, SqlType::Timestamp | SqlType::Date)
				&& matches!(kind, Kind::Datetime))
		{
			return Ok(call("sql::at_time_zone", vec![lowered, pg_session_timezone()]));
		} else if operand_type == SqlType::TimestampTz && matches!(kind, Kind::Date | Kind::Time) {
			call("sql::at_time_zone", vec![lowered, pg_session_timezone()])
		} else {
			lowered
		}
	} else {
		lowered
	};
	let operand_is_temporal = operand_type.is_temporal();
	let lowered = if matches!(kind, Kind::Datetime)
		|| (matches!(kind, Kind::Date | Kind::Timestamp) && !operand_is_temporal)
	{
		crate::lower::functions::datetime_cast_operand(lowered)
	} else {
		lowered
	};
	let lowered = crate::lower::functions::timetz_cast_operand(&clean_type, lowered);
	let lowered = if matches!(kind, Kind::Time) {
		crate::lower::functions::time_of_timestamp_text(lowered)
	} else {
		lowered
	};
	let lowered = if policy.dialect == SqlDialect::MySql
		&& matches!(kind, Kind::Interval)
		&& !matches!(lowered, LogicalExpr::Literal(_))
	{
		mysql_time_operand(lowered)
	} else {
		lowered
	};
	// A cast to `numeric(p,s)` rounds to the scale and refuses more integer digits than
	// the precision leaves, as a write to a column of the type does.
	if let Some(scaled) = scaled_numeric(&clean_type, policy.dialect) {
		let cast = if matches!(lowered, LogicalExpr::Literal(_)) {
			LogicalExpr::Prefix {
				op: PrefixOperator::Cast(kind),
				expr: Box::new(lowered),
			}
		} else {
			LogicalExpr::Optional {
				base: Box::new(lowered),
				then: Box::new(LogicalExpr::Prefix {
					op: PrefixOperator::Cast(kind),
					expr: Box::new(LogicalExpr::Current),
				}),
			}
		};
		let dialect = match policy.dialect {
			SqlDialect::Postgres => "postgresql",
			SqlDialect::MySql => "mysql",
		};
		return Ok(call("sql::fit", vec![cast, string_literal(&scaled), string_literal(dialect)]));
	}
	if matches!(lowered, LogicalExpr::Literal(_)) {
		return Ok(LogicalExpr::Prefix {
			op: PrefixOperator::Cast(kind),
			expr: Box::new(lowered),
		});
	}
	// A cast of NULL or NONE is NULL. The operand is evaluated once and the cast applies to
	// it as `Current`, so chained casts grow linearly; `??` maps the NONE that `Optional`
	// passes through to NULL.
	Ok(LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Optional {
			base: Box::new(lowered),
			then: Box::new(LogicalExpr::Prefix {
				op: PrefixOperator::Cast(kind),
				expr: Box::new(LogicalExpr::Current),
			}),
		}),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
	})
}

/// A scalar subquery: its row, NONE for none, and an error for more than one.
#[inline(never)]
fn lower_scalar_subquery(
	subquery: &crate::ir::BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	// Two rows are enough to tell more than one from one, so a subquery with no LIMIT of
	// its own yields no more than two, and is copied only to carry that LIMIT. A LIMIT of
	// its own is kept as bound and the check applies to the rows it leaves: `LIMIT 1`
	// never fails and `LIMIT 5` over several rows does.
	let mut sub = std::borrow::Cow::Borrowed(subquery);
	if sub.limit.is_none() {
		sub.to_mut().limit = Some(BoundExpr::Literal(BoundLiteral::Integer(2)));
	}
	let rows = LogicalExpr::Subquery(Box::new(lower_bound_subquery(&sub, policy)?));
	Ok(one_row_or_error(rows, policy))
}

/// `EXISTS (subquery)`: whether the subquery answers a row.
#[inline(never)]
fn lower_exists(
	subquery: &crate::ir::BoundSelect,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let mut sub = subquery.clone();
	if sub.limit.is_none() {
		sub.limit = Some(BoundExpr::Literal(BoundLiteral::Integer(1)));
	}
	let sub_op = lower_bound_subquery(&sub, policy)?;
	let len_call = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("array::len".to_string()),
		args: vec![LogicalExpr::Subquery(Box::new(sub_op))],
	}));
	Ok(LogicalExpr::Binary {
		left: Box::new(len_call),
		op: BinaryOperator::MoreThan,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
	})
}

/// `expr [NOT] IN (subquery)`.
#[inline(never)]
fn lower_in_subquery(
	expr: &BoundExpr,
	subquery: &crate::ir::BoundSelect,
	negated: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	// The values of a subquery are keys, so a link column is compared by its key.
	let val = match link_column(expr) {
		Some((col, _)) => key_of(lower_column_raw(col), true),
		None => lower_bound_expr(expr, policy)?,
	};
	let sub_op = lower_bound_subquery(subquery, policy)?;
	Ok(sql_membership(val, LogicalExpr::Subquery(Box::new(sub_op)), negated))
}

/// The error a subquery used as a value raises when it answers more than one row.
pub(crate) fn more_than_one_row_message(dialect: SqlDialect) -> &'static str {
	match dialect {
		SqlDialect::Postgres => "more than one row returned by a subquery used as an expression",
		SqlDialect::MySql => "Subquery returns more than 1 row",
	}
}

/// The value of a subquery used as a value, from `rows`, the array of its rows: the row when there
/// is one, NONE when there is none, and an error carrying the dialect's message when there is more
/// than one. `rows` is evaluated once, as the value the check reads.
fn one_row_or_error(rows: LogicalExpr, policy: &DialectPolicy) -> LogicalExpr {
	let more_than_one = LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::len".to_string()),
			args: vec![LogicalExpr::Current],
		}))),
		op: BinaryOperator::MoreThan,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(1))),
	};
	let message = more_than_one_row_message(policy.dialect);
	LogicalExpr::Optional {
		base: Box::new(rows),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				more_than_one,
				LogicalExpr::Throw(Box::new(LogicalExpr::Literal(LogicalLiteral::String(
					Strand::from(message),
				)))),
			)],
			otherwise: Some(LogicalExpr::First(Box::new(LogicalExpr::Current))),
		}))),
	}
}

/// Whether `col`, the argument of a `count`, is a row every row of the select holds: the `*` of
/// `count(*)`, or the whole row of the `FROM` relation, which no join leaves absent. A joined
/// relation's row (`r.*`) is absent where an outer join matched none, and is counted as a value.
pub(crate) fn counts_every_row(col: &BoundColumnRef) -> bool {
	col.column == "*" && col.relation_index == 0 && col.correlation_depth == 0
}

/// Lower a column reference to the stored field it names, with no key extraction.
///
/// A column of the query directly above is read from `$parent`, the row of that query. A column of
/// a query further up is read from the parameter the query below it binds to its value
/// ([`BoundColumnRef::carried_as`]), as `$parent` names no row beyond the one above.
pub(crate) fn lower_column_raw(col: &BoundColumnRef) -> LogicalExpr {
	let stored_col = if col.id_table.is_some() && !col.aggregate_output {
		"id"
	} else if col.detached_id && !col.aggregate_output {
		crate::catalog::DETACHED_ID_FIELD
	} else {
		col.column.as_str()
	};
	if let Some(carried) = &col.carried_as {
		LogicalExpr::Param(Param::from(carried.clone()))
	} else if col.correlation_depth > 0 && col.relation_index > 0 {
		lower_parent_column(col)
	} else if col.correlation_depth > 0 {
		LogicalExpr::Access {
			base: Box::new(LogicalExpr::Param(Param::from("parent".to_string()))),
			field: Strand::from(stored_col),
		}
	} else if col.column == "*" && col.relation_index > 0 {
		// A joined relation's whole row, which an outer join leaves absent where it matched none.
		RelationAlias::new(col.relation_index - 1).field()
	} else if col.column == "*" {
		LogicalExpr::Field(Strand::from("*"))
	} else {
		// The value of the first relation that holds one: the relations of `also_in` are read
		// only when the schema left it open which relation owns the column.
		col.also_in.iter().fold(relation_field(col.relation_index, stored_col), |read, relation| {
			LogicalExpr::Binary {
				left: Box::new(read),
				op: BinaryOperator::NullCoalescing,
				right: Box::new(relation_field(*relation, stored_col)),
			}
		})
	}
}

/// Lower a read of `col`, a column of the query directly above, from the row of that query
/// (`$parent`): the stored field of a base table, and for a joined relation the field under the
/// relation's alias, as the row of a join holds it.
pub(crate) fn lower_parent_column(col: &BoundColumnRef) -> LogicalExpr {
	if col.relation_index == 0 {
		return lower_column_raw(col);
	}
	let joined = LogicalExpr::Access {
		base: Box::new(LogicalExpr::Param(Param::from("parent".to_string()))),
		field: RelationAlias::new(col.relation_index - 1).name().clone(),
	};
	if col.column == "*" {
		joined
	} else {
		let stored_col = if col.id_table.is_some() && !col.aggregate_output {
			"id"
		} else if col.detached_id && !col.aggregate_output {
			crate::catalog::DETACHED_ID_FIELD
		} else {
			col.column.as_str()
		};
		LogicalExpr::Access {
			base: Box::new(joined),
			field: Strand::from(stored_col),
		}
	}
}

/// The field `column` of the relation at `relation` of a FROM clause: a base table's fields are on
/// the row itself, a joined table's under its alias.
fn relation_field(relation: usize, column: &str) -> LogicalExpr {
	if relation == 0 {
		LogicalExpr::Field(Strand::from(column))
	} else {
		RelationAlias::new(relation - 1).access(Strand::from(column))
	}
}

/// The records of `table` that the members of an `IN` list of the `id` of `table` name, and whether
/// some member is a column or an expression, not a literal or a parameter. `None` when a member is
/// neither: a literal that is no key, or an expression that holds a subquery.
fn id_member_records(
	table: &str,
	ty: crate::ir::KeyRead,
	list: &[BoundExpr],
	policy: &DialectPolicy,
	preserve_value: bool,
) -> Result<Option<(Vec<LogicalExpr>, bool)>, PlanError> {
	let mut records = Vec::with_capacity(list.len());
	let mut has_value = false;
	for member in list {
		if let Some(key) = key_operand(member) {
			records.push(
				if preserve_value && matches!(key, crate::lower::id_key::KeyOperand::Param(_)) {
					record_or_value(table, key_read_as(ty, lower_stored(member, policy)?))
				} else {
					record_of_operand_typed(table, &key, ty)
				},
			);
		} else if is_key_or_link(member) {
			has_value = true;
			let value = key_read_as(ty, lower_stored(member, policy)?);
			records.push(if preserve_value {
				record_or_value(table, value)
			} else {
				record_of(table, value)
			});
		} else {
			return Ok(None);
		}
	}
	Ok(Some((records, has_value)))
}

/// Whether `col` is the `id` of the table the statement reads (or of the leftmost table of its
/// joins), whose record is never absent: the only `id` a lookup can read by.
fn names_scanned_record(col: &BoundColumnRef) -> bool {
	col.relation_index == 0 && col.correlation_depth == 0
}

/// Maximum number of non-literal members in an `id IN (...)` or `link IN (...)` list for which
/// each member is expanded inline with `record_of(...)`. Larger parameterised lists cannot use
/// literal record-id list lookups anyway, and inline expansion multiplies AST size by ~135x per
/// element; past this threshold, membership compares `record::id(col)` against the raw list.
const MAX_INLINE_RECORD_IN_MEMBERS: usize = 64;

fn exceeds_inline_record_in_limit(list: &[BoundExpr]) -> bool {
	let dynamic = list.iter().filter(|member| !matches!(member, BoundExpr::Literal(_))).count();
	dynamic > MAX_INLINE_RECORD_IN_MEMBERS && !list.iter().any(is_key_or_link)
}

/// The lookup form of `expr`, a top-level conjunct of a `WHERE` predicate that compares the `id`
/// of a base table, or a link column, with keys: `id = <key>` or `id IN (<keys>)`, where a key is
/// an integer or string literal, a parameter, or a column or expression that holds the key or a
/// record link.
///
/// The form compares the stored record id with the records the keys name, plainly, with no SQL
/// null handling: it is false where SQL says NULL (a NULL, absent or empty key names no record),
/// which a predicate judged for truth alone filters the same way. It is formed only for the `id`
/// or the link column of the table read, never for those of a joined table, which an outer join may
/// leave absent. A comparison anywhere else is lowered with its null handling.
pub(crate) fn lower_lookup_predicate(
	expr: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	if let BoundExpr::Binary {
		left,
		op: BoundBinaryOp::Equal,
		right,
	} = expr
	{
		if same_table_pair(left, right).is_some() {
			return Ok(None);
		}
		let (col, table, other) = match (id_column(left), id_column(right)) {
			(Some((col, table)), None) => (col, table, right.as_ref()),
			(None, Some((col, table))) => (col, table, left.as_ref()),
			(Some(_), Some(_)) => return Ok(None),
			(None, None) => return lower_link_lookup(left, right, policy),
		};
		if !names_scanned_record(col) {
			return Ok(None);
		}
		if let Some(key) = key_operand(other) {
			Ok(Some(equal(
				lower_column_raw(col),
				record_of_operand_typed(table, &key, col.key_read),
			)))
		} else if is_key_or_link(other) {
			let record = record_of(table, key_read_as(col.key_read, lower_stored(other, policy)?));
			Ok(Some(equal(lower_column_raw(col), record)))
		} else {
			Ok(None)
		}
	} else if let BoundExpr::InList {
		expr,
		list,
		negated: false,
	} = expr
	{
		if let Some((col, table)) = link_column(expr) {
			if !names_scanned_record(col) || exceeds_inline_record_in_limit(list) {
				return Ok(None);
			}
			let mut records = Vec::with_capacity(list.len());
			for member in list {
				let LinkOperand::Record(record) =
					link_operand(table, col.key_read, member, policy)?
				else {
					return Ok(None);
				};
				records.push(record);
			}
			let dynamic = records.iter().any(|record| !matches!(record, LogicalExpr::RecordId(_)));
			return Ok(one_or_inside(col, records).map(|predicate| {
				if dynamic {
					predicate.and(is_not_null_expr(lower_column_raw(col)))
				} else {
					predicate
				}
			}));
		}
		let Some((col, table)) = id_column(expr) else {
			return Ok(None);
		};
		if !names_scanned_record(col) || exceeds_inline_record_in_limit(list) {
			return Ok(None);
		}
		let Some((records, _)) = id_member_records(table, col.key_read, list, policy, false)?
		else {
			return Ok(None);
		};
		Ok(one_or_inside(col, records))
	} else {
		Ok(None)
	}
}

/// The lookup of a link column compared for equality with a value that is not an `id` column.
fn lower_link_lookup(
	left: &BoundExpr,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	let (col, table, other) = match (link_column(left), link_column(right)) {
		(Some((col, table)), None) => (col, table, right),
		(None, Some((col, table))) => (col, table, left),
		_ => return Ok(None),
	};
	if !names_scanned_record(col) {
		return Ok(None);
	}
	Ok(match link_operand(table, col.key_read, other, policy)? {
		LinkOperand::Record(record) => {
			let dynamic = !matches!(record, LogicalExpr::RecordId(_));
			let predicate = equal(lower_column_raw(col), record);
			Some(if dynamic {
				predicate.and(is_not_null_expr(lower_column_raw(col)))
			} else {
				predicate
			})
		}
		LinkOperand::Subquery(_) | LinkOperand::Plain(_) => None,
	})
}

/// The equality of `col` with the only record of `records`, or its membership of them.
fn one_or_inside(col: &BoundColumnRef, mut records: Vec<LogicalExpr>) -> Option<LogicalExpr> {
	match records.len() {
		0 => None,
		1 => records.pop().map(|record| equal(lower_column_raw(col), record)),
		_ => Some(LogicalExpr::Binary {
			left: Box::new(lower_column_raw(col)),
			op: BinaryOperator::Inside,
			right: Box::new(LogicalExpr::Array(records)),
		}),
	}
}

/// Membership of the link column `col` to `table` in an IN or NOT IN list: each member is the
/// record it names, so the comparison is made on the
/// stored links. A list with a member that holds a subquery cannot be converted, and compares the
/// key of the column with its members as they are.
fn lower_link_membership(
	col: &BoundColumnRef,
	table: &str,
	list: &[BoundExpr],
	negated: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if exceeds_inline_record_in_limit(list) {
		let members = list
			.iter()
			.map(|member| lower_bound_expr(member, policy))
			.collect::<Result<Vec<_>, _>>()?;
		return Ok(sql_membership(
			key_of(lower_column_raw(col), true),
			LogicalExpr::Array(members),
			negated,
		));
	}
	let mut records = Vec::with_capacity(list.len());
	for member in list {
		match link_comparison_operand(table, col.key_read, member, policy)? {
			LinkOperand::Record(record) | LinkOperand::Plain(record) => records.push(record),
			LinkOperand::Subquery(_) => {
				let members = list
					.iter()
					.map(|member| lower_bound_expr(member, policy))
					.collect::<Result<Vec<_>, _>>()?;
				return Ok(sql_membership(
					key_of(lower_column_raw(col), true),
					LogicalExpr::Array(members),
					negated,
				));
			}
		}
	}
	Ok(sql_membership(lower_column_raw(col), LogicalExpr::Array(records), negated))
}

/// Lower the operands of a comparison of two values for equality or distinctness.
///
/// Two `id` columns of the same base table are compared as the stored record ids, which is the same
/// comparison as of their keys. The `id` of a base table and a column or an expression are
/// compared as the stored record id and the record of the table the value names, which is the
/// record the key names when the value holds a key and the record the link names when it holds one.
///
/// A link column is compared as stored with the `id` of its target table and with a link column to
/// the same table. Compared with anything else it is compared with the record of its target table
/// the other operand names, and with the key of the link when the other operand holds a subquery.
fn lower_operands(
	left: &BoundExpr,
	op: BoundBinaryOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<(LogicalExpr, LogicalExpr), PlanError> {
	if matches!(
		op,
		BoundBinaryOp::Equal
			| BoundBinaryOp::NotEqual
			| BoundBinaryOp::NullSafeEqual
			| BoundBinaryOp::DistinctFrom
	) {
		if let Some((l, r)) = same_table_pair(left, right) {
			return Ok((lower_column_raw(l), lower_column_raw(r)));
		}
		match (id_column(left), id_column(right)) {
			(Some((l, l_table)), Some((r, r_table)))
				if l_table == r_table
					&& matches!(op, BoundBinaryOp::Equal | BoundBinaryOp::NotEqual) =>
			{
				return Ok((lower_column_raw(l), lower_column_raw(r)));
			}
			(Some((col, table)), None) if is_key_or_link(right) => {
				let record =
					record_or_value(table, key_read_as(col.key_read, lower_stored(right, policy)?));
				return Ok((lower_column_raw(col), record));
			}
			(None, Some((col, table))) if is_key_or_link(left) => {
				let record =
					record_or_value(table, key_read_as(col.key_read, lower_stored(left, policy)?));
				return Ok((record, lower_column_raw(col)));
			}
			(None, None) => {
				if let Some((col, table)) = link_column(left) {
					return link_comparison(col, table, right, policy);
				}
				if let Some((col, table)) = link_column(right) {
					let (column, operand) = link_comparison(col, table, left, policy)?;
					return Ok((operand, column));
				}
			}
			_ => {}
		}
	}
	let (mut l, mut r) = (lower_bound_expr(left, policy)?, lower_bound_expr(right, policy)?);
	// A set of labels equals the text of its members, in any order.
	if matches!(
		op,
		BoundBinaryOp::Equal
			| BoundBinaryOp::NotEqual
			| BoundBinaryOp::NullSafeEqual
			| BoundBinaryOp::DistinctFrom
	) {
		if is_label_set(left)
			&& let BoundExpr::Literal(BoundLiteral::String(text)) = right
		{
			r = label_set_literal(text);
		} else if is_label_set(right)
			&& let BoundExpr::Literal(BoundLiteral::String(text)) = left
		{
			l = label_set_literal(text);
		}
	}
	if matches!(op, BoundBinaryOp::Equal | BoundBinaryOp::NotEqual) {
		if let Some(truth) = pg_bool_spelling(right) {
			r = bool_if_boolean(&l, truth, r);
		} else if let Some(truth) = pg_bool_spelling(left) {
			l = bool_if_boolean(&r, truth, l);
		}
	}
	if policy.dialect == SqlDialect::MySql
		&& matches!(
			op,
			BoundBinaryOp::Equal
				| BoundBinaryOp::NotEqual
				| BoundBinaryOp::NullSafeEqual
				| BoundBinaryOp::LessThan
				| BoundBinaryOp::LessThanEqual
				| BoundBinaryOp::GreaterThan
				| BoundBinaryOp::GreaterThanEqual
		) {
		let r_coerced = mysql_bool_numeric_peer(left, &l, right, r);
		l = mysql_bool_numeric_peer(right, &r_coerced, left, l);
		r = r_coerced;
	}
	// A string literal compared with a PostgreSQL `uuid` column or expression is read as a UUID
	// literal so equality and ordering match stored `Kind::Uuid` values and can seek B-tree
	// indexes directly.
	if policy.dialect == SqlDialect::Postgres
		&& matches!(
			op,
			BoundBinaryOp::Equal
				| BoundBinaryOp::NotEqual
				| BoundBinaryOp::NullSafeEqual
				| BoundBinaryOp::DistinctFrom
				| BoundBinaryOp::LessThan
				| BoundBinaryOp::LessThanEqual
				| BoundBinaryOp::GreaterThan
				| BoundBinaryOp::GreaterThanEqual
		) {
		if is_uuid_operand(left, policy.dialect)
			&& let BoundExpr::Literal(BoundLiteral::String(text)) = right
		{
			r = parse_uuid_literal(text)?;
		} else if is_uuid_operand(right, policy.dialect)
			&& let BoundExpr::Literal(BoundLiteral::String(text)) = left
		{
			l = parse_uuid_literal(text)?;
		}
	}
	// A string literal compared with a PostgreSQL `json` / `jsonb` column or JSON extraction
	// (`->`, `#>`) is decoded as JSON so equality compares structured values rather than raw text.
	if policy.dialect == SqlDialect::Postgres
		&& matches!(
			op,
			BoundBinaryOp::Equal
				| BoundBinaryOp::NotEqual
				| BoundBinaryOp::NullSafeEqual
				| BoundBinaryOp::DistinctFrom
		) {
		if is_pg_json_operand(left) && matches!(right, BoundExpr::Literal(BoundLiteral::String(_)))
		{
			r = LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("encoding::json::decode".to_string()),
				args: vec![r],
			}));
		} else if is_pg_json_operand(right)
			&& matches!(left, BoundExpr::Literal(BoundLiteral::String(_)))
		{
			l = LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("encoding::json::decode".to_string()),
				args: vec![l],
			}));
		}
	}
	if matches!(
		op,
		BoundBinaryOp::LessThan
			| BoundBinaryOp::LessThanEqual
			| BoundBinaryOp::GreaterThan
			| BoundBinaryOp::GreaterThanEqual
	) && let Some(reference) = scalar_enum(left).or_else(|| scalar_enum(right))
	{
		return Ok((rank(reference, l), rank(reference, r)));
	}
	if is_network(left) || is_network(right) {
		let ordering = matches!(
			op,
			BoundBinaryOp::LessThan
				| BoundBinaryOp::LessThanEqual
				| BoundBinaryOp::GreaterThan
				| BoundBinaryOp::GreaterThanEqual
		);
		let equality = matches!(
			op,
			BoundBinaryOp::Equal
				| BoundBinaryOp::NotEqual
				| BoundBinaryOp::NullSafeEqual
				| BoundBinaryOp::DistinctFrom
		);
		// Two network values compare by the network each holds, so an `inet` and a `cidr`
		// spelling the same network are equal although their stored texts differ.
		if (ordering || equality) && is_network(left) && is_network(right) {
			return Ok((network_key(l), network_key(r)));
		}
		// A network has no comparison with an operand of another declared type, such as a column
		// declared `text` or a number.
		if ordering || equality {
			let (network, other) = if is_network(left) {
				(left, right)
			} else {
				(right, left)
			};
			if !is_network(other)
				&& let Some(other_type) = declared_non_network_type(other)
			{
				let network_type =
					crate::lower::network_rank::network_type_name(network).unwrap_or("inet");
				return Err(PlanError::UndefinedOperator(format!(
					"operator does not exist: {network_type} {} {other_type}",
					comparison_symbol(op)
				)));
			}
		}
		// A literal or a parameter opposite a network is read as a value of that network's type,
		// so text the type refuses, such as a `cidr` with host bits set, is refused. A stored
		// network is its canonical text, so an equality compares that text.
		if ordering || equality {
			if let Some(text) = canonical_network_literal(left, right) {
				r = text?;
			} else if let Some(text) = canonical_network_literal(right, left) {
				l = text?;
			} else if let Some(text) = canonical_network_param(left, right, &r) {
				r = text;
			} else if let Some(text) = canonical_network_param(right, left, &l) {
				l = text;
			}
		}
		if ordering {
			return Ok((network_key(l), network_key(r)));
		}
	}
	if matches!(
		op,
		BoundBinaryOp::Equal
			| BoundBinaryOp::NotEqual
			| BoundBinaryOp::NullSafeEqual
			| BoundBinaryOp::DistinctFrom
			| BoundBinaryOp::LessThan
			| BoundBinaryOp::LessThanEqual
			| BoundBinaryOp::GreaterThan
			| BoundBinaryOp::GreaterThanEqual
	) && let Some(mode) = super::collation::resolve_collation([left, right])?
	{
		return Ok((super::collation::wrap_key(mode, l), super::collation::wrap_key(mode, r)));
	}
	Ok((l, r))
}

/// Whether `expr` yields a PostgreSQL `json` or `jsonb` value whose comparison against an untyped
/// string literal decodes that literal as JSON.
fn is_pg_json_operand(expr: &BoundExpr) -> bool {
	if let BoundExpr::Column(col) = expr {
		col.declared_type == crate::SqlType::Json
	} else if let BoundExpr::Binary {
		op: BoundBinaryOp::JsonExtract | BoundBinaryOp::JsonPathExtract,
		..
	} = expr
	{
		true
	} else if let BoundExpr::Cast {
		target_type,
		..
	} = expr
	{
		target_type.eq_ignore_ascii_case("json") || target_type.eq_ignore_ascii_case("jsonb")
	} else {
		false
	}
}

/// The name of the type `expr` is declared as when it is declared as something other than a
/// network: a number, boolean or numeric literal, a cast to a type that is not a network, or a
/// column with a PostgreSQL `SQL TYPE` naming a built-in type that is not a network. `None` for an
/// expression of no declared type, such as a string literal, a parameter or a schemaless field.
fn declared_non_network_type(expr: &BoundExpr) -> Option<String> {
	let named = |ty: SqlType| {
		(!matches!(ty, SqlType::Inet | SqlType::Cidr | SqlType::Unknown))
			.then(|| ty.name())
			.flatten()
	};
	if let BoundExpr::Literal(literal) = expr {
		return match literal {
			BoundLiteral::Integer(_) | BoundLiteral::Unsigned(_) => Some("integer".to_owned()),
			BoundLiteral::Float(_) => Some("double precision".to_owned()),
			BoundLiteral::Numeric(_) => Some("numeric".to_owned()),
			BoundLiteral::Boolean(_) => Some("boolean".to_owned()),
			BoundLiteral::String(_) | BoundLiteral::Null => None,
		};
	}
	if let BoundExpr::Cast {
		target_type,
		..
	} = expr
	{
		return named(SqlType::from_name(target_type));
	}
	if let BoundExpr::Column(col) = expr
		&& let Some(declared) = col.declared_sql.as_deref()
		&& declared.dialect()
			== surrealdb_expr::expr::statements::define::SqlTypeDialect::PostgreSql
	{
		return named(SqlType::from_name(declared.base()));
	}
	None
}

/// Refuses a predicate over `network` one of whose `peers` is declared as a type that is not a
/// network, as PostgreSQL finds no operator between them.
fn refuse_non_network_peers<'e>(
	network: &BoundExpr,
	peers: impl IntoIterator<Item = &'e BoundExpr>,
	symbol: &str,
) -> Result<(), PlanError> {
	let network_type = crate::lower::network_rank::network_type_name(network).unwrap_or("inet");
	for peer in peers {
		if !is_network(peer)
			&& let Some(other_type) = declared_non_network_type(peer)
		{
			return Err(PlanError::UndefinedOperator(format!(
				"operator does not exist: {network_type} {symbol} {other_type}"
			)));
		}
	}
	Ok(())
}

/// The SQL spelling of a comparison operator, for an error message.
fn comparison_symbol(op: BoundBinaryOp) -> &'static str {
	if op == BoundBinaryOp::Equal || op == BoundBinaryOp::NullSafeEqual {
		"="
	} else if op == BoundBinaryOp::NotEqual || op == BoundBinaryOp::DistinctFrom {
		"<>"
	} else if op == BoundBinaryOp::LessThan {
		"<"
	} else if op == BoundBinaryOp::LessThanEqual {
		"<="
	} else if op == BoundBinaryOp::GreaterThan {
		">"
	} else {
		">="
	}
}

/// `operand` read as a value of the type of `network`: a literal or a parameter as the canonical
/// text of the network it spells, refused when the type refuses it, such as a `cidr` with host
/// bits set; any other operand as `lowered`.
fn network_operand(
	network: &BoundExpr,
	operand: &BoundExpr,
	lowered: LogicalExpr,
) -> Result<LogicalExpr, PlanError> {
	if let Some(text) = canonical_network_literal(network, operand) {
		return text;
	}
	Ok(canonical_network_param(network, operand, &lowered).unwrap_or(lowered))
}

/// `subject [NOT] IN (items)` where `network`, the subject or an item, is a network: each literal
/// or parameter, the subject's included, is read as the canonical text of the network it spells.
/// When the subject is a network and every item is a literal or parameter, the stored text is
/// tested for membership; otherwise both sides are compared by their [network keys](network_key).
fn lower_network_membership(
	network: &BoundExpr,
	subject: &BoundExpr,
	value: LogicalExpr,
	list: &[BoundExpr],
	items: Vec<LogicalExpr>,
	negated: bool,
) -> Result<LogicalExpr, PlanError> {
	let value = network_operand(network, subject, value)?;
	// Only a column holds a network's canonical text; a compound subject may yield the raw text of
	// an untyped alternative, so it is compared by key.
	let all_canonical = matches!(subject, BoundExpr::Column(_))
		&& is_network(subject)
		&& list.iter().all(|item| {
			matches!(item, BoundExpr::Literal(BoundLiteral::String(_)) | BoundExpr::Param { .. })
		});
	let items = list
		.iter()
		.zip(items)
		.map(|(item, lowered)| network_operand(network, item, lowered))
		.collect::<Result<Vec<_>, _>>()?;
	if all_canonical {
		return Ok(sql_membership(value, LogicalExpr::Array(items), negated));
	}
	let keys = items.into_iter().map(network_key).collect();
	Ok(sql_membership(network_key(value), LogicalExpr::Array(keys), negated))
}

/// The truth value a string literal spells in PostgreSQL's boolean input (`'t'`, `'false'`, ...).
pub(crate) fn pg_bool_spelling(expr: &BoundExpr) -> Option<bool> {
	let BoundExpr::Literal(BoundLiteral::String(text)) = expr else {
		return None;
	};
	match text.to_ascii_lowercase().as_str() {
		"t" | "true" | "y" | "yes" | "on" => Some(true),
		"f" | "false" | "n" | "no" | "off" => Some(false),
		_ => None,
	}
}

/// What a string literal that spells a boolean is compared with `subject` as: PostgreSQL reads the
/// literal as the type of the value it is compared with, so it is that boolean where `subject` is
/// one at run time and the text otherwise.
fn bool_if_boolean(subject: &LogicalExpr, truth: bool, text: LogicalExpr) -> LogicalExpr {
	LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(
			LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("type::is_bool".to_string()),
				args: vec![subject.clone()],
			})),
			LogicalExpr::Literal(LogicalLiteral::Bool(truth)),
		)],
		otherwise: Some(text),
	}))
}

fn is_mysql_numeric_type(ty: &crate::SqlType) -> bool {
	matches!(
		ty,
		crate::SqlType::Int2
			| crate::SqlType::Int4
			| crate::SqlType::Int8
			| crate::SqlType::UInt8
			| crate::SqlType::Float4
			| crate::SqlType::Float8
			| crate::SqlType::Numeric
			| crate::SqlType::Year
			| crate::SqlType::MySqlBit(_)
	)
}

fn bound_declared_scalar_type(expr: &BoundExpr) -> Option<crate::SqlType> {
	match expr {
		// A MySQL `BOOLEAN` column is reported as the `TINYINT(1)` it is an alias of, and holds
		// booleans: its declared type says which.
		BoundExpr::Column(col)
			if col
				.declared_sql
				.as_deref()
				.is_some_and(|declared| matches!(declared.base(), "bool" | "boolean")) =>
		{
			Some(crate::SqlType::Bool)
		}
		BoundExpr::Column(col) if col.declared_type != crate::SqlType::Unknown => {
			Some(col.declared_type)
		}
		BoundExpr::Literal(BoundLiteral::Boolean(_)) => Some(crate::SqlType::Bool),
		BoundExpr::Literal(
			BoundLiteral::Integer(_)
			| BoundLiteral::Unsigned(_)
			| BoundLiteral::Float(_)
			| BoundLiteral::Numeric(_),
		) => Some(crate::SqlType::Int8),
		BoundExpr::Column(_)
		| BoundExpr::Literal(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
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
		| BoundExpr::Access {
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
		} => None,
	}
}

/// In MySQL, `TRUE` is `1` and `FALSE` is `0`, and `BOOLEAN` columns are often declared as
/// `TINYINT(1)` (stored as `i8`) while `BOOL`/`BOOLEAN` is stored as `Kind::Bool`. Coerce
/// boolean/numeric comparison peers so `tinyint_col = true`, `tinyint_col = ?` (bound as bool),
/// and `bool_col = 1` match as MySQL does.
fn mysql_bool_numeric_peer(
	subject_bound: &BoundExpr,
	subject: &LogicalExpr,
	peer_bound: &BoundExpr,
	peer: LogicalExpr,
) -> LogicalExpr {
	let subject_ty = bound_declared_scalar_type(subject_bound);
	let is_num = |e: LogicalExpr| {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("type::is_number".to_string()),
			args: vec![e],
		}))
	};
	let is_bool = |e: LogicalExpr| {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("type::is_bool".to_string()),
			args: vec![e],
		}))
	};
	let bool_to_int = |e: LogicalExpr| {
		LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(e, LogicalExpr::Literal(LogicalLiteral::Integer(1)))],
			otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
		}))
	};
	let num_to_bool = |e: LogicalExpr| LogicalExpr::Binary {
		left: Box::new(e),
		op: BinaryOperator::NotEqual,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
	};
	match peer_bound {
		BoundExpr::Literal(BoundLiteral::Boolean(b)) => match subject_ty {
			Some(ref ty) if is_mysql_numeric_type(ty) => {
				LogicalExpr::Literal(LogicalLiteral::Integer(i64::from(*b)))
			}
			None => LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(
					is_num(subject.clone()),
					LogicalExpr::Literal(LogicalLiteral::Integer(i64::from(*b))),
				)],
				otherwise: Some(peer),
			})),
			Some(_) => peer,
		},
		// The lowering of a MySQL statement over a table with a `BOOLEAN` column is told its type
		// (`Purpose::LoweringMySql`), so a literal compared with it is read as a boolean where it
		// is lowered, and an index on the column still serves the comparison.
		BoundExpr::Literal(BoundLiteral::Integer(n)) if *n == 0 || *n == 1 => match subject_ty {
			Some(crate::SqlType::Bool) => LogicalExpr::Literal(LogicalLiteral::Bool(*n != 0)),
			Some(_) | None => peer,
		},
		BoundExpr::Literal(BoundLiteral::Unsigned(n)) if *n <= 1 => match subject_ty {
			Some(crate::SqlType::Bool) => LogicalExpr::Literal(LogicalLiteral::Bool(*n != 0)),
			Some(_) | None => peer,
		},
		BoundExpr::Param {
			..
		} => match subject_ty {
			Some(ref ty) if is_mysql_numeric_type(ty) => LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(is_bool(peer.clone()), bool_to_int(peer.clone()))],
				otherwise: Some(peer),
			})),
			Some(crate::SqlType::Bool) => LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(is_num(peer.clone()), num_to_bool(peer.clone()))],
				otherwise: Some(peer),
			})),
			None => LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![
					(is_num(subject.clone()).and(is_bool(peer.clone())), bool_to_int(peer.clone())),
					(is_bool(subject.clone()).and(is_num(peer.clone())), num_to_bool(peer.clone())),
				],
				otherwise: Some(peer),
			})),
			Some(_) => peer,
		},
		BoundExpr::Column(_)
		| BoundExpr::Literal(_)
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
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
		| BoundExpr::Access {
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
		} => peer,
	}
}

/// The two sides of a comparison of the link column `col` to `table` with `other`: the column (or
/// its key when `other` holds a subquery) and what `other` is compared as.
fn link_comparison(
	col: &BoundColumnRef,
	table: &str,
	other: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<(LogicalExpr, LogicalExpr), PlanError> {
	Ok(match link_comparison_operand(table, col.key_read, other, policy)? {
		LinkOperand::Record(other) | LinkOperand::Plain(other) => (lower_column_raw(col), other),
		LinkOperand::Subquery(other) => (key_of(lower_column_raw(col), true), other),
	})
}

/// The operands of a MySQL arithmetic expression with each narrow column cast to the width MySQL
/// computes in, or `None` when no operand is one: an integer column is read as `BIGINT` and a
/// single-precision one as `DOUBLE`, so the sum of two `INT` values does not overflow at 32 bits
/// nor two `FLOAT` values round to 24 bits. Kept apart so that the frame of the caller stays small.
#[inline(never)]
fn mysql_widened_operands(
	left: &BoundExpr,
	op: BoundBinaryOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Option<(BoundExpr, BoundExpr)> {
	if policy.dialect != crate::dialect::SqlDialect::MySql
		|| !matches!(
			op,
			BoundBinaryOp::Add
				| BoundBinaryOp::Subtract
				| BoundBinaryOp::Multiply
				| BoundBinaryOp::Divide
				| BoundBinaryOp::IntDiv
				| BoundBinaryOp::Remainder
		) {
		return None;
	}
	let widen = |operand: &BoundExpr| -> Option<BoundExpr> {
		let BoundExpr::Column(column) = operand else {
			return None;
		};
		let target_type =
			if matches!(column.declared_type, crate::SqlType::Int2 | crate::SqlType::Int4) {
				"bigint"
			} else if column.declared_type == crate::SqlType::Float4 {
				"double precision"
			} else {
				return None;
			};
		Some(BoundExpr::Cast {
			expr: Box::new(operand.clone()),
			target_type: target_type.to_owned(),
		})
	};
	let (widened_left, widened_right) = (widen(left), widen(right));
	if widened_left.is_none() && widened_right.is_none() {
		return None;
	}
	Some((
		widened_left.unwrap_or_else(|| left.clone()),
		widened_right.unwrap_or_else(|| right.clone()),
	))
}

/// The operands of the text concatenation `left || right`, left to right, with the operands of a
/// concatenation among them in its place: `(a || b) || (c || d)` has the operands `a`, `b`, `c`
/// and `d`. Concatenation is associative, so the operands join the same text however they group.
fn concatenation_operands<'e>(left: &'e BoundExpr, right: &'e BoundExpr) -> Vec<&'e BoundExpr> {
	let mut operands = Vec::new();
	let mut pending = vec![right, left];
	while let Some(next) = pending.pop() {
		if let BoundExpr::Binary {
			left,
			op: BoundBinaryOp::Concat,
			right,
		} = next
		{
			pending.push(right);
			pending.push(left);
		} else {
			operands.push(next);
		}
	}
	operands
}

/// `left || right` as one concatenation of all its operands, which is NULL when any operand is.
///
/// Each operand is lowered once and read three times by the result: by the two comparisons of its
/// own test for NULL and by the concatenation. A chain of `||` is flattened before it is lowered so
/// that no operand is read from within the lowered text of the operands before it, which keeps the
/// size of the result in proportion to the size of the operands however long the chain is.
fn lower_concatenation(
	left: &BoundExpr,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let operands = concatenation_operands(left, right)
		.into_iter()
		.map(|operand| lower_bound_expr(operand, policy))
		.collect::<Result<Vec<_>, _>>()?;
	let null_check = operands
		.iter()
		.cloned()
		.map(is_null_expr)
		.reduce(LogicalExpr::or)
		.unwrap_or(LogicalExpr::Literal(LogicalLiteral::Bool(false)));
	let concat_expr = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("string::concat".to_string()),
		args: operands
			.into_iter()
			.map(|operand| {
				LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("type::string".to_string()),
					args: vec![operand],
				}))
			})
			.collect(),
	}));
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(null_check, LogicalExpr::Literal(LogicalLiteral::Null))],
		otherwise: Some(concat_expr),
	})))
}

/// Lower binary operations preserving SQL 3VL, NULL propagation, and dialect rules.
fn lower_binary_op(
	left: &BoundExpr,
	op: BoundBinaryOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let array_op = if matches!(op, BoundBinaryOp::ArrayContains) {
		Some(ArrayOp::Contains)
	} else if matches!(op, BoundBinaryOp::ArrayContainedBy) {
		Some(ArrayOp::ContainedBy)
	} else if matches!(op, BoundBinaryOp::ArrayOverlaps) {
		Some(ArrayOp::Overlaps)
	} else {
		None
	};
	if let Some(array_op) = array_op {
		return lower_array_op(left, array_op, right, policy);
	}
	if matches!(
		op,
		BoundBinaryOp::JsonExtract
			| BoundBinaryOp::JsonExtractText
			| BoundBinaryOp::JsonPathExtract
			| BoundBinaryOp::JsonPathExtractText
			| BoundBinaryOp::JsonContains
			| BoundBinaryOp::JsonKeyExists
			| BoundBinaryOp::JsonAnyKeyExists
			| BoundBinaryOp::JsonAllKeysExist
	) {
		return lower_json_op(left, op, right, policy);
	}
	if let BoundBinaryOp::VectorDistance(metric) = op {
		return Ok(super::vector_expr::lower_distance(
			metric,
			lower_bound_expr(left, policy)?,
			lower_bound_expr(right, policy)?,
		));
	}
	if let Some((promoted_left, promoted_right)) =
		super::temporal::promoted_operands(left, op, right, policy.dialect)
	{
		return lower_binary_op(&promoted_left, op, &promoted_right, policy);
	}
	if op == BoundBinaryOp::Concat {
		return lower_concatenation(left, right, policy);
	}
	let (l, r) = lower_operands(left, op, right, policy)?;

	match op {
		BoundBinaryOp::NullSafeEqual => {
			// (l IS NULL AND r IS NULL) OR (l IS NOT NULL AND r IS NOT NULL AND l = r)
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![
					(
						is_null_expr(l.clone()).and(is_null_expr(r.clone())),
						LogicalExpr::Literal(LogicalLiteral::Bool(true)),
					),
					(
						is_null_expr(l.clone()).or(is_null_expr(r.clone())),
						LogicalExpr::Literal(LogicalLiteral::Bool(false)),
					),
				],
				otherwise: Some(LogicalExpr::Binary {
					left: Box::new(l),
					op: BinaryOperator::Equal,
					right: Box::new(r),
				}),
			})))
		}
		BoundBinaryOp::DistinctFrom => {
			// (l IS NULL AND r IS NULL) -> false; (one IS NULL) -> true; else l != r
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![
					(
						is_null_expr(l.clone()).and(is_null_expr(r.clone())),
						LogicalExpr::Literal(LogicalLiteral::Bool(false)),
					),
					(
						is_null_expr(l.clone()).or(is_null_expr(r.clone())),
						LogicalExpr::Literal(LogicalLiteral::Bool(true)),
					),
				],
				otherwise: Some(LogicalExpr::Binary {
					left: Box::new(l),
					op: BinaryOperator::NotEqual,
					right: Box::new(r),
				}),
			})))
		}
		BoundBinaryOp::And => {
			// 3VL AND:
			// If either is false -> false
			// If both are true -> true
			// Else -> NULL
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![
					(
						is_false_expr(l.clone()).or(is_false_expr(r.clone())),
						LogicalExpr::Literal(LogicalLiteral::Bool(false)),
					),
					(
						is_true_expr(l).and(is_true_expr(r)),
						LogicalExpr::Literal(LogicalLiteral::Bool(true)),
					),
				],
				otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Null)),
			})))
		}
		BoundBinaryOp::Or => {
			// 3VL OR:
			// If either is true -> true
			// If both are false -> false
			// Else -> NULL
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![
					(
						is_true_expr(l.clone()).or(is_true_expr(r.clone())),
						LogicalExpr::Literal(LogicalLiteral::Bool(true)),
					),
					(
						is_false_expr(l).and(is_false_expr(r)),
						LogicalExpr::Literal(LogicalLiteral::Bool(false)),
					),
				],
				otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Null)),
			})))
		}
		BoundBinaryOp::Like => {
			// A `citext` operand compares its text without case, so PostgreSQL matches it as
			// `ILIKE` does.
			let case_insensitive = policy.dialect == SqlDialect::MySql
				|| [left, right].into_iter().any(|operand| {
					super::collation::expr_collation(operand)
						.is_some_and(|c| c.id == crate::collation::CollationId::PgCitext)
				});
			let null_check = is_null_expr(l.clone()).or(is_null_expr(r.clone()));
			let match_call = if let BoundExpr::Literal(BoundLiteral::String(pat)) = right {
				if let Some(substring) =
					(!case_insensitive).then(|| LikeSubstring::of(pat)).flatten()
				{
					substring.test(l)
				} else {
					let regex_str = sql_like_to_regex(pat, case_insensitive);
					LogicalExpr::Call(Box::new(LogicalCall {
						receiver: Function::Normal("string::matches".to_string()),
						args: vec![
							l,
							LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
								regex_str.as_str(),
							))),
						],
					}))
				}
			} else {
				LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("string::matches".to_string()),
					args: vec![l, like_pattern_regex(r, case_insensitive)?],
				}))
			};
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(null_check, LogicalExpr::Literal(LogicalLiteral::Null))],
				otherwise: Some(match_call),
			})))
		}
		BoundBinaryOp::ILike => {
			let null_check = is_null_expr(l.clone()).or(is_null_expr(r.clone()));
			let match_call = if let BoundExpr::Literal(BoundLiteral::String(pat)) = right {
				let regex_str = sql_like_to_regex(pat, true);
				LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("string::matches".to_string()),
					args: vec![
						l,
						LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
							regex_str.as_str(),
						))),
					],
				}))
			} else {
				LogicalExpr::Call(Box::new(LogicalCall {
					receiver: Function::Normal("string::matches".to_string()),
					args: vec![l, like_pattern_regex(r, true)?],
				}))
			};
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(null_check, LogicalExpr::Literal(LogicalLiteral::Null))],
				otherwise: Some(match_call),
			})))
		}
		BoundBinaryOp::Power => {
			// PostgreSQL's `^` is a double-precision power. A power with no real result (an
			// overflow, a negative base to a fractional power, zero to a negative power) is
			// NULL: the result is kept when `c - c = 0` holds, which NaN and the infinities fail.
			let null_check = is_null_expr(l.clone()).or(is_null_expr(r.clone()));
			let as_float = |operand: LogicalExpr| LogicalExpr::Prefix {
				op: PrefixOperator::Cast(Kind::Float),
				expr: Box::new(operand),
			};
			let power = LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::pow".to_string()),
				args: vec![as_float(l), as_float(r)],
			}));
			let is_finite = LogicalExpr::Binary {
				left: Box::new(LogicalExpr::Binary {
					left: Box::new(LogicalExpr::Current),
					op: BinaryOperator::Subtract,
					right: Box::new(LogicalExpr::Current),
				}),
				op: BinaryOperator::Equal,
				right: Box::new(LogicalExpr::Literal(LogicalLiteral::Float(0.0))),
			};
			let finite_power = LogicalExpr::Optional {
				base: Box::new(power),
				then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![(is_finite, LogicalExpr::Current)],
					otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Null)),
				}))),
			};
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(null_check, LogicalExpr::Literal(LogicalLiteral::Null))],
				otherwise: Some(finite_power),
			})))
		}
		BoundBinaryOp::IntDiv => {
			let null_or_zero =
				is_zero_expr(r.clone()).or(is_null_expr(l.clone())).or(is_null_expr(r.clone()));
			let div_expr = LogicalExpr::Binary {
				left: Box::new(l),
				op: BinaryOperator::Divide,
				right: Box::new(r),
			};
			let floor_expr = LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::floor".to_string()),
				args: vec![div_expr],
			}));
			Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(null_or_zero, LogicalExpr::Literal(LogicalLiteral::Null))],
				otherwise: Some(floor_expr),
			})))
		}
		BoundBinaryOp::Divide => {
			if policy.dialect == SqlDialect::Postgres {
				// In PostgreSQL: division by zero throws an error; NULL propagates
				let zero_check = is_zero_expr(r.clone());
				let null_check = is_null_expr(l.clone()).or(is_null_expr(r.clone()));
				Ok(LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![
						(
							zero_check,
							LogicalExpr::Throw(Box::new(LogicalExpr::Literal(
								LogicalLiteral::String(Strand::from("division by zero")),
							))),
						),
						(null_check, LogicalExpr::Literal(LogicalLiteral::Null)),
					],
					otherwise: Some(LogicalExpr::Binary {
						left: Box::new(l),
						op: BinaryOperator::Divide,
						right: Box::new(r),
					}),
				})))
			} else {
				// In MySQL: division by zero returns NULL; NULL propagates
				let null_or_zero =
					is_zero_expr(r.clone()).or(is_null_expr(l.clone())).or(is_null_expr(r.clone()));
				Ok(LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![(null_or_zero, LogicalExpr::Literal(LogicalLiteral::Null))],
					otherwise: Some(LogicalExpr::Binary {
						left: Box::new(l),
						op: BinaryOperator::Divide,
						right: Box::new(r),
					}),
				})))
			}
		}
		BoundBinaryOp::Add => Ok(null_propagating_binary(l, r, BinaryOperator::Add)),
		BoundBinaryOp::Subtract => Ok(null_propagating_binary(l, r, BinaryOperator::Subtract)),
		BoundBinaryOp::Multiply => Ok(null_propagating_binary(l, r, BinaryOperator::Multiply)),
		BoundBinaryOp::Remainder => Ok(null_propagating_binary(l, r, BinaryOperator::Remainder)),
		BoundBinaryOp::Equal => Ok(null_propagating_binary(l, r, BinaryOperator::Equal)),
		BoundBinaryOp::NotEqual => Ok(null_propagating_binary(l, r, BinaryOperator::NotEqual)),
		BoundBinaryOp::LessThan => Ok(null_propagating_binary(l, r, BinaryOperator::LessThan)),
		BoundBinaryOp::LessThanEqual => {
			Ok(null_propagating_binary(l, r, BinaryOperator::LessThanEqual))
		}
		BoundBinaryOp::GreaterThan => Ok(null_propagating_binary(l, r, BinaryOperator::MoreThan)),
		BoundBinaryOp::GreaterThanEqual => {
			Ok(null_propagating_binary(l, r, BinaryOperator::MoreThanEqual))
		}
		BoundBinaryOp::JsonExtract
		| BoundBinaryOp::JsonExtractText
		| BoundBinaryOp::JsonPathExtract
		| BoundBinaryOp::JsonPathExtractText
		| BoundBinaryOp::JsonContains
		| BoundBinaryOp::JsonKeyExists
		| BoundBinaryOp::JsonAnyKeyExists
		| BoundBinaryOp::JsonAllKeysExist
		| BoundBinaryOp::ArrayContains
		| BoundBinaryOp::ArrayContainedBy
		| BoundBinaryOp::ArrayOverlaps
		| BoundBinaryOp::VectorDistance(_)
		| BoundBinaryOp::Regexp
		| BoundBinaryOp::RegexpCi
		| BoundBinaryOp::Concat => unreachable!(),
	}
}

fn null_propagating_binary(l: LogicalExpr, r: LogicalExpr, op: BinaryOperator) -> LogicalExpr {
	let null_check = is_null_expr(l.clone()).or(is_null_expr(r.clone()));
	LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(null_check, LogicalExpr::Literal(LogicalLiteral::Null))],
		otherwise: Some(LogicalExpr::Binary {
			left: Box::new(l),
			op,
			right: Box::new(r),
		}),
	}))
}

fn is_uuid_operand(expr: &BoundExpr, dialect: SqlDialect) -> bool {
	super::temporal::static_type(expr, dialect) == SqlType::Uuid
}

fn parse_bytea_literal(text: &str) -> Result<LogicalExpr, PlanError> {
	let bytes = super::default_text::read_bytea(text).map_err(|err| match err {
		super::default_text::Rejection::Hex(msg) => PlanError::InvalidParameterValue(msg),
		super::default_text::Rejection::Syntax
		| super::default_text::Rejection::Range
		| super::default_text::Rejection::Unsupported(_) => PlanError::InvalidTextRepresentation(
			format!("invalid input syntax for type bytea: \"{text}\""),
		),
	})?;
	Ok(LogicalExpr::Literal(LogicalLiteral::Bytes(Bytes::from(bytes))))
}

fn parse_uuid_literal(text: &str) -> Result<LogicalExpr, PlanError> {
	let canonical = super::default_text::read_uuid(text).map_err(|_| {
		PlanError::InvalidTextRepresentation(format!(
			"invalid input syntax for type uuid: \"{text}\""
		))
	})?;
	let uuid = Uuid::from_str(&canonical).map_err(|_| {
		PlanError::InvalidTextRepresentation(format!(
			"invalid input syntax for type uuid: \"{text}\""
		))
	})?;
	Ok(LogicalExpr::Literal(LogicalLiteral::Uuid(uuid)))
}

fn lower_uuid_peer(
	expr: &BoundExpr,
	is_uuid: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if is_uuid && let BoundExpr::Literal(BoundLiteral::String(text)) = expr {
		return parse_uuid_literal(text);
	}
	lower_bound_expr(expr, policy)
}

/// Whether `expr` is a side-effect-free, non-throwing scalar operand safe to repeat inside a
/// flat `AND` null-guard chain for truth-only predicates.
fn is_pure_simple_bound(expr: &BoundExpr) -> bool {
	let expr = super::collation::strip_collate(expr);
	if matches!(expr, BoundExpr::Column(_) | BoundExpr::Literal(_) | BoundExpr::Param { .. }) {
		return true;
	}
	if let BoundExpr::Cast {
		expr: inner,
		..
	} = expr
	{
		return matches!(inner.as_ref(), BoundExpr::Literal(_) | BoundExpr::Param { .. });
	}
	false
}

/// Unwrap an outer `string::collation_key(x, mode)` call to its underlying value expression `x`.
/// Since `string::collation_key` preserves `NULL` and `NONE`, null-testing `x` is equivalent to
/// null-testing the wrapped key while avoiding redundant sort-key computation.
fn unwrap_collation_key_arg(expr: &LogicalExpr) -> &LogicalExpr {
	if let LogicalExpr::Call(call) = expr
		&& matches!(&call.receiver, Function::Normal(name) if name == "string::collation_key")
		&& let [arg, _] = call.args.as_slice()
	{
		arg
	} else {
		expr
	}
}

/// Whether a lowered expression is a non-null, non-none literal constant (or literal record id, or
/// `string::collation_key` over a non-null literal).
fn is_non_null_literal(expr: &LogicalExpr) -> bool {
	let expr = unwrap_collation_key_arg(expr);
	if let LogicalExpr::Literal(lit) = expr {
		!matches!(lit, LogicalLiteral::Null | LogicalLiteral::None)
	} else if let LogicalExpr::RecordId(rid) = expr {
		!matches!(rid.key, surrealdb_expr::expr::logical::LogicalRecordIdKey::Range(_))
	} else {
		false
	}
}

/// Whether a lowered expression is cheap and pure to duplicate in a null-guard (`!= NULL && !=
/// NONE`).
fn logical_expr_is_simple(expr: &LogicalExpr) -> bool {
	let expr = unwrap_collation_key_arg(expr);
	if matches!(
		expr,
		LogicalExpr::Field(_)
			| LogicalExpr::Literal(_)
			| LogicalExpr::Param(_)
			| LogicalExpr::RecordId(_)
	) {
		return true;
	}
	if let LogicalExpr::Prefix {
		op: PrefixOperator::Cast(_),
		expr: inner,
	} = expr
	{
		return logical_expr_is_simple(inner);
	}
	false
}

fn and_chain(mut parts: Vec<LogicalExpr>) -> LogicalExpr {
	let mut iter = parts.drain(..);
	let first = iter.next().expect("non-empty AND chain");
	iter.fold(first, |acc, next| LogicalExpr::Binary {
		left: Box::new(acc),
		op: BinaryOperator::And,
		right: Box::new(next),
	})
}

/// Lower a comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`) in a truth-alone context (`WHERE`,
/// `HAVING`, `JOIN ON`).
///
/// When both operands are pure and simple, emits a flat `AND` chain of non-null guards and the
/// bare `LogicalExpr::Binary` comparison instead of `LogicalExpr::If`, exposing equality and
/// range predicates directly to the engine's B-tree and composite index analyzer.
/// Whether `expr` contains a subquery (`ScalarSubquery`, `Exists`, `InSubquery`, `ArraySubquery`).
fn bound_expr_contains_subquery(expr: &BoundExpr) -> bool {
	match expr {
		BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_) => true,
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => false,
		BoundExpr::Access {
			base,
			..
		}
		| BoundExpr::Unary {
			expr: base,
			..
		}
		| BoundExpr::IsNull {
			expr: base,
			..
		}
		| BoundExpr::Cast {
			expr: base,
			..
		}
		| BoundExpr::Collate {
			expr: base,
			..
		} => bound_expr_contains_subquery(base),
		BoundExpr::Binary {
			left,
			right,
			..
		} => bound_expr_contains_subquery(left) || bound_expr_contains_subquery(right),
		BoundExpr::FunctionCall {
			args,
			..
		} => args.iter().any(bound_expr_contains_subquery),
		BoundExpr::WindowFunction {
			args,
			..
		} => args.iter().any(bound_expr_contains_subquery),
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			operand.as_deref().is_some_and(bound_expr_contains_subquery)
				|| branches.iter().any(|(w, t)| {
					bound_expr_contains_subquery(w) || bound_expr_contains_subquery(t)
				}) || else_expr.as_deref().is_some_and(bound_expr_contains_subquery)
		}
		BoundExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			bound_expr_contains_subquery(expr)
				|| bound_expr_contains_subquery(low)
				|| bound_expr_contains_subquery(high)
		}
		BoundExpr::InList {
			expr,
			list,
			..
		} => bound_expr_contains_subquery(expr) || list.iter().any(bound_expr_contains_subquery),
	}
}

pub(crate) fn lower_comparison_for_truth(
	left: &BoundExpr,
	op: BoundBinaryOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let is_index_bound_operand = |e: &BoundExpr| {
		if matches!(e, BoundExpr::Literal(_) | BoundExpr::Param { .. }) {
			true
		} else if let BoundExpr::Cast {
			expr: inner,
			target_type,
		} = e
		{
			!target_type.to_ascii_lowercase().starts_with("reg")
				&& matches!(inner.as_ref(), BoundExpr::Literal(_) | BoundExpr::Param { .. })
		} else {
			false
		}
	};
	let can_flatten = (is_pure_simple_bound(left) && is_pure_simple_bound(right))
		|| (op == BoundBinaryOp::Equal
			&& ((is_index_bound_operand(right) && !bound_expr_contains_subquery(left))
				|| (is_index_bound_operand(left) && !bound_expr_contains_subquery(right))));
	if !can_flatten {
		return lower_binary_op(left, op, right, policy);
	}
	if let Some((promoted_left, promoted_right)) =
		super::temporal::promoted_operands(left, op, right, policy.dialect)
	{
		return lower_comparison_for_truth(&promoted_left, op, &promoted_right, policy);
	}
	let bin_op = if op == BoundBinaryOp::Equal {
		BinaryOperator::Equal
	} else if op == BoundBinaryOp::NotEqual {
		BinaryOperator::NotEqual
	} else if op == BoundBinaryOp::LessThan {
		BinaryOperator::LessThan
	} else if op == BoundBinaryOp::LessThanEqual {
		BinaryOperator::LessThanEqual
	} else if op == BoundBinaryOp::GreaterThan {
		BinaryOperator::MoreThan
	} else if op == BoundBinaryOp::GreaterThanEqual {
		BinaryOperator::MoreThanEqual
	} else {
		return lower_binary_op(left, op, right, policy);
	};
	let (l, r) = lower_operands(left, op, right, policy)?;
	if matches!(bin_op, BinaryOperator::Equal) {
		// In SurrealQL, `NULL = <non-null>` and `NONE = <non-null>` are both `false`.
		// So if either operand is guaranteed non-null/non-none, the bare equality is
		// truth-equivalent to SQL 3VL equality.
		if is_non_null_literal(&l) || is_non_null_literal(&r) {
			return Ok(LogicalExpr::Binary {
				left: Box::new(l),
				op: bin_op,
				right: Box::new(r),
			});
		}
		// Guard the non-column side when simple (e.g. a parameter `$1`) so it folds to `true`
		// at bind time and leaves the equality directly indexable.
		let l_raw = unwrap_collation_key_arg(&l);
		let r_raw = unwrap_collation_key_arg(&r);
		let guard = if !matches!(r_raw, LogicalExpr::Field(_)) && logical_expr_is_simple(&r) {
			Some(is_not_null_expr(r_raw.clone()))
		} else if !matches!(l_raw, LogicalExpr::Field(_)) && logical_expr_is_simple(&l) {
			Some(is_not_null_expr(l_raw.clone()))
		} else if logical_expr_is_simple(&r) {
			Some(is_not_null_expr(r_raw.clone()))
		} else if logical_expr_is_simple(&l) {
			Some(is_not_null_expr(l_raw.clone()))
		} else {
			None
		};
		let Some(guard) = guard else {
			return Ok(null_propagating_binary(l, r, bin_op));
		};
		return Ok(and_chain(vec![
			guard,
			LogicalExpr::Binary {
				left: Box::new(l),
				op: bin_op,
				right: Box::new(r),
			},
		]));
	}
	// Ordering and inequality operators (`!=`, `<`, `<=`, `>`, `>=`) require both non-literal
	// operands to be non-null and non-none, since SurrealQL orders `NONE < NULL < values`.
	let need_l = !is_non_null_literal(&l);
	let need_r = !is_non_null_literal(&r);
	if (need_l && !logical_expr_is_simple(&l)) || (need_r && !logical_expr_is_simple(&r)) {
		return Ok(null_propagating_binary(l, r, bin_op));
	}
	let l_raw = unwrap_collation_key_arg(&l);
	let r_raw = unwrap_collation_key_arg(&r);
	let mut parts = Vec::with_capacity(3);
	// Put non-field guards (parameters) first so NULL parameters short-circuit immediately.
	if need_r && !matches!(r_raw, LogicalExpr::Field(_)) {
		parts.push(is_not_null_expr(r_raw.clone()));
	}
	if need_l && !matches!(l_raw, LogicalExpr::Field(_)) {
		parts.push(is_not_null_expr(l_raw.clone()));
	}
	if need_l && matches!(l_raw, LogicalExpr::Field(_)) {
		parts.push(is_not_null_expr(l_raw.clone()));
	}
	if need_r && matches!(r_raw, LogicalExpr::Field(_)) {
		parts.push(is_not_null_expr(r_raw.clone()));
	}
	parts.push(LogicalExpr::Binary {
		left: Box::new(l),
		op: bin_op,
		right: Box::new(r),
	});
	Ok(and_chain(parts))
}

/// Lower a non-negated `expr BETWEEN low AND high` in a truth-alone context as flat
/// `expr >= low AND expr <= high` with non-null guards so the B-tree index analyzer merges both
/// bounds into a single range or compound-index scan.
pub(crate) fn lower_between_for_truth(
	expr: &BoundExpr,
	low: &BoundExpr,
	high: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let reference = scalar_enum(expr).or_else(|| scalar_enum(low)).or_else(|| scalar_enum(high));
	let network = common_network([expr, low, high].into_iter());
	if reference.is_some()
		|| network.is_some()
		|| !(is_pure_simple_bound(expr) && is_pure_simple_bound(low) && is_pure_simple_bound(high))
	{
		return lower_bound_expr(
			&BoundExpr::Between {
				expr: Box::new(expr.clone()),
				low: Box::new(low.clone()),
				high: Box::new(high.clone()),
				negated: false,
			},
			policy,
		);
	}
	let promoted = super::temporal::promoted_group(&[expr, low, high], policy.dialect);
	let e0 = super::temporal::operand_at(&promoted, 0, expr);
	let l0 = super::temporal::operand_at(&promoted, 1, low);
	let h0 = super::temporal::operand_at(&promoted, 2, high);
	let is_uuid = policy.dialect == SqlDialect::Postgres && is_uuid_operand(expr, policy.dialect);
	let collation = super::collation::resolve_collation([expr, low, high])?;
	let mut value = lower_bound_expr(e0, policy)?;
	let mut low_val = lower_uuid_peer(l0, is_uuid, policy)?;
	let mut high_val = lower_uuid_peer(h0, is_uuid, policy)?;
	if let Some(mode) = collation {
		value = super::collation::wrap_key(mode, value);
		low_val = super::collation::wrap_key(mode, low_val);
		high_val = super::collation::wrap_key(mode, high_val);
	}
	let need_v = !is_non_null_literal(&value);
	let need_lo = !is_non_null_literal(&low_val);
	let need_hi = !is_non_null_literal(&high_val);
	if (need_v && !logical_expr_is_simple(&value))
		|| (need_lo && !logical_expr_is_simple(&low_val))
		|| (need_hi && !logical_expr_is_simple(&high_val))
	{
		return Ok(sql_between(value, low_val, high_val, false));
	}
	let mut parts = Vec::with_capacity(5);
	if need_lo {
		parts.push(is_not_null_expr(unwrap_collation_key_arg(&low_val).clone()));
	}
	if need_hi {
		parts.push(is_not_null_expr(unwrap_collation_key_arg(&high_val).clone()));
	}
	if need_v {
		parts.push(is_not_null_expr(unwrap_collation_key_arg(&value).clone()));
	}
	parts.push(LogicalExpr::Binary {
		left: Box::new(value.clone()),
		op: BinaryOperator::MoreThanEqual,
		right: Box::new(low_val),
	});
	parts.push(LogicalExpr::Binary {
		left: Box::new(value),
		op: BinaryOperator::LessThanEqual,
		right: Box::new(high_val),
	});
	Ok(and_chain(parts))
}

/// Lower a non-negated `expr IN (list...)` in a truth-alone context as a flat `INSIDE` predicate
/// (with a non-null guard on `expr` when any list item may be NULL) so the B-tree index analyzer
/// can index `IN` lists directly.
pub(crate) fn lower_in_list_for_truth(
	expr: &BoundExpr,
	list: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if id_column(expr).is_some()
		|| link_column(expr).is_some()
		|| common_network(std::iter::once(expr).chain(list)).is_some()
		|| bound_expr_contains_subquery(expr)
	{
		return lower_bound_expr(
			&BoundExpr::InList {
				expr: Box::new(expr.clone()),
				list: list.to_vec(),
				negated: false,
			},
			policy,
		);
	}
	let operands: Vec<&BoundExpr> = std::iter::once(expr).chain(list.iter()).collect();
	let promoted = super::temporal::promoted_group(&operands, policy.dialect);
	let operands =
		promoted.as_ref().map_or_else(|| operands.clone(), |promoted| promoted.iter().collect());
	let val = lower_bound_expr(operands[0], policy)?;
	let is_uuid = policy.dialect == SqlDialect::Postgres && is_uuid_operand(expr, policy.dialect);
	let items = operands[1..]
		.iter()
		.map(|item| {
			let lowered = lower_uuid_peer(item, is_uuid, policy)?;
			Ok(if policy.dialect == SqlDialect::MySql {
				mysql_bool_numeric_peer(operands[0], &val, item, lowered)
			} else {
				lowered
			})
		})
		.collect::<Result<Vec<_>, _>>()?;
	if items.is_empty() {
		return Ok(LogicalExpr::Literal(LogicalLiteral::Bool(false)));
	}
	let (val, items) = if let Some(mode) =
		super::collation::resolve_collation(std::iter::once(expr).chain(list))?
	{
		(
			super::collation::wrap_key(mode, val),
			items.into_iter().map(|i| super::collation::wrap_key(mode, i)).collect(),
		)
	} else {
		(val, items)
	};
	let all_non_null_literals = items.iter().all(is_non_null_literal);
	if !all_non_null_literals && !logical_expr_is_simple(&val) {
		return Ok(sql_membership(val, LogicalExpr::Array(items), false));
	}
	let membership = LogicalExpr::Binary {
		left: Box::new(val.clone()),
		op: BinaryOperator::Inside,
		right: Box::new(LogicalExpr::Array(items)),
	};
	if all_non_null_literals || is_non_null_literal(&val) {
		Ok(membership)
	} else {
		Ok(and_chain(vec![is_not_null_expr(unwrap_collation_key_arg(&val).clone()), membership]))
	}
}

/// The array operators that lower to the engine's containment operators.
#[derive(Clone, Copy)]
enum ArrayOp {
	Contains,
	ContainedBy,
	Overlaps,
}

/// Lower `@>`, `<@` and `&&` over arrays.
///
/// The arrays are compared as sets: an element repeated in either one counts once. As in
/// PostgreSQL the result is NULL when either array is NULL, and a NULL element equals nothing, so
/// an array with a NULL element is contained by no array and a NULL element overlaps nothing.
///
/// The operands are arrays by the binder's reading, which a statement lowered without the types
/// of its columns cannot check, so a value that is not an array is refused when it is read. An
/// operand written as a text literal is refused when the statement is lowered: the engine reads
/// it as a string, and no array it spells would be compared.
///
/// The engine compares the members of an array, and PostgreSQL the elements of its leaves whatever
/// the dimensions: `{{1,2},{3,4}}` holds 3 for PostgreSQL and the arrays `{1,2}` and `{3,4}` for
/// the engine. An operand with an array among its members is multidimensional, and is refused
/// when it is read, as a value that is not an array is.
///
/// That is the reading of an operand whose elements are not known to be arrays of their own. An
/// operand typed as an array of JSON values, by its column or a cast, holds arrays as the elements
/// of one dimension (`{"[1,2]"}` has one element, which is the JSON array `[1,2]`), and the shape
/// of the value does not tell them from a second dimension. Such an operand, or one next to it,
/// is compared by its members, so a two-dimensional array of JSON values is read as a
/// one-dimensional array of arrays. An operand whose element type is not known (a column of a
/// statement that is lowered without the types of its columns, a parameter beside one) is checked
/// by its shape, which refuses an array of JSON arrays.
fn lower_array_op(
	left: &BoundExpr,
	op: ArrayOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let symbol = match op {
		ArrayOp::Contains => "@>",
		ArrayOp::ContainedBy => "<@",
		ArrayOp::Overlaps => "&&",
	};
	if is_text_literal(left) || is_text_literal(right) {
		return Err(PlanError::UnsupportedExpression(format!(
			"the {symbol} operator over a text literal: pass the array as a parameter"
		)));
	}
	let l = lower_bound_expr(left, policy)?;
	let r = lower_bound_expr(right, policy)?;
	let null = LogicalExpr::Literal(LogicalLiteral::Null);
	let is_array = |value: &LogicalExpr| {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("type::is_array".to_string()),
			args: vec![value.clone()],
		}))
	};
	// `holder` has every element of `items`, and none of them is NULL.
	let holds_all = |holder: LogicalExpr, items: LogicalExpr| LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Binary {
			left: Box::new(holder),
			op: BinaryOperator::ContainAll,
			right: Box::new(items.clone()),
		}),
		op: BinaryOperator::And,
		right: Box::new(LogicalExpr::Binary {
			left: Box::new(items),
			op: BinaryOperator::NotContain,
			right: Box::new(null.clone()),
		}),
	};
	let test = match op {
		ArrayOp::Contains => holds_all(l.clone(), r.clone()),
		ArrayOp::ContainedBy => holds_all(r.clone(), l.clone()),
		ArrayOp::Overlaps => LogicalExpr::Binary {
			left: Box::new(l.clone()),
			op: BinaryOperator::ContainAny,
			right: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("array::complement".to_string()),
				args: vec![r.clone(), LogicalExpr::Array(vec![null.clone()])],
			}))),
		},
	};
	let both_arrays = LogicalExpr::Binary {
		left: Box::new(is_array(&l)),
		op: BinaryOperator::And,
		right: Box::new(is_array(&r)),
	};
	// Flattening one level changes an array that has an array among its members and no other.
	let has_array_member = |value: &LogicalExpr| LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("array::flatten".to_string()),
			args: vec![value.clone()],
		}))),
		op: BinaryOperator::NotEqual,
		right: Box::new(value.clone()),
	};
	let multidimensional = LogicalExpr::Binary {
		left: Box::new(both_arrays.clone()),
		op: BinaryOperator::And,
		right: Box::new(LogicalExpr::Binary {
			left: Box::new(has_array_member(&l)),
			op: BinaryOperator::Or,
			right: Box::new(has_array_member(&r)),
		}),
	};
	let throw = |message: String| {
		LogicalExpr::Throw(Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
			message,
		)))))
	};
	let refusal = throw(format!("the {symbol} operator is supported over arrays only"));
	let multidimensional_refusal =
		throw(format!("the {symbol} operator is not supported over a multidimensional array"));
	let mut branches = vec![(is_null_expr(l).or(is_null_expr(r)), null)];
	if !(has_array_valued_elements(left) || has_array_valued_elements(right)) {
		branches.push((multidimensional, multidimensional_refusal));
	}
	branches.push((both_arrays, test));
	Ok(LogicalExpr::If(Box::new(LogicalIf {
		branches,
		otherwise: Some(refusal),
	})))
}

/// Whether `expr` is typed, by the declaration of its column or by a cast, as an array of JSON
/// values, whose elements are arrays when the JSON they hold is. So is a subquery that selects one
/// such column or cast.
fn has_array_valued_elements(expr: &BoundExpr) -> bool {
	let declared = match expr {
		BoundExpr::Column(col) => col.declared_type,
		BoundExpr::Collate {
			expr,
			..
		} => return has_array_valued_elements(expr),
		BoundExpr::Cast {
			target_type,
			..
		} => crate::SqlType::from_name(target_type),
		BoundExpr::ScalarSubquery(query) => {
			return matches!(query.targets.as_slice(), [target] if has_array_valued_elements(&target.expr));
		}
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
		} => return false,
	};
	matches!(declared, crate::SqlType::Array(element) if matches!(element, crate::SqlType::Json))
}

/// Whether `expr` is a text literal, or a cast of one.
fn is_text_literal(expr: &BoundExpr) -> bool {
	match expr {
		BoundExpr::Literal(BoundLiteral::String(_)) => true,
		BoundExpr::Collate {
			expr,
			..
		} => is_text_literal(expr),
		BoundExpr::Cast {
			expr,
			..
		} => is_text_literal(expr),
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
		} => false,
	}
}

/// The most steps a `#>>` path may take: each step is one level of the lowered expression, so a
/// path from a client is bounded rather than lowered to any depth.
const MAX_JSON_PATH_STEPS: usize = 64;

/// Lower `->`, `->>`, `#>>`, `@>`, `?`, `?|`, and `?&`.
///
/// `->` gives the value it reaches with an absent one read as NULL, and `->>` and `#>>` give its
/// text. The operators of a chain such as `doc -> 'a' -> 'b' ->> 'c'` are read as one place, so
/// only the outermost converts what it reaches.
fn lower_json_op(
	left: &BoundExpr,
	op: BoundBinaryOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if op == BoundBinaryOp::JsonContains {
		if is_range(left) && !is_range(right) {
			// A range contains an element when the element lies between its bounds.
			return Ok(LogicalExpr::Binary {
				left: Box::new(lower_bound_expr(left, policy)?),
				op: BinaryOperator::Contain,
				right: Box::new(lower_bound_expr(right, policy)?),
			});
		}
		if is_jsonb_containment(left, right) {
			let l = lower_json_doc_operand(left, policy)?;
			let r = lower_json_doc_operand(right, policy)?;
			return Ok(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("sql::jsonb_contains".to_string()),
				args: vec![l, r],
			})));
		}
		return Err(PlanError::UnsupportedExpression("the @> containment operator".into()));
	}
	if matches!(
		op,
		BoundBinaryOp::JsonKeyExists
			| BoundBinaryOp::JsonAnyKeyExists
			| BoundBinaryOp::JsonAllKeysExist
	) {
		let l = lower_json_doc_operand(left, policy)?;
		let r = lower_bound_expr(right, policy)?;
		let func = if op == BoundBinaryOp::JsonKeyExists {
			"sql::jsonb_has_key"
		} else if op == BoundBinaryOp::JsonAnyKeyExists {
			"sql::jsonb_has_any_key"
		} else {
			"sql::jsonb_has_all_keys"
		};
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal(func.to_string()),
			args: vec![l, r],
		})));
	}
	let Some(place) = lower_json_place(left, op, right, policy)? else {
		return Ok(LogicalExpr::Literal(LogicalLiteral::Null));
	};
	Ok(if matches!(op, BoundBinaryOp::JsonExtract | BoundBinaryOp::JsonPathExtract) {
		absent_as_null(place)
	} else {
		json_text(place)
	})
}

/// Lowers an operand of a JSONB operator: an untyped string literal is decoded as JSON, while
/// already-typed JSONB expressions (columns, casts, parameters, functions) are passed through.
fn lower_json_doc_operand(
	expr: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let lowered = lower_bound_expr(expr, policy)?;
	if matches!(expr, BoundExpr::Literal(BoundLiteral::String(_))) {
		return Ok(LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("encoding::json::decode".to_string()),
			args: vec![lowered],
		})));
	}
	Ok(lowered)
}

/// Whether a `@>` pair represents PostgreSQL `jsonb @> jsonb` (as opposed to geometry or
/// multirange containment, which also travel through `BoundBinaryOp::JsonContains` and remain
/// refused with `0A000`).
fn is_jsonb_containment(left: &BoundExpr, right: &BoundExpr) -> bool {
	if is_non_jsonb_containment_operand(left) || is_non_jsonb_containment_operand(right) {
		return false;
	}
	is_jsonb_operand(left) || is_jsonb_operand(right)
}

fn is_non_jsonb_containment_operand(expr: &BoundExpr) -> bool {
	let ty = if let BoundExpr::Column(col) = expr {
		col.declared_type
	} else if let BoundExpr::Cast {
		target_type,
		..
	} = expr
	{
		crate::SqlType::from_name(target_type)
	} else if let BoundExpr::ScalarSubquery(sub) = expr {
		return matches!(sub.targets.as_slice(), [t] if is_non_jsonb_containment_operand(&t.expr));
	} else {
		return false;
	};
	matches!(
		ty,
		crate::SqlType::Range(_)
			| crate::SqlType::Multirange(_)
			| crate::SqlType::Point
			| crate::SqlType::Line
			| crate::SqlType::Lseg
			| crate::SqlType::PgBox
			| crate::SqlType::Path
			| crate::SqlType::Polygon
			| crate::SqlType::Circle
			| crate::SqlType::Inet
			| crate::SqlType::Cidr
	)
}

fn is_jsonb_operand(expr: &BoundExpr) -> bool {
	if let BoundExpr::Column(col) = expr {
		if let Some(declared) = col.declared_sql.as_deref() {
			return declared.base().eq_ignore_ascii_case("jsonb")
				&& declared.array_dimensions().is_empty();
		}
		return col.declared_type == crate::SqlType::Json;
	}
	if let BoundExpr::Cast {
		target_type,
		..
	} = expr
	{
		return target_type.trim().eq_ignore_ascii_case("jsonb");
	}
	if let BoundExpr::Binary {
		op: BoundBinaryOp::JsonExtract | BoundBinaryOp::JsonPathExtract,
		..
	} = expr
	{
		return true;
	}
	if let BoundExpr::FunctionCall {
		name,
		..
	} = expr
	{
		return matches!(
			name.as_str(),
			"to_jsonb"
				| "jsonb_build_object"
				| "jsonb_build_array"
				| "jsonb_agg"
				| "jsonb_object_agg"
				| "jsonb_set"
				| "jsonb_extract_path"
		);
	}
	if let BoundExpr::ScalarSubquery(sub) = expr {
		return matches!(sub.targets.as_slice(), [t] if is_jsonb_operand(&t.expr));
	}
	false
}

/// The single unit name of a single-field PostgreSQL interval type (`interval day` ->
/// `Some("day")`).
fn single_interval_unit(target_type: &str) -> Option<&'static str> {
	let lower = target_type.trim().to_ascii_lowercase();
	let rest = lower.strip_prefix("interval ")?.trim();
	let rest = rest.split('(').next().unwrap_or(rest).trim();
	match rest {
		"year" => Some("year"),
		"month" => Some("month"),
		"day" => Some("day"),
		"hour" => Some("hour"),
		"minute" => Some("minute"),
		"second" => Some("second"),
		_ => None,
	}
}

/// Whether `raw` is a bare number (`"1"`, `"-5"`, `"1.5"`) without unit words or time colons.
fn is_bare_number(raw: &str) -> bool {
	let s = raw.trim();
	let s = s.strip_prefix(['+', '-']).unwrap_or(s);
	let mut saw_digit = false;
	let mut saw_dot = false;
	for b in s.bytes() {
		if b.is_ascii_digit() {
			saw_digit = true;
		} else if b == b'.' && !saw_dot {
			saw_dot = true;
		} else {
			return false;
		}
	}
	saw_digit
}

/// Whether `expr` is a range. A multirange is not a range.
pub(crate) fn is_range(expr: &BoundExpr) -> bool {
	range_type(expr).is_some()
}

/// The range type of `expr`, when it is known to be a range: a column declared as a range type, a
/// cast to one, or a `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` or `CASE` whose range results
/// share one [range type](common_range_type).
pub(crate) fn range_type(expr: &BoundExpr) -> Option<crate::SqlType> {
	if let BoundExpr::Column(col) = expr {
		return matches!(col.declared_type, crate::SqlType::Range(_)).then_some(col.declared_type);
	}
	if let BoundExpr::Cast {
		target_type,
		..
	} = expr
	{
		let ty = crate::SqlType::from_name(target_type);
		return matches!(ty, crate::SqlType::Range(_)).then_some(ty);
	}
	if let BoundExpr::FunctionCall {
		name,
		args,
		..
	} = expr
		&& matches!(name.as_str(), "coalesce" | "nullif" | "greatest" | "least")
	{
		return common_range_type(args.iter());
	}
	if let BoundExpr::Case {
		branches,
		else_expr,
		..
	} = expr
	{
		return common_range_type(
			branches.iter().map(|(_, result)| result).chain(else_expr.as_deref()),
		);
	}
	None
}

/// The range type every range among `results` has. `None` when none is a range, when two are
/// ranges of different types, or when a result is of a type of its own that is not a range:
/// PostgreSQL resolves those to no common type. A string literal, `NULL` or parameter is of no
/// type of its own and takes the range type.
fn common_range_type<'e>(results: impl Iterator<Item = &'e BoundExpr>) -> Option<crate::SqlType> {
	let mut common = None;
	for result in results {
		if is_untyped(result) {
			continue;
		}
		let ty = range_type(result)?;
		if common.is_some_and(|common| common != ty) {
			return None;
		}
		common = Some(ty);
	}
	common
}

/// Whether `expr` is of no type of its own, which PostgreSQL resolves from the operands beside it:
/// a string literal, `NULL` or a parameter.
pub(crate) fn is_untyped(expr: &BoundExpr) -> bool {
	matches!(
		expr,
		BoundExpr::Literal(BoundLiteral::String(_) | BoundLiteral::Null) | BoundExpr::Param { .. }
	)
}

/// `operand IS NULL`.
///
/// The test holds for NONE as it does for NULL, and a JSON operator is NULL or NONE exactly when
/// the place it reaches is, so a JSON operator is tested at that place. Neither the NONE read as
/// NULL nor the text of what it reaches is of use to the test. A [place](is_json_place) is read
/// by each of the two comparisons, and any other value is evaluated once.
fn lower_null_test(operand: &BoundExpr, policy: &DialectPolicy) -> Result<LogicalExpr, PlanError> {
	let BoundExpr::Binary {
		left,
		op:
			op @ (BoundBinaryOp::JsonExtract
			| BoundBinaryOp::JsonExtractText
			| BoundBinaryOp::JsonPathExtract
			| BoundBinaryOp::JsonPathExtractText),
		right,
	} = operand
	else {
		return Ok(is_null_expr(lower_stored(operand, policy)?));
	};
	Ok(match lower_json_place(left, *op, right, policy)? {
		Some(place) if is_json_place(&place) => is_null_expr(place),
		Some(value) => value_is_null(value),
		None => LogicalExpr::Literal(LogicalLiteral::Bool(true)),
	})
}

/// Whether `value` is NULL or NONE, with `value` evaluated once: an optional step gives NONE or
/// NULL for either, and `false` for any other value.
fn value_is_null(value: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Optional {
			base: Box::new(value),
			then: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(false))),
		}),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(true))),
	}
}

/// The value `->`, `->>` or `#>>` reaches, read where it lies: NONE when it reaches nothing,
/// and `None` when the operator is NULL whatever the value is.
///
/// The place is neither read as NULL nor converted to text, so that a consumer that is not
/// interested in either, and a step that continues from it, read it without copying it.
fn lower_json_place(
	left: &BoundExpr,
	op: BoundBinaryOp,
	right: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	let base = lower_json_base(left, policy)?;
	if matches!(op, BoundBinaryOp::JsonPathExtract | BoundBinaryOp::JsonPathExtractText) {
		let mut path_expr = right;
		while let BoundExpr::Cast {
			expr,
			..
		} = path_expr
		{
			path_expr = expr.as_ref();
		}
		let steps: Vec<String> = if let BoundExpr::Literal(BoundLiteral::String(path)) = path_expr {
			let elements = parse_text_array_literal(path).ok_or_else(|| {
				PlanError::InvalidTextRepresentation(format!("malformed array literal: \"{path}\""))
			})?;
			// A path with a NULL element reaches nothing.
			let Some(steps) = elements.into_iter().collect::<Option<Vec<String>>>() else {
				return Ok(None);
			};
			steps
		} else if let BoundExpr::FunctionCall {
			name,
			args: elems,
			..
		} = path_expr
			&& name == crate::functions::ARRAY_CONSTRUCTOR
		{
			let mut out = Vec::with_capacity(elems.len());
			for elem in elems {
				let mut inner = elem;
				while let BoundExpr::Cast {
					expr,
					..
				} = inner
				{
					inner = expr.as_ref();
				}
				if matches!(inner, BoundExpr::Literal(BoundLiteral::Null)) {
					return Ok(None);
				} else if let BoundExpr::Literal(BoundLiteral::String(s)) = inner {
					out.push(s.clone());
				} else {
					return Err(PlanError::UnsupportedExpression(
						"the path of #> and #>> must be a text array literal such as '{a,b}'"
							.into(),
					));
				}
			}
			out
		} else {
			return Err(PlanError::UnsupportedExpression(
				"the path of #> and #>> must be a text array literal such as '{a,b}'".into(),
			));
		};
		if steps.len() > MAX_JSON_PATH_STEPS {
			return Err(PlanError::UnsupportedExpression(format!(
				"the path of #> or #>> has more than {MAX_JSON_PATH_STEPS} steps"
			)));
		}
		let mut two_sided_steps = 0;
		return Ok(base.map(|base| {
			steps.iter().fold(base, |base, step| json_path_step(base, step, &mut two_sided_steps))
		}));
	}
	let operand = json_operand(op, right)?;
	let Some(base) = base else {
		return Ok(None);
	};
	Ok(match operand {
		JsonOperand::Null => None,
		JsonOperand::Key(key) => Some(json_member(base, &key)),
		JsonOperand::Element(index) => Some(json_element(base, index)),
		JsonOperand::Dynamic => Some(LogicalExpr::Index {
			base: Box::new(base),
			index: Box::new(lower_bound_expr(right, policy)?),
		}),
	})
}

/// The value a JSON operator takes its steps from. A `->` is the place it reaches, so a chain of
/// them is one place; `None` is a value that is NULL.
fn lower_json_base(
	left: &BoundExpr,
	policy: &DialectPolicy,
) -> Result<Option<LogicalExpr>, PlanError> {
	if let BoundExpr::Binary {
		left,
		op: BoundBinaryOp::JsonExtract,
		right,
	} = left
	{
		lower_json_place(left, BoundBinaryOp::JsonExtract, right, policy)
	} else {
		lower_bound_expr(left, policy).map(Some)
	}
}

/// The right operand of `->` and `->>`, by the step it takes.
enum JsonOperand {
	/// A text literal: names a member of an object.
	Key(String),
	/// An integer literal: selects an element of an array, counting from the end when negative.
	Element(i64),
	/// A NULL literal: the result is NULL.
	Null,
	/// Any other operand, used as the index of the value as it evaluates: text names a member of
	/// an object and nothing else, and an integer is an element of an array counted from the
	/// start, or the member of an object that is named by the same text.
	Dynamic,
}

/// The step `->` or `->>` takes for `operand`.
///
/// PostgreSQL defines the operators for a text key and for an `integer` index. A literal of any
/// other type, which is an integer that does not fit 32 bits, a number with a fraction or a
/// boolean, has no operator and is refused.
fn json_operand(op: BoundBinaryOp, operand: &BoundExpr) -> Result<JsonOperand, PlanError> {
	let (negated, literal) = if let BoundExpr::Literal(literal) = operand {
		(false, literal)
	} else if let BoundExpr::Unary {
		op: BoundUnaryOp::Negate,
		expr,
	} = operand
		&& let BoundExpr::Literal(literal) = &**expr
	{
		(true, literal)
	} else {
		return Ok(JsonOperand::Dynamic);
	};
	let undefined = |operand_type: &str| {
		let operator = if op == BoundBinaryOp::JsonExtract {
			"->"
		} else {
			"->>"
		};
		PlanError::UndefinedOperator(format!("jsonb {operator} {operand_type}"))
	};
	match literal {
		BoundLiteral::String(key) if !negated => Ok(JsonOperand::Key(key.clone())),
		BoundLiteral::Null if !negated => Ok(JsonOperand::Null),
		BoundLiteral::Integer(index) => match i32::try_from(*index) {
			Ok(index) if negated => Ok(JsonOperand::Element(-i64::from(index))),
			Ok(index) => Ok(JsonOperand::Element(i64::from(index))),
			Err(_) => Err(undefined("bigint")),
		},
		BoundLiteral::Unsigned(_) | BoundLiteral::Float(_) | BoundLiteral::Numeric(_) => {
			Err(undefined("numeric"))
		}
		BoundLiteral::Boolean(_) => Err(undefined("boolean")),
		BoundLiteral::String(_) | BoundLiteral::Null => Ok(JsonOperand::Dynamic),
	}
}

fn json_call(name: &str, args: Vec<LogicalExpr>) -> LogicalExpr {
	LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal(name.to_string()),
		args,
	}))
}

fn json_integer(value: i64) -> LogicalExpr {
	LogicalExpr::Literal(LogicalLiteral::Integer(value))
}

/// The member `key` of `base` when `base` is an object, and NONE for an array, a scalar, NULL or
/// NONE. An index by text reads an object and nothing else, so `base` is read once and is not
/// mapped over the elements of an array.
fn json_member(base: LogicalExpr, key: &str) -> LogicalExpr {
	LogicalExpr::Index {
		base: Box::new(base),
		index: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(key)))),
	}
}

/// Whether `value` is an array: the slice `[0..0]` of an array is the empty array and of
/// anything else is NONE. The slice is read from `value` where it lies, so `value` is not copied
/// out as it is to a function.
fn json_is_array(value: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Index {
			base: Box::new(value),
			index: Box::new(LogicalExpr::Binary {
				left: Box::new(json_integer(0)),
				op: BinaryOperator::Range,
				right: Box::new(json_integer(0)),
			}),
		}),
		op: BinaryOperator::ExactEqual,
		right: Box::new(LogicalExpr::Array(Vec::new())),
	}
}

/// The element `index` of `base` when `base` is an array, counting from the end when `index` is
/// negative: NONE for an index out of range in either direction and for a value that is not an
/// array.
///
/// An index from the start is the one-element slice `[index..index + 1]`, which is NONE unless
/// `base` is an array, and the last element is `[$]`, which is NONE unless `base` is a non-empty
/// array. Both read `base` where it lies and copy only the element. An index before the last
/// element needs the length of the array, so `base` is bound as a value and copied out whole.
fn json_element(base: LogicalExpr, index: i64) -> LogicalExpr {
	if index >= 0 {
		let Some(end) = index.checked_add(1) else {
			return LogicalExpr::Literal(LogicalLiteral::None);
		};
		return LogicalExpr::Index {
			base: Box::new(LogicalExpr::Index {
				base: Box::new(base),
				index: Box::new(LogicalExpr::Binary {
					left: Box::new(json_integer(index)),
					op: BinaryOperator::Range,
					right: Box::new(json_integer(end)),
				}),
			}),
			index: Box::new(json_integer(0)),
		};
	}
	if index == -1 {
		return LogicalExpr::Last(Box::new(base));
	}
	json_element_or(base, index, None)
}

/// The element `index` of `base` when `base` is an array, counting from the end when `index` is
/// negative, and `otherwise` for any other value, NONE when there is none. `base` is evaluated
/// once, as the value `otherwise` is over, and is copied out whole.
fn json_element_or(base: LogicalExpr, index: i64, otherwise: Option<LogicalExpr>) -> LogicalExpr {
	LogicalExpr::Optional {
		base: Box::new(base),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				json_is_array(LogicalExpr::Current),
				json_call("array::at", vec![LogicalExpr::Current, json_integer(index)]),
			)],
			otherwise,
		}))),
	}
}

/// The array index a step of a `#>>` path spells, as PostgreSQL reads one: optional leading
/// whitespace, an optional sign and decimal digits that fit a 32-bit integer.
fn json_path_index(step: &str) -> Option<i64> {
	let step = step.trim_start_matches(is_array_space);
	let digits = step.strip_prefix(['+', '-']).unwrap_or(step);
	if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
		return None;
	}
	step.parse::<i32>().ok().map(i64::from)
}

/// How many steps of one `#>>` path read their value twice.
///
/// A step that reaches the member named by its text on an object and the element it indexes on an
/// array reads both of them from the value in place, which evaluates the value twice. Each such
/// step doubles the expression of the steps before it, so a path takes only this many, and only
/// over a [place](is_json_place); the later ones, and every one over a value that is not a place,
/// evaluate the value once and copy it out whole.
pub(crate) const MAX_TWO_SIDED_STEPS: usize = 3;

/// Whether `expr` is a place: a chain of reads from the row, a parameter or an outer row, by a
/// literal key or index. A place can be evaluated any number of times to the same value, at the
/// cost of the reads alone, so a step may read it twice. A call, a subquery or any other
/// expression may be neither deterministic nor cheap, and is evaluated once.
fn is_json_place(expr: &LogicalExpr) -> bool {
	if matches!(expr, LogicalExpr::Field(_) | LogicalExpr::Doc | LogicalExpr::Param(_)) {
		true
	} else if let LogicalExpr::Access {
		base,
		..
	}
	| LogicalExpr::Last(base) = expr
	{
		is_json_place(base)
	} else if let LogicalExpr::Index {
		base,
		index,
	} = expr
	{
		is_json_place(base) && is_literal_index(index)
	} else if let LogicalExpr::Binary {
		left,
		op: BinaryOperator::NullCoalescing,
		right,
	} = expr
	{
		// The value of a step that reads both an object and an array.
		is_json_place(left) && is_json_place(right)
	} else {
		false
	}
}

/// Whether `index` is a literal or a range of literals.
fn is_literal_index(index: &LogicalExpr) -> bool {
	if matches!(index, LogicalExpr::Literal(_)) {
		true
	} else if let LogicalExpr::Binary {
		left,
		op: BinaryOperator::Range,
		right,
	} = index
	{
		matches!(**left, LogicalExpr::Literal(_)) && matches!(**right, LogicalExpr::Literal(_))
	} else {
		false
	}
}

/// One step of a `#>>` path. Every step is text: on an object it names a member, on an array it
/// is an index when it spells an integer, and on anything else it reaches nothing.
///
/// `two_sided_steps` counts the steps of the path so far that read their value twice.
pub(crate) fn json_path_step(
	base: LogicalExpr,
	step: &str,
	two_sided_steps: &mut usize,
) -> LogicalExpr {
	let Some(index) = json_path_index(step) else {
		return json_member(base, step);
	};
	if index >= 0 && index.to_string() == step {
		// The same text names the member of an object and the element of an array.
		return LogicalExpr::Index {
			base: Box::new(base),
			index: Box::new(json_integer(index)),
		};
	}
	if index >= -1 && *two_sided_steps < MAX_TWO_SIDED_STEPS && is_json_place(&base) {
		*two_sided_steps += 1;
		// At most one side reaches a value: a text index reads an object only, and the element
		// of an array is NONE for any other value.
		return LogicalExpr::Binary {
			left: Box::new(json_member(base.clone(), step)),
			op: BinaryOperator::NullCoalescing,
			right: Box::new(json_element(base, index)),
		};
	}
	json_element_or(base, index, Some(json_member(LogicalExpr::Current, step)))
}

/// `value` with NONE read as NULL. A member that is not there and a JSON null are both NULL.
pub(crate) fn absent_as_null(value: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(value),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
	}
}

/// The text `->>` and `#>>` give an extracted JSON value: NULL when the value is absent or null,
/// a string as itself, and anything else as its JSON text. `value` is evaluated once.
pub(crate) fn json_text(value: LogicalExpr) -> LogicalExpr {
	absent_as_null(LogicalExpr::Optional {
		base: Box::new(value),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				json_call("type::is_string", vec![LogicalExpr::Current]),
				LogicalExpr::Current,
			)],
			otherwise: Some(json_call("encoding::json::encode", vec![LogicalExpr::Current])),
		}))),
	})
}
/// Helper to create `(expr == NULL || expr == NONE)`.
pub fn is_null_expr(expr: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Binary {
			left: Box::new(expr.clone()),
			op: BinaryOperator::Equal,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
		}),
		op: BinaryOperator::Or,
		right: Box::new(LogicalExpr::Binary {
			left: Box::new(expr),
			op: BinaryOperator::Equal,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::None)),
		}),
	}
}

/// Helper to create `(expr != NULL && expr != NONE)`.
pub fn is_not_null_expr(expr: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(LogicalExpr::Binary {
			left: Box::new(expr.clone()),
			op: BinaryOperator::NotEqual,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
		}),
		op: BinaryOperator::And,
		right: Box::new(LogicalExpr::Binary {
			left: Box::new(expr),
			op: BinaryOperator::NotEqual,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::None)),
		}),
	}
}

/// Helper to create `(expr == 0)`.
pub fn is_zero_expr(expr: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(expr),
		op: BinaryOperator::Equal,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
	}
}

/// Helper to create `(expr == true)`.
pub fn is_true_expr(expr: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(expr),
		op: BinaryOperator::ExactEqual,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(true))),
	}
}

/// Helper to create `(expr == false)`.
pub fn is_false_expr(expr: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Binary {
		left: Box::new(expr),
		op: BinaryOperator::ExactEqual,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(false))),
	}
}

trait LogicalExprCombine {
	fn and(self, other: LogicalExpr) -> LogicalExpr;
	fn or(self, other: LogicalExpr) -> LogicalExpr;
}

impl LogicalExprCombine for LogicalExpr {
	fn and(self, other: LogicalExpr) -> LogicalExpr {
		LogicalExpr::Binary {
			left: Box::new(self),
			op: BinaryOperator::And,
			right: Box::new(other),
		}
	}
	fn or(self, other: LogicalExpr) -> LogicalExpr {
		LogicalExpr::Binary {
			left: Box::new(self),
			op: BinaryOperator::Or,
			right: Box::new(other),
		}
	}
}

/// Lowers `left ~ right`, `left ~* right` and their negations (`!~`, `!~*`, `NOT REGEXP`): NULL
/// when either operand is NULL, otherwise whether `left` matches the pattern `right`, ignoring
/// case when `case_insensitive`.
///
/// The `i` flag leads the pattern. A pattern written as a string literal gets it at plan time, and
/// then only `left` can be NULL, so it is evaluated once and matched as the current value. A
/// pattern known only at run time gets the flag by concatenation.
fn lower_regex_match(
	left: &BoundExpr,
	right: &BoundExpr,
	case_insensitive: bool,
	negate: bool,
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let l = lower_bound_expr(left, policy)?;
	let r = lower_bound_expr(right, policy)?;
	let matches = |subject: LogicalExpr, pattern: LogicalExpr| {
		let call = LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("string::matches".to_string()),
			args: vec![subject, pattern],
		}));
		if negate {
			LogicalExpr::Prefix {
				op: PrefixOperator::Not,
				expr: Box::new(call),
			}
		} else {
			call
		}
	};
	if matches!(right, BoundExpr::Literal(BoundLiteral::Null)) {
		Ok(LogicalExpr::Literal(LogicalLiteral::Null))
	} else if let BoundExpr::Literal(BoundLiteral::String(pattern)) = right {
		let pattern = if case_insensitive {
			Strand::from(format!("(?i){pattern}").as_str())
		} else {
			Strand::from(pattern.as_str())
		};
		Ok(LogicalExpr::Binary {
			left: Box::new(LogicalExpr::Optional {
				base: Box::new(l),
				then: Box::new(matches(
					LogicalExpr::Current,
					LogicalExpr::Literal(LogicalLiteral::String(pattern)),
				)),
			}),
			op: BinaryOperator::NullCoalescing,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Null)),
		})
	} else {
		let null_check = is_null_expr(l.clone()).or(is_null_expr(r.clone()));
		let pattern = if case_insensitive {
			LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("string::concat".to_string()),
				args: vec![LogicalExpr::Literal(LogicalLiteral::String(Strand::from("(?i)"))), r],
			}))
		} else {
			r
		};
		Ok(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(null_check, LogicalExpr::Literal(LogicalLiteral::Null))],
			otherwise: Some(matches(l, pattern)),
		})))
	}
}

/// The decimal scale for `AVG(arg)` when `arg` has an exact integer or numeric type, or `None`
/// for floating-point / untyped arguments that stay IEEE-754 floats.
///
/// PostgreSQL formats `AVG` of integer / numeric columns with at least 16 fractional digits;
/// MySQL formats `AVG` of exact numeric columns with `input_scale + 4` fractional digits.
fn avg_exact_scale(arg: &BoundExpr, dialect: SqlDialect) -> Option<u32> {
	let input_scale = if let BoundExpr::Column(col) = arg {
		if matches!(
			col.declared_type,
			crate::SqlType::Int2 | crate::SqlType::Int4 | crate::SqlType::Int8
		) {
			Some(0u32)
		} else if matches!(col.declared_type, crate::SqlType::Numeric) {
			Some(
				col.declared_sql
					.as_deref()
					.and_then(crate::declared_type::DeclaredSqlType::scale)
					.and_then(|s| u32::try_from(s).ok())
					.unwrap_or(0),
			)
		} else {
			None
		}
	} else if matches!(
		arg,
		BoundExpr::Literal(BoundLiteral::Integer(_) | BoundLiteral::Unsigned(_))
	) {
		Some(0)
	} else if let BoundExpr::Literal(BoundLiteral::Numeric(text)) = arg {
		let s = text.split_once('.').map_or(0, |(_, frac)| frac.len() as u32);
		Some(s)
	} else if let BoundExpr::Cast {
		target_type,
		..
	} = arg
	{
		let sql_type = crate::SqlType::from_name(target_type);
		if matches!(sql_type, crate::SqlType::Int2 | crate::SqlType::Int4 | crate::SqlType::Int8) {
			Some(0)
		} else if matches!(sql_type, crate::SqlType::Numeric) {
			let type_dialect = match dialect {
				SqlDialect::Postgres => {
					surrealdb_expr::expr::statements::define::SqlTypeDialect::PostgreSql
				}
				SqlDialect::MySql => {
					surrealdb_expr::expr::statements::define::SqlTypeDialect::MySql
				}
			};
			Some(
				crate::declared_type::DeclaredSqlType::parse(type_dialect, target_type)
					.ok()
					.and_then(|parsed| parsed.scale())
					.and_then(|s| u32::try_from(s).ok())
					.unwrap_or(0),
			)
		} else {
			None
		}
	} else {
		None
	}?;
	Some(match dialect {
		SqlDialect::Postgres => input_scale.max(16),
		SqlDialect::MySql => input_scale.saturating_add(4),
	})
}

/// Cast a non-null numeric operand to `bigdecimal` while passing `NULL` and `NONE` through.
fn cast_non_null_bigdecimal(expr: LogicalExpr) -> LogicalExpr {
	LogicalExpr::Optional {
		base: Box::new(expr),
		then: Box::new(LogicalExpr::Prefix {
			op: PrefixOperator::Cast(Kind::BigDecimal),
			expr: Box::new(LogicalExpr::Current),
		}),
	}
}

/// Quantise an exact `AVG` result to `scale` fractional digits (half away from zero, trailing
/// zeros preserved) via `sql::fit`.
fn fit_avg_decimal(expr: LogicalExpr, scale: u32, dialect: SqlDialect) -> LogicalExpr {
	let scaled = format!("numeric(65, {scale})");
	let d = match dialect {
		SqlDialect::Postgres => "postgresql",
		SqlDialect::MySql => "mysql",
	};
	call("sql::fit", vec![expr, string_literal(&scaled), string_literal(d)])
}

/// Lower a `BoundTarget` into a `LogicalField`.
pub fn lower_bound_target(
	target: &BoundTarget,
	policy: &DialectPolicy,
) -> Result<LogicalField, PlanError> {
	if target.is_wildcard {
		return Ok(LogicalField::All);
	}
	let expr = lower_stored(&target.expr, policy)?;
	let alias = match &target.alias {
		Some(a) => Some(OutputPath::field(a.clone())),
		None => match &target.expr {
			BoundExpr::Column(col) if col.column != "*" => {
				Some(OutputPath::field(col.column.clone()))
			}
			BoundExpr::FunctionCall {
				name,
				..
			} => Some(OutputPath::field(name.clone())),
			BoundExpr::UserVar(name) => Some(OutputPath::field(format!("@{name}"))),
			BoundExpr::SystemVar {
				name,
				is_global,
			} => {
				let prefix = if *is_global {
					"@@global."
				} else {
					"@@"
				};
				Some(OutputPath::field(format!("{prefix}{name}")))
			}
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
			| BoundExpr::Column(_) => None,
		},
	};
	Ok(LogicalField::user(expr, alias))
}

/// Lower a `BoundOrder` into one or more `LogicalOrder` items.
///
/// Handles dialect-specific NULL ordering:
/// - In SurrealDB: ASC has NULLs first, DESC has NULLs last.
/// - If `ASC NULLS LAST` requested (PG default): emit `(expr IS NULL) ASC, expr ASC`.
/// - If `DESC NULLS FIRST` requested (PG default): emit `(expr IS NULL) DESC, expr DESC`.
pub fn lower_bound_order(
	order: &BoundOrder,
	policy: &DialectPolicy,
) -> Result<Vec<LogicalOrder>, PlanError> {
	// The stored record ids of a table order as their keys do, so an `id` column and a link column
	// sort as stored.
	let value = match id_column(&order.expr).or_else(|| link_column(&order.expr)) {
		Some((col, _)) => lower_column_raw(col),
		// The untyped alternatives of a network compound are read as its network type, so text
		// the type refuses is refused whichever alternative a row takes.
		None if is_network(&order.expr) => lower_bound_expr(
			&crate::binder::pgsql::network_alternatives_as_network(order.expr.clone()),
			policy,
		)?,
		None => lower_bound_expr(&order.expr, policy)?,
	};
	// An enum column orders by the position of its labels in the declaration; a collated text
	// expression orders by its collation sort key.
	let value = match scalar_enum(&order.expr) {
		Some(reference) => rank(reference, value),
		// A network column orders by address, as PostgreSQL orders `inet` and `cidr`.
		None if is_network(&order.expr) => network_key(value),
		None => match super::collation::resolve_collation([&order.expr])? {
			Some(mode) => super::collation::wrap_key(mode, value),
			None => value,
		},
	};
	let direction = match order.direction {
		BoundOrderDirection::Asc => true,
		BoundOrderDirection::Desc => false,
	};
	// The test that puts the NULLs last or first, which a distance answers from its column rather
	// than from itself, so that it is computed once.
	let null_test = match super::vector_knn::null_probe(order, policy)? {
		Some(probe) => probe,
		None => is_null_expr(value.clone()),
	};

	if direction && !order.nulls_first {
		// ASC NULLS LAST: false (non-null) before true (null)
		Ok(vec![
			LogicalOrder {
				value: null_test,
				direction: true,
				collate: false,
				numeric: false,
			},
			LogicalOrder {
				value,
				direction: true,
				collate: false,
				numeric: false,
			},
		])
	} else if !direction && order.nulls_first {
		// DESC NULLS FIRST: true (null) before false (non-null)
		Ok(vec![
			LogicalOrder {
				value: null_test,
				direction: false,
				collate: false,
				numeric: false,
			},
			LogicalOrder {
				value,
				direction: false,
				collate: false,
				numeric: false,
			},
		])
	} else {
		Ok(vec![LogicalOrder {
			value,
			direction,
			collate: false,
			numeric: false,
		}])
	}
}

/// Check if a `BoundExpr` contains any aggregate function calls.
pub fn bound_expr_contains_aggregate(expr: &BoundExpr) -> bool {
	match expr {
		BoundExpr::FunctionCall {
			name,
			args,
			..
		} => {
			crate::functions::FunctionRegistry::is_bound_aggregate(name)
				|| args.iter().any(bound_expr_contains_aggregate)
		}
		BoundExpr::Binary {
			left,
			right,
			..
		} => bound_expr_contains_aggregate(left) || bound_expr_contains_aggregate(right),
		BoundExpr::Unary {
			expr,
			..
		} => bound_expr_contains_aggregate(expr),
		BoundExpr::Access {
			base,
			..
		} => bound_expr_contains_aggregate(base),
		BoundExpr::Between {
			expr,
			low,
			high,
			..
		} => {
			bound_expr_contains_aggregate(expr)
				|| bound_expr_contains_aggregate(low)
				|| bound_expr_contains_aggregate(high)
		}
		BoundExpr::InList {
			expr,
			list,
			..
		} => bound_expr_contains_aggregate(expr) || list.iter().any(bound_expr_contains_aggregate),
		BoundExpr::IsNull {
			expr,
			..
		} => bound_expr_contains_aggregate(expr),
		BoundExpr::Collate {
			expr,
			..
		} => bound_expr_contains_aggregate(expr),
		BoundExpr::Cast {
			expr,
			..
		} => bound_expr_contains_aggregate(expr),
		BoundExpr::Case {
			operand,
			branches,
			else_expr,
		} => {
			operand.as_ref().is_some_and(|op| bound_expr_contains_aggregate(op))
				|| branches.iter().any(|(c, v)| {
					bound_expr_contains_aggregate(c) || bound_expr_contains_aggregate(v)
				}) || else_expr.as_ref().is_some_and(|el| bound_expr_contains_aggregate(el))
		}
		BoundExpr::WindowFunction {
			args,
			..
		} => args.iter().any(bound_expr_contains_aggregate),
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Param {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_) => false,
	}
}

fn session_var_or(name: &str, fallback: LogicalExpr) -> LogicalExpr {
	let param = LogicalExpr::Param(Param::from(name.to_owned()));
	LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(is_not_null_expr(param.clone()), param)],
		otherwise: Some(fallback),
	}))
}

/// Format a byte count using PostgreSQL's `pg_size_pretty(bigint)` unit thresholds and
/// half-away-from-zero rounding (`bytes`, `kB`, `MB`, `GB`, `TB`, `PB`).
fn format_pg_size_pretty(bytes: i64) -> String {
	const LIMIT_BYTES: i128 = 10 * 1024;
	const LIMIT_SCALED: i128 = 20 * 1024 - 1;
	let mut size = i128::from(bytes);
	if size.abs() < LIMIT_BYTES {
		return format!("{size} bytes");
	}
	// Scale down in steps of 1024 with half-away-from-zero rounding (matching PG's `half_rounded`).
	let mut half_units = size / 512;
	for unit in ["kB", "MB", "GB", "TB"] {
		if half_units.abs() < LIMIT_SCALED {
			let rounded = if half_units >= 0 {
				(half_units + 1) / 2
			} else {
				(half_units - 1) / 2
			};
			return format!("{rounded} {unit}");
		}
		size = half_units / 2;
		half_units = size / 512;
	}
	let rounded = if half_units >= 0 {
		(half_units + 1) / 2
	} else {
		(half_units - 1) / 2
	};
	format!("{rounded} PB")
}

/// Lower PostgreSQL `pg_size_pretty(n)` with constant folding for integer literals and a
/// null-preserving runtime expression for dynamic inputs.
fn lower_pg_size_pretty(arg: LogicalExpr) -> LogicalExpr {
	if let LogicalExpr::Literal(LogicalLiteral::Integer(n)) = &arg {
		return LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
			format_pg_size_pretty(*n).as_str(),
		)));
	}
	if matches!(&arg, LogicalExpr::Literal(LogicalLiteral::Null | LogicalLiteral::None)) {
		return LogicalExpr::Literal(LogicalLiteral::Null);
	}
	let current_float = LogicalExpr::Prefix {
		op: PrefixOperator::Cast(Kind::Float),
		expr: Box::new(LogicalExpr::Current),
	};
	let abs_val = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("math::abs".to_owned()),
		args: vec![current_float.clone()],
	}));
	let scaled_str = |divisor: f64, suffix: &str| {
		let divided = if divisor == 1.0 {
			current_float.clone()
		} else {
			LogicalExpr::Binary {
				left: Box::new(current_float.clone()),
				op: BinaryOperator::Divide,
				right: Box::new(LogicalExpr::Literal(LogicalLiteral::Float(divisor))),
			}
		};
		let rounded = LogicalExpr::Prefix {
			op: PrefixOperator::Cast(Kind::Int),
			expr: Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("math::round".to_owned()),
				args: vec![divided],
			}))),
		};
		LogicalExpr::Binary {
			left: Box::new(LogicalExpr::Prefix {
				op: PrefixOperator::Cast(Kind::String),
				expr: Box::new(rounded),
			}),
			op: BinaryOperator::Add,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(suffix)))),
		}
	};
	let lt = |threshold: f64| LogicalExpr::Binary {
		left: Box::new(abs_val.clone()),
		op: BinaryOperator::LessThan,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::Float(threshold))),
	};
	// Match PostgreSQL's `pg_size_pretty` cutoffs: `< 10 * 1024` for bytes, and
	// `< 10240 * unit - unit / 2` for each subsequent binary unit.
	let body = LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![
			(lt(10_240.0), scaled_str(1.0, " bytes")),
			(lt(10_485_248.0), scaled_str(1024.0, " kB")),
			(lt(10_736_893_952.0), scaled_str(1_048_576.0, " MB")),
			(lt(10_994_579_406_848.0), scaled_str(1_073_741_824.0, " GB")),
			(lt(11_258_449_312_612_352.0), scaled_str(1_099_511_627_776.0, " TB")),
		],
		otherwise: Some(scaled_str(1_125_899_906_842_624.0, " PB")),
	}));
	LogicalExpr::Optional {
		base: Box::new(arg),
		then: Box::new(body),
	}
}

fn pg_guc_static_default(norm: &str) -> Option<&'static str> {
	match norm {
		"timezone" => Some("UTC"),
		"server_version" => Some("16.0-surrealdb"),
		"server_version_num" => Some("160000"),
		"server_encoding" => Some("UTF8"),
		"client_encoding" => Some("UTF8"),
		"datestyle" => Some("ISO, MDY"),
		"integer_datetimes" => Some("on"),
		"standard_conforming_strings" => Some("on"),
		"application_name" => Some(""),
		"search_path" => Some("\"$user\", public"),
		"extra_float_digits" => Some("1"),
		"bytea_output" => Some("hex"),
		"intervalstyle" => Some("postgres"),
		"is_superuser" => Some("on"),
		"session_authorization" => Some("root"),
		_ => None,
	}
}

/// Read the PostgreSQL session `timezone` GUC from `$__sql_pg_gucs`, falling back to `'UTC'`
/// when unset (e.g. standalone queries outside a pgwire session).
pub(super) fn pg_session_timezone() -> LogicalExpr {
	let gucs = LogicalExpr::Param(Param::from(session_vars::PG_GUCS.to_owned()));
	let lookup = LogicalExpr::Index {
		base: Box::new(gucs.clone()),
		index: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("timezone")))),
	};
	LogicalExpr::Binary {
		left: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(is_not_null_expr(gucs), lookup)],
			otherwise: Some(LogicalExpr::Literal(LogicalLiteral::None)),
		}))),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from("UTC")))),
	}
}

fn lower_current_setting(
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if args.is_empty() {
		return Err(PlanError::UnsupportedExpression(
			"current_setting requires at least one argument".into(),
		));
	}
	// `current_setting` is STRICT: any NULL literal argument yields NULL.
	if matches!(args[0], BoundExpr::Literal(BoundLiteral::Null))
		|| args.get(1).is_some_and(|a| matches!(a, BoundExpr::Literal(BoundLiteral::Null)))
	{
		return Ok(LogicalExpr::Literal(LogicalLiteral::Null));
	}

	let gucs_param = LogicalExpr::Param(Param::from(session_vars::PG_GUCS.to_owned()));
	let gucs_present = is_not_null_expr(gucs_param.clone());

	let missing_branch = |raw_name_expr: LogicalExpr| -> Result<LogicalExpr, PlanError> {
		let throw_expr = if let LogicalExpr::Literal(LogicalLiteral::String(s)) = &raw_name_expr {
			LogicalExpr::Throw(Box::new(LogicalExpr::Literal(LogicalLiteral::String(
				Strand::from(format!("unrecognized configuration parameter \"{}\"", s.as_str())),
			))))
		} else {
			LogicalExpr::Throw(Box::new(LogicalExpr::Call(Box::new(LogicalCall {
				receiver: Function::Normal("string::concat".to_string()),
				args: vec![
					LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
						"unrecognized configuration parameter \"",
					))),
					raw_name_expr,
					LogicalExpr::Literal(LogicalLiteral::String(Strand::from("\""))),
				],
			}))))
		};
		match args.get(1) {
			None => Ok(throw_expr),
			Some(BoundExpr::Literal(BoundLiteral::Boolean(true))) => {
				Ok(LogicalExpr::Literal(LogicalLiteral::Null))
			}
			Some(BoundExpr::Literal(BoundLiteral::Boolean(false))) => Ok(throw_expr),
			Some(missing_ok_arg) => {
				let missing_ok = lower_bound_expr(missing_ok_arg, policy)?;
				Ok(LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![
						(
							LogicalExpr::Binary {
								left: Box::new(missing_ok.clone()),
								op: BinaryOperator::Equal,
								right: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(true))),
							},
							LogicalExpr::Literal(LogicalLiteral::Null),
						),
						(is_null_expr(missing_ok), LogicalExpr::Literal(LogicalLiteral::Null)),
					],
					otherwise: Some(throw_expr),
				})))
			}
		}
	};

	if let BoundExpr::Literal(BoundLiteral::String(raw_name)) = &args[0] {
		let lower = raw_name.trim().to_ascii_lowercase();
		let norm = match lower.as_str() {
			"timezone" | "time zone" => "timezone",
			"names" => "client_encoding",
			other => other,
		};
		let lookup = LogicalExpr::Index {
			base: Box::new(gucs_param),
			index: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(norm)))),
		};
		let missing = missing_branch(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
			raw_name.as_str(),
		))))?;
		let when_present = LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(is_not_null_expr(lookup.clone()), lookup)],
			otherwise: Some(missing.clone()),
		}));
		let when_absent = match pg_guc_static_default(norm) {
			Some(val) => LogicalExpr::Literal(LogicalLiteral::String(Strand::from(val))),
			None => missing,
		};
		return Ok(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(gucs_present, when_present)],
			otherwise: Some(when_absent),
		})));
	}

	// Dynamic parameter name (e.g. bound parameter or column).
	let raw_name = lower_bound_expr(&args[0], policy)?;
	let trimmed_lower = LogicalExpr::Call(Box::new(LogicalCall {
		receiver: Function::Normal("string::lowercase".to_string()),
		args: vec![LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal("string::trim".to_string()),
			args: vec![LogicalExpr::Current],
		}))],
	}));
	let norm_key = LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![
			(
				LogicalExpr::Binary {
					left: Box::new(trimmed_lower.clone()),
					op: BinaryOperator::Equal,
					right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
						"time zone",
					)))),
				},
				LogicalExpr::Literal(LogicalLiteral::String(Strand::from("timezone"))),
			),
			(
				LogicalExpr::Binary {
					left: Box::new(trimmed_lower.clone()),
					op: BinaryOperator::Equal,
					right: Box::new(LogicalExpr::Literal(LogicalLiteral::String(Strand::from(
						"names",
					)))),
				},
				LogicalExpr::Literal(LogicalLiteral::String(Strand::from("client_encoding"))),
			),
		],
		otherwise: Some(trimmed_lower),
	}));
	let lookup = LogicalExpr::Index {
		base: Box::new(gucs_param),
		index: Box::new(norm_key),
	};
	let missing = missing_branch(LogicalExpr::Current)?;
	let resolve_with_current = LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![(
			LogicalExpr::Binary {
				left: Box::new(gucs_present),
				op: BinaryOperator::And,
				right: Box::new(is_not_null_expr(lookup.clone())),
			},
			lookup,
		)],
		otherwise: Some(missing),
	}));
	Ok(LogicalExpr::Optional {
		base: Box::new(raw_name),
		then: Box::new(resolve_with_current),
	})
}

fn lower_system_var(
	name: &str,
	is_global: bool,
	_policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	if !is_global {
		if name.eq_ignore_ascii_case("sql_mode") {
			let default_mode = match mysql_system_variable(name) {
				Some(SystemVariable::Text(value)) => value,
				_ => "",
			};
			return Ok(session_var_or(
				session_vars::MYSQL_SQL_MODE,
				LogicalExpr::Literal(LogicalLiteral::String(Strand::from(default_mode))),
			));
		}
		if name.eq_ignore_ascii_case("innodb_lock_wait_timeout") {
			let default_timeout = match mysql_system_variable(name) {
				Some(SystemVariable::Int(value)) => value,
				_ => 50,
			};
			return Ok(session_var_or(
				session_vars::MYSQL_LOCK_WAIT_TIMEOUT,
				LogicalExpr::Literal(LogicalLiteral::Integer(default_timeout)),
			));
		}
		if name.eq_ignore_ascii_case("foreign_key_checks") {
			let param =
				LogicalExpr::Param(Param::from(session_vars::MYSQL_FOREIGN_KEY_CHECKS.to_owned()));
			return Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(
					LogicalExpr::Binary {
						left: Box::new(param),
						op: BinaryOperator::Equal,
						right: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(false))),
					},
					LogicalExpr::Literal(LogicalLiteral::Integer(0)),
				)],
				otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Integer(1))),
			})));
		}
		if name.eq_ignore_ascii_case("autocommit") {
			let param = LogicalExpr::Param(Param::from(session_vars::MYSQL_AUTOCOMMIT.to_owned()));
			return Ok(LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(
					LogicalExpr::Binary {
						left: Box::new(param),
						op: BinaryOperator::Equal,
						right: Box::new(LogicalExpr::Literal(LogicalLiteral::Bool(false))),
					},
					LogicalExpr::Literal(LogicalLiteral::Integer(0)),
				)],
				otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Integer(1))),
			})));
		}
	}
	let literal = match mysql_system_variable(name) {
		Some(SystemVariable::Int(value)) => LogicalLiteral::Integer(value),
		Some(SystemVariable::Flag(on)) => LogicalLiteral::Integer(i64::from(on)),
		Some(SystemVariable::Text(value)) => LogicalLiteral::String(Strand::from(value)),
		None => LogicalLiteral::Null,
	};
	Ok(LogicalExpr::Literal(literal))
}

fn current_item(index: i64) -> LogicalExpr {
	LogicalExpr::Index {
		base: Box::new(LogicalExpr::Current),
		index: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(index))),
	}
}

fn sql_membership(value: LogicalExpr, items: LogicalExpr, negated: bool) -> LogicalExpr {
	let inside = |value| LogicalExpr::Binary {
		left: Box::new(value),
		op: BinaryOperator::Inside,
		right: Box::new(current_item(1)),
	};
	LogicalExpr::Optional {
		base: Box::new(LogicalExpr::Array(vec![value, items])),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![
				(
					equal(current_item(1), LogicalExpr::Array(Vec::new())),
					LogicalExpr::Literal(LogicalLiteral::Bool(negated)),
				),
				(is_null_expr(current_item(0)), LogicalExpr::Literal(LogicalLiteral::Null)),
				(inside(current_item(0)), LogicalExpr::Literal(LogicalLiteral::Bool(!negated))),
				(
					inside(LogicalExpr::Literal(LogicalLiteral::Null))
						.or(inside(LogicalExpr::Literal(LogicalLiteral::None))),
					LogicalExpr::Literal(LogicalLiteral::Null),
				),
			],
			otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Bool(negated))),
		}))),
	}
}

/// `value <op> ANY|ALL (items)` for `=` (`equal`) or `<>`, three-valued as PostgreSQL has it, with
/// `value` and `items` each evaluated once.
///
/// `= ANY` and `<> ALL` look for an item equal to `value`; `= ALL` and `<> ANY` look for a
/// non-NULL item that differs from it. Finding one decides the result (`= ANY` true, `<> ALL`
/// false, `= ALL` false, `<> ANY` true). An empty array decides it the other way (`ALL` true,
/// `ANY` false). Otherwise the result is NULL when `items` is not an array, when `value` is NULL,
/// or when `items` holds a NULL, and the answer of finding nothing in the remaining cases.
fn sql_quantified(value: LogicalExpr, items: LogicalExpr, is_eq: bool, all: bool) -> LogicalExpr {
	let null = || LogicalExpr::Literal(LogicalLiteral::Null);
	let boolean = |value| LogicalExpr::Literal(LogicalLiteral::Bool(value));
	let inside = |value| LogicalExpr::Binary {
		left: Box::new(value),
		op: BinaryOperator::Inside,
		right: Box::new(current_item(1)),
	};
	let call = |name: &str, args| {
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal(name.to_string()),
			args,
		}))
	};
	// The witness is an item equal to `value` for `= ANY` and `<> ALL`, and a non-NULL item that
	// differs from it for `= ALL` and `<> ANY`.
	let looks_for_equal = is_eq != all;
	let found = if looks_for_equal {
		inside(current_item(0))
	} else {
		LogicalExpr::Binary {
			left: Box::new(call(
				"array::len",
				vec![call(
					"array::complement",
					vec![
						current_item(1),
						LogicalExpr::Array(vec![
							current_item(0),
							null(),
							LogicalExpr::Literal(LogicalLiteral::None),
						]),
					],
				)],
			)),
			op: BinaryOperator::MoreThan,
			right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(0))),
		}
	};
	// Whether the quantified comparison is true when a witness is found.
	let on_found = if looks_for_equal {
		is_eq
	} else {
		!is_eq
	};
	LogicalExpr::Optional {
		base: Box::new(LogicalExpr::Array(vec![value, items])),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![
				(
					LogicalExpr::Prefix {
						op: PrefixOperator::Not,
						expr: Box::new(call("type::is_array", vec![current_item(1)])),
					},
					null(),
				),
				(equal(current_item(1), LogicalExpr::Array(Vec::new())), boolean(all)),
				(is_null_expr(current_item(0)), null()),
				(found, boolean(on_found)),
				(inside(null()).or(inside(LogicalExpr::Literal(LogicalLiteral::None))), null()),
			],
			otherwise: Some(boolean(!on_found)),
		}))),
	}
}

fn sql_between(
	value: LogicalExpr,
	low: LogicalExpr,
	high: LogicalExpr,
	negated: bool,
) -> LogicalExpr {
	let comparison = |op, bound: i64| {
		LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				is_null_expr(current_item(0)).or(is_null_expr(current_item(bound))),
				LogicalExpr::Literal(LogicalLiteral::Null),
			)],
			otherwise: Some(LogicalExpr::Binary {
				left: Box::new(current_item(0)),
				op,
				right: Box::new(current_item(bound)),
			}),
		}))
	};
	let ge = comparison(BinaryOperator::MoreThanEqual, 1);
	let le = comparison(BinaryOperator::LessThanEqual, 2);
	LogicalExpr::Optional {
		base: Box::new(LogicalExpr::Array(vec![value, low, high])),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![
				(
					is_false_expr(ge.clone()).or(is_false_expr(le.clone())),
					LogicalExpr::Literal(LogicalLiteral::Bool(negated)),
				),
				(
					is_true_expr(ge).and(is_true_expr(le)),
					LogicalExpr::Literal(LogicalLiteral::Bool(!negated)),
				),
			],
			otherwise: Some(LogicalExpr::Literal(LogicalLiteral::Null)),
		}))),
	}
}

/// Normalize a PostgreSQL `regclass` sequence name literal (`'public.s'`, `'"public"."s"'`,
/// `'"orders.id"'`, `'s'`) to the engine sequence name.
pub(crate) fn normalize_pg_sequence_literal(raw: &str) -> String {
	let trimmed = raw.trim();
	let rest = if let Some(after) = trimmed.strip_prefix("\"public\".") {
		after
	} else if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("public.") {
		&trimmed[7..]
	} else {
		trimmed
	};
	if let Some(inner) = rest.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
		inner.replace("\"\"", "\"")
	} else {
		rest.to_owned()
	}
}

/// The bounds of one sequence that `CREATE SEQUENCE` bounded or made descending, as the binder
/// passes them in a trailing [`crate::catalog::SEQUENCE_BOUNDS_FN`] argument.
struct SequenceBounds<'a> {
	name: &'a str,
	min: i64,
	max: i64,
	cycle: bool,
	increment: i64,
}

/// The `nextval` or `currval` (`target_fn`, the engine's function) of the bounded sequence `seq`,
/// written `shown`, as a write's value draws it: the values follow the bounds as they do in a
/// query ([`bounded_sequence_call`]). `None` for a sequence that is not bounded.
pub(crate) fn bounded_sequence_draw(
	target_fn: &str,
	seq: &crate::catalog::SequenceInfo,
	shown: &str,
) -> Option<LogicalExpr> {
	seq.is_bounded().then(|| {
		bounded_sequence_call(
			target_fn,
			LogicalExpr::Literal(LogicalLiteral::String(Strand::from(seq.name.as_str()))),
			Vec::new(),
			&SequenceBounds {
				name: &seq.name,
				min: seq.min_value,
				max: seq.max_value,
				cycle: seq.cycle,
				increment: seq.increment,
			},
			shown,
		)
	})
}

/// `args` without the trailing bounds argument, and the bounds it holds.
fn split_sequence_bounds(args: &[BoundExpr]) -> (&[BoundExpr], Vec<SequenceBounds<'_>>) {
	let Some((
		BoundExpr::FunctionCall {
			name,
			args: bounds,
			..
		},
		rest,
	)) = args.split_last()
	else {
		return (args, Vec::new());
	};
	if name != crate::catalog::SEQUENCE_BOUNDS_FN {
		return (args, Vec::new());
	}
	let parsed = bounds
		.chunks_exact(5)
		.filter_map(|chunk| match chunk {
			[
				BoundExpr::Literal(BoundLiteral::String(name)),
				BoundExpr::Literal(BoundLiteral::Integer(min)),
				BoundExpr::Literal(BoundLiteral::Integer(max)),
				BoundExpr::Literal(BoundLiteral::Boolean(cycle)),
				BoundExpr::Literal(BoundLiteral::Integer(increment)),
			] => Some(SequenceBounds {
				name: name.as_str(),
				min: *min,
				max: *max,
				cycle: *cycle,
				increment: *increment,
			}),
			_ => None,
		})
		.collect();
	(rest, parsed)
}

/// The call of the sequence function `target_fn` on the sequence `name` (shown to a client as
/// `shown`), whose values lie between `bound.min` and `bound.max` and are `bound.increment` apart.
///
/// The engine's sequence is a counter that counts up by the size of the increment
/// (`lower::ddl::user_sequence`). An ascending sequence's values are the counter's; a descending
/// sequence's are the counter's bitwise complement (`-1 - counter`), which reverses the order and
/// maps every `i64` onto another, so the counter counts up while the values count down. In the
/// counter's terms every sequence counts up, between the counter's bounds: `MINVALUE` and
/// `MAXVALUE` ascending, the complements of `MAXVALUE` and `MINVALUE` descending.
///
/// A counter `nextval` draws past its upper bound is refused with PostgreSQL's error and given
/// back (the next draw draws it again, so a raised bound continues where the sequence stopped),
/// or, for a `CYCLE` sequence, wraps to the lower bound (`MINVALUE` ascending, `MAXVALUE`
/// descending) and counts on from there: the value is a function of the counter alone, so
/// concurrent draws never answer one value twice and `currval` reads the value `nextval`
/// answered. `setval` refuses a value outside the bounds.
fn bounded_sequence_call(
	target_fn: &str,
	name: LogicalExpr,
	extra_args: Vec<LogicalExpr>,
	bound: &SequenceBounds<'_>,
	shown: &str,
) -> LogicalExpr {
	let int = |n: i64| LogicalExpr::Literal(LogicalLiteral::Integer(n));
	let text = |t: String| LogicalExpr::Literal(LogicalLiteral::String(Strand::from(t)));
	let binary = |left: LogicalExpr, op: BinaryOperator, right: LogicalExpr| LogicalExpr::Binary {
		left: Box::new(left),
		op,
		right: Box::new(right),
	};
	// `body` applied to the one value `value` evaluates to, read in it as the current value.
	let with_value = |value: LogicalExpr, body: LogicalExpr| {
		call(
			"array::first",
			vec![LogicalExpr::Broadcast {
				base: Box::new(LogicalExpr::Array(vec![value])),
				body: Box::new(body),
				flatten: false,
			}],
		)
	};
	let descends = bound.increment < 0;
	// The counter's step, which `CREATE SEQUENCE` keeps within `i64`.
	let step = bound.increment.checked_abs().unwrap_or(i64::MAX).max(1);
	// The complement maps a value onto its counter and a counter onto its value.
	let flip = |e: LogicalExpr| {
		if descends {
			binary(int(-1), BinaryOperator::Subtract, e)
		} else {
			e
		}
	};
	let (low, high) = if descends {
		(!bound.max, !bound.min)
	} else {
		(bound.min, bound.max)
	};
	let past_high = binary(LogicalExpr::Current, BinaryOperator::MoreThan, int(high));
	// The counter the current counter stands for once it is past the upper bound: the `k`th
	// counter past it stands for the `k`th of the counters from the lower bound, a step apart,
	// counted round the `period` of the counters between the bounds.
	let wrapped = bound.cycle.then(|| {
		let span = i128::from(high) - i128::from(low);
		let period = (span / i128::from(step) + 1) * i128::from(step);
		// How far past the upper bound, rounded down to a whole number of steps.
		let past = binary(
			binary(LogicalExpr::Current, BinaryOperator::Subtract, int(high)),
			BinaryOperator::Subtract,
			int(1),
		);
		let mut offset = if step == 1 {
			past
		} else {
			binary(
				past.clone(),
				BinaryOperator::Subtract,
				binary(past, BinaryOperator::Remainder, int(step)),
			)
		};
		// A period beyond `i64` is never wrapped round: the counter stops at `i64::MAX`.
		if let Ok(period) = i64::try_from(period) {
			offset = binary(offset, BinaryOperator::Remainder, int(period));
		}
		binary(int(low), BinaryOperator::Add, offset)
	});
	match target_fn {
		"sequence::nextval" => {
			let past = wrapped.unwrap_or_else(|| {
				let (which, limit) = if descends {
					("minimum", bound.min)
				} else {
					("maximum", bound.max)
				};
				LogicalExpr::Array(vec![
					call(
						"sequence::setval",
						vec![
							name.clone(),
							LogicalExpr::Current,
							LogicalExpr::Literal(LogicalLiteral::Bool(false)),
						],
					),
					LogicalExpr::Throw(Box::new(text(format!(
						"nextval: reached {which} value of sequence \"{shown}\" ({limit})"
					)))),
				])
			});
			flip(with_value(
				call(target_fn, vec![name]),
				LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![(past_high, past)],
					otherwise: Some(LogicalExpr::Current),
				})),
			))
		}
		// The counter is past the upper bound only after a `nextval` refused it, whose counter
		// the session keeps; the last value the sequence answered is the one a step before.
		"sequence::currval" => flip(with_value(
			call(target_fn, vec![name]),
			LogicalExpr::If(Box::new(LogicalIf {
				branches: vec![(
					past_high,
					wrapped.unwrap_or_else(|| {
						binary(LogicalExpr::Current, BinaryOperator::Subtract, int(step))
					}),
				)],
				otherwise: Some(LogicalExpr::Current),
			})),
		)),
		// The value and `is_called` are evaluated once, ahead of the check, as one array the
		// check reads by position: an argument read by the check's own body would be read with
		// the array as its current value.
		"sequence::setval" => {
			if extra_args.is_empty() {
				return call(target_fn, vec![name]);
			}
			let count = extra_args.len() as i64;
			let value = current_item(0);
			let out_of_bounds = binary(
				call("type::is_number", vec![value.clone()]),
				BinaryOperator::And,
				binary(
					binary(value.clone(), BinaryOperator::LessThan, int(bound.min)),
					BinaryOperator::Or,
					binary(value.clone(), BinaryOperator::MoreThan, int(bound.max)),
				),
			);
			let refusal = LogicalExpr::Throw(Box::new(call(
				"string::concat",
				vec![
					text("setval: value ".to_owned()),
					LogicalExpr::Prefix {
						op: PrefixOperator::Cast(Kind::String),
						expr: Box::new(value),
					},
					text(format!(
						" is out of bounds for sequence \"{shown}\" ({}..{})",
						bound.min, bound.max
					)),
				],
			)));
			let mut set_args = vec![name, flip(current_item(0))];
			set_args.extend((1..count).map(current_item));
			with_value(
				LogicalExpr::Array(extra_args),
				LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![(out_of_bounds, refusal)],
					otherwise: Some(flip(call(target_fn, set_args))),
				})),
			)
		}
		_ => {
			let mut call_args = vec![name];
			call_args.extend(extra_args);
			call(target_fn, call_args)
		}
	}
}

/// Lower PostgreSQL `lastval()`: the `currval` of the sequence `nextval` was last called on in the
/// session. While `CREATE SEQUENCE` bounded some sequence the binder passes their bounds as the
/// call's one argument, and the call reads the name of that sequence (`sequence::last_sequence`,
/// which refuses as `lastval` does while no `nextval` was called) and answers the `currval` of a
/// bounded one as [`bounded_sequence_call`] derives it from the counter; the session's value of
/// any other sequence is its value.
fn lower_pg_lastval(args: &[BoundExpr]) -> LogicalExpr {
	let lastval = call("sequence::lastval", Vec::new());
	let (_, bounds) = split_sequence_bounds(args);
	if bounds.is_empty() {
		return lastval;
	}
	let branches = bounds
		.iter()
		.map(|bound| {
			let name = LogicalExpr::Literal(LogicalLiteral::String(Strand::from(bound.name)));
			let is_bounded = LogicalExpr::Binary {
				left: Box::new(LogicalExpr::Current),
				op: BinaryOperator::Equal,
				right: Box::new(name.clone()),
			};
			let value =
				bounded_sequence_call("sequence::currval", name, Vec::new(), bound, bound.name);
			(is_bounded, value)
		})
		.collect();
	LogicalExpr::Optional {
		base: Box::new(call("sequence::last_sequence", Vec::new())),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches,
			otherwise: Some(lastval),
		}))),
	}
}

/// Extract a literal string from a sequence name argument, unwrapping an outer `::regclass` cast.
fn sequence_name_literal(expr: &BoundExpr) -> Option<&str> {
	if let BoundExpr::Literal(BoundLiteral::String(s)) = expr {
		return Some(s.as_str());
	}
	if let BoundExpr::Cast {
		expr: inner,
		target_type,
	} = expr
		&& (target_type.eq_ignore_ascii_case("regclass")
			|| target_type.eq_ignore_ascii_case("pg_catalog.regclass")
			|| target_type.eq_ignore_ascii_case("text"))
	{
		return sequence_name_literal(inner);
	}
	None
}

/// Lower PostgreSQL `nextval`, `currval`, or `setval` into the matching `sequence::*` builtin.
///
/// Constant sequence names strip `public.` and outer double-quotes at plan time. Dynamic names
/// (such as `pg_get_serial_sequence('t', 'id')` or `$1`) are evaluated once via `Optional`,
/// return `NULL` when nullish (PostgreSQL STRICT semantics), and strip outer `"` / `public.` at
/// runtime. A sequence `CREATE SEQUENCE` bounded follows its bounds whether it is named by a
/// constant or by a dynamic name, which selects the bounds of the sequence it resolves to.
fn lower_pg_sequence_call(
	target_fn: &str,
	args: &[BoundExpr],
	policy: &DialectPolicy,
) -> Result<LogicalExpr, PlanError> {
	let (seq_arg, alias_pairs): (&BoundExpr, Vec<(&str, &str)>) = if let BoundExpr::FunctionCall {
		name,
		args: inner_args,
		..
	} = &args[0]
		&& name == "__sql_resolve_sequence"
		&& !inner_args.is_empty()
	{
		let mut pairs = Vec::with_capacity(inner_args.len() / 2);
		for pair in inner_args[1..].chunks_exact(2) {
			if let (
				BoundExpr::Literal(BoundLiteral::String(vis)),
				BoundExpr::Literal(BoundLiteral::String(eng)),
			) = (&pair[0], &pair[1])
			{
				pairs.push((vis.as_str(), eng.as_str()));
			}
		}
		(&inner_args[0], pairs)
	} else {
		(&args[0], Vec::new())
	};
	let (args, bounds) = split_sequence_bounds(args);
	let mut extra_args = Vec::with_capacity(args.len().saturating_sub(1));
	for arg in &args[1..] {
		extra_args.push(lower_bound_expr(arg, policy)?);
	}
	if let Some(lit) = sequence_name_literal(seq_arg) {
		let normalized = normalize_pg_sequence_literal(lit);
		let resolved = alias_pairs
			.iter()
			.find(|(vis, _)| *vis == normalized)
			.map_or_else(|| normalized.clone(), |(_, eng)| (*eng).to_owned());
		let bound = bounds.iter().find(|bound| bound.name == resolved);
		let name = LogicalExpr::Literal(LogicalLiteral::String(Strand::from(resolved.as_str())));
		return Ok(match bound {
			Some(bound) => bounded_sequence_call(target_fn, name, extra_args, bound, &normalized),
			None => {
				let mut call_args = Vec::with_capacity(1 + extra_args.len());
				call_args.push(name);
				call_args.extend(extra_args);
				call(target_fn, call_args)
			}
		});
	}
	let raw_seq = lower_bound_expr(seq_arg, policy)?;
	let s = current_item(0);
	let str_lit = |t: &str| LogicalExpr::Literal(LogicalLiteral::String(Strand::from(t)));
	let no_schema = LogicalExpr::If(Box::new(LogicalIf {
		branches: vec![
			(
				call("string::starts_with", vec![s.clone(), str_lit("public.")]),
				call(
					"string::slice",
					vec![s.clone(), LogicalExpr::Literal(LogicalLiteral::Integer(7))],
				),
			),
			(
				call("string::starts_with", vec![s.clone(), str_lit("\"public\".")]),
				call(
					"string::slice",
					vec![s.clone(), LogicalExpr::Literal(LogicalLiteral::Integer(9))],
				),
			),
		],
		otherwise: Some(s),
	}));
	let unquoted = LogicalExpr::Optional {
		base: Box::new(no_schema),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(
				LogicalExpr::Binary {
					left: Box::new(call(
						"string::starts_with",
						vec![LogicalExpr::Current, str_lit("\"")],
					)),
					op: BinaryOperator::And,
					right: Box::new(call(
						"string::ends_with",
						vec![LogicalExpr::Current, str_lit("\"")],
					)),
				},
				call(
					"string::replace",
					vec![
						call(
							"string::slice",
							vec![
								LogicalExpr::Current,
								LogicalExpr::Literal(LogicalLiteral::Integer(1)),
								LogicalExpr::Binary {
									left: Box::new(call("string::len", vec![LogicalExpr::Current])),
									op: BinaryOperator::Subtract,
									right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(
										1,
									))),
								},
							],
						),
						str_lit("\"\""),
						str_lit("\""),
					],
				),
			)],
			otherwise: Some(LogicalExpr::Current),
		}))),
	};
	let resolved_seq = if alias_pairs.is_empty() {
		unquoted
	} else {
		let keys: Vec<LogicalExpr> = alias_pairs.iter().map(|(vis, _)| str_lit(vis)).collect();
		let vals: Vec<LogicalExpr> = alias_pairs.iter().map(|(_, eng)| str_lit(eng)).collect();
		let find_idx =
			call("array::find_index", vec![LogicalExpr::Array(keys), LogicalExpr::Current]);
		LogicalExpr::Optional {
			base: Box::new(unquoted),
			then: Box::new(LogicalExpr::Optional {
				base: Box::new(LogicalExpr::Array(vec![LogicalExpr::Current, find_idx])),
				then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
					branches: vec![(
						is_not_null_expr(current_item(1)),
						call("array::at", vec![LogicalExpr::Array(vals), current_item(1)]),
					)],
					otherwise: Some(current_item(0)),
				}))),
			}),
		}
	};
	let extra_count = extra_args.len() as i64;
	let drawn = if bounds.is_empty() {
		let mut call_args = Vec::with_capacity(1 + extra_args.len());
		call_args.push(resolved_seq);
		call_args.extend((1..=extra_count).map(current_item));
		LogicalExpr::Call(Box::new(LogicalCall {
			receiver: Function::Normal(target_fn.to_string()),
			args: call_args,
		}))
	} else {
		// The name is resolved once and compared with each bounded sequence, whose call follows
		// its bounds as the call of a literal name does; any other name is drawn unbounded.
		let mut resolved_items = Vec::with_capacity(1 + extra_args.len());
		resolved_items.push(resolved_seq);
		resolved_items.extend((1..=extra_count).map(current_item));
		let branches = bounds
			.iter()
			.map(|bound| {
				let shown = alias_pairs
					.iter()
					.find(|(_, eng)| *eng == bound.name)
					.map_or(bound.name, |(vis, _)| *vis);
				let is_bounded = LogicalExpr::Binary {
					left: Box::new(current_item(0)),
					op: BinaryOperator::Equal,
					right: Box::new(str_lit(bound.name)),
				};
				let drawn = bounded_sequence_call(
					target_fn,
					str_lit(bound.name),
					(1..=extra_count).map(current_item).collect(),
					bound,
					shown,
				);
				(is_bounded, drawn)
			})
			.collect();
		let mut call_args = Vec::with_capacity(1 + extra_args.len());
		call_args.push(current_item(0));
		call_args.extend((1..=extra_count).map(current_item));
		LogicalExpr::Optional {
			base: Box::new(LogicalExpr::Array(resolved_items)),
			then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
				branches,
				otherwise: Some(call(target_fn, call_args)),
			}))),
		}
	};
	let mut base_items = Vec::with_capacity(1 + extra_args.len());
	base_items.push(raw_seq);
	base_items.extend(extra_args);
	let any_null = (0..base_items.len())
		.map(|i| is_null_expr(current_item(i as i64)))
		.reduce(LogicalExpr::or)
		.expect("at least one argument");
	Ok(LogicalExpr::Optional {
		base: Box::new(LogicalExpr::Array(base_items)),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches: vec![(any_null, LogicalExpr::Literal(LogicalLiteral::Null))],
			otherwise: Some(drawn),
		}))),
	})
}

/// The PostgreSQL types a catalog value can name: `(oid, typname, format_type name)`.
const PG_TYPES: &[(i64, &str, &str)] = &[
	(16, "bool", "boolean"),
	(17, "bytea", "bytea"),
	(18, "char", "char"),
	(19, "name", "name"),
	(20, "int8", "bigint"),
	(21, "int2", "smallint"),
	(23, "int4", "integer"),
	(25, "text", "text"),
	(26, "oid", "oid"),
	(114, "json", "json"),
	(700, "float4", "real"),
	(701, "float8", "double precision"),
	(1042, "bpchar", "character"),
	(1043, "varchar", "character varying"),
	(1082, "date", "date"),
	(1083, "time", "time without time zone"),
	(1114, "timestamp", "timestamp without time zone"),
	(1184, "timestamptz", "timestamp with time zone"),
	(1186, "interval", "interval"),
	(1266, "timetz", "time with time zone"),
	(1700, "numeric", "numeric"),
	(2950, "uuid", "uuid"),
	(3802, "jsonb", "jsonb"),
	(199, "_json", "json[]"),
	(1000, "_bool", "boolean[]"),
	(1001, "_bytea", "bytea[]"),
	(1005, "_int2", "smallint[]"),
	(1007, "_int4", "integer[]"),
	(1014, "_bpchar", "character[]"),
	(1016, "_int8", "bigint[]"),
	(1009, "_text", "text[]"),
	(1015, "_varchar", "character varying[]"),
	(1021, "_float4", "real[]"),
	(1022, "_float8", "double precision[]"),
	(1115, "_timestamp", "timestamp without time zone[]"),
	(1182, "_date", "date[]"),
	(1183, "_time", "time without time zone[]"),
	(1185, "_timestamptz", "timestamp with time zone[]"),
	(1187, "_interval", "interval[]"),
	(1231, "_numeric", "numeric[]"),
	(1270, "_timetz", "time with time zone[]"),
	(2951, "_uuid", "uuid[]"),
	(3807, "_jsonb", "jsonb[]"),
	(crate::descriptor::VECTOR_OID as i64, "vector", "vector"),
	(crate::descriptor::VECTOR_ARRAY_OID as i64, "_vector", "vector[]"),
];

/// The largest oid of a built-in type `format_type` names.
const MAX_BUILTIN_TYPE_OID: i64 = 6200;

/// Each built-in type oid with the name `format_type` gives it without a modifier.
fn other_builtin_type_names() -> &'static [(i64, String)] {
	static NAMES: std::sync::OnceLock<Vec<(i64, String)>> = std::sync::OnceLock::new();
	NAMES.get_or_init(|| {
		(1..=MAX_BUILTIN_TYPE_OID)
			.filter_map(|oid| crate::reported_type::pg_format_type(oid, -1).map(|name| (oid, name)))
			.collect()
	})
}

/// The oid of the type `name` names: a type name, optionally schema-qualified and quoted, or one of
/// the SQL spellings of the integer types.
pub(crate) fn regtype_oid(name: &str) -> Option<i64> {
	let name = name.trim().replace('"', "");
	let name = name.strip_prefix("pg_catalog.").unwrap_or(&name);
	let name = match name {
		"int" | "integer" => "int4",
		"bigint" => "int8",
		"smallint" => "int2",
		other => other,
	};
	PG_TYPES
		.iter()
		.find(|(_, typname, format)| *typname == name || *format == name)
		.map(|(oid, ..)| *oid)
}

/// Lower a text literal cast to an array of two or more dimensions, `'{{1,2},{3,4}}'::int[][]`:
/// the literal is parsed as a nested array and each element is cast to the element type, so a
/// ragged literal is refused as malformed. A cast to one dimension, or of an operand that is not a
/// text literal, is `None` and lowers as it always has.
fn lower_multidim_array_cast(
	expr: &BoundExpr,
	target_type: &str,
) -> Result<Option<LogicalExpr>, PlanError> {
	let dimensions = target_type.matches("[]").count();
	if dimensions < 2 || !target_type.ends_with("[]") {
		return Ok(None);
	}
	let BoundExpr::Literal(BoundLiteral::String(text)) = expr else {
		return Ok(None);
	};
	let element = target_type.trim_end_matches("[]").to_lowercase();
	let kind = cast_kind(&element, SqlDialect::Postgres);
	let items = crate::array_literal::parse_array_literal(text).ok_or_else(|| {
		PlanError::InvalidTextRepresentation(format!("malformed array literal: \"{text}\""))
	})?;
	fn leaf(text: &str, kind: &Kind) -> LogicalExpr {
		let string = LogicalExpr::Literal(LogicalLiteral::String(Strand::from(text)));
		if matches!(kind, Kind::Any) {
			string
		} else {
			LogicalExpr::Prefix {
				op: PrefixOperator::Cast(kind.clone()),
				expr: Box::new(string),
			}
		}
	}
	fn nested(items: Vec<crate::array_literal::ArrayElement>, kind: &Kind) -> LogicalExpr {
		LogicalExpr::Array(
			items
				.into_iter()
				.map(|item| match item {
					crate::array_literal::ArrayElement::Null => {
						LogicalExpr::Literal(LogicalLiteral::Null)
					}
					crate::array_literal::ArrayElement::Text(text) => leaf(&text, kind),
					crate::array_literal::ArrayElement::Array(items) => nested(items, kind),
				})
				.collect(),
		)
	}
	Ok(Some(nested(items, &kind)))
}

/// Lower the array literal `text` cast to `regtype[]`: the array of the oids of the types it
/// names, as `x = ANY (...)` compares against a type oid. A name that is no known type is kept as
/// text.
fn lower_regtype_array_literal(text: &str) -> Result<LogicalExpr, PlanError> {
	let items = parse_text_array_literal(text).ok_or_else(|| {
		PlanError::InvalidTextRepresentation(format!("malformed array literal: \"{text}\""))
	})?;
	Ok(LogicalExpr::Array(
		items
			.into_iter()
			.map(|item| match item {
				None => LogicalExpr::Literal(LogicalLiteral::Null),
				Some(name) => match regtype_oid(&name) {
					Some(oid) => LogicalExpr::Literal(LogicalLiteral::Integer(oid)),
					None => LogicalExpr::Literal(LogicalLiteral::String(Strand::from(name))),
				},
			})
			.collect(),
	))
}

/// Lower `value::regtype` for a type named by text: a type name, optionally schema-qualified and
/// quoted (`bigint`, `int8`, `"pg_catalog"."int8"`), renders as the name `format_type` gives it.
/// A name that is no known type renders unchanged. The name is looked up in one object literal,
/// so `value` is evaluated twice, not once per known type.
fn lower_regtype(value: LogicalExpr) -> LogicalExpr {
	let mut names: Vec<(String, LogicalExpr)> = Vec::new();
	for (_, typname, name) in PG_TYPES {
		for key in [
			(*typname).to_string(),
			format!("\"pg_catalog\".\"{typname}\""),
			format!("pg_catalog.{typname}"),
			(*name).to_string(),
		] {
			if !names.iter().any(|(existing, _)| *existing == key) {
				names
					.push((key, LogicalExpr::Literal(LogicalLiteral::String(Strand::from(*name)))));
			}
		}
	}
	let known = LogicalExpr::Index {
		base: Box::new(LogicalExpr::Object(names)),
		index: Box::new(value.clone()),
	};
	// An oid names the type it numbers; any other value is shown unchanged.
	let branches = PG_TYPES
		.iter()
		.map(|(oid, _, name)| {
			(
				LogicalExpr::Binary {
					left: Box::new(LogicalExpr::Current),
					op: BinaryOperator::Equal,
					right: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(*oid))),
				},
				LogicalExpr::Literal(LogicalLiteral::String(Strand::from(*name))),
			)
		})
		.collect();
	let by_oid = LogicalExpr::Optional {
		base: Box::new(value),
		then: Box::new(LogicalExpr::If(Box::new(LogicalIf {
			branches,
			otherwise: Some(LogicalExpr::Current),
		}))),
	};
	LogicalExpr::Binary {
		left: Box::new(known),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(by_oid),
	}
}
