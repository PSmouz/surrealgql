//! Whole-statement `SELECT set_config(name, value, is_local)` interception.
//!
//! `set_config` mutates connection-scoped GUC state (and, for `role` or `request.jwt.claim*`,
//! session auth state) and returns the new effective value as text. Intercepting standalone
//! `SELECT [pg_catalog.]set_config(...)` in `pgwire` lets `set_config` actually update the
//! connection's `GucStore`, emit `ParameterStatus` packets when status GUCs change, and make the
//! new value immediately visible to `SHOW` and `current_setting(...)` in both the simple and
//! extended query protocols.

use surrealdb_pgsql::ast::expr::Expr;
use surrealdb_pgsql::ast::literal::Literal;
use surrealdb_pgsql::ast::stmt::{ResTarget, SelectStmt, Statement};
use surrealdb_types::{Number, ToSql, Value, Variables, positional_param_name};

use super::error::PgError;
use super::typing::{PgColumn, PgType};

/// A single text argument to `set_config` (parameter name or value).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TextArg {
	Literal(String),
	Null,
	/// `$n`, 1-based.
	Param(usize),
}

/// The `is_local` boolean argument to `set_config`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BoolArg {
	Literal(bool),
	Null,
	/// `$n`, 1-based.
	Param(usize),
}

/// A whole-statement call of `SELECT [pg_catalog.]set_config(name, value, is_local)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SetConfigCall {
	pub(crate) name: TextArg,
	pub(crate) value: TextArg,
	pub(crate) is_local: BoolArg,
	/// Result column label (`"set_config"` or explicit alias).
	pub(crate) column: String,
}

impl SetConfigCall {
	/// Highest `$n` referenced by the call, or zero.
	pub(crate) fn param_count(&self) -> usize {
		let p = |arg: &TextArg| match arg {
			TextArg::Param(n) => *n,
			TextArg::Literal(_) | TextArg::Null => 0,
		};
		let pb = match self.is_local {
			BoolArg::Param(n) => n,
			BoolArg::Literal(_) | BoolArg::Null => 0,
		};
		p(&self.name).max(p(&self.value)).max(pb)
	}

	/// Parameter OIDs for `ParameterDescription` (text = 25, bool = 16).
	pub(crate) fn parameter_oids(&self, declared: &[i32]) -> Result<Vec<i32>, PgError> {
		let count = self.param_count();
		if count == 0 {
			return Ok(Vec::new());
		}
		crate::conn::check_param_count(count)?;
		let mut oids = vec![0i32; count];
		for (i, slot) in oids.iter_mut().enumerate() {
			if let Some(&oid) = declared.get(i)
				&& oid != 0
			{
				*slot = oid;
			}
		}
		if let TextArg::Param(n) = self.name
			&& let Some(slot) = oids.get_mut(n - 1)
			&& *slot == 0
		{
			*slot = 25;
		}
		if let TextArg::Param(n) = self.value
			&& let Some(slot) = oids.get_mut(n - 1)
			&& *slot == 0
		{
			*slot = 25;
		}
		if let BoolArg::Param(n) = self.is_local
			&& let Some(slot) = oids.get_mut(n - 1)
			&& *slot == 0
		{
			*slot = 16;
		}
		Ok(oids)
	}
}

/// Resolved arguments to a `set_config(name, value, is_local)` call.
pub(crate) struct ResolvedSetConfig {
	pub(crate) name: Option<String>,
	pub(crate) value: Option<String>,
	pub(crate) is_local: Option<bool>,
}

impl SetConfigCall {
	/// Result column description (`text`).
	pub(crate) fn columns(&self) -> Vec<PgColumn> {
		vec![PgColumn {
			typmod: -1,
			name: self.column.clone(),
			ty: PgType::Text,
		}]
	}

	/// Resolve bound parameter values.
	pub(crate) fn resolve(&self, vars: &Variables) -> Result<ResolvedSetConfig, PgError> {
		let name = resolve_text(&self.name, vars)?;
		let value = resolve_text(&self.value, vars)?;
		let is_local = resolve_bool(&self.is_local, vars)?;
		Ok(ResolvedSetConfig {
			name,
			value,
			is_local,
		})
	}
}

fn resolve_text(arg: &TextArg, vars: &Variables) -> Result<Option<String>, PgError> {
	match arg {
		TextArg::Literal(s) => Ok(Some(s.clone())),
		TextArg::Null => Ok(None),
		TextArg::Param(n) => {
			let key = positional_param_name(*n);
			Ok(param_text(vars.get(&key)))
		}
	}
}

/// The text a bound parameter holds as an argument of type `text`, or `None` for NULL or for a
/// parameter that holds no value.
pub(crate) fn param_text(value: Option<&Value>) -> Option<String> {
	match value {
		None | Some(Value::None | Value::Null) => None,
		Some(Value::String(s)) => Some(s.clone()),
		Some(Value::Bool(b)) => Some(if *b {
			"true".to_owned()
		} else {
			"false".to_owned()
		}),
		Some(Value::Number(Number::Int(i))) => Some(i.to_string()),
		Some(Value::Number(Number::Float(f))) => Some(f.to_string()),
		Some(Value::Number(Number::Decimal(d))) => Some(d.to_string()),
		Some(other) => Some(other.to_sql()),
	}
}

fn resolve_bool(arg: &BoolArg, vars: &Variables) -> Result<Option<bool>, PgError> {
	match arg {
		BoolArg::Literal(b) => Ok(Some(*b)),
		BoolArg::Null => Ok(None),
		BoolArg::Param(n) => {
			let key = positional_param_name(*n);
			match vars.get(&key) {
				None | Some(Value::None | Value::Null) => Ok(None),
				Some(Value::Bool(b)) => Ok(Some(*b)),
				Some(Value::String(s)) => parse_pg_bool(s).map(Some).ok_or_else(|| {
					PgError::invalid_text(format!("invalid input syntax for type boolean: \"{s}\""))
				}),
				Some(other) => Err(PgError::invalid_text(format!(
					"invalid input syntax for type boolean: \"{}\"",
					other.to_sql()
				))),
			}
		}
	}
}

fn parse_pg_bool(s: &str) -> Option<bool> {
	match s.trim().to_ascii_lowercase().as_str() {
		"t" | "tr" | "tru" | "true" | "y" | "ye" | "yes" | "on" | "1" => Some(true),
		"f" | "fa" | "fal" | "fals" | "false" | "n" | "no" | "of" | "off" | "0" => Some(false),
		_ => None,
	}
}

fn unwrap_cast(mut expr: &Expr) -> &Expr {
	while let Expr::TypeCast {
		expr: inner,
		..
	} = expr
	{
		expr = inner;
	}
	expr
}

pub(crate) fn extract_text_arg(expr: &Expr) -> Option<TextArg> {
	let unwrapped = unwrap_cast(expr);
	if let Expr::Literal {
		lit: Literal::String(s),
		..
	} = unwrapped
	{
		Some(TextArg::Literal(s.clone()))
	} else if let Expr::Literal {
		lit: Literal::Null,
		..
	} = unwrapped
	{
		Some(TextArg::Null)
	} else if let Expr::Param {
		id,
		..
	} = unwrapped
		&& *id >= 1
	{
		Some(TextArg::Param(*id as usize))
	} else {
		None
	}
}

fn extract_bool_arg(expr: &Expr) -> Option<BoolArg> {
	let unwrapped = unwrap_cast(expr);
	if let Expr::Literal {
		lit: Literal::Boolean(b),
		..
	} = unwrapped
	{
		Some(BoolArg::Literal(*b))
	} else if let Expr::Literal {
		lit: Literal::String(s),
		..
	} = unwrapped
	{
		parse_pg_bool(s).map(BoolArg::Literal)
	} else if let Expr::Literal {
		lit: Literal::Null,
		..
	} = unwrapped
	{
		Some(BoolArg::Null)
	} else if let Expr::Param {
		id,
		..
	} = unwrapped
		&& *id >= 1
	{
		Some(BoolArg::Param(*id as usize))
	} else {
		None
	}
}

/// Recognise a standalone `SELECT [pg_catalog.]set_config(name, value, is_local) [AS alias]`
/// statement whose arguments are literals or positional parameters.
pub(crate) fn parse_call(sql: &str) -> Option<SetConfigCall> {
	if !sql.as_bytes().windows(10).any(|w| w.eq_ignore_ascii_case(b"set_config")) {
		return None;
	}
	let stmts = surrealdb_pgsql::parse_statements(sql).ok()?;
	let [Statement::Select(select)] = stmts.as_slice() else {
		return None;
	};
	let SelectStmt {
		with: None,
		distinct: None,
		targets,
		from,
		where_clause: None,
		group_by,
		having: None,
		window,
		order_by,
		limit: None,
		offset: None,
		locking,
		set_op: None,
		group: None,
		..
	} = select.as_ref()
	else {
		return None;
	};
	if !from.is_empty()
		|| !group_by.is_empty()
		|| !window.is_empty()
		|| !order_by.is_empty()
		|| !locking.is_empty()
	{
		return None;
	}
	let [
		ResTarget {
			expr,
			alias,
			..
		},
	] = targets.as_slice()
	else {
		return None;
	};
	let Expr::FunctionCall {
		name,
		args,
		distinct: false,
		filter: None,
		over: None,
		order_by,
		..
	} = expr
	else {
		return None;
	};
	if !order_by.is_empty() || args.len() != 3 {
		return None;
	}
	let is_set_config = match name.parts.as_slice() {
		[f] => f.eq_ignore_ascii_case("set_config"),
		[schema, f] => {
			schema.eq_ignore_ascii_case("pg_catalog") && f.eq_ignore_ascii_case("set_config")
		}
		_ => false,
	};
	if !is_set_config {
		return None;
	}
	let arg_name = extract_text_arg(&args[0])?;
	let arg_value = extract_text_arg(&args[1])?;
	let arg_local = extract_bool_arg(&args[2])?;
	Some(SetConfigCall {
		name: arg_name,
		value: arg_value,
		is_local: arg_local,
		column: alias.clone().unwrap_or_else(|| "set_config".to_owned()),
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_parameter_index_beyond_the_limit_is_refused_before_anything_is_sized() {
		let call = parse_call("SELECT set_config('application_name', $4294967295, false)").unwrap();
		assert_eq!(call.parameter_oids(&[]).unwrap_err().code, "08P01");
		let call = parse_call("SELECT set_config($1, $40000, false)").unwrap();
		assert_eq!(call.parameter_oids(&[]).unwrap_err().code, "08P01");
		let call = parse_call("SELECT set_config($1, $2, $3)").unwrap();
		assert_eq!(call.parameter_oids(&[]).unwrap(), vec![25, 25, 16]);
	}

	#[test]
	fn parses_standalone_set_config_calls() {
		let call = parse_call("SELECT set_config('myapp.tenant', 'acme', true)").unwrap();
		assert_eq!(call.name, TextArg::Literal("myapp.tenant".to_owned()));
		assert_eq!(call.value, TextArg::Literal("acme".to_owned()));
		assert_eq!(call.is_local, BoolArg::Literal(true));
		assert_eq!(call.column, "set_config");

		let call =
			parse_call("SELECT pg_catalog.set_config($1::text, $2, $3::bool) AS cfg;").unwrap();
		assert_eq!(call.name, TextArg::Param(1));
		assert_eq!(call.value, TextArg::Param(2));
		assert_eq!(call.is_local, BoolArg::Param(3));
		assert_eq!(call.column, "cfg");
		assert_eq!(call.param_count(), 3);
	}

	#[test]
	fn skips_table_and_compound_set_config_queries() {
		for sql in [
			"SELECT set_config('a', 'b', true) FROM t",
			"SELECT set_config('a', 'b', true), 1",
			"SELECT set_config('a', 'b', true) UNION SELECT 'x'",
			"SELECT set_config('a', col, true)",
		] {
			assert!(parse_call(sql).is_none(), "{sql}");
		}
	}
}
