//! The functions the SQL front ends lower PostgreSQL and MySQL semantics into: the order of
//! network addresses, the range operators, the PostgreSQL text of a value, and a cast to a
//! declared SQL type.
//!
//! They are reached only from plans the SQL planner builds. The SurrealQL parser has no path to
//! them, so their names are not part of SurrealQL.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, OnceLock, RwLock};

use anyhow::{Result, bail};
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta};
use surrealdb_types::regex_engine;

use crate::expr::statements::define::SqlTypeDialect;
use crate::expr::statements::define::declared_type::DeclaredSqlType;
use crate::expr::statements::define::sql_types::text_shaped::network;
use crate::expr::statements::define::sql_types::{self, range, text_form};
use crate::val::{
	Array, Bytes, Date, Datetime, Number, Range, Regex as ValRegex, Timestamp, Value,
};

/// `sql::network_key(value)`: a key whose order is PostgreSQL's order of `inet` and `cidr`
/// values. `NULL` and `NONE` pass through. A value that does not read as a network is refused, as
/// PostgreSQL refuses it as input to the comparison.
pub fn network_key((value,): (Value,)) -> Result<Value> {
	if value.is_nullish() {
		return Ok(value);
	}
	let Value::String(text) = &value else {
		bail!("invalid input syntax for type inet: {}", value.kind_of());
	};
	match network::parse(text.as_str()) {
		Ok(parsed) => Ok(Value::Bytes(Bytes::from(network::sort_key(&parsed)))),
		Err(_) => bail!("invalid input syntax for type inet: \"{}\"", text.as_str()),
	}
}

/// `sql::network_text(value, type)`: the canonical text of the network `value` reads as, as a
/// value of `type` (`inet` or `cidr`) is stored: an `inet` keeps its host bits and drops a
/// full-length prefix, and a `cidr` always writes its prefix. `NULL` and `NONE` give `NULL`; a
/// value that does not read as a network, or a `cidr` with a host bit set to the right of its
/// prefix, is refused, as PostgreSQL refuses its input.
pub fn network_text((value, ty): (Value, Value)) -> Result<Value> {
	if value.is_nullish() {
		return Ok(Value::Null);
	}
	let cidr = matches!(&ty, Value::String(ty) if ty.as_str() == "cidr");
	let ty = if cidr {
		"cidr"
	} else {
		"inet"
	};
	let Value::String(text) = &value else {
		bail!("invalid input syntax for type {ty}: {}", value.kind_of());
	};
	if cidr {
		return match network::parse_cidr(text.as_str()) {
			Ok(parsed) => Ok(Value::from(parsed.cidr_text())),
			Err(error) if network::parse(text.as_str()).is_ok() => bail!("{}", error.reason),
			Err(_) => bail!("invalid input syntax for type cidr: \"{}\"", text.as_str()),
		};
	}
	match network::parse(text.as_str()) {
		Ok(parsed) => Ok(Value::from(parsed.inet_text())),
		Err(_) => bail!("invalid input syntax for type inet: \"{}\"", text.as_str()),
	}
}

/// The range a range operator reads, `None` for `NULL` or `NONE`.
fn range_operand(function: &str, value: Value) -> Result<Option<Range>> {
	if let Value::Range(range) = value {
		return Ok(Some(*range));
	}
	if value.is_nullish() {
		return Ok(None);
	}
	bail!(
		"Incorrect arguments for function {function}(). Expected a range, found {}",
		value.kind_of()
	)
}

/// `sql::range_lower(range)`: PostgreSQL's `lower()`.
pub fn range_lower((value,): (Value,)) -> Result<Value> {
	Ok(range_operand("lower", value)?.map_or(Value::Null, |range| range::lower(&range)))
}

/// `sql::range_upper(range)`: PostgreSQL's `upper()`.
pub fn range_upper((value,): (Value,)) -> Result<Value> {
	Ok(range_operand("upper", value)?.map_or(Value::Null, |range| range::upper(&range)))
}

/// `sql::range_overlaps(a, b)`: PostgreSQL's range `&&`, `NULL` over a `NULL`.
pub fn range_overlaps((a, b): (Value, Value)) -> Result<Value> {
	let (a, b) = (range_operand("&&", a)?, range_operand("&&", b)?);
	Ok(match (a, b) {
		(Some(a), Some(b)) => Value::Bool(range::overlaps(&a, &b)),
		_ => Value::Null,
	})
}

/// `sql::range_contains(outer, inner)`: PostgreSQL's range `@>` range, `NULL` over a `NULL`.
pub fn range_contains((outer, inner): (Value, Value)) -> Result<Value> {
	let (outer, inner) = (range_operand("@>", outer)?, range_operand("@>", inner)?);
	Ok(match (outer, inner) {
		(Some(outer), Some(inner)) => Value::Bool(range::contains(&outer, &inner)),
		_ => Value::Null,
	})
}

/// The PostgreSQL type a type argument names, `None` for the empty text, which names none.
fn declared_type(text: &Value) -> Result<Option<DeclaredSqlType>> {
	let Value::String(text) = text else {
		bail!("Incorrect arguments for a declared SQL type. Expected a string");
	};
	if text.is_empty() {
		return Ok(None);
	}
	match DeclaredSqlType::parse(SqlTypeDialect::PostgreSql, text.as_str()) {
		Ok(declared) => Ok(Some(declared)),
		Err(error) => bail!("invalid declared SQL type '{}': {error}", text.as_str()),
	}
}

/// `sql::text(value, type)`: the text PostgreSQL's cast to `text` gives `value`, read as a value
/// of the PostgreSQL type `type` names, or by its own kind when `type` is empty. `NULL` and `NONE`
/// give `NULL`. A value with no PostgreSQL text of its own is cast to a string as SurrealQL casts
/// it.
pub fn text((value, ty): (Value, Value)) -> Result<Value> {
	if value.is_nullish() {
		return Ok(Value::Null);
	}
	if let Some(declared) = declared_type(&ty)? {
		// A cast of a `char(n)` to text drops the spaces that pad it to its width.
		if matches!(declared.base(), "bpchar" | "char" | "character")
			&& let Value::String(text) = &value
		{
			return Ok(Value::from(text.as_str().trim_end_matches(' ')));
		}
		// The cast to text writes an `inet` with its prefix, whole or not, as `cidr` writes it.
		if matches!(declared.base(), "inet" | "cidr")
			&& let Value::String(text) = &value
			&& let Ok(parsed) = network::parse(text.as_str())
		{
			return Ok(Value::from(parsed.cidr_text()));
		}
		if let Some(text) = text_form::write(&declared, &value) {
			return Ok(Value::from(text));
		}
	}
	match text_form::value::postgres_text(&value) {
		Some(text) => Ok(Value::from(text)),
		None => Ok(Value::from(value.into_raw_string())),
	}
}

/// `sql::fit(value, type, dialect)`: `value` as a value of the PostgreSQL type `type` names, as a
/// write to a column of the type holds it. Text is read in the type's text form, and the value is
/// canonicalised: a numeric is rounded half away from zero to its scale, a range normalised, a
/// network written canonically. A value the type cannot hold is refused, except that a numeric
/// with more integer digits than the precision leaves is clamped to the greatest value of the
/// type of its sign in the `mysql` dialect, as MySQL's `CAST` clamps it. `NULL` and `NONE` give
/// `NULL`.
pub fn fit((value, ty, dialect): (Value, Value, Value)) -> Result<Value> {
	if value.is_nullish() {
		return Ok(Value::Null);
	}
	let Some(declared) = declared_type(&ty)? else {
		return Ok(value);
	};
	let value = if let Value::String(text) = &value {
		match text_form::read(&declared, text.as_str()) {
			Some(Ok(read)) => read,
			Some(Err(violation)) => bail!("{}", violation.message),
			None => value,
		}
	} else {
		value
	};
	let negative = matches!(&value, Value::Number(number) if *number < Number::Int(0));
	match sql_types::validate(&declared, value, "") {
		Ok(value) => Ok(value),
		Err(violation) if matches!(&dialect, Value::String(d) if d.as_str() == "mysql") => {
			match (declared.precision(), declared.scale()) {
				(Some(precision), Some(scale)) => Ok(greatest(precision, scale, negative)),
				_ => bail!("{} (cast to {})", violation.message, declared.canonical_text()),
			}
		}
		Err(violation) => {
			bail!("{} (cast to {})", violation.message, declared.canonical_text())
		}
	}
}

/// The value of greatest magnitude a `numeric(precision, scale)` holds, of the sign asked for:
/// `precision` nines with `scale` of them after the point.
fn greatest(precision: u64, scale: i64, negative: bool) -> Value {
	let digits = "9".repeat(usize::try_from(precision).unwrap_or(0).max(1));
	let scale = usize::try_from(scale).unwrap_or(0).min(digits.len());
	let (integer, fraction) = digits.split_at(digits.len() - scale);
	let integer = if integer.is_empty() {
		"0"
	} else {
		integer
	};
	let sign = if negative {
		"-"
	} else {
		""
	};
	let text = if fraction.is_empty() {
		format!("{sign}{integer}")
	} else {
		format!("{sign}{integer}.{fraction}")
	};
	match text.parse::<rust_decimal::Decimal>() {
		Ok(decimal) => Value::Number(Number::Decimal(decimal)),
		Err(_) => match text.parse::<surrealdb_types::BigDecimal>() {
			Ok(big) => Value::Number(Number::BigDecimal(Box::new(big))),
			Err(_) => Value::Null,
		},
	}
}

/// Maximum output size for `sql::regexp_replace` (16 MiB) to bound expansion.
const MAX_REGEXP_REPLACE_BYTES: usize = 16 * 1024 * 1024;

/// Maximum UTC offset magnitude supported by `sql::at_time_zone` (below 168 hours, matching PG).
const MAX_TIMEZONE_OFFSET_SECS: i64 = 168 * 3600;

/// Maximum length of an IANA time zone name read from `/usr/share/zoneinfo`.
const MAX_TIMEZONE_NAME_LEN: usize = 64;

/// `sql::regexp_replace(subject, pattern, replacement, global)`: PostgreSQL `regexp_replace`.
///
/// Replaces the first match when `global` is `false`, or every non-overlapping match when `global`
/// is `true`. Supports PostgreSQL replacement escapes (`\\`, `\&` for the full match, `\1`..`\9`
/// for capture groups) without interpreting `$` as a capture reference.
pub fn regexp_replace(
	(subject, pattern, replacement, global): (Value, Value, Value, Value),
) -> Result<Value> {
	if subject.is_nullish()
		|| pattern.is_nullish()
		|| replacement.is_nullish()
		|| global.is_nullish()
	{
		return Ok(Value::Null);
	}
	let Value::String(subject) = subject else {
		bail!(
			"Incorrect arguments for function regexp_replace(). Expected a string, found {}",
			subject.kind_of()
		);
	};
	let Value::String(replacement) = replacement else {
		bail!(
			"Incorrect arguments for function regexp_replace(). Expected a string replacement, found {}",
			replacement.kind_of()
		);
	};
	let Value::Bool(global) = global else {
		bail!(
			"Incorrect arguments for function regexp_replace(). Expected a boolean flag, found {}",
			global.kind_of()
		);
	};
	let owned_re;
	let re: &regex_engine::Regex = if let Value::Regex(re) = &pattern {
		&re.0
	} else if let Value::String(pat) = &pattern {
		owned_re = ValRegex::from_str(pat.as_str())
			.map_err(|err| anyhow::anyhow!("invalid regular expression: {err}"))?;
		&owned_re.0
	} else {
		bail!(
			"Incorrect arguments for function regexp_replace(). Expected a regex or string pattern, found {}",
			pattern.kind_of()
		);
	};

	let mut out = String::with_capacity(subject.len());
	let mut last_end = 0usize;
	if global {
		for caps in re.captures_iter(subject.as_str()) {
			let Some(full) = caps.get(0) else {
				continue;
			};
			push_bounded(&mut out, &subject[last_end..full.start()])?;
			expand_pg_replacement(&caps, replacement.as_str(), &mut out)?;
			last_end = full.end();
		}
	} else if let Some(caps) = re.captures(subject.as_str())
		&& let Some(full) = caps.get(0)
	{
		push_bounded(&mut out, &subject[..full.start()])?;
		expand_pg_replacement(&caps, replacement.as_str(), &mut out)?;
		last_end = full.end();
	}
	push_bounded(&mut out, &subject[last_end..])?;
	Ok(Value::from(out))
}

fn push_bounded(out: &mut String, slice: &str) -> Result<()> {
	if out.len().saturating_add(slice.len()) > MAX_REGEXP_REPLACE_BYTES {
		bail!("regexp_replace result exceeds maximum allowed length");
	}
	out.push_str(slice);
	Ok(())
}

/// Expands PostgreSQL `regexp_replace` replacement escapes (`\\`, `\&`, `\1`..`\9`).
fn expand_pg_replacement(
	caps: &regex_engine::Captures<'_>,
	replacement: &str,
	out: &mut String,
) -> Result<()> {
	let mut chars = replacement.chars();
	while let Some(ch) = chars.next() {
		if ch != '\\' {
			if out.len().saturating_add(ch.len_utf8()) > MAX_REGEXP_REPLACE_BYTES {
				bail!("regexp_replace result exceeds maximum allowed length");
			}
			out.push(ch);
			continue;
		}
		match chars.next() {
			Some('\\') => push_bounded(out, "\\")?,
			Some('&') => {
				if let Some(m) = caps.get(0) {
					push_bounded(out, m.as_str())?;
				}
			}
			Some(digit @ '1'..='9') => {
				let idx = (digit as u8 - b'0') as usize;
				if let Some(m) = caps.get(idx) {
					push_bounded(out, m.as_str())?;
				}
			}
			Some(other) => {
				if out.len().saturating_add(other.len_utf8()) > MAX_REGEXP_REPLACE_BYTES {
					bail!("regexp_replace result exceeds maximum allowed length");
				}
				out.push(other);
			}
			None => push_bounded(out, "\\")?,
		}
	}
	Ok(())
}

/// `sql::jsonb_contains(outer, inner)`: PostgreSQL `jsonb @> jsonb`.
pub fn jsonb_contains((outer, inner): (Value, Value)) -> Result<Value> {
	if outer.is_nullish() || inner.is_nullish() {
		return Ok(Value::Null);
	}
	Ok(Value::Bool(jsonb_contains_value(&outer, &inner, true)))
}

fn jsonb_contains_value(outer: &Value, inner: &Value, top_level: bool) -> bool {
	if let (Value::Object(a), Value::Object(b)) = (outer, inner) {
		b.iter().all(|(k, bv)| a.get(k).is_some_and(|av| jsonb_contains_value(av, bv, false)))
	} else if let (Value::Array(a), Value::Array(b)) = (outer, inner) {
		b.iter().all(|bv| a.iter().any(|av| jsonb_contains_value(av, bv, false)))
	} else if let Value::Array(a) = outer
		&& top_level
		&& !matches!(inner, Value::Object(_) | Value::Array(_))
	{
		a.iter().any(|av| jsonb_contains_value(av, inner, false))
	} else if let (Value::Number(a), Value::Number(b)) = (outer, inner) {
		a == b
	} else if let (Value::String(a), Value::String(b)) = (outer, inner) {
		a == b
	} else if let (Value::Bool(a), Value::Bool(b)) = (outer, inner) {
		a == b
	} else {
		outer.is_nullish() && inner.is_nullish()
	}
}

fn jsonb_value_has_key(doc: &Value, key: &str) -> bool {
	if let Value::Object(obj) = doc {
		obj.contains_key(key)
	} else if let Value::Array(arr) = doc {
		arr.iter().any(|v| matches!(v, Value::String(s) if s.as_str() == key))
	} else if let Value::String(s) = doc {
		s.as_str() == key
	} else {
		false
	}
}

/// Parses a PostgreSQL text array literal (`{a,b,"c,d"}`) into optional elements.
fn parse_pg_text_array(text: &str) -> Result<Vec<Option<String>>> {
	let trimmed = text.trim();
	let Some(body) = trimmed.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
		bail!("malformed array literal: \"{text}\"");
	};
	if body.is_empty() {
		return Ok(Vec::new());
	}
	let mut items = Vec::new();
	let mut chars = body.chars().peekable();
	loop {
		while chars.peek().is_some_and(|c| c.is_ascii_whitespace()) {
			chars.next();
		}
		if chars.peek() == Some(&'"') {
			chars.next();
			let mut value = String::new();
			let mut closed = false;
			while let Some(ch) = chars.next() {
				if ch == '\\' {
					let Some(escaped) = chars.next() else {
						bail!("malformed array literal: \"{text}\"");
					};
					value.push(escaped);
				} else if ch == '"' {
					closed = true;
					break;
				} else {
					value.push(ch);
				}
			}
			if !closed {
				bail!("malformed array literal: \"{text}\"");
			}
			items.push(Some(value));
			while chars.peek().is_some_and(|c| c.is_ascii_whitespace()) {
				chars.next();
			}
		} else {
			let mut raw = String::new();
			while let Some(&ch) = chars.peek() {
				if ch == ',' {
					break;
				}
				if ch == '{' || ch == '}' || ch == '"' {
					bail!("malformed array literal: \"{text}\"");
				}
				raw.push(ch);
				chars.next();
			}
			let token = raw.trim();
			if token.is_empty() {
				bail!("malformed array literal: \"{text}\"");
			}
			if token.eq_ignore_ascii_case("NULL") {
				items.push(None);
			} else {
				items.push(Some(token.to_owned()));
			}
		}
		match chars.next() {
			Some(',') => continue,
			None => break,
			Some(_) => bail!("malformed array literal: \"{text}\""),
		}
	}
	Ok(items)
}

fn text_array_operand(value: Value, op_name: &str) -> Result<Option<Vec<Option<String>>>> {
	if value.is_nullish() {
		return Ok(None);
	}
	if let Value::Array(arr) = value {
		let mut out = Vec::with_capacity(arr.len());
		for item in arr {
			if item.is_nullish() {
				out.push(None);
			} else if let Value::String(s) = item {
				out.push(Some(s.to_string()));
			} else {
				out.push(Some(item.into_raw_string()));
			}
		}
		return Ok(Some(out));
	}
	if let Value::String(text) = value {
		return parse_pg_text_array(text.as_str()).map(Some);
	}
	bail!("Incorrect arguments for {op_name}. Expected a text array, found {}", value.kind_of())
}

/// `sql::jsonb_has_key(doc, key)`: PostgreSQL `jsonb ? text`.
pub fn jsonb_has_key((doc, key): (Value, Value)) -> Result<Value> {
	if doc.is_nullish() || key.is_nullish() {
		return Ok(Value::Null);
	}
	let key = if let Value::String(s) = key {
		s.to_string()
	} else {
		key.into_raw_string()
	};
	Ok(Value::Bool(jsonb_value_has_key(&doc, key.as_str())))
}

/// `sql::jsonb_has_any_key(doc, keys)`: PostgreSQL `jsonb ?| text[]`.
pub fn jsonb_has_any_key((doc, keys): (Value, Value)) -> Result<Value> {
	if doc.is_nullish() {
		return Ok(Value::Null);
	}
	let Some(keys) = text_array_operand(keys, "?|")? else {
		return Ok(Value::Null);
	};
	let matched = keys.iter().any(|k| k.as_deref().is_some_and(|k| jsonb_value_has_key(&doc, k)));
	Ok(Value::Bool(matched))
}

/// `sql::jsonb_has_all_keys(doc, keys)`: PostgreSQL `jsonb ?& text[]`.
pub fn jsonb_has_all_keys((doc, keys): (Value, Value)) -> Result<Value> {
	if doc.is_nullish() {
		return Ok(Value::Null);
	}
	let Some(keys) = text_array_operand(keys, "?&")? else {
		return Ok(Value::Null);
	};
	let matched = keys.iter().all(|k| k.as_deref().is_some_and(|k| jsonb_value_has_key(&doc, k)));
	Ok(Value::Bool(matched))
}

/// `sql::jsonb_set(target, path, new_value, create_missing)`: PostgreSQL `jsonb_set`.
///
/// A SQL `NULL` for `new_value` is short-circuited by the caller before invoking this function so
/// that JSON `'null'` (`Value::Null`) can be inserted into an object or array.
pub fn jsonb_set(
	(target, path, new_value, create_missing): (Value, Value, Value, Value),
) -> Result<Value> {
	if target.is_nullish() || create_missing.is_nullish() || matches!(new_value, Value::None) {
		return Ok(Value::Null);
	}
	let Some(raw_steps) = text_array_operand(path, "jsonb_set()")? else {
		return Ok(Value::Null);
	};
	let Value::Bool(create_missing) = create_missing else {
		bail!(
			"Incorrect arguments for function jsonb_set(). Expected a boolean, found {}",
			create_missing.kind_of()
		);
	};
	let Some(steps) = raw_steps.into_iter().collect::<Option<Vec<String>>>() else {
		return Ok(Value::Null);
	};
	if steps.is_empty() {
		return Ok(target);
	}
	Ok(jsonb_set_path(target, &steps, new_value, create_missing))
}

fn jsonb_set_path(
	target: Value,
	steps: &[String],
	new_value: Value,
	create_missing: bool,
) -> Value {
	let Some((first, rest)) = steps.split_first() else {
		return target;
	};
	if let Value::Object(mut obj) = target {
		if rest.is_empty() {
			if obj.contains_key(first.as_str()) || create_missing {
				obj.insert(first.clone(), new_value);
			}
		} else if let Some(child) = obj.remove(first.as_str()) {
			let updated = jsonb_set_path(child, rest, new_value, create_missing);
			obj.insert(first.clone(), updated);
		}
		return Value::Object(obj);
	}
	if let Value::Array(arr) = target {
		let Ok(raw_idx) = first.parse::<i64>() else {
			return Value::Array(arr);
		};
		let mut items: Vec<Value> = arr.into();
		let len = items.len() as i64;
		let resolved = if raw_idx < 0 {
			len.checked_add(raw_idx)
		} else {
			Some(raw_idx)
		};
		if rest.is_empty() {
			if let Some(idx) = resolved
				&& idx >= 0 && idx < len
			{
				items[idx as usize] = new_value;
			} else if create_missing {
				if raw_idx >= 0 {
					items.push(new_value);
				} else {
					items.insert(0, new_value);
				}
			}
		} else if let Some(idx) = resolved
			&& idx >= 0
			&& idx < len
		{
			let pos = idx as usize;
			let child = std::mem::replace(&mut items[pos], Value::Null);
			items[pos] = jsonb_set_path(child, rest, new_value, create_missing);
		}
		return Value::Array(Array::from(items));
	}
	target
}

/// `sql::at_time_zone(value, zone)`: PostgreSQL `value AT TIME ZONE zone`.
///
/// Converts a UTC `Datetime` (`timestamptz`) to wall-clock `Timestamp` (`timestamp without time
/// zone`) in `zone`, or interprets a wall-clock `Timestamp` / `Date` in `zone` and returns the
/// UTC `Datetime` (`timestamptz`).
pub fn at_time_zone((value, zone): (Value, Value)) -> Result<Value> {
	if value.is_nullish() || zone.is_nullish() {
		return Ok(Value::Null);
	}
	let tz = if let Value::String(name) = &zone {
		resolve_timezone(name.as_str())?
	} else if let Value::Interval(iv) = &zone {
		if iv.months != 0 || iv.days != 0 {
			bail!("time zone interval cannot include months or days");
		}
		let secs = iv.micros / 1_000_000;
		if secs.abs() >= MAX_TIMEZONE_OFFSET_SECS {
			bail!("time zone offset out of range");
		}
		Arc::new(TzRule::Fixed(secs as i32))
	} else {
		bail!(
			"Incorrect arguments for AT TIME ZONE. Expected a time zone string or interval, found {}",
			zone.kind_of()
		);
	};

	if let Value::Datetime(dt) = value {
		if dt.is_infinite() {
			return Ok(Value::Timestamp(if dt == Datetime::MAX_UTC {
				Timestamp::infinity()
			} else {
				Timestamp::neg_infinity()
			}));
		}
		let offset = tz.offset_at(dt.naive_utc());
		let local = dt
			.naive_utc()
			.checked_add_signed(TimeDelta::seconds(i64::from(offset)))
			.and_then(surrealdb_types::Timestamp::finite)
			.map(Timestamp::from)
			.ok_or_else(|| anyhow::anyhow!("date/time field value out of range"))?;
		Ok(Value::Timestamp(local))
	} else if let Value::Timestamp(ts) = value {
		if ts.is_infinite() {
			return Ok(Value::Datetime(if ts == Timestamp::infinity() {
				Datetime::MAX_UTC
			} else {
				Datetime::MIN_UTC
			}));
		}
		let utc = tz
			.utc_of(ts.naive())
			.ok_or_else(|| anyhow::anyhow!("date/time field value out of range"))?;
		Ok(Value::Datetime(Datetime::from(utc.and_utc())))
	} else if let Value::Date(d) = value {
		if d.is_infinite() {
			return Ok(Value::Datetime(if d == Date::infinity() {
				Datetime::MAX_UTC
			} else {
				Datetime::MIN_UTC
			}));
		}
		let local = d.naive().and_time(NaiveTime::MIN);
		let utc = tz
			.utc_of(local)
			.ok_or_else(|| anyhow::anyhow!("date/time field value out of range"))?;
		Ok(Value::Datetime(Datetime::from(utc.and_utc())))
	} else if let Value::String(text) = value {
		let s = text.trim();
		if has_explicit_tz_suffix(s) {
			let dt: Datetime = s.parse().map_err(|_| {
				anyhow::anyhow!("invalid input syntax for type timestamp with time zone: \"{s}\"")
			})?;
			at_time_zone((Value::Datetime(dt), zone))
		} else if let Ok(ts) = s.parse::<Timestamp>() {
			at_time_zone((Value::Timestamp(ts), zone))
		} else if let Ok(d) = s.parse::<Date>() {
			at_time_zone((Value::Date(d), zone))
		} else {
			bail!("invalid input syntax for type timestamp: \"{s}\"");
		}
	} else {
		bail!("AT TIME ZONE requires a timestamp, timestamptz, or date, found {}", value.kind_of());
	}
}

fn has_explicit_tz_suffix(s: &str) -> bool {
	let bytes = s.as_bytes();
	if bytes.last().is_some_and(|b| *b == b'Z' || *b == b'z') {
		return true;
	}
	if let Some(sep) = s.find(['T', ' ']) {
		let time_part = &s[sep + 1..];
		return time_part.contains('+') || time_part.contains('-');
	}
	false
}

/// Time zone offset rules: fixed offset, POSIX DST rule, or full TZif transition table.
#[derive(Debug)]
enum TzRule {
	Fixed(i32),
	Posix(PosixTz),
	Tzif {
		/// Sorted `(utc_unix_seconds, utc_offset_seconds)` transitions.
		transitions: Vec<(i64, i32)>,
		initial_offset: i32,
		footer: Option<PosixTz>,
	},
}

impl TzRule {
	fn offset_at(&self, utc: NaiveDateTime) -> i32 {
		match self {
			Self::Fixed(off) => *off,
			Self::Posix(rule) => rule.offset_at(utc),
			Self::Tzif {
				transitions,
				initial_offset,
				footer,
			} => {
				let ts = utc.and_utc().timestamp();
				if let Some(last) = transitions.last()
					&& ts >= last.0 && let Some(rule) = footer
				{
					return rule.offset_at(utc);
				}
				let idx = transitions.partition_point(|&(t, _)| t <= ts);
				if idx == 0 {
					if transitions.is_empty()
						&& let Some(rule) = footer
					{
						return rule.offset_at(utc);
					}
					*initial_offset
				} else {
					transitions[idx - 1].1
				}
			}
		}
	}

	/// Resolves local wall-clock time to UTC following PostgreSQL's gap and ambiguity rules.
	fn utc_of(&self, local: NaiveDateTime) -> Option<NaiveDateTime> {
		let shift = |offset: i32| local.checked_sub_signed(TimeDelta::seconds(i64::from(offset)));
		if let Self::Fixed(offset) = self {
			return shift(*offset);
		}
		let day = TimeDelta::days(1);
		let before = self.offset_at(local.checked_sub_signed(day)?);
		let after = self.offset_at(local.checked_add_signed(day)?);
		let by_before = shift(before)?;
		if before == after {
			return Some(by_before);
		}
		let by_after = shift(after)?;
		Some(match (self.offset_at(by_before) == before, self.offset_at(by_after) == after) {
			(true, false) => by_before,
			(false, true) => by_after,
			_ => by_before.max(by_after),
		})
	}
}

#[derive(Debug, Clone, Copy)]
enum DstDateRule {
	/// `M<month>.<week>.<weekday>` (month 1..=12, week 1..=5 where 5 = last, weekday
	/// 0=Sun..=6=Sat).
	MonthWeekDay {
		month: u32,
		week: u32,
		weekday: u32,
	},
	/// `J<day>` (1..=365, ignoring Feb 29).
	JulianNoLeap(u32),
	/// `<day>` (0..=365, zero-based including Feb 29).
	JulianZero(u32),
}

#[derive(Debug, Clone, Copy)]
struct DstTransition {
	date: DstDateRule,
	/// Seconds after local midnight (may be negative or >= 86400 per POSIX).
	secs: i64,
}

#[derive(Debug, Clone, Copy)]
struct PosixTz {
	std_offset: i32,
	dst: Option<(i32, DstTransition, DstTransition)>,
}

impl PosixTz {
	fn offset_at(&self, utc: NaiveDateTime) -> i32 {
		let Some((dst_offset, start, end)) = self.dst else {
			return self.std_offset;
		};
		let year = utc.year();
		let Some(start_utc) = transition_utc(year, start, self.std_offset) else {
			return self.std_offset;
		};
		let Some(end_utc) = transition_utc(year, end, dst_offset) else {
			return self.std_offset;
		};
		let in_dst = if start_utc <= end_utc {
			utc >= start_utc && utc < end_utc
		} else {
			// Southern hemisphere: DST spans New Year.
			utc >= start_utc || utc < end_utc
		};
		if in_dst {
			dst_offset
		} else {
			self.std_offset
		}
	}
}

fn transition_utc(year: i32, rule: DstTransition, current_offset: i32) -> Option<NaiveDateTime> {
	let date = match rule.date {
		DstDateRule::MonthWeekDay {
			month,
			week,
			weekday,
		} => {
			if week == 5 {
				let (ny, nm) = if month == 12 {
					(year + 1, 1)
				} else {
					(year, month + 1)
				};
				let last = NaiveDate::from_ymd_opt(ny, nm, 1)?.pred_opt()?;
				let last_wd = last.weekday().num_days_from_sunday();
				let back = (last_wd + 7 - weekday) % 7;
				last.checked_sub_days(chrono::Days::new(u64::from(back)))?
			} else {
				let first = NaiveDate::from_ymd_opt(year, month, 1)?;
				let first_wd = first.weekday().num_days_from_sunday();
				let fwd = (weekday + 7 - first_wd) % 7 + (week - 1) * 7;
				first.checked_add_days(chrono::Days::new(u64::from(fwd)))?
			}
		}
		DstDateRule::JulianNoLeap(day) => {
			let jan1 = NaiveDate::from_ymd_opt(year, 1, 1)?;
			let leap_extra = u64::from(jan1.leap_year() && day >= 60);
			jan1.checked_add_days(chrono::Days::new(u64::from(day.saturating_sub(1)) + leap_extra))?
		}
		DstDateRule::JulianZero(day) => {
			let jan1 = NaiveDate::from_ymd_opt(year, 1, 1)?;
			jan1.checked_add_days(chrono::Days::new(u64::from(day)))?
		}
	};
	let local = date.and_time(NaiveTime::MIN).checked_add_signed(TimeDelta::seconds(rule.secs))?;
	local.checked_sub_signed(TimeDelta::seconds(i64::from(current_offset)))
}

fn parse_posix_tz(spec: &str) -> Option<PosixTz> {
	let (rest, _) = take_posix_name(spec)?;
	let (std_west, rest) = take_posix_offset(rest)?;
	let std_offset = i32::try_from(-std_west).ok()?;
	if rest.is_empty() {
		return Some(PosixTz {
			std_offset,
			dst: None,
		});
	}
	let (rest, _) = take_posix_name(rest)?;
	let (dst_offset, rest) = if let Some(comma_rest) = rest.strip_prefix(',') {
		(std_offset.checked_add(3600)?, comma_rest)
	} else {
		let (dst_west, after) = take_posix_offset(rest)?;
		let comma_rest = after.strip_prefix(',')?;
		(i32::try_from(-dst_west).ok()?, comma_rest)
	};
	let (start_str, end_str) = rest.split_once(',')?;
	let start = parse_posix_transition(start_str)?;
	let end = parse_posix_transition(end_str)?;
	Some(PosixTz {
		std_offset,
		dst: Some((dst_offset, start, end)),
	})
}

fn take_posix_name(s: &str) -> Option<(&str, &str)> {
	if let Some(rest) = s.strip_prefix('<') {
		let (name, after) = rest.split_once('>')?;
		if name.is_empty() {
			return None;
		}
		Some((after, name))
	} else {
		let len = s.bytes().take_while(u8::is_ascii_alphabetic).count();
		if len == 0 {
			return None;
		}
		Some((&s[len..], &s[..len]))
	}
}

fn take_posix_offset(s: &str) -> Option<(i64, &str)> {
	let (sign, rest) = match s.as_bytes().first() {
		Some(b'+') => (1i64, &s[1..]),
		Some(b'-') => (-1i64, &s[1..]),
		_ => (1i64, s),
	};
	let end = rest.find(|c: char| !c.is_ascii_digit() && c != ':').unwrap_or(rest.len());
	let (offset_str, tail) = rest.split_at(end);
	let secs = parse_hms_seconds(offset_str, 167)?;
	Some((sign * secs, tail))
}

fn parse_hms_seconds(s: &str, max_hours: u32) -> Option<i64> {
	let mut parts = s.split(':');
	let hours: u32 = parts.next()?.parse().ok()?;
	if hours > max_hours {
		return None;
	}
	let mins: u32 = match parts.next() {
		Some(m) => {
			let v: u32 = m.parse().ok()?;
			if v > 59 {
				return None;
			}
			v
		}
		None => 0,
	};
	let secs: u32 = match parts.next() {
		Some(sc) => {
			let v: u32 = sc.parse().ok()?;
			if v > 59 {
				return None;
			}
			v
		}
		None => 0,
	};
	if parts.next().is_some() {
		return None;
	}
	Some(i64::from(hours) * 3600 + i64::from(mins) * 60 + i64::from(secs))
}

fn parse_posix_transition(s: &str) -> Option<DstTransition> {
	let (date_part, time_part) = match s.split_once('/') {
		Some((d, t)) => (d, Some(t)),
		None => (s, None),
	};
	let date = if let Some(m_spec) = date_part.strip_prefix('M') {
		let mut parts = m_spec.split('.');
		let month: u32 = parts.next()?.parse().ok()?;
		let week: u32 = parts.next()?.parse().ok()?;
		let weekday: u32 = parts.next()?.parse().ok()?;
		if parts.next().is_some()
			|| !(1..=12).contains(&month)
			|| !(1..=5).contains(&week)
			|| weekday > 6
		{
			return None;
		}
		DstDateRule::MonthWeekDay {
			month,
			week,
			weekday,
		}
	} else if let Some(j_spec) = date_part.strip_prefix('J') {
		let day: u32 = j_spec.parse().ok()?;
		if !(1..=365).contains(&day) {
			return None;
		}
		DstDateRule::JulianNoLeap(day)
	} else {
		let day: u32 = date_part.parse().ok()?;
		if day > 365 {
			return None;
		}
		DstDateRule::JulianZero(day)
	};
	let secs = match time_part {
		None => 2 * 3600,
		Some(t) => {
			let (sign, rest) = match t.as_bytes().first() {
				Some(b'-') => (-1i64, &t[1..]),
				Some(b'+') => (1i64, &t[1..]),
				_ => (1i64, t),
			};
			sign * parse_hms_seconds(rest, 167)?
		}
	};
	Some(DstTransition {
		date,
		secs,
	})
}

/// Parses an RFC 8536 TZif binary file (v1, v2, v3, or v4).
fn parse_tzif(bytes: &[u8]) -> Option<TzRule> {
	if bytes.len() < 44 || &bytes[0..4] != b"TZif" {
		return None;
	}
	let version = bytes[4];
	let read_u32 = |off: usize| -> Option<usize> {
		let slice: [u8; 4] = bytes.get(off..off + 4)?.try_into().ok()?;
		usize::try_from(u32::from_be_bytes(slice)).ok()
	};
	let v1_isutcnt = read_u32(20)?;
	let v1_isstdcnt = read_u32(24)?;
	let v1_leapcnt = read_u32(28)?;
	let v1_timecnt = read_u32(32)?;
	let v1_typecnt = read_u32(36)?;
	let v1_charcnt = read_u32(40)?;

	let (header_off, is_64bit) = if matches!(version, b'2' | b'3' | b'4') {
		let v1_body = v1_timecnt
			.checked_mul(5)?
			.checked_add(v1_typecnt.checked_mul(6)?)?
			.checked_add(v1_charcnt)?
			.checked_add(v1_leapcnt.checked_mul(8)?)?
			.checked_add(v1_isstdcnt)?
			.checked_add(v1_isutcnt)?;
		let off = 44usize.checked_add(v1_body)?;
		if bytes.get(off..off + 4) != Some(b"TZif") {
			return None;
		}
		(off, true)
	} else {
		(0, false)
	};

	let isutcnt = read_u32(header_off + 20)?;
	let isstdcnt = read_u32(header_off + 24)?;
	let leapcnt = read_u32(header_off + 28)?;
	let timecnt = read_u32(header_off + 32)?;
	let typecnt = read_u32(header_off + 36)?;
	let charcnt = read_u32(header_off + 40)?;
	if typecnt == 0 {
		return None;
	}

	let time_size = if is_64bit {
		8usize
	} else {
		4usize
	};
	let leap_size = if is_64bit {
		12usize
	} else {
		8usize
	};
	let times_off = header_off + 44;
	let indices_off = times_off.checked_add(timecnt.checked_mul(time_size)?)?;
	let types_off = indices_off.checked_add(timecnt)?;
	let chars_off = types_off.checked_add(typecnt.checked_mul(6)?)?;
	let footer_off = chars_off
		.checked_add(charcnt)?
		.checked_add(leapcnt.checked_mul(leap_size)?)?
		.checked_add(isstdcnt)?
		.checked_add(isutcnt)?;
	if footer_off > bytes.len() {
		return None;
	}

	let mut ttinfos = Vec::with_capacity(typecnt);
	for i in 0..typecnt {
		let base = types_off + i * 6;
		let utoff = i32::from_be_bytes(bytes.get(base..base + 4)?.try_into().ok()?);
		let isdst = *bytes.get(base + 4)? != 0;
		ttinfos.push((utoff, isdst));
	}
	let initial_offset = ttinfos.iter().find(|&&(_, isdst)| !isdst).unwrap_or(&ttinfos[0]).0;

	let mut transitions = Vec::with_capacity(timecnt);
	for i in 0..timecnt {
		let t = if is_64bit {
			let base = times_off + i * 8;
			i64::from_be_bytes(bytes.get(base..base + 8)?.try_into().ok()?)
		} else {
			let base = times_off + i * 4;
			i64::from(i32::from_be_bytes(bytes.get(base..base + 4)?.try_into().ok()?))
		};
		let idx = usize::from(*bytes.get(indices_off + i)?);
		let &(utoff, _) = ttinfos.get(idx)?;
		transitions.push((t, utoff));
	}

	let footer = if is_64bit && footer_off < bytes.len() {
		let tail = std::str::from_utf8(&bytes[footer_off..]).ok()?;
		let inner = tail.strip_prefix('\n')?.strip_suffix('\n')?.trim();
		if inner.is_empty() {
			None
		} else {
			parse_posix_tz(inner)
		}
	} else {
		None
	};

	Some(TzRule::Tzif {
		transitions,
		initial_offset,
		footer,
	})
}

fn parse_iso_offset(s: &str) -> Option<i32> {
	let (sign, rest) = match s.as_bytes().first() {
		Some(b'+') => (1i64, &s[1..]),
		Some(b'-') => (-1i64, &s[1..]),
		_ => return None,
	};
	if rest.is_empty() {
		return None;
	}
	let secs = if rest.contains(':') {
		parse_hms_seconds(rest, 167)?
	} else if rest.len() == 4 && rest.bytes().all(|b| b.is_ascii_digit()) {
		let hours: u32 = rest[0..2].parse().ok()?;
		let mins: u32 = rest[2..4].parse().ok()?;
		if hours > 23 || mins > 59 {
			return None;
		}
		i64::from(hours) * 3600 + i64::from(mins) * 60
	} else if (1..=3).contains(&rest.len()) && rest.bytes().all(|b| b.is_ascii_digit()) {
		let hours: u32 = rest.parse().ok()?;
		if hours >= 168 {
			return None;
		}
		i64::from(hours) * 3600
	} else {
		return None;
	};
	i32::try_from(sign * secs).ok()
}

/// Standard PostgreSQL abbreviations and fallback IANA rules when `/usr/share/zoneinfo` is absent.
fn builtin_timezone(lower: &str) -> Option<TzRule> {
	// Zero-offset aliases.
	if matches!(
		lower,
		"utc"
			| "gmt" | "z"
			| "uct" | "universal"
			| "greenwich"
			| "etc/utc"
			| "etc/gmt"
			| "etc/gmt0"
			| "etc/gmt+0"
			| "etc/gmt-0"
			| "etc/uct"
			| "etc/universal"
			| "etc/greenwich"
			| "gmt0"
	) {
		return Some(TzRule::Fixed(0));
	}
	// Fixed abbreviations (PostgreSQL default timezone_abbreviations).
	let fixed_hours_mins: Option<(i32, i32)> = match lower {
		"est" | "cdt" | "cot" | "pet" => Some((-5, 0)),
		"edt" | "ast" | "vet" => Some((-4, 0)),
		"cst" | "mdt" => Some((-6, 0)),
		"mst" | "pdt" => Some((-7, 0)),
		"pst" | "akdt" => Some((-8, 0)),
		"akst" => Some((-9, 0)),
		"hst" => Some((-10, 0)),
		"adt" | "art" | "brt" => Some((-3, 0)),
		"wet" => Some((0, 0)),
		"west" | "bst" | "cet" => Some((1, 0)),
		"cest" | "eet" => Some((2, 0)),
		"eest" | "msk" | "eat" => Some((3, 0)),
		"gst" => Some((4, 0)),
		"pkt" => Some((5, 0)),
		"ist" => Some((5, 30)),
		"wib" | "ict" => Some((7, 0)),
		"hkt" | "sgt" | "pht" | "awst" => Some((8, 0)),
		"jst" | "kst" => Some((9, 0)),
		"acst" => Some((9, 30)),
		"aest" => Some((10, 0)),
		"acdt" => Some((10, 30)),
		"aedt" => Some((11, 0)),
		"nzst" => Some((12, 0)),
		"nzdt" => Some((13, 0)),
		_ => None,
	};
	if let Some((h, m)) = fixed_hours_mins {
		let sign = if h < 0 {
			-1
		} else {
			1
		};
		return Some(TzRule::Fixed(h * 3600 + sign * m * 60));
	}
	// Etc/GMT+N and Etc/GMT-N (POSIX inverted sign: Etc/GMT+5 is UTC-5).
	if let Some(rest) = lower.strip_prefix("etc/gmt") {
		let (sign, digits) = if let Some(d) = rest.strip_prefix('+') {
			(-1i32, d)
		} else if let Some(d) = rest.strip_prefix('-') {
			(1i32, d)
		} else {
			return None;
		};
		if let Ok(hours) = digits.parse::<i32>()
			&& (0..=14).contains(&hours)
		{
			return Some(TzRule::Fixed(sign * hours * 3600));
		}
	}
	// Major IANA fallback POSIX rules for platforms without `/usr/share/zoneinfo`.
	let posix_spec = match lower {
		"america/new_york" | "america/toronto" | "america/detroit" | "us/eastern" | "est5edt" => {
			"EST5EDT,M3.2.0,M11.1.0"
		}
		"america/chicago" | "america/winnipeg" | "us/central" | "cst6cdt" => {
			"CST6CDT,M3.2.0,M11.1.0"
		}
		"america/denver" | "america/edmonton" | "us/mountain" | "mst7mdt" => {
			"MST7MDT,M3.2.0,M11.1.0"
		}
		"america/los_angeles" | "america/vancouver" | "us/pacific" | "pst8pdt" => {
			"PST8PDT,M3.2.0,M11.1.0"
		}
		"america/anchorage" | "us/alaska" => "AKST9AKDT,M3.2.0,M11.1.0",
		"america/phoenix" | "us/arizona" => "MST7",
		"pacific/honolulu" | "us/hawaii" => "HST10",
		"america/mexico_city" => "CST6",
		"america/sao_paulo" | "america/argentina/buenos_aires" => "BRT3",
		"europe/london" | "europe/dublin" | "europe/lisbon" => "GMT0BST,M3.5.0/1,M10.5.0",
		"europe/paris" | "europe/berlin" | "europe/amsterdam" | "europe/brussels"
		| "europe/madrid" | "europe/rome" | "europe/zurich" | "europe/vienna"
		| "europe/stockholm" | "europe/warsaw" | "europe/prague" | "europe/oslo"
		| "europe/copenhagen" => "CET-1CEST,M3.5.0,M10.5.0/3",
		"europe/athens" | "europe/helsinki" | "europe/bucharest" | "europe/kyiv"
		| "europe/kiev" | "europe/sofia" => "EET-2EEST,M3.5.0/3,M10.5.0/4",
		"europe/istanbul" | "europe/moscow" => "MSK-3",
		"asia/dubai" => "GST-4",
		"asia/kolkata" | "asia/calcutta" => "IST-5:30",
		"asia/kathmandu" => "NPT-5:45",
		"asia/bangkok" | "asia/jakarta" | "asia/ho_chi_minh" => "ICT-7",
		"asia/shanghai" | "asia/hong_kong" | "asia/singapore" | "asia/taipei" | "asia/manila"
		| "australia/perth" => "CST-8",
		"asia/tokyo" | "asia/seoul" => "JST-9",
		"australia/brisbane" => "AEST-10",
		"australia/sydney" | "australia/melbourne" => "AEST-10AEDT,M10.1.0,M4.1.0/3",
		"australia/adelaide" => "ACST-9:30ACDT,M10.1.0,M4.1.0/3",
		"pacific/auckland" => "NZST-12NZDT,M9.5.0,M4.1.0/3",
		"africa/johannesburg" | "africa/cairo" => "SAST-2",
		"africa/lagos" => "WAT-1",
		_ => return None,
	};
	parse_posix_tz(posix_spec).map(TzRule::Posix)
}

fn is_safe_zoneinfo_path(name: &str) -> bool {
	if name.is_empty() || name.len() > MAX_TIMEZONE_NAME_LEN || name.starts_with('/') {
		return false;
	}
	for segment in name.split('/') {
		if segment.is_empty()
			|| segment == "."
			|| segment == ".."
			|| !segment
				.bytes()
				.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'+'))
		{
			return false;
		}
	}
	true
}

fn load_system_zoneinfo(name: &str) -> Option<TzRule> {
	if !is_safe_zoneinfo_path(name) {
		return None;
	}
	let base = std::path::Path::new("/usr/share/zoneinfo");
	if let Ok(bytes) = std::fs::read(base.join(name))
		&& let Some(rule) = parse_tzif(&bytes)
	{
		return Some(rule);
	}
	// Case-insensitive directory walk for Linux filesystems when the client wrote
	// `america/new_york`.
	let mut current = base.to_path_buf();
	for segment in name.split('/') {
		let entries = std::fs::read_dir(&current).ok()?;
		let mut found = None;
		for entry in entries.flatten() {
			let fname = entry.file_name();
			if let Some(s) = fname.to_str()
				&& s.eq_ignore_ascii_case(segment)
			{
				found = Some(entry.path());
				break;
			}
		}
		current = found?;
	}
	let bytes = std::fs::read(&current).ok()?;
	parse_tzif(&bytes)
}

fn timezone_cache() -> &'static RwLock<HashMap<String, Arc<TzRule>>> {
	static CACHE: OnceLock<RwLock<HashMap<String, Arc<TzRule>>>> = OnceLock::new();
	CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn resolve_timezone(raw: &str) -> Result<Arc<TzRule>> {
	let key = raw.to_ascii_lowercase();
	if let Ok(cache) = timezone_cache().read()
		&& let Some(rule) = cache.get(&key)
	{
		return Ok(Arc::clone(rule));
	}

	let parsed = if let Some(offset) = parse_iso_offset(raw) {
		Some(TzRule::Fixed(offset))
	} else if let Some(rule) = load_system_zoneinfo(raw) {
		Some(rule)
	} else if let Some(rule) = builtin_timezone(&key) {
		Some(rule)
	} else {
		parse_posix_tz(&raw.to_ascii_uppercase()).map(TzRule::Posix)
	};

	let Some(rule) = parsed else {
		bail!("time zone \"{raw}\" not recognized");
	};
	let rule = Arc::new(rule);
	if let Ok(mut cache) = timezone_cache().write()
		&& cache.len() < 1024
	{
		cache.insert(key, Arc::clone(&rule));
	}
	Ok(rule)
}

fn series_int_arg(value: &Value, name: &str) -> Result<i64> {
	if let Value::Number(Number::Int(n)) = value {
		Ok(*n)
	} else {
		bail!(
			"Incorrect arguments for generate_series ({name}). Expected an integer, found {}",
			value.kind_of()
		)
	}
}

/// `sql::generate_series(start, stop, step)`: PostgreSQL integer `generate_series(start, stop,
/// step)`.
///
/// Returns `[]` if any argument is nullish or if `start` is already past `stop` in the direction
/// of `step`. Refuses `step == 0` with PostgreSQL's message `"step size cannot equal zero"`.
///
/// The series is materialised as one array, so it is held to the generation allocation limit
/// (`SURREAL_GENERATION_ALLOCATION_LIMIT`) that bounds `array::range` and the other generating
/// builtins: a series whose values would take more than the limit is refused before any is made.
pub fn generate_series((start, stop, step): (Value, Value, Value)) -> Result<Value> {
	if start.is_nullish() || stop.is_nullish() || step.is_nullish() {
		return Ok(Value::Array(Array::new()));
	}
	let start = series_int_arg(&start, "start")?;
	let stop = series_int_arg(&stop, "stop")?;
	let step = series_int_arg(&step, "step")?;
	if step == 0 {
		bail!("step size cannot equal zero");
	}
	if (step > 0 && start > stop) || (step < 0 && start < stop) {
		return Ok(Value::Array(Array::new()));
	}
	let count = ((i128::from(stop) - i128::from(start)) / i128::from(step)) + 1;
	let limit = *surrealdb_cnf::GENERATION_ALLOCATION_LIMIT;
	let bytes = count.saturating_mul(std::mem::size_of::<Value>() as i128);
	if count < 0 || bytes > limit as i128 {
		bail!(crate::expr::Error::InvalidFunctionArguments {
			name: "generate_series".to_owned(),
			message: format!("Output must not exceed {limit} bytes."),
		});
	}
	let count = count as usize;
	let mut out = Vec::with_capacity(count);
	let mut current = i128::from(start);
	let delta = i128::from(step);
	for _ in 0..count {
		out.push(Value::Number(Number::Int(current as i64)));
		current += delta;
	}
	Ok(Value::Array(Array::from(out)))
}

fn json_element_to_text(value: Value) -> Result<Value> {
	if value.is_nullish() {
		return Ok(Value::Null);
	}
	if let Value::String(s) = value {
		return Ok(Value::String(s));
	}
	let public_val = crate::val::convert_value_to_public_value(value)?;
	let encoded = crate::rpc::format::json::encode_str(public_val)
		.map_err(|_| anyhow::anyhow!("cannot encode JSON element as text"))?;
	Ok(Value::from(encoded))
}

/// `sql::json_array_elements(doc, as_text)`: PostgreSQL `json[b]_array_elements[_text](doc)`.
pub fn json_array_elements((doc, as_text): (Value, Value)) -> Result<Value> {
	if doc.is_nullish() {
		return Ok(Value::Array(Array::new()));
	}
	let as_text = matches!(as_text, Value::Bool(true));
	let Value::Array(items) = doc else {
		bail!("cannot extract elements from a non-array");
	};
	if !as_text {
		return Ok(Value::Array(items));
	}
	let mut out = Vec::with_capacity(items.len());
	for item in items {
		out.push(json_element_to_text(item)?);
	}
	Ok(Value::Array(Array::from(out)))
}

/// `sql::json_object_keys(doc)`: PostgreSQL `json[b]_object_keys(doc)`.
pub fn json_object_keys((doc,): (Value,)) -> Result<Value> {
	if doc.is_nullish() {
		return Ok(Value::Array(Array::new()));
	}
	let Value::Object(obj) = doc else {
		bail!("cannot call jsonb_object_keys on a non-object");
	};
	let keys: Vec<Value> = obj.into_iter().map(|(k, _)| Value::from(k)).collect();
	Ok(Value::Array(Array::from(keys)))
}

/// `sql::json_each_values(doc, as_text)`: value column of PostgreSQL `json[b]_each[_text](doc)`,
/// emitted in the exact same deterministic key order as [`json_object_keys`].
pub fn json_each_values((doc, as_text): (Value, Value)) -> Result<Value> {
	if doc.is_nullish() {
		return Ok(Value::Array(Array::new()));
	}
	let as_text = matches!(as_text, Value::Bool(true));
	let Value::Object(obj) = doc else {
		bail!("cannot deconstruct a non-object");
	};
	let mut vals = Vec::with_capacity(obj.len());
	for (_, v) in obj {
		if as_text {
			vals.push(json_element_to_text(v)?);
		} else {
			vals.push(v);
		}
	}
	Ok(Value::Array(Array::from(vals)))
}

/// Maximum byte count accepted by `sql::pg_gen_random_bytes`, matching PostgreSQL `pgcrypto`.
const MAX_PG_RANDOM_BYTES: usize = 1024;

/// Maximum encoded/decoded byte length for `sql::pg_encode` / `sql::pg_decode` (16 MiB).
const MAX_PG_CODEC_BYTES: usize = 16 * 1024 * 1024;

fn bytes_from_value(func: &str, value: &Value) -> Result<Vec<u8>> {
	if let Value::Bytes(b) = value {
		Ok(b.as_ref().to_vec())
	} else if let Value::String(s) = value {
		Ok(s.as_str().as_bytes().to_vec())
	} else {
		bail!(
			"Incorrect arguments for function {func}(). Expected bytea or text, found {}",
			value.kind_of()
		)
	}
}

/// RFC 1321 MD5 digest over an arbitrary byte slice.
fn md5_bytes(input: &[u8]) -> [u8; 16] {
	const S: [u32; 64] = [
		7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
		9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
		15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
	];
	const K: [u32; 64] = [
		0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
		0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
		0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
		0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
		0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
		0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
		0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
		0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
		0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
		0xeb86d391,
	];

	let bit_len = (input.len() as u64).wrapping_mul(8);
	let mut msg = Vec::with_capacity(input.len() + 72);
	msg.extend_from_slice(input);
	msg.push(0x80);
	while msg.len() % 64 != 56 {
		msg.push(0);
	}
	msg.extend_from_slice(&bit_len.to_le_bytes());

	let mut a0: u32 = 0x67452301;
	let mut b0: u32 = 0xefcdab89;
	let mut c0: u32 = 0x98badcfe;
	let mut d0: u32 = 0x10325476;

	for chunk in msg.chunks_exact(64) {
		let mut m = [0u32; 16];
		for (i, word) in chunk.chunks_exact(4).enumerate() {
			m[i] = u32::from_le_bytes([word[0], word[1], word[2], word[3]]);
		}
		let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
		for i in 0..64 {
			let (f, g) = match i {
				0..=15 => ((b & c) | ((!b) & d), i),
				16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
				32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
				_ => (c ^ (b | (!d)), (7 * i) % 16),
			};
			let f = f.wrapping_add(a).wrapping_add(K[i]).wrapping_add(m[g]);
			a = d;
			d = c;
			c = b;
			b = b.wrapping_add(f.rotate_left(S[i]));
		}
		a0 = a0.wrapping_add(a);
		b0 = b0.wrapping_add(b);
		c0 = c0.wrapping_add(c);
		d0 = d0.wrapping_add(d);
	}

	let mut out = [0u8; 16];
	out[0..4].copy_from_slice(&a0.to_le_bytes());
	out[4..8].copy_from_slice(&b0.to_le_bytes());
	out[8..12].copy_from_slice(&c0.to_le_bytes());
	out[12..16].copy_from_slice(&d0.to_le_bytes());
	out
}

/// RFC 2104 HMAC-MD5 over arbitrary byte slices.
fn hmac_md5_bytes(key: &[u8], data: &[u8]) -> [u8; 16] {
	let mut block = [0u8; 64];
	if key.len() > 64 {
		let hashed = md5_bytes(key);
		block[..16].copy_from_slice(&hashed);
	} else {
		block[..key.len()].copy_from_slice(key);
	}
	let mut inner = Vec::with_capacity(64 + data.len());
	for byte in block {
		inner.push(byte ^ 0x36);
	}
	inner.extend_from_slice(data);
	let inner_hash = md5_bytes(&inner);

	let mut outer = [0u8; 64 + 16];
	for (i, byte) in block.iter().enumerate() {
		outer[i] = byte ^ 0x5c;
	}
	outer[64..].copy_from_slice(&inner_hash);
	md5_bytes(&outer)
}

/// `sql::pg_digest(data, type)`: PostgreSQL `pgcrypto` `digest(bytea|text, text) -> bytea`.
pub fn pg_digest((data, alg): (Value, Value)) -> Result<Value> {
	use sha2::Digest as _;
	if data.is_nullish() || alg.is_nullish() {
		return Ok(Value::Null);
	}
	let input = bytes_from_value("digest", &data)?;
	let Value::String(alg_str) = alg else {
		bail!(
			"Incorrect arguments for function digest(). Expected a string algorithm, found {}",
			alg.kind_of()
		);
	};
	let digest_bytes: Vec<u8> = match alg_str.as_str().to_ascii_lowercase().as_str() {
		"md5" => md5_bytes(&input).to_vec(),
		"sha1" => sha1::Sha1::digest(&input).to_vec(),
		"sha224" => sha2::Sha224::digest(&input).to_vec(),
		"sha256" => sha2::Sha256::digest(&input).to_vec(),
		"sha384" => sha2::Sha384::digest(&input).to_vec(),
		"sha512" => sha2::Sha512::digest(&input).to_vec(),
		other => bail!("No such hash algorithm: {other}"),
	};
	Ok(Value::Bytes(Bytes::from(digest_bytes)))
}

/// `sql::pg_hmac(data, key, type)`: PostgreSQL `pgcrypto` `hmac(bytea|text, bytea|text, text) ->
/// bytea`.
pub fn pg_hmac((data, key, alg): (Value, Value, Value)) -> Result<Value> {
	use hmac::{Hmac, Mac};
	if data.is_nullish() || key.is_nullish() || alg.is_nullish() {
		return Ok(Value::Null);
	}
	let input = bytes_from_value("hmac", &data)?;
	let key_bytes = bytes_from_value("hmac", &key)?;
	let Value::String(alg_str) = alg else {
		bail!(
			"Incorrect arguments for function hmac(). Expected a string algorithm, found {}",
			alg.kind_of()
		);
	};
	let mac_bytes: Vec<u8> = match alg_str.as_str().to_ascii_lowercase().as_str() {
		"md5" => hmac_md5_bytes(&key_bytes, &input).to_vec(),
		"sha1" => {
			let mut mac = Hmac::<sha1::Sha1>::new_from_slice(&key_bytes)
				.map_err(|_| anyhow::anyhow!("invalid HMAC key"))?;
			mac.update(&input);
			mac.finalize().into_bytes().to_vec()
		}
		"sha224" => {
			let mut mac = Hmac::<sha2::Sha224>::new_from_slice(&key_bytes)
				.map_err(|_| anyhow::anyhow!("invalid HMAC key"))?;
			mac.update(&input);
			mac.finalize().into_bytes().to_vec()
		}
		"sha256" => {
			let mut mac = Hmac::<sha2::Sha256>::new_from_slice(&key_bytes)
				.map_err(|_| anyhow::anyhow!("invalid HMAC key"))?;
			mac.update(&input);
			mac.finalize().into_bytes().to_vec()
		}
		"sha384" => {
			let mut mac = Hmac::<sha2::Sha384>::new_from_slice(&key_bytes)
				.map_err(|_| anyhow::anyhow!("invalid HMAC key"))?;
			mac.update(&input);
			mac.finalize().into_bytes().to_vec()
		}
		"sha512" => {
			let mut mac = Hmac::<sha2::Sha512>::new_from_slice(&key_bytes)
				.map_err(|_| anyhow::anyhow!("invalid HMAC key"))?;
			mac.update(&input);
			mac.finalize().into_bytes().to_vec()
		}
		other => bail!("No such hash algorithm: {other}"),
	};
	Ok(Value::Bytes(Bytes::from(mac_bytes)))
}

/// `sql::pg_gen_random_bytes(count)`: PostgreSQL `pgcrypto` `gen_random_bytes(integer) -> bytea`.
pub fn pg_gen_random_bytes((count,): (Value,)) -> Result<Value> {
	use rand::RngCore;
	if count.is_nullish() {
		return Ok(Value::Null);
	}
	let n = if let Value::Number(num) = count {
		match num {
			Number::Int(n) => n,
			Number::I32(n) => i64::from(n),
			Number::I16(n) => i64::from(n),
			Number::I8(n) => i64::from(n),
			Number::U32(n) => i64::from(n),
			Number::U16(n) => i64::from(n),
			Number::U8(n) => i64::from(n),
			Number::U64(n) => {
				i64::try_from(n).map_err(|_| anyhow::anyhow!("Length not in range"))?
			}
			Number::Float(_)
			| Number::F16(_)
			| Number::F32(_)
			| Number::Decimal(_)
			| Number::BigDecimal(_) => {
				bail!(
					"Incorrect arguments for function gen_random_bytes(). Expected an integer, found {}",
					Value::Number(num).kind_of()
				);
			}
		}
	} else {
		bail!(
			"Incorrect arguments for function gen_random_bytes(). Expected an integer, found {}",
			count.kind_of()
		);
	};
	if n < 1 || n > MAX_PG_RANDOM_BYTES as i64 {
		bail!("Length not in range");
	}
	let mut buf = vec![0u8; n as usize];
	rand::rng().fill_bytes(&mut buf);
	Ok(Value::Bytes(Bytes::from(buf)))
}

/// `sql::pg_encode(data, format)`: PostgreSQL `encode(bytea, text) -> text`.
pub fn pg_encode((data, fmt): (Value, Value)) -> Result<Value> {
	use base64::Engine as _;
	if data.is_nullish() || fmt.is_nullish() {
		return Ok(Value::Null);
	}
	let input = bytes_from_value("encode", &data)?;
	if input.len() > MAX_PG_CODEC_BYTES {
		bail!("encode input exceeds maximum allowed length");
	}
	let Value::String(fmt_str) = fmt else {
		bail!(
			"Incorrect arguments for function encode(). Expected a string format, found {}",
			fmt.kind_of()
		);
	};
	let encoded = match fmt_str.as_str().to_ascii_lowercase().as_str() {
		"hex" => hex::encode(&input),
		"base64" => {
			let raw = base64::engine::general_purpose::STANDARD.encode(&input);
			// PostgreSQL inserts a newline every 76 characters when the base64 text exceeds 76
			// chars.
			if raw.len() <= 76 {
				raw
			} else {
				let mut wrapped = String::with_capacity(raw.len() + raw.len() / 76);
				for (idx, chunk) in raw.as_bytes().chunks(76).enumerate() {
					if idx > 0 {
						wrapped.push('\n');
					}
					if let Ok(s) = std::str::from_utf8(chunk) {
						wrapped.push_str(s);
					}
				}
				wrapped
			}
		}
		"escape" => {
			let mut out = String::with_capacity(input.len());
			for &b in &input {
				if b == b'\\' {
					out.push_str("\\\\");
				} else if (0x20..0x7f).contains(&b) {
					out.push(b as char);
				} else {
					out.push_str(&format!("\\{b:03o}"));
				}
			}
			out
		}
		other => bail!("unrecognized encoding: \"{other}\""),
	};
	Ok(Value::from(encoded))
}

/// `sql::pg_decode(text, format)`: PostgreSQL `decode(text, text) -> bytea`.
pub fn pg_decode((text, fmt): (Value, Value)) -> Result<Value> {
	use base64::Engine as _;
	if text.is_nullish() || fmt.is_nullish() {
		return Ok(Value::Null);
	}
	let Value::String(s) = text else {
		bail!(
			"Incorrect arguments for function decode(). Expected a string, found {}",
			text.kind_of()
		);
	};
	if s.len() > MAX_PG_CODEC_BYTES {
		bail!("decode input exceeds maximum allowed length");
	}
	let Value::String(fmt_str) = fmt else {
		bail!(
			"Incorrect arguments for function decode(). Expected a string format, found {}",
			fmt.kind_of()
		);
	};
	let bytes = match fmt_str.as_str().to_ascii_lowercase().as_str() {
		"hex" => hex::decode(s.as_str()).map_err(|_| {
			anyhow::anyhow!("invalid hexadecimal data: odd number of digits or invalid digit")
		})?,
		"base64" => {
			let cleaned: String =
				s.as_str().chars().filter(|c| !matches!(c, ' ' | '\t' | '\n' | '\r')).collect();
			base64::engine::general_purpose::STANDARD
				.decode(&cleaned)
				.map_err(|_| anyhow::anyhow!("invalid base64 data"))?
		}
		"escape" => {
			let raw = s.as_str().as_bytes();
			let mut out = Vec::with_capacity(raw.len());
			let mut i = 0;
			while i < raw.len() {
				if raw[i] != b'\\' {
					out.push(raw[i]);
					i += 1;
					continue;
				}
				if i + 1 >= raw.len() {
					bail!("invalid input syntax for type bytea");
				}
				if raw[i + 1] == b'\\' {
					out.push(b'\\');
					i += 2;
				} else if i + 3 < raw.len()
					&& (b'0'..=b'3').contains(&raw[i + 1])
					&& (b'0'..=b'7').contains(&raw[i + 2])
					&& (b'0'..=b'7').contains(&raw[i + 3])
				{
					let val = ((raw[i + 1] - b'0') << 6)
						| ((raw[i + 2] - b'0') << 3)
						| (raw[i + 3] - b'0');
					out.push(val);
					i += 4;
				} else {
					bail!("invalid input syntax for type bytea");
				}
			}
			out
		}
		other => bail!("unrecognized encoding: \"{other}\""),
	};
	Ok(Value::Bytes(Bytes::from(bytes)))
}

/// `sql::pg_timezone(zone, value)`: PostgreSQL functional form of `value AT TIME ZONE zone`.
pub fn pg_timezone((zone, value): (Value, Value)) -> Result<Value> {
	at_time_zone((value, zone))
}

/// `sql::mysql_hex(val)`: MySQL `HEX(val)` -> uppercase hexadecimal string.
pub fn mysql_hex((val,): (Value,)) -> Result<Value> {
	use crate::val::Number;
	if val.is_nullish() {
		return Ok(Value::Null);
	}
	let encoded = if let Value::Bytes(bytes) = val {
		hex::encode_upper(bytes.into_inner().as_ref())
	} else if let Value::String(s) = val {
		hex::encode_upper(s.as_bytes())
	} else if let Value::Bool(b) = val {
		if b {
			"1"
		} else {
			"0"
		}
		.to_string()
	} else if let Value::Number(num) = val {
		match num {
			Number::Int(i) => format!("{:X}", i as u64),
			Number::I8(i) => format!("{:X}", i64::from(i) as u64),
			Number::I16(i) => format!("{:X}", i64::from(i) as u64),
			Number::I32(i) => format!("{:X}", i64::from(i) as u64),
			Number::U8(u) => format!("{u:X}"),
			Number::U16(u) => format!("{u:X}"),
			Number::U32(u) => format!("{u:X}"),
			Number::U64(u) => format!("{u:X}"),
			Number::Float(f) => {
				if f.is_finite() {
					format!("{:X}", f.round() as i64 as u64)
				} else {
					"0".to_string()
				}
			}
			Number::F16(f) => {
				let v = f64::from(f.to_f32());
				if v.is_finite() {
					format!("{:X}", v.round() as i64 as u64)
				} else {
					"0".to_string()
				}
			}
			Number::F32(f) => {
				if f.is_finite() {
					format!("{:X}", f64::from(f).round() as i64 as u64)
				} else {
					"0".to_string()
				}
			}
			Number::Decimal(d) => {
				let rounded = d.round();
				let n = rounded.to_string().parse::<i64>().unwrap_or(0);
				format!("{:X}", n as u64)
			}
			Number::BigDecimal(d) => {
				let n = d.to_string().parse::<f64>().map_or(0i64, |f| {
					if f.is_finite() {
						f.round() as i64
					} else {
						0
					}
				});
				format!("{:X}", n as u64)
			}
		}
	} else {
		hex::encode_upper(val.to_raw_string().as_bytes())
	};
	Ok(Value::from(encoded))
}

/// `sql::mysql_unhex(val)`: MySQL `UNHEX(str)` -> raw bytes, or `NULL` on invalid hex digits.
pub fn mysql_unhex((val,): (Value,)) -> Result<Value> {
	if val.is_nullish() {
		return Ok(Value::Null);
	}
	let raw: String = if let Value::String(s) = val {
		s.as_str().to_owned()
	} else if let Value::Bytes(b) = val {
		match String::from_utf8(b.into_inner().to_vec()) {
			Ok(s) => s,
			Err(_) => return Ok(Value::Null),
		}
	} else {
		val.to_raw_string()
	};
	if raw.len() > MAX_PG_CODEC_BYTES {
		bail!("unhex input exceeds maximum allowed length");
	}
	if !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
		return Ok(Value::Null);
	}
	let padded;
	let input = if raw.len() % 2 == 1 {
		padded = format!("0{raw}");
		padded.as_str()
	} else {
		raw.as_str()
	};
	match hex::decode(input) {
		Ok(bytes) => Ok(Value::Bytes(crate::val::Bytes::from(bytes))),
		Err(_) => Ok(Value::Null),
	}
}

/// Whether `val` is a truthy MySQL swap-flag argument (`!= 0` / `true`).
fn mysql_swap_flag(val: &Value) -> bool {
	if let Value::Bool(b) = val {
		*b
	} else if let Value::Number(n) = val {
		!n.is_zero()
	} else if let Value::String(s) = val {
		s.as_str().trim().parse::<i64>().is_ok_and(|n| n != 0)
	} else {
		false
	}
}

/// `sql::mysql_uuid_to_bin(val, swap_flag)`: MySQL `UUID_TO_BIN(string_uuid [, swap_flag])`.
pub fn mysql_uuid_to_bin((val, swap_flag): (Value, Value)) -> Result<Value> {
	if val.is_nullish() {
		return Ok(Value::Null);
	}
	let raw = if let Value::String(s) = &val {
		s.as_str().to_owned()
	} else if let Value::Uuid(u) = &val {
		u.0.to_string()
	} else {
		val.to_raw_string()
	};
	let parsed = uuid::Uuid::parse_str(raw.trim())
		.map_err(|_| anyhow::anyhow!("Incorrect string value: '{raw}' for function uuid_to_bin"))?;
	let b = *parsed.as_bytes();
	let out = if mysql_swap_flag(&swap_flag) {
		[
			b[6], b[7], b[4], b[5], b[0], b[1], b[2], b[3], b[8], b[9], b[10], b[11], b[12], b[13],
			b[14], b[15],
		]
	} else {
		b
	};
	Ok(Value::Bytes(crate::val::Bytes::from(out.to_vec())))
}

/// `sql::mysql_bin_to_uuid(val, swap_flag)`: MySQL `BIN_TO_UUID(binary_uuid [, swap_flag])`.
pub fn mysql_bin_to_uuid((val, swap_flag): (Value, Value)) -> Result<Value> {
	if val.is_nullish() {
		return Ok(Value::Null);
	}
	let bytes: Vec<u8> = if let Value::Bytes(b) = val {
		b.into_inner().to_vec()
	} else if let Value::String(s) = val {
		s.as_bytes().to_vec()
	} else {
		val.to_raw_string().into_bytes()
	};
	let Ok(b) = <[u8; 16]>::try_from(bytes.as_slice()) else {
		bail!("Incorrect string value for function bin_to_uuid: expected 16 bytes");
	};
	let ordered = if mysql_swap_flag(&swap_flag) {
		[
			b[4], b[5], b[6], b[7], b[2], b[3], b[0], b[1], b[8], b[9], b[10], b[11], b[12], b[13],
			b[14], b[15],
		]
	} else {
		b
	};
	Ok(Value::from(uuid::Uuid::from_bytes(ordered).to_string()))
}

// ---------------------------------------------------------------------------
// MySQL Spatial WKT helpers (ST_GeomFromText / ST_AsText)
// ---------------------------------------------------------------------------

struct WktParser<'a> {
	src: &'a str,
	pos: usize,
}

impl<'a> WktParser<'a> {
	fn new(src: &'a str) -> Self {
		Self {
			src,
			pos: 0,
		}
	}

	fn skip_ws(&mut self) {
		while let Some(b) = self.src.as_bytes().get(self.pos) {
			if b.is_ascii_whitespace() {
				self.pos += 1;
			} else {
				break;
			}
		}
	}

	fn peek(&self) -> Option<u8> {
		self.src.as_bytes().get(self.pos).copied()
	}

	fn eat_char(&mut self, ch: u8) -> bool {
		self.skip_ws();
		if self.peek() == Some(ch) {
			self.pos += 1;
			true
		} else {
			false
		}
	}

	fn expect_char(&mut self, ch: u8) -> Result<()> {
		if self.eat_char(ch) {
			Ok(())
		} else {
			bail!("Invalid GIS data provided to function st_geomfromtext.")
		}
	}

	fn read_word(&mut self) -> Result<String> {
		self.skip_ws();
		let start = self.pos;
		while let Some(b) = self.src.as_bytes().get(self.pos) {
			if b.is_ascii_alphabetic() {
				self.pos += 1;
			} else {
				break;
			}
		}
		if self.pos == start {
			bail!("Invalid GIS data provided to function st_geomfromtext.");
		}
		Ok(self.src[start..self.pos].to_ascii_uppercase())
	}

	fn eat_empty(&mut self) -> bool {
		self.skip_ws();
		let rest = &self.src[self.pos..];
		if rest.len() >= 5
			&& rest[..5].eq_ignore_ascii_case("EMPTY")
			&& !rest.as_bytes().get(5).is_some_and(u8::is_ascii_alphanumeric)
		{
			self.pos += 5;
			true
		} else {
			false
		}
	}

	fn read_f64(&mut self) -> Result<f64> {
		self.skip_ws();
		let start = self.pos;
		while let Some(b) = self.src.as_bytes().get(self.pos) {
			if b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E') {
				self.pos += 1;
			} else {
				break;
			}
		}
		let token = &self.src[start..self.pos];
		let num: f64 = token.parse().map_err(|_| {
			anyhow::anyhow!("Invalid GIS data provided to function st_geomfromtext.")
		})?;
		if !num.is_finite() {
			bail!("Invalid GIS data provided to function st_geomfromtext.");
		}
		Ok(if num == 0.0 {
			0.0
		} else {
			num
		})
	}

	fn read_coord(&mut self) -> Result<geo_types::Coord<f64>> {
		let x = self.read_f64()?;
		let y = self.read_f64()?;
		Ok(geo_types::Coord {
			x,
			y,
		})
	}

	fn read_coord_list(&mut self) -> Result<Vec<geo_types::Coord<f64>>> {
		self.expect_char(b'(')?;
		let mut coords = Vec::new();
		coords.push(self.read_coord()?);
		while self.eat_char(b',') {
			coords.push(self.read_coord()?);
		}
		self.expect_char(b')')?;
		Ok(coords)
	}

	fn read_polygon_rings(&mut self) -> Result<geo_types::Polygon<f64>> {
		self.expect_char(b'(')?;
		let exterior = geo_types::LineString::new(self.read_coord_list()?);
		let mut interiors = Vec::new();
		while self.eat_char(b',') {
			interiors.push(geo_types::LineString::new(self.read_coord_list()?));
		}
		self.expect_char(b')')?;
		Ok(geo_types::Polygon::new(exterior, interiors))
	}

	fn parse_geometry(&mut self) -> Result<crate::val::Geometry> {
		let tag = self.read_word()?;
		match tag.as_str() {
			"POINT" => {
				self.expect_char(b'(')?;
				let coord = self.read_coord()?;
				self.expect_char(b')')?;
				Ok(crate::val::Geometry::Point(geo_types::Point(coord)))
			}
			"LINESTRING" => {
				if self.eat_empty() {
					return Ok(crate::val::Geometry::Line(geo_types::LineString::new(Vec::new())));
				}
				let coords = self.read_coord_list()?;
				Ok(crate::val::Geometry::Line(geo_types::LineString::new(coords)))
			}
			"POLYGON" => {
				if self.eat_empty() {
					return Ok(crate::val::Geometry::Polygon(geo_types::Polygon::new(
						geo_types::LineString::new(Vec::new()),
						Vec::new(),
					)));
				}
				Ok(crate::val::Geometry::Polygon(self.read_polygon_rings()?))
			}
			"MULTIPOINT" => {
				if self.eat_empty() {
					return Ok(crate::val::Geometry::MultiPoint(geo_types::MultiPoint::new(
						Vec::new(),
					)));
				}
				self.expect_char(b'(')?;
				let mut points = Vec::new();
				loop {
					self.skip_ws();
					let coord = if self.eat_char(b'(') {
						let c = self.read_coord()?;
						self.expect_char(b')')?;
						c
					} else {
						self.read_coord()?
					};
					points.push(geo_types::Point(coord));
					if !self.eat_char(b',') {
						break;
					}
				}
				self.expect_char(b')')?;
				Ok(crate::val::Geometry::MultiPoint(geo_types::MultiPoint::new(points)))
			}
			"MULTILINESTRING" => {
				if self.eat_empty() {
					return Ok(crate::val::Geometry::MultiLine(geo_types::MultiLineString::new(
						Vec::new(),
					)));
				}
				self.expect_char(b'(')?;
				let mut lines = Vec::new();
				lines.push(geo_types::LineString::new(self.read_coord_list()?));
				while self.eat_char(b',') {
					lines.push(geo_types::LineString::new(self.read_coord_list()?));
				}
				self.expect_char(b')')?;
				Ok(crate::val::Geometry::MultiLine(geo_types::MultiLineString::new(lines)))
			}
			"MULTIPOLYGON" => {
				if self.eat_empty() {
					return Ok(crate::val::Geometry::MultiPolygon(geo_types::MultiPolygon::new(
						Vec::new(),
					)));
				}
				self.expect_char(b'(')?;
				let mut polys = Vec::new();
				polys.push(self.read_polygon_rings()?);
				while self.eat_char(b',') {
					polys.push(self.read_polygon_rings()?);
				}
				self.expect_char(b')')?;
				Ok(crate::val::Geometry::MultiPolygon(geo_types::MultiPolygon::new(polys)))
			}
			"GEOMETRYCOLLECTION" | "GEOMCOLLECTION" => {
				if self.eat_empty() {
					return Ok(crate::val::Geometry::Collection(Vec::new()));
				}
				self.expect_char(b'(')?;
				let mut items = Vec::new();
				items.push(self.parse_geometry()?);
				while self.eat_char(b',') {
					items.push(self.parse_geometry()?);
				}
				self.expect_char(b')')?;
				Ok(crate::val::Geometry::Collection(items))
			}
			_ => bail!("Invalid GIS data provided to function st_geomfromtext."),
		}
	}
}

fn fmt_wkt_num(v: f64) -> String {
	if v == 0.0 {
		"0".to_owned()
	} else {
		v.to_string()
	}
}

fn fmt_wkt_coord(c: &geo_types::Coord<f64>) -> String {
	format!("{} {}", fmt_wkt_num(c.x), fmt_wkt_num(c.y))
}

fn fmt_wkt_ring(ls: &geo_types::LineString<f64>) -> String {
	let pts: Vec<String> = ls.0.iter().map(fmt_wkt_coord).collect();
	format!("({})", pts.join(","))
}

fn fmt_wkt_polygon_body(poly: &geo_types::Polygon<f64>) -> String {
	let mut rings = Vec::with_capacity(1 + poly.interiors().len());
	rings.push(fmt_wkt_ring(poly.exterior()));
	for hole in poly.interiors() {
		rings.push(fmt_wkt_ring(hole));
	}
	format!("({})", rings.join(","))
}

fn fmt_wkt(geom: &crate::val::Geometry) -> String {
	match geom {
		crate::val::Geometry::Point(p) => format!("POINT({})", fmt_wkt_coord(&p.0)),
		crate::val::Geometry::Line(ls) => {
			if ls.0.is_empty() {
				"LINESTRING EMPTY".to_owned()
			} else {
				format!("LINESTRING{}", fmt_wkt_ring(ls))
			}
		}
		crate::val::Geometry::Polygon(poly) => {
			if poly.exterior().0.is_empty() {
				"POLYGON EMPTY".to_owned()
			} else {
				format!("POLYGON{}", fmt_wkt_polygon_body(poly))
			}
		}
		crate::val::Geometry::MultiPoint(mp) => {
			if mp.0.is_empty() {
				"MULTIPOINT EMPTY".to_owned()
			} else {
				let pts: Vec<String> =
					mp.0.iter().map(|p| format!("({})", fmt_wkt_coord(&p.0))).collect();
				format!("MULTIPOINT({})", pts.join(","))
			}
		}
		crate::val::Geometry::MultiLine(ml) => {
			if ml.0.is_empty() {
				"MULTILINESTRING EMPTY".to_owned()
			} else {
				let lines: Vec<String> = ml.0.iter().map(fmt_wkt_ring).collect();
				format!("MULTILINESTRING({})", lines.join(","))
			}
		}
		crate::val::Geometry::MultiPolygon(mp) => {
			if mp.0.is_empty() {
				"MULTIPOLYGON EMPTY".to_owned()
			} else {
				let polys: Vec<String> = mp.0.iter().map(fmt_wkt_polygon_body).collect();
				format!("MULTIPOLYGON({})", polys.join(","))
			}
		}
		crate::val::Geometry::Collection(items) => {
			if items.is_empty() {
				"GEOMETRYCOLLECTION EMPTY".to_owned()
			} else {
				let inner: Vec<String> = items.iter().map(fmt_wkt).collect();
				format!("GEOMETRYCOLLECTION({})", inner.join(","))
			}
		}
	}
}

/// `sql::st_geomfromtext(wkt, srid)`: MySQL `ST_GeomFromText(wkt [, srid])`.
pub fn st_geomfromtext((wkt, srid): (Value, Value)) -> Result<Value> {
	if wkt.is_nullish() || matches!(srid, Value::Null) {
		return Ok(Value::Null);
	}
	let Value::String(s) = &wkt else {
		bail!("Invalid GIS data provided to function st_geomfromtext.");
	};
	let mut parser = WktParser::new(s.as_str());
	let geom = parser.parse_geometry()?;
	parser.skip_ws();
	if parser.pos != parser.src.len() {
		bail!("Invalid GIS data provided to function st_geomfromtext.");
	}
	Ok(Value::Geometry(geom))
}

/// `sql::st_astext(geom)`: MySQL `ST_AsText(geom)`.
pub fn st_astext((val,): (Value,)) -> Result<Value> {
	if val.is_nullish() {
		return Ok(Value::Null);
	}
	let Value::Geometry(geom) = val else {
		bail!("Invalid GIS data provided to function st_astext.");
	};
	Ok(Value::from(fmt_wkt(&geom)))
}

// ---------------------------------------------------------------------------
// Deferred foreign-key PreCommitCheck helpers (PostgreSQL DEFERRABLE FKs)
// ---------------------------------------------------------------------------

/// Extract a scalar comparison key from `val`, stripping a `RecordId` wrapper to its inner key so
/// FK-over-FK and record-id-column comparisons compare equal across representations.
fn fk_comparable_value(val: &Value) -> Value {
	if let Value::RecordId(rid) = val {
		rid.key.clone().into_value()
	} else {
		val.clone()
	}
}

/// Read column `col` from a stored record `(id, data)`.
fn fk_record_column(rid: &crate::val::RecordId, data: &Value, col: &str) -> Value {
	if col == "id" {
		return rid.key.clone().into_value();
	}
	if let Value::Object(obj) = data {
		obj.get(col).cloned().unwrap_or(Value::None)
	} else {
		Value::None
	}
}

/// Scan every record in `table` inside `tx`, invoking `pred(rid, &rec.data)` and short-circuiting
/// with `Ok(true)` on the first match.
async fn scan_table_any(
	tx: &surrealdb_datastore::Transaction,
	ns: crate::catalog::NamespaceId,
	db: crate::catalog::DatabaseId,
	table: &surrealdb_strand::TableName,
	pred: impl Fn(&crate::val::RecordId, &Value) -> bool,
) -> Result<bool> {
	use std::borrow::Cow;

	use surrealdb_catalog::providers::{CachePolicy, TableProvider};
	use surrealdb_datastore::key::schema::{RecordKey, RecordPrefix};
	use surrealdb_kvs::key::{KVKeyDecode, RawRange, Resumable as _};

	const BATCH: u32 = 512;
	let mut range: RawRange = RecordPrefix {
		ns,
		db,
		tb: Cow::Borrowed(table),
	}
	.range()?;
	loop {
		let keys = tx.keys_raw(range.clone(), BATCH, 0, None).await?;
		if keys.is_empty() {
			return Ok(false);
		}
		let last = keys.last().expect("non-empty batch").clone();
		let mut rids = Vec::with_capacity(keys.len());
		for raw in &keys {
			if let Ok(rk) = RecordKey::decode_key(raw) {
				rids.push(crate::val::RecordId::new(table.clone(), rk.id.into_owned()));
			}
		}
		let records = crate::exec::vm::descriptor::object(tx.get_records(
			ns,
			db,
			&rids,
			None,
			CachePolicy::ReadOnly,
		))
		.await?;
		for (rid, rec) in rids.iter().zip(records.iter()) {
			if !rec.data.is_none() && pred(rid, &rec.data) {
				return Ok(true);
			}
		}
		if (keys.len() as u32) < BATCH {
			return Ok(false);
		}
		range = range.resume_after(&last, surrealdb_kvs::Direction::Forward);
	}
}

struct DeferredFkRefCheck {
	name: String,
	ns: crate::catalog::NamespaceId,
	db: crate::catalog::DatabaseId,
	child_table: surrealdb_strand::TableName,
	child_key: crate::val::RecordIdKey,
	column: String,
	target_table: surrealdb_strand::TableName,
	message: String,
}

impl surrealdb_datastore::PreCommitCheck for DeferredFkRefCheck {
	fn constraint_name(&self) -> Option<&str> {
		Some(&self.name)
	}

	fn check<'a>(
		&'a self,
		tx: &'a Arc<surrealdb_datastore::Transaction>,
	) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
		Box::pin(async move {
			use surrealdb_catalog::providers::TableProvider;

			let child = crate::exec::vm::descriptor::object(tx.get_record(
				self.ns,
				self.db,
				&self.child_table,
				&self.child_key,
				None,
			))
			.await?;
			if child.data.is_none() {
				return Ok(());
			}
			let val = if let Value::Object(obj) = &child.data {
				obj.get(&self.column).cloned().unwrap_or(Value::None)
			} else {
				Value::None
			};
			if val.is_nullish() {
				return Ok(());
			}
			let target_key = if let Value::RecordId(rid) = val {
				if rid.table != self.target_table {
					return Err(anyhow::Error::new(crate::exec::Error::Thrown(
						self.message.clone(),
					)));
				}
				rid.key
			} else {
				return Err(anyhow::Error::new(crate::exec::Error::Thrown(self.message.clone())));
			};
			if !tx.record_exists(self.ns, self.db, &self.target_table, &target_key, None).await? {
				return Err(anyhow::Error::new(crate::exec::Error::Thrown(self.message.clone())));
			}
			Ok(())
		})
	}
}

struct DeferredFkDeleteCheck {
	name: String,
	ns: crate::catalog::NamespaceId,
	db: crate::catalog::DatabaseId,
	parent_rid: crate::val::RecordId,
	child_table: surrealdb_strand::TableName,
	child_col: String,
	message: String,
}

impl surrealdb_datastore::PreCommitCheck for DeferredFkDeleteCheck {
	fn constraint_name(&self) -> Option<&str> {
		Some(&self.name)
	}

	fn check<'a>(
		&'a self,
		tx: &'a Arc<surrealdb_datastore::Transaction>,
	) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
		Box::pin(async move {
			use surrealdb_catalog::providers::TableProvider;

			if tx
				.record_exists(self.ns, self.db, &self.parent_rid.table, &self.parent_rid.key, None)
				.await?
			{
				return Ok(());
			}
			let referenced =
				scan_table_any(tx, self.ns, self.db, &self.child_table, |_rid, data| {
					if let Value::Object(obj) = data
						&& let Some(Value::RecordId(link)) = obj.get(&self.child_col)
					{
						link == &self.parent_rid
					} else {
						false
					}
				})
				.await?;
			if referenced {
				return Err(anyhow::Error::new(crate::exec::Error::Thrown(self.message.clone())));
			}
			Ok(())
		})
	}
}

struct DeferredFkTupleCheck {
	name: String,
	ns: crate::catalog::NamespaceId,
	db: crate::catalog::DatabaseId,
	child_table: surrealdb_strand::TableName,
	child_key: crate::val::RecordIdKey,
	child_cols: Vec<String>,
	target_table: surrealdb_strand::TableName,
	target_cols: Vec<String>,
	message: String,
}

impl surrealdb_datastore::PreCommitCheck for DeferredFkTupleCheck {
	fn constraint_name(&self) -> Option<&str> {
		Some(&self.name)
	}

	fn check<'a>(
		&'a self,
		tx: &'a Arc<surrealdb_datastore::Transaction>,
	) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
		Box::pin(async move {
			use surrealdb_catalog::providers::TableProvider;

			let child = crate::exec::vm::descriptor::object(tx.get_record(
				self.ns,
				self.db,
				&self.child_table,
				&self.child_key,
				None,
			))
			.await?;
			if child.data.is_none() {
				return Ok(());
			}
			let child_rid =
				crate::val::RecordId::new(self.child_table.clone(), self.child_key.clone());
			let mut vals = Vec::with_capacity(self.child_cols.len());
			for col in &self.child_cols {
				let v = fk_record_column(&child_rid, &child.data, col);
				if v.is_nullish() {
					return Ok(());
				}
				vals.push(fk_comparable_value(&v));
			}
			let found = scan_table_any(tx, self.ns, self.db, &self.target_table, |rid, data| {
				self.target_cols.iter().zip(&vals).all(|(tcol, expected)| {
					fk_comparable_value(&fk_record_column(rid, data, tcol)) == *expected
				})
			})
			.await?;
			if !found {
				return Err(anyhow::Error::new(crate::exec::Error::Thrown(self.message.clone())));
			}
			Ok(())
		})
	}
}

struct DeferredFkTupleDeleteCheck {
	name: String,
	ns: crate::catalog::NamespaceId,
	db: crate::catalog::DatabaseId,
	parent_table: surrealdb_strand::TableName,
	parent_vals: Vec<Value>,
	parent_cols: Vec<String>,
	child_table: surrealdb_strand::TableName,
	child_cols: Vec<String>,
	message: String,
}

impl surrealdb_datastore::PreCommitCheck for DeferredFkTupleDeleteCheck {
	fn constraint_name(&self) -> Option<&str> {
		Some(&self.name)
	}

	fn check<'a>(
		&'a self,
		tx: &'a Arc<surrealdb_datastore::Transaction>,
	) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
		Box::pin(async move {
			let parent_still_exists =
				scan_table_any(tx, self.ns, self.db, &self.parent_table, |rid, data| {
					self.parent_cols.iter().zip(&self.parent_vals).all(|(pcol, expected)| {
						fk_comparable_value(&fk_record_column(rid, data, pcol)) == *expected
					})
				})
				.await?;
			if parent_still_exists {
				return Ok(());
			}
			let child_still_refs =
				scan_table_any(tx, self.ns, self.db, &self.child_table, |rid, data| {
					self.child_cols.iter().zip(&self.parent_vals).all(|(ccol, expected)| {
						fk_comparable_value(&fk_record_column(rid, data, ccol)) == *expected
					})
				})
				.await?;
			if child_still_refs {
				return Err(anyhow::Error::new(crate::exec::Error::Thrown(self.message.clone())));
			}
			Ok(())
		})
	}
}

fn expect_string_arg(fn_name: &str, v: Value) -> Result<String> {
	if let Value::String(s) = v {
		Ok(s.into_string())
	} else {
		bail!("{fn_name}: expected string argument, found {}", v.kind_of())
	}
}

fn expect_string_vec_arg(fn_name: &str, v: Value) -> Result<Vec<String>> {
	let Value::Array(arr) = v else {
		bail!("{fn_name}: expected array of strings, found {}", v.kind_of());
	};
	arr.into_iter().map(|elem| expect_string_arg(fn_name, elem)).collect()
}

/// Parse a MySQL `SLEEP(duration)` argument (seconds, possibly fractional) into a
/// [`std::time::Duration`]. Rejects `NULL`, negative, non-numeric, non-finite, or overflowing
/// values with MySQL's `Incorrect arguments to sleep` error.
pub(crate) fn parse_mysql_sleep_duration(val: &Value) -> Result<std::time::Duration> {
	use crate::val::Number;

	fn from_secs_f64(secs: f64) -> Result<std::time::Duration> {
		if !secs.is_finite() || secs < 0.0 || secs > f64::from(u32::MAX) {
			bail!("Incorrect arguments to sleep");
		}
		std::time::Duration::try_from_secs_f64(secs)
			.map_err(|_| anyhow::anyhow!("Incorrect arguments to sleep"))
	}

	if let Value::Number(num) = val {
		match num {
			Number::Int(i) => {
				if *i < 0 || *i > i64::from(u32::MAX) {
					bail!("Incorrect arguments to sleep");
				}
				Ok(std::time::Duration::from_secs(*i as u64))
			}
			Number::I8(i) => {
				if *i < 0 {
					bail!("Incorrect arguments to sleep");
				}
				Ok(std::time::Duration::from_secs(*i as u64))
			}
			Number::I16(i) => {
				if *i < 0 {
					bail!("Incorrect arguments to sleep");
				}
				Ok(std::time::Duration::from_secs(*i as u64))
			}
			Number::I32(i) => {
				if *i < 0 {
					bail!("Incorrect arguments to sleep");
				}
				Ok(std::time::Duration::from_secs(*i as u64))
			}
			Number::U8(u) => Ok(std::time::Duration::from_secs(u64::from(*u))),
			Number::U16(u) => Ok(std::time::Duration::from_secs(u64::from(*u))),
			Number::U32(u) => Ok(std::time::Duration::from_secs(u64::from(*u))),
			Number::U64(u) => {
				if *u > u64::from(u32::MAX) {
					bail!("Incorrect arguments to sleep");
				}
				Ok(std::time::Duration::from_secs(*u))
			}
			Number::Float(f) => from_secs_f64(*f),
			Number::F16(f) => from_secs_f64(f64::from(f.to_f32())),
			Number::F32(f) => from_secs_f64(f64::from(*f)),
			Number::Decimal(d) => {
				let secs = d
					.to_string()
					.parse::<f64>()
					.map_err(|_| anyhow::anyhow!("Incorrect arguments to sleep"))?;
				from_secs_f64(secs)
			}
			Number::BigDecimal(d) => {
				let secs = d
					.to_string()
					.parse::<f64>()
					.map_err(|_| anyhow::anyhow!("Incorrect arguments to sleep"))?;
				from_secs_f64(secs)
			}
		}
	} else if let Value::Bool(b) = val {
		Ok(std::time::Duration::from_secs(u64::from(*b)))
	} else if let Value::String(s) = val {
		let secs = s
			.as_str()
			.trim()
			.parse::<f64>()
			.map_err(|_| anyhow::anyhow!("Incorrect arguments to sleep"))?;
		from_secs_f64(secs)
	} else {
		bail!("Incorrect arguments to sleep")
	}
}

/// `sql::mysql_sleep(seconds)`: MySQL `SLEEP(duration)` -> pauses for `seconds` (supporting
/// fractional seconds) while respecting query timeouts and cancellation, then returns `0`.
/// It runs only where the capabilities allow `sleep`, as every way of sleeping does.
pub async fn mysql_sleep(ctx: &crate::ctx::FrozenContext, (val,): (Value,)) -> Result<Value> {
	if !ctx.get_capabilities().allows_function_name("sleep") {
		bail!(crate::dbs::capabilities::Error::FunctionNotAllowed("sleep".to_string()));
	}
	let duration = parse_mysql_sleep_duration(&val)?;
	if let Some(reason) = ctx.done(true)? {
		return Err(anyhow::anyhow!(match reason {
			crate::ctx::reason::Reason::Timedout(d) => crate::err::EngineError::QueryTimedout(d.0),
			crate::ctx::reason::Reason::Canceled => crate::err::EngineError::QueryCancelled,
		}));
	}
	if duration.is_zero() {
		return Ok(Value::from(0_i64));
	}
	let sleep_dur = match (ctx.timeout(), duration) {
		(Some(t), d) if t < d => t,
		(_, d) => d,
	};
	let sleep_fut = common::time::sleep(sleep_dur);
	match ctx.cancel_token() {
		Some(token) => {
			tokio::select! {
				biased;
				_ = token.cancelled() => {
					if let Some(reason) = ctx.done(true)? {
						return Err(anyhow::anyhow!(match reason {
							crate::ctx::reason::Reason::Timedout(d) => {
								crate::err::EngineError::QueryTimedout(d.0)
							}
							crate::ctx::reason::Reason::Canceled => {
								crate::err::EngineError::QueryCancelled
							}
						}));
					}
					return Err(anyhow::anyhow!(crate::err::EngineError::QueryCancelled));
				}
				_ = sleep_fut => {}
			}
		}
		None => sleep_fut.await,
	}
	if let Some(reason) = ctx.done(true)? {
		return Err(anyhow::anyhow!(match reason {
			crate::ctx::reason::Reason::Timedout(d) => crate::err::EngineError::QueryTimedout(d.0),
			crate::ctx::reason::Reason::Canceled => crate::err::EngineError::QueryCancelled,
		}));
	}
	Ok(Value::from(0_i64))
}

/// `sql::foreign_key_checks()`: whether SQL foreign-key enforcement is active for the current
/// session (`true` by default; `false` under MySQL `SET FOREIGN_KEY_CHECKS = 0`).
pub async fn foreign_key_checks(
	(ctx, _): (&crate::ctx::FrozenContext, &crate::dbs::Options),
	(): (),
) -> Result<Value> {
	Ok(Value::Bool(ctx.foreign_key_checks()))
}

/// `sql::check_fk_ref(name, initially_deferred, child_rid, column, target_val, message)`:
/// enforces a `DEFERRABLE` single-column record-link FK immediately or queues a pre-commit check
/// when the constraint is currently deferred in the active transaction.
pub async fn check_fk_ref(
	(ctx, opt): (&crate::ctx::FrozenContext, &crate::dbs::Options),
	(name, initially_deferred, child_rid, column, target_val, message): (
		Value,
		Value,
		Value,
		Value,
		Value,
		Value,
	),
) -> Result<Value> {
	use surrealdb_catalog::providers::TableProvider;

	if target_val.is_nullish() {
		return Ok(Value::Bool(true));
	}
	let name = expect_string_arg("sql::check_fk_ref", name)?;
	let initially_deferred = matches!(initially_deferred, Value::Bool(true));
	let column = expect_string_arg("sql::check_fk_ref", column)?;
	let message = expect_string_arg("sql::check_fk_ref", message)?;
	let Value::RecordId(target_rid) = target_val else {
		return Err(anyhow::Error::new(crate::exec::Error::Thrown(message)));
	};
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let txn = ctx.tx();
	if !txn.is_constraint_deferred(&name, initially_deferred) {
		if !txn.record_exists(ns, db, &target_rid.table, &target_rid.key, None).await? {
			return Err(anyhow::Error::new(crate::exec::Error::Thrown(message)));
		}
		return Ok(Value::Bool(true));
	}
	let Value::RecordId(child) = child_rid else {
		bail!("sql::check_fk_ref: expected record id for child row");
	};
	txn.add_pre_commit_check(Box::new(DeferredFkRefCheck {
		name,
		ns,
		db,
		child_table: child.table,
		child_key: child.key,
		column,
		target_table: target_rid.table,
		message,
	}));
	Ok(Value::Bool(true))
}

/// `sql::check_fk_delete(name, initially_deferred, parent_rid, child_table, child_col, message)`:
/// enforces a `DEFERRABLE` single-column `ON DELETE NO ACTION` FK immediately or queues a
/// pre-commit check when currently deferred.
pub async fn check_fk_delete(
	(ctx, opt): (&crate::ctx::FrozenContext, &crate::dbs::Options),
	(name, initially_deferred, parent_rid, child_table, child_col, message): (
		Value,
		Value,
		Value,
		Value,
		Value,
		Value,
	),
) -> Result<Value> {
	let name = expect_string_arg("sql::check_fk_delete", name)?;
	let initially_deferred = matches!(initially_deferred, Value::Bool(true));
	let Value::RecordId(parent_rid) = parent_rid else {
		return Ok(Value::Bool(true));
	};
	let child_table =
		surrealdb_strand::TableName::from(expect_string_arg("sql::check_fk_delete", child_table)?);
	let child_col = expect_string_arg("sql::check_fk_delete", child_col)?;
	let message = expect_string_arg("sql::check_fk_delete", message)?;
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let txn = ctx.tx();
	if !txn.is_constraint_deferred(&name, initially_deferred) {
		let referenced = scan_table_any(&txn, ns, db, &child_table, |_rid, data| {
			if let Value::Object(obj) = data
				&& let Some(Value::RecordId(link)) = obj.get(&child_col)
			{
				link == &parent_rid
			} else {
				false
			}
		})
		.await?;
		if referenced {
			return Err(anyhow::Error::new(crate::exec::Error::Thrown(message)));
		}
		return Ok(Value::Bool(true));
	}
	txn.add_pre_commit_check(Box::new(DeferredFkDeleteCheck {
		name,
		ns,
		db,
		parent_rid,
		child_table,
		child_col,
		message,
	}));
	Ok(Value::Bool(true))
}

/// `sql::check_fk_tuple(name, initially_deferred, child_rid, child_cols, target_table,
/// target_cols, message)`: enforces a `DEFERRABLE` emulated (multi-column or non-PK) FK child
/// write immediately or queues a pre-commit check when currently deferred.
pub async fn check_fk_tuple(
	(ctx, opt): (&crate::ctx::FrozenContext, &crate::dbs::Options),
	(name, initially_deferred, child_rid, child_cols, target_table, target_cols, message): (
		Value,
		Value,
		Value,
		Value,
		Value,
		Value,
		Value,
	),
) -> Result<Value> {
	let name = expect_string_arg("sql::check_fk_tuple", name)?;
	let initially_deferred = matches!(initially_deferred, Value::Bool(true));
	let Value::RecordId(child) = child_rid else {
		return Ok(Value::Bool(true));
	};
	let child_cols = expect_string_vec_arg("sql::check_fk_tuple", child_cols)?;
	let target_table =
		surrealdb_strand::TableName::from(expect_string_arg("sql::check_fk_tuple", target_table)?);
	let target_cols = expect_string_vec_arg("sql::check_fk_tuple", target_cols)?;
	let message = expect_string_arg("sql::check_fk_tuple", message)?;
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let txn = ctx.tx();
	let check = DeferredFkTupleCheck {
		name: name.clone(),
		ns,
		db,
		child_table: child.table,
		child_key: child.key,
		child_cols,
		target_table,
		target_cols,
		message,
	};
	if !txn.is_constraint_deferred(&name, initially_deferred) {
		use surrealdb_datastore::PreCommitCheck as _;
		check.check(&txn).await?;
		return Ok(Value::Bool(true));
	}
	txn.add_pre_commit_check(Box::new(check));
	Ok(Value::Bool(true))
}

/// `sql::check_fk_tuple_delete(name, initially_deferred, tables, parent_vals, parent_cols,
/// child_cols, message)`: enforces a `DEFERRABLE` emulated FK parent delete/update (`NO ACTION`)
/// immediately or queues a pre-commit check when currently deferred. `tables` is
/// `[parent_table, child_table]`.
pub async fn check_fk_tuple_delete(
	(ctx, opt): (&crate::ctx::FrozenContext, &crate::dbs::Options),
	(name, initially_deferred, tables, parent_vals, parent_cols, child_cols, message): (
		Value,
		Value,
		Value,
		Value,
		Value,
		Value,
		Value,
	),
) -> Result<Value> {
	let name = expect_string_arg("sql::check_fk_tuple_delete", name)?;
	let initially_deferred = matches!(initially_deferred, Value::Bool(true));
	let table_pair = expect_string_vec_arg("sql::check_fk_tuple_delete", tables)?;
	let [parent_tbl_name, child_tbl_name] = table_pair.as_slice() else {
		bail!("sql::check_fk_tuple_delete: expected [parent_table, child_table]");
	};
	let parent_table = surrealdb_strand::TableName::from(parent_tbl_name.as_str());
	let child_table = surrealdb_strand::TableName::from(child_tbl_name.as_str());
	let Value::Array(raw_vals) = parent_vals else {
		return Ok(Value::Bool(true));
	};
	let mut vals = Vec::with_capacity(raw_vals.len());
	for v in raw_vals {
		if v.is_nullish() {
			return Ok(Value::Bool(true));
		}
		vals.push(fk_comparable_value(&v));
	}
	let parent_cols = expect_string_vec_arg("sql::check_fk_tuple_delete", parent_cols)?;
	let child_cols = expect_string_vec_arg("sql::check_fk_tuple_delete", child_cols)?;
	let message = expect_string_arg("sql::check_fk_tuple_delete", message)?;
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let txn = ctx.tx();
	let check = DeferredFkTupleDeleteCheck {
		name: name.clone(),
		ns,
		db,
		parent_table,
		parent_vals: vals,
		parent_cols,
		child_table,
		child_cols,
		message,
	};
	if !txn.is_constraint_deferred(&name, initially_deferred) {
		use surrealdb_datastore::PreCommitCheck as _;
		check.check(&txn).await?;
		return Ok(Value::Bool(true));
	}
	txn.add_pre_commit_check(Box::new(check));
	Ok(Value::Bool(true))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::val::Object;

	fn text_of(value: Value, ty: &str) -> Value {
		text((value, Value::from(ty))).expect("text succeeds")
	}

	/// A series is held to the generation allocation limit, as `array::range` is: one within it is
	/// made, one past it is refused before any value is.
	#[test]
	fn a_series_is_held_to_the_generation_allocation_limit() {
		let int = |n: i64| Value::Number(Number::Int(n));
		let fits =
			(*surrealdb_cnf::GENERATION_ALLOCATION_LIMIT / std::mem::size_of::<Value>()) as i64;
		let Value::Array(series) = generate_series((int(1), int(fits), int(1))).expect("fits")
		else {
			panic!("a series is an array");
		};
		assert_eq!(series.len(), fits as usize);
		let error = generate_series((int(1), int(fits + 1), int(1))).expect_err("past the limit");
		assert!(error.to_string().contains("Output must not exceed"), "{error}");
		let error = generate_series((int(i64::MIN), int(i64::MAX), int(1))).expect_err("huge");
		assert!(error.to_string().contains("Output must not exceed"), "{error}");
	}

	#[test]
	fn an_inet_is_written_with_its_prefix() {
		assert_eq!(text_of(Value::from("192.168.1.5"), "inet"), Value::from("192.168.1.5/32"));
		assert_eq!(text_of(Value::from("10.0.0.0/8"), "cidr"), Value::from("10.0.0.0/8"));
	}

	#[test]
	fn a_char_drops_its_padding() {
		assert_eq!(text_of(Value::from("ab  "), "char(4)"), Value::from("ab"));
		assert_eq!(text_of(Value::from("ab  "), "bpchar"), Value::from("ab"));
		assert_eq!(text_of(Value::from("ab  "), "varchar(4)"), Value::from("ab  "));
	}

	#[test]
	fn a_null_is_null_and_an_undeclared_value_is_written_by_its_kind() {
		assert_eq!(text_of(Value::Null, "inet"), Value::Null);
		assert_eq!(text_of(Value::Bool(true), ""), Value::from("true"));
	}

	#[test]
	fn a_network_parameter_reads_as_the_stored_text_of_its_network() {
		let text = |value: &str, ty: &str| network_text((Value::from(value), Value::from(ty)));
		assert_eq!(text("10.0.0.2/32", "inet").expect("reads"), Value::from("10.0.0.2"));
		assert_eq!(text("10.0.0.0/16", "cidr").expect("reads"), Value::from("10.0.0.0/16"));
		assert!(text("not an address", "inet").is_err());
		assert!(text("10.0.0.1/8", "cidr").is_err());
		assert_eq!(text("10.0.0.1/8", "inet").expect("reads"), Value::from("10.0.0.1/8"));
		assert_eq!(network_text((Value::Null, Value::from("inet"))).expect("null"), Value::Null);
	}

	#[test]
	fn a_network_key_orders_by_address_and_refuses_other_values() {
		let key = |text: &str| network_key((Value::from(text),)).expect("key succeeds");
		assert!(key("9.255.255.255") < key("10.0.0.0/16"));
		assert!(key("10.0.0.2") < key("10.0.0.10"));
		assert!(key("100.0.0.1") < key("::1"));
		assert!(network_key((Value::from("not an address"),)).is_err());
		assert_eq!(network_key((Value::Null,)).expect("null"), Value::Null);
	}

	#[test]
	fn fit_rounds_to_the_scale_and_mysql_clamps_an_overflow() {
		let fit_to = |value: &str, dialect: &str| {
			fit((
				Value::Number(Number::Decimal(value.parse().expect("decimal"))),
				Value::from("numeric(3,1)"),
				Value::from(dialect),
			))
		};
		let decimal = |text: &str| Value::Number(Number::Decimal(text.parse().expect("decimal")));
		assert_eq!(fit_to("1.25", "postgresql").expect("fits"), decimal("1.3"));
		assert!(fit_to("1000", "postgresql").is_err());
		assert_eq!(fit_to("-1000", "mysql").expect("clamps"), decimal("-99.9"));
	}

	#[test]
	fn regexp_replace_supports_single_global_and_backreferences() {
		let run = |s: &str, pat: &str, rep: &str, global: bool| {
			regexp_replace((
				Value::from(s),
				Value::from(pat),
				Value::from(rep),
				Value::Bool(global),
			))
			.expect("regexp_replace succeeds")
		};
		// First match only when global = false
		assert_eq!(run("foo bar foo", "foo", "baz", false), Value::from("baz bar foo"));
		// Global when global = true
		assert_eq!(run("foo bar foo", "foo", "baz", true), Value::from("baz bar baz"));
		// Capture group \1 and whole-match \& and literal \\ and literal $1
		assert_eq!(
			run("2024-07-15", r"(\d{4})-(\d{2})-(\d{2})", r"\3/\2/\1", false),
			Value::from("15/07/2024")
		);
		assert_eq!(run("hello", "ell", r"[\&]", false), Value::from("h[ell]o"));
		assert_eq!(run("a-b", "-", "&&", true), Value::from("a&&b"));
		assert_eq!(run("a-b", "-", "$1", true), Value::from("a$1b"));
		assert_eq!(run("a-b", "-", r"\\", true), Value::from(r"a\b"));
	}

	#[test]
	fn at_time_zone_converts_dst_and_fixed_zones() {
		let dt_summer: Datetime = "2024-07-01T12:00:00Z".parse().expect("dt");
		let local_ny = at_time_zone((Value::Datetime(dt_summer), Value::from("America/New_York")))
			.expect("ny summer");
		assert_eq!(local_ny, Value::Timestamp("2024-07-01T08:00:00".parse().expect("ts")));

		let dt_winter: Datetime = "2024-01-15T12:00:00Z".parse().expect("dt");
		let local_ny_w =
			at_time_zone((Value::Datetime(dt_winter), Value::from("America/New_York")))
				.expect("ny winter");
		assert_eq!(local_ny_w, Value::Timestamp("2024-01-15T07:00:00".parse().expect("ts")));

		// Round-trip: wall-clock timestamp AT TIME ZONE 'America/New_York' -> UTC Datetime
		let back = at_time_zone((local_ny, Value::from("America/New_York"))).expect("roundtrip");
		assert_eq!(back, Value::Datetime(dt_summer));

		// Fixed ISO offset and Tokyo
		let tokyo =
			at_time_zone((Value::Datetime(dt_winter), Value::from("Asia/Tokyo"))).expect("tokyo");
		assert_eq!(tokyo, Value::Timestamp("2024-01-15T21:00:00".parse().expect("ts")));
		let iso = at_time_zone((Value::Datetime(dt_winter), Value::from("+05:30"))).expect("iso");
		assert_eq!(iso, Value::Timestamp("2024-01-15T17:30:00".parse().expect("ts")));

		// Unknown zone fails with PG wording
		let err = at_time_zone((Value::Datetime(dt_winter), Value::from("Mars/Olympus")))
			.expect_err("unknown zone");
		assert!(err.to_string().contains("time zone \"Mars/Olympus\" not recognized"));
	}

	#[test]
	fn jsonb_containment_keys_and_set_follow_postgres_semantics() {
		let mut obj = Object::default();
		obj.insert("a".to_owned(), Value::Number(Number::Int(1)));
		obj.insert(
			"arr".to_owned(),
			Value::Array(Array::from(vec![
				Value::Number(Number::Int(1)),
				Value::Number(Number::Int(2)),
			])),
		);
		let doc = Value::Object(obj);

		let mut needle_ok = Object::default();
		needle_ok.insert("a".to_owned(), Value::Number(Number::Int(1)));
		assert_eq!(
			jsonb_contains((doc.clone(), Value::Object(needle_ok))).expect("contains"),
			Value::Bool(true)
		);

		// PG rule: {"arr":[1,2]} @> {"arr":2} is false, while {"arr":[1,2]} @> {"arr":[2]} is true.
		let mut needle_scalar = Object::default();
		needle_scalar.insert("arr".to_owned(), Value::Number(Number::Int(2)));
		assert_eq!(
			jsonb_contains((doc.clone(), Value::Object(needle_scalar))).expect("contains"),
			Value::Bool(false)
		);

		let mut needle_arr = Object::default();
		needle_arr.insert(
			"arr".to_owned(),
			Value::Array(Array::from(vec![Value::Number(Number::Int(2))])),
		);
		assert_eq!(
			jsonb_contains((doc.clone(), Value::Object(needle_arr))).expect("contains"),
			Value::Bool(true)
		);

		// Top-level array @> scalar is true.
		let top_arr = Value::Array(Array::from(vec![
			Value::Number(Number::Int(1)),
			Value::Number(Number::Int(2)),
		]));
		assert_eq!(
			jsonb_contains((top_arr, Value::Number(Number::Int(2)))).expect("contains"),
			Value::Bool(true)
		);

		// Key existence operators ?, ?|, ?&
		assert_eq!(jsonb_has_key((doc.clone(), Value::from("a"))).expect("?"), Value::Bool(true));
		assert_eq!(jsonb_has_key((doc.clone(), Value::from("z"))).expect("?"), Value::Bool(false));
		assert_eq!(
			jsonb_has_any_key((doc.clone(), Value::from("{z,a}"))).expect("?|"),
			Value::Bool(true)
		);
		assert_eq!(
			jsonb_has_all_keys((doc.clone(), Value::from("{a,arr}"))).expect("?&"),
			Value::Bool(true)
		);
		assert_eq!(
			jsonb_has_all_keys((doc.clone(), Value::from("{a,missing}"))).expect("?&"),
			Value::Bool(false)
		);

		// jsonb_set: update existing, create missing, and create_missing=false
		let updated = jsonb_set((
			doc.clone(),
			Value::from("{b}"),
			Value::Number(Number::Int(9)),
			Value::Bool(true),
		))
		.expect("set");
		assert_eq!(jsonb_has_key((updated, Value::from("b"))).expect("has b"), Value::Bool(true));

		let unchanged =
			jsonb_set((doc, Value::from("{b}"), Value::Number(Number::Int(9)), Value::Bool(false)))
				.expect("set");
		assert_eq!(jsonb_has_key((unchanged, Value::from("b"))).expect("no b"), Value::Bool(false));
	}

	#[test]
	fn pgcrypto_digest_hmac_random_bytes_and_encode_decode() {
		// RFC 1321 MD5 test vectors + SHA-256
		let md5_empty = pg_digest((Value::from(""), Value::from("md5"))).expect("md5 empty");
		assert_eq!(
			pg_encode((md5_empty, Value::from("hex"))).expect("hex"),
			Value::from("d41d8cd98f00b204e9800998ecf8427e")
		);
		let md5_abc = pg_digest((Value::from("abc"), Value::from("md5"))).expect("md5 abc");
		assert_eq!(
			pg_encode((md5_abc, Value::from("hex"))).expect("hex"),
			Value::from("900150983cd24fb0d6963f7d28e17f72")
		);
		let sha256_abc =
			pg_digest((Value::from("abc"), Value::from("sha256"))).expect("sha256 abc");
		assert_eq!(
			pg_encode((sha256_abc, Value::from("hex"))).expect("hex"),
			Value::from("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
		);
		assert!(pg_digest((Value::from("abc"), Value::from("bogus"))).is_err());

		// RFC 2202 HMAC-MD5 & RFC 4231 HMAC-SHA256
		let h_md5 = pg_hmac((
			Value::from("what do ya want for nothing?"),
			Value::from("Jefe"),
			Value::from("md5"),
		))
		.expect("hmac md5");
		assert_eq!(
			pg_encode((h_md5, Value::from("hex"))).expect("hex"),
			Value::from("750c783e6ab0b503eaa86e310a5db738")
		);
		let h_sha = pg_hmac((Value::from("hello"), Value::from("secret"), Value::from("sha256")))
			.expect("hmac sha256");
		assert_eq!(
			pg_encode((h_sha, Value::from("hex"))).expect("hex"),
			Value::from("88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b")
		);

		// gen_random_bytes bounds
		let Value::Bytes(rb) = pg_gen_random_bytes((Value::Number(Number::Int(16)),)).expect("rb")
		else {
			panic!("expected bytes");
		};
		assert_eq!(rb.len(), 16);
		assert!(pg_gen_random_bytes((Value::Number(Number::Int(0)),)).is_err());
		assert!(pg_gen_random_bytes((Value::Number(Number::Int(1025)),)).is_err());

		// encode / decode roundtrips for hex, base64, escape
		let raw = Value::Bytes(Bytes::from(vec![0x00, b'A', b'\\', 0xff]));
		for fmt in ["hex", "base64", "escape"] {
			let enc = pg_encode((raw.clone(), Value::from(fmt))).expect("encode");
			let dec = pg_decode((enc, Value::from(fmt))).expect("decode");
			assert_eq!(dec, raw, "roundtrip {fmt}");
		}
	}
}
