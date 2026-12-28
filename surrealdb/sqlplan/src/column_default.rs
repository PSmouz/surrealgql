//! The `DEFAULT` of a column, as the system views of PostgreSQL and MySQL print it.
//!
//! `information_schema.columns.column_default`, `pg_get_expr(pg_attrdef.adbin, adrelid)` and
//! `pg_attribute.atthasdef` describe the expression PostgreSQL stored when the column was
//! declared. What it prints depends on how the default was written, not only on its value: a
//! string is followed by the type it was read as (`'x'::character varying`), an integer is bare
//! unless it is negative or does not fit 32 bits (`'-1'::integer`, `'9999999999'::bigint`), a
//! number with a fraction is bare unless it is negative (`3.5`, `'-3.5'::numeric`), a uuid, a
//! date and an enum label carry the type of the column, and the current time prints as `now()`.
//! A random uuid prints as the function the client wrote, `gen_random_uuid()` or the `uuid-ossp`
//! `uuid_generate_v4()`, which the stored default tells apart by the cast that
//! [`ossp_uuid_v4_default`] puts around the call.
//!
//! A field definition holds the value the default has, which says enough for the forms above and
//! for no other. [`ColumnDefault::of_expr`] therefore recognises only the expressions that those
//! forms are lowered to and answers `None` for any other: a default the views cannot print as
//! PostgreSQL does is not listed, and the column shows no default. The value does not keep how it
//! was spelled, so a decimal written with trailing zeros is listed without them (`3.50` as `3.5`).

use surrealdb_expr::expr::{BinaryOperator, Expr, Function, Kind, Literal, PrefixOperator};

/// The temporal target of a PostgreSQL `('now'::text)::<type>` column default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgNowKind {
	Date,
	Time,
	TimeTz,
	Timestamp,
	TimestampTz,
}

/// The default of a column, as far as the system views can print it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnDefault {
	/// A string literal.
	String(String),
	/// An integer literal, which is negative when the default is.
	Integer(i64),
	/// A decimal, as the digits of the value the field holds, with a leading `-` when the default
	/// is negative. The value has no trailing zeros, so `3.50` is `3.5`.
	Number(String),
	/// A `numeric` default written as a string literal (`DEFAULT '32'`), keeping its exact text so
	/// PostgreSQL prints `'32'::numeric` without inventing `.0`.
	NumericText(String),
	/// A floating-point default written as a string literal (`DEFAULT '3.5'`), printed by
	/// PostgreSQL as `'3.5'::double precision` or `'3.5'::real`.
	FloatText {
		digits: String,
		real: bool,
	},
	/// `true` or `false`.
	Boolean(bool),
	/// The current time (`now()`, `CURRENT_TIMESTAMP`).
	Now,
	/// PostgreSQL `('now'::text)::<temporal_type>` default with optional fractional precision.
	PgNowText {
		kind: PgNowKind,
		precision: Option<u8>,
	},
	/// Parenthesized MySQL expression default `DEFAULT (now())`, which MySQL 8.4 lists as `now()`
	/// rather than `CURRENT_TIMESTAMP`.
	MysqlNowExpr,
	/// The current time cut to this many fractional digits, 0 to 6 (MySQL `CURRENT_TIMESTAMP(N)`).
	CurrentTimestamp(u8),
	/// A random uuid (`gen_random_uuid()`).
	RandomUuid,
	/// A random uuid written as the `uuid-ossp` function (`uuid_generate_v4()`), which draws the
	/// same value as [`Self::RandomUuid`] and is listed under the name the client wrote.
	OsspRandomUuid,
	/// A uuid, as the lower-case text of its 36 characters.
	Uuid(String),
	/// A date, as `YYYY-MM-DD`.
	Date(String),
	/// A timestamp without time zone, as `YYYY-MM-DD HH:MM:SS[.ffffff]`.
	Timestamp(String),
	/// A timestamp with time zone, as `YYYY-MM-DD HH:MM:SS[.ffffff]+00`.
	TimestampTz(String),
	/// A time of day, as `HH:MM:SS[.ffffff]`.
	Time(String),
	/// An interval or MySQL `TIME` duration string.
	Interval(String),
	/// A `bytea` literal formatted in PostgreSQL hex form (`\x...`).
	Bytes(String),
	/// A JSON document literal as serialized JSON text.
	Json(String),
	/// A 1-dimensional array of column defaults.
	Array(Vec<ColumnDefault>),
	/// MySQL `uuid_to_bin(uuid() [, 1])`.
	UuidToBin {
		swap: bool,
	},
}

/// The type a column default is printed for, which says how PostgreSQL names the type a string was
/// read as and which defaults the type can hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultType {
	/// `text`.
	Text,
	/// `character varying`.
	Varchar,
	/// `character(n)`, which PostgreSQL names `bpchar`.
	Bpchar,
	/// A user-defined enum, by its name.
	Enum(String),
	/// `uuid`.
	Uuid,
	/// `date`.
	Date,
	/// `timestamp without time zone`.
	Timestamp,
	/// `timestamp with time zone`.
	TimestampTz,
	/// `time without time zone`.
	Time,
	/// `time with time zone`.
	TimeTz,
	/// `interval`.
	Interval,
	/// `bytea`.
	Bytea,
	/// `json`.
	Json,
	/// `jsonb`.
	Jsonb,
	/// `inet`, `cidr`, `macaddr`, `macaddr8`, or another named scalar type (`'...'::type`).
	NamedScalar(String),
	/// A 1-dimensional array of `element_type`, cast with `element_pg_type[]`.
	Array {
		element_pg_type: String,
		element_type: Box<DefaultType>,
	},
	/// A number or a boolean type.
	Plain,
}

impl ColumnDefault {
	/// The `DEFAULT` expression of a field that holds this default, for the forms that read back
	/// as the value they write: a string, an integer, a boolean, the current time and a random
	/// uuid. `None` for every other form, whose printed text does not say which expression wrote
	/// it.
	pub fn to_expr(&self) -> Option<Expr> {
		let call = |name: &str| {
			Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
				receiver: Function::Normal(name.to_owned()),
				arguments: Vec::new(),
			}))
		};
		match self {
			Self::String(text) => {
				Some(Expr::Literal(Literal::String(surrealdb_strand::Strand::from(text.as_str()))))
			}
			Self::Integer(n) => Some(Expr::Literal(Literal::Integer(*n))),
			Self::Boolean(b) => Some(Expr::Literal(Literal::Bool(*b))),
			Self::Now => Some(call("time::now")),
			Self::RandomUuid => Some(call(RANDOM_UUID)),
			Self::Number(_)
			| Self::NumericText(_)
			| Self::FloatText {
				..
			}
			| Self::PgNowText {
				..
			}
			| Self::MysqlNowExpr
			| Self::CurrentTimestamp(_)
			| Self::OsspRandomUuid
			| Self::Uuid(_)
			| Self::Date(_)
			| Self::Timestamp(_)
			| Self::TimestampTz(_)
			| Self::Time(_)
			| Self::Interval(_)
			| Self::Bytes(_)
			| Self::Json(_)
			| Self::Array(_)
			| Self::UuidToBin {
				..
			} => None,
		}
	}

	/// The default that the expression `expr`, the `DEFAULT` of a field definition, is, or `None`
	/// when it is not one of the forms the views print.
	pub fn of_expr(expr: &Expr) -> Option<Self> {
		if let Expr::Literal(literal) = expr {
			return Self::of_literal(literal);
		}
		if let Expr::FunctionCall(call) = expr
			&& let Function::Normal(name) = &call.receiver
		{
			if call.arguments.is_empty() {
				if name == "time::now" {
					return Some(Self::Now);
				}
				if name == RANDOM_UUID {
					return Some(Self::RandomUuid);
				}
				return None;
			}
			if name == "encoding::json::decode"
				&& let [Expr::Literal(Literal::String(text))] = call.arguments.as_slice()
			{
				return Some(Self::Json(text.as_str().to_owned()));
			}
			if let [arg] = call.arguments.as_slice() {
				if name == "type::date" && is_time_now_call(arg) {
					return Some(Self::PgNowText {
						kind: PgNowKind::Date,
						precision: None,
					});
				}
				if name == "type::time"
					&& let Some(precision) = Self::now_or_floor_precision(arg)
				{
					return Some(Self::PgNowText {
						kind: PgNowKind::Time,
						precision,
					});
				}
				if name == "type::timestamp"
					&& let Some(precision) = Self::now_or_floor_precision(arg)
				{
					return Some(Self::PgNowText {
						kind: PgNowKind::Timestamp,
						precision,
					});
				}
				if name == "type::datetime"
					&& let Some(precision) = Self::now_or_floor_precision(arg)
				{
					return Some(Self::PgNowText {
						kind: PgNowKind::TimestampTz,
						precision,
					});
				}
			}
			if name == "sql::fit"
				&& let [Expr::Literal(Literal::String(text)), ..] = call.arguments.as_slice()
			{
				return Some(Self::String(text.as_str().to_owned()));
			}
			if name == "sql::mysql_uuid_to_bin"
				&& let [uuid_arg, swap_arg] = call.arguments.as_slice()
			{
				let is_uuid_call = is_random_uuid_call(uuid_arg)
					|| matches!(
						uuid_arg,
						Expr::FunctionCall(inner)
							if matches!(&inner.receiver, Function::Normal(n) if n == "type::string")
								&& matches!(inner.arguments.as_slice(), [a] if is_random_uuid_call(a))
					);
				if is_uuid_call {
					let swap = matches!(
						swap_arg,
						Expr::Literal(Literal::Integer(n)) if *n != 0
					) || matches!(swap_arg, Expr::Literal(Literal::Bool(true)));
					return Some(Self::UuidToBin {
						swap,
					});
				}
			}
		}
		if let Some(digits) = Self::current_timestamp_digits(expr) {
			return Some(Self::CurrentTimestamp(digits));
		}
		if let Expr::Prefix {
			op,
			expr: operand,
		} = expr
		{
			return Self::of_prefix(op, operand);
		}
		let (operand, close) = null_guarded(expr)?;
		if let Expr::Prefix {
			op,
			expr: applied,
		} = close
		{
			return if **applied == *operand {
				Self::of_prefix(op, operand)
			} else {
				None
			};
		}
		Self::of_folded_negation(operand, close)
	}

	/// `Some(None)` for `time::now()`, `Some(Some(d))` for `time::floor(time::now(), <step>)`.
	fn now_or_floor_precision(expr: &Expr) -> Option<Option<u8>> {
		if is_time_now_call(expr) {
			Some(None)
		} else {
			Self::current_timestamp_digits(expr).map(Some)
		}
	}

	/// The fractional digits of `time::floor(time::now(), <step>)`, the time a MySQL
	/// `CURRENT_TIMESTAMP(N)` lowers to, where the step is one unit of the last digit.
	fn current_timestamp_digits(expr: &Expr) -> Option<u8> {
		let Expr::FunctionCall(call) = expr else {
			return None;
		};
		let (Function::Normal(name), [now, Expr::Literal(Literal::Duration(step))]) =
			(&call.receiver, call.arguments.as_slice())
		else {
			return None;
		};
		let is_now = matches!(
			now,
			Expr::FunctionCall(inner)
				if inner.arguments.is_empty()
					&& matches!(&inner.receiver, Function::Normal(name) if name == "time::now")
		);
		if name != "time::floor" || !is_now {
			return None;
		}
		let nanos = step.0.as_nanos();
		(0..=6u8).find(|digits| nanos == 10u128.pow(9 - u32::from(*digits)))
	}

	/// The negative number `negative` when it is the negation of the number `operand` that a null
	/// guard tests: a definition stores the negation of a literal as the literal it is.
	fn of_folded_negation(operand: &Expr, negative: &Expr) -> Option<Self> {
		if let (Expr::Literal(Literal::Integer(n)), Expr::Literal(Literal::Integer(m))) =
			(operand, negative)
			&& n.checked_neg() == Some(*m)
			&& *n >= 0
		{
			return Some(Self::Integer(*m));
		}
		if let (Expr::Literal(Literal::Decimal(d)), Expr::Literal(Literal::Decimal(e))) =
			(operand, negative)
			&& !d.is_sign_negative()
			&& -*d == *e
		{
			// A number has no negative zero.
			return Some(Self::Number(if e.is_zero() {
				"0".to_owned()
			} else {
				e.to_string()
			}));
		}
		None
	}

	/// The default that `op` applied to the literal `operand` is: a negative number, or a uuid or
	/// a date written as text and cast.
	fn of_prefix(op: &PrefixOperator, operand: &Expr) -> Option<Self> {
		if matches!(op, PrefixOperator::Negate) {
			return Self::negated(operand);
		}
		if matches!(op, PrefixOperator::Cast(Kind::Uuid)) && is_random_uuid_call(operand) {
			return Some(Self::OsspRandomUuid);
		}
		if matches!(op, PrefixOperator::Cast(Kind::Datetime)) && is_time_now_call(operand) {
			return Some(Self::MysqlNowExpr);
		}
		if matches!(op, PrefixOperator::Cast(Kind::Time))
			&& let Some(precision) = Self::now_or_floor_precision(operand)
		{
			return Some(Self::PgNowText {
				kind: PgNowKind::TimeTz,
				precision,
			});
		}
		if let PrefixOperator::Cast(kind) = op
			&& let Expr::Literal(Literal::String(text)) = operand
		{
			if matches!(kind, Kind::Uuid) {
				return uuid_text(text).map(Self::Uuid);
			}
			if matches!(kind, Kind::Date) {
				return date_text(text).map(Self::Date);
			}
			if matches!(kind, Kind::Timestamp) {
				return timestamp_text(text).map(Self::Timestamp);
			}
			if matches!(kind, Kind::Datetime) {
				return timestamptz_text(text).map(Self::TimestampTz);
			}
			if matches!(kind, Kind::Time) {
				return Some(Self::Time(text.as_str().to_owned()));
			}
			if matches!(kind, Kind::Interval) {
				return Some(Self::Interval(text.as_str().to_owned()));
			}
			if matches!(kind, Kind::Decimal | Kind::BigDecimal) {
				return Some(Self::NumericText(text.as_str().to_owned()));
			}
			if matches!(kind, Kind::F32) {
				return Some(Self::FloatText {
					digits: text.as_str().to_owned(),
					real: true,
				});
			}
			if matches!(kind, Kind::Float) {
				return Some(Self::FloatText {
					digits: text.as_str().to_owned(),
					real: false,
				});
			}
			if matches!(
				kind,
				Kind::I8 | Kind::U8 | Kind::I16 | Kind::U16 | Kind::I32 | Kind::U32 | Kind::Int
			) {
				return text.as_str().parse::<i64>().ok().map(Self::Integer);
			}
			if matches!(kind, Kind::U64) {
				return text
					.as_str()
					.parse::<i64>()
					.ok()
					.map(Self::Integer)
					.or_else(|| Some(Self::Number(text.as_str().to_owned())));
			}
			if matches!(kind, Kind::Bytes) {
				return Some(Self::String(text.as_str().to_owned()));
			}
		}
		None
	}

	fn of_literal(literal: &Literal) -> Option<Self> {
		if let Literal::Integer(n) = literal {
			return Some(Self::Integer(*n));
		}
		if let Literal::I8(n) = literal {
			return Some(Self::Integer(i64::from(*n)));
		}
		if let Literal::U8(n) = literal {
			return Some(Self::Integer(i64::from(*n)));
		}
		if let Literal::I16(n) = literal {
			return Some(Self::Integer(i64::from(*n)));
		}
		if let Literal::U16(n) = literal {
			return Some(Self::Integer(i64::from(*n)));
		}
		if let Literal::I32(n) = literal {
			return Some(Self::Integer(i64::from(*n)));
		}
		if let Literal::U32(n) = literal {
			return Some(Self::Integer(i64::from(*n)));
		}
		if let Literal::U64(n) = literal {
			return i64::try_from(*n)
				.ok()
				.map(Self::Integer)
				.or_else(|| Some(Self::Number(n.to_string())));
		}
		if let Literal::F32(f) = literal {
			return f.is_finite().then(|| Self::Number(f.to_string()));
		}
		if let Literal::Float(f) = literal {
			return f.is_finite().then(|| Self::Number(f.to_string()));
		}
		if let Literal::Decimal(d) = literal {
			return Some(Self::Number(d.to_string()));
		}
		if let Literal::BigDecimal(d) = literal {
			return Some(Self::Number(d.to_string()));
		}
		if let Literal::String(text) = literal {
			return Some(Self::String(text.as_str().to_owned()));
		}
		if let Literal::Bool(b) = literal {
			return Some(Self::Boolean(*b));
		}
		if let Literal::Uuid(u) = literal {
			return Some(Self::Uuid(u.0.to_string()));
		}
		if let Literal::Date(d) = literal {
			return Some(Self::Date(surrealdb_types::Date::from(*d).to_string()));
		}
		if let Literal::Time(t) = literal {
			return Some(Self::Time(format_time_nanos(t.nanos())));
		}
		if let Literal::Timestamp(ts) = literal {
			let s = surrealdb_types::Timestamp::from(*ts).to_string();
			return timestamp_text(&s).map(Self::Timestamp);
		}
		if let Literal::Datetime(dt) = literal {
			let s = surrealdb_types::Datetime::from(*dt).to_string();
			return timestamptz_text(&s).map(Self::TimestampTz);
		}
		if let Literal::Interval(iv) = literal {
			return Some(Self::Interval(format_pg_interval(iv.months, iv.days, iv.micros)));
		}
		if let Literal::Bytes(bytes) = literal {
			return Some(Self::Bytes(format_hex_bytes(bytes.0.as_ref())));
		}
		if let Literal::Object(_) = literal {
			return literal_to_json(literal).map(Self::Json);
		}
		if let Literal::Array(items) = literal {
			let elems: Option<Vec<Self>> = items.iter().map(Self::of_expr).collect();
			return elems.map(Self::Array);
		}
		None
	}

	/// The default that negates the number literal `operand`.
	fn negated(operand: &Expr) -> Option<Self> {
		if let Expr::Literal(Literal::Integer(n)) = operand
			&& *n >= 0
		{
			return Some(Self::Integer(-*n));
		}
		if let Expr::Literal(Literal::Decimal(d)) = operand
			&& !d.is_sign_negative()
		{
			// A number has no negative zero.
			let sign = if d.is_zero() {
				""
			} else {
				"-"
			};
			return Some(Self::Number(format!("{sign}{d}")));
		}
		None
	}

	/// The text PostgreSQL prints for this default in a column of `column`, or `None` when it does
	/// not hold such a default.
	pub fn print(&self, column: &DefaultType) -> Option<String> {
		let bare = matches!(column, DefaultType::Text | DefaultType::Varchar | DefaultType::Plain);
		match self {
			Self::String(text) => {
				let name = match column {
					DefaultType::Text => "text".to_owned(),
					DefaultType::Varchar => "character varying".to_owned(),
					DefaultType::Bpchar => "bpchar".to_owned(),
					DefaultType::Enum(name) => crate::catalog::relations::quote_ident(name),
					DefaultType::Json => "json".to_owned(),
					DefaultType::Jsonb => "jsonb".to_owned(),
					DefaultType::NamedScalar(name) => name.clone(),
					DefaultType::Uuid
					| DefaultType::Date
					| DefaultType::Timestamp
					| DefaultType::TimestampTz
					| DefaultType::Time
					| DefaultType::TimeTz
					| DefaultType::Interval
					| DefaultType::Bytea
					| DefaultType::Array {
						..
					}
					| DefaultType::Plain => return None,
				};
				Some(format!("{}::{name}", quote_literal(text)))
			}
			Self::Integer(n) if bare => Some(print_integer(*n)),
			Self::Number(digits) if bare => Some(print_number(digits)),
			Self::NumericText(digits) if bare => {
				Some(format!("{}::numeric", quote_literal(digits)))
			}
			Self::FloatText {
				digits,
				real,
			} if bare => {
				let ty = if *real {
					"real"
				} else {
					"double precision"
				};
				Some(format!("{}::{ty}", quote_literal(digits)))
			}
			Self::Boolean(value) if bare => Some(value.to_string()),
			Self::PgNowText {
				kind,
				precision,
			} if matches!(
				column,
				DefaultType::Timestamp
					| DefaultType::TimestampTz
					| DefaultType::Date
					| DefaultType::Time
					| DefaultType::TimeTz
					| DefaultType::Text
					| DefaultType::Varchar
					| DefaultType::Bpchar
			) =>
			{
				let p = precision.map(|d| format!("({d})")).unwrap_or_default();
				let rendered = match kind {
					PgNowKind::Date => "('now'::text)::date".to_owned(),
					PgNowKind::Time => format!("('now'::text)::time{p} without time zone"),
					PgNowKind::TimeTz => format!("('now'::text)::time{p} with time zone"),
					PgNowKind::Timestamp => {
						format!("('now'::text)::timestamp{p} without time zone")
					}
					PgNowKind::TimestampTz => {
						format!("('now'::text)::timestamp{p} with time zone")
					}
				};
				Some(rendered)
			}
			Self::Now
				if matches!(
					column,
					DefaultType::Timestamp
						| DefaultType::TimestampTz
						| DefaultType::Date
						| DefaultType::Time
						| DefaultType::TimeTz
						| DefaultType::Text
						| DefaultType::Varchar
						| DefaultType::Bpchar
				) =>
			{
				Some("now()".to_owned())
			}
			Self::RandomUuid if matches!(column, DefaultType::Uuid) => {
				Some("gen_random_uuid()".to_owned())
			}
			Self::OsspRandomUuid if matches!(column, DefaultType::Uuid) => {
				Some("uuid_generate_v4()".to_owned())
			}
			Self::Uuid(text) if matches!(column, DefaultType::Uuid) => {
				Some(format!("{}::uuid", quote_literal(text)))
			}
			Self::Date(text) if matches!(column, DefaultType::Date) => {
				Some(format!("{}::date", quote_literal(text)))
			}
			Self::Timestamp(text) if matches!(column, DefaultType::Timestamp) => {
				Some(format!("{}::timestamp without time zone", quote_literal(text)))
			}
			Self::TimestampTz(text) if matches!(column, DefaultType::TimestampTz) => {
				Some(format!("{}::timestamp with time zone", quote_literal(text)))
			}
			Self::Timestamp(text) if matches!(column, DefaultType::TimestampTz) => {
				Some(format!("{}::timestamp with time zone", quote_literal(&format!("{text}+00"))))
			}
			Self::Time(text) if matches!(column, DefaultType::Time) => {
				Some(format!("{}::time without time zone", quote_literal(text)))
			}
			Self::Time(text) if matches!(column, DefaultType::TimeTz) => {
				Some(format!("{}::time with time zone", quote_literal(text)))
			}
			Self::Interval(text) if matches!(column, DefaultType::Interval) => {
				Some(format!("{}::interval", quote_literal(text)))
			}
			Self::Bytes(hex) if matches!(column, DefaultType::Bytea) => {
				Some(format!("{}::bytea", quote_literal(hex)))
			}
			Self::Json(doc) if matches!(column, DefaultType::Json) => {
				Some(format!("{}::json", quote_literal(doc)))
			}
			Self::Json(doc) if matches!(column, DefaultType::Jsonb) => {
				Some(format!("{}::jsonb", quote_literal(doc)))
			}
			Self::Array(items) => {
				let DefaultType::Array {
					element_pg_type,
					element_type,
				} = column
				else {
					return None;
				};
				let mut rendered = Vec::with_capacity(items.len());
				for item in items {
					rendered.push(format_pg_array_element(item, element_type)?);
				}
				let literal = format!("{{{}}}", rendered.join(","));
				Some(format!("{}::{element_pg_type}[]", quote_literal(&literal)))
			}
			Self::Integer(_)
			| Self::Number(_)
			| Self::NumericText(_)
			| Self::FloatText {
				..
			}
			| Self::Boolean(_)
			| Self::Now
			| Self::PgNowText {
				..
			}
			| Self::MysqlNowExpr
			| Self::CurrentTimestamp(_)
			| Self::RandomUuid
			| Self::OsspRandomUuid
			| Self::Uuid(_)
			| Self::Date(_)
			| Self::Timestamp(_)
			| Self::TimestampTz(_)
			| Self::Time(_)
			| Self::Interval(_)
			| Self::Bytes(_)
			| Self::Json(_)
			| Self::UuidToBin {
				..
			} => None,
		}
	}

	/// The text MySQL lists as `information_schema.columns.column_default` for this default, and
	/// whether the default is an expression (`EXTRA` is then `DEFAULT_GENERATED`). A decimal is
	/// listed with the `scale` fractional digits of its column, which the value held by the field
	/// does not keep.
	pub fn mysql_text(&self, scale: Option<u32>) -> (String, bool) {
		match self {
			Self::String(text)
			| Self::Uuid(text)
			| Self::Date(text)
			| Self::Timestamp(text)
			| Self::Time(text)
			| Self::Interval(text)
			| Self::Bytes(text) => (text.clone(), false),
			Self::TimestampTz(text) => (text.trim_end_matches("+00").to_owned(), false),
			Self::Json(doc) => (doc.clone(), true),
			Self::Array(_) => ("[]".to_owned(), true),
			Self::Integer(n) => (n.to_string(), false),
			Self::Number(digits) | Self::NumericText(digits) => (pad_scale(digits, scale), false),
			Self::FloatText {
				digits,
				..
			} => (pad_scale(digits, scale), false),
			Self::Boolean(value) => (u8::from(*value).to_string(), false),
			Self::Now | Self::CurrentTimestamp(0) => ("CURRENT_TIMESTAMP".to_owned(), true),
			Self::PgNowText {
				precision,
				..
			} => match precision {
				Some(d) if *d > 0 => (format!("CURRENT_TIMESTAMP({d})"), true),
				_ => ("CURRENT_TIMESTAMP".to_owned(), true),
			},
			Self::MysqlNowExpr => ("now()".to_owned(), true),
			Self::CurrentTimestamp(digits) => (format!("CURRENT_TIMESTAMP({digits})"), true),
			Self::RandomUuid | Self::OsspRandomUuid => ("uuid()".to_owned(), true),
			Self::UuidToBin {
				swap: false,
			} => ("uuid_to_bin(uuid())".to_owned(), true),
			Self::UuidToBin {
				swap: true,
			} => ("uuid_to_bin(uuid(),1)".to_owned(), true),
		}
	}
}

/// Whether `expr` is a call of `time::now` with no argument.
fn is_time_now_call(expr: &Expr) -> bool {
	matches!(
		expr,
		Expr::FunctionCall(call)
			if call.arguments.is_empty()
				&& matches!(&call.receiver, Function::Normal(name) if name == "time::now")
	)
}

/// The default of a PostgreSQL column declared `DEFAULT ('now'::text)::<temporal_type>`:
/// evaluates the current date/time/timestamp (floored to optional fractional `precision`) while
/// encoding the exact PostgreSQL temporal kind and precision so `information_schema.columns`
/// prints it back verbatim.
pub fn pg_now_text_default(kind: PgNowKind, precision: Option<u8>) -> Expr {
	let now = Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
		receiver: Function::Normal("time::now".to_owned()),
		arguments: Vec::new(),
	}));
	let timed = match precision {
		Some(digits) => {
			let d = digits.min(6);
			let step = std::time::Duration::from_nanos(10u64.pow(9 - u32::from(d)));
			Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
				receiver: Function::Normal("time::floor".to_owned()),
				arguments: vec![now, Expr::Literal(Literal::Duration(step.into()))],
			}))
		}
		None => now,
	};
	match kind {
		PgNowKind::Date => Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
			receiver: Function::Normal("type::date".to_owned()),
			arguments: vec![timed],
		})),
		PgNowKind::Time => Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
			receiver: Function::Normal("type::time".to_owned()),
			arguments: vec![timed],
		})),
		PgNowKind::TimeTz => Expr::Prefix {
			op: PrefixOperator::Cast(Kind::Time),
			expr: Box::new(timed),
		},
		PgNowKind::Timestamp => Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
			receiver: Function::Normal("type::timestamp".to_owned()),
			arguments: vec![timed],
		})),
		PgNowKind::TimestampTz => {
			Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
				receiver: Function::Normal("type::datetime".to_owned()),
				arguments: vec![timed],
			}))
		}
	}
}

/// The default of a MySQL column declared `DEFAULT (now())`: evaluates to `time::now()`, cast to
/// `datetime` so the definition distinguishes it from unparenthesized `DEFAULT CURRENT_TIMESTAMP`.
pub fn mysql_now_expr_default() -> Expr {
	Expr::Prefix {
		op: PrefixOperator::Cast(Kind::Datetime),
		expr: Box::new(Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
			receiver: Function::Normal("time::now".to_owned()),
			arguments: Vec::new(),
		}))),
	}
}

/// The engine function that draws a random version 4 uuid, which `gen_random_uuid()` and the
/// `uuid-ossp` `uuid_generate_v4()` both lower to.
const RANDOM_UUID: &str = "rand::uuid::v4";

/// Whether `expr` is a call of [`RANDOM_UUID`] with no argument.
fn is_random_uuid_call(expr: &Expr) -> bool {
	matches!(
		expr,
		Expr::FunctionCall(call)
			if call.arguments.is_empty()
				&& matches!(&call.receiver, Function::Normal(name) if name == RANDOM_UUID)
	)
}

/// The default of a column declared `DEFAULT uuid_generate_v4()`: a random uuid like the one
/// `gen_random_uuid()` draws, held as the call cast to its own type so that the definition says
/// which of the two functions the client wrote ([`ColumnDefault::OsspRandomUuid`]). The cast
/// changes no value.
pub fn ossp_uuid_v4_default() -> Expr {
	Expr::Prefix {
		op: PrefixOperator::Cast(Kind::Uuid),
		expr: Box::new(Expr::FunctionCall(Box::new(surrealdb_expr::expr::FunctionCall {
			receiver: Function::Normal(RANDOM_UUID.to_owned()),
			arguments: Vec::new(),
		}))),
	}
}

/// `IF x = NULL OR x = NONE THEN NULL ELSE y END`, which is how the lowering of a prefix operator
/// or a cast keeps a NULL operand NULL: `x`, the operand the guard tests, and `y`, what the
/// operator makes of it. The guard decides nothing for the literal operands that
/// [`ColumnDefault::of_prefix`] reads, so it is looked through only where it is exactly this one.
fn null_guarded(expr: &Expr) -> Option<(&Expr, &Expr)> {
	let Expr::IfElse(ifelse) = expr else {
		return None;
	};
	let [(guard, Expr::Literal(Literal::Null))] = ifelse.exprs.as_slice() else {
		return None;
	};
	let close = ifelse.close.as_ref()?;
	let Expr::Binary {
		left,
		op: BinaryOperator::Or,
		right,
	} = guard
	else {
		return None;
	};
	let (
		Expr::Binary {
			left: is_null,
			op: BinaryOperator::Equal,
			right: null,
		},
		Expr::Binary {
			left: is_none,
			op: BinaryOperator::Equal,
			right: none,
		},
	) = (&**left, &**right)
	else {
		return None;
	};
	(**is_null == **is_none
		&& matches!(&**null, Expr::Literal(Literal::Null))
		&& matches!(&**none, Expr::Literal(Literal::None)))
	.then_some((&**is_null, close))
}

/// The lower-case text of the uuid that `text` is, if it is written as 36 characters in groups of
/// 8, 4, 4, 4 and 12 hexadecimal digits.
fn uuid_text(text: &str) -> Option<String> {
	let grouped = text.len() == 36
		&& text.bytes().enumerate().all(|(at, byte)| {
			if matches!(at, 8 | 13 | 18 | 23) {
				byte == b'-'
			} else {
				byte.is_ascii_hexdigit()
			}
		});
	grouped.then(|| text.to_ascii_lowercase())
}

/// The day that `text` is, if it is written as the midnight of a day in UTC
/// (`YYYY-MM-DDT00:00:00Z`), which is how a date is held.
fn date_text(text: &str) -> Option<String> {
	let (day, time) = text.split_at_checked(10)?;
	let digits = day.bytes().enumerate().all(|(at, byte)| {
		if matches!(at, 4 | 7) {
			byte == b'-'
		} else {
			byte.is_ascii_digit()
		}
	});
	(digits && time == "T00:00:00Z").then(|| day.to_owned())
}

/// Convert an ISO-8601 wall-clock timestamp (`YYYY-MM-DDTHH:MM:SS[.fff]` or space-separated) into
/// PostgreSQL's `YYYY-MM-DD HH:MM:SS[.fff]` form.
fn timestamp_text(text: &str) -> Option<String> {
	let trimmed = text.trim().trim_end_matches('Z');
	let (day, time) = trimmed.split_once('T').or_else(|| trimmed.split_once(' '))?;
	if day.len() != 10 {
		return None;
	}
	Some(format!("{day} {}", trim_trailing_frac_zeros(time)))
}

/// Convert an ISO-8601 UTC instant (`YYYY-MM-DDTHH:MM:SS[.fff]Z`) into PostgreSQL's
/// `YYYY-MM-DD HH:MM:SS[.fff]+00` form.
fn timestamptz_text(text: &str) -> Option<String> {
	let base = timestamp_text(text)?;
	if base.contains('+') || base[10..].contains('-') {
		Some(base)
	} else {
		Some(format!("{base}+00"))
	}
}

fn trim_trailing_frac_zeros(time: &str) -> String {
	if let Some((whole, frac)) = time.split_once('.') {
		let trimmed = frac.trim_end_matches('0');
		if trimmed.is_empty() {
			whole.to_owned()
		} else {
			format!("{whole}.{trimmed}")
		}
	} else {
		time.to_owned()
	}
}

fn format_time_nanos(nanos: u64) -> String {
	let total_secs = nanos / 1_000_000_000;
	let frac_nanos = nanos % 1_000_000_000;
	let hours = total_secs / 3600;
	let mins = (total_secs % 3600) / 60;
	let secs = total_secs % 60;
	if frac_nanos == 0 {
		format!("{hours:02}:{mins:02}:{secs:02}")
	} else {
		let frac = format!("{frac_nanos:09}");
		let frac = frac.trim_end_matches('0');
		format!("{hours:02}:{mins:02}:{secs:02}.{frac}")
	}
}

fn format_pg_interval(months: i32, days: i32, micros: i64) -> String {
	let mut parts = Vec::new();
	let years = months / 12;
	let rem_months = months % 12;
	if years != 0 {
		parts.push(if years.abs() == 1 {
			format!("{years} year")
		} else {
			format!("{years} years")
		});
	}
	if rem_months != 0 {
		parts.push(if rem_months.abs() == 1 {
			format!("{rem_months} mon")
		} else {
			format!("{rem_months} mons")
		});
	}
	if days != 0 {
		parts.push(if days.abs() == 1 {
			format!("{days} day")
		} else {
			format!("{days} days")
		});
	}
	if micros != 0 || parts.is_empty() {
		let sign = if micros < 0 {
			"-"
		} else {
			""
		};
		let abs = micros.unsigned_abs();
		let total_secs = abs / 1_000_000;
		let rem_micros = abs % 1_000_000;
		let hours = total_secs / 3600;
		let mins = (total_secs % 3600) / 60;
		let secs = total_secs % 60;
		let time_str = if rem_micros == 0 {
			format!("{sign}{hours:02}:{mins:02}:{secs:02}")
		} else {
			let frac = format!("{rem_micros:06}");
			format!("{sign}{hours:02}:{mins:02}:{secs:02}.{}", frac.trim_end_matches('0'))
		};
		parts.push(time_str);
	}
	parts.join(" ")
}

fn format_hex_bytes(bytes: &[u8]) -> String {
	use std::fmt::Write;
	let mut out = String::with_capacity(2 + bytes.len() * 2);
	out.push_str("\\x");
	for b in bytes {
		let _ = write!(out, "{b:02x}");
	}
	out
}

fn json_escape_string(s: &str) -> String {
	use std::fmt::Write;
	let mut out = String::with_capacity(s.len() + 2);
	out.push('"');
	for ch in s.chars() {
		match ch {
			'"' => out.push_str("\\\""),
			'\\' => out.push_str("\\\\"),
			'\x08' => out.push_str("\\b"),
			'\x0c' => out.push_str("\\f"),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			'\t' => out.push_str("\\t"),
			c if (c as u32) < 0x20 => {
				let _ = write!(out, "\\u{:04x}", c as u32);
			}
			c => out.push(c),
		}
	}
	out.push('"');
	out
}

fn literal_to_json(lit: &Literal) -> Option<String> {
	if let Literal::Null = lit {
		return Some("null".to_owned());
	}
	if let Literal::Bool(b) = lit {
		return Some(b.to_string());
	}
	if let Literal::Integer(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::I8(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::U8(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::I16(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::U16(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::I32(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::U32(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::U64(n) = lit {
		return Some(n.to_string());
	}
	if let Literal::F32(f) = lit {
		return f.is_finite().then(|| f.to_string());
	}
	if let Literal::Float(f) = lit {
		return f.is_finite().then(|| f.to_string());
	}
	if let Literal::Decimal(d) = lit {
		return Some(d.to_string());
	}
	if let Literal::BigDecimal(d) = lit {
		return Some(d.to_string());
	}
	if let Literal::String(s) = lit {
		return Some(json_escape_string(s.as_str()));
	}
	if let Literal::Array(items) = lit {
		let mut out = Vec::with_capacity(items.len());
		for item in items {
			let Expr::Literal(inner) = item else {
				return None;
			};
			out.push(literal_to_json(inner)?);
		}
		return Some(format!("[{}]", out.join(",")));
	}
	if let Literal::Object(entries) = lit {
		let mut out = Vec::with_capacity(entries.len());
		for entry in entries {
			let Expr::Literal(val_lit) = &entry.value else {
				return None;
			};
			let key_json = json_escape_string(&entry.key);
			let val_json = literal_to_json(val_lit)?;
			out.push(format!("{key_json}:{val_json}"));
		}
		return Some(format!("{{{}}}", out.join(",")));
	}
	None
}

fn pg_array_quote_element(raw: &str) -> String {
	let needs_quotes = raw.is_empty()
		|| raw.eq_ignore_ascii_case("null")
		|| raw
			.bytes()
			.any(|b| matches!(b, b',' | b'{' | b'}' | b'"' | b'\\' | b' ' | b'\t' | b'\n' | b'\r'));
	if !needs_quotes {
		return raw.to_owned();
	}
	let mut out = String::with_capacity(raw.len() + 2);
	out.push('"');
	for ch in raw.chars() {
		if ch == '"' || ch == '\\' {
			out.push('\\');
		}
		out.push(ch);
	}
	out.push('"');
	out
}

fn format_pg_array_element(item: &ColumnDefault, elem_ty: &DefaultType) -> Option<String> {
	match item {
		ColumnDefault::Boolean(b) if matches!(elem_ty, DefaultType::Plain) => Some(
			if *b {
				"t"
			} else {
				"f"
			}
			.to_owned(),
		),
		ColumnDefault::Integer(n) => Some(n.to_string()),
		ColumnDefault::Number(digits) | ColumnDefault::NumericText(digits) => Some(digits.clone()),
		ColumnDefault::FloatText {
			digits,
			..
		} => Some(digits.clone()),
		ColumnDefault::String(s)
		| ColumnDefault::Uuid(s)
		| ColumnDefault::Date(s)
		| ColumnDefault::Time(s)
		| ColumnDefault::Bytes(s)
		| ColumnDefault::Timestamp(s)
		| ColumnDefault::TimestampTz(s)
		| ColumnDefault::Interval(s)
		| ColumnDefault::Json(s) => Some(pg_array_quote_element(s)),
		ColumnDefault::Boolean(_)
		| ColumnDefault::Now
		| ColumnDefault::PgNowText {
			..
		}
		| ColumnDefault::MysqlNowExpr
		| ColumnDefault::CurrentTimestamp(_)
		| ColumnDefault::RandomUuid
		| ColumnDefault::OsspRandomUuid
		| ColumnDefault::Array(_)
		| ColumnDefault::UuidToBin {
			..
		} => None,
	}
}

/// `text` as a string literal: in single quotes, which a quote inside it doubles.
fn quote_literal(text: &str) -> String {
	format!("'{}'", text.replace('\'', "''"))
}

/// An integer as PostgreSQL prints it: bare when it is a non-negative 32-bit integer, otherwise
/// quoted and followed by the smallest of the types `integer` and `bigint` that holds it.
fn print_integer(n: i64) -> String {
	if (0..=i64::from(i32::MAX)).contains(&n) {
		n.to_string()
	} else if i32::try_from(n).is_ok() {
		format!("'{n}'::integer")
	} else {
		format!("'{n}'::bigint")
	}
}

/// `digits` with at least `scale` fractional digits, `3.5` as `3.50` for a scale of 2.
fn pad_scale(digits: &str, scale: Option<u32>) -> String {
	let Some(scale) = scale.and_then(|scale| usize::try_from(scale).ok()) else {
		return digits.to_owned();
	};
	let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
	if scale == 0 || fraction.len() >= scale {
		return digits.to_owned();
	}
	format!("{whole}.{fraction}{}", "0".repeat(scale - fraction.len()))
}

/// A number as PostgreSQL prints it: bare when it has a fraction and no sign, otherwise quoted and
/// followed by `numeric`. A decimal is held without its trailing zeros, so a whole number is
/// printed with the fraction `.0` that makes it a numeric constant.
fn print_number(digits: &str) -> String {
	let spelled = if digits.contains('.') {
		digits.to_owned()
	} else {
		format!("{digits}.0")
	};
	if spelled.starts_with(|c: char| c.is_ascii_digit()) {
		spelled
	} else {
		format!("'{spelled}'::numeric")
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_expr::expr::statements::define::{DefineDefault, DefineStatement};
	use surrealdb_types::ToSql;

	use super::*;

	/// The default of the column `column` of the table that `sql` creates, as the lowering of the
	/// statement defines it.
	fn defined(sql: &str, column: &str) -> Option<ColumnDefault> {
		let stmt = surrealdb_pgsql::parse_statement(sql).expect("parse");
		let exprs = crate::lower::ddl::lower_pgsql_ddl_definitions(&stmt).expect("lower");
		let field = exprs
			.iter()
			.find_map(|expr| {
				let Expr::Define(define) = expr else {
					return None;
				};
				let DefineStatement::Field(field) = &**define else {
					return None;
				};
				(field.name.to_sql() == column).then_some(field)
			})
			.expect("the column is defined");
		let DefineDefault::Set(default) = &field.default else {
			return None;
		};
		ColumnDefault::of_expr(default)
	}

	fn default_of(declaration: &str) -> Option<ColumnDefault> {
		defined(&format!("CREATE TABLE t (c {declaration})"), "c")
	}

	fn string(text: &str) -> Option<ColumnDefault> {
		Some(ColumnDefault::String(text.to_owned()))
	}

	fn number(digits: &str) -> Option<ColumnDefault> {
		Some(ColumnDefault::Number(digits.to_owned()))
	}

	#[test]
	fn a_literal_default_is_the_literal_it_is_written_as() {
		assert_eq!(default_of("text DEFAULT 'a b'"), string("a b"));
		assert_eq!(default_of("varchar(30) DEFAULT 'it''s'"), string("it's"));
		assert_eq!(default_of("integer DEFAULT 0"), Some(ColumnDefault::Integer(0)));
		assert_eq!(
			default_of("bigint DEFAULT 9999999999"),
			Some(ColumnDefault::Integer(9999999999))
		);
		assert_eq!(default_of("numeric(5,2) DEFAULT 3.5"), number("3.5"));
		// A decimal is held without its trailing zeros.
		assert_eq!(default_of("numeric(5,2) DEFAULT 100.0"), number("100"));
		assert_eq!(default_of("numeric(5,2) DEFAULT 3.50"), number("3.5"));
		assert_eq!(default_of("double precision DEFAULT 3.5"), number("3.5"));
		assert_eq!(default_of("boolean DEFAULT true"), Some(ColumnDefault::Boolean(true)));
		assert_eq!(default_of("boolean DEFAULT false"), Some(ColumnDefault::Boolean(false)));
		// A text that the input function of the column's type reads is the value it reads.
		assert_eq!(default_of("boolean DEFAULT 'yes'"), Some(ColumnDefault::Boolean(true)));
		assert_eq!(default_of("integer DEFAULT '5'"), Some(ColumnDefault::Integer(5)));
	}

	#[test]
	fn a_negated_number_is_a_negative_number() {
		assert_eq!(default_of("integer DEFAULT -1"), Some(ColumnDefault::Integer(-1)));
		assert_eq!(
			default_of("integer DEFAULT -2147483648"),
			Some(ColumnDefault::Integer(-2147483648))
		);
		assert_eq!(
			default_of("bigint DEFAULT -9999999999"),
			Some(ColumnDefault::Integer(-9999999999))
		);
		assert_eq!(default_of("numeric(5,2) DEFAULT -3.5"), number("-3.5"));
		assert_eq!(default_of("double precision DEFAULT -2.25"), number("-2.25"));
		assert_eq!(default_of("numeric(5,2) DEFAULT -0.0"), number("0"));
	}

	#[test]
	fn the_current_time_and_a_random_uuid_are_defaults_of_their_own() {
		assert_eq!(default_of("timestamp DEFAULT now()"), Some(ColumnDefault::Now));
		assert_eq!(default_of("timestamptz DEFAULT CURRENT_TIMESTAMP"), Some(ColumnDefault::Now));
		assert_eq!(default_of("uuid DEFAULT gen_random_uuid()"), Some(ColumnDefault::RandomUuid));
		assert_eq!(
			default_of("uuid DEFAULT uuid_generate_v4()"),
			Some(ColumnDefault::OsspRandomUuid)
		);
		assert_eq!(
			default_of("uuid DEFAULT (uuid_generate_v4())"),
			Some(ColumnDefault::OsspRandomUuid)
		);
		assert_eq!(
			default_of("uuid DEFAULT public.uuid_generate_v4()"),
			Some(ColumnDefault::OsspRandomUuid)
		);
	}

	#[test]
	fn a_uuid_and_a_date_are_the_text_they_print_as() {
		assert_eq!(
			default_of("uuid DEFAULT '00000000-0000-0000-0000-00000000000A'"),
			Some(ColumnDefault::Uuid("00000000-0000-0000-0000-00000000000a".to_owned()))
		);
		assert_eq!(
			default_of("date DEFAULT '2020-01-02'"),
			Some(ColumnDefault::Date("2020-01-02".to_owned()))
		);
	}

	#[test]
	fn a_default_that_is_none_of_these_forms_is_not_listed() {
		assert_eq!(default_of("text"), None);
		assert_eq!(default_of("text DEFAULT NULL"), None);
		assert_eq!(default_of("integer DEFAULT 1 + 2"), None);
		assert_eq!(default_of("integer DEFAULT length('abc')"), None);
		assert_eq!(default_of("smallint DEFAULT '7'"), Some(ColumnDefault::Integer(7)));
	}

	#[test]
	fn a_guard_that_is_not_the_one_of_the_lowering_is_not_looked_through() {
		let int = |n| Expr::Literal(Literal::Integer(n));
		let decimal =
			|text: &str| Expr::Literal(Literal::Decimal(text.parse().expect("a decimal")));
		let null = || Expr::Literal(Literal::Null);
		let if_null_then = |guard_operand: Expr, then: Expr, close: Expr| {
			let equal = |left: Expr, right: Literal| Expr::Binary {
				left: Box::new(left),
				op: BinaryOperator::Equal,
				right: Box::new(Expr::Literal(right)),
			};
			Expr::IfElse(Box::new(surrealdb_expr::expr::statements::IfelseStatement {
				exprs: vec![(
					Expr::Binary {
						left: Box::new(equal(guard_operand.clone(), Literal::Null)),
						op: BinaryOperator::Or,
						right: Box::new(equal(guard_operand, Literal::None)),
					},
					then,
				)],
				close: Some(close),
			}))
		};
		let negate = |operand: Expr| Expr::Prefix {
			op: PrefixOperator::Negate,
			expr: Box::new(operand),
		};
		// The guard of the lowering, around the operator it guards.
		let guarded = |operand: Expr, guard_operand: Expr, then: Expr| {
			if_null_then(guard_operand, then, negate(operand))
		};
		assert_eq!(
			ColumnDefault::of_expr(&guarded(int(2), int(2), null())),
			Some(ColumnDefault::Integer(-2))
		);
		// The guard tests another operand, or the branch is not NULL.
		assert_eq!(ColumnDefault::of_expr(&guarded(int(2), int(3), null())), None);
		assert_eq!(ColumnDefault::of_expr(&guarded(int(2), int(2), int(5))), None);

		// A definition stores the negation of a literal as the negative literal, under the same
		// guard of the number it negates.
		let stored = |guard_operand: Expr, close: Expr| if_null_then(guard_operand, null(), close);
		assert_eq!(
			ColumnDefault::of_expr(&stored(int(2), int(-2))),
			Some(ColumnDefault::Integer(-2))
		);
		assert_eq!(
			ColumnDefault::of_expr(&stored(decimal("2.5"), decimal("-2.5"))),
			number("-2.5")
		);
		assert_eq!(ColumnDefault::of_expr(&stored(decimal("0"), decimal("0"))), number("0"));
		for (guard_operand, close) in [
			(int(2), int(-3)),
			(int(2), int(2)),
			(int(-2), int(2)),
			(int(2), decimal("-2")),
			(decimal("2.5"), decimal("-2.4")),
			(decimal("2.5"), int(-3)),
		] {
			assert_eq!(
				ColumnDefault::of_expr(&stored(guard_operand.clone(), close.clone())),
				None,
				"{guard_operand:?} and {close:?}"
			);
		}

		// An operator applied to a literal with no guard is read as it is.
		assert_eq!(ColumnDefault::of_expr(&negate(int(2))), Some(ColumnDefault::Integer(-2)));
		assert_eq!(ColumnDefault::of_expr(&negate(Expr::Literal(Literal::Bool(true)))), None);
		let not = Expr::Prefix {
			op: PrefixOperator::Not,
			expr: Box::new(Expr::Literal(Literal::Bool(true))),
		};
		assert_eq!(ColumnDefault::of_expr(&not), None);
	}

	/// The default of the column `column` of the table that the MySQL statement `sql` creates.
	fn mysql_defined(sql: &str, column: &str) -> Option<ColumnDefault> {
		let stmt = surrealdb_mysql::parse_statement(sql).expect("parse");
		let exprs = crate::lower::ddl::lower_mysql_ddl_definitions(&stmt).expect("lower");
		let field = exprs
			.iter()
			.find_map(|expr| {
				let Expr::Define(define) = expr else {
					return None;
				};
				let DefineStatement::Field(field) = &**define else {
					return None;
				};
				(field.name.to_sql() == column).then_some(field)
			})
			.expect("the column is defined");
		let DefineDefault::Set(default) = &field.default else {
			return None;
		};
		ColumnDefault::of_expr(default)
	}

	#[test]
	fn a_mysql_current_timestamp_default_keeps_its_fractional_digits() {
		let cases = [
			("TIMESTAMP DEFAULT CURRENT_TIMESTAMP", ColumnDefault::Now),
			("TIMESTAMP DEFAULT NOW()", ColumnDefault::Now),
			("DATETIME DEFAULT CURRENT_TIMESTAMP(0)", ColumnDefault::CurrentTimestamp(0)),
			("DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3)", ColumnDefault::CurrentTimestamp(3)),
			("DATETIME(6) DEFAULT NOW(6)", ColumnDefault::CurrentTimestamp(6)),
		];
		for (declaration, expected) in cases {
			let sql = format!("CREATE TABLE t (c {declaration})");
			assert_eq!(mysql_defined(&sql, "c"), Some(expected), "{sql}");
		}
	}

	#[test]
	fn a_default_is_listed_as_mysql_lists_it() {
		use ColumnDefault as D;
		let cases = [
			(D::String("x".to_owned()), ("x", false)),
			(D::String(String::new()), ("", false)),
			(D::Integer(-7), ("-7", false)),
			(D::Number("3.5".to_owned()), ("3.5", false)),
			(D::Boolean(true), ("1", false)),
			(D::Boolean(false), ("0", false)),
			(D::Date("2020-01-02".to_owned()), ("2020-01-02", false)),
			(D::Now, ("CURRENT_TIMESTAMP", true)),
			(D::CurrentTimestamp(0), ("CURRENT_TIMESTAMP", true)),
			(D::CurrentTimestamp(3), ("CURRENT_TIMESTAMP(3)", true)),
			(D::CurrentTimestamp(6), ("CURRENT_TIMESTAMP(6)", true)),
			(D::RandomUuid, ("uuid()", true)),
			(D::OsspRandomUuid, ("uuid()", true)),
		];
		for (default, (text, generated)) in cases {
			assert_eq!(default.mysql_text(None), (text.to_owned(), generated), "{default:?}");
		}
	}

	#[test]
	fn a_decimal_default_is_listed_with_the_scale_of_its_column() {
		let cases = [
			("3.5", Some(2), "3.50"),
			("3", Some(2), "3.00"),
			("-0.5", Some(3), "-0.500"),
			("3.25", Some(2), "3.25"),
			("3.5", Some(0), "3.5"),
			("3.5", None, "3.5"),
		];
		for (digits, scale, listed) in cases {
			let default = ColumnDefault::Number(digits.to_owned());
			assert_eq!(default.mysql_text(scale).0, listed, "{digits} in scale {scale:?}");
		}
	}

	#[test]
	fn a_current_timestamp_default_is_not_a_postgresql_default() {
		for digits in 0..=6 {
			let default = ColumnDefault::CurrentTimestamp(digits);
			assert_eq!(default.print(&DefaultType::Timestamp), None, "{digits}");
			assert_eq!(default.print(&DefaultType::Plain), None, "{digits}");
		}
	}

	#[test]
	fn a_default_is_printed_as_postgresql_prints_it() {
		use ColumnDefault as D;
		use DefaultType as T;
		let text = |value: &str| D::String(value.to_owned());
		let digits = |value: &str| D::Number(value.to_owned());
		let cases = [
			(text("x"), T::Varchar, Some("'x'::character varying")),
			(text("it's"), T::Varchar, Some("'it''s'::character varying")),
			(text("a b"), T::Text, Some("'a b'::text")),
			(text(""), T::Text, Some("''::text")),
			(text("ab"), T::Bpchar, Some("'ab'::bpchar")),
			(text("a'b\\c"), T::Varchar, Some("'a''b\\c'::character varying")),
			(text("r"), T::Enum("dcolor".to_owned()), Some("'r'::dcolor")),
			(text("0"), T::Enum("Mixed_Enum".to_owned()), Some("'0'::\"Mixed_Enum\"")),
			(text("x"), T::Plain, None),
			(text("x"), T::Uuid, None),
			(D::Integer(0), T::Plain, Some("0")),
			(D::Integer(2147483647), T::Plain, Some("2147483647")),
			(D::Integer(-1), T::Plain, Some("'-1'::integer")),
			(D::Integer(-2147483648), T::Plain, Some("'-2147483648'::integer")),
			(D::Integer(2147483648), T::Plain, Some("'2147483648'::bigint")),
			(D::Integer(-2147483649), T::Plain, Some("'-2147483649'::bigint")),
			(D::Integer(1), T::Text, Some("1")),
			(D::Integer(1), T::Enum("dcolor".to_owned()), None),
			(D::Integer(1), T::Bpchar, None),
			(digits("3.5"), T::Plain, Some("3.5")),
			(digits("100.0"), T::Plain, Some("100.0")),
			(digits("100"), T::Plain, Some("100.0")),
			(digits("0"), T::Plain, Some("0.0")),
			(digits("-100"), T::Plain, Some("'-100.0'::numeric")),
			(digits("-3.5"), T::Plain, Some("'-3.5'::numeric")),
			(digits("12.5"), T::Varchar, Some("12.5")),
			(D::Boolean(true), T::Plain, Some("true")),
			(D::Boolean(false), T::Plain, Some("false")),
			(D::Boolean(true), T::Text, Some("true")),
			(D::Boolean(true), T::Date, None),
			(D::Now, T::Timestamp, Some("now()")),
			(D::Now, T::TimestampTz, Some("now()")),
			(D::Now, T::Date, Some("now()")),
			(D::Now, T::Plain, None),
			(D::RandomUuid, T::Uuid, Some("gen_random_uuid()")),
			(D::RandomUuid, T::Text, None),
			(D::OsspRandomUuid, T::Uuid, Some("uuid_generate_v4()")),
			(D::OsspRandomUuid, T::Text, None),
			(
				D::Uuid("00000000-0000-0000-0000-000000000001".to_owned()),
				T::Uuid,
				Some("'00000000-0000-0000-0000-000000000001'::uuid"),
			),
			(D::Uuid("00000000-0000-0000-0000-000000000001".to_owned()), T::Text, None),
			(D::Date("2020-01-02".to_owned()), T::Date, Some("'2020-01-02'::date")),
			(D::Date("2020-01-02".to_owned()), T::Timestamp, None),
		];
		for (default, column, printed) in cases {
			assert_eq!(default.print(&column).as_deref(), printed, "{default:?} in {column:?}");
		}
	}
}
