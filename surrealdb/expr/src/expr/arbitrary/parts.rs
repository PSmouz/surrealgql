use std::ops::Bound;
use std::sync::LazyLock;

use arbitrary::Arbitrary;
use surrealdb_types::ToSql;
use unicase::UniCase;

use crate::expr::access_type::{JwtAccess, JwtAccessIssue, JwtAccessVerify};
use crate::expr::arbitrary::idiom::plain_idiom;
use crate::expr::arbitrary::place::{MAX_DEPTH, QUERY_BUDGET, place, within};
use crate::expr::arbitrary::{arb_vec1, arb_vec2, atleast_one, basic_idiom};
use crate::expr::builtin_paths::{PATHS, PathKind};
use crate::expr::field::Selector;
use crate::expr::order::{OrderList, Ordering};
use crate::expr::statements::access::Subject;
use crate::expr::statements::define::config::api::Middleware;
use crate::expr::{
	ClosureExpr, Data, Expr, Fetch, Field, Fields, Function, FunctionCall, Group, Groups, Idiom,
	Kind, Literal, Lookup, Model, Order, Part, RecordIdKeyLit, RecordIdKeyRangeLit, RecordIdLit,
	Split, Splits,
};
use crate::parser::{ParserConfig, ParserSettings, fields_with_settings};

/// The builtin functions a query can call by their current name.
static FN_PATHS: LazyLock<Vec<&'static UniCase<&'static str>>> = LazyLock::new(|| {
	PATHS
		.entries()
		.filter(|(_, (k, renamed, _))| matches!(k, PathKind::Function) && renamed.is_none())
		.map(|(name, _)| name)
		.collect()
});

impl<'a> Arbitrary<'a> for Function {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		match u.int_in_range::<u8>(0..=5)? {
			0 => Ok(Function::Normal(u.choose(&FN_PATHS)?.to_string())),
			1 => Ok(Self::Custom(u.arbitrary()?)),
			2 => Ok(Self::Script(u.arbitrary()?)),
			3 => Ok(Self::Model(u.arbitrary()?)),
			4 => Ok(Self::Module(u.arbitrary()?, u.arbitrary()?, u.arbitrary()?)),
			5 => Ok(Self::Silo {
				org: u.arbitrary()?,
				pkg: u.arbitrary()?,
				major: u.arbitrary()?,
				minor: u.arbitrary()?,
				patch: u.arbitrary()?,
				sub: u.arbitrary()?,
			}),
			_ => unreachable!(),
		}
	}
}

impl<'a> Arbitrary<'a> for ClosureExpr {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let args = u.arbitrary()?;
		let returns: Option<Kind> = u.arbitrary()?;
		// A closure body is not part of a loop the closure stands in.
		let body = within(
			|place| place.in_loop = false,
			|| -> arbitrary::Result<Expr> {
				Ok(if returns.is_some() {
					Expr::Block(u.arbitrary()?)
				} else {
					u.arbitrary()?
				})
			},
		)?;
		Ok(ClosureExpr {
			args,
			returns,
			body,
		})
	}
}

pub fn data_values<'a>(
	u: &mut arbitrary::Unstructured<'a>,
) -> arbitrary::Result<Vec<Vec<(Idiom, Expr)>>> {
	let mut idioms: Vec<Idiom> = vec![plain_idiom(u)?];
	for _ in 0..u.arbitrary_len::<Idiom>()? {
		idioms.push(plain_idiom(u)?);
	}

	let mut values = Vec::with_capacity(idioms.len());
	for i in idioms.iter() {
		values.push((i.clone(), u.arbitrary()?));
	}
	let rows = u.arbitrary_len::<Vec<Expr>>()?;
	let mut res = Vec::with_capacity(rows + 1);
	res.push(values);
	for _ in 0..rows {
		let mut values = Vec::with_capacity(idioms.len());

		for i in idioms.iter() {
			values.push((i.clone(), u.arbitrary()?));
		}
		res.push(values)
	}
	Ok(res)
}

impl<'a> Arbitrary<'a> for Data {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let r = match u.int_in_range(0u8..=5)? {
			0 => Data::SetExpression(atleast_one(u)?),
			1 => Data::UnsetExpression(arb_vec1(u, |u| plain_idiom(u))?),
			2 => Data::PatchExpression(u.arbitrary()?),
			3 => Data::MergeExpression(u.arbitrary()?),
			4 => Data::ReplaceExpression(u.arbitrary()?),
			5 => Data::ContentExpression(u.arbitrary()?),
			_ => unreachable!(),
		};
		Ok(r)
	}
}

pub fn insert_data<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Data> {
	let res = match u.int_in_range::<u8>(0..=1)? {
		0 => Data::SingleExpression(u.arbitrary()?),
		1 => {
			let res = data_values(u)?;
			Data::ValuesExpression(res)
		}
		_ => unreachable!(),
	};
	Ok(res)
}

impl<'a> Arbitrary<'a> for Model {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let version = format!(
			"{}.{}.{}",
			u.arbitrary::<u32>()?,
			u.arbitrary::<u32>()?,
			u.arbitrary::<u32>()?
		);

		Ok(Model {
			version: version.into(),
			name: u.arbitrary()?,
		})
	}
}

impl<'a> Arbitrary<'a> for Fetch {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let r = match u.int_in_range(0u8..=2)? {
			0 => Expr::Param(u.arbitrary()?),
			// The parser charges a query level for the argument list.
			1 if place().query < QUERY_BUDGET => Expr::FunctionCall(Box::new(FunctionCall {
				receiver: Function::Normal("type::field".to_string()),
				arguments: within(|place| place.query += 1, || u.arbitrary())?,
			})),
			1 => Expr::Param(u.arbitrary()?),
			2 => Expr::Idiom(plain_idiom(u)?),
			_ => unreachable!(),
		};
		Ok(Fetch(r))
	}
}

impl<'a> Arbitrary<'a> for RecordIdKeyRangeLit {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let start = match u.int_in_range(0u8..=2)? {
			0 => Bound::Unbounded,
			1 => Bound::Included(record_id_key_no_range(u)?),
			2 => Bound::Excluded(record_id_key_no_range(u)?),
			_ => unreachable!(),
		};
		let end = match u.int_in_range(0u8..=2)? {
			0 => Bound::Unbounded,
			1 => Bound::Included(record_id_key_no_range(u)?),
			2 => Bound::Excluded(record_id_key_no_range(u)?),
			_ => unreachable!(),
		};
		Ok(RecordIdKeyRangeLit {
			start,
			end,
		})
	}
}

pub fn record_id_no_range<'a>(
	u: &mut arbitrary::Unstructured<'a>,
) -> arbitrary::Result<RecordIdLit> {
	Ok(RecordIdLit {
		table: u.arbitrary()?,
		key: record_id_key_no_range(u)?,
	})
}

pub fn record_id_key_no_range<'a>(
	u: &mut arbitrary::Unstructured<'a>,
) -> arbitrary::Result<RecordIdKeyLit> {
	let r = match u.int_in_range(0u8..=5)? {
		0 => RecordIdKeyLit::Number(u.arbitrary()?),
		1 => RecordIdKeyLit::String(u.arbitrary()?),
		2 => RecordIdKeyLit::Uuid(u.arbitrary()?),
		3 => RecordIdKeyLit::Array(u.arbitrary()?),
		4 => RecordIdKeyLit::Object(u.arbitrary()?),
		5 => RecordIdKeyLit::Generate(u.arbitrary()?),
		_ => unreachable!(),
	};
	Ok(r)
}

impl<'a> Arbitrary<'a> for Subject {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let r = match u.int_in_range(0u8..=1)? {
			0 => Subject::User(u.arbitrary()?),
			1 => Subject::Record(record_id_no_range(u)?),
			_ => unreachable!(),
		};
		Ok(r)
	}
}

impl<'a> Arbitrary<'a> for Selector {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let alias = if u.arbitrary()? {
			Some(basic_idiom(u)?)
		} else {
			None
		};

		let expr = u.arbitrary()?;
		let expr = if let Expr::Table(x) = expr {
			Expr::Idiom(Idiom::field(x))
		} else {
			expr
		};

		Ok(Selector {
			expr,
			alias,
		})
	}
}

impl<'a> Arbitrary<'a> for Lookup {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let r = match u.int_in_range(0u8..=2)? {
			0 => Lookup {
				kind: u.arbitrary()?,
				..Default::default()
			},
			1 => Lookup {
				kind: u.arbitrary()?,
				what: vec![u.arbitrary()?],
				..Default::default()
			},
			2 => {
				let mut expr: Option<Fields> = u.arbitrary()?;

				let (split, group, order) = if let Some(expr) = &mut expr {
					// `SPLIT` and `GROUP` exclude each other.
					let group = if u.arbitrary()? {
						Some(arb_group(u, expr)?)
					} else {
						None
					};
					let split = if group.is_none() && u.arbitrary()? {
						Some(arb_splits(u, expr)?)
					} else {
						None
					};

					let order = if u.arbitrary()? {
						Some(arb_order(u, expr)?)
					} else {
						None
					};

					(split, group, order)
				} else {
					(None, None, None)
				};

				let alias = match u.int_in_range(0u8..=1)? {
					0 => Some(plain_idiom(u)?),
					1 => None,
					_ => unreachable!(),
				};

				let only = expr.is_some() && u.arbitrary()?;

				Lookup {
					kind: u.arbitrary()?,
					expr,
					only,
					what: u.arbitrary()?,
					cond: u.arbitrary()?,
					split,
					group,
					order,
					limit: u.arbitrary()?,
					start: u.arbitrary()?,
					alias,
					mark: u.arbitrary()?,
				}
			}
			_ => unreachable!(),
		};

		Ok(r)
	}
}

impl<'a> Arbitrary<'a> for Middleware {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let mut name = "api::".to_string();
		name.push_str(u.arbitrary()?);

		Ok(Middleware {
			name: name.into(),
			args: u.arbitrary()?,
		})
	}
}

/// Draws what a kind holds of other kinds: the kind of a set's or array's items, a function's
/// argument or return kinds, or a literal array's or object's kinds. Kinds nest only through
/// this draw and [`either_kind`], so each nesting counts one level in the place's depth, and one
/// [`MAX_DEPTH`] deep a kind holds no other: the draw is `T::default()`.
pub fn nested_kind<'a, T: Arbitrary<'a> + Default>(
	u: &mut arbitrary::Unstructured<'a>,
) -> arbitrary::Result<T> {
	if place().depth >= MAX_DEPTH {
		return Ok(T::default());
	}
	within(|place| place.depth += 1, || u.arbitrary())
}

/// Draws the kinds of an either kind: at least two. An either kind nested in this one counts
/// one level of depth, as [`nested_kind`] does, and one [`MAX_DEPTH`] deep is drawn as `string`.
pub fn either_kind<'a>(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Vec<Kind>> {
	let mut k = arb_vec2(u, |u| {
		let r = match u.int_in_range(0u8..=23)? {
			0 => Kind::None,
			1 => Kind::Null,
			2 => Kind::Bool,
			3 => Kind::Bytes,
			4 => Kind::Datetime,
			5 => Kind::Decimal,
			6 => Kind::Duration,
			7 => Kind::Float,
			8 => Kind::Int,
			9 => Kind::Number,
			10 => Kind::Object,
			11 => Kind::String,
			12 => Kind::Uuid,
			13 => Kind::Regex,
			14 => Kind::Table(u.arbitrary()?),
			15 => Kind::Record(u.arbitrary()?),
			16 => Kind::Geometry(u.arbitrary()?),
			17 if place().depth < MAX_DEPTH => {
				Kind::Either(within(|place| place.depth += 1, || either_kind(u))?)
			}
			17 => Kind::String,
			18 => Kind::Set(nested_kind(u)?, u.arbitrary()?),
			19 => Kind::Array(nested_kind(u)?, u.arbitrary()?),
			20 => Kind::Function(nested_kind(u)?, nested_kind(u)?),
			21 => Kind::Range,
			22 => Kind::Literal(u.arbitrary()?),
			23 => Kind::File(u.arbitrary()?),

			_ => unreachable!(),
		};
		Ok(r)
	})?;

	let Kind::Either(k) = Kind::either(k.clone()) else {
		if k.contains(&Kind::None) {
			k.push(Kind::Null)
		} else {
			k.push(Kind::None)
		};
		let Kind::Either(k) = Kind::either(k) else {
			unreachable!()
		};
		return Ok(k);
	};

	Ok(k)
}

pub fn arb_splits<'a>(
	u: &mut arbitrary::Unstructured<'a>,
	expr: &mut Fields,
) -> arbitrary::Result<Splits> {
	if expr.has_all_selection() {
		return arb_vec1(u, |u| basic_idiom(u).map(Split)).map(Splits);
	}
	let mut res = vec![Split(idiom_from_expr(u, expr)?)];
	for _ in 0..u.arbitrary_len::<Idiom>()? {
		res.push(Split(idiom_from_expr(u, expr)?))
	}
	Ok(Splits(res))
}

pub fn arb_order<'a>(
	u: &mut arbitrary::Unstructured<'a>,
	expr: &mut Fields,
) -> arbitrary::Result<Ordering> {
	if u.arbitrary()? {
		return Ok(Ordering::Random);
	}

	if expr.has_all_selection() {
		return Ok(Ordering::Order(u.arbitrary()?));
	}

	let mut res = vec![Order {
		value: idiom_from_expr(u, expr)?,
		collate: u.arbitrary()?,
		numeric: u.arbitrary()?,
		direction: u.arbitrary()?,
	}];
	for _ in 0..u.arbitrary_len::<Idiom>()? {
		res.push(Order {
			value: idiom_from_expr(u, expr)?,
			collate: u.arbitrary()?,
			numeric: u.arbitrary()?,
			direction: u.arbitrary()?,
		});
	}
	Ok(Ordering::Order(OrderList(res)))
}

pub fn arb_group<'a>(
	u: &mut arbitrary::Unstructured<'a>,
	expr: &mut Fields,
) -> arbitrary::Result<Groups> {
	if expr.has_all_selection() {
		return arb_vec1(u, |u| basic_idiom(u).map(Group)).map(Groups);
	}

	let mut res = vec![Group(idiom_from_expr(u, expr)?)];
	for _ in 0..u.arbitrary_len::<Idiom>()? {
		res.push(Group(idiom_from_expr(u, expr)?))
	}
	Ok(Groups(res))
}

fn idiom_is_basic(idiom: &Idiom) -> bool {
	let Some(Part::Field(_)) = idiom.0.first() else {
		return false;
	};

	for p in idiom.0[1..].iter() {
		if !matches!(
			p,
			Part::Field(_)
				| Part::All | Part::Value(Expr::Literal(
				Literal::Integer(_) | Literal::Float(_) | Literal::Decimal(_)
			))
		) {
			return false;
		}
	}

	true
}

/// The name a `SPLIT`, `GROUP` or `ORDER` clause gives a selected expression without an alias,
/// as the parser derives it from the expression the formatted text reads back as: the idiom
/// itself when that is an idiom, or else the name [`Expr::to_idiom`] derives. The name is taken
/// from the text read back, not from the drawn expression, because a drawn expression can read
/// back as a different one with a different name: a method call drawn as a postfix operator
/// reads back as a part of an idiom, and a file the file-string grammar cannot spell is written
/// as a call to `type::file`. `None` when the text reads back as an idiom such a clause cannot
/// spell, or does not read back as one field.
fn parsed_name(expr: &Expr) -> Option<Idiom> {
	let settings = ParserSettings::all_features(&ParserConfig::default());
	let Ok(Fields::Select(mut fields)) = fields_with_settings(&expr.to_sql(), settings, true)
	else {
		return None;
	};
	let (Some(Field::Single(selector)), None) = (fields.pop(), fields.pop()) else {
		return None;
	};
	if selector.alias.is_some() {
		return None;
	}
	if let Expr::Idiom(x) = selector.expr {
		return idiom_is_basic(&x).then_some(x);
	}
	Some(selector.expr.to_idiom())
}

/// The name of a selected field, which the clause after the projection may name. A field that
/// has no name such a clause can spell gets a basic idiom selected next to it, and the clause
/// names that one.
fn idiom_from_expr<'a>(
	u: &mut arbitrary::Unstructured<'a>,
	expr: &mut Fields,
) -> arbitrary::Result<Idiom> {
	if expr.has_all_selection() {
		return basic_idiom(u);
	}

	match expr {
		Fields::Value(selector) => {
			if let Some(alias) = selector.alias.clone() {
				return Ok(alias);
			}
			if let Some(name) = parsed_name(&selector.expr) {
				return Ok(name);
			}

			let first = selector.clone();
			let res = basic_idiom(u)?;
			*expr = Fields::Select(vec![
				Field::Single(*first),
				Field::Single(Selector {
					expr: Expr::Idiom(res.clone()),
					alias: None,
				}),
			]);

			Ok(res)
		}
		Fields::Select(fields) => {
			let Field::Single(selector) = u.choose(fields)? else {
				return basic_idiom(u);
			};

			if let Some(alias) = selector.alias.clone() {
				return Ok(alias);
			}
			if let Some(name) = parsed_name(&selector.expr) {
				return Ok(name);
			}

			let idiom = basic_idiom(u)?;
			fields.push(Field::Single(Selector {
				expr: Expr::Idiom(idiom.clone()),
				alias: None,
			}));
			Ok(idiom)
		}
	}
}

impl<'a> Arbitrary<'a> for JwtAccess {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let verify = u.arbitrary()?;
		let issue = if u.arbitrary()? {
			let alg = if let JwtAccessVerify::Key(ref ver) = verify {
				ver.alg
			} else {
				u.arbitrary()?
			};

			if alg.is_symmetric() {
				None
			} else {
				let key = u.arbitrary()?;
				Some(JwtAccessIssue {
					alg,
					key,
				})
			}
		} else {
			None
		};

		// An audience list is either absent or non-empty: `AUDIENCE` with no
		// entries is not representable in the grammar.
		let audience = if u.arbitrary()? {
			let mut list: Vec<Expr> = u.arbitrary()?;
			list.push(u.arbitrary()?);
			Some(list)
		} else {
			None
		};

		Ok(JwtAccess {
			verify,
			issue,
			audience,
		})
	}
}
