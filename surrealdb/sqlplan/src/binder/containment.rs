//! The choice of an operator for `@>`, `<@` and `&&`, made from the types of the operands as
//! PostgreSQL makes it.
//!
//! One function, [`resolve`], decides every pair of operands. Each operand is first typed by
//! [`Operand::of`] as `unknown` (an untyped `NULL`, an untyped string literal, a parameter the
//! client left open), as a type the binder models, or as a type it does not (`Opaque`), and the
//! pair is then looked up in the overloads PostgreSQL defines for the operator (`pg_operator`):
//!
//! - two operands of type `unknown` give each other no type: `operator is not unique` (`42725`);
//! - an operand of type `unknown` beside a typed one is first read as that type, and an operator
//!   defined for the type on both sides is the one chosen; otherwise the overloads that take the
//!   type on its side are the candidates, and none is `operator does not exist` (`42883`), one is
//!   chosen, and several are `operator is not unique`;
//! - two typed operands need an overload that takes both, and its type parameters must agree: the
//!   element types of two arrays are the same type (no widening), a range holds the element it
//!   contains, and two ranges are of one subtype;
//! - an operand of a type the binder does not model is never refused.
//!
//! The operands are only classified here; [`Containment`] says which operator the engine lowers
//! an accepted pair as.

use surrealdb_expr::expr::statements::define::SqlTypeDialect;

use crate::catalog::{BinderCatalog, ParameterType};
use crate::descriptor::{RangeElement, SqlType};
use crate::dialect::SqlDialect;
use crate::error::PlanError;
use crate::functions::FunctionRegistry;
use crate::ir::{BoundBinaryOp, BoundExpr, BoundLiteral, BoundUnaryOp};

/// The operators this module chooses for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ContainmentOp {
	/// `@>`
	Contains,
	/// `<@`
	ContainedBy,
	/// `&&`
	Overlaps,
}

impl ContainmentOp {
	fn symbol(self) -> &'static str {
		match self {
			Self::Contains => "@>",
			Self::ContainedBy => "<@",
			Self::Overlaps => "&&",
		}
	}

	/// The overloads PostgreSQL defines for the operator, by the type each side takes, for the
	/// types the binder models.
	fn overloads(self) -> &'static [(Side, Side)] {
		use Side::{
			Array, Circle, Element, GeoBox as Box, Inet, Jsonb, Line, Lseg, Multirange, Path,
			Point, Polygon, Range,
		};
		match self {
			Self::Contains => &[
				(Array, Array),
				(Range, Range),
				(Range, Multirange),
				(Multirange, Range),
				(Multirange, Multirange),
				(Range, Element),
				(Multirange, Element),
				(Jsonb, Jsonb),
				(Box, Box),
				(Box, Point),
				(Circle, Circle),
				(Circle, Point),
				(Polygon, Polygon),
				(Polygon, Point),
				(Path, Point),
			],
			Self::ContainedBy => &[
				(Array, Array),
				(Element, Range),
				(Element, Multirange),
				(Range, Range),
				(Range, Multirange),
				(Multirange, Range),
				(Multirange, Multirange),
				(Box, Box),
				(Circle, Circle),
				(Jsonb, Jsonb),
				(Lseg, Box),
				(Lseg, Line),
				(Point, Box),
				(Point, Circle),
				(Point, Line),
				(Point, Lseg),
				(Point, Path),
				(Point, Polygon),
				(Polygon, Polygon),
			],
			Self::Overlaps => &[
				(Array, Array),
				(Multirange, Multirange),
				(Multirange, Range),
				(Range, Multirange),
				(Range, Range),
				(Box, Box),
				(Circle, Circle),
				(Inet, Inet),
				(Polygon, Polygon),
			],
		}
	}
}

/// What the engine lowers an accepted pair of operands as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Containment {
	/// The array operators: neither operand is typed as something other than an array.
	Array,
	/// The operator of the operands' own type, which is the JSON containment in the plan whatever
	/// the type, and which the lowering refuses unless it is the containment of an element by a
	/// range.
	Typed,
}

/// The type a side of an overload takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
	/// `anyarray`.
	Array,
	/// `jsonb`.
	Jsonb,
	/// `anyrange`.
	Range,
	/// `anymultirange`.
	Multirange,
	/// `anyelement`: any type, which a range must hold.
	Element,
	/// `inet`, which a `cidr` converts to.
	Inet,
	Point,
	Lseg,
	Path,
	GeoBox,
	Circle,
	Polygon,
	Line,
}

/// The type of an operand the binder models.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
	/// An array, of the element type when it is stated.
	Array(Option<SqlType>),
	/// `jsonb`, as `json` (which no containment operator takes) is a plain type.
	Jsonb,
	Range(RangeElement),
	Multirange(RangeElement),
	/// Any other type: a scalar, a geometric type, a network address.
	Plain(SqlType),
	/// A type the engine knows by its own catalog and not as the statement states it (the result
	/// of a function, a column the engine defines): it is the type of the engine, which
	/// PostgreSQL may name differently, so it is never taken to differ from the subtype of a
	/// range when it is an integer of any width, and is refused only where no type could fit.
	Inexact(SqlType),
}

/// The type PostgreSQL gives an operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operand {
	/// `unknown`: an untyped `NULL`, an untyped string literal, or a parameter the client did not
	/// give a type.
	Unknown,
	/// A type the binder models.
	Typed(Class),
	/// A type the binder does not model, or does not know the operand's.
	Opaque,
}

impl Class {
	/// The name PostgreSQL gives the type in an error message.
	fn name(self) -> Option<String> {
		match self {
			Self::Array(element) => element?.name().map(|name| format!("{name}[]")),
			Self::Jsonb => Some("jsonb".to_owned()),
			Self::Range(element) => SqlType::Range(element).name(),
			Self::Multirange(element) => SqlType::Multirange(element).name(),
			// `jsonb` is its own class, so the plain `Json` is `json`.
			Self::Plain(SqlType::Json) => Some("json".to_owned()),
			Self::Plain(ty) | Self::Inexact(ty) => ty.name(),
		}
	}

	/// The type of a class that is not an array, a range or `jsonb`.
	fn plain_type(self) -> Option<SqlType> {
		match self {
			Self::Plain(ty) | Self::Inexact(ty) => Some(ty),
			Self::Array(_) | Self::Jsonb | Self::Range(_) | Self::Multirange(_) => None,
		}
	}

	/// Whether an overload that takes `side` takes this type.
	fn fits(self, side: Side) -> bool {
		match (side, self) {
			(Side::Element, _) => true,
			(Side::Array, Self::Array(_))
			| (Side::Jsonb, Self::Jsonb)
			| (Side::Range, Self::Range(_))
			| (Side::Multirange, Self::Multirange(_)) => true,
			(Side::Inet, _) => matches!(self.plain_type(), Some(SqlType::Inet | SqlType::Cidr)),
			(Side::Point, _) => self.plain_type() == Some(SqlType::Point),
			(Side::Lseg, _) => self.plain_type() == Some(SqlType::Lseg),
			(Side::Path, _) => self.plain_type() == Some(SqlType::Path),
			(Side::GeoBox, _) => self.plain_type() == Some(SqlType::PgBox),
			(Side::Circle, _) => self.plain_type() == Some(SqlType::Circle),
			(Side::Polygon, _) => self.plain_type() == Some(SqlType::Polygon),
			(Side::Line, _) => self.plain_type() == Some(SqlType::Line),
			(Side::Array | Side::Jsonb | Side::Range | Side::Multirange, _) => false,
		}
	}

	/// Whether the element type that `element` stands for is the type of this operand: a range
	/// holds an element of its subtype and no other.
	fn is_subtype_of(self, element: RangeElement) -> bool {
		let subtype = match element {
			RangeElement::Int4 => SqlType::Int4,
			RangeElement::Int8 => SqlType::Int8,
			RangeElement::Numeric => SqlType::Numeric,
			RangeElement::Timestamp => SqlType::Timestamp,
			RangeElement::Timestamptz => SqlType::TimestampTz,
			RangeElement::Date => SqlType::Date,
		};
		match self {
			Self::Plain(ty) => ty == subtype,
			// The engine's integer may be the statement's of another width.
			Self::Inexact(ty) => {
				let integer = |ty| matches!(ty, SqlType::Int2 | SqlType::Int4 | SqlType::Int8);
				ty == subtype || (integer(ty) && integer(subtype))
			}
			Self::Array(_) | Self::Jsonb | Self::Range(_) | Self::Multirange(_) => false,
		}
	}

	/// The subtype of a range or multirange.
	fn subtype(self) -> Option<RangeElement> {
		match self {
			Self::Range(element) | Self::Multirange(element) => Some(element),
			Self::Array(_) | Self::Jsonb | Self::Plain(_) | Self::Inexact(_) => None,
		}
	}

	/// Whether the type is one no array operator reads: anything but an array.
	fn is_not_an_array(self) -> bool {
		!matches!(self, Self::Array(_))
	}
}

/// Whether the overload takes the types `left` and `right`, whose parameters must agree.
fn overload_takes(overload: (Side, Side), left: Class, right: Class) -> bool {
	let (side_left, side_right) = overload;
	if !left.fits(side_left) || !right.fits(side_right) {
		return false;
	}
	match (side_left, side_right) {
		(Side::Array, Side::Array) => match (left, right) {
			(Class::Array(Some(l)), Class::Array(Some(r))) => l == r,
			_ => true,
		},
		(Side::Range | Side::Multirange, Side::Range | Side::Multirange) => {
			left.subtype() == right.subtype()
		}
		(Side::Range | Side::Multirange, Side::Element) => {
			left.subtype().is_some_and(|element| right.is_subtype_of(element))
		}
		(Side::Element, Side::Range | Side::Multirange) => {
			right.subtype().is_some_and(|element| left.is_subtype_of(element))
		}
		_ => true,
	}
}

/// The type an operand of type `unknown` is read as when an operator is chosen for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadAs {
	/// The type of the operand beside it: an operator takes that type on both sides.
	Peer,
	/// The type the one overload that takes the other operand's type takes on its side.
	Side(Side),
}

/// The outcome of choosing an operator for one typed operand and one of type `unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Chosen {
	One(ReadAs),
	None,
	Several,
}

/// Choose the overload for `typed` beside an operand of type `unknown`, which is `typed` on the
/// left of the operator when `typed_on_left`.
fn choose_for_unknown(op: ContainmentOp, typed: Class, typed_on_left: bool) -> Chosen {
	// An operator defined for the type on both sides is the one an operand of unknown type is
	// read as: it is the first thing PostgreSQL looks for.
	if op
		.overloads()
		.iter()
		.any(|&(l, r)| l != Side::Element && r != Side::Element && typed.fits(l) && typed.fits(r))
	{
		return Chosen::One(ReadAs::Peer);
	}
	let mut candidates = op.overloads().iter().filter(|&&(l, r)| {
		typed.fits(if typed_on_left {
			l
		} else {
			r
		})
	});
	match (candidates.next(), candidates.next()) {
		(None, _) => Chosen::None,
		(Some(&(l, r)), None) => Chosen::One(ReadAs::Side(if typed_on_left {
			r
		} else {
			l
		})),
		(Some(_), Some(_)) => Chosen::Several,
	}
}

/// What choosing the operator for a pair of operands found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Resolution {
	/// What the engine lowers the pair as.
	containment: Containment,
	/// The type each operand is read as where it is of type `unknown` (a parameter the client
	/// left open): the type of the operand beside it, or the one the only overload that takes that
	/// operand's type gives it. `None` for an operand whose type is stated, and where the binder
	/// has no type for it.
	read_as: [Option<SqlType>; 2],
}

/// Decide whether `op` accepts the operands `left` and `right`, and what an accepted pair is
/// lowered as.
pub(super) fn resolve(
	op: ContainmentOp,
	left: &BoundExpr,
	right: &BoundExpr,
	catalog: &dyn BinderCatalog,
) -> Result<Containment, PlanError> {
	resolve_operands(op, left, right, catalog).map(|resolution| resolution.containment)
}

/// The types the parameters among `left` and `right` are read as when `op` is chosen for them,
/// from the same decision [`resolve`] makes. A pair the operator refuses has none.
pub(crate) fn resolved_parameter_types(
	op: ContainmentOp,
	left: &BoundExpr,
	right: &BoundExpr,
	catalog: &dyn BinderCatalog,
) -> [Option<SqlType>; 2] {
	resolve_operands(op, left, right, catalog).map_or([None, None], |resolution| resolution.read_as)
}

/// The operator the plan operator `op` is the bound form of, for the operators this module
/// chooses for. A containment `a <@ b` of another type than arrays is bound as `b @> a`, which is
/// the operator the pair is read by.
pub(crate) fn operator_of(op: BoundBinaryOp) -> Option<ContainmentOp> {
	if matches!(op, BoundBinaryOp::ArrayContains | BoundBinaryOp::JsonContains) {
		Some(ContainmentOp::Contains)
	} else if matches!(op, BoundBinaryOp::ArrayContainedBy) {
		Some(ContainmentOp::ContainedBy)
	} else if matches!(op, BoundBinaryOp::ArrayOverlaps) {
		Some(ContainmentOp::Overlaps)
	} else {
		None
	}
}

/// The type of `expr` where the statement says it: the type a client declared for a parameter, the
/// declared type of a column or a cast, the type of a literal. `None` where it does not, and where
/// the operand's type is not one the catalog types state.
pub(crate) fn operand_type(expr: &BoundExpr, catalog: &dyn BinderCatalog) -> Option<SqlType> {
	match Operand::of(expr, catalog) {
		Operand::Typed(class) => type_of_class(class),
		Operand::Unknown | Operand::Opaque => None,
	}
}

/// What the statement says about `expr` as an operand of `||`: its type as [`operand_type`] gives
/// it, except that an array is an array when its element type is not known (an array column the
/// catalog states no element type of is an array of an unknown type), and a string literal is
/// flagged.
pub(crate) fn concat_operand(
	expr: &BoundExpr,
	catalog: &dyn BinderCatalog,
) -> crate::array_concat::Operand {
	let column = if let BoundExpr::Column(col) = expr
		&& matches!(col.declared_type, SqlType::Array(_))
	{
		Some(col.declared_type)
	} else {
		None
	};
	crate::array_concat::Operand {
		ty: concat_type(Operand::of(expr, catalog), column),
		string_literal: matches!(expr, BoundExpr::Literal(BoundLiteral::String(_))),
	}
}

/// What the statement says about the parameter `$number` as an operand of `||`, which is what the
/// client declared for it: the same answer [`concat_operand`] gives a bound parameter, for a caller
/// that holds the parameter in another form (the lowering of a write).
pub(crate) fn parameter_concat_operand(
	number: usize,
	catalog: &dyn BinderCatalog,
) -> crate::array_concat::Operand {
	crate::array_concat::Operand {
		ty: concat_type(Operand::of_parameter(number, catalog), None),
		string_literal: false,
	}
}

/// The type `operand` states for `||`. An array of no stated element type is the declared type of
/// the array `column` it is, and otherwise an array of an unknown type.
fn concat_type(operand: Operand, column: Option<SqlType>) -> Option<SqlType> {
	match operand {
		Operand::Typed(Class::Array(None)) => {
			Some(column.unwrap_or(SqlType::Array(&SqlType::Unknown)))
		}
		Operand::Typed(class) => type_of_class(class),
		Operand::Unknown | Operand::Opaque => None,
	}
}

/// The type of the parameter `expr` as the client declared it, when it did.
pub(crate) fn declared_parameter_type(
	expr: &BoundExpr,
	catalog: &dyn BinderCatalog,
) -> Option<SqlType> {
	let BoundExpr::Param {
		index,
		..
	} = expr
	else {
		return None;
	};
	match catalog.parameter_type(*index) {
		Some(ParameterType::Declared(oid)) => match class_of_oid(oid) {
			Operand::Typed(class) => type_of_class(class),
			Operand::Unknown | Operand::Opaque => None,
		},
		Some(ParameterType::Unspecified) | None => None,
	}
}

fn resolve_operands(
	op: ContainmentOp,
	left: &BoundExpr,
	right: &BoundExpr,
	catalog: &dyn BinderCatalog,
) -> Result<Resolution, PlanError> {
	let symbol = op.symbol();
	let (l, r) = (Operand::of(left, catalog), Operand::of(right, catalog));
	let lowered =
		|l: Operand, r: Operand| containment_of((l, is_computed(left)), (r, is_computed(right)));
	let refuse_missing =
		|l: &str, r: &str| PlanError::UndefinedOperator(format!("{l} {symbol} {r}"));
	let refuse_ambiguous =
		|l: &str, r: &str| PlanError::AmbiguousOperator(format!("{l} {symbol} {r}"));
	let mut read_as = [None, None];
	match (l, r) {
		(Operand::Opaque, _) | (_, Operand::Opaque) => {}
		(Operand::Unknown, Operand::Unknown) => return Err(refuse_ambiguous("unknown", "unknown")),
		(Operand::Typed(typed), Operand::Unknown) | (Operand::Unknown, Operand::Typed(typed)) => {
			let typed_on_left = matches!(r, Operand::Unknown);
			let Some(name) = typed.name() else {
				return Ok(Resolution {
					containment: lowered(l, r),
					read_as,
				});
			};
			let (left_name, right_name) = if typed_on_left {
				(name.as_str(), "unknown")
			} else {
				("unknown", name.as_str())
			};
			match choose_for_unknown(op, typed, typed_on_left) {
				Chosen::One(read) => {
					read_as[usize::from(typed_on_left)] = match read {
						ReadAs::Peer => type_of_class(typed),
						ReadAs::Side(side) => type_of_side(side),
					};
				}
				Chosen::None => return Err(refuse_missing(left_name, right_name)),
				Chosen::Several => return Err(refuse_ambiguous(left_name, right_name)),
			}
		}
		(Operand::Typed(left), Operand::Typed(right)) => {
			if !op.overloads().iter().any(|&overload| overload_takes(overload, left, right))
				&& let (Some(left), Some(right)) = (left.name(), right.name())
			{
				return Err(refuse_missing(&left, &right));
			}
		}
	}
	Ok(Resolution {
		containment: lowered(l, r),
		read_as,
	})
}

/// The catalog type of a class, where it has one: an array of a stated element type is an array of
/// it, and `jsonb` is `json`, the one type of the catalog.
fn type_of_class(class: Class) -> Option<SqlType> {
	let ty = sql_type_of(class);
	(ty != SqlType::Unknown).then_some(ty)
}

/// The type of the geometric operand an overload takes on one side, for the sides that are one
/// type only.
fn type_of_side(side: Side) -> Option<SqlType> {
	match side {
		Side::Point => Some(SqlType::Point),
		Side::Lseg => Some(SqlType::Lseg),
		Side::Path => Some(SqlType::Path),
		Side::GeoBox => Some(SqlType::PgBox),
		Side::Circle => Some(SqlType::Circle),
		Side::Polygon => Some(SqlType::Polygon),
		Side::Line => Some(SqlType::Line),
		Side::Array | Side::Jsonb | Side::Range | Side::Multirange | Side::Element | Side::Inet => {
			None
		}
	}
}

/// Whether the type of `expr` is the one its value has (a literal, a result of an operator or a
/// function) and not the one the statement declares for it (a column, a cast, a parameter).
fn is_computed(expr: &BoundExpr) -> bool {
	match expr {
		BoundExpr::Literal(_)
		| BoundExpr::Binary {
			..
		}
		| BoundExpr::Unary {
			..
		}
		| BoundExpr::FunctionCall {
			..
		}
		| BoundExpr::IsNull {
			..
		}
		| BoundExpr::Between {
			..
		}
		| BoundExpr::InList {
			..
		}
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		} => true,
		BoundExpr::ScalarSubquery(query) => {
			matches!(query.targets.as_slice(), [target] if is_computed(&target.expr))
		}
		BoundExpr::Column(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
			..
		}
		| BoundExpr::Cast {
			..
		}
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::Case {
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

/// What an accepted pair is lowered as, given whether each operand's type is computed from its
/// value. A computed type refuses what has no operator for it, but does not make the pair the
/// operator of its own type: that is for an operand the statement declares, so that a statement
/// lowered without the types of its columns reads a column beside a literal as an array.
fn containment_of(left: (Operand, bool), right: (Operand, bool)) -> Containment {
	let typed_otherwise = |(operand, computed): (Operand, bool)| match operand {
		Operand::Typed(class) => class.is_not_an_array() && !computed,
		Operand::Unknown | Operand::Opaque => false,
	};
	if typed_otherwise(left) || typed_otherwise(right) {
		Containment::Typed
	} else {
		Containment::Array
	}
}

impl Operand {
	/// The type of `expr` where the statement says it, or `Opaque` where it does not.
	fn of(expr: &BoundExpr, catalog: &dyn BinderCatalog) -> Self {
		match expr {
			BoundExpr::Literal(BoundLiteral::Null | BoundLiteral::String(_)) => Self::Unknown,
			BoundExpr::Literal(BoundLiteral::Integer(value)) => {
				Self::Typed(Class::Plain(if i32::try_from(*value).is_ok() {
					SqlType::Int4
				} else {
					SqlType::Int8
				}))
			}
			BoundExpr::Literal(
				BoundLiteral::Unsigned(_) | BoundLiteral::Float(_) | BoundLiteral::Numeric(_),
			) => Self::Typed(Class::Plain(SqlType::Numeric)),
			BoundExpr::Literal(BoundLiteral::Boolean(_)) => {
				Self::Typed(Class::Plain(SqlType::Bool))
			}
			BoundExpr::Param {
				index,
				..
			} => Self::of_parameter(*index, catalog),
			BoundExpr::Column(col) => Self::of_column(col),
			BoundExpr::Cast {
				target_type,
				..
			} => class_of_name(target_type),
			BoundExpr::Collate {
				expr,
				..
			} => Self::of(expr, catalog),
			BoundExpr::ScalarSubquery(query) => match query.targets.as_slice() {
				[target] if !target.is_wildcard => match Self::of(&target.expr, catalog) {
					Self::Unknown => Self::Opaque,
					typed @ (Self::Typed(_) | Self::Opaque) => typed,
				},
				_ => Self::Opaque,
			},
			BoundExpr::Binary {
				left,
				op,
				right,
			} => Self::of_binary(*op, left, right, catalog),
			BoundExpr::Unary {
				op,
				expr,
			} => match op {
				BoundUnaryOp::Not => Self::Typed(Class::Plain(SqlType::Bool)),
				BoundUnaryOp::Positive | BoundUnaryOp::Negate => match Self::of(expr, catalog) {
					numeric @ Self::Typed(Class::Plain(ty) | Class::Inexact(ty))
						if is_number(ty) =>
					{
						numeric
					}
					Self::Unknown | Self::Typed(_) | Self::Opaque => Self::Opaque,
				},
			},
			BoundExpr::IsNull {
				..
			}
			| BoundExpr::Between {
				..
			}
			| BoundExpr::InList {
				..
			}
			| BoundExpr::Exists(_)
			| BoundExpr::InSubquery {
				..
			} => Self::Typed(Class::Plain(SqlType::Bool)),
			BoundExpr::FunctionCall {
				name,
				args,
				..
			} if name == crate::functions::ARRAY_CONSTRUCTOR => {
				let elem =
					SqlType::common(args.iter().filter_map(|arg| match Self::of(arg, catalog) {
						Self::Unknown => None,
						Self::Typed(class) => Some(sql_type_of(class)),
						Self::Opaque => Some(SqlType::Unknown),
					}));
				if elem == SqlType::Unknown {
					Self::Typed(Class::Array(None))
				} else {
					Self::Typed(Class::Array(Some(elem))).inexact()
				}
			}
			BoundExpr::FunctionCall {
				name,
				args,
				..
			} => {
				// An argument of unknown type (`NULL`, a string literal, an open parameter) takes
				// no part in the type its alternatives share.
				let args: Vec<SqlType> = args
					.iter()
					.filter_map(|arg| match Self::of(arg, catalog) {
						Self::Unknown => None,
						Self::Typed(class) => Some(sql_type_of(class)),
						Self::Opaque => Some(SqlType::Unknown),
					})
					.collect();
				let ty = FunctionRegistry::infer_return_type(name, SqlDialect::Postgres, &args);
				if ty == SqlType::Unknown {
					Self::Opaque
				} else {
					class_of_sql_type(ty, true).inexact()
				}
			}
			BoundExpr::ArraySubquery(_) => Self::Typed(Class::Array(None)),
			BoundExpr::Access {
				..
			}
			| BoundExpr::Case {
				..
			}
			| BoundExpr::WindowFunction {
				..
			}
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => Self::Opaque,
		}
	}

	/// The type of a column: as it is declared in SQL where it is, so that `json` is not `jsonb`
	/// and an array has its element type, and otherwise as its catalog type says.
	/// The type of the parameter `$number`: the one the client declared, `unknown` when it left the
	/// type open, and `Opaque` when the catalog says nothing of the parameters.
	fn of_parameter(number: usize, catalog: &dyn BinderCatalog) -> Self {
		match catalog.parameter_type(number) {
			None => Self::Opaque,
			Some(ParameterType::Unspecified) => Self::Unknown,
			Some(ParameterType::Declared(oid)) => class_of_oid(oid),
		}
	}

	fn of_column(col: &crate::ir::BoundColumnRef) -> Self {
		if let Some(declared) = col.declared_sql.as_deref()
			&& declared.dialect() == SqlTypeDialect::PostgreSql
		{
			let base = declared.base();
			let scalar = SqlType::from_name(base);
			if declared.array_dimensions().is_empty() {
				return class_of_sql_type(scalar, !base.eq_ignore_ascii_case("json"));
			}
			return Self::Typed(Class::Array((scalar != SqlType::Unknown).then_some(scalar)));
		}
		if matches!(col.declared_type, SqlType::Array(_)) {
			Self::Typed(Class::Array(None))
		} else {
			class_of_sql_type(col.declared_type, true).inexact()
		}
	}

	/// The same type as the engine's, not as the statement states it; see [`Class::Inexact`].
	fn inexact(self) -> Self {
		match self {
			Self::Typed(Class::Plain(ty)) => Self::Typed(Class::Inexact(ty)),
			Self::Unknown | Self::Opaque | Self::Typed(_) => self,
		}
	}

	/// The type of the result of a binary operator whose operands are typed.
	fn of_binary(
		op: BoundBinaryOp,
		left: &BoundExpr,
		right: &BoundExpr,
		catalog: &dyn BinderCatalog,
	) -> Self {
		let boolean = Self::Typed(Class::Plain(SqlType::Bool));
		match op {
			BoundBinaryOp::Equal
			| BoundBinaryOp::NotEqual
			| BoundBinaryOp::LessThan
			| BoundBinaryOp::LessThanEqual
			| BoundBinaryOp::GreaterThan
			| BoundBinaryOp::GreaterThanEqual
			| BoundBinaryOp::And
			| BoundBinaryOp::Or
			| BoundBinaryOp::NullSafeEqual
			| BoundBinaryOp::DistinctFrom
			| BoundBinaryOp::Like
			| BoundBinaryOp::ILike
			| BoundBinaryOp::Regexp
			| BoundBinaryOp::RegexpCi
			| BoundBinaryOp::JsonContains
			| BoundBinaryOp::JsonKeyExists
			| BoundBinaryOp::JsonAnyKeyExists
			| BoundBinaryOp::JsonAllKeysExist
			| BoundBinaryOp::ArrayContains
			| BoundBinaryOp::ArrayContainedBy
			| BoundBinaryOp::ArrayOverlaps => boolean,
			BoundBinaryOp::Add
			| BoundBinaryOp::Subtract
			| BoundBinaryOp::Multiply
			| BoundBinaryOp::Divide
			| BoundBinaryOp::Remainder => {
				let (left, right) = (Self::of(left, catalog), Self::of(right, catalog));
				// A number, with whether the statement states its type.
				let number = |operand: Self| match operand {
					Self::Typed(Class::Plain(ty)) if is_number(ty) => Some((ty, true)),
					Self::Typed(Class::Inexact(ty)) if is_number(ty) => Some((ty, false)),
					Self::Unknown | Self::Opaque | Self::Typed(_) => None,
				};
				let typed = |ty, exact: bool| {
					Self::Typed(if exact {
						Class::Plain(ty)
					} else {
						Class::Inexact(ty)
					})
				};
				match (number(left), number(right)) {
					(Some((l, l_exact)), Some((r, r_exact))) => arithmetic_result(l, r)
						.map_or(Self::Opaque, |ty| typed(ty, l_exact && r_exact)),
					// An operand of unknown type is read as the number it is beside.
					(Some((ty, exact)), None) if right == Self::Unknown => typed(ty, exact),
					(None, Some((ty, exact))) if left == Self::Unknown => typed(ty, exact),
					(Some(_), None) | (None, Some(_)) | (None, None) => Self::Opaque,
				}
			}
			BoundBinaryOp::Concat => match (Self::of(left, catalog), Self::of(right, catalog)) {
				(
					Self::Typed(Class::Plain(_) | Class::Inexact(_)) | Self::Unknown,
					Self::Typed(Class::Plain(_) | Class::Inexact(_)) | Self::Unknown,
				) => Self::Typed(Class::Plain(SqlType::Text)),
				(Self::Typed(_) | Self::Unknown | Self::Opaque, _) => Self::Opaque,
			},
			BoundBinaryOp::Power
			| BoundBinaryOp::IntDiv
			| BoundBinaryOp::JsonExtract
			| BoundBinaryOp::JsonExtractText
			| BoundBinaryOp::JsonPathExtract
			| BoundBinaryOp::JsonPathExtractText
			| BoundBinaryOp::VectorDistance(_) => Self::Opaque,
		}
	}
}

/// Whether `ty` is a number that arithmetic has a result type for.
fn is_number(ty: SqlType) -> bool {
	matches!(
		ty,
		SqlType::Int2
			| SqlType::Int4
			| SqlType::Int8
			| SqlType::Numeric
			| SqlType::Float4
			| SqlType::Float8
	)
}

/// The type PostgreSQL gives `l + r` and the other arithmetic operators of two numbers: the wider
/// of two integers, `numeric` when one is, `double precision` when one is, and `real` for two
/// `real`. A pair that is not two numbers has no result type here.
fn arithmetic_result(l: SqlType, r: SqlType) -> Option<SqlType> {
	if !is_number(l) || !is_number(r) {
		return None;
	}
	let integer_rank = |ty: SqlType| match ty {
		SqlType::Int2 => Some(1),
		SqlType::Int4 => Some(2),
		SqlType::Int8 => Some(3),
		SqlType::Unknown
		| SqlType::Bool
		| SqlType::Float4
		| SqlType::Float8
		| SqlType::Numeric
		| SqlType::UInt8
		| SqlType::Text
		| SqlType::Bytea
		| SqlType::Date
		| SqlType::Time
		| SqlType::Timestamp
		| SqlType::TimestampTz
		| SqlType::Interval
		| SqlType::Json
		| SqlType::Array(_)
		| SqlType::Uuid
		| SqlType::Char
		| SqlType::Name
		| SqlType::Varchar
		| SqlType::Bpchar
		| SqlType::Timetz
		| SqlType::Inet
		| SqlType::Cidr
		| SqlType::MacAddr
		| SqlType::Oid
		| SqlType::Regclass
		| SqlType::Record
		| SqlType::Int2Vector
		| SqlType::OidVector
		| SqlType::Vector
		| SqlType::Money
		| SqlType::PgLsn
		| SqlType::MacAddr8
		| SqlType::Bit
		| SqlType::Varbit
		| SqlType::Point
		| SqlType::Lseg
		| SqlType::Path
		| SqlType::PgBox
		| SqlType::Polygon
		| SqlType::Line
		| SqlType::Circle
		| SqlType::Range(_)
		| SqlType::Multirange(_)
		| SqlType::Year
		| SqlType::MySqlBit(_)
		| SqlType::Geometry(_) => None,
	};
	match (l, r) {
		(SqlType::Float8, _) | (_, SqlType::Float8) => Some(SqlType::Float8),
		(SqlType::Float4, SqlType::Float4) => Some(SqlType::Float4),
		(SqlType::Float4, _) | (_, SqlType::Float4) => None,
		(SqlType::Numeric, _) | (_, SqlType::Numeric) => Some(SqlType::Numeric),
		_ => {
			let (l_rank, r_rank) = (integer_rank(l)?, integer_rank(r)?);
			Some(if l_rank >= r_rank {
				l
			} else {
				r
			})
		}
	}
}

/// The type of an operand cast to the type named `name`.
fn class_of_name(name: &str) -> Operand {
	// `json` and `jsonb` share one catalog type, but only `jsonb` has a containment operator.
	let base = name.strip_suffix("[]").unwrap_or(name);
	class_of_sql_type(SqlType::from_name(name), !base.eq_ignore_ascii_case("json"))
}

/// The type of a parameter the client declared with the OID `oid`.
fn class_of_oid(oid: i32) -> Operand {
	if oid == JSONB_OID {
		return Operand::Typed(Class::Jsonb);
	}
	if let Some(ty) = SqlType::from_pg_oid(oid) {
		return class_of_sql_type(ty, false);
	}
	ARRAY_ELEMENTS
		.iter()
		.find_map(|&element| {
			SqlType::array_of(element)
				.filter(|array| array.to_pg_oid() == oid)
				.map(|_| Operand::Typed(Class::Array(Some(element))))
		})
		.unwrap_or(Operand::Opaque)
}

/// The OID of `jsonb`.
const JSONB_OID: i32 = 3802;

/// The element types whose arrays a client can declare a parameter as.
const ARRAY_ELEMENTS: &[SqlType] = &[
	SqlType::Bool,
	SqlType::Bytea,
	SqlType::Int2,
	SqlType::Int4,
	SqlType::Int8,
	SqlType::Float4,
	SqlType::Float8,
	SqlType::Numeric,
	SqlType::Text,
	SqlType::Varchar,
	SqlType::Bpchar,
	SqlType::Date,
	SqlType::Time,
	SqlType::Timestamp,
	SqlType::TimestampTz,
	SqlType::Interval,
	SqlType::Json,
	SqlType::Uuid,
	SqlType::Inet,
	SqlType::Cidr,
	SqlType::Oid,
];

/// The catalog type of a class, for the argument of a function whose return type depends on it.
fn sql_type_of(class: Class) -> SqlType {
	match class {
		Class::Array(element) => element.and_then(SqlType::array_of).unwrap_or(SqlType::Unknown),
		Class::Jsonb => SqlType::Json,
		Class::Range(element) => SqlType::Range(element),
		Class::Multirange(element) => SqlType::Multirange(element),
		Class::Plain(ty) | Class::Inexact(ty) => ty,
	}
}

/// The class of a catalog type. `jsonb` is whether a `Json` is `jsonb`, which the catalog type
/// does not tell from `json`.
fn class_of_sql_type(ty: SqlType, jsonb: bool) -> Operand {
	match ty {
		SqlType::Unknown
		| SqlType::Record
		| SqlType::Int2Vector
		| SqlType::OidVector
		| SqlType::Vector
		| SqlType::Geometry(_) => Operand::Opaque,
		SqlType::Array(element) => {
			let mut scalar = *element;
			while let SqlType::Array(inner) = scalar {
				scalar = *inner;
			}
			Operand::Typed(Class::Array((scalar != SqlType::Unknown).then_some(scalar)))
		}
		SqlType::Json if jsonb => Operand::Typed(Class::Jsonb),
		SqlType::Range(element) => Operand::Typed(Class::Range(element)),
		SqlType::Multirange(element) => Operand::Typed(Class::Multirange(element)),
		SqlType::Bool
		| SqlType::Int2
		| SqlType::Int4
		| SqlType::Int8
		| SqlType::Float4
		| SqlType::Float8
		| SqlType::Numeric
		| SqlType::UInt8
		| SqlType::Text
		| SqlType::Bytea
		| SqlType::Date
		| SqlType::Time
		| SqlType::Timestamp
		| SqlType::TimestampTz
		| SqlType::Interval
		| SqlType::Json
		| SqlType::Uuid
		| SqlType::Char
		| SqlType::Name
		| SqlType::Varchar
		| SqlType::Bpchar
		| SqlType::Timetz
		| SqlType::Inet
		| SqlType::Cidr
		| SqlType::MacAddr
		| SqlType::Oid
		| SqlType::Regclass
		| SqlType::Money
		| SqlType::PgLsn
		| SqlType::MacAddr8
		| SqlType::Bit
		| SqlType::Varbit
		| SqlType::Point
		| SqlType::Lseg
		| SqlType::Path
		| SqlType::PgBox
		| SqlType::Polygon
		| SqlType::Line
		| SqlType::Circle
		| SqlType::Year
		| SqlType::MySqlBit(_) => Operand::Typed(Class::Plain(ty)),
	}
}
