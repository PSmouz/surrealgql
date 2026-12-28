//! Result descriptors, static typing, and parameter description for SQL statements.

use std::collections::HashMap;

mod column_types;
mod common_type;
#[cfg(test)]
mod enum_array_tests;
#[cfg(test)]
mod enum_cast_operands_tests;
#[cfg(test)]
mod enum_clause_order_tests;
#[cfg(test)]
mod enum_operator_pairing_tests;
mod frame_offset_parameters;
#[cfg(test)]
mod frame_offset_types_tests;
#[cfg(test)]
mod from_clause_order_tests;
mod operator_parameters;
#[cfg(test)]
mod operator_parameters_tests;
pub mod pgsql;
mod set_operand_parameters;
#[cfg(test)]
mod user_types_tests;
#[cfg(test)]
mod window_frame_order_tests;
#[cfg(test)]
mod window_frame_parameters_tests;
#[cfg(test)]
mod with_query_order_tests;
mod with_query_parameters;
#[cfg(test)]
mod wrapped_enum_operands_tests;
#[cfg(test)]
mod write_enum_parameters_tests;

use surrealdb_expr::expr::statements::define::SqlTypeDialect;
use surrealdb_expr::expr::statements::define::declared_type::DeclaredSqlType;
use surrealdb_expr::expr::statements::define::sql_types::range::shape as range_shape;

use self::column_types::integer_constant_type;
use self::common_type::is_null_literal;
use crate::catalog::BinderCatalog;
use crate::dialect::{DialectPolicy, SqlDialect};
use crate::functions::FunctionRegistry;
use crate::ir::{
	BoundBinaryOp, BoundExpr, BoundJoinCondition, BoundLiteral, BoundSelect, BoundTableSource,
	BoundTarget, BoundUnaryOp,
};
use crate::output_keys::output_keys;

mod subquery_parameters;

/// Abstract strongly-typed SQL data type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SqlType {
	#[default]
	Unknown,
	Bool,
	Int2,
	Int4,
	Int8,
	Float4,
	Float8,
	Numeric,
	/// An unsigned 64-bit integer (`u64`, MySQL `BIGINT UNSIGNED`). PostgreSQL has no unsigned
	/// integer, so a client of that wire reads it as `numeric`; a MySQL client reads it as
	/// `BIGINT` with the `UNSIGNED` flag.
	UInt8,
	Text,
	Bytea,
	Date,
	Time,
	Timestamp,
	TimestampTz,
	Interval,
	Json,
	/// A one-dimensional array of the element type.
	Array(&'static SqlType),
	Uuid,
	Char,
	Name,
	Varchar,
	Bpchar,
	Timetz,
	Inet,
	Cidr,
	MacAddr,
	Oid,
	Regclass,
	Record,
	/// `int2vector`: the values of an array of `int2`, numbered from zero.
	Int2Vector,
	/// `oidvector`: the values of an array of `oid`, numbered from zero.
	OidVector,
	/// A `vector(n)` of the pgvector extension: a fixed-length array of floats with its own wire
	/// type and text form (`[1,2,3]`).
	Vector,
	/// PostgreSQL `money`: a decimal of two fractional digits, printed with a currency symbol.
	Money,
	/// PostgreSQL `pg_lsn`: a `u64` printed as two hexadecimal halves.
	PgLsn,
	/// PostgreSQL `macaddr8`, held as its canonical text.
	MacAddr8,
	/// PostgreSQL `bit(n)`, held as a string of `0` and `1`.
	Bit,
	/// PostgreSQL `bit varying(n)`, held as a string of `0` and `1`.
	Varbit,
	/// PostgreSQL `point`, held as a point geometry.
	Point,
	/// PostgreSQL `lseg`, held as a line of two points.
	Lseg,
	/// PostgreSQL `path`, held as a line (open) or a polygon (closed).
	Path,
	/// PostgreSQL `box`, held as the polygon ring of the box.
	PgBox,
	/// PostgreSQL `polygon`, held as a polygon.
	Polygon,
	/// PostgreSQL `line`, held as an object `{a, b, c}`.
	Line,
	/// PostgreSQL `circle`, held as an object `{x, y, r}`.
	Circle,
	/// A PostgreSQL range of the element kind, held as a range.
	Range(RangeElement),
	/// A PostgreSQL multirange of the element kind, held as an array of ranges.
	Multirange(RangeElement),
	/// MySQL `YEAR`, held as a `u16`. A client of the PostgreSQL wire reads it as `integer`.
	Year,
	/// MySQL `BIT(n)` of `n` bits, held as a `u64`. A client of the PostgreSQL wire reads it as
	/// `numeric`.
	MySqlBit(u8),
	/// A MySQL spatial column with its SRID, held as a geometry. A client of the PostgreSQL wire
	/// reads it as `json`.
	Geometry(u32),
}

pub use surrealdb_expr::expr::statements::define::sql_types::range::Element as RangeElement;

/// The `pg_type` OIDs of a range of the element kind, of its multirange, and of an array of each.
impl SqlType {
	/// The type of a bound of a range of `element`.
	pub fn of_range_element(element: RangeElement) -> SqlType {
		match element {
			RangeElement::Int4 => SqlType::Int4,
			RangeElement::Int8 => SqlType::Int8,
			RangeElement::Numeric => SqlType::Numeric,
			RangeElement::Timestamp => SqlType::Timestamp,
			RangeElement::Timestamptz => SqlType::TimestampTz,
			RangeElement::Date => SqlType::Date,
		}
	}
}

fn range_oids(element: RangeElement) -> (i32, i32, i32, i32) {
	match element {
		RangeElement::Int4 => (3904, 4451, 3905, 6150),
		RangeElement::Numeric => (3906, 4532, 3907, 6151),
		RangeElement::Timestamp => (3908, 4533, 3909, 6152),
		RangeElement::Timestamptz => (3910, 4534, 3911, 6153),
		RangeElement::Date => (3912, 4535, 3913, 6155),
		RangeElement::Int8 => (3926, 4536, 3927, 6157),
	}
}

/// Every range element kind.
const RANGE_ELEMENTS: [RangeElement; 6] = [
	RangeElement::Int4,
	RangeElement::Numeric,
	RangeElement::Timestamp,
	RangeElement::Timestamptz,
	RangeElement::Date,
	RangeElement::Int8,
];

/// The PostgreSQL name prefix of a range of the element kind: `int4` of `int4range`.
fn range_prefix(element: RangeElement) -> &'static str {
	match element {
		RangeElement::Int4 => "int4",
		RangeElement::Int8 => "int8",
		RangeElement::Numeric => "num",
		RangeElement::Timestamp => "ts",
		RangeElement::Timestamptz => "tstz",
		RangeElement::Date => "date",
	}
}

/// The wire OID of the `vector` type and of an array of it. PostgreSQL assigns an extension's type
/// an OID when it is created, and clients find it by name in `pg_type`, so any OID outside the
/// built-in range serves.
pub const VECTOR_OID: i32 = 16400;
/// The wire OID of an array of `vector`.
pub const VECTOR_ARRAY_OID: i32 = 16401;

/// The first OID a user-defined enum type takes: a type's OID is this plus its database-scoped id.
pub const ENUM_TYPE_OID_BASE: u32 = 1 << 21;
/// The distance from the OID of an enum type to the OID of an array of it, which keeps the array
/// types clear of the enum types and stable as enums are added. The engine draws no enum id at or
/// past it (`EnumId::LIMIT` in the catalog), so the two ranges never meet.
pub const ENUM_ARRAY_OID_OFFSET: u32 = 1 << 20;

/// The `pg_type` OID of the enum with database-scoped id `id`.
pub fn enum_type_oid(id: u32) -> u32 {
	ENUM_TYPE_OID_BASE + id
}

/// The `pg_type` OID of an array of the enum with database-scoped id `id`.
pub fn enum_array_type_oid(id: u32) -> u32 {
	ENUM_TYPE_OID_BASE + ENUM_ARRAY_OID_OFFSET + id
}

/// The first `pg_enum` OID, above every type OID.
pub const ENUM_LABEL_OID_BASE: u32 = 3_000_000_000;
/// The label identities of one enum are below this (`ENUM_LABEL_IDENT_LIMIT` in the catalog), so
/// each enum's labels take a block of this many OIDs.
pub const ENUM_LABEL_OID_STRIDE: u32 = 1 << 10;

/// The `pg_enum` OID of the label of enum `id` with identity `ident`: the enum's block of
/// [`ENUM_LABEL_OID_STRIDE`] OIDs, at the label's identity. Enum ids are below
/// [`ENUM_ARRAY_OID_OFFSET`] and identities below the stride, so every label of every enum takes a
/// distinct OID, below the 32-bit limit. It is stable through a rename of the label and a
/// re-spacing of the enum's sort keys, which leave its identity alone.
pub fn enum_label_oid(id: u32, ident: u32) -> u32 {
	ENUM_LABEL_OID_BASE + id * ENUM_LABEL_OID_STRIDE + ident
}

/// The first `pg_type` OID a user-defined domain takes. Its range ends at
/// [`COMPOSITE_TYPE_OID_BASE`], and no domain is an array, so a domain has no array OID.
pub const DOMAIN_TYPE_OID_BASE: u32 = 1 << 30;
/// The first `pg_type` OID a user-defined composite type takes.
pub const COMPOSITE_TYPE_OID_BASE: u32 = 5 << 28;
/// The first `pg_class` OID of the relation that a composite type names through `typrelid`. It is
/// distinct from every type OID, as PostgreSQL's composite relations are.
pub const COMPOSITE_RELATION_OID_BASE: u32 = 7 << 28;
/// The bound of the id space of user-defined domains and composite types. An id at or above it
/// would carry an OID into the next range, so the catalog never allocates one.
pub const USER_TYPE_ID_LIMIT: u32 = 1 << 28;

/// The `pg_type` OID of the domain with database-scoped id `id`.
pub fn domain_type_oid(id: u32) -> u32 {
	DOMAIN_TYPE_OID_BASE + id
}

/// The `pg_type` OID of the composite type with database-scoped id `id`.
pub fn composite_type_oid(id: u32) -> u32 {
	COMPOSITE_TYPE_OID_BASE + id
}

/// The `pg_class` OID of the relation of the composite type with database-scoped id `id`.
pub fn composite_relation_oid(id: u32) -> u32 {
	COMPOSITE_RELATION_OID_BASE + id
}

impl SqlType {
	/// Whether the type is a date, a time of day, a timestamp or an interval.
	pub fn is_temporal(self) -> bool {
		matches!(
			self,
			Self::Date
				| Self::Time | Self::Timetz
				| Self::Timestamp
				| Self::TimestampTz
				| Self::Interval
		)
	}

	/// The type of `left op right` where either operand is a date, time, timestamp or interval,
	/// by PostgreSQL's operator table, or `None` where neither is. An operand of unknown or text
	/// type beside a date, time or timestamp is an interval, which is what a quoted literal
	/// resolves to there.
	pub(crate) fn temporal_arithmetic(left: Self, op: BoundBinaryOp, right: Self) -> Option<Self> {
		let is_number = |ty: Self| {
			matches!(
				ty,
				Self::Int2 | Self::Int4 | Self::Int8 | Self::Numeric | Self::Float4 | Self::Float8
			)
		};
		let untyped = |ty: Self| matches!(ty, Self::Unknown | Self::Text);
		let as_time = |ty: Self| {
			if ty == Self::Timetz {
				Self::Time
			} else {
				ty
			}
		};
		if !left.is_temporal() && !right.is_temporal() {
			return None;
		}
		let (mut l, mut r) = (as_time(left), as_time(right));
		if matches!(op, BoundBinaryOp::Add | BoundBinaryOp::Subtract) {
			if untyped(l) && r.is_temporal() {
				l = Self::Interval;
			}
			if untyped(r) && l.is_temporal() {
				r = Self::Interval;
			}
		}
		let instant = |ty: Self| matches!(ty, Self::Date | Self::Timestamp | Self::TimestampTz);
		if op == BoundBinaryOp::Add {
			Some(match (l, r) {
				(Self::Date, n) | (n, Self::Date) if is_number(n) => Self::Date,
				(Self::Date, Self::Time) | (Self::Time, Self::Date) => Self::Timestamp,
				(Self::Date, Self::Interval) | (Self::Interval, Self::Date) => Self::Timestamp,
				(Self::Time, Self::Interval) | (Self::Interval, Self::Time) => Self::Time,
				(Self::Timestamp, Self::Interval) | (Self::Interval, Self::Timestamp) => {
					Self::Timestamp
				}
				(Self::TimestampTz, Self::Interval) | (Self::Interval, Self::TimestampTz) => {
					Self::TimestampTz
				}
				(Self::Interval, Self::Interval) => Self::Interval,
				_ => return None,
			})
		} else if op == BoundBinaryOp::Subtract {
			Some(match (l, r) {
				(Self::Date, n) if is_number(n) => Self::Date,
				(Self::Date, Self::Date) => Self::Int4,
				(Self::Date, Self::Interval) => Self::Timestamp,
				(Self::Time, Self::Interval) => Self::Time,
				(Self::Time, Self::Time) => Self::Interval,
				(Self::Timestamp, Self::Interval) => Self::Timestamp,
				(Self::TimestampTz, Self::Interval) => Self::TimestampTz,
				(Self::Interval, Self::Interval) => Self::Interval,
				(a, b) if instant(a) && instant(b) => Self::Interval,
				_ => return None,
			})
		} else if op == BoundBinaryOp::Multiply {
			match (l, r) {
				(Self::Interval, n) | (n, Self::Interval) if is_number(n) => Some(Self::Interval),
				_ => None,
			}
		} else if op == BoundBinaryOp::Divide {
			match (l, r) {
				(Self::Interval, n) if is_number(n) => Some(Self::Interval),
				_ => None,
			}
		} else {
			None
		}
	}

	/// A scalar PostgreSQL OID that this descriptor can represent exactly.
	pub fn from_pg_oid(oid: i32) -> Option<Self> {
		match oid {
			16 => Some(Self::Bool),
			17 => Some(Self::Bytea),
			18 => Some(Self::Char),
			19 => Some(Self::Name),
			20 => Some(Self::Int8),
			21 => Some(Self::Int2),
			23 => Some(Self::Int4),
			25 => Some(Self::Text),
			26 => Some(Self::Oid),
			114 => Some(Self::Json),
			650 => Some(Self::Cidr),
			700 => Some(Self::Float4),
			701 => Some(Self::Float8),
			829 => Some(Self::MacAddr),
			869 => Some(Self::Inet),
			1042 => Some(Self::Bpchar),
			1043 => Some(Self::Varchar),
			1082 => Some(Self::Date),
			1083 => Some(Self::Time),
			1114 => Some(Self::Timestamp),
			1184 => Some(Self::TimestampTz),
			1186 => Some(Self::Interval),
			1266 => Some(Self::Timetz),
			1700 => Some(Self::Numeric),
			2205 => Some(Self::Regclass),
			2249 => Some(Self::Record),
			22 => Some(Self::Int2Vector),
			30 => Some(Self::OidVector),
			2950 => Some(Self::Uuid),
			VECTOR_OID => Some(Self::Vector),
			790 => Some(Self::Money),
			3220 => Some(Self::PgLsn),
			774 => Some(Self::MacAddr8),
			1560 => Some(Self::Bit),
			1562 => Some(Self::Varbit),
			600 => Some(Self::Point),
			601 => Some(Self::Lseg),
			602 => Some(Self::Path),
			603 => Some(Self::PgBox),
			604 => Some(Self::Polygon),
			628 => Some(Self::Line),
			718 => Some(Self::Circle),
			_ => RANGE_ELEMENTS.into_iter().find_map(|element| {
				let (range, multirange, _, _) = range_oids(element);
				if oid == range {
					Some(Self::Range(element))
				} else if oid == multirange {
					Some(Self::Multirange(element))
				} else {
					None
				}
			}),
		}
	}

	/// PostgreSQL wire type OID.
	pub fn to_pg_oid(&self) -> i32 {
		match self {
			Self::Unknown => 0, // 0 = unspecified
			Self::Bool => 16,
			Self::Bytea => 17,
			Self::Char => 18,
			Self::Name => 19,
			Self::Int8 => 20,
			Self::Int2 => 21,
			Self::Int4 => 23,
			Self::Text => 25,
			Self::Oid => 26,
			Self::Json => 114,
			Self::Cidr => 650,
			Self::Float4 => 700,
			Self::Float8 => 701,
			Self::MacAddr => 829,
			Self::Inet => 869,
			Self::Bpchar => 1042,
			Self::Varchar => 1043,
			Self::Date => 1082,
			Self::Time => 1083,
			Self::Timestamp => 1114,
			Self::TimestampTz => 1184,
			Self::Interval => 1186,
			Self::Timetz => 1266,
			Self::Numeric | Self::UInt8 => 1700,
			Self::Regclass => 2205,
			Self::Record => 2249,
			Self::Int2Vector => 22,
			Self::OidVector => 30,
			Self::Vector => VECTOR_OID,
			Self::Array(elem) => elem.pg_array_oid(),
			Self::Uuid => 2950,
			Self::Money => 790,
			Self::PgLsn => 3220,
			Self::MacAddr8 => 774,
			Self::Bit => 1560,
			Self::Varbit => 1562,
			Self::Point => 600,
			Self::Lseg => 601,
			Self::Path => 602,
			Self::PgBox => 603,
			Self::Polygon => 604,
			Self::Line => 628,
			Self::Circle => 718,
			Self::Range(element) => range_oids(*element).0,
			Self::Multirange(element) => range_oids(*element).1,
			Self::Year => 23,
			Self::MySqlBit(_) => 1700,
			Self::Geometry(_) => 114,
		}
	}

	/// PostgreSQL wire OID of a one-dimensional array of this type, or `anyarray` when
	/// PostgreSQL has no array type for it.
	fn pg_array_oid(self) -> i32 {
		match self {
			Self::Bool => 1000,
			Self::Bytea => 1001,
			Self::Char => 1002,
			Self::Name => 1003,
			Self::Int2 => 1005,
			Self::Int4 => 1007,
			Self::Text => 1009,
			Self::Bpchar => 1014,
			Self::Varchar => 1015,
			Self::Int8 => 1016,
			Self::Float4 => 1021,
			Self::Float8 => 1022,
			Self::Oid => 1028,
			Self::MacAddr => 1040,
			Self::Inet => 1041,
			Self::Cidr => 651,
			Self::Timestamp => 1115,
			Self::Date => 1182,
			Self::Time => 1183,
			Self::TimestampTz => 1185,
			Self::Interval => 1187,
			Self::Numeric | Self::UInt8 => 1231,
			Self::Timetz => 1270,
			Self::Json => 199,
			Self::Uuid => 2951,
			Self::Regclass => 2210,
			Self::Record => 2287,
			Self::Int2Vector => 1006,
			Self::OidVector => 1013,
			Self::Vector => VECTOR_ARRAY_OID,
			Self::Money => 791,
			Self::PgLsn => 3221,
			Self::MacAddr8 => 775,
			Self::Bit => 1561,
			Self::Varbit => 1563,
			Self::Point => 1017,
			Self::Lseg => 1018,
			Self::Path => 1019,
			Self::PgBox => 1020,
			Self::Polygon => 1027,
			Self::Line => 629,
			Self::Circle => 719,
			Self::Range(element) => range_oids(element).2,
			Self::Multirange(element) => range_oids(element).3,
			Self::Year => 1007,
			Self::MySqlBit(_) => 1231,
			Self::Geometry(_) => 199,
			// PostgreSQL gives every dimension of an array the OID of its scalar's array type.
			Self::Array(inner) => inner.pg_array_oid(),
			Self::Unknown => 2277,
		}
	}

	/// A one-dimensional array of `elem`, or `None` when `elem` is unknown or a vector-like type
	/// with no array type. An array of a scalar is a two-dimensional array of that scalar, and
	/// deeper nesting is `None`.
	pub fn array_of(elem: Self) -> Option<Self> {
		let elem: &'static Self = match elem {
			Self::Array(inner) => return array_of_array(inner),
			Self::Bool => &Self::Bool,
			Self::Int2 => &Self::Int2,
			Self::Int4 => &Self::Int4,
			Self::Int8 => &Self::Int8,
			Self::Float4 => &Self::Float4,
			Self::Float8 => &Self::Float8,
			Self::Numeric => &Self::Numeric,
			Self::UInt8 => &Self::UInt8,
			Self::Text => &Self::Text,
			Self::Bytea => &Self::Bytea,
			Self::Date => &Self::Date,
			Self::Time => &Self::Time,
			Self::Timestamp => &Self::Timestamp,
			Self::TimestampTz => &Self::TimestampTz,
			Self::Interval => &Self::Interval,
			Self::Json => &Self::Json,
			Self::Uuid => &Self::Uuid,
			Self::Char => &Self::Char,
			Self::Name => &Self::Name,
			Self::Varchar => &Self::Varchar,
			Self::Bpchar => &Self::Bpchar,
			Self::Timetz => &Self::Timetz,
			Self::Inet => &Self::Inet,
			Self::Cidr => &Self::Cidr,
			Self::MacAddr => &Self::MacAddr,
			Self::Oid => &Self::Oid,
			Self::Regclass => &Self::Regclass,
			Self::Record => &Self::Record,
			Self::Vector => &Self::Vector,
			Self::Money => &Self::Money,
			Self::PgLsn => &Self::PgLsn,
			Self::MacAddr8 => &Self::MacAddr8,
			Self::Bit => &Self::Bit,
			Self::Varbit => &Self::Varbit,
			Self::Point => &Self::Point,
			Self::Lseg => &Self::Lseg,
			Self::Path => &Self::Path,
			Self::PgBox => &Self::PgBox,
			Self::Polygon => &Self::Polygon,
			Self::Line => &Self::Line,
			Self::Circle => &Self::Circle,
			Self::Range(element) => match element {
				RangeElement::Int4 => &Self::Range(RangeElement::Int4),
				RangeElement::Int8 => &Self::Range(RangeElement::Int8),
				RangeElement::Numeric => &Self::Range(RangeElement::Numeric),
				RangeElement::Timestamp => &Self::Range(RangeElement::Timestamp),
				RangeElement::Timestamptz => &Self::Range(RangeElement::Timestamptz),
				RangeElement::Date => &Self::Range(RangeElement::Date),
			},
			Self::Multirange(element) => match element {
				RangeElement::Int4 => &Self::Multirange(RangeElement::Int4),
				RangeElement::Int8 => &Self::Multirange(RangeElement::Int8),
				RangeElement::Numeric => &Self::Multirange(RangeElement::Numeric),
				RangeElement::Timestamp => &Self::Multirange(RangeElement::Timestamp),
				RangeElement::Timestamptz => &Self::Multirange(RangeElement::Timestamptz),
				RangeElement::Date => &Self::Multirange(RangeElement::Date),
			},
			Self::Year => &Self::Year,
			// MySQL has no array of a bit string or of a geometry.
			Self::Unknown
			| Self::Int2Vector
			| Self::OidVector
			| Self::MySqlBit(_)
			| Self::Geometry(_) => return None,
		};
		Some(Self::Array(elem))
	}

	/// PostgreSQL type length in bytes (-1 for variable length).
	pub fn pg_typlen(&self) -> i16 {
		match self {
			Self::Bool | Self::Char => 1,
			Self::Int2 => 2,
			Self::Int4 | Self::Float4 | Self::Date | Self::Oid | Self::Regclass => 4,
			Self::MacAddr => 6,
			Self::Int8 | Self::Float8 | Self::Timestamp | Self::TimestampTz | Self::Time => 8,
			Self::Timetz => 12,
			Self::Interval | Self::Uuid | Self::Point => 16,
			Self::Name => 64,
			Self::Money | Self::PgLsn | Self::MacAddr8 => 8,
			Self::Line | Self::Circle => 24,
			Self::Lseg | Self::PgBox => 32,
			Self::Year => 4,
			Self::Bit
			| Self::Varbit
			| Self::Path
			| Self::Polygon
			| Self::Range(_)
			| Self::Multirange(_)
			| Self::MySqlBit(_)
			| Self::Geometry(_)
			| Self::Unknown
			| Self::Numeric
			| Self::UInt8
			| Self::Text
			| Self::Varchar
			| Self::Bpchar
			| Self::Bytea
			| Self::Json
			| Self::Array(_)
			| Self::Inet
			| Self::Cidr
			| Self::Int2Vector
			| Self::OidVector
			| Self::Vector
			| Self::Record => -1,
		}
	}

	/// Whether a MySQL column of this type is announced with the `UNSIGNED` flag.
	pub fn mysql_unsigned(&self) -> bool {
		matches!(self, Self::UInt8 | Self::PgLsn | Self::MySqlBit(_) | Self::Year)
	}

	/// MySQL wire field type.
	pub fn to_mysql_type(&self) -> u8 {
		match self {
			Self::Unknown => 0xfd,                           // MYSQL_TYPE_VAR_STRING
			Self::Bool => 0x01,                              // MYSQL_TYPE_TINY
			Self::Int2 => 0x02,                              // MYSQL_TYPE_SHORT
			Self::Int4 | Self::Oid | Self::Regclass => 0x03, // MYSQL_TYPE_LONG
			Self::Int8 => 0x08,                              // MYSQL_TYPE_LONGLONG
			Self::Float4 => 0x04,                            // MYSQL_TYPE_FLOAT
			Self::Float8 => 0x05,                            // MYSQL_TYPE_DOUBLE
			Self::Numeric => 0xf6,                           // MYSQL_TYPE_NEWDECIMAL
			Self::UInt8 => 0x08,                             // MYSQL_TYPE_LONGLONG, UNSIGNED
			Self::Text
			| Self::Name
			| Self::Varchar
			| Self::Bpchar
			| Self::Char
			| Self::Inet
			| Self::Cidr
			| Self::MacAddr
			| Self::MacAddr8
			| Self::Bit
			| Self::Varbit
			| Self::Range(_)
			| Self::Multirange(_) => 0xfd, // MYSQL_TYPE_VAR_STRING
			Self::Bytea => 0xfc,                             // MYSQL_TYPE_BLOB
			Self::Date => 0x0a,                              // MYSQL_TYPE_DATE
			Self::Time | Self::Timetz | Self::Interval => 0x0b, // MYSQL_TYPE_TIME
			Self::Timestamp => 0x0c,                         // MYSQL_TYPE_DATETIME
			Self::TimestampTz => 0x07,                       // MYSQL_TYPE_TIMESTAMP
			Self::Uuid => 0xfd,                              // MYSQL_TYPE_VAR_STRING
			Self::Money => 0xf6,                             // MYSQL_TYPE_NEWDECIMAL
			Self::PgLsn => 0x08,                             // MYSQL_TYPE_LONGLONG, UNSIGNED
			Self::Year => 0x0d,                              // MYSQL_TYPE_YEAR
			Self::MySqlBit(_) => 0x10,                       // MYSQL_TYPE_BIT
			Self::Point
			| Self::Lseg
			| Self::Path
			| Self::PgBox
			| Self::Polygon
			| Self::Geometry(_) => 0xff, // MYSQL_TYPE_GEOMETRY
			Self::Json
			| Self::Line
			| Self::Circle
			| Self::Array(_)
			| Self::Vector
			| Self::Int2Vector
			| Self::OidVector
			| Self::Record => 0xf5, // MYSQL_TYPE_JSON
		}
	}

	/// The name `information_schema.columns.data_type` gives this type, which
	/// [`Self::from_name`] reads back as the same type, except [`Self::UInt8`], which has the name
	/// of `numeric` because PostgreSQL has no unsigned integer. An array is its element's name
	/// followed by `[]`, and an array of arrays is named as the one-dimensional array of its
	/// scalar, since PostgreSQL names every dimension alike. [`Self::Unknown`] has no name.
	pub fn name(&self) -> Option<String> {
		let name = match self {
			Self::Unknown => return None,
			Self::Array(elem) => {
				let scalar = if let Self::Array(inner) = **elem {
					*inner
				} else {
					**elem
				};
				return scalar.name().map(|name| format!("{name}[]"));
			}
			Self::Bool => "boolean",
			Self::Int2 => "smallint",
			Self::Int4 => "integer",
			Self::Int8 => "bigint",
			Self::Float4 => "real",
			Self::Float8 => "double precision",
			Self::Numeric | Self::UInt8 => "numeric",
			Self::Text => "text",
			Self::Bytea => "bytea",
			Self::Date => "date",
			Self::Time => "time without time zone",
			Self::Timestamp => "timestamp without time zone",
			Self::TimestampTz => "timestamp with time zone",
			Self::Interval => "interval",
			Self::Json => "jsonb",
			Self::Uuid => "uuid",
			Self::Char => "\"char\"",
			Self::Name => "name",
			Self::Varchar => "character varying",
			Self::Bpchar => "character",
			Self::Timetz => "time with time zone",
			Self::Inet => "inet",
			Self::Cidr => "cidr",
			Self::MacAddr => "macaddr",
			Self::Oid => "oid",
			Self::Regclass => "regclass",
			Self::Record => "record",
			Self::Int2Vector => "int2vector",
			Self::OidVector => "oidvector",
			Self::Vector => "vector",
			Self::Money => "money",
			Self::PgLsn => "pg_lsn",
			Self::MacAddr8 => "macaddr8",
			Self::Bit => "bit",
			Self::Varbit => "bit varying",
			Self::Point => "point",
			Self::Lseg => "lseg",
			Self::Path => "path",
			Self::PgBox => "box",
			Self::Polygon => "polygon",
			Self::Line => "line",
			Self::Circle => "circle",
			Self::Range(element) => return Some(format!("{}range", range_prefix(*element))),
			Self::Multirange(element) => {
				return Some(format!("{}multirange", range_prefix(*element)));
			}
			Self::Year => "integer",
			Self::MySqlBit(_) => "numeric",
			Self::Geometry(_) => "jsonb",
		};
		Some(name.to_owned())
	}

	/// PostgreSQL's internal type name (`pg_type.typname`, `information_schema.columns.udt_name`):
	/// `int8`, `bool`, `timestamptz`, and `_text` for an array of `text`. [`Self::Unknown`] has
	/// no name.
	pub fn udt_name(&self) -> Option<String> {
		let name = match self {
			Self::Unknown => return None,
			Self::Array(elem) => {
				let scalar = if let Self::Array(inner) = **elem {
					*inner
				} else {
					**elem
				};
				return scalar.udt_name().map(|name| format!("_{name}"));
			}
			Self::Bool => "bool",
			Self::Int2 => "int2",
			Self::Int4 => "int4",
			Self::Int8 => "int8",
			Self::Float4 => "float4",
			Self::Float8 => "float8",
			Self::Numeric | Self::UInt8 => "numeric",
			Self::Text => "text",
			Self::Bytea => "bytea",
			Self::Date => "date",
			Self::Time => "time",
			Self::Timestamp => "timestamp",
			Self::TimestampTz => "timestamptz",
			Self::Interval => "interval",
			Self::Json => "jsonb",
			Self::Uuid => "uuid",
			Self::Char => "char",
			Self::Name => "name",
			Self::Varchar => "varchar",
			Self::Bpchar => "bpchar",
			Self::Timetz => "timetz",
			Self::Inet => "inet",
			Self::Cidr => "cidr",
			Self::MacAddr => "macaddr",
			Self::Oid => "oid",
			Self::Regclass => "regclass",
			Self::Record => "record",
			Self::Int2Vector => "int2vector",
			Self::OidVector => "oidvector",
			Self::Vector => "vector",
			Self::Money => "money",
			Self::PgLsn => "pg_lsn",
			Self::MacAddr8 => "macaddr8",
			Self::Bit => "bit",
			Self::Varbit => "varbit",
			Self::Point => "point",
			Self::Lseg => "lseg",
			Self::Path => "path",
			Self::PgBox => "box",
			Self::Polygon => "polygon",
			Self::Line => "line",
			Self::Circle => "circle",
			Self::Range(element) => return Some(format!("{}range", range_prefix(*element))),
			Self::Multirange(element) => {
				return Some(format!("{}multirange", range_prefix(*element)));
			}
			Self::Year => "int4",
			Self::MySqlBit(_) => "numeric",
			Self::Geometry(_) => "jsonb",
		};
		Some(name.to_owned())
	}

	/// Parse SQL type from a string name (e.g. "int4", "varchar", "boolean", "text", etc.). A name
	/// followed by `[]` is an array of that type.
	pub fn from_name(name: &str) -> Self {
		let lower = name.to_ascii_lowercase();
		// `vector(3)` is a vector: its dimensions do not change how it travels.
		let lower = match lower.strip_prefix("vector(") {
			Some(_) => "vector".to_string(),
			None => lower,
		};
		if let Some(elem) = lower.strip_suffix("[]") {
			return Self::array_of(Self::from_name(elem)).unwrap_or(Self::Unknown);
		}
		// Length/precision qualifiers such as `numeric(40,10)`, `binary(1)`, `varbinary(16)` or
		// `varchar(255)` do not change how the type travels.
		let lower = match lower.split_once('(') {
			Some((base, _))
				if matches!(
					base.trim(),
					"numeric"
						| "decimal" | "dec"
						| "binary" | "varbinary"
						| "char" | "character"
						| "varchar" | "character varying"
						| "bpchar" | "bit" | "varbit"
						| "bit varying"
				) =>
			{
				base.trim().to_string()
			}
			Some(_) | None => lower,
		};
		// `interval day to second(3)` and `interval(2)` are intervals: the field qualifier and
		// the precision bound the value, not how it travels.
		let base = lower.split('(').next().unwrap_or_default().trim();
		if base == "interval" || base.strip_prefix("interval ").is_some_and(|f| !f.is_empty()) {
			return Self::Interval;
		}
		match lower.as_str() {
			"bool" | "boolean" => Self::Bool,
			"int2" | "smallint" => Self::Int2,
			"int4" | "int" | "integer" => Self::Int4,
			"int8" | "bigint" | "signed" | "signed integer" => Self::Int8,
			"unsigned" | "unsigned integer" => Self::UInt8,
			"float4" | "real" => Self::Float4,
			"float8" | "double" | "double precision" | "float" => Self::Float8,
			"numeric" | "decimal" => Self::Numeric,
			"text" | "string" => Self::Text,
			"name" => Self::Name,
			"varchar" | "character varying" => Self::Varchar,
			"bpchar" | "char" | "character" => Self::Bpchar,
			"\"char\"" => Self::Char,
			"bytea" | "blob" | "bytes" | "binary" | "varbinary" | "tinyblob" | "mediumblob"
			| "longblob" => Self::Bytea,
			"date" => Self::Date,
			"time" | "time without time zone" => Self::Time,
			"timetz" | "time with time zone" => Self::Timetz,
			"timestamp" | "timestamp without time zone" => Self::Timestamp,
			"timestamptz" | "timestamp with time zone" => Self::TimestampTz,
			"interval" => Self::Interval,
			"uuid" => Self::Uuid,
			"json" | "jsonb" => Self::Json,
			"array" => Self::Array(&Self::Text),
			"inet" => Self::Inet,
			"cidr" => Self::Cidr,
			"macaddr" => Self::MacAddr,
			"oid" => Self::Oid,
			"regclass" => Self::Regclass,
			"record" => Self::Record,
			"int2vector" => Self::Int2Vector,
			"oidvector" => Self::OidVector,
			"vector" => Self::Vector,
			"money" => Self::Money,
			"pg_lsn" => Self::PgLsn,
			"macaddr8" => Self::MacAddr8,
			"bit" => Self::Bit,
			"bit varying" | "varbit" => Self::Varbit,
			"point" => Self::Point,
			"lseg" => Self::Lseg,
			"path" => Self::Path,
			"box" => Self::PgBox,
			"polygon" => Self::Polygon,
			"line" => Self::Line,
			"circle" => Self::Circle,
			other => match range_shape(other) {
				Some((element, false)) => Self::Range(element),
				Some((element, true)) => Self::Multirange(element),
				None => Self::Unknown,
			},
		}
	}

	/// The wire type a declared SQL type names where the field's kind alone does not say it: the
	/// PostgreSQL network, bit-string, `money`, `pg_lsn`, geometric, and range types, and MySQL
	/// `YEAR`, `BIT(n)`, and the spatial types. An array of a PostgreSQL one is an array of it.
	/// `None` for every other declared type, whose wire type follows from the kind.
	pub fn of_declared(declared: &DeclaredSqlType) -> Option<Self> {
		let scalar = match declared.dialect() {
			SqlTypeDialect::PostgreSql => match declared.base() {
				"inet" => Self::Inet,
				"cidr" => Self::Cidr,
				"macaddr" => Self::MacAddr,
				"macaddr8" => Self::MacAddr8,
				"bit" => Self::Bit,
				"bit varying" | "varbit" => Self::Varbit,
				"money" => Self::Money,
				"pg_lsn" => Self::PgLsn,
				"point" => Self::Point,
				"lseg" => Self::Lseg,
				"path" => Self::Path,
				"box" => Self::PgBox,
				"polygon" => Self::Polygon,
				"line" => Self::Line,
				"circle" => Self::Circle,
				other => match range_shape(other)? {
					(element, false) => Self::Range(element),
					(element, true) => Self::Multirange(element),
				},
			},
			SqlTypeDialect::MySql => {
				if !declared.array_dimensions().is_empty() {
					return None;
				}
				let mut words = declared.base().split(' ');
				match words.next()? {
					"year" => Self::Year,
					"bit" => {
						let width = match declared.modifiers().first() {
							Some(width) => width.parse::<u8>().ok()?,
							None => 1,
						};
						Self::MySqlBit(width)
					}
					"geometry" | "point" | "linestring" | "polygon" | "multipoint"
					| "multilinestring" | "multipolygon" | "geometrycollection"
					| "geomcollection" => {
						let srid = match (words.next(), words.next()) {
							(Some("srid"), Some(srid)) => srid.parse::<u32>().ok()?,
							_ => 0,
						};
						Self::Geometry(srid)
					}
					_ => return None,
				}
			}
			SqlTypeDialect::DynamoDb => return None,
		};
		let mut ty = scalar;
		for _ in declared.array_dimensions() {
			ty = Self::array_of(ty)?;
		}
		Some(ty)
	}
}

/// Description of a single projected output column. A statement that is not a select describes
/// the columns of its result by their name and type and leaves every other field at its default.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResultColumn {
	/// Wire name of column (alias, column name, or ?column? in PG / expr in MySQL).
	pub name: String,
	/// Inferred SQL data type.
	pub ty: SqlType,
	/// Source table if resolved.
	pub table: Option<String>,
	/// Unqualified original column name if resolved.
	pub original_column: Option<String>,
	/// The field of each row of the plan of [`lower_bound_select`](crate::lower_bound_select) that
	/// holds this column's value, which is not the name a client is shown: two columns may share a
	/// name and a column may have none. It is distinct among the columns of one result. `None`
	/// where the rows are read by name: the select has a `*` or `t.*` the planner cannot list, so
	/// its columns are known only from its rows, or the rows are not those of a select.
	pub key: Option<String>,
	/// Whether the column is a `*` or `t.*` whose columns are known only from the rows that come
	/// back, as opposed to a column that merely has the name `*`.
	pub dynamic: bool,
	/// The enum whose labels the column holds, when the column reads a column declared as one (or
	/// as a set or an array of one). The wire types such a column by it rather than by its values.
	pub enum_type: Option<ResultEnum>,
	/// The composite type whose values the column holds, when the column reads a column declared
	/// as one. The wire types such a column by its fields.
	pub composite: Option<ResultComposite>,
	/// The SQL type the column is declared with, when the column reads a base-table column
	/// declared with one (`SQL TYPE`). The wire reports the column as that type, or as the
	/// nearest type of its own dialect, in place of [`Self::ty`].
	pub declared: Option<crate::declared_type::DeclaredSqlType>,
}

/// The composite type a result column holds the values of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultComposite {
	/// The database-scoped id of the type, which its wire type is allocated from.
	pub id: u32,
	/// The fields in declaration order, each with the SQL type its values travel as.
	pub fields: Vec<(String, SqlType)>,
}

/// The enum a result column holds the labels of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultEnum {
	/// The database-scoped id of a named enum, which its wire type is allocated from. `None` for
	/// an enum declared inline in a column, which has no type of its own.
	pub id: Option<u32>,
	/// The enum's labels in declaration order.
	pub labels: Vec<String>,
	/// Whether a value holds one label, a set of them or a list.
	pub shape: crate::catalog::EnumShape,
}

/// Descriptor of a query result set produced at plan time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultDescriptor {
	/// Ordered projected columns.
	pub columns: Vec<ResultColumn>,
}

/// The name the result descriptor gives the column of `target`: its alias, else the column,
/// function, window function, field or variable it reads, else the dialect's name for an
/// expression without one (`?column?` in PostgreSQL).
pub(crate) fn column_label(target: &BoundTarget, dialect: SqlDialect) -> String {
	match &target.alias {
		Some(alias) => alias.clone(),
		None => match &target.expr {
			BoundExpr::Column(col) => col.column.clone(),
			BoundExpr::FunctionCall {
				name,
				..
			} if name == crate::functions::ARRAY_CONSTRUCTOR => "array".to_string(),
			BoundExpr::FunctionCall {
				name,
				..
			}
			| BoundExpr::WindowFunction {
				name,
				..
			} => name.clone(),
			// A field of a composite value, `(c).f`, is named by the field.
			BoundExpr::Access {
				field,
				..
			} => field.clone(),
			BoundExpr::UserVar(name) => format!("@{name}"),
			BoundExpr::SystemVar {
				name,
				is_global,
			} => {
				if *is_global {
					format!("@@global.{name}")
				} else {
					format!("@@{name}")
				}
			}
			BoundExpr::Literal(_)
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
			| BoundExpr::ArraySubquery(_) => {
				if dialect == SqlDialect::Postgres {
					"?column?".to_string()
				} else {
					"?".to_string()
				}
			}
		},
	}
}

/// The two-dimensional array of the scalar `inner`, or `None` when `inner` is not a scalar that
/// has an array type. [`SqlType::array_of`] is the only caller; each scalar is listed so that its
/// array is a constant and can be borrowed for `'static`.
fn array_of_array(inner: &SqlType) -> Option<SqlType> {
	let elem: &'static SqlType = match *inner {
		SqlType::Bool => &SqlType::Array(&SqlType::Bool),
		SqlType::Int2 => &SqlType::Array(&SqlType::Int2),
		SqlType::Int4 => &SqlType::Array(&SqlType::Int4),
		SqlType::Int8 => &SqlType::Array(&SqlType::Int8),
		SqlType::Float4 => &SqlType::Array(&SqlType::Float4),
		SqlType::Float8 => &SqlType::Array(&SqlType::Float8),
		SqlType::Numeric => &SqlType::Array(&SqlType::Numeric),
		SqlType::UInt8 => &SqlType::Array(&SqlType::UInt8),
		SqlType::Text => &SqlType::Array(&SqlType::Text),
		SqlType::Bytea => &SqlType::Array(&SqlType::Bytea),
		SqlType::Date => &SqlType::Array(&SqlType::Date),
		SqlType::Time => &SqlType::Array(&SqlType::Time),
		SqlType::Timestamp => &SqlType::Array(&SqlType::Timestamp),
		SqlType::TimestampTz => &SqlType::Array(&SqlType::TimestampTz),
		SqlType::Interval => &SqlType::Array(&SqlType::Interval),
		SqlType::Json => &SqlType::Array(&SqlType::Json),
		SqlType::Uuid => &SqlType::Array(&SqlType::Uuid),
		SqlType::Char => &SqlType::Array(&SqlType::Char),
		SqlType::Name => &SqlType::Array(&SqlType::Name),
		SqlType::Varchar => &SqlType::Array(&SqlType::Varchar),
		SqlType::Bpchar => &SqlType::Array(&SqlType::Bpchar),
		SqlType::Timetz => &SqlType::Array(&SqlType::Timetz),
		SqlType::Inet => &SqlType::Array(&SqlType::Inet),
		SqlType::Cidr => &SqlType::Array(&SqlType::Cidr),
		SqlType::MacAddr => &SqlType::Array(&SqlType::MacAddr),
		SqlType::Oid => &SqlType::Array(&SqlType::Oid),
		SqlType::Regclass => &SqlType::Array(&SqlType::Regclass),
		SqlType::Record => &SqlType::Array(&SqlType::Record),
		SqlType::Vector => &SqlType::Array(&SqlType::Vector),
		// No two-dimensional array of these is declared.
		SqlType::Unknown
		| SqlType::Array(_)
		| SqlType::Int2Vector
		| SqlType::OidVector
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
		| SqlType::Geometry(_) => {
			return None;
		}
	};
	Some(SqlType::Array(elem))
}

impl ResultDescriptor {
	/// Whether a column is `*` or `t.*` over a relation whose columns the binder could not list:
	/// the result's columns are known only from the rows that come back. A column that is aliased
	/// `*` is a column like any other.
	pub fn has_dynamic_columns(&self) -> bool {
		self.columns.iter().any(|column| column.dynamic)
	}
}

/// Descriptor of statement parameters ($1..$N or ?).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParameterDescriptor {
	/// Types for parameters 1..N.
	pub param_types: Vec<SqlType>,
	/// For parameters 1..N, the id of the enum type whose column the parameter is compared with
	/// or assigned to, which gives the parameter that type on the wire. Empty when no parameter
	/// has one.
	pub enum_params: Vec<Option<u32>>,
	/// For parameters 1..N, the id of the enum type of the list of labels (`mood[]`) whose column
	/// the parameter is compared with or assigned to, which gives the parameter that type's array
	/// on the wire. Empty when no parameter has one.
	pub enum_array_params: Vec<Option<u32>>,
}

/// Descriptor of a prepared statement before execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatementDescriptor {
	/// Statement returns a result set with known columns.
	Rows(ResultDescriptor),
	/// Non-returning statement (e.g. DML/DDL without RETURNING) yielding NoData reply.
	NoData {
		tag: &'static str,
	},
}

mod aggregate_order;

impl BoundSelect {
	/// Whether a projection is `*` or `t.*` over a relation whose columns the
	/// binder cannot enumerate, so the result's columns are known only from the
	/// rows that come back.
	pub fn has_dynamic_columns(&self) -> bool {
		self.targets.iter().any(BoundTarget::is_unlisted_wildcard)
	}

	/// The declared types of the columns a `*` or `t.*` projection stands for, when the query
	/// reads a single base table: each column the catalog declares by name. The columns the
	/// rows hold beyond these stay typed from their values. Empty when the projection lists
	/// its columns, or the query reads anything but one base table.
	pub fn wildcard_column_types(
		&self,
		catalog: &dyn BinderCatalog,
	) -> std::collections::HashMap<String, SqlType> {
		let Some(BoundTableSource::Table {
			schema,
			name,
			..
		}) = &self.from
		else {
			return std::collections::HashMap::new();
		};
		if !self.has_dynamic_columns() || self.set_op.is_some() {
			return std::collections::HashMap::new();
		}
		catalog
			.declared_column_types(schema.as_deref(), name)
			.into_iter()
			.filter(|(_, ty)| *ty != SqlType::Unknown)
			.collect()
	}

	/// The SQL types the columns a `*` or `t.*` projection stands for are declared with, by
	/// column name, when the query reads a single base table: see [`Self::wildcard_column_types`].
	pub fn wildcard_declared_sql_types(
		&self,
		catalog: &dyn BinderCatalog,
	) -> std::collections::HashMap<String, crate::declared_type::DeclaredSqlType> {
		let Some(BoundTableSource::Table {
			schema,
			name,
			..
		}) = &self.from
		else {
			return std::collections::HashMap::new();
		};
		if !self.has_dynamic_columns() || self.set_op.is_some() {
			return std::collections::HashMap::new();
		}
		catalog.declared_sql_types(schema.as_deref(), name).into_iter().collect()
	}

	/// The result descriptor, or `None` when the columns are not known before
	/// the statement runs (see [`Self::has_dynamic_columns`]). A caller holding
	/// `None` shapes the result from its rows.
	pub fn describe_static(
		&self,
		catalog: &dyn BinderCatalog,
		dialect: &DialectPolicy,
	) -> Option<ResultDescriptor> {
		if self.has_dynamic_columns() {
			None
		} else {
			Some(self.describe(catalog, dialect))
		}
	}

	/// Compute the result descriptor for this bound SELECT query.
	pub fn describe(
		&self,
		catalog: &dyn BinderCatalog,
		dialect: &DialectPolicy,
	) -> ResultDescriptor {
		let mut columns = Vec::with_capacity(self.targets.len());
		let mut keys = output_keys(&self.targets).map(Vec::into_iter);
		for (index, target) in self.targets.iter().enumerate() {
			let key = keys.as_mut().and_then(Iterator::next);
			if target.is_wildcard {
				columns.push(ResultColumn {
					name: "*".to_string(),
					ty: SqlType::Unknown,
					table: None,
					original_column: None,
					key,
					dynamic: true,
					enum_type: None,
					composite: None,
					declared: None,
				});
				continue;
			}
			let name = column_label(target, dialect.dialect);
			let (table, orig_col) = match (&target.alias, &target.expr) {
				(None, BoundExpr::Column(col)) => {
					(Some(col.relation_name.clone()), Some(col.column.clone()))
				}
				_ => (None, None),
			};
			let mut ty = self.result_column_type(index, catalog, dialect);
			if dialect.dialect == SqlDialect::MySql
				&& self.is_sum_of_float(&target.expr, catalog, dialect)
			{
				// MySQL adds approximate values as `DOUBLE`.
				ty = SqlType::Float8;
			}
			let dynamic = target.alias.is_none() && target.is_unlisted_wildcard();
			columns.push(ResultColumn {
				name,
				ty,
				table,
				original_column: orig_col,
				key,
				dynamic,
				enum_type: self.result_enum(&target.expr, catalog),
				composite: self.result_composite(&target.expr, catalog),
				declared: match &target.expr {
					BoundExpr::Column(col) => col
						.declared_sql
						.as_deref()
						.filter(|_| !self.widened_by_set_operation(index, catalog, dialect))
						.cloned(),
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
					} => None,
				},
			});
		}
		ResultDescriptor {
			columns,
		}
	}

	/// The enum an expression holds the labels of: a column declared as one, or the `MIN` or
	/// `MAX` of such a column.
	fn result_enum(&self, expr: &BoundExpr, catalog: &dyn BinderCatalog) -> Option<ResultEnum> {
		let held = match expr {
			BoundExpr::Column(col) => col.enum_column.as_ref(),
			BoundExpr::Cast {
				target_type,
				..
			} if target_type.starts_with("enum:") => {
				let spec = &target_type["enum:".len()..];
				let (name, array) = match spec.strip_suffix("[]") {
					Some(name) => (name, true),
					None => (spec, false),
				};
				let definition = catalog.enum_type(name)?;
				return Some(ResultEnum {
					id: Some(definition.id),
					labels: definition.labels.into_iter().map(|l| l.label).collect(),
					shape: if array {
						crate::catalog::EnumShape::Array
					} else {
						crate::catalog::EnumShape::Scalar
					},
				});
			}
			BoundExpr::FunctionCall {
				name,
				args,
				..
			} if matches!(name.as_str(), "min" | "max") => match args.as_slice() {
				[BoundExpr::Column(col)] => col
					.enum_column
					.as_ref()
					.filter(|held| held.shape == crate::catalog::EnumShape::Scalar),
				_ => None,
			},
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
			} => None,
		}?;
		match &held.reference {
			crate::catalog::EnumRef::Named(name) => {
				let definition = catalog.enum_type(name)?;
				Some(ResultEnum {
					id: Some(definition.id),
					labels: definition.labels.into_iter().map(|l| l.label).collect(),
					shape: held.shape,
				})
			}
			crate::catalog::EnumRef::Inline(labels) => Some(ResultEnum {
				id: None,
				labels: labels.clone(),
				shape: held.shape,
			}),
		}
	}

	/// The composite type an expression holds the values of: a column declared as one.
	fn result_composite(
		&self,
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
	) -> Option<ResultComposite> {
		let BoundExpr::Column(col) = expr else {
			return None;
		};
		let definition = catalog.composite_type(col.composite.as_deref()?)?;
		Some(ResultComposite {
			id: definition.id,
			fields: definition
				.fields
				.iter()
				.map(|(field, kind)| (field.clone(), definition.attribute_sql_type(field, kind)))
				.collect(),
		})
	}

	/// Infer the SQL type of an expression in the context of this SELECT, as `policy`'s dialect
	/// types it. PostgreSQL gives an integer constant the type `integer` when it fits one, as
	/// `bigint` otherwise, so that an expression over constants is an `integer` as well; MySQL
	/// gives every integer constant the type `BIGINT`.
	pub fn infer_expr_type(
		&self,
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> SqlType {
		match expr {
			BoundExpr::Literal(lit) => match lit {
				BoundLiteral::Integer(n) => integer_constant_type(*n, policy),
				// An exact unsigned 64-bit value is announced as such, not as `numeric`.
				BoundLiteral::Unsigned(_) => SqlType::UInt8,
				BoundLiteral::Float(_) => SqlType::Float8,
				BoundLiteral::Numeric(_) => SqlType::Numeric,
				BoundLiteral::String(_) => SqlType::Text,
				BoundLiteral::Boolean(_) => SqlType::Bool,
				BoundLiteral::Null => SqlType::Unknown,
			},
			BoundExpr::Column(col) => {
				if col.declared_type != SqlType::Unknown {
					return col.declared_type;
				}
				if !col.relation_name.is_empty() {
					let dt = catalog.get_table(None, &col.relation_name).and_then(|tbl| {
						tbl.find_column(&col.column, true).and_then(|c| c.data_type.clone())
					});
					if let Some(dt) = dt {
						return SqlType::from_name(&dt);
					}
				}
				SqlType::Unknown
			}
			BoundExpr::Cast {
				target_type,
				..
			} => SqlType::from_name(target_type),
			BoundExpr::Collate {
				expr,
				..
			} => self.infer_expr_type(expr, catalog, policy),
			BoundExpr::Binary {
				left,
				op,
				right,
			} => match op {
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
				| BoundBinaryOp::RegexpCi => SqlType::Bool,
				BoundBinaryOp::Power => SqlType::Float8,
				BoundBinaryOp::Concat => SqlType::Text,
				BoundBinaryOp::IntDiv => SqlType::Int8,
				BoundBinaryOp::JsonExtract | BoundBinaryOp::JsonPathExtract => SqlType::Json,
				BoundBinaryOp::JsonExtractText | BoundBinaryOp::JsonPathExtractText => {
					SqlType::Text
				}
				BoundBinaryOp::JsonContains
				| BoundBinaryOp::JsonKeyExists
				| BoundBinaryOp::JsonAnyKeyExists
				| BoundBinaryOp::JsonAllKeysExist
				| BoundBinaryOp::ArrayContains
				| BoundBinaryOp::ArrayContainedBy
				| BoundBinaryOp::ArrayOverlaps => SqlType::Bool,
				BoundBinaryOp::VectorDistance(_) => SqlType::Float8,
				BoundBinaryOp::Add
				| BoundBinaryOp::Subtract
				| BoundBinaryOp::Multiply
				| BoundBinaryOp::Divide
				| BoundBinaryOp::Remainder => {
					let lt = self.infer_expr_type(left, catalog, policy);
					let rt = self.infer_expr_type(right, catalog, policy);
					if let Some(temporal) = SqlType::temporal_arithmetic(lt, *op, rt) {
						return temporal;
					}
					if policy.dialect == SqlDialect::Postgres
						&& lt == SqlType::Float4
						&& rt == SqlType::Float4
					{
						// PostgreSQL adds single-precision values as `real`, MySQL as `DOUBLE`.
						SqlType::Float4
					} else if lt == SqlType::Float8
						|| rt == SqlType::Float8
						|| lt == SqlType::Float4
						|| rt == SqlType::Float4
					{
						SqlType::Float8
					} else if matches!(lt, SqlType::Numeric | SqlType::UInt8)
						|| matches!(rt, SqlType::Numeric | SqlType::UInt8)
					{
						SqlType::Numeric
					} else if lt == SqlType::Int8 || rt == SqlType::Int8 {
						SqlType::Int8
					} else if lt == SqlType::Int4 || rt == SqlType::Int4 {
						SqlType::Int4
					} else if lt == SqlType::Int2 || rt == SqlType::Int2 {
						SqlType::Int2
					} else {
						SqlType::Int8
					}
				}
			},
			BoundExpr::Unary {
				op,
				expr,
			} => match op {
				BoundUnaryOp::Not => SqlType::Bool,
				// PostgreSQL reads the sign of a constant as part of it, so the lowest `integer`
				// is an `integer`.
				BoundUnaryOp::Negate => {
					if let BoundExpr::Literal(BoundLiteral::Integer(n)) = &**expr {
						n.checked_neg()
							.map_or(SqlType::Int8, |negated| integer_constant_type(negated, policy))
					} else {
						self.infer_expr_type(expr, catalog, policy)
					}
				}
				BoundUnaryOp::Positive => self.infer_expr_type(expr, catalog, policy),
			},
			BoundExpr::IsNull {
				..
			}
			| BoundExpr::Between {
				..
			}
			| BoundExpr::InList {
				..
			} => SqlType::Bool,
			BoundExpr::FunctionCall {
				name,
				args,
				..
			} => {
				let arg_types: Vec<Option<SqlType>> = args
					.iter()
					.map(|a| {
						(!is_null_literal(a)).then(|| self.infer_expr_type(a, catalog, policy))
					})
					.collect();
				FunctionRegistry::infer_return_type_of_arguments(name, policy.dialect, &arg_types)
			}
			BoundExpr::WindowFunction {
				name,
				args,
				..
			} => {
				let arg_types: Vec<_> =
					args.iter().map(|a| self.infer_expr_type(a, catalog, policy)).collect();
				FunctionRegistry::infer_return_type(name, policy.dialect, &arg_types)
			}
			BoundExpr::Param {
				..
			} => SqlType::Unknown,
			BoundExpr::Access {
				..
			} => SqlType::Unknown,
			BoundExpr::Case {
				branches,
				else_expr,
				..
			} => {
				// A NULL branch has no value of its own, so it does not take part in the type of
				// the others.
				SqlType::common(
					branches
						.iter()
						.map(|(_, then_expr)| then_expr)
						.chain(else_expr.as_deref())
						.filter(|branch| !is_null_literal(branch))
						.map(|branch| self.infer_expr_type(branch, catalog, policy)),
				)
			}
			BoundExpr::ScalarSubquery(sub) => sub.result_column_type(0, catalog, policy),
			BoundExpr::Exists(_) => SqlType::Bool,
			BoundExpr::InSubquery {
				..
			} => SqlType::Bool,
			BoundExpr::ArraySubquery(_) => SqlType::Unknown,
			BoundExpr::UserVar(_) => SqlType::Unknown,
			BoundExpr::SystemVar {
				name,
				..
			} => match crate::system_vars::mysql_system_variable(name) {
				Some(
					crate::system_vars::SystemVariable::Int(_)
					| crate::system_vars::SystemVariable::Flag(_),
				) => SqlType::Int8,
				Some(crate::system_vars::SystemVariable::Text(_)) | None => SqlType::Text,
			},
		}
	}

	/// Infer parameter types based on their usage in expressions and predicates, typing the
	/// constants a parameter is compared with as PostgreSQL does.
	pub fn describe_parameters(&self, catalog: &dyn BinderCatalog) -> ParameterDescriptor {
		self.describe_parameters_with(catalog, &DialectPolicy::postgres())
	}

	/// As [`Self::describe_parameters`], typing the constants as `policy`'s dialect does.
	pub fn describe_parameters_with(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> ParameterDescriptor {
		self.describe_parameters_within(catalog, policy, &[])
	}

	/// As [`Self::describe_parameters_with`], for a select under the common table expressions
	/// whose queries are `described`, which have been described already: a derived table that is
	/// one of them (the copy a reference to it is bound as) is not described again.
	///
	/// A parameter that several parts of this select use takes the type the first of them gives
	/// it, in the order PostgreSQL analyses a select: the queries of its `WITH` clause, each in
	/// full and in the order they are written; its `FROM` clause, as
	/// [`Self::collect_source_parameters`] reads it; its select list, the sort keys of its
	/// aggregates among it; its `WHERE` clause; the clauses
	/// [`Self::collect_clause_parameters`] reads; `OFFSET`, then `LIMIT`; its windows, frames
	/// included, as [`Self::collect_window_parameters`] reads them; and last the queries combined
	/// with it in a set operation.
	///
	/// A parameter that several parts compare with columns of different enums, or of lists of the
	/// labels of different enums, which PostgreSQL refuses, takes the enum of the first of them in
	/// the same order. A parameter set beside both a label and a list of labels is described as
	/// the label.
	pub(super) fn describe_parameters_within(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		described: &[&BoundSelect],
	) -> ParameterDescriptor {
		self.describe_parameters_ordered(catalog, policy, described, ListOrder::BeforeWhere)
	}

	/// The parameters of the select a write is analysed as (see [`pgsql::PgWriteAnalysis`]),
	/// whose select list is the write's `RETURNING` list: described as
	/// [`Self::describe_parameters_within`] describes a select, except that the `WHERE` clause is
	/// typed before the select list, as PostgreSQL analyses the condition of an `UPDATE` or a
	/// `DELETE` before its `RETURNING` list.
	pub(crate) fn describe_write_parameters(
		&self,
		catalog: &dyn BinderCatalog,
	) -> ParameterDescriptor {
		self.describe_parameters_ordered(
			catalog,
			&DialectPolicy::postgres(),
			&[],
			ListOrder::AfterWhere,
		)
	}

	fn describe_parameters_ordered(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		described: &[&BoundSelect],
		list_order: ListOrder,
	) -> ParameterDescriptor {
		let mut param_map = HashMap::new();
		// The enums of the parameters, and the enums of the lists of labels they stand for, are
		// taken part by part with their types, each keeping the first a part gives it.
		let mut enum_params = HashMap::new();
		let mut enum_arrays = HashMap::new();

		let mut described = described.to_vec();
		self.collect_with_query_parameters(
			catalog,
			policy,
			&mut param_map,
			&mut enum_params,
			&mut described,
		);

		if let Some(source) = &self.from {
			self.collect_source_parameters(
				source,
				catalog,
				policy,
				&mut param_map,
				&mut enum_params,
				&described,
			);
		}

		// A select that stands for a parenthesised query holds that query's select list, which the
		// query types when it is described, after its FROM clause. The windows of the window
		// functions of the list are read with the windows of the select.
		let list = |param_map: &mut HashMap<usize, SqlType>,
		            enum_params: &mut HashMap<usize, u32>,
		            enum_arrays: &mut HashMap<usize, u32>| {
			if self.group.is_some() {
				return;
			}
			for target in &self.targets {
				self.collect_param_types(&target.expr, catalog, policy, param_map);
			}
			self.collect_aggregate_order_parameters(catalog, policy, param_map);
			for target in &self.targets {
				Self::collect_enum_params_reading(&target.expr, false, catalog, enum_params);
				Self::collect_enum_array_params_reading(&target.expr, false, catalog, enum_arrays);
			}
			self.collect_aggregate_order_enum_params(catalog, enum_params);
		};
		let condition = |param_map: &mut HashMap<usize, SqlType>,
		                 enum_params: &mut HashMap<usize, u32>,
		                 enum_arrays: &mut HashMap<usize, u32>| {
			if let Some(where_clause) = &self.where_clause {
				self.collect_param_types(where_clause, catalog, policy, param_map);
				Self::collect_enum_params(where_clause, catalog, enum_params);
				Self::collect_enum_array_params(where_clause, catalog, enum_arrays);
			}
		};
		match list_order {
			ListOrder::BeforeWhere => {
				list(&mut param_map, &mut enum_params, &mut enum_arrays);
				condition(&mut param_map, &mut enum_params, &mut enum_arrays);
			}
			ListOrder::AfterWhere => {
				condition(&mut param_map, &mut enum_params, &mut enum_arrays);
				list(&mut param_map, &mut enum_params, &mut enum_arrays);
			}
		}

		self.collect_clause_parameters(catalog, policy, &mut param_map);
		self.collect_clause_enum_params(catalog, &mut enum_params, &mut enum_arrays);
		let clause_enums = self.clause_enum_slots(catalog);

		// A parameter that is the whole of `OFFSET` or `LIMIT` and that nothing before it has
		// typed is a `bigint`, the type PostgreSQL coerces them to.
		for expression in self.offset.iter().chain(self.limit.iter()) {
			self.collect_param_types(expression, catalog, policy, &mut param_map);
			Self::collect_enum_params(expression, catalog, &mut enum_params);
			if let BoundExpr::Param {
				index,
				..
			} = expression
			{
				let ty = param_map.entry(*index).or_insert(SqlType::Int8);
				if *ty == SqlType::Unknown {
					*ty = SqlType::Int8;
				}
			}
		}

		// The windows are the last part of this select to be typed, and the queries that follow it
		// in a set operation are typed after all of it, as PostgreSQL types each query in full
		// before the next.
		self.collect_window_parameters(catalog, policy, &mut param_map);
		self.collect_window_enum_params(catalog, &mut enum_params, &mut enum_arrays);

		self.collect_set_operand_parameters(
			catalog,
			policy,
			&mut param_map,
			&mut enum_params,
			&described,
		);

		let max_idx = param_map.keys().copied().max().unwrap_or(0);
		let mut param_types = Vec::with_capacity(max_idx);
		for idx in 1..=max_idx {
			param_types.push(param_map.get(&idx).copied().unwrap_or(SqlType::Unknown));
		}

		let enum_params = Self::enum_slots_of(&enum_params, &clause_enums, param_types.len());
		// The client is told one type for a parameter: one set beside both a label and a list of
		// labels is described as the label.
		enum_arrays.retain(|index, _| {
			index.checked_sub(1).and_then(|slot| enum_params.get(slot)).is_none_or(Option::is_none)
		});
		ParameterDescriptor {
			enum_params,
			enum_array_params: Self::enum_param_slots(&enum_arrays, param_types.len()),
			param_types,
		}
	}

	/// Takes the parameter types that the windows of this select give, for the parameters nothing
	/// else has typed yet: those of the windows of the `WINDOW` clause, then those of the windows
	/// written in the `OVER` of a window function of the select list, `ORDER BY` or `DISTINCT ON`,
	/// in the order they are written, each in full before the next as
	/// [`Self::collect_window_spec_parameters`] reads it. PostgreSQL analyses the windows of a
	/// select after its other clauses, `LIMIT` included, and accepts a window function in no other
	/// clause of a select: it refuses one in `WHERE`, `GROUP BY`, `HAVING`, `LIMIT`,
	/// `OFFSET`, a join condition, a `FILTER` clause, the arguments or sort keys of an aggregate,
	/// the arguments of a window function and the keys of a window. A window function inside a
	/// subquery is the subquery's own, and is read when the subquery is described. A select that
	/// stands for a parenthesised query holds that query's select list, whose windows the query
	/// reads when it is described, after its own clauses.
	fn collect_window_parameters(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		if self.group.is_some() {
			return;
		}
		for window in &self.windows {
			self.collect_window_spec_parameters(&window.spec, catalog, policy, params);
		}
		self.for_each_clause_expr(&mut |clause, expr| {
			if matches!(
				clause,
				clause_parameters::Clause::SelectList
					| clause_parameters::Clause::OrderBy
					| clause_parameters::Clause::DistinctOn
			) {
				self.collect_window_function_parameters(expr, catalog, policy, params);
			}
		});
	}

	/// Takes the parameter types that the windows written in the `OVER` of the window functions
	/// `expr` holds give, outside a subquery, in the order they are written.
	fn collect_window_function_parameters(
		&self,
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		if let BoundExpr::WindowFunction {
			spec,
			..
		} = expr
		{
			self.collect_window_spec_parameters(spec, catalog, policy, params);
		}
		expr.for_each_child(&mut |child| {
			self.collect_window_function_parameters(child, catalog, policy, params)
		});
	}

	/// Takes the parameter types the partition keys, then the sort keys, then the frame bounds of
	/// the window `spec` give, the bounds as [`Self::collect_frame_parameters`] reads them.
	fn collect_window_spec_parameters(
		&self,
		spec: &crate::ir::BoundWindowSpec,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		for p in &spec.partition_by {
			self.collect_param_types(p, catalog, policy, params);
		}
		for o in &spec.order_by {
			self.collect_param_types(&o.expr, catalog, policy, params);
		}
		self.collect_frame_parameters(spec, catalog, policy, params);
	}

	/// Notes the enums that the `HAVING` condition, the `ORDER BY` keys, the `GROUP BY` keys and
	/// the `DISTINCT ON` keys of this select compare parameters with, in that order, the order
	/// [`Self::collect_clause_parameters`] types them in, in `enum_params`, and the lists of labels
	/// `HAVING` compares them with in `enum_arrays`. The windows of the window functions of
	/// `ORDER BY` and `DISTINCT ON` are read with the windows of the select
	/// ([`Self::collect_window_enum_params`]).
	fn collect_clause_enum_params(
		&self,
		catalog: &dyn BinderCatalog,
		enum_params: &mut HashMap<usize, u32>,
		enum_arrays: &mut HashMap<usize, u32>,
	) {
		use clause_parameters::Clause;
		for wanted in [Clause::Having, Clause::OrderBy, Clause::GroupBy, Clause::DistinctOn] {
			self.for_each_clause_expr(&mut |clause, expr| {
				if clause != wanted {
					return;
				}
				Self::collect_enum_params_reading(expr, false, catalog, enum_params);
				if clause == Clause::Having {
					Self::collect_enum_array_params(expr, catalog, enum_arrays);
				}
			});
		}
	}

	/// Notes the enums that the windows of this select compare parameters with, in the order
	/// [`Self::collect_window_parameters`] types them in: the windows of the `WINDOW` clause, then
	/// those written in the `OVER` of a window function of the select list, `ORDER BY` or
	/// `DISTINCT ON`, in `enum_params`, and the lists of labels the windows of the window functions
	/// of the select list compare them with in `enum_arrays`. A select that stands for a
	/// parenthesised query holds that query's select list, whose windows the query reads.
	fn collect_window_enum_params(
		&self,
		catalog: &dyn BinderCatalog,
		enum_params: &mut HashMap<usize, u32>,
		enum_arrays: &mut HashMap<usize, u32>,
	) {
		if self.group.is_some() {
			return;
		}
		for window in &self.windows {
			Self::for_each_window_spec_expr(&window.spec, &mut |expr| {
				Self::collect_enum_params(expr, catalog, enum_params);
			});
		}
		self.for_each_clause_expr(&mut |clause, expr| {
			use clause_parameters::Clause;
			let arrays = match clause {
				Clause::SelectList => Some(&mut *enum_arrays),
				Clause::OrderBy | Clause::DistinctOn => None,
				Clause::Where
				| Clause::Having
				| Clause::GroupBy
				| Clause::Window
				| Clause::Limit
				| Clause::Offset
				| Clause::JoinOn
				| Clause::Lateral => return,
			};
			Self::collect_window_function_enum_params(expr, catalog, enum_params, arrays);
		});
	}

	/// Notes the enums that the windows written in the `OVER` of the window functions `expr` holds
	/// outside a subquery compare parameters with, in the order they are written, in
	/// `enum_params`, and the lists of labels they compare them with in `enum_arrays` where it is
	/// given.
	fn collect_window_function_enum_params(
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		enum_params: &mut HashMap<usize, u32>,
		mut enum_arrays: Option<&mut HashMap<usize, u32>>,
	) {
		if let BoundExpr::WindowFunction {
			spec,
			..
		} = expr
		{
			Self::for_each_window_spec_expr(spec, &mut |key| {
				Self::collect_enum_params(key, catalog, enum_params);
				if let Some(arrays) = enum_arrays.as_deref_mut() {
					Self::collect_enum_array_params(key, catalog, arrays);
				}
			});
		}
		expr.for_each_child(&mut |child| {
			Self::collect_window_function_enum_params(
				child,
				catalog,
				enum_params,
				enum_arrays.as_deref_mut(),
			);
		});
	}

	/// Calls `visit` with the partition keys, then the sort keys, then the frame offsets of the
	/// window `spec`, the order [`Self::collect_window_spec_parameters`] types them in.
	fn for_each_window_spec_expr(
		spec: &crate::ir::BoundWindowSpec,
		visit: &mut dyn FnMut(&BoundExpr),
	) {
		for key in &spec.partition_by {
			visit(key);
		}
		for order in &spec.order_by {
			visit(&order.expr);
		}
		if let Some(frame) = &spec.frame {
			for bound in std::iter::once(&frame.start).chain(&frame.end) {
				match bound {
					crate::ir::BoundWindowFrameBound::Preceding(offset)
					| crate::ir::BoundWindowFrameBound::Following(offset) => visit(offset),
					crate::ir::BoundWindowFrameBound::CurrentRow
					| crate::ir::BoundWindowFrameBound::UnboundedPreceding
					| crate::ir::BoundWindowFrameBound::UnboundedFollowing => {}
				}
			}
		}
	}

	/// The enum parameters `enum_params` holds as one slot per parameter of `count`.
	pub(crate) fn enum_param_slots(
		enum_params: &HashMap<usize, u32>,
		count: usize,
	) -> Vec<Option<u32>> {
		if enum_params.is_empty() {
			return Vec::new();
		}
		(1..=count).map(|index| enum_params.get(&index).copied()).collect()
	}

	/// Notes the parameters that `expr`, or an expression it is built from, compares with, or
	/// assigns to, a column holding a list of the labels of one enum (`mood[]`), by the id of the
	/// enum's type. A parameter that stands for a whole list is noted; one that stands for an
	/// element of it, or an expression over a column of another shape, is not. A parameter set
	/// beside two such columns keeps the enum of the first, as `out` keeps one it already holds.
	pub(crate) fn collect_enum_array_params(
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		out: &mut HashMap<usize, u32>,
	) {
		Self::collect_enum_array_params_reading(expr, true, catalog, out);
	}

	/// As [`Self::collect_enum_array_params`], reading the windows of the window functions among
	/// `expr` only where `windows` is set.
	fn collect_enum_array_params_reading(
		expr: &BoundExpr,
		windows: bool,
		catalog: &dyn BinderCatalog,
		out: &mut HashMap<usize, u32>,
	) {
		for (index, id) in Self::compared_enum_params(expr, true, catalog)
			.into_iter()
			.chain(Self::wrapped_enum_params(expr, true, catalog))
		{
			out.entry(index).or_insert(id);
		}
		Self::for_each_enum_operand(expr, windows, &mut |child| {
			Self::collect_enum_array_params_reading(child, windows, catalog, out);
		});
	}

	/// Notes the parameters that `expr`, or an expression it is built from, compares with, or
	/// assigns to, a column holding one enum label, by the id of the enum's type. The selects of
	/// the subqueries among them are read as [`Self::collect_enum_slots`] reads a select. A
	/// parameter set beside two such columns keeps the enum of the first, as `out` keeps one it
	/// already holds.
	pub(crate) fn collect_enum_params(
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		out: &mut HashMap<usize, u32>,
	) {
		Self::collect_enum_params_reading(expr, true, catalog, out);
	}

	/// Calls `visit` with each expression `expr` is directly built from, as
	/// [`BoundExpr::for_each_child`] does, leaving out the expressions of the window of a window
	/// function unless `windows` is set: PostgreSQL types the windows of a select after its other
	/// clauses, where [`Self::collect_window_enum_params`] reads them.
	fn for_each_enum_operand(expr: &BoundExpr, windows: bool, visit: &mut dyn FnMut(&BoundExpr)) {
		if let BoundExpr::WindowFunction {
			args,
			..
		} = expr && !windows
		{
			args.iter().for_each(visit);
		} else {
			expr.for_each_child(visit);
		}
	}

	/// As [`Self::collect_enum_params`], reading the windows of the window functions among `expr`
	/// only where `windows` is set.
	fn collect_enum_params_reading(
		expr: &BoundExpr,
		windows: bool,
		catalog: &dyn BinderCatalog,
		out: &mut HashMap<usize, u32>,
	) {
		match expr {
			BoundExpr::ScalarSubquery(subquery)
			| BoundExpr::Exists(subquery)
			| BoundExpr::ArraySubquery(subquery)
			| BoundExpr::InSubquery {
				subquery,
				..
			} => subquery.collect_enum_slots(catalog, out),
			BoundExpr::Binary {
				..
			}
			| BoundExpr::InList {
				..
			}
			| BoundExpr::Between {
				..
			}
			| BoundExpr::Literal(_)
			| BoundExpr::Column(_)
			| BoundExpr::Access {
				..
			}
			| BoundExpr::Param {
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
			| BoundExpr::IsNull {
				..
			}
			| BoundExpr::Cast {
				..
			}
			| BoundExpr::Collate {
				..
			}
			| BoundExpr::WindowFunction {
				..
			}
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => {}
		}
		for (index, id) in Self::compared_enum_params(expr, false, catalog)
			.into_iter()
			.chain(Self::wrapped_enum_params(expr, false, catalog))
		{
			out.entry(index).or_insert(id);
		}
		Self::for_each_enum_operand(expr, windows, &mut |child| {
			Self::collect_enum_params_reading(child, windows, catalog, out);
		});
	}

	/// The parameters that `expr` itself compares with an expression of a named enum (a column,
	/// or an expression [`Self::expr_enum_id`] resolves through), each with the id of that enum,
	/// where the parameter holds a list of its labels if `list` is set and one label otherwise, in
	/// the order they are compared. PostgreSQL compares the two sides of a comparison, the subject
	/// of an `IN` list with each item, the subject of a `BETWEEN` with each bound, and the operand
	/// of a simple `CASE` with the value of each branch, and types a parameter on either side by
	/// the other; it compares no two items, no two bounds and no two values with each other, so
	/// `'ok' IN (feel, $1)` and `CASE 'ok' WHEN feel THEN 1 WHEN $1 THEN 2 END` give `$1` the type
	/// of `'ok'`. The binary operators that relate their two sides so are those
	/// [`Self::resolves_operands_together`] names.
	fn compared_enum_params(
		expr: &BoundExpr,
		list: bool,
		catalog: &dyn BinderCatalog,
	) -> Vec<(usize, u32)> {
		let pairs: Vec<(&BoundExpr, &BoundExpr)> = match expr {
			BoundExpr::Binary {
				left,
				op,
				right,
			} if Self::resolves_operands_together(*op, list) => vec![(&**left, &**right)],
			BoundExpr::Binary {
				..
			} => return Vec::new(),
			BoundExpr::InList {
				expr: subject,
				list: items,
				..
			} => items.iter().map(|item| (&**subject, item)).collect(),
			BoundExpr::Between {
				expr: subject,
				low,
				high,
				..
			} => vec![(&**subject, &**low), (&**subject, &**high)],
			BoundExpr::Case {
				operand: Some(operand),
				branches,
				..
			} => branches.iter().map(|(value, _)| (&**operand, value)).collect(),
			BoundExpr::Literal(_)
			| BoundExpr::Column(_)
			| BoundExpr::Access {
				..
			}
			| BoundExpr::Param {
				..
			}
			| BoundExpr::Unary {
				..
			}
			| BoundExpr::FunctionCall {
				..
			}
			| BoundExpr::Case {
				operand: None,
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
			| BoundExpr::ArraySubquery(_)
			| BoundExpr::InSubquery {
				..
			}
			| BoundExpr::WindowFunction {
				..
			}
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => return Vec::new(),
		};
		let mut found = Vec::new();
		for (one, other) in pairs {
			for (param, other) in [(one, other), (other, one)] {
				if let BoundExpr::Param {
					index,
					..
				} = param && let Some(id) = Self::expr_enum_id(other, list, catalog)
				{
					found.push((*index, id));
				}
			}
		}
		found
	}

	/// The id of the named enum whose labels `expr` holds, a list of them where `list` is set and
	/// one of them otherwise: a column of that shape, an explicit cast to that shape
	/// (`'sad'::mood`, `NULL::mood[]`), or a `COALESCE`, `NULLIF`, `GREATEST`, `LEAST` or `CASE`
	/// one of whose operands of one type (the arguments of the function, the results of the
	/// `CASE`) holds them, as PostgreSQL resolves the type of these expressions from those
	/// operands. The search follows the expression tree down from `expr`, so it is bounded by the
	/// depth of that tree.
	fn expr_enum_id(expr: &BoundExpr, list: bool, catalog: &dyn BinderCatalog) -> Option<u32> {
		match expr {
			BoundExpr::Cast {
				target_type,
				..
			} => Self::cast_enum_id(target_type, list, catalog),
			BoundExpr::FunctionCall {
				name,
				args,
				..
			} if Self::resolves_args_together(name) => {
				args.iter().find_map(|arg| Self::expr_enum_id(arg, list, catalog))
			}
			BoundExpr::Case {
				branches,
				else_expr,
				..
			} => branches
				.iter()
				.map(|(_, result)| result)
				.chain(else_expr.as_deref())
				.find_map(|result| Self::expr_enum_id(result, list, catalog)),
			BoundExpr::Column(_) => {
				let reference = if list {
					crate::lower::enum_rank::array_enum(expr)
				} else {
					crate::lower::enum_rank::scalar_enum(expr)
				}?;
				match reference {
					crate::catalog::EnumRef::Named(name) => {
						catalog.enum_type(name).map(|definition| definition.id)
					}
					crate::catalog::EnumRef::Inline(_) => None,
				}
			}
			BoundExpr::FunctionCall {
				..
			}
			| BoundExpr::Literal(_)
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
			| BoundExpr::Between {
				..
			}
			| BoundExpr::InList {
				..
			}
			| BoundExpr::IsNull {
				..
			}
			| BoundExpr::Collate {
				..
			}
			| BoundExpr::ScalarSubquery(_)
			| BoundExpr::Exists(_)
			| BoundExpr::ArraySubquery(_)
			| BoundExpr::InSubquery {
				..
			}
			| BoundExpr::WindowFunction {
				..
			}
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => None,
		}
	}

	/// The id of the named enum a cast to `target_type` makes its value a list of the labels of
	/// where `list` is set, and one label of otherwise. The binder writes a cast to an enum as
	/// `enum:<name>` followed by one `[]` for each array level; PostgreSQL gives an array of any
	/// number of levels the enum's one array type, so every level counts as a list. A cast to any
	/// other type, a domain among them, names no enum.
	fn cast_enum_id(target_type: &str, list: bool, catalog: &dyn BinderCatalog) -> Option<u32> {
		let mut name = target_type.strip_prefix("enum:")?;
		let mut levels = 0usize;
		while let Some(element) = name.strip_suffix("[]") {
			name = element;
			levels += 1;
		}
		if (levels > 0) != list {
			return None;
		}
		catalog.enum_type(name).map(|definition| definition.id)
	}

	/// Whether PostgreSQL resolves a parameter on one side of `op` to the type of an enum, or of a
	/// list of its labels where `list` is set, on the other: a comparison (`=`, `<>`, `<`, `<=`,
	/// `>`, `>=`, `IS [NOT] DISTINCT FROM`) for either, and the array operators `@>`, `<@`, `&&`
	/// and `||` for a list. `||` beside one label reads the parameter as `text`, and the other
	/// operators take no enum operand.
	fn resolves_operands_together(op: BoundBinaryOp, list: bool) -> bool {
		match op {
			BoundBinaryOp::Equal
			| BoundBinaryOp::NotEqual
			| BoundBinaryOp::LessThan
			| BoundBinaryOp::LessThanEqual
			| BoundBinaryOp::GreaterThan
			| BoundBinaryOp::GreaterThanEqual
			| BoundBinaryOp::NullSafeEqual
			| BoundBinaryOp::DistinctFrom => true,
			BoundBinaryOp::ArrayContains
			| BoundBinaryOp::ArrayContainedBy
			| BoundBinaryOp::ArrayOverlaps
			| BoundBinaryOp::Concat => list,
			BoundBinaryOp::Add
			| BoundBinaryOp::Subtract
			| BoundBinaryOp::Multiply
			| BoundBinaryOp::Divide
			| BoundBinaryOp::Remainder
			| BoundBinaryOp::And
			| BoundBinaryOp::Or
			| BoundBinaryOp::Like
			| BoundBinaryOp::ILike
			| BoundBinaryOp::Regexp
			| BoundBinaryOp::RegexpCi
			| BoundBinaryOp::Power
			| BoundBinaryOp::IntDiv
			| BoundBinaryOp::JsonExtract
			| BoundBinaryOp::JsonExtractText
			| BoundBinaryOp::JsonPathExtract
			| BoundBinaryOp::JsonPathExtractText
			| BoundBinaryOp::JsonContains
			| BoundBinaryOp::JsonKeyExists
			| BoundBinaryOp::JsonAnyKeyExists
			| BoundBinaryOp::JsonAllKeysExist
			| BoundBinaryOp::VectorDistance(_) => false,
		}
	}

	/// Whether `name` is a function whose arguments PostgreSQL resolves to one type: `COALESCE`,
	/// `NULLIF`, `GREATEST` and `LEAST`.
	fn resolves_args_together(name: &str) -> bool {
		["coalesce", "nullif", "greatest", "least"]
			.iter()
			.any(|peer| name.eq_ignore_ascii_case(peer))
	}

	/// The parameters that `expr` itself puts beside an expression of a named enum (a column, or
	/// an expression [`Self::expr_enum_id`] resolves through), each with the id of that enum, where
	/// the parameter holds a list of its labels if `list` is set and one label otherwise:
	///
	/// - In `x op ANY (array)` and `x op ALL (array)`, the array is a list of the labels of the
	///   enum of `x`, and `x` is a label of the enum of a list of labels.
	/// - The operands PostgreSQL resolves to one type are of the type of the one that is such an
	///   expression: the arguments of `COALESCE`, `NULLIF`, `GREATEST` and `LEAST`, and the results
	///   of a `CASE`, its `ELSE` among them.
	/// - A parameter cast to an enum, or to a list of its labels (`$1::mood`, `$1::mood[]`), is of
	///   that type, as PostgreSQL gives a parameter the type it is cast to; a cast applied to that
	///   cast (`$1::mood::text`) does not change it.
	///
	/// A parameter is noted where it is itself such an operand, not where it sits inside one:
	/// PostgreSQL resolves `COALESCE($1, NULL)` to `text` from its own arguments before the
	/// expression around it is read. A comparison, an `IN` list, a `BETWEEN` and the values a
	/// simple `CASE` compares with its operand are read by [`Self::compared_enum_params`].
	fn wrapped_enum_params(
		expr: &BoundExpr,
		list: bool,
		catalog: &dyn BinderCatalog,
	) -> Vec<(usize, u32)> {
		let mut found = Vec::new();
		let mut note = |operand: &BoundExpr, id: u32| {
			if let BoundExpr::Param {
				index,
				..
			} = operand
			{
				found.push((*index, id));
			}
		};
		if let BoundExpr::Cast {
			expr: operand,
			target_type,
		} = expr && let Some(id) = Self::cast_enum_id(target_type, list, catalog)
		{
			note(operand, id);
		}
		if let BoundExpr::FunctionCall {
			name,
			args,
			..
		} = expr && name == crate::functions::QUANTIFIED_ARRAY
			&& let [subject, array, ..] = args.as_slice()
		{
			let (operand, other) = if list {
				(array, subject)
			} else {
				(subject, array)
			};
			if let Some(id) = Self::expr_enum_id(other, !list, catalog) {
				note(operand, id);
			}
		}
		let mut peers: Vec<Vec<&BoundExpr>> = Vec::new();
		if let BoundExpr::FunctionCall {
			name,
			args,
			..
		} = expr && Self::resolves_args_together(name)
		{
			peers.push(args.iter().collect());
		}
		if let BoundExpr::Case {
			branches,
			else_expr,
			..
		} = expr
		{
			peers.push(
				branches.iter().map(|(_, result)| result).chain(else_expr.as_deref()).collect(),
			);
		}
		for group in peers {
			if let Some(id) = group.iter().find_map(|peer| Self::expr_enum_id(peer, list, catalog))
			{
				for peer in group {
					note(peer, id);
				}
			}
		}
		found
	}

	/// Takes the parameter types of the derived tables, the lateral select lists and the join
	/// conditions of `source`, for the parameters nothing else has typed yet, in the order
	/// PostgreSQL analyses a `FROM` clause: its items in the order they are written, and a join's
	/// condition after both of the relations it joins. Each derived table is described in full
	/// where it stands. A derived table that is the query of one of the common table expressions
	/// `described` holds, already described, is skipped. The enums the same parts compare
	/// parameters with are noted in `enum_params`, in the same order, for the parameters nothing
	/// else has given one.
	fn collect_source_parameters(
		&self,
		source: &BoundTableSource,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
		enum_params: &mut HashMap<usize, u32>,
		described: &[&BoundSelect],
	) {
		match source {
			BoundTableSource::Subquery {
				query,
				..
			}
			| BoundTableSource::LateralQuery {
				query,
				..
			} => {
				if described.iter().any(|definition| query.is_copy_of(definition)) {
					return;
				}
				let query = query.describe_parameters_within(catalog, policy, described);
				for (index, ty) in query.param_types.into_iter().enumerate() {
					let existing = params.entry(index + 1).or_insert(ty);
					if *existing == SqlType::Unknown {
						*existing = ty;
					}
				}
				for (index, id) in query.enum_params.into_iter().enumerate() {
					if let Some(id) = id {
						enum_params.entry(index + 1).or_insert(id);
					}
				}
			}
			BoundTableSource::Join {
				left,
				right,
				condition,
				..
			} => {
				self.collect_source_parameters(
					left,
					catalog,
					policy,
					params,
					enum_params,
					described,
				);
				self.collect_source_parameters(
					right,
					catalog,
					policy,
					params,
					enum_params,
					described,
				);
				if let Some(BoundJoinCondition::On(on)) = condition {
					self.collect_param_types(on, catalog, policy, params);
					Self::collect_enum_params(on, catalog, enum_params);
				}
			}
			// A lateral select list is a query of its own: its expressions, then the windows of its
			// window functions, frames included. A sort key over a column of the row it extends is
			// typed in this select, which holds that relation.
			BoundTableSource::Lateral {
				targets,
				..
			} => {
				for target in targets {
					self.collect_param_types(&target.expr, catalog, policy, params);
					Self::collect_enum_params_reading(&target.expr, false, catalog, enum_params);
				}
				for target in targets {
					self.collect_window_function_parameters(&target.expr, catalog, policy, params);
					Self::collect_window_function_enum_params(
						&target.expr,
						catalog,
						enum_params,
						None,
					);
				}
			}
			BoundTableSource::Table {
				..
			}
			| BoundTableSource::Values => {}
		}
	}

	/// Gives each parameter among `peers` (the operand and bounds of a `BETWEEN`, the subject
	/// and items of an `IN` list) the [common type](SqlType::common) of the peers whose type is
	/// known, as PostgreSQL resolves the operands of these predicates to one type. A string
	/// literal or `NULL` is of unknown type there, as a parameter is, and takes its type from the
	/// others. Peers with no common type leave the parameters untyped. A parameter already typed
	/// keeps its type.
	fn type_peer_params<'e>(
		&self,
		peers: impl IntoIterator<Item = &'e BoundExpr> + Clone,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		Self::type_declared_peers(peers.clone(), catalog, params);
		let typed = peers
			.clone()
			.into_iter()
			.filter(|peer| {
				!matches!(
					peer,
					BoundExpr::Param { .. }
						| BoundExpr::Literal(BoundLiteral::String(_) | BoundLiteral::Null)
				)
			})
			.map(|peer| self.infer_expr_type(peer, catalog, policy))
			.collect::<Vec<_>>();
		let ty = SqlType::common(typed);
		if ty == SqlType::Unknown {
			return;
		}
		for peer in peers {
			if let BoundExpr::Param {
				index,
				..
			} = peer
			{
				params
					.entry(*index)
					.and_modify(|existing| {
						if *existing == SqlType::Unknown {
							*existing = ty;
						}
					})
					.or_insert(ty);
			}
		}
	}

	/// Types a parameter operand of the comparison `left op right` from the other operand: its
	/// inferred type, or for another parameter the type already collected for it. A parameter
	/// that already has a known type keeps it.
	fn type_comparison_params(
		&self,
		left: &BoundExpr,
		right: &BoundExpr,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		for (operand, other) in [(left, right), (right, left)] {
			if let BoundExpr::FunctionCall {
				name,
				args,
				..
			} = operand && name == crate::functions::ARRAY_CONSTRUCTOR
				&& let SqlType::Array(elem) = self.infer_expr_type(other, catalog, policy)
				&& *elem != SqlType::Unknown
			{
				for arg in args {
					if let BoundExpr::Param {
						index,
						..
					} = arg
					{
						params
							.entry(*index)
							.and_modify(|existing| {
								if *existing == SqlType::Unknown {
									*existing = *elem;
								}
							})
							.or_insert(*elem);
					}
				}
			}
			let BoundExpr::Param {
				index,
				..
			} = operand
			else {
				continue;
			};
			let ty = if let BoundExpr::Param {
				index: other_index,
				..
			} = other
			{
				params
					.get(other_index)
					.copied()
					.filter(|ty| *ty != SqlType::Unknown)
					.or_else(|| crate::binder::containment::declared_parameter_type(other, catalog))
					.unwrap_or(SqlType::Unknown)
			} else {
				self.infer_expr_type(other, catalog, policy)
			};
			if ty != SqlType::Unknown {
				params
					.entry(*index)
					.and_modify(|existing| {
						if *existing == SqlType::Unknown {
							*existing = ty;
						}
					})
					.or_insert(ty);
			}
		}
	}

	/// Record the parameter types `expr` gives in `params`, typing the constants it compares them
	/// with as PostgreSQL does.
	fn collect_param_types_from_expr(
		&self,
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		params: &mut HashMap<usize, SqlType>,
	) {
		self.collect_param_types(expr, catalog, &DialectPolicy::postgres(), params);
	}

	/// As [`Self::collect_param_types_from_expr`], typing the constants as `policy`'s dialect does.
	fn collect_param_types(
		&self,
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		match expr {
			BoundExpr::Binary {
				left,
				op,
				right,
			} => {
				Self::type_operator_params(*op, left, right, catalog, params);
				// A parameter of a distance is the vector it is the distance to.
				if let BoundBinaryOp::VectorDistance(_) = op {
					for operand in [left, right] {
						if let BoundExpr::Param {
							index,
							..
						} = &**operand
						{
							params.insert(*index, SqlType::Vector);
						}
					}
				}
				if matches!(
					op,
					BoundBinaryOp::JsonKeyExists
						| BoundBinaryOp::JsonAnyKeyExists
						| BoundBinaryOp::JsonAllKeysExist
				) {
					if let BoundExpr::Param {
						index,
						..
					} = &**left
					{
						params
							.entry(*index)
							.and_modify(|existing| {
								if *existing == SqlType::Unknown {
									*existing = SqlType::Json;
								}
							})
							.or_insert(SqlType::Json);
					}
					if let BoundExpr::Param {
						index,
						..
					} = &**right
					{
						let rhs_ty = if *op == BoundBinaryOp::JsonKeyExists {
							SqlType::Text
						} else {
							SqlType::Array(&SqlType::Text)
						};
						params
							.entry(*index)
							.and_modify(|existing| {
								if *existing == SqlType::Unknown {
									*existing = rhs_ty;
								}
							})
							.or_insert(rhs_ty);
					}
				} else {
					self.type_comparison_params(left, right, catalog, policy, params);
				}
				self.collect_param_types(left, catalog, policy, params);
				self.collect_param_types(right, catalog, policy, params);
			}
			BoundExpr::Cast {
				expr,
				target_type,
			} => {
				if let BoundExpr::Param {
					index,
					..
				} = &**expr
				{
					let ty = SqlType::from_name(target_type);
					if ty != SqlType::Unknown {
						params.insert(*index, ty);
					}
				}
				self.collect_param_types(expr, catalog, policy, params);
			}
			BoundExpr::Unary {
				expr,
				..
			}
			| BoundExpr::IsNull {
				expr,
				..
			} => {
				self.collect_param_types(expr, catalog, policy, params);
			}
			BoundExpr::FunctionCall {
				name,
				args,
				..
			} => {
				Self::type_quantified_element_params(name, args, catalog, params);
				Self::type_function_peers(name, args, catalog, params);
				if name == crate::functions::ARRAY_CONSTRUCTOR {
					self.type_peer_params(args.iter(), catalog, policy, params);
				}
				// `x op ANY/ALL ($n)`: the parameter is an array of x's type. An operand whose
				// type the catalog cannot state is presented as text everywhere else, so its
				// array is `text[]`.
				if name == crate::functions::QUANTIFIED_ARRAY
					&& let [
						lhs,
						BoundExpr::Param {
							index,
							..
						},
						..,
					] = args.as_slice()
					&& let element = self.infer_expr_type(lhs, catalog, policy)
					&& let Some(array_ty) = SqlType::array_of(if element == SqlType::Unknown {
						SqlType::Text
					} else {
						element
					}) {
					params
						.entry(*index)
						.and_modify(|existing| {
							if *existing == SqlType::Unknown {
								*existing = array_ty;
							}
						})
						.or_insert(array_ty);
				}
				// `substring(s, start [, count])`: positional start and count parameters are
				// `int4`.
				if matches!(name.as_str(), "substring" | "substr") {
					for arg in args.iter().skip(1).take(2) {
						if let BoundExpr::Param {
							index,
							..
						} = arg
						{
							params
								.entry(*index)
								.and_modify(|existing| {
									if *existing == SqlType::Unknown {
										*existing = SqlType::Int4;
									}
								})
								.or_insert(SqlType::Int4);
						}
					}
				}
				// A parameter handed to a vector function is the vector it takes.
				if crate::vector::is_distance_function(name) || name == "inner_product" {
					for arg in args {
						if let BoundExpr::Param {
							index,
							..
						} = arg
						{
							params.insert(*index, SqlType::Vector);
						}
					}
				}
				for arg in args {
					self.collect_param_types(arg, catalog, policy, params);
				}
			}
			BoundExpr::Case {
				operand,
				branches,
				else_expr,
			} => {
				Self::type_case_peers(
					operand.as_deref(),
					branches,
					else_expr.as_deref(),
					catalog,
					params,
				);
				if let Some(op) = operand {
					self.collect_param_types(op, catalog, policy, params);
				}
				for (cond, val) in branches {
					self.collect_param_types(cond, catalog, policy, params);
					self.collect_param_types(val, catalog, policy, params);
				}
				if let Some(el) = else_expr {
					self.collect_param_types(el, catalog, policy, params);
				}
			}
			BoundExpr::Between {
				expr,
				low,
				high,
				..
			} => {
				// `a BETWEEN b AND c` is typed as `a >= b` then `a <= c`, so a parameter takes its
				// type from the first comparison that fixes it.
				self.type_comparison_params(expr, low, catalog, policy, params);
				self.type_comparison_params(expr, high, catalog, policy, params);
				self.collect_param_types(expr, catalog, policy, params);
				self.collect_param_types(low, catalog, policy, params);
				self.collect_param_types(high, catalog, policy, params);
			}
			BoundExpr::InList {
				expr,
				list,
				..
			} => {
				self.type_peer_params(
					std::iter::once(&**expr).chain(list),
					catalog,
					policy,
					params,
				);
				self.collect_param_types(expr, catalog, policy, params);
				for item in list {
					self.collect_param_types(item, catalog, policy, params);
				}
			}
			BoundExpr::InSubquery {
				expr,
				..
			} => {
				self.collect_param_types(expr, catalog, policy, params);
			}
			BoundExpr::Collate {
				expr,
				..
			} => {
				self.collect_param_types(expr, catalog, policy, params);
			}
			// The window of the function is read apart from its arguments, after the rest of the
			// query that holds it (see `collect_window_parameters`).
			BoundExpr::WindowFunction {
				args,
				..
			} => {
				for arg in args {
					self.collect_param_types(arg, catalog, policy, params);
				}
			}
			BoundExpr::Param {
				index,
				..
			} => {
				params.entry(*index).or_insert(SqlType::Unknown);
			}
			BoundExpr::Literal(_)
			| BoundExpr::Column(_)
			| BoundExpr::Access {
				..
			}
			| BoundExpr::ScalarSubquery(_)
			| BoundExpr::Exists(_)
			| BoundExpr::ArraySubquery(_)
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => {}
		}
		Self::collect_subquery_parameters(expr, catalog, policy, params);
	}
}

/// Which of a select's list and its `WHERE` clause types a parameter both use: PostgreSQL reads
/// the select list of a select before its `WHERE` clause, and the condition of an `UPDATE` or a
/// `DELETE` before its `RETURNING` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListOrder {
	BeforeWhere,
	AfterWhere,
}

impl BoundSelect {
	/// Whether `expr` is a `SUM`, plain or windowed, over a single-precision column or expression.
	fn is_sum_of_float(
		&self,
		expr: &BoundExpr,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
	) -> bool {
		let (BoundExpr::FunctionCall {
			name,
			args,
			..
		}
		| BoundExpr::WindowFunction {
			name,
			args,
			..
		}) = expr
		else {
			return false;
		};
		name.eq_ignore_ascii_case("sum")
			&& matches!(args.as_slice(), [arg] if self.infer_expr_type(arg, catalog, policy) == SqlType::Float4)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::EmptyCatalog;

	#[test]
	fn a_type_name_reads_back_as_the_same_type() {
		let scalars = [
			SqlType::Bool,
			SqlType::Int2,
			SqlType::Int4,
			SqlType::Int8,
			SqlType::Float4,
			SqlType::Float8,
			SqlType::Numeric,
			SqlType::Text,
			SqlType::Bytea,
			SqlType::Date,
			SqlType::Time,
			SqlType::Timestamp,
			SqlType::TimestampTz,
			SqlType::Interval,
			SqlType::Json,
			SqlType::Uuid,
			SqlType::Char,
			SqlType::Name,
			SqlType::Varchar,
			SqlType::Bpchar,
			SqlType::Timetz,
			SqlType::Inet,
			SqlType::Cidr,
			SqlType::MacAddr,
			SqlType::Oid,
			SqlType::Regclass,
			SqlType::Record,
		];
		for ty in scalars {
			let name = ty.name().expect("a scalar has a name");
			assert_eq!(SqlType::from_name(&name), ty, "{name}");
			let array = SqlType::array_of(ty).expect("a scalar has an array");
			let name = array.name().expect("an array has a name");
			assert_eq!(SqlType::from_name(&name), array, "{name}");
		}
		assert_eq!(SqlType::Unknown.name(), None);
		assert_eq!(SqlType::Int8.name().as_deref(), Some("bigint"));
		assert_eq!(
			SqlType::array_of(SqlType::Text).and_then(|t| t.name()).as_deref(),
			Some("text[]")
		);
	}

	fn pg(sql: &str) -> (BoundSelect, DialectPolicy) {
		let stmts = surrealdb_pgsql::parse_statements(sql).expect("parse");
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		let policy = DialectPolicy::postgres();
		(
			crate::binder::pgsql::bind_select(select, &EmptyCatalog, &policy, None).expect("bind"),
			policy,
		)
	}

	fn my(sql: &str) -> (BoundSelect, DialectPolicy) {
		let stmts = surrealdb_mysql::parse_statements(sql).expect("parse");
		let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		let policy = DialectPolicy::mysql();
		(
			crate::binder::mysql::bind_select(select, &EmptyCatalog, &policy, None).expect("bind"),
			policy,
		)
	}

	#[test]
	fn a_wildcard_is_known_only_from_the_rows() {
		for (bound, policy) in [
			pg("SELECT * FROM person"),
			pg("SELECT *, age FROM person"),
			my("SELECT * FROM person"),
			my("SELECT p.* FROM person p"),
		] {
			assert!(bound.has_dynamic_columns());
			assert!(bound.describe_static(&EmptyCatalog, &policy).is_none());
			assert!(bound.describe(&EmptyCatalog, &policy).has_dynamic_columns());
		}
	}

	#[test]
	fn a_column_named_star_is_a_column_like_any_other() {
		for (bound, policy) in [my("SELECT age, `*` FROM person"), my("SELECT p.`*` FROM person p")]
		{
			assert!(!bound.has_dynamic_columns());
			let descriptor = bound.describe_static(&EmptyCatalog, &policy).expect("static");
			assert!(!descriptor.has_dynamic_columns());
			assert_eq!(descriptor.columns.last().map(|c| c.name.as_str()), Some("*"));
		}
	}

	#[test]
	fn a_column_aliased_star_is_a_column_like_any_other() {
		for (bound, policy) in
			[pg("SELECT age, name AS \"*\" FROM person"), my("SELECT age, name AS `*` FROM person")]
		{
			assert!(!bound.has_dynamic_columns());
			let descriptor = bound.describe_static(&EmptyCatalog, &policy).expect("static");
			assert!(!descriptor.has_dynamic_columns());
			let names: Vec<&str> = descriptor.columns.iter().map(|c| c.name.as_str()).collect();
			assert_eq!(names, ["age", "*"]);
		}
	}
}

mod clause_parameters;

#[cfg(test)]
mod declared_type_tests {
	use super::*;
	use crate::catalog::{BinderCatalog, MemoryCatalog};

	#[test]
	fn scalar_type_hints_survive_aliases_without_enumerating_columns() {
		let catalog = MemoryCatalog::new()
			.with_column_type("people", "age", SqlType::Int8)
			.with_column_type("people", "enabled", SqlType::Bool);
		assert!(catalog.get_table(None, "people").is_none());
		let stmts = surrealdb_pgsql::parse_statements(
			"SELECT p.age, p.enabled FROM people p WHERE p.age = $2 AND $1 IS NULL",
		)
		.unwrap();
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("SELECT");
		};
		let policy = DialectPolicy::postgres();
		let bound = crate::binder::pgsql::bind_select(select, &catalog, &policy, None).unwrap();
		let desc = bound.describe(&catalog, &policy);
		assert_eq!(
			desc.columns.iter().map(|col| col.ty).collect::<Vec<_>>(),
			vec![SqlType::Int8, SqlType::Bool]
		);
		assert_eq!(
			bound.describe_parameters(&catalog).param_types,
			vec![SqlType::Unknown, SqlType::Int8]
		);
	}
}
