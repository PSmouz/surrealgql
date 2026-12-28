//! Hygiene and `#[surreal(crate = "...")]` tests for `#[derive(SurrealValue)]`
//! The generated code must resolve every type through the configured crate path.

// =============================================================================
// 1. Minimal scope: `Value` and `Kind` are NOT imported into scope, and local types shadow `Value`,
//    `Kind`, `Number`, `Object`, and `Array` so any unqualified reference emitted by the macro
//    fails to compile.
// =============================================================================
mod without_value_or_kind_in_scope {
	use surrealdb_types::{SurrealValue, ToSql};

	// Shadow every type the macro might accidentally emit unqualified.
	#[allow(dead_code)]
	struct Value;
	#[allow(dead_code)]
	struct Kind;
	#[allow(dead_code)]
	struct KindLiteral;
	#[allow(dead_code)]
	struct Number;
	#[allow(dead_code)]
	struct Object;
	#[allow(dead_code)]
	struct Array;

	#[derive(SurrealValue, Debug, PartialEq, Clone, Default)]
	#[surreal(crate = "::surrealdb_types")]
	struct Coords {
		x: i64,
		y: i64,
	}

	// Non-default struct with `#[surreal(flatten)]` (flatten on a non-default struct)
	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "::surrealdb_types")]
	struct Point {
		name: String,
		#[surreal(flatten)]
		coords: Coords,
	}

	#[derive(SurrealValue, Debug, PartialEq, Clone, Default)]
	#[surreal(crate = "::surrealdb_types", default)]
	struct DefaultCoords {
		x: i64,
		y: i64,
	}

	// Container-level `#[surreal(default)]` struct with `#[surreal(flatten)]`
	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "::surrealdb_types", default)]
	struct DefaultPoint {
		label: String,
		#[surreal(flatten)]
		coords: DefaultCoords,
	}

	impl Default for DefaultPoint {
		fn default() -> Self {
			Self {
				label: "origin".into(),
				coords: DefaultCoords {
					x: 0,
					y: 0,
				},
			}
		}
	}

	// Flatten with `#[surreal(wrap)]`
	#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq, Clone, Default)]
	struct WrappedMeta {
		tag: String,
	}

	#[derive(SurrealValue, Debug, PartialEq, Default)]
	#[surreal(crate = "::surrealdb_types", default)]
	struct WithWrappedFlattenDefault {
		id: i64,
		#[surreal(flatten, wrap)]
		meta: WrappedMeta,
	}

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "::surrealdb_types")]
	struct WithWrappedFlatten {
		id: i64,
		#[surreal(flatten, wrap)]
		meta: WrappedMeta,
	}

	// Literal unit variants across all supported literal forms, plus array & object variants
	#[derive(SurrealValue, Debug, PartialEq, Clone)]
	#[surreal(crate = "::surrealdb_types", untagged)]
	enum LiteralAndCompound {
		#[surreal(value = "ok")]
		StrVal,
		#[surreal(value = 42)]
		IntVal,
		#[surreal(value = 3.25)]
		FloatVal,
		#[surreal(value = true)]
		BoolTrue,
		#[surreal(value = false)]
		BoolFalse,
		#[surreal(value = none)]
		NoneVal,
		#[surreal(value = null)]
		NullVal,
		Arr(i64, String),
		Obj {
			k: String,
		},
	}

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "::surrealdb_types")]
	struct EmptyUnitObj;

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "::surrealdb_types", value = "constant")]
	struct UnitStructLiteral;

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "::surrealdb_types")]
	struct TupleArr(i64, i64);

	#[test]
	fn flatten_non_default_roundtrip_without_value_in_scope() {
		let point = Point {
			name: "origin".into(),
			coords: Coords {
				x: 10,
				y: 20,
			},
		};
		let raw = point.into_value();
		assert_eq!(raw.to_sql(), "{ name: 'origin', x: 10, y: 20 }");
		assert!(Point::is_value(&raw));
		let decoded = Point::from_value(raw).unwrap();
		assert_eq!(
			decoded,
			Point {
				name: "origin".into(),
				coords: Coords {
					x: 10,
					y: 20,
				},
			}
		);
		let kind_dbg = format!("{:?}", Point::kind_of());
		assert!(kind_dbg.contains("name"));
	}

	#[test]
	fn flatten_default_roundtrip_without_value_in_scope() {
		let full = DefaultPoint {
			label: "custom".into(),
			coords: DefaultCoords {
				x: 5,
				y: -3,
			},
		};
		let raw = full.into_value();
		assert!(DefaultPoint::is_value(&raw));
		assert_eq!(
			DefaultPoint::from_value(raw).unwrap(),
			DefaultPoint {
				label: "custom".into(),
				coords: DefaultCoords {
					x: 5,
					y: -3,
				},
			}
		);

		// Missing `label` overlays `coords` onto `DefaultPoint::default()`
		let coords_only = Coords {
			x: 12,
			y: 34,
		}
		.into_value();
		assert!(DefaultPoint::is_value(&coords_only));
		assert_eq!(
			DefaultPoint::from_value(coords_only).unwrap(),
			DefaultPoint {
				label: "origin".into(),
				coords: DefaultCoords {
					x: 12,
					y: 34,
				},
			}
		);

		// Empty object exercises Default overlay + flatten default path
		let empty_raw = EmptyUnitObj.into_value();
		assert!(DefaultPoint::is_value(&empty_raw));
		assert_eq!(DefaultPoint::from_value(empty_raw).unwrap(), DefaultPoint::default());
	}

	#[test]
	fn flatten_wrapped_roundtrip_without_value_in_scope() {
		let item = WithWrappedFlatten {
			id: 7,
			meta: WrappedMeta {
				tag: "alpha".into(),
			},
		};
		let raw = item.into_value();
		assert!(WithWrappedFlatten::is_value(&raw));
		assert_eq!(
			WithWrappedFlatten::from_value(raw).unwrap(),
			WithWrappedFlatten {
				id: 7,
				meta: WrappedMeta {
					tag: "alpha".into(),
				},
			}
		);

		let def_item = WithWrappedFlattenDefault {
			id: 9,
			meta: WrappedMeta {
				tag: "beta".into(),
			},
		};
		let def_raw = def_item.into_value();
		assert!(WithWrappedFlattenDefault::is_value(&def_raw));
		assert_eq!(
			WithWrappedFlattenDefault::from_value(def_raw).unwrap(),
			WithWrappedFlattenDefault {
				id: 9,
				meta: WrappedMeta {
					tag: "beta".into(),
				},
			}
		);
	}

	#[test]
	fn literal_unit_and_compound_variants_without_value_or_kind_in_scope() {
		let cases = [
			LiteralAndCompound::StrVal,
			LiteralAndCompound::IntVal,
			LiteralAndCompound::FloatVal,
			LiteralAndCompound::BoolTrue,
			LiteralAndCompound::BoolFalse,
			LiteralAndCompound::NoneVal,
			LiteralAndCompound::NullVal,
			LiteralAndCompound::Arr(1, "two".into()),
			LiteralAndCompound::Obj {
				k: "v".into(),
			},
		];

		for expected in cases {
			let raw = expected.clone().into_value();
			assert!(LiteralAndCompound::is_value(&raw), "is_value failed for {expected:?}");
			assert_eq!(LiteralAndCompound::from_value(raw).unwrap(), expected);
		}

		let _ = LiteralAndCompound::kind_of();

		let u = UnitStructLiteral.into_value();
		assert!(UnitStructLiteral::is_value(&u));
		assert_eq!(UnitStructLiteral::from_value(u).unwrap(), UnitStructLiteral);

		let pair = TupleArr(3, 4).into_value();
		assert!(TupleArr::is_value(&pair));
		assert_eq!(TupleArr::from_value(pair).unwrap(), TupleArr(3, 4));
	}
}

// =============================================================================
// 2. Custom `#[surreal(crate = "...")]` via module alias while shadowing both `surrealdb_types`
//    (relative module) and unqualified `Value` / `Kind`.
// =============================================================================
mod custom_crate_alias_scope {
	use ::surrealdb_types as custom_crate_alias;
	use custom_crate_alias::SurrealValue;

	// Shadow `surrealdb_types` as an empty local module so any hardcoded
	// `surrealdb_types::...` path in the macro expansion fails to compile.
	#[allow(dead_code)]
	mod surrealdb_types {}

	#[allow(dead_code)]
	struct Value;
	#[allow(dead_code)]
	struct Kind;

	#[derive(SurrealValue, Debug, PartialEq, Clone, Default)]
	#[surreal(crate = "custom_crate_alias")]
	struct Extra {
		x: i64,
		y: i64,
	}

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "custom_crate_alias")]
	struct FlattenNoDefault {
		title: String,
		#[surreal(flatten)]
		extra: Extra,
	}

	#[derive(SurrealValue, Debug, PartialEq, Clone, Default)]
	#[surreal(default, crate = "custom_crate_alias")]
	struct DefaultExtra {
		x: i64,
		y: i64,
	}

	// Also test single-attribute combined syntax `#[surreal(crate = "...", default)]`
	// and reversed `#[surreal(default, crate = "...")]`.
	#[derive(SurrealValue, Debug, PartialEq, Default)]
	#[surreal(crate = "custom_crate_alias", default)]
	struct FlattenWithDefault {
		title: String,
		#[surreal(flatten)]
		extra: DefaultExtra,
	}

	#[derive(SurrealValue, Debug, PartialEq, Clone)]
	#[surreal(untagged, crate = "custom_crate_alias")]
	enum AliasedUnitLiterals {
		#[surreal(value = "hello")]
		StrLit,
		#[surreal(value = -99)]
		IntLit,
		#[surreal(value = 6.5)]
		FloatLit,
		#[surreal(value = true)]
		TrueLit,
		#[surreal(value = false)]
		FalseLit,
		#[surreal(value = none)]
		NoneLit,
		#[surreal(value = null)]
		NullLit,
		TupleArray(i64, bool),
		NamedObject {
			flag: bool,
		},
	}

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "custom_crate_alias", value = 777)]
	struct AliasedIntUnitStruct;

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "custom_crate_alias")]
	struct AliasedEmptyObjectUnitStruct;

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "custom_crate_alias", tuple)]
	struct AliasedSingleElemTupleArray(String);

	#[derive(SurrealValue, Debug, PartialEq)]
	#[surreal(tag = "kind", crate = "custom_crate_alias")]
	enum AliasedTaggedEnum {
		Alpha {
			n: i64,
		},
		Beta,
	}

	#[test]
	fn custom_crate_alias_flatten_and_unit_values_roundtrip() {
		let a = FlattenNoDefault {
			title: "item".into(),
			extra: Extra {
				x: 1,
				y: 2,
			},
		};
		let raw_a = a.into_value();
		assert!(FlattenNoDefault::is_value(&raw_a));
		assert_eq!(
			FlattenNoDefault::from_value(raw_a).unwrap(),
			FlattenNoDefault {
				title: "item".into(),
				extra: Extra {
					x: 1,
					y: 2,
				},
			}
		);

		let b = FlattenWithDefault {
			title: "def".into(),
			extra: DefaultExtra {
				x: 8,
				y: 9,
			},
		};
		let raw_b = b.into_value();
		assert!(FlattenWithDefault::is_value(&raw_b));
		assert_eq!(
			FlattenWithDefault::from_value(raw_b).unwrap(),
			FlattenWithDefault {
				title: "def".into(),
				extra: DefaultExtra {
					x: 8,
					y: 9,
				},
			}
		);

		let empty_obj = AliasedEmptyObjectUnitStruct.into_value();
		assert_eq!(
			FlattenWithDefault::from_value(empty_obj).unwrap(),
			FlattenWithDefault::default()
		);

		let variants = [
			AliasedUnitLiterals::StrLit,
			AliasedUnitLiterals::IntLit,
			AliasedUnitLiterals::FloatLit,
			AliasedUnitLiterals::TrueLit,
			AliasedUnitLiterals::FalseLit,
			AliasedUnitLiterals::NoneLit,
			AliasedUnitLiterals::NullLit,
			AliasedUnitLiterals::TupleArray(42, true),
			AliasedUnitLiterals::NamedObject {
				flag: false,
			},
		];
		for v in variants {
			let val = v.clone().into_value();
			assert!(AliasedUnitLiterals::is_value(&val), "is_value failed for {v:?}");
			assert_eq!(AliasedUnitLiterals::from_value(val).unwrap(), v);
		}
		let kind_str = format!("{:?}", AliasedUnitLiterals::kind_of());
		assert!(kind_str.contains("Literal(String(\"hello\"))"));
		assert!(kind_str.contains("Literal(Integer(-99))"));
		assert!(kind_str.contains("Literal(Float(6.5))"));
		assert!(kind_str.contains("Literal(Bool(true))"));
		assert!(kind_str.contains("Literal(Bool(false))"));
		assert!(kind_str.contains("None"));
		assert!(kind_str.contains("Null"));

		let int_unit = AliasedIntUnitStruct.into_value();
		assert!(AliasedIntUnitStruct::is_value(&int_unit));
		assert_eq!(AliasedIntUnitStruct::from_value(int_unit).unwrap(), AliasedIntUnitStruct);

		let arr_unit = AliasedSingleElemTupleArray("elem".into()).into_value();
		assert!(AliasedSingleElemTupleArray::is_value(&arr_unit));
		assert_eq!(
			AliasedSingleElemTupleArray::from_value(arr_unit).unwrap(),
			AliasedSingleElemTupleArray("elem".into())
		);

		let tagged = AliasedTaggedEnum::Alpha {
			n: 5,
		}
		.into_value();
		assert!(AliasedTaggedEnum::is_value(&tagged));
		assert_eq!(
			AliasedTaggedEnum::from_value(tagged).unwrap(),
			AliasedTaggedEnum::Alpha {
				n: 5,
			}
		);
	}
}

// =============================================================================
// 3. Distinct mirror crate types: proves at the Rust type-system level that `#[surreal(crate =
//    "mirror_types")]` NEVER references `::surrealdb_types` anywhere in generated signatures or
//    bodies.
// =============================================================================
mod distinct_crate_types {
	#[allow(dead_code)]
	pub mod mirror_types {
		use std::collections::BTreeMap;

		#[derive(Debug, Clone, PartialEq)]
		pub enum Number {
			Int(i64),
			Float(f64),
		}

		pub type Object = BTreeMap<String, Value>;
		pub type Array = Vec<Value>;

		#[derive(Debug, Clone, PartialEq, Default)]
		pub enum Value {
			#[default]
			None,
			Null,
			Bool(bool),
			Number(Number),
			String(String),
			Array(Array),
			Object(Object),
		}

		impl Value {
			pub fn from_t<T: SurrealValue>(val: T) -> Self {
				val.into_value()
			}

			pub fn kind(&self) -> Kind {
				match self {
					Self::None => Kind::None,
					Self::Null => Kind::Null,
					Self::Bool(_) => Kind::Bool,
					Self::Number(Number::Int(_)) => Kind::Int,
					Self::Number(Number::Float(_)) => Kind::Float,
					Self::String(_) => Kind::String,
					Self::Array(_) => Kind::Array(Box::new(Kind::Any), None),
					Self::Object(_) => Kind::Object,
				}
			}

			pub fn is_none(&self) -> bool {
				matches!(self, Self::None)
			}

			pub fn is_null(&self) -> bool {
				matches!(self, Self::Null)
			}

			pub fn is_true(&self) -> bool {
				matches!(self, Self::Bool(true))
			}

			pub fn is_false(&self) -> bool {
				matches!(self, Self::Bool(false))
			}

			pub fn is_string_and(&self, f: impl FnOnce(&str) -> bool) -> bool {
				matches!(self, Self::String(s) if f(s))
			}

			pub fn is_int_and(&self, f: impl FnOnce(&i64) -> bool) -> bool {
				matches!(self, Self::Number(Number::Int(i)) if f(i))
			}

			pub fn is_float_and(&self, f: impl FnOnce(&f64) -> bool) -> bool {
				matches!(self, Self::Number(Number::Float(fl)) if f(fl))
			}

			pub fn is_object_and(&self, f: impl FnOnce(&Object) -> bool) -> bool {
				matches!(self, Self::Object(o) if f(o))
			}
		}

		#[derive(Debug, Clone, PartialEq)]
		pub enum KindLiteral {
			Bool(bool),
			Integer(i64),
			Float(f64),
			String(String),
			Array(Vec<Kind>),
			Object(BTreeMap<String, Kind>),
		}

		#[derive(Debug, Clone, PartialEq)]
		pub enum Kind {
			Any,
			None,
			Null,
			Bool,
			Int,
			Float,
			String,
			Object,
			Array(Box<Kind>, Option<u64>),
			Either(Vec<Kind>),
			Literal(KindLiteral),
		}

		/// A reader the derive's CBOR fast path is generated against; it never holds data, so the
		/// generated methods are only ever type-checked here.
		pub struct CborReader<'a>(std::marker::PhantomData<&'a ()>);

		pub struct Decoder<'a>(std::marker::PhantomData<&'a ()>);

		impl<'a> Decoder<'a> {
			pub fn text(&mut self) -> Option<&'a str> {
				None
			}
		}

		impl<'a> CborReader<'a> {
			pub fn read_with<T: SurrealValue>(
				&mut self,
				f: impl FnOnce(&mut Self) -> Option<T>,
			) -> Result<T, Error> {
				f(self).ok_or_else(|| Error::internal("unreadable"))
			}

			pub fn decoder(&mut self) -> &mut Decoder<'a> {
				unimplemented!()
			}

			pub fn map(&mut self) -> Option<u64> {
				None
			}

			pub fn item<T: SurrealValue>(&mut self) -> Option<T> {
				None
			}

			pub fn skip_value(&mut self) -> Option<()> {
				None
			}

			pub fn leave(&mut self) {}
		}

		#[derive(Debug, Clone, PartialEq)]
		pub struct Error(pub String);

		impl std::fmt::Display for Error {
			fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
				f.write_str(&self.0)
			}
		}

		impl Error {
			pub fn internal(msg: impl Into<String>) -> Self {
				Self(msg.into())
			}
		}

		pub struct ConversionError {
			pub expected: Kind,
			pub message: String,
		}

		impl ConversionError {
			pub fn from_value(expected: Kind, actual: &Value) -> Self {
				let message = format!("expected {expected:?}, got {actual:?}");
				Self {
					expected,
					message,
				}
			}

			pub fn with_context(mut self, ctx: impl Into<String>) -> Self {
				self.message = format!("{}: {}", ctx.into(), self.message);
				self
			}
		}

		impl From<ConversionError> for Error {
			fn from(e: ConversionError) -> Self {
				Self(e.message)
			}
		}

		pub struct LengthMismatchError {
			pub expected: usize,
			pub actual: usize,
			pub target_type: String,
		}

		impl LengthMismatchError {
			pub fn new(expected: usize, actual: usize, target_type: impl Into<String>) -> Self {
				Self {
					expected,
					actual,
					target_type: target_type.into(),
				}
			}
		}

		impl From<LengthMismatchError> for Error {
			fn from(e: LengthMismatchError) -> Self {
				Self(format!(
					"length mismatch for {}: expected {}, got {}",
					e.target_type, e.expected, e.actual
				))
			}
		}

		pub enum TypeError {
			Invalid(String),
		}

		impl From<TypeError> for Error {
			fn from(TypeError::Invalid(s): TypeError) -> Self {
				Self(s)
			}
		}

		pub trait SurrealValue: Sized {
			fn kind_of() -> Kind;
			fn is_value(value: &Value) -> bool;
			fn into_value(self) -> Value;
			fn from_value(value: Value) -> Result<Self, Error>;
			fn from_cbor(_reader: &mut CborReader<'_>) -> Result<Self, Error> {
				Err(Error::internal("CBOR is not read in this module"))
			}
		}

		impl SurrealValue for i64 {
			fn kind_of() -> Kind {
				Kind::Int
			}

			fn is_value(value: &Value) -> bool {
				matches!(value, Value::Number(Number::Int(_)))
			}

			fn into_value(self) -> Value {
				Value::Number(Number::Int(self))
			}

			fn from_value(value: Value) -> Result<Self, Error> {
				if let Value::Number(Number::Int(i)) = value {
					Ok(i)
				} else {
					Err(ConversionError::from_value(Kind::Int, &value).into())
				}
			}
		}

		impl SurrealValue for String {
			fn kind_of() -> Kind {
				Kind::String
			}

			fn is_value(value: &Value) -> bool {
				matches!(value, Value::String(_))
			}

			fn into_value(self) -> Value {
				Value::String(self)
			}

			fn from_value(value: Value) -> Result<Self, Error> {
				if let Value::String(s) = value {
					Ok(s)
				} else {
					Err(ConversionError::from_value(Kind::String, &value).into())
				}
			}
		}
	}

	// Also derive using fully-qualified `#[derive(::surrealdb_types::SurrealValue)]`
	// with ZERO `use` statements in scope!
	#[derive(::surrealdb_types::SurrealValue, Debug, PartialEq, Clone, Default)]
	#[surreal(crate = "self::mirror_types")]
	struct MirrorInner {
		x: i64,
	}

	#[derive(::surrealdb_types::SurrealValue, Debug, PartialEq)]
	#[surreal(crate = "self::mirror_types")]
	struct MirrorOuter {
		name: String,
		#[surreal(flatten)]
		inner: MirrorInner,
	}

	#[derive(::surrealdb_types::SurrealValue, Debug, PartialEq, Default)]
	#[surreal(crate = "self::mirror_types", default)]
	struct MirrorOuterDefault {
		name: String,
		#[surreal(flatten)]
		inner: MirrorInner,
	}

	#[derive(::surrealdb_types::SurrealValue, Debug, PartialEq, Clone)]
	#[surreal(crate = "self::mirror_types", untagged)]
	enum MirrorLiterals {
		#[surreal(value = "str")]
		S,
		#[surreal(value = 10)]
		I,
		#[surreal(value = 2.5)]
		F,
		#[surreal(value = true)]
		T,
		#[surreal(value = false)]
		Fa,
		#[surreal(value = none)]
		No,
		#[surreal(value = null)]
		Nu,
		Newtype(i64),
		Tuple(i64, String),
	}

	#[test]
	fn mirror_types_never_touch_surrealdb_types() {
		use self::mirror_types::SurrealValue as _;

		let outer = MirrorOuter {
			name: "m".into(),
			inner: MirrorInner {
				x: 11,
			},
		};
		let mv: mirror_types::Value = outer.into_value();
		assert!(MirrorOuter::is_value(&mv));
		assert_eq!(
			MirrorOuter::from_value(mv).unwrap(),
			MirrorOuter {
				name: "m".into(),
				inner: MirrorInner {
					x: 11,
				},
			}
		);

		let outer_def = MirrorOuterDefault {
			name: "d".into(),
			inner: MirrorInner {
				x: 22,
			},
		};
		let mv_def: mirror_types::Value = outer_def.into_value();
		assert_eq!(
			MirrorOuterDefault::from_value(mv_def).unwrap(),
			MirrorOuterDefault {
				name: "d".into(),
				inner: MirrorInner {
					x: 22,
				},
			}
		);

		for item in [
			MirrorLiterals::S,
			MirrorLiterals::I,
			MirrorLiterals::F,
			MirrorLiterals::T,
			MirrorLiterals::Fa,
			MirrorLiterals::No,
			MirrorLiterals::Nu,
			MirrorLiterals::Newtype(7),
			MirrorLiterals::Tuple(8, "nine".into()),
		] {
			let v: mirror_types::Value = item.clone().into_value();
			assert!(MirrorLiterals::is_value(&v));
			assert_eq!(MirrorLiterals::from_value(v).unwrap(), item);
		}
		let _: mirror_types::Kind = MirrorLiterals::kind_of();
	}
}
