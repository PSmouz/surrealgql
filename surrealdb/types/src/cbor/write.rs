//! Writing a [`Value`] straight to CBOR bytes.
//!
//! [`write`] writes each header in its shortest form, each length definite, and each float in
//! the narrowest of half, single and double precision that holds it exactly.

use std::iter::once;
use std::ops::Bound;

use geo_types::{LineString, Point, Polygon};
use surrealdb_cbor::Encoder;

use super::convert::*;
use crate::{Date, Datetime, Geometry, Number, Object, RecordIdKey, RecordIdKeyRange, Value};

/// A regex has no form in `cbor`, the one value [`write`] refuses.
#[derive(Debug)]
pub(crate) struct RegexInCbor;

/// Appends `value` to `out` as a `cbor` item, or as a `cbor.2` item when `v2`.
///
/// Without `v2`, a value holding a regex is refused, and `out` then holds a partial item.
pub(crate) fn write(value: &Value, v2: bool, out: &mut Vec<u8>) -> Result<(), RegexInCbor> {
	Writer {
		v2,
		out: Encoder::new(out),
	}
	.value(value)
}

struct Writer<'a> {
	v2: bool,
	out: Encoder<'a>,
}

impl Writer<'_> {
	fn tag(&mut self, tag: u64) {
		self.out.tag(tag);
	}

	fn array(&mut self, len: usize) {
		self.out.array(len);
	}

	fn int(&mut self, n: i64) {
		self.out.int(n);
	}

	fn uint(&mut self, n: u64) {
		self.out.uint(n);
	}

	fn float(&mut self, n: f64) {
		self.out.float(n);
	}

	fn text(&mut self, s: &str) {
		self.out.text(s);
	}

	fn bytes(&mut self, b: &[u8]) {
		self.out.bytes(b);
	}

	fn tagged_text(&mut self, tag: u64, s: &str) {
		self.tag(tag);
		self.text(s);
	}

	fn uuid(&mut self, uuid: &crate::Uuid) {
		self.tag(TAG_SPEC_UUID);
		self.bytes(uuid.0.as_bytes());
	}

	/// The custom duration tag over `[seconds, nanos]`, with the trailing zero parts left out.
	fn duration(&mut self, seconds: u64, nanos: u32) {
		self.tag(TAG_CUSTOM_DURATION);
		match (seconds, nanos) {
			(0, 0) => self.array(0),
			(_, 0) => {
				self.array(1);
				self.uint(seconds);
			}
			_ => {
				self.array(2);
				self.uint(seconds);
				self.uint(nanos.into());
			}
		}
	}

	/// The custom datetime tag over `[seconds, nanos]`.
	fn datetime(&mut self, seconds: i64, nanos: u32) {
		self.tag(TAG_CUSTOM_DATETIME);
		self.array(2);
		self.int(seconds);
		self.uint(nanos.into());
	}

	fn number(&mut self, n: &Number) {
		let v2 = self.v2;
		let sized = |w: &mut Self, tag: u64, n: i64| {
			if v2 {
				w.tag(tag);
			}
			w.int(n);
		};
		match n {
			Number::Int(v) => self.int(*v),
			Number::Float(v) => self.float(*v),
			Number::Decimal(v) => self.tagged_text(TAG_STRING_DECIMAL, &v.to_string()),
			Number::BigDecimal(v) if v2 => self.tagged_text(TAG_BIGDECIMAL, &v.to_string()),
			Number::BigDecimal(v) => match rust_decimal::Decimal::try_from(v.as_ref()) {
				Ok(d) => self.tagged_text(TAG_STRING_DECIMAL, &d.to_string()),
				Err(_) => self.text(&v.to_string()),
			},
			Number::I8(v) => sized(self, TAG_I8, (*v).into()),
			Number::U8(v) => sized(self, TAG_U8, (*v).into()),
			Number::I16(v) => sized(self, TAG_I16, (*v).into()),
			Number::U16(v) => sized(self, TAG_U16, (*v).into()),
			Number::I32(v) => sized(self, TAG_I32, (*v).into()),
			Number::U32(v) => sized(self, TAG_U32, (*v).into()),
			Number::U64(v) => {
				if v2 {
					self.tag(TAG_U64);
					self.uint(*v);
				} else if *v <= i64::MAX as u64 {
					self.uint(*v);
				} else {
					self.tagged_text(TAG_STRING_DECIMAL, &v.to_string());
				}
			}
			Number::F16(v) => {
				if v2 {
					self.tag(TAG_F16);
				}
				self.float(v.to_f64());
			}
			Number::F32(v) => {
				if v2 {
					self.tag(TAG_F32);
				}
				self.float(f64::from(*v));
			}
		}
	}

	fn object(&mut self, object: &Object) -> Result<(), RegexInCbor> {
		self.out.map(object.len());
		for (k, v) in object {
			self.text(k);
			self.value(v)?;
		}
		Ok(())
	}

	fn values<'v>(
		&mut self,
		len: usize,
		values: impl IntoIterator<Item = &'v Value>,
	) -> Result<(), RegexInCbor> {
		self.array(len);
		for v in values {
			self.value(v)?;
		}
		Ok(())
	}

	fn bound<T>(
		&mut self,
		bound: Bound<&T>,
		write: impl Fn(&mut Self, &T) -> Result<(), RegexInCbor>,
	) -> Result<(), RegexInCbor> {
		match bound {
			Bound::Included(v) => {
				self.tag(TAG_BOUND_INCLUDED);
				write(self, v)
			}
			Bound::Excluded(v) => {
				self.tag(TAG_BOUND_EXCLUDED);
				write(self, v)
			}
			Bound::Unbounded => {
				self.out.null();
				Ok(())
			}
		}
	}

	fn key(&mut self, key: &RecordIdKey) -> Result<(), RegexInCbor> {
		match key {
			RecordIdKey::Number(v) => self.int(*v),
			RecordIdKey::String(v) => self.text(v),
			RecordIdKey::Uuid(v) => self.uuid(v),
			RecordIdKey::Array(v) => return self.values(v.len(), v.iter()),
			RecordIdKey::Object(v) => return self.object(v),
			RecordIdKey::Range(r) => return self.key_range(r),
		}
		Ok(())
	}

	fn key_range(&mut self, r: &RecordIdKeyRange) -> Result<(), RegexInCbor> {
		self.tag(TAG_RANGE);
		self.array(2);
		self.bound(r.start(), Self::key)?;
		self.bound(r.end(), Self::key)
	}

	fn point(&mut self, p: &Point<f64>) {
		self.tag(TAG_GEOMETRY_POINT);
		self.array(2);
		self.float(p.x());
		self.float(p.y());
	}

	fn line(&mut self, line: &LineString<f64>) {
		self.tag(TAG_GEOMETRY_LINE);
		self.array(line.0.len());
		for p in line.points() {
			self.point(&p);
		}
	}

	fn polygon(&mut self, polygon: &Polygon<f64>) {
		self.tag(TAG_GEOMETRY_POLYGON);
		self.array(1 + polygon.interiors().len());
		for line in once(polygon.exterior()).chain(polygon.interiors()) {
			self.line(line);
		}
	}

	fn geometry(&mut self, g: &Geometry) {
		match g {
			Geometry::Point(v) => self.point(v),
			Geometry::Line(v) => self.line(v),
			Geometry::Polygon(v) => self.polygon(v),
			Geometry::MultiPoint(v) => {
				self.tag(TAG_GEOMETRY_MULTIPOINT);
				self.array(v.0.len());
				v.0.iter().for_each(|p| self.point(p));
			}
			Geometry::MultiLine(v) => {
				self.tag(TAG_GEOMETRY_MULTILINE);
				self.array(v.0.len());
				v.0.iter().for_each(|l| self.line(l));
			}
			Geometry::MultiPolygon(v) => {
				self.tag(TAG_GEOMETRY_MULTIPOLYGON);
				self.array(v.0.len());
				v.0.iter().for_each(|p| self.polygon(p));
			}
			Geometry::Collection(v) => {
				self.tag(TAG_GEOMETRY_COLLECTION);
				self.array(v.len());
				v.iter().for_each(|g| self.geometry(g));
			}
		}
	}

	fn value(&mut self, value: &Value) -> Result<(), RegexInCbor> {
		let v2 = self.v2;
		match value {
			Value::None => {
				self.tag(TAG_NONE);
				self.out.null();
			}
			Value::Null => self.out.null(),
			Value::Bool(v) => self.out.bool(*v),
			Value::Number(v) => self.number(v),
			Value::String(v) => self.text(v),
			Value::Duration(v) => self.duration(v.secs(), v.subsec_nanos()),
			Value::Datetime(v) => self.datetime(v.timestamp(), v.timestamp_subsec_nanos()),
			Value::Date(v) if v2 => {
				self.tag(TAG_DATE);
				self.int(v.days().into());
			}
			Value::Date(v) => {
				let at = if *v == Date::infinity() {
					Datetime::MAX_UTC
				} else if *v == Date::neg_infinity() {
					Datetime::MIN_UTC
				} else {
					Datetime::from((*v).into_inner().and_time(chrono::NaiveTime::MIN).and_utc())
				};
				self.datetime(at.timestamp(), at.timestamp_subsec_nanos());
			}
			Value::Time(v) if v2 => {
				self.tag(TAG_TIME);
				self.uint(v.nanos());
			}
			Value::Time(v) => {
				self.duration(v.nanos() / 1_000_000_000, (v.nanos() % 1_000_000_000) as u32)
			}
			Value::Timestamp(v) if v2 => {
				self.tag(TAG_TIMESTAMP);
				self.array(2);
				self.int(v.seconds());
				self.uint(v.nanos().into());
			}
			Value::Timestamp(v) => self.datetime(v.seconds(), v.nanos()),
			Value::Interval(v) if v2 => {
				self.tag(TAG_INTERVAL);
				self.array(3);
				self.int(v.months().into());
				self.int(v.days().into());
				self.int(v.micros());
			}
			Value::Interval(v) => self.text(&v.to_string()),
			Value::Uuid(v) => self.uuid(v),
			Value::Array(v) => return self.values(v.len(), v.iter()),
			Value::Object(v) => return self.object(v),
			Value::Bytes(v) => self.bytes(&v.0),
			Value::Table(v) => self.tagged_text(TAG_TABLE, v.as_str()),
			Value::RecordId(r) => {
				self.tag(TAG_RECORDID);
				self.array(2);
				self.text(r.table.as_str());
				return self.key(&r.key);
			}
			Value::Geometry(v) => self.geometry(v),
			Value::Range(r) => {
				self.tag(TAG_RANGE);
				self.array(2);
				self.bound(r.start(), Self::value)?;
				return self.bound(r.end(), Self::value);
			}
			Value::File(f) => {
				self.tag(TAG_FILE);
				self.array(2);
				self.text(&f.bucket);
				self.text(&f.key);
			}
			Value::Set(v) => {
				self.tag(TAG_SET);
				return self.values(v.len(), v.iter());
			}
			Value::Regex(v) if v2 => self.tagged_text(TAG_REGEX, v.as_str()),
			Value::Regex(_) => return Err(RegexInCbor),
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;
	use std::ops::Bound;
	use std::str::FromStr;

	use geo_types::{LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon};

	use super::super::read::tests::corpus;
	use super::super::{
		encode, encode_plain_or_v2, encode_v2, from_value, from_value_v2, write_cbor,
	};
	use crate::{
		Array, Date, Geometry, Interval, Number, Object, Range, RecordId, RecordIdKey,
		RecordIdKeyRange, Table, Time, Timestamp, Value,
	};

	/// The bytes `ciborium` writes for the item the conversion builds from `value`.
	fn through_ciborium(value: &Value, v2: bool) -> Option<Vec<u8>> {
		let item = match v2 {
			true => from_value_v2(value.clone()),
			false => from_value(value.clone()),
		}
		.ok()?;
		let mut out = Vec::new();
		ciborium::into_writer(&super::super::oracle::to_ciborium(item), &mut out).unwrap();
		Some(out)
	}

	fn extra() -> Vec<Value> {
		let line = |points: &[(f64, f64)]| LineString::from(points.to_vec());
		let square = line(&[(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 0.0)]);
		let hole = line(&[(1.0, 1.0), (2.0, 1.0), (1.0, 1.0)]);
		let polygon = Polygon::new(square.clone(), vec![hole.clone(), hole]);
		let record = |key| {
			Value::RecordId(RecordId {
				table: Table::new("t"),
				key,
			})
		};
		let int = |n| Value::Number(Number::Int(n));
		let mut values = vec![
			Value::Date(Date::from_days(19_000).unwrap()),
			Value::Date(Date::from_days(-1).unwrap()),
			Value::Date(Date::infinity()),
			Value::Date(Date::neg_infinity()),
			Value::Time(Time::from_nanos(0).unwrap()),
			Value::Time(Time::from_nanos(45_296_000_000_123).unwrap()),
			Value::Time(Time::from_nanos(7_000_000_000).unwrap()),
			Value::Timestamp(Timestamp::from_parts(1_700_000_000, 5).unwrap()),
			Value::Timestamp(Timestamp::from_parts(-5, 0).unwrap()),
			Value::Timestamp(Timestamp::infinity()),
			Value::Interval(Interval::new(14, -3, 1_500_000)),
			Value::Interval(Interval::ZERO),
			Value::Number(Number::BigDecimal(Box::new("1.50".parse().unwrap()))),
			Value::Number(Number::BigDecimal(Box::new("1e60".parse().unwrap()))),
			Value::Number(Number::U64(0)),
			Value::Number(Number::U64(i64::MAX as u64)),
			Value::Number(Number::U64(i64::MAX as u64 + 1)),
			Value::Number(Number::I8(5)),
			Value::Number(Number::F16(half::f16::NAN)),
			Value::Number(Number::F32(f32::NEG_INFINITY)),
			Value::Number(Number::Float(1e-310)),
			Value::Number(Number::Float(f64::from_bits(0x7ff8_0000_0000_0001))),
			Value::Number(Number::Decimal(rust_decimal::Decimal::from_str("-0.000").unwrap())),
			Value::String("x".repeat(255)),
			Value::String("x".repeat(256)),
			Value::String("x".repeat(70_000)),
			Value::Bytes(vec![7; 300].into()),
			Value::Array(Array::from((0..30).map(int).collect::<Vec<_>>())),
			Value::Object(Object::from(
				(0..300).map(|i| (format!("{i:04}"), int(i))).collect::<BTreeMap<_, _>>(),
			)),
			Value::Range(Box::new(Range::new(Bound::Unbounded, Bound::Unbounded))),
			Value::Range(Box::new(Range::new(
				Bound::Excluded(Value::None),
				Bound::Included(int(3)),
			))),
			record(RecordIdKey::Range(Box::new(RecordIdKeyRange {
				start: Bound::Included(RecordIdKey::Number(1)),
				end: Bound::Excluded(RecordIdKey::String("z".into())),
			}))),
			record(RecordIdKey::Range(Box::new(RecordIdKeyRange {
				start: Bound::Unbounded,
				end: Bound::Unbounded,
			}))),
			Value::Geometry(Geometry::Line(square.clone())),
			Value::Geometry(Geometry::Polygon(polygon.clone())),
			Value::Geometry(Geometry::MultiPoint(MultiPoint::from(vec![
				Point::new(0.1, 0.2),
				Point::new(f64::MAX, -0.0),
			]))),
			Value::Geometry(Geometry::MultiLine(MultiLineString::new(vec![square]))),
			Value::Geometry(Geometry::MultiPolygon(MultiPolygon::new(vec![polygon.clone()]))),
			Value::Geometry(Geometry::Collection(vec![
				Geometry::Point(Point::new(1.0, 2.0)),
				Geometry::Polygon(polygon),
				Geometry::Collection(vec![]),
			])),
		];
		values.push(Value::Array(Array::from(values.clone())));
		values
	}

	/// Each value is written as `ciborium` writes the conversion's item, in both formats.
	#[test]
	fn a_value_is_written_as_ciborium_writes_its_item() {
		for value in corpus().into_iter().chain(extra()) {
			for v2 in [false, true] {
				let direct = match v2 {
					true => encode_v2(value.clone()).ok(),
					false => encode(value.clone()).ok(),
				};
				assert_eq!(direct, through_ciborium(&value, v2), "v2 {v2}: {value:?}");
			}
		}
	}

	/// A value with no `cbor` form is refused there without touching the bytes written before
	/// it, and written in `cbor.2` by [`encode_plain_or_v2`].
	#[test]
	fn a_regex_is_refused_in_cbor_and_written_in_cbor_2() {
		let value = Value::Array(Array::from(vec![
			Value::String("x".into()),
			Value::Regex("^a$".parse().unwrap()),
		]));
		let mut out = vec![1, 2, 3];
		assert!(write_cbor(&value, &mut out).is_err());
		assert_eq!(out, [1, 2, 3]);
		assert_eq!(encode_plain_or_v2(&value), (encode_v2(value.clone()).unwrap(), true));
		let plain = Value::String("x".into());
		assert_eq!(encode_plain_or_v2(&plain), (encode(plain).unwrap(), false));
	}
}
