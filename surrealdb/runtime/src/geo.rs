//! The `geo::*` functions. `geo::area`, `geo::bearing`, `geo::centroid`,
//! `geo::distance` and `geo::hull` need the `geo` feature; without it they are
//! absent and `surrealdb-core` answers a call with an error naming the feature.
//! The hash and validity functions need no geometry algorithms.

#[cfg(feature = "geo")]
use anyhow::Result;
#[cfg(feature = "geo")]
use geo::algorithm::centroid::Centroid;
#[cfg(feature = "geo")]
use geo::algorithm::chamberlain_duquette_area::ChamberlainDuquetteArea;
#[cfg(feature = "geo")]
use geo::algorithm::concave_hull::ConcaveHullOptions;
#[cfg(feature = "geo")]
use geo::{Bearing, ConcaveHull, ConvexHull, Coord, CoordsIter, Distance, Haversine, MultiPoint};
#[cfg(feature = "geo")]
use surrealdb_expr::val::{Geometry, Value};
#[cfg(feature = "geo")]
use surrealdb_types::ToSql;

#[cfg(feature = "geo")]
use crate::args::Optional;

#[cfg(feature = "geo")]
pub fn area((arg,): (Geometry,)) -> Result<Value> {
	match arg {
		Geometry::Point(v) => Ok(v.chamberlain_duquette_unsigned_area().into()),
		Geometry::Line(v) => Ok(v.chamberlain_duquette_unsigned_area().into()),
		Geometry::Polygon(v) => Ok(v.chamberlain_duquette_unsigned_area().into()),
		Geometry::MultiPoint(v) => Ok(v.chamberlain_duquette_unsigned_area().into()),
		Geometry::MultiLine(v) => Ok(v.chamberlain_duquette_unsigned_area().into()),
		Geometry::MultiPolygon(v) => Ok(v.chamberlain_duquette_unsigned_area().into()),
		Geometry::Collection(v) => Ok(v
			.into_iter()
			.collect::<geo_types::Geometry<f64>>()
			.chamberlain_duquette_unsigned_area()
			.into()),
	}
}

#[cfg(feature = "geo")]
pub fn bearing((v, w): (Geometry, Geometry)) -> Result<Value> {
	Ok(match (v, w) {
		(Geometry::Point(v), Geometry::Point(w)) => {
			let bearing = Haversine.bearing(v, w);
			// Normalize bearing to [-180, 180] range for backward compatibility
			let normalized = if bearing > 180.0 {
				bearing - 360.0
			} else {
				bearing
			};
			normalized.into()
		}
		_ => Value::None,
	})
}

#[cfg(feature = "geo")]
pub fn centroid((arg,): (Geometry,)) -> Result<Value> {
	let centroid = match arg {
		Geometry::Point(v) => Some(v.centroid()),
		Geometry::Line(v) => v.centroid(),
		Geometry::Polygon(v) => v.centroid(),
		Geometry::MultiPoint(v) => v.centroid(),
		Geometry::MultiLine(v) => v.centroid(),
		Geometry::MultiPolygon(v) => v.centroid(),
		Geometry::Collection(v) => v.into_iter().collect::<geo_types::Geometry<f64>>().centroid(),
	};
	Ok(centroid.map(Into::into).unwrap_or(Value::None))
}

#[cfg(feature = "geo")]
pub fn distance((v, w): (Geometry, Geometry)) -> Result<Value> {
	Ok(match (v, w) {
		(Geometry::Point(v), Geometry::Point(w)) => Haversine.distance(v, w).into(),
		_ => Value::None,
	})
}

/// The hull of a set of points, as a polygon.
///
/// `points` is a geometry, a GeoJSON geometry object, or an array whose elements are each one of
/// those or an `[x, y]` pair. The hull is taken over the exterior coordinates of every geometry
/// (the vertices of a polygon's holes lie inside its exterior and never shape a hull), sorted and
/// deduplicated, so the answer does not depend on the order or repetition of the input.
///
/// `concavity` is in `[0, 1]`. Absent or `1`, the answer is the convex hull. Below `1` it is a
/// concave hull that tightens monotonically as `concavity` falls, `0` being the tightest: an edge
/// of length `l` is broken at an interior point within `l / k` of it, where
/// `k = concavity / (1 - concavity)`. Fewer than three distinct points, or points on one line,
/// give geo's degenerate polygon, whose area is zero. No point at all gives NONE, as
/// `geo::centroid` does.
#[cfg(feature = "geo")]
pub fn hull((points, Optional(concavity)): (Value, Optional<f64>)) -> Result<Value> {
	let concavity = match concavity {
		None => 1.0,
		Some(c) if (0.0..=1.0).contains(&c) => c,
		Some(c) => anyhow::bail!(surrealdb_expr::expr::Error::InvalidFunctionArguments {
			name: String::from("geo::hull"),
			message: format!(
				"Argument 2 was out of range. Expected a concavity between 0 and 1 but found `{c}`"
			),
		}),
	};
	let Some(mut coords) = hull_coords(&points) else {
		anyhow::bail!(surrealdb_expr::expr::Error::InvalidFunctionArguments {
			name: String::from("geo::hull"),
			message: format!(
				"Argument 1 was the wrong type. Expected `geometry | array<geometry>` but found `{}`",
				points.to_sql()
			),
		});
	};
	coords.sort_by(|a, b| a.x.total_cmp(&b.x).then(a.y.total_cmp(&b.y)));
	coords.dedup_by(|a, b| a.x.total_cmp(&b.x).is_eq() && a.y.total_cmp(&b.y).is_eq());
	if coords.is_empty() {
		return Ok(Value::None);
	}
	let polygon = if concavity >= 1.0 {
		MultiPoint::from(coords).convex_hull()
	} else {
		coords.concave_hull_with_options(ConcaveHullOptions {
			concavity: concavity / (1.0 - concavity),
			length_threshold: 0.0,
		})
	};
	Ok(Geometry::Polygon(polygon).into())
}

/// The exterior coordinates of `value` for [`hull`], or `None` where `value` is not a geometry, a
/// GeoJSON geometry object, or an array of those and `[x, y]` pairs.
#[cfg(feature = "geo")]
fn hull_coords(value: &Value) -> Option<Vec<Coord<f64>>> {
	fn push(geometry: Geometry, coords: &mut Vec<Coord<f64>>) {
		coords.extend(geo_types::Geometry::<f64>::from(geometry).exterior_coords_iter());
	}
	/// The geometry an element of the input is, where it is a geometry or a GeoJSON object.
	fn geometry_of(value: &Value) -> Option<Geometry> {
		if let Value::Geometry(g) = value {
			Some(g.clone())
		} else if let Value::Object(o) = value {
			Geometry::try_from_object(o)
		} else {
			None
		}
	}
	let mut coords = Vec::new();
	if let Value::Array(elements) = value {
		for element in elements.iter() {
			if let Value::Array(_) = element {
				coords.push(Geometry::array_to_point(element)?.0);
			} else {
				push(geometry_of(element)?, &mut coords);
			}
		}
	} else {
		push(geometry_of(value)?, &mut coords);
	}
	Some(coords)
}

pub mod hash {

	use anyhow::{Result, bail};
	use surrealdb_expr::expr::Error;
	use surrealdb_expr::val::{Geometry, Value};

	use crate::args::Optional;
	use crate::util::geo;

	pub fn encode((arg, Optional(len)): (Geometry, Optional<i64>)) -> Result<Value> {
		let len = match len {
			Some(len) if (1..=12).contains(&len) => len as usize,
			None => 12usize,
			_ => bail!(Error::InvalidFunctionArguments {
				name: String::from("geo::encode"),
				message: String::from(
					"The second argument must be an integer greater than 0 and less than or equal to 12."
				),
			}),
		};

		Ok(if let Geometry::Point(v) = arg {
			geo::encode(v, len).into()
		} else {
			Value::None
		})
	}

	pub fn decode((arg,): (Value,)) -> Result<Value> {
		if let Some(s) = arg.as_strand() {
			Ok(geo::decode(s).into())
		} else {
			Ok(Value::None)
		}
	}
}

pub mod is {
	use anyhow::Result;
	use surrealdb_expr::val::{Geometry, Value};

	pub fn valid((arg,): (Geometry,)) -> Result<Value> {
		Ok(arg.is_valid().into())
	}
}
