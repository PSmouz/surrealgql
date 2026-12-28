//! The parsed index-parameter clause of a DEFINE INDEX statement.
//!
//! Mirrors the catalog's `Index` with the COUNT condition held as a parsed
//! expression rather than canonical text; lowering to a definition renders it
//! through the catalog's stored-text funnel.

use common::fmt::EscapeKwFreeIdent;
use surrealdb_types::{SqlFormat, ToSql, write_sql};

use crate::expr::Cond;
use crate::expr::index::{DiskAnnParams, FullTextParams, HnswParams, Quantizer};

#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum Index {
	/// (Basic) non unique
	#[default]
	Idx,
	/// Unique index. A tuple holding `NONE` takes no part in uniqueness, and
	/// neither does one holding `NULL` unless `nulls_not_distinct`, in which
	/// case `NULL` collides as any other value does.
	Uniq {
		nulls_not_distinct: bool,
	},
	/// HNSW index for distance-based metrics
	Hnsw(HnswParams),
	/// Index with Full-Text search capabilities
	FullText(FullTextParams),
	/// Count index
	Count(Option<Cond>),
	/// DiskANN index for distance-based metrics
	DiskAnn(DiskAnnParams),
	/// Spatial geometry index (Hilbert-curve cell covering over the WGS84 `(lon, lat)` plane)
	Spatial,
}

impl ToSql for Index {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		match self {
			Self::Idx => {}
			Self::Uniq {
				nulls_not_distinct,
			} => {
				f.push_str("UNIQUE");
				if *nulls_not_distinct {
					f.push_str(" NULLS NOT DISTINCT");
				}
			}
			Self::Count(c) => {
				f.push_str("COUNT");
				if let Some(v) = c {
					write_sql!(f, fmt, " {}", v)
				}
			}
			Self::FullText(p) => {
				write_sql!(f, fmt, "FULLTEXT ANALYZER {} {}", EscapeKwFreeIdent(&p.az), p.sc);
				if p.hl {
					f.push_str(" HIGHLIGHTS")
				}
			}
			Self::Hnsw(p) => {
				write_sql!(
					f,
					fmt,
					"HNSW DIMENSION {} DIST {} TYPE {} EFC {} M {} M0 {} LM {}",
					p.dimension,
					p.distance,
					p.vector_type,
					p.ef_construction,
					p.m,
					p.m0,
					p.ml
				);
				if p.extend_candidates {
					f.push_str(" EXTEND_CANDIDATES")
				}
				if p.keep_pruned_connections {
					f.push_str(" KEEP_PRUNED_CONNECTIONS")
				}
				if p.use_hashed_vector {
					f.push_str(" HASHED_VECTOR")
				}
				if p.quantizer != Quantizer::None {
					f.push(' ');
					p.quantizer.fmt_sql(f, fmt);
				}
			}
			Self::DiskAnn(p) => {
				write_sql!(
					f,
					fmt,
					"DISKANN DIMENSION {} DIST {} TYPE {} DEGREE {} L_BUILD {} ALPHA {}",
					p.dimension,
					p.distance,
					p.vector_type,
					p.degree,
					p.l_build,
					p.alpha
				);
				if p.use_hashed_vector {
					f.push_str(" HASHED_VECTOR")
				}
				if p.quantizer != Quantizer::None {
					f.push(' ');
					p.quantizer.fmt_sql(f, fmt);
				}
			}
			Self::Spatial => f.push_str("SPATIAL"),
		}
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use crate::parser::{ParserConfig, ParserSettings, query_with_settings};

	/// Index parameters at the edges of their float range read back from the text
	/// they are written as.
	#[test]
	fn index_parameters_round_trip_through_to_sql() {
		let settings = || ParserSettings::all_features(&ParserConfig::default());
		for (src, expected) in [
			(
				"DEFINE INDEX i ON t FIELDS c FULLTEXT ANALYZER a BM25(1e30, -7.491563e26)",
				"BM25(1e30,-7.491563e26)",
			),
			("DEFINE INDEX i ON t FIELDS c FULLTEXT ANALYZER a BM25(1.2, 0.75)", "BM25(1.2,0.75)"),
			("DEFINE INDEX i ON t FIELDS c FULLTEXT ANALYZER a BM25(3, 1e-30)", "BM25(3,0."),
			(
				"DEFINE INDEX i ON t FIELDS c FULLTEXT ANALYZER a BM25(Infinity, -1e39)",
				"BM25(Infinity,-Infinity)",
			),
			("DEFINE INDEX i ON t FIELDS c HNSW DIMENSION 3 LM -Infinity", "LM -Infinity"),
			("DEFINE INDEX i ON t FIELDS c HNSW DIMENSION 3 LM -1e999", "LM -Infinity"),
			("DEFINE INDEX i ON t FIELDS c HNSW DIMENSION 3 LM 1e999", "LM Infinity"),
			(
				"DEFINE INDEX i ON t FIELDS c HNSW DIMENSION 3 DIST MINKOWSKI -Infinity",
				"MINKOWSKI -Infinity",
			),
			("DEFINE INDEX i ON t FIELDS c DISKANN DIMENSION 3 ALPHA -Infinity", "ALPHA -Infinity"),
		] {
			let parsed = query_with_settings(src, settings())
				.unwrap_or_else(|e| panic!("failed to parse `{src}`: {e}"));
			let sql = parsed.to_sql();
			assert!(sql.contains(expected), "`{src}` was written as `{sql}`");
			let reparsed = query_with_settings(&sql, settings())
				.unwrap_or_else(|e| panic!("failed to re-parse `{sql}`: {e}"));
			assert_eq!(reparsed, parsed, "AST mismatch after round-trip of `{src}`");
		}
	}
}
