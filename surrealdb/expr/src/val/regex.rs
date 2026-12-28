use std::cmp::Ordering;
use std::fmt::{self, Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::str;
use std::str::FromStr;
use std::sync::LazyLock;

use quick_cache::Weighter;
use quick_cache::sync::{Cache, GuardResult};
use revision::{
	BorrowedReader, DeserializeRevisioned, LeafWalker, Revisioned, SerializeRevisioned,
	SkipRevisioned, WalkRevisioned,
};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use storekey::{BorrowDecode, Encode};
use surrealdb_cnf::{REGEX_CACHE_SIZE, REGEX_SIZE_LIMIT};
use surrealdb_strand::Strand;
use surrealdb_types::regex_engine::{self, RegexError};
use surrealdb_types::{SqlFormat, ToSql};

pub const REGEX_TOKEN: &str = "$surrealdb::private::Regex";

#[derive(Clone)]
pub struct Regex(pub regex_engine::Regex);

// Stored as a revision-1 struct holding the pattern string: the `u16` revision
// then the pattern's length-prefixed bytes. Decoding compiles the pattern with
// the engine's default size limit, so a pattern this build cannot compile
// fails to decode.
impl Revisioned for Regex {
	fn revision() -> u16 {
		1
	}
}

impl SerializeRevisioned for Regex {
	fn serialize_revisioned<W: std::io::Write>(&self, w: &mut W) -> Result<(), revision::Error> {
		Self::revision().serialize_revisioned(w)?;
		self.0.as_str().serialize_revisioned(w)
	}
}

impl DeserializeRevisioned for Regex {
	fn deserialize_revisioned<R: std::io::Read>(r: &mut R) -> Result<Self, revision::Error> {
		match u16::deserialize_revisioned(r)? {
			1 => {
				// Strand reads a claimed length without allocating it up front.
				let s = Strand::deserialize_revisioned(r)?;
				regex_engine::compile(s.as_str(), None)
					.map(Self)
					.map_err(|e| revision::Error::Deserialize(format!("invalid regex: {e}")))
			}
			x => Err(revision::Error::Deserialize(format!(
				"Invalid revision `{x}` for type `Regex`"
			))),
		}
	}
}

impl SkipRevisioned for Regex {
	fn skip_revisioned<R: std::io::Read>(r: &mut R) -> Result<(), revision::Error> {
		u16::skip_revisioned(r)?;
		String::skip_revisioned(r)
	}

	#[inline]
	fn skip_revisioned_slice(
		reader: &mut revision::SliceReader<'_>,
	) -> Result<(), revision::Error> {
		u16::skip_revisioned_slice(reader)?;
		String::skip_revisioned_slice(reader)
	}
}

impl WalkRevisioned for Regex {
	type Walker<'r, R: BorrowedReader + 'r> = LeafWalker<'r, Regex, R>;

	fn walk_revisioned<'r, R: BorrowedReader>(
		reader: &'r mut R,
	) -> Result<Self::Walker<'r, R>, revision::Error> {
		Ok(LeafWalker::new(reader))
	}
}

impl Regex {
	// Deref would expose the engine's `as_str`, which wouldn't have the '/'
	// delimiters.
	pub fn inner(&self) -> &regex_engine::Regex {
		&self.0
	}

	/// Upper bound on the compiled automaton size in bytes.
	#[inline]
	pub fn compiled_bytes(&self) -> usize {
		self.0.compiled_bytes()
	}

	/// Total approximate heap footprint in bytes (pattern string plus compiled automaton).
	#[inline]
	pub fn heap_bytes(&self) -> usize {
		self.0.heap_bytes()
	}
}

/// Maximum total byte weight retained by [`REGEX_CACHE`] (64 MiB).
pub const REGEX_CACHE_MAX_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone)]
struct RegexWeighter;

impl Weighter<String, regex_engine::Regex> for RegexWeighter {
	fn weight(&self, key: &String, val: &regex_engine::Regex) -> u64 {
		val.heap_bytes().saturating_add(key.len()).max(1) as u64
	}
}

static REGEX_CACHE: LazyLock<Cache<String, regex_engine::Regex, RegexWeighter>> =
	LazyLock::new(|| {
		let items = (*REGEX_CACHE_SIZE).clamp(10, 100_000);
		Cache::with_weighter(items, REGEX_CACHE_MAX_BYTES, RegexWeighter)
	});

pub fn regex_new(str: &str) -> Result<regex_engine::Regex, RegexError> {
	match REGEX_CACHE.get_value_or_guard(str, None) {
		// A cached regex is shared, not compiled, so it is not charged to the parse budget.
		GuardResult::Value(v) => Ok(v),
		GuardResult::Guard(g) => {
			let re = regex_engine::compile(str, Some(*REGEX_SIZE_LIMIT))?;
			g.insert(re.clone()).ok();
			Ok(re)
		}
		GuardResult::Timeout => {
			warn!("Regex cache timeout");
			regex_engine::compile(str, Some(*REGEX_SIZE_LIMIT))
		}
	}
}

impl FromStr for Regex {
	type Err = RegexError;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		regex_new(&regex_engine::unescape_slashes(s)).map(Self)
	}
}

impl PartialEq for Regex {
	fn eq(&self, other: &Self) -> bool {
		let str_left = self.0.as_str();
		let str_right = other.0.as_str();
		str_left == str_right
	}
}

impl Eq for Regex {}

impl Ord for Regex {
	fn cmp(&self, other: &Self) -> Ordering {
		self.0.as_str().cmp(other.0.as_str())
	}
}

impl PartialOrd for Regex {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Hash for Regex {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.0.as_str().hash(state);
	}
}

impl Debug for Regex {
	fn fmt(&self, f: &mut Formatter) -> fmt::Result {
		Display::fmt(self, f)
	}
}

impl Display for Regex {
	fn fmt(&self, f: &mut Formatter) -> fmt::Result {
		std::fmt::Display::fmt(&self.0, f)
	}
}

impl ToSql for Regex {
	fn fmt_sql(&self, f: &mut String, _sql_fmt: SqlFormat) {
		f.reserve(self.0.as_str().len() + 2);
		let _ = regex_engine::fmt_sql(self.0.as_str(), f);
	}
}

impl From<regex_engine::Regex> for Regex {
	fn from(v: regex_engine::Regex) -> Self {
		Self(v)
	}
}

impl From<Regex> for regex_engine::Regex {
	fn from(v: Regex) -> Self {
		v.0
	}
}

impl From<surrealdb_types::Regex> for Regex {
	fn from(v: surrealdb_types::Regex) -> Self {
		Self(v.into_inner())
	}
}

impl From<Regex> for surrealdb_types::Regex {
	fn from(x: Regex) -> Self {
		surrealdb_types::Regex::from(x.0)
	}
}

impl Serialize for Regex {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_newtype_struct(REGEX_TOKEN, self.0.as_str())
	}
}

impl<'de> Deserialize<'de> for Regex {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct RegexNewtypeVisitor;

		impl<'de> Visitor<'de> for RegexNewtypeVisitor {
			type Value = Regex;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("a regex newtype")
			}

			fn visit_newtype_struct<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
			where
				D: Deserializer<'de>,
			{
				struct RegexVisitor;

				impl Visitor<'_> for RegexVisitor {
					type Value = Regex;

					fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
						formatter.write_str("a regex str")
					}

					fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
					where
						E: de::Error,
					{
						Regex::from_str(value)
							.map_err(|e| de::Error::custom(format_args!("invalid regex: {e}")))
					}
				}

				deserializer.deserialize_str(RegexVisitor)
			}
		}

		deserializer.deserialize_newtype_struct(REGEX_TOKEN, RegexNewtypeVisitor)
	}
}

impl<F> Encode<F> for Regex {
	fn encode<W: std::io::Write>(
		&self,
		_: &mut storekey::Writer<W>,
	) -> Result<(), storekey::EncodeError> {
		Err(storekey::EncodeError::message("Regex cannot be encoded"))
	}
}

impl<'de, F> BorrowDecode<'de, F> for Regex {
	fn borrow_decode(_: &mut storekey::BorrowReader<'de>) -> Result<Self, storekey::DecodeError> {
		Err(storekey::DecodeError::message("Regex cannot be decoded"))
	}
}

#[cfg(feature = "arbitrary")]
impl<'a> arbitrary::Arbitrary<'a> for Regex {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		surrealdb_types::Regex::arbitrary(u).map(Regex::from)
	}
}

#[cfg(test)]
mod tests {
	use revision::{SerializeRevisioned, SkipRevisioned};

	use super::{Regex, regex_new};

	#[test]
	fn slice_skip_agrees_with_reader_skip() {
		let regex = Regex(regex_new("^a+b$").unwrap());
		let mut bytes = Vec::new();
		regex.serialize_revisioned(&mut bytes).unwrap();
		assert_eq!(revision::skip_slice::<Regex>(&bytes).unwrap(), bytes.len());
		let cut = &bytes[..bytes.len() - 1];
		assert!(revision::skip_slice::<Regex>(cut).is_err());
		assert!(Regex::skip_revisioned(&mut &cut[..]).is_err());
	}

	#[test]
	fn regex_compile_limit() {
		match regex_new("^(a|b|c){1000000}") {
			Err(e) => {
				assert!(e.message().contains("size limit"), "{e}");
			}
			Ok(_) => panic!("regex should have failed"),
		}
	}

	#[test]
	fn regex_cache_evicts_by_compiled_byte_weight() {
		use super::{REGEX_CACHE, REGEX_CACHE_MAX_BYTES};

		// Compile 12 distinct ~10 MiB regexes outside a single-request budget (simulating
		// separate requests). A count-only 1,000-entry cache would retain all 12 (~120 MiB);
		// byte-weighting bounds total cached weight to REGEX_CACHE_MAX_BYTES (64 MiB).
		for i in 0..12 {
			let pattern = format!(r"\w{{207}}cache_{i}");
			let re = regex_new(&pattern).expect("single pattern compiles within 10 MiB limit");
			assert!(re.compiled_bytes() >= 4 << 20);
		}
		assert!(
			REGEX_CACHE.weight() <= REGEX_CACHE_MAX_BYTES,
			"cache weight {} exceeded max {}",
			REGEX_CACHE.weight(),
			REGEX_CACHE_MAX_BYTES
		);
		let retained =
			(0..12).filter(|i| REGEX_CACHE.get(&format!(r"\w{{207}}cache_{i}")).is_some()).count();
		assert!(
			retained <= 6,
			"expected at most 6 ~10 MiB entries retained in 64 MiB cache, found {retained}"
		);
	}

	#[test]
	fn parser_refuses_request_exceeding_per_parse_regex_budget() {
		// Single ~10 MiB regex in a query succeeds (and is not double-charged between
		// `is_regex` and lowering).
		let single_sql = r"RETURN /\w{207}single/;";
		assert!(
			crate::parser::parse(single_sql).is_ok(),
			"single expensive regex within limit should parse"
		);

		// A request with multiple expensive regexes exceeds the per-parse budget and is refused.
		let mut many_sql = String::from("RETURN [");
		for i in 0..10 {
			if i > 0 {
				many_sql.push_str(", ");
			}
			many_sql.push_str(&format!(r"/\w{{207}}q{i}/"));
		}
		many_sql.push_str("];");
		let err = crate::parser::parse(&many_sql)
			.expect_err("query with many expensive regexes must be refused");
		assert!(err.to_string().contains("size limit"), "{err}");

		// Value parser (`parser::value`) also enforces the per-parse budget.
		let val_input = r"[/\w{207}v0/, /\w{207}v1/, /\w{207}v2/]";
		let err = crate::parser::value(val_input)
			.expect_err("value with multiple expensive regexes must be refused");
		assert!(err.to_string().contains("size limit"), "{err}");
	}

	#[test]
	fn regex_literals_round_trip_through_to_sql_and_stored_definitions() {
		use revision::DeserializeRevisioned;
		use surrealdb_types::ToSql;

		let literals = [
			r"/x[\\\/]y/",
			r"/[\/]/",
			r"/[\\]/",
			r"/[\/\\]/",
			r"/[\\\\\/]/",
			r"/[^\\\/]/",
			r"/a\/b/",
			r"/a\\\/b/",
			r"/a\\[\/]b/",
			r"/[\\\x2F]/",
			r"/\/\//",
			r"/\\\//",
			"/(?x)a # \\/ comment\nb/",
		];

		for src in literals {
			let expr = crate::parser::expr(src).unwrap_or_else(|e| panic!("{src}: {e}"));
			let rendered = expr.to_sql();
			assert_eq!(rendered, src, "canonical rendering of {src}");

			let reparsed = crate::parser::expr_for_definition(&rendered)
				.unwrap_or_else(|e| panic!("expr_for_definition({rendered}): {e}"));
			assert_eq!(reparsed, expr, "expr round-trip for {src}");

			let block_src = format!("{{ RETURN {rendered}; }}");
			let block = crate::parser::block_for_definition(&block_src)
				.unwrap_or_else(|e| panic!("block_for_definition({block_src}): {e}"));
			assert_eq!(
				crate::parser::block_for_definition(&block.to_sql()).unwrap(),
				block,
				"block round-trip for {src}"
			);

			let val = crate::parser::value(src).unwrap_or_else(|e| panic!("value({src}): {e}"));
			assert_eq!(val.to_sql(), src, "public value ToSql for {src}");
			assert_eq!(crate::parser::value(&val.to_sql()).unwrap(), val);

			let crate::expr::Expr::Literal(crate::expr::Literal::Regex(ref re)) = expr else {
				panic!("expected regex literal for {src}");
			};
			let json = serde_json::to_string(re).unwrap();
			let from_json: Regex = serde_json::from_str(&json).unwrap();
			assert_eq!(&from_json, re, "serde round-trip for {src}");

			let mut rev = Vec::new();
			re.serialize_revisioned(&mut rev).unwrap();
			let from_rev = Regex::deserialize_revisioned(&mut &rev[..]).unwrap();
			assert_eq!(&from_rev, re, "revisioned round-trip for {src}");
		}
	}

	#[test]
	fn regex_with_escaped_backslash_and_slash_matches_expected_inputs() {
		let extract = |src: &str| {
			let expr = crate::parser::expr(src).unwrap();
			let crate::expr::Expr::Literal(crate::expr::Literal::Regex(r)) = expr else {
				panic!("expected regex literal, got {expr:?}");
			};
			r
		};

		let class_re = extract(r"/x[\\\/]y/");
		assert_eq!(class_re.inner().as_str(), r"x[\\/]y");
		assert!(class_re.inner().is_match(r"x\y"));
		assert!(class_re.inner().is_match("x/y"));
		assert!(!class_re.inner().is_match("xay"));

		let seq_re = extract(r"/a\\\/b/");
		assert_eq!(seq_re.inner().as_str(), r"a\\/b");
		assert!(seq_re.inner().is_match(r"a\/b"));
		assert!(!seq_re.inner().is_match("a/b"));
		assert!(!seq_re.inner().is_match(r"a\b"));
	}

	#[test]
	fn combinator_patterns_round_trip_through_to_sql() {
		use surrealdb_types::{ToSql, regex_engine};

		const ALPHABET: &[char] = &['a', '[', ']', '/', '\\'];
		let mut buf = String::new();

		fn visit(alphabet: &[char], max_len: usize, buf: &mut String, check: &mut dyn FnMut(&str)) {
			if !buf.is_empty() {
				check(buf);
			}
			if buf.len() == max_len {
				return;
			}
			for &c in alphabet {
				buf.push(c);
				visit(alphabet, max_len, buf, check);
				buf.pop();
			}
		}

		let mut checked = 0usize;
		visit(ALPHABET, 5, &mut buf, &mut |candidate| {
			if let Ok(re) = candidate.parse::<Regex>() {
				checked += 1;
				let sql = re.to_sql();
				let expr = crate::parser::expr_for_definition(&sql)
					.unwrap_or_else(|e| panic!("pattern {candidate:?} rendered {sql:?}: {e}"));
				assert_eq!(
					expr,
					crate::expr::Expr::Literal(crate::expr::Literal::Regex(re)),
					"round-trip mismatch for {candidate:?} ({sql:?})"
				);
			}
			if let Ok(raw) = regex_engine::compile(candidate, None) {
				let sql = Regex(raw).to_sql();
				crate::parser::expr_for_definition(&sql)
					.unwrap_or_else(|e| panic!("raw pattern {candidate:?} rendered {sql:?}: {e}"));
			}
		});
		assert!(checked > 100, "expected combinator sweep to exercise >100 valid patterns");

		// A `(?x)` pattern ending in a `#` comment with a trailing `\` renders as
		// a valid SurrealQL regex literal without escaping the closing `/`.
		let comment_backslash = Regex(regex_engine::compile("(?x)a # trail\\", None).unwrap());
		let sql = comment_backslash.to_sql();
		let parsed = crate::parser::expr_for_definition(&sql)
			.unwrap_or_else(|e| panic!("(?x) trailing backslash rendered {sql:?}: {e}"));
		let crate::expr::Expr::Literal(crate::expr::Literal::Regex(reparsed)) = parsed else {
			panic!("expected regex literal");
		};
		assert!(reparsed.inner().is_match("a"));
		assert!(!reparsed.inner().is_match("b"));
	}
}
