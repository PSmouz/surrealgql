//! The regular expression engine behind SurrealQL regex values and the
//! builtins that match against fixed patterns.
//!
//! With the `regex-unicode` feature (on by default) the engine is the `regex`
//! crate, with full Unicode support. Without it the engine is `regex-lite`,
//! which leaves out the Unicode tables. The two engines accept the same syntax
//! and match the same strings for every pattern `compile` accepts, except that
//! case-insensitive matching under `regex-lite` does not equate `k` with
//! U+212A KELVIN SIGN or `s` with U+017F LATIN SMALL LETTER LONG S.
//!
//! A pattern whose matches would otherwise differ is rejected by `compile`
//! under `regex-lite` with an error naming the `regex-unicode` feature, so a
//! stored pattern never silently matches differently. Rejected while Unicode
//! mode is on (the default, turned off with `(?-u)`):
//! - Unicode classes `\p{..}` and `\P{..}`;
//! - the Perl classes `\d`, `\D`, `\s`, `\S`, `\w` and `\W`, which are ASCII-only under
//!   `regex-lite`;
//! - the word boundaries `\b`, `\B`, `\<` and `\>`, which depend on `\w`;
//! - a cased non-ASCII character, literal or escaped, in a case-insensitive pattern.

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::HashMap;
use std::fmt;
use std::ops::Deref;
use std::sync::{LazyLock, Mutex};

pub use engine::{Captures, Match, Replacer};
#[cfg(feature = "regex-unicode")]
use regex as engine;
#[cfg(not(feature = "regex-unicode"))]
use regex_lite as engine;

/// Default maximum compiled size of a single regular expression (10 MiB).
pub const DEFAULT_SIZE_LIMIT: usize = 10 * 1024 * 1024;

/// Default maximum number of entries in the compiled regex cache.
pub const DEFAULT_CACHE_SIZE: usize = 1_000;

/// Maximum total byte weight retained by the compiled regex cache (64 MiB).
pub const DEFAULT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Size tiers probed during compilation, so each compiled [`Regex`] carries an upper bound on
/// its compiled automaton size: the smallest tier it compiles within. Past the last entry the
/// tiers keep doubling up to the size limit.
const SIZE_TIERS: &[usize] = &[
	2 << 10,   // 2 KiB (simple ASCII patterns)
	16 << 10,  // 16 KiB (small classes / `\d`)
	64 << 10,  // 64 KiB (Unicode `\w`, `\p{..}`)
	256 << 10, // 256 KiB
	1 << 20,   // 1 MiB
	4 << 20,   // 4 MiB
];

/// The tiers probed for a pattern compiled under `limit`: [`SIZE_TIERS`], then doubling, each
/// below `limit`, then `limit` itself. The sequence depends only on `limit`, so a pattern's
/// charge is the same however much of a request budget is left when it is compiled.
fn size_tiers(limit: usize) -> impl Iterator<Item = usize> {
	let last = SIZE_TIERS[SIZE_TIERS.len() - 1];
	SIZE_TIERS
		.iter()
		.copied()
		.chain(std::iter::successors(last.checked_mul(2), |t| t.checked_mul(2)))
		.take_while(move |&t| t < limit)
		.chain(std::iter::once(limit))
}

/// Returns the configured compiled regex size limit (`SURREAL_REGEX_SIZE_LIMIT`,
/// defaulting to [`DEFAULT_SIZE_LIMIT`]).
///
/// The same value bounds the regexes compiled in one decode or parse scope together (see
/// [`with_decode_budget`]). Values held in the datastore are read with the engine default
/// instead, so they stay readable after this is lowered; a regex in SurrealQL text, such as an
/// imported export, is held to this limit.
pub fn configured_size_limit() -> usize {
	static LIMIT: LazyLock<usize> = LazyLock::new(|| {
		std::env::var("SURREAL_REGEX_SIZE_LIMIT")
			.ok()
			.and_then(|s| s.parse::<usize>().ok())
			.unwrap_or(DEFAULT_SIZE_LIMIT)
	});
	*LIMIT
}

/// Returns the configured compiled regex cache entry capacity (`SURREAL_REGEX_CACHE_SIZE`,
/// defaulting to [`DEFAULT_CACHE_SIZE`], clamped to `10..=100_000`).
pub fn configured_cache_size() -> usize {
	static SIZE: LazyLock<usize> = LazyLock::new(|| {
		std::env::var("SURREAL_REGEX_CACHE_SIZE")
			.ok()
			.and_then(|s| s.parse::<usize>().ok())
			.unwrap_or(DEFAULT_CACHE_SIZE)
			.clamp(10, 100_000)
	});
	*SIZE
}

/// A compiled regular expression paired with the upper bound on its compiled
/// automaton size in bytes.
#[derive(Clone, Debug)]
pub struct Regex {
	inner: engine::Regex,
	compiled_bytes: usize,
}

impl Regex {
	/// Compiles `pattern` with the engine's default size limit, for patterns fixed in the source.
	/// A pattern from a client or a query goes through [`compile_cached`], which applies
	/// [`configured_size_limit`].
	#[inline]
	pub fn new(pattern: &str) -> Result<Self, RegexError> {
		compile(pattern, None)
	}

	/// Upper bound on the compiled automaton size in bytes.
	#[inline]
	pub fn compiled_bytes(&self) -> usize {
		self.compiled_bytes
	}

	/// Total approximate heap footprint in bytes (pattern string plus compiled automaton).
	#[inline]
	pub fn heap_bytes(&self) -> usize {
		self.inner.as_str().len().saturating_add(self.compiled_bytes)
	}

	/// Returns the original string of this regex.
	#[inline]
	pub fn as_str(&self) -> &str {
		self.inner.as_str()
	}
}

impl Deref for Regex {
	type Target = engine::Regex;

	#[inline]
	fn deref(&self) -> &Self::Target {
		&self.inner
	}
}

impl fmt::Display for Regex {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		fmt::Display::fmt(&self.inner, f)
	}
}

/// An error compiling a regular expression.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegexError(String);

impl RegexError {
	/// The error message.
	pub fn message(&self) -> &str {
		&self.0
	}
}

impl fmt::Display for RegexError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(&self.0)
	}
}

impl std::error::Error for RegexError {}

#[derive(Clone, Copy, Debug)]
struct DecodeBudget {
	remaining_bytes: usize,
	max_bytes: usize,
	exceeded: bool,
}

std::thread_local! {
	static DECODE_BUDGET: Cell<Option<DecodeBudget>> = const { Cell::new(None) };
}

/// Runs `f` under a regex compilation budget of [`configured_size_limit`] bytes, for one
/// request decode or one parse.
///
/// Each fresh compilation in `f` is charged its size tier; a regex taken from the cache is
/// shared, not compiled, and is not charged. A compilation that would exceed what is left
/// fails, and so does every later one in the scope. Nested calls share the outermost budget.
/// Outside any scope only the per-regex size limit applies.
pub fn with_decode_budget<T>(f: impl FnOnce() -> T) -> T {
	with_custom_decode_budget(configured_size_limit(), f)
}

/// Runs `f` under a regex compilation budget of `max_bytes` compiled bytes, as
/// [`with_decode_budget`].
pub fn with_custom_decode_budget<T>(max_bytes: usize, f: impl FnOnce() -> T) -> T {
	struct ResetGuard(bool);
	impl Drop for ResetGuard {
		fn drop(&mut self) {
			if self.0 {
				DECODE_BUDGET.with(|b| b.set(None));
			}
		}
	}
	let entered = DECODE_BUDGET.with(|b| {
		if b.get().is_none() {
			b.set(Some(DecodeBudget {
				remaining_bytes: max_bytes,
				max_bytes,
				exceeded: false,
			}));
			true
		} else {
			false
		}
	});
	let _guard = ResetGuard(entered);
	f()
}

/// Opaque snapshot of the active decode/parse regex budget on this thread.
#[derive(Clone, Copy, Debug)]
pub struct DecodeBudgetSnapshot(Option<DecodeBudget>);

/// Captures the current decode/parse regex budget state so a speculative pass
/// that is discarded for a non-budget reason (such as falling back from the
/// fast CBOR reader on a shaped block tag) can roll back its charges.
pub fn save_decode_budget() -> DecodeBudgetSnapshot {
	DecodeBudgetSnapshot(DECODE_BUDGET.with(|b| b.get()))
}

/// Restores a previously captured budget snapshot unless the budget was
/// exceeded during the speculative pass.
pub fn restore_decode_budget(snapshot: DecodeBudgetSnapshot) {
	DECODE_BUDGET.with(|b| {
		if !b.get().is_some_and(|budget| budget.exceeded) {
			b.set(snapshot.0);
		}
	});
}

/// Returns whether the active decode/parse regex budget on this thread has been exceeded.
pub fn decode_budget_exceeded() -> bool {
	DECODE_BUDGET.with(|b| b.get().is_some_and(|budget| budget.exceeded))
}

/// Charges `compiled_bytes` against the active decode/parse regex budget on this thread, if any.
pub fn charge_decode_budget(compiled_bytes: usize) -> Result<(), RegexError> {
	DECODE_BUDGET.with(|b| {
		let Some(mut budget) = b.get() else {
			return Ok(());
		};
		if compiled_bytes > budget.remaining_bytes {
			budget.exceeded = true;
			budget.remaining_bytes = 0;
			b.set(Some(budget));
			return Err(RegexError(format!(
				"Compiled regex exceeds per-request size limit of {} bytes.",
				budget.max_bytes
			)));
		}
		budget.remaining_bytes -= compiled_bytes;
		b.set(Some(budget));
		Ok(())
	})
}

#[inline]
fn is_size_limit_error(err: &engine::Error) -> bool {
	#[cfg(feature = "regex-unicode")]
	{
		matches!(err, engine::Error::CompiledTooBig(_))
	}
	#[cfg(not(feature = "regex-unicode"))]
	{
		err.to_string().contains("size limit")
	}
}

/// Unescapes SurrealQL `\/` slash escapes in `pattern` while preserving `\\`
/// pairs, so an escaped backslash before `/` (`\\/`) remains `\\/`.
pub fn unescape_slashes(pattern: &str) -> Cow<'_, str> {
	if !pattern.contains("\\/") {
		return Cow::Borrowed(pattern);
	}
	let mut out = String::with_capacity(pattern.len());
	let mut chars = pattern.chars();
	while let Some(c) = chars.next() {
		if c != '\\' {
			out.push(c);
			continue;
		}
		match chars.next() {
			Some('/') => out.push('/'),
			Some(x) => {
				out.push('\\');
				out.push(x);
			}
			None => out.push('\\'),
		}
	}
	Cow::Owned(out)
}

/// Writes `pattern` as a `/.../` SurrealQL regex literal.
///
/// Every unescaped `/` (one preceded by an even number of `\`) is written as
/// `\/` so the SurrealQL lexer does not end the literal early, while an
/// already-escaped `\/` is written as a single `\/`.
pub fn fmt_sql<W: fmt::Write>(pattern: &str, mut out: W) -> fmt::Result {
	out.write_char('/')?;
	let mut chars = pattern.chars();
	while let Some(c) = chars.next() {
		match c {
			'/' => out.write_str("\\/")?,
			'\\' => match chars.next() {
				Some('/') => out.write_str("\\/")?,
				Some(x) => {
					out.write_char('\\')?;
					out.write_char(x)?;
				}
				// A compiled regex ends in an odd backslash only inside a `(?x)`
				// `#` comment; doubling it keeps the closing `/` unescaped.
				None => out.write_str("\\\\")?,
			},
			_ => out.write_char(c)?,
		}
	}
	out.write_char('/')
}

/// Compiles `pattern`, failing if the compiled program would exceed
/// `size_limit` bytes (the engine's default limit when `None`) or the active
/// per-request decode/parse budget.
pub fn compile(pattern: &str, size_limit: Option<usize>) -> Result<Regex, RegexError> {
	#[cfg(not(feature = "regex-unicode"))]
	check_portable(pattern)?;

	let limit = size_limit.unwrap_or(DEFAULT_SIZE_LIMIT);
	let budget = DECODE_BUDGET.with(|b| b.get());
	if let Some(mut budget) = budget
		&& budget.remaining_bytes == 0
	{
		budget.exceeded = true;
		DECODE_BUDGET.with(|b| b.set(Some(budget)));
		return Err(budget_exceeded(budget));
	}
	for tier in size_tiers(limit) {
		// A tier past what the budget has left would be charged more than that, so the
		// pattern is refused without compiling it.
		if let Some(mut budget) = budget
			&& tier.max(pattern.len()) > budget.remaining_bytes
		{
			budget.exceeded = true;
			budget.remaining_bytes = 0;
			DECODE_BUDGET.with(|b| b.set(Some(budget)));
			return Err(budget_exceeded(budget));
		}
		let mut builder = engine::RegexBuilder::new(pattern);
		builder.size_limit(tier);
		match builder.build() {
			Ok(inner) => {
				let compiled_bytes = tier.max(pattern.len());
				charge_decode_budget(compiled_bytes)?;
				return Ok(Regex {
					inner,
					compiled_bytes,
				});
			}
			Err(e) if is_size_limit_error(&e) && tier < limit => continue,
			Err(e) => return Err(RegexError(e.to_string())),
		}
	}
	// `size_tiers` always ends with `limit`, whose failure returns above.
	Err(RegexError(format!("Compiled regex exceeds size limit of {limit} bytes.")))
}

fn budget_exceeded(budget: DecodeBudget) -> RegexError {
	RegexError(format!(
		"Compiled regex exceeds per-request size limit of {} bytes.",
		budget.max_bytes
	))
}

const NONE: usize = usize::MAX;

struct CacheNode {
	key: Box<str>,
	regex: Regex,
	weight: usize,
	prev: usize,
	next: usize,
}

struct RegexCache {
	map: HashMap<Box<str>, usize>,
	nodes: Vec<CacheNode>,
	free: Vec<usize>,
	head: usize,
	tail: usize,
	weight: usize,
	max_entries: usize,
	max_bytes: usize,
}

impl RegexCache {
	fn new(max_entries: usize, max_bytes: usize) -> Self {
		Self {
			map: HashMap::new(),
			nodes: Vec::new(),
			free: Vec::new(),
			head: NONE,
			tail: NONE,
			weight: 0,
			max_entries,
			max_bytes,
		}
	}

	fn detach(&mut self, idx: usize) {
		let prev = self.nodes[idx].prev;
		let next = self.nodes[idx].next;
		if prev != NONE {
			self.nodes[prev].next = next;
		} else {
			self.head = next;
		}
		if next != NONE {
			self.nodes[next].prev = prev;
		} else {
			self.tail = prev;
		}
		self.nodes[idx].prev = NONE;
		self.nodes[idx].next = NONE;
	}

	fn attach_front(&mut self, idx: usize) {
		self.nodes[idx].prev = NONE;
		self.nodes[idx].next = self.head;
		if self.head != NONE {
			self.nodes[self.head].prev = idx;
		} else {
			self.tail = idx;
		}
		self.head = idx;
	}

	fn evict_lru(&mut self) -> bool {
		let idx = self.tail;
		if idx == NONE {
			return false;
		}
		self.detach(idx);
		let weight = self.nodes[idx].weight;
		self.weight = self.weight.saturating_sub(weight);
		self.map.remove(self.nodes[idx].key.as_ref());
		self.free.push(idx);
		true
	}

	fn get(&mut self, pattern: &str) -> Option<Regex> {
		let &idx = self.map.get(pattern)?;
		if self.head != idx {
			self.detach(idx);
			self.attach_front(idx);
		}
		Some(self.nodes[idx].regex.clone())
	}

	fn insert(&mut self, pattern: &str, regex: Regex) {
		let entry_weight = regex.heap_bytes().saturating_add(pattern.len()).max(1);
		if entry_weight > self.max_bytes || self.max_entries == 0 {
			return;
		}
		if let Some(&idx) = self.map.get(pattern) {
			self.weight = self.weight.saturating_sub(self.nodes[idx].weight);
			self.nodes[idx].regex = regex;
			self.nodes[idx].weight = entry_weight;
			self.weight = self.weight.saturating_add(entry_weight);
			if self.head != idx {
				self.detach(idx);
				self.attach_front(idx);
			}
			while self.weight > self.max_bytes && self.tail != idx {
				if !self.evict_lru() {
					break;
				}
			}
			return;
		}
		while (self.map.len() >= self.max_entries
			|| self.weight.saturating_add(entry_weight) > self.max_bytes)
			&& self.evict_lru()
		{}
		let key: Box<str> = pattern.into();
		let node = CacheNode {
			key: key.clone(),
			regex,
			weight: entry_weight,
			prev: NONE,
			next: NONE,
		};
		let idx = if let Some(free_idx) = self.free.pop() {
			self.nodes[free_idx] = node;
			free_idx
		} else {
			let idx = self.nodes.len();
			self.nodes.push(node);
			idx
		};
		self.map.insert(key, idx);
		self.weight = self.weight.saturating_add(entry_weight);
		self.attach_front(idx);
	}
}

static REGEX_CACHE: LazyLock<Mutex<RegexCache>> =
	LazyLock::new(|| Mutex::new(RegexCache::new(configured_cache_size(), DEFAULT_CACHE_MAX_BYTES)));

/// Compiles `pattern` or retrieves it from the process-wide byte-weighted regex
/// cache, enforcing `size_limit` (`configured_size_limit()` when `None`). A fresh
/// compilation is charged to the active decode/parse budget; a cache hit shares the
/// compiled regex and is not charged.
pub fn compile_cached(pattern: &str, size_limit: Option<usize>) -> Result<Regex, RegexError> {
	let limit = size_limit.unwrap_or_else(configured_size_limit);
	if let Ok(mut cache) = REGEX_CACHE.lock()
		&& let Some(cached) = cache.get(pattern)
		&& cached.compiled_bytes() <= limit
	{
		return Ok(cached);
	}
	let compiled = compile(pattern, Some(limit))?;
	if let Ok(mut cache) = REGEX_CACHE.lock() {
		cache.insert(pattern, compiled.clone());
	}
	Ok(compiled)
}

/// Whether this build matches with full Unicode support.
pub const UNICODE: bool = cfg!(feature = "regex-unicode");

#[cfg_attr(feature = "regex-unicode", allow(dead_code))]
fn unsupported(what: &str) -> RegexError {
	RegexError(format!(
		"{what} requires full Unicode regex support, which this build was compiled without (the `regex-unicode` feature)"
	))
}

/// Rejects a pattern whose matches under `regex-lite` could differ from those
/// under the `regex` crate. Syntax errors are left to the engine.
#[cfg_attr(feature = "regex-unicode", allow(dead_code))]
fn check_portable(pattern: &str) -> Result<(), RegexError> {
	#[derive(Clone, Copy)]
	struct Flags {
		unicode: bool,
		case_insensitive: bool,
		ignore_whitespace: bool,
	}

	// A character that a case-insensitive Unicode match equates with another.
	fn is_cased(c: char) -> bool {
		!c.is_ascii()
			&& (c.is_lowercase()
				|| c.is_uppercase()
				|| c.to_lowercase().ne(std::iter::once(c))
				|| c.to_uppercase().ne(std::iter::once(c)))
	}

	fn check_literal(c: char, flags: Flags) -> Result<(), RegexError> {
		if flags.unicode && flags.case_insensitive && is_cased(c) {
			return Err(unsupported(&format!(
				"case-insensitive matching of the non-ASCII character {c:?}"
			)));
		}
		Ok(())
	}

	let chars: Vec<char> = pattern.chars().collect();
	let mut flags = Flags {
		unicode: true,
		case_insensitive: false,
		ignore_whitespace: false,
	};
	let mut groups: Vec<Flags> = Vec::new();
	// Nesting depth of character classes; 0 outside any class.
	let mut class_depth = 0usize;
	let mut i = 0;
	while i < chars.len() {
		let c = chars[i];
		i += 1;
		match c {
			'\\' => {
				let Some(&e) = chars.get(i) else {
					break;
				};
				i += 1;
				match e {
					'p' | 'P' => return Err(unsupported(&format!("the Unicode class `\\{e}`"))),
					'd' | 'D' | 's' | 'S' | 'w' | 'W' | 'b' | 'B' | '<' | '>' if flags.unicode => {
						return Err(unsupported(&format!(
							"`\\{e}`, which is Unicode-aware unless written under `(?-u)`,"
						)));
					}
					'x' | 'u' | 'U' => {
						// `\x7F`, `\u007F`, `\U0000007F` or `\x{7F}`.
						let digits: String = if chars.get(i) == Some(&'{') {
							let end = chars[i..].iter().position(|&c| c == '}').map(|p| i + p);
							let Some(end) = end else {
								break;
							};
							let s = chars[i + 1..end].iter().collect();
							i = end + 1;
							s
						} else {
							let n = match e {
								'x' => 2,
								'u' => 4,
								_ => 8,
							};
							let end = (i + n).min(chars.len());
							let s = chars[i..end].iter().collect();
							i = end;
							s
						};
						if let Some(c) =
							u32::from_str_radix(&digits, 16).ok().and_then(char::from_u32)
						{
							check_literal(c, flags)?;
						}
					}
					_ => {}
				}
			}
			'[' if class_depth > 0 && chars.get(i) == Some(&':') => {
				// A POSIX class such as `[:alpha:]`, which is ASCII-only in both engines.
				match chars[i..].windows(2).position(|w| w == [':', ']']) {
					Some(p) => i += p + 2,
					None => class_depth += 1,
				}
			}
			'[' => {
				class_depth += 1;
				if chars.get(i) == Some(&'^') {
					i += 1;
				}
				// A `]` first in a class is a literal.
				if chars.get(i) == Some(&']') {
					i += 1;
				}
			}
			']' if class_depth > 0 => class_depth -= 1,
			_ if class_depth > 0 => check_literal(c, flags)?,
			'(' => {
				if chars.get(i) != Some(&'?') {
					groups.push(flags);
					continue;
				}
				// `(?flags)`, `(?flags:...)`, or a named or non-capturing group.
				let start = i + 1;
				let mut j = start;
				let mut negate = false;
				let mut next = flags;
				while let Some(&f) = chars.get(j) {
					match f {
						'-' => negate = true,
						'u' => next.unicode = !negate,
						'i' => next.case_insensitive = !negate,
						'x' => next.ignore_whitespace = !negate,
						'm' | 's' | 'U' | 'R' => {}
						_ => break,
					}
					j += 1;
				}
				match chars.get(j) {
					Some(')') if j > start => {
						flags = next;
						i = j + 1;
					}
					Some(':') => {
						groups.push(flags);
						flags = next;
						i = j + 1;
					}
					_ => groups.push(flags),
				}
			}
			')' => {
				if let Some(outer) = groups.pop() {
					flags = outer;
				}
			}
			'#' if flags.ignore_whitespace => {
				while i < chars.len() && chars[i] != '\n' {
					i += 1;
				}
			}
			_ => check_literal(c, flags)?,
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	const PORTABLE: &[&str] = &[
		"^[a-z0-9_]+$",
		"(?i)hello",
		"(?i)HeLLo [a-z]+",
		"[[:alpha:]]+",
		"(?-u:\\w+)",
		"(?-u)\\bfoo\\b",
		"caf\u{e9}",
		"\\x41\\.\\*",
		"(?i)[0-9]+\u{2192}",
		"(?x) a # \\d in a comment\n b",
		"(?P<year>[0-9]{4})-(?:[0-9]{2})",
		"[^\u{3b2}]",
	];

	const UNICODE_ONLY: &[&str] = &[
		"\\d+",
		"\\w",
		"[\\s,]",
		"\\bword\\b",
		"\\p{Greek}",
		"\\PL",
		"(?i)stra\u{df}e",
		"(?i:\\x{e9})",
		"(?i)[\u{e0}-\u{ff}]",
		"(?-u:a)\\d",
		"(?-u)(?u)\\d",
	];

	const HAYSTACKS: &[&str] = &[
		"",
		"hello world",
		"HELLO",
		"caf\u{e9} CAF\u{c9}",
		"1999-12 \u{663}\u{664}",
		"foo_bar foo\u{e9}bar",
		"\u{3b1}\u{3b2}\u{3b3} \u{2192} 42",
		"a b\nab",
	];

	#[test]
	fn check_accepts_portable_patterns() {
		for p in PORTABLE {
			check_portable(p).unwrap_or_else(|e| panic!("{p}: {e}"));
			let re = compile(p, None).unwrap_or_else(|e| panic!("{p}: {e}"));
			assert_eq!(re.as_str(), *p);
		}
	}

	#[test]
	fn check_rejects_unicode_patterns() {
		for p in UNICODE_ONLY {
			let e = check_portable(p).expect_err(p);
			assert!(e.message().contains("regex-unicode"), "{p}: {e}");
			// Rejected exactly when the build lacks Unicode support.
			assert_eq!(compile(p, None).is_ok(), UNICODE, "{p}");
		}
	}

	/// Every pattern the check accepts matches the same spans in both engines.
	#[test]
	fn portable_patterns_match_alike() {
		for p in PORTABLE {
			let full = regex::Regex::new(p).unwrap();
			let lite = regex_lite::Regex::new(p).unwrap();
			for h in HAYSTACKS {
				let a: Vec<_> = full.find_iter(h).map(|m| m.range()).collect();
				let b: Vec<_> = lite.find_iter(h).map(|m| m.range()).collect();
				assert_eq!(a, b, "{p} on {h:?}");
			}
		}
	}

	/// A stored pattern this build cannot match alike fails to decode.
	#[test]
	fn decoding_follows_the_build() {
		let r = serde_json::from_str::<crate::Regex>(r#""\\d+""#);
		assert_eq!(r.is_ok(), UNICODE);
		match r {
			Ok(re) => assert!(re.is_match("\u{663}")),
			Err(e) => assert!(e.to_string().contains("regex-unicode"), "{e}"),
		}
	}

	#[test]
	fn reports_syntax_errors() {
		assert!(compile("(unclosed", None).is_err());
		assert!(compile("^(a|b|c){1000000}", Some(10 << 20)).is_err());
	}

	#[test]
	#[cfg(feature = "regex-unicode")]
	fn decode_budget_refuses_expensive_regex_flood_across_wire_decoders() {
		// Each `\w{207}N` pattern compiles to ~10 MiB. A single pattern fits within the
		// 10 MiB limit, while a request carrying multiple expensive patterns is refused once
		// the per-decode budget is exhausted. The CBOR decoders take the budget their caller
		// opens; the FlatBuffers and Protobuf decoders open their own.
		let single = compile(r"\w{207}0", None).expect("single expensive regex fits limit");
		assert_eq!(single.compiled_bytes(), DEFAULT_SIZE_LIMIT);

		let small = compile("^a+b$", None).expect("small regex");
		assert_eq!(small.compiled_bytes(), 2 << 10);

		let patterns: Vec<String> = (0..10).map(|i| format!(r"\w{{207}}{i}")).collect();

		// 1. CBOR (cbor.2 tag 193)
		{
			use ciborium::Value as CborValue;
			let cbor_items: Vec<CborValue> = patterns
				.iter()
				.map(|p| {
					CborValue::Tag(crate::cbor::TAG_REGEX, Box::new(CborValue::Text(p.clone())))
				})
				.collect();
			let mut bytes = Vec::new();
			ciborium::into_writer(&CborValue::Array(cbor_items), &mut bytes).unwrap();

			let err = with_decode_budget(|| crate::cbor::decode_v2(&bytes, 64, None))
				.expect_err("CBOR decode_v2 should refuse expensive regex flood");
			assert!(err.to_string().contains("size limit"), "{err}");

			let (tree, _) = surrealdb_cbor::parse(&bytes, 64).unwrap();
			let err = with_decode_budget(|| crate::cbor::to_value_v2(tree, None))
				.expect_err("CBOR to_value_v2 should refuse expensive regex flood");
			assert!(err.to_string().contains("size limit"), "{err}");
		}

		// 2. Flatbuffers
		{
			let mut fbb = ::flatbuffers::FlatBufferBuilder::new();
			let mut offsets = Vec::with_capacity(patterns.len());
			for p in &patterns {
				let s = fbb.create_string(p);
				let str_val = surrealdb_protocol::fb::v1::StringValue::create(
					&mut fbb,
					&surrealdb_protocol::fb::v1::StringValueArgs {
						value: Some(s),
					},
				);
				let val = surrealdb_protocol::fb::v1::Value::create(
					&mut fbb,
					&surrealdb_protocol::fb::v1::ValueArgs {
						value_type: surrealdb_protocol::fb::v1::ValueType::Regex,
						value: Some(str_val.as_union_value()),
					},
				);
				offsets.push(val);
			}
			let vec = fbb.create_vector(&offsets);
			let arr = surrealdb_protocol::fb::v1::Array::create(
				&mut fbb,
				&surrealdb_protocol::fb::v1::ArrayArgs {
					values: Some(vec),
				},
			);
			let root = surrealdb_protocol::fb::v1::Value::create(
				&mut fbb,
				&surrealdb_protocol::fb::v1::ValueArgs {
					value_type: surrealdb_protocol::fb::v1::ValueType::Array,
					value: Some(arr.as_union_value()),
				},
			);
			fbb.finish(root, None);
			let bytes = fbb.finished_data();
			let err = crate::flatbuffers::decode::<crate::Value>(bytes)
				.expect_err("FlatBuffers decode should refuse expensive regex flood");
			assert!(format!("{err:#}").contains("size limit"), "{err:#}");
		}

		// 3. Protobuf
		#[cfg(feature = "proto")]
		{
			use prost::Message;
			use surrealdb_protocol::proto::v1 as proto;
			use surrealdb_protocol::proto::v1::value::Value as ValueInner;

			let proto_val = proto::Value {
				value: Some(ValueInner::Array(proto::Array {
					values: patterns
						.iter()
						.map(|p| proto::Value {
							value: Some(ValueInner::Regex(p.clone())),
						})
						.collect(),
				})),
			};
			let bytes = proto_val.encode_to_vec();
			let err = crate::proto::decode(&bytes)
				.expect_err("Protobuf decode should refuse expensive regex flood");
			assert!(err.to_string().contains("size limit"), "{err}");
		}
	}

	#[test]
	#[cfg(feature = "regex-unicode")]
	fn cbor_tag_193_caches_compiled_regexes_without_charging_hits() {
		use ciborium::Value as CborValue;

		let tagged = |p: &str| {
			CborValue::Tag(crate::cbor::TAG_REGEX, Box::new(CborValue::Text(p.to_owned())))
		};
		let encode = |v: &CborValue| {
			let mut bytes = Vec::new();
			ciborium::into_writer(v, &mut bytes).unwrap();
			bytes
		};

		// 1. Repeated tag-193 decodes reuse the cached compiled automaton across both the fast
		//    reader (`decode_v2`) and tree conversion (`to_value_v2`).
		let pattern = "^cached_tag_193_[a-z0-9]+$";
		let item = tagged(pattern);
		let bytes = encode(&item);

		let crate::Value::Regex(r1) = crate::cbor::decode_v2(&bytes, 64, None).unwrap() else {
			panic!("expected regex");
		};
		let crate::Value::Regex(r2) = crate::cbor::decode_v2(&bytes, 64, None).unwrap() else {
			panic!("expected regex");
		};
		let (tree, _) = surrealdb_cbor::parse(&bytes, 64).unwrap();
		let crate::Value::Regex(r3) = crate::cbor::to_value_v2(tree, None).unwrap() else {
			panic!("expected regex");
		};
		assert_eq!(r1.as_str().as_ptr(), r2.as_str().as_ptr());
		assert_eq!(r1.as_str().as_ptr(), r3.as_str().as_ptr());

		// 2. A cache hit is not charged: 300 copies of one pattern decode under a budget that holds
		//    a single fresh compilation of it.
		let copies = encode(&CborValue::Array(vec![tagged("^uncharged_hit_[0-9]+$"); 300]));
		let value =
			with_custom_decode_budget(2 << 10, || crate::cbor::decode_v2(&copies, 64, None))
				.expect("copies of one cached regex are charged once");
		let crate::Value::Array(values) = value else {
			panic!("expected array");
		};
		assert_eq!(values.len(), 300);

		// 3. Many distinct small regexes in one request fit the default budget, and decode outside
		//    any budget, as a client reading a response does.
		let distinct = encode(&CborValue::Array(
			(0..300).map(|i| tagged(&format!("^distinct_{i}_[a-z]+$"))).collect(),
		));
		with_decode_budget(|| crate::cbor::decode_v2(&distinct, 64, None))
			.expect("300 distinct small regexes fit the request budget");
		let many_fresh = encode(&CborValue::Array(
			(0..300).map(|i| tagged(&format!("^unscoped_{i}_[a-z]+$"))).collect(),
		));
		crate::cbor::decode_v2(&many_fresh, 64, None)
			.expect("decoding outside a budget scope only applies the per-regex limit");

		// 4. A fresh compilation past the remaining budget is refused.
		let err = with_custom_decode_budget(3 << 10, || {
			crate::cbor::decode_v2(
				&encode(&CborValue::Array(vec![
					tagged("^over_budget_a$"),
					tagged("^over_budget_b$"),
				])),
				64,
				None,
			)
		})
		.expect_err("two fresh 2 KiB compilations exceed a 3 KiB budget");
		assert!(err.to_string().contains("size limit"), "{err}");

		// 4. Process-wide cache evicts by byte weight and stays within DEFAULT_CACHE_MAX_BYTES.
		for i in 0..12 {
			let p = format!(r"\w{{207}}types_cache_{i}");
			let re = compile_cached(&p, None).expect("single heavy pattern compiles");
			assert!(re.compiled_bytes() >= 4 << 20);
		}
		let cache = REGEX_CACHE.lock().unwrap();
		assert!(
			cache.weight <= DEFAULT_CACHE_MAX_BYTES,
			"cache weight {} exceeded max {}",
			cache.weight,
			DEFAULT_CACHE_MAX_BYTES
		);
		let retained = (0..12)
			.filter(|i| cache.map.contains_key(format!(r"\w{{207}}types_cache_{i}").as_str()))
			.count();
		assert!(
			retained <= 6,
			"expected at most 6 ~10 MiB entries in 64 MiB cache, found {retained}"
		);
	}

	#[test]
	fn size_tiers_depend_only_on_the_limit() {
		let tiers: Vec<usize> = size_tiers(10 << 20).collect();
		assert_eq!(
			tiers,
			[2 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20, 8 << 20, 10 << 20]
		);
		let tiers: Vec<usize> = size_tiers(3 << 10).collect();
		assert_eq!(tiers, [2 << 10, 3 << 10]);
		let tiers: Vec<usize> = size_tiers(4 << 20).collect();
		assert_eq!(tiers.last(), Some(&(4 << 20)));
		assert_eq!(tiers.iter().filter(|&&t| t == 4 << 20).count(), 1);
	}

	#[test]
	fn unescapes_slash_escapes_without_collapsing_escaped_backslashes() {
		assert_eq!(unescape_slashes("a/b"), "a/b");
		assert_eq!(unescape_slashes(r"a\/b"), "a/b");
		assert_eq!(unescape_slashes(r"a\\/b"), r"a\\/b");
		assert_eq!(unescape_slashes(r"a\\\/b"), r"a\\/b");
		assert_eq!(unescape_slashes(r"a\\\\/b"), r"a\\\\/b");
		assert_eq!(unescape_slashes(r"a\\\\\/b"), r"a\\\\/b");
		assert_eq!(unescape_slashes(r"x[\/]y"), "x[/]y");
		assert_eq!(unescape_slashes(r"x[\\/]y"), r"x[\\/]y");
		assert_eq!(unescape_slashes(r"x[\\\/]y"), r"x[\\/]y");
		assert_eq!(unescape_slashes(r"x[\/\\]y"), r"x[/\\]y");
	}

	#[test]
	fn formats_sql_slashes_and_backslashes_unambiguously() {
		use crate::ToSql;

		let render = |pattern: &str| {
			let mut out = String::new();
			fmt_sql(pattern, &mut out).unwrap();
			out
		};

		assert_eq!(render("a/b"), r"/a\/b/");
		assert_eq!(render(r"a\/b"), r"/a\/b/");
		assert_eq!(render(r"a\\/b"), r"/a\\\/b/");
		assert_eq!(render(r"x[/]y"), r"/x[\/]y/");
		assert_eq!(render(r"x[\/]y"), r"/x[\/]y/");
		assert_eq!(render(r"x[\\/]y"), r"/x[\\\/]y/");
		assert_eq!(render(r"x[/\\]y"), r"/x[\/\\]y/");
		assert_eq!(render(r"x[\\\\/]y"), r"/x[\\\\\/]y/");
		assert_eq!(render("(?x)a # comment\\"), r"/(?x)a # comment\\/");

		let both: crate::Regex = r"x[\\\/]y".parse().unwrap();
		assert_eq!(both.as_str(), r"x[\\/]y");
		assert_eq!(both.to_sql(), r"/x[\\\/]y/");
		assert_eq!(both.to_string(), r"/x[\\\/]y/");
		assert_eq!(format!("{both:?}"), r"/x[\\\/]y/");
		assert!(both.is_match(r"x\y"));
		assert!(both.is_match("x/y"));
		assert!(!both.is_match("xay"));

		let from_engine = crate::Regex::from(compile(r"x[\/]y", None).unwrap());
		assert_eq!(from_engine.to_sql(), r"/x[\/]y/");
		assert!(from_engine.is_match("x/y"));
		assert!(!from_engine.is_match(r"x\y"));
	}
}
