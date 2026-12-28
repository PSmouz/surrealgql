//! The search strings of MySQL's `MATCH (...) AGAINST (...)`.
//!
//! A search string is read into [`Unit`]s: a run of words that a modifier applies to as one. The
//! engine's full-text matcher takes only the words of a query, with `AND` or `OR` between them, so
//! the structure of a boolean-mode string (what is required, what is excluded and what is merely
//! welcome) is kept here and is made into the predicate that expresses it by the lowering.
//!
//! The words are those InnoDB's default parser indexes: runs of letters, digits and underscores,
//! compared without regard to letter case, at least [`MIN_TOKEN_SIZE`] and at most
//! [`MAX_TOKEN_SIZE`] characters long and not a stopword. A word the index does not hold can match
//! no row, so a unit that has one cannot be satisfied ([`Unit::is_satisfiable`]).

use std::fmt::Write;

/// The fewest characters of a word that is indexed.
pub(crate) const MIN_TOKEN_SIZE: usize = 3;
/// The most characters of a word that is indexed.
pub(crate) const MAX_TOKEN_SIZE: usize = 84;

/// The words no search finds, in the order of the default stopword table.
const STOPWORDS: [&str; 35] = [
	"a", "about", "an", "are", "as", "at", "be", "by", "com", "de", "en", "for", "from", "how",
	"i", "in", "is", "it", "la", "of", "on", "or", "that", "the", "this", "to", "und", "was",
	"what", "when", "where", "who", "will", "with", "www",
];

/// The name of the analyzer every `FULLTEXT` index is defined with: words are the runs between
/// blanks and punctuation, compared in lower case.
pub const ANALYZER: &str = "mysql_fulltext";

/// The names of the engine indexes that hold the `count` columns of the `FULLTEXT` index `name`:
/// the first is named as the index is, so that the name of an index of one column is its own.
pub fn member_names(name: &str, count: usize) -> Vec<String> {
	(0..count)
		.map(|position| {
			if position == 0 {
				name.to_owned()
			} else {
				format!("{name}__{}", position + 1)
			}
		})
		.collect()
}

/// Whether a word of a search string can be found in the index.
pub(crate) fn is_indexed_word(word: &str) -> bool {
	let length = word.chars().count();
	(MIN_TOKEN_SIZE..=MAX_TOKEN_SIZE).contains(&length) && !STOPWORDS.contains(&word)
}

/// The words of `text`, in lower case.
pub(crate) fn words(text: &str) -> Vec<String> {
	let mut found = Vec::new();
	let mut current = String::new();
	for c in text.chars() {
		if c.is_alphanumeric() || c == '_' {
			current.extend(c.to_lowercase());
		} else if !current.is_empty() {
			found.push(std::mem::take(&mut current));
		}
	}
	if !current.is_empty() {
		found.push(current);
	}
	found
}

/// What a unit of a boolean-mode string asks of a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Presence {
	/// `+word`: the row has the unit.
	Required,
	/// `-word`: the row does not have the unit.
	Excluded,
	/// `word`: the row may have the unit, and a row that has none of the optional units and no
	/// required one is not a match.
	Optional,
}

/// The words a modifier of a search string applies to as one, which a row has when it has every
/// one of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unit {
	pub presence: Presence,
	/// The words, in lower case.
	pub words: Vec<String>,
}

impl Unit {
	/// Whether a row can have every word of the unit: none is a word the index leaves out.
	pub(crate) fn is_satisfiable(&self) -> bool {
		self.words.iter().all(|word| is_indexed_word(word))
	}
}

/// A search string read.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Search {
	pub units: Vec<Unit>,
}

impl Search {
	/// The words the index holds that count for the relevance of a row: those of the required and
	/// of the optional units, once each, in the order they are written.
	pub(crate) fn scored_words(&self) -> Vec<&str> {
		let mut scored: Vec<&str> = Vec::new();
		for unit in &self.units {
			if unit.presence == Presence::Excluded {
				continue;
			}
			for word in unit.words.iter().filter(|word| is_indexed_word(word)) {
				if !scored.contains(&word.as_str()) {
					scored.push(word);
				}
			}
		}
		scored
	}

	/// The units in a form that holds in a statement: `[+-?]word word ...` for each, joined by
	/// `|`, so that the lowering reads back what it wrote.
	pub(crate) fn encode(&self) -> String {
		let mut text = String::new();
		for (index, unit) in self.units.iter().enumerate() {
			if index > 0 {
				text.push('|');
			}
			text.push(match unit.presence {
				Presence::Required => '+',
				Presence::Excluded => '-',
				Presence::Optional => '?',
			});
			text.push_str(&unit.words.join(" "));
		}
		text
	}

	/// The inverse of [`Self::encode`].
	pub(crate) fn decode(text: &str) -> Option<Self> {
		let mut units = Vec::new();
		for part in text.split('|').filter(|part| !part.is_empty()) {
			let mut chars = part.chars();
			let presence = match chars.next()? {
				'+' => Presence::Required,
				'-' => Presence::Excluded,
				'?' => Presence::Optional,
				_ => return None,
			};
			let words: Vec<String> =
				chars.as_str().split(' ').filter(|w| !w.is_empty()).map(str::to_owned).collect();
			units.push(Unit {
				presence,
				words,
			});
		}
		Some(Self {
			units,
		})
	}
}

/// Why a boolean-mode string is not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SearchError {
	/// The string is not valid, which MySQL reports as a syntax error with this text.
	Syntax(String),
	/// The string is valid and asks for what the engine's matcher cannot do.
	Unsupported(&'static str),
}

/// Read `text` as the search string of `IN NATURAL LANGUAGE MODE`: every word is welcome, and a
/// row is a match when it has any of them.
pub(crate) fn natural_language(text: &str) -> Search {
	Search {
		units: words(text)
			.into_iter()
			.map(|word| Unit {
				presence: Presence::Optional,
				words: vec![word],
			})
			.collect(),
	}
}

/// A token of a boolean-mode string.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
	/// `+`, `-`, `<`, `>` or `~`, which modifies the unit after it.
	Modifier(char),
	Open,
	Close,
	Phrase,
	Star,
	At,
	Unit(String),
	End,
}

impl Token {
	/// The token as MySQL's parser names it in a syntax error.
	fn describe(&self) -> String {
		match self {
			Token::Modifier(c) => format!("'{c}'"),
			Token::Open => "'('".to_owned(),
			Token::Close => "')'".to_owned(),
			Token::Phrase => "FTS_TEXT".to_owned(),
			Token::Star => "'*'".to_owned(),
			Token::At => "'@'".to_owned(),
			Token::Unit(_) => "FTS_TERM".to_owned(),
			Token::End => "$end".to_owned(),
		}
	}
}

/// The characters that end a unit, besides white space.
fn is_boundary(c: char) -> bool {
	matches!(c, '+' | '-' | '<' | '>' | '~' | '(' | ')' | '"' | '*' | '@' | ',')
}

fn tokenize(text: &str) -> Vec<Token> {
	let chars: Vec<char> = text.chars().collect();
	let mut tokens = Vec::new();
	let mut at = 0;
	while at < chars.len() {
		let c = chars[at];
		at += 1;
		match c {
			'+' | '-' | '<' | '>' | '~' => tokens.push(Token::Modifier(c)),
			'(' => tokens.push(Token::Open),
			')' => tokens.push(Token::Close),
			'*' => tokens.push(Token::Star),
			'@' => tokens.push(Token::At),
			'"' => {
				// A phrase runs to the next quote, or to the end of the string.
				while at < chars.len() && chars[at] != '"' {
					at += 1;
				}
				at = (at + 1).min(chars.len());
				tokens.push(Token::Phrase);
			}
			c if c.is_whitespace() || c == ',' => {}
			_ => {
				let start = at - 1;
				while at < chars.len() && !chars[at].is_whitespace() && !is_boundary(chars[at]) {
					at += 1;
				}
				tokens.push(Token::Unit(chars[start..at].iter().collect()));
			}
		}
	}
	tokens.push(Token::End);
	tokens
}

struct Reader {
	tokens: Vec<Token>,
	at: usize,
	units: Vec<Unit>,
	unsupported: Option<&'static str>,
}

impl Reader {
	fn peek(&self) -> &Token {
		self.tokens.get(self.at).unwrap_or(&Token::End)
	}

	fn bump(&mut self) -> Token {
		let token = self.peek().clone();
		self.at += 1;
		token
	}

	fn refuse(&mut self, what: &'static str) {
		self.unsupported.get_or_insert(what);
	}

	/// The syntax error of the token that cannot be where it is. A string that is not nested says
	/// what it expected when the token is one that only the end of the string may follow.
	fn error(&self, token: &Token, depth: usize) -> SearchError {
		let mut text = String::from("syntax error, unexpected ");
		text.push_str(&token.describe());
		if depth == 0 && matches!(token, Token::Close | Token::At) {
			text.push_str(", expecting $end");
		}
		SearchError::Syntax(text)
	}

	/// The error of a star that no word is next to.
	fn star_error() -> SearchError {
		SearchError::Syntax(
			"syntax error, unexpected $end, expecting FTS_TERM or FTS_NUMB or '*'".to_owned(),
		)
	}

	/// Read the units of one level of the string, up to its end or, in a group, its `)`.
	fn read_level(&mut self, depth: usize, group: bool) -> Result<(), SearchError> {
		loop {
			match self.peek().clone() {
				Token::End => {
					return if depth > 0 {
						Err(self.error(&Token::End, depth))
					} else {
						Ok(())
					};
				}
				Token::Close => {
					if depth > 0 {
						self.bump();
						return Ok(());
					}
					return Err(self.error(&Token::Close, depth));
				}
				Token::At => return Err(self.error(&Token::At, depth)),
				Token::Star => {
					self.bump();
					// A star before a word is ignored; a star that stands alone is not a unit.
					let mut next = self.peek().clone();
					while next == Token::Star {
						self.bump();
						next = self.peek().clone();
					}
					if !matches!(next, Token::Unit(_)) {
						return Err(Self::star_error());
					}
				}
				Token::Modifier(modifier) => {
					self.bump();
					let presence = match modifier {
						'+' => Presence::Required,
						'-' => Presence::Excluded,
						'~' => {
							self.refuse("the ~ operator");
							Presence::Optional
						}
						_ => Presence::Optional,
					};
					let next = self.peek().clone();
					match next {
						Token::Unit(_) | Token::Open | Token::Phrase => {
							self.read_operand(presence, depth)?;
						}
						Token::Star => {
							// A star before the word is ignored here too.
							self.bump();
							let mut after = self.peek().clone();
							while after == Token::Star {
								self.bump();
								after = self.peek().clone();
							}
							if !matches!(after, Token::Unit(_)) {
								return Err(Self::star_error());
							}
							self.read_operand(presence, depth)?;
						}
						other @ (Token::Modifier(_) | Token::Close | Token::At | Token::End) => {
							return Err(self.error(&other, depth));
						}
					}
				}
				Token::Unit(_) | Token::Open | Token::Phrase => {
					self.read_operand(Presence::Optional, depth)?;
				}
			}
			let _ = group;
		}
	}

	/// Read the operand a modifier (or none) applies to: a unit, a group or a phrase.
	fn read_operand(&mut self, presence: Presence, depth: usize) -> Result<(), SearchError> {
		match self.bump() {
			Token::Unit(text) => {
				if self.peek() == &Token::Star {
					self.bump();
					self.refuse("a word with a trailing * (prefix search)");
					if self.peek() == &Token::Star {
						return Err(Self::star_error());
					}
				}
				let words = words(&text);
				if !words.is_empty() {
					self.units.push(Unit {
						presence,
						words,
					});
				}
				Ok(())
			}
			Token::Open => {
				self.refuse("a group in parentheses");
				self.read_level(depth + 1, true)?;
				if self.peek() == &Token::Star {
					return Err(Self::star_error());
				}
				Ok(())
			}
			Token::Phrase => {
				self.refuse("a phrase in double quotes");
				if self.peek() == &Token::Star {
					return Err(Self::star_error());
				}
				Ok(())
			}
			other @ (Token::Modifier(_) | Token::Close | Token::Star | Token::At | Token::End) => {
				Err(self.error(&other, depth))
			}
		}
	}
}

/// Read `text` as the search string of `IN BOOLEAN MODE`.
///
/// `+word` is required, `-word` is excluded and a bare word is optional. A string MySQL's parser
/// refuses is a [`SearchError::Syntax`] with its text. A phrase, a word with a trailing `*`, a
/// group in parentheses and the `~` operator are read for their syntax and then refused as
/// [`SearchError::Unsupported`]: the engine's matcher has no counterpart. The `<` and `>`
/// operators, which only weigh a unit in the relevance, are read as no operator.
pub(crate) fn boolean(text: &str) -> Result<Search, SearchError> {
	let mut reader = Reader {
		tokens: tokenize(text),
		at: 0,
		units: Vec::new(),
		unsupported: None,
	};
	reader.read_level(0, false)?;
	if let Some(what) = reader.unsupported {
		return Err(SearchError::Unsupported(what));
	}
	Ok(Search {
		units: reader.units,
	})
}

/// `search` in the words of a message: for a test or a diagnostic.
impl std::fmt::Display for Search {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		for (index, unit) in self.units.iter().enumerate() {
			if index > 0 {
				f.write_char(' ')?;
			}
			match unit.presence {
				Presence::Required => f.write_char('+')?,
				Presence::Excluded => f.write_char('-')?,
				Presence::Optional => {}
			}
			f.write_str(&unit.words.join("."))?;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn syntax(text: &str) -> String {
		match boolean(text) {
			Err(SearchError::Syntax(message)) => message,
			other => panic!("{text:?}: expected a syntax error, got {other:?}"),
		}
	}

	#[test]
	fn a_string_is_read_as_required_excluded_and_optional_units() {
		let search = boolean("+John -Smith April").unwrap();
		assert_eq!(search.to_string(), "+john -smith april");
		assert_eq!(search.scored_words(), ["john", "april"]);
	}

	#[test]
	fn a_word_with_punctuation_inside_is_one_unit_of_its_words() {
		let search = boolean("+baz.qux").unwrap();
		assert_eq!(search.units.len(), 1);
		assert_eq!(search.units[0].words, ["baz", "qux"]);
		// A hyphen is a modifier, which ends the word before it.
		assert_eq!(boolean("quick-fox").unwrap().to_string(), "quick -fox");
	}

	#[test]
	fn a_word_the_index_leaves_out_cannot_be_satisfied() {
		let search = boolean("+the +quick ab").unwrap();
		let satisfiable: Vec<bool> = search.units.iter().map(Unit::is_satisfiable).collect();
		assert_eq!(satisfiable, [false, true, false]);
		assert_eq!(search.scored_words(), ["quick"]);
	}

	#[test]
	fn the_syntax_errors_are_mysqls() {
		assert_eq!(syntax("John <--> Smith"), "syntax error, unexpected '-'");
		assert_eq!(syntax("++a"), "syntax error, unexpected '+'");
		assert_eq!(syntax("+"), "syntax error, unexpected $end");
		assert_eq!(syntax("a -"), "syntax error, unexpected $end");
		assert_eq!(syntax("(a"), "syntax error, unexpected $end");
		assert_eq!(syntax("a)"), "syntax error, unexpected ')', expecting $end");
		assert_eq!(syntax("(+)"), "syntax error, unexpected ')'");
		assert_eq!(syntax("a @2"), "syntax error, unexpected '@', expecting $end");
		assert_eq!(syntax("(a @2)"), "syntax error, unexpected '@'");
		assert_eq!(
			syntax("a**"),
			"syntax error, unexpected $end, expecting FTS_TERM or FTS_NUMB or '*'"
		);
	}

	#[test]
	fn what_the_matcher_cannot_do_is_refused_after_the_syntax_is_checked() {
		for text in ["\"a b\"", "fox*", "+(a b)", "~a"] {
			assert!(matches!(boolean(text), Err(SearchError::Unsupported(_))), "{text}");
		}
		// Invalid and unsupported at once reports the syntax error.
		assert!(matches!(boolean("(a b"), Err(SearchError::Syntax(_))));
	}

	#[test]
	fn a_blank_string_has_no_unit() {
		assert!(boolean("").unwrap().units.is_empty());
		assert!(boolean("   ").unwrap().units.is_empty());
	}

	#[test]
	fn a_search_survives_its_encoding() {
		let search = boolean("+John -Smith April baz.qux").unwrap();
		assert_eq!(Search::decode(&search.encode()), Some(search));
	}

	#[test]
	fn the_natural_language_mode_reads_every_word_as_optional() {
		let search = natural_language("+quick -fox, \"lazy\" dog");
		assert_eq!(search.to_string(), "quick fox lazy dog");
	}
}
