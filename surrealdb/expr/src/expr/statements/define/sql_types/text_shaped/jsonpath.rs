//! Syntax and canonical formatting of the PostgreSQL `jsonpath` type.
//!
//! A path is an optional `lax` or `strict` mode, then an expression. The expression covers the
//! root `$`, the current item `@` (inside a filter), named variables, literals, arithmetic,
//! member and array accessors (`.key`, `."key"`, `.*`, `.**`, `[*]`, `[n, m to k, last]`),
//! the item methods, filters `?( … )` with comparisons, `&&`, `||`, `!`, `exists()`,
//! `starts with`, `like_regex … flag …`, and `is unknown`. The regular expression and the
//! datetime template are checked for their quoting only, not parsed.

/// A jsonpath text that is not a path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathError {
	pub reason: String,
}

/// The item methods of PostgreSQL 17.
const METHODS: &[&str] = &[
	"type",
	"size",
	"double",
	"ceiling",
	"floor",
	"abs",
	"datetime",
	"keyvalue",
	"bigint",
	"boolean",
	"date",
	"decimal",
	"integer",
	"number",
	"string",
	"time",
	"time_tz",
	"timestamp",
	"timestamp_tz",
];

/// Check the syntax of a jsonpath.
#[cfg(test)]
pub fn check(text: &str) -> Result<(), PathError> {
	canonical(text).map(|_| ())
}

/// Check the syntax of a jsonpath and return PostgreSQL's canonical text representation.
pub fn canonical(text: &str) -> Result<String, PathError> {
	let tokens = lex(text)?;
	let mut parser = Parser {
		tokens: &tokens,
		at: 0,
		filter_depth: 0,
		depth: 0,
		in_subscript: false,
	};
	// The mode is a keyword only when a path follows it. `lax` is the default and omitted in the
	// canonical form; `strict` is emitted as a leading keyword.
	let mut strict = false;
	if let Some(Token::Ident(word)) = tokens.first()
		&& tokens.len() > 1
	{
		if word.eq_ignore_ascii_case("lax") {
			parser.at = 1;
		} else if word.eq_ignore_ascii_case("strict") {
			strict = true;
			parser.at = 1;
		}
	}
	let expr = parser.logic_or()?;
	if parser.at != tokens.len() {
		return Err(syntax("unexpected token after the path"));
	}
	let mut out = String::new();
	if strict {
		out.push_str("strict ");
	}
	expr.fmt_top(&mut out);
	Ok(out)
}

fn syntax(detail: &str) -> PathError {
	PathError {
		reason: format!("syntax error in jsonpath: {detail}"),
	}
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
	Number(String),
	Str(String),
	Ident(String),
	/// A variable name already quoted as `"name"`.
	Variable(String),
	Root,
	Current,
	Op(&'static str),
}

const TWO_CHAR_OPS: &[&str] = &["**", "==", "!=", "<>", "<=", ">=", "&&", "||"];
const ONE_CHAR_OPS: &[&str] =
	&["<", ">", "!", "+", "-", "*", "/", "%", "(", ")", "[", "]", "{", "}", ",", ".", "?"];

fn is_ident_start(c: char) -> bool {
	c.is_alphabetic() || c == '_' || !c.is_ascii()
}

fn is_ident_char(c: char) -> bool {
	c.is_alphanumeric() || c == '_' || !c.is_ascii()
}

fn lex(text: &str) -> Result<Vec<Token>, PathError> {
	let chars: Vec<char> = text.chars().collect();
	let mut tokens = Vec::new();
	let mut at = 0;
	while at < chars.len() {
		let c = chars[at];
		if c.is_whitespace() {
			at += 1;
		} else if c.is_ascii_digit() {
			let start = at;
			at = lex_number(&chars, at)?;
			tokens.push(Token::Number(chars[start..at].iter().collect()));
		} else if c == '"' {
			let start = at;
			at = lex_string(&chars, at)?;
			tokens.push(Token::Str(chars[start..at].iter().collect()));
		} else if c == '$' {
			if chars.get(at + 1) == Some(&'"') {
				let start = at + 1;
				at = lex_string(&chars, start)?;
				tokens.push(Token::Variable(chars[start..at].iter().collect()));
			} else if chars.get(at + 1).is_some_and(|d| is_ident_start(*d)) {
				at += 1;
				let start = at;
				while chars.get(at).is_some_and(|d| is_ident_char(*d)) {
					at += 1;
				}
				let name: String = chars[start..at].iter().collect();
				tokens.push(Token::Variable(format!("\"{name}\"")));
			} else {
				at += 1;
				tokens.push(Token::Root);
			}
		} else if c == '@' {
			at += 1;
			tokens.push(Token::Current);
		} else if is_ident_start(c) {
			let start = at;
			while chars.get(at).is_some_and(|d| is_ident_char(*d)) {
				at += 1;
			}
			tokens.push(Token::Ident(chars[start..at].iter().collect()));
		} else {
			let pair: String = chars[at..(at + 2).min(chars.len())].iter().collect();
			if let Some(op) = TWO_CHAR_OPS.iter().find(|op| **op == pair) {
				tokens.push(Token::Op(op));
				at += 2;
			} else if let Some(op) = ONE_CHAR_OPS.iter().find(|op| op.starts_with(c)) {
				tokens.push(Token::Op(op));
				at += 1;
			} else {
				return Err(syntax(&format!("unexpected character \"{c}\"")));
			}
		}
	}
	Ok(tokens)
}

/// A number: digits, an optional fraction, and an optional exponent.
fn lex_number(chars: &[char], mut at: usize) -> Result<usize, PathError> {
	while chars.get(at).is_some_and(|c| c.is_ascii_digit()) {
		at += 1;
	}
	if chars.get(at) == Some(&'.') && chars.get(at + 1).is_some_and(|c| c.is_ascii_digit()) {
		at += 1;
		while chars.get(at).is_some_and(|c| c.is_ascii_digit()) {
			at += 1;
		}
	}
	if matches!(chars.get(at), Some('e' | 'E')) {
		let mut exponent = at + 1;
		if matches!(chars.get(exponent), Some('+' | '-')) {
			exponent += 1;
		}
		if chars.get(exponent).is_some_and(|c| c.is_ascii_digit()) {
			at = exponent;
			while chars.get(at).is_some_and(|c| c.is_ascii_digit()) {
				at += 1;
			}
		}
	}
	Ok(at)
}

/// A double-quoted string. A backslash escapes the next character.
fn lex_string(chars: &[char], mut at: usize) -> Result<usize, PathError> {
	at += 1;
	loop {
		match chars.get(at) {
			None => return Err(syntax("unterminated string")),
			Some('\\') => at += 2,
			Some('"') => return Ok(at + 1),
			Some(_) => at += 1,
		}
	}
}

/// Parsed jsonpath AST used to print PostgreSQL's canonical form.
#[derive(Clone, Debug)]
enum PathExpr {
	Atom(String),
	Access {
		base: Box<PathExpr>,
		suffix: String,
	},
	Unary {
		signs: Vec<char>,
		inner: Box<PathExpr>,
	},
	Binary {
		op: &'static str,
		left: Box<PathExpr>,
		right: Box<PathExpr>,
	},
	Compare {
		op: &'static str,
		left: Box<PathExpr>,
		right: Box<PathExpr>,
	},
	Logic {
		op: &'static str,
		left: Box<PathExpr>,
		right: Box<PathExpr>,
	},
	Not {
		count: usize,
		inner: Box<PathExpr>,
	},
	Exists(Box<PathExpr>),
	StartsWith {
		left: Box<PathExpr>,
		right: Box<PathExpr>,
	},
	LikeRegex {
		expr: Box<PathExpr>,
		pattern: String,
		flag: Option<String>,
	},
	IsUnknown(Box<PathExpr>),
}

impl PathExpr {
	fn arith_prec(&self) -> u8 {
		match self {
			Self::Binary {
				op: "+" | "-",
				..
			} => 1,
			Self::Binary {
				op: "*" | "/" | "%",
				..
			} => 2,
			Self::Unary {
				..
			} => 3,
			Self::Atom(_)
			| Self::Access {
				..
			}
			| Self::Binary {
				..
			}
			| Self::Compare {
				..
			}
			| Self::Logic {
				..
			}
			| Self::Not {
				..
			}
			| Self::Exists(_)
			| Self::StartsWith {
				..
			}
			| Self::LikeRegex {
				..
			}
			| Self::IsUnknown(_) => 10,
		}
	}

	fn logic_prec(&self) -> u8 {
		match self {
			Self::Logic {
				op: "||",
				..
			} => 1,
			Self::Logic {
				op: "&&",
				..
			} => 2,
			Self::Not {
				..
			} => 3,
			Self::Atom(_)
			| Self::Access {
				..
			}
			| Self::Unary {
				..
			}
			| Self::Binary {
				..
			}
			| Self::Compare {
				..
			}
			| Self::Logic {
				..
			}
			| Self::Exists(_)
			| Self::StartsWith {
				..
			}
			| Self::LikeRegex {
				..
			}
			| Self::IsUnknown(_) => 10,
		}
	}

	fn fmt_top(&self, out: &mut String) {
		self.fmt_expr(out, true);
	}

	fn fmt_inner(&self, out: &mut String) {
		self.fmt_expr(out, false);
	}

	fn fmt_expr(&self, out: &mut String, wrap_arith: bool) {
		match self {
			Self::Atom(s) => out.push_str(s),
			Self::Access {
				base,
				suffix,
			} => {
				let wrap_base = matches!(
					base.as_ref(),
					Self::Unary { .. }
						| Self::Binary { .. }
						| Self::Compare { .. }
						| Self::Logic { .. }
						| Self::Not { .. } | Self::StartsWith { .. }
						| Self::LikeRegex { .. }
						| Self::IsUnknown(_)
				);
				if wrap_base {
					out.push('(');
					base.fmt_inner(out);
					out.push(')');
				} else {
					base.fmt_inner(out);
				}
				out.push_str(suffix);
			}
			Self::Unary {
				signs,
				inner,
			} => {
				if wrap_arith {
					out.push('(');
				}
				for (i, sign) in signs.iter().enumerate() {
					if i > 0 {
						out.push('(');
					}
					out.push(*sign);
				}
				if matches!(inner.as_ref(), Self::Binary { .. } | Self::Unary { .. }) {
					out.push('(');
					inner.fmt_inner(out);
					out.push(')');
				} else {
					inner.fmt_inner(out);
				}
				for _ in 1..signs.len() {
					out.push(')');
				}
				if wrap_arith {
					out.push(')');
				}
			}
			Self::Binary {
				op,
				left,
				right,
			} => {
				let prec = self.arith_prec();
				if wrap_arith {
					out.push('(');
				}
				let left_prec = left.arith_prec();
				if left_prec < prec {
					out.push('(');
					left.fmt_inner(out);
					out.push(')');
				} else {
					left.fmt_inner(out);
				}
				out.push(' ');
				out.push_str(op);
				out.push(' ');
				let right_prec = right.arith_prec();
				let right_needs_parens =
					right_prec < prec || (right_prec == prec && matches!(*op, "-" | "/" | "%"));
				if right_needs_parens {
					out.push('(');
					right.fmt_inner(out);
					out.push(')');
				} else {
					right.fmt_inner(out);
				}
				if wrap_arith {
					out.push(')');
				}
			}
			Self::Compare {
				op,
				left,
				right,
			} => {
				left.fmt_expr(out, true);
				out.push(' ');
				out.push_str(op);
				out.push(' ');
				right.fmt_expr(out, true);
			}
			Self::Logic {
				op,
				left,
				right,
			} => {
				let prec = self.logic_prec();
				if left.logic_prec() < prec {
					out.push('(');
					left.fmt_inner(out);
					out.push(')');
				} else {
					left.fmt_inner(out);
				}
				out.push(' ');
				out.push_str(op);
				out.push(' ');
				if right.logic_prec() < prec {
					out.push('(');
					right.fmt_inner(out);
					out.push(')');
				} else {
					right.fmt_inner(out);
				}
			}
			Self::Not {
				count,
				inner,
			} => {
				for _ in 0..*count {
					out.push_str("!(");
				}
				inner.fmt_inner(out);
				for _ in 0..*count {
					out.push(')');
				}
			}
			Self::Exists(inner) => {
				out.push_str("exists (");
				inner.fmt_inner(out);
				out.push(')');
			}
			Self::StartsWith {
				left,
				right,
			} => {
				left.fmt_expr(out, true);
				out.push_str(" starts with ");
				right.fmt_expr(out, true);
			}
			Self::LikeRegex {
				expr,
				pattern,
				flag,
			} => {
				expr.fmt_expr(out, true);
				out.push_str(" like_regex ");
				out.push_str(pattern);
				if let Some(flag) = flag {
					out.push_str(" flag ");
					out.push_str(flag);
				}
			}
			Self::IsUnknown(inner) => {
				out.push('(');
				inner.fmt_inner(out);
				out.push_str(") is unknown");
			}
		}
	}
}

/// The deepest a jsonpath may nest (parentheses, filters, `exists`, negations and signs), so a
/// check cannot exhaust the stack.
const MAX_PATH_DEPTH: usize = 256;

struct Parser<'a> {
	tokens: &'a [Token],
	at: usize,
	filter_depth: usize,
	/// The nested predicates and unary operands being parsed.
	depth: usize,
	in_subscript: bool,
}

impl Parser<'_> {
	fn peek(&self) -> Option<&Token> {
		self.tokens.get(self.at)
	}

	fn peek_at(&self, offset: usize) -> Option<&Token> {
		self.tokens.get(self.at + offset)
	}

	fn eat_op(&mut self, op: &str) -> bool {
		if matches!(self.peek(), Some(Token::Op(found)) if *found == op) {
			self.at += 1;
			true
		} else {
			false
		}
	}

	fn expect_op(&mut self, op: &str) -> Result<(), PathError> {
		if self.eat_op(op) {
			Ok(())
		} else {
			Err(syntax(&format!("\"{op}\" is expected")))
		}
	}

	fn eat_word(&mut self, word: &str) -> bool {
		if matches!(self.peek(), Some(Token::Ident(found)) if found.eq_ignore_ascii_case(word)) {
			self.at += 1;
			true
		} else {
			false
		}
	}

	fn expect_word(&mut self, word: &str) -> Result<(), PathError> {
		if self.eat_word(word) {
			Ok(())
		} else {
			Err(syntax(&format!("\"{word}\" is expected")))
		}
	}

	fn logic_or(&mut self) -> Result<PathExpr, PathError> {
		let mut expr = self.logic_and()?;
		while self.eat_op("||") {
			let right = self.logic_and()?;
			expr = PathExpr::Logic {
				op: "||",
				left: Box::new(expr),
				right: Box::new(right),
			};
		}
		Ok(expr)
	}

	fn logic_and(&mut self) -> Result<PathExpr, PathError> {
		let mut expr = self.predicate()?;
		while self.eat_op("&&") {
			let right = self.predicate()?;
			expr = PathExpr::Logic {
				op: "&&",
				left: Box::new(expr),
				right: Box::new(right),
			};
		}
		Ok(expr)
	}

	/// Run `parse` one nesting level deeper, refusing a path nested beyond [`MAX_PATH_DEPTH`].
	fn nested(
		&mut self,
		parse: fn(&mut Self) -> Result<PathExpr, PathError>,
	) -> Result<PathExpr, PathError> {
		if self.depth == MAX_PATH_DEPTH {
			return Err(syntax("the path is nested too deeply"));
		}
		self.depth += 1;
		let parsed = parse(self);
		self.depth -= 1;
		parsed
	}

	fn predicate(&mut self) -> Result<PathExpr, PathError> {
		self.nested(Self::predicate_at)
	}

	fn predicate_at(&mut self) -> Result<PathExpr, PathError> {
		let mut not_count = 0usize;
		while self.eat_op("!") {
			not_count += 1;
		}
		let mut expr = if self.eat_word("exists") {
			self.expect_op("(")?;
			let inner = self.logic_or()?;
			self.expect_op(")")?;
			PathExpr::Exists(Box::new(inner))
		} else {
			let left = self.arith()?;
			let comparison = match self.peek() {
				Some(Token::Op(op @ ("==" | "!=" | "<" | "<=" | ">" | ">="))) => Some(*op),
				Some(Token::Op("<>")) => Some("!="),
				_ => None,
			};
			if let Some(op) = comparison {
				self.at += 1;
				let right = self.arith()?;
				PathExpr::Compare {
					op,
					left: Box::new(left),
					right: Box::new(right),
				}
			} else if self.eat_word("starts") {
				self.expect_word("with")?;
				let right = self.arith()?;
				PathExpr::StartsWith {
					left: Box::new(left),
					right: Box::new(right),
				}
			} else if self.eat_word("like_regex") {
				let pattern = match self.peek() {
					Some(Token::Str(s)) => {
						let s = s.clone();
						self.at += 1;
						s
					}
					_ => return Err(syntax("a pattern string is expected after like_regex")),
				};
				let flag = if self.eat_word("flag") {
					match self.peek() {
						Some(Token::Str(s)) => {
							let s = s.clone();
							self.at += 1;
							Some(s)
						}
						_ => return Err(syntax("a flag string is expected after flag")),
					}
				} else {
					None
				};
				PathExpr::LikeRegex {
					expr: Box::new(left),
					pattern,
					flag,
				}
			} else if self.eat_word("is") {
				self.expect_word("unknown")?;
				PathExpr::IsUnknown(Box::new(left))
			} else {
				left
			}
		};
		if not_count > 0 {
			expr = PathExpr::Not {
				count: not_count,
				inner: Box::new(expr),
			};
		}
		Ok(expr)
	}

	fn arith(&mut self) -> Result<PathExpr, PathError> {
		let mut expr = self.multiplicative()?;
		loop {
			let op = if self.eat_op("+") {
				"+"
			} else if self.eat_op("-") {
				"-"
			} else {
				break;
			};
			let right = self.multiplicative()?;
			expr = PathExpr::Binary {
				op,
				left: Box::new(expr),
				right: Box::new(right),
			};
		}
		Ok(expr)
	}

	fn multiplicative(&mut self) -> Result<PathExpr, PathError> {
		let mut expr = self.unary()?;
		loop {
			let op = if self.eat_op("*") {
				"*"
			} else if self.eat_op("/") {
				"/"
			} else if self.eat_op("%") {
				"%"
			} else {
				break;
			};
			let right = self.unary()?;
			expr = PathExpr::Binary {
				op,
				left: Box::new(expr),
				right: Box::new(right),
			};
		}
		Ok(expr)
	}

	fn unary(&mut self) -> Result<PathExpr, PathError> {
		self.nested(Self::unary_at)
	}

	fn unary_at(&mut self) -> Result<PathExpr, PathError> {
		let mut signs = Vec::new();
		loop {
			if self.eat_op("+") {
				signs.push('+');
			} else if self.eat_op("-") {
				signs.push('-');
			} else {
				break;
			}
		}
		let base = self.primary()?;
		let mut expr = self.accessors(base)?;
		if !signs.is_empty() {
			expr = PathExpr::Unary {
				signs,
				inner: Box::new(expr),
			};
		}
		Ok(expr)
	}

	fn primary(&mut self) -> Result<PathExpr, PathError> {
		match self.peek() {
			Some(Token::Root) => {
				self.at += 1;
				Ok(PathExpr::Atom("$".to_owned()))
			}
			Some(Token::Variable(name)) => {
				let formatted = format!("${name}");
				self.at += 1;
				Ok(PathExpr::Atom(formatted))
			}
			Some(Token::Number(num)) => {
				let s = num.clone();
				self.at += 1;
				Ok(PathExpr::Atom(s))
			}
			Some(Token::Str(s)) => {
				let s = s.clone();
				self.at += 1;
				Ok(PathExpr::Atom(s))
			}
			Some(Token::Current) => {
				if self.filter_depth == 0 {
					return Err(syntax("\"@\" is only allowed in a filter"));
				}
				self.at += 1;
				Ok(PathExpr::Atom("@".to_owned()))
			}
			Some(Token::Ident(word))
				if word.eq_ignore_ascii_case("true")
					|| word.eq_ignore_ascii_case("false")
					|| word.eq_ignore_ascii_case("null") =>
			{
				let s = word.to_ascii_lowercase();
				self.at += 1;
				Ok(PathExpr::Atom(s))
			}
			Some(Token::Ident(word)) if word.eq_ignore_ascii_case("last") => {
				if !self.in_subscript {
					return Err(syntax("\"last\" is only allowed in an array subscript"));
				}
				self.at += 1;
				Ok(PathExpr::Atom("last".to_owned()))
			}
			Some(Token::Op("(")) => {
				self.at += 1;
				let inner = self.logic_or()?;
				self.expect_op(")")?;
				Ok(inner)
			}
			_ => Err(syntax("a path element is expected")),
		}
	}

	/// The accessors that follow a primary: members, subscripts, methods, and filters.
	fn accessors(&mut self, mut expr: PathExpr) -> Result<PathExpr, PathError> {
		loop {
			if self.eat_op(".") {
				let suffix = self.member()?;
				expr = PathExpr::Access {
					base: Box::new(expr),
					suffix,
				};
			} else if self.eat_op("[") {
				let suffix = self.subscripts()?;
				expr = PathExpr::Access {
					base: Box::new(expr),
					suffix,
				};
			} else if self.eat_op("?") {
				self.expect_op("(")?;
				self.filter_depth += 1;
				let cond = self.logic_or()?;
				self.filter_depth -= 1;
				self.expect_op(")")?;
				let mut suffix = String::from("?(");
				cond.fmt_inner(&mut suffix);
				suffix.push(')');
				expr = PathExpr::Access {
					base: Box::new(expr),
					suffix,
				};
			} else {
				return Ok(expr);
			}
		}
	}

	/// What follows a `.`: `*`, `**` with an optional level, a method, or a key.
	fn member(&mut self) -> Result<String, PathError> {
		if self.eat_op("*") {
			return Ok(".*".to_owned());
		}
		if self.eat_op("**") {
			let mut s = String::from(".**");
			if self.eat_op("{") {
				s.push('{');
				s.push_str(&self.level()?);
				if self.eat_word("to") {
					s.push_str(" to ");
					s.push_str(&self.level()?);
				}
				self.expect_op("}")?;
				s.push('}');
			}
			return Ok(s);
		}
		match self.peek() {
			Some(Token::Str(quoted)) => {
				let s = format!(".{quoted}");
				self.at += 1;
				Ok(s)
			}
			Some(Token::Ident(word)) => {
				let word = word.clone();
				let is_method = METHODS.iter().any(|m| word.eq_ignore_ascii_case(m))
					&& matches!(self.peek_at(1), Some(Token::Op("(")));
				self.at += 1;
				if is_method {
					let args = self.method_arguments()?;
					Ok(format!(".{}({args})", word.to_ascii_lowercase()))
				} else {
					Ok(format!(".\"{word}\""))
				}
			}
			_ => Err(syntax("a key or a method is expected after \".\"")),
		}
	}

	fn method_arguments(&mut self) -> Result<String, PathError> {
		self.expect_op("(")?;
		if self.eat_op(")") {
			return Ok(String::new());
		}
		let mut args = Vec::new();
		loop {
			let arg = self.arith()?;
			let mut formatted = String::new();
			arg.fmt_inner(&mut formatted);
			args.push(formatted);
			if self.eat_op(",") {
				continue;
			}
			self.expect_op(")")?;
			return Ok(args.join(", "));
		}
	}

	/// A level of a `.**` accessor: a number or `last`.
	fn level(&mut self) -> Result<String, PathError> {
		match self.peek() {
			Some(Token::Number(n)) => {
				let s = n.clone();
				self.at += 1;
				Ok(s)
			}
			Some(Token::Ident(word)) if word.eq_ignore_ascii_case("last") => {
				self.at += 1;
				Ok("last".to_owned())
			}
			_ => Err(syntax("a level is a number or last")),
		}
	}

	/// The inside of `[ … ]` after the `[`: `*`, or a list of indices and ranges.
	fn subscripts(&mut self) -> Result<String, PathError> {
		if self.eat_op("*") {
			self.expect_op("]")?;
			return Ok("[*]".to_owned());
		}
		let outer = self.in_subscript;
		self.in_subscript = true;
		let mut parts = Vec::new();
		loop {
			let lo = self.arith()?;
			let mut part = String::new();
			lo.fmt_inner(&mut part);
			if self.eat_word("to") {
				let hi = self.arith()?;
				part.push_str(" to ");
				hi.fmt_inner(&mut part);
			}
			parts.push(part);
			if self.eat_op(",") {
				continue;
			}
			break;
		}
		self.in_subscript = outer;
		self.expect_op("]")?;
		Ok(format!("[{}]", parts.join(",")))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn ok(text: &str) {
		if let Err(err) = check(text) {
			panic!("{text:?} should be a jsonpath: {err:?}");
		}
	}

	fn refused(text: &str) {
		assert!(check(text).is_err(), "{text:?} should be refused");
	}

	#[test]
	fn paths_with_root_members_and_arrays_are_accepted() {
		ok("$");
		ok("$.a");
		ok("$.a.b.c");
		ok("$.\"a key\"");
		ok("$.*");
		ok("$.**");
		ok("$.**{2}");
		ok("$.**{1 to last}");
		ok("$.a[0]");
		ok("$.a[*]");
		ok("$.a[0, 2 to 4, last]");
		ok("$.a[last - 1]");
		ok("lax $.a");
		ok("STRICT $.a");
		ok("$.a.size()");
		ok("$.a.type()");
		ok("$.a.datetime(\"YYYY-MM-DD\")");
		ok("$.a.keyvalue()");
		ok("$.a.double()");
		ok("$.a.integer()");
		ok("$.a.time_tz()");
		ok("$.a.timestamp_tz()");
		ok("$.a.decimal(4, 2)");
		ok("$ ? (@ == $var)");
		ok("$.a * 2 + 1");
		ok("-$.a");
		ok("$.a.abs() % 3");
		ok("1 + 2");
		ok("1.5e3");
		ok("\"text\"");
		ok("null");
		ok("true");
	}

	#[test]
	fn canonical_matches_postgresql_output() {
		let cases = [
			("$", "$"),
			("$foo", "$\"foo\""),
			("\"bar\"", "\"bar\""),
			("12.345", "12.345"),
			("true", "true"),
			("null", "null"),
			("$.floor", "$.\"floor\""),
			("$.floor[*]", "$.\"floor\"[*]"),
			(
				"$.floor[*] ? (@.level < $max_level).apt[*] ? (@.area > $min_area).no",
				"$.\"floor\"[*]?(@.\"level\" < $\"max_level\").\"apt\"[*]?(@.\"area\" > $\"min_area\").\"no\"",
			),
			("-$.a[*]", "(-$.\"a\"[*])"),
			("$.a + 3", "($.\"a\" + 3)"),
			("2 * $.a - (3 / $.b + $x.y)", "(2 * $.\"a\" - (3 / $.\"b\" + $\"x\".\"y\"))"),
			("lax $.a[*]", "$.\"a\"[*]"),
			("strict $.a[*]", "strict $.\"a\"[*]"),
		];
		for (input, expected) in cases {
			let actual = canonical(input).unwrap_or_else(|e| panic!("{input:?}: {e:?}"));
			assert_eq!(actual, expected, "canonical({input:?})");
			let roundtrip =
				canonical(&actual).unwrap_or_else(|e| panic!("roundtrip {actual:?}: {e:?}"));
			assert_eq!(roundtrip, expected, "idempotent({actual:?})");
		}
	}

	#[test]
	fn filters_predicates_and_comparisons_are_accepted() {
		ok("$.a ? (@ > 1)");
		ok("$.a ? (@.b == \"x\" && @.c != 2)");
		ok("$.a ? (@ == 1 || @ == 2)");
		ok("$.a ? (!(@ == 1))");
		ok("$.a ? (exists (@.b))");
		ok("$.a ? (@ starts with \"pre\")");
		ok("$.a ? (@ like_regex \"^a\" flag \"i\")");
		ok("$.a ? (@ is unknown)");
		ok("$.a ? (@ <> 3)");
		ok("$.a ? (@ >= 1 && @ <= 9)");
		ok("$[*] ? (@.x > 0)[0]");
	}

	#[test]
	fn malformed_paths_are_refused() {
		refused("");
		refused("   ");
		refused("$.");
		refused("$..a");
		refused("$[");
		refused("$[0");
		refused("$.a ?");
		refused("$.a ? (@ >)");
		refused("$.a ? (@ = 1)");
		refused("@.a");
		refused("$.a ? (last > 1)");
		refused("$[last]x");
		refused("$ 1");
		refused("$.a == ");
		refused("$.a == 1 =");
		refused("\"unterminated");
		refused("$.a.size(");
		refused("$.a like_regex 1");
		refused("$.a ? (@ like_regex)");
		refused("$.a ? (@ is 1)");
		refused("$.**{x}");
		refused("$ # 1");
		refused("lax");
	}

	#[test]
	fn nesting_is_bounded() {
		let nested = |depth: usize| format!("{}1{}", "(".repeat(depth), ")".repeat(depth));
		assert!(check(&nested(100)).is_ok());
		assert!(check(&nested(100_000)).is_err());
		assert!(
			check(&format!("$ ? ({}@ == 1{})", "(".repeat(100_000), ")".repeat(100_000))).is_err()
		);
		assert!(check(&format!("{}1", "-".repeat(100_000))).is_ok());
	}

	#[test]
	fn mode_is_a_keyword_only_before_a_path() {
		ok("lax $");
		refused("strict");
	}
}
