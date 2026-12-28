//! Where the statements of PostgreSQL text begin and end, and the word each starts with, read
//! with the lexer the parser reads with.
//!
//! A connection decides what to do with a statement before the engine parses it: which command it
//! is, and whether it runs inside a string of several. Those decisions are only as good as their
//! agreement with the parser about what the text holds. A hand-written scan that differs from the
//! lexer anywhere (a comment that nests, a `#` that is an operator, a string that a backslash does
//! not escape) hides a statement from the decision or splits one in two, so every reading here is
//! the lexer's: whitespace and comments of any length are skipped by it, a `;` inside a string, a
//! quoted name, a dollar-quoted body or a comment is not a boundary, and no limit is put on how far
//! into a statement a token may lie.
//!
//! The text the lexer cannot read (an unterminated string, quoted name or block comment) cannot
//! be parsed either, as the parser reads tokens from the same lexer. A reading that reaches such
//! text keeps all that follows it as part of the statement it is in, and never as a statement of
//! its own that nothing has looked at.
//!
//! Every function costs time linear in the part of the text it reads, so a long comment or a long
//! run of whitespace is no more costly to skip than the same number of bytes of any other token.

use std::borrow::Cow;

use surrealdb_pgsql::{Keyword, Lexer, Token, TokenKind};

/// The first word of `sql` past whitespace and comments: the source text of its first token when
/// that is a keyword or a bare name, and the empty string when the text starts with anything else
/// (a quoted name, a literal, a symbol, nothing) or with text the lexer cannot read.
pub(crate) fn first_word(sql: &str) -> &str {
	let Ok(token) = Lexer::new(sql).next_token() else {
		return "";
	};
	if let TokenKind::Keyword(_) | TokenKind::Ident(_) = token.kind {
		sql.get(token.span.start as usize..token.span.end as usize).unwrap_or("")
	} else {
		""
	}
}

/// Whether `sql` opens, past whitespace and comments, as a command that PostgreSQL refuses inside a
/// transaction block and the parser reads: `CREATE DATABASE`, `DROP DATABASE`, `CREATE [UNIQUE]
/// INDEX CONCURRENTLY`, or `DISCARD ALL`. Text that does not start so is none of them, and neither
/// is text the lexer cannot read as far as the keyword that decides it, which the parser does not
/// read either.
pub(crate) fn opens_blockless_command(sql: &str) -> bool {
	use Keyword::{All, Concurrently, Create, Database, Discard, Drop, Index, Unique};

	let mut lexer = Lexer::new(sql);
	let mut words = [None; 4];
	for word in &mut words {
		match lexer.next_token() {
			Ok(Token {
				kind: TokenKind::Keyword(keyword),
				..
			}) => *word = Some(keyword),
			Ok(_) | Err(_) => break,
		}
	}
	matches!(
		words,
		[Some(Create | Drop), Some(Database), ..]
			| [Some(Create), Some(Index), Some(Concurrently), ..]
			| [Some(Create), Some(Unique), Some(Index), Some(Concurrently)]
			| [Some(Discard), Some(All), ..]
	)
}

/// `sql` with each comment taken out, as the lexer reads comments: a gap between two tokens that
/// holds a comment becomes one space, so the words on either side of it stay apart, and any
/// other text is kept as it is, with the strings and names that hold a `--`, a `/*` or a `#`.
/// `None` for text the lexer cannot read, which no reader of the statement can then trust to
/// say what it is.
pub(crate) fn without_comments(sql: &str) -> Option<Cow<'_, str>> {
	let mut lexer = Lexer::new(sql);
	// Only a text that holds a comment is copied; `copied` is how much of it `out` holds.
	let mut out: Option<String> = None;
	let mut copied = 0;
	let mut previous_end = 0;
	loop {
		let token = lexer.next_token().ok()?;
		let start = token.span.start as usize;
		let gap = sql.get(previous_end..start)?;
		if !gap.bytes().all(|byte| byte.is_ascii_whitespace()) {
			let out = out.get_or_insert_with(|| String::with_capacity(sql.len()));
			out.push_str(sql.get(copied..previous_end)?);
			out.push(' ');
			copied = start;
		}
		if matches!(token.kind, TokenKind::Eof) {
			break;
		}
		previous_end = token.span.end as usize;
	}
	match out {
		None => Some(Cow::Borrowed(sql)),
		Some(mut out) => {
			out.push_str(sql.get(copied..)?);
			Some(Cow::Owned(out))
		}
	}
}

/// One statement of a text.
struct Statement<'a> {
	/// The text from the end of the previous statement to the `;` that ends this one, or to the
	/// end of the text.
	text: &'a str,
	/// Whether `text` holds no token: only whitespace and comments.
	blank: bool,
	/// The offset in the text where the next statement begins, after the `;` that ended this one.
	/// `None` when this statement runs to the end of the text.
	next: Option<usize>,
}

/// The statement of `sql` that begins at `from`, an offset that is a boundary of the text.
///
/// A vertical tab is white space to PostgreSQL and to nothing in the lexer, which stops at it.
/// It is skipped here, so that it neither makes a statement of nothing nor hides the `;` after
/// it; a statement that holds one is refused by the parser at it.
fn statement_at(sql: &str, from: usize) -> Statement<'_> {
	let tail = sql.get(from..).unwrap_or("");
	// Where the lexer reads from, an offset of `tail`: it reads one token at a time, which is all
	// that it keeps from one to the next.
	let mut at = 0;
	let mut blank = true;
	loop {
		let rest = tail.get(at..).unwrap_or("");
		match Lexer::new(rest).next_token() {
			Ok(token) if matches!(token.kind, TokenKind::Semi) => {
				return Statement {
					text: tail.get(..at + token.span.start as usize).unwrap_or(tail),
					blank,
					next: Some(from + at + token.span.end as usize),
				};
			}
			Ok(token) if matches!(token.kind, TokenKind::Eof) => {
				return Statement {
					text: tail,
					blank,
					next: None,
				};
			}
			Ok(token) => {
				blank = false;
				at += token.span.end as usize;
			}
			Err(error) if rest.as_bytes().get(error.span.start as usize) == Some(&VERTICAL_TAB) => {
				at += error.span.start as usize + 1;
			}
			// The rest cannot be read, so it is one statement that the parser refuses.
			Err(_) => {
				return Statement {
					text: tail,
					blank: false,
					next: None,
				};
			}
		}
	}
}

/// The vertical tab, which PostgreSQL reads as white space.
const VERTICAL_TAB: u8 = 0x0b;

/// The first statement of `sql` and the text after the `;` that ends it. The first statement may
/// hold no token, as in a text that starts with `;`. A text that holds no `;` is one statement
/// and has nothing after it.
pub(crate) fn split_first(sql: &str) -> (&str, &str) {
	let first = statement_at(sql, 0);
	let rest = first.next.and_then(|at| sql.get(at..)).unwrap_or("");
	(first.text, rest)
}

/// The statements of `sql`, each as the text from the end of the one before it, in the order
/// they run. A statement that holds no token, between two `;` or before the first or after the
/// last, is not one.
pub(crate) fn split(sql: &str) -> Vec<&str> {
	let mut statements = Vec::new();
	let mut from = 0;
	loop {
		let statement = statement_at(sql, from);
		if !statement.blank {
			statements.push(statement.text);
		}
		match statement.next {
			Some(next) => from = next,
			None => return statements,
		}
	}
}

#[cfg(test)]
mod tests {
	use std::time::{Duration, Instant};

	use surrealdb_pgsql::ast::stmt::Statement;

	use super::*;

	/// What the parser reads of `sql`: the number of statements, or `None` when it refuses it.
	fn parsed(sql: &str) -> Option<usize> {
		surrealdb_pgsql::parse_statements(sql).ok().map(|statements| statements.len())
	}

	#[test]
	fn the_first_word_is_found_past_comments_however_they_nest() {
		assert_eq!(first_word("-- c\n/* d */ PREPARE s AS select 1"), "PREPARE");
		assert_eq!(first_word("execute s(1)"), "execute");
		assert_eq!(first_word("/* a /* b */ still a */ vacuum;"), "vacuum");
		assert_eq!(first_word("/*a*//*b*/--c\n\t\r\n explain (verbose) x"), "explain");
		assert_eq!(first_word("select*from t"), "select");
		assert_eq!(first_word("analyse"), "analyse");
	}

	#[test]
	fn the_first_word_is_empty_where_the_text_does_not_start_with_one() {
		for sql in [
			"",
			"  ",
			"/* open",
			"/* a /* b */",
			"(select 1)",
			"\"create\" database x",
			"'s'",
			"1",
			"; x",
		] {
			assert_eq!(first_word(sql), "", "{sql:?}");
		}
	}

	#[test]
	fn a_blockless_command_opens_with_its_keywords_past_any_comments() {
		for sql in [
			"CREATE DATABASE d",
			"create database d",
			"DrOp DaTaBaSe IF EXISTS d",
			"CREATE/**/DATABASE d",
			"CREATE /* a /* b */ c */ DATABASE d",
			"-- one\n/* two */ DROP -- three\n DATABASE d",
			"\t\n\r\x0c DROP\x0c\tDATABASE d",
			"drop database d; select 1",
			"CREATE INDEX CONCURRENTLY i ON t (a)",
			"create unique index concurrently if not exists i on t (a)",
			"CREATE/**/UNIQUE/**/INDEX/**/CONCURRENTLY ON t (a)",
			"-- c\nCREATE -- d\n INDEX -- e\n CONCURRENTLY i ON t (a); select 1",
		] {
			assert!(opens_blockless_command(sql), "{sql:?}");
		}
		for sql in [
			"",
			"CREATE",
			"CREATE DATABAS d",
			"CREATE \"database\" d",
			"CREATE TABLE database_t (id int)",
			"CREATE OR REPLACE DATABASE d",
			"CREATE TEMP DATABASE d",
			"DROP TABLE database",
			"DROP SCHEMA database",
			"SELECT 'create database'",
			"(DROP DATABASE d)",
			"EXPLAIN DROP DATABASE d",
			"CREATE /* open DATABASE d",
			"/* open */ */ DROP DATABASE d",
			"CREATE INDEX i ON t (a)",
			"CREATE UNIQUE INDEX i ON t (a)",
			"CREATE INDEX concurrently_idx ON t (a)",
			"CREATE INDEX \"concurrently\" ON t (a)",
			"CREATE UNIQUE CONCURRENTLY INDEX i ON t (a)",
			"DROP INDEX CONCURRENTLY i",
			"REINDEX INDEX CONCURRENTLY i",
			"SELECT 'create index concurrently'",
		] {
			assert!(!opens_blockless_command(sql), "{sql:?}");
		}
	}

	/// The opening the connection looks for is the opening of every text that the parser reads as
	/// a command PostgreSQL refuses in a transaction block, so a statement is not let past it that
	/// the parser would run.
	#[test]
	fn the_texts_the_parser_reads_as_blockless_commands_are_those_that_open_as_one() {
		for sql in [
			"CREATE DATABASE d",
			"CREATE DATABASE d WITH OWNER = o ENCODING = 'UTF8'",
			"CREATE DATABASE d OWNER o TEMPLATE t",
			"CREATE DATABASE \"D x\"",
			"DROP DATABASE d",
			"DROP DATABASE IF EXISTS d",
			"DROP DATABASE d WITH (FORCE)",
			"DROP DATABASE IF EXISTS d WITH (FORCE)",
			"DROP DATABASE d;",
			"CREATE DATABASE d;;",
			"CREATE INDEX CONCURRENTLY i ON t (a)",
			"CREATE INDEX CONCURRENTLY IF NOT EXISTS i ON t (a)",
			"CREATE INDEX CONCURRENTLY ON t (a)",
			"CREATE UNIQUE INDEX CONCURRENTLY i ON t USING btree (a) WHERE a > 0;",
		] {
			let statements = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|error| panic!("{sql:?} is not read: {error}"));
			assert!(
				statements.iter().all(|statement| matches!(
					statement,
					Statement::CreateDatabase(_) | Statement::DropDatabase(_) | Statement::Empty
				) || matches!(statement, Statement::CreateIndex(index) if index.concurrently)),
				"{sql:?}"
			);
			assert!(opens_blockless_command(sql), "{sql:?}");
		}
		for sql in [
			"CREATE TABLE t (id int)",
			"CREATE SCHEMA s",
			"CREATE EXTENSION e",
			"CREATE INDEX i ON t (a)",
			"CREATE UNIQUE INDEX i ON t (a)",
			"DROP TABLE t",
			"DROP SCHEMA s",
			"DROP INDEX i",
			"DROP PROPERTY GRAPH g",
			"CREATE OR REPLACE VIEW v AS SELECT 1",
			"CREATE TEMP TABLE t (id int)",
		] {
			let statements = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|error| panic!("{sql:?} is not read: {error}"));
			assert!(
				!statements.iter().any(|statement| matches!(
					statement,
					Statement::CreateDatabase(_) | Statement::DropDatabase(_)
				) || matches!(statement, Statement::CreateIndex(index) if index.concurrently)),
				"{sql:?}"
			);
			assert!(!opens_blockless_command(sql), "{sql:?}");
		}
	}

	#[test]
	fn a_text_is_split_where_the_parser_splits_it() {
		assert_eq!(split("SELECT 1;"), vec!["SELECT 1"]);
		assert_eq!(
			split("SET client_encoding = 'UTF8'; SELECT 1;"),
			vec!["SET client_encoding = 'UTF8'", " SELECT 1"]
		);
		assert_eq!(
			split("SELECT 'hello;world'; SELECT $$semi;colon$$; SELECT \"a;b\";"),
			vec!["SELECT 'hello;world'", " SELECT $$semi;colon$$", " SELECT \"a;b\""]
		);
		assert_eq!(
			split("BEGIN; INSERT INTO t VALUES (1); COMMIT;"),
			vec!["BEGIN", " INSERT INTO t VALUES (1)", " COMMIT"]
		);
		assert!(split("; ; ; ").is_empty());
		assert!(split("").is_empty());
		// A comment holds no statement, a `;` in one is no boundary, and a comment nests.
		assert_eq!(
			split("-- a;b\nSELECT 1; /* c; /* d; */ e; */ SELECT 2"),
			vec!["-- a;b\nSELECT 1", " /* c; /* d; */ e; */ SELECT 2"]
		);
		assert!(split("-- a\n/* b /* nested */ c */").is_empty());
		// `#` is an operator and a backslash does not escape a quote in a plain string.
		assert_eq!(split("SELECT 1 # 2; SELECT 3"), vec!["SELECT 1 # 2", " SELECT 3"]);
		assert_eq!(split("SELECT 'a\\'; SELECT 2"), vec!["SELECT 'a\\'", " SELECT 2"]);
		assert_eq!(split("SELECT E'a\\'; b'; SELECT 2"), vec!["SELECT E'a\\'; b'", " SELECT 2"]);
		// What the lexer cannot read is kept whole, after the statements that precede it.
		assert_eq!(
			split("SELECT 1; SELECT 'open; DROP DATABASE d"),
			vec!["SELECT 1", " SELECT 'open; DROP DATABASE d"]
		);
		// A vertical tab is white space, as PostgreSQL reads it.
		assert!(split("\x0b;\x0b").is_empty());
		assert!(split("/* a */\x0b/* b */").is_empty());
		assert_eq!(split("\x0b; SELECT 1;\x0b"), vec![" SELECT 1"]);
		assert_eq!(
			split("SELECT 1\x0b; DROP DATABASE d"),
			vec!["SELECT 1\x0b", " DROP DATABASE d"]
		);
		assert_eq!(split("/* open"), vec!["/* open"]);
		assert_eq!(split("SELECT 1 /* x *"), vec!["SELECT 1 /* x *"]);
	}

	#[test]
	fn the_statements_of_a_split_are_those_the_parser_reads() {
		for sql in [
			"SELECT 1; SELECT 2",
			"SELECT 'a\\'; DROP DATABASE d; SELECT 'b'",
			"SELECT 1 /* a /* b */ ; DROP DATABASE d */ ; SELECT 2",
			"SELECT $a$ ; $a$; SELECT 2;; ;",
			"-- ;\nSELECT 1;/**/;SELECT 2",
			"CREATE TABLE t (a text DEFAULT ';'); INSERT INTO t VALUES (';')",
		] {
			let read = surrealdb_pgsql::parse_statements(sql)
				.unwrap_or_else(|error| panic!("{sql:?} is not read: {error}"));
			let read =
				read.iter().filter(|statement| !matches!(statement, Statement::Empty)).count();
			let parts = split(sql);
			assert_eq!(parts.len(), read, "{sql:?}");
			for part in parts {
				assert_eq!(parsed(part), Some(1), "{part:?}");
			}
		}
	}

	#[test]
	fn the_comments_of_a_text_are_taken_out_as_the_lexer_reads_them() {
		let cases = [
			("BEGIN", "BEGIN"),
			("  BEGIN  ;  ", "  BEGIN  ;  "),
			("/* a /* b */ c */ BEGIN", " BEGIN"),
			("BEGIN /* a /* b */ c */", "BEGIN "),
			("BEGIN/**/TRANSACTION", "BEGIN TRANSACTION"),
			("BEGIN -- c\n ISOLATION LEVEL x", "BEGIN ISOLATION LEVEL x"),
			("SET a = 'x -- y /* z */ # w' -- v", "SET a = 'x -- y /* z */ # w' "),
			("SET a = \"b--c\" /*d*/;", "SET a = \"b--c\" ;"),
			("SET a = $$ -- $$ /* x */", "SET a = $$ -- $$ "),
			("SELECT 1 # 2", "SELECT 1 # 2"),
			("/* only */", " "),
			("", ""),
		];
		for (sql, expected) in cases {
			assert_eq!(without_comments(sql).as_deref(), Some(expected), "{sql:?}");
		}
		// A text without a comment is not copied.
		assert!(matches!(without_comments("SELECT 1 ; SELECT 'a'"), Some(Cow::Borrowed(_))));
		// A text the lexer cannot read is not read at all.
		for sql in ["/* open", "SELECT 'open", "BEGIN /* a /* b */", "SELECT \x0b1"] {
			assert_eq!(without_comments(sql), None, "{sql:?}");
		}
	}

	#[test]
	fn the_first_statement_ends_at_the_first_boundary() {
		assert_eq!(split_first("SET a = 1; SELECT 2"), ("SET a = 1", " SELECT 2"));
		assert_eq!(split_first("SELECT 1"), ("SELECT 1", ""));
		assert_eq!(split_first("; SELECT 1"), ("", " SELECT 1"));
		assert_eq!(split_first("SELECT 1;"), ("SELECT 1", ""));
		assert_eq!(split_first("SET a = 1 # x; SELECT 2"), ("SET a = 1 # x", " SELECT 2"));
		assert_eq!(
			split_first("SET a = 1 /* a /* b */ ; c */ ; SELECT 2"),
			("SET a = 1 /* a /* b */ ; c */ ", " SELECT 2")
		);
		assert_eq!(split_first("SELECT 1 /* x *"), ("SELECT 1 /* x *", ""));
		assert_eq!(split_first(""), ("", ""));
	}

	/// A comment, however long, is skipped in time linear in its length: a text with a megabyte of
	/// it is read by each function in a time no longer than the lexer takes to skip it, where a
	/// scan that looks again from each position of the comment takes minutes.
	#[test]
	fn a_long_comment_is_skipped_in_linear_time() {
		let started = Instant::now();
		let block = format!("/*{}*/", "x".repeat(1 << 20));
		let nested = format!("{}{}", "/*".repeat(1 << 19), "*/".repeat(1 << 19));
		let line = format!("--{}\n", "x".repeat(1 << 20));
		let blanks = " ".repeat(1 << 20);
		for pad in [&block, &nested, &line, &blanks] {
			let sql = format!("{pad} DROP {pad} DATABASE d {pad} ; SELECT 1");
			assert_eq!(first_word(&sql), "DROP");
			assert!(opens_blockless_command(&sql));
			assert_eq!(split(&sql).len(), 2);
			let text = without_comments(&sql).expect("a readable text");
			assert_eq!(
				text.split_whitespace().collect::<Vec<_>>(),
				["DROP", "DATABASE", "d", ";", "SELECT", "1"]
			);
			let (first, rest) = split_first(&sql);
			assert!(first.contains("DATABASE d"));
			assert_eq!(rest, " SELECT 1");
		}
		// A run of vertical tabs, which the lexer reads one at a time, is no slower per byte.
		let tabs = "\x0b".repeat(1 << 20);
		assert_eq!(split(&format!("{tabs};{tabs}SELECT 1{tabs}")).len(), 1);
		assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
	}
}
