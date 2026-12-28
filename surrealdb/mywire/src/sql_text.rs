//! How the listener reads the text of a statement before it runs: where the statement begins, the
//! words that classify it, and the statements a request holds.
//!
//! MySQL reads a statement through its lexer, which skips whitespace and comments, and an
//! executable comment (`/*! ... */`, or `/*!80000 ... */` for a version the server runs) is the
//! text it holds. Everything here reads the text through the lexer of the MySQL front end, never
//! by searching it: a `/*!` inside an ordinary comment, a line comment or a string does not make
//! an executable comment, a `--` that no space follows is not a comment, and a comment mark inside
//! a string is part of the string.

use std::borrow::Cow;

use surrealdb_mysql::lexer::{Lexer, TokenKind, expand_executable_comments as expand};

/// `sql` as the server reads it, with each executable comment read as the text it holds, and
/// every byte that is not the mark of one at the offset it had. The text is `sql` itself when it
/// holds no executable comment, and when the lexer refuses it (the parser refuses it with the
/// error to report).
pub(crate) fn expand_executable_comments(sql: &str) -> Cow<'_, str> {
	expand(sql).unwrap_or(Cow::Borrowed(sql))
}

/// `sql` from its first token on, past the whitespace and comments the lexer skips in front of
/// it. The text is empty when `sql` holds no token, or when the lexer refuses what is in front of
/// the first one (an unclosed comment holds no statement).
///
/// An executable comment the server runs is entered, not skipped: its content holds the first
/// token, and the `*/` that closes it stays in the returned text. A caller that reads the head
/// as text, and not as tokens, reads what [`expand_executable_comments`] returns.
pub(crate) fn statement_head(sql: &str) -> &str {
	let Ok(first) = Lexer::new(sql).next_token() else {
		return "";
	};
	sql.get(first.span.start..).unwrap_or("")
}

/// The source text of the first token of `sql`, with the same reading of the text in front of it
/// as [`statement_head`]; empty when `sql` holds no token. Reading one token costs the same
/// however long the request is, which is what a gate that most statements fail at its first word
/// needs.
pub(crate) fn first_word(sql: &str) -> &str {
	let Ok(first) = Lexer::new(sql).next_token() else {
		return "";
	};
	sql.get(first.span.start..first.span.end).unwrap_or("")
}

/// The statements of `sql`, split at the semicolons the lexer reads as such, each as the source
/// text of its tokens: comments are gone and an executable comment holds its tokens. An empty
/// statement is an empty list. `None` when the lexer refuses the text.
pub(crate) fn statement_words(sql: &str) -> Option<Vec<Vec<&str>>> {
	let tokens = surrealdb_mysql::tokenize(sql).ok()?;
	let mut statements = vec![Vec::new()];
	for token in &tokens {
		if token.kind == TokenKind::Eof {
			break;
		} else if token.kind == TokenKind::Semicolon {
			statements.push(Vec::new());
		} else {
			let word = sql.get(token.span.start..token.span.end)?;
			statements.last_mut()?.push(word);
		}
	}
	Some(statements)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn the_head_of_a_statement_starts_at_its_first_token() {
		for sql in [
			"UPDATE t SET a = 1",
			"  UPDATE t SET a = 1",
			"/* tag */ UPDATE t SET a = 1",
			"-- x\nUPDATE t SET a = 1",
			"# x\nUPDATE t SET a = 1",
			"\n  /* a */ -- b\n UPDATE t SET a = 1",
			"/*+ hint */ /* b */UPDATE t SET a = 1",
			// A `/*!` that an ordinary comment, a line comment or a hash comment holds opens
			// nothing, and the comment ends at the first `*/`.
			"/* x /*! y */ UPDATE t SET a = 1",
			"/* a */ /* /*! */ UPDATE t SET a = 1",
			"-- c /*! d\nUPDATE t SET a = 1",
			"# c /*! d\nUPDATE t SET a = 1",
			// A version past the server's makes an ordinary comment.
			"/*!99999 x */ UPDATE t SET a = 1",
			// MariaDB's version comment is an ordinary comment to MySQL.
			"/*M!100000 x */ UPDATE t SET a = 1",
		] {
			assert_eq!(statement_head(sql), "UPDATE t SET a = 1", "{sql:?}");
		}
		// A `--` that no space follows is not a comment, and a comment in the middle stays.
		assert_eq!(statement_head("--1 UPDATE"), "--1 UPDATE");
		assert_eq!(statement_head("UPDATE /* x */ t"), "UPDATE /* x */ t");
		// An executable comment the server runs is entered: its content holds the head, and its
		// closing `*/` stays in the text.
		assert_eq!(statement_head("/*! UPDATE t SET a = 1 */"), "UPDATE t SET a = 1 */");
		assert_eq!(statement_head("/*!80000 UPDATE t SET a = 1 */"), "UPDATE t SET a = 1 */");
		// An unclosed comment, and text with no token, hold no statement.
		assert_eq!(statement_head("/* c */"), "");
		assert_eq!(statement_head("/* UPDATE t SET a = 1"), "");
		assert_eq!(statement_head("/* x /*! y */ /* UPDATE"), "");
		assert_eq!(statement_head(""), "");
	}

	#[test]
	fn an_executable_comment_is_the_statement_it_holds_once_expanded() {
		for (sql, statement) in [
			("/*! SET autocommit = 0*/", "SET autocommit = 0"),
			("/*!80000 UPDATE t SET a = 1 */", "UPDATE t SET a = 1"),
			("/* c */ /*!80000 USE d */", "USE d"),
			("/* x /*! y */ /*! USE d */", "USE d"),
			("-- c /*! d\n/*! USE d */", "USE d"),
		] {
			let expanded = expand_executable_comments(sql);
			assert_eq!(statement_head(&expanded).trim_end(), statement, "{sql:?}");
			assert_eq!(expanded.len(), sql.len(), "{sql:?}");
		}
		// Nothing but the marks changes, so an offset in the text is the same offset in the SQL.
		assert_eq!(
			expand_executable_comments("SELECT /*!50000 1 */ + 1"),
			format!("SELECT {} 1 {} + 1", " ".repeat(8), " ".repeat(2))
		);
		// A version past the server's, the comments that merely hold the marks, and a string that
		// holds them are left as written.
		for sql in [
			"/*!99999 UPDATE t SET a = 1 */",
			"/* x /*! y */ UPDATE t SET a = 1",
			"-- c /*! d\nUPDATE t SET a = 1",
			"# c /*! d\nUPDATE t SET a = 1",
			"SET @v = '/*! x */'",
			"SELECT 1",
			// The lexer refuses it, so it is left to the parser to refuse.
			"/*! SELECT 1",
			"/*! SELECT 'x */",
		] {
			assert!(matches!(expand_executable_comments(sql), Cow::Borrowed(_)), "{sql:?}");
		}
	}

	#[test]
	fn the_first_word_is_the_first_token_past_the_comments_in_front_of_it() {
		for sql in [
			"BEGIN WORK",
			"  /* tag */ BEGIN WORK",
			"/* x /*! y */ BEGIN WORK",
			"-- c /*! d\nBEGIN WORK",
			"# c\nBEGIN WORK",
			"/*! BEGIN WORK */",
			"/*!80000 BEGIN WORK */",
			"/*!99999 x */ BEGIN WORK",
		] {
			assert_eq!(first_word(sql), "BEGIN", "{sql:?}");
		}
		assert_eq!(first_word("`a b` c"), "`a b`");
		assert_eq!(first_word("'a b' c"), "'a b'");
		assert_eq!(first_word("; BEGIN"), ";");
		assert_eq!(first_word("--1 BEGIN"), "-");
		assert_eq!(first_word("/* open BEGIN"), "");
		assert_eq!(first_word("/* c */"), "");
		assert_eq!(first_word(""), "");
	}

	#[test]
	fn the_words_of_a_statement_are_its_tokens_without_comments() {
		assert_eq!(
			statement_words("/* c */ SAVEPOINT `a b` /* d */ ; -- x\n SELECT 1"),
			Some(vec![vec!["SAVEPOINT", "`a b`"], vec!["SELECT", "1"]])
		);
		// An executable comment holds its tokens; an ordinary one that holds the marks holds none.
		assert_eq!(statement_words("/*!80000 BEGIN */"), Some(vec![vec!["BEGIN"]]));
		assert_eq!(statement_words("/* /*! */ BEGIN"), Some(vec![vec!["BEGIN"]]));
		assert_eq!(statement_words("-- /*! x\nBEGIN"), Some(vec![vec!["BEGIN"]]));
		// A string keeps its comment marks and its semicolons.
		assert_eq!(
			statement_words("SELECT '/*'; GRANT ALL TO u; SELECT '*/'"),
			Some(vec![
				vec!["SELECT", "'/*'"],
				vec!["GRANT", "ALL", "TO", "u"],
				vec!["SELECT", "'*/'"],
			])
		);
		assert_eq!(statement_words("SELECT ';'"), Some(vec![vec!["SELECT", "';'"]]));
		// `--1` is a minus and a minus, not a comment.
		assert_eq!(
			statement_words("SELECT 1--1; GRANT ALL TO u"),
			Some(vec![vec!["SELECT", "1", "-", "-", "1"], vec!["GRANT", "ALL", "TO", "u"]])
		);
		assert_eq!(statement_words("a;;b;"), Some(vec![vec!["a"], vec![], vec!["b"], vec![]]));
		assert_eq!(statement_words(""), Some(vec![vec![]]));
		assert_eq!(statement_words("/* open"), None);
		assert_eq!(statement_words("SELECT 'open"), None);
	}
}
