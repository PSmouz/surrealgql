//! PostgreSQL `COMMENT ON` statement parser.
//!
//! gram.y: CommentStmt, comment_text, object_type_any_name

use crate::ast::stmt::{CommentObjectType, CommentOnStmt};
use crate::error::{ErrorKind, ParseError, ParseResult};
use crate::lexer::keyword::Keyword;
use crate::lexer::token::TokenKind;
use crate::parser::Parser;

impl<'a> Parser<'a> {
	/// Parse a PostgreSQL `COMMENT ON object name IS 'text' | NULL` statement.
	///
	/// The object is a table, a view, a materialized view, a column, an index, a schema, a type, a
	/// domain or a sequence. The text is a string constant (a plain, an `E'...'` or a dollar-quoted
	/// one) or `NULL`; any other expression is a syntax error, as it is in PostgreSQL.
	///
	/// gram.y: CommentStmt (COMMENT ON object_type_any_name any_name IS comment_text, COMMENT ON
	/// COLUMN any_name IS comment_text, COMMENT ON SCHEMA name IS comment_text, COMMENT ON TYPE_P
	/// Typename IS comment_text, COMMENT ON DOMAIN_P Typename IS comment_text)
	pub fn parse_comment_on_stmt(&mut self) -> ParseResult<CommentOnStmt> {
		let comment_tok = self.expect(&TokenKind::Keyword(Keyword::Comment), "'COMMENT'")?;
		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;

		let object_type = if self.eat(&TokenKind::Keyword(Keyword::Table))? {
			CommentObjectType::Table
		} else if self.eat(&TokenKind::Keyword(Keyword::View))? {
			CommentObjectType::View
		} else if self.eat(&TokenKind::Keyword(Keyword::Materialized))? {
			self.expect(&TokenKind::Keyword(Keyword::View), "'VIEW'")?;
			CommentObjectType::MaterializedView
		} else if self.eat(&TokenKind::Keyword(Keyword::Column))? {
			CommentObjectType::Column
		} else if self.eat(&TokenKind::Keyword(Keyword::Index))? {
			CommentObjectType::Index
		} else if self.eat(&TokenKind::Keyword(Keyword::Schema))? {
			CommentObjectType::Schema
		} else if self.eat(&TokenKind::Keyword(Keyword::Type))? {
			CommentObjectType::Type
		} else if self.eat(&TokenKind::Keyword(Keyword::Sequence))? {
			CommentObjectType::Sequence
		} else if matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("domain"))
		{
			self.bump()?;
			CommentObjectType::Domain
		} else {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "TABLE, VIEW, MATERIALIZED VIEW, COLUMN, INDEX, SCHEMA, TYPE, DOMAIN, or SEQUENCE",
					found: self.peek().kind.to_string(),
				},
			));
		};

		let name = self.parse_qualified_name()?;
		// A column is named after its table; PostgreSQL refuses the bare name as a syntax error.
		if object_type == CommentObjectType::Column && name.parts.len() < 2 {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "'.', a column name is qualified by its table",
					found: self.peek().kind.to_string(),
				},
			));
		}
		self.expect(&TokenKind::Keyword(Keyword::Is), "'IS'")?;

		// gram.y: comment_text: Sconst | NULL_P
		let (comment, end_span) = if self.peek().kind == TokenKind::Keyword(Keyword::Null) {
			(None, self.bump()?.span)
		} else {
			let (text, span) = self.parse_string_constant()?;
			(Some(text), span)
		};

		Ok(CommentOnStmt {
			object_type,
			name,
			comment,
			span: comment_tok.span.merge(end_span),
		})
	}
}
