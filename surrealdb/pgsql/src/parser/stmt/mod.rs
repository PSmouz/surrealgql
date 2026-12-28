//! Top-level PostgreSQL statement parser dispatching to specific statement kinds.

pub mod comment;
pub mod copy;
pub mod ddl;
pub mod delete;
pub mod graph;
pub mod insert;
pub mod misc;
pub mod select;
pub mod tx;
pub mod update;

use crate::ast::stmt::{CommonTableExpr, DoStmt, Statement, UnsupportedStmt, WithClause};
use crate::error::{ErrorKind, ParseError, ParseResult};
use crate::lexer::keyword::Keyword;
use crate::lexer::token::TokenKind;
use crate::parser::Parser;
use crate::span::Span;

impl<'a> Parser<'a> {
	/// Parse a single top-level SQL statement.
	pub fn parse_statement(&mut self) -> ParseResult<Statement> {
		self.enter_recursion(self.peek().span)?;
		let res = self.parse_statement_inner();
		self.leave_recursion();
		res
	}

	fn parse_statement_inner(&mut self) -> ParseResult<Statement> {
		if self.peek().is_eof() || self.peek().kind == TokenKind::Semi {
			return Ok(Statement::Empty);
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::With) {
			let with = self.parse_with_clause()?;
			if matches!(
				self.peek().kind,
				TokenKind::Keyword(Keyword::Select | Keyword::Values) | TokenKind::LParen
			) {
				let mut s = self.parse_select_stmt()?;
				s.span = with.span.merge(s.span);
				Ok(Statement::Select(Box::new(s.with_ctes(with))))
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Insert) {
				let mut s = self.parse_insert_stmt()?;
				s.span = with.span.merge(s.span);
				s.with = Some(with);
				Ok(Statement::Insert(Box::new(s)))
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Update) {
				let mut s = self.parse_update_stmt()?;
				s.span = with.span.merge(s.span);
				s.with = Some(with);
				Ok(Statement::Update(Box::new(s)))
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Delete) {
				let mut s = self.parse_delete_stmt()?;
				s.span = with.span.merge(s.span);
				s.with = Some(with);
				Ok(Statement::Delete(Box::new(s)))
			} else {
				Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "SELECT, INSERT, UPDATE, or DELETE after WITH clause",
						found: self.peek().kind.to_string(),
					},
				))
			}
		} else if matches!(
			self.peek().kind,
			TokenKind::Keyword(Keyword::Select | Keyword::Values) | TokenKind::LParen
		) {
			let s = self.parse_select_stmt()?;
			Ok(Statement::Select(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Insert) {
			let s = self.parse_insert_stmt()?;
			Ok(Statement::Insert(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Update) {
			let s = self.parse_update_stmt()?;
			Ok(Statement::Update(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Delete) {
			let s = self.parse_delete_stmt()?;
			Ok(Statement::Delete(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Truncate) {
			let s = self.parse_truncate_stmt()?;
			Ok(Statement::Truncate(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Create) {
			self.parse_create_stmt()
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Alter) {
			let is_domain = matches!(
				&self.peek2()?.kind,
				TokenKind::Ident(word) if word.eq_ignore_ascii_case("domain")
			);
			if let Some(feature) = self.unsupported_alter_feature()? {
				let start = self.peek().span;
				self.skip_unsupported_statement(start, feature)
			} else if self.peek2()?.kind == TokenKind::Keyword(Keyword::Type) {
				self.parse_alter_type_stmt()
			} else if self.peek2()?.kind == TokenKind::Keyword(Keyword::Index) {
				self.parse_alter_index_stmt()
			} else if self.peek2()?.kind == TokenKind::Keyword(Keyword::Sequence) {
				self.parse_alter_sequence_stmt()
			} else if self.peek2()?.kind == TokenKind::Keyword(Keyword::Policy) {
				self.parse_alter_policy_stmt()
			} else if self.peek2()?.kind == TokenKind::Keyword(Keyword::Role) {
				self.parse_alter_role_stmt()
			} else if is_domain {
				let s = self.parse_alter_domain_stmt()?;
				Ok(Statement::AlterDomain(Box::new(s)))
			} else {
				let s = self.parse_alter_table_stmt()?;
				Ok(Statement::AlterTable(Box::new(s)))
			}
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Drop) {
			self.parse_drop_stmt()
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Comment) {
			let s = self.parse_comment_on_stmt()?;
			Ok(Statement::CommentOn(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Grant) {
			let s = self.parse_grant_stmt()?;
			Ok(Statement::Grant(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Revoke) {
			let s = self.parse_revoke_stmt()?;
			Ok(Statement::Revoke(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Refresh) {
			let s = self.parse_refresh_materialized_view_stmt()?;
			Ok(Statement::RefreshMaterializedView(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Prepare) {
			let s = self.parse_prepare_stmt()?;
			Ok(Statement::Prepare(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Execute) {
			let s = self.parse_execute_stmt()?;
			Ok(Statement::Execute(s))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Deallocate) {
			let s = self.parse_deallocate_stmt()?;
			Ok(Statement::Deallocate(s))
		} else if matches!(
			self.peek().kind,
			TokenKind::Keyword(
				Keyword::Begin
					| Keyword::Start
					| Keyword::Commit
					| Keyword::End | Keyword::Rollback
					| Keyword::Abort
					| Keyword::Savepoint
					| Keyword::Release,
			)
		) {
			let s = self.parse_transaction_stmt()?;
			Ok(Statement::Transaction(s))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Set) {
			let s = self.parse_set_stmt()?;
			Ok(Statement::Set(s))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Show) {
			let s = self.parse_show_stmt()?;
			Ok(Statement::Show(s))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Reset) {
			let s = self.parse_reset_stmt()?;
			Ok(Statement::Reset(s))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Discard) {
			let s = self.parse_discard_stmt()?;
			Ok(Statement::Discard(s))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Explain) {
			let s = self.parse_explain_stmt()?;
			Ok(Statement::Explain(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Copy) {
			let s = self.parse_copy_stmt()?;
			Ok(Statement::Copy(Box::new(s)))
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Do) {
			self.parse_do_stmt()
		} else if let Some(feature) = self.unsupported_statement_feature() {
			let start = self.peek().span;
			self.skip_unsupported_statement(start, feature)
		} else {
			Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "SQL statement starting keyword",
					found: self.peek().kind.to_string(),
				},
			))
		}
	}

	/// Parse PostgreSQL `DO [LANGUAGE lang] <body> [LANGUAGE lang]`.
	fn parse_do_stmt(&mut self) -> ParseResult<Statement> {
		let start = self.peek().span;
		self.bump()?; // DO
		let mut language = None;
		let mut body = None;
		loop {
			if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("language"))
			{
				self.bump()?;
				let (lang, _) = self.parse_ident()?;
				language = Some(lang);
			} else if let TokenKind::DollarQuotedString {
				content,
				..
			} = &self.peek().kind
			{
				body = Some((*content).to_owned());
				self.bump()?;
			} else if let TokenKind::StringConstant(s) = &self.peek().kind {
				body = Some(s.clone());
				self.bump()?;
			} else {
				break;
			}
		}
		let Some(body) = body else {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "code string literal in DO block",
					found: self.peek().kind.to_string(),
				},
			));
		};
		let span = start.merge(self.peek().span);
		Ok(Statement::Do(Box::new(DoStmt {
			language,
			body,
			span,
		})))
	}

	/// Parse `ALTER INDEX [IF EXISTS] name RENAME TO new_name`; any other `ALTER INDEX`
	/// sub-form is deferred as an unsupported `ALTER INDEX` statement.
	fn parse_alter_index_stmt(&mut self) -> ParseResult<Statement> {
		let start = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?.span;
		self.expect(&TokenKind::Keyword(Keyword::Index), "'INDEX'")?;
		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};
		let name = self.parse_qualified_name()?;
		if self.eat(&TokenKind::Keyword(Keyword::Rename))? {
			self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
			let (new_name, end) = self.parse_ident()?;
			return Ok(Statement::AlterIndex(Box::new(crate::ast::stmt::AlterIndexStmt {
				name,
				if_exists,
				new_name,
				span: start.merge(end),
			})));
		}
		self.skip_unsupported_statement(start, "ALTER INDEX")
	}

	/// The feature a statement is refused as when it begins with a single keyword of a statement
	/// the wire does not carry out, or `None` when it begins otherwise.
	fn unsupported_statement_feature(&self) -> Option<&'static str> {
		const HEADS: [(Keyword, &str); 6] = [
			(Keyword::Reindex, "REINDEX"),
			(Keyword::Cluster, "CLUSTER"),
			(Keyword::Checkpoint, "CHECKPOINT"),
			(Keyword::Listen, "LISTEN"),
			(Keyword::Unlisten, "UNLISTEN"),
			(Keyword::Notify, "NOTIFY"),
		];
		let kind = &self.peek().kind;
		HEADS
			.iter()
			.find(|(head, _)| *kind == TokenKind::Keyword(*head))
			.map(|(_, feature)| *feature)
	}

	/// The feature an `ALTER` statement is refused as, from the keyword after `ALTER`, or `None`
	/// when the wire carries that `ALTER` statement out or does not know it.
	fn unsupported_alter_feature(&mut self) -> ParseResult<Option<&'static str>> {
		const OBJECTS: [(Keyword, &str); 4] = [
			(Keyword::System, "ALTER SYSTEM"),
			(Keyword::Tablespace, "ALTER TABLESPACE"),
			(Keyword::User, "ALTER USER"),
			(Keyword::Group, "ALTER GROUP"),
		];
		let kind = &self.peek2()?.kind;
		Ok(OBJECTS
			.iter()
			.find(|(object, _)| *kind == TokenKind::Keyword(*object))
			.map(|(_, feature)| *feature))
	}

	/// Read the rest of the statement, up to the next `;` or the end of the input, without
	/// interpreting it, and answer it as the unsupported statement `feature`. `start` is where the
	/// statement began.
	///
	/// A token the lexer cannot read is still an error.
	pub(crate) fn skip_unsupported_statement(
		&mut self,
		start: Span,
		feature: &'static str,
	) -> ParseResult<Statement> {
		let mut end = start;
		while !self.peek().is_eof() && self.peek().kind != TokenKind::Semi {
			end = self.bump()?.span;
		}
		Ok(Statement::Unsupported(Box::new(UnsupportedStmt {
			feature,
			span: start.merge(end),
		})))
	}

	/// Read tokens, without interpreting them, up to the `,` that ends the current clause of a
	/// comma-separated list, the `)` that closes the enclosing list, or the end of the statement.
	/// Parentheses opened inside the clause are read through to their close.
	pub(crate) fn skip_clause(&mut self) -> ParseResult<()> {
		let mut depth = 0usize;
		while !self.peek().is_eof() {
			let kind = &self.peek().kind;
			let at_end = *kind == TokenKind::Semi
				|| (depth == 0 && (*kind == TokenKind::Comma || *kind == TokenKind::RParen));
			if at_end {
				break;
			}
			if *kind == TokenKind::LParen {
				depth += 1;
			} else if *kind == TokenKind::RParen {
				depth -= 1;
			}
			self.bump()?;
		}
		Ok(())
	}

	/// Read a parenthesized list, from its `(` to the `)` that closes it, without interpreting
	/// it, and return the span of that `)`.
	pub(crate) fn skip_parenthesized(&mut self) -> ParseResult<Span> {
		self.expect(&TokenKind::LParen, "'('")?;
		let mut depth = 1usize;
		loop {
			if self.peek().is_eof() {
				return Err(ParseError::new(self.peek().span, ErrorKind::UnexpectedEof("')'")));
			}
			let token = self.bump()?;
			if token.kind == TokenKind::LParen {
				depth += 1;
			} else if token.kind == TokenKind::RParen {
				depth -= 1;
				if depth == 0 {
					return Ok(token.span);
				}
			}
		}
	}

	/// Parse a `WITH [RECURSIVE] cte_name AS (...)` clause.
	pub fn parse_with_clause(&mut self) -> ParseResult<WithClause> {
		let with_tok = self.expect(&TokenKind::Keyword(Keyword::With), "'WITH'")?;
		let recursive = self.eat(&TokenKind::Keyword(Keyword::Recursive))?;

		let mut ctes = Vec::new();
		loop {
			let (name, name_span) = self.parse_ident()?;
			let mut columns = Vec::new();

			if self.eat(&TokenKind::LParen)? {
				loop {
					let (col, _) = self.parse_ident()?;
					columns.push(col);
					if !self.eat(&TokenKind::Comma)? {
						break;
					}
				}
				self.expect(&TokenKind::RParen, "')'")?;
			}

			self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;

			let materialized = if self.eat(&TokenKind::Keyword(Keyword::Materialized))? {
				Some(true)
			} else if self.eat(&TokenKind::Keyword(Keyword::Not))? {
				self.expect(&TokenKind::Keyword(Keyword::Materialized), "'MATERIALIZED'")?;
				Some(false)
			} else {
				None
			};

			self.expect(&TokenKind::LParen, "'('")?;
			let query = self.parse_statement()?;
			let rparen = self.expect(&TokenKind::RParen, "')'")?;

			let span = name_span.merge(rparen.span);
			ctes.push(CommonTableExpr {
				name,
				columns,
				materialized,
				query: Box::new(query),
				span,
			});

			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}

		let end_span = ctes.last().map(|c| c.span).unwrap_or(with_tok.span);
		let span = with_tok.span.merge(end_span);

		Ok(WithClause {
			recursive,
			ctes,
			span,
		})
	}

	/// Parse a sequence of statements separated by semicolons.
	pub fn parse_statements(&mut self) -> ParseResult<Vec<Statement>> {
		let mut stmts = Vec::new();

		while !self.peek().is_eof() {
			if self.eat(&TokenKind::Semi)? {
				continue;
			}

			let stmt = self.parse_statement()?;
			if stmt != Statement::Empty {
				stmts.push(stmt);
			}

			// Require semicolon between statements if not at EOF
			if !self.peek().is_eof() && !self.eat(&TokenKind::Semi)? {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: ";",
						found: self.peek().kind.to_string(),
					},
				));
			}
		}

		Ok(stmts)
	}
}
