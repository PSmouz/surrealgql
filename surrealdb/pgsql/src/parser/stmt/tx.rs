//! PostgreSQL Transaction statement parser (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`).
//!
//! gram.y: TransactionStmt

use crate::ast::stmt::{IsolationLevel, TransactionStmt};
use crate::error::ParseResult;
use crate::lexer::keyword::Keyword;
use crate::lexer::token::TokenKind;
use crate::parser::Parser;

impl<'a> Parser<'a> {
	/// Parse a PostgreSQL transaction management statement.
	///
	/// gram.y: TransactionStmt
	pub fn parse_transaction_stmt(&mut self) -> ParseResult<TransactionStmt> {
		let tok = self.peek().clone();

		if matches!(tok.kind, TokenKind::Keyword(Keyword::Begin | Keyword::Start)) {
			let start_tok = self.bump()?;
			self.eat(&TokenKind::Keyword(Keyword::Work))?;
			self.eat(&TokenKind::Keyword(Keyword::Transaction))?;
			let mut read_only = false;
			let mut isolation = None;
			let unsupported = |span, message: &'static str| {
				crate::error::ParseError::new(
					span,
					crate::error::ErrorKind::InvalidStatement(message),
				)
			};
			while self.peek().kind != TokenKind::Semi && !self.peek().is_eof() {
				if self.eat(&TokenKind::Keyword(Keyword::Isolation))? {
					if !self.eat(&TokenKind::Keyword(Keyword::Level))? {
						return Err(unsupported(
							self.peek().span,
							"expected LEVEL after ISOLATION",
						));
					}
					isolation = Some(if self.eat(&TokenKind::Keyword(Keyword::Serializable))? {
						IsolationLevel::Serializable
					} else if matches!(&self.peek().kind, TokenKind::Ident(id) if id.eq_ignore_ascii_case("repeatable"))
					{
						self.bump()?;
						if !self.eat(&TokenKind::Keyword(Keyword::Read))? {
							return Err(unsupported(
								self.peek().span,
								"expected READ after REPEATABLE",
							));
						}
						IsolationLevel::RepeatableRead
					} else if self.eat(&TokenKind::Keyword(Keyword::Read))? {
						if self.eat(&TokenKind::Keyword(Keyword::Committed))? {
							IsolationLevel::ReadCommitted
						} else if self.eat(&TokenKind::Keyword(Keyword::Uncommitted))? {
							IsolationLevel::ReadUncommitted
						} else {
							return Err(unsupported(
								self.peek().span,
								"expected COMMITTED or UNCOMMITTED after READ",
							));
						}
					} else {
						return Err(unsupported(
							self.peek().span,
							"unsupported transaction isolation level",
						));
					});
				} else if self.eat(&TokenKind::Keyword(Keyword::Read))? {
					if self.eat(&TokenKind::Keyword(Keyword::Only))? {
						read_only = true;
					} else if self.eat(&TokenKind::Keyword(Keyword::Write))? {
						read_only = false;
					} else {
						return Err(unsupported(
							self.peek().span,
							"expected ONLY or WRITE after READ",
						));
					}
				} else if self.eat(&TokenKind::Keyword(Keyword::Not))? {
					if !self.eat(&TokenKind::Keyword(Keyword::Deferrable))? {
						return Err(unsupported(self.peek().span, "expected DEFERRABLE after NOT"));
					}
				} else if self.eat(&TokenKind::Keyword(Keyword::Deferrable))?
					|| self.eat(&TokenKind::Comma)?
				{
					// Read and dropped, as the comment below says of `DEFERRABLE`; a comma only
					// separates two modes.
				} else {
					break;
				}
			}
			// `[NOT] DEFERRABLE` is read and dropped: PostgreSQL accepts it on any transaction
			// and acts on it only for a serializable read-only one, where it makes the
			// transaction wait for a snapshot that cannot fail serialization. The datastore
			// never waits for one, so the mode has no effect to carry.
			self.expect_tx_stmt_end()?;
			let span = start_tok.span.merge(self.peek().span);
			Ok(TransactionStmt::Begin {
				read_only,
				isolation,
				span,
			})
		} else if matches!(tok.kind, TokenKind::Keyword(Keyword::Commit | Keyword::End)) {
			let start_tok = self.bump()?;
			self.eat(&TokenKind::Keyword(Keyword::Work))?;
			self.eat(&TokenKind::Keyword(Keyword::Transaction))?;
			if self.eat(&TokenKind::Keyword(Keyword::And))? {
				if self.eat(&TokenKind::Keyword(Keyword::No))? {
					self.eat(&TokenKind::Keyword(Keyword::Chain))?;
				} else if self.eat(&TokenKind::Keyword(Keyword::Chain))? {
					return Err(crate::error::ParseError::new(
						self.peek().span,
						crate::error::ErrorKind::InvalidStatement(
							"chained transactions are not supported",
						),
					));
				}
			}
			self.expect_tx_stmt_end()?;
			let span = start_tok.span.merge(self.peek().span);
			Ok(TransactionStmt::Commit {
				span,
			})
		} else if matches!(tok.kind, TokenKind::Keyword(Keyword::Rollback | Keyword::Abort)) {
			let start_tok = self.bump()?;
			self.eat(&TokenKind::Keyword(Keyword::Work))?;
			self.eat(&TokenKind::Keyword(Keyword::Transaction))?;

			// Check for ROLLBACK TO [SAVEPOINT] name
			if self.eat(&TokenKind::Keyword(Keyword::To))? {
				self.eat(&TokenKind::Keyword(Keyword::Savepoint))?;
				let (name, name_span) = self.parse_ident()?;
				self.expect_tx_stmt_end()?;
				let span = start_tok.span.merge(name_span);
				return Ok(TransactionStmt::RollbackToSavepoint {
					name,
					span,
				});
			}

			if self.eat(&TokenKind::Keyword(Keyword::And))? {
				if self.eat(&TokenKind::Keyword(Keyword::No))? {
					self.eat(&TokenKind::Keyword(Keyword::Chain))?;
				} else if self.eat(&TokenKind::Keyword(Keyword::Chain))? {
					return Err(crate::error::ParseError::new(
						self.peek().span,
						crate::error::ErrorKind::InvalidStatement(
							"chained transactions are not supported",
						),
					));
				}
			}
			self.expect_tx_stmt_end()?;
			let span = start_tok.span.merge(self.peek().span);
			Ok(TransactionStmt::Rollback {
				span,
			})
		} else if tok.kind == TokenKind::Keyword(Keyword::Savepoint) {
			let start_tok = self.bump()?;
			let (name, name_span) = self.parse_ident()?;
			self.expect_tx_stmt_end()?;
			let span = start_tok.span.merge(name_span);
			Ok(TransactionStmt::Savepoint {
				name,
				span,
			})
		} else if tok.kind == TokenKind::Keyword(Keyword::Release) {
			let start_tok = self.bump()?;
			self.eat(&TokenKind::Keyword(Keyword::Savepoint))?;
			let (name, name_span) = self.parse_ident()?;
			self.expect_tx_stmt_end()?;
			let span = start_tok.span.merge(name_span);
			Ok(TransactionStmt::ReleaseSavepoint {
				name,
				span,
			})
		} else {
			Err(crate::error::ParseError::new(
				tok.span,
				crate::error::ErrorKind::UnexpectedToken {
					expected: "transaction control keyword",
					found: tok.kind.to_string(),
				},
			))
		}
	}

	/// Verify that a transaction statement has no unexpected trailing clauses or tokens before `;`
	/// or EOF.
	fn expect_tx_stmt_end(&self) -> ParseResult<()> {
		if self.peek().kind != TokenKind::Semi && !self.peek().is_eof() {
			Err(crate::error::ParseError::new(
				self.peek().span,
				crate::error::ErrorKind::InvalidStatement(
					"unsupported transaction mode or unexpected token after transaction statement",
				),
			))
		} else {
			Ok(())
		}
	}
}
