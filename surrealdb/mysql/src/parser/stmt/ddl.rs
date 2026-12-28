//! DDL statement parser (CREATE, DROP, USE, SET) for MySQL.

use crate::ast::stmt::{
	AlterTableAction, AlterTableStmt, ColumnDef, CreateDatabaseStmt, CreateIndexStmt,
	CreateTableStmt, CreateUserStmt, CreateViewStmt, DeallocateStmt, DropDatabaseStmt,
	DropIndexStmt, DropTableStmt, DropUserStmt, DropViewStmt, ExecuteStmt, GeneratedColumn,
	GeneratedStorage, GrantStmt, IndexKeyPart, IndexKind, LockTablesStmt, OnUpdateTimestamp,
	PrepareStmt, QualifiedName, RevokeStmt, SetStmt, TableConstraint, TableIndex, TableLock,
	TableLockType, UnlockTablesStmt, UseStmt, VariableTarget,
};
use crate::ast::{Expr, Literal};
use crate::lexer::keyword::Keyword;
use crate::lexer::token::TokenKind;
use crate::parser::Parser;
use crate::parser::error::{ErrorKind, ParseError, ParseResult};

/// The type names of more than one word a column may declare, in lower case. A word that extends
/// one of them, such as `varying` after `national character`, is read into the same name.
const MULTI_WORD_TYPES: [&str; 9] = [
	"double precision",
	"national char",
	"national char varying",
	"national character",
	"national character varying",
	"national varchar",
	"character varying",
	"long varchar",
	"long varbinary",
];

/// A `REFERENCES` clause after its keyword.
struct ReferenceDefinition {
	table: QualifiedName,
	columns: Vec<String>,
	on_delete: Option<String>,
	on_update: Option<String>,
}

impl<'a> Parser<'a> {
	/// Parse a column definition.
	pub fn parse_column_def(&mut self) -> ParseResult<ColumnDef> {
		let c_start = self.peek().span;
		let (col_name, _) = self.parse_ident()?;
		let (data_type, _) = self.parse_data_type()?;

		let mut not_null = false;
		let mut explicit_null = false;
		let mut default = None;
		let mut default_parenthesized = false;
		let mut on_update = None;
		let mut auto_increment = false;
		let mut primary_key = false;
		let mut unique = false;
		let mut generated = None;
		let mut comment = None;
		let mut check = None;
		let mut charset = None;
		let mut collate = None;

		loop {
			if self.peek_keyword() == Some(Keyword::Not)
				&& self.peek_nth_keyword(1) == Some(Keyword::Null)
			{
				self.bump();
				self.bump();
				not_null = true;
			} else if self.peek_keyword() == Some(Keyword::Null) {
				self.bump();
				explicit_null = true;
			} else if self.peek_keyword() == Some(Keyword::Default) {
				self.bump();
				default_parenthesized = self.peek().kind == TokenKind::LParen;
				default = Some(self.parse_expr()?);
			} else if self.peek_keyword() == Some(Keyword::On)
				&& self.peek_nth_keyword(1) == Some(Keyword::Update)
			{
				// MySQL accepts the attribute more than once, and the last one is the one the
				// column has.
				on_update = Some(self.parse_on_update()?);
			} else if self.peek_keyword() == Some(Keyword::AutoIncrement) {
				self.bump();
				auto_increment = true;
			} else if self.peek_keyword() == Some(Keyword::Primary) {
				self.bump();
				if self.peek_keyword() == Some(Keyword::Key) {
					self.bump();
				}
				primary_key = true;
			} else if self.peek_keyword() == Some(Keyword::Unique) {
				self.bump();
				if self.peek_keyword() == Some(Keyword::Key) {
					self.bump();
				}
				unique = true;
			} else if (matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("generated"))
				&& matches!(&self.peek_nth(1).kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("always"))
				&& self.peek_nth_keyword(2) == Some(Keyword::As))
				|| (self.peek_keyword() == Some(Keyword::As)
					&& self.peek_nth(1).kind == TokenKind::LParen)
			{
				let gen_start = self.peek().span;
				if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("generated"))
				{
					self.bump(); // GENERATED
					self.bump(); // ALWAYS
				}
				self.expect_keyword(Keyword::As, "AS in generated column")?;
				self.expect(&TokenKind::LParen, "'(' in generated column")?;
				let expr = self.parse_expr()?;
				let mut gen_end =
					self.expect(&TokenKind::RParen, "')' after generated column expression")?.span;
				let storage = if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("stored"))
				{
					gen_end = self.bump().span;
					GeneratedStorage::Stored
				} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("virtual"))
				{
					gen_end = self.bump().span;
					GeneratedStorage::Virtual
				} else {
					GeneratedStorage::Virtual
				};
				generated = Some(GeneratedColumn {
					expr,
					storage,
					span: gen_start.merge(gen_end),
				});
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("comment"))
			{
				self.bump();
				if let TokenKind::StringLiteral(text) = &self.peek().kind {
					comment = Some(text.clone());
					self.bump();
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "string literal after COMMENT",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else if self.peek_keyword() == Some(Keyword::Check)
				|| (self.peek_keyword() == Some(Keyword::Constraint)
					&& (self.peek_nth_keyword(1) == Some(Keyword::Check)
						|| self.peek_nth_keyword(2) == Some(Keyword::Check)))
			{
				let c_name = if self.peek_keyword() == Some(Keyword::Constraint) {
					self.bump();
					if self.peek_keyword() != Some(Keyword::Check) {
						Some(self.parse_ident()?.0)
					} else {
						None
					}
				} else {
					None
				};
				self.expect_keyword(Keyword::Check, "CHECK")?;
				self.expect(&TokenKind::LParen, "'(' after CHECK")?;
				let expr = self.parse_expr()?;
				self.expect(&TokenKind::RParen, "')' after CHECK expression")?;
				self.eat_check_enforcement();
				check = Some((c_name, expr));
			} else if self.peek_keyword() == Some(Keyword::Character)
				&& self.peek_nth_keyword(1) == Some(Keyword::Set)
			{
				self.bump();
				self.bump();
				let (cs, _) = self.parse_ident_or_string()?;
				charset = Some(cs);
			} else if self.peek_keyword() == Some(Keyword::Charset) {
				self.bump();
				let (cs, _) = self.parse_ident_or_string()?;
				charset = Some(cs);
			} else if self.peek_keyword() == Some(Keyword::Collate) {
				self.bump();
				let (col, _) = self.parse_ident_or_string()?;
				collate = Some(col);
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("visible") || w.eq_ignore_ascii_case("invisible"))
			{
				self.bump();
			} else if let Some(attribute) = self.unsupported_column_attribute() {
				// Spatial reference system attributes change coordinate interpretation and are not
				// honoured by the engine, so they are refused rather than ignored.
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::Custom(format!("the column attribute {attribute} is not supported")),
				));
			} else {
				break;
			}
		}

		// MySQL checks the syntax of a column's own `REFERENCES` clause, which follows the other
		// attributes, and keeps nothing of it: the column has no foreign key.
		if self.peek_keyword() == Some(Keyword::References) {
			self.bump();
			self.parse_reference_definition()?;
		}

		// SERIAL is an alias for BIGINT UNSIGNED NOT NULL AUTO_INCREMENT UNIQUE, so the column has
		// those attributes whether or not they are written.
		let serial = data_type.eq_ignore_ascii_case("serial");
		let c_end = self.peek().span;
		Ok(ColumnDef {
			name: col_name,
			data_type,
			not_null: not_null || serial,
			explicit_null,
			default,
			default_parenthesized,
			on_update,
			auto_increment: auto_increment || serial,
			primary_key,
			unique: unique || serial,
			generated,
			comment,
			check,
			charset,
			collate,
			span: c_start.merge(c_end),
		})
	}

	/// Read `ON UPDATE {CURRENT_TIMESTAMP | NOW | LOCALTIME | LOCALTIMESTAMP}[([precision])]`, the
	/// `ON UPDATE` attribute of a column. The words are not reserved, so a quoted name is not one
	/// of them. The precision is an unsigned integer literal; whether the column has it is checked
	/// when the statement is lowered.
	fn parse_on_update(&mut self) -> ParseResult<OnUpdateTimestamp> {
		let start = self.bump().span;
		self.bump();
		let token = self.peek();
		let is_function = matches!(
			&token.kind,
			TokenKind::Ident(word)
				if token.span.end - token.span.start == word.len()
					&& ["current_timestamp", "now", "localtime", "localtimestamp"]
						.iter()
						.any(|name| word.eq_ignore_ascii_case(name))
		);
		if !is_function {
			return Err(ParseError::new(
				token.span,
				ErrorKind::UnexpectedToken {
					expected: "CURRENT_TIMESTAMP, NOW, LOCALTIME or LOCALTIMESTAMP after ON UPDATE",
					found: token.kind.to_string(),
				},
			));
		}
		let mut end = self.bump().span;
		let mut precision = None;
		if self.eat(&TokenKind::LParen) {
			if self.peek().kind != TokenKind::RParen {
				let digits = self.peek();
				let value = if let TokenKind::IntLiteral(value) = digits.kind {
					u64::try_from(value).ok()
				} else if let TokenKind::UnsignedIntLiteral(value) = digits.kind {
					Some(value)
				} else {
					None
				};
				let Some(value) = value else {
					return Err(ParseError::new(
						digits.span,
						ErrorKind::UnexpectedToken {
							expected: "a precision, an unsigned integer",
							found: digits.kind.to_string(),
						},
					));
				};
				self.bump();
				precision = Some(value);
			}
			end = self.expect(&TokenKind::RParen, "closing parenthesis of the precision")?.span;
		}
		Ok(OnUpdateTimestamp {
			precision,
			span: start.merge(end),
		})
	}

	/// Read `table [(column, ...)] [MATCH {FULL | PARTIAL | SIMPLE}] [ON DELETE action]
	/// [ON UPDATE action]`, the part of a `REFERENCES` clause after the keyword. Each of the two
	/// `ON` clauses may be written once, in either order. `MATCH` is read and not kept: MySQL
	/// parses it and InnoDB ignores it.
	fn parse_reference_definition(&mut self) -> ParseResult<ReferenceDefinition> {
		let table = self.parse_qualified_name()?;
		let columns = if self.peek().kind == TokenKind::LParen {
			self.parse_column_name_list()?
		} else {
			Vec::new()
		};
		if matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("match"))
		{
			self.bump();
			let token = self.peek();
			let is_match_type = matches!(
				&token.kind,
				TokenKind::Ident(word)
					if ["full", "partial", "simple"].iter().any(|kind| word.eq_ignore_ascii_case(kind))
			) || token.kind == TokenKind::Keyword(Keyword::Full);
			if !is_match_type {
				return Err(ParseError::new(
					token.span,
					ErrorKind::UnexpectedToken {
						expected: "FULL, PARTIAL or SIMPLE after MATCH",
						found: token.kind.to_string(),
					},
				));
			}
			self.bump();
		}
		let (mut on_delete, mut on_update) = (None, None);
		while self.peek_keyword() == Some(Keyword::On) {
			let seen = match self.peek_nth_keyword(1) {
				Some(Keyword::Delete) => &mut on_delete,
				Some(Keyword::Update) => &mut on_update,
				Some(_) | None => {
					return Err(ParseError::new(
						self.peek_nth(1).span,
						ErrorKind::UnexpectedToken {
							expected: "DELETE or UPDATE after ON",
							found: self.peek_nth(1).kind.to_string(),
						},
					));
				}
			};
			if seen.is_some() {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::Custom(
						"a reference has one action for each of ON DELETE and ON UPDATE"
							.to_string(),
					),
				));
			}
			self.bump();
			self.bump();
			*seen = Some(self.parse_referential_action()?);
		}
		Ok(ReferenceDefinition {
			table,
			columns,
			on_delete,
			on_update,
		})
	}

	/// Read `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT` or `NO ACTION`, and name it in upper
	/// case.
	fn parse_referential_action(&mut self) -> ParseResult<String> {
		let keyword = self.peek_keyword();
		let set_to = match (keyword, self.peek_nth_keyword(1)) {
			(Some(Keyword::Set), Some(Keyword::Null)) => Some("SET NULL"),
			(Some(Keyword::Set), Some(Keyword::Default)) => Some("SET DEFAULT"),
			_ => None,
		};
		let no_action = keyword == Some(Keyword::No)
			&& matches!(&self.peek_nth(1).kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("action"));
		let (action, words) = match keyword {
			Some(Keyword::Restrict) => ("RESTRICT", 1),
			Some(Keyword::Cascade) => ("CASCADE", 1),
			_ if no_action => ("NO ACTION", 2),
			_ => match set_to {
				Some(action) => (action, 2),
				None => {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "RESTRICT, CASCADE, SET NULL, SET DEFAULT or NO ACTION",
							found: self.peek().kind.to_string(),
						},
					));
				}
			},
		};
		for _ in 0..words {
			self.bump();
		}
		Ok(action.to_owned())
	}

	/// Read `FOREIGN KEY [index_name] (column, ...) REFERENCES ...`, the constraint that follows
	/// an optional `CONSTRAINT [symbol]`. Only the symbol names the constraint: the index name
	/// names the index MySQL keeps for the key, which the engine does not need, so it is read and
	/// kept nowhere.
	fn parse_foreign_key_constraint(
		&mut self,
		constraint_name: Option<String>,
	) -> ParseResult<TableConstraint> {
		let start = self.expect_keyword(Keyword::Foreign, "FOREIGN")?.span;
		self.expect_keyword(Keyword::Key, "KEY after FOREIGN")?;
		if self.peek().kind != TokenKind::LParen {
			self.parse_ident()?;
		}
		let columns = self.parse_column_name_list()?;
		self.expect_keyword(Keyword::References, "REFERENCES in FOREIGN KEY")?;
		let reference = self.parse_reference_definition()?;
		Ok(TableConstraint::ForeignKey {
			name: constraint_name,
			columns,
			ref_table: reference.table,
			ref_columns: reference.columns,
			on_delete: reference.on_delete,
			on_update: reference.on_update,
			span: start.merge(self.last_span()),
		})
	}

	/// The column attribute that starts at the next token when it is one the engine cannot honour:
	/// `SRID`.
	fn unsupported_column_attribute(&self) -> Option<&'static str> {
		let is_srid = matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("srid"));
		is_srid.then_some("SRID")
	}

	/// Consume optional `[NOT] ENFORCED` trailing a MySQL `CHECK` constraint.
	fn eat_check_enforcement(&mut self) {
		if self.peek_keyword() == Some(Keyword::Not)
			&& matches!(&self.peek_nth(1).kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("enforced"))
		{
			self.bump();
			self.bump();
		} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("enforced"))
		{
			self.bump();
		}
	}

	/// Parse a CREATE statement.
	pub fn parse_create_stmt(&mut self) -> ParseResult<CreateTableStmt> {
		let start = self.expect_keyword(Keyword::Create, "CREATE")?.span;

		let temporary = if self.peek_keyword() == Some(Keyword::Temporary) {
			self.bump();
			true
		} else {
			false
		};

		self.expect_keyword(Keyword::Table, "TABLE after CREATE")?;

		let if_not_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Not)
			&& self.peek_nth_keyword(2) == Some(Keyword::Exists)
		{
			self.bump(); // IF
			self.bump(); // NOT
			self.bump(); // EXISTS
			true
		} else {
			false
		};

		let name = self.parse_qualified_name()?;

		// `CREATE TABLE name LIKE other` or `CREATE TABLE name (LIKE other)`
		if self.peek_keyword() == Some(Keyword::Like)
			|| (self.peek().kind == TokenKind::LParen
				&& self.peek_nth_keyword(1) == Some(Keyword::Like))
		{
			let paren = self.eat(&TokenKind::LParen);
			self.expect_keyword(Keyword::Like, "LIKE")?;
			let like = self.parse_qualified_name()?;
			let mut end = like.span;
			if paren {
				end = self.expect(&TokenKind::RParen, "')' after LIKE table")?.span;
			}
			return Ok(CreateTableStmt {
				if_not_exists,
				temporary,
				name,
				columns: Vec::new(),
				constraints: Vec::new(),
				indexes: Vec::new(),
				auto_increment: None,
				comment: None,
				charset: None,
				collate: None,
				like: Some(like),
				query: None,
				span: start.merge(end),
			});
		}

		let mut columns = Vec::new();
		let mut constraints = Vec::new();
		let mut indexes = Vec::new();

		if self.peek().kind == TokenKind::LParen {
			self.bump(); // '('
			loop {
				// Check optional CONSTRAINT [symbol] prefix
				let constraint_name = if self.peek_keyword() == Some(Keyword::Constraint) {
					self.bump();
					if self.peek_keyword().is_none() && self.peek().kind != TokenKind::LParen {
						Some(self.parse_ident()?.0)
					} else {
						None
					}
				} else {
					None
				};

				// Check table constraints: PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK
				if self.peek_keyword() == Some(Keyword::Primary) {
					let c_start = self.bump().span;
					self.expect_keyword(Keyword::Key, "KEY after PRIMARY")?;
					let cols = self.parse_column_name_list()?;
					let c_end = self.peek().span;
					constraints.push(TableConstraint::PrimaryKey {
						name: constraint_name,
						columns: cols,
						span: c_start.merge(c_end),
					});
				} else if self.peek_keyword() == Some(Keyword::Unique) {
					let c_start = self.bump().span;
					if self.peek_keyword() == Some(Keyword::Key)
						|| self.peek_keyword() == Some(Keyword::Index)
					{
						self.bump();
					}
					let name = if self.peek().kind != TokenKind::LParen {
						Some(self.parse_ident()?.0)
					} else {
						constraint_name
					};
					let cols = self.parse_column_name_list()?;
					let c_end = self.peek().span;
					constraints.push(TableConstraint::Unique {
						name,
						columns: cols,
						span: c_start.merge(c_end),
					});
				} else if self.peek_keyword() == Some(Keyword::Foreign) {
					constraints.push(self.parse_foreign_key_constraint(constraint_name)?);
				} else if self.peek_keyword() == Some(Keyword::Check) {
					let c_start = self.bump().span;
					self.expect(&TokenKind::LParen, "'(' after CHECK")?;
					let expr = self.parse_expr()?;
					let c_end = self.expect(&TokenKind::RParen, "')' after CHECK expression")?.span;
					self.eat_check_enforcement();
					constraints.push(TableConstraint::Check {
						name: constraint_name,
						expr,
						span: c_start.merge(c_end),
					});
				} else if let Some(kind) = self.table_index_kind() {
					if constraint_name.is_some() {
						return Err(ParseError::new(
							self.peek().span,
							ErrorKind::UnexpectedToken {
								expected: "PRIMARY, UNIQUE, FOREIGN or CHECK after CONSTRAINT",
								found: self.peek().kind.to_string(),
							},
						));
					}
					indexes.push(self.parse_table_index(kind)?);
				} else {
					columns.push(self.parse_column_def()?);
				}

				if self.peek().kind == TokenKind::Comma {
					self.bump();
				} else {
					break;
				}
			}

			self.expect(&TokenKind::RParen, "')' closing column definitions")?;
		} else if !matches!(
			self.peek_keyword(),
			Some(Keyword::As | Keyword::Select | Keyword::With)
		) {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "'(', LIKE, AS or SELECT after table name in CREATE TABLE",
					found: self.peek().kind.to_string(),
				},
			));
		}

		// Parse optional table options: ENGINE=..., [DEFAULT] CHARSET=..., [DEFAULT] COLLATE=...,
		// AUTO_INCREMENT=N, COMMENT=...
		let mut auto_increment: Option<u64> = None;
		let mut comment: Option<String> = None;
		let mut charset: Option<String> = None;
		let mut collate: Option<String> = None;
		while self.peek().kind != TokenKind::Semicolon
			&& self.peek().kind != TokenKind::Eof
			&& !matches!(self.peek_keyword(), Some(Keyword::As | Keyword::Select | Keyword::With))
		{
			if matches!(self.peek().kind, TokenKind::Ident(_)) || self.peek_keyword().is_some() {
				if self.peek_keyword() == Some(Keyword::Default) {
					self.bump();
					continue;
				}
				let is_auto_inc = matches!(
					&self.peek().kind,
					TokenKind::Ident(w) if w.eq_ignore_ascii_case("auto_increment")
				) || self.peek_keyword() == Some(Keyword::AutoIncrement);
				let is_comment = matches!(
					&self.peek().kind,
					TokenKind::Ident(w) if w.eq_ignore_ascii_case("comment")
				);
				let is_character_set = self.peek_keyword() == Some(Keyword::Character)
					&& self.peek_nth_keyword(1) == Some(Keyword::Set);
				let is_charset = self.peek_keyword() == Some(Keyword::Charset);
				let is_collate = self.peek_keyword() == Some(Keyword::Collate);
				self.bump();
				if is_character_set {
					self.bump(); // SET
					if self.peek().kind == TokenKind::Equal {
						self.bump();
					}
					if let Ok((cs, _)) = self.parse_ident_or_string() {
						charset = Some(cs);
					}
				} else if is_charset {
					if self.peek().kind == TokenKind::Equal {
						self.bump();
					}
					if let Ok((cs, _)) = self.parse_ident_or_string() {
						charset = Some(cs);
					}
				} else if is_collate {
					if self.peek().kind == TokenKind::Equal {
						self.bump();
					}
					if let Ok((col, _)) = self.parse_ident_or_string() {
						collate = Some(col);
					}
				} else if is_auto_inc {
					if self.peek().kind == TokenKind::Equal {
						self.bump();
					}
					if let TokenKind::IntLiteral(n) = &self.peek().kind
						&& *n >= 0
					{
						auto_increment = Some(*n as u64);
						self.bump();
					} else if let TokenKind::UnsignedIntLiteral(n) = &self.peek().kind {
						auto_increment = Some(*n);
						self.bump();
					} else if self.peek().kind != TokenKind::Semicolon
						&& self.peek().kind != TokenKind::Eof
					{
						self.bump();
					}
				} else if is_comment {
					if self.peek().kind == TokenKind::Equal {
						self.bump();
					}
					if let TokenKind::StringLiteral(text) = &self.peek().kind {
						comment = Some(text.clone());
						self.bump();
					}
				} else if self.peek().kind == TokenKind::Equal {
					self.bump();
					self.bump();
				}
			} else {
				break;
			}
		}

		let query =
			if matches!(self.peek_keyword(), Some(Keyword::As | Keyword::Select | Keyword::With)) {
				if self.peek_keyword() == Some(Keyword::As) {
					self.bump();
				}
				Some(Box::new(self.parse_select_stmt()?))
			} else {
				None
			};

		let end = self.peek().span;
		let span = start.merge(end);

		Ok(CreateTableStmt {
			if_not_exists,
			temporary,
			name,
			columns,
			constraints,
			indexes,
			auto_increment,
			comment,
			charset,
			collate,
			like: None,
			query,
			span,
		})
	}

	/// The kind of index the next table element declares, when it starts one: `INDEX` or `KEY`,
	/// or `FULLTEXT` or `SPATIAL` followed by `INDEX`, `KEY` or the column list. A column that is
	/// named like one of these words is quoted, which makes it an identifier and not the word.
	fn table_index_kind(&self) -> Option<IndexKind> {
		if matches!(self.peek_keyword(), Some(Keyword::Index | Keyword::Key)) {
			return Some(IndexKind::Plain);
		}
		let TokenKind::Ident(word) = &self.peek().kind else {
			return None;
		};
		let kind = if word.eq_ignore_ascii_case("fulltext") {
			IndexKind::Fulltext
		} else if word.eq_ignore_ascii_case("spatial") {
			IndexKind::Spatial
		} else {
			return None;
		};
		let continues = matches!(self.peek_nth_keyword(1), Some(Keyword::Index | Keyword::Key))
			|| self.peek_nth(1).kind == TokenKind::LParen
			|| (matches!(self.peek_nth(1).kind, TokenKind::Ident(_))
				&& (self.peek_nth(2).kind == TokenKind::LParen
					|| self.peek_nth_keyword(2) == Some(Keyword::Using)));
		continues.then_some(kind)
	}

	/// Parse `[INDEX | KEY] [name] [USING {BTREE | HASH}] (key_part, ...) [USING {BTREE | HASH}]`
	/// of an index of `kind`, the `INDEX`, `KEY`, `FULLTEXT` or `SPATIAL` word first. The last
	/// `USING` is the index type. A key part that is an expression, and an index option other than
	/// `USING`, are refused; `PRIMARY` is not a name, as it is not to MySQL.
	fn parse_table_index(&mut self, kind: IndexKind) -> ParseResult<TableIndex> {
		let start = self.peek().span;
		if kind != IndexKind::Plain {
			self.bump();
		}
		if matches!(self.peek_keyword(), Some(Keyword::Index | Keyword::Key)) {
			self.bump();
		}
		let mut using = None;
		let name = if self.peek().kind == TokenKind::LParen
			|| self.peek_keyword() == Some(Keyword::Using)
		{
			None
		} else if self.peek_keyword() == Some(Keyword::Primary) {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "the name of an index",
					found: self.peek().kind.to_string(),
				},
			));
		} else {
			Some(self.parse_ident()?.0)
		};
		if self.peek_keyword() == Some(Keyword::Using) {
			using = Some(self.parse_index_type()?);
		}
		self.expect(&TokenKind::LParen, "'(' before the columns of an index")?;
		let mut columns = Vec::new();
		loop {
			if self.peek().kind == TokenKind::LParen {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::Custom("an index on an expression is not supported".to_string()),
				));
			}
			let column = self.parse_ident()?.0;
			let prefix_length = if self.peek().kind == TokenKind::LParen {
				self.bump();
				let length = if let TokenKind::IntLiteral(length) = self.peek().kind {
					u64::try_from(length).ok()
				} else {
					None
				};
				let Some(length) = length else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "the length of an index prefix",
							found: self.peek().kind.to_string(),
						},
					));
				};
				self.bump();
				self.expect(&TokenKind::RParen, "')' after the length of an index prefix")?;
				Some(length)
			} else {
				None
			};
			let descending = match self.peek_keyword() {
				Some(Keyword::Desc) => {
					self.bump();
					true
				}
				Some(Keyword::Asc) => {
					self.bump();
					false
				}
				Some(_) | None => false,
			};
			columns.push(IndexKeyPart {
				column,
				prefix_length,
				descending,
			});
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')' after the columns of an index")?;
		loop {
			if self.peek_keyword() == Some(Keyword::Using) {
				using = Some(self.parse_index_type()?);
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("comment"))
			{
				self.bump();
				if matches!(self.peek().kind, TokenKind::StringLiteral(_)) {
					self.bump();
				}
			} else if self.peek_keyword() == Some(Keyword::With)
				&& matches!(&self.peek_nth(1).kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("parser"))
			{
				self.bump(); // WITH
				self.bump(); // PARSER
				let _ = self.parse_ident()?;
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("visible") || w.eq_ignore_ascii_case("invisible"))
			{
				self.bump();
			} else {
				break;
			}
		}
		if !matches!(
			self.peek().kind,
			TokenKind::Comma | TokenKind::RParen | TokenKind::Semicolon | TokenKind::Eof
		) {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::Custom(format!(
					"the index option {} is not supported",
					self.peek().kind
				)),
			));
		}
		let end = self.peek().span;
		Ok(TableIndex {
			name,
			kind,
			using,
			columns,
			span: start.merge(end),
		})
	}

	/// Parse `USING {BTREE | HASH}` and answer the index type, upper-cased.
	fn parse_index_type(&mut self) -> ParseResult<String> {
		self.expect_keyword(Keyword::Using, "USING")?;
		let token = self.peek();
		if let TokenKind::Ident(word) = &token.kind
			&& (word.eq_ignore_ascii_case("btree") || word.eq_ignore_ascii_case("hash"))
		{
			let word = word.to_ascii_uppercase();
			self.bump();
			return Ok(word);
		}
		Err(ParseError::new(
			token.span,
			ErrorKind::UnexpectedToken {
				expected: "BTREE or HASH after USING",
				found: token.kind.to_string(),
			},
		))
	}

	fn parse_column_name_list(&mut self) -> ParseResult<Vec<String>> {
		self.expect(&TokenKind::LParen, "'(' before column names")?;
		let mut cols = Vec::new();
		loop {
			cols.push(self.parse_ident()?.0);
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')' after column names")?;
		Ok(cols)
	}

	fn parse_data_type(&mut self) -> ParseResult<(String, crate::lexer::span::Span)> {
		let (base, start_span) = self.parse_ident()?;
		let mut type_str = base;
		let mut end_span = start_span;

		// A name of several words is read whole while each word extends a name in
		// `MULTI_WORD_TYPES`, so `NATIONAL CHARACTER VARYING(10)` is one type.
		loop {
			let next = if let TokenKind::Ident(s) = &self.peek().kind {
				s.to_ascii_lowercase()
			} else if let TokenKind::Keyword(kw) = &self.peek().kind {
				kw.as_str().to_ascii_lowercase()
			} else {
				break;
			};
			let candidate = format!("{} {next}", type_str.to_ascii_lowercase());
			if !MULTI_WORD_TYPES.contains(&candidate.as_str()) {
				break;
			}
			let (word, span) = self.parse_ident()?;
			end_span = end_span.merge(span);
			type_str.push(' ');
			type_str.push_str(&word);
		}

		// Parameters like (255) or (10, 2)
		if self.peek().kind == TokenKind::LParen {
			self.bump();
			type_str.push('(');
			loop {
				let tok = self.bump();
				// A member list keeps each string as a quoted MySQL string, so a member that
				// holds a quote or a comma survives the flattening.
				if let TokenKind::StringLiteral(s) = &tok.kind {
					type_str.push('\'');
					type_str.push_str(&s.replace('\'', "''"));
					type_str.push('\'');
				} else {
					type_str.push_str(&tok.kind.to_string());
				}
				if self.peek().kind == TokenKind::Comma {
					self.bump();
					type_str.push_str(", ");
				} else if self.peek().kind == TokenKind::RParen {
					end_span = self.bump().span;
					type_str.push(')');
					break;
				} else if self.peek().kind == TokenKind::Eof {
					break;
				}
			}
		}

		// Optional SIGNED / UNSIGNED / ZEROFILL, in any order and case.
		while let TokenKind::Ident(word) = &self.peek().kind {
			let attribute = if word.eq_ignore_ascii_case("unsigned") {
				" UNSIGNED"
			} else if word.eq_ignore_ascii_case("zerofill") {
				" ZEROFILL"
			} else if word.eq_ignore_ascii_case("signed") {
				" SIGNED"
			} else {
				break;
			};
			let span = self.bump().span;
			end_span = end_span.merge(span);
			type_str.push_str(attribute);
		}

		Ok((type_str, start_span.merge(end_span)))
	}

	/// Parse a DROP statement.
	pub fn parse_drop_stmt(&mut self) -> ParseResult<DropTableStmt> {
		let start = self.expect_keyword(Keyword::Drop, "DROP")?.span;

		let temporary = if self.peek_keyword() == Some(Keyword::Temporary) {
			self.bump();
			true
		} else {
			false
		};

		if self.peek_keyword() == Some(Keyword::Table)
			|| self.peek_keyword() == Some(Keyword::Tables)
		{
			self.bump();
		} else {
			self.expect_keyword(Keyword::Table, "TABLE after DROP")?;
		}

		let if_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Exists)
		{
			self.bump();
			self.bump();
			true
		} else {
			false
		};

		let mut names = Vec::new();
		loop {
			names.push(self.parse_qualified_name()?);
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		if self.peek_keyword() == Some(Keyword::Cascade)
			|| self.peek_keyword() == Some(Keyword::Restrict)
		{
			self.bump();
		}

		let end = self.peek().span;
		let span = start.merge(end);

		Ok(DropTableStmt {
			if_exists,
			temporary,
			names,
			span,
		})
	}

	/// Parse a USE statement.
	pub fn parse_use_stmt(&mut self) -> ParseResult<UseStmt> {
		let start = self.expect_keyword(Keyword::Use, "USE")?.span;
		let (database, db_span) = self.parse_ident()?;
		let span = start.merge(db_span);
		Ok(UseStmt {
			database,
			span,
		})
	}

	/// Parse a SET statement.
	pub fn parse_set_stmt(&mut self) -> ParseResult<SetStmt> {
		let start = self.expect_keyword(Keyword::Set, "SET")?.span;
		let mut assignments = Vec::new();

		if matches!(&self.peek().kind, TokenKind::Ident(s) if s.eq_ignore_ascii_case("names")) {
			self.bump();
			if self.peek().kind == TokenKind::Equal {
				self.bump();
			}
			let (cs, cs_span) = if let TokenKind::StringLiteral(s) = &self.peek().kind {
				let span = self.peek().span;
				let str_val = s.clone();
				self.bump();
				(str_val, span)
			} else {
				self.parse_ident()?
			};
			assignments.push((
				VariableTarget::System {
					name: "names".to_string(),
					is_global: false,
				},
				Expr::Literal(Literal::String(cs), cs_span),
			));
			let end = self.peek().span;
			return Ok(SetStmt {
				assignments,
				span: start.merge(end),
			});
		}

		loop {
			let target = if let TokenKind::UserVar(v) = &self.peek().kind {
				let name = v.clone();
				self.bump();
				VariableTarget::User(name)
			} else if let TokenKind::SystemVar {
				name,
				is_global,
			} = &self.peek().kind
			{
				let n = name.clone();
				let g = *is_global;
				self.bump();
				VariableTarget::System {
					name: n,
					is_global: g,
				}
			} else if self.peek_keyword() == Some(Keyword::Global) {
				self.bump();
				let (n, _) = self.parse_ident()?;
				VariableTarget::System {
					name: n,
					is_global: true,
				}
			} else if self.peek_keyword() == Some(Keyword::Session)
				|| self.peek_keyword() == Some(Keyword::Local)
			{
				self.bump();
				let (n, _) = self.parse_ident()?;
				VariableTarget::System {
					name: n,
					is_global: false,
				}
			} else {
				let (n, _) = self.parse_ident()?;
				VariableTarget::System {
					name: n,
					is_global: false,
				}
			};

			if self.peek().kind == TokenKind::Equal || self.peek().kind == TokenKind::ColonEqual {
				self.bump();
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "= or := in SET assignment",
						found: self.peek().kind.to_string(),
					},
				));
			}

			let val = self.parse_expr()?;
			assignments.push((target, val));

			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let end = self.peek().span;
		let span = start.merge(end);

		Ok(SetStmt {
			assignments,
			span,
		})
	}

	/// Parse a CREATE DATABASE / SCHEMA statement.
	pub fn parse_create_database_stmt(&mut self) -> ParseResult<CreateDatabaseStmt> {
		let start = self.expect_keyword(Keyword::Create, "CREATE")?.span;
		if self.peek_keyword() == Some(Keyword::Database)
			|| self.peek_keyword() == Some(Keyword::Databases)
			|| self.peek_keyword() == Some(Keyword::Schema)
			|| self.peek_keyword() == Some(Keyword::Schemas)
		{
			self.bump();
		} else {
			self.expect_keyword(Keyword::Database, "DATABASE or SCHEMA after CREATE")?;
		}

		let if_not_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Not)
			&& self.peek_nth_keyword(2) == Some(Keyword::Exists)
		{
			self.bump();
			self.bump();
			self.bump();
			true
		} else {
			false
		};

		let (name, name_span) = self.parse_ident()?;
		// Options in any order, each parsed and ignored: [DEFAULT] CHARACTER SET [=] name,
		// [DEFAULT] CHARSET [=] name and [DEFAULT] COLLATE [=] name.
		loop {
			let default = self.peek_keyword() == Some(Keyword::Default);
			if default {
				self.bump();
			}
			let option = self.peek_keyword();
			if option == Some(Keyword::Character) {
				self.bump();
				self.expect_keyword(Keyword::Set, "SET after CHARACTER")?;
			} else if matches!(
				option,
				Some(Keyword::Charset | Keyword::Collate | Keyword::Collation)
			) {
				self.bump();
			} else if default {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "CHARACTER SET, CHARSET or COLLATE after DEFAULT",
						found: self.peek().kind.to_string(),
					},
				));
			} else {
				break;
			}
			if self.peek().kind == TokenKind::Equal {
				self.bump();
			}
			self.parse_ident()?;
		}

		let span = start.merge(name_span);
		Ok(CreateDatabaseStmt {
			if_not_exists,
			name,
			span,
		})
	}

	/// Parse a DROP DATABASE / SCHEMA statement.
	pub fn parse_drop_database_stmt(&mut self) -> ParseResult<DropDatabaseStmt> {
		let start = self.expect_keyword(Keyword::Drop, "DROP")?.span;
		if self.peek_keyword() == Some(Keyword::Database)
			|| self.peek_keyword() == Some(Keyword::Databases)
			|| self.peek_keyword() == Some(Keyword::Schema)
			|| self.peek_keyword() == Some(Keyword::Schemas)
		{
			self.bump();
		} else {
			self.expect_keyword(Keyword::Database, "DATABASE or SCHEMA after DROP")?;
		}

		let if_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Exists)
		{
			self.bump();
			self.bump();
			true
		} else {
			false
		};

		let (name, name_span) = self.parse_ident()?;
		let span = start.merge(name_span);
		Ok(DropDatabaseStmt {
			if_exists,
			name,
			span,
		})
	}

	/// Parse a `CREATE [UNIQUE | FULLTEXT | SPATIAL] INDEX` statement.
	pub fn parse_create_index_stmt(
		&mut self,
		unique: bool,
		fulltext: bool,
		spatial: bool,
	) -> ParseResult<CreateIndexStmt> {
		let start = self.expect_keyword(Keyword::Create, "CREATE")?.span;
		if unique {
			self.expect_keyword(Keyword::Unique, "UNIQUE")?;
		}
		if fulltext {
			self.bump(); // FULLTEXT
		}
		if spatial {
			self.bump(); // SPATIAL
		}
		self.expect_keyword(Keyword::Index, "INDEX")?;
		let (name, _) = self.parse_ident()?;
		self.expect_keyword(Keyword::On, "ON after index name")?;
		let table = self.parse_qualified_name()?;
		let (columns, key_exprs) = self.parse_index_key_part_list()?;
		loop {
			if self.peek_keyword() == Some(Keyword::Using) {
				let _ = self.parse_index_type()?;
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("comment"))
			{
				self.bump();
				if matches!(self.peek().kind, TokenKind::StringLiteral(_)) {
					self.bump();
				}
			} else if self.peek_keyword() == Some(Keyword::With)
				&& matches!(&self.peek_nth(1).kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("parser"))
			{
				self.bump();
				self.bump();
				let _ = self.parse_ident()?;
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("visible") || w.eq_ignore_ascii_case("invisible"))
			{
				self.bump();
			} else {
				break;
			}
		}
		let end = self.peek().span;
		Ok(CreateIndexStmt {
			unique,
			fulltext,
			spatial,
			name,
			table,
			columns,
			key_exprs,
			span: start.merge(end),
		})
	}

	/// Parse a MySQL index key-part list `(col [(len)] [ASC|DESC], (expr) [ASC|DESC], ...)`.
	fn parse_index_key_part_list(&mut self) -> ParseResult<(Vec<String>, Vec<Option<Expr>>)> {
		self.expect(&TokenKind::LParen, "'(' before index key parts")?;
		let mut cols = Vec::new();
		let mut exprs: Vec<Option<Expr>> = Vec::new();
		let mut any_expr = false;
		loop {
			if self.peek().kind == TokenKind::LParen {
				self.bump();
				let expr = self.parse_expr()?;
				self.expect(&TokenKind::RParen, "')' after functional index expression")?;
				cols.push(String::new());
				exprs.push(Some(expr));
				any_expr = true;
			} else {
				let (col, _) = self.parse_ident()?;
				// Optional prefix length `col(N)`
				if self.peek().kind == TokenKind::LParen {
					self.bump();
					let _ = self.parse_expr()?;
					self.expect(&TokenKind::RParen, "')' after index prefix length")?;
				}
				cols.push(col);
				exprs.push(None);
			}
			// Optional ASC / DESC
			if matches!(self.peek_keyword(), Some(Keyword::Asc | Keyword::Desc)) {
				self.bump();
			}
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')' after index key parts")?;
		if !any_expr {
			exprs.clear();
		}
		Ok((cols, exprs))
	}

	/// Parse a DROP INDEX statement.
	pub fn parse_drop_index_stmt(&mut self) -> ParseResult<DropIndexStmt> {
		let start = self.expect_keyword(Keyword::Drop, "DROP")?.span;
		self.expect_keyword(Keyword::Index, "INDEX")?;
		let (name, _) = self.parse_ident()?;
		self.expect_keyword(Keyword::On, "ON after index name")?;
		let table = self.parse_qualified_name()?;
		let span = start.merge(table.span);
		Ok(DropIndexStmt {
			name,
			table,
			span,
		})
	}

	/// Parse a CREATE [OR REPLACE] [ALGORITHM = ...] [DEFINER = ...] [SQL SECURITY ...] VIEW
	/// statement.
	pub fn parse_create_view_stmt(&mut self, or_replace: bool) -> ParseResult<CreateViewStmt> {
		let start = self.expect_keyword(Keyword::Create, "CREATE")?.span;
		if or_replace {
			self.expect_keyword(Keyword::Or, "OR")?;
			self.expect_keyword(Keyword::Replace, "REPLACE")?;
		}
		// Optional ALGORITHM = {UNDEFINED | MERGE | TEMPTABLE}, DEFINER = user, SQL SECURITY ...
		loop {
			if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("algorithm"))
			{
				self.bump();
				if self.peek().kind == TokenKind::Equal {
					self.bump();
				}
				let _ = self.parse_ident()?;
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("definer"))
			{
				self.bump();
				if self.peek().kind == TokenKind::Equal {
					self.bump();
				}
				let _ = self.parse_user_host()?;
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("sql"))
				&& matches!(&self.peek_nth(1).kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("security"))
			{
				self.bump();
				self.bump();
				let _ = self.parse_ident()?;
			} else {
				break;
			}
		}
		self.expect_keyword(Keyword::View, "VIEW")?;
		let name = self.parse_qualified_name()?;
		let columns = if self.peek().kind == TokenKind::LParen {
			self.parse_column_name_list()?
		} else {
			Vec::new()
		};
		self.expect_keyword(Keyword::As, "AS in CREATE VIEW")?;
		let query = Box::new(self.parse_select_stmt()?);
		// Optional WITH [CASCADED | LOCAL] CHECK OPTION
		if self.peek_keyword() == Some(Keyword::With) {
			self.bump();
			if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("cascaded"))
				|| self.peek_keyword() == Some(Keyword::Local)
			{
				self.bump();
			}
			self.expect_keyword(Keyword::Check, "CHECK in WITH CHECK OPTION")?;
			let _ = self.parse_ident()?; // OPTION
		}
		let span = start.merge(self.peek().span);
		Ok(CreateViewStmt {
			or_replace,
			name,
			columns,
			query,
			span,
		})
	}

	/// Parse a DROP VIEW statement.
	pub fn parse_drop_view_stmt(&mut self) -> ParseResult<DropViewStmt> {
		let start = self.expect_keyword(Keyword::Drop, "DROP")?.span;
		self.expect_keyword(Keyword::View, "VIEW")?;
		let if_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Exists)
		{
			self.bump();
			self.bump();
			true
		} else {
			false
		};

		let mut names = Vec::new();
		loop {
			names.push(self.parse_qualified_name()?);
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let end = self.peek().span;
		Ok(DropViewStmt {
			if_exists,
			names,
			span: start.merge(end),
		})
	}

	/// Parse an ALTER TABLE statement.
	pub fn parse_alter_table_stmt(&mut self) -> ParseResult<AlterTableStmt> {
		let start = self.expect_keyword(Keyword::Alter, "ALTER")?.span;
		self.expect_keyword(Keyword::Table, "TABLE")?;
		let table = self.parse_qualified_name()?;

		let mut actions = Vec::new();
		loop {
			let action = if self.peek_keyword() == Some(Keyword::Add) {
				self.bump(); // ADD
				if self.peek_keyword() == Some(Keyword::Column) {
					self.bump();
					let col = self.parse_column_def()?;
					AlterTableAction::AddColumn(col)
				} else if self.peek_keyword() == Some(Keyword::Primary) {
					self.bump();
					self.expect_keyword(Keyword::Key, "KEY after PRIMARY")?;
					let cols = self.parse_column_name_list()?;
					let c_end = self.peek().span;
					AlterTableAction::AddConstraint(TableConstraint::PrimaryKey {
						name: None,
						columns: cols,
						span: start.merge(c_end),
					})
				} else if self.peek_keyword() == Some(Keyword::Foreign) {
					AlterTableAction::AddConstraint(self.parse_foreign_key_constraint(None)?)
				} else if self.peek_keyword() == Some(Keyword::Unique) {
					self.bump();
					if self.peek_keyword() == Some(Keyword::Key)
						|| self.peek_keyword() == Some(Keyword::Index)
					{
						self.bump();
					}
					let name = if self.peek().kind != TokenKind::LParen {
						Some(self.parse_ident()?.0)
					} else {
						None
					};
					let cols = self.parse_column_name_list()?;
					let c_end = self.peek().span;
					AlterTableAction::AddConstraint(TableConstraint::Unique {
						name,
						columns: cols,
						span: start.merge(c_end),
					})
				} else if self.peek_keyword() == Some(Keyword::Check) {
					let c_start = self.bump().span;
					self.expect(&TokenKind::LParen, "'(' after CHECK")?;
					let expr = self.parse_expr()?;
					let c_end = self.expect(&TokenKind::RParen, "')' after CHECK expression")?.span;
					self.eat_check_enforcement();
					AlterTableAction::AddConstraint(TableConstraint::Check {
						name: None,
						expr,
						span: c_start.merge(c_end),
					})
				} else if self.peek_keyword() == Some(Keyword::Constraint) {
					self.bump();
					let c_name =
						if self.peek().kind != TokenKind::LParen && self.peek_keyword().is_none() {
							Some(self.parse_ident()?.0)
						} else {
							None
						};
					if self.peek_keyword() == Some(Keyword::Primary) {
						self.bump();
						self.expect_keyword(Keyword::Key, "KEY after PRIMARY")?;
						let cols = self.parse_column_name_list()?;
						let c_end = self.peek().span;
						AlterTableAction::AddConstraint(TableConstraint::PrimaryKey {
							name: c_name,
							columns: cols,
							span: start.merge(c_end),
						})
					} else if self.peek_keyword() == Some(Keyword::Foreign) {
						AlterTableAction::AddConstraint(self.parse_foreign_key_constraint(c_name)?)
					} else if self.peek_keyword() == Some(Keyword::Unique) {
						let c_start = self.bump().span;
						if self.peek_keyword() == Some(Keyword::Key)
							|| self.peek_keyword() == Some(Keyword::Index)
						{
							self.bump();
						}
						let name = if self.peek().kind != TokenKind::LParen {
							Some(self.parse_ident()?.0)
						} else {
							c_name
						};
						let cols = self.parse_column_name_list()?;
						let c_end = self.peek().span;
						AlterTableAction::AddConstraint(TableConstraint::Unique {
							name,
							columns: cols,
							span: c_start.merge(c_end),
						})
					} else if self.peek_keyword() == Some(Keyword::Check) {
						let c_start = self.bump().span;
						self.expect(&TokenKind::LParen, "'(' after CHECK")?;
						let expr = self.parse_expr()?;
						let c_end =
							self.expect(&TokenKind::RParen, "')' after CHECK expression")?.span;
						self.eat_check_enforcement();
						AlterTableAction::AddConstraint(TableConstraint::Check {
							name: c_name,
							expr,
							span: c_start.merge(c_end),
						})
					} else {
						let col = self.parse_column_def()?;
						AlterTableAction::AddColumn(col)
					}
				} else if let Some(kind) = self.table_index_kind() {
					AlterTableAction::AddIndex(self.parse_table_index(kind)?)
				} else {
					let col = self.parse_column_def()?;
					AlterTableAction::AddColumn(col)
				}
			} else if self.peek_keyword() == Some(Keyword::Drop) {
				self.bump(); // DROP
				if self.peek_keyword() == Some(Keyword::Column) {
					self.bump();
					let (col_name, _) = self.parse_ident()?;
					AlterTableAction::DropColumn {
						name: col_name,
					}
				} else if self.peek_keyword() == Some(Keyword::Primary) {
					self.bump();
					self.expect_keyword(Keyword::Key, "KEY after PRIMARY")?;
					AlterTableAction::DropPrimaryKey
				} else if self.peek_keyword() == Some(Keyword::Index)
					|| self.peek_keyword() == Some(Keyword::Key)
				{
					self.bump();
					let (idx_name, _) = self.parse_ident()?;
					AlterTableAction::DropIndex {
						name: idx_name,
					}
				} else if self.peek_keyword() == Some(Keyword::Foreign) {
					self.bump();
					self.expect_keyword(Keyword::Key, "KEY after FOREIGN")?;
					let (fk_name, _) = self.parse_ident()?;
					AlterTableAction::DropForeignKey {
						name: fk_name,
					}
				} else if self.peek_keyword() == Some(Keyword::Constraint) {
					self.bump();
					let (constraint_name, _) = self.parse_ident()?;
					AlterTableAction::DropConstraint {
						name: constraint_name,
					}
				} else if self.peek_keyword() == Some(Keyword::Check) {
					self.bump();
					let (check_name, _) = self.parse_ident()?;
					AlterTableAction::DropCheck {
						name: check_name,
					}
				} else {
					let (col_name, _) = self.parse_ident()?;
					AlterTableAction::DropColumn {
						name: col_name,
					}
				}
			} else if self.peek_keyword() == Some(Keyword::Modify) {
				self.bump(); // MODIFY
				if self.peek_keyword() == Some(Keyword::Column) {
					self.bump();
				}
				let col = self.parse_column_def()?;
				AlterTableAction::ModifyColumn(col)
			} else if self.peek_keyword() == Some(Keyword::Change) {
				self.bump(); // CHANGE
				if self.peek_keyword() == Some(Keyword::Column) {
					self.bump();
				}
				let (old_name, _) = self.parse_ident()?;
				let new_def = self.parse_column_def()?;
				AlterTableAction::ChangeColumn {
					old_name,
					new_def,
				}
			} else if self.peek_keyword() == Some(Keyword::Rename) {
				self.bump(); // RENAME
				if self.peek_keyword() == Some(Keyword::Column) {
					self.bump(); // COLUMN
					let (old_name, _) = self.parse_ident()?;
					self.expect_keyword(Keyword::To, "'TO'")?;
					let (new_name, _) = self.parse_ident()?;
					AlterTableAction::RenameColumn {
						old_name,
						new_name,
					}
				} else {
					if self.peek_keyword() == Some(Keyword::To)
						|| self.peek_keyword() == Some(Keyword::As)
					{
						self.bump();
					}
					let new_name = self.parse_qualified_name()?;
					AlterTableAction::RenameTable {
						new_name,
					}
				}
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("comment"))
			{
				self.bump();
				if self.peek().kind == TokenKind::Equal {
					self.bump();
				}
				if let TokenKind::StringLiteral(text) = &self.peek().kind {
					let comment = text.clone();
					self.bump();
					AlterTableAction::TableComment(comment)
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "string literal after COMMENT",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else if self.peek_keyword() == Some(Keyword::AutoIncrement)
				|| matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("auto_increment"))
			{
				self.bump();
				if self.peek().kind == TokenKind::Equal {
					self.bump();
				}
				if let TokenKind::IntLiteral(n) = self.peek().kind
					&& n >= 0
				{
					self.bump();
					AlterTableAction::AutoIncrement(n as u64)
				} else if let TokenKind::UnsignedIntLiteral(n) = self.peek().kind {
					self.bump();
					AlterTableAction::AutoIncrement(n)
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "non-negative integer after AUTO_INCREMENT",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "ADD, DROP, MODIFY, CHANGE, or RENAME in ALTER TABLE",
						found: self.peek().kind.to_string(),
					},
				));
			};

			actions.push(action);
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let end = self.peek().span;
		Ok(AlterTableStmt {
			table,
			actions,
			span: start.merge(end),
		})
	}

	pub(super) fn parse_user_host(&mut self) -> ParseResult<(String, Option<String>)> {
		let user = if let TokenKind::StringLiteral(s) = &self.peek().kind {
			let u = s.clone();
			self.bump();
			u
		} else {
			self.parse_ident()?.0
		};

		let host = if let TokenKind::UserVar(ref h) = self.peek().kind {
			let host_str = h.clone();
			self.bump();
			Some(host_str)
		} else if self.peek().kind == TokenKind::At {
			self.bump();
			let h = if let TokenKind::StringLiteral(s) = &self.peek().kind {
				let h_str = s.clone();
				self.bump();
				h_str
			} else {
				self.parse_ident()?.0
			};
			Some(h)
		} else {
			None
		};

		Ok((user, host))
	}

	/// Parse a CREATE USER statement.
	pub fn parse_create_user_stmt(&mut self) -> ParseResult<CreateUserStmt> {
		let start = self.expect_keyword(Keyword::Create, "CREATE")?.span;
		self.expect_keyword(Keyword::User, "USER")?;

		let if_not_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Not)
			&& self.peek_nth_keyword(2) == Some(Keyword::Exists)
		{
			self.bump();
			self.bump();
			self.bump();
			true
		} else {
			false
		};

		let (user, host) = self.parse_user_host()?;

		let identified_by = if self.peek_keyword() == Some(Keyword::Identified) {
			self.bump();
			if self.peek_keyword() == Some(Keyword::By) {
				self.bump();
			}
			if let TokenKind::StringLiteral(s) = &self.peek().kind {
				let pass = s.clone();
				self.bump();
				Some(pass)
			} else {
				Some(self.parse_ident()?.0)
			}
		} else {
			None
		};

		let end = self.peek().span;
		Ok(CreateUserStmt {
			if_not_exists,
			user,
			host,
			identified_by,
			span: start.merge(end),
		})
	}

	/// Parse a DROP USER statement.
	pub fn parse_drop_user_stmt(&mut self) -> ParseResult<DropUserStmt> {
		let start = self.expect_keyword(Keyword::Drop, "DROP")?.span;
		self.expect_keyword(Keyword::User, "USER")?;

		let if_exists = if self.peek_keyword() == Some(Keyword::If)
			&& self.peek_nth_keyword(1) == Some(Keyword::Exists)
		{
			self.bump();
			self.bump();
			true
		} else {
			false
		};

		let mut users = Vec::new();
		loop {
			users.push(self.parse_user_host()?);
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let end = self.peek().span;
		Ok(DropUserStmt {
			if_exists,
			users,
			span: start.merge(end),
		})
	}

	/// Parse one privilege item in a MySQL `GRANT` or `REVOKE` statement (including keyword
	/// privileges such as `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `ALL [PRIVILEGES]`, and optional
	/// `(col1, col2)` column lists).
	fn parse_privilege_item(&mut self) -> ParseResult<String> {
		let base = if self.peek_keyword() == Some(Keyword::All) {
			self.bump();
			if let TokenKind::Ident(ref s) = self.peek().kind
				&& s.eq_ignore_ascii_case("privileges")
			{
				self.bump();
			}
			"ALL".to_owned()
		} else if let TokenKind::Keyword(kw) = self.peek().kind {
			let name = kw.as_str().to_ascii_uppercase();
			self.bump();
			name
		} else {
			self.parse_ident()?.0.to_ascii_uppercase()
		};
		if self.peek().kind == TokenKind::LParen {
			self.bump();
			let mut cols = Vec::new();
			loop {
				cols.push(self.parse_ident()?.0);
				if self.peek().kind == TokenKind::Comma {
					self.bump();
				} else {
					break;
				}
			}
			self.expect(&TokenKind::RParen, "')' after column privilege list")?;
			Ok(format!("{base}({})", cols.join(",")))
		} else {
			Ok(base)
		}
	}

	/// Parse a GRANT statement.
	pub fn parse_grant_stmt(&mut self) -> ParseResult<GrantStmt> {
		let start = self.expect_keyword(Keyword::Grant, "GRANT")?.span;
		let mut privileges = Vec::new();
		loop {
			privileges.push(self.parse_privilege_item()?);

			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let object = if self.peek_keyword() == Some(Keyword::On) {
			self.bump();
			let mut obj = String::new();
			while self.peek_keyword() != Some(Keyword::To)
				&& self.peek().kind != TokenKind::Semicolon
				&& self.peek().kind != TokenKind::Eof
			{
				let tok = self.bump();
				obj.push_str(&tok.kind.to_string());
			}
			Some(obj)
		} else {
			None
		};

		self.expect_keyword(Keyword::To, "TO in GRANT")?;
		let (user, host) = self.parse_user_host()?;

		let end = self.peek().span;
		Ok(GrantStmt {
			privileges,
			object,
			user,
			host,
			span: start.merge(end),
		})
	}

	/// Parse a REVOKE statement.
	pub fn parse_revoke_stmt(&mut self) -> ParseResult<RevokeStmt> {
		let start = self.expect_keyword(Keyword::Revoke, "REVOKE")?.span;
		let mut privileges = Vec::new();
		loop {
			privileges.push(self.parse_privilege_item()?);

			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let object = if self.peek_keyword() == Some(Keyword::On) {
			self.bump();
			let mut obj = String::new();
			while self.peek_keyword() != Some(Keyword::From)
				&& self.peek().kind != TokenKind::Semicolon
				&& self.peek().kind != TokenKind::Eof
			{
				let tok = self.bump();
				obj.push_str(&tok.kind.to_string());
			}
			Some(obj)
		} else {
			None
		};

		self.expect_keyword(Keyword::From, "FROM in REVOKE")?;
		let (user, host) = self.parse_user_host()?;

		let end = self.peek().span;
		Ok(RevokeStmt {
			privileges,
			object,
			user,
			host,
			span: start.merge(end),
		})
	}

	/// Parse a LOCK TABLES statement.
	pub fn parse_lock_tables_stmt(&mut self) -> ParseResult<LockTablesStmt> {
		let start = self.expect_keyword(Keyword::Lock, "LOCK")?.span;
		if self.peek_keyword() == Some(Keyword::Tables)
			|| self.peek_keyword() == Some(Keyword::Table)
		{
			self.bump();
		} else {
			self.expect_keyword(Keyword::Tables, "TABLES after LOCK")?;
		}

		let mut locks = Vec::new();
		loop {
			let table = self.parse_qualified_name()?;
			let lock_type = if self.peek_keyword() == Some(Keyword::Read) {
				self.bump();
				TableLockType::Read
			} else if self.peek_keyword() == Some(Keyword::Write) {
				self.bump();
				TableLockType::Write
			} else {
				TableLockType::Read
			};
			locks.push(TableLock {
				table,
				lock_type,
			});
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		let end = self.peek().span;
		Ok(LockTablesStmt {
			locks,
			span: start.merge(end),
		})
	}

	/// Parse an UNLOCK TABLES statement.
	pub fn parse_unlock_tables_stmt(&mut self) -> ParseResult<UnlockTablesStmt> {
		let start = self.expect_keyword(Keyword::Unlock, "UNLOCK")?.span;
		if self.peek_keyword() == Some(Keyword::Tables)
			|| self.peek_keyword() == Some(Keyword::Table)
		{
			self.bump();
		} else {
			self.expect_keyword(Keyword::Tables, "TABLES after UNLOCK")?;
		}
		let end = self.peek().span;
		Ok(UnlockTablesStmt {
			span: start.merge(end),
		})
	}

	/// Parse a PREPARE statement.
	pub fn parse_prepare_stmt(&mut self) -> ParseResult<PrepareStmt> {
		let start = self.expect_keyword(Keyword::Prepare, "PREPARE")?.span;
		let (name, _) = self.parse_ident()?;
		self.expect_keyword(Keyword::From, "FROM in PREPARE")?;
		let query = if let TokenKind::StringLiteral(s) = &self.peek().kind {
			let q = s.clone();
			self.bump();
			q
		} else if let TokenKind::UserVar(v) = &self.peek().kind {
			let q = format!("@{v}");
			self.bump();
			q
		} else {
			self.parse_ident()?.0
		};
		let end = self.peek().span;
		Ok(PrepareStmt {
			name,
			query,
			span: start.merge(end),
		})
	}

	/// Parse an EXECUTE statement.
	pub fn parse_execute_stmt(&mut self) -> ParseResult<ExecuteStmt> {
		let start = self.expect_keyword(Keyword::Execute, "EXECUTE")?.span;
		let (name, _) = self.parse_ident()?;
		let mut using = Vec::new();
		if self.peek_keyword() == Some(Keyword::Using) {
			self.bump();
			loop {
				using.push(self.parse_expr()?);
				if self.peek().kind == TokenKind::Comma {
					self.bump();
				} else {
					break;
				}
			}
		}
		let end = self.peek().span;
		Ok(ExecuteStmt {
			name,
			using,
			span: start.merge(end),
		})
	}

	/// Parse a DEALLOCATE PREPARE statement.
	pub fn parse_deallocate_stmt(&mut self) -> ParseResult<DeallocateStmt> {
		let start = if self.peek_keyword() == Some(Keyword::Deallocate) {
			self.bump().span
		} else {
			self.expect_keyword(Keyword::Drop, "DROP or DEALLOCATE")?.span
		};
		self.expect_keyword(Keyword::Prepare, "PREPARE")?;
		let (name, _) = self.parse_ident()?;
		let end = self.peek().span;
		Ok(DeallocateStmt {
			name,
			span: start.merge(end),
		})
	}
}
