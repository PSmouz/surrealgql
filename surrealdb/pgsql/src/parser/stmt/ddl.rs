//! PostgreSQL DDL statements parser (`CREATE TABLE`, `CREATE INDEX`, `CREATE VIEW`, `CREATE
//! SCHEMA`, `CREATE DATABASE`, `CREATE EXTENSION`, `CREATE TYPE`, `CREATE DOMAIN`, `ALTER
//! TABLE`, `ALTER TYPE`, `ALTER DOMAIN`, `DROP`).
//!
//! gram.y: CreateStmt, IndexStmt, ViewStmt, CreateSchemaStmt, CreatedbStmt, CreateExtensionStmt,
//! DefineStmt, CreateDomainStmt, AlterTableStmt, AlterEnumStmt, AlterDomainStmt, DropStmt,
//! DropdbStmt

use crate::ast::expr::{ColumnRef, Expr, NullsOrder, OrderDirection, QualifiedName};
use crate::ast::stmt::{
	AlterDomainAction, AlterDomainStmt, AlterPolicyStmt, AlterRoleAction, AlterRoleStmt,
	AlterSequenceStmt, AlterTableAction, AlterTableStmt, AlterTypeAction, AlterTypeStmt,
	ColumnConstraint, ColumnDef, CompositeAttribute, ConstraintTiming, CreateCompositeTypeStmt,
	CreateDatabaseStmt, CreateDomainStmt, CreateExtensionStmt, CreateIndexStmt, CreatePolicyStmt,
	CreateRoleStmt, CreateSchemaStmt, CreateSequenceStmt, CreateTableAsStmt, CreateTableStmt,
	CreateTypeStmt, CreateViewStmt, DatabaseOption, DomainConstraint, DomainConstraintKind,
	DropDatabaseStmt, DropObjectType, DropPolicyStmt, DropRoleStmt, DropStmt, EnumValuePlacement,
	GeneratedStorage, GrantStmt, IdentityGeneration, IdentityOptions, IndexElem,
	MaterializedViewClauses, PolicyCommand, PrivilegeKind, ReferentialAction,
	RefreshMaterializedViewStmt, RelOption, ResTarget, RevokeStmt, RoleOptions, SelectStmt,
	Statement, TableConstraint, TableLike, TablePrivilege, TableRef,
};
use crate::error::{ErrorKind, ParseError, ParseResult};
use crate::lexer::keyword::Keyword;
use crate::lexer::token::TokenKind;
use crate::parser::Parser;
use crate::span::Span;

/// The text of a `createdb_opt_item` value: a string, a quoted identifier, a number, an identifier
/// or a keyword. `None` for any other token. `DEFAULT` is the caller's concern.
///
/// gram.y: createdb_opt_item (`SignedIconst | opt_boolean_or_string | DEFAULT`)
fn database_option_text(kind: &TokenKind) -> Option<String> {
	if let TokenKind::StringConstant(text) | TokenKind::QuotedIdent(text) = kind {
		return Some(text.clone());
	}
	if let TokenKind::Integer(number) = kind {
		return Some(number.to_string());
	}
	if let TokenKind::IntegerRaw(digits) | TokenKind::FloatRaw(digits) = kind {
		return Some((*digits).to_string());
	}
	if let TokenKind::Ident(word) = kind {
		return Some(word.to_string());
	}
	if let TokenKind::Keyword(keyword) = kind {
		return Some(keyword.as_str().to_lowercase());
	}
	None
}

impl<'a> Parser<'a> {
	/// Parse any PostgreSQL `CREATE` statement (TABLE, INDEX, VIEW, MATERIALIZED VIEW, SCHEMA).
	///
	/// Each kind of statement is parsed by a function that is never inlined here, so a call
	/// compiles only the parser of the kind it reaches.
	pub fn parse_create_stmt(&mut self) -> ParseResult<Statement> {
		let create_tok = self.expect(&TokenKind::Keyword(Keyword::Create), "'CREATE'")?;

		// A materialized view takes none of OR REPLACE, TEMPORARY and RECURSIVE.
		if self.peek().kind == TokenKind::Keyword(Keyword::Materialized) {
			let s = self.parse_create_materialized_view_stmt_tail(create_tok.span)?;
			return Ok(Statement::CreateView(Box::new(s)));
		}

		// OR REPLACE -> View
		let or_replace = if self.eat(&TokenKind::Keyword(Keyword::Or))? {
			self.expect(&TokenKind::Keyword(Keyword::Replace), "'REPLACE'")?;
			true
		} else {
			false
		};

		// Optional TEMPORARY / TEMP
		let temporary = self.eat(&TokenKind::Keyword(Keyword::Temporary))?
			|| self.eat(&TokenKind::Keyword(Keyword::Temp))?;

		// Optional RECURSIVE -> View
		let recursive = self.eat(&TokenKind::Keyword(Keyword::Recursive))?;

		if or_replace || recursive || self.peek().kind == TokenKind::Keyword(Keyword::View) {
			let s = self.parse_create_view_stmt_tail(
				create_tok.span,
				or_replace,
				temporary,
				recursive,
			)?;
			return Ok(Statement::CreateView(Box::new(s)));
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Unique)
			|| self.peek().kind == TokenKind::Keyword(Keyword::Index)
		{
			let unique = self.eat(&TokenKind::Keyword(Keyword::Unique))?;
			let s = self.parse_create_index_stmt_tail(create_tok.span, unique)?;
			return Ok(Statement::CreateIndex(Box::new(s)));
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Schema) {
			let s = self.parse_create_schema_stmt_tail(create_tok.span)?;
			return Ok(Statement::CreateSchema(s));
		}

		if !temporary && self.peek().kind == TokenKind::Keyword(Keyword::Database) {
			let s = self.parse_create_database_stmt_tail(create_tok.span)?;
			return Ok(Statement::CreateDatabase(s));
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Extension) {
			let s = self.parse_create_extension_stmt_tail(create_tok.span)?;
			return Ok(Statement::CreateExtension(s));
		}

		if matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("domain"))
		{
			let s = self.parse_create_domain_stmt_tail(create_tok.span)?;
			return Ok(Statement::CreateDomain(Box::new(s)));
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Type) {
			return self.parse_create_type_stmt_tail(create_tok.span);
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Property) {
			let prop_tok = self.bump()?;
			let s =
				self.parse_create_property_graph_stmt_tail(create_tok.span.merge(prop_tok.span))?;
			return Ok(Statement::CreatePropertyGraph(Box::new(s)));
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Sequence) {
			if temporary {
				return self
					.skip_unsupported_statement(create_tok.span, "CREATE TEMPORARY SEQUENCE");
			}
			return self.parse_create_sequence_stmt_tail(create_tok.span);
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Policy) {
			return self.parse_create_policy_stmt_tail(create_tok.span);
		}
		if self.peek().kind == TokenKind::Keyword(Keyword::Role) {
			return self.parse_create_role_stmt_tail(create_tok.span);
		}

		const UNSUPPORTED: [(Keyword, &str); 3] = [
			(Keyword::Tablespace, "CREATE TABLESPACE"),
			(Keyword::User, "CREATE USER"),
			(Keyword::Group, "CREATE GROUP"),
		];
		let kind = &self.peek().kind;
		if let Some((_, feature)) =
			UNSUPPORTED.iter().find(|(object, _)| *kind == TokenKind::Keyword(*object))
		{
			return self.skip_unsupported_statement(create_tok.span, feature);
		}

		// Otherwise CREATE TABLE
		self.parse_create_table_stmt_tail(create_tok.span, temporary)
	}

	/// Parse `SEQUENCE [IF NOT EXISTS] name [START [WITH] n]` given an already consumed `CREATE`.
	/// A sequence option other than `START` is an unsupported feature: the statement is skipped
	/// and refused, not read with the option ignored.
	///
	/// gram.y: CreateSeqStmt, OptSeqOptList, SeqOptElem
	/// Parse a signed integer literal (`[+ | -] integer`) for sequence options.
	fn parse_sequence_int(&mut self) -> ParseResult<(i64, Span)> {
		let negative = if self.eat(&TokenKind::Operator("-"))? {
			true
		} else {
			let _ = self.eat(&TokenKind::Operator("+"))?;
			false
		};
		let number = self.bump()?;
		let TokenKind::Integer(value) = number.kind else {
			return Err(ParseError::new(
				number.span,
				ErrorKind::UnexpectedToken {
					expected: "an integer",
					found: number.kind.to_string(),
				},
			));
		};
		let signed = if negative {
			value.checked_neg().ok_or_else(|| {
				ParseError::new(number.span, ErrorKind::InvalidStatement("integer out of range"))
			})?
		} else {
			value
		};
		Ok((signed, number.span))
	}

	/// Parse `CREATE SEQUENCE [IF NOT EXISTS] name [options...]`.
	fn parse_create_sequence_stmt_tail(&mut self, start_span: Span) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Sequence), "'SEQUENCE'")?;
		let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};
		let name = self.parse_qualified_name()?;
		let mut end_span = name.span;
		let mut as_type = None;
		let mut increment = None;
		let mut min_value = None;
		let mut max_value = None;
		let mut start = None;
		let mut cache = None;
		let mut cycle = None;
		let mut owned_by = None;
		while self.peek().kind != TokenKind::Semi && !self.peek().is_eof() {
			if self.peek().kind == TokenKind::Keyword(Keyword::As) {
				let tok = self.bump()?;
				if as_type.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let ty = self.parse_type_name()?;
				end_span = ty.span;
				as_type = Some(ty.name.parts.join("."));
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Increment) {
				let tok = self.bump()?;
				if increment.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				self.eat(&TokenKind::Keyword(Keyword::By))?;
				let (v, sp) = self.parse_sequence_int()?;
				increment = Some(v);
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Minvalue) {
				let tok = self.bump()?;
				if min_value.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let (v, sp) = self.parse_sequence_int()?;
				min_value = Some(Some(v));
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Maxvalue) {
				let tok = self.bump()?;
				if max_value.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let (v, sp) = self.parse_sequence_int()?;
				max_value = Some(Some(v));
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Start) {
				let tok = self.bump()?;
				if start.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				self.eat(&TokenKind::Keyword(Keyword::With))?;
				let (v, sp) = self.parse_sequence_int()?;
				start = Some(v);
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Cache) {
				let tok = self.bump()?;
				if cache.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let (v, sp) = self.parse_sequence_int()?;
				cache = Some(v);
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Cycle) {
				let tok = self.bump()?;
				if cycle.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				cycle = Some(true);
				end_span = tok.span;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::No) {
				let no_tok = self.bump()?;
				if self.peek().kind == TokenKind::Keyword(Keyword::Minvalue) {
					let tok = self.bump()?;
					if min_value.is_some() {
						return Err(ParseError::new(
							no_tok.span,
							ErrorKind::InvalidStatement("conflicting or redundant options"),
						));
					}
					min_value = Some(None);
					end_span = tok.span;
				} else if self.peek().kind == TokenKind::Keyword(Keyword::Maxvalue) {
					let tok = self.bump()?;
					if max_value.is_some() {
						return Err(ParseError::new(
							no_tok.span,
							ErrorKind::InvalidStatement("conflicting or redundant options"),
						));
					}
					max_value = Some(None);
					end_span = tok.span;
				} else if self.peek().kind == TokenKind::Keyword(Keyword::Cycle) {
					let tok = self.bump()?;
					if cycle.is_some() {
						return Err(ParseError::new(
							no_tok.span,
							ErrorKind::InvalidStatement("conflicting or redundant options"),
						));
					}
					cycle = Some(false);
					end_span = tok.span;
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "MINVALUE, MAXVALUE, or CYCLE after NO",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Owned) {
				let tok = self.bump()?;
				if owned_by.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				self.expect(&TokenKind::Keyword(Keyword::By), "'BY'")?;
				if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("none"))
				{
					let none_tok = self.bump()?;
					owned_by = Some(None);
					end_span = none_tok.span;
				} else {
					let owner = self.parse_qualified_name()?;
					end_span = owner.span;
					owned_by = Some(Some(owner));
				}
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "sequence option or ';'",
						found: self.peek().kind.to_string(),
					},
				));
			}
		}
		Ok(Statement::CreateSequence(Box::new(CreateSequenceStmt {
			name,
			if_not_exists,
			as_type,
			increment,
			min_value,
			max_value,
			start,
			cache,
			cycle,
			owned_by,
			span: start_span.merge(end_span),
		})))
	}

	/// Parse `ALTER SEQUENCE [IF EXISTS] name [options...]`.
	pub fn parse_alter_sequence_stmt(&mut self) -> ParseResult<Statement> {
		let start_span = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?.span;
		self.expect(&TokenKind::Keyword(Keyword::Sequence), "'SEQUENCE'")?;
		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};
		let name = self.parse_qualified_name()?;
		let mut end_span = name.span;
		if self.eat(&TokenKind::Keyword(Keyword::Rename))? {
			self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
			let (new_name, sp) = self.parse_ident()?;
			return Ok(Statement::AlterSequence(Box::new(AlterSequenceStmt {
				name,
				if_exists,
				as_type: None,
				restart: None,
				start: None,
				increment: None,
				min_value: None,
				max_value: None,
				cache: None,
				cycle: None,
				owned_by: None,
				rename_to: Some(new_name),
				set_schema: None,
				span: start_span.merge(sp),
			})));
		}
		if self.peek().kind == TokenKind::Keyword(Keyword::Set)
			&& self.peek2()?.kind == TokenKind::Keyword(Keyword::Schema)
		{
			self.bump()?;
			self.bump()?;
			let (new_schema, sp) = self.parse_ident()?;
			return Ok(Statement::AlterSequence(Box::new(AlterSequenceStmt {
				name,
				if_exists,
				as_type: None,
				restart: None,
				start: None,
				increment: None,
				min_value: None,
				max_value: None,
				cache: None,
				cycle: None,
				owned_by: None,
				rename_to: None,
				set_schema: Some(new_schema),
				span: start_span.merge(sp),
			})));
		}
		// Unsupported ALTER SEQUENCE sub-forms (OWNER TO / SET LOGGED / SET UNLOGGED).
		if matches!(self.peek().kind, TokenKind::Keyword(Keyword::Set | Keyword::Owner)) {
			return self.skip_unsupported_statement(start_span, "ALTER SEQUENCE");
		}
		let mut as_type = None;
		let mut restart = None;
		let mut start = None;
		let mut increment = None;
		let mut min_value = None;
		let mut max_value = None;
		let mut cache = None;
		let mut cycle = None;
		let mut owned_by = None;
		while self.peek().kind != TokenKind::Semi && !self.peek().is_eof() {
			if self.peek().kind == TokenKind::Keyword(Keyword::As) {
				let tok = self.bump()?;
				if as_type.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let ty = self.parse_type_name()?;
				end_span = ty.span;
				as_type = Some(ty.name.parts.join("."));
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Restart) {
				let tok = self.bump()?;
				if restart.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let has_with = self.eat(&TokenKind::Keyword(Keyword::With))?;
				if has_with
					|| matches!(
						self.peek().kind,
						TokenKind::Integer(_) | TokenKind::Operator("-") | TokenKind::Operator("+")
					) {
					let (v, sp) = self.parse_sequence_int()?;
					restart = Some(Some(v));
					end_span = sp;
				} else {
					restart = Some(None);
					end_span = tok.span;
				}
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Start) {
				let tok = self.bump()?;
				if start.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				self.eat(&TokenKind::Keyword(Keyword::With))?;
				let (v, sp) = self.parse_sequence_int()?;
				start = Some(v);
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Increment) {
				let tok = self.bump()?;
				if increment.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				self.eat(&TokenKind::Keyword(Keyword::By))?;
				let (v, sp) = self.parse_sequence_int()?;
				increment = Some(v);
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Minvalue) {
				let tok = self.bump()?;
				if min_value.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let (v, sp) = self.parse_sequence_int()?;
				min_value = Some(Some(v));
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Maxvalue) {
				let tok = self.bump()?;
				if max_value.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let (v, sp) = self.parse_sequence_int()?;
				max_value = Some(Some(v));
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Cache) {
				let tok = self.bump()?;
				if cache.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				let (v, sp) = self.parse_sequence_int()?;
				cache = Some(v);
				end_span = sp;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Cycle) {
				let tok = self.bump()?;
				if cycle.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				cycle = Some(true);
				end_span = tok.span;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::No) {
				let no_tok = self.bump()?;
				if self.peek().kind == TokenKind::Keyword(Keyword::Minvalue) {
					let tok = self.bump()?;
					if min_value.is_some() {
						return Err(ParseError::new(
							no_tok.span,
							ErrorKind::InvalidStatement("conflicting or redundant options"),
						));
					}
					min_value = Some(None);
					end_span = tok.span;
				} else if self.peek().kind == TokenKind::Keyword(Keyword::Maxvalue) {
					let tok = self.bump()?;
					if max_value.is_some() {
						return Err(ParseError::new(
							no_tok.span,
							ErrorKind::InvalidStatement("conflicting or redundant options"),
						));
					}
					max_value = Some(None);
					end_span = tok.span;
				} else if self.peek().kind == TokenKind::Keyword(Keyword::Cycle) {
					let tok = self.bump()?;
					if cycle.is_some() {
						return Err(ParseError::new(
							no_tok.span,
							ErrorKind::InvalidStatement("conflicting or redundant options"),
						));
					}
					cycle = Some(false);
					end_span = tok.span;
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "MINVALUE, MAXVALUE, or CYCLE after NO",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Owned) {
				let tok = self.bump()?;
				if owned_by.is_some() {
					return Err(ParseError::new(
						tok.span,
						ErrorKind::InvalidStatement("conflicting or redundant options"),
					));
				}
				self.expect(&TokenKind::Keyword(Keyword::By), "'BY'")?;
				if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("none"))
				{
					let none_tok = self.bump()?;
					owned_by = Some(None);
					end_span = none_tok.span;
				} else {
					let owner = self.parse_qualified_name()?;
					end_span = owner.span;
					owned_by = Some(Some(owner));
				}
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "ALTER SEQUENCE option or ';'",
						found: self.peek().kind.to_string(),
					},
				));
			}
		}
		Ok(Statement::AlterSequence(Box::new(AlterSequenceStmt {
			name,
			if_exists,
			as_type,
			restart,
			start,
			increment,
			min_value,
			max_value,
			cache,
			cycle,
			owned_by,
			rename_to: None,
			set_schema: None,
			span: start_span.merge(end_span),
		})))
	}

	/// Parse an optional `WITH (name [= value], ...)` list of storage parameters.
	///
	/// gram.y: opt_reloptions
	fn parse_opt_reloptions(&mut self) -> ParseResult<Vec<RelOption>> {
		if !self.eat(&TokenKind::Keyword(Keyword::With))? {
			return Ok(Vec::new());
		}
		self.expect(&TokenKind::LParen, "'('")?;
		let mut options = Vec::new();
		loop {
			let (name, name_span) = self.parse_ident()?;
			let (value, span) = if self.eat(&TokenKind::Operator("="))? {
				let value = self.parse_expr()?;
				let span = name_span.merge(value.span());
				(Some(value), span)
			} else {
				(None, name_span)
			};
			options.push(RelOption {
				name,
				value,
				span,
			});
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')'")?;
		Ok(options)
	}

	/// Parse a PostgreSQL `CREATE TABLE` statement given an already consumed `CREATE` (and optional
	/// `TEMP`).
	#[inline(never)]
	pub fn parse_create_table_stmt_tail(
		&mut self,
		start_span: Span,
		temporary: bool,
	) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Table), "'TABLE'")?;

		// Optional IF NOT EXISTS
		let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		let name = self.parse_qualified_name()?;

		// `CREATE TABLE name [(col, ...)] [ON COMMIT ...] AS query [WITH [NO] DATA]` takes its
		// columns from the query. Probe past a parenthesized list and optional `ON COMMIT` to
		// detect CTAS.
		let is_ctas_with_cols = self.peek().kind == TokenKind::LParen && {
			let mut probe = self.clone();
			probe.skip_parenthesized().is_ok()
				&& (probe.peek().kind == TokenKind::Keyword(Keyword::As)
					|| (probe.parse_opt_on_commit().is_ok_and(|opt| opt.is_some())
						&& probe.peek().kind == TokenKind::Keyword(Keyword::As)))
		};
		let is_ctas_on_commit = self.peek().kind == TokenKind::Keyword(Keyword::On) && {
			let mut probe = self.clone();
			probe.parse_opt_on_commit().is_ok_and(|opt| opt.is_some())
				&& probe.peek().kind == TokenKind::Keyword(Keyword::As)
		};
		if self.peek().kind == TokenKind::Keyword(Keyword::As)
			|| is_ctas_with_cols
			|| is_ctas_on_commit
		{
			let columns = if is_ctas_with_cols {
				self.parse_column_name_list()?
			} else {
				Vec::new()
			};
			let on_commit = self.parse_opt_on_commit()?;
			self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;
			let query = if self.eat(&TokenKind::Keyword(Keyword::Table))? {
				let source = self.parse_qualified_name()?;
				let src_span = source.span;
				SelectStmt {
					with: None,
					distinct: None,
					targets: vec![ResTarget {
						expr: Expr::ColumnRef(ColumnRef {
							fields: vec!["*".to_owned()],
							span: src_span,
						}),
						alias: None,
						span: src_span,
					}],
					from: vec![TableRef::Table {
						name: source,
						alias: None,
						span: src_span,
					}],
					where_clause: None,
					group_by: Vec::new(),
					having: None,
					window: Vec::new(),
					order_by: Vec::new(),
					limit: None,
					offset: None,
					locking: Vec::new(),
					set_op: None,
					group: None,
					span: src_span,
				}
			} else {
				self.parse_select_stmt()?
			};
			let mut end_span = query.span;
			let with_data = if self.eat(&TokenKind::Keyword(Keyword::With))? {
				let no_data = self.eat(&TokenKind::Keyword(Keyword::No))?;
				let data_tok = self.expect(&TokenKind::Keyword(Keyword::Data), "'DATA'")?;
				end_span = data_tok.span;
				!no_data
			} else {
				true
			};
			return Ok(Statement::CreateTableAs(Box::new(CreateTableAsStmt {
				name,
				if_not_exists,
				temporary,
				on_commit,
				columns,
				query: Box::new(query),
				with_data,
				span: start_span.merge(end_span),
			})));
		}

		// Parenthesized elements (columns, table constraints & LIKE clauses)
		self.expect(&TokenKind::LParen, "'('")?;

		let mut columns = Vec::new();
		let mut constraints = Vec::new();
		let mut likes = Vec::new();

		loop {
			if self.peek().kind == TokenKind::Keyword(Keyword::Like) {
				likes.push(self.parse_table_like()?);
			} else if self.at_exclusion_constraint() {
				constraints.push(self.parse_exclusion_constraint()?);
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Primary)
				|| self.peek().kind == TokenKind::Keyword(Keyword::Unique)
				|| self.peek().kind == TokenKind::Keyword(Keyword::Foreign)
				|| self.peek().kind == TokenKind::Keyword(Keyword::Check)
			{
				constraints.push(self.parse_table_constraint_tail(None)?);
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Constraint) {
				self.bump()?; // consume CONSTRAINT
				let (constraint_name, _) = self.parse_ident()?;
				constraints.push(self.parse_table_constraint_tail(Some(constraint_name))?);
			} else {
				columns.push(self.parse_column_def()?);
			}

			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}

		let r_paren = self.expect(&TokenKind::RParen, "')'")?;
		let mut end_span = r_paren.span;

		// Storage parameters and optional `ON COMMIT { PRESERVE ROWS | DELETE ROWS | DROP }` in
		// either order.
		let mut on_commit = self.parse_opt_on_commit()?;
		self.parse_opt_reloptions()?;
		if on_commit.is_none() {
			on_commit = self.parse_opt_on_commit()?;
		}
		if on_commit.is_some() {
			end_span = self.peek().span;
		}
		let span = start_span.merge(end_span);

		Ok(Statement::CreateTable(Box::new(CreateTableStmt {
			name,
			if_not_exists,
			temporary,
			on_commit,
			columns,
			constraints,
			likes,
			span,
		})))
	}

	/// Parse optional `ON COMMIT { PRESERVE ROWS | DELETE ROWS | DROP }`.
	fn parse_opt_on_commit(&mut self) -> ParseResult<Option<crate::ast::stmt::OnCommitAction>> {
		if self.peek().kind != TokenKind::Keyword(Keyword::On) {
			return Ok(None);
		}
		if self.peek2()?.kind != TokenKind::Keyword(Keyword::Commit) {
			return Ok(None);
		}
		self.bump()?; // ON
		self.bump()?; // COMMIT
		let action = if self.eat(&TokenKind::Keyword(Keyword::Preserve))? {
			self.expect(&TokenKind::Keyword(Keyword::Rows), "'ROWS'")?;
			crate::ast::stmt::OnCommitAction::PreserveRows
		} else if self.eat(&TokenKind::Keyword(Keyword::Delete))? {
			self.expect(&TokenKind::Keyword(Keyword::Rows), "'ROWS'")?;
			crate::ast::stmt::OnCommitAction::DeleteRows
		} else if self.eat(&TokenKind::Keyword(Keyword::Drop))? {
			crate::ast::stmt::OnCommitAction::Drop
		} else {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "PRESERVE ROWS, DELETE ROWS, or DROP",
					found: self.peek().kind.to_string(),
				},
			));
		};
		Ok(Some(action))
	}

	/// Parse a PostgreSQL `CREATE TABLE` statement.
	///
	/// gram.y: CreateStmt
	pub fn parse_create_table_stmt(&mut self) -> ParseResult<Statement> {
		let create_tok = self.expect(&TokenKind::Keyword(Keyword::Create), "'CREATE'")?;
		let temporary = self.eat(&TokenKind::Keyword(Keyword::Temporary))?
			|| self.eat(&TokenKind::Keyword(Keyword::Temp))?;
		self.parse_create_table_stmt_tail(create_tok.span, temporary)
	}

	/// Parse a PostgreSQL `CREATE INDEX` statement given already consumed `CREATE [UNIQUE]`.
	#[inline(never)]
	fn parse_create_index_stmt_tail(
		&mut self,
		start_span: Span,
		unique: bool,
	) -> ParseResult<CreateIndexStmt> {
		self.expect(&TokenKind::Keyword(Keyword::Index), "'INDEX'")?;

		let concurrently = self.eat(&TokenKind::Keyword(Keyword::Concurrently))?;

		let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		// Index name (optional in PG if omitted before ON)
		let name = if self.peek().kind != TokenKind::Keyword(Keyword::On) {
			let (n, _) = self.parse_ident()?;
			Some(n)
		} else {
			None
		};

		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;
		let table = self.parse_qualified_name()?;

		// Optional USING method
		let method = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
			let (m, _) = self.parse_ident()?;
			Some(m)
		} else {
			None
		};

		self.expect(&TokenKind::LParen, "'('")?;
		let mut columns = Vec::new();
		loop {
			let expr = self.parse_expr()?;
			let mut span = expr.span();

			// gram.y: index_elem (opt_qualified_name)
			let opclass =
				if matches!(self.peek().kind, TokenKind::Ident(_) | TokenKind::QuotedIdent(_)) {
					Some(self.parse_qualified_name()?)
				} else {
					None
				};

			let direction = if self.eat(&TokenKind::Keyword(Keyword::Asc))? {
				Some(OrderDirection::Asc)
			} else if self.eat(&TokenKind::Keyword(Keyword::Desc))? {
				Some(OrderDirection::Desc)
			} else {
				None
			};

			let nulls = if self.eat(&TokenKind::Keyword(Keyword::Nulls))? {
				if self.eat(&TokenKind::Keyword(Keyword::First))? {
					Some(NullsOrder::First)
				} else if self.eat(&TokenKind::Keyword(Keyword::Last))? {
					Some(NullsOrder::Last)
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "FIRST or LAST",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else {
				None
			};

			span = span.merge(self.peek().span);
			columns.push(IndexElem {
				expr,
				opclass,
				direction,
				nulls,
				span,
			});

			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')'")?;

		// gram.y: opt_reloptions
		let options = self.parse_opt_reloptions()?;

		let predicate = if self.eat(&TokenKind::Keyword(Keyword::Where))? {
			Some(self.parse_expr()?)
		} else {
			None
		};

		let end_span = predicate.as_ref().map(|e| e.span()).unwrap_or_else(|| self.peek().span);
		let span = start_span.merge(end_span);

		Ok(CreateIndexStmt {
			unique,
			concurrently,
			if_not_exists,
			name,
			table,
			method,
			columns,
			options,
			predicate,
			span,
		})
	}

	/// Parse a PostgreSQL `CREATE VIEW` statement given already consumed `CREATE [OR REPLACE]
	/// [TEMP] [RECURSIVE]`.
	#[inline(never)]
	fn parse_create_view_stmt_tail(
		&mut self,
		start_span: Span,
		or_replace: bool,
		temporary: bool,
		recursive: bool,
	) -> ParseResult<CreateViewStmt> {
		self.expect(&TokenKind::Keyword(Keyword::View), "'VIEW'")?;

		let name = self.parse_qualified_name()?;

		// Optional column list: `(col1, col2, ...)`
		let columns = if self.peek().kind == TokenKind::LParen {
			self.parse_column_name_list()?
		} else {
			Vec::new()
		};

		// Optional view options: `WITH (security_invoker = true, security_barrier = true, ...)`
		if self.eat(&TokenKind::Keyword(Keyword::With))? {
			self.skip_parenthesized()?;
		}

		self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;
		let query = self.parse_select_stmt()?;
		let span = start_span.merge(query.span);

		Ok(CreateViewStmt {
			or_replace,
			temporary,
			recursive,
			materialized: None,
			name,
			columns,
			query: Box::new(query),
			span,
		})
	}

	/// Parse a PostgreSQL `CREATE MATERIALIZED VIEW` statement given an already consumed
	/// `CREATE`.
	///
	/// gram.y: CreateMatViewStmt, create_mv_target, opt_with_data
	#[inline(never)]
	fn parse_create_materialized_view_stmt_tail(
		&mut self,
		start_span: Span,
	) -> ParseResult<CreateViewStmt> {
		self.expect(&TokenKind::Keyword(Keyword::Materialized), "'MATERIALIZED'")?;
		self.expect(&TokenKind::Keyword(Keyword::View), "'VIEW'")?;

		let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		let name = self.parse_qualified_name()?;

		let columns = if self.peek().kind == TokenKind::LParen {
			self.parse_column_name_list()?
		} else {
			Vec::new()
		};

		let access_method = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
			let (method, _) = self.parse_ident()?;
			Some(method)
		} else {
			None
		};
		let options = self.parse_opt_reloptions()?;
		let tablespace = if self.eat(&TokenKind::Keyword(Keyword::Tablespace))? {
			let (tablespace, _) = self.parse_ident()?;
			Some(tablespace)
		} else {
			None
		};

		self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;
		let query = self.parse_select_stmt()?;
		let (with_data, end_span) = self.parse_opt_with_data(query.span)?;

		Ok(CreateViewStmt {
			or_replace: false,
			temporary: false,
			recursive: false,
			materialized: Some(MaterializedViewClauses {
				if_not_exists,
				access_method,
				options,
				tablespace,
				with_data,
			}),
			name,
			columns,
			query: Box::new(query),
			span: start_span.merge(end_span),
		})
	}

	/// Parse an optional `WITH DATA` or `WITH NO DATA`, which follows a span ending at `end`.
	/// Returns the choice and the span now ending the statement.
	///
	/// gram.y: opt_with_data
	fn parse_opt_with_data(&mut self, end: Span) -> ParseResult<(Option<bool>, Span)> {
		if !self.eat(&TokenKind::Keyword(Keyword::With))? {
			return Ok((None, end));
		}
		let with_data = !self.eat(&TokenKind::Keyword(Keyword::No))?;
		let data = self.expect(&TokenKind::Keyword(Keyword::Data), "'DATA'")?;
		Ok((Some(with_data), end.merge(data.span)))
	}

	/// Parse a PostgreSQL `REFRESH MATERIALIZED VIEW` statement.
	///
	/// gram.y: RefreshMatViewStmt
	pub fn parse_refresh_materialized_view_stmt(
		&mut self,
	) -> ParseResult<RefreshMaterializedViewStmt> {
		let refresh_tok = self.expect(&TokenKind::Keyword(Keyword::Refresh), "'REFRESH'")?;
		self.expect(&TokenKind::Keyword(Keyword::Materialized), "'MATERIALIZED'")?;
		self.expect(&TokenKind::Keyword(Keyword::View), "'VIEW'")?;
		let concurrently = self.eat(&TokenKind::Keyword(Keyword::Concurrently))?;
		let name = self.parse_qualified_name()?;
		let (with_data, end_span) = self.parse_opt_with_data(name.span)?;
		Ok(RefreshMaterializedViewStmt {
			concurrently,
			name,
			with_data,
			span: refresh_tok.span.merge(end_span),
		})
	}

	/// Parse a PostgreSQL `CREATE SCHEMA` statement given already consumed `CREATE`.
	#[inline(never)]
	fn parse_create_schema_stmt_tail(&mut self, start_span: Span) -> ParseResult<CreateSchemaStmt> {
		self.expect(&TokenKind::Keyword(Keyword::Schema), "'SCHEMA'")?;

		let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		let (name, name_span) = self.parse_ident()?;
		let span = start_span.merge(name_span);

		Ok(CreateSchemaStmt {
			if_not_exists,
			name,
			span,
		})
	}

	/// Parse a PostgreSQL `CREATE DATABASE` statement given an already consumed `CREATE`.
	///
	/// gram.y: CreatedbStmt, opt_with, createdb_opt_list, createdb_opt_items, createdb_opt_item,
	/// createdb_opt_name, opt_equal
	fn parse_create_database_stmt_tail(
		&mut self,
		start_span: Span,
	) -> ParseResult<CreateDatabaseStmt> {
		self.expect(&TokenKind::Keyword(Keyword::Database), "'DATABASE'")?;
		let (name, name_span) = self.parse_ident()?;
		let mut span = start_span.merge(name_span);

		self.eat(&TokenKind::Keyword(Keyword::With))?;
		let mut options = Vec::new();
		while !matches!(self.peek().kind, TokenKind::Semi | TokenKind::Eof) {
			let (mut option, option_span) = self.parse_col_label()?;
			span = span.merge(option_span);
			// createdb_opt_name: CONNECTION LIMIT
			if option == "connection" && self.peek().kind == TokenKind::Keyword(Keyword::Limit) {
				span = span.merge(self.bump()?.span);
				option.push_str(" limit");
			}
			self.eat(&TokenKind::Operator("="))?;
			let value_tok = self.peek().clone();
			let value = if value_tok.kind == TokenKind::Keyword(Keyword::Default) {
				None
			} else if let Some(text) = database_option_text(&value_tok.kind) {
				Some(text)
			} else {
				return Err(ParseError::new(
					value_tok.span,
					ErrorKind::UnexpectedToken {
						expected: "a database option value",
						found: value_tok.kind.to_string(),
					},
				));
			};
			span = span.merge(self.bump()?.span);
			options.push(DatabaseOption {
				name: option,
				value,
			});
		}

		Ok(CreateDatabaseStmt {
			name,
			options,
			span,
		})
	}

	/// Parse a PostgreSQL `DROP DATABASE` statement given an already consumed `DROP`.
	///
	/// gram.y: DropdbStmt, drop_option_list, drop_option
	fn parse_drop_database_stmt_tail(&mut self, start_span: Span) -> ParseResult<DropDatabaseStmt> {
		self.expect(&TokenKind::Keyword(Keyword::Database), "'DATABASE'")?;
		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};
		let (name, name_span) = self.parse_ident()?;
		let mut span = start_span.merge(name_span);

		let mut force = false;
		let with = self.eat(&TokenKind::Keyword(Keyword::With))?;
		if with || self.peek().kind == TokenKind::LParen {
			self.expect(&TokenKind::LParen, "'('")?;
			loop {
				self.expect(&TokenKind::Keyword(Keyword::Force), "'FORCE'")?;
				force = true;
				if !self.eat(&TokenKind::Comma)? {
					break;
				}
			}
			span = span.merge(self.expect(&TokenKind::RParen, "')'")?.span);
		}

		Ok(DropDatabaseStmt {
			if_exists,
			name,
			force,
			span,
		})
	}

	/// Parse a PostgreSQL `CREATE EXTENSION` statement given an already consumed `CREATE`.
	///
	/// gram.y: CreateExtensionStmt
	#[inline(never)]
	fn parse_create_extension_stmt_tail(
		&mut self,
		start_span: Span,
	) -> ParseResult<CreateExtensionStmt> {
		self.expect(&TokenKind::Keyword(Keyword::Extension), "'EXTENSION'")?;

		let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		let (name, name_span) = self.parse_ident()?;
		let mut span = start_span.merge(name_span);

		// gram.y: opt_with create_extension_opt_list
		self.eat(&TokenKind::Keyword(Keyword::With))?;
		let mut schema = None;
		let mut version = None;
		let mut cascade = false;
		loop {
			if self.eat(&TokenKind::Keyword(Keyword::Schema))? {
				let (value, value_span) = self.parse_ident()?;
				schema = Some(value);
				span = span.merge(value_span);
			} else if self.eat(&TokenKind::Keyword(Keyword::Version))? {
				let (value, value_span) =
					if matches!(self.peek().kind, TokenKind::StringConstant(_)) {
						self.parse_string_constant()?
					} else {
						self.parse_ident()?
					};
				version = Some(value);
				span = span.merge(value_span);
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Cascade) {
				span = span.merge(self.bump()?.span);
				cascade = true;
			} else {
				break;
			}
		}

		Ok(CreateExtensionStmt {
			if_not_exists,
			name,
			schema,
			version,
			cascade,
			span,
		})
	}

	/// Parse the rest of `CREATE TYPE name AS ENUM ('a', ...)` or `CREATE TYPE name AS (attr
	/// type, ...)` after `CREATE`.
	///
	/// gram.y: DefineStmt (CREATE TYPE_P any_name AS ENUM_P '(' opt_enum_val_list ')'), and
	/// DefineStmt (CREATE TYPE_P any_name AS '(' OptTableFuncElementList ')')
	#[inline(never)]
	fn parse_create_type_stmt_tail(&mut self, start_span: Span) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Type), "'TYPE'")?;
		let name = self.parse_qualified_name()?;
		self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;
		if self.peek().kind == TokenKind::LParen {
			return self.parse_create_composite_type_body(name, start_span);
		}
		self.expect(&TokenKind::Keyword(Keyword::Enum), "'ENUM'")?;
		self.expect(&TokenKind::LParen, "'('")?;
		let mut labels = Vec::new();
		let mut span = start_span;
		if self.peek().kind != TokenKind::RParen {
			loop {
				let (label, label_span) = self.parse_string_constant()?;
				labels.push(label);
				span = span.merge(label_span);
				if !self.eat(&TokenKind::Comma)? {
					break;
				}
			}
		}
		let close = self.expect(&TokenKind::RParen, "')'")?;
		Ok(Statement::CreateType(Box::new(CreateTypeStmt {
			name,
			labels,
			span: span.merge(close.span),
		})))
	}

	/// Parse the parenthesised attribute list of `CREATE TYPE name AS (attr type, ...)`.
	/// An attribute is a column name and a type; constraints are not part of the grammar.
	///
	/// gram.y: DefineStmt (CREATE TYPE_P any_name AS '(' OptTableFuncElementList ')'),
	/// TableFuncElement
	fn parse_create_composite_type_body(
		&mut self,
		name: QualifiedName,
		start_span: Span,
	) -> ParseResult<Statement> {
		self.expect(&TokenKind::LParen, "'('")?;
		let mut attributes = Vec::new();
		if self.peek().kind != TokenKind::RParen {
			loop {
				let (attr_name, attr_span) = self.parse_ident()?;
				let data_type = self.parse_type_name()?;
				let span = attr_span.merge(data_type.span);
				attributes.push(CompositeAttribute {
					name: attr_name,
					data_type,
					span,
				});
				if !self.eat(&TokenKind::Comma)? {
					break;
				}
			}
		}
		let close = self.expect(&TokenKind::RParen, "')'")?;
		Ok(Statement::CreateCompositeType(Box::new(CreateCompositeTypeStmt {
			name,
			attributes,
			span: start_span.merge(close.span),
		})))
	}

	/// Parse a parenthesised CHECK expression `(expr)` and return it with the span of the closing
	/// parenthesis.
	///
	/// gram.y: ColConstraintElem (CHECK '(' a_expr ')')
	fn parse_check_expr(&mut self) -> ParseResult<(Expr, Span)> {
		self.expect(&TokenKind::LParen, "'('")?;
		let expr = self.parse_expr()?;
		let close = self.expect(&TokenKind::RParen, "')'")?;
		Ok((expr, close.span))
	}

	/// Parse the rest of `CREATE DOMAIN name [AS] type [DEFAULT expr] [constraint ...]` after
	/// `CREATE`. The caller has checked that the next word is `DOMAIN`, which is not a keyword.
	///
	/// gram.y: CreateDomainStmt, ColQualList, ColConstraint
	#[inline(never)]
	fn parse_create_domain_stmt_tail(&mut self, start_span: Span) -> ParseResult<CreateDomainStmt> {
		self.bump()?;
		let name = self.parse_qualified_name()?;
		self.eat(&TokenKind::Keyword(Keyword::As))?;
		let data_type = self.parse_type_name()?;
		let mut span = start_span.merge(data_type.span);
		let mut has_default = false;
		let mut constraints = Vec::new();
		loop {
			let element_start = self.peek().span;
			let constraint_name = if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
				Some(self.parse_ident()?.0)
			} else {
				None
			};
			if self.eat(&TokenKind::Keyword(Keyword::Not))? {
				let null = self.expect(&TokenKind::Keyword(Keyword::Null), "'NULL'")?;
				span = span.merge(null.span);
				constraints.push(DomainConstraint {
					name: constraint_name,
					kind: DomainConstraintKind::NotNull,
					span: element_start.merge(null.span),
				});
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Null) {
				let null = self.bump()?;
				span = span.merge(null.span);
				constraints.push(DomainConstraint {
					name: constraint_name,
					kind: DomainConstraintKind::Null,
					span: element_start.merge(null.span),
				});
			} else if self.eat(&TokenKind::Keyword(Keyword::Check))? {
				let (check, close) = self.parse_check_expr()?;
				span = span.merge(close);
				constraints.push(DomainConstraint {
					name: constraint_name,
					kind: DomainConstraintKind::Check(check),
					span: element_start.merge(close),
				});
			} else if constraint_name.is_none()
				&& self.peek().kind == TokenKind::Keyword(Keyword::Default)
			{
				let default_tok = self.bump()?;
				if has_default {
					return Err(ParseError::new(
						default_tok.span,
						ErrorKind::UnexpectedToken {
							expected: "at most one DEFAULT",
							found: "DEFAULT".to_string(),
						},
					));
				}
				has_default = true;
				let expr = self.parse_expr()?;
				let element_span = default_tok.span.merge(expr.span());
				span = span.merge(element_span);
				constraints.push(DomainConstraint {
					name: None,
					kind: DomainConstraintKind::Default(expr),
					span: element_span,
				});
			} else if constraint_name.is_some() {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "NOT NULL, NULL or CHECK after CONSTRAINT name",
						found: self.peek().kind.to_string(),
					},
				));
			} else {
				break;
			}
		}
		Ok(CreateDomainStmt {
			name,
			data_type,
			constraints,
			span,
		})
	}

	/// Parse `ALTER DOMAIN name` and the one action that follows it: `SET DEFAULT`, `DROP
	/// DEFAULT`, `SET NOT NULL`, `DROP NOT NULL`, `ADD [CONSTRAINT name] CHECK (expr)`, `DROP
	/// CONSTRAINT [IF EXISTS] name`, or `VALIDATE CONSTRAINT name`.
	///
	/// gram.y: AlterDomainStmt, alter_column_default, DomainConstraint
	pub fn parse_alter_domain_stmt(&mut self) -> ParseResult<AlterDomainStmt> {
		let alter_tok = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?;
		self.bump()?;
		let name = self.parse_qualified_name()?;
		let (action, end) = if self.eat(&TokenKind::Keyword(Keyword::Set))? {
			if self.peek().kind == TokenKind::Keyword(Keyword::Default) {
				self.bump()?;
				let expr = self.parse_expr()?;
				let end = expr.span();
				(AlterDomainAction::SetDefault(expr), end)
			} else {
				self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
				let null = self.expect(&TokenKind::Keyword(Keyword::Null), "'NULL'")?;
				(AlterDomainAction::SetNotNull, null.span)
			}
		} else if self.eat(&TokenKind::Keyword(Keyword::Drop))? {
			if self.peek().kind == TokenKind::Keyword(Keyword::Default) {
				let tok = self.bump()?;
				(AlterDomainAction::DropDefault, tok.span)
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Not) {
				self.bump()?;
				let null = self.expect(&TokenKind::Keyword(Keyword::Null), "'NULL'")?;
				(AlterDomainAction::DropNotNull, null.span)
			} else {
				self.expect(&TokenKind::Keyword(Keyword::Constraint), "'CONSTRAINT'")?;
				let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
					self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
					true
				} else {
					false
				};
				let (constraint, mut end) = self.parse_ident()?;
				if matches!(
					self.peek().kind,
					TokenKind::Keyword(Keyword::Cascade | Keyword::Restrict)
				) {
					end = self.bump()?.span;
				}
				(
					AlterDomainAction::DropConstraint {
						name: constraint,
						if_exists,
					},
					end,
				)
			}
		} else if self.eat(&TokenKind::Keyword(Keyword::Add))? {
			let constraint_name = if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
				Some(self.parse_ident()?.0)
			} else {
				None
			};
			self.expect(&TokenKind::Keyword(Keyword::Check), "'CHECK'")?;
			let (check, close) = self.parse_check_expr()?;
			(
				AlterDomainAction::AddConstraint {
					name: constraint_name,
					check,
				},
				close,
			)
		} else if self.eat(&TokenKind::Keyword(Keyword::Validate))? {
			self.expect(&TokenKind::Keyword(Keyword::Constraint), "'CONSTRAINT'")?;
			let (constraint, end) = self.parse_ident()?;
			(
				AlterDomainAction::ValidateConstraint {
					name: constraint,
				},
				end,
			)
		} else {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "SET, DROP, ADD or VALIDATE",
					found: self.peek().kind.to_string(),
				},
			));
		};
		Ok(AlterDomainStmt {
			name,
			action,
			span: alter_tok.span.merge(end),
		})
	}

	/// Parse `ALTER TYPE name ADD VALUE ...` or `ALTER TYPE name RENAME VALUE ...`.
	///
	/// gram.y: AlterEnumStmt
	pub fn parse_alter_type_stmt(&mut self) -> ParseResult<Statement> {
		let alter_tok = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?;
		self.expect(&TokenKind::Keyword(Keyword::Type), "'TYPE'")?;
		let name = self.parse_qualified_name()?;
		let unsupported = if self.peek().kind == TokenKind::Keyword(Keyword::Owner) {
			Some("ALTER TYPE ... OWNER TO")
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Set) {
			Some("ALTER TYPE ... SET SCHEMA")
		} else {
			None
		};
		if let Some(feature) = unsupported {
			return self.skip_unsupported_statement(alter_tok.span, feature);
		}
		let (action, end) = if self.eat(&TokenKind::Keyword(Keyword::Add))? {
			self.expect(&TokenKind::Keyword(Keyword::Value), "'VALUE'")?;
			let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
				self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
				self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
				true
			} else {
				false
			};
			let (value, mut end) = self.parse_string_constant()?;
			let placement = if self.eat(&TokenKind::Keyword(Keyword::Before))? {
				let (anchor, anchor_span) = self.parse_string_constant()?;
				end = anchor_span;
				Some(EnumValuePlacement::Before(anchor))
			} else if self.eat(&TokenKind::Keyword(Keyword::After))? {
				let (anchor, anchor_span) = self.parse_string_constant()?;
				end = anchor_span;
				Some(EnumValuePlacement::After(anchor))
			} else {
				None
			};
			(
				AlterTypeAction::AddValue {
					if_not_exists,
					value,
					placement,
				},
				end,
			)
		} else if self.eat(&TokenKind::Keyword(Keyword::Rename))? {
			if self.eat(&TokenKind::Keyword(Keyword::To))? {
				let (new_name, end) = self.parse_ident()?;
				(
					AlterTypeAction::RenameTo {
						new_name,
					},
					end,
				)
			} else {
				self.expect(&TokenKind::Keyword(Keyword::Value), "'VALUE'")?;
				let (from, _) = self.parse_string_constant()?;
				self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
				let (to, end) = self.parse_string_constant()?;
				(
					AlterTypeAction::RenameValue {
						from,
						to,
					},
					end,
				)
			}
		} else {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "ADD VALUE or RENAME VALUE",
					found: self.peek().kind.to_string(),
				},
			));
		};
		Ok(Statement::AlterType(Box::new(AlterTypeStmt {
			name,
			action,
			span: alter_tok.span.merge(end),
		})))
	}

	/// Parse an `ALTER TABLE` statement.
	///
	/// gram.y: AlterTableStmt
	pub fn parse_alter_table_stmt(&mut self) -> ParseResult<AlterTableStmt> {
		let alter_tok = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?;
		self.expect(&TokenKind::Keyword(Keyword::Table), "'TABLE'")?;

		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		let name = self.parse_qualified_name()?;
		let mut actions = Vec::new();

		loop {
			if self.at_add_exclusion_constraint() {
				self.bump()?; // consume ADD
				let tc = self.parse_exclusion_constraint()?;
				actions.push(AlterTableAction::AddConstraint(tc));
			} else if self.eat(&TokenKind::Keyword(Keyword::Add))? {
				if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
					let (constraint_name, _) = self.parse_ident()?;
					let tc = self.parse_table_constraint_tail(Some(constraint_name))?;
					actions.push(AlterTableAction::AddConstraint(tc));
				} else if self.peek().kind == TokenKind::Keyword(Keyword::Primary)
					|| self.peek().kind == TokenKind::Keyword(Keyword::Unique)
					|| self.peek().kind == TokenKind::Keyword(Keyword::Foreign)
					|| self.peek().kind == TokenKind::Keyword(Keyword::Check)
				{
					let tc = self.parse_table_constraint_tail(None)?;
					actions.push(AlterTableAction::AddConstraint(tc));
				} else {
					// ADD [COLUMN] [IF NOT EXISTS] col_def
					self.eat(&TokenKind::Keyword(Keyword::Column))?;
					let if_not_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
						self.expect(&TokenKind::Keyword(Keyword::Not), "'NOT'")?;
						self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
						true
					} else {
						false
					};
					let column = self.parse_column_def()?;
					actions.push(AlterTableAction::AddColumn {
						if_not_exists,
						column,
					});
				}
			} else if self.eat(&TokenKind::Keyword(Keyword::Drop))? {
				if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
					let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
						self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
						true
					} else {
						false
					};
					let (cname, _) = self.parse_ident()?;
					let cascade = if self.eat(&TokenKind::Keyword(Keyword::Cascade))? {
						true
					} else {
						self.eat(&TokenKind::Keyword(Keyword::Restrict))?;
						false
					};
					actions.push(AlterTableAction::DropConstraint {
						if_exists,
						name: cname,
						cascade,
					});
				} else {
					self.eat(&TokenKind::Keyword(Keyword::Column))?;
					let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
						self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
						true
					} else {
						false
					};
					let (cname, _) = self.parse_ident()?;
					let cascade = if self.eat(&TokenKind::Keyword(Keyword::Cascade))? {
						true
					} else {
						self.eat(&TokenKind::Keyword(Keyword::Restrict))?;
						false
					};
					actions.push(AlterTableAction::DropColumn {
						if_exists,
						name: cname,
						cascade,
					});
				}
			} else if self.eat(&TokenKind::Keyword(Keyword::Alter))? {
				self.eat(&TokenKind::Keyword(Keyword::Column))?;
				let (col_name, _) = self.parse_ident()?;

				if self.eat(&TokenKind::Keyword(Keyword::Type))? {
					let data_type = self.parse_type_name()?;
					let collation = if self.eat(&TokenKind::Keyword(Keyword::Collate))? {
						Some(self.parse_qualified_name_with_labels()?)
					} else {
						None
					};
					let using = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
						Some(self.parse_expr()?)
					} else {
						None
					};
					actions.push(AlterTableAction::AlterColumnType {
						name: col_name,
						data_type,
						collation,
						using,
					});
				} else if self.eat(&TokenKind::Keyword(Keyword::Set))? {
					if self.eat(&TokenKind::Keyword(Keyword::Data))? {
						self.expect(&TokenKind::Keyword(Keyword::Type), "'TYPE'")?;
						let data_type = self.parse_type_name()?;
						let collation = if self.eat(&TokenKind::Keyword(Keyword::Collate))? {
							Some(self.parse_qualified_name_with_labels()?)
						} else {
							None
						};
						let using = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
							Some(self.parse_expr()?)
						} else {
							None
						};
						actions.push(AlterTableAction::AlterColumnType {
							name: col_name,
							data_type,
							collation,
							using,
						});
					} else if self.eat(&TokenKind::Keyword(Keyword::Default))? {
						let default = self.parse_expr()?;
						actions.push(AlterTableAction::SetDefault {
							column: col_name,
							default,
						});
					} else if self.eat(&TokenKind::Keyword(Keyword::Not))? {
						self.expect(&TokenKind::Keyword(Keyword::Null), "'NULL'")?;
						actions.push(AlterTableAction::SetNotNull {
							column: col_name,
						});
					} else if self.eat(&TokenKind::Keyword(Keyword::Generated))? {
						let generation = if self.eat(&TokenKind::Keyword(Keyword::Always))? {
							IdentityGeneration::Always
						} else {
							self.expect(
								&TokenKind::Keyword(Keyword::By),
								"'ALWAYS' or 'BY DEFAULT'",
							)?;
							self.expect(&TokenKind::Keyword(Keyword::Default), "'DEFAULT'")?;
							IdentityGeneration::ByDefault
						};
						let mut options = IdentityOptions::default();
						let mut supported = true;
						while self.peek().kind != TokenKind::Comma
							&& self.peek().kind != TokenKind::Semi
							&& !self.peek().is_eof()
						{
							if !self.parse_alter_identity_option(&mut options)? {
								supported = false;
								break;
							}
						}
						if !supported {
							self.skip_clause()?;
							actions.push(AlterTableAction::Unsupported {
								feature: "ALTER COLUMN ... SET GENERATED",
							});
						} else {
							actions.push(AlterTableAction::SetGeneratedIdentity {
								column: col_name,
								generation: Some(generation),
								options,
							});
						}
					} else {
						let mut options = IdentityOptions::default();
						if self.parse_identity_seq_option(&mut options)? {
							let mut supported = true;
							while self.peek().kind != TokenKind::Comma
								&& self.peek().kind != TokenKind::Semi
								&& !self.peek().is_eof()
							{
								if !self.parse_alter_identity_option(&mut options)? {
									supported = false;
									break;
								}
							}
							if !supported {
								self.skip_clause()?;
								actions.push(AlterTableAction::Unsupported {
									feature: "ALTER COLUMN ... SET GENERATED",
								});
							} else {
								actions.push(AlterTableAction::SetGeneratedIdentity {
									column: col_name,
									generation: None,
									options,
								});
							}
						} else {
							return Err(ParseError::new(
								self.peek().span,
								ErrorKind::UnexpectedToken {
									expected: "DATA TYPE, DEFAULT, NOT NULL or GENERATED",
									found: self.peek().kind.to_string(),
								},
							));
						}
					}
				} else if self.peek().kind == TokenKind::Keyword(Keyword::Restart) {
					let mut options = IdentityOptions::default();
					let mut supported = self.parse_alter_identity_option(&mut options)?;
					while supported
						&& self.peek().kind != TokenKind::Comma
						&& self.peek().kind != TokenKind::Semi
						&& !self.peek().is_eof()
					{
						if !self.parse_alter_identity_option(&mut options)? {
							supported = false;
							break;
						}
					}
					if !supported {
						self.skip_clause()?;
						actions.push(AlterTableAction::Unsupported {
							feature: "ALTER COLUMN ... RESTART",
						});
					} else {
						actions.push(AlterTableAction::SetGeneratedIdentity {
							column: col_name,
							generation: None,
							options,
						});
					}
				} else if self.eat(&TokenKind::Keyword(Keyword::Add))? {
					if self.peek().kind != TokenKind::Keyword(Keyword::Generated) {
						return Err(ParseError::new(
							self.peek().span,
							ErrorKind::UnexpectedToken {
								expected: "GENERATED",
								found: self.peek().kind.to_string(),
							},
						));
					}
					self.bump()?; // GENERATED
					let generation = if self.eat(&TokenKind::Keyword(Keyword::Always))? {
						IdentityGeneration::Always
					} else {
						self.expect(&TokenKind::Keyword(Keyword::By), "'ALWAYS' or 'BY DEFAULT'")?;
						self.expect(&TokenKind::Keyword(Keyword::Default), "'DEFAULT'")?;
						IdentityGeneration::ByDefault
					};
					self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;
					self.expect(&TokenKind::Keyword(Keyword::Identity), "'IDENTITY'")?;
					match self.parse_opt_identity_options()? {
						Some(options) => actions.push(AlterTableAction::AddGeneratedIdentity {
							column: col_name,
							generation,
							options,
						}),
						None => actions.push(AlterTableAction::Unsupported {
							feature: "ALTER COLUMN ... ADD GENERATED",
						}),
					}
				} else if self.eat(&TokenKind::Keyword(Keyword::Drop))? {
					if self.eat(&TokenKind::Keyword(Keyword::Default))? {
						actions.push(AlterTableAction::DropDefault {
							column: col_name,
						});
					} else if self.eat(&TokenKind::Keyword(Keyword::Not))? {
						self.expect(&TokenKind::Keyword(Keyword::Null), "'NULL'")?;
						actions.push(AlterTableAction::DropNotNull {
							column: col_name,
						});
					} else if self.eat(&TokenKind::Keyword(Keyword::Identity))? {
						let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
							self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
							true
						} else {
							false
						};
						actions.push(AlterTableAction::DropIdentity {
							column: col_name,
							if_exists,
						});
					} else if matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("expression"))
					{
						self.skip_clause()?;
						actions.push(AlterTableAction::Unsupported {
							feature: "ALTER COLUMN ... DROP EXPRESSION",
						});
					} else {
						return Err(ParseError::new(
							self.peek().span,
							ErrorKind::UnexpectedToken {
								expected: "DEFAULT, NOT NULL, IDENTITY or EXPRESSION",
								found: self.peek().kind.to_string(),
							},
						));
					}
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "TYPE, SET, or DROP",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else if self.eat(&TokenKind::Keyword(Keyword::Rename))? {
				if self.eat(&TokenKind::Keyword(Keyword::Column))? {
					let (old_name, _) = self.parse_ident()?;
					self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
					let (new_name, _) = self.parse_ident()?;
					actions.push(AlterTableAction::RenameColumn {
						old_name,
						new_name,
					});
				} else if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
					let (old_name, _) = self.parse_ident()?;
					self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
					let (new_name, _) = self.parse_ident()?;
					actions.push(AlterTableAction::RenameConstraint {
						old_name,
						new_name,
					});
				} else if self.eat(&TokenKind::Keyword(Keyword::To))? {
					let (new_name, _) = self.parse_ident()?;
					actions.push(AlterTableAction::RenameTable {
						new_name,
					});
				} else {
					let (old_name, _) = self.parse_ident()?;
					self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
					let (new_name, _) = self.parse_ident()?;
					actions.push(AlterTableAction::RenameColumn {
						old_name,
						new_name,
					});
				}
			} else if let Some(action) = self.parse_row_level_security_action()? {
				actions.push(action);
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "ADD, DROP, ALTER, RENAME, ENABLE, DISABLE, FORCE or NO FORCE",
						found: self.peek().kind.to_string(),
					},
				));
			}

			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}

		let span = alter_tok.span.merge(self.peek().span);
		Ok(AlterTableStmt {
			if_exists,
			name,
			actions,
			span,
		})
	}

	/// Parse `ENABLE ROW LEVEL SECURITY`, `DISABLE ROW LEVEL SECURITY`, `FORCE ROW LEVEL SECURITY`
	/// or `NO FORCE ROW LEVEL SECURITY`, an action of `ALTER TABLE`.
	/// Returns `None` without reading anything when the next token begins none of them.
	///
	/// gram.y: alter_table_cmd (ENABLE_P ROW LEVEL SECURITY, DISABLE_P ROW LEVEL SECURITY, FORCE
	/// ROW LEVEL SECURITY, NO FORCE ROW LEVEL SECURITY)
	fn parse_row_level_security_action(&mut self) -> ParseResult<Option<AlterTableAction>> {
		let action = if self.eat(&TokenKind::Keyword(Keyword::Enable))? {
			AlterTableAction::EnableRowLevelSecurity
		} else if self.eat(&TokenKind::Keyword(Keyword::Disable))? {
			AlterTableAction::DisableRowLevelSecurity
		} else if self.eat(&TokenKind::Keyword(Keyword::Force))? {
			AlterTableAction::ForceRowLevelSecurity
		} else if self.peek().kind == TokenKind::Keyword(Keyword::No)
			&& self.peek2()?.kind == TokenKind::Keyword(Keyword::Force)
		{
			self.bump()?;
			self.bump()?;
			AlterTableAction::NoForceRowLevelSecurity
		} else {
			return Ok(None);
		};
		self.expect(&TokenKind::Keyword(Keyword::Row), "'ROW'")?;
		self.expect(&TokenKind::Keyword(Keyword::Level), "'LEVEL'")?;
		self.expect(&TokenKind::Keyword(Keyword::Security), "'SECURITY'")?;
		Ok(Some(action))
	}

	/// Parse a single column definition: `col_name data_type [col_constraints...]`
	pub fn parse_column_def(&mut self) -> ParseResult<ColumnDef> {
		let (col_name, col_start_span) = self.parse_ident()?;
		let data_type = self.parse_type_name()?;
		let mut col_constraints = Vec::new();
		let mut col_end_span = data_type.span;

		while self.peek().kind != TokenKind::Comma
			&& self.peek().kind != TokenKind::RParen
			&& !self.peek().is_eof()
			&& self.peek().kind != TokenKind::Semi
		{
			if self.eat(&TokenKind::Keyword(Keyword::Primary))? {
				self.expect(&TokenKind::Keyword(Keyword::Key), "'KEY'")?;
				let timing = self.parse_constraint_timing()?;
				col_constraints.push(ColumnConstraint::PrimaryKey {
					name: None,
					timing,
				});
			} else if self.eat(&TokenKind::Keyword(Keyword::Not))? {
				self.expect(&TokenKind::Keyword(Keyword::Null), "'NULL'")?;
				col_constraints.push(ColumnConstraint::NotNull);
			} else if self.eat(&TokenKind::Keyword(Keyword::Null))? {
				col_constraints.push(ColumnConstraint::Null);
			} else if self.eat(&TokenKind::Keyword(Keyword::Unique))? {
				let timing = self.parse_constraint_timing()?;
				col_constraints.push(ColumnConstraint::Unique {
					name: None,
					timing,
				});
			} else if self.eat(&TokenKind::Keyword(Keyword::Default))? {
				let default_expr = self.parse_expr()?;
				col_end_span = default_expr.span();
				col_constraints.push(ColumnConstraint::Default(default_expr));
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Check)
				|| self.peek().kind == TokenKind::Keyword(Keyword::Constraint)
			{
				let name = if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
					Some(self.parse_ident()?.0)
				} else {
					None
				};
				if self.eat(&TokenKind::Keyword(Keyword::Primary))? {
					self.expect(&TokenKind::Keyword(Keyword::Key), "'KEY'")?;
					let timing = self.parse_constraint_timing()?;
					col_constraints.push(ColumnConstraint::PrimaryKey {
						name,
						timing,
					});
				} else if self.eat(&TokenKind::Keyword(Keyword::Unique))? {
					let timing = self.parse_constraint_timing()?;
					col_constraints.push(ColumnConstraint::Unique {
						name,
						timing,
					});
				} else {
					self.expect(&TokenKind::Keyword(Keyword::Check), "'CHECK'")?;
					let (expr, close) = self.parse_check_expr()?;
					col_end_span = close;
					self.refuse_deferrable_check()?;
					col_constraints.push(ColumnConstraint::Check {
						name,
						expr,
					});
				}
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Generated) {
				let (constraint, end) = self.parse_generated_clause()?;
				col_end_span = end;
				col_constraints.push(constraint);
			} else if self.eat(&TokenKind::Keyword(Keyword::Collate))? {
				let collation = self.parse_qualified_name_with_labels()?;
				col_end_span = collation.span;
				col_constraints.push(ColumnConstraint::Collate(collation));
			} else if self.eat(&TokenKind::Keyword(Keyword::References))? {
				let ref_table = self.parse_qualified_name()?;
				let column = if self.eat(&TokenKind::LParen)? {
					let (ref_col, _) = self.parse_ident()?;
					self.expect(&TokenKind::RParen, "')'")?;
					Some(ref_col)
				} else {
					None
				};
				col_end_span = ref_table.span;
				let (on_delete, on_update) = self.parse_referential_actions()?;
				let timing = self.parse_constraint_timing()?;
				col_constraints.push(ColumnConstraint::References {
					table: ref_table,
					column,
					on_delete,
					on_update,
					timing,
				});
			} else {
				break;
			}
		}

		Ok(ColumnDef {
			name: col_name,
			data_type,
			constraints: col_constraints,
			span: col_start_span.merge(col_end_span),
		})
	}

	/// Parse `LIKE source_table [{INCLUDING | EXCLUDING} option]*`.
	fn parse_table_like(&mut self) -> ParseResult<TableLike> {
		self.expect(&TokenKind::Keyword(Keyword::Like), "'LIKE'")?;
		let source = self.parse_qualified_name()?;
		let mut like = TableLike {
			source,
			including_defaults: false,
			including_constraints: false,
			including_indexes: false,
			including_comments: false,
			including_generated: false,
			including_identity: false,
		};
		loop {
			let include = if self.eat(&TokenKind::Keyword(Keyword::Including))? {
				true
			} else if self.eat(&TokenKind::Keyword(Keyword::Excluding))? {
				false
			} else {
				break;
			};
			let opt_tok = self.bump()?;
			let opt_name = if let TokenKind::Keyword(kw) = &opt_tok.kind {
				kw.as_str().to_ascii_lowercase()
			} else if let TokenKind::Ident(word) = &opt_tok.kind {
				word.to_ascii_lowercase()
			} else {
				return Err(ParseError::new(
					opt_tok.span,
					ErrorKind::UnexpectedToken {
						expected: "LIKE option (ALL, DEFAULTS, CONSTRAINTS, INDEXES, COMMENTS, GENERATED, IDENTITY)",
						found: opt_tok.kind.to_string(),
					},
				));
			};
			match opt_name.as_str() {
				"all" => {
					like.including_defaults = include;
					like.including_constraints = include;
					like.including_indexes = include;
					like.including_comments = include;
					like.including_generated = include;
					like.including_identity = include;
				}
				"defaults" => like.including_defaults = include,
				"constraints" => like.including_constraints = include,
				"indexes" => like.including_indexes = include,
				"comments" => like.including_comments = include,
				"generated" => like.including_generated = include,
				"identity" => like.including_identity = include,
				"storage" | "compression" | "statistics" => {}
				_ => {
					return Err(ParseError::new(
						opt_tok.span,
						ErrorKind::UnexpectedToken {
							expected: "LIKE option",
							found: opt_name,
						},
					));
				}
			}
		}
		Ok(like)
	}

	/// Parse optional parenthesised sequence options for an identity column. Returns
	/// Parse a signed integer literal for a sequence option (`i64`, including `i64::MIN`).
	fn parse_identity_signed_int(&mut self) -> ParseResult<Option<i64>> {
		let neg = self.eat(&TokenKind::Operator("-"))?;
		if !neg {
			let _ = self.eat(&TokenKind::Operator("+"))?;
		}
		let tok = self.bump()?;
		Ok(if let TokenKind::Integer(v) = tok.kind {
			Some(if neg {
				v.wrapping_neg()
			} else {
				v
			})
		} else {
			None
		})
	}

	/// Parse one sequence option (after an already-consumed `SET` in `ALTER COLUMN`, or directly
	/// inside `GENERATED ... AS IDENTITY (...)`), storing it into `options`. Returns `Ok(true)` if
	/// an option was parsed, `Ok(false)` if the next token is not a sequence option or failed.
	fn parse_identity_seq_option(&mut self, options: &mut IdentityOptions) -> ParseResult<bool> {
		if self.eat(&TokenKind::Keyword(Keyword::Start))? {
			let _ = self.eat(&TokenKind::Keyword(Keyword::With))?;
			let Some(val) = self.parse_identity_signed_int()? else {
				return Ok(false);
			};
			options.start = Some(val);
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::Increment))? {
			let _ = self.eat(&TokenKind::Keyword(Keyword::By))?;
			let Some(val) = self.parse_identity_signed_int()? else {
				return Ok(false);
			};
			options.increment = Some(val);
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::Minvalue))? {
			let Some(val) = self.parse_identity_signed_int()? else {
				return Ok(false);
			};
			options.min_value = Some(Some(val));
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::Maxvalue))? {
			let Some(val) = self.parse_identity_signed_int()? else {
				return Ok(false);
			};
			options.max_value = Some(Some(val));
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::Cache))? {
			let Some(val) = self.parse_identity_signed_int()? else {
				return Ok(false);
			};
			options.cache = Some(val);
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::No))? {
			if self.eat(&TokenKind::Keyword(Keyword::Minvalue))? {
				options.min_value = Some(None);
				Ok(true)
			} else if self.eat(&TokenKind::Keyword(Keyword::Maxvalue))? {
				options.max_value = Some(None);
				Ok(true)
			} else if self.eat(&TokenKind::Keyword(Keyword::Cycle))? {
				options.cycle = Some(false);
				Ok(true)
			} else {
				Ok(false)
			}
		} else if self.eat(&TokenKind::Keyword(Keyword::Cycle))? {
			options.cycle = Some(true);
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::Restart))? {
			if self.eat(&TokenKind::Keyword(Keyword::With))?
				|| matches!(
					self.peek().kind,
					TokenKind::Integer(_) | TokenKind::Operator("-" | "+")
				) {
				let Some(val) = self.parse_identity_signed_int()? else {
					return Ok(false);
				};
				options.restart = Some(Some(val));
			} else {
				options.restart = Some(None);
			}
			Ok(true)
		} else if self.eat(&TokenKind::Keyword(Keyword::Sequence))?
			&& self.eat(&TokenKind::Keyword(Keyword::Name))?
		{
			if let Ok(qname) = self.parse_qualified_name() {
				options.sequence_name = Some(qname.parts);
				Ok(true)
			} else {
				Ok(false)
			}
		} else {
			Ok(false)
		}
	}

	/// Parse one trailing identity alteration clause in `ALTER COLUMN`: either `SET <seq_option>`
	/// or `RESTART [[WITH] n]`.
	fn parse_alter_identity_option(&mut self, options: &mut IdentityOptions) -> ParseResult<bool> {
		if self.eat(&TokenKind::Keyword(Keyword::Set))?
			|| self.peek().kind == TokenKind::Keyword(Keyword::Restart)
		{
			self.parse_identity_seq_option(options)
		} else {
			Ok(false)
		}
	}

	/// Parse optional `( sequence_options )` after `AS IDENTITY`.
	///
	/// Returns `Ok(Some(options))` when all options are valid PostgreSQL identity sequence options
	/// (or absent), or `Ok(None)` when an unrecognized option or syntax is present (after skipping
	/// the parenthesised block).
	fn parse_opt_identity_options(&mut self) -> ParseResult<Option<IdentityOptions>> {
		if self.peek().kind != TokenKind::LParen {
			return Ok(Some(IdentityOptions::default()));
		}
		let mut probe = self.clone();
		probe.bump()?; // '('
		let mut options = IdentityOptions::default();
		let mut supported = true;
		while probe.peek().kind != TokenKind::RParen && !probe.peek().is_eof() {
			if !probe.parse_identity_seq_option(&mut options)? {
				supported = false;
				break;
			}
		}
		if supported && probe.eat(&TokenKind::RParen)? {
			*self = probe;
			Ok(Some(options))
		} else {
			self.skip_parenthesized()?;
			Ok(None)
		}
	}

	/// Parse the `GENERATED` clause of a column: `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY
	/// [( sequence_options )]`, or `GENERATED ALWAYS AS ( expression ) [STORED | VIRTUAL]`.
	/// Returns the constraint and the span of the last token read.
	///
	/// gram.y: ColConstraintElem (GENERATED generated_when AS IDENTITY_P
	/// OptParenthesizedSeqOptList, GENERATED generated_when AS '(' a_expr ')'
	/// opt_virtual_or_stored)
	fn parse_generated_clause(&mut self) -> ParseResult<(ColumnConstraint, Span)> {
		self.expect(&TokenKind::Keyword(Keyword::Generated), "'GENERATED'")?;
		let generation = if self.eat(&TokenKind::Keyword(Keyword::Always))? {
			IdentityGeneration::Always
		} else {
			self.expect(&TokenKind::Keyword(Keyword::By), "'ALWAYS' or 'BY DEFAULT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Default), "'DEFAULT'")?;
			IdentityGeneration::ByDefault
		};
		let as_tok = self.expect(&TokenKind::Keyword(Keyword::As), "'AS'")?;
		if self.eat(&TokenKind::Keyword(Keyword::Identity))? {
			let mut end = as_tok.span;
			let constraint = if self.peek().kind == TokenKind::LParen {
				match self.parse_opt_identity_options()? {
					Some(options) => {
						end = self.peek().span;
						ColumnConstraint::Identity {
							generation,
							options,
						}
					}
					None => {
						end = self.peek().span;
						ColumnConstraint::Unsupported {
							feature: "GENERATED ... AS IDENTITY",
						}
					}
				}
			} else {
				ColumnConstraint::Identity {
					generation,
					options: IdentityOptions::default(),
				}
			};
			return Ok((constraint, end));
		}
		if generation != IdentityGeneration::Always {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "'IDENTITY'",
					found: self.peek().kind.to_string(),
				},
			));
		}
		self.expect(&TokenKind::LParen, "'(' or 'IDENTITY'")?;
		let expr = self.parse_expr()?;
		let mut end = self.expect(&TokenKind::RParen, "')'")?.span;
		let storage = if self.eat(&TokenKind::Keyword(Keyword::Stored))? {
			end = self.peek().span;
			GeneratedStorage::Stored
		} else if matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("virtual"))
		{
			end = self.bump()?.span;
			GeneratedStorage::Virtual
		} else {
			GeneratedStorage::Stored
		};
		Ok((
			ColumnConstraint::Generated {
				expr,
				storage,
			},
			end,
		))
	}

	/// Parse the `ON DELETE action` and `ON UPDATE action` clauses that may follow a foreign key,
	/// in either order, and return the `ON DELETE` and `ON UPDATE` actions (`NO ACTION` for one
	/// that is absent).
	fn parse_referential_actions(&mut self) -> ParseResult<(ReferentialAction, ReferentialAction)> {
		let mut on_delete = ReferentialAction::NoAction;
		let mut on_update = ReferentialAction::NoAction;
		while self.eat(&TokenKind::Keyword(Keyword::On))? {
			let is_delete = if self.eat(&TokenKind::Keyword(Keyword::Delete))? {
				true
			} else if self.eat(&TokenKind::Keyword(Keyword::Update))? {
				false
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "DELETE or UPDATE",
						found: self.peek().kind.to_string(),
					},
				));
			};
			let action = if self.eat(&TokenKind::Keyword(Keyword::No))? {
				self.expect(&TokenKind::Keyword(Keyword::Action), "'ACTION'")?;
				ReferentialAction::NoAction
			} else if self.eat(&TokenKind::Keyword(Keyword::Restrict))? {
				ReferentialAction::Restrict
			} else if self.eat(&TokenKind::Keyword(Keyword::Cascade))? {
				ReferentialAction::Cascade
			} else if self.eat(&TokenKind::Keyword(Keyword::Set))? {
				if self.eat(&TokenKind::Keyword(Keyword::Null))? {
					ReferentialAction::SetNull
				} else {
					self.expect(&TokenKind::Keyword(Keyword::Default), "'NULL' or 'DEFAULT'")?;
					ReferentialAction::SetDefault
				}
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "NO ACTION, RESTRICT, CASCADE, SET NULL or SET DEFAULT",
						found: self.peek().kind.to_string(),
					},
				));
			};
			if is_delete {
				on_delete = action;
			} else {
				on_update = action;
			}
		}
		Ok((on_delete, on_update))
	}

	/// Parse the `ConstraintAttributeSpec` that may follow a key, a foreign key or an exclusion
	/// constraint: any run of `[NOT] DEFERRABLE` and `INITIALLY {IMMEDIATE | DEFERRED}`, in any
	/// order. A property may be stated twice but not contradicted, and `INITIALLY DEFERRED`
	/// cannot be `NOT DEFERRABLE`; `INITIALLY DEFERRED` alone makes the constraint deferrable.
	///
	/// On a column the attributes are constraints of their own that PostgreSQL attaches to the one
	/// before; a run of them is read here as one specification.
	///
	/// gram.y: ConstraintAttributeSpec, ConstraintAttributeElem, ColConstraint (ConstraintAttr)
	fn parse_constraint_timing(&mut self) -> ParseResult<ConstraintTiming> {
		let (mut deferrable, mut not_deferrable) = (false, false);
		let (mut immediate, mut deferred) = (false, false);
		loop {
			let at = self.peek().span;
			if self.eat(&TokenKind::Keyword(Keyword::Deferrable))? {
				deferrable = true;
			} else if self.peek().kind == TokenKind::Keyword(Keyword::Not)
				&& self.peek2()?.kind == TokenKind::Keyword(Keyword::Deferrable)
			{
				self.bump()?;
				self.bump()?;
				not_deferrable = true;
			} else if self.eat(&TokenKind::Keyword(Keyword::Initially))? {
				if self.eat(&TokenKind::Keyword(Keyword::Immediate))? {
					immediate = true;
				} else if self.eat(&TokenKind::Keyword(Keyword::Deferred))? {
					deferred = true;
				} else {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "IMMEDIATE or DEFERRED",
							found: self.peek().kind.to_string(),
						},
					));
				}
			} else {
				break;
			}
			if not_deferrable && deferred {
				return Err(ParseError::new(
					at,
					ErrorKind::InvalidStatement(
						"constraint declared INITIALLY DEFERRED must be DEFERRABLE",
					),
				));
			}
			if (deferrable && not_deferrable) || (immediate && deferred) {
				return Err(ParseError::new(
					at,
					ErrorKind::InvalidStatement("conflicting constraint properties"),
				));
			}
		}
		Ok(ConstraintTiming {
			deferrable: deferrable || deferred,
			initially_deferred: deferred,
		})
	}

	/// Refuse the `DEFERRABLE` or `INITIALLY DEFERRED` that follows a `CHECK`, which PostgreSQL
	/// refuses: a check is made on every row write and cannot be postponed. `NOT DEFERRABLE` and
	/// `INITIALLY IMMEDIATE` state what a check is and are read.
	///
	/// gram.y: ConstraintElem (CHECK ... ConstraintAttributeSpec)
	fn refuse_deferrable_check(&mut self) -> ParseResult<()> {
		let at = self.peek().span;
		if self.parse_constraint_timing()?.deferrable {
			return Err(ParseError::new(
				at,
				ErrorKind::InvalidStatement("CHECK constraints cannot be marked DEFERRABLE"),
			));
		}
		Ok(())
	}

	/// Parse a table constraint without the optional `CONSTRAINT name` prefix, which the caller
	/// has read as `name`. Only a `CHECK` and a foreign key keep the name: a primary key or a
	/// unique constraint is named by what it covers.
	///
	/// gram.y: TableConstraint, ConstraintElem
	pub fn parse_table_constraint_tail(
		&mut self,
		name: Option<String>,
	) -> ParseResult<TableConstraint> {
		if self.eat(&TokenKind::Keyword(Keyword::Check))? {
			let (expr, _) = self.parse_check_expr()?;
			self.refuse_deferrable_check()?;
			Ok(TableConstraint::Check {
				name,
				expr,
			})
		} else if self.eat(&TokenKind::Keyword(Keyword::Primary))? {
			self.expect(&TokenKind::Keyword(Keyword::Key), "'KEY'")?;
			let columns = self.parse_column_name_list()?;
			let timing = self.parse_constraint_timing()?;
			Ok(TableConstraint::PrimaryKey {
				name,
				columns,
				timing,
			})
		} else if self.eat(&TokenKind::Keyword(Keyword::Unique))? {
			let columns = self.parse_column_name_list()?;
			let timing = self.parse_constraint_timing()?;
			Ok(TableConstraint::Unique {
				name,
				columns,
				timing,
			})
		} else if self.eat(&TokenKind::Keyword(Keyword::Foreign))? {
			self.expect(&TokenKind::Keyword(Keyword::Key), "'KEY'")?;
			let columns_list = self.parse_column_name_list()?;
			self.expect(&TokenKind::Keyword(Keyword::References), "'REFERENCES'")?;
			let ref_table = self.parse_qualified_name()?;
			let ref_columns = if self.peek().kind == TokenKind::LParen {
				self.parse_column_name_list()?
			} else {
				Vec::new()
			};
			let (on_delete, on_update) = self.parse_referential_actions()?;
			let timing = self.parse_constraint_timing()?;
			Ok(TableConstraint::ForeignKey {
				name,
				columns: columns_list,
				ref_table,
				ref_columns,
				on_delete,
				on_update,
				timing,
			})
		} else {
			Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "CHECK, PRIMARY KEY, UNIQUE, or FOREIGN KEY",
					found: self.peek().kind.to_string(),
				},
			))
		}
	}

	/// Whether the tokens ahead are `[CONSTRAINT name] EXCLUDE`, read on a copy of the parser.
	fn at_exclusion_constraint(&self) -> bool {
		let kind = &self.peek().kind;
		if *kind == TokenKind::Keyword(Keyword::Exclude) {
			return true;
		}
		if *kind != TokenKind::Keyword(Keyword::Constraint) {
			return false;
		}
		let mut probe = self.clone();
		probe.bump().is_ok()
			&& probe.parse_ident().is_ok()
			&& probe.peek().kind == TokenKind::Keyword(Keyword::Exclude)
	}

	/// Whether the tokens ahead are `ADD [CONSTRAINT name] EXCLUDE`, read on a copy of the parser.
	fn at_add_exclusion_constraint(&self) -> bool {
		if self.peek().kind != TokenKind::Keyword(Keyword::Add) {
			return false;
		}
		let mut probe = self.clone();
		probe.bump().is_ok() && probe.at_exclusion_constraint()
	}

	/// Parse an exclusion constraint, `[CONSTRAINT name] EXCLUDE [USING method] (column WITH
	/// operator, ...)`. An element is a column and its operator; an expression, an operator
	/// class, an ordering, and the clauses after the element list are not read.
	///
	/// gram.y: TableConstraint, ConstraintElem (EXCLUDE access_method_clause),
	/// ExclusionConstraintList, ExclusionConstraintElem
	fn parse_exclusion_constraint(&mut self) -> ParseResult<TableConstraint> {
		let name = if self.eat(&TokenKind::Keyword(Keyword::Constraint))? {
			Some(self.parse_ident()?.0)
		} else {
			None
		};
		self.expect(&TokenKind::Keyword(Keyword::Exclude), "'EXCLUDE'")?;
		let method = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
			let (method, _) = self.parse_ident()?;
			Some(method)
		} else {
			None
		};
		self.expect(&TokenKind::LParen, "'('")?;
		let mut elements = Vec::new();
		loop {
			let (column, _) = self.parse_ident()?;
			self.expect(&TokenKind::Keyword(Keyword::With), "'WITH'")?;
			let TokenKind::Operator(operator) = &self.peek().kind else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "an operator",
						found: self.peek().kind.to_string(),
					},
				));
			};
			let operator = (*operator).to_owned();
			self.bump()?;
			elements.push(crate::ast::stmt::ExclusionElement {
				column,
				operator,
			});
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')'")?;
		let timing = self.parse_constraint_timing()?;
		Ok(TableConstraint::Exclude {
			name,
			method,
			elements,
			timing,
		})
	}

	/// Parse a PostgreSQL `DROP` statement (`DROP TABLE ...`, `DROP INDEX ...`).
	///
	/// gram.y: DropStmt
	pub fn parse_drop_stmt(&mut self) -> ParseResult<Statement> {
		let drop_tok = self.expect(&TokenKind::Keyword(Keyword::Drop), "'DROP'")?;

		if self.eat(&TokenKind::Keyword(Keyword::Property))? {
			let s = self.parse_drop_property_graph_stmt_tail(drop_tok.span)?;
			return Ok(Statement::DropPropertyGraph(Box::new(s)));
		}

		if self.peek().kind == TokenKind::Keyword(Keyword::Database) {
			let s = self.parse_drop_database_stmt_tail(drop_tok.span)?;
			return Ok(Statement::DropDatabase(s));
		}

		let index_concurrently = self.peek().kind == TokenKind::Keyword(Keyword::Index)
			&& self.peek2()?.kind == TokenKind::Keyword(Keyword::Concurrently);
		if index_concurrently {
			return self.skip_unsupported_statement(drop_tok.span, "DROP INDEX CONCURRENTLY");
		}
		if self.peek().kind == TokenKind::Keyword(Keyword::Policy) {
			return self.parse_drop_policy_stmt_tail(drop_tok.span);
		}
		if self.peek().kind == TokenKind::Keyword(Keyword::Role) {
			return self.parse_drop_role_stmt_tail(drop_tok.span);
		}
		const UNSUPPORTED: [(Keyword, &str); 3] = [
			(Keyword::Tablespace, "DROP TABLESPACE"),
			(Keyword::User, "DROP USER"),
			(Keyword::Group, "DROP GROUP"),
		];
		let kind = &self.peek().kind;
		if let Some((_, feature)) =
			UNSUPPORTED.iter().find(|(object, _)| *kind == TokenKind::Keyword(*object))
		{
			return self.skip_unsupported_statement(drop_tok.span, feature);
		}

		let object_type = if self.peek().kind == TokenKind::Keyword(Keyword::Table) {
			self.bump()?;
			DropObjectType::Table
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Index) {
			self.bump()?;
			DropObjectType::Index
		} else if self.peek().kind == TokenKind::Keyword(Keyword::View) {
			self.bump()?;
			DropObjectType::View
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Materialized) {
			self.bump()?;
			self.expect(&TokenKind::Keyword(Keyword::View), "'VIEW'")?;
			DropObjectType::MaterializedView
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Schema) {
			self.bump()?;
			DropObjectType::Schema
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Type) {
			self.bump()?;
			DropObjectType::Type
		} else if matches!(&self.peek().kind, TokenKind::Ident(word) if word.eq_ignore_ascii_case("domain"))
		{
			self.bump()?;
			DropObjectType::Domain
		} else if self.peek().kind == TokenKind::Keyword(Keyword::Sequence) {
			self.bump()?;
			DropObjectType::Sequence
		} else {
			return Err(ParseError::new(
				self.peek().span,
				ErrorKind::UnexpectedToken {
					expected: "TABLE, INDEX, VIEW, MATERIALIZED VIEW, SCHEMA, TYPE, DOMAIN, SEQUENCE, or PROPERTY GRAPH",
					found: self.peek().kind.to_string(),
				},
			));
		};

		// Optional IF EXISTS
		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};

		// Target names list
		let mut names = Vec::new();
		loop {
			names.push(self.parse_qualified_name()?);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}

		// Optional CASCADE or RESTRICT
		let cascade = if self.eat(&TokenKind::Keyword(Keyword::Cascade))? {
			true
		} else {
			self.eat(&TokenKind::Keyword(Keyword::Restrict))?;
			false
		};

		let end_span = self.peek().span;
		let span = drop_tok.span.merge(end_span);

		Ok(Statement::Drop(Box::new(DropStmt {
			object_type,
			if_exists,
			names,
			cascade,
			span,
		})))
	}

	/// Helper to parse a parenthesized column name list: `(col1, col2, ...)`.
	fn parse_column_name_list(&mut self) -> ParseResult<Vec<String>> {
		self.expect(&TokenKind::LParen, "'('")?;
		let mut cols = Vec::new();
		loop {
			let (col, _) = self.parse_ident()?;
			cols.push(col);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		self.expect(&TokenKind::RParen, "')'")?;
		Ok(cols)
	}

	/// Parse a role/grantee specification (`PUBLIC`, `CURRENT_USER`, `CURRENT_ROLE`,
	/// `SESSION_USER`, or role name).
	fn parse_role_spec(&mut self) -> ParseResult<String> {
		if self.eat(&TokenKind::Keyword(Keyword::CurrentUser))? {
			Ok("CURRENT_USER".to_owned())
		} else if self.eat(&TokenKind::Keyword(Keyword::CurrentRole))? {
			Ok("CURRENT_ROLE".to_owned())
		} else if self.eat(&TokenKind::Keyword(Keyword::SessionUser))? {
			Ok("SESSION_USER".to_owned())
		} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("public"))
		{
			self.bump()?;
			Ok("PUBLIC".to_owned())
		} else {
			let (name, _) = self.parse_ident()?;
			Ok(name)
		}
	}

	/// Parse a comma-separated list of table/column privileges for `GRANT` / `REVOKE`.
	fn parse_privilege_list(&mut self) -> ParseResult<Vec<TablePrivilege>> {
		let mut privs = Vec::new();
		loop {
			let kind = if self.eat(&TokenKind::Keyword(Keyword::All))? {
				self.eat(&TokenKind::Keyword(Keyword::Privileges))?;
				PrivilegeKind::All
			} else if self.eat(&TokenKind::Keyword(Keyword::Select))? {
				PrivilegeKind::Select
			} else if self.eat(&TokenKind::Keyword(Keyword::Insert))? {
				PrivilegeKind::Insert
			} else if self.eat(&TokenKind::Keyword(Keyword::Update))? {
				PrivilegeKind::Update
			} else if self.eat(&TokenKind::Keyword(Keyword::Delete))? {
				PrivilegeKind::Delete
			} else if self.eat(&TokenKind::Keyword(Keyword::Truncate))? {
				PrivilegeKind::Truncate
			} else if self.eat(&TokenKind::Keyword(Keyword::References))? {
				PrivilegeKind::References
			} else if self.eat(&TokenKind::Keyword(Keyword::Trigger))? {
				PrivilegeKind::Trigger
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, or ALL",
						found: self.peek().kind.to_string(),
					},
				));
			};
			let columns = if self.peek().kind == TokenKind::LParen {
				self.parse_column_name_list()?
			} else {
				Vec::new()
			};
			privs.push(TablePrivilege {
				kind,
				columns,
			});
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		Ok(privs)
	}

	/// Parse PostgreSQL `GRANT ... ON [TABLE] tbl [, ...] TO grantee [, ...] [WITH GRANT OPTION]`.
	pub fn parse_grant_stmt(&mut self) -> ParseResult<GrantStmt> {
		let start = self.expect(&TokenKind::Keyword(Keyword::Grant), "'GRANT'")?.span;
		let privileges = self.parse_privilege_list()?;
		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;
		self.eat(&TokenKind::Keyword(Keyword::Table))?;
		let mut tables = Vec::new();
		loop {
			tables.push(self.parse_qualified_name()?);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
		let mut grantees = Vec::new();
		loop {
			grantees.push(self.parse_role_spec()?);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		let with_grant_option = if self.eat(&TokenKind::Keyword(Keyword::With))? {
			self.expect(&TokenKind::Keyword(Keyword::Grant), "'GRANT'")?;
			self.expect(&TokenKind::Keyword(Keyword::Option), "'OPTION'")?;
			true
		} else {
			false
		};
		let span = start.merge(self.peek().span);
		Ok(GrantStmt {
			privileges,
			tables,
			grantees,
			with_grant_option,
			span,
		})
	}

	/// Parse PostgreSQL `REVOKE [GRANT OPTION FOR] ... ON [TABLE] tbl [, ...] FROM grantee [, ...]
	/// [CASCADE | RESTRICT]`.
	pub fn parse_revoke_stmt(&mut self) -> ParseResult<RevokeStmt> {
		let start = self.expect(&TokenKind::Keyword(Keyword::Revoke), "'REVOKE'")?.span;
		let grant_option_for = if self.eat(&TokenKind::Keyword(Keyword::Grant))? {
			self.expect(&TokenKind::Keyword(Keyword::Option), "'OPTION'")?;
			self.expect(&TokenKind::Keyword(Keyword::For), "'FOR'")?;
			true
		} else {
			false
		};
		let privileges = self.parse_privilege_list()?;
		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;
		self.eat(&TokenKind::Keyword(Keyword::Table))?;
		let mut tables = Vec::new();
		loop {
			tables.push(self.parse_qualified_name()?);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		self.expect(&TokenKind::Keyword(Keyword::From), "'FROM'")?;
		let mut grantees = Vec::new();
		loop {
			grantees.push(self.parse_role_spec()?);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		let cascade = if self.eat(&TokenKind::Keyword(Keyword::Cascade))? {
			true
		} else {
			self.eat(&TokenKind::Keyword(Keyword::Restrict))?;
			false
		};
		let span = start.merge(self.peek().span);
		Ok(RevokeStmt {
			grant_option_for,
			privileges,
			tables,
			grantees,
			cascade,
			span,
		})
	}

	/// Parse PostgreSQL `CREATE POLICY name ON tbl [AS {PERMISSIVE|RESTRICTIVE}] [FOR cmd]
	/// [TO roles] [USING (expr)] [WITH CHECK (expr)]` given already consumed `CREATE`.
	fn parse_create_policy_stmt_tail(&mut self, start: Span) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Policy), "'POLICY'")?;
		let (name, _) = self.parse_ident()?;
		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;
		let table = self.parse_qualified_name()?;

		let permissive = if self.eat(&TokenKind::Keyword(Keyword::As))? {
			if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("permissive"))
			{
				self.bump()?;
				true
			} else if matches!(&self.peek().kind, TokenKind::Ident(w) if w.eq_ignore_ascii_case("restrictive"))
			{
				self.bump()?;
				false
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "PERMISSIVE or RESTRICTIVE",
						found: self.peek().kind.to_string(),
					},
				));
			}
		} else {
			true
		};

		let command = if self.eat(&TokenKind::Keyword(Keyword::For))? {
			if self.eat(&TokenKind::Keyword(Keyword::All))? {
				PolicyCommand::All
			} else if self.eat(&TokenKind::Keyword(Keyword::Select))? {
				PolicyCommand::Select
			} else if self.eat(&TokenKind::Keyword(Keyword::Insert))? {
				PolicyCommand::Insert
			} else if self.eat(&TokenKind::Keyword(Keyword::Update))? {
				PolicyCommand::Update
			} else if self.eat(&TokenKind::Keyword(Keyword::Delete))? {
				PolicyCommand::Delete
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "ALL, SELECT, INSERT, UPDATE, or DELETE",
						found: self.peek().kind.to_string(),
					},
				));
			}
		} else {
			PolicyCommand::All
		};

		let roles = if self.eat(&TokenKind::Keyword(Keyword::To))? {
			let mut list = Vec::new();
			loop {
				list.push(self.parse_role_spec()?);
				if !self.eat(&TokenKind::Comma)? {
					break;
				}
			}
			list
		} else {
			vec!["PUBLIC".to_owned()]
		};

		let using = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
			self.expect(&TokenKind::LParen, "'('")?;
			let expr = self.parse_expr()?;
			self.expect(&TokenKind::RParen, "')'")?;
			Some(expr)
		} else {
			None
		};

		let with_check = if self.eat(&TokenKind::Keyword(Keyword::With))? {
			self.expect(&TokenKind::Keyword(Keyword::Check), "'CHECK'")?;
			self.expect(&TokenKind::LParen, "'('")?;
			let expr = self.parse_expr()?;
			self.expect(&TokenKind::RParen, "')'")?;
			Some(expr)
		} else {
			None
		};

		let span = start.merge(self.peek().span);
		Ok(Statement::CreatePolicy(Box::new(CreatePolicyStmt {
			name,
			table,
			permissive,
			command,
			roles,
			using,
			with_check,
			span,
		})))
	}

	/// Parse PostgreSQL `DROP POLICY [IF EXISTS] name ON tbl [CASCADE | RESTRICT]` given already
	/// consumed `DROP`.
	fn parse_drop_policy_stmt_tail(&mut self, start: Span) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Policy), "'POLICY'")?;
		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};
		let (name, _) = self.parse_ident()?;
		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;
		let table = self.parse_qualified_name()?;
		let cascade = if self.eat(&TokenKind::Keyword(Keyword::Cascade))? {
			true
		} else {
			self.eat(&TokenKind::Keyword(Keyword::Restrict))?;
			false
		};
		let span = start.merge(self.peek().span);
		Ok(Statement::DropPolicy(Box::new(DropPolicyStmt {
			if_exists,
			name,
			table,
			cascade,
			span,
		})))
	}

	/// Parse PostgreSQL `ALTER POLICY name ON tbl { RENAME TO new_name | [TO roles] [USING (expr)]
	/// [WITH CHECK (expr)] }`.
	pub(crate) fn parse_alter_policy_stmt(&mut self) -> ParseResult<Statement> {
		let start = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?.span;
		self.expect(&TokenKind::Keyword(Keyword::Policy), "'POLICY'")?;
		let (name, _) = self.parse_ident()?;
		self.expect(&TokenKind::Keyword(Keyword::On), "'ON'")?;
		let table = self.parse_qualified_name()?;

		if self.eat(&TokenKind::Keyword(Keyword::Rename))? {
			self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
			let (new_name, end) = self.parse_ident()?;
			return Ok(Statement::AlterPolicy(Box::new(AlterPolicyStmt {
				name,
				table,
				rename_to: Some(new_name),
				roles: None,
				using: None,
				with_check: None,
				span: start.merge(end),
			})));
		}

		let roles = if self.eat(&TokenKind::Keyword(Keyword::To))? {
			let mut list = Vec::new();
			loop {
				list.push(self.parse_role_spec()?);
				if !self.eat(&TokenKind::Comma)? {
					break;
				}
			}
			Some(list)
		} else {
			None
		};

		let using = if self.eat(&TokenKind::Keyword(Keyword::Using))? {
			self.expect(&TokenKind::LParen, "'('")?;
			let expr = self.parse_expr()?;
			self.expect(&TokenKind::RParen, "')'")?;
			Some(expr)
		} else {
			None
		};

		let with_check = if self.eat(&TokenKind::Keyword(Keyword::With))? {
			self.expect(&TokenKind::Keyword(Keyword::Check), "'CHECK'")?;
			self.expect(&TokenKind::LParen, "'('")?;
			let expr = self.parse_expr()?;
			self.expect(&TokenKind::RParen, "')'")?;
			Some(expr)
		} else {
			None
		};

		let span = start.merge(self.peek().span);
		Ok(Statement::AlterPolicy(Box::new(AlterPolicyStmt {
			name,
			table,
			rename_to: None,
			roles,
			using,
			with_check,
			span,
		})))
	}

	/// Parse optional role attributes for `CREATE ROLE` / `ALTER ROLE`.
	fn parse_role_options(&mut self) -> ParseResult<RoleOptions> {
		let mut opts = RoleOptions::default();
		let _ = self.eat(&TokenKind::Keyword(Keyword::With))?;
		while !self.peek().is_eof() && self.peek().kind != TokenKind::Semi {
			let word = if let TokenKind::Ident(s) = &self.peek().kind {
				s.to_ascii_uppercase()
			} else if let TokenKind::Keyword(k) = &self.peek().kind {
				k.as_str().to_owned()
			} else {
				break;
			};
			match word.as_str() {
				"SUPERUSER" => {
					self.bump()?;
					opts.superuser = Some(true);
				}
				"NOSUPERUSER" => {
					self.bump()?;
					opts.superuser = Some(false);
				}
				"CREATEDB" => {
					self.bump()?;
					opts.create_db = Some(true);
				}
				"NOCREATEDB" => {
					self.bump()?;
					opts.create_db = Some(false);
				}
				"CREATEROLE" => {
					self.bump()?;
					opts.create_role = Some(true);
				}
				"NOCREATEROLE" => {
					self.bump()?;
					opts.create_role = Some(false);
				}
				"INHERIT" => {
					self.bump()?;
					opts.inherit = Some(true);
				}
				"NOINHERIT" => {
					self.bump()?;
					opts.inherit = Some(false);
				}
				"LOGIN" => {
					self.bump()?;
					opts.login = Some(true);
				}
				"NOLOGIN" => {
					self.bump()?;
					opts.login = Some(false);
				}
				"REPLICATION" => {
					self.bump()?;
					opts.replication = Some(true);
				}
				"NOREPLICATION" => {
					self.bump()?;
					opts.replication = Some(false);
				}
				"BYPASSRLS" => {
					self.bump()?;
					opts.bypass_rls = Some(true);
				}
				"NOBYPASSRLS" => {
					self.bump()?;
					opts.bypass_rls = Some(false);
				}
				"CONNECTION" => {
					self.bump()?;
					self.expect(&TokenKind::Keyword(Keyword::Limit), "'LIMIT'")?;
					let (n, _) = self.parse_sequence_int()?;
					opts.connection_limit = Some(n);
				}
				"ENCRYPTED" | "UNENCRYPTED" => {
					self.bump()?;
					self.expect(&TokenKind::Keyword(Keyword::Password), "'PASSWORD'")?;
					if !self.eat(&TokenKind::Keyword(Keyword::Null))? {
						self.bump()?;
					}
				}
				"PASSWORD" => {
					self.bump()?;
					if !self.eat(&TokenKind::Keyword(Keyword::Null))? {
						self.bump()?;
					}
				}
				"VALID" => {
					self.bump()?;
					self.expect(&TokenKind::Keyword(Keyword::Until), "'UNTIL'")?;
					self.bump()?;
				}
				"IN" => {
					self.bump()?;
					// IN ROLE / IN GROUP
					self.bump()?;
					loop {
						let _ = self.parse_ident()?;
						if !self.eat(&TokenKind::Comma)? {
							break;
						}
					}
				}
				"ROLE" | "ADMIN" | "USER" => {
					self.bump()?;
					loop {
						let _ = self.parse_ident()?;
						if !self.eat(&TokenKind::Comma)? {
							break;
						}
					}
				}
				"SYSID" => {
					self.bump()?;
					let _ = self.parse_sequence_int()?;
				}
				_ => {
					return Err(ParseError::new(
						self.peek().span,
						ErrorKind::UnexpectedToken {
							expected: "role option",
							found: self.peek().kind.to_string(),
						},
					));
				}
			}
		}
		Ok(opts)
	}

	/// Parse PostgreSQL `CREATE ROLE name [[WITH] options...]` given already consumed `CREATE`.
	fn parse_create_role_stmt_tail(&mut self, start: Span) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Role), "'ROLE'")?;
		let (name, _) = self.parse_ident()?;
		let options = self.parse_role_options()?;
		let span = start.merge(self.peek().span);
		Ok(Statement::CreateRole(Box::new(CreateRoleStmt {
			name,
			options,
			span,
		})))
	}

	/// Parse PostgreSQL `ALTER ROLE name { RENAME TO new_name | [WITH] options... }`.
	///
	/// `ALTER ROLE ... SET` / `RESET` / `IN DATABASE` configuration statements remain refused as
	/// unsupported `ALTER ROLE`.
	pub(crate) fn parse_alter_role_stmt(&mut self) -> ParseResult<Statement> {
		let start = self.expect(&TokenKind::Keyword(Keyword::Alter), "'ALTER'")?.span;
		self.expect(&TokenKind::Keyword(Keyword::Role), "'ROLE'")?;
		if self.peek().kind == TokenKind::Keyword(Keyword::All) {
			return self.skip_unsupported_statement(start, "ALTER ROLE");
		}
		let (name, _) = self.parse_ident()?;
		if matches!(
			self.peek().kind,
			TokenKind::Keyword(Keyword::Set | Keyword::Reset | Keyword::In)
		) {
			return self.skip_unsupported_statement(start, "ALTER ROLE");
		}
		let action = if self.eat(&TokenKind::Keyword(Keyword::Rename))? {
			self.expect(&TokenKind::Keyword(Keyword::To), "'TO'")?;
			let (new_name, _) = self.parse_ident()?;
			AlterRoleAction::RenameTo(new_name)
		} else {
			AlterRoleAction::SetOptions(self.parse_role_options()?)
		};
		let span = start.merge(self.peek().span);
		Ok(Statement::AlterRole(Box::new(AlterRoleStmt {
			name,
			action,
			span,
		})))
	}

	/// Parse PostgreSQL `DROP ROLE [IF EXISTS] name [, ...]` given already consumed `DROP`.
	fn parse_drop_role_stmt_tail(&mut self, start: Span) -> ParseResult<Statement> {
		self.expect(&TokenKind::Keyword(Keyword::Role), "'ROLE'")?;
		let if_exists = if self.eat(&TokenKind::Keyword(Keyword::If))? {
			self.expect(&TokenKind::Keyword(Keyword::Exists), "'EXISTS'")?;
			true
		} else {
			false
		};
		let mut names = Vec::new();
		loop {
			let (name, _) = self.parse_ident()?;
			names.push(name);
			if !self.eat(&TokenKind::Comma)? {
				break;
			}
		}
		let span = start.merge(self.peek().span);
		Ok(Statement::DropRole(Box::new(DropRoleStmt {
			if_exists,
			names,
			span,
		})))
	}
}
