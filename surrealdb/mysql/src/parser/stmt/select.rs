//! SELECT statement parsing for MySQL.

use crate::ast::stmt::{
	CommonTableExpr, IndexHint, IndexHintType, JoinCondition, JoinType, LimitClause, LockClause,
	LockType, OrderByExpr, SelectItem, SelectStmt, SetOpKind, SetOperation, TableRef, WindowDef,
	WithClause,
};
use crate::lexer::keyword::Keyword;
use crate::lexer::token::TokenKind;
use crate::parser::Parser;
use crate::parser::error::{ErrorKind, ParseError, ParseResult};

/// An operand of a set operation as parsed.
struct SetOperand {
	query: SelectStmt,
	/// Whether the query is written in parentheses. The `ORDER BY` and `LIMIT` after any other
	/// query belong to the whole of the set operation it ends.
	closed: bool,
}

impl SetOperand {
	/// The statement that stands for the operand in a chain of set operations: the query itself,
	/// or a group where the chain could not keep what the query is, a set operation, a query with
	/// an `ORDER BY` or `LIMIT` of its own, or a query with common table expressions that the
	/// other operands cannot read.
	fn into_statement(self) -> SelectStmt {
		if self.closed
			&& (self.query.set_op.is_some()
				|| self.query.group.is_some()
				|| self.query.has_row_clauses()
				|| self.query.with.is_some())
		{
			SelectStmt::grouping(self.query)
		} else {
			self.query
		}
	}
}

/// The `ORDER BY` and `LIMIT` that follow a set operation.
#[derive(Default)]
struct RowClauses {
	order_by: Vec<OrderByExpr>,
	limit: Option<LimitClause>,
}

impl RowClauses {
	/// Take the clauses of `query`.
	fn take_from(query: &mut SelectStmt) -> Self {
		Self {
			order_by: std::mem::take(&mut query.order_by),
			limit: query.limit.take(),
		}
	}

	/// Whether `query`, a set operation with clauses of its own, can take these after them without
	/// changing what they mean. A `LIMIT` after an `ORDER BY` limits the same rows either way,
	/// whereas an `ORDER BY` after a `LIMIT` is read in one order as ordering the limited rows and
	/// in the other as limiting the ordered ones.
	fn extend_cleanly(&self, query: &SelectStmt) -> bool {
		(self.order_by.is_empty() || (query.order_by.is_empty() && query.limit.is_none()))
			&& (self.limit.is_none() || query.limit.is_none())
	}

	fn put_on(self, query: &mut SelectStmt) {
		if !self.order_by.is_empty() {
			query.order_by = self.order_by;
		}
		if self.limit.is_some() {
			query.limit = self.limit;
		}
	}
}

/// A set operator, whether it keeps duplicates, and the query it applies to.
type Link = (SetOpKind, bool, SelectStmt);

/// A set operator that is not `INTERSECT` with the query it applies to, and the `INTERSECT` links
/// that bind to that query.
type Term = (SetOpKind, bool, SelectStmt, Vec<Link>);

/// Join `first`, the first query, and `links`, the operations that follow it, in a chain of set
/// operations that apply from left to right, with the `ORDER BY` and `LIMIT` after them.
///
/// `INTERSECT` binds tighter than `UNION` and `EXCEPT`, so a run of `INTERSECT` links that
/// follows another operator is a group of its own; one that starts the chain reads the same
/// from left to right.
fn chain_set_operations(
	first: SetOperand,
	links: Vec<(SetOpKind, bool, SetOperand)>,
	outer: RowClauses,
) -> SelectStmt {
	let head = first.into_statement();
	let mut chain = Vec::new();
	// The term being read after an operator that is not `INTERSECT`: that operator and its
	// operand, then the `INTERSECT` links that bind to the operand.
	let mut term: Option<Term> = None;
	for (op, all, operand) in links {
		let right = operand.into_statement();
		match (op, term.as_mut()) {
			(SetOpKind::Intersect, Some((.., intersected))) => intersected.push((op, all, right)),
			(SetOpKind::Intersect, None) => chain.push((op, all, right)),
			(SetOpKind::Union | SetOpKind::Except, _) => {
				end_term(term.take(), &mut chain);
				term = Some((op, all, right, Vec::new()));
			}
		}
	}
	end_term(term, &mut chain);
	let mut root = link_set_operations(head, chain);
	outer.put_on(&mut root);
	root
}

/// Add the term read so far to `chain`: its operand alone, or a group of the operand and the
/// `INTERSECT` links that bind to it.
fn end_term(term: Option<Term>, chain: &mut Vec<Link>) {
	let Some((op, all, operand, intersected)) = term else {
		return;
	};
	if intersected.is_empty() {
		chain.push((op, all, operand));
	} else {
		chain.push((op, all, SelectStmt::grouping(link_set_operations(operand, intersected))));
	}
}

/// `head` followed by `links`, each the `set_op` of the operand before it.
fn link_set_operations(mut head: SelectStmt, links: Vec<Link>) -> SelectStmt {
	let mut next: Option<SetOperation> = None;
	for (op, all, mut right) in links.into_iter().rev() {
		if let Some(rest) = &next {
			right.span = right.span.merge(rest.right.span);
		}
		right.set_op = next.take();
		next = Some(SetOperation {
			op,
			all,
			right: Box::new(right),
		});
	}
	if let Some(rest) = &next {
		head.span = head.span.merge(rest.right.span);
	}
	head.set_op = next;
	head
}

impl<'a> Parser<'a> {
	/// Parse a SELECT statement.
	pub fn parse_select_stmt(&mut self) -> ParseResult<SelectStmt> {
		let with = if self.peek_keyword() == Some(Keyword::With) {
			Some(self.parse_with_clause()?)
		} else {
			None
		};
		self.parse_select_stmt_with(with)
	}

	/// Parse a SELECT statement whose leading `WITH` clause has already been parsed.
	pub fn parse_select_stmt_with(&mut self, with: Option<WithClause>) -> ParseResult<SelectStmt> {
		self.check_recursion_limit()?;
		self.recursion_depth += 1;
		let first = self.parse_select_operand()?;
		let mut links: Vec<(SetOpKind, bool, SetOperand)> = Vec::new();
		let mut set_depth: usize = 0;

		loop {
			let set_op_kind = match self.peek_keyword() {
				Some(Keyword::Union) => Some(SetOpKind::Union),
				Some(Keyword::Intersect) => Some(SetOpKind::Intersect),
				Some(Keyword::Except) => Some(SetOpKind::Except),
				_ => None,
			};
			let Some(op) = set_op_kind else {
				break;
			};
			let before = links.last().map_or(&first, |(.., operand)| operand);
			if !before.closed && before.query.has_row_clauses() {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::Custom(
						"ORDER BY and LIMIT before a set operator need parentheses around the query"
							.to_string(),
					),
				));
			}
			// Every link of a chain nests one level deeper in the tree later stages walk.
			self.check_recursion_limit()?;
			self.recursion_depth += 1;
			set_depth += 1;
			self.bump();
			let all = if self.peek_keyword() == Some(Keyword::All) {
				self.bump();
				true
			} else if self.peek_keyword() == Some(Keyword::Distinct) {
				self.bump();
				false
			} else {
				false
			};
			let right = self.parse_select_operand()?;
			links.push((op, all, right));
		}

		let root = if links.is_empty() {
			let mut query = first.query;
			// A set operation in parentheses takes the clauses that follow it, as long as they
			// add to the ones it has. Otherwise the query stays a group of its own, which answers
			// its rows before the clauses after it order and limit them, as MySQL reads nested
			// parenthesised queries: an outer `LIMIT` cannot give back rows an inner one cut.
			// What follows such a group is itself a query in parentheses, so it takes the clauses
			// after it in the same way.
			if query.set_op.is_some() || query.group.is_some() {
				let clauses = self.parse_row_clauses()?;
				if clauses.extend_cleanly(&query) {
					clauses.put_on(&mut query);
				} else {
					query = SelectStmt::grouping(query);
					clauses.put_on(&mut query);
				}
			}
			query
		} else {
			// The clauses after the last query of a chain that is not in parentheses were read as
			// its own, and belong to the whole chain.
			let outer = match links.last_mut() {
				Some((.., last)) if !last.closed => RowClauses::take_from(&mut last.query),
				Some(_) | None => self.parse_row_clauses()?,
			};
			chain_set_operations(first, links, outer)
		};

		self.recursion_depth -= 1 + set_depth;
		// The common table expressions are visible to every operand of the statement, so they
		// belong to the statement as a whole and not to its first query.
		Ok(match with {
			Some(with) => root.with_ctes(with),
			None => root,
		})
	}

	/// Parse the optional `ORDER BY` and `LIMIT` that follow a set operation.
	fn parse_row_clauses(&mut self) -> ParseResult<RowClauses> {
		let mut clauses = RowClauses::default();
		if self.peek_keyword() == Some(Keyword::Order) {
			self.bump();
			self.expect_keyword(Keyword::By, "BY after ORDER")?;
			clauses.order_by = self.parse_order_by_list()?;
		}
		if self.peek_keyword() == Some(Keyword::Limit) {
			let limit_start = self.bump().span;
			let first = self.parse_expr()?;
			if self.peek().kind == TokenKind::Comma {
				self.bump();
				let second = self.parse_expr()?;
				let span = limit_start.merge(second.span());
				clauses.limit = Some(LimitClause {
					offset: Some(first),
					count: second,
					span,
				});
			} else if self.peek_keyword() == Some(Keyword::Offset) {
				self.bump();
				let off = self.parse_expr()?;
				let span = limit_start.merge(off.span());
				clauses.limit = Some(LimitClause {
					offset: Some(off),
					count: first,
					span,
				});
			} else {
				let span = limit_start.merge(first.span());
				clauses.limit = Some(LimitClause {
					offset: None,
					count: first,
					span,
				});
			}
		}
		Ok(clauses)
	}

	/// Parse a query of a set operation, noting whether it is written in parentheses.
	fn parse_select_operand(&mut self) -> ParseResult<SetOperand> {
		let closed = self.peek().kind == TokenKind::LParen;
		let query = self.parse_select_stmt_inner()?;
		Ok(SetOperand {
			query,
			closed,
		})
	}

	fn parse_select_stmt_inner(&mut self) -> ParseResult<SelectStmt> {
		if self.peek().kind == TokenKind::LParen {
			self.bump();
			let stmt = self.parse_select_stmt()?;
			self.expect(&TokenKind::RParen, ")")?;
			return Ok(stmt);
		}
		let start = self.expect_keyword(Keyword::Select, "SELECT")?.span;

		// Distinct / All
		let distinct = if self.peek_keyword() == Some(Keyword::Distinct)
			|| self.peek_keyword() == Some(Keyword::Distinctrow)
		{
			self.bump();
			true
		} else if self.peek_keyword() == Some(Keyword::All) {
			self.bump();
			false
		} else {
			false
		};

		// Optimizer and cache hints, which change no result. A hint is a reserved word, so one
		// followed by a separator is a quoted identifier of that name instead.
		while [
			"SQL_NO_CACHE",
			"SQL_CACHE",
			"SQL_SMALL_RESULT",
			"SQL_BIG_RESULT",
			"SQL_BUFFER_RESULT",
			"HIGH_PRIORITY",
		]
		.iter()
		.any(|word| self.peek_is_word(word))
			&& !matches!(self.peek_nth(1).kind, TokenKind::Comma | TokenKind::Dot)
			&& self.peek_nth_keyword(1) != Some(Keyword::From)
		{
			self.bump();
		}

		// Projection list
		let mut projection = Vec::new();
		loop {
			if self.peek().kind == TokenKind::Star {
				let s = self.bump().span;
				projection.push(SelectItem::Wildcard(s));
			} else if matches!(self.peek().kind, TokenKind::Ident(_) | TokenKind::Keyword(_))
				&& self.peek_nth(1).kind == TokenKind::Dot
				&& self.peek_nth(2).kind == TokenKind::Star
			{
				// `t.*`; a quoted `*` is an identifier, and `t.`*`` is a column like any other.
				let (table, start) = self.parse_ident()?;
				self.bump(); // '.'
				let end = self.bump().span;
				projection.push(SelectItem::QualifiedWildcard(vec![table], start.merge(end)));
			} else if matches!(self.peek().kind, TokenKind::Ident(_) | TokenKind::Keyword(_))
				&& self.peek_nth(1).kind == TokenKind::Dot
				&& matches!(self.peek_nth(2).kind, TokenKind::Ident(_) | TokenKind::Keyword(_))
				&& self.peek_nth(3).kind == TokenKind::Dot
				&& self.peek_nth(4).kind == TokenKind::Star
			{
				// `db.t.*`
				let (database, start) = self.parse_ident()?;
				self.bump(); // '.'
				let (table, _) = self.parse_ident()?;
				self.bump(); // '.'
				let end = self.bump().span;
				projection
					.push(SelectItem::QualifiedWildcard(vec![database, table], start.merge(end)));
			} else {
				let first = self.peek().span;
				let expr = self.parse_expr()?;
				// The tokens of the item, parentheses included, which the spans inside `expr`
				// leave out.
				let span = first.merge(self.last_span());
				let alias = if self.peek_keyword() == Some(Keyword::As) {
					self.bump();
					Some(self.parse_ident()?.0)
				} else if matches!(self.peek().kind, TokenKind::Ident(_))
					&& self.peek_keyword().is_none()
				{
					Some(self.parse_ident()?.0)
				} else {
					None
				};
				let text = self.source_text(span);
				projection.push(SelectItem::Expr {
					expr,
					alias,
					span,
					text,
				});
			}

			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}

		// FROM clause
		let from = if self.peek_keyword() == Some(Keyword::From) {
			self.bump(); // FROM
			if self.peek_keyword() == Some(Keyword::Dual) && self.peek_nth(1).kind != TokenKind::Dot
			{
				// The unquoted keyword DUAL names no table: `FROM DUAL` is a SELECT with no
				// FROM clause. A quoted or schema-qualified `dual` stays an ordinary table.
				self.bump();
				None
			} else {
				Some(self.parse_table_references()?)
			}
		} else {
			None
		};

		// WHERE clause
		let where_clause = if self.peek_keyword() == Some(Keyword::Where) {
			self.bump(); // WHERE
			Some(self.parse_expr()?)
		} else {
			None
		};

		// GROUP BY clause
		let (group_by, with_rollup) = if self.peek_keyword() == Some(Keyword::Group) {
			self.bump(); // GROUP
			self.expect_keyword(Keyword::By, "BY after GROUP")?;
			let mut items = Vec::new();
			loop {
				items.push(self.parse_expr()?);
				if self.peek().kind == TokenKind::Comma {
					self.bump();
				} else {
					break;
				}
			}
			let rollup = if self.peek_keyword() == Some(Keyword::With)
				&& self.peek_nth_keyword(1) == Some(Keyword::Rollup)
			{
				self.bump();
				self.bump();
				true
			} else {
				false
			};
			(items, rollup)
		} else {
			(Vec::new(), false)
		};

		// HAVING clause
		let having = if self.peek_keyword() == Some(Keyword::Having) {
			self.bump(); // HAVING
			Some(self.parse_expr()?)
		} else {
			None
		};

		// WINDOW clause
		let window = if self.eat_keyword(Keyword::Window) {
			let mut windows = Vec::new();
			loop {
				let start_span = self.peek().span;
				let (name, _) = self.parse_ident()?;
				self.expect_keyword(Keyword::As, "'AS' after window name in WINDOW clause")?;
				let spec = self.parse_window_spec()?;
				let span = start_span.merge(spec.span);
				windows.push(WindowDef {
					name,
					spec,
					span,
				});
				if !self.eat(&TokenKind::Comma) {
					break;
				}
			}
			windows
		} else {
			Vec::new()
		};

		// ORDER BY clause
		let order_by = if self.peek_keyword() == Some(Keyword::Order) {
			self.bump(); // ORDER
			self.expect_keyword(Keyword::By, "BY after ORDER")?;
			self.parse_order_by_list()?
		} else {
			Vec::new()
		};

		// LIMIT clause: LIMIT count, LIMIT offset, count, or LIMIT count OFFSET offset
		let limit = if self.peek_keyword() == Some(Keyword::Limit) {
			let limit_start = self.bump().span;
			let first = self.parse_expr()?;
			if self.peek().kind == TokenKind::Comma {
				self.bump(); // ','
				let second = self.parse_expr()?;
				let span = limit_start.merge(second.span());
				Some(LimitClause {
					offset: Some(first),
					count: second,
					span,
				})
			} else if self.peek_keyword() == Some(Keyword::Offset) {
				self.bump(); // OFFSET
				let off = self.parse_expr()?;
				let span = limit_start.merge(off.span());
				Some(LimitClause {
					offset: Some(off),
					count: first,
					span,
				})
			} else {
				let span = limit_start.merge(first.span());
				Some(LimitClause {
					offset: None,
					count: first,
					span,
				})
			}
		} else {
			None
		};

		// Locking clause: FOR UPDATE, FOR SHARE, LOCK IN SHARE MODE
		let lock = self.parse_lock_clause()?;

		let end = self.peek().span;
		let span = start.merge(end);

		Ok(SelectStmt {
			with: None,
			distinct,
			projection,
			from,
			where_clause,
			group_by,
			with_rollup,
			having,
			window,
			order_by,
			limit,
			lock,
			set_op: None,
			group: None,
			span,
		})
	}

	/// Parse a `WITH [RECURSIVE] cte_name [(cols...)] AS (query) [, ...]` clause.
	pub fn parse_with_clause(&mut self) -> ParseResult<WithClause> {
		self.check_recursion_limit()?;
		self.recursion_depth += 1;
		let res = self.parse_with_clause_inner();
		self.recursion_depth -= 1;
		res
	}

	fn parse_with_clause_inner(&mut self) -> ParseResult<WithClause> {
		let with_tok = self.expect_keyword(Keyword::With, "WITH")?;
		let recursive = if self.peek_keyword() == Some(Keyword::Recursive) {
			self.bump();
			true
		} else {
			false
		};

		let mut ctes = Vec::new();
		loop {
			let (name, name_span) = self.parse_ident()?;
			let mut columns = Vec::new();

			if self.peek().kind == TokenKind::LParen {
				self.bump();
				loop {
					let (col, _) = self.parse_ident()?;
					columns.push(col);
					if self.peek().kind == TokenKind::Comma {
						self.bump();
					} else {
						break;
					}
				}
				self.expect(&TokenKind::RParen, ")")?;
			}

			self.expect_keyword(Keyword::As, "AS")?;
			self.expect(&TokenKind::LParen, "(")?;
			let query = self.parse_select_stmt()?;
			let rparen = self.expect(&TokenKind::RParen, ")")?;

			let span = name_span.merge(rparen.span);
			ctes.push(CommonTableExpr {
				name,
				columns,
				query: Box::new(query),
				span,
			});

			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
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

	pub(crate) fn parse_order_by_list(&mut self) -> ParseResult<Vec<OrderByExpr>> {
		let mut items = Vec::new();
		loop {
			let expr = self.parse_expr()?;
			let asc = if self.peek_keyword() == Some(Keyword::Desc) {
				self.bump();
				false
			} else if self.peek_keyword() == Some(Keyword::Asc) {
				self.bump();
				true
			} else {
				true
			};
			let span = expr.span();
			items.push(OrderByExpr {
				expr,
				asc,
				span,
			});
			if self.peek().kind == TokenKind::Comma {
				self.bump();
			} else {
				break;
			}
		}
		Ok(items)
	}

	pub(crate) fn parse_table_references(&mut self) -> ParseResult<TableRef> {
		let mut left = self.parse_table_factor()?;
		let mut join_depth = 0;

		loop {
			let mut natural = false;
			let join_type = if self.peek_keyword() == Some(Keyword::Inner) {
				self.bump();
				self.expect_keyword(Keyword::Join, "JOIN after INNER")?;
				JoinType::Inner
			} else if self.peek_keyword() == Some(Keyword::Left) {
				self.bump();
				if self.peek_keyword() == Some(Keyword::Outer) {
					self.bump();
				}
				self.expect_keyword(Keyword::Join, "JOIN after LEFT")?;
				JoinType::Left
			} else if self.peek_keyword() == Some(Keyword::Right) {
				self.bump();
				if self.peek_keyword() == Some(Keyword::Outer) {
					self.bump();
				}
				self.expect_keyword(Keyword::Join, "JOIN after RIGHT")?;
				JoinType::Right
			} else if self.peek_keyword() == Some(Keyword::Cross) {
				self.bump();
				self.expect_keyword(Keyword::Join, "JOIN after CROSS")?;
				JoinType::Cross
			} else if self.peek_keyword() == Some(Keyword::Natural) {
				self.bump();
				natural = true;
				let join_type = if self.peek_keyword() == Some(Keyword::Left) {
					self.bump();
					if self.peek_keyword() == Some(Keyword::Outer) {
						self.bump();
					}
					JoinType::Left
				} else if self.peek_keyword() == Some(Keyword::Right) {
					self.bump();
					if self.peek_keyword() == Some(Keyword::Outer) {
						self.bump();
					}
					JoinType::Right
				} else {
					if self.peek_keyword() == Some(Keyword::Inner) {
						self.bump();
					}
					JoinType::Inner
				};
				self.expect_keyword(Keyword::Join, "JOIN after NATURAL")?;
				join_type
			} else if self.peek_keyword() == Some(Keyword::StraightJoin) {
				self.bump();
				JoinType::Straight
			} else if self.peek_keyword() == Some(Keyword::Join) {
				self.bump();
				JoinType::Inner
			} else if self.peek().kind == TokenKind::Comma {
				self.bump();
				JoinType::Cross
			} else {
				break;
			};

			self.check_recursion_limit()?;
			self.recursion_depth += 1;
			join_depth += 1;

			let right = self.parse_table_factor()?;

			let condition = if natural {
				Some(JoinCondition::Natural)
			} else if self.peek_keyword() == Some(Keyword::On) {
				self.bump();
				Some(JoinCondition::On(self.parse_expr()?))
			} else if self.peek_keyword() == Some(Keyword::Using) {
				self.bump();
				self.expect(&TokenKind::LParen, "'(' after USING")?;
				let mut cols = Vec::new();
				loop {
					cols.push(self.parse_ident()?.0);
					if self.peek().kind == TokenKind::Comma {
						self.bump();
					} else {
						break;
					}
				}
				self.expect(&TokenKind::RParen, "')' after USING column list")?;
				Some(JoinCondition::Using(cols))
			} else {
				None
			};

			let span = match (&left, &right) {
				(
					TableRef::Table {
						span: s1,
						..
					},
					TableRef::Table {
						span: s2,
						..
					},
				) => s1.merge(*s2),
				_ => left.span(),
			};

			left = TableRef::Join {
				left: Box::new(left),
				join_type,
				right: Box::new(right),
				condition,
				span,
			};
		}

		self.recursion_depth = self.recursion_depth.saturating_sub(join_depth);
		Ok(left)
	}

	/// Whether the run of `(` the cursor stands in opens a subquery, that is whether the first
	/// token after the run is `SELECT` or `WITH`. Called with the cursor just past a `(`.
	///
	/// The verdict holds for every position in the run, so it is computed once per run and
	/// reused by each nested level, which keeps a long run linear rather than quadratic.
	fn paren_run_opens_subquery(&mut self) -> bool {
		if let Some((run, verdict)) = &self.paren_run
			&& run.contains(&self.cursor)
		{
			return *verdict;
		}
		let start = self.cursor;
		let mut end = start;
		while matches!(self.tokens.get(end).map(|t| &t.kind), Some(TokenKind::LParen)) {
			end += 1;
		}
		let verdict = matches!(
			self.tokens.get(end).map(|t| &t.kind),
			Some(TokenKind::Keyword(Keyword::Select | Keyword::With))
		);
		// The range ends past the last `(`, so the position of the token that decided the
		// verdict is included: a cursor there has no `(` left to skip.
		self.paren_run = Some((start..end + 1, verdict));
		verdict
	}

	fn parse_table_factor(&mut self) -> ParseResult<TableRef> {
		let lateral = self.peek_keyword() == Some(Keyword::Lateral);
		if lateral {
			self.bump();
			if self.peek().kind != TokenKind::LParen {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "'(' after LATERAL",
						found: self.peek().kind.to_string(),
					},
				));
			}
		}
		if self.peek().kind == TokenKind::LParen {
			let start = self.bump().span;
			let is_subquery = self.paren_run_opens_subquery();
			if !is_subquery && !lateral {
				// Each `(` of a parenthesised table reference is one level of nesting, bounded
				// like every other, so a deep run is refused instead of overflowing the stack.
				self.check_recursion_limit()?;
				self.recursion_depth += 1;
				let inner = self.parse_table_references();
				self.recursion_depth -= 1;
				let inner = inner?;
				self.expect(&TokenKind::RParen, "')' closing parenthesized table reference")?;
				return Ok(inner);
			}
			let sub = self.parse_select_stmt()?;
			self.expect(&TokenKind::RParen, "')' closing subquery in FROM")?;
			let alias = if self.peek_keyword() == Some(Keyword::As) {
				self.bump();
				self.parse_ident()?.0
			} else if matches!(self.peek().kind, TokenKind::Ident(_))
				&& self.peek_keyword().is_none()
			{
				self.parse_ident()?.0
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "subquery alias in FROM clause",
						found: self.peek().kind.to_string(),
					},
				));
			};
			let end = self.peek().span;
			Ok(TableRef::Subquery {
				subquery: Box::new(sub),
				alias,
				lateral,
				span: start.merge(end),
			})
		} else {
			let name = self.parse_qualified_name()?;
			let alias = if self.peek_keyword() == Some(Keyword::As) {
				self.bump();
				Some(self.parse_ident()?.0)
			} else if matches!(self.peek().kind, TokenKind::Ident(_))
				&& self.peek_keyword().is_none()
			{
				Some(self.parse_ident()?.0)
			} else {
				None
			};

			let mut index_hints = Vec::new();
			while let Some(hint_type) = match self.peek_keyword() {
				Some(Keyword::Use) => Some(IndexHintType::Use),
				Some(Keyword::Force) => Some(IndexHintType::Force),
				Some(Keyword::Ignore) => Some(IndexHintType::Ignore),
				_ => None,
			} {
				let hint_start = self.bump().span;
				if self.peek_keyword() == Some(Keyword::Index)
					|| self.peek_keyword() == Some(Keyword::Key)
				{
					self.bump();
				}
				if self.peek_keyword() == Some(Keyword::For) {
					self.bump();
					if self.peek_keyword() == Some(Keyword::Join) {
						self.bump();
					} else if matches!(self.peek_keyword(), Some(Keyword::Order | Keyword::Group)) {
						self.bump();
						if self.peek_keyword() == Some(Keyword::By) {
							self.bump();
						}
					}
				}
				self.expect(&TokenKind::LParen, "'(' after index hint")?;
				let mut indexes = Vec::new();
				loop {
					if self.peek().kind == TokenKind::RParen {
						break;
					}
					indexes.push(self.parse_ident()?.0);
					if self.peek().kind == TokenKind::Comma {
						self.bump();
					} else {
						break;
					}
				}
				let rparen = self.expect(&TokenKind::RParen, "')' after index hint list")?;
				index_hints.push(IndexHint {
					hint_type,
					indexes,
					span: hint_start.merge(rparen.span),
				});
			}

			let mut span = name.span;
			if let Some(last_hint) = index_hints.last() {
				span = span.merge(last_hint.span);
			}
			Ok(TableRef::Table {
				name,
				alias,
				index_hints,
				span,
			})
		}
	}

	fn parse_lock_clause(&mut self) -> ParseResult<Option<LockClause>> {
		if self.peek_keyword() == Some(Keyword::For) {
			let start = self.bump().span;
			let lock_type = if self.peek_keyword() == Some(Keyword::Update) {
				self.bump();
				LockType::ForUpdate
			} else if self.peek_keyword() == Some(Keyword::Share) {
				self.bump();
				LockType::ForShare
			} else {
				return Err(ParseError::new(
					self.peek().span,
					ErrorKind::UnexpectedToken {
						expected: "UPDATE or SHARE after FOR",
						found: self.peek().kind.to_string(),
					},
				));
			};

			let mut nowait = false;
			let mut skip_locked = false;
			let mut end = start;

			if self.peek_keyword() == Some(Keyword::Nowait) {
				end = self.bump().span;
				nowait = true;
			} else if self.peek_keyword() == Some(Keyword::Skip) {
				self.bump();
				end = self.expect_keyword(Keyword::Locked, "LOCKED after SKIP")?.span;
				skip_locked = true;
			}

			Ok(Some(LockClause {
				lock_type,
				nowait,
				skip_locked,
				span: start.merge(end),
			}))
		} else if self.peek_keyword() == Some(Keyword::Lock)
			&& self.peek_nth_keyword(1) == Some(Keyword::In)
			&& self.peek_nth_keyword(2) == Some(Keyword::Share)
			&& self.peek_nth_keyword(3) == Some(Keyword::Mode)
		{
			let start = self.bump().span; // LOCK
			self.bump(); // IN
			self.bump(); // SHARE
			let end = self.bump().span; // MODE
			Ok(Some(LockClause {
				lock_type: LockType::LockInShareMode,
				nowait: false,
				skip_locked: false,
				span: start.merge(end),
			}))
		} else {
			Ok(None)
		}
	}
}

impl TableRef {
	pub fn span(&self) -> crate::lexer::span::Span {
		match self {
			Self::Table {
				span,
				..
			} => *span,
			Self::Subquery {
				span,
				..
			} => *span,
			Self::Join {
				span,
				..
			} => *span,
		}
	}
}
