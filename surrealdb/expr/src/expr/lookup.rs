use std::ops::Bound;

use common::fmt::{EscapeKwFreeIdent, Fmt};
use surrealdb_types::{SqlFormat, ToSql, write_sql};

use crate::expr::order::Ordering;
use crate::expr::start::Start;
use crate::expr::{Cond, Dir, Fields, Groups, Idiom, Limit, Param, RecordIdKeyRangeLit, Splits};
use crate::val::{RecordIdKeyRange, TableName};

/// A lookup is a unified way of looking up graph edges and record references.
/// Since they both work very similarly, they also both support the same operations
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct Lookup {
	pub kind: LookupKind,
	pub expr: Option<Fields>,
	pub only: bool,
	pub what: Vec<LookupSubject>,
	pub cond: Option<Cond>,
	pub split: Option<Splits>,
	pub group: Option<Groups>,
	pub order: Option<Ordering>,
	pub limit: Option<Limit>,
	pub start: Option<Start>,
	pub alias: Option<Idiom>,
	/// `($e = edge)`: the name each element the lookup reaches is bound to, for the steps of the
	/// path written after it and the hop expressions of a recursion whose body it stands in.
	pub mark: Option<Param>,
}

impl Lookup {
	/// Whether evaluating this graph lookup can be done on a read-only
	/// transaction. Every clause the lookup carries can hold a user
	/// expression, so each is inspected; the subject (`what`) names tables and
	/// ranges only.
	pub fn read_only(&self) -> bool {
		self.what.iter().all(LookupSubject::read_only)
			&& self.expr.as_ref().map(|x| x.read_only()).unwrap_or(true)
			&& self.cond.as_ref().map(|x| x.0.read_only()).unwrap_or(true)
			&& self.split.as_ref().map(|x| x.read_only()).unwrap_or(true)
			&& self.group.as_ref().map(|x| x.read_only()).unwrap_or(true)
			&& self.order.as_ref().map(|x| x.read_only()).unwrap_or(true)
			&& self.limit.as_ref().map(|x| x.read_only()).unwrap_or(true)
			&& self.start.as_ref().map(|x| x.read_only()).unwrap_or(true)
			&& self.alias.as_ref().map(|x| x.read_only()).unwrap_or(true)
	}
}

impl LookupSubject {
	pub fn referencing_field(&self) -> Option<&str> {
		match self {
			Self::Table {
				referencing_field,
				..
			}
			| Self::Range {
				referencing_field,
				..
			} => referencing_field.as_deref(),
		}
	}
	/// A range subject's bounds are record-id keys, which carry arbitrary
	/// expressions in their array and object forms.
	pub fn read_only(&self) -> bool {
		match self {
			LookupSubject::Table {
				..
			} => true,
			LookupSubject::Range {
				range,
				..
			} => range.read_only(),
		}
	}
}

impl ToSql for Lookup {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		let Self {
			kind,
			expr,
			only,
			what,
			cond,
			split,
			group,
			order,
			limit,
			start,
			alias,
			mark,
		} = self;
		if what.len() <= 1
			// When the singular lookup subject has a referencing field, it needs to be wrapped in parentheses
			// Otherwise <~table.field will be parsed as [Lookup(<~table), Field(.field)]
			// Whereas <~(table.field) will be parsed as [Lookup(<~table.field)]
			//
			// Further more `<-foo:a..` can lead to issues when the next part of the idiom starts
			// with a `.`
			&& what.iter().all(|v| {
				if v.referencing_field().is_some() {
					return false;
				}
				if let LookupSubject::Range {
					range:
						RecordIdKeyRangeLit {
							end: Bound::Unbounded,
							..
						},
					..
				} = v
				{
					return false;
				}
				true
			})
			&& !*only
			&& expr.is_none()
			&& cond.is_none()
			&& split.is_none()
			&& group.is_none()
			&& order.is_none()
			&& limit.is_none()
			&& start.is_none()
			&& alias.is_none()
			&& mark.is_none()
		{
			kind.fmt_sql(f, fmt);
			if what.is_empty() {
				f.push('?');
			} else {
				write_sql!(f, fmt, "{}", Fmt::comma_separated(what.iter()));
			}
		} else {
			write_sql!(f, fmt, "{}(", kind);
			if let Some(mark) = mark {
				write_sql!(f, fmt, "{mark} = ");
			}
			if let Some(expr) = expr {
				write_sql!(f, fmt, "SELECT {} FROM ", expr);
				if *only {
					f.push_str("ONLY ");
				}
			}
			if what.is_empty() {
				f.push('?');
			} else {
				write_sql!(f, fmt, "{}", Fmt::comma_separated(what));
			}
			if let Some(v) = cond {
				write_sql!(f, fmt, " {v}");
			}
			if let Some(v) = split {
				write_sql!(f, fmt, " {v}");
			}
			if let Some(v) = group {
				write_sql!(f, fmt, " {v}");
			}
			if let Some(v) = order {
				write_sql!(f, fmt, " {v}");
			}
			if let Some(v) = limit {
				write_sql!(f, fmt, " {v}");
			}
			if let Some(v) = start {
				write_sql!(f, fmt, " {v}");
			}
			if let Some(v) = alias {
				write_sql!(f, fmt, " AS {v}");
			}
			f.push(')');
		}
	}
}

/// This enum instructs whether the lookup is a graph edge or a record reference
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum LookupKind {
	Graph(Dir),
	Reference,
}

impl Default for LookupKind {
	fn default() -> Self {
		Self::Graph(Dir::default())
	}
}

impl ToSql for LookupKind {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		match self {
			Self::Graph(dir) => dir.fmt_sql(f, fmt),
			Self::Reference => f.push_str("<~"),
		}
	}
}

/// This enum instructs whether we scan all edges on a table or just a specific range
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub enum LookupSubject {
	Table {
		table: TableName,
		referencing_field: Option<String>,
	},
	Range {
		table: TableName,
		range: RecordIdKeyRangeLit,
		referencing_field: Option<String>,
	},
}

/// This enum instructs whether we scan all edges on a table or just a specific range
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum ComputedLookupSubject {
	Table {
		table: TableName,
		referencing_field: Option<String>,
	},
	Range {
		table: TableName,
		range: RecordIdKeyRange,
		referencing_field: Option<String>,
	},
}

impl ComputedLookupSubject {
	pub fn into_literal(self) -> LookupSubject {
		match self {
			ComputedLookupSubject::Table {
				table,
				referencing_field,
			} => LookupSubject::Table {
				table,
				referencing_field,
			},
			ComputedLookupSubject::Range {
				table,
				range,
				referencing_field,
			} => LookupSubject::Range {
				table,
				range: range.into_literal(),
				referencing_field,
			},
		}
	}
}

impl ToSql for LookupSubject {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		match self {
			Self::Table {
				table,
				referencing_field,
			} => {
				write_sql!(f, fmt, "{}", EscapeKwFreeIdent(table.as_str()));
				if let Some(referencing_field) = referencing_field {
					write_sql!(f, fmt, " FIELD {}", EscapeKwFreeIdent(referencing_field));
				}
			}
			Self::Range {
				table,
				range,
				referencing_field,
			} => {
				write_sql!(f, fmt, "{}:{range}", EscapeKwFreeIdent(table.as_str()));
				if let Some(referencing_field) = referencing_field {
					write_sql!(f, fmt, " FIELD {}", EscapeKwFreeIdent(referencing_field));
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use super::*;
	use crate::expr::group::Group;
	use crate::expr::split::Split;
	use crate::expr::{Expr, Field, Literal};
	use crate::parser::{self, ParserConfig, ParserSettings};

	#[test]
	fn lookup_round_trips_through_to_sql_and_to_sql_pretty() {
		let settings = ParserSettings::all_features(&ParserConfig::default());
		let cases = [
			// Short-form lookups remain short when plain and clauseless.
			("->likes", "->likes"),
			("<-likes", "<-likes"),
			("<->likes", "<->likes"),
			("<~likes", "<~likes"),
			("->?", "->?"),
			("->likes:1..5", "->likes:1..5"),
			// Parenthesised plain subject simplifies to short form.
			("->(likes)", "->likes"),
			// LIMIT and START without SELECT / WHERE / AS must keep parenthesised form.
			("->(likes LIMIT 1)", "->(likes LIMIT 1)"),
			("->(likes START 1)", "->(likes START 1)"),
			("->(likes LIMIT 1 START 1)", "->(likes LIMIT 1 START 1)"),
			("<-(likes LIMIT 2)", "<-(likes LIMIT 2)"),
			("<->(likes START 3)", "<->(likes START 3)"),
			("<~(likes LIMIT 4 START 2)", "<~(likes LIMIT 4 START 2)"),
			("->(? LIMIT 1)", "->(? LIMIT 1)"),
			("->(? START 1)", "->(? START 1)"),
			("->(likes:1..5 LIMIT 2 START 1)", "->(likes:1..5 LIMIT 2 START 1)"),
			// WHERE, AS, referencing field, open-ended range, multiple subjects.
			("->(likes WHERE out = post:a)", "->(likes WHERE out = (post:a))"),
			(
				"->(likes WHERE out = post:a LIMIT 1 START 1)",
				"->(likes WHERE out = (post:a) LIMIT 1 START 1)",
			),
			("->(likes AS edge)", "->(likes AS edge)"),
			("->(likes LIMIT 1 AS edge)", "->(likes LIMIT 1 AS edge)"),
			("->(likes START 1 AS edge)", "->(likes START 1 AS edge)"),
			("<~(likes FIELD target LIMIT 1)", "<~(likes FIELD target LIMIT 1)"),
			("->(likes:1.. LIMIT 1)", "->(likes:1.. LIMIT 1)"),
			("->(likes, follows LIMIT 1 START 1)", "->(likes, follows LIMIT 1 START 1)"),
			// SELECT-form lookups with SPLIT, GROUP BY, GROUP ALL, ORDER BY, LIMIT, START, AS.
			("->(SELECT * FROM ONLY likes LIMIT 1)", "->(SELECT * FROM ONLY likes LIMIT 1)"),
			(
				"->(SELECT tags FROM likes SPLIT ON tags LIMIT 2 START 1)",
				"->(SELECT tags FROM likes SPLIT ON tags LIMIT 2 START 1)",
			),
			(
				"->(SELECT kind, count() FROM likes GROUP BY kind ORDER BY kind DESC LIMIT 5 START 1 AS grouped)",
				"->(SELECT kind, count() FROM likes GROUP BY kind ORDER BY kind DESC LIMIT 5 START 1 AS grouped)",
			),
			("->(SELECT count() FROM likes GROUP ALL)", "->(SELECT count() FROM likes GROUP ALL)"),
			(
				"->(SELECT id FROM likes ORDER BY RAND() LIMIT 3)",
				"->(SELECT id FROM likes ORDER BY RAND() LIMIT 3)",
			),
			// Stored definition statements carrying graph clause LIMIT/START.
			(
				"DEFINE FUNCTION fn::via_sql($p: record) { RETURN $p->(likes LIMIT 1 START 1); }",
				"DEFINE FUNCTION fn::via_sql($p: record) { RETURN $p->(likes LIMIT 1 START 1) } PERMISSIONS FULL",
			),
			(
				"DEFINE FIELD first ON person COMPUTED ->(likes LIMIT 1)",
				"DEFINE FIELD first ON person COMPUTED ->(likes LIMIT 1) PERMISSIONS FULL",
			),
		];

		for (input, expected_sql) in cases {
			let parsed = parser::expr_with_settings(input, settings, true)
				.unwrap_or_else(|e| panic!("failed to parse `{input}`: {e}"));
			let sql = parsed.to_sql();
			assert_eq!(sql, expected_sql, "unexpected to_sql() for `{input}`");

			let reparsed = parser::expr_with_settings(&sql, settings, true)
				.unwrap_or_else(|e| panic!("failed to re-parse `{sql}`: {e}"));
			assert_eq!(reparsed, parsed, "AST mismatch after to_sql() round-trip for `{input}`");

			let pretty = parsed.to_sql_pretty();
			let reparsed_pretty = parser::expr_with_settings(&pretty, settings, true)
				.unwrap_or_else(|e| panic!("failed to re-parse pretty `{pretty}`: {e}"));
			assert_eq!(
				reparsed_pretty, parsed,
				"AST mismatch after to_sql_pretty() round-trip for `{input}`"
			);

			// Also verify LogicalLookup::fmt_sql on lookup expressions.
			if !input.starts_with("DEFINE ")
				&& let Ok(logical) = parser::logical_expr_with_settings(input, settings, true)
			{
				let logical_sql = logical.to_sql();
				assert_eq!(
					logical_sql, expected_sql,
					"unexpected LogicalExpr::to_sql() for `{input}`"
				);
				let reparsed_logical =
					parser::logical_expr_with_settings(&logical_sql, settings, true)
						.unwrap_or_else(|e| {
							panic!("failed to re-parse logical `{logical_sql}`: {e}")
						});
				assert_eq!(
					reparsed_logical, logical,
					"LogicalExpr mismatch after to_sql() round-trip for `{input}`"
				);
				let logical_pretty = logical.to_sql_pretty();
				let reparsed_logical_pretty =
					parser::logical_expr_with_settings(&logical_pretty, settings, true)
						.unwrap_or_else(|e| {
							panic!("failed to re-parse logical pretty `{logical_pretty}`: {e}")
						});
				assert_eq!(
					reparsed_logical_pretty, logical,
					"LogicalExpr mismatch after to_sql_pretty() round-trip for `{input}`"
				);
			}
		}
	}

	#[test]
	fn programmatic_lookup_clauses_never_use_short_form() {
		let base = Lookup {
			kind: LookupKind::Graph(Dir::Out),
			what: vec![LookupSubject::Table {
				table: TableName::new("likes"),
				referencing_field: None,
			}],
			..Lookup::default()
		};
		assert_eq!(base.to_sql(), "->likes");

		let one = Expr::Literal(Literal::Integer(1));
		let idiom = Idiom::field("x");

		let with_expr = Lookup {
			expr: Some(Fields::Select(vec![Field::All])),
			..base.clone()
		};
		assert_eq!(with_expr.to_sql(), "->(SELECT * FROM likes)");

		let with_only = Lookup {
			only: true,
			..base.clone()
		};
		assert_eq!(with_only.to_sql(), "->(likes)");

		let with_cond = Lookup {
			cond: Some(Cond(Expr::Literal(Literal::Bool(true)))),
			..base.clone()
		};
		assert_eq!(with_cond.to_sql(), "->(likes WHERE true)");

		let with_split = Lookup {
			split: Some(Splits(vec![Split(idiom.clone())])),
			..base.clone()
		};
		assert_eq!(with_split.to_sql(), "->(likes SPLIT ON x)");

		let with_group = Lookup {
			group: Some(Groups(vec![Group(idiom.clone())])),
			..base.clone()
		};
		assert_eq!(with_group.to_sql(), "->(likes GROUP BY x)");

		let with_order = Lookup {
			order: Some(Ordering::Random),
			..base.clone()
		};
		assert_eq!(with_order.to_sql(), "->(likes ORDER BY RAND())");

		let with_limit = Lookup {
			limit: Some(Limit(one.clone())),
			..base.clone()
		};
		assert_eq!(with_limit.to_sql(), "->(likes LIMIT 1)");

		let with_start = Lookup {
			start: Some(Start(one)),
			..base.clone()
		};
		assert_eq!(with_start.to_sql(), "->(likes START 1)");

		let with_alias = Lookup {
			alias: Some(idiom),
			..base
		};
		assert_eq!(with_alias.to_sql(), "->(likes AS x)");
	}
}
