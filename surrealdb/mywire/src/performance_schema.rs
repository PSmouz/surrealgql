//! `UPDATE` of the Performance Schema setup tables.
//!
//! The server answers `@@performance_schema` as `OFF`. A MySQL server with the Performance Schema
//! off still has its tables, and `setup_instruments` and `setup_consumers` hold no rows, so an
//! `UPDATE` of either matches nothing: it succeeds with no row affected, and the only thing it can
//! fail on is what MySQL refuses before it reads a row, a column the table does not have. The
//! statement is answered here as that server answers it. Nothing is stored, so a later read of the
//! tables can never disagree with an earlier update.
//!
//! The tables are server-wide, so only a root-level session that may edit can update them; any
//! other session is refused with the privilege error MySQL gives before it reads a column.
//!
//! The check reads every column the statement names (the assignments, the `WHERE` clause and the
//! `ORDER BY`), and it admits only the expressions whose columns it can read: a literal, a column,
//! an operator, `IN`, `BETWEEN` and the `IS` tests. Anything else, a function call or a subquery,
//! is refused as not supported, so that no statement MySQL would reject is answered as a success.

use surrealdb_mysql::ast::expr::{ColumnRef, Expr};
use surrealdb_mysql::ast::stmt::{Statement, TableRef, UpdateStmt};

use crate::msg::ErrPacket;

/// The database of the tables this module answers for.
const DATABASE: &str = "performance_schema";

/// The columns of `performance_schema.setup_instruments`.
const SETUP_INSTRUMENTS: &[&str] =
	&["NAME", "ENABLED", "TIMED", "PROPERTIES", "FLAGS", "VOLATILITY", "DOCUMENTATION"];

/// The columns of `performance_schema.setup_consumers`.
const SETUP_CONSUMERS: &[&str] = &["NAME", "ENABLED"];

/// How a statement refers to the table it updates, and the columns the table has.
struct Target<'a> {
	table: &'a str,
	alias: Option<&'a str>,
	columns: &'static [&'static str],
}

/// The part of a statement a column is read in, which MySQL names in its error.
#[derive(Clone, Copy)]
enum Place {
	FieldList,
	WhereClause,
	OrderClause,
}

impl Place {
	fn as_str(self) -> &'static str {
		match self {
			Self::FieldList => "field list",
			Self::WhereClause => "where clause",
			Self::OrderClause => "order clause",
		}
	}
}

/// Who sends the statement, for the privilege check and the text of its refusal.
pub(crate) struct Requester<'a> {
	/// The user name the session authenticated as.
	pub user: &'a str,
	/// The address the connection came from.
	pub host: &'a str,
	/// Whether the session may change server-wide settings.
	pub may_update: bool,
}

/// The answer to `sql` when it is an `UPDATE` of `performance_schema.setup_instruments` or
/// `performance_schema.setup_consumers`: `Ok` for the success of a statement that matches no row,
/// or the refusal. `None` when `sql` is anything else, which the caller answers as it does any
/// statement.
pub(crate) fn setup_update(sql: &str, requester: &Requester<'_>) -> Option<Result<(), ErrPacket>> {
	let statements = surrealdb_mysql::parse_statements(sql).ok()?;
	let [Statement::Update(update)] = statements.as_slice() else {
		return None;
	};
	let target = target_of(update)?;
	if !requester.may_update {
		return Some(Err(ErrPacket::general(
			1142,
			b"42000",
			format!(
				"UPDATE command denied to user '{}'@'{}' for table '{}'",
				requester.user, requester.host, target.table
			),
		)));
	}
	Some(check(update, &target))
}

/// The table `update` changes when it is one of the setup tables.
fn target_of(update: &UpdateStmt) -> Option<Target<'_>> {
	let TableRef::Table {
		name,
		alias,
		..
	} = &update.table
	else {
		return None;
	};
	let [database, table] = name.parts.as_slice() else {
		return None;
	};
	if !database.eq_ignore_ascii_case(DATABASE) {
		return None;
	}
	let columns = if table.eq_ignore_ascii_case("setup_instruments") {
		SETUP_INSTRUMENTS
	} else if table.eq_ignore_ascii_case("setup_consumers") {
		SETUP_CONSUMERS
	} else {
		return None;
	};
	Some(Target {
		table,
		alias: alias.as_deref(),
		columns,
	})
}

fn check(update: &UpdateStmt, target: &Target<'_>) -> Result<(), ErrPacket> {
	for (column, value) in &update.assignments {
		if !has_column(target, column) {
			return Err(unknown_column(column, Place::FieldList));
		}
		check_expr(value, target, Place::FieldList)?;
	}
	if let Some(condition) = &update.where_clause {
		check_expr(condition, target, Place::WhereClause)?;
	}
	for order in &update.order_by {
		check_expr(&order.expr, target, Place::OrderClause)?;
	}
	if update.limit.as_ref().is_some_and(|limit| !matches!(limit, Expr::Literal(..))) {
		return Err(not_supported());
	}
	Ok(())
}

fn has_column(target: &Target<'_>, column: &str) -> bool {
	target.columns.iter().any(|known| known.eq_ignore_ascii_case(column))
}

fn unknown_column(column: &str, place: Place) -> ErrPacket {
	ErrPacket::general(1054, b"42S22", format!("Unknown column '{column}' in '{}'", place.as_str()))
}

fn not_supported() -> ErrPacket {
	ErrPacket::general(
		1235,
		b"42000",
		"This version of MySQL doesn't yet support this form of an expression in an UPDATE of a \
		 Performance Schema table",
	)
}

fn check_expr(expr: &Expr, target: &Target<'_>, place: Place) -> Result<(), ErrPacket> {
	match expr {
		Expr::Literal(..) | Expr::UserVar(..) => Ok(()),
		Expr::ColumnRef(column) => check_column(column, target, place),
		Expr::UnaryOp {
			expr,
			..
		}
		| Expr::IsNull {
			expr,
			..
		}
		| Expr::IsTruthValue {
			expr,
			..
		} => check_expr(expr, target, place),
		Expr::BinaryOp {
			left,
			right,
			..
		} => {
			check_expr(left, target, place)?;
			check_expr(right, target, place)
		}
		Expr::InList {
			expr,
			list,
			..
		} => {
			check_expr(expr, target, place)?;
			list.iter().try_for_each(|item| check_expr(item, target, place))
		}
		Expr::Between {
			expr,
			low,
			high,
			..
		} => {
			check_expr(expr, target, place)?;
			check_expr(low, target, place)?;
			check_expr(high, target, place)
		}
		Expr::SystemVar {
			..
		}
		| Expr::Param(..)
		| Expr::FunctionCall {
			..
		}
		| Expr::Cast {
			..
		}
		| Expr::Case {
			..
		}
		| Expr::InSubquery {
			..
		}
		| Expr::Quantified {
			..
		}
		| Expr::Exists {
			..
		}
		| Expr::Subquery {
			..
		}
		| Expr::Collate {
			..
		}
		| Expr::Interval {
			..
		}
		| Expr::MatchAgainst {
			..
		} => Err(not_supported()),
	}
}

/// A column reference is `column`, `table.column` or `database.table.column`, and the table is
/// named by its alias when the statement gives one.
fn check_column(column: &ColumnRef, target: &Target<'_>, place: Place) -> Result<(), ErrPacket> {
	let written = column.fields.join(".");
	let (qualifier, name) = match column.fields.as_slice() {
		[name] => (&[][..], name),
		[qualifier @ .., name] if qualifier.len() <= 2 => (qualifier, name),
		_ => return Err(unknown_column(&written, place)),
	};
	let names_target = match (qualifier, target.alias) {
		([], _) => true,
		([table], Some(alias)) => table == alias,
		([table], None) => table.eq_ignore_ascii_case(target.table),
		([database, table], None) => {
			database.eq_ignore_ascii_case(DATABASE) && table.eq_ignore_ascii_case(target.table)
		}
		_ => false,
	};
	if names_target && has_column(target, name) {
		Ok(())
	} else {
		Err(unknown_column(&written, place))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const EDITOR: Requester<'static> = Requester {
		user: "root",
		host: "127.0.0.1",
		may_update: true,
	};

	fn answer(sql: &str) -> Option<Result<(), (u16, String)>> {
		setup_update(sql, &EDITOR).map(|result| result.map_err(|e| (e.error_code, e.error_message)))
	}

	#[test]
	fn a_requester_that_may_not_change_server_settings_is_denied_before_a_column_is_read() {
		let reader = Requester {
			user: "reader",
			host: "10.0.0.7",
			may_update: false,
		};
		for sql in [
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES'",
			"UPDATE performance_schema.setup_consumers SET nope = 'YES'",
		] {
			let denied = setup_update(sql, &reader).expect("answered").expect_err("denied");
			assert_eq!(
				(denied.error_code, denied.sql_state, denied.error_message.as_str()),
				(
					1142,
					*b"42000",
					"UPDATE command denied to user 'reader'@'10.0.0.7' for table 'setup_consumers'"
				),
				"{sql}"
			);
		}
		let spelled =
			setup_update("UPDATE PERFORMANCE_SCHEMA.Setup_Instruments SET ENABLED = 'NO'", &reader)
				.expect("answered")
				.expect_err("denied");
		assert!(spelled.error_message.ends_with("for table 'Setup_Instruments'"), "{spelled:?}");
		assert!(setup_update("UPDATE t SET a = 1", &reader).is_none());
	}

	#[test]
	fn the_updates_of_the_setup_tables_succeed_with_nothing_to_change() {
		for sql in [
			"UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' \
			 WHERE NAME = 'transaction'",
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
			 WHERE NAME LIKE 'events_transactions%'",
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
			 WHERE NAME LIKE 'events_transactions%' ORDER BY NAME",
			"update PERFORMANCE_SCHEMA.Setup_Consumers set enabled = 'NO'",
			"UPDATE performance_schema.setup_instruments SET name = 'x' WHERE name = 'y'",
			"UPDATE performance_schema.setup_instruments i SET ENABLED = 'YES' WHERE i.NAME = 'x'",
		] {
			assert_eq!(answer(sql), Some(Ok(())), "{sql}");
		}
	}

	#[test]
	fn a_column_the_table_does_not_have_is_refused_as_mysql_refuses_it() {
		assert_eq!(
			answer("UPDATE performance_schema.setup_instruments SET nope = 'YES'"),
			Some(Err((1054, "Unknown column 'nope' in 'field list'".to_string())))
		);
		assert_eq!(
			answer(
				"UPDATE performance_schema.setup_instruments SET ENABLED = 'YES' WHERE nope = 1"
			),
			Some(Err((1054, "Unknown column 'nope' in 'where clause'".to_string())))
		);
		assert_eq!(
			answer("UPDATE performance_schema.setup_consumers SET TIMED = 'YES'"),
			Some(Err((1054, "Unknown column 'TIMED' in 'field list'".to_string())))
		);
		assert_eq!(
			answer("UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' ORDER BY nope"),
			Some(Err((1054, "Unknown column 'nope' in 'order clause'".to_string())))
		);
		assert_eq!(
			answer(
				"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
				 WHERE other.NAME = 'x'"
			),
			Some(Err((1054, "Unknown column 'other.NAME' in 'where clause'".to_string())))
		);
	}

	#[test]
	fn a_qualified_column_names_the_table_the_statement_names() {
		for sql in [
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
			 WHERE setup_consumers.NAME = 'x'",
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
			 WHERE performance_schema.setup_consumers.NAME = 'x'",
		] {
			assert_eq!(answer(sql), Some(Ok(())), "{sql}");
		}
	}

	#[test]
	fn an_expression_whose_columns_cannot_be_read_is_refused_not_accepted() {
		for sql in [
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' \
			 WHERE NAME IN (SELECT 1)",
			"UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' WHERE LOWER(NAME) = 'x'",
			"UPDATE performance_schema.setup_consumers SET ENABLED = CONCAT('Y', 'ES')",
		] {
			assert_eq!(
				answer(sql).map(|answer| answer.map_err(|(code, _)| code)),
				Some(Err(1235)),
				"{sql}"
			);
		}
	}

	#[test]
	fn any_other_statement_is_not_answered_here() {
		for sql in [
			"SELECT 1",
			"UPDATE t SET a = 1",
			"UPDATE performance_schema.threads SET INSTRUMENTED = 'NO'",
			"UPDATE performance_schema.setup_actors SET ENABLED = 'YES'",
			"UPDATE other.setup_instruments SET ENABLED = 'YES'",
			"UPDATE setup_instruments SET ENABLED = 'YES'",
			"UPDATE performance_schema.setup_instruments SET ENABLED = 'YES'; SELECT 1",
			"DELETE FROM performance_schema.setup_instruments",
		] {
			assert!(setup_update(sql, &EDITOR).is_none(), "{sql}");
		}
	}
}
