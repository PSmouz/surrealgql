//! When a statement gives its transaction a snapshot.
//!
//! PostgreSQL refuses `SET TRANSACTION ISOLATION LEVEL`, a return to `READ WRITE` and
//! `[NOT] DEFERRABLE` once the transaction "has run a query" (25001), and what it means by that is
//! that the transaction has taken its snapshot. Statements take it at different points of their
//! life, and some never take it, so the connection cannot tell "a query has run" from the
//! protocol message it is handling: a `SELECT` answered by the connection itself (an advisory
//! lock function, `EXPLAIN EXECUTE`) takes the snapshot as one the engine runs does, and a
//! `SET` that the engine never sees does not.
//!
//! This module is the one place that decides it. A statement is classified into a [`Snapshot`]
//! once, by [`Snapshot::of_control`] for a statement the connection answers itself and by
//! [`Snapshot::of_statements`] for the PostgreSQL text it parses, and every path that answers
//! a statement without the datastore records the outcome through [`Connection::note_snapshot`]
//! at the [`Stage`] it has reached. A statement that is run by the datastore needs no
//! classification: [`Connection::note_engine_use`] records it, and takes the snapshot with it
//! whatever the statement is.
//!
//! Two facts of the connection follow, and `BEGIN` alone clears them:
//!
//! - `txn_snapshot`: the transaction has its snapshot, which makes `SET TRANSACTION` refuse the
//!   isolation level, a return to read-write and `DEFERRABLE`, as PostgreSQL does;
//! - `txn_queried`: the datastore transaction has run a statement, after which it cannot be
//!   replaced to apply `SET TRANSACTION READ ONLY`. A statement that took the snapshot without the
//!   datastore (an advisory lock function, a Parse) leaves it clear, so the switch to read-only
//!   that PostgreSQL allows after any statement stays possible.
//!
//! The classes are those PostgreSQL 17 shows when a transaction block is opened, one statement
//! is taken through Parse, Bind and Execute (or sent as a simple query), and `SET TRANSACTION
//! ISOLATION LEVEL` follows.

use surrealdb_pgsql::ast::stmt::Statement as PgStatement;

use super::{Connection, Control};

/// When a statement gives its transaction a snapshot. The variants are ordered by how early
/// they take it, so the class of several statements is the greatest of theirs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Snapshot {
	/// Never: transaction control (`BEGIN`, `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`, `SET
	/// TRANSACTION`), `SET`, `SHOW`, `RESET`, and the empty statement.
	Never,
	/// When it runs, and not before: a utility statement such as `CREATE TABLE`, `COMMENT`,
	/// `PREPARE`, `EXECUTE`, `DEALLOCATE`, `ANALYZE` and `COPY`.
	WhenRun,
	/// When it is parsed, when a portal is bound to it and when it runs: a statement that
	/// PostgreSQL analyses against the snapshot, which is a `SELECT`, `INSERT`, `UPDATE`,
	/// `DELETE`, `EXPLAIN` and `CREATE MATERIALIZED VIEW`. The advisory lock functions are
	/// `SELECT`s, so they belong here.
	WhenAnalysed,
}

/// A point in the life of a statement at which its transaction may take its snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stage {
	/// A Parse, and a Bind to a statement that was parsed before.
	Prepare,
	/// The statement runs: it is a simple query, or an Execute.
	Run,
}

impl Snapshot {
	/// What a statement that is not read as PostgreSQL text is: text of another dialect. It takes
	/// the snapshot whenever it can, so the connection errs on the side of refusing a `SET
	/// TRANSACTION` that PostgreSQL would accept, never of letting one change a transaction that
	/// has run something.
	pub(super) const UNREAD: Self = Self::WhenAnalysed;

	/// The class of a statement the connection answers itself.
	pub(super) fn of_control(control: &Control) -> Self {
		match control {
			Control::Transaction(_)
			| Control::Set(_)
			| Control::SetConstraints {
				..
			}
			| Control::Show(_)
			| Control::Reset(_) => Self::Never,
			Control::Discard(_)
			| Control::Deallocate(_)
			| Control::Notify(crate::notify::NotifyOp::Listen(_))
			| Control::Notify(crate::notify::NotifyOp::Unlisten(_))
			| Control::Notify(crate::notify::NotifyOp::Notify {
				..
			})
			| Control::Cursor(crate::cursor::CursorOp::Close(_)) => Self::WhenRun,
			// A `SELECT` of a lock function, `set_config`, `pg_notify`, backend control,
			// cursor query operations, and the plan of a statement that PostgreSQL analyses.
			Control::Advisory(_)
			| Control::SetConfig(_)
			| Control::BackendCtl(_)
			| Control::Explain(_)
			| Control::Notify(crate::notify::NotifyOp::PgNotify {
				..
			})
			| Control::Cursor(crate::cursor::CursorOp::Declare {
				..
			})
			| Control::Cursor(crate::cursor::CursorOp::Fetch {
				..
			})
			| Control::Cursor(crate::cursor::CursorOp::Move {
				..
			}) => Self::WhenAnalysed,
		}
	}

	/// The class of the maintenance commands the connection answers itself, `ANALYZE` and
	/// `VACUUM`. `VACUUM` is refused inside a transaction block and in a string of several
	/// commands, so only `ANALYZE` reaches the snapshot.
	pub(super) fn of_maintenance() -> Self {
		Self::WhenRun
	}

	/// The class of a text of PostgreSQL statements.
	pub(super) fn of_statements(statements: &[PgStatement]) -> Self {
		statements.iter().map(Self::of_statement).max().unwrap_or(Self::Never)
	}

	/// The class of one PostgreSQL statement.
	pub(super) fn of_statement(statement: &PgStatement) -> Self {
		match statement {
			PgStatement::Select(_)
			| PgStatement::Insert(_)
			| PgStatement::Update(_)
			| PgStatement::Delete(_)
			| PgStatement::Explain(_)
			| PgStatement::CreateTableAs(_) => Self::WhenAnalysed,
			// `CREATE MATERIALIZED VIEW` is analysed as the `CREATE TABLE AS` it is; a plain view
			// is a utility statement.
			PgStatement::CreateView(view) if view.materialized.is_some() => Self::WhenAnalysed,
			PgStatement::Copy(_)
			| PgStatement::Truncate(_)
			| PgStatement::CreateTable(_)
			| PgStatement::CreateIndex(_)
			| PgStatement::CreateView(_)
			| PgStatement::RefreshMaterializedView(_)
			| PgStatement::AlterTable(_)
			| PgStatement::CreateSchema(_)
			| PgStatement::CreateDatabase(_)
			| PgStatement::DropDatabase(_)
			| PgStatement::CreateType(_)
			| PgStatement::AlterType(_)
			| PgStatement::CreateDomain(_)
			| PgStatement::CreateSequence(_)
			| PgStatement::AlterSequence(_)
			| PgStatement::AlterDomain(_)
			| PgStatement::CreateCompositeType(_)
			| PgStatement::CreateExtension(_)
			| PgStatement::Drop(_)
			| PgStatement::CommentOn(_)
			| PgStatement::Grant(_)
			| PgStatement::Revoke(_)
			| PgStatement::CreatePolicy(_)
			| PgStatement::AlterPolicy(_)
			| PgStatement::DropPolicy(_)
			| PgStatement::CreateRole(_)
			| PgStatement::AlterRole(_)
			| PgStatement::DropRole(_)
			| PgStatement::Do(_)
			| PgStatement::AlterIndex(_)
			| PgStatement::Prepare(_)
			| PgStatement::Execute(_)
			| PgStatement::Deallocate(_)
			| PgStatement::Discard(_)
			| PgStatement::CreatePropertyGraph(_)
			| PgStatement::DropPropertyGraph(_)
			| PgStatement::Unsupported(_) => Self::WhenRun,
			PgStatement::Transaction(_)
			| PgStatement::Set(_)
			| PgStatement::Show(_)
			| PgStatement::Reset(_)
			| PgStatement::Empty => Self::Never,
		}
	}

	/// Whether the transaction has its snapshot once a statement of this class has reached
	/// `stage`.
	pub(super) fn is_taken_at(self, stage: Stage) -> bool {
		match (self, stage) {
			(Self::Never, _) => false,
			(Self::WhenRun, Stage::Prepare) => false,
			(Self::WhenRun, Stage::Run) | (Self::WhenAnalysed, _) => true,
		}
	}
}

impl Connection {
	/// Record that a statement of class `snapshot` has reached `stage` in the open
	/// transaction, which settles whether `SET TRANSACTION` can still change its isolation
	/// level, its write mode and `DEFERRABLE`. A path that answers a statement without the
	/// datastore calls this once per stage it passes; the class is decided by [`Snapshot`]
	/// alone.
	pub(super) fn note_snapshot(&mut self, snapshot: Snapshot, stage: Stage) {
		if snapshot.is_taken_at(stage) {
			self.txn_snapshot = true;
		}
	}

	/// Record that a statement is run by the datastore in the open transaction, whatever the
	/// statement is: the datastore transaction has been used, and the transaction has its
	/// snapshot.
	pub(super) fn note_engine_use(&mut self) {
		self.txn_snapshot = true;
		self.txn_queried = true;
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_pgsql::parse_statements;

	use super::super::{Control, TxnOp};
	use super::{Snapshot, Stage};
	use crate::advisory;
	use crate::explain::ExplainExecute;

	fn of_sql(sql: &str) -> Snapshot {
		let statements = parse_statements(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
		Snapshot::of_statements(&statements)
	}

	#[test]
	fn statements_that_read_data_are_analysed_against_the_snapshot() {
		for sql in [
			"SELECT 1",
			"SELECT * FROM t",
			"SELECT pg_advisory_lock(1)",
			"INSERT INTO t (a) VALUES (1)",
			"UPDATE t SET a = 1",
			"DELETE FROM t",
			"EXPLAIN SELECT 1",
			"CREATE MATERIALIZED VIEW m AS SELECT 1 AS x",
		] {
			assert_eq!(of_sql(sql), Snapshot::WhenAnalysed, "{sql}");
		}
	}

	#[test]
	fn utility_statements_take_it_when_they_run() {
		for sql in [
			"CREATE TABLE t (a int)",
			"CREATE VIEW v AS SELECT 1 AS x",
			"CREATE INDEX i ON t (a)",
			"ALTER TABLE t ADD COLUMN b int",
			"DROP TABLE t",
			"TRUNCATE t",
			"COMMENT ON TABLE t IS 'x'",
			"PREPARE p AS SELECT 1",
			"EXECUTE p",
			"DEALLOCATE p",
			"DEALLOCATE ALL",
			"REFRESH MATERIALIZED VIEW m",
		] {
			assert_eq!(of_sql(sql), Snapshot::WhenRun, "{sql}");
		}
	}

	#[test]
	fn configuration_and_transaction_statements_never_take_it() {
		for sql in [
			"BEGIN",
			"COMMIT",
			"SAVEPOINT a",
			"RELEASE a",
			"SET application_name = 'x'",
			"SET LOCAL application_name = 'x'",
			"SHOW application_name",
			"RESET application_name",
			"",
			";",
		] {
			assert_eq!(of_sql(sql), Snapshot::Never, "{sql}");
		}
	}

	#[test]
	fn a_text_is_as_early_as_its_earliest_statement_and_an_unread_text_counts() {
		assert_eq!(of_sql("SET a = 1; SELECT 1"), Snapshot::WhenAnalysed);
		assert_eq!(of_sql("SET a = 1; CREATE TABLE t (a int)"), Snapshot::WhenRun);
		assert_eq!(Snapshot::of_statements(&[]), Snapshot::Never);
		assert!(Snapshot::UNREAD.is_taken_at(Stage::Prepare));
		assert!(Snapshot::UNREAD.is_taken_at(Stage::Run));
	}

	#[test]
	fn the_statements_the_connection_answers_itself_are_classified_as_the_statements_they_are() {
		let lock = advisory::parse_call("SELECT pg_advisory_lock(1)").expect("a lock call");
		assert_eq!(Snapshot::of_control(&Control::Advisory(lock)), Snapshot::WhenAnalysed);
		let explain = ExplainExecute::parse("EXPLAIN EXECUTE p").expect("an explain");
		assert_eq!(Snapshot::of_control(&Control::Explain(explain)), Snapshot::WhenAnalysed);
		assert_eq!(Snapshot::of_control(&Control::Show("x".into())), Snapshot::Never);
		assert_eq!(Snapshot::of_control(&Control::Reset("x".into())), Snapshot::Never);
		assert_eq!(Snapshot::of_control(&Control::Transaction(TxnOp::Commit)), Snapshot::Never);
		let set_transaction = TxnOp::SetTransaction {
			read_only: Some(true),
			isolation: None,
			deferrable: None,
		};
		assert_eq!(Snapshot::of_control(&Control::Transaction(set_transaction)), Snapshot::Never);
		assert_eq!(Snapshot::of_maintenance(), Snapshot::WhenRun);
	}

	#[test]
	fn the_snapshot_is_taken_at_the_stage_its_class_names() {
		assert!(!Snapshot::Never.is_taken_at(Stage::Prepare));
		assert!(!Snapshot::Never.is_taken_at(Stage::Run));
		assert!(!Snapshot::WhenRun.is_taken_at(Stage::Prepare));
		assert!(Snapshot::WhenRun.is_taken_at(Stage::Run));
		assert!(Snapshot::WhenAnalysed.is_taken_at(Stage::Prepare));
		assert!(Snapshot::WhenAnalysed.is_taken_at(Stage::Run));
	}
}
