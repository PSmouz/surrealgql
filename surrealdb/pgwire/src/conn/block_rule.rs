//! The commands PostgreSQL refuses to run inside a transaction block, and the one rule that
//! refuses them.
//!
//! PostgreSQL runs a command such as `VACUUM` or `CREATE DATABASE` only as the one command of a
//! request: inside `BEGIN ... COMMIT` it answers 25001 ("cannot run inside a transaction block"),
//! and so it does for the same command in a string of several commands, which a simple query runs
//! as one implicit transaction block. A command that is not refused there (`ANALYZE`, `CREATE
//! INDEX` without `CONCURRENTLY`) is not a [`Command`].
//!
//! This module is the one place that decides it. A text is read into the commands it holds by
//! [`commands`] (a statement the parser reads, through [`of_statement`], or `VACUUM`, which the
//! connection answers itself), [`Command::refusal`] is the rule, and every path that runs a
//! statement asks [`Connection::block_rule_refusal`], which applies it to a statement with whether
//! the transaction is a block or the statement one of several. A command PostgreSQL refuses in a
//! block that the connection runs is added by giving it a variant of [`Command`], its tag, and its
//! reading; no path needs to change.
//!
//! A command the parser does not read (`REINDEX`, `CLUSTER`, `ALTER SYSTEM`, `DISCARD ALL`,
//! `CREATE TABLESPACE`, `DROP INDEX CONCURRENTLY`) is a syntax error wherever it stands, so it
//! cannot run in a block, and it has no variant.

use surrealdb_pgsql::ast::stmt::{DiscardTarget, Statement as PgStatement};

use super::Connection;
use crate::error::PgError;
use crate::{maintenance, statements};

/// A command PostgreSQL refuses to run inside a transaction block.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Command {
	/// `VACUUM`, with any options and tables.
	Vacuum,
	/// `CREATE DATABASE`.
	CreateDatabase,
	/// `DROP DATABASE`, of the database `name`.
	DropDatabase {
		name: String,
	},
	/// `CREATE [UNIQUE] INDEX CONCURRENTLY`.
	CreateIndexConcurrently,
	/// `DISCARD ALL`.
	DiscardAll,
}

impl Command {
	/// The name the refusal calls the command by.
	fn tag(&self) -> &'static str {
		match self {
			Self::Vacuum => "VACUUM",
			Self::CreateDatabase => "CREATE DATABASE",
			Self::DropDatabase {
				..
			} => "DROP DATABASE",
			Self::CreateIndexConcurrently => "CREATE INDEX CONCURRENTLY",
			Self::DiscardAll => "DISCARD ALL",
		}
	}

	/// The rule: the refusal of this command when it is asked to run in a transaction block
	/// (`in_block`), which is an open `BEGIN` or a string of several commands.
	pub(super) fn refusal(&self, in_block: bool) -> Option<PgError> {
		in_block.then(|| {
			PgError::new("25001", format!("{} cannot run inside a transaction block", self.tag()))
		})
	}
}

/// The command a PostgreSQL statement is, and `None` for a statement that may run in a block.
pub(super) fn of_statement(statement: &PgStatement) -> Option<Command> {
	match statement {
		PgStatement::CreateDatabase(_) => Some(Command::CreateDatabase),
		PgStatement::DropDatabase(drop) => Some(Command::DropDatabase {
			name: drop.name.clone(),
		}),
		PgStatement::CreateIndex(index) if index.concurrently => {
			Some(Command::CreateIndexConcurrently)
		}
		PgStatement::Discard(discard) if matches!(discard.target, DiscardTarget::All) => {
			Some(Command::DiscardAll)
		}
		PgStatement::Discard(_)
		| PgStatement::CreateIndex(_)
		| PgStatement::Select(_)
		| PgStatement::Insert(_)
		| PgStatement::Update(_)
		| PgStatement::Delete(_)
		| PgStatement::Copy(_)
		| PgStatement::Truncate(_)
		| PgStatement::CreateTable(_)
		| PgStatement::CreateTableAs(_)
		| PgStatement::CreateView(_)
		| PgStatement::RefreshMaterializedView(_)
		| PgStatement::AlterTable(_)
		| PgStatement::CreateSchema(_)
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
		| PgStatement::Explain(_)
		| PgStatement::Prepare(_)
		| PgStatement::Execute(_)
		| PgStatement::Deallocate(_)
		| PgStatement::CreatePropertyGraph(_)
		| PgStatement::DropPropertyGraph(_)
		| PgStatement::Transaction(_)
		| PgStatement::Set(_)
		| PgStatement::Show(_)
		| PgStatement::Reset(_)
		| PgStatement::Unsupported(_)
		| PgStatement::Empty => None,
	}
}

/// The statements of `sql`, one statement as [`statements::split`] gives it, each as the command
/// it is and `None` for any other statement. The list is empty for a statement that is none of
/// them and does not open as one of the commands the parser reads, and for one the parser
/// refuses, which the engine refuses too: only a statement that opens as one is parsed, so the
/// cost of reading the rest of a long statement is not paid for the statements that are not
/// commands.
pub(super) fn commands(sql: &str) -> Vec<Option<Command>> {
	if maintenance::command_tag(sql) == Some("VACUUM") {
		return vec![Some(Command::Vacuum)];
	}
	if !statements::opens_blockless_command(sql) {
		return Vec::new();
	}
	let Ok(statements) = surrealdb_pgsql::parse_statements(sql) else {
		return Vec::new();
	};
	statements.iter().map(of_statement).collect()
}

impl Connection {
	/// The refusal of a command in `sql`, one statement as [`statements::split`] gives it, where
	/// PostgreSQL does not run one: inside a transaction block or in a string of several
	/// commands (25001), and the drop of the database the connection has open (55006). `None`
	/// for any other statement, and for a command that may run.
	///
	/// `sql` is run as a statement of a string of several commands when `multi_command`. What it
	/// holds is what the parser reads of it, whatever the length of the comments and whitespace
	/// in front of the command.
	pub(super) fn block_rule_refusal(&self, sql: &str, multi_command: bool) -> Option<PgError> {
		let commands = commands(sql);
		let in_block = multi_command || commands.len() > 1 || self.transaction.is_some();
		commands.iter().flatten().find_map(|command| {
			if let Some(refusal) = command.refusal(in_block) {
				return Some(refusal);
			}
			if let Command::DropDatabase {
				name,
			} = command && self.session.db.as_deref() == Some(name.as_str())
			{
				return Some(PgError::new("55006", "cannot drop the currently open database"));
			}
			None
		})
	}

	/// The refusal of a command in `sql`, a text of any number of statements that no split has
	/// read: the refusal of [`Self::block_rule_refusal`] for each of its statements, which are a
	/// string of several commands when they are more than one.
	pub(super) fn block_rule_text_refusal(
		&self,
		sql: &str,
		multi_command: bool,
	) -> Option<PgError> {
		let parts = statements::split(sql);
		let multi_command = multi_command || parts.len() > 1;
		parts.into_iter().find_map(|statement| self.block_rule_refusal(statement, multi_command))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn one(sql: &str) -> Option<Command> {
		let mut found = commands(sql);
		assert!(found.len() <= 1, "{sql}");
		found.pop().flatten()
	}

	#[test]
	fn a_command_is_told_from_the_statements_that_only_name_what_it_acts_on() {
		assert_eq!(one("CREATE DATABASE tests"), Some(Command::CreateDatabase));
		assert_eq!(
			one("  -- a comment\n create /* here */ database \"A-b\" ;"),
			Some(Command::CreateDatabase)
		);
		assert_eq!(
			one("drop database if exists Tests"),
			Some(Command::DropDatabase {
				name: "tests".to_owned()
			})
		);
		assert_eq!(
			one(r#"DROP DATABASE "Tests""#),
			Some(Command::DropDatabase {
				name: "Tests".to_owned()
			})
		);
		for sql in [
			"VACUUM",
			"vacuum;",
			"VACUUM ANALYZE t",
			"VACUUM (FULL, VERBOSE) public.t, \"u\" (a, b)",
			"-- c\nVACUUM t",
		] {
			assert_eq!(one(sql), Some(Command::Vacuum), "{sql}");
		}
		for sql in [
			"CREATE INDEX CONCURRENTLY i ON t (a)",
			"create unique index concurrently if not exists i on t (a)",
			"CREATE INDEX CONCURRENTLY ON t (a)",
			"/* a */ CREATE -- b\n INDEX CONCURRENTLY i ON t (a);",
		] {
			assert_eq!(one(sql), Some(Command::CreateIndexConcurrently), "{sql}");
		}
	}

	#[test]
	fn what_a_block_may_run_is_no_command() {
		for sql in [
			"SELECT 1",
			"ANALYZE",
			"ANALYZE t",
			"EXPLAIN ANALYZE SELECT 1",
			"DROP TABLE database",
			"CREATE TABLE database_t (id INT)",
			"CREATE INDEX database_idx ON database_t (id)",
			"CREATE UNIQUE INDEX i ON t (a)",
			"CREATE INDEX concurrently_idx ON t (a)",
			"DROP INDEX i",
			"REFRESH MATERIALIZED VIEW m",
			"CREATE DATABASE IF NOT EXISTS tests",
			"CREATE DATABASE",
			"",
		] {
			assert_eq!(one(sql), None, "{sql}");
		}
	}

	/// The rule is one function of the command and of whether it stands in a block, so every
	/// command is refused as every other is.
	#[test]
	fn every_command_is_refused_in_a_block_and_none_outside_one() {
		let all = [
			Command::Vacuum,
			Command::CreateDatabase,
			Command::DropDatabase {
				name: "d".to_owned(),
			},
			Command::CreateIndexConcurrently,
		];
		for command in &all {
			assert!(command.refusal(false).is_none(), "{}", command.tag());
			let refusal = command.refusal(true).expect("refused in a block");
			assert_eq!(
				refusal.to_string(),
				format!("25001: {} cannot run inside a transaction block", command.tag())
			);
		}
	}

	/// What the connection reads of a database command does not depend on how long the comments
	/// and whitespace before and inside it are, which no scan of a fixed number of characters
	/// may decide: a command is read through a comment of a megabyte as through none, in a time
	/// that a scan which looks again from each position of the comment does not keep to.
	#[test]
	fn a_command_is_read_through_comments_of_any_length() {
		let started = std::time::Instant::now();
		for length in [0, 1, 127, 128, 129, 200, 10_000, 1 << 20] {
			let block = format!("/*{}*/", "x".repeat(length));
			let nested = format!("/*{}/*{}*/{}*/", "x".repeat(length), "y", "z".repeat(length));
			let line = format!("--{}\n", "x".repeat(length));
			let blanks = " ".repeat(length + 1);
			// A megabyte is tried in the one kind of comment that is read the most slowly.
			let pads: &[&String] = if length > 10_000 {
				&[&nested]
			} else {
				&[&block, &nested, &line, &blanks]
			};
			for pad in pads {
				for sql in [
					format!("{pad}DROP DATABASE IF EXISTS d"),
					format!("DROP{pad} DATABASE d"),
					format!("DROP /*a*/ {pad}DATABASE{pad} d {pad}"),
					format!("drop {pad}database {pad}\"d\""),
				] {
					let commands = commands(&sql);
					assert!(
						matches!(
							commands.as_slice(),
							[Some(Command::DropDatabase { name })] if name == "d"
						),
						"{length}: {:?}",
						sql.get(..40)
					);
				}
				let sql = format!("{pad}CREATE{pad}DATABASE{pad}d");
				assert!(
					matches!(commands(&sql).as_slice(), [Some(Command::CreateDatabase)]),
					"{length}"
				);
				let sql =
					format!("{pad}CREATE{pad}UNIQUE{pad}INDEX{pad}CONCURRENTLY{pad}i ON t (a)");
				assert!(
					matches!(commands(&sql).as_slice(), [Some(Command::CreateIndexConcurrently)]),
					"{length}"
				);
				// The statement that is no command is none however long its comments.
				let sql = format!("{pad}CREATE{pad}TABLE{pad}t (database int)");
				assert!(commands(&sql).is_empty(), "{length}");
			}
		}
		// A scan linear in the comment finishes in seconds even on a loaded runner, while one that
		// looks again from each position of a megabyte comment takes hours, so the bound only has
		// to separate the two and not to time the machine.
		assert!(started.elapsed() < std::time::Duration::from_secs(120), "{:?}", started.elapsed());
	}
}
