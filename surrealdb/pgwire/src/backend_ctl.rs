//! Whole-statement `SELECT [pg_catalog.]pg_cancel_backend(pid)` and
//! `SELECT [pg_catalog.]pg_terminate_backend(pid)` interception.
//!
//! These functions signal live listener sessions (tripping their [`CancelHandle`] or closing
//! their connection with SQLSTATE `57P01`), so they must be handled in `pgwire` where the
//! [`BackendRegistry`] lives.

use surrealdb_iam::{Auth, Level};
use surrealdb_pgsql::ast::expr::Expr;
use surrealdb_pgsql::ast::literal::Literal;
use surrealdb_pgsql::ast::op::UnaryOperator;
use surrealdb_pgsql::ast::stmt::{ResTarget, SelectStmt, Statement};
use surrealdb_types::{Number, Value, Variables, positional_param_name};

use super::error::PgError;
use super::typing::{PgColumn, PgType};

/// Whether a session may cancel or terminate the backend that authenticated as `target`.
///
/// `active` is the caller's identity as it runs now (narrowed by `SET ROLE`), `base` the one it
/// authenticated as. A caller whose active identity holds the owner role may signal a backend
/// whose authenticated level lies inside its own: a root owner any backend, a namespace owner
/// the backends of its namespace and of its databases, a database owner the backends of its
/// database. Any other caller may signal only the backends of its own user, which is the same
/// user id at the same level. A backend that has not finished authenticating (`target` is
/// `None`) has no level, so only a root owner may signal it.
pub(crate) fn may_signal(active: &Auth, base: &Auth, target: Option<&Auth>) -> bool {
	if active.has_owner_role() {
		return match target {
			Some(target) => level_contains(active.level(), target.level()),
			None => matches!(active.level(), Level::Root),
		};
	}
	target.is_some_and(|target| {
		!matches!(base.level(), Level::No)
			&& base.id() == target.id()
			&& base.level() == target.level()
	})
}

/// Whether `inner` is `outer` or a level nested inside it.
fn level_contains(outer: &Level, inner: &Level) -> bool {
	match (outer, inner) {
		(Level::Root, _) => true,
		(Level::Namespace(ns), Level::Namespace(n))
		| (Level::Namespace(ns), Level::Database(n, _))
		| (Level::Namespace(ns), Level::Record(n, _, _)) => ns == n,
		(Level::Database(ns, db), Level::Database(n, d))
		| (Level::Database(ns, db), Level::Record(n, d, _)) => ns == n && db == d,
		_ => false,
	}
}

/// Whether the call cancels the active query or terminates the whole backend session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackendCtlKind {
	Cancel,
	Terminate,
}

/// The integer `pid` argument to `pg_cancel_backend` / `pg_terminate_backend`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PidArg {
	Literal(i32),
	Null,
	/// `$n`, 1-based.
	Param(usize),
}

/// A whole-statement call of `SELECT [pg_catalog.]pg_{cancel,terminate}_backend(pid)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BackendCtlCall {
	pub(crate) kind: BackendCtlKind,
	pub(crate) pid: PidArg,
	/// Result column label (`"pg_cancel_backend"` / `"pg_terminate_backend"` or explicit alias).
	pub(crate) column: String,
}

impl BackendCtlCall {
	/// Highest `$n` referenced by the call, or zero.
	pub(crate) fn param_count(&self) -> usize {
		match self.pid {
			PidArg::Param(n) => n,
			PidArg::Literal(_) | PidArg::Null => 0,
		}
	}

	/// Parameter OIDs for `ParameterDescription` (`int4` = 23).
	pub(crate) fn parameter_oids(&self, declared: &[i32]) -> Result<Vec<i32>, PgError> {
		let count = self.param_count();
		if count == 0 {
			return Ok(Vec::new());
		}
		crate::conn::check_param_count(count)?;
		let mut oids = vec![0i32; count];
		for (i, slot) in oids.iter_mut().enumerate() {
			if let Some(&oid) = declared.get(i)
				&& oid != 0
			{
				*slot = oid;
			}
		}
		if let PidArg::Param(n) = self.pid
			&& let Some(slot) = oids.get_mut(n - 1)
			&& *slot == 0
		{
			*slot = 23;
		}
		Ok(oids)
	}

	/// Result column description (`bool`).
	pub(crate) fn columns(&self) -> Vec<PgColumn> {
		vec![PgColumn {
			typmod: -1,
			name: self.column.clone(),
			ty: PgType::Bool,
		}]
	}

	/// Resolve the bound `pid` argument (`None` means SQL `NULL`).
	pub(crate) fn resolve_pid(&self, vars: &Variables) -> Result<Option<i32>, PgError> {
		match self.pid {
			PidArg::Literal(pid) => Ok(Some(pid)),
			PidArg::Null => Ok(None),
			PidArg::Param(n) => {
				let key = positional_param_name(n);
				match vars.get(&key) {
					None | Some(Value::None | Value::Null) => Ok(None),
					Some(Value::Number(Number::Int(i))) => {
						i32::try_from(*i).map(Some).map_err(|_| {
							PgError::new("22003", "value is out of range for type integer")
						})
					}
					Some(Value::String(s)) => s.trim().parse::<i32>().map(Some).map_err(|_| {
						PgError::invalid_text(format!(
							"invalid input syntax for type integer: \"{s}\""
						))
					}),
					Some(_) => Err(PgError::invalid_text("invalid input syntax for type integer")),
				}
			}
		}
	}
}

fn unwrap_cast(mut expr: &Expr) -> &Expr {
	while let Expr::TypeCast {
		expr: inner,
		..
	} = expr
	{
		expr = inner;
	}
	expr
}

fn extract_pid_arg(expr: &Expr) -> Option<PidArg> {
	let unwrapped = unwrap_cast(expr);
	if let Expr::Literal {
		lit: Literal::Integer(n),
		..
	} = unwrapped
	{
		i32::try_from(*n).ok().map(PidArg::Literal)
	} else if let Expr::UnaryOp {
		op: UnaryOperator::Minus,
		expr: inner,
		..
	} = unwrapped
	{
		if let Expr::Literal {
			lit: Literal::Integer(n),
			..
		} = unwrap_cast(inner)
		{
			n.checked_neg().and_then(|v| i32::try_from(v).ok()).map(PidArg::Literal)
		} else {
			None
		}
	} else if let Expr::Literal {
		lit: Literal::Null,
		..
	} = unwrapped
	{
		Some(PidArg::Null)
	} else if let Expr::Param {
		id,
		..
	} = unwrapped
		&& *id >= 1
	{
		Some(PidArg::Param(*id as usize))
	} else {
		None
	}
}

/// Recognise a standalone `SELECT [pg_catalog.]pg_{cancel,terminate}_backend(pid) [AS alias]`
/// statement whose argument is an integer literal, `NULL`, or a positional parameter.
pub(crate) fn parse_call(sql: &str) -> Option<BackendCtlCall> {
	let has_kw = sql.as_bytes().windows(17).any(|w| w.eq_ignore_ascii_case(b"pg_cancel_backend"))
		|| sql.as_bytes().windows(20).any(|w| w.eq_ignore_ascii_case(b"pg_terminate_backend"));
	if !has_kw {
		return None;
	}
	let stmts = surrealdb_pgsql::parse_statements(sql).ok()?;
	let [Statement::Select(select)] = stmts.as_slice() else {
		return None;
	};
	let SelectStmt {
		with: None,
		distinct: None,
		targets,
		from,
		where_clause: None,
		group_by,
		having: None,
		window,
		order_by,
		limit: None,
		offset: None,
		locking,
		set_op: None,
		group: None,
		..
	} = select.as_ref()
	else {
		return None;
	};
	if !from.is_empty()
		|| !group_by.is_empty()
		|| !window.is_empty()
		|| !order_by.is_empty()
		|| !locking.is_empty()
	{
		return None;
	}
	let [
		ResTarget {
			expr,
			alias,
			..
		},
	] = targets.as_slice()
	else {
		return None;
	};
	let Expr::FunctionCall {
		name,
		args,
		distinct: false,
		filter: None,
		over: None,
		order_by,
		..
	} = expr
	else {
		return None;
	};
	if !order_by.is_empty() || args.len() != 1 {
		return None;
	}
	let fn_name = match name.parts.as_slice() {
		[f] => f.as_str(),
		[schema, f] if schema.eq_ignore_ascii_case("pg_catalog") => f.as_str(),
		_ => return None,
	};
	let (kind, default_col) = if fn_name.eq_ignore_ascii_case("pg_cancel_backend") {
		(BackendCtlKind::Cancel, "pg_cancel_backend")
	} else if fn_name.eq_ignore_ascii_case("pg_terminate_backend") {
		(BackendCtlKind::Terminate, "pg_terminate_backend")
	} else {
		return None;
	};
	let pid = extract_pid_arg(&args[0])?;
	Some(BackendCtlCall {
		kind,
		pid,
		column: alias.clone().unwrap_or_else(|| default_col.to_owned()),
	})
}

#[cfg(test)]
mod tests {
	use surrealdb_iam::{Actor, Role};

	use super::*;

	fn auth(id: &str, role: Role, level: Level) -> Auth {
		Auth::new(Actor::new(id.to_owned(), vec![role], level))
	}

	fn db(ns: &str, db: &str) -> Level {
		Level::Database(ns.to_owned(), db.to_owned())
	}

	#[test]
	fn owners_signal_only_backends_inside_their_level() {
		let root = auth("root", Role::Owner, Level::Root);
		let ns_owner = auth("nso", Role::Owner, Level::Namespace("t".into()));
		let db_owner = auth("carol", Role::Owner, db("other", "o"));
		let in_t = auth("bob", Role::Editor, db("t", "t"));
		let rec = Auth::for_record("user:1".into(), "t", "t", "jwt");

		for target in [&root, &ns_owner, &db_owner, &in_t, &rec] {
			assert!(may_signal(&root, &root, Some(target)));
		}
		assert!(may_signal(&root, &root, None));

		assert!(!may_signal(&db_owner, &db_owner, Some(&root)), "db owner signalled root");
		assert!(!may_signal(&db_owner, &db_owner, Some(&in_t)), "db owner left its database");
		assert!(!may_signal(&db_owner, &db_owner, None));
		assert!(may_signal(&db_owner, &db_owner, Some(&db_owner)));

		assert!(may_signal(&ns_owner, &ns_owner, Some(&in_t)));
		assert!(may_signal(&ns_owner, &ns_owner, Some(&rec)));
		assert!(!may_signal(&ns_owner, &ns_owner, Some(&root)));
		assert!(!may_signal(&ns_owner, &ns_owner, Some(&db_owner)));
	}

	#[test]
	fn other_users_signal_only_their_own_backends() {
		let bob = auth("bob", Role::Editor, db("t", "t"));
		let bob_elsewhere = auth("bob", Role::Editor, db("t", "u"));
		let vic = auth("vic", Role::Viewer, db("t", "t"));
		let root = auth("root", Role::Owner, Level::Root);

		assert!(may_signal(&bob, &bob, Some(&bob)));
		assert!(!may_signal(&bob, &bob, Some(&bob_elsewhere)), "same name at another level");
		assert!(!may_signal(&vic, &vic, Some(&bob)));
		assert!(!may_signal(&vic, &vic, Some(&root)));
		assert!(!may_signal(&bob, &bob, None));

		// An owner narrowed by `SET ROLE viewer` is no longer an owner, but still its own user.
		let narrowed = auth("root", Role::Viewer, Level::Root);
		assert!(!may_signal(&narrowed, &root, Some(&bob)));
		assert!(may_signal(&narrowed, &root, Some(&root)));
	}

	#[test]
	fn a_parameter_index_beyond_the_limit_is_refused_before_anything_is_sized() {
		let call = parse_call("SELECT pg_cancel_backend($4294967295)").unwrap();
		let err = call.parameter_oids(&[]).unwrap_err();
		assert_eq!(err.code, "08P01");
		let call = parse_call("SELECT pg_cancel_backend($40000)").unwrap();
		assert_eq!(call.parameter_oids(&[]).unwrap_err().code, "08P01");
		let call = parse_call("SELECT pg_cancel_backend($32767)").unwrap();
		assert_eq!(call.parameter_oids(&[]).unwrap().len(), 32767);
	}

	#[test]
	fn parses_backend_control_calls() {
		let c = parse_call("SELECT pg_cancel_backend(42)").unwrap();
		assert_eq!(c.kind, BackendCtlKind::Cancel);
		assert_eq!(c.pid, PidArg::Literal(42));
		assert_eq!(c.column, "pg_cancel_backend");

		let t = parse_call("SELECT pg_catalog.pg_terminate_backend($1::int4) AS killed;").unwrap();
		assert_eq!(t.kind, BackendCtlKind::Terminate);
		assert_eq!(t.pid, PidArg::Param(1));
		assert_eq!(t.column, "killed");
		assert_eq!(t.parameter_oids(&[]).unwrap(), vec![23]);
	}

	#[test]
	fn skips_compound_or_table_queries() {
		for sql in [
			"SELECT pg_cancel_backend(pid) FROM pg_stat_activity",
			"SELECT pg_terminate_backend(1), 2",
			"SELECT pg_cancel_backend(1) UNION SELECT false",
		] {
			assert!(parse_call(sql).is_none(), "{sql}");
		}
	}
}
