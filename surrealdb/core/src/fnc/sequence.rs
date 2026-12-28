use anyhow::Result;
use surrealdb_catalog::providers::DatabaseProvider;

use crate::ctx::FrozenContext;
use crate::dbs::Options;
use crate::expr::{Base, Error};
use crate::fnc::args::Optional;
use crate::iam::{Action, ResourceKind};
use crate::val::{Number, Value};

/// Return the next value for a given sequence and record it in session state.
pub async fn nextval((ctx, opt): (&FrozenContext, &Options), (seq,): (Value,)) -> Result<Value> {
	if let Value::String(s) = seq {
		let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
		let sequences = ctx.try_get_sequences()?;
		let txn = ctx.tx();
		// A sequence this transaction defined is drawn from through it, writing its window and
		// state into the transaction, which a statement's classification does not see: on a
		// transaction its caller owns, the draw holds the request's writer fence first, as a
		// write the classification sees would. The fence is taken by the lookup that serves the
		// draw through the transaction, so a definition another request makes meanwhile cannot
		// escape it. The arm is held until the draw ends.
		let writer = ctx.request_writer().cloned();
		let fence = move || writer.as_ref().map(|writer| writer.arm_late()).transpose();
		let next = crate::exec::vm::descriptor::object(sequences.next_user_sequence_id_fenced(
			Some(ctx),
			&txn,
			ns,
			db,
			&s,
			&fence,
		))
		.await?;
		if let Some(session_seqs) = ctx.sequence_session() {
			session_seqs.record_draw(&s, next);
		}
		Ok(next.into())
	} else {
		Err(anyhow::Error::new(Error::InvalidFunctionArguments {
			name: "sequence::nextval()".to_string(),
			message: "Expect a sequence name".to_string(),
		}))
	}
}

fn value_as_i64(fn_name: &str, v: &Value) -> Result<i64> {
	if let Value::Number(Number::Int(n)) = v {
		Ok(*n)
	} else if let Value::Number(Number::I32(n)) = v {
		Ok(i64::from(*n))
	} else if let Value::Number(Number::I16(n)) = v {
		Ok(i64::from(*n))
	} else if let Value::Number(Number::I8(n)) = v {
		Ok(i64::from(*n))
	} else if let Value::Number(Number::U32(n)) = v {
		Ok(i64::from(*n))
	} else if let Value::Number(Number::U16(n)) = v {
		Ok(i64::from(*n))
	} else if let Value::Number(Number::U8(n)) = v {
		Ok(i64::from(*n))
	} else {
		Err(anyhow::Error::new(Error::InvalidFunctionArguments {
			name: fn_name.to_string(),
			message: "Expected an integer sequence value".to_string(),
		}))
	}
}

/// Set a sequence's current value (`setval(seq, value [, is_called])`), matching PostgreSQL
/// semantics: when `is_called` is `true` (the default), the next `nextval` returns `value + 1`;
/// when `false`, the next `nextval` returns `value`. Returns `value`.
///
/// Repositioning a sequence can make it issue a value again, so it takes the authority that
/// redefining the sequence does: edit access to sequences of the database.
pub async fn setval(
	(ctx, opt): (&FrozenContext, &Options),
	(seq, val, Optional(is_called)): (Value, Value, Optional<bool>),
) -> Result<Value> {
	let Value::String(s) = seq else {
		return Err(anyhow::Error::new(Error::InvalidFunctionArguments {
			name: "sequence::setval()".to_string(),
			message: "Expect a sequence name".to_string(),
		}));
	};
	ctx.is_allowed(opt, Action::Edit, ResourceKind::Sequence, Base::Db)?;
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let sequences = ctx.try_get_sequences()?;
	let txn = ctx.tx();
	if val.is_none() {
		let start =
			crate::exec::vm::descriptor::object(sequences.restart_user_sequence(&txn, ns, db, &s))
				.await?;
		return Ok(start.into());
	}
	let value = value_as_i64("sequence::setval()", &val)?;
	let called = is_called.unwrap_or(true);
	let ret = crate::exec::vm::descriptor::object(
		sequences.set_user_sequence_value(&txn, ns, db, &s, value, called),
	)
	.await?;
	// As in PostgreSQL, only a value marked as issued becomes the session's `currval`; with
	// `is_called` false the session keeps whatever it last drew.
	if called && let Some(session_seqs) = ctx.sequence_session() {
		session_seqs.record_setval(&s, ret);
	}
	Ok(ret.into())
}

/// Advance a sequence so its next unissued value is at least `min_next`, leaving it unchanged if
/// it is already at or above `min_next`. Used by MySQL `ALTER TABLE ... AUTO_INCREMENT = N`. It
/// takes the authority [`setval`] does.
pub async fn advance_at_least(
	(ctx, opt): (&FrozenContext, &Options),
	(seq, min_val): (Value, Value),
) -> Result<Value> {
	let Value::String(s) = seq else {
		return Err(anyhow::Error::new(Error::InvalidFunctionArguments {
			name: "sequence::advance_at_least()".to_string(),
			message: "Expect a sequence name".to_string(),
		}));
	};
	let min_next = value_as_i64("sequence::advance_at_least()", &min_val)?;
	ctx.is_allowed(opt, Action::Edit, ResourceKind::Sequence, Base::Db)?;
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let sequences = ctx.try_get_sequences()?;
	let txn = ctx.tx();
	let next = crate::exec::vm::descriptor::object(
		sequences.advance_user_sequence_at_least(&txn, ns, db, &s, min_next),
	)
	.await?;
	Ok(next.into())
}

/// Return the value most recently obtained by `sequence::nextval` or `sequence::setval` for `seq`
/// in this session.
pub async fn currval((ctx, opt): (&FrozenContext, &Options), (seq,): (Value,)) -> Result<Value> {
	let Value::String(s) = seq else {
		return Err(anyhow::Error::new(Error::InvalidFunctionArguments {
			name: "sequence::currval()".to_string(),
			message: "Expect a sequence name".to_string(),
		}));
	};
	// Verify the sequence exists in the active database before reporting session state.
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let txn = ctx.tx();
	let _ = crate::exec::vm::descriptor::object(txn.get_db_sequence(ns, db, &s, None)).await?;
	match ctx.sequence_session().and_then(|ss| ss.currval(&s)) {
		Some(v) => Ok(v.into()),
		None => Err(anyhow::Error::new(crate::exec::Error::Thrown(format!(
			"currval of sequence \"{}\" is not yet defined in this session",
			s.as_str()
		)))),
	}
}

/// Return the `currval` of the sequence `sequence::nextval` was last called on in this session.
pub async fn lastval((ctx, _opt): (&FrozenContext, &Options), (): ()) -> Result<Value> {
	match ctx.sequence_session().and_then(|ss| ss.lastval()) {
		Some(v) => Ok(v.into()),
		None => Err(lastval_undefined()),
	}
}

/// Return the name of the sequence `sequence::nextval` was last called on in this session, which
/// `lastval` reads. The SQL front ends lower `lastval` of a sequence whose values they derive from
/// its counter through it, so the value is derived as `currval` of that sequence derives it.
pub async fn last_sequence((ctx, _opt): (&FrozenContext, &Options), (): ()) -> Result<Value> {
	match ctx.sequence_session().and_then(|ss| ss.last_sequence()) {
		Some(seq) => Ok(Value::String(seq.into())),
		None => Err(lastval_undefined()),
	}
}

fn lastval_undefined() -> anyhow::Error {
	anyhow::Error::new(crate::exec::Error::Thrown(
		"lastval is not yet defined in this session".to_string(),
	))
}
