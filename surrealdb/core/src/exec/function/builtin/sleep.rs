//! Sleep function for the engine.
//!
//! This provides an async sleep function that respects the context cancellation.

use anyhow::Result;

use crate::define_async_function;
use crate::exec::EvalContext;
use crate::exec::function::ScalarFunction;
use crate::val::Value;

// =========================================================================
// Implementation function
// =========================================================================

async fn sleep_impl(ctx: &EvalContext<'_>, args: Vec<Value>) -> Result<Value> {
	// Extract the duration argument
	let duration = match args.into_iter().next() {
		Some(Value::Duration(d)) => d,
		Some(v) => {
			return Err(anyhow::anyhow!(
				"Function 'sleep' expects a duration argument, got: {}",
				v.kind_of()
			));
		}
		None => return Err(anyhow::anyhow!("Function 'sleep' expects a duration argument")),
	};

	// Get the cancellation token from context
	let cancellation = ctx.exec_ctx.cancellation();

	// Sleep with deadline and cancellation support
	tokio::select! {
		_ = common::time::sleep(duration.0) => Ok(Value::None),
		dur = ctx.exec_ctx.ctx().expired() => {
			Err(anyhow::anyhow!(crate::err::EngineError::QueryTimedout(dur)))
		}
		_ = cancellation.cancelled() => {
			if let Some(reason) = ctx.exec_ctx.ctx().done(true)? {
				return Err(anyhow::anyhow!(match reason {
					crate::ctx::reason::Reason::Timedout(d) => {
						crate::err::EngineError::QueryTimedout(d.0)
					}
					crate::ctx::reason::Reason::Canceled => {
						crate::err::EngineError::QueryCancelled
					}
				}));
			}
			Err(anyhow::anyhow!(crate::err::EngineError::QueryCancelled))
		}
	}
}

fn sleep_done_error(reason: crate::ctx::reason::Reason) -> anyhow::Error {
	anyhow::anyhow!(match reason {
		crate::ctx::reason::Reason::Timedout(d) => crate::err::EngineError::QueryTimedout(d.0),
		crate::ctx::reason::Reason::Canceled => crate::err::EngineError::QueryCancelled,
	})
}

fn sleep_cancel_error(ctx: &EvalContext<'_>) -> anyhow::Error {
	if let Ok(Some(reason)) = ctx.exec_ctx.ctx().done(true) {
		return sleep_done_error(reason);
	}
	anyhow::anyhow!(crate::err::EngineError::QueryCancelled)
}

/// MySQL `SLEEP(seconds)`. It parks the request as `sleep` does, so it runs only where the
/// capabilities allow `sleep`: denying `sleep` denies every way of sleeping.
async fn mysql_sleep_impl(ctx: &EvalContext<'_>, args: Vec<Value>) -> Result<Value> {
	ctx.check_allowed_function("sleep")?;
	let arg = match args.into_iter().next() {
		Some(v) => v,
		None => anyhow::bail!("Incorrect arguments to sleep"),
	};
	let duration = crate::fnc::sql::parse_mysql_sleep_duration(&arg)?;

	let cancellation = ctx.exec_ctx.cancellation();
	if cancellation.is_cancelled() {
		return Err(sleep_cancel_error(ctx));
	}
	if let Some(reason) = ctx.exec_ctx.ctx().done(true)? {
		return Err(sleep_done_error(reason));
	}
	if duration.is_zero() {
		return Ok(Value::from(0_i64));
	}

	tokio::select! {
		biased;
		_ = cancellation.cancelled() => Err(sleep_cancel_error(ctx)),
		dur = ctx.exec_ctx.ctx().expired() => {
			Err(anyhow::anyhow!(crate::err::EngineError::QueryTimedout(dur)))
		}
		_ = common::time::sleep(duration) => Ok(Value::from(0_i64)),
	}
}

// =========================================================================
// Function definition using the macro
// =========================================================================

define_async_function!(Sleep, "sleep", effects: EffectSet::BLOCKING, fallibility: Fallibility::VALUE.union(Fallibility::CONTEXT).union(Fallibility::DATA), (duration: Duration) -> None, sleep_impl);
define_async_function!(SqlMysqlSleep, "sql::mysql_sleep", effects: EffectSet::BLOCKING, fallibility: Fallibility::VALUE.union(Fallibility::CONTEXT).union(Fallibility::DATA), (seconds: Any) -> Any, mysql_sleep_impl);

// =========================================================================
// Registration
// =========================================================================

// The delay is the effect of this call, not the NONE it returns.
// `EffectSet::BLOCKING` declares that, so a rewrite rule may neither drop
// the call nor repeat it.
/// The `sleep` scalar builtins.
pub(super) const SCALARS: &[&dyn ScalarFunction] = &[&Sleep, &SqlMysqlSleep];

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
	use std::time::{Duration, Instant};

	use tokio_util::sync::CancellationToken;

	use super::{mysql_sleep_impl, sleep_impl};
	use crate::err::EngineError;
	use crate::exec::EvalContext;
	use crate::exec::operators::test_util::TestDb;
	use crate::val::Value;

	#[tokio::test]
	async fn sleep_returns_query_cancelled_when_token_cancelled() {
		let db = TestDb::new("").await;
		let token = CancellationToken::new();
		token.cancel();
		let exec = db.exec_ctx().await.with_cancellation(token);
		let eval = EvalContext::from_exec_ctx(&exec);

		let err = sleep_impl(&eval, vec![Value::Duration(Duration::from_secs(5).into())])
			.await
			.expect_err("cancelled token must fail sleep()");
		assert!(
			matches!(err.downcast_ref::<EngineError>(), Some(EngineError::QueryCancelled)),
			"expected EngineError::QueryCancelled, got: {err:?}"
		);
		exec.txn().cancel().await.unwrap();
	}

	#[tokio::test]
	async fn mysql_sleep_returns_zero_and_pauses() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);

		assert_eq!(
			mysql_sleep_impl(&eval, vec![Value::from(0_i64)]).await.unwrap(),
			Value::from(0_i64)
		);

		let started = Instant::now();
		let res = mysql_sleep_impl(&eval, vec![Value::from(0.02_f64)]).await.unwrap();
		assert_eq!(res, Value::from(0_i64));
		assert!(started.elapsed() >= Duration::from_millis(15));

		exec.txn().cancel().await.unwrap();
	}

	#[tokio::test]
	async fn mysql_sleep_rejects_invalid_arguments() {
		let db = TestDb::new("").await;
		let exec = db.exec_ctx().await;
		let eval = EvalContext::from_exec_ctx(&exec);

		for bad in [
			Value::Null,
			Value::None,
			Value::from(-1_i64),
			Value::from(-0.01_f64),
			Value::from(f64::NAN),
			Value::from(f64::INFINITY),
			Value::from(1e30_f64),
			Value::from("abc"),
		] {
			let err = mysql_sleep_impl(&eval, vec![bad.clone()])
				.await
				.expect_err(&format!("expected error for {bad:?}"));
			assert_eq!(err.to_string(), "Incorrect arguments to sleep");
		}

		exec.txn().cancel().await.unwrap();
	}

	#[tokio::test]
	async fn mysql_sleep_returns_query_cancelled_when_token_cancelled() {
		let db = TestDb::new("").await;
		let token = CancellationToken::new();
		token.cancel();
		let exec = db.exec_ctx().await.with_cancellation(token);
		let eval = EvalContext::from_exec_ctx(&exec);

		let err = mysql_sleep_impl(&eval, vec![Value::from(5_i64)])
			.await
			.expect_err("cancelled token must fail sql::mysql_sleep()");
		assert!(
			matches!(err.downcast_ref::<EngineError>(), Some(EngineError::QueryCancelled)),
			"expected EngineError::QueryCancelled, got: {err:?}"
		);
		exec.txn().cancel().await.unwrap();
	}
}
