//! Record functions

use anyhow::Result;

use crate::define_pure_function;
use crate::exec::EvalContext;
use crate::exec::function::{ScalarFunction, Signature};
use crate::exec::ir::iface::Fallibility;
use crate::expr::Kind;
use crate::expr::logical::EffectSet;
use crate::fnc::args::FromArgs;
use crate::val::Value;

define_pure_function!(RecordId, "record::id", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (record: Any) -> Any, crate::fnc::record::id);
define_pure_function!(RecordTb, "record::tb", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (record: Any) -> String, crate::fnc::record::tb);
define_pure_function!(RecordTable, "record::table", effects: EffectSet::PURE, fallibility: Fallibility::VALUE, (record: Any) -> String, crate::fnc::record::tb);

// =========================================================================
// record::exists - Check if a record exists in the database
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct RecordExists;

impl ScalarFunction for RecordExists {
	fn name(&self) -> &'static str {
		"record::exists"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Scalar,
			"record::exists",
			Fallibility::VALUE.union(Fallibility::CONTEXT).union(Fallibility::DATA)
		)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_DATA
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("record", Kind::Any).returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			use crate::exe::FlowResultExt as _;
			let (rid,): (crate::val::RecordId,) = FromArgs::from_args("record::exists", args)?;
			if ctx.exec_ctx.options().is_none() {
				return Ok(Value::None);
			}
			// A record exists for the caller when a read of it by id finds
			// one under the caller's permissions, so a record the caller may
			// not select does not exist for it. No computed field is derived.
			let exec_ctx = ctx.exec_ctx.dive()?;
			let found = crate::exec::operators::fetch::record_exists(
				&exec_ctx,
				&rid,
				!ctx.skip_fetch_perms,
			)
			.await
			.map(Value::Bool)
			.catch_return();
			match found {
				Ok(found) => Ok(found),
				// An undefined table means the record cannot exist.
				Err(e)
					if matches!(
						e.downcast_ref(),
						Some(crate::catalog::Error::TbNotFound { .. })
					) =>
				{
					Ok(Value::Bool(false))
				}
				Err(e) => Err(e),
			}
		})
	}
}

// =========================================================================
// record::is_edge - Check if a record is an edge
// =========================================================================

#[derive(Debug, Clone, Copy, Default)]
pub struct RecordIsEdge;

impl ScalarFunction for RecordIsEdge {
	fn name(&self) -> &'static str {
		"record::is_edge"
	}

	fn fallibility(&self) -> Fallibility {
		crate::declare_fallibility!(
			Scalar,
			"record::is_edge",
			Fallibility::VALUE.union(Fallibility::CONTEXT).union(Fallibility::DATA)
		)
	}

	fn effects(&self) -> EffectSet {
		EffectSet::READS_DATA
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("record", Kind::Any).returns(Kind::Bool)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			use crate::exe::FlowResultExt as _;
			use crate::val::value::Cast as _;
			let (arg,): (Value,) = FromArgs::from_args("record::is_edge", args)?;
			if ctx.exec_ctx.options().is_none() {
				return Ok(Value::None);
			}
			let rid = crate::val::RecordId::cast(arg).map_err(|_| {
				crate::expr::Error::InvalidFunctionArguments {
					name: "record::is_edge".to_owned(),
					message: "Expected a record ID".to_owned(),
				}
			})?;
			let exec_ctx = ctx.exec_ctx.dive()?;
			crate::exec::operators::fetch::record_is_edge(&exec_ctx, &rid, !ctx.skip_fetch_perms)
				.await
				.map(Value::Bool)
				.catch_return()
		})
	}
}

/// The `record::*` scalar builtins.
pub(super) const SCALARS: &[&dyn ScalarFunction] =
	&[&RecordId, &RecordTb, &RecordTable, &RecordExists, &RecordIsEdge];

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use super::{RecordExists, RecordIsEdge, ScalarFunction};
	use crate::dbs::Session;
	use crate::exec::EvalContext;
	use crate::exec::operators::test_util::TestDb;
	use crate::iam::{Actor, Auth, Level, Role};
	use crate::kvs::TransactionType;
	use crate::val::Value;

	#[tokio::test]
	async fn record_exists_checks_storage_table_and_permissions_for_object_key_with_id_field() {
		let db = TestDb::new_with_auth(
			"DEFINE ACCESS user ON DATABASE TYPE RECORD SIGNIN ($rid); \
			 DEFINE TABLE tb SCHEMALESS PERMISSIONS FULL; \
			 DEFINE TABLE closed SCHEMALESS PERMISSIONS NONE; \
			 CREATE user:reader; \
			 CREATE tb:{ id: 1 }, tb:{ id: NONE }, closed:{ id: 1 };",
		)
		.await;
		let session = Session::for_record(
			"test",
			"test",
			"user",
			crate::syn::value("user:reader").expect("parses"),
		);
		let exec = db.exec_ctx_as(&session, TransactionType::Read).await;
		let eval = EvalContext::from_exec_ctx(&exec);

		let cases = [
			("tb:{ id: 1 }", true),
			("tb:{ id: 999 }", false),
			("tb:{ id: NONE }", true),
			("tb:{ id: NONE, extra: 1 }", false),
			("closed:{ id: 1 }", false),
			("nowhere:{ id: 123 }", false),
		];

		for (src, expected) in cases {
			let val = Value::from(crate::syn::value(src).expect("parses"));
			let Value::RecordId(rid): Value = val.clone() else {
				panic!("expected RecordId for {src}");
			};
			assert_eq!(
				RecordExists.invoke_async(&eval, vec![val]).await.expect("runs"),
				Value::Bool(expected),
				"RecordExists mismatch for {src}"
			);
			assert_eq!(
				crate::fnc::record::exists((exec.ctx(), exec.options(), None), (rid,))
					.await
					.expect("runs"),
				Value::Bool(expected),
				"fnc::record::exists mismatch for {src}"
			);
		}
		exec.txn().cancel().await.expect("cancel");
	}

	#[tokio::test]
	async fn record_is_edge_enforces_table_and_row_select_permissions() {
		let db = TestDb::new_with_auth(
			"DEFINE ACCESS user ON DATABASE TYPE RECORD SIGNIN ($rid); \
			 DEFINE TABLE node SCHEMALESS PERMISSIONS FULL; \
			 DEFINE TABLE open_edge TYPE RELATION IN node OUT node PERMISSIONS FULL; \
			 DEFINE FIELD boom ON open_edge COMPUTED <int>'not a number'; \
			 DEFINE TABLE partial_edge TYPE RELATION IN node OUT node PERMISSIONS FOR select WHERE visible = true; \
			 DEFINE FIELD boom ON partial_edge COMPUTED <int>'not a number'; \
			 DEFINE TABLE comp_edge TYPE RELATION IN node OUT node PERMISSIONS FOR select WHERE derived_visible = true; \
			 DEFINE FIELD derived_visible ON comp_edge COMPUTED allow = 1; \
			 DEFINE FIELD boom ON comp_edge COMPUTED <int>'not a number'; \
			 DEFINE TABLE closed_edge TYPE RELATION IN node OUT node PERMISSIONS NONE; \
			 DEFINE FIELD boom ON closed_edge COMPUTED <int>'not a number'; \
			 CREATE user:reader, node:a, node:b RETURN NONE; \
			 RELATE node:a->open_edge:1->node:b RETURN NONE; \
			 RELATE node:a->open_edge->node:b CONTENT { id: open_edge:{ id: 1 } } RETURN NONE; \
			 RELATE node:a->open_edge->node:b CONTENT { id: open_edge:{ id: NONE } } RETURN NONE; \
			 RELATE node:a->partial_edge:shown->node:b SET visible = true RETURN NONE; \
			 RELATE node:a->partial_edge:hidden->node:b SET visible = false RETURN NONE; \
			 RELATE node:a->comp_edge:shown->node:b SET allow = 1 RETURN NONE; \
			 RELATE node:a->comp_edge:hidden->node:b SET allow = 0 RETURN NONE; \
			 RELATE node:a->closed_edge:1->node:b RETURN NONE; \
			 RELATE node:a->closed_edge->node:b CONTENT { id: closed_edge:{ id: 1 } } RETURN NONE;",
		)
		.await;

		let roleless_session = |level: Level| Session {
			au: Arc::new(Auth::new(Actor::new("jwt_sub".to_owned(), vec![], level))),
			..Session::default().with_ns("test").with_db("test")
		};

		let checked_sessions = [
			(
				"roleless_db",
				roleless_session(Level::Database("test".to_owned(), "test".to_owned())),
			),
			("roleless_ns", roleless_session(Level::Namespace("test".to_owned()))),
			("roleless_root", roleless_session(Level::Root)),
			(
				"record_user",
				Session::for_record(
					"test",
					"test",
					"user",
					crate::syn::value("user:reader").expect("parses"),
				),
			),
		];

		let checked_cases = [
			("open_edge:1", true),
			("open_edge:{ id: 1 }", true),
			("open_edge:{ id: NONE }", true),
			("open_edge:{ id: 999 }", false),
			("node:a", false),
			("partial_edge:shown", true),
			("partial_edge:hidden", false),
			("comp_edge:shown", true),
			("comp_edge:hidden", false),
			("closed_edge:1", false),
			("closed_edge:{ id: 1 }", false),
			("nowhere:1", false),
			("nowhere:{ id: 123 }", false),
		];

		for (label, session) in &checked_sessions {
			let exec = db.exec_ctx_as(session, TransactionType::Read).await;
			let eval = EvalContext::from_exec_ctx(&exec);
			for (src, expected) in checked_cases {
				let val = Value::from(crate::syn::value(src).expect("parses"));
				assert_eq!(
					RecordIsEdge.invoke_async(&eval, vec![val.clone()]).await.expect("runs"),
					Value::Bool(expected),
					"{label}: RecordIsEdge mismatch for {src}"
				);
				assert_eq!(
					crate::fnc::record::is::edge((exec.ctx(), exec.options(), None), (val,))
						.await
						.expect("runs"),
					Value::Bool(expected),
					"{label}: fnc::record::is::edge mismatch for {src}"
				);
			}
			exec.txn().cancel().await.expect("cancel");
		}

		for role in [Role::Viewer, Role::Editor, Role::Owner] {
			let session =
				Session::for_level(Level::Database("test".to_owned(), "test".to_owned()), role)
					.with_ns("test")
					.with_db("test");
			let exec = db.exec_ctx_as(&session, TransactionType::Read).await;
			let eval = EvalContext::from_exec_ctx(&exec);
			for (src, expected) in [
				("open_edge:1", true),
				("partial_edge:hidden", true),
				("comp_edge:hidden", true),
				("closed_edge:1", true),
				("closed_edge:{ id: 1 }", true),
				("node:a", false),
				("nowhere:1", false),
			] {
				let val = Value::from(crate::syn::value(src).expect("parses"));
				assert_eq!(
					RecordIsEdge.invoke_async(&eval, vec![val.clone()]).await.expect("runs"),
					Value::Bool(expected),
					"{role:?}: RecordIsEdge mismatch for {src}"
				);
				assert_eq!(
					crate::fnc::record::is::edge((exec.ctx(), exec.options(), None), (val,))
						.await
						.expect("runs"),
					Value::Bool(expected),
					"{role:?}: fnc::record::is::edge mismatch for {src}"
				);
			}
			exec.txn().cancel().await.expect("cancel");
		}
	}
}
