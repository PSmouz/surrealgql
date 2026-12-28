use anyhow::Result;

use crate::catalog::Error as CatalogError;
use crate::ctx::FrozenContext;
use crate::dbs::Options;
use crate::doc::CursorDoc;
use crate::exe::FlowResultExt as _;
use crate::val::{RecordId, Value};

pub async fn exists(
	(ctx, opt, doc): (&FrozenContext, Option<&Options>, Option<&CursorDoc>),
	(rid,): (RecordId,),
) -> Result<Value> {
	if let Some(opt) = opt {
		// A record exists for the caller when a read of it by id finds
		// one under the caller's permissions, so a record the caller may
		// not select does not exist for it. No computed field is derived.
		let exec = crate::exec::entry::frame(ctx, opt, doc).await;
		let exec_ctx = exec.dive()?;
		let found = crate::exec::operators::fetch::record_exists(&exec_ctx, &rid, opt.perms)
			.await
			.map(Value::Bool)
			.catch_return();
		match found {
			Ok(found) => Ok(found),
			// An undefined table means the record cannot exist.
			Err(e) if matches!(e.downcast_ref(), Some(CatalogError::TbNotFound { .. })) => {
				Ok(Value::Bool(false))
			}
			Err(e) => Err(e),
		}
	} else {
		Ok(Value::None)
	}
}

pub fn id((arg,): (RecordId,)) -> Result<Value> {
	Ok(arg.key.into_value())
}

pub fn tb((arg,): (RecordId,)) -> Result<Value> {
	Ok(Value::String(arg.table.into()))
}

pub mod is {
	use anyhow::Result;

	use crate::ctx::FrozenContext;
	use crate::dbs::Options;
	use crate::doc::CursorDoc;
	use crate::exe::FlowResultExt as _;
	use crate::expr::Error;
	use crate::val::value::Cast;
	use crate::val::{RecordId, Value};

	/// Checks if a record is an edge in a graph
	///
	/// This function checks if the given record represents an edge in a graph
	/// by examining its metadata for the Edge record type, subject to the
	/// caller's `SELECT` permissions on the target table and record.
	///
	/// # Arguments
	///
	/// * `arg` - The record to check
	///
	/// # Returns
	///
	/// Returns `true` if the record is a visible edge, `false` otherwise
	pub async fn edge(
		(ctx, opt, doc): (&FrozenContext, Option<&Options>, Option<&CursorDoc>),
		(arg,): (Value,),
	) -> Result<Value> {
		match opt {
			Some(opt) => {
				// Cast the input value to a RecordId, returning an error if the cast fails
				let rid = RecordId::cast(arg).map_err(|_| Error::InvalidFunctionArguments {
					name: "record::is_edge".to_owned(),
					message: "Expected a record ID".to_owned(),
				})?;

				// Only short-circuit from the current cursor document when permission
				// enforcement is disabled (e.g. async event pre-images), so table and
				// row SELECT permissions are never bypassed.
				if !opt.perms
					&& let Some(doc) = doc
					&& doc.rid.as_ref().is_some_and(|x| x.as_ref() == &rid)
				{
					return Ok(Value::Bool(doc.doc.is_edge()));
				}

				// Ensure we have a valid database context (namespace and database must be set)
				opt.valid_for_db()?;

				let exec = crate::exec::entry::frame(ctx, opt, doc).await;
				if exec.database().is_err() {
					let (ns, db) = opt.ns_db()?;
					if opt.perms && !opt.auth.can_access_ns_db(ns, db) {
						return Err(if opt.auth.level().ns() == Some(ns) {
							crate::exec::Error::DbNotAllowed {
								db: db.into(),
							}
						} else {
							crate::exec::Error::NsNotAllowed {
								ns: ns.into(),
							}
						}
						.into());
					}
					ctx.expect_ns_db_ids(opt).await?;
				}
				let exec_ctx = exec.dive()?;
				crate::exec::operators::fetch::record_is_edge(&exec_ctx, &rid, opt.perms)
					.await
					.map(Value::Bool)
					.catch_return()
			}
			None => Ok(Value::None),
		}
	}
}
