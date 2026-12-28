//! The host's side of a delete's cascades run as instructions.
//!
//! A deleted record's cascades are the records joined to it by an edge, which
//! are deleted, and the records referencing it by a `REFERENCE` field, each
//! repaired as the field's `ON DELETE` clause directs. The edge cascade is one
//! statement the host runs. The references are the body's own loop: the keys
//! naming the record are drained before any repair, each is taken in turn as
//! the referencing record in flight, and the repair its field declares runs;
//! the keys are removed once every one is repaired.
//!
//! A field's repair is fixed when the statement is lowered
//! ([`TableRepairs`]): nothing for `IGNORE`, a refusal for `REJECT`, the
//! referencing record deleted for `CASCADE`, the link taken out for `UNSET`,
//! and for `THEN` the definition's own expression as a host pipeline,
//! evaluated with the referencing record's id as the current value. The
//! statements the repairs run are units of the program; the host binds the
//! record each is about and runs it in the frame its repair calls for, one
//! level deeper than the delete. A failed repair is reported as the
//! referential failure it is, naming the deleted record.
//!
//! A key naming a table the repairs do not hold is an internal error: the
//! repairs are every table of the database with a field that can name the
//! record's table, as the catalog held them when the statement was lowered. A
//! key naming a field of such a table that it does not hold fails as the
//! catalog's lookup of the field does.

// Instructions the IR lowering emits.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use surrealdb_types::ToSql;

use super::{
	DataInstr, FieldPermission, GateInstr, IndexPlan, ObserveInstr, PooledState, SchemaInstr,
	State, StorageInstr, internal, run_image,
};
use crate::catalog::{Error as CatalogError, Permission};
use crate::doc::Error as DocError;
use crate::err::EngineError;
use crate::exec::function::FunctionRegistry;
use crate::exec::operators::write::place::PlaceStep;
use crate::exec::operators::write::scope::KeptContexts;
use crate::exec::operators::write::stages::purge;
use crate::exec::permission::action_is_checked;
use crate::exec::vm::ir_instr::IrForm;
use crate::exec::vm::leaf::{Class, Seam};
use crate::exec::vm::program::{
	BlockInstr, DataShape, HostScalar, Instr, Label, LookupKey, Operand, Pipeline, Program, ROW,
	Reg, Source, StoreInstr, UnitId, WriteInstr, WriteOutput, WriteSpec,
};
use crate::exec::{Error as ExecError, ExecutionContext, FlowResult};
use crate::expr::{ControlFlow, Idiom};
use crate::iam::Action;
use crate::val::{Array, RecordId, TableName, Value};

/// An instruction of a delete's cascades.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::exec::vm) enum ReferenceInstr {
	/// Delete the records joined to the deleted record by a graph edge, as the
	/// purge's edge cascade deletes them: statement `unit`, run with the
	/// deleted record bound, in the frame that restores the actor's own
	/// permissions. `None` means the stages this instruction belongs to are run
	/// by an edge cascade, which their arena does not hold. Such stages run
	/// only beneath an edge cascade.
	PurgeEdges {
		unit: Option<UnitId>,
	},
	/// Drain the reference keys naming the deleted record, when a field of the
	/// database can target its table; jump to `target` when there are none.
	Drain {
		target: Label,
	},
	/// Take the next drained key's record as the referencing record in
	/// flight, or jump to `target` once every key is taken.
	Next {
		target: Label,
	},
	/// Repair the referencing record in flight as its field declares.
	Repair {
		tables: Arc<[TableRepairs]>,
	},
	/// Remove the drained reference keys.
	Release,
	/// Keep the lists of the written table's `MATERIALIZE INTO` fields in step with the record in
	/// flight: with the change from its before-image to its after-image, or, when `release`,
	/// with its removal.
	Materialize {
		steps: Arc<[MaterializeStep]>,
		release: bool,
	},
}

assert_plain!(ReferenceInstr);

/// The maintenance of the list one `MATERIALIZE INTO` field keeps.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::exec::vm) struct MaterializeStep {
	/// The referencing field of the written table.
	pub(in crate::exec::vm) field: Idiom,
	/// The referenced table that holds the list.
	pub(in crate::exec::vm) table: TableName,
	/// The statement that judges the clause's `WHERE` condition on an image of the record, when
	/// the clause has one.
	pub(in crate::exec::vm) filter: Option<UnitId>,
	/// The statement that adds the record to a list, or takes it out.
	pub(in crate::exec::vm) write: UnitId,
}

assert_plain!(MaterializeStep);

/// The repairs of one referencing table: for each of its `REFERENCE` fields
/// that can name a record of the table being deleted from, by the name a
/// reference key carries for the field (`SyncReferences` writes it), its
/// strategy.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::exec::vm) struct TableRepairs {
	pub(in crate::exec::vm) table: TableName,
	pub(in crate::exec::vm) fields: Vec<(String, RepairStrategy)>,
}

assert_plain!(TableRepairs);

/// What a `REFERENCE` field's `ON DELETE` clause does to a referencing record.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::exec::vm) enum RepairStrategy {
	/// Leave the reference as it is: a dangling link is what the schema
	/// asked for.
	Ignore,
	/// Refuse the delete: the referencing record holds on to the record.
	Reject,
	/// Delete the referencing record: statement `unit`, run in the frame that
	/// suppresses enforcement for that record while keeping the actor's own
	/// for whatever the delete triggers.
	Cascade {
		unit: UnitId,
	},
	/// Take the deleted record out of the referencing record's `field`. The
	/// record is read by `read`; a field holding a link is updated by `unset`
	/// and one holding a collection by `subtract`, which removes the deleted
	/// record from it. A field holding nothing needs no repair.
	Unset {
		field: Idiom,
		read: UnitId,
		unset: UnitId,
		subtract: UnitId,
	},
	/// Run the `THEN` expression of host pipeline `clause`, with the
	/// referencing record's id as the current value and `$reference` the
	/// deleted record.
	Custom {
		clause: u16,
	},
}

assert_plain!(RepairStrategy);

#[cfg(test)]
thread_local! {
	/// Number of cascade statements this thread has run as units. Tests
	/// read it to confirm that a cascade ran as bytecode.
	pub(crate) static CASCADE_UNITS_RUN: std::cell::Cell<usize> =
		const { std::cell::Cell::new(0) };
}

impl ReferenceInstr {
	/// The jump target the instruction holds, for the lowering to patch.
	pub(in crate::exec::vm) fn target_mut(&mut self) -> Option<&mut Label> {
		match self {
			ReferenceInstr::Drain {
				target,
			}
			| ReferenceInstr::Next {
				target,
			} => Some(target),
			ReferenceInstr::PurgeEdges {
				..
			}
			| ReferenceInstr::Repair {
				..
			}
			| ReferenceInstr::Materialize {
				..
			}
			| ReferenceInstr::Release => None,
		}
	}
}

/// The reference keys of the record in flight's delete, drained, and the one
/// being repaired.
pub(super) struct References {
	drained: purge::DrainedReferences,
	current: Option<purge::IncomingReference>,
}

/// Take `instr` for the record in flight, and answer the instruction the body
/// continues at.
pub(super) async fn step(
	program: &Program,
	instr: &ReferenceInstr,
	next: usize,
	state: &mut State,
) -> FlowResult<usize> {
	match instr {
		ReferenceInstr::PurgeEdges {
			unit,
		} => {
			purge_edges(program, *unit, state).await?;
			return Ok(next);
		}
		ReferenceInstr::Repair {
			tables,
		} => {
			repair(program, tables, state).await?;
			return Ok(next);
		}
		ReferenceInstr::Materialize {
			steps,
			release,
		} => {
			materialize(program, steps, *release, state).await?;
			return Ok(next);
		}
		ReferenceInstr::Drain {
			..
		}
		| ReferenceInstr::Next {
			..
		}
		| ReferenceInstr::Release => {}
	}
	let write =
		state.write.as_deref_mut().ok_or_else(|| internal("a write body with no write state"))?;
	let (row, ctx) = write.in_flight()?;
	let rid = deleted(row)?;
	match instr {
		ReferenceInstr::Drain {
			target,
		} => {
			let Some(drained) = purge::referencing_keys(&ctx, &rid).await? else {
				return Ok(*target as usize);
			};
			write.references = Some(Box::new(References {
				drained,
				current: None,
			}));
		}
		ReferenceInstr::Next {
			target,
		} => {
			crate::exec::vm::fuel::tick(ctx.exec(), 1).await?;
			let references = references(write)?;
			references.current = references.drained.next(ctx.exec()).await?;
			if references.current.is_none() {
				return Ok(*target as usize);
			}
		}
		ReferenceInstr::Release => {
			let references =
				write.references.take().ok_or_else(|| internal("references released twice"))?;
			ctx.txn().delr(references.drained.range).await.map_err(ControlFlow::Err)?;
		}
		ReferenceInstr::PurgeEdges {
			..
		}
		| ReferenceInstr::Repair {
			..
		}
		| ReferenceInstr::Materialize {
			..
		} => return Err(internal("a cascade step taken out of order")),
	}
	Ok(next)
}

/// The record whose delete the cascades are of.
fn deleted(row: &crate::exec::operators::write::row::WriteRow) -> FlowResult<RecordId> {
	row.id.clone().ok_or_else(|| {
		ControlFlow::Err(anyhow::Error::new(EngineError::unreachable(
			"Expected a document id to be present",
		)))
	})
}

fn references(write: &mut super::WriteState) -> FlowResult<&mut References> {
	write.references.as_deref_mut().ok_or_else(|| internal("a reference taken before a drain"))
}

/// The referencing record and field in flight.
fn current_reference(write: &mut super::WriteState) -> FlowResult<(RecordId, String)> {
	let entry = references(write)?
		.current
		.as_ref()
		.ok_or_else(|| internal("a repair with no referencing record"))?;
	Ok((entry.record.clone(), entry.field.clone()))
}

/// Delete the records joined to the record in flight by an edge, when it has
/// any: statement `unit` over the record as the vertex, in the frame that
/// restores the actor's own permissions.
async fn purge_edges(program: &Program, unit: Option<UnitId>, state: &mut State) -> FlowResult<()> {
	let rid = {
		let write = state
			.write
			.as_deref_mut()
			.ok_or_else(|| internal("a write body with no write state"))?;
		let (row, ctx) = write.in_flight()?;
		let rid = deleted(row)?;
		if !purge::has_edges(&ctx, &rid).await? {
			return Ok(());
		}
		rid
	};
	flush_materialized(state).await?;
	let write =
		state.write.as_deref_mut().ok_or_else(|| internal("a write body with no write state"))?;
	let (_, ctx) = write.in_flight()?;
	let caller = ctx.exec().with_caller_perms();
	let vertex = Value::from(rid);
	let Some(unit) = unit else {
		// The cascade running these stages, which the context names.
		let cascade = caller
			.vm_edge_cascade()
			.cloned()
			.ok_or_else(|| internal("an edge cascade's stages run beneath no edge cascade"))?;
		let frame = caller.with_params([(purge::PURGE_VERTEX, vertex)]);
		let exec = frame.dive().map_err(ControlFlow::Err)?;
		let key = (Arc::as_ptr(&cascade).cast::<()>() as usize, UnitId(u32::MAX));
		let admitted = state.write.as_deref().is_some_and(|write| write.admitted.contains(&key));
		if !admitted {
			super::super::host::admitted_unit(std::slice::from_ref(&cascade), UnitId(0), &exec)?;
			if let Some(write) = state.write.as_deref_mut() {
				write.admitted.push(key);
			}
		}
		let units = Arc::clone(&cascade.units);
		return run_found(cascade, units, key, exec, state).await.map(|_| ());
	};
	// The stages named here belong to the cascade they run in, so their
	// own edge cascades are that cascade.
	let units = super::super::host::unit_table(program, state, ctx.exec())?;
	let cascade = units
		.get(unit.0 as usize)
		.cloned()
		.ok_or_else(|| internal("an edge cascade the table does not hold"))?;
	let frame = caller.with_param_in_edge_cascade(purge::PURGE_VERTEX, vertex, cascade);
	run_statement(program, unit, frame, state).await.map(|_| ())
}

/// Repair the referencing record in flight as its field's strategy directs.
async fn repair(program: &Program, tables: &[TableRepairs], state: &mut State) -> FlowResult<()> {
	let write =
		state.write.as_deref_mut().ok_or_else(|| internal("a write body with no write state"))?;
	let (row, ctx) = write.in_flight()?;
	let rid = deleted(row)?;
	let (referencing, field) = current_reference(write)?;
	let repairs =
		tables.iter().find(|repairs| repairs.table == referencing.table).ok_or_else(|| {
			internal(&format!("a referencing table outside the repairs: {}", referencing.table))
		})?;
	// A key naming a field the table does not hold fails with the
	// catalog's own field lookup error.
	let (_, strategy) =
		repairs.fields.iter().find(|(name, _)| *name == field).ok_or_else(|| {
			ControlFlow::Err(anyhow::anyhow!(CatalogError::FdNotFound {
				name: field.clone(),
			}))
		})?;
	// The id to name in any error this repair raises is the caller's to see. A
	// caller whose reads are permission checked is shown an id only for a record
	// it can read, taken here as one whose table grants `SELECT` in full: a table
	// that hides rows (`FOR select NONE`, or a row predicate) may hide this
	// record, and a bare-table delete or a cascade can reach a record the caller
	// never selected, so its id is withheld rather than crossing the SELECT
	// boundary. A caller whose reads are not checked (a system or root actor) is
	// shown every id. The gate is the principal's role and level alone
	// ([`principal_reads_checked`]), never the frame's enforcement state.
	let checked = principal_reads_checked(ctx.exec())?;
	let shown = if checked {
		table_grants_full_select(ctx.exec(), &rid.table).await?.then(|| rid.to_sql())
	} else {
		Some(rid.to_sql())
	};
	// A UNIQUE-index conflict a repair's write raises is redacted before
	// `purge::wrap` stringifies it into the referential failure: the wrapper
	// embeds the inner error's text and drops the typed `IndexExists`, so the
	// stored record and its indexed value would otherwise leak to a caller whose
	// reads are permission checked (GHSA-cff7-q66j-4hc8). The caller's own status
	// decides it, taken from the write boundary rather than this suppressed
	// cascade frame, which holds whether the caller's reads are checked however
	// deep the repair runs beneath events or other cascades.
	let hide = ctx.exec().caller_view_checked();
	if !ctx.exec().ctx().foreign_key_checks() {
		return Ok(());
	}
	match strategy {
		RepairStrategy::Ignore => Ok(()),
		RepairStrategy::Reject => {
			// The referencing record is always withheld from a permission-checked
			// caller: its existence is the integrity signal, its id is not. The
			// deleted record is named only when `shown` carries it. A caller whose
			// reads are not checked sees both specific ids.
			let err = if checked {
				DocError::DeleteRejectedByHiddenReference(shown)
			} else {
				DocError::DeleteRejectedByReference(rid.to_sql(), referencing.to_sql())
			};
			Err(ControlFlow::Err(anyhow::anyhow!(err)))
		}
		RepairStrategy::Cascade {
			unit,
		} => {
			let frame = ctx.exec().for_reference_cascade().with_params([
				(purge::PURGE_REFERENCING, Value::from(referencing)),
				(purge::PURGE_DELETED, Value::from(rid.clone())),
			]);
			flush_materialized(state).await?;
			run_statement(program, *unit, frame, state)
				.await
				.map(|_| ())
				.map_err(|err| purge::wrap(shown, super::hide_conflict_record(err, hide)))
		}
		RepairStrategy::Unset {
			field,
			read,
			unset,
			subtract,
		} => {
			flush_materialized(state).await?;
			unset_link(program, [*read, *unset, *subtract], field, &rid, &referencing, state)
				.await
				.map_err(|err| purge::wrap(shown, super::hide_conflict_record(err, hide)))
		}
		RepairStrategy::Custom {
			clause,
		} => {
			flush_materialized(state).await?;
			custom(program, *clause, &rid, referencing, shown, state).await
		}
	}
}

/// Whether the principal a repair's error reaches has its reads permission
/// checked, by its role and actor level alone ([`action_is_checked`]).
///
/// The frame's enforcement state is deliberately not consulted. A repair can
/// run beneath a frame that suppresses enforcement for the definer's own work —
/// an ON DELETE CASCADE, an ON DELETE THEN clause, a `DEFINE EVENT` body — and
/// the error it raises still propagates to the session's principal, so whether
/// that principal may see an id is a property of the principal, not of the
/// frame. An `AUTH LIMIT` on the way can only narrow the principal, and so can
/// only withhold more.
fn principal_reads_checked(exec: &ExecutionContext) -> FlowResult<bool> {
	let db = exec.database().map_err(|e| ControlFlow::Err(e.into()))?;
	Ok(action_is_checked(
		exec.auth_enabled(),
		exec.auth(),
		Action::View,
		Some(db.ns_name()),
		Some(db.db_name()),
	))
}

/// Whether `table` grants `SELECT` in full, so a permission-checked caller may
/// read every record it holds and naming one in an error discloses nothing it
/// could not already see. A table that hides rows (`FOR select NONE`, or a row
/// predicate) does not qualify: this is a table-level test, so a record a row
/// predicate might admit is treated conservatively as unreadable rather than
/// evaluated here, and its id is withheld.
async fn table_grants_full_select(exec: &ExecutionContext, table: &TableName) -> FlowResult<bool> {
	let db = exec.database().map_err(|e| ControlFlow::Err(e.into()))?;
	let def = db.get_table_def(table, None).await.map_err(ControlFlow::Err)?;
	Ok(def.is_some_and(|def| matches!(def.permissions.select, Permission::Full)))
}

/// Take the deleted record `rid` out of `field` of `referencing`.
///
/// Which statement applies depends on what the field holds, and the field's
/// declared kind does not settle it, because rows written before a kind change keep their old
/// shape. So the referencing record is read and the shape decided per record. A
/// field holding nothing needs no repair; any shape but a link and a
/// collection of links fails, since the reference key names a field
/// whose value cannot hold one.
async fn unset_link(
	program: &Program,
	[read, unset, subtract]: [UnitId; 3],
	field: &Idiom,
	rid: &RecordId,
	referencing: &RecordId,
	state: &mut State,
) -> FlowResult<()> {
	let exec = held_exec(state)?;
	let frame = exec
		.with_perms_suppressed(true)
		.with_params([(purge::PURGE_REFERENCING, Value::from(referencing.clone()))]);
	let rows = run_statement(program, read, frame.clone(), state).await?;
	let Value::Array(rows) = rows else {
		return Err(internal("a read of the referencing record that answered no list"));
	};
	let Some(row) = rows.0.into_iter().next() else {
		return Ok(());
	};
	let held = row.pick(field);
	if matches!(held, Value::RecordId(_)) {
		run_statement(program, unset, frame, state).await.map(|_| ())
	} else if matches!(held, Value::Array(_) | Value::Set(_)) {
		let frame = frame.with_params([(purge::PURGE_DELETED, Value::from(rid.clone()))]);
		run_statement(program, subtract, frame, state).await.map(|_| ())
	} else if matches!(held, Value::None) {
		Ok(())
	} else {
		Err(ControlFlow::Err(anyhow::anyhow!(EngineError::unreachable(format!(
			"Expected either a record id, array, set or none, found {}",
			held.to_sql()
		)))))
	}
}

/// The execution context of the write in flight.
fn held_exec(state: &mut State) -> FlowResult<ExecutionContext> {
	let write =
		state.write.as_deref_mut().ok_or_else(|| internal("a write body with no write state"))?;
	let (_, ctx) = write.in_flight()?;
	Ok(ctx.exec().clone())
}

/// Run statement `unit` of the program's units in `frame`, one level deeper
/// than the frame the delete runs in, and answer its rows, or its one value
/// when its value is one row.
///
/// The depth is the budget `max_computation_depth` bounds a cascade by, however
/// its hops are split between the engines. The unit runs on the frame stack of
/// the statement's driver, so a cascade many levels deep does not hold its
/// levels on the native stack. It runs only in a frame that matches the one it
/// was lowered for.
async fn run_statement(
	program: &Program,
	unit: UnitId,
	frame: ExecutionContext,
	state: &mut State,
) -> FlowResult<Value> {
	let exec = frame.dive().map_err(ControlFlow::Err)?;
	let units = super::super::host::unit_table(program, state, &exec)?;
	let key = (super::arena_of(&units), unit);
	let admitted = state.write.as_deref().is_some_and(|write| write.admitted.contains(&key));
	let statement = if admitted {
		let held = units.get(unit.0 as usize);
		Arc::clone(held.ok_or_else(|| internal("a cascade statement the table does not hold"))?)
	} else {
		let statement = Arc::clone(super::super::host::admitted_unit(&units, unit, &exec)?);
		if let Some(write) = state.write.as_deref_mut() {
			write.admitted.push(key);
		}
		statement
	};
	run_found(statement, units, key, exec, state).await
}

/// Run `statement`, a unit of `units` admitted for the frame `exec` runs in
/// and kept under `key`, as [`run_statement`] runs it.
async fn run_found(
	statement: Arc<Program>,
	units: super::super::UnitTable,
	key: (usize, UnitId),
	exec: ExecutionContext,
	state: &mut State,
) -> FlowResult<Value> {
	#[cfg(test)]
	CASCADE_UNITS_RUN.with(|runs| runs.set(runs.get() + 1));
	// A unit that holds an arena of its own runs the statement it names in
	// that arena; a statement that holds no arena of its own finds the units
	// its ids name in the table it was found in.
	let (statement, units) = match statement.unit.as_ref().and_then(|head| head.entry) {
		Some(entry) => {
			let body = statement
				.units
				.get(entry.0 as usize)
				.ok_or_else(|| internal("a cascade bundle that holds no statement"))?;
			(Arc::clone(body), Arc::clone(&statement.units))
		}
		None => (statement, units),
	};
	let exec = if statement.units.is_empty() {
		exec.with_vm_units(units)
	} else {
		exec
	};
	if statement.groups.first().is_some_and(|group| group.write.is_some()) {
		return run_write(statement, key, exec, state).await.map(|()| Value::None);
	}
	crate::exec::trampoline::nest(super::super::host::gather_program(statement, exec)).await
}

/// The states a write statement of a cascade runs over, kept between its
/// runs: a run takes one, so the write state it holds keeps the stage programs
/// and catalog reads of earlier records, and a run reached while another is in
/// flight, around a cycle, takes a state of its own. The states are kept only
/// while the transaction's catalog is unchanged.
pub(super) struct CascadePool {
	/// The statement's unit, by the arena it is a unit of and its id there.
	unit: (usize, UnitId),
	/// The transaction's catalog stamp the states were kept under.
	stamp: Option<u64>,
	states: Vec<PooledState>,
	/// The write contexts every state's write shares, so a level a cascade
	/// reaches first takes what another level resolved.
	contexts: Arc<KeptContexts>,
}

/// Run `statement`, the write statement unit `unit` of its arena is, in `exec`
/// over a state kept from an earlier run when there is one.
async fn run_write(
	statement: Arc<Program>,
	unit: (usize, UnitId),
	exec: ExecutionContext,
	state: &mut State,
) -> FlowResult<()> {
	let stamp = exec.try_txn().map(|txn| txn.catalog_stamps());
	let (kept, contexts) = {
		let write = state
			.write
			.as_deref_mut()
			.ok_or_else(|| internal("a write body with no write state"))?;
		let outer = write.kept_contexts();
		let at = match write.cascades.iter().position(|pool| pool.unit == unit) {
			Some(at) => at,
			None => {
				write.cascades.push(CascadePool {
					unit,
					stamp,
					states: Vec::new(),
					contexts: outer.unwrap_or_default(),
				});
				write.cascades.len() - 1
			}
		};
		let pool = &mut write.cascades[at];
		if pool.stamp != stamp {
			pool.states.clear();
			pool.contexts = Arc::default();
			pool.stamp = stamp;
		}
		(pool.states.pop(), Arc::clone(&pool.contexts))
	};
	let mut running = match kept {
		Some(running) => running,
		None => fresh_state(&statement, &exec, contexts)?,
	};
	running.permissions_bypassed = exec.root().skip_fetch_perms;
	let caller = exec.clone();
	let (running, ran) = crate::exec::trampoline::nest(async move {
		let (_, ran) = super::super::host::run_group(&statement, 0, &mut running, &exec).await;
		(running, ran)
	})
	.await;
	ran?;
	// A run that changed the catalog does not return its state to the pool.
	let after = caller.try_txn().map(|txn| txn.catalog_stamps());
	if after == stamp
		&& let Some(write) = state.write.as_deref_mut()
		&& let Some(pool) = write.cascades.iter_mut().find(|pool| pool.unit == unit)
		&& pool.stamp == stamp
	{
		pool.states.push(running);
	}
	Ok(())
}

/// A state for a run of `statement`, whose write keeps what it resolves in
/// `contexts`.
fn fresh_state(
	statement: &Program,
	exec: &ExecutionContext,
	contexts: Arc<KeptContexts>,
) -> FlowResult<PooledState> {
	let mut running = super::super::host::statement_state(statement, exec)?;
	if let Some(spec) = statement.groups.first().and_then(|group| group.write.as_ref()) {
		let mut write = Box::new(super::WriteState::new(spec, exec)?);
		write.keeping_in(contexts);
		write.group = Some(0);
		running.group_writes[0] = Some(write);
	}
	Ok(running)
}

/// Run a `THEN` repair: host pipeline `clause`, with the referencing record's
/// id as the current value, `$reference` the deleted record, and one level
/// deeper. The repair is a user-supplied expression, so it runs under the
/// deleting caller's own permissions
/// ([`ExecutionContext::with_caller_perms`]), not the referential-integrity
/// suppression the cascade mechanics run under: the record cleanup those
/// mechanics perform is system-internal, the expression is not. A `RETURN` out
/// of it finishes the repair; a `BREAK` or `CONTINUE` has no loop to leave.
async fn custom(
	program: &Program,
	clause: u16,
	rid: &RecordId,
	referencing: RecordId,
	shown: Option<String>,
	state: &mut State,
) -> FlowResult<()> {
	let exec = held_exec(state)?;
	// A UNIQUE-index conflict the clause raises is redacted before `purge::wrap`
	// stringifies it, so the stored record and its indexed value do not leak to a
	// caller whose reads are permission checked (GHSA-cff7-q66j-4hc8). The
	// caller's own status decides it, taken from the write boundary rather than
	// this suppressed cascade frame.
	let hide = exec.caller_view_checked();
	let frame = exec
		.with_caller_perms()
		.with_params([(purge::REFERENCE, Value::from(rid.clone()))])
		.dive()
		.map_err(|err| purge::wrap(shown.clone(), ControlFlow::Err(err)))?;
	let ran = run_image(program, clause, Value::from(referencing), Some(frame), state, &exec).await;
	match ran {
		Ok(_) | Err(ControlFlow::Return(_)) => Ok(()),
		Err(ControlFlow::Break | ControlFlow::Continue) => Err(purge::wrap(
			shown,
			ControlFlow::Err(anyhow::Error::new(ExecError::InvalidControlFlow)),
		)),
		Err(failure) => Err(purge::wrap(shown, super::hide_conflict_record(failure, hide))),
	}
}

/// Statement-level coalescing scope for `MATERIALIZE INTO` list updates.
#[derive(Default)]
enum CoalesceScope {
	/// Coalescing disabled for this run.
	#[default]
	Disabled,
	/// Single-table inline write whose first record pins the table name.
	AnySingleTable,
	/// Single-table write restricted to `Table`.
	Table(TableName),
}

/// Buffered per-parent `(remove, add)` deltas for one `MATERIALIZE INTO` write unit.
struct MaterializeBatch {
	key: (usize, UnitId),
	units: super::super::UnitTable,
	unit: UnitId,
	base_exec: ExecutionContext,
	parents: BTreeMap<RecordId, BTreeMap<RecordId, bool>>,
}

/// One delta recorded inside an open per-record savepoint, merged into `batches` only when the
/// outermost savepoint releases.
struct StagedDelta {
	key: (usize, UnitId),
	units: super::super::UnitTable,
	unit: UnitId,
	base_exec: ExecutionContext,
	parent: RecordId,
	child: RecordId,
	adding: bool,
}

/// Statement-scoped coalescer for `MATERIALIZE INTO` list updates.
///
/// Enabled only inside [`super::run_write`] when the outer write targets a single table and no
/// per-record expression in the statement can observe another table's stored records between rows.
#[derive(Default)]
pub(super) struct CoalescedMaterialize {
	scope: CoalesceScope,
	outer_program_ptr: usize,
	batches: Vec<MaterializeBatch>,
	staged: Vec<Vec<StagedDelta>>,
	checked_stages: Vec<(usize, bool)>,
	checked_filters: Vec<((usize, UnitId), bool)>,
}

impl CoalescedMaterialize {
	/// Configure statement-level coalescing at the start of [`super::run_write`].
	pub(super) fn begin_statement(
		&mut self,
		program: &Program,
		group: Option<u16>,
		spec: &WriteSpec,
		registry: &FunctionRegistry,
	) {
		self.reset();
		self.outer_program_ptr = std::ptr::from_ref(program) as usize;
		self.scope = statement_coalesce_scope(program, group, spec, registry);
	}

	/// Clear all state after a statement finishes or resets.
	pub(super) fn reset(&mut self) {
		self.scope = CoalesceScope::Disabled;
		self.outer_program_ptr = 0;
		self.batches.clear();
		self.staged.clear();
		self.checked_stages.clear();
		self.checked_filters.clear();
	}

	/// Discard any uncommitted deltas held for open savepoints.
	pub(super) fn discard_staged(&mut self) {
		self.staged.clear();
	}

	/// Open a new savepoint frame mirroring [`super::OpenSavepoints::push`].
	pub(super) fn push_savepoint(&mut self) {
		self.staged.push(Vec::new());
	}

	/// Close the innermost savepoint frame mirroring [`super::OpenSavepoints::close`].
	pub(super) fn close_savepoint(&mut self, rollback: bool) {
		let Some(top) = self.staged.pop() else {
			return;
		};
		if rollback {
			return;
		}
		if let Some(parent_frame) = self.staged.last_mut() {
			parent_frame.extend(top);
		} else {
			for delta in top {
				self.apply_delta(delta);
			}
		}
	}

	fn admits_table(&mut self, table: &TableName) -> bool {
		match &self.scope {
			CoalesceScope::Disabled => false,
			CoalesceScope::Table(expected) => {
				if expected == table {
					true
				} else {
					self.scope = CoalesceScope::Disabled;
					false
				}
			}
			CoalesceScope::AnySingleTable => {
				self.scope = CoalesceScope::Table(table.clone());
				true
			}
		}
	}

	fn stage_is_row_local(&mut self, program: &Program, registry: &FunctionRegistry) -> bool {
		let ptr = std::ptr::from_ref(program) as usize;
		if ptr == self.outer_program_ptr {
			return true;
		}
		if let Some((_, ok)) = self.checked_stages.iter().find(|(seen, _)| *seen == ptr) {
			return *ok;
		}
		let ok = stage_bundle_is_row_local(program, registry);
		self.checked_stages.push((ptr, ok));
		ok
	}

	fn filter_is_row_local(
		&mut self,
		units: &super::super::UnitTable,
		unit: UnitId,
		registry: &FunctionRegistry,
	) -> bool {
		let key = (super::arena_of(units), unit);
		if let Some((_, ok)) = self.checked_filters.iter().find(|(seen, _)| *seen == key) {
			return *ok;
		}
		let ok = units
			.get(unit.0 as usize)
			.is_some_and(|filter| filter_program_is_row_local(filter, registry));
		self.checked_filters.push((key, ok));
		ok
	}

	fn record(&mut self, delta: StagedDelta) {
		if let Some(frame) = self.staged.last_mut() {
			frame.push(delta);
		} else {
			self.apply_delta(delta);
		}
	}

	/// Record that the statement is about to read or load a subject in `table`.
	/// Returns `true` if earlier subjects buffered `MATERIALIZE INTO` deltas for a different
	/// table and they must be flushed before `table` is read from storage.
	pub(super) fn note_subject_table(&mut self, table: &TableName) -> bool {
		match &self.scope {
			CoalesceScope::Disabled => false,
			CoalesceScope::AnySingleTable => {
				self.scope = CoalesceScope::Table(table.clone());
				false
			}
			CoalesceScope::Table(expected) => {
				if expected == table {
					false
				} else {
					self.scope = CoalesceScope::Disabled;
					self.staged.is_empty() && !self.batches.is_empty()
				}
			}
		}
	}

	fn apply_delta(&mut self, delta: StagedDelta) {
		let StagedDelta {
			key,
			units,
			unit,
			base_exec,
			parent,
			child,
			adding,
		} = delta;
		let batch = match self.batches.iter_mut().find(|batch| batch.key == key) {
			Some(batch) => batch,
			None => {
				self.batches.push(MaterializeBatch {
					key,
					units,
					unit,
					base_exec,
					parents: BTreeMap::new(),
				});
				match self.batches.last_mut() {
					Some(batch) => batch,
					None => return,
				}
			}
		};
		batch.parents.entry(parent).or_default().insert(child, adding);
	}
}

/// Flush all buffered `MATERIALIZE INTO` updates accumulated so far in the statement, running at
/// most one `UPDATE` per `(destination_field, parent_record)`.
pub(super) async fn flush_materialized(state: &mut State) -> FlowResult<()> {
	let batches = {
		let Some(write) = state.write.as_deref_mut() else {
			return Ok(());
		};
		if write.materialize.batches.is_empty() {
			return Ok(());
		}
		std::mem::take(&mut write.materialize.batches)
	};
	for batch in batches {
		if batch.parents.is_empty() {
			continue;
		}
		let probe_exec = batch
			.base_exec
			.with_params([crate::exec::materialize::mark()])
			.dive()
			.map_err(ControlFlow::Err)?;
		let admitted =
			state.write.as_deref().is_some_and(|write| write.admitted.contains(&batch.key));
		let statement = if admitted {
			let held = batch.units.get(batch.unit.0 as usize);
			Arc::clone(held.ok_or_else(|| internal("a cascade statement the table does not hold"))?)
		} else {
			let statement = Arc::clone(super::super::host::admitted_unit(
				&batch.units,
				batch.unit,
				&probe_exec,
			)?);
			if let Some(write) = state.write.as_deref_mut() {
				write.admitted.push(batch.key);
			}
			statement
		};
		for (parent, children) in batch.parents {
			let mut remove = Vec::new();
			let mut add = Vec::new();
			for (child, adding) in children {
				if adding {
					add.push(Value::from(child));
				} else {
					remove.push(Value::from(child));
				}
			}
			if remove.is_empty() && add.is_empty() {
				continue;
			}
			let exec = batch
				.base_exec
				.with_params([
					(crate::exec::materialize::PARENT, Value::from(parent)),
					(crate::exec::materialize::REMOVE, Value::Array(Array(remove))),
					(crate::exec::materialize::ADD, Value::Array(Array(add))),
					crate::exec::materialize::mark(),
				])
				.dive()
				.map_err(ControlFlow::Err)?;
			run_found(Arc::clone(&statement), Arc::clone(&batch.units), batch.key, exec, state)
				.await?;
		}
	}
	Ok(())
}

/// Called before loading or scanning subjects of `table`. If earlier subjects in the same
/// statement buffered `MATERIALIZE INTO` deltas for a different table, disables coalescing for
/// the rest of the statement and flushes those deltas before `table` is read from storage.
pub(super) async fn before_subject_table(state: &mut State, table: &TableName) -> FlowResult<()> {
	let should_flush =
		state.write.as_deref_mut().is_some_and(|write| write.materialize.note_subject_table(table));
	if should_flush {
		flush_materialized(state).await?;
	}
	Ok(())
}

/// Determine whether `group` of `program` is a single-table write whose per-record pipelines and
/// clauses cannot read another table's stored records between rows.
fn statement_coalesce_scope(
	program: &Program,
	group: Option<u16>,
	spec: &WriteSpec,
	registry: &FunctionRegistry,
) -> CoalesceScope {
	let mut known_table: Option<TableName> = match &spec.tables {
		Some(tables) => {
			if let Some(linked) = &tables.linked {
				Some(linked.table.clone())
			} else if tables.by_name.is_some()
				|| tables.default.is_some()
				|| tables.tables.is_empty()
			{
				None
			} else if let [(table, _)] = tables.tables.as_slice() {
				Some(table.clone())
			} else {
				return CoalesceScope::Disabled;
			}
		}
		None => None,
	};
	if let Some(data) = &spec.shape.data
		&& !data_shape_is_row_local(program, data, registry)
	{
		return CoalesceScope::Disabled;
	}
	if let Some(dup) = &spec.shape.duplicate_update
		&& !data_shape_is_row_local(program, dup, registry)
	{
		return CoalesceScope::Disabled;
	}
	for pipeline in program.pipelines.iter().filter(|pipeline| pipeline.group == group) {
		if pipeline.enforce.is_some() {
			return CoalesceScope::Disabled;
		}
		if !write_pipeline_source_is_row_local(
			program,
			&pipeline.source,
			&mut known_table,
			registry,
		) {
			return CoalesceScope::Disabled;
		}
		if !code_is_row_local(program, &pipeline.code, registry, true, &[], 0) {
			return CoalesceScope::Disabled;
		}
	}
	match known_table {
		Some(table) => CoalesceScope::Table(table),
		None => CoalesceScope::AnySingleTable,
	}
}

fn same_or_set_table(known: &mut Option<TableName>, table: &TableName) -> bool {
	match known {
		Some(existing) => existing == table,
		None => {
			*known = Some(table.clone());
			true
		}
	}
}

fn write_pipeline_source_is_row_local(
	program: &Program,
	source: &Source,
	known_table: &mut Option<TableName>,
	registry: &FunctionRegistry,
) -> bool {
	match source {
		Source::WriteTargets {
			..
		}
		| Source::WriteInserts {
			..
		}
		| Source::Once
		| Source::Vacant {
			..
		} => true,
		Source::WriteEdges {
			through,
			..
		} => host_scalar_is_row_local(program, through, registry),
		Source::Scan {
			table,
			..
		}
		| Source::Bitmap {
			table,
			..
		}
		| Source::FullText {
			table,
			..
		}
		| Source::Knn {
			table,
			..
		} => same_or_set_table(known_table, table),
		Source::Record {
			table,
			record,
			..
		} => {
			same_or_set_table(known_table, table)
				&& host_scalar_is_row_local(program, record, registry)
		}
		Source::Lookup {
			table,
			key,
			..
		} => {
			same_or_set_table(known_table, table)
				&& match key {
					LookupKey::Scalar(scalar) => {
						host_scalar_is_row_local(program, scalar, registry)
					}
					LookupKey::Parent(_) | LookupKey::Join => false,
				}
		}
		Source::Index {
			index,
			..
		} => same_or_set_table(known_table, &index.definition().table_name),
		Source::IndexUnion {
			branches,
			..
		} => branches
			.iter()
			.all(|branch| same_or_set_table(known_table, &branch.index.definition().table_name)),
		Source::Count {
			..
		}
		| Source::Union(_)
		| Source::Values {
			..
		}
		| Source::Nested {
			..
		}
		| Source::Probe {
			..
		}
		| Source::Sorted {
			..
		}
		| Source::Groups {
			..
		}
		| Source::Split {
			..
		}
		| Source::Join {
			..
		}
		| Source::Changes {
			..
		}
		| Source::LightweightEdges {
			..
		} => false,
	}
}

fn stage_bundle_is_row_local(program: &Program, registry: &FunctionRegistry) -> bool {
	if let Some(spec) = &program.write {
		if let Some(data) = &spec.shape.data
			&& !data_shape_is_row_local(program, data, registry)
		{
			return false;
		}
		if let Some(dup) = &spec.shape.duplicate_update
			&& !data_shape_is_row_local(program, dup, registry)
		{
			return false;
		}
	}
	program.pipelines.iter().all(|pipeline| {
		pipeline.enforce.is_none()
			&& matches!(pipeline.source, Source::Once)
			&& code_is_row_local(program, &pipeline.code, registry, true, &[], 0)
	})
}

fn filter_program_is_row_local(program: &Program, registry: &FunctionRegistry) -> bool {
	if !program.groups.is_empty() || program.write.is_some() || program.pipelines.len() != 1 {
		return false;
	}
	let pipeline: &Pipeline = &program.pipelines[0];
	if pipeline.enforce.is_some() {
		return false;
	}
	let source_ok = match &pipeline.source {
		Source::Once => true,
		Source::Values {
			value,
			..
		} => host_scalar_is_row_local(program, value, registry),
		Source::Scan {
			..
		}
		| Source::Record {
			..
		}
		| Source::Index {
			..
		}
		| Source::Lookup {
			..
		}
		| Source::IndexUnion {
			..
		}
		| Source::Bitmap {
			..
		}
		| Source::FullText {
			..
		}
		| Source::Knn {
			..
		}
		| Source::Count {
			..
		}
		| Source::Union(_)
		| Source::Nested {
			..
		}
		| Source::Probe {
			..
		}
		| Source::Sorted {
			..
		}
		| Source::Groups {
			..
		}
		| Source::Split {
			..
		}
		| Source::Join {
			..
		}
		| Source::Changes {
			..
		}
		| Source::WriteTargets {
			..
		}
		| Source::WriteInserts {
			..
		}
		| Source::WriteEdges {
			..
		}
		| Source::LightweightEdges {
			..
		}
		| Source::Vacant {
			..
		} => false,
	};
	source_ok
		&& code_is_row_local(program, &pipeline.code, registry, true, &[], 0)
		&& program.host_code.iter().all(|hp| {
			hp.enforce.is_none()
				&& matches!(hp.source, Source::Once)
				&& code_is_row_local(program, &hp.code, registry, false, &[], 0)
		})
}

fn host_scalar_is_row_local(
	program: &Program,
	scalar: &HostScalar,
	registry: &FunctionRegistry,
) -> bool {
	match scalar {
		HostScalar::Const(_) => true,
		HostScalar::Code(idx) => host_pipeline_is_row_local(program, *idx, registry, false, &[], 0),
	}
}

fn host_pipeline_is_row_local(
	program: &Program,
	idx: u16,
	registry: &FunctionRegistry,
	row_never_record_id: bool,
	object_params: &[&str],
	depth: u8,
) -> bool {
	if depth > 4 {
		return false;
	}
	let Some(hp) = program.host_code.get(idx as usize) else {
		return false;
	};
	hp.enforce.is_none()
		&& matches!(hp.source, Source::Once)
		&& code_is_row_local(
			program,
			&hp.code,
			registry,
			row_never_record_id,
			object_params,
			depth + 1,
		)
}

fn data_shape_is_row_local(
	program: &Program,
	shape: &DataShape,
	registry: &FunctionRegistry,
) -> bool {
	match shape {
		DataShape::Set(assigns) => assigns.iter().all(|assign| {
			assign.steps.iter().all(|step| match step {
				PlaceStep::Field(_)
				| PlaceStep::Lookup(_)
				| PlaceStep::First
				| PlaceStep::Last
				| PlaceStep::All
				| PlaceStep::Unaddressed => true,
				PlaceStep::Subscript {
					expr,
					..
				} => host_pipeline_is_row_local(program, *expr, registry, true, &[], 0),
				PlaceStep::Where(expr) => {
					host_pipeline_is_row_local(program, *expr, registry, false, &[], 0)
				}
			})
		}),
		DataShape::Unset(_)
		| DataShape::Content
		| DataShape::Replace
		| DataShape::Merge
		| DataShape::Patch => true,
	}
}

fn field_permission_is_row_local(
	program: &Program,
	perm: FieldPermission,
	registry: &FunctionRegistry,
	depth: u8,
) -> bool {
	match perm {
		FieldPermission::Allow | FieldPermission::Deny => true,
		FieldPermission::Predicate(p) => {
			host_pipeline_is_row_local(program, p, registry, true, &[], depth)
		}
	}
}

fn write_instr_is_row_local(
	program: &Program,
	instr: &WriteInstr,
	registry: &FunctionRegistry,
	depth: u8,
) -> bool {
	match instr {
		WriteInstr::ShowImage {
			view,
			..
		} => view.is_none_or(|v| host_pipeline_is_row_local(program, v, registry, true, &[], depth)),
		WriteInstr::SetOutput {
			output,
		} => match output {
			WriteOutput::None | WriteOutput::Null | WriteOutput::Shown(_) | WriteOutput::Diff => {
				true
			}
			WriteOutput::Projection(p) => {
				host_pipeline_is_row_local(program, *p, registry, true, &["before"], depth)
			}
		},
		WriteInstr::Data(di) => match di {
			DataInstr::Snapshot {
				view,
				bare,
				..
			}
			| DataInstr::ApplyPatch {
				view,
				bare,
				..
			} => {
				view.is_none_or(|v| {
					host_pipeline_is_row_local(program, v, registry, true, &[], depth)
				}) && bare.is_none_or(|b| {
					host_pipeline_is_row_local(program, b, registry, true, &[], depth)
				})
			}
			DataInstr::SnapshotKeyParts {
				view,
				..
			} => view
				.is_none_or(|v| host_pipeline_is_row_local(program, v, registry, true, &[], depth)),
			DataInstr::Where {
				pipeline: p,
				..
			} => host_pipeline_is_row_local(program, *p, registry, true, &[], depth),
			DataInstr::ComputeInput {
				pipeline: p,
				binds_input,
			} => {
				let object_params: &[&str] = if *binds_input {
					&["input"]
				} else {
					&[]
				};
				p.is_none_or(|idx| {
					host_pipeline_is_row_local(program, idx, registry, true, object_params, depth)
				})
			}
			DataInstr::GenerateId {
				default: p,
			} => p.is_none_or(|idx| {
				host_pipeline_is_row_local(program, idx, registry, true, &[], depth)
			}),
			DataInstr::Matched
			| DataInstr::JumpIfInput {
				..
			}
			| DataInstr::ApplyInput
			| DataInstr::CheckDataFields
			| DataInstr::StampRecordFields
			| DataInstr::SettleKeyFields
			| DataInstr::MergeSupplied => true,
		},
		WriteInstr::Schema(si) => match si {
			SchemaInstr::Field {
				write,
				..
			} => {
				field_permission_is_row_local(program, write.create, registry, depth)
					&& field_permission_is_row_local(program, write.update, registry, depth)
			}
			SchemaInstr::Default {
				pipeline: p,
			}
			| SchemaInstr::Value {
				pipeline: p,
			}
			| SchemaInstr::Derive {
				pipeline: p,
				..
			} => host_pipeline_is_row_local(program, *p, registry, true, &[], depth),
			SchemaInstr::Asserts {
				pipelines,
			} => pipelines
				.iter()
				.flatten()
				.all(|p| host_pipeline_is_row_local(program, *p, registry, true, &[], depth)),
			SchemaInstr::Observe {
				pipelines,
			} => pipelines
				.iter()
				.all(|p| host_pipeline_is_row_local(program, *p, registry, true, &[], depth)),
			SchemaInstr::Begin {
				..
			}
			| SchemaInstr::NextPlace {
				..
			}
			| SchemaInstr::JumpIfPlaceNone {
				..
			}
			| SchemaInstr::Coerce {
				..
			}
			| SchemaInstr::DeferAssert
			| SchemaInstr::Permit
			| SchemaInstr::Land
			| SchemaInstr::EndField
			| SchemaInstr::Finish {
				..
			}
			| SchemaInstr::Cleanup {
				..
			}
			| SchemaInstr::Cycle {
				..
			} => true,
		},
		WriteInstr::Permissions(gi) => match gi {
			GateInstr::Judge {
				plain,
				derived,
				..
			} => {
				host_pipeline_is_row_local(program, *plain, registry, true, &[], depth)
					&& derived.is_none_or(|d| {
						host_pipeline_is_row_local(program, d, registry, true, &[], depth)
					})
			}
			GateInstr::Tenant
			| GateInstr::JumpIfNoId {
				..
			}
			| GateInstr::JumpIfUnchecked {
				..
			} => true,
		},
		WriteInstr::Observe(oi) => match oi {
			ObserveInstr::Events {
				..
			}
			| ObserveInstr::RecordChange
			| ObserveInstr::Views {
				..
			}
			| ObserveInstr::Lives(_) => true,
		},
		WriteInstr::Storage(sti) => match sti {
			StorageInstr::CheckIndexes {
				lowered,
			}
			| StorageInstr::IndexEntries {
				lowered,
				..
			}
			| StorageInstr::IndexNative {
				lowered,
				..
			} => lowered.per_index.iter().all(|plan| match plan {
				IndexPlan::Removed => true,
				IndexPlan::Entries {
					columns,
					guard,
					..
				} => {
					host_pipeline_is_row_local(program, *columns, registry, true, &[], depth)
						&& guard.is_none_or(|g| {
							host_pipeline_is_row_local(program, g, registry, true, &[], depth)
						})
				}
				IndexPlan::Native {
					columns,
					guard,
					..
				} => {
					host_pipeline_is_row_local(program, *columns, registry, true, &[], depth)
						&& guard.is_none_or(|g| {
							host_pipeline_is_row_local(program, g, registry, true, &[], depth)
						})
				}
			}),
			StorageInstr::JumpIf {
				..
			}
			| StorageInstr::RefuseView
			| StorageInstr::RefuseLightweight {
				..
			}
			| StorageInstr::RefuseTableType {
				..
			}
			| StorageInstr::Clear
			| StorageInstr::Store {
				..
			}
			| StorageInstr::RequireEndpoints
			| StorageInstr::RefuseLightweightEndpoints
			| StorageInstr::DeleteLegacyPointers
			| StorageInstr::WriteEdgeKeys {
				..
			}
			| StorageInstr::CacheEdge
			| StorageInstr::PinEndpoints
			| StorageInstr::RequireUnmovedEndpoints
			| StorageInstr::RewriteInlinePointers
			| StorageInstr::DeleteRecord
			| StorageInstr::PurgePointers
			| StorageInstr::References(_)
			| StorageInstr::SyncReferences {
				..
			}
			| StorageInstr::MarkDocIdPending
			| StorageInstr::ReleaseDocId => true,
		},
		WriteInstr::Record
		| WriteInstr::Gate {
			..
		}
		| WriteInstr::Begin
		| WriteInstr::LoadNamedSubject
		| WriteInstr::JumpIfNew {
			..
		}
		| WriteInstr::JumpIfNotIterationInitial {
			..
		}
		| WriteInstr::SavepointPush
		| WriteInstr::SavepointRelease
		| WriteInstr::SavepointRollback
		| WriteInstr::SavepointEndSkipped
		| WriteInstr::ReachedStore
		| WriteInstr::TryBegin {
			..
		}
		| WriteInstr::TryEnd
		| WriteInstr::ClearMutated
		| WriteInstr::RethrowSignal
		| WriteInstr::Rethrow
		| WriteInstr::ClassifyCreateFailure {
			..
		}
		| WriteInstr::JumpIfDone {
			..
		}
		| WriteInstr::ReloadForUpdate
		| WriteInstr::CarryBegin
		| WriteInstr::CarryEnd
		| WriteInstr::RaiseCarried
		| WriteInstr::End {
			..
		}
		| WriteInstr::JumpIfImport {
			..
		}
		| WriteInstr::JumpIfNoPostImage {
			..
		}
		| WriteInstr::ClearCurrentReduced
		| WriteInstr::DispatchTable {
			..
		} => true,
	}
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RegSafety {
	Unwritten,
	RowOrObject,
	Unsafe,
}

/// Flow- and loop-insensitive classification of registers in `code` that can only ever hold a
/// non-`RecordId`, non-`Array`, non-`Set` value (a row/snapshot object, `NONE`, or a freshly built
/// object), so an [`Instr::Access`] reading a top-level field from them cannot dereference storage.
fn compute_safe_object_regs(
	program: &Program,
	code: &[Instr],
	row_never_record_id: bool,
	object_params: &[&str],
) -> Vec<RegSafety> {
	let mut states = Vec::new();
	let mut copies: Vec<(Reg, Reg)> = Vec::new();
	let mark_safe = |states: &mut Vec<RegSafety>, reg: Reg| {
		let idx = reg as usize;
		if states.len() <= idx {
			states.resize(idx + 1, RegSafety::Unwritten);
		}
		if states[idx] == RegSafety::Unwritten {
			states[idx] = RegSafety::RowOrObject;
		}
	};
	let mark_unsafe = |states: &mut Vec<RegSafety>, reg: Reg| {
		let idx = reg as usize;
		if states.len() <= idx {
			states.resize(idx + 1, RegSafety::Unwritten);
		}
		states[idx] = RegSafety::Unsafe;
	};
	let const_is_object_or_none = |c: u32| -> bool {
		program
			.consts
			.get(c as usize)
			.is_some_and(|v| matches!(v, Value::Object(_) | Value::None | Value::Null))
	};
	if row_never_record_id {
		mark_safe(&mut states, ROW);
	} else {
		mark_unsafe(&mut states, ROW);
	}
	for instr in code {
		match instr {
			Instr::LoadRow {
				dst,
			}
			| Instr::FetchRow {
				dst,
				..
			} => {
				if row_never_record_id {
					mark_safe(&mut states, *dst);
				} else {
					mark_unsafe(&mut states, *dst);
				}
			}
			Instr::NewObject {
				dst,
			}
			| Instr::SeedObject {
				dst,
			}
			| Instr::BuildObject {
				dst,
				..
			} => mark_safe(&mut states, *dst),
			Instr::LoadParam {
				param,
				dst,
				frame,
			} => {
				let safe = frame.is_none()
					&& program.params.get(*param as usize).is_some_and(|spec| {
						spec.guard.is_none() && object_params.contains(&spec.name.as_str())
					});
				if safe {
					mark_safe(&mut states, *dst);
				} else {
					mark_unsafe(&mut states, *dst);
				}
			}
			Instr::Load {
				dst,
				src,
			} => match src {
				Operand::Reg(src_reg) => {
					mark_safe(&mut states, *dst);
					copies.push((*dst, *src_reg));
				}
				Operand::Const(c) if const_is_object_or_none(*c) => mark_safe(&mut states, *dst),
				Operand::Const(_) | Operand::Field(_) => mark_unsafe(&mut states, *dst),
			},
			Instr::DocumentRoot {
				or,
				dst,
			} => {
				if row_never_record_id {
					match or {
						Operand::Reg(src_reg) => {
							mark_safe(&mut states, *dst);
							copies.push((*dst, *src_reg));
						}
						Operand::Const(c) if const_is_object_or_none(*c) => {
							mark_safe(&mut states, *dst);
						}
						Operand::Const(_) | Operand::Field(_) => mark_unsafe(&mut states, *dst),
					}
				} else {
					mark_unsafe(&mut states, *dst);
				}
			}
			Instr::TryNone {
				dst,
				..
			} => {
				if let Some(dst) = dst {
					mark_safe(&mut states, *dst);
				}
			}
			Instr::CoerceField {
				reg: dst,
				..
			}
			| Instr::CompareFieldInt {
				dst,
				..
			}
			| Instr::Compare {
				dst,
				..
			}
			| Instr::Arith {
				dst,
				..
			}
			| Instr::Unary {
				dst,
				..
			}
			| Instr::NewArray {
				dst,
			}
			| Instr::ArrayPush {
				array: dst,
				..
			}
			| Instr::LoadSlot {
				dst,
				..
			}
			| Instr::SortKey {
				dst,
				..
			}
			| Instr::Fetch {
				dst,
				..
			}
			| Instr::Access {
				dst,
				..
			}
			| Instr::Each {
				dst,
				..
			}
			| Instr::CollectPush {
				collection: dst,
				..
			}
			| Instr::Nav {
				dst,
				..
			}
			| Instr::Call {
				dst,
				..
			}
			| Instr::FunctionReturn {
				dst,
				..
			}
			| Instr::FunctionCall {
				dst,
				..
			}
			| Instr::ArrayArg {
				dst,
				..
			}
			| Instr::ClosureReturn {
				dst,
				..
			}
			| Instr::MakeClosure {
				dst,
				..
			}
			| Instr::ClosureField {
				dst,
				..
			}
			| Instr::Invoke {
				dst,
				..
			}
			| Instr::Lookup {
				dst,
				..
			}
			| Instr::Extract {
				dst,
				..
			}
			| Instr::KnnRank {
				dst,
				..
			}
			| Instr::Measure {
				dst,
				..
			}
			| Instr::Mock {
				dst,
				..
			}
			| Instr::Recurse {
				dst,
				..
			}
			| Instr::Destructure {
				dst,
				..
			}
			| Instr::RecordId {
				dst,
				..
			}
			| Instr::Method {
				dst,
				..
			}
			| Instr::MethodClosure {
				dst,
				..
			}
			| Instr::LoadPath {
				dst,
				..
			}
			| Instr::Omit {
				object: dst,
				..
			}
			| Instr::WriteProjection {
				object: dst,
				..
			}
			| Instr::CallIndexFn {
				dst,
				..
			}
			| Instr::Matches {
				dst,
				..
			}
			| Instr::ExternalCall {
				dst,
				..
			}
			| Instr::NewSet {
				dst,
			}
			| Instr::Degree {
				dst,
				..
			}
			| Instr::RepeatRecurse {
				dst,
				..
			}
			| Instr::JudgeCopy {
				dst,
				..
			} => mark_unsafe(&mut states, *dst),
			Instr::FilterBegin {
				items,
				dst,
				..
			}
			| Instr::MapBegin {
				items,
				dst,
				..
			} => {
				mark_unsafe(&mut states, *items);
				mark_unsafe(&mut states, *dst);
			}
			Instr::ElemNext {
				pos,
				elem,
				index,
				..
			} => {
				mark_unsafe(&mut states, *pos);
				mark_unsafe(&mut states, *elem);
				mark_unsafe(&mut states, *index);
			}
			Instr::Next {
				at,
				dst,
				..
			} => {
				mark_unsafe(&mut states, *at);
				mark_unsafe(&mut states, *dst);
			}
			Instr::FunctionBind {
				args,
				params,
				..
			}
			| Instr::ClosureBind {
				args,
				params,
				..
			} => {
				for offset in 0..args.len() {
					if let Ok(offset) = Reg::try_from(offset)
						&& let Some(reg) = params.checked_add(offset)
					{
						mark_unsafe(&mut states, reg);
					}
				}
			}
			Instr::Subquery {
				dst,
				caught,
				..
			} => {
				mark_unsafe(&mut states, *dst);
				if let Some(catch) = caught
					&& let Some(ret) = catch.on_return
				{
					mark_unsafe(&mut states, ret.value);
				}
			}
			Instr::Store(si) => {
				if let StoreInstr::NextId {
					dst,
					..
				}
				| StoreInstr::NewUuid {
					dst,
					..
				} = si
				{
					mark_unsafe(&mut states, *dst);
				}
			}
			Instr::Block(bi) => match bi {
				BlockInstr::RunEmbedded {
					dst,
					..
				}
				| BlockInstr::RunServed {
					dst,
					..
				}
				| BlockInstr::IterNext {
					dst,
					..
				}
				| BlockInstr::RunAnalyzed {
					dst,
					..
				} => mark_unsafe(&mut states, *dst),
				BlockInstr::Bind {
					value,
					..
				}
				| BlockInstr::CoerceKind {
					value,
					..
				} => mark_unsafe(&mut states, *value),
				BlockInstr::Nested {
					dst,
					caught,
					..
				}
				| BlockInstr::Member {
					dst,
					caught,
					..
				} => {
					mark_unsafe(&mut states, *dst);
					if let Some(catch) = caught
						&& let Some(ret) = catch.on_return
					{
						mark_unsafe(&mut states, ret.value);
					}
				}
				BlockInstr::CheckDepth {
					..
				}
				| BlockInstr::Save
				| BlockInstr::Restore
				| BlockInstr::Resolve
				| BlockInstr::Clock
				| BlockInstr::Enter
				| BlockInstr::Return {
					..
				}
				| BlockInstr::IterStart {
					..
				}
				| BlockInstr::Sleep {
					..
				} => {}
			},
			Instr::Ir(ir) => match ir.form() {
				IrForm::Kernel(spec) => mark_unsafe(&mut states, spec.dst),
				IrForm::MemoGet(spec) => mark_unsafe(&mut states, spec.dst),
				IrForm::WriteResume(spec) => {
					for reg in &spec.live {
						mark_unsafe(&mut states, *reg);
					}
				}
				IrForm::BatchRead(_)
				| IrForm::BatchReset {
					..
				}
				| IrForm::SkipRow
				| IrForm::MemoPut(_)
				| IrForm::MemoReset(_)
				| IrForm::MemoTruthy(_)
				| IrForm::WriteCut(_)
				| IrForm::WriteSkip
				| IrForm::WriteOffPath => {}
			},
			Instr::BeginComputing {
				..
			}
			| Instr::LandRow {
				..
			}
			| Instr::BindRow {
				..
			}
			| Instr::JumpIfPermissionsBypassed {
				..
			}
			| Instr::JumpIfFieldInt {
				..
			}
			| Instr::JumpIfCompare {
				..
			}
			| Instr::Throw {
				..
			}
			| Instr::CallAllowed {
				..
			}
			| Instr::FunctionEnter {
				..
			}
			| Instr::Dive {
				..
			}
			| Instr::RequireClosure {
				..
			}
			| Instr::Signal {
				..
			}
			| Instr::MethodResolve {
				..
			}
			| Instr::JumpIfNullish {
				..
			}
			| Instr::JumpIfNone {
				..
			}
			| Instr::JumpIf {
				..
			}
			| Instr::Skip {
				..
			}
			| Instr::Take {
				..
			}
			| Instr::JumpIfLimitReached {
				..
			}
			| Instr::RemoveField {
				..
			}
			| Instr::RemovePath {
				..
			}
			| Instr::SetField {
				..
			}
			| Instr::Emit {
				..
			}
			| Instr::EmitEnd {
				..
			}
			| Instr::BuildObjectEmit {
				..
			}
			| Instr::FilterFieldInt {
				..
			}
			| Instr::FilterCompare {
				..
			}
			| Instr::Filter {
				..
			}
			| Instr::SplitPush {
				..
			}
			| Instr::SortPush {
				..
			}
			| Instr::Distinct {
				..
			}
			| Instr::JoinProbe {
				..
			}
			| Instr::VerdictJump {
				..
			}
			| Instr::VerdictSet {
				..
			}
			| Instr::JoinPair {
				..
			}
			| Instr::GroupKey {
				..
			}
			| Instr::GroupSelect {
				..
			}
			| Instr::AccUpdate {
				..
			}
			| Instr::Jump {
				..
			}
			| Instr::Write(_)
			| Instr::EndRow
			| Instr::StopPipeline
			| Instr::TryEnd
			| Instr::MethodRegion {
				..
			}
			| Instr::PermissionRegion {
				..
			}
			| Instr::GroupFirstNeeded {
				..
			}
			| Instr::GroupFirstSet {
				..
			}
			| Instr::ExternalEnter {
				..
			}
			| Instr::JumpIfNotObject {
				..
			}
			| Instr::JumpIfOpaque {
				..
			}
			| Instr::InvalidControlFlow
			| Instr::JumpIfNotRecordId {
				..
			} => {}
		}
	}
	loop {
		let mut changed = false;
		for &(dst, src) in &copies {
			let src_safe = states.get(src as usize) == Some(&RegSafety::RowOrObject);
			if !src_safe && states.get(dst as usize) == Some(&RegSafety::RowOrObject) {
				states[dst as usize] = RegSafety::Unsafe;
				changed = true;
			}
		}
		if !changed {
			break;
		}
	}
	states
}

fn code_is_row_local(
	program: &Program,
	code: &[Instr],
	registry: &FunctionRegistry,
	row_never_record_id: bool,
	object_params: &[&str],
	depth: u8,
) -> bool {
	let safe_regs = compute_safe_object_regs(program, code, row_never_record_id, object_params);
	code.iter().all(|instr| {
		instr_is_row_local(program, instr, registry, row_never_record_id, &safe_regs, depth)
	})
}

fn instr_is_row_local(
	program: &Program,
	instr: &Instr,
	registry: &FunctionRegistry,
	row_never_record_id: bool,
	safe_regs: &[RegSafety],
	depth: u8,
) -> bool {
	if let Instr::Write(wi) = instr {
		return write_instr_is_row_local(program, wi, registry, depth);
	}
	if let Instr::Ir(ir) = instr {
		return match ir.form() {
			IrForm::Kernel(_)
			| IrForm::BatchReset {
				..
			}
			| IrForm::SkipRow
			| IrForm::MemoGet(_)
			| IrForm::MemoPut(_)
			| IrForm::MemoReset(_)
			| IrForm::MemoTruthy(_)
			| IrForm::WriteResume(_)
			| IrForm::WriteCut(_)
			| IrForm::WriteSkip
			| IrForm::WriteOffPath => true,
			IrForm::BatchRead(_) => false,
		};
	}
	if matches!(instr, Instr::Store(StoreInstr::NextId { .. } | StoreInstr::NewUuid { .. })) {
		return true;
	}
	if let Instr::FetchRow {
		..
	} = instr
	{
		return row_never_record_id;
	}
	if let Instr::JudgeCopy {
		pipeline,
		..
	} = instr
	{
		return host_pipeline_is_row_local(program, *pipeline, registry, true, &[], depth);
	}
	if let Instr::Access {
		src,
		..
	} = instr
	{
		return match src {
			Operand::Reg(reg) => safe_regs.get(*reg as usize) == Some(&RegSafety::RowOrObject),
			Operand::Const(c) => program
				.consts
				.get(*c as usize)
				.is_some_and(|v| matches!(v, Value::Object(_) | Value::None | Value::Null)),
			Operand::Field(_) => false,
		};
	}
	if let Instr::LoadParam {
		param,
		..
	} = instr
	{
		return program.params.get(*param as usize).is_none_or(|spec| {
			spec.guard.is_none_or(|(_, idx, _)| {
				host_pipeline_is_row_local(program, idx, registry, false, &[], depth)
			})
		});
	}
	if matches!(
		instr,
		Instr::Subquery { .. }
			| Instr::Omit { .. }
			| Instr::FunctionEnter { .. }
			| Instr::FunctionBind { .. }
			| Instr::FunctionReturn { .. }
			| Instr::FunctionCall { .. }
			| Instr::Block(
				BlockInstr::RunEmbedded { .. }
					| BlockInstr::Nested { .. }
					| BlockInstr::Member { .. }
			)
	) {
		return false;
	}
	match super::super::leaf::instr(instr, program, registry).0 {
		Class::Leaf => true,
		Class::Kernel(seams) => !seams.contains(&Seam::Storage) && !seams.contains(&Seam::Link),
		Class::NonLeaf(_) | Class::ByOperand => false,
	}
}

/// What one `MATERIALIZE INTO` field of the record in flight needs done, read off the record before
/// the statements that do it run.
struct Pending {
	step: usize,
	previous: Value,
	current: Value,
	/// The images the clause's condition is judged on, when it has one: the record as it was and
	/// as it is, each absent where the record was not or is no longer there.
	before: Option<Value>,
	after: Option<Value>,
}

/// Keep the lists of the `MATERIALIZE INTO` fields of the record in flight in step with it.
///
/// A record is in the list of the record it references while its condition holds, so a field's
/// list changes by the difference between the records the before-image listed itself with and
/// the ones the after-image does. That is one-sided in each direction: a record leaves the lists
/// it was in and no longer belongs to, and joins the ones it was not in. A deleted record
/// (`release`) leaves every list it was in. An import restores the lists with the records they
/// belong to, and a record deleted by the cascade of the delete of the record whose list it is in
/// leaves nothing to keep.
async fn materialize(
	program: &Program,
	steps: &[MaterializeStep],
	release: bool,
	state: &mut State,
) -> FlowResult<()> {
	let units = {
		let write = state
			.write
			.as_deref_mut()
			.ok_or_else(|| internal("a write body with no write state"))?;
		let (_, ctx) = write.in_flight()?;
		if ctx.exec().options().is_some_and(|options| options.import) {
			return Ok(());
		}
		super::super::host::unit_table(program, state, ctx.exec())?
	};
	let (exec, child, pending, coalesce) = {
		let write = state
			.write
			.as_deref_mut()
			.ok_or_else(|| internal("a write body with no write state"))?;
		let (row, ctx) = write.in_flight()?;
		let exec = ctx.exec().clone();
		let child = deleted(row)?;
		let creating = row.initial.is_none();
		if !release && row.initial == row.current {
			return Ok(());
		}
		let mut pending = Vec::new();
		for (at, step) in steps.iter().enumerate() {
			let (previous, current) = if release {
				(row.current.pick(&step.field), Value::None)
			} else {
				(row.initial.pick(&step.field), row.current.pick(&step.field))
			};
			if step.filter.is_none() && previous == current {
				continue;
			}
			let (before, after) = match (step.filter, release) {
				(None, _) => (None, None),
				(Some(_), true) => (Some(row.current.clone()), None),
				(Some(_), false) => {
					((!creating).then(|| row.initial.clone()), Some(row.current.clone()))
				}
			};
			pending.push(Pending {
				step: at,
				previous,
				current,
				before,
				after,
			});
		}
		if pending.is_empty() {
			return Ok(());
		}
		let registry = exec.function_registry();
		let coalesce = ctx.events.is_empty()
			&& ctx.views.is_empty()
			&& ctx.lives.is_empty()
			&& ctx.materialized.is_empty()
			&& steps.iter().all(|step| step.table != ctx.table.name)
			&& write.materialize.admits_table(&ctx.table.name)
			&& write.materialize.stage_is_row_local(program, registry)
			&& steps.iter().all(|step| {
				step.filter.is_none_or(|unit| {
					write.materialize.filter_is_row_local(&units, unit, registry)
				})
			});
		(exec, child, pending, coalesce)
	};
	if !coalesce {
		let can_flush = state.write.as_deref().is_some_and(|write| {
			write.materialize.staged.is_empty() && !write.materialize.batches.is_empty()
		});
		if can_flush {
			flush_materialized(state).await?;
		}
	}
	let deleting = exec.ctx().value(purge::PURGE_DELETED).cloned();
	let base_exec = exec.with_perms_suppressed(true);
	let arena = super::arena_of(&units);
	for work in pending {
		let step = &steps[work.step];
		let listed = |value: &Value| -> Vec<RecordId> {
			if let Value::RecordId(id) = value {
				return if id.table == step.table {
					vec![id.clone()]
				} else {
					Vec::new()
				};
			}
			let mut ids: Vec<&RecordId> = if let Value::Array(items) = value {
				items.iter().filter_map(|v| v.as_record()).collect()
			} else if let Value::Set(items) = value {
				items.iter().filter_map(|v| v.as_record()).collect()
			} else {
				return Vec::new();
			};
			ids.retain(|id| id.table == step.table);
			ids.sort();
			ids.dedup();
			ids.into_iter().cloned().collect()
		};
		let was = match (step.filter, work.before) {
			(Some(unit), Some(image)) => {
				if judged(program, unit, &exec, image, state).await? {
					listed(&work.previous)
				} else {
					Vec::new()
				}
			}
			(Some(_), None) => Vec::new(),
			(None, _) => listed(&work.previous),
		};
		let now = match (step.filter, work.after) {
			(Some(unit), Some(image)) => {
				if judged(program, unit, &exec, image, state).await? {
					listed(&work.current)
				} else {
					Vec::new()
				}
			}
			(Some(_), None) => Vec::new(),
			(None, _) => listed(&work.current),
		};
		let left: Vec<&RecordId> = was.iter().filter(|id| now.binary_search(id).is_err()).collect();
		let joined: Vec<&RecordId> =
			now.iter().filter(|id| was.binary_search(id).is_err()).collect();
		if left.is_empty() && joined.is_empty() {
			continue;
		}
		if coalesce {
			let write = state
				.write
				.as_deref_mut()
				.ok_or_else(|| internal("a write body with no write state"))?;
			let key = (arena, step.write);
			for (adding, ids) in [(false, left), (true, joined)] {
				for parent in ids {
					if deleting
						.as_ref()
						.is_some_and(|deleted| deleted == &Value::from(parent.clone()))
					{
						continue;
					}
					write.materialize.record(StagedDelta {
						key,
						units: Arc::clone(&units),
						unit: step.write,
						base_exec: base_exec.clone(),
						parent: parent.clone(),
						child: child.clone(),
						adding,
					});
				}
			}
		} else {
			for (adding, ids) in [(false, left), (true, joined)] {
				for parent in ids {
					if deleting
						.as_ref()
						.is_some_and(|deleted| deleted == &Value::from(parent.clone()))
					{
						continue;
					}
					let (remove, add) = if adding {
						(Vec::new(), vec![Value::from(child.clone())])
					} else {
						(vec![Value::from(child.clone())], Vec::new())
					};
					let frame = base_exec.with_params([
						(crate::exec::materialize::PARENT, Value::from(parent.clone())),
						(crate::exec::materialize::REMOVE, Value::Array(Array(remove))),
						(crate::exec::materialize::ADD, Value::Array(Array(add))),
						crate::exec::materialize::mark(),
					]);
					run_statement(program, step.write, frame, state).await?;
				}
			}
		}
	}
	Ok(())
}

/// Whether the condition of a `MATERIALIZE INTO` clause, statement `unit`, holds for `image`.
async fn judged(
	program: &Program,
	unit: UnitId,
	exec: &ExecutionContext,
	image: Value,
	state: &mut State,
) -> FlowResult<bool> {
	let frame = exec
		.with_perms_suppressed(true)
		.with_params([(crate::exec::materialize::IMAGE, image)])
		.refusing_writes(crate::dbs::NoWriteFrame::ComputedField);
	let rows = run_statement(program, unit, frame, state).await.map_err(|err| {
		if let ControlFlow::Err(err) = err {
			ControlFlow::Err(match err.downcast::<ExecError>() {
				Ok(err) => {
					if let ExecError::SchemaClauseEffect {
						construct,
						..
					} = err
					{
						ExecError::SchemaClauseEffect {
							clause: "MATERIALIZE INTO".to_owned(),
							construct,
						}
						.into()
					} else {
						err.into()
					}
				}
				Err(err) => err,
			})
		} else {
			err
		}
	})?;
	Ok(if let Value::Array(rows) = &rows {
		rows.0.first().is_some_and(Value::is_truthy)
	} else {
		rows.is_truthy()
	})
}
