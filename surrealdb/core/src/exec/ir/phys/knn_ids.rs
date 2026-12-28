//! Whether an index-backed KNN search or full-text scan builds its rows from the record ids it
//! returns.
//!
//! A `phys.knn_scan` or `phys.full_text_scan` whose rows need nothing of their records but the id
//! need not read them: the search already holds each id. [`run`] states this as the scan's
//! `ids_only` attribute, from the container the physical rewrites left. A scan is ids-only exactly
//! when all of the following hold:
//!
//! - It reads the current version, and its search judges no candidate on its record (a KNN scan has
//!   no filter; a full-text scan judges none).
//! - Its rows reach one `phys.loop` of kind `Select`, past ops that hand every row on as it is (a
//!   `Select` loop that only yields its element, a `phys.limit`, a `phys.sort`, the end of a
//!   pipeline), each read by one op alone; that loop's body and each sort's keys are field reads,
//!   literals and `search::score` calls, and in the body `search::highlight` and `search::offsets`
//!   calls too, and nothing else: any other call or a method may read the row without naming a
//!   field (`type::field`), and the table's permission and its layers read the record. A
//!   `search::score` call reads the row's record id alone; a `search::highlight` or
//!   `search::offsets` call reads the whole row.
//! - The loop's body and the sorts' keys read no field of a row but `id`
//!   ([`liveness::pipeline_demand`](crate::exec::ir::analysis::liveness::pipeline_demand)).
//! - Every definition of the table's `id` field reads as stored: it is not `COMPUTED` and its
//!   `SELECT` permission is `FULL`.
//!
//! The pass also states a full-text scan's `reaches_sort` attribute: the conditions above but the
//! last two, whatever the rows read of their records, and with a loop body of any expressions and
//! projections. The body runs on the rows the sorts keep and hands each on once, whatever it
//! computes of them, so it drops none; the sorts' keys run on every row and stay as plain as above.
//! Its rows then reach the sorts on the way and
//! the loop's body one for one, and none is dropped between them: no filter, permission, layer or
//! other op stands there, and at the current version every id a hit resolves to names a record of
//! the snapshot, whose deletion removes the doc-id mapping. A sort keeping the best `k` scores of
//! the scan's clause then keeps no hit scoring below the `k`-th best of all of them, which the scan
//! relies on to pass those over before reading their records.
//!
//! The attributes decide whether the records are read and which hits are passed over; neither
//! changes a result where its conditions hold.

#![deny(clippy::wildcard_enum_match_arm)]

use super::access::ReadVersion;
use super::ops::PhysOp;
use crate::exec::ir::analysis::{liveness, multiplicity};
use crate::exec::ir::core::facts::FactCache;
use crate::exec::ir::core::ir::{Ir, Walk, WalkOrder};
use crate::exec::ir::core::rewriter::Rewriter;
use crate::exec::ir::core::walk::ops_in;
use crate::exec::ir::error::IrError;
use crate::exec::ir::expr::ops::ExprOp;
use crate::exec::ir::iface::catalog::{CatalogAnswer, PhysCx, SourceKey};
use crate::exec::ir::iface::effects::FieldSet;
use crate::exec::ir::iface::frame::Snapshot;
use crate::exec::ir::iface::ids::{OpId, RegionId, ValueId};
use crate::exec::ir::logical::ops::LoopKind;
use crate::exec::ir::op_kind::OpKind;

/// States whether every KNN or full-text scan of `ir` builds its rows from ids, and whether every
/// row of a full-text scan reaches the sorts above it, and answers the number of scans whose
/// attributes changed.
pub(crate) fn run(ir: &mut Ir, facts: &mut FactCache, cx: &PhysCx<'_>) -> Result<usize, IrError> {
	let mut scans = Vec::new();
	ir.walk(ir.top(), WalkOrder::PreOrder, &mut |op| {
		match ir.op(op).map(|data| &data.kind) {
			Some(OpKind::Phys(PhysOp::KnnScan(attrs))) => scans.push((op, attrs.ids_only, None)),
			Some(OpKind::Phys(PhysOp::FullTextScan(attrs))) => {
				scans.push((op, attrs.ids_only, Some(attrs.reaches_sort)))
			}
			Some(_) | None => {}
		}
		Walk::Continue
	});
	let decided: Vec<(OpId, bool, Option<bool>)> = scans
		.into_iter()
		.filter_map(|(scan, held, held_reach)| {
			let found = structure(ir, scan);
			let ids_only = found.as_ref().is_some_and(|found| ids_only(ir, cx, scan, found));
			let reaches = held_reach.map(|_| found.is_some());
			(ids_only != held || reaches != held_reach).then_some((scan, ids_only, reaches))
		})
		.collect();
	let changed = decided.len();
	let mut rw = Rewriter::new(ir, facts);
	for (scan, ids_only, reaches) in decided {
		rw.update_kind(scan, |kind| {
			if let OpKind::Phys(PhysOp::KnnScan(attrs)) = kind {
				attrs.ids_only = ids_only;
			} else if let OpKind::Phys(PhysOp::FullTextScan(attrs)) = kind {
				attrs.ids_only = ids_only;
				attrs.reaches_sort = reaches.unwrap_or(false);
			}
		})?;
	}
	Ok(changed)
}

/// What [`structure`] finds of a scan's rows: the loop's body and element, the body's ops before
/// the `phys.yield` that ends it, and the sorts on the way.
struct Structure {
	element: ValueId,
	steps: Vec<OpId>,
	sorts: Vec<OpId>,
	/// Whether the body reads plainly ([`reads_plainly`]), as building a row from an id needs. A
	/// body that does not still hands on every row it is handed, once.
	plain: bool,
}

/// The way a scan's rows reach its `Select` loop, where the module's conditions on the way hold:
/// the scan reads the current version, its rows reach one `Select` loop past ops that hand every
/// row on as it is, each sort's keys read plainly ([`reads_plainly`]), the body's own ops are
/// expressions and projections, which hand on a value for the row they are run for and run only on
/// the rows the sorts keep, and the body ends in a `phys.yield` of what its last op delivers.
/// `None` otherwise.
fn structure(ir: &Ir, scan: OpId) -> Option<Structure> {
	let data = ir.op(scan)?;
	if !matches!(ir.snapshot(data.snapshot), Some(Snapshot::Current)) {
		return None;
	}
	let [rows] = data.results.as_slice() else {
		return None;
	};
	let mut sorts = Vec::new();
	let reader = projecting_loop(ir, *rows, &mut sorts)?;
	let body = multiplicity::loop_body(ir, reader)?;
	let element = multiplicity::loop_element(ir, reader)?;
	let plain = reads_plainly(ir, body, true);
	for sort in &sorts {
		if !ir.op(*sort)?.regions.iter().all(|region| reads_plainly(ir, *region, false)) {
			return None;
		}
	}
	// The body's ops before the `phys.yield` that ends it, which must yield what the last of them
	// delivers: the demand then follows every row the body hands on.
	let mut steps: Vec<OpId> = ops_in(ir, body).collect();
	let end = ir.op(steps.pop()?)?;
	let last = steps.last().and_then(|op| ir.op(*op)).and_then(|data| data.results.first());
	if !matches!(end.kind, OpKind::Phys(PhysOp::Yield)) || end.operands.first() != last {
		return None;
	}
	// Each op of the body's own is an expression or a projection: nothing at that level filters,
	// repeats or yields the row but the `phys.yield` that ends it.
	let hands_on = steps.iter().all(|op| {
		matches!(
			ir.op(*op).map(|data| &data.kind),
			Some(OpKind::Expr(_) | OpKind::Phys(PhysOp::Project(_)))
		)
	});
	if !plain && !hands_on {
		return None;
	}
	Some(Structure {
		element,
		steps,
		sorts,
		plain,
	})
}

/// Whether the KNN or full-text scan `scan`, whose rows reach their loop as `found` holds
/// ([`structure`]), meets the conditions of the module.
fn ids_only(ir: &Ir, cx: &PhysCx<'_>, scan: OpId, found: &Structure) -> bool {
	let Some(data) = ir.op(scan) else {
		return false;
	};
	let (table, clauses) = if let OpKind::Phys(PhysOp::KnnScan(attrs)) = &data.kind {
		if attrs.filter.is_some() {
			return false;
		}
		(&attrs.table, &attrs.read)
	} else if let OpKind::Phys(PhysOp::FullTextScan(attrs)) = &data.kind {
		(&attrs.table, &attrs.read)
	} else {
		return false;
	};
	let Structure {
		element,
		steps,
		sorts,
		plain,
	} = found;
	if !plain {
		return false;
	}
	// Each sort on the way reads its keys off the rows it hands on, ahead of the loop's body.
	let mut runs: Vec<(ValueId, &[OpId])> = Vec::with_capacity(sorts.len() + 1);
	for sort in sorts {
		let Some(input) = ir.op(*sort).and_then(|data| data.operands.first().copied()) else {
			return false;
		};
		runs.push((input, std::slice::from_ref(sort)));
	}
	runs.push((*element, steps.as_slice()));
	let demand = liveness::pipeline_demand(ir, runs[0].0, &runs);
	let reads_only_id = if let FieldSet::Some(names) = &demand.stored {
		names.iter().all(|name| name.as_str() == "id")
	} else {
		false
	};
	reads_only_id && demand.computed.is_empty() && id_reads_as_stored(cx, table, clauses)
}

/// Whether the ops of `region` are a projection of field reads, literals and `search::score`,
/// `search::highlight` and `search::offsets` calls and nothing else: any other call, a method or
/// any other op may read the row without naming a field (`type::field`), and a permission filter
/// or a layer reads the record. A `search::score` call reads the row's record id alone
/// ([`liveness::record_id_scorer_row_names`]). A `search::highlight` or `search::offsets` call
/// reads the row's record and the scan's match state for it, and hands on a value for every row:
/// the demand counts it as a use of the whole row, so a scan whose rows it reads builds no row from
/// an id alone. Such a call is admitted in the loop's `body` alone, which runs on the rows the sort
/// keeps: it may fail, and a sort key runs on every row the sort is handed, so a floor passing a
/// row over would pass over its failure.
fn reads_plainly(ir: &Ir, region: RegionId, body: bool) -> bool {
	let mut plain = true;
	ir.walk(region, WalkOrder::PreOrder, &mut |op| {
		let Some(kind) = ir.op(op).map(|data| &data.kind) else {
			plain = false;
			return Walk::Stop;
		};
		let admitted = matches!(
			kind,
			OpKind::Phys(PhysOp::Project(_) | PhysOp::Yield)
				| OpKind::Expr(
					ExprOp::Field { .. }
						| ExprOp::Access { .. }
						| ExprOp::Doc | ExprOp::Literal(_)
						| ExprOp::Yield
				)
		) || liveness::record_id_scorer_row_names(kind).is_some()
			|| (body && reads_match_state(kind));
		if !admitted {
			plain = false;
			return Walk::Stop;
		}
		Walk::Continue
	});
	plain
}

/// Whether `kind` is a call of `search::highlight` or `search::offsets`, which read the row they
/// are called for and the match state of the scan that yielded it.
fn reads_match_state(kind: &OpKind) -> bool {
	matches!(
		kind,
		OpKind::Expr(ExprOp::Call(attrs))
			if matches!(
				&attrs.function,
				crate::expr::Function::Normal(name)
					if name == "search::highlight" || name == "search::offsets"
			)
	)
}

/// The `Select` loop that reads the rows `rows` holds, past the ops that hand every row on as it
/// is: a `Select` loop whose body only yields its element, a `phys.limit` (whose bounds are
/// evaluated once and read no row), a `phys.sort` (pushed onto `sorts`, whose keys the caller
/// judges) and the `phys.yield` that ends a pipeline, whose rows the pipeline's result holds. Each
/// value on the way has one reader, which reads it as its input. `None` where another op reads the
/// rows, or several do.
fn projecting_loop(ir: &Ir, rows: ValueId, sorts: &mut Vec<OpId>) -> Option<OpId> {
	/// The most ops passed on the way, past which the rows are taken to be read otherwise.
	const MOST_PASSED: usize = 8;
	let mut rows = rows;
	for _ in 0..MOST_PASSED {
		let [read] = ir.uses(rows) else {
			return None;
		};
		if read.operand != 0 {
			return None;
		}
		let user = read.user;
		let data = ir.op(user)?;
		if let OpKind::Phys(PhysOp::Loop {
			kind: LoopKind::Select,
			..
		}) = &data.kind
		{
			if !hands_on_its_element(ir, user) {
				return Some(user);
			}
			rows = *data.results.first()?;
		} else if let OpKind::Phys(PhysOp::Limit {
			..
		}) = &data.kind
		{
			rows = *data.results.first()?;
		} else if let OpKind::Phys(PhysOp::Sort(_)) = &data.kind {
			sorts.push(user);
			rows = *data.results.first()?;
		} else if let OpKind::Phys(PhysOp::Yield) = &data.kind {
			let pipeline = ir.parent_op(ir.enclosing_region(user))?;
			let pipeline_data = ir.op(pipeline)?;
			if !matches!(pipeline_data.kind, OpKind::Phys(PhysOp::Pipeline(_))) {
				return None;
			}
			rows = *pipeline_data.results.first()?;
		} else {
			return None;
		}
	}
	None
}

/// Whether the body of the loop `loop_op` holds nothing but the `phys.yield` of its element.
fn hands_on_its_element(ir: &Ir, loop_op: OpId) -> bool {
	let (Some(body), Some(element)) =
		(multiplicity::loop_body(ir, loop_op), multiplicity::loop_element(ir, loop_op))
	else {
		return false;
	};
	let mut ops = ops_in(ir, body);
	match (ops.next(), ops.next()) {
		(Some(only), None) => ir.op(only).is_some_and(|data| {
			matches!(data.kind, OpKind::Phys(PhysOp::Yield))
				&& data.operands.as_slice() == [element]
		}),
		_ => false,
	}
}

/// Whether every definition of the `id` field of the scanned table reads as stored, as the
/// physical catalog answers for the scan's read.
fn id_reads_as_stored(
	cx: &PhysCx<'_>,
	table: &crate::val::TableName,
	read: &super::ops::ReadClauses,
) -> bool {
	use crate::expr::part::Part;
	let key: SourceKey = (table.clone(), read.with.clone(), ReadVersion::Current);
	let CatalogAnswer::Found(answers) = cx.physical.table_answers(&key) else {
		return false;
	};
	answers
		.fields
		.iter()
		.filter(|field| {
			if let [Part::Field(root), rest @ ..] = field.name.0.as_slice()
				&& rest.iter().all(|part| matches!(part, Part::Field(_) | Part::All))
			{
				return root.as_str() == "id";
			}
			true
		})
		.all(|field| {
			field.computed.is_none()
				&& matches!(field.select_permission, crate::catalog::Permission::Full)
		})
}
