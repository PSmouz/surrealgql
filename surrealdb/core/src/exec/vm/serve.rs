//! Code a program reaches only at run time, served from the compile cache.
//!
//! Some code is reached only once a program runs, through an expression the
//! program did not compile: the body of a user-defined function a compiled
//! expression calls without a body planned with it, an analyzer's
//! `FUNCTION` call, an API's handler, an expression reached through
//! [`crate::exec::entry`] — a schema statement's name, an `ACCESS`
//! statement's subject — and the query text `eval::surql` and `eval::gql`
//! evaluate, run as a nested query ([`crate::exec::compiles::nested_query`]).
//! Each is compiled from text the catalog or the query carries, so the
//! compile cache keeps it by that text, compared whole
//! ([`super::compile_cache::UnitObject::Expr`],
//! [`super::compile_cache::UnitObject::Statement`],
//! [`super::compile_cache::UnitObject::FrontEnd`]), with one compilation per
//! frame — the class of the principal it is compiled for and the permission
//! contract — and checks what else the compilation read, and the context
//! values it folded in, before serving it. A running program therefore
//! compiles such code only on the cache's miss, once per key and frame
//! ([`crate::exec::compiles::serving_fault`]).
//!
//! Code is compiled for the permission frame it is reached in: where `exec`
//! reads with permissions off — a permission clause, an API's chain, an
//! event's body — the planner plants no permission filter and no field guard
//! over what the code reads, as the runtime enforces none there; the frame's
//! key carries the same flag, so the two compilations are kept apart.
//!
//! A compilation is served to every principal of the frame's class, so it
//! reads the session's own values — `$auth`, `$access`, `$token`,
//! `$session` — when it runs and never folds them
//! ([`crate::exec::planner::Planner::reading_session_values`]). The one
//! exception is a request's own top-level statement, which folds them and is
//! kept under the values it folded ([`request_statement`]). A statement the
//! request keeps for later requests also reads the record keys its sources
//! name when it runs ([`kept_request_statement`]).
//!
//! An expression reached where no database is selected names no database to
//! key by: it is compiled on each miss, never kept.

use std::sync::Arc;

use super::compile_cache::{
	BuildRef, KeptOp, ObjectRef, ObjectVersion, SourceClass, UnitKeyRef, UnitObject,
};
use super::program::{FrameRef, UnitFrame};
use crate::exec::{Clause, ExecOperator, ExecutionContext};
use crate::expr::logical::{LogicalExpr, LogicalOp};

/// The key `object` is kept under for code compiled in `exec`, and the frame
/// it is compiled for, for `principal`; `None` where `exec` runs in no
/// database.
fn key_of<'a>(
	exec: &'a ExecutionContext,
	object: ObjectRef<'a>,
	principal: Option<&crate::iam::Auth>,
) -> Option<(UnitKeyRef<'a>, FrameRef<'a>)> {
	let db_ctx = exec.database().ok()?;
	let (ns, db) = (db_ctx.ns_name(), db_ctx.db_name());
	let frame = FrameRef {
		class_digest: UnitFrame::digest(exec.ctx().auth_enabled(), principal, Some(ns), Some(db)),
		ns: Some(ns),
		db: Some(db),
		perms_suppressed: exec.root().perms_suppressed,
		checked: true,
	};
	let key = UnitKeyRef {
		ns,
		db,
		ids: (db_ctx.ns_ctx.ns.namespace_id, db_ctx.db.database_id),
		object,
		version: ObjectVersion::Inline,
		build: BuildRef::current(exec.ctx().capabilities()),
	};
	Some((key, frame))
}

/// The parameters `visit` names, which a compilation may fold the planning
/// context's values of: what the unit it makes depends on besides the
/// catalog.
fn params_of(
	visit: impl FnOnce(&mut dyn FnMut(&LogicalExpr)),
) -> std::collections::BTreeSet<String> {
	let mut names = std::collections::BTreeSet::new();
	visit(&mut |expr| {
		let _ = expr.visit_deep(&mut |node| {
			if let LogicalExpr::Param(param) = node {
				names.insert(param.as_str().to_owned());
			}
			std::ops::ControlFlow::<()>::Continue(())
		});
	});
	names
}

/// The parameters statement `op` names, which its compilation may fold the
/// planning context's values of: those its expressions read, at any depth, and
/// those it reads its rows from, a source of `FROM $name` among them.
pub(crate) fn statement_params(op: &LogicalOp) -> std::collections::BTreeSet<String> {
	let mut names = params_of(|visit| {
		let _ = op.visit_scalars_deep(&mut |scalar| {
			visit(scalar);
			Ok::<(), std::convert::Infallible>(())
		});
	});
	let _ = op.visit_ops_deep(&mut |node| {
		if let LogicalOp::Source(crate::expr::logical::LogicalSource {
			source: crate::expr::logical::SourceRef::Param(param),
			..
		}) = node
		{
			names.insert(param.as_str().to_owned());
		}
		std::ops::ControlFlow::<()>::Continue(())
	});
	names
}

/// `compile`, served from the compile cache under `key` for `frame` in
/// `exec`: what it compiled is kept with the catalog state the compilation
/// read and the values the context held for `params`, and served while they
/// hold. Every compilation is a miss of the cache, counted as one
/// ([`crate::exec::compiles::serving_fault`]).
/// `memo`, the shared plan of a statement `key` names, is served first the unit
/// it was last served as by this cache, under the same checks
/// ([`super::compile_cache::UnitCache::get_or_compile_memo`]).
async fn served<V, Fut>(
	exec: &ExecutionContext,
	cache: &super::compile_cache::UnitCache<V>,
	keyed: Option<(UnitKeyRef<'_>, FrameRef<'_>)>,
	memo: Option<&KeptOp>,
	params: impl FnOnce() -> std::collections::BTreeSet<String> + Send,
	compile: impl FnOnce() -> Fut + Send,
) -> anyhow::Result<V>
where
	V: Clone + Send + Sync + 'static,
	Fut: std::future::Future<Output = anyhow::Result<V>> + Send,
{
	let txn = exec.try_txn();
	let compile = || {
		crate::exec::compiles::serving_fault(async {
			let recording = txn.as_ref().map(|txn| txn.record_catalog_reads());
			let value = compile().await?;
			let reads = recording.map(|recording| recording.finish());
			let deps = match (reads, &txn) {
				(Some(reads), Some(txn)) if !txn.speculating() => {
					match crate::exec::catalog_deps::CatalogDeps::resolve(txn, &reads).await {
						Some(deps) => {
							super::units::ContextDeps::resolve(txn, &reads, exec.ctx(), params())
								.await
								.map(|context| {
									(
										deps,
										context.without(crate::exec::planner::UNIT_RUNTIME_PARAMS),
									)
								})
						}
						None => None,
					}
				}
				_ => None,
			};
			anyhow::Ok((value, deps))
		})
	};
	match (keyed, &txn) {
		(Some((key, frame)), Some(txn)) if !txn.speculating() => match memo {
			Some(op) => {
				crate::exec::compiles::seam(cache.get_or_compile_memo(
					op,
					key,
					frame,
					txn,
					exec.ctx(),
					compile,
				))
				.await
			}
			None => {
				crate::exec::compiles::seam(cache.get_or_compile_ref(
					key,
					frame,
					txn,
					exec.ctx(),
					compile,
				))
				.await
			}
		},
		_ => Ok(compile().await?.0),
	}
}

/// `expr` compiled for an evaluation in `exec` at re-entry depth `depth`,
/// for `principal`, served from the compile cache; see the module.
pub(crate) async fn expr(
	exec: &ExecutionContext,
	expr: LogicalExpr,
	principal: Option<Arc<crate::iam::Auth>>,
	depth: u32,
) -> anyhow::Result<Clause> {
	expr_binding(exec, expr, principal, depth, Vec::new()).await
}

/// [`expr`] for an expression evaluated with the names `bound` bound around
/// it, which it reads when it runs: they are neither folded into the
/// compilation nor held as values it depends on, so one compilation serves
/// every binding of them.
pub(crate) async fn expr_binding(
	exec: &ExecutionContext,
	expr: LogicalExpr,
	principal: Option<Arc<crate::iam::Auth>>,
	depth: u32,
	bound: Vec<String>,
) -> anyhow::Result<Clause> {
	let Some(units) = exec.ctx().compiled_units() else {
		return compile_expr(exec, expr, principal, depth, &bound).await;
	};
	let expr = Arc::new(expr);
	let mut params = params_of(|visit| visit(&expr));
	params.retain(|name| !bound.contains(name));
	let object = UnitObject::Expr {
		expr: Arc::clone(&expr),
		depth,
		shadowed: bound.clone(),
	};
	let keyed = key_of(exec, ObjectRef::of(&object), principal.as_deref());
	served(
		exec,
		units.exprs(),
		keyed,
		None,
		move || params,
		|| compile_expr(exec, (*expr).clone(), principal.clone(), depth, &bound),
	)
	.await
}

async fn compile_expr(
	exec: &ExecutionContext,
	expr: LogicalExpr,
	principal: Option<Arc<crate::iam::Auth>>,
	depth: u32,
	bound: &[String],
) -> anyhow::Result<Clause> {
	Ok(crate::exec::planner::compile_unit_expr(expr, exec, principal, depth, bound).await?)
}

/// `op`, a statement planned for a run in `exec` at re-entry depth `depth`,
/// for `principal`, with the names `shadowed`, and the session's own values,
/// read when it runs rather than folded, served from the compile cache; see
/// the module. A planner that declines the statement fails it.
///
/// The statement's value is handed to the caller whole, and every caller reads it as a value: an
/// access method's `SIGNIN` or `AUTHENTICATE` clause takes its first record, `eval::surql` returns
/// it to the expression that called it, and an API handler answers it. Its rows therefore keep the
/// order they are bound in, as a top-level `LET`'s value does.
pub(crate) async fn statement(
	exec: &ExecutionContext,
	op: LogicalOp,
	principal: Option<Arc<crate::iam::Auth>>,
	depth: u32,
	shadowed: Vec<String>,
) -> anyhow::Result<Arc<dyn ExecOperator>> {
	statement_in(
		exec,
		super::units::CompiledUnits::statements,
		false,
		KeptOp::new(Arc::new(op)),
		principal,
		depth,
		shadowed,
		true,
		Vec::new(),
	)
	.await
}

/// [`statement`], kept in the cache `cache` picks from the node's units, and
/// planned as the statement of a request where `request_root`. `binds_rows` is
/// whether the statement is the value of a top-level `LET`, whose plan states
/// that its rows arrive in the order they were bound. Such a plan differs from
/// the same statement's anywhere else, so the cache keeps it under `binds_rows`
/// as well. `sources` are the names among `shadowed` the statement reads as its
/// source, with the class of each one's value, which the cache keeps it under
/// too.
#[expect(
	clippy::too_many_arguments,
	reason = "the statement, the cache and frame it is planned for, and how its rows are read"
)]
async fn statement_in(
	exec: &ExecutionContext,
	cache: fn(
		&super::units::CompiledUnits,
	) -> &super::compile_cache::UnitCache<Arc<dyn ExecOperator>>,
	request_root: bool,
	kept: KeptOp,
	principal: Option<Arc<crate::iam::Auth>>,
	depth: u32,
	mut shadowed: Vec<String>,
	binds_rows: bool,
	sources: Vec<(String, SourceClass)>,
) -> anyhow::Result<Arc<dyn ExecOperator>> {
	for name in crate::exec::planner::UNIT_RUNTIME_PARAMS {
		if !shadowed.iter().any(|shadow| shadow == name) {
			shadowed.push((*name).to_owned());
		}
	}
	let Some(txn) = exec.try_txn() else {
		anyhow::bail!(crate::exec::Error::InvalidStatement(
			"a statement reached from an expression is planned in a transaction".to_owned()
		));
	};
	let op = Arc::clone(kept.op());
	// What a compilation depends on besides the catalog, which only a miss of the cache reads.
	let params = || {
		kept.params(statement_params)
			.iter()
			.filter(|name| !shadowed.contains(name))
			.cloned()
			.collect()
	};
	let named = named_targets(&sources);
	let import = exec.options().is_some_and(|options| options.import);
	let compile = || async {
		Ok(match request_root {
			true => {
				super::out_of_line(|| {
					crate::exec::planner::plan_request_statement_scoped(
						(*op).clone(),
						exec.ctx(),
						exec.function_registry(),
						Arc::clone(&txn),
						principal.clone(),
						import,
						exec.root().perms_suppressed,
						&shadowed,
						binds_rows,
						named.clone(),
					)
				})
				.await?
			}
			false => {
				super::out_of_line(|| {
					crate::exec::planner::plan_statement_scoped(
						(*op).clone(),
						exec.ctx(),
						exec.function_registry(),
						Arc::clone(&txn),
						principal.clone(),
						depth,
						import,
						exec.root().perms_suppressed,
						&shadowed,
						binds_rows,
					)
				})
				.await?
			}
		})
	};
	let Some(units) = exec.ctx().compiled_units() else {
		return compile().await;
	};
	let keyed = key_of(
		exec,
		ObjectRef::Statement {
			op: &kept,
			depth,
			import,
			shadowed: &shadowed,
			binds_rows,
			sources: &sources,
		},
		principal.as_deref(),
	);
	served(exec, cache(units), keyed, Some(&kept), params, compile).await
}

/// `op`, a top-level statement of a request, planned for its run in `exec`
/// for `principal` and served from the compile cache, when it is reached.
///
/// The request's program is compiled for one session, so a statement of it
/// folds the values that session's own parameters — `$auth`, `$access`,
/// `$token`, `$session` — hold, as one planned in the program does. A
/// statement that reads none of them is served as [`statement`] serves it. One
/// that reads any is kept under the values it folds as well as its text, so a
/// session holding other values is never served it: a specialisation per
/// session, at most `ExecConfig::specialised_body_cache_size` of them. Where
/// those values are larger than `ExecConfig::specialised_body_max_arg_bytes`,
/// or hold a value that has no encoding, the statement reads them when it
/// runs instead.
pub(crate) async fn request_statement(
	exec: &ExecutionContext,
	op: LogicalOp,
	principal: Option<Arc<crate::iam::Auth>>,
	binds_rows: bool,
) -> anyhow::Result<Arc<dyn ExecOperator>> {
	crate::exec::compiles::note_statement_served();
	let params = statement_params(&op);
	let folded: Vec<&str> = crate::exec::planner::UNIT_RUNTIME_PARAMS
		.iter()
		.copied()
		.filter(|name| params.contains(*name))
		.collect();
	let Some(units) = exec.ctx().compiled_units().filter(|_| !folded.is_empty()) else {
		return statement_in(
			exec,
			super::units::CompiledUnits::statements,
			false,
			KeptOp::new(Arc::new(op)),
			principal,
			0,
			Vec::new(),
			binds_rows,
			Vec::new(),
		)
		.await;
	};
	let values: Vec<crate::val::Value> = folded
		.iter()
		.map(|name| exec.ctx().value(name).cloned().unwrap_or(crate::val::Value::None))
		.collect();
	let Some(session) = super::compile_cache::ArgValues::of(&values, units.specialised_arg_bytes())
	else {
		return statement_in(
			exec,
			super::units::CompiledUnits::statements,
			false,
			KeptOp::new(Arc::new(op)),
			principal,
			0,
			Vec::new(),
			binds_rows,
			Vec::new(),
		)
		.await;
	};
	let Some(txn) = exec.try_txn() else {
		anyhow::bail!(crate::exec::Error::InvalidStatement(
			"a statement of a request is planned in a transaction".to_owned()
		));
	};
	let shadowed: Vec<String> = crate::exec::planner::UNIT_RUNTIME_PARAMS
		.iter()
		.filter(|name| !folded.contains(name))
		.map(|name| (*name).to_owned())
		.collect();
	let kept = KeptOp::new(Arc::new(op));
	let op = Arc::clone(kept.op());
	let import = exec.options().is_some_and(|options| options.import);
	let compile = || async {
		Ok(super::out_of_line(|| {
			crate::exec::planner::plan_statement_scoped(
				(*op).clone(),
				exec.ctx(),
				exec.function_registry(),
				Arc::clone(&txn),
				principal.clone(),
				0,
				import,
				exec.root().perms_suppressed,
				&shadowed,
				binds_rows,
			)
		})
		.await?)
	};
	let object = UnitObject::SessionStatement {
		op: kept,
		session,
		import,
		shadowed: shadowed.clone(),
		binds_rows,
		sources: Vec::new(),
	};
	let keyed = key_of(exec, ObjectRef::of(&object), principal.as_deref());
	let params = params.into_iter().filter(|name| !shadowed.contains(name)).collect();
	served(exec, units.session_statements(), keyed, None, move || params, compile).await
}

/// `op`, a top-level statement of a request that the request compiles when it
/// arrives and that [`kept_for_requests`] keeps, planned as the statement of a
/// request it is and served from the node's cache of request statements
/// (`ExecConfig::statement_cache_size`). The caller has judged it a read or a
/// write that changes no catalog and holds no `EXPLAIN`.
///
/// The request variables it reads only as the key of a record its sources
/// name, or only as its source ([`source_only_request_variables`]), and those a
/// write reads only as its target or as a whole value of its data clause
/// ([`write_run_time_reads`]), are read when it runs, never folded, so one
/// compilation serves every value of them; it is kept for the statement as
/// written, the class of each source's or target's value, the frame and the
/// state of the catalog it read. The session's own values it
/// reads are folded and keyed as [`request_statement`] folds and keys them.
///
/// `reads` are the variables it reads when it runs, in `exec`'s context ([`run_time_reads`]),
/// with the placeholders [`free_literals`] wrote in place of the statement's literals among them;
/// the operator answered reads those from the run's context, where [`LiteralBound`] binds them.
pub(crate) async fn kept_request_statement(
	exec: &ExecutionContext,
	kept: KeptOp,
	principal: Option<Arc<crate::iam::Auth>>,
	reads: RunTimeReads,
) -> anyhow::Result<Arc<dyn ExecOperator>> {
	let params = kept.params(statement_params);
	let folded: Vec<&str> = crate::exec::planner::UNIT_RUNTIME_PARAMS
		.iter()
		.copied()
		.filter(|name| params.contains(*name))
		.collect();
	let RunTimeReads {
		names: bound,
		sources,
	} = reads;
	let Some(units) = exec.ctx().compiled_units().filter(|_| !folded.is_empty()) else {
		return statement_in(
			exec,
			super::units::CompiledUnits::request_statements,
			true,
			kept,
			principal,
			0,
			bound,
			false,
			sources,
		)
		.await;
	};
	let values: Vec<crate::val::Value> = folded
		.iter()
		.map(|name| exec.ctx().value(name).cloned().unwrap_or(crate::val::Value::None))
		.collect();
	let Some(session) = super::compile_cache::ArgValues::of(&values, units.specialised_arg_bytes())
	else {
		return statement_in(
			exec,
			super::units::CompiledUnits::request_statements,
			true,
			kept,
			principal,
			0,
			bound,
			false,
			sources,
		)
		.await;
	};
	let Some(txn) = exec.try_txn() else {
		anyhow::bail!(crate::exec::Error::InvalidStatement(
			"a statement of a request is planned in a transaction".to_owned()
		));
	};
	let mut shadowed = bound;
	for name in crate::exec::planner::UNIT_RUNTIME_PARAMS {
		if !folded.contains(name) && !shadowed.iter().any(|shadow| shadow == name) {
			shadowed.push((*name).to_owned());
		}
	}
	let op = Arc::clone(kept.op());
	let named = named_targets(&sources);
	let import = exec.options().is_some_and(|options| options.import);
	let compile = || async {
		Ok(super::out_of_line(|| {
			crate::exec::planner::plan_request_statement_scoped(
				(*op).clone(),
				exec.ctx(),
				exec.function_registry(),
				Arc::clone(&txn),
				principal.clone(),
				import,
				exec.root().perms_suppressed,
				&shadowed,
				false,
				named.clone(),
			)
		})
		.await?)
	};
	let object = UnitObject::SessionStatement {
		op: kept.clone(),
		session,
		import,
		shadowed: shadowed.clone(),
		binds_rows: false,
		sources,
	};
	let keyed = key_of(exec, ObjectRef::of(&object), principal.as_deref());
	let params = params.iter().filter(|name| !shadowed.contains(name)).cloned().collect();
	served(exec, units.session_statements(), keyed, None, move || params, compile).await
}

/// The table each of `sources` names records of, or is, by the variable's
/// name: what the bind of a kept write names its table from
/// ([`crate::exec::planner::Planner::naming_targets`]).
fn named_targets(sources: &[(String, SourceClass)]) -> Vec<(String, crate::val::TableName)> {
	sources
		.iter()
		.filter_map(|(name, class)| class.table().map(|table| (name.clone(), table.clone())))
		.collect()
}

/// The request variables a kept request statement reads when it runs rather
/// than folding them into its plan ([`source_only_request_variables`]).
#[derive(Default)]
pub(crate) struct RunTimeReads {
	/// Every such name: those of [`Self::sources`], those read only as the
	/// key of `type::record(<table>, $name)`, and those a write reads in its
	/// clauses.
	pub(crate) names: Vec<String>,
	/// The names read only as the statement's source, `FROM [ONLY] $name`, or
	/// as the target of its write, with the class of the value each holds now.
	pub(crate) sources: Vec<(String, SourceClass)>,
}

/// The request variables `op` reads only where one compilation serves every
/// value of them, read when it runs rather than folded.
///
/// A name read only as the key of a record its sources name through
/// `type::record(<table>, $name)`, the table a constant. Main plans such a
/// source as a value the statement computes when it runs, whatever the key
/// holds: the record's table is not resolved when the statement is planned,
/// so no decision of the plan (access path, the table's definitions, a
/// `MATCHES` scope, the catalog the plan depends on) depends on the key.
///
/// A name read only as the source of a statement that does nothing with its
/// rows but project, fetch, limit them and take `ONLY` of them, whose value is
/// a record id naming one record, or an array of such ids
/// ([`SourceClass`]). Its plan is the one main makes for `FROM $name` whose
/// value the binder cannot know: the source is read when the statement runs,
/// and the table it names, its permissions and its fields are resolved then.
/// The statement is kept under the class of the value, so a value of another
/// class is compiled afresh. A statement that filters, orders, groups or
/// splits its rows, holds a `MATCHES`, a nearest-neighbour operator, a
/// `search::` call or a subquery, or reads `WITH` an index hint is not among
/// them: main resolves `FROM $name` to the table or record the value names
/// and its plan may choose by the table, so such a statement is compiled
/// with its request, as is one bound to a table, a range or any other value.
///
/// A name read only as the query vector of an approximate nearest-neighbour
/// operator, `<|k, ef|> $name`. The plan holds the vector as an operand it
/// evaluates when the statement runs, and no decision of the plan (the index
/// the search uses, its `ef`, the catalog the plan depends on) depends on the
/// vector's value, so one compilation serves every vector. The statement that
/// holds the operator is kept under the same rules as any other, and a vector
/// that cannot be ranked is refused when the statement runs. The operators
/// that name a distance, `<|k, DISTANCE|>`, are not among them: the index a
/// search with a distance uses is chosen by the vector's dimension.
///
/// A name a filter compares for equality with a plain field of the row as the
/// whole condition of a filter, `WHERE field = $name`, or that is the whole value of a `LIMIT` or a
/// `START`, in a statement that holds no subquery, no `ORDER BY` and no source `WITH` an index
/// hint. The plan reads the value when the statement runs, as it does for a variable a block binds
/// when it runs, and the index an equality reads and the page a limit bounds are the same
/// whatever the value, so one compilation serves every value. A condition of several conjuncts
/// and a statement that orders are left out: the plan that holds no value for one conjunct ranks
/// the indexes that serve the others differently, reads an approximate nearest-neighbour search
/// without its allow-list, may read the whole of an index that delivers the order, and cannot keep
/// only the rows a sort bounded by a limit needs. A name read in a range comparison, a comparison
/// with the record id or a path, an expression, a disjunction, a negation or a subquery is folded
/// into the plan by its value and is not among them.
///
/// A name a write reads as its target or in its clauses, as
/// [`write_run_time_reads`] admits.
///
/// A name read anywhere else is folded into the plan by its value and is not
/// among them: not a name an argument of the call only contains, a filter, a
/// subquery or an operator; and not one a statement nested in a source reads.
///
/// `literals` are the placeholders [`free_literals`] wrote in place of the
/// statement's literals, read as request variables holding those values.
pub(crate) fn source_only_request_variables(
	op: &LogicalOp,
	ctx: &crate::ctx::FrozenContext,
	literals: &[(String, crate::val::Value)],
) -> RunTimeReads {
	run_time_reads(&ParamUses::of(op), ctx, literals)
}

/// Where a statement's plan reads each variable it names, as far as the plan alone decides it:
/// the names [`source_only_request_variables`] may read when the statement runs, before it asks
/// which of them a request binds. It depends on the plan alone, so the cache of compiled
/// statements keeps it with the plan it keeps ([`super::compile_cache::KeptOp::uses`]).
#[derive(Debug, Default)]
pub(crate) struct ParamUses {
	/// Whether the statement is a write, alone or under `TIMEOUT`, whose reads
	/// [`write_run_time_reads`] works out per request.
	write: bool,
	/// Where such a write reads its variables, or `None` where it reads one where no compilation
	/// serves every value of it ([`WriteWalk::of`]).
	walk: Option<WriteWalk>,
	/// The names read only as the key of `type::record(<table>, $name)`, or only as the query
	/// vector of an approximate nearest-neighbour operator, in that order.
	keys: Vec<String>,
	/// The names read only as an equality's operand or a `LIMIT` or `START`, where the statement
	/// admits them, and read as no key.
	operands: Vec<String>,
	/// The one name read only once, as the statement's source, of a statement that reads only
	/// its source.
	source: Option<String>,
}

impl ParamUses {
	/// Where `op` reads the variables it names.
	pub(crate) fn of(op: &LogicalOp) -> Self {
		use std::collections::BTreeMap;

		use crate::expr::logical::{LogicalSource, SourceRef};
		if let LogicalOp::Write(write) = op {
			return Self {
				write: true,
				walk: WriteWalk::of(op, write),
				..Self::default()
			};
		}
		if let LogicalOp::Timeout(timeout) = op
			&& let LogicalOp::Write(write) = timeout.input.as_ref()
		{
			// A write under `TIMEOUT` reads what the write reads; a name its timeout
			// reads is folded into the plan with the timeout, so it reads none of
			// them when it runs.
			let walk = WriteWalk::of(&timeout.input, write).map(|mut walk| {
				let _ = timeout.timeout.visit_deep(&mut |node| {
					if let LogicalExpr::Param(param) = node {
						walk.in_timeout.insert(param.as_str().to_owned());
					}
					std::ops::ControlFlow::<()>::Continue(())
				});
				walk
			});
			return Self {
				write: true,
				walk,
				..Self::default()
			};
		}
		let mut everywhere: BTreeMap<String, usize> = BTreeMap::new();
		let _ = op.visit_scalars_deep(&mut |scalar| {
			let _ = scalar.visit_deep(&mut |node| {
				if let LogicalExpr::Param(param) = node {
					*everywhere.entry(param.as_str().to_owned()).or_default() += 1;
				}
				std::ops::ControlFlow::<()>::Continue(())
			});
			Ok::<(), std::convert::Infallible>(())
		});
		let mut as_keys: BTreeMap<String, usize> = BTreeMap::new();
		let mut as_sources: BTreeMap<String, usize> = BTreeMap::new();
		let _ = op.visit_ops_deep(&mut |node| {
			if let LogicalOp::Source(LogicalSource {
				source,
				..
			}) = node
			{
				match source {
					SourceRef::Dynamic(expr) => {
						if let Some(name) = record_key_param(expr) {
							*as_keys.entry(name.to_owned()).or_default() += 1;
						}
					}
					SourceRef::Param(param) => {
						*as_sources.entry(param.as_str().to_owned()).or_default() += 1;
					}
					SourceRef::Table(_) | SourceRef::RecordId(_) | SourceRef::Mock(_) => {}
				}
			}
			std::ops::ControlFlow::<()>::Continue(())
		});
		let mut as_knn_vectors: BTreeMap<String, usize> = BTreeMap::new();
		let _ = op.visit_scalars_deep(&mut |scalar| {
			let _ = scalar.visit_deep(&mut |node| {
				if let LogicalExpr::Binary {
					op: crate::expr::BinaryOperator::NearestNeighbor(nn),
					right,
					..
				} = node && matches!(
					nn.as_ref(),
					crate::expr::operator::NearestNeighbor::Approximate(..)
				) && let LogicalExpr::Param(param) = right.as_ref()
				{
					*as_knn_vectors.entry(param.as_str().to_owned()).or_default() += 1;
				}
				std::ops::ControlFlow::<()>::Continue(())
			});
			Ok::<(), std::convert::Infallible>(())
		});
		let mut as_operands: BTreeMap<String, usize> = BTreeMap::new();
		let hinted = op.any(|node| {
			matches!(
				node,
				LogicalOp::Source(crate::expr::logical::LogicalSource {
					with: Some(_),
					..
				})
			)
		});
		let sorted = op.any(|node| matches!(node, LogicalOp::Sort(_)));
		if !hinted && !sorted && !holds_a_subquery(op) && !holds_a_closure(op) {
			if let Some(name) = filter_equality_param(op) {
				*as_operands.entry(name).or_default() += 1;
			}
			let _ = op.visit_ops_deep(&mut |node| {
				if let LogicalOp::Limit(limit) = node {
					for count in [&limit.limit, &limit.start].into_iter().flatten() {
						if let LogicalExpr::Param(param) = count {
							*as_operands.entry(param.as_str().to_owned()).or_default() += 1;
						}
					}
				}
				std::ops::ControlFlow::<()>::Continue(())
			});
		}
		let only_here = |name: &String, count: &usize| {
			everywhere.get(name).copied().unwrap_or(0) == *count && !as_sources.contains_key(name)
		};
		let mut keys: Vec<String> = as_keys
			.iter()
			.filter(|(name, count)| only_here(name, count))
			.map(|(name, _)| name.clone())
			.collect();
		keys.extend(
			as_knn_vectors
				.iter()
				.filter(|(name, count)| only_here(name, count) && !as_keys.contains_key(*name))
				.map(|(name, _)| name.clone()),
		);
		let operands = as_operands
			.iter()
			.filter(|(name, count)| {
				only_here(name, count)
					&& !as_keys.contains_key(*name)
					&& !as_knn_vectors.contains_key(*name)
			})
			.map(|(name, _)| name.clone())
			.collect();
		let source = match as_sources.iter().next() {
			Some((name, 1))
				if as_sources.len() == 1
					&& !everywhere.contains_key(name)
					&& !as_keys.contains_key(name)
					&& reads_only_its_source(op) =>
			{
				Some(name.clone())
			}
			_ => None,
		};
		Self {
			write: false,
			walk: None,
			keys,
			operands,
			source,
		}
	}
}

/// The request variables a statement whose variables are read where `uses` says reads when it runs
/// rather than folded ([`source_only_request_variables`]): those the request or `literals` bind.
pub(crate) fn run_time_reads(
	uses: &ParamUses,
	ctx: &crate::ctx::FrozenContext,
	literals: &[(String, crate::val::Value)],
) -> RunTimeReads {
	if uses.write {
		// A write that reads a request variable elsewhere reads none when it runs.
		return uses
			.walk
			.as_ref()
			.and_then(|walk| write_run_time_reads(walk, ctx))
			.unwrap_or_default();
	}
	let literal =
		|name: &str| literals.iter().find(|(held, _)| held == name).map(|(_, value)| value);
	let readable = |name: &str| {
		!crate::exec::planner::UNIT_RUNTIME_PARAMS.contains(&name)
			&& (ctx.is_request_param(name) || literal(name).is_some())
	};
	let mut names: Vec<String> = uses.keys.iter().filter(|name| readable(name)).cloned().collect();
	names.extend(uses.operands.iter().filter(|name| readable(name)).cloned());
	let mut sources = Vec::new();
	if let Some(name) = &uses.source
		&& readable(name)
		&& let Some(class) = literal(name).or_else(|| ctx.value(name)).and_then(source_class)
	{
		names.push(name.clone());
		sources.push((name.clone(), class));
	}
	RunTimeReads {
		names,
		sources,
	}
}

/// Whether `op` holds a statement nested in an expression or in a source: a subquery's variables
/// are read where the subquery runs, not where its statement filters.
fn holds_a_subquery(op: &LogicalOp) -> bool {
	op.any(|node| matches!(node, LogicalOp::Subquery(_)))
		|| op
			.visit_scalars_deep(&mut |scalar| match scalar.visit_deep(&mut |node| {
				if matches!(node, LogicalExpr::Subquery(_)) {
					std::ops::ControlFlow::Break(())
				} else {
					std::ops::ControlFlow::Continue(())
				}
			}) {
				std::ops::ControlFlow::Break(()) => Err(()),
				std::ops::ControlFlow::Continue(()) => Ok(()),
			})
			.is_err()
}

/// Whether a plan of `op` that reads the value an equality compares a field with when the
/// statement runs reads the index the plan of the value would, which it need not ask of a
/// statement that compares no variable with a field.
///
/// The read the plan makes for a value it holds only when it runs is a lookup through an index of
/// the one field, and only of a table that is no view, whose record ids name no components and
/// which no permission governs for the caller. A table that holds an index over several fields,
/// a view, one a permission governs or one whose record ids name components is read whole by it,
/// where the plan of the value reads the index, so a statement that reads it is compiled with its
/// request.
///
/// `reads` are the variables `op` reads when it runs ([`run_time_reads`]).
pub(crate) async fn equality_lookups_stay_indexed(
	exec: &ExecutionContext,
	principal: Option<&crate::iam::Auth>,
	op: &LogicalOp,
	reads: &RunTimeReads,
) -> bool {
	let Some(name) = filter_equality_param(op) else {
		return true;
	};
	if !reads.names.contains(&name) {
		return true;
	}
	equality_lookups_read_an_index(exec, principal, op).await
}

async fn equality_lookups_read_an_index(
	exec: &ExecutionContext,
	principal: Option<&crate::iam::Auth>,
	op: &LogicalOp,
) -> bool {
	use crate::catalog::providers::TableProvider;
	use crate::expr::logical::{LogicalSource, SourceRef};
	let mut tables = Vec::new();
	let mut hinted = false;
	let _ = op.visit_ops_deep(&mut |node| {
		if let LogicalOp::Source(LogicalSource {
			source,
			with,
			..
		}) = node
		{
			if let SourceRef::Table(table) = source {
				tables.push(table.clone());
			} else {
				hinted = true;
			}
			hinted |= with.is_some();
		} else if let LogicalOp::VersionScope(_) = node {
			hinted = true;
		}
		std::ops::ControlFlow::<()>::Continue(())
	});
	let ([table], false) = (tables.as_slice(), hinted) else {
		return false;
	};
	let (Some(txn), Ok(db_ctx)) = (exec.try_txn(), exec.database()) else {
		return false;
	};
	let (ns, db) = (db_ctx.ns_ctx.ns.namespace_id, db_ctx.db.database_id);
	let Ok(Some(def)) = txn.get_tb(ns, db, table, None).await else {
		return false;
	};
	if def.view.is_some() {
		return false;
	}
	let checked = !exec.root().perms_suppressed
		&& principal.is_none_or(|auth| {
			crate::exec::permission::action_is_checked(
				exec.ctx().auth_enabled(),
				auth,
				crate::iam::Action::View,
				Some(db_ctx.ns_name()),
				Some(db_ctx.db_name()),
			)
		});
	if checked && !matches!(def.permissions.select, crate::catalog::Permission::Full) {
		return false;
	}
	let Ok(indexes) = txn.all_tb_indexes(ns, db, table, None).await else {
		return false;
	};
	if indexes.iter().any(|index| index.cols.len() > 1) {
		return false;
	}
	let Ok(fields) = txn.all_tb_fields(ns, db, table, None).await else {
		return false;
	};
	fields.iter().all(|field| field.name.to_raw_string() != "id")
}

/// The request variable `predicate`, the whole condition of a filter, compares for equality with
/// a plain field of the row: `field = $name` and `field == $name`, the variable on either side, of
/// a field that is not the record id and not a path into one. The key a record id names is read
/// from the value, so such a comparison is not counted. A range comparison is not counted either:
/// the access path reads its bound when the plan is made, and a plan made without the value scans
/// where one made with it reads a range of an index. A condition of several conjuncts is not
/// counted: the plan that holds no value for one of them ranks the indexes that serve the others
/// differently, and may read an approximate nearest-neighbour search without its allow-list.
fn bare_equality_param(predicate: &LogicalExpr) -> Option<&str> {
	use crate::expr::BinaryOperator as Op;
	let LogicalExpr::Binary {
		left,
		op,
		right,
	} = predicate
	else {
		return None;
	};
	if !matches!(op, Op::Equal | Op::ExactEqual) {
		return None;
	}
	match (left.as_ref(), right.as_ref()) {
		(LogicalExpr::Field(name), LogicalExpr::Param(param))
		| (LogicalExpr::Param(param), LogicalExpr::Field(name))
			if name.as_str() != "id" =>
		{
			Some(param.as_str())
		}
		_ => None,
	}
}

/// The request variable the one filter of `op` compares for equality ([`bare_equality_param`]).
fn filter_equality_param(op: &LogicalOp) -> Option<String> {
	let mut filters = 0;
	let mut param = None;
	let _ = op.visit_ops_deep(&mut |node| {
		if let LogicalOp::Filter(filter) = node {
			filters += 1;
			param = bare_equality_param(&filter.predicate).map(str::to_owned);
		}
		std::ops::ControlFlow::<()>::Continue(())
	});
	if filters == 1 {
		param
	} else {
		None
	}
}

/// The request variables `write`, the write `op` is, reads where one
/// compilation serves every value of them, or `None` where it reads one
/// anywhere else.
///
/// A target is such a read where it is a variable alone, read nowhere else in
/// the write, whose value names one table: a record id of the table, an array
/// of record ids of that one table, or, for a `CREATE`, the table itself. An
/// `UPDATE` or `DELETE` reads its target as the source of the rows it writes
/// (`UPDATE $id`). The write is kept under that class ([`SourceClass`]) and
/// the bind names the table from it, so the plan is the one main makes for a
/// write that names the table, with the target read when it runs. A `RELATE` keeps its edge
/// table as written; each of its endpoints is a variable of any record class
/// or reads no request variable.
///
/// Every other request variable the write reads — in its data clause, its
/// `WHERE` and its `RETURN` fields — is read when it runs and keys nothing.
/// No choice of the plan depends on its value: the kept compilation is planned
/// with the name shadowed, so the bind substitutes no value for it, and the IR
/// binder answers a request variable no statement binds as read at run time
/// ([`crate::exec::ir::cache::planning::PlanningCatalog`]). What the value
/// decides — the kind a `CONTENT` accepts, a field's coercion, an `ASSERT`, a
/// permission — the stages judge per record, with the errors a compilation
/// that folded the value raises, as the stages of a write that names no one
/// table do for every name of their statement
/// ([`super::units::StageSetUnit`]). A write that holds a statement, a graph lookup or a recursion,
/// an `INSERT`, a write over the rows of a read, and one whose target is written
/// in the statement's text is compiled with its request.
fn write_run_time_reads(walk: &WriteWalk, ctx: &crate::ctx::FrozenContext) -> Option<RunTimeReads> {
	let readable = |name: &str| {
		!crate::exec::planner::UNIT_RUNTIME_PARAMS.contains(&name) && ctx.is_request_param(name)
	};
	let reads_no_variable = |names: &[String]| !names.iter().any(|name| readable(name));
	let mut sources = Vec::new();
	let mut keyed: Option<&str> = None;
	// A target is read once, as a scalar of the write or as the source of the rows it writes.
	let mut source = |name: &str, scalar: bool, creates: bool, one_table: bool| -> Option<()> {
		if !readable(name) || walk.reads.get(name).copied().unwrap_or(0) != usize::from(scalar) {
			return None;
		}
		let value = ctx.value(name)?;
		let class = match value {
			crate::val::Value::Table(table) if creates => SourceClass::Table(table.clone()),
			value @ (crate::val::Value::None
			| crate::val::Value::Null
			| crate::val::Value::Bool(_)
			| crate::val::Value::Number(_)
			| crate::val::Value::String(_)
			| crate::val::Value::Duration(_)
			| crate::val::Value::Datetime(_)
			| crate::val::Value::Date(_)
			| crate::val::Value::Time(_)
			| crate::val::Value::Timestamp(_)
			| crate::val::Value::Interval(_)
			| crate::val::Value::Uuid(_)
			| crate::val::Value::Array(_)
			| crate::val::Value::Set(_)
			| crate::val::Value::Object(_)
			| crate::val::Value::Geometry(_)
			| crate::val::Value::Bytes(_)
			| crate::val::Value::Table(_)
			| crate::val::Value::RecordId(_)
			| crate::val::Value::File(_)
			| crate::val::Value::Regex(_)
			| crate::val::Value::Range(_)
			| crate::val::Value::Closure(_)) => source_class(value)?,
		};
		if one_table && class.table().is_none() {
			return None;
		}
		sources.push((name.to_owned(), class));
		Some(())
	};
	match &walk.target {
		WriteTarget::Relate {
			through,
			endpoints,
		} => {
			if !reads_no_variable(through) {
				return None;
			}
			for (reads, param) in endpoints {
				if !reads_no_variable(reads) {
					source(param.as_deref()?, true, false, false)?;
				}
			}
		}
		WriteTarget::Subject {
			param,
			creates,
		} => source(param, true, *creates, true)?,
		WriteTarget::Rows {
			param,
		} => source(param, false, false, true)?,
		WriteTarget::Keyed {
			param,
		} => {
			if !readable(param) || ctx.value(param).is_none() {
				return None;
			}
			keyed = Some(param.as_str());
		}
		WriteTarget::Written => {}
	}
	let mut names: Vec<String> = walk.reads.keys().filter(|name| readable(name)).cloned().collect();
	if let Some(param) = keyed
		&& !names.iter().any(|name| name == param)
	{
		names.push(param.to_owned());
	}
	for (name, _) in &sources {
		if !names.contains(name) {
			names.push(name.clone());
		}
	}
	names.retain(|name| !walk.in_timeout.contains(name));
	sources.retain(|(name, _)| !walk.in_timeout.contains(name));
	Some(RunTimeReads {
		names,
		sources,
	})
}

/// Where a write reads the variables it names, as its plan alone decides it: the part of
/// [`write_run_time_reads`] that is the same for every request, kept with the plan
/// ([`ParamUses`]).
#[derive(Debug)]
struct WriteWalk {
	/// How many times the write reads each name, in its clauses, its targets and its `RETURN`
	/// fields.
	reads: std::collections::BTreeMap<String, usize>,
	/// How the write reads its target.
	target: WriteTarget,
	/// The names the timeout of a write under `TIMEOUT` reads, which the write does not read
	/// when it runs.
	in_timeout: std::collections::BTreeSet<String>,
}

/// How a write reads its target, where a variable may be read when the write runs.
#[derive(Debug)]
enum WriteTarget {
	/// A `RELATE`: the names its edge table reads, and for each endpoint the names it reads and
	/// the variable it is, if it is one alone.
	Relate {
		through: Vec<String>,
		endpoints: [(Vec<String>, Option<String>); 2],
	},
	/// A `CREATE` or an unconditioned `UPSERT` of the one variable `param`.
	Subject {
		param: String,
		creates: bool,
	},
	/// An `UPDATE` or a `DELETE` of the rows of the one variable `param`.
	Rows {
		param: String,
	},
	/// A write of `type::record(<constant table>, $param)`, the variable read nowhere else in the
	/// statement: the call yields a record of its constant table or fails, so the value decides
	/// nothing the plan holds.
	Keyed {
		param: String,
	},
	/// A `CREATE`, `UPSERT`, `UPDATE` or `DELETE` whose target table or record id is written in
	/// the statement.
	Written,
}

impl WriteWalk {
	/// Where `write`, the write `op` is, reads its variables, or `None` where it holds a
	/// statement, a graph lookup or a recursion, or reads its target as no
	/// [`write_run_time_reads`] admits.
	fn of(op: &LogicalOp, write: &crate::expr::logical::LogicalWrite) -> Option<Self> {
		use std::collections::BTreeMap;

		use crate::expr::logical::{
			LogicalField, LogicalFields, LogicalWriteSource, LogicalWriteStatement,
		};
		let mut reads: BTreeMap<String, usize> = BTreeMap::new();
		let mut nested = false;
		let mut count = |expr: &LogicalExpr| {
			let _ = expr.visit_deep(&mut |node| {
				match node {
					LogicalExpr::Param(param) => {
						*reads.entry(param.as_str().to_owned()).or_default() += 1;
					}
					LogicalExpr::Subquery(_)
					| LogicalExpr::Lookup {
						..
					}
					| LogicalExpr::Recurse(_)
					| LogicalExpr::RepeatRecurse(_) => nested = true,
					LogicalExpr::Literal(_)
					| LogicalExpr::Array(_)
					| LogicalExpr::Set(_)
					| LogicalExpr::Object(_)
					| LogicalExpr::RecordId(_)
					| LogicalExpr::Table(_)
					| LogicalExpr::Mock(_)
					| LogicalExpr::Constant(_)
					| LogicalExpr::Field(_)
					| LogicalExpr::Doc
					| LogicalExpr::Current
					| LogicalExpr::Access {
						..
					}
					| LogicalExpr::Index {
						..
					}
					| LogicalExpr::First(_)
					| LogicalExpr::Last(_)
					| LogicalExpr::Each(_)
					| LogicalExpr::Flatten {
						..
					}
					| LogicalExpr::Filter {
						..
					}
					| LogicalExpr::Method {
						..
					}
					| LogicalExpr::Destructure {
						..
					}
					| LogicalExpr::Optional {
						..
					}
					| LogicalExpr::Broadcast {
						..
					}
					| LogicalExpr::SetField {
						..
					}
					| LogicalExpr::Prefix {
						..
					}
					| LogicalExpr::Postfix {
						..
					}
					| LogicalExpr::Invoke {
						..
					}
					| LogicalExpr::Binary {
						..
					}
					| LogicalExpr::Call(_)
					| LogicalExpr::Closure(_)
					| LogicalExpr::If(_)
					| LogicalExpr::Throw(_)
					| LogicalExpr::Break
					| LogicalExpr::Continue => {}
				}
				std::ops::ControlFlow::<()>::Continue(())
			});
		};
		let _ = op.visit_scalars(&mut |scalar| {
			count(scalar);
			Ok::<(), std::convert::Infallible>(())
		});
		if let Some(crate::expr::output::Output::Fields(fields)) = write.statement.output() {
			match crate::expr::logical::lower_fields(fields.clone()).ok()? {
				LogicalFields::Value {
					expr,
					..
				} => count(&expr),
				LogicalFields::Select(fields) => {
					for field in &fields {
						if let LogicalField::Single {
							expr,
							..
						} = field
						{
							count(expr);
						}
					}
				}
			}
		}
		if nested {
			return None;
		}
		let names_in = |expr: &LogicalExpr| {
			let mut names = Vec::new();
			let _ = expr.visit_deep(&mut |node| {
				if let LogicalExpr::Param(param) = node {
					names.push(param.as_str().to_owned());
				}
				std::ops::ControlFlow::<()>::Continue(())
			});
			names
		};
		let param = |expr: &LogicalExpr| match expr {
			LogicalExpr::Param(param) => Some(param.as_str().to_owned()),
			LogicalExpr::Literal(_)
			| LogicalExpr::Array(_)
			| LogicalExpr::Set(_)
			| LogicalExpr::Object(_)
			| LogicalExpr::RecordId(_)
			| LogicalExpr::Table(_)
			| LogicalExpr::Mock(_)
			| LogicalExpr::Constant(_)
			| LogicalExpr::Field(_)
			| LogicalExpr::Doc
			| LogicalExpr::Current
			| LogicalExpr::Access {
				..
			}
			| LogicalExpr::Index {
				..
			}
			| LogicalExpr::First(_)
			| LogicalExpr::Last(_)
			| LogicalExpr::Each(_)
			| LogicalExpr::Flatten {
				..
			}
			| LogicalExpr::Filter {
				..
			}
			| LogicalExpr::Method {
				..
			}
			| LogicalExpr::Destructure {
				..
			}
			| LogicalExpr::Optional {
				..
			}
			| LogicalExpr::Lookup {
				..
			}
			| LogicalExpr::Recurse(_)
			| LogicalExpr::RepeatRecurse(_)
			| LogicalExpr::Broadcast {
				..
			}
			| LogicalExpr::SetField {
				..
			}
			| LogicalExpr::Prefix {
				..
			}
			| LogicalExpr::Postfix {
				..
			}
			| LogicalExpr::Invoke {
				..
			}
			| LogicalExpr::Binary {
				..
			}
			| LogicalExpr::Call(_)
			| LogicalExpr::Closure(_)
			| LogicalExpr::If(_)
			| LogicalExpr::Throw(_)
			| LogicalExpr::Break
			| LogicalExpr::Continue
			| LogicalExpr::Subquery(_) => None,
		};
		let target = match (&write.statement, &write.source) {
			(LogicalWriteStatement::Relate(_), LogicalWriteSource::Targets(targets)) => {
				let [from, through, to] = targets.as_slice() else {
					return None;
				};
				WriteTarget::Relate {
					through: names_in(through),
					endpoints: [(names_in(from), param(from)), (names_in(to), param(to))],
				}
			}
			// An `UPSERT` under a condition reads its subjects from the table its target names.
			(
				LogicalWriteStatement::Create(_) | LogicalWriteStatement::Upsert(_),
				LogicalWriteSource::Targets(targets),
			) if write.cond.is_none() => {
				let [target] = targets.as_slice() else {
					return None;
				};
				let creates = matches!(write.statement, LogicalWriteStatement::Create(_));
				if let Some(param) = param(target) {
					WriteTarget::Subject {
						param,
						creates,
					}
				} else if let Some(param) = Self::keyed_target(op, target) {
					WriteTarget::Keyed {
						param,
					}
				} else if Self::written_target(target, creates) {
					WriteTarget::Written
				} else {
					return None;
				}
			}
			(
				LogicalWriteStatement::Update(_) | LogicalWriteStatement::Delete(_),
				LogicalWriteSource::Rows(rows),
			) => {
				if let LogicalOp::Source(crate::expr::logical::LogicalSource {
					source,
					with: None,
					for_update: false,
					..
				}) = rows.as_ref()
				{
					if let crate::expr::logical::SourceRef::Param(name) = source {
						WriteTarget::Rows {
							param: name.as_str().to_owned(),
						}
					} else if let crate::expr::logical::SourceRef::RecordId(rid) = source
						&& !matches!(rid.key, crate::expr::logical::LogicalRecordIdKey::Range(_))
					{
						WriteTarget::Written
					} else if let crate::expr::logical::SourceRef::Dynamic(expr) = source
						&& let Some(param) = Self::keyed_target(op, expr)
					{
						WriteTarget::Keyed {
							param,
						}
					} else {
						return None;
					}
				} else {
					return None;
				}
			}
			_ => return None,
		};
		Some(Self {
			reads,
			target,
			in_timeout: std::collections::BTreeSet::new(),
		})
	}

	/// The variable `target`, `type::record(<constant table>, $key)`, reads as its key, where the
	/// statement `op` reads it nowhere else.
	fn keyed_target(op: &LogicalOp, target: &LogicalExpr) -> Option<String> {
		let key = record_key_param(target)?;
		let mut count = 0usize;
		op.visit_scalars_deep(&mut |scalar| {
			let _ = scalar.visit_deep(&mut |node| {
				if let LogicalExpr::Param(param) = node
					&& param.as_str() == key
				{
					count += 1;
				}
				std::ops::ControlFlow::<()>::Continue(())
			});
			Ok::<(), std::convert::Infallible>(())
		})
		.expect("infallible");
		(count == 1).then(|| key.to_owned())
	}

	/// Whether `target` is a written record id (not a range) or, when `creates`, a written table.
	fn written_target(target: &LogicalExpr, creates: bool) -> bool {
		use crate::expr::logical::LogicalRecordIdKey;
		if matches!(target, LogicalExpr::Table(_)) {
			creates
		} else if let LogicalExpr::RecordId(rid) = target {
			!matches!(rid.key, LogicalRecordIdKey::Range(_))
				&& crate::exec::planner::util::try_literal_to_value(target)
					.is_some_and(|v| !crate::exec::planner::util::substitution_is_lossy(&v))
		} else {
			false
		}
	}

	/// Whether `write`, the write `op` is, has a constant target whose stages [`links_stages`]
	/// links and holds no nested statement, graph lookup or recursion in its clauses or output.
	fn admits_constant(op: &LogicalOp, write: &crate::expr::logical::LogicalWrite) -> bool {
		let Some(walk) = Self::of(op, write) else {
			return false;
		};
		match &walk.target {
			WriteTarget::Written => true,
			WriteTarget::Relate {
				through,
				endpoints,
			} => {
				through.is_empty()
					&& endpoints.iter().all(|(reads, param)| reads.is_empty() && param.is_none())
			}
			WriteTarget::Subject {
				..
			}
			| WriteTarget::Rows {
				..
			}
			| WriteTarget::Keyed {
				..
			} => false,
		}
	}
}

/// Whether `op` does nothing with the rows of its one source but project,
/// fetch and limit them and take `ONLY` of them, reading that source with no
/// index hint, and evaluates no `MATCHES`, nearest-neighbour operator,
/// `search::` call or subquery: a statement whose plan, main's for a source
/// whose value the binder cannot know, makes no choice by the table the
/// source names.
fn reads_only_its_source(op: &LogicalOp) -> bool {
	use std::ops::ControlFlow;

	use crate::expr::logical::LogicalSource;
	let shape = op.visit_ops_deep(&mut |node| {
		if matches!(
			node,
			LogicalOp::Source(LogicalSource {
				with: None,
				for_update: false,
				..
			}) | LogicalOp::Project(_)
				| LogicalOp::Fetch(_)
				| LogicalOp::Limit(_)
				| LogicalOp::Only(_)
		) {
			ControlFlow::Continue(())
		} else {
			ControlFlow::Break(())
		}
	});
	if shape.is_break() {
		return false;
	}
	op.visit_scalars_deep(&mut |scalar| match scalar.visit_deep(&mut |node| {
		if matches!(
			node,
			LogicalExpr::Subquery(_)
				| LogicalExpr::Binary {
					op: crate::expr::BinaryOperator::Matches(_)
						| crate::expr::BinaryOperator::NearestNeighbor(_),
					..
				}
		) {
			ControlFlow::Break(())
		} else if let LogicalExpr::Call(call) = node
			&& let crate::expr::Function::Normal(name) = &call.receiver
			&& name.starts_with("search::")
		{
			ControlFlow::Break(())
		} else {
			ControlFlow::Continue(())
		}
	}) {
		ControlFlow::Break(()) => Err(()),
		ControlFlow::Continue(()) => Ok(()),
	})
	.is_ok()
}

/// The class of `value` as the source of a kept statement: a record id whose
/// key names one record, or an array of such ids; `None` for any other value
/// — a table, a range, a record id whose key holds a closure, which has no
/// literal form, a mixed array.
fn source_class(value: &crate::val::Value) -> Option<SourceClass> {
	use crate::val::Value;
	fn one(value: &Value) -> Option<&crate::val::TableName> {
		if let Value::RecordId(id) = value
			&& !id.key.is_range()
		{
			return Some(&id.table);
		}
		None
	}
	if crate::exec::planner::util::substitution_is_lossy(value) {
		return None;
	}
	if let Value::Array(items) = value {
		// Borrowed until the distinct tables are known, so an array of
		// many ids of few tables clones each table once.
		let mut tables = Vec::new();
		for item in items.iter() {
			let table = one(item)?;
			if !tables.contains(&table) {
				tables.push(table);
			}
		}
		tables.sort();
		Some(SourceClass::Records(tables.into_iter().cloned().collect()))
	} else {
		one(value).cloned().map(SourceClass::Record)
	}
}

/// The name `expr` reads as the key of a record of a constant table:
/// `type::record(<table>, $name)`.
fn record_key_param(expr: &LogicalExpr) -> Option<&str> {
	let LogicalExpr::Call(call) = expr else {
		return None;
	};
	let crate::expr::Function::Normal(name) = &call.receiver else {
		return None;
	};
	if name != "type::record" {
		return None;
	}
	let [table, LogicalExpr::Param(key)] = call.args.as_slice() else {
		return None;
	};
	match crate::exec::planner::static_value(table) {
		Some(crate::val::Value::String(_) | crate::val::Value::Table(_)) => Some(key.as_str()),
		_ => None,
	}
}

/// The name of the placeholder variable [`free_literals`] writes in place of
/// the `ordinal`-th literal it frees. A statement can spell it, so
/// [`free_literals`] frees nothing where the name is read or bound.
fn literal_placeholder(ordinal: usize) -> String {
	format!("\0literal {ordinal}")
}

/// `op`, a top-level statement of a request, with each literal one
/// compilation serves every value of written as a placeholder variable, and
/// the value each placeholder holds; `None` where it has no such literal.
///
/// A literal is freed only where a request variable in its place would be
/// read when the statement runs ([`source_only_request_variables`]), in a
/// statement that reads only its source: a record id that is its one source,
/// and the key of `type::record(<table>, <key>)` as that source. A freed
/// literal's value is no part of the key the compilation is kept under, only
/// its class is; every other literal stays in the statement as written, keyed
/// by its value. An array written as the source is a `Values` leaf, not a
/// source, and is never freed. A statement where any candidate would not be
/// freed, that reads a variable of a placeholder's name, or that runs where a
/// value of that name is bound, frees none.
pub(crate) fn free_literals(
	op: &LogicalOp,
	ctx: &crate::ctx::FrozenContext,
) -> Option<(LogicalOp, Vec<(String, crate::val::Value)>)> {
	use crate::expr::logical::{LogicalSource, SourceRef};
	fn rewrite(op: &mut LogicalOp, literals: &mut Vec<(String, crate::val::Value)>) {
		if let LogicalOp::Source(LogicalSource {
			source,
			..
		}) = op
		{
			match source {
				SourceRef::RecordId(rid) => {
					let rid = LogicalExpr::RecordId(rid.clone());
					if let Some(value) = crate::exec::planner::util::try_literal_to_value(&rid) {
						let name = literal_placeholder(literals.len());
						*source = SourceRef::Param(name.clone().into());
						literals.push((name, value));
					}
				}
				SourceRef::Dynamic(LogicalExpr::Call(call))
					if matches!(&call.receiver,
						crate::expr::Function::Normal(name) if name == "type::record") =>
				{
					if let [table, key @ LogicalExpr::Literal(_)] = call.args.as_mut_slice()
						&& matches!(
							crate::exec::planner::static_value(table),
							Some(crate::val::Value::String(_) | crate::val::Value::Table(_))
						) && let Some(value) = crate::exec::planner::util::try_literal_to_value(key)
						&& !crate::exec::planner::util::substitution_is_lossy(&value)
					{
						let name = literal_placeholder(literals.len());
						*key = LogicalExpr::Param(name.clone().into());
						literals.push((name, value));
					}
				}
				SourceRef::Table(_)
				| SourceRef::Mock(_)
				| SourceRef::Param(_)
				| SourceRef::Dynamic(_) => {}
			}
		}
		for child in op.children_mut() {
			rewrite(child, literals);
		}
	}
	let candidate = op.visit_ops_deep(&mut |node| match node {
		LogicalOp::Source(LogicalSource {
			source: SourceRef::RecordId(_) | SourceRef::Dynamic(LogicalExpr::Call(_)),
			..
		}) => std::ops::ControlFlow::Break(()),
		LogicalOp::Source(_)
		| LogicalOp::Values(_)
		| LogicalOp::Match(_)
		| LogicalOp::Subquery(_)
		| LogicalOp::Write(_)
		| LogicalOp::Ddl(_)
		| LogicalOp::UnionAll(_)
		| LogicalOp::Join(_)
		| LogicalOp::Filter(_)
		| LogicalOp::PermissionFilter(_)
		| LogicalOp::Split(_)
		| LogicalOp::Aggregate(_)
		| LogicalOp::Distinct(_)
		| LogicalOp::Sort(_)
		| LogicalOp::Window(_)
		| LogicalOp::Limit(_)
		| LogicalOp::Project(_)
		| LogicalOp::Fetch(_)
		| LogicalOp::Timeout(_)
		| LogicalOp::VersionScope(_)
		| LogicalOp::Only(_)
		| LogicalOp::Explain(_)
		| LogicalOp::Eval(_)
		| LogicalOp::Sequence(_)
		| LogicalOp::Let(_)
		| LogicalOp::Return(_)
		| LogicalOp::Foreach(_)
		| LogicalOp::If(_)
		| LogicalOp::Throw(_)
		| LogicalOp::Break(_)
		| LogicalOp::Continue(_)
		| LogicalOp::Info(_)
		| LogicalOp::Sleep(_) => std::ops::ControlFlow::Continue(()),
	});
	if candidate.is_continue() || !reads_only_its_source(op) {
		return None;
	}
	let mut literals = Vec::new();
	let mut freed = op.clone();
	rewrite(&mut freed, &mut literals);
	if literals.is_empty() {
		return None;
	}
	let written = statement_params(op);
	if literals.iter().any(|(name, _)| written.contains(name) || ctx.value(name).is_some()) {
		return None;
	}
	let names = source_only_request_variables(&freed, ctx, &literals).names;
	if !literals.iter().all(|(name, _)| names.contains(name)) {
		return None;
	}
	Some((freed, literals))
}

/// `op`, a lone `INSERT` whose rows are written as literals, with its rows read
/// from a placeholder variable, and the value that variable holds; `None` for
/// any other statement.
///
/// The rows are freed when they are an object or an array written wholly of
/// literals, or tuples of literals whose every column is one plain field named
/// once, each tuple then the object its columns write. The statement is planned
/// as the `INSERT` of a variable whose value is read when it runs, so the rows
/// are evaluated once as one value instead of planned element by element. An
/// `INSERT … ON DUPLICATE KEY UPDATE`, a statement under `EXPLAIN` or in a
/// block, rows holding a value with no literal form, and a statement that
/// reads or runs where a value of the placeholder's name is bound free nothing.
pub(crate) fn free_insert_rows(
	op: &LogicalOp,
	ctx: &crate::ctx::FrozenContext,
) -> Option<(LogicalOp, Vec<(String, crate::val::Value)>)> {
	use crate::expr::logical::{
		LogicalInsertRows, LogicalInserts, LogicalTimeout, LogicalWrite, LogicalWriteSource,
		LogicalWriteStatement,
	};
	use crate::expr::part::Part;
	use crate::expr::statements::InsertStatement;
	use crate::val::Value;
	let (write, timeout) = if let LogicalOp::Write(write) = op {
		(write, None)
	} else if let LogicalOp::Timeout(LogicalTimeout {
		input,
		timeout,
	}) = op && let LogicalOp::Write(write) = input.as_ref()
	{
		(write, Some(timeout))
	} else {
		return None;
	};
	if write.duplicate_update.is_some() || write.data.is_some() {
		return None;
	}
	let (LogicalWriteStatement::Insert(stmt), LogicalWriteSource::Inserts(inserts)) =
		(&write.statement, &write.source)
	else {
		return None;
	};
	let value = match &inserts.rows {
		LogicalInsertRows::Value(expr) => crate::exec::planner::util::try_literal_to_value(expr)?,
		LogicalInsertRows::Tuples(tuples) => {
			let mut rows = Vec::with_capacity(tuples.len());
			for tuple in tuples {
				let mut row = std::collections::BTreeMap::new();
				for (path, expr) in tuple {
					let [Part::Field(name)] = path.0.as_slice() else {
						return None;
					};
					let value = crate::exec::planner::util::try_literal_to_value(expr)?;
					if row.insert(name.as_str().to_owned(), value).is_some() {
						return None;
					}
				}
				rows.push(Value::Object(crate::val::Object::from(row)));
			}
			Value::Array(crate::val::Array(rows))
		}
	};
	if !matches!(value, Value::Array(_) | Value::Object(_))
		|| crate::exec::planner::util::substitution_is_lossy(&value)
	{
		return None;
	}
	// Rebuilt from its parts rather than cloned, so the rows are never copied.
	let rebuild = |data: crate::expr::Data, rows: LogicalExpr| {
		let freed = LogicalOp::Write(LogicalWrite {
			statement: LogicalWriteStatement::Insert(Box::new(InsertStatement {
				into: stmt.into.clone(),
				data,
				ignore: stmt.ignore,
				update: None,
				output: stmt.output.clone(),
				timeout: stmt.timeout.clone(),
				relation: stmt.relation,
			})),
			source: LogicalWriteSource::Inserts(Box::new(LogicalInserts {
				into: inserts.into.clone(),
				rows: LogicalInsertRows::Value(rows),
			})),
			data: None,
			duplicate_update: None,
			cond: write.cond.clone(),
			trace: write.trace,
		});
		match timeout {
			Some(timeout) => LogicalOp::Timeout(LogicalTimeout {
				input: Box::new(freed),
				timeout: timeout.clone(),
			}),
			None => freed,
		}
	};
	// The rows are literals and read no variable, so the statement without
	// them reads every variable the whole statement does.
	let name = literal_placeholder(0);
	let rowless = rebuild(crate::expr::Data::EmptyExpression, LogicalExpr::Array(Vec::new()));
	if statement_params(&rowless).contains(&name) || ctx.value(&name).is_some() {
		return None;
	}
	let freed = rebuild(
		crate::expr::Data::SingleExpression(crate::expr::Expr::Param(crate::expr::Param::from(
			name.clone(),
		))),
		LogicalExpr::Param(name.clone().into()),
	);
	Some((freed, vec![(name, value)]))
}

/// A kept request statement run with the values of the literals
/// [`free_literals`] freed from it: each run reads them in a scope of its own,
/// seen by this statement alone.
#[derive(Debug)]
pub(crate) struct LiteralBound {
	inner: Arc<dyn ExecOperator>,
	literals: Vec<(String, Arc<crate::val::Value>)>,
}

impl LiteralBound {
	/// `inner`, run with `literals` bound.
	pub(crate) fn new(
		inner: Arc<dyn ExecOperator>,
		literals: Vec<(String, crate::val::Value)>,
	) -> Self {
		Self {
			inner,
			literals: literals.into_iter().map(|(name, value)| (name, Arc::new(value))).collect(),
		}
	}

	fn bound(&self, ctx: &ExecutionContext) -> ExecutionContext {
		let mut child = crate::ctx::Context::new_child(ctx.ctx());
		for (name, value) in &self.literals {
			child.add_value(name.as_str(), Arc::clone(value));
		}
		ctx.with_new_ctx(child.freeze())
	}
}

impl ExecOperator for LiteralBound {
	fn required_context(&self) -> crate::exec::ContextLevel {
		self.inner.required_context()
	}

	fn execute(
		&self,
		ctx: &ExecutionContext,
	) -> crate::expr::FlowResult<crate::exec::ValueBatchStream> {
		self.inner.execute(&self.bound(ctx))
	}

	fn execute_encoded(
		&self,
		ctx: &ExecutionContext,
		format: surrealdb_rpc::RowFormat,
	) -> crate::expr::FlowResult<crate::exec::ValueBatchStream> {
		self.inner.execute_encoded(&self.bound(ctx), format)
	}

	fn access_mode(&self) -> crate::exec::AccessMode {
		self.inner.access_mode()
	}

	fn output_shape(&self) -> crate::exec::OutputShape {
		self.inner.output_shape()
	}
}

/// Whether `op`, a top-level statement of a request, is kept compiled for
/// later requests: it reads a request variable, and reads every one it reads
/// where one compilation serves every value of it
/// ([`source_only_request_variables`]), so a request that binds other values
/// to them is served the compilation. A statement that reads none, or reads
/// one elsewhere, is compiled with its request.
///
/// `reads` are the variables `op` reads when it runs, in `ctx` ([`run_time_reads`]), and `held`
/// is `op` as the cache of compiled statements keeps it, where the request has it, whose names
/// are worked out once.
pub(crate) fn kept_for_requests(
	op: &LogicalOp,
	held: Option<&KeptOp>,
	reads: &RunTimeReads,
	ctx: &crate::ctx::FrozenContext,
) -> bool {
	let source_only = &reads.names;
	if source_only.is_empty() {
		return false;
	}
	let elsewhere =
		|name: &str| ctx.is_request_param(name) && !source_only.iter().any(|kept| kept == name);
	match held {
		Some(held) => held.params(statement_params).iter().all(|name| !elsewhere(name)),
		None => statement_params(op).iter().all(|name| !elsewhere(name)),
	}
}

/// Whether `op`, a top-level statement of a request that reads no request
/// variable, is a read, write or schema statement that is kept for later
/// requests as written: its literals key the compilation, so a request that
/// writes it again is served the one kept.
///
/// A statement that reads any variable, or holds a closure, is not among them: the plan folds the
/// value of a variable a `LET` binds or the session holds, and a closure's body reads its own. A
/// `LET`, a block of statements, a statement evaluated as an expression and an `EXPLAIN` are not
/// among them either.
pub(crate) fn is_constant_read(op: &LogicalOp) -> bool {
	if is_constant_write(op) || is_constant_ddl(op) {
		return true;
	}
	!op.any(|node| {
		matches!(
			node,
			LogicalOp::Write(_)
				| LogicalOp::Ddl(_)
				| LogicalOp::Let(_)
				| LogicalOp::Sequence(_)
				| LogicalOp::Eval(_)
				| LogicalOp::Explain(_)
		)
	}) && statement_params(op).is_empty()
		&& !holds_a_closure(op)
}

/// Whether `op` is a constant write whose target and clauses read no request variable and hold no
/// nested statement or closure, so a second request with the same text may be served its
/// compilation.
fn is_constant_write(op: &LogicalOp) -> bool {
	let write = if let LogicalOp::Write(write) = op {
		write
	} else if let LogicalOp::Timeout(timeout) = op
		&& let LogicalOp::Write(write) = timeout.input.as_ref()
	{
		write
	} else {
		return false;
	};
	statement_params(op).is_empty()
		&& !holds_a_subquery(op)
		&& !holds_a_closure(op)
		&& WriteWalk::admits_constant(op, write)
}

/// Whether `op` is a constant `DEFINE FIELD` statement whose name, table and comment are written
/// rather than evaluated and which holds no migration clause, so it can be planned late-bound and
/// served from the statement cache.
///
/// A `Ddl` node exposes no scalars, so `statement_params`, `holds_a_subquery` and
/// `holds_a_closure` see nothing of the statement; its operands are inspected directly. The
/// clauses it stores (`VALUE`, `ASSERT`, `DEFAULT`, `PERMISSIONS`, ...) are kept as written and
/// key the compilation, so a variable they read is read where they run.
pub(crate) fn is_constant_ddl(op: &LogicalOp) -> bool {
	let LogicalOp::Ddl(ddl) = op else {
		return false;
	};
	let crate::expr::logical::LogicalDdlStatement::Define(define) = &ddl.statement else {
		return false;
	};
	matches!(
		define.as_ref(),
		crate::expr::statements::define::DefineStatement::Field(field)
			if field.migrate.is_none()
				&& crate::exec::ir::logical::ddl::field_operands_are_written(field)
	)
}

/// Whether `op` holds a closure: a variable its body reads as a source is read where the closure
/// runs, which the walks that find a statement's variables do not enter.
fn holds_a_closure(op: &LogicalOp) -> bool {
	op.visit_scalars_deep(&mut |scalar| match scalar.visit_deep(&mut |node| {
		if matches!(node, LogicalExpr::Closure(_)) {
			std::ops::ControlFlow::Break(())
		} else {
			std::ops::ControlFlow::Continue(())
		}
	}) {
		std::ops::ControlFlow::Break(()) => Err(()),
		std::ops::ControlFlow::Continue(()) => Ok(()),
	})
	.is_err()
}

/// `op`, a front end's plan compiled for a run in `exec` at re-entry depth
/// `depth`, for `principal`, with the names `shadowed`, and the session's own
/// values, read when it runs rather than folded, served from the compile
/// cache; see the module.
pub(crate) async fn front_end(
	exec: &ExecutionContext,
	op: LogicalOp,
	principal: Option<Arc<crate::iam::Auth>>,
	depth: u32,
	mut shadowed: Vec<String>,
) -> anyhow::Result<Arc<dyn ExecOperator>> {
	for name in crate::exec::planner::UNIT_RUNTIME_PARAMS {
		if !shadowed.iter().any(|shadow| shadow == name) {
			shadowed.push((*name).to_owned());
		}
	}
	let Some(txn) = exec.try_txn() else {
		anyhow::bail!(crate::exec::Error::InvalidStatement(
			"a query reached from an expression is planned in a transaction".to_owned()
		));
	};
	let op = Arc::new(op);
	let params = statement_params(&op);
	let params = params.into_iter().filter(|name| !shadowed.contains(name)).collect();
	let compile = || async {
		Ok(crate::exec::planner::plan_logical_scoped(
			(*op).clone(),
			exec.ctx(),
			exec.function_registry(),
			Arc::clone(&txn),
			principal.clone(),
			depth,
			exec.root().perms_suppressed,
			&shadowed,
		)
		.await?)
	};
	let Some(units) = exec.ctx().compiled_units() else {
		return compile().await;
	};
	let object = UnitObject::FrontEnd {
		op: Arc::clone(&op),
		depth,
		shadowed: shadowed.clone(),
	};
	let keyed = key_of(exec, ObjectRef::of(&object), principal.as_deref());
	served(exec, units.statements(), keyed, None, move || params, compile).await
}

/// Run `spec`, a late-bound statement a block reaches, in `frame`: the
/// statement planned for the catalog the frame's transaction reads, served
/// from the compile cache ([`statement`]), for the frame's principal, with
/// the names the block binds around it read from the frame. Answers its rows,
/// how its run ended, whether its value is its one row, and whether that one
/// row is itself an array-of-rows envelope.
pub(super) async fn run_served(
	frame: &ExecutionContext,
	op: &LogicalOp,
	spec: &super::program::ServedSpec,
) -> (Vec<crate::val::Value>, crate::expr::FlowResult<()>, bool, bool) {
	use futures::StreamExt;
	let principal = Some(Arc::clone(&frame.root().auth));
	let plan =
		match statement(frame, op.clone(), principal, spec.depth, spec.shadowed.clone()).await {
			Ok(plan) => plan,
			Err(e) => return (Vec::new(), Err(crate::expr::ControlFlow::Err(e)), false, false),
		};
	let scalar = matches!(plan.output_shape(), crate::exec::OutputShape::Scalar);
	frame.root().returned_rows.store(false, std::sync::atomic::Ordering::Relaxed);
	let mut stream = match plan.execute(frame) {
		Ok(stream) => stream,
		Err(signal) => return (Vec::new(), Err(signal), scalar, false),
	};
	let mut rows = Vec::new();
	while let Some(batch) = stream.next().await {
		match batch {
			Ok(batch) => rows.extend(batch.into_values()),
			Err(signal) => return (rows, Err(signal), scalar, false),
		}
	}
	let group_rows =
		scalar && frame.root().returned_rows.swap(false, std::sync::atomic::Ordering::Relaxed);
	(rows, Ok(()), scalar, group_rows)
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use crate::exec::operators::test_util::TestDb;

	/// An expression reached at run time is compiled on the compile cache's
	/// miss and served to a later transaction, while a context value it folds
	/// in holds the same value.
	#[tokio::test]
	async fn an_expression_reached_at_run_time_is_served_from_the_cache() {
		let db =
			TestDb::new("DEFINE FUNCTION fn::f($x: int) { RETURN $x + 1 }; CREATE t:1 SET n = 1;")
				.await;
		let expr = || {
			crate::exec::operators::test_util::parse_expr("fn::f((SELECT VALUE n FROM ONLY t:1))")
		};
		for (run, compiled) in [(0, 1), (1, 1)] {
			let ctx = db.exec_ctx().await;
			let units = Arc::clone(ctx.ctx().compiled_units().expect("the node keeps units"));
			let compiled_expr = super::expr(&ctx, expr(), Some(Arc::clone(&ctx.root().auth)), 0)
				.await
				.expect("compiles");
			let value = compiled_expr
				.evaluate(crate::exec::EvalContext::from_exec_ctx(&ctx))
				.await
				.expect("evaluates");
			assert_eq!(value, crate::val::Value::from(2), "run {run}");
			assert_eq!(units.exprs().stats().compiles, compiled, "run {run}");
			ctx.txn().cancel().await.expect("cancel");
		}
	}

	/// A statement reached at run time is planned for the value its source
	/// parameter holds: the same text under another value is not served the
	/// plan made for the first, which folded that value into its source.
	#[tokio::test]
	async fn a_served_statement_reads_the_value_its_source_parameter_holds() {
		let db = TestDb::new("CREATE t:1 SET n = 1; CREATE t:2 SET n = 2;").await;
		let op = || {
			let expr = crate::exec::operators::test_util::parse_expr("(SELECT VALUE n FROM $src)");
			let crate::expr::logical::LogicalExpr::Subquery(op) = expr else {
				panic!("not a statement: {expr:?}");
			};
			(*op).clone()
		};
		for n in [1, 2] {
			let ctx = db.exec_ctx().await;
			let rid = crate::val::RecordId::new("t".into(), crate::val::RecordIdKey::from(n));
			let ctx = ctx.with_params([("src", crate::val::Value::RecordId(rid))]);
			let principal = Some(Arc::clone(&ctx.root().auth));
			let plan = super::statement(&ctx, op(), principal, 0, Vec::new()).await.expect("plans");
			let rows = crate::exec::operators::test_util::collect(&plan, &ctx).await;
			assert_eq!(rows, vec![crate::val::Value::from(n)], "`$src` = t:{n}");
			ctx.txn().cancel().await.expect("cancel");
		}
	}

	fn record_user(user: &str) -> crate::dbs::Session {
		let rid = crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", user));
		crate::dbs::Session::for_record("test", "test", "user", rid)
	}

	const OWNED: &str = "
		DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE TABLE doc SCHEMALESS PERMISSIONS FULL;
		CREATE doc:1 SET owner = user:alice;
		CREATE doc:2 SET owner = user:bob;
	";

	/// A statement reached at run time is served to every record user of the
	/// access method it was planned for, and reads each caller's own `$auth`.
	#[tokio::test]
	async fn a_served_statement_reads_the_callers_auth() {
		let db = TestDb::new_with_auth(OWNED).await;
		let op = || {
			let expr = crate::exec::operators::test_util::parse_expr(
				"(SELECT VALUE id FROM doc WHERE owner = $auth)",
			);
			let crate::expr::logical::LogicalExpr::Subquery(op) = expr else {
				panic!("not a statement: {expr:?}");
			};
			(*op).clone()
		};
		for (user, sees) in [("alice", 1), ("bob", 2), ("alice", 1)] {
			let ctx = db.exec_ctx_as(&record_user(user), crate::kvs::TransactionType::Read).await;
			let principal = Some(Arc::clone(&ctx.root().auth));
			let plan = super::statement(&ctx, op(), principal, 0, Vec::new()).await.expect("plans");
			let rows = crate::exec::operators::test_util::collect(&plan, &ctx).await;
			let expected = crate::val::Value::RecordId(crate::val::RecordId::new(
				"doc".into(),
				crate::val::RecordIdKey::Number(sees),
			));
			assert_eq!(rows, vec![expected], "{user}");
			ctx.txn().cancel().await.expect("cancel");
		}
	}

	/// An expression reached at run time reads each caller's own `$auth`.
	#[tokio::test]
	async fn a_served_expression_reads_the_callers_auth() {
		let db = TestDb::new_with_auth(OWNED).await;
		for user in ["alice", "bob", "alice"] {
			let ctx = db.exec_ctx_as(&record_user(user), crate::kvs::TransactionType::Read).await;
			let principal = Some(Arc::clone(&ctx.root().auth));
			let expr = crate::exec::operators::test_util::parse_expr("$auth");
			let compiled = super::expr(&ctx, expr, principal, 0).await.expect("compiles");
			let value = compiled
				.evaluate(crate::exec::EvalContext::from_exec_ctx(&ctx))
				.await
				.expect("evaluates");
			let expected = crate::val::Value::RecordId(crate::val::RecordId::new(
				"user".into(),
				crate::val::RecordIdKey::String(user.into()),
			));
			assert_eq!(value, expected, "{user}");
			ctx.txn().cancel().await.expect("cancel");
		}
	}

	/// The unit a shared plan remembers is served to a later request only for
	/// what it was served for: a caller of another principal class, or a
	/// catalog changed since, is served by the cache as any request is, and
	/// sees what its own plan answers.
	#[tokio::test]
	async fn a_remembered_statement_is_served_only_for_what_it_was_served_for() {
		let db = TestDb::new_with_auth(
			"
			DEFINE ACCESS user ON DATABASE TYPE RECORD;
			DEFINE TABLE doc SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth;
			CREATE doc:1 SET owner = user:alice;
			CREATE doc:2 SET owner = user:bob;
			",
		)
		.await;
		let expr = crate::exec::operators::test_util::parse_expr(
			"(SELECT VALUE id FROM type::record('doc', $k))",
		);
		let crate::expr::logical::LogicalExpr::Subquery(op) = expr else {
			panic!("not a statement: {expr:?}");
		};
		let kept = super::KeptOp::new(Arc::new((*op).clone()));
		let doc = |n: i64| {
			crate::val::Value::RecordId(crate::val::RecordId::new(
				"doc".into(),
				crate::val::RecordIdKey::Number(n),
			))
		};
		let run = async |session: &crate::dbs::Session, key: i64| {
			let ctx = db
				.exec_ctx_as(session, crate::kvs::TransactionType::Read)
				.await
				.with_params([("k", crate::val::Value::from(key))]);
			let principal = Some(Arc::clone(&ctx.root().auth));
			let reads = super::run_time_reads(kept.uses(), ctx.ctx(), &[]);
			let plan = super::kept_request_statement(&ctx, kept.clone(), principal, reads)
				.await
				.expect("plans");
			let rows = crate::exec::operators::test_util::collect(&plan, &ctx).await;
			let hits =
				ctx.ctx().compiled_units().map(|units| units.request_statements().stats().hits);
			ctx.txn().cancel().await.expect("cancel");
			(rows, hits)
		};
		let owner = TestDb::owner();
		let alice = record_user("alice");
		let (rows, _) = run(&alice, 1).await;
		assert_eq!(rows, vec![doc(1)], "alice reads her own record");
		let (rows, hits) = run(&alice, 1).await;
		assert_eq!(rows, vec![doc(1)], "alice is served again");
		assert!(hits.is_some_and(|hits| hits >= 1), "the second request is a hit: {hits:?}");
		let (rows, _) = run(&alice, 2).await;
		assert_eq!(rows, Vec::<crate::val::Value>::new(), "alice is refused bob's record");
		let (rows, _) = run(&owner, 2).await;
		assert_eq!(rows, vec![doc(2)], "the owner is served a plan of its own class");
		let (rows, _) = run(&alice, 2).await;
		assert_eq!(rows, Vec::<crate::val::Value>::new(), "alice is served her class's plan again");
		db.run("DEFINE TABLE OVERWRITE doc SCHEMALESS PERMISSIONS FULL").await;
		let (rows, _) = run(&alice, 2).await;
		assert_eq!(rows, vec![doc(2)], "a changed permission is planned again");
	}

	/// A statement cached in `session_statements()` because its surface text
	/// names `$auth` is keyed only by `$auth`; any other session parameter a
	/// table permission clause reads (`$session`, `$token`, `$access`) must be
	/// read at run time rather than folded from the first session that
	/// compiled the plan.
	#[tokio::test]
	async fn a_session_statement_does_not_fold_unmentioned_session_params() {
		let db = TestDb::new_with_auth(
			"
			DEFINE ACCESS user ON DATABASE TYPE RECORD;
			DEFINE TABLE doc SCHEMALESS
				PERMISSIONS FOR select WHERE ip = $session.ip;
			CREATE doc:1 SET owner = user:alice, ip = '10.0.0.1';
			CREATE doc:2 SET owner = user:alice, ip = '10.0.0.2';
			",
		)
		.await;
		let parse_op = |sql: &str| {
			let expr = crate::exec::operators::test_util::parse_expr(sql);
			let crate::expr::logical::LogicalExpr::Subquery(op) = expr else {
				panic!("not a statement: {expr:?}");
			};
			(*op).clone()
		};

		for (ip, sees) in [("10.0.0.1", 1), ("10.0.0.2", 2)] {
			let mut session = record_user("alice");
			session.ip = Some(ip.to_owned());
			let ctx = db.exec_ctx_as(&session, crate::kvs::TransactionType::Read).await;
			let principal = Some(Arc::clone(&ctx.root().auth));
			let op = parse_op("(SELECT VALUE id FROM doc WHERE owner = $auth)");
			let plan = super::request_statement(&ctx, op, principal, false).await.expect("plans");
			let rows = crate::exec::operators::test_util::collect(&plan, &ctx).await;
			let expected = crate::val::Value::RecordId(crate::val::RecordId::new(
				"doc".into(),
				crate::val::RecordIdKey::Number(sees),
			));
			assert_eq!(rows, vec![expected], "request_statement for ip {ip}");
			ctx.txn().cancel().await.expect("cancel");
		}

		for (ip, key, sees) in
			[("10.0.0.1", 1, vec![1]), ("10.0.0.2", 1, vec![]), ("10.0.0.2", 2, vec![2])]
		{
			let mut session = record_user("alice");
			session.ip = Some(ip.to_owned());
			let ctx = db
				.exec_ctx_as(&session, crate::kvs::TransactionType::Read)
				.await
				.with_params([("k", crate::val::Value::from(key))]);
			let principal = Some(Arc::clone(&ctx.root().auth));
			let op = parse_op("(SELECT VALUE id FROM type::record('doc', $k) WHERE owner = $auth)");
			let kept = super::KeptOp::new(Arc::new(op));
			let reads = super::run_time_reads(kept.uses(), ctx.ctx(), &[]);
			let plan =
				super::kept_request_statement(&ctx, kept, principal, reads).await.expect("plans");
			let rows = crate::exec::operators::test_util::collect(&plan, &ctx).await;
			let expected: Vec<crate::val::Value> = sees
				.into_iter()
				.map(|n| {
					crate::val::Value::RecordId(crate::val::RecordId::new(
						"doc".into(),
						crate::val::RecordIdKey::Number(n),
					))
				})
				.collect();
			assert_eq!(rows, expected, "kept_request_statement for ip {ip}, key {key}");
			ctx.txn().cancel().await.expect("cancel");
		}
	}
}
