//! `LIVE SELECT`: registering a subscription.
//!
//! The statement's target and its document-independent `WHERE` are expressions
//! and are evaluated through the engine ([`crate::exec::entry`]).
//! The subscription written to the catalog, and the node-scoped key that lets
//! `KILL` find it, are persisted formats.

use anyhow::{Result, bail};
use surrealdb_types::ToSql;

use crate::catalog::providers::TableProvider;
use crate::catalog::{
	CompiledSubscription, NodeLiveQuery, SubscriptionDefinition, SubscriptionFields,
	SubscriptionQuery,
};
use crate::ctx::FrozenContext;
use crate::dbs::{Options, ParameterCapturePass, Variables};
use crate::exec::Error as ExecError;
use crate::exec::vm::live as vm_live;
use crate::expr::statements::live::{LiveFields, LiveStatement, is_document_dependent};
use crate::expr::visit::Visit;
use crate::key::schema::{NodeLiveQueryKey, SubscriptionKey};
use crate::val::Value;

/// The checks a `KILL` or a `LIVE` makes before it evaluates its operands: realtime is enabled,
/// and the session selects a namespace and a database.
pub(crate) fn realtime_checks(ctx: &FrozenContext, opt: &Options) -> Result<()> {
	// Is realtime enabled?
	ctx.realtime()?;
	// Valid options?
	opt.valid_for_db()?;
	Ok(())
}

/// The subscription a `LIVE SELECT` registers, as the session that issued it
/// defines it: its captured parameters, fields, query, authentication,
/// session and variables, on this node. Both phases of a statement build it
/// from the same `this`, so they agree on the definition.
fn subscription_of(
	this: &LiveStatement,
	ctx: &FrozenContext,
	opt: &Options,
) -> SubscriptionDefinition {
	let fields = match &this.fields {
		LiveFields::Diff => SubscriptionFields::Diff,
		LiveFields::Select(x) => SubscriptionFields::Select(x.clone()),
	};

	// The statement was just parsed, so its query is compiled by
	// construction; the uncompilable form only arises reading storage back.
	let query = SubscriptionQuery::Compiled(CompiledSubscription {
		fields,
		what: this.what.clone(),
		cond: this.cond.clone().map(|c| c.0),
		fetch: this.fetch.as_ref().map(|fs| fs.iter().map(|f| f.0.clone()).collect()),
	});

	completed(
		SubscriptionDefinition {
			id: this.id,
			node: ctx.node_id(),
			query,
			auth: None,
			session: None,
			vars: Default::default(),
			// Set by the registration, inside its transaction.
			watermark: 0,
		},
		ctx,
		opt,
	)
}

/// The subscription `definition` with what the session that runs the statement contributes: the
/// parameters its clauses capture, its authentication and session, and this node.
///
/// A `LIVE` states its identity and query; the session that issues it supplies the rest, so the
/// statement and a program that carries the statement's definition as a template register the
/// same subscription.
pub(crate) fn completed(
	mut definition: SubscriptionDefinition,
	ctx: &FrozenContext,
	opt: &Options,
) -> SubscriptionDefinition {
	let mut vars = Variables::new();
	let mut pass = ParameterCapturePass {
		context: ctx,
		captures: &mut vars,
	};
	if let SubscriptionQuery::Compiled(query) = &definition.query {
		if let SubscriptionFields::Select(x) = &query.fields {
			let _ = x.visit(&mut pass);
		};
		let _ = query.what.visit(&mut pass);
		if let Some(cond) = &query.cond {
			let _ = cond.visit(&mut pass);
		}
		if let Some(fetch) = &query.fetch {
			for i in fetch.iter() {
				let _ = i.visit(&mut pass);
			}
		}
	}
	definition.node = ctx.node_id();
	// Store the authentication of the current session with the subscription.
	definition.auth = Some(opt.auth.as_ref().clone());
	// Store the session value with the subscription.
	definition.session = ctx.value("session").cloned();
	// Add the captured variables to the subscription definition. Names are
	// converted to owned `String`s because the catalog stores
	// `BTreeMap<String, Value>`.
	definition.vars = vars.0.into_iter().map(|(k, v)| (k.into_string(), v)).collect();
	definition
}

/// Compile the unit of a `LIVE SELECT` as the statement arrives, before the
/// transaction that registers it opens.
///
/// The context holds a read transaction. `None` when the statement would not
/// register for any reason (realtime disabled, invalid options, a target that
/// is not an existing table) or the node serves it no unit: registration
/// raises those errors itself. Otherwise the unit's outcome, for
/// [`live_statement_compute`] to hold or raise.
pub(crate) async fn live_statement_arrive(
	this: &LiveStatement,
	ctx: &FrozenContext,
	opt: &Options,
) -> Option<vm_live::Arrived> {
	ctx.realtime().ok()?;
	opt.valid_for_db().ok()?;
	let exec = crate::exec::entry::frame(ctx, opt, None).await;
	let Ok(Value::Table(tb)) = crate::exec::entry::scalar(&exec, &this.what).await else {
		return None;
	};
	let (ns, db) = ctx.expect_ns_db_ids(opt).await.ok()?;
	let names = opt.ns_db().ok()?;
	let txn = ctx.tx();
	txn.expect_tb_by_name(names.0, names.1, &tb).await.ok()?;
	let subscription = subscription_of(this, ctx, opt);
	vm_live::arrive(ctx, &txn, (ns, db), names, &tb, &subscription).await
}

/// Register the subscription a `LIVE SELECT` names and return its id.
///
/// The context must already hold the statement's transaction. The target must
/// evaluate to a table that exists and is not a lightweight relation; the
/// subscription and its node key are written in that transaction, so the
/// registration commits or rolls back with the statement. `arrived` is the
/// unit compiled as the statement arrived, if any; nothing is compiled in this
/// transaction.
#[cfg_attr(
	feature = "observability",
	tracing::instrument(level = "trace", name = "LiveStatement::compute", skip_all)
)]
pub(crate) async fn live_statement_compute(
	this: &LiveStatement,
	ctx: &FrozenContext,
	opt: &Options,
	arrived: Option<vm_live::Arrived>,
) -> Result<Value> {
	let exec = crate::exec::entry::frame(ctx, opt, None).await;
	realtime_checks(ctx, opt)?;
	let subscription_definition = subscription_of(this, ctx, opt);
	// Process the live query table
	let target = crate::exec::entry::scalar(&exec, &this.what).await?;
	live_register(target, subscription_definition, ctx, opt, arrived).await
}

/// Register `subscription_definition` over `target`, the value the statement's target evaluated
/// to, and return its id, after [`realtime_checks`] and the evaluation of the target.
///
/// The rules of [`live_statement_compute`] hold: the target must be a table that exists and is not
/// a lightweight relation, and the subscription and its node key are written in the statement's
/// transaction.
pub(crate) async fn live_register(
	target: Value,
	mut subscription_definition: SubscriptionDefinition,
	ctx: &FrozenContext,
	opt: &Options,
	arrived: Option<vm_live::Arrived>,
) -> Result<Value> {
	// Get the Node ID
	let nid = ctx.node_id();
	// Get the id
	let live_query_id = subscription_definition.id;
	let Value::Table(tb) = target else {
		bail!(ExecError::LiveStatement {
			value: target.to_sql(),
		});
	};
	// Store the current Node ID
	subscription_definition.node = nid;
	// Get the NS and DB
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	// Get the transaction
	let txn = ctx.tx();
	// Ensure that the table definition exists.
	{
		let (ns, db) = opt.ns_db()?;
		let tbdef = txn.expect_tb_by_name(ns, db, &tb).await?;
		// Lightweight relations have no stored records, which the
		// notification path assumes, so a LIVE query on one is rejected.
		anyhow::ensure!(
			crate::kvs::lightweight::lightweight_relation(&tbdef.table_type).is_none(),
			crate::exec::Error::Thrown(
				"a LIVE query cannot subscribe to a LIGHTWEIGHT relation".to_owned()
			)
		);
	}
	// Validate full-text MATCHES, KNN operators, and index functions in the
	// subscription's own clauses before recording the subscription in storage.
	validate_live_subscription(ctx, opt, &txn, (ns, db), &tb, &subscription_definition).await?;
	// If the WHERE clause is document-independent (no field references or
	// document-event params), evaluate it now while we still have a full
	// execution context. This catches obviously broken expressions such as
	// `WHERE string::len(NONE)` at registration time instead of silently
	// suppressing every future notification. Run in the same no-write frame
	// notification evaluation uses (`NoWriteFrame::LiveClause`) so a write or
	// external side effect in `WHERE` cannot execute in the registration
	// transaction either.
	if let Some(cond) =
		subscription_definition.query.compiled().and_then(|query| query.cond.as_ref())
		&& !is_document_dependent(cond)
	{
		let exec = crate::exec::entry::frame(ctx, opt, None)
			.await
			.refusing_writes(crate::dbs::NoWriteFrame::LiveClause);
		if let Err(e) = crate::exec::entry::scalar(&exec, cond).await {
			bail!("LIVE query WHERE clause is invalid and will never match: {e}");
		}
	}
	// The router delivers the subscription from captured events, which
	// a lap on any node may reach after this transaction commits
	// though they were captured before it, so the subscription is
	// stored with the timestamp minted when it was registered: every
	// event committed or captured at or below it preceded the
	// registration, so a write executed before `LIVE SELECT` in
	// another open transaction is excluded even when that transaction
	// commits after this one; see [`TableReplay`](crate::lq::subscriber::TableReplay).
	subscription_definition.watermark = txn.timestamp().await?.as_versionstamp();
	// The changes this transaction has already captured on the table
	// precede the subscription too, and commit above the watermark
	// with the ones after it: the entry notes the subscription among
	// them, so the router notifies it of the later ones alone.
	txn.live_event_buffer_note_subscription(ns, db, &tb, live_query_id);
	// Insert the node live query
	let key = NodeLiveQueryKey {
		nd: nid,
		lq: live_query_id,
	};
	txn.replace_key(
		&key,
		&NodeLiveQuery {
			ns,
			db,
			tb: tb.clone(),
		},
	)
	.await?;
	// Insert the table live query
	let key = SubscriptionKey {
		ns,
		db,
		tb: std::borrow::Cow::Borrowed(&tb),
		lq: live_query_id,
	};
	txn.replace_key(&key, &subscription_definition.to_stored()).await?;
	// Bump the table's committed live-query cache timestamp, in the
	// same transaction as the row write above, so writers observe the
	// new subscription. A concurrent writer with a pre-commit snapshot
	// reads the OLD timestamp and cannot poison the cache.
	txn.bump_table_lives_cache(ns, db, &tb).await?;
	// A write whose snapshot predates this registration's commit does
	// not notify it; entered here, it is found by such a write once
	// that commits, and told then ([`crate::dbs::live_recheck`]). Only
	// the inline engine notifies on the write path; the router engine
	// replays committed changes, and no write asks.
	if ctx.config.datastore.live_query_engine == crate::kvs::LiveQueryEngine::Inline {
		let triggers = txn.commit_triggers();
		let token = triggers.live_registrations.begin(ns, db, &tb, live_query_id, txn.serial());
		txn.on_commit(Box::new(crate::dbs::live_recheck::SettleRegistration {
			triggers,
			token: Some(token),
		}))
		.await;
	}
	// Clear the cache
	txn.clear_cache();
	// Hold the unit compiled as the statement arrived; nothing is
	// compiled in this transaction.
	vm_live::registered(ctx, (ns, db), &tb, &subscription_definition, arrived).await?;
	// Return the query id
	Ok(crate::val::Uuid(live_query_id).into())
}

/// Validates index-dependent operators (`@@` / `@N@`, `<|...|>`, and index functions) in a
/// `LIVE SELECT`'s own `WHERE` and projection clauses before the subscription is persisted.
async fn validate_live_subscription(
	ctx: &FrozenContext,
	opt: &Options,
	txn: &crate::kvs::Transaction,
	(ns, db): (crate::catalog::NamespaceId, crate::catalog::DatabaseId),
	tb: &crate::val::TableName,
	subscription_definition: &SubscriptionDefinition,
) -> Result<()> {
	use crate::expr::logical::{
		FieldPath, LogicalExpr, LogicalField, LogicalFields, lower_expr, lower_fields,
	};
	use crate::expr::{BinaryOperator, Function};

	let Some(compiled) = subscription_definition.query.compiled() else {
		return Ok(());
	};
	let (ns_name, db_name) = opt.ns_db()?;
	let checked = crate::exec::permission::action_is_checked(
		ctx.auth_enabled(),
		&opt.auth,
		crate::iam::Action::View,
		Some(ns_name),
		Some(db_name),
	);

	let cond = compiled.cond.as_ref().map(|c| lower_expr(c.clone())).transpose()?;
	let projected: Vec<LogicalExpr> = match &compiled.fields {
		SubscriptionFields::Diff => Vec::new(),
		SubscriptionFields::Select(fields) => match lower_fields(fields.clone())? {
			LogicalFields::Value {
				expr,
				..
			} => vec![expr],
			LogicalFields::Select(items) => items
				.into_iter()
				.filter_map(|item| match item {
					LogicalField::All => None,
					LogicalField::Single {
						expr,
						..
					} => Some(expr),
				})
				.collect(),
		},
	};

	let mut registered = Vec::new();
	if let Some(cond_expr) = &cond {
		collect_registered_matches(cond_expr, &mut registered);
	}

	let mut clauses = Vec::new();
	if let Some(cond_expr) = &cond {
		collect_subscriber_exprs(cond_expr, &mut clauses);
	}
	for expr in &projected {
		collect_subscriber_exprs(expr, &mut clauses);
	}

	for expr in clauses {
		match expr {
			LogicalExpr::Binary {
				op: BinaryOperator::NearestNeighbor(_),
				..
			} => {
				bail!(ExecError::Query {
					message: "A KNN operator is not supported in a LIVE SELECT query".to_owned(),
				});
			}
			LogicalExpr::Call(call) => {
				if let Function::Normal(name) = &call.receiver
					&& ctx.function_registry().is_index_function(name)
				{
					bail!(ExecError::Query {
						message: format!(
							"Index function '{name}' is not supported in a LIVE SELECT query"
						),
					});
				}
			}
			LogicalExpr::Binary {
				left,
				op: BinaryOperator::Matches(_),
				right,
			} => {
				let is_registered = registered.contains(&expr);
				let path: Option<FieldPath> =
					left.field_path().or_else(|| subscriber_image_field_path(left));
				let query_ok =
					subscriber_query_valid(right, &subscription_definition.vars, checked);
				let Some(path) = path.filter(|_| is_registered && query_ok) else {
					bail!(crate::idx::Error::NoIndexFoundForMatch {
						exp: expr.to_sql(),
					});
				};
				if !crate::exec::vm::matches::has_subscriber_match_index(
					txn, ns, db, tb, &path, checked,
				)
				.await?
				{
					bail!(crate::idx::Error::NoIndexFoundForMatch {
						exp: expr.to_sql(),
					});
				}
			}
			LogicalExpr::Literal(_)
			| LogicalExpr::Array(_)
			| LogicalExpr::Set(_)
			| LogicalExpr::Object(_)
			| LogicalExpr::RecordId(_)
			| LogicalExpr::Param(_)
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
			| LogicalExpr::Closure(_)
			| LogicalExpr::If(_)
			| LogicalExpr::Throw(_)
			| LogicalExpr::Break
			| LogicalExpr::Continue
			| LogicalExpr::Subquery(_) => {}
		}
	}

	Ok(())
}

/// Collects `MATCHES` expressions reachable from `WHERE` through binary operators and negations,
/// matching [`crate::exec::ir::phys::matches`].
fn collect_registered_matches<'a>(
	expr: &'a crate::expr::logical::LogicalExpr,
	out: &mut Vec<&'a crate::expr::logical::LogicalExpr>,
) {
	use crate::expr::logical::LogicalExpr;
	use crate::expr::{BinaryOperator, PrefixOperator};

	let mut stack = vec![(expr, 0usize)];
	while let Some((node, depth)) = stack.pop() {
		if depth > crate::exec::ir::phys::matches::SAME_DEPTH {
			continue;
		}
		match node {
			LogicalExpr::Binary {
				left,
				op,
				right,
			} => {
				if matches!(op, BinaryOperator::Matches(_)) {
					out.push(node);
				}
				stack.push((right, depth + 1));
				stack.push((left, depth + 1));
			}
			LogicalExpr::Prefix {
				op: PrefixOperator::Not,
				expr: inner,
			} => {
				stack.push((inner, depth + 1));
			}
			LogicalExpr::Literal(_)
			| LogicalExpr::Array(_)
			| LogicalExpr::Set(_)
			| LogicalExpr::Object(_)
			| LogicalExpr::RecordId(_)
			| LogicalExpr::Param(_)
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
			| LogicalExpr::Call(_)
			| LogicalExpr::Closure(_)
			| LogicalExpr::If(_)
			| LogicalExpr::Throw(_)
			| LogicalExpr::Break
			| LogicalExpr::Continue
			| LogicalExpr::Subquery(_) => {}
		}
	}
}

/// Collects every expression node in `expr`, stopping at nested statements (`Subquery`, already a
/// leaf of `for_each_child`) and closures (`Closure`).
fn collect_subscriber_exprs<'a>(
	expr: &'a crate::expr::logical::LogicalExpr,
	out: &mut Vec<&'a crate::expr::logical::LogicalExpr>,
) {
	use crate::expr::logical::LogicalExpr;

	let mut stack = vec![expr];
	let mut children = Vec::new();
	while let Some(node) = stack.pop() {
		if matches!(node, LogicalExpr::Closure(_) | LogicalExpr::Subquery(_)) {
			continue;
		}
		out.push(node);
		children.clear();
		node.for_each_child(&mut |child| children.push(child));
		stack.extend(children.iter().rev().copied());
	}
}

/// Extracts `<path>` from `$before.<path>` or `$after.<path>`.
fn subscriber_image_field_path(
	expr: &crate::expr::logical::LogicalExpr,
) -> Option<crate::expr::logical::FieldPath> {
	use crate::expr::logical::{FieldPath, FieldSegment, LogicalExpr};

	let mut segments = Vec::new();
	let mut cur = expr;
	loop {
		match cur {
			LogicalExpr::Access {
				base,
				field,
			} => {
				segments.push(FieldSegment::Field(field.clone()));
				if let LogicalExpr::Param(param) = base.as_ref()
					&& matches!(param.as_str(), "before" | "after")
				{
					segments.reverse();
					return Some(FieldPath::new(segments));
				}
				cur = base;
			}
			LogicalExpr::Each(base) => {
				segments.push(FieldSegment::All);
				cur = base;
			}
			LogicalExpr::Literal(_)
			| LogicalExpr::Array(_)
			| LogicalExpr::Set(_)
			| LogicalExpr::Object(_)
			| LogicalExpr::RecordId(_)
			| LogicalExpr::Param(_)
			| LogicalExpr::Table(_)
			| LogicalExpr::Mock(_)
			| LogicalExpr::Constant(_)
			| LogicalExpr::Field(_)
			| LogicalExpr::Doc
			| LogicalExpr::Current
			| LogicalExpr::Index {
				..
			}
			| LogicalExpr::First(_)
			| LogicalExpr::Last(_)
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
			| LogicalExpr::Subquery(_) => return None,
		}
	}
}

/// Whether `right` is a valid row-independent query operand for `MATCHES` in a `LIVE SELECT`.
fn subscriber_query_valid(
	right: &crate::expr::logical::LogicalExpr,
	vars: &std::collections::BTreeMap<String, Value>,
	checked: bool,
) -> bool {
	use crate::expr::logical::LogicalExpr;
	use crate::expr::{BinaryOperator, Function};

	match right {
		LogicalExpr::Literal(_) => return true,
		LogicalExpr::Param(param) => {
			return !matches!(param.as_str(), "before" | "after" | "event" | "value" | "this");
		}
		LogicalExpr::Array(_)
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
		| LogicalExpr::Subquery(_) => {}
	}

	let mut pending = vec![right];
	let mut budget = 64usize;
	while let Some(node) = pending.pop() {
		let Some(budget_left) = budget.checked_sub(1) else {
			return false;
		};
		budget = budget_left;
		match node {
			LogicalExpr::Literal(_)
			| LogicalExpr::Table(_)
			| LogicalExpr::Mock(_)
			| LogicalExpr::Constant(_) => {}
			LogicalExpr::Param(param) => {
				if matches!(
					param.as_str(),
					"before" | "after" | "event" | "value" | "this" | "session"
				) {
					return false;
				}
				if checked
					&& (param.as_str() == "auth"
						|| vars.get(param.as_str()).is_some_and(value_holds_record_id))
				{
					return false;
				}
			}
			LogicalExpr::RecordId(_) if checked => return false,
			LogicalExpr::RecordId(_)
			| LogicalExpr::Array(_)
			| LogicalExpr::Set(_)
			| LogicalExpr::Object(_)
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
			| LogicalExpr::Method {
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
			} => {
				node.for_each_child(&mut |child| pending.push(child));
			}
			LogicalExpr::Binary {
				op,
				..
			} => {
				if matches!(
					op,
					BinaryOperator::And
						| BinaryOperator::Or
						| BinaryOperator::TenaryCondition
						| BinaryOperator::NullCoalescing
				) {
					return false;
				}
				node.for_each_child(&mut |child| pending.push(child));
			}
			LogicalExpr::Call(call) => {
				if matches!(&call.receiver, Function::Script(..)) {
					return false;
				}
				node.for_each_child(&mut |child| pending.push(child));
			}
			LogicalExpr::Field(_)
			| LogicalExpr::Doc
			| LogicalExpr::Current
			| LogicalExpr::Filter {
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
			| LogicalExpr::Invoke {
				..
			}
			| LogicalExpr::Closure(_)
			| LogicalExpr::If(_)
			| LogicalExpr::Throw(_)
			| LogicalExpr::Break
			| LogicalExpr::Continue
			| LogicalExpr::Subquery(_) => return false,
		}
	}
	true
}

fn value_holds_record_id(value: &Value) -> bool {
	let mut stack = vec![value];
	while let Some(cur) = stack.pop() {
		match cur {
			Value::RecordId(_) => return true,
			Value::Array(arr) => stack.extend(arr.iter()),
			Value::Set(set) => stack.extend(set.iter()),
			Value::Object(obj) => stack.extend(obj.values()),
			Value::Range(range) => {
				for bound in [&range.start, &range.end] {
					match bound {
						std::ops::Bound::Included(v) | std::ops::Bound::Excluded(v) => {
							stack.push(v);
						}
						std::ops::Bound::Unbounded => {}
					}
				}
			}
			Value::None
			| Value::Null
			| Value::Bool(_)
			| Value::Number(_)
			| Value::String(_)
			| Value::Duration(_)
			| Value::Datetime(_)
			| Value::Date(_)
			| Value::Time(_)
			| Value::Timestamp(_)
			| Value::Interval(_)
			| Value::Uuid(_)
			| Value::Geometry(_)
			| Value::Bytes(_)
			| Value::Table(_)
			| Value::File(_)
			| Value::Regex(_)
			| Value::Closure(_) => {}
		}
	}
	false
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
	use std::sync::Arc;

	use anyhow::Result;

	use crate::catalog::providers::{CatalogProvider, TableProvider};
	use crate::channel::Receiver;
	use crate::dbs::{Capabilities, Session};
	use crate::kvs::Datastore;
	use crate::kvs::TransactionType::Write;
	use crate::syn;
	use crate::types::{
		PublicAction, PublicNotification, PublicRecordId, PublicRecordIdKey, PublicValue,
	};

	pub async fn new_ds() -> Result<(Receiver<PublicNotification>, Arc<Datastore>)> {
		let (send, recv) = crate::channel::bounded(1000);
		let ds = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_notify(send)
			.build_with_path("memory")
			.await?;
		Ok((recv, ds))
	}

	#[tokio::test]
	async fn test_table_definition_is_created_for_live_query() {
		let (recv, dbs) = new_ds().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		let ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);

		let tx = dbs.transaction(Write).await.unwrap();
		let db = tx.ensure_ns_db(None, ns, db).await.unwrap();
		tx.commit().await.unwrap();

		// Create a new transaction and verify that there are no tables defined.
		let tx = dbs.transaction(Write).await.unwrap();
		let table_occurrences = &*(tx.all_tb(db.namespace_id, db.database_id, None).await.unwrap());
		assert!(table_occurrences.is_empty());
		tx.cancel().await.unwrap();

		// Define the table
		let define_statement = format!("DEFINE TABLE {tb};");
		dbs.execute(&define_statement, &ses, None).await.unwrap();

		// Initiate a live query statement
		let lq_stmt = format!("LIVE SELECT * FROM {}", tb);
		let live_query_response = &mut dbs.execute(&lq_stmt, &ses, None).await.unwrap();

		let live_id = live_query_response.remove(0).result.unwrap();
		let PublicValue::Uuid(live_id) = live_id else {
			panic!("expected uuid");
		};

		// Verify that the table definition has been created.
		let tx = dbs.transaction(Write).await.unwrap();
		let table_occurrences = &*(tx.all_tb(db.namespace_id, db.database_id, None).await.unwrap());
		assert_eq!(table_occurrences.len(), 1);
		assert_eq!(table_occurrences[0].name, tb);
		tx.cancel().await.unwrap();

		// Initiate a Create record
		let create_statement = format!("CREATE {tb}:test_true SET condition = true");
		let create_response = &mut dbs.execute(&create_statement, &ses, None).await.unwrap();
		assert_eq!(create_response.len(), 1);
		let expected_record: PublicValue = syn::value(&format!(
			"[{{
				id: {tb}:test_true,
				condition: true,
			}}]"
		))
		.unwrap();

		let tmp = create_response.remove(0).result.unwrap();
		assert_eq!(tmp, expected_record);

		// Create a new transaction to verify that the same table was used.
		let tx = dbs.transaction(Write).await.unwrap();
		let table_occurrences = &*(tx.all_tb(db.namespace_id, db.database_id, None).await.unwrap());
		assert_eq!(table_occurrences.len(), 1);
		assert_eq!(table_occurrences[0].name, tb);
		tx.cancel().await.unwrap();

		// Validate notification
		let notification = recv.recv().await.unwrap();
		assert_eq!(
			notification,
			PublicNotification::new(
				live_id,
				None,
				PublicAction::Create,
				PublicValue::RecordId(PublicRecordId {
					table: tb.into(),
					key: PublicRecordIdKey::String("test_true".to_owned())
				}),
				syn::value(&format!(
					"{{
						id: {tb}:test_true,
						condition: true,
					}}"
				))
				.unwrap(),
			)
		);
	}

	#[tokio::test]
	async fn test_table_exists_for_live_query() {
		let (_, dbs) = new_ds().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		let ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);

		let tx = dbs.transaction(Write).await.unwrap();
		let db = tx.ensure_ns_db(None, ns, db).await.unwrap();
		tx.commit().await.unwrap();

		// Create a new transaction and verify that there are no tables defined.
		let tx = dbs.transaction(Write).await.unwrap();
		let table_occurrences = &*(tx.all_tb(db.namespace_id, db.database_id, None).await.unwrap());
		assert!(table_occurrences.is_empty());
		tx.cancel().await.unwrap();

		// Initiate a Create record
		let create_statement = format!("CREATE {}:test_true SET condition = true", tb);
		dbs.execute(&create_statement, &ses, None).await.unwrap();

		// Create a new transaction and confirm that a new table is created.
		let tx = dbs.transaction(Write).await.unwrap();
		let table_occurrences = &*(tx.all_tb(db.namespace_id, db.database_id, None).await.unwrap());
		assert_eq!(table_occurrences.len(), 1);
		assert_eq!(table_occurrences[0].name, tb);
		tx.cancel().await.unwrap();

		// Initiate a live query statement
		let lq_stmt = format!("LIVE SELECT * FROM {}", tb);
		dbs.execute(&lq_stmt, &ses, None).await.unwrap();

		// Verify that the old table definition was used.
		let tx = dbs.transaction(Write).await.unwrap();
		let table_occurrences = &*(tx.all_tb(db.namespace_id, db.database_id, None).await.unwrap());
		assert_eq!(table_occurrences.len(), 1);
		assert_eq!(table_occurrences[0].name, tb);
		tx.cancel().await.unwrap();
	}
}
