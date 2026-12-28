use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{
	Enum, FieldValue, InputValue, Object, ResolverContext, SubscriptionField,
	SubscriptionFieldFuture, TypeRef,
};
use async_graphql::{Name, SelectionField, Value as GraphqlValue};
use futures::{StreamExt, stream};
use surrealdb_expr::parser::{TopLevelExpr, expr_for_definition};
use surrealdb_types::{Action as PublicAction, Notification as PublicNotification, ToSql};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::answers::{Answer, Kept, LaterPart, arguments, expect_parent, known_field};
use super::columns::table_label;
use super::error::{GraphqlError, internal_error, resolver_error};
use super::field_errors::Gone;
use super::registry::{Registry, Table, Tables};
use super::tables::{
	CachedRecord, ExposedTable, Roots, binary, columns_only, join, parse_filter_arg, table_of,
};
use super::utils::{GraphqlValueUtils, execute_statement};
use super::{ids, naming};
use crate::dbs::Session;
use crate::expr::statements::live::LiveFields;
use crate::expr::statements::{KillStatement, LiveStatement};
use crate::expr::{BinaryOperator, Cond, Expr, Fetch, Fetchs, Fields, Idiom, Literal};
use crate::kvs::Datastore;
use crate::val::{RecordId, TableName, Value};

/// Routes LIVE query notifications to their specific GraphQL subscribers.
///
/// Each GraphQL subscription registers its live query UUID and receives a
/// dedicated bounded mpsc channel. Notifications are dispatched in O(1) via
/// HashMap lookup. When a subscriber's channel is full the notification is
/// dropped (analogous to the "lagged" behaviour of broadcast channels).
pub struct NotificationRouter {
	routes: RwLock<HashMap<Uuid, mpsc::Sender<PublicNotification>>>,
	channel_capacity: usize,
}

impl NotificationRouter {
	pub fn new(channel_capacity: usize) -> Self {
		Self {
			routes: RwLock::new(HashMap::new()),
			channel_capacity: channel_capacity.max(1),
		}
	}

	fn subscribe(&self, live_id: Uuid) -> mpsc::Receiver<PublicNotification> {
		let (tx, rx) = mpsc::channel(self.channel_capacity);
		self.routes.write().unwrap_or_else(|e| e.into_inner()).insert(live_id, tx);
		rx
	}

	fn unsubscribe(&self, live_id: &Uuid) {
		self.routes.write().unwrap_or_else(|e| e.into_inner()).remove(live_id);
	}

	/// Route a notification to the matching subscriber, if any.
	///
	/// Clones the notification only when a matching subscriber exists.
	/// If the subscriber's channel is full the notification is dropped
	/// rather than blocking the dispatch loop.
	pub fn dispatch(&self, notification: &PublicNotification) {
		let routes = self.routes.read().unwrap_or_else(|e| e.into_inner());
		if let Some(sender) = routes.get(&notification.id) {
			match sender.try_send(notification.clone()) {
				Ok(()) => {}
				Err(mpsc::error::TrySendError::Full(_)) => {
					warn!(
						live_id = %notification.id,
						"GraphQL subscription channel full, notification dropped"
					);
				}
				Err(mpsc::error::TrySendError::Closed(_)) => {
					trace!(
						live_id = %notification.id,
						"GraphQL subscription channel closed, stale route"
					);
				}
			}
		}
	}

	pub fn has_subscribers(&self) -> bool {
		!self.routes.read().unwrap_or_else(|e| e.into_inner()).is_empty()
	}
}

/// The type of what has happened to a record.
const CHANGE_ACTION_TYPE: &str = "ChangeAction";

/// What has happened to a record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Action {
	Created,
	Updated,
	Deleted,
}

impl Action {
	const ALL: [Self; 3] = [Self::Created, Self::Updated, Self::Deleted];

	fn name(self) -> &'static str {
		match self {
			Action::Created => "CREATED",
			Action::Updated => "UPDATED",
			Action::Deleted => "DELETED",
		}
	}
}

/// One change to a record, as the live query reports it.
struct Change {
	action: Action,
	/// The record after the change, or before it when it was deleted.
	record: Arc<CachedRecord>,
}

impl Change {
	/// The change a notification is about. `None` for one that is about no record.
	fn new(notification: PublicNotification) -> Option<Result<Self, GraphqlError>> {
		let action = match notification.action {
			PublicAction::Create => Action::Created,
			PublicAction::Update => Action::Updated,
			PublicAction::Delete => Action::Deleted,
			PublicAction::Killed => return None,
			// The condition or the projection of the live query failed on a record.
			PublicAction::Error => {
				let result: Value = notification.result.into();
				let message = if let Value::String(message) = &result {
					message.to_string()
				} else {
					result.to_sql()
				};
				return Some(Err(resolver_error(message)));
			}
		};
		let record: Value = notification.record.into();
		let result: Value = notification.result.into();
		let Value::Object(data) = result else {
			return None;
		};
		let rid = extract_record_id(&data, &record)?;
		Some(Ok(Self {
			action,
			record: Arc::new(CachedRecord {
				rid,
				version: None,
				data,
			}),
		}))
	}

	/// The record, unless it is gone.
	fn record(&self) -> Option<Answer> {
		(self.action != Action::Deleted).then(|| self.answer())
	}

	fn answer(&self) -> Answer {
		Answer::Thing(Arc::clone(&self.record) as _, None)
	}
}

/// The `ChangeAction` enum.
pub(crate) fn change_action_type() -> Enum {
	Action::ALL.into_iter().fold(
		Enum::new(CHANGE_ACTION_TYPE).description("What has happened to a record."),
		|actions, action| actions.item(action.name()),
	)
}

/// Generate the subscription root fields of `tables`: one that sends the records as they change,
/// and one that also says what has happened to them.
pub(crate) fn process_subscriptions(
	tables: &[ExposedTable<'_>],
	registry: &mut Registry,
	roots: &mut Roots,
) {
	let mut add =
		|name: String,
		 table: &Table,
		 field: &dyn Fn(&str, &mut Registry) -> Result<SubscriptionField, GraphqlError>| {
			let what = format!("the subscription `{name}`");
			roots.subscription.extend(registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field("Subscription", &name, table_label(&table.name))?;
				field(&name, registry)
			}));
		};
	for exposed in tables {
		let name = naming::subscription_field_name(exposed.definition);
		add(name, &exposed.table, &|name, _| Ok(record_subscription(name, &exposed.table)));
	}
	// The names of these are invented, so they come after those of all tables.
	for exposed in tables {
		let name = naming::subscription_field_name(exposed.definition);
		add(naming::change_field_name(&name), &exposed.table, &|name, registry| {
			change_subscription(name, &exposed.table, registry)
		});
	}
}

/// The subscription to the records of a table, as each is after a change.
fn record_subscription(name: &str, table: &Table) -> SubscriptionField {
	let description = format!(
		"LIVE query notifications for `{}`: each record after a change, and `null` when it was \
		 deleted",
		table.name
	);
	live_field(
		name,
		table,
		TypeRef::named(&table.type_name),
		|ctx| selected(&ctx.field()),
		|change| change.record(),
	)
	.description(description)
}

/// The subscription to what happens to the records of a table.
fn change_subscription(
	name: &str,
	table: &Table,
	registry: &mut Registry,
) -> Result<SubscriptionField, GraphqlError> {
	let type_name = naming::change_type_name(&table.type_name);
	registry.claim_type(&type_name, table_label(&table.name))?;
	registry.push(
		Object::new(&type_name)
			.description(format!("A change to a `{}` record.", table.name))
			.field(
				known_field("action", TypeRef::named_nn(CHANGE_ACTION_TYPE), |ctx| {
					let action = expect_parent::<Change>(ctx)?.action.name();
					Ok(Some(Answer::Plain(GraphqlValue::Enum(Name::new(action)))))
				})
				.description("What has happened to the record."),
			)
			.field(
				known_field("record", TypeRef::named(&table.type_name), |ctx| {
					Ok(expect_parent::<Change>(ctx)?.record())
				})
				.description("The record after the change. `null` when it was deleted."),
			)
			.field(
				known_field("created", TypeRef::named_nn_list_nn(&table.type_name), |ctx| {
					let change = expect_parent::<Change>(ctx)?;
					let is_new = change.action == Action::Created;
					let records = is_new.then(|| change.answer()).into_iter().collect();
					Ok(Some(Answer::List(records)))
				})
				.description(
					"The record when it is new, for Relay's `@appendNode` and `@prependNode`. The \
					 list is empty otherwise, for they take a `null` for a mistake.",
				),
			)
			.field(
				known_field("deletedId", TypeRef::named(TypeRef::ID), |ctx| {
					let change = expect_parent::<Change>(ctx)?;
					Ok((change.action == Action::Deleted)
						.then(|| Answer::Plain(ids::to_graphql(&change.record.rid))))
				})
				.description(
					"The id of the record when it was deleted, for Relay's `@deleteRecord` and \
					 `@deleteEdge`.",
				),
			),
	);
	Ok(live_field(
		name,
		table,
		TypeRef::named_nn(type_name),
		|ctx| {
			let change = ctx.field();
			let records =
				change.selection_set().filter(|field| matches!(field.name(), "record" | "created"));
			records.flat_map(|record| selected(&record)).collect()
		},
		|change| Some(Answer::thing(change)),
	)
	.description(format!(
		"LIVE query notifications for `{}`, each with what has happened to the record",
		table.name
	)))
}

/// The names of the fields the client selects on `field`.
fn selected(field: &SelectionField<'_>) -> HashSet<String> {
	field.selection_set().map(|field| field.name().to_owned()).collect()
}

/// A subscription field over the live query of a table.
///
/// `selected` finds the fields of the record the client asks for, and `show` makes the answer of
/// the field out of a change.
fn live_field(
	name: &str,
	table: &Table,
	ty: TypeRef,
	selected: impl Fn(&ResolverContext<'_>) -> HashSet<String> + Copy + Send + Sync + 'static,
	show: impl Fn(Change) -> Option<Answer> + Copy + Send + Sync + 'static,
) -> SubscriptionField {
	let filter_name = naming::filter_input_name(&table.type_name);
	let tb_name = table.name.clone();
	SubscriptionField::new(name, ty, move |ctx| {
		let tb_name = tb_name.clone();
		SubscriptionFieldFuture::new(async move {
			let field = ctx.field();
			let key = field.alias().unwrap_or(field.name()).to_owned();
			let kept = ctx.data_opt::<Arc<Kept>>().cloned();
			let value =
				|answer: Option<Answer>| answer.map_or(FieldValue::NULL, Answer::into_field_value);
			if ctx.data_opt::<LaterPart>().is_some() {
				// A deferred part of an event. It is about the same change as the rest.
				let event = kept.and_then(|kept| kept.get(&key));
				let event = event.ok_or_else(|| internal_error("the event is not there"))?;
				return Ok(stream::iter([event.map(value)]).boxed());
			}

			let ds = ctx.data::<Arc<Datastore>>()?;
			let sess = ctx.data::<Arc<Session>>()?;
			let router = ctx.data::<Arc<NotificationRouter>>().map_err(|_| {
				async_graphql::Error::new(
					"GraphQL subscriptions are not enabled on this server node",
				)
			})?;
			let args = arguments(&ctx);
			let table = table_of(&ctx, &tb_name)?;

			let live_sess = sess.as_ref().clone().with_rt(true);
			let fields = if kept.is_some() {
				// There is more to come than what is selected here.
				LiveFields::Select(Fields::all())
			} else {
				live_fields(table, &selected(&ctx))
			};
			let cond = parse_subscription_cond(&args, table, Tables::of(&ctx)?)?;
			let fetch = parse_fetch_arg(&args)?;
			let cleanup =
				start_owned_live_query(ds, live_sess, router, &tb_name, fields, cond, fetch)
					.await?;
			let receiver = router.subscribe(cleanup.live_id);

			// unfold is used here instead of try_async_stream, because try_async_stream causes a
			// baffling requirement for `ctx` to have a static lifetime.
			let changes = stream::unfold((receiver, cleanup), |mut f| async move {
				loop {
					let notification = f.0.recv().await?;
					if let PublicAction::Killed = notification.action {
						return None;
					}

					if let Some(change) = Change::new(notification) {
						return Some((change, f));
					}
				}
			});
			let gone = ctx.data_opt::<Arc<Gone>>().cloned();
			let events = changes.map(move |change| {
				let answer = change.map(show)?;
				if let Some(gone) = &gone {
					gone.note(&key, answer.is_none());
				}
				if let Some(kept) = &kept {
					kept.start_over(&key, answer.clone());
				}
				Ok(value(answer))
			});
			Ok(events.boxed())
		})
	})
	.argument(InputValue::new("id", TypeRef::named(TypeRef::ID)))
	.argument(InputValue::new("filter", TypeRef::named(&filter_name)))
	.argument(InputValue::new("where", TypeRef::named(filter_name)))
	.argument(InputValue::new("fetch", TypeRef::named_nn_list(TypeRef::STRING)))
}

/// What the live query of `table` has to read for the fields `selected`. The API may call a column
/// something else than the database does.
fn live_fields(table: &Table, selected: &HashSet<String>) -> LiveFields {
	let columns = table.columns.iter().filter(|column| {
		selected.contains(&column.name)
			|| selected.contains(&naming::connection_field_name(&column.name))
	});
	let keys = std::iter::once("id").chain(columns.map(|column| column.key.as_str()));
	LiveFields::Select(columns_only(keys))
}

fn parse_subscription_cond(
	args: &IndexMap<Name, GraphqlValue>,
	table: &Table,
	tables: &Tables,
) -> Result<Option<Cond>, GraphqlError> {
	let conds = [parse_id_cond(args, table, tables)?, parse_filter_arg(args, table, tables)?];
	let cond = join(&BinaryOperator::And, conds.into_iter().flatten());
	// The database keeps a live query as a text. When it cannot read that back, the live query
	// never sends an event, and says so to nobody.
	if let Some(cond) = &cond
		&& expr_for_definition(&cond.to_stored_sql()).is_err()
	{
		return Err(resolver_error("The filter is too long for a subscription"));
	}
	Ok(cond.map(Cond))
}

fn parse_id_cond(
	args: &IndexMap<Name, GraphqlValue>,
	table: &Table,
	tables: &Tables,
) -> Result<Option<Expr>, GraphqlError> {
	let id = match args.get("id") {
		None | Some(GraphqlValue::Null) => return Ok(None),
		Some(id) => id,
	};
	let rid = ids::parse(id, std::slice::from_ref(&table.name), tables)?;
	Ok(Some(binary(
		Expr::Idiom(Idiom::field("id".to_string())),
		BinaryOperator::Equal,
		Value::RecordId(rid).into_literal(),
	)))
}

fn parse_fetch_arg(
	args: &IndexMap<Name, GraphqlValue>,
) -> Result<Option<Fetchs>, async_graphql::Error> {
	let Some(fetch_value) = args.get("fetch") else {
		return Ok(None);
	};
	if matches!(fetch_value, GraphqlValue::Null) {
		return Ok(None);
	}

	let GraphqlValue::List(items) = fetch_value else {
		return Err(async_graphql::Error::new("fetch must be a list of strings"));
	};
	let mut values: Vec<String> = Vec::with_capacity(items.len());
	for item in items {
		let Some(path) = item.as_string() else {
			return Err(async_graphql::Error::new("fetch must be a list of strings"));
		};
		values.push(path);
	}

	if values.is_empty() {
		return Ok(None);
	}

	let mut fetches = Vec::with_capacity(values.len());
	for path in values {
		let idiom = crate::syn::idiom(&path)
			.map_err(|_| async_graphql::Error::new(format!("Invalid fetch path: {path}")))?;
		fetches.push(Fetch(Expr::Idiom(idiom)));
	}

	Ok(Some(Fetchs::new(fetches)))
}

fn extract_record_id(obj: &crate::val::Object, fallback: &Value) -> Option<RecordId> {
	if let Some(Value::RecordId(rid)) = obj.get("id") {
		Some(rid.clone())
	} else if let Value::RecordId(rid) = fallback {
		Some(rid.clone())
	} else {
		None
	}
}

/// Register the live query on a task of its own and hand back its cleanup guard.
///
/// The registration commits before its result reaches the caller. Were the
/// registration awaited inline, or were a bare id sent across the channel,
/// dropping the caller before it takes ownership of the guard would leave a
/// live query nobody kills. Running the registration on its own task and
/// wrapping the id in [`LiveQueryCleanup`] before sending ensures the guard's
/// `Drop` runs whether the caller disappears before `send`, after `send` while
/// the guard is still buffered in the channel, or after the stream is built.
async fn start_owned_live_query(
	ds: &Arc<Datastore>,
	sess: Session,
	router: &Arc<NotificationRouter>,
	table: &TableName,
	fields: LiveFields,
	cond: Option<Cond>,
	fetch: Option<Fetchs>,
) -> Result<LiveQueryCleanup, async_graphql::Error> {
	let (tx, rx) = tokio::sync::oneshot::channel();
	let ds = Arc::clone(ds);
	let router = Arc::clone(router);
	let table = table.clone();
	tokio::spawn(async move {
		let started = start_table_live_query(&ds, &sess, &table, fields, cond, fetch)
			.await
			.map(|live_id| LiveQueryCleanup::new(ds, sess, live_id, router));
		let _ = tx.send(started);
	});
	match rx.await {
		Ok(started) => started,
		Err(_) => Err(resolver_error("the LIVE query registration was aborted").into()),
	}
}

async fn start_table_live_query(
	ds: &Datastore,
	sess: &Session,
	table: &TableName,
	fields: LiveFields,
	cond: Option<Cond>,
	fetch: Option<Fetchs>,
) -> Result<Uuid, async_graphql::Error> {
	let stmt = LiveStatement {
		id: Uuid::nil(),
		node: Uuid::nil(),
		fields,
		what: Expr::Table(table.clone()),
		cond,
		fetch,
	};
	let res = execute_statement(ds, sess, TopLevelExpr::Live(Box::new(stmt))).await?;

	if let Value::Uuid(id) = res {
		Ok(id.into())
	} else {
		Err(resolver_error(format!("LIVE query did not return a UUID, got {}", res.to_sql()))
			.into())
	}
}

async fn kill_live_query(
	ds: &Datastore,
	sess: &Session,
	live_id: Uuid,
) -> Result<(), GraphqlError> {
	let stmt = KillStatement {
		id: Expr::Literal(Literal::Uuid(live_id.into())),
	};
	let _ = execute_statement(ds, sess, TopLevelExpr::Kill(stmt)).await?;
	Ok(())
}

struct LiveQueryCleanup {
	ds: Arc<Datastore>,
	sess: Session,
	live_id: Uuid,
	router: Arc<NotificationRouter>,
}

impl LiveQueryCleanup {
	fn new(
		ds: Arc<Datastore>,
		sess: Session,
		live_id: Uuid,
		router: Arc<NotificationRouter>,
	) -> Self {
		Self {
			ds,
			sess,
			live_id,
			router,
		}
	}
}

impl Drop for LiveQueryCleanup {
	fn drop(&mut self) {
		self.router.unsubscribe(&self.live_id);
		let Ok(handle) = tokio::runtime::Handle::try_current() else {
			return;
		};
		let ds = Arc::clone(&self.ds);
		let sess = self.sess.clone();
		let live_id = self.live_id;
		handle.spawn(async move {
			if let Err(err) = kill_live_query(&ds, &sess, live_id).await {
				trace!(?err, ?live_id, "failed to cleanup GraphQL live query");
			}
		});
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;
	use crate::catalog::providers::{DatabaseProvider, NamespaceProvider, TableProvider};
	use crate::kvs::TransactionType;

	async fn table_live_count(ds: &Datastore, table: &TableName) -> usize {
		let txn = ds.transaction(TransactionType::Read).await.unwrap();
		let ns = txn.expect_ns_by_name("test").await.unwrap().namespace_id;
		let db = txn.expect_db_by_name("test", "test").await.unwrap().database_id;
		let lives = txn.all_tb_lives(ns, db, table, None).await.unwrap();
		txn.cancel().await.unwrap();
		lives.len()
	}

	#[tokio::test]
	async fn dropping_setup_after_send_before_recv_still_kills_live_query() {
		let ds = Arc::new(Datastore::new("memory").await.unwrap());
		let sess = Session::owner().with_ns("test").with_db("test").with_rt(true);
		for res in ds
			.execute(
				"DEFINE NAMESPACE test; DEFINE DATABASE test; DEFINE TABLE person SCHEMALESS;",
				&sess,
				None,
			)
			.await
			.unwrap()
		{
			res.result.unwrap();
		}
		let router = Arc::new(NotificationRouter::new(16));
		let table = TableName::from("person");

		let mut setup = Box::pin(start_owned_live_query(
			&ds,
			sess,
			&router,
			&table,
			LiveFields::Select(Fields::all()),
			None,
			None,
		));

		// Poll once so the registration task is spawned and `setup` parks on
		// `rx.await` while keeping the `oneshot::Receiver` alive.
		assert!(futures::poll!(setup.as_mut()).is_pending());

		// Drive the runtime without polling `setup` again until the spawned
		// task has committed the LIVE query and buffered `Ok(LiveQueryCleanup)`
		// in the still-open channel.
		tokio::time::timeout(Duration::from_secs(5), async {
			while table_live_count(&ds, &table).await == 0 {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("the registration task must register the live query");
		tokio::task::yield_now().await;
		assert_eq!(table_live_count(&ds, &table).await, 1);

		// Cancel `setup` before `rx.await` is polled again. Dropping the
		// `oneshot::Receiver` drops the buffered `LiveQueryCleanup` guard,
		// which spawns `kill_live_query`.
		drop(setup);

		tokio::time::timeout(Duration::from_secs(5), async {
			while table_live_count(&ds, &table).await != 0 {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("dropping the unread guard must kill the registered live query");
	}
}
