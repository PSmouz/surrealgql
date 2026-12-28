//! GraphQL mutation generation.
//!
//! Generates CREATE, UPDATE, UPSERT, DELETE mutations (single and bulk) for each
//! table in the schema, along with the corresponding input types.
//!
//! - Single mutations: `create{Table}`, `update{Table}`, `upsert{Table}`, `delete{Table}`
//! - Bulk mutations: `create{TablePlural}`, `update{TablePlural}`, `upsert{TablePlural}`,
//!   `delete{TablePlural}` — pluralised via the shared naming helpers, overridden by `GRAPHQL
//!   <alias>` on the table.
//! - For relation tables, `create{Table}` relates the records at `in` and `out`.
//!
//! ## What an answer means
//!
//! A record the caller may not see does not exist for these mutations, as it does not for queries.
//! They neither change nor delete it, and an upsert does not replace it. What remains is that
//!
//! - an error means that nothing was written. What a mutation did before it failed is undone,
//! - a record is what was written,
//! - `null` from a delete means that there was no such record. From any other mutation it means
//!   that the record was written, and is not the caller's to see,
//! - a list holds what was written, as far as the caller sees it. It is empty when no record
//!   matches. Records the caller may not change are not in it, and when that is all of them, it is
//!   an error.
//!
//! The database answers a write it denies with nothing, and it does the same for a write whose
//! record the caller may not see. So [`writes`](super::writes) asks the transaction whether
//! something was written.

use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{Field, InputObject, InputValue, TypeRef};
use async_graphql::{Name, Value as GraphqlValue};
use futures::FutureExt;

use super::answers::{self, Answer, Found};
use super::closed::{Closed, Write};
use super::columns::table_label;
use super::error::{GraphqlError, internal_error, resolver_error, schema_error};
use super::inputs::{Form, input_fields, list_items, object_value};
use super::registry::{Registry, Table, Tables};
use super::tables::{
	CachedRecord, ExposedTable, Roots, binary, call, execute_as_caller, integer, only_the_id,
	parse_filter_arg, select_all,
};
use super::utils::GraphqlValueUtils;
use super::writes::{Failure, Writer, in_transaction};
use super::{ids, naming};
use crate::catalog::{Permission, TableDefinition, TableType};
use crate::expr::statements::{
	CreateStatement, DeleteStatement, IfelseStatement, InsertStatement, RelateStatement,
	SelectStatement, UpdateStatement,
};
use crate::expr::{BinaryOperator, Cond, Data, Expr, Limit, Literal, Output, Part};
use crate::val::{Object as SurObject, RecordId, Value};

/// Why a record was not created.
const NOT_CREATED: &str = "The record was not created: you may not create it";
/// Why nothing is left of a record that was to be created in a table with `DROP`.
const NOT_KEPT: &str =
	"Nothing was written: you may not create this record, or its table keeps none";
/// Why an upsert has written nothing. Whether the record is there is nobody's business who may not
/// see it, so the text is the same for all that can be in the way.
const NOT_UPSERTED: &str = "The record was not created or changed: you may not do that, or there \
                            is one with this id that you may not see";
/// Why a record was not changed.
const NOT_CHANGED: &str = "There is no such record, or you may not change it";
/// Why none of the records that match was changed. The caller sees them.
const NONE_CHANGED: &str = "No record was changed: you may not change those that match";
/// Why a record was not deleted. The caller sees it, so this gives nothing away.
const NOT_DELETED: &str = "You may not delete this record";
/// Why none of the records that match was deleted. The caller sees them.
const NONE_DELETED: &str = "No record was deleted: you may not delete those that match";

/// A table whose records the API writes.
struct Target {
	table: Arc<Table>,
	/// Whether it is a relation, whose records connect two others.
	relation: bool,
	/// Whether it stores no records (`DROP`).
	drops: bool,
	/// Whether everybody may create records.
	open: bool,
}

/// Generate the mutation root fields of `tables` and their input types.
pub(crate) fn process_mutations(
	tables: &[ExposedTable<'_>],
	registry: &mut Registry,
	roots: &mut Roots,
) {
	for exposed in tables {
		let tb = exposed.definition;
		// Pre-computed table views (`DEFINE TABLE x AS SELECT ... FROM y`) are
		// materialised by the SurrealQL engine from upstream tables — direct
		// writes are rejected at execution time. Skip mutation generation so
		// the GraphQL surface doesn't advertise nonsense create/update/delete
		// fields for views.
		if tb.view.is_some() {
			continue;
		}
		let target = Arc::new(Target {
			table: Arc::clone(&exposed.table),
			relation: matches!(tb.table_type, TableType::Relation(_)),
			drops: tb.drop,
			open: matches!(tb.permissions.create, Permission::Full),
		});
		let one = &target.table.type_name;
		let many = naming::mutation_cap_plural_name(tb);
		let mut add = |name: String, field: &dyn Fn(&str) -> Field, registry: &mut Registry| {
			let what = format!("the mutation `{name}`");
			let claimed = registry.attempt_or_leave_out(&what, |registry| {
				registry.claim_field("Mutation", &name, table_label(&tb.name))
			});
			roots.mutation.extend(claimed.map(|()| field(&name)));
		};

		// A record of a relation is nothing without its ends.
		let missing_end = ["in", "out"].into_iter().find(|end| {
			target.relation && !target.table.columns.iter().any(|column| column.key == *end)
		});
		if let Some(end) = missing_end {
			registry.leave_out(
				&format!("creating records of {}", table_label(&tb.name)),
				&schema_error(format!("the API has no field for the column `{end}`")),
			);
		} else {
			let input = register_input(tb, &target.table, Form::Create, registry);
			if let Some(input) = input {
				add(
					format!("create{one}"),
					&|name| create_field(name, &target, tb, &input),
					registry,
				);
				add(
					format!("create{many}"),
					&|name| create_many_field(name, &target, tb, &input),
					registry,
				);
			}
			let input = register_input(tb, &target.table, Form::Upsert, registry);
			if let Some(input) = input {
				add(
					format!("upsert{one}"),
					&|name| upsert_field(name, &target, tb, &input),
					registry,
				);
				// The ends of a relation belong to one record, so they cannot be given for all that
				// match a filter.
				if !target.relation {
					add(
						format!("upsert{many}"),
						&|name| upsert_many_field(name, &target, tb, &input),
						registry,
					);
				}
			}
		}
		if let Some(input) = register_input(tb, &target.table, Form::Update, registry) {
			add(format!("update{one}"), &|name| update_field(name, &target, tb, &input), registry);
			add(
				format!("update{many}"),
				&|name| update_many_field(name, &target, tb, &input),
				registry,
			);
		}
		add(format!("delete{one}"), &|name| delete_field(name, &target, tb), registry);
		add(format!("delete{many}"), &|name| delete_many_field(name, &target, tb), registry);
	}
}

/// Register the input type of the form `form` for the records of a table and return its name.
/// `None` when there is nothing to say with it.
fn register_input(
	tb: &TableDefinition,
	table: &Table,
	form: Form,
	registry: &mut Registry,
) -> Option<String> {
	let name = form.input_name(&table.type_name);
	let mut input = InputObject::new(&name).description(format!(
		"Input for {} a `{}` record",
		match form {
			Form::Create => "creating",
			Form::Upsert => "upserting",
			Form::Update | Form::Argument => "updating",
		},
		tb.name
	));
	let named = form != Form::Update;
	if named {
		// The first claim on a new input, so nobody else can have it.
		let _ = registry.claim_field(&name, "id", "the API itself");
		input = input.field(InputValue::new("id", TypeRef::named(TypeRef::ID)));
	}
	let fields = input_fields(&table.columns, &name, form, registry);
	// An input object type must define a field (GraphQL spec 3.10).
	if fields.is_empty() && !named {
		return None;
	}
	registry.push(fields.into_iter().fold(input, InputObject::field));
	Some(name)
}

fn describe(tb: &TableDefinition, text: String) -> String {
	naming::description_with_deprecation(Some(&text), tb.graphql_deprecated.as_deref())
		.unwrap_or(text)
}

// ---------------------------------------------------------------------------
// Single-record mutation field builders
// ---------------------------------------------------------------------------

fn create_field(name: &str, target: &Arc<Target>, tb: &TableDefinition, input: &str) -> Field {
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named(&target.table.type_name), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			let args = answers::arguments(&ctx);
			let data = data_object(argument(&args, "data")?)?;
			let create = &target.create_from(data, Tables::of(&ctx)?, closed)?;
			let denied = target.denial(NOT_CREATED);
			let created = in_transaction(&ctx, closed, |writer| async move {
				writer.write(writer.run(create.clone()), denied).await
			});
			record(created.await?)
		}
		.boxed()
	})
	.description(describe(tb, format!("Create a new `{}` record", tb.name)))
	.argument(InputValue::new("data", TypeRef::named_nn(input)))
}

fn update_field(name: &str, target: &Arc<Target>, tb: &TableDefinition, input: &str) -> Field {
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named(&target.table.type_name), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let tables = Tables::of(&ctx)?;
			let args = answers::arguments(&ctx);
			let rid = &target.record_id(argument(&args, "id")?, tables)?;
			let changes = &target.content(argument(&args, "data")?, Form::Update, tables)?;
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			closed.check(changes, Write::Change)?;
			let updated = in_transaction(&ctx, closed, |writer| async move {
				if !writer.run(exists(rid)).await?.is_truthy() {
					return Err(resolver_error(NOT_CHANGED).into());
				}
				let changes = closed.complete(&writer, rid, changes, Write::Change).await?;
				let update = update(literal(rid.clone()), true, merge(changes));
				writer.write(writer.run(update), Some(NOT_CHANGED)).await
			});
			record(updated.await?)
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Update an existing `{}` record. What `data` does not name stays as it is, and `null` \
			 takes a value away",
			tb.name
		),
	))
	.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)))
	.argument(InputValue::new("data", TypeRef::named_nn(input)))
}

fn upsert_field(name: &str, target: &Arc<Target>, tb: &TableDefinition, input: &str) -> Field {
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named(&target.table.type_name), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let tables = Tables::of(&ctx)?;
			let args = answers::arguments(&ctx);
			let target = &target;
			let rid = &target.record_id(argument(&args, "id")?, tables)?;
			let data = argument(&args, "data")?;
			if target.named_in(data_object(data)?, tables)?.is_some_and(|other| other != *rid) {
				return Err(resolver_error("`id` and `data.id` name different records"));
			}
			let whole = &target.content(data, Form::Upsert, tables)?;
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			let upserted = in_transaction(&ctx, closed, |writer| async move {
				if writer.run(exists(rid)).await?.is_truthy() {
					closed.check(whole, Write::Replace)?;
					let whole = closed.complete(&writer, rid, whole, Write::Replace).await?;
					let replace = writer.run(target.replace(rid, whole)?);
					return writer.write(replace, Some(NOT_UPSERTED)).await;
				}
				closed.check(whole, Write::Create)?;
				let create = writer.run(target.create(Some(rid.clone()), whole.clone()));
				let created = writer.write(create, target.denial(NOT_UPSERTED)).await;
				// There is one after all, and the caller may not see it.
				created.map_err(|failure| {
					if failure.already_exists(rid) {
						resolver_error(NOT_UPSERTED).into()
					} else {
						failure
					}
				})
			});
			record(upserted.await?)
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Upsert a `{}` record (create or update). The record holds what `data` says, and \
			 nothing else it held before",
			tb.name
		),
	))
	.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)))
	.argument(InputValue::new("data", TypeRef::named_nn(input)))
}

fn delete_field(name: &str, target: &Arc<Target>, tb: &TableDefinition) -> Field {
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named(TypeRef::ID), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let args = answers::arguments(&ctx);
			let rid = target.record_id(argument(&args, "id")?, Tables::of(&ctx)?)?;
			let delete = delete(literal(rid.clone()), true);
			let deleted = binary(delete, BinaryOperator::NullCoalescing, throw(NOT_DELETED));
			let expr = if_else(exists(&rid), deleted, none());
			let deleted = execute_as_caller(&ctx, expr).await?;
			Ok((!matches!(deleted, Value::None)).then(|| Answer::Plain(ids::to_graphql(&rid))))
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Delete a `{}` record by ID. Returns the id of the record, or `null` when there is none",
			tb.name
		),
	))
	.argument(InputValue::new("id", TypeRef::named_nn(TypeRef::ID)))
}

// ---------------------------------------------------------------------------
// Bulk mutation field builders
// ---------------------------------------------------------------------------

fn create_many_field(name: &str, target: &Arc<Target>, tb: &TableDefinition, input: &str) -> Field {
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named_nn_list_nn(&target.table.type_name), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let tables = Tables::of(&ctx)?;
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			let args = answers::arguments(&ctx);
			let creates = &list_items(argument(&args, "data")?)
				.iter()
				.map(|data| target.create_from(data_object(data)?, tables, closed))
				.collect::<Result<Vec<_>, _>>()?;
			let denied = target.denial(NOT_CREATED);
			let created = in_transaction(&ctx, closed, |writer| async move {
				let mut created = Vec::with_capacity(creates.len());
				for create in creates {
					created.push(writer.write(writer.run(create.clone()), denied).await?);
				}
				Ok(created)
			});
			records(created.await?.into())
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!("Create multiple `{}` records. When one of them fails, none is created", tb.name),
	))
	.argument(InputValue::new("data", TypeRef::named_nn_list_nn(input)))
}

fn update_many_field(name: &str, target: &Arc<Target>, tb: &TableDefinition, input: &str) -> Field {
	let filter = where_argument(&target.table);
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named_nn_list_nn(&target.table.type_name), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let tables = Tables::of(&ctx)?;
			let args = answers::arguments(&ctx);
			let changes = &target.content(argument(&args, "data")?, Form::Update, tables)?;
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			closed.check(changes, Write::Change)?;
			let matching = &target.matching(target.condition(&args, tables)?);
			let updated = in_transaction(&ctx, closed, |writer| async move {
				if !writer.run(is_any(matching.clone())).await?.is_truthy() {
					return Ok(Vec::new().into());
				}
				let update = write_all(&writer, closed, matching, changes, Write::Change);
				writer.write(update, Some(NONE_CHANGED)).await
			});
			records(updated.await?)
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Update multiple `{}` records matching a filter, or all of them without one. Returns \
			 the records that were changed. It is an error when you may change none of them",
			tb.name
		),
	))
	.argument(filter)
	.argument(InputValue::new("data", TypeRef::named_nn(input)))
}

fn upsert_many_field(name: &str, target: &Arc<Target>, tb: &TableDefinition, input: &str) -> Field {
	let filter = where_argument(&target.table);
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named_nn_list_nn(&target.table.type_name), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let tables = Tables::of(&ctx)?;
			let args = answers::arguments(&ctx);
			let data = argument(&args, "data")?;
			if target.named_in(data_object(data)?, tables)?.is_some() {
				return Err(resolver_error(
					"`data.id` names one record, and this mutation is about all that match `where`",
				));
			}
			let whole = &target.content(data, Form::Upsert, tables)?;
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			// The `UPSERT` of the database would also take a record the caller does not see: one
			// that matches, or one that has the same value in a `UNIQUE` index.
			let matching = &target.condition(&args, tables)?.map(|it| target.matching(Some(it)));
			let create = &target.create(None, whole.clone());
			let denied = target.denial(NOT_CREATED);
			let upserted = in_transaction(&ctx, closed, |writer| async move {
				if let Some(matching) = matching
					&& writer.run(is_any(matching.clone())).await?.is_truthy()
				{
					closed.check(whole, Write::Replace)?;
					let replace = write_all(&writer, closed, matching, whole, Write::Replace);
					return writer.write(replace, Some(NONE_CHANGED)).await;
				}
				closed.check(whole, Write::Create)?;
				let created = writer.write(writer.run(create.clone()), denied).await?;
				Ok(vec![created].into())
			});
			records(upserted.await?)
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Upsert multiple `{}` records matching a filter: replace what they hold, or create one \
			 when none matches. Without a filter it creates one. It is an error when you may change \
			 none of those that match",
			tb.name
		),
	))
	.argument(filter)
	.argument(InputValue::new("data", TypeRef::named_nn(input)))
}

fn delete_many_field(name: &str, target: &Arc<Target>, tb: &TableDefinition) -> Field {
	let filter = where_argument(&target.table);
	let target = Arc::clone(target);
	answers::field(name, TypeRef::named_nn_list_nn(TypeRef::ID), move |ctx| {
		let target = Arc::clone(&target);
		async move {
			let args = answers::arguments(&ctx);
			let closed = &Closed::to_caller(&ctx, &target.table)?;
			let matching = &target.matching(target.condition(&args, Tables::of(&ctx)?)?);
			let deleted = in_transaction(&ctx, closed, |writer| async move {
				if !writer.run(is_any(matching.clone())).await?.is_truthy() {
					return Ok(Vec::new().into());
				}
				let delete = delete(select(matching.clone()), false);
				writer.write(writer.run(delete), Some(NONE_DELETED)).await
			});
			let deleted = rows(deleted.await?)?;
			let ids = deleted.into_iter().filter_map(|row| CachedRecord::new(row, None));
			let ids = ids.map(|record| Answer::Plain(ids::to_graphql(&record.rid)));
			Ok(Some(Answer::List(ids.collect())))
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Delete multiple `{}` records matching a filter, or all of them without one. Returns \
			 the ids of the records that were deleted. It is an error when you may delete none of \
			 them",
			tb.name
		),
	))
	.argument(filter)
}

fn where_argument(table: &Table) -> InputValue {
	InputValue::new("where", TypeRef::named(naming::filter_input_name(&table.type_name)))
}

// ---------------------------------------------------------------------------
// Statements
// ---------------------------------------------------------------------------

impl Target {
	/// The record of the table the argument `id` names.
	fn record_id(&self, id: &GraphqlValue, tables: &Tables) -> Result<RecordId, GraphqlError> {
		ids::parse(id, std::slice::from_ref(&self.table.name), tables)
	}

	/// The record `data` names with its `id`, if it does.
	fn named_in(
		&self,
		data: &IndexMap<Name, GraphqlValue>,
		tables: &Tables,
	) -> Result<Option<RecordId>, GraphqlError> {
		match data.get("id") {
			None | Some(GraphqlValue::Null) => Ok(None),
			Some(id) => self.record_id(id, tables).map(Some),
		}
	}

	/// The columns `data` gives, without the `id`.
	fn content(
		&self,
		data: &GraphqlValue,
		form: Form,
		tables: &Tables,
	) -> Result<SurObject, GraphqlError> {
		let mut data = data_object(data)?.clone();
		data.shift_remove("id");
		object_value(&data, &self.table.columns, form, tables)
	}

	/// The statement that creates the record `data` describes.
	///
	/// The record is named by the `id` in `data` when there is one, and by the table
	/// otherwise. A component of a record id that the `id` field names is a derived
	/// field and not an input, so `data` holds none: such a table takes its key
	/// from the id given or from the `DEFAULT` of its `id` field, and a create that
	/// gives neither fails with the component it lacks.
	fn create_from(
		&self,
		data: &IndexMap<Name, GraphqlValue>,
		tables: &Tables,
		closed: &Closed<'_>,
	) -> Result<Expr, GraphqlError> {
		let rid = self.named_in(data, tables)?;
		let object = self.content(&GraphqlValue::Object(data.clone()), Form::Create, tables)?;
		closed.check(&object, Write::Create)?;
		Ok(self.create(rid, object))
	}

	/// The statement that creates a record which holds `object`. It fails when there is a record
	/// `rid` already.
	fn create(&self, rid: Option<RecordId>, mut object: SurObject) -> Expr {
		if !self.relation {
			return Expr::Create(Box::new(CreateStatement {
				only: true,
				what: vec![rid.map_or_else(|| Expr::Table(self.table.name.clone()), literal)],
				data: (!object.0.is_empty()).then(|| content(object)),
				output: None,
				timeout: none(),
			}));
		}
		// `RELATE` would overwrite the record when there is one with that id.
		if let Some(rid) = rid {
			object.insert("id", Value::RecordId(rid));
		}
		let insert = Expr::Insert(Box::new(InsertStatement {
			into: Some(Expr::Table(self.table.name.clone())),
			data: Data::SingleExpression(Value::Object(object).into_literal()),
			ignore: false,
			update: None,
			output: None,
			timeout: none(),
			relation: true,
		}));
		let first = Part::Value(Expr::Literal(Literal::Integer(0)));
		Expr::Idiom(crate::expr::Idiom(vec![Part::Start(insert), first]))
	}

	/// The statement after which the record `rid`, which is there, holds `object` and nothing else.
	fn replace(&self, rid: &RecordId, mut object: SurObject) -> Result<Expr, GraphqlError> {
		if !self.relation {
			return Ok(update(literal(rid.clone()), true, Some(content(object))));
		}
		// An update would leave the ends as they are and not say so. This says so.
		let mut end = |key: &str| {
			object
				.remove(key)
				.map(Value::into_literal)
				.ok_or_else(|| resolver_error(format!("The relation needs a record for `{key}`")))
		};
		Ok(Expr::Relate(Box::new(RelateStatement {
			only: true,
			or_update: false,
			from: end("in")?,
			to: end("out")?,
			through: literal(rid.clone()),
			data: Some(content(object)),
			output: None,
			timeout: none(),
		})))
	}

	/// What it means when a create answers with nothing and leaves nothing behind: it was `denied`.
	/// A table with `DROP` leaves nothing of any record, but for what its views and events write.
	/// It denies none when everybody may create them. Otherwise nobody can tell.
	fn denial(&self, denied: &'static str) -> Option<&'static str> {
		match (self.drops, self.open) {
			(false, _) => Some(denied),
			(true, false) => Some(NOT_KEPT),
			(true, true) => None,
		}
	}

	/// The condition of the `where` argument.
	///
	/// No filter means every record of the table. A filter that is there but tests nothing is most
	/// likely a mistake, and a costly one.
	fn condition(
		&self,
		args: &IndexMap<Name, GraphqlValue>,
		tables: &Tables,
	) -> Result<Option<Cond>, GraphqlError> {
		let cond = parse_filter_arg(args, &self.table, tables)?;
		let given = args.get("where").and_then(GraphqlValueUtils::as_object);
		if cond.is_none() && given.is_some_and(|filter| !filter.is_empty()) {
			return Err(resolver_error(
				"`where` tests nothing. Leave it out if you mean every record",
			));
		}
		Ok(cond.map(Cond))
	}

	/// The ids of the records that match `cond`, of those the caller may see.
	fn matching(&self, cond: Option<Cond>) -> SelectStatement {
		let mut stmt = select_all(vec![Expr::Table(self.table.name.clone())], None);
		stmt.fields = only_the_id();
		stmt.cond = cond;
		stmt
	}
}

/// Write what a client has `said` to all records that are `matching`, and answer with them. They
/// are written one by one where what they hold afterwards depends on what they hold now.
async fn write_all(
	writer: &Writer<'_>,
	closed: &Closed<'_>,
	matching: &SelectStatement,
	said: &SurObject,
	write: Write,
) -> Result<Value, Failure> {
	let data = |said: SurObject| {
		if write == Write::Change {
			merge(said)
		} else {
			Some(content(said))
		}
	};
	let matching = select(matching.clone());
	if !closed.depends_on_record(said, write) {
		return writer.run(update(matching, false, data(said.clone()))).await;
	}
	let Value::Array(ids) = writer.run(matching).await? else {
		return Err(internal_error("a query returned no list of ids").into());
	};
	let mut written = Vec::with_capacity(ids.len());
	for id in ids.0 {
		let Value::RecordId(rid) = id else {
			return Err(internal_error("the id of a record is none").into());
		};
		let said = closed.complete(writer, &rid, said, write).await?;
		written.push(writer.run(update(literal(rid), true, data(said))).await?);
	}
	Ok(written.into())
}

fn select(stmt: SelectStatement) -> Expr {
	Expr::Select(Box::new(stmt))
}

/// `CONTENT object`.
fn content(object: SurObject) -> Data {
	Data::ContentExpression(Value::Object(object).into_literal())
}

/// `MERGE changes`. `None` when there are none.
fn merge(changes: SurObject) -> Option<Data> {
	let changes = (!changes.0.is_empty()).then_some(changes)?;
	Some(Data::MergeExpression(Value::Object(changes).into_literal()))
}

/// `UPDATE what data`.
fn update(what: Expr, only: bool, data: Option<Data>) -> Expr {
	Expr::Update(Box::new(UpdateStatement {
		only,
		what: vec![what],
		data,
		cond: None,
		output: None,
		timeout: none(),
		with: None,
		explain: None,
	}))
}

/// `DELETE what RETURN BEFORE`.
fn delete(what: Expr, only: bool) -> Expr {
	Expr::Delete(Box::new(DeleteStatement {
		only,
		what: vec![what],
		cond: None,
		output: Some(Output::Before),
		timeout: none(),
		with: None,
		explain: None,
	}))
}

/// Whether there is a record `rid` for the caller.
fn exists(rid: &RecordId) -> Expr {
	call("record::exists", vec![literal(rid.clone())])
}

/// Whether `matching` finds anything.
fn is_any(mut matching: SelectStatement) -> Expr {
	matching.limit = Some(Limit(integer(1)));
	let nothing = Expr::Literal(Literal::Array(Vec::new()));
	binary(select(matching), BinaryOperator::NotEqual, nothing)
}

fn literal(rid: RecordId) -> Expr {
	Value::RecordId(rid).into_literal()
}

fn none() -> Expr {
	Expr::Literal(Literal::None)
}

/// `THROW message`.
fn throw(message: &str) -> Expr {
	Expr::Throw(Box::new(Expr::Literal(Literal::String(message.into()))))
}

fn if_else(cond: Expr, then: Expr, otherwise: Expr) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(cond, then)],
		close: Some(otherwise),
	}))
}

// ---------------------------------------------------------------------------
// Arguments and answers
// ---------------------------------------------------------------------------

/// The required argument `name`.
fn argument<'a>(
	args: &'a IndexMap<Name, GraphqlValue>,
	name: &str,
) -> Result<&'a GraphqlValue, GraphqlError> {
	args.get(name).ok_or_else(|| resolver_error(format!("Missing required '{name}' argument")))
}

fn data_object(data: &GraphqlValue) -> Result<&IndexMap<Name, GraphqlValue>, GraphqlError> {
	data.as_object().ok_or_else(|| resolver_error("'data' must be an object"))
}

/// The record a mutation answers with. The full result is cached in a [`CachedRecord`] so that
/// field resolvers can extract values directly without additional database queries.
fn record(written: Value) -> Found {
	if matches!(written, Value::None | Value::Null) {
		return Ok(None);
	}
	let Value::Object(row) = written else {
		return Err(internal_error("a mutation returned no record"));
	};
	Ok(CachedRecord::new(row, None).map(Answer::thing))
}

/// The records a bulk mutation answers with.
fn records(written: Value) -> Found {
	let records = rows(written)?.into_iter().filter_map(|row| CachedRecord::new(row, None));
	Ok(Some(Answer::List(records.map(Answer::thing).collect())))
}

/// The rows of a statement about several records. What the caller may not see is not among them.
fn rows(written: Value) -> Result<Vec<SurObject>, GraphqlError> {
	let Value::Array(rows) = written else {
		return Err(internal_error("a bulk mutation returned no list"));
	};
	rows.0
		.into_iter()
		.filter(|row| !matches!(row, Value::None))
		.map(|row| {
			if let Value::Object(row) = row {
				Ok(row)
			} else {
				Err(internal_error("a bulk mutation returned something that is no record"))
			}
		})
		.collect()
}
