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
//! They neither change nor delete it. What remains is that
//!
//! - an error means that nothing was written. Each mutation is one statement, so what it did before
//!   it failed is undone,
//! - a record is what was written,
//! - `null` from a delete means that there was no such record. From any other mutation it means
//!   that the record was written, and is not the caller's to see any more.
//!
//! The database answers a write it denies with nothing, and it does the same for a write whose
//! record the caller may not see. The statements here tell the two apart where that gives nothing
//! away: a record that was there for the caller and still is has not been changed. A new record
//! nobody sees has been created for certain only if the table lets everybody create records.
//! Otherwise the mutation undoes it and fails.

use std::sync::Arc;

use async_graphql::dynamic::indexmap::IndexMap;
use async_graphql::dynamic::{Field, InputObject, InputValue, TypeRef};
use async_graphql::{Name, Value as GraphqlValue};
use futures::FutureExt;

use super::answers::{self, Answer, Found};
use super::columns::table_label;
use super::error::{GraphqlError, internal_error, resolver_error, schema_error};
use super::inputs::{Form, input_fields, list_items, object_value};
use super::registry::{Registry, Table, Tables};
use super::tables::{
	CachedRecord, ExposedTable, Roots, binary, call, execute_as_caller, only_the_id,
	parse_filter_arg, select_all,
};
use super::utils::GraphqlValueUtils;
use super::{ids, naming};
use crate::catalog::{Permission, TableDefinition, TableType};
use crate::expr::statements::{
	CreateStatement, DeleteStatement, IfelseStatement, InsertStatement, RelateStatement,
	UpdateStatement, UpsertStatement,
};
use crate::expr::{BinaryOperator, Cond, Data, Expr, Literal, Output, Part};
use crate::val::{Object as SurObject, RecordId, Value};

/// Why a record was not created. Whether it is there already is nobody's business who may not see
/// it, so the text does not say.
const NOT_CREATED: &str =
	"The record was not created: you may not create it, or may not see what you create";
/// Why a record was not changed.
const NOT_CHANGED: &str = "There is no such record, or you may not change it";
/// Why a record was not deleted. The caller sees it, so this gives nothing away.
const NOT_DELETED: &str = "You may not delete this record";

/// A table whose records the API writes.
struct Target {
	table: Arc<Table>,
	/// Whether it is a relation, whose records connect two others.
	relation: bool,
	/// Whether everybody may create records, and change them.
	open_to_create: bool,
	open_to_update: bool,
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
			open_to_create: matches!(tb.permissions.create, Permission::Full),
			open_to_update: matches!(tb.permissions.update, Permission::Full),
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
			let args = answers::arguments(&ctx);
			let data = data_object(argument(&args, "data")?)?;
			let expr = target.create(data, Tables::of(&ctx)?)?;
			record(execute_as_caller(&ctx, expr).await?)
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
			let rid = target.record_id(argument(&args, "id")?, tables)?;
			let changes = target.content(argument(&args, "data")?, Form::Update, tables)?;
			let update = Expr::Update(Box::new(UpdateStatement {
				only: true,
				what: vec![literal(rid.clone())],
				data: (!changes.0.is_empty())
					.then(|| Data::MergeExpression(Value::Object(changes).into_literal())),
				cond: None,
				output: None,
				timeout: none(),
				with: None,
				explain: None,
			}));
			let expr = if_else(exists(&rid), change(update, &rid), throw(NOT_CHANGED));
			record(execute_as_caller(&ctx, expr).await?)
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
			let rid = target.record_id(argument(&args, "id")?, tables)?;
			let data = argument(&args, "data")?;
			if target.named_in(data_object(data)?, tables)?.is_some_and(|other| other != rid) {
				return Err(resolver_error("`id` and `data.id` name different records"));
			}
			let upsert = target.write_whole(&rid, target.content(data, Form::Upsert, tables)?)?;
			let created = or_undo(
				upsert.clone(),
				target.open_to_create && target.open_to_update,
				NOT_CREATED,
			);
			let expr = if_else(exists(&rid), change(upsert, &rid), created);
			record(execute_as_caller(&ctx, expr).await?)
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
			let args = answers::arguments(&ctx);
			// One statement creates them all, or none of them.
			let creates = list_items(argument(&args, "data")?)
				.iter()
				.map(|data| target.create(data_object(data)?, tables))
				.collect::<Result<Vec<_>, _>>()?;
			let expr = Expr::Literal(Literal::Array(creates));
			records(execute_as_caller(&ctx, expr).await?)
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
			let changes = target.content(argument(&args, "data")?, Form::Update, tables)?;
			let expr = Expr::Update(Box::new(UpdateStatement {
				only: false,
				what: vec![target.matching(&args, tables)?],
				data: (!changes.0.is_empty())
					.then(|| Data::MergeExpression(Value::Object(changes).into_literal())),
				cond: None,
				output: None,
				timeout: none(),
				with: None,
				explain: None,
			}));
			records(execute_as_caller(&ctx, expr).await?)
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Update multiple `{}` records matching a filter, or all of them without one. Returns \
			 the records that were changed",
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
			let upsert = Expr::Upsert(Box::new(UpsertStatement {
				only: false,
				what: vec![Expr::Table(target.table.name.clone())],
				data: Some(content(target.content(data, Form::Upsert, tables)?)),
				cond: target.condition(&args, tables)?,
				output: None,
				timeout: none(),
				with: None,
				explain: None,
			}));
			// It always writes something, so an empty answer hides something or is a denial.
			let expr = if target.open_to_create && target.open_to_update {
				upsert
			} else {
				binary(upsert, BinaryOperator::Or, throw(NOT_CREATED))
			};
			records(execute_as_caller(&ctx, expr).await?)
		}
		.boxed()
	})
	.description(describe(
		tb,
		format!(
			"Upsert multiple `{}` records matching a filter: replace what they hold, or create one \
			 when none matches. Without a filter it creates one",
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
			let expr = delete(target.matching(&args, Tables::of(&ctx)?)?, false);
			let deleted = rows(execute_as_caller(&ctx, expr).await?)?;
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
			 the ids of the records that were deleted",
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
	fn create(
		&self,
		data: &IndexMap<Name, GraphqlValue>,
		tables: &Tables,
	) -> Result<Expr, GraphqlError> {
		let rid = self.named_in(data, tables)?;
		let mut object = self.content(&GraphqlValue::Object(data.clone()), Form::Create, tables)?;
		let create = if self.relation {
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
		} else {
			Expr::Create(Box::new(CreateStatement {
				only: true,
				what: vec![rid.map_or_else(|| Expr::Table(self.table.name.clone()), literal)],
				data: (!object.0.is_empty()).then(|| content(object)),
				output: None,
				timeout: none(),
			}))
		};
		Ok(or_undo(create, self.open_to_create, NOT_CREATED))
	}

	/// The statement after which the record `rid` holds `object` and nothing else, whether it was
	/// there before or not.
	fn write_whole(&self, rid: &RecordId, mut object: SurObject) -> Result<Expr, GraphqlError> {
		if !self.relation {
			return Ok(Expr::Upsert(Box::new(UpsertStatement {
				only: true,
				what: vec![literal(rid.clone())],
				data: Some(content(object)),
				cond: None,
				output: None,
				timeout: none(),
				with: None,
				explain: None,
			})));
		}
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

	/// The records the `where` argument matches, of those the caller may see.
	fn matching(
		&self,
		args: &IndexMap<Name, GraphqlValue>,
		tables: &Tables,
	) -> Result<Expr, GraphqlError> {
		let mut stmt = select_all(vec![Expr::Table(self.table.name.clone())], None);
		stmt.fields = only_the_id();
		stmt.cond = self.condition(args, tables)?;
		Ok(Expr::Select(Box::new(stmt)))
	}
}

/// `CONTENT object`.
fn content(object: SurObject) -> Data {
	Data::ContentExpression(Value::Object(object).into_literal())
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

/// `write`, which may create a record: when no record comes of it, it is undone with the error
/// `message`. `certain` says that there is a record then as well, which the caller may not see.
fn or_undo(write: Expr, certain: bool, message: &str) -> Expr {
	if certain {
		write
	} else {
		binary(write, BinaryOperator::NullCoalescing, throw(message))
	}
}

/// `write`, which changes the record `rid` the caller sees. When no record comes of it and the
/// caller still sees `rid`, it was denied.
fn change(write: Expr, rid: &RecordId) -> Expr {
	binary(write, BinaryOperator::NullCoalescing, if_else(exists(rid), throw(NOT_CHANGED), none()))
}

/// Whether there is a record `rid` for the caller.
fn exists(rid: &RecordId) -> Expr {
	call("record::exists", vec![literal(rid.clone())])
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
