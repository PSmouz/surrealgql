//! `MATERIALIZE INTO`: the list of the records that reference each record, kept on the
//! referenced record.
//!
//! A `REFERENCE` field with the clause names a top-level field of the referenced table, its
//! destination. The destination holds the ids of the records that reference the record through the
//! field, in ascending id order, and the write of a referencing record keeps it in step in the
//! transaction of that write: the referencing record joins the list of the record it references
//! when it is created, moves from one list to another when the reference changes, enters or
//! leaves a list as its `WHERE` condition becomes true or false, and leaves the list when it is
//! deleted (`vm::write_cascade`, `ReferenceInstr::Materialize`).
//!
//! The list is written as an `UPDATE` of the referenced record, run as a cascade unit with
//! enforcement suppressed. The write carries a marker ([`mark`]) that the field kernel reads to
//! allow the change of a `READONLY` destination ([`is_marked`]) and that the observers read to
//! leave the referenced table's events alone ([`is_marked`]): the change is the engine's
//! bookkeeping and no write of the statement's actor. Live queries on the referenced table are
//! notified of it as of any other write, and its change feed records it: the list is a value of
//! the record that clients read and replicas hold, and no EVENT is written against it.
//!
//! # Contract
//!
//! - The destination is a top-level field the referenced table declares as a `READONLY` array of
//!   records of the referencing table, with no length limit. One clause fills a destination.
//! - A list holds each id once, in ascending order of the ids as values, which is the order the
//!   reverse lookup of the references returns them in.
//! - A list is kept for the records that exist when the referencing record is written. A record
//!   created after the references to it is not listed until `DEFINE FIELD OVERWRITE` fills the
//!   lists again from the references.
//! - Defining the clause fills every list ([`backfill`]); removing it, or the `REFERENCE` it
//!   belongs to, stops the lists being kept and leaves them as plain values.
//! - An import restores the lists with the records they belong to, so the maintenance of a record
//!   written by an import is skipped.
//!
//! # Hot parents
//!
//! A change to a list rewrites the whole record that holds it, so the cost of a write of a
//! referencing record grows linearly with the length of the list it changes, and writes that
//! change one list conflict with each other. Lists of up to about a thousand ids cost little
//! beyond the write itself; a list that grows past a few thousand is better read through the
//! reverse lookup (`<~`) than kept.

use std::sync::LazyLock;

use crate::exec::ExecutionContext;
use crate::expr::data::Assignment;
use crate::expr::field::Selector;
use crate::expr::logical::{LogicalOp, lower, lower_select};
use crate::expr::statements::{IfelseStatement, SelectStatement, UpdateStatement};
use crate::expr::{
	AssignOperator, BinaryOperator, ControlFlow, Data, Expr, Fields, Function, FunctionCall, Idiom,
	Literal, Output, Param,
};
use crate::val::Value;

/// `$__materialize_parent`: the referenced record whose list a write changes.
pub(crate) const PARENT: &str = "__materialize_parent";
/// `$__materialize_remove`: the referencing records leaving the list, in ascending id order.
pub(crate) const REMOVE: &str = "__materialize_remove";
/// `$__materialize_add`: the referencing records joining the list, in ascending id order.
pub(crate) const ADD: &str = "__materialize_add";
/// `$__materialize_image`: the image of a referencing record its `WHERE` condition is judged on.
pub(crate) const IMAGE: &str = "__materialize_image";
/// `$__materialize_write`: the marker of a write that maintains a list.
pub(crate) const MARK: &str = "__materialize_write";

/// The value of the marker. It is drawn once per process, so a variable a request binds under
/// the marker's name does not carry it.
static TOKEN: LazyLock<Value> =
	LazyLock::new(|| Value::Uuid(crate::val::Uuid(uuid::Uuid::new_v4())));

/// The marker binding for the frame of a write that maintains a list. The rewrite of a renamed
/// enum's stored labels (`vm::schema_host::rewrite_enum_labels`) carries it too, being engine
/// bookkeeping of the same kind: it may change a `READONLY` field and fires no event.
pub(crate) fn mark() -> (&'static str, Value) {
	(MARK, TOKEN.clone())
}

/// Whether the frame `exec` is the frame of a write that maintains a list, or of another write
/// that carries its marker ([`mark`]).
pub(crate) fn is_marked(exec: &ExecutionContext) -> bool {
	exec.ctx().value(MARK).is_some_and(|value| value == &*TOKEN)
}

fn param(name: &str) -> Expr {
	Expr::Param(Param::from(name.to_owned()))
}

fn call(name: &str, arguments: Vec<Expr>) -> Expr {
	Expr::FunctionCall(Box::new(FunctionCall {
		receiver: Function::Normal(name.to_owned()),
		arguments,
	}))
}

/// `dest ?? []`: the list as it is held, or an empty one.
fn held(dest: &Idiom) -> Expr {
	Expr::Binary {
		left: Box::new(Expr::Idiom(dest.clone())),
		op: BinaryOperator::NullCoalescing,
		right: Box::new(Expr::Literal(Literal::Array(Vec::new()))),
	}
}

fn lowered(statement: Expr) -> Result<LogicalOp, ControlFlow> {
	lower(statement).map_err(|err| ControlFlow::Err(anyhow::Error::new(err)))
}

fn update_list(dest: &Idiom, value: Expr) -> Result<LogicalOp, ControlFlow> {
	lowered(Expr::Update(Box::new(UpdateStatement {
		what: vec![param(PARENT)],
		data: Some(Data::SetExpression(vec![Assignment {
			place: dest.clone(),
			operator: AssignOperator::Assign,
			value,
		}])),
		output: Some(Output::None),
		..Default::default()
	})))
}

/// Update `$__materialize_parent`'s `dest` list in a single write by removing
/// `$__materialize_remove` and adding `$__materialize_add` (both sorted, duplicate-free arrays of
/// referencing record ids), keeping the destination distinct and in ascending id order while
/// avoiding redundant set/sort passes when either delta or the stored list is empty.
pub(crate) fn write_statement(dest: &Idiom) -> Result<LogicalOp, ControlFlow> {
	let is_empty = |expr| call("array::is_empty", vec![expr]);
	let empty_remove_and_held = Expr::Binary {
		left: Box::new(is_empty(param(REMOVE))),
		op: BinaryOperator::And,
		right: Box::new(is_empty(held(dest))),
	};
	let only_add = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(is_empty(param(ADD)), held(dest))],
		close: Some(call("array::sort", vec![call("array::union", vec![held(dest), param(ADD)])])),
	}));
	let stripped = || call("array::complement", vec![held(dest), param(REMOVE)]);
	let remove_and_maybe_add = Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(is_empty(param(ADD)), stripped())],
		close: Some(call("array::sort", vec![call("array::union", vec![stripped(), param(ADD)])])),
	}));
	update_list(
		dest,
		Expr::IfElse(Box::new(IfelseStatement {
			exprs: vec![(empty_remove_and_held, param(ADD)), (is_empty(param(REMOVE)), only_add)],
			close: Some(remove_and_maybe_add),
		})),
	)
}

/// `SELECT VALUE (filter) FROM [$__materialize_image]`: the condition of the clause, judged on an
/// image of a referencing record.
pub(crate) fn filter_statement(filter: &Expr) -> Result<LogicalOp, ControlFlow> {
	let statement = SelectStatement {
		fields: Fields::Value(Box::new(Selector {
			expr: filter.clone(),
			alias: None,
		})),
		what: vec![Expr::Literal(Literal::Array(vec![param(IMAGE)]))],
		omit: vec![],
		only: false,
		with: None,
		cond: None,
		split: None,
		group: None,
		order: None,
		limit: None,
		start: None,
		fetch: None,
		version: Expr::Literal(Literal::None),
		timeout: Expr::Literal(Literal::None),
		explain: None,
		tempfiles: false,
		for_update: false,
	};
	lower_select(statement).map_err(|err| ControlFlow::Err(anyhow::Error::new(err)))
}

/// Fill the lists of the table `definition`'s `MATERIALIZE INTO` clause names from the records
/// that reference each record, as the clause keeps them from then on.
///
/// Every record of the referenced table is written: the list of the records that reference it and
/// meet the clause's condition, in ascending id order, or an empty one, so a list a previous
/// definition of the clause left is replaced rather than extended. The lists are those a record
/// holds by the reference keys the field's `REFERENCE` clause wrote, which the caller has brought
/// up to date. Nothing is written when the clause is unchanged from `old`, unless `rebuild`.
pub(crate) async fn backfill(
	exec: &ExecutionContext,
	old: Option<&crate::catalog::FieldDefinition>,
	definition: &crate::catalog::FieldDefinition,
	rebuild: bool,
) -> anyhow::Result<()> {
	use common::fmt::EscapeKwFreeIdent;
	use surrealdb_types::ToSql;

	let Some(materialize) =
		definition.reference.as_ref().and_then(|reference| reference.materialize.as_ref())
	else {
		return Ok(());
	};
	let previous = old
		.and_then(|old| old.reference.as_ref())
		.and_then(|reference| reference.materialize.as_ref());
	if !rebuild && previous == Some(materialize) {
		return Ok(());
	}
	let source = format!(
		"<~({} FIELD {})",
		EscapeKwFreeIdent(definition.table.as_str()).to_sql(),
		definition.name.to_sql()
	);
	let dest_table = EscapeKwFreeIdent(materialize.table.as_str()).to_sql();
	let dest_field = materialize.field.to_sql();
	match &materialize.filter {
		Some(filter) => {
			let select_text = format!(
				"SELECT VALUE id FROM (array::distinct(array::flatten(SELECT VALUE {source} FROM {dest_table}))) WHERE ({})",
				crate::expr::CoverStmts(filter).to_sql()
			);
			let select_stmt = crate::syn::expr(&select_text)?;
			let select_frame = exec
				.with_perms_suppressed(true)
				.refusing_writes(crate::dbs::NoWriteFrame::ComputedField);
			let matching = crate::exec::entry::statement(&select_frame, &select_stmt)
				.await
				.map_err(|err| match err.downcast::<crate::exec::Error>() {
					Ok(err) => {
						if let crate::exec::Error::SchemaClauseEffect {
							construct,
							..
						} = err
						{
							crate::exec::Error::SchemaClauseEffect {
								clause: "MATERIALIZE INTO".to_owned(),
								construct,
							}
							.into()
						} else {
							err.into()
						}
					}
					Err(err) => err,
				})?;
			let update_text = format!(
				"UPDATE {dest_table} SET {dest_field} = array::sort(array::intersect({source}, $__materialize_matching)) RETURN NONE"
			);
			let update_stmt = crate::syn::expr(&update_text)?;
			let update_frame = exec
				.with_perms_suppressed(true)
				.with_params([mark(), ("__materialize_matching", matching)]);
			crate::exec::entry::statement(&update_frame, &update_stmt).await?;
		}
		None => {
			let text =
				format!("UPDATE {dest_table} SET {dest_field} = array::sort({source}) RETURN NONE");
			let statement = crate::syn::expr(&text)?;
			let frame = exec.with_perms_suppressed(true).with_params([mark()]);
			crate::exec::entry::statement(&frame, &statement).await?;
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use surrealdb_types::ToSql;

	use crate::dbs::Session;
	use crate::kvs::Datastore;

	#[tokio::test]
	async fn materialize_into_where_filter_refuses_effects_at_runtime() {
		let ds = Datastore::new("memory").await.unwrap();
		let ses = Session::owner().with_ns("test").with_db("test");

		ds.execute(
			"DEFINE FUNCTION fn::check($v: bool) -> bool { RETURN $v; };
			 DEFINE TABLE author SCHEMALESS;
			 DEFINE FIELD posts ON author TYPE array<record<post>> READONLY DEFAULT [];
			 DEFINE TABLE post SCHEMALESS;
			 DEFINE TABLE audit SCHEMALESS;
			 DEFINE FIELD author ON post TYPE option<record<author>> REFERENCE MATERIALIZE INTO author.posts WHERE fn::check(published = true);
			 DEFINE FUNCTION OVERWRITE fn::check($v: bool) -> bool { CREATE audit:1 SET seen = $v; RETURN $v; };",
			&ses,
			None,
		)
		.await
		.unwrap();

		let res = ds
			.execute(
				"CREATE author:a; CREATE post:1 SET author = author:a, published = true;",
				&ses,
				None,
			)
			.await
			.unwrap();
		let err = res.into_iter().nth(1).unwrap().result.unwrap_err().to_string();
		assert!(
			err.contains("The MATERIALIZE INTO clause must not have effects"),
			"unexpected error: {err}"
		);

		let check = ds.execute("SELECT * FROM audit;", &ses, None).await.unwrap();
		let val = check.into_iter().next().unwrap().result.unwrap();
		assert_eq!(val.to_sql(), "[]");
	}

	#[tokio::test]
	async fn replace_preserves_readonly_materialized_destination() {
		let ds = Datastore::new("memory").await.unwrap();
		let ses = Session::owner().with_ns("test").with_db("test");

		let res = ds
			.execute(
				"DEFINE NAMESPACE test;
				 DEFINE DATABASE test;
				 DEFINE TABLE author SCHEMALESS;
				 DEFINE FIELD posts ON author TYPE array<record<post>> READONLY DEFAULT [];
				 DEFINE TABLE post SCHEMALESS;
				 DEFINE FIELD author ON post TYPE option<record<author>> REFERENCE MATERIALIZE INTO author.posts;
				 CREATE author:a SET name = 'Alice';
				 CREATE post:1 SET author = author:a;
				 UPDATE author:a REPLACE { name: 'Alicia' };
				 SELECT name, posts FROM author:a;",
				&ses,
				None,
			)
			.await
			.unwrap();
		for r in &res {
			assert!(r.result.is_ok(), "unexpected error: {:?}", r.result);
		}
		let last = res.into_iter().last().unwrap().result.unwrap();
		assert_eq!(last.to_sql(), "[{ name: 'Alicia', posts: [post:1] }]");
	}

	#[tokio::test(flavor = "current_thread")]
	async fn bulk_writes_coalesce_per_parent_record() {
		use crate::exec::vm::CASCADE_UNITS_RUN;

		let ds = Datastore::new("memory").await.unwrap();
		let ses = Session::owner().with_ns("test").with_db("test");

		for r in ds
			.execute(
				"DEFINE NAMESPACE test;
				 DEFINE DATABASE test;
				 DEFINE TABLE users SCHEMAFULL;
				 DEFINE FIELD name ON users TYPE string;
				 DEFINE FIELD posts_mat ON users TYPE array<record<posts>> DEFAULT [] READONLY;
				 DEFINE TABLE posts SCHEMAFULL;
				 DEFINE FIELD title ON posts TYPE string;
				 DEFINE FIELD author ON posts TYPE option<record<users>> REFERENCE MATERIALIZE INTO users.posts_mat;
				 CREATE |users:1..=3| SET name = 'User ' + <string>id;",
				&ses,
				None,
			)
			.await
			.unwrap()
		{
			assert!(r.result.is_ok(), "setup failed: {:?}", r.result);
		}

		CASCADE_UNITS_RUN.with(|runs| runs.set(0));
		let res = ds
			.execute(
				"CREATE |posts:1..=300| SET title = 'Post', author = type::record('users', (record::id(id) % 3) + 1) RETURN NONE;",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert!(res[0].result.is_ok(), "bulk CREATE failed: {:?}", res[0].result);
		let create_units = CASCADE_UNITS_RUN.with(|runs| runs.get());
		assert_eq!(
			create_units, 3,
			"expected 3 parent updates for 300 creates, got {create_units}"
		);

		let verify = ds
			.execute(
				"SELECT posts_mat == array::sort(<~(posts FIELD author)) AS eq, array::len(posts_mat) AS len FROM users ORDER BY id;",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert_eq!(
			verify[0].result.as_ref().unwrap().to_sql(),
			"[{ eq: true, len: 100 }, { eq: true, len: 100 }, { eq: true, len: 100 }]"
		);

		CASCADE_UNITS_RUN.with(|runs| runs.set(0));
		let res = ds
			.execute(
				"UPDATE posts SET author = users:2 WHERE author = users:1 RETURN NONE;",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert!(res[0].result.is_ok(), "bulk UPDATE failed: {:?}", res[0].result);
		let update_units = CASCADE_UNITS_RUN.with(|runs| runs.get());
		assert_eq!(update_units, 2, "expected 2 parent updates for 100 moves, got {update_units}");

		let verify = ds
			.execute(
				"SELECT posts_mat == array::sort(<~(posts FIELD author)) AS eq, array::len(posts_mat) AS len FROM users ORDER BY id;",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert_eq!(
			verify[0].result.as_ref().unwrap().to_sql(),
			"[{ eq: true, len: 0 }, { eq: true, len: 200 }, { eq: true, len: 100 }]"
		);

		CASCADE_UNITS_RUN.with(|runs| runs.set(0));
		let res = ds.execute("DELETE posts RETURN NONE;", &ses, None).await.unwrap();
		assert!(res[0].result.is_ok(), "bulk DELETE failed: {:?}", res[0].result);
		let delete_units = CASCADE_UNITS_RUN.with(|runs| runs.get());
		assert_eq!(
			delete_units, 2,
			"expected 2 parent updates on non-empty parents, got {delete_units}"
		);

		let verify = ds
			.execute("SELECT VALUE array::len(posts_mat) FROM users ORDER BY id;", &ses, None)
			.await
			.unwrap();
		assert_eq!(verify[0].result.as_ref().unwrap().to_sql(), "[0, 0, 0]");
	}

	#[tokio::test]
	async fn bulk_materialize_preserves_visibility_savepoints_and_cycles() {
		let ds = Datastore::new("memory").await.unwrap();
		let ses = Session::owner().with_ns("test").with_db("test");

		// 1. Mid-statement visibility via RETURN dereferencing parent and multi-table target.
		let res = ds
			.execute(
				"DEFINE NAMESPACE test;
				 DEFINE DATABASE test;
				 DEFINE TABLE author SCHEMAFULL;
				 DEFINE FIELD name ON author TYPE string DEFAULT 'x';
				 DEFINE FIELD slug ON author TYPE option<string>;
				 DEFINE INDEX idx_slug ON author FIELDS slug UNIQUE;
				 DEFINE FIELD post_count ON author COMPUTED array::len(posts);
				 DEFINE FIELD posts ON author TYPE array<record<post>> DEFAULT [] READONLY;
				 DEFINE FIELD capped ON author TYPE array<record<post>> DEFAULT [] READONLY;
				 DEFINE TABLE author_ev SCHEMALESS;
				 DEFINE EVENT ev_author ON author WHEN $event = 'UPDATE' THEN (CREATE author_ev SET target = $after.id, seen_posts = $after.posts);
				 DEFINE TABLE post SCHEMAFULL;
				 DEFINE FIELD code ON post TYPE option<string>;
				 DEFINE INDEX idx_code ON post FIELDS code UNIQUE;
				 DEFINE FIELD published ON post TYPE bool DEFAULT true;
				 DEFINE FIELD author ON post TYPE option<record<author>> REFERENCE MATERIALIZE INTO author.posts WHERE published = true;
				 DEFINE FIELD capped_author ON post TYPE option<record<author>> REFERENCE MATERIALIZE INTO author.capped WHERE array::len(capped_author.capped ?? []) < 2;
				 CREATE author:a SET name = 'A', slug = 'a';
				 CREATE author:b SET name = 'B', slug = 'b';
				 CREATE [post:1, post:2] SET author = author:a RETURN VALUE [id, author.posts];
				 CREATE |post:3..=6| SET capped_author = author:a RETURN NONE;
				 SELECT posts, capped, post_count FROM author:a;
				 SELECT count() FROM author_ev GROUP ALL;",
				&ses,
				None,
			)
			.await
			.unwrap();
		for r in &res {
			assert!(r.result.is_ok(), "unexpected error: {:?}", r.result);
		}
		assert_eq!(
			res[19].result.as_ref().unwrap().to_sql(),
			"[[post:1, [post:1]], [post:2, [post:1, post:2]]]"
		);
		assert_eq!(
			res[21].result.as_ref().unwrap().to_sql(),
			"[{ capped: [post:3, post:4], post_count: 2, posts: [post:1, post:2] }]"
		);
		assert_eq!(res[22].result.as_ref().unwrap().to_sql(), "[{ count: 0 }]");

		// 2. Multi-table subject list `[post:1, author:a]` flushes before reading `author:a`.
		let res = ds
			.execute(
				"DEFINE FIELD published ON author TYPE option<bool>;
				 UPDATE [post:1, author:a] SET published = false;
				 SELECT published, posts FROM author:a;
				 SELECT seen_posts FROM author_ev;",
				&ses,
				None,
			)
			.await
			.unwrap();
		for r in &res {
			assert!(r.result.is_ok(), "multi-table update failed: {:?}", r.result);
		}
		assert_eq!(
			res[2].result.as_ref().unwrap().to_sql(),
			"[{ posts: [post:2], published: false }]"
		);
		assert_eq!(res[3].result.as_ref().unwrap().to_sql(), "[{ seen_posts: [post:2] }]");

		// 3. Savepoint rollback on INSERT IGNORE / ODKU and failing UPSERT leaves zero ghost
		//    entries.
		let res = ds
			.execute(
				"INSERT INTO post [
					{ id: post:10, author: author:a, code: 'u1', published: true },
					{ id: post:10, author: author:b, code: 'u1', published: true }
				 ] ON DUPLICATE KEY UPDATE author = $input.author;
				 SELECT posts FROM [author:a, author:b];",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert!(res[0].result.is_ok(), "ODKU failed: {:?}", res[0].result);
		assert_eq!(
			res[1].result.as_ref().unwrap().to_sql(),
			"[{ posts: [post:2] }, { posts: [post:10] }]"
		);

		let res = ds
			.execute(
				"INSERT IGNORE INTO post [
					{ id: post:11, author: author:a, code: 'u2', published: true },
					{ id: post:12, author: author:a, code: 'u1', published: true }
				 ];
				 SELECT posts FROM author:a;",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert!(res[0].result.is_ok(), "INSERT IGNORE failed: {:?}", res[0].result);
		assert_eq!(res[1].result.as_ref().unwrap().to_sql(), "[{ posts: [post:2, post:11] }]");

		let res = ds
			.execute(
				"UPSERT post:13 SET author = author:a, code = 'u1', published = true;
				 SELECT posts FROM author:a;",
				&ses,
				None,
			)
			.await
			.unwrap();
		assert!(res[0].result.is_err(), "expected unique index conflict on UPSERT");
		assert_eq!(res[1].result.as_ref().unwrap().to_sql(), "[{ posts: [post:2, post:11] }]");

		// 4. Self-referential (`node -> node`) and 3-table chain (`leaf -> mid -> root`).
		let res = ds
			.execute(
				"DEFINE TABLE node SCHEMAFULL;
				 DEFINE FIELD children ON node TYPE array<record<node>> DEFAULT [] READONLY;
				 DEFINE FIELD parent ON node TYPE option<record<node>> REFERENCE MATERIALIZE INTO node.children;
				 CREATE [node:1, node:2, node:3] SET parent = IF id = node:1 { NONE } ELSE { node:1 };
				 UPDATE node:1 REPLACE { parent: NONE };
				 SELECT id, children FROM node ORDER BY id;
				 DEFINE TABLE root SCHEMAFULL;
				 DEFINE FIELD mids ON root TYPE array<record<mid>> DEFAULT [] READONLY;
				 DEFINE TABLE mid SCHEMAFULL;
				 DEFINE FIELD root ON mid TYPE record<root> REFERENCE MATERIALIZE INTO root.mids;
				 DEFINE FIELD leaves ON mid TYPE array<record<leaf>> DEFAULT [] READONLY;
				 DEFINE TABLE leaf SCHEMAFULL;
				 DEFINE FIELD mid ON leaf TYPE record<mid> REFERENCE MATERIALIZE INTO mid.leaves;
				 CREATE root:r;
				 CREATE [mid:1, mid:2] SET root = root:r;
				 CREATE |leaf:1..=4| SET mid = IF record::id(id) <= 2 { mid:1 } ELSE { mid:2 };
				 SELECT mids FROM root:r;
				 SELECT id, leaves FROM mid ORDER BY id;",
				&ses,
				None,
			)
			.await
			.unwrap();
		for r in &res {
			assert!(r.result.is_ok(), "self-ref/chain failed: {:?}", r.result);
		}
		assert_eq!(
			res[5].result.as_ref().unwrap().to_sql(),
			"[{ children: [node:2, node:3], id: node:1 }, { children: [], id: node:2 }, { children: [], id: node:3 }]"
		);
		assert_eq!(res[16].result.as_ref().unwrap().to_sql(), "[{ mids: [mid:1, mid:2] }]");
		assert_eq!(
			res[17].result.as_ref().unwrap().to_sql(),
			"[{ id: mid:1, leaves: [leaf:1, leaf:2] }, { id: mid:2, leaves: [leaf:3, leaf:4] }]"
		);
	}
}
