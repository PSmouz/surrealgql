//! A statement runs on the native stack of the thread that polls it, and an
//! unoptimised build keeps every future an `.await` builds in the frame that
//! awaits it. The statements a client sends most — create, select, update and
//! delete of a record, a delete that cascades to the edges of its record —
//! run on a thread of the 2 MiB stack a test or a spawned thread gets. So does
//! a cycle of links through COMPUTED fields, whose depth only the
//! computation-depth budget bounds.

use crate::dbs::Session;
use crate::exec::operators::test_util::TestDb;
use crate::val::Value;

const STACK: usize = 2 << 20;

/// `statements` run in turn as `session` on a thread with a stack of `STACK`
/// bytes, over a datastore set up with `setup` elsewhere (`auth_enabled`
/// enabling server auth): the value or rendered error of each statement.
fn values_on_a_small_stack_as(
	auth_enabled: bool,
	session: Session,
	setup: &'static str,
	statements: &'static [&'static str],
) -> Vec<Result<Value, String>> {
	let runtime =
		|| tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
	let ds = std::thread::Builder::new()
		.name("setup".into())
		.spawn(move || {
			runtime().block_on(async {
				let db = if auth_enabled {
					TestDb::new_with_auth(setup).await
				} else {
					TestDb::new(setup).await
				};
				std::sync::Arc::clone(db.datastore())
			})
		})
		.expect("a setup thread")
		.join()
		.expect("set up");
	std::thread::Builder::new()
		.name("small-stack".into())
		.stack_size(STACK)
		.spawn(move || {
			runtime().block_on(async {
				let mut answers = Vec::new();
				for sql in statements {
					for response in ds.execute(sql, &session, None).await.expect("runs") {
						answers.push(response.result.map(Value::from).map_err(|e| e.to_string()));
					}
				}
				answers
			})
		})
		.expect("a thread")
		.join()
		.expect("the statements ran within the stack")
}

/// `statements` run in turn as the owner on a thread with a stack of `STACK`
/// bytes, over a datastore set up with `setup` elsewhere: the answer of each
/// statement, its error rendered.
fn answers_on_a_small_stack(
	setup: &'static str,
	statements: &'static [&'static str],
) -> Vec<Result<(), String>> {
	values_on_a_small_stack_as(false, TestDb::owner(), setup, statements)
		.into_iter()
		.map(|r| r.map(|_| ()))
		.collect()
}

/// `statements` succeed in turn on a thread with a stack of `STACK` bytes
/// ([`answers_on_a_small_stack`]).
fn on_a_small_stack(setup: &'static str, statements: &'static [&'static str]) {
	for (at, answer) in answers_on_a_small_stack(setup, statements).into_iter().enumerate() {
		answer.unwrap_or_else(|e| panic!("statement {at} failed: {e}"));
	}
}

#[test]
fn a_record_is_created_read_updated_and_deleted_on_a_small_stack() {
	on_a_small_stack(
		"",
		&[
			"CREATE user:john",
			"SELECT * FROM user:john",
			"UPDATE user:john SET name = 'John'",
			"DELETE user:john RETURN BEFORE",
			"DELETE user:jane",
		],
	);
}

#[test]
fn a_delete_cascading_to_edges_runs_on_a_small_stack() {
	on_a_small_stack(
		"CREATE user:john, user:jane; RELATE user:john->knows->user:jane;",
		&["DELETE user:john RETURN BEFORE", "SELECT * FROM knows"],
	);
}

/// Each read through a cycle of links under a COMPUTED field — `.*` or a field
/// read, over a set, an array or a single link — ends in the computation-depth
/// error on a small stack: every level of the cycle is a nested evaluation of
/// the statement's driver, so the depth the budget admits costs the stack of
/// one level.
#[test]
fn a_cycle_of_links_through_computed_fields_ends_in_the_depth_error_on_a_small_stack() {
	let answers = answers_on_a_small_stack(
		"DEFINE FIELD friends ON person TYPE set<record<person>> DEFAULT <set>[];
		DEFINE FIELD docs ON person COMPUTED friends.*;
		CREATE person:1 SET friends = <set>[person:2] RETURN NONE;
		CREATE person:2 SET friends = <set>[person:1] RETURN NONE;
		DEFINE FIELD friends ON animal TYPE array<record<animal>> DEFAULT [];
		DEFINE FIELD docs ON animal COMPUTED friends.*;
		CREATE animal:1 SET friends = [animal:2] RETURN NONE;
		CREATE animal:2 SET friends = [animal:1] RETURN NONE;
		DEFINE FIELD me ON node COMPUTED self.*;
		CREATE node:1 SET self = node:1 RETURN NONE;
		DEFINE FIELD friends ON pet TYPE set<record<pet>> DEFAULT <set>[];
		DEFINE FIELD docs ON pet COMPUTED friends.docs;
		CREATE pet:1 SET friends = <set>[pet:2] RETURN NONE;
		CREATE pet:2 SET friends = <set>[pet:1] RETURN NONE;
		DEFINE FIELD friend ON link TYPE option<record<link>>;
		DEFINE FIELD doc ON link COMPUTED friend.doc;
		CREATE link:1 SET friend = link:2 RETURN NONE;
		CREATE link:2 SET friend = link:1 RETURN NONE;",
		&[
			"SELECT id, docs FROM person:1",
			"SELECT id, docs FROM animal:1",
			"SELECT id, me FROM node:1",
			"SELECT id, docs FROM pet:1",
			"SELECT id, doc FROM link:1",
		],
	);
	assert_eq!(answers.len(), 5);
	for (at, answer) in answers.into_iter().enumerate() {
		let error = answer.expect_err("a cycle of links ends in an error");
		assert!(
			error.contains("excessive computation depth"),
			"statement {at} failed with another error: {error}"
		);
	}
}

/// A cycle of links through a COMPUTED field that selects from an array of
/// links, which a fan-out evaluates, ends in the computation-depth error on a
/// small stack and in time: under the statement's driver the fan-out runs its
/// rows one at a time, so each level of the cycle is one nested evaluation and
/// the first row to fail ends the rows beside it.
#[test]
fn a_cycle_of_links_through_an_overlapped_fan_out_ends_in_the_depth_error_on_a_small_stack() {
	use crate::exec::operators::link_window::tests::{eaches, reset_fills};

	let ds = std::thread::spawn(|| {
		tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.expect("a runtime")
			.block_on(async {
				std::sync::Arc::clone(
					TestDb::new(
						"DEFINE FIELD friends ON crowd TYPE array<record<crowd>> DEFAULT [];
						DEFINE FIELD docs ON crowd COMPUTED { LET $f = friends; RETURN (SELECT * FROM $f); };
						CREATE crowd:1 SET friends = [crowd:2, crowd:2, crowd:2, crowd:2, crowd:2] RETURN NONE;
						CREATE crowd:2 SET friends = [crowd:1, crowd:1, crowd:1, crowd:1, crowd:1] RETURN NONE;",
					)
					.await
					.datastore(),
				)
			})
	})
	.join()
	.expect("set up");
	// Bounded, so a cycle whose rows run every sibling at every level fails the
	// test rather than spinning it.
	let (done_tx, done_rx) = std::sync::mpsc::channel();
	std::thread::Builder::new()
		.stack_size(STACK)
		.spawn(move || {
			let answered = tokio::runtime::Builder::new_current_thread()
				.enable_all()
				.build()
				.expect("a runtime")
				.block_on(async {
					reset_fills();
					let mut responses = ds
						.execute("SELECT id, docs FROM crowd:1", &TestDb::owner(), None)
						.await
						.expect("runs");
					(responses.remove(0).result.map(|_| ()).map_err(|e| e.to_string()), eaches())
				});
			done_tx.send(answered).ok();
		})
		.expect("a thread");
	let (answer, overlapped) = done_rx
		.recv_timeout(std::time::Duration::from_secs(60))
		.expect("the statement ends within the stack and the time");
	assert!(overlapped > 0, "the cycle never reached the overlapping fan-out");
	let error = answer.expect_err("a cycle of links ends in an error");
	assert!(error.contains("excessive computation depth"), "another error: {error}");
}

/// A COMPUTED field whose subquery scans its own table and filters through a
/// coalesced field (`(e1 ?? []).target`, literal or `$parent`-correlated) reads
/// only the stored fields the subquery demands, so it neither re-enters itself
/// nor overflows a small stack.
#[test]
fn a_computed_field_selecting_its_own_table_with_coalesce_runs_on_a_small_stack() {
	let parse = |sql: &str| Value::from(crate::syn::value(sql).expect("parses"));
	let answers = values_on_a_small_stack_as(
		false,
		TestDb::owner(),
		"DEFINE TABLE n1 SCHEMALESS;
		CREATE n1:r0 SET e1 = [{ target: n1:r0 }] RETURN NONE;
		CREATE n1:r1 RETURN NONE;
		CREATE n1:r2 SET e1 = NONE RETURN NONE;
		CREATE n1:r3 SET e1 = [] RETURN NONE;
		DEFINE FIELD c ON n1 COMPUTED (SELECT VALUE id FROM n1 WHERE n1:r0 IN (e1 ?? []).target);
		DEFINE TABLE n1_corr SCHEMALESS;
		CREATE n1_corr:r0 SET e1 = [{ target: n1_corr:r0 }, { target: n1_corr:r1 }] RETURN NONE;
		CREATE n1_corr:r1 RETURN NONE;
		CREATE n1_corr:r2 SET e1 = NONE RETURN NONE;
		CREATE n1_corr:r3 SET e1 = [{ target: n1_corr:r0 }] RETURN NONE;
		DEFINE FIELD incoming ON n1_corr COMPUTED (SELECT VALUE id FROM n1_corr WHERE $parent.id IN (e1 ?? []).target ORDER BY id);",
		&[
			"SELECT id, c FROM n1 ORDER BY id",
			"SELECT * FROM n1 ORDER BY id",
			"SELECT id, incoming FROM n1_corr ORDER BY id",
			"SELECT * FROM n1_corr ORDER BY id",
		],
	);
	assert_eq!(
		answers,
		vec![
			Ok(parse(
				"[{ c: [n1:r0], id: n1:r0 }, { c: [n1:r0], id: n1:r1 }, { c: [n1:r0], id: n1:r2 }, { c: [n1:r0], id: n1:r3 }]"
			)),
			Ok(parse(
				"[{ c: [n1:r0], e1: [{ target: n1:r0 }], id: n1:r0 }, { c: [n1:r0], id: n1:r1 }, { c: [n1:r0], id: n1:r2 }, { c: [n1:r0], e1: [], id: n1:r3 }]"
			)),
			Ok(parse(
				"[{ id: n1_corr:r0, incoming: [n1_corr:r0, n1_corr:r3] }, { id: n1_corr:r1, incoming: [n1_corr:r0] }, { id: n1_corr:r2, incoming: [] }, { id: n1_corr:r3, incoming: [] }]"
			)),
			Ok(parse(
				"[{ e1: [{ target: n1_corr:r0 }, { target: n1_corr:r1 }], id: n1_corr:r0, incoming: [n1_corr:r0, n1_corr:r3] }, { id: n1_corr:r1, incoming: [n1_corr:r0] }, { id: n1_corr:r2, incoming: [] }, { e1: [{ target: n1_corr:r0 }], id: n1_corr:r3, incoming: [] }]"
			)),
		]
	);
}

/// A COMPUTED field whose subquery reads its own field across records of its
/// own table — via `SELECT *`, `SELECT VALUE c`, or `WHERE (c ?? []) != []` —
/// ends in the computation-depth error on a small stack, while a single-record
/// self-read answers the stored row without re-entering itself.
#[test]
fn a_cycle_of_subqueries_through_computed_fields_ends_in_the_depth_error_on_a_small_stack() {
	let parse = |sql: &str| Value::from(crate::syn::value(sql).expect("parses"));
	let mut answers = values_on_a_small_stack_as(
		false,
		TestDb::owner(),
		"DEFINE TABLE n2_single SCHEMALESS;
		CREATE n2_single:1 SET x = 1 RETURN NONE;
		DEFINE FIELD c ON n2_single COMPUTED (SELECT * FROM n2_single);
		DEFINE TABLE n2 SCHEMALESS;
		CREATE n2:1, n2:2 RETURN NONE;
		DEFINE FIELD c ON n2 COMPUTED (SELECT * FROM n2);
		DEFINE TABLE n3 SCHEMALESS;
		CREATE n3:1, n3:2 RETURN NONE;
		DEFINE FIELD c ON n3 COMPUTED (SELECT VALUE c FROM n3);
		DEFINE TABLE n4 SCHEMALESS;
		CREATE n4:1, n4:2 RETURN NONE;
		DEFINE FIELD c ON n4 COMPUTED (SELECT VALUE id FROM n4 WHERE (c ?? []) != []);",
		&[
			"SELECT id, c FROM n2_single",
			"SELECT id, c FROM n2",
			"SELECT * FROM n2",
			"SELECT id, c FROM n3",
			"SELECT id, c FROM n4",
		],
	);
	assert_eq!(answers.len(), 5);
	let single = answers.remove(0);
	assert_eq!(single, Ok(parse("[{ c: [{ id: n2_single:1, x: 1 }], id: n2_single:1 }]")));
	for (at, answer) in answers.into_iter().enumerate() {
		let error = answer.expect_err("a self-recursive subquery ends in an error");
		assert!(
			error.contains("excessive computation depth"),
			"statement {at} failed with another error: {error}"
		);
	}
}

/// Under a `PERMISSIONS FOR select` guard that reads the row through `$this`,
/// deriving every COMPUTED field for the guard suppresses re-entrant permission
/// checks on its inner reads: a non-recursive self-table subquery answers on a
/// small stack, and a genuinely self-recursive one ends in the depth error.
#[test]
fn a_permission_reading_the_row_opaquely_over_a_self_subquery_computed_field_runs_on_a_small_stack()
{
	let parse = |sql: &str| Value::from(crate::syn::value(sql).expect("parses"));
	let alice = Session::for_record(
		"test",
		"test",
		"user",
		crate::types::PublicValue::RecordId(surrealdb_types::RecordId::new("user", "alice")),
	);
	let mut answers = values_on_a_small_stack_as(
		true,
		alice,
		"DEFINE ACCESS user ON DATABASE TYPE RECORD;
		DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
		CREATE user:alice RETURN NONE;
		DEFINE TABLE n5 SCHEMALESS PERMISSIONS FOR select WHERE ($this.e1 ?? []) != NONE;
		CREATE n5:r0 SET e1 = [{ target: n5:r0 }] RETURN NONE;
		CREATE n5:r1 RETURN NONE;
		CREATE n5:r2 SET e1 = NONE RETURN NONE;
		DEFINE FIELD c ON n5 COMPUTED (SELECT VALUE id FROM n5 WHERE $parent.id IN (e1 ?? []).target ORDER BY id);
		DEFINE TABLE n6 SCHEMALESS PERMISSIONS FOR select WHERE ($this.e1 ?? []) != NONE;
		CREATE n6:r0 SET e1 = [{ target: n6:r0 }] RETURN NONE;
		CREATE n6:r1 SET e1 = [{ target: n6:r1 }] RETURN NONE;
		DEFINE FIELD c ON n6 COMPUTED (SELECT * FROM n6);",
		&[
			"SELECT id, c FROM n5 ORDER BY id",
			"SELECT * FROM n5 ORDER BY id",
			"SELECT id, c FROM n6",
		],
	);
	assert_eq!(answers.len(), 3);
	let recursive = answers.pop().expect("third statement");
	let error = recursive.expect_err("recursive computed field under permission ends in an error");
	assert!(
		error.contains("excessive computation depth"),
		"recursive permission query failed with another error: {error}"
	);
	assert_eq!(
		answers,
		vec![
			Ok(parse("[{ c: [n5:r0], id: n5:r0 }, { c: [], id: n5:r1 }, { c: [], id: n5:r2 }]")),
			Ok(parse(
				"[{ c: [n5:r0], e1: [{ target: n5:r0 }], id: n5:r0 }, { c: [], id: n5:r1 }, { c: [], id: n5:r2 }]"
			)),
		]
	);
}
