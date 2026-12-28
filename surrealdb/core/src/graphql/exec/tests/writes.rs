//! Writes of somebody who may do more than they may see, or less than they ask for.
//!
//! The answers are compared with what the owner finds in the database, as in
//! [`permissions`](super::permissions).

use Outcome::{Hidden, Refused, Shown};

use super::*;

/// A guest, whom nobody else sees, and a home everybody sees.
const HOMES: &str = r#"
	DEFINE TABLE guest SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth.id;
	DEFINE FIELD name ON guest TYPE string;
	DEFINE TABLE home SCHEMAFULL PERMISSIONS FOR select FULL;
	DEFINE FIELD name ON home TYPE string;
	CREATE guest:ann SET name = 'Ann';
	CREATE home:1 SET name = 'Barn';
"#;

const NOT_CREATED: &str = "The record was not created";

/// Define the table `stay` for the days somebody spends in a home, and the relation `books`, which
/// says the same between a guest and a home. Both have the `permissions`. `more` is defined for
/// both, with `TABLE` in the place of their names.
async fn define_bookings(database: &Database, permissions: &str, more: &str) {
	database.execute(HOMES).await;
	for (table, kind) in [("stay", ""), ("books", "TYPE RELATION FROM guest TO home")] {
		let more = more.replace("TABLE", table);
		database
			.execute(&format!(
				"DEFINE TABLE {table} {kind} SCHEMAFULL PERMISSIONS {permissions};
				 DEFINE FIELD first ON {table} TYPE int;
				 DEFINE FIELD last ON {table} TYPE int;
				 {more}"
			))
			.await;
	}
}

async fn bookings(permissions: &str, more: &str) -> Database {
	let database = Database::new().await;
	define_bookings(&database, permissions, more).await;
	database
}

/// The guest, who is signed in.
fn guest() -> Session {
	let id = PublicValue::RecordId(PublicRecordId::new("guest", "ann"));
	Session::for_record("test", "test", "person", id)
}

/// Every way to create one booking. `DATA` stands for what it says.
const CREATES: [&str; 7] = [
	"createStay(data: { DATA }) { first }",
	"createStays(data: [{ DATA }]) { first }",
	"upsertStay(id: \"stay:new\", data: { DATA }) { first }",
	"upsertStays(data: { DATA }) { first }",
	"createBooks(data: { ENDS, DATA }) { first }",
	"createManyBooks(data: [{ ENDS, DATA }]) { first }",
	"upsertBooks(id: \"books:new\", data: { ENDS, DATA }) { first }",
];

/// What a mutation comes to.
#[derive(Clone, Copy, Debug)]
enum Outcome {
	/// There is a new record, and the caller sees it.
	Shown,
	/// There is a new record, and the caller does not see it.
	Hidden,
	/// Nothing was written, and the error says this.
	Refused(&'static str),
}

/// All bookings, as the owner finds them.
async fn everything(database: &Database) -> JsonValue {
	database.execute("RETURN [(SELECT * FROM stay), (SELECT * FROM books)]").await
}

async fn count(database: &Database) -> i64 {
	let count = "RETURN count(SELECT * FROM stay) + count(SELECT * FROM books)";
	database.execute(count).await.as_i64().expect("a number")
}

/// Run the mutation `write`, as a visitor and as the guest. Each time it has to come to
/// `expected`, with `shown` as the answer where the caller sees what is new.
async fn expect(database: &Database, write: &str, shown: JsonValue, expected: Outcome) {
	for session in [anonymous(), guest()] {
		let who = format!("{write} as {:?}", session.au);
		let before = everything(database).await;
		let count_before = count(database).await;
		let api = database.api(session).await;
		let answer = answer(&api, &format!("mutation {{ it: {write} }}"), json!({})).await;
		if let Refused(text) = expected {
			assert!(message(&answer).contains(text), "{who}: {answer:#}");
			assert_eq!(answer["data"], json!({ "it": null }), "{who}");
			assert_eq!(everything(database).await, before, "{who}");
			continue;
		}
		let answered = match (expected, &shown) {
			(Shown, _) => shown.clone(),
			(_, JsonValue::Array(_)) => json!([]),
			_ => json!(null),
		};
		assert_eq!(answer, json!({ "data": { "it": answered } }), "{who}");
		assert_eq!(count(database).await, count_before + 1, "{who}");
		database.execute("DELETE stay; DELETE books").await;
	}
}

/// Create a booking that says `data` in every way there is.
async fn expect_of_each(database: &Database, ends: &str, data: &str, expected: Outcome) {
	for create in CREATES {
		let first = json!({ "first": 3 });
		let is_list = create.contains("[{") || create.starts_with("upsertStays");
		let shown = if is_list {
			json!([first])
		} else {
			first
		};
		let write = create.replace("ENDS", ends).replace("DATA", data);
		expect(database, &write, shown, expected).await;
	}
}

const ENDS: &str = r#"in: "guest:ann", out: "home:1""#;

/// Nobody who books may read bookings here, or only those that say something else. The database
/// answers with nothing then, and it does the same for a create it denies.
#[tokio::test]
async fn null_says_that_a_new_record_is_hidden_and_an_error_that_there_is_none() {
	let (good, wrong) = ("first: 3, last: 5", "first: 3, last: 1");
	let in_order = "DEFINE FIELD OVERWRITE last ON TABLE TYPE int ASSERT $value > $this.first";
	let denied = Refused(NOT_CREATED);
	for (permissions, more, for_good, for_wrong) in [
		("FOR create FULL, FOR select NONE", "", Hidden, Hidden),
		("FOR create WHERE true, FOR select NONE", "", Hidden, Hidden),
		("FOR create WHERE first < last, FOR select NONE", "", Hidden, denied),
		("FOR create WHERE first < last, FOR select WHERE last > 5", "", Hidden, denied),
		("FOR create WHERE first < last, FOR select FULL", "", Shown, denied),
		("FOR create NONE, FOR select NONE", "", denied, denied),
		("FOR create NONE, FOR select FULL", "", denied, denied),
		("FOR create FULL, FOR select NONE", in_order, Hidden, Refused("`last`")),
		("FOR create WHERE true, FOR select NONE", in_order, Hidden, Refused("`last`")),
	] {
		let database = bookings(permissions, more).await;
		expect_of_each(&database, ENDS, good, for_good).await;
		expect_of_each(&database, ENDS, wrong, for_wrong).await;
	}
}

#[tokio::test]
async fn a_relation_nobody_sees_leads_where_the_table_allows_it() {
	let missing = r#"in: "guest:ann", out: "home:none""#;
	let not_there = Refused("does not exist");
	for (enforced, create, ends, expected) in [
		("", "FULL", missing, Hidden),
		("", "WHERE first < last", missing, Hidden),
		// The visitor does not see the guest who books either.
		("ENFORCED", "FULL", ENDS, Hidden),
		("ENFORCED", "WHERE first < last", ENDS, Hidden),
		("ENFORCED", "FULL", missing, not_there),
		("ENFORCED", "WHERE first < last", missing, not_there),
	] {
		let database = bookings("NONE", "").await;
		database
			.execute(&format!(
				"DEFINE TABLE OVERWRITE books TYPE RELATION FROM guest TO home {enforced}
				 SCHEMAFULL PERMISSIONS FOR create {create}, FOR select NONE"
			))
			.await;
		for create in CREATES.iter().filter(|create| create.contains("ENDS")) {
			let write = create.replace("ENDS", ends).replace("DATA", "first: 3, last: 5");
			let shown = if create.contains("[{") {
				json!([])
			} else {
				json!(null)
			};
			expect(&database, &write, shown, expected).await;
		}
	}
}

#[tokio::test]
async fn a_bulk_create_writes_all_or_nothing_also_when_some_of_it_is_hidden() {
	let database = bookings(
		"FOR create WHERE first < last, FOR select WHERE last > 10",
		"DEFINE INDEX one ON TABLE FIELDS first UNIQUE",
	)
	.await;
	for (list, expected) in [
		([(1, 2), (2, 3)], Ok(json!([]))),
		([(1, 2), (10, 12)], Ok(json!([{ "first": 10 }]))),
		([(10, 12), (11, 13)], Ok(json!([{ "first": 10 }, { "first": 11 }]))),
		([(1, 2), (5, 3)], Err(NOT_CREATED)),
		([(5, 3), (1, 2)], Err(NOT_CREATED)),
		([(10, 12), (13, 11)], Err(NOT_CREATED)),
		([(1, 2), (1, 3)], Err("already contains")),
	] {
		for (create, ends) in [("createStays", ""), ("createManyBooks", ENDS)] {
			let data =
				list.map(|(first, last)| format!("{{ {ends} first: {first}, last: {last} }}"));
			let write =
				format!("mutation {{ it: {create}(data: [{}]) {{ first }} }}", data.join(", "));
			let answer = answer(&database.api(anonymous()).await, &write, json!({})).await;
			let written = count(&database).await;
			match &expected {
				Ok(shown) => {
					assert_eq!(answer, json!({ "data": { "it": shown } }), "{write}");
					assert_eq!(written, 2, "{write}");
				}
				Err(text) => {
					assert!(message(&answer).contains(text), "{write}: {answer:#}");
					assert_eq!(written, 0, "{write}");
				}
			}
			database.execute("DELETE stay; DELETE books").await;
		}
	}
}

/// The API must not get in the way of a table that has its own idea of what an id is.
#[tokio::test]
async fn a_hidden_record_is_called_what_its_table_says() {
	let database = Database::new().await;
	database.execute("DEFINE SEQUENCE number START 5").await;
	let no_id = "Cannot generate a record id";
	let no_part = "without the record id component `place`";
	for (id, given, expected) in [
		("TYPE string", "", Ok("record::id(id).len() = 20")),
		("TYPE uuid", "", Ok("type::is_uuid(record::id(id))")),
		("TYPE string DEFAULT rand::ulid()", "", Ok("record::id(id).len() = 26")),
		("TYPE int DEFAULT sequence::nextval('number')", "", Ok("record::id(id) >= 5")),
		("DEFAULT first * 10", "", Ok("record::id(id) = 30")),
		("TYPE [place: string, day: int] DEFAULT ['Barn', first]", "", Ok("day = 3")),
		("TYPE 'one'", "", Ok("record::id(id) = 'one'")),
		("TYPE int", "id: 7,", Ok("record::id(id) = 7")),
		("TYPE int", "id: \"thing:7\",", Ok("record::id(id) = 7")),
		("TYPE [place: string, day: int]", "id: \"thing:['Barn', 7]\",", Ok("day = 7")),
		("TYPE int", "", Err(no_id)),
		("TYPE [place: string, day: int]", "", Err(no_part)),
	] {
		database
			.execute(&format!(
				"REMOVE TABLE IF EXISTS thing;
				 DEFINE TABLE thing SCHEMAFULL
				 PERMISSIONS FOR create WHERE first < last, FOR select NONE;
				 DEFINE FIELD first ON thing TYPE int;
				 DEFINE FIELD last ON thing TYPE int;
				 DEFINE FIELD id ON thing {id}"
			))
			.await;
		let api = database.api(anonymous()).await;
		let found = match expected {
			Ok(condition) => format!("SELECT VALUE first FROM thing WHERE {condition}"),
			Err(_) => "SELECT VALUE first FROM thing".to_owned(),
		};
		for (write, hidden) in [
			("createThing(data: { ID first: 3, last: LAST }) { first }", json!(null)),
			("createThings(data: [{ ID first: 3, last: LAST }]) { first }", json!([])),
		] {
			let write = format!("mutation {{ it: {} }}", write.replace("ID", given));
			let created = answer(&api, &write.replace("LAST", "5"), json!({})).await;
			if let Err(text) = expected {
				assert!(message(&created).contains(text), "{id}: {created:#}");
				assert_eq!(database.execute(&found).await, json!([]), "{id}");
				continue;
			}
			assert_eq!(created, json!({ "data": { "it": hidden } }), "{id}");
			assert_eq!(database.execute(&found).await, json!([3]), "{id}");
			database.execute("DELETE thing").await;

			// A denial comes after the id was made.
			let denied = answer(&api, &write.replace("LAST", "1"), json!({})).await;
			assert!(message(&denied).contains(NOT_CREATED), "{id}: {denied:#}");
			assert_eq!(database.execute("SELECT * FROM thing").await, json!([]), "{id}");
		}
	}
}

/// What an event does with a new record is not the caller's concern, and no denial.
#[tokio::test]
async fn an_event_may_take_a_new_record_away() {
	let database = Database::new().await;
	database.execute("DEFINE TABLE archive SCHEMALESS PERMISSIONS NONE").await;
	let archive = "DEFINE EVENT archive ON TABLE WHEN $event = 'CREATE' THEN {
		CREATE archive SET days = [$after.first, $after.last];
		DELETE $after.id;
	}";
	define_bookings(&database, "FOR create WHERE first < last, FOR select NONE", archive).await;
	let api = database.api(anonymous()).await;
	for create in CREATES {
		let write = |data| create.replace("ENDS", ENDS).replace("DATA", data);
		let hidden = format!("mutation {{ it: {} }}", write("first: 3, last: 5"));
		let hidden = answer(&api, &hidden, json!({})).await;
		assert!(hidden.get("errors").is_none(), "{create}: {hidden:#}");
		let archived = "SELECT VALUE days FROM archive";
		assert_eq!(database.execute(archived).await, json!([[3, 5]]), "{create}");
		database.execute("DELETE archive").await;

		let denied = format!("mutation {{ it: {} }}", write("first: 3, last: 1"));
		let denied = answer(&api, &denied, json!({})).await;
		assert!(message(&denied).contains(NOT_CREATED), "{create}: {denied:#}");
		assert_eq!(database.execute(archived).await, json!([]), "{create}");
	}
	assert_eq!(count(&database).await, 0);
}

/// A table with `DROP` takes records for its views and events, and keeps none. So there may be
/// nothing in the transaction either that shows that it took one.
#[tokio::test]
async fn a_table_that_keeps_nothing_says_whether_it_took_a_record() {
	let not_kept = Refused("or its table keeps none");
	let told = "DEFINE EVENT tell ON TABLE THEN (CREATE told)";
	for (permissions, more, for_good, for_wrong) in [
		("FOR create FULL, FOR select NONE", "", Hidden, Hidden),
		("FOR create WHERE first < last, FOR select NONE", told, Hidden, not_kept),
		// Nothing at all comes of these.
		("FOR create WHERE first < last, FOR select NONE", "", not_kept, not_kept),
		("FOR create WHERE first < last, FOR select FULL", "", Shown, not_kept),
	] {
		let database = bookings("NONE", more).await;
		database
			.execute(&format!(
				"DEFINE TABLE told;
				 DEFINE TABLE OVERWRITE stay DROP SCHEMAFULL PERMISSIONS {permissions};
				 DEFINE TABLE OVERWRITE books TYPE RELATION FROM guest TO home DROP SCHEMAFULL
					PERMISSIONS {permissions};"
			))
			.await;
		for (data, expected) in [("first: 3, last: 5", for_good), ("first: 3, last: 1", for_wrong)]
		{
			for (create, session) in
				CREATES.iter().flat_map(|create| [(create, anonymous()), (create, guest())])
			{
				let who = format!("{create} with {data} as {:?}, {permissions}", session.au);
				let api = database.api(session).await;
				let create = create.replace("ENDS", ENDS).replace("DATA", data);
				let query = format!("mutation {{ it: {create} }}");
				let answered = answer(&api, &query, json!({})).await;
				let is_list = create.contains("[{") || create.starts_with("upsertStays");
				let it = match (expected, is_list) {
					(Refused(text), _) => {
						assert!(message(&answered).contains(text), "{who}: {answered:#}");
						continue;
					}
					(Shown, true) => json!([{ "first": 3 }]),
					(Shown, false) => json!({ "first": 3 }),
					(Hidden, true) => json!([]),
					(Hidden, false) => json!(null),
				};
				assert_eq!(answered, json!({ "data": { "it": it } }), "{who}");
			}
		}
		assert_eq!(count(&database).await, 0);
	}
}

/// Creates that change the same record as each other cannot all be the first. The database runs a
/// statement again that was too late, and so must the API.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creates_that_get_in_each_others_way_all_happen() {
	let database = Database::new().await;
	database.execute("DEFINE TABLE counter SCHEMALESS; CREATE counter:1 SET bookings = 0").await;
	let counted = "DEFINE EVENT counted ON TABLE WHEN $event = 'CREATE' THEN {
		UPDATE counter:1 SET bookings += 1;
	}";
	define_bookings(&database, "FOR create WHERE first < last, FOR select NONE", counted).await;
	let api = database.api(anonymous()).await;
	let writes = (0..8).map(|_| {
		let api = api.clone();
		tokio::spawn(async move {
			let create = "mutation { createStay(data: { first: 3, last: 5 }) { first } }";
			answer(&api, create, json!({})).await
		})
	});
	for answer in futures::future::join_all(writes).await {
		let answer = answer.expect("the task ends");
		assert_eq!(answer, json!({ "data": { "createStay": null } }));
	}
	assert_eq!(count(&database).await, 8);
	assert_eq!(database.execute("RETURN counter:1.bookings").await, json!(8));
}

/// The timeouts of the server are about a mutation as a whole, however many records it creates.
#[tokio::test]
async fn a_create_that_takes_too_long_is_undone() {
	let limit = Some(Duration::from_millis(500));
	for builder in [
		Database::builder().with_transaction_timeout(limit),
		Database::builder().with_query_timeout(limit),
	] {
		let database = Database::build(builder).await;
		let slow = "DEFINE EVENT slow ON TABLE WHEN $event = 'CREATE' THEN { sleep(100ms) }";
		define_bookings(&database, "FOR create FULL, FOR select NONE", slow).await;
		let api = database.api(anonymous()).await;
		let many = vec!["{ first: 3, last: 5 }"; 30].join(", ");
		let started = Instant::now();
		let query = format!("mutation {{ createStays(data: [{many}]) {{ first }} }}");
		let answer = answer(&api, &query, json!({})).await;
		let took = started.elapsed();
		assert!(message(&answer).contains("exceeded the timeout"), "{answer:#}");
		assert!(took < Duration::from_secs(2), "it ended after {took:?}");
		assert_eq!(count(&database).await, 0);
	}
}

/// Who may see a new record hears of it, whoever has created it.
#[tokio::test]
async fn a_subscription_hears_of_a_record_its_author_does_not_see() {
	let database = bookings("FOR create WHERE first < last, FOR select NONE", "").await;
	let router = Arc::new(NotificationRouter::new(16));
	let dispatching = dispatch(&database, &router);
	let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
	let query = "subscription { stayChanged { action record { first } } }";
	let mut events = api.prepare(request(query, json!({}))).await.expect("it").respond_in_parts();
	let visitor = database.api(anonymous()).await;
	let creates = async {
		for (first, last) in [(1, 0), (3, 5)] {
			let create =
				format!("createStay(data: {{ first: {first}, last: {last} }}) {{ first }}");
			answer(&visitor, &format!("mutation {{ {create} }}"), json!({})).await;
		}
	};
	let event = first(&mut events, &router, creates).await;
	assert_eq!(
		event["data"]["stayChanged"],
		json!({ "action": "CREATED", "record": { "first": 3 } })
	);
	dispatching.abort();
}

/// Notes and links between them. Everybody may write them, and read those that are open.
const NOTES: &str = r#"
	DEFINE TABLE note SCHEMAFULL PERMISSIONS
		FOR select WHERE is_open
		FOR create, update WHERE text != 'no' AND !is_fixed
		FOR delete NONE;
	DEFINE FIELD text ON note TYPE string ASSERT $value != '';
	DEFINE FIELD is_open ON note TYPE option<bool>;
	DEFINE FIELD is_fixed ON note TYPE option<bool>;
	DEFINE FIELD mark ON note TYPE option<string>;
	DEFINE INDEX mark ON note FIELDS mark UNIQUE;
	DEFINE TABLE link TYPE RELATION FROM note TO note SCHEMAFULL PERMISSIONS
		FOR select WHERE is_open
		FOR create, update WHERE text != 'no'
		FOR delete NONE;
	DEFINE FIELD text ON link TYPE string;
	DEFINE FIELD is_open ON link TYPE option<bool>;

	CREATE note:1 SET text = 'secret', mark = 'a';
	CREATE note:2 SET text = 'hello', is_open = true, mark = 'b';
	CREATE note:3 SET text = 'fixed', is_open = true, is_fixed = true;
	RELATE note:1->link:1->note:2 SET text = 'secret';
	RELATE note:2->link:2->note:3 SET text = 'hello', is_open = true;
"#;

/// Upserts of notes and links, sent as a visitor.
struct Notes {
	database: Database,
	api: Api,
}

impl Notes {
	async fn new() -> Self {
		let database = Database::new().await;
		database.execute(NOTES).await;
		let api = database.api(anonymous()).await;
		Self {
			database,
			api,
		}
	}

	async fn everything(&self) -> JsonValue {
		self.database.execute("RETURN [(SELECT * FROM note), (SELECT * FROM link)]").await
	}

	async fn write(&self, write: &str) -> JsonValue {
		answer(&self.api, &format!("mutation {{ it: {write} }}"), json!({})).await
	}

	/// Send a mutation that has to fail and change nothing, and give what it says.
	async fn refused(&self, write: &str) -> String {
		let before = self.everything().await;
		let answer = self.write(write).await;
		assert!(answer["errors"][0]["message"].is_string(), "{write}: {answer:#}");
		assert_eq!(self.everything().await, before, "{write}");
		message(&answer).to_owned()
	}
}

#[tokio::test]
async fn an_upsert_does_not_touch_a_record_the_caller_does_not_see() {
	let notes = Notes::new().await;
	let note = |id: &str, data: &str| format!("upsertNote(id: \"note:{id}\", {data}) {{ id }}");
	let link = |id: &str, data: &str| {
		format!(
			"upsertLink(id: \"link:{id}\", {}) {{ id }}",
			data.replace("data: {", "data: { in: \"note:2\", out: \"note:3\",")
		)
	};
	for (what, upsert) in [("note", &note as &dyn Fn(&str, &str) -> String), ("link", &link)] {
		// Nothing says whether it is there, except to somebody who may create such a record.
		let open = "data: { text: \"mine\", is_open: true }";
		let hidden = notes.refused(&upsert("1", open)).await;
		let denied = "data: { text: \"no\", is_open: true }";
		assert_eq!(hidden, notes.refused(&upsert("9", denied)).await, "{what}");
		assert_eq!(hidden, notes.refused(&upsert("1", denied)).await, "{what}");
		assert!(hidden.contains("may not"), "{what}: {hidden}");
	}
	let wrong = "data: { text: \"\" }";
	let missing = notes.refused(&note("9", wrong)).await;
	assert_eq!(notes.refused(&note("1", wrong)).await.replace("note:1", "note:9"), missing);
}

#[tokio::test]
async fn an_upsert_of_many_takes_the_records_an_update_would_take() {
	let notes = Notes::new().await;
	let text = async |condition: &str| {
		let query = format!("SELECT VALUE text FROM note WHERE {condition}");
		notes.database.execute(&query).await
	};

	// It matches `note:1`, which nobody sees. So there is none, and it creates one.
	let upsert = r#"upsertNotes(
		where: { mark: { eq: "a" } }, data: { text: "new", is_open: true }
	) { text }"#;
	assert_eq!(notes.write(upsert).await, json!({ "data": { "it": [{ "text": "new" }] } }));
	assert_eq!(text("id = note:1").await, json!(["secret"]));
	assert_eq!(text("text = 'new'").await, json!(["new"]));

	// A new record that nobody sees either.
	let upsert = r#"upsertNotes(where: { mark: { eq: "a" } }, data: { text: "quiet" }) { text }"#;
	assert_eq!(notes.write(upsert).await, json!({ "data": { "it": [] } }));
	assert_eq!(text("text = 'quiet'").await, json!(["quiet"]));

	// `note:3` cannot be changed, and `note:1` is hidden.
	let upsert = r#"upsertNotes(
		where: { id: { in: ["note:1", "note:2", "note:3"] } }, data: { text: "all", is_open: true }
	) { id text mark }"#;
	assert_eq!(
		notes.write(upsert).await,
		json!({ "data": { "it": [{ "id": "note:2", "text": "all", "mark": null }] } })
	);
	assert_eq!(text("id IN [note:1, note:3]").await, json!(["secret", "fixed"]));

	// It has to write something.
	let upsert = r#"upsertNotes(
		where: { id: { eq: "note:3" } }, data: { text: "mine", is_open: true }
	) { id }"#;
	assert!(notes.refused(upsert).await.contains("you may not change"));
	let upsert = r#"upsertNotes(where: { text: { eq: "?" } }, data: { text: "no" }) { id }"#;
	assert!(notes.refused(upsert).await.contains(NOT_CREATED));

	// It changes a record and hides it.
	let upsert = r#"upsertNotes(where: { id: { eq: "note:2" } }, data: { text: "closed" }) { id }"#;
	assert_eq!(notes.write(upsert).await, json!({ "data": { "it": [] } }));
	assert_eq!(text("id = note:2").await, json!(["closed"]));
}

/// An empty list means that there was nothing to do.
#[tokio::test]
async fn an_update_or_delete_of_many_that_may_do_nothing_says_so() {
	let notes = Notes::new().await;
	notes
		.database
		.execute(
			"DEFINE TABLE OVERWRITE note SCHEMAFULL PERMISSIONS
				FOR select WHERE is_open
				FOR create FULL
				FOR update, delete WHERE !is_fixed;
			 CREATE note:4 SET text = 'hello', is_open = true",
		)
		.await;
	let update = |filter: &str| format!("updateNotes({filter} data: {{ mark: null }}) {{ id }}");
	let delete = |filter: &str| {
		if filter.is_empty() {
			"deleteNotes".to_owned()
		} else {
			format!("deleteNotes({filter})")
		}
	};
	let ids = |answer: &JsonValue| -> Vec<String> {
		let Some(records) = answer["data"]["it"].as_array() else {
			panic!("no list: {answer:#}");
		};
		let id = |it: &JsonValue| it["id"].as_str().or(it.as_str()).map(str::to_owned);
		records.iter().filter_map(id).collect()
	};
	for (what, write) in [("change", &update as &dyn Fn(&str) -> String), ("delete", &delete)] {
		// `note:3` is there for everybody, and nobody may touch it.
		let refused = notes.refused(&write(r#"where: { id: { eq: "note:3" } },"#)).await;
		assert!(refused.contains(&format!("you may not {what}")), "{refused}");
		// Nobody sees `note:1`, and it is nobody's business that it is there.
		for filter in [r#"{ id: { eq: "note:1" } }"#, r#"{ text: { eq: "?" } }"#] {
			let before = notes.everything().await;
			let answer = notes.write(&write(&format!("where: {filter},"))).await;
			assert_eq!(answer, json!({ "data": { "it": [] } }), "{what} {filter}");
			assert_eq!(notes.everything().await, before, "{what} {filter}");
		}
		// What is in the way of one does not keep the others from it.
		let some = write(r#"where: { id: { in: ["note:1", "note:2", "note:3"] } },"#);
		assert_eq!(ids(&notes.write(&some).await), ["note:2"], "{what}");
		if what == "delete" {
			assert_eq!(ids(&notes.write(&write("")).await), ["note:4"]);
		}
	}
	// Nothing is left but what nobody may touch.
	let left = "SELECT VALUE id FROM note";
	assert_eq!(notes.database.execute(left).await, json!(["note:1", "note:3"]));
	for write in [update(""), delete("")] {
		assert!(notes.refused(&write).await.contains("you may not"), "{write}");
	}
}

/// The `UPSERT` of the database changes the record that holds the value, whoever may see it.
#[tokio::test]
async fn an_upsert_with_a_value_that_is_taken_is_refused() {
	let notes = Notes::new().await;
	for upsert in [
		r#"upsertNotes(data: { text: "mine", is_open: true, mark: "a" }) { id }"#,
		r#"upsertNotes(data: { text: "mine", is_open: true, mark: "b" }) { id }"#,
		r#"upsertNotes(where: { text: { eq: "?" } }, data: { text: "mine", mark: "a" }) { id }"#,
		r#"upsertNote(id: "note:9", data: { text: "mine", is_open: true, mark: "a" }) { id }"#,
		r#"upsertNote(id: "note:2", data: { text: "mine", is_open: true, mark: "a" }) { id }"#,
	] {
		assert!(notes.refused(upsert).await.contains("already contains"), "{upsert}");
	}
}

/// Flats with columns that only an owner or editor may write.
///
/// `nights` and `price.per_night` are fixed once they are there, and so are the tags and the grid.
/// Nobody sees the `code` they give.
const FLATS: &str = r#"
	DEFINE TABLE flat SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON flat TYPE string;
	DEFINE FIELD rating ON flat TYPE option<int> PERMISSIONS FOR create, update NONE;
	DEFINE FIELD nights ON flat TYPE int PERMISSIONS FOR update NONE;
	DEFINE FIELD code ON flat TYPE option<string> PERMISSIONS FOR select, update NONE;
	DEFINE FIELD price ON flat TYPE option<object>;
	DEFINE FIELD price.per_night ON flat TYPE int PERMISSIONS FOR update NONE
		GRAPHQL_ALIAS 'perNight';
	DEFINE FIELD price.currency ON flat TYPE option<string>;
	DEFINE FIELD rooms ON flat TYPE option<array<object>>;
	DEFINE FIELD rooms.*.beds ON flat TYPE option<int>;
	DEFINE FIELD rooms.*.checked ON flat TYPE option<bool> PERMISSIONS FOR create, update NONE;
	DEFINE FIELD tags ON flat TYPE option<array<string>>;
	DEFINE FIELD OVERWRITE tags.* ON flat TYPE string PERMISSIONS FOR update NONE;
	DEFINE FIELD grid ON flat TYPE option<array<array<int>>>;
	DEFINE FIELD OVERWRITE grid.*.* ON flat TYPE int PERMISSIONS FOR update NONE;
	DEFINE FIELD more ON flat TYPE option<object> FLEXIBLE;
	DEFINE FIELD more.secret ON flat PERMISSIONS FOR create, update NONE;
	DEFINE FIELD floors ON flat TYPE option<set<int>>;
	DEFINE FIELD OVERWRITE floors.* ON flat TYPE int PERMISSIONS FOR update NONE;
	DEFINE FIELD scores ON flat TYPE option<object>;
	DEFINE FIELD scores.* ON flat TYPE int PERMISSIONS FOR create, update NONE;
	DEFINE FIELD hint ON flat TYPE option<string> PERMISSIONS FOR update WHERE name = 'open';

	DEFINE TABLE path TYPE RELATION FROM flat TO flat SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD OVERWRITE in ON path TYPE record<flat> PERMISSIONS FOR create, update NONE;
	DEFINE FIELD steps ON path TYPE int;
	DEFINE FIELD level ON path TYPE option<int> PERMISSIONS FOR create, update NONE;
	DEFINE FIELD made ON path TYPE int PERMISSIONS FOR update NONE;

	CREATE flat:1 SET name = 'One', rating = 5, nights = 2, code = 'x',
		price = { per_night: 80, currency: 'EUR' }, rooms = [{ beds: 1, checked: true }],
		tags = ['old'], grid = [[1, 2], [3]], more = { secret: 1 }, floors = {1,},
		scores = { a: 1 }, hint = 'left';
	CREATE flat:2 SET name = 'Two', rating = 4, nights = 3;
	RELATE flat:1->path:1->flat:2 SET steps = 10, level = 1, made = 2020;
"#;

struct Flats {
	database: Database,
}

impl Flats {
	async fn new() -> Self {
		let database = Database::new().await;
		database.execute(FLATS).await;
		Self {
			database,
		}
	}

	async fn everything(&self) -> JsonValue {
		self.database.execute("RETURN [(SELECT * FROM flat), (SELECT * FROM path)]").await
	}

	async fn write(&self, session: Session, write: &str) -> JsonValue {
		let api = self.database.api(session).await;
		answer(&api, &format!("mutation {{ it: {write} }}"), json!({})).await
	}
}

/// The database leaves such a value out and says nothing.
#[tokio::test]
async fn a_value_the_caller_may_not_write_is_an_error() {
	let flats = Flats::new().await;
	let create = "createFlat(data: { name: \"New\", nights: 1, IT }) { id }";
	let creates = "createFlats(data: [{ name: \"New\", nights: 1 }, { name: \"New\", nights: 1, IT }]) { id }";
	let upsert_new = "upsertFlat(id: \"flat:new\", data: { name: \"New\", nights: 1, IT }) { id }";
	let upsert_many_new = "upsertFlats(where: { name: { eq: \"?\" } }, data: { name: \"New\", nights: 1, IT }) { id }";
	let update = "updateFlat(id: \"flat:1\", data: { name: \"Uno\", IT }) { id }";
	let update_missing = "updateFlat(id: \"flat:none\", data: { name: \"Uno\", IT }) { id }";
	let updates = "updateFlats(data: { name: \"Uno\", IT }) { id }";
	let upsert = "upsertFlat(id: \"flat:1\", data: { name: \"Uno\", IT }) { id }";
	let upserts =
		"upsertFlats(where: { id: { eq: \"flat:1\" } }, data: { name: \"Uno\", IT }) { id }";
	let new = [create, creates, upsert_new, upsert_many_new];
	let changed = [update, update_missing, updates, upsert, upserts];
	let all: Vec<_> = new.into_iter().chain(changed).collect();
	let of_one = [update, updates, upsert, upserts];
	let cases: [(&[&str], &str, &str); 22] = [
		(&all, "rating: 1", "`rating`"),
		(&all, "rating: 1, tags: null", "`rating`"),
		(&all, "rooms: [{ beds: 2 }, { checked: true }]", "`rooms.checked`"),
		(&all, "more: { open: 1, secret: 2 }", "`more.secret`"),
		(&all, "scores: { a: 2 }", "`scores`"),
		(&changed, "nights: 9", "`nights`"),
		(&changed, "code: \"y\"", "`code`"),
		(&changed, "price: { currency: \"USD\", perNight: 9 }", "`price.perNight`"),
		(&changed, "tags: [\"new\"]", "`tags`"),
		(&changed, "tags: []", "`tags`"),
		(&changed, "floors: [2]", "`floors`"),
		(&changed, "grid: [[1, 2], [3]]", "`grid`"),
		(&changed, "grid: [[]]", "`grid`"),
		(&changed, "grid: []", "`grid`"),
		// Taking it away is a change as well, however it is said.
		(&changed, "rating: null", "`rating`"),
		(&changed, "price: null", "`price.perNight`"),
		(&changed, "more: null", "`more`"),
		(&changed, "scores: null", "`scores`"),
		(&changed, "rooms: null", "`rooms.checked`"),
		(&changed, "rooms: [{ beds: 2, checked: null }]", "`rooms.checked`"),
		(&of_one, "rooms: []", "`rooms.checked`"),
		// It replaces the scores with none.
		(&[upsert, upserts], "scores: {}", "`scores`"),
	];
	for (writes, data, column) in cases {
		let before = flats.everything().await;
		for write in writes {
			let write = write.replace("IT", data);
			for session in [anonymous(), guest()] {
				let who = format!("{write} as {:?}", session.au);
				let answer = flats.write(session, &write).await;
				assert!(message(&answer).contains("may not"), "{who}: {answer:#}");
				assert!(message(&answer).contains(column), "{who}: {answer:#}");
				assert_eq!(flats.everything().await, before, "{who}");
			}
		}
	}

	let before = flats.everything().await;
	for (write, column) in [
		("createPath(data: { ENDS made: 1, level: 2 }) { id }", "`level`"),
		("upsertPath(id: \"path:1\", data: { ENDS level: 2 }) { id }", "`level`"),
		("upsertPath(id: \"path:1\", data: { ENDS made: 1 }) { id }", "`made`"),
		("updatePath(id: \"path:1\", data: { made: 1 }) { id }", "`made`"),
	] {
		let write = write.replace("ENDS", "in: \"flat:1\", out: \"flat:2\", steps: 1,");
		let answer = flats.write(anonymous(), &write).await;
		assert!(message(&answer).contains(column), "{write}: {answer:#}");
	}
	assert_eq!(flats.everything().await, before);
}

#[tokio::test]
async fn columns_that_are_closed_do_not_get_in_the_way_of_the_others() {
	let flats = Flats::new().await;
	let flat = async |id: &str| flats.database.execute(&format!("SELECT * FROM ONLY {id}")).await;
	for (write, expected) in [
		(
			r#"createFlat(data: {
				id: "flat:3", name: "Three", nights: 4, code: "z", tags: ["new"], rating: null
				price: { perNight: 70 }, rooms: [{ beds: 2 }], more: { open: 1 }, hint: "right"
			}) { name nights rating }"#,
			json!({ "name": "Three", "nights": 4, "rating": null }),
		),
		(
			r#"updateFlat(id: "flat:1", data: {
				price: { currency: null }, more: { open: 1 }
			}) { name price { perNight currency } }"#,
			json!({ "name": "One", "price": { "perNight": 80, "currency": null } }),
		),
		// An upsert takes everything away that is not named, except what the caller cannot change.
		(
			r#"upsertFlat(id: "flat:1", data: {
				name: "Uno", price: { currency: "USD" }
			}) { name nights rating tags price { perNight currency } hint }"#,
			json!({
				"name": "Uno", "nights": 2, "rating": 5, "tags": ["old"],
				"price": { "perNight": 80, "currency": "USD" }, "hint": "left",
			}),
		),
	] {
		assert_eq!(
			flats.write(anonymous(), write).await,
			json!({ "data": { "it": expected } }),
			"{write}"
		);
	}
	assert_eq!(flat("flat:3").await["code"], "z");
	assert_eq!(flat("flat:1").await["code"], "x");

	let many =
		r#"upsertFlats(where: { nights: { gt: 1 } }, data: { name: "All" }) { id name nights }"#;
	assert_eq!(
		flats.write(guest(), many).await,
		json!({ "data": { "it": [
			{ "id": "flat:1", "name": "All", "nights": 2 },
			{ "id": "flat:2", "name": "All", "nights": 3 },
			{ "id": "flat:3", "name": "All", "nights": 4 },
		] } })
	);
	let relation = r#"upsertPath(id: "path:1", data: {
		in: "flat:1", out: "flat:2", steps: 11
	}) { steps level made in { name } }"#;
	let relation = flats.write(anonymous(), relation).await;
	assert_eq!(
		relation["data"]["it"],
		json!({ "steps": 11, "level": 1, "made": 2020, "in": { "name": "All" } }),
		"{relation:#}"
	);
	let relation =
		r#"createPath(data: { in: "flat:2", out: "flat:1", steps: 5, made: 1 }) { steps made }"#;
	assert_eq!(
		flats.write(anonymous(), relation).await,
		json!({ "data": { "it": { "steps": 5, "made": 1 } } })
	);

	// Whether a condition holds depends on the record. The database leaves the value out where it
	// does not, and the answer shows what is there.
	let hint = r#"updateFlat(id: "flat:2", data: { name: "NAME", hint: "mine" }) { name hint }"#;
	for (name, shown) in [("shut", json!(null)), ("open", json!("mine"))] {
		assert_eq!(
			flats.write(anonymous(), &hint.replace("NAME", name)).await,
			json!({ "data": { "it": { "name": name, "hint": shown } } })
		);
	}
}

#[tokio::test]
async fn an_owner_and_an_editor_write_every_column() {
	let flats = Flats::new().await;
	let level = |role| Session::for_level(Level::Database("test".into(), "test".into()), role);
	for (index, session) in
		[owner(), level(Role::Owner), level(Role::Editor)].into_iter().enumerate()
	{
		let rating = index + 10;
		let id = format!("flat:e{index}");
		for write in [
			format!(
				"createFlat(data: {{ id: \"{id}\", name: \"New\", nights: 1, rating: {rating} }}) {{ rating }}"
			),
			format!(
				"updateFlat(id: \"flat:1\", data: {{ rating: {rating}, nights: 8, tags: [] }}) {{ rating }}"
			),
			format!(
				"upsertFlat(id: \"flat:2\", data: {{ name: \"N\", nights: 7, rating: {rating} }}) {{ rating }}"
			),
		] {
			assert_eq!(
				flats.write(session.clone(), &write).await,
				json!({ "data": { "it": { "rating": rating } } }),
				"{write}"
			);
		}
	}
	// A viewer has the permissions of everybody else.
	let write = "updateFlat(id: \"flat:1\", data: { rating: 1 }) { rating }";
	assert!(message(&flats.write(level(Role::Viewer), write).await).contains("`rating`"));

	// Where nobody has to sign in, everybody is an owner.
	let flats = Flats {
		database: Database::build(Database::builder().with_auth(false)).await,
	};
	flats.database.execute(FLATS).await;
	let write = "updateFlat(id: \"flat:1\", data: { rating: 1 }) { rating }";
	assert_eq!(flats.write(anonymous(), write).await, json!({ "data": { "it": { "rating": 1 } } }));
}
