//! What a caller who may not see or do everything learns, and what is in the database afterwards.
//!
//! The answers are compared with what the owner finds in the database, because an answer alone does
//! not say whether something was written.

use super::*;

/// Ann, Ben and Cleo, their homes and who booked them.
///
/// Everybody sees a user who is `listed`, and themselves. Nobody but an owner sees a password. A
/// home is there for everybody when it is `published`, and always for its host. A booking is there
/// for the guest who made it.
const RENTALS: &str = r#"
	DEFINE TABLE user SCHEMAFULL PERMISSIONS
		FOR select WHERE listed OR id = $auth.id
		FOR update, delete WHERE id = $auth.id
		FOR create NONE;
	DEFINE FIELD name ON user TYPE string;
	DEFINE FIELD listed ON user TYPE bool DEFAULT false;
	DEFINE FIELD email ON user TYPE option<string> PERMISSIONS FOR select WHERE id = $auth.id;
	DEFINE FIELD password ON user TYPE string VALUE 'hash of ' + $value
		PERMISSIONS FOR select NONE;

	DEFINE TABLE home SCHEMAFULL PERMISSIONS
		FOR select WHERE published OR host = $auth.id
		FOR create, update, delete WHERE host = $auth.id;
	DEFINE FIELD name ON home TYPE string;
	DEFINE FIELD published ON home TYPE bool DEFAULT false;
	DEFINE FIELD host ON home TYPE record<user>;
	DEFINE FIELD rating ON home TYPE option<int> PERMISSIONS FOR update NONE;

	DEFINE TABLE books TYPE RELATION IN user OUT home SCHEMAFULL PERMISSIONS
		FOR select, create, delete WHERE in = $auth.id
		FOR update NONE;
	DEFINE FIELD guests ON books TYPE int;

	DEFINE TABLE letter SCHEMAFULL PERMISSIONS FOR create FULL, FOR select, update, delete NONE;
	DEFINE FIELD text ON letter TYPE string;

	DEFINE TABLE note SCHEMAFULL PERMISSIONS
		FOR select WHERE is_open
		FOR update FULL
		FOR create, delete NONE;
	DEFINE FIELD text ON note TYPE string;
	DEFINE FIELD is_open ON note TYPE bool;

	CREATE user:ann SET name = 'Ann', listed = true, email = 'ann@example.com', password = 'a';
	CREATE user:ben SET name = 'Ben', email = 'ben@example.com', password = 'b';
	CREATE user:cleo SET name = 'Cleo', email = 'cleo@example.com', password = 'c';
	CREATE home:1 SET name = 'Barn', published = true, host = user:ann, rating = 5;
	CREATE home:2 SET name = 'Loft', published = true, host = user:cleo;
	CREATE home:3 SET name = 'Tent', host = user:ann;
	RELATE user:ben->books:1->home:1 SET guests = 2;
	RELATE user:cleo->books:2->home:1 SET guests = 3;
	RELATE user:ben->books:3->home:3 SET guests = 1;
	CREATE note:1 SET text = 'Hello', is_open = true;
"#;

/// All there is, as the owner finds it.
const EVERYTHING: &str = "RETURN {
	users: (SELECT id, name, email, password FROM user),
	homes: (SELECT id, name, published, rating, host FROM home),
	books: (SELECT id, guests, in, out FROM books),
	letters: (SELECT VALUE text FROM letter),
	notes: (SELECT * FROM note)
}";

struct Rentals {
	database: Database,
}

impl Rentals {
	async fn new() -> Self {
		let database = Database::new().await;
		database.execute(RENTALS).await;
		Self {
			database,
		}
	}

	async fn everything(&self) -> JsonValue {
		self.database.execute(EVERYTHING).await
	}

	async fn ask(&self, session: Session, query: &str) -> JsonValue {
		answer(&self.database.api(session).await, query, json!({})).await
	}

	/// Send a mutation that must be refused with `expected` and change nothing.
	async fn refused(&self, session: Session, query: &str, expected: &str) {
		let before = self.everything().await;
		let answer = self.ask(session.clone(), query).await;
		assert!(message(&answer).contains(expected), "{query} as {:?}: {answer:#}", session.au);
		assert_eq!(self.everything().await, before, "{query} as {:?}", session.au);
	}
}

fn user(name: &str) -> Session {
	let id = PublicValue::RecordId(PublicRecordId::new("user", name));
	Session::for_record("test", "test", "person", id)
}

const MISSING: &str = "There is no such record, or you may not change it";

#[tokio::test]
async fn what_is_hidden_is_missing_on_every_way_to_it() {
	let rentals = Rentals::new().await;
	// `home:3` is Ann's, and not published. `user:ben` is not listed.
	let query = r#"{
		home(id: "home:3") { name }
		record(id: "home:3") { id }
		node(id: "home:3") { id }
		by_id: homes(filter: { id: { eq: "home:3" } }) { name }
		in_list: homes(filter: { id: { in: ["home:1", "home:3"] } }) { name }
		by_name: homesConnection(filter: { name: { eq: "Tent" } }) { totalCount edges { node { name } } }
		homes { name }
		homesConnection(first: 1) { totalCount pageInfo { hasNextPage } }
		last: homesConnection(last: 1) { edges { node { name } } }
		homesAggregate { count }
		of_ann: user(id: "user:ann") { books { id } booksConnection { totalCount } }
		of_barn: home(id: "home:1") {
			host { name email }
			booksIn { guests in { name } }
			booksInConnection { totalCount edges { guests node { name } } }
		}
	}"#;
	let hidden = json!({
		"home": null,
		"record": null,
		"node": null,
		"by_id": [],
		"in_list": [{ "name": "Barn" }],
		"by_name": { "totalCount": 0, "edges": [] },
		"homes": [{ "name": "Barn" }, { "name": "Loft" }],
		"homesConnection": { "totalCount": 2, "pageInfo": { "hasNextPage": true } },
		"last": { "edges": [{ "node": { "name": "Loft" } }] },
		"homesAggregate": [{ "count": 2 }],
		"of_ann": { "books": [], "booksConnection": { "totalCount": 0 } },
		"of_barn": {
			"host": { "name": "Ann", "email": null },
			"booksIn": [],
			"booksInConnection": { "totalCount": 0, "edges": [] },
		},
	});
	let guest = rentals.ask(anonymous(), query).await;
	assert_eq!(guest, json!({ "data": hidden }));

	// Ben sees the same homes, and his own bookings.
	let ben = rentals.ask(user("ben"), query).await;
	let mut expected = hidden.clone();
	expected["of_barn"]["booksIn"] = json!([{ "guests": 2, "in": { "name": "Ben" } }]);
	expected["of_barn"]["booksInConnection"] =
		json!({ "totalCount": 1, "edges": [{ "guests": 2, "node": { "name": "Ben" } }] });
	assert_eq!(ben, json!({ "data": expected }));

	// Ann sees her home.
	let ann = rentals.ask(user("ann"), query).await;
	assert_eq!(ann["data"]["home"], json!({ "name": "Tent" }));
	assert_eq!(ann["data"]["node"], json!({ "id": "home:3" }));
	assert_eq!(ann["data"]["homesConnection"]["totalCount"], 3);
	assert_eq!(ann["data"]["homesAggregate"], json!([{ "count": 3 }]));
	assert_eq!(ann["data"]["of_barn"]["host"]["email"], "ann@example.com");
	assert_eq!(ann["data"]["of_barn"]["booksInConnection"]["totalCount"], 0);

	let owner = rentals.ask(owner(), query).await;
	assert_eq!(owner["data"]["homesConnection"]["totalCount"], 3);
	assert_eq!(owner["data"]["of_barn"]["booksInConnection"]["totalCount"], 2);
}

#[tokio::test]
async fn an_edge_leads_to_no_hidden_record_and_is_not_counted() {
	let rentals = Rentals::new().await;
	let query = r#"{ user(id: "user:ben") {
		books { id guests }
		booksConnection { totalCount edges { guests node { name } } }
		filtered: booksConnection(filter: { guests: { eq: 1 } }) { totalCount edges { guests } }
	} }"#;
	// Both bookings are Ben's, but he may not see `home:3`, where one of them leads.
	assert_eq!(
		rentals.ask(user("ben"), query).await,
		json!({ "data": { "user": {
			"books": [{ "id": "books:1", "guests": 2 }, { "id": "books:3", "guests": 1 }],
			"booksConnection": {
				"totalCount": 1,
				"edges": [{ "guests": 2, "node": { "name": "Barn" } }],
			},
			"filtered": { "totalCount": 0, "edges": [] },
		} } })
	);
}

#[tokio::test]
async fn nobody_but_an_owner_reads_a_password_on_any_path() {
	let rentals = Rentals::new().await;
	let hash = "hash of b";
	let query = r#"{
		user(id: "user:ben") { name password }
		users { name password }
		usersConnection { edges { node { name password } } }
		booked: user(id: "user:ben") { books { in { password } } }
		eq: users(filter: { password: { eq: "HASH" } }) { name }
		starts: users(filter: { password: { startsWith: "hash" } }) { name }
		regex: users(filter: { password: { regex: ".*" } }) { name }
		not: users(filter: { not: { password: { ne: "HASH" } } }) { name }
		count: usersConnection(filter: { password: { eq: "HASH" } }) { totalCount }
		asc: users(order: { asc: PASSWORD }) { name }
		desc: users(order: { desc: PASSWORD }) { name }
		paged: usersConnection(first: 1, order: { asc: PASSWORD }) { edges { cursor } }
		usersAggregate(groupBy: [PASSWORD]) { count password }
	}"#
	.replace("HASH", hash);
	for session in [user("ben"), user("ann"), anonymous()] {
		let who = format!("{:?}", session.au);
		let answer = rentals.ask(session, &query).await;
		assert!(answer.get("errors").is_none(), "{who}: {answer:#}");
		let data = &answer["data"];
		// Asking for it does not break the rest of the record.
		for user in data["users"].as_array().expect("users") {
			assert!(user["name"].is_string() && user["password"].is_null(), "{who}: {user}");
		}
		for filter in ["eq", "starts", "regex", "not"] {
			assert_eq!(data[filter], json!([]), "{who}: {filter}");
		}
		assert_eq!(data["count"]["totalCount"], 0, "{who}");
		// The order gives nothing away: it is that of the ids, both ways.
		let ascending = &data["asc"];
		assert_eq!(
			ascending,
			&data["users"]
				.as_array()
				.map(|users| {
					users.iter().map(|user| json!({ "name": user["name"] })).collect::<JsonValue>()
				})
				.expect("users"),
			"{who}"
		);
		assert_eq!(ascending, &data["desc"], "{who}");
		let visible = ascending.as_array().map(Vec::len);
		assert_eq!(
			data["usersAggregate"],
			json!([{ "count": visible, "password": null }]),
			"{who}"
		);
		let answer = answer.to_string();
		assert!(!answer.contains(hash), "{who}");
		// Nor does a cursor hold it.
		let cursor = data["paged"]["edges"][0]["cursor"].as_str().expect("a cursor");
		let owned = rentals.ask(super::owner(), &query).await;
		assert_ne!(owned["data"]["paged"]["edges"][0]["cursor"], cursor, "{who}");
	}

	// What a mutation returns, for a user who may write it.
	let query = r#"mutation {
		updateUser(id: "user:ben", data: { password: "new", name: "Benno" }) { name password }
		updateUsers(where: { id: { eq: "user:ben" } }, data: { password: "newer" }) { name password }
	}"#;
	assert_eq!(
		rentals.ask(user("ben"), query).await,
		json!({ "data": {
			"updateUser": { "name": "Benno", "password": null },
			"updateUsers": [{ "name": "Benno", "password": null }],
		} })
	);
	let owned = rentals.ask(owner(), r#"{ user(id: "user:ben") { password } }"#).await;
	assert_eq!(owned["data"]["user"]["password"], "hash of newer");
}

#[tokio::test]
async fn a_write_that_is_not_allowed_is_an_error_and_writes_nothing() {
	let rentals = Rentals::new().await;
	let refusals = [
		// Somebody else's record that is there for them, one that is hidden, and none at all.
		(
			user("ben"),
			r#"mutation { updateHome(id: "home:1", data: { name: "Ben's" }) { id } }"#,
			MISSING,
		),
		(
			user("ben"),
			r#"mutation { updateHome(id: "home:3", data: { name: "Ben's" }) { id } }"#,
			MISSING,
		),
		(
			user("ben"),
			r#"mutation { updateHome(id: "home:9", data: { name: "Ben's" }) { id } }"#,
			MISSING,
		),
		(
			anonymous(),
			r#"mutation { updateHome(id: "home:1", data: { name: "mine" }) { id } }"#,
			MISSING,
		),
		(user("ben"), r#"mutation { deleteHome(id: "home:1") }"#, "You may not delete this record"),
		(anonymous(), r#"mutation { deleteHome(id: "home:1") }"#, "You may not delete this record"),
		(
			user("ben"),
			r#"mutation { createHome(data: { name: "x", host: "user:ann", published: true }) { id } }"#,
			"The record was not created",
		),
		(
			anonymous(),
			r#"mutation { createUser(data: { name: "x", password: "x" }) { id } }"#,
			"The record was not created",
		),
		(
			user("ben"),
			r#"mutation { upsertHome(id: "home:1", data: { name: "x", host: "user:ben", published: true }) { id } }"#,
			"The record was not created or changed",
		),
		// Her own, but the rating is not hers to give.
		(
			user("ann"),
			r#"mutation { updateHome(id: "home:1", data: { name: "x", rating: 1 }) { id } }"#,
			"You may not change `rating`",
		),
		// Her own, but it would not be hers any more.
		(
			user("ann"),
			r#"mutation { updateHome(id: "home:3", data: { host: "user:cleo" }) { id } }"#,
			MISSING,
		),
		(
			user("ben"),
			r#"mutation { upsertHome(id: "home:9", data: { name: "x", host: "user:ann", published: true }) { id } }"#,
			"The record was not created",
		),
		// The first of the two would be allowed.
		(
			user("ben"),
			r#"mutation { createHomes(data: [
				{ name: "mine", host: "user:ben" }, { name: "x", host: "user:ann" }
			]) { id } }"#,
			"The record was not created",
		),
		// A booking in somebody else's name.
		(
			user("ben"),
			r#"mutation { createBooks(data: { in: "user:ann", out: "home:1", guests: 1 }) { id } }"#,
			"The record was not created",
		),
		(
			user("ben"),
			r#"mutation { updateBooks(id: "books:1", data: { guests: 9 }) { id } }"#,
			MISSING,
		),
		(
			user("ben"),
			r#"mutation { upsertBooks(id: "books:1", data: { in: "user:ben", out: "home:1", guests: 9 }) { id } }"#,
			"The record was not created or changed",
		),
	];
	for (session, query, expected) in refusals {
		rentals.refused(session, query, expected).await;
	}
}

#[tokio::test]
async fn a_hidden_record_and_one_that_is_not_there_get_the_same_answer() {
	let rentals = Rentals::new().await;
	for mutation in [
		r#"updateHome(id: "ID", data: { name: "x" }) { id }"#,
		r#"deleteHome(id: "ID")"#,
		r#"upsertHome(id: "ID", data: { name: "x", host: "user:ann", published: true }) { id }"#,
		r#"createHome(data: { id: "ID", name: "x", host: "user:ann" }) { id }"#,
		r#"updateHomes(where: { id: { eq: "ID" } }, data: { name: "x" }) { id }"#,
		r#"deleteHomes(where: { id: { eq: "ID" } })"#,
	] {
		let before = rentals.everything().await;
		let hidden = format!("mutation {{ {} }}", mutation.replace("ID", "home:3"));
		let hidden = rentals.ask(user("ben"), &hidden).await;
		let missing = format!("mutation {{ {} }}", mutation.replace("ID", "home:9"));
		let missing = rentals.ask(user("ben"), &missing).await;
		assert_eq!(hidden, missing, "{mutation}");
		assert_eq!(rentals.everything().await, before, "{mutation}");
	}
	// A delete says that there was nothing.
	let nothing = rentals.ask(user("ben"), r#"mutation { deleteHome(id: "home:3") }"#).await;
	assert_eq!(nothing, json!({ "data": { "deleteHome": null } }));
}

#[tokio::test]
async fn writes_to_many_records_leave_out_those_the_caller_may_not_write() {
	let rentals = Rentals::new().await;
	let update = r#"mutation { updateHomes(data: { published: false }) { id name } }"#;
	assert_eq!(
		rentals.ask(user("ann"), update).await,
		json!({ "data": { "updateHomes": [
			{ "id": "home:1", "name": "Barn" },
			{ "id": "home:3", "name": "Tent" },
		] } })
	);
	let published = "SELECT VALUE id FROM home WHERE published";
	assert_eq!(rentals.database.execute(published).await, json!(["home:2"]));
	// Who may change or delete none of those they see is told so.
	for (mutation, expected) in [
		("mutation { deleteHomes }", "you may not delete"),
		("mutation { updateHomes(data: {}) { id } }", "you may not change"),
	] {
		rentals.refused(anonymous(), mutation, expected).await;
	}
	let delete = "mutation { deleteHomes }";
	assert_eq!(
		rentals.ask(user("ann"), delete).await,
		json!({ "data": { "deleteHomes": ["home:1", "home:3"] } })
	);
	assert_eq!(rentals.database.execute("SELECT VALUE id FROM home").await, json!(["home:2"]));
}

#[tokio::test]
async fn an_answer_shows_what_was_written_as_far_as_the_caller_sees_it() {
	let rentals = Rentals::new().await;
	// Ann may not change the rating, but she sees it.
	let query = r#"mutation { updateHome(id: "home:1", data: { name: "Hut" }) { name rating } }"#;
	assert_eq!(
		rentals.ask(user("ann"), query).await,
		json!({ "data": { "updateHome": { "name": "Hut", "rating": 5 } } })
	);

	// Ben closes a note, and does not see it any more. It was written all the same.
	let query = r#"mutation {
		updateNote(id: "note:1", data: { text: "Bye", is_open: false }) { text }
	}"#;
	assert_eq!(rentals.ask(user("ben"), query).await, json!({ "data": { "updateNote": null } }));
	assert_eq!(rentals.database.execute("RETURN note:1.text").await, json!("Bye"));

	// Everybody may write a letter, and nobody reads one.
	let query = r#"mutation { createLetter(data: { text: "Dear all" }) { id text } }"#;
	assert_eq!(rentals.ask(anonymous(), query).await, json!({ "data": { "createLetter": null } }));
	assert_eq!(
		rentals.database.execute("SELECT VALUE text FROM letter").await,
		json!(["Dear all"])
	);

	// A booking of one's own.
	let query = r#"mutation {
		createBooks(data: { in: "user:ben", out: "home:2", guests: 4 }) { guests in { name } out { name } }
		deleteBooks(id: "books:1")
	}"#;
	assert_eq!(
		rentals.ask(user("ben"), query).await,
		json!({ "data": {
			"createBooks": { "guests": 4, "in": { "name": "Ben" }, "out": { "name": "Loft" } },
			"deleteBooks": "books:1",
		} })
	);
	assert_eq!(rentals.database.execute("RETURN count(SELECT * FROM books)").await, json!(3));
}

#[tokio::test]
async fn a_subscription_tells_nobody_of_a_record_they_may_not_see() {
	let rentals = Rentals::new().await;
	let query = "subscription { homeChanged {
		action deletedId record { name host { name email } } created { name }
	} }";
	let mut subscriptions = Vec::new();
	for session in [owner(), user("ann"), user("ben")] {
		let router = Arc::new(NotificationRouter::new(64));
		let api = rentals.database.api(session).await.with_notifications(Arc::clone(&router));
		let operation = api.prepare(request(query, json!({}))).await.expect("an operation");
		let mut events = operation.respond_in_parts();
		// The live query starts when somebody waits for the first event.
		while !router.has_subscribers() {
			assert!(futures::poll!(events.next()).is_pending());
			tokio::task::yield_now().await;
		}
		subscriptions.push((router, events));
	}
	rentals
		.database
		.execute(
			"UPDATE home:3 SET name = 'Cave'; UPDATE home:1 SET name = 'Hall';
			 DELETE home:3; DELETE home:1;
			 CREATE home:4 SET name = 'Den', host = user:ann;
			 CREATE home:5 SET name = 'Hut', host = user:ann, published = true",
		)
		.await;
	let pause = Duration::from_millis(500);
	while let Ok(Ok(notification)) =
		tokio::time::timeout(pause, rentals.database.notifications.recv()).await
	{
		subscriptions.iter().for_each(|(router, _)| router.dispatch(&notification));
	}
	let mut seen = Vec::new();
	for (_, events) in &mut subscriptions {
		let mut of_one = Vec::new();
		while let Ok(Some(event)) = tokio::time::timeout(pause, events.next()).await {
			let event = json(&event);
			assert!(event.get("errors").is_none(), "{event:#}");
			of_one.push(event["data"]["homeChanged"].clone());
		}
		seen.push(of_one);
	}
	let written = |action: &str, name: &str, email: Option<&str>| {
		let created = if action == "CREATED" {
			json!([{ "name": name }])
		} else {
			json!([])
		};
		json!({
			"action": action,
			"deletedId": null,
			"record": { "name": name, "host": { "name": "Ann", "email": email } },
			"created": created,
		})
	};
	let deleted =
		|id: &str| json!({ "action": "DELETED", "deletedId": id, "record": null, "created": [] });
	let ann = Some("ann@example.com");
	let all = [
		written("UPDATED", "Cave", ann),
		written("UPDATED", "Hall", ann),
		deleted("home:3"),
		deleted("home:1"),
		written("CREATED", "Den", ann),
		written("CREATED", "Hut", ann),
	];
	assert_eq!(seen[0], all, "the owner");
	assert_eq!(seen[1], all, "Ann, whose homes they are");
	let public =
		[written("UPDATED", "Hall", None), deleted("home:1"), written("CREATED", "Hut", None)];
	assert_eq!(seen[2], public, "Ben");
}
