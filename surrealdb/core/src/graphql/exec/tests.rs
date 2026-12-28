//! What a client gets for a request: the parts of a response and when they come, what is refused
//! before anything runs, and whose text a persisted query is.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_graphql::{BatchRequest, Executor, Request, Variables};
use futures::{Stream, StreamExt};
use serde_json::{Value as JsonValue, json};
use tokio::task::JoinHandle;
use web_time::Instant;

use super::{Api, Part, accept_message, finish_message, read_body};
use crate::channel::{self, Receiver};
use crate::dbs::capabilities::{ArbitraryQueryTarget, Targets};
use crate::dbs::{Capabilities, Session};
use crate::graphql::NotificationRouter;
use crate::iam::{Level, Role};
use crate::kvs::{Builder, Datastore};
use crate::types::{PublicNotification, PublicRecordId, PublicValue};

mod closed;
mod paging;
mod permissions;
mod writes;

const SCHEMA: &str = r#"
	DEFINE TABLE city SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON city TYPE string;
	DEFINE FIELD secret ON city TYPE option<string> PERMISSIONS FOR select NONE;

	DEFINE TABLE house SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON house TYPE string;
	DEFINE FIELD city ON house TYPE option<record<city>>;
	DEFINE FIELD owner ON house TYPE option<record<city | person>>;
	DEFINE FIELD built_by ON house TYPE option<record<city>>;
	DEFINE FIELD must_have ON house TYPE record<city>;

	DEFINE TABLE person SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth.id;
	DEFINE FIELD name ON person TYPE string;

	DEFINE TABLE near TYPE RELATION FROM house TO city SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD meters ON near TYPE int;

	DEFINE FUNCTION fn::slow() -> int { sleep(600ms); RETURN 7; } PERMISSIONS FULL;
	DEFINE ACCESS person ON DATABASE TYPE RECORD;
	DEFINE CONFIG GRAPHQL AUTO;

	CREATE city:berlin SET name = 'Berlin', secret = 'x';
	CREATE city:bonn SET name = 'Bonn';
	CREATE person:ann SET name = 'Ann';
	CREATE person:bob SET name = 'Bob';
	CREATE house:1 SET name = 'One', city = city:berlin, owner = city:bonn, must_have = city:bonn;
	CREATE house:2 SET name = 'Two', city = city:bonn, owner = person:ann, must_have = city:bonn;
	RELATE house:1->near->city:berlin SET meters = 10;
	RELATE house:1->near->city:bonn SET meters = 20;
"#;

struct Database {
	datastore: Arc<Datastore>,
	notifications: Receiver<PublicNotification>,
}

impl Database {
	async fn new() -> Self {
		Self::build(Self::builder()).await
	}

	async fn with(capabilities: Capabilities) -> Self {
		Self::build(Self::builder().with_capabilities(capabilities)).await
	}

	fn builder() -> Builder {
		Datastore::builder().with_capabilities(Capabilities::all()).with_auth(true)
	}

	async fn build(builder: Builder) -> Self {
		let (send, notifications) = channel::bounded(1000);
		let datastore =
			builder.with_notify(send).build_with_path("memory").await.expect("datastore");
		let database = Self {
			datastore,
			notifications,
		};
		database.execute("DEFINE NAMESPACE test; DEFINE DATABASE test").await;
		database.execute(SCHEMA).await;
		database
	}

	/// Run SurrealQL as the owner, and give what the last statement says.
	async fn execute(&self, text: &str) -> JsonValue {
		let responses = self.datastore.execute(text, &owner(), None).await.expect("statements");
		let mut last = PublicValue::None;
		for response in responses {
			last = response.result.expect("a statement of the test");
		}
		last.into_json_value()
	}

	async fn api(&self, session: Session) -> Api {
		Api::new(&self.datastore, session).await.expect("an API")
	}
}

fn owner() -> Session {
	Session::owner().with_ns("test").with_db("test")
}

fn person(name: &str) -> Session {
	let id = PublicValue::RecordId(PublicRecordId::new("person", name));
	Session::for_record("test", "test", "person", id)
}

fn anonymous() -> Session {
	Session::default().with_ns("test").with_db("test")
}

fn request(query: &str, variables: JsonValue) -> Request {
	Request::new(query).variables(Variables::from_json(variables))
}

fn json(part: &Part) -> JsonValue {
	serde_json::to_value(part).expect("a part as JSON")
}

/// The answer in parts.
async fn parts(api: &Api, query: &str, variables: JsonValue) -> Vec<JsonValue> {
	match api.prepare(request(query, variables)).await {
		Ok(operation) => {
			operation.respond_in_parts().map(|part| json(&part)).collect::<Vec<_>>().await
		}
		Err(response) => vec![serde_json::to_value(response).expect("a response as JSON")],
	}
}

/// The answer in one response.
async fn answer(api: &Api, query: &str, variables: JsonValue) -> JsonValue {
	let response = match api.prepare(request(query, variables)).await {
		Ok(operation) => operation.respond().await,
		Err(response) => response,
	};
	serde_json::to_value(response).expect("a response as JSON")
}

fn message(answer: &JsonValue) -> &str {
	answer["errors"][0]["message"].as_str().unwrap_or_default()
}

const DEFERRED_CITY: &str = r#"
	query Page { house(id: "house:1") { name ...City @defer(label: "Page$defer$City") } }
	fragment City on House { city { name } }
"#;

#[tokio::test]
async fn a_deferred_fragment_comes_after_the_rest() {
	let api = Database::new().await.api(owner()).await;
	assert_eq!(
		parts(&api, DEFERRED_CITY, json!({})).await,
		[
			json!({
				"data": { "house": { "name": "One" } },
				"extensions": { "is_final": false },
				"hasNext": true,
			}),
			json!({
				"label": "Page$defer$City",
				"path": ["house"],
				"data": { "city": { "name": "Berlin" } },
				"extensions": { "is_final": true },
				"hasNext": false,
			}),
		]
	);
}

#[tokio::test]
async fn a_client_that_reads_one_response_gets_everything_in_it() {
	let api = Database::new().await.api(owner()).await;
	assert_eq!(
		answer(&api, DEFERRED_CITY, json!({})).await,
		json!({
			"data": { "house": { "name": "One", "city": { "name": "Berlin" } } },
			"extensions": { "is_final": true },
		})
	);
}

#[tokio::test]
async fn the_first_part_does_not_wait_for_a_slow_fragment() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"
		query Page { house(id: "house:1") { name } ...Slow @defer(label: "Page$defer$Slow") }
		fragment Slow on Query { fnSlow }
	"#;
	let started = Instant::now();
	let operation = api.prepare(request(query, json!({}))).await.expect("an operation");
	let mut parts = operation.respond_in_parts();

	let first = json(&parts.next().await.expect("the first part"));
	let first_after = started.elapsed();
	assert_eq!(first["data"], json!({ "house": { "name": "One" } }));
	assert!(first_after < Duration::from_millis(500), "the first part came after {first_after:?}");

	let second = json(&parts.next().await.expect("the second part"));
	let second_after = started.elapsed();
	assert_eq!(second["path"], json!([]));
	assert_eq!(second["data"], json!({ "fnSlow": 7 }));
	assert!(second_after >= Duration::from_millis(600), "it came after {second_after:?}");
	assert!(parts.next().await.is_none());
}

/// Towers whose `weight` nobody can compute.
const TOWERS: &str = r#"
	DEFINE TABLE tower SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON tower TYPE string;
	DEFINE FIELD next ON tower TYPE option<record<tower>>;
	DEFINE FIELD letters ON tower TYPE array<string> COMPUTED [name];
	DEFINE FIELD around ON tower TYPE array<record<tower>> COMPUTED [tower:2, tower:1];

	DEFINE TABLE path TYPE RELATION FROM tower TO tower SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD steps ON path TYPE int COMPUTED 40 + 2;

	CREATE tower:1 SET name = 'A', next = tower:2;
	CREATE tower:2 SET name = 'B';
	RELATE tower:1->path->tower:2;
	DEFINE FIELD weight ON tower TYPE int COMPUTED { THROW 'somebody computed it' };
	DEFINE FIELD broken ON path TYPE int COMPUTED { THROW 'somebody computed it' };
"#;

#[tokio::test]
async fn only_the_fragment_that_asks_for_a_computed_column_computes_it() {
	let database = Database::new().await;
	database.execute(TOWERS).await;
	let api = database.api(owner()).await;
	// Every way to a tower.
	let query = r#"
		query Page {
			tower(id: "tower:1") {
				name
				next { name }
				path { out { name } }
				pathConnection { totalCount edges { node { name } } }
				...Weight @defer(label: "Page$defer$Weight")
			}
			node(id: "tower:1") { ... on Tower { name } }
			towers { name }
			towersConnection(first: 1) { totalCount pageInfo { hasNextPage } edges { node { name } } }
		}
		fragment Weight on Tower { weight }
	"#;
	let parts = parts(&api, query, json!({})).await;
	assert_eq!(parts.len(), 2, "{parts:#?}");
	assert!(parts[0].get("errors").is_none(), "{:#}", parts[0]);
	let (a, b) = (json!({ "name": "A" }), json!({ "name": "B" }));
	assert_eq!(
		parts[0]["data"],
		json!({
			"tower": {
				"name": "A",
				"next": b,
				"path": [{ "out": b }],
				"pathConnection": { "totalCount": 1, "edges": [{ "node": b }] },
			},
			"node": a,
			"towers": [a, b],
			"towersConnection": {
				"totalCount": 2,
				"pageInfo": { "hasNextPage": true },
				"edges": [{ "node": a }],
			},
		})
	);

	assert_eq!(parts[1]["data"], json!({ "weight": null }));
	assert_eq!(parts[1]["errors"][0]["path"], json!(["weight"]));
	assert!(message(&parts[1]).contains("somebody computed it"), "{:#}", parts[1]);
}

#[tokio::test]
async fn a_deferred_part_reads_the_computed_columns_it_asks_for() {
	let database = Database::new().await;
	database.execute(TOWERS).await;
	let api = database.api(owner()).await;
	let query = r#"{
		tower(id: "tower:1") {
			id
			next { id ... @defer(label: "a$defer$list") { letters } }
			pathConnection { edges { cursor ... @defer(label: "a$defer$edge") { steps } } }
			... @defer(label: "a$defer$connection") {
				aroundConnection(first: 1) { edges { node { name } } }
			}
		}
	}"#;
	let parts = parts(&api, query, json!({})).await;
	assert_eq!(parts.len(), 4, "{parts:#?}");
	let of = |label: &str| {
		let label = format!("a$defer${label}");
		let part = parts.iter().find(|part| part["label"] == *label).expect("a part");
		assert!(part.get("errors").is_none(), "{part:#?}");
		(part["path"].clone(), part["data"].clone())
	};
	assert_eq!(of("list"), (json!(["tower", "next"]), json!({ "letters": ["B"] })));
	assert_eq!(
		of("edge"),
		(json!(["tower", "pathConnection", "edges", 0]), json!({ "steps": 42 }))
	);
	assert_eq!(
		of("connection"),
		(
			json!(["tower"]),
			json!({ "aroundConnection": { "edges": [{ "node": { "name": "B" } }] } })
		)
	);
}

#[tokio::test]
async fn fragments_that_do_not_depend_on_each_other_run_at_the_same_time() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"{
		... @defer(label: "a$defer$a") { a: fnSlow }
		... @defer(label: "a$defer$b") { b: fnSlow }
		... @defer(label: "a$defer$c") { c: fnSlow }
	}"#;
	let started = Instant::now();
	let parts = parts(&api, query, json!({})).await;
	let took = started.elapsed();
	assert_eq!(parts.len(), 4, "{parts:#?}");
	assert_eq!(parts[0]["data"], json!({}));
	assert!(took < Duration::from_millis(1200), "three times 600ms took {took:?}");
}

#[tokio::test]
async fn each_edge_of_a_connection_gets_its_own_part() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"
		query Page {
			housesConnection(first: 5) {
				edges { node { id ...City @defer(label: "Page$defer$City") } }
				...Count @defer(label: "Page$defer$Count")
			}
		}
		fragment City on House { city { name } }
		fragment Count on HouseConnection { totalCount pageInfo { hasNextPage } }
	"#;
	let parts = parts(&api, query, json!({})).await;
	assert_eq!(
		parts[0]["data"],
		json!({ "housesConnection": { "edges": [
			{ "node": { "id": "house:1" } },
			{ "node": { "id": "house:2" } },
		] } })
	);
	let mut later: Vec<_> = parts[1..]
		.iter()
		.map(|part| json!([part["label"], part["path"], part["data"]]).to_string())
		.collect();
	later.sort();
	assert_eq!(
		later,
		[
			json!([
				"Page$defer$City",
				["housesConnection", "edges", 0, "node"],
				{ "city": { "name": "Berlin" } },
			]),
			json!([
				"Page$defer$City",
				["housesConnection", "edges", 1, "node"],
				{ "city": { "name": "Bonn" } },
			]),
			json!([
				"Page$defer$Count",
				["housesConnection"],
				{ "totalCount": 2, "pageInfo": { "hasNextPage": false } },
			]),
		]
		.map(|part| part.to_string())
	);
	let finals: Vec<_> = parts.iter().map(|part| part["extensions"]["is_final"] == true).collect();
	assert_eq!(finals, [false, false, false, true]);
}

#[tokio::test]
async fn a_fragment_inside_a_deferred_one_comes_after_it() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"
		query Page { house(id: "house:1") { ...Outer @defer(label: "Page$defer$Outer") } }
		fragment Outer on House { ...Inner @defer(label: "Outer$defer$Inner") }
		fragment Inner on House { city { name ... @defer(label: "Inner$defer$Id") { id } } }
	"#;
	let parts = parts(&api, query, json!({})).await;
	let seen: Vec<_> = parts
		.iter()
		.map(|part| json!([part["label"], part["path"], part["data"], part["hasNext"]]))
		.collect();
	assert_eq!(
		seen,
		[
			json!([null, null, { "house": {} }, true]),
			json!(["Page$defer$Outer", ["house"], {}, true]),
			json!(["Outer$defer$Inner", ["house"], { "city": { "name": "Berlin" } }, true]),
			json!(["Inner$defer$Id", ["house", "city"], { "id": "city:berlin" }, false]),
		]
	);
}

#[tokio::test]
async fn a_variable_decides_whether_a_fragment_is_deferred() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"
		query Page($later: Boolean) {
			house(id: "house:1") { name ... @defer(label: "a$defer$b", if: $later) { id } }
		}
	"#;
	assert_eq!(parts(&api, query, json!({ "later": true })).await.len(), 2);
	assert_eq!(parts(&api, query, json!({})).await.len(), 2);
	assert_eq!(
		parts(&api, query, json!({ "later": false })).await,
		[json!({ "data": { "house": { "name": "One", "id": "house:1" } } })]
	);
	let query = query.replace("$later: Boolean", "$later: Boolean = false");
	assert_eq!(parts(&api, &query, json!({})).await.len(), 1);
}

#[tokio::test]
async fn a_fragment_for_nobody_ends_the_answer_without_a_part() {
	let api = Database::new().await.api(owner()).await;
	let end = json!({ "data": null, "extensions": { "is_final": true }, "hasNext": false });
	// The record is there, but is of another type.
	let query = r#"{
		node(id: "house:1") { id ... @defer(label: "a$defer$b") { ... on City { name } } }
		other: node(id: "house:1") { id ... on City { ... @defer(label: "a$defer$c") { name } } }
	}"#;
	let parts_of_other_types = parts(&api, query, json!({})).await;
	assert_eq!(parts_of_other_types.len(), 3, "{parts_of_other_types:#?}");
	assert_eq!(parts_of_other_types[1]["data"], json!({}));
	assert_eq!(parts_of_other_types[2], end);
	// The record is not there, so there is nothing to wait for.
	let query = r#"{ house(id: "house:99") { id ... @defer(label: "a$defer$b") { name } } }"#;
	assert_eq!(
		parts(&api, query, json!({})).await,
		[json!({
			"data": { "house": null },
			"extensions": { "is_final": true },
			"hasNext": false,
		})]
	);
}

#[tokio::test]
async fn an_error_in_a_deferred_part_says_where_it_is_from_there() {
	let database = Database::new().await;
	database.execute("DELETE city:bonn").await;
	let api = database.api(owner()).await;
	let query = r#"{
		houses { name ... @defer(label: "a$defer$b") { must_have { name } city { name } } }
	}"#;
	let parts = parts(&api, query, json!({})).await;
	assert_eq!(parts.len(), 3, "{parts:#?}");
	assert!(parts[0].get("errors").is_none());
	for (index, city) in [(1, json!({ "name": "Berlin" })), (2, json!(null))] {
		let part = &parts[index];
		assert_eq!(part["path"], json!(["houses", index - 1]));
		assert_eq!(part["data"], json!({ "must_have": null, "city": city }));
		assert_eq!(part["errors"][0]["path"], json!(["must_have"]));
	}
	// In one response, the path starts at its root as always.
	let answer = answer(&api, query, json!({})).await;
	assert_eq!(answer["errors"][0]["path"], json!(["houses", 0, "must_have"]));
	assert_eq!(answer["errors"][1]["path"], json!(["houses", 1, "must_have"]));
}

/// Two fragments may ask for the same field. It is asked once, and says once what is wrong.
#[tokio::test]
async fn a_field_that_fails_says_so_once_wherever_it_is_asked_for() {
	let database = Database::new().await;
	database.execute("UPDATE house:1 SET must_have = city:gone").await;
	let api = database.api(owner()).await;
	let query = r#"
		query Page { house(id: "house:1") { ...A ...B ...Later @defer(label: "Page$defer$Later") } }
		fragment A on House { must_have { name } }
		fragment B on House { must_have { id } }
		fragment Later on House { name must_have { name } }
	"#;
	let parts = parts(&api, query, json!({})).await;
	assert_eq!(parts.len(), 2, "{parts:#?}");
	assert_eq!(parts[0]["data"], json!({ "house": { "must_have": null } }));
	assert_eq!(parts[1]["data"], json!({ "name": "One", "must_have": null }));
	for (part, path) in parts.iter().zip([json!(["house", "must_have"]), json!(["must_have"])]) {
		let errors = part["errors"].as_array().expect("errors");
		assert_eq!(errors.len(), 1, "{part:#}");
		assert_eq!(errors[0]["path"], path);
		assert!(message(part).contains("`must_have` links to does not exist"), "{part:#}");
	}
}

#[tokio::test]
async fn a_mutation_with_a_deferred_part_runs_once() {
	let database = Database::new().await;
	let api = database.api(owner()).await;
	let query = r#"
		mutation Add($data: CreateHouseInput!) {
			createHouse(data: $data) { name ...City @defer(label: "Add$defer$City") }
		}
		fragment City on House { id city { name } }
	"#;
	let data = json!({
		"data": { "id": "house:3", "name": "Three", "city": "city:bonn", "must_have": "city:bonn" }
	});
	let parts = parts(&api, query, data).await;
	assert_eq!(parts[0]["data"], json!({ "createHouse": { "name": "Three" } }), "{parts:#?}");
	assert_eq!(parts[1]["data"], json!({ "id": "house:3", "city": { "name": "Bonn" } }));
	assert_eq!(parts.len(), 2);
	assert_eq!(database.execute("RETURN count(SELECT * FROM house)").await, json!(3));

	// One that fails has no parts to follow, and does not run again either.
	let query = r#"mutation {
		deleteHouse(id: "house:1")
		createHouse(data: { id: "house:3", name: "again", must_have: "city:bonn" }) {
			id ... @defer(label: "a$defer$b") { name }
		}
	}"#;
	let failed = self::parts(&api, query, json!({})).await;
	assert_eq!(failed.len(), 1, "{failed:#?}");
	assert_eq!(failed[0]["data"], json!({ "deleteHouse": "house:1", "createHouse": null }));
	assert_eq!(failed[0]["errors"][0]["path"], json!(["createHouse"]));
	assert_eq!(database.execute("RETURN count(SELECT * FROM house)").await, json!(2));
}

#[tokio::test]
async fn permissions_hold_in_a_deferred_part() {
	let database = Database::new().await;
	let query = r#"{
		houses { id ... @defer(label: "a$defer$b") { city { name secret } owner { __typename ... on Node { id } } } }
	}"#;
	let owned = async |session| -> Vec<JsonValue> {
		let api = database.api(session).await;
		let parts = parts(&api, query, json!({})).await;
		assert!(parts.iter().all(|part| part.get("errors").is_none()), "{parts:#?}");
		parts[1..].iter().map(|part| part["data"].clone()).collect()
	};
	let ann = json!({ "__typename": "Person", "id": "person:ann" });
	let bonn = json!({ "__typename": "City", "id": "city:bonn" });
	for (session, secret, of_ann) in [
		(owner(), json!("x"), &ann),
		(person("ann"), json!(null), &ann),
		(person("bob"), json!(null), &JsonValue::Null),
		(anonymous(), json!(null), &JsonValue::Null),
	] {
		assert_eq!(
			owned(session).await,
			[
				json!({ "city": { "name": "Berlin", "secret": secret }, "owner": bonn }),
				json!({ "city": { "name": "Bonn", "secret": null }, "owner": of_ann }),
			]
		);
	}
}

#[tokio::test]
async fn limits_count_what_comes_later() {
	let database = Database::new().await;
	let query =
		r#"{ house(id: "house:1") { id ... @defer(label: "a$defer$b") { city { name } } } }"#;
	database.execute("DEFINE CONFIG OVERWRITE GRAPHQL AUTO DEPTH 2").await;
	let refused = parts(&database.api(owner()).await, query, json!({})).await;
	assert_eq!(refused.len(), 1, "{refused:#?}");
	assert_eq!(refused[0]["data"], json!(null));
	assert!(message(&refused[0]).contains("too deep"), "{refused:#?}");

	database.execute("DEFINE CONFIG OVERWRITE GRAPHQL AUTO COMPLEXITY 3").await;
	let refused = parts(&database.api(owner()).await, query, json!({})).await;
	assert_eq!(refused.len(), 1, "{refused:#?}");
	assert!(message(&refused[0]).contains("too complex"), "{refused:#?}");
}

#[tokio::test]
async fn a_wrong_use_of_defer_is_an_error() {
	let database = Database::new().await;
	let api = database.api(owner()).await;
	let house =
		|defer: &str| format!(r#"{{ house(id: "house:1") {{ id ... {defer} {{ name }} }} }}"#);
	for (query, expected) in [
		(house("@defer(label: 1)"), "The label of \"@defer\" must be a string"),
		(house("@defer(if: \"yes\")"), "The argument \"if\" of \"@defer\" must be a boolean"),
		(house("@defer(when: 1)"), "Unknown argument \"when\" on directive \"@defer\""),
		(house("@defer @defer"), "\"@defer\" can only be used once"),
		(r#"{ house(id: "house:1") @defer { id } }"#.to_owned(), "defer"),
		(
			r#"mutation { ... @defer { deleteHouse(id: "house:1") } }"#.to_owned(),
			"\"@defer\" cannot be used at the root of a mutation",
		),
		(
			"mutation { ...M } fragment M on Mutation { ... @defer { deleteHouses { id } } }"
				.to_owned(),
			"\"@defer\" cannot be used at the root of a mutation",
		),
	] {
		let refused = parts(&api, &query, json!({})).await;
		assert!(message(&refused[0]).contains(expected), "{query}: {refused:#?}");
		assert_eq!(refused[0]["data"], json!(null));
	}
	assert_eq!(database.execute("RETURN count(SELECT * FROM house)").await, json!(2));
}

/// Wait for the next part of a subscription.
async fn next(events: &mut (impl Stream<Item = Part> + Unpin)) -> JsonValue {
	let part = tokio::time::timeout(Duration::from_secs(10), events.next()).await;
	json(&part.expect("an event in time").expect("an event"))
}

/// Pass on what changes in `database` to the subscriptions, until the task is aborted.
fn dispatch(database: &Database, router: &Arc<NotificationRouter>) -> JoinHandle<()> {
	let notifications = database.notifications.clone();
	let router = Arc::clone(router);
	tokio::spawn(async move {
		while let Ok(notification) = notifications.recv().await {
			router.dispatch(&notification);
		}
	})
}

/// Make a change as soon as a new subscription listens, and wait for its first part. The live query
/// of a subscription starts when somebody waits for an event.
async fn first(
	events: &mut (impl Stream<Item = Part> + Unpin),
	router: &NotificationRouter,
	change: impl Future<Output = ()>,
) -> JsonValue {
	let part = next(events);
	tokio::pin!(part);
	while !router.has_subscribers() {
		assert!(futures::poll!(part.as_mut()).is_pending());
		tokio::task::yield_now().await;
	}
	change.await;
	part.await
}

#[tokio::test]
async fn an_event_of_a_subscription_has_its_deferred_part_before_the_next_event() {
	let database = Database::new().await;
	let router = Arc::new(NotificationRouter::new(16));
	let dispatching = dispatch(&database, &router);
	let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
	let query = r#"
		subscription Changes {
			change: houseChanged {
				action
				record { name ...City @defer(label: "Changes$defer$City") }
			}
		}
		fragment City on House { city { name } must_have { name } }
	"#;
	let mut events = api.prepare(request(query, json!({}))).await.expect("it").respond_in_parts();
	let change = async {
		database.execute("UPDATE house:1 SET name = 'Uno'; UPDATE house:2 SET name = 'Due'").await;
	};
	let mut seen = vec![first(&mut events, &router, change).await];
	for _ in 0..3 {
		seen.push(next(&mut events).await);
	}
	let house =
		|name: &str| json!({ "change": { "action": "UPDATED", "record": { "name": name } } });
	let seen: Vec<_> = seen
		.iter()
		.map(|part| json!([part["path"], part["data"], part["hasNext"], part["extensions"]]))
		.collect();
	let not_final = json!({ "is_final": false });
	assert_eq!(
		seen,
		[
			json!([null, house("Uno"), true, not_final]),
			json!([
				["change", "record"],
				{ "city": { "name": "Berlin" }, "must_have": { "name": "Bonn" } },
				false,
				not_final,
			]),
			json!([null, house("Due"), true, not_final]),
			json!([
				["change", "record"],
				{ "city": { "name": "Bonn" }, "must_have": { "name": "Bonn" } },
				false,
				not_final,
			]),
		]
	);

	// An error in one event is a part of it, and does not end the subscription.
	database.execute("DELETE city:bonn; UPDATE house:1 SET name = 'Eins'").await;
	assert_eq!(next(&mut events).await["data"], house("Eins"));
	let failed = next(&mut events).await;
	assert_eq!(failed["errors"][0]["path"], json!(["must_have"]), "{failed:#?}");
	database.execute("UPDATE house:1 SET name = 'Ein'").await;
	assert_eq!(next(&mut events).await["data"], house("Ein"));
	drop(events);
	dispatching.abort();
}

#[tokio::test]
async fn an_error_in_an_event_has_a_path_and_does_not_end_the_subscription() {
	let database = Database::new().await;
	database.execute("DELETE city:bonn").await;
	let router = Arc::new(NotificationRouter::new(16));
	let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
	let query =
		"subscription { ...Root } fragment Root on Subscription { house { must_have { id } } }";
	let mut events = api.prepare(request(query, json!({}))).await.expect("it").respond_in_parts();
	let change = async {
		database.execute("UPDATE house:1 SET name = 'Uno'; UPDATE house:1 SET name = 'Due'").await;
		for _ in 0..2 {
			router.dispatch(&database.notifications.recv().await.expect("a notification"));
		}
	};
	for event in [first(&mut events, &router, change).await, next(&mut events).await] {
		assert_eq!(event["data"], json!({ "house": { "must_have": null } }));
		assert_eq!(event["errors"][0]["path"], json!(["house", "must_have"]));
		assert!(event.get("hasNext").is_none());
	}
}

/// The library asks an object for its fields also when there is none.
#[tokio::test]
async fn a_record_that_was_deleted_is_null_and_no_error() {
	let database = Database::new().await;
	for (query, key) in [
		("subscription { house { name must_have { name } } }", "house"),
		("subscription { it: house { name } }", "it"),
		("subscription { house { ...House } } fragment House on House { name }", "house"),
		(
			"subscription { ...Root } fragment Root on Subscription { it: house { ...House } }
			 fragment House on House { ... on Node { id } name must_have { ... { name } } }",
			"it",
		),
	] {
		let before = "UPSERT house:3 SET name = 'Three', must_have = city:bonn;
			UPDATE house:1 SET name = 'One'";
		database.execute(before).await;
		let router = Arc::new(NotificationRouter::new(16));
		let dispatching = dispatch(&database, &router);
		let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
		let operation = api.prepare(request(query, json!({}))).await.expect("a subscription");
		let mut events = operation.respond_in_parts();
		let changes = async {
			let changes = "DELETE house:3; UPDATE house:1 SET name = 'Uno';
				DELETE house:none; CREATE house:3 SET name = 'Tre', must_have = city:bonn";
			database.execute(changes).await;
		};
		let event = first(&mut events, &router, changes).await;
		assert_eq!(event, json!({ "data": { key: null } }), "{query}");
		// The same field has a record in the next event.
		for name in ["Uno", "Tre"] {
			let event = next(&mut events).await;
			assert!(event.get("errors").is_none(), "{query}: {event:#}");
			assert_eq!(event["data"][key]["name"], name, "{query}");
		}
		dispatching.abort();
	}
}

#[tokio::test]
async fn a_deferred_fragment_is_not_sent_for_a_record_that_was_deleted() {
	let database = Database::new().await;
	let router = Arc::new(NotificationRouter::new(16));
	let dispatching = dispatch(&database, &router);
	let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
	let query = r#"
		subscription Houses { house { name ...City @defer(label: "Houses$defer$City") } }
		fragment City on House { city { name } }
	"#;
	let operation = api.prepare(request(query, json!({}))).await.expect("a subscription");
	let mut events = operation.respond_in_parts();
	let changes = async {
		database.execute("DELETE house:2; UPDATE house:1 SET name = 'Uno'").await;
	};
	let deleted = first(&mut events, &router, changes).await;
	let extensions = json!({ "is_final": false });
	assert_eq!(
		deleted,
		json!({ "data": { "house": null }, "hasNext": false, "extensions": extensions })
	);
	let updated = next(&mut events).await;
	assert_eq!(updated["data"], json!({ "house": { "name": "Uno" } }));
	assert_eq!(updated["hasNext"], true);
	let deferred = next(&mut events).await;
	assert_eq!(deferred["data"], json!({ "city": { "name": "Berlin" } }), "{deferred:#}");
	dispatching.abort();
}

#[tokio::test]
async fn a_subscription_takes_the_filters_of_a_list() {
	let database = Database::new().await;
	// Only the first house is near a city, and only the first one is in Berlin.
	for filter in [
		r#"{ name: { eq: "One" } }"#,
		r#"{ id: { eq: "house:1" } }"#,
		r#"{ city: { name: { eq: "Berlin" } } }"#,
		r#"{ city: { id: { eq: "city:berlin" } } }"#,
		r#"{ near: { count: { gt: 0 } } }"#,
		r#"{ not: { near: { count: { eq: 0 } } } }"#,
	] {
		let router = Arc::new(NotificationRouter::new(16));
		let dispatching = dispatch(&database, &router);
		let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
		let query = format!("subscription {{ house(filter: {filter}) {{ name }} }}");
		let operation = api.prepare(request(&query, json!({}))).await.expect("it");
		let mut events = operation.respond_in_parts();
		// An update that changes nothing would be no event.
		let change = async {
			let toggle = "SET owner = IF owner { NONE } ELSE { city:bonn }";
			database.execute(&format!("UPDATE house:2 {toggle}; UPDATE house:1 {toggle}")).await;
		};
		let event = first(&mut events, &router, change).await;
		assert_eq!(event, json!({ "data": { "house": { "name": "One" } } }), "{filter}");
		dispatching.abort();
	}
}

/// The database keeps a live query as a text and reads it back for each change. When it cannot,
/// nobody gets to know why there are no events.
#[tokio::test]
async fn a_subscription_with_a_filter_that_is_too_long_is_an_error() {
	let database = Database::new().await;
	let query =
		"subscription Changes($filter: HouseFilterInput) { house(filter: $filter) { name } }";
	let conditions: Vec<_> = (1..=1000).map(|key| json!({ "id": { "eq": key } })).collect();
	let mut filter = json!({ "or": conditions });
	for (nested, is_too_long) in [(0, false), (40, true)] {
		for _ in 0..nested {
			filter = json!({ "not": filter });
		}
		let router = Arc::new(NotificationRouter::new(16));
		let dispatching = dispatch(&database, &router);
		let api = database.api(owner()).await.with_notifications(Arc::clone(&router));
		let request = request(query, json!({ "filter": filter }));
		let operation = api.prepare(request).await.expect("it");
		let mut events = operation.respond_in_parts();
		if is_too_long {
			let refused = next(&mut events).await;
			let expected = "The filter is too long for a subscription";
			assert!(message(&refused).ends_with(expected), "{refused:#}");
		} else {
			let change = async {
				let toggle = "SET owner = IF owner { NONE } ELSE { city:bonn }";
				database.execute(&format!("UPDATE house:1 {toggle}")).await;
			};
			let event = first(&mut events, &router, change).await;
			assert_eq!(event, json!({ "data": { "house": { "name": "One" } } }));
		}
		dispatching.abort();
	}
}

#[tokio::test]
async fn a_fragment_on_a_union_is_not_forgotten() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"
		query Page { houses { name owner { ...Owner } } }
		fragment Owner on CityOrPerson {
			__typename
			... on City { city: name }
			... on Node { id }
			...Named
			... on CityOrPerson { ... on Person { person: name } }
		}
		fragment Named on Person { name }
	"#;
	let expected = json!({ "houses": [
		{
			"name": "One",
			"owner": { "__typename": "City", "city": "Bonn", "id": "city:bonn" },
		},
		{
			"name": "Two",
			"owner": { "__typename": "Person", "id": "person:ann", "name": "Ann", "person": "Ann" },
		},
	] });
	let whole = answer(&api, query, json!({})).await;
	assert_eq!(whole, json!({ "data": expected }));

	// Also when it comes later, and where the type of the field is wider than the union.
	let later = "... on Node { id } ...Owner @defer(label: \"a$defer$b\") }";
	let deferred = query.replace("...Owner }", later);
	let parts = parts(&api, &deferred, json!({})).await;
	assert_eq!(parts[0]["data"]["houses"][0]["owner"], json!({ "id": "city:bonn" }), "{parts:#?}");
	let mut later: Vec<_> = parts[1..].iter().map(|part| part["data"].clone()).collect();
	later.sort_by_key(JsonValue::to_string);
	assert_eq!(
		later,
		[expected["houses"][0]["owner"].clone(), expected["houses"][1]["owner"].clone()]
	);
	let query = r#"{ node(id: "city:bonn") { ... on CityOrPerson { ... on City { name } } } }"#;
	assert_eq!(
		answer(&api, query, json!({})).await,
		json!({ "data": { "node": { "name": "Bonn" } } })
	);

	// What is wrong with a fragment is still said.
	let query = r#"{ houses { owner { ... on CityOrPerson { name } } } }"#;
	assert!(message(&answer(&api, query, json!({})).await).contains("name"));
	let query = r#"{ houses { owner { ... on CityOrPerson { ... on House { name } } } } }"#;
	assert!(message(&answer(&api, query, json!({})).await).contains("can never be of type"));
}

/// `@include` can leave nothing of what a client asks about an object, and a fragment can be for
/// objects of another type. The object is there all the same.
#[tokio::test]
async fn an_object_of_which_nothing_is_asked_is_empty_and_not_null() {
	let database = Database::new().await;
	let api = database.api(owner()).await;
	let nothing_more = || json!({ "more": false });
	let query = r#"
		query Page($more: Boolean!) {
			house(id: 1) { name @include(if: $more) }
			other: node(id: "house:1") { ... on City { name } }
			missing: node(id: "house:3") { ... on City { name } }
			houses { city { ...City @include(if: $more) } }
		}
		fragment City on City { name }
	"#;
	let expected = json!({
		"house": {},
		"other": {},
		"missing": null,
		"houses": [{ "city": {} }, { "city": {} }],
	});
	assert_eq!(answer(&api, query, nothing_more()).await, json!({ "data": expected }));

	// Relay takes a null for the whole answer as a failure.
	let query = "query Page($more: Boolean!) { houses @include(if: $more) { name } }";
	assert_eq!(answer(&api, query, nothing_more()).await, json!({ "data": {} }));

	let query = r#"
		query Page($more: Boolean!) {
			house(id: 1) { ... @defer(label: "a$defer$b") { city { name @include(if: $more) } } }
		}
	"#;
	let parts = parts(&api, query, nothing_more()).await;
	assert_eq!(parts[0]["data"], json!({ "house": {} }));
	assert_eq!(parts[1]["data"], json!({ "city": {} }));

	let router = Arc::new(NotificationRouter::new(16));
	let dispatching = dispatch(&database, &router);
	let api = api.with_notifications(Arc::clone(&router));
	let query = r#"
		subscription Changes($more: Boolean!) {
			houseChanged { action record { name @include(if: $more) } }
		}
	"#;
	let operation = api.prepare(request(query, nothing_more())).await.expect("a subscription");
	let mut events = operation.respond_in_parts();
	let change = async {
		database.execute("UPDATE house:1 SET name = 'Uno'").await;
	};
	let event = first(&mut events, &router, change).await;
	let expected = json!({ "houseChanged": { "action": "UPDATED", "record": {} } });
	assert_eq!(event, json!({ "data": expected }));
	dispatching.abort();
}

#[tokio::test]
async fn a_short_text_cannot_stand_for_endless_work() {
	let api = Database::new().await.api(owner()).await;
	let started = Instant::now();
	let mut bomb = "{ ...F0 }".to_owned();
	for index in 0..40 {
		bomb +=
			&format!(" fragment F{index} on Query {{ ...F{next} ...F{next} }}", next = index + 1);
	}
	bomb += " fragment F40 on Query { __typename }";
	assert_eq!(message(&answer(&api, &bomb, json!({})).await), "The operation is too long");
	let endless = "{ ...F } fragment F on Query { ...F }";
	let answered = answer(&api, endless, json!({})).await;
	assert_eq!(message(&answered), "The operation is nested too deeply");
	assert!(started.elapsed() < Duration::from_secs(5));
}

/// The parser calls itself for every bracket that is open. When it runs out of stack, nothing
/// survives.
#[tokio::test]
async fn a_text_with_too_many_open_brackets_is_refused_before_it_is_read() {
	let database = Database::new().await;
	database.execute(PERSISTED).await;
	let api = database.api(owner()).await;
	for times in [129, 100_000] {
		let nested = |open: &str, close: &str| open.repeat(times) + &close.repeat(times);
		let (list, open) = (nested("[", "]"), "[".repeat(times));
		for query in [
			format!("{{ houses(filter: {{ name: {{ in: {list} }} }}) {{ id }} }}"),
			format!("{{ houses(filter: {}) {{ id }} }}", nested("{ not: ", "}")),
			format!("{{ houses(filter: {}) {{ id }} }}", nested("{ and: [", "] }")),
			format!("{{ __typename @skip(if: {list}) }}"),
			format!("query Page($list: Boolean = {list}) {{ __typename @skip(if: $list) }}"),
			format!(
				"query Page($list: {}) {{ __typename }}",
				nested("[", "]").replace("[]", "[Int]")
			),
			format!("mutation {{ createHouse(data: {}) {{ id }} }}", nested("{ city: ", "}")),
			nested("{ house", "}"),
			nested("{ ... ", "}"),
			nested("(", ")"),
			// None of them is closed.
			open.clone(),
			format!("{{ houses(filter: {}", "{ not: ".repeat(times)),
			// What stands in front of them is no string, or one that is over.
			format!("{{ houses(limit: \"\"\" \"a\", start: {open}"),
			format!("{{ houses(limit: \"a\n\", start: {open}"),
			format!("{{ houses(limit: \"\\\\\", start: {open}"),
			format!("{{ houses(limit: \"\"\"\\\\\"\"\", start: {open}"),
			format!("{{ houses(limit: \"\", start: {open} \""),
			format!("{{ houses(limit: \"# {open} \", start: {open}"),
			format!("{{ # \"\r houses(limit: {open} \""),
		] {
			let answer = answer(&api, &query, json!({})).await;
			let start: String = query.chars().take(60).collect();
			assert_eq!(message(&answer), "The operation is nested too deeply", "{times}: {start}");
			assert_eq!(answer["data"], json!(null), "{times}: {start}");
		}

		// Whoever may write the text of a persisted query cannot end the server with it either.
		let text = format!("{{ houses(filter: {}) {{ id }} }}", nested("{ not: ", "}"));
		database.execute(&format!("UPSERT graphql_query:deep SET text = '{text}'")).await;
		let answer = send(&api, json!({ "id": "deep" })).await;
		assert_eq!(message(&answer), "The operation is nested too deeply");
	}
}

/// `async_graphql` looks for the type to check the default value, and panics when there is none.
#[tokio::test]
async fn a_variable_of_an_unknown_type_is_an_error() {
	let api = Database::new().await.api(owner()).await;
	for ty in ["Nope", "Nope!", "[Nope]", "[Nope!]!", "[[Nope!]!]!"] {
		for default in ["", "= 1", "= [1]", "= [[1]]", "= {}", "= null"] {
			for query in [
				format!("query Page($a: {ty} {default}) {{ __typename }}"),
				format!("query Page($a: {ty} {default}) {{ __typename @skip(if: $a) }}"),
				format!(
					"query Page {{ id: __typename }} query B($a: {ty} {default}) {{ __typename }}"
				),
			] {
				let request = request(&query, json!({ "a": true })).operation_name("Page");
				let answer = serde_json::to_value(api.execute(request).await).expect("JSON");
				assert_eq!(message(&answer), "Unknown type \"Nope\"", "{query}");
			}
		}
	}
}

/// What is nested in the variables, and in the texts that name records and values, has an end as
/// well.
#[tokio::test]
async fn deeply_nested_values_do_not_end_the_server() {
	let api = Database::new().await.api(owner()).await;
	let nested = |open: &str, inner: &str, close: &str| {
		open.repeat(100_000) + inner + &close.repeat(100_000)
	};
	let body = format!(
		r#"{{ "query": "{{ __typename }}", "variables": {{ "filter": {} }} }}"#,
		nested(r#"{ "not": "#, "{}", "}")
	);
	assert!(read_body(body.as_bytes()).is_err());

	let query = "query Page($id: ID!, $after: String) {
		house(id: $id) { name }
		node(id: $id) { id }
		housesConnection(after: $after) { totalCount }
	}";
	for text in [nested("[", "", "]"), nested("{ a: ", "1", "}"), nested("(", "1", ")")] {
		use base64::Engine;
		let cursor = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&text);
		for id in [text.clone(), format!("house:{text}")] {
			let answer = answer(&api, query, json!({ "id": id, "after": cursor })).await;
			assert_eq!(answer["data"]["house"], json!(null));
			assert_eq!(answer["data"]["node"], json!(null));
			assert_eq!(answer["data"]["housesConnection"], json!(null));
		}
	}

	// The deepest filter both can bring.
	let filter =
		|times: usize, inner: JsonValue| (0..times).fold(inner, |inner, _| json!({ "not": inner }));
	let variables = json!({ "filter": filter(120, json!({ "name": { "eq": "One" } })) });
	let query = format!(
		"query Page($filter: HouseFilterInput) {{ houses(filter: {}$filter{}) {{ name }} }}",
		"{ not: ".repeat(120),
		"}".repeat(120)
	);
	let answer = answer(&api, &query, variables).await;
	assert!(message(&answer).contains("excessive computation depth"), "{answer:#}");
}

/// Only brackets that are open at the same time count, and none of those that are text.
#[tokio::test]
async fn a_long_text_with_few_open_brackets_is_read() {
	let api = Database::new().await.api(owner()).await;
	let brackets = "[{(".repeat(1000);
	let names = r#""One", "#.repeat(50_000);
	let more: String =
		(0..300).map(|index| format!("f{index}: house(id: 1) {{ name }} ")).collect();
	let nested = "{ not: ".repeat(100) + r#"{ name: { eq: "One" } }"# + &"}".repeat(100);
	for query in [
		format!("{{ houses(filter: {{ name: {{ in: [{names}] }} }}) {{ name }} }}"),
		format!("{{ houses(limit: 1) {{ name }} {more} }}"),
		format!("{{ houses(filter: {nested}) {{ name }} }}"),
		format!("{{ # \" {brackets}\n houses(limit: 1) {{ name }} # {brackets} \r }}"),
		format!(
			r#"{{ houses(filter: {{ not: {{ name: {{ in: ["Two", "{brackets}"] }} }} }}) {{ name }} }}"#
		),
		format!(
			r#"{{ houses(filter: {{ not: {{ name: {{ in: ["Two", "\\\" # {brackets} \u005b \\"] }} }} }}) {{ name }} }}"#
		),
		format!(
			r#"{{ houses(filter: {{ not: {{ name: {{ in: ["Two", """ " \""" {brackets}
				# \""" , """, "", """"""] }} }} }}) {{ name }} }}"#
		),
	] {
		let answer = answer(&api, &query, json!({})).await;
		let start: String = query.chars().take(60).collect();
		assert!(answer.get("errors").is_none(), "{start}: {:#}", answer["errors"]);
		assert_eq!(answer["data"]["houses"], json!([{ "name": "One" }]), "{start}");
	}
}

/// A long chain of conditions overflows the stack of the engine, which nothing survives. A filter
/// comes in a variable, so a persisted query is no protection from one.
#[tokio::test]
async fn a_filter_has_only_so_many_conditions() {
	let api = Database::new().await.api(owner()).await;
	let query = "query Page($filter: HouseFilterInput) { houses(filter: $filter) { name } }";
	let conditions = |count: usize, operator: &str| -> Vec<JsonValue> {
		(2..count + 2).map(|key| json!({ "id": { operator: key } })).collect()
	};
	let ids: Vec<_> = (0..400).collect();
	let far = json!({ "near": { "count": { "eq": 0 } } });
	for (filter, expected) in [
		(json!({ "or": conditions(1000, "eq") }), Ok("Two")),
		(json!({ "and": conditions(1000, "ne") }), Ok("One")),
		(json!({ "or": conditions(1001, "eq") }), Err(1001)),
		(json!({ "not": { "and": conditions(50_000, "ne") } }), Err(50_000)),
		// What is in two lists counts together, and so does what is in one of ids.
		(json!({ "or": conditions(600, "eq"), "and": conditions(401, "ne") }), Err(1001)),
		(json!({ "or": [{ "id": { "in": ids } }, { "id": { "in": ids } }] }), Ok("One, Two")),
		(json!({ "or": vec![json!({ "id": { "in": ids } }); 3] }), Err(1200)),
		// The count of a relation is a query of its own.
		(json!({ "or": vec![far.clone(); 50] }), Ok("Two")),
		(json!({ "or": vec![far; 50], "and": conditions(1, "ne") }), Err(1001)),
	] {
		let answer = answer(&api, query, json!({ "filter": filter })).await;
		match expected {
			Ok(names) => {
				let houses = answer["data"]["houses"].as_array().expect("the houses");
				let seen: Vec<_> = houses.iter().filter_map(|it| it["name"].as_str()).collect();
				assert_eq!(seen.join(", "), names);
			}
			Err(count) => {
				let expected = format!(
					"A filter has at most 1000 conditions, and this one has {count}. Each id of \
					 an `in` is one, and the count of a relation is 20"
				);
				assert_eq!(message(&answer), format!("Error resolving request: {expected}"));
			}
		}
	}
}

#[tokio::test]
async fn a_variable_that_is_not_sent_has_its_default_everywhere() {
	let api = Database::new().await.api(owner()).await;
	let query = r#"
		query Page($id: ID!, $with: Boolean = false, $without: Boolean = true) {
			house(id: $id) { name id @include(if: $with) city @skip(if: $without) { name } }
		}
	"#;
	let id = json!({ "id": "house:1" });
	assert_eq!(answer(&api, query, id).await, json!({ "data": { "house": { "name": "One" } } }));
	for (variables, expected) in [
		(json!({}), "Variable \"$id\" of type \"ID!\" was not provided"),
		(json!({ "id": null }), "Variable \"$id\" of type \"ID!\" must not be null"),
	] {
		let refused = answer(&api, query, variables).await;
		assert_eq!(message(&refused), expected);
		assert_eq!(refused["data"], json!(null));
	}
}

/// GraphQL has no sets, and reads one value where a list is expected as a list of that value.
#[tokio::test]
async fn a_set_is_written_as_a_list_and_one_value_may_stand_for_it() {
	let database = Database::new().await;
	database
		.execute(
			"DEFINE TABLE odd SCHEMAFULL PERMISSIONS FULL;
			 DEFINE FIELD texts ON odd TYPE array<string> DEFAULT [];
			 DEFINE FIELD more_texts ON odd TYPE option<array<string>>;
			 DEFINE FIELD numbers ON odd TYPE set<int> DEFAULT {,};
			 DEFINE FIELD more_numbers ON odd TYPE option<set<int>>;
			 DEFINE FIELD days ON odd TYPE option<set<datetime>>;
			 DEFINE FIELD either ON odd TYPE option<string | array<string>>;",
		)
		.await;
	let api = database.api(owner()).await;
	let (texts, numbers) = (json!(["a"]), json!([1, 2]));
	let day = json!(["2026-01-01T00:00:00+00:00"]);
	for (name, given, written) in [
		("texts", r#""a""#, &texts),
		("more_texts", r#"["a"]"#, &texts),
		("more_texts", r#""a""#, &texts),
		("numbers", "[2, 1, 2]", &numbers),
		("numbers", "2", &json!([2])),
		("more_numbers", "[2, 1, 2]", &numbers),
		("more_numbers", "2", &json!([2])),
		("days", r#"["2026-01-01T00:00:00Z"]"#, &day),
		("days", r#""2026-01-01T00:00:00Z""#, &day),
		("either", r#""a""#, &json!("a")),
		("either", r#"["a"]"#, &texts),
	] {
		let query = format!("mutation {{ createOdd(data: {{ {name}: {given} }}) {{ {name} }} }}");
		let written = json!({ "data": { "createOdd": { name: written } } });
		assert_eq!(answer(&api, &query, json!({})).await, written, "{name}: {given}");
	}
}

#[tokio::test]
async fn a_request_names_its_operation() {
	let api = Database::new().await.api(owner()).await;
	let two = "query A { a: __typename } query B { b: __typename }";
	let named = |name: &str| Request::new(two).operation_name(name);
	let run = async |request: Request| -> JsonValue {
		let response = match api.prepare(request).await {
			Ok(operation) => operation.respond().await,
			Err(response) => response,
		};
		serde_json::to_value(response).expect("JSON")
	};
	assert_eq!(run(named("B")).await, json!({ "data": { "b": "Query" } }));
	assert_eq!(message(&run(named("C")).await), "Unknown operation named \"C\"");
	assert!(message(&run(Request::new(two)).await).contains("must name one of its operations"));
	assert_eq!(
		run(Request::new("query A { a: __typename }")).await,
		json!({ "data": { "a": "Query" } })
	);
}

/// Send a request as JSON, as a client does.
async fn send(api: &Api, body: JsonValue) -> JsonValue {
	use async_graphql::{BatchRequest, Executor};
	let request = match read_body(body.to_string().as_bytes()).expect("a request") {
		BatchRequest::Single(request) => request,
		BatchRequest::Batch(_) => panic!("one request was sent"),
	};
	serde_json::to_value(api.execute(request).await).expect("JSON")
}

/// Its requests run at the same time, so one of a few hundred bytes would be a lot of work.
#[test]
fn a_batch_has_only_so_many_requests() {
	let batch = |request: JsonValue, count| JsonValue::Array(vec![request; count]).to_string();
	let ten = read_body(batch(json!({ "documentId": "me" }), 10).as_bytes()).expect("a batch");
	assert!(matches!(ten, BatchRequest::Batch(requests) if requests.len() == 10));
	for request in [json!({ "documentId": "me" }), json!({}), json!(1)] {
		for count in [11, 100_000] {
			let refused = read_body(batch(request.clone(), count).as_bytes());
			let error = refused.expect_err("a batch that is too long").to_string();
			assert!(error.contains("at most 10 requests"), "{count} times {request}: {error}");
		}
	}
}

#[tokio::test]
async fn a_connection_runs_only_so_many_operations_at_once() {
	let database = Database::new().await;
	let connect = async || {
		let router = Arc::new(NotificationRouter::new(16));
		database.api(owner()).await.with_notifications(router)
	};
	let start = |api: &Api, query: &str| api.execute_stream(request(query, json!({})), None);
	let ask = async |api: &Api| {
		let answers: Vec<_> = start(api, "{ house(id: \"house:1\") { name } }").collect().await;
		assert_eq!(answers.len(), 1);
		serde_json::to_value(&answers[0]).expect("a response as JSON")
	};
	let one = connect().await;
	let mut running: Vec<_> =
		(0..100).map(|_| start(&one, "subscription { houseChanged { action } }")).collect();

	let refused = ask(&one).await;
	assert!(message(&refused).contains("at most 100 operations"), "{refused:#}");
	// Another connection has nothing to do with it.
	let answered = json!({ "data": { "house": { "name": "One" } } });
	assert_eq!(ask(&connect().await).await, answered);

	// There is room as soon as one is over, whether it has ended or was given up.
	running.pop();
	for _ in 0..3 {
		assert_eq!(ask(&one).await, answered);
	}
	running.push(start(&one, "{ houses { name } }"));
	assert!(message(&ask(&one).await).contains("at most 100 operations"));
}

/// `call` in a filter takes a function by its name, so the schema does not say which there are.
#[tokio::test]
async fn a_filter_calls_only_the_functions_the_config_allows() {
	let database = Database::new().await;
	database
		.execute(
			"DEFINE FUNCTION fn::open($name: string) { RETURN string::len($name) } PERMISSIONS FULL;
			 DEFINE FUNCTION fn::far::open($name: string) { RETURN 3 } PERMISSIONS FULL;
			 DEFINE FUNCTION fn::closed($name: string) { RETURN string::len($name) } PERMISSIONS FULL",
		)
		.await;
	let own = ["fn::open", "fn::far::open"];
	let built_in = ["string::len"];
	// `fn::gone` is in the config, and nobody has defined it.
	let hidden = ["fn::closed", "fn::gone", "fn::none"];
	for (config, allowed, refused) in [
		("AUTO", [&own[..], &built_in, &["fn::closed"]].concat(), vec!["fn::gone", "fn::none"]),
		(
			"INCLUDE fn::open, fn::far::open, fn::gone",
			own.to_vec(),
			[&hidden[..], &built_in, &["string::none", "fn::", "open", ""]].concat(),
		),
		("EXCLUDE fn::closed, fn::gone", [&own[..], &built_in].concat(), hidden.to_vec()),
	] {
		let define = format!("DEFINE CONFIG OVERWRITE GRAPHQL TABLES AUTO FUNCTIONS {config}");
		database.execute(&define).await;
		let api = database.api(anonymous()).await;
		let call = async |name: &str| {
			let query =
				"query($call: CallInput) { houses(where: { name: { call: $call } }) { name } }";
			let call = json!({ "call": { "fn": name, "op": "EQ", "value": 3 } });
			answer(&api, query, call).await
		};
		for name in allowed {
			assert_eq!(
				call(name).await,
				json!({ "data": { "houses": [{ "name": "One" }, { "name": "Two" }] } }),
				"{name} with {config}"
			);
		}
		// One that is not to be called reads like one that is not there.
		let mut texts = HashSet::new();
		for name in refused {
			let answer = call(name).await;
			let text = message(&answer);
			assert!(!text.is_empty(), "{name} with {config}: {answer:#}");
			texts.insert(["'", "`"].iter().fold(text.to_owned(), |text, quote| {
				text.replace(&format!("{quote}{name}{quote}"), "NAME")
			}));
		}
		assert_eq!(texts.len(), 1, "{config}: {texts:#?}");
	}
}

const PERSISTED: &str = r#"
	DEFINE TABLE graphql_query SCHEMAFULL PERMISSIONS NONE;
	DEFINE FIELD text ON graphql_query TYPE string;
	FOR $query IN object::entries({
		"0123456789abcdef0123456789abcdef": "query House($id: ID!) { house(id: $id) { name\n } }",
		"me": "{ people { name } }",
		"rename": "mutation { updateHouse(id: \"house:1\", data: { name: \"caf\u00e9\" }) { name } }"
	}) { UPSERT type::record("graphql_query", $query[0]) CONTENT { text: $query[1] } };
"#;

#[tokio::test]
async fn the_id_of_a_persisted_query_stands_for_its_text() {
	let database = Database::new().await;
	database.execute(PERSISTED).await;
	let api = database.api(anonymous()).await;
	let id = "0123456789abcdef0123456789abcdef";
	let variables = json!({ "id": "house:1" });
	let expected = json!({ "data": { "house": { "name": "One" } } });
	for body in [
		json!({ "documentId": id, "variables": variables }),
		json!({ "id": id, "variables": variables, "query": null, "operationName": null }),
		json!({ "doc_id": id, "variables": variables, "extensions": null }),
		json!({ "variables": variables, "extensions": {
			"persistedQuery": { "version": 1, "sha256Hash": id },
		} }),
		// The text a client sends along does not count.
		json!({ "id": id, "variables": variables, "query": "{ __typename }" }),
	] {
		assert_eq!(send(&api, body.clone()).await, expected, "{body}");
	}
	let written = send(&api, json!({ "id": "rename" })).await;
	assert_eq!(written, json!({ "data": { "updateHouse": { "name": "café" } } }));

	let unknown = send(&api, json!({ "documentId": "nope" })).await;
	assert_eq!(message(&unknown), "This database has no persisted query with the id \"nope\"");
	assert_eq!(unknown["errors"][0]["extensions"]["code"], "PERSISTED_QUERY_NOT_FOUND");
	assert_eq!(unknown["data"], json!(null));

	// It gives nobody more than the text would.
	assert_eq!(send(&api, json!({ "id": "me" })).await, json!({ "data": { "people": [] } }));
	let ann = database.api(person("ann")).await;
	let people = send(&ann, json!({ "id": "me" })).await;
	assert_eq!(people, json!({ "data": { "people": [{ "name": "Ann" }] } }));

	// The table is about the API, and not a part of it.
	let types = answer(&api, "{ __schema { types { name } } }", json!({})).await.to_string();
	assert!(types.contains("House") && !types.contains("GraphqlQuery"));
}

#[tokio::test]
async fn a_database_can_refuse_all_other_queries() {
	let database = Database::new().await;
	database.execute(PERSISTED).await;
	let text = json!({ "query": "{ houses { name } }" });
	let introspection = json!({ "query": "{ __schema { types { name } } }" });
	let persisted = json!({ "id": "me" });
	let level = |role| Session::for_level(Level::Database("test".into(), "test".into()), role);
	let elsewhere = Session::for_level(Level::Database("test".into(), "other".into()), Role::Owner);
	let sessions = [
		(owner(), true),
		(level(Role::Owner), true),
		(level(Role::Editor), true),
		(level(Role::Viewer), false),
		(elsewhere.with_ns("test").with_db("test"), false),
		(person("ann"), false),
		(anonymous(), false),
	];
	// The owner of another database is answered as well: with an error that says so.
	let is_answered = |answer: &JsonValue| {
		if answer["errors"][0]["extensions"]["code"] != "PERSISTED_QUERY_REQUIRED" {
			return true;
		}
		assert_eq!(answer["data"], json!(null));
		false
	};
	for (switch, is_on) in [
		("DEFINE PARAM $graphql_persisted_only VALUE true PERMISSIONS NONE", true),
		("DEFINE PARAM OVERWRITE $graphql_persisted_only VALUE false PERMISSIONS NONE", false),
		("DEFINE PARAM OVERWRITE $graphql_persisted_only VALUE 'yes' PERMISSIONS NONE", true),
		("REMOVE PARAM $graphql_persisted_only", false),
	] {
		database.execute(switch).await;
		for (session, may_define) in &sessions {
			let api = database.api(session.clone()).await;
			let expected = *may_define || !is_on;
			let who = format!("{switch}: {:?}", session.au);
			assert_eq!(is_answered(&send(&api, text.clone()).await), expected, "{who}");
			assert_eq!(is_answered(&send(&api, introspection.clone()).await), expected, "{who}");
			// An unknown id does not make a text a persisted one.
			let with_id = json!({ "query": "{ houses { name } }", "id": "nope" });
			assert_eq!(is_answered(&send(&api, with_id).await), expected, "{who}");
			assert!(is_answered(&send(&api, persisted.clone()).await), "{who}");
		}
	}
}

/// A server can take no queries from its visitors in any language, which closes `/sql` as well.
/// What somebody who may edit the database has written is still answered.
#[tokio::test]
async fn a_server_that_denies_free_queries_answers_persisted_ones() {
	let text = json!({ "query": "{ houses { name } }" });
	let houses = json!({ "data": { "houses": [{ "name": "One" }, { "name": "Two" }] } });
	let callers = [
		(ArbitraryQueryTarget::Guest, anonymous()),
		(ArbitraryQueryTarget::Record, person("ann")),
		// Whoever may define queries has to do so here before they can send one.
		(ArbitraryQueryTarget::System, owner()),
	];
	for (denied, _) in &callers {
		let capabilities =
			Capabilities::all().without_arbitrary_query(Targets::from(denied.clone()));
		let database = Database::with(capabilities).await;
		database.execute(PERSISTED).await;
		database.execute("CREATE graphql_query:houses SET text = '{ houses { name } }'").await;
		for (group, session) in &callers {
			let api = database.api(session.clone()).await;
			let who = format!("{denied} denied, asked as {group}");
			assert_eq!(send(&api, json!({ "id": "houses" })).await, houses, "{who}");
			let answer = send(&api, text.clone()).await;
			if group != denied {
				assert_eq!(answer, houses, "{who}");
				continue;
			}
			assert_eq!(answer["errors"][0]["extensions"]["code"], "PERSISTED_QUERY_REQUIRED");
			assert_eq!(answer["data"], json!(null), "{who}");
			let introspection = json!({ "query": "{ __schema { types { name } } }", "id": "nope" });
			let answer = send(&api, introspection).await;
			assert_eq!(answer["errors"][0]["extensions"]["code"], "PERSISTED_QUERY_REQUIRED");
			assert_eq!(answer["data"], json!(null), "{who}");
		}
	}
}

#[test]
fn a_websocket_message_keeps_what_the_library_would_forget() {
	let accept = |message: &JsonValue| -> JsonValue {
		serde_json::from_slice(&accept_message(message.to_string().into_bytes())).expect("JSON")
	};
	for ty in ["subscribe", "start"] {
		assert_eq!(
			accept(&json!({ "type": ty, "id": "1", "payload": { "id": "abc", "query": null } })),
			json!({ "type": ty, "id": "1", "payload": {
				"id": "abc",
				"extensions": { "documentId": "abc" },
			} })
		);
	}
	let other = json!({ "type": "connection_init", "payload": { "id": "abc", "token": null } });
	assert_eq!(accept(&other), other);
	assert_eq!(accept_message(b"not json".to_vec()), b"not json");
}

#[tokio::test]
async fn a_websocket_message_has_the_fields_of_a_part_where_relay_reads_them() {
	use async_graphql::Executor;
	let api = Database::new().await.api(owner()).await;
	let responses: Vec<_> =
		api.execute_stream(request(DEFERRED_CITY, json!({})), None).collect().await;
	let messages: Vec<JsonValue> = responses
		.iter()
		.map(|response| {
			let message = json!({ "type": "next", "id": "1", "payload": response });
			serde_json::from_str(&finish_message(message.to_string())).expect("JSON")
		})
		.collect();
	let parts = parts(&api, DEFERRED_CITY, json!({})).await;
	let expected: Vec<_> = parts
		.into_iter()
		.map(|part| json!({ "type": "next", "id": "1", "payload": part }))
		.collect();
	assert_eq!(messages, expected);
}
