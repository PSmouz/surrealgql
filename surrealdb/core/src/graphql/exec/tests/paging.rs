//! Following the cursors of a connection from one end to the other, as Relay does.

use super::*;

/// Seven homes, some of them with the same number of rooms, some without a price. A guest sees five
/// of them, and two of the three images of the first one.
const HOMES: &str = r#"
	DEFINE TABLE image SCHEMAFULL PERMISSIONS FOR select WHERE !hidden;
	DEFINE FIELD hidden ON image TYPE bool DEFAULT false;

	DEFINE TABLE home SCHEMAFULL PERMISSIONS FOR select WHERE !hidden;
	DEFINE FIELD hidden ON home TYPE bool DEFAULT false;
	DEFINE FIELD name ON home TYPE string;
	DEFINE FIELD rooms ON home TYPE int;
	DEFINE FIELD price ON home TYPE object;
	DEFINE FIELD price.per_night ON home TYPE option<decimal>;
	DEFINE FIELD beds ON home TYPE array<object>;
	DEFINE FIELD beds.*.width ON home TYPE int;
	DEFINE FIELD gallery ON home TYPE array<record<image>>;

	DEFINE TABLE has_image TYPE RELATION FROM home TO image SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD place ON has_image TYPE int;

	FOR $i IN 1..=7 {
		CREATE type::record('home', $i) SET
			name = <string> $i,
			rooms = $i % 3,
			hidden = $i IN [2, 5],
			price = IF $i % 2 = 0 { { per_night: <decimal> $i / 10 } } ELSE { {} },
			beds = [1, 2, 3, 4, 5].map(|$n| { width: $n }),
			gallery = [];
		CREATE type::record('image', $i) SET hidden = $i = 3;
	};
	UPDATE home SET gallery = [image:5, image:3, image:1, image:7];
	FOR $i IN 1..=5 {
		INSERT RELATION INTO has_image {
			id: 10 - $i, in: home:1, out: type::record('image', $i), place: $i % 2
		};
	};
"#;

/// A connection: the query that asks for it as `c`, with `ARGS` for its arguments, and where it is
/// in the answer.
struct Connection {
	query: &'static str,
	pointer: &'static str,
	orders: &'static [&'static str],
}

const CONNECTIONS: [Connection; 4] = [
	Connection {
		query: "c: homesConnection(ARGS) PAGE",
		pointer: "/data/c",
		orders: &[
			"",
			"order: { asc: ROOMS }",
			"order: { desc: ROOMS }",
			"order: { desc: PRICE_PER_NIGHT }",
			"order: { asc: PRICE_PER_NIGHT, then: { desc: NAME } }",
			"order: { asc: ROOMS, then: { desc: PRICE_PER_NIGHT, then: { desc: ID } } }",
			"order: { asc: ROOMS }, filter: { rooms: { gte: 1 } }",
		],
	},
	Connection {
		query: "home(id: 1) { c: hasImageConnection(ARGS) PAGE }",
		pointer: "/data/home/c",
		orders: &["", "order: { asc: PLACE }", "order: { desc: PLACE }", "order: { desc: ID }"],
	},
	Connection {
		query: "home(id: 1) { c: galleryConnection(ARGS) PAGE }",
		pointer: "/data/home/c",
		orders: &[""],
	},
	Connection {
		query: "home(id: 1) { c: bedsConnection(ARGS) { \
				totalCount pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
				edges { cursor node { id: width } } } }",
		pointer: "/data/home/c",
		orders: &[""],
	},
];

const PAGE: &str = "{
	totalCount
	pageInfo { hasNextPage hasPreviousPage startCursor endCursor }
	edges { cursor node { id } }
}";

struct Page {
	nodes: Vec<String>,
	total: usize,
	has_next: bool,
	has_previous: bool,
	start: Option<String>,
	end: Option<String>,
}

impl Connection {
	async fn page(&self, api: &Api, order: &str, args: &str) -> Page {
		let args = [args, order].into_iter().filter(|it| !it.is_empty()).collect::<Vec<_>>();
		let query = self.query.replace("(ARGS)", &format!("({})", args.join(", ")));
		let query = format!("{{ {} }}", query.replace("PAGE", PAGE));
		let answer = answer(api, &query, json!({})).await;
		assert!(answer.get("errors").is_none(), "{query}: {answer:#?}");
		let connection = answer.pointer(self.pointer).expect("the connection");
		let edges = connection["edges"].as_array().expect("edges");
		let cursor = |edge: Option<&JsonValue>| Some(edge?["cursor"].as_str()?.to_owned());
		let info = &connection["pageInfo"];
		let page = Page {
			nodes: edges.iter().map(|edge| edge["node"]["id"].to_string()).collect(),
			total: connection["totalCount"].as_u64().expect("a count") as usize,
			has_next: info["hasNextPage"].as_bool().expect("a boolean"),
			has_previous: info["hasPreviousPage"].as_bool().expect("a boolean"),
			start: info["startCursor"].as_str().map(ToOwned::to_owned),
			end: info["endCursor"].as_str().map(ToOwned::to_owned),
		};
		assert_eq!(page.start, cursor(edges.first()), "{query}");
		assert_eq!(page.end, cursor(edges.last()), "{query}");
		page
	}

	/// The nodes of all pages, from the first to the last or the other way round.
	async fn walk(&self, api: &Api, order: &str, size: usize, forward: bool) -> Vec<String> {
		let mut nodes: Vec<String> = Vec::new();
		let mut at: Option<String> = None;
		loop {
			let args = match (forward, &at) {
				(true, None) => format!("first: {size}"),
				(true, Some(at)) => format!("first: {size}, after: \"{at}\""),
				(false, None) => format!("last: {size}"),
				(false, Some(at)) => format!("last: {size}, before: \"{at}\""),
			};
			let page = self.page(api, order, &args).await;
			let place = format!("{} {order} {args}", self.query);
			assert!(page.nodes.len() <= size, "{place}");
			let (more, behind) = if forward {
				(page.has_next, page.has_previous)
			} else {
				(page.has_previous, page.has_next)
			};
			assert_eq!(behind, at.is_some(), "what is behind the page at {place}");
			if forward {
				nodes.extend(page.nodes);
				at = page.end;
			} else {
				nodes.splice(0..0, page.nodes);
				at = page.start;
			}
			assert_eq!(more, nodes.len() < page.total, "what is ahead of the page at {place}");
			if !more {
				assert_eq!(nodes.len(), page.total, "{place}");
				return nodes;
			}
		}
	}
}

/// Every node comes once, in the order of the whole list, whatever the size of the pages, the order
/// and the direction. `totalCount` is the same on each page.
async fn walk_all(session: Session, totals: [usize; 4]) {
	let database = Database::new().await;
	database.execute(HOMES).await;
	let api = database.api(session).await;
	for (connection, total) in CONNECTIONS.iter().zip(totals) {
		for order in connection.orders {
			let all = connection.page(&api, order, "first: 100").await;
			assert_eq!(all.nodes.len(), all.total);
			assert!(!all.has_next && !all.has_previous);
			if !order.contains("filter") {
				assert_eq!(all.total, total, "{}", connection.query);
			}
			let distinct: HashSet<_> = all.nodes.iter().collect();
			assert_eq!(distinct.len(), all.nodes.len());
			for size in [1, 2, 3] {
				for forward in [true, false] {
					let walked = connection.walk(&api, order, size, forward).await;
					assert_eq!(
						walked, all.nodes,
						"{} {order}, {size} at a time, forward: {forward}",
						connection.query
					);
				}
			}
		}
	}
}

#[tokio::test]
async fn an_owner_gets_every_node_once() {
	walk_all(owner(), [7, 5, 4, 5]).await;
}

#[tokio::test]
async fn a_guest_gets_every_node_they_may_see_once() {
	walk_all(anonymous(), [5, 4, 3, 5]).await;
}

#[tokio::test]
async fn a_page_starts_where_the_last_one_ended_although_rows_have_come_and_gone() {
	let database = Database::new().await;
	database.execute(HOMES).await;
	let api = database.api(owner()).await;
	let [homes, images, ..] = &CONNECTIONS;
	let order = "order: { asc: ROOMS }";
	let first = homes.page(&api, order, "first: 3").await;
	assert_eq!(first.nodes, [r#""home:3""#, r#""home:6""#, r#""home:1""#]);
	let end = first.end.expect("a cursor");
	// One more in front of the cursor, and the record of the cursor is gone.
	let create = |id: usize| {
		format!(
			"CREATE home:{id} SET name = '', rooms = {id}, price = {{}}, beds = [], gallery = [];"
		)
	};
	database.execute(&format!("{} DELETE home:1", create(0))).await;
	let next = homes.page(&api, order, &format!("first: 3, after: \"{end}\"")).await;
	assert_eq!(next.nodes, [r#""home:4""#, r#""home:7""#, r#""home:2""#]);
	assert!(next.has_previous && next.has_next);
	assert_eq!(next.total, 7);

	// The same with the record a relation leads to. The edge has gone with it.
	database.execute(&create(1)).await;
	for image in [1, 2, 4] {
		let edge = format!("RELATE home:1->has_image:{image}->image:{image} SET place = 0");
		database.execute(&edge).await;
	}
	let first = images.page(&api, "", "first: 1").await;
	assert_eq!(first.nodes, [r#""image:1""#]);
	let end = first.end.expect("a cursor");
	database.execute("DELETE image:1").await;
	let next = images.page(&api, "", &format!("first: 1, after: \"{end}\"")).await;
	assert_eq!(next.nodes, [r#""image:2""#]);
	assert!(!next.has_previous && next.has_next);
	assert_eq!(next.total, 2);
}
