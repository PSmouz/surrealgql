//! What a mutation leaves of a record in which something is closed to its caller.
//!
//! The database keeps a value the caller may not change, but not what is around it. An object could
//! lose what it must have that way. The stored records are compared here, because an answer does
//! not show what is hidden.

use super::*;

/// Barns and the lanes between them. `code` and everything called `secret` is fixed once it is
/// there, and `made` for owners as well.
const BARNS: &str = r#"
	DEFINE TABLE barn SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON barn TYPE string;
	DEFINE FIELD code ON barn TYPE string PERMISSIONS FOR select, update NONE;
	DEFINE FIELD plain ON barn TYPE option<object>;
	DEFINE FIELD plain.text ON barn TYPE string;
	DEFINE FIELD meta ON barn TYPE option<object>;
	DEFINE FIELD meta.tag ON barn TYPE string;
	DEFINE FIELD meta.hidden ON barn TYPE option<int> PERMISSIONS FOR select NONE;
	DEFINE FIELD meta.secret ON barn TYPE string PERMISSIONS FOR update NONE;
	DEFINE FIELD meta.inner ON barn TYPE option<object>;
	DEFINE FIELD meta.inner.label ON barn TYPE string;
	DEFINE FIELD meta.inner.made ON barn TYPE int READONLY;
	DEFINE FIELD rooms ON barn TYPE option<array<object>>;
	DEFINE FIELD rooms.*.beds ON barn TYPE int;
	DEFINE FIELD rooms.*.bath ON barn TYPE option<object>;
	DEFINE FIELD rooms.*.bath.size ON barn TYPE int;
	DEFINE FIELD rooms.*.bath.secret ON barn TYPE option<string> PERMISSIONS FOR update NONE;
	DEFINE FIELD scores ON barn TYPE option<object>;
	DEFINE FIELD scores.* ON barn TYPE object;
	DEFINE FIELD scores.*.points ON barn TYPE int;
	DEFINE FIELD scores.*.secret ON barn TYPE option<string> PERMISSIONS FOR update NONE;

	DEFINE TABLE lane TYPE RELATION FROM barn TO barn SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON lane TYPE string;
	DEFINE FIELD meta ON lane TYPE option<object>;
	DEFINE FIELD meta.tag ON lane TYPE string;
	DEFINE FIELD meta.secret ON lane TYPE string PERMISSIONS FOR update NONE;

	CREATE barn:1 SET name = 'One', code = 'c1', plain = { text: 'p' }, meta = {
		tag: 't1', hidden: 1, secret: 's1', inner: { label: 'l1', made: 2001 }
	}, rooms = [
		{ beds: 1, bath: { size: 1, secret: 's2' } }, { beds: 2, bath: { size: 2, secret: 's3' } }
	], scores = { a: { points: 1, secret: 's4' }, b: { points: 2 } };
	CREATE barn:2 SET name = 'Two', code = 'c2', meta = { tag: 't2', secret: 's5' };
	RELATE barn:1->lane:1->barn:2 SET name = 'Long', meta = { tag: 't3', secret: 's6' };
"#;

struct Barns {
	database: Database,
}

impl Barns {
	async fn new() -> Self {
		let database = Database::new().await;
		database.execute(BARNS).await;
		Self {
			database,
		}
	}

	async fn stored(&self, id: &str) -> JsonValue {
		self.database.execute(&format!("SELECT * FROM ONLY {id}")).await
	}

	/// Send a mutation, and compare the record `id` afterwards with what it was before and the
	/// `changes`. One that is null takes the column away.
	async fn changes(&self, session: Session, write: &str, id: &str, changes: JsonValue) {
		let who = format!("{write} as {:?}", session.au);
		let mut expected = self.stored(id).await;
		let JsonValue::Object(columns) = &mut expected else {
			panic!("no record {id}");
		};
		let JsonValue::Object(changes) = changes else {
			panic!("no changes: {changes}");
		};
		columns.extend(changes);
		columns.retain(|_, value| !value.is_null());
		let api = self.database.api(session).await;
		let answer = answer(&api, &format!("mutation {{ it: {write} }}"), json!({})).await;
		assert!(answer.get("errors").is_none(), "{who}: {answer:#}");
		assert_eq!(self.stored(id).await, expected, "{who}");
	}
}

#[tokio::test]
async fn an_object_that_is_left_out_stays_whole() {
	let barns = Barns::new().await;
	let changes = async |write: &str, id: &str, changes: JsonValue| {
		barns.changes(anonymous(), write, id, changes).await;
	};
	// Only what holds nothing that is closed goes away. Nobody can leave out what they do not see,
	// so the hidden parts stay as well.
	let write = r#"upsertBarn(id: "barn:1", data: { name: "Uno" }) { id }"#;
	changes(write, "barn:1", json!({ "name": "Uno", "plain": null })).await;
	// What the objects are in may be given. The database replaces that, as always.
	let write = r#"upsertBarn(id: "barn:1", data: { name: "Uno", meta: { tag: "n" } }) { id }"#;
	let meta = json!({ "tag": "n", "secret": "s1", "inner": { "label": "l1", "made": 2001 } });
	changes(write, "barn:1", json!({ "meta": meta })).await;
	// One entry of an object is left out, and an object in the other.
	let write = r#"upsertBarn(id: "barn:1", data: {
		name: "Uno", scores: { b: { points: 5 } }
		rooms: [{ beds: 7 }, { beds: 8, bath: { size: 9 } }, { beds: 9 }]
	}) { id }"#;
	let rooms = json!([
		{ "beds": 7, "bath": { "size": 1, "secret": "s2" } },
		{ "beds": 8, "bath": { "size": 9, "secret": "s3" } },
		{ "beds": 9 },
	]);
	let scores = json!({ "a": { "points": 1, "secret": "s4" }, "b": { "points": 5 } });
	changes(write, "barn:1", json!({ "rooms": rooms, "scores": scores })).await;
	// An update replaces a list too, and nothing else.
	let write = r#"updateBarn(id: "barn:1", data: {
		rooms: [{ beds: 1 }, { beds: 2 }, { beds: 3 }], scores: { a: { points: 0 } }, meta: {}
	}) { id }"#;
	let rooms = json!([
		{ "beds": 1, "bath": { "size": 1, "secret": "s2" } },
		{ "beds": 2, "bath": { "size": 9, "secret": "s3" } },
		{ "beds": 3 },
	]);
	let scores = json!({ "a": { "points": 0, "secret": "s4" }, "b": { "points": 5 } });
	changes(write, "barn:1", json!({ "rooms": rooms, "scores": scores })).await;

	// A relation, which needs its ends.
	let write = r#"upsertLane(id: "lane:1", data: {
		in: "barn:1", out: "barn:2", name: "Short"
	}) { id }"#;
	changes(write, "lane:1", json!({ "name": "Short" })).await;

	// Each record keeps its own.
	let before = [barns.stored("barn:1").await, barns.stored("barn:2").await];
	let all = r#"upsertBarns(where: { name: { ne: "?" } }, data: { name: "All" }) { name }"#;
	let api = barns.database.api(anonymous()).await;
	assert_eq!(
		answer(&api, &format!("mutation {{ {all} }}"), json!({})).await,
		json!({ "data": { "upsertBarns": [{ "name": "All" }, { "name": "All" }] } })
	);
	for (id, mut expected) in ["barn:1", "barn:2"].into_iter().zip(before) {
		expected["name"] = json!("All");
		assert_eq!(barns.stored(id).await, expected);
	}
}

/// `READONLY` holds for owners as well. A permission does not.
#[tokio::test]
async fn an_owner_keeps_only_what_is_readonly() {
	let barns = Barns::new().await;
	let write = r#"upsertBarn(id: "barn:1", data: {
		name: "Uno", code: "new", rooms: [{ beds: 3 }]
	}) { id }"#;
	let changes = json!({
		"name": "Uno", "code": "new", "plain": null, "rooms": [{ "beds": 3 }], "scores": null,
	});
	barns.changes(owner(), write, "barn:1", changes).await;
	// It has no `inner` that could be fixed.
	let write = r#"upsertBarn(id: "barn:2", data: { name: "Due", code: "new" }) { id }"#;
	let changes = json!({ "name": "Due", "code": "new", "meta": null });
	barns.changes(owner(), write, "barn:2", changes).await;
}

/// Where a column can be that is closed to changes: the fields of a table, what a record holds in
/// them, and what mutations say. Texts that begin with `s` are what is closed.
const PLACES: [(&str, &str, &[&str]); 16] = [
	(
		"a TYPE option<object>; a.tag TYPE string; a.b TYPE option<object>; a.b.tag TYPE string;
		 a.b.secret TYPE string RIGHTS",
		"a: { tag: 't', b: { tag: 'u', secret: 's' } }",
		&[
			"",
			"a: null",
			r#"a: { tag: "n" }"#,
			r#"a: { tag: "n", b: null }"#,
			r#"a: { tag: "n", b: { tag: "n" } }"#,
		],
	),
	(
		"a TYPE option<object> RIGHTS; a.tag TYPE string",
		"a: { tag: 's' }",
		&["", "a: null", r#"a: { tag: "n" }"#],
	),
	(
		"a TYPE option<object>; a.tag TYPE string; a.b TYPE option<object> RIGHTS;
		 a.b.tag TYPE string",
		"a: { tag: 't', b: { tag: 's' } }",
		&["", "a: null", r#"a: { tag: "n" }"#, r#"a: { tag: "n", b: { tag: "n" } }"#],
	),
	(
		"rooms TYPE option<array<object>>; rooms.*.beds TYPE int;
		 rooms.*.secret TYPE option<string> RIGHTS",
		"rooms: [{ beds: 1, secret: 's1' }, { beds: 2, secret: 's2' }]",
		&[
			"",
			"rooms: null",
			"rooms: []",
			"rooms: [{ beds: 5 }]",
			"rooms: [{ beds: 5, secret: null }, { beds: 6 }]",
			"rooms: [{ beds: 5 }, { beds: 6 }, { beds: 7 }]",
		],
	),
	(
		"rooms TYPE option<array<object>>; rooms.*.beds TYPE int; rooms.*.sub TYPE option<object>;
		 rooms.*.sub.tag TYPE string; rooms.*.sub.secret TYPE string RIGHTS",
		"rooms: [{ beds: 1, sub: { tag: 't', secret: 's1' } }, { beds: 2 }]",
		&[
			"",
			"rooms: []",
			"rooms: [{ beds: 5 }]",
			"rooms: [{ beds: 5, sub: null }, { beds: 6 }]",
			r#"rooms: [{ beds: 5, sub: { tag: "n" } }, { beds: 6 }]"#,
		],
	),
	(
		"rooms TYPE option<array<object>>; rooms.*.n TYPE int;
		 rooms.*.beds TYPE option<array<object>>; rooms.*.beds.*.n TYPE int;
		 rooms.*.beds.*.secret TYPE option<string> RIGHTS",
		"rooms: [{ n: 1, beds: [{ n: 1, secret: 's1' }, { n: 2 }] }, { n: 2 }]",
		&[
			"",
			"rooms: [{ n: 5 }, { n: 6 }]",
			"rooms: [{ n: 5, beds: null }, { n: 6 }]",
			"rooms: [{ n: 5, beds: [{ n: 7 }] }, { n: 6 }]",
			"rooms: [{ n: 5, beds: [{ n: 7 }, { n: 8 }] }, { n: 6, beds: [{ n: 9 }] }]",
		],
	),
	(
		"tags TYPE option<array<string>>; tags.* TYPE string RIGHTS",
		"tags: ['s1', 's2']",
		&["", "tags: null", "tags: []", r#"tags: ["n"]"#, r#"tags: ["n", "m", "o"]"#],
	),
	(
		"grid TYPE option<array<array<string>>>; grid.*.* TYPE string RIGHTS",
		"grid: [['s1', 's2'], ['s3']]",
		&["", "grid: null", "grid: []", "grid: [[]]", r#"grid: [["n", "m"], ["o"]]"#],
	),
	(
		"scores TYPE option<object>; scores.* TYPE string RIGHTS",
		"scores: { x: 's1', y: 's2' }",
		&["", "scores: null", "scores: {}", r#"scores: { x: "n" }"#, r#"scores: { z: "n" }"#],
	),
	(
		"scores TYPE option<object>; scores.* TYPE object; scores.*.n TYPE int;
		 scores.*.secret TYPE option<string> RIGHTS",
		"scores: { x: { n: 1, secret: 's1' }, y: { n: 2, secret: 's2' } }",
		&["", "scores: null", "scores: {}", "scores: { x: { n: 5 } }", "scores: { x: null }"],
	),
	(
		"marks TYPE option<set<object>>; marks.*.n TYPE int; marks.*.secret TYPE option<string> RIGHTS",
		"marks: <set>[{ n: 1, secret: 's1' }, { n: 2, secret: 's2' }]",
		&["", "marks: null", "marks: []", "marks: [{ n: 5 }]", "marks: [{ n: 5 }, { n: 6 }]"],
	),
	// One place of a list.
	(
		"tags TYPE option<array>; tags[0] TYPE string RIGHTS",
		"tags: ['s1', 't2', 't3']",
		&["", "tags: null", "tags: []", r#"tags: ["n"]"#, r#"tags: ["n", "m", "o", "p"]"#],
	),
	(
		"rooms TYPE option<array<object>>; rooms.*.beds TYPE int; rooms[1] TYPE object;
		 rooms[1].secret TYPE option<string> RIGHTS",
		"rooms: [{ beds: 1 }, { beds: 2, secret: 's1' }, { beds: 3 }]",
		&["", "rooms: []", "rooms: [{ beds: 5 }]", "rooms: [{ beds: 5 }, { beds: 6 }]"],
	),
	// What may be something else.
	(
		"either TYPE option<string | array<string>>; either.* TYPE string RIGHTS",
		"either: ['s1', 's2']",
		&["", "either: null", r#"either: "n""#, r#"either: ["n", "m"]"#],
	),
	(
		"mixed TYPE option<object | array<object>>; mixed.* TYPE object; mixed.*.n TYPE int;
		 mixed.*.secret TYPE option<string> RIGHTS",
		"mixed: [{ n: 1, secret: 's1' }]",
		&["", "mixed: null", "mixed: { x: { n: 5 } }", "mixed: [{ n: 5 }, { n: 6 }]"],
	),
	(
		"mixed TYPE option<object | array<object>>; mixed.* TYPE object; mixed.*.n TYPE int;
		 mixed.*.secret TYPE option<string> RIGHTS",
		"mixed: { x: { n: 1, secret: 's1' } }",
		&["", "mixed: [{ n: 5 }]", "mixed: { x: { n: 5 }, y: { n: 6 } }"],
	),
];

/// The texts in `value` that begin with `s`.
fn closed_texts(value: &JsonValue) -> Vec<&str> {
	match value {
		JsonValue::Array(items) => items.iter().flat_map(closed_texts).collect(),
		JsonValue::Object(entries) => entries.values().flat_map(closed_texts).collect(),
		JsonValue::String(text) if text.starts_with('s') => vec![text],
		JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => {
			Vec::new()
		}
	}
}

/// Send every mutation to a record of its own, where a column with one of the `rights` is closed.
///
/// An error has to leave the record as it is. After anything else it has the new `name`, still
/// holds what is closed, and nothing its types do not allow.
async fn no_mutation_breaks_a_record(session: Session, rights: &[&str]) {
	let database = Database::new().await;
	let mut definitions = String::new();
	let mut writes = Vec::new();
	for (right, rights) in rights.iter().enumerate() {
		for (place, (fields, holds, said)) in PLACES.into_iter().enumerate() {
			let table = format!("t{right}x{place}");
			definitions += &format!("DEFINE TABLE {table} SCHEMAFULL PERMISSIONS FULL;");
			for field in format!("name TYPE string; {fields}").split(';') {
				let field = field.trim().replacen(" TYPE", &format!(" ON {table} TYPE"), 1);
				let field = field.replace("RIGHTS", rights);
				definitions += &format!("DEFINE FIELD OVERWRITE {field};");
			}
			for said in said {
				for (verb, many) in
					[("update", false), ("update", true), ("upsert", false), ("upsert", true)]
				{
					let id = format!("{table}:{}", writes.len());
					definitions += &format!("CREATE {id} CONTENT {{ name: 'old', {holds} }};");
					let target = if many {
						format!("s(where: {{ id: {{ eq: \"{id}\" }} }}")
					} else {
						format!("(id: \"{id}\"")
					};
					let ty = format!("T{}", &table[1..]);
					let write = format!("{verb}{ty}{target}, data: {{ name: \"new\", {said} }})");
					writes.push((id, write));
				}
			}
		}
	}
	database.execute(&definitions).await;
	let stored = async || {
		let ids: Vec<_> =
			writes.iter().map(|(id, _)| format!("(SELECT * FROM ONLY {id})")).collect();
		let JsonValue::Array(records) =
			database.execute(&format!("RETURN [{}]", ids.join(", "))).await
		else {
			panic!("no list of records");
		};
		records
	};
	let before = stored().await;
	let api = database.api(session).await;
	let mut errors = Vec::new();
	for (_, write) in &writes {
		let answer = answer(&api, &format!("mutation {{ {write} {{ id }} }}"), json!({})).await;
		errors.push(message(&answer).to_owned());
	}
	let after = stored().await;
	// The owner changes nothing, and the database goes through the types of the whole record.
	let checks: String = writes.iter().map(|(id, _)| format!("UPDATE {id};")).collect();
	let checks = database.datastore.execute(&checks, &super::owner(), None).await.expect("updates");
	let mut wrong = Vec::new();
	for (index, check) in checks.into_iter().enumerate() {
		let (id, write) = &writes[index];
		let (before, after, error) = (&before[index], &after[index], &errors[index]);
		// The API asks for what the caller may change, if only under a condition, and an update has
		// no place for what nobody may change.
		let is_valid = !error.contains("Unknown") && !error.contains("Invalid value")
			|| error.contains("is required but not provided")
			|| rights == ["READONLY"] && error.contains("unknown field");
		let what = format!("{write} -> {after}, `{error}`");
		if let Err(flaw) = check.result {
			wrong.push(format!("{id} is broken by {what}: {flaw}"));
		} else if closed_texts(before) != closed_texts(after) {
			wrong.push(format!("{id} has lost something with {what}"));
		} else if !error.is_empty() && before != after {
			wrong.push(format!("{id} was changed with an error by {what}"));
		} else if error.is_empty() && after["name"] != "new" {
			wrong.push(format!("{id} was not changed by {what}"));
		} else if !is_valid {
			wrong.push(format!("{id} is not about closed columns: {what}"));
		}
	}
	assert!(wrong.is_empty(), "{} of {}:\n{}", wrong.len(), writes.len(), wrong.join("\n"));
	let accepted = errors.iter().filter(|error| error.is_empty()).count();
	assert!(accepted > writes.len() / 3, "only {accepted} of {} were accepted", writes.len());
}

#[tokio::test]
async fn no_mutation_breaks_a_record_with_a_closed_column() {
	let rights = ["PERMISSIONS FOR update NONE", "PERMISSIONS FOR select, update NONE"];
	no_mutation_breaks_a_record(anonymous(), &rights).await;
}

#[tokio::test]
async fn no_mutation_breaks_a_record_with_a_condition_on_a_column() {
	let rights = [
		"PERMISSIONS FOR update WHERE false",
		"PERMISSIONS FOR select NONE, FOR update WHERE false",
	];
	no_mutation_breaks_a_record(anonymous(), &rights).await;
}

#[tokio::test]
async fn no_mutation_breaks_a_record_with_a_readonly_column() {
	no_mutation_breaks_a_record(anonymous(), &["READONLY"]).await;
	no_mutation_breaks_a_record(owner(), &["READONLY"]).await;
}

/// A shorter list takes away what is in the rest of it, and a list in the place of an object takes
/// away what is in that. Nothing here has to be there, so the types do not tell.
#[tokio::test]
async fn nothing_that_is_closed_goes_away_without_a_word() {
	const MIXED: &str = "a TYPE option<object | array<object>>; a.* TYPE object;
		a.*.n TYPE option<int>; a.*.secret TYPE option<string> RIGHTS";
	const TAGS: &str = "a TYPE option<array>; a[0] TYPE string RIGHTS";
	const ROOMS: &str = "a TYPE option<array<object>>; a.*.n TYPE option<int>; a[1] TYPE object;
		a[1].secret TYPE option<string> RIGHTS";
	for (index, (rights, (fields, holds, said))) in
		["PERMISSIONS FOR update NONE", "PERMISSIONS FOR select, update NONE", "READONLY"]
			.into_iter()
			.flat_map(|rights| {
				[
					(MIXED, "[{ n: 1, secret: 's' }]", "{ x: { n: 5 } }"),
					(MIXED, "[{ n: 1, secret: 's' }]", "{}"),
					(MIXED, "{ x: { n: 1, secret: 's' } }", "[{ n: 5 }]"),
					(MIXED, "{ x: { n: 1, secret: 's' } }", "[]"),
					(TAGS, "['s', 't']", "[]"),
					(ROOMS, "[{ n: 1 }, { n: 2, secret: 's' }]", "[{ n: 5 }]"),
				]
				.map(|case| (rights, case))
			})
			.enumerate()
	{
		let database = Database::new().await;
		let table = format!("rack{index}");
		let mut definitions = format!("DEFINE TABLE {table} SCHEMAFULL PERMISSIONS FULL;");
		for field in fields.replace("RIGHTS", rights).split(';') {
			let field = field.trim().replacen(" TYPE", &format!(" ON {table} TYPE"), 1);
			definitions += &format!("DEFINE FIELD OVERWRITE {field};");
		}
		// The second record has the same around something that is not there.
		let bare = holds.replace(", secret: 's'", "");
		definitions +=
			&format!("CREATE {table}:1 SET a = {holds}; CREATE {table}:2 SET a = {bare}");
		database.execute(&definitions).await;
		let everything = format!("SELECT * FROM {table}");
		let before = database.execute(&everything).await;
		let api = database.api(anonymous()).await;
		for write in [
			format!("updateRack{index}(id: \"ID\", data: {{ a: {said} }})"),
			format!("updateRack{index}s(where: {{ id: {{ eq: \"ID\" }} }}, data: {{ a: {said} }})"),
			format!("upsertRack{index}(id: \"ID\", data: {{ a: {said} }})"),
			format!("upsertRack{index}s(where: {{ id: {{ eq: \"ID\" }} }}, data: {{ a: {said} }})"),
		] {
			let what = format!("{rights}, {holds}: {write}");
			// Whether there is a value is no secret when it is only `READONLY`.
			let ids = if rights == "READONLY" {
				vec![format!("{table}:1")]
			} else {
				vec![format!("{table}:1"), format!("{table}:2")]
			};
			for id in ids {
				let query = format!("mutation {{ {} {{ id }} }}", write.replace("ID", &id));
				let answer = answer(&api, &query, json!({})).await;
				let error = message(&answer);
				assert!(error.contains("You may not change `a"), "{what}, {id}: {answer:#}");
			}
			assert_eq!(database.execute(&everything).await, before, "{what}");
		}
	}
}

/// The database fills a column in, and then asks whether the caller may write it.
#[tokio::test]
async fn a_new_record_that_would_lack_a_value_is_an_error() {
	let database = Database::new().await;
	for (index, (fill, right)) in ["DEFAULT 'd'", "DEFAULT ALWAYS 'd'", "VALUE 'd'"]
		.into_iter()
		.flat_map(|fill| ["NONE", "WHERE $value = 'other'"].map(|right| (fill, right)))
		.enumerate()
	{
		let table = format!("plan{index}");
		let role = format!("TYPE string {fill} PERMISSIONS FOR create, update {right}");
		database
			.execute(&format!(
				"DEFINE TABLE {table} SCHEMAFULL PERMISSIONS FULL;
				 DEFINE FIELD name ON {table} TYPE string;
				 DEFINE FIELD more ON {table} TYPE option<object>;
				 DEFINE FIELD more.name ON {table} TYPE string;
				 DEFINE FIELD more.role ON {table} {role};
				 CREATE {table}:1 SET name = 'a'"
			))
			.await;
		let api = database.api(anonymous()).await;
		let everything = format!("SELECT * FROM {table}");
		let before = database.execute(&everything).await;
		let ty = format!("Plan{index}");
		for write in [
			format!("create{ty}(data: {{ DATA }}) {{ id }}"),
			format!("create{ty}s(data: [{{ name: \"a\" }}, {{ DATA }}]) {{ id }}"),
			format!("upsert{ty}(id: \"{table}:2\", data: {{ DATA }}) {{ id }}"),
			format!("upsert{ty}s(data: {{ DATA }}) {{ id }}"),
			format!("update{ty}(id: \"{table}:1\", data: {{ DATA }}) {{ id }}"),
			format!("update{ty}s(data: {{ DATA }}) {{ id }}"),
		] {
			let write = write.replace("DATA", "name: \"b\", more: { name: \"c\" }");
			let answer = answer(&api, &format!("mutation {{ {write} }}"), json!({})).await;
			let error = message(&answer);
			// An upsert has to name what the caller could write, for a record that is there.
			let is_asked = error.contains("field \"role\" of type \"String!\" is required");
			assert!(error.contains("`more.role`") || is_asked, "{role}: {write}: {answer:#}");
			assert_eq!(database.execute(&everything).await, before, "{role}: {write}");
		}
	}

	// A condition the `DEFAULT` meets lets it pass, and nothing else. GraphQL keeps a name like
	// `__made` for itself, so the API does not show that column.
	database
		.execute(
			"DEFINE TYPE label AS string;
			 DEFINE TABLE member SCHEMAFULL PERMISSIONS FULL;
			 DEFINE FIELD name ON member TYPE label;
			 DEFINE FIELD role ON member TYPE string DEFAULT 'guest'
				PERMISSIONS FOR create WHERE $value = 'guest', FOR update NONE;
			 DEFINE TABLE visit SCHEMAFULL PERMISSIONS FULL;
			 DEFINE FIELD name ON visit TYPE string;
			 DEFINE FIELD __made ON visit TYPE string DEFAULT 'x' PERMISSIONS FOR create NONE",
		)
		.await;
	let api = database.api(anonymous()).await;
	let create = "mutation { createMember(data: { name: \"a\", MORE }) { role } }";
	assert_eq!(
		answer(&api, &create.replace("MORE", ""), json!({})).await,
		json!({ "data": { "createMember": { "role": "guest" } } })
	);
	let other = answer(&api, &create.replace("MORE", "role: \"admin\""), json!({})).await;
	assert!(message(&other).contains("`role`"), "{other:#}");
	assert_eq!(database.execute("RETURN count(SELECT * FROM member)").await, json!(1));

	let visit = "mutation { createVisit(data: { name: \"a\" }) { name } }";
	let visit = answer(&api, visit, json!({})).await;
	assert!(message(&visit).contains("a column the API does not show"), "{visit:#}");
	assert_eq!(database.execute("RETURN count(SELECT * FROM visit)").await, json!(0));
}

/// Two lofts. The first has things in it that nobody sees.
const LOFTS: &str = r#"
	DEFINE TABLE loft SCHEMAFULL PERMISSIONS FULL;
	DEFINE FIELD name ON loft TYPE string;
	DEFINE FIELD boxes ON loft TYPE option<array<object>> PERMISSIONS FOR select NONE;
	DEFINE FIELD boxes.*.size ON loft TYPE int;
	DEFINE FIELD boxes.*.secret ON loft TYPE option<string> PERMISSIONS FOR update NONE;
	DEFINE FIELD safe ON loft TYPE option<object> PERMISSIONS FOR select NONE;
	DEFINE FIELD safe.size ON loft TYPE int;
	DEFINE FIELD safe.secret ON loft TYPE option<string> PERMISSIONS FOR update WHERE name = 'open';
	DEFINE FIELD beam ON loft TYPE option<object> PERMISSIONS FOR select NONE;
	DEFINE FIELD beam.made ON loft TYPE int READONLY;
	DEFINE FIELD shelf ON loft TYPE option<object | array<object>> PERMISSIONS FOR select NONE;
	DEFINE FIELD shelf.* ON loft TYPE object;
	DEFINE FIELD shelf.*.secret ON loft TYPE option<string> PERMISSIONS FOR update NONE;
	CREATE loft:1 SET name = 'Full', boxes = [{ size: 1, secret: 's1' }, { size: 2 }],
		safe = { size: 3, secret: 's2' }, beam = { made: 1900 }, shelf = [{ secret: 's3' }];
	CREATE loft:2 SET name = 'Bare';
"#;

/// Neither an error nor an answer tells whether there is something the caller may not see.
#[tokio::test]
async fn what_is_hidden_stays_without_a_word() {
	let database = Database::new().await;
	database.execute(LOFTS).await;
	let api = database.api(anonymous()).await;
	let ask = async |write: &str| {
		let [full, bare] = ["loft:1", "loft:2"].map(|id| {
			format!("mutation {{ it: {} {{ name boxes {{ size }} }} }}", write.replace("ID", id))
		});
		let full = answer(&api, &full, json!({})).await;
		assert_eq!(answer(&api, &bare, json!({})).await, full, "{write}");
		full
	};
	let mut expected = database.execute("SELECT * FROM ONLY loft:1").await;
	expected["name"] = json!("n");
	for (write, boxes) in [
		("upsertLoft(id: \"ID\", data: { name: \"n\" })", None),
		("upsertLoft(id: \"ID\", data: { name: \"n\", boxes: [], shelf: { a: {} } })", None),
		("updateLoft(id: \"ID\", data: { boxes: [] })", None),
		("updateLoft(id: \"ID\", data: { shelf: { a: {} } })", None),
		(
			"updateLofts(where: { id: { eq: \"ID\" } }, data: { boxes: [{ size: 5 }] })",
			Some(json!([{ "size": 5, "secret": "s1" }, { "size": 2 }])),
		),
	] {
		let answer = ask(write).await;
		assert!(answer.get("errors").is_none(), "{write}: {answer:#}");
		if let Some(boxes) = boxes {
			expected["boxes"] = boxes;
		}
		assert_eq!(database.execute("SELECT * FROM ONLY loft:1").await, expected, "{write}");
	}
	// To take away what is closed is an error, whether it is there or not.
	for write in ["updateLoft", "upsertLoft"] {
		let write = format!("{write}(id: \"ID\", data: {{ name: \"n\", boxes: null }})");
		let answer = ask(&write).await;
		assert!(message(&answer).contains("`boxes.secret`"), "{write}: {answer:#}");
	}
	assert_eq!(database.execute("SELECT * FROM ONLY loft:1").await, expected);
}

/// The database says which value does not fit, and that would be the one that was put together.
#[tokio::test]
async fn an_error_does_not_show_what_is_hidden() {
	let database = Database::new().await;
	database
		.execute(
			"DEFINE TABLE sack SCHEMAFULL PERMISSIONS FULL;
			 DEFINE FIELD bags ON sack TYPE option<array<object, 1>>;
			 DEFINE FIELD OVERWRITE bags.* ON sack TYPE object ASSERT $value.size < 10;
			 DEFINE FIELD bags.*.size ON sack TYPE int;
			 DEFINE FIELD bags.*.secret ON sack TYPE option<string>
				PERMISSIONS FOR select, update NONE;
			 CREATE sack:1 SET bags = [{ size: 4, secret: 'HUSH' }]",
		)
		.await;
	let expected = [
		(
			"[{ size: 1 }, { size: 2 }]",
			"Couldn't coerce value for field `bags` of `sack:1`: Expected `",
		),
		(
			"[{ size: 20 }]",
			"Found a value for field `bags.*`, with record `sack:1`, but field must conform to: \
			 $value.size < 10",
		),
	];
	for session in [anonymous(), owner()] {
		let is_owner = session.au.has_role(Role::Owner);
		let api = database.api(session).await;
		for (bags, expected) in expected {
			for write in [
				format!("updateSack(id: \"sack:1\", data: {{ bags: {bags} }})"),
				format!("updateSacks(data: {{ bags: {bags} }})"),
				format!("upsertSack(id: \"sack:1\", data: {{ bags: {bags} }})"),
			] {
				let query = format!("mutation {{ {write} {{ id }} }}");
				let answer = answer(&api, &query, json!({})).await;
				let error = message(&answer);
				assert!(!error.contains("HUSH"), "{write}: {error}");
				assert!(is_owner || error.contains(expected), "{write}: {error}");
				// An owner reads what the database says.
				assert!(!is_owner || error.contains("size: "), "{write}: {error}");
			}
		}
	}
}

/// The caller did not break it, and may not even see what it lacks.
#[tokio::test]
async fn a_record_that_was_broken_before_can_be_changed() {
	let database = Database::new().await;
	database
		.execute(
			"DEFINE TABLE plot SCHEMAFULL PERMISSIONS FULL;
			 DEFINE FIELD name ON plot TYPE string;
			 DEFINE FIELD since ON plot TYPE int READONLY PERMISSIONS FOR create NONE",
		)
		.await;
	// The database leaves out what the caller may not write, and stores the rest.
	let create = "CREATE plot:1 SET name = 'a', since = 1";
	database.datastore.execute(create, &anonymous(), None).await.expect("a statement");
	let api = database.api(anonymous()).await;
	for (name, write) in [
		("b", "updatePlot(id: \"plot:1\", data: { name: \"b\" }) { name }"),
		("c", "updatePlots(data: { name: \"c\" }) { name }"),
		("d", "upsertPlot(id: \"plot:1\", data: { name: \"d\" }) { name }"),
	] {
		let answer = answer(&api, &format!("mutation {{ {write} }}"), json!({})).await;
		assert!(answer.get("errors").is_none(), "{write}: {answer:#}");
		assert_eq!(
			database.execute("SELECT * FROM plot").await,
			json!([{ "id": "plot:1", "name": name }])
		);
	}
}
