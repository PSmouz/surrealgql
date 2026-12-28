//! Record ids, out and in.
//!
//! The API returns a record id the way SurrealQL writes it: `home:1`, `` home:`1` ``,
//! `home:u'0190…'`, `home:['Berlin', 3]`. That text is exact. The number `1` and the text `1` are
//! keys of two records, and the text tells them apart.
//!
//! An argument takes every id the API returns. Where the table is known it also takes the key
//! alone, as text or as a number. Everything that reads an id from a request goes through
//! [`parse`], so an id that works in one place works in all of them.

use std::borrow::Cow;

use async_graphql::Value as GraphqlValue;
use surrealdb_types::ToSql;

use super::error::{GraphqlError, resolver_error, type_error};
use super::kinds::simplify;
use super::registry::Tables;
use crate::expr::Kind;
use crate::val::{RecordId, RecordIdKey, TableName};

/// The id of a record as the API returns it.
pub(crate) fn to_graphql(rid: &RecordId) -> GraphqlValue {
	GraphqlValue::String(rid.to_sql())
}

/// The record an `ID` argument names.
///
/// The record must be of one of the tables `targets`, or of any when there are none. With one
/// target the argument may be the key alone.
///
/// An argument that names a record of another table is refused, since it cannot be meant. The
/// refusal only ever speaks of tables the API shows: a name it does not know is read as part of a
/// key.
pub(crate) fn parse(
	val: &GraphqlValue,
	targets: &[TableName],
	tables: &Tables,
) -> Result<RecordId, GraphqlError> {
	let Some(text) = id_text(val) else {
		return Err(type_error(Kind::Record(targets.to_vec()), val));
	};
	if text.is_empty() {
		return Err(resolver_error("An id must not be empty"));
	}
	let named = parse_full(&text);
	if let Some(rid) = &named
		&& (targets.is_empty() || targets.contains(&rid.table))
	{
		return Ok(RecordId {
			table: rid.table.clone(),
			key: fit_key(rid.key.clone(), tables, &rid.table),
		});
	}
	if let Some(rid) = &named
		&& tables.contains(&rid.table)
	{
		return Err(resolver_error(format!(
			"`{text}` is the id of a record of `{}`, where one of {} is expected",
			rid.table,
			list_names(targets)
		)));
	}
	if let [table] = targets {
		return Ok(RecordId {
			table: table.clone(),
			key: fit_key(parse_key(&text), tables, table),
		});
	}
	Err(resolver_error(if targets.is_empty() {
		format!("`{text}` is not the id of a record")
	} else {
		format!("`{text}` is not the id of a record of {}", list_names(targets))
	}))
}

/// The text of an `ID` argument, which GraphQL lets a client write as a number.
fn id_text(val: &GraphqlValue) -> Option<Cow<'_, str>> {
	if let GraphqlValue::String(text) = val {
		Some(Cow::Borrowed(text))
	} else if let GraphqlValue::Number(number) = val
		&& number.is_i64()
	{
		Some(Cow::Owned(number.to_string()))
	} else {
		None
	}
}

fn list_names(tables: &[TableName]) -> String {
	tables.iter().map(|table| format!("`{table}`")).collect::<Vec<_>>().join(" or ")
}

/// The record a text names with its table.
///
/// Besides the ids the API returns this reads one whose key lacks the quotes it needs, such as
/// `home:with-dash`.
fn parse_full(text: &str) -> Option<RecordId> {
	parse_exact(text).or_else(|| {
		let (table, key) = text.split_once(':')?;
		(!table.is_empty() && !key.is_empty()).then(|| RecordId {
			table: table.into(),
			key: parse_key(key),
		})
	})
}

/// The record a text names in SurrealQL's own spelling.
pub(crate) fn parse_exact(text: &str) -> Option<RecordId> {
	let rid = RecordId::from(crate::syn::record_id(text).ok()?);
	// The spelling of the table part as `to_sql` writes it, colon included.
	let table = RecordId::new(rid.table.clone(), 0).to_sql();
	let key = match table.strip_suffix('0').and_then(|prefix| text.strip_prefix(prefix)) {
		Some(key) => as_written(rid.key, key),
		None => rid.key,
	};
	Some(RecordId {
		table: rid.table,
		key,
	})
}

/// The key a text names: what SurrealQL reads after the colon of a record id, or the text itself.
fn parse_key(text: &str) -> RecordIdKey {
	// The parser reads a key only behind a table, whose name does not matter here.
	match crate::syn::record_id(&format!("t:{text}")) {
		Ok(rid) => as_written(rid.key.into(), text),
		Err(_) => RecordIdKey::from(text.to_owned()),
	}
}

/// `key`, unless `text`, which it was read from, says something else.
///
/// Outside quotes the parser is lenient: it reads `007` as the number seven, `-5a` as `-5` and
/// drops the spaces around a key. A key that is not what the text says is the text.
fn as_written(key: RecordIdKey, text: &str) -> RecordIdKey {
	let exact = match &key {
		RecordIdKey::Number(number) => number.to_string() == text,
		RecordIdKey::String(string) => {
			string.as_str() == text || text.starts_with('`') || text.starts_with('⟨')
		}
		RecordIdKey::Uuid(_)
		| RecordIdKey::Array(_)
		| RecordIdKey::Object(_)
		| RecordIdKey::Range(_) => true,
	};
	if exact {
		key
	} else {
		RecordIdKey::from(text.to_owned())
	}
}

/// `key` as the kind the table declares for its keys, when it can only be meant that way: a table
/// of text keys holds no number, and one of UUIDs holds no text.
fn fit_key(key: RecordIdKey, tables: &Tables, table: &TableName) -> RecordIdKey {
	let kind = tables.get(table).and_then(|table| table.key_kind.as_ref());
	let Some((kind, _)) = kind.map(simplify) else {
		return key;
	};
	if let (RecordIdKey::Number(number), Kind::String) = (&key, &kind) {
		return RecordIdKey::from(number.to_string());
	}
	if let (RecordIdKey::String(text), Kind::Uuid) = (&key, &kind)
		&& let Ok(uuid) = text.as_str().parse::<uuid::Uuid>()
	{
		return RecordIdKey::Uuid(uuid.into());
	}
	key
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use async_graphql::Number;

	use super::super::registry::{Calls, Table};
	use super::*;
	use crate::val::Value;

	/// The API of a database with the tables `home`, `host`, `city` with text keys and `log` with
	/// UUID keys.
	fn tables() -> Tables {
		Tables::new(
			[
				("home", None),
				("host", None),
				("my table", None),
				("city", Some(Kind::String)),
				("log", Some(Kind::Uuid)),
			]
			.map(|(name, key_kind)| {
				Arc::new(Table {
					name: name.into(),
					type_name: String::new(),
					columns: Vec::new(),
					closed: Vec::new(),
					key_kind,
					relations: Vec::new(),
				})
			}),
			Calls::default(),
		)
	}

	fn home(text: &str) -> Result<String, String> {
		in_table("home", text)
	}

	fn in_table(table: &str, text: &str) -> Result<String, String> {
		parse(&GraphqlValue::String(text.to_owned()), &[table.into()], &tables())
			.map(|rid| rid.to_sql())
			.map_err(|error| error.to_string())
	}

	/// The key `src` writes in SurrealQL.
	fn key(src: &str) -> RecordIdKey {
		let value = crate::syn::value(src).unwrap_or_else(|error| panic!("{src}: {error}"));
		#[allow(clippy::wildcard_enum_match_arm)]
		match Value::from(value) {
			Value::Number(crate::val::Number::Int(number)) => RecordIdKey::Number(number),
			Value::String(text) => RecordIdKey::String(text),
			Value::Uuid(uuid) => RecordIdKey::Uuid(uuid),
			Value::Array(array) => RecordIdKey::Array(array),
			Value::Object(object) => RecordIdKey::Object(object),
			other => panic!("{other:?} is no key"),
		}
	}

	#[test]
	fn every_id_the_api_returns_reads_back_as_the_same_record() {
		let keys = [
			// Numbers, and texts that look like one.
			"1",
			"0",
			"-7",
			"9223372036854775807",
			"'1'",
			"'01'",
			"'-7'",
			"'1_000'",
			"'1e5'",
			"'1.5'",
			"'99999999999999999999'",
			"'NaN'",
			// Texts that need quotes, or hold what quotes are made of.
			"''",
			"' '",
			"' padded '",
			"'with-dash'",
			"'with space'",
			"'with:colon'",
			"'home:1'",
			"'host:1'",
			"'-5a'",
			"'`'",
			"'a`b'",
			"'\\\\'",
			"'a\\\\`b'",
			"'⟨a⟩'",
			"'it\\'s'",
			"'\"quoted\"'",
			"'new\\nline'",
			"'ünïcödé 🏠'",
			"'rand()'",
			"'[1, 2]'",
			"'{ a: 1 }'",
			"'1..5'",
			"'true'",
			"'none'",
			"'select'",
			"'u\\'x\\''",
			"'0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11'",
			// The other kinds of key.
			"u'0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11'",
			"['Berlin', 3]",
			"['Berlin', '3', 3.5f, 3.5dec, true, NULL]",
			"['a:b', d'2024-06-01T12:30:00.123456789Z', 1h30m, u'0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11']",
			"[[1, [2]], { deep: ['x-y'] }, home:1, home:`1`]",
			"{ city: 'Berlin', n: 3 }",
			"{ 'odd key': [1, 'two'], b: { c: 1 } }",
		];
		for table in ["home", "my table"] {
			for src in keys {
				let rid = RecordId {
					table: table.into(),
					key: key(src),
				};
				let id = to_graphql(&rid);
				// By its text, since numbers of different kinds compare as equal.
				for targets in [vec![table.into()], vec!["host".into(), table.into()], vec![]] {
					let back = parse(&id, &targets, &tables())
						.unwrap_or_else(|error| panic!("{src} is written {id}: {error}"));
					assert_eq!(back.to_sql(), rid.to_sql(), "{src} for {targets:?}");
					assert_eq!(back, rid, "{src} for {targets:?}");
				}
				// The part after the table is the key alone.
				let text = rid.to_sql();
				let bare = text.split_once(':').expect("an id has a colon").1.to_owned();
				let back =
					parse(&GraphqlValue::String(bare.clone()), &[table.into()], &tables()).unwrap();
				assert_eq!(back.to_sql(), rid.to_sql(), "{src} as the bare key {bare}");
			}
		}
	}

	#[test]
	fn the_number_and_the_text_are_different_records() {
		assert_eq!(home("home:1").unwrap(), "home:1");
		assert_eq!(home("home:`1`").unwrap(), "home:`1`");
		assert_eq!(home("1").unwrap(), "home:1");
		assert_eq!(home("`1`").unwrap(), "home:`1`");
		let number = parse(&GraphqlValue::Number(Number::from(1)), &["home".into()], &tables());
		assert_eq!(number.unwrap().to_sql(), "home:1");
	}

	#[test]
	fn a_bare_key_is_what_it_says() {
		for text in [
			"a",
			"with-dash",
			"with space",
			"a:b",
			"note: hello",
			"-5a",
			"007",
			"1_000",
			"1e5",
			" 1",
			"99999999999999999999",
			"rand()",
			"1..5",
			"[time::now()]",
			"$auth",
			"0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11",
			"u'no uuid'",
		] {
			let rid = parse(&GraphqlValue::String(text.into()), &["home".into()], &tables());
			assert_eq!(rid.unwrap(), RecordId::new("home".into(), text.to_owned()), "{text}");
		}
	}

	#[test]
	fn an_id_without_its_quotes_still_names_its_record() {
		assert_eq!(home("home:with-dash").unwrap(), "home:`with-dash`");
		assert_eq!(home("home:a:b").unwrap(), "home:`a:b`");
		assert_eq!(home("home:007").unwrap(), "home:`007`");
		assert_eq!(home("home:-5a").unwrap(), "home:`-5a`");
	}

	#[test]
	fn the_declared_kind_of_the_key_decides_how_a_bare_key_reads() {
		assert_eq!(in_table("city", "1").unwrap(), "city:`1`");
		assert_eq!(in_table("city", "city:1").unwrap(), "city:`1`");
		let uuid = "0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11";
		assert_eq!(in_table("log", uuid).unwrap(), format!("log:u'{uuid}'"));
		assert_eq!(in_table("log", &format!("log:{uuid}")).unwrap(), format!("log:u'{uuid}'"));
		assert_eq!(in_table("log", "x").unwrap(), "log:x");
	}

	#[test]
	fn an_id_of_another_table_is_refused_only_when_the_api_shows_that_table() {
		assert_eq!(
			home("host:1").unwrap_err(),
			"Error resolving request: `host:1` is the id of a record of `host`, where one of \
			 `home` is expected"
		);
		// `secret` may or may not be a table. The answer is the same as for any other text.
		assert_eq!(home("secret:1").unwrap(), "home:`secret:1`");
		assert_eq!(home("nothing:1").unwrap(), "home:`nothing:1`");
	}

	#[test]
	fn several_tables_need_the_whole_id() {
		let targets = ["home".into(), "host".into()];
		let read = |text: &str| {
			parse(&GraphqlValue::String(text.to_owned()), &targets, &tables())
				.map(|rid| rid.to_sql())
				.map_err(|error| error.to_string())
		};
		assert_eq!(read("host:1").unwrap(), "host:1");
		assert_eq!(read("home:with-dash").unwrap(), "home:`with-dash`");
		for text in ["1", "secret:1", "city:a"] {
			assert!(read(text).unwrap_err().contains("`home` or `host`"), "{text}");
		}
	}

	#[test]
	fn what_is_no_id_is_refused() {
		for val in [
			GraphqlValue::Null,
			GraphqlValue::Boolean(true),
			GraphqlValue::Number(Number::from_f64(1.5).unwrap()),
			GraphqlValue::List(vec![]),
			GraphqlValue::String(String::new()),
		] {
			assert!(parse(&val, &["home".into()], &tables()).is_err(), "{val}");
		}
		assert!(parse(&GraphqlValue::String("nonsense".into()), &[], &tables()).is_err());
	}
}
