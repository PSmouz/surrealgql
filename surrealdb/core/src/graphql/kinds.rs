//! What GraphQL can say of a SurrealQL type.
//!
//! GraphQL has enums and unions of object types, and no other union: `int | string` has no GraphQL
//! type of its own. [`simplify`] finds the closest kind GraphQL can express. The schema names the
//! type of a field after it and the resolvers build their values from it, so a value always has the
//! type its field promises.

use std::collections::BTreeMap;

use surrealdb_strand::Strand;

use crate::expr::Kind;
use crate::expr::kind::KindLiteral;
use crate::val::TableName;

/// The closest kind GraphQL can express for `kind`, and whether a value of it may be missing.
///
/// The kind is a union only when it is one of several string literals, which is an enum. Otherwise
/// a union becomes what its members have in common: one kind, any number, a record of any of the
/// tables, any of the geometries, a list of any of the elements. Members with nothing in common
/// give `any`.
pub(crate) fn simplify(kind: &Kind) -> (Kind, bool) {
	let mut members = Vec::new();
	collect_members(kind, &mut members);
	let optional = members.iter().any(|kind| matches!(kind, Kind::Null) || kind.can_be_none());
	members.retain(|kind| !matches!(kind, Kind::None | Kind::Null));

	if members.len() > 1 && members.iter().all(|kind| string_literal(kind).is_some()) {
		return (Kind::Either(members), optional);
	}
	let mut kinds: Vec<Kind> = Vec::with_capacity(members.len());
	for kind in members {
		let kind = if let Kind::Literal(literal) = &kind {
			literal_to_base_kind(literal)
		} else {
			kind
		};
		if !kinds.contains(&kind) {
			kinds.push(kind);
		}
	}
	let kind = match kinds.len() {
		0 => Kind::Null,
		1 => kinds.remove(0),
		_ => common_kind(&kinds),
	};
	(kind, optional)
}

/// The members of a union, with those of the unions in it, each once.
fn collect_members(kind: &Kind, out: &mut Vec<Kind>) {
	if let Kind::Either(members) = kind {
		for member in members {
			collect_members(member, out);
		}
	} else if !out.contains(kind) {
		out.push(kind.clone());
	}
}

/// What several kinds have in common.
fn common_kind(kinds: &[Kind]) -> Kind {
	if kinds.iter().all(Kind::is_numeric) {
		return Kind::Number;
	}
	// A record or geometry kind that names nothing stands for all of them.
	if let Some(tables) = common_list(kinds, |kind| {
		if let Kind::Record(tables) = kind {
			Some(tables)
		} else {
			None
		}
	}) {
		return Kind::Record(tables);
	}
	if let Some(shapes) = common_list(kinds, |kind| {
		if let Kind::Geometry(shapes) = kind {
			Some(shapes)
		} else {
			None
		}
	}) {
		return Kind::Geometry(shapes);
	}
	match kinds.iter().map(|kind| element(kind).cloned()).collect::<Option<Vec<_>>>() {
		Some(elements) => Kind::Array(Box::new(Kind::Either(elements)), None),
		None => Kind::Any,
	}
}

/// The names in all of `kinds`, or none when one of them has none. `None` when `names` does not
/// apply to every kind.
fn common_list<T: Clone + PartialEq>(
	kinds: &[Kind],
	names: impl Fn(&Kind) -> Option<&Vec<T>>,
) -> Option<Vec<T>> {
	let lists = kinds.iter().map(names).collect::<Option<Vec<_>>>()?;
	let mut out: Vec<T> = Vec::new();
	if lists.iter().any(|list| list.is_empty()) {
		return Some(out);
	}
	for name in lists.into_iter().flatten() {
		if !out.contains(name) {
			out.push(name.clone());
		}
	}
	Some(out)
}

/// The kind of value a literal is.
pub(crate) fn literal_to_base_kind(literal: &KindLiteral) -> Kind {
	match literal {
		KindLiteral::String(_) => Kind::String,
		KindLiteral::Integer(_) => Kind::Int,
		KindLiteral::Float(_) => Kind::Float,
		KindLiteral::Decimal(_) => Kind::Decimal,
		KindLiteral::Duration(_) => Kind::Duration,
		KindLiteral::Bool(_) => Kind::Bool,
		KindLiteral::Object(_) => Kind::Object,
		KindLiteral::Array(kinds) => {
			let len = Some(kinds.len() as u64);
			if let Some(first) = kinds.first()
				&& kinds.iter().all(|k| k == first)
			{
				Kind::Array(Box::new(first.clone()), len)
			} else {
				// tuple-like literal arrays are represented as array<any> for GraphQL then
				// validated
				Kind::Array(Box::new(Kind::Any), len)
			}
		}
	}
}

fn string_literal(kind: &Kind) -> Option<&str> {
	if let Kind::Literal(KindLiteral::String(text)) = kind {
		Some(text.as_str())
	} else {
		None
	}
}

/// The values of the enum a [simplified](simplify) kind is, or `None` for any other kind.
pub(crate) fn enum_literals(kind: &Kind) -> Option<Vec<&str>> {
	if let Kind::Either(members) = kind {
		members.iter().map(string_literal).collect()
	} else {
		None
	}
}

/// The kind of the elements of a list or set.
pub(crate) fn element(kind: &Kind) -> Option<&Kind> {
	if let Kind::Array(inner, _) | Kind::Set(inner, _) = kind {
		Some(inner)
	} else {
		None
	}
}

/// How many lists deep the values of `kind` are, and what they are down there.
pub(crate) fn innermost(kind: &Kind) -> (usize, Kind) {
	let (kind, _) = simplify(kind);
	if let Some(element) = element(&kind) {
		let (lists, kind) = innermost(element);
		(lists + 1, kind)
	} else {
		(0, kind)
	}
}

/// `kind` with `inner` in place of `any` below `lists` lists, which is how `array` and
/// `x.* TYPE string` together are a list of strings. Everything else stays.
pub(crate) fn fill_in(kind: &Kind, lists: usize, inner: &Kind) -> Kind {
	if lists == 0 {
		return if matches!(kind, Kind::Any) {
			inner.clone()
		} else {
			kind.clone()
		};
	}
	if let Kind::Array(element, len) = kind {
		Kind::Array(Box::new(fill_in(element, lists - 1, inner)), *len)
	} else if let Kind::Set(element, len) = kind {
		Kind::Set(Box::new(fill_in(element, lists - 1, inner)), *len)
	} else if let Kind::Either(members) = kind {
		Kind::Either(members.iter().map(|member| fill_in(member, lists, inner)).collect())
	} else {
		kind.clone()
	}
}

/// The fields of the objects that are `lists` lists deep in `kind`, as far as `kind` spells them
/// out: `a` and `b` for `option<array<{ a: int, b: string }>>`.
///
/// A union of several such objects has the fields of all of them. One that only some have may be
/// missing.
pub(crate) fn literal_fields(kind: &Kind, lists: usize) -> Vec<(String, Kind)> {
	let mut objects = Vec::new();
	collect_objects(kind, lists, &mut objects);
	let mut fields: Vec<(&Strand, Vec<Kind>)> = Vec::new();
	for (key, kind) in objects.iter().flatten().flat_map(|object| object.iter()) {
		match fields.iter_mut().find(|(known, _)| *known == key) {
			Some((_, kinds)) => kinds.push(kind.clone()),
			None => fields.push((key, vec![kind.clone()])),
		}
	}
	fields
		.into_iter()
		.map(|(key, mut kinds)| {
			if kinds.len() < objects.len() {
				kinds.push(Kind::None);
			}
			let kind = if kinds.len() == 1 {
				kinds.remove(0)
			} else {
				Kind::Either(kinds)
			};
			(key.as_str().to_owned(), kind)
		})
		.collect()
}

/// The objects `lists` lists deep in `kind`, each with its fields when it spells them out.
fn collect_objects<'a>(
	kind: &'a Kind,
	lists: usize,
	out: &mut Vec<Option<&'a BTreeMap<Strand, Kind>>>,
) {
	if let Kind::Either(members) = kind {
		for member in members {
			collect_objects(member, lists, out);
		}
	} else if let Kind::Literal(KindLiteral::Array(elements)) = kind {
		if lists > 0 {
			for element in elements {
				collect_objects(element, lists - 1, out);
			}
		}
	} else if let Some(element) = element(kind) {
		if lists > 0 {
			collect_objects(element, lists - 1, out);
		}
	} else if lists == 0 {
		if let Kind::Literal(KindLiteral::Object(fields)) = kind {
			out.push(Some(fields));
		} else if matches!(kind, Kind::Object) {
			out.push(None);
		}
	}
}

/// The tables the records in `kind` belong to, when it is a record, or a list of records at any
/// depth. Empty for a record of any table.
pub(crate) fn linked_tables(kind: &Kind) -> Option<Vec<TableName>> {
	let (kind, _) = simplify(kind);
	if let Kind::Record(tables) = kind {
		Some(tables)
	} else {
		linked_tables(element(&kind)?)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn text(value: &str) -> Kind {
		Kind::Literal(KindLiteral::String(value.into()))
	}

	fn record(tables: &[&str]) -> Kind {
		Kind::Record(tables.iter().map(|table| (*table).into()).collect())
	}

	fn array(inner: Kind) -> Kind {
		Kind::Array(Box::new(inner), None)
	}

	#[test]
	fn absence_is_a_flag_and_no_kind() {
		assert_eq!(simplify(&Kind::String), (Kind::String, false));
		for absent in [Kind::None, Kind::Null] {
			assert_eq!(simplify(&absent), (Kind::Null, true));
			assert_eq!(simplify(&Kind::Either(vec![absent, Kind::String])), (Kind::String, true));
		}
		assert_eq!(simplify(&Kind::Any), (Kind::Any, true));
	}

	#[test]
	fn string_literals_are_an_enum() {
		let kind = Kind::Either(vec![text("a"), Kind::None, Kind::Either(vec![text("b")])]);
		let (kind, optional) = simplify(&kind);
		assert!(optional);
		assert_eq!(enum_literals(&kind), Some(vec!["a", "b"]));
		// One literal is no choice, and a literal beside `string` says nothing.
		assert_eq!(simplify(&text("a")), (Kind::String, false));
		assert_eq!(simplify(&Kind::Either(vec![text("a"), Kind::String])), (Kind::String, false));
	}

	#[test]
	fn a_union_becomes_what_its_members_share() {
		for (members, expected) in [
			(vec![Kind::Int, Kind::Decimal], Kind::Number),
			(
				vec![
					Kind::Literal(KindLiteral::Integer(1)),
					Kind::Literal(KindLiteral::Integer(2)),
				],
				Kind::Int,
			),
			(vec![record(&["a", "b"]), record(&["b", "c"])], record(&["a", "b", "c"])),
			(vec![record(&["a"]), record(&[])], record(&[])),
			(
				vec![array(Kind::Int), array(Kind::String)],
				array(Kind::Either(vec![Kind::Int, Kind::String])),
			),
			(vec![Kind::Int, Kind::String], Kind::Any),
			(vec![record(&["a"]), Kind::String], Kind::Any),
			(vec![text("auto"), Kind::Int], Kind::Any),
		] {
			assert_eq!(simplify(&Kind::Either(members)), (expected, false));
		}
	}

	#[test]
	fn the_innermost_kind_is_below_every_list() {
		assert_eq!(innermost(&Kind::Int), (0, Kind::Int));
		assert_eq!(innermost(&Kind::option(array(array(Kind::Object)))), (2, Kind::Object));
		assert_eq!(innermost(&array(Kind::Any)), (1, Kind::Any));
	}

	#[test]
	fn an_element_definition_only_says_what_the_list_does_not() {
		assert_eq!(fill_in(&array(Kind::Any), 1, &Kind::String), array(Kind::String));
		assert_eq!(fill_in(&array(Kind::Int), 1, &Kind::String), array(Kind::Int));
		assert_eq!(
			fill_in(&Kind::option(array(Kind::Any)), 1, &Kind::String),
			Kind::option(array(Kind::String))
		);
		assert_eq!(fill_in(&Kind::Int, 1, &Kind::String), Kind::Int);
	}

	#[test]
	fn literal_objects_have_the_fields_of_all_of_them() {
		let object = |fields: &[(&str, Kind)]| {
			Kind::Literal(KindLiteral::Object(
				fields.iter().map(|(key, kind)| ((*key).into(), kind.clone())).collect(),
			))
		};
		let point = object(&[("x", Kind::Int), ("y", Kind::Int)]);
		assert_eq!(
			literal_fields(&Kind::option(array(point.clone())), 1),
			[("x".to_owned(), Kind::Int), ("y".to_owned(), Kind::Int)]
		);
		assert_eq!(literal_fields(&point, 1), []);
		let named = object(&[("name", Kind::String), ("x", Kind::Float)]);
		assert_eq!(
			literal_fields(&Kind::Either(vec![point, named]), 0),
			[
				("x".to_owned(), Kind::Either(vec![Kind::Int, Kind::Float])),
				("y".to_owned(), Kind::Either(vec![Kind::Int, Kind::None])),
				("name".to_owned(), Kind::Either(vec![Kind::String, Kind::None])),
			]
		);
		// An object that may hold anything need not have the fields of the other.
		assert_eq!(
			literal_fields(&Kind::Either(vec![Kind::Object, object(&[("x", Kind::Int)])]), 0),
			[("x".to_owned(), Kind::Either(vec![Kind::Int, Kind::None]))]
		);
	}

	#[test]
	fn links_are_found_through_lists() {
		assert_eq!(linked_tables(&Kind::String), None);
		assert_eq!(linked_tables(&record(&["a"])), Some(vec!["a".into()]));
		assert_eq!(
			linked_tables(&Kind::option(array(record(&["a", "b"])))),
			Some(vec!["a".into(), "b".into()])
		);
	}
}
