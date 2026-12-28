//! The documents rows were stored as, frozen.
//!
//! Each entry of [`fixtures`] is one stored document of one kind at one version, written out field
//! by field and not produced by the encoder, with the row it decodes to today. The `document` of an
//! entry is **frozen**: never edit one, and never change one to make a test pass. A test that fails
//! here says the code can no longer read, or no longer writes, what a release stored; the repair is
//! in the code or in a new [`Version`], never in a document. The `row` is the current in-memory
//! value the document decodes to, and follows the type: a field added to a [`Row`] variant is added
//! to the `row` of the entries of that kind with the value the document's absence of it decodes to.
//!
//! The entries only grow:
//!
//! - a new [`Version`] adds an entry for every kind at that version;
//! - a field added to a payload without a new version adds an entry, below the earlier ones, that
//!   shows the document with the field; the earlier entries must keep decoding;
//! - a new kind adds an entry at every version in [`READ_VERSIONS`].
//!
//! The newest entry of a kind at [`WRITE_VERSION`] is what the encoder must write.

use super::{Datum, GeneratedColumnMode, Key, Kind, READ_VERSIONS, Row, Version, WRITE_VERSION};
use crate::catalog::ReferentialAction;

/// A stored document, and what it holds.
pub(super) struct Fixture {
	pub(super) kind: Kind,
	pub(super) version: Version,
	pub(super) key: Key,
	pub(super) document: Datum,
	pub(super) row: Row,
}

fn text(value: &str) -> Datum {
	Datum::Text(value.to_owned())
}

fn texts(values: &[&str]) -> Datum {
	Datum::List(values.iter().map(|value| text(value)).collect())
}

/// The envelope of a document of `version`.
fn document(kind: &str, key: &Key, version: i64, payload: Datum) -> Datum {
	Datum::object([
		("kind", text(kind)),
		("table", text(&key.table)),
		("name", text(&key.name)),
		("version", Datum::Int(version)),
		("payload", payload),
	])
}

/// Every frozen document, oldest first within a kind.
pub(super) fn fixtures() -> Vec<Fixture> {
	let mut all = Vec::new();

	let key = Key::event("orders", "total_positive");
	all.push(Fixture {
		kind: Kind::Check,
		version: Version::V1,
		document: document(
			"check",
			&key,
			1,
			Datum::object([("definition", text("CHECK (total > 0)"))]),
		),
		key,
		row: Row::Check {
			definition: "CHECK (total > 0)".to_owned(),
		},
	});

	let key = Key::index("room", "room_no_overlap");
	all.push(Fixture {
		kind: Kind::Exclusion,
		version: Version::V1,
		document: document("exclusion", &key, 1, Datum::object([("method", text("gist"))])),
		key,
		row: Row::Exclusion {
			method: "gist".to_owned(),
		},
	});

	let key = Key::event("child", "child_parent_fk");
	all.push(Fixture {
		kind: Kind::ForeignKey,
		version: Version::V1,
		document: document(
			"foreign-key",
			&key,
			1,
			Datum::object([
				("columns", texts(&["a", "b"])),
				("target", text("parent")),
				("targetColumns", texts(&["x", "y"])),
				("onDelete", text("c")),
				("onUpdate", text("r")),
			]),
		),
		key,
		row: Row::ForeignKey {
			columns: vec!["a".to_owned(), "b".to_owned()],
			target: "parent".to_owned(),
			target_columns: vec!["x".to_owned(), "y".to_owned()],
			on_delete: ReferentialAction::Cascade,
			on_update: ReferentialAction::Restrict,
			deferrable: false,
			initially_deferred: false,
		},
	});

	let key = Key::event("child", "child_parent_deferred_fk");
	all.push(Fixture {
		kind: Kind::ForeignKey,
		version: Version::V1,
		document: document(
			"foreign-key",
			&key,
			1,
			Datum::object([
				("columns", texts(&["a", "b"])),
				("target", text("parent")),
				("targetColumns", texts(&["x", "y"])),
				("onDelete", text("a")),
				("onUpdate", text("a")),
				("deferrable", Datum::Bool(true)),
				("initiallyDeferred", Datum::Bool(true)),
			]),
		),
		key,
		row: Row::ForeignKey {
			columns: vec!["a".to_owned(), "b".to_owned()],
			target: "parent".to_owned(),
			target_columns: vec!["x".to_owned(), "y".to_owned()],
			on_delete: ReferentialAction::NoAction,
			on_update: ReferentialAction::NoAction,
			deferrable: true,
			initially_deferred: true,
		},
	});

	let key = Key::index("child", "fk_idx:child_parent_fk");
	all.push(Fixture {
		kind: Kind::HiddenIndex,
		version: Version::V1,
		document: document("hidden-index", &key, 1, Datum::object([])),
		key,
		row: Row::HiddenIndex,
	});

	let key = Key::table("totals");
	all.push(Fixture {
		kind: Kind::MaterializedView,
		version: Version::V1,
		document: document(
			"materialized-view",
			&key,
			1,
			Datum::object([
				("sources", texts(&["orders"])),
				("reads", texts(&["orders.total"])),
				("readsComplete", Datum::Bool(true)),
				("columns", texts(&["sum"])),
			]),
		),
		key,
		row: Row::MaterializedView {
			sources: vec!["orders".to_owned()],
			reads: vec!["orders.total".to_owned()],
			complete: true,
			columns: vec!["sum".to_owned()],
			sql: None,
		},
	});

	let key = Key::index("articles", "ft_body__2");
	all.push(Fixture {
		kind: Kind::FulltextMember,
		version: Version::V1,
		document: document(
			"fulltext-member",
			&key,
			1,
			Datum::object([("index", text("ft_body")), ("position", Datum::Int(1))]),
		),
		key,
		row: Row::FulltextMember {
			index: "ft_body".to_owned(),
			position: 1,
		},
	});

	let key = Key::schema("analytics");
	all.push(Fixture {
		kind: Kind::Schema,
		version: Version::V1,
		document: document("schema", &key, 1, Datum::object([])),
		key,
		row: Row::Schema,
	});

	let key = Key::field("orders", "total_cents");
	all.push(Fixture {
		kind: Kind::ColumnGenerated,
		version: Version::V1,
		document: document(
			"column-generated",
			&key,
			1,
			Datum::object([("mode", text("stored")), ("expression", text("(price * qty)"))]),
		),
		key,
		row: Row::ColumnGenerated {
			mode: GeneratedColumnMode::Stored,
			expression: Some("(price * qty)".to_owned()),
			identity: None,
		},
	});

	let key = Key::object_comment("index", "orders_total_idx");
	all.push(Fixture {
		kind: Kind::ObjectComment,
		version: Version::V1,
		document: document(
			"object-comment",
			&key,
			1,
			Datum::object([("comment", text("lookup by total"))]),
		),
		key,
		row: Row::ObjectComment {
			comment: "lookup by total".to_owned(),
		},
	});

	let key = Key::table("sessions");
	all.push(Fixture {
		kind: Kind::RecordIdColumn,
		version: Version::V1,
		document: document(
			"record-id-column",
			&key,
			1,
			Datum::object([("column", text("session_id"))]),
		),
		key,
		row: Row::RecordIdColumn {
			column: "session_id".to_owned(),
		},
	});

	let key = Key::column_order("accounts");
	all.push(Fixture {
		kind: Kind::ColumnOrder,
		version: Version::V1,
		document: document(
			"column-order",
			&key,
			1,
			Datum::object([("columns", texts(&["aid", "bid", "abalance", "filler"]))]),
		),
		key,
		row: Row::ColumnOrder {
			columns: vec![
				"aid".to_owned(),
				"bid".to_owned(),
				"abalance".to_owned(),
				"filler".to_owned(),
			],
		},
	});

	let key = Key::collation("accounts", "email");
	all.push(Fixture {
		kind: Kind::ColumnCollation,
		version: Version::V1,
		document: document(
			"column-collation",
			&key,
			1,
			Datum::object([("collation", text("utf8mb4_0900_ai_ci"))]),
		),
		key,
		row: Row::ColumnCollation {
			collation: "utf8mb4_0900_ai_ci".to_owned(),
		},
	});

	let key = Key::grant("orders", "alice");
	all.push(Fixture {
		kind: Kind::TableGrant,
		version: Version::V1,
		document: document(
			"table-grant",
			&key,
			1,
			Datum::object([
				("privileges", texts(&["SELECT"])),
				("columnPrivileges", texts(&["UPDATE:status"])),
			]),
		),
		key,
		row: Row::TableGrant {
			privileges: vec!["SELECT".to_owned()],
			column_privileges: vec!["UPDATE:status".to_owned()],
		},
	});

	let key = Key::rls("orders");
	all.push(Fixture {
		kind: Kind::TableRls,
		version: Version::V1,
		document: document(
			"table-rls",
			&key,
			1,
			Datum::object([
				("enabled", Datum::Bool(true)),
				("forced", Datum::Bool(false)),
				("aclEnforced", Datum::Bool(true)),
			]),
		),
		key,
		row: Row::TableRls {
			enabled: true,
			forced: false,
			acl_enforced: true,
		},
	});

	let key = Key::policy("orders", "tenant_isolation");
	all.push(Fixture {
		kind: Kind::RlsPolicy,
		version: Version::V1,
		document: document(
			"rls-policy",
			&key,
			1,
			Datum::object([
				("permissive", Datum::Bool(true)),
				("command", text("ALL")),
				("roles", texts(&["PUBLIC"])),
				("usingExpr", text("tenant_id = current_user")),
				("checkExpr", text("tenant_id = current_user")),
			]),
		),
		key,
		row: Row::RlsPolicy {
			permissive: true,
			command: "ALL".to_owned(),
			roles: vec!["PUBLIC".to_owned()],
			using_expr: Some("tenant_id = current_user".to_owned()),
			check_expr: Some("tenant_id = current_user".to_owned()),
		},
	});

	let key = Key::role("app_user");
	all.push(Fixture {
		kind: Kind::Role,
		version: Version::V1,
		document: document(
			"role",
			&key,
			1,
			Datum::object([
				("superuser", Datum::Bool(false)),
				("inherit", Datum::Bool(true)),
				("createRole", Datum::Bool(false)),
				("createDb", Datum::Bool(true)),
				("canLogin", Datum::Bool(true)),
				("replication", Datum::Bool(false)),
				("bypassRls", Datum::Bool(false)),
				("connLimit", Datum::Int(-1)),
			]),
		),
		key,
		row: Row::Role {
			superuser: false,
			inherit: true,
			create_role: false,
			create_db: true,
			can_login: true,
			replication: false,
			bypass_rls: false,
			conn_limit: -1,
		},
	});

	let key = Key::sql_view("active_orders");
	all.push(Fixture {
		kind: Kind::SqlView,
		version: Version::V1,
		document: document(
			"sql-view",
			&key,
			1,
			Datum::object([
				("dialect", Datum::Text("pgsql".to_owned())),
				("sql", Datum::Text("SELECT id, name FROM users".to_owned())),
				("columns", Datum::of_texts(&["id".to_owned(), "name".to_owned()])),
				("sources", Datum::of_texts(&["users".to_owned()])),
				("virtualView", Datum::Bool(true)),
			]),
		),
		key,
		row: Row::SqlView {
			dialect: "pgsql".to_owned(),
			sql: "SELECT id, name FROM users".to_owned(),
			columns: vec!["id".to_owned(), "name".to_owned()],
			sources: vec!["users".to_owned()],
			virtual_view: true,
		},
	});

	let key = Key::sequence("invoice_seq");
	all.push(Fixture {
		kind: Kind::SequenceMeta,
		version: Version::V1,
		document: document(
			"sequence-meta",
			&key,
			1,
			Datum::object([
				("schema", Datum::Text("public".to_owned())),
				("dataType", Datum::Text("bigint".to_owned())),
				("start", Datum::Int(10)),
				("increment", Datum::Int(2)),
				("minValue", Datum::Int(1)),
				("maxValue", Datum::Int(1000)),
				("cache", Datum::Int(5)),
				("cycle", Datum::Bool(true)),
			]),
		),
		key,
		row: Row::SequenceMeta {
			schema: "public".to_owned(),
			data_type: "bigint".to_owned(),
			start: 10,
			increment: 2,
			min_value: 1,
			max_value: 1000,
			cache: 5,
			cycle: true,
		},
	});

	let key = Key::index_meta("users", "users_name_idx");
	all.push(Fixture {
		kind: Kind::IndexMeta,
		version: Version::V1,
		document: document(
			"index-meta",
			&key,
			1,
			Datum::object([
				("method", Datum::Text("btree".to_owned())),
				("options", Datum::of_texts(&["fillfactor=70".to_owned()])),
				("columnOptions", Datum::of_ints(&[1])),
				("opclasses", Datum::of_texts(&["text_pattern_ops".to_owned()])),
				("keySql", Datum::of_texts(&["lower(name)".to_owned()])),
				("whereSql", Datum::Text("active = true".to_owned())),
			]),
		),
		key,
		row: Row::IndexMeta {
			method: "btree".to_owned(),
			options: vec!["fillfactor=70".to_owned()],
			column_options: vec![1],
			opclasses: vec!["text_pattern_ops".to_owned()],
			key_sql: vec!["lower(name)".to_owned()],
			where_sql: Some("active = true".to_owned()),
			is_unique_constraint: false,
		},
	});

	let key = Key::primary_key("users");
	all.push(Fixture {
		kind: Kind::PrimaryKeyName,
		version: Version::V1,
		document: document(
			"primary-key-name",
			&key,
			1,
			Datum::object([("name", Datum::Text("custom_users_pk".to_owned()))]),
		),
		key,
		row: Row::PrimaryKeyName {
			name: "custom_users_pk".to_owned(),
		},
	});

	let key = Key::link_meta("posts", "author_id");
	all.push(Fixture {
		kind: Kind::LinkForeignKeyActions,
		version: Version::V1,
		document: document(
			"link-fk-actions",
			&key,
			1,
			Datum::object([
				("onDelete", Datum::Text("r".to_owned())),
				("onUpdate", Datum::Text("c".to_owned())),
			]),
		),
		key,
		row: Row::LinkForeignKeyActions {
			on_delete: ReferentialAction::Restrict,
			on_update: ReferentialAction::Cascade,
		},
	});

	all
}

/// `datum` with the fields of every object in key order, so two documents compare by what they
/// hold and not by the order their fields were written in.
fn canonical(datum: &Datum) -> Datum {
	match datum {
		Datum::Map(fields) => {
			let mut fields: Vec<(String, Datum)> =
				fields.iter().map(|(name, value)| (name.clone(), canonical(value))).collect();
			fields.sort_by(|left, right| left.0.cmp(&right.0));
			Datum::Map(fields)
		}
		Datum::List(items) => Datum::List(items.iter().map(canonical).collect()),
		Datum::Text(_) | Datum::Int(_) | Datum::Bool(_) => datum.clone(),
	}
}

#[test]
fn every_kind_has_a_frozen_document_at_every_version_that_is_read() {
	let all = fixtures();
	for kind in Kind::ALL {
		for version in READ_VERSIONS {
			assert!(
				all.iter().any(|fixture| fixture.kind == kind && fixture.version == *version),
				"no frozen document of the kind `{}` at version {}",
				kind.name(),
				version.number()
			);
		}
	}
}

#[test]
fn every_frozen_document_is_of_the_kind_and_version_it_says_and_the_object_of_its_key() {
	for fixture in fixtures() {
		let at = format!("{} v{}", fixture.kind.name(), fixture.version.number());
		assert_eq!(fixture.document.get("kind").and_then(Datum::text), Some(fixture.kind.name()));
		assert_eq!(
			fixture.document.get("version").and_then(Datum::int),
			Some(fixture.version.number()),
			"{at}"
		);
		assert_eq!(fixture.key.object, fixture.kind.object(), "{at}");
		assert_eq!(fixture.row.kind(), fixture.kind, "{at}");
	}
}

#[test]
fn every_frozen_document_is_read_back_as_the_row_it_holds() {
	for fixture in fixtures() {
		assert_eq!(
			Row::of_document(&fixture.key, &fixture.document),
			Some(fixture.row.clone()),
			"{} v{}",
			fixture.kind.name(),
			fixture.version.number()
		);
	}
}

#[test]
fn the_newest_frozen_document_at_the_write_version_is_what_a_row_is_written_as() {
	let all = fixtures();
	for kind in Kind::ALL {
		let newest = all
			.iter()
			.rev()
			.find(|fixture| fixture.kind == kind && fixture.version == WRITE_VERSION)
			.unwrap_or_else(|| {
				panic!("no frozen document of `{}` at the write version", kind.name())
			});
		assert_eq!(
			canonical(&newest.row.document(&newest.key)),
			canonical(&newest.document),
			"a `{}` row is no longer written as its frozen document: a field added to a payload \
			 needs a new frozen document, and a change of shape needs a new version",
			kind.name()
		);
	}
}
