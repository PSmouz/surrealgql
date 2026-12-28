//! The `pg_tables` and `pg_indexes` views: the tables of the database, and the indexes of its
//! tables and materialized views, one row each.
//!
//! Both read the same relations, with the same oids and the same index names, as `pg_class`,
//! `pg_index` and `pg_get_indexdef` do, so a client that joins the views to those catalogs finds
//! one set of objects.

use std::collections::HashMap;

use surrealdb_expr::expr::logical::LogicalExpr;

use super::{bool_val, null_val, relation_display, row, str_val};
use crate::catalog::relations::{index_definitions, oid_of_table, user_indexes};
use crate::catalog::{RelationKind, TableSchema};

/// The columns of `pg_tables`.
pub(super) const TABLES_COLUMNS: &[&str] = &[
	"schemaname",
	"tablename",
	"tableowner",
	"tablespace",
	"hasindexes",
	"hasrules",
	"hastriggers",
	"rowsecurity",
];

/// The columns of `pg_indexes`.
pub(super) const INDEXES_COLUMNS: &[&str] =
	&["schemaname", "tablename", "indexname", "tablespace", "indexdef"];

/// The owner every relation of the database lists.
const OWNER: &str = "root";

/// The rows of `pg_tables`: the ordinary tables of `tables`. A view, plain or materialized, is a
/// relation of its own kind and is not one of them.
pub(super) fn tables_rows(tables: &[TableSchema]) -> Vec<LogicalExpr> {
	let indexed: Vec<i64> = user_indexes(tables).into_iter().map(|index| index.table_oid).collect();
	tables
		.iter()
		.enumerate()
		.filter(|(_, table)| table.kind() == RelationKind::Table)
		.map(|(position, table)| {
			let (schemaname, tablename) = relation_display(table);
			row(vec![
				("schemaname", str_val(schemaname)),
				("tablename", str_val(tablename)),
				("tableowner", str_val(OWNER)),
				("tablespace", null_val()),
				("hasindexes", bool_val(indexed.contains(&oid_of_table(position)))),
				("hasrules", bool_val(false)),
				("hastriggers", bool_val(false)),
				("rowsecurity", bool_val(false)),
			])
		})
		.collect()
}

/// The rows of `pg_indexes`: the indexes of the tables and materialized views of `tables`, each
/// with the definition `pg_get_indexdef` answers for it. A plain view has no index.
pub(super) fn indexes_rows(tables: &[TableSchema]) -> Vec<LogicalExpr> {
	let definitions: HashMap<i64, String> = index_definitions(tables).into_iter().collect();
	user_indexes(tables)
		.into_iter()
		.filter_map(|index| {
			let position = usize::try_from(index.table_oid - oid_of_table(0)).ok()?;
			let table = tables.get(position)?;
			if table.kind() == RelationKind::View {
				return None;
			}
			let (schemaname, tablename) = relation_display(table);
			Some(row(vec![
				("schemaname", str_val(schemaname)),
				("tablename", str_val(tablename)),
				("indexname", str_val(&index.name)),
				("tablespace", null_val()),
				("indexdef", str_val(definitions.get(&index.oid)?)),
			]))
		})
		.collect()
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::system::{
		get_system_table_rows, get_system_table_schema, is_system_catalog_table, lists_user_tables,
	};
	use crate::{ColumnInfo, IndexInfo};

	fn field<'a>(row: &'a LogicalExpr, name: &str) -> &'a LogicalExpr {
		let LogicalExpr::Object(fields) = row else {
			panic!("a row is an object");
		};
		&fields.iter().find(|(key, _)| key == name).expect("the row has the field").1
	}

	fn id_column() -> Vec<ColumnInfo> {
		vec![ColumnInfo::new("id", 0), ColumnInfo::new("amount", 1)]
	}

	/// A table with a plain and a unique index, one without, a plain view and a materialized view
	/// with an index.
	fn database() -> Vec<TableSchema> {
		vec![
			TableSchema::new("orders", id_column()).with_schema("public").with_indexes(vec![
				IndexInfo {
					name: "orders_amount_idx".to_owned(),
					columns: vec!["amount".to_owned()],
					unique: false,
					..Default::default()
				},
				IndexInfo {
					name: "orders_amount_uniq".to_owned(),
					columns: vec!["amount".to_owned()],
					unique: true,
					..Default::default()
				},
			]),
			TableSchema::new("notes", vec![ColumnInfo::new("body", 0)]).with_schema("public"),
			TableSchema::new("big_orders", id_column())
				.with_schema("public")
				.with_view_over(vec!["orders".to_owned()]),
			TableSchema::new("order_totals", id_column())
				.with_schema("public")
				.with_view_over(vec!["orders".to_owned()])
				.with_indexes(vec![IndexInfo {
					name: "order_totals_amount_idx".to_owned(),
					columns: vec!["amount".to_owned()],
					unique: false,
					..Default::default()
				}])
				.as_materialized(),
		]
	}

	fn column_names(table: &TableSchema) -> Vec<&str> {
		table.columns.iter().map(|column| column.name.as_str()).collect()
	}

	#[test]
	fn the_views_have_the_columns_of_postgres_however_they_are_named() {
		for schema in [None, Some("pg_catalog")] {
			assert!(is_system_catalog_table(schema, "pg_tables"), "{schema:?}");
			assert!(is_system_catalog_table(schema, "pg_indexes"), "{schema:?}");
			let tables = get_system_table_schema(schema, "pg_tables").expect("a schema");
			assert_eq!(tables.schema.as_deref(), Some("pg_catalog"));
			assert_eq!(column_names(&tables), TABLES_COLUMNS);
			let indexes = get_system_table_schema(schema, "pg_indexes").expect("a schema");
			assert_eq!(indexes.schema.as_deref(), Some("pg_catalog"));
			assert_eq!(column_names(&indexes), INDEXES_COLUMNS);
		}
		let tables = get_system_table_schema(None, "pg_catalog.pg_tables").expect("a schema");
		for flag in ["hasindexes", "hasrules", "hastriggers", "rowsecurity"] {
			let column = tables.columns.iter().find(|c| c.name == flag).expect("a column");
			assert_eq!(column.data_type.as_deref(), Some("boolean"), "{flag}");
		}
	}

	#[test]
	fn both_views_list_the_tables_of_the_database() {
		for name in ["pg_tables", "pg_indexes"] {
			assert!(lists_user_tables(None, name), "{name}");
			assert!(lists_user_tables(Some("pg_catalog"), name), "{name}");
		}
	}

	#[test]
	fn pg_tables_lists_the_ordinary_tables_and_no_view() {
		let rows = get_system_table_rows(None, "pg_tables", &database(), "test").expect("rows");
		let listed: Vec<_> = rows.iter().map(|row| field(row, "tablename").clone()).collect();
		assert_eq!(listed, [str_val("orders"), str_val("notes")]);
		for row in &rows {
			assert_eq!(field(row, "schemaname"), &str_val("public"));
			assert_eq!(field(row, "tableowner"), &str_val("root"));
			assert_eq!(field(row, "tablespace"), &null_val());
			assert_eq!(field(row, "hasrules"), &bool_val(false));
			assert_eq!(field(row, "hastriggers"), &bool_val(false));
			assert_eq!(field(row, "rowsecurity"), &bool_val(false));
		}
		assert_eq!(
			get_system_table_rows(Some("pg_catalog"), "pg_tables", &[], "test"),
			Some(Vec::new())
		);
	}

	#[test]
	fn a_table_has_indexes_when_pg_class_says_so() {
		let tables = database();
		let listed = get_system_table_rows(None, "pg_tables", &tables, "test").expect("rows");
		let classes = get_system_table_rows(None, "pg_class", &tables, "test").expect("rows");
		for row in listed {
			let Some(class) = classes.iter().find(|class| {
				field(class, "relname") == field(&row, "tablename")
					&& field(class, "relkind") == &str_val("r")
			}) else {
				panic!("pg_class lists {:?}", field(&row, "tablename"));
			};
			assert_eq!(field(&row, "hasindexes"), field(class, "relhasindex"));
		}
	}

	#[test]
	fn a_table_without_a_key_column_has_no_index_to_list() {
		let tables = database();
		let listed = get_system_table_rows(None, "pg_tables", &tables, "test").expect("rows");
		let notes = listed
			.iter()
			.find(|row| field(row, "tablename") == &str_val("notes"))
			.expect("the table is listed");
		assert_eq!(field(notes, "hasindexes"), &bool_val(false));
		let orders = listed
			.iter()
			.find(|row| field(row, "tablename") == &str_val("orders"))
			.expect("the table is listed");
		assert_eq!(field(orders, "hasindexes"), &bool_val(true));
	}

	#[test]
	fn pg_indexes_lists_the_indexes_of_tables_and_materialized_views_with_their_definitions() {
		let tables = database();
		let rows = get_system_table_rows(None, "pg_indexes", &tables, "test").expect("rows");
		let listed: Vec<[&LogicalExpr; 3]> = rows
			.iter()
			.map(|row| [field(row, "tablename"), field(row, "indexname"), field(row, "indexdef")])
			.collect();
		let expected = [
			(
				"orders",
				"orders_pkey",
				"CREATE UNIQUE INDEX orders_pkey ON public.orders USING btree (id)",
			),
			(
				"orders",
				"orders_amount_idx",
				"CREATE INDEX orders_amount_idx ON public.orders USING btree (amount)",
			),
			(
				"orders",
				"orders_amount_uniq",
				"CREATE UNIQUE INDEX orders_amount_uniq ON public.orders USING btree (amount)",
			),
			(
				"order_totals",
				"order_totals_pkey",
				"CREATE UNIQUE INDEX order_totals_pkey ON public.order_totals USING btree (id)",
			),
			(
				"order_totals",
				"order_totals_amount_idx",
				"CREATE INDEX order_totals_amount_idx ON public.order_totals USING btree (amount)",
			),
		];
		assert_eq!(listed.len(), expected.len());
		for (row, (table, index, definition)) in listed.iter().zip(expected) {
			assert_eq!(*row, [&str_val(table), &str_val(index), &str_val(definition)]);
		}
		for row in &rows {
			assert_eq!(field(row, "schemaname"), &str_val("public"));
			assert_eq!(field(row, "tablespace"), &null_val());
		}
	}

	#[test]
	fn the_indexes_listed_are_the_relations_pg_class_lists_as_indexes() {
		let tables = database();
		let indexes = get_system_table_rows(None, "pg_indexes", &tables, "test").expect("rows");
		let classes = get_system_table_rows(None, "pg_class", &tables, "test").expect("rows");
		for row in indexes {
			assert!(
				classes.iter().any(|class| {
					field(class, "relname") == field(&row, "indexname")
						&& field(class, "relkind") == &str_val("i")
				}),
				"pg_class lists {:?}",
				field(&row, "indexname")
			);
		}
	}

	#[test]
	fn both_views_are_relations_of_the_catalog() {
		let classes = get_system_table_rows(None, "pg_class", &[], "test").expect("rows");
		for (name, columns) in [("pg_tables", 8), ("pg_indexes", 5)] {
			let class = classes
				.iter()
				.find(|row| field(row, "relname") == &str_val(name))
				.expect("a pg_class row");
			assert_eq!(field(class, "relkind"), &str_val("v"), "{name}");
			assert_eq!(
				field(class, "relnatts"),
				&crate::catalog::system::int_val(columns),
				"{name}"
			);
			let listed = get_system_table_rows(Some("information_schema"), "tables", &[], "test")
				.expect("rows");
			assert!(
				listed.iter().any(|row| {
					field(row, "table_schema") == &str_val("pg_catalog")
						&& field(row, "table_name") == &str_val(name)
				}),
				"{name}"
			);
		}
		let oids: Vec<_> = classes.iter().map(|row| format!("{:?}", field(row, "oid"))).collect();
		let distinct: std::collections::HashSet<_> = oids.iter().collect();
		assert_eq!(oids.len(), distinct.len(), "every pg_class oid is unique");
	}
}
