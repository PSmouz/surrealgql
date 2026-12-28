//! The indexes and constraints of the user's tables, as the `pg_index`, `pg_constraint` and
//! `pg_class` views list them.
//!
//! Every table has a primary key. It is the unique index the SQL DDL names `<table>_<columns>_pk`
//! when there is one, and the record key `id` otherwise. A unique index named
//! `<table>_<columns>_uniq` is a `UNIQUE` constraint; any other index is a plain index. Every
//! foreign key references the `id` of its target table.
//!
//! Object identifiers are derived from the position of the table in the list the views are given
//! and from the order of its indexes and foreign keys, so every view that lists the same tables
//! agrees on them.

use std::borrow::Cow;
use std::collections::HashSet;

use super::{ForeignKeyInfo, ReferentialAction, TableSchema};
use crate::lower::ddl::sequence_name;

/// The oid of the `i`-th user table, as `pg_class` lists it.
pub(crate) const fn oid_of_table(i: usize) -> i64 {
	16384 + i as i64
}

const INDEX_OID_BASE: i64 = 1_000_000;
const CONSTRAINT_OID_BASE: i64 = 2_000_000;

/// The 1-based `attnum` of `column` in `table`.
fn attnum(table: &TableSchema, column: &str) -> Option<i64> {
	table.columns.iter().position(|c| c.name == column).map(|i| i as i64 + 1)
}

/// An index relation.
pub(crate) struct IndexEntry {
	pub oid: i64,
	pub table_oid: i64,
	pub name: String,
	/// Column 1-based `attnum` for plain columns, or `0` for expression key parts (matching
	/// PostgreSQL `pg_index.indkey`).
	pub attnums: Vec<i64>,
	pub unique: bool,
	pub primary: bool,
	/// Rendered key expressions for expression key parts, parallel to `attnums`. Empty when all
	/// keys are plain columns.
	pub key_exprs: Vec<Option<String>>,
	/// Rendered partial index `WHERE` predicate, if any.
	pub predicate: Option<String>,
}

/// A constraint of a table.
pub(crate) struct ConstraintEntry {
	pub oid: i64,
	pub name: String,
	/// `p`, `u`, `f` or `c`.
	pub kind: char,
	pub table_oid: i64,
	/// The index that enforces it; for a foreign key, the primary key index it references.
	pub index_oid: i64,
	pub attnums: Vec<i64>,
	pub referenced_table_oid: i64,
	pub referenced_attnums: Vec<i64>,
	pub on_delete: ReferentialAction,
	pub on_update: ReferentialAction,
	pub deferrable: bool,
	pub initially_deferred: bool,
	/// What `pg_get_constraintdef` answers.
	pub definition: String,
}

/// How an index of `table` is read.
#[derive(PartialEq, Eq)]
pub(crate) enum Role {
	PrimaryKey,
	Unique,
	Plain,
}

pub(crate) fn role(table: &TableSchema, index: &super::IndexInfo) -> Role {
	if index.is_partial() || index.has_exprs() {
		return Role::Plain;
	}
	let prefix = table.name.replace('.', "_");
	let stem = index.columns.join("_");
	if !index.unique {
		Role::Plain
	} else if index.name == format!("{prefix}_{stem}_pk") {
		Role::PrimaryKey
	} else if index.name == format!("{prefix}_{stem}_uniq")
		|| table.index_meta.get(&index.name).is_some_and(|m| m.is_unique_constraint)
	{
		Role::Unique
	} else {
		Role::Plain
	}
}

/// The indexes of `tables`, the primary key index of each table first.
///
/// An index over a column the table does not list is not listed.
pub(crate) fn user_indexes(tables: &[TableSchema]) -> Vec<IndexEntry> {
	let mut entries = Vec::new();
	let mut next = INDEX_OID_BASE;
	for (position, table) in tables.iter().enumerate() {
		let table_oid = oid_of_table(position);
		let mut push = |name: String,
		                attnums: Vec<i64>,
		                unique: bool,
		                primary: bool,
		                key_exprs: Vec<Option<String>>,
		                predicate: Option<String>| {
			entries.push(IndexEntry {
				oid: next,
				table_oid,
				name,
				attnums,
				unique,
				primary,
				key_exprs,
				predicate,
			});
			next += 1;
		};
		let primary = table.indexes.iter().find(|index| role(table, index) == Role::PrimaryKey);
		let local_name = table.name.split_once('.').map_or(table.name.as_str(), |(_, rest)| rest);
		let pk_name =
			table.primary_key_name.clone().unwrap_or_else(|| format!("{local_name}_pkey"));
		match primary {
			Some(index) => {
				let attnums: Option<Vec<i64>> =
					index.columns.iter().map(|c| attnum(table, c)).collect();
				if let Some(attnums) = attnums {
					push(pk_name, attnums, true, true, Vec::new(), None);
				}
			}
			None => {
				let pk_col = table.record_id_column.as_deref().unwrap_or("id");
				if !pk_col.is_empty()
					&& let Some(id) = attnum(table, pk_col)
				{
					push(pk_name, vec![id], true, true, Vec::new(), None);
				}
			}
		}
		for index in &table.indexes {
			if role(table, index) == Role::PrimaryKey {
				continue;
			}
			let attnums: Option<Vec<i64>> = index
				.columns
				.iter()
				.enumerate()
				.map(|(i, c)| {
					if index.key_exprs.get(i).and_then(Option::as_ref).is_some() {
						Some(0)
					} else {
						attnum(table, c)
					}
				})
				.collect();
			if let Some(attnums) = attnums {
				// The index of an exclusion refuses the rows the exclusion refuses, but it is
				// not a unique index to the views that list it.
				let exclusion = table.exclusions.iter().any(|e| e.name == index.name);
				push(
					index.name.clone(),
					attnums,
					index.unique && !exclusion,
					false,
					index.key_exprs.clone(),
					index.predicate.clone(),
				);
			}
		}
	}
	entries
}

/// What `pg_get_indexdef` answers for each index of `tables`, by the oid of the index:
/// `CREATE [UNIQUE] INDEX name ON schema.table USING method (columns)[ WITH (...)][ WHERE
/// (predicate)]`.
pub(crate) fn index_definitions(tables: &[TableSchema]) -> Vec<(i64, String)> {
	user_indexes(tables)
		.into_iter()
		.filter_map(|index| {
			let table = tables.get(usize::try_from(index.table_oid - oid_of_table(0)).ok()?)?;
			let meta = table.index_meta.get(&index.name);
			let method = meta
				.map(|m| m.method.as_str())
				.or_else(|| {
					table
						.exclusions
						.iter()
						.find(|e| e.name == index.name)
						.map(|e| e.method.as_str())
				})
				.unwrap_or("btree");
			let keys = index
				.attnums
				.iter()
				.enumerate()
				.map(|(i, &att)| {
					let mut item = if att == 0 {
						let expr = meta
							.and_then(|m| m.key_sql.get(i))
							.filter(|s| !s.is_empty())
							.or_else(|| index.key_exprs.get(i).and_then(Option::as_ref));
						expr.map(|e| format!("({e})")).unwrap_or_else(|| "()".to_owned())
					} else {
						column_list(table, &[att])
					};
					if let Some(opclass) =
						meta.and_then(|m| m.opclasses.get(i)).filter(|s| !s.is_empty())
					{
						item.push(' ');
						item.push_str(opclass);
					}
					if let Some(&opt) = meta.and_then(|m| m.column_options.get(i)) {
						let desc = (opt & 1) != 0;
						let nulls_first = (opt & 2) != 0;
						if desc {
							item.push_str(" DESC");
							if !nulls_first {
								item.push_str(" NULLS LAST");
							}
						} else if nulls_first {
							item.push_str(" NULLS FIRST");
						}
					}
					item
				})
				.collect::<Vec<_>>()
				.join(", ");
			let with_suffix = match meta {
				Some(m) if !m.options.is_empty() => format!(" WITH ({})", m.options.join(", ")),
				_ => String::new(),
			};
			let predicate =
				meta.and_then(|m| m.where_sql.as_deref()).or(index.predicate.as_deref());
			let where_suffix = match predicate {
				Some(pred) => format!(" WHERE ({pred})"),
				None => String::new(),
			};
			let (rel_schema, rel_local) = match table.name.split_once('.') {
				Some((s, l)) if !s.is_empty() && !l.is_empty() => (s, l),
				_ => (table.schema.as_deref().unwrap_or("public"), table.name.as_str()),
			};
			Some((
				index.oid,
				format!(
					"CREATE {}INDEX {} ON {}.{} USING {method} ({keys}){with_suffix}{where_suffix}",
					if index.unique {
						"UNIQUE "
					} else {
						""
					},
					quote_ident(&index.name),
					quote_ident(rel_schema),
					quote_ident(rel_local),
				),
			))
		})
		.collect()
}

/// What 3-argument `pg_get_indexdef(indexrelid, columnno, pretty)` answers for each index of
/// `tables`: `(index_oid, columnno, text)`, where `columnno == 0` yields the full `CREATE INDEX`
/// definition and `columnno >= 1` yields the 1-based indexed column name or expression.
pub(crate) fn index_column_definitions(tables: &[TableSchema]) -> Vec<(i64, i64, String)> {
	let full = index_definitions(tables);
	let mut out = Vec::new();
	for (oid, def) in full {
		out.push((oid, 0, def));
	}
	for index in user_indexes(tables) {
		let Some(table) =
			usize::try_from(index.table_oid - oid_of_table(0)).ok().and_then(|pos| tables.get(pos))
		else {
			continue;
		};
		let meta = table.index_meta.get(&index.name);
		for (i, &att) in index.attnums.iter().enumerate() {
			let colno = (i + 1) as i64;
			let text = if att == 0 {
				meta.and_then(|m| m.key_sql.get(i))
					.filter(|s| !s.is_empty())
					.cloned()
					.or_else(|| index.key_exprs.get(i).and_then(Option::as_ref).cloned())
					.unwrap_or_else(|| "()".to_owned())
			} else {
				column_list(table, &[att])
			};
			out.push((index.oid, colno, text));
		}
	}
	out
}

/// What `pg_get_viewdef` answers for each plain or materialized view in `tables`:
/// `(view_oid, schema, unqualified_name, definition_sql)`.
pub(crate) fn view_definitions(tables: &[TableSchema]) -> Vec<(i64, String, String, String)> {
	tables
		.iter()
		.enumerate()
		.filter(|(_, table)| {
			matches!(
				table.kind(),
				super::RelationKind::View | super::RelationKind::MaterializedView
			)
		})
		.map(|(idx, table)| {
			let oid = oid_of_table(idx);
			let (schema, local_name) = match table.name.split_once('.') {
				Some((s, rest)) if !s.is_empty() => (s.to_owned(), rest.to_owned()),
				_ => (
					table.schema.clone().unwrap_or_else(|| "public".to_owned()),
					table.name.clone(),
				),
			};
			let def = if let Some(sv) = &table.sql_view {
				format!(" {};", sv.sql.trim_end_matches(';'))
			} else if let Some(msql) = &table.materialized_sql {
				format!(" {};", msql.trim_end_matches(';'))
			} else {
				let select_cols = if table.columns.is_empty() {
					"*".to_owned()
				} else {
					table
						.columns
						.iter()
						.map(|c| quote_ident(&c.name))
						.collect::<Vec<_>>()
						.join(", ")
				};
				let from_clause = if table.view_over.is_empty() {
					String::new()
				} else {
					let sources = table
						.view_over
						.iter()
						.map(|src| quote_ident(src))
						.collect::<Vec<_>>()
						.join(", ");
					format!(" FROM {sources}")
				};
				format!(" SELECT {select_cols}{from_clause};")
			};
			(oid, schema, local_name, def)
		})
		.collect()
}

/// The identifier as `pg_get_constraintdef` writes it: quoted unless it is a plain lowercase name.
pub(crate) fn quote_ident(name: &str) -> String {
	let plain = name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
		&& name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
	if plain {
		name.to_owned()
	} else {
		format!("\"{}\"", name.replace('"', "\"\""))
	}
}

fn column_list(table: &TableSchema, attnums: &[i64]) -> String {
	attnums
		.iter()
		.filter_map(|n| table.columns.get(usize::try_from(*n - 1).ok()?))
		.map(|c| quote_ident(&c.name))
		.collect::<Vec<_>>()
		.join(", ")
}

/// The constraints of `tables`: each table's primary key, its `UNIQUE` constraints, its foreign
/// keys and its `CHECK` constraints, in that order. A foreign key whose target table is not listed
/// is not listed. A check lists the columns it reads that the table has, in the order of their
/// position.
pub(crate) fn user_constraints(tables: &[TableSchema]) -> Vec<ConstraintEntry> {
	let indexes = user_indexes(tables);
	let mut entries = Vec::new();
	let mut next = CONSTRAINT_OID_BASE;
	for (position, table) in tables.iter().enumerate() {
		let table_oid = oid_of_table(position);
		for index in indexes.iter().filter(|i| i.table_oid == table_oid && i.unique) {
			if !index.primary
				&& !table
					.indexes
					.iter()
					.any(|i| i.name == index.name && role(table, i) == Role::Unique)
			{
				continue;
			}
			let (kind, label) = if index.primary {
				('p', "PRIMARY KEY")
			} else {
				('u', "UNIQUE")
			};
			entries.push(ConstraintEntry {
				oid: next,
				name: index.name.clone(),
				kind,
				table_oid,
				index_oid: index.oid,
				attnums: index.attnums.clone(),
				referenced_table_oid: 0,
				referenced_attnums: Vec::new(),
				on_delete: ReferentialAction::NoAction,
				on_update: ReferentialAction::NoAction,
				deferrable: false,
				initially_deferred: false,
				definition: format!("{label} ({})", column_list(table, &index.attnums)),
			});
			next += 1;
		}
		// An exclusion lists the columns of its elements in the order of the elements, and the
		// index that enforces it is the one of the same name.
		for exclusion in &table.exclusions {
			let attnums: Option<Vec<i64>> =
				exclusion.columns.iter().map(|c| attnum(table, c)).collect();
			let index =
				indexes.iter().find(|i| i.table_oid == table_oid && i.name == exclusion.name);
			let (Some(attnums), Some(index)) = (attnums, index) else {
				continue;
			};
			let elements: Vec<String> =
				exclusion.columns.iter().map(|c| format!("{} WITH =", quote_ident(c))).collect();
			entries.push(ConstraintEntry {
				oid: next,
				name: exclusion.name.clone(),
				kind: 'x',
				table_oid,
				index_oid: index.oid,
				attnums,
				referenced_table_oid: 0,
				referenced_attnums: Vec::new(),
				on_delete: ReferentialAction::NoAction,
				on_update: ReferentialAction::NoAction,
				deferrable: false,
				initially_deferred: false,
				definition: format!("EXCLUDE USING {} ({})", exclusion.method, elements.join(", ")),
			});
			next += 1;
		}
		for key in &table.foreign_keys {
			let Some(attnums) =
				key.columns.iter().map(|column| attnum(table, column)).collect::<Option<Vec<_>>>()
			else {
				continue;
			};
			let Some((target_position, target)) =
				tables.iter().enumerate().find(|(_, t)| t.name == key.target_table)
			else {
				continue;
			};
			let referenced: Vec<&str> = if key.is_emulated() {
				key.referenced_columns()
			} else {
				vec![target.record_id_column.as_deref().unwrap_or("id")]
			};
			let Some(referenced_attnums) =
				referenced.iter().map(|column| attnum(target, column)).collect::<Option<Vec<_>>>()
			else {
				continue;
			};
			let target_oid = oid_of_table(target_position);
			// The unique key a key references: the primary key of a link, and for a key over
			// columns the unique index over exactly those columns.
			let target_index = indexes
				.iter()
				.find(|i| {
					i.table_oid == target_oid
						&& if key.is_emulated() {
							i.unique && same_columns(&i.attnums, &referenced_attnums)
						} else {
							i.primary
						}
				})
				.map_or(0, |i| i.oid);
			let mut definition = format!(
				"FOREIGN KEY ({}) REFERENCES {}({})",
				column_list(table, &attnums),
				quote_ident(&target.name),
				column_list(target, &referenced_attnums)
			);
			if key.on_update != ReferentialAction::NoAction {
				definition.push_str(" ON UPDATE ");
				definition.push_str(key.on_update.sql());
			}
			if key.on_delete != ReferentialAction::NoAction {
				definition.push_str(" ON DELETE ");
				definition.push_str(key.on_delete.sql());
			}
			if key.deferrable {
				definition.push_str(" DEFERRABLE");
				if key.initially_deferred {
					definition.push_str(" INITIALLY DEFERRED");
				}
			}
			entries.push(ConstraintEntry {
				oid: next,
				name: key.constraint_name(&table.name),
				kind: 'f',
				table_oid,
				index_oid: target_index,
				attnums,
				referenced_table_oid: target_oid,
				referenced_attnums,
				on_delete: key.on_delete,
				on_update: key.on_update,
				deferrable: key.deferrable,
				initially_deferred: key.initially_deferred,
				definition,
			});
			next += 1;
		}
		for check in &table.checks {
			let mut attnums: Vec<i64> =
				check.columns.iter().filter_map(|column| attnum(table, column)).collect();
			attnums.sort_unstable();
			attnums.dedup();
			entries.push(ConstraintEntry {
				oid: next,
				name: check.name.clone(),
				kind: 'c',
				table_oid,
				index_oid: 0,
				attnums,
				referenced_table_oid: 0,
				referenced_attnums: Vec::new(),
				on_delete: ReferentialAction::NoAction,
				on_update: ReferentialAction::NoAction,
				deferrable: false,
				initially_deferred: false,
				definition: check.definition.clone(),
			});
			next += 1;
		}
	}
	entries
}

/// Whether the columns `left` and `right` are the same columns, in whatever order.
fn same_columns(left: &[i64], right: &[i64]) -> bool {
	left.len() == right.len() && right.iter().all(|attnum| left.contains(attnum))
}

/// What a constraint name of a table stands for, as [`user_constraints`] names the constraints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConstraintTarget {
	/// A `UNIQUE` constraint, or the primary key when a `<table>_<columns>_pk` index backs it: the
	/// index to remove.
	Index {
		name: String,
		primary: bool,
	},
	/// The primary key of a table with no index behind it: the record id.
	RecordId,
	/// A foreign key: a record link, whose field carries the `REFERENCE`, or a key that events
	/// enforce.
	ForeignKey {
		key: ForeignKeyInfo,
	},
	/// A `CHECK` constraint: the event of that name.
	Check {
		name: String,
	},
}

/// The constraint of `table` named `name`, or `None` when the table has no such constraint.
///
/// The names are those of the `pg_constraint` view: `<table>_pkey` for the primary key,
/// `<table>_<column>_fkey` for a foreign key, the name of the index of a `UNIQUE` constraint, and
/// the name of a `CHECK`. A plain index, and a unique index that no `UNIQUE` constraint of the SQL
/// DDL defines, is not a constraint.
pub fn constraint_target(table: &TableSchema, name: &str) -> Option<ConstraintTarget> {
	if let Some(exclusion) = table.exclusions.iter().find(|exclusion| exclusion.name == name) {
		return Some(ConstraintTarget::Index {
			name: exclusion.name.clone(),
			primary: false,
		});
	}
	let local_name = table.name.split_once('.').map_or(table.name.as_str(), |(_, rest)| rest);
	if table.primary_key_name.as_deref() == Some(name)
		|| name == format!("{local_name}_pkey")
		|| name == format!("{}_pkey", table.name)
	{
		return Some(match table.indexes.iter().find(|i| role(table, i) == Role::PrimaryKey) {
			Some(index) => ConstraintTarget::Index {
				name: index.name.clone(),
				primary: true,
			},
			None => ConstraintTarget::RecordId,
		});
	}
	if let Some(index) =
		table.indexes.iter().find(|i| i.name == name && role(table, i) == Role::Unique)
	{
		return Some(ConstraintTarget::Index {
			name: index.name.clone(),
			primary: false,
		});
	}
	if let Some(key) =
		table.foreign_keys.iter().find(|key| key.constraint_name(&table.name) == name)
	{
		return Some(ConstraintTarget::ForeignKey {
			key: key.clone(),
		});
	}
	table.checks.iter().find(|check| check.name == name).map(|check| ConstraintTarget::Check {
		name: check.name.clone(),
	})
}

/// A serial or auto-increment column and the sequence that numbers it.
pub struct SerialColumn {
	/// The oid of the table, as `pg_class` lists it.
	pub table_oid: i64,
	pub table: String,
	pub schema: String,
	pub column: String,
	/// The 1-based `attnum` of the column.
	pub attnum: i64,
	/// The sequence name.
	pub sequence: String,
	/// Whether the column is a PostgreSQL `GENERATED ... AS IDENTITY` column (which has no
	/// `pg_attrdef` / `column_default` entry and uses `deptype = 'i'` in `pg_depend`).
	pub is_identity: bool,
}

/// `tables`, with each sequence the SQL DDL defined for a generated column listed under the name
/// PostgreSQL gives it, `<table>_<column>_seq`. A name another sequence already has takes the
/// smallest number that makes it unique (`a_b_c_seq`, `a_b_c_seq1`), as PostgreSQL does; the
/// columns are taken in the order of their table's name and then their position, so the names a
/// request sees depend on the tables alone. A sequence the DDL did not define for the column, such
/// as one named in a user's `DEFAULT`, keeps its own name, and no generated name takes it.
///
/// The tables are borrowed when no column has such a sequence. Applying this to its own result
/// changes nothing.
pub(crate) fn with_visible_sequence_names(tables: &[TableSchema]) -> Cow<'_, [TableSchema]> {
	let internal_origin = |table: &TableSchema, column: &super::ColumnInfo| -> Option<String> {
		let seq = column.sequence.as_deref()?;
		if seq == sequence_name(&table.name, &column.name) {
			let (_, local_table) = crate::catalog::system::relation_display(table);
			return Some(local_table.to_owned());
		}
		let (schema, _) = crate::catalog::system::relation_display(table);
		let suffix = format!(".{}", column.name);
		let orig_table = seq.strip_suffix(&suffix)?;
		if orig_table.is_empty() || orig_table == schema {
			return None;
		}
		let local_orig = if schema != "public" {
			orig_table.strip_prefix(&format!("{schema}.")).unwrap_or(orig_table)
		} else {
			orig_table
		};
		Some(local_orig.to_owned())
	};
	let mut generated: Vec<(usize, usize, String)> = Vec::new();
	for (t, table) in tables.iter().enumerate() {
		for (c, column) in table.columns.iter().enumerate() {
			if let Some(origin) = internal_origin(table, column) {
				generated.push((t, c, origin));
			}
		}
	}
	if generated.is_empty() {
		return Cow::Borrowed(tables);
	}
	generated.sort_by(|(t1, c1, _), (t2, c2, _)| {
		tables[*t1].name.cmp(&tables[*t2].name).then(c1.cmp(c2))
	});
	let mut named = tables.to_vec();
	let mut used: HashSet<(String, String)> = HashSet::new();
	for table in tables {
		let (schema, _) = crate::catalog::system::relation_display(table);
		for column in &table.columns {
			if internal_origin(table, column).is_none()
				&& let Some(sequence) = column.sequence.as_deref()
			{
				used.insert((schema.to_owned(), sequence.to_owned()));
			}
		}
	}
	for (t, c, local_origin) in generated {
		let (schema, _) = crate::catalog::system::relation_display(&tables[t]);
		let base = format!("{}_{}_seq", local_origin.replace('.', "_"), tables[t].columns[c].name);
		let mut name = base.clone();
		let mut number = 0;
		while !used.insert((schema.to_owned(), name.clone())) {
			number += 1;
			name = format!("{base}{number}");
		}
		named[t].columns[c].sequence = Some(name);
	}
	Cow::Owned(named)
}

/// Mapping from each PostgreSQL visible serial sequence name (`<table>_<column>_seq`) to its
/// underlying engine sequence name (`<table>.<column>`), skipping sequences whose visible and
/// engine names already match.
pub(crate) fn visible_to_engine_sequence_names(tables: &[TableSchema]) -> Vec<(String, String)> {
	let visible = with_visible_sequence_names(tables);
	let mut map = Vec::new();
	for (raw_table, vis_table) in tables.iter().zip(visible.iter()) {
		let (schema, _) = crate::catalog::system::relation_display(raw_table);
		for (raw_col, vis_col) in raw_table.columns.iter().zip(vis_table.columns.iter()) {
			if let (Some(engine), Some(vis)) = (&raw_col.sequence, &vis_col.sequence)
				&& engine != vis
			{
				if schema != "public" && !vis.contains('.') {
					map.push((format!("{schema}.{vis}"), engine.clone()));
				}
				map.push((vis.clone(), engine.clone()));
			}
		}
	}
	map
}

/// The columns of `tables` that a sequence numbers, under the sequence names PostgreSQL clients
/// see ([`with_visible_sequence_names`]).
pub fn serial_columns(tables: &[TableSchema]) -> Vec<SerialColumn> {
	visible_serial_columns(&with_visible_sequence_names(tables))
}

/// The columns of `tables` that a sequence numbers, under the names the tables list.
pub(crate) fn visible_serial_columns(tables: &[TableSchema]) -> Vec<SerialColumn> {
	let mut columns = Vec::new();
	for (position, table) in tables.iter().enumerate() {
		let (schema, local_table) = crate::catalog::system::relation_display(table);
		for (index, column) in table.columns.iter().enumerate() {
			let Some(sequence) = &column.sequence else {
				continue;
			};
			columns.push(SerialColumn {
				table_oid: oid_of_table(position),
				table: local_table.to_owned(),
				schema: schema.to_owned(),
				column: column.name.clone(),
				attnum: index as i64 + 1,
				sequence: sequence.clone(),
				is_identity: column.generated.as_ref().is_some_and(|g| g.mode.is_identity()),
			});
		}
	}
	columns
}

/// A comment of a table or of one of its columns, with the table that holds it.
pub(crate) struct ObjectComment {
	/// The oid of the table, as `pg_class` lists it.
	pub table_oid: i64,
	pub table: String,
	pub schema: String,
	/// 0 for the comment of the table, otherwise the 1-based `attnum` of the commented column.
	pub subid: i64,
	pub text: String,
}

/// The comments of `tables` and of their columns, in the order of the tables, the comment of a
/// table before those of its columns, and its columns in their order.
pub(crate) fn object_comments(tables: &[TableSchema]) -> Vec<ObjectComment> {
	let mut comments = Vec::new();
	for (position, table) in tables.iter().enumerate() {
		let holder = |subid: i64, text: &String| ObjectComment {
			table_oid: oid_of_table(position),
			table: table.name.clone(),
			schema: table.schema.clone().unwrap_or_else(|| "public".to_owned()),
			subid,
			text: text.clone(),
		};
		if let Some(text) = &table.comment {
			comments.push(holder(0, text));
		}
		for (index, column) in table.columns.iter().enumerate() {
			if let Some(text) = &column.comment {
				comments.push(holder(index as i64 + 1, text));
			}
		}
	}
	comments
}

/// The texts that name the table `table` of `schema` as the text of a `regclass` can: the bare name
/// and the name qualified by its schema, and by the database as well when it is known, each part
/// bare or in double quotes.
pub(crate) fn relation_spellings(database: Option<&str>, schema: &str, table: &str) -> Vec<String> {
	let forms = |name: &str| {
		let mut forms = vec![name.to_owned(), format!("\"{}\"", name.replace('"', "\"\""))];
		let spelled = quote_ident(name);
		if !forms.contains(&spelled) {
			forms.push(spelled);
		}
		forms
	};
	let mut spellings = forms(table);
	for schema in forms(schema) {
		for table in forms(table) {
			spellings.push(format!("{schema}.{table}"));
			for database in database.into_iter().flat_map(forms) {
				spellings.push(format!("{database}.{schema}.{table}"));
			}
		}
	}
	let mut seen = std::collections::HashSet::new();
	spellings.retain(|spelling| seen.insert(spelling.clone()));
	spellings
}

/// The oid of the default B-tree operator class of a column of SQL type `data_type`, and its name.
pub(crate) fn default_opclass(data_type: Option<&str>) -> (i64, &'static str) {
	match data_type {
		Some("bigint") => (3124, "int8_ops"),
		Some("integer") => (1978, "int4_ops"),
		Some("smallint") => (1979, "int2_ops"),
		Some("boolean") => (424, "bool_ops"),
		Some("double precision") => (3122, "float8_ops"),
		Some("real") => (3121, "float4_ops"),
		Some("numeric") => (1988, "numeric_ops"),
		_ => (3126, "text_ops"),
	}
}

/// The `(oid, definition)` of every constraint of `tables`, as `pg_get_constraintdef` answers.
pub fn constraint_definitions(tables: &[TableSchema]) -> Vec<(i64, String)> {
	user_constraints(tables).into_iter().map(|c| (c.oid, c.definition)).collect()
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::{CheckInfo, ColumnInfo, ForeignKeyInfo, IndexInfo};

	fn table(name: &str, columns: &[&str]) -> TableSchema {
		TableSchema::new(
			name,
			columns.iter().enumerate().map(|(i, c)| ColumnInfo::new(*c, i)).collect(),
		)
	}

	fn index(name: &str, columns: &[&str], unique: bool) -> IndexInfo {
		IndexInfo {
			name: name.to_owned(),
			columns: columns.iter().map(|c| (*c).to_owned()).collect(),
			unique,
			..Default::default()
		}
	}

	#[test]
	fn every_table_has_a_primary_key_on_id_unless_the_ddl_names_another() {
		let tables = [
			table("a", &["id", "x"]),
			table("b", &["id", "x", "y"]).with_indexes(vec![index("b_x_y_pk", &["x", "y"], true)]),
		];
		let constraints = user_constraints(&tables);
		let summary: Vec<_> =
			constraints.iter().map(|c| (c.name.as_str(), c.kind, c.definition.as_str())).collect();
		assert_eq!(
			summary,
			vec![("a_pkey", 'p', "PRIMARY KEY (id)"), ("b_pkey", 'p', "PRIMARY KEY (x, y)"),]
		);
		assert_eq!(constraints[1].attnums, vec![2, 3]);
	}

	#[test]
	fn unique_constraints_and_plain_indexes_are_told_apart_by_name() {
		let tables = [table("t", &["id", "email", "name"]).with_indexes(vec![
			index("t_email_uniq", &["email"], true),
			index("t_name_idx", &["name"], false),
			index("by_name", &["name"], true),
			index("ghost", &["nope"], false),
		])];
		let constraints = user_constraints(&tables);
		let names: Vec<_> = constraints.iter().map(|c| c.name.as_str()).collect();
		assert_eq!(names, ["t_pkey", "t_email_uniq"]);
		let indexes = user_indexes(&tables);
		let listed: Vec<_> = indexes.iter().map(|i| (i.name.as_str(), i.unique)).collect();
		assert_eq!(
			listed,
			[("t_pkey", true), ("t_email_uniq", true), ("t_name_idx", false), ("by_name", true)]
		);
	}

	#[test]
	fn a_foreign_key_references_the_id_of_its_target() {
		let tables = [
			table("User", &["id", "name"]),
			table("Post", &["id", "authorId"]).with_foreign_keys(vec![
				ForeignKeyInfo::link(
					None,
					"authorId".to_owned(),
					"User".to_owned(),
					ReferentialAction::Cascade,
				),
				ForeignKeyInfo::link(
					None,
					"authorId".to_owned(),
					"Missing".to_owned(),
					ReferentialAction::NoAction,
				),
			]),
		];
		let constraints = user_constraints(&tables);
		let key = constraints.iter().find(|c| c.kind == 'f').unwrap();
		assert_eq!(key.name, "Post_authorId_fkey");
		assert_eq!(key.attnums, vec![2]);
		assert_eq!(key.referenced_table_oid, oid_of_table(0));
		assert_eq!(key.referenced_attnums, vec![1]);
		assert_eq!(
			key.definition,
			"FOREIGN KEY (\"authorId\") REFERENCES \"User\"(id) ON DELETE CASCADE"
		);
		assert_eq!(constraints.iter().filter(|c| c.kind == 'f').count(), 1);
	}

	fn check(name: &str, definition: &str, columns: &[&str]) -> CheckInfo {
		CheckInfo {
			name: name.to_owned(),
			definition: definition.to_owned(),
			columns: columns.iter().map(|c| (*c).to_owned()).collect(),
		}
	}

	#[test]
	fn a_check_lists_the_columns_it_reads_in_the_order_of_their_position() {
		let tables = [
			table("t", &["id", "a", "b"]).with_checks(vec![
				check("CHK_ab", "CHECK (b > a)", &["b", "a", "b"]),
				check("CHK_ghost", "CHECK (nope > 0)", &["nope"]),
			]),
			table("u", &["id", "x"]).with_checks(vec![check("CHK_x", "CHECK (x < 9)", &["x"])]),
		];
		let constraints = user_constraints(&tables);
		let checks: Vec<_> = constraints
			.iter()
			.filter(|c| c.kind == 'c')
			.map(|c| (c.name.as_str(), c.attnums.as_slice(), c.definition.as_str(), c.table_oid))
			.collect();
		assert_eq!(
			checks,
			[
				("CHK_ab", [2, 3].as_slice(), "CHECK (b > a)", oid_of_table(0)),
				("CHK_ghost", [].as_slice(), "CHECK (nope > 0)", oid_of_table(0)),
				("CHK_x", [2].as_slice(), "CHECK (x < 9)", oid_of_table(1)),
			]
		);
		let key = constraints.iter().find(|c| c.name == "CHK_ab").unwrap();
		assert_eq!((key.index_oid, key.referenced_table_oid), (0, 0));
		let oids: Vec<_> = constraints.iter().map(|c| c.oid).collect();
		let mut unique = oids.clone();
		unique.sort_unstable();
		unique.dedup();
		assert_eq!(unique.len(), oids.len(), "every constraint has an oid of its own");
	}

	#[test]
	fn a_constraint_name_resolves_to_a_check_after_the_other_kinds() {
		let t = table("t", &["id", "a"])
			.with_indexes(vec![index("t_a_uniq", &["a"], true)])
			.with_checks(vec![check("CHK_a", "CHECK (a > 0)", &["a"])]);
		assert_eq!(
			constraint_target(&t, "CHK_a"),
			Some(ConstraintTarget::Check {
				name: "CHK_a".to_owned()
			})
		);
		assert_eq!(
			constraint_target(&t, "t_a_uniq"),
			Some(ConstraintTarget::Index {
				name: "t_a_uniq".to_owned(),
				primary: false
			})
		);
		assert_eq!(constraint_target(&t, "CHK_b"), None);
	}
}
