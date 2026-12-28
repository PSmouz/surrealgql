//! Renders real MySQL `CREATE TABLE` DDL from a loaded [`TableSchema`] for `SHOW CREATE TABLE`.

use std::fmt::Write;

use surrealdb_mysql::index_names::is_primary_key_index;
use surrealdb_mysql::system_vars::MYSQL_DEFAULT_COLLATION;
use surrealdb_sqlplan::catalog::metadata::GeneratedColumnMode;
use surrealdb_sqlplan::column_default::ColumnDefault;
use surrealdb_sqlplan::reported_type::mysql_reported_type;
use surrealdb_sqlplan::{
	ColumnInfo, EnumRef, EnumShape, FulltextIndexInfo, IndexInfo, ReferentialAction, TableSchema,
};

fn mysql_ident(name: &str) -> String {
	format!("`{}`", name.replace('`', "``"))
}

fn mysql_string(text: &str) -> String {
	let mut out = String::with_capacity(text.len() + 2);
	out.push('\'');
	for c in text.chars() {
		match c {
			'\\' => out.push_str("\\\\"),
			'\'' => out.push_str("''"),
			'\0' => out.push_str("\\0"),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			'\t' => out.push_str("\\t"),
			other => out.push(other),
		}
	}
	out.push('\'');
	out
}

fn is_primary_index(table: &TableSchema, index: &IndexInfo) -> bool {
	is_primary_key_index(&table.name, &index.name, index.unique, &index.columns)
}

fn format_column_list<'a>(columns: impl IntoIterator<Item = &'a str>) -> String {
	columns.into_iter().map(mysql_ident).collect::<Vec<_>>().join(",")
}

fn format_column_type(column: &ColumnInfo) -> String {
	if let Some(held) = &column.enum_held {
		match &held.reference {
			EnumRef::Inline(labels) => {
				let list = labels.iter().map(|l| mysql_string(l)).collect::<Vec<_>>().join(",");
				return match held.shape {
					EnumShape::Scalar => format!("enum({list})"),
					EnumShape::Set => format!("set({list})"),
					EnumShape::Array => "json".to_owned(),
				};
			}
			EnumRef::Named(_) => return "varchar(255)".to_owned(),
		}
	}
	if let Some(declared) = &column.declared
		&& let Some(reported) = mysql_reported_type(declared)
	{
		return reported.column_type;
	}
	match column.data_type.as_deref() {
		Some("bigint" | "int8") => "bigint".to_owned(),
		Some("integer" | "int" | "int4") => "int".to_owned(),
		Some("smallint" | "int2") => "smallint".to_owned(),
		Some("tinyint") => "tinyint".to_owned(),
		Some("boolean" | "bool") => "tinyint(1)".to_owned(),
		Some("double precision" | "double" | "float8") => "double".to_owned(),
		Some("real" | "float" | "float4") => "float".to_owned(),
		Some("numeric" | "decimal") => "decimal(65,30)".to_owned(),
		Some("character varying" | "varchar") => "varchar(255)".to_owned(),
		Some("character" | "char" | "bpchar") => "char(1)".to_owned(),
		Some("uuid") => "char(36)".to_owned(),
		Some("bytea" | "blob" | "binary" | "varbinary") => "blob".to_owned(),
		Some("date") => "date".to_owned(),
		Some("time" | "time without time zone") => "time".to_owned(),
		Some("timestamp" | "timestamp without time zone" | "datetime") => "datetime".to_owned(),
		Some("timestamp with time zone" | "timestamptz") => "timestamp".to_owned(),
		Some("json" | "jsonb") => "json".to_owned(),
		_ => "text".to_owned(),
	}
}

fn format_default(default: &ColumnDefault) -> String {
	match default {
		ColumnDefault::String(s)
		| ColumnDefault::Uuid(s)
		| ColumnDefault::Date(s)
		| ColumnDefault::Timestamp(s)
		| ColumnDefault::Time(s)
		| ColumnDefault::Interval(s)
		| ColumnDefault::Bytes(s) => mysql_string(s),
		ColumnDefault::TimestampTz(s) => mysql_string(s.trim_end_matches("+00")),
		ColumnDefault::Json(doc) => format!("({})", mysql_string(doc)),
		ColumnDefault::Array(_) => "('[]')".to_owned(),
		ColumnDefault::Integer(n) => n.to_string(),
		ColumnDefault::Number(digits)
		| ColumnDefault::NumericText(digits)
		| ColumnDefault::FloatText {
			digits,
			..
		} => digits.clone(),
		ColumnDefault::Boolean(b) => {
			if *b {
				"1".to_owned()
			} else {
				"0".to_owned()
			}
		}
		ColumnDefault::Now | ColumnDefault::CurrentTimestamp(0) => "CURRENT_TIMESTAMP".to_owned(),
		ColumnDefault::PgNowText {
			precision,
			..
		} => match precision {
			Some(n) if *n > 0 => format!("CURRENT_TIMESTAMP({n})"),
			_ => "CURRENT_TIMESTAMP".to_owned(),
		},
		ColumnDefault::MysqlNowExpr => "(now())".to_owned(),
		ColumnDefault::CurrentTimestamp(n) => format!("CURRENT_TIMESTAMP({n})"),
		ColumnDefault::RandomUuid | ColumnDefault::OsspRandomUuid => "(uuid())".to_owned(),
		ColumnDefault::UuidToBin {
			swap: false,
		} => "(uuid_to_bin(uuid()))".to_owned(),
		ColumnDefault::UuidToBin {
			swap: true,
		} => "(uuid_to_bin(uuid(),1))".to_owned(),
	}
}

fn format_column(column: &ColumnInfo, is_primary: bool) -> String {
	let mut line = format!("  {} {}", mysql_ident(&column.name), format_column_type(column));
	if let Some(collation) = &column.collation
		&& collation != MYSQL_DEFAULT_COLLATION
	{
		let _ = write!(line, " COLLATE {collation}");
	}
	let is_generated_expr = column.generated.as_ref().is_some_and(|g| g.mode.is_generated());
	if let Some(gen_col) = &column.generated
		&& gen_col.mode.is_generated()
		&& let Some(expr) = &gen_col.expression
	{
		let storage = match gen_col.mode {
			GeneratedColumnMode::Stored => "STORED",
			GeneratedColumnMode::Virtual
			| GeneratedColumnMode::IdentityAlways
			| GeneratedColumnMode::IdentityByDefault => "VIRTUAL",
		};
		let _ = write!(line, " GENERATED ALWAYS AS ({expr}) {storage}");
	}
	if !column.is_nullable || is_primary {
		line.push_str(" NOT NULL");
	}
	if !is_generated_expr
		&& column.sequence.is_none()
		&& let Some(default) = &column.default
	{
		let _ = write!(line, " DEFAULT {}", format_default(default));
	}
	if let Some(prec) = column.on_update {
		if prec == 0 {
			line.push_str(" ON UPDATE CURRENT_TIMESTAMP");
		} else {
			let _ = write!(line, " ON UPDATE CURRENT_TIMESTAMP({prec})");
		}
	}
	if column.sequence.is_some() {
		line.push_str(" AUTO_INCREMENT");
	}
	if let Some(comment) = &column.comment {
		let _ = write!(line, " COMMENT {}", mysql_string(comment));
	}
	line
}

/// Render a real MySQL `CREATE TABLE` statement from `table`, resolving foreign key target
/// primary-key columns via `all_tables` and emitting any `FULLTEXT KEY` definitions in `fulltext`.
pub(crate) fn render_create_table_ddl(
	table: &TableSchema,
	all_tables: &[TableSchema],
	fulltext: &[FulltextIndexInfo],
) -> String {
	let explicit_pk = table.indexes.iter().find(|index| is_primary_index(table, index));
	let pk_cols: Vec<&str> = match explicit_pk {
		Some(index) => index.columns.iter().map(String::as_str).collect(),
		None => table.record_id_column.as_deref().into_iter().collect(),
	};

	let mut defs: Vec<String> = Vec::new();
	for column in &table.columns {
		let is_pk = pk_cols.contains(&column.name.as_str());
		defs.push(format_column(column, is_pk));
	}

	if !pk_cols.is_empty() {
		defs.push(format!("  PRIMARY KEY ({})", format_column_list(pk_cols)));
	}

	for index in &table.indexes {
		if is_primary_index(table, index) {
			continue;
		}
		let cols = index
			.columns
			.iter()
			.enumerate()
			.map(|(i, col)| match index.key_exprs.get(i).and_then(Option::as_deref) {
				Some(expr) => format!("({expr})"),
				None => mysql_ident(col),
			})
			.collect::<Vec<_>>()
			.join(",");
		if index.unique {
			defs.push(format!("  UNIQUE KEY {} ({cols})", mysql_ident(&index.name)));
		} else {
			defs.push(format!("  KEY {} ({cols})", mysql_ident(&index.name)));
		}
	}

	for ft in fulltext {
		let cols = format_column_list(ft.columns.iter().map(String::as_str));
		defs.push(format!("  FULLTEXT KEY {} ({cols})", mysql_ident(&ft.name)));
	}

	for sp in &table.spatial_indexes {
		defs.push(format!("  SPATIAL KEY {} ({})", mysql_ident(&sp.name), mysql_ident(&sp.column)));
	}

	for fk in &table.foreign_keys {
		let ref_cols: Vec<&str> = if fk.is_emulated() {
			fk.referenced_columns()
		} else {
			let target_pk = all_tables
				.iter()
				.find(|t| t.name == fk.target_table)
				.and_then(|t| t.record_id_column.as_deref())
				.unwrap_or("id");
			vec![target_pk]
		};
		let mut line = format!(
			"  CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({})",
			mysql_ident(&fk.constraint_name(&table.name)),
			format_column_list(fk.columns.iter().map(String::as_str)),
			mysql_ident(&fk.target_table),
			format_column_list(ref_cols),
		);
		if fk.on_delete != ReferentialAction::NoAction {
			let _ = write!(line, " ON DELETE {}", fk.on_delete.sql());
		}
		if fk.on_update != ReferentialAction::NoAction {
			let _ = write!(line, " ON UPDATE {}", fk.on_update.sql());
		}
		defs.push(line);
	}

	for check in &table.checks {
		let body = check
			.definition
			.strip_prefix("CHECK ")
			.or_else(|| check.definition.strip_prefix("check "))
			.unwrap_or(&check.definition)
			.trim();
		let expr = if body.starts_with('(') && body.ends_with(')') {
			body.to_owned()
		} else {
			format!("({body})")
		};
		defs.push(format!("  CONSTRAINT {} CHECK {expr}", mysql_ident(&check.name)));
	}

	let mut ddl = format!(
		"CREATE TABLE {} (\n{}\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 \
		 COLLATE={MYSQL_DEFAULT_COLLATION}",
		mysql_ident(&table.name),
		defs.join(",\n"),
	);
	if let Some(comment) = &table.comment {
		let _ = write!(ddl, " COMMENT={}", mysql_string(comment));
	}
	ddl
}

#[cfg(test)]
mod tests {
	use surrealdb_sqlplan::catalog::GeneratedColumn;
	use surrealdb_sqlplan::declared_type::DeclaredSqlType;
	use surrealdb_sqlplan::{CheckInfo, ForeignKeyInfo, SqlTypeDialect};

	use super::*;

	#[test]
	fn renders_and_reparses_rich_mysql_table_ddl() {
		let parent = TableSchema::new(
			"org",
			vec![ColumnInfo {
				is_nullable: false,
				..ColumnInfo::new("org_id", 0)
					.with_declared(
						DeclaredSqlType::parse(SqlTypeDialect::MySql, "char(36)").unwrap(),
					)
					.with_type("uuid")
			}],
		)
		.with_record_id_column("org_id");

		let child = TableSchema::new(
			"item",
			vec![
				ColumnInfo {
					is_nullable: false,
					..ColumnInfo::new("id", 0)
						.with_declared(
							DeclaredSqlType::parse(SqlTypeDialect::MySql, "int").unwrap(),
						)
						.with_sequence("item.id")
				},
				ColumnInfo {
					is_nullable: false,
					..ColumnInfo::new("org_id", 1).with_declared(
						DeclaredSqlType::parse(SqlTypeDialect::MySql, "char(36)").unwrap(),
					)
				},
				ColumnInfo::new("price", 2)
					.with_declared(
						DeclaredSqlType::parse(SqlTypeDialect::MySql, "decimal(10,2)").unwrap(),
					)
					.with_default(ColumnDefault::Number("0.00".to_owned()))
					.with_comment("unit price"),
				ColumnInfo::new("updated_at", 3)
					.with_declared(
						DeclaredSqlType::parse(SqlTypeDialect::MySql, "datetime(2)").unwrap(),
					)
					.with_default(ColumnDefault::CurrentTimestamp(2))
					.with_on_update(2),
				ColumnInfo::new("double_price", 4)
					.with_declared(
						DeclaredSqlType::parse(SqlTypeDialect::MySql, "decimal(10,2)").unwrap(),
					)
					.with_generated(GeneratedColumn {
						mode: GeneratedColumnMode::Stored,
						expression: Some("price * 2".to_owned()),
						identity: None,
					}),
				ColumnInfo::new("body", 5).with_type("text"),
			],
		)
		.with_indexes(vec![
			IndexInfo {
				name: "item_id_pk".to_owned(),
				columns: vec!["id".to_owned()],
				unique: true,
				..Default::default()
			},
			IndexInfo {
				name: "item_org_idx".to_owned(),
				columns: vec!["org_id".to_owned()],
				unique: false,
				..Default::default()
			},
		])
		.with_foreign_keys(vec![ForeignKeyInfo::link(
			Some("fk_item_org".to_owned()),
			"org_id",
			"org",
			ReferentialAction::Cascade,
		)])
		.with_checks(vec![CheckInfo {
			name: "chk_price".to_owned(),
			definition: "CHECK (price >= 0)".to_owned(),
			columns: vec!["price".to_owned()],
		}])
		.with_comment("catalogue items");

		let fulltext = vec![FulltextIndexInfo {
			name: "ft_body".to_owned(),
			columns: vec!["body".to_owned()],
			members: vec!["ft_body".to_owned()],
		}];

		let ddl = render_create_table_ddl(&child, &[parent, child.clone()], &fulltext);
		assert!(ddl.contains("CREATE TABLE `item` ("), "{ddl}");
		assert!(ddl.contains("`id` int NOT NULL AUTO_INCREMENT"), "{ddl}");
		assert!(ddl.contains("`price` decimal(10,2) DEFAULT 0.00 COMMENT 'unit price'"), "{ddl}");
		assert!(
			ddl.contains(
				"`updated_at` datetime(2) DEFAULT CURRENT_TIMESTAMP(2) ON UPDATE \
				 CURRENT_TIMESTAMP(2)"
			),
			"{ddl}"
		);
		assert!(
			ddl.contains("`double_price` decimal(10,2) GENERATED ALWAYS AS (price * 2) STORED"),
			"{ddl}"
		);
		assert!(ddl.contains("PRIMARY KEY (`id`)"), "{ddl}");
		assert!(ddl.contains("KEY `item_org_idx` (`org_id`)"), "{ddl}");
		assert!(ddl.contains("FULLTEXT KEY `ft_body` (`body`)"), "{ddl}");
		assert!(
			ddl.contains(
				"CONSTRAINT `fk_item_org` FOREIGN KEY (`org_id`) REFERENCES `org` (`org_id`) ON \
				 DELETE CASCADE"
			),
			"{ddl}"
		);
		assert!(ddl.contains("CONSTRAINT `chk_price` CHECK (price >= 0)"), "{ddl}");
		assert!(ddl.contains("ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"), "{ddl}");
		assert!(ddl.contains("COMMENT='catalogue items'"), "{ddl}");

		let parsed = surrealdb_mysql::parse_statements(&ddl)
			.unwrap_or_else(|e| panic!("failed to reparse rendered DDL:\n{ddl}\nerror: {e}"));
		assert_eq!(parsed.len(), 1);
	}
}
