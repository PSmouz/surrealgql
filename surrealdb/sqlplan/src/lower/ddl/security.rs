//! Lowering for PostgreSQL & MySQL object ACL (`GRANT`/`REVOKE`) and PostgreSQL Row-Level
//! Security (`ALTER TABLE ... ROW LEVEL SECURITY`, `CREATE POLICY`, `DROP POLICY`).
//!
//! All ACL and RLS metadata is persisted in `__sql_metadata` (`Object::Grant`, `Object::Rls`,
//! `Object::Policy`) and removed with its table on `DROP TABLE` (`Object::in_a_table() == true`).
//! A SQL statement cannot name the table (`is_reserved_table`), record users cannot read or write
//! it (`PERMISSIONS NONE`), and outside a SQL dialect request the engine lets only an owner write
//! it, so an editor cannot lift a restriction an owner placed. Editors and viewers read the rows in
//! SurrealQL.
//!
//! The grants and policies govern the statements of the SQL front ends only. They are no boundary
//! against an editor or viewer that reads or writes the protected tables in SurrealQL, which the
//! IAM roles and table permissions govern.

use std::collections::BTreeSet;

use surrealdb_expr::expr::Expr;
use surrealdb_mysql::ast::stmt::{GrantStmt as MyGrantStmt, RevokeStmt as MyRevokeStmt};
use surrealdb_pgsql::ast::stmt::{
	AlterPolicyStmt, AlterRoleAction, AlterRoleStmt, AlterTableAction, CreatePolicyStmt,
	CreateRoleStmt, DropPolicyStmt, DropRoleStmt, GrantStmt as PgGrantStmt, PolicyCommand,
	PrivilegeKind, RevokeStmt as PgRevokeStmt, TablePrivilege,
};

use crate::catalog::metadata::{self, Key, Row};
use crate::catalog::{BinderCatalog, Relation, TableSecurityInfo};
use crate::error::PlanError;
use crate::namespace::{resolve_mysql_table_name, resolve_pgsql_table_name};

const ALL_TABLE_PRIVILEGES: [&str; 7] =
	["DELETE", "INSERT", "REFERENCES", "SELECT", "TRIGGER", "TRUNCATE", "UPDATE"];

fn normalize_grantee(raw: &str, catalog: &dyn BinderCatalog) -> String {
	if raw.eq_ignore_ascii_case("PUBLIC") {
		return "public".to_owned();
	}
	if (raw.eq_ignore_ascii_case("CURRENT_USER")
		|| raw.eq_ignore_ascii_case("CURRENT_ROLE")
		|| raw.eq_ignore_ascii_case("SESSION_USER"))
		&& let Some(p) = catalog.current_principal()
	{
		return p.user.to_ascii_lowercase();
	}
	raw.trim().trim_matches('"').trim_matches('\'').trim_matches('`').to_ascii_lowercase()
}

fn ensure_table_exists(catalog: &dyn BinderCatalog, table: &str) -> Result<(), PlanError> {
	if !catalog.defers_schema_checks()
		&& catalog.lists_every_table()
		&& catalog.relation(table) == Relation::Absent
	{
		return Err(PlanError::UndefinedTable(table.to_owned()));
	}
	Ok(())
}

/// Lower `ALTER TABLE <table> {ENABLE|DISABLE|FORCE|NO FORCE} ROW LEVEL SECURITY`.
pub(super) fn lower_pgsql_alter_rls(
	catalog: &dyn BinderCatalog,
	table: &str,
	action: &AlterTableAction,
) -> Result<Vec<Expr>, PlanError> {
	let mut sec = catalog.table_security(None, table).unwrap_or_default();
	match action {
		AlterTableAction::EnableRowLevelSecurity => sec.rls_enabled = true,
		AlterTableAction::DisableRowLevelSecurity => sec.rls_enabled = false,
		AlterTableAction::ForceRowLevelSecurity => sec.rls_forced = true,
		AlterTableAction::NoForceRowLevelSecurity => sec.rls_forced = false,
		AlterTableAction::AddColumn {
			..
		}
		| AlterTableAction::DropColumn {
			..
		}
		| AlterTableAction::AlterColumnType {
			..
		}
		| AlterTableAction::SetDefault {
			..
		}
		| AlterTableAction::DropDefault {
			..
		}
		| AlterTableAction::SetNotNull {
			..
		}
		| AlterTableAction::DropNotNull {
			..
		}
		| AlterTableAction::AddGeneratedIdentity {
			..
		}
		| AlterTableAction::SetGeneratedIdentity {
			..
		}
		| AlterTableAction::DropIdentity {
			..
		}
		| AlterTableAction::AddConstraint(_)
		| AlterTableAction::DropConstraint {
			..
		}
		| AlterTableAction::RenameColumn {
			..
		}
		| AlterTableAction::RenameConstraint {
			..
		}
		| AlterTableAction::RenameTable {
			..
		}
		| AlterTableAction::Unsupported {
			..
		} => return Ok(Vec::new()),
	}
	Ok(vec![metadata::put(
		&Key::rls(table),
		&Row::TableRls {
			enabled: sec.rls_enabled,
			forced: sec.rls_forced,
			acl_enforced: sec.acl_enforced,
		},
	)])
}

fn normalize_policy_roles(raw_roles: &[String], catalog: &dyn BinderCatalog) -> Vec<String> {
	if raw_roles.is_empty() {
		return vec!["PUBLIC".to_owned()];
	}
	raw_roles
		.iter()
		.map(|r| {
			if r.eq_ignore_ascii_case("PUBLIC") {
				"PUBLIC".to_owned()
			} else {
				normalize_grantee(r, catalog)
			}
		})
		.collect()
}

/// Lower PostgreSQL `CREATE POLICY`.
pub(super) fn lower_pgsql_create_policy(
	stmt: &CreatePolicyStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, table) = resolve_pgsql_table_name(&stmt.table.parts, Some(catalog))?;
	ensure_table_exists(catalog, &table)?;
	if stmt.command == PolicyCommand::Insert && stmt.using.is_some() {
		return Err(PlanError::Custom("only WITH CHECK expression allowed for INSERT".to_owned()));
	}
	if matches!(stmt.command, PolicyCommand::Select | PolicyCommand::Delete)
		&& stmt.with_check.is_some()
	{
		return Err(PlanError::Custom(format!(
			"only USING expression allowed for {}",
			stmt.command.as_str()
		)));
	}
	let sec = catalog.table_security(None, &table).unwrap_or_default();
	if !catalog.defers_schema_checks()
		&& sec.policies.iter().any(|p| p.name.eq_ignore_ascii_case(&stmt.name))
	{
		return Err(PlanError::DuplicateObject(format!(
			"policy \"{}\" for table \"{table}\" already exists",
			stmt.name
		)));
	}
	let roles = normalize_policy_roles(&stmt.roles, catalog);
	let using_expr = stmt.using.as_ref().map(|e| format!("{e}"));
	let check_expr = stmt.with_check.as_ref().map(|e| format!("{e}"));
	Ok(vec![metadata::put(
		&Key::policy(&table, &stmt.name),
		&Row::RlsPolicy {
			permissive: stmt.permissive,
			command: stmt.command.as_str().to_owned(),
			roles,
			using_expr,
			check_expr,
		},
	)])
}

/// Lower PostgreSQL `ALTER POLICY`.
pub(super) fn lower_pgsql_alter_policy(
	stmt: &AlterPolicyStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, table) = resolve_pgsql_table_name(&stmt.table.parts, Some(catalog))?;
	ensure_table_exists(catalog, &table)?;
	let sec = catalog.table_security(None, &table).unwrap_or_default();
	if catalog.defers_schema_checks() {
		return Ok(Vec::new());
	}
	let Some(existing) = sec.policies.iter().find(|p| p.name == stmt.name) else {
		return Err(PlanError::Custom(format!(
			"policy \"{}\" for table \"{table}\" does not exist",
			stmt.name
		)));
	};
	if let Some(new_name) = &stmt.rename_to {
		if new_name != &stmt.name
			&& sec.policies.iter().any(|p| p.name.eq_ignore_ascii_case(new_name))
		{
			return Err(PlanError::DuplicateObject(format!(
				"policy \"{new_name}\" for table \"{table}\" already exists"
			)));
		}
		return Ok(vec![
			metadata::remove(&Key::policy(&table, &stmt.name)),
			metadata::put(
				&Key::policy(&table, new_name),
				&Row::RlsPolicy {
					permissive: existing.permissive,
					command: existing.command.clone(),
					roles: existing.roles.clone(),
					using_expr: existing.using_expr.clone(),
					check_expr: existing.check_expr.clone(),
				},
			),
		]);
	}
	if existing.command.eq_ignore_ascii_case("INSERT") && stmt.using.is_some() {
		return Err(PlanError::Custom("only WITH CHECK expression allowed for INSERT".to_owned()));
	}
	if (existing.command.eq_ignore_ascii_case("SELECT")
		|| existing.command.eq_ignore_ascii_case("DELETE"))
		&& stmt.with_check.is_some()
	{
		return Err(PlanError::Custom(format!(
			"only USING expression allowed for {}",
			existing.command
		)));
	}
	let roles = match &stmt.roles {
		Some(raw) => normalize_policy_roles(raw, catalog),
		None => existing.roles.clone(),
	};
	let using_expr = stmt.using.as_ref().map(|e| format!("{e}")).or(existing.using_expr.clone());
	let check_expr =
		stmt.with_check.as_ref().map(|e| format!("{e}")).or(existing.check_expr.clone());
	Ok(vec![metadata::put(
		&Key::policy(&table, &stmt.name),
		&Row::RlsPolicy {
			permissive: existing.permissive,
			command: existing.command.clone(),
			roles,
			using_expr,
			check_expr,
		},
	)])
}

/// Lower PostgreSQL `DROP POLICY [IF EXISTS]`.
pub(super) fn lower_pgsql_drop_policy(
	stmt: &DropPolicyStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (_, table) = resolve_pgsql_table_name(&stmt.table.parts, Some(catalog))?;
	ensure_table_exists(catalog, &table)?;
	let sec = catalog.table_security(None, &table).unwrap_or_default();
	let exists = sec.policies.iter().any(|p| p.name == stmt.name);
	if !exists && !stmt.if_exists && !catalog.defers_schema_checks() {
		return Err(PlanError::Custom(format!(
			"policy \"{}\" for table \"{table}\" does not exist",
			stmt.name
		)));
	}
	Ok(vec![metadata::remove(&Key::policy(&table, &stmt.name))])
}

/// Lower PostgreSQL `CREATE ROLE`.
pub(super) fn lower_pgsql_create_role(
	stmt: &CreateRoleStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let existing = catalog.roles();
	if catalog.defers_schema_checks() {
		return Ok(Vec::new());
	}
	if stmt.name == "root"
		|| stmt.name == "postgres"
		|| existing.iter().any(|r| r.name == stmt.name)
	{
		return Err(PlanError::DuplicateObject(format!("role \"{}\" already exists", stmt.name)));
	}
	let opts = &stmt.options;
	Ok(vec![metadata::put(
		&Key::role(&stmt.name),
		&Row::Role {
			superuser: opts.superuser.unwrap_or(false),
			inherit: opts.inherit.unwrap_or(true),
			create_role: opts.create_role.unwrap_or(false),
			create_db: opts.create_db.unwrap_or(false),
			can_login: opts.login.unwrap_or(false),
			replication: opts.replication.unwrap_or(false),
			bypass_rls: opts.bypass_rls.unwrap_or(false),
			conn_limit: opts.connection_limit.unwrap_or(-1),
		},
	)])
}

/// Lower PostgreSQL `ALTER ROLE`.
pub(super) fn lower_pgsql_alter_role(
	stmt: &AlterRoleStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let existing = catalog.roles();
	if catalog.defers_schema_checks() {
		return Ok(Vec::new());
	}
	let Some(role) = existing.iter().find(|r| r.name == stmt.name) else {
		return Err(PlanError::Custom(format!("role \"{}\" does not exist", stmt.name)));
	};
	match &stmt.action {
		AlterRoleAction::RenameTo(new_name) => {
			if new_name != &stmt.name
				&& (new_name == "root"
					|| new_name == "postgres"
					|| existing.iter().any(|r| r.name == *new_name))
			{
				return Err(PlanError::DuplicateObject(format!(
					"role \"{new_name}\" already exists"
				)));
			}
			Ok(vec![
				metadata::remove(&Key::role(&stmt.name)),
				metadata::put(
					&Key::role(new_name),
					&Row::Role {
						superuser: role.superuser,
						inherit: role.inherit,
						create_role: role.create_role,
						create_db: role.create_db,
						can_login: role.can_login,
						replication: role.replication,
						bypass_rls: role.bypass_rls,
						conn_limit: role.conn_limit,
					},
				),
			])
		}
		AlterRoleAction::SetOptions(opts) => Ok(vec![metadata::put(
			&Key::role(&stmt.name),
			&Row::Role {
				superuser: opts.superuser.unwrap_or(role.superuser),
				inherit: opts.inherit.unwrap_or(role.inherit),
				create_role: opts.create_role.unwrap_or(role.create_role),
				create_db: opts.create_db.unwrap_or(role.create_db),
				can_login: opts.login.unwrap_or(role.can_login),
				replication: opts.replication.unwrap_or(role.replication),
				bypass_rls: opts.bypass_rls.unwrap_or(role.bypass_rls),
				conn_limit: opts.connection_limit.unwrap_or(role.conn_limit),
			},
		)]),
	}
}

/// Lower PostgreSQL `DROP ROLE [IF EXISTS]`.
pub(super) fn lower_pgsql_drop_role(
	stmt: &DropRoleStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let existing = catalog.roles();
	if catalog.defers_schema_checks() {
		return Ok(Vec::new());
	}
	let mut exprs = Vec::new();
	for name in &stmt.names {
		let exists = existing.iter().any(|r| r.name == *name);
		if !exists && !stmt.if_exists {
			return Err(PlanError::Custom(format!("role \"{name}\" does not exist")));
		}
		if exists {
			exprs.push(metadata::remove(&Key::role(name)));
		}
	}
	Ok(exprs)
}

fn apply_grant_list(
	sec: &TableSecurityInfo,
	grantee: &str,
	add_table_privs: &[String],
	add_col_privs: &[String],
) -> (Vec<String>, Vec<String>) {
	let mut table_set: BTreeSet<String> = sec
		.grants
		.iter()
		.find(|g| g.grantee.eq_ignore_ascii_case(grantee))
		.map(|g| g.privileges.iter().map(|p| p.to_ascii_uppercase()).collect())
		.unwrap_or_default();
	let mut col_set: BTreeSet<String> = sec
		.grants
		.iter()
		.find(|g| g.grantee.eq_ignore_ascii_case(grantee))
		.map(|g| g.column_privileges.iter().cloned().collect())
		.unwrap_or_default();
	for p in add_table_privs {
		let up = p.to_ascii_uppercase();
		if up == "ALL" {
			table_set.clear();
			table_set.insert("ALL".to_owned());
			break;
		}
		if !table_set.contains("ALL") {
			table_set.insert(up);
		}
	}
	for cp in add_col_privs {
		col_set.insert(cp.clone());
	}
	(table_set.into_iter().collect(), col_set.into_iter().collect())
}

fn apply_revoke_list(
	sec: &TableSecurityInfo,
	grantee: &str,
	rem_table_privs: &[String],
	rem_col_privs: &[String],
) -> (Vec<String>, Vec<String>) {
	let mut table_set: BTreeSet<String> = sec
		.grants
		.iter()
		.find(|g| g.grantee.eq_ignore_ascii_case(grantee))
		.map(|g| g.privileges.iter().map(|p| p.to_ascii_uppercase()).collect())
		.unwrap_or_default();
	let mut col_set: BTreeSet<String> = sec
		.grants
		.iter()
		.find(|g| g.grantee.eq_ignore_ascii_case(grantee))
		.map(|g| g.column_privileges.iter().cloned().collect())
		.unwrap_or_default();

	for p in rem_table_privs {
		let up = p.to_ascii_uppercase();
		if up == "ALL" {
			table_set.clear();
			col_set.clear();
		} else {
			if table_set.remove("ALL") {
				for all_p in ALL_TABLE_PRIVILEGES {
					table_set.insert(all_p.to_owned());
				}
			}
			table_set.remove(&up);
			// Revoking table-level privilege also revokes column-level grants of that privilege.
			let prefix = format!("{up}:");
			col_set.retain(|cp| !cp.to_ascii_uppercase().starts_with(&prefix));
		}
	}
	for cp in rem_col_privs {
		let target = cp.to_ascii_uppercase();
		col_set.retain(|held| !held.eq_ignore_ascii_case(&target));
	}
	(table_set.into_iter().collect(), col_set.into_iter().collect())
}

fn split_pg_privileges(privs: &[TablePrivilege]) -> (Vec<String>, Vec<String>) {
	let mut table_privs = Vec::new();
	let mut col_privs = Vec::new();
	for p in privs {
		let kind = match p.kind {
			PrivilegeKind::All => "ALL",
			PrivilegeKind::Select => "SELECT",
			PrivilegeKind::Insert => "INSERT",
			PrivilegeKind::Update => "UPDATE",
			PrivilegeKind::Delete => "DELETE",
			PrivilegeKind::Truncate => "TRUNCATE",
			PrivilegeKind::References => "REFERENCES",
			PrivilegeKind::Trigger => "TRIGGER",
		};
		if p.columns.is_empty() {
			table_privs.push(kind.to_owned());
		} else {
			for col in &p.columns {
				col_privs.push(format!("{kind}:{}", col.to_ascii_lowercase()));
			}
		}
	}
	(table_privs, col_privs)
}

/// Lower PostgreSQL `GRANT ... ON [TABLE] ... TO ...`.
pub(super) fn lower_pgsql_grant(
	stmt: &PgGrantStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (add_tbl, add_col) = split_pg_privileges(&stmt.privileges);
	let mut exprs = Vec::new();
	for tbl_name in &stmt.tables {
		let (_, table) = resolve_pgsql_table_name(&tbl_name.parts, Some(catalog))?;
		ensure_table_exists(catalog, &table)?;
		let sec = catalog.table_security(None, &table).unwrap_or_default();
		exprs.push(metadata::put(
			&Key::rls(&table),
			&Row::TableRls {
				enabled: sec.rls_enabled,
				forced: sec.rls_forced,
				acl_enforced: true,
			},
		));
		for raw_grantee in &stmt.grantees {
			let grantee = normalize_grantee(raw_grantee, catalog);
			let (privileges, column_privileges) =
				apply_grant_list(&sec, &grantee, &add_tbl, &add_col);
			exprs.push(metadata::put(
				&Key::grant(&table, &grantee),
				&Row::TableGrant {
					privileges,
					column_privileges,
				},
			));
		}
	}
	Ok(exprs)
}

/// Lower PostgreSQL `REVOKE ... ON [TABLE] ... FROM ...`.
pub(super) fn lower_pgsql_revoke(
	stmt: &PgRevokeStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (rem_tbl, rem_col) = split_pg_privileges(&stmt.privileges);
	let mut exprs = Vec::new();
	for tbl_name in &stmt.tables {
		let (_, table) = resolve_pgsql_table_name(&tbl_name.parts, Some(catalog))?;
		ensure_table_exists(catalog, &table)?;
		let sec = catalog.table_security(None, &table).unwrap_or_default();
		exprs.push(metadata::put(
			&Key::rls(&table),
			&Row::TableRls {
				enabled: sec.rls_enabled,
				forced: sec.rls_forced,
				acl_enforced: true,
			},
		));
		for raw_grantee in &stmt.grantees {
			let grantee = normalize_grantee(raw_grantee, catalog);
			let (privileges, column_privileges) =
				apply_revoke_list(&sec, &grantee, &rem_tbl, &rem_col);
			if privileges.is_empty() && column_privileges.is_empty() {
				exprs.push(metadata::remove(&Key::grant(&table, &grantee)));
			} else {
				exprs.push(metadata::put(
					&Key::grant(&table, &grantee),
					&Row::TableGrant {
						privileges,
						column_privileges,
					},
				));
			}
		}
	}
	Ok(exprs)
}

fn split_mysql_privileges(privs: &[String]) -> (Vec<String>, Vec<String>) {
	let mut table_privs = Vec::new();
	let mut col_privs = Vec::new();
	for raw in privs {
		let trimmed = raw.trim();
		if let Some(open) = trimmed.find('(')
			&& trimmed.ends_with(')')
		{
			let kind = trimmed[..open].trim().to_ascii_uppercase();
			let inner = &trimmed[open + 1..trimmed.len() - 1];
			for col in inner.split(',') {
				let c = col.trim().trim_matches('`').to_ascii_lowercase();
				if !c.is_empty() {
					col_privs.push(format!("{kind}:{c}"));
				}
			}
		} else {
			let kind = trimmed.to_ascii_uppercase();
			if !kind.is_empty() && kind != "USAGE" {
				table_privs.push(kind);
			}
		}
	}
	(table_privs, col_privs)
}

/// The tables of the current database a MySQL `GRANT`/`REVOKE ... ON <object>` names.
///
/// Grants are stored in the current database's `__sql_metadata`, so every target resolves to
/// tables of that database: `*`, `*.*` and `<current>.*` name all of its tables, and `table` and
/// `<current>.table` name one. A target qualified with any other database is refused, since the
/// grant would otherwise land on the current database's tables of the same name.
fn parse_mysql_grant_object(
	object: Option<&str>,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<String>, PlanError> {
	let Some(raw) = object else {
		return Err(PlanError::unsupported("GRANT/REVOKE requires an ON target"));
	};
	let cleaned = raw.trim().replace('`', "");
	let parts: Vec<String> = cleaned.split('.').map(|s| s.trim().to_owned()).collect();
	let invalid = || PlanError::unsupported(format!("invalid GRANT/REVOKE target '{raw}'"));
	if parts.iter().any(String::is_empty) {
		return Err(invalid());
	}
	let all_tables = match parts.as_slice() {
		[t] => t == "*",
		[db, t] if db == "*" => {
			if t != "*" {
				return Err(invalid());
			}
			true
		}
		[db, t] => {
			if !catalog.current_database().is_some_and(|cur| cur.eq_ignore_ascii_case(db)) {
				return Err(PlanError::UnsupportedStatement(format!(
					"GRANT/REVOKE on a database other than the current one: {raw}"
				)));
			}
			t == "*"
		}
		_ => return Err(invalid()),
	};
	if all_tables {
		return Ok(catalog.constraint_tables().into_iter().map(|t| t.name).collect());
	}
	let (_, table) = resolve_mysql_table_name(&parts, Some(catalog))?;
	ensure_table_exists(catalog, &table)?;
	Ok(vec![table])
}

/// Lower MySQL `GRANT ... ON [db.]table TO 'user'[@'host']`.
pub(super) fn lower_mysql_grant(
	stmt: &MyGrantStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (add_tbl, add_col) = split_mysql_privileges(&stmt.privileges);
	let tables = parse_mysql_grant_object(stmt.object.as_deref(), catalog)?;
	let grantee = normalize_grantee(&stmt.user, catalog);
	let mut exprs = Vec::new();
	for table in tables {
		let sec = catalog.table_security(None, &table).unwrap_or_default();
		exprs.push(metadata::put(
			&Key::rls(&table),
			&Row::TableRls {
				enabled: sec.rls_enabled,
				forced: sec.rls_forced,
				acl_enforced: true,
			},
		));
		let (privileges, column_privileges) = apply_grant_list(&sec, &grantee, &add_tbl, &add_col);
		exprs.push(metadata::put(
			&Key::grant(&table, &grantee),
			&Row::TableGrant {
				privileges,
				column_privileges,
			},
		));
	}
	Ok(exprs)
}

/// Lower MySQL `REVOKE ... ON [db.]table FROM 'user'[@'host']`.
pub(super) fn lower_mysql_revoke(
	stmt: &MyRevokeStmt,
	catalog: &dyn BinderCatalog,
) -> Result<Vec<Expr>, PlanError> {
	let (rem_tbl, rem_col) = split_mysql_privileges(&stmt.privileges);
	let tables = parse_mysql_grant_object(stmt.object.as_deref(), catalog)?;
	let grantee = normalize_grantee(&stmt.user, catalog);
	let mut exprs = Vec::new();
	for table in tables {
		let sec = catalog.table_security(None, &table).unwrap_or_default();
		exprs.push(metadata::put(
			&Key::rls(&table),
			&Row::TableRls {
				enabled: sec.rls_enabled,
				forced: sec.rls_forced,
				acl_enforced: true,
			},
		));
		let (privileges, column_privileges) = apply_revoke_list(&sec, &grantee, &rem_tbl, &rem_col);
		if privileges.is_empty() && column_privileges.is_empty() {
			exprs.push(metadata::remove(&Key::grant(&table, &grantee)));
		} else {
			exprs.push(metadata::put(
				&Key::grant(&table, &grantee),
				&Row::TableGrant {
					privileges,
					column_privileges,
				},
			));
		}
	}
	Ok(exprs)
}
