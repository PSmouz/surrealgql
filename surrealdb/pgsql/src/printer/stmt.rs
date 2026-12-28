//! PostgreSQL Statement printing and formatting.

use core::fmt;

use crate::ast::expr::{Expr, NullsOrder, OrderByItem, OrderDirection};
use crate::ast::graph::{
	CreatePropertyGraphStmt, DropPropertyGraphStmt, EdgeTableDef, GraphColumnDef,
	GraphEdgeDirection, GraphEdgePattern, GraphElementPattern, GraphPathPattern, GraphPattern,
	GraphQuantifier, GraphVertexPattern, VertexTableDef,
};
use crate::ast::json::{JsonTable, JsonTableColumn};
use crate::ast::stmt::{
	AlterDomainAction, AlterDomainStmt, AlterPolicyStmt, AlterRoleAction, AlterRoleStmt,
	AlterSequenceStmt, AlterTableAction, AlterTableStmt, AlterTypeAction, AlterTypeStmt,
	ColumnConstraint, ColumnDef, CommentObjectType, CommentOnStmt, CommonTableExpr, CopyDirection,
	CopyFormat, CopyStmt, CopyTarget, CreateCompositeTypeStmt, CreateDatabaseStmt,
	CreateDomainStmt, CreateExtensionStmt, CreateIndexStmt, CreatePolicyStmt, CreateRoleStmt,
	CreateSchemaStmt, CreateSequenceStmt, CreateTableAsStmt, CreateTableStmt, CreateTypeStmt,
	CreateViewStmt, DeallocateStmt, DeleteStmt, DiscardStmt, DiscardTarget, DistinctClause, DoStmt,
	DomainConstraint, DomainConstraintKind, DropDatabaseStmt, DropObjectType, DropPolicyStmt,
	DropRoleStmt, DropStmt, EnumValuePlacement, ExecuteStmt, ExplainStmt, GeneratedStorage,
	GrantStmt, IdentityGeneration, IdentityOptions, IndexElem, InsertOverriding, InsertStmt,
	IsolationLevel, JoinCondition, JoinType, LockingClause, LockingStrength, LockingWaitPolicy,
	OnConflictAction, OnConflictClause, PolicyCommand, PrepareStmt, ReferentialAction,
	RefreshMaterializedViewStmt, RelOption, ResTarget, ResetStmt, RevokeStmt, RoleOptions,
	SelectStmt, SetClause, SetOpKind, SetOperation, SetStmt, ShowStmt, Statement, TableAlias,
	TableConstraint, TablePrivilege, TableRef, TransactionStmt, TruncateStmt, UpdateStmt,
	WindowDef, WithClause,
};
use crate::printer::ToPgSql;
use crate::printer::expr::{print_ident, print_string_literal};

fn print_identity_options(f: &mut fmt::Formatter<'_>, options: &IdentityOptions) -> fmt::Result {
	if options.is_empty() {
		return Ok(());
	}
	f.write_str(" (")?;
	let mut first = true;
	let mut sep = |f: &mut fmt::Formatter<'_>| -> fmt::Result {
		if first {
			first = false;
			Ok(())
		} else {
			f.write_str(" ")
		}
	};
	if let Some(parts) = &options.sequence_name {
		sep(f)?;
		f.write_str("SEQUENCE NAME ")?;
		for (i, part) in parts.iter().enumerate() {
			if i > 0 {
				f.write_str(".")?;
			}
			print_ident(f, part)?;
		}
	}
	if let Some(inc) = options.increment {
		sep(f)?;
		write!(f, "INCREMENT BY {inc}")?;
	}
	if let Some(min) = options.min_value {
		sep(f)?;
		match min {
			Some(v) => write!(f, "MINVALUE {v}")?,
			None => f.write_str("NO MINVALUE")?,
		}
	}
	if let Some(max) = options.max_value {
		sep(f)?;
		match max {
			Some(v) => write!(f, "MAXVALUE {v}")?,
			None => f.write_str("NO MAXVALUE")?,
		}
	}
	if let Some(start) = options.start {
		sep(f)?;
		write!(f, "START WITH {start}")?;
	}
	if let Some(cache) = options.cache {
		sep(f)?;
		write!(f, "CACHE {cache}")?;
	}
	if let Some(cycle) = options.cycle {
		sep(f)?;
		f.write_str(if cycle {
			"CYCLE"
		} else {
			"NO CYCLE"
		})?;
	}
	if let Some(restart) = options.restart {
		sep(f)?;
		match restart {
			Some(v) => write!(f, "RESTART WITH {v}")?,
			None => f.write_str("RESTART")?,
		}
	}
	f.write_str(")")
}

fn print_alter_identity_options(
	f: &mut fmt::Formatter<'_>,
	options: &IdentityOptions,
) -> fmt::Result {
	if let Some(inc) = options.increment {
		write!(f, " SET INCREMENT BY {inc}")?;
	}
	if let Some(min) = options.min_value {
		match min {
			Some(v) => write!(f, " SET MINVALUE {v}")?,
			None => f.write_str(" SET NO MINVALUE")?,
		}
	}
	if let Some(max) = options.max_value {
		match max {
			Some(v) => write!(f, " SET MAXVALUE {v}")?,
			None => f.write_str(" SET NO MAXVALUE")?,
		}
	}
	if let Some(start) = options.start {
		write!(f, " SET START WITH {start}")?;
	}
	if let Some(cache) = options.cache {
		write!(f, " SET CACHE {cache}")?;
	}
	if let Some(cycle) = options.cycle {
		f.write_str(if cycle {
			" SET CYCLE"
		} else {
			" SET NO CYCLE"
		})?;
	}
	if let Some(restart) = options.restart {
		match restart {
			Some(v) => write!(f, " RESTART WITH {v}")?,
			None => f.write_str(" RESTART")?,
		}
	}
	Ok(())
}

impl ToPgSql for ResTarget {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.expr.to_pgsql(f)?;
		if let Some(ref alias) = self.alias {
			f.write_str(" AS ")?;
			print_ident(f, alias)?;
		}
		Ok(())
	}
}

impl ToPgSql for TableAlias {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(" AS ")?;
		print_ident(f, &self.name)?;
		if !self.columns.is_empty() {
			f.write_str("(")?;
			for (i, col) in self.columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for OrderByItem {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.expr.to_pgsql(f)?;
		if let Some(dir) = self.direction {
			match dir {
				OrderDirection::Asc => f.write_str(" ASC")?,
				OrderDirection::Desc => f.write_str(" DESC")?,
			}
		}
		if let Some(nulls) = self.nulls {
			match nulls {
				NullsOrder::First => f.write_str(" NULLS FIRST")?,
				NullsOrder::Last => f.write_str(" NULLS LAST")?,
			}
		}
		Ok(())
	}
}

impl ToPgSql for JoinType {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Inner => f.write_str("INNER JOIN"),
			Self::Left => f.write_str("LEFT JOIN"),
			Self::Right => f.write_str("RIGHT JOIN"),
			Self::Full => f.write_str("FULL JOIN"),
			Self::Cross => f.write_str("CROSS JOIN"),
		}
	}
}

impl ToPgSql for JoinCondition {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::On(expr) => {
				f.write_str(" ON ")?;
				expr.to_pgsql(f)
			}
			Self::Using(cols) => {
				f.write_str(" USING (")?;
				for (i, col) in cols.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					print_ident(f, col)?;
				}
				f.write_str(")")
			}
			Self::Natural => Ok(()),
		}
	}
}

impl ToPgSql for TableRef {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Table {
				name,
				alias,
				..
			} => {
				name.to_pgsql(f)?;
				if let Some(a) = alias {
					a.to_pgsql(f)?;
				}
				Ok(())
			}
			Self::Function {
				lateral,
				function,
				alias,
				with_ordinality,
				..
			} => {
				if *lateral {
					f.write_str("LATERAL ")?;
				}
				function.to_pgsql(f)?;
				if *with_ordinality {
					f.write_str(" WITH ORDINALITY")?;
				}
				if let Some(alias) = alias {
					alias.to_pgsql(f)?;
				}
				Ok(())
			}
			Self::Subquery {
				lateral,
				query,
				alias,
				..
			} => {
				if *lateral {
					f.write_str("LATERAL ")?;
				}
				f.write_str("(")?;
				query.to_pgsql(f)?;
				f.write_str(")")?;
				alias.to_pgsql(f)
			}
			Self::Join {
				left,
				join_type,
				right,
				condition,
				..
			} => {
				left.to_pgsql(f)?;
				f.write_str(" ")?;
				if matches!(condition, Some(JoinCondition::Natural)) {
					f.write_str("NATURAL ")?;
				}
				join_type.to_pgsql(f)?;
				f.write_str(" ")?;
				right.to_pgsql(f)?;
				if let Some(cond) = condition {
					cond.to_pgsql(f)?;
				}
				Ok(())
			}
			Self::GraphTable {
				graph_name,
				pattern,
				columns,
				alias,
				..
			} => {
				f.write_str("GRAPH_TABLE(")?;
				graph_name.to_pgsql(f)?;
				f.write_str(", MATCH ")?;
				pattern.to_pgsql(f)?;
				if !columns.is_empty() {
					f.write_str(" COLUMNS (")?;
					for (i, col) in columns.iter().enumerate() {
						if i > 0 {
							f.write_str(", ")?;
						}
						col.to_pgsql(f)?;
					}
					f.write_str(")")?;
				}
				f.write_str(")")?;
				if let Some(a) = alias {
					a.to_pgsql(f)?;
				}
				Ok(())
			}
			Self::JsonTable(jt) => jt.to_pgsql(f),
		}
	}
}

impl ToPgSql for SetOpKind {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Union => f.write_str("UNION"),
			Self::Intersect => f.write_str("INTERSECT"),
			Self::Except => f.write_str("EXCEPT"),
		}
	}
}

impl ToPgSql for SetOperation {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(" ")?;
		self.op.to_pgsql(f)?;
		if self.all {
			f.write_str(" ALL")?;
		}
		f.write_str(" ")?;
		self.right.to_pgsql(f)
	}
}

impl ToPgSql for WithClause {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("WITH ")?;
		if self.recursive {
			f.write_str("RECURSIVE ")?;
		}
		for (i, cte) in self.ctes.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			cte.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for CommonTableExpr {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		print_ident(f, &self.name)?;
		if !self.columns.is_empty() {
			f.write_str(" (")?;
			for (i, col) in self.columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		f.write_str(" AS ")?;
		if let Some(mat) = self.materialized {
			if mat {
				f.write_str("MATERIALIZED ")?;
			} else {
				f.write_str("NOT MATERIALIZED ")?;
			}
		}
		f.write_str("(")?;
		self.query.to_pgsql(f)?;
		f.write_str(")")
	}
}

impl ToPgSql for WindowDef {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		print_ident(f, &self.name)?;
		f.write_str(" AS ")?;
		self.spec.to_pgsql(f)
	}
}

impl ToPgSql for LockingClause {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self.strength {
			LockingStrength::Update => f.write_str("FOR UPDATE")?,
			LockingStrength::NoKeyUpdate => f.write_str("FOR NO KEY UPDATE")?,
			LockingStrength::Share => f.write_str("FOR SHARE")?,
			LockingStrength::KeyShare => f.write_str("FOR KEY SHARE")?,
		}
		if !self.tables.is_empty() {
			f.write_str(" OF ")?;
			for (i, table) in self.tables.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				table.to_pgsql(f)?;
			}
		}
		match self.wait_policy {
			LockingWaitPolicy::Block => {}
			LockingWaitPolicy::NoWait => f.write_str(" NOWAIT")?,
			LockingWaitPolicy::SkipLocked => f.write_str(" SKIP LOCKED")?,
		}
		Ok(())
	}
}

impl ToPgSql for SelectStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(group) = &self.group {
			if let Some(w) = &self.with {
				w.to_pgsql(f)?;
				f.write_str(" ")?;
			}
			f.write_str("(")?;
			group.to_pgsql(f)?;
			f.write_str(")")?;
			return self.print_after_query(f);
		}

		if let Some(ref w) = self.with {
			w.to_pgsql(f)?;
			f.write_str(" ")?;
		}

		f.write_str("SELECT")?;

		if let Some(ref distinct) = self.distinct {
			match distinct {
				DistinctClause::All => f.write_str(" DISTINCT")?,
				DistinctClause::On(exprs) => {
					f.write_str(" DISTINCT ON (")?;
					for (i, expr) in exprs.iter().enumerate() {
						if i > 0 {
							f.write_str(", ")?;
						}
						expr.to_pgsql(f)?;
					}
					f.write_str(")")?;
				}
			}
		}

		f.write_str(" ")?;
		for (i, target) in self.targets.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			target.to_pgsql(f)?;
		}

		if !self.from.is_empty() {
			f.write_str(" FROM ")?;
			for (i, r) in self.from.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				r.to_pgsql(f)?;
			}
		}

		if let Some(ref w) = self.where_clause {
			f.write_str(" WHERE ")?;
			w.to_pgsql(f)?;
		}

		if !self.group_by.is_empty() {
			f.write_str(" GROUP BY ")?;
			for (i, g) in self.group_by.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				g.to_pgsql(f)?;
			}
		}

		if let Some(ref h) = self.having {
			f.write_str(" HAVING ")?;
			h.to_pgsql(f)?;
		}

		if !self.window.is_empty() {
			f.write_str(" WINDOW ")?;
			for (i, w) in self.window.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				w.to_pgsql(f)?;
			}
		}

		self.print_after_query(f)
	}
}

impl SelectStmt {
	/// The set operations that follow the query and the clauses that close the statement.
	fn print_after_query(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(ref s) = self.set_op {
			s.to_pgsql(f)?;
		}

		if !self.order_by.is_empty() {
			f.write_str(" ORDER BY ")?;
			for (i, o) in self.order_by.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				o.to_pgsql(f)?;
			}
		}

		if let Some(ref l) = self.limit {
			f.write_str(" LIMIT ")?;
			l.to_pgsql(f)?;
		}

		if let Some(ref o) = self.offset {
			f.write_str(" OFFSET ")?;
			o.to_pgsql(f)?;
		}

		for lock in &self.locking {
			f.write_str(" ")?;
			lock.to_pgsql(f)?;
		}

		Ok(())
	}
}

impl ToPgSql for SetClause {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		print_ident(f, &self.column)?;
		f.write_str(" = ")?;
		self.value.to_pgsql(f)
	}
}

impl ToPgSql for OnConflictAction {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::DoNothing => f.write_str("DO NOTHING"),
			Self::DoUpdate(assignments) => {
				f.write_str("DO UPDATE SET ")?;
				for (i, a) in assignments.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					a.to_pgsql(f)?;
				}
				Ok(())
			}
		}
	}
}

impl ToPgSql for OnConflictClause {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(" ON CONFLICT")?;
		if let Some(ref target) = self.target {
			f.write_str(" (")?;
			for (i, col) in target.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		if let Some(ref predicate) = self.target_where {
			f.write_str(" WHERE ")?;
			predicate.to_pgsql(f)?;
		}
		f.write_str(" ")?;
		self.action.to_pgsql(f)?;
		if let Some(ref condition) = self.where_clause {
			f.write_str(" WHERE ")?;
			condition.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for InsertStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(ref w) = self.with {
			w.to_pgsql(f)?;
			f.write_str(" ")?;
		}

		f.write_str("INSERT INTO ")?;
		self.relation.to_pgsql(f)?;
		if let Some(ref alias) = self.alias {
			f.write_str(" AS ")?;
			print_ident(f, alias)?;
		}

		if !self.columns.is_empty() {
			f.write_str(" (")?;
			for (i, col) in self.columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}

		if let Some(overriding) = self.overriding {
			match overriding {
				InsertOverriding::System => f.write_str(" OVERRIDING SYSTEM VALUE")?,
				InsertOverriding::User => f.write_str(" OVERRIDING USER VALUE")?,
			}
		}

		if let Some(ref rows) = self.values {
			f.write_str(" VALUES ")?;
			for (r_idx, row) in rows.iter().enumerate() {
				if r_idx > 0 {
					f.write_str(", ")?;
				}
				f.write_str("(")?;
				for (c_idx, val) in row.iter().enumerate() {
					if c_idx > 0 {
						f.write_str(", ")?;
					}
					val.to_pgsql(f)?;
				}
				f.write_str(")")?;
			}
		} else if let Some(ref query) = self.query {
			f.write_str(" ")?;
			query.to_pgsql(f)?;
		}

		if let Some(ref conflict) = self.on_conflict {
			conflict.to_pgsql(f)?;
		}

		if let Some(ref ret) = self.returning {
			f.write_str(" RETURNING ")?;
			for (i, t) in ret.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				t.to_pgsql(f)?;
			}
		}

		Ok(())
	}
}

impl ToPgSql for UpdateStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(ref w) = self.with {
			w.to_pgsql(f)?;
			f.write_str(" ")?;
		}

		f.write_str("UPDATE ")?;
		self.relation.to_pgsql(f)?;
		if let Some(ref alias) = self.alias {
			f.write_str(" AS ")?;
			print_ident(f, alias)?;
		}
		f.write_str(" SET ")?;

		for (i, a) in self.assignments.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			a.to_pgsql(f)?;
		}

		if let Some(ref from) = self.from {
			f.write_str(" FROM ")?;
			for (i, r) in from.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				r.to_pgsql(f)?;
			}
		}

		if let Some(ref w) = self.where_clause {
			f.write_str(" WHERE ")?;
			w.to_pgsql(f)?;
		}

		if let Some(ref ret) = self.returning {
			f.write_str(" RETURNING ")?;
			for (i, t) in ret.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				t.to_pgsql(f)?;
			}
		}

		Ok(())
	}
}

impl ToPgSql for DeleteStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(ref w) = self.with {
			w.to_pgsql(f)?;
			f.write_str(" ")?;
		}

		f.write_str("DELETE FROM ")?;
		self.relation.to_pgsql(f)?;
		if let Some(ref alias) = self.alias {
			f.write_str(" AS ")?;
			print_ident(f, alias)?;
		}

		if let Some(ref using) = self.using {
			f.write_str(" USING ")?;
			for (i, r) in using.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				r.to_pgsql(f)?;
			}
		}

		if let Some(ref w) = self.where_clause {
			f.write_str(" WHERE ")?;
			w.to_pgsql(f)?;
		}

		if let Some(ref ret) = self.returning {
			f.write_str(" RETURNING ")?;
			for (i, t) in ret.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				t.to_pgsql(f)?;
			}
		}

		Ok(())
	}
}

impl ToPgSql for TruncateStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("TRUNCATE TABLE ")?;
		for (i, table) in self.tables.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			table.to_pgsql(f)?;
		}
		if self.restart_identity {
			f.write_str(" RESTART IDENTITY")?;
		}
		if self.cascade {
			f.write_str(" CASCADE")?;
		}
		Ok(())
	}
}

impl ToPgSql for ColumnConstraint {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::PrimaryKey {
				name,
				timing,
			} => {
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("PRIMARY KEY")?;
				f.write_str(timing.sql())
			}
			Self::NotNull => f.write_str("NOT NULL"),
			Self::Null => f.write_str("NULL"),
			Self::Unique {
				name,
				timing,
			} => {
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("UNIQUE")?;
				f.write_str(timing.sql())
			}
			Self::Default(expr) => {
				f.write_str("DEFAULT ")?;
				expr.to_pgsql(f)
			}
			Self::References {
				table,
				column,
				on_delete,
				on_update,
				timing,
			} => {
				f.write_str("REFERENCES ")?;
				table.to_pgsql(f)?;
				if let Some(col) = column {
					f.write_str("(")?;
					print_ident(f, col)?;
					f.write_str(")")?;
				}
				write_referential_actions(f, *on_delete, *on_update)?;
				f.write_str(timing.sql())
			}
			Self::Check {
				name,
				expr,
			} => write_check(f, name.as_deref(), expr),
			Self::Identity {
				generation,
				options,
			} => {
				match generation {
					IdentityGeneration::Always => f.write_str("GENERATED ALWAYS AS IDENTITY")?,
					IdentityGeneration::ByDefault => {
						f.write_str("GENERATED BY DEFAULT AS IDENTITY")?
					}
				}
				print_identity_options(f, options)?;
				Ok(())
			}
			Self::Generated {
				expr,
				storage,
			} => {
				f.write_str("GENERATED ALWAYS AS (")?;
				expr.to_pgsql(f)?;
				f.write_str(") ")?;
				match storage {
					GeneratedStorage::Stored => f.write_str("STORED"),
					GeneratedStorage::Virtual => f.write_str("VIRTUAL"),
				}
			}
			Self::Collate(collation) => {
				f.write_str("COLLATE ")?;
				collation.to_pgsql(f)
			}
			Self::Unsupported {
				feature,
			} => f.write_str(feature),
		}
	}
}

/// `[CONSTRAINT name ]CHECK (expr)`.
fn write_check(f: &mut fmt::Formatter<'_>, name: Option<&str>, expr: &Expr) -> fmt::Result {
	if let Some(name) = name {
		f.write_str("CONSTRAINT ")?;
		print_ident(f, name)?;
		f.write_str(" ")?;
	}
	f.write_str("CHECK (")?;
	expr.to_pgsql(f)?;
	f.write_str(")")
}

impl ToPgSql for ColumnDef {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		print_ident(f, &self.name)?;
		f.write_str(" ")?;
		self.data_type.to_pgsql(f)?;
		for c in &self.constraints {
			f.write_str(" ")?;
			c.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for TableConstraint {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Exclude {
				name,
				method,
				elements,
				timing,
			} => {
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("EXCLUDE ")?;
				if let Some(method) = method {
					f.write_str("USING ")?;
					print_ident(f, method)?;
					f.write_str(" ")?;
				}
				f.write_str("(")?;
				for (i, element) in elements.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					print_ident(f, &element.column)?;
					f.write_str(" WITH ")?;
					f.write_str(&element.operator)?;
				}
				f.write_str(")")?;
				f.write_str(timing.sql())
			}
			Self::PrimaryKey {
				name,
				columns,
				timing,
			} => {
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("PRIMARY KEY (")?;
				for (i, col) in columns.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					print_ident(f, col)?;
				}
				f.write_str(")")?;
				f.write_str(timing.sql())
			}
			Self::Unique {
				name,
				columns,
				timing,
			} => {
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("UNIQUE (")?;
				for (i, col) in columns.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					print_ident(f, col)?;
				}
				f.write_str(")")?;
				f.write_str(timing.sql())
			}
			Self::ForeignKey {
				name,
				columns,
				ref_table,
				ref_columns,
				on_delete,
				on_update,
				timing,
			} => {
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("FOREIGN KEY (")?;
				for (i, col) in columns.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					print_ident(f, col)?;
				}
				f.write_str(") REFERENCES ")?;
				ref_table.to_pgsql(f)?;
				if !ref_columns.is_empty() {
					f.write_str(" (")?;
					for (i, col) in ref_columns.iter().enumerate() {
						if i > 0 {
							f.write_str(", ")?;
						}
						print_ident(f, col)?;
					}
					f.write_str(")")?;
				}
				write_referential_actions(f, *on_delete, *on_update)?;
				f.write_str(timing.sql())
			}
			Self::Check {
				name,
				expr,
			} => write_check(f, name.as_deref(), expr),
		}
	}
}

/// Writes ` ON DELETE <action>` unless the action is the default.
fn write_referential_actions(
	f: &mut fmt::Formatter<'_>,
	on_delete: ReferentialAction,
	on_update: ReferentialAction,
) -> fmt::Result {
	if on_delete != ReferentialAction::NoAction {
		f.write_str(" ON DELETE ")?;
		f.write_str(on_delete.sql())?;
	}
	if on_update != ReferentialAction::NoAction {
		f.write_str(" ON UPDATE ")?;
		f.write_str(on_update.sql())?;
	}
	Ok(())
}

impl ToPgSql for CreateTableStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE ")?;
		if self.temporary {
			f.write_str("TEMPORARY ")?;
		}
		f.write_str("TABLE ")?;
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		f.write_str(" (")?;

		let mut first = true;
		for col in &self.columns {
			if !first {
				f.write_str(", ")?;
			}
			first = false;
			col.to_pgsql(f)?;
		}

		for c in &self.constraints {
			if !first {
				f.write_str(", ")?;
			}
			first = false;
			c.to_pgsql(f)?;
		}

		for like in &self.likes {
			if !first {
				f.write_str(", ")?;
			}
			first = false;
			f.write_str("LIKE ")?;
			like.source.to_pgsql(f)?;
		}

		f.write_str(")")?;
		if let Some(on_commit) = self.on_commit {
			match on_commit {
				crate::ast::stmt::OnCommitAction::PreserveRows => {
					f.write_str(" ON COMMIT PRESERVE ROWS")?;
				}
				crate::ast::stmt::OnCommitAction::DeleteRows => {
					f.write_str(" ON COMMIT DELETE ROWS")?;
				}
				crate::ast::stmt::OnCommitAction::Drop => {
					f.write_str(" ON COMMIT DROP")?;
				}
			}
		}
		Ok(())
	}
}

impl ToPgSql for CreateTableAsStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE ")?;
		if self.temporary {
			f.write_str("TEMPORARY ")?;
		}
		f.write_str("TABLE ")?;
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		if !self.columns.is_empty() {
			f.write_str(" (")?;
			for (i, col) in self.columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		if let Some(on_commit) = self.on_commit {
			match on_commit {
				crate::ast::stmt::OnCommitAction::PreserveRows => {
					f.write_str(" ON COMMIT PRESERVE ROWS")?;
				}
				crate::ast::stmt::OnCommitAction::DeleteRows => {
					f.write_str(" ON COMMIT DELETE ROWS")?;
				}
				crate::ast::stmt::OnCommitAction::Drop => {
					f.write_str(" ON COMMIT DROP")?;
				}
			}
		}
		f.write_str(" AS ")?;
		self.query.to_pgsql(f)?;
		if !self.with_data {
			f.write_str(" WITH NO DATA")?;
		}
		Ok(())
	}
}

impl ToPgSql for DropObjectType {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Table => f.write_str("TABLE"),
			Self::Index => f.write_str("INDEX"),
			Self::View => f.write_str("VIEW"),
			Self::MaterializedView => f.write_str("MATERIALIZED VIEW"),
			Self::Schema => f.write_str("SCHEMA"),
			Self::Type => f.write_str("TYPE"),
			Self::Domain => f.write_str("DOMAIN"),
			Self::Sequence => f.write_str("SEQUENCE"),
		}
	}
}

impl ToPgSql for CreateSequenceStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE SEQUENCE ")?;
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		if let Some(ty) = &self.as_type {
			write!(f, " AS {ty}")?;
		}
		if let Some(inc) = self.increment {
			write!(f, " INCREMENT BY {inc}")?;
		}
		if let Some(min) = self.min_value {
			match min {
				Some(n) => write!(f, " MINVALUE {n}")?,
				None => f.write_str(" NO MINVALUE")?,
			}
		}
		if let Some(max) = self.max_value {
			match max {
				Some(n) => write!(f, " MAXVALUE {n}")?,
				None => f.write_str(" NO MAXVALUE")?,
			}
		}
		if let Some(start) = self.start {
			write!(f, " START {start}")?;
		}
		if let Some(cache) = self.cache {
			write!(f, " CACHE {cache}")?;
		}
		if let Some(cycle) = self.cycle {
			f.write_str(if cycle {
				" CYCLE"
			} else {
				" NO CYCLE"
			})?;
		}
		if let Some(owned) = &self.owned_by {
			f.write_str(" OWNED BY ")?;
			match owned {
				Some(owner) => owner.to_pgsql(f)?,
				None => f.write_str("NONE")?,
			}
		}
		Ok(())
	}
}

impl ToPgSql for AlterSequenceStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER SEQUENCE ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		if let Some(ty) = &self.as_type {
			write!(f, " AS {ty}")?;
		}
		if let Some(inc) = self.increment {
			write!(f, " INCREMENT BY {inc}")?;
		}
		if let Some(min) = self.min_value {
			match min {
				Some(n) => write!(f, " MINVALUE {n}")?,
				None => f.write_str(" NO MINVALUE")?,
			}
		}
		if let Some(max) = self.max_value {
			match max {
				Some(n) => write!(f, " MAXVALUE {n}")?,
				None => f.write_str(" NO MAXVALUE")?,
			}
		}
		if let Some(start) = self.start {
			write!(f, " START {start}")?;
		}
		if let Some(restart) = self.restart {
			match restart {
				Some(n) => write!(f, " RESTART WITH {n}")?,
				None => f.write_str(" RESTART")?,
			}
		}
		if let Some(cache) = self.cache {
			write!(f, " CACHE {cache}")?;
		}
		if let Some(cycle) = self.cycle {
			f.write_str(if cycle {
				" CYCLE"
			} else {
				" NO CYCLE"
			})?;
		}
		if let Some(owned) = &self.owned_by {
			f.write_str(" OWNED BY ")?;
			match owned {
				Some(owner) => owner.to_pgsql(f)?,
				None => f.write_str("NONE")?,
			}
		}
		if let Some(new_name) = &self.rename_to {
			f.write_str(" RENAME TO ")?;
			print_ident(f, new_name)?;
		}
		if let Some(new_schema) = &self.set_schema {
			f.write_str(" SET SCHEMA ")?;
			print_ident(f, new_schema)?;
		}
		Ok(())
	}
}

impl ToPgSql for CreateDomainStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE DOMAIN ")?;
		self.name.to_pgsql(f)?;
		f.write_str(" AS ")?;
		self.data_type.to_pgsql(f)?;
		for constraint in &self.constraints {
			f.write_str(" ")?;
			print_domain_constraint(f, constraint)?;
		}
		Ok(())
	}
}

/// Print a domain constraint with its optional `CONSTRAINT name` prefix.
fn print_domain_constraint(f: &mut fmt::Formatter<'_>, c: &DomainConstraint) -> fmt::Result {
	if let Some(name) = &c.name {
		f.write_str("CONSTRAINT ")?;
		print_ident(f, name)?;
		f.write_str(" ")?;
	}
	match &c.kind {
		DomainConstraintKind::NotNull => f.write_str("NOT NULL"),
		DomainConstraintKind::Null => f.write_str("NULL"),
		DomainConstraintKind::Check(expr) => {
			f.write_str("CHECK (")?;
			expr.to_pgsql(f)?;
			f.write_str(")")
		}
		DomainConstraintKind::Default(expr) => {
			f.write_str("DEFAULT ")?;
			expr.to_pgsql(f)
		}
	}
}

impl ToPgSql for AlterDomainStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER DOMAIN ")?;
		self.name.to_pgsql(f)?;
		match &self.action {
			AlterDomainAction::SetDefault(expr) => {
				f.write_str(" SET DEFAULT ")?;
				expr.to_pgsql(f)
			}
			AlterDomainAction::DropDefault => f.write_str(" DROP DEFAULT"),
			AlterDomainAction::SetNotNull => f.write_str(" SET NOT NULL"),
			AlterDomainAction::DropNotNull => f.write_str(" DROP NOT NULL"),
			AlterDomainAction::AddConstraint {
				name,
				check,
			} => {
				f.write_str(" ADD ")?;
				if let Some(name) = name {
					f.write_str("CONSTRAINT ")?;
					print_ident(f, name)?;
					f.write_str(" ")?;
				}
				f.write_str("CHECK (")?;
				check.to_pgsql(f)?;
				f.write_str(")")
			}
			AlterDomainAction::DropConstraint {
				name,
				if_exists,
			} => {
				f.write_str(" DROP CONSTRAINT ")?;
				if *if_exists {
					f.write_str("IF EXISTS ")?;
				}
				print_ident(f, name)
			}
			AlterDomainAction::ValidateConstraint {
				name,
			} => {
				f.write_str(" VALIDATE CONSTRAINT ")?;
				print_ident(f, name)
			}
		}
	}
}

impl ToPgSql for CreateCompositeTypeStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE TYPE ")?;
		self.name.to_pgsql(f)?;
		f.write_str(" AS (")?;
		for (i, attr) in self.attributes.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			print_ident(f, &attr.name)?;
			f.write_str(" ")?;
			attr.data_type.to_pgsql(f)?;
		}
		f.write_str(")")
	}
}

impl ToPgSql for DropStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DROP ")?;
		self.object_type.to_pgsql(f)?;
		if self.if_exists {
			f.write_str(" IF EXISTS")?;
		}
		f.write_str(" ")?;
		for (i, name) in self.names.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			name.to_pgsql(f)?;
		}
		if self.cascade {
			f.write_str(" CASCADE")?;
		}
		Ok(())
	}
}

impl ToPgSql for CommentObjectType {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Table => f.write_str("TABLE"),
			Self::View => f.write_str("VIEW"),
			Self::MaterializedView => f.write_str("MATERIALIZED VIEW"),
			Self::Column => f.write_str("COLUMN"),
			Self::Index => f.write_str("INDEX"),
			Self::Schema => f.write_str("SCHEMA"),
			Self::Type => f.write_str("TYPE"),
			Self::Domain => f.write_str("DOMAIN"),
			Self::Sequence => f.write_str("SEQUENCE"),
		}
	}
}

impl ToPgSql for CommentOnStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("COMMENT ON ")?;
		self.object_type.to_pgsql(f)?;
		f.write_str(" ")?;
		self.name.to_pgsql(f)?;
		f.write_str(" IS ")?;
		match &self.comment {
			Some(text) => print_string_literal(f, text),
			None => f.write_str("NULL"),
		}
	}
}

impl ToPgSql for TransactionStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Begin {
				read_only,
				isolation,
				..
			} => {
				f.write_str("BEGIN")?;
				if let Some(isolation) = isolation {
					f.write_str(" ISOLATION LEVEL ")?;
					f.write_str(match isolation {
						IsolationLevel::ReadUncommitted => "READ UNCOMMITTED",
						IsolationLevel::ReadCommitted => "READ COMMITTED",
						IsolationLevel::RepeatableRead => "REPEATABLE READ",
						IsolationLevel::Serializable => "SERIALIZABLE",
					})?;
				}
				if *read_only {
					f.write_str(" READ ONLY")?;
				}
				Ok(())
			}
			Self::Commit {
				..
			} => f.write_str("COMMIT"),
			Self::Rollback {
				..
			} => f.write_str("ROLLBACK"),
			Self::Savepoint {
				name,
				..
			} => {
				f.write_str("SAVEPOINT ")?;
				print_ident(f, name)
			}
			Self::ReleaseSavepoint {
				name,
				..
			} => {
				f.write_str("RELEASE SAVEPOINT ")?;
				print_ident(f, name)
			}
			Self::RollbackToSavepoint {
				name,
				..
			} => {
				f.write_str("ROLLBACK TO SAVEPOINT ")?;
				print_ident(f, name)
			}
		}
	}
}

impl ToPgSql for SetStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if self.is_local {
			f.write_str("SET LOCAL ")?;
		} else {
			f.write_str("SET ")?;
		}
		print_ident(f, &self.name)?;
		f.write_str(" TO ")?;
		f.write_str(&self.value)
	}
}

impl ToPgSql for ShowStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("SHOW ")?;
		if self.name.eq_ignore_ascii_case("ALL") {
			f.write_str("ALL")
		} else {
			print_ident(f, &self.name)
		}
	}
}

impl ToPgSql for ResetStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("RESET ")?;
		if self.name.eq_ignore_ascii_case("ALL") {
			f.write_str("ALL")
		} else {
			print_ident(f, &self.name)
		}
	}
}

impl ToPgSql for ExplainStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("EXPLAIN")?;
		if !self.options.is_empty() {
			f.write_str(" (")?;
			for (i, opt) in self.options.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				f.write_str(&opt.name)?;
				if let Some(arg) = &opt.arg {
					f.write_str(" ")?;
					print_string_literal(f, arg)?;
				}
			}
			f.write_str(")")?;
		}
		f.write_str(" ")?;
		self.statement.to_pgsql(f)
	}
}

impl ToPgSql for IndexElem {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.expr.to_pgsql(f)?;
		if let Some(opclass) = &self.opclass {
			f.write_str(" ")?;
			opclass.to_pgsql(f)?;
		}
		if let Some(dir) = self.direction {
			match dir {
				OrderDirection::Asc => f.write_str(" ASC")?,
				OrderDirection::Desc => f.write_str(" DESC")?,
			}
		}
		if let Some(nulls) = self.nulls {
			match nulls {
				NullsOrder::First => f.write_str(" NULLS FIRST")?,
				NullsOrder::Last => f.write_str(" NULLS LAST")?,
			}
		}
		Ok(())
	}
}

impl ToPgSql for CreateIndexStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE ")?;
		if self.unique {
			f.write_str("UNIQUE ")?;
		}
		f.write_str("INDEX ")?;
		if self.concurrently {
			f.write_str("CONCURRENTLY ")?;
		}
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		if let Some(ref name) = self.name {
			print_ident(f, name)?;
			f.write_str(" ")?;
		}
		f.write_str("ON ")?;
		self.table.to_pgsql(f)?;
		if let Some(ref method) = self.method {
			f.write_str(" USING ")?;
			print_ident(f, method)?;
		}
		f.write_str(" (")?;
		for (i, elem) in self.columns.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			elem.to_pgsql(f)?;
		}
		f.write_str(")")?;
		print_reloptions(f, &self.options)?;
		if let Some(ref pred) = self.predicate {
			f.write_str(" WHERE ")?;
			pred.to_pgsql(f)?;
		}
		Ok(())
	}
}

/// Print `WITH (name [= value], ...)` for the storage parameters `options`, nothing for none.
fn print_reloptions(f: &mut fmt::Formatter<'_>, options: &[RelOption]) -> fmt::Result {
	if options.is_empty() {
		return Ok(());
	}
	f.write_str(" WITH (")?;
	for (i, option) in options.iter().enumerate() {
		if i > 0 {
			f.write_str(", ")?;
		}
		print_ident(f, &option.name)?;
		if let Some(value) = &option.value {
			f.write_str(" = ")?;
			value.to_pgsql(f)?;
		}
	}
	f.write_str(")")
}

/// Print `WITH DATA` or `WITH NO DATA` as written, nothing when neither was.
fn print_with_data(f: &mut fmt::Formatter<'_>, with_data: Option<bool>) -> fmt::Result {
	match with_data {
		Some(true) => f.write_str(" WITH DATA"),
		Some(false) => f.write_str(" WITH NO DATA"),
		None => Ok(()),
	}
}

impl ToPgSql for RefreshMaterializedViewStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("REFRESH MATERIALIZED VIEW ")?;
		if self.concurrently {
			f.write_str("CONCURRENTLY ")?;
		}
		self.name.to_pgsql(f)?;
		print_with_data(f, self.with_data)
	}
}

impl ToPgSql for CreateViewStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(materialized) = &self.materialized {
			f.write_str("CREATE MATERIALIZED VIEW ")?;
			if materialized.if_not_exists {
				f.write_str("IF NOT EXISTS ")?;
			}
			self.name.to_pgsql(f)?;
			if !self.columns.is_empty() {
				f.write_str(" (")?;
				for (i, col) in self.columns.iter().enumerate() {
					if i > 0 {
						f.write_str(", ")?;
					}
					print_ident(f, col)?;
				}
				f.write_str(")")?;
			}
			if let Some(method) = &materialized.access_method {
				f.write_str(" USING ")?;
				print_ident(f, method)?;
			}
			print_reloptions(f, &materialized.options)?;
			if let Some(tablespace) = &materialized.tablespace {
				f.write_str(" TABLESPACE ")?;
				print_ident(f, tablespace)?;
			}
			f.write_str(" AS ")?;
			self.query.to_pgsql(f)?;
			return print_with_data(f, materialized.with_data);
		}
		f.write_str("CREATE ")?;
		if self.or_replace {
			f.write_str("OR REPLACE ")?;
		}
		if self.temporary {
			f.write_str("TEMPORARY ")?;
		}
		if self.recursive {
			f.write_str("RECURSIVE ")?;
		}
		f.write_str("VIEW ")?;
		self.name.to_pgsql(f)?;
		if !self.columns.is_empty() {
			f.write_str(" (")?;
			for (i, col) in self.columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		f.write_str(" AS ")?;
		self.query.to_pgsql(f)
	}
}

impl ToPgSql for CreateSchemaStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE SCHEMA ")?;
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		print_ident(f, &self.name)
	}
}

impl ToPgSql for CreateDatabaseStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE DATABASE ")?;
		print_ident(f, &self.name)?;
		for (i, option) in self.options.iter().enumerate() {
			f.write_str(if i == 0 {
				" WITH "
			} else {
				" "
			})?;
			f.write_str(&option.name.to_uppercase())?;
			f.write_str(" ")?;
			match &option.value {
				Some(value) => print_string_literal(f, value)?,
				None => f.write_str("DEFAULT")?,
			}
		}
		Ok(())
	}
}

impl ToPgSql for DropDatabaseStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DROP DATABASE ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		print_ident(f, &self.name)?;
		if self.force {
			f.write_str(" WITH (FORCE)")?;
		}
		Ok(())
	}
}

impl ToPgSql for CreateTypeStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE TYPE ")?;
		self.name.to_pgsql(f)?;
		f.write_str(" AS ENUM (")?;
		for (i, label) in self.labels.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			print_string_literal(f, label)?;
		}
		f.write_str(")")
	}
}

impl ToPgSql for AlterTypeStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER TYPE ")?;
		self.name.to_pgsql(f)?;
		match &self.action {
			AlterTypeAction::AddValue {
				if_not_exists,
				value,
				placement,
			} => {
				f.write_str(" ADD VALUE ")?;
				if *if_not_exists {
					f.write_str("IF NOT EXISTS ")?;
				}
				print_string_literal(f, value)?;
				match placement {
					Some(EnumValuePlacement::Before(anchor)) => {
						f.write_str(" BEFORE ")?;
						print_string_literal(f, anchor)?;
					}
					Some(EnumValuePlacement::After(anchor)) => {
						f.write_str(" AFTER ")?;
						print_string_literal(f, anchor)?;
					}
					None => {}
				}
				Ok(())
			}
			AlterTypeAction::RenameValue {
				from,
				to,
			} => {
				f.write_str(" RENAME VALUE ")?;
				print_string_literal(f, from)?;
				f.write_str(" TO ")?;
				print_string_literal(f, to)
			}
			AlterTypeAction::RenameTo {
				new_name,
			} => {
				f.write_str(" RENAME TO ")?;
				print_ident(f, new_name)
			}
		}
	}
}

impl ToPgSql for crate::ast::stmt::AlterIndexStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER INDEX ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		f.write_str(" RENAME TO ")?;
		print_ident(f, &self.new_name)
	}
}

impl ToPgSql for CreateExtensionStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE EXTENSION ")?;
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		print_ident(f, &self.name)?;
		if let Some(schema) = &self.schema {
			f.write_str(" SCHEMA ")?;
			print_ident(f, schema)?;
		}
		if let Some(version) = &self.version {
			f.write_str(" VERSION ")?;
			print_string_literal(f, version)?;
		}
		if self.cascade {
			f.write_str(" CASCADE")?;
		}
		Ok(())
	}
}

impl ToPgSql for AlterTableAction {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::AddColumn {
				if_not_exists,
				column,
			} => {
				f.write_str("ADD COLUMN ")?;
				if *if_not_exists {
					f.write_str("IF NOT EXISTS ")?;
				}
				column.to_pgsql(f)
			}
			Self::DropColumn {
				if_exists,
				name,
				cascade,
			} => {
				f.write_str("DROP COLUMN ")?;
				if *if_exists {
					f.write_str("IF EXISTS ")?;
				}
				print_ident(f, name)?;
				if *cascade {
					f.write_str(" CASCADE")?;
				}
				Ok(())
			}
			Self::AlterColumnType {
				name,
				data_type,
				collation,
				using,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, name)?;
				f.write_str(" TYPE ")?;
				data_type.to_pgsql(f)?;
				if let Some(coll) = collation {
					f.write_str(" COLLATE ")?;
					coll.to_pgsql(f)?;
				}
				if let Some(expr) = using {
					f.write_str(" USING ")?;
					expr.to_pgsql(f)?;
				}
				Ok(())
			}
			Self::SetDefault {
				column,
				default,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				f.write_str(" SET DEFAULT ")?;
				default.to_pgsql(f)
			}
			Self::DropDefault {
				column,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				f.write_str(" DROP DEFAULT")
			}
			Self::SetNotNull {
				column,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				f.write_str(" SET NOT NULL")
			}
			Self::DropNotNull {
				column,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				f.write_str(" DROP NOT NULL")
			}
			Self::AddGeneratedIdentity {
				column,
				generation,
				options,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				match generation {
					IdentityGeneration::Always => {
						f.write_str(" ADD GENERATED ALWAYS AS IDENTITY")?
					}
					IdentityGeneration::ByDefault => {
						f.write_str(" ADD GENERATED BY DEFAULT AS IDENTITY")?
					}
				}
				print_identity_options(f, options)?;
				Ok(())
			}
			Self::SetGeneratedIdentity {
				column,
				generation,
				options,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				if let Some(generation) = generation {
					match generation {
						IdentityGeneration::Always => f.write_str(" SET GENERATED ALWAYS")?,
						IdentityGeneration::ByDefault => {
							f.write_str(" SET GENERATED BY DEFAULT")?
						}
					}
				}
				print_alter_identity_options(f, options)?;
				Ok(())
			}
			Self::DropIdentity {
				column,
				if_exists,
			} => {
				f.write_str("ALTER COLUMN ")?;
				print_ident(f, column)?;
				f.write_str(" DROP IDENTITY")?;
				if *if_exists {
					f.write_str(" IF EXISTS")?;
				}
				Ok(())
			}
			Self::AddConstraint(tc) => {
				f.write_str("ADD ")?;
				tc.to_pgsql(f)
			}
			Self::DropConstraint {
				if_exists,
				name,
				cascade,
			} => {
				f.write_str("DROP CONSTRAINT ")?;
				if *if_exists {
					f.write_str("IF EXISTS ")?;
				}
				print_ident(f, name)?;
				if *cascade {
					f.write_str(" CASCADE")?;
				}
				Ok(())
			}
			Self::RenameColumn {
				old_name,
				new_name,
			} => {
				f.write_str("RENAME COLUMN ")?;
				print_ident(f, old_name)?;
				f.write_str(" TO ")?;
				print_ident(f, new_name)
			}
			Self::RenameConstraint {
				old_name,
				new_name,
			} => {
				f.write_str("RENAME CONSTRAINT ")?;
				print_ident(f, old_name)?;
				f.write_str(" TO ")?;
				print_ident(f, new_name)
			}
			Self::RenameTable {
				new_name,
			} => {
				f.write_str("RENAME TO ")?;
				print_ident(f, new_name)
			}
			Self::EnableRowLevelSecurity => f.write_str("ENABLE ROW LEVEL SECURITY"),
			Self::DisableRowLevelSecurity => f.write_str("DISABLE ROW LEVEL SECURITY"),
			Self::ForceRowLevelSecurity => f.write_str("FORCE ROW LEVEL SECURITY"),
			Self::NoForceRowLevelSecurity => f.write_str("NO FORCE ROW LEVEL SECURITY"),
			Self::Unsupported {
				feature,
			} => f.write_str(feature),
		}
	}
}

impl ToPgSql for AlterTableStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER TABLE ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		f.write_str(" ")?;
		for (i, action) in self.actions.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			action.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for PrepareStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("PREPARE ")?;
		print_ident(f, &self.name)?;
		if !self.param_types.is_empty() {
			f.write_str(" (")?;
			for (i, t) in self.param_types.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				t.to_pgsql(f)?;
			}
			f.write_str(")")?;
		}
		f.write_str(" AS ")?;
		self.statement.to_pgsql(f)
	}
}

impl ToPgSql for ExecuteStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("EXECUTE ")?;
		print_ident(f, &self.name)?;
		if !self.params.is_empty() {
			f.write_str(" (")?;
			for (i, p) in self.params.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				p.to_pgsql(f)?;
			}
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for DeallocateStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DEALLOCATE ")?;
		if let Some(ref name) = self.name {
			print_ident(f, name)
		} else {
			f.write_str("ALL")
		}
	}
}

impl ToPgSql for DiscardStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self.target {
			DiscardTarget::All => f.write_str("DISCARD ALL"),
			DiscardTarget::Plans => f.write_str("DISCARD PLANS"),
			DiscardTarget::Sequences => f.write_str("DISCARD SEQUENCES"),
			DiscardTarget::Temp => f.write_str("DISCARD TEMP"),
		}
	}
}

impl ToPgSql for Statement {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Select(s) => s.to_pgsql(f),
			Self::Insert(s) => s.to_pgsql(f),
			Self::Update(s) => s.to_pgsql(f),
			Self::Delete(s) => s.to_pgsql(f),
			Self::Truncate(s) => s.to_pgsql(f),
			Self::CreateTable(s) => s.to_pgsql(f),
			Self::CreateTableAs(s) => s.to_pgsql(f),
			Self::CreateIndex(s) => s.to_pgsql(f),
			Self::CreateView(s) => s.to_pgsql(f),
			Self::RefreshMaterializedView(s) => s.to_pgsql(f),
			Self::AlterTable(s) => s.to_pgsql(f),
			Self::CreateSchema(s) => s.to_pgsql(f),
			Self::CreateDatabase(s) => s.to_pgsql(f),
			Self::DropDatabase(s) => s.to_pgsql(f),
			Self::CreateType(s) => s.to_pgsql(f),
			Self::AlterType(s) => s.to_pgsql(f),
			Self::CreateDomain(s) => s.to_pgsql(f),
			Self::CreateSequence(s) => s.to_pgsql(f),
			Self::AlterSequence(s) => s.to_pgsql(f),
			Self::AlterDomain(s) => s.to_pgsql(f),
			Self::CreateCompositeType(s) => s.to_pgsql(f),
			Self::CreateExtension(s) => s.to_pgsql(f),
			Self::Drop(s) => s.to_pgsql(f),
			Self::CommentOn(s) => s.to_pgsql(f),
			Self::Transaction(tx) => tx.to_pgsql(f),
			Self::Set(s) => s.to_pgsql(f),
			Self::Show(s) => s.to_pgsql(f),
			Self::Reset(s) => s.to_pgsql(f),
			Self::Discard(s) => s.to_pgsql(f),
			Self::Explain(s) => s.to_pgsql(f),
			Self::Prepare(s) => s.to_pgsql(f),
			Self::Execute(s) => s.to_pgsql(f),
			Self::Deallocate(s) => s.to_pgsql(f),
			Self::CreatePropertyGraph(s) => s.to_pgsql(f),
			Self::DropPropertyGraph(s) => s.to_pgsql(f),
			Self::Copy(s) => s.to_pgsql(f),
			Self::Grant(s) => s.to_pgsql(f),
			Self::Revoke(s) => s.to_pgsql(f),
			Self::CreatePolicy(s) => s.to_pgsql(f),
			Self::AlterPolicy(s) => s.to_pgsql(f),
			Self::DropPolicy(s) => s.to_pgsql(f),
			Self::CreateRole(s) => s.to_pgsql(f),
			Self::AlterRole(s) => s.to_pgsql(f),
			Self::DropRole(s) => s.to_pgsql(f),
			Self::Do(s) => s.to_pgsql(f),
			Self::AlterIndex(s) => s.to_pgsql(f),
			// The text of an unsupported statement is not kept, so only its name is printed.
			Self::Unsupported(s) => f.write_str(s.feature),
			Self::Empty => Ok(()),
		}
	}
}

fn print_table_privileges(privs: &[TablePrivilege], f: &mut fmt::Formatter<'_>) -> fmt::Result {
	for (i, p) in privs.iter().enumerate() {
		if i > 0 {
			f.write_str(", ")?;
		}
		f.write_str(p.kind.as_str())?;
		if !p.columns.is_empty() {
			f.write_str(" (")?;
			for (j, col) in p.columns.iter().enumerate() {
				if j > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
	}
	Ok(())
}

fn print_role_list(roles: &[String], f: &mut fmt::Formatter<'_>) -> fmt::Result {
	for (i, role) in roles.iter().enumerate() {
		if i > 0 {
			f.write_str(", ")?;
		}
		if role.eq_ignore_ascii_case("PUBLIC")
			|| role.eq_ignore_ascii_case("CURRENT_USER")
			|| role.eq_ignore_ascii_case("SESSION_USER")
		{
			f.write_str(&role.to_ascii_uppercase())?;
		} else {
			print_ident(f, role)?;
		}
	}
	Ok(())
}

impl ToPgSql for GrantStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("GRANT ")?;
		print_table_privileges(&self.privileges, f)?;
		f.write_str(" ON TABLE ")?;
		for (i, tbl) in self.tables.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			tbl.to_pgsql(f)?;
		}
		f.write_str(" TO ")?;
		print_role_list(&self.grantees, f)?;
		if self.with_grant_option {
			f.write_str(" WITH GRANT OPTION")?;
		}
		Ok(())
	}
}

impl ToPgSql for RevokeStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("REVOKE ")?;
		if self.grant_option_for {
			f.write_str("GRANT OPTION FOR ")?;
		}
		print_table_privileges(&self.privileges, f)?;
		f.write_str(" ON TABLE ")?;
		for (i, tbl) in self.tables.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			tbl.to_pgsql(f)?;
		}
		f.write_str(" FROM ")?;
		print_role_list(&self.grantees, f)?;
		if self.cascade {
			f.write_str(" CASCADE")?;
		}
		Ok(())
	}
}

impl ToPgSql for CreatePolicyStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE POLICY ")?;
		print_ident(f, &self.name)?;
		f.write_str(" ON ")?;
		self.table.to_pgsql(f)?;
		if !self.permissive {
			f.write_str(" AS RESTRICTIVE")?;
		}
		if self.command != PolicyCommand::All {
			f.write_str(" FOR ")?;
			f.write_str(self.command.as_str())?;
		}
		if !self.roles.is_empty() {
			f.write_str(" TO ")?;
			print_role_list(&self.roles, f)?;
		}
		if let Some(using) = &self.using {
			f.write_str(" USING (")?;
			using.to_pgsql(f)?;
			f.write_str(")")?;
		}
		if let Some(check) = &self.with_check {
			f.write_str(" WITH CHECK (")?;
			check.to_pgsql(f)?;
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for DropPolicyStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DROP POLICY ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		print_ident(f, &self.name)?;
		f.write_str(" ON ")?;
		self.table.to_pgsql(f)?;
		if self.cascade {
			f.write_str(" CASCADE")?;
		}
		Ok(())
	}
}

impl ToPgSql for AlterPolicyStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER POLICY ")?;
		print_ident(f, &self.name)?;
		f.write_str(" ON ")?;
		self.table.to_pgsql(f)?;
		if let Some(new_name) = &self.rename_to {
			f.write_str(" RENAME TO ")?;
			print_ident(f, new_name)?;
			return Ok(());
		}
		if let Some(roles) = &self.roles {
			f.write_str(" TO ")?;
			print_role_list(roles, f)?;
		}
		if let Some(using) = &self.using {
			f.write_str(" USING (")?;
			using.to_pgsql(f)?;
			f.write_str(")")?;
		}
		if let Some(check) = &self.with_check {
			f.write_str(" WITH CHECK (")?;
			check.to_pgsql(f)?;
			f.write_str(")")?;
		}
		Ok(())
	}
}

fn print_role_options(opts: &RoleOptions, f: &mut fmt::Formatter<'_>) -> fmt::Result {
	let mut items: Vec<String> = Vec::new();
	if let Some(v) = opts.superuser {
		items.push(
			if v {
				"SUPERUSER"
			} else {
				"NOSUPERUSER"
			}
			.to_owned(),
		);
	}
	if let Some(v) = opts.create_db {
		items.push(
			if v {
				"CREATEDB"
			} else {
				"NOCREATEDB"
			}
			.to_owned(),
		);
	}
	if let Some(v) = opts.create_role {
		items.push(
			if v {
				"CREATEROLE"
			} else {
				"NOCREATEROLE"
			}
			.to_owned(),
		);
	}
	if let Some(v) = opts.inherit {
		items.push(
			if v {
				"INHERIT"
			} else {
				"NOINHERIT"
			}
			.to_owned(),
		);
	}
	if let Some(v) = opts.login {
		items.push(
			if v {
				"LOGIN"
			} else {
				"NOLOGIN"
			}
			.to_owned(),
		);
	}
	if let Some(v) = opts.replication {
		items.push(
			if v {
				"REPLICATION"
			} else {
				"NOREPLICATION"
			}
			.to_owned(),
		);
	}
	if let Some(v) = opts.bypass_rls {
		items.push(
			if v {
				"BYPASSRLS"
			} else {
				"NOBYPASSRLS"
			}
			.to_owned(),
		);
	}
	if let Some(n) = opts.connection_limit {
		items.push(format!("CONNECTION LIMIT {n}"));
	}
	if !items.is_empty() {
		f.write_str(" WITH ")?;
		f.write_str(&items.join(" "))?;
	}
	Ok(())
}

impl ToPgSql for CreateRoleStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE ROLE ")?;
		print_ident(f, &self.name)?;
		print_role_options(&self.options, f)
	}
}

impl ToPgSql for AlterRoleStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("ALTER ROLE ")?;
		print_ident(f, &self.name)?;
		match &self.action {
			AlterRoleAction::RenameTo(new_name) => {
				f.write_str(" RENAME TO ")?;
				print_ident(f, new_name)
			}
			AlterRoleAction::SetOptions(opts) => print_role_options(opts, f),
		}
	}
}

impl ToPgSql for DropRoleStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DROP ROLE ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		for (i, name) in self.names.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			print_ident(f, name)?;
		}
		Ok(())
	}
}

impl ToPgSql for DoStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DO ")?;
		if let Some(lang) = &self.language {
			f.write_str("LANGUAGE ")?;
			print_ident(f, lang)?;
			f.write_str(" ")?;
		}
		write!(f, "$${}$$", self.body)
	}
}

impl ToPgSql for CopyStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("COPY ")?;
		match &self.target {
			CopyTarget::Table {
				table,
				columns,
			} => {
				table.to_pgsql(f)?;
				if !columns.is_empty() {
					f.write_str(" (")?;
					for (i, col) in columns.iter().enumerate() {
						if i > 0 {
							f.write_str(", ")?;
						}
						print_ident(f, col)?;
					}
					f.write_str(")")?;
				}
			}
			CopyTarget::Query(q) => {
				f.write_str("(")?;
				q.to_pgsql(f)?;
				f.write_str(")")?;
			}
		}
		match self.direction {
			CopyDirection::FromStdin => f.write_str(" FROM STDIN")?,
			CopyDirection::ToStdout => f.write_str(" TO STDOUT")?,
		}
		let mut opts = Vec::new();
		match self.options.format {
			CopyFormat::Text => {}
			CopyFormat::Csv => opts.push("FORMAT CSV".to_string()),
			CopyFormat::Binary => opts.push("FORMAT BINARY".to_string()),
		}
		if let Some(h) = self.options.header {
			opts.push(format!("HEADER {h}"));
		}
		if let Some(d) = self.options.delimiter {
			opts.push(format!("DELIMITER '{}'", d as char));
		}
		if let Some(ref n) = self.options.null {
			opts.push(format!("NULL '{n}'"));
		}
		if !opts.is_empty() {
			f.write_str(" WITH (")?;
			for (i, opt) in opts.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				f.write_str(opt)?;
			}
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for CreatePropertyGraphStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("CREATE PROPERTY GRAPH ")?;
		if self.if_not_exists {
			f.write_str("IF NOT EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		f.write_str(" VERTEX TABLES (")?;
		for (i, vt) in self.vertex_tables.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			vt.to_pgsql(f)?;
		}
		f.write_str(")")?;
		if !self.edge_tables.is_empty() {
			f.write_str(" EDGE TABLES (")?;
			for (i, et) in self.edge_tables.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				et.to_pgsql(f)?;
			}
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for VertexTableDef {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.table_name.to_pgsql(f)?;
		if !self.key_columns.is_empty() {
			f.write_str(" KEY (")?;
			for (i, col) in self.key_columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		if let Some(ref l) = self.label {
			f.write_str(" LABEL ")?;
			print_ident(f, l)?;
		}
		if !self.properties.is_empty() {
			f.write_str(" PROPERTIES (")?;
			for (i, prop) in self.properties.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, prop)?;
			}
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for EdgeTableDef {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.table_name.to_pgsql(f)?;
		if !self.key_columns.is_empty() {
			f.write_str(" KEY (")?;
			for (i, col) in self.key_columns.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}
		f.write_str(" SOURCE KEY (")?;
		for (i, col) in self.source_key.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			print_ident(f, col)?;
		}
		f.write_str(") REFERENCES ")?;
		self.source_table.to_pgsql(f)?;
		if !self.source_references.is_empty() {
			f.write_str(" (")?;
			for (i, col) in self.source_references.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}

		f.write_str(" TARGET KEY (")?;
		for (i, col) in self.target_key.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			print_ident(f, col)?;
		}
		f.write_str(") REFERENCES ")?;
		self.target_table.to_pgsql(f)?;
		if !self.target_references.is_empty() {
			f.write_str(" (")?;
			for (i, col) in self.target_references.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, col)?;
			}
			f.write_str(")")?;
		}

		if let Some(ref l) = self.label {
			f.write_str(" LABEL ")?;
			print_ident(f, l)?;
		}
		if !self.properties.is_empty() {
			f.write_str(" PROPERTIES (")?;
			for (i, prop) in self.properties.iter().enumerate() {
				if i > 0 {
					f.write_str(", ")?;
				}
				print_ident(f, prop)?;
			}
			f.write_str(")")?;
		}
		Ok(())
	}
}

impl ToPgSql for DropPropertyGraphStmt {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("DROP PROPERTY GRAPH ")?;
		if self.if_exists {
			f.write_str("IF EXISTS ")?;
		}
		self.name.to_pgsql(f)?;
		if self.cascade {
			f.write_str(" CASCADE")
		} else {
			f.write_str(" RESTRICT")
		}
	}
}

impl ToPgSql for GraphPattern {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		for (i, path) in self.paths.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			path.to_pgsql(f)?;
		}
		if let Some(ref w) = self.where_clause {
			f.write_str(" WHERE ")?;
			w.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for GraphPathPattern {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		if let Some(ref var) = self.path_variable {
			print_ident(f, var)?;
			f.write_str(" = ")?;
		}
		for elem in &self.elements {
			elem.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for GraphElementPattern {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Vertex(v) => v.to_pgsql(f),
			Self::Edge(e) => e.to_pgsql(f),
		}
	}
}

impl ToPgSql for GraphVertexPattern {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("(")?;
		if let Some(ref var) = self.variable {
			print_ident(f, var)?;
		}
		for l in &self.labels {
			f.write_str(":")?;
			print_ident(f, l)?;
		}
		if let Some(ref w) = self.where_clause {
			f.write_str(" WHERE ")?;
			w.to_pgsql(f)?;
		}
		f.write_str(")")
	}
}

impl ToPgSql for GraphEdgePattern {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self.direction {
			GraphEdgeDirection::Right => f.write_str("-[")?,
			GraphEdgeDirection::Left => f.write_str("<-[")?,
			GraphEdgeDirection::Any => f.write_str("-[")?,
			GraphEdgeDirection::Bidirectional => f.write_str("<-[")?,
		}
		if let Some(ref var) = self.variable {
			print_ident(f, var)?;
		}
		for l in &self.labels {
			f.write_str(":")?;
			print_ident(f, l)?;
		}
		if let Some(q) = self.quantifier {
			match q {
				GraphQuantifier::ZeroOrMore => f.write_str("*")?,
				GraphQuantifier::OneOrMore => f.write_str("+")?,
				GraphQuantifier::ZeroOrOne => f.write_str("?")?,
				GraphQuantifier::Exact(n) => write!(f, "{{{n}}}")?,
				GraphQuantifier::Range(min, Some(max)) => write!(f, "{{{min}, {max}}}")?,
				GraphQuantifier::Range(min, None) => write!(f, "{{{min},}}")?,
			}
		}
		if let Some(ref w) = self.where_clause {
			f.write_str(" WHERE ")?;
			w.to_pgsql(f)?;
		}
		match self.direction {
			GraphEdgeDirection::Right => f.write_str("]->"),
			GraphEdgeDirection::Left => f.write_str("]-"),
			GraphEdgeDirection::Any => f.write_str("]-"),
			GraphEdgeDirection::Bidirectional => f.write_str("]->"),
		}
	}
}

impl ToPgSql for GraphColumnDef {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.expr.to_pgsql(f)?;
		if let Some(ref a) = self.alias {
			f.write_str(" AS ")?;
			print_ident(f, a)?;
		}
		Ok(())
	}
}

impl ToPgSql for JsonTable {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("JSON_TABLE(")?;
		self.context_item.to_pgsql(f)?;
		f.write_str(", '")?;
		f.write_str(&self.path)?;
		f.write_str("' COLUMNS (")?;
		for (i, col) in self.columns.iter().enumerate() {
			if i > 0 {
				f.write_str(", ")?;
			}
			col.to_pgsql(f)?;
		}
		f.write_str("))")?;
		if let Some(ref a) = self.alias {
			a.to_pgsql(f)?;
		}
		Ok(())
	}
}

impl ToPgSql for JsonTableColumn {
	fn to_pgsql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		print_ident(f, &self.name)?;
		f.write_str(" ")?;
		self.data_type.to_pgsql(f)?;
		if let Some(ref p) = self.path {
			f.write_str(" PATH '")?;
			f.write_str(p)?;
			f.write_str("'")?;
		}
		Ok(())
	}
}
