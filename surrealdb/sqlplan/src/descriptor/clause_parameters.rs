//! Where the parameters of a select are: the clauses of the select, and the selects it holds.
//!
//! [`BoundSelect::for_each_clause_expr`] and [`BoundSelect::for_each_nested_select`] are the one
//! account of it. The enum pass reads whatever they give, and the type pass reads from the first
//! the clauses `describe_parameters` does not read itself (HAVING, ORDER BY, GROUP BY and
//! DISTINCT ON), so that a clause one of them reads is a clause the other has to account for as
//! well. The enum pass reads a common table expression where a query refers to it, as the derived
//! table it is bound to there, and where it is defined when nothing refers to it; the type pass
//! reads each where it is defined, before the select that defines it, and skips the derived
//! tables bound from it.

use std::collections::HashMap;

use super::SqlType;
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::ir::{
	BoundDistinct, BoundExpr, BoundJoinCondition, BoundSelect, BoundTableSource, BoundWindowFrame,
	BoundWindowFrameBound, BoundWindowSpec,
};

/// A clause of a select that holds expressions a parameter can appear in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Clause {
	SelectList,
	Where,
	Having,
	GroupBy,
	OrderBy,
	DistinctOn,
	Window,
	Limit,
	Offset,
	JoinOn,
	Lateral,
}

impl BoundSelect {
	/// Calls `visit` with each expression of the clauses of this select, and the clause that holds
	/// it. The selects this one holds are those of [`Self::for_each_nested_select`], and the
	/// subqueries inside an expression are found in the expression.
	///
	/// Every field of the select is named, so that a field added to it has to be accounted for
	/// here.
	pub(super) fn for_each_clause_expr(&self, visit: &mut dyn FnMut(Clause, &BoundExpr)) {
		let BoundSelect {
			with: _,
			from,
			where_clause,
			targets,
			group_by,
			having,
			windows,
			order_by,
			// The sort keys of the aggregates are read by `collect_aggregate_order_parameters`
			// and `collect_aggregate_order_enum_params`.
			aggregate_order: _,
			limit,
			offset,
			distinct,
			set_op: _,
			// The parenthesised query a select stands for is one of the selects it holds.
			group: _,
			for_update: _,
			user_tables: _,
			user_types: _,
			user_schemas: _,
			user_roles: _,
			user_sequences: _,
			other_databases: _,
			database: _,
			hnsw_indexes: _,
			// The columns a select carries are references to columns of the query above; they hold
			// no parameter.
			carried: _,
		} = self;
		for target in targets {
			visit(Clause::SelectList, &target.expr);
		}
		if let Some(expr) = where_clause {
			visit(Clause::Where, expr);
		}
		for order in order_by {
			visit(Clause::OrderBy, &order.expr);
		}
		for window in windows {
			visit_window_spec(&window.spec, visit);
		}
		if let Some(expr) = limit {
			visit(Clause::Limit, expr);
		}
		if let Some(expr) = offset {
			visit(Clause::Offset, expr);
		}
		for expr in group_by {
			visit(Clause::GroupBy, expr);
		}
		if let Some(expr) = having {
			visit(Clause::Having, expr);
		}
		if let Some(BoundDistinct::On(keys)) = distinct {
			for key in keys {
				visit(Clause::DistinctOn, key);
			}
		}
		if let Some(source) = from {
			visit_source_exprs(source, visit);
		}
	}

	/// Calls `visit` with each select this one holds beside its expressions: the derived tables of
	/// its FROM clause, the operand of its set operation, and the common table expressions it
	/// defines that nothing refers to. A common table expression that is referred to is not one,
	/// since the select that refers to it holds its body as a derived table.
	///
	/// Every field of the select is named, so that a field added to it has to be accounted for
	/// here.
	pub(super) fn for_each_nested_select(&self, visit: &mut dyn FnMut(&BoundSelect)) {
		let BoundSelect {
			with: _,
			from: _,
			where_clause: _,
			targets: _,
			group_by: _,
			having: _,
			windows: _,
			order_by: _,
			aggregate_order: _,
			limit: _,
			offset: _,
			distinct: _,
			set_op: _,
			group: _,
			for_update: _,
			user_tables: _,
			user_types: _,
			user_schemas: _,
			user_roles: _,
			user_sequences: _,
			other_databases: _,
			database: _,
			hnsw_indexes: _,
			// The columns a select carries are references to columns of the query above; they hold
			// no parameter.
			carried: _,
		} = self;
		self.for_each_derived_select(visit);
		for definition in self.unreferenced_ctes() {
			visit(definition);
		}
	}

	/// Calls `visit` with the derived tables of the FROM clause of this select, the parenthesised
	/// query it stands for, and the operand of its set operation.
	fn for_each_derived_select(&self, visit: &mut dyn FnMut(&BoundSelect)) {
		if let Some(source) = &self.from {
			visit_source_selects(source, visit);
		}
		if let Some(group) = &self.group {
			visit(group);
		}
		if let Some(operation) = &self.set_op {
			visit(&operation.right);
		}
	}

	/// The queries of the common table expressions this select defines that no select under it
	/// refers to: a reference is bound as a copy of the query, so the body of a derived table of
	/// this select, or of a common table expression it defines, that is the query of one is the
	/// reference to it. A common table expression that is referred to only inside the subquery of
	/// an expression is among them, and is read where it is defined as well.
	pub(super) fn unreferenced_ctes(&self) -> Vec<&BoundSelect> {
		let Some(with) = &self.with else {
			return Vec::new();
		};
		with.ctes
			.iter()
			.map(|cte| &*cte.query)
			.filter(|definition| {
				!self.holds_copy_of(definition)
					&& !with.ctes.iter().any(|other| other.query.holds_copy_of(definition))
			})
			.collect()
	}

	/// Whether a derived table under this select, at any depth, is a copy of `definition`.
	fn holds_copy_of(&self, definition: &BoundSelect) -> bool {
		let mut found = false;
		self.for_each_derived_select(&mut |select| {
			found = found || select.is_copy_of(definition) || select.holds_copy_of(definition);
		});
		found
	}

	/// Whether this select is the query of a common table expression, `definition`, as a
	/// reference to it binds it: the same query, with the names of its columns given by the
	/// reference.
	pub(super) fn is_copy_of(&self, definition: &BoundSelect) -> bool {
		if self.targets.len() != definition.targets.len() {
			return false;
		}
		let (mut copy, mut original) = (self.clone(), definition.clone());
		for target in copy.targets.iter_mut().chain(original.targets.iter_mut()) {
			target.alias = None;
		}
		copy == original
	}

	/// Takes the parameter types that the HAVING condition, the ORDER BY keys, the GROUP BY keys
	/// and the DISTINCT ON keys of this select give, in that order, for the parameters nothing
	/// else has typed yet. `describe_parameters` reads them after the select list and the WHERE
	/// clause and before OFFSET and LIMIT, as PostgreSQL analyses them; it reads the `WITH`
	/// clause, the FROM clause (join conditions among it), the select list, WHERE, OFFSET, LIMIT,
	/// the windows and the set operation itself. The constants a parameter is compared with are
	/// typed as `policy`'s dialect does.
	pub(super) fn collect_clause_parameters(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
	) {
		#[cfg(test)]
		tests::COLLECTIONS.with(|count| count.set(count.get() + 1));
		for wanted in [Clause::Having, Clause::OrderBy, Clause::GroupBy, Clause::DistinctOn] {
			self.for_each_clause_expr(&mut |clause, expr| {
				if clause == wanted {
					self.collect_param_types(expr, catalog, policy, params);
				}
			});
		}
	}

	/// The enums of the parameters that every clause of this select, and every select it holds,
	/// compares with a column of an enum, by parameter number.
	pub(super) fn clause_enum_slots(&self, catalog: &dyn BinderCatalog) -> HashMap<usize, u32> {
		let mut out = HashMap::new();
		self.collect_enum_slots(catalog, &mut out);
		out
	}

	/// The enum parameters of `found` and of `clause_enums` as one slot for each of the `count`
	/// parameters, the enum of `found` standing where both have one.
	pub(super) fn enum_slots_of(
		found: &HashMap<usize, u32>,
		clause_enums: &HashMap<usize, u32>,
		count: usize,
	) -> Vec<Option<u32>> {
		let mut all = found.clone();
		for (index, id) in clause_enums {
			all.entry(*index).or_insert(*id);
		}
		Self::enum_param_slots(&all, count)
	}

	/// Notes the parameters that this select, and the selects it holds, compare with a column
	/// holding the labels of an enum, by the id of the enum's type. It reads the clauses and the
	/// nested selects themselves, not their descriptors, which describe the types of their
	/// parameters as well and which a select nested n deep would otherwise be asked for 2^n times.
	pub(super) fn collect_enum_slots(
		&self,
		catalog: &dyn BinderCatalog,
		out: &mut HashMap<usize, u32>,
	) {
		self.for_each_clause_expr(&mut |_, expr| Self::collect_enum_params(expr, catalog, out));
		self.for_each_nested_select(&mut |select| select.collect_enum_slots(catalog, out));
	}
}

/// Calls `visit` with the expressions of a window specification.
fn visit_window_spec(spec: &BoundWindowSpec, visit: &mut dyn FnMut(Clause, &BoundExpr)) {
	let BoundWindowSpec {
		window_name: _,
		partition_by,
		order_by,
		frame,
	} = spec;
	for expr in partition_by {
		visit(Clause::Window, expr);
	}
	for order in order_by {
		visit(Clause::Window, &order.expr);
	}
	if let Some(BoundWindowFrame {
		units: _,
		start,
		end,
		exclusion: _,
	}) = frame
	{
		for bound in std::iter::once(start).chain(end) {
			match bound {
				BoundWindowFrameBound::Preceding(offset)
				| BoundWindowFrameBound::Following(offset) => visit(Clause::Window, offset),
				BoundWindowFrameBound::CurrentRow
				| BoundWindowFrameBound::UnboundedPreceding
				| BoundWindowFrameBound::UnboundedFollowing => {}
			}
		}
	}
}

/// Calls `visit` with the expressions of the join conditions and lateral targets of a FROM
/// clause.
fn visit_source_exprs(source: &BoundTableSource, visit: &mut dyn FnMut(Clause, &BoundExpr)) {
	match source {
		BoundTableSource::Join {
			left,
			join_type: _,
			right,
			condition,
		} => {
			if let Some(BoundJoinCondition::On(on)) = condition {
				visit(Clause::JoinOn, on);
			}
			visit_source_exprs(left, visit);
			visit_source_exprs(right, visit);
		}
		BoundTableSource::Lateral {
			targets,
			relation_index: _,
			alias: _,
		} => {
			for target in targets {
				visit(Clause::Lateral, &target.expr);
			}
		}
		BoundTableSource::Table {
			..
		}
		| BoundTableSource::Subquery {
			..
		}
		| BoundTableSource::LateralQuery {
			..
		}
		| BoundTableSource::Values => {}
	}
}

/// Calls `visit` with the derived tables of a FROM clause.
fn visit_source_selects(source: &BoundTableSource, visit: &mut dyn FnMut(&BoundSelect)) {
	match source {
		BoundTableSource::Subquery {
			query,
			relation_index: _,
			alias: _,
			rows_from: _,
		}
		| BoundTableSource::LateralQuery {
			query,
			relation_index: _,
			alias: _,
		} => visit(query),
		BoundTableSource::Join {
			left,
			join_type: _,
			right,
			condition: _,
		} => {
			visit_source_selects(left, visit);
			visit_source_selects(right, visit);
		}
		BoundTableSource::Table {
			..
		}
		| BoundTableSource::Lateral {
			..
		}
		| BoundTableSource::Values => {}
	}
}

#[cfg(test)]
mod tests {
	use std::cell::Cell;

	use super::*;
	use crate::binder;
	use crate::catalog::{
		ColumnInfo, EnumColumn, EnumRef, EnumShape, EnumType, MemoryCatalog, TableSchema,
	};
	use crate::dialect::DialectPolicy;

	thread_local! {
		/// The clauses of selects whose parameter types were collected, which is once for each
		/// time a select is described.
		pub(super) static COLLECTIONS: Cell<usize> = const { Cell::new(0) };
	}

	/// The tables `t` and `u`, each with an integer `id` and a column `m` of the enum `mood`, whose
	/// type has the id 7.
	fn catalog() -> MemoryCatalog {
		let mood = |table: &str, catalog: MemoryCatalog| {
			catalog
				.with_column_type(table, "id", SqlType::Int4)
				.with_column_type(table, "m", SqlType::Text)
				.with_enum_column(
					table,
					"m",
					EnumColumn {
						reference: EnumRef::Named("mood".to_owned()),
						shape: EnumShape::Scalar,
					},
				)
		};
		mood(
			"u",
			mood(
				"t",
				MemoryCatalog::new().with_enums(vec![EnumType::declared(
					"mood",
					7,
					&["sad".to_owned(), "ok".to_owned()],
				)]),
			),
		)
	}

	/// The enums of the parameters of `select` by the enum pass alone, as `(parameter, enum)`: the
	/// descriptor has a slot for the parameters the type pass knows only, and the type pass does
	/// not read a parameter inside the subquery of an expression in this change.
	fn enums(select: &BoundSelect, catalog: &MemoryCatalog) -> Vec<(usize, u32)> {
		let mut out = HashMap::new();
		select.collect_enum_slots(catalog, &mut out);
		let mut enums: Vec<_> = out.into_iter().collect();
		enums.sort_unstable();
		enums
	}

	fn bind(sql: &str, catalog: &MemoryCatalog) -> BoundSelect {
		let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
		let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
			panic!("expected SELECT");
		};
		binder::pgsql::bind_select(select, catalog, &DialectPolicy::postgres(), None)
			.unwrap_or_else(|error| panic!("{sql}: {error:?}"))
	}

	#[test]
	fn a_parameter_is_described_by_the_column_it_is_compared_with_in_any_clause() {
		let mut catalog = MemoryCatalog::new();
		catalog.add_table(
			TableSchema::new(
				"users",
				vec![
					ColumnInfo::new("id", 0).with_type("int8"),
					ColumnInfo::new("name", 1).with_type("text"),
					ColumnInfo::new("age", 2).with_type("int4"),
				],
			)
			.with_schema("public"),
		);
		let policy = DialectPolicy::postgres();
		for (sql, expected_oids) in [
			("SELECT 1 FROM users a LEFT JOIN users b ON b.id = $1", vec![20]),
			("SELECT 1 FROM users a JOIN users b ON b.name = $1 WHERE a.id = $2", vec![25, 20]),
			("SELECT 1 FROM users a JOIN users b ON a.id = b.id AND b.age > $1", vec![23]),
			(
				"SELECT 1 FROM users a JOIN users b ON a.id = b.id JOIN users c ON c.name = $1",
				vec![25],
			),
			("SELECT name FROM users GROUP BY name HAVING name = $1", vec![25]),
			("SELECT age FROM users GROUP BY age HAVING age > $1", vec![23]),
			("SELECT count(*) FROM users GROUP BY age > $1", vec![23]),
			("SELECT DISTINCT ON (age > $1) name FROM users", vec![23]),
			(
				"WITH w AS (SELECT a.id FROM users a JOIN users b ON b.name = $1) SELECT id FROM w",
				vec![25],
			),
		] {
			let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			let bound = binder::pgsql::bind_select(select, &catalog, &policy, None).expect(sql);
			let described: Vec<i32> = bound
				.describe_parameters(&catalog)
				.param_types
				.iter()
				.map(|ty| ty.to_pg_oid())
				.collect();
			assert_eq!(described, expected_oids, "{sql}");
		}
	}

	/// Every place a select holds a parameter, as a statement that holds the condition `{c}`
	/// there and nowhere else, and whether this change reads the types of the parameters there:
	/// those of a subquery inside an expression are read by the change that types them.
	const PLACES: &[(&str, &str, bool)] = &[
		("select list", "SELECT {c} FROM t", true),
		("WHERE", "SELECT 1 FROM t WHERE {c}", true),
		("HAVING", "SELECT t.id FROM t GROUP BY t.id, t.m HAVING {c}", true),
		("GROUP BY", "SELECT count(*) FROM t GROUP BY {c}", true),
		("ORDER BY", "SELECT 1 FROM t ORDER BY {c}", true),
		("DISTINCT ON", "SELECT DISTINCT ON ({c}) t.id FROM t", true),
		("window PARTITION BY", "SELECT row_number() OVER (PARTITION BY {c}) FROM t", true),
		("window ORDER BY", "SELECT row_number() OVER (ORDER BY {c}) FROM t", true),
		("named window", "SELECT row_number() OVER w FROM t WINDOW w AS (PARTITION BY {c})", true),
		("LIMIT", "SELECT 1 FROM t LIMIT CASE WHEN {c} THEN 1 ELSE 2 END", true),
		("OFFSET", "SELECT 1 FROM t OFFSET CASE WHEN {c} THEN 1 ELSE 2 END", true),
		("join condition", "SELECT 1 FROM t JOIN u ON {c}", true),
		("second join condition", "SELECT 1 FROM u JOIN u v ON v.id = u.id JOIN t ON {c}", true),
		("derived table", "SELECT 1 FROM (SELECT t.id FROM t WHERE {c}) s", true),
		(
			"derived table in a join",
			"SELECT 1 FROM u JOIN (SELECT t.id FROM t WHERE {c}) s ON true",
			true,
		),
		(
			"derived table in a derived table",
			"SELECT 1 FROM (SELECT 1 FROM (SELECT t.id FROM t WHERE {c}) a) b",
			true,
		),
		(
			"join condition in a derived table",
			"SELECT 1 FROM (SELECT 1 FROM t JOIN u ON {c}) s",
			true,
		),
		(
			"common table expression",
			"WITH w AS (SELECT t.id FROM t WHERE {c}) SELECT id FROM w",
			true,
		),
		(
			"common table expression nothing refers to",
			"WITH w AS (SELECT t.id FROM t WHERE {c}) SELECT 1 FROM t",
			true,
		),
		(
			"join condition of a common table expression nothing refers to",
			"WITH w AS (SELECT 1 FROM t JOIN u ON {c}) SELECT 1 FROM t",
			true,
		),
		(
			"common table expression only a later one refers to",
			"WITH a AS (SELECT t.id FROM t WHERE {c}), b AS (SELECT id FROM a) SELECT 1 FROM t",
			true,
		),
		(
			"common table expression only a subquery refers to",
			"WITH w AS (SELECT t.id FROM t WHERE {c}) SELECT (SELECT count(*) FROM w)",
			true,
		),
		(
			"common table expression nothing refers to in another",
			"WITH a AS (WITH w AS (SELECT t.id FROM t WHERE {c}) SELECT 1 AS id FROM t) \
			 SELECT id FROM a",
			true,
		),
		("set operation", "SELECT t.id FROM t UNION SELECT t.id FROM t WHERE {c}", true),
		(
			"third set operand",
			"SELECT t.id FROM t UNION SELECT t.id FROM t UNION SELECT t.id FROM t WHERE {c}",
			true,
		),
		("scalar subquery", "SELECT (SELECT count(*) FROM t WHERE {c})", false),
		("EXISTS", "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t WHERE {c})", false),
		("IN subquery", "SELECT 1 FROM t WHERE t.id IN (SELECT t.id FROM t WHERE {c})", false),
		("ARRAY subquery", "SELECT ARRAY(SELECT t.id FROM t WHERE {c})", false),
		("ORDER BY of a subquery", "SELECT (SELECT 1 FROM t ORDER BY {c} LIMIT 1)", false),
		("GROUP BY of a subquery", "SELECT (SELECT count(*) FROM t GROUP BY {c} LIMIT 1)", false),
		("join condition of a subquery", "SELECT (SELECT count(*) FROM t JOIN u ON {c})", false),
		(
			"derived table of a subquery",
			"SELECT (SELECT count(*) FROM (SELECT t.id FROM t WHERE {c}) s)",
			false,
		),
		(
			"set operation of a subquery",
			"SELECT (SELECT t.id FROM t UNION SELECT t.id FROM t WHERE {c} LIMIT 1)",
			false,
		),
		("subquery of a subquery", "SELECT (SELECT (SELECT count(*) FROM t WHERE {c}))", false),
		(
			"subquery of a subquery that reads the outermost query",
			"SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS \
			 (SELECT 1 FROM t AS inner_t WHERE inner_t.id = t.id AND {c}))",
			false,
		),
	];

	#[test]
	fn every_place_of_a_parameter_in_a_select_is_read_for_its_type_and_its_enum() {
		let catalog = catalog();
		for (place, sql, types) in PLACES {
			// The parameter is compared with a column of the enum, and then with an integer column.
			let enum_sql = bind(&sql.replace("{c}", "t.m = $1"), &catalog);
			assert_eq!(
				enums(&enum_sql, &catalog),
				[(1, 7)],
				"the enum of a parameter in a {place}"
			);
			if *types {
				let int_sql = bind(&sql.replace("{c}", "t.id = $1"), &catalog);
				assert_eq!(
					int_sql.describe_parameters(&catalog).param_types,
					[SqlType::Int4],
					"the type of a parameter in a {place}"
				);
			}
		}
	}

	/// The type of the one parameter of `select`, described as `policy`'s dialect does.
	fn type_of_the_parameter(
		select: &BoundSelect,
		catalog: &MemoryCatalog,
		policy: &DialectPolicy,
	) -> SqlType {
		let described = select.describe_parameters_with(catalog, policy);
		assert_eq!(described.param_types.len(), 1);
		described.param_types[0]
	}

	#[test]
	fn a_parameter_compared_with_an_integer_constant_has_the_type_the_dialect_gives_the_constant_in_every_place()
	 {
		let catalog = catalog();
		for (place, sql, _) in PLACES {
			let bound = bind(&sql.replace("{c}", "$1 = 1"), &catalog);
			assert_eq!(
				type_of_the_parameter(&bound, &catalog, &DialectPolicy::postgres()),
				SqlType::Int4,
				"PostgreSQL: a parameter in a {place}"
			);
			assert_eq!(
				type_of_the_parameter(&bound, &catalog, &DialectPolicy::mysql()),
				SqlType::Int8,
				"MySQL: a parameter in a {place}"
			);
		}
		let bound = bind("SELECT array_agg(t.id ORDER BY $1 = 1) FROM t", &catalog);
		assert_eq!(
			type_of_the_parameter(&bound, &catalog, &DialectPolicy::postgres()),
			SqlType::Int4,
			"PostgreSQL: a parameter in the sort key of an aggregate"
		);
		assert_eq!(
			type_of_the_parameter(&bound, &catalog, &DialectPolicy::mysql()),
			SqlType::Int8,
			"MySQL: a parameter in the sort key of an aggregate"
		);
	}

	#[test]
	fn a_mysql_parameter_compared_with_an_integer_constant_is_a_bigint_in_every_clause() {
		// Not compared with a MySQL server: the type is the one the dialect policy gives the
		// constant, which a parameter in the WHERE clause already has.
		let mut catalog = MemoryCatalog::new();
		catalog.define_table(None, "t", &["id", "v"]);
		let policy = DialectPolicy::mysql();
		for sql in [
			"SELECT 1 FROM t WHERE ? = 1",
			"SELECT 1 FROM t a JOIN t b ON ? = 1",
			"SELECT v FROM t GROUP BY v HAVING ? = 1",
			"SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t b WHERE ? = 1)",
			"SELECT (SELECT 1 FROM t WHERE ? = 1)",
			"SELECT 1 FROM t WHERE v IN (SELECT id FROM t WHERE ? = 1)",
			"SELECT 1 FROM t WHERE v = 1 UNION ALL SELECT 1 FROM t WHERE ? = 1",
			"WITH c AS (SELECT 1 FROM t WHERE ? = 1) SELECT 1",
		] {
			let stmts = surrealdb_mysql::parse_statements(sql)
				.unwrap_or_else(|error| panic!("{sql}: {error}"));
			let surrealdb_mysql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			let bound = binder::mysql::bind_select(select, &catalog, &policy, None)
				.unwrap_or_else(|error| panic!("{sql}: {error:?}"));
			assert_eq!(type_of_the_parameter(&bound, &catalog, &policy), SqlType::Int8, "{sql}");
		}
	}

	#[test]
	fn a_subquery_inside_another_expression_is_read_for_its_enums() {
		let catalog = catalog();
		for (sql, expected) in [
			("SELECT coalesce((SELECT count(*) FROM t WHERE t.m = $1), 0)", vec![(1, 7)]),
			(
				"SELECT CASE WHEN EXISTS (SELECT 1 FROM t c WHERE c.m = $1) THEN 1 ELSE 0 END",
				vec![(1, 7)],
			),
			("SELECT CAST((SELECT count(*) FROM t WHERE t.m = $1) AS int)", vec![(1, 7)]),
			("SELECT NOT EXISTS (SELECT 1 FROM t c WHERE c.m = $1)", vec![(1, 7)]),
			("SELECT (SELECT count(*) FROM t c WHERE c.m = $1) IS NULL", vec![(1, 7)]),
			(
				"SELECT 1 FROM t WHERE id BETWEEN 1 AND (SELECT count(*) FROM t c WHERE c.m = $1)",
				vec![(1, 7)],
			),
			(
				"SELECT 1 FROM t WHERE id IN (1, (SELECT count(*) FROM t c WHERE c.m = $1))",
				vec![(1, 7)],
			),
			(
				"SELECT row_number() OVER (ORDER BY (SELECT count(*) FROM t c WHERE c.m = $1)) \
				 FROM t",
				vec![(1, 7)],
			),
			(
				"SELECT sum(id) OVER (PARTITION BY (SELECT count(*) FROM t c WHERE c.m = $1)) \
				 FROM t",
				vec![(1, 7)],
			),
			("SELECT coalesce(t.m = $1, false) FROM t", vec![(1, 7)]),
			("SELECT 1 FROM t WHERE t.m IN ($1, $2)", vec![(1, 7), (2, 7)]),
			("SELECT 1 FROM t a JOIN t b ON a.id = $1 AND b.m = $2", vec![(2, 7)]),
			("SELECT 1 FROM t a JOIN t b ON b.id = $1", vec![]),
		] {
			assert_eq!(enums(&bind(sql, &catalog), &catalog), expected, "{sql}");
		}
	}

	#[test]
	fn nested_selects_are_described_once_each() {
		let catalog = catalog();
		// A select is described again for each description of the one that holds it, so a
		// description that reads a nested select twice describes one at depth n 2^n times. Each of
		// the `depth` selects and the one at the bottom is described once.
		let depth: usize = 12;
		let mut sql = "WITH w0 AS (SELECT id FROM t WHERE m = $1) SELECT id FROM w0".to_owned();
		for level in 1..depth {
			sql = format!("WITH w{level} AS ({sql}) SELECT id FROM w{level}");
		}
		let bound = bind(&sql, &catalog);
		COLLECTIONS.with(|count| count.set(0));
		let described = bound.describe_parameters(&catalog);
		assert_eq!(described.enum_params, [Some(7)]);
		assert_eq!(described.param_types, [SqlType::Text]);
		assert_eq!(COLLECTIONS.with(Cell::get), depth + 1);

		// A common table expression nothing refers to is described once, and one a later
		// expression refers to is not described again where it is defined.
		let bound = bind(
			"WITH a AS (SELECT id FROM t WHERE m = $1), b AS (SELECT id FROM a) SELECT 1 FROM t",
			&catalog,
		);
		COLLECTIONS.with(|count| count.set(0));
		let described = bound.describe_parameters(&catalog);
		assert_eq!(described.enum_params, [Some(7)]);
		assert_eq!(COLLECTIONS.with(Cell::get), 3);

		// A common table expression is described where it is defined, and not again where a
		// derived table, a query of a set operation, or a common table expression under it refers
		// to it: here each statement is the select, the query of the common table expression and
		// the one other select it holds, if any.
		for (sql, expected) in [
			("WITH c AS (SELECT id FROM t WHERE m = $1) SELECT s.id FROM (SELECT id FROM c) s", 3),
			(
				"WITH c AS (SELECT id FROM t WHERE m = $1) SELECT id FROM t UNION ALL SELECT id FROM c",
				3,
			),
			(
				"WITH c AS (WITH d AS (SELECT id FROM t WHERE m = $1) SELECT id FROM d) \
				 SELECT c.id FROM c, u",
				3,
			),
			// The subquery of an expression is described on its own, and so is the reference it
			// holds.
			("WITH c AS (SELECT id FROM t WHERE m = $1) SELECT (SELECT count(*) FROM c) FROM t", 4),
		] {
			let bound = bind(sql, &catalog);
			COLLECTIONS.with(|count| count.set(0));
			let described = bound.describe_parameters(&catalog);
			assert_eq!(described.param_types, [SqlType::Text], "{sql}");
			assert_eq!(COLLECTIONS.with(Cell::get), expected, "{sql}");
		}
		// A derived table that refers to a common table expression of the select that holds it,
		// at each of `depth` levels: each level is described with its derived table once.
		let mut sql =
			"WITH w0 AS (SELECT id FROM t WHERE m = $1) SELECT s.id FROM (SELECT id FROM w0) s"
				.to_owned();
		for level in 1..depth {
			sql = format!("WITH w{level} AS ({sql}) SELECT s.id FROM (SELECT id FROM w{level}) s");
		}
		let bound = bind(&sql, &catalog);
		COLLECTIONS.with(|count| count.set(0));
		let described = bound.describe_parameters(&catalog);
		assert_eq!(described.param_types, [SqlType::Text]);
		assert_eq!(COLLECTIONS.with(Cell::get), 2 * depth + 1);

		// The enums of the subqueries of an expression are read without describing them.
		let mut sql = "SELECT count(*) FROM t WHERE t.m = $1".to_owned();
		for _ in 0..depth {
			sql = format!("SELECT ({sql})");
		}
		let bound = bind(&sql, &catalog);
		assert_eq!(enums(&bound, &catalog), [(1, 7)]);
		COLLECTIONS.with(|count| count.set(0));
		let _ = bound.describe_parameters(&catalog);
		assert!(COLLECTIONS.with(Cell::get) <= depth + 1);
	}

	#[test]
	fn lateral_items_are_described_once_each() {
		let catalog = catalog();
		// A lateral select list of no FROM clause is read as part of the select that holds it, its
		// frame offsets included; a lateral subquery with a FROM clause is described once.
		for (sql, expected) in [
			(
				"SELECT 1 FROM t, LATERAL (SELECT sum(t.id) OVER (ORDER BY t.id ROWS $1 PRECEDING) v) s",
				1,
			),
			(
				"SELECT 1 FROM t, LATERAL (SELECT sum(u.id) OVER (ORDER BY u.id ROWS $1 PRECEDING) v \
				 FROM u) s",
				2,
			),
		] {
			let bound = bind(sql, &catalog);
			COLLECTIONS.with(|count| count.set(0));
			let described = bound.describe_parameters(&catalog);
			assert_eq!(described.param_types, [SqlType::Int8], "{sql}");
			assert_eq!(COLLECTIONS.with(Cell::get), expected, "{sql}");
		}
		// A lateral select list of no FROM clause at the bottom of `depth` nested lateral
		// subqueries: each of them and the select that holds them is described once.
		let depth: usize = 12;
		let mut sql =
			"SELECT t.id FROM t, LATERAL (SELECT sum(t.id) OVER (ORDER BY t.id ROWS $1 PRECEDING) v) s"
				.to_owned();
		for level in 0..depth {
			sql = format!("SELECT l{level}.id FROM u, LATERAL ({sql}) l{level}");
		}
		let bound = bind(&sql, &catalog);
		COLLECTIONS.with(|count| count.set(0));
		let described = bound.describe_parameters(&catalog);
		assert_eq!(described.param_types, [SqlType::Int8]);
		assert_eq!(COLLECTIONS.with(Cell::get), depth + 1);
	}
}
