//! The query of a PostgreSQL `CREATE VIEW`, lowered into the parts of a SurrealQL table view.

use surrealdb_expr::expr::field::Selector;
use surrealdb_expr::expr::statements::IfelseStatement;
use surrealdb_expr::expr::{
	BinaryOperator, Cond, Expr, Field, Fields, Group, Groups, Idiom, Kind, Literal, Part,
};
use surrealdb_strand::TableName;

use super::{
	IdScope, call, is_wildcard_target, lower_pgsql_predicate, lower_pgsql_stored_in, pgsql_is_id,
	pgsql_scope, stored_id,
};
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::error::PlanError;
use crate::ir::{BoundExpr, BoundLiteral, BoundSelect};
use crate::lower::expr::counts_every_row;

#[cfg(test)]
mod domain_sum_tests;

/// What a PostgreSQL view definition keeps of its query: the projection, the table it reads, the
/// filter its rows must pass and the groups they are folded into, in the forms a SurrealQL table
/// view takes.
pub(crate) struct ViewQuery {
	pub(crate) fields: Fields,
	pub(crate) what: Vec<TableName>,
	pub(crate) cond: Option<Cond>,
	/// The group columns of a grouped view: empty for `GROUP ALL`, and `None` for a view that
	/// keeps one row for each row of its table.
	pub(crate) group: Option<Groups>,
}

/// How a table view keeps a query that [`table_view_shape`] accepts.
enum TableViewShape {
	/// One row for each row of the table that passes the filter, with the columns the query
	/// selects.
	Projection,
	/// One row for each group of the rows that pass the filter, with the group columns and the
	/// aggregates the query selects.
	Grouped,
}

/// Lower the query of a PostgreSQL `CREATE VIEW` into the parts a SurrealQL table view keeps,
/// naming the columns it exposes after `columns` when the view lists them.
///
/// A table view keeps one table and a filter over its rows, and refreshes the rows it holds as the
/// table changes. It keeps them as a projection of the columns of the table, or as the groups the
/// rows fall into with the aggregates of each group ([`table_view_shape`]). A query that reads
/// more than one relation, or that does more than that (`HAVING`, windows, `ORDER BY`, `LIMIT`,
/// `OFFSET`, a set operation, a `WITH` clause), has no such form and is refused: the view would
/// hold other rows than the query selects. A locking clause (`FOR UPDATE`, `FOR SHARE`) changes no
/// row the query selects and is accepted without effect: a table view holds the rows of its table,
/// and reading it locks nothing.
///
/// The columns of the projection and the filter are read as the table's own, whichever name the
/// table is reachable by (`t.c` and `schema.t.c`, or only the alias when the table has one, as in
/// a `SELECT`), with `id` the key of the record and a link column the key of its link, as in the
/// other statements over one table.
pub(crate) fn lower_pgsql_view_query(
	select: &surrealdb_pgsql::ast::stmt::SelectStmt,
	columns: &[String],
	catalog: &dyn BinderCatalog,
) -> Result<ViewQuery, PlanError> {
	let [
		surrealdb_pgsql::ast::stmt::TableRef::Table {
			name,
			alias,
			..
		},
	] = select.from.as_slice()
	else {
		return Err(PlanError::UnsupportedStatement(
			"CREATE VIEW is supported over one table: a view over a join, a subquery, a function \
			 or no table is not"
				.into(),
		));
	};
	// The query must read as it would as a `SELECT`: a qualifier that names no table of it and a
	// function that does not exist are refused as there. A column the table lacks is refused only
	// for a table the catalog describes as closed, which it does not for a `CREATE VIEW`, so such a
	// column is accepted and the view holds it as missing from every row.
	let bound =
		crate::binder::pgsql::bind_select(select, catalog, &DialectPolicy::postgres(), None)?;
	let shape = table_view_shape(select, &bound)?;
	let (schema, table) = crate::namespace::resolve_pgsql_table_name(&name.parts, Some(catalog))?;
	let mut scope = pgsql_scope(name, schema, &table, catalog);
	if let Some(alias) = alias {
		scope.qualifiers.push(alias.name.clone());
	}

	let (fields, group) = match shape {
		TableViewShape::Projection => {
			(lower_pgsql_view_targets(&select.targets, columns, &scope)?, None)
		}
		TableViewShape::Grouped => {
			let (fields, group) =
				lower_pgsql_grouped_view_targets(select, &bound, columns, &scope)?;
			(fields, Some(group))
		}
	};
	let cond = match &select.where_clause {
		Some(wh) => Some(Cond(lower_pgsql_predicate(wh, Some(&scope))?)),
		None => None,
	};
	Ok(ViewQuery {
		fields,
		what: vec![TableName::from(table)],
		cond,
		group,
	})
}

/// The refusal of a clause a table view cannot keep.
fn unkept(clause: &str) -> PlanError {
	PlanError::UnsupportedStatement(format!(
		"CREATE VIEW with {clause} is not supported: a view keeps the columns of one table and a \
		 filter over its rows"
	))
}

/// Whether the query `select`, bound as `bound`, is kept as a table view, and how: the one decision
/// the other clauses of `CREATE VIEW` wait on. A query it does not accept is refused with `0A000`
/// naming the clause a table view cannot keep.
///
/// A query that groups (`GROUP BY`), is `DISTINCT` or selects an aggregate is kept as the groups of
/// its rows. Every other query over one table is kept as the columns it selects.
fn table_view_shape(
	select: &surrealdb_pgsql::ast::stmt::SelectStmt,
	bound: &BoundSelect,
) -> Result<TableViewShape, PlanError> {
	let clause = if select.with.is_some() {
		Some("a WITH clause")
	} else if matches!(select.distinct, Some(surrealdb_pgsql::ast::stmt::DistinctClause::On(_))) {
		Some("DISTINCT ON")
	} else if select.having.is_some() {
		Some("HAVING")
	} else if !select.window.is_empty() {
		Some("a WINDOW clause")
	} else if !select.order_by.is_empty() {
		Some("ORDER BY")
	} else if select.limit.is_some() {
		Some("LIMIT")
	} else if select.offset.is_some() {
		Some("OFFSET")
	} else if select.set_op.is_some() {
		Some("a set operation")
	} else if bound.targets.iter().any(|target| target.expr.contains_window()) {
		Some("a window function")
	} else {
		None
	};
	if let Some(clause) = clause {
		return Err(unkept(clause));
	}
	let aggregated = bound.targets.iter().any(|target| target.expr.contains_aggregate());
	let distinct_includes_key =
		matches!(select.distinct, Some(surrealdb_pgsql::ast::stmt::DistinctClause::All))
			&& select.group_by.is_empty()
			&& !aggregated
			&& bound.targets.iter().any(|target| {
				matches!(
					&target.expr,
					BoundExpr::Column(col)
						if col.correlation_depth == 0
							&& col.column != "*"
							&& col.id_table.is_some()
				)
			});
	Ok(if distinct_includes_key {
		// Every row of the single table already has a distinct primary key `id`, so `SELECT
		// DISTINCT` over a projection that includes `id` keeps every row unchanged.
		TableViewShape::Projection
	} else if select.distinct.is_some() || !select.group_by.is_empty() || aggregated {
		TableViewShape::Grouped
	} else {
		TableViewShape::Projection
	})
}

/// The projection of a view over the table of `scope`. A lone `*` is every field of the table;
/// every other item is a column named as the view exposes it: by `columns` when the view lists
/// them, by the alias of the item, or by the name PostgreSQL gives the item.
///
/// A column list names the first items only and leaves the rest their own names, and it cannot
/// name the columns a `*` stands for.
fn lower_pgsql_view_targets(
	targets: &[surrealdb_pgsql::ast::stmt::ResTarget],
	columns: &[String],
	scope: &IdScope<'_>,
) -> Result<Fields, PlanError> {
	if let [target] = targets
		&& is_wildcard_target(target)
		&& columns.is_empty()
	{
		return Ok(Fields::all());
	}
	// A `*` stands for the columns of the table, which have no order a column list could name, so
	// whatever the list holds is refused for this reason, not for its length.
	if !columns.is_empty() && targets.iter().any(is_wildcard_target) {
		return Err(PlanError::UnsupportedStatement(
			"CREATE VIEW with a column list over a * is not supported: the columns the * stands \
			 for have no order a column list could name"
				.into(),
		));
	}
	if columns.len() > targets.len() {
		return Err(PlanError::Custom(
			"CREATE VIEW specifies more column names than columns".into(),
		));
	}
	let mut names = std::collections::HashSet::new();
	let mut selectors = Vec::with_capacity(targets.len());
	for (at, target) in targets.iter().enumerate() {
		if is_wildcard_target(target) {
			selectors.push(Field::All);
			continue;
		}
		let name = columns
			.get(at)
			.cloned()
			.or_else(|| target.alias.clone())
			.unwrap_or_else(|| crate::descriptor::pgsql::returning_name(target));
		if !names.insert(name.clone()) {
			return Err(PlanError::Custom(format!("column \"{name}\" specified more than once")));
		}
		// The record id of a view row is the key of the row it reads, so the key column named `id`
		// is the stored `id` itself; under another name it is the key as a value.
		let expr = if name == "id" && pgsql_is_id(&target.expr, scope) {
			stored_id()
		} else {
			lower_pgsql_stored_in(&target.expr, Some(scope))?
		};
		// A field read under its own name needs no alias; anything else is stored under `name`.
		let is_named_field = matches!(
			&expr,
			Expr::Idiom(Idiom(parts))
				if matches!(parts.as_slice(), [Part::Field(field)] if field.as_str() == name)
		);
		selectors.push(Field::Single(Selector {
			expr,
			alias: (!is_named_field).then(|| Idiom::field(name)),
		}));
	}
	Ok(Fields::Select(selectors))
}

/// The refusal (`0A000`) of `what` in a view over groups, which a table view cannot keep for the
/// reason `why`.
///
/// Every refusal of a form the table view cannot keep reads `CREATE VIEW with ... is not
/// supported: a view keeps ...`: the reason says what a table view keeps, which is how such a
/// refusal is told from a mistake in the statement (`42803`, a column list that is too long).
fn refused(what: impl std::fmt::Display, why: &str) -> PlanError {
	PlanError::UnsupportedStatement(format!("CREATE VIEW with {what} is not supported: {why}"))
}

/// The column of the table that `expr` reads, when it reads one as it is and may be a group column
/// of `clause` (`GROUP BY` or `DISTINCT`): not the key, which is the id of the rows a view holds
/// for its groups.
fn group_column(expr: &BoundExpr, clause: &str) -> Result<String, PlanError> {
	match expr {
		BoundExpr::Column(column) if column.correlation_depth == 0 && column.column != "*" => {
			if column.id_table.is_some() {
				return Err(refused(
					format!("{clause} over the key column"),
					"a view keeps the groups of the other columns of its table: the key is the id of the rows it holds for its groups",
				));
			}
			Ok(column.column.clone())
		}
		BoundExpr::Literal(_)
		| BoundExpr::Column(_)
		| BoundExpr::Access {
			..
		}
		| BoundExpr::Param {
			..
		}
		| BoundExpr::Binary {
			..
		}
		| BoundExpr::Unary {
			..
		}
		| BoundExpr::FunctionCall {
			..
		}
		| BoundExpr::Case {
			..
		}
		| BoundExpr::Between {
			..
		}
		| BoundExpr::InList {
			..
		}
		| BoundExpr::IsNull {
			..
		}
		| BoundExpr::Cast {
			..
		}
		| BoundExpr::Collate {
			..
		}
		| BoundExpr::ScalarSubquery(_)
		| BoundExpr::Exists(_)
		| BoundExpr::InSubquery {
			..
		}
		| BoundExpr::ArraySubquery(_)
		| BoundExpr::WindowFunction {
			..
		}
		| BoundExpr::UserVar(_)
		| BoundExpr::SystemVar {
			..
		} => Err(refused(
			format!("{clause} over an expression"),
			"a view keeps the groups of the columns of its table",
		)),
	}
}

/// The group columns and the aggregates of a view over groups: the select list of the table view,
/// and the group columns it folds the rows into (none for `GROUP ALL`).
///
/// - `GROUP BY` names the group columns, and `SELECT DISTINCT` groups by every selected column. A
///   group column is a column of the table, selected as it is or under an alias: the key of a view
///   row is the values of its group columns, and a table view reads them from the select list.
/// - An item that is no group column is an aggregate of the table's columns: [`lower_aggregate`]. A
///   column that is neither is `42803`, as in a `SELECT`.
/// - A query with aggregates and no `GROUP BY` has one group, that of every row, and answers one
///   row when the table has none, as PostgreSQL does.
fn lower_pgsql_grouped_view_targets(
	select: &surrealdb_pgsql::ast::stmt::SelectStmt,
	bound: &BoundSelect,
	columns: &[String],
	scope: &IdScope<'_>,
) -> Result<(Fields, Groups), PlanError> {
	if select.targets.iter().any(is_wildcard_target)
		|| bound.targets.iter().any(|target| target.is_wildcard || target.table_wildcard.is_some())
		|| bound.targets.len() != select.targets.len()
	{
		return Err(refused("a * over groups", "a view keeps the columns it names over groups"));
	}
	if columns.len() > select.targets.len() {
		return Err(PlanError::Custom(
			"CREATE VIEW specifies more column names than columns".into(),
		));
	}
	let aggregated = bound.targets.iter().any(|target| target.expr.contains_aggregate());
	if select.distinct.is_some() && (aggregated || !select.group_by.is_empty()) {
		return Err(refused(
			"DISTINCT over groups",
			"a view keeps the groups of the columns it selects, or of its GROUP BY, not both",
		));
	}
	let mut keys: Vec<String> = Vec::new();
	if select.distinct.is_some() {
		for target in &bound.targets {
			keys.push(group_column(&target.expr, "DISTINCT")?);
		}
	} else {
		for (written, key) in select.group_by.iter().zip(&bound.group_by) {
			keys.push(group_column(
				output_name_as_column(written, select, bound).unwrap_or(key),
				"GROUP BY",
			)?);
		}
	}
	let mut seen = std::collections::HashSet::new();
	keys.retain(|key| seen.insert(key.clone()));

	let mut names = std::collections::HashSet::new();
	let mut selected = std::collections::HashSet::new();
	let mut selectors = Vec::with_capacity(select.targets.len());
	for (at, (target, bound_target)) in select.targets.iter().zip(&bound.targets).enumerate() {
		let name = columns
			.get(at)
			.cloned()
			.or_else(|| target.alias.clone())
			.unwrap_or_else(|| crate::descriptor::pgsql::returning_name(target));
		if !names.insert(name.clone()) {
			return Err(PlanError::Custom(format!("column \"{name}\" specified more than once")));
		}
		// The id of a view row is its group, so no column can be named `id`.
		if name == "id" {
			return Err(refused(
				"a column named id over groups",
				"a view keeps the id of each of its rows for the group the row stands for",
			));
		}
		let expr = match &bound_target.expr {
			BoundExpr::Column(column) if column.correlation_depth == 0 => {
				if !keys.contains(&column.column) {
					return Err(PlanError::ColumnNotInGroupBy(format!(
						"{}.{}",
						scope.table, column.column
					)));
				}
				selected.insert(column.column.clone());
				lower_pgsql_stored_in(&target.expr, Some(scope))?
			}
			BoundExpr::FunctionCall {
				..
			} => lower_aggregate(&target.expr, &bound_target.expr, scope)?,
			BoundExpr::Literal(_)
			| BoundExpr::Column(_)
			| BoundExpr::Access {
				..
			}
			| BoundExpr::Param {
				..
			}
			| BoundExpr::Binary {
				..
			}
			| BoundExpr::Unary {
				..
			}
			| BoundExpr::Case {
				..
			}
			| BoundExpr::Between {
				..
			}
			| BoundExpr::InList {
				..
			}
			| BoundExpr::IsNull {
				..
			}
			| BoundExpr::Cast {
				..
			}
			| BoundExpr::Collate {
				..
			}
			| BoundExpr::ScalarSubquery(_)
			| BoundExpr::Exists(_)
			| BoundExpr::InSubquery {
				..
			}
			| BoundExpr::ArraySubquery(_)
			| BoundExpr::WindowFunction {
				..
			}
			| BoundExpr::UserVar(_)
			| BoundExpr::SystemVar {
				..
			} => {
				return Err(refused(
					"an expression in the select list of a grouped view",
					"a view keeps its group columns and aggregates of the columns of its table",
				));
			}
		};
		// A field read under its own name needs no alias; anything else is stored under `name`.
		let is_named_field = matches!(
			&expr,
			Expr::Idiom(Idiom(parts))
				if matches!(parts.as_slice(), [Part::Field(field)] if field.as_str() == name)
		);
		selectors.push(Field::Single(Selector {
			expr,
			alias: (!is_named_field).then(|| Idiom::field(name)),
		}));
	}
	// A table view reads the group columns from the select list, so a group column that is not
	// selected has no definition the view could be stored and restored as.
	if let Some(key) = keys.iter().find(|key| !selected.contains(*key)) {
		return Err(refused(
			format!("the group column \"{key}\" left out of the select list"),
			"a view keeps every column it groups by in its select list",
		));
	}
	let group = Groups(keys.into_iter().map(|key| Group(Idiom::field(key))).collect());
	Ok((Fields::Select(selectors), group))
}

/// The column an output name in a `GROUP BY` stands for: PostgreSQL reads `GROUP BY c` as the
/// output column `c` of the select list unless the table has a column of that name. The column is
/// the one the item reads, when it reads a column as it is.
///
/// The table's columns are not known to a `CREATE VIEW` (the binder reads no column of it), so a
/// name that is the alias of an item is taken as that output column.
fn output_name_as_column<'a>(
	written: &surrealdb_pgsql::ast::expr::Expr,
	select: &surrealdb_pgsql::ast::stmt::SelectStmt,
	bound: &'a BoundSelect,
) -> Option<&'a BoundExpr> {
	let surrealdb_pgsql::ast::expr::Expr::ColumnRef(name) = written else {
		return None;
	};
	let [name] = name.fields.as_slice() else {
		return None;
	};
	select
		.targets
		.iter()
		.zip(&bound.targets)
		.find(|(target, _)| target.alias.as_deref() == Some(name.as_str()))
		.map(|(_, bound)| &bound.expr)
}

/// The aggregate of a view over groups that the call `ast`, bound as `bound`, selects.
///
/// A table view maintains `count`, `sum`, `avg`, `min` and `max` as rows are written, and answers
/// them as PostgreSQL does where the group holds no value to fold: a count of `0`, and `NULL` for
/// the others ([`no_value_is_null`]). `sum`, `avg`, `min` and `max` fold the numbers of a column
/// the catalog declares with an integer, floating-point or `numeric` type; an aggregate over
/// another column cannot be folded by a table view, and would stop writes to the table for a value
/// it cannot take. Every other aggregate, an aggregate with `DISTINCT`, `ORDER BY` or `FILTER`, and
/// an aggregate over an expression is refused (`0A000`).
fn lower_aggregate(
	ast: &surrealdb_pgsql::ast::expr::Expr,
	bound: &BoundExpr,
	scope: &IdScope<'_>,
) -> Result<Expr, PlanError> {
	let (
		surrealdb_pgsql::ast::expr::Expr::FunctionCall {
			args: given,
			distinct,
			order_by,
			filter,
			..
		},
		BoundExpr::FunctionCall {
			name,
			args,
			..
		},
	) = (ast, bound)
	else {
		return Err(refused(
			"an expression in the select list of a grouped view",
			"a view keeps its group columns and aggregates",
		));
	};
	if !crate::functions::FunctionRegistry::is_aggregate(name, crate::dialect::SqlDialect::Postgres)
	{
		return Err(refused(
			format!("the function {name}"),
			"a view keeps its group columns and aggregates of the columns of its table",
		));
	}
	if !matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
		return Err(refused(
			format!("the aggregate {name}"),
			"a view keeps count, sum, avg, min and max",
		));
	}
	if *distinct {
		return Err(refused(
			format!("DISTINCT inside {name}"),
			"a view keeps the aggregates of all the rows of a group",
		));
	}
	if !order_by.is_empty() {
		return Err(refused(
			format!("ORDER BY inside {name}"),
			"a view keeps the aggregates of all the rows of a group",
		));
	}
	if filter.is_some() {
		return Err(refused(
			format!("a FILTER clause on {name}"),
			"a view keeps the aggregates of all the rows of a group",
		));
	}
	let over_expression = || {
		refused(
			format!("{name} over an expression"),
			"a view keeps aggregates of the columns of its table",
		)
	};
	match (name.as_str(), args.as_slice(), given.as_slice()) {
		("count", [], _) => Ok(call("count", Vec::new())),
		("count", [BoundExpr::Column(column)], _) if counts_every_row(column) => {
			Ok(call("count", Vec::new()))
		}
		// A constant that is not NULL is present in every row, so it counts every row; NULL is
		// present in none, which a table view has no way to count, so it is refused below.
		("count", [BoundExpr::Literal(literal)], _) if !matches!(literal, BoundLiteral::Null) => {
			Ok(call("count", Vec::new()))
		}
		("count", [BoundExpr::Column(column)], [value]) if column.correlation_depth == 0 => {
			// The key is never missing: it counts every row.
			if pgsql_is_id(value, scope) {
				return Ok(call("count", Vec::new()));
			}
			Ok(call("count", vec![is_present(lower_pgsql_stored_in(value, Some(scope))?)]))
		}
		("sum" | "avg" | "min" | "max", [BoundExpr::Column(column)], [value])
			if column.correlation_depth == 0 && column.column != "*" =>
		{
			numeric_column(name, &column.column, scope)?;
			let value = lower_pgsql_stored_in(value, Some(scope))?;
			let fold = match name.as_str() {
				"sum" => "math::sum",
				"avg" => "math::mean",
				"min" => "math::min",
				_ => "math::max",
			};
			Ok(no_value_is_null(&value, call(fold, vec![value.clone()])))
		}
		_ => Err(over_expression()),
	}
}

/// Whether `value` is neither `NONE` nor `NULL`, the values `count(value)` and the other aggregates
/// leave out.
fn is_present(value: Expr) -> Expr {
	let unequal = |value: Expr, other: Literal| Expr::Binary {
		left: Box::new(value),
		op: BinaryOperator::NotEqual,
		right: Box::new(Expr::Literal(other)),
	};
	Expr::Binary {
		left: Box::new(unequal(value.clone(), Literal::None)),
		op: BinaryOperator::And,
		right: Box::new(unequal(value, Literal::Null)),
	}
}

/// `IF count(value is present) = 0 THEN NULL ELSE aggregate END`: the table view folds no value to
/// `0` for a sum, to not-a-number for a mean and to an infinity for a minimum and a maximum, where
/// SQL answers `NULL` for a group with no value to fold.
fn no_value_is_null(value: &Expr, aggregate: Expr) -> Expr {
	Expr::IfElse(Box::new(IfelseStatement {
		exprs: vec![(
			Expr::Binary {
				left: Box::new(call("count", vec![is_present(value.clone())])),
				op: BinaryOperator::Equal,
				right: Box::new(Expr::Literal(Literal::Integer(0))),
			},
			Expr::Literal(Literal::Null),
		)],
		close: Some(aggregate),
	}))
}

/// Refuses `function` over `column` unless the table declares the column with a type a table view
/// folds as a number: an integer, a floating-point number or a decimal. A column of a domain is
/// judged by the domain's base type.
///
/// A catalog that defers its checks to the schema accepts the column: the statement is lowered
/// again once the columns are known.
fn numeric_column(function: &str, column: &str, scope: &IdScope<'_>) -> Result<(), PlanError> {
	let declared = scope.catalog.column_shape(scope.schema.as_deref(), &scope.table, column);
	let kind = declared.and_then(|shape| shape.kind);
	if kind.as_ref().is_some_and(|kind| holds_numbers(&domain_base(kind, scope.catalog, 8)))
		|| scope.catalog.defers_schema_checks()
	{
		return Ok(());
	}
	let why = if kind.is_some() {
		format!("the column \"{column}\" is not an integer, floating-point or numeric column")
	} else {
		format!("the table does not declare the column \"{column}\"")
	};
	Err(refused(
		format!("{function} over a column that holds other than numbers"),
		&format!("a view keeps numbers folded as rows are written, and {why}"),
	))
}

/// `kind` with each domain `catalog` knows it to name, alone or in a union, replaced by the
/// domain's base type, which is what a column of the domain holds. A name that is not a domain is
/// kept, and the replacement stops after `depth` levels, so a domain that names itself, directly
/// or through others, ends as a name.
fn domain_base(kind: &Kind, catalog: &dyn BinderCatalog, depth: u8) -> Kind {
	if depth == 0 {
		return kind.clone();
	}
	if let Kind::Named(name) = kind
		&& let Some(domain) = catalog.domain_type(name)
	{
		return domain_base(&domain.base, catalog, depth - 1);
	}
	if let Kind::Either(kinds) = kind {
		return Kind::Either(
			kinds.iter().map(|kind| domain_base(kind, catalog, depth - 1)).collect(),
		);
	}
	kind.clone()
}

/// Whether a column declared as `kind` holds numbers where it holds a value at all: a union does
/// when every variant but NONE and NULL does.
fn holds_numbers(kind: &Kind) -> bool {
	match kind {
		Kind::Either(kinds) => {
			let mut present =
				kinds.iter().filter(|kind| !matches!(kind, Kind::None | Kind::Null)).peekable();
			present.peek().is_some() && present.all(holds_numbers)
		}
		Kind::Int
		| Kind::I8
		| Kind::I16
		| Kind::I32
		| Kind::U8
		| Kind::U16
		| Kind::U32
		| Kind::U64
		| Kind::Float
		| Kind::F16
		| Kind::F32
		| Kind::Decimal
		| Kind::BigDecimal
		| Kind::Number => true,
		Kind::Any
		| Kind::None
		| Kind::Null
		| Kind::Bool
		| Kind::Bytes
		| Kind::Datetime
		| Kind::Duration
		| Kind::Object
		| Kind::String
		| Kind::Uuid
		| Kind::Regex
		| Kind::Table(_)
		| Kind::Record(_)
		| Kind::Geometry(_)
		| Kind::Set(..)
		| Kind::Array(..)
		| Kind::Function(..)
		| Kind::Range
		| Kind::Literal(_)
		| Kind::File(_)
		| Kind::Date
		| Kind::Time
		| Kind::Timestamp
		| Kind::Interval
		| Kind::Enum(_)
		| Kind::Named(_) => false,
	}
}
