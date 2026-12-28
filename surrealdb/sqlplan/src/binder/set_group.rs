//! The select that stands for a parenthesised query of a set operation.
//!
//! Both dialects bind such a query with their own binder and the clauses after the set operations
//! that follow it with the scope [`scope`] builds; [`select`] puts the parts together.

use std::sync::Arc;

use crate::catalog::UserTypes;
use crate::dialect::DialectPolicy;
use crate::ir::{
	BoundExpr, BoundOrder, BoundSelect, BoundSetOpKind, BoundSetOperation, BoundWithClause,
	CarriedColumn,
};
use crate::output_keys::natural_name;
use crate::scope::{CarriedList, QueryScope};

/// Where the operands of the set operations that follow a query are bound.
#[derive(Clone)]
pub(super) struct Operands {
	/// The scope the operands read the queries around the statement in: the scope the query before
	/// them is bound in, with the common table expressions of its `WITH` clause.
	pub parent: Option<Arc<QueryScope>>,
	/// The columns of the enclosing query that the second queries of the `INTERSECT` and `EXCEPT`
	/// operations read, which the query that holds the set operations binds when it is entered.
	pub carried: CarriedList,
}

impl Operands {
	/// The operands of the set operations that follow a query bound in `parent`, whose own scope
	/// carries into `carried`.
	pub(super) fn after(parent: Option<Arc<QueryScope>>, carried: CarriedList) -> Self {
		Self {
			parent,
			carried,
		}
	}

	/// These operands, reading the common table expressions of `with` as well.
	pub(super) fn with_ctes(self, with: Option<&BoundWithClause>, policy: &DialectPolicy) -> Self {
		Self {
			parent: QueryScope::operands_scope(self.parent, with, policy),
			carried: self.carried,
		}
	}

	/// The scope the operand of a set operation of kind `op` is bound in.
	///
	/// A `UNION` answers the rows of its queries side by side, so each reads the queries around
	/// the statement as the first query does. An `INTERSECT` or an `EXCEPT` tests the rows of the
	/// first query against the answer of the second, which runs one level below them: see
	/// [`QueryScope::operand_frame`].
	pub(super) fn scope_of(&self, op: BoundSetOpKind) -> Option<Arc<QueryScope>> {
		match op {
			BoundSetOpKind::Union => self.parent.clone(),
			BoundSetOpKind::Intersect | BoundSetOpKind::Except => self
				.parent
				.clone()
				.map(|parent| QueryScope::operand_frame(parent, Arc::clone(&self.carried))),
		}
	}
}

/// Where the columns of the enclosing query that a query's nested queries read are bound, for a
/// query that does not bind them itself.
#[derive(Default)]
pub(super) struct Placement {
	/// The set operations the query is an operand of, or the first query of: the query that
	/// holds them binds the columns when it is entered.
	pub operands: Option<Operands>,
	/// The list of the query that holds this one as a derived table, which binds the columns
	/// when it is entered, as the source of a `FROM` clause is a plan of rows and nothing else.
	pub carry_into: Option<CarriedList>,
}

/// The scope the ORDER BY, LIMIT and OFFSET after the set operations that follow `group` are
/// bound in: the columns `group` answers, which they read by name or by position. A column no
/// query of the set operation names is an error when every column of `group` has a name its rows
/// hold it under (see [`natural_name`]): an alias, or the column, field of a composite value,
/// function, window function, user variable or system variable it reads. A column of any other
/// expression, a literal or an operator for one, has no name to check a reference against, so the
/// clauses may name any column of a group that has one.
pub(super) fn scope(
	group: &BoundSelect,
	parent: Option<Arc<QueryScope>>,
	policy: &DialectPolicy,
) -> QueryScope {
	let mut scope = match parent {
		Some(parent) => QueryScope::with_parent(parent),
		None => QueryScope::new(),
	};
	let columns: Option<Vec<String>> = group.targets.iter().map(natural_name).collect();
	let declared = columns.is_some();
	let relation = scope.register_subquery_with_columns("", columns, policy);
	scope.relations[relation].closed = declared;
	scope.targets.clone_from(&group.targets);
	scope
}

/// The select that answers `group`, then the set operations that follow it, ordered and limited
/// as `order_by`, `limit` and `offset` say. `with` holds the common table expressions that the
/// group and the operations after it can read.
///
/// `carried` holds the columns of the enclosing query that the queries nested in those clauses
/// read.
pub(super) fn select(
	group: BoundSelect,
	with: Option<BoundWithClause>,
	order_by: Vec<BoundOrder>,
	limit: Option<BoundExpr>,
	offset: Option<BoundExpr>,
	set_op: Option<BoundSetOperation>,
	carried: Vec<CarriedColumn>,
) -> BoundSelect {
	BoundSelect {
		with,
		from: None,
		where_clause: None,
		targets: group.targets.clone(),
		group_by: Vec::new(),
		having: None,
		windows: Vec::new(),
		order_by,
		aggregate_order: Vec::new(),
		limit,
		offset,
		distinct: None,
		set_op,
		group: Some(Box::new(group)),
		for_update: false,
		user_tables: Vec::new(),
		user_types: UserTypes::default(),
		user_schemas: Vec::new(),
		user_roles: Vec::new(),
		user_sequences: Vec::new(),
		other_databases: Vec::new(),
		database: None,
		hnsw_indexes: Vec::new(),
		carried,
	}
}
