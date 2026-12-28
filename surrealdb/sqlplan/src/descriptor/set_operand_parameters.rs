//! The parameter types of the queries a select is combined with in a set operation.

use std::collections::HashMap;

use super::SqlType;
use crate::catalog::BinderCatalog;
use crate::dialect::DialectPolicy;
use crate::ir::BoundSelect;

impl BoundSelect {
	/// Takes the parameter types of the queries combined with this select, for the parameters
	/// nothing else has typed yet, and the enum types of the parameters nothing else has given
	/// one in `enum_params`. The parenthesised query this select stands for and the operand of the
	/// set operation that follows it hold parameters of their own; the operations after that
	/// operand are its own. The constants a parameter is compared with are typed as `policy`'s
	/// dialect does. `ctes` are the queries of the common table expressions in scope of the
	/// operands that have been described already, which a reference to one in an operand does
	/// not describe again.
	pub(super) fn collect_set_operand_parameters(
		&self,
		catalog: &dyn BinderCatalog,
		policy: &DialectPolicy,
		params: &mut HashMap<usize, SqlType>,
		enum_params: &mut HashMap<usize, u32>,
		ctes: &[&BoundSelect],
	) {
		let set_op_operand = self.set_op.as_ref().map(|operation| &*operation.right);
		for operand in self.group.as_deref().into_iter().chain(set_op_operand) {
			let described = operand.describe_parameters_within(catalog, policy, ctes);
			for (index, ty) in described.param_types.into_iter().enumerate() {
				let existing = params.entry(index + 1).or_insert(ty);
				if *existing == SqlType::Unknown {
					*existing = ty;
				}
			}
			for (index, id) in described.enum_params.into_iter().enumerate() {
				if let Some(id) = id {
					enum_params.entry(index + 1).or_insert(id);
				}
			}
		}
	}
}

#[cfg(test)]
mod enum_tests;

#[cfg(test)]
mod tests {
	use super::*;
	use crate::binder;
	use crate::catalog::{ColumnInfo, MemoryCatalog, TableSchema};
	use crate::dialect::DialectPolicy;

	#[test]
	fn a_parameter_of_any_query_of_a_set_operation_is_described() {
		let mut catalog = MemoryCatalog::new();
		catalog.add_table(
			TableSchema::new(
				"users",
				vec![
					ColumnInfo::new("id", 0).with_type("int8"),
					ColumnInfo::new("name", 1).with_type("text"),
				],
			)
			.with_schema("public"),
		);
		let policy = DialectPolicy::postgres();
		let int8 = SqlType::Int8;
		let text = SqlType::Text;
		let cases: [(&str, &[SqlType]); 6] = [
			(
				"SELECT id FROM users WHERE name = $1 UNION SELECT id FROM users WHERE id = $2",
				&[text, int8],
			),
			(
				"SELECT id FROM users INTERSECT SELECT id FROM users WHERE id > $1 OR name = $2",
				&[int8, text],
			),
			(
				"SELECT id FROM users EXCEPT ALL SELECT id FROM users WHERE name = $1 AND id = $2",
				&[text, int8],
			),
			(
				"SELECT id FROM users WHERE id = $1 UNION ALL SELECT id FROM users WHERE name = $2 \
				 INTERSECT SELECT id FROM users WHERE id = $3 AND name = $4",
				&[int8, text, int8, text],
			),
			(
				"(SELECT id FROM users WHERE name = $1 LIMIT $2) UNION ALL \
				 (SELECT id FROM users WHERE id = $3 LIMIT $4)",
				&[text, int8, int8, int8],
			),
			(
				"((SELECT id FROM users WHERE name = $1) EXCEPT (SELECT id FROM users WHERE id = $2)) \
				 EXCEPT (SELECT id FROM users WHERE name = $3) ORDER BY id LIMIT $4 OFFSET $5",
				&[text, int8, text, int8, int8],
			),
		];
		for (sql, expected) in cases {
			let stmts = surrealdb_pgsql::parse_statements(sql).unwrap();
			let surrealdb_pgsql::ast::stmt::Statement::Select(select) = &stmts[0] else {
				panic!("expected SELECT");
			};
			let bound = binder::pgsql::bind_select(select, &catalog, &policy, None).unwrap();
			assert_eq!(bound.describe_parameters(&catalog).param_types, expected, "{sql}");
		}
	}
}
