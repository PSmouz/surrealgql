use arbitrary::Arbitrary;

use crate::expr::access_type::{BearerAccess, BearerAccessSubject};
use crate::expr::arbitrary::place::within;
use crate::expr::arbitrary::{
	arb_compatibility, arb_group, arb_opt, arb_order, arb_splits, arb_vec1, atleast_one,
	insert_data, plain_idiom,
};
use crate::expr::field::{Fields, Selector};
use crate::expr::index_kind::Index;
use crate::expr::permission::{Permission, Permissions};
use crate::expr::statements::alter::{
	AlterDatabaseStatement, AlterFunctionStatement, AlterIndexStatement, AlterKind,
	AlterNamespaceStatement, AlterSystemStatement,
};
use crate::expr::statements::define::{
	DefineAccessStatement, DefineAnalyzerStatement, DefineFieldStatement, DefineIndexStatement,
	DefineUserStatement,
};
use crate::expr::statements::{InsertStatement, KillStatement, SelectStatement, SetStatement};
use crate::expr::user::PendingPassword;
use crate::expr::view::View;
use crate::expr::{AccessType, Base, BinaryOperator, Data, Expr, Kind, Literal};
use crate::parser::{Query, ReadOnly, TopLevelExpr};

impl<'a> Arbitrary<'a> for KillStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let id = match u.int_in_range(0u8..=1)? {
			0 => Expr::Param(u.arbitrary()?),
			1 => Expr::Literal(Literal::Uuid(u.arbitrary()?)),
			_ => unreachable!(),
		};

		Ok(KillStatement {
			id,
		})
	}
}

impl<'a> Arbitrary<'a> for DefineAccessStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let kind = u.arbitrary()?;
		let name = u.arbitrary()?;
		let access_type = u.arbitrary()?;
		let authenticate = u.arbitrary()?;
		let context = u.arbitrary()?;
		let duration = crate::expr::access::AccessDuration {
			grant: u.arbitrary()?,
			token: u.arbitrary()?,
			session: u.arbitrary()?,
		};
		let comment = u.arbitrary()?;

		let base = if matches!(
			access_type,
			AccessType::Record(_)
				| AccessType::Bearer(BearerAccess {
					subject: BearerAccessSubject::Record,
					..
				})
		) {
			Base::Db
		} else {
			u.arbitrary()?
		};

		Ok(DefineAccessStatement {
			kind,
			name,
			base,
			access_type,
			authenticate,
			context,
			duration,
			comment,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for DefineUserStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let kind = u.arbitrary()?;
		let name = u.arbitrary()?;
		let base = u.arbitrary()?;
		let comment = u.arbitrary()?;

		let mut roles = vec![match u.int_in_range(0u8..=2)? {
			0 => "viewer".to_string(),
			1 => "editor".to_string(),
			2 => "owner".to_string(),
			_ => unreachable!(),
		}];
		for _ in 0..u.arbitrary_len::<u8>()? {
			roles.push(match u.int_in_range(0u8..=2)? {
				0 => "viewer".to_string(),
				1 => "editor".to_string(),
				2 => "owner".to_string(),
				_ => unreachable!(),
			});
		}

		// A user has either a plaintext password, hashed when the statement runs, or a
		// given hash. A SCRAM verifier must be a valid `SCRAM-SHA-256$...` string, which
		// drawn bytes do not satisfy, so none is drawn.
		let (pending_password, hash, hash_is_set) = if u.arbitrary()? {
			(Some(PendingPassword(u.arbitrary()?)), String::new(), false)
		} else {
			(None, u.arbitrary()?, true)
		};

		Ok(DefineUserStatement {
			kind,
			name,
			base,
			pending_password,
			hash,
			hash_is_set,
			code: String::new(),
			roles,
			duration: u.arbitrary()?,
			comment,
			scram: None,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for DefineIndexStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let kind = u.arbitrary()?;
		let name = u.arbitrary()?;
		let what = u.arbitrary()?;
		let index = u.arbitrary()?;
		let comment = u.arbitrary()?;
		let concurrently = u.arbitrary()?;

		let column = |u: &mut arbitrary::Unstructured<'a>| plain_idiom(u).map(Expr::Idiom);
		let cols = match index {
			Index::Uniq {
				..
			}
			| Index::Idx => arb_vec1(u, column)?,
			Index::Hnsw(_) | Index::DiskAnn(_) | Index::FullText(_) | Index::Spatial => {
				vec![column(u)?]
			}
			Index::Count(_) => Vec::new(),
		};

		Ok(DefineIndexStatement {
			kind,
			name,
			what,
			cols,
			key_exprs: Vec::new(),
			index,
			where_cond: None,
			comment,
			concurrently,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for InsertStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let into = match u.int_in_range(0u8..=2)? {
			0 => None,
			1 => Some(Expr::Param(u.arbitrary()?)),
			2 => Some(Expr::Table(u.arbitrary()?)),
			_ => unreachable!(),
		};

		let update = if u.arbitrary()? {
			Some(Data::UpdateExpression(atleast_one(u)?))
		} else {
			None
		};

		Ok(InsertStatement {
			into,
			data: insert_data(u)?,
			ignore: u.arbitrary()?,
			update,
			output: u.arbitrary()?,
			timeout: u.arbitrary()?,
			relation: u.arbitrary()?,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for SelectStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let mut fields = u.arbitrary()?;

		let group = if u.arbitrary()? {
			Some(arb_group(u, &mut fields)?)
		} else {
			None
		};

		// `SPLIT` and `GROUP` exclude each other.
		let split = if group.is_none() && u.arbitrary()? {
			Some(arb_splits(u, &mut fields)?)
		} else {
			None
		};

		let order = if u.arbitrary()? {
			Some(arb_order(u, &mut fields)?)
		} else {
			None
		};

		Ok(SelectStatement {
			fields,
			omit: u.arbitrary()?,
			only: u.arbitrary()?,
			what: arb_vec1(u, Expr::arbitrary)?,
			with: u.arbitrary()?,
			cond: u.arbitrary()?,
			split,
			group,
			order,
			limit: u.arbitrary()?,
			start: u.arbitrary()?,
			fetch: u.arbitrary()?,
			version: u.arbitrary()?,
			timeout: u.arbitrary()?,
			explain: u.arbitrary()?,
			tempfiles: u.arbitrary()?,
			for_update: u.arbitrary()?,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for View {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let mut expr = u.arbitrary()?;

		let group = if u.arbitrary()? {
			Some(arb_group(u, &mut expr)?)
		} else {
			None
		};

		Ok(View {
			expr,
			what: arb_vec1(u, |u| u.arbitrary())?,
			cond: u.arbitrary()?,
			group,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for DefineAnalyzerStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		Ok(DefineAnalyzerStatement {
			kind: u.arbitrary()?,
			name: u.arbitrary()?,
			function: u.arbitrary()?,
			tokenizers: arb_opt(u, |u| arb_vec1(u, Arbitrary::arbitrary))?,
			filters: arb_opt(u, |u| arb_vec1(u, Arbitrary::arbitrary))?,
			comment: u.arbitrary()?,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for DefineFieldStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let field_kind: Option<Kind> = u.arbitrary()?;

		let flexible = if let Some(kind) = &field_kind
			&& crate::expr::statements::define::kind_contains_object(kind)
		{
			u.arbitrary()?
		} else {
			false
		};

		let mut permissions: Permissions = u.arbitrary()?;
		permissions.delete = Permission::Full;

		let kind = u.arbitrary()?;
		let name = u.arbitrary()?;
		let what = u.arbitrary()?;
		let readonly = u.arbitrary()?;
		let inline = u.arbitrary()?;
		// The clauses a record's fields are computed and checked with have no effects.
		let (value, assert, computed, default) = within(
			|place| place.no_effects = true,
			|| -> arbitrary::Result<_> {
				Ok((u.arbitrary()?, u.arbitrary()?, u.arbitrary()?, u.arbitrary()?))
			},
		)?;

		Ok(DefineFieldStatement {
			kind,
			name,
			what,
			field_kind,
			flexible,
			readonly,
			inline,
			value,
			assert,
			computed,
			default,
			permissions,
			comment: u.arbitrary()?,
			reference: u.arbitrary()?,
			graphql_alias: u.arbitrary()?,
			graphql_deprecated: u.arbitrary()?,
			// Set only through `set_type`, for a tuple-typed `id` field.
			key_names: None,
			migrate: u.arbitrary()?,
			sql_type: u.arbitrary()?,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for AlterIndexStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		// Make sure there is atleast one modification.
		let comment = u.arbitrary()?;
		let prepare_remove = if let AlterKind::None = comment {
			true
		} else {
			u.arbitrary()?
		};
		Ok(AlterIndexStatement {
			name: u.arbitrary()?,
			table: u.arbitrary()?,
			if_exists: u.arbitrary()?,
			comment,
			prepare_remove,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for AlterSystemStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let query_timeout = match u.int_in_range(0u8..=1)? {
			0 => AlterKind::Drop,
			1 => AlterKind::Set(u.arbitrary()?),
			_ => unreachable!(),
		};

		Ok(AlterSystemStatement {
			query_timeout,
			compact: u.arbitrary()?,
			compatibility: arb_compatibility(u)?,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for AlterDatabaseStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		// An `ALTER DATABASE` makes at least one change.
		let compatibility = arb_compatibility(u)?;
		let compact = compatibility.is_none() || u.arbitrary()?;
		Ok(AlterDatabaseStatement {
			name: u.arbitrary()?,
			compact,
			compatibility,
		})
	}
}

impl<'a> arbitrary::Arbitrary<'a> for AlterNamespaceStatement {
	fn arbitrary(_: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		Ok(AlterNamespaceStatement {
			compact: true,
		})
	}
}

impl<'a> Arbitrary<'a> for Query {
	fn size_hint(depth: usize) -> (usize, Option<usize>) {
		Vec::<TopLevelExpr>::size_hint(depth)
	}

	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		let mut expressions = Vec::<TopLevelExpr>::arbitrary(u)?;
		// `$a = b` as a statement is written the same as the `LET` it parses back to.
		for e in expressions.iter_mut() {
			let TopLevelExpr::Expr(Expr::Binary {
				left,
				op: BinaryOperator::Equal,
				right,
			}) = e
			else {
				continue;
			};
			let Expr::Param(param) = left.as_ref() else {
				continue;
			};
			let set = SetStatement {
				name: param.clone().into_strand(),
				kind: None,
				what: right.as_ref().clone(),
			};
			*e = TopLevelExpr::Expr(Expr::Let(Box::new(set)));
		}

		Ok(Query {
			expressions,
		})
	}
}

impl<'a> Arbitrary<'a> for ReadOnly {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		// `STRICT` qualifies a `MAX STALENESS` bound, so it stands only with one.
		let max_staleness: Option<crate::parser::Staleness> = u.arbitrary()?;
		let strict = max_staleness.is_some() && u.arbitrary()?;
		Ok(ReadOnly {
			max_staleness,
			strict,
		})
	}
}

impl<'a> Arbitrary<'a> for AlterFunctionStatement {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		// A signature replaces the arguments, the return type and the body together,
		// and the only clause a `DROP` takes is `COMMENT`.
		let (args, returns, block) = if u.arbitrary()? {
			let returns = match u.arbitrary()? {
				Some(kind) => AlterKind::Set(kind),
				None => AlterKind::None,
			};
			(AlterKind::Set(u.arbitrary()?), returns, AlterKind::Set(u.arbitrary()?))
		} else {
			(AlterKind::None, AlterKind::None, AlterKind::None)
		};
		Ok(AlterFunctionStatement {
			name: u.arbitrary()?,
			if_exists: u.arbitrary()?,
			args,
			block,
			comment: u.arbitrary()?,
			permissions: u.arbitrary()?,
			returns,
			security: u.arbitrary()?,
		})
	}
}

impl<'a> Arbitrary<'a> for Fields {
	fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
		if u.arbitrary()? {
			// `SELECT VALUE` selects one expression and names no field.
			let mut selector: Selector = u.arbitrary()?;
			selector.alias = None;
			Ok(Fields::Value(Box::new(selector)))
		} else {
			Ok(Fields::Select(atleast_one(u)?))
		}
	}
}
