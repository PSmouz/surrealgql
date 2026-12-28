use revision::revisioned;
use surrealdb_strand::Strand;
use surrealdb_types::{SqlFormat, ToSql};

use crate::expr::statements::define::{DefineKind, DefineSequenceStatement};
use crate::expr::statements::info::InfoStructure;
use crate::stored::Stored;
use crate::val::{BoundedDuration, Value};
use crate::{expr as runtime, impl_kv_value_catalog};

#[revisioned(revision = 2)]
#[derive(Clone, Debug, Eq, PartialEq, Hash, Stored)]
#[stored(since = "4.0")]
pub struct SequenceDefinition {
	#[stored(n = 2)]
	pub name: Strand,
	#[stored(n = 4)]
	pub batch: u32,
	#[stored(n = 6)]
	pub start: i64,
	#[stored(n = 8)]
	pub timeout: Option<BoundedDuration>,
	/// The step between two values the sequence issues: at least 1. A definition stored without
	/// one steps by 1.
	#[revision(start = 2, default_fn = "default_increment_revision")]
	#[stored(n = 10, since = "4.1", default = "SequenceDefinition::default_increment")]
	pub increment: i64,
}

impl Default for SequenceDefinition {
	fn default() -> Self {
		Self {
			name: Strand::default(),
			batch: 0,
			start: 0,
			timeout: None,
			increment: Self::default_increment(),
		}
	}
}

impl_kv_value_catalog!(SequenceDefinition);

impl SequenceDefinition {
	/// The step of a sequence that declares none.
	pub const fn default_increment() -> i64 {
		1
	}

	fn default_increment_revision(_revision: u16) -> Result<i64, revision::Error> {
		Ok(Self::default_increment())
	}

	/// The step between two values the sequence issues, never below 1.
	pub fn step(&self) -> i64 {
		self.increment.max(1)
	}

	fn to_runtime_definition(&self) -> DefineSequenceStatement {
		DefineSequenceStatement {
			kind: DefineKind::Default,
			name: runtime::Expr::Idiom(runtime::Idiom::field(self.name.clone())),
			batch: runtime::Expr::Literal(runtime::Literal::Integer(self.batch as i64)),
			start: runtime::Expr::Literal(runtime::Literal::Integer(self.start)),
			increment: runtime::Expr::Literal(runtime::Literal::Integer(self.increment)),
			timeout: runtime::Expr::Literal(
				self.timeout
					.map(|d| runtime::Literal::Duration(d.into()))
					.unwrap_or(runtime::Literal::None),
			),
		}
	}
}

impl InfoStructure for SequenceDefinition {
	fn structure(self) -> Value {
		let increment = self.increment;
		let mut value = Value::from(map! {
				"name" => self.name.into(),
				"batch" => Value::from(self.batch).structure(),
				"start" => Value::from(self.start).structure(),
				"timeout" => self.timeout.as_ref().map(|d| {
					Value::Duration((*d).into())
				}).unwrap_or(Value::None),
		});
		// A sequence stepping by 1 reports no step, as it declares none.
		if increment != Self::default_increment()
			&& let Value::Object(ref mut obj) = value
		{
			obj.insert("increment", Value::from(increment).structure());
		}
		value
	}
}

impl ToSql for &SequenceDefinition {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		self.to_runtime_definition().fmt_sql(f, fmt)
	}
}
