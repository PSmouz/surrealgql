//! GraphQL function field generation.
//!
//! Exposes user-defined database functions (`DEFINE FUNCTION fn::name ...`) as
//! Query root fields.  Each function with a declared return type becomes a
//! field named `fnName` on the Query type, with typed arguments and return
//! value.
//!
//! Functions without a return type annotation are skipped since GraphQL requires
//! a known output type for every field. One whose signature GraphQL cannot express is left out
//! and reported, and the rest of the API stands.
//!
//! The arguments and the result are columns like those of a table ([`super::columns`]): a record
//! argument is an `ID`, a record result is the record as the caller sees it, and an object with
//! known fields has a type of its own.

use std::sync::Arc;

use async_graphql::dynamic::{Field, InputValue, TypeRef};
use futures::FutureExt;

use super::columns::{self, Column, Owner};
use super::error::GraphqlError;
use super::inputs::{Form, column_value, input_type};
use super::registry::{Registry, Tables};
use super::schema::unwrap_type;
use super::tables::{Roots, execute_as_caller};
use super::{answers, naming};
use crate::catalog::FunctionDefinition;
use crate::expr::{Expr, Function, FunctionCall, Kind};
use crate::val::Value;

/// A function as the API calls it.
struct Callable {
	/// Its name behind `fn::`.
	name: String,
	arguments: Vec<Column>,
	result: Column,
}

/// Process all exposed functions and add them as Query root fields.
pub(crate) fn process_fns(fns: &[FunctionDefinition], registry: &mut Registry, roots: &mut Roots) {
	for fnd in fns {
		// Skip functions without a declared return type
		let Some(returns) = &fnd.returns else {
			continue;
		};
		let label = format!("function `fn::{}`", fnd.name);
		roots.query.extend(registry.attempt_or_leave_out(&label, |registry| {
			function_field(fnd, returns, &label, registry)
		}));
	}
}

/// The Query root field that calls a function.
fn function_field(
	fnd: &FunctionDefinition,
	returns: &Kind,
	label: &str,
	registry: &mut Registry,
) -> Result<Field, GraphqlError> {
	let name = naming::function_field_name(&fnd.name, fnd.graphql_alias.as_deref());
	registry.claim_field("Query", &name, label)?;

	let scope = naming::to_pascal_case(&format!("fn_{}", fnd.name));
	let owner = Owner::new(&scope, &scope, label.to_owned());
	let mut arguments = Vec::with_capacity(fnd.args.len());
	let mut inputs = Vec::with_capacity(fnd.args.len());
	for (argument, kind) in &fnd.args {
		let label = format!("argument `${argument}` of {label}");
		let argument = naming::graphql_safe_field_name(argument);
		registry.claim_field(&format!("Query.{name}"), &argument, &label)?;
		let column = columns::build_unnamed(&argument, kind.clone(), &owner, label, registry)?;
		inputs.push(InputValue::new(argument, input_type(&column, Form::Argument, registry)?));
		arguments.push(column);
	}
	let result = columns::build_unnamed(
		"return",
		returns.clone(),
		&owner,
		format!("the result of {label}"),
		registry,
	)?;
	// What record a function returns says nothing about whether the caller may see it.
	let ty = if result.is_link() {
		unwrap_type(result.ty.clone())
	} else {
		result.ty.clone()
	};
	let is_nullable = !matches!(ty, TypeRef::NonNull(_));

	let callable = Arc::new(Callable {
		name: fnd.name.to_string(),
		arguments,
		result,
	});
	let mut field = answers::field(name, ty, move |ctx| {
		let callable = Arc::clone(&callable);
		async move {
			let given = answers::arguments(&ctx);
			let tables = Tables::of(&ctx)?;
			let mut arguments = Vec::with_capacity(callable.arguments.len());
			for argument in &callable.arguments {
				let value = match given.get(argument.name.as_str()) {
					Some(value) => column_value(value, argument, Form::Argument, tables)?,
					None => None,
				};
				// Missing arguments default to None
				arguments.push(value.unwrap_or(Value::None).into_literal());
			}
			// The function runs as the caller of the request. The schema is shared by all callers,
			// so nothing of the one it was generated for may end up here.
			let call = Expr::FunctionCall(Box::new(FunctionCall {
				receiver: Function::Custom(callable.name.clone()),
				arguments,
			}));
			let value = execute_as_caller(&ctx, call).await?;
			if is_nullable {
				callable.result.show(&ctx, value, None).await
			} else {
				callable.result.resolve(&ctx, value, None).await
			}
		}
		.boxed()
	});

	// Attach a description that surfaces the SurrealQL `COMMENT` and any
	// `GRAPHQL_DEPRECATED "reason"` to schema consumers (async-graphql
	// 7.2.1 doesn't yet expose the `@deprecated` directive setter).
	if let Some(description) = naming::description_with_deprecation(
		fnd.comment.as_deref(),
		fnd.graphql_deprecated.as_deref(),
	) {
		field = field.description(description);
	}
	Ok(inputs.into_iter().fold(field, Field::argument))
}
