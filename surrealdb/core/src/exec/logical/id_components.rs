//! Rewriting `id.<component>` reads to the derived component field.
//!
//! A table whose `id` field names its tuple components (`DEFINE FIELD id ON reading TYPE [city:
//! string, time: datetime]`) derives one `@key` column per component (`city = id[0]`, `time =
//! id[1]`). Writing `id.city` in a query over that table otherwise evaluates as a record-link
//! dereference of `id` back to the row itself, which hides the component read from `@key` layer
//! planning, key-range and secondary-index selection, `Sort` key extraction (which never follows
//! record links), and key-part snapshotting in mutations.
//!
//! Rewriting `id.<component>` to `<component>` before the table's `@key` layer is planned sends it
//! through the same path as a bare `<component>` read while preserving unaliased output paths
//! (`SELECT id.city` still projects `{ id: { city: ... } }`) and avoiding `ORDER BY` alias
//! collisions (`SELECT n AS city ... ORDER BY id.city` rewrites to `id[0]`).

use surrealdb_strand::Strand;

use super::{Descend, visit_binding_pruning_mut};
use crate::exec::expression_registry::resolve_order_by_alias;
use crate::expr::logical::{
	LogicalData, LogicalExpr, LogicalField, LogicalFields, LogicalLiteral, LogicalOp, LogicalOrder,
	LogicalOrdering, OutputPath,
};

/// How a named component of the record id may be addressed on the source's rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ComponentSlot {
	/// The index in `id` when every source beneath the stage places the component at the same
	/// position.
	pub(super) position: Option<u32>,
}

/// Which expression replaces `id.<component>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
	/// Replace with `<component>`, falling back to `id[position]` when `<component>` has been
	/// shadowed by an earlier stage.
	PreferField,
	/// Replace only with `id[position]`, so an enclosing projection's `AS <component>` alias cannot
	/// capture a `Sort` key.
	IndexOnly,
}

/// Whether `expr` contains any `id.<component>` read in the current row scope.
fn mentions_id_component(
	expr: &LogicalExpr,
	components: &dyn Fn(&str) -> Option<ComponentSlot>,
) -> bool {
	let mut found = false;
	let mut probe = expr.clone();
	visit_binding_pruning_mut(&mut probe, &mut |node| {
		if found {
			return Descend::Over;
		}
		if let LogicalExpr::Filter {
			base,
			..
		}
		| LogicalExpr::Lookup {
			base,
			..
		}
		| LogicalExpr::Destructure {
			base,
			..
		}
		| LogicalExpr::Optional {
			base,
			..
		}
		| LogicalExpr::Broadcast {
			base,
			..
		} = node
		{
			found |= mentions_id_component(base, components);
			return Descend::Over;
		}
		if matches!(node, LogicalExpr::Recurse(_)) {
			return Descend::Over;
		}
		if let LogicalExpr::Access {
			base,
			field,
		} = node && matches!(base.as_ref(), LogicalExpr::Field(name) if name.as_str() == "id")
			&& components(field.as_str()).is_some()
		{
			found = true;
			return Descend::Over;
		}
		Descend::Into
	});
	found
}

/// Rewrites `id.<component>` reads inside `expr`, skipping nested scopes that rebind the current
/// value.
fn rewrite_expr(
	expr: &mut LogicalExpr,
	components: &dyn Fn(&str) -> Option<ComponentSlot>,
	shadowed: &[String],
	mode: Mode,
) {
	visit_binding_pruning_mut(expr, &mut |node| {
		if let LogicalExpr::Filter {
			base,
			..
		}
		| LogicalExpr::Lookup {
			base,
			..
		}
		| LogicalExpr::Destructure {
			base,
			..
		}
		| LogicalExpr::Optional {
			base,
			..
		}
		| LogicalExpr::Broadcast {
			base,
			..
		} = node
		{
			rewrite_expr(base, components, shadowed, mode);
			return Descend::Over;
		}
		if matches!(node, LogicalExpr::Recurse(_)) {
			return Descend::Over;
		}
		if let LogicalExpr::Access {
			base,
			field,
		} = node && matches!(base.as_ref(), LogicalExpr::Field(name) if name.as_str() == "id")
			&& let Some(slot) = components(field.as_str())
		{
			let is_shadowed = shadowed.iter().any(|s| s == field.as_str());
			if mode == Mode::PreferField && !is_shadowed {
				*node = LogicalExpr::Field(field.clone());
				return Descend::Over;
			}
			if let Some(pos) = slot.position {
				*node = LogicalExpr::Index {
					base: Box::new(LogicalExpr::Field(Strand::new("id"))),
					index: Box::new(LogicalExpr::Literal(LogicalLiteral::Integer(i64::from(pos)))),
				};
				return Descend::Over;
			}
		}
		Descend::Into
	});
}

/// The output path an unaliased projected expression lands at, matching `unaliased_names` for a
/// `Project` and `aggregate_names` for an `Aggregate`.
fn unaliased_output(expr: &LogicalExpr, in_aggregate: bool) -> OutputPath {
	let named = expr.named_after_gates();
	if in_aggregate || named.is_path() {
		named.output_path()
	} else {
		OutputPath::field(named.output_path().name())
	}
}

/// Rewrites `id.<component>` reads across `fields`, preserving the output path of any unaliased
/// `SELECT` item whose expression shape changes.
fn rewrite_fields(
	fields: &mut LogicalFields,
	components: &dyn Fn(&str) -> Option<ComponentSlot>,
	shadowed: &[String],
	in_aggregate: bool,
) {
	match fields {
		LogicalFields::Value {
			expr,
			alias: _,
		} => rewrite_expr(expr, components, shadowed, Mode::PreferField),
		LogicalFields::Select(list) => {
			for field in list {
				match field {
					LogicalField::All => {}
					LogicalField::Single {
						expr,
						alias,
						..
					} => {
						let before = alias.is_none().then(|| unaliased_output(expr, in_aggregate));
						rewrite_expr(expr, components, shadowed, Mode::PreferField);
						if let Some(before) = before
							&& unaliased_output(expr, in_aggregate) != before
						{
							*alias = Some(before);
						}
					}
				}
			}
		}
	}
}

/// The projection fields that `bind_sort` resolves `ORDER BY` aliases against, when a user
/// `Project` stands immediately above the `Sort` (or separated only by `Limit`).
fn enclosing_order_fields(above: &[LogicalOp]) -> Option<&LogicalFields> {
	match above {
		[.., LogicalOp::Project(project)] if !project.is_layer() => Some(&project.fields),
		[.., LogicalOp::Project(project), LogicalOp::Limit(_)] if !project.is_layer() => {
			Some(&project.fields)
		}
		_ => None,
	}
}

/// The root field name of `expr`, when `expr` is rooted at a field of the row.
fn root_field(expr: &LogicalExpr) -> Option<&str> {
	if let LogicalExpr::Field(name) = expr.path_root() {
		Some(name.as_str())
	} else {
		None
	}
}

/// Rewrites `id.<component>` reads in `cond` for a mutation's `WHERE` clause.
pub(super) fn rewrite_condition(
	cond: &mut LogicalExpr,
	components: &dyn Fn(&str) -> Option<ComponentSlot>,
) {
	rewrite_expr(cond, components, &[], Mode::PreferField);
}

/// Rewrites `id.<component>` reads in the value expressions of an `UPDATE`'s data clause, leaving
/// assignment target places untouched.
pub(super) fn rewrite_update_data(
	data: &mut LogicalData,
	components: &dyn Fn(&str) -> Option<ComponentSlot>,
) {
	for value in data.values_mut() {
		rewrite_expr(value, components, &[], Mode::PreferField);
	}
}

/// Rewrites `id.<component>` reads in `stages` (outermost first) from the source upwards, stopping
/// once a stage replaces the row or overwrites `id`.
pub(super) fn rewrite_stages(
	stages: &mut [LogicalOp],
	components: &dyn Fn(&str) -> Option<ComponentSlot>,
) {
	let mut shadowed: Vec<String> = Vec::new();
	for idx in (0..stages.len()).rev() {
		let (above, rest) = stages.split_at_mut(idx);
		let stage = &mut rest[0];
		match stage {
			LogicalOp::Filter(filter) => {
				rewrite_expr(&mut filter.predicate, components, &shadowed, Mode::PreferField);
			}
			LogicalOp::PermissionFilter(_) => {}
			LogicalOp::Split(split) => {
				if split.exprs.iter().any(|expr| root_field(expr) == Some("id")) {
					break;
				}
				for expr in &split.exprs {
					if let Some(root) = root_field(expr)
						&& components(root).is_some()
						&& !shadowed.iter().any(|s| s == root)
					{
						shadowed.push(root.to_owned());
					}
				}
			}
			LogicalOp::Aggregate(aggregate) => {
				rewrite_fields(&mut aggregate.fields, components, &shadowed, true);
				for key in &mut aggregate.group {
					rewrite_expr(key, components, &shadowed, Mode::PreferField);
				}
				break;
			}
			LogicalOp::Distinct(_) => {}
			LogicalOp::Window(window) => {
				let mut exprs = Vec::new();
				window.exprs_mut(&mut exprs);
				for expr in exprs {
					rewrite_expr(expr, components, &shadowed, Mode::PreferField);
				}
				let mut overwrites_id = false;
				for call in &window.calls {
					let out = call.output.as_str();
					if out == "id" {
						overwrites_id = true;
					} else if components(out).is_some() && !shadowed.iter().any(|s| s == out) {
						shadowed.push(out.to_owned());
					}
				}
				if overwrites_id {
					break;
				}
			}
			LogicalOp::Sort(sort) => {
				let order_fields = enclosing_order_fields(above);
				match &mut sort.ordering {
					LogicalOrdering::Random => {}
					LogicalOrdering::Order(keys) => {
						for LogicalOrder {
							value,
							..
						} in keys
						{
							if let Some(fields) = order_fields {
								if resolve_order_by_alias(value, fields).is_some() {
									continue;
								}
								if !mentions_id_component(value, components) {
									continue;
								}
								let mut candidate = value.clone();
								rewrite_expr(
									&mut candidate,
									components,
									&shadowed,
									Mode::PreferField,
								);
								if candidate == *value {
									continue;
								}
								let collides = resolve_order_by_alias(&candidate, fields)
									.is_some_and(|(mut resolved, _)| {
										rewrite_expr(
											&mut resolved,
											components,
											&shadowed,
											Mode::PreferField,
										);
										resolved != candidate
									});
								if collides {
									rewrite_expr(value, components, &shadowed, Mode::IndexOnly);
								} else {
									*value = candidate;
								}
							} else {
								rewrite_expr(value, components, &shadowed, Mode::PreferField);
							}
						}
					}
				}
			}
			LogicalOp::Limit(_) => {}
			LogicalOp::Project(project) => {
				if project.is_layer() {
					continue;
				}
				rewrite_fields(&mut project.fields, components, &shadowed, false);
				break;
			}
			LogicalOp::Fetch(fetch) => {
				if fetch.fetches.iter().any(|expr| root_field(expr) == Some("id")) {
					break;
				}
				for expr in &fetch.fetches {
					if let Some(root) = root_field(expr)
						&& components(root).is_some()
						&& !shadowed.iter().any(|s| s == root)
					{
						shadowed.push(root.to_owned());
					}
				}
			}
			LogicalOp::Timeout(_)
			| LogicalOp::VersionScope(_)
			| LogicalOp::Only(_)
			| LogicalOp::Explain(_) => {}
			LogicalOp::Source(_)
			| LogicalOp::Values(_)
			| LogicalOp::Match(_)
			| LogicalOp::Subquery(_)
			| LogicalOp::Write(_)
			| LogicalOp::Ddl(_)
			| LogicalOp::UnionAll(_)
			| LogicalOp::Join(_)
			| LogicalOp::Eval(_)
			| LogicalOp::Sequence(_)
			| LogicalOp::Let(_)
			| LogicalOp::Return(_)
			| LogicalOp::Foreach(_)
			| LogicalOp::If(_)
			| LogicalOp::Throw(_)
			| LogicalOp::Break(_)
			| LogicalOp::Continue(_)
			| LogicalOp::Info(_)
			| LogicalOp::Sleep(_) => {}
		}
	}
}
